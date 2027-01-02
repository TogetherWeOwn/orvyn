use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    future::poll_fn,
    task::Poll,
};

use futures_channel::{mpsc, oneshot};
use futures_util::{
    future::{join, select, Either},
    stream, StreamExt,
};
use nzb_storage::{workers::R2Store, CleanupJournal, MultipartStore, Part, PART_SIZE};
use nzb_storage::{RangeStore, StorageError};
use nzb_transport::workers::ByobReader;
use nzb_unpack::{Rar5Member, Rar5Progress};
use serde::{Deserialize, Serialize};
use worker::{Env, FixedLengthStream, Request, Response, Result, State};

use super::{
    direct, manifest_key, normalize_archive_outputs, step, storage_error, Archive, Artifact, Phase,
    Pipeline, WorkflowStep, MAX_MANIFEST,
};
use crate::{config, db::FinalJournal, error, output, window::CheckpointPool};

const MAX_SLICES: usize = 4096;
const MAX_PARTS: usize = 10_000;
const OUTPUT_UPLOADS: usize = 2;
const DIRECT_PART_SIZE: usize = 32 * 1024 * 1024;
/// The status of a slice that did not run because its job is paused.
const REFUSED: u16 = 409;
/// A tail is nearly as large as a part, so it never sits in JavaScript as a whole.
const TAIL_READ: usize = 1024 * 1024;
pub(super) const RAR5_OUTPUT_SUFFIX: &str = "-rar5-output";
pub(crate) const RAR5_DESTINATION_SUFFIX: &str = "-rar5-destination";
pub(super) const OVERLAP_SUFFIX: &str = "-overlap0";

#[derive(Deserialize, Serialize)]
struct Catalog {
    member: Rar5Member,
    prefix: String,
    output_planning: bool,
    destination: Option<DirectOutput>,
}

#[derive(Deserialize, Serialize)]
struct DirectOutput {
    key: String,
    root: String,
    landed: Option<u64>,
    #[serde(default)]
    large_parts: bool,
}

impl Catalog {
    /// Whether the file goes to the folder of this attempt. A catalog that an older version saved
    /// names that version's own folder.
    fn is_current(&self, context: &Phase<'_>) -> bool {
        self.destination
            .as_ref()
            .is_none_or(|destination| destination.root.ends_with(&context.job.folder_suffix()))
    }

    fn part_size(&self) -> usize {
        if self
            .destination
            .as_ref()
            .is_some_and(|dest| dest.large_parts)
        {
            DIRECT_PART_SIZE
        } else {
            PART_SIZE
        }
    }
}

#[derive(Default, Deserialize, Serialize)]
struct Checkpoint {
    next: usize,
    progress: Option<Rar5Progress>,
    slots: Option<Vec<u8>>,
    upload: Option<String>,
    etags: Vec<String>,
    tail: usize,
    finished: bool,
    #[serde(default)]
    local_dictionary: bool,
}

#[derive(Deserialize, Serialize)]
struct SliceRequest {
    job: String,
    scope: String,
    index: usize,
    deadline: u64,
    #[serde(default)]
    overlap: bool,
    #[serde(default)]
    attempt: Option<u32>,
    // Older Workflow steps treat every non-200 response as a failed extraction.
    #[serde(default)]
    can_hold: bool,
}

#[derive(Deserialize, Serialize)]
pub(super) enum Overlap {
    Unsupported,
    Abandoned,
    Finished,
}

#[derive(Deserialize, Serialize)]
enum Slice {
    NeedInput,
    AwaitingVolume,
    Continue,
    Finished,
}

fn state_scope(scope: &str) -> String {
    format!("{scope}-rar5")
}

fn runner(scope: &str) -> String {
    format!("rar5-extract-{scope}")
}

fn job_scope(job: &str, scope: &str) -> bool {
    scope.strip_prefix(job).is_some_and(|suffix| {
        suffix == OVERLAP_SUFFIX
            || suffix.strip_prefix("-unpack").is_some_and(|index| {
                !index.is_empty() && index.bytes().all(|byte| byte.is_ascii_digit())
            })
    })
}

pub(crate) async fn cleanup_rar5_dictionary(env: &Env, job: &str, key: &str) -> Result<()> {
    let Some(scope) = key
        .strip_prefix("_staging/")
        .and_then(|key| key.strip_suffix("-rar5/manifest.json"))
    else {
        return Ok(());
    };
    if job_scope(job, scope) {
        let request = SliceRequest {
            job: job.to_owned(),
            scope: scope.to_owned(),
            index: 0,
            deadline: 0,
            overlap: false,
            attempt: None,
            can_hold: false,
        };
        request_slice(env, request, "/extract-cleanup").await?;
    }
    Ok(())
}

impl Phase<'_> {
    pub(super) async fn resumable_rar5(&self, archive: &Archive) -> Result<Option<Rar5Member>> {
        if archive.format != "rar" {
            return Ok(None);
        }
        let volumes = self.open_archive(archive).await?;
        let volumes = volumes.iter().collect::<Vec<_>>();
        nzb_unpack::large_rar5_member(&self.store, &volumes, &self.cancel)
            .await
            .map_err(|err| error(err.to_string()))
    }
}

impl Pipeline {
    pub(super) async fn overlap_rar5(
        &self,
        scope: &str,
        plan: &direct::PlannedArchive,
        files: &direct::Ready,
        inputs_unchanged: &Cell<bool>,
    ) -> Result<Overlap> {
        Ok(self
            .phase("Direct Unpack", async |context| {
                let catalog_scope = format!("{scope}-catalog");
                let mut catalog: Option<Catalog> = context.find_checkpoint(&catalog_scope).await?;
                if catalog
                    .as_ref()
                    .is_some_and(|catalog| !catalog.is_current(context))
                {
                    return Ok(Overlap::Abandoned);
                }
                if crate::scheduler::post_processing_paused(context.db).await? {
                    return Ok(if catalog.is_some() {
                        Overlap::Abandoned
                    } else {
                        Overlap::Unsupported
                    });
                }
                let state = context
                    .find_checkpoint::<Checkpoint>(&state_scope(scope))
                    .await?;
                let mut initialized = state.is_some();
                let mut index = state.as_ref().map_or(0, |state| state.next);
                let mut finished = state.is_some_and(|state| state.finished);
                let source = direct::DirectVolumes {
                    context,
                    files,
                    plan,
                };
                let mut failure = None;
                let complete = nzb_unpack::stream_rar5_catalog(
                    &context.store,
                    &source,
                    &context.cancel,
                    async |member| {
                        let updated = async {
                            if !inputs_unchanged.get() {
                                return Ok(false);
                            }
                            let full = member.volume_count() == plan.indices.len();
                            if let Some(previous) = &catalog {
                                if !full && previous.member.extends(&member) {
                                    return Ok(true);
                                }
                                if !member.extends(&previous.member) {
                                    return Ok(false);
                                }
                            } else {
                                let Some(destination) =
                                    direct_output(context, &plan.archive, &member, false).await?
                                else {
                                    return Ok(false);
                                };
                                catalog = Some(Catalog {
                                    member: member.clone(),
                                    prefix: plan.archive.prefix.clone(),
                                    output_planning: true,
                                    destination: Some(destination),
                                });
                            }
                            let catalog = catalog.as_mut().expect("RAR5 overlap catalog");
                            catalog.member = member;
                            if full {
                                let Some(archive) =
                                    plan.ready_archive(files, direct::Wait::InStep).await
                                else {
                                    return Ok(false);
                                };
                                if let Some(destination) = &mut catalog.destination {
                                    destination.landed = archive.last_volume_landed_ms();
                                }
                            }
                            context.write_checkpoint(&catalog_scope, catalog).await?;
                            if !initialized {
                                context
                                    .write_checkpoint(
                                        &state_scope(scope),
                                        &Checkpoint {
                                            local_dictionary: true,
                                            ..Checkpoint::default()
                                        },
                                    )
                                    .await?;
                                initialized = true;
                            }
                            while inputs_unchanged.get() && !finished && index < MAX_SLICES {
                                match self.invoke_rar5_slice(scope, index, true).await {
                                    Ok(Some(Slice::Finished)) => finished = true,
                                    Ok(Some(Slice::Continue)) => index += 1,
                                    Ok(Some(Slice::AwaitingVolume)) => {
                                        index += 1;
                                        break;
                                    }
                                    Ok(Some(Slice::NeedInput)) => break,
                                    Ok(None) | Err(_) => return Ok(false),
                                }
                            }
                            Ok(inputs_unchanged.get() && (!full || finished))
                        }
                        .await;
                        match updated {
                            Ok(continue_catalog) => Ok(continue_catalog),
                            Err(err) => {
                                failure = Some(err);
                                Ok(false)
                            }
                        }
                    },
                )
                .await;
                if let Some(err) = failure {
                    return Err(err);
                }
                Ok(if complete.unwrap_or(false) && finished {
                    Overlap::Finished
                } else if catalog.is_some() {
                    Overlap::Abandoned
                } else {
                    Overlap::Unsupported
                })
            })
            .await?
            .unwrap_or(Overlap::Abandoned))
    }

    pub(super) async fn abandon_rar5_overlap(&self, scope: &str) -> Result<()> {
        self.phase("Direct Unpack", async |context| {
            let catalog: Option<Catalog> = context.find_checkpoint(&format!("{scope}-catalog")).await?;
            if catalog.is_some() {
                // A failed RPC can leave a slice running. Drain it first, so it cannot reserve a new
                // upload during abandonment.
                cleanup_rar5_dictionary(
                    &self.env, context.id, &format!("_staging/{scope}-rar5/manifest.json"),
                ).await?;
                // The unfinished file goes with the folder.
                context.db.leave_folder(context.id, context.job.folder_number).await?;
            }
            context.db.sql(
                "DELETE FROM staging_uploads WHERE job_id = ?1 AND object_key = '_staging/' || ?1 || ?2",
                &[context.id.into(), RAR5_DESTINATION_SUFFIX.into()],
            )?.run().await?;
            Ok(())
        }).await?;
        Ok(())
    }

    pub(super) async fn catalog_rar5(
        &self,
        scope: &str,
        archive: &Archive,
        output_planning: bool,
        direct: bool,
    ) -> Result<Option<bool>> {
        self.phase("Extracting archives", async |context| {
            let Some(member) = context.resumable_rar5(archive).await? else {
                return Ok(false);
            };
            let destination = if direct {
                direct_output(context, archive, &member, true).await?
            } else {
                None
            };
            let catalog = Catalog {
                member,
                prefix: archive.prefix.clone(),
                output_planning,
                destination,
            };
            context
                .write_checkpoint(&format!("{scope}-catalog"), &catalog)
                .await?;
            context
                .write_checkpoint(
                    &state_scope(scope),
                    &Checkpoint {
                        local_dictionary: true,
                        ..Checkpoint::default()
                    },
                )
                .await?;
            Ok(true)
        })
        .await
    }

    pub(super) async fn run_rar5(
        &self,
        workflow: &WorkflowStep,
        position: usize,
        scope: &str,
    ) -> Result<Option<bool>> {
        for index in 0..MAX_SLICES {
            let progress = step(
                workflow,
                &format!("extract RAR5 {position} slice {index}"),
                {
                    let (pipeline, scope) = (self.clone(), scope.to_owned());
                    move || {
                        let (pipeline, scope) = (pipeline.clone(), scope.clone());
                        async move {
                            match pipeline.invoke_rar5_slice(&scope, index, false).await? {
                                None => Ok(None),
                                Some(Slice::Finished) => Ok(Some(true)),
                                Some(Slice::Continue) => Ok(Some(false)),
                                Some(Slice::NeedInput | Slice::AwaitingVolume) => {
                                    Err(error("incomplete RAR5 catalog"))
                                }
                            }
                        }
                    }
                },
            )
            .await?;
            match progress {
                None | Some(true) => return Ok(progress),
                Some(false) => {}
            }
        }
        Err(error("RAR5 extraction exceeds the continuation limit"))
    }

    async fn invoke_rar5_slice(
        &self,
        scope: &str,
        index: usize,
        overlap: bool,
    ) -> Result<Option<Slice>> {
        let request = SliceRequest {
            job: self.id.clone(),
            scope: scope.to_owned(),
            index,
            deadline: crate::meter::deadline()
                .ok_or_else(|| error("missing RAR5 slice deadline"))?,
            overlap,
            attempt: self.attempt,
            can_hold: true,
        };
        let mut response = request_slice(&self.env, request, "/extract-slice").await?;
        if overlap {
            response.json().await
        } else {
            Ok(response.json::<Option<bool>>().await?.map(|finished| {
                if finished {
                    Slice::Finished
                } else {
                    Slice::Continue
                }
            }))
        }
    }

    pub(super) async fn publish_rar5_destination(
        &self,
        scope: &str,
    ) -> Result<Option<Option<String>>> {
        self.phase("Preparing output", async |context| {
            let catalog: Catalog = context.read_checkpoint(&format!("{scope}-catalog")).await?;
            let Some(destination) = &catalog.destination else {
                return Ok(None);
            };
            if !catalog.is_current(context) {
                return Err(error(crate::runtime::FOREIGN_STEP));
            }
            if !context
                .db
                .begin_publication(context.env, context.id)
                .await?
            {
                return Err(error("waiting for the job to resume RAR5 publication"));
            }
            let state: Checkpoint = context.read_checkpoint(&state_scope(scope)).await?;
            if !state.finished {
                return Err(error("RAR5 extraction is incomplete"));
            }
            let folder: Option<String> = context
                .db
                .sql(
                    "UPDATE jobs SET folder = ?1 WHERE id = ?2 AND folder_number = ?3 AND EXISTS (
                     SELECT 1 FROM folder_objects WHERE job_id = ?2 AND object_key = ?4)
                 RETURNING folder",
                    &[
                        destination.root.as_str().into(),
                        context.id.into(),
                        context.job.folder_number.into(),
                        destination.key.as_str().into(),
                    ],
                )?
                .first(Some("folder"))
                .await?;
            // The object that extracted the file can run an older version. That one records the file
            // where an older cleanup can still find it.
            if folder.is_none() {
                return Err(error(crate::runtime::FOREIGN_STEP));
            }
            let store = R2Store(context.env.bucket("COMPLETED")?);
            complete_member(
                &store,
                &destination.key,
                catalog.member.size,
                catalog.part_size(),
                &state,
            )
            .await?;
            crate::meter::inputs_landed(destination.landed);
            crate::meter::output(catalog.member.size);
            let settings = context.settings()?;
            Ok(Some(format!(
                "{}/{}",
                settings.completed_path.trim_end_matches('/'),
                destination.root
            )))
        })
        .await
    }
}

async fn direct_output(
    context: &Phase<'_>,
    archive: &Archive,
    member: &Rar5Member,
    downloaded: bool,
) -> Result<Option<DirectOutput>> {
    let settings = context.settings()?;
    let policy = &settings.output;
    if !matches!(settings.destination, config::Destination::R2)
        || !super::publication::streamable(policy)
    {
        return Ok(None);
    }
    let path = archive_path(&archive.prefix, &member.path);
    let (folder, leaf) = path.rsplit_once('/').unwrap_or(("", &path));
    let (stem, extension) = output::stem_ext(leaf);
    if policy.deobfuscate && super::publication::opaque(stem) {
        return Ok(None);
    }
    let relative = if policy.rename_ignored(leaf) {
        policy.relative_path(folder, leaf)
    } else {
        policy.file_path(folder, stem, extension)
    };
    let job = context
        .db
        .job(context.id)
        .await?
        .ok_or_else(|| error("missing job"))?;
    if job.folder.is_some() || job.folder_number != context.job.folder_number {
        return Ok(None);
    }
    let root = super::publication::root_path(
        policy,
        None,
        settings.category_directory(&job.category),
        &job.name,
        &job.folder_suffix(),
    );
    let key = format!("{root}/{relative}");
    if !output::safe_path(&relative) || key.len() > 1024 || root.starts_with(super::FAILED_PREFIX) {
        return Ok(None);
    }
    let claim = context
        .db
        .sql(
            &format!(
                "INSERT INTO staging_uploads (job_id, object_key, upload_id)
                 SELECT id, '_staging/' || id || ?1, NULL FROM jobs
                 WHERE id = ?2 AND category = ?3 AND name = ?4 AND folder IS NULL AND folder_number = ?5
                     AND running = 1 AND {}
                 ON CONFLICT(job_id, object_key) DO UPDATE SET upload_id = NULL",
                crate::hold::WANTED
            ),
            &[
                RAR5_DESTINATION_SUFFIX.into(),
                context.id.into(),
                job.category.as_str().into(),
                job.name.as_str().into(),
                job.folder_number.into(),
            ],
        )?
        .run()
        .await?;
    let claimed = claim.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0;
    if !crate::hold::may_publish(context.env, context.db, claimed).await? {
        return Ok(None);
    }
    Ok(Some(DirectOutput {
        key,
        root,
        // Volumes that are still on their way need the memory, and they set the pace as well.
        large_parts: downloaded,
        landed: archive.last_volume_landed_ms(),
    }))
}

fn archive_path(prefix: &str, path: &str) -> String {
    if prefix.is_empty() {
        path.to_owned()
    } else {
        format!("{prefix}/{path}")
    }
}

async fn request_slice(env: &Env, request: SliceRequest, route: &str) -> Result<Response> {
    let namespace = env.durable_object("DICTIONARIES")?;
    let stub = namespace.get_by_name(&runner(&request.scope))?;
    let body = serde_json::to_string(&request).map_err(|_| error("invalid RAR5 slice request"))?;
    let response = stub
        .fetch_with_request(Request::new_with_init(
            &format!("https://dictionary.internal{route}"),
            &crate::runtime::post(&body)?,
        )?)
        .await?;
    if response.status_code() == REFUSED {
        crate::meter::refuse();
    }
    if response.status_code() != 200 {
        return Err(error("RAR5 slice operation failed"));
    }
    Ok(response)
}

async fn local_dictionary_scope(env: &Env, scope: &str) -> bool {
    read_local_dictionary(env, scope).await.unwrap_or(false)
}

async fn read_local_dictionary(env: &Env, scope: &str) -> Result<bool> {
    let Some(object) = env
        .bucket("STAGING")?
        .get(manifest_key(&state_scope(scope)))
        .execute()
        .await?
    else {
        return Ok(false);
    };
    if object.size() > MAX_MANIFEST as u64 {
        return Ok(false);
    }
    let bytes = object
        .body()
        .ok_or_else(|| error("missing RAR5 state body"))?
        .bytes()
        .await?;
    Ok(serde_json::from_slice::<Checkpoint>(&bytes).is_ok_and(|state| state.local_dictionary))
}

pub(crate) async fn extract_rar5_slice(
    env: &Env,
    state: &State,
    body: &[u8],
    cleanup: bool,
) -> Result<Response> {
    let request: SliceRequest =
        serde_json::from_slice(body).map_err(|_| error("invalid RAR5 slice request"))?;
    if !job_scope(&request.job, &request.scope)
        || request.index >= MAX_SLICES
        || env
            .durable_object("DICTIONARIES")?
            .id_from_name(&runner(&request.scope))?
            .to_string()
            != state.id().to_string()
    {
        return Response::error("Unknown RAR5 slice", 404);
    }
    if cleanup {
        let storage = state.storage();
        storage.delete_all().await?;
        storage.delete_alarm().await?;
        if !local_dictionary_scope(env, &request.scope).await {
            CheckpointPool::discard_all(env, &request.scope).await?;
        }
        return Response::empty();
    }
    let pipeline = Pipeline {
        env: env.clone(),
        id: request.job,
        attempt: request.attempt,
    };
    let (done, refused) = crate::meter::deadline_scope(request.deadline, async {
        let done = pipeline
            .phase_with_hold("Extracting archives", request.can_hold, async |context| {
                run_slice(context, state, &request.scope, request.index).await
            })
            .await;
        (done, crate::meter::refused())
    })
    .await;
    if refused {
        // The Workflow step runs elsewhere, so it has to learn this from the answer.
        return Response::error("The job is paused", REFUSED);
    }
    let done = done?;
    if request.overlap {
        Response::from_json(&done)
    } else {
        let finished = match done {
            None => None,
            Some(Slice::Finished) => Some(true),
            Some(Slice::Continue) => Some(false),
            Some(Slice::NeedInput | Slice::AwaitingVolume) => {
                return Err(error("incomplete RAR5 catalog"));
            }
        };
        Response::from_json(&finished)
    }
}

async fn run_slice(
    context: &Phase<'_>,
    runner: &State,
    scope: &str,
    index: usize,
) -> Result<Slice> {
    let state_scope = state_scope(scope);
    let mut state: Checkpoint = context.read_checkpoint(&state_scope).await?;
    if index < state.next {
        return Ok(if state.finished {
            Slice::Finished
        } else {
            Slice::Continue
        });
    }
    if index != state.next || state.finished {
        return Err(error("RAR5 slice arrived out of order"));
    }
    let catalog: Catalog = context.read_checkpoint(&format!("{scope}-catalog")).await?;
    if !catalog.member.can_decode(state.progress.as_ref()) {
        return Ok(Slice::NeedInput);
    }
    let prefix = catalog.member.is_prefix().then(|| catalog.member.clone());
    let path = archive_path(&catalog.prefix, &catalog.member.path);
    let key = format!("unpacked/{path}");
    let output_scope = format!("{scope}{RAR5_OUTPUT_SUFFIX}");
    let final_store = catalog
        .destination
        .as_ref()
        .map(|_| context.env.bucket("COMPLETED").map(R2Store))
        .transpose()?;
    let upload_store = final_store.as_ref().unwrap_or(&context.store);
    let object = catalog.destination.as_ref().map_or_else(
        || format!("_staging/{output_scope}/{key}"),
        |destination| destination.key.clone(),
    );
    if object.len() > 1024 {
        return Err(error("RAR5 output path exceeds the storage limit"));
    }

    if state.progress.as_ref().is_some_and(Rar5Progress::finished) {
        if catalog.destination.is_none() {
            let output = Artifact {
                scope: output_scope,
                key,
                name: path,
                bytes: catalog.member.size,
                complete: true,
                verbatim: false,
                loss: None,
                digest: None,
                crcs: None,
                etag: None,
                landed_ms: None,
                unproven: false,
                checked: true,
            };
            finish_member(context, scope, &object, output, &catalog, &state).await?;
        }
        crate::meter::processed(catalog.member.size);
        state.finished = true;
    } else {
        let upload = match &state.upload {
            Some(upload) => upload.clone(),
            None if catalog.destination.is_some() => {
                let upload = begin_destination(context, upload_store, &object).await?;
                state.upload = Some(upload.clone());
                context.write_checkpoint(&state_scope, &state).await?;
                upload
            }
            None => {
                let journal = context.journal();
                if let Some(Some(previous)) = journal
                    .pending(&format!("_staging/{output_scope}/"))
                    .await
                    .map_err(storage_error)?
                    .get(&object)
                {
                    context
                        .store
                        .abort(&object, previous)
                        .await
                        .map_err(storage_error)?;
                }
                let upload = context.begin_tracked_upload(&object).await?;
                state.upload = Some(upload.clone());
                context.write_checkpoint(&state_scope, &state).await?;
                upload
            }
        };
        let pool = CheckpointPool::new(
            context.env,
            scope,
            state.slots.take(),
            state.local_dictionary.then_some(runner),
        )
        .await?;
        let part_size = catalog.part_size();
        let tail = load_tail(context, &state_scope, &state, part_size).await?;
        let (progress, tail) = decode_and_upload(
            context,
            &pool,
            catalog.member,
            tail,
            (&object, &upload, upload_store, part_size),
            &mut state,
        )
        .await?;
        state.tail = tail.len;
        if tail.len != 0 {
            let key = tail_key(&state_scope, index + 1);
            context
                .journal()
                .track(&key, None)
                .await
                .map_err(storage_error)?;
            context.store.0.put(key, tail.body(None)).execute().await?;
        }
        state.progress = Some(progress);
        state.slots = Some(pool.commit().await?);
    }
    state.next += 1;
    context.write_checkpoint(&state_scope, &state).await?;
    Ok(if state.finished {
        Slice::Finished
    } else if prefix.is_some_and(|prefix| !prefix.can_decode(state.progress.as_ref())) {
        Slice::AwaitingVolume
    } else {
        Slice::Continue
    })
}

fn tail_key(scope: &str, index: usize) -> String {
    format!("_staging/{scope}/tail-{}", index % 2)
}

#[derive(Default)]
struct PartBuffer {
    len: usize,
    chunks: Vec<Vec<u8>>,
}

impl PartBuffer {
    fn push(&mut self, bytes: Vec<u8>) {
        if !bytes.is_empty() {
            self.len += bytes.len();
            self.chunks.push(bytes);
        }
    }

    fn body(self, mut drained: Option<oneshot::Sender<()>>) -> FixedLengthStream {
        let chunks = stream::iter(self.chunks.into_iter().map(Ok));
        let end = stream::poll_fn(move |_| {
            if let Some(drained) = drained.take() {
                let _ = drained.send(());
            }
            Poll::Ready(None)
        });
        FixedLengthStream::wrap(chunks.chain(end), self.len as u64)
    }
}

struct OutputPart {
    bytes: PartBuffer,
    done: oneshot::Sender<()>,
    drained: oneshot::Sender<()>,
}

struct SequentialInput<'a> {
    store: &'a R2Store,
    body: RefCell<Option<PackedBody>>,
}

struct PackedBody {
    etag: String,
    key: String,
    offset: u64,
    size: u64,
    reader: ByobReader,
}

impl RangeStore for SequentialInput<'_> {
    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> nzb_storage::Result<Vec<u8>> {
        self.read_staged(key, None, offset, length).await
    }

    async fn read_staged(
        &self,
        key: &str,
        etag: Option<&str>,
        offset: u64,
        length: usize,
    ) -> nzb_storage::Result<Vec<u8>> {
        let backend = |error: worker::Error| StorageError::Backend {
            operation: "stream packed RAR5 input",
            message: error.to_string(),
        };
        let mut body = match self
            .body
            .take()
            .filter(|body| body.key == key && body.offset == offset)
        {
            Some(body) => {
                nzb_storage::check_etag(etag, &body.etag)?;
                body
            }
            None => {
                let object = self
                    .store
                    .0
                    .get(key)
                    .range(worker::Range::OffsetToEnd { offset })
                    .execute()
                    .await
                    .map_err(backend)?
                    .ok_or(StorageError::MissingObject)?;
                let actual = object.etag();
                nzb_storage::check_etag(etag, &actual)?;
                let size = object.size();
                let worker::ResponseBody::Stream(stream) = object
                    .body()
                    .ok_or(StorageError::MissingObject)?
                    .response_body()
                    .map_err(backend)?
                else {
                    return self.store.read_staged(key, etag, offset, length).await;
                };
                let Ok(reader) = ByobReader::new(&stream, 1024 * 1024) else {
                    return self.store.read_staged(key, etag, offset, length).await;
                };
                PackedBody {
                    etag: actual,
                    key: key.to_owned(),
                    offset,
                    size,
                    reader,
                }
            }
        };
        if offset
            .checked_add(length as u64)
            .is_none_or(|end| end > body.size)
        {
            return Err(StorageError::Configuration("invalid packed input range"));
        }
        let mut bytes = vec![0; length];
        body.reader
            .read_exact(&mut bytes)
            .await
            .map_err(|error| StorageError::Backend {
                operation: "read packed RAR5 input",
                message: error.to_string(),
            })?;
        body.offset += length as u64;
        if body.offset < body.size {
            self.body.replace(Some(body));
        }
        Ok(bytes)
    }
}

async fn decode_and_upload(
    context: &Phase<'_>,
    pool: &CheckpointPool,
    member: Rar5Member,
    mut tail: PartBuffer,
    (key, upload, store, part_size): (&str, &str, &R2Store, usize),
    state: &mut Checkpoint,
) -> Result<(Rar5Progress, PartBuffer)> {
    let (mut parts, ready) = mpsc::channel::<OutputPart>(0);
    let progress = state.progress.take();
    let decode = async move {
        let mut pending = VecDeque::with_capacity(OUTPUT_UPLOADS);
        let input = SequentialInput {
            store: &context.store,
            body: RefCell::new(None),
        };
        let progress = nzb_unpack::decode_rar5_range(
            &input,
            &context.cancel,
            pool,
            member,
            progress,
            async |mut bytes| {
                while !bytes.is_empty() {
                    let count = bytes.len().min(part_size - tail.len);
                    let rest = if count < bytes.len() {
                        bytes.split_off(count)
                    } else {
                        Vec::new()
                    };
                    tail.push(bytes);
                    bytes = rest;
                    if tail.len == part_size {
                        send_part(&mut parts, &mut pending, std::mem::take(&mut tail)).await?;
                    }
                }
                Ok(())
            },
        )
        .await?;
        if progress.finished() && tail.len != 0 {
            send_part(&mut parts, &mut pending, std::mem::take(&mut tail)).await?;
        }
        Ok::<_, nzb_unpack::Error>((progress, tail))
    };
    let uploaded_parts = state.etags.len();
    let upload_parts = async {
        let mut uploads = ready
            .enumerate()
            .map(
                |(
                    index,
                    OutputPart {
                        bytes,
                        done,
                        drained,
                    },
                )| async move {
                    let result = write_part(
                        context,
                        store,
                        key,
                        upload,
                        uploaded_parts + index,
                        bytes.body(Some(drained)),
                    )
                    .await;
                    (result, done)
                },
            )
            .buffered(OUTPUT_UPLOADS);
        let mut failure = None;
        while let Some((result, done)) = uploads.next().await {
            match result {
                Ok(etag) if failure.is_none() => {
                    state.etags.push(etag);
                    let _ = done.send(());
                }
                Err(err) if failure.is_none() => failure = Some(err),
                _ => {}
            }
        }
        failure.map_or(Ok(()), Err)
    };
    // Let an active write settle before returning a decoder error. Retrying
    // a slice reuses its part numbers, and late writes could replace them.
    let (decoded, uploaded) = join(decode, upload_parts).await;
    uploaded.map_err(storage_error)?;
    decoded.map_err(|err| error(err.to_string()))
}

async fn send_part(
    parts: &mut mpsc::Sender<OutputPart>,
    pending: &mut VecDeque<oneshot::Receiver<()>>,
    bytes: PartBuffer,
) -> nzb_storage::Result<()> {
    let failed = || nzb_storage::StorageError::Backend {
        operation: "upload RAR5 part",
        message: "multipart writer stopped".into(),
    };
    if pending.len() == OUTPUT_UPLOADS {
        pending
            .pop_front()
            .expect("pending part")
            .await
            .map_err(|_| failed())?;
    }
    let (done, active) = oneshot::channel();
    let (drained, consumed) = oneshot::channel();
    poll_fn(|cx| parts.poll_ready(cx))
        .await
        .map_err(|_| failed())?;
    parts
        .try_send(OutputPart {
            bytes,
            done,
            drained,
        })
        .map_err(|_| failed())?;
    let active = match select(consumed, active).await {
        Either::Left((Ok(()), active)) => active,
        Either::Left((Err(_), active)) => return active.await.map_err(|_| failed()),
        Either::Right((result, _)) => return result.map_err(|_| failed()),
    };
    pending.push_back(active);
    Ok(())
}

async fn load_tail(
    context: &Phase<'_>,
    scope: &str,
    state: &Checkpoint,
    part_size: usize,
) -> Result<PartBuffer> {
    if state.tail >= part_size {
        return Err(error("invalid RAR5 output tail size"));
    }
    let mut tail = PartBuffer::default();
    if state.tail != 0 {
        let object = context
            .store
            .0
            .get(tail_key(scope, state.next))
            .execute()
            .await?
            .filter(|object| object.size() == state.tail as u64)
            .ok_or_else(|| error("missing RAR5 output tail"))?;
        let worker::ResponseBody::Stream(stream) = object
            .body()
            .ok_or_else(|| error("missing RAR5 output tail body"))?
            .response_body()?
        else {
            return Err(error("missing RAR5 output tail body"));
        };
        let mut reader = ByobReader::new(&stream, TAIL_READ as u32)?;
        while tail.len < state.tail {
            let mut bytes = nzb_unpack::passing_buffer(TAIL_READ.min(state.tail - tail.len));
            reader.read_exact(&mut bytes).await?;
            tail.push(bytes);
        }
    }
    Ok(tail)
}

async fn write_part(
    context: &Phase<'_>,
    store: &R2Store,
    key: &str,
    upload: &str,
    index: usize,
    body: FixedLengthStream,
) -> nzb_storage::Result<String> {
    if context.cancel.is_cancelled() {
        return Err(nzb_storage::StorageError::Cancelled);
    }
    if index >= MAX_PARTS {
        return Err(nzb_storage::StorageError::PartLimit(MAX_PARTS));
    }
    store
        .upload_part_body(key, upload, (index + 1) as u16, body)
        .await
}

async fn finish_member(
    context: &Phase<'_>,
    scope: &str,
    object: &str,
    mut output: Artifact,
    catalog: &Catalog,
    state: &Checkpoint,
) -> Result<()> {
    let etag = complete_member(
        &context.store,
        object,
        catalog.member.size,
        catalog.part_size(),
        state,
    )
    .await?;
    output.etag = Some(etag);
    context
        .journal()
        .track(object, None)
        .await
        .map_err(storage_error)?;
    let mut artifacts = [output];
    if !catalog.output_planning {
        normalize_archive_outputs(context, &mut artifacts, &catalog.prefix).await?;
    }
    context.write_manifest(scope, &artifacts).await
}

async fn complete_member(
    store: &R2Store,
    object: &str,
    size: u64,
    part_size: usize,
    state: &Checkpoint,
) -> Result<String> {
    if state.tail != 0 || state.etags.len() as u64 != size.div_ceil(part_size as u64) {
        return Err(error("invalid RAR5 multipart checkpoint"));
    }
    let upload = state
        .upload
        .as_deref()
        .ok_or_else(|| error("missing RAR5 upload"))?;
    let parts = state
        .etags
        .iter()
        .enumerate()
        .map(|(index, etag)| Part {
            number: (index + 1) as u16,
            etag: etag.clone(),
        })
        .collect::<Vec<_>>();
    let completed = store
        .complete_if_open(object, upload, &parts)
        .await
        .map_err(storage_error)?;
    let object = match completed {
        Some(object) => Some(object),
        None => {
            let found = store.0.head(object).await?;
            found.filter(|object| object.size() == size)
        }
    };
    object
        .map(|object| object.etag())
        .ok_or_else(|| error("RAR5 committed output size differs from member size"))
}

async fn begin_destination(context: &Phase<'_>, store: &R2Store, object: &str) -> Result<String> {
    crate::history::record_destination(
        context.env,
        context.db,
        context.id,
        &config::Destination::R2,
    )
    .await?;
    let journal = FinalJournal {
        db: context.db,
        job: context.job,
    };
    store
        .begin_journaled_publication(object, &context.cancel, &journal)
        .await
        .map_err(storage_error)
}
