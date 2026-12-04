use nzb_core::observability;
use nzb_storage::{CleanupJournal, MultipartStore, Part, PART_SIZE};
use nzb_unpack::{Rar5Member, Rar5Progress};
use serde::{Deserialize, Serialize};
use worker::{Env, Method, Request, RequestInit, Response, Result, State};

use super::{
    normalize_archive_outputs, step, storage_error, Archive, Artifact, Phase, Pipeline,
    WorkflowStep,
};
use crate::{error, window::CheckpointPool};

// Each handoff allows 64 MiB of compressed input or decoded output. This
// covers a full R2 multipart object, including bookkeeping for its final part.
const MAX_SLICES: usize = 4096;
const MAX_PARTS: usize = 10_000;
pub(super) const RAR5_OUTPUT_SUFFIX: &str = "-rar5-output";

#[derive(Deserialize, Serialize)]
struct Catalog {
    member: Rar5Member,
    prefix: String,
    output_planning: bool,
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
}

fn state_scope(scope: &str) -> String {
    format!("{scope}-rar5")
}

fn runner(scope: &str) -> String {
    format!("rar5-extract-{scope}")
}

fn job_scope(job: &str, scope: &str) -> bool {
    scope
        .strip_prefix(job)
        .and_then(|suffix| suffix.strip_prefix("-unpack"))
        .is_some_and(|index| !index.is_empty() && index.bytes().all(|byte| byte.is_ascii_digit()))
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

    async fn open_archive(&self, archive: &Archive) -> Result<Vec<nzb_storage::StagedArtifact>> {
        let mut volumes = Vec::with_capacity(archive.volumes.len());
        for artifact in &archive.volumes {
            volumes.push(self.open(artifact).await?);
        }
        Ok(volumes)
    }
}

impl Pipeline {
    pub(super) async fn catalog_rar5(
        &self,
        scope: &str,
        archive: &Archive,
        output_planning: bool,
    ) -> Result<Option<bool>> {
        self.phase("Extracting archives", async |context| {
            let Some(member) = context.resumable_rar5(archive).await? else {
                return Ok(false);
            };
            let catalog = Catalog {
                member,
                prefix: archive.prefix.clone(),
                output_planning,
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
                        async move { pipeline.invoke_rar5_slice(scope, index).await }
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

    async fn invoke_rar5_slice(&self, scope: String, index: usize) -> Result<Option<bool>> {
        let request = SliceRequest {
            job: self.id.clone(),
            scope,
            index,
            deadline: crate::meter::deadline()
                .ok_or_else(|| error("missing RAR5 slice deadline"))?,
        };
        request_slice(&self.env, request, "/extract-slice")
            .await?
            .json()
            .await
    }
}

async fn request_slice(env: &Env, request: SliceRequest, route: &str) -> Result<Response> {
    let namespace = env.durable_object("DICTIONARIES")?;
    let stub = namespace.get_by_name(&runner(&request.scope))?;
    let body = serde_json::to_string(&request).map_err(|_| error("invalid RAR5 slice request"))?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post)
        .with_headers(observability::headers()?)
        .with_body(Some(body.into()));
    let response = stub
        .fetch_with_request(Request::new_with_init(
            &format!("https://dictionary.internal{route}"),
            &init,
        )?)
        .await?;
    if response.status_code() != 200 {
        return Err(error("RAR5 slice operation failed"));
    }
    Ok(response)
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
        CheckpointPool::discard_all(env, &request.scope).await?;
        return Response::empty();
    }
    let pipeline = Pipeline {
        env: env.clone(),
        id: request.job,
    };
    let done = crate::meter::deadline_scope(
        request.deadline,
        pipeline.phase("Extracting archives", async |context| {
            run_slice(context, state, &request.scope, request.index).await
        }),
    )
    .await?;
    Response::from_json(&done)
}

async fn run_slice(context: &Phase<'_>, runner: &State, scope: &str, index: usize) -> Result<bool> {
    let state_scope = state_scope(scope);
    let mut state: Checkpoint = context.read_checkpoint(&state_scope).await?;
    if index < state.next {
        return Ok(state.finished);
    }
    if index != state.next || state.finished {
        return Err(error("RAR5 slice arrived out of order"));
    }
    let catalog: Catalog = context.read_checkpoint(&format!("{scope}-catalog")).await?;
    let path = if catalog.prefix.is_empty() {
        catalog.member.path.clone()
    } else {
        format!("{}/{}", catalog.prefix, catalog.member.path)
    };
    let key = format!("unpacked/{path}");
    let output_scope = format!("{scope}{RAR5_OUTPUT_SUFFIX}");
    let object = format!("_staging/{output_scope}/{key}");
    if object.len() > 1024 {
        return Err(error("RAR5 output path exceeds the storage limit"));
    }

    if state.progress.as_ref().is_some_and(Rar5Progress::finished) {
        let output = Artifact {
            scope: output_scope,
            key,
            name: path,
            bytes: catalog.member.size,
            complete: true,
            digest: None,
            crcs: None,
            landed_ms: None,
        };
        finish_member(context, scope, &object, output, &catalog, &state).await?;
        state.finished = true;
    } else {
        let upload = match &state.upload {
            Some(upload) => upload.clone(),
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
                journal.track(&object, None).await.map_err(storage_error)?;
                let upload = context.store.begin(&object).await.map_err(storage_error)?;
                if let Err(err) = journal.track(&object, Some(&upload)).await {
                    // Cleanup reads the journal, which lacks this ID.
                    let _ = context.store.abort(&object, &upload).await;
                    return Err(storage_error(err));
                }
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
        let mut tail = load_tail(context, &state_scope, &state).await?;
        let progress = nzb_unpack::decode_rar5_range(
            &context.store,
            &context.cancel,
            &pool,
            catalog.member,
            state.progress.take(),
            async |bytes| {
                let mut bytes = &bytes[..];
                while !bytes.is_empty() {
                    let count = bytes.len().min(PART_SIZE - tail.len());
                    tail.extend_from_slice(&bytes[..count]);
                    bytes = &bytes[count..];
                    if tail.len() == PART_SIZE {
                        write_part(context, &object, &upload, &tail, &mut state.etags).await?;
                        tail.clear();
                    }
                }
                Ok(())
            },
        )
        .await
        .map_err(|err| error(err.to_string()))?;
        if progress.finished() && !tail.is_empty() {
            write_part(context, &object, &upload, &tail, &mut state.etags)
                .await
                .map_err(storage_error)?;
            tail.clear();
        }
        state.tail = tail.len();
        if !tail.is_empty() {
            let key = tail_key(&state_scope, index + 1);
            context
                .journal()
                .track(&key, None)
                .await
                .map_err(storage_error)?;
            context.store.0.put(key, tail).execute().await?;
        }
        state.progress = Some(progress);
        state.slots = Some(pool.commit().await?);
    }
    state.next += 1;
    // This atomic R2 put commits the dictionary slots and output parts together.
    context.write_checkpoint(&state_scope, &state).await?;
    Ok(state.finished)
}

fn tail_key(scope: &str, index: usize) -> String {
    format!("_staging/{scope}/tail-{}", index % 2)
}

async fn load_tail(context: &Phase<'_>, scope: &str, state: &Checkpoint) -> Result<Vec<u8>> {
    if state.tail >= PART_SIZE {
        return Err(error("invalid RAR5 output tail size"));
    }
    let mut tail = Vec::with_capacity(PART_SIZE);
    if state.tail != 0 {
        let object = context
            .store
            .0
            .get(tail_key(scope, state.next))
            .execute()
            .await?
            .filter(|object| object.size() == state.tail as u64)
            .ok_or_else(|| error("missing RAR5 output tail"))?;
        let bytes = object
            .body()
            .ok_or_else(|| error("missing RAR5 output tail body"))?
            .bytes()
            .await?;
        tail.extend_from_slice(&bytes);
    }
    Ok(tail)
}

async fn write_part(
    context: &Phase<'_>,
    key: &str,
    upload: &str,
    bytes: &[u8],
    etags: &mut Vec<String>,
) -> nzb_storage::Result<()> {
    if context.cancel.is_cancelled() {
        return Err(nzb_storage::StorageError::Cancelled);
    }
    if etags.len() == MAX_PARTS {
        return Err(nzb_storage::StorageError::PartLimit(MAX_PARTS));
    }
    let etag = context
        .store
        .upload_part(key, upload, (etags.len() + 1) as u16, bytes)
        .await?;
    etags.push(etag);
    Ok(())
}

async fn finish_member(
    context: &Phase<'_>,
    scope: &str,
    object: &str,
    output: Artifact,
    catalog: &Catalog,
    state: &Checkpoint,
) -> Result<()> {
    let size = catalog.member.size;
    if state.tail != 0 || state.etags.len() as u64 != size.div_ceil(PART_SIZE as u64) {
        return Err(error("invalid RAR5 multipart checkpoint"));
    }
    let upload = state
        .upload
        .as_deref()
        .ok_or_else(|| error("missing RAR5 upload"))?;
    match context.store.0.head(object).await? {
        Some(object) if object.size() == size => {}
        Some(_) => return Err(error("RAR5 staged output size differs from member size")),
        None => {
            let parts = state
                .etags
                .iter()
                .enumerate()
                .map(|(index, etag)| Part {
                    number: (index + 1) as u16,
                    etag: etag.clone(),
                })
                .collect::<Vec<_>>();
            context
                .store
                .complete(object, upload, &parts)
                .await
                .map_err(storage_error)?;
        }
    }
    context
        .journal()
        .track(object, None)
        .await
        .map_err(storage_error)?;
    let mut artifacts = [output];
    crate::meter::processed(size);
    if !catalog.output_planning {
        normalize_archive_outputs(context, &mut artifacts, &catalog.prefix).await?;
    }
    context.write_manifest(scope, &artifacts).await
}
