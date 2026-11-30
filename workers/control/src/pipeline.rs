use std::{
    collections::{BTreeMap, BTreeSet},
    ops::AsyncFnOnce,
    pin::pin,
    rc::Rc,
    time::Duration,
};

use futures_util::future::{select, Either};
use nzb_index::NzbDocument;
use nzb_par2::{workers::ServiceExecutor, RecoverySet};
use nzb_storage::{
    cleanup_job,
    s3::S3Store,
    workers::{R2Store, WorkerDestination, WorkerHttp},
    CancellationToken, CleanupJournal, Destination, MultipartStore, Part, StagedArtifact,
    StagingJob,
};
use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;
use worker::{Delay, Env, Result};

use crate::{
    config,
    db::{Db, Journal},
    download, error,
    runtime::{step, step_with_timeout, WorkflowStep},
};

mod direct;

pub const MAX_INDEX: usize = 2 * 1024 * 1024;
pub const MAX_FILES: usize = 512;
const MAX_MANIFEST: usize = 8 * 1024 * 1024;

const MAX_DOWNLOAD_STEPS: usize = 22_000;

fn download_key(scope: &str) -> String {
    format!("_staging/{scope}/file")
}

#[derive(Serialize, Deserialize)]
struct PartReceipt {
    cursor: download::Cursor,
    etag: Option<String>,
    done: bool,
}

pub fn index_key(id: &str) -> String {
    format!("_indexes/{id}.nzb")
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Artifact {
    scope: String,
    key: String,
    name: String,
    bytes: u64,
    complete: bool,
}

#[derive(Serialize, Deserialize)]
struct FilePlan {
    bytes: u64,
    hint: String,
    #[serde(default)]
    early_recovery: bool,
}

enum Unpack<'a> {
    Ready(&'a Archive),
    Rar(&'a direct::PlannedArchive, &'a direct::Ready),
}

#[derive(Serialize, Deserialize)]
pub struct Outcome {
    pub output: Option<String>,
    #[serde(default)]
    pub download_bytes: Option<u64>,
}

#[derive(Clone)]
struct Pipeline {
    env: Env,
    id: String,
}

pub struct Phase<'a> {
    pub db: &'a Db,
    pub id: &'a str,
    pub cancel: CancellationToken,
    store: R2Store,
}

impl Phase<'_> {
    fn journal(&self) -> Journal<'_> {
        Journal {
            db: self.db,
            job_id: self.id,
        }
    }

    async fn fresh<'a>(
        &'a self,
        journal: &'a Journal<'_>,
        scope: &str,
    ) -> Result<StagingJob<'a, R2Store, Journal<'a>>> {
        cleanup_job(&self.store, journal, scope)
            .await
            .map_err(storage_error)?;
        StagingJob::resume(&self.store, journal, scope, &self.cancel)
            .await
            .map_err(storage_error)
    }

    async fn open(&self, artifact: &Artifact) -> Result<StagedArtifact> {
        let journal = self.journal();
        let job = StagingJob::resume(&self.store, &journal, &artifact.scope, &self.cancel)
            .await
            .map_err(storage_error)?;
        job.artifact(&artifact.key, artifact.bytes)
            .map_err(storage_error)
    }

    async fn index(&self) -> Result<NzbDocument> {
        let object = self
            .store
            .0
            .get(index_key(self.id))
            .execute()
            .await?
            .ok_or_else(|| error("missing NZB index"))?;
        if object.size() > MAX_INDEX as u64 {
            return Err(error("NZB exceeds size limit"));
        }
        let xml = object
            .body()
            .ok_or_else(|| error("missing index body"))?
            .text()
            .await?;
        NzbDocument::parse(&xml).map_err(|_| error("invalid NZB index"))
    }
}

impl Pipeline {
    async fn phase<T>(
        &self,
        name: &str,
        action: impl AsyncFnOnce(&Phase<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        let db = Db::new(&self.env)?;
        let active = db
            .job(&self.id)
            .await?
            .ok_or_else(|| error("job unavailable"))?;
        if active.state == "cancelling" {
            return Ok(None);
        }
        if active.running == 0 {
            return Err(error("waiting for the job to regain the queue slot"));
        }
        db.progress(&self.id, name, active.done_bytes).await?;
        let context = Phase {
            db: &db,
            id: &self.id,
            cancel: CancellationToken::new(),
            store: R2Store(self.env.bucket("STAGING")?),
        };
        let watch = async {
            loop {
                Delay::from(Duration::from_secs(5)).await;
                if let Ok(Some(job)) = db.job(&self.id).await {
                    if job.state == "cancelling" {
                        context.cancel.cancel();
                        break;
                    }
                }
            }
        };
        let (result, cancelled) = match select(pin!(action(&context)), pin!(watch)).await {
            Either::Left((result, _)) => (result, context.cancel.is_cancelled()),
            Either::Right(((), action)) => (action.await, true),
        };
        if cancelled {
            Ok(None)
        } else {
            result.map(Some)
        }
    }

    async fn ingest(&self) -> Result<Option<Vec<FilePlan>>> {
        self.phase("Reading NZB", async |context| {
            let index = context.index().await?;
            if index.files().len() > MAX_FILES {
                return Err(error("NZB contains too many files"));
            }
            Ok(index
                .files()
                .iter()
                .map(|file| FilePlan {
                    bytes: file.total_bytes(),
                    hint: subject_filename(&file.subject).unwrap_or_default().into(),
                    early_recovery: true,
                })
                .collect())
        })
        .await
    }

    async fn start_file(&self, scope: &str) -> Result<Option<String>> {
        self.phase("Downloading", async |context| {
            let key = download_key(scope);
            let journal = context.journal();
            let tracked = context.db.sql(
                "SELECT upload_id FROM staging_uploads WHERE job_id = ? AND object_key = ? AND upload_id IS NOT NULL",
                &[self.id.as_str().into(), key.as_str().into()],
            )?.first::<String>(Some("upload_id")).await?;
            if let Some(upload) = tracked {
                return Ok(upload);
            }
            journal.track(&key, None).await.map_err(storage_error)?;
            let upload = context.store.begin(&key).await.map_err(storage_error)?;
            journal
                .track(&key, Some(&upload))
                .await
                .map_err(storage_error)?;
            Ok(upload)
        })
        .await
    }

    async fn download_part(
        &self,
        number: usize,
        part: u16,
        multipart: (&str, &str),
        (cursor, prior): (download::Cursor, u64),
        concurrent: bool,
        download_only: bool,
    ) -> Result<Option<PartReceipt>> {
        let (scope, upload) = multipart;
        self.phase("Downloading", async |context| {
            let index = context.index().await?;
            let file = index
                .files()
                .get(number)
                .ok_or_else(|| error("missing indexed file"))?;
            let settings = config::snapshot(&self.env, context.db, &self.id).await?;
            let data = download::next_part(
                &self.env,
                context,
                file,
                &settings.servers,
                (cursor, prior),
                concurrent,
            )
            .await?;
            if download_only && data.cursor.partial {
                return Ok(PartReceipt {
                    cursor: data.cursor,
                    etag: None,
                    done: true,
                });
            }
            let etag = if data.body.is_empty() {
                None
            } else if context.cancel.is_cancelled() {
                return Err(storage_error(nzb_storage::StorageError::Cancelled));
            } else {
                Some(
                    context
                        .store
                        .upload_part(&download_key(scope), upload, part, &data.body)
                        .await
                        .map_err(storage_error)?,
                )
            };
            context
                .db
                .progress(&self.id, "Downloading", prior + data.cursor.received)
                .await?;
            Ok(PartReceipt {
                cursor: data.cursor,
                etag,
                done: data.done,
            })
        })
        .await
    }

    async fn commit_file(
        &self,
        number: usize,
        scope: String,
        upload: &str,
        progress: u64,
        cursor: download::Cursor,
        parts: &[Part],
    ) -> Result<Option<Artifact>> {
        self.phase("Downloading", async |context| {
            let key = download_key(&scope);
            let existing = context.store.0.head(&key).await?;
            if let Some(object) = existing {
                if object.size() != cursor.offset {
                    return Err(error("staged file size does not match its checkpoint"));
                }
            } else if parts.is_empty() {
                context
                    .store
                    .abort(&key, upload)
                    .await
                    .map_err(storage_error)?;
                context.store.put_empty(&key).await.map_err(storage_error)?;
            } else {
                context
                    .store
                    .complete(&key, upload, parts)
                    .await
                    .map_err(storage_error)?;
            }
            let journal = context.journal();
            journal.track(&key, None).await.map_err(storage_error)?;
            context
                .db
                .progress(&self.id, "Downloading", progress)
                .await?;

            let complete = cursor.meta.is_some() && !cursor.partial;
            let name = cursor.meta.map(|meta| meta.name).unwrap_or_default();
            let name = if name.is_empty() || !name.contains('.') {
                let index = context.index().await?;
                output_name(
                    &name,
                    index.files().get(number).map(|file| file.subject.as_str()),
                )
                .to_owned()
            } else {
                name
            };
            Ok(Artifact {
                scope,
                key: "file".into(),
                name,
                bytes: cursor.offset,
                complete,
            })
        })
        .await
    }

    async fn unrecoverable(
        &self,
        downloads: &[Artifact],
        remaining: &[usize],
        progress: u64,
    ) -> Result<Option<String>> {
        Ok(self.phase("Checking PAR2 recovery capacity", async |context| {
            use nzb_storage::RangeStore;
            let mut parity = Vec::new();
            let mut group = None;
            let mut damaged = BTreeMap::new();
            for artifact in downloads {
                if artifact.bytes == 0 && parity_name(&artifact.name).is_some() {
                    continue;
                }
                let staged = context.open(artifact).await?;
                let prefix = if artifact.bytes == 0 {
                    Vec::new()
                } else {
                    context.store.read_range(staged.key(), 0, artifact.bytes.min(64) as usize)
                        .await.map_err(storage_error)?
                };
                if let Some(key) = parity_key(&artifact.name, &prefix) {
                    if group.as_ref().is_some_and(|previous| *previous != key) {
                        return Ok(None);
                    }
                    group = Some(key);
                    parity.push(staged);
                } else if !artifact.complete {
                    damaged.insert(artifact.name.as_bytes(), staged);
                }
            }
            if damaged.is_empty() {
                return Ok(None);
            }
            let volumes = parity.iter().collect::<Vec<_>>();
            let message = if volumes.is_empty() {
                "Download has missing or damaged files and no PAR2 recovery data".into()
            } else {
                let Ok(set) = RecoverySet::read(&context.store, &volumes, &context.cancel).await else {
                    return Ok(None);
                };
                let available = set.recovery_slices();
                let executor = ServiceExecutor(self.env.service("PAR2")?);
                let verified = set.verify_parallel(&executor, |name| damaged.get(name), &context.cancel)
                    .await.map_err(|err| error(err.to_string()))?;
                let missing = set.files().iter().zip(verified.files())
                    .filter(|(file, _)| damaged.contains_key(file.name.as_slice()))
                    .flat_map(|(_, status)| &status.blocks)
                    .filter(|&&block| block != nzb_par2::BlockStatus::Verified)
                    .count();
                if missing <= available {
                    return Ok(None);
                }
                format!("Insufficient PAR2 recovery: {missing} missing or damaged blocks, {available} recovery blocks available")
            };

            // A filename hint alone cannot rule out an obfuscated parity volume.
            // Read only the first article of each pending file when an abort is possible.
            if !remaining.is_empty() {
                let index = context.index().await?;
                let settings = config::snapshot(&self.env, context.db, self.id.as_str()).await?;
                for &number in remaining {
                    let file = &index.files()[number];
                    let Some(probe) = download::probe_file(&self.env, context, file, &settings.servers, progress).await else {
                        return Ok(None);
                    };
                    let name = output_name(&probe.meta.name, Some(&file.subject));
                    if probe.parity_header || parity_name(name).is_some() || damaged.contains_key(name.as_bytes()) {
                        return Ok(None);
                    }
                }
            }
            Ok(Some(message))
        }).await?.flatten())
    }

    async fn verify(&self, downloads: Vec<Artifact>) -> Result<Option<Vec<Artifact>>> {
        self.phase("Verifying and repairing", async |context| {
            use nzb_storage::RangeStore;
            let mut files = BTreeMap::new();
            let mut parity = BTreeMap::<String, Vec<StagedArtifact>>::new();
            let mut unknown = 0usize;
            for mut artifact in downloads {
                if artifact.bytes == 0 && parity_name(&artifact.name).is_some() {
                    continue;
                }
                if artifact.bytes != 0 {
                    let staged = context.open(&artifact).await?;
                    let prefix = context
                        .store
                        .read_range(staged.key(), 0, artifact.bytes.min(64) as usize)
                        .await
                        .map_err(storage_error)?;
                    if let Some(base) = parity_key(&artifact.name, &prefix) {
                        parity.entry(base).or_default().push(staged);
                        continue;
                    }
                    if !recognized_filename(&artifact.name) {
                        if let Some(extension) = signature_extension(&prefix) {
                            artifact.name = format!(
                                "{}.{extension}",
                                artifact.scope.rsplit('-').next().unwrap_or("file")
                            );
                        }
                    }
                }
                if artifact.name.is_empty() {
                    unknown += 1;
                    artifact.name = format!("unknown-{}", artifact.scope);
                }
                if files.insert(artifact.name.clone(), artifact).is_some() {
                    return Err(error("duplicate downloaded filename"));
                }
            }
            let scope = format!("{}-repair", self.id);
            let journal = context.journal();
            let mut job = context.fresh(&journal, &scope).await?;
            let mut group = 0;
            for volumes in parity.values() {
                let volumes = volumes.iter().collect::<Vec<_>>();
                let set = match RecoverySet::read(&context.store, &volumes, &context.cancel).await {
                    Ok(set) => set,
                    Err(nzb_par2::Error::MissingIndex(_)) => continue,
                    Err(err) => return Err(error(err.to_string())),
                };
                match_parity_names(context, &set, &mut files, &mut unknown).await?;
                let mut inputs = BTreeMap::new();
                for file in set.files() {
                    if let Ok(name) = std::str::from_utf8(&file.name) {
                        if let Some(artifact) = files.get(name) {
                            inputs.insert(file.name.as_slice(), context.open(artifact).await?);
                        }
                    }
                }
                let executor = ServiceExecutor(self.env.service("PAR2")?);
                let verified = set
                    .verify_parallel(&executor, |name| inputs.get(name), &context.cancel)
                    .await
                    .map_err(|e| error(e.to_string()))?;
                let mut missing = Vec::new();
                for (position, file) in verified.files().iter().enumerate() {
                    if file.complete {
                        if let Ok(name) = std::str::from_utf8(&set.files()[position].name) {
                            if let Some(artifact) = files.get_mut(name) {
                                artifact.complete = true;
                            }
                        }
                    } else {
                        if position >= set.recoverable_files() {
                            return Err(error("PAR2 found damage outside its recoverable files"));
                        }
                        missing.push((position, format!("group-{group}/file-{position}")));
                    }
                }
                if !missing.is_empty() {
                    let plan = verified.repair_plan().map_err(|e| error(e.to_string()))?;
                    let repaired = plan
                        .stage_files(
                            &executor,
                            &context.store,
                            &mut job,
                            &missing,
                            &context.cancel,
                        )
                        .await
                        .map_err(|e| error(e.to_string()))?;
                    for ((position, key), result) in missing.into_iter().zip(repaired) {
                        let name = std::str::from_utf8(&set.files()[position].name)
                            .ok()
                            .filter(|name| safe_name(name))
                            .ok_or_else(|| error("invalid PAR2 filename"))?
                            .to_owned();
                        files.insert(
                            name.clone(),
                            Artifact {
                                scope: scope.clone(),
                                key,
                                name,
                                bytes: result.bytes(),
                                complete: true,
                            },
                        );
                    }
                }
                group += 1;
            }

            if unknown != 0
                || files.is_empty()
                || files.len() > MAX_FILES
                || files.values().any(|part| !part.complete)
            {
                return Err(error(
                    "download has missing or damaged files without usable recovery data",
                ));
            }
            Ok(files.into_values().collect())
        })
        .await
    }

    async fn unpack(&self, scope: &str, archive: Unpack<'_>, direct: bool) -> Result<Option<bool>> {
        self.phase(
            if direct {
                "Direct Unpack"
            } else {
                "Extracting archives"
            },
            async |context| {
                let journal = context.journal();
                let mut volumes = Vec::new();
                let prefix = match &archive {
                    Unpack::Ready(archive) => {
                        for volume in &archive.volumes {
                            volumes.push(context.open(volume).await?);
                        }
                        &archive.prefix
                    }
                    Unpack::Rar(plan, _) => &plan.archive.prefix,
                };
                let index = context.index().await?;
                let settings = config::snapshot(&self.env, context.db, &self.id).await?;
                let password = context.db.archive_password(&self.env, &self.id).await?;
                let mut seen = BTreeSet::new();
                let mut passwords = index
                    .metadata
                    .iter()
                    .filter(|entry| {
                        entry.kind.eq_ignore_ascii_case("password")
                            && !entry.value.is_empty()
                            && entry.value.len() <= 256
                    })
                    .map(|entry| entry.value.as_str())
                    .take(4);
                let first = password.as_deref().or_else(|| passwords.next());
                let candidates = std::iter::once(first)
                    .chain(passwords.map(Some))
                    .chain(
                        settings
                            .passwords
                            .iter()
                            .flatten()
                            .map(|password| Some(password.as_str())),
                    )
                    .filter(|password| seen.insert(*password));
                let mut candidates = candidates.peekable();
                let volumes = volumes.iter().collect::<Vec<_>>();
                let entries = loop {
                    let pool = crate::window::DictionaryPool::new(&self.env, direct)?;
                    let password = candidates.next().expect("at least one attempt");
                    let mut job = context.fresh(&journal, scope).await?;
                    let entries = match archive {
                        Unpack::Ready(_) => {
                            nzb_unpack::stage_archive_with_pool(
                                &context.store,
                                &mut job,
                                &volumes,
                                prefix,
                                |_| password.map(str::to_owned),
                                &context.cancel,
                                Some(&pool),
                            )
                            .await
                        }
                        Unpack::Rar(plan, files) => {
                            nzb_unpack::stage_streaming_rar(
                                &context.store,
                                &mut job,
                                &direct::DirectVolumes {
                                    context,
                                    files,
                                    plan,
                                },
                                prefix,
                                password.map(str::to_owned),
                                &context.cancel,
                                &pool,
                            )
                            .await
                        }
                    };
                    pool.close().await;
                    match entries {
                        Ok(entries) => break entries,
                        Err(err) if err.is_password_error() && candidates.peek().is_some() => {}
                        Err(err) => return Err(error(err.to_string())),
                    }
                };
                let mut artifacts: Vec<_> = entries
                    .into_iter()
                    .map(|(name, artifact)| Artifact {
                        scope: scope.into(),
                        key: format!("unpacked/{name}"),
                        name,
                        bytes: artifact.bytes(),
                        complete: true,
                    })
                    .collect();
                normalize_archive_outputs(context, &mut artifacts, prefix).await?;
                let manifest = serde_json::to_vec(&artifacts)
                    .map_err(|_| error("could not record archive output"))?;
                if manifest.len() > MAX_MANIFEST || artifacts.is_empty() {
                    return Err(error("empty or oversized archive output manifest"));
                }
                // A manifest is bounded metadata. File payloads always use staging multipart writes.
                let key = manifest_key(scope);
                journal.track(&key, None).await.map_err(storage_error)?;
                context.store.0.put(key, manifest).execute().await?;
                Ok(true)
            },
        )
        .await
    }

    async fn output(&self, scope: Option<&str>, singles: Vec<Artifact>) -> Result<Option<String>> {
        self.phase("Publishing", async |context| {
            let job = context
                .db
                .job(&self.id)
                .await?
                .ok_or_else(|| error("missing job"))?;
            let settings = config::snapshot(&self.env, context.db, &self.id).await?;
            let directory = settings
                .category_rules
                .get(&job.category)
                .map(|rule| rule.directory.as_str())
                .filter(|directory| !directory.is_empty())
                .unwrap_or(&job.category);
            let root = job
                .output_prefix
                .unwrap_or_else(|| format!("{directory}/{}-{}", job.name, self.id));
            context
                .db
                .sql(
                    "UPDATE jobs SET output_prefix = ?1 WHERE id = ?2 AND output_prefix IS NULL",
                    &[root.as_str().into(), self.id.as_str().into()],
                )?
                .run()
                .await?;
            let (r2, s3);
            let destination: WorkerDestination<'_> = match &settings.destination {
                config::Destination::R2 => {
                    r2 = R2Store(self.env.bucket("COMPLETED")?);
                    Destination::R2(&r2)
                }
                config::Destination::S3 { external } => {
                    s3 = S3Store::new(external.config().map_err(storage_error)?, WorkerHttp);
                    Destination::ExternalS3(&s3)
                }
            };
            let artifacts = if let Some(scope) = scope {
                let key = manifest_key(scope);
                let manifest = context
                    .store
                    .0
                    .get(key)
                    .execute()
                    .await?
                    .ok_or_else(|| error("missing archive manifest"))?;
                if manifest.size() > MAX_MANIFEST as u64 {
                    return Err(error("oversized archive manifest"));
                }
                let body = manifest
                    .body()
                    .ok_or_else(|| error("missing archive manifest body"))?
                    .bytes()
                    .await?;
                serde_json::from_slice(&body).map_err(|_| error("invalid archive manifest"))?
            } else {
                singles
            };
            let journal = context.journal();
            let mut current_scope = String::new();
            let mut stage = None;
            for artifact in artifacts {
                if current_scope != artifact.scope {
                    stage = Some(
                        StagingJob::resume(
                            &context.store,
                            &journal,
                            &artifact.scope,
                            &context.cancel,
                        )
                        .await
                        .map_err(storage_error)?,
                    );
                    current_scope = artifact.scope.clone();
                }
                let stage = stage.as_ref().expect("output scope has been loaded");
                let staged = stage
                    .artifact(&artifact.key, artifact.bytes)
                    .map_err(storage_error)?;
                let key = format!("{root}/{}", artifact.name);
                context
                    .db
                    .sql(
                        "INSERT OR IGNORE INTO final_objects VALUES (?, ?)",
                        &[self.id.as_str().into(), key.as_str().into()],
                    )?
                    .run()
                    .await?;
                stage
                    .publish(&staged, &key, &destination)
                    .await
                    .map_err(storage_error)?;
            }
            Ok(format!(
                "{}/{root}",
                settings.completed_path.trim_end_matches('/')
            ))
        })
        .await
    }
}

// worker-build exports Rust classes through its JavaScript adapter.
#[wasm_bindgen]
#[derive(Default)]
pub struct PipelineRunner;

#[wasm_bindgen]
impl PipelineRunner {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        Self
    }

    pub async fn run(
        &self,
        id: String,
        env: Env,
        workflow: WorkflowStep,
    ) -> std::result::Result<JsValue, JsValue> {
        let outcome = run(Pipeline { env, id }, &workflow).await?;
        Ok(serde_wasm_bindgen::to_value(&outcome)?)
    }
}

async fn run(pipeline: Pipeline, workflow: &WorkflowStep) -> Result<Outcome> {
    let cancelled = Outcome {
        output: None,
        download_bytes: None,
    };
    let db = Db::new(&pipeline.env)?;
    let pp = db
        .job(&pipeline.id)
        .await?
        .ok_or_else(|| error("job unavailable"))?
        .post_processing;
    let Some(sizes) = step(workflow, "read NZB file plan", {
        let pipeline = pipeline.clone();
        move || {
            let pipeline = pipeline.clone();
            async move { pipeline.ingest().await }
        }
    })
    .await?
    else {
        return Ok(cancelled);
    };
    let plans = if pp >= 2 {
        direct::plan(&sizes)
    } else {
        Vec::new()
    };
    let plans_empty = plans.is_empty();
    let ready = Rc::new(direct::Ready::new(sizes.len()));
    let downloads = async {
        let result = download_all(&pipeline, workflow, &sizes, &ready, !plans_empty, pp == 0).await;
        ready.finish();
        db.download_sample(&pipeline.id, 0, 0).await?;
        result
    };
    let direct_unpack = direct::run(&pipeline, workflow, ready.clone(), plans);
    let (downloads, extracted) = futures_util::future::join(downloads, direct_unpack).await;
    let Some((downloads, download_bytes)) = downloads? else {
        return Ok(cancelled);
    };

    let files = if pp == 0 {
        let mut names = BTreeSet::new();
        if downloads.iter().any(|file| {
            !file.complete || !safe_name(&file.name) || !names.insert(file.name.as_str())
        }) {
            return Err(error(
                "download has missing or damaged files or invalid filenames",
            ));
        }
        downloads
    } else {
        let Some(files) = step(workflow, "PAR2 verification and repair", {
            let pipeline = pipeline.clone();
            move || {
                let (pipeline, downloads) = (pipeline.clone(), downloads.clone());
                async move { pipeline.verify(downloads).await }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        files
    };

    let (archives, mut singles) = if pp >= 2 {
        group_archives(files)
    } else {
        (Vec::new(), files)
    };
    if pp == 2 {
        singles.extend(
            archives
                .iter()
                .flat_map(|archive| archive.volumes.iter().cloned()),
        );
    }
    let mut scopes = Vec::with_capacity(archives.len());
    for (position, archive) in archives.into_iter().enumerate() {
        if let Some((_, scope)) = extracted
            .iter()
            .find(|(candidate, _)| candidate == &archive)
        {
            scopes.push(scope.clone());
            continue;
        }
        let scope = format!("{}-unpack{position}", pipeline.id);
        let Some(true) = step(workflow, &format!("extract archive {position}"), {
            let (pipeline, scope) = (pipeline.clone(), scope.clone());
            move || {
                let (pipeline, archive, scope) = (pipeline.clone(), archive.clone(), scope.clone());
                async move {
                    pipeline
                        .unpack(&scope, Unpack::Ready(&archive), false)
                        .await
                }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        scopes.push(scope);
    }
    let Some(mut output) = step(workflow, "publish standalone files", {
        let pipeline = pipeline.clone();
        move || {
            let (pipeline, singles) = (pipeline.clone(), singles.clone());
            async move { pipeline.output(None, singles).await }
        }
    })
    .await?
    else {
        return Ok(cancelled);
    };
    for (position, scope) in scopes.into_iter().enumerate() {
        let Some(path) = step(workflow, &format!("publish archive {position}"), {
            let pipeline = pipeline.clone();
            move || {
                let (pipeline, scope) = (pipeline.clone(), scope.clone());
                async move { pipeline.output(Some(&scope), Vec::new()).await }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        output = path;
    }
    Ok(Outcome {
        output: Some(output),
        download_bytes: Some(download_bytes),
    })
}

async fn download_all(
    pipeline: &Pipeline,
    workflow: &WorkflowStep,
    files: &[FilePlan],
    ready: &direct::Ready,
    concurrent: bool,
    download_only: bool,
) -> Result<Option<(Vec<Artifact>, u64)>> {
    let mut download_bytes = 0u64;
    let mut downloads = Vec::with_capacity(files.len());
    let mut offset = 0;
    let mut steps = 0;
    let mut damaged_bytes = 0u64;
    let mut check_after = 0u64;
    // Keep the step sequence of workflows that checkpointed the old file plan.
    let early_recovery = files.first().is_some_and(|file| file.early_recovery);
    let abort_download_only = download_only && early_recovery;
    let mut order: Vec<_> = (0..files.len()).collect();
    if early_recovery && !download_only {
        order.sort_by_key(|&index| parity_name(&files[index].hint).is_none());
    }
    for (position, &index) in order.iter().enumerate() {
        let file = &files[index];
        let scope = format!("{}-d{index}", pipeline.id);
        let Some(upload) = step(workflow, &format!("open file {index}"), {
            let (pipeline, scope) = (pipeline.clone(), scope.clone());
            move || {
                let (pipeline, scope) = (pipeline.clone(), scope.clone());
                async move { pipeline.start_file(&scope).await }
            }
        })
        .await?
        else {
            return Ok(None);
        };
        let mut cursor = download::Cursor::default();
        let mut parts = Vec::new();
        for part in 1..=10_000u16 {
            steps += 1;
            if steps > MAX_DOWNLOAD_STEPS {
                return Err(error("NZB exceeds the workflow multipart step budget"));
            }
            // Low limits and scheduled pauses can extend the wall time of a multipart step.
            let Some(receipt) = step_with_timeout(
                workflow,
                &format!("download file {index} part {part}"),
                "7 days",
                {
                    let (pipeline, scope, upload, cursor) = (
                        pipeline.clone(),
                        scope.clone(),
                        upload.clone(),
                        cursor.clone(),
                    );
                    move || {
                        let (pipeline, scope, upload, cursor) = (
                            pipeline.clone(),
                            scope.clone(),
                            upload.clone(),
                            cursor.clone(),
                        );
                        async move {
                            pipeline
                                .download_part(
                                    index,
                                    part,
                                    (&scope, &upload),
                                    (cursor, offset),
                                    concurrent,
                                    abort_download_only,
                                )
                                .await
                        }
                    }
                },
            )
            .await?
            else {
                return Ok(None);
            };
            cursor = receipt.cursor;
            if abort_download_only && cursor.partial {
                return Err(error(
                    "Download has missing or damaged articles and recovery is disabled",
                ));
            }
            if let Some(etag) = receipt.etag {
                parts.push(Part { number: part, etag });
            }
            if receipt.done {
                break;
            }
            if part == 10_000 {
                return Err(error("file exceeds the R2 multipart part limit"));
            }
        }
        download_bytes = download_bytes.saturating_add(cursor.received);
        offset += file.bytes;
        let Some(artifact) = step(workflow, &format!("commit file {index}"), {
            let pipeline = pipeline.clone();
            move || {
                let (pipeline, scope, upload, cursor, parts) = (
                    pipeline.clone(),
                    scope.clone(),
                    upload.clone(),
                    cursor.clone(),
                    parts.clone(),
                );
                async move {
                    pipeline
                        .commit_file(index, scope, &upload, offset, cursor, &parts)
                        .await
                }
            }
        })
        .await?
        else {
            return Ok(None);
        };
        ready.commit(index, &artifact);
        let incomplete = !artifact.complete && parity_name(&artifact.name).is_none();
        if incomplete {
            damaged_bytes = damaged_bytes.saturating_add(artifact.bytes.max(file.bytes).max(1));
        }
        downloads.push(artifact);
        if early_recovery && !download_only && incomplete && damaged_bytes >= check_after {
            // Check the first damaged file, then wait for the damaged byte count to
            // double so rereading previous files stays linear in downloaded bytes.
            check_after = damaged_bytes.saturating_mul(2);
            let failure = step(workflow, &format!("check recovery after file {index}"), {
                let (pipeline, downloads, remaining) = (
                    pipeline.clone(),
                    downloads.clone(),
                    order[position + 1..].to_vec(),
                );
                move || {
                    let (pipeline, downloads, remaining) =
                        (pipeline.clone(), downloads.clone(), remaining.clone());
                    async move {
                        Ok(pipeline
                            .unrecoverable(&downloads, &remaining, offset)
                            .await
                            .unwrap_or_else(|_| {
                                worker::console_warn!(
                                    "Could not check recovery capacity during download"
                                );
                                None
                            }))
                    }
                }
            })
            .await?;
            if let Some(failure) = failure {
                return Err(error(failure));
            }
        }
    }

    Ok(Some((downloads, download_bytes)))
}

fn storage_error(err: nzb_storage::StorageError) -> worker::Error {
    error(err.to_string())
}

fn manifest_key(scope: &str) -> String {
    format!("_staging/{scope}/manifest.json")
}

fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 240
        && !name.contains(['/', '\\', ':'])
        && !name.chars().any(char::is_control)
        && !matches!(name, "." | "..")
}

fn parity_name(name: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".par2")?;
    if let Some((base, suffix)) = stem.rsplit_once(".vol") {
        if suffix.split_once('+').is_some_and(|(start, count)| {
            start.parse::<u32>().is_ok() && count.parse::<u32>().is_ok()
        }) {
            return Some(base.to_owned());
        }
    }
    Some(stem.to_owned())
}

fn parity_key(name: &str, prefix: &[u8]) -> Option<String> {
    nzb_par2::probe_set_id(prefix)
        .map(|id| hex_bytes(&id))
        .or_else(|| parity_name(name))
}

fn output_name<'a>(name: &'a str, subject: Option<&'a str>) -> &'a str {
    if name.is_empty() || !name.contains('.') {
        subject
            .and_then(subject_filename)
            .filter(|hint| name.is_empty() || recognized_filename(hint))
            .unwrap_or(name)
    } else {
        name
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Archive {
    prefix: String,
    format: &'static str,
    volumes: Vec<Artifact>,
}

fn group_archives(files: Vec<Artifact>) -> (Vec<Archive>, Vec<Artifact>) {
    let mut groups = BTreeMap::<(String, &str), Vec<(u32, Artifact)>>::new();
    let mut singles = Vec::new();
    for file in files {
        let lower = file.name.to_ascii_lowercase();
        let Some((base, format, number)) = archive_volume(&lower) else {
            singles.push(file);
            continue;
        };
        groups
            .entry((base.into(), format))
            .or_default()
            .push((number, file));
    }
    let mut prefixes = BTreeSet::new();
    let mut archives = Vec::new();
    for ((base, format), mut volumes) in groups {
        volumes.sort_by_key(|entry| entry.0);
        let mut prefix = base;
        if prefix.is_empty()
            || prefix == "."
            || prefix == ".."
            || !prefixes.insert(prefix.clone())
            || singles
                .iter()
                .any(|file| file.name.eq_ignore_ascii_case(&prefix))
        {
            let index = archives.len();
            prefix = format!("archive-{index}-{format}");
            while !prefixes.insert(prefix.clone())
                || singles
                    .iter()
                    .any(|file| file.name.eq_ignore_ascii_case(&prefix))
            {
                prefix.push('_');
            }
        }
        archives.push(Archive {
            prefix,
            format,
            volumes: volumes.into_iter().map(|entry| entry.1).collect(),
        });
    }
    (archives, singles)
}

fn archive_volume(name: &str) -> Option<(&str, &'static str, u32)> {
    let (base, extension) = name.rsplit_once('.')?;
    match extension {
        "rar" => {
            if let Some((stem, part)) = base.rsplit_once(".part") {
                if let Ok(number) = part.parse() {
                    return Some((stem, "rar", number));
                }
            }
            Some((base, "rar", 0))
        }
        "7z" => Some((base, "7z", 0)),
        "zip" => Some((base, "zip", u32::MAX)),
        other if other.len() == 3 => {
            let (prefix, tail) = other.split_at_checked(1)?;
            match prefix {
                "r" => Some((base, "rar", tail.parse::<u32>().ok()? + 1)),
                "z" => Some((base, "zip", tail.parse().ok()?)),
                _ => {
                    let number = other.parse().ok()?;
                    if let Some(stem) = base.strip_suffix(".7z") {
                        Some((stem, "7z", number))
                    } else {
                        base.strip_suffix(".zip").map(|stem| (stem, "zip", number))
                    }
                }
            }
        }
        _ => None,
    }
}

fn subject_filename(subject: &str) -> Option<&str> {
    let mut quoted = subject
        .split('"')
        .skip(1)
        .step_by(2)
        .filter(|name| safe_name(name));
    let first = quoted.next()?;
    std::iter::once(first)
        .chain(quoted)
        .find(|name| recognized_filename(name))
        .or(Some(first))
}

fn recognized_filename(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    archive_volume(&name).is_some() || parity_name(&name).is_some()
}

fn signature_extension(bytes: &[u8]) -> Option<&'static str> {
    match bytes {
        [b'R', b'a', b'r', b'!', 0x1a, 7, 0 | 1, ..] => Some("rar"),
        [b'7', b'z', 0xbc, 0xaf, 0x27, 0x1c, ..] => Some("7z"),
        [b'P', b'K', 3 | 5 | 7, 4 | 6 | 8, ..] => Some("zip"),
        _ => None,
    }
}

pub(crate) fn hex_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

async fn match_parity_names(
    context: &Phase<'_>,
    set: &RecoverySet<'_>,
    files: &mut BTreeMap<String, Artifact>,
    unknown: &mut usize,
) -> Result<()> {
    use md5::{Digest, Md5};
    use nzb_storage::RangeStore;

    let mut expected = BTreeMap::<_, Vec<_>>::new();
    let mut named = BTreeSet::new();
    for file in set.files() {
        if let Ok(name) = std::str::from_utf8(&file.name) {
            named.insert(name);
            if safe_name(name) && !files.contains_key(name) && file.length != 0 {
                expected
                    .entry(file.length)
                    .or_default()
                    .push((file.first_16k_md5, name));
            }
        }
    }
    let mut matches = BTreeMap::<_, Vec<_>>::new();
    for (name, artifact) in files.iter() {
        let Some(wanted) = expected.get(&artifact.bytes) else {
            continue;
        };
        if named.contains(name.as_str()) {
            continue;
        }
        let staged = context.open(artifact).await?;
        let bytes = context
            .store
            .read_range(staged.key(), 0, artifact.bytes.min(16_384) as usize)
            .await
            .map_err(storage_error)?;
        let digest: [u8; 16] = Md5::digest(&bytes).into();
        let mut matching = wanted.iter().filter(|(hash, _)| *hash == digest);
        if let (Some((_, target)), None) = (matching.next(), matching.next()) {
            matches.entry(*target).or_default().push(name.clone());
        }
    }
    for (target, names) in matches {
        if let [old] = names.as_slice() {
            let mut artifact = files.remove(old).expect("matched file exists");
            if old == &format!("unknown-{}", artifact.scope) {
                *unknown -= 1;
            }
            artifact.name = target.into();
            files.insert(artifact.name.clone(), artifact);
        }
    }
    Ok(())
}

async fn normalize_archive_outputs(
    context: &Phase<'_>,
    artifacts: &mut [Artifact],
    prefix: &str,
) -> Result<()> {
    use nzb_storage::RangeStore;

    // A single opaque payload can inherit the download title once its bytes
    // identify a supported media format. Leave ambiguous multi-file names alone.
    let [artifact] = artifacts else { return Ok(()) };
    let leaf = artifact.name.rsplit('/').next().unwrap_or(&artifact.name);
    let stem = leaf.split_once('.').map_or(leaf, |(stem, _)| stem);
    let opaque = stem.len() >= 24 && stem.bytes().all(|byte| byte.is_ascii_hexdigit());
    if !opaque || artifact.bytes < 12 {
        return Ok(());
    }
    let input = context.open(artifact).await?;
    let head = context
        .store
        .read_range(input.key(), 0, 12)
        .await
        .map_err(storage_error)?;
    let extension = if head.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
        "mkv"
    } else if head.get(4..8) == Some(b"ftyp") {
        "mp4"
    } else if head.starts_with(b"fLaC") {
        "flac"
    } else {
        return Ok(());
    };
    let job = context
        .db
        .job(context.id)
        .await?
        .ok_or_else(|| error("missing job"))?;
    artifact.name = format!("{prefix}/{}.{extension}", job.name);
    Ok(())
}
