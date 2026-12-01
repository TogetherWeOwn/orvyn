use std::{
    collections::{BTreeMap, BTreeSet},
    ops::AsyncFnOnce,
    pin::pin,
    rc::Rc,
    time::Duration,
};

use futures_util::future::{select, Either};
use nzb_index::NzbDocument;
use nzb_par2::{workers::ServiceExecutor, DownloadDigest, RecoverySet};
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
    db::{ClaimedPhase, Db, FinalJournal, Journal, LiveControls},
    download, error,
    runtime::{step, step_with_timeout, WorkflowStep},
    staging,
};

mod checks;
mod direct;
mod failed;
mod join;
mod nested;
mod publication;

pub(crate) use checks::{DigestCheckpoint, DownloadHash};
pub(crate) use failed::{failed_output, FAILED_PREFIX};
pub(crate) use publication::root_path;

pub const MAX_INDEX: usize = 2 * 1024 * 1024;
pub const MAX_FILES: usize = 512;
/// How often a running phase checks whether its job is being cancelled.
const CANCEL_WATCH_SECONDS: u64 = 10;
const MAX_MANIFEST: usize = 8 * 1024 * 1024;

const MAX_DOWNLOAD_STEPS: usize = 22_000;
const PARTS_PER_STEP: u16 = 3;
const PREFLIGHT_WINDOW: usize = 256;

fn download_key(scope: &str) -> String {
    format!("_staging/{scope}/file")
}

#[derive(Serialize, Deserialize)]
struct PartReceipt {
    cursor: download::Cursor,
    etag: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    next_etags: Vec<Option<String>>,
    done: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<checks::DigestCheckpoint>,
}

#[derive(Serialize, Deserialize)]
struct DownloadCheckpoint<'a> {
    upload: std::borrow::Cow<'a, str>,
    first: u16,
    receipt: PartReceipt,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Artifact {
    scope: String,
    key: String,
    name: String,
    bytes: u64,
    complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<DownloadDigest>,
}

#[derive(Serialize, Deserialize)]
struct FilePlan {
    bytes: u64,
    hint: String,
    #[serde(default)]
    articles: usize,
    #[serde(default)]
    early_recovery: bool,
    #[serde(default)]
    output_planning: bool,
    #[serde(default)]
    defer_parity: bool,
    #[serde(default)]
    manual_order: bool,
    #[serde(default)]
    opaque_rar_grouping: bool,
    #[serde(default)]
    direct_destination: bool,
    #[serde(default)]
    grouped_download: bool,
}

enum Unpack<'a> {
    Ready(&'a Archive),
    Rar(&'a direct::PlannedArchive, &'a direct::Ready),
    Verify(&'a Archive),
}

#[derive(Serialize, Deserialize)]
pub struct Outcome {
    pub output: Option<String>,
    #[serde(default)]
    pub download_bytes: Option<u64>,
    #[serde(default)]
    pub hold: Option<Hold>,
    #[serde(default)]
    pub discard: bool,
    #[serde(default)]
    pub nested_jobs: u8,
    #[serde(default)]
    pub repair_failure: Option<failed::RepairFailure>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub enum Hold {
    Password,
    Extensions,
}

impl Hold {
    pub fn phase(self) -> &'static str {
        match self {
            Self::Password => "Waiting for archive password",
            Self::Extensions => "Waiting for extension policy",
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum Verified {
    Files(Vec<Artifact>),
    Fallback {
        unchecked_archives: Vec<Artifact>,
    },
    NeedRecovery {
        blocks: usize,
        group: Option<String>,
    },
    Unrepairable {
        repair_failure: String,
    },
}

#[derive(Clone)]
struct Pipeline {
    env: Env,
    id: String,
}

pub struct Phase<'a> {
    pub db: &'a Db,
    pub id: &'a str,
    grab_index: Option<&'a str>,
    file_order: Option<Vec<usize>>,
    pub cancel: CancellationToken,
    store: R2Store,
    env: &'a Env,
    snapshot: Option<String>,
    live: std::cell::RefCell<Option<LiveControls>>,
}

impl Phase<'_> {
    /// The job's configuration snapshot, read when the phase started. A job's
    /// snapshot does not change while it holds the queue slot.
    pub fn settings(&self) -> Result<config::Settings> {
        config::decode(self.env, self.snapshot.clone())
    }

    pub fn snapshot_digest(&self) -> Option<String> {
        self.snapshot.as_deref().map(config::digest)
    }

    /// The live controls read with the phase, handed out once.
    pub fn take_live(&self) -> Option<LiveControls> {
        self.live.borrow_mut().take()
    }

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
        let index = staging::load_index(self.env, &self.store.0, self.id, self.grab_index)
            .await?
            .ok_or_else(|| error("missing NZB index"))?;
        match &self.file_order {
            Some(order) => index
                .into_selection(order)
                .ok_or_else(|| error("invalid NZB file order")),
            None => Ok(index),
        }
    }

    fn file_id(&self, position: usize) -> usize {
        self.file_order
            .as_ref()
            .map_or(position, |order| order[position])
    }
}

impl Pipeline {
    async fn phase<T>(
        &self,
        name: &str,
        action: impl AsyncFnOnce(&Phase<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        let deadline = crate::meter::deadline();
        let meter = Rc::new(crate::meter::Meter::default());
        let result = crate::meter::scope(meter.clone(), self.metered_phase(name, action)).await;
        crate::receipts::record_step(&self.env, &self.id, name, &meter, deadline, result.is_err())
            .await;
        result
    }

    async fn metered_phase<T>(
        &self,
        name: &str,
        action: impl AsyncFnOnce(&Phase<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        let db = Db::new(&self.env)?;
        let post_processing = matches!(
            name,
            "Verifying and repairing"
                | "Extracting archives"
                | "Preparing output"
                | "Publishing"
                | "Retaining failed repair files"
        );
        // Ordinary phases record their name in the same statement that reads the
        // job, its snapshot and the live download controls.
        let records_phase = !post_processing && name != "Publishing";
        // Counters left by an earlier download in this isolate are written once due.
        crate::download::flush_stats(&db, false).await;
        let claimed = loop {
            let claimed = db
                .claim_phase(&self.id, records_phase.then_some(name))
                .await?
                .ok_or_else(|| error("job unavailable"))?;
            let active = &claimed.job;
            if active.state == "cancelling" {
                return Ok(None);
            }
            if active.running == 0 {
                return Err(error("waiting for the job to regain the queue slot"));
            }
            if !post_processing || !crate::scheduler::post_processing_paused(&db).await? {
                break claimed;
            }
            if active.phase != "Waiting for post-processing" {
                db.progress(&self.id, "Waiting for post-processing", active.done_bytes)
                    .await?;
            }
            Delay::from(crate::runtime::poll_interval(
                &self.env,
                Duration::from_secs(10),
            ))
            .await;
        };
        let ClaimedPhase {
            job: active,
            snapshot,
            live,
        } = claimed;
        crate::meter::started(active.attempt);
        if post_processing {
            use crate::notifications::{events, Kind};
            if events::from_job(&self.env, &db, &active, Kind::Processing)
                .await
                .is_err()
            {
                nzb_core::observability::note("post_processing_event_write_failed");
            }
        }
        if name == "Publishing" {
            if !db.begin_publication(&self.id).await? {
                return Ok(None);
            }
        } else if !records_phase {
            db.progress(&self.id, name, active.done_bytes).await?;
        }
        let context = Phase {
            db: &db,
            id: &self.id,
            grab_index: active.grab_index_key.as_deref(),
            file_order: crate::queue_files::selection(&active)?,
            cancel: CancellationToken::new(),
            store: R2Store(self.env.bucket("STAGING")?),
            env: &self.env,
            snapshot,
            live: std::cell::RefCell::new(Some(live)),
        };
        let watch = async {
            loop {
                Delay::from(crate::runtime::poll_interval(
                    &self.env,
                    Duration::from_secs(CANCEL_WATCH_SECONDS),
                ))
                .await;
                if let Ok(Some(state)) = db.job_state(&self.id).await {
                    if state == "cancelling" {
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
        // A failed or cancelled step may be retried in another isolate.
        crate::download::flush_stats(&db, cancelled || result.is_err()).await;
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
            let settings = context.settings()?;
            let direct_destination = publication::streamable(&settings.output)
                && settings.passwords.iter().flatten().all(String::is_empty)
                && !index
                    .metadata
                    .iter()
                    .any(|entry| entry.kind.eq_ignore_ascii_case("password"))
                && context
                    .db
                    .archive_password(context.env, context.id)
                    .await?
                    .is_none();
            Ok(index
                .files()
                .iter()
                .map(|file| FilePlan {
                    bytes: file.total_bytes(),
                    hint: subject_filename(&file.subject).unwrap_or_default().into(),
                    articles: file.segments().len(),
                    early_recovery: true,
                    output_planning: true,
                    defer_parity: !settings.output.download_all_parity,
                    manual_order: context.file_order.is_some(),
                    opaque_rar_grouping: true,
                    direct_destination,
                    grouped_download: true,
                })
                .collect())
        })
        .await
    }

    async fn preflight(&self, number: usize, start: usize) -> Result<Option<usize>> {
        self.phase("Checking article availability", async |context| {
            let index = context.index().await?;
            let file = index
                .files()
                .get(number)
                .ok_or_else(|| error("missing indexed file"))?;
            let segments = file.segments();
            let window = segments
                .get(start..(start + PREFLIGHT_WINDOW).min(segments.len()))
                .ok_or_else(|| error("missing indexed articles"))?;
            let settings = context.settings()?;
            download::missing_articles(context, &self.env, &settings, file, window).await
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

    async fn download_parts(
        &self,
        number: usize,
        parts: std::ops::Range<u16>,
        multipart: (&str, &str),
        (cursor, prior, digest): (download::Cursor, u64, Option<checks::DigestCheckpoint>),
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
            let settings = context.settings()?;
            let file_id = context.file_id(number);
            let stored: Option<String> = context.db.sql(
                "SELECT download_checkpoint FROM job_file_progress
                 JOIN jobs ON jobs.id = job_file_progress.job_id AND jobs.attempt = job_file_progress.attempt
                 WHERE job_id = ?1 AND file_id = ?2 AND download_checkpoint IS NOT NULL",
                &[self.id.as_str().into(), (file_id as u32).into()],
            )?.first(Some("download_checkpoint")).await?;
            let stored = stored.as_deref().map(serde_json::from_str::<DownloadCheckpoint<'_>>).transpose()?
                .filter(|stored| stored.upload == upload && stored.first == parts.start);
            let (mut part, mut receipt) = if let Some(stored) = stored {
                let part = parts.start + 1 + stored.receipt.next_etags.len() as u16;
                if part >= parts.end || stored.receipt.done {
                    return Ok(stored.receipt);
                }
                (part, stored.receipt)
            } else {
                (parts.start, PartReceipt { cursor, etag: None, next_etags: Vec::new(), done: false, digest })
            };
            let mut download = download::FileStream::new(
                &self.env,
                context,
                file,
                &settings,
                (receipt.cursor.clone(), prior, receipt.digest.clone()),
                concurrent,
            )?;
            let name: String = subject_filename(&file.subject).unwrap_or(&file.subject).chars().take(240).collect();
            let key = download_key(scope);
            while part < parts.end {
                // Commit the first part before prefetching articles belonging to
                // later parts. A retry of a later part resumes from its journal.
                let more_parts = if part == 1 { 0 } else { usize::from(parts.end - part - 1) };
                let (body, eof) = download.part(more_parts).await?;
                let damaged = download_only && download.cursor.partial;
                let etag = if body.is_empty() || damaged {
                    None
                } else if context.cancel.is_cancelled() {
                    return Err(storage_error(nzb_storage::StorageError::Cancelled));
                } else {
                    let etag = context
                        .store
                        .upload_part(&key, upload, part, &body)
                        .await
                        .map_err(storage_error)?;
                    crate::meter::processed(body.len() as u64);
                    Some(etag)
                };
                if part == parts.start {
                    receipt.etag = etag;
                } else {
                    receipt.next_etags.push(etag);
                }
                (receipt.cursor, receipt.digest) = download.checkpoint();
                receipt.done = eof || damaged;
                let progress = crate::queue_files::FileProgress {
                    file_id,
                    position: number,
                    name: name.clone(),
                    posted_at: file.date,
                    bytes: file.total_bytes(),
                    done_bytes: receipt.cursor.received,
                    complete: damaged.then_some(0),
                };
                let next = DownloadCheckpoint { upload: upload.into(), first: parts.start, receipt };
                context.db.file_progress(&self.id, &progress, prior + next.receipt.cursor.received, &serde_json::to_string(&next)?).await?;
                receipt = next.receipt;
                if receipt.done {
                    break;
                }
                part += 1;
            }
            Ok(receipt)
        })
        .await
    }

    async fn commit_file(
        &self,
        number: usize,
        scope: String,
        upload: &str,
        progress: u64,
        (cursor, digest): (download::Cursor, Option<checks::DigestCheckpoint>),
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
            context
                .db
                .file_committed(&self.id, context.file_id(number), &name, complete, progress)
                .await?;
            Ok(Artifact {
                scope,
                key: "file".into(),
                name,
                bytes: cursor.offset,
                complete,
                digest: digest
                    .filter(|_| complete)
                    .map(checks::DigestCheckpoint::finish),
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
                let executor = ServiceExecutor(self.env.service("PAR2")?, crate::meter::service_call);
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
                let settings = context.settings()?;
                for &number in remaining {
                    let file = &index.files()[number];
                    let Some(probe) = download::probe_file(&self.env, context, file, &settings, progress).await else {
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

    async fn verify(
        &self,
        downloads: Vec<Artifact>,
        deferred_groups: BTreeSet<String>,
        parity_hints: &BTreeMap<String, String>,
        keep_parity: bool,
    ) -> Result<Option<Verified>> {
        self.phase("Verifying and repairing", async |context| {
            use nzb_storage::RangeStore;
            let settings = context.settings()?;
            let policy = settings.output;
            let mut files = BTreeMap::new();
            let mut parity = BTreeMap::<String, ParityGroup>::new();
            let mut unknown = 0usize;
            let mut retained = Vec::new();
            let mut verified_groups = BTreeSet::new();
            crate::meter::processed(downloads.iter().map(|artifact| artifact.bytes).sum());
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
                    if let Some(key) = parity_key(&artifact.name, &prefix) {
                        let group = parity.entry(key).or_default();
                        group.volumes.push(staged);
                        if let Some(base) = parity_name(&artifact.name) {
                            group.names.insert(base);
                        }
                        if let Some(base) = parity_hints.get(&artifact.scope) {
                            group.names.insert(base.clone());
                        }
                        if keep_parity && artifact.complete && safe_name(&artifact.name) {
                            retained.push(artifact);
                        }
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
            for parity_group in parity.values() {
                let volumes = parity_group.volumes.iter().collect::<Vec<_>>();
                let set = match RecoverySet::read(&context.store, &volumes, &context.cancel).await {
                    Ok(set) => set,
                    Err(nzb_par2::Error::MissingIndex(_)) => continue,
                    Err(err) => return Err(error(err.to_string())),
                };
                verified_groups.extend(parity_group.names.iter().cloned());
                match_parity_names(context, &set, &mut files, &mut unknown).await?;
                let mut inputs = BTreeMap::new();
                for file in set.files() {
                    if let Ok(name) = std::str::from_utf8(&file.name) {
                        if let Some(artifact) = files.get(name) {
                            let digest = artifact.digest.as_ref().filter(|_| {
                                policy.quick_verify && !policy.quick_verify_ignored(name)
                            });
                            inputs.insert(
                                file.name.as_slice(),
                                (context.open(artifact).await?, digest.cloned()),
                            );
                        }
                    }
                }
                let executor =
                    ServiceExecutor(self.env.service("PAR2")?, crate::meter::service_call);
                let verified = set
                    .verify_parallel_with_digests(
                        &executor,
                        |name| {
                            inputs
                                .get(name)
                                .map(|(artifact, digest)| (artifact, digest.as_ref()))
                        },
                        &context.cancel,
                    )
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
                            return failed::unrepairable(
                                "PAR2 found damage outside its recoverable files",
                                policy.retain_failed_output,
                            )
                            .map(|repair_failure| Verified::Unrepairable { repair_failure });
                        }
                        missing.push((position, format!("group-{group}/file-{position}")));
                    }
                }
                if !missing.is_empty() {
                    let plan = match verified.repair_plan() {
                        Ok(plan) => plan,
                        Err(nzb_par2::Error::InsufficientRecovery { missing, available })
                            if !deferred_groups.is_empty() =>
                        {
                            return Ok(Verified::NeedRecovery {
                                blocks: missing.saturating_sub(available).max(1),
                                group: parity_group
                                    .names
                                    .intersection(&deferred_groups)
                                    .next()
                                    .cloned(),
                            });
                        }
                        Err(err) => {
                            return failed::plan_failure(err, policy.retain_failed_output)
                                .map(|repair_failure| Verified::Unrepairable { repair_failure });
                        }
                    };
                    let repaired = match plan
                        .stage_files(
                            &executor,
                            &context.store,
                            &mut job,
                            &missing,
                            &context.cancel,
                        )
                        .await
                    {
                        Ok(repaired) => repaired,
                        Err(err) => {
                            return failed::plan_failure(err, policy.retain_failed_output)
                                .map(|repair_failure| Verified::Unrepairable { repair_failure });
                        }
                    };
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
                                digest: None,
                            },
                        );
                    }
                }
                group += 1;
            }

            if let Some(unverified) = deferred_groups.difference(&verified_groups).next() {
                // An unverified index could hide an entire missing file or set.
                return Ok(Verified::NeedRecovery {
                    blocks: 1,
                    group: Some(unverified.clone()),
                });
            }
            if !deferred_groups.is_empty()
                && (unknown != 0 || files.values().any(|part| !part.complete))
            {
                return Ok(Verified::NeedRecovery {
                    blocks: 1,
                    group: None,
                });
            }
            if unknown != 0
                || files.is_empty()
                || files.len() > MAX_FILES
                || files.values().any(|part| !part.complete)
            {
                return failed::unrepairable(
                    "download has missing or damaged files without usable recovery data",
                    policy.retain_failed_output,
                )
                .map(|repair_failure| Verified::Unrepairable { repair_failure });
            }
            if group == 0 {
                checks::verify_sfv(context, &files).await?;
                Ok(Verified::Fallback {
                    unchecked_archives: files.into_values().chain(retained).collect(),
                })
            } else {
                Ok(Verified::Files(
                    files.into_values().chain(retained).collect(),
                ))
            }
        })
        .await
    }

    async fn group_opaque_rar(&self, mut archives: Vec<Archive>) -> Result<Option<Vec<Archive>>> {
        self.phase("Verifying and repairing", async |context| {
            let mut candidates = Vec::new();
            let mut staged = Vec::new();
            for (index, archive) in archives.iter().enumerate() {
                if archive.format == "rar" && archive.volumes.len() == 1 {
                    candidates.push(index);
                    staged.push(context.open(&archive.volumes[0]).await?);
                }
            }
            let inputs = staged.iter().collect::<Vec<_>>();
            let groups = nzb_unpack::opaque_rar_sets(&context.store, &inputs, &context.cancel)
                .await
                .map_err(|err| error(err.to_string()))?;
            for group in groups {
                let mut ordered = group.into_iter().map(|position| candidates[position]);
                let first = ordered
                    .next()
                    .expect("RAR group contains at least two volumes");
                for next in ordered {
                    let volume = archives[next].volumes.pop().expect("single RAR volume");
                    archives[first].volumes.push(volume);
                }
            }
            archives.retain(|archive| !archive.volumes.is_empty());
            Ok(archives)
        })
        .await
    }

    async fn unpack(
        &self,
        scope: &str,
        archive: Unpack<'_>,
        direct: bool,
        output_planning: bool,
    ) -> Result<Option<bool>> {
        if direct && crate::scheduler::post_processing_paused(&Db::new(&self.env)?).await? {
            // The normal extraction phase will use the complete staged archive after resume.
            return Ok(Some(false));
        }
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
                    Unpack::Ready(archive) | Unpack::Verify(archive) => {
                        for volume in &archive.volumes {
                            volumes.push(context.open(volume).await?);
                        }
                        &archive.prefix
                    }
                    Unpack::Rar(plan, _) => &plan.archive.prefix,
                };
                let index = context.index().await?;
                let settings = context.settings()?;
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
                    let entries = match archive {
                        Unpack::Verify(_) => nzb_unpack::verify_archive(
                            &context.store,
                            &volumes,
                            |_| password.map(str::to_owned),
                            &context.cancel,
                            Some(&pool),
                        )
                        .await
                        .map(|()| Vec::new()),
                        Unpack::Ready(_) => {
                            let mut job = context.fresh(&journal, scope).await?;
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
                            let mut job = context.fresh(&journal, scope).await?;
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
                        Err(err) if err.is_password_error() => {
                            if candidates.peek().is_none() {
                                if matches!(archive, Unpack::Verify(_)) {
                                    return Ok(true);
                                }
                                if output_planning
                                    && !direct
                                    && !matches!(
                                        settings.output.password_action,
                                        crate::output::PasswordAction::Fail
                                    )
                                {
                                    return Ok(false);
                                }
                                return Err(error("No supplied archive password worked"));
                            }
                        }
                        Err(err) => return Err(error(err.to_string())),
                    }
                };
                if matches!(archive, Unpack::Verify(_)) {
                    return Ok(true);
                }
                let mut artifacts: Vec<_> = entries
                    .into_iter()
                    .map(|(name, artifact)| Artifact {
                        scope: scope.into(),
                        key: format!("unpacked/{name}"),
                        name,
                        bytes: artifact.bytes(),
                        complete: true,
                        digest: None,
                    })
                    .collect();
                crate::meter::processed(artifacts.iter().map(|artifact| artifact.bytes).sum());
                if !output_planning {
                    normalize_archive_outputs(context, &mut artifacts, prefix).await?;
                }
                context.write_manifest(scope, &artifacts).await?;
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
            let settings = context.settings()?;
            crate::history::record_destination(
                &self.env,
                context.db,
                &self.id,
                &settings.destination,
            )
            .await?;
            let directory = settings.category_directory(&job.category);
            let root = job
                .output_prefix
                .unwrap_or_else(|| format!("{directory}/{}-{}", job.name, self.id));
            if root.starts_with(FAILED_PREFIX) {
                return Err(error("invalid publication path"));
            }
            context
                .db
                .sql(
                    "UPDATE jobs SET output_prefix = ?1 WHERE id = ?2 AND output_prefix IS NULL",
                    &[root.as_str().into(), self.id.as_str().into()],
                )?
                .run()
                .await?;
            let (r2, s3, current);
            let destination: WorkerDestination<'_, crate::outbound::Client<'_>> =
                match &settings.destination {
                    config::Destination::R2 => {
                        r2 = R2Store(self.env.bucket("COMPLETED")?);
                        Destination::R2(&r2)
                    }
                    config::Destination::S3 { external } => {
                        current = config::current(&self.env, context.db).await?;
                        s3 = S3Store::new(
                            external.config().map_err(storage_error)?,
                            WorkerHttp(crate::outbound::Client::new(&current)),
                        );
                        Destination::ExternalS3(&s3)
                    }
                };
            let artifacts = if let Some(scope) = scope {
                context.read_manifest(scope).await?
            } else {
                singles
            };
            let journal = context.journal();
            let final_journal = FinalJournal {
                db: context.db,
                job_id: self.id.as_str(),
            };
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
                stage
                    .publish_journaled(&staged, &key, &destination, &final_journal)
                    .await
                    .map_err(storage_error)?;
                crate::meter::output(artifact.bytes);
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
#[cfg_attr(not(feature = "articles-worker"), wasm_bindgen)]
#[derive(Default)]
pub struct PipelineRunner;

#[cfg_attr(not(feature = "articles-worker"), wasm_bindgen)]
impl PipelineRunner {
    #[cfg_attr(not(feature = "articles-worker"), wasm_bindgen(constructor))]
    pub fn new() -> Self {
        Self
    }

    pub async fn run(
        &self,
        id: String,
        env: Env,
        workflow: WorkflowStep,
    ) -> std::result::Result<JsValue, JsValue> {
        use nzb_core::observability::{self, split_failure, Observation};
        let context = Observation::job("control", &id, "download pipeline");
        let outcome =
            observability::scope(Some(context.clone()), run(Pipeline { env, id }, &workflow))
                .await
                .and_then(|outcome| Ok(serde_wasm_bindgen::to_value(&outcome)?));
        match outcome {
            Ok(value) => {
                context.finish(200);
                Ok(value)
            }
            Err(error) => {
                let message = error.to_string();
                let (reference, _) = split_failure(&message);
                let safe = crate::runtime::safe_failure(&message);
                let message = if let Some(reference) = reference {
                    format!("[{reference}] {safe}")
                } else {
                    context.failure("pipeline_failed");
                    context.reference().failure(&safe)
                };
                Err(worker::js_sys::Error::new(&message).into())
            }
        }
    }
}

async fn run(pipeline: Pipeline, workflow: &WorkflowStep) -> Result<Outcome> {
    let cancelled = Outcome {
        output: None,
        download_bytes: None,
        hold: None,
        discard: false,
        nested_jobs: 0,
        repair_failure: None,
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
    let output_planning = sizes.first().is_some_and(|file| file.output_planning);
    let direct_destination = pp == 3 && sizes.first().is_some_and(|file| file.direct_destination);
    let settings = config::snapshot(&pipeline.env, &db, &pipeline.id).await?;
    let policy = settings.output;
    let mut plans = if pp >= 2 && (!output_planning || policy.direct_unpack) {
        direct::plan(&sizes)
            .into_iter()
            .filter(|plan| {
                archive_enabled(&policy, &plan.archive)
                    && !(direct_destination
                        && (!policy.deobfuscate || plan.archive.format == "zip"))
            })
            .collect()
    } else {
        Vec::new()
    };
    let plans_empty = plans.is_empty();
    let ready = Rc::new(direct::Ready::new(sizes.len()));
    let (mut primary, mut deferred): (Vec<_>, Vec<_>) = (0..sizes.len()).partition(|&index| {
        pp == 0 || !sizes[index].defer_parity || recovery_volume(&sizes[index].hint).is_none()
    });
    let early_recovery = sizes.first().is_some_and(|file| file.early_recovery);
    if early_recovery && pp != 0 && !sizes.first().is_some_and(|file| file.manual_order) {
        primary.sort_by_key(|&index| parity_name(&sizes[index].hint).is_none());
    }
    let pause_after = if policy.pause_download_during_processing {
        direct::pause_after(&mut plans, &primary)
    } else {
        BTreeMap::new()
    };
    let articles = primary.iter().map(|&index| sizes[index].articles).sum();
    let minimum = settings.download.minimum_completion_percent;
    let mut state = DownloadState::default();
    if settings.download.preflight {
        state.steps = primary
            .iter()
            .map(|&index| sizes[index].articles.div_ceil(PREFLIGHT_WINDOW))
            .sum();
        if state.steps > MAX_DOWNLOAD_STEPS {
            return Err(error("NZB exceeds the workflow step budget"));
        }
        let mut completion = Completion::new(articles, minimum.max(1));
        for &index in &primary {
            for start in (0..sizes[index].articles).step_by(PREFLIGHT_WINDOW) {
                let name = format!("check articles {index} from {start}");
                let Some(missing) = step_with_timeout(workflow, &name, "7 days", {
                    let pipeline = pipeline.clone();
                    move || {
                        let pipeline = pipeline.clone();
                        async move { pipeline.preflight(index, start).await }
                    }
                })
                .await?
                else {
                    return Ok(cancelled);
                };
                completion
                    .record(missing)
                    .map_err(|err| crate::runtime::checkpoint_failure(&name, err))?;
            }
        }
    }
    let mut completion = Completion::new(articles, minimum);
    let downloads = async {
        let result = download_batch(
            &pipeline,
            workflow,
            &sizes,
            &ready,
            &mut state,
            Batch {
                order: &primary,
                concurrent: !plans_empty && policy.direct_unpack_concurrency > 1,
                early_recovery: early_recovery
                    && policy.fast_fail
                    && deferred.is_empty()
                    && (pp == 0 || !policy.retain_failed_output),
                abort_download_only: early_recovery && pp == 0,
                completion: &mut completion,
                pause_after,
            },
        )
        .await;
        ready.finish();
        db.download_sample(&pipeline.id, 0, 0).await?;
        result
    };
    let direct_unpack = direct::run(
        &pipeline,
        workflow,
        ready.clone(),
        plans,
        output_planning,
        policy.direct_unpack_concurrency,
    );
    let (downloaded, extracted) = futures_util::future::join(downloads, direct_unpack).await;
    if !downloaded? {
        return Ok(cancelled);
    }
    let keep_parity = output_planning && policy.keep_parity;

    let (files, verify_only) = if pp == 0 {
        let mut names = BTreeSet::new();
        if state.artifacts.iter().any(|file| {
            !file.complete || !safe_name(&file.name) || !names.insert(file.name.as_str())
        }) {
            return Err(error(
                "download has missing or damaged files or invalid filenames",
            ));
        }
        (std::mem::take(&mut state.artifacts), false)
    } else {
        let parity_hints = Rc::new(if deferred.is_empty() {
            BTreeMap::new()
        } else {
            sizes
                .iter()
                .enumerate()
                .filter_map(|(index, file)| {
                    parity_name(&file.hint).map(|name| (format!("{}-d{index}", pipeline.id), name))
                })
                .collect()
        });
        let mut round = 0;
        loop {
            let groups = deferred
                .iter()
                .filter_map(|&index| parity_name(&sizes[index].hint))
                .collect::<BTreeSet<_>>();
            let name = if round == 0 {
                "PAR2 verification and repair".into()
            } else {
                format!("PAR2 verification after recovery {round}")
            };
            let Some(verified) = step_with_timeout(workflow, &name, "7 days", {
                let (pipeline, downloads, parity_hints) = (
                    pipeline.clone(),
                    state.artifacts.clone(),
                    parity_hints.clone(),
                );
                move || {
                    let (pipeline, downloads, groups, parity_hints) = (
                        pipeline.clone(),
                        downloads.clone(),
                        groups.clone(),
                        parity_hints.clone(),
                    );
                    async move {
                        pipeline
                            .verify(downloads, groups, &parity_hints, keep_parity)
                            .await
                    }
                }
            })
            .await?
            else {
                return Ok(cancelled);
            };
            let (blocks, group) = match verified {
                Verified::Files(files) => break (files, false),
                Verified::Fallback { unchecked_archives } => break (unchecked_archives, pp == 1),
                Verified::NeedRecovery { blocks, group } => (blocks, group),
                Verified::Unrepairable { repair_failure } => {
                    return pipeline
                        .retain_failed(workflow, state.artifacts, repair_failure, &name, cancelled)
                        .await;
                }
            };
            if let Some(group) = group {
                deferred.sort_by_cached_key(|&index| {
                    parity_name(&sizes[index].hint).as_deref() != Some(&group)
                });
            }
            // Use hinted slice counts to avoid rechecking after each undersized
            // volume. Increase the minimum batch size after bad or overlapping data.
            let mut advertised = 0usize;
            let minimum = 1usize << round.min(9);
            let take = deferred
                .iter()
                .enumerate()
                .find_map(|(position, &index)| {
                    advertised =
                        advertised.saturating_add(recovery_volume(&sizes[index].hint).unwrap_or(0));
                    (position + 1 >= minimum && advertised >= blocks).then_some(position + 1)
                })
                .unwrap_or(deferred.len());
            let batch = deferred.drain(..take).collect::<Vec<_>>();
            if !download_batch(
                &pipeline,
                workflow,
                &sizes,
                &ready,
                &mut state,
                Batch {
                    order: &batch,
                    concurrent: false,
                    early_recovery: false,
                    abort_download_only: false,
                    completion: &mut Completion::new(0, 0),
                    pause_after: BTreeMap::new(),
                },
            )
            .await?
            {
                return Ok(cancelled);
            }
            db.download_sample(&pipeline.id, 0, 0).await?;
            round += 1;
        }
    };

    let files = if pp >= 2 && (policy.join_numbered_parts || policy.join_transport_streams) {
        let Some(joined) = step_with_timeout(workflow, "join numbered files", "7 days", {
            let pipeline = pipeline.clone();
            move || {
                let pipeline = pipeline.clone();
                let files = files.clone();
                async move { pipeline.join_parts(files).await }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        joined
    } else {
        files
    };
    let (mut archives, mut singles) = if pp >= 2 || verify_only {
        group_archives(files)
    } else {
        (Vec::new(), files)
    };
    if sizes.first().is_some_and(|file| file.opaque_rar_grouping)
        && policy.unpack_rar
        && archives
            .iter()
            .filter(|archive| archive.format == "rar" && archive.volumes.len() == 1)
            .count()
            >= 2
    {
        let Some(grouped) = step(workflow, "recover opaque RAR sets", {
            let pipeline = pipeline.clone();
            move || {
                let (pipeline, archives) = (pipeline.clone(), archives.clone());
                async move {
                    match pipeline.group_opaque_rar(archives.clone()).await {
                        Ok(result) => Ok(result),
                        Err(_) => {
                            nzb_core::observability::note("rar_volume_detection_failed");
                            Ok(Some(archives))
                        }
                    }
                }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        archives = grouped;
    }
    {
        let mut disabled = Vec::new();
        archives.retain(|archive| {
            let enabled = archive_enabled(&policy, archive);
            if !enabled {
                disabled.extend(archive.volumes.iter().cloned());
            }
            enabled
        });
        singles.extend(disabled);
    }
    if pp == 2 || verify_only {
        singles.extend(
            archives
                .iter()
                .flat_map(|archive| archive.volumes.iter().cloned()),
        );
    }
    let mut stream_destination =
        direct_destination && !verify_only && !archives.is_empty() && singles.is_empty();
    if stream_destination && policy.deobfuscate {
        stream_destination = false;
        if archives.iter().all(|archive| archive.format == "zip") {
            let Some(static_names) = step(workflow, "check ZIP publication paths", {
                let (pipeline, archives) = (pipeline.clone(), archives.clone());
                move || {
                    let (pipeline, archives) = (pipeline.clone(), archives.clone());
                    async move { pipeline.archive_names_are_static(&archives).await }
                }
            })
            .await?
            else {
                return Ok(cancelled);
            };
            stream_destination = static_names;
        }
    }
    if stream_destination {
        let mut completed = Vec::new();
        let mut output = None;
        for (position, archive) in archives.into_iter().enumerate() {
            let scope = format!("{}-destination{position}", pipeline.id);
            let Some(path) = step_with_timeout(
                workflow,
                &format!("extract to destination {position}"),
                "7 days",
                {
                    let (pipeline, completed, scope) =
                        (pipeline.clone(), completed.clone(), scope.clone());
                    move || {
                        let (pipeline, completed, scope, archive) = (
                            pipeline.clone(),
                            completed.clone(),
                            scope.clone(),
                            archive.clone(),
                        );
                        async move {
                            pipeline
                                .extract_to_destination(&scope, &archive, &completed)
                                .await
                        }
                    }
                },
            )
            .await?
            else {
                return Ok(cancelled);
            };
            output = Some(path);
            completed.push(scope);
        }
        return Ok(Outcome {
            output,
            download_bytes: Some(state.bytes),
            ..cancelled
        });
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
        let Some(unpacked) = step_with_timeout(
            workflow,
            &format!("extract archive {position}"),
            "7 days",
            {
                let (pipeline, scope, archive) = (pipeline.clone(), scope.clone(), archive.clone());
                move || {
                    let (pipeline, archive, scope) =
                        (pipeline.clone(), archive.clone(), scope.clone());
                    async move {
                        let mode = if verify_only {
                            Unpack::Verify(&archive)
                        } else {
                            Unpack::Ready(&archive)
                        };
                        pipeline.unpack(&scope, mode, false, output_planning).await
                    }
                }
            },
        )
        .await?
        else {
            return Ok(cancelled);
        };
        if unpacked && !verify_only {
            scopes.push(scope);
        } else if !unpacked
            && matches!(policy.password_action, crate::output::PasswordAction::Pause)
        {
            return Ok(Outcome {
                hold: Some(Hold::Password),
                ..cancelled
            });
        } else if !unpacked && pp != 2 && !verify_only {
            singles.extend(archive.volumes);
        }
    }
    if pp >= 2 && policy.recursive_unpack {
        let mut budget = nested::MAX_ARCHIVES;
        for (position, scope) in scopes.iter_mut().enumerate() {
            let target = format!("{}-nested{position}", pipeline.id);
            let Some(expanded) = nested::expand(
                &pipeline,
                workflow,
                position,
                scope,
                &target,
                output_planning,
                &mut budget,
            )
            .await?
            else {
                return Ok(cancelled);
            };
            match expanded {
                nested::Expanded::Ready => *scope = target,
                nested::Expanded::Unchanged => {}
                nested::Expanded::Continue => unreachable!(),
                nested::Expanded::Hold => {
                    return Ok(Outcome {
                        hold: Some(Hold::Password),
                        ..cancelled
                    })
                }
            }
        }
    }
    if pp >= 2 && policy.verify_extracted_parity {
        for (position, scope) in scopes.iter_mut().enumerate() {
            let target = format!("{}-postrepair{position}", pipeline.id);
            let name = format!("verify extracted archive {position}");
            let Some(processed) = step_with_timeout(workflow, &name, "7 days", {
                let (pipeline, source, target) = (pipeline.clone(), scope.clone(), target.clone());
                move || {
                    let (pipeline, source, target) =
                        (pipeline.clone(), source.clone(), target.clone());
                    async move {
                        pipeline
                            .verify_extracted(
                                &source,
                                &target,
                                keep_parity,
                                policy.retain_failed_output,
                            )
                            .await
                    }
                }
            })
            .await?
            else {
                return Ok(cancelled);
            };
            match processed {
                checks::ExtractedVerification::Changed(true) => *scope = target,
                checks::ExtractedVerification::Changed(false) => {}
                checks::ExtractedVerification::Unrepairable { repair_failure } => {
                    return pipeline
                        .retain_failed(workflow, state.artifacts, repair_failure, &name, cancelled)
                        .await;
                }
            }
        }
    }
    if output_planning {
        let Some(prepared) = step_with_timeout(workflow, "prepare publication", "7 days", {
            let (pipeline, singles, scopes) = (pipeline.clone(), singles.clone(), scopes.clone());
            move || {
                let (pipeline, singles, scopes) =
                    (pipeline.clone(), singles.clone(), scopes.clone());
                async move { pipeline.prepare_output(singles, &scopes).await }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        match prepared {
            publication::Publication::Ready => {}
            publication::Publication::Cancelled => return Ok(cancelled),
            publication::Publication::NestedRejected => {
                return Err(crate::runtime::checkpoint_failure(
                    "prepare publication",
                    error("A nested NZB could not be queued because it duplicates another job"),
                ))
            }
            publication::Publication::Resubmitted(nested_jobs) => {
                return Ok(Outcome {
                    nested_jobs,
                    download_bytes: Some(state.bytes),
                    ..cancelled
                });
            }
            publication::Publication::Hold(hold) => {
                return Ok(Outcome {
                    hold: Some(hold),
                    ..cancelled
                })
            }
            publication::Publication::Abort => {
                return Ok(Outcome {
                    discard: true,
                    ..cancelled
                })
            }
        }
    }
    let Some(mut output) = step_with_timeout(workflow, "publish standalone files", "7 days", {
        let pipeline = pipeline.clone();
        move || {
            let (pipeline, singles) = (pipeline.clone(), singles.clone());
            async move {
                if output_planning {
                    let scope = publication::scope(&pipeline.id, 0);
                    pipeline.output(Some(&scope), Vec::new()).await
                } else {
                    pipeline.output(None, singles).await
                }
            }
        }
    })
    .await?
    else {
        return Ok(cancelled);
    };
    for (position, scope) in scopes.into_iter().enumerate() {
        let Some(path) = step_with_timeout(
            workflow,
            &format!("publish archive {position}"),
            "7 days",
            {
                let pipeline = pipeline.clone();
                move || {
                    let (pipeline, scope) = (pipeline.clone(), scope.clone());
                    async move {
                        let scope = if output_planning {
                            publication::scope(&pipeline.id, position + 1)
                        } else {
                            scope
                        };
                        pipeline.output(Some(&scope), Vec::new()).await
                    }
                }
            },
        )
        .await?
        else {
            return Ok(cancelled);
        };
        output = path;
    }
    Ok(Outcome {
        output: Some(output),
        download_bytes: Some(state.bytes),
        hold: None,
        discard: false,
        nested_jobs: 0,
        repair_failure: None,
    })
}

#[derive(Default)]
struct DownloadState {
    artifacts: Vec<Artifact>,
    bytes: u64,
    offset: u64,
    steps: usize,
}

struct Batch<'a> {
    order: &'a [usize],
    concurrent: bool,
    early_recovery: bool,
    abort_download_only: bool,
    completion: &'a mut Completion,
    pause_after: BTreeMap<usize, futures_channel::oneshot::Receiver<()>>,
}

struct Completion {
    missing: usize,
    allowed_missing: usize,
}

impl Completion {
    fn new(total: usize, minimum_percent: u8) -> Self {
        let allowed_missing = if minimum_percent == 0 {
            usize::MAX
        } else {
            total * usize::from(100 - minimum_percent) / 100
        };
        Self {
            missing: 0,
            allowed_missing,
        }
    }

    fn record(&mut self, missing: usize) -> Result<()> {
        self.missing += missing;
        if self.missing > self.allowed_missing {
            return Err(error(
                "Too many missing articles to meet the completion threshold",
            ));
        }
        Ok(())
    }
}

async fn download_batch(
    pipeline: &Pipeline,
    workflow: &WorkflowStep,
    files: &[FilePlan],
    ready: &direct::Ready,
    state: &mut DownloadState,
    batch: Batch<'_>,
) -> Result<bool> {
    let mut damaged_bytes = 0u64;
    let mut check_after = 0u64;
    let Batch {
        order,
        concurrent,
        early_recovery,
        abort_download_only,
        completion,
        mut pause_after,
    } = batch;
    for (position, &index) in order.iter().enumerate() {
        let file = &files[index];
        let offset = state.offset;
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
            return Ok(false);
        };
        let mut cursor = download::Cursor::default();
        let mut digest = None;
        let mut parts = Vec::new();
        let mut part = 1u16;
        let width = if file.grouped_download {
            PARTS_PER_STEP
        } else {
            1
        };
        loop {
            let budget = MAX_DOWNLOAD_STEPS.saturating_sub(state.steps);
            if budget == 0 {
                return Err(error("NZB exceeds the workflow step budget"));
            }
            let end = part + (10_001 - part).min(width).min(budget as u16);
            let name = if file.grouped_download {
                format!("download file {index} parts from {part}")
            } else {
                format!("download file {index} part {part}")
            };
            // Low limits and scheduled pauses can extend the wall time of a multipart step.
            let Some(receipt) = step_with_timeout(workflow, &name, "7 days", {
                let (pipeline, scope, upload, cursor, digest) = (
                    pipeline.clone(),
                    scope.clone(),
                    upload.clone(),
                    cursor.clone(),
                    digest.clone(),
                );
                move || {
                    let (pipeline, scope, upload, cursor, digest) = (
                        pipeline.clone(),
                        scope.clone(),
                        upload.clone(),
                        cursor.clone(),
                        digest.clone(),
                    );
                    async move {
                        pipeline
                            .download_parts(
                                index,
                                part..end,
                                (&scope, &upload),
                                (cursor, offset, digest),
                                concurrent,
                                abort_download_only,
                            )
                            .await
                    }
                }
            })
            .await?
            else {
                return Ok(false);
            };
            completion
                .record(receipt.cursor.missing_articles - cursor.missing_articles)
                .map_err(|err| crate::runtime::checkpoint_failure(&name, err))?;
            cursor = receipt.cursor;
            digest = receipt.digest;
            if abort_download_only && cursor.partial {
                return Err(crate::runtime::checkpoint_failure(
                    &name,
                    error("Download has missing or damaged articles and recovery is disabled"),
                ));
            }
            for etag in std::iter::once(receipt.etag).chain(receipt.next_etags) {
                if let Some(etag) = etag {
                    parts.push(Part { number: part, etag });
                }
                part += 1;
                state.steps += 1;
            }
            if receipt.done {
                break;
            }
            if part > 10_000 {
                return Err(error("file exceeds the R2 multipart part limit"));
            }
        }
        state.bytes = state.bytes.saturating_add(cursor.received);
        let offset = offset + file.bytes;
        state.offset = offset;
        let Some(artifact) = step(workflow, &format!("commit file {index}"), {
            let pipeline = pipeline.clone();
            move || {
                let (pipeline, scope, upload, cursor, digest, parts) = (
                    pipeline.clone(),
                    scope.clone(),
                    upload.clone(),
                    cursor.clone(),
                    digest.clone(),
                    parts.clone(),
                );
                async move {
                    pipeline
                        .commit_file(index, scope, &upload, offset, (cursor, digest), &parts)
                        .await
                }
            }
        })
        .await?
        else {
            return Ok(false);
        };
        ready.commit(index, &artifact);
        let incomplete = !artifact.complete && parity_name(&artifact.name).is_none();
        if incomplete {
            damaged_bytes = damaged_bytes.saturating_add(artifact.bytes.max(file.bytes).max(1));
        }
        state.artifacts.push(artifact);
        if early_recovery && !abort_download_only && incomplete && damaged_bytes >= check_after {
            // Check the first damaged file, then wait for the damaged byte count to
            // double so rereading previous files stays linear in downloaded bytes.
            check_after = damaged_bytes.saturating_mul(2);
            let name = format!("check recovery after file {index}");
            let failure = step(workflow, &name, {
                let (pipeline, downloads, remaining) = (
                    pipeline.clone(),
                    state.artifacts.clone(),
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
                                nzb_core::observability::note("recovery_capacity_check_failed");
                                None
                            }))
                    }
                }
            })
            .await?;
            if let Some(failure) = failure {
                return Err(crate::runtime::checkpoint_failure(&name, error(failure)));
            }
        }
        if let Some(resume) = pause_after.remove(&index) {
            let _ = resume.await;
        }
    }

    Ok(true)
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

fn recovery_volume(name: &str) -> Option<usize> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".par2")?;
    let (_, suffix) = stem.rsplit_once(".vol")?;
    let (start, count) = suffix.split_once('+')?;
    start.parse::<u32>().ok()?;
    count
        .parse::<u32>()
        .ok()
        .filter(|&count| count > 0)
        .map(|count| count as usize)
}

pub(crate) fn parity_name(name: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".par2")?;
    if recovery_volume(name).is_some() {
        return stem.rsplit_once(".vol").map(|(base, _)| base.to_owned());
    }
    Some(stem.to_owned())
}

#[derive(Default)]
struct ParityGroup {
    volumes: Vec<StagedArtifact>,
    names: BTreeSet<String>,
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

fn archive_enabled(policy: &crate::output::Policy, archive: &Archive) -> bool {
    match archive.format.as_str() {
        "rar" => policy.unpack_rar,
        "7z" => policy.unpack_7z,
        "tar" => policy.unpack_tar,
        _ => true,
    }
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
struct Archive {
    prefix: String,
    format: String,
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
            format: format.into(),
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
        "tar" => Some((base, "tar", 0)),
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
