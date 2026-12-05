use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::AsyncFnOnce,
    pin::pin,
    rc::Rc,
    time::Duration,
};

use futures_util::{
    future::{select, Either},
    StreamExt, TryStreamExt,
};
use nzb_core::observability::{self, Par2RecoveryDispatch};
use nzb_index::NzbDocument;
use nzb_par2::{workers::ServiceExecutor, CheckedFile, DownloadDigest, FileNames, RecoverySet};
use nzb_storage::{
    cleanup_job,
    s3::S3Store,
    workers::{R2Store, WorkerDestination, WorkerHttp},
    CancellationToken, CleanupJournal, Destination, MultipartStore, Part, StagedArtifact,
    StagedScopes, StagingJob,
};
use serde::{Deserialize, Serialize};
#[cfg(feature = "archive-worker")]
use wasm_bindgen::prelude::*;
use worker::{Delay, Env, Result, WorkerVersionMetadata};

use crate::{
    config,
    db::{ClaimedPhase, Db, FinalJournal, Journal, LiveControls},
    download, error,
    runtime::{step, step_with_timeout, step_with_timeout_and_attempt, WorkflowStep},
    staging,
};

mod checks;
mod compose;
mod direct;
mod failed;
mod join;
mod lane_plan;
mod nested;
mod publication;
mod rar5;
mod saved_names;
mod staged_generation;
mod stored;
mod volumes;

use staged_generation::StagedGeneration;
use volumes::archive_volume;

pub(crate) use checks::{DigestCheckpoint, DownloadHash};
pub(crate) use failed::{failed_output, FAILED_PREFIX};
pub(crate) use publication::root_path;
pub(crate) use rar5::cleanup_rar5_dictionary;
#[cfg(feature = "archive-worker")]
pub(crate) use rar5::extract_rar5_slice;
#[cfg(not(feature = "articles-worker"))]
pub(crate) use rar5::RAR5_DESTINATION_SUFFIX;

pub const MAX_INDEX: usize = 2 * 1024 * 1024;
pub const MAX_FILES: usize = 512;
/// How often a running phase checks whether its job is being cancelled.
const CANCEL_WATCH_SECONDS: u64 = 10;
const MAX_MANIFEST: usize = 8 * 1024 * 1024;

const MAX_DOWNLOAD_STEPS: usize = 22_000;
const PARTS_PER_STEP: u16 = 3;
/// Files downloaded at once by a grouped step, each in its own lane object. Lanes can share
/// an isolate, so this also bounds their combined part and article buffers.
const DOWNLOAD_LANES: usize = 3;
/// Parts one lane call downloads before returning its file open. This keeps each lane
/// invocation well inside its D1 query limit; the next step resumes the file.
const LANE_PARTS: u16 = 64;
/// Deadline for a lane called without one, as by a step from an older version.
const LANE_DEADLINE_MS: u64 = 15 * 60 * 1000;
/// Small files share download steps; this bounds the step's checkpoint size.
const MAX_FILES_PER_STEP: usize = 64;
/// D1 queries after which a download step ends at the next file boundary. Workers allow
/// 1,000 per invocation; speed-limit polling and progress writes count against it.
const STEP_D1_BUDGET: u32 = 400;
/// File probes in flight while verification sorts parity from data, below
/// the runtime's six open connections per invocation.
const PROBES_IN_FLIGHT: usize = 6;
/// Archives a job may publish early, each in its own Workflow step.
const MAX_EARLY_ARCHIVES: usize = 32;
/// Total volumes whose paths are checked in the first publication step, which bounds
/// the catalog's D1 queries added to that step.
const MAX_CHECKED_VOLUMES: usize = 8;
/// Pages of journaled outputs one withdrawal step deletes, kept within the D1 query limit.
const WITHDRAW_PAGES: usize = 12;
/// Post-processing can still be cancelled while early output is withdrawn.
const WITHDRAW_PHASE: &str = "Withdrawing early output";

#[derive(Deserialize)]
struct StagedKey {
    object_key: String,
}
const PREFLIGHT_WINDOW: usize = 256;
/// Bound the per-file provider setup even when every file has only one article.
const MAX_PREFLIGHT_FILES_PER_STEP: usize = 8;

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
    /// CRC-32 of each non-empty part committed by this receipt, in part order. `None` in a
    /// receipt journaled before part CRCs were recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    crcs: Option<Vec<u32>>,
    /// Identity returned by the single put that wrote this receipt's bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    single_put: Option<StagedGeneration>,
}

impl StagedGeneration {
    /// A completed multipart upload. Its response is not used to confirm the object.
    fn completed(object: worker::Object) -> Self {
        Self {
            etag: object.etag(),
            version: object.version(),
            size: None,
            uploaded_ms: None,
        }
    }

    /// A single put, whose response also confirms the object's size and upload time.
    fn put(object: worker::Object) -> Self {
        Self {
            size: Some(object.size()),
            uploaded_ms: Some(object.uploaded().as_millis()),
            ..Self::completed(object)
        }
    }
}

#[derive(Serialize, Deserialize)]
struct DownloadCheckpoint<'a> {
    upload: std::borrow::Cow<'a, str>,
    first: u16,
    receipt: PartReceipt,
}

/// Serializes exactly as [`DownloadCheckpoint`] without taking the receipt.
#[derive(Serialize)]
struct CheckpointRef<'a> {
    upload: &'a str,
    first: u16,
    receipt: &'a PartReceipt,
}

impl DownloadCheckpoint<'_> {
    fn into_owned(self) -> DownloadCheckpoint<'static> {
        DownloadCheckpoint {
            upload: self.upload.into_owned().into(),
            first: self.first,
            receipt: self.receipt,
        }
    }
}

#[derive(Default)]
struct StoredFile {
    checkpoint: Option<DownloadCheckpoint<'static>>,
    /// Recorded when the file was committed.
    committed: Option<Adopted>,
}

struct Adopted {
    name: String,
    complete: bool,
    /// Bytes received from the provider, as recorded by the download progress.
    received: u64,
}

/// A file whose download continues in the next step.
#[derive(Clone, Serialize, Deserialize)]
struct OpenFile {
    index: usize,
    upload: String,
    cursor: download::Cursor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<checks::DigestCheckpoint>,
    /// Committed multipart part numbers and their ETags.
    parts: Vec<(u16, String)>,
    /// CRC-32 of every committed part from the first, or `None` once a part lacks one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    crcs: Option<Vec<u32>>,
    next: u16,
}

/// Input of one download step: files in download order with their progress offset and size.
#[derive(Clone, Serialize, Deserialize)]
struct StepRequest {
    files: Vec<(usize, u64, u64)>,
    open: Option<OpenFile>,
    /// Files after which the step must end, such as scheduled processing pauses.
    stop_after: BTreeSet<usize>,
    /// Byte budget of the step, in multipart parts.
    parts: u16,
    /// Damaged bytes after which the step must end so recovery capacity is checked first.
    damage_check: Option<u64>,
    /// Missing articles the job may still tolerate. Past it the step stops before committing
    /// or signalling another file, so nothing is published from a job that has failed.
    missing_allowance: usize,
    /// Download lanes running at once, which split the bandwidth caps. Zero means one.
    #[serde(default)]
    share: u32,
    #[serde(default)]
    local_provider: bool,
}

impl StepRequest {
    /// Splits a grouped step into whole-file requests for its first `files` files. Each lane
    /// keeps the step's limits and paces to its share of the bandwidth caps. Lanes report job
    /// progress from the step's starting offset, so concurrent files never count the bytes
    /// of files still downloading before them.
    fn lanes(&self, lanes: usize, files: usize) -> Vec<StepRequest> {
        let start = self.files.first().map_or(0, |file| file.1);
        self.files
            .iter()
            .take(files)
            .map(|&(index, _, bytes)| StepRequest {
                files: vec![(index, start, bytes)],
                open: self.open.clone().filter(|open| open.index == index),
                stop_after: self.stop_after.clone(),
                parts: LANE_PARTS,
                damage_check: self.damage_check,
                missing_allowance: self.missing_allowance,
                share: lanes as u32,
                local_provider: false,
            })
            .collect()
    }
}

/// Joins lane receipts in file order. Files after the first one a lane left unfinished are
/// not reported; their committed uploads are adopted again by the step that reaches them.
fn join_lanes(receipts: Vec<StepReceipt>) -> StepReceipt {
    let mut joined = StepReceipt::default();
    for receipt in receipts {
        joined.missing += receipt.missing;
        joined.damaged |= receipt.damaged;
        let unfinished = lane_unfinished(&receipt);
        joined.committed.extend(receipt.committed);
        if unfinished {
            joined.open = receipt.open;
            break;
        }
    }
    joined
}

#[derive(Serialize, Deserialize)]
struct Committed {
    index: usize,
    artifact: Artifact,
    received: u64,
}

#[derive(Default, Serialize, Deserialize)]
struct StepReceipt {
    committed: Vec<Committed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    open: Option<OpenFile>,
    missing: usize,
    #[serde(default)]
    damaged: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct Artifact {
    scope: String,
    key: String,
    name: String,
    bytes: u64,
    complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<DownloadDigest>,
    /// CRC-32 of each `PART_SIZE` slice of a complete download and its staged object identity.
    /// Absent for repaired or adopted files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    crcs: Option<compose::PartCrcs>,
    /// When the downloaded file was committed to staging. A retried commit records a new
    /// time, so it is not part of the artifact's identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    landed_ms: Option<u64>,
}

impl PartialEq for Artifact {
    fn eq(&self, other: &Self) -> bool {
        (
            &self.scope,
            &self.key,
            &self.name,
            self.bytes,
            self.complete,
            &self.digest,
        ) == (
            &other.scope,
            &other.key,
            &other.name,
            other.bytes,
            other.complete,
            &other.digest,
        )
    }
}

impl Eq for Artifact {}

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
    /// Old ingest checkpoints keep the original publication step names.
    #[serde(default)]
    inline_r2_publication: bool,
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
    // Existing Workflow instances replay their saved file plan.
    #[serde(default)]
    overlap_rar5: bool,
    /// Old file plans keep the separate catalog step for multi-archive jobs.
    #[serde(default)]
    check_multi_archive_paths: bool,
    /// Old file plans replay the standalone publication checkpoint even when it is empty.
    #[serde(default)]
    skip_empty_standalone: bool,
    /// Old file plans replay the original per-window preflight checkpoints.
    #[serde(default)]
    pack_preflight: bool,
}

enum Unpack<'a> {
    Ready(&'a Archive),
    Rar(&'a direct::PlannedArchive, &'a direct::Ready),
    Verify(&'a Archive),
}

#[derive(Default, Serialize, Deserialize)]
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
    #[serde(default, rename = "repair_failure")]
    pub failure: Option<failed::OutcomeFailure>,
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
    /// Files no usable PAR2 set covers, which still need the archive check, and the files a
    /// set did verify.
    Fallback {
        unchecked_archives: Vec<Artifact>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        verified: Vec<Artifact>,
        /// PAR2 files kept for publication, which are never archive volumes.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        retained: Vec<Artifact>,
    },
    NeedRecovery {
        blocks: usize,
        group: Option<String>,
        /// Block results the pass after recovery reuses.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        checked: Vec<CheckedFile>,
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
    job: &'a crate::db::Job,
    grab_index: Option<&'a str>,
    file_order: Option<Vec<usize>>,
    pub cancel: CancellationToken,
    store: R2Store,
    env: &'a Env,
    snapshot: Option<String>,
    live: std::cell::RefCell<Option<LiveControls>>,
}

impl Phase<'_> {
    pub(crate) fn attempt(&self) -> u32 {
        self.job.attempt
    }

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

    /// Each STAT source can seed its controls from the phase read while it is fresh.
    pub(crate) fn preflight_live(&self) -> Option<LiveControls> {
        self.live.borrow().clone()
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

    /// [Self::open], from `scopes` when it loaded the artifact's scope.
    async fn open_from(
        &self,
        scopes: &StagedScopes,
        artifact: &Artifact,
    ) -> Result<StagedArtifact> {
        match scopes.artifact(&artifact.scope, &artifact.key, artifact.bytes) {
            Some(staged) => staged.map_err(storage_error),
            None => self.open(artifact).await,
        }
    }

    /// Validate the archive's staged keys in batches, preserving volume order.
    async fn open_archive(&self, archive: &Archive) -> Result<Vec<StagedArtifact>> {
        let scopes = StagedScopes::load(
            &self.journal(),
            archive
                .volumes
                .iter()
                .map(|artifact| (artifact.scope.as_str(), artifact.key.as_str())),
        )
        .await
        .map_err(storage_error)?;
        let mut volumes = Vec::with_capacity(archive.volumes.len());
        for artifact in &archive.volumes {
            volumes.push(self.open_from(&scopes, artifact).await?);
        }
        Ok(volumes)
    }

    async fn index(&self) -> Result<Rc<NzbDocument>> {
        // An upload's index write may land just after its job is released to the queue, so a
        // missing index is read again briefly before the step falls back to its retry backoff.
        let mut waits = 0;
        loop {
            let index = staging::load_index_cached(
                self.env,
                &self.store.0,
                self.id,
                self.grab_index,
                self.file_order.as_deref(),
            )
            .await?;
            match index {
                Some(index) => return Ok(index),
                None if waits < INDEX_WAITS => {
                    waits += 1;
                    Delay::from(INDEX_WAIT).await;
                }
                None => return Err(error("missing NZB index")),
            }
        }
    }

    fn file_id(&self, position: usize) -> usize {
        self.file_order
            .as_ref()
            .map_or(position, |order| order[position])
    }
}

const INDEX_WAITS: u32 = 6;
const INDEX_WAIT: Duration = Duration::from_millis(250);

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
        // Publishing changes the phase after its pause and notification checks.
        let records_phase = name != "Publishing";
        // Counters left by an earlier download in this isolate are written once due.
        crate::download::flush_stats(&db, false).await;
        let claimed = loop {
            let claimed = db
                .claim_phase(&self.id, records_phase.then_some(name), post_processing)
                .await?
                .ok_or_else(|| error("job unavailable"))?;
            let active = &claimed.job;
            if active.state == "cancelling" {
                return Ok(None);
            }
            if active.running == 0 {
                return Err(error("waiting for the job to regain the queue slot"));
            }
            if !post_processing || !claimed.post_processing_paused {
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
            ..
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
        if name == "Publishing" && !db.begin_publication(&self.id).await? {
            return Ok(None);
        }
        let context = Phase {
            db: &db,
            id: &self.id,
            job: &active,
            grab_index: active.grab_index_key.as_deref(),
            file_order: crate::queue_files::selection(active.file_order.as_deref())?,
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
        // Each step writes the counters it added up once, before a retry or the next
        // step can run in another isolate.
        crate::download::flush_stats(&db, true).await;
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
                    inline_r2_publication: matches!(&settings.destination, config::Destination::R2),
                    defer_parity: !settings.output.download_all_parity,
                    manual_order: context.file_order.is_some(),
                    opaque_rar_grouping: true,
                    direct_destination,
                    grouped_download: true,
                    overlap_rar5: true,
                    check_multi_archive_paths: true,
                    skip_empty_standalone: true,
                    pack_preflight: true,
                })
                .collect())
        })
        .await
    }

    async fn preflight(
        &self,
        windows: &[(usize, usize)],
        allowed_missing: usize,
    ) -> Result<Option<usize>> {
        self.phase("Checking article availability", async |context| {
            let index = context.index().await?;
            let settings = context.settings()?;
            let mut missing = 0;
            for &(number, start) in windows {
                let file = index
                    .files()
                    .get(number)
                    .ok_or_else(|| error("missing indexed file"))?;
                let segments = file.segments();
                let window = segments
                    .get(start..(start + PREFLIGHT_WINDOW).min(segments.len()))
                    .ok_or_else(|| error("missing indexed articles"))?;
                missing +=
                    download::missing_articles(context, &self.env, &settings, file, window).await?;
                if missing > allowed_missing || context.cancel.is_cancelled() {
                    break;
                }
            }
            // A threshold miss is a checkpoint result so the Workflow does not retry it.
            Ok(missing)
        })
        .await
    }

    /// Downloads files in order until the step's byte budget is spent, committing each file
    /// that finishes. Opening and committing a file share the step that downloads it.
    async fn download_step(
        &self,
        request: &StepRequest,
        ready: &direct::Ready,
        (concurrent, download_only): (bool, bool),
    ) -> Result<Option<StepReceipt>> {
        self.phase("Downloading", async |context| {
            let budget = u64::from(request.parts) * nzb_storage::PART_SIZE as u64;
            let nzb = context.index().await?;
            let settings = context.settings()?;
            let mut used = 0u64;
            let mut damaged = 0u64;
            let mut receipt = StepReceipt::default();
            let mut open = request.open.clone();
            let part_size = nzb_storage::PART_SIZE as u64;
            // A step never writes the progress row of a file before it starts that file.
            let mut checkpoints = self
                .stored_checkpoints(context, request.files.iter().map(|&(index, ..)| index))
                .await?;
            for &(index, prior, bytes) in &request.files {
                let remaining = budget.saturating_sub(used);
                if used > 0 && remaining < part_size {
                    // A file's size is only known once decoded, so another file starts only
                    // while a whole part still fits in the budget.
                    break;
                }
                let scope = format!("{}-d{index}", self.id);
                let stored = checkpoints
                    .iter()
                    .position(|(number, _)| *number == index)
                    .map(|at| checkpoints.swap_remove(at).1)
                    .unwrap_or_default();
                if open.as_ref().is_none_or(|file| file.index != index) {
                    if let Some((artifact, received)) =
                        self.adopt_committed(context, &scope, &stored).await?
                    {
                        ready.commit(index, &artifact);
                        receipt.committed.push(Committed {
                            index,
                            received,
                            artifact,
                        });
                        if request.stop_after.contains(&index) {
                            break;
                        }
                        continue;
                    }
                }
                let stored = stored.checkpoint;
                let mut file = match open.take() {
                    Some(file) if file.index == index => file,
                    Some(_) => return Err(error("download step resumed out of order")),
                    None => OpenFile {
                        index,
                        // A retried step reuses the upload of a file it already finished.
                        // Otherwise the upload opens once the first part needs one.
                        upload: match &stored {
                            Some(stored) if stored.first == 1 => stored.upload.to_string(),
                            _ => String::new(),
                        },
                        cursor: download::Cursor::default(),
                        digest: None,
                        parts: Vec::new(),
                        crcs: Some(Vec::new()),
                        next: 1,
                    },
                };
                let start = file.cursor.clone();
                let allowed = if used == 0 {
                    u64::from(request.parts)
                } else {
                    remaining / part_size
                } as u16;
                let end = file.next.saturating_add(allowed).min(10_001);
                let part = self
                    .download_range(
                        context,
                        (&nzb, &settings),
                        index,
                        file.next..end,
                        (&scope, &mut file.upload),
                        (file.cursor.clone(), prior, file.digest.clone()),
                        (
                            concurrent,
                            download_only,
                            request.share,
                            request.local_provider,
                        ),
                        stored,
                    )
                    .await?;
                used = used.saturating_add(part.cursor.offset.saturating_sub(start.offset));
                receipt.missing += part
                    .cursor
                    .missing_articles
                    .saturating_sub(start.missing_articles);
                for etag in std::iter::once(part.etag).chain(part.next_etags) {
                    if let Some(etag) = etag {
                        file.parts.push((file.next, etag));
                    }
                    file.next += 1;
                }
                // A receipt journaled before part CRCs were recorded leaves the file without them.
                file.crcs = file.crcs.take().zip(part.crcs).map(|(mut crcs, more)| {
                    crcs.extend(more);
                    crcs
                });
                file.cursor = part.cursor;
                file.digest = part.digest;
                if receipt.missing > request.missing_allowance {
                    return Ok(receipt);
                }
                if download_only && file.cursor.partial {
                    receipt.damaged = true;
                    return Ok(receipt);
                }
                if !part.done {
                    if file.next > 10_000 {
                        return Err(error("file exceeds the R2 multipart part limit"));
                    }
                    receipt.open = Some(file);
                    return Ok(receipt);
                }
                let received = file.cursor.received;
                let artifact = self
                    .commit_download(
                        context,
                        &nzb,
                        index,
                        scope,
                        (&file, part.single_put),
                        prior + bytes,
                    )
                    .await?;
                // Direct Unpack and early publication may start on this file while the step
                // continues. A replayed step signals the same file again from its receipt.
                ready.commit(index, &artifact);
                if !artifact.complete && parity_name(&artifact.name).is_none() {
                    damaged = damaged.saturating_add(artifact.bytes.max(bytes).max(1));
                }
                receipt.committed.push(Committed {
                    index,
                    artifact,
                    received,
                });
                if request.stop_after.contains(&index)
                    || used >= budget
                    || crate::meter::d1_queries() >= STEP_D1_BUDGET
                    || request
                        .damage_check
                        .is_some_and(|due| damaged >= due.max(1))
                {
                    break;
                }
            }
            Ok(receipt)
        })
        .await
    }

    /// Reads the progress rows of the step's files for this attempt in one query: each file's
    /// download checkpoint and, once the file is committed, its name and completeness. Files
    /// without a row are absent from the list.
    async fn stored_checkpoints(
        &self,
        context: &Phase<'_>,
        numbers: impl Iterator<Item = usize>,
    ) -> Result<Vec<(usize, StoredFile)>> {
        #[derive(Deserialize)]
        struct Row {
            file_id: usize,
            download_checkpoint: Option<String>,
            name: Option<String>,
            complete: Option<u8>,
            done_bytes: Option<u64>,
        }
        let numbers: Vec<usize> = numbers.collect();
        if numbers.is_empty() {
            return Ok(Vec::new());
        }
        let ids = numbers
            .iter()
            .map(|&number| context.file_id(number).to_string())
            .collect::<Vec<_>>()
            .join(",");
        let rows = context.db.sql(
            "SELECT job_file_progress.file_id, job_file_progress.download_checkpoint,
               job_file_progress.name, job_file_progress.complete, job_file_progress.done_bytes
             FROM job_file_progress
             JOIN jobs ON jobs.id = job_file_progress.job_id AND jobs.attempt = job_file_progress.attempt
             WHERE job_id = ?1 AND file_id IN (SELECT value FROM json_each(?2))",
            &[self.id.as_str().into(), format!("[{ids}]").as_str().into()],
        )?.all().await?.results::<Row>()?;
        let mut stored = Vec::with_capacity(rows.len());
        for row in rows {
            let Some(&number) = numbers.iter().find(|&&n| context.file_id(n) == row.file_id) else {
                continue;
            };
            stored.push((
                number,
                StoredFile {
                    checkpoint: row
                        .download_checkpoint
                        .as_deref()
                        .map(serde_json::from_str::<DownloadCheckpoint<'_>>)
                        .transpose()?
                        .map(DownloadCheckpoint::into_owned),
                    committed: row.complete.map(|complete| Adopted {
                        name: row.name.unwrap_or_default(),
                        complete: complete == 1,
                        received: row.done_bytes.unwrap_or_default(),
                    }),
                },
            ));
        }
        Ok(stored)
    }

    /// A file committed by an earlier pipeline version, which cleared its checkpoint at commit.
    /// Its staged object is adopted instead of opening a second upload for it.
    async fn adopt_committed(
        &self,
        context: &Phase<'_>,
        scope: &str,
        stored: &StoredFile,
    ) -> Result<Option<(Artifact, u64)>> {
        let (None, Some(adopted)) = (&stored.checkpoint, &stored.committed) else {
            return Ok(None);
        };
        let Some(object) = context.store.0.head(download_key(scope)).await? else {
            return Ok(None);
        };
        Ok(Some((
            Artifact {
                scope: scope.into(),
                key: "file".into(),
                name: adopted.name.clone(),
                bytes: object.size(),
                complete: adopted.complete,
                digest: None,
                crcs: None,
                landed_ms: Some(object.uploaded().as_millis()),
            },
            adopted.received,
        )))
    }

    async fn open_upload(&self, context: &Phase<'_>, scope: &str) -> Result<String> {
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
        if let Err(err) = journal.track(&key, Some(&upload)).await {
            // Cleanup reads the journal, which lacks this ID.
            if context.store.abort(&key, &upload).await.is_err() {
                nzb_core::observability::note("staging_multipart_abort_failed");
            }
            return Err(storage_error(err));
        }
        Ok(upload)
    }

    /// Journals a staged object written without a multipart upload. An upload an earlier
    /// attempt opened for the key is aborted first, so the row records the object alone.
    async fn stage_object(&self, context: &Phase<'_>, key: &str) -> Result<()> {
        let journal = context.journal();
        let Some(upload) = journal.stage(key).await.map_err(storage_error)? else {
            return Ok(());
        };
        context
            .store
            .abort(key, &upload)
            .await
            .map_err(storage_error)?;
        journal.track(key, None).await.map_err(storage_error)
    }

    #[allow(clippy::too_many_arguments)]
    async fn download_range(
        &self,
        context: &Phase<'_>,
        (index, settings): (&NzbDocument, &config::Settings),
        number: usize,
        parts: std::ops::Range<u16>,
        multipart: (&str, &mut String),
        (cursor, prior, digest): (download::Cursor, u64, Option<checks::DigestCheckpoint>),
        (concurrent, download_only, share, local_provider): (bool, bool, u32, bool),
        stored: Option<DownloadCheckpoint<'static>>,
    ) -> Result<PartReceipt> {
        let (scope, upload) = multipart;
        let file = index
            .files()
            .get(number)
            .ok_or_else(|| error("missing indexed file"))?;
        let file_id = context.file_id(number);
        let stored =
            stored.filter(|stored| stored.upload == upload.as_str() && stored.first == parts.start);
        let (mut part, mut receipt) = if let Some(stored) = stored {
            let part = parts.start + 1 + stored.receipt.next_etags.len() as u16;
            if part >= parts.end || stored.receipt.done {
                return Ok(stored.receipt);
            }
            (part, stored.receipt)
        } else {
            (
                parts.start,
                PartReceipt {
                    cursor,
                    etag: None,
                    next_etags: Vec::new(),
                    done: false,
                    digest,
                    crcs: Some(Vec::new()),
                    single_put: None,
                },
            )
        };
        let mut download = download::FileStream::new(
            &self.env,
            context,
            file,
            settings,
            (receipt.cursor.clone(), prior, receipt.digest.clone()),
            (concurrent, share, local_provider),
        )?;
        let name: String = subject_filename(&file.subject)
            .unwrap_or(&file.subject)
            .chars()
            .take(240)
            .collect();
        let key = download_key(scope);
        // Commit the first part before prefetching articles belonging to later parts. A retry
        // of a later part resumes from its journal.
        let more_parts = |part: u16| {
            if part == 1 {
                0
            } else {
                usize::from(parts.end - part - 1)
            }
        };
        if part >= parts.end {
            return Ok(receipt);
        }
        // Legacy receipts never gain a partial list of CRCs on resume, so their parts hash
        // nothing.
        let tracked = receipt.crcs.is_some();
        let first = download.part(more_parts(part), tracked);
        let mut fetched = Some(if upload.is_empty() && part == 1 {
            // The staged object is journaled while its first articles download, so a file that
            // ends in this part is written by one put as soon as they arrive.
            let (tracked, first) =
                futures_util::future::join(self.stage_object(context, &key), first).await;
            tracked?;
            first?
        } else {
            first.await?
        });
        while let Some((body, eof, crc)) = fetched.take() {
            let damaged = download_only && download.cursor.partial;
            let (cursor, digest) = download.checkpoint();
            let done = eof || damaged;
            let last =
                done || part + 1 >= parts.end || crate::meter::d1_queries() >= STEP_D1_BUDGET;
            // The part CRC folds in each whole article's yEnc CRC, so only boundary slices
            // were hashed.
            let crc = crc.receipt(!cursor.partial);
            // The part is uploaded and journaled while the next part's articles download.
            let commit = async {
                let etag = if upload.is_empty() && part == 1 && done {
                    if context.cancel.is_cancelled() {
                        return Err(storage_error(nzb_storage::StorageError::Cancelled));
                    }
                    // A file that ends in its first part is staged with one put, even when
                    // empty, so the object always matches this attempt's checkpoint. It needs
                    // no multipart upload, so none is opened before its articles arrive.
                    let body = if damaged { Vec::new() } else { body };
                    let bytes = body.len() as u64;
                    let object = context.store.put(&key, body).await.map_err(storage_error)?;
                    receipt.single_put = Some(StagedGeneration::put(object));
                    crate::meter::processed(bytes);
                    None
                } else if body.is_empty() || damaged {
                    None
                } else if context.cancel.is_cancelled() {
                    return Err(storage_error(nzb_storage::StorageError::Cancelled));
                } else {
                    if upload.is_empty() {
                        *upload = self.open_upload(context, scope).await?;
                    }
                    let bytes = body.len() as u64;
                    let etag = context
                        .store
                        .upload_part_body(&key, upload.as_str(), part, body)
                        .await
                        .map_err(storage_error)?;
                    crate::meter::processed(bytes);
                    Some(etag)
                };
                if part == parts.start {
                    receipt.etag = etag;
                } else {
                    receipt.next_etags.push(etag);
                }
                (receipt.cursor, receipt.digest) = (cursor, digest);
                if let (Some(crcs), Some(crc)) = (&mut receipt.crcs, crc) {
                    crcs.push(crc);
                }
                receipt.done = done;
                let progress = crate::queue_files::FileProgress {
                    file_id,
                    position: number,
                    name: name.clone(),
                    posted_at: file.date,
                    bytes: file.total_bytes(),
                    done_bytes: receipt.cursor.received,
                    complete: damaged.then_some(0),
                };
                let journal = serde_json::to_string(&CheckpointRef {
                    upload: upload.as_str(),
                    first: parts.start,
                    receipt: &receipt,
                })?;
                context
                    .db
                    .file_progress(
                        &self.id,
                        &progress,
                        last.then_some(prior + receipt.cursor.received),
                        &journal,
                    )
                    .await
            };
            // A long transfer yields its file at a journaled part once the invocation nears its
            // D1 query limit; the next step resumes it.
            if last {
                commit.await?;
                break;
            }
            // Grouped lanes overlap a part's upload with the next part's articles once its
            // buffer is handed off to R2, whichever source serves them. The first part can
            // still hold its bytes while waiting for an upload ID.
            // Both halves settle before an error returns so a retry never races a part upload.
            fetched = Some(if share > 1 && part == 1 {
                commit.await?;
                download.part(more_parts(part + 1), tracked).await?
            } else {
                let (committed, next) = futures_util::future::join(
                    commit,
                    download.part(more_parts(part + 1), tracked),
                )
                .await;
                committed?;
                next?
            });
            part += 1;
        }
        Ok(receipt)
    }

    /// Completes the staged upload. Safe to repeat: a finished upload is only checked. The
    /// download checkpoint stays, so a retried step can find the finished upload again.
    async fn commit_download(
        &self,
        context: &Phase<'_>,
        index: &NzbDocument,
        number: usize,
        scope: String,
        (file, single_put): (&OpenFile, Option<StagedGeneration>),
        progress: u64,
    ) -> Result<Artifact> {
        let cursor = &file.cursor;
        let key = download_key(&scope);
        let journal = context.journal();
        // A file staged with a single put never opened a multipart upload, and its object is
        // already journaled.
        let single = file.upload.is_empty();
        // A retried commit keeps the time the file first landed.
        let mut landed = None;
        // Only a write response can bind CRCs to an object. A HEAD after an already
        // completed multipart upload can confirm its size but cannot supply that binding.
        let mut generation = single_put;
        if single {
            // The put's own response confirms the object unless this checkpoint predates it.
            landed = generation
                .as_ref()
                .and_then(|put| put.landed(cursor.offset));
            if landed.is_none() {
                match context.store.0.head(&key).await? {
                    Some(object) if object.size() == cursor.offset => {
                        landed = Some(object.uploaded().as_millis());
                    }
                    Some(_) => return Err(error("staged file size does not match its checkpoint")),
                    // A single put always leaves an object, even for an empty file, so a
                    // missing object with checkpointed bytes cannot be committed as complete.
                    None if cursor.offset != 0 => return Err(error("staged file is missing")),
                    None => {
                        self.stage_object(context, &key).await?;
                        context.store.put_empty(&key).await.map_err(storage_error)?;
                    }
                }
            }
        } else if file.parts.is_empty() {
            match context.store.0.head(&key).await? {
                Some(object) if object.size() == 0 && cursor.offset == 0 => {
                    landed = Some(object.uploaded().as_millis());
                }
                _ => {
                    context
                        .store
                        .abort(&key, &file.upload)
                        .await
                        .map_err(storage_error)?;
                    context.store.put_empty(&key).await.map_err(storage_error)?;
                }
            }
        } else {
            let parts = file
                .parts
                .iter()
                .map(|(number, etag)| Part {
                    number: *number,
                    etag: etag.clone(),
                })
                .collect::<Vec<_>>();
            // Completing first replaces any object an earlier attempt's single put left at the
            // key, even one of the same size. Only an upload this job already completed fails,
            // and its object must then match the checkpoint.
            generation = context
                .store
                .complete_if_open(&key, &file.upload, &parts)
                .await
                .map_err(storage_error)?
                .map(StagedGeneration::completed);
            if generation.is_none() {
                match context.store.0.head(&key).await? {
                    Some(object) if object.size() == cursor.offset => {
                        landed = Some(object.uploaded().as_millis());
                    }
                    _ => return Err(error("staged file size does not match its checkpoint")),
                }
            }
        }
        let landed = landed.unwrap_or_else(crate::meter::now);
        if !single {
            journal.track(&key, None).await.map_err(storage_error)?;
        }
        let complete = cursor.meta.is_some() && !cursor.partial;
        let name = cursor
            .meta
            .as_ref()
            .map(|meta| meta.name.clone())
            .unwrap_or_default();
        let name = if name.is_empty() || !name.contains('.') {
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
            digest: file
                .digest
                .clone()
                .filter(|_| complete)
                .map(checks::DigestCheckpoint::finish),
            crcs: generation
                .zip(file.crcs.clone())
                .filter(|(_, parts)| {
                    complete
                        && parts.len() as u64
                            == cursor.offset.div_ceil(nzb_storage::PART_SIZE as u64)
                })
                .map(|(generation, parts)| compose::PartCrcs {
                    etag: generation.etag,
                    version: Some(generation.version),
                    parts,
                }),
            landed_ms: Some(landed),
        })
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
        reuse: &[CheckedFile],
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
            let mut checked = Vec::new();
            crate::meter::processed(downloads.iter().map(|artifact| artifact.bytes).sum());
            // Batched journal reads cover every download, and the range reads
            // run in parallel: one at a time per file dominates jobs with many files.
            let scopes = StagedScopes::load(
                &context.journal(),
                downloads
                    .iter()
                    .filter(|artifact| artifact.bytes != 0)
                    .map(|artifact| (artifact.scope.as_str(), artifact.key.as_str())),
            )
            .await
            .map_err(storage_error)?;
            // Each probe also keeps the MD5 of the first 16 KiB, which matches
            // obfuscated files to PAR2 names without reading them again.
            let probes: Vec<_> = futures_util::stream::iter(&downloads)
                .map(async |artifact| {
                    if artifact.bytes == 0 {
                        return Ok(None);
                    }
                    let staged = context.open_from(&scopes, artifact).await?;
                    let head = context
                        .store
                        .read_range(staged.key(), 0, artifact.bytes.min(16_384) as usize)
                        .await
                        .map_err(storage_error)?;
                    let first_16k: [u8; 16] = <md5::Md5 as md5::Digest>::digest(&head).into();
                    // A copy, so the 16 KiB read is freed with `head`.
                    let prefix = head[..head.len().min(64)].to_vec();
                    Ok::<_, worker::Error>(Some((staged, prefix, first_16k)))
                })
                .buffered(PROBES_IN_FLIGHT)
                .try_collect()
                .await?;
            let first_16k: BTreeMap<_, _> = downloads
                .iter()
                .zip(&probes)
                .filter_map(|(artifact, probe)| {
                    let (_, _, digest) = probe.as_ref()?;
                    Some(((artifact.scope.clone(), artifact.key.clone()), *digest))
                })
                .collect();
            // Downloads are written once. Repair outputs reuse keys across
            // passes, so only download results carry to the next pass.
            let downloaded: BTreeSet<String> = probes
                .iter()
                .flatten()
                .map(|(staged, _, _)| staged.key().to_owned())
                .collect();
            for (mut artifact, probe) in downloads.into_iter().zip(probes) {
                if artifact.bytes == 0 && parity_name(&artifact.name).is_some() {
                    continue;
                }
                if let Some((staged, prefix, _)) = probe {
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
            // Filenames across every set of this pass.
            let mut claimed = FileNames::default();
            // Names the sets so far describe, exactly as the files are keyed.
            let mut covered = BTreeSet::new();
            for parity_group in parity.values() {
                let volumes = parity_group.volumes.iter().collect::<Vec<_>>();
                let set = match RecoverySet::read(&context.store, &volumes, &context.cancel).await {
                    Ok(set) => set,
                    Err(nzb_par2::Error::MissingIndex(_)) => continue,
                    // One file ID described two ways: the same conflict as
                    // two descriptions under one name.
                    Err(err @ nzb_par2::Error::Invalid("conflicting file descriptions")) => {
                        return failed::unrepairable(err, policy.retain_failed_output)
                            .map(|repair_failure| Verified::Unrepairable { repair_failure });
                    }
                    Err(err) => return Err(error(err.to_string())),
                };
                if !claimed.claim(set.files()) {
                    return failed::unrepairable(
                        "PAR2 names two different files the same",
                        policy.retain_failed_output,
                    )
                    .map(|repair_failure| Verified::Unrepairable { repair_failure });
                }
                verified_groups.extend(parity_group.names.iter().cloned());
                match_parity_names(
                    context,
                    &scopes,
                    &first_16k,
                    &set,
                    &covered,
                    &mut files,
                    &mut unknown,
                )
                .await?;
                covered.extend(
                    set.files()
                        .iter()
                        .filter_map(|file| std::str::from_utf8(&file.name).ok())
                        .map(str::to_owned),
                );
                let mut inputs = BTreeMap::new();
                for file in set.files() {
                    if let Ok(name) = std::str::from_utf8(&file.name) {
                        if let Some(artifact) = files.get(name) {
                            let digest = artifact.digest.as_ref().filter(|_| {
                                policy.quick_verify && !policy.quick_verify_ignored(name)
                            });
                            inputs.insert(
                                file.name.as_slice(),
                                (context.open_from(&scopes, artifact).await?, digest.cloned()),
                            );
                        }
                    }
                }
                let executor =
                    ServiceExecutor(self.env.service("PAR2")?, crate::meter::service_call);
                let verified = set
                    .verify_parallel_reusing(
                        &executor,
                        |name| {
                            inputs
                                .get(name)
                                .map(|(artifact, digest)| (artifact, digest.as_ref()))
                        },
                        reuse,
                        &context.cancel,
                    )
                    .await
                    .map_err(|e| error(e.to_string()))?;
                checked.extend(
                    verified
                        .checked()
                        .into_iter()
                        .filter(|file| downloaded.contains(file.key())),
                );
                checked.truncate(reusable(&checked));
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
                    let plan = match verified.repair_plan(&context.store, &context.cancel).await {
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
                                checked,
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
                                crcs: None,
                                landed_ms: None,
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
                    checked,
                });
            }
            if !deferred_groups.is_empty()
                && (unknown != 0 || files.values().any(|part| !part.complete))
            {
                return Ok(Verified::NeedRecovery {
                    blocks: 1,
                    group: None,
                    checked,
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
                    verified: Vec::new(),
                    retained: Vec::new(),
                })
            } else {
                let (verified, unchecked): (Vec<_>, Vec<_>) = files
                    .into_values()
                    .partition(|artifact| covered.contains(&artifact.name));
                if unchecked.is_empty() {
                    Ok(Verified::Files(
                        verified.into_iter().chain(retained).collect(),
                    ))
                } else {
                    Ok(Verified::Fallback {
                        unchecked_archives: unchecked,
                        verified,
                        retained,
                    })
                }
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
                let (volumes, prefix) = match &archive {
                    Unpack::Ready(archive) | Unpack::Verify(archive) => {
                        (context.open_archive(archive).await?, &archive.prefix)
                    }
                    Unpack::Rar(plan, _) => (Vec::new(), &plan.archive.prefix),
                };
                if direct
                    && matches!(archive, Unpack::Ready(archive) if archive.format == "rar")
                    && nzb_unpack::large_rar5_member(
                        &context.store,
                        &volumes.iter().collect::<Vec<_>>(),
                        &context.cancel,
                    )
                    .await
                    .map_err(|err| error(err.to_string()))?
                    .is_some()
                {
                    return Ok(false);
                }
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
                        Err(nzb_unpack::Error::RequiresCheckpoint) if direct => return Ok(false),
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
                        crcs: None,
                        landed_ms: None,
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

    /// Deletes every final object this job has published so far.
    /// Deletes up to `WITHDRAW_PAGES` pages of this job's published objects. Once none remain,
    /// it also removes the early-publication markers and the provisional output root, so the
    /// regular path starts as if nothing had been published. Returns true when done.
    async fn withdraw_published(&self) -> Result<Option<bool>> {
        self.phase(WITHDRAW_PHASE, async |context| {
            for _ in 0..WITHDRAW_PAGES {
                if context.cancel.is_cancelled() {
                    return Err(error("withdrawal cancelled"));
                }
                if !crate::coordinator::clean_outputs(context.env, context.db, context.id).await? {
                    continue;
                }
                let prefix = format!("_staging/{}-verified", self.id);
                let markers: Vec<String> = context
                    .db
                    .sql(
                        "SELECT object_key FROM staging_uploads WHERE job_id = ?1
                         AND substr(object_key, 1, length(?2)) = ?2",
                        &[self.id.as_str().into(), prefix.as_str().into()],
                    )?
                    .all()
                    .await?
                    .results::<StagedKey>()?
                    .into_iter()
                    .map(|row| row.object_key)
                    .collect();
                let journal = context.journal();
                for key in markers {
                    context.store.0.delete(&key).await?;
                    journal.forget(&key).await.map_err(storage_error)?;
                }
                context
                    .db
                    .sql(
                        "UPDATE jobs SET output_prefix = NULL WHERE id = ?",
                        &[self.id.as_str().into()],
                    )?
                    .run()
                    .await?;
                return Ok(true);
            }
            Ok(false)
        })
        .await
    }

    async fn output(
        &self,
        scope: Option<&str>,
        singles: Vec<Artifact>,
        landed: Option<u64>,
    ) -> Result<Option<String>> {
        self.phase("Publishing", async |context| {
            let job = context
                .db
                .job(&self.id)
                .await?
                .ok_or_else(|| error("missing job"))?;
            let settings = context.settings()?;
            let directory = settings.category_directory(&job.category);
            let root = job
                .output_prefix
                .unwrap_or_else(|| format!("{directory}/{}-{}", job.name, self.id));
            context.record_output(&settings.destination, &root).await?;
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
                            WorkerHttp(crate::outbound::Client::new(&self.env, &current)),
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
            // Each downloaded single is its own scope; read every record in batches.
            let staging = StagedScopes::load(
                &journal,
                artifacts
                    .iter()
                    .map(|artifact| (artifact.scope.as_str(), artifact.key.as_str())),
            )
            .await
            .map_err(storage_error)?;
            for artifact in artifacts {
                // A downloaded file is its own input; extracted files share their archive's.
                crate::meter::inputs_landed(artifact.landed_ms.or(landed));
                let staged = staging
                    .artifact(&artifact.scope, &artifact.key, artifact.bytes)
                    .ok_or_else(|| error("output artifact was not loaded"))?
                    .map_err(storage_error)?;
                let key = format!("{root}/{}", artifact.name);
                match &destination {
                    Destination::R2(bucket)
                        if artifact.scope.ends_with(rar5::RAR5_OUTPUT_SUFFIX) =>
                    {
                        bucket
                            .publish_ranges(
                                &context.store,
                                &staged,
                                &key,
                                &context.cancel,
                                &final_journal,
                            )
                            .await
                    }
                    _ => {
                        staged
                            .publish_journaled(
                                &context.store,
                                &key,
                                &destination,
                                &context.cancel,
                                &final_journal,
                            )
                            .await
                    }
                }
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
#[cfg(feature = "archive-worker")]
#[wasm_bindgen]
#[derive(Default)]
pub struct PipelineRunner;

#[cfg(feature = "archive-worker")]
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
        use nzb_core::observability::{self, split_failure, Observation};
        let context = Observation::job("control", &id, "download pipeline");
        context.start();
        let pipeline = Pipeline {
            env: env.clone(),
            id: id.clone(),
        };
        let outcome = observability::scope(Some(context.clone()), async {
            let outcome = run(pipeline, &workflow).await;
            settle(&env, id.clone()).await;
            outcome
        })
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
                    context.failure(crate::failure::cause(&safe).unwrap_or("pipeline_failed"));
                    context.reference().failure(&safe)
                };
                // A definitive input or recovery failure is a job outcome. The
                // Workflow runtime should reserve exceptions for execution failures.
                if matches!(
                    crate::failure::cause(&safe),
                    Some(
                        "completion_threshold"
                            | "recovery_disabled"
                            | "no_recovery_data"
                            | "insufficient_recovery"
                            | "uncovered_damage"
                            | "repair_checksum"
                    )
                ) {
                    let outcome = Outcome {
                        failure: Some(failed::OutcomeFailure {
                            message,
                            retained: false,
                        }),
                        ..Outcome::default()
                    };
                    return serde_wasm_bindgen::to_value(&outcome).map_err(Into::into);
                }
                Err(worker::js_sys::Error::new(&message).into())
            }
        }
    }
}

/// Tells the queue that this pipeline is returning, so its terminal status is picked up at once.
/// Best effort: the regular queue tick still collects it if this is lost or slow.
async fn settle(env: &Env, id: String) {
    let notify = crate::coordinator::command(env, crate::coordinator::Command::Settle { id });
    if !matches!(
        select(pin!(notify), Delay::from(Duration::from_secs(2))).await,
        Either::Left((Ok(_), _))
    ) {
        worker::console_warn!("Could not announce the pipeline exit");
    }
}

async fn run(pipeline: Pipeline, workflow: &WorkflowStep) -> Result<Outcome> {
    let cancelled = Outcome {
        output: None,
        download_bytes: None,
        hold: None,
        discard: false,
        nested_jobs: 0,
        failure: None,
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
    let check_multi_archive_paths = sizes
        .first()
        .is_some_and(|file| file.check_multi_archive_paths);
    let settings = config::snapshot(&pipeline.env, &db, &pipeline.id).await?;
    let lane_provider = download::lane_provider(&pipeline.env, &settings.servers)
        .map(|server| Rc::<str>::from(server.host_key()));
    let policy = settings.output;
    let keep_parity = output_planning && policy.keep_parity;
    let all_plans = if pp >= 2 && (!output_planning || policy.direct_unpack) {
        direct::plan(&sizes)
    } else {
        Vec::new()
    };
    let (mut primary, mut deferred): (Vec<_>, Vec<_>) = (0..sizes.len()).partition(|&index| {
        pp == 0 || !sizes[index].defer_parity || recovery_volume(&sizes[index].hint).is_none()
    });
    let verified_parity = primary
        .iter()
        .copied()
        .filter(|&index| parity_name(&sizes[index].hint).is_some())
        .collect::<Vec<_>>();
    let early_publication = direct_destination
        && !keep_parity
        && !verified_parity.is_empty()
        && early_publication(&sizes, &all_plans, &policy);
    let mut plans = all_plans
        .into_iter()
        .filter(|plan| {
            archive_enabled(&policy, &plan.archive)
                && (early_publication
                    || !(direct_destination
                        && (!policy.deobfuscate || publication::has_path_catalog(&plan.archive))))
        })
        .collect::<Vec<_>>();
    let plans_empty = plans.is_empty();
    let overlap_plan = if direct_destination
        && output_planning
        && sizes.first().is_some_and(|file| file.overlap_rar5)
        && !early_publication
        && !keep_parity
        && !policy.join_numbered_parts
        && !policy.join_transport_streams
        && publication::streamable(&policy)
        && matches!(settings.destination, config::Destination::R2)
        && plans.len() == 1
        && plans[0].archive.format == "rar"
        && plans[0].indices.len() > 1
        && sizes.iter().map(|file| file.bytes).sum::<u64>() >= 256 * 1024 * 1024
        && volumes::all_archive_or_parity(sizes.len(), plans[0].indices.iter().copied(), |index| {
            parity_name(&sizes[index].hint).is_some()
        }) {
        plans.pop().map(Rc::new)
    } else {
        None
    };
    let ready = Rc::new(direct::Ready::new(sizes.len()));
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
        if sizes.first().is_some_and(|file| file.pack_preflight)
            && (2..=MAX_PREFLIGHT_FILES_PER_STEP).contains(&state.steps)
            && articles <= PREFLIGHT_WINDOW
        {
            let windows: Rc<[_]> = primary
                .iter()
                .copied()
                .filter(|&index| sizes[index].articles > 0)
                .map(|index| (index, 0))
                .collect();
            let name = "check articles for small job";
            let allowed_missing = completion.remaining();
            let Some(missing) = step_with_timeout(workflow, name, "7 days", {
                let pipeline = pipeline.clone();
                move || {
                    let (pipeline, windows) = (pipeline.clone(), windows.clone());
                    async move { pipeline.preflight(&windows, allowed_missing).await }
                }
            })
            .await?
            else {
                return Ok(cancelled);
            };
            completion
                .record(missing)
                .map_err(|err| crate::runtime::checkpoint_failure(name, err))?;
            state.steps = 1;
        } else {
            for &index in &primary {
                for start in (0..sizes[index].articles).step_by(PREFLIGHT_WINDOW) {
                    let name = format!("check articles {index} from {start}");
                    let allowed_missing = completion.remaining();
                    let Some(missing) =
                        step_with_timeout(workflow, &name, "7 days", {
                            let pipeline = pipeline.clone();
                            move || {
                                let pipeline = pipeline.clone();
                                async move {
                                    pipeline.preflight(&[(index, start)], allowed_missing).await
                                }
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
    }
    let mut completion = Completion::new(articles, minimum);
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
    let groups = |indices: &[usize]| {
        indices
            .iter()
            .filter_map(|&index| parity_name(&sizes[index].hint))
            .collect::<BTreeSet<_>>()
    };
    let verify_step = |name: String,
                       downloads: Vec<Artifact>,
                       groups: BTreeSet<String>,
                       checked: Rc<Vec<CheckedFile>>| {
        let (pipeline, parity_hints) = (pipeline.clone(), parity_hints.clone());
        async move {
            step_with_timeout(workflow, &name, "7 days", move || {
                let (pipeline, downloads, groups, parity_hints, checked) = (
                    pipeline.clone(),
                    downloads.clone(),
                    groups.clone(),
                    parity_hints.clone(),
                    checked.clone(),
                );
                async move {
                    pipeline
                        .verify(downloads, groups, &parity_hints, keep_parity, &checked)
                        .await
                }
            })
            .await
        }
    };
    let initial_check = "PAR2 verification and repair";
    let inputs_unchanged = Rc::new(Cell::new(true));
    let downloads = async {
        let result = download_batch(
            &pipeline,
            workflow,
            &sizes,
            &ready,
            &mut state,
            Batch {
                order: &primary,
                recovery: None,
                concurrent: !plans_empty && policy.direct_unpack_concurrency > 1,
                early_recovery: early_recovery
                    && policy.fast_fail
                    && deferred.is_empty()
                    && (pp == 0 || !policy.retain_failed_output),
                abort_download_only: early_recovery && pp == 0,
                completion: &mut completion,
                pause_after,
                lane_provider: lane_provider.clone(),
            },
        )
        .await;
        ready.finish();
        db.clear_download_rate(&pipeline.id).await?;
        let downloaded = result?;
        let verified = if let Some(plan) = overlap_plan.as_ref().filter(|_| downloaded) {
            let verified = verify_step(
                initial_check.into(),
                state.artifacts.clone(),
                groups(&deferred),
                Rc::new(Vec::new()),
            )
            .await;
            let unchanged = match &verified {
                Ok(Some(verified)) => plan
                    .ready_archive(&ready)
                    .await
                    .is_some_and(|archive| verified_preserves(verified, &archive)),
                _ => false,
            };
            inputs_unchanged.set(unchanged);
            Some(verified)
        } else {
            None
        };
        Ok::<_, worker::Error>((downloaded, verified))
    };
    let direct_unpack = async {
        if early_publication {
            (
                Vec::new(),
                direct::publish_verified(
                    &pipeline,
                    workflow,
                    ready.clone(),
                    plans,
                    verified_parity,
                    sizes
                        .iter()
                        .map(|file| file.hint.to_ascii_lowercase())
                        .collect(),
                )
                .await,
            )
        } else {
            (
                direct::run(
                    &pipeline,
                    workflow,
                    ready.clone(),
                    plans,
                    output_planning,
                    policy.direct_unpack_concurrency,
                )
                .await,
                (Vec::new(), false),
            )
        }
    };
    let overlap_scope = format!("{}{}", pipeline.id, rar5::OVERLAP_SUFFIX);
    let overlap = async {
        let Some(plan) = overlap_plan.as_ref() else {
            return (None, false, None);
        };
        let extracted = step_with_timeout(
            workflow,
            "overlap RAR5 download and extraction",
            "7 days",
            {
                let (pipeline, ready, plan, scope, inputs_unchanged) = (
                    pipeline.clone(),
                    ready.clone(),
                    plan.clone(),
                    overlap_scope.clone(),
                    inputs_unchanged.clone(),
                );
                move || {
                    let (pipeline, ready, plan, scope, inputs_unchanged) = (
                        pipeline.clone(),
                        ready.clone(),
                        plan.clone(),
                        scope.clone(),
                        inputs_unchanged.clone(),
                    );
                    async move {
                        pipeline
                            .overlap_rar5(&scope, &plan, &ready, &inputs_unchanged)
                            .await
                    }
                }
            },
        )
        .await
        .unwrap_or(rar5::Overlap::Abandoned);
        match extracted {
            rar5::Overlap::Finished => (plan.ready_archive(&ready).await, true, None),
            rar5::Overlap::Abandoned => (None, true, None),
            rar5::Overlap::Unsupported => (
                None,
                false,
                direct::run(
                    &pipeline,
                    workflow,
                    ready.clone(),
                    vec![plan.streaming_fallback()],
                    output_planning,
                    1,
                )
                .await
                .pop(),
            ),
        }
    };
    let (
        downloaded,
        (mut extracted, (mut published, early_incomplete)),
        (overlapped, attempted_overlap, direct_fallback),
    ) = futures_util::future::join3(downloads, direct_unpack, overlap).await;
    extracted.extend(direct_fallback);
    let (downloaded, mut first_verified) = downloaded?;
    if !downloaded {
        return Ok(cancelled);
    }

    // At pp=1, the staged objects a PAR2 set verified: an archive whose volumes are all
    // verified skips the archive check. Objects, not names, as a retained index may share
    // a name with a download.
    let (files, verify_only, covered, retained) = if pp == 0 {
        let mut names = BTreeSet::new();
        if state.artifacts.iter().any(|file| {
            !file.complete || !safe_name(&file.name) || !names.insert(file.name.as_str())
        }) {
            return Err(error(
                "download has missing or damaged files or invalid filenames",
            ));
        }
        (
            std::mem::take(&mut state.artifacts),
            false,
            BTreeSet::new(),
            Vec::new(),
        )
    } else {
        let mut round = 0;
        let mut checked = Rc::new(Vec::new());
        loop {
            let name = if round == 0 {
                initial_check.into()
            } else {
                format!("PAR2 verification after recovery {round}")
            };
            let verified = match first_verified.take() {
                Some(verified) => verified,
                None => {
                    verify_step(
                        name.clone(),
                        state.artifacts.clone(),
                        groups(&deferred),
                        checked.clone(),
                    )
                    .await
                }
            };
            // Damage fails the job here unless failed output is retained.
            if verified.is_err()
                && (early_incomplete || !published.is_empty())
                && withdraw_early(&pipeline, workflow).await?.is_none()
            {
                return Ok(cancelled);
            }
            let Some(verified) = verified? else {
                return Ok(cancelled);
            };
            let (blocks, group) = match verified {
                Verified::Files(files) => break (files, false, BTreeSet::new(), Vec::new()),
                Verified::Fallback {
                    mut unchecked_archives,
                    verified,
                    retained,
                } => {
                    let covered = verified
                        .iter()
                        .map(|artifact| (artifact.scope.clone(), artifact.key.clone()))
                        .collect::<BTreeSet<_>>();
                    unchecked_archives.extend(verified);
                    if pp == 1 {
                        // Retained PAR2 files skip archive grouping.
                        break (unchecked_archives, true, covered, retained);
                    }
                    unchecked_archives.extend(retained);
                    break (unchecked_archives, false, BTreeSet::new(), Vec::new());
                }
                Verified::NeedRecovery {
                    blocks,
                    group,
                    checked: results,
                } => {
                    // Staged downloads are immutable, so the next pass reuses
                    // these block results and only checks new volumes.
                    checked = Rc::new(results);
                    (blocks, group)
                }
                Verified::Unrepairable { repair_failure } => {
                    if (early_incomplete || !published.is_empty())
                        && withdraw_early(&pipeline, workflow).await?.is_none()
                    {
                        return Ok(cancelled);
                    }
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
                    recovery: Some(Par2RecoveryDispatch {
                        round: round + 1,
                        requested_blocks: blocks,
                        selected_volumes: batch.len(),
                    }),
                    concurrent: false,
                    early_recovery: false,
                    abort_download_only: false,
                    completion: &mut Completion::new(0, 0),
                    pause_after: BTreeMap::new(),
                    lane_provider: lane_provider.clone(),
                },
            )
            .await?
            {
                return Ok(cancelled);
            }
            db.clear_download_rate(&pipeline.id).await?;
            round += 1;
        }
    };

    let files = if pp >= 2 && (policy.join_numbered_parts || policy.join_transport_streams) {
        let joined = step_with_timeout(workflow, "join numbered files", "7 days", {
            let pipeline = pipeline.clone();
            move || {
                let pipeline = pipeline.clone();
                let files = files.clone();
                async move { pipeline.join_parts(files).await }
            }
        })
        .await;
        if joined.is_err()
            && (early_incomplete || !published.is_empty())
            && withdraw_early(&pipeline, workflow).await?.is_none()
        {
            return Ok(cancelled);
        }
        let Some(joined) = joined? else {
            return Ok(cancelled);
        };
        joined
    } else {
        files
    };
    let (mut archives, mut singles) = if pp >= 2 || verify_only {
        let (archives, mut singles, ambiguous) = group_volumes(files);
        singles.extend(retained);
        let mut unordered = false;
        for (format, volumes) in ambiguous {
            // A format the policy leaves packed passes through as files, as on any group.
            if format_enabled(&policy, format) && !all_covered(&covered, &volumes) {
                unordered = true;
            } else {
                singles.extend(volumes);
            }
        }
        if unordered {
            // Neither extraction nor the archive check can order these volumes.
            // Planning grouped by NZB hints, so an archive may have been published early.
            if (early_incomplete || !published.is_empty())
                && withdraw_early(&pipeline, workflow).await?.is_none()
            {
                return Ok(cancelled);
            }
            let repair_failure = failed::unrepairable(
                "two files claim the same archive volume",
                policy.retain_failed_output,
            )?;
            return pipeline
                .retain_failed(
                    workflow,
                    state.artifacts,
                    repair_failure,
                    "group archive volumes",
                    cancelled,
                )
                .await;
        }
        (archives, singles)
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
    // At pp=1 a group PAR2 verified throughout is published as files, as when PAR2 covers
    // the whole job; a group with any other volume is checked. This follows opaque RAR
    // grouping, which may join a verified volume to unverified ones.
    if !covered.is_empty() {
        archives.retain(|archive| {
            let checked = !all_covered(&covered, &archive.volumes);
            if !checked {
                singles.extend(archive.volumes.iter().cloned());
            }
            checked
        });
    }
    if pp == 2 || verify_only {
        singles.extend(
            archives
                .iter()
                .flat_map(|archive| archive.volumes.iter().cloned()),
        );
    }
    let direct_rar5 = direct_destination
        && output_planning
        && archives.len() == 1
        && singles.is_empty()
        && published.is_empty()
        && !early_incomplete;
    if attempted_overlap {
        if direct_rar5 && !verify_only && overlapped.as_ref() == archives.first() {
            let Some(path) = publish_rar5(&pipeline, workflow, &overlap_scope).await? else {
                return Ok(cancelled);
            };
            if let Some(output) = path {
                return Ok(Outcome {
                    output: Some(output),
                    download_bytes: Some(state.bytes),
                    ..cancelled
                });
            }
        }
        step(workflow, "abandon speculative RAR5 extraction", {
            let (pipeline, scope) = (pipeline.clone(), overlap_scope.clone());
            move || {
                let (pipeline, scope) = (pipeline.clone(), scope.clone());
                async move { pipeline.abandon_rar5_overlap(&scope).await }
            }
        })
        .await?;
    }
    let mut resumed_rar5 = BTreeSet::new();
    if !verify_only {
        for (position, archive) in archives.iter().enumerate() {
            if archive.format != "rar"
                || extracted.iter().any(|(candidate, _)| candidate == archive)
                || published
                    .iter()
                    .any(|early| same_archive(archive, &early.archive))
            {
                continue;
            }
            let scope = format!("{}-unpack{position}", pipeline.id);
            let Some(supported) = step(workflow, &format!("catalog RAR5 {position}"), {
                let (pipeline, archive) = (pipeline.clone(), archive.clone());
                move || {
                    let (pipeline, archive, scope) =
                        (pipeline.clone(), archive.clone(), scope.clone());
                    async move {
                        pipeline
                            .catalog_rar5(&scope, &archive, output_planning, direct_rar5)
                            .await
                    }
                }
            })
            .await?
            else {
                return Ok(cancelled);
            };
            if supported {
                resumed_rar5.insert(position);
            }
        }
    }
    let mut stream_destination = resumed_rar5.is_empty()
        && direct_destination
        && !verify_only
        && !archives.is_empty()
        && singles.is_empty();
    // With nothing published early, a job with few volumes checks its paths in the first
    // publication step, which saves a separate step for small jobs.
    let mut check_in_publication = false;
    if stream_destination && policy.deobfuscate {
        stream_destination = false;
        if archives.iter().all(publication::has_path_catalog)
            && published.is_empty()
            && !early_incomplete
            && (archives.len() == 1 || check_multi_archive_paths)
            && archives
                .iter()
                .map(|archive| archive.volumes.len())
                .sum::<usize>()
                <= MAX_CHECKED_VOLUMES
        {
            stream_destination = true;
            check_in_publication = true;
        } else if archives.iter().all(publication::has_path_catalog) {
            let step_name = if archives.iter().all(|archive| archive.format == "zip") {
                "check ZIP publication paths"
            } else {
                "check archive publication paths"
            };
            let Some(static_names) = step(workflow, step_name, {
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
    if early_incomplete
        || !published.is_empty()
            && !(stream_destination
                && published.iter().all(|early| {
                    archives
                        .iter()
                        .any(|archive| same_archive(archive, &early.archive))
                }))
    {
        // Early publication stopped part way, or the verified download no longer matches what
        // was published early: withdraw it all and publish through the regular path.
        if withdraw_early(&pipeline, workflow).await?.is_none() {
            return Ok(cancelled);
        }
        published.clear();
    }
    let mut checked = None;
    if check_in_publication {
        let scope = format!("{}-destination0", pipeline.id);
        let Some(publication) = step_with_timeout(
            workflow,
            "check paths and extract to destination 0",
            "7 days",
            {
                let (pipeline, archives, scope) =
                    (pipeline.clone(), archives.clone(), scope.clone());
                move || {
                    let (pipeline, archives, scope) =
                        (pipeline.clone(), archives.clone(), scope.clone());
                    async move {
                        pipeline
                            .extract_checked_to_destination(&scope, &archives)
                            .await
                    }
                }
            },
        )
        .await?
        else {
            return Ok(cancelled);
        };
        match publication {
            publication::CheckedPublication::Published(path) => checked = Some((scope, path)),
            publication::CheckedPublication::Deferred => {}
            publication::CheckedPublication::Staged => stream_destination = false,
        }
    }
    if stream_destination {
        let mut completed = published
            .iter()
            .map(|early| early.scope.clone())
            .collect::<Vec<_>>();
        let mut output = published.last().map(|early| early.path.clone());
        let first_checked = checked.is_some();
        if let Some((scope, path)) = checked {
            output = Some(path);
            completed.push(scope);
        }
        for (position, archive) in archives.into_iter().enumerate() {
            if (first_checked && position == 0)
                || published
                    .iter()
                    .any(|early| same_archive(&archive, &early.archive))
            {
                continue;
            }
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
    // When each extracted archive's last volume landed, for the first-file lag.
    let mut scope_landed = Vec::with_capacity(archives.len());
    for (position, archive) in archives.into_iter().enumerate() {
        let landed = archive.last_volume_landed_ms();
        if let Some((_, scope)) = extracted
            .iter()
            .find(|(candidate, _)| candidate == &archive)
        {
            scopes.push(scope.clone());
            scope_landed.push(landed);
            continue;
        }
        let scope = format!("{}-unpack{position}", pipeline.id);
        if resumed_rar5.contains(&position) {
            let Some(true) = pipeline.run_rar5(workflow, position, &scope).await? else {
                return Ok(cancelled);
            };
            if direct_rar5 {
                let Some(path) = publish_rar5(&pipeline, workflow, &scope).await? else {
                    return Ok(cancelled);
                };
                if let Some(output) = path {
                    return Ok(Outcome {
                        output: Some(output),
                        download_bytes: Some(state.bytes),
                        ..cancelled
                    });
                }
            }
            scopes.push(scope);
            scope_landed.push(landed);
            continue;
        }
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
            scope_landed.push(landed);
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
    // The archive step can claim the destination itself. Preparation still saves the empty
    // manifest so an older deployment can resume this Workflow after a rollback.
    let skip_empty_standalone = output_planning
        && sizes.first().is_some_and(|file| file.skip_empty_standalone)
        && matches!(settings.destination, config::Destination::R2)
        && singles.is_empty()
        && scopes.len() == 1;
    if output_planning {
        let inline = sizes.first().is_some_and(|file| file.inline_r2_publication)
            && scopes.is_empty()
            && publication::fits_inline(&singles);
        let name = if inline {
            "prepare and publish standalone files"
        } else {
            "prepare publication"
        };
        let Some(prepared) = step_with_timeout(workflow, name, "7 days", {
            let (pipeline, singles, scopes) = (pipeline.clone(), singles.clone(), scopes.clone());
            move || {
                let (pipeline, singles, scopes) =
                    (pipeline.clone(), singles.clone(), scopes.clone());
                async move { pipeline.prepare_output(singles, &scopes, inline).await }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        if let Some(outcome) = prepared_outcome(name, prepared, state.bytes)? {
            return Ok(outcome);
        }
    }
    let mut output = None;
    if !skip_empty_standalone {
        let Some(path) = step_with_timeout(workflow, "publish standalone files", "7 days", {
            let pipeline = pipeline.clone();
            move || {
                let (pipeline, singles) = (pipeline.clone(), singles.clone());
                async move {
                    if output_planning {
                        let scope = publication::scope(&pipeline.id, 0);
                        pipeline.output(Some(&scope), Vec::new(), None).await
                    } else {
                        pipeline.output(None, singles, None).await
                    }
                }
            }
        })
        .await?
        else {
            return Ok(cancelled);
        };
        output = Some(path);
    }
    for (position, (scope, landed)) in scopes.into_iter().zip(scope_landed).enumerate() {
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
                        pipeline.output(Some(&scope), Vec::new(), landed).await
                    }
                }
            },
        )
        .await?
        else {
            return Ok(cancelled);
        };
        output = Some(path);
    }
    Ok(Outcome {
        output,
        download_bytes: Some(state.bytes),
        hold: None,
        discard: false,
        nested_jobs: 0,
        failure: None,
    })
}

/// Maps a publication plan that stops before publishing to the job outcome. `None` means the
/// plan is ready to publish.
fn verified_preserves(verified: &Verified, archive: &Archive) -> bool {
    match verified {
        Verified::Files(files) => archive.volumes.iter().all(|volume| files.contains(volume)),
        Verified::Fallback {
            unchecked_archives,
            verified,
            ..
        } => archive
            .volumes
            .iter()
            .all(|volume| unchecked_archives.contains(volume) || verified.contains(volume)),
        _ => false,
    }
}

async fn publish_rar5(
    pipeline: &Pipeline,
    workflow: &WorkflowStep,
    scope: &str,
) -> Result<Option<Option<String>>> {
    step(workflow, "publish resumable RAR5", {
        let (pipeline, scope) = (pipeline.clone(), scope.to_owned());
        move || {
            let (pipeline, scope) = (pipeline.clone(), scope.clone());
            async move { pipeline.publish_rar5_destination(&scope).await }
        }
    })
    .await
}

fn prepared_outcome(
    step_name: &str,
    prepared: publication::Publication,
    download_bytes: u64,
) -> Result<Option<Outcome>> {
    let cancelled = Outcome::default();
    Ok(Some(match prepared {
        publication::Publication::Ready => return Ok(None),
        publication::Publication::Published(output) => Outcome {
            output: Some(output),
            download_bytes: Some(download_bytes),
            ..cancelled
        },
        publication::Publication::Cancelled => cancelled,
        publication::Publication::NestedRejected => {
            return Err(crate::runtime::checkpoint_failure(
                step_name,
                error("A nested NZB could not be queued because it duplicates another job"),
            ))
        }
        publication::Publication::Resubmitted(nested_jobs) => Outcome {
            nested_jobs,
            download_bytes: Some(download_bytes),
            ..cancelled
        },
        publication::Publication::Hold(hold) => Outcome {
            hold: Some(hold),
            ..cancelled
        },
        publication::Publication::Abort => Outcome {
            discard: true,
            ..cancelled
        },
    }))
}

/// An early publication stands only for the identical archive: same prefix, format and staged
/// volumes in order. A repaired or regrouped archive differs.
fn same_archive(left: &Archive, right: &Archive) -> bool {
    left == right
}

/// Early publication needs a job whose files are all PAR2 files or volumes of planned
/// archives, so the verified file set cannot add standalone files or regroup volumes.
/// Whether two names claim one output: equal ignoring ASCII case, or one archive volume.
fn same_slot(left: &str, right: &str) -> bool {
    let (left, right) = (left.to_ascii_lowercase(), right.to_ascii_lowercase());
    left == right
        || archive_volume(&left).is_some_and(|volume| archive_volume(&right) == Some(volume))
}

/// Whether a PAR2 set verified every one of these staged files.
fn all_covered(covered: &BTreeSet<(String, String)>, volumes: &[Artifact]) -> bool {
    volumes
        .iter()
        .all(|volume| covered.contains(&(volume.scope.clone(), volume.key.clone())))
}

/// Withdraws everything the job published early. `None` when the job was cancelled.
async fn withdraw_early(pipeline: &Pipeline, workflow: &WorkflowStep) -> Result<Option<()>> {
    // Each step removes a bounded number of pages; these rounds cover every output, with
    // one more to observe that none remain.
    let rounds = publication::MAX_OUTPUTS.div_ceil(24 * WITHDRAW_PAGES) + 1;
    for round in 0..rounds {
        let Some(done) = step(workflow, &format!("withdraw early publication {round}"), {
            let pipeline = pipeline.clone();
            move || {
                let pipeline = pipeline.clone();
                async move { pipeline.withdraw_published().await }
            }
        })
        .await?
        else {
            return Ok(None);
        };
        if done {
            return Ok(Some(()));
        }
    }
    Err(error("early publication could not be withdrawn"))
}

fn early_publication(
    sizes: &[FilePlan],
    plans: &[direct::PlannedArchive],
    policy: &crate::output::Policy,
) -> bool {
    let planned = plans
        .iter()
        .flat_map(|plan| plan.indices.iter().copied())
        .collect::<BTreeSet<_>>();
    let single_rar = plans
        .iter()
        .filter(|plan| plan.archive.format == "rar" && plan.indices.len() == 1)
        .count();
    !plans.is_empty()
        && plans.len() <= MAX_EARLY_ARCHIVES
        && single_rar < 2
        && plans.iter().all(|plan| {
            archive_enabled(policy, &plan.archive)
                && (!policy.deobfuscate || publication::has_path_catalog(&plan.archive))
        })
        && (0..sizes.len())
            .all(|index| planned.contains(&index) || parity_name(&sizes[index].hint).is_some())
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
    recovery: Option<Par2RecoveryDispatch>,
    concurrent: bool,
    early_recovery: bool,
    abort_download_only: bool,
    completion: &'a mut Completion,
    pause_after: BTreeMap<usize, futures_channel::oneshot::Receiver<()>>,
    lane_provider: Option<Rc<str>>,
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

    fn remaining(&self) -> usize {
        self.allowed_missing.saturating_sub(self.missing)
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
    ready: &Rc<direct::Ready>,
    state: &mut DownloadState,
    batch: Batch<'_>,
) -> Result<bool> {
    let mut damaged_bytes = 0u64;
    let mut check_after = 0u64;
    let Batch {
        order,
        mut recovery,
        concurrent,
        early_recovery,
        abort_download_only,
        completion,
        mut pause_after,
        lane_provider,
    } = batch;
    let available_lanes = pipeline.lane_count(lane_provider.is_some());
    let proof_slots = lane_provider.filter(|_| available_lanes > 1).map(|host| {
        let sizes = order.iter().map(|&file| files[file].bytes);
        let slots = Rc::<[usize]>::from(lane_plan::slots(sizes, available_lanes));
        (host, slots)
    });
    let mut position = 0;
    let mut open: Option<OpenFile> = None;
    while position < order.len() {
        if state.steps >= MAX_DOWNLOAD_STEPS {
            return Err(error("NZB exceeds the workflow step budget"));
        }
        let first = order[position];
        let grouped = files[first].grouped_download;
        let mut request = StepRequest {
            files: Vec::new(),
            open: open.take(),
            stop_after: pause_after.keys().copied().collect(),
            parts: if grouped { PARTS_PER_STEP } else { 1 },
            damage_check: (early_recovery && !abort_download_only)
                .then(|| check_after.saturating_sub(damaged_bytes)),
            missing_allowance: completion.remaining(),
            share: 1,
            local_provider: false,
        };
        let mut offset = state.offset;
        for &index in &order[position..] {
            if request.files.len() == if grouped { MAX_FILES_PER_STEP } else { 1 }
                || (index != first && !files[index].grouped_download)
            {
                break;
            }
            request.files.push((index, offset, files[index].bytes));
            offset += files[index].bytes;
            if pause_after.contains_key(&index) {
                break;
            }
        }
        let part = request.open.as_ref().map_or(1, |file| file.next);
        // After the first damaged file the job downloads serially, so each recovery capacity
        // check runs before any later file starts, as early recovery expects.
        let lanes = if grouped
            && (request.files.len() > 1 || proof_slots.is_some())
            && damaged_bytes == 0
        {
            available_lanes
        } else {
            1
        };
        // Low limits and scheduled pauses can extend the wall time of a multipart step. The
        // name is the same with lanes, so an instance started before them replays its steps.
        let name = format!("download from file {first} part {part}");
        let lane_requests = (lanes > 1).then(|| {
            let files = if proof_slots.is_some() {
                request.files.len()
            } else {
                lanes
            };
            request.lanes(lanes, files)
        });
        // The first download checkpoint owns the dispatch event. Workflow replays
        // skip its callback and download retries carry a later attempt number.
        let recovery = recovery.take();
        let Some(receipt) = step_with_timeout_and_attempt(workflow, &name, "7 days", {
            let (pipeline, request, ready) = (pipeline.clone(), request.clone(), ready.clone());
            let proof_slots = proof_slots.clone();
            move |first_attempt| {
                let (pipeline, request, ready) = (pipeline.clone(), request.clone(), ready.clone());
                let lane_requests = lane_requests.clone();
                let proof_slots = proof_slots.clone();
                async move {
                    if let Some(dispatch) = recovery.filter(|_| first_attempt) {
                        let tag = pipeline
                            .env
                            .get_binding::<WorkerVersionMetadata>("WORKER_VERSION")
                            .ok()
                            .map(|version| version.tag());
                        observability::par2_recovery_dispatch(dispatch, tag.as_deref());
                    }
                    // A speed limit or pause keeps the step serial, so waves stay paced.
                    let paced = match &lane_requests {
                        Some(_) => download::paced(&pipeline.env, &Db::new(&pipeline.env)?).await?,
                        None => true,
                    };
                    match lane_requests {
                        Some(requests) if !paced => {
                            pipeline
                                .download_lanes(
                                    requests,
                                    &ready,
                                    abort_download_only,
                                    proof_slots
                                        .as_ref()
                                        .map(|(host, slots)| (host.as_ref(), &slots[position..])),
                                    lanes,
                                )
                                .await
                        }
                        _ => {
                            pipeline
                                .download_step(&request, &ready, (concurrent, abort_download_only))
                                .await
                        }
                    }
                }
            }
        })
        .await?
        else {
            return Ok(false);
        };
        state.steps += 1;
        completion
            .record(receipt.missing)
            .map_err(|err| crate::runtime::checkpoint_failure(&name, err))?;
        if receipt.damaged {
            return Err(crate::runtime::checkpoint_failure(
                &name,
                error("Download has missing or damaged articles and recovery is disabled"),
            ));
        }
        let mut check = None;
        let mut resume = None;
        for Committed {
            index,
            artifact,
            received,
        } in receipt.committed
        {
            state.bytes = state.bytes.saturating_add(received);
            state.offset += files[index].bytes;
            ready.commit(index, &artifact);
            let incomplete = !artifact.complete && parity_name(&artifact.name).is_none();
            if incomplete {
                damaged_bytes =
                    damaged_bytes.saturating_add(artifact.bytes.max(files[index].bytes).max(1));
                if early_recovery && !abort_download_only && damaged_bytes >= check_after {
                    // Check the first damaged file, then wait for the damaged byte count to
                    // double so rereading previous files stays linear in downloaded bytes.
                    check_after = damaged_bytes.saturating_mul(2);
                    check = Some(index);
                }
            }
            state.artifacts.push(artifact);
            position += 1;
            resume = pause_after.remove(&index);
        }
        open = receipt.open;
        if let Some(index) = check {
            let offset = state.offset;
            let name = format!("check recovery after file {index}");
            let failure = step(workflow, &name, {
                let (pipeline, downloads, remaining) = (
                    pipeline.clone(),
                    state.artifacts.clone(),
                    order[position..].to_vec(),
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
        if let Some(resume) = resume {
            let _ = resume.await;
        }
    }

    Ok(true)
}

impl Pipeline {
    /// Lanes available to a grouped download step: one without the lane binding. The optional
    /// `DOWNLOAD_LANES` var lowers the count; `1` turns lanes off without a code rollback.
    fn lane_count(&self, local_provider: bool) -> usize {
        let bound = worker::js_sys::Reflect::get(&self.env, &"LANES".into())
            .is_ok_and(|binding| !binding.is_undefined() && !binding.is_null());
        if !bound {
            return 1;
        }
        let max = if local_provider {
            download::PROOF_CONNECTIONS
        } else {
            DOWNLOAD_LANES
        };
        self.env
            .var("DOWNLOAD_LANES")
            .ok()
            .and_then(|value| value.to_string().parse::<usize>().ok())
            .map_or(DOWNLOAD_LANES, |lanes| lanes.clamp(1, max))
    }

    /// Downloads each request's file in its own lane object and joins the receipts. Lanes are
    /// separate invocations, so their article reads, decoding, hashing and part uploads run in
    /// parallel. Each lane journals its parts, and a retried step resumes every file.
    async fn download_lanes(
        &self,
        requests: Vec<StepRequest>,
        ready: &direct::Ready,
        download_only: bool,
        proof_slots: Option<(&str, &[usize])>,
        lanes: usize,
    ) -> Result<Option<StepReceipt>> {
        let namespace = self.env.durable_object("LANES")?;
        let hint = crate::runtime::placement_hint(&self.env);
        let deadline = crate::meter::deadline();
        let allowance = requests
            .first()
            .map_or(0, |request| request.missing_allowance);
        let results: std::cell::RefCell<Vec<Option<Result<Option<StepReceipt>>>>> =
            std::cell::RefCell::new((0..requests.len()).map(|_| None).collect());
        // Lanes finished in file order so far, the missing articles they reported, and
        // whether one of them stopped further signals.
        let signalled = std::cell::Cell::new((0usize, 0usize, false));
        // Direct Unpack and early publication may start on a file as soon as it and every
        // file before it in the step have committed. As in a serial step, no file is signalled
        // after an earlier one failed, stayed open, arrived damaged or took the job past its
        // missing articles.
        let advance = || {
            let results = results.borrow();
            let (mut next, mut missing, mut stopped) = signalled.get();
            while let Some(Some(result)) = results.get(next) {
                match result {
                    Ok(Some(receipt)) if !stopped => {
                        missing += receipt.missing;
                        if missing <= allowance && !lane_unfinished(receipt) {
                            for file in &receipt.committed {
                                ready.commit(file.index, &file.artifact);
                            }
                            // A damaged file ends the signals, as it ends a serial step: its
                            // recovery check runs before any later file can be published.
                            stopped = lane_damaged(receipt);
                        } else {
                            stopped = true;
                        }
                    }
                    _ => stopped = true,
                }
                next += 1;
            }
            signalled.set((next, missing, stopped));
        };
        let call = |position: usize, slot: usize, mut request: StepRequest| {
            let (namespace, results, advance) = (&namespace, &results, &advance);
            async move {
                let result = async {
                    // A retry reaches the same object and waits for any earlier attempt on
                    // that file. Proof files use their fixed slot in the full download order.
                    let file = request.files.first().map_or(position, |file| file.0);
                    let name = match proof_slots {
                        Some((host, _)) => format!("provider/{host}/{slot}"),
                        None => format!("{}-f{file}", self.id),
                    };
                    request.local_provider = proof_slots.is_some();
                    let body = serde_json::to_string(&LaneRequest {
                        job: self.id.clone(),
                        request,
                        download_only,
                        deadline,
                    })?;
                    let stub = match hint {
                        Some(hint) => namespace.get_by_name_with_location_hint(&name, hint)?,
                        None => namespace.get_by_name(&name)?,
                    };
                    let mut init = worker::RequestInit::new();
                    init.with_method(worker::Method::Post)
                        .with_headers(nzb_core::observability::headers()?)
                        .with_body(Some(body.into()));
                    let mut response = stub
                        .fetch_with_request(worker::Request::new_with_init(
                            "https://lane.internal/download",
                            &init,
                        )?)
                        .await?;
                    if response.status_code() != 200 {
                        return Err(error("download lane unavailable"));
                    }
                    match response.json::<LaneReply>().await? {
                        LaneReply::Done(receipt) => Ok(receipt),
                        LaneReply::Failed(message) => Err(error(message)),
                    }
                }
                .await;
                results.borrow_mut()[position] = Some(result);
                advance();
            }
        };
        let calls = (0..lanes).map(|slot| {
            let (call, requests, signalled) = (&call, &requests, &signalled);
            async move {
                for (position, request) in requests.iter().enumerate() {
                    if proof_slots.map_or(position, |(_, slots)| slots[position]) != slot {
                        continue;
                    }
                    // Finish initial peers even if an earlier peer returned immediately.
                    // Beyond those peers only start a file while ordered receipts can advance.
                    if position >= lanes && signalled.get().2 {
                        break;
                    }
                    call(position, slot, request.clone()).await;
                }
            }
        });
        // Every lane runs to its end before the step returns, so none outlives the step.
        futures_util::future::join_all(calls).await;
        // Results count in file order. A lane after an unfinished one is not reported, as in
        // a serial step; its committed upload is adopted again when the job reaches it.
        // Past the job's missing-article allowance the result is final, so a later lane's
        // error cannot replace the completion-threshold failure.
        let mut receipts = Vec::new();
        let mut missing = 0;
        for result in results.into_inner() {
            let Some(result) = result else {
                break;
            };
            let Some(receipt) = result? else {
                // A cancelled job ends its lanes without a receipt.
                return Ok(None);
            };
            missing += receipt.missing;
            // A damaged file ends the step, as in a serial step, so its recovery check runs
            // before any later file in this group is signalled or published.
            let unfinished =
                lane_unfinished(&receipt) || missing > allowance || lane_damaged(&receipt);
            receipts.push(receipt);
            if unfinished {
                break;
            }
        }
        Ok(Some(join_lanes(receipts)))
    }
}

/// Whether a lane committed a damaged file other than parity.
fn lane_damaged(receipt: &StepReceipt) -> bool {
    receipt
        .committed
        .iter()
        .any(|file| !file.artifact.complete && parity_name(&file.artifact.name).is_none())
}

/// Whether a lane left its file uncommitted.
fn lane_unfinished(receipt: &StepReceipt) -> bool {
    receipt.committed.is_empty() || receipt.open.is_some() || receipt.damaged
}

#[derive(Serialize, Deserialize)]
struct LaneRequest {
    job: String,
    request: StepRequest,
    download_only: bool,
    /// The calling Workflow step's deadline, so the lane records its stage receipt.
    #[serde(default)]
    deadline: Option<u64>,
}

#[derive(Serialize, Deserialize)]
enum LaneReply {
    Done(Option<StepReceipt>),
    Failed(String),
}

/// Runs one file of a grouped download step in its own invocation. Progress lives in the
/// job's D1 checkpoints and staged uploads. A retry of the file uses the same lane object.
#[cfg(feature = "archive-worker")]
#[worker::durable_object]
pub struct DownloadLane {
    env: Env,
    /// One download at a time per file, so a retry never writes beside a stale attempt.
    busy: futures_util::lock::Mutex<()>,
}

#[cfg(not(feature = "articles-worker"))]
async fn proof_lane_permit() -> futures_util::lock::OwnedMutexGuard<()> {
    use std::sync::Arc;

    use futures_util::lock::Mutex;

    // Two co-located proof lanes fit their bounded article wave and both multipart buffers
    // into the isolate. Additional lanes wait while keeping their own file ordering lock.
    thread_local! {
        static PERMITS: [Arc<Mutex<()>>; 2] = std::array::from_fn(|_| Arc::new(Mutex::new(())));
    }

    let [first, second] = PERMITS.with(Clone::clone);
    match select(first.lock_owned(), second.lock_owned()).await {
        Either::Left((permit, _)) | Either::Right((permit, _)) => permit,
    }
}

#[cfg(feature = "archive-worker")]
impl worker::DurableObject for DownloadLane {
    fn new(_state: worker::State, env: Env) -> Self {
        Self {
            env,
            busy: futures_util::lock::Mutex::new(()),
        }
    }

    async fn fetch(&self, mut request: worker::Request) -> Result<worker::Response> {
        // Publication has no lane state. Each part gets its own invocation
        // before making the R2 calls through the PAR2 binding.
        if request.path() == "/publish" {
            let context =
                nzb_core::observability::Observation::request("lane", "/publish", &request, true);
            return nzb_core::observability::http(context, async {
                self.env.service("PAR2")?.fetch_request(request).await
            })
            .await;
        }
        let context =
            nzb_core::observability::Observation::request("lane", "/download", &request, true);
        nzb_core::observability::http(context, async {
            let lane: LaneRequest = request
                .json()
                .await
                .map_err(|_| error("invalid download lane request"))?;
            let _busy = self.busy.lock().await;
            let _proof_permit = if lane.request.local_provider {
                Some(proof_lane_permit().await)
            } else {
                None
            };
            let files = lane.request.files.iter().map(|file| file.0 + 1).max();
            let ready = direct::Ready::new(files.unwrap_or_default());
            let pipeline = Pipeline {
                env: self.env.clone(),
                id: lane.job,
            };
            // The step reports its failure message, as the same step would without lanes.
            // The lane runs under its step's deadline, which also lets it record the fetch
            // stage receipt the step would have written.
            let deadline = lane
                .deadline
                .unwrap_or_else(|| crate::meter::now() + LANE_DEADLINE_MS);
            let reply = match crate::meter::deadline_scope(
                deadline,
                pipeline.download_step(&lane.request, &ready, (true, lane.download_only)),
            )
            .await
            {
                Ok(receipt) => LaneReply::Done(receipt),
                Err(err) => LaneReply::Failed(err.to_string()),
            };
            worker::Response::from_json(&reply)
        })
        .await
    }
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
    format_enabled(policy, &archive.format)
}

fn format_enabled(policy: &crate::output::Policy, format: &str) -> bool {
    match format {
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

impl Archive {
    fn last_volume_landed_ms(&self) -> Option<u64> {
        let mut landed = None;
        for volume in &self.volumes {
            landed = landed.max(Some(volume.landed_ms?));
        }
        landed
    }
}

/// Groups archive volumes. Files that claim another file's volume stay single.
fn group_archives(files: Vec<Artifact>) -> (Vec<Archive>, Vec<Artifact>) {
    let (archives, mut singles, ambiguous) = group_volumes(files);
    singles.extend(ambiguous.into_iter().flat_map(|(_, volumes)| volumes));
    (archives, singles)
}

/// Format and files of each group in which two files claim one volume.
type Unordered = Vec<(&'static str, Vec<Artifact>)>;

/// Groups archive volumes and returns files that claim another file's volume separately.
fn group_volumes(files: Vec<Artifact>) -> (Vec<Archive>, Vec<Artifact>, Unordered) {
    let grouped = volumes::group(files, |file| file.name.as_str());
    let archives = grouped
        .groups
        .into_iter()
        .map(|group| Archive {
            prefix: group.prefix,
            format: group.format.into(),
            volumes: group.volumes,
        })
        .collect();
    (archives, grouped.singles, grouped.ambiguous)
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

/// Block results carried to the next step stay well inside its output limit;
/// files past the budget are checked again.
const REUSE_BYTES: usize = 256 * 1024;

fn reusable(checked: &[CheckedFile]) -> usize {
    let mut total = 0;
    checked
        .iter()
        .take_while(|file| {
            total = serde_json::to_vec(file)
                .map_or(usize::MAX, |bytes| total.saturating_add(bytes.len() + 1));
            total <= REUSE_BYTES
        })
        .count()
}

async fn match_parity_names(
    context: &Phase<'_>,
    scopes: &StagedScopes,
    first_16k: &BTreeMap<(String, String), [u8; 16]>,
    set: &RecoverySet<'_>,
    earlier: &BTreeSet<String>,
    files: &mut BTreeMap<String, Artifact>,
    unknown: &mut usize,
) -> Result<()> {
    use md5::{Digest, Md5};
    use nzb_storage::RangeStore;

    // Keep length separate to skip probing staged objects of unrelated sizes.
    // A present digest with no name is ambiguous within that length.
    let mut expected = BTreeMap::<_, HashMap<_, Option<_>>>::new();
    let mut named = BTreeSet::new();
    for file in set.files() {
        if let Ok(name) = std::str::from_utf8(&file.name) {
            named.insert(name);
            if safe_name(name) && !files.contains_key(name) && file.length != 0 {
                expected
                    .entry(file.length)
                    .or_default()
                    .entry(file.first_16k_md5)
                    .and_modify(|target| *target = None)
                    .or_insert(Some(name));
            }
        }
    }
    // A staged file this set already names, possibly under an alias an earlier set gave
    // it, is not a candidate for another of its files.
    let named_objects = named
        .iter()
        .filter_map(|name| files.get(*name))
        .map(|artifact| (artifact.scope.as_str(), artifact.key.as_str()))
        .collect::<BTreeSet<_>>();
    let mut matches = BTreeMap::<_, Vec<_>>::new();
    for (name, artifact) in files.iter() {
        let Some(wanted) = expected.get(&artifact.bytes) else {
            continue;
        };
        if named.contains(name.as_str())
            || named_objects.contains(&(artifact.scope.as_str(), artifact.key.as_str()))
        {
            continue;
        }
        // Probed downloads are already hashed; files repaired earlier in
        // this pass are read here.
        let digest = match first_16k.get(&(artifact.scope.clone(), artifact.key.clone())) {
            Some(&digest) => digest,
            None => {
                let staged = context.open_from(scopes, artifact).await?;
                let bytes = context
                    .store
                    .read_range(staged.key(), 0, artifact.bytes.min(16_384) as usize)
                    .await
                    .map_err(storage_error)?;
                Md5::digest(&bytes).into()
            }
        };
        if let Some(Some(target)) = wanted.get(&digest) {
            matches.entry(*target).or_default().push(name.clone());
        }
    }
    for (target, mut names) in matches {
        // Names an earlier set gave one staged file are a single candidate.
        let objects = names
            .iter()
            .map(|name| (&files[name].scope, &files[name].key))
            .collect::<BTreeSet<_>>();
        if objects.len() == 1 {
            // Prefer a name no earlier set describes, which this set may take over.
            names.sort_by_key(|name| earlier.contains(name));
            names.truncate(1);
        }
        if let [old] = names.as_slice() {
            // A file an earlier set describes keeps its name; this set gets its own copy.
            // A copy whose name claims the same output or archive volume as the original
            // would conflict with it, so that file takes the new name as before.
            if earlier.contains(old) && !same_slot(old, target) {
                let mut artifact = files[old].clone();
                artifact.name = target.into();
                files.insert(artifact.name.clone(), artifact);
                continue;
            }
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
