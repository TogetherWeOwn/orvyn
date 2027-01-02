use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, HashMap},
    future::{poll_fn, Future},
    ops::AsyncFnOnce,
    pin::{pin, Pin},
    rc::Rc,
    time::Duration,
};

use futures_util::{
    future::{maybe_done, select, Either, MaybeDone},
    StreamExt, TryStreamExt,
};
use nzb_core::{
    article_name::{ArticleName, SafeName},
    checksum_lists::ListKind,
    lane_slots::{Claim, Slots},
    observability::{self, Par2RecoveryDispatch},
};
use nzb_index::NzbDocument;
use nzb_par2::{
    workers::ServiceExecutor, CheckedFile, Damaged, DownloadDigest, FileNames, RecoverySet,
    VolumeSets,
};
use nzb_storage::{
    cleanup_job,
    s3::S3Store,
    workers::{R2Store, WorkerDestination, WorkerHttp},
    CancellationToken, CleanupJournal, Destination, MultipartStore, Part, StagedArtifact,
    StagedScopes, StagingJob,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[cfg(feature = "archive-worker")]
use wasm_bindgen::prelude::*;
use worker::{Delay, Env, Result, WorkerVersionMetadata};

use crate::{
    config,
    coordinator::{clean_outputs, Command, REMOVED_LAST},
    db::{ClaimedPhase, Db, FinalJournal, Journal, LiveControls},
    download, error, hold,
    runtime::{any_version_step, step, step_with_timeout, WorkflowStep},
    staging,
};

mod arrival;
mod checks;
mod compose;
mod direct;
mod failed;
mod join;
mod lane_plan;
mod nested;
mod parity_sets;
mod publication;
mod rar5;
mod saved_names;
mod staged_generation;
mod stand_in;
mod stored;
mod volumes;

use arrival::{Arrivals, Skipped};
use parity_sets::{Group, Placed};
use saved_names::fallback_name;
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
const CANCEL_WATCH_SECONDS: u64 = 10;
const MAX_MANIFEST: usize = 8 * 1024 * 1024;

const MAX_DOWNLOAD_STEPS: usize = 22_000;
const PARTS_PER_STEP: u16 = 3;
const DOWNLOAD_LANES: usize = 3;
const LANE_PARTS: u16 = 64;
const LANE_DEADLINE_MS: u64 = 15 * 60 * 1000;
const PROOF_LANE_SLOTS: usize = 2;
const MAX_FILES_PER_STEP: usize = 64;
/// D1 queries after which a download step ends at the next file boundary. Workers allow
/// 1,000 per invocation; speed-limit polling and progress writes count against it.
const STEP_D1_BUDGET: u32 = 400;
const PROBES_IN_FLIGHT: usize = 6;
const MAX_STAGED_ARCHIVES: usize = 32;
const MAX_CHECKED_VOLUMES: usize = 8;
// Longer than a deploy leaves the queue on its old version, with the retries of the step.
const NEW_ATTEMPT_REQUESTS: usize = 60;

#[derive(Deserialize)]
struct StagedKey {
    object_key: String,
}
const PREFLIGHT_WINDOW: usize = 256;
const MAX_PREFLIGHT_FILES_PER_STEP: usize = 8;

fn download_key(scope: &str) -> String {
    format!("_staging/{scope}/file")
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct PartReceipt {
    cursor: download::Cursor,
    etag: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    next_etags: Vec<Option<String>>,
    done: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<checks::DigestCheckpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    crcs: Option<Vec<u32>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    single_put: Option<StagedGeneration>,
}

/// A part whose articles have arrived and whose checkpoint isn't written yet.
struct FetchedPart {
    number: u16,
    done: bool,
    damaged: bool,
    last: bool,
    crc: Option<u32>,
    cursor: download::Cursor,
    digest: Option<checks::DigestCheckpoint>,
    tail: Option<Vec<u8>>,
}

/// Runs `side` too while `main` runs, stopping `main` early if `side` finishes with an error.
async fn meanwhile<M: Future, T, E>(
    main: M,
    mut side: Pin<&mut MaybeDone<impl Future<Output = std::result::Result<T, E>>>>,
) -> Option<M::Output> {
    let mut main = pin!(main);
    poll_fn(|cx| {
        if side.as_mut().poll(cx).is_ready() && matches!(side.as_mut().output_mut(), Some(Err(_))) {
            return std::task::Poll::Ready(None);
        }
        main.as_mut().poll(cx).map(Some)
    })
    .await
}

async fn ended<F: Future>(mut side: Pin<Box<MaybeDone<F>>>) -> F::Output {
    side.as_mut().await;
    side.as_mut()
        .take_output()
        .expect("its output is taken once")
}

enum UploadedPart {
    /// The whole file, in one request.
    Object(StagedGeneration),
    Part(String),
}

impl StagedGeneration {
    fn completed(object: worker::Object) -> Self {
        Self {
            etag: object.etag(),
            version: object.version(),
            size: None,
            uploaded_ms: None,
        }
    }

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
    receipt: std::borrow::Cow<'a, PartReceipt>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    tail: Option<[u8; 32]>,
    checksum: [u8; 32],
}

impl DownloadCheckpoint<'_> {
    fn checksum(&self, source: (&str, u32, usize, &str)) -> Result<[u8; 32]> {
        let bytes =
            serde_json::to_vec(&(source, &self.upload, self.first, &self.receipt, self.tail))?;
        Ok(Sha256::digest(bytes).into())
    }

    fn verify(&self, source: (&str, u32, usize, &str), upload: &str) -> Result<()> {
        if self.checksum != self.checksum(source)? || self.upload != upload {
            return Err(error("download checkpoint or source changed"));
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyCheckpoint {
    upload: String,
    first: u16,
    receipt: PartReceipt,
}

impl LegacyCheckpoint {
    fn validate(&self, file: &nzb_index::NzbFile, received: u64) -> Result<()> {
        let receipt = &self.receipt;
        let cursor = &receipt.cursor;
        let invalid = || error("invalid legacy download checkpoint");
        if !(1..=10_000).contains(&self.first)
            || cursor.received != received
            || cursor.received > cursor.offset
            || (!receipt.done && self.upload.is_empty())
        {
            return Err(invalid());
        }
        if receipt.done && !cursor.partial {
            if !cursor.at_end(file) || cursor.received != cursor.offset {
                return Err(invalid());
            }
            if self.upload.is_empty() {
                if self.first != 1 || receipt.single_put.is_none() {
                    return Err(invalid());
                }
            } else if receipt.etag.is_none()
                || receipt.next_etags.iter().any(Option::is_none)
                || usize::from(self.first) + receipt.next_etags.len()
                    != cursor.offset.div_ceil(nzb_storage::PART_SIZE as u64) as usize
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

enum StoredCheckpoint {
    Current(DownloadCheckpoint<'static>),
    Legacy(LegacyCheckpoint),
}

#[derive(Deserialize)]
struct CheckpointRow {
    file_id: usize,
    download_checkpoint: String,
    rollback_checkpoint: Option<String>,
    checkpoint_version: u8,
    done_bytes: u64,
    bytes: u64,
    posted_at: u64,
}

impl CheckpointRow {
    async fn resume(
        self,
        context: &Phase<'_>,
        open: Option<&OpenFile>,
        file: &nzb_index::NzbFile,
        scope: &str,
        etag: &str,
    ) -> Result<StoredCheckpoint> {
        let source = (scope, context.attempt(), self.file_id, etag);
        let json = &self.download_checkpoint;
        if self.checkpoint_version > 1 {
            return Err(error("unknown download checkpoint version"));
        }
        if self.checkpoint_version == 0 || self.rollback_checkpoint.is_some() {
            if let Ok(old) = serde_json::from_str::<LegacyCheckpoint>(json) {
                if serde_json::to_string(&old)? != *json
                    || self.bytes != file.total_bytes()
                    || self.posted_at != file.date
                {
                    return Err(error("legacy download checkpoint or source changed"));
                }
                old.validate(file, self.done_bytes)?;
                if let Some(saved) = &self.rollback_checkpoint {
                    let prior: DownloadCheckpoint<'_> = serde_json::from_str(saved)?;
                    // After a reset, main chooses an upload on its first write.
                    prior.verify(source, if prior.first == 0 { "" } else { &old.upload })?;
                    if prior.receipt.done
                        || old.receipt.cursor.offset < prior.receipt.cursor.offset
                        || usize::from(old.first) + old.receipt.next_etags.len()
                            <= usize::from(prior.first) + prior.receipt.next_etags.len()
                    {
                        return Err(error("rollback checkpoint did not advance"));
                    }
                    // Main replays the cached open file. Keep its upload and restore
                    // the verified boundary before overwriting any later parts.
                    if let Some(open) = open.filter(|_| !old.receipt.done) {
                        if old.upload != open.upload || open.next != old.first {
                            return Err(error("rollback checkpoint out of order"));
                        }
                        let next = usize::from(prior.first) + 1 + prior.receipt.next_etags.len();
                        if next == usize::from(open.next) || prior.first == open.next {
                            self.rewind(context, scope, &old.upload, &prior).await?;
                            return Ok(StoredCheckpoint::Current(prior));
                        }
                    }
                }
                if old.receipt.done || open.is_some() {
                    return Ok(StoredCheckpoint::Legacy(old));
                }
                // Part zero precedes part one for both readers. Retire the cursor
                // durably before stage_object can abort the legacy upload.
                let mut reset = DownloadCheckpoint {
                    upload: "".into(),
                    first: 0,
                    receipt: std::borrow::Cow::Owned(PartReceipt::default()),
                    tail: None,
                    checksum: [0; 32],
                };
                reset.checksum = reset.checksum(source)?;
                self.rewind(context, scope, &old.upload, &reset).await?;
                return Ok(StoredCheckpoint::Current(reset));
            }
        }
        Ok(StoredCheckpoint::Current(serde_json::from_str(json)?))
    }

    async fn rewind(
        &self,
        context: &Phase<'_>,
        scope: &str,
        upload: &str,
        checkpoint: &DownloadCheckpoint<'_>,
    ) -> Result<()> {
        let update = context.db.sql(
            "UPDATE job_file_progress SET done_bytes = ?1, download_checkpoint = ?2,
               checkpoint_version = 1, rollback_checkpoint = NULL
             WHERE job_id = ?3 AND file_id = ?4 AND attempt = ?5 AND download_checkpoint = ?6
               AND attempt = (SELECT attempt FROM jobs WHERE id = ?3 AND running = 1)
               AND EXISTS (SELECT 1 FROM staging_uploads
                           WHERE job_id = ?3 AND object_key = ?7 AND upload_id = ?8)",
            &[
                (checkpoint.receipt.cursor.received as f64).into(),
                serde_json::to_string(checkpoint)?.into(),
                context.id.into(),
                (self.file_id as u32).into(),
                context.attempt().into(),
                self.download_checkpoint.as_str().into(),
                download_key(scope).into(),
                upload.into(),
            ],
        )?;
        let result = update.run().await?;
        if result.meta()?.and_then(|meta| meta.changes) != Some(1) {
            return Err(error("legacy download checkpoint changed"));
        }
        Ok(())
    }
}

fn tail_key(scope: &str, part: u16) -> String {
    format!("_staging/{scope}/tail-{}", part % 2)
}

#[derive(Clone, Serialize, Deserialize)]
struct OpenFile {
    index: usize,
    upload: String,
    cursor: download::Cursor,
    parts: Vec<(u16, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    crcs: Option<Vec<u32>>,
    next: u16,
}

impl OpenFile {
    // A retry can find a different object of the same size after losing the
    // completion response. Check it before trusting the cursor's article checks.
    async fn check_completed_parts(
        &self,
        context: &Phase<'_>,
        key: &str,
        etag: &str,
    ) -> Result<()> {
        use nzb_storage::{RangeStore, StorageError, PART_SIZE};
        let crcs = self
            .crcs
            .as_deref()
            .filter(|parts| parts.len() as u64 == self.cursor.offset.div_ceil(PART_SIZE as u64))
            .ok_or_else(|| error("missing checksums for resumed download"))?;
        for (offset, expected) in (0..self.cursor.offset).step_by(PART_SIZE).zip(crcs) {
            if context.cancel.is_cancelled() {
                return Err(storage_error(StorageError::Cancelled));
            }
            let length = (self.cursor.offset - offset).min(PART_SIZE as u64) as usize;
            let bytes = context
                .store
                .read_staged(key, Some(etag), offset, length)
                .await
                .map_err(storage_error)?;
            if crc32fast::hash(&bytes) != *expected {
                return Err(storage_error(StorageError::ChangedObject));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct StepRequest {
    files: Vec<(usize, u64, u64)>,
    open: Option<OpenFile>,
    stop_after: BTreeSet<usize>,
    parts: u16,
    damage_check: Option<u64>,
    missing_allowance: usize,
    #[serde(default)]
    share: u32,
    #[serde(default)]
    local_provider: bool,
}

impl StepRequest {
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

fn join_lanes(receipts: Vec<StepReceipt>) -> StepReceipt {
    let mut joined = StepReceipt::default();
    for receipt in receipts {
        joined.missing += receipt.missing;
        joined.damaged |= receipt.damaged;
        let unfinished = lane_unfinished(&receipt);
        joined.committed.extend(receipt.committed);
        if unfinished {
            joined.open = receipt.open;
            joined.restart = receipt.restart;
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
    restart: bool,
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
    /// Published under this name, whatever the naming settings say.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    verbatim: bool,
    /// What did not arrive, as [download::Loss] reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    loss: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<DownloadDigest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    crcs: Option<compose::PartCrcs>,
    /// The ETag of the staged object. Older saved results have it only in `crcs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    landed_ms: Option<u64>,
    /// PAR2 data may describe this archive volume as another file or could not be read, so only
    /// unpacking the volume shows that it is whole.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    unproven: bool,
    /// Every article of this download matched a checksum. An earlier version did not record it, and
    /// this version also uses its downloads.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    checked: bool,
}

impl Artifact {
    fn staged(scope: &str, key: String, name: String, staged: &StagedArtifact) -> Self {
        Self {
            scope: scope.into(),
            key,
            name,
            bytes: staged.bytes(),
            complete: true,
            verbatim: false,
            loss: None,
            digest: None,
            crcs: None,
            etag: staged.etag().map(str::to_owned),
            landed_ms: None,
            unproven: false,
            checked: true,
        }
    }

    fn etag(&self) -> Option<String> {
        let recorded = || self.crcs.as_ref().map(|crcs| crcs.etag.clone());
        self.etag.clone().or_else(recorded)
    }

    fn loss(&self) -> download::Loss {
        match &self.loss {
            Some(loss) => download::Loss::read(loss),
            // An earlier version did not record what it lost or could not check.
            None if !self.checked => download::Loss::read(&format!("0?{}", self.bytes)),
            None => download::Loss::default(),
        }
    }

    async fn check_whole_crc(&mut self, context: &Phase<'_>, fresh: bool) -> Result<()> {
        if !self.complete {
            return Ok(());
        }
        // Individually valid articles can come from different versions of the file.
        let claims = self.loss().checksums;
        if !claims.is_empty() {
            // The write response binds the part CRCs to this generation. Later checks
            // must confirm that storage still has it before reusing them.
            let crc32 = match &self.crcs {
                Some(crcs) if fresh => checks::combine_parts(self.bytes, &crcs.parts),
                _ => checks::sfv_crc(context, self, None).await?,
            };
            self.checked = claims == [crc32];
        }
        Ok(())
    }

    /// Whether all of it arrived, but the file does not have the checksum that the poster gave.
    fn contradicted(&self) -> bool {
        self.complete && !self.checked && !self.loss().checksums.is_empty()
    }

    fn download<'a>(&self, downloads: &'a Downloads) -> Option<&'a Download> {
        downloads.get(&(self.scope.clone(), self.key.clone()))
    }

    /// The name that the download was posted with.
    fn posted<'a>(&'a self, downloads: &'a Downloads) -> &'a str {
        let download = self.download(downloads);
        download.map_or(&self.name, |download| &download.name)
    }

    /// Whether it has the length and the first 16 KiB of a file that PAR2 describes.
    fn is_described(&self, downloads: &Downloads, file: &nzb_par2::File) -> bool {
        self.bytes == file.length
            && self
                .download(downloads)
                .is_some_and(|origin| origin.first_16k == Some(file.first_16k_md5))
    }

    /// Whether both are the same staged object.
    fn is(&self, other: &Self) -> bool {
        (&self.scope, &self.key) == (&other.scope, &other.key)
    }
}

/// A download as it came, by its scope and key.
struct Download {
    name: String,
    /// The MD5 of its first 16 KiB. None for an empty file.
    first_16k: Option<[u8; 16]>,
}

type Downloads = BTreeMap<(String, String), Download>;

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

// Existing Workflow instances replay their saved file plan.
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
    #[serde(default)]
    overlap_rar5: bool,
    #[serde(default)]
    check_multi_archive_paths: bool,
    #[serde(default)]
    skip_empty_standalone: bool,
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
    /// The version that checked the files. An older version does not say.
    #[serde(default)]
    pub version: u8,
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
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        verified: Vec<Artifact>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        retained: Vec<Artifact>,
    },
    NeedRecovery {
        /// Blocks that the first damaged set needs, 0 if only the contents of the volumes are open.
        /// Always written: without a required field, any other result would be read as this one.
        blocks: usize,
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
    /// The attempt that this run belongs to. An older version's lane or slice request names none.
    attempt: Option<u32>,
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
    alive_until: Rc<Cell<u64>>,
    pub(crate) counters: download::StepCounters,
}

thread_local! {
    static PROOF_LANES: Slots = const { Slots::new(PROOF_LANE_SLOTS) };
}

impl Phase<'_> {
    /// Whether a post that is damaged or lost is PAR2, so that the job can complete without it. Every
    /// such decision is made here or by `RepairPlan::accounts_for`. Names are scrambled in ordinary
    /// posts, so what arrived shows it as well as the name. `packets` is the staged post and the set
    /// of its first packet, if it starts with one.
    async fn is_parity(
        &self,
        artifact: &Artifact,
        packets: Option<(&StagedArtifact, [u8; 16])>,
    ) -> Result<bool> {
        if parity_name(&artifact.name).is_some() {
            return Ok(true);
        }
        let Some((staged, set)) = packets else {
            return Ok(false);
        };
        self.only_packets(artifact, staged, set).await
    }

    async fn only_packets(
        &self,
        artifact: &Artifact,
        staged: &StagedArtifact,
        set: [u8; 16],
    ) -> Result<bool> {
        let gaps = artifact.loss().gaps;
        nzb_par2::only_packets(&self.store, staged, set, &gaps, &self.cancel)
            .await
            .map_err(|err| error(err.to_string()))
    }

    /// Keeps this phase's slots while it runs, and ends once the job is being cancelled.
    async fn watch(&self) {
        let interval =
            crate::runtime::poll_interval(self.env, Duration::from_secs(CANCEL_WATCH_SECONDS));
        // Apart, because a slow database read would let the slots of a running lane lapse.
        let renew = async {
            loop {
                self.alive_until
                    .set(crate::meter::now() + 3 * interval.as_millis() as u64);
                Delay::from(interval).await;
            }
        };
        let cancelled = async {
            loop {
                Delay::from(interval).await;
                if let Ok(Some(state)) = self.db.job_state(self.id).await {
                    if state == "cancelling" {
                        self.cancel.cancel();
                        return;
                    }
                }
            }
        };
        select(pin!(renew), pin!(cancelled)).await;
    }

    /// Looks again on this lane's own timer. A wake-up from another lane would run this code
    /// inside that lane's object, where this lane's requests never finish.
    pub(crate) async fn claim_slots(
        &self,
        slots: &'static std::thread::LocalKey<Slots>,
        count: usize,
    ) -> nzb_storage::Result<Rc<Claim>> {
        let claim = slots.with(|slots| slots.claim(count, self.alive_until.clone()));
        loop {
            if self.cancel.is_cancelled() {
                return Err(nzb_storage::StorageError::Cancelled);
            }
            if slots.with(|slots| slots.granted(&claim, crate::meter::now())) {
                return Ok(claim);
            }
            Delay::from(Duration::from_millis(download::CAPACITY_POLL_MS)).await;
        }
    }

    pub(crate) fn attempt(&self) -> u32 {
        self.job.attempt
    }

    pub fn settings(&self) -> Result<config::Settings> {
        config::decode(self.env, self.snapshot.clone())
    }

    pub fn snapshot_digest(&self) -> Option<String> {
        self.snapshot.as_deref().map(config::digest)
    }

    pub fn take_live(&self) -> Option<LiveControls> {
        self.live.borrow_mut().take()
    }

    pub(crate) fn preflight_live(&self) -> Option<LiveControls> {
        self.live.borrow().clone()
    }

    fn journal(&self) -> Journal<'_> {
        Journal {
            db: self.db,
            job_id: self.id,
        }
    }

    async fn begin_tracked_upload(&self, key: &str) -> Result<String> {
        let journal = self.journal();
        journal.track(key, None).await.map_err(storage_error)?;
        nzb_storage::begin_recorded(&self.store, key, async |upload: &str| {
            journal.track(key, Some(upload)).await
        })
        .await
        .inspect_err(|err| {
            if matches!(err, nzb_storage::StorageError::Cleanup { .. }) {
                nzb_core::observability::note("staging_multipart_abort_failed");
            }
        })
        .map_err(storage_error)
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
            .map(|staged| staged.with_etag(artifact.etag()))
            .map_err(storage_error)
    }

    async fn open_from(
        &self,
        scopes: &StagedScopes,
        artifact: &Artifact,
    ) -> Result<StagedArtifact> {
        match scopes.artifact(&artifact.scope, &artifact.key, artifact.bytes) {
            Some(staged) => staged
                .map(|staged| staged.with_etag(artifact.etag()))
                .map_err(storage_error),
            None => self.open(artifact).await,
        }
    }

    async fn framed_sets(&self, volume: &StagedArtifact) -> Result<Option<VolumeSets>> {
        RecoverySet::framed_sets(&self.store, volume, &self.cancel)
            .await
            .map_err(|err| error(err.to_string()))
    }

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

    async fn index(&self) -> Result<(Rc<NzbDocument>, String)> {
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
        self.phase_with_hold(name, true, action).await
    }

    async fn phase_with_hold<T>(
        &self,
        name: &str,
        can_hold: bool,
        action: impl AsyncFnOnce(&Phase<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        let deadline = crate::meter::deadline();
        let meter = Rc::new(crate::meter::Meter::default());
        let result =
            crate::meter::scope(meter.clone(), self.metered_phase(name, can_hold, action)).await;
        crate::receipts::record_step(&self.env, &self.id, name, &meter, deadline, result.is_err())
            .await;
        result
    }

    async fn wait_for_post_processing(
        &self,
        db: &Db,
        job: &crate::db::Job,
        can_hold: bool,
    ) -> Result<bool> {
        if can_hold && !hold::standing(&self.env, db, &self.id).await?.goes_on {
            crate::meter::refuse();
            return Ok(false);
        }
        if job.phase != "Waiting for post-processing" {
            db.progress(&self.id, "Waiting for post-processing", job.done_bytes)
                .await?;
        }
        Delay::from(crate::runtime::poll_interval(
            &self.env,
            Duration::from_secs(10),
        ))
        .await;
        Ok(true)
    }

    async fn start_phase(
        &self,
        db: &Db,
        name: &str,
        can_hold: bool,
    ) -> Result<Option<ClaimedPhase>> {
        let post_processing = matches!(
            name,
            "Verifying and repairing"
                | "Extracting archives"
                | "Preparing output"
                | "Publishing"
                | "Retaining failed repair files"
        );
        let records_phase = name != "Publishing";
        let claimed = loop {
            let claimed = db
                .claim_phase(
                    &self.id,
                    self.attempt,
                    records_phase.then_some(name),
                    post_processing,
                )
                .await?
                .ok_or_else(|| error("job unavailable"))?;
            let active = &claimed.job;
            // An older version can start the next attempt while this run goes on.
            let replaced = self.attempt.is_some_and(|own| own != active.attempt);
            if replaced || active.state == "cancelling" {
                return Ok(None);
            }
            if active.running == 0 {
                return Err(error("waiting for the job to regain the queue slot"));
            }
            if !post_processing || !claimed.post_processing_paused {
                break claimed;
            }
            if !self.wait_for_post_processing(db, active, can_hold).await? {
                return Ok(None);
            }
        };
        let active = &claimed.job;
        crate::meter::started(active.attempt);
        if post_processing {
            use crate::notifications::{events, Kind};
            if events::from_job(&self.env, db, active, Kind::Processing)
                .await
                .is_err()
            {
                nzb_core::observability::note("post_processing_event_write_failed");
            }
        }
        if name == "Publishing" && !db.begin_publication(&self.env, &self.id).await? {
            return Ok(None);
        }
        Ok(Some(claimed))
    }

    async fn metered_phase<T>(
        &self,
        name: &str,
        can_hold: bool,
        action: impl AsyncFnOnce(&Phase<'_>) -> Result<T>,
    ) -> Result<Option<T>> {
        let db = Db::new(&self.env)?;
        let Some(ClaimedPhase {
            job: active,
            snapshot,
            live,
            ..
        }) = self.start_phase(&db, name, can_hold).await?
        else {
            return Ok(None);
        };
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
            alive_until: Rc::default(),
            counters: download::StepCounters::begin(),
        };
        let (result, cancelled) = match select(pin!(action(&context)), pin!(context.watch())).await
        {
            Either::Left((result, _)) => (result, context.cancel.is_cancelled()),
            Either::Right(((), action)) => (action.await, true),
        };
        context.counters.finish(&db).await;
        if cancelled {
            Ok(None)
        } else {
            result.map(Some)
        }
    }

    async fn ingest(&self) -> Result<Option<Vec<FilePlan>>> {
        self.phase("Reading NZB", async |context| {
            let (index, _) = context.index().await?;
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
            let (index, _) = context.index().await?;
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

    async fn download_step(
        &self,
        request: &StepRequest,
        ready: &direct::Ready,
        (concurrent, download_only, slow): (bool, bool, bool),
    ) -> Result<Option<StepReceipt>> {
        self.phase("Downloading", async |context| {
            let _permit = if request.local_provider {
                let permit = context.claim_slots(&PROOF_LANES, 1).await;
                Some(permit.map_err(storage_error)?)
            } else {
                None
            };
            let budget = u64::from(request.parts) * nzb_storage::PART_SIZE as u64;
            let (nzb, etag) = context.index().await?;
            let settings = context.settings()?;
            let mut used = 0u64;
            let mut damaged = 0u64;
            let mut receipt = StepReceipt::default();
            let mut open = request.open.clone();
            let part_size = nzb_storage::PART_SIZE as u64;
            let mut checkpoints = self
                .stored_checkpoints(context, request.files.iter().map(|&(index, ..)| index))
                .await?;
            for &(index, prior, bytes) in &request.files {
                let remaining = budget.saturating_sub(used);
                if used > 0 && remaining < part_size {
                    break;
                }
                let scope = format!("{}-d{index}", self.id);
                let file_id = context.file_id(index);
                // At most MAX_FILES_PER_STEP rows. Reuse D1's vector as we consume them.
                let stored = match checkpoints.iter().position(|row| row.file_id == file_id) {
                    Some(position) => {
                        let row = checkpoints.swap_remove(position);
                        let file = nzb
                            .files()
                            .get(index)
                            .ok_or_else(|| error("missing indexed file"))?;
                        Some(
                            row.resume(context, open.as_ref(), file, &scope, &etag)
                                .await?,
                        )
                    }
                    None => None,
                };
                if open.is_some()
                    && matches!(&stored, Some(StoredCheckpoint::Legacy(old)) if !old.receipt.done)
                {
                    receipt.restart = true;
                    return Ok(receipt);
                }
                let mut file = match open.take() {
                    Some(file) if file.index == index => file,
                    Some(_) => return Err(error("download step resumed out of order")),
                    None => OpenFile {
                        index,
                        upload: match &stored {
                            Some(StoredCheckpoint::Current(c)) if c.first == 1 => {
                                c.upload.to_string()
                            }
                            Some(StoredCheckpoint::Legacy(c)) if c.receipt.done => c.upload.clone(),
                            _ => String::new(),
                        },
                        cursor: download::Cursor::default(),
                        parts: Vec::new(),
                        crcs: Some(Vec::new()),
                        next: 1,
                    },
                };
                let start = &file.cursor;
                let allowed = if used == 0 {
                    u64::from(request.parts)
                } else {
                    remaining / part_size
                } as u16;
                let end = file.next.saturating_add(allowed).min(10_001);
                let part = self
                    .download_range(
                        context,
                        (&nzb, &settings, &etag),
                        index,
                        file.next..end,
                        (&scope, &mut file.upload),
                        prior,
                        (
                            concurrent,
                            download_only,
                            slow,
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
                file.crcs = file.crcs.take().zip(part.crcs).map(|(mut crcs, more)| {
                    crcs.extend(more);
                    crcs
                });
                file.cursor = part.cursor;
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
                        (&file, part.single_put, part.digest),
                        prior + bytes,
                    )
                    .await?;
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

    async fn stored_checkpoints(
        &self,
        context: &Phase<'_>,
        numbers: impl Iterator<Item = usize>,
    ) -> Result<Vec<CheckpointRow>> {
        let ids = numbers
            .map(|number| context.file_id(number))
            .collect::<Vec<_>>();
        context.db.sql(
            "SELECT job_file_progress.file_id, job_file_progress.download_checkpoint,
                    job_file_progress.rollback_checkpoint, job_file_progress.checkpoint_version,
                    job_file_progress.done_bytes,
                    job_file_progress.bytes, job_file_progress.posted_at
             FROM job_file_progress
             JOIN jobs ON jobs.id = job_file_progress.job_id AND jobs.attempt = job_file_progress.attempt
             WHERE job_id = ?1 AND file_id IN (SELECT value FROM json_each(?2))",
            &[self.id.as_str().into(), serde_json::to_string(&ids)?.into()],
        )?.all().await?.results::<CheckpointRow>()
    }

    async fn open_upload(&self, context: &Phase<'_>, scope: &str) -> Result<String> {
        let key = download_key(scope);
        let tracked = context.db.sql(
            "SELECT upload_id FROM staging_uploads WHERE job_id = ? AND object_key = ? AND upload_id IS NOT NULL",
            &[self.id.as_str().into(), key.as_str().into()],
        )?.first::<String>(Some("upload_id")).await?;
        if let Some(upload) = tracked {
            return Ok(upload);
        }
        context.begin_tracked_upload(&key).await
    }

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

    #[allow(
        clippy::too_many_arguments,
        reason = "the job, part range, upload and checkpoint are independent"
    )]
    async fn download_range(
        &self,
        context: &Phase<'_>,
        (index, settings, index_etag): (&NzbDocument, &config::Settings, &str),
        number: usize,
        parts: std::ops::Range<u16>,
        multipart: (&str, &mut String),
        prior: u64,
        (concurrent, download_only, slow, share, local_provider): (bool, bool, bool, u32, bool),
        stored: Option<StoredCheckpoint>,
    ) -> Result<PartReceipt> {
        let (scope, upload) = multipart;
        let file = index
            .files()
            .get(number)
            .ok_or_else(|| error("missing indexed file"))?;
        let file_id = context.file_id(number);
        let source = (scope, context.attempt(), file_id, index_etag);
        let mut part = parts.start;
        let mut receipt = PartReceipt {
            crcs: Some(Vec::new()),
            ..PartReceipt::default()
        };
        let mut tail = None;
        if let Some(StoredCheckpoint::Legacy(old)) = stored {
            if old.receipt.done {
                if old.first != part || old.upload != *upload {
                    return Err(error("legacy download checkpoint out of order"));
                }
                return Ok(PartReceipt {
                    digest: None,
                    crcs: None,
                    single_put: None,
                    ..old.receipt
                });
            }
        } else if let Some(StoredCheckpoint::Current(stored)) = stored {
            stored.verify(source, upload)?;
            let next = stored.first + 1 + stored.receipt.next_etags.len() as u16;
            if stored.first == parts.start {
                part = next;
                receipt = stored.receipt.into_owned();
                if part >= parts.end || receipt.done {
                    return Ok(receipt);
                }
            } else if next == parts.start && !stored.receipt.done {
                let previous = stored.receipt.into_owned();
                receipt.cursor = previous.cursor;
                receipt.digest = previous.digest;
            } else {
                return Err(error("download checkpoint out of order"));
            }
            if let Some(expected) = stored.tail {
                let object = context
                    .store
                    .0
                    .get(tail_key(scope, part - 1))
                    .execute()
                    .await?
                    .filter(|object| object.size() <= download::ARTICLE_BYTES as u64)
                    .ok_or_else(|| error("missing article tail"))?;
                let bytes = object
                    .body()
                    .ok_or_else(|| error("missing article tail"))?
                    .bytes()
                    .await?;
                if Sha256::digest(&bytes).as_slice() != expected {
                    return Err(error("invalid article tail"));
                }
                tail = Some(bytes);
            }
        } else if part != 1 {
            return Err(error("missing download checkpoint"));
        }
        let mut download = download::FileStream::new(
            &self.env,
            context,
            file,
            settings,
            (receipt.cursor.clone(), prior, receipt.digest.clone()),
            (concurrent, share, local_provider),
        )?;
        download.restore_tail(tail)?;
        let name: String = subject_filename(&file.subject)
            .unwrap_or(&file.subject)
            .chars()
            .take(240)
            .collect();
        let key = download_key(scope);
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
        let tracked = receipt.crcs.is_some();
        // The first part opens the upload before its last byte is read, so later parts find the ID here.
        let upload = &RefCell::new(upload);
        let save = async |fetched: FetchedPart, uploaded, receipt: &mut PartReceipt| {
            let FetchedPart {
                number: part,
                done,
                damaged,
                last,
                crc,
                cursor,
                digest,
                tail,
            } = fetched;
            let etag = match uploaded {
                Some(UploadedPart::Object(object)) => {
                    receipt.single_put = Some(object);
                    None
                }
                Some(UploadedPart::Part(etag)) => Some(etag),
                None if upload.borrow().is_empty() && part == 1 && done => {
                    if context.cancel.is_cancelled() {
                        return Err(storage_error(nzb_storage::StorageError::Cancelled));
                    }
                    let empty = context.store.put(&key, Vec::new()).await;
                    receipt.single_put = Some(StagedGeneration::put(empty.map_err(storage_error)?));
                    None
                }
                None => None,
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
            let tail = if let Some(bytes) = tail {
                let digest = Sha256::digest(&bytes).into();
                context
                    .store
                    .put(&tail_key(scope, part), bytes)
                    .await
                    .map_err(storage_error)?;
                Some(digest)
            } else {
                None
            };
            let mut checkpoint = DownloadCheckpoint {
                upload: upload.borrow().clone().into(),
                first: parts.start,
                receipt: std::borrow::Cow::Borrowed(&*receipt),
                tail,
                checksum: [0; 32],
            };
            checkpoint.checksum = checkpoint.checksum(source)?;
            let journal = serde_json::to_string(&checkpoint)?;
            let total = last.then_some(prior + receipt.cursor.received);
            let (_writing, counters) = context.counters.checkpoint().await;
            let saved = context
                .db
                .file_progress(&self.id, &progress, total, &journal, &counters)
                .await;
            if saved.is_err()
                && !matches!(
                    context.db.has_checkpoint(&self.id, file_id, &journal).await,
                    Ok(true)
                )
            {
                context.counters.restore(counters);
            }
            saved
        };
        let mut previous = None;
        loop {
            let (feed, arriving) = download::PartFeed::new(slow, download_only);
            let start = download.cursor.offset;
            let mut uploading = Box::pin(maybe_done(self.upload_arriving(
                context,
                (scope, upload),
                part,
                start,
                arriving,
            )));
            // R2 confirms a part some time after its last byte. The next articles are read meanwhile.
            let fetched = {
                let pending = previous.take();
                let mut finish = pin!(maybe_done(async {
                    match pending {
                        Some((fetched, uploading)) => {
                            save(fetched, ended(uploading).await?, &mut receipt).await
                        }
                        None => Ok(()),
                    }
                }));
                let mut finish_consumed = false;
                let fetched = meanwhile(
                    async {
                        let fetch = download.part(more_parts(part), tracked, feed);
                        match select(pin!(fetch), finish.as_mut()).await {
                            Either::Left((fetched, _)) => {
                                finish.as_mut().await;
                                finish_consumed = true;
                                finish
                                    .as_mut()
                                    .take_output()
                                    .expect("previous save output")?;
                                fetched
                            }
                            Either::Right(((), fetch)) => {
                                finish_consumed = true;
                                finish
                                    .as_mut()
                                    .take_output()
                                    .expect("previous save output")?;
                                fetch.await
                            }
                        }
                    },
                    uploading.as_mut(),
                )
                .await;
                if fetched.as_ref().is_none_or(Result::is_err) && !finish_consumed {
                    finish.as_mut().await;
                }
                fetched
            };
            let (eof, crc) = match fetched {
                Some(Ok(fetched)) => fetched,
                // An upload that is still open has to end first. It could replace the part that a retry sends.
                Some(Err(err)) => match ended(uploading).await {
                    Err(cause) if download::upload_stopped(&err) => return Err(cause),
                    _ => return Err(err),
                },
                None => match ended(uploading).await {
                    Err(cause) => return Err(cause),
                    Ok(_) => unreachable!("meanwhile stops early only when uploading fails"),
                },
            };
            if slow {
                // The next part would double what is in memory.
                uploading.as_mut().await;
            }
            let (cursor, digest) = download.checkpoint();
            let damaged = download_only && cursor.partial;
            let done = eof || damaged;
            let last =
                done || part + 1 >= parts.end || crate::meter::d1_queries() >= STEP_D1_BUDGET;
            let fetched = FetchedPart {
                number: part,
                done,
                damaged,
                last,
                crc: crc.receipt(!cursor.partial),
                cursor,
                digest,
                tail: download.tail().filter(|_| !done).map(<[u8]>::to_vec),
            };
            if last {
                save(fetched, ended(uploading).await?, &mut receipt).await?;
                return Ok(receipt);
            }
            previous = Some((fetched, uploading));
            part += 1;
        }
    }

    /// Uploads a part while its articles arrive. Returns nothing when the part has no bytes, or when the file turned out
    /// to be damaged and is thrown away.
    async fn upload_arriving(
        &self,
        context: &Phase<'_>,
        (scope, upload): (&str, &RefCell<&mut String>),
        part: u16,
        start: u64,
        arriving: download::ArrivingPart,
    ) -> Result<Option<UploadedPart>> {
        const PART_SIZE: u64 = nzb_storage::PART_SIZE as u64;
        let key = download_key(scope);
        let mut id = upload.borrow().clone();
        if id.is_empty() && part == 1 {
            self.stage_object(context, &key).await?;
        }
        let Ok(size) = arriving.size.await else {
            return Ok(None);
        };
        if context.cancel.is_cancelled() {
            return Err(storage_error(nzb_storage::StorageError::Cancelled));
        }
        let single = id.is_empty() && part == 1 && size <= PART_SIZE;
        if !single && id.is_empty() {
            id = self.open_upload(context, scope).await?;
            upload.borrow_mut().clone_from(&id);
        }
        let length = size.saturating_sub(start).min(PART_SIZE);
        let body = nzb_storage::workers::part_body(arriving.chunks, length as usize).await;
        let uploaded = if single {
            let object = context.store.put_body(&key, body).await;
            object.map(|object| UploadedPart::Object(StagedGeneration::put(object)))
        } else {
            let etag = context.store.upload_part_body(&key, &id, part, body);
            etag.await.map(UploadedPart::Part)
        };
        match uploaded {
            Err(_) if arriving.thrown_away.get() => Ok(None),
            Err(err) => Err(storage_error(err)),
            Ok(uploaded) => {
                crate::meter::processed(length);
                Ok(Some(uploaded))
            }
        }
    }

    async fn commit_download(
        &self,
        context: &Phase<'_>,
        index: &NzbDocument,
        number: usize,
        scope: String,
        (file, single_put, digest): (
            &OpenFile,
            Option<StagedGeneration>,
            Option<checks::DigestCheckpoint>,
        ),
        progress: u64,
    ) -> Result<Artifact> {
        let cursor = &file.cursor;
        let key = download_key(&scope);
        let journal = context.journal();
        let single = file.upload.is_empty();
        let mut landed = None;
        let mut checked = cursor.meta.as_ref().is_some_and(|meta| meta.checked);
        let mut found = None;
        // Only a write response can bind CRCs to an object. A HEAD after an already
        // completed multipart upload can confirm its size but cannot supply that binding.
        let mut generation = single_put;
        if single {
            landed = generation
                .as_ref()
                .and_then(|put| put.landed(cursor.offset));
            if landed.is_none() {
                match context.store.0.head(&key).await? {
                    Some(object) if object.size() == cursor.offset => {
                        landed = Some(object.uploaded().as_millis());
                        found = Some(object.etag());
                    }
                    Some(_) => return Err(error("staged file size does not match its checkpoint")),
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
                        found = Some(object.etag());
                    }
                    _ => return Err(error("staged file size does not match its checkpoint")),
                }
            }
        }
        if let Some(etag) = &found {
            if file.crcs.is_none() || cursor.partial {
                // Legacy and incomplete downloads have no complete set of part CRCs.
                checked = false;
            } else {
                file.check_completed_parts(context, &key, etag).await?;
            }
        }
        let fresh = generation.is_some() && (!single || found.is_none());
        let landed = landed.unwrap_or_else(crate::meter::now);
        if !single {
            journal.track(&key, None).await.map_err(storage_error)?;
        }
        let complete = cursor.meta.is_some() && !cursor.partial;
        let name = output_name(
            cursor
                .meta
                .as_ref()
                .map_or(&ArticleName::Empty, |meta| &meta.name),
            index.files().get(number).map(|file| file.subject.as_str()),
        )
        .to_owned();
        context
            .db
            .file_committed(&self.id, context.file_id(number), &name, complete, progress)
            .await?;
        let written = generation.as_ref().map(|object| object.etag.clone());
        let mut artifact = Artifact {
            scope,
            key: "file".into(),
            name,
            bytes: cursor.offset,
            complete,
            verbatim: false,
            loss: cursor.loss(),
            // The digest describes the bytes that were sent. An object found by HEAD may hold
            // others, so PAR2 has to read it.
            digest: digest
                .filter(|_| complete && (written.is_some() || found.is_none()))
                .map(checks::DigestCheckpoint::finish),
            etag: written.or(found),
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
            unproven: false,
            checked,
        };
        if complete
            && cursor
                .meta
                .as_ref()
                .is_some_and(|meta| meta.crc32.is_some())
        {
            return Err(error("download has conflicting whole-file checksums"));
        }
        artifact.check_whole_crc(context, fresh).await?;
        Ok(artifact)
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
                    context.store.read_staged(staged.key(), staged.etag(), 0, artifact.bytes.min(64) as usize)
                        .await.map_err(storage_error)?
                };
                if let Some(key) = parity_key(&artifact.name, nzb_par2::probe_set_id(&prefix)) {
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

            if !remaining.is_empty() {
                let (index, _) = context.index().await?;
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
        mut downloads: Vec<Artifact>,
        deferred: bool,
        keep_parity: bool,
        mut reuse: &[CheckedFile],
    ) -> Result<Option<Verified>> {
        self.phase("Verifying and repairing", async |context| {
            use nzb_storage::RangeStore;
            let settings = context.settings()?;
            let policy = &settings.output;
            let mut files = BTreeMap::new();
            let mut volumes = Vec::new();
            let mut unknown = 0usize;
            let mut lost = BTreeMap::new();
            let mut notes = Vec::new();
            // The scopes of the PAR2 posts that no set accounts for. Those whose bytes are not proven
            // are left out.
            let mut unaccounted = BTreeMap::new();
            let mut packets = BTreeMap::new();
            let mut judged = BTreeSet::new();
            let mut retained = Vec::new();
            let mut checked = Vec::new();
            downloads = drop_copies(downloads);
            crate::meter::processed(downloads.iter().map(|artifact| artifact.bytes).sum());
            let scopes = StagedScopes::load(
                &context.journal(),
                downloads
                    .iter()
                    .filter(|artifact| artifact.bytes != 0)
                    .map(|artifact| (artifact.scope.as_str(), artifact.key.as_str())),
            )
            .await
            .map_err(storage_error)?;
            // An earlier version saved no ETag for an object that it found with a HEAD request.
            // Its digest and check results may describe other bytes, so read this object again.
            for artifact in &mut downloads {
                if artifact.bytes != 0 && artifact.etag().is_none() {
                    let staged = context.open_from(&scopes, artifact).await?;
                    let object = context.store.0.head(staged.key()).await?;
                    artifact.etag = object.map(|object| object.etag());
                    artifact.digest = None;
                    reuse = &[];
                }
            }
            let probes: Vec<_> = futures_util::stream::iter(&downloads)
                .map(async |artifact| {
                    if artifact.bytes == 0 {
                        return Ok(None);
                    }
                    let staged = context.open_from(&scopes, artifact).await?;
                    let head = context
                        .store
                        .read_staged(
                            staged.key(),
                            staged.etag(),
                            0,
                            artifact.bytes.min(16_384) as usize,
                        )
                        .await
                        .map_err(storage_error)?;
                    let first_16k: [u8; 16] = <md5::Md5 as md5::Digest>::digest(&head).into();
                    let prefix = head[..head.len().min(64)].to_vec();
                    Ok::<_, worker::Error>(Some((staged, prefix, first_16k)))
                })
                .buffered(PROBES_IN_FLIGHT)
                .try_collect()
                .await?;
            let origins: Downloads = downloads
                .iter()
                .zip(&probes)
                .map(|(artifact, probe)| {
                    let origin = Download {
                        name: artifact.name.clone(),
                        first_16k: probe.as_ref().map(|(_, _, digest)| *digest),
                    };
                    ((artifact.scope.clone(), artifact.key.clone()), origin)
                })
                .collect();
            let downloaded: BTreeSet<String> = probes
                .iter()
                .flatten()
                .map(|(staged, _, _)| staged.key().to_owned())
                .collect();
            let late = volumes::late_volumes(&mut downloads.iter().map(|file| file.name.as_str()));
            let sets: BTreeSet<_> = probes
                .iter()
                .flatten()
                .filter_map(|(_, prefix, _)| nzb_par2::probe_set_id(prefix))
                .collect();
            for (mut artifact, probe) in downloads.into_iter().zip(probes) {
                if let Some((staged, prefix, _)) = probe {
                    let mut set = nzb_par2::probe_set_id(&prefix);
                    if let (None, Some(id)) = (set, nzb_par2::probe_damaged_set(&prefix)) {
                        if sets.contains(&id)
                            || context.only_packets(&artifact, &staged, id).await?
                        {
                            set = Some(id);
                        }
                    }
                    if let Some(key) = parity_key(&artifact.name, set) {
                        if let Some(id) = set {
                            packets.insert(staged.key().to_owned(), id);
                        }
                        let sets = context.framed_sets(&staged).await?;
                        volumes.push((staged, artifact, Placed::new(key, sets)));
                        continue;
                    }
                    let lower = artifact.name.to_ascii_lowercase();
                    if parity_name(&lower).is_none()
                        && volumes::volume_among(&lower, &late).is_none()
                    {
                        if let Some(extension) = signature_extension(&prefix) {
                            artifact.name = format!(
                                "\0{}.{extension}",
                                artifact.scope.rsplit('-').next().unwrap_or("file")
                            );
                        }
                    }
                }
                // PAR2 rejects NUL in file descriptions. Until all sets are
                // processed only a content match may claim a generated name.
                if artifact.name.is_empty() {
                    let position = artifact.scope.rsplit('-').next().unwrap_or("file");
                    artifact.name = format!("\0{position}");
                }
                // Also when one of them is incomplete: what it lost can be the only difference.
                if files.insert(artifact.name.clone(), artifact).is_some() {
                    return Err(error("output filenames collide"));
                }
            }
            // An empty staging object cannot identify a file. Only an exact, unique NZB
            // name and byte count can nominate a wholly missing member for reconstruction.
            if files.values().any(|f| !f.complete && f.bytes == 0) {
                let (index, _) = context.index().await?;
                let mut posted = BTreeMap::new();
                for entry in index.files() {
                    if let Some(name) = subject_filename(&entry.subject) {
                        posted.entry(name.to_ascii_lowercase())
                            .and_modify(|candidate| *candidate = None)
                            .or_insert(Some((name, entry.total_bytes())));
                    }
                }
                let missing = |file: &&Artifact| {
                    !file.complete && file.bytes == 0 && file.loss().checksums.is_empty()
                };
                for file in files.values().filter(missing).cloned().collect::<Vec<_>>() {
                    if context.is_parity(&file, None).await? {
                        unaccounted.insert(file.scope, true);
                        continue;
                    }
                    let lower = file.name.to_ascii_lowercase();
                    if let Some(&Some((exact, size))) = posted.get(&lower) {
                        if exact == file.name && size != 0 {
                            files.remove(&file.name);
                            lost.insert(lower, (file.name, size, 0usize));
                        }
                    }
                }
            }
            let (groups, proven) = parity_sets::place(context, &mut volumes).await?;
            let scope = format!("{}-repair", self.id);
            let journal = context.journal();
            let mut job = context.fresh(&journal, &scope).await?;
            let mut group = 0;
            let mut claimed = FileNames::default();
            let mut covered = BTreeSet::new();
            let mut sizes = BTreeSet::new();
            let mut held = BTreeSet::new();
            let mut strays = BTreeSet::new();
            let mut lenders = Vec::new();
            let mut replaced = Vec::new();
            let mut described = Vec::new();
            let mut agreed = BTreeSet::new();
            let mut identify_budget = stand_in::IDENTIFY_BYTES;
            let mut accounted = BTreeSet::new();
            // The files of the sets that are not used.
            let mut skipped = Vec::new();
            let mut arrivals = Arrivals::default();
            // Sets that were not needed, because every file is there as they describe it.
            let mut settled = BTreeSet::new();
            for wanted in &groups {
                let members: Vec<_> = volumes
                    .iter()
                    .filter(|part| part.2.serves(wanted))
                    .collect();
                if members
                    .iter()
                    .all(|(staged, ..)| accounted.contains(staged.key()))
                {
                    continue;
                }
                let staged: Vec<_> = members.iter().map(|(staged, ..)| staged).collect();
                let read = match *wanted {
                    Group::Set(id) | Group::Further(id) => {
                        RecoverySet::read_set(&context.store, id, &staged, &context.cancel).await
                    }
                    Group::Name(_) => {
                        RecoverySet::read(&context.store, &staged, &context.cancel).await
                    }
                };
                let set = match read {
                    Ok(set) => set,
                    Err(nzb_par2::Error::MissingIndex(_)) => {
                        let &(Group::Set(id) | Group::Further(id)) = wanted else {
                            continue;
                        };
                        if !proven.contains(&id) {
                            continue;
                        }
                        match RecoverySet::described(&context.store, id, &staged, &context.cancel)
                            .await
                        {
                            Ok(files) => {
                                skipped.extend(files.iter().map(|file| Skipped::new(file, None)));
                                continue;
                            }
                            Err(
                                err @ (nzb_par2::Error::Invalid(_) | nzb_par2::Error::Limit(_)),
                            ) => {
                                return failed::unrepairable(err, policy.retain_failed_output)
                                    .map(|repair_failure| Verified::Unrepairable {
                                        repair_failure,
                                    });
                            }
                            Err(err) => return Err(error(err.to_string())),
                        }
                    }
                    Err(nzb_par2::Error::Invalid(_) | nzb_par2::Error::Limit(_))
                        if matches!(wanted, Group::Further(_)) =>
                    {
                        let Group::Further(id) = *wanted else {
                            unreachable!();
                        };
                        match RecoverySet::described(&context.store, id, &staged, &context.cancel)
                            .await
                        {
                            Ok(files) => {
                                skipped.extend(files.iter().map(|file| Skipped::new(file, None)));
                                continue;
                            }
                            Err(
                                err @ (nzb_par2::Error::Invalid(_) | nzb_par2::Error::Limit(_)),
                            ) => {
                                return failed::unrepairable(err, policy.retain_failed_output)
                                    .map(|repair_failure| Verified::Unrepairable {
                                        repair_failure,
                                    });
                            }
                            Err(err) => return Err(error(err.to_string())),
                        }
                    }
                    Err(err @ nzb_par2::Error::Invalid("conflicting file descriptions")) => {
                        return failed::unrepairable(err, policy.retain_failed_output)
                            .map(|repair_failure| Verified::Unrepairable { repair_failure });
                    }
                    Err(err) => return Err(error(err.to_string())),
                };
                if let Group::Further(id) = wanted {
                    // A file with the name of a described file arrived, also if this set describes
                    // another version of it. Under another name, only the content shows it.
                    let mut arrived = true;
                    let mut whole = true;
                    let mut same_content = Vec::new();
                    for file in set.files() {
                        let checksum = file.checksum(set.block_size());
                        let downloads = files.values().chain(&replaced);
                        let found = arrivals
                            .find(context, &origins, (file, checksum.as_ref()), downloads)
                            .await?;
                        let same = arrivals.is_verified(file) || !found.is_empty();
                        same_content.push(found);
                        whole &= same;
                        arrived &= same
                            || std::str::from_utf8(&file.name)
                                .is_ok_and(|name| covered.contains(name))
                            || is_named(&files, file, |artifact| artifact.complete);
                    }
                    if arrived {
                        if whole {
                            settled.insert(*id);
                            if members.iter().any(|part| part.2.leads_to(id)) {
                                for (file, found) in set.files().iter().zip(same_content) {
                                    name_proven(
                                        file,
                                        &found,
                                        &mut covered,
                                        &mut files,
                                        &mut replaced,
                                        &mut unknown,
                                    );
                                }
                            }
                        }
                        let block_size = Some(set.block_size());
                        skipped.extend(
                            set.files()
                                .iter()
                                .map(|file| Skipped::new(file, block_size)),
                        );
                        continue;
                    }
                }
                arrivals.verify(set.files());
                if !claimed.claim(set.files()) {
                    return failed::unrepairable(
                        "PAR2 names two different files the same",
                        policy.retain_failed_output,
                    )
                    .map(|repair_failure| Verified::Unrepairable { repair_failure });
                }
                if !lost.is_empty() {
                    for member in set.files() {
                        let Ok(name) = std::str::from_utf8(&member.name) else {
                            continue;
                        };
                        if let Some((posted, size, count)) = lost.get_mut(&name.to_ascii_lowercase())
                        {
                            *count += 1;
                            if posted != name || *size != member.length {
                                return failed::unrepairable(
                                    "download has missing or damaged files without usable recovery data",
                                    policy.retain_failed_output,
                                )
                                .map(|repair_failure| Verified::Unrepairable { repair_failure });
                            }
                        }
                    }
                }
                sizes.extend(
                    set.files()
                        .iter()
                        .map(|file| file.length)
                        .filter(|&size| size != 0),
                );
                let mut unproven = Vec::new();
                for (volume, (staged, artifact, _)) in members.iter().enumerate() {
                    match set.holds(volume) {
                        Some(true) => held.insert(staged.key().to_owned()),
                        Some(false) => false,
                        // Another try can read it. Without it, nothing shows what the volume is.
                        None => return Err(error("a PAR2 volume could not be read")),
                    };
                    // Another set says nothing about a volume that starts with a packet of its own set.
                    let own = packets.get(staged.key()).is_none_or(|id| *id == set.id());
                    if own || held.contains(staged.key()) {
                        judged.insert(staged.key().to_owned());
                    }
                    let download::Loss {
                        gaps, checksums, ..
                    } = artifact.loss();
                    if !set.may_hold(volume, &gaps) || accounted.contains(staged.key()) {
                        continue;
                    }
                    if gaps.is_empty() {
                        accounted.insert(staged.key().to_owned());
                    } else if checksums.len() <= 1 {
                        unproven.push(Damaged {
                            volume,
                            gaps,
                            exponent: recovery_volume(&artifact.name).map(|slices| slices.start),
                            crc32: checksums.first().copied(),
                        });
                    }
                }
                let taken = match_parity_names(
                    context,
                    &scopes,
                    &origins,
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
                let absent = stand_in::lend(
                    context,
                    &scopes,
                    &set,
                    &covered,
                    &mut identify_budget,
                    &mut files,
                )
                .await?;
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
                            let Some(artifact) = files.get_mut(name) else {
                                continue;
                            };
                            if std::mem::replace(&mut artifact.complete, true) {
                                continue;
                            }
                            // What is lost of it is zeros in the file. That does not prove that
                            // the download is the file.
                            let same = artifact.clone();
                            artifact.check_whole_crc(context, false).await?;
                            agreed.insert(stand_in::pair(&same, name));
                            if files
                                .iter()
                                .all(|(key, file)| key == name || !file.is(&same))
                            {
                                replaced.push(Artifact {
                                    complete: false,
                                    ..taken.get(name).unwrap_or(&same).clone()
                                });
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
                if !missing.is_empty() || !unproven.is_empty() {
                    if deferred {
                        return Ok(Verified::NeedRecovery {
                            blocks: verified.missing_blocks(),
                            checked,
                        });
                    }
                    let plan = match verified.repair_plan() {
                        Ok(plan) => plan,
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
                        let old = files.insert(
                            name.clone(),
                            Artifact::staged(&scope, key, name.clone(), &result),
                        );
                        let Some(old) = old else {
                            continue;
                        };
                        // Its name does not prove that a download is the file that takes its place,
                        // so it comes back. It goes later, if it is proven to be that file.
                        if !(old.complete && old.checked)
                            && old.bytes != 0
                            && stand_in::agrees(
                                context,
                                (&context.open_from(&scopes, &old).await?, &old.loss()),
                                &result,
                                (set.block_size(), &verified.files()[position].blocks),
                            )
                            .await?
                        {
                            agreed.insert(stand_in::pair(&old, &name));
                        }
                        if !files.values().any(|file| file.is(&old)) {
                            replaced.push(taken.get(&name).unwrap_or(&old).clone());
                        }
                    }
                    let proven = plan
                        .accounts_for(&executor, &context.store, &unproven, &context.cancel)
                        .await
                        .map_err(|err| error(err.to_string()))?;
                    for (volume, _) in unproven.iter().zip(proven).filter(|(_, proven)| *proven) {
                        let (staged, artifact, _) = members[volume.volume];
                        if volume.crc32.is_some() {
                            accounted.insert(staged.key().to_owned());
                        } else {
                            unaccounted.insert(artifact.scope.clone(), true);
                        }
                    }
                }
                if files.keys().any(|name| ListKind::of(name).is_some())
                    || files
                        .values()
                        .chain(&replaced)
                        .any(|download| !download.complete || !download.checked)
                {
                    described.extend(set.files().iter().filter_map(|file| {
                        Some(stand_in::Described {
                            name: std::str::from_utf8(&file.name).ok()?.to_owned(),
                            first_16k: file.first_16k_md5,
                            md5: file.md5,
                            checksum: file.checksum(set.block_size()),
                        })
                    }));
                }
                lenders.extend(absent.into_iter().filter_map(|(position, lender)| {
                    Some((lender?, verified.files()[position].complete))
                }));
                group += 1;
            }
            // A set that was not needed accounts for a volume that holds nothing else.
            for (staged, artifact, placed) in &volumes {
                if artifact.loss().gaps.is_empty() && placed.only_of(&settled) {
                    accounted.insert(staged.key().to_owned());
                }
            }
            let mut unread = !unaccounted.is_empty();
            for (staged, artifact, _) in volumes {
                if !accounted.contains(staged.key()) {
                    let holds = held.contains(staged.key());
                    let first = packets.get(staged.key()).map(|&set| (&staged, set));
                    if context.is_parity(&artifact, first).await? {
                        // Its name alone can be wrong. A damaged post is left out only if a packet
                        // shows that it is PAR2, or if nothing that arrived shows what it is.
                        let known = holds || packets.contains_key(staged.key());
                        let loss = artifact.loss();
                        let headless = loss.gaps.first().is_some_and(|gap| gap.0 == 0);
                        let left_out = if artifact.complete {
                            known && !artifact.checked
                        } else if judged.contains(staged.key()) {
                            headless && !holds && loss.checksums.is_empty()
                        } else {
                            headless || known
                        };
                        *unaccounted.entry(artifact.scope.clone()).or_default() |= left_out;
                    }
                    unread |= !holds;
                    sizes.insert(artifact.bytes);
                    strays.insert(artifact.scope.clone());
                    replaced.push(artifact);
                } else if keep_parity
                    && artifact.complete
                    && !artifact.contradicted()
                    && safe_name(&artifact.name)
                {
                    retained.push(artifact);
                }
            }
            // What was replaced comes back. It waits for the last set, because a set that finds two
            // candidates for one file takes none.
            for old in replaced {
                unknown +=
                    usize::from(!old.complete && old.name == format!("unknown-{}", old.scope));
                let name = stand_in::keep(&mut files, old);
                lenders.push((name, false));
            }
            // Neither the name of a file nor its packet headers prove what is in it, so the files that
            // are named like volumes are downloaded and checked too, also if nothing needs repair.
            if deferred {
                return Ok(Verified::NeedRecovery { blocks: 0, checked });
            }
            for (name, size, count) in lost.into_values() {
                if count != 1
                    || !files
                        .get(&name)
                        .is_some_and(|f| f.scope == scope && f.complete && f.bytes == size)
                {
                    return failed::unrepairable(
                        "download has missing or damaged files without usable recovery data",
                        policy.retain_failed_output,
                    )
                    .map(|repair_failure| Verified::Unrepairable { repair_failure });
                }
                notes.push(format!(
                    "{name} was rebuilt from PAR2. No part of the original arrived."
                ));
            }
            // A checksum list can name a post that is left out, so this comes before the lists.
            files.retain(|_, file| {
                let Some(&left_out) = unaccounted.get(&file.scope) else {
                    return true;
                };
                let posts = origins.values();
                let left_out = left_out
                    && !covered.contains(&file.name)
                    && posts.filter(|post| post.name.eq_ignore_ascii_case(&file.name)).count() == 1;
                if left_out || file.complete {
                    notes.push(format!("{} could not be checked.", file.name));
                }
                !left_out
            });
            // Resolve temporary signature-derived names before checksum lists run, reserving
            // every present, posted-alias, and PAR2-skipped name so fallback names cannot collide.
            let mut reserved: BTreeSet<_> = files
                .values()
                .chain(&retained)
                .map(|file| file.name.to_ascii_lowercase())
                .chain(
                    origins
                        .values()
                        .map(|origin| origin.name.to_ascii_lowercase()),
                )
                .chain(
                    skipped
                        .iter()
                        .filter_map(|item| item.name().map(str::to_ascii_lowercase)),
                )
                .collect();
            let mut renamed = BTreeMap::new();
            let mut resolved = BTreeMap::new();
            for (key, mut file) in files {
                if let Some(preferred) = file.name.strip_prefix('\0') {
                    let name = fallback_name(&file.scope, preferred, &mut reserved);
                    file.name = name.clone();
                    if key.starts_with('\0') {
                        renamed.insert(key, name.clone());
                        resolved.insert(name, file);
                        continue;
                    }
                }
                resolved.insert(key, file);
            }
            files = resolved;
            for file in &mut retained {
                if let Some(preferred) = file.name.strip_prefix('\0') {
                    file.name = fallback_name(&file.scope, preferred, &mut reserved);
                }
            }
            for (name, _) in &mut lenders {
                if let Some(new) = renamed.get(name) {
                    *name = new.clone();
                }
            }
            // A list can prove a download that PAR2 takes for a damaged copy of another file.
            let mut lists = checks::Lists::new()
                .read(context, &files, &retained, &[], &origins, &described)
                .await?;
            // The files that the lists were compared with, if copies can follow.
            let compared = (!skipped.is_empty()).then(|| files.clone());
            let mut lent = Vec::new();
            for (name, identical) in lenders {
                if !identical {
                    lent.push(name);
                } else if !covered.contains(&name)
                    && files.get(&name).is_some_and(|file| file.complete)
                {
                    files.remove(&name);
                }
            }
            let mut dropped = stand_in::retire(
                context,
                &described,
                stand_in::Evidence {
                    scopes: &scopes,
                    repair: &scope,
                    downloads: &origins,
                    covered: &covered,
                    listed: &lists.proven,
                    agreed: &agreed,
                    sizes: &sizes,
                },
                &mut files,
                &mut unknown,
            )
            .await?;
            // A set that is not used can still name a file that never arrived.
            let copies = arrivals
                .account(context, &origins, &skipped, &mut covered, &mut files)
                .await?;
            let all_there = copies.is_some();
            // The lists also say what a copy must be, and a copy can be a list.
            let copies = copies.unwrap_or_default();
            if let Some(compared) = compared.filter(|_| !copies.is_empty()) {
                lists = lists
                    .read(context, &compared, &retained, &copies, &origins, &described)
                    .await?;
                dropped.retain(|(name, _)| copies.iter().all(|copy| copy.name != *name));
            }
            let mut listed = std::mem::take(&mut lists.proven);
            // A set that is not used proves a file by its whole checksum, like a list.
            let whole = files.iter().filter(|(_, file)| arrivals.is_proven(file));
            listed.extend(whole.map(|(name, _)| name.clone()));
            let proven = |name: &str| covered.contains(name) || listed.contains(name);
            // The checksums of its articles show that a file is what was posted. Without them, a file
            // that no set covers can be damaged. A file with the size of a described file can be a
            // damaged copy of it. A volume that no set accounts for may describe any file, because two
            // sets can share a base name.
            let doubtful = |name: &str, file: &Artifact| {
                !file.checked
                    && !proven(name)
                    && (unread && !strays.contains(&file.scope) || sizes.contains(&file.bytes))
            };
            // What lent its blocks is not unpacked, so no archive checksum vouches for it. An archive
            // can have damage that unpacking does not find.
            let failed = unknown != 0
                || files.is_empty()
                || !all_there
                || files.len() > MAX_FILES
                || files.iter().any(|(name, file)| {
                    !file.complete
                        || file.contradicted()
                        || doubtful(name, file)
                            && (lent.contains(name) || !checks_itself(policy, name))
                });
            if failed {
                return failed::unrepairable(
                    "download has missing or damaged files without usable recovery data",
                    policy.retain_failed_output,
                )
                .map(|repair_failure| Verified::Unrepairable { repair_failure });
            }
            lists.settle(context, &files, &dropped, &described).await?;
            if !notes.is_empty() {
                context
                    .db
                    .recovery_note(context.id, context.job.attempt, &notes.join(" "))
                    .await?;
            }
            for (name, file) in &mut files {
                file.unproven = doubtful(name, file);
            }
            // What lent its blocks is published as it came, but not unpacked: an archive with damage
            // would fail.
            retained.extend(stand_in::copies(&lent, proven, &origins, &mut files));
            // Without PAR2, only unpacking checks the archives, also those that a list proves.
            let (verified, unchecked): (Vec<_>, Vec<_>) = files
                .into_values()
                .partition(|artifact| group != 0 && covered.contains(&artifact.name));
            if unchecked.is_empty() && !retained.iter().any(|artifact| artifact.verbatim) {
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
                let (index, _) = context.index().await?;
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
                                use crate::output::PasswordAction;
                                let unproven = match &archive {
                                    Unpack::Ready(archive) | Unpack::Verify(archive) => {
                                        archive.volumes.iter().any(|volume| volume.unproven)
                                    }
                                    Unpack::Rar(..) => false,
                                };
                                if matches!(archive, Unpack::Verify(_)) && !unproven {
                                    return Ok(true);
                                }
                                let go_on = match settings.output.password_action {
                                    PasswordAction::Pause => true,
                                    PasswordAction::KeepArchive => !unproven,
                                    PasswordAction::Fail => false,
                                };
                                if output_planning && !direct && go_on {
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
                    .map(|(name, artifact)| {
                        Artifact::staged(scope, format!("unpacked/{name}"), name, &artifact)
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
                .folder
                .clone()
                .unwrap_or_else(|| format!("{directory}/{}-{}", job.name, job.folder_suffix()));
            let root = context.record_output(&settings.destination, &root).await?;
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
                job: &job,
            };
            let staging = StagedScopes::load(
                &journal,
                artifacts
                    .iter()
                    .map(|artifact| (artifact.scope.as_str(), artifact.key.as_str())),
            )
            .await
            .map_err(storage_error)?;
            for artifact in artifacts {
                crate::meter::inputs_landed(artifact.landed_ms.or(landed));
                let staged = context.open_from(&staging, &artifact).await?;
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
        engine: crate::runtime::EngineStep,
        instance: String,
    ) -> std::result::Result<JsValue, JsValue> {
        use nzb_core::observability::{self, split_failure, Observation};
        let context = Observation::job("control", &id, "download pipeline");
        context.start();
        let attempt = crate::coordinator::instance_attempt(&instance, &id)
            .ok_or_else(|| error("invalid pipeline instance"))?;
        let pipeline = Pipeline {
            env: env.clone(),
            id: id.clone(),
            attempt: Some(attempt),
        };
        let workflow = WorkflowStep::new(engine, hold::Gate::new(&env, &id));
        let outcome = observability::scope(Some(context.clone()), async {
            let result = run(pipeline.clone(), &workflow).await;
            // An older queue can already have ended this attempt. Cleanup and restart
            // must still finish because a terminal job will never receive a resume event.
            let workflow = workflow.into_cleanup();
            let outcome = async {
                let outcome = result?;
                if outcome.output.is_some() {
                    remove_other_files(&pipeline, &workflow).await?;
                }
                Ok::<_, worker::Error>(outcome)
            };
            let outcome = match outcome.await {
                Err(err) if err.to_string() == crate::runtime::FOREIGN_STEP => {
                    request_new_attempt(&pipeline, attempt, &workflow)
                        .await
                        .map(|()| Outcome::default())
                }
                outcome => outcome,
            };
            announce(&env, Command::Settle { id: id.clone() }).await;
            outcome.map(|outcome| Outcome {
                version: crate::runtime::VERSION,
                ..outcome
            })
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

/// Tells the queue about a change of this run, but does not wait long for it.
pub(crate) async fn announce(env: &Env, change: Command) {
    let notify = crate::coordinator::command(env, change);
    if !matches!(
        select(pin!(notify), Delay::from(Duration::from_secs(2))).await,
        Either::Left((Ok(_), _))
    ) {
        worker::console_warn!("Could not announce a change of the pipeline");
    }
}

async fn run(pipeline: Pipeline, workflow: &WorkflowStep) -> Result<Outcome> {
    let cancelled = Outcome::default();
    let db = Db::new(&pipeline.env)?;
    let pp = db
        .job(&pipeline.id)
        .await?
        .ok_or_else(|| error("job unavailable"))?
        .post_processing;
    let Some(sizes) = any_version_step(workflow, "read NZB file plan", "2 hours", {
        let pipeline = pipeline.clone();
        move |_| {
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
    let staged_unpack =
        direct_destination && !keep_parity && unpacks_to_staging(&sizes, &all_plans, &policy);
    let mut plans = all_plans
        .into_iter()
        .filter(|plan| {
            archive_enabled(&policy, &plan.archive)
                && (staged_unpack
                    || !(direct_destination
                        && (!policy.deobfuscate || publication::has_path_catalog(&plan.archive))))
        })
        .collect::<Vec<_>>();
    let plans_empty = plans.is_empty();
    let overlap_plan = if direct_destination
        && output_planning
        && sizes.first().is_some_and(|file| file.overlap_rar5)
        && !staged_unpack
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
    if let Some(gate) = workflow.gate() {
        // Unpacking must not wait in its step for a file that the pause holds back.
        let ready = ready.clone();
        gate.before_wait(move || ready.interrupt());
    }
    let early_recovery = sizes.first().is_some_and(|file| file.early_recovery);
    if early_recovery && pp != 0 && !sizes.first().is_some_and(|file| file.manual_order) {
        let (parity, others): (Vec<_>, Vec<_>) = primary
            .iter()
            .partition(|&&index| parity_name(&sizes[index].hint).is_some());
        primary = [parity, others].concat();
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
            let Some(missing) = any_version_step(workflow, name, "7 days", {
                let pipeline = pipeline.clone();
                move |_| {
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
                        any_version_step(workflow, &name, "7 days", {
                            let pipeline = pipeline.clone();
                            move |_| {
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
    let verify_step =
        |name: String, downloads: Vec<Artifact>, deferred: bool, checked: Rc<Vec<CheckedFile>>| {
            let pipeline = pipeline.clone();
            async move {
                step_with_timeout(workflow, &name, "7 days", move || {
                    let (pipeline, downloads, checked) =
                        (pipeline.clone(), downloads.clone(), checked.clone());
                    async move {
                        pipeline
                            .verify(downloads, deferred, keep_parity, &checked)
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
                !deferred.is_empty(),
                Rc::new(Vec::new()),
            )
            .await;
            let unchanged = match &verified {
                Ok(Some(verified)) => plan
                    .ready_archive(&ready, direct::Wait::AfterStep)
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
    let direct_unpack = direct::run(
        &pipeline,
        workflow,
        ready.clone(),
        plans,
        output_planning,
        policy.direct_unpack_concurrency,
    );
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
            rar5::Overlap::Finished => (
                plan.ready_archive(&ready, direct::Wait::AfterStep).await,
                true,
                None,
            ),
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
    let (downloaded, mut extracted, (overlapped, attempted_overlap, direct_fallback)) =
        futures_util::future::join3(downloads, direct_unpack, overlap).await;
    extracted.extend(direct_fallback);
    let (downloaded, mut first_verified) = downloaded?;
    if !downloaded {
        return Ok(cancelled);
    }

    let (files, verify_only, covered, retained) = if pp == 0 {
        let mut files = drop_copies(std::mem::take(&mut state.artifacts));
        let mut names = BTreeSet::new();
        let mut reserved = BTreeSet::new();
        for file in &files {
            if !file.complete
                || file.contradicted()
                || (!file.name.is_empty()
                    && (!safe_name(&file.name) || !names.insert(file.name.as_str())))
            {
                return Err(error(
                    "download has missing or damaged files or invalid filenames",
                ));
            }
            if !file.name.is_empty() {
                reserved.insert(file.name.to_ascii_lowercase());
            }
        }
        for file in &mut files {
            if file.name.is_empty() {
                let position = file.scope.rsplit('-').next().unwrap_or("file");
                file.name = fallback_name(&file.scope, position, &mut reserved);
            }
        }
        (files, false, BTreeSet::new(), Vec::new())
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
                        !deferred.is_empty(),
                        checked.clone(),
                    )
                    .await
                }
            };
            let Some(verified) = verified? else {
                return Ok(cancelled);
            };
            let blocks = match verified {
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
                        break (unchecked_archives, true, covered, retained);
                    }
                    break (unchecked_archives, false, BTreeSet::new(), retained);
                }
                Verified::NeedRecovery {
                    blocks,
                    checked: results,
                } => {
                    checked = Rc::new(results);
                    blocks
                }
                Verified::Unrepairable { repair_failure } => {
                    return pipeline
                        .finish_failed(
                            workflow,
                            policy.retain_failed_output.then_some(state.artifacts),
                            repair_failure,
                            &name,
                            cancelled,
                        )
                        .await;
                }
            };
            let batch = std::mem::take(&mut deferred);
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
            if format_enabled(&policy, format) && !all_covered(&covered, &volumes) {
                unordered = true;
            } else {
                singles.extend(volumes);
            }
        }
        if unordered {
            let repair_failure = failed::unrepairable(
                "two files claim the same archive volume",
                policy.retain_failed_output,
            )?;
            return pipeline
                .finish_failed(
                    workflow,
                    Some(state.artifacts),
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
    if !covered.is_empty() {
        archives.retain(|archive| {
            let needs_check = !all_covered(&covered, &archive.volumes);
            if !needs_check {
                singles.extend(archive.volumes.iter().cloned());
            }
            needs_check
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
        && extracted.is_empty();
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
        && extracted.is_empty()
        && direct_destination
        && !verify_only
        && !archives.is_empty()
        && singles.is_empty();
    let mut check_in_publication = false;
    if stream_destination && policy.deobfuscate {
        stream_destination = false;
        if archives.iter().all(publication::has_path_catalog)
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
        let mut completed = Vec::new();
        let mut output = None;
        let first_checked = checked.is_some();
        if let Some((scope, path)) = checked {
            output = Some(path);
            completed.push(scope);
        }
        for (position, archive) in archives.into_iter().enumerate() {
            if first_checked && position == 0 {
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
                        .finish_failed(
                            workflow,
                            policy.retain_failed_output.then_some(state.artifacts),
                            repair_failure,
                            &name,
                            cancelled,
                        )
                        .await;
                }
            }
        }
    }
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
        ..cancelled
    })
}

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

fn same_slot(left: &str, right: &str) -> bool {
    let (left, right) = (left.to_ascii_lowercase(), right.to_ascii_lowercase());
    left == right
        || archive_volume(&left).is_some_and(|volume| archive_volume(&right) == Some(volume))
}

fn all_covered(covered: &BTreeSet<(String, String)>, volumes: &[Artifact]) -> bool {
    volumes
        .iter()
        .all(|volume| covered.contains(&(volume.scope.clone(), volume.key.clone())))
}

/// Deletes the saved state of RAR5 extractions, so that a new attempt cannot resume it.
pub(crate) async fn forget_rar5(env: &Env, db: &Db, id: &str) -> Result<()> {
    let states: Vec<StagedKey> = db
        .sql(
            "SELECT object_key FROM staging_uploads
             WHERE job_id = ? AND (object_key LIKE '%-rar5/manifest.json'
                 OR object_key LIKE '%-catalog/manifest.json')",
            &[id.into()],
        )?
        .all()
        .await?
        .results()?;
    let staging = env.bucket("STAGING")?;
    for state in states {
        // A slice that still runs would write its state again, so wait for it first.
        cleanup_rar5_dictionary(env, id, &state.object_key).await?;
        staging.delete(state.object_key).await?;
    }
    Ok(())
}

/// Another version worked on this attempt. It may have saved more results, published files or
/// queued nested NZBs, and it would go on with them if it took over again. So the queue ends this
/// attempt before it starts a new one. During a deploy the queue can still run an older version
/// that ignores the request, so this repeats it.
async fn request_new_attempt(
    pipeline: &Pipeline,
    attempt: u32,
    workflow: &WorkflowStep,
) -> Result<()> {
    let pipeline = pipeline.clone();
    any_version_step(workflow, "wait for a new attempt", "2 hours", move |_| {
        let pipeline = pipeline.clone();
        async move {
            let db = Db::new(&pipeline.env)?;
            for _ in 0..NEW_ATTEMPT_REQUESTS {
                if !db.request_new_attempt(&pipeline.id, attempt).await? {
                    return Ok(());
                }
                Delay::from(crate::runtime::poll_interval(
                    &pipeline.env,
                    Duration::from_secs(5),
                ))
                .await;
            }
            Err(error("the queue did not start a new attempt"))
        }
    })
    .await
}

/// Removes the files that ended attempts and older versions left in their own folders.
async fn remove_other_files(pipeline: &Pipeline, workflow: &WorkflowStep) -> Result<()> {
    let found = Db::new(&pipeline.env)?.has_other_files(&pipeline.id).await;
    if matches!(found, Ok(false)) {
        return Ok(());
    }
    let pipeline = pipeline.clone();
    any_version_step(workflow, "remove other files", "2 hours", move |_| {
        let pipeline = pipeline.clone();
        async move {
            let db = Db::new(&pipeline.env)?;
            while !clean_outputs(&pipeline.env, &db, &pipeline.id, REMOVED_LAST).await? {}
            Ok(())
        }
    })
    .await
}

/// Whether to unpack the archives of a job to staging during the download, and not straight to the
/// destination after it. Nothing may go to the destination before all files are verified. A single
/// archive is only whole at the end of the download, so it would gain nothing from this.
fn unpacks_to_staging(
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
    planned.len() < sizes.len()
        && (2..=MAX_STAGED_ARCHIVES).contains(&plans.len())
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
    let mut restarting = None;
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
        let lanes = if grouped
            && (request.files.len() > 1 || proof_slots.is_some())
            && damaged_bytes == 0
        {
            available_lanes
        } else {
            1
        };
        let retry = if restarting == Some(first) {
            " restarted"
        } else {
            ""
        };
        let name = format!("download from file {first}{retry} part {part}");
        let lane_requests = (lanes > 1).then(|| {
            let files = if proof_slots.is_some() {
                request.files.len()
            } else {
                lanes
            };
            request.lanes(lanes, files)
        });
        let recovery = recovery.take();
        let Some(receipt) = any_version_step(workflow, &name, "7 days", {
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
                    let pace = download::pace(&pipeline.env, &Db::new(&pipeline.env)?).await?;
                    match lane_requests {
                        Some(requests) if pace == download::Pace::Free => {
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
                                .download_step(
                                    &request,
                                    &ready,
                                    (
                                        concurrent,
                                        abort_download_only,
                                        pace == download::Pace::Slow,
                                    ),
                                )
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
        if receipt.restart {
            let previous = request.open.ok_or_else(|| error("missing open download"))?;
            completion.missing = completion
                .missing
                .checked_sub(previous.cursor.missing_articles)
                .ok_or_else(|| error("invalid open download progress"))?;
            restarting = Some(first);
            continue;
        }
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
            let failure = any_version_step(workflow, &name, "2 hours", {
                let (pipeline, downloads, remaining) = (
                    pipeline.clone(),
                    state.artifacts.clone(),
                    order[position..].to_vec(),
                );
                move |_| {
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

    async fn download_lanes(
        &self,
        requests: Vec<StepRequest>,
        ready: &direct::Ready,
        download_only: bool,
        proof_slots: Option<(&str, &[usize])>,
        lanes: usize,
    ) -> Result<Option<StepReceipt>> {
        let deadline = crate::meter::deadline();
        let allowance = requests
            .first()
            .map_or(0, |request| request.missing_allowance);
        let results: std::cell::RefCell<Vec<Option<Result<Option<StepReceipt>>>>> =
            std::cell::RefCell::new((0..requests.len()).map(|_| None).collect());
        let signalled = std::cell::Cell::new((0usize, lane_plan::Order::default()));
        let advance = || {
            let results = results.borrow();
            let (mut next, mut order) = signalled.get();
            while let Some(Some(result)) = results.get(next) {
                let receipt = result.as_ref().ok().and_then(Option::as_ref);
                if order.admit(receipt.map(lane_outcome), allowance) {
                    for file in receipt.into_iter().flat_map(|receipt| &receipt.committed) {
                        ready.commit(file.index, &file.artifact);
                    }
                }
                next += 1;
            }
            signalled.set((next, order));
        };
        let call = |position: usize, slot: usize, mut request: StepRequest| {
            let (results, advance) = (&results, &advance);
            async move {
                let result = async {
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
                        attempt: self.attempt,
                    })?;
                    let mut response = crate::runtime::object(&self.env, "LANES", &name)?
                        .fetch_with_request(worker::Request::new_with_init(
                            "https://lane.internal/download",
                            &crate::runtime::post(&body)?,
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
                    if position >= lanes && signalled.get().1.stopped() {
                        break;
                    }
                    call(position, slot, request.clone()).await;
                }
            }
        });
        futures_util::future::join_all(calls).await;
        let mut receipts = Vec::new();
        let mut order = lane_plan::Order::default();
        for result in results.into_inner() {
            let Some(result) = result.filter(|_| !order.stopped()) else {
                break;
            };
            let Some(receipt) = result? else {
                return Ok(None);
            };
            order.admit(Some(lane_outcome(&receipt)), allowance);
            receipts.push(receipt);
        }
        Ok(Some(join_lanes(receipts)))
    }
}

fn lane_outcome(receipt: &StepReceipt) -> lane_plan::Lane {
    lane_plan::Lane {
        missing: receipt.missing,
        unfinished: lane_unfinished(receipt),
        damaged: receipt
            .committed
            .iter()
            .any(|file| !file.artifact.complete && parity_name(&file.artifact.name).is_none()),
    }
}

fn lane_unfinished(receipt: &StepReceipt) -> bool {
    receipt.committed.is_empty() || receipt.open.is_some() || receipt.damaged
}

#[derive(Serialize, Deserialize)]
struct LaneRequest {
    job: String,
    request: StepRequest,
    download_only: bool,
    #[serde(default)]
    deadline: Option<u64>,
    #[serde(default)]
    attempt: Option<u32>,
}

#[derive(Serialize, Deserialize)]
enum LaneReply {
    Done(Option<StepReceipt>),
    Failed(String),
}

#[cfg(feature = "archive-worker")]
#[worker::durable_object]
pub struct DownloadLane {
    env: Env,
    busy: futures_util::lock::Mutex<()>,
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
            let files = lane.request.files.iter().map(|file| file.0 + 1).max();
            let ready = direct::Ready::new(files.unwrap_or_default());
            let pipeline = Pipeline {
                env: self.env.clone(),
                id: lane.job,
                // An older request without an attempt can resume only the first run.
                attempt: Some(lane.attempt.unwrap_or_default()),
            };
            let deadline = lane
                .deadline
                .unwrap_or_else(|| crate::meter::now() + LANE_DEADLINE_MS);
            let reply = match crate::meter::deadline_scope(
                deadline,
                pipeline.download_step(&lane.request, &ready, (true, lane.download_only, false)),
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
    SafeName::is_safe(name)
}

/// The exponents of the recovery slices that the name of a volume announces.
fn recovery_volume(name: &str) -> Option<std::ops::Range<u32>> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".par2")?;
    let (_, suffix) = stem.rsplit_once(".vol")?;
    let (start, count) = suffix.split_once('+')?;
    let start = start.parse::<u32>().ok()?;
    let count = count.parse::<u32>().ok().filter(|&count| count > 0)?;
    Some(start..start.checked_add(count)?)
}

pub(crate) fn parity_name(name: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".par2")?;
    if recovery_volume(name).is_some() {
        return stem.rsplit_once(".vol").map(|(base, _)| base.to_owned());
    }
    Some(stem.to_owned())
}

/// Whether an accepted file has the name of a file that PAR2 describes. PAR2 files are not published, so
/// none of them is missing.
fn is_named(
    files: &BTreeMap<String, Artifact>,
    file: &nzb_par2::File,
    accept: impl Fn(&Artifact) -> bool,
) -> bool {
    std::str::from_utf8(&file.name)
        .is_ok_and(|name| parity_name(name).is_some() || files.get(name).is_some_and(accept))
}

/// Starts the key of volumes that share only a name: other files, or volumes that lost their first
/// packet.
const HEADLESS: char = '~';

fn parity_key(name: &str, set: Option<[u8; 16]>) -> Option<String> {
    set.map(|id| hex_bytes(&id))
        .or_else(|| parity_name(name).map(|base| format!("{HEADLESS}{base}")))
}

fn output_name<'a>(name: &'a ArticleName, subject: Option<&'a str>) -> &'a str {
    match name.filename_str() {
        Some(name) if name.contains('.') => name,
        Some(name) => subject
            .and_then(subject_filename)
            .filter(|hint| recognized_filename(hint))
            .unwrap_or(name),
        None => subject.and_then(subject_filename).unwrap_or(""),
    }
}

/// Unpacking checks this file's contents against the archive's own checksums.
fn checks_itself(policy: &crate::output::Policy, name: &str) -> bool {
    archive_volume(&name.to_ascii_lowercase())
        .is_some_and(|(_, format, _)| format != "tar" && format_enabled(policy, format))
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

/// Drops each whole download that repeats the name and the bytes of an earlier one. An NZB lists
/// a file twice when it was posted twice.
///
/// The ETag is made from the MD5 of the staged bytes. A CRC-32 is not enough: gzip ends with the one
/// of its data, so different gzip files that store data of the same size uncompressed share theirs.
fn drop_copies(mut downloads: Vec<Artifact>) -> Vec<Artifact> {
    let mut seen = BTreeSet::new();
    downloads.retain(|file| {
        !file.complete
            || !file.checked
            || saved_names::keep_download(
                &file.name,
                file.bytes,
                file.crcs.as_ref().map(|staged| staged.etag.as_str()),
                &mut seen,
            )
    });
    downloads
}

fn group_archives(files: Vec<Artifact>) -> (Vec<Archive>, Vec<Artifact>) {
    let (archives, mut singles, ambiguous) = group_volumes(files);
    singles.extend(ambiguous.into_iter().flat_map(|(_, volumes)| volumes));
    (archives, singles)
}

type Unordered = Vec<(&'static str, Vec<Artifact>)>;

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

/// Gives a download the name of the PAR2 file that it is. `found` are the downloads with its content.
fn name_proven(
    file: &nzb_par2::File,
    found: &[Artifact],
    covered: &mut BTreeSet<String>,
    files: &mut BTreeMap<String, Artifact>,
    replaced: &mut Vec<Artifact>,
    unknown: &mut usize,
) {
    let Some(name) = std::str::from_utf8(&file.name)
        .ok()
        .filter(|name| safe_name(name))
    else {
        return;
    };
    if let Some(present) = files.get(name) {
        if found.iter().any(|artifact| artifact.is(present)) {
            covered.insert(name.to_owned());
        }
        return;
    }
    // Another file can have the same content.
    let is_free = |artifact: &&Artifact| {
        !files
            .iter()
            .any(|(name, file)| file.is(artifact) && covered.contains(name))
    };
    let Some(artifact) = found.iter().find(is_free).or(found.first()) else {
        return;
    };
    // A set can have taken it for a damaged copy of another file.
    replaced.retain(|old| !old.is(artifact));
    let posted = files
        .iter()
        .find(|(old, file)| file.is(artifact) && !covered.contains(*old))
        .map(|(old, _)| old.clone());
    if let Some(old) = posted {
        files.remove(&old);
        *unknown -= usize::from(old == format!("unknown-{}", artifact.scope));
    }
    let artifact = Artifact {
        name: name.to_owned(),
        ..artifact.clone()
    };
    files.insert(name.to_owned(), artifact);
    covered.insert(name.to_owned());
}

/// Gives each download with the length and the first 16 KiB of a PAR2 file the name of that file.
/// Returns those downloads as they came, each with its new name.
async fn match_parity_names(
    context: &Phase<'_>,
    scopes: &StagedScopes,
    downloads: &Downloads,
    set: &RecoverySet<'_>,
    earlier: &BTreeSet<String>,
    files: &mut BTreeMap<String, Artifact>,
    unknown: &mut usize,
) -> Result<BTreeMap<String, Artifact>> {
    use md5::{Digest, Md5};
    use nzb_storage::RangeStore;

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
        let first_16k = artifact.download(downloads);
        let digest = match first_16k.and_then(|download| download.first_16k) {
            Some(digest) => digest,
            None => {
                let staged = context.open_from(scopes, artifact).await?;
                let bytes = context
                    .store
                    .read_staged(
                        staged.key(),
                        staged.etag(),
                        0,
                        artifact.bytes.min(16_384) as usize,
                    )
                    .await
                    .map_err(storage_error)?;
                Md5::digest(&bytes).into()
            }
        };
        if let Some(Some(target)) = wanted.get(&digest) {
            matches.entry(*target).or_default().push(name.clone());
        }
    }
    let mut taken = BTreeMap::new();
    for (target, mut names) in matches {
        let objects = names
            .iter()
            .map(|name| (&files[name].scope, &files[name].key))
            .collect::<BTreeSet<_>>();
        if objects.len() == 1 {
            let new = names.iter().position(|name| !earlier.contains(name));
            names.swap(0, new.unwrap_or(0));
            names.truncate(1);
        }
        if let [old] = names.as_slice() {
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
            taken.insert(target.to_owned(), artifact.clone());
            artifact.name = target.into();
            files.insert(artifact.name.clone(), artifact);
        }
    }
    Ok(taken)
}

async fn normalize_archive_outputs(
    context: &Phase<'_>,
    artifacts: &mut [Artifact],
    prefix: &str,
) -> Result<()> {
    use nzb_storage::RangeStore;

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
