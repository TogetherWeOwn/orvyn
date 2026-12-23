use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    ops::AsyncFnOnce,
    sync::Arc,
};

use futures_util::{stream, Stream, StreamExt, TryStreamExt};

use crate::{
    multipart::{check_cancel, transfer, transfer_unsized, TransferWindow, MAX_PARTS},
    with_cleanup, CancellationToken, MultipartStore, Part, Result, StagingStore, StorageError,
    PART_SIZE,
};

const TEMP_PREFIX: &str = "_staging/";
/// R2 and S3 reject smaller parts other than the last.
const MIN_PART_SIZE: usize = 5 * 1024 * 1024;

/// Durable cleanup records keyed by temporary object key. A record with no
/// upload ID still owns the object key, which may already have been written.
#[allow(async_fn_in_trait, reason = "Worker storage futures are isolate-local")]
pub trait CleanupJournal {
    async fn pending(&self, job_prefix: &str) -> Result<BTreeMap<String, Option<String>>>;
    async fn track(&self, key: &str, upload_id: Option<&str>) -> Result<()>;
    async fn forget(&self, key: &str) -> Result<()>;
    /// The records of exactly these keys. Journals with a remote backend
    /// should read them in batches.
    async fn records(&self, keys: &[String]) -> Result<BTreeMap<String, Option<String>>> {
        let mut records = BTreeMap::new();
        for key in keys {
            if let Some(upload) = self.pending(key).await?.remove(key) {
                records.insert(key.clone(), upload);
            }
        }
        Ok(records)
    }
}

/// Durable ownership of a final object and its latest multipart upload. The
/// job coordinator retains the record until it handles the terminal outcome.
#[allow(async_fn_in_trait, reason = "Worker storage futures are isolate-local")]
pub trait PublicationJournal {
    /// Reserve a final key without replacing an upload ID from an earlier attempt.
    async fn reserve(&self, key: &str) -> Result<Option<String>>;
    async fn record_upload(&self, key: &str, upload_id: &str) -> Result<()>;
}

struct UntrackedPublication;

impl PublicationJournal for UntrackedPublication {
    async fn reserve(&self, _: &str) -> Result<Option<String>> {
        Ok(None)
    }

    async fn record_upload(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
}

/// Runtime destination choice. Construct the external backend from the job's
/// current S3 configuration, then reuse it for all artifacts in the job.
pub enum Destination<'a, R, S> {
    R2(&'a R),
    ExternalS3(&'a S),
}

impl<R: MultipartStore, S: MultipartStore> Destination<'_, R, S> {
    pub async fn upload(
        &self,
        key: &str,
        input: crate::ByteStream<'_>,
        bytes: u64,
        cancel: &CancellationToken,
        journal: &impl PublicationJournal,
    ) -> Result<()> {
        self.upload_stream(key, input, bytes, cancel, journal, false)
            .await
    }

    async fn upload_stream(
        &self,
        key: &str,
        input: crate::ByteStream<'_>,
        bytes: u64,
        cancel: &CancellationToken,
        journal: &impl PublicationJournal,
        staged: bool,
    ) -> Result<()> {
        const DECODED_PART_SIZE: usize = 8 * 1024 * 1024;
        let window = match self {
            Self::R2(_) => TransferWindow::SERIAL,
            Self::ExternalS3(_) if staged && bytes <= (PART_SIZE / 2) as u64 * MAX_PARTS as u64 => {
                TransferWindow {
                    part_size: PART_SIZE / 2,
                    buffers: 4,
                }
            }
            Self::ExternalS3(_) if staged => TransferWindow {
                part_size: PART_SIZE,
                buffers: 2,
            },
            Self::ExternalS3(_) if bytes <= DECODED_PART_SIZE as u64 * MAX_PARTS as u64 => {
                TransferWindow {
                    part_size: DECODED_PART_SIZE,
                    buffers: 2,
                }
            }
            Self::ExternalS3(_) => TransferWindow::SERIAL,
        };
        match self {
            Self::R2(store) => publish_to(*store, key, input, bytes, cancel, journal, window).await,
            Self::ExternalS3(store) => {
                publish_to(*store, key, input, bytes, cancel, journal, window).await
            }
        }
    }
}

/// Fails when a response came from another object than the one that was staged.
pub fn check_etag(staged: Option<&str>, found: &str) -> Result<()> {
    match staged {
        Some(staged) if staged != found => Err(StorageError::ChangedObject),
        _ => Ok(()),
    }
}

#[must_use]
#[derive(Clone, Debug)]
pub struct StagedArtifact {
    /// Shared with the job's entries. Thousands of long keys take megabytes.
    key: Arc<str>,
    bytes: u64,
    etag: Option<String>,
}

impl StagedArtifact {
    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// The ETag of the write that staged this object, when it is known.
    pub fn etag(&self) -> Option<&str> {
        self.etag.as_deref()
    }

    pub fn with_etag(mut self, etag: Option<String>) -> Self {
        self.etag = etag;
        self
    }

    pub async fn publish_journaled(
        &self,
        store: &impl StagingStore,
        final_key: &str,
        destination: &Destination<'_, impl MultipartStore, impl MultipartStore>,
        cancel: &CancellationToken,
        journal: &impl PublicationJournal,
    ) -> Result<()> {
        check_cancel(cancel)?;
        let (etag, body) = store.read(self.key()).await?;
        check_etag(self.etag(), &etag)?;
        destination
            .upload_stream(final_key, body, self.bytes(), cancel, journal, true)
            .await
    }
}

pub struct StagingJob<'a, B, J> {
    store: &'a B,
    journal: &'a J,
    prefix: String,
    cancel: &'a CancellationToken,
    entries: BTreeMap<Arc<str>, Option<String>>,
}

/// Run a job and clean up its temporary uploads and objects on success,
/// failure, or cooperative cancellation. The job ID must be unique per
/// attempt, with one active owner. Keep this future alive through cleanup.
///
/// After a dropped invocation, call [cleanup_job] under the same ownership
/// before retrying. Keep R2's incomplete-upload lifecycle enabled to cover
/// interruption before an upload ID can be durably recorded.
pub async fn run_job<B: StagingStore, J: CleanupJournal, T>(
    store: &B,
    journal: &J,
    job_id: &str,
    cancel: &CancellationToken,
    run: impl AsyncFnOnce(&mut StagingJob<'_, B, J>) -> Result<T>,
) -> Result<T> {
    let prefix = job_prefix(job_id)?;
    if !journal.pending(&prefix).await?.is_empty() {
        return Err(StorageError::PendingCleanup);
    }

    let mut job = StagingJob {
        store,
        journal,
        prefix,
        cancel,
        entries: BTreeMap::new(),
    };
    let result = match check_cancel(cancel) {
        Ok(()) => run(&mut job).await,
        Err(error) => Err(error),
    };
    with_cleanup(result, cleanup_entries(store, journal, job.entries).await)
}

/// Retry cleanup after invocation loss or a backend error, or cancel an
/// inactive job. The job's writer must have stopped before calling this.
pub async fn cleanup_job(
    store: &impl StagingStore,
    journal: &impl CleanupJournal,
    job_id: &str,
) -> Result<()> {
    let prefix = job_prefix(job_id)?;
    let entries = journal.pending(&prefix).await?;
    with_cleanup(Ok(()), cleanup_entries(store, journal, entries).await)
}

impl<'a, B: StagingStore, J: CleanupJournal> StagingJob<'a, B, J> {
    /// Open a durable staging scope. One invocation owns the scope at a time.
    /// Its coordinator must call [cleanup_job] after the owner has stopped.
    pub async fn resume(
        store: &'a B,
        journal: &'a J,
        job_id: &str,
        cancel: &'a CancellationToken,
    ) -> Result<Self> {
        let prefix = job_prefix(job_id)?;
        let entries = journal.pending(&prefix).await?;
        let entries = entries
            .into_iter()
            .map(|(key, upload_id)| (key.into(), upload_id))
            .collect();
        Ok(Self {
            store,
            journal,
            prefix,
            cancel,
            entries,
        })
    }

    pub fn artifact(&self, name: &str, bytes: u64) -> Result<StagedArtifact> {
        let key = format!("{}{name}", self.prefix);
        let Some((key, None)) = self.entries.get_key_value(key.as_str()) else {
            return Err(StorageError::ForeignArtifact);
        };
        Ok(StagedArtifact {
            key: key.clone(),
            bytes,
            etag: None,
        })
    }

    /// Stages input whose length nobody knows yet, which takes memory for a whole part.
    pub async fn stage(
        &mut self,
        artifact_name: &str,
        input: impl Stream<Item = Result<Vec<u8>>>,
    ) -> Result<StagedArtifact> {
        let (key, upload_id) = self.begin(artifact_name).await?;
        let (bytes, etag) =
            transfer_unsized(self.store, &key, &upload_id, input, self.cancel).await?;
        self.record(&key, None).await?;
        Ok(StagedArtifact { key, bytes, etag })
    }

    /// Fails when the input isn't `bytes` long. R2 takes the input while it is produced and may give up when nothing
    /// arrives for minutes, so wait for a download before this and not inside `input`.
    pub async fn stage_sized(
        &mut self,
        artifact_name: &str,
        bytes: u64,
        input: impl Stream<Item = Result<Vec<u8>>>,
    ) -> Result<StagedArtifact> {
        let (key, upload_id) = self.begin(artifact_name).await?;
        let etag = transfer(
            self.store,
            &key,
            &upload_id,
            input,
            bytes,
            self.cancel,
            TransferWindow::SERIAL,
        )
        .await?;
        self.record(&key, None).await?;
        Ok(StagedArtifact { key, bytes, etag })
    }

    /// Begins the upload of a new artifact and returns its key and upload ID.
    async fn begin(&mut self, artifact_name: &str) -> Result<(Arc<str>, String)> {
        check_cancel(self.cancel)?;
        let key: Arc<str> = format!("{}{artifact_name}", self.prefix).into();
        if artifact_name.is_empty() || key.len() > 1024 {
            return Err(StorageError::InvalidKey);
        }
        if self.entries.contains_key(&key) {
            return Err(StorageError::DuplicateKey);
        }

        self.record(&key, None).await?;
        check_cancel(self.cancel)?;
        let store = self.store;
        let upload_id = begin_recorded(store, &key, async |upload_id: &str| {
            self.record(&key, Some(upload_id)).await
        })
        .await?;
        Ok((key, upload_id))
    }

    /// Stage an object of known size whose parts are produced independently,
    /// for example by other Workers bound to the same bucket. `upload` gets
    /// the key, upload ID, part number, byte offset and part length, uploads
    /// that part and returns its ETag. Parts are `part_size` except the last
    /// and run `in_flight` at a time.
    pub async fn stage_parts<E, F>(
        &mut self,
        artifact_name: &str,
        bytes: u64,
        part_size: usize,
        in_flight: usize,
        upload: impl Fn(&str, &str, u16, u64, usize) -> F,
    ) -> std::result::Result<StagedArtifact, E>
    where
        E: From<StorageError>,
        F: Future<Output = std::result::Result<String, E>>,
    {
        if !(MIN_PART_SIZE..=PART_SIZE).contains(&part_size) {
            return Err(StorageError::Configuration("staging part size").into());
        }
        let count = bytes.div_ceil(part_size as u64);
        if count > MAX_PARTS as u64 {
            return Err(StorageError::PartLimit(MAX_PARTS).into());
        }

        let (key, upload_id) = self.begin(artifact_name).await?;
        let cancel = self.cancel;
        let parts: Vec<_> = stream::iter(0..count)
            .map(|index| {
                let offset = index * part_size as u64;
                let number = (index + 1) as u16;
                let length = (bytes - offset).min(part_size as u64) as usize;
                let part =
                    check_cancel(cancel).map(|()| upload(&key, &upload_id, number, offset, length));
                async move {
                    Ok::<_, E>(Part {
                        number,
                        etag: part?.await?,
                    })
                }
            })
            .buffered(in_flight.max(1))
            .try_collect()
            .await?;
        check_cancel(self.cancel)?;
        let etag = if parts.is_empty() {
            self.store.abort(&key, &upload_id).await?;
            check_cancel(self.cancel)?;
            self.store.put_empty(&key).await?;
            None
        } else {
            Some(self.store.complete(&key, &upload_id, &parts).await?)
        };
        self.record(&key, None).await?;
        Ok(StagedArtifact { key, bytes, etag })
    }

    /// Publish a staged object incrementally. The final key may not use the
    /// reserved staging namespace, even when the destination is another bucket.
    pub async fn publish(
        &self,
        artifact: &StagedArtifact,
        final_key: &str,
        destination: &Destination<'_, impl MultipartStore, impl MultipartStore>,
    ) -> Result<()> {
        self.publish_journaled(artifact, final_key, destination, &UntrackedPublication)
            .await
    }

    /// Publish under durable ownership so a failed invocation can be cleaned up
    /// by the coordinator, or retried with the same final key.
    pub async fn publish_journaled(
        &self,
        artifact: &StagedArtifact,
        final_key: &str,
        destination: &Destination<'_, impl MultipartStore, impl MultipartStore>,
        journal: &impl PublicationJournal,
    ) -> Result<()> {
        check_cancel(self.cancel)?;
        if !matches!(self.entries.get(artifact.key()), Some(None)) {
            return Err(StorageError::ForeignArtifact);
        }
        artifact
            .publish_journaled(self.store, final_key, destination, self.cancel, journal)
            .await
    }

    async fn record(&mut self, key: &Arc<str>, upload_id: Option<&str>) -> Result<()> {
        self.entries
            .insert(key.clone(), upload_id.map(str::to_owned));
        self.journal.track(key, upload_id).await
    }
}

pub struct StagedScopes {
    requested: BTreeSet<String>,
    entries: BTreeMap<String, Option<String>>,
}

impl StagedScopes {
    /// Load the records of each `(scope, name)` artifact key.
    pub async fn load<'s>(
        journal: &impl CleanupJournal,
        artifacts: impl IntoIterator<Item = (&'s str, &'s str)>,
    ) -> Result<Self> {
        let requested = artifacts
            .into_iter()
            .map(|(scope, name)| Ok(format!("{}{name}", job_prefix(scope)?)))
            .collect::<Result<BTreeSet<_>>>()?;
        let keys: Vec<_> = requested.iter().cloned().collect();
        let entries = journal.records(&keys).await?;
        Ok(Self { requested, entries })
    }

    /// As [StagingJob::artifact] on a resumed `scope`, or `None` when this
    /// artifact was not loaded.
    pub fn artifact(&self, scope: &str, name: &str, bytes: u64) -> Option<Result<StagedArtifact>> {
        let key = format!("{}{name}", job_prefix(scope).ok()?);
        if !self.requested.contains(&key) {
            return None;
        }
        Some(if matches!(self.entries.get(&key), Some(None)) {
            Ok(StagedArtifact {
                key: key.into(),
                bytes,
                etag: None,
            })
        } else {
            Err(StorageError::ForeignArtifact)
        })
    }
}

fn job_prefix(job_id: &str) -> Result<String> {
    if job_id.is_empty()
        || job_id.len() > 128
        || !job_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(StorageError::InvalidKey);
    }
    Ok(format!("{TEMP_PREFIX}{job_id}/"))
}

async fn cleanup_entries(
    store: &impl StagingStore,
    journal: &impl CleanupJournal,
    entries: BTreeMap<impl AsRef<str>, Option<String>>,
) -> Vec<StorageError> {
    let mut failures = Vec::new();
    for (key, upload_id) in entries {
        let key = key.as_ref();
        let before = failures.len();
        if let Some(id) = upload_id {
            if let Err(error) = store.abort(key, &id).await {
                failures.push(error);
            }
        }
        if let Err(error) = store.delete(key).await {
            failures.push(error);
        }
        if failures.len() == before {
            if let Err(error) = journal.forget(key).await {
                failures.push(error);
            }
        }
    }
    failures
}

async fn publish_to(
    store: &impl MultipartStore,
    key: &str,
    mut body: crate::ByteStream<'_>,
    bytes: u64,
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
    window: TransferWindow,
) -> Result<()> {
    reserve_publication(store, key, cancel, journal).await?;
    if bytes == 0 {
        while let Some(chunk) = body.next().await {
            let chunk = chunk?;
            if !chunk.is_empty() {
                return Err(StorageError::SizeMismatch {
                    expected: 0,
                    actual: chunk.len() as u64,
                });
            }
            check_cancel(cancel)?;
        }
        return store.put_empty(key).await;
    }
    publish_multipart(store, key, journal, async |upload_id| {
        transfer(store, key, upload_id, body, bytes, cancel, window)
            .await
            .map(|_| ())
    })
    .await
}

/// Publish a final object from `PART_SIZE` parts that `upload` copies
/// elsewhere, `in_flight` at a time. `upload` receives the upload ID, part
/// number, byte offset and part length and returns the part's ETag with a
/// per-part result. `accept` sees those results in part order and must
/// succeed before the upload is completed; otherwise it is aborted.
#[allow(
    clippy::too_many_arguments,
    reason = "the journal, copier and acceptance check are independent"
)]
pub async fn publish_parts<T, F>(
    store: &impl MultipartStore,
    key: &str,
    bytes: u64,
    in_flight: usize,
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
    upload: impl Fn(&str, u16, u64, usize) -> F,
    accept: impl FnOnce(Vec<T>) -> Result<()>,
) -> Result<()>
where
    F: Future<Output = Result<(String, T)>>,
{
    let count = bytes.div_ceil(PART_SIZE as u64);
    if count > MAX_PARTS as u64 {
        return Err(StorageError::PartLimit(MAX_PARTS));
    }
    reserve_publication(store, key, cancel, journal).await?;
    if bytes == 0 {
        accept(Vec::new())?;
        return store.put_empty(key).await;
    }
    publish_multipart(store, key, journal, async |upload_id| {
        let mut uploaded: Vec<(Part, T)> = stream::iter(0..count)
            .map(|index| {
                let offset = index * PART_SIZE as u64;
                let number = (index + 1) as u16;
                let length = (bytes - offset).min(PART_SIZE as u64) as usize;
                let part = check_cancel(cancel).map(|()| upload(upload_id, number, offset, length));
                async move {
                    let (etag, result) = part?.await?;
                    Ok::<_, StorageError>((Part { number, etag }, result))
                }
            })
            .buffer_unordered(in_flight.max(1))
            .try_collect()
            .await?;
        uploaded.sort_unstable_by_key(|(part, _)| part.number);
        let (parts, results): (Vec<_>, Vec<_>) = uploaded.into_iter().unzip();
        accept(results)?;
        check_cancel(cancel)?;
        store.complete(key, upload_id, &parts).await.map(|_| ())
    })
    .await
}

pub(crate) async fn reserve_publication(
    store: &impl MultipartStore,
    key: &str,
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
) -> Result<()> {
    if key.is_empty() || key.len() > 1024 || key.starts_with(TEMP_PREFIX) {
        return Err(StorageError::InvalidKey);
    }
    check_cancel(cancel)?;
    if let Some(previous) = journal.reserve(key).await? {
        store.abort(key, &previous).await?;
    }
    check_cancel(cancel)
}

pub(crate) async fn publish_multipart(
    store: &impl MultipartStore,
    key: &str,
    journal: &impl PublicationJournal,
    transfer: impl AsyncFnOnce(&str) -> Result<()>,
) -> Result<()> {
    let upload_id = begin_recorded(store, key, async |upload_id: &str| {
        journal.record_upload(key, upload_id).await
    })
    .await?;
    let result = transfer(&upload_id).await;
    if result.is_err() {
        return with_cleanup(
            result,
            store
                .abort(key, &upload_id)
                .await
                .err()
                .into_iter()
                .collect(),
        );
    }
    result
}

/// Begins a multipart upload and records its ID with `record`, aborting the
/// upload when recording fails: cleanup only finds uploads whose IDs were recorded.
pub async fn begin_recorded(
    store: &impl MultipartStore,
    key: &str,
    record: impl AsyncFnOnce(&str) -> Result<()>,
) -> Result<String> {
    #[expect(
        clippy::disallowed_methods,
        reason = "the one place a multipart upload begins"
    )]
    let upload_id = store.begin(key).await?;
    if let Err(error) = record(&upload_id).await {
        return with_cleanup(
            Err(error),
            store
                .abort(key, &upload_id)
                .await
                .err()
                .into_iter()
                .collect(),
        );
    }
    Ok(upload_id)
}
