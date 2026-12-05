//! Publish stored ZIP members to the R2 completed bucket by composing their
//! final multipart objects from staged byte ranges with S3 `UploadPartCopy`,
//! so R2 copies the bytes without the Worker reading them back. A member's
//! CRC-32 is combined from the per-part CRCs recorded while it downloaded;
//! only its unaligned ends, parts that cross a volume boundary and volumes
//! without part CRCs are read.
//!
//! Off unless the `PUBLISH_COMPOSE` Worker variable is `on` and the R2 account
//! and S3 credentials are set. Otherwise, or when the S3 API does not show the
//! bound staging objects, refuses to open a final upload, or a member's upload
//! fails and is aborted before completion, `stored` copies the ranges.

use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
};

use futures_util::StreamExt;
use nzb_storage::{
    publish_parts,
    s3::{AddressingStyle, Credentials, S3Config, S3Store},
    workers::{R2Store, WorkerFetch, WorkerHttp},
    CancellationToken, MultipartStore, Part, PublicationJournal, RangeStore, StorageError,
    PART_SIZE,
};
use nzb_unpack::{StoredMember, StoredZip};
use serde::{Deserialize, Serialize};
use worker::{Env, Headers, Method, Response};

/// CRC-32 of each `PART_SIZE` slice of a committed download and its staged object identity.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct PartCrcs {
    pub etag: String,
    pub parts: Vec<u32>,
    /// Older receipts carry only the ETag and cannot supply an SFV checksum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

/// Copies in flight per member, the runtime's limit of simultaneous connections.
const PARTS_IN_FLIGHT: usize = 6;
/// S3 accepts a ranged `UploadPartCopy` only from a source larger than 5 MB; parts
/// of volumes this size or smaller are read and uploaded instead.
const MIN_COPY_SOURCE: u64 = 5 * 1024 * 1024;

pub(super) struct Composer {
    store: S3Store<WorkerHttp<Direct>>,
    /// The staging bucket through the S3 API, to match its objects to the binding's.
    source: S3Store<WorkerHttp<Direct>>,
    staging_bucket: String,
}

impl Composer {
    /// Returns `None` while the switch is off or the S3 settings are missing or invalid.
    pub(super) fn from_env(env: &Env) -> Option<Self> {
        let value = |name: &str| env.var(name).ok().map(|value| value.to_string());
        if !switched_on(env) {
            return None;
        }
        // Signed requests only ever go to the account's own R2 S3 origin.
        let account = value("R2_S3_ACCOUNT_ID")?.trim().to_owned();
        let valid = account.len() == 32
            && account
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
        let endpoint = format!("https://{account}.r2.cloudflarestorage.com");
        let (access, secret) = (
            value("R2_S3_ACCESS_KEY_ID")?,
            value("R2_S3_SECRET_ACCESS_KEY")?,
        );
        let config = |bucket: &str| {
            S3Config::new(
                &endpoint,
                "auto",
                bucket,
                AddressingStyle::Path,
                Credentials::new(access.trim(), secret.trim()),
            )
        };
        let staging_bucket = value("BENCHMARK_STAGING_BUCKET")?.trim().to_owned();
        match (
            valid,
            config(value("BENCHMARK_COMPLETED_BUCKET")?.trim()),
            config(&staging_bucket),
        ) {
            (true, Ok(completed), Ok(staging)) => Some(Self {
                store: S3Store::new(completed, WorkerHttp(Direct(env.clone()))),
                source: S3Store::new(staging, WorkerHttp(Direct(env.clone()))),
                staging_bucket,
            }),
            _ => {
                worker::console_warn!("PUBLISH_COMPOSE is on but its R2 S3 settings are invalid");
                None
            }
        }
    }
}

/// Whether the `PUBLISH_COMPOSE` switch is on. Downloads record part CRCs only then.
pub(super) fn switched_on(env: &Env) -> bool {
    env.var("PUBLISH_COMPOSE")
        .is_ok_and(|value| value.to_string().trim() == "on")
}

/// Fetches R2's S3 endpoint directly; it is not a user-configured destination.
pub(super) struct Direct(Env);

impl WorkerFetch for Direct {
    async fn send(
        &self,
        url: &str,
        method: Method,
        headers: Headers,
        body: &[u8],
    ) -> worker::Result<Response> {
        crate::outbound::private_fetch(&self.0, url, method, headers, body).await
    }
}

/// Publish each member to its final key once its CRC-32 matches the catalog.
/// `crcs` maps staged volume keys to the CRC-32 of each `PART_SIZE` slice.
/// Returns the positions in `outputs` of the members left for the caller to copy:
/// all of them when the S3 API cannot be trusted to copy the bound staging
/// objects, or those R2 refused to open a final object for, or whose upload
/// failed and was aborted before completion, so nothing of it was written,
/// together with every member of later batches.
#[allow(
    clippy::too_many_arguments,
    reason = "the buckets, layout, checksums and journal are independent"
)]
pub(super) async fn publish(
    composer: &Composer,
    staging: &R2Store,
    completed: &R2Store,
    layout: &StoredZip,
    crcs: &HashMap<String, PartCrcs>,
    outputs: &[(&StoredMember, String)],
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
) -> nzb_unpack::Result<Vec<usize>> {
    let everything = || (0..outputs.len()).collect::<Vec<_>>();
    // Composition only pays off when some part can be copied server-side.
    if layout
        .volumes()
        .iter()
        .all(|(_, size)| *size <= MIN_COPY_SOURCE)
    {
        return Ok(everything());
    }
    // The S3 API must name the very objects the binding staged, and recorded CRCs must
    // describe them: the copies read them by bucket name. A multipart ETag covers every part,
    // and the version changes with any rewrite, even one restoring the same bytes.
    let sources = async {
        let mut generations = Vec::with_capacity(layout.volumes().len());
        let mut trusted = HashMap::new();
        for (key, _) in layout.volumes() {
            let bound = staging
                .0
                .head(key)
                .await
                .map_err(|error| StorageError::Backend {
                    operation: "head staged volume",
                    message: error.to_string(),
                })?
                .map(|object| (object.etag(), object.version()));
            match (composer.source.head(key).await, bound) {
                (Ok(Some(etag)), Some((bound, version))) if bound == etag => {
                    // CRCs recorded for another generation of the object are not used.
                    if let Some(recorded) = crcs.get(key).filter(|recorded| {
                        recorded.etag == etag
                            && recorded.version.as_deref().is_none_or(|v| v == version)
                    }) {
                        trusted.insert(key.as_str(), recorded.parts.as_slice());
                    }
                    generations.push((etag, version));
                }
                _ => return Ok::<_, StorageError>(None),
            }
        }
        Ok(Some((generations, trusted)))
    };
    // Matching ETags could also come from another bucket holding the same keys: a random probe
    // written through each binding must be what the S3 API sees under the configured name. The
    // probes run while the staged volumes are matched.
    let (sources, same_staging, same_completed) = futures_util::join!(
        sources,
        same_bucket(&composer.source, staging, "STAGING"),
        same_bucket(&composer.store, completed, "COMPLETED"),
    );
    let Some((generations, trusted)) = sources? else {
        worker::console_warn!("R2 S3 staging does not match the binding; copying");
        return Ok(everything());
    };
    if !same_staging || !same_completed {
        return Ok(everything());
    }
    // Reads through the Worker, one at a time across members, bound memory to a single part.
    let reading = futures_util::lock::Mutex::new(());
    let member = async |(member, key): &(&StoredMember, String)| {
        let target = Opening {
            store: &composer.store,
            source: &composer.source,
            staging,
            cancel,
            refused: Cell::new(false),
            began: Cell::new(false),
            aborted: Cell::new(false),
            completing: Cell::new(false),
            sources: RefCell::new(Vec::new()),
        };
        let crc = {
            let _reading = reading.lock().await;
            nzb_unpack::stored_member_crc(
                staging,
                layout,
                member,
                |volume| trusted.get(volume).copied(),
                cancel,
            )
            .await?
        };
        if crc != member.crc32 {
            // Reported like a decoder checksum failure, before anything is written.
            return Err(nzb_unpack::Error::Invalid("ZIP member checksum mismatch"));
        }
        *target.sources.borrow_mut() = layout
            .pieces(member.offset, member.size)
            .into_iter()
            .map(|(volume, _, _)| {
                (
                    layout.volumes()[volume].0.clone(),
                    generations[volume].clone(),
                )
            })
            .collect();
        let written = publish_member(
            composer, &target, staging, layout, member, key, &reading, cancel, journal,
        )
        .await;
        match written {
            Err(_) if target.refused.get() => return Ok(Composed::Left),
            // This member's upload failed before completion was requested and is aborted, so
            // nothing of it was written: copy it instead of retrying the step.
            Err(_) if target.abandoned() && !cancel.is_cancelled() => return Ok(Composed::Left),
            result => result?,
        }
        // The composed object must be in the bound completed bucket, where cleanup finds it.
        let published =
            completed
                .0
                .head(key.as_str())
                .await
                .map_err(|error| StorageError::Backend {
                    operation: "head composed object",
                    message: error.to_string(),
                })?;
        if published.is_none_or(|object| object.size() != member.size) {
            return Err(StorageError::Backend {
                operation: "check composed object",
                message: "the completed bucket does not hold the composed object".into(),
            }
            .into());
        }
        crate::meter::output(member.size);
        Ok(Composed::Published)
    };
    let mut start = 0;
    for batch in batches(outputs) {
        // Every member of a batch runs to its end, so a failure never drops another
        // member's upload before its ID is journaled.
        let results: Vec<_> = futures_util::stream::iter(batch)
            .map(member)
            .buffered(PARTS_IN_FLIGHT)
            .collect()
            .await;
        let mut left = Vec::new();
        for (offset, result) in results.into_iter().enumerate() {
            if let Composed::Left = result? {
                left.push(start + offset);
            }
        }
        start += batch.len();
        if !left.is_empty() {
            worker::console_warn!(
                "A composed upload was refused or aborted; copying stored members"
            );
            left.extend(start..outputs.len());
            return Ok(left);
        }
    }
    Ok(Vec::new())
}

enum Composed {
    Published,
    /// R2 refused to open the final object, or the upload was aborted before completion was
    /// requested, so nothing of it was written.
    Left,
}

/// Splits members into runs published together: up to `PARTS_IN_FLIGHT` members of one part
/// each, whose copies then share the runtime's connections, or a single other member. A larger
/// member uses them all for its own parts. An empty member is written with a PUT, which abort
/// cannot fence, so it is never sent alongside a sibling that may fail first.
fn batches<'a, T>(outputs: &'a [(&StoredMember, T)]) -> Vec<&'a [(&'a StoredMember, T)]> {
    let mut batches = Vec::new();
    let mut start = 0;
    while start < outputs.len() {
        let small =
            |(member, _): &(&StoredMember, T)| (1..=PART_SIZE as u64).contains(&member.size);
        let end = if small(&outputs[start]) {
            start
                + outputs[start..]
                    .iter()
                    .take(PARTS_IN_FLIGHT)
                    .take_while(|output| small(output))
                    .count()
        } else {
            start + 1
        };
        batches.push(&outputs[start..end]);
        start = end;
    }
    batches
}

/// Whether the S3 API names the bound bucket: the staging bucket the copies read, or the
/// completed bucket where readers and cleanup look. A random probe written through the
/// binding must be visible through the S3 API with the same ETag.
async fn same_bucket(api: &S3Store<WorkerHttp<Direct>>, bound: &R2Store, binding: &str) -> bool {
    let mut nonce = [0u8; 16];
    if getrandom::fill(&mut nonce).is_err() {
        return false;
    }
    // The reserved staging prefix never holds a published output.
    let nonce_text: String = nonce.iter().map(|byte| format!("{byte:02x}")).collect();
    let probe = format!("_staging/compose-probe/{nonce_text}");
    let written = bound.0.put(&probe, nonce.to_vec()).execute().await;
    let seen = match &written {
        Ok(_) => api.head(&probe).await.ok().flatten(),
        Err(_) => None,
    };
    // A failed put may have committed, and deleting the same key twice is safe.
    if bound.0.delete(&probe).await.is_err() && bound.0.delete(&probe).await.is_err() {
        worker::console_error!("R2 compose probe cleanup failed in {binding} for {probe}; copying");
        return false;
    }
    let matched =
        matches!((written, seen), (Ok(Some(written)), Some(etag)) if written.etag() == etag);
    if !matched {
        worker::console_warn!("R2 S3 bucket does not match the {binding} binding; copying");
    }
    matched
}

/// Notes whether R2 refused to open the final object, or to abort an upload an
/// earlier attempt journaled, and whether this member's upload was aborted
/// before completion was requested. Then nothing of this member was written,
/// and copying it instead aborts journaled uploads through the binding. Before
/// completing, the member's source volumes must still be the generations
/// (ETag and version) their checksums were matched to, through both the binding
/// and the S3 API the copies read, as R2 cannot make a copy conditional on them.
struct Opening<'a> {
    store: &'a S3Store<WorkerHttp<Direct>>,
    source: &'a S3Store<WorkerHttp<Direct>>,
    staging: &'a R2Store,
    cancel: &'a CancellationToken,
    refused: Cell<bool>,
    began: Cell<bool>,
    aborted: Cell<bool>,
    completing: Cell<bool>,
    sources: RefCell<Vec<(String, (String, String))>>,
}

impl Opening<'_> {
    /// This member's upload was opened and then aborted without completion being requested.
    fn abandoned(&self) -> bool {
        self.began.get() && self.aborted.get() && !self.completing.get()
    }
}

impl MultipartStore for Opening<'_> {
    async fn begin(&self, key: &str) -> nzb_storage::Result<String> {
        let result = self.store.begin(key).await;
        self.refused.set(refused(&result));
        self.began.set(result.is_ok());
        result
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        bytes: &[u8],
    ) -> nzb_storage::Result<String> {
        self.store.upload_part(key, upload_id, number, bytes).await
    }

    async fn complete(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[Part],
    ) -> nzb_storage::Result<()> {
        let sources = self.sources.borrow().clone();
        for (source, generation) in sources {
            if self.cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            let current = self
                .staging
                .0
                .head(&source)
                .await
                .map_err(|error| StorageError::Backend {
                    operation: "head staged volume",
                    message: error.to_string(),
                })?
                .map(|object| (object.etag(), object.version()));
            let copied = self.source.head(&source).await?;
            if current.as_ref() != Some(&generation) || copied.as_ref() != Some(&generation.0) {
                return Err(StorageError::Backend {
                    operation: "check composed sources",
                    message: "a staged volume changed while it was copied".into(),
                });
            }
        }
        if self.cancel.is_cancelled() {
            return Err(StorageError::Cancelled);
        }
        self.completing.set(true);
        self.store.complete(key, upload_id, parts).await
    }

    async fn abort(&self, key: &str, upload_id: &str) -> nzb_storage::Result<()> {
        let result = self.store.abort(key, upload_id).await;
        // Only an upload an earlier attempt journaled can be aborted through the binding
        // instead; this attempt's own upload keeps its error.
        if result.is_err() && !self.began.get() {
            self.refused.set(true);
        }
        if self.began.get() {
            self.aborted.set(result.is_ok());
        }
        result
    }

    async fn put_empty(&self, key: &str) -> nzb_storage::Result<()> {
        let result = self.store.put_empty(key).await;
        self.refused.set(refused(&result));
        result
    }
}

/// A definite rejection, as for revoked or under-scoped credentials. A failed
/// transport or server error may have created the upload, so it is retried.
fn refused<T>(result: &nzb_storage::Result<T>) -> bool {
    matches!(result, Err(StorageError::S3Status { status, .. }) if (400..500).contains(status))
}

/// Composes one member into its final key; the caller runs every member of a
/// batch to its end, so a failure never drops another member's upload before
/// its ID is journaled.
#[allow(
    clippy::too_many_arguments,
    reason = "the source layout, target and journal are independent"
)]
async fn publish_member(
    composer: &Composer,
    target: &Opening<'_>,
    staging: &R2Store,
    layout: &StoredZip,
    member: &StoredMember,
    key: &str,
    // Parts read through the Worker are rare, one per volume boundary; one at a time bounds
    // memory to a single part.
    reading: &futures_util::lock::Mutex<()>,
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
) -> nzb_unpack::Result<()> {
    publish_parts(
        target,
        key,
        member.size,
        PARTS_IN_FLIGHT,
        cancel,
        journal,
        |upload_id, number, offset, length| {
            let upload_id = upload_id.to_owned();
            let pieces = layout.pieces(member.offset + offset, length as u64);
            async move {
                let etag = match pieces.as_slice() {
                    [(volume, start, copied)]
                        if *copied == length as u64
                            && layout.volumes()[*volume].1 > MIN_COPY_SOURCE =>
                    {
                        composer
                            .store
                            .upload_part_copy(
                                key,
                                &upload_id,
                                number,
                                &composer.staging_bucket,
                                &layout.volumes()[*volume].0,
                                *start,
                                *copied,
                            )
                            .await?
                    }
                    _ => {
                        let _reading = reading.lock().await;
                        let mut bytes = Vec::with_capacity(length);
                        for (volume, start, piece) in &pieces {
                            bytes.extend(
                                staging
                                    .read_range(
                                        &layout.volumes()[*volume].0,
                                        *start,
                                        *piece as usize,
                                    )
                                    .await?,
                            );
                        }
                        if bytes.len() != length {
                            return Err(StorageError::SizeMismatch {
                                expected: length as u64,
                                actual: bytes.len() as u64,
                            });
                        }
                        composer
                            .store
                            .upload_part(key, &upload_id, number, &bytes)
                            .await?
                    }
                };
                Ok((etag, ()))
            }
        },
        |_| Ok(()),
    )
    .await?;
    Ok(())
}
