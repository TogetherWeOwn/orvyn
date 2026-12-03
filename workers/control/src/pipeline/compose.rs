//! Publish stored ZIP members to the R2 completed bucket by composing their
//! final multipart objects from staged byte ranges with S3 `UploadPartCopy`,
//! so R2 copies the bytes without the Worker reading them back. A member's
//! CRC-32 is combined from the per-part CRCs recorded while it downloaded;
//! only its unaligned ends, parts that cross a volume boundary and volumes
//! without part CRCs are read.
//!
//! Off unless the `PUBLISH_COMPOSE` Worker secret is `on` and the R2 S3
//! endpoint and credentials are set; otherwise, or when R2 refuses to open a
//! final upload, `stored` copies the ranges.

use std::{cell::Cell, collections::HashMap};

use nzb_storage::{
    publish_parts,
    s3::{AddressingStyle, Credentials, S3Config, S3Store},
    workers::{R2Store, WorkerFetch, WorkerHttp},
    CancellationToken, MultipartStore, Part, PublicationJournal, RangeStore, StorageError,
};
use nzb_unpack::{StoredMember, StoredZip};
use worker::{Env, Headers, Method, Response};

/// Copies in flight per member, the runtime's limit of simultaneous connections.
const PARTS_IN_FLIGHT: usize = 6;

pub(super) struct Composer {
    store: S3Store<WorkerHttp<Direct>>,
    staging_bucket: String,
}

impl Composer {
    /// Returns `None` while the switch is off or the S3 settings are missing or invalid.
    pub(super) fn from_env(env: &Env) -> Option<Self> {
        let value = |name: &str| env.var(name).ok().map(|value| value.to_string());
        if value("PUBLISH_COMPOSE")?.trim() != "on" {
            return None;
        }
        let config = S3Config::new(
            value("R2_S3_ENDPOINT")?.trim(),
            "auto",
            value("BENCHMARK_COMPLETED_BUCKET")?.trim(),
            AddressingStyle::Path,
            Credentials::new(
                value("R2_S3_ACCESS_KEY_ID")?.trim(),
                value("R2_S3_SECRET_ACCESS_KEY")?.trim(),
            ),
        );
        let staging_bucket = value("BENCHMARK_STAGING_BUCKET")?.trim().to_owned();
        match config {
            Ok(config) if !staging_bucket.is_empty() => Some(Self {
                store: S3Store::new(config, WorkerHttp(Direct)),
                staging_bucket,
            }),
            _ => {
                worker::console_warn!("PUBLISH_COMPOSE is on but its R2 S3 settings are invalid");
                None
            }
        }
    }
}

/// Fetches R2's S3 endpoint directly; it is not a user-configured destination.
pub(super) struct Direct;

impl WorkerFetch for Direct {
    async fn send(
        &self,
        url: &str,
        method: Method,
        headers: Headers,
        body: &[u8],
    ) -> worker::Result<Response> {
        crate::outbound::direct(url, method, headers, body).await
    }
}

/// Publish each member to its final key once its CRC-32 matches the catalog.
/// `crcs` maps staged volume keys to the CRC-32 of each `PART_SIZE` slice.
/// Returns how many members were published: fewer than all when R2 refused
/// to open a final object, before anything of it was written, so the caller
/// copies the rest instead.
pub(super) async fn publish(
    composer: &Composer,
    staging: &R2Store,
    layout: &StoredZip,
    crcs: &HashMap<String, Vec<u32>>,
    outputs: &[(&StoredMember, String)],
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
) -> nzb_unpack::Result<usize> {
    let target = Opening {
        store: &composer.store,
        refused: Cell::new(false),
    };
    for (published, (member, key)) in outputs.iter().enumerate() {
        let crc = nzb_unpack::stored_member_crc(
            staging,
            layout,
            member,
            |volume| crcs.get(volume).map(Vec::as_slice),
            cancel,
        )
        .await?;
        if crc != member.crc32 {
            // Reported like a decoder checksum failure, before anything is written.
            return Err(nzb_unpack::Error::Invalid("ZIP member checksum mismatch"));
        }
        match publish_member(
            composer, &target, staging, layout, member, key, cancel, journal,
        )
        .await
        {
            Err(_) if target.refused.get() => {
                worker::console_warn!("R2 refused a composed upload; copying stored members");
                return Ok(published);
            }
            result => result?,
        }
        crate::meter::output(member.size);
    }
    Ok(outputs.len())
}

/// Notes whether R2 refused to open the final object, the only failure that
/// leaves nothing written and lets the member be copied instead.
struct Opening<'a> {
    store: &'a S3Store<WorkerHttp<Direct>>,
    refused: Cell<bool>,
}

impl MultipartStore for Opening<'_> {
    async fn begin(&self, key: &str) -> nzb_storage::Result<String> {
        let result = self.store.begin(key).await;
        self.refused.set(result.is_err());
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
        self.store.complete(key, upload_id, parts).await
    }

    async fn abort(&self, key: &str, upload_id: &str) -> nzb_storage::Result<()> {
        self.store.abort(key, upload_id).await
    }

    async fn put_empty(&self, key: &str) -> nzb_storage::Result<()> {
        let result = self.store.put_empty(key).await;
        self.refused.set(result.is_err());
        result
    }
}

/// Members are published one at a time, so a failure never drops another
/// member's upload before its ID is journaled.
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
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
) -> nzb_unpack::Result<()> {
    // Parts read through the Worker are rare, one per volume boundary; one at a time bounds
    // memory to a single part.
    let reading = futures_util::lock::Mutex::new(());
    let reading = &reading;
    target.refused.set(false);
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
                    [(volume, start, copied)] if *copied == length as u64 => {
                        composer
                            .store
                            .upload_part_copy(
                                key,
                                &upload_id,
                                number,
                                &composer.staging_bucket,
                                &layout.volumes[*volume].0,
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
                                    .read_range(&layout.volumes[*volume].0, *start, *piece as usize)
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
