//! Publish ZIP members that are stored without compression by copying their
//! staged byte ranges into final multipart parts in parallel PAR2-service
//! requests, instead of streaming every byte through one decoder.

use nzb_par2::{workers::ServiceExecutor, PartJob};
use nzb_storage::{
    publish_parts, workers::R2Store, CancellationToken, PublicationJournal, StorageError,
};
use nzb_unpack::{StoredMember, StoredZip};

/// The wire format caps each range at 1 MiB. The service can join them before reading.
const SPAN: u64 = 1024 * 1024;
const LARGE_JOB_BYTES: u64 = 1024 * 1024 * 1024;
/// Part requests in flight for small jobs, as for repair part copies.
/// Members are published one at a time, so a failure never drops another
/// member's upload before its ID is journaled.
const PARTS_IN_FLIGHT: usize = 4;
/// Each large publication request pumps through a bounded native buffer.
/// A wider window overlaps R2 waits without holding a full part per request.
const STREAMED_PARTS_IN_FLIGHT: usize = 20;

/// Publish each member to its final key. Every member's CRC-32 is checked
/// against the bytes the parts uploaded before its upload completes.
pub(super) async fn publish(
    destination: &R2Store,
    executor: &ServiceExecutor,
    layout: &StoredZip,
    outputs: &[(&StoredMember, String)],
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
    coalesce_reads: bool,
) -> nzb_unpack::Result<()> {
    for output in outputs {
        publish_member(
            destination,
            executor,
            layout,
            output,
            cancel,
            journal,
            coalesce_reads,
        )
        .await?;
        crate::meter::output(output.0.size);
    }
    Ok(())
}

pub(super) fn coalesce_reads(job_bytes: u64, env: &worker::Env) -> bool {
    job_bytes >= LARGE_JOB_BYTES && !super::compose::switched_on(env)
}

async fn publish_member(
    destination: &R2Store,
    executor: &ServiceExecutor,
    layout: &StoredZip,
    (member, key): &(&StoredMember, String),
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
    coalesce_reads: bool,
) -> nzb_unpack::Result<()> {
    let damaged = std::cell::Cell::new(false);
    let result = publish_parts(
        destination,
        key,
        member.size,
        if coalesce_reads {
            STREAMED_PARTS_IN_FLIGHT
        } else {
            PARTS_IN_FLIGHT
        },
        cancel,
        journal,
        |upload_id, number, offset, length| {
            let job = PartJob::new(
                key.to_owned(),
                upload_id.to_owned(),
                number,
                layout.ranges(member.offset + offset, length as u64, SPAN),
            );
            async move {
                let (etag, crc32) = executor
                    .publish_part(job, coalesce_reads, cancel)
                    .await
                    .map_err(|error| StorageError::Backend {
                        operation: "copy stored ZIP part",
                        message: error.to_string(),
                    })?;
                Ok((etag, (crc32, length as u64)))
            }
        },
        |parts| {
            if nzb_unpack::combine_crc32(&parts) == member.crc32 {
                Ok(())
            } else {
                damaged.set(true);
                Err(StorageError::Backend {
                    operation: "verify stored ZIP member",
                    message: "CRC-32 mismatch".into(),
                })
            }
        },
    )
    .await;
    match result {
        // Reported like a decoder checksum failure.
        Err(_) if damaged.get() => Err(nzb_unpack::Error::Invalid("ZIP member checksum mismatch")),
        result => Ok(result?),
    }
}
