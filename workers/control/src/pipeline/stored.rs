//! Publish ZIP members that are stored without compression by copying their
//! staged byte ranges into final multipart parts in parallel PAR2-service
//! requests, instead of streaming every byte through one decoder.

use nzb_par2::{workers::ServiceExecutor, PartJob};
use nzb_storage::{
    publish_parts, workers::R2Store, CancellationToken, PublicationJournal, StorageError,
};
use nzb_unpack::{StoredMember, StoredZip};

/// The service copies at most 1 MiB per range.
const SPAN: u64 = 1024 * 1024;
/// Part requests in flight, as for repair part copies: below the runtime's
/// six open connections, leaving headroom for the copier's own reads.
/// Members are published one at a time, so a failure never drops another
/// member's upload before its ID is journaled.
const PARTS_IN_FLIGHT: usize = 4;

/// Publish each member to its final key. Every member's CRC-32 is checked
/// against the bytes the parts uploaded before its upload completes.
pub(super) async fn publish(
    destination: &R2Store,
    executor: &ServiceExecutor,
    layout: &StoredZip,
    outputs: &[(&StoredMember, String)],
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
) -> nzb_unpack::Result<()> {
    for (member, key) in outputs {
        publish_member(destination, executor, layout, member, key, cancel, journal).await?;
        crate::meter::output(member.size);
    }
    Ok(())
}

async fn publish_member(
    destination: &R2Store,
    executor: &ServiceExecutor,
    layout: &StoredZip,
    member: &StoredMember,
    key: &str,
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
) -> nzb_unpack::Result<()> {
    let damaged = std::cell::Cell::new(false);
    let result = publish_parts(
        destination,
        key,
        member.size,
        PARTS_IN_FLIGHT,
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
                let (etag, crc32) = executor.publish_part(job, cancel).await.map_err(|error| {
                    StorageError::Backend {
                        operation: "copy stored ZIP part",
                        message: error.to_string(),
                    }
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
