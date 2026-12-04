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
const PUBLICATION_LANES: usize = 4;
/// Bound the number of outstanding requests across all publication lanes.
const LANED_PARTS_IN_FLIGHT: usize = 20;
const DIRECT_PARTS_IN_FLIGHT: usize = 6;

pub(super) enum Reads {
    Legacy,
    Coalesced(Vec<worker::Stub>),
}

impl Reads {
    pub(super) fn for_job(job_bytes: u64, env: &worker::Env, id: &str) -> worker::Result<Self> {
        if job_bytes < LARGE_JOB_BYTES || super::compose::switched_on(env) {
            return Ok(Self::Legacy);
        }
        let Ok(namespace) = env.durable_object("LANES") else {
            return Ok(Self::Coalesced(Vec::new()));
        };
        let hint = crate::runtime::placement_hint(env);
        let lanes = (0..PUBLICATION_LANES)
            .map(|index| {
                let name = format!("publish/{id}/{index}");
                match hint {
                    Some(hint) => namespace.get_by_name_with_location_hint(&name, hint),
                    None => namespace.get_by_name(&name),
                }
            })
            .collect::<worker::Result<_>>()?;
        Ok(Self::Coalesced(lanes))
    }

    fn in_flight(&self) -> usize {
        match self {
            Self::Legacy => PARTS_IN_FLIGHT,
            Self::Coalesced(lanes) if lanes.is_empty() => DIRECT_PARTS_IN_FLIGHT,
            Self::Coalesced(_) => LANED_PARTS_IN_FLIGHT,
        }
    }

    fn lane(&self, number: u16) -> Option<&worker::Stub> {
        match self {
            Self::Coalesced(lanes) if !lanes.is_empty() => {
                Some(&lanes[(usize::from(number) - 1) % lanes.len()])
            }
            _ => None,
        }
    }
}

/// Publish each member to its final key. Every member's CRC-32 is checked
/// against the bytes the parts uploaded before its upload completes.
pub(super) async fn publish(
    destination: &R2Store,
    executor: &ServiceExecutor,
    layout: &StoredZip,
    outputs: &[(&StoredMember, String)],
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
    reads: Reads,
) -> nzb_unpack::Result<()> {
    for output in outputs {
        publish_member(
            destination,
            executor,
            layout,
            output,
            cancel,
            journal,
            &reads,
        )
        .await?;
        crate::meter::output(output.0.size);
    }
    Ok(())
}

async fn publish_member(
    destination: &R2Store,
    executor: &ServiceExecutor,
    layout: &StoredZip,
    (member, key): &(&StoredMember, String),
    cancel: &CancellationToken,
    journal: &impl PublicationJournal,
    reads: &Reads,
) -> nzb_unpack::Result<()> {
    let damaged = std::cell::Cell::new(false);
    let result = publish_parts(
        destination,
        key,
        member.size,
        reads.in_flight(),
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
                    .publish_part(
                        job,
                        matches!(reads, Reads::Coalesced(_)),
                        cancel,
                        reads.lane(number),
                    )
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
