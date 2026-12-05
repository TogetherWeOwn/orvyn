use std::{
    collections::BTreeMap,
    pin::{pin, Pin},
};

use futures_util::{
    future::{select, Either},
    stream, Stream, StreamExt, TryStreamExt,
};
use md5::{digest::common::hazmat::SerializableState, Digest as _, Md5};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact, StorageError};
use serde::{Deserialize, Serialize};

use crate::{
    repair::{Span, MAX_PART_RANGES},
    BlockStatus, Digest, Error, FileStatus, RecoverySet, Result, SliceChecksum, Verification,
};

pub(crate) const STRIPE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_BLOCK_BYTES: u64 = 512 * 1024 * 1024;
const MAX_CHECKSUMS: usize = 256;
const FIRST_BYTES: u64 = 16 * 1024;
/// Block checks in flight beside the whole-file hash chain.
const IN_FLIGHT: usize = 5;
/// Block-check bodies buffered per request: 8 MiB in flight.
const BLOCK_READ_BYTES: u64 = 4 * 1024 * 1024;
const BLOCK_READS_IN_FLIGHT: usize = 2;
/// Open the next R2 responses while the current bodies transfer.
const BLOCK_OPENS_IN_FLIGHT: usize = 4;
/// Whole-file MD5 bytes per chained request. Each hop is a serial round trip,
/// so the chain takes few long hops. Each 2 MiB read spends most of its time
/// waiting for its first byte, so hops read larger ranges, up to the
/// runtime's six open connections per invocation: 24 MiB in flight.
const HASH_BYTES: u64 = 4 * STRIPE_BYTES;
const HASH_READ_BYTES: u64 = 4 * 1024 * 1024;
const HASH_READS_IN_FLIGHT: usize = 6;
const ZEROES: [u8; 8192] = [0; 8192];

/// A bounded R2 verification request. Whole-file MD5 checkpoints preserve
/// hash order. Independent PAR2 checksums can be computed in any order.
#[derive(Serialize, Deserialize)]
pub enum VerificationJob {
    Blocks {
        key: String,
        length: u64,
        available: u64,
        first: u64,
        block_size: u64,
        checksums: Vec<SliceChecksum>,
    },
    Hash {
        key: String,
        length: u64,
        offset: u64,
        state: Option<Vec<u8>>,
        /// Bytes to hash, a multiple of the stripe size. Older services ignore
        /// it and hash one stripe; the reply's `end` tells the caller which.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bytes: Option<u64>,
        /// Where the hashed bytes are staged, in file order from `offset`,
        /// when they are not `key` itself: the ranges a repaired file is
        /// assembled from.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        spans: Vec<Span>,
    },
}

#[derive(Serialize, Deserialize)]
pub enum VerificationReply {
    Blocks(Vec<BlockStatus>),
    Hash {
        state: Vec<u8>,
        digest: Digest,
        prefix: Option<Digest>,
        /// Where the next checkpoint starts; absent from older services, which
        /// always hash one stripe.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end: Option<u64>,
        /// CRC-32 of the bytes hashed by a request with spans; absent from
        /// services that ignore spans.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        crc32: Option<u32>,
    },
}

#[allow(async_fn_in_trait, reason = "Worker RPC futures are isolate-local")]
pub trait VerificationExecutor {
    async fn verify(
        &self,
        job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply>;
}

/// Hashes collected from an entire file before it was committed to staging.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct DownloadDigest {
    pub full: Digest,
    pub prefix: Digest,
}

impl VerificationJob {
    pub async fn execute(
        &self,
        store: &impl RangeStore,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
        let key = match self {
            Self::Blocks { key, .. } | Self::Hash { key, .. } => key,
        };
        if !key.starts_with("_staging/") || key.len() > 1024 {
            return Err(Error::Invalid("verification object key"));
        }
        match self {
            Self::Blocks {
                length,
                available,
                first,
                block_size,
                checksums,
                ..
            } => {
                if !(1..=MAX_BLOCK_BYTES).contains(block_size)
                    || *length >= 1 << 53
                    || checksums.is_empty()
                    || checksums.len() > MAX_CHECKSUMS
                    || (checksums.len() > 1
                        && block_size.saturating_mul(checksums.len() as u64) > STRIPE_BYTES)
                {
                    return Err(Error::Invalid("verification stripe layout"));
                }
                let mut result = Vec::with_capacity(checksums.len());
                // Read ahead through the blocks that are fully staged.
                let start = first.saturating_mul(*block_size);
                let stop = (0..checksums.len() as u64)
                    .filter_map(|index| {
                        let offset = first.checked_add(index)?.checked_mul(*block_size)?;
                        let end = offset.saturating_add(*block_size).min(*length);
                        (offset < *length && end <= *available).then_some(end)
                    })
                    .max()
                    .unwrap_or(start);
                let mut reader = StripeReader::blocks(store, key, start, stop);
                for (index, expected) in checksums.iter().enumerate() {
                    let offset = first
                        .checked_add(index as u64)
                        .and_then(|index| index.checked_mul(*block_size))
                        .filter(|offset| *offset < *length)
                        .ok_or(Error::Invalid("verification block offset"))?;
                    let end = offset.saturating_add(*block_size).min(*length);
                    if offset >= *available {
                        result.push(BlockStatus::Missing);
                        continue;
                    }
                    if end > *available {
                        result.push(BlockStatus::Damaged);
                        continue;
                    }
                    let mut md5 = Md5::new();
                    let mut crc = crc32fast::Hasher::new();
                    let mut position = offset;
                    while position < end {
                        check_cancel(cancel)?;
                        let bytes = reader.at(position, end).await?;
                        md5.update(bytes);
                        crc.update(bytes);
                        position += bytes.len() as u64;
                    }
                    let mut padding = *block_size - (end - offset);
                    while padding > 0 {
                        check_cancel(cancel)?;
                        let count = padding.min(ZEROES.len() as u64) as usize;
                        md5.update(&ZEROES[..count]);
                        crc.update(&ZEROES[..count]);
                        padding -= count as u64;
                    }
                    result.push(
                        if md5.finalize()[..] == expected.md5 && crc.finalize() == expected.crc32 {
                            BlockStatus::Verified
                        } else {
                            BlockStatus::Damaged
                        },
                    );
                }
                Ok(VerificationReply::Blocks(result))
            }
            Self::Hash {
                key,
                length,
                offset,
                state,
                bytes,
                spans,
            } => {
                let span = bytes.unwrap_or(STRIPE_BYTES);
                if *offset > *length
                    || *length >= 1 << 53
                    || !offset.is_multiple_of(STRIPE_BYTES)
                    || !(STRIPE_BYTES..=HASH_BYTES).contains(&span)
                    || !span.is_multiple_of(STRIPE_BYTES)
                    || state.is_none() != (*offset == 0)
                {
                    return Err(Error::Invalid("verification hash checkpoint"));
                }
                let mut hash = if let Some(state) = state {
                    let state = state
                        .as_slice()
                        .try_into()
                        .map_err(|_| Error::Invalid("verification hash state"))?;
                    Md5::deserialize(state)
                        .map_err(|_| Error::Invalid("verification hash state"))?
                } else {
                    Md5::new()
                };
                let mut prefix = Md5::new();
                let mut crc = (!spans.is_empty()).then(crc32fast::Hasher::new);
                let end = offset.saturating_add(span).min(*length);
                let layout = if spans.is_empty() {
                    vec![(key.as_str(), *offset, end - offset)]
                } else {
                    let staged = spans.iter().try_fold(0u64, |total, span| {
                        (span.key.starts_with("_staging/")
                            && span.key.len() <= 1024
                            && span.length != 0
                            && span
                                .offset
                                .checked_add(span.length as u64)
                                .is_some_and(|end| end < 1 << 53))
                        .then(|| total.checked_add(span.length as u64))
                        .flatten()
                    });
                    if spans.len() > MAX_PART_RANGES || staged != Some(end - offset) {
                        return Err(Error::Invalid("verification hash spans"));
                    }
                    spans
                        .iter()
                        .map(|span| (span.key.as_str(), span.offset, span.length as u64))
                        .collect()
                };
                let mut reader = StripeReader::over(
                    store,
                    *offset,
                    layout,
                    (HASH_READ_BYTES, HASH_READS_IN_FLIGHT),
                );
                let mut position = *offset;
                while position < end {
                    check_cancel(cancel)?;
                    let bytes = reader.at(position, end).await?;
                    let prefix_bytes =
                        FIRST_BYTES.saturating_sub(position).min(bytes.len() as u64) as usize;
                    prefix.update(&bytes[..prefix_bytes]);
                    hash.update(bytes);
                    if let Some(crc) = &mut crc {
                        crc.update(bytes);
                    }
                    position += bytes.len() as u64;
                }
                Ok(VerificationReply::Hash {
                    state: hash.serialize().to_vec(),
                    digest: hash.finalize().into(),
                    prefix: (*offset == 0).then(|| prefix.finalize().into()),
                    end: Some(end),
                    crc32: crc.map(crc32fast::Hasher::finalize),
                })
            }
        }
    }
}

type Chunks<'a> = Pin<Box<dyn Stream<Item = Result<(u64, Vec<u8>)>> + 'a>>;

/// Ordered reads of `[start, stop)` with several ranges in flight, so hashing
/// overlaps the next reads. Positions must be requested in increasing order.
struct StripeReader<'a> {
    chunks: Chunks<'a>,
    position: u64,
    data: Vec<u8>,
}

impl<'a> StripeReader<'a> {
    fn blocks<S: RangeStore>(store: &'a S, key: &'a str, start: u64, stop: u64) -> Self {
        let offsets = (start..stop).step_by(BLOCK_READ_BYTES as usize);
        let chunks = stream::iter(offsets)
            .map(move |offset| async move {
                let length = (stop - offset).min(BLOCK_READ_BYTES) as usize;
                let body = store.prepare_range(key, offset, length).await;
                (offset, length, body)
            })
            .buffered(BLOCK_OPENS_IN_FLIGHT)
            .map(|(offset, length, body)| async move {
                let bytes = body?.await?;
                if bytes.len() != length {
                    return Err(Error::Invalid("short verification stripe range"));
                }
                Ok((offset, bytes))
            })
            .buffered(BLOCK_READS_IN_FLIGHT);
        Self {
            chunks: Box::pin(chunks),
            position: start,
            data: Vec::new(),
        }
    }

    /// Read consecutive file bytes from `start`, laid out as `(key, offset,
    /// length)` ranges of staged objects.
    fn over<S: RangeStore>(
        store: &'a S,
        start: u64,
        layout: Vec<(&'a str, u64, u64)>,
        (read_bytes, in_flight): (u64, usize),
    ) -> Self {
        let reads = layout
            .into_iter()
            .scan(start, move |position, (key, offset, length)| {
                let first = *position;
                *position += length;
                Some((0..length).step_by(read_bytes as usize).map(move |skip| {
                    let bytes = (length - skip).min(read_bytes) as usize;
                    (first + skip, key, offset + skip, bytes)
                }))
            })
            .flatten();
        let chunks = stream::iter(reads)
            .map(move |(position, key, offset, length)| async move {
                let bytes = store.read_range(key, offset, length).await?;
                if bytes.len() != length {
                    return Err(Error::Invalid("short verification stripe range"));
                }
                Ok((position, bytes))
            })
            .buffered(in_flight);
        Self {
            chunks: Box::pin(chunks),
            position: start,
            data: Vec::new(),
        }
    }

    async fn at(&mut self, position: u64, end: u64) -> Result<&[u8]> {
        while position < self.position || position - self.position >= self.data.len() as u64 {
            // Release the exhausted chunk before waiting for the next one.
            self.data = Vec::new();
            let Some(chunk) = self.chunks.next().await else {
                return Err(Error::Invalid("verification read past its stripe"));
            };
            let (offset, data) = chunk?;
            if position < offset {
                return Err(Error::Invalid("verification read out of order"));
            }
            (self.position, self.data) = (offset, data);
        }
        let start = (position - self.position) as usize;
        let count = (end - position).min((self.data.len() - start) as u64) as usize;
        Ok(&self.data[start..start + count])
    }
}

fn check_cancel(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        Err(StorageError::Cancelled.into())
    } else {
        Ok(())
    }
}

impl RecoverySet<'_> {
    /// Verify checksum blocks across independent byte stripes in parallel. The
    /// full-file digest is chained in bounded Worker requests, preserving MD5
    /// order and the same completeness criterion as the local verifier.
    pub async fn verify_parallel<'a>(
        &'a self,
        executor: &impl VerificationExecutor,
        mut artifact_for: impl FnMut(&[u8]) -> Option<&'a StagedArtifact>,
        cancel: &CancellationToken,
    ) -> Result<Verification<'a>> {
        self.verify_parallel_with_digests(
            executor,
            |name| artifact_for(name).map(|artifact| (artifact, None)),
            cancel,
        )
        .await
    }

    pub async fn verify_parallel_with_digests<'a>(
        &'a self,
        executor: &impl VerificationExecutor,
        input_for: impl FnMut(&[u8]) -> Option<(&'a StagedArtifact, Option<&'a DownloadDigest>)>,
        cancel: &CancellationToken,
    ) -> Result<Verification<'a>> {
        self.verify_parallel_reusing(executor, input_for, &[], cancel)
            .await
    }

    /// Like [Self::verify_parallel_with_digests], reusing the results of an
    /// earlier pass, from [Verification::checked], for the same staged bytes
    /// and the same PAR2 description.
    pub async fn verify_parallel_reusing<'a>(
        &'a self,
        executor: &impl VerificationExecutor,
        mut input_for: impl FnMut(&[u8]) -> Option<(&'a StagedArtifact, Option<&'a DownloadDigest>)>,
        checked: &[CheckedFile],
        cancel: &CancellationToken,
    ) -> Result<Verification<'a>> {
        let checked: BTreeMap<_, _> = checked
            .iter()
            .map(|file| ((file.key.as_str(), file.bytes, file.description), file))
            .collect();
        let mut statuses = Vec::with_capacity(self.files().len());
        for (index, file) in self.files().iter().enumerate() {
            check_cancel(cancel)?;
            let checksums = self.checksums(index);
            let Some((source, digest)) = input_for(&file.name) else {
                statuses.push(FileStatus {
                    artifact: None,
                    complete: false,
                    blocks: vec![BlockStatus::Missing; checksums.len()],
                    read: false,
                });
                continue;
            };
            if source.bytes() == file.length
                && digest.is_some_and(|digest| {
                    digest.full == file.md5 && digest.prefix == file.first_16k_md5
                })
            {
                statuses.push(FileStatus {
                    artifact: Some(source),
                    complete: true,
                    blocks: vec![BlockStatus::Verified; checksums.len()],
                    read: false,
                });
                continue;
            }
            let description = self.description(index);
            if let Some(known) = checked
                .get(&(source.key(), source.bytes(), description))
                .and_then(|known| known.blocks(checksums.len()))
            {
                statuses.push(FileStatus {
                    artifact: Some(source),
                    complete: known.0,
                    blocks: known.1,
                    read: true,
                });
                continue;
            }
            let batch = ((STRIPE_BYTES / self.block_size()) as usize).clamp(1, MAX_CHECKSUMS);
            let blocks = stream::iter(checksums.chunks(batch).enumerate())
                .map(|(index, checksums)| async move {
                    let job = VerificationJob::Blocks {
                        key: source.key().into(),
                        length: file.length,
                        available: source.bytes(),
                        first: (index * batch) as u64,
                        block_size: self.block_size(),
                        checksums: checksums.to_vec(),
                    };
                    match executor.verify(job, cancel).await? {
                        VerificationReply::Blocks(blocks) if blocks.len() == checksums.len() => {
                            Ok(blocks)
                        }
                        _ => Err(Error::Invalid("verification checksum response")),
                    }
                })
                .buffered(IN_FLIGHT)
                .try_concat();
            // The ordered whole-file hash runs beside the block checks. As in
            // local verification, the file digests alone decide completeness;
            // block results only plan repair. Results are read in a fixed
            // order, whichever request finishes first.
            // A download digest is the MD5 of these staged bytes. It did not
            // match above, so the file is already known to be incomplete.
            let hash = async {
                Ok::<_, Error>(
                    source.bytes() == file.length
                        && digest.is_none()
                        && verify_hash(executor, source, file, cancel).await?,
                )
            };
            // A block error wins and stops the chain; otherwise the hash decides.
            let (blocks, complete): (Vec<_>, _) = match select(pin!(blocks), pin!(hash)).await {
                Either::Left((blocks, hash)) => (blocks?, hash.await?),
                Either::Right((complete, blocks)) => (blocks.await?, complete?),
            };
            statuses.push(FileStatus {
                artifact: Some(source),
                complete,
                blocks,
                read: true,
            });
        }
        Ok(Verification {
            set: self,
            files: statuses,
        })
    }
}

impl RecoverySet<'_> {
    fn checksums(&self, index: usize) -> &[SliceChecksum] {
        if index < self.recoverable_files() {
            &self.files()[index].slices
        } else {
            &[]
        }
    }

    /// Everything a verification result of file `index` depends on.
    fn description(&self, index: usize) -> Digest {
        let file = &self.files()[index];
        let checksums = self.checksums(index);
        let mut md5 = Md5::new();
        md5.update(self.id());
        md5.update(file.id);
        md5.update((file.name.len() as u64).to_le_bytes());
        md5.update(&file.name);
        md5.update(file.length.to_le_bytes());
        md5.update(file.md5);
        md5.update(file.first_16k_md5);
        md5.update(self.block_size().to_le_bytes());
        md5.update((checksums.len() as u64).to_le_bytes());
        for checksum in checksums {
            md5.update(checksum.md5);
            md5.update(checksum.crc32.to_le_bytes());
        }
        md5.finalize().into()
    }
}

/// The verification result of one staged file. Staged objects are immutable,
/// so a later pass over the same key, length and PAR2 description reuses it.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct CheckedFile {
    key: String,
    bytes: u64,
    description: Digest,
    complete: bool,
    /// Blocks that did not verify; every other block did.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    failed: Vec<(u32, BlockStatus)>,
}

impl CheckedFile {
    /// The staged object this result describes.
    pub fn key(&self) -> &str {
        &self.key
    }

    fn blocks(&self, count: usize) -> Option<(bool, Vec<BlockStatus>)> {
        let mut blocks = vec![BlockStatus::Verified; count];
        for &(index, status) in &self.failed {
            let block = blocks.get_mut(index as usize)?;
            if status == BlockStatus::Verified || *block != BlockStatus::Verified {
                return None;
            }
            *block = status;
        }
        // A complete file has no failed blocks.
        (!self.complete || self.failed.is_empty()).then_some((self.complete, blocks))
    }
}

impl Verification<'_> {
    /// Results to pass to [RecoverySet::verify_parallel_reusing] in a later
    /// pass over the same staged files, for the files whose staged bytes
    /// were read. Download digests settle the others without a read.
    pub fn checked(&self) -> Vec<CheckedFile> {
        self.files
            .iter()
            .enumerate()
            .filter(|(_, file)| file.read)
            .filter_map(|(index, file)| {
                let artifact = file.artifact?;
                Some(CheckedFile {
                    key: artifact.key().to_owned(),
                    bytes: artifact.bytes(),
                    description: self.set.description(index),
                    complete: file.complete,
                    failed: file
                        .blocks
                        .iter()
                        .enumerate()
                        .filter(|&(_, &block)| block != BlockStatus::Verified)
                        .map(|(index, &block)| (index as u32, block))
                        .collect(),
                })
            })
            .collect()
    }
}

pub(crate) async fn verify_hash(
    executor: &impl VerificationExecutor,
    source: &StagedArtifact,
    file: &crate::File,
    cancel: &CancellationToken,
) -> Result<bool> {
    Ok(
        hash_chain(executor, source.key(), file, |_, _| Vec::new(), cancel)
            .await?
            .matches,
    )
}

/// A whole-file hash: whether it matched the PAR2 file digests and, for a
/// laid-out file, the CRC-32 of the bytes read. A service that ignores spans
/// leaves the CRC absent, and then the match says nothing.
pub(crate) struct HashChain {
    pub(crate) matches: bool,
    pub(crate) crc32: Option<u32>,
}

/// Chain the whole-file MD5 of `file` through bounded requests. The bytes
/// are `key` itself unless `spans_for(start, end)` lays out where each hop's
/// file range `[start, end)` is staged.
pub(crate) async fn hash_chain(
    executor: &impl VerificationExecutor,
    key: &str,
    file: &crate::File,
    spans_for: impl Fn(u64, u64) -> Vec<Span>,
    cancel: &CancellationToken,
) -> Result<HashChain> {
    if file.length == 0 {
        let empty: Digest = Md5::new().finalize().into();
        return Ok(HashChain {
            matches: file.md5 == empty && file.first_16k_md5 == empty,
            crc32: Some(0),
        });
    }
    let mut state = None;
    let mut offset = 0u64;
    let mut total = crc32fast::Hasher::new();
    loop {
        check_cancel(cancel)?;
        let stop = offset.saturating_add(HASH_BYTES).min(file.length);
        let spans = spans_for(offset, stop);
        let layout = !spans.is_empty();
        let job = VerificationJob::Hash {
            key: key.into(),
            length: file.length,
            offset,
            state,
            bytes: Some(HASH_BYTES),
            spans,
        };
        let VerificationReply::Hash {
            state: next,
            digest,
            prefix,
            end,
            crc32,
        } = executor.verify(job, cancel).await?
        else {
            return Err(Error::Invalid("verification hash response"));
        };
        if layout {
            let Some(crc32) = crc32 else {
                return Ok(HashChain {
                    matches: false,
                    crc32: None,
                });
            };
            total.combine(&crc32fast::Hasher::new_with_initial_len(
                crc32,
                stop - offset,
            ));
        }
        let crc32 = layout.then(|| total.clone().finalize());
        if offset == 0 && prefix != Some(file.first_16k_md5) {
            return Ok(HashChain {
                matches: false,
                crc32,
            });
        }
        // A service from before multi-stripe hops hashes one stripe and
        // reports no end. It also ignores spans, so laid-out hops need the
        // end they asked for.
        offset = match end {
            None if !layout => offset + STRIPE_BYTES,
            Some(end) if layout && end != stop => {
                return Err(Error::Invalid("verification hash checkpoint"));
            }
            Some(end)
                if end > offset
                    && end <= offset + HASH_BYTES
                    && (end == file.length || end.is_multiple_of(STRIPE_BYTES)) =>
            {
                end
            }
            _ => return Err(Error::Invalid("verification hash checkpoint")),
        };
        if offset >= file.length {
            return Ok(HashChain {
                matches: digest == file.md5,
                crc32,
            });
        }
        state = Some(next);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        future::poll_fn,
        task::Poll,
    };

    use super::*;

    #[derive(Default)]
    struct BlockRanges {
        reads: RefCell<Vec<(u64, usize)>>,
        pending: Cell<usize>,
        peak: Cell<usize>,
    }

    impl RangeStore for BlockRanges {
        async fn read_range(
            &self,
            _: &str,
            offset: u64,
            length: usize,
        ) -> nzb_storage::Result<Vec<u8>> {
            self.reads.borrow_mut().push((offset, length));
            self.pending.set(self.pending.get() + length);
            self.peak.set(self.peak.get().max(self.pending.get()));
            let mut polled = false;
            poll_fn(|cx| {
                if std::mem::replace(&mut polled, true) {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            self.pending.set(self.pending.get() - length);
            Ok(vec![0; length])
        }
    }

    #[test]
    fn block_checks_coalesce_reads_across_checksum_boundaries() {
        let block_size = (3 << 20) + 4;
        let zero_block = vec![0; block_size as usize];
        let good = SliceChecksum {
            md5: Md5::digest(&zero_block).into(),
            crc32: crc32fast::hash(&zero_block),
        };
        let bad = SliceChecksum {
            md5: [1; 16],
            crc32: good.crc32,
        };
        let store = BlockRanges::default();
        let reply = futures_executor::block_on(
            VerificationJob::Blocks {
                key: "_staging/fixture/file".to_owned(),
                length: 5 * block_size,
                available: 3 * block_size + 1,
                first: 0,
                block_size,
                checksums: vec![good, bad, good, good, good],
            }
            .execute(&store, &CancellationToken::new()),
        )
        .unwrap();
        let VerificationReply::Blocks(blocks) = reply else {
            panic!("expected block verdicts");
        };
        assert_eq!(
            blocks,
            [
                BlockStatus::Verified,
                BlockStatus::Damaged,
                BlockStatus::Verified,
                BlockStatus::Damaged,
                BlockStatus::Missing,
            ]
        );
        assert_eq!(
            *store.reads.borrow(),
            [(0, 4 << 20), (4 << 20, 4 << 20), (8 << 20, (1 << 20) + 12)]
        );
        assert_eq!(store.peak.get(), 8 << 20);
    }

    struct Fixture;

    impl RangeStore for Fixture {
        async fn read_range(
            &self,
            _: &str,
            offset: u64,
            length: usize,
        ) -> nzb_storage::Result<Vec<u8>> {
            Ok(vec![u8::from(offset >= STRIPE_BYTES); length])
        }
    }

    struct Unreachable;

    impl VerificationExecutor for Unreachable {
        async fn verify(
            &self,
            _: VerificationJob,
            _: &CancellationToken,
        ) -> Result<VerificationReply> {
            Err(Error::Invalid("unexpected request"))
        }
    }

    #[test]
    fn an_empty_file_hashes_without_a_request() {
        let empty: Digest = Md5::new().finalize().into();
        let file = |md5| crate::File {
            id: [0; 16],
            name: b"empty".to_vec(),
            length: 0,
            md5,
            first_16k_md5: empty,
            slices: Vec::new(),
        };
        let cancel = CancellationToken::new();
        for (md5, matches) in [(empty, true), ([1; 16], false)] {
            let chain = futures_executor::block_on(hash_chain(
                &Unreachable,
                "_staging/fixture/empty",
                &file(md5),
                |_, _| Vec::new(),
                &cancel,
            ))
            .unwrap();
            assert_eq!(chain.matches, matches);
        }
    }

    #[test]
    fn full_file_hash_resumes_from_a_stripe_checkpoint() {
        futures_executor::block_on(async {
            let key = "_staging/fixture/file".to_owned();
            let length = STRIPE_BYTES + 11;
            let cancel = CancellationToken::new();
            let result = VerificationJob::Hash {
                key: key.clone(),
                length,
                offset: 0,
                state: None,
                bytes: None,
                spans: Vec::new(),
            }
            .execute(&Fixture, &cancel)
            .await
            .unwrap();
            let VerificationReply::Hash {
                state, prefix, end, ..
            } = result
            else {
                panic!("expected an MD5 checkpoint");
            };
            assert_eq!(end, Some(STRIPE_BYTES));
            assert_eq!(prefix, Some(Md5::digest([0; FIRST_BYTES as usize]).into()));
            let result = VerificationJob::Hash {
                key,
                length,
                offset: STRIPE_BYTES,
                state: Some(state),
                bytes: None,
                spans: Vec::new(),
            }
            .execute(&Fixture, &cancel)
            .await
            .unwrap();
            let VerificationReply::Hash { digest, prefix, .. } = result else {
                panic!("expected the final digest");
            };
            let mut expected = Md5::new();
            for _ in 0..STRIPE_BYTES / ZEROES.len() as u64 {
                expected.update(ZEROES);
            }
            expected.update([1; 11]);
            assert_eq!(digest, <Digest>::from(expected.finalize()));
            assert_eq!(prefix, None);
        });
    }
}
