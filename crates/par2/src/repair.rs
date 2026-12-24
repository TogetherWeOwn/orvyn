use std::{cell::RefCell, ops::Range};

use futures_util::{
    future::{select, try_join_all, Either},
    stream, Stream, StreamExt,
};
use md5::{Digest, Md5};
use nzb_storage::{
    CancellationToken, CleanupJournal, MultipartStore, RangeStore, StagedArtifact, StagingJob,
    StagingStore, StorageError, PART_SIZE,
};
use serde::{Deserialize, Serialize};

use crate::gf::{Planes, POLYNOMIAL};
use crate::packets::{Claim, MAGIC, RECOVERY};
use crate::{
    verify_stripes::{hash_chain, verify_hash, HashChain},
    BlockStatus, Error, Result, Verification, VerificationExecutor, VerificationJob,
    VerificationReply,
};

const FIELD_ORDER: u32 = 65_535;
const MAX_MISSING: usize = 1024;
const TERMS_PER_JOB: usize = 128;
/// Requests one invocation keeps open, below the runtime's six connections.
/// Concurrent repair requests can share one 128 MB isolate, so each request
/// stays near 20 MiB: at most 4 MiB of stripe output or an 8 MiB part, plus
/// its reads in flight.
const IN_FLIGHT: usize = 4;
const OUTPUTS_PER_JOB: usize = 32;
const MIN_STRIPE_BYTES: usize = 64 * 1024;
const MAX_STRIPE_BYTES: usize = 1024 * 1024;
const STRIPE_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_RESPONSE_BYTES: usize = 256 * 1024 * OUTPUTS_PER_JOB;
/// The packet header of a recovery slice, and its exponent.
const SLICE_HEADER: u64 = 64 + 4;
/// The fewest bytes other than zero that identify a recovery slice.
const MIN_PROOF: usize = 16;
const REPAIR_PART_BYTES: u64 = 8 * 1024 * 1024;
const MAX_PARTS: u64 = 10_000;
const MAX_PART_REQUEST: usize = 512 * 1024;
pub(crate) const MAX_PART_RANGES: usize = 2048;
const ZEROES: [u8; 8192] = [0; 8192];

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Term {
    key: String,
    offset: u64,
    bytes: usize,
    factors: Vec<u16>,
}

#[derive(Clone, Copy)]
struct ReadRange<'a> {
    key: &'a str,
    offset: u64,
    length: usize,
}

impl ReadRange<'_> {
    fn extend(&mut self, next: Self) -> bool {
        if self.key != next.key
            || self.offset.checked_add(self.length as u64) != Some(next.offset)
            || next.length > MAX_STRIPE_BYTES - self.length
        {
            return false;
        }
        self.length += next.length;
        true
    }

    async fn read(self, store: &impl RangeStore, cancel: &CancellationToken) -> Result<Vec<u8>> {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let bytes = store.read_range(self.key, self.offset, self.length).await?;
        if bytes.len() != self.length {
            return Err(Error::Invalid("short repair input range"));
        }
        Ok(bytes)
    }
}

impl Term {
    fn range(&self) -> ReadRange<'_> {
        ReadRange {
            key: &self.key,
            offset: self.offset,
            length: self.bytes,
        }
    }
}

/// Linear combinations over an independent byte range. Each input is read
/// once and contributes to every requested output in this stripe. The result
/// concatenates the equal-width outputs in request order.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StripeJob {
    length: usize,
    outputs: usize,
    terms: Vec<Term>,
}

impl StripeJob {
    pub async fn execute(
        &self,
        store: &impl RangeStore,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        if self.length == 0
            || self.length > MAX_STRIPE_BYTES
            || !self.length.is_multiple_of(2)
            || !(1..=OUTPUTS_PER_JOB).contains(&self.outputs)
            || self.length * self.outputs > MAX_RESPONSE_BYTES
            || self.terms.len() > TERMS_PER_JOB
        {
            return Err(Error::Invalid("repair stripe layout"));
        }
        for term in &self.terms {
            if term.bytes == 0
                || term.bytes > self.length
                || !term.key.starts_with("_staging/")
                || term.key.len() > 1024
                || term.factors.len() != self.outputs
            {
                return Err(Error::Invalid("repair stripe input"));
            }
        }

        let mut batches = Vec::new();
        let mut terms = self.terms.as_slice();
        while let Some((first, rest)) = terms.split_first() {
            let mut range = first.range();
            let mut count = 1;
            for term in rest {
                if !range.extend(term.range()) {
                    break;
                }
                count += 1;
            }
            let (batch, remaining) = terms.split_at(count);
            batches.push((range, batch));
            terms = remaining;
        }
        let mut sums: Vec<_> = (0..self.outputs)
            .map(|_| Planes::zeroed(self.length))
            .collect();
        let mut scratch = Planes::zeroed(self.length);
        let reads = stream::iter(batches)
            .map(|(range, batch)| async move {
                Ok::<_, Error>((range.read(store, cancel).await?, batch))
            })
            .buffer_unordered(IN_FLIGHT);
        let mut reads = std::pin::pin!(reads);
        while let Some(read) = reads.next().await {
            let (data, batch) = read?;
            let mut data = data.as_slice();
            for term in batch {
                let (input, rest) = data.split_at(term.bytes);
                let input = scratch.load(input);
                for (sum, &factor) in sums.iter_mut().zip(&term.factors) {
                    sum.mul_add(input, factor);
                }
                data = rest;
            }
        }
        let mut output = vec![0; self.length * self.outputs];
        for (part, sum) in output.chunks_exact_mut(self.length).zip(&sums) {
            sum.join(part);
        }
        Ok(output)
    }
}

/// One part of a multipart staging upload, concatenated from staged ranges.
/// Any Worker bound to the same bucket can upload it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartJob {
    pub(crate) key: String,
    pub(crate) upload_id: String,
    pub(crate) number: u16,
    pub(crate) ranges: Vec<Span>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) coalesce_reads: bool,
}

fn staged_key(key: &str) -> bool {
    key.starts_with("_staging/") && key.len() <= 1024
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Span {
    pub(crate) key: String,
    pub(crate) offset: u64,
    pub(crate) length: usize,
}

impl PartJob {
    /// A part concatenated from `(staged key, offset, length)` ranges of at
    /// most 1 MiB each.
    pub fn new(
        key: String,
        upload_id: String,
        number: u16,
        ranges: impl IntoIterator<Item = (String, u64, usize)>,
    ) -> Self {
        Self {
            key,
            upload_id,
            number,
            ranges: ranges
                .into_iter()
                .map(|(key, offset, length)| Span {
                    key,
                    offset,
                    length,
                })
                .collect(),
            coalesce_reads: false,
        }
    }

    pub(crate) fn validate(&self) -> Result<usize> {
        self.validate_target(staged_key)
    }

    #[cfg_attr(
        not(target_arch = "wasm32"),
        allow(dead_code, reason = "only the Worker route publishes parts")
    )]
    pub(crate) fn validate_published(&self) -> Result<usize> {
        self.validate_target(|key| {
            !key.is_empty() && !key.starts_with("_staging/") && key.len() <= 1024
        })
    }

    #[cfg(any(target_arch = "wasm32", test))]
    pub(crate) fn coalesce_published_ranges(&mut self) {
        let mut merged: Vec<Span> = Vec::new();
        for span in std::mem::take(&mut self.ranges) {
            if let Some(last) = merged.last_mut() {
                if last.key == span.key && last.offset + last.length as u64 == span.offset {
                    last.length += span.length;
                    continue;
                }
            }
            merged.push(span);
        }
        self.ranges = merged;
    }

    fn validate_target(&self, target: impl Fn(&str) -> bool) -> Result<usize> {
        let staged = staged_key;
        let total = self
            .ranges
            .iter()
            .try_fold(0usize, |total, span| {
                (staged(&span.key)
                    && (1..=MAX_STRIPE_BYTES).contains(&span.length)
                    && span
                        .offset
                        .checked_add(span.length as u64)
                        .is_some_and(|end| end < 1 << 53))
                .then(|| total.checked_add(span.length))
                .flatten()
            })
            .filter(|total| (1..=PART_SIZE).contains(total));
        total
            .filter(|_| {
                target(&self.key)
                    && (1..=MAX_PARTS).contains(&u64::from(self.number))
                    && !self.upload_id.is_empty()
            })
            .ok_or(Error::Invalid("repair part layout"))
    }

    /// Read the ranges, upload them as the part and return its ETag and the
    /// CRC-32 of its bytes.
    pub async fn execute(
        &self,
        store: &(impl RangeStore + MultipartStore),
        cancel: &CancellationToken,
    ) -> Result<(String, u32)> {
        let total = self.validate()?;
        let mut bytes = Vec::with_capacity(total);
        let chunks = stream::iter(&self.ranges)
            .map(|span| {
                ReadRange {
                    key: &span.key,
                    offset: span.offset,
                    length: span.length,
                }
                .read(store, cancel)
            })
            .buffered(IN_FLIGHT);
        let mut chunks = std::pin::pin!(chunks);
        while let Some(chunk) = chunks.next().await {
            bytes.extend_from_slice(&chunk?);
        }
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let crc32 = crc32fast::hash(&bytes);
        let (_, etag) = store
            .upload_owned_part(&self.key, &self.upload_id, self.number, bytes)
            .await;
        Ok((etag?, crc32))
    }
}

#[allow(async_fn_in_trait, reason = "Worker RPC futures are isolate-local")]
pub trait StripeExecutor {
    async fn execute(&self, job: StripeJob, cancel: &CancellationToken) -> Result<Vec<u8>>;

    /// Upload one part. Returns its ETag and, from services that report it,
    /// the CRC-32 of the bytes it uploaded.
    async fn copy_part(
        &self,
        job: PartJob,
        cancel: &CancellationToken,
    ) -> Result<(String, Option<u32>)>;
}

pub struct InlineExecutor<'a, S>(pub &'a S);

impl<S: RangeStore> VerificationExecutor for InlineExecutor<'_, S> {
    async fn verify(
        &self,
        job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
        job.execute(self.0, cancel).await
    }
}

impl<S: RangeStore + MultipartStore> StripeExecutor for InlineExecutor<'_, S> {
    async fn execute(&self, job: StripeJob, cancel: &CancellationToken) -> Result<Vec<u8>> {
        job.execute(self.0, cancel).await
    }

    async fn copy_part(
        &self,
        job: PartJob,
        cancel: &CancellationToken,
    ) -> Result<(String, Option<u32>)> {
        let (etag, crc32) = job.execute(self.0, cancel).await?;
        Ok((etag, Some(crc32)))
    }
}

#[derive(Clone, Copy)]
struct Source<'a> {
    artifact: &'a StagedArtifact,
    offset: u64,
    bytes: u64,
}

struct Block<'a> {
    source: Option<Source<'a>>,
    base_log: u16,
    missing: Option<usize>,
}

/// A volume of which parts did not arrive.
pub struct Damaged {
    /// Its number in the set.
    pub volume: usize,
    /// The ranges that did not arrive.
    pub gaps: Vec<(u64, u64)>,
    /// The exponent of its first slice, for slices that lost theirs.
    pub exponent: u32,
}

impl Damaged {
    /// How many bytes of a range did not arrive.
    fn lost(&self, range: &Range<u64>) -> u64 {
        self.gaps
            .iter()
            .map(|&(start, end)| end.min(range.end).saturating_sub(start.max(range.start)))
            .sum()
    }

    /// Compares what arrived of a range with the bytes that belong there. If all are equal, gives
    /// how many of them are not zero.
    async fn arrived_as(
        &self,
        artifact: &StagedArtifact,
        store: &impl RangeStore,
        start: u64,
        expected: &[u8],
        cancel: &CancellationToken,
    ) -> Result<Option<usize>> {
        let mut arrived = ReadRange {
            key: artifact.key(),
            offset: start,
            length: expected.len(),
        }
        .read(store, cancel)
        .await?;
        let mut expected = expected.to_vec();
        let end = start + expected.len() as u64;
        for &(gap, resume) in &self.gaps {
            let (gap, resume) = (gap.max(start), resume.min(end));
            if gap < resume {
                let lost = (gap - start) as usize..(resume - start) as usize;
                arrived[lost.clone()].fill(0);
                expected[lost].fill(0);
            }
        }
        Ok((arrived == expected).then(|| arrived.iter().filter(|&&byte| byte != 0).count()))
    }
}

/// A recovery slice that does not match its checksum, or has no header.
struct DamagedSlice {
    /// Its position in the list of damaged volumes.
    volume: usize,
    start: u64,
    exponent: u32,
}

impl DamagedSlice {
    /// Where its header has the checksum.
    fn checksum(&self) -> Range<u64> {
        self.start + 16..self.start + 32
    }
}

pub struct RepairPlan<'a> {
    verification: &'a Verification<'a>,
    field: Field,
    blocks: Vec<Block<'a>>,
    file_block_offsets: Vec<usize>,
    recovery: Vec<(u16, Source<'a>)>,
    inverse: Vec<Vec<u16>>,
}

impl<'a> Verification<'a> {
    /// Choose the recovery slices that rebuild the missing blocks.
    pub fn repair_plan(&'a self) -> Result<RepairPlan<'a>> {
        let missing = self.missing_blocks();
        let available = self.set.recovery_slices();
        if missing != 0 && available == 0 {
            return Err(Error::InsufficientRecovery { missing, available });
        }
        if missing > MAX_MISSING {
            return Err(Error::RepairMatrixLimit {
                missing,
                available,
                limit: MAX_MISSING,
            });
        }
        let field = Field::new();
        let block_size = self.set.block_size();
        let mut blocks = Vec::new();
        let mut file_block_offsets = Vec::new();
        let mut missing_logs = Vec::with_capacity(missing);
        let mut logs =
            (1..FIELD_ORDER).filter(|log| [3, 5, 17, 257].iter().all(|factor| log % factor != 0));
        for (file, status) in self.set.files().iter().zip(&self.files) {
            file_block_offsets.push(blocks.len());
            for (index, block) in status.blocks.iter().enumerate() {
                let base_log = logs.next().ok_or(Error::Limit("source blocks"))? as u16;
                let offset = index as u64 * block_size;
                let source = if *block == BlockStatus::Verified {
                    Some(Source {
                        artifact: status
                            .artifact
                            .ok_or(Error::Invalid("missing verified artifact"))?,
                        offset,
                        bytes: block_size.min(file.length - offset),
                    })
                } else {
                    None
                };
                let missing = source.is_none().then(|| {
                    missing_logs.push(base_log);
                    missing_logs.len() - 1
                });
                blocks.push(Block {
                    source,
                    base_log,
                    missing,
                });
            }
        }

        let mut recovery = Vec::with_capacity(missing);
        let mut basis: Vec<Option<Vec<u16>>> = vec![None; missing];
        let mut matrix = Vec::with_capacity(missing);
        for (&exponent, slice) in &self.set.recovery {
            if recovery.len() == missing {
                break;
            }
            let row: Vec<_> = missing_logs
                .iter()
                .map(|&log| field.power(log, exponent))
                .collect();
            let mut reduced = row.clone();
            let mut new_pivot = None;
            for pivot in 0..missing {
                let factor = reduced[pivot];
                if factor == 0 {
                    continue;
                }
                if let Some(previous) = &basis[pivot] {
                    for (value, &other) in reduced[pivot..].iter_mut().zip(&previous[pivot..]) {
                        *value ^= field.mul(factor, other);
                    }
                    continue;
                }
                new_pivot = Some(pivot);
                break;
            }
            let Some(pivot) = new_pivot else { continue };
            let inverse = field.inverse(reduced[pivot]);
            for value in &mut reduced[pivot..] {
                *value = field.mul(*value, inverse);
            }
            basis[pivot] = Some(reduced);
            matrix.push(row);
            recovery.push((
                exponent,
                Source {
                    artifact: self.set.volumes[slice.volume],
                    offset: slice.offset,
                    bytes: block_size,
                },
            ));
        }
        if recovery.len() < missing {
            return Err(Error::InsufficientRecovery {
                missing,
                available: recovery.len(),
            });
        }
        let inverse = field.invert(matrix);
        Ok(RepairPlan {
            verification: self,
            field,
            blocks,
            file_block_offsets,
            recovery,
            inverse,
        })
    }
}

struct Scratch {
    artifact: StagedArtifact,
    block_bytes: u64,
    width: usize,
    outputs: usize,
}

impl Scratch {
    fn offset(&self, slot: usize, offset: u64) -> u64 {
        let width = (self.block_bytes - offset).min(self.width as u64);
        offset * self.outputs as u64 + width * slot as u64
    }
}

type Factors<'a> = (Source<'a>, Vec<u16>);

impl<'a> RepairPlan<'a> {
    /// The sums of chosen slices with these weights, without what other blocks add to the slices.
    fn repair_terms(&self, weights: &[&Vec<u16>]) -> Vec<Factors<'a>> {
        let mut terms = Vec::with_capacity(self.blocks.len());
        for (row, &(_, source)) in self.recovery.iter().enumerate() {
            terms.push((source, weights.iter().map(|weights| weights[row]).collect()));
        }
        for block in &self.blocks {
            if let Some(source) = block.source {
                let coefficients: Vec<_> = self
                    .recovery
                    .iter()
                    .map(|&(exponent, _)| self.field.power(block.base_log, exponent))
                    .collect();
                let factors = weights
                    .iter()
                    .map(|row| {
                        row.iter()
                            .zip(&coefficients)
                            .fold(0, |sum, (&weight, &coefficient)| {
                                sum ^ self.field.mul(weight, coefficient)
                            })
                    })
                    .collect();
                terms.push((source, factors));
            }
        }
        terms
    }

    /// The sums that give these recovery slices.
    fn slice_terms(&self, exponents: &[u16]) -> Vec<Factors<'a>> {
        // A missing block is the sum that rebuilds it from the chosen slices and the other blocks.
        let weights: Vec<_> = exponents
            .iter()
            .map(|&exponent| {
                let mut weights = vec![0; self.recovery.len()];
                for block in &self.blocks {
                    if let Some(index) = block.missing {
                        let power = self.field.power(block.base_log, exponent);
                        for (weight, &inverse) in weights.iter_mut().zip(&self.inverse[index]) {
                            *weight ^= self.field.mul(power, inverse);
                        }
                    }
                }
                weights
            })
            .collect();
        let mut terms = self.repair_terms(&weights.iter().collect::<Vec<_>>());
        let present = self.blocks.iter().filter(|block| block.source.is_some());
        for ((_, factors), block) in terms[self.recovery.len()..].iter_mut().zip(present) {
            for (factor, &exponent) in factors.iter_mut().zip(exponents) {
                *factor ^= self.field.power(block.base_log, exponent);
            }
        }
        terms
    }

    /// Generate one independently schedulable portion of a recovery slice.
    /// The output uses the PAR2 little-endian GF(2^16) encoding.
    pub async fn recovery_stripe(
        &self,
        executor: &impl StripeExecutor,
        exponent: u32,
        offset: u64,
        length: usize,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        let terms = self.slice_terms(&[(exponent % FIELD_ORDER) as u16]);
        stripe(executor, &terms, 1, offset, length, IN_FLIGHT, cancel).await
    }

    /// Whether each of these volumes holds packets of this set and nothing else, although parts of
    /// it did not arrive.
    ///
    /// Every byte that arrived must be in a packet that matches its checksum, or equal to the byte
    /// that belongs there: in a recovery slice, the one computed from verified blocks and intact
    /// slices, and in another packet, the one in an intact copy. A header, the length of a range
    /// and a gap prove nothing about other bytes. A packet of which too little arrived is not
    /// accounted for, because anything can be lost there.
    pub async fn accounts_for(
        &self,
        executor: &impl StripeExecutor,
        store: &impl RangeStore,
        damaged: &[Damaged],
        cancel: &CancellationToken,
    ) -> Result<Vec<bool>> {
        let set = self.verification.set;
        let block_size = set.block_size();
        let mut proven = Vec::with_capacity(damaged.len());
        let mut slices = Vec::new();
        for (number, volume) in damaged.iter().enumerate() {
            let known = slices.len();
            let accounted = self
                .find_slices(store, volume, number, &mut slices, cancel)
                .await?;
            if !accounted {
                slices.truncate(known);
            }
            proven.push(accounted);
        }
        for group in slices.chunks(OUTPUTS_PER_JOB) {
            let done = |proven: &[bool]| group.iter().all(|slice| !proven[slice.volume]);
            if done(&proven) {
                continue;
            }
            let exponents: Vec<_> = group
                .iter()
                .map(|slice| (slice.exponent % FIELD_ORDER) as u16)
                .collect();
            let terms = self.slice_terms(&exponents);
            let mut checks: Vec<_> = group
                .iter()
                .map(|slice| {
                    let mut checksum = Md5::new();
                    checksum.update(set.id());
                    checksum.update(RECOVERY);
                    checksum.update(slice.exponent.to_le_bytes());
                    (checksum, 0)
                })
                .collect();
            for (offset, length) in stripe_ranges(block_size, stripe_width(block_size, group.len()))
            {
                let bytes = stripe(
                    executor,
                    &terms,
                    group.len(),
                    offset,
                    length,
                    IN_FLIGHT,
                    cancel,
                )
                .await?;
                let compared = try_join_all(group.iter().zip(bytes.chunks_exact(length)).map(
                    |(slice, part)| {
                        let volume = &damaged[slice.volume];
                        let start = slice.start + SLICE_HEADER + offset;
                        volume.arrived_as(set.volumes[volume.volume], store, start, part, cancel)
                    },
                ))
                .await?;
                for (((slice, part), check), equal) in group
                    .iter()
                    .zip(bytes.chunks_exact(length))
                    .zip(&mut checks)
                    .zip(compared)
                {
                    check.0.update(part);
                    check.1 += equal.unwrap_or(0);
                    proven[slice.volume] &= equal.is_some();
                }
                if done(&proven) {
                    break;
                }
            }
            for (slice, (checksum, proof)) in group.iter().zip(checks) {
                let volume = &damaged[slice.volume];
                let mut header = MAGIC.to_vec();
                header.extend((SLICE_HEADER + block_size).to_le_bytes());
                header.extend(checksum.finalize());
                header.extend(set.id());
                header.extend(RECOVERY);
                header.extend(slice.exponent.to_le_bytes());
                let equal = volume
                    .arrived_as(
                        set.volumes[volume.volume],
                        store,
                        slice.start,
                        &header,
                        cancel,
                    )
                    .await?;
                // The checksum in the header is proof of the whole slice.
                proven[slice.volume] &=
                    equal.is_some() && (proof >= MIN_PROOF || volume.lost(&slice.checksum()) == 0);
            }
        }
        Ok(proven)
    }

    /// Lists the damaged recovery slices of a volume. False if something else in it cannot be a
    /// packet of the set, or cannot be proven to be one.
    async fn find_slices(
        &self,
        store: &impl RangeStore,
        volume: &Damaged,
        number: usize,
        slices: &mut Vec<DamagedSlice>,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        let set = self.verification.set;
        let artifact = set.volumes[volume.volume];
        let Some(ranges) = set.unproven(volume.volume, &volume.gaps) else {
            return Ok(false);
        };
        // Slices without a header, which the set did not count.
        let mut unnamed = 0;
        for part in ranges {
            if let Claim::Packet(checksum) = part.claim {
                let length = part.range.end - part.range.start;
                let Some((copy, range)) = set
                    .copies
                    .get(&checksum)
                    .filter(|(_, range)| range.end - range.start == length)
                else {
                    return Ok(false);
                };
                for (offset, length) in stripe_ranges(length, MAX_STRIPE_BYTES) {
                    let expected = ReadRange {
                        key: set.volumes[*copy].key(),
                        offset: range.start + offset,
                        length,
                    }
                    .read(store, cancel)
                    .await?;
                    let start = part.range.start + offset;
                    if volume
                        .arrived_as(artifact, store, start, &expected, cancel)
                        .await?
                        .is_none()
                    {
                        return Ok(false);
                    }
                }
                continue;
            }
            let mut start = part.range.start;
            while start < part.range.end {
                let end = start + SLICE_HEADER + set.block_size();
                let mut slice = DamagedSlice {
                    volume: number,
                    start,
                    exponent: volume.exponent.wrapping_add(part.slices + unnamed),
                };
                let body = start + SLICE_HEADER..end;
                if end > part.range.end
                    || (volume.lost(&slice.checksum()) != 0
                        && set.block_size() - volume.lost(&body) < MIN_PROOF as u64)
                {
                    return Ok(false);
                }
                let field = body.start - 4..body.start;
                if volume.lost(&field) == 0 {
                    let bytes = store.read_range(artifact.key(), field.start, 4).await?;
                    slice.exponent = u32::from_le_bytes(
                        bytes
                            .try_into()
                            .map_err(|_| Error::Invalid("short repair input range"))?,
                    );
                }
                slices.push(slice);
                unnamed += u32::from(part.claim == Claim::Nothing);
                start = end;
            }
        }
        Ok(true)
    }

    /// Reconstruct the requested files together. Recovery stripes for a
    /// batch of missing blocks share their source reads and are spooled to
    /// job-owned R2 multipart objects. Each rebuilt block must match its PAR2
    /// slice checksum. Verified blocks already did, so the executor then
    /// copies each file's parts from both in parallel. The ordered
    /// whole-file digests are checked last, on the assembled object.
    pub async fn stage_files<B: StagingStore + RangeStore, J: CleanupJournal>(
        &self,
        executor: &(impl StripeExecutor + VerificationExecutor),
        store: &B,
        job: &mut StagingJob<'_, B, J>,
        requested: &[(usize, String)],
        cancel: &CancellationToken,
    ) -> Result<Vec<StagedArtifact>> {
        let Some((_, scratch_prefix)) = requested.first() else {
            return Ok(Vec::new());
        };
        let block_size = self.verification.set.block_size();
        let mut missing = Vec::new();
        for (index, _) in requested {
            if *index >= self.verification.set.recoverable_files() {
                return Err(Error::Invalid("file is outside the recoverable set"));
            }
            let file = &self.verification.set.files()[*index];
            let start = self.file_block_offsets[*index];
            for (number, block) in self.blocks[start..start + file.slices.len()]
                .iter()
                .enumerate()
            {
                if let Some(missing_index) = block.missing {
                    let size = (file.length - number as u64 * block_size).min(block_size);
                    missing.push((missing_index, size, &file.slices[number]));
                }
            }
        }
        missing.sort_unstable_by_key(|&(index, _, _)| index);
        missing.dedup_by_key(|&mut (index, _, _)| index);

        let mut scratch = Vec::new();
        let mut locations = vec![None; self.inverse.len()];
        for group in missing.chunks(OUTPUTS_PER_JOB) {
            let count = group.len();
            let block_bytes = group
                .iter()
                .map(|&(_, size, _)| size)
                .fold(0, u64::max)
                .checked_next_multiple_of(2)
                .ok_or(Error::Limit("repair scratch size"))?;
            block_bytes
                .checked_mul(count as u64)
                .ok_or(Error::Limit("repair scratch size"))?;
            let weights: Vec<_> = group
                .iter()
                .map(|&(index, _, _)| &self.inverse[index])
                .collect();
            let terms = self.repair_terms(&weights);
            let width = stripe_width(block_bytes, count);
            let rpcs = terms.len().div_ceil(TERMS_PER_JOB).clamp(1, IN_FLIGHT);
            let mut checks: Vec<_> = group
                .iter()
                .map(|_| (Md5::new(), crc32fast::Hasher::new()))
                .collect();
            let input = stream::iter(stripe_ranges(block_bytes, width))
                .map(|(offset, length)| {
                    let terms = &terms;
                    async move {
                        let bytes =
                            stripe(executor, terms, count, offset, length, rpcs, cancel).await?;
                        Ok::<_, Error>((offset, length, bytes))
                    }
                })
                .buffered((IN_FLIGHT / rpcs).max(1))
                .map(|stripe| {
                    let (offset, length, bytes) = stripe?;
                    for ((part, check), &(_, size, _)) in
                        bytes.chunks_exact(length).zip(&mut checks).zip(group)
                    {
                        let real = size.saturating_sub(offset).min(length as u64) as usize;
                        check.0.update(&part[..real]);
                        check.1.update(&part[..real]);
                    }
                    Ok(bytes)
                });
            let name = format!("{scratch_prefix}/stripes/{}", scratch.len());
            let artifact = stage_stream(job, &name, input).await?;
            for ((md5, mut crc), &(_, size, expected)) in checks.into_iter().zip(group) {
                let mut md5 = md5;
                let mut padding = block_size - size;
                while padding > 0 {
                    let count = padding.min(ZEROES.len() as u64) as usize;
                    md5.update(&ZEROES[..count]);
                    crc.update(&ZEROES[..count]);
                    padding -= count as u64;
                }
                if md5.finalize()[..] != expected.md5 || crc.finalize() != expected.crc32 {
                    return Err(Error::RepairChecksum);
                }
            }
            for (slot, &(index, _, _)) in group.iter().enumerate() {
                locations[index] = Some((scratch.len(), slot));
            }
            scratch.push(Scratch {
                artifact,
                block_bytes,
                width,
                outputs: count,
            });
        }

        let mut files = Vec::with_capacity(requested.len());
        for (file_index, name) in requested {
            let file = &self.verification.set.files()[*file_index];
            let start = self.file_block_offsets[*file_index];
            let ranges = (0..file.slices.len()).flat_map(|index| {
                let size = (file.length - index as u64 * block_size).min(block_size);
                let block = &self.blocks[start + index];
                let (width, source) = if let Some(source) = block.source {
                    (
                        MAX_STRIPE_BYTES,
                        (source.artifact.key(), source.offset, None),
                    )
                } else {
                    let (artifact, slot) = block
                        .missing
                        .and_then(|index| locations[index])
                        .expect("a block without a source was planned for repair");
                    let scratch = &scratch[artifact];
                    (
                        scratch.width,
                        (scratch.artifact.key(), 0, Some((scratch, slot))),
                    )
                };
                stripe_ranges(size, width).map(move |(offset, length)| {
                    let position = source.2.map_or(source.1 + offset, |(scratch, slot)| {
                        scratch.offset(slot, offset)
                    });
                    ReadRange {
                        key: source.0,
                        offset: position,
                        length,
                    }
                })
            });
            let mut ranges = ranges.peekable();
            let merged: Vec<_> = std::iter::from_fn(|| {
                let mut range = ranges.next()?;
                while ranges.next_if(|next| range.extend(*next)).is_some() {}
                Some(range)
            })
            .collect();
            if merged.iter().map(|range| range.length as u64).sum::<u64>() != file.length {
                return Err(Error::RepairChecksum);
            }
            let merged: Vec<Layout<'_>> = merged
                .iter()
                .map(|range| (range.key, range.offset, range.length as u64))
                .collect();
            let starts = range_starts(&merged);
            let part_bytes = file
                .length
                .div_ceil(MAX_PARTS)
                .next_multiple_of(1024 * 1024)
                .max(REPAIR_PART_BYTES);
            if part_bytes > PART_SIZE as u64 {
                return Err(Error::Limit("repaired file size"));
            }
            let mut long: Vec<Layout<'_>> = Vec::new();
            for &(key, offset, length) in &merged {
                match long.last_mut() {
                    Some(last) if last.0 == key && last.1.checked_add(last.2) == Some(offset) => {
                        last.2 += length;
                    }
                    _ => long.push((key, offset, length)),
                }
            }
            let long_starts = range_starts(&long);
            let laid_out = !long.is_empty()
                && long.len() <= MAX_PART_RANGES
                && long.iter().map(|range| range.0.len() + 64).sum::<usize>() <= MAX_PART_REQUEST;
            let hash = async {
                if !laid_out {
                    return Ok(None);
                }
                hash_chain(
                    executor,
                    long[0].0,
                    file,
                    |offset, end| window(&long, &long_starts, offset, end),
                    cancel,
                )
                .await
                .map(Some)
            };
            let copied = RefCell::new(Vec::new());
            let copy = job.stage_parts(
                name,
                file.length,
                part_bytes as usize,
                IN_FLIGHT,
                |key, upload_id, number, offset, length| {
                    let ranges = window(&merged, &starts, offset, offset + length as u64);
                    let part = PartJob {
                        key: key.to_owned(),
                        upload_id: upload_id.to_owned(),
                        number,
                        ranges,
                        coalesce_reads: false,
                    };
                    let request: usize = part.ranges.iter().map(|span| span.key.len() + 64).sum();
                    let copied = &copied;
                    async move {
                        let (etag, crc32) =
                            if request > MAX_PART_REQUEST || part.ranges.len() > MAX_PART_RANGES {
                                let (etag, crc32) = part.execute(store, cancel).await?;
                                (etag, Some(crc32))
                            } else {
                                executor.copy_part(part, cancel).await?
                            };
                        copied.borrow_mut().push((number, crc32, length as u64));
                        Ok::<_, Error>(etag)
                    }
                },
            );
            let (hash, copy) = (std::pin::pin!(hash), std::pin::pin!(copy));
            let (hashed, artifact) = match select(hash, copy).await {
                Either::Left((hashed, copy)) => (hashed, copy.await?),
                Either::Right((artifact, hash)) => {
                    let artifact = artifact?;
                    (hash.await, artifact)
                }
            };
            let hashed = match hashed {
                Err(Error::Storage(StorageError::Cancelled)) => {
                    return Err(StorageError::Cancelled.into())
                }
                hashed => hashed.ok().flatten(),
            };
            let verified = match hashed {
                Some(HashChain {
                    matches: false,
                    crc32: Some(_),
                }) => return Err(Error::RepairChecksum),
                Some(HashChain {
                    matches: true,
                    crc32: Some(source),
                }) => match uploaded_crc(copied.take(), file.length) {
                    Some(uploaded) if uploaded == source => true,
                    Some(_) => return Err(Error::RepairChecksum),
                    None => false,
                },
                _ => false,
            };
            if !verified && !verify_hash(executor, &artifact, file, cancel).await? {
                return Err(Error::RepairChecksum);
            }
            files.push(artifact);
        }
        Ok(files)
    }
}

type Layout<'a> = (&'a str, u64, u64);

fn range_starts(ranges: &[Layout<'_>]) -> Vec<u64> {
    ranges
        .iter()
        .scan(0, |position, &(_, _, length)| {
            let start = *position;
            *position += length;
            Some(start)
        })
        .collect()
}

fn window(ranges: &[Layout<'_>], starts: &[u64], offset: u64, end: u64) -> Vec<Span> {
    let first = starts.partition_point(|&start| start <= offset) - 1;
    ranges[first..]
        .iter()
        .zip(&starts[first..])
        .take_while(|&(_, &start)| start < end)
        .map(|(&(key, position, length), &start)| {
            let skip = offset.saturating_sub(start);
            let stop = (start + length).min(end);
            Span {
                key: key.to_owned(),
                offset: position + skip,
                length: (stop - start - skip) as usize,
            }
        })
        .collect()
}

fn uploaded_crc(mut parts: Vec<(u16, Option<u32>, u64)>, length: u64) -> Option<u32> {
    parts.sort_unstable_by_key(|&(number, _, _)| number);
    let mut crc = crc32fast::Hasher::new();
    let mut total = 0u64;
    for (index, (number, part, bytes)) in parts.into_iter().enumerate() {
        if usize::from(number) != index + 1 {
            return None;
        }
        crc.combine(&crc32fast::Hasher::new_with_initial_len(part?, bytes));
        total += bytes;
    }
    (total == length).then(|| crc.finalize())
}

async fn stage_stream(
    job: &mut StagingJob<'_, impl StagingStore, impl CleanupJournal>,
    name: &str,
    input: impl Stream<Item = Result<Vec<u8>>>,
) -> Result<StagedArtifact> {
    let mut error = None;
    let stream = input.map(|chunk| {
        chunk.map_err(|cause| {
            let message = cause.to_string();
            error = Some(cause);
            StorageError::Backend {
                operation: "reconstruct PAR2 file",
                message,
            }
        })
    });
    match job.stage(name, stream).await {
        Ok(artifact) => Ok(artifact),
        Err(storage) => Err(error.unwrap_or_else(|| storage.into())),
    }
}

fn stripe_width(block_bytes: u64, outputs: usize) -> usize {
    let limit =
        (STRIPE_OUTPUT_BYTES / outputs).min(MAX_STRIPE_BYTES) / MIN_STRIPE_BYTES * MIN_STRIPE_BYTES;
    if block_bytes <= limit as u64 {
        return block_bytes as usize;
    }
    block_bytes
        .div_ceil(2 * IN_FLIGHT as u64)
        .next_multiple_of(MIN_STRIPE_BYTES as u64)
        .min(limit as u64) as usize
}

fn stripe_ranges(size: u64, limit: usize) -> impl Iterator<Item = (u64, usize)> {
    (0..size.div_ceil(limit as u64)).map(move |index| {
        let offset = index * limit as u64;
        let length = (size - offset).min(limit as u64) as usize;
        (offset, length)
    })
}

async fn stripe(
    executor: &impl StripeExecutor,
    terms: &[Factors<'_>],
    outputs: usize,
    offset: u64,
    length: usize,
    rpcs: usize,
    cancel: &CancellationToken,
) -> Result<Vec<u8>> {
    if length == 0 || length > MAX_STRIPE_BYTES || length * outputs > MAX_RESPONSE_BYTES {
        return Err(Error::Invalid("stripe size"));
    }
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    let mut output = vec![0; length * outputs];
    let parts = stream::iter(terms.chunks(TERMS_PER_JOB))
        .filter_map(|chunk| async move {
            let terms: Vec<_> = chunk
                .iter()
                .filter_map(|(source, factors)| {
                    let bytes = source.bytes.saturating_sub(offset).min(length as u64) as usize;
                    (bytes != 0 && factors.iter().any(|&factor| factor != 0)).then(|| Term {
                        key: source.artifact.key().to_owned(),
                        offset: source.offset + offset,
                        bytes,
                        factors: factors.clone(),
                    })
                })
                .collect();
            (!terms.is_empty()).then_some(StripeJob {
                length,
                outputs,
                terms,
            })
        })
        .map(|job| executor.execute(job, cancel))
        .buffer_unordered(rpcs);
    let mut parts = std::pin::pin!(parts);
    while let Some(part) = parts.next().await {
        let part = part?;
        if part.len() != output.len() {
            return Err(Error::Invalid("short repair worker response"));
        }
        for (out, byte) in output
            .as_chunks_mut::<8>()
            .0
            .iter_mut()
            .zip(part.as_chunks::<8>().0)
        {
            *out = (u64::from_ne_bytes(*out) ^ u64::from_ne_bytes(*byte)).to_ne_bytes();
        }
        let tail = output.len() / 8 * 8;
        for (out, byte) in output[tail..].iter_mut().zip(&part[tail..]) {
            *out ^= byte;
        }
    }
    Ok(output)
}

struct Field {
    exp: Vec<u16>,
    log: Vec<u16>,
}

impl Field {
    fn new() -> Self {
        let mut exp = Vec::with_capacity(FIELD_ORDER as usize);
        let mut log = vec![0; FIELD_ORDER as usize + 1];
        let mut value = 1;
        for power in 0..FIELD_ORDER {
            exp.push(value as u16);
            log[value as usize] = power as u16;
            value <<= 1;
            if value > FIELD_ORDER {
                value ^= POLYNOMIAL;
            }
        }
        Self { exp, log }
    }

    fn mul(&self, a: u16, b: u16) -> u16 {
        if a == 0 || b == 0 {
            return 0;
        }
        self.exp
            [((self.log[a as usize] as u32 + self.log[b as usize] as u32) % FIELD_ORDER) as usize]
    }

    fn power(&self, log: u16, exponent: u16) -> u16 {
        self.exp[(log as u32 * exponent as u32 % FIELD_ORDER) as usize]
    }

    fn inverse(&self, value: u16) -> u16 {
        self.exp[((FIELD_ORDER - self.log[value as usize] as u32) % FIELD_ORDER) as usize]
    }

    fn invert(&self, mut matrix: Vec<Vec<u16>>) -> Vec<Vec<u16>> {
        let n = matrix.len();
        let mut inverse = vec![vec![0; n]; n];
        for (index, row) in inverse.iter_mut().enumerate() {
            row[index] = 1;
        }
        for column in 0..n {
            let pivot = (column..n)
                .find(|&row| matrix[row][column] != 0)
                .expect("recovery rows are chosen linearly independent");
            matrix.swap(column, pivot);
            inverse.swap(column, pivot);
            let scale = self.inverse(matrix[column][column]);
            for value in matrix[column].iter_mut().chain(&mut inverse[column]) {
                *value = self.mul(*value, scale);
            }
            for row in 0..n {
                let factor = matrix[row][column];
                if row == column || factor == 0 {
                    continue;
                }
                for index in 0..n {
                    matrix[row][index] ^= self.mul(factor, matrix[column][index]);
                    inverse[row][index] ^= self.mul(factor, inverse[column][index]);
                }
            }
        }
        inverse
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use std::cell::RefCell;

    #[test]
    fn layouts_past_four_gib_keep_exact_offsets() {
        const GIB: u64 = 1 << 30;
        let layout: Vec<Layout<'_>> = vec![
            ("_staging/a", 0, 5 * GIB),
            ("_staging/b", 64, 16 << 20),
            ("_staging/a", 5 * GIB + (16 << 20), GIB),
        ];
        let starts = range_starts(&layout);
        assert_eq!(starts, [0, 5 * GIB, 5 * GIB + (16 << 20)]);
        let spans = window(&layout, &starts, 5 * GIB - 3, 5 * GIB + (16 << 20) + 2);
        let spans: Vec<_> = spans
            .iter()
            .map(|span| (span.key.as_str(), span.offset, span.length))
            .collect();
        assert_eq!(
            spans,
            [
                ("_staging/a", 5 * GIB - 3, 3),
                ("_staging/b", 64, 16 << 20),
                ("_staging/a", 5 * GIB + (16 << 20), 2),
            ]
        );
    }

    #[test]
    fn uploaded_crc_needs_every_part_in_order() {
        let data: Vec<u8> = (0..300u32).map(|value| value as u8).collect();
        let part = |number: u16, range: std::ops::Range<usize>| {
            (
                number,
                Some(crc32fast::hash(&data[range.clone()])),
                range.len() as u64,
            )
        };
        let whole = crc32fast::hash(&data);
        assert_eq!(
            uploaded_crc(vec![part(2, 100..300), part(1, 0..100)], 300),
            Some(whole)
        );
        assert_eq!(uploaded_crc(vec![part(1, 0..100)], 300), None);
        assert_eq!(
            uploaded_crc(vec![part(1, 0..100), part(3, 100..300)], 300),
            None
        );
        assert_eq!(
            uploaded_crc(vec![part(1, 0..100), (2, None, 200)], 300),
            None
        );
    }

    struct Ranges<'a> {
        data: &'a [u8],
        reads: RefCell<Vec<(u64, usize)>>,
    }

    impl RangeStore for Ranges<'_> {
        async fn read_range(
            &self,
            _key: &str,
            offset: u64,
            length: usize,
        ) -> nzb_storage::Result<Vec<u8>> {
            self.reads.borrow_mut().push((offset, length));
            let start = offset as usize;
            Ok(self.data[start..start + length].to_vec())
        }
    }

    #[test]
    fn part_jobs_reject_layouts_the_coordinator_never_sends() {
        let span = |key: &str, offset, length| Span {
            key: key.into(),
            offset,
            length,
        };
        let part = |number, ranges| PartJob {
            key: "_staging/job/file".into(),
            upload_id: "upload".into(),
            number,
            ranges,
            coalesce_reads: false,
        };
        let valid = part(1, vec![span("_staging/job/a", 0, MAX_STRIPE_BYTES)]);
        assert_eq!(valid.validate().unwrap(), MAX_STRIPE_BYTES);
        let many = part(1, vec![span("_staging/job/a", 0, 2); MAX_PART_RANGES + 1]);
        assert_eq!(many.validate().unwrap(), 2 * (MAX_PART_RANGES + 1));
        for invalid in [
            part(0, vec![span("_staging/job/a", 0, 1)]),
            part(10_001, vec![span("_staging/job/a", 0, 1)]),
            part(1, vec![]),
            part(1, vec![span("other/a", 0, 1)]),
            part(1, vec![span("_staging/job/a", 0, MAX_STRIPE_BYTES + 2)]),
            part(1, vec![span("_staging/job/a", 0, (1 << 20) + 2)]),
            part(1, vec![span("_staging/job/a", 1 << 53, 2)]),
            part(1, vec![span("_staging/job/a", 0, MAX_STRIPE_BYTES); 17]),
        ] {
            assert!(matches!(invalid.validate(), Err(Error::Invalid(_))));
        }

        let published = |key: &str, source: &str| {
            PartJob::new(key.into(), "upload".into(), 1, [(source.into(), 0, 4)])
        };
        assert_eq!(
            published("downloads/job/file", "_staging/job/a")
                .validate_published()
                .unwrap(),
            4
        );
        assert!(published("downloads/job/file", "_staging/job/a")
            .validate()
            .is_err());
        for (key, source) in [
            ("_staging/job/file", "_staging/job/a"),
            ("", "_staging/job/a"),
            ("downloads/job/file", "downloads/job/a"),
        ] {
            assert!(matches!(
                published(key, source).validate_published(),
                Err(Error::Invalid(_))
            ));
        }
    }

    #[test]
    fn published_reads_merge_only_contiguous_spans_of_the_same_object() {
        let mib = MAX_STRIPE_BYTES as u64;
        let ranges = (0..5)
            .map(|index| ("_staging/job/a", 17 + index * mib))
            .chain([
                ("_staging/job/b", 0),
                ("_staging/job/b", mib),
                ("_staging/job/b", 3 * mib),
                ("_staging/job/a", 17 + 5 * mib),
            ])
            .map(|(key, offset)| (key.into(), offset, MAX_STRIPE_BYTES));
        let job = PartJob::new("job/file".into(), "upload".into(), 1, ranges);

        let encoded = serde_json::to_value(&job).unwrap();
        assert!(encoded.get("coalesce_reads").is_none());
        let mut job: PartJob = serde_json::from_value(encoded).unwrap();
        assert!(!job.coalesce_reads);
        assert_eq!(job.validate_published().unwrap(), 9 * MAX_STRIPE_BYTES);

        job.coalesce_published_ranges();
        let merged: Vec<_> = job
            .ranges
            .iter()
            .map(|span| (span.key.as_str(), span.offset, span.length as u64))
            .collect();
        assert_eq!(
            merged,
            [
                ("_staging/job/a", 17, 5 * mib),
                ("_staging/job/b", 0, 2 * mib),
                ("_staging/job/b", 3 * mib, mib),
                ("_staging/job/a", 17 + 5 * mib, mib),
            ]
        );

        let ranges = (0..PART_SIZE / MAX_STRIPE_BYTES).map(|index| {
            (
                "_staging/job/a".into(),
                index as u64 * mib,
                MAX_STRIPE_BYTES,
            )
        });
        let mut job = PartJob::new("job/file".into(), "upload".into(), 1, ranges);
        assert_eq!(job.validate_published().unwrap(), PART_SIZE);
        job.coalesce_published_ranges();
        assert_eq!(job.ranges.len(), 1);
        assert_eq!(job.ranges[0].length, PART_SIZE);
    }

    #[test]
    fn adjacent_stripe_terms_share_a_read_without_changing_their_weights() {
        let store = Ranges {
            data: &[0x35, 0x11, 0x72, 0xa2, 0, 0, 0x40, 0x12],
            reads: RefCell::default(),
        };
        let job = StripeJob {
            length: 2,
            outputs: 2,
            terms: [(0, [1, 0]), (2, [0, 1]), (6, [1, 1])]
                .into_iter()
                .map(|(offset, factors)| Term {
                    key: "_staging/archive".into(),
                    offset,
                    bytes: 2,
                    factors: factors.into(),
                })
                .collect(),
        };
        let output =
            futures_executor::block_on(job.execute(&store, &CancellationToken::new())).unwrap();
        assert_eq!(output, [0x75, 0x03, 0x32, 0xb0]);
        assert_eq!(*store.reads.borrow(), [(0, 4), (6, 2)]);
    }

    #[test]
    fn stripes_still_answer_the_eight_mib_requests_of_earlier_coordinators() {
        let store = Ranges {
            data: &[1, 2],
            reads: RefCell::default(),
        };
        let job = StripeJob {
            length: 256 * 1024,
            outputs: 32,
            terms: vec![Term {
                key: "_staging/a".into(),
                offset: 0,
                bytes: 2,
                factors: vec![1; 32],
            }],
        };
        let output =
            futures_executor::block_on(job.execute(&store, &CancellationToken::new())).unwrap();
        assert_eq!(output.len(), 8 << 20);
    }
}
