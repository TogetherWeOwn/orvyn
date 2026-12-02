use futures_util::{stream, Stream, StreamExt};
use md5::{Digest, Md5};
use nzb_storage::{
    CancellationToken, CleanupJournal, RangeStore, StagedArtifact, StagingJob, StagingStore,
    StorageError,
};
use serde::{Deserialize, Serialize};

use crate::{BlockStatus, Error, Result, Verification};

const FIELD_ORDER: u32 = 65_535;
const POLYNOMIAL: u32 = 0x1100b;
const MAX_MISSING: usize = 1024;
const TERMS_PER_JOB: usize = 128;
const ASSEMBLY_READS: usize = 4;
const STRIPES_IN_FLIGHT: usize = 2;
const RPCS_PER_STRIPE: usize = 2;
const OUTPUTS_PER_JOB: usize = 32;
const STRIPE_BYTES: usize = 256 * 1024;
const MAX_STRIPE_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_RESPONSE_BYTES: usize = STRIPE_BYTES * OUTPUTS_PER_JOB;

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

        let mut output = vec![0; self.length * self.outputs];
        let mut terms = self.terms.as_slice();
        while let Some((first, rest)) = terms.split_first() {
            // A stripe can cover hundreds of consecutive small PAR2 blocks.
            let mut range = first.range();
            let mut count = 1;
            for term in rest {
                if !range.extend(term.range()) {
                    break;
                }
                count += 1;
            }
            let data = range.read(store, cancel).await?;
            let (batch, remaining) = terms.split_at(count);
            let mut data = data.as_slice();
            for term in batch {
                let (input, rest) = data.split_at(term.bytes);
                for (part, &factor) in output.chunks_exact_mut(self.length).zip(&term.factors) {
                    if factor != 0 {
                        mul_add(part, input, factor);
                    }
                }
                data = rest;
            }
            terms = remaining;
        }
        Ok(output)
    }
}

#[allow(async_fn_in_trait, reason = "Worker RPC futures are isolate-local")]
pub trait StripeExecutor {
    async fn execute(&self, job: StripeJob, cancel: &CancellationToken) -> Result<Vec<u8>>;
}

/// Execute stripes against a local staging binding, useful for small repair jobs.
pub struct InlineExecutor<'a, S>(pub &'a S);

impl<S: RangeStore> StripeExecutor for InlineExecutor<'_, S> {
    async fn execute(&self, job: StripeJob, cancel: &CancellationToken) -> Result<Vec<u8>> {
        job.execute(self.0, cancel).await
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

pub struct RepairPlan<'a> {
    verification: &'a Verification<'a>,
    field: Field,
    blocks: Vec<Block<'a>>,
    file_block_offsets: Vec<usize>,
    recovery: Vec<(u16, Source<'a>)>,
    inverse: Vec<Vec<u16>>,
}

impl<'a> Verification<'a> {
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

        // Reduce each candidate against the existing pivots. A later recovery
        // exponent can replace a dependent row from a sparse set of volumes.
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
                let inverse = field.inverse(factor);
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
                break;
            }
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
    outputs: usize,
}

impl Scratch {
    // The upload is stripe-major. All complete stripes together contain
    // one byte per output for each preceding byte in the block.
    fn offset(&self, slot: usize, offset: u64) -> u64 {
        let width = (self.block_bytes - offset).min(STRIPE_BYTES as u64);
        offset * self.outputs as u64 + width * slot as u64
    }
}

type Factors<'a> = (Source<'a>, Vec<u16>);

impl<'a> RepairPlan<'a> {
    fn repair_terms(&self, missing: &[(usize, u64)]) -> Vec<Factors<'a>> {
        let weights: Vec<_> = missing
            .iter()
            .map(|&(index, _)| &self.inverse[index])
            .collect();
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
        if !offset.is_multiple_of(2)
            || !length.is_multiple_of(2)
            || offset
                .checked_add(length as u64)
                .is_none_or(|end| end > self.verification.set.block_size())
        {
            return Err(Error::Invalid("recovery stripe range"));
        }
        let exponent = (exponent % FIELD_ORDER) as u16;
        let terms = self
            .blocks
            .iter()
            .map(|block| {
                let source = block.source.ok_or(Error::Invalid(
                    "recovery generation requires verified source blocks",
                ))?;
                Ok((source, vec![self.field.power(block.base_log, exponent)]))
            })
            .collect::<Result<Vec<_>>>()?;
        stripe(executor, &terms, 1, offset, length, cancel).await
    }

    /// Reconstruct the requested files together. Recovery stripes for a
    /// batch of missing blocks share their source reads and are spooled to
    /// job-owned R2 multipart objects. Assemble files in their original
    /// order and check both file hashes before committing each upload.
    pub async fn stage_files<B: StagingStore + RangeStore, J: CleanupJournal>(
        &self,
        executor: &impl StripeExecutor,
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
                    missing.push((missing_index, size));
                }
            }
        }
        missing.sort_unstable();
        missing.dedup();

        let mut scratch = Vec::new();
        let mut locations = vec![None; self.inverse.len()];
        for group in missing.chunks(OUTPUTS_PER_JOB) {
            let count = group.len();
            let block_bytes = group
                .iter()
                .map(|&(_, size)| size)
                .max()
                .unwrap()
                .checked_next_multiple_of(2)
                .ok_or(Error::Limit("repair scratch size"))?;
            block_bytes
                .checked_mul(count as u64)
                .ok_or(Error::Limit("repair scratch size"))?;
            let terms = self.repair_terms(group);
            let input = stream::iter(stripe_ranges(block_bytes, STRIPE_BYTES))
                .map(|(offset, length)| stripe(executor, &terms, count, offset, length, cancel))
                .buffered(STRIPES_IN_FLIGHT);
            let name = format!("{scratch_prefix}/stripes/{}", scratch.len());
            let artifact = stage_stream(job, &name, input).await?;
            for (slot, &(index, _)) in group.iter().enumerate() {
                locations[index] = Some((scratch.len(), slot));
            }
            scratch.push(Scratch {
                artifact,
                block_bytes,
                outputs: count,
            });
        }

        let mut files = Vec::with_capacity(requested.len());
        for (file_index, name) in requested {
            let file = &self.verification.set.files()[*file_index];
            let start = self.file_block_offsets[*file_index];
            let mut full = Md5::new();
            let mut prefix = Md5::new();
            let mut verified_bytes = 0u64;
            let mut ranges = (0..file.slices.len())
                .flat_map(|index| {
                    let size = (file.length - index as u64 * block_size).min(block_size);
                    let block = &self.blocks[start + index];
                    let (width, source) = if let Some(source) = block.source {
                        (
                            MAX_STRIPE_BYTES,
                            (source.artifact.key(), source.offset, None),
                        )
                    } else {
                        let (artifact, slot) = locations[block.missing.unwrap()].unwrap();
                        let scratch = &scratch[artifact];
                        (
                            STRIPE_BYTES,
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
                })
                .peekable();
            let merged = std::iter::from_fn(|| {
                let mut range = ranges.next()?;
                while ranges.next_if(|next| range.extend(*next)).is_some() {}
                Some(range)
            });
            let input = stream::iter(merged)
                .map(|range| range.read(store, cancel))
                .buffered(ASSEMBLY_READS)
                .chain(stream::once(async { Ok(Vec::new()) }))
                .map(|chunk| {
                    let bytes = chunk?;
                    let prefix_count = (16_u64 * 1024)
                        .saturating_sub(verified_bytes)
                        .min(bytes.len() as u64);
                    full.update(&bytes);
                    prefix.update(&bytes[..prefix_count as usize]);
                    verified_bytes += bytes.len() as u64;
                    if bytes.is_empty()
                        && (verified_bytes != file.length
                            || full.finalize_reset()[..] != file.md5
                            || prefix.finalize_reset()[..] != file.first_16k_md5)
                    {
                        return Err(Error::RepairChecksum);
                    }
                    Ok(bytes)
                });
            files.push(stage_stream(job, name, input).await?);
        }
        Ok(files)
    }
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
        .buffer_unordered(RPCS_PER_STRIPE);
    let mut parts = std::pin::pin!(parts);
    while let Some(part) = parts.next().await {
        let part = part?;
        if part.len() != output.len() {
            return Err(Error::Invalid("short repair worker response"));
        }
        for (out, byte) in output.iter_mut().zip(part) {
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
            let pivot = (column..n).find(|&row| matrix[row][column] != 0).unwrap();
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

fn mul_add(output: &mut [u8], data: &[u8], factor: u16) {
    if factor == 1 {
        for (out, &byte) in output.iter_mut().zip(data) {
            *out ^= byte;
        }
        return;
    }
    let mut basis = [0; 16];
    let mut value = factor as u32;
    for slot in &mut basis {
        *slot = value as u16;
        value <<= 1;
        if value > FIELD_ORDER {
            value ^= POLYNOMIAL;
        }
    }
    let mut low = [0; 256];
    let mut high = [0; 256];
    for index in 1usize..256 {
        let bit = index.trailing_zeros() as usize;
        let prior = index & (index - 1);
        low[index] = low[prior] ^ basis[bit];
        high[index] = high[prior] ^ basis[bit + 8];
    }
    for (out, input) in output.as_chunks_mut::<2>().0.iter_mut().zip(data.chunks(2)) {
        let result = low[input[0] as usize] ^ high[input.get(1).copied().unwrap_or(0) as usize];
        let [lo, hi] = result.to_le_bytes();
        out[0] ^= lo;
        out[1] ^= hi;
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use std::cell::RefCell;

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
}
