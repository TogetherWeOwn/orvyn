use std::ops::Range;

use md5::{Digest as _, Md5};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact, StorageError, MAX_RANGE_BYTES};

use crate::{packets::hash_range, Digest, Error, RecoverySet, Result, Window};

const MAX_TRIES: u64 = 64;
const ZEROS: [u8; 8192] = [0; 8192];

impl RecoverySet<'_> {
    /// Finds which of the `targets` a download holds a block of. The download has another name and
    /// a damaged start, so it is read from the end, in blocks from all over the file, until one
    /// belongs to a single target. Lost articles leave zeros, so a block of zeros proves nothing.
    pub async fn identify(
        &self,
        store: &impl RangeStore,
        download: &StagedArtifact,
        targets: &[usize],
        budget: &mut u64,
        cancel: &CancellationToken,
    ) -> Result<Option<usize>> {
        let (length, block_size) = (download.bytes(), self.block_size());
        let blocks = length.div_ceil(block_size);
        let tries = blocks.min(MAX_TRIES);
        for step in 1..=tries {
            let Some(left) = budget.checked_sub(block_size) else {
                break;
            };
            *budget = left;
            let block = blocks - (step * blocks).div_ceil(tries);
            let start = block * block_size;
            let end = (start + block_size).min(length);
            let mut checksum = Md5::new();
            if hash_range(store, download, start..end, &mut checksum, cancel).await? {
                continue;
            }
            let mut padding = start + block_size - end;
            while padding > 0 {
                let count = padding.min(ZEROS.len() as u64) as usize;
                checksum.update(&ZEROS[..count]);
                padding -= count as u64;
            }
            let found: Digest = checksum.finalize().into();
            let mut owners = targets.iter().copied().filter(|&target| {
                let file = &self.files()[target];
                file.length == length
                    && file
                        .slices
                        .get(block as usize)
                        .is_some_and(|slice| slice.md5 == found)
            });
            if let (Some(owner), None) = (owners.next(), owners.next()) {
                return Ok(Some(owner));
            }
        }
        Ok(None)
    }
}

/// Compares ranges of a download that lost articles with the same ranges of a finished file.
/// Returns how many bytes are the same, or `None` when one differs. Lost articles leave zeros,
/// so a zero in the download counts as neither.
pub async fn agreeing_bytes(
    store: &impl RangeStore,
    download: &StagedArtifact,
    finished: &StagedArtifact,
    ranges: &[Range<u64>],
    cancel: &CancellationToken,
) -> Result<Option<u64>> {
    let mut received = Window::growing(store, download);
    let mut expected = Window::growing(store, finished);
    let mut same = 0;
    for range in ranges {
        let mut position = range.start;
        while position < range.end {
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled.into());
            }
            let max = (range.end - position).min(MAX_RANGE_BYTES as u64) as usize;
            let received = received.at(position, max).await?;
            let expected = expected.at(position, received.len()).await?;
            if expected.is_empty() {
                return Err(Error::Invalid("object offset"));
            }
            for (&byte, expected) in received.iter().zip(expected) {
                if byte != 0 {
                    if byte != *expected {
                        return Ok(None);
                    }
                    same += 1;
                }
            }
            position += expected.len() as u64;
        }
    }
    Ok(Some(same))
}
