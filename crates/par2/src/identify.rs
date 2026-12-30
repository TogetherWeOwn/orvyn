use md5::{Digest as _, Md5};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact};

use crate::{packets::hash_range, Digest, File, RecoverySet, Result};

const MAX_TRIES: u64 = 64;
const ZEROS: [u8; 8192] = [0; 8192];

fn zeros(count: u64) -> impl Iterator<Item = &'static [u8]> {
    (0..count)
        .step_by(ZEROS.len())
        .map(move |start| &ZEROS[..(count - start).min(ZEROS.len() as u64) as usize])
}

/// The length and the CRC-32 of a described file.
pub struct FileChecksum {
    length: u64,
    padding: u64,
    /// Of the file with its last block padded, as PAR2 describes it.
    padded_crc32: u32,
}

impl FileChecksum {
    pub fn length(&self) -> u64 {
        self.length
    }

    /// Whether a whole file with this length and CRC-32 is the described file.
    pub fn matches(&self, length: u64, crc32: u32) -> bool {
        // CRC-32 inverts its state at both ends. Without that, appending zeros only shifts it.
        let mut state = crc32fast::Hasher::new_with_initial(!crc32);
        state.combine(&crc32fast::Hasher::new_with_initial_len(0, self.padding));
        self.length == length && self.padded_crc32 == !state.finalize()
    }
}

impl File {
    /// `None` when the set has no checksums for the blocks of the file.
    pub fn checksum(&self, block_size: u64) -> Option<FileChecksum> {
        let mut checksum = crc32fast::Hasher::new();
        for slice in &self.slices {
            checksum.combine(&crc32fast::Hasher::new_with_initial_len(
                slice.crc32,
                block_size,
            ));
        }
        Some(FileChecksum {
            length: self.length,
            padding: (self.slices.len() as u64 * block_size).checked_sub(self.length)?,
            padded_crc32: checksum.finalize(),
        })
    }
}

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
            for zeros in zeros(start + block_size - end) {
                checksum.update(zeros);
            }
            let found: Digest = checksum.finalize().into();
            let mut owners = targets.iter().copied().filter(|&target| {
                let file = &self.files()[target];
                file.length == length
                    && usize::try_from(block)
                        .ok()
                        .and_then(|block| file.slices.get(block))
                        .is_some_and(|slice| slice.md5 == found)
            });
            if let (Some(owner), None) = (owners.next(), owners.next()) {
                return Ok(Some(owner));
            }
        }
        Ok(None)
    }
}
