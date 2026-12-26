#![warn(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap
)]

use md5::{Digest as _, Md5};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact, StorageError, MAX_RANGE_BYTES};

use crate::{Error, RecoverySet, Result, Window};

const MAX_BLOCK_BYTES: u64 = 512 * 1024 * 1024;
const PREFIX_BYTES: u64 = 16 * 1024;
const ZEROS: [u8; 8192] = [0; 8192];

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum BlockStatus {
    Verified,
    Missing,
    Damaged,
}

#[derive(Debug)]
pub struct FileStatus<'a> {
    pub(crate) artifact: Option<&'a StagedArtifact>,
    /// Length, full MD5 and first-16-KiB MD5 all match.
    pub complete: bool,
    pub blocks: Vec<BlockStatus>,
    pub(crate) read: bool,
}

#[derive(Debug)]
pub struct Verification<'a> {
    pub(crate) set: &'a RecoverySet<'a>,
    pub(crate) files: Vec<FileStatus<'a>>,
}

impl<'a> Verification<'a> {
    pub fn files(&self) -> &[FileStatus<'a>] {
        &self.files
    }

    pub fn missing_blocks(&self) -> usize {
        self.files
            .iter()
            .flat_map(|file| &file.blocks)
            .filter(|&&block| block != BlockStatus::Verified)
            .count()
    }
}

impl RecoverySet<'_> {
    /// Match staged inputs using the original PAR2 filename, for example from
    /// decoded yEnc metadata. Absent NZB articles may leave an absent or short file.
    pub async fn verify<'a>(
        &'a self,
        store: &impl RangeStore,
        mut artifact_for: impl FnMut(&[u8]) -> Option<&'a StagedArtifact>,
        cancel: &CancellationToken,
    ) -> Result<Verification<'a>> {
        if self.block_size() > MAX_BLOCK_BYTES {
            return Err(Error::Limit("block size"));
        }
        let mut files = Vec::with_capacity(self.files().len());
        for (index, file) in self.files().iter().enumerate() {
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled.into());
            }
            let artifact = artifact_for(&file.name);
            let checksums = if index < self.recoverable_files() {
                &file.slices[..]
            } else {
                &[]
            };
            let mut blocks = vec![BlockStatus::Missing; checksums.len()];
            let mut complete = false;
            if let Some(artifact) = artifact {
                let mut full = Md5::new();
                let mut first = Md5::new();
                let mut md5 = Md5::new();
                let mut crc = crc32fast::Hasher::new();
                let mut reader = Window::new(store, artifact);
                let mut position = 0;
                let mut index = 0;
                let end = artifact.bytes().min(file.length);
                while position < end {
                    if cancel.is_cancelled() {
                        return Err(StorageError::Cancelled.into());
                    }
                    let slice_end = position
                        .saturating_add(self.block_size() - position % self.block_size())
                        .min(file.length);
                    let count = usize::try_from(slice_end.min(end) - position)
                        .unwrap_or(MAX_RANGE_BYTES)
                        .min(MAX_RANGE_BYTES);
                    let bytes = reader.at(position, count).await?;
                    if bytes.is_empty() {
                        return Err(Error::Invalid("short verification range"));
                    }
                    full.update(bytes);
                    let prefix_count = usize::try_from(PREFIX_BYTES.saturating_sub(position))
                        .unwrap_or(bytes.len())
                        .min(bytes.len());
                    first.update(&bytes[..prefix_count]);
                    position += bytes.len() as u64;
                    if let Some(expected) = checksums.get(index) {
                        md5.update(bytes);
                        crc.update(bytes);
                        if position == slice_end {
                            let padding = (self.block_size() - position % self.block_size())
                                % self.block_size();
                            let mut remaining = padding;
                            while remaining > 0 {
                                if cancel.is_cancelled() {
                                    return Err(StorageError::Cancelled.into());
                                }
                                let count = usize::try_from(remaining)
                                    .unwrap_or(ZEROS.len())
                                    .min(ZEROS.len());
                                md5.update(&ZEROS[..count]);
                                crc.update(&ZEROS[..count]);
                                remaining -= count as u64;
                            }
                            blocks[index] = if md5.finalize_reset()[..] == expected.md5
                                && std::mem::take(&mut crc).finalize() == expected.crc32
                            {
                                BlockStatus::Verified
                            } else {
                                crc.reset();
                                BlockStatus::Damaged
                            };
                            index += 1;
                        }
                    }
                }
                complete = artifact.bytes() == file.length
                    && full.finalize()[..] == file.md5
                    && first.finalize()[..] == file.first_16k_md5;
                if index < blocks.len()
                    && position % self.block_size() != 0
                    && position < file.length
                {
                    blocks[index] = BlockStatus::Damaged;
                }
            }
            files.push(FileStatus {
                read: artifact.is_some(),
                artifact,
                complete,
                blocks,
            });
        }
        Ok(Verification { set: self, files })
    }
}
