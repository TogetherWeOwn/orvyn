//! PAR2 packet indexing, staged-file verification and independent repair stripes.

mod gf;
mod packets;
mod repair;
mod verify;
mod verify_stripes;

#[cfg(target_arch = "wasm32")]
pub mod workers;

pub use packets::{probe_set_id, File, RecoverySet, SliceChecksum};
pub use repair::{InlineExecutor, PartJob, RepairPlan, StripeExecutor, StripeJob};
pub use verify::{BlockStatus, FileStatus, Verification};
pub use verify_stripes::{
    DownloadDigest, VerificationExecutor, VerificationJob, VerificationReply,
};

use nzb_storage::{part_range, RangeStore, StagedArtifact, StorageError};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("PAR2 index is incomplete: {0}")]
    MissingIndex(&'static str),
    #[error("invalid PAR2 data: {0}")]
    Invalid(&'static str),
    #[error("PAR2 limit exceeded: {0}")]
    Limit(&'static str),
    #[error("PAR2 repair needs {missing} independent recovery blocks, {available} available")]
    InsufficientRecovery { missing: usize, available: usize },
    #[error("PAR2 repair needs {missing} blocks, {available} recovery blocks indexed, repair matrix limit {limit}")]
    RepairMatrixLimit {
        missing: usize,
        available: usize,
        limit: usize,
    },
    #[error("repaired file checksum did not match")]
    RepairChecksum,
    #[error("repair worker failed: {0}")]
    Worker(String),
}

const MAX_BLOCKS: usize = 32_768;
const MAX_FILES: usize = 4_096;
type Digest = [u8; 16];

struct Window<'a, S> {
    store: &'a S,
    artifact: &'a StagedArtifact,
    offset: u64,
    buffer: Vec<u8>,
}

impl<'a, S: RangeStore> Window<'a, S> {
    fn new(store: &'a S, artifact: &'a StagedArtifact) -> Self {
        Self {
            store,
            artifact,
            offset: 0,
            buffer: Vec::new(),
        }
    }

    async fn at(&mut self, position: u64, max: usize) -> Result<&[u8]> {
        let Some(remaining) = self.artifact.bytes().checked_sub(position) else {
            return Err(Error::Invalid("object offset"));
        };
        if remaining == 0 {
            return Ok(&[]);
        }
        if position < self.offset || position - self.offset >= self.buffer.len() as u64 {
            let (offset, length) = part_range(position, self.artifact.bytes());
            self.buffer = Vec::new();
            self.buffer = self
                .store
                .read_range(self.artifact.key(), offset, length)
                .await?;
            if self.buffer.len() != length {
                return Err(StorageError::SizeMismatch {
                    expected: length as u64,
                    actual: self.buffer.len() as u64,
                }
                .into());
            }
            self.offset = offset;
        }
        let start = (position - self.offset) as usize;
        let end = start + max.min(self.buffer.len() - start);
        Ok(&self.buffer[start..end])
    }

    async fn fill(&mut self, mut position: u64, mut out: &mut [u8]) -> Result<()> {
        while !out.is_empty() {
            let bytes = self.at(position, out.len()).await?;
            if bytes.is_empty() {
                return Err(Error::Invalid("truncated PAR2 packet"));
            }
            out[..bytes.len()].copy_from_slice(bytes);
            position += bytes.len() as u64;
            out = &mut out[bytes.len()..];
        }
        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
