//! PAR2 packet indexing, staged-file verification and independent repair stripes.

mod gf;
mod packets;
mod repair;
mod verify;
mod verify_stripes;

#[cfg(target_arch = "wasm32")]
pub mod workers;

pub use packets::{probe_set_id, File, FileNames, RecoverySet, SliceChecksum};
pub use repair::{InlineExecutor, PartJob, RepairPlan, Span, StripeExecutor, StripeJob};
pub use verify::{BlockStatus, FileStatus, Verification};
pub use verify_stripes::{
    CheckedFile, DownloadDigest, VerificationExecutor, VerificationJob, VerificationReply,
};

use nzb_storage::{part_range, RangeStore, StagedArtifact, StorageError, MAX_RANGE_BYTES};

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

/// Reads per window range, in flight together; a lone range read mostly
/// waits for its first byte. Small objects keep one read.
const WINDOW_READS: u64 = 4;
const MIN_WINDOW_READ: u64 = 1024 * 1024;
const INITIAL_WINDOW: u64 = 64 * 1024;

struct Window<'a, S> {
    store: &'a S,
    artifact: &'a StagedArtifact,
    /// Consecutive pieces of the current range, starting at `offset`.
    offset: u64,
    pieces: Vec<Vec<u8>>,
    /// Length of the next window when the scan reads ahead of itself, so a
    /// PAR2 volume read does not fetch recovery payloads that it will skip.
    /// Each contiguous refill doubles it; `None` reads multipart-aligned parts.
    growth: Option<u64>,
}

impl<'a, S: RangeStore> Window<'a, S> {
    fn new(store: &'a S, artifact: &'a StagedArtifact) -> Self {
        Self {
            store,
            artifact,
            offset: 0,
            pieces: Vec::new(),
            growth: None,
        }
    }

    /// A window that starts small and grows while the scan stays contiguous.
    fn growing(store: &'a S, artifact: &'a StagedArtifact) -> Self {
        Self {
            growth: Some(INITIAL_WINDOW),
            ..Self::new(store, artifact)
        }
    }

    async fn at(&mut self, position: u64, max: usize) -> Result<&[u8]> {
        let Some(remaining) = self.artifact.bytes().checked_sub(position) else {
            return Err(Error::Invalid("object offset"));
        };
        if remaining == 0 {
            return Ok(&[]);
        }
        let held: u64 = self.pieces.iter().map(|piece| piece.len() as u64).sum();
        if position < self.offset || position - self.offset >= held {
            let contiguous = position >= self.offset && position - self.offset == held;
            let (offset, length) = match self.growth {
                Some(next) => {
                    let next = if contiguous { next } else { INITIAL_WINDOW };
                    self.growth = Some((next * 2).min(MAX_RANGE_BYTES as u64));
                    (position, remaining.min(next) as usize)
                }
                None => part_range(position, self.artifact.bytes()),
            };
            self.pieces = Vec::new();
            let piece = (length as u64).div_ceil(WINDOW_READS).max(MIN_WINDOW_READ);
            let (store, key) = (self.store, self.artifact.key());
            self.pieces =
                futures_util::future::try_join_all((0..length as u64).step_by(piece as usize).map(
                    |start| async move {
                        let bytes = piece.min(length as u64 - start) as usize;
                        let data = store.read_range(key, offset + start, bytes).await?;
                        if data.len() != bytes {
                            return Err(Error::from(StorageError::SizeMismatch {
                                expected: bytes as u64,
                                actual: data.len() as u64,
                            }));
                        }
                        Ok(data)
                    },
                ))
                .await?;
            self.offset = offset;
        }
        let mut start = position - self.offset;
        for piece in &self.pieces {
            if start < piece.len() as u64 {
                let start = start as usize;
                let end = start + max.min(piece.len() - start);
                return Ok(&piece[start..end]);
            }
            start -= piece.len() as u64;
        }
        Err(Error::Invalid("object offset"))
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
