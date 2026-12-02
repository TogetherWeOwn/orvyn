use std::pin::pin;

use futures_util::{
    future::{select, Either},
    stream, StreamExt, TryStreamExt,
};
use md5::{digest::common::hazmat::SerializableState, Digest as _, Md5};
use nzb_storage::{part_range, CancellationToken, RangeStore, StagedArtifact, StorageError};
use serde::{Deserialize, Serialize};

use crate::{
    BlockStatus, Digest, Error, FileStatus, RecoverySet, Result, SliceChecksum, Verification,
};

const STRIPE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_BLOCK_BYTES: u64 = 512 * 1024 * 1024;
const MAX_CHECKSUMS: usize = 256;
const FIRST_BYTES: u64 = 16 * 1024;
/// Block checks in flight beside the whole-file hash chain.
const IN_FLIGHT: usize = 5;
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
    },
}

#[derive(Serialize, Deserialize)]
pub enum VerificationReply {
    Blocks(Vec<BlockStatus>),
    Hash {
        state: Vec<u8>,
        digest: Digest,
        prefix: Option<Digest>,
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
                    || checksums.is_empty()
                    || checksums.len() > MAX_CHECKSUMS
                    || (checksums.len() > 1
                        && block_size.saturating_mul(checksums.len() as u64) > STRIPE_BYTES)
                {
                    return Err(Error::Invalid("verification stripe layout"));
                }
                let mut result = Vec::with_capacity(checksums.len());
                let mut reader = StripeReader {
                    store,
                    key,
                    length: (*available).min(*length),
                    position: 0,
                    data: Vec::new(),
                };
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
                length,
                offset,
                state,
                ..
            } => {
                if *offset > *length
                    || !offset.is_multiple_of(STRIPE_BYTES)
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
                let mut reader = StripeReader {
                    store,
                    key,
                    length: *length,
                    position: 0,
                    data: Vec::new(),
                };
                let end = offset.saturating_add(STRIPE_BYTES).min(*length);
                let mut position = *offset;
                while position < end {
                    check_cancel(cancel)?;
                    let bytes = reader.at(position, end).await?;
                    let prefix_bytes =
                        FIRST_BYTES.saturating_sub(position).min(bytes.len() as u64) as usize;
                    prefix.update(&bytes[..prefix_bytes]);
                    hash.update(bytes);
                    position += bytes.len() as u64;
                }
                Ok(VerificationReply::Hash {
                    state: hash.serialize().to_vec(),
                    digest: hash.finalize().into(),
                    prefix: (*offset == 0).then(|| prefix.finalize().into()),
                })
            }
        }
    }
}

struct StripeReader<'a, S> {
    store: &'a S,
    key: &'a str,
    length: u64,
    position: u64,
    data: Vec<u8>,
}

impl<S: RangeStore> StripeReader<'_, S> {
    async fn at(&mut self, position: u64, end: u64) -> Result<&[u8]> {
        if position < self.position || position - self.position >= self.data.len() as u64 {
            let (offset, bytes) = part_range(position, self.length);
            self.data = Vec::new();
            self.data = self.store.read_range(self.key, offset, bytes).await?;
            if self.data.len() != bytes {
                return Err(Error::Invalid("short verification stripe range"));
            }
            self.position = offset;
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
        mut input_for: impl FnMut(&[u8]) -> Option<(&'a StagedArtifact, Option<&'a DownloadDigest>)>,
        cancel: &CancellationToken,
    ) -> Result<Verification<'a>> {
        let mut statuses = Vec::with_capacity(self.files().len());
        for (index, file) in self.files().iter().enumerate() {
            check_cancel(cancel)?;
            let checksums = if index < self.recoverable_files() {
                &file.slices[..]
            } else {
                &[]
            };
            let Some((source, digest)) = input_for(&file.name) else {
                statuses.push(FileStatus {
                    artifact: None,
                    complete: false,
                    blocks: vec![BlockStatus::Missing; checksums.len()],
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
            // The ordered whole-file hash runs beside the block checks. A file
            // is complete only when every block and the whole-file digests
            // match, so a damaged block makes the rest of the chain moot.
            let hash = async {
                Ok::<_, Error>(
                    source.bytes() == file.length
                        && verify_hash(executor, source, file, cancel).await?,
                )
            };
            let intact =
                |blocks: &[BlockStatus]| blocks.iter().all(|b| *b == BlockStatus::Verified);
            let (blocks, complete) = match select(pin!(blocks), pin!(hash)).await {
                Either::Left((blocks, hash)) => {
                    let blocks: Vec<_> = blocks?;
                    let complete = intact(&blocks) && hash.await?;
                    (blocks, complete)
                }
                Either::Right((complete, blocks)) => {
                    let complete = complete?;
                    let blocks: Vec<_> = blocks.await?;
                    let complete = complete && intact(&blocks);
                    (blocks, complete)
                }
            };
            statuses.push(FileStatus {
                artifact: Some(source),
                complete,
                blocks,
            });
        }
        Ok(Verification {
            set: self,
            files: statuses,
        })
    }
}

pub(crate) async fn verify_hash(
    executor: &impl VerificationExecutor,
    source: &StagedArtifact,
    file: &crate::File,
    cancel: &CancellationToken,
) -> Result<bool> {
    let mut state = None;
    let mut offset = 0;
    loop {
        check_cancel(cancel)?;
        let job = VerificationJob::Hash {
            key: source.key().into(),
            length: file.length,
            offset,
            state,
        };
        let VerificationReply::Hash {
            state: next,
            digest,
            prefix,
        } = executor.verify(job, cancel).await?
        else {
            return Err(Error::Invalid("verification hash response"));
        };
        if offset == 0 && prefix != Some(file.first_16k_md5) {
            return Ok(false);
        }
        offset += STRIPE_BYTES;
        if offset >= file.length {
            return Ok(digest == file.md5);
        }
        state = Some(next);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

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
            }
            .execute(&Fixture, &cancel)
            .await
            .unwrap();
            let VerificationReply::Hash { state, prefix, .. } = result else {
                panic!("expected an MD5 checkpoint");
            };
            assert_eq!(prefix, Some(Md5::digest([0; FIRST_BYTES as usize]).into()));
            let result = VerificationJob::Hash {
                key,
                length,
                offset: STRIPE_BYTES,
                state: Some(state),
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
