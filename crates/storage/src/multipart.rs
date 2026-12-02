use std::pin::{pin, Pin};

use futures_util::{future::select, stream::Stream, StreamExt};

use crate::{CancellationToken, Result, StorageError};

/// All parts except the final remainder have the same size, as R2 requires.
pub const PART_SIZE: usize = 16 * 1024 * 1024;
pub(crate) const MAX_PARTS: usize = 10_000;

pub type ByteStream<'a> = Pin<Box<dyn Stream<Item = Result<Vec<u8>>> + 'a>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Part {
    pub number: u16,
    pub etag: String,
}

/// Multipart operations for one bucket. Abort must succeed if the upload is already absent.
#[allow(async_fn_in_trait, reason = "Worker storage futures are isolate-local")]
pub trait MultipartStore {
    async fn begin(&self, key: &str) -> Result<String>;
    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        bytes: &[u8],
    ) -> Result<String>;
    async fn complete(&self, key: &str, upload_id: &str, parts: &[Part]) -> Result<()>;
    async fn abort(&self, key: &str, upload_id: &str) -> Result<()>;
    async fn put_empty(&self, key: &str) -> Result<()>;
}

#[allow(async_fn_in_trait, reason = "Worker storage futures are isolate-local")]
pub trait StagingStore: MultipartStore {
    async fn read(&self, key: &str) -> Result<ByteStream<'_>>;

    /// Deleting an absent key must succeed.
    async fn delete(&self, key: &str) -> Result<()>;
}

pub(crate) fn check_cancel(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        Err(StorageError::Cancelled)
    } else {
        Ok(())
    }
}

/// Transfer one stream with backpressure. The caller owns aborting on error.
pub(crate) async fn transfer(
    store: &impl MultipartStore,
    key: &str,
    upload_id: &str,
    input: impl Stream<Item = Result<Vec<u8>>>,
    expected_bytes: Option<u64>,
    cancel: &CancellationToken,
) -> Result<u64> {
    let mut input = pin!(input);
    let mut buffer = Vec::new();
    let mut parts = Vec::new();
    let mut total_bytes = 0;

    loop {
        // Only interrupt waiting for input. Let storage operations settle before cleanup.
        let item = match select(pin!(cancel.cancelled()), pin!(input.next())).await {
            futures_util::future::Either::Left(_) => return Err(StorageError::Cancelled),
            futures_util::future::Either::Right((item, _)) => item,
        };
        let Some(chunk) = item else { break };
        let chunk = chunk?;
        total_bytes += chunk.len() as u64;
        if let Some(expected) = expected_bytes {
            if total_bytes > expected {
                return Err(StorageError::SizeMismatch {
                    expected,
                    actual: total_bytes,
                });
            }
        }

        let mut bytes = chunk.as_slice();
        while !bytes.is_empty() {
            if buffer.capacity() == 0 {
                buffer.reserve_exact(PART_SIZE);
            }
            let count = bytes.len().min(PART_SIZE - buffer.len());
            buffer.extend_from_slice(&bytes[..count]);
            bytes = &bytes[count..];
            if buffer.len() == PART_SIZE {
                check_cancel(cancel)?;
                upload_part(store, key, upload_id, &buffer, &mut parts).await?;
                buffer.clear();
            }
        }
    }

    check_cancel(cancel)?;
    if let Some(expected) = expected_bytes {
        if expected != total_bytes {
            return Err(StorageError::SizeMismatch {
                expected,
                actual: total_bytes,
            });
        }
    }
    if !buffer.is_empty() {
        upload_part(store, key, upload_id, &buffer, &mut parts).await?;
    }
    check_cancel(cancel)?;
    if parts.is_empty() {
        store.abort(key, upload_id).await?;
        check_cancel(cancel)?;
        store.put_empty(key).await?;
    } else {
        store.complete(key, upload_id, &parts).await?;
    }
    Ok(total_bytes)
}

async fn upload_part(
    store: &impl MultipartStore,
    key: &str,
    upload_id: &str,
    bytes: &[u8],
    parts: &mut Vec<Part>,
) -> Result<()> {
    if parts.len() == MAX_PARTS {
        return Err(StorageError::PartLimit(MAX_PARTS));
    }
    let number = (parts.len() + 1) as u16;
    let etag = store.upload_part(key, upload_id, number, bytes).await?;
    parts.push(Part { number, etag });
    Ok(())
}
