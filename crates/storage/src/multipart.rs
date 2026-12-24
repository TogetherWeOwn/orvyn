use std::{
    future::{poll_fn, Future},
    pin::{pin, Pin},
    task::Poll,
};

use futures_util::{
    future::{select, Either},
    stream::{FuturesUnordered, Stream},
    StreamExt,
};

use crate::{fits_in_isolate, CancellationToken, Result, StorageError};

/// All parts except the final remainder have the same size, as R2 requires.
pub const PART_SIZE: usize = 16 * 1024 * 1024;
pub(crate) const MAX_PARTS: usize = 10_000;

#[derive(Clone, Copy)]
pub(crate) struct TransferWindow {
    pub part_size: usize,
    pub buffers: usize,
}

impl TransferWindow {
    pub const SERIAL: Self = Self {
        part_size: PART_SIZE,
        buffers: 1,
    };

    /// Sends fewer parts at once, and then smaller ones, until those on their way fit next to the one that is
    /// being filled. The part limit rules out smaller parts for `bytes` that are unknown or too many.
    pub fn fitted(mut self, bytes: Option<u64>, fits: impl Fn(usize) -> bool) -> Self {
        const SMALLEST_PART: usize = PART_SIZE / 2;
        while self.buffers > 1 && !fits((self.buffers + 1) * self.part_size) {
            self.buffers -= 1;
        }
        if self.part_size > SMALLEST_PART
            && !fits(2 * self.part_size)
            && bytes.is_some_and(|bytes| bytes <= SMALLEST_PART as u64 * MAX_PARTS as u64)
        {
            self.part_size = SMALLEST_PART;
        }
        self
    }
}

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
    /// Uploads a part from a buffer the caller no longer needs. A store that
    /// only borrows the bytes hands the buffer back for reuse.
    async fn upload_owned_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        bytes: Vec<u8>,
    ) -> (Option<Vec<u8>>, Result<String>) {
        let etag = self.upload_part(key, upload_id, number, &bytes).await;
        (Some(bytes), etag)
    }
    /// Returns the ETag of the finished object.
    async fn complete(&self, key: &str, upload_id: &str, parts: &[Part]) -> Result<String>;
    async fn abort(&self, key: &str, upload_id: &str) -> Result<()>;
    async fn put_empty(&self, key: &str) -> Result<()>;
}

#[allow(async_fn_in_trait, reason = "Worker storage futures are isolate-local")]
pub trait StagingStore: MultipartStore {
    /// The object's ETag and body, from one request.
    async fn read(&self, key: &str) -> Result<(String, ByteStream<'_>)>;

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

pub(crate) async fn transfer(
    store: &impl MultipartStore,
    key: &str,
    upload_id: &str,
    input: impl Stream<Item = Result<Vec<u8>>>,
    expected_bytes: Option<u64>,
    cancel: &CancellationToken,
    window: TransferWindow,
) -> Result<(u64, Option<String>)> {
    let window = window.fitted(expected_bytes, fits_in_isolate);
    let mut input = pin!(input);
    let mut uploads = FuturesUnordered::new();
    let mut available = Vec::new();
    let mut buffer = Vec::new();
    let mut parts = Vec::new();
    let mut total_bytes = 0;
    let mut next_number = 1;

    let upload = async |number, bytes: Vec<u8>| match check_cancel(cancel) {
        Ok(()) => {
            let (bytes, etag) = store.upload_owned_part(key, upload_id, number, bytes).await;
            (bytes, etag.map(|etag| Part { number, etag }))
        }
        Err(error) => (Some(bytes), Err(error)),
    };

    let mut result = async {
        loop {
            let cancelled = pin!(cancel.cancelled());
            let next_chunk = pin!(input.next());
            let mut read = pin!(select(cancelled, next_chunk));
            let item = poll_fn(|cx| {
                while let Poll::Ready(Some(uploaded)) = uploads.poll_next_unpin(cx) {
                    let (bytes, part): (Option<Vec<u8>>, Result<Part>) = uploaded;
                    parts.push(part?);
                    recycle(&mut available, bytes);
                }
                read.as_mut().poll(cx).map(Ok)
            })
            .await?;
            let chunk = match item {
                Either::Left(_) => return Err(StorageError::Cancelled),
                Either::Right((Some(chunk), _)) => chunk?,
                Either::Right((None, _)) => break,
            };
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
                    buffer = available.pop().unwrap_or_default();
                    buffer.reserve_exact(window.part_size);
                }
                let count = bytes.len().min(window.part_size - buffer.len());
                buffer.extend_from_slice(&bytes[..count]);
                bytes = &bytes[count..];
                if buffer.len() == window.part_size {
                    check_cancel(cancel)?;
                    uploads.push(upload(
                        part_number(&mut next_number)?,
                        std::mem::take(&mut buffer),
                    ));
                    if uploads.len() == window.buffers {
                        let (bytes, part) = uploads.next().await.expect("an upload was pending");
                        parts.push(part?);
                        recycle(&mut available, bytes);
                    }
                    buffer = available.pop().unwrap_or_default();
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
            uploads.push(upload(part_number(&mut next_number)?, buffer));
        }
        Ok(())
    }
    .await;

    // Keep the first error but always drain the requests before the caller
    // aborts. An outstanding UploadPart can otherwise race the abort.
    while let Some((_, part)) = uploads.next().await {
        if result.is_ok() {
            result = part.map(|part| parts.push(part));
        }
    }
    result?;
    check_cancel(cancel)?;
    let etag = if parts.is_empty() {
        store.abort(key, upload_id).await?;
        check_cancel(cancel)?;
        store.put_empty(key).await?;
        None
    } else {
        parts.sort_unstable_by_key(|part| part.number);
        Some(store.complete(key, upload_id, &parts).await?)
    };
    Ok((total_bytes, etag))
}

fn recycle(available: &mut Vec<Vec<u8>>, bytes: Option<Vec<u8>>) {
    if let Some(mut bytes) = bytes {
        bytes.clear();
        available.push(bytes);
    }
}

fn part_number(next: &mut usize) -> Result<u16> {
    if *next > MAX_PARTS {
        return Err(StorageError::PartLimit(MAX_PARTS));
    }
    let number = *next as u16;
    *next += 1;
    Ok(number)
}
