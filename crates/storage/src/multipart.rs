use std::{
    future::{poll_fn, Future},
    pin::{pin, Pin},
    task::Poll,
};

use futures_channel::mpsc;
use futures_util::{
    future::{select, Either},
    stream::{FuturesUnordered, Stream},
    SinkExt, StreamExt,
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

/// Smaller chunks are gathered into one of at least this size, because each one costs a trip through JavaScript. R2 hands
/// out a stored object in far smaller ones.
pub(crate) const SMALLEST_CHUNK: usize = 256 * 1024;

/// The bytes of one part while they are being produced.
pub type PartChunks = mpsc::Receiver<Vec<u8>>;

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
    /// Whether [Self::upload_stream] sends a part on while the rest of it is still being produced. Such a store never
    /// needs a whole part in memory.
    const STREAMS_PARTS: bool = false;
    /// Uploads a part of `length` bytes. It fails when `chunks` ends early, and drops `chunks` once it has failed.
    async fn upload_stream(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        length: usize,
        chunks: PartChunks,
    ) -> Result<String> {
        let _ = (key, upload_id, number, length, chunks);
        Err(StorageError::Configuration("this store takes whole parts"))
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

/// Uploads `input`, which has to be `bytes` long.
pub(crate) async fn transfer<S: MultipartStore>(
    store: &S,
    key: &str,
    upload_id: &str,
    input: impl Stream<Item = Result<Vec<u8>>>,
    bytes: u64,
    cancel: &CancellationToken,
    window: TransferWindow,
) -> Result<Option<String>> {
    let parts = if S::STREAMS_PARTS {
        stream_parts(store, key, upload_id, pin!(input), bytes, cancel).await?
    } else {
        let window = window.fitted(Some(bytes), fits_in_isolate);
        let (_, parts) =
            buffer_parts(store, key, upload_id, input, Some(bytes), cancel, window).await?;
        parts
    };
    complete(store, key, upload_id, &parts, cancel).await
}

/// Uploads `input` of any length and returns that length. The store gets each part once all of it is in memory.
pub(crate) async fn transfer_unsized(
    store: &impl MultipartStore,
    key: &str,
    upload_id: &str,
    input: impl Stream<Item = Result<Vec<u8>>>,
    cancel: &CancellationToken,
) -> Result<(u64, Option<String>)> {
    let window = TransferWindow::SERIAL.fitted(None, fits_in_isolate);
    let (bytes, parts) = buffer_parts(store, key, upload_id, input, None, cancel, window).await?;
    let etag = complete(store, key, upload_id, &parts, cancel).await?;
    Ok((bytes, etag))
}

async fn complete(
    store: &impl MultipartStore,
    key: &str,
    upload_id: &str,
    parts: &[Part],
    cancel: &CancellationToken,
) -> Result<Option<String>> {
    check_cancel(cancel)?;
    if parts.is_empty() {
        store.abort(key, upload_id).await?;
        check_cancel(cancel)?;
        store.put_empty(key).await?;
        return Ok(None);
    }
    store.complete(key, upload_id, parts).await.map(Some)
}

/// Sends every chunk on as soon as the store takes it, so decoding goes on during the upload.
async fn stream_parts(
    store: &impl MultipartStore,
    key: &str,
    upload_id: &str,
    mut input: Pin<&mut dyn Stream<Item = Result<Vec<u8>>>>,
    expected: u64,
    cancel: &CancellationToken,
) -> Result<Vec<Part>> {
    let mut next = async || match select(pin!(cancel.cancelled()), input.next()).await {
        Either::Left(_) => Err(StorageError::Cancelled),
        Either::Right((chunk, _)) => chunk.transpose(),
    };
    let mut chunk = Vec::new();
    let mut parts = Vec::new();
    let mut next_number = 1;
    let mut sent = 0;
    while sent < expected {
        check_cancel(cancel)?;
        let number = part_number(&mut next_number)?;
        let length = (expected - sent).min(PART_SIZE as u64) as usize;
        let (sender, chunks) = mpsc::channel(0);
        let fill = async {
            let mut sender = sender;
            let end = sent + length as u64;
            let mut gathered = Vec::new();
            while sent < end {
                if chunk.is_empty() {
                    chunk = next().await?.ok_or(StorageError::SizeMismatch {
                        expected,
                        actual: sent,
                    })?;
                    continue;
                }
                let rest = chunk.split_off(chunk.len().min((end - sent) as usize));
                sent += chunk.len() as u64;
                let piece = std::mem::replace(&mut chunk, rest);
                let small = piece.len() < SMALLEST_CHUNK;
                if small {
                    if gathered.is_empty() {
                        gathered.reserve_exact(2 * SMALLEST_CHUNK);
                    }
                    gathered.extend_from_slice(&piece);
                    if gathered.len() < SMALLEST_CHUNK && sent < end {
                        continue;
                    }
                }
                let large = if small { Vec::new() } else { piece };
                for bytes in [std::mem::take(&mut gathered), large] {
                    if !bytes.is_empty() && sender.send(bytes).await.is_err() {
                        // The upload says why it stopped.
                        return Ok(());
                    }
                }
            }
            Ok(())
        };
        // Stop producing as soon as the upload fails, but always wait for the upload to settle
        // when the producer stops first so a late part cannot replace the one that a retry sends.
        let etag = match select(
            pin!(fill),
            pin!(store.upload_stream(key, upload_id, number, length, chunks)),
        )
        .await
        {
            Either::Left((filled, upload)) => {
                let etag = upload.await;
                filled?;
                etag?
            }
            Either::Right((etag, fill)) => {
                let etag = etag?;
                fill.await?;
                etag
            }
        };
        parts.push(Part { number, etag });
    }
    // The input reports a failed checksum after its last byte.
    loop {
        if !chunk.is_empty() {
            return Err(StorageError::SizeMismatch {
                expected,
                actual: expected + chunk.len() as u64,
            });
        }
        match next().await? {
            Some(more) => chunk = more,
            None => return Ok(parts),
        }
    }
}

async fn buffer_parts(
    store: &impl MultipartStore,
    key: &str,
    upload_id: &str,
    input: impl Stream<Item = Result<Vec<u8>>>,
    expected_bytes: Option<u64>,
    cancel: &CancellationToken,
    window: TransferWindow,
) -> Result<(u64, Vec<Part>)> {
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
    parts.sort_unstable_by_key(|part| part.number);
    Ok((total_bytes, parts))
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
