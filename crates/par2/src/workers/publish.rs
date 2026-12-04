use futures_util::future::{join, try_join};
use nzb_storage::{workers::R2Store, StorageError};
use wasm_bindgen::{prelude::*, JsCast};
use worker::{
    js_sys::{Promise, Uint8Array},
    wasm_bindgen_futures::JsFuture,
    web_sys::{
        ReadableStreamByobReader, ReadableStreamGetReaderOptions, ReadableStreamReadResult,
        ReadableStreamReaderMode, WritableStream, WritableStreamDefaultWriter,
    },
    worker_sys::FixedLengthStream,
};

use crate::{repair::Span, Error, PartJob, Result};

const CHUNK_BYTES: u32 = 1024 * 1024;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(extends = WritableStream)]
    type DigestStream;

    #[wasm_bindgen(constructor, js_namespace = crypto, catch)]
    fn new(algorithm: &str) -> std::result::Result<DigestStream, JsValue>;

    #[wasm_bindgen(method, getter)]
    fn digest(this: &DigestStream) -> Promise;

    #[wasm_bindgen(extends = ReadableStreamByobReader)]
    type R2Reader;

    #[wasm_bindgen(method, js_name = readAtLeast)]
    fn read_at_least(this: &R2Reader, bytes: u32, buffer: &Uint8Array) -> Promise;
}

fn stream_error(_: JsValue) -> Error {
    Error::Worker("native publication stream failed".into())
}

/// Copy a validated part without moving the R2 body through Wasm memory.
pub(super) async fn stream_part(
    job: PartJob,
    total: usize,
    store: &R2Store,
    target: &R2Store,
) -> Result<(String, u32)> {
    let output = FixedLengthStream::new(total as u32).map_err(stream_error)?;
    let digest = DigestStream::new("CRC32").map_err(stream_error)?;
    // Attach handlers before any operation can abort the digest.
    let checksum = JsFuture::from(digest.digest());
    let hasher = digest.get_writer().map_err(stream_error)?;
    let writer = output.writable().get_writer().map_err(stream_error)?;

    let upload = async {
        Ok(target
            .upload_part_body(&job.key, &job.upload_id, job.number, output.readable())
            .await?)
    };
    let copy = async {
        let mut buffer = Uint8Array::new_with_length(CHUNK_BYTES.min(total as u32));
        for span in &job.ranges {
            copy_range(store, span, &mut buffer, &writer, &hasher).await?;
        }
        try_join(
            JsFuture::from(writer.close()),
            JsFuture::from(hasher.close()),
        )
        .await
        .map_err(stream_error)?;
        Ok(())
    };
    let (etag, ()) = match try_join(upload, copy).await {
        Ok(result) => result,
        Err(error) => {
            // End both streams if a read, write or upload failed. The caller
            // still owns the multipart upload and its cleanup journal.
            let _ = join(
                JsFuture::from(writer.abort()),
                JsFuture::from(hasher.abort()),
            )
            .await;
            return Err(error);
        }
    };

    let checksum = Uint8Array::new(&checksum.await.map_err(stream_error)?);
    let mut bytes = [0; 4];
    if checksum.length() != bytes.len() as u32 {
        return Err(Error::Worker("invalid native CRC-32 length".into()));
    }
    checksum.copy_to(&mut bytes);
    Ok((etag, u32::from_be_bytes(bytes)))
}

async fn copy_range(
    store: &R2Store,
    span: &Span,
    buffer: &mut Uint8Array,
    writer: &WritableStreamDefaultWriter,
    hasher: &WritableStreamDefaultWriter,
) -> Result<()> {
    let body = store
        .open_range(&span.key, span.offset, span.length)
        .await?;
    let options = ReadableStreamGetReaderOptions::new();
    options.set_mode(ReadableStreamReaderMode::Byob);
    let reader = RangeReader(body.get_reader_with_options(&options).unchecked_into());

    let mut read = 0;
    loop {
        // Once the requested length has been read, require EOF before closing
        // the upload. A short range must not borrow bytes from the next range.
        let remaining = (span.length - read) as u32;
        let length = remaining.clamp(1, buffer.length());
        let result: ReadableStreamReadResult =
            JsFuture::from(reader.0.read_at_least(length, &buffer.subarray(0, length)))
                .await
                .map_err(stream_error)?
                .unchecked_into();
        let chunk = result.get_value().dyn_into::<Uint8Array>().ok();
        let count = chunk.as_ref().map_or(0, Uint8Array::length);
        let done = result.get_done() == Some(true);
        read += count as usize;
        if count > remaining || (!done && count == 0) || (done && read != span.length) {
            return Err(StorageError::SizeMismatch {
                expected: span.length as u64,
                actual: read as u64,
            }
            .into());
        }
        if let Some(chunk) = chunk {
            if count > 0 {
                // Reuse the transferred buffer only after both native writers
                // finish with its bytes, keeping their backpressure coupled.
                try_join(
                    JsFuture::from(writer.write_with_chunk(&chunk)),
                    JsFuture::from(hasher.write_with_chunk(&chunk)),
                )
                .await
                .map_err(stream_error)?;
            }
            *buffer = Uint8Array::new(&chunk.buffer());
        }
        if done {
            return Ok(());
        }
    }
}

struct RangeReader(R2Reader);

impl Drop for RangeReader {
    fn drop(&mut self) {
        // Cancel even when a sibling future caused the transfer to be dropped.
        // The promise also gets a rejection handler if the reader failed.
        drop(JsFuture::from(self.0.cancel()));
    }
}
