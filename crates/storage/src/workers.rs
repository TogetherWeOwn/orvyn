use std::{collections::BTreeMap, future::Future};

use chrono::{DateTime, Utc};
use futures_util::{stream, StreamExt, TryStreamExt};
use worker::{
    js_sys::Reflect, wasm_bindgen_futures::JsFuture, Bucket, FixedLengthStream, Headers, Method,
    Object, Range, Response, ResponseBody,
};

use crate::{
    check_etag,
    multipart::{check_cancel, MAX_PARTS, SMALLEST_CHUNK},
    s3::{self, S3Http, S3Reply, S3Request, S3Store},
    staging::{begin_recorded, publish_multipart, reserve_publication},
    ByteStream, CancellationToken, CleanupJournal, Destination, MultipartStore, Part, PartChunks,
    PublicationJournal, RangeStore, Result, StagedArtifact, StagingStore, StorageError, PART_SIZE,
};

pub type WorkerDestination<'a, H> = Destination<'a, R2Store, S3Store<WorkerHttp<H>>>;

pub struct R2Store(pub Bucket);

impl R2Store {
    async fn range_object(&self, key: &str, offset: u64, length: usize) -> Result<Object> {
        crate::range::validate_range(offset, length)?;
        self.0
            .get(key)
            .range(Range::OffsetWithLength {
                offset,
                length: length as u64,
            })
            .execute()
            .await
            .map_err(backend("read staged R2 range"))?
            .ok_or(StorageError::MissingObject)
    }

    /// Open a nonempty staged range for native streaming. The caller must
    /// check the length of the consumed body against the requested length.
    pub async fn open_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> Result<worker::web_sys::ReadableStream> {
        let (_, body) = self.open_range_with_metadata(key, offset, length).await?;
        Ok(body)
    }

    /// As [Self::open_range], with the metadata from the same R2 response.
    pub async fn open_range_with_metadata(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> Result<(Object, worker::web_sys::ReadableStream)> {
        if length == 0 {
            return Err(StorageError::Configuration("empty staging stream range"));
        }
        let object = self.range_object(key, offset, length).await?;
        let ResponseBody::Stream(body) = object
            .body()
            .ok_or(StorageError::MissingObject)?
            .response_body()
            .map_err(backend("read staged R2 range"))?
        else {
            return Err(StorageError::MissingObject);
        };
        Ok((object, body))
    }

    /// Starts a final upload that later invocations can continue or clean up.
    pub async fn begin_journaled_publication(
        &self,
        key: &str,
        cancel: &CancellationToken,
        journal: &impl PublicationJournal,
    ) -> Result<String> {
        reserve_publication(self, key, cancel, journal).await?;
        begin_recorded(self, key, async |upload_id: &str| {
            journal.record_upload(key, upload_id).await
        })
        .await
    }

    /// Uploads a part from an owned buffer or a fixed-length stream.
    pub async fn upload_part_body(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        body: impl Into<worker::Data>,
    ) -> Result<String> {
        let error = backend("upload R2 part");
        let upload = self
            .0
            .resume_multipart_upload(key, upload_id)
            .map_err(error)?;
        let part = upload.upload_part(number, body).await.map_err(error)?;
        Ok(part.etag())
    }

    /// Writes a whole object in one request, for data that fits in a single part.
    pub async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<Object> {
        self.put_body(key, bytes).await
    }

    pub async fn put_body(&self, key: &str, body: impl Into<worker::Data>) -> Result<Object> {
        self.0
            .put(key, body)
            .execute()
            .await
            .map_err(backend("put R2 object"))?
            .ok_or(StorageError::MissingObject)
    }

    /// Completes a multipart upload and returns its object metadata, or `None` when the upload
    /// no longer exists, as after an earlier completion of it.
    pub async fn complete_if_open(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[Part],
    ) -> Result<Option<Object>> {
        let error = backend("complete R2 multipart upload");
        let upload = self
            .0
            .resume_multipart_upload(key, upload_id)
            .map_err(error)?;
        let parts = parts
            .iter()
            .map(|part| worker::UploadedPart::new(part.number, part.etag.clone()));
        match upload.complete(parts).await {
            Ok(object) => Ok(Some(object)),
            Err(err) if missing_r2_upload(&err, "completeMultipartUpload: ") => Ok(None),
            Err(err) => Err(error(err)),
        }
    }

    /// Publish an immutable staged artifact using native R2 streams. Parts stay
    /// in the runtime and use the same journal and part size as other outputs.
    pub async fn publish_ranges(
        &self,
        staging: &Self,
        artifact: &StagedArtifact,
        key: &str,
        cancel: &CancellationToken,
        journal: &impl PublicationJournal,
    ) -> Result<()> {
        let bytes = artifact.bytes();
        let count = bytes.div_ceil(PART_SIZE as u64);
        if count == 0 || count > MAX_PARTS as u64 {
            return Err(StorageError::PartLimit(MAX_PARTS));
        }
        reserve_publication(self, key, cancel, journal).await?;
        publish_multipart(self, key, journal, async |id| {
            let error = backend("publish staged R2 ranges");
            let upload = self.0.resume_multipart_upload(key, id).map_err(error)?;
            let parts = stream::iter((0..bytes).step_by(PART_SIZE).enumerate())
                .map(|(index, offset)| {
                    let upload = &upload;
                    async move {
                        check_cancel(cancel)?;
                        let length = (bytes - offset).min(PART_SIZE as u64);
                        let object = staging
                            .0
                            .get(artifact.key())
                            .range(Range::OffsetWithLength { offset, length })
                            .execute()
                            .await
                            .map_err(error)?
                            .ok_or(StorageError::MissingObject)?;
                        check_etag(artifact.etag(), &object.etag())?;
                        if object.size() != bytes {
                            return Err(StorageError::SizeMismatch {
                                expected: bytes,
                                actual: object.size(),
                            });
                        }
                        let ResponseBody::Stream(body) = object
                            .body()
                            .ok_or(StorageError::MissingObject)?
                            .response_body()
                            .map_err(error)?
                        else {
                            return Err(StorageError::MissingObject);
                        };
                        check_cancel(cancel)?;
                        upload
                            .upload_part((index + 1) as u16, body)
                            .await
                            .map_err(error)
                    }
                })
                .buffered(2)
                .try_collect::<Vec<_>>()
                .await?;
            check_cancel(cancel)?;
            upload.complete(parts).await.map_err(error)?;
            Ok(())
        })
        .await
    }
}

impl MultipartStore for R2Store {
    async fn begin(&self, key: &str) -> Result<String> {
        let upload = self
            .0
            .create_multipart_upload(key)
            .execute()
            .await
            .map_err(backend("create R2 multipart upload"))?;
        Ok(upload.upload_id().await)
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        bytes: &[u8],
    ) -> Result<String> {
        self.upload_part_body(key, upload_id, number, bytes.to_vec())
            .await
    }

    async fn upload_owned_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        bytes: Vec<u8>,
    ) -> (Option<Vec<u8>>, Result<String>) {
        let etag = self.upload_part_body(key, upload_id, number, bytes).await;
        (None, etag)
    }

    const STREAMS_PARTS: bool = true;

    async fn upload_stream(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        length: usize,
        chunks: PartChunks,
    ) -> Result<String> {
        let body = part_body(chunks, length).await;
        self.upload_part_body(key, upload_id, number, body).await
    }

    async fn complete(&self, key: &str, upload_id: &str, parts: &[Part]) -> Result<String> {
        let error = backend("complete R2 multipart upload");
        let upload = self
            .0
            .resume_multipart_upload(key, upload_id)
            .map_err(error)?;
        let parts = parts
            .iter()
            .map(|part| worker::UploadedPart::new(part.number, part.etag.clone()));
        let object = upload.complete(parts).await.map_err(error)?;
        Ok(object.etag())
    }

    async fn abort(&self, key: &str, upload_id: &str) -> Result<()> {
        let error = backend("abort R2 multipart upload");
        let upload = self
            .0
            .resume_multipart_upload(key, upload_id)
            .map_err(error)?;
        accept_missing_r2_upload(upload.abort().await).map_err(error)
    }

    async fn put_empty(&self, key: &str) -> Result<()> {
        self.0
            .put(key, Vec::new())
            .execute()
            .await
            .map_err(backend("put empty R2 object"))?;
        Ok(())
    }
}

/// The body of a request for `length` bytes that may still be on their way. The request fails when they end early.
pub async fn part_body(chunks: PartChunks, length: usize) -> worker::Data {
    if length < SMALLEST_CHUNK {
        let bytes = chunks.concat().await;
        if bytes.len() == length {
            return bytes.into();
        }
        return FixedLengthStream::wrap(stream::iter([Ok(bytes)]), length as u64).into();
    }
    FixedLengthStream::wrap(chunks.map(Ok), length as u64).into()
}

fn accept_missing_r2_upload(result: worker::Result<()>) -> worker::Result<()> {
    match result {
        Err(error) if !missing_r2_upload(&error, "abortMultipartUpload: ") => Err(error),
        _ => Ok(()),
    }
}

fn missing_r2_upload(error: &worker::Error, operation: &str) -> bool {
    const NO_SUCH_UPLOAD_CODE: f64 = 10024.0;
    let message = match error {
        worker::Error::UnknownJsError { message, .. } | worker::Error::JsError(message) => {
            message.as_str()
        }
        _ => "",
    };
    // R2's generic binding errors include the numeric code in the message.
    if message.starts_with(operation) && message.ends_with(" (10024)") {
        return true;
    }
    let raw = error.to_js_value();
    let code = Reflect::get(&raw, &"code".into()).ok();
    code.is_some_and(|code| {
        code.as_f64() == Some(NO_SUCH_UPLOAD_CODE) || code.as_string().as_deref() == Some("10024")
    })
}

impl StagingStore for R2Store {
    async fn read(&self, key: &str) -> Result<(String, ByteStream<'_>)> {
        let error = backend("read staged R2 object");
        let object = self.0.get(key).execute().await.map_err(error)?;
        let object = object.ok_or(StorageError::MissingObject)?;
        let stream = object
            .body()
            .ok_or(StorageError::MissingObject)?
            .stream()
            .map_err(error)?;
        let body = stream.map(move |chunk| chunk.map_err(error));
        Ok((object.etag(), Box::pin(body)))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.0
            .delete(key)
            .await
            .map_err(backend("delete staged R2 object"))
    }
}

impl RangeStore for R2Store {
    async fn read_range(&self, key: &str, offset: u64, length: usize) -> Result<Vec<u8>> {
        self.read_staged(key, None, offset, length).await
    }

    async fn read_staged(
        &self,
        key: &str,
        etag: Option<&str>,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>> {
        if length == 0 {
            crate::range::validate_range(offset, length)?;
            return Ok(Vec::new());
        }
        let object = self.range_object(key, offset, length).await?;
        let bytes = read_range_body(&object, length).await?;
        check_etag(etag, &object.etag())?;
        Ok(bytes)
    }

    async fn prepare_range<'a>(
        &'a self,
        key: &'a str,
        etag: Option<&'a str>,
        offset: u64,
        length: usize,
    ) -> Result<impl Future<Output = Result<Vec<u8>>> + 'a> {
        let object = if length == 0 {
            crate::range::validate_range(offset, length)?;
            None
        } else {
            let object = self.range_object(key, offset, length).await?;
            check_etag(etag, &object.etag())?;
            Some(object)
        };
        Ok(PreparedRange(object).read(length))
    }
}

async fn read_range_body(object: &Object, length: usize) -> Result<Vec<u8>> {
    let body = object.body().ok_or(StorageError::MissingObject)?;
    let bytes = body
        .bytes()
        .await
        .map_err(backend("read staged R2 range"))?;
    if bytes.len() != length {
        return Err(StorageError::SizeMismatch {
            expected: length as u64,
            actual: bytes.len() as u64,
        });
    }
    Ok(bytes)
}

struct PreparedRange(Option<Object>);

impl PreparedRange {
    async fn read(mut self, length: usize) -> Result<Vec<u8>> {
        match self.0.take() {
            Some(object) => read_range_body(&object, length).await,
            None => Ok(Vec::new()),
        }
    }
}

impl Drop for PreparedRange {
    fn drop(&mut self) {
        if let Some(body) = self.0.as_ref().and_then(Object::body) {
            if let Ok(ResponseBody::Stream(stream)) = body.response_body() {
                drop(JsFuture::from(stream.cancel()));
            }
        }
    }
}

/// Store cleanup data in the Durable Object that owns the job. Call
/// `cleanup_job` from terminal handling when an invocation was interrupted.
pub struct DurableJournal<'a>(pub &'a worker::Storage);

const JOURNAL_PREFIX: &str = "r2-cleanup:";

impl CleanupJournal for DurableJournal<'_> {
    async fn pending(&self, job_prefix: &str) -> Result<BTreeMap<String, Option<String>>> {
        let prefix = format!("{JOURNAL_PREFIX}{job_prefix}");
        let entries = self
            .0
            .list_with_options(worker::ListOptions::new().prefix(&prefix))
            .await
            .map_err(backend("list staging cleanup records"))?;
        let mut pending = BTreeMap::new();
        for entry in entries.entries() {
            let entry = worker::js_sys::Array::from(
                &entry
                    .map_err(worker::Error::from)
                    .map_err(backend("read staging cleanup record"))?,
            );
            let key = entry
                .get(0)
                .as_string()
                .and_then(|key| key.strip_prefix(JOURNAL_PREFIX).map(str::to_owned))
                .ok_or_else(invalid_record)?;
            let id = entry.get(1).as_string().ok_or_else(invalid_record)?;
            pending.insert(key, (!id.is_empty()).then_some(id));
        }
        Ok(pending)
    }

    async fn track(&self, key: &str, upload_id: Option<&str>) -> Result<()> {
        self.0
            .put(&format!("{JOURNAL_PREFIX}{key}"), upload_id.unwrap_or(""))
            .await
            .map_err(backend("save staging cleanup record"))
    }

    async fn forget(&self, key: &str) -> Result<()> {
        self.0
            .delete(&format!("{JOURNAL_PREFIX}{key}"))
            .await
            .map_err(backend("delete staging cleanup record"))?;
        Ok(())
    }
}

fn invalid_record() -> StorageError {
    StorageError::Backend {
        operation: "read staging cleanup record",
        message: "invalid journal entry".into(),
    }
}

#[allow(async_fn_in_trait, reason = "Workers fetch futures are isolate-local")]
pub trait WorkerFetch {
    async fn send(
        &self,
        url: &str,
        method: Method,
        headers: Headers,
        body: &[u8],
    ) -> worker::Result<Response>;
}

pub struct WorkerHttp<H>(pub H);

impl<H: WorkerFetch> S3Http for WorkerHttp<H> {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(worker::Date::now().as_millis() as i64)
            .expect("JavaScript current date is representable")
    }

    async fn send(&self, request: S3Request<'_>) -> Result<S3Reply> {
        let error = |_| StorageError::Backend {
            operation: "send S3 request",
            message: "Workers fetch failed".into(),
        };
        let headers = Headers::new();
        headers
            .set("authorization", &request.authorization)
            .map_err(error)?;
        headers
            .set("x-amz-date", &request.timestamp)
            .map_err(error)?;
        headers
            .set("x-amz-content-sha256", &request.payload_hash)
            .map_err(error)?;
        for (name, value) in &request.headers {
            headers.set(name, value).map_err(error)?;
        }

        let method = match request.method {
            s3::Method::Head => worker::Method::Head,
            s3::Method::Put => worker::Method::Put,
            s3::Method::Post => worker::Method::Post,
            s3::Method::Delete => worker::Method::Delete,
        };
        if method == worker::Method::Post && !request.body.is_empty() {
            headers
                .set("content-type", "application/xml")
                .map_err(error)?;
        }
        let mut response = self
            .0
            .send(&request.url, method, headers, request.body)
            .await
            .map_err(error)?;
        let status = response.status_code();
        let etag = response.headers().get("etag").map_err(error)?;
        let mut body = Vec::new();
        if matches!(response.body(), worker::ResponseBody::Stream(_)) {
            let mut stream = response.stream().map_err(error)?;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(error)?;
                if body.len() + chunk.len() > 256 * 1024 {
                    return Err(StorageError::S3Response("fetch"));
                }
                body.extend(chunk);
            }
        }
        let body = String::from_utf8(body).map_err(|_| StorageError::S3Response("fetch"))?;
        Ok(S3Reply { status, etag, body })
    }
}

fn backend(operation: &'static str) -> impl Fn(worker::Error) -> StorageError + Copy {
    move |error| StorageError::Backend {
        operation,
        message: error.to_string(),
    }
}

#[cfg(test)]
#[wasm_bindgen_test::wasm_bindgen_test]
#[allow(clippy::unwrap_used, reason = "a panic fails the test")]
fn accepts_only_missing_upload_errors_from_the_r2_abort_binding() {
    for message in [
        "abortMultipartUpload: The specified multipart upload does not exist. (10024)",
        "abortMultipartUpload: NoSuchUpload (10024)",
    ] {
        let error = worker::js_sys::Error::new(message);
        assert!(accept_missing_r2_upload(Err(error.into())).is_ok());
    }

    let structured = worker::js_sys::Error::new("NoSuchUpload");
    Reflect::set(&structured, &"code".into(), &10024.into()).unwrap();
    assert!(accept_missing_r2_upload(Err(structured.into())).is_ok());

    for message in [
        "abortMultipartUpload: Internal Server Error (10001)",
        "abortMultipartUpload: Gateway error referencing 10024",
        "abortMultipartUpload: Object not found (10007)",
    ] {
        let error = worker::js_sys::Error::new(message);
        assert!(accept_missing_r2_upload(Err(error.into())).is_err());
    }
}
