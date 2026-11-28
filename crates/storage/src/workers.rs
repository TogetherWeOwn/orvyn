//! Cloudflare bindings for R2 storage, Durable Object cleanup records and S3 fetch.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use worker::{
    js_sys::{Reflect, Uint8Array},
    Bucket, Fetch, Headers, Request, RequestInit, RequestRedirect,
};

use crate::{
    s3::{self, S3Http, S3Reply, S3Request, S3Store},
    ByteStream, CleanupJournal, Destination, MultipartStore, Part, RangeStore, Result,
    StagingStore, StorageError,
};

pub type WorkerDestination<'a> = Destination<'a, R2Store, S3Store<WorkerHttp>>;

pub struct R2Store(pub Bucket);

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
        let error = backend("upload R2 part");
        let upload = self
            .0
            .resume_multipart_upload(key, upload_id)
            .map_err(error)?;
        let part = upload
            .upload_part(number, bytes.to_vec())
            .await
            .map_err(error)?;
        Ok(part.etag())
    }

    async fn complete(&self, key: &str, upload_id: &str, parts: &[Part]) -> Result<()> {
        let error = backend("complete R2 multipart upload");
        let upload = self
            .0
            .resume_multipart_upload(key, upload_id)
            .map_err(error)?;
        let parts = parts
            .iter()
            .map(|part| worker::UploadedPart::new(part.number, part.etag.clone()));
        upload.complete(parts).await.map_err(error)?;
        Ok(())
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

fn accept_missing_r2_upload(result: worker::Result<()>) -> worker::Result<()> {
    const NO_SUCH_UPLOAD_CODE: f64 = 10024.0;
    let Err(error) = result else {
        return Ok(());
    };

    let message = match &error {
        worker::Error::UnknownJsError { message, .. } | worker::Error::JsError(message) => {
            message.as_str()
        }
        _ => "",
    };
    // R2's generic binding errors include the numeric code in the message.
    if message.starts_with("abortMultipartUpload: ") && message.ends_with(" (10024)") {
        return Ok(());
    }
    // Keep the original JS object so a structured numeric code is also recognized.
    let raw = error.to_js_value();
    let code = Reflect::get(&raw, &"code".into()).ok();
    if code.is_some_and(|code| {
        code.as_f64() == Some(NO_SUCH_UPLOAD_CODE) || code.as_string().as_deref() == Some("10024")
    }) {
        Ok(())
    } else {
        Err(error)
    }
}

impl StagingStore for R2Store {
    async fn read(&self, key: &str) -> Result<ByteStream<'_>> {
        let error = backend("read staged R2 object");
        let object = self.0.get(key).execute().await.map_err(error)?;
        let stream = object
            .as_ref()
            .and_then(worker::Object::body)
            .ok_or(StorageError::MissingObject)?
            .stream()
            .map_err(error)?;
        Ok(Box::pin(stream.map(move |chunk| chunk.map_err(error))))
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
        use worker::Range;

        crate::range::validate_range(offset, length)?;
        if length == 0 {
            return Ok(Vec::new());
        }
        let error = backend("read staged R2 range");
        let object = self
            .0
            .get(key)
            .range(Range::OffsetWithLength {
                offset,
                length: length as u64,
            })
            .execute()
            .await
            .map_err(error)?
            .ok_or(StorageError::MissingObject)?;
        let body = object.body().ok_or(StorageError::MissingObject)?;
        let bytes = body.bytes().await.map_err(error)?;
        if bytes.len() != length {
            return Err(StorageError::SizeMismatch {
                expected: length as u64,
                actual: bytes.len() as u64,
            });
        }
        Ok(bytes)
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

pub struct WorkerHttp;

impl S3Http for WorkerHttp {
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

        let method = match request.method {
            s3::Method::Put => worker::Method::Put,
            s3::Method::Post => worker::Method::Post,
            s3::Method::Delete => worker::Method::Delete,
        };
        if method == worker::Method::Post && !request.body.is_empty() {
            headers
                .set("content-type", "application/xml")
                .map_err(error)?;
        }
        let mut init = RequestInit::new();
        init.with_method(method)
            .with_headers(headers)
            .with_redirect(RequestRedirect::Manual);
        // Fetch supplies Host from the signed URL.
        if !request.body.is_empty() {
            init.with_body(Some(Uint8Array::from(request.body).into()));
        }
        let request = Request::new_with_init(&request.url, &init).map_err(error)?;
        let mut response = Fetch::Request(request).send().await.map_err(error)?;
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
