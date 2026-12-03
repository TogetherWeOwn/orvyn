//! Private service-binding transport for independent repair stripes.

use futures_util::StreamExt;
use nzb_core::observability;
use nzb_storage::{workers::R2Store, CancellationToken, RangeStore, StorageError};
use worker::{Method, Request, RequestInit, Response};

use crate::{
    repair::{MAX_PART_RANGES, MAX_RESPONSE_BYTES},
    Error, PartJob, Result, StripeExecutor, StripeJob, VerificationExecutor, VerificationJob,
    VerificationReply,
};

const STRIPE_PATH: &str = "/stripe";
const VERIFY_PATH: &str = "/verify";
const PART_PATH: &str = "/part";
const MAX_REQUEST: usize = 1024 * 1024;

/// The callback runs once per service request so callers can attribute usage.
pub struct ServiceExecutor(pub worker::Fetcher, pub fn());

impl StripeExecutor for ServiceExecutor {
    async fn execute(&self, job: StripeJob, cancel: &CancellationToken) -> Result<Vec<u8>> {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(observability::headers().map_err(worker_error)?)
            .with_body(Some(
                serde_json::to_string(&job).map_err(worker_error)?.into(),
            ));
        (self.1)();
        let response = self
            .0
            .fetch(format!("https://internal{STRIPE_PATH}"), Some(init))
            .await
            .map_err(worker_error)?;
        let mut response = response;
        if response.status_code() != 200 {
            return Err(Error::Worker(format!(
                "stripe service returned HTTP {}",
                response.status_code()
            )));
        }
        let mut body = response.stream().map_err(worker_error)?;
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(worker_error)?;
            if chunk.len() > MAX_RESPONSE_BYTES - bytes.len() {
                return Err(Error::Invalid("oversized repair worker response"));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    async fn copy_part(&self, job: PartJob, cancel: &CancellationToken) -> Result<String> {
        let body = self
            .call(PART_PATH, serde_json::to_string(&job), cancel)
            .await?;
        let reply: PartReply = serde_json::from_slice(&body).map_err(worker_error)?;
        Ok(reply.etag)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct PartReply {
    etag: String,
}

impl ServiceExecutor {
    /// POST a JSON job and return a small response body.
    async fn call(
        &self,
        path: &str,
        job: serde_json::Result<String>,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(observability::headers().map_err(worker_error)?)
            .with_body(Some(job.map_err(worker_error)?.into()));
        (self.1)();
        let mut response = self
            .0
            .fetch(format!("https://internal{path}"), Some(init))
            .await
            .map_err(worker_error)?;
        if response.status_code() != 200 {
            return Err(Error::Worker(format!(
                "PAR2 service {path} returned HTTP {}",
                response.status_code()
            )));
        }
        let mut stream = response.stream().map_err(worker_error)?;
        let mut body = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(worker_error)?;
            if chunk.len() > 8192 - body.len() {
                return Err(Error::Invalid("oversized PAR2 worker response"));
            }
            body.extend(chunk);
        }
        Ok(body)
    }
}

impl VerificationExecutor for ServiceExecutor {
    async fn verify(
        &self,
        job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
        let body = self
            .call(VERIFY_PATH, serde_json::to_string(&job), cancel)
            .await?;
        serde_json::from_slice(&body).map_err(worker_error)
    }
}

fn worker_error(error: impl std::fmt::Display) -> Error {
    Error::Worker(error.to_string())
}

/// Expose this handler through a private service binding only. Both Workers
/// must use the same job staging bucket.
pub async fn serve(mut request: Request, store: &R2Store) -> worker::Result<Response> {
    let path = request.path();
    if request.method() != Method::Post
        || !matches!(path.as_str(), STRIPE_PATH | VERIFY_PATH | PART_PATH)
    {
        return Response::error("route not found", 404);
    }
    let mut stream = request.stream()?;
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if chunk.len() > MAX_REQUEST - body.len() {
            return Response::error("stripe request too large", 413);
        }
        body.extend_from_slice(&chunk);
    }
    if path == VERIFY_PATH {
        let Ok(job) = serde_json::from_slice::<VerificationJob>(&body) else {
            return Response::error("invalid verification request", 400);
        };
        return match job.execute(store, &CancellationToken::new()).await {
            Ok(result) => Response::from_json(&result),
            Err(Error::Invalid(_)) => Response::error("invalid verification stripe", 400),
            Err(_) => Response::error("verification execution failed", 502),
        };
    }
    if path == PART_PATH {
        let Ok(job) = serde_json::from_slice::<PartJob>(&body) else {
            return Response::error("invalid part request", 400);
        };
        return match stream_part(job, store).await {
            Ok(etag) => Response::from_json(&PartReply { etag }),
            Err(Error::Invalid(_)) => Response::error("invalid part", 400),
            Err(_) => Response::error("part upload failed", 502),
        };
    }
    let Ok(job) = serde_json::from_slice::<StripeJob>(&body) else {
        return Response::error("invalid stripe request", 400);
    };
    match job.execute(store, &CancellationToken::new()).await {
        Ok(bytes) => Response::from_bytes(bytes),
        Err(Error::Invalid(_)) => Response::error("invalid stripe", 400),
        Err(_) => Response::error("stripe execution failed", 502),
    }
}

/// Upload a part while its ranges stream in, so a request holds at most four
/// 1 MiB range reads instead of the whole part.
async fn stream_part(job: PartJob, store: &R2Store) -> Result<String> {
    let total = job.validate()?;
    // The coordinator uploads layouts with more ranges itself.
    if job.ranges.len() > MAX_PART_RANGES {
        return Err(Error::Invalid("repair part layout"));
    }
    let bucket = store.0.clone();
    let reader = R2Store(store.0.clone());
    let body = futures_util::stream::iter(job.ranges)
        .map(move |span| {
            let reader = R2Store(reader.0.clone());
            async move {
                // Backend error text stays out of the JavaScript stream.
                match reader.read_range(&span.key, span.offset, span.length).await {
                    Ok(bytes) if bytes.len() == span.length => Ok(bytes),
                    _ => Err(worker::Error::RustError("staging range read failed".into())),
                }
            }
        })
        .buffered(4);
    let upload = bucket
        .resume_multipart_upload(&job.key, &job.upload_id)
        .map_err(worker_error)?;
    let part = upload
        .upload_part(
            job.number,
            worker::FixedLengthStream::wrap(body, total as u64),
        )
        .await
        .map_err(worker_error)?;
    Ok(part.etag())
}
