//! Private service-binding transport for independent repair stripes.

use futures_util::{stream, StreamExt, TryStreamExt};
use nzb_core::observability;
use nzb_storage::{workers::R2Store, CancellationToken, RangeStore, StorageError};
use worker::{Method, Request, RequestInit, Response};

use crate::{
    repair::{MAX_PART_RANGES, MAX_RESPONSE_BYTES},
    BlockStatus, Error, PartJob, Result, StripeExecutor, StripeJob, VerificationExecutor,
    VerificationJob, VerificationReply,
};

mod publish;

const STRIPE_PATH: &str = "/stripe";
const VERIFY_PATH: &str = "/verify";
const PART_PATH: &str = "/part";
const PUBLISH_PATH: &str = "/publish";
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

    async fn copy_part(
        &self,
        job: PartJob,
        cancel: &CancellationToken,
    ) -> Result<(String, Option<u32>)> {
        let body = self
            .call(PART_PATH, serde_json::to_string(&job), cancel, None)
            .await?;
        let reply: PartReply = serde_json::from_slice(&body).map_err(worker_error)?;
        Ok((reply.etag, reply.crc32))
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct PartReply {
    etag: String,
    #[serde(default)]
    crc32: Option<u32>,
}

impl ServiceExecutor {
    /// Upload one part of a final object in the completed bucket from staged
    /// ranges. Returns its ETag and the CRC-32 of the bytes it uploaded.
    pub async fn publish_part(
        &self,
        mut job: PartJob,
        coalesce_reads: bool,
        cancel: &CancellationToken,
        lane: Option<&worker::Stub>,
    ) -> Result<(String, u32)> {
        job.coalesce_reads = coalesce_reads;
        let body = self
            .call(PUBLISH_PATH, serde_json::to_string(&job), cancel, lane)
            .await?;
        let reply: PartReply = serde_json::from_slice(&body).map_err(worker_error)?;
        let crc32 = reply
            .crc32
            .ok_or(Error::Invalid("part reply without a checksum"))?;
        Ok((reply.etag, crc32))
    }

    /// POST a JSON job and return a small response body.
    async fn call(
        &self,
        path: &str,
        job: serde_json::Result<String>,
        cancel: &CancellationToken,
        lane: Option<&worker::Stub>,
    ) -> Result<Vec<u8>> {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(observability::headers().map_err(worker_error)?)
            .with_body(Some(job.map_err(worker_error)?.into()));
        (self.1)();
        let url = format!("https://internal{path}");
        let mut response = match lane {
            Some(lane) => {
                let request = Request::new_with_init(&url, &init).map_err(worker_error)?;
                lane.fetch_with_request(request).await
            }
            None => self.0.fetch(url, Some(init)).await,
        }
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
            .call(VERIFY_PATH, serde_json::to_string(&job), cancel, None)
            .await?;
        serde_json::from_slice(&body).map_err(worker_error)
    }
}

fn worker_error(error: impl std::fmt::Display) -> Error {
    Error::Worker(error.to_string())
}

/// Expose this handler through a private service binding only. Both Workers
/// must use the same job staging bucket and, for `/publish`, the same R2
/// completed bucket.
pub async fn serve(
    mut request: Request,
    store: &R2Store,
    completed: Option<&R2Store>,
    deployment_tag: Option<&str>,
) -> worker::Result<Response> {
    let path = request.path();
    if request.method() != Method::Post
        || !matches!(
            path.as_str(),
            STRIPE_PATH | VERIFY_PATH | PART_PATH | PUBLISH_PATH
        )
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
            Ok(result) => {
                let response = Response::from_json(&result)?;
                if let VerificationReply::Blocks(blocks) = result {
                    let mut verdict = observability::Par2BlockVerdict::default();
                    for block in blocks {
                        match block {
                            BlockStatus::Verified => verdict.verified += 1,
                            BlockStatus::Damaged => verdict.damaged += 1,
                            BlockStatus::Missing => verdict.missing += 1,
                        }
                    }
                    observability::par2_block_verdict(verdict, deployment_tag);
                }
                Ok(response)
            }
            Err(Error::Invalid(_)) => Response::error("invalid verification stripe", 400),
            Err(_) => Response::error("verification execution failed", 502),
        };
    }
    if path == PART_PATH || path == PUBLISH_PATH {
        let Ok(job) = serde_json::from_slice::<PartJob>(&body) else {
            return Response::error("invalid part request", 400);
        };
        let target = if path == PART_PATH {
            job.validate().map(|total| (total, store))
        } else {
            match completed {
                Some(completed) => job.validate_published().map(|total| (total, completed)),
                None => return Response::error("completed bucket unavailable", 503),
            }
        };
        let result = match target {
            Ok((total, target)) => {
                let coalesce = path == PUBLISH_PATH && job.coalesce_reads;
                stream_part(job, total, store, target, coalesce).await
            }
            Err(error) => Err(error),
        };
        return match result {
            Ok((etag, crc32)) => Response::from_json(&PartReply {
                etag,
                crc32: Some(crc32),
            }),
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

/// Upload a part of `target` while its ranges stream in from staging.
/// Returns the part's ETag and the CRC-32 of the bytes it uploaded.
async fn stream_part(
    mut job: PartJob,
    total: usize,
    store: &R2Store,
    target: &R2Store,
    coalesce: bool,
) -> Result<(String, u32)> {
    // The coordinator uploads layouts with more ranges itself.
    if job.ranges.len() > MAX_PART_RANGES {
        return Err(Error::Invalid("repair part layout"));
    }
    if coalesce {
        job.coalesce_published_ranges();
        return publish::stream_part(job, total, store, target).await;
    }

    let reader = R2Store(store.0.clone());
    let ranges = stream::iter(job.ranges)
        .map(move |span| {
            let reader = R2Store(reader.0.clone());
            async move { reader.read_range(&span.key, span.offset, span.length).await }
        })
        .buffered(4);
    let crc = std::rc::Rc::new(std::cell::Cell::new(crc32fast::Hasher::new()));
    let body = ranges
        // Backend error text stays out of the JavaScript stream.
        .map_err(|_| worker::Error::RustError("staging range read failed".into()))
        .inspect_ok({
            let crc = crc.clone();
            move |bytes| {
                let mut hasher = crc.take();
                hasher.update(bytes);
                crc.set(hasher);
            }
        });
    let etag = target
        .upload_part_body(
            &job.key,
            &job.upload_id,
            job.number,
            worker::FixedLengthStream::wrap(body, total as u64),
        )
        .await?;
    Ok((etag, crc.take().finalize()))
}
