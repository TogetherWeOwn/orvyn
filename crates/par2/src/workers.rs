//! Private service-binding transport for independent repair stripes.

use futures_util::StreamExt;
use nzb_core::observability;
use nzb_storage::{workers::R2Store, CancellationToken, StorageError};
use worker::{Method, Request, RequestInit, Response};

use crate::{
    repair::MAX_RESPONSE_BYTES, Error, Result, StripeExecutor, StripeJob, VerificationExecutor,
    VerificationJob, VerificationReply,
};

const STRIPE_PATH: &str = "/stripe";
const VERIFY_PATH: &str = "/verify";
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
}

impl VerificationExecutor for ServiceExecutor {
    async fn verify(
        &self,
        job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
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
        let mut response = self
            .0
            .fetch(format!("https://internal{VERIFY_PATH}"), Some(init))
            .await
            .map_err(worker_error)?;
        if response.status_code() != 200 {
            return Err(Error::Worker(format!(
                "verification service returned HTTP {}",
                response.status_code()
            )));
        }
        let mut stream = response.stream().map_err(worker_error)?;
        let mut body = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(worker_error)?;
            if chunk.len() > 8192 - body.len() {
                return Err(Error::Invalid("oversized verification worker response"));
            }
            body.extend(chunk);
        }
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
    if request.method() != Method::Post || !matches!(path.as_str(), STRIPE_PATH | VERIFY_PATH) {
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
    let Ok(job) = serde_json::from_slice::<StripeJob>(&body) else {
        return Response::error("invalid stripe request", 400);
    };
    match job.execute(store, &CancellationToken::new()).await {
        Ok(bytes) => Response::from_bytes(bytes),
        Err(Error::Invalid(_)) => Response::error("invalid stripe", 400),
        Err(_) => Response::error("stripe execution failed", 502),
    }
}
