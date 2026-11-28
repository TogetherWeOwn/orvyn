//! Private service-binding transport for independent repair stripes.

use futures_util::StreamExt;
use nzb_storage::{workers::R2Store, CancellationToken, StorageError};
use worker::{Method, Request, RequestInit, Response};

use crate::{repair::MAX_RESPONSE_BYTES, Error, Result, StripeExecutor, StripeJob};

const PATH: &str = "/stripe";
const MAX_REQUEST: usize = 1024 * 1024;

pub struct ServiceExecutor(pub worker::Fetcher);

impl StripeExecutor for ServiceExecutor {
    async fn execute(&self, job: StripeJob, cancel: &CancellationToken) -> Result<Vec<u8>> {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let mut init = RequestInit::new();
        init.with_method(Method::Post).with_body(Some(
            serde_json::to_string(&job).map_err(worker_error)?.into(),
        ));
        let response = self
            .0
            .fetch(format!("https://internal{PATH}"), Some(init))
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

fn worker_error(error: impl std::fmt::Display) -> Error {
    Error::Worker(error.to_string())
}

/// Expose this handler through a private service binding only. Both Workers
/// must use the same job staging bucket.
pub async fn serve(mut request: Request, store: &R2Store) -> worker::Result<Response> {
    if request.method() != Method::Post || request.path() != PATH {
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
    let Ok(job) = serde_json::from_slice::<StripeJob>(&body) else {
        return Response::error("invalid stripe request", 400);
    };
    match job.execute(store, &CancellationToken::new()).await {
        Ok(bytes) => Response::from_bytes(bytes),
        Err(Error::Invalid(_)) => Response::error("invalid stripe", 400),
        Err(_) => Response::error("stripe execution failed", 502),
    }
}
