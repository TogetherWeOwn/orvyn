#![cfg(target_arch = "wasm32")]
// The two entry points share configuration, storage and protocol types. Each
// Wasm link retains only the code reachable from that Worker's exports.
#![cfg_attr(feature = "articles-worker", allow(dead_code))]

mod access;
mod admin;
#[path = "../../analytics.rs"]
mod analytics;
mod api;
mod audit;
mod benchmarks;
mod client_config;
mod client_xml;
mod config;
mod coordinator;
mod credentials;
mod db;
mod diagnostics;
mod download;
mod history;
mod inbox;
mod indexers;
mod integrations;
mod locale;
mod media_duplicates;
mod meter;
mod notifications;
mod orphans;
mod outbound;
mod output;
mod permissions;
mod pipeline;
mod portable_config;
mod provider_usage;
mod queue_files;
mod receipts;
mod runtime;
mod scheduler;
mod staging;
mod ui_assets;
mod window;

use futures_util::{Stream, StreamExt};
use worker::{Context, Env, Error, Request, Response, Result};

pub use download::ProviderConnections;

fn error(message: impl Into<String>) -> Error {
    Error::RustError(message.into())
}

async fn bounded(
    mut body: impl Stream<Item = Result<Vec<u8>>> + Unpin,
    limit: usize,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = body.next().await {
        let chunk = chunk?;
        if chunk.len() > limit - bytes.len() {
            return Err(error("body exceeds size limit"));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg_attr(not(feature = "articles-worker"), worker::event(fetch))]
async fn fetch(request: Request, env: Env, context: Context) -> Result<Response> {
    let started = meter::now();
    let method = request.method().to_string();
    let route = api::route_label(&env, &request);
    let usage = std::rc::Rc::new(meter::Meter::default());
    let mut response = match meter::scope(usage.clone(), api::serve(request, &env, &context)).await
    {
        Ok(response) => response,
        Err(_) => api::failure("Request could not be processed", 503)?,
    };
    receipts::route(
        &env,
        &method,
        &route,
        response.status_code(),
        &usage,
        started,
    );
    let headers = response.headers_mut();
    if !headers.has("cache-control")? {
        headers.set("cache-control", "no-store")?;
    }
    headers.set("x-content-type-options", "nosniff")?;
    headers.set("referrer-policy", "no-referrer")?;
    headers.set("x-frame-options", "DENY")?;
    headers.set(
        "permissions-policy",
        "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
    )?;
    if !headers.has("content-security-policy")? {
        headers.set(
            "content-security-policy",
            "default-src 'none'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",
        )?;
    }
    Ok(response)
}

#[cfg_attr(not(feature = "articles-worker"), worker::event(scheduled))]
async fn scheduled(event: worker::ScheduledEvent, env: Env, _: worker::ScheduleContext) {
    if coordinator::command(&env, coordinator::Command::Wake)
        .await
        .is_err()
    {
        analytics::record_failure(&env, "queue_wake", 500);
        worker::console_error!("Could not wake the download queue");
    }
    if let Ok(db) = db::Db::new(&env) {
        if diagnostics::prune(&db).await.is_err() {
            analytics::record_failure(&env, "diagnostics_prune", 500);
            worker::console_warn!("Could not prune diagnostic events");
        }
        if notifications::events::prune(&db).await.is_err() {
            analytics::record_failure(&env, "notifications_prune", 500);
            worker::console_error!("Could not prune finished notification deliveries");
        }
    }
    if staging::sweep(&env, event.schedule() as u64).await.is_err() {
        analytics::record_failure(&env, "staging_sweep", 500);
        worker::console_error!("Could not sweep orphaned staging objects");
    }
}
