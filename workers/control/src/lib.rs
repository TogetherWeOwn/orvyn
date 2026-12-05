#![cfg(target_arch = "wasm32")]
// The Control, archive and Articles modules share configuration, storage and
// protocol types. Each Wasm link retains code reachable from its own exports.
#![allow(dead_code)]

mod archive_client;
#[cfg(feature = "archive-worker")]
mod archive_intake;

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
mod failure;
mod feed_document;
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
mod part_crc;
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
use nzb_core::observability::{self, Observation};
use worker::{Context, Env, Error, Request, Response, Result};

#[cfg(feature = "articles-worker")]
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

#[cfg_attr(
    not(any(feature = "articles-worker", feature = "archive-worker")),
    worker::event(fetch)
)]
async fn fetch(request: Request, env: Env, context: Context) -> Result<Response> {
    let method = request.method().to_string();
    let route = api::route_label(&env, &request);
    let observation = Observation::request("control", route.clone(), &request, false);
    observation.start();
    let page = api::accepts_error_page(&env, &request);
    let usage = std::rc::Rc::new(meter::Meter {
        route_io: matches!(
            route.as_str(),
            "/api?mode=addfile" | "/api?mode=history" | "/api?mode=queue"
        )
        .then(meter::RouteIo::default),
        ..Default::default()
    });
    let mut response = observability::scope(Some(observation.clone()), async {
        let response = match meter::scope(usage.clone(), api::serve(request, &env, &context)).await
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
            observation.started_ms(),
        );
        Ok::<_, Error>(response)
    })
    .await?;
    let status = response.status_code();
    if page && status >= 400 {
        response = api::error_page(response, observation.reference(), &env).await?;
    }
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
    let response = observation.with_reference(response)?;
    observation.finish_operation(status, "response_ready");
    Ok(response)
}

#[cfg_attr(
    not(any(feature = "articles-worker", feature = "archive-worker")),
    worker::event(scheduled)
)]
async fn scheduled(event: worker::ScheduledEvent, env: Env, _: worker::ScheduleContext) {
    let observation = Observation::background("control", "scheduled maintenance");
    let failed = observability::scope(
        Some(observation.clone()),
        maintenance(&env, event.schedule() as u64),
    )
    .await;
    // Keep an Analytics Engine write failure out of the tick's observation.
    for &task in &failed {
        analytics::record_failure(&env, task, 500);
    }
    observation.finish_with_failed_tasks(&failed);
}

async fn maintenance(env: &Env, scheduled_at: u64) -> Vec<&'static str> {
    let mut failed = Vec::new();
    if coordinator::command(env, coordinator::Command::Wake)
        .await
        .is_err()
    {
        failed.push("queue_wake");
    }
    let Ok(db) = db::Db::new(env) else {
        // Both prunes and the sweep's ownership checks depend on this binding.
        failed.push("d1_binding");
        return failed;
    };
    let diagnostic_cutoff = diagnostics::retention_cutoff();
    let notification_cutoff = notifications::events::retention_cutoff();
    // Both ranges are indexed. If the read fails, let the original deletes
    // determine which tasks failed and keep the two prunes independent.
    let due = retention_due(&db, diagnostic_cutoff, notification_cutoff).await;
    if due.as_ref().is_none_or(|due| due.diagnostics_due != 0)
        && diagnostics::prune(&db, diagnostic_cutoff).await.is_err()
    {
        failed.push("diagnostics_prune");
    }
    // Warning dismissals have no expiry index. Scan them on the first
    // scheduled quarter of each hour while keeping notification expiry prompt.
    let warnings_due = (scheduled_at / (15 * 60 * 1000)).is_multiple_of(4);
    if notifications::events::prune(
        &db,
        notification_cutoff,
        due.is_none_or(|due| due.notifications_due != 0),
        warnings_due,
    )
    .await
    .is_err()
    {
        failed.push("notifications_prune");
    }
    if staging::sweep(env, &db, scheduled_at).await.is_err() {
        failed.push("staging_sweep");
    }
    failed
}

#[derive(serde::Deserialize)]
struct RetentionDue {
    diagnostics_due: u8,
    notifications_due: u8,
}

async fn retention_due(
    db: &db::Db,
    diagnostic_cutoff: u64,
    notification_cutoff: u64,
) -> Option<RetentionDue> {
    db.sql(
        "SELECT EXISTS (SELECT 1 FROM diagnostic_events WHERE minute < ?1) AS diagnostics_due,
                EXISTS (SELECT 1 FROM service_notifications WHERE finished > 0 AND finished < ?2)
                    AS notifications_due",
        &[
            (diagnostic_cutoff as f64).into(),
            (notification_cutoff as f64).into(),
        ],
    )
    .ok()?
    .first::<RetentionDue>(None)
    .await
    .ok()
    .flatten()
}
