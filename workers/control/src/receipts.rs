//! Per-job stage receipts and per-route usage attribution.

mod report;

use std::time::Duration;

use futures_util::future::{select, Either};
use nzb_core::observability::{Observation, Reference};
use serde_json::Value;
use worker::{
    wasm_bindgen::JsValue, AnalyticsEngineDataPointBuilder, Delay, Env, Response, Result,
};

use crate::{analytics::METRICS, db::Db, meter::Meter};
pub use report::route_label;
use report::{group, joined_query, receipt, stage, JobRow, JoinedRow, StageRow, SCHEMA};

// A receipt write must never hold a finished step open or push it past its timeout.
const WRITE_LIMIT_MS: u64 = 2_000;
// Time kept before the step deadline for the Workflow checkpoint.
const CHECKPOINT_MARGIN_MS: u64 = 60_000;

pub async fn record_step(
    env: &Env,
    id: &str,
    phase: &str,
    meter: &Meter,
    deadline: Option<u64>,
    failed: bool,
) {
    let Some(started) = meter.started_ms.get() else {
        return;
    };
    let ended = crate::meter::now().max(started);
    // Without a known step deadline the write is skipped rather than risk a timeout.
    let limit = deadline
        .unwrap_or(0)
        .saturating_sub(CHECKPOINT_MARGIN_MS)
        .saturating_sub(ended)
        .min(WRITE_LIMIT_MS);
    if limit == 0 {
        nzb_core::observability::note("stage_receipt_deadline");
        return;
    }
    let write = async move {
        Db::new(env)?
            .sql(
                "INSERT INTO job_stage_receipts (job_id, attempt, stage, steps, failed_steps, bytes, wall_ms,
                   d1_queries, service_calls, wire_bytes, wire_ms, first_ms, last_ms, first_output_ms,
                   first_output_lag_ms)
                 SELECT id, attempt, ?2, 1, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?14 FROM jobs
                 WHERE id = ?1 AND attempt = ?13
                 ON CONFLICT (job_id, attempt, stage) DO UPDATE SET
                   first_output_lag_ms = CASE WHEN excluded.first_output_ms IS NOT NULL
                     AND (first_output_ms IS NULL OR excluded.first_output_ms < first_output_ms)
                     THEN excluded.first_output_lag_ms ELSE first_output_lag_ms END,
                   steps = steps + 1, failed_steps = failed_steps + excluded.failed_steps,
                   bytes = bytes + excluded.bytes, wall_ms = wall_ms + excluded.wall_ms,
                   d1_queries = d1_queries + excluded.d1_queries,
                   service_calls = service_calls + excluded.service_calls,
                   wire_bytes = wire_bytes + excluded.wire_bytes, wire_ms = wire_ms + excluded.wire_ms,
                   first_ms = min(first_ms, excluded.first_ms), last_ms = max(last_ms, excluded.last_ms),
                   first_output_ms = coalesce(min(first_output_ms, excluded.first_output_ms),
                     first_output_ms, excluded.first_output_ms)",
                &[
                    id.into(),
                    stage(phase).into(),
                    u8::from(failed).into(),
                    (meter.bytes.get() as f64).into(),
                    ((ended - started) as f64).into(),
                    // Count this write too.
                    (meter.d1_queries.get() + 1).into(),
                    meter.service_calls.get().into(),
                    (meter.wire_bytes.get() as f64).into(),
                    (meter.wire_ms.get() as f64).into(),
                    (started as f64).into(),
                    (ended as f64).into(),
                    meter
                        .first_output_ms
                        .get()
                        .map_or(JsValue::NULL, |at| (at as f64).into()),
                    meter.attempt.get().into(),
                    meter
                        .first_output_lag_ms
                        .get()
                        .map_or(JsValue::NULL, |lag| (lag as f64).into()),
                ],
            )?
            .run()
            .await
    };
    match select(
        std::pin::pin!(write),
        Delay::from(Duration::from_millis(limit)),
    )
    .await
    {
        Either::Left((Ok(_), _)) => {}
        _ => nzb_core::observability::note("stage_receipt_write_failed"),
    }
}

// Jobs permanently removed from history stay out of receipts.
async fn receipts(db: &Db, jobs: &str, args: &[JsValue]) -> Result<Vec<(JobRow, Vec<StageRow>)>> {
    let rows: Vec<JoinedRow> = db.sql(&joined_query(jobs), args)?.all().await?.results()?;
    Ok(group(rows))
}

pub async fn show(db: &Db, id: &str) -> Result<Response> {
    let found = receipts(
        db,
        "SELECT * FROM jobs WHERE id = ?1 AND history_removed = 0",
        &[id.into()],
    )
    .await?;
    let Some((job, stages)) = found.first() else {
        return crate::api::failure("Unknown job", 404);
    };
    Response::from_json(&receipt(job, stages, job.finished.map(|at| at * 1000)))
}

pub async fn list(db: &Db, since_ms: u64, limit: u32) -> Result<Response> {
    let found = receipts(
        db,
        "SELECT * FROM jobs WHERE finished IS NOT NULL AND finished >= ?1 AND history_removed = 0
         ORDER BY finished DESC, sequence DESC LIMIT ?2",
        &[(since_ms.div_ceil(1000) as f64).into(), limit.into()],
    )
    .await?;
    let receipts: Vec<_> = found
        .iter()
        .map(|(job, stages)| receipt(job, stages, job.finished.map(|at| at * 1000)))
        .collect();
    Response::from_json(&serde_json::json!({ "receipts": receipts }))
}

/// Record each settled Workflow attempt even when the stage receipt cannot be read.
pub fn job_outcome(env: &Env, job: &crate::db::Job) {
    let cause = job
        .failure_message()
        .and_then(crate::failure::cause)
        .unwrap_or(match job.state.as_str() {
            "completed" => "",
            "deleted" if job.failure.is_none() => "user_cancelled",
            _ => "unattributed",
        });
    let reference = job
        .failure_ref()
        .unwrap_or_else(|| Reference::job(&job.id).step("download pipeline"));
    // Discarded attempts have no history entry. Keep their finish event joinable
    // to the same outcome reference even when Analytics Engine is unavailable.
    if job.state == "deleted" {
        Observation::job_outcome("queue", &job.id, "finish job", Some(reference.clone()))
            .failure_status(200, cause);
    }
    let Ok(metrics) = env.analytics_engine(METRICS) else {
        return;
    };
    let fixture = job.proof_fixture.map(crate::failure::ProofFixture::as_str);
    if AnalyticsEngineDataPointBuilder::new()
        .indexes([job.id.as_str()])
        .add_blob("job-outcome")
        .add_blob(job.state.as_str())
        .add_blob(fixture.unwrap_or("ordinary"))
        .add_blob(cause)
        .add_blob(reference.as_str())
        .add_blob(crate::coordinator::instance_id(job))
        .add_double(f64::from(job.attempt))
        .write_to(&metrics)
        .is_err()
    {
        nzb_core::observability::note("job_outcome_write_failed");
    }
}

/// Emits the finished job's receipt to Analytics Engine from the terminal snapshot, so a retry that
/// starts meanwhile cannot mix attempts. D1 keeps the receipt itself.
pub async fn finished(env: &Env, db: &Db, job: &crate::db::Job, finished_ms: u64) {
    let Ok(metrics) = env.analytics_engine(METRICS) else {
        return;
    };
    let emit = async {
        let stages: Vec<StageRow> = db
            .sql(
                "SELECT * FROM job_stage_receipts WHERE job_id = ?1 AND attempt = ?2",
                &[job.id.as_str().into(), job.attempt.into()],
            )?
            .all()
            .await?
            .results()?;
        let row = JobRow {
            id: job.id.clone(),
            attempt: job.attempt,
            state: job.state.clone(),
            bytes: job.bytes,
            created: job.created,
            finished: Some(finished_ms / 1000),
            started_at_ms: job.started_at_ms,
            benchmark_download_bytes: job.benchmark_download_bytes,
        };
        let receipt = receipt(&row, &stages, Some(finished_ms));
        let number = |value: &Value| value.as_f64().unwrap_or(0.0);
        let stage = |name: &str, field: &str| number(&receipt["stages"][name][field]);
        AnalyticsEngineDataPointBuilder::new()
            .indexes([job.id.as_str()])
            .add_blob("job")
            .add_blob(job.state.as_str())
            .add_blob(SCHEMA)
            .doubles([
                number(&receipt["started_ms"]),
                number(&receipt["finished_ms"]),
                number(&receipt["wall_ms"]),
                number(&receipt["decoded_bytes"]),
                receipt["time_to_first_file_ms"].as_f64().unwrap_or(-1.0),
                stage("fetch", "bytes"),
                stage("fetch", "wall_ms"),
                stage("fetch", "wire_bytes"),
                stage("fetch", "wire_ms"),
                stage("verify", "bytes"),
                stage("verify", "wall_ms"),
                stage("extract", "bytes"),
                stage("extract", "wall_ms"),
                stage("publish", "bytes"),
                stage("publish", "wall_ms"),
                number(&receipt["totals"]["d1_queries"]),
                number(&receipt["totals"]["steps"]),
                number(&receipt["totals"]["failed_steps"]),
                f64::from(job.attempt),
                receipt["first_file_lag_ms"].as_f64().unwrap_or(-1.0),
            ])
            .write_to(&metrics)?;
        // The job point is at Analytics Engine's 20-double limit, so the rest of the wall
        // (setup stages and time outside steps) goes in a companion point with the same index.
        let overhead = |field: &str| receipt["overhead"][field].as_f64().unwrap_or(-1.0);
        AnalyticsEngineDataPointBuilder::new()
            .indexes([job.id.as_str()])
            .add_blob("job-overhead")
            .add_blob(job.state.as_str())
            .add_blob(SCHEMA)
            .doubles([
                number(&receipt["wall_ms"]),
                stage("ingest", "wall_ms"),
                stage("preflight", "wall_ms"),
                overhead("before_first_step_ms"),
                overhead("after_last_step_ms"),
                overhead("outside_steps_ms"),
                number(&receipt["decoded_bytes"]),
                // Matches the job point's attempt, as retries share the index.
                f64::from(job.attempt),
            ])
            .write_to(&metrics)
    };
    if emit.await.is_err() {
        nzb_core::observability::note("job_receipt_write_failed");
    }
}

pub fn route(env: &Env, method: &str, label: &str, status: u16, meter: &Meter, started: u64) {
    let Ok(metrics) = env.analytics_engine(METRICS) else {
        return;
    };
    let mut point = AnalyticsEngineDataPointBuilder::new()
        .indexes([label])
        .add_blob("route")
        .add_blob(method)
        .add_blob(label)
        .add_blob(nzb_core::observability::error_class(status).unwrap_or(""))
        .add_double(crate::meter::now().saturating_sub(started) as f64)
        .add_double(meter.d1_queries.get())
        .add_double(status);
    if let Some(io) = &meter.route_io {
        point = point
            .add_blob(io.action.get())
            .add_double(io.d1.calls.get())
            .add_double(io.d1.ms.get() as f64)
            .add_double(io.r2.calls.get())
            .add_double(io.r2.ms.get() as f64);
    }
    if point.write_to(&metrics).is_err() {
        nzb_core::observability::note("route_usage_write_failed");
    }
}

pub fn route_wake(env: &Env, label: &str, started: u64, woken: bool, retried: bool) {
    let Ok(metrics) = env.analytics_engine(METRICS) else {
        return;
    };
    let written = AnalyticsEngineDataPointBuilder::new()
        .indexes([label])
        .add_blob("route_wake")
        .add_blob(label)
        .add_double(crate::meter::now().saturating_sub(started) as f64)
        .add_double(u8::from(woken))
        .add_double(u8::from(retried))
        .write_to(&metrics);
    if written.is_err() {
        nzb_core::observability::note("route_wake_write_failed");
    }
}
