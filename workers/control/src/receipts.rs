//! Per-job stage receipts and per-route usage attribution.

mod report;

use serde_json::Value;
use worker::{wasm_bindgen::JsValue, AnalyticsEngineDataPointBuilder, Env, Response, Result};

use crate::{db::Db, meter::Meter};
pub use report::route_label;
use report::{receipt, stage, JobRow, StageRow, JOB_COLUMNS, SCHEMA};

const METRICS: &str = "METRICS";

pub async fn record_step(env: &Env, id: &str, phase: &str, meter: &Meter, failed: bool) {
    let Some(started) = meter.started_ms.get() else {
        return;
    };
    let ended = crate::meter::now().max(started);
    let write = async {
        Db::new(env)?
            .sql(
                "INSERT INTO job_stage_receipts (job_id, attempt, stage, steps, failed_steps, bytes, wall_ms,
                   d1_queries, service_calls, wire_bytes, wire_ms, first_ms, last_ms, first_output_ms)
                 SELECT id, attempt, ?2, 1, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12 FROM jobs WHERE id = ?1
                 ON CONFLICT (job_id, attempt, stage) DO UPDATE SET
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
                ],
            )?
            .run()
            .await
    };
    if write.await.is_err() {
        worker::console_warn!("Could not record the stage receipt");
    }
}

async fn job(db: &Db, id: &str) -> Result<Option<JobRow>> {
    db.sql(
        &format!("SELECT {JOB_COLUMNS} FROM jobs WHERE id = ?"),
        &[id.into()],
    )?
    .first(None)
    .await
}

async fn stage_rows(db: &Db, jobs: &str, args: &[JsValue]) -> Result<Vec<StageRow>> {
    db.sql(
        &format!("SELECT * FROM job_stage_receipts WHERE job_id IN ({jobs})"),
        args,
    )?
    .all()
    .await?
    .results()
}

pub async fn show(db: &Db, id: &str) -> Result<Response> {
    let Some(job) = job(db, id).await? else {
        return crate::api::failure("Unknown job", 404);
    };
    let rows = stage_rows(db, "?", &[id.into()]).await?;
    Response::from_json(&receipt(&job, &rows, job.finished.map(|at| at * 1000)))
}

pub async fn list(db: &Db, since_ms: u64, limit: u32) -> Result<Response> {
    let recent = "SELECT id FROM jobs WHERE finished IS NOT NULL AND finished >= ?1
                  ORDER BY finished DESC, sequence DESC LIMIT ?2";
    let args = [((since_ms / 1000) as f64).into(), limit.into()];
    let jobs: Vec<JobRow> = db
        .sql(
            &format!(
                "SELECT {JOB_COLUMNS} FROM jobs WHERE id IN ({recent}) ORDER BY finished DESC, sequence DESC"
            ),
            &args,
        )?
        .all()
        .await?
        .results()?;
    let rows = stage_rows(db, recent, &args).await?;
    let receipts: Vec<_> = jobs
        .iter()
        .map(|job| receipt(job, &rows, job.finished.map(|at| at * 1000)))
        .collect();
    Response::from_json(&serde_json::json!({ "receipts": receipts }))
}

/// Emits the finished job's receipt to Analytics Engine. D1 keeps the receipt itself.
pub async fn finished(env: &Env, db: &Db, id: &str) {
    let Ok(metrics) = env.analytics_engine(METRICS) else {
        return;
    };
    let emit = async {
        let Some(job) = job(db, id).await? else {
            return Ok(());
        };
        let rows = stage_rows(db, "?", &[id.into()]).await?;
        let receipt = receipt(&job, &rows, Some(crate::meter::now()));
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
            ])
            .write_to(&metrics)
    };
    if emit.await.is_err() {
        worker::console_warn!("Could not emit the job receipt");
    }
}

pub fn route(env: &Env, method: &str, label: &str, status: u16, meter: &Meter, started: u64) {
    let Ok(metrics) = env.analytics_engine(METRICS) else {
        return;
    };
    let written = AnalyticsEngineDataPointBuilder::new()
        .indexes([label])
        .add_blob("route")
        .add_blob(method)
        .add_blob(label)
        .add_double(crate::meter::now().saturating_sub(started) as f64)
        .add_double(meter.d1_queries.get())
        .add_double(status)
        .write_to(&metrics);
    if written.is_err() {
        worker::console_warn!("Could not record route usage");
    }
}
