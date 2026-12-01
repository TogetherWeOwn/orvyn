//! Receipt assembly. Kept free of Worker types so host tests can include it.

use serde::Deserialize;
use serde_json::{json, Map, Value};

pub const SCHEMA: &str = "job-receipt/v1";
const MB: f64 = 1_000_000.0;

pub fn stage(phase: &str) -> &'static str {
    match phase {
        "Reading NZB" => "ingest",
        "Checking article availability" => "preflight",
        "Downloading" => "fetch",
        "Checking PAR2 recovery capacity" | "Verifying and repairing" => "verify",
        "Extracting archives" | "Direct Unpack" => "extract",
        "Preparing output" | "Publishing" => "publish",
        "Retaining failed repair files" => "retain",
        _ => "other",
    }
}

pub const JOB_COLUMNS: &str =
    "id, attempt, state, bytes, created, finished, started_at_ms, benchmark_download_bytes";

#[derive(Deserialize)]
pub struct JobRow {
    pub id: String,
    pub attempt: u32,
    pub state: String,
    pub bytes: u64,
    pub created: u64,
    pub finished: Option<u64>,
    pub started_at_ms: Option<u64>,
    pub benchmark_download_bytes: Option<u64>,
}

#[derive(Default, Deserialize)]
pub struct StageRow {
    pub job_id: String,
    pub attempt: u32,
    pub stage: String,
    pub steps: u64,
    pub failed_steps: u64,
    pub bytes: u64,
    pub wall_ms: u64,
    pub d1_queries: u64,
    pub service_calls: u64,
    pub wire_bytes: u64,
    pub wire_ms: u64,
    pub first_ms: u64,
    pub last_ms: u64,
    pub first_output_ms: Option<u64>,
}

fn rate(bytes: u64, ms: u64) -> Value {
    if bytes == 0 || ms == 0 {
        return Value::Null;
    }
    json!((bytes as f64 / MB / (ms as f64 / 1000.0) * 100.0).round() / 100.0)
}

pub fn receipt(job: &JobRow, rows: &[StageRow], finished_ms: Option<u64>) -> Value {
    let rows: Vec<_> = rows
        .iter()
        .filter(|row| row.job_id == job.id && row.attempt == job.attempt)
        .collect();
    let started_ms = job.started_at_ms.unwrap_or(job.created * 1000);
    let mut stages = Map::new();
    let mut totals = StageRow::default();
    for row in &rows {
        let mut stage = json!({
            "steps": row.steps,
            "failed_steps": row.failed_steps,
            "bytes": row.bytes,
            "wall_ms": row.wall_ms,
            "d1_queries": row.d1_queries,
            "service_calls": row.service_calls,
            "first_ms": row.first_ms,
            "last_ms": row.last_ms,
        });
        if row.stage == "fetch" || row.stage == "preflight" {
            stage["wire_bytes"] = json!(row.wire_bytes);
            stage["wire_ms"] = json!(row.wire_ms);
        }
        if row.stage == "publish" || row.stage == "retain" {
            stage["first_output_ms"] = json!(row.first_output_ms);
        }
        stages.insert(row.stage.clone(), stage);
        totals.steps += row.steps;
        totals.failed_steps += row.failed_steps;
        totals.wall_ms += row.wall_ms;
        totals.d1_queries += row.d1_queries;
        totals.service_calls += row.service_calls;
    }
    let fetch = rows.iter().find(|row| row.stage == "fetch");
    let first_output = rows
        .iter()
        .filter(|row| row.stage == "publish")
        .filter_map(|row| row.first_output_ms)
        .min();
    let decoded = job
        .benchmark_download_bytes
        .or(fetch.map(|row| row.bytes))
        .unwrap_or(0);
    let wall_ms = finished_ms.map(|end| end.saturating_sub(started_ms));
    json!({
        "schema": SCHEMA,
        "job_id": job.id,
        "attempt": job.attempt,
        "state": job.state,
        "started_ms": started_ms,
        "finished_ms": finished_ms,
        "wall_ms": wall_ms,
        "bytes": job.bytes,
        "decoded_bytes": decoded,
        "time_to_first_file_ms": first_output.map(|at| at.saturating_sub(started_ms)),
        "totals": {
            "steps": totals.steps,
            "failed_steps": totals.failed_steps,
            "wall_ms": totals.wall_ms,
            "d1_queries": totals.d1_queries,
            "service_calls": totals.service_calls,
        },
        "stages": stages,
        "rates": {
            "pipeline_mb_s": rate(decoded, wall_ms.unwrap_or(0)),
            "fetch_mb_s": fetch.map_or(Value::Null, |row| {
                rate(row.bytes, row.last_ms.saturating_sub(row.first_ms))
            }),
            "origin_mb_s_per_connection": fetch.map_or(Value::Null, |row| {
                rate(row.wire_bytes, row.wire_ms)
            }),
        },
    })
}

/// Labels a request path for attribution. Segments with digits or capitals are identifiers.
pub fn route_label(path: &str, mode: Option<&str>) -> String {
    if path == "/api" {
        let mode: String = mode
            .unwrap_or("")
            .chars()
            .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
            .take(32)
            .collect();
        return format!("/api?mode={mode}");
    }
    let mut label = String::new();
    for segment in path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .take(6)
    {
        label.push('/');
        if segment.len() > 40
            || segment
                .chars()
                .any(|ch| ch.is_ascii_digit() || ch.is_ascii_uppercase() || !ch.is_ascii())
        {
            label.push_str(":id");
        } else {
            label.extend(
                segment
                    .chars()
                    .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.')),
            );
        }
    }
    if label.is_empty() {
        label.push('/');
    }
    label
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_routes_without_identifiers() {
        assert_eq!(route_label("/api/jobs", None), "/api/jobs");
        assert_eq!(
            route_label("/api/audit/job-63lG6T3rS9", None),
            "/api/audit/:id"
        );
        assert_eq!(
            route_label("/api/jobs/failed-output/job-x1/2", None),
            "/api/jobs/failed-output/:id/:id"
        );
        assert_eq!(route_label("/api", Some("queue")), "/api?mode=queue");
        assert_eq!(route_label("/api", Some("a b/c")), "/api?mode=abc");
        assert_eq!(route_label("", None), "/");
        assert_eq!(route_label("/app.js", None), "/app.js");
    }

    #[test]
    fn maps_phases_to_stages() {
        assert_eq!(stage("Downloading"), "fetch");
        assert_eq!(stage("Direct Unpack"), "extract");
        assert_eq!(stage("Checking PAR2 recovery capacity"), "verify");
        assert_eq!(stage("Publishing"), "publish");
        assert_eq!(stage("Retaining failed repair files"), "retain");
        assert_eq!(stage("Cleaning staging"), "other");
    }

    #[test]
    fn builds_receipt_rates_and_first_file() {
        let job = JobRow {
            id: "job-a".into(),
            attempt: 1,
            state: "completed".into(),
            bytes: 2_000_000,
            created: 1,
            finished: Some(20),
            started_at_ms: Some(10_000),
            benchmark_download_bytes: Some(2_000_000),
        };
        let row = |stage: &str, attempt, bytes, first_output_ms| StageRow {
            job_id: "job-a".into(),
            attempt,
            stage: stage.into(),
            steps: 2,
            bytes,
            wall_ms: 1_000,
            wire_bytes: 2_100_000,
            wire_ms: 500,
            first_ms: 10_000,
            last_ms: 11_000,
            first_output_ms,
            ..StageRow::default()
        };
        let rows = [
            row("fetch", 1, 2_000_000, None),
            row("publish", 1, 1_900_000, Some(15_000)),
            row("fetch", 0, 9, None),
        ];
        let value = receipt(&job, &rows, Some(20_000));
        assert_eq!(value["schema"], SCHEMA);
        assert_eq!(value["wall_ms"], 10_000);
        assert_eq!(value["time_to_first_file_ms"], 5_000);
        assert_eq!(value["stages"]["fetch"]["bytes"], 2_000_000);
        assert_eq!(value["totals"]["steps"], 4);
        assert_eq!(value["rates"]["pipeline_mb_s"], 0.2);
        assert_eq!(value["rates"]["fetch_mb_s"], 2.0);
        assert_eq!(value["rates"]["origin_mb_s_per_connection"], 4.2);
        assert!(value["stages"]["publish"].get("wire_ms").is_none());
    }

    #[test]
    fn receipt_without_steps_has_empty_stages() {
        let job = JobRow {
            id: "job-b".into(),
            attempt: 0,
            state: "queued".into(),
            bytes: 1,
            created: 5,
            finished: None,
            started_at_ms: None,
            benchmark_download_bytes: None,
        };
        let value = receipt(&job, &[], None);
        assert_eq!(value["started_ms"], 5_000);
        assert_eq!(value["stages"], json!({}));
        assert!(value["wall_ms"].is_null());
        assert!(value["rates"]["fetch_mb_s"].is_null());
    }
}
