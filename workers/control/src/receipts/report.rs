use serde::Deserialize;
use serde_json::{json, Map, Value};

use nzb_core::ui_asset_route::{self, AssetFingerprints};

const ASSET_FINGERPRINTS: AssetFingerprints = AssetFingerprints {
    script: env!("DASHBOARD_SCRIPT_HASH"),
    settings: env!("DASHBOARD_SETTINGS_HASH"),
    stylesheet: env!("DASHBOARD_STYLESHEET_HASH"),
    spanish_catalog: env!("DASHBOARD_CATALOG_HASH"),
    spanish_jobs_catalog: env!("DASHBOARD_JOBS_CATALOG_HASH"),
};

pub const SCHEMA: &str = "job-receipt/v1";
const MB: f64 = 1_000_000.0;
const WRITE_LIMIT_MS: u64 = 2_000;
const CHECKPOINT_MARGIN_MS: u64 = 60_000;

pub fn write_budget(deadline: Option<u64>, ended: u64) -> u64 {
    deadline
        .unwrap_or(0)
        .saturating_sub(CHECKPOINT_MARGIN_MS)
        .saturating_sub(ended)
        .min(WRITE_LIMIT_MS)
}

pub fn stage(phase: &str) -> &'static str {
    match phase {
        "Reading NZB" => "ingest",
        "Checking article availability" => "preflight",
        "Downloading" => "fetch",
        "Checking PAR2 recovery capacity" | "Verifying and repairing" => "verify",
        "Extracting archives" | "Direct Unpack" => "extract",
        "Preparing output" | "Publishing" | "Withdrawing early output" => "publish",
        "Retaining failed repair files" => "retain",
        _ => "other",
    }
}

/// The `job_stage_receipts` row that keeps when an attempt finished, in milliseconds. It never
/// shows as a stage. `jobs.finished` has only whole seconds and serves attempts without this row.
pub const FINISH: &str = "finish";

pub fn joined_query(filter: &str) -> String {
    format!(
        "SELECT j.id, j.attempt, j.state, j.bytes, j.created, j.finished_ms, j.started_at_ms,
           j.benchmark_download_bytes, s.stage, s.steps, s.failed_steps, s.bytes AS stage_bytes,
           s.wall_ms, s.d1_queries, s.service_calls, s.wire_bytes, s.wire_ms, s.first_ms, s.last_ms,
           s.first_output_ms, s.first_output_lag_ms
         FROM (SELECT *, coalesce((SELECT last_ms FROM job_stage_receipts WHERE job_id = jobs.id
             AND attempt = jobs.attempt AND stage = '{FINISH}'), finished * 1000) AS finished_ms
           FROM jobs WHERE {filter}) AS j
         LEFT JOIN job_stage_receipts AS s ON s.job_id = j.id AND s.attempt = j.attempt
         ORDER BY j.finished_ms DESC, j.sequence DESC, s.stage"
    )
}

#[derive(Deserialize)]
pub struct JoinedRow {
    id: String,
    attempt: u32,
    state: String,
    bytes: u64,
    created: u64,
    finished_ms: Option<u64>,
    started_at_ms: Option<u64>,
    benchmark_download_bytes: Option<u64>,
    stage: Option<String>,
    steps: Option<u64>,
    failed_steps: Option<u64>,
    stage_bytes: Option<u64>,
    wall_ms: Option<u64>,
    d1_queries: Option<u64>,
    service_calls: Option<u64>,
    wire_bytes: Option<u64>,
    wire_ms: Option<u64>,
    first_ms: Option<u64>,
    last_ms: Option<u64>,
    first_output_ms: Option<u64>,
    first_output_lag_ms: Option<u64>,
}

pub fn group(rows: Vec<JoinedRow>) -> Vec<(JobRow, Vec<StageRow>)> {
    let mut jobs: Vec<(JobRow, Vec<StageRow>)> = Vec::new();
    for row in rows {
        if jobs.last().is_none_or(|(job, _)| job.id != row.id) {
            jobs.push((
                JobRow {
                    id: row.id.clone(),
                    attempt: row.attempt,
                    state: row.state.clone(),
                    bytes: row.bytes,
                    created: row.created,
                    finished_ms: row.finished_ms,
                    started_at_ms: row.started_at_ms,
                    benchmark_download_bytes: row.benchmark_download_bytes,
                },
                Vec::new(),
            ));
        }
        if let (Some(stage), Some((job, stages))) = (row.stage, jobs.last_mut()) {
            stages.push(StageRow {
                job_id: job.id.clone(),
                attempt: job.attempt,
                stage,
                steps: row.steps.unwrap_or(0),
                failed_steps: row.failed_steps.unwrap_or(0),
                bytes: row.stage_bytes.unwrap_or(0),
                wall_ms: row.wall_ms.unwrap_or(0),
                d1_queries: row.d1_queries.unwrap_or(0),
                service_calls: row.service_calls.unwrap_or(0),
                wire_bytes: row.wire_bytes.unwrap_or(0),
                wire_ms: row.wire_ms.unwrap_or(0),
                first_ms: row.first_ms.unwrap_or(0),
                last_ms: row.last_ms.unwrap_or(0),
                first_output_ms: row.first_output_ms,
                first_output_lag_ms: row.first_output_lag_ms,
            });
        }
    }
    jobs
}

#[derive(Deserialize)]
pub struct JobRow {
    pub id: String,
    pub attempt: u32,
    pub state: String,
    pub bytes: u64,
    pub created: u64,
    pub finished_ms: Option<u64>,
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
    #[serde(default)]
    pub first_output_lag_ms: Option<u64>,
}

fn rate(bytes: u64, ms: u64) -> Value {
    if bytes == 0 || ms == 0 {
        return Value::Null;
    }
    json!((bytes as f64 / MB / (ms as f64 / 1000.0) * 100.0).round() / 100.0)
}

fn covered<'a>(rows: impl IntoIterator<Item = &'a StageRow>, start: u64, end: u64) -> u64 {
    let mut spans: Vec<(u64, u64)> = rows
        .into_iter()
        .map(|row| (row.first_ms.max(start), row.last_ms.min(end)))
        .filter(|(first, last)| first < last)
        .collect();
    spans.sort_unstable();
    let (mut total, mut reach) = (0, start);
    for (first, last) in spans {
        if last > reach {
            total += last - first.max(reach);
            reach = last;
        }
    }
    total
}

pub fn receipt(job: &JobRow, rows: &[StageRow]) -> Value {
    let rows: Vec<_> = rows
        .iter()
        .filter(|row| row.job_id == job.id && row.attempt == job.attempt && row.stage != FINISH)
        .collect();
    let finished_ms = job.finished_ms;
    let started_ms = job.started_at_ms.unwrap_or(job.created * 1000);
    let mut stages = Map::new();
    let mut totals = StageRow::default();
    let mut fetch = None;
    let mut first_publish: Option<(u64, Option<u64>)> = None;
    let mut bounds: Option<(u64, u64)> = None;
    for &row in &rows {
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
        match row.stage.as_str() {
            "fetch" | "preflight" => {
                stage["wire_bytes"] = json!(row.wire_bytes);
                stage["wire_ms"] = json!(row.wire_ms);
                if row.stage == "fetch" {
                    fetch.get_or_insert(row);
                }
            }
            "publish" | "retain" => {
                stage["first_output_ms"] = json!(row.first_output_ms);
                stage["first_output_lag_ms"] = json!(row.first_output_lag_ms);
                if let Some(published) = row.first_output_ms.filter(|_| row.stage == "publish") {
                    if first_publish.is_none_or(|(earliest, _)| published < earliest) {
                        first_publish = Some((published, row.first_output_lag_ms));
                    }
                }
            }
            _ => {}
        }
        stages.insert(row.stage.clone(), stage);
        totals.steps += row.steps;
        totals.failed_steps += row.failed_steps;
        totals.wall_ms += row.wall_ms;
        totals.d1_queries += row.d1_queries;
        totals.service_calls += row.service_calls;
        bounds = Some(match bounds {
            Some((first, last)) => (first.min(row.first_ms), last.max(row.last_ms)),
            None => (row.first_ms, row.last_ms),
        });
    }
    let (first_output, first_file_lag) =
        first_publish.map_or((None, None), |(published, lag)| (Some(published), lag));
    let last_volume_landed = first_output
        .zip(first_file_lag)
        .and_then(|(published, lag)| published.checked_sub(lag));
    let decoded = job
        .benchmark_download_bytes
        .or(fetch.map(|row| row.bytes))
        .unwrap_or(0);
    let wall_ms = finished_ms.map(|end| end.saturating_sub(started_ms));
    let overhead = match (bounds, finished_ms) {
        (Some((first, last)), Some(end)) => json!({
            "before_first_step_ms": first.saturating_sub(started_ms),
            "after_last_step_ms": end.saturating_sub(last),
            "outside_steps_ms": end.saturating_sub(started_ms).saturating_sub(covered(rows.iter().copied(), started_ms, end)),
        }),
        _ => Value::Null,
    };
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
        "first_file_lag_ms": first_file_lag,
        "first_file": first_output.map(|published| json!({
            "last_volume_landed_ms": last_volume_landed,
            "published_ms": published,
            "latency_ms": first_file_lag,
        })),
        "totals": {
            "steps": totals.steps,
            "failed_steps": totals.failed_steps,
            "wall_ms": totals.wall_ms,
            "d1_queries": totals.d1_queries,
            "service_calls": totals.service_calls,
        },
        "stages": stages,
        "overhead": overhead,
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

const MODES: &[&str] = &[
    "add_all_orphan",
    "add_orphan",
    "addfile",
    "addurl",
    "auth",
    "cancel_pp",
    "change_cat",
    "change_opts",
    "config",
    "create_backup",
    "del_config",
    "delete_all_orphan",
    "delete_orphan",
    "disconnect",
    "eval_sort",
    "fullstatus",
    "get_cats",
    "get_config",
    "get_files",
    "get_scripts",
    "history",
    "move_nzf_bulk",
    "nzbsearch",
    "pause",
    "pause_pp",
    "queue",
    "reset_quota",
    "restart",
    "resume",
    "resume_pp",
    "retry",
    "retry_all",
    "rss_now",
    "server_stats",
    "set_config",
    "set_config_default",
    "set_pause",
    "showlog",
    "sort",
    "status",
    "switch",
    "test_email",
    "test_indexer",
    "test_prowl",
    "test_pushbullet",
    "test_pushover",
    "test_server",
    "translate",
    "unblock_server",
    "version",
    "warnings",
];

/// Route names are Analytics Engine indexes and must fit in 96 bytes.
pub fn route_label(path: &str, mode: Option<&str>) -> String {
    if path.contains("//") {
        return "unknown".into();
    }
    let path = path.trim_end_matches('/');
    match path {
        "" => "/",
        "/api" => {
            let mode = mode.filter(|mode| MODES.contains(mode)).unwrap_or("other");
            return format!("/api?mode={mode}");
        }
        // Literal API routes in api.rs, admin.rs and permissions.rs.
        "/api/admin"
        | "/api/admin/audit"
        | "/api/admin/backup"
        | "/api/admin/configuration/export"
        | "/api/admin/configuration/import"
        | "/api/admin/credentials/full"
        | "/api/admin/credentials/submit"
        | "/api/admin/egress-probe"
        | "/api/admin/post-processing-pause"
        | "/api/admin/quota"
        | "/api/admin/quota/reset"
        | "/api/admin/restore"
        | "/api/admin/settings-lock"
        | "/api/benchmarks"
        | "/api/benchmarks/run"
        | "/api/categories/rename"
        | "/api/diagnostics"
        | "/api/diagnostics/export"
        | "/api/feeds/activity"
        | "/api/feeds/grab"
        | "/api/feeds/poll"
        | "/api/feeds/preview"
        | "/api/inbox/scan"
        | "/api/indexers/caps"
        | "/api/indexers/grab"
        | "/api/indexers/search"
        | "/api/jobs"
        | "/api/jobs/purge"
        | "/api/jobs/retry"
        | "/api/jobs/selection"
        | "/api/media-client"
        | "/api/notifications/event"
        | "/api/notifications/test"
        | "/api/output/preview"
        | "/api/receipts"
        | "/api/release"
        | "/api/server-stats"
        | "/api/server-stats/reset"
        | "/api/servers/control"
        | "/api/settings"
        | "/api/settings/dashboard"
        | "/api/speedlimit"
        | "/api/submit"
        | "/api/warnings"
        | "/api/webhooks/test" => path,
        _ => match ui_asset_route::route(path, ASSET_FINGERPRINTS) {
            Some((asset, _)) => asset.route_label(),
            None => job_route_label(path).unwrap_or("unknown"),
        },
    }
    .into()
}

fn job_route_label(path: &str) -> Option<&'static str> {
    let (parent, _) = path.rsplit_once('/')?;
    match parent {
        "/api/audit" => Some("/api/audit/:id"),
        "/api/receipts" => Some("/api/receipts/:id"),
        "/api/jobs/retry-index" => Some("/api/jobs/retry-index/:id"),
        "/api/jobs/failed-output" => Some("/api/jobs/failed-output/:id"),
        _ => {
            let (parent, _) = parent.rsplit_once('/')?;
            (parent == "/api/jobs/failed-output").then_some("/api/jobs/failed-output/:id/:id")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn covers_the_union_of_stage_spans() {
        let span = |first_ms, last_ms| StageRow {
            first_ms,
            last_ms,
            ..StageRow::default()
        };
        let rows = [span(2_000, 8_000), span(3_000, 7_000), span(9_000, 12_000)];
        assert_eq!(covered(&rows, 0, 10_000), 7_000);
        assert_eq!(covered(&[], 0, 10_000), 0);
    }

    #[test]
    fn a_receipt_write_waits_only_within_a_known_deadline() {
        let ended = 1_000_000;
        assert_eq!(write_budget(None, 5), 0);
        assert_eq!(write_budget(Some(ended + 60_000), ended), 0);
        assert_eq!(write_budget(Some(ended + 60_500), ended), 500);
        assert_eq!(write_budget(Some(ended + 600_000), ended), 2_000);
    }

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
        assert_eq!(route_label("/api", Some("apikey123")), "/api?mode=other");
        assert_eq!(route_label("/api/jobs/job-fixture", None), "unknown");
        assert_eq!(
            route_label("/translations/es.json", None),
            "/translations/es.json"
        );
        assert_eq!(route_label("", None), "/");
        assert_eq!(route_label("/app.js", None), "/app.js");
    }

    #[test]
    fn unmatched_paths_share_one_bounded_label() {
        let long_path = "/post-processing-pause".repeat(6);
        assert!(long_path.len() > 96);
        assert_eq!(route_label(&long_path, None), "unknown");
        for path in [
            "/api/settings/backup",
            "/api/jobs/selection/preview",
            "/api/audit/job-fixture/extra",
            "/api/jobs/failed-output/job-fixture/2/extra",
            "/api//jobs",
            "/api/jobs//",
        ] {
            assert_eq!(route_label(path, None), "unknown", "{path}");
        }
    }

    #[test]
    fn fingerprinted_assets_keep_their_route_labels() {
        let script = format!("/app.{}.js", env!("DASHBOARD_SCRIPT_HASH"));
        assert_eq!(route_label(&script, None), "/app.js");
        assert_eq!(
            route_label("/translations/es.0000000000000000.json", None),
            "/translations/es.json"
        );
        assert_eq!(route_label("/app.invalid.js", None), "unknown");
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
            finished_ms: Some(20_345),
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
            StageRow {
                first_output_lag_ms: Some(1_200),
                ..row("publish", 1, 1_900_000, Some(15_000))
            },
            row("fetch", 0, 9, None),
            StageRow {
                last_ms: 20_345,
                ..row(FINISH, 1, 0, None)
            },
        ];
        let value = receipt(&job, &rows);
        assert_eq!(value["schema"], SCHEMA);
        assert_eq!(value["wall_ms"], 10_345);
        assert!(value["stages"].get(FINISH).is_none());
        assert_eq!(value["time_to_first_file_ms"], 5_000);
        assert_eq!(value["first_file_lag_ms"], 1_200);
        assert_eq!(
            value["first_file"],
            json!({"last_volume_landed_ms": 13_800, "published_ms": 15_000, "latency_ms": 1_200})
        );
        let unknown_landing = receipt(&job, &[row("publish", 1, 1_900_000, Some(15_000))]);
        assert_eq!(
            unknown_landing["first_file"],
            json!({"last_volume_landed_ms": null, "published_ms": 15_000, "latency_ms": null})
        );
        assert_eq!(value["stages"]["publish"]["first_output_lag_ms"], 1_200);
        assert_eq!(value["stages"]["fetch"]["bytes"], 2_000_000);
        assert_eq!(value["totals"]["steps"], 4);
        assert_eq!(value["rates"]["pipeline_mb_s"], 0.19);
        assert_eq!(value["rates"]["fetch_mb_s"], 2.0);
        assert_eq!(value["rates"]["origin_mb_s_per_connection"], 4.2);
        assert!(value["stages"]["publish"].get("wire_ms").is_none());
        assert_eq!(value["overhead"]["before_first_step_ms"], 0);
        assert_eq!(value["overhead"]["after_last_step_ms"], 9_345);
        assert_eq!(value["overhead"]["outside_steps_ms"], 9_345);
    }

    #[test]
    fn summarizes_current_attempt_with_overlapping_fetch_and_extract() {
        let job = JobRow {
            id: "job-a".into(),
            attempt: 2,
            state: "completed".into(),
            bytes: 2_000_000,
            created: 1,
            finished_ms: Some(11_000),
            started_at_ms: None,
            benchmark_download_bytes: None,
        };
        let row = |stage: &str, first_ms, last_ms| StageRow {
            job_id: job.id.clone(),
            attempt: job.attempt,
            stage: stage.into(),
            steps: 1,
            wall_ms: last_ms - first_ms,
            first_ms,
            last_ms,
            ..StageRow::default()
        };
        let rows = [
            StageRow {
                attempt: 1,
                bytes: 9,
                ..row("fetch", 1_000, 11_000)
            },
            StageRow {
                job_id: "job-b".into(),
                first_output_ms: Some(1_000),
                ..row("publish", 1_000, 11_000)
            },
            StageRow {
                bytes: 2_000_000,
                wire_bytes: 3_000_000,
                wire_ms: 1_000,
                ..row("fetch", 2_000, 6_000)
            },
            row("extract", 3_000, 7_000),
            StageRow {
                failed_steps: 1,
                d1_queries: 3,
                service_calls: 2,
                ..row("verify", 7_000, 8_000)
            },
            StageRow {
                first_output_ms: Some(5_000),
                ..row("retain", 5_000, 6_000)
            },
            StageRow {
                first_output_ms: Some(9_000),
                first_output_lag_ms: Some(500),
                ..row("publish", 8_000, 9_000)
            },
            StageRow {
                first_output_ms: Some(8_500),
                ..row("publish", 8_000, 9_000)
            },
            StageRow {
                first_output_ms: Some(8_500),
                first_output_lag_ms: Some(100),
                ..row("publish", 9_000, 10_000)
            },
            row("publish", 9_000, 10_000),
            StageRow {
                bytes: 1,
                ..row("fetch", 4_000, 5_000)
            },
        ];
        let value = receipt(&job, &rows);
        assert_eq!(value["started_ms"], 1_000);
        assert_eq!(value["decoded_bytes"], 2_000_000);
        assert_eq!(value["rates"]["fetch_mb_s"], 0.5);
        assert_eq!(value["rates"]["origin_mb_s_per_connection"], 3.0);
        assert_eq!(value["stages"]["fetch"]["bytes"], 1);
        assert!(value["stages"]["publish"]["first_output_ms"].is_null());
        assert_eq!(value["time_to_first_file_ms"], 7_500);
        assert_eq!(
            value["first_file"],
            json!({"last_volume_landed_ms": null, "published_ms": 8_500, "latency_ms": null})
        );
        assert_eq!(
            value["totals"],
            json!({"steps": 9, "failed_steps": 1, "wall_ms": 15_000, "d1_queries": 3, "service_calls": 2})
        );
        assert_eq!(
            value["overhead"],
            json!({"before_first_step_ms": 1_000, "after_last_step_ms": 1_000, "outside_steps_ms": 2_000})
        );
    }

    #[test]
    fn groups_joined_rows_by_job() {
        let rows: Vec<JoinedRow> = serde_json::from_value(json!([
            {"id": "job-b", "attempt": 2, "state": "failed", "bytes": 5, "created": 1, "finished_ms": 9_000,
             "started_at_ms": null, "benchmark_download_bytes": null, "stage": "fetch", "steps": 3,
             "failed_steps": 1, "stage_bytes": 4, "wall_ms": 7, "d1_queries": 8, "service_calls": 2,
             "wire_bytes": 6, "wire_ms": 1, "first_ms": 10, "last_ms": 20, "first_output_ms": null},
            {"id": "job-b", "attempt": 2, "state": "failed", "bytes": 5, "created": 1, "finished_ms": 9_000,
             "started_at_ms": null, "benchmark_download_bytes": null, "stage": "verify", "steps": 1,
             "failed_steps": 0, "stage_bytes": 4, "wall_ms": 3, "d1_queries": 2, "service_calls": 1,
             "wire_bytes": 0, "wire_ms": 0, "first_ms": 21, "last_ms": 24, "first_output_ms": null},
            {"id": "job-a", "attempt": 0, "state": "completed", "bytes": 1, "created": 1, "finished_ms": 8_000,
             "started_at_ms": 1000, "benchmark_download_bytes": 1, "stage": null, "steps": null,
             "failed_steps": null, "stage_bytes": null, "wall_ms": null, "d1_queries": null,
             "service_calls": null, "wire_bytes": null, "wire_ms": null, "first_ms": null,
             "last_ms": null, "first_output_ms": null}
        ]))
        .unwrap();
        let jobs = group(rows);
        assert_eq!(jobs.len(), 2);
        assert_eq!((jobs[0].0.id.as_str(), jobs[0].1.len()), ("job-b", 2));
        let value = receipt(&jobs[0].0, &jobs[0].1);
        assert_eq!(value["stages"]["fetch"]["failed_steps"], 1);
        assert_eq!(value["totals"]["d1_queries"], 10);
        assert!(value["time_to_first_file_ms"].is_null());
        assert_eq!((jobs[1].0.id.as_str(), jobs[1].1.len()), ("job-a", 0));
        assert!(receipt(&jobs[1].0, &jobs[1].1)["overhead"].is_null());
    }

    #[test]
    fn receipt_without_steps_has_empty_stages() {
        let job = JobRow {
            id: "job-b".into(),
            attempt: 0,
            state: "queued".into(),
            bytes: 1,
            created: 5,
            finished_ms: None,
            started_at_ms: None,
            benchmark_download_bytes: None,
        };
        let value = receipt(&job, &[]);
        assert_eq!(value["started_ms"], 5_000);
        assert_eq!(value["stages"], json!({}));
        assert!(value["wall_ms"].is_null());
        assert!(value["overhead"].is_null());
        assert!(value["rates"]["fetch_mb_s"].is_null());
    }
}
