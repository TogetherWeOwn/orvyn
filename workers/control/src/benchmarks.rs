use futures_util::{
    future::{select, Either},
    StreamExt,
};
use js_sys::Date;
use nzb_storage::{workers::R2Store, MultipartStore, Part, StagingStore};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use wasm_bindgen::JsValue;
use worker::{Delay, Env, Response, Result};

use crate::{db::Db, error};

mod analytics;

const DAY_MS: u64 = 86_400_000;
const WINDOW_STEP_MS: u64 = 300_000;
const MB: f64 = 1_000_000.0;
const GB: f64 = 1_000_000_000.0;
const R2_CLASS_A_RATE: f64 = 4.50 / MB;
const R2_CLASS_B_RATE: f64 = 0.36 / MB;
const ARTICLE_BYTES: usize = 256 * 1024;
const BENCHMARK_BYTES: usize = 16 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
struct Downloads {
    completed_jobs: u32,
    measured_jobs: u32,
    failed_jobs: u32,
    decoded_bytes: f64,
}

pub async fn live(env: &Env, db: &Db) -> Result<Response> {
    let now = Date::now() as u64;
    // Use a closed window and allow at least five minutes for analytics ingestion.
    let end = (now / WINDOW_STEP_MS * WINDOW_STEP_MS).saturating_sub(WINDOW_STEP_MS);
    let start = end.saturating_sub(DAY_MS);
    let (download, usage) =
        futures_util::future::join(downloads(db, start, end), analytics::usage(env, start, end))
            .await;
    let (downloads, rate) = download?;
    let gb = downloads.decoded_bytes / GB;
    let complete_measurement = downloads.completed_jobs == downloads.measured_jobs && gb > 0.0;
    let per_gb = |number: f64| complete_measurement.then(|| number / gb);
    let estimated_cost = match (&usage.workers, &usage.durable_objects, &usage.r2) {
        (Some(workers), Some(objects), Some(r2))
            if downloads.completed_jobs == downloads.measured_jobs
                && r2.unclassified_ops == 0.0 =>
        {
            let cost = workers.operations * (0.30 / MB)
                + workers.milliseconds * (0.02 / MB)
                + objects.operations * (0.15 / MB)
                + objects.milliseconds / 1000.0 * 0.128 * (12.50 / MB)
                + r2.class_a_ops * R2_CLASS_A_RATE
                + r2.class_b_ops * R2_CLASS_B_RATE;
            per_gb(cost)
        }
        _ => None,
    };
    let r2_rates = usage.r2.as_ref().map(|r2| {
        json!({
            "class_a": per_gb(r2.class_a_ops),
            "class_b": per_gb(r2.class_b_ops),
        })
    });
    Response::from_json(&json!({
        "window": { "start_ms": start, "end_ms": end },
        "downloads": downloads,
        "live_throughput_mb_s": rate as f64 / MB,
        "usage": usage,
        "r2_ops_per_gb": r2_rates,
        "estimated_usd_per_gb": estimated_cost,
        "pricing_model": "cloudflare_standard_marginal_compute_and_operations",
    }))
}

async fn downloads(db: &Db, start: u64, end: u64) -> Result<(Downloads, u64)> {
    let downloads: Downloads = db
        .sql(
            "SELECT count(*) FILTER (WHERE state = 'completed') AS completed_jobs,
                    count(benchmark_download_bytes) FILTER (WHERE state = 'completed') AS measured_jobs,
                    count(*) FILTER (WHERE state = 'failed') AS failed_jobs,
                    coalesce(sum(CAST(benchmark_download_bytes AS REAL)) FILTER (WHERE state = 'completed'), 0)
                        AS decoded_bytes
             FROM jobs WHERE finished >= ? AND finished < ?",
            &[(start as f64 / 1000.0).into(), (end as f64 / 1000.0).into()],
        )?
        .first(None)
        .await?
        .ok_or_else(|| error("Missing benchmark download totals"))?;
    let rate = db
        .queue_stats(&crate::db::JobFilters::default())
        .await?
        .rate;
    Ok((downloads, rate))
}

pub async fn run(env: &Env, db: &Db) -> Result<Response> {
    let settings = crate::config::current(env, db).await?;
    let selftest = async {
        let url = crate::outbound::selftest_url(&settings.selftest_host)?;
        let http = crate::outbound::Client::new(env, &settings);
        let request = async move {
            let (_, mut response) = http.get_with_origin(url.as_str(), Some(&url)).await.ok()?;
            if response.status_code() != 200 {
                return None;
            }
            let body = crate::bounded(response.stream().ok()?, 64).await.ok()?;
            let ip = std::str::from_utf8(&body)
                .ok()?
                .trim()
                .parse::<std::net::IpAddr>()
                .ok()?;
            Some(ip.to_string())
        };
        Some(
            match select(
                std::pin::pin!(request),
                std::pin::pin!(Delay::from(std::time::Duration::from_secs(3))),
            )
            .await
            {
                Either::Left((address, _)) => address,
                Either::Right(_) => None,
            },
        )
    };
    let (result, egress) = futures_util::future::join(run_local(env, db), selftest).await;
    let mut report = result?;
    if let Some(address) = egress {
        report["network_selftest"] = json!({"status": address.is_some(), "address": address});
        if address.is_none() {
            return crate::api::error_outcome(report, 200, "network_selftest_failed");
        }
    }
    Response::from_json(&report)
}

async fn run_local(env: &Env, db: &Db) -> Result<serde_json::Value> {
    let started = Date::now();
    let mut entropy = [0; 16];
    getrandom::fill(&mut entropy).map_err(|_| error("Could not allocate benchmark key"))?;
    let key = format!("_benchmarks/{:032x}", u128::from_be_bytes(entropy));
    let store = R2Store(env.bucket("STAGING")?);
    let bytes = decode_fixture()?;
    let expected = Sha256::digest(&bytes);
    let upload = nzb_storage::begin_recorded(&store, &key, async |upload: &str| {
        let backend = |err: worker::Error| nzb_storage::StorageError::Backend {
            operation: "record benchmark upload",
            message: err.to_string(),
        };
        db.sql(
            "INSERT INTO benchmark_uploads(object_key, upload_id, started_ms) VALUES (?, ?, ?)",
            &[
                key.as_str().into(),
                upload.into(),
                (started as u64 as f64).into(),
            ],
        )
        .map_err(backend)?
        .run()
        .await
        .map_err(backend)?;
        Ok(())
    })
    .await
    .map_err(worker_error)?;
    let result = round_trip(&store, &key, &upload, &bytes, &expected).await;
    let elapsed_ms = Date::now() - started;
    // Completion may have succeeded even if its response was lost.
    let aborted = result.is_ok() || store.abort(&key, &upload).await.is_ok();
    let removed = store.delete(&key).await;
    if aborted && removed.is_ok() {
        forget_upload(db, &key).await?;
    }
    result?;
    removed.map_err(worker_error)?;
    Ok(json!({
        "fixture": "yenc-r2-round-trip-v1",
        "decoded_bytes": BENCHMARK_BYTES,
        "sha256": crate::pipeline::hex_bytes(&expected),
        "elapsed_ms": elapsed_ms,
        "throughput_mb_s": (elapsed_ms > 0.0).then(|| BENCHMARK_BYTES as f64 / elapsed_ms / 1000.0),
        "r2_class_a_ops": 3,
        "r2_class_b_ops": 1,
        "r2_usd_per_gb": (3.0 * R2_CLASS_A_RATE + R2_CLASS_B_RATE) / (BENCHMARK_BYTES as f64 / GB),
    }))
}

async fn forget_upload(db: &Db, key: &str) -> Result<()> {
    db.sql(
        "DELETE FROM benchmark_uploads WHERE object_key = ?",
        &[key.into()],
    )?
    .run()
    .await?;
    Ok(())
}

pub(crate) async fn abort_interrupted(env: &Env, db: &Db, cutoff: u64) -> Result<()> {
    let store = R2Store(env.bucket("STAGING")?);
    let uploads = db
        .sql(
            "SELECT object_key, upload_id FROM benchmark_uploads WHERE started_ms < ?
             ORDER BY object_key LIMIT 100",
            &[(cutoff as f64).into()],
        )?
        .all()
        .await?
        .results::<crate::db::Upload>()?;
    let mut cleaned = Vec::with_capacity(uploads.len());
    for upload in uploads {
        // An entry that cannot be cleaned now stays journaled for the next sweep.
        if let Some(id) = &upload.upload_id {
            if store.abort(&upload.object_key, id).await.is_err() {
                continue;
            }
        }
        if store.delete(&upload.object_key).await.is_ok() {
            cleaned.push(JsValue::from(upload.object_key.as_str()));
        }
    }
    if !cleaned.is_empty() {
        // The SELECT's 100-row limit fits D1's 100 parameters per statement.
        let marks = vec!["?"; cleaned.len()].join(", ");
        db.sql(
            &format!("DELETE FROM benchmark_uploads WHERE object_key IN ({marks})"),
            &cleaned,
        )?
        .run()
        .await?;
    }
    Ok(())
}

fn decode_fixture() -> Result<Vec<u8>> {
    let mut encoded =
        format!("=ybegin line=128 size={ARTICLE_BYTES} name=fixture.bin\r\n").into_bytes();
    for _ in 0..ARTICLE_BYTES / 128 {
        encoded.extend_from_slice(&[b'k'; 128]);
        encoded.extend_from_slice(b"\r\n");
    }
    encoded.extend_from_slice(format!("=yend size={ARTICLE_BYTES}\r\n").as_bytes());
    let mut bytes = vec![0; BENCHMARK_BYTES];
    for article in bytes.as_chunks_mut::<ARTICLE_BYTES>().0 {
        nzb_transport::yenc::decode(&encoded, article)
            .map_err(|_| error("Benchmark yEnc fixture could not be decoded"))?;
    }
    Ok(bytes)
}

async fn round_trip(
    store: &R2Store,
    key: &str,
    upload: &str,
    bytes: &[u8],
    expected: &[u8],
) -> Result<()> {
    let etag = store
        .upload_part(key, upload, 1, bytes)
        .await
        .map_err(worker_error)?;
    let part = Part { number: 1, etag };
    store
        .complete(key, upload, &[part])
        .await
        .map_err(worker_error)?;
    let mut stream = store.read(key).await.map_err(worker_error)?;
    let mut digest = Sha256::new();
    while let Some(chunk) = stream.next().await {
        digest.update(chunk.map_err(worker_error)?);
    }
    if digest.finalize().as_slice() != expected {
        return Err(error("Benchmark R2 round-trip checksum mismatch"));
    }
    Ok(())
}

fn worker_error(err: nzb_storage::StorageError) -> worker::Error {
    error(err.to_string())
}

fn iso8601(milliseconds: u64) -> Result<String> {
    Date::new(&JsValue::from_f64(milliseconds as f64))
        .to_iso_string()
        .as_string()
        .ok_or_else(|| error("Invalid analytics time"))
}
