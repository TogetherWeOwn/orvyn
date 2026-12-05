use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{json, Map, Value};
use worker::{wasm_bindgen::JsValue, D1PreparedStatement, Response, Result};

use crate::{config, db::Db, error};

const MONTH: &str = "unixepoch('now', 'start of month')";
const TODAY: &str = "unixepoch('now', 'start of day')";
const WEEK: &str = "unixepoch('now', 'start of day', printf('-%d days', (CAST(strftime('%w', 'now') AS INTEGER) + 6) % 7))";
const CONFIGURED: &str =
    "SELECT key, value ->> 0, value ->> 1, value ->> 2, value ->> 3 FROM json_each(?1)";
const QUOTAS: &str = "SELECT quota_used_bytes FROM usage ORDER BY server_index";

#[derive(Clone, Copy, Default)]
pub struct Transfer {
    pub bytes: u32,
    pub tried: u32,
    pub failed: u32,
}

pub async fn record(db: &Db, host: &str, port: u16, transfer: Transfer) -> Result<()> {
    if transfer.tried == 0 && transfer.bytes == 0 {
        return Ok(());
    }
    db.sql(
        &format!(
            "INSERT INTO server_transfer_daily VALUES (?1, ?2, {TODAY}, ?3, ?4, ?5)
            ON CONFLICT (host, port, day) DO UPDATE SET bytes = bytes + excluded.bytes,
                tried = tried + excluded.tried, failed = failed + excluded.failed"
        ),
        &[
            host.into(),
            port.into(),
            transfer.bytes.into(),
            transfer.tried.into(),
            transfer.failed.into(),
        ],
    )?
    .run()
    .await?;
    Ok(())
}

pub async fn quota_used(db: &Db, server: &config::Server) -> Result<u64> {
    quota_statement(
        db,
        "SELECT 0, ?1, ?2, ?3, NULL",
        QUOTAS,
        &[
            server.host_key().into(),
            server.port.into(),
            (server.policy.quota_starting_bytes as f64).into(),
        ],
    )?
    .first(Some("quota_used_bytes"))
    .await?
    .ok_or_else(|| error("missing provider usage"))
}

fn quota_statement(
    db: &Db,
    providers: &str,
    select: &str,
    args: &[JsValue],
) -> Result<D1PreparedStatement> {
    db.sql(
        &format!(
            "WITH configured(server_index, host, port, starting_bytes, quota_bytes) AS ({providers}),
             traffic AS (
                SELECT configured.*, (SELECT coalesce(sum(bytes), 0) FROM server_transfer_daily
                    WHERE host = configured.host AND port = configured.port AND day >= {MONTH}) AS bytes
                FROM configured
             ), usage AS (
                SELECT server_index, quota_bytes,
                    CASE WHEN reset.month = {MONTH} THEN max(0, traffic.bytes - reset.bytes)
                        ELSE traffic.bytes + traffic.starting_bytes END AS quota_used_bytes
                FROM traffic LEFT JOIN server_quota_reset AS reset
                    ON reset.host = traffic.host AND reset.port = traffic.port
             )
             {select}"
        ),
        args,
    )
}

pub async fn all_exhausted<'a>(
    db: &Db,
    servers: impl Iterator<Item = &'a config::Server>,
) -> Result<bool> {
    let servers: Vec<_> = servers.collect();
    if servers.is_empty() || servers.iter().any(|server| server.policy.quota_bytes == 0) {
        return Ok(false);
    }
    let args = configured_args(servers.iter().copied())?;
    // Let SQLite stop as soon as it finds a provider with quota remaining.
    quota_statement(
        db,
        CONFIGURED,
        "SELECT NOT EXISTS (SELECT 1 FROM usage WHERE quota_used_bytes < quota_bytes) AS exhausted",
        &args,
    )?
    .first::<u8>(Some("exhausted"))
    .await?
    .map(|exhausted| exhausted != 0)
    .ok_or_else(|| error("missing provider usage"))
}

fn configured_args<'a>(servers: impl Iterator<Item = &'a config::Server>) -> Result<[JsValue; 1]> {
    let configured: Vec<_> = servers
        .map(|server| {
            (
                server.host_key(),
                server.port,
                server.policy.quota_starting_bytes,
                server.policy.quota_bytes,
            )
        })
        .collect();
    Ok([serde_json::to_string(&configured)?.into()])
}

pub async fn reset_quota(db: &Db, server: &config::Server) -> Result<()> {
    db.sql(
        &format!(
            "INSERT INTO server_quota_reset (host, port, month, bytes)
            SELECT ?1, ?2, {MONTH}, coalesce(sum(bytes), 0) FROM server_transfer_daily
                WHERE host = ?1 AND port = ?2 AND day >= {MONTH}
            ON CONFLICT (host, port) DO UPDATE SET month = excluded.month, bytes = excluded.bytes"
        ),
        &[server.host_key().into(), server.port.into()],
    )?
    .run()
    .await?;
    Ok(())
}

pub async fn reset_counters(db: &Db, server: &config::Server) -> Result<()> {
    let args = [server.host_key().into(), server.port.into()];
    db.0.batch(vec![
        db.sql("UPDATE server_stats SET bytes = 0, articles_ok = 0, articles_missing = 0, errors = 0
            WHERE host = ?1 AND port = ?2", &args)?,
        db.sql(&format!("INSERT INTO server_counters_reset (host, port, day, bytes, tried, failed)
            SELECT ?1, ?2, {TODAY}, coalesce(sum(bytes), 0), coalesce(sum(tried), 0), coalesce(sum(failed), 0)
                FROM server_transfer_daily WHERE host = ?1 AND port = ?2 AND day = {TODAY}
            ON CONFLICT (host, port) DO UPDATE SET day = excluded.day, bytes = excluded.bytes,
                tried = excluded.tried, failed = excluded.failed"), &args)?,
    ]).await?;
    Ok(())
}

#[derive(Deserialize)]
struct Daily {
    server_index: usize,
    date: String,
    bytes: u64,
    tried: u64,
    failed: u64,
    today: u8,
    this_week: u8,
    this_month: u8,
    total: u64,
}

#[derive(Deserialize)]
struct Quota {
    quota_used_bytes: u64,
}

fn daily_statement(db: &Db, args: &[JsValue]) -> Result<D1PreparedStatement> {
    db.sql(
        &format!(
            "WITH configured(server_index, host, port, starting_bytes, quota_bytes) AS ({CONFIGURED}),
             traffic AS (
                SELECT configured.server_index, transfer.day,
                    max(0, transfer.bytes - iif(reset.day = transfer.day, reset.bytes, 0)) AS bytes,
                    max(0, transfer.tried - iif(reset.day = transfer.day, reset.tried, 0)) AS tried,
                    max(0, transfer.failed - iif(reset.day = transfer.day, reset.failed, 0)) AS failed
                FROM configured
                LEFT JOIN server_counters_reset AS reset
                    ON reset.host = configured.host AND reset.port = configured.port
                JOIN server_transfer_daily AS transfer
                    ON transfer.host = configured.host AND transfer.port = configured.port
                    AND transfer.day >= coalesce(reset.day, 0)
             ), ranked AS (
                SELECT *, sum(bytes) OVER (PARTITION BY server_index) AS total,
                    row_number() OVER (PARTITION BY server_index ORDER BY day DESC) AS position
                FROM traffic
             )
             SELECT server_index, date(day, 'unixepoch') AS date, bytes, tried, failed,
                day = {TODAY} AS today, day >= {WEEK} AS this_week, day >= {MONTH} AS this_month, total
             FROM ranked WHERE position <= 366"
        ),
        args,
    )
}

pub async fn stats(db: &Db, settings: &config::Settings) -> Result<Response> {
    let mut servers = Map::new();
    let mut totals = [0u64; 4];
    let mut histories = BTreeMap::<_, Vec<_>>::new();
    let mut quotas = Vec::new();
    if !settings.servers.is_empty() {
        let args = configured_args(settings.servers.iter())?;
        let mut results =
            db.0.batch(vec![
                daily_statement(db, &args)?,
                quota_statement(db, CONFIGURED, QUOTAS, &args)?,
            ])
            .await?
            .into_iter();
        let missing = || error("missing provider usage");
        for row in results.next().ok_or_else(missing)?.results::<Daily>()? {
            histories.entry(row.server_index).or_default().push(row);
        }
        quotas = results.next().ok_or_else(missing)?.results::<Quota>()?;
    }

    for (index, server) in settings.servers.iter().enumerate() {
        let records = histories.remove(&index).unwrap_or_default();
        let mut bytes = Map::new();
        let mut tried = Map::new();
        let mut failed = Map::new();
        let mut sums = [0; 4];
        sums[0] = records.first().map_or(0, |row| row.total);
        for row in records {
            sums[1] += row.bytes * u64::from(row.this_month);
            sums[2] += row.bytes * u64::from(row.this_week);
            sums[3] += row.bytes * u64::from(row.today);
            bytes.insert(row.date.clone(), Value::from(row.bytes));
            tried.insert(row.date.clone(), Value::from(row.tried));
            failed.insert(row.date, Value::from(row.failed));
        }
        let [total, month, week, day] = sums;
        for (sum, amount) in totals.iter_mut().zip(sums) {
            *sum += amount;
        }
        let [host, port] = [server.host_key(), server.port.to_string()];
        let unique_host = settings
            .servers
            .iter()
            .filter(|peer| peer.host_key() == host)
            .count()
            == 1;
        let key = if unique_host {
            host
        } else {
            format!("{host}:{port}")
        };
        servers.insert(
            key,
            json!({
                "total": total, "month": month, "week": week, "day": day, "daily": bytes,
                "articles_tried": tried, "articles_failed": failed,
                "quota": server.policy.quota_bytes,
                "quota_used": quotas.get(index).ok_or_else(|| error("missing provider usage"))?.quota_used_bytes,
            }),
        );
    }
    let [total, month, week, day] = totals;
    Response::from_json(
        &json!({"total": total, "month": month, "week": week, "day": day, "servers": servers}),
    )
}
