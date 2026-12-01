use serde::Deserialize;
use serde_json::{json, Map, Value};
use worker::{Response, Result};

use crate::{config, db::Db, error};

const MONTH: &str = "unixepoch('now', 'start of month')";
const TODAY: &str = "unixepoch('now', 'start of day')";
const WEEK: &str = "unixepoch('now', 'start of day', printf('-%d days', (CAST(strftime('%w', 'now') AS INTEGER) + 6) % 7))";

#[derive(Clone, Copy, Default)]
pub struct Transfer {
    pub bytes: u32,
    pub tried: u32,
    pub failed: u32,
}

/// Transfer counters added up across article batches.
#[derive(Clone, Copy, Default)]
pub struct TransferTotals {
    pub bytes: u64,
    pub tried: u64,
    pub failed: u64,
}

impl TransferTotals {
    pub fn add(&mut self, transfer: Transfer) {
        self.bytes = self.bytes.saturating_add(transfer.bytes.into());
        self.tried = self.tried.saturating_add(transfer.tried.into());
        self.failed = self.failed.saturating_add(transfer.failed.into());
    }
}

impl From<Transfer> for TransferTotals {
    fn from(transfer: Transfer) -> Self {
        let mut totals = Self::default();
        totals.add(transfer);
        totals
    }
}

/// Start of the current UTC day in Unix seconds, the key of `server_transfer_daily`.
pub fn utc_day(now_ms: u64) -> u64 {
    now_ms / 86_400_000 * 86_400
}

/// Adds transfer totals to the UTC day (Unix seconds) in which they happened.
pub async fn record(
    db: &Db,
    host: &str,
    port: u16,
    day: u64,
    transfer: TransferTotals,
) -> Result<()> {
    if transfer.tried == 0 && transfer.bytes == 0 {
        return Ok(());
    }
    db.sql(
        "INSERT INTO server_transfer_daily VALUES (?1, ?2, ?6, ?3, ?4, ?5)
        ON CONFLICT (host, port, day) DO UPDATE SET bytes = bytes + excluded.bytes,
            tried = tried + excluded.tried, failed = failed + excluded.failed",
        &[
            host.into(),
            port.into(),
            (transfer.bytes as f64).into(),
            (transfer.tried as f64).into(),
            (transfer.failed as f64).into(),
            (day as f64).into(),
        ],
    )?
    .run()
    .await?;
    Ok(())
}

pub async fn quota_used(db: &Db, server: &config::Server) -> Result<u64> {
    db.sql(
        &format!(
            "WITH traffic AS (
            SELECT coalesce(sum(bytes), 0) AS bytes FROM server_transfer_daily
                WHERE host = ?1 AND port = ?2 AND day >= {MONTH}
        ) SELECT CASE WHEN reset.month = {MONTH}
            THEN max(0, traffic.bytes - reset.bytes) ELSE traffic.bytes + ?3 END AS quota_used_bytes
        FROM traffic LEFT JOIN server_quota_reset AS reset ON reset.host = ?1 AND reset.port = ?2"
        ),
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

pub async fn all_exhausted<'a>(
    db: &Db,
    servers: impl Iterator<Item = &'a config::Server>,
) -> Result<bool> {
    let servers: Vec<_> = servers.collect();
    if servers.is_empty() || servers.iter().any(|server| server.policy.quota_bytes == 0) {
        return Ok(false);
    }
    for server in servers {
        if quota_used(db, server).await? < server.policy.quota_bytes {
            return Ok(false);
        }
    }
    Ok(true)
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
    date: String,
    bytes: u64,
    tried: u64,
    failed: u64,
    today: u8,
    this_week: u8,
    this_month: u8,
    total: u64,
}

async fn daily(db: &Db, server: &config::Server) -> Result<Vec<Daily>> {
    db.sql(
        &format!(
            "WITH traffic AS (
        SELECT transfer.day,
            max(0, transfer.bytes - iif(reset.day = transfer.day, reset.bytes, 0)) AS bytes,
            max(0, transfer.tried - iif(reset.day = transfer.day, reset.tried, 0)) AS tried,
            max(0, transfer.failed - iif(reset.day = transfer.day, reset.failed, 0)) AS failed
        FROM server_transfer_daily AS transfer LEFT JOIN server_counters_reset AS reset
            ON reset.host = transfer.host AND reset.port = transfer.port
        WHERE transfer.host = ?1 AND transfer.port = ?2 AND transfer.day >= coalesce(reset.day, 0)
    ) SELECT date(day, 'unixepoch') AS date, bytes, tried, failed,
        day = {TODAY} AS today, day >= {WEEK} AS this_week, day >= {MONTH} AS this_month,
        sum(bytes) OVER () AS total FROM traffic ORDER BY day DESC LIMIT 366"
        ),
        &[server.host_key().into(), server.port.into()],
    )?
    .all()
    .await?
    .results()
}

pub async fn stats(db: &Db, settings: &config::Settings) -> Result<Response> {
    let mut servers = Map::new();
    let mut totals = [0u64; 4];
    for server in &settings.servers {
        let records = daily(db, server).await?;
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
                "quota": server.policy.quota_bytes, "quota_used": quota_used(db, server).await?,
            }),
        );
    }
    let [total, month, week, day] = totals;
    Response::from_json(
        &json!({"total": total, "month": month, "week": week, "day": day, "servers": servers}),
    )
}
