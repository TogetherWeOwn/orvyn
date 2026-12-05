use std::cell::Cell;

use serde::{Deserialize, Serialize};
use serde_json::json;
use worker::{Env, Method, Response, Result};

use crate::{config, db::Db};

const RETENTION_MINUTES: u64 = 24 * 60;

#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    Off,
    Error,
    #[default]
    Warn,
    Info,
}

#[derive(Clone, Copy)]
struct Policy {
    log_level: Level,
    api_logging: bool,
    api_warnings: bool,
}

thread_local! {
    static POLICY: Cell<Option<(u64, Policy)>> = const { Cell::new(None) };
}

pub fn invalidate_policy() {
    POLICY.set(None);
}

async fn get_policy(env: &Env, db: &Db, now: u64) -> Result<Policy> {
    if let Some((_, policy)) = POLICY
        .get()
        .filter(|(at, _)| now.saturating_sub(*at) < 5_000)
    {
        return Ok(policy);
    }
    let settings = config::current(env, db).await?;
    let policy = Policy {
        log_level: settings.log_level,
        api_logging: settings.api_logging,
        api_warnings: settings.api_warnings,
    };
    POLICY.set(Some((now, policy)));
    Ok(policy)
}

#[derive(Deserialize, Serialize)]
pub struct Event {
    pub minute: u64,
    pub event: String,
    pub status: u16,
    pub elapsed_ms: u64,
    pub hits: u64,
}

pub enum Activity {
    Auth,
    ApiRead,
    ApiWrite,
    Compatibility,
    Provider,
    Benchmark,
}

impl Activity {
    pub fn classify(method: Method, path: &str) -> Self {
        match path {
            "/api" => Self::Compatibility,
            "/api/servers/control" => Self::Provider,
            "/api/benchmarks/run" => Self::Benchmark,
            _ if method == Method::Get => Self::ApiRead,
            _ => Self::ApiWrite,
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Auth => "credential_rejected",
            Self::ApiRead => "api_read",
            Self::ApiWrite => "api_write",
            Self::Compatibility => "compatibility_api",
            Self::Provider => "provider_check",
            Self::Benchmark => "benchmark",
        }
    }
}

pub async fn record(env: Env, activity: Activity, status: u16, started: u64) {
    if record_event(&env, activity, status, started).await.is_err() {
        nzb_core::observability::note("diagnostics_write_failed");
    }
}

async fn record_event(env: &Env, activity: Activity, status: u16, started: u64) -> Result<()> {
    let db = Db::new(env)?;
    let now = worker::Date::now().as_millis();
    let settings = get_policy(env, &db, now).await?;
    let level = match status {
        500.. => Level::Error,
        400.. => Level::Warn,
        _ => Level::Info,
    };
    let enabled = match activity {
        Activity::Auth => settings.api_warnings,
        Activity::Provider | Activity::Benchmark => true,
        _ => settings.api_logging,
    };
    if !enabled || settings.log_level < level {
        return Ok(());
    }

    db.sql(
        "INSERT INTO diagnostic_events (minute,event,status,elapsed_ms) VALUES (?,?,?,?)
         ON CONFLICT (minute,event,status) DO UPDATE SET
         hits = hits + 1, elapsed_ms = max(elapsed_ms, excluded.elapsed_ms)",
        &[
            ((now / 60_000) as f64).into(),
            activity.label().into(),
            status.into(),
            (now.saturating_sub(started) as f64).into(),
        ],
    )?
    .run()
    .await?;
    Ok(())
}

pub(crate) fn retention_cutoff() -> u64 {
    (worker::Date::now().as_millis() / 60_000).saturating_sub(RETENTION_MINUTES)
}

pub async fn prune(db: &Db, cutoff: u64) -> Result<()> {
    db.sql(
        "DELETE FROM diagnostic_events WHERE minute < ?",
        &[(cutoff as f64).into()],
    )?
    .run()
    .await?;
    Ok(())
}

pub async fn recent(db: &Db, only_auth: bool) -> Result<Vec<Event>> {
    recent_statement(db, only_auth)?.all().await?.results()
}

pub(crate) fn recent_statement(db: &Db, only_auth: bool) -> Result<worker::D1PreparedStatement> {
    db.sql(
        "SELECT minute,event,status,elapsed_ms,hits FROM diagnostic_events
         WHERE minute >= ? AND (?2 = 0 OR event = 'credential_rejected')
         ORDER BY minute DESC, event, status LIMIT CASE WHEN ?2 = 0 THEN 200 ELSE 1 END",
        &[
            (retention_cutoff() as f64).into(),
            u8::from(only_auth).into(),
        ],
    )
}

pub async fn export(db: &Db, attachment: bool) -> Result<Response> {
    let mut response = Response::from_json(&json!({"events": recent(db, false).await?}))?;
    if attachment {
        response.headers_mut().set(
            "content-disposition",
            "attachment; filename=\"service-diagnostics.json\"",
        )?;
    }
    Ok(response)
}

fn version(raw: &str) -> Option<(u32, u32, u32)> {
    let mut parts = raw.split('.');
    let parsed = (
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
    );
    parts.next().is_none().then_some(parsed)
}

pub fn release(env: &Env) -> Result<Response> {
    let current = env!("CARGO_PKG_VERSION");
    let available = env
        .var("RELEASE_AVAILABLE_VERSION")
        .ok()
        .map(|value| value.to_string())
        .filter(|value| version(value).is_some());
    Response::from_json(&json!({
        "current": current,
        "update_available": available.as_deref().and_then(version) > version(current),
        "available": available,
    }))
}
