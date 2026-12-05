use serde::{Deserialize, Serialize};
use worker::{wasm_bindgen::JsValue, D1PreparedStatement, Env, Result};

use crate::{
    config::{self, Settings},
    db::Db,
    error,
};

pub const MINUTE_MS: u64 = 60_000;
pub const DAY_MINUTES: u64 = 1_440;
pub const WEEK_MINUTES: u64 = 7 * DAY_MINUTES;

pub fn week_minute(minute: u64) -> u64 {
    (minute + 4 * DAY_MINUTES) % WEEK_MINUTES
}

#[derive(Clone, Copy, Default, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum QuotaPeriod {
    Daily,
    Weekly,
    #[default]
    Monthly,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Rule {
    pub days: Vec<u8>,
    pub minute: u16,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(flatten)]
    pub action: Action,
}

fn enabled() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Action {
    PauseDownloads,
    ResumeDownloads,
    PauseAll,
    PausePostProcessing,
    ResumePostProcessing,
    EnableServer { host: String, port: u16 },
    DisableServer { host: String, port: u16 },
    BackupSettings,
    PollFeeds,
    HideCompleted { age_days: u16 },
    HideFailed { age_days: u16 },
    EnableQuota,
    DisableQuota,
    PausePriority { priority: i32 },
    ResumePriority { priority: i32 },
    PauseCategory { category: String },
    ResumeCategory { category: String },
}

impl Rule {
    fn next(&self, from: u64) -> Option<u64> {
        if !self.enabled {
            return None;
        }
        let week_minute = week_minute(from);
        self.days
            .iter()
            .map(|day| u64::from(*day) * DAY_MINUTES + u64::from(self.minute))
            .map(|slot| from + (slot + WEEK_MINUTES - week_minute) % WEEK_MINUTES)
            .min()
    }
}

pub fn validate(settings: &Settings) -> std::result::Result<(), &'static str> {
    use Action::*;
    if settings.monthly_quota_bytes > 9_007_199_254_740_991 {
        return Err("The transfer quota exceeds the supported byte limit");
    }
    if !(1..=28).contains(&settings.quota_rollover_day) {
        return Err("Set the monthly quota rollover day from 1 to 28");
    }
    if settings.scheduled_actions.len() > 32
        || settings.scheduled_actions.iter().any(|rule| {
            rule.days.is_empty()
                || rule.days.len() > 7
                || rule.days.iter().any(|day| *day > 6)
                || rule.minute >= 1_440
                || !match &rule.action {
                    EnableServer { host, port } | DisableServer { host, port } => settings
                        .servers
                        .iter()
                        .any(|server| server.host_key() == *host && server.port == *port),
                    HideCompleted { age_days } | HideFailed { age_days } => {
                        (1..=3650).contains(age_days)
                    }
                    PausePriority { priority } | ResumePriority { priority } => {
                        (-1..=1).contains(priority)
                    }
                    PauseCategory { category } | ResumeCategory { category } => {
                        category == "default" || settings.categories.contains(category)
                    }
                    _ => true,
                }
        })
    {
        return Err("Use up to 32 scheduled actions with valid UTC times, weekdays and targets");
    }
    Ok(())
}

#[derive(Deserialize)]
pub struct State {
    scheduled_minute: i64,
    schedule_revision_minute: u64,
    pub post_processing_paused: u8,
    pub quota_enabled: u8,
    pub settings_locked: u8,
}

pub async fn state(db: &Db) -> Result<State> {
    state_statement(db)
        .first(None)
        .await?
        .ok_or_else(|| error("missing queue controls"))
}

pub(crate) fn state_statement(db: &Db) -> D1PreparedStatement {
    db.prepare(
        "SELECT scheduled_minute, schedule_revision_minute,
                post_processing_paused, quota_enabled, settings_locked
         FROM queue_control WHERE id = 1",
    )
}

pub async fn post_processing_paused(db: &Db) -> Result<bool> {
    Ok(db
        .prepare("SELECT post_processing_paused FROM queue_control WHERE id = 1")
        .first::<u8>(Some("post_processing_paused"))
        .await?
        == Some(1))
}

#[derive(Deserialize)]
pub(crate) struct QuotaUsage {
    pub bytes: u64,
    pub started: u64,
}

pub async fn quota_bytes(db: &Db, settings: &Settings) -> Result<u64> {
    Ok(quota_usage(db, settings).await?.bytes)
}

pub(crate) async fn quota_usage(db: &Db, settings: &Settings) -> Result<QuotaUsage> {
    quota_usage_statement(db, settings)?
        .first(None)
        .await?
        .ok_or_else(|| error("missing quota usage"))
}

pub(crate) fn quota_usage_statement(db: &Db, settings: &Settings) -> Result<D1PreparedStatement> {
    let (start, bind) = match settings.quota_period {
        QuotaPeriod::Daily => ("unixepoch('now', 'start of day')", Vec::new()),
        QuotaPeriod::Weekly => (
            "unixepoch('now', 'start of day', printf('-%d days', (CAST(strftime('%w', 'now') AS INTEGER) + 6) % 7))",
            Vec::new(),
        ),
        QuotaPeriod::Monthly => (
            "unixepoch('now', 'start of month', CASE WHEN CAST(strftime('%d', 'now') AS INTEGER) < ?1
              THEN '-1 month' ELSE '+0 months' END, printf('+%d days', ?1 - 1))",
            vec![settings.quota_rollover_day.into()],
        ),
    };
    db.sql(
        &format!(
        "SELECT coalesce(sum(CAST(coalesce(benchmark_download_bytes, bytes) AS REAL)), 0) AS bytes,
                {start} AS started
         FROM jobs WHERE state = 'completed' AND finished >= {start}
            AND quota_epoch = (SELECT quota_epoch FROM queue_control WHERE id = 1)"
    ),
        &bind,
    )
}

pub async fn reset_quota(env: &Env, db: &Db) -> Result<worker::Response> {
    db.prepare("UPDATE queue_control SET quota_epoch = quota_epoch + 1 WHERE id = 1")
        .run()
        .await?;
    crate::coordinator::command(env, crate::coordinator::Command::Wake).await?;
    crate::api::success()
}

const CURRENT: &str = "(SELECT sealed FROM configuration WHERE id = 1)";
const GUARD: &str = "(SELECT scheduled_minute FROM queue_control WHERE id = 1) = ?1
    AND (SELECT sealed FROM configuration WHERE id = 1) = ?2";

pub async fn save(
    db: &Db,
    previous: Option<&str>,
    next: &str,
    reset_cursor: bool,
    minute: u64,
    rename: Option<(&str, &str)>,
) -> Result<bool> {
    let query = format!(
        "INSERT INTO configuration (id, sealed) SELECT 1, ?1 WHERE {CURRENT} IS ?2
         AND (SELECT settings_locked FROM queue_control WHERE id = 1) = 0
         AND (?3 IS NULL OR NOT EXISTS (
             SELECT 1 FROM jobs WHERE category = ?3 AND finished IS NULL AND (running = 1 OR started = 1)
         ))
         ON CONFLICT(id) DO UPDATE SET sealed = excluded.sealed"
    );
    let mut statements = vec![db.sql(
        &query,
        &[
            next.into(),
            previous.map_or(JsValue::NULL, Into::into),
            rename.map_or(JsValue::NULL, |(from, _)| from.into()),
        ],
    )?];
    if let Some((from, to)) = rename {
        statements.push(db.sql(
            &format!("UPDATE jobs SET category = ?2 WHERE category = ?3 AND {CURRENT} = ?1"),
            &[next.into(), to.into(), from.into()],
        )?);
    }
    if reset_cursor {
        statements.push(db.sql(
            &format!("UPDATE queue_control SET schedule_revision_minute = ?2 WHERE id = 1 AND {CURRENT} = ?1"),
            &[next.into(), (minute as f64).into()],
        )?);
    }
    let changes = db.0.batch(statements).await?;
    Ok(changes[0]
        .meta()?
        .and_then(|meta| meta.changes)
        .unwrap_or(0)
        != 0)
}

#[derive(Default)]
pub(crate) struct RunOutcome {
    pub wait: Option<u64>,
    pub changed: bool,
    pub feed_poll_requested: bool,
}

/// Applies due scheduled actions and reports their effects on the queue snapshot.
pub(crate) async fn run(
    db: &Db,
    env: &Env,
    now: u64,
    settings: &mut Settings,
    sealed: Option<String>,
) -> Result<RunOutcome> {
    let mut outcome = RunOutcome::default();
    let Some(mut sealed) =
        sealed.filter(|_| settings.scheduled_actions.iter().any(|rule| rule.enabled))
    else {
        return Ok(outcome);
    };
    let state = state(db).await?;
    let mut cursor = state.scheduled_minute;
    let minute = now / MINUTE_MS;
    // The Worker cron can recover a missed alarm. Older events are left alone.
    let mut from = ((cursor + 1).max(0) as u64)
        .max(state.schedule_revision_minute)
        .max(minute.saturating_sub(15));
    while let Some(due) = settings
        .scheduled_actions
        .iter()
        .filter_map(|rule| rule.next(from))
        .min()
    {
        if due > minute {
            outcome.wait = Some(due * MINUTE_MS - now);
            return Ok(outcome);
        }
        let actions: Vec<_> = settings
            .scheduled_actions
            .iter()
            .filter(|rule| rule.next(due) == Some(due))
            .map(|rule| rule.action.clone())
            .collect();
        let next = apply(db, env, settings, &sealed, cursor, due, &actions).await?;
        // A losing batch also invalidates the probe: another invocation may
        // have applied the action or changed settings since it was read.
        outcome.changed = true;
        let Some(next) = next else {
            *settings = config::current(env, db).await?;
            outcome.wait = Some(100);
            return Ok(outcome);
        };
        outcome.feed_poll_requested |= actions.contains(&Action::PollFeeds);
        sealed = next;
        cursor = due as i64;
        from = due + 1;
    }
    Ok(outcome)
}

async fn apply(
    db: &Db,
    env: &Env,
    settings: &mut Settings,
    sealed: &str,
    cursor: i64,
    due: u64,
    actions: &[Action],
) -> Result<Option<String>> {
    use Action::*;
    let mut statements = Vec::new();
    let guarded = |query: &str, args: &[JsValue]| -> Result<D1PreparedStatement> {
        let mut values = vec![(cursor as f64).into(), sealed.into()];
        values.extend_from_slice(args);
        db.sql(&query.replace("@guard", GUARD), &values)
    };
    let mut changed_servers = false;
    for action in actions {
        let statement = match action {
            PauseDownloads | ResumeDownloads => guarded(
                "UPDATE queue_control SET paused = ?3, pause_until = NULL WHERE id = 1 AND @guard",
                &[u8::from(matches!(action, PauseDownloads)).into()],
            )?,
            PauseAll => guarded(
                "UPDATE queue_control SET paused = 1, pause_until = NULL, post_processing_paused = 1 WHERE id = 1 AND @guard",
                &[],
            )?,
            PausePostProcessing | ResumePostProcessing => guarded(
                "UPDATE queue_control SET post_processing_paused = ?3 WHERE id = 1 AND @guard",
                &[u8::from(matches!(action, PausePostProcessing)).into()],
            )?,
            EnableQuota | DisableQuota => guarded(
                "UPDATE queue_control SET quota_enabled = ?3 WHERE id = 1 AND @guard",
                &[u8::from(matches!(action, EnableQuota)).into()],
            )?,
            EnableServer { host, port } | DisableServer { host, port } => {
                if let Some(server) = settings.servers.iter_mut()
                    .find(|server| server.host_key() == *host && server.port == *port)
                {
                    let enabled = matches!(action, EnableServer { .. });
                    changed_servers |= server.enabled != enabled;
                    server.enabled = enabled;
                }
                continue;
            }
            PollFeeds => guarded(
                "UPDATE feed_poll SET next_poll = 0 WHERE id = 1 AND @guard",
                &[],
            )?,
            BackupSettings => {
                let snapshot = if changed_servers {
                    config::encode(env, settings)?
                } else {
                    sealed.to_owned()
                };
                guarded(
                    "INSERT INTO configuration_backup (id, sealed, created) SELECT 1, ?3, unixepoch() WHERE @guard
                     ON CONFLICT(id) DO UPDATE SET sealed = excluded.sealed, created = excluded.created",
                    &[snapshot.as_str().into()],
                )?
            }
            HideCompleted { age_days } | HideFailed { age_days } => {
                let state = if matches!(action, HideCompleted { .. }) { "completed" } else { "failed" };
                let cutoff = (due * 60).saturating_sub(u64::from(*age_days) * 86_400);
                guarded(
                    "UPDATE jobs SET hidden = 1, history_pinned = 0, grab_payload = NULL,
                        cleanup = CASE state WHEN 'failed' THEN 1 ELSE cleanup END
                     WHERE state = ?3 AND finished <= ?4 AND running = 0 AND hidden = 0 AND @guard",
                    &[state.into(), (cutoff as f64).into()],
                )?
            }
            PausePriority { priority } | ResumePriority { priority } => {
                job_state(guarded, "priority", (*priority).into(), matches!(action, PausePriority { .. }))?
            }
            PauseCategory { category } | ResumeCategory { category } => {
                job_state(guarded, "category", category.as_str().into(), matches!(action, PauseCategory { .. }))?
            }
        };
        statements.push(statement);
    }

    let next = if changed_servers {
        config::encode(env, settings)?
    } else {
        sealed.to_owned()
    };
    if changed_servers {
        statements.push(guarded(
            "UPDATE configuration SET sealed = ?3 WHERE id = 1 AND @guard",
            &[next.as_str().into()],
        )?);
    }
    // The cursor and effects commit together. A second alarm or a concurrent settings
    // write invalidates this batch, so it cannot replay actions over newer operator input.
    statements.push(db.sql(
        &format!("UPDATE queue_control SET scheduled_minute = ?3 WHERE id = 1 AND {GUARD}"),
        &[
            (cursor as f64).into(),
            next.as_str().into(),
            (due as f64).into(),
        ],
    )?);
    let results = db.0.batch(statements).await?;
    let applied = results
        .last()
        .ok_or_else(|| error("missing scheduler result"))?
        .meta()?
        .and_then(|meta| meta.changes)
        .unwrap_or(0)
        != 0;
    Ok(applied.then_some(next))
}

fn job_state(
    guarded: impl Fn(&str, &[JsValue]) -> Result<D1PreparedStatement>,
    selector: &str,
    target: JsValue,
    paused: bool,
) -> Result<D1PreparedStatement> {
    let (update, eligible) = if paused {
        ("'paused'", "state IN ('queued', 'active')")
    } else {
        (
            "CASE running WHEN 1 THEN 'active' ELSE 'queued' END",
            "state = 'paused' AND priority <> -2
             AND phase NOT IN ('Waiting for archive password', 'Waiting for extension policy', 'Possible media duplicate')",
        )
    };
    guarded(
        &format!(
            "UPDATE jobs SET state = {update}
                 WHERE {selector} = ?3 AND {eligible} AND hidden = 0 AND @guard"
        ),
        &[target],
    )
}
