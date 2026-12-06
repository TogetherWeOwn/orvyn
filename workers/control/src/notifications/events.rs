use serde::Deserialize;
use worker::{D1PreparedStatement, Env, Method, Request, Response, Result};

use crate::{
    api::{arg, failure, success, Params},
    bounded,
    config::{self, Settings},
    coordinator::{self, Command},
    db::Db,
};

use super::{nonce, send, Kind, Message};

const MAX_ATTEMPTS: u8 = 5;

pub enum Guard<'a> {
    Always,
    Intake(&'a str),
    FencedIntake(&'a str),
    Observation(u64),
}

pub fn prepare(
    db: &Db,
    settings: &Settings,
    sealed: &str,
    id: &str,
    message: &Message,
    guard: Guard<'_>,
) -> Result<Option<D1PreparedStatement>> {
    let targets: Vec<_> = settings
        .notifications
        .iter()
        .filter_map(|target| {
            target
                .priority(message.kind, &message.category)
                .map(|priority| (&target.name, priority))
        })
        .collect();
    if targets.is_empty() {
        return Ok(None);
    }
    let mut parameters = vec![
        id.into(),
        serde_json::to_string(message)?.into(),
        sealed.into(),
        serde_json::to_string(&targets)?.into(),
    ];
    let guard = match guard {
        Guard::Always => "true",
        Guard::Intake(id) => {
            parameters.push(id.into());
            "EXISTS (SELECT 1 FROM jobs WHERE id = ?5 AND state = 'ingesting')"
        }
        Guard::FencedIntake(id) => {
            parameters.push(id.into());
            "EXISTS (SELECT 1 FROM jobs WHERE id = ?5 AND state = 'ingesting')
             AND (SELECT sealed FROM configuration WHERE id = 1) IS ?3"
        }
        Guard::Observation(revision) => {
            parameters.push((revision as f64).into());
            "(SELECT revision FROM notification_observation WHERE id = 1) = ?5
             AND (SELECT sealed FROM configuration WHERE id = 1) IS ?3"
        }
    };
    Ok(Some(db.sql(
        &format!(
            "INSERT OR IGNORE INTO service_notifications (id, message, sealed, target, priority)
                  SELECT ?1, ?2, ?3, value ->> 0, value ->> 1 FROM json_each(?4) WHERE {guard}"
        ),
        &parameters,
    )?))
}

pub async fn emit(env: &Env, db: &Db, id: &str, message: Message) -> Result<()> {
    let Some(sealed) = config::sealed_current(db).await? else {
        return Ok(());
    };
    let settings = config::decode(env, Some(sealed.clone()))?;
    if let Some(insert) = prepare(db, &settings, &sealed, id, &message, Guard::Always)? {
        wake_if_inserted(env, insert).await?;
    }
    Ok(())
}

pub async fn from_job(env: &Env, db: &Db, job: &crate::db::Job, kind: Kind) -> Result<()> {
    let Some(sealed) = config::sealed_snapshot(db, &job.id).await? else {
        return Ok(());
    };
    let settings = config::decode(env, Some(sealed.clone()))?;
    let id = format!("{}-{}-{}", job.id, job.attempt, kind.key());
    let message = Message::new(kind, &job.category, &job.name);
    if let Some(insert) = prepare(db, &settings, &sealed, &id, &message, Guard::Always)? {
        wake_if_inserted(env, insert).await?;
    }
    Ok(())
}

async fn wake_if_inserted(env: &Env, insert: D1PreparedStatement) -> Result<()> {
    let changes = insert
        .run()
        .await?
        .meta()?
        .and_then(|meta| meta.changes)
        .unwrap_or_default();
    if changes != 0 {
        coordinator::command(env, Command::Wake).await?;
    }
    Ok(())
}

pub async fn record_login(env: Env, login_id: String) {
    let result = async {
        let db = Db::new(&env)?;
        emit(
            &env,
            &db,
            &login_id,
            Message::new(
                Kind::NewLogin,
                "",
                "A browser session opened the dashboard.",
            ),
        )
        .await
    }
    .await;
    if result.is_err() {
        nzb_core::observability::note("login_event_write_failed");
    }
}

#[derive(Deserialize)]
struct Delivery {
    sequence: u64,
    id: String,
    target: String,
    message: String,
    sealed: String,
    attempts: u8,
    next_attempt: u64,
}

async fn deliver_one(env: &Env, db: &Db, row: &Delivery) -> Result<bool> {
    let settings = config::decode(env, Some(row.sealed.clone()))?;
    let message: Message = serde_json::from_str(&row.message)?;
    let Some(target) = settings
        .notifications
        .iter()
        .find(|target| target.name == row.target)
    else {
        // The delivery no longer has a corresponding target in its sealed snapshot.
        return Ok(true);
    };
    let Some(priority) = target.priority(message.kind, &message.category) else {
        return Ok(true);
    };
    // When settings are unchanged since the row was queued, the decoded
    // snapshot is the current configuration; decode again only if they differ.
    let sealed = config::sealed_current(db).await?;
    let changed;
    let current = if sealed.as_deref() == Some(row.sealed.as_str()) {
        &settings
    } else {
        changed = config::decode(env, sealed)?;
        &changed
    };
    if !current.notifications.iter().any(|candidate| {
        candidate.name == target.name
            && candidate.provider == target.provider
            && candidate
                .priority(message.kind, &message.category)
                .is_some()
    }) {
        return Ok(true);
    }
    send(
        env,
        crate::outbound::Client::new(env, current),
        target,
        priority,
        &format!("{}-{}", row.id, row.target),
        &message,
        false,
    )
    .await
}

const NEXT_DELAY: &str =
    "SELECT max(1, next_attempt - unixepoch()) AS delay FROM service_notifications
         WHERE finished = 0 ORDER BY next_attempt, sequence LIMIT 1";

/// Returns the time until pending work, in seconds.
pub async fn deliver(env: &Env, db: &Db) -> Result<Option<u64>> {
    let delivery: Option<Delivery> = db
        .prepare(
            "UPDATE service_notifications SET next_attempt = unixepoch() + 30
         WHERE sequence = (SELECT sequence FROM service_notifications
            WHERE finished = 0 AND next_attempt <= unixepoch()
            ORDER BY priority DESC, next_attempt, sequence LIMIT 1)
         RETURNING sequence, id, target, message, sealed, attempts, next_attempt",
        )
        .first(None)
        .await?;
    let Some(next) = delivery else {
        return db.prepare(NEXT_DELAY).first(Some("delay")).await;
    };
    let success = deliver_one(env, db, &next).await.unwrap_or(false);
    let attempts = next.attempts + 1;
    let finished = success || attempts >= MAX_ATTEMPTS;
    if finished && !success {
        nzb_core::observability::note("service_notification_exhausted");
    }
    // Finish the row and read the next wake-up in one round trip.
    #[derive(Deserialize)]
    struct Next {
        delay: u64,
    }
    let finalize = db.sql(
        "UPDATE service_notifications SET attempts = ?3, next_attempt = unixepoch() + ?4,
         finished = CASE WHEN ?5 THEN unixepoch() ELSE 0 END,
         sealed = CASE WHEN ?5 THEN '' ELSE sealed END,
         message = CASE WHEN ?5 THEN '' ELSE message END
         WHERE sequence = ?1 AND next_attempt = ?2 AND finished = 0",
        &[
            (next.sequence as f64).into(),
            (next.next_attempt as f64).into(),
            attempts.into(),
            (10_u32 << attempts).into(),
            u8::from(finished).into(),
        ],
    )?;
    let results = db.0.batch(vec![finalize, db.prepare(NEXT_DELAY)]).await?;
    let pending = results
        .last()
        .ok_or_else(|| crate::error("missing notification delay"))?
        .results::<Next>()?;
    Ok(pending.first().map(|row| row.delay))
}

#[derive(Deserialize)]
pub struct QueueObservation {
    pub sealed: String,
    revision: u64,
    paused: u8,
    busy: u8,
    quota: u8,
    no_providers: u8,
    queue_paused: u8,
    queue_busy: u8,
}

pub fn watches_queue(settings: &Settings) -> bool {
    settings.notifications.iter().any(|target| {
        [Kind::Paused, Kind::QueueDrained, Kind::Quota, Kind::Warning]
            .iter()
            .any(|kind| target.priority(*kind, "").is_some())
    })
}

impl QueueObservation {
    pub async fn read(db: &Db) -> Result<Option<Self>> {
        db.prepare(
            "SELECT sealed, revision, paused, busy, quota, no_providers,
                coalesce((SELECT paused AND (pause_until IS NULL OR pause_until > unixepoch())
                          FROM queue_control WHERE id = 1), 0) AS queue_paused,
                EXISTS (SELECT 1 FROM jobs WHERE finished IS NULL AND hidden = 0) AS queue_busy
             FROM notification_observation CROSS JOIN configuration
             WHERE notification_observation.id = 1 AND configuration.id = 1",
        )
        .first(None)
        .await
    }

    /// Returns false when another observation or settings save won the race.
    pub async fn record(
        &self,
        db: &Db,
        settings: &Settings,
        bandwidth_paused: bool,
        quota: bool,
    ) -> Result<bool> {
        let paused = self.queue_paused != 0 || bandwidth_paused;
        let busy = self.queue_busy != 0;
        let no_providers = !settings.servers.iter().any(|server| server.enabled);
        let pause_changed = paused != (self.paused != 0);
        if self.revision != 0
            && !pause_changed
            && busy == (self.busy != 0)
            && quota == (self.quota != 0)
            && no_providers == (self.no_providers != 0)
        {
            return Ok(true);
        }
        let changes = [
            (
                self.revision != 0 && pause_changed,
                if paused { Kind::Paused } else { Kind::Resumed },
            ),
            (self.busy != 0 && !busy, Kind::QueueDrained),
            (quota && self.quota == 0, Kind::Quota),
            (no_providers && self.no_providers == 0, Kind::Warning),
        ];
        let mut statements = Vec::new();
        for (_, kind) in changes.into_iter().filter(|(changed, _)| *changed) {
            let body = match kind {
                Kind::Warning => "No enabled Usenet provider is configured.",
                Kind::Quota => "The download quota has been reached.",
                _ => kind.title(),
            };
            let message = Message::new(kind, "", body);
            let id = format!("queue-{}-{}", self.revision + 1, kind.key());
            statements.extend(prepare(
                db,
                settings,
                &self.sealed,
                &id,
                &message,
                Guard::Observation(self.revision),
            )?);
        }
        statements.push(db.sql(
            "UPDATE notification_observation SET revision = revision + 1, paused = ?1, busy = ?2,
               quota = ?3, no_providers = ?4 WHERE id = 1 AND revision = ?5
               AND (SELECT sealed FROM configuration WHERE id = 1) IS ?6",
            &[
                u8::from(paused).into(),
                u8::from(busy).into(),
                u8::from(quota).into(),
                u8::from(no_providers).into(),
                (self.revision as f64).into(),
                self.sealed.as_str().into(),
            ],
        )?);
        let update =
            db.0.batch(statements)
                .await?
                .pop()
                .ok_or_else(|| crate::error("missing queue observation update"))?;
        Ok(update.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0)
    }
}

pub(crate) fn retention_cutoff() -> u64 {
    (worker::Date::now().as_millis() / 1_000).saturating_sub(90 * 24 * 60 * 60)
}

pub async fn prune(
    db: &Db,
    cutoff: u64,
    notifications_due: bool,
    warnings_due: bool,
) -> Result<()> {
    let args = [(cutoff as f64).into()];
    if notifications_due {
        db.sql(
            "DELETE FROM service_notifications WHERE sequence IN (
                SELECT sequence FROM service_notifications WHERE finished > 0 AND finished < ?
                ORDER BY finished LIMIT 250
            )",
            &args,
        )?
        .run()
        .await?;
    }
    if warnings_due {
        db.sql("DELETE FROM dismissed_warnings WHERE created < ?", &args)?
            .run()
            .await?;
    }
    Ok(())
}

#[derive(Deserialize)]
struct Test {
    #[serde(default)]
    name: String,
    event: Option<Kind>,
}

#[derive(Deserialize)]
struct OperatorEvent {
    kind: Kind,
    #[serde(default)]
    message: String,
    #[serde(default)]
    release: String,
}

async fn test(env: &Env, settings: &Settings, input: Test, provider: Option<&str>) -> Result<bool> {
    let target = settings.notifications.iter().find(|target| {
        (input.name.is_empty() || target.name == input.name)
            && provider.is_none_or(|kind| target.provider.kind() == kind)
    });
    let Some(target) = target else {
        return Ok(false);
    };
    let message = Message::new(input.event.unwrap_or(Kind::Other), "", "Notification test");
    let priority = target
        .events
        .get(&message.kind.preference())
        .copied()
        .unwrap_or(0)
        .max(-2);
    send(
        env,
        crate::outbound::Client::new(env, settings),
        target,
        priority,
        &format!("test-{}", nonce()?),
        &message,
        true,
    )
    .await
}

pub async fn compatibility_test(
    env: &Env,
    db: &Db,
    params: &Params,
    provider: &str,
) -> Result<Response> {
    let settings = config::current(env, db).await?;
    let input = Test {
        name: arg(params, "notification").into(),
        event: None,
    };
    let delivered = test(env, &settings, input, Some(provider))
        .await
        .unwrap_or(false);
    let message = if delivered {
        "Notification delivered"
    } else {
        "Notification could not be delivered"
    };
    crate::api::application_outcome(delivered, message, "notification_delivery_failed")
}

pub async fn serve(mut request: Request, env: &Env, db: &Db, path: &str) -> Result<Response> {
    if request.method() != Method::Post {
        return failure("Unsupported method", 405);
    }
    let Ok(bytes) = bounded(request.stream()?, 4096).await else {
        return failure("Notification request exceeds the size limit", 413);
    };
    if path == "/api/notifications/test" {
        let Ok(input) = serde_json::from_slice::<Test>(&bytes) else {
            return failure("Provide a saved notification destination", 400);
        };
        if input.name.is_empty() {
            return failure("Provide a saved notification destination", 400);
        }
        let settings = config::current(env, db).await?;
        if test(env, &settings, input, None).await.unwrap_or(false) {
            return success();
        }
        return failure("Notification destination did not accept the test", 502);
    }
    let Ok(input) = serde_json::from_slice::<OperatorEvent>(&bytes) else {
        return failure("Provide a service event", 400);
    };
    let (event_id, body) = match input.kind {
        Kind::ServiceReady
            if input.release.len() == 40
                && input.release.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            (
                format!("ready-{}", input.release.to_ascii_lowercase()),
                format!("Release {} is healthy.", input.release.to_ascii_lowercase()),
            )
        }
        Kind::Other
            if !input.message.trim().is_empty()
                && input.message.len() <= 240
                && !input.message.chars().any(char::is_control) =>
        {
            (format!("operator-{}", nonce()?), input.message)
        }
        _ => return failure("Provide an operator message or a ready release SHA", 400),
    };
    emit(env, db, &event_id, Message::new(input.kind, "", &body)).await?;
    success()
}

pub async fn poll_result(env: &Env, db: &Db, attempted: usize, failures: usize) -> Result<()> {
    let id = nonce()?;
    emit(
        env,
        db,
        &format!("rss-{id}"),
        Message::new(
            Kind::Rss,
            "",
            &format!(
                "RSS sources polled for {attempted} feed(s). {failures} feed(s) could not be read."
            ),
        ),
    )
    .await?;
    if failures > 0 {
        let hour = worker::Date::now().as_millis() / 3_600_000;
        emit(
            env,
            db,
            &format!("rss-error-{hour}"),
            Message::new(Kind::Error, "", "One or more RSS feeds failed."),
        )
        .await?;
    }
    Ok(())
}

pub use crate::failure::storage_limit;
