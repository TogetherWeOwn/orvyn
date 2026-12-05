use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use worker::{Env, Method, Request, Response, Result};

use crate::{
    access::Access,
    api::{failure, settings_revision, success},
    bounded,
    config::{self, Settings},
    coordinator::{self, Command},
    db::Db,
    error, scheduler,
};

#[derive(Deserialize)]
struct SealedSettings {
    sealed: String,
}

#[derive(Deserialize)]
struct BackupTimestamp {
    created: u64,
}

async fn snapshot(env: &Env, db: &Db) -> Result<(scheduler::State, Settings, Option<u64>)> {
    let [state, settings, backup]: [worker::D1Result; 3] =
        db.0.batch(vec![
            scheduler::state_statement(db),
            config::sealed_current_statement(db),
            db.prepare("SELECT created FROM configuration_backup WHERE id = 1"),
        ])
        .await?
        .try_into()
        .map_err(|_| error("missing admin snapshot results"))?;
    let state = state
        .results::<scheduler::State>()?
        .pop()
        .ok_or_else(|| error("missing queue controls"))?;
    let sealed = settings
        .results::<SealedSettings>()?
        .pop()
        .map(|row| row.sealed);
    let settings = config::decode(env, sealed)?;
    let backup_at = backup
        .results::<BackupTimestamp>()?
        .pop()
        .map(|row| row.created);
    Ok((state, settings, backup_at))
}

pub(crate) enum SettingsChange<'a> {
    DisplayOnly,
    Operational,
    Schedule,
    RenameCategory(&'a str, &'a str),
}

impl SettingsChange<'_> {
    pub(crate) fn edit(settings: &Settings, mut previous: Settings) -> Self {
        if settings.scheduled_actions != previous.scheduled_actions {
            return Self::Schedule;
        }

        // Compare the fully resolved settings so new operational fields are included by default.
        previous.dashboard.clone_from(&settings.dashboard);
        previous.interface_language = settings.interface_language;
        previous.alerts.clone_from(&settings.alerts);
        previous.helpful_warnings = settings.helpful_warnings;
        previous.password_count = settings.password_count;
        for (old, new) in previous.servers.iter_mut().zip(&settings.servers) {
            old.display_name.clone_from(&new.display_name);
            old.notes.clone_from(&new.notes);
        }
        for (old, new) in previous.webhooks.iter_mut().zip(&settings.webhooks) {
            // Redacted readback mirrors explicit events into the legacy flags.
            if old.events.is_some() && new.events.is_some() {
                old.completed = new.completed;
                old.failed = new.failed;
            }
        }
        if *settings == previous {
            Self::DisplayOnly
        } else {
            Self::Operational
        }
    }
}

pub(crate) async fn save(
    env: &Env,
    db: &Db,
    previous: Option<&str>,
    settings: &Settings,
    change: SettingsChange<'_>,
) -> Result<Response> {
    let rename = match change {
        SettingsChange::RenameCategory(from, to) => Some((from, to)),
        _ => None,
    };
    let reset_cursor = matches!(
        change,
        SettingsChange::Schedule | SettingsChange::RenameCategory(..)
    );
    let sealed = config::encode(env, settings)?;
    let minute = worker::Date::now().as_millis() / scheduler::MINUTE_MS;
    if !scheduler::save(db, previous, &sealed, reset_cursor, minute, rename).await? {
        if scheduler::state(db).await?.settings_locked != 0 {
            return failure("Settings are locked by an administrator", 423);
        }
        if rename.is_some() {
            return failure("Settings changed or a job in this category is still processing. Reload and try again.", 409);
        }
        return failure("Settings changed. Reload them before saving.", 409);
    }
    crate::diagnostics::invalidate_policy();
    if !matches!(change, SettingsChange::DisplayOnly) {
        coordinator::command(env, Command::Wake).await?;
    }
    let mut response = success()?;
    response
        .headers_mut()
        .set("x-settings-revision", &settings_revision(Some(&sealed)))?;
    Ok(response)
}

pub async fn serve(
    mut req: Request,
    env: &Env,
    db: &Db,
    path: &str,
    access: Access,
) -> Result<Response> {
    match (req.method(), path) {
        (Method::Get, "/api/admin/audit") => crate::audit::recent(env, db).await,
        (Method::Post, "/api/admin/configuration/export" | "/api/admin/configuration/import") => {
            crate::portable_config::transfer(req, env, db, path.ends_with("/import")).await
        }
        (Method::Get, "/api/admin") => {
            let (state, settings, backup_at) = snapshot(env, db).await?;
            let bytes = if settings.monthly_quota_bytes > 0 {
                scheduler::quota_bytes(db, &settings).await?
            } else {
                0
            };
            Response::from_json(&json!({
                "access": access.status(),
                "role": access.role(),
                "settings_locked": state.settings_locked != 0,
                "backup_at": backup_at,
                "post_processing_paused": state.post_processing_paused != 0,
                "quota_enabled": state.quota_enabled != 0,
                "quota_limit_bytes": settings.monthly_quota_bytes,
                "quota_used_bytes": bytes,
                "quota_period": settings.quota_period,
                "quota_rollover_day": settings.quota_rollover_day,
                "quota_reached": state.quota_enabled != 0 && settings.monthly_quota_bytes > 0
                    && bytes >= settings.monthly_quota_bytes,
            }))
        }
        (
            Method::Put,
            "/api/admin/settings-lock" | "/api/admin/post-processing-pause" | "/api/admin/quota",
        ) => {
            #[derive(Deserialize)]
            struct Control {
                enabled: bool,
            }
            let Ok(bytes) = bounded(req.stream()?, 1_024).await else {
                return failure("Control exceeds the size limit", 413);
            };
            let Ok(control) = serde_json::from_slice::<Control>(&bytes) else {
                return failure("Provide an enabled boolean", 400);
            };
            if path == "/api/admin/post-processing-pause" {
                return post_processing_pause(env, db, control.enabled).await;
            }
            let query = match path {
                "/api/admin/settings-lock" => {
                    "UPDATE queue_control SET settings_locked = ? WHERE id = 1"
                }
                _ => "UPDATE queue_control SET quota_enabled = ? WHERE id = 1",
            };
            db.sql(query, &[u8::from(control.enabled).into()])?
                .run()
                .await?;
            coordinator::command(env, Command::Wake).await?;
            success()
        }
        (Method::Post, "/api/admin/backup") => backup(db, false).await,
        (Method::Post, "/api/admin/restore") => {
            let sealed: Option<String> = db
                .prepare("SELECT sealed FROM configuration_backup WHERE id = 1")
                .first(Some("sealed"))
                .await?;
            let Some(sealed) = sealed else {
                return failure("No settings backup is available", 404);
            };
            let restored = config::decode(env, Some(sealed))?;
            if let Err(message) = restored.validate() {
                return failure(message, 400);
            }
            let previous = config::sealed_current(db).await?;
            save(
                env,
                db,
                previous.as_deref(),
                &restored,
                SettingsChange::Schedule,
            )
            .await
        }
        _ => failure("Unknown API route", 404),
    }
}

pub(crate) async fn post_processing_pause(env: &Env, db: &Db, paused: bool) -> Result<Response> {
    db.sql(
        "UPDATE queue_control SET post_processing_paused = ? WHERE id = 1",
        &[u8::from(paused).into()],
    )?
    .run()
    .await?;
    coordinator::command(env, Command::Wake).await?;
    success()
}

pub async fn backup(db: &Db, compatibility: bool) -> Result<Response> {
    let result = db
        .prepare(
            "INSERT INTO configuration_backup (id, sealed, created)
         SELECT 1, sealed, unixepoch() FROM configuration WHERE id = 1
         ON CONFLICT(id) DO UPDATE SET sealed = excluded.sealed, created = excluded.created",
        )
        .run()
        .await?;
    let created = result.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0;
    let message = if created {
        "Settings backup created"
    } else {
        "Save settings before backing them up"
    };
    if compatibility {
        crate::api::application_outcome(created, message, "backup_unavailable")
    } else if created {
        success()
    } else {
        failure(message, 409)
    }
}

#[derive(Deserialize, Serialize)]
struct Alert {
    id: String,
    dismiss_id: String,
    name: String,
    category: String,
    state: String,
    failure: Option<String>,
    #[serde(skip_serializing)]
    phase: String,
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    failure_ref: Option<nzb_core::observability::Reference>,
    finished: u64,
}

impl Alert {
    fn system(id: &str, dismiss_id: String, name: &str, finished: u64) -> Self {
        Self {
            id: id.into(),
            dismiss_id,
            name: name.into(),
            category: "System".into(),
            state: "warning".into(),
            failure: None,
            phase: String::new(),
            failure_ref: None,
            finished,
        }
    }
}

async fn alerts(env: &Env, db: &Db) -> Result<Vec<Alert>> {
    let sealed = config::sealed_current(db).await?;
    // The configuration blob is read once; the revision id hashes the same value.
    let revision =
        URL_SAFE_NO_PAD.encode(&Sha256::digest(sealed.as_deref().unwrap_or_default())[..12]);
    let settings = &config::decode(env, sealed)?;
    let alerts = &settings.alerts;
    let categories = serde_json::to_string(&alerts.categories)?;
    let quota_checked = settings.helpful_warnings && settings.monthly_quota_bytes > 0;
    let credentials_checked =
        settings.api_warnings && settings.log_level >= crate::diagnostics::Level::Warn;
    let mut statements = vec![db.sql(
        "SELECT id, id || '-' || attempt || '-' || finished AS dismiss_id, name, category, state, phase, failure, finished
         FROM jobs AS j WHERE finished IS NOT NULL AND hidden = 0
           AND ((?1 = 1 AND state = 'failed') OR (?2 = 1 AND state = 'completed'))
           AND (?3 = '[]' OR category IN (SELECT value FROM json_each(?3)))
           AND NOT EXISTS (SELECT 1 FROM dismissed_warnings WHERE id = j.id || '-' || j.attempt || '-' || j.finished)
         ORDER BY finished DESC, sequence DESC LIMIT 50",
        &[u8::from(alerts.failures).into(), u8::from(alerts.completions).into(), categories.into()],
    )?];
    if quota_checked {
        statements.push(scheduler::state_statement(db));
        statements.push(scheduler::quota_usage_statement(db, settings)?);
    }
    if credentials_checked {
        statements.push(crate::diagnostics::recent_statement(db, true)?);
    }
    let mut results = db.0.batch(statements).await?.into_iter();
    let mut next = || {
        results
            .next()
            .ok_or_else(|| error("missing warning results"))
    };
    let mut items: Vec<Alert> = next()?.results()?;
    let quota = if quota_checked {
        let state = next()?
            .results::<scheduler::State>()?
            .pop()
            .ok_or_else(|| error("missing queue controls"))?;
        let usage = next()?;
        if state.quota_enabled != 0 {
            Some(
                usage
                    .results::<scheduler::QuotaUsage>()?
                    .pop()
                    .ok_or_else(|| error("missing quota usage"))?,
            )
        } else {
            None
        }
    } else {
        None
    };
    let credential_event = if credentials_checked {
        next()?.results::<crate::diagnostics::Event>()?.pop()
    } else {
        None
    };
    for item in &mut items {
        item.failure_ref =
            crate::db::failure_ref(&item.id, &item.state, &item.phase, item.failure.as_deref());
        if let Some(failure) = &mut item.failure {
            let (reference, message) = nzb_core::observability::split_failure(failure);
            if reference.is_some() {
                *failure = message.into();
            }
        }
    }
    let mut system = Vec::new();
    if settings.helpful_warnings {
        let now = worker::Date::now().as_millis();
        let conditions = [
            (
                !settings.servers.iter().any(|server| server.enabled),
                "providers",
                "No enabled Usenet provider",
                revision,
            ),
            (
                quota
                    .as_ref()
                    .is_some_and(|usage| usage.bytes >= settings.monthly_quota_bytes),
                "quota",
                "Download quota reached",
                quota.map_or_else(String::new, |usage| usage.started.to_string()),
            ),
        ];
        for (present, id, name, period) in conditions {
            if present {
                system.push(Alert::system(
                    id,
                    format!("system-{id}-{period}"),
                    name,
                    now / 1000,
                ));
            }
        }
    }
    if let Some(event) = credential_event {
        system.push(Alert::system(
            "api-credentials",
            format!("system-api-credentials-{}", event.minute),
            "API credential rejected",
            event.minute * 60,
        ));
    }
    if !system.is_empty() {
        #[derive(Deserialize)]
        struct Dismissed {
            id: String,
        }

        let ids: Vec<_> = system.iter().map(|item| &item.dismiss_id).collect();
        let dismissed: Vec<Dismissed> = db
            .sql(
                "SELECT id FROM dismissed_warnings WHERE id IN (SELECT value FROM json_each(?))",
                &[serde_json::to_string(&ids)?.into()],
            )?
            .all()
            .await?
            .results()?;
        items.extend(
            system
                .into_iter()
                .filter(|item| !dismissed.iter().any(|entry| entry.id == item.dismiss_id)),
        );
    }
    Ok(items)
}

pub async fn warnings(env: &Env, db: &Db) -> Result<Response> {
    Response::from_json(&json!({"alerts": alerts(env, db).await?}))
}

async fn dismiss(db: &Db, id: &str) -> Result<()> {
    db.sql(
        "INSERT OR IGNORE INTO dismissed_warnings (id) VALUES (?)",
        &[id.into()],
    )?
    .run()
    .await?;
    Ok(())
}

pub async fn dismiss_warning(mut req: Request, env: &Env, db: &Db) -> Result<Response> {
    #[derive(Deserialize)]
    struct Dismiss {
        id: String,
    }
    let Ok(bytes) = bounded(req.stream()?, 1024).await else {
        return failure("Warning dismissal exceeds the size limit", 413);
    };
    let Ok(input) = serde_json::from_slice::<Dismiss>(&bytes) else {
        return failure("Provide a warning ID", 400);
    };
    if !alerts(env, db)
        .await?
        .iter()
        .any(|item| item.dismiss_id == input.id)
    {
        return failure("Unknown or dismissed warning", 404);
    }
    dismiss(db, &input.id).await?;
    success()
}

pub async fn compatible_warnings(env: &Env, db: &Db, clear: bool) -> Result<Response> {
    let items = alerts(env, db).await?;
    if clear {
        let ids: Vec<_> = items.iter().map(|item| &item.dismiss_id).collect();
        db.sql(
            "INSERT OR IGNORE INTO dismissed_warnings (id) SELECT value FROM json_each(?)",
            &[serde_json::to_string(&ids)?.into()],
        )?
        .run()
        .await?;
        return Response::from_json(&json!({"warnings": []}));
    }
    let warnings: Vec<_> = items
        .iter()
        .map(|item| match &item.failure {
            Some(message) => format!("{}: {message}", item.name),
            None => item.name.clone(),
        })
        .collect();
    Response::from_json(&json!({"warnings": warnings}))
}
