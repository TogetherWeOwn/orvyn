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

pub async fn save(
    env: &Env,
    db: &Db,
    previous: Option<&str>,
    settings: &Settings,
    reset_cursor: bool,
) -> Result<Response> {
    save_with_rename(env, db, previous, settings, reset_cursor, None).await
}

pub async fn save_with_rename(
    env: &Env,
    db: &Db,
    previous: Option<&str>,
    settings: &Settings,
    reset_cursor: bool,
    rename: Option<(&str, &str)>,
) -> Result<Response> {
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
    coordinator::command(env, Command::Wake).await?;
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
            save(env, db, previous.as_deref(), &restored, true).await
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

async fn alerts(db: &Db, settings: &Settings) -> Result<Vec<Alert>> {
    let alerts = &settings.alerts;
    let categories = serde_json::to_string(&alerts.categories)?;
    let mut items: Vec<Alert> = db.sql(
        "SELECT id, id || '-' || attempt || '-' || finished AS dismiss_id, name, category, state, phase, failure, finished
         FROM jobs AS j WHERE finished IS NOT NULL AND hidden = 0
           AND ((?1 = 1 AND state = 'failed') OR (?2 = 1 AND state = 'completed'))
           AND (?3 = '[]' OR category IN (SELECT value FROM json_each(?3)))
           AND NOT EXISTS (SELECT 1 FROM dismissed_warnings WHERE id = j.id || '-' || j.attempt || '-' || j.finished)
         ORDER BY finished DESC, sequence DESC LIMIT 50",
        &[u8::from(alerts.failures).into(), u8::from(alerts.completions).into(), categories.into()],
    )?.all().await?.results()?;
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
    if settings.helpful_warnings {
        let now = worker::Date::now().as_millis();
        let quota =
            if settings.monthly_quota_bytes > 0 && scheduler::state(db).await?.quota_enabled != 0 {
                Some(scheduler::quota_usage(db, settings).await?)
            } else {
                None
            };
        let revision = config::sealed_current(db).await?.unwrap_or_default();
        let revision = URL_SAFE_NO_PAD.encode(&Sha256::digest(revision)[..12]);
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
            if !present {
                continue;
            }
            let dismiss_id = format!("system-{id}-{period}");
            if db
                .sql(
                    "SELECT id FROM dismissed_warnings WHERE id = ?",
                    &[dismiss_id.as_str().into()],
                )?
                .first::<String>(Some("id"))
                .await?
                .is_none()
            {
                items.push(Alert {
                    id: id.into(),
                    dismiss_id,
                    name: name.into(),
                    category: "System".into(),
                    state: "warning".into(),
                    failure: None,
                    phase: String::new(),
                    failure_ref: None,
                    finished: now / 1000,
                });
            }
        }
    }
    if settings.api_warnings && settings.log_level >= crate::diagnostics::Level::Warn {
        if let Some(event) = crate::diagnostics::recent(db, true).await?.pop() {
            let dismiss_id = format!("system-api-credentials-{}", event.minute);
            if db
                .sql(
                    "SELECT id FROM dismissed_warnings WHERE id = ?",
                    &[dismiss_id.as_str().into()],
                )?
                .first::<String>(Some("id"))
                .await?
                .is_none()
            {
                items.push(Alert {
                    id: "api-credentials".into(),
                    dismiss_id,
                    name: "API credential rejected".into(),
                    category: "System".into(),
                    state: "warning".into(),
                    failure: None,
                    phase: String::new(),
                    failure_ref: None,
                    finished: event.minute * 60,
                });
            }
        }
    }
    Ok(items)
}

pub async fn warnings(db: &Db, settings: &Settings) -> Result<Response> {
    Response::from_json(&json!({"alerts": alerts(db, settings).await?}))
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

pub async fn dismiss_warning(mut req: Request, db: &Db, settings: &Settings) -> Result<Response> {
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
    if !alerts(db, settings)
        .await?
        .iter()
        .any(|item| item.dismiss_id == input.id)
    {
        return failure("Unknown or dismissed warning", 404);
    }
    dismiss(db, &input.id).await?;
    success()
}

pub async fn compatible_warnings(db: &Db, settings: &Settings, clear: bool) -> Result<Response> {
    let items = alerts(db, settings).await?;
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
