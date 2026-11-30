use serde::Deserialize;
use serde_json::json;
use worker::{Env, Method, Request, Response, Result};

use crate::{
    access::Access,
    api::{failure, success},
    bounded,
    config::{self, DashboardAlerts, Settings},
    coordinator::{self, Command},
    db::Db,
    scheduler,
};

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
    coordinator::command(env, Command::Wake).await?;
    success()
}

pub async fn serve(
    mut req: Request,
    env: &Env,
    db: &Db,
    path: &str,
    access: Access,
) -> Result<Response> {
    match (req.method(), path) {
        (Method::Get, "/api/admin") => {
            let (state, settings, backup_at) =
                futures_util::try_join!(scheduler::state(db), config::current(env, db), async {
                    db.0.prepare("SELECT created FROM configuration_backup WHERE id = 1")
                        .first::<u64>(Some("created"))
                        .await
                },)?;
            let bytes = if settings.monthly_quota_bytes > 0 {
                scheduler::quota_bytes(db, &settings).await?
            } else {
                0
            };
            Response::from_json(&json!({
                "access": access.status(),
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
        (Method::Post, "/api/admin/backup") => {
            let result = db.0.prepare(
                "INSERT INTO configuration_backup (id, sealed, created)
                 SELECT 1, sealed, unixepoch() FROM configuration WHERE id = 1
                 ON CONFLICT(id) DO UPDATE SET sealed = excluded.sealed, created = excluded.created",
            ).run().await?;
            if result.meta()?.and_then(|meta| meta.changes).unwrap_or(0) == 0 {
                return failure("Save settings before backing them up", 409);
            }
            success()
        }
        (Method::Post, "/api/admin/restore") => {
            let sealed: Option<String> =
                db.0.prepare("SELECT sealed FROM configuration_backup WHERE id = 1")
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

pub async fn warnings(db: &Db, alerts: &DashboardAlerts) -> Result<Response> {
    #[derive(Deserialize, serde::Serialize)]
    struct Alert {
        id: String,
        name: String,
        category: String,
        state: String,
        failure: Option<String>,
        finished: u64,
    }

    let categories = serde_json::to_string(&alerts.categories)?;
    let items: Vec<Alert> = db
        .sql(
            "SELECT id, name, category, state, failure, finished FROM jobs
         WHERE finished IS NOT NULL AND hidden = 0
           AND ((?1 = 1 AND state = 'failed') OR (?2 = 1 AND state = 'completed'))
           AND (?3 = '[]' OR category IN (SELECT value FROM json_each(?3)))
         ORDER BY finished DESC, sequence DESC LIMIT 50",
            &[
                u8::from(alerts.failures).into(),
                u8::from(alerts.completions).into(),
                categories.into(),
            ],
        )?
        .all()
        .await?
        .results()?;
    Response::from_json(&json!({ "alerts": items }))
}
