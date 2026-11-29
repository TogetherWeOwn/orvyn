use std::time::Duration;

use nzb_storage::{workers::R2Store, MultipartStore};
use serde::{Deserialize, Serialize};
use worker::{durable_object, DurableObject, Env, Method, Request, Response, Result, State};

use crate::{
    db::{Db, Job, Journal, Upload},
    error, integrations,
    pipeline::index_key,
    runtime::Workflow,
};
use nzb_storage::CleanupJournal;

pub const ID_PREFIX: &str = "job-";

#[derive(Serialize, Deserialize)]
pub struct NewJob {
    pub id: String,
    pub name: String,
    pub category: String,
    pub priority: i32,
    pub bytes: u64,
    pub xml: String,
    #[serde(default)]
    pub fingerprint: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Command {
    Add(NewJob),
    Wake,
    PollFeeds,
    Pause { id: Option<String>, paused: bool },
    Delete { id: String, history: bool },
}

#[durable_object]
pub struct QueueCoordinator {
    state: State,
    env: Env,
}

impl DurableObject for QueueCoordinator {
    fn new(state: State, env: Env) -> Self {
        Self { state, env }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        if req.method() != Method::Post || req.path() != "/commands" {
            return Response::error("Unknown coordinator command", 404);
        }
        let command: Command = req.json().await?;
        let db = Db::new(&self.env)?;
        self.wake(Duration::from_millis(100)).await?;
        let changed = match command {
            Command::Add(job) => self.add(&db, job).await?,
            Command::Wake => true,
            Command::PollFeeds => {
                db.0.prepare("UPDATE feed_poll SET next_poll = 0")
                    .run()
                    .await?;
                true
            }
            Command::Pause { id: None, paused } => {
                db.sql(
                    "UPDATE queue_control SET paused = ? WHERE id = 1",
                    &[u8::from(paused).into()],
                )?
                .run()
                .await?;
                true
            }
            Command::Pause {
                id: Some(id),
                paused,
            } => {
                let sql = if paused {
                    "UPDATE jobs SET state = 'paused' WHERE id = ? AND state IN ('queued', 'active')"
                } else {
                    "UPDATE jobs SET state = CASE running WHEN 1 THEN 'active' ELSE 'queued' END WHERE id = ? AND state = 'paused'"
                };
                changed(db.sql(sql, &[id.into()])?.run().await?)?
            }
            Command::Delete { id, history } => {
                let sql = if history {
                    "UPDATE jobs SET hidden = 1 WHERE id = ? AND finished IS NOT NULL AND hidden = 0"
                } else {
                    "UPDATE jobs SET state = CASE running WHEN 1 THEN 'cancelling' ELSE 'deleted' END,
                     hidden = 1, cleanup = CASE running WHEN 1 THEN 0 ELSE 1 END,
                     finished = CASE running WHEN 1 THEN NULL ELSE unixepoch() END
                     WHERE id = ? AND finished IS NULL AND hidden = 0"
                };
                changed(db.sql(sql, &[id.into()])?.run().await?)?
            }
        };
        self.wake(Duration::from_millis(100)).await?;
        Response::from_json(&changed)
    }

    async fn alarm(&self) -> Result<Response> {
        let db = Db::new(&self.env)?;
        match self.tick(&db).await {
            Ok(true) => self.wake(Duration::from_secs(10)).await?,
            Ok(false) => {}
            Err(err) => {
                self.wake(Duration::from_secs(10)).await?;
                return Err(err);
            }
        }
        Response::ok("ok")
    }
}

impl QueueCoordinator {
    pub(crate) async fn add(&self, db: &Db, job: NewJob) -> Result<bool> {
        let id = job.id.as_str();
        let inserted = db.sql(
            "INSERT OR IGNORE INTO jobs (id, name, category, priority, bytes, state, hidden, fingerprint)
             VALUES (?, ?, ?, ?, ?, 'ingesting', 1, ?)",
            &[id.into(), job.name.into(), job.category.into(), job.priority.into(),
              (job.bytes as f64).into(), job.fingerprint.map_or(worker::wasm_bindgen::JsValue::NULL, Into::into)],
        )?.run().await?;
        if !changed(inserted)? {
            return Ok(false);
        }
        let write = self
            .env
            .bucket("STAGING")?
            .put(index_key(id), job.xml.into_bytes())
            .execute()
            .await;
        if write.is_err() {
            db.sql(
                "UPDATE jobs SET state = 'deleted', cleanup = 1 WHERE id = ? AND state = 'ingesting'",
                &[id.into()],
            )?.run().await?;
            return Err(error("could not store the NZB"));
        }
        db.sql(
            "UPDATE jobs SET state = ?, hidden = 0 WHERE id = ? AND state = 'ingesting'",
            &[
                if job.priority == -2 {
                    "paused"
                } else {
                    "queued"
                }
                .into(),
                id.into(),
            ],
        )?
        .run()
        .await?;
        Ok(true)
    }

    async fn wake(&self, delay: Duration) -> Result<()> {
        let storage = self.state.storage();
        let deadline = worker::Date::now().as_millis() as i64 + delay.as_millis() as i64;
        if !storage
            .get_alarm()
            .await?
            .is_some_and(|current| current <= deadline)
        {
            storage.set_alarm(delay).await?;
        }
        Ok(())
    }

    async fn tick(&self, db: &Db) -> Result<bool> {
        db.0.prepare("UPDATE jobs SET state = 'deleted', cleanup = 1 WHERE state = 'ingesting' AND created < unixepoch() - 600")
            .run().await?;
        let cleaning: Option<String> =
            db.0.prepare(
                "SELECT id FROM jobs WHERE cleanup = 1 ORDER BY running DESC, sequence LIMIT 1",
            )
            .first(Some("id"))
            .await?;
        if let Some(id) = &cleaning {
            self.cleanup(db, id).await?;
        }

        let pending_notifications = integrations::deliver(&self.env, db).await?;
        let polled = integrations::poll(self, &self.env, db).await?;
        let paused = db.paused().await?;
        let active = if let Some(active) = db.active().await? {
            Some(active)
        } else if paused {
            None
        } else {
            db.0.prepare(
                "UPDATE jobs SET state = 'active', phase = 'Starting', running = 1,
                 snapshot = CASE started WHEN 1 THEN snapshot ELSE (SELECT sealed FROM configuration WHERE id = 1) END
                 WHERE id = (SELECT id FROM jobs WHERE state = 'queued' ORDER BY priority DESC, sequence LIMIT 1)
                 AND (SELECT paused FROM queue_control WHERE id = 1) = 0
                 RETURNING *"
            ).first(None).await?
        };
        if let Some(job) = active {
            self.sync(db, job, paused).await?;
            Ok(true)
        } else {
            let ingesting =
                db.0.prepare("SELECT id FROM jobs WHERE state = 'ingesting' LIMIT 1")
                    .first::<String>(Some("id"))
                    .await?;
            Ok(cleaning.is_some() || ingesting.is_some() || pending_notifications || polled)
        }
    }

    async fn sync(&self, db: &Db, job: Job, paused: bool) -> Result<()> {
        let workflow = Workflow::new(&self.env)?;
        let instance = if job.started == 0 {
            // Deterministic instance ID makes a retry after an ambiguous create response safe.
            let instance = workflow.ensure_started(&job.id).await?;
            db.sql(
                "UPDATE jobs SET started = 1 WHERE id = ? AND running = 1",
                &[job.id.as_str().into()],
            )?
            .run()
            .await?;
            instance
        } else {
            workflow.instance(&job.id).await?
        };
        let status = instance.status().await?;
        match status.status.as_str() {
            "complete" | "errored" | "terminated" => {
                let output = status.output.and_then(|outcome| outcome.output);
                let failure = status.error.and_then(|error| {
                    let message: String = error
                        .message
                        .chars()
                        .filter(|ch| !ch.is_control())
                        .take(320)
                        .collect();
                    (!message.is_empty()).then_some(message)
                });
                db.sql(
                    "UPDATE jobs SET state = CASE WHEN state = 'cancelling' THEN 'deleted'
                     WHEN ?1 IS NOT NULL THEN 'completed' ELSE 'failed' END,
                     failure = CASE WHEN state = 'cancelling' OR ?1 IS NOT NULL THEN NULL
                     ELSE coalesce(?3, 'Pipeline failed during ' || phase) END,
                     phase = 'Cleaning staging', cleanup = 1, output = ?1,
                     done_bytes = CASE WHEN ?1 IS NOT NULL THEN bytes ELSE done_bytes END
                     WHERE id = ?2 AND running = 1 AND cleanup = 0",
                    &[
                        output
                            .as_deref()
                            .map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
                        job.id.as_str().into(),
                        failure
                            .as_deref()
                            .map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
                    ],
                )?
                .run()
                .await?;
            }
            "paused" if job.state == "paused" => {
                db.sql(
                    "UPDATE jobs SET running = 0 WHERE id = ? AND state = 'paused'",
                    &[job.id.as_str().into()],
                )?
                .run()
                .await?;
            }
            "paused" if job.state == "cancelling" || (!paused && job.state != "paused") => {
                instance.resume().await?;
            }
            "running" | "queued" | "waiting"
                if job.state != "cancelling" && (paused || job.state == "paused") =>
            {
                instance.pause().await?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn cleanup(&self, db: &Db, id: &str) -> Result<()> {
        let job = db
            .job(id)
            .await?
            .ok_or_else(|| error("missing cleanup job"))?;
        if job.running == 0 && job.started == 1 {
            // A paused job can be removed after its workflow has released the queue slot.
            let instance = Workflow::new(&self.env)?.instance(id).await?;
            match instance.status().await?.status.as_str() {
                "paused" => {
                    instance.terminate().await?;
                    return Ok(());
                }
                "complete" | "errored" | "terminated" => {}
                _ => return Ok(()),
            }
        }
        let store = R2Store(self.env.bucket("STAGING")?);
        let journal = Journal { db, job_id: id };
        let uploads: Vec<Upload> = db
            .sql(
                "SELECT object_key, upload_id FROM staging_uploads WHERE job_id = ? LIMIT 24",
                &[id.into()],
            )?
            .all()
            .await?
            .results()?;
        if uploads.is_empty() {
            if !self.clean_outputs(db, id).await? {
                return Ok(());
            }
            store.0.delete(index_key(id)).await?;
            let mut statements = Vec::new();
            if matches!(job.state.as_str(), "completed" | "failed") {
                let sealed = crate::config::sealed_snapshot(db, id).await?;
                match crate::config::decode(&self.env, sealed) {
                    Ok(settings) => {
                        for hook in settings.webhooks.iter().filter(|hook| {
                            if job.state == "completed" {
                                hook.completed
                            } else {
                                hook.failed
                            }
                        }) {
                            statements.push(db.sql(
                                "INSERT OR IGNORE INTO notification_outbox (job_id, hook, sealed)
                                 SELECT id, ?, snapshot FROM jobs WHERE id = ? AND cleanup = 1 AND snapshot IS NOT NULL",
                                &[hook.name.as_str().into(), id.into()],
                            )?);
                        }
                    }
                    Err(_) => {
                        worker::console_error!("Could not read completed job notification settings")
                    }
                }
            }
            statements.push(db.sql(
                "UPDATE jobs SET running = 0, cleanup = 0, snapshot = NULL,
                 finished = coalesce(finished, unixepoch()),
                 phase = CASE state WHEN 'completed' THEN 'Completed' WHEN 'failed' THEN 'Failed' ELSE 'Deleted' END
                 WHERE id = ? AND cleanup = 1",
                &[id.into()],
            )?);
            db.0.batch(statements).await?;
        } else {
            for entry in uploads {
                if let Some(upload) = entry.upload_id {
                    store
                        .abort(&entry.object_key, &upload)
                        .await
                        .map_err(|e| error(e.to_string()))?;
                }
                store.0.delete(&entry.object_key).await?;
                journal
                    .forget(&entry.object_key)
                    .await
                    .map_err(|e| error(e.to_string()))?;
            }
        }
        Ok(())
    }
    async fn clean_outputs(&self, db: &Db, id: &str) -> Result<bool> {
        use nzb_storage::{s3::S3Store, workers::WorkerHttp};
        let job = db
            .job(id)
            .await?
            .ok_or_else(|| error("missing cleanup job"))?;
        if job.state == "completed" {
            db.sql("DELETE FROM final_objects WHERE job_id = ?", &[id.into()])?
                .run()
                .await?;
            return Ok(true);
        }
        let objects: Vec<Upload> = db
            .sql(
                "SELECT object_key, NULL AS upload_id FROM final_objects WHERE job_id = ? LIMIT 24",
                &[id.into()],
            )?
            .all()
            .await?
            .results()?;
        if objects.is_empty() {
            return Ok(true);
        }
        let settings = crate::config::snapshot(&self.env, db, id).await?;
        let r2 = self.env.bucket("COMPLETED")?;
        let s3 = match settings.destination {
            crate::config::Destination::R2 => None,
            crate::config::Destination::S3 { external } => Some(S3Store::new(
                external.config().map_err(|e| error(e.to_string()))?,
                WorkerHttp,
            )),
        };
        for entry in objects {
            if let Some(store) = &s3 {
                store
                    .delete(&entry.object_key)
                    .await
                    .map_err(|e| error(e.to_string()))?;
            } else {
                r2.delete(&entry.object_key).await?;
            }
            db.sql(
                "DELETE FROM final_objects WHERE job_id = ? AND object_key = ?",
                &[id.into(), entry.object_key.into()],
            )?
            .run()
            .await?;
        }
        Ok(false)
    }
}

fn changed(result: worker::D1Result) -> Result<bool> {
    Ok(result.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0)
}

pub async fn command(env: &Env, command: Command) -> Result<bool> {
    use worker::{wasm_bindgen::JsValue, RequestInit};
    let body = serde_json::to_string(&command).map_err(|_| error("invalid queue command"))?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post)
        .with_body(Some(JsValue::from(body)));
    let request = Request::new_with_init("https://queue.internal/commands", &init)?;
    let mut response = env
        .durable_object("QUEUE")?
        .get_by_name("queue")?
        .fetch_with_request(request)
        .await?;
    if response.status_code() != 200 {
        return Err(error("queue coordinator unavailable"));
    }
    response.json().await
}
