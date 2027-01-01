use std::{cell::Cell, future::Future, pin::Pin, time::Duration};

use nzb_core::observability::{self, Observation, Reference};
use nzb_storage::{workers::R2Store, MultipartStore};
use serde::{Deserialize, Serialize};
#[cfg(not(feature = "articles-worker"))]
use worker::Response;
use worker::{wasm_bindgen::JsValue, Env, Method, Request, Result, State};

use crate::{
    api::{self, Grab},
    config::{self, WebhookEvent},
    db::{Db, Job, JobFilters, QueueSort, Upload, QUEUE_ORDER},
    error, hold, integrations, media_duplicates,
    meter::{route_io, Binding},
    notifications::{
        events::{self, Guard},
        Kind, Message,
    },
    pipeline::Hold,
    runtime::{LaunchFailure, Workflow},
    staging::{self, index_key},
};

pub const ID_PREFIX: &str = "job-";
const COMMAND_PATH: &str = "/commands";
const PRIORITY_BATCH_PATH: &str = "/commands/priority";
const JOB_BATCH_PATH: &str = "/commands/jobs";

#[derive(Serialize, Deserialize)]
pub struct NewJob {
    pub id: String,
    pub name: String,
    pub category: String,
    pub priority: i32,
    pub bytes: u64,
    #[serde(default)]
    pub posted_at: u64,
    pub xml: String,
    #[serde(default)]
    pub fingerprint: Option<String>,
    pub sealed_password: Option<String>,
    #[serde(default = "default_post_processing")]
    pub post_processing: u8,
    #[serde(default)]
    pub proof_fixture: Option<crate::failure::ProofFixture>,
}

#[derive(Deserialize)]
struct GrabClaim {
    id: String,
    grab_payload: String,
    attempt: u32,
    grab_attempts: u32,
}

pub(crate) const fn default_post_processing() -> u8 {
    3
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Command {
    Add(NewJob),
    StageNested {
        parent: String,
        job: NewJob,
    },
    Grab {
        id: String,
        name: String,
        sealed: String,
        #[serde(default)]
        proof_fixture: Option<crate::failure::ProofFixture>,
    },
    TimedPause {
        minutes: u32,
    },
    Wake,
    WakeCurrent,
    PollFeeds,
    ScanInbox,
    ReconcileOrphans {
        operation: crate::orphans::Operation,
        ids: Vec<String>,
    },
    Pause {
        id: Option<String>,
        paused: bool,
    },
    CancelProcessing {
        id: String,
    },
    Purge {
        history: bool,
        filters: JobFilters,
    },
    Archive {
        id: String,
    },
    Restore {
        id: String,
    },
    Sort {
        sort: QueueSort,
        descending: bool,
    },
    MarkCompleted {
        id: String,
    },
    Category {
        id: String,
        category: String,
    },
    Priority {
        id: String,
        priority: i32,
    },
    PriorityBatch {
        ids: Vec<String>,
        priority: i32,
    },
    JobBatch {
        ids: Vec<String>,
        change: JobChange,
    },
    Rename {
        id: String,
        name: String,
        #[serde(default)]
        update_password: bool,
        #[serde(default)]
        sealed_password: Option<String>,
    },
    Move {
        id: String,
        target: String,
        position: Option<u32>,
    },
    Retry {
        id: String,
        sealed_password: Option<String>,
    },
    Processing {
        id: String,
        level: u8,
    },
    SpeedLimit {
        limit: Option<i64>,
    },
    Settle {
        id: String,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum JobChange {
    Pause { paused: bool },
    MarkCompleted,
    Category { category: String },
    Archive,
    Restore,
}

impl JobChange {
    pub fn command(&self, id: String) -> Command {
        match self {
            Self::Pause { paused } => Command::Pause {
                id: Some(id),
                paused: *paused,
            },
            Self::MarkCompleted => Command::MarkCompleted { id },
            Self::Category { category } => Command::Category {
                id,
                category: category.clone(),
            },
            Self::Archive => Command::Archive { id },
            Self::Restore => Command::Restore { id },
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PriorityResult {
    pub ids: Vec<String>,
    pub position: Option<u32>,
}

const SETTLE_WINDOW_MS: u64 = 30_000;
const SETTLE_FAST_MS: u64 = 2_000;
/// The failure of a job whose post-processing the owner cancelled.
const CANCELLED: &str = "Post-processing cancelled";
const CLEANUP_PAGE: u32 = 64;
const CLEANUP_CONCURRENCY: usize = 16;
const CLEANUP_RETRY: Duration = Duration::from_secs(30);

enum WorkflowSyncFailure {
    Launch(LaunchFailure),
    Sync,
}

impl From<LaunchFailure> for WorkflowSyncFailure {
    fn from(failure: LaunchFailure) -> Self {
        Self::Launch(failure)
    }
}

impl From<worker::Error> for WorkflowSyncFailure {
    fn from(_: worker::Error) -> Self {
        Self::Sync
    }
}

pub(crate) fn instance_id(job: &Job) -> String {
    attempt_id(&job.id, job.attempt)
}

fn attempt_id(id: &str, attempt: u32) -> String {
    if attempt == 0 {
        id.into()
    } else {
        format!("{id}-{attempt}")
    }
}

/// The attempt that a Workflow instance of the job runs.
pub(crate) fn instance_attempt(instance: &str, id: &str) -> Option<u32> {
    match instance.strip_prefix(id)? {
        "" => Some(0),
        number => number.strip_prefix('-')?.parse().ok(),
    }
}

#[cfg_attr(
    not(any(feature = "articles-worker", feature = "archive-worker")),
    worker::durable_object
)]
pub struct QueueCoordinator {
    state: State,
    env: Env,
    applied_history_limit: Cell<u32>,
    orphan_mutation: futures_util::lock::Mutex<()>,
    settling: std::cell::RefCell<Option<(String, u64)>>,
    soon: Cell<bool>,
    /// Set once this instance has passed its handover fence. A deploy, including a change of
    /// `PLACEMENT_HINT`, starts a new instance, which checks the fence again.
    handed_over: Cell<bool>,
}

#[cfg(not(any(feature = "articles-worker", feature = "archive-worker")))]
impl worker::DurableObject for QueueCoordinator {
    fn new(state: State, env: Env) -> Self {
        Self {
            state,
            env,
            applied_history_limit: Cell::new(0),
            orphan_mutation: futures_util::lock::Mutex::new(()),
            settling: std::cell::RefCell::new(None),
            soon: Cell::new(false),
            handed_over: Cell::new(false),
        }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        let route = if matches!(
            req.path().as_str(),
            COMMAND_PATH | PRIORITY_BATCH_PATH | JOB_BATCH_PATH
        ) {
            COMMAND_PATH
        } else {
            "unknown"
        };
        let context = Observation::request("queue", route, &req, true);
        observability::http(context, self.serve(&mut req)).await
    }

    async fn alarm(&self) -> Result<Response> {
        let context = Observation::background("queue", "queue tick");
        observability::background(context, self.run_alarm()).await
    }
}

impl QueueCoordinator {
    #[cfg(not(feature = "articles-worker"))]
    async fn serve(&self, req: &mut Request) -> Result<Response> {
        if req.method() != Method::Post
            || !matches!(
                req.path().as_str(),
                COMMAND_PATH | PRIORITY_BATCH_PATH | JOB_BATCH_PATH
            )
        {
            return Response::error("Unknown coordinator command", 404);
        }
        let command: Command = req.json().await?;
        if matches!(command, Command::WakeCurrent) && !self.current()? {
            return Response::from_json(&false);
        }
        let db = Db::new(&self.env)?;
        self.wake(Duration::from_millis(100)).await?;
        let changed = match command {
            Command::Add(job) => self.add(&db, job).await?,
            Command::StageNested { parent, job } => {
                let id = job.id.clone();
                let accepted = self.add_index(&db, job, Some(&parent)).await?;
                link_job(&id, accepted);
                accepted
            }
            Command::Grab { id, name, sealed, proof_fixture } => {
                let accepted = changed(db.sql(
                    "INSERT INTO jobs (id, name, category, priority, bytes, state, phase, grab_payload, proof_fixture)
                 VALUES (?, ?, 'default', 0, 0, 'ingesting', 'Fetching NZB', ?, ?)",
                &[id.as_str().into(), name.into(), sealed.into(), fixture_binding(proof_fixture)],
                )?.run().await?)?;
                link_job(&id, accepted);
                accepted
            }
            Command::TimedPause { minutes } => changed(db.sql(
                "UPDATE queue_control SET paused = 1, pause_until = unixepoch() + ? WHERE id = 1",
                &[(minutes * 60).into()],
            )?.run().await?)?,
            Command::Wake | Command::WakeCurrent => true,
            Command::PollFeeds => {
                db.prepare("UPDATE feed_poll SET next_poll = 0")
                    .run()
                    .await?;
                true
            }
            Command::ScanInbox => {
                db.prepare("UPDATE inbox_scan SET next_scan = 0 WHERE id = 1")
                    .run()
                    .await?;
                true
            }
            Command::ReconcileOrphans { operation, ids } => {
                let _guard = self.orphan_mutation.lock().await;
                let response = crate::orphans::apply(self, &self.env, &db, operation, ids).await?;
                self.wake(Duration::from_millis(100)).await?;
                return Ok(response);
            }
            Command::Pause { id: None, paused } => {
                db.sql(
                    "UPDATE queue_control SET paused = ?, pause_until = NULL WHERE id = 1",
                    &[u8::from(paused).into()],
                )?
                .run()
                .await?;
                true
            }
            Command::Pause { id: Some(id), paused } => {
                self.change_job(&db, &id, &JobChange::Pause { paused }).await?
            }
            Command::Archive { id } => self.change_job(&db, &id, &JobChange::Archive).await?,
            Command::Restore { id } => self.change_job(&db, &id, &JobChange::Restore).await?,
            Command::MarkCompleted { id } => {
                self.change_job(&db, &id, &JobChange::MarkCompleted).await?
            }
            Command::Category { id, category } => {
                self.change_job(&db, &id, &JobChange::Category { category }).await?
            }
            Command::CancelProcessing { id } => changed(db.sql(
                "UPDATE jobs SET state = 'cancelling', failure = 'Post-processing cancelled'
                 WHERE id = ? AND running = 1 AND finished IS NULL AND cleanup = 0 AND hidden = 0
                 AND state IN ('active', 'paused') AND post_processing > 0
                 AND phase IN ('Waiting for post-processing', 'Verifying and repairing',
                     'Extracting archives', 'Preparing output', 'Retaining failed repair files',
                     'Withdrawing early output')
                 AND (coalesce(folder, output_prefix) IS NULL OR (phase <> 'Preparing output' AND EXISTS (
                     SELECT 1 FROM staging_uploads WHERE staging_uploads.job_id = jobs.id
                     AND substr(staging_uploads.object_key, 1, length('_staging/' || jobs.id || '-verified'))
                       = '_staging/' || jobs.id || '-verified')))",
                &[id.into()],
            )?.run().await?)?,
            Command::Purge { history, filters } => {
                db.purge(history, &filters).await?;
                true
            }

            Command::Sort { sort, descending } => {
                db.sort_queue(sort, descending).await?;
                true
            }
            Command::Priority { id, priority } => !set_priority(&db, vec![id], priority).await?.ids.is_empty(),
            Command::PriorityBatch { ids, priority } => {
                let result = set_priority(&db, ids, priority).await?;
                self.wake(Duration::from_millis(100)).await?;
                return Response::from_json(&result);
            }
            Command::JobBatch { ids, change } => {
                let mut handled: Vec<String> = Vec::new();
                for id in ids {
                    if !handled.contains(&id) && self.change_job(&db, &id, &change).await? {
                        handled.push(id);
                    }
                }
                self.wake(Duration::from_millis(100)).await?;
                return Response::from_json(&handled);
            }
            Command::Rename { id, name, update_password, sealed_password } => changed(db.sql(
                "UPDATE jobs SET name = ?2, sealed_password = CASE WHEN ?3 THEN ?4 ELSE sealed_password END
                 WHERE id = ?1 AND state IN ('queued', 'paused') AND hidden = 0
                   AND (NOT ?3 OR (running = 0 AND cleanup = 0))
                   AND (name = ?2 OR NOT EXISTS (SELECT 1 FROM staging_uploads WHERE job_id = jobs.id
                       AND object_key = '_staging/' || jobs.id || ?5))",
                &[id.into(), name.into(), u8::from(update_password).into(),
                  sealed_password.map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
                  crate::pipeline::RAR5_DESTINATION_SUFFIX.into()],
            )?.run().await?)?,
            Command::Move { id, target, position } => db.move_job(&id, &target, position).await?,
            Command::Retry { id, sealed_password } => self.retry(&db, &id, sealed_password.as_deref(), false).await?,
            Command::Processing { id, level } => changed(db.sql(
                "UPDATE jobs SET post_processing = ? WHERE id = ? AND running = 0 AND started = 0
                 AND state IN ('queued', 'paused') AND hidden = 0",
                &[level.into(), id.into()],
            )?.run().await?)?,
            Command::SpeedLimit { limit } => changed(db.sql(
                "UPDATE queue_control SET speed_limit = ? WHERE id = 1",
                &[limit.map_or(worker::wasm_bindgen::JsValue::NULL, |rate| (rate as f64).into())],
            )?.run().await?)?,
            Command::Settle { id } => {
                self.settling.replace(Some((id, worker::Date::now().as_millis())));
                true
            }
        };
        self.wake(Duration::from_millis(100)).await?;
        Response::from_json(&changed)
    }

    #[cfg(not(feature = "articles-worker"))]
    async fn change_job(&self, db: &Db, id: &str, change: &JobChange) -> Result<bool> {
        Ok(match change {
            JobChange::Pause { paused } => {
                if !paused
                    && db.job(id).await?.is_some_and(|job| job.phase == Hold::Extensions.phase())
                {
                    return self.retry(db, id, None, true).await;
                }
                let sql = if *paused {
                    "UPDATE jobs SET state = 'paused' WHERE id = ?1 AND state IN ('queued', 'active')"
                } else {
                    "UPDATE jobs SET state = CASE running WHEN 1 THEN 'active' ELSE 'queued' END,
                     phase = iif(phase = 'Possible media duplicate', 'Waiting', phase)
                     WHERE id = ?1 AND state = 'paused' AND phase NOT IN ('Waiting for archive password', 'Waiting for extension policy')"
                };
                changed(db.sql(sql, &[id.into()])?.run().await?)?
            }
            JobChange::Archive => changed(db.sql(
                "UPDATE jobs SET hidden = 1, history_pinned = 0 WHERE id = ? AND finished IS NOT NULL AND hidden = 0
                    AND state IN ('completed', 'failed')",
                &[id.into()],
            )?.run().await?)?,
            JobChange::Restore => {
                if db.job(id).await?.is_some_and(|job| job.state == "failed")
                    && !db.retryable_grab(id).await?
                    && !staging::index_exists(&self.env, id).await?
                {
                    false
                } else {
                    changed(db.sql(
                        "UPDATE jobs SET hidden = 0, history_pinned = 1 WHERE id = ? AND finished IS NOT NULL
                            AND state IN ('completed', 'failed') AND hidden = 1 AND cleanup = 0
                            AND history_removed = 0",
                        &[id.into()],
                    )?.run().await?)?
                }
            }
            JobChange::MarkCompleted => changed(db.sql(
                "UPDATE jobs SET state = 'completed', phase = 'Marked completed', failure = NULL, grab_payload = NULL,
                    quota_epoch = (SELECT quota_epoch FROM queue_control WHERE id = 1),
                    cleanup = 1 WHERE id = ? AND state = 'failed' AND finished IS NOT NULL AND running = 0 AND hidden = 0",
                &[id.into()],
            )?.run().await?)?,
            JobChange::Category { category } => changed(db.sql(
                "UPDATE jobs SET category = ?1 WHERE id = ?2 AND state IN ('queued', 'paused', 'active')
                    AND hidden = 0 AND coalesce(folder, output_prefix) IS NULL AND phase <> 'Publishing'
                    AND NOT EXISTS (SELECT 1 FROM staging_uploads WHERE job_id = jobs.id
                        AND object_key = '_staging/' || jobs.id || ?3)",
                &[category.as_str().into(), id.into(), crate::pipeline::RAR5_DESTINATION_SUFFIX.into()],
            )?.run().await?)?,
        })
    }

    #[cfg(not(feature = "articles-worker"))]
    fn current(&self) -> Result<bool> {
        let namespace = self.env.durable_object("QUEUE")?;
        let current = namespace.id_from_name(&coordinator_name(&self.env))?;
        Ok(current == self.state.id())
    }

    #[cfg(not(feature = "articles-worker"))]
    async fn handover_delay(&self, db: &Db, retry: Duration) -> Result<Option<Duration>> {
        if self.handed_over.get() {
            return Ok(None);
        }
        #[derive(Deserialize)]
        struct Claim {
            age: f64,
            previous_coordinator: Option<String>,
        }
        let name = coordinator_name(&self.env);
        // SET expressions read the row as it was before this update.
        let claim: Claim = db
            .sql(
                "UPDATE queue_control SET
                    coordinator_since = CASE WHEN coordinator = ?1 THEN coordinator_since
                        WHEN coordinator IS NULL AND ?1 = ?2 THEN 0 ELSE unixepoch() END,
                    previous_coordinator = CASE WHEN coordinator = ?1 THEN previous_coordinator
                        WHEN coordinator IS NULL AND ?1 = ?2 THEN NULL
                        ELSE coalesce(coordinator, ?2) END,
                    coordinator = ?1
                 WHERE id = 1
                 RETURNING unixepoch() - coordinator_since AS age, previous_coordinator",
                &[name.as_str().into(), LEGACY_NAME.into()],
            )?
            .first(None)
            .await?
            .ok_or_else(|| error("missing queue control"))?;
        let fence = crate::runtime::poll_interval(&self.env, HANDOVER_FENCE).as_secs_f64();
        if claim.age < fence {
            let remaining = Duration::from_secs_f64(fence - claim.age);
            return Ok(Some(remaining.max(Duration::from_millis(100))));
        }
        if let Some(previous) = claim.previous_coordinator {
            if command_to::<bool>(&self.env, &previous, None, Command::Wake)
                .await
                .is_err()
            {
                observability::note("queue_predecessor_wake_failed");
            }
            return Ok(Some(retry));
        }
        self.handed_over.set(true);
        Ok(None)
    }

    #[cfg(not(feature = "articles-worker"))]
    async fn acknowledge_retirement(&self) -> Result<()> {
        let db = Db::new(&self.env)?;
        let current = coordinator_name(&self.env);
        let previous: Option<String> = db
            .sql(
                "SELECT previous_coordinator FROM queue_control
                 WHERE id = 1 AND coordinator = ?1 AND previous_coordinator IS NOT NULL",
                &[current.as_str().into()],
            )?
            .first(Some("previous_coordinator"))
            .await?;
        let Some(previous) = previous else {
            return Ok(());
        };
        let namespace = self.env.durable_object("QUEUE")?;
        if namespace.id_from_name(&previous)? == self.state.id() {
            db.sql(
                "UPDATE queue_control SET previous_coordinator = NULL
                 WHERE id = 1 AND coordinator = ?1 AND previous_coordinator = ?2",
                &[current.as_str().into(), previous.as_str().into()],
            )?
            .run()
            .await?;
        }
        Ok(())
    }

    #[cfg(not(feature = "articles-worker"))]
    async fn run_alarm(&self) -> Result<Response> {
        let tick = crate::runtime::poll_interval(&self.env, Duration::from_secs(10));
        if !self.current()? {
            if !matches!(command(&self.env, Command::WakeCurrent).await, Ok(true)) {
                self.wake(tick).await?;
                return Response::ok("handover");
            }
            self.state.storage().delete_alarm().await?;
            self.acknowledge_retirement().await?;
            observability::note("queue_coordinator_retired");
            return Response::ok("retired");
        }
        let db = Db::new(&self.env)?;
        if let Some(delay) = self.handover_delay(&db, tick).await? {
            self.wake(delay).await?;
            return Response::ok("handover");
        }
        if let Some(delay) = self.settle_delay(&db).await {
            self.wake(delay).await?;
            return Response::ok("ok");
        }
        self.soon.set(false);
        match self.tick(&db).await {
            Ok(true) => {
                let delay = if self.soon.get() || self.settling.borrow().is_some() {
                    Duration::from_millis(100)
                } else {
                    tick
                };
                self.wake(delay).await?;
            }
            Ok(false) => {}
            Err(err) => {
                self.wake(tick).await?;
                return Err(err);
            }
        }
        Response::ok("ok")
    }

    #[cfg(not(feature = "articles-worker"))]
    async fn settle_delay(&self, db: &Db) -> Option<Duration> {
        let (id, since) = self.settling.borrow().clone()?;
        let elapsed = worker::Date::now().as_millis().saturating_sub(since);
        let running = elapsed < SETTLE_WINDOW_MS
            && async {
                let job = db
                    .active()
                    .await?
                    .filter(|job| job.id == id && job.started == 1);
                let Some(job) = job else {
                    return Ok::<_, worker::Error>(false);
                };
                let instance = Workflow::new(&self.env)?
                    .instance(&instance_id(&job))
                    .await?;
                Ok(matches!(
                    instance.status().await?.status.as_str(),
                    "running" | "queued" | "waiting"
                ))
            }
            .await
            .unwrap_or(false);
        if running {
            return Some(Duration::from_millis(if elapsed < SETTLE_FAST_MS {
                100
            } else {
                1_000
            }));
        }
        self.settling.replace(None);
        None
    }

    pub(crate) async fn add(&self, db: &Db, job: NewJob) -> Result<bool> {
        let id = job.id.clone();
        let accepted = self.add_index(db, job, None).await?;
        link_job(&id, accepted);
        Ok(accepted)
    }

    async fn add_index(&self, db: &Db, job: NewJob, parent: Option<&str>) -> Result<bool> {
        let settings = config::current(&self.env, db).await?;
        admit_index(&self.env, db, &settings, job, parent).await
    }

    async fn sort_on_arrival(&self, db: &Db, settings: &config::Settings) -> Result<()> {
        sort_on_arrival(db, settings).await
    }

    async fn grab(&self, db: &Db, settings: &config::Settings) -> Result<bool> {
        #[derive(Deserialize)]
        struct Expired {
            id: String,
        }
        let expired: Vec<Expired> = db
            .prepare(
                "UPDATE jobs SET state = 'failed', phase = 'Grab failed',
              failure = 'Could not fetch the NZB after three attempts', finished = unixepoch()
              WHERE state = 'ingesting' AND hidden = 0 AND grab_payload IS NOT NULL
                  AND cleanup = 0
                  AND grab_after <= unixepoch() AND grab_attempts >= 3 RETURNING id",
            )
            .all()
            .await?
            .results()?;
        for job in &expired {
            Observation::job("queue", &job.id, "grab NZB").failure("grab_lease_expired");
        }
        let expired = !expired.is_empty();
        let claim: Option<GrabClaim> =
            db.prepare(
                "UPDATE jobs SET grab_attempts = grab_attempts + 1, grab_after = unixepoch() + 60
             WHERE id = (SELECT id FROM jobs WHERE state = 'ingesting' AND hidden = 0
                AND cleanup = 0 AND grab_payload IS NOT NULL AND grab_after <= unixepoch() AND grab_attempts < 3
                ORDER BY grab_after, sequence LIMIT 1)
             RETURNING id, grab_payload, attempt, grab_attempts",
            )
            .first(None)
            .await?;
        let Some(claim) = claim else {
            return Ok(expired);
        };
        let context = Observation::job("queue", &claim.id, "grab NZB");
        let result = observability::scope(
            Some(context.clone()),
            self.grab_claim(db, settings, claim, expired),
        )
        .await;
        if result.is_err() {
            context.failure("grab_failed");
        }
        result
    }

    async fn grab_claim(
        &self,
        db: &Db,
        settings: &config::Settings,
        claim: GrabClaim,
        expired: bool,
    ) -> Result<bool> {
        let id = claim.id;
        let lease = (claim.attempt, claim.grab_attempts);
        let options: Grab = match config::unseal(&self.env, &claim.grab_payload, id.as_bytes())
            .ok()
            .and_then(|value| serde_json::from_slice(&value).ok())
        {
            Some(options) => options,
            None => {
                return self
                    .fail_grab(
                        db,
                        &id,
                        lease,
                        "grab_source_unreadable",
                        "Could not open the stored URL. Submit the source URL again.",
                    )
                    .await
            }
        };
        let (filename, bytes) = match integrations::timed(api::fetch_index(
            crate::outbound::Client::new(&self.env, settings),
            &options.url,
        ))
        .await
        {
            Ok(index) => index,
            Err(_) if lease.1 >= 3 => {
                return self
                    .fail_grab(
                        db,
                        &id,
                        lease,
                        "grab_source_fetch_exhausted",
                        "Could not fetch the NZB after three attempts",
                    )
                    .await;
            }
            Err(_) => {
                observability::note("grab_retry");
                db.sql("UPDATE jobs SET phase = 'Waiting to retry NZB fetch', grab_after = unixepoch() + ?1
                    WHERE id = ?2 AND state = 'ingesting' AND attempt = ?3 AND grab_attempts = ?4",
                    &[(10 * lease.1).into(), id.as_str().into(), lease.0.into(), lease.1.into()],
                )?.run().await?;
                return Ok(expired);
            }
        };
        let (filename, bytes) = match api::grab_index(&self.env, filename, bytes, &options.options)
            .await
        {
            Ok(index) => index,
            Err(message) => return self.fail_grab(db, &id, lease, "grab_failed", message).await,
        };
        let job = match api::prepare_index(
            &self.env,
            settings,
            &options.options,
            filename,
            bytes,
            id.clone(),
        ) {
            Ok(job) => job,
            Err(error) => {
                return self
                    .fail_grab(db, &id, lease, "grab_failed", &error.message)
                    .await;
            }
        };
        let staging = self.env.bucket("STAGING")?;
        let key = staging::grab_index_key(&id, lease.0, lease.1);
        if staging
            .put(&key, job.xml.as_bytes().to_vec())
            .execute()
            .await
            .is_err()
        {
            return self
                .fail_grab(
                    db,
                    &id,
                    lease,
                    "grab_failed",
                    "Could not store the NZB. Retry the grab.",
                )
                .await;
        }
        let media = settings.media_duplicates.intake(&job.name);
        let mut bindings = vec![
            job.name.as_str().into(),
            job.category.as_str().into(),
            job.priority.into(),
            (job.bytes as f64).into(),
            job.fingerprint
                .map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
            job.sealed_password
                .map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
            job.post_processing.into(),
            (job.posted_at as f64).into(),
            media_duplicates::HOLD_PHASE.into(),
            id.as_str().into(),
            lease.1.into(),
            u8::from(settings.reject_duplicate_names).into(),
            lease.0.into(),
            key.as_str().into(),
        ];
        bindings.extend(media.bindings());
        let verdict = media_duplicates::VERDICT;
        let result = db.sql(&format!(
            "WITH incoming(id, parent, media_key, media_revision, minimum_revision, action) AS
                (VALUES (?10, NULL, ?15, ?16, ?17, ?18)),
             admission AS MATERIALIZED (SELECT incoming.*, {verdict} AS duplicate FROM incoming)
             UPDATE OR IGNORE jobs SET name = ?1, category = ?2, priority = ?3, bytes = ?4,
                fingerprint = ?5, sealed_password = coalesce(sealed_password, ?6), post_processing = ?7,
                posted_at = ?8, state = iif(?3 = -2 OR duplicate = 2, 'paused', 'queued'),
                phase = iif(duplicate = 2, ?9, 'Waiting'), grab_payload = NULL, grab_after = 0,
                file_order = NULL, grab_index_key = ?14, media_key = admission.media_key,
                media_revision = admission.media_revision, media_duplicate = duplicate
            FROM admission
            WHERE jobs.id = admission.id AND duplicate <> 3
              AND jobs.state = 'ingesting' AND hidden = 0 AND grab_attempts = ?11 AND attempt = ?13
              AND (NOT ?12 OR NOT EXISTS (
                SELECT 1 FROM jobs AS other WHERE other.id <> ?10 AND other.name = ?1 COLLATE NOCASE
                AND other.state IN ('ingesting', 'queued', 'paused', 'active', 'cancelling', 'completed')
                AND (other.state <> 'ingesting' OR other.grab_payload IS NULL)
              ))"), &bindings,
        )?.run().await?;
        if changed(result)? {
            let notice = async {
                if !settings.notifications.is_empty() {
                    if let Some(sealed) = config::sealed_current(db).await? {
                        let message = Message::new(Kind::JobAdded, &job.category, &job.name);
                        if let Some(insert) = events::prepare(
                            db,
                            settings,
                            &sealed,
                            &format!("{id}-added"),
                            &message,
                            Guard::Always,
                        )? {
                            insert.run().await?;
                        }
                    }
                }
                Ok::<(), worker::Error>(())
            }
            .await;
            if notice.is_err() {
                observability::note("remote_intake_notification_failed");
            }
            self.sort_on_arrival(db, settings).await?;
            if let Some(context) = observability::current() {
                context.finish(200);
            }
            return Ok(expired);
        }
        staging.delete(&key).await?;
        let duplicate = self
            .fail_grab(
                db,
                &id,
                lease,
                "grab_failed",
                "This download is already queued or completed",
            )
            .await?;
        if duplicate && settings.backup_duplicate_indexes {
            self.backup_duplicate(&id, job.xml).await;
        }
        Ok(expired || duplicate)
    }

    async fn fail_grab(
        &self,
        db: &Db,
        id: &str,
        lease: (u32, u32),
        class: &'static str,
        message: &str,
    ) -> Result<bool> {
        let failed = changed(db.sql(
            "UPDATE jobs SET state = 'failed', phase = 'Grab failed', failure = ?,
             finished = unixepoch(), grab_after = 0
             WHERE id = ? AND state = 'ingesting' AND hidden = 0 AND attempt = ? AND grab_attempts = ?",
            &[message.into(), id.into(), lease.0.into(), lease.1.into()],
        )?.run().await?)?;
        if failed {
            observability::note(class);
        }
        Ok(failed)
    }

    async fn backup_duplicate(&self, id: &str, xml: String) {
        if staging::backup_duplicate(&self.env, id, xml).await.is_err() {
            observability::note("duplicate_index_backup_failed");
        }
    }

    async fn retry(
        &self,
        db: &Db,
        id: &str,
        sealed_password: Option<&str>,
        resume_extensions: bool,
    ) -> Result<bool> {
        if !resume_extensions && changed(db.sql(
            "UPDATE jobs SET state = 'ingesting', phase = 'Fetching NZB', finished = NULL,
                failure = NULL, grab_attempts = 0, grab_after = 0, attempt = attempt + 1, history_pinned = 0,
                sealed_password = coalesce(?2, sealed_password), cleanup = failed_output
             WHERE id = ?1 AND state = 'failed' AND hidden = 0 AND cleanup = 0 AND grab_payload IS NOT NULL",
            &[id.into(), sealed_password.map_or(worker::wasm_bindgen::JsValue::NULL, Into::into)],
        )?.run().await?)? {
            return Ok(true);
        }
        if !staging::index_exists(&self.env, id).await? {
            return Ok(false);
        }
        changed(db.sql(
            "UPDATE OR IGNORE jobs SET state = 'queued', phase = 'Waiting', started = 0, queue_position = NULL,
                attempt = attempt + 1, started_at_ms = NULL, finished = NULL, done_bytes = 0, history_pinned = 0,
                download_rate = 0, rate_updated_ms = 0, failure = NULL, output = NULL, output_prefix = NULL,
                sealed_password = coalesce(?2, sealed_password), cleanup = failed_output
             WHERE id = ?1 AND cleanup = 0 AND running = 0 AND hidden = 0 AND
               ((state = 'failed' AND ?3 = 0)
                OR (state = 'paused' AND phase = 'Waiting for archive password' AND ?2 IS NOT NULL)
                OR (state = 'paused' AND phase = 'Waiting for extension policy' AND ?3 = 1))",
            &[id.into(), sealed_password.map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
              u8::from(resume_extensions).into()],
        )?.run().await?)
    }

    async fn wake(&self, delay: Duration) -> Result<()> {
        wake_storage(&self.state.storage(), delay).await
    }

    fn deliver_service_notifications(&self) {
        let env = self.env.clone();
        let storage = self.state.storage();
        self.state.wait_until(observability::capture(async move {
            let result = async {
                let db = Db::new(&env)?;
                if let Some(delay) = events::deliver(&env, &db).await? {
                    wake_storage(&storage, Duration::from_secs(delay)).await?;
                }
                Ok::<(), worker::Error>(())
            }
            .await;
            if result.is_err() {
                observability::note("notification_dispatch_failed");
                let _ = wake_storage(&storage, Duration::from_secs(30)).await;
            }
        }));
    }

    async fn tick(&self, db: &Db) -> Result<bool> {
        let probe = Probe::read(db).await?;
        let sealed = probe.sealed.clone();
        let mut settings = config::decode(&self.env, sealed.clone())?;
        let schedule_time = worker::Date::now().as_millis();
        let schedule =
            crate::scheduler::run(db, &self.env, schedule_time, &mut settings, sealed).await?;
        if let Some(wait) = schedule.wait {
            self.wake(Duration::from_millis(
                wait.saturating_sub(
                    worker::Date::now()
                        .as_millis()
                        .saturating_sub(schedule_time),
                )
                .max(100),
            ))
            .await?;
        }
        let mut touched = schedule.changed;
        if probe.stale_intake != 0 || touched {
            touched |= changed(
                db.prepare(
                    "UPDATE jobs SET state = 'deleted', phase = 'Intake failed', cleanup = 1 WHERE state = 'ingesting'
            AND grab_payload IS NULL AND created < unixepoch() - 600
            AND (nested_parent IS NULL OR NOT EXISTS (
                SELECT 1 FROM jobs AS parent WHERE parent.id = jobs.nested_parent
                    AND parent.finished IS NULL AND parent.cleanup = 0
                    AND parent.state IN ('active', 'paused', 'queued', 'cancelling')
            ))",
                )
                .run()
                .await?,
            )?;
        }
        #[derive(Deserialize)]
        struct Cleaning {
            id: String,
        }
        let cleanup_wait = probe.cleanup_at.map(|at| at - probe.observed_at);
        if let Some(wait) = cleanup_wait.filter(|wait| *wait > 0) {
            self.wake(Duration::from_secs(wait.unsigned_abs())).await?;
        }
        let cleaning: Vec<Cleaning> = if cleanup_wait.is_some_and(|wait| wait <= 0) || touched {
            db.prepare(
                "SELECT id FROM jobs WHERE cleanup = 1 AND cleanup_after <= unixepoch()
                 ORDER BY running DESC, cleanup_after, sequence LIMIT 8",
            )
            .all()
            .await?
            .results()?
        } else {
            Vec::new()
        };
        for job in &cleaning {
            if self.cleanup(db, &job.id).await.is_err() {
                self.defer_cleanup(db, &job.id).await?;
            }
        }
        touched |= !cleaning.is_empty();
        let removing_outputs = if probe.outputs_due != 0 || touched {
            crate::history::clean_pending(&self.env, db, &settings).await?
        } else {
            false
        };
        touched |= removing_outputs;

        let media_ready =
            !settings.media_duplicates.enabled() || media_duplicates::index_older_jobs(db).await?;
        let grabs = media_ready && (probe.grabs != 0 || touched);
        let grab_finished = grabs && self.grab(db, &settings).await?;
        touched |= grabs;
        let history_limit = settings.history_max_entries;
        if history_limit > 0
            && (history_limit != self.applied_history_limit.get()
                || !cleaning.is_empty()
                || grab_finished)
        {
            db.retain_history(history_limit).await?;
        }
        self.applied_history_limit.set(history_limit);
        let control = if schedule.changed {
            let (paused, limit, until) =
                futures_util::try_join!(db.paused(), db.speed_limit(), db.pause_until())?;
            (paused, limit, until)
        } else {
            (probe.paused != 0, probe.speed_limit, probe.pause_until)
        };
        let (manual_pause, limit, pause_until) = control;
        if let Some(until) = pause_until {
            let now = worker::Date::now().as_millis();
            self.wake(Duration::from_millis(
                (until * 1_000).saturating_sub(now).max(100),
            ))
            .await?;
        }
        let webhook_due = probe
            .webhook_at
            .is_some_and(|at| at <= worker::Date::now().as_millis() / 1_000);
        let webhook_at = if webhook_due || touched {
            integrations::deliver(&self.env, db, &settings).await?
        } else {
            probe.webhook_at
        };
        let mut pending_notifications = false;
        if let Some(at) = webhook_at {
            let now = worker::Date::now().as_millis();
            let wait = (at * 1_000).saturating_sub(now);
            if wait == 0 {
                pending_notifications = true;
            } else {
                self.wake(Duration::from_millis(wait.max(100))).await?;
            }
        }
        let (polled, inbox_pending) = if media_ready {
            let next_poll = if schedule.feed_poll_requested {
                Some(0)
            } else {
                probe.next_feed_poll
            };
            let polled =
                integrations::poll(self, &self.env, db, &settings, next_poll, probe.observed_at)
                    .await?;
            let inbox_pending = match crate::inbox::scan(self, &self.env, db, &settings).await {
                Ok(scanned) => {
                    touched |= scanned.is_some();
                    scanned.unwrap_or(false)
                }
                Err(_) => {
                    observability::note("inbox_scan_failed");
                    self.wake(Duration::from_secs(120)).await?;
                    touched = true;
                    false
                }
            };
            (polled, inbox_pending)
        } else {
            self.wake(Duration::from_secs(1)).await?;
            (false, false)
        };
        touched |= polled || inbox_pending;
        let observed = events::watches_queue(&settings);
        let observation = if observed {
            events::QueueObservation::read(db).await
        } else {
            Ok(None)
        };
        let quota_reached = settings.monthly_quota_bytes != 0
            && crate::scheduler::state(db).await?.quota_enabled != 0
            && crate::scheduler::quota_bytes(db, &settings).await? >= settings.monthly_quota_bytes;
        let now = worker::Date::now().as_millis();
        let eligible_servers = || {
            settings
                .servers
                .iter()
                .filter(|server| server.enabled && server.policy.eligible(0, now))
        };
        let servers_disabled = !settings.servers.is_empty()
            && (eligible_servers().next().is_none()
                || crate::provider_usage::all_exhausted(db, eligible_servers()).await?);
        let bandwidth = settings.bandwidth(limit, now);
        let delay = u64::from(settings.propagation_delay_seconds);
        let eligible = (now / 1_000).saturating_sub(delay);
        let observation = async {
            if let Some(snapshot) = observation? {
                if probe.sealed.as_deref() != Some(snapshot.sealed.as_str())
                    || !snapshot
                        .record(db, &settings, bandwidth.paused, quota_reached)
                        .await?
                {
                    self.wake(Duration::from_millis(100)).await?;
                }
            }
            Ok::<(), worker::Error>(())
        }
        .await;
        if observation.is_err() {
            observability::note("queue_notification_state_failed");
        }
        if probe.service_notifications != 0 || touched || observed {
            self.deliver_service_notifications();
        }
        let active = match probe.active {
            Some(active) if !touched => Some(active),
            _ if touched => db.active().await?,
            _ => None,
        };
        let active = if let Some(active) = active {
            Some(active)
        } else if bandwidth.paused || (probe.queued == 0 && !touched) {
            None
        } else {
            db.sql(
                &format!("UPDATE jobs SET state = 'active', phase = 'Starting', running = 1,
                 started_at_ms = coalesce(started_at_ms, ?), download_rate = 0, rate_updated_ms = 0,
                 snapshot = CASE started WHEN 1 THEN snapshot ELSE (SELECT sealed FROM configuration WHERE id = 1) END
                 WHERE id = (SELECT id FROM jobs WHERE state = 'queued' AND cleanup = 0
                    AND (started = 1 OR (posted_at <= ?2 AND NOT ?3))
                    AND (priority = 2 OR NOT (SELECT paused AND (pause_until IS NULL OR pause_until > unixepoch())
                        FROM queue_control WHERE id = 1))
                    AND (SELECT dispatch_tag IS NULL
                        OR substr(jobs.name, 1, length(dispatch_tag) + 1) = dispatch_tag || '-'
                        FROM queue_control WHERE id = 1)
                    AND (NOT ?4 OR (priority = 2 AND ?5) OR id = (
                        SELECT id FROM jobs WHERE state IN ('queued', 'paused') AND hidden = 0
                            ORDER BY {QUEUE_ORDER} LIMIT 1
                    )) ORDER BY {QUEUE_ORDER} LIMIT 1)
                 AND NOT EXISTS (SELECT 1 FROM jobs WHERE running = 1)
                 RETURNING *"),
                &[(now as f64).into(), (eligible as f64).into(), u8::from(quota_reached || servers_disabled).into(),
                    u8::from(settings.queue_top_only).into(), u8::from(manual_pause).into()],
            )?.first(None).await?
        };
        if let Some(job) = active {
            let ordinary_pause = manual_pause && job.priority != 2;
            let yield_slot = (ordinary_pause && !bandwidth.paused)
                .then_some((eligible, quota_reached || servers_disabled));
            let context = Observation::job("queue", &job.id, "sync Workflow");
            let result = observability::scope(
                Some(context.clone()),
                self.sync(db, job, ordinary_pause || bandwidth.paused, yield_slot),
            )
            .await;
            if let Err(failure) = result {
                context.failure(match failure {
                    WorkflowSyncFailure::Launch(failure) => failure.class(),
                    WorkflowSyncFailure::Sync => "workflow_sync_failed",
                });
                return Err(error("Workflow synchronization failed"));
            }
            Ok(true)
        } else {
            if !bandwidth.paused && delay != 0 && (probe.queued != 0 || touched) {
                let next: Option<u64> = db.sql(
                    "SELECT posted_at FROM jobs WHERE state = 'queued' AND started = 0 AND posted_at > ?1
                        AND (NOT ?2 OR priority = 2)
                     ORDER BY posted_at LIMIT 1",
                    &[(eligible as f64).into(), u8::from(manual_pause).into()],
                )?.first(Some("posted_at")).await?;
                if let Some(next) = next {
                    let wait = ((next + delay) * 1_000).saturating_sub(now).max(100);
                    self.wake(Duration::from_millis(wait)).await?;
                }
            }
            let ingesting = if touched {
                db.prepare("SELECT id FROM jobs WHERE state = 'ingesting' LIMIT 1")
                    .first::<String>(Some("id"))
                    .await?
                    .is_some()
            } else {
                probe.ingesting != 0
            };
            if bandwidth.paused
                && !manual_pause
                && db.count(false, &JobFilters::default()).await? != 0
            {
                if let Some(edge) = settings.next_bandwidth_edge(now) {
                    let delay = edge
                        .saturating_sub(worker::Date::now().as_millis())
                        .max(100);
                    self.wake(Duration::from_millis(delay)).await?;
                }
            }
            Ok(!cleaning.is_empty()
                || removing_outputs
                || ingesting
                || pending_notifications
                || polled
                || inbox_pending)
        }
    }

    async fn sync(
        &self,
        db: &Db,
        job: Job,
        paused: bool,
        yield_slot: Option<(u64, bool)>,
    ) -> std::result::Result<(), WorkflowSyncFailure> {
        let instance_id = instance_id(&job);
        // A late write of an older version can say that this attempt was started when it was not.
        let started = match job.started {
            0 => None,
            _ => Workflow::new(&self.env)?.find(&instance_id).await?,
        };
        let instance = if let Some(instance) = started {
            instance
        } else {
            if job.attempt > 0 && !self.earlier_attempts_ended(&job).await? {
                self.soon.set(true);
                return Ok(());
            }
            let instance = Workflow::start(&self.env, &instance_id, &job.id).await?;
            db.sql(
                "UPDATE jobs SET started = 1 WHERE id = ? AND running = 1",
                &[job.id.as_str().into()],
            )?
            .run()
            .await?;
            instance
        };
        let status = instance.status().await.map_err(|_| {
            if job.started == 0 {
                LaunchFailure::Status.into()
            } else {
                WorkflowSyncFailure::Sync
            }
        })?;
        let ended = status.has_ended();
        let restart = job.phase == crate::db::NEW_ATTEMPT_PHASE || status.is_foreign();
        if restart && matches!(job.state.as_str(), "active" | "paused") {
            if ended {
                self.start_over(db, &job, true).await?;
            } else {
                instance.terminate().await?;
                self.soon.set(true);
            }
            return Ok(());
        }
        // The run waits between two steps. The engine cannot pause it in a step without failing the
        // job, so the queue lets it come to such a wait by itself. An older version paused the engine.
        let held = matches!(status.status.as_str(), "running" | "queued" | "waiting")
            && hold::is_held(db, &job.id).await?;
        match status.status.as_str() {
            _ if ended => {
                let download_bytes = status
                    .output
                    .as_ref()
                    .and_then(|outcome| outcome.download_bytes);
                let hold = status.output.as_ref().and_then(|outcome| outcome.hold);
                let discard = status
                    .output
                    .as_ref()
                    .is_some_and(|outcome| outcome.discard);
                let nested_jobs = status
                    .output
                    .as_ref()
                    .map_or(0, |outcome| outcome.nested_jobs);
                let (output, outcome_failure) = status
                    .output
                    .map(|outcome| (outcome.output, outcome.failure))
                    .unwrap_or_default();
                let retained = status.status == "complete"
                    && outcome_failure
                        .as_ref()
                        .is_some_and(|failure| failure.retained);
                let failure = outcome_failure
                    .map(|failure| failure.message)
                    .or_else(|| status.error.map(|error| error.message))
                    .filter(|message| !message.is_empty())
                    .unwrap_or_else(|| {
                        match status.status.as_str() {
                            "terminated" => "Workflow terminated",
                            "complete" => "Workflow completed without publishing output",
                            _ => "Pipeline step failed",
                        }
                        .into()
                    });
                let raw = failure.strip_prefix("Error: ").unwrap_or(&failure);
                let reference = Reference::from_failure(raw)
                    .unwrap_or_else(|| Reference::job(&job.id).step("download pipeline"));
                let failure = reference.failure(&crate::failure::safe_failure(raw));
                let nested = db.sql(
                    "WITH intake AS MATERIALIZED (
                       SELECT id, ?2 > 0 AND phase = 'Nested NZB ready' AND EXISTS (
                         SELECT 1 FROM jobs AS parent WHERE parent.id = ?1 AND parent.state = 'completed'
                           AND parent.running = 1 AND parent.cleanup = 1 AND parent.output IS NULL
                       ) AS release FROM jobs WHERE nested_parent = ?1 AND state = 'ingesting'
                         AND EXISTS (SELECT 1 FROM jobs WHERE id = ?1 AND ended_attempt = ?4)
                     ) UPDATE jobs SET state = iif(intake.release, iif(priority = -2 OR media_duplicate = 2, 'paused', 'queued'), 'deleted'),
                       hidden = NOT intake.release, cleanup = NOT intake.release,
                       phase = CASE WHEN NOT intake.release THEN 'Intake failed' WHEN media_duplicate = 2 THEN ?3 ELSE 'Waiting' END
                     FROM intake WHERE jobs.id = intake.id",
                    &[job.id.as_str().into(), nested_jobs.into(), media_duplicates::HOLD_PHASE.into(), job.attempt.into()],
                )?;
                let parent = db.sql(
                    "WITH nested_ready AS MATERIALIZED (
                       SELECT ?7 > 0 AND count(*) = ?7 AND count(*) FILTER (WHERE phase = 'Nested NZB ready') = ?7 AS complete
                       FROM jobs WHERE nested_parent = ?2 AND state = 'ingesting'
                     ) UPDATE jobs SET state = CASE WHEN state = 'cancelling' THEN
                     CASE hidden WHEN 0 THEN 'failed' ELSE 'deleted' END WHEN ?6 = 1 THEN 'deleted'
                     WHEN ?1 IS NOT NULL OR (SELECT complete FROM nested_ready) THEN 'completed'
                     WHEN ?5 IS NOT NULL THEN 'paused' ELSE 'failed' END,
                     failure = CASE WHEN state = 'cancelling' THEN CASE hidden WHEN 0 THEN failure END
                     WHEN ?1 IS NOT NULL OR ?5 IS NOT NULL OR (SELECT complete FROM nested_ready) THEN NULL
                     WHEN ?6 = 1 THEN 'Aborted because output contains an unwanted file extension'
                     WHEN ?7 > 0 THEN 'Not all nested NZBs were ready to queue'
                     ELSE ?3 END,
                     phase = CASE WHEN state <> 'cancelling' AND ?5 IS NOT NULL THEN ?5 ELSE 'Cleaning staging' END,
                     cleanup = 1, ended_attempt = attempt, output = CASE WHEN state <> 'cancelling' THEN ?1 END, download_rate = 0,
                     failed_output = CASE WHEN state <> 'cancelling' THEN ?8 ELSE 0 END,
                     output_prefix = CASE WHEN state <> 'cancelling' AND ?1 IS NOT NULL THEN output_prefix END,
                     done_bytes = CASE WHEN state <> 'cancelling' AND (?1 IS NOT NULL OR (SELECT complete FROM nested_ready)) THEN bytes ELSE done_bytes END,
                     benchmark_download_bytes = CASE WHEN state <> 'cancelling' AND (?1 IS NOT NULL OR (SELECT complete FROM nested_ready))
                       THEN ?4 END
                     WHERE id = ?2 AND running = 1 AND cleanup = 0 AND attempt = ?9",
                    &[
                        output
                            .as_deref()
                            .map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
                        job.id.as_str().into(),
                        failure.into(),
                        download_bytes.map_or(worker::wasm_bindgen::JsValue::NULL, |bytes| {
                            (bytes as f64).into()
                        }),
                        hold.map_or(worker::wasm_bindgen::JsValue::NULL, |hold| hold.phase().into()),
                        u8::from(discard).into(),
                        nested_jobs.into(),
                        u8::from(retained).into(),
                        job.attempt.into(),
                    ],
                )?;
                let finalized = db.0.batch(vec![parent, nested]).await?;
                if finalized
                    .first()
                    .and_then(|result| result.meta().ok().flatten())
                    .and_then(|meta| meta.changes)
                    .is_some_and(|changes| changes > 0)
                {
                    self.soon.set(true);
                }
                if nested_jobs > 0 {
                    self.sort_on_arrival(db, &config::current(&self.env, db).await?)
                        .await?;
                }
            }
            stopped if (held || stopped == "paused") && job.state == "paused" => {
                db.sql(
                    &format!(
                        "UPDATE jobs SET running = 0
                         WHERE id = ?1 AND state = 'paused' AND (NOT ?2 OR {})",
                        hold::held()
                    ),
                    &[job.id.as_str().into(), u8::from(held).into()],
                )?
                .run()
                .await?;
            }
            stopped
                if (held || stopped == "paused")
                    && job.state == "active"
                    && yield_slot.is_some() =>
            {
                let (eligible, blocked) = yield_slot.expect("manual pause");
                db.sql(
                    &format!(
                        "UPDATE jobs SET state = 'queued', running = 0, download_rate = 0
                     WHERE id = ?1 AND state = 'active' AND running = 1 AND priority <> 2
                       AND (SELECT paused AND (pause_until IS NULL OR pause_until > unixepoch())
                            FROM queue_control WHERE id = 1)
                       AND EXISTS (SELECT 1 FROM jobs WHERE state = 'queued' AND priority = 2
                            AND (started = 1 OR (posted_at <= ?2 AND NOT ?3)))
                       AND (NOT ?4 OR {})",
                        hold::held()
                    ),
                    &[
                        job.id.as_str().into(),
                        (eligible as f64).into(),
                        u8::from(blocked).into(),
                        u8::from(held).into(),
                    ],
                )?
                .run()
                .await?;
            }
            "paused" if job.state == "cancelling" || (!paused && job.state != "paused") => {
                instance.resume().await?;
            }
            _ if held && (!paused || job.state == "cancelling") => instance.wake().await?,
            _ => {}
        }
        Ok(())
    }

    /// An older version can record an end, and take a retry, for an attempt whose run goes on. That
    /// run publishes to whatever folder the job's row names, so it must not meet the next attempt.
    async fn earlier_attempts_ended(&self, job: &Job) -> Result<bool> {
        let workflow = Workflow::new(&self.env)?;
        let mut ended = true;
        for attempt in 0..job.attempt {
            let Some(instance) = workflow.find(&attempt_id(&job.id, attempt)).await? else {
                continue;
            };
            if !instance.status().await?.has_ended() {
                instance.terminate().await?;
                ended = false;
            }
        }
        Ok(ended)
    }

    async fn start_over(&self, db: &Db, job: &Job, has_index: bool) -> Result<()> {
        crate::pipeline::forget_rar5(&self.env, db, &job.id).await?;
        db.start_over(&job.id, job.attempt, has_index).await?;
        observability::note("foreign_step_restarted");
        self.soon.set(true);
        Ok(())
    }

    /// Charges a completed download to the quota in the statement that frees its queue slot, so the
    /// next download cannot start uncounted. `finished` stays unset and keeps the job out of history.
    async fn defer_cleanup(&self, db: &Db, id: &str) -> Result<()> {
        Observation::job("queue", id, "clean up job").failure("job_cleanup_failed");
        let retry = crate::runtime::poll_interval(&self.env, CLEANUP_RETRY).as_secs();
        db.sql(
            "UPDATE jobs SET running = 0, cleanup_after = unixepoch() + ?2,
             quota_epoch = CASE WHEN state = 'completed' AND finished IS NULL AND quota_charged_at IS NULL
               THEN (SELECT quota_epoch FROM queue_control WHERE id = 1) ELSE quota_epoch END,
             quota_charged_at = CASE WHEN state = 'completed' AND finished IS NULL
               THEN coalesce(quota_charged_at, unixepoch()) ELSE quota_charged_at END
             WHERE id = ?1 AND cleanup = 1",
            &[id.into(), (retry.max(1) as f64).into()],
        )?
        .run()
        .await?;
        Ok(())
    }

    async fn cleanup(&self, db: &Db, id: &str) -> Result<()> {
        let job = db
            .job(id)
            .await?
            .ok_or_else(|| error("missing cleanup job"))?;
        let held = job.state == "paused"
            && [Hold::Password.phase(), Hold::Extensions.phase()].contains(&job.phase.as_str());
        // An older version recorded this end, and it can be the end of an attempt that was replaced.
        // Nothing else can record one now, because the job is in cleanup.
        if job.finished.is_none()
            && (job.started == 1 || job.running == 1)
            && job.ended_attempt != Some(job.attempt)
            && (held || matches!(job.state.as_str(), "completed" | "failed" | "deleted"))
        {
            let cancelled = job.state == "deleted" || job.failure.as_deref() == Some(CANCELLED);
            let run = Workflow::new(&self.env)?.find(&instance_id(&job)).await?;
            let again = if let Some(run) = run {
                let status = run.status().await?;
                if !status.has_ended() {
                    if !cancelled {
                        db.reject_end(id, job.attempt).await?;
                    }
                    run.terminate().await?;
                    self.soon.set(true);
                    return Ok(());
                }
                let published = status
                    .output
                    .as_ref()
                    .is_some_and(|outcome| outcome.output.is_some());
                match job.state.as_str() {
                    "completed" => job.output.is_some() && status.is_foreign(),
                    "failed" => published || job.phase == crate::db::NEW_ATTEMPT_PHASE,
                    _ => false,
                }
            } else {
                true
            };
            if again && !cancelled {
                let has_index = staging::index_exists(&self.env, id).await?;
                return self.start_over(db, &job, has_index).await;
            }
        }
        if job.failed_output != 0 && matches!(job.state.as_str(), "queued" | "paused" | "ingesting")
        {
            if self.clean_outputs(db, id).await? {
                db.sql(
                    "UPDATE jobs SET cleanup = 0, failed_output = 0
                        WHERE id = ? AND state IN ('queued', 'paused', 'ingesting')",
                    &[id.into()],
                )?
                .run()
                .await?;
            }
            return Ok(());
        }
        if job.state == "deleted" && job.running == 0 && job.started == 1 {
            let run = Workflow::new(&self.env)?.find(&instance_id(&job)).await?;
            if let Some(run) = run {
                let status = run.status().await?;
                if !status.has_ended() {
                    if status.status == "paused" || hold::is_held(db, id).await? {
                        run.terminate().await?;
                    }
                    return Ok(());
                }
            }
        }
        let store = R2Store(self.env.bucket("STAGING")?);
        let page = || async {
            db.sql(
                "SELECT object_key, upload_id FROM staging_uploads WHERE job_id = ?
                 ORDER BY object_key LIKE '%-rar5/manifest.json' DESC LIMIT ?",
                &[id.into(), CLEANUP_PAGE.into()],
            )?
            .all()
            .await?
            .results::<Upload>()
        };
        let mut uploads = page().await?;
        if !uploads.is_empty() {
            use futures_util::TryStreamExt;
            let rar5 = uploads
                .iter()
                .any(|entry| entry.object_key.ends_with("-rar5/manifest.json"));
            let last_page = uploads.len() < CLEANUP_PAGE as usize && !rar5;
            for entry in &uploads {
                crate::pipeline::cleanup_rar5_dictionary(&self.env, id, &entry.object_key).await?;
            }
            if rar5 {
                uploads = page().await?;
            }
            futures_util::stream::iter(uploads.iter().map(Ok::<_, worker::Error>))
                .try_for_each_concurrent(CLEANUP_CONCURRENCY, |entry| {
                    let store = &store;
                    async move {
                        if let Some(upload) = &entry.upload_id {
                            store
                                .abort(&entry.object_key, upload)
                                .await
                                .map_err(|e| error(e.to_string()))?;
                        }
                        Ok(())
                    }
                })
                .await?;
            let keys: Vec<String> = uploads.into_iter().map(|entry| entry.object_key).collect();
            let forget = serde_json::to_string(&keys).map_err(|e| error(e.to_string()))?;
            store.0.delete_multiple(keys).await?;
            db.sql(
                "DELETE FROM staging_uploads WHERE job_id = ?1
                 AND object_key IN (SELECT value FROM json_each(?2))",
                &[id.into(), forget.into()],
            )?
            .run()
            .await?;
            if !last_page {
                self.soon.set(true);
                return Ok(());
            }
        }
        let keep_index = held || job.state == "failed" && job.finished.is_none();
        let settings =
            if job.finished.is_none() && matches!(job.state.as_str(), "completed" | "failed") {
                let sealed = config::sealed_snapshot(db, id).await?;
                match config::decode(&self.env, sealed.clone()) {
                    Ok(settings) => Some((sealed, settings)),
                    Err(_) => {
                        observability::note("terminal_job_settings_failed");
                        None
                    }
                }
            } else {
                None
            };
        let backup_index = job.state == "completed"
            && settings
                .as_ref()
                .is_some_and(|(_, settings)| settings.retain_completed_nzbs);
        staging::finish(
            &self.env,
            &store.0,
            id,
            keep_index || backup_index,
            job.grab_index_key.as_deref(),
        )
        .await?;
        if !self.clean_outputs(db, id).await? {
            self.soon.set(true);
            return Ok(());
        }
        let mut statements = Vec::new();
        let finished = worker::Date::now().as_millis();
        if let Some((sealed, settings)) = settings {
            let event = if job.state == "completed" {
                WebhookEvent::Completed
            } else {
                WebhookEvent::Failed
            };
            if let Some(sealed) = &sealed {
                let mut kinds = Vec::new();
                if job.state == "completed" {
                    kinds.push(Kind::Completed);
                } else {
                    kinds.extend([Kind::Failed, Kind::Error]);
                    if job.failure_message().is_some_and(events::storage_limit) {
                        kinds.push(Kind::StorageLimit);
                    }
                }
                for kind in kinds {
                    let id = format!("{}-{}-{}", job.id, job.attempt, kind.key());
                    let message = Message::new(kind, &job.category, &job.name);
                    statements.extend(events::prepare(
                        db,
                        &settings,
                        sealed,
                        &id,
                        &message,
                        Guard::Always,
                    )?);
                }
            }
            let payload = integrations::job_payload(&job, &settings, finished).to_string();
            for hook in settings
                .webhooks
                .iter()
                .filter(|hook| hook.subscribes(event, &job.category))
            {
                statements.push(db.sql(
                    "INSERT OR IGNORE INTO webhook_deliveries (job_id, attempt, hook, sealed, payload)
                     SELECT id, attempt, ?1, snapshot, ?2 FROM jobs WHERE id = ?3 AND cleanup = 1 AND snapshot IS NOT NULL",
                    &[hook.name.as_str().into(), payload.as_str().into(), id.into()],
                )?);
            }
        }
        let finishing = !held && job.started == 1 && job.finished.is_none();
        if finishing {
            statements.push(crate::receipts::record_finish(db, id, finished)?);
        }
        statements.push(db.sql(
            "UPDATE job_file_progress SET download_checkpoint = NULL
             WHERE job_id = ?1 AND download_checkpoint IS NOT NULL
             AND EXISTS (SELECT 1 FROM jobs WHERE id = ?1 AND cleanup = 1)",
            &[id.into()],
        )?);
        statements.push(db.sql(
            "UPDATE jobs SET running = 0, cleanup = 0, snapshot = NULL, grab_index_key = NULL,
             publication_destination = CASE WHEN state = 'completed' AND output IS NOT NULL
               THEN publication_destination END,
             failed_output = iif(state = 'failed' AND hidden = 0, failed_output, 0),
             finished = CASE WHEN ?4 = 1 THEN NULL ELSE coalesce(finished, ?2) END,
             quota_epoch = CASE WHEN state = 'completed' AND finished IS NULL AND quota_charged_at IS NULL
               THEN (SELECT quota_epoch FROM queue_control WHERE id = 1) ELSE quota_epoch END,
             sealed_password = CASE WHEN ?3 = 1 THEN sealed_password ELSE NULL END,
             phase = CASE state WHEN 'completed' THEN iif(phase = 'Marked completed', phase, 'Completed') WHEN 'failed' THEN 'Failed'
               WHEN 'paused' THEN phase ELSE
                 CASE phase WHEN 'Intake failed' THEN phase ELSE 'Deleted' END END
             WHERE id = ?1 AND cleanup = 1",
            &[
                id.into(),
                ((finished / 1_000) as f64).into(),
                u8::from(keep_index).into(),
                u8::from(held).into(),
            ],
        )?);
        let results = db.0.batch(statements).await?;
        let first_finish = results
            .last()
            .and_then(|result| result.meta().ok().flatten())
            .and_then(|meta| meta.changes)
            .is_some_and(|changes| changes > 0);
        if first_finish {
            self.soon.set(true);
        }
        if first_finish && finishing {
            crate::receipts::job_outcome(&self.env, &job);
            crate::receipts::finished(&self.env, db, &job, finished).await;
        }
        if first_finish && job.state == "failed" && job.finished.is_none() {
            let cause = job.failure_message().and_then(crate::failure::cause);
            Observation::job_outcome("queue", id, "finish job", job.failure_ref())
                .failure(cause.unwrap_or("job_failed"));
        }
        Ok(())
    }
    async fn clean_outputs(&self, db: &Db, id: &str) -> Result<bool> {
        clean_outputs(&self.env, db, id, REMOVED).await
    }
}

/// Marks a removed file in `final_objects`.
pub(crate) const REMOVED: i32 = 1;
/// The same for a file that was removed again just before the job is done.
pub(crate) const REMOVED_LAST: i32 = 2;

/// Removes one page of the files that the job left behind, and marks them. Those in the current
/// folder are in `folder_objects`, so they stay. Returns true once none is left.
pub(crate) async fn clean_outputs(env: &Env, db: &Db, id: &str, mark: i32) -> Result<bool> {
    {
        use crate::pipeline::FAILED_PREFIX;
        use nzb_storage::{s3::S3Store, workers::WorkerHttp};
        let job = db
            .job(id)
            .await?
            .ok_or_else(|| error("missing cleanup job"))?;
        let numbered_output = job.state == "completed"
            && job.folder.as_deref().is_some_and(|folder| {
                job.output
                    .as_deref()
                    .and_then(|output| output.strip_suffix(folder))
                    .is_some_and(|prefix| prefix.ends_with('/'))
            });
        // Numbered output is recorded in completed_objects by the folder trigger. The old
        // paths still need cleanup, and history needs their records if a late write lands again.
        let keep =
            numbered_output || !matches!(job.state.as_str(), "completed" | "failed" | "deleted");
        if job.state == "completed" && !numbered_output {
            let preserve = db.sql(
                "INSERT OR IGNORE INTO completed_objects (job_id, object_key)
                 SELECT final_objects.job_id, object_key FROM final_objects JOIN jobs ON jobs.id = job_id
                 WHERE job_id = ?1 AND publication_destination IS NOT NULL AND output IS NOT NULL
                 AND substr(object_key, 1, length(?2)) <> ?2",
                &[id.into(), FAILED_PREFIX.into()],
            )?;
            let retire = db.sql(
                "DELETE FROM final_objects WHERE job_id = ?
                     AND substr(object_key, 1, length(?2)) <> ?2",
                &[id.into(), FAILED_PREFIX.into()],
            )?;
            db.0.batch(vec![preserve, retire]).await?;
        }
        let objects: Vec<Upload> = db
            .sql(
                "SELECT object_key, upload_id FROM final_objects
                 LEFT JOIN final_uploads USING (job_id, object_key)
                 WHERE final_objects.job_id = ?1 AND NOT (
                     ?2 AND substr(object_key, 1, length(?3)) = ?3
                     AND EXISTS (SELECT 1 FROM jobs WHERE id = ?1 AND hidden = 0 AND state = 'failed')
                 ) AND NOT (?4 AND removed = ?5) LIMIT 24",
                &[
                    id.into(),
                    job.failed_output.into(),
                    FAILED_PREFIX.into(),
                    u8::from(keep).into(),
                    mark.into(),
                ],
            )?
            .all()
            .await?
            .results()?;
        if objects.is_empty() {
            return Ok(true);
        }
        let r2 = R2Store(env.bucket("COMPLETED")?);
        let current;
        let s3 = if objects
            .iter()
            .any(|entry| !entry.object_key.starts_with(FAILED_PREFIX))
        {
            let settings = crate::config::snapshot(env, db, id).await?;
            match settings.destination {
                crate::config::Destination::R2 => None,
                crate::config::Destination::S3 { external } => {
                    current = config::current(env, db).await?;
                    Some(S3Store::new(
                        external.config().map_err(|e| error(e.to_string()))?,
                        WorkerHttp(crate::outbound::Client::new(env, &current)),
                    ))
                }
            }
        } else {
            None
        };
        let (mut external, mut local) = (Vec::new(), Vec::new());
        for entry in &objects {
            let destination = s3
                .as_ref()
                .filter(|_| !entry.object_key.starts_with(FAILED_PREFIX));
            if let Some(upload_id) = &entry.upload_id {
                match destination {
                    Some(store) => store.abort(&entry.object_key, upload_id).await,
                    None => r2.abort(&entry.object_key, upload_id).await,
                }
                .map_err(|e| error(e.to_string()))?;
            }
            match destination {
                Some(_) => external.push(entry.object_key.as_str()),
                None => local.push(entry.object_key.clone()),
            }
        }
        if let Some(store) = s3.as_ref().filter(|_| !external.is_empty()) {
            use futures_util::{stream, StreamExt};
            let mut deletes = stream::iter(&external)
                .map(|key| store.delete(key))
                .buffer_unordered(crate::history::S3_DELETE_CONCURRENCY);
            let mut result = Ok(());
            while let Some(deleted) = deletes.next().await {
                result = result.and(deleted);
            }
            result.map_err(|e| error(e.to_string()))?;
        }
        if !local.is_empty() {
            r2.0.delete_multiple(local).await?;
        }
        let keys: Vec<&str> = objects
            .iter()
            .map(|entry| entry.object_key.as_str())
            .collect();
        let keys = serde_json::to_string(&keys).map_err(|e| error(e.to_string()))?;
        let page = "job_id = ?1 AND object_key IN (SELECT value FROM json_each(?2))";
        let forget = db.sql(
            &format!(
                "DELETE FROM final_objects WHERE {page}
                 AND NOT (?3 AND substr(object_key, 1, length(?4)) <> ?4)"
            ),
            &[
                id.into(),
                keys.as_str().into(),
                u8::from(keep).into(),
                FAILED_PREFIX.into(),
            ],
        )?;
        let args = [id.into(), keys.as_str().into()];
        let aborted = db.sql(&format!("DELETE FROM final_uploads WHERE {page}"), &args)?;
        let removed = db.sql(
            &format!("UPDATE final_objects SET removed = ?3 WHERE {page}"),
            &[id.into(), keys.as_str().into(), mark.into()],
        )?;
        db.0.batch(vec![forget, aborted, removed]).await?;
        Ok(false)
    }
}

struct Probe {
    sealed: Option<String>,
    observed_at: i64,
    next_feed_poll: Option<i64>,
    paused: u8,
    pause_until: Option<u64>,
    speed_limit: Option<i64>,
    stale_intake: u8,
    grabs: u8,
    ingesting: u8,
    cleanup_at: Option<i64>,
    outputs_due: u8,
    queued: u8,
    webhook_at: Option<u64>,
    service_notifications: u8,
    active: Option<Job>,
}

impl Probe {
    async fn read(db: &Db) -> Result<Self> {
        #[derive(Deserialize)]
        struct Row {
            probe_sealed: Option<String>,
            probe_observed_at: i64,
            probe_next_feed_poll: Option<i64>,
            probe_paused: Option<u8>,
            probe_pause_until: Option<u64>,
            probe_speed_limit: Option<i64>,
            probe_stale_intake: u8,
            probe_grabs: u8,
            probe_ingesting: u8,
            probe_cleanup_at: Option<i64>,
            probe_outputs_due: u8,
            probe_queued: u8,
            probe_webhook_at: Option<u64>,
            probe_service_notifications: u8,
            id: Option<String>,
        }
        let result = db
            .prepare(format!(
                "SELECT (SELECT sealed FROM configuration WHERE id = 1) AS probe_sealed,
                unixepoch() AS probe_observed_at,
                (SELECT next_poll FROM feed_poll WHERE id = 1) AS probe_next_feed_poll,
                (SELECT paused AND (pause_until IS NULL OR pause_until > unixepoch())
                    FROM queue_control WHERE id = 1) AS probe_paused,
                (SELECT pause_until FROM queue_control
                    WHERE id = 1 AND paused = 1 AND pause_until > unixepoch()) AS probe_pause_until,
                (SELECT speed_limit FROM queue_control WHERE id = 1) AS probe_speed_limit,
                EXISTS (SELECT 1 FROM jobs WHERE state = 'ingesting' AND grab_payload IS NULL
                    AND created < unixepoch() - 600) AS probe_stale_intake,
                EXISTS (SELECT 1 FROM jobs WHERE state = 'ingesting'
                    AND grab_payload IS NOT NULL) AS probe_grabs,
                EXISTS (SELECT 1 FROM jobs WHERE state = 'ingesting') AS probe_ingesting,
                (SELECT min(cleanup_after) FROM jobs WHERE cleanup = 1) AS probe_cleanup_at,
                EXISTS (SELECT 1 FROM jobs WHERE remove_output_after <= unixepoch()) AS probe_outputs_due,
                EXISTS (SELECT 1 FROM jobs WHERE state = 'queued' AND cleanup = 0) AS probe_queued,
                ({}) AS probe_webhook_at,
                EXISTS (SELECT 1 FROM service_notifications WHERE finished = 0)
                    AS probe_service_notifications,
                active.*
             FROM (SELECT 1) LEFT JOIN (SELECT * FROM jobs WHERE running = 1 LIMIT 1) AS active",
                integrations::WEBHOOK_DEADLINE_SQL,
            ))
            .all()
            .await?;
        let row = result
            .results::<Row>()?
            .pop()
            .ok_or_else(|| error("missing queue probe"))?;
        let active = if row.id.is_some() {
            result.results::<Job>()?.pop()
        } else {
            None
        };
        Ok(Self {
            sealed: row.probe_sealed,
            observed_at: row.probe_observed_at,
            next_feed_poll: row.probe_next_feed_poll,
            paused: row.probe_paused.unwrap_or(0),
            pause_until: row.probe_pause_until,
            speed_limit: row.probe_speed_limit,
            stale_intake: row.probe_stale_intake,
            grabs: row.probe_grabs,
            ingesting: row.probe_ingesting,
            cleanup_at: row.probe_cleanup_at,
            outputs_due: row.probe_outputs_due,
            queued: row.probe_queued,
            webhook_at: row.probe_webhook_at,
            service_notifications: row.probe_service_notifications,
            active,
        })
    }
}

pub(crate) enum UploadAdmission {
    Decided(bool, Option<IndexStore>),
    StaleSettings { sealed: Option<String>, xml: String },
}

type StoreFuture = Pin<Box<dyn Future<Output = Result<()>>>>;

enum Put {
    Pending(StoreFuture),
    Done(Result<()>),
}

impl Put {
    async fn settle(self) -> Result<()> {
        match self {
            Self::Pending(put) => put.await,
            Self::Done(stored) => stored,
        }
    }
}

fn store_index(env: &Env, id: &str, bytes: Vec<u8>) -> StoreFuture {
    let env = env.clone();
    let key = index_key(id);
    Box::pin(async move {
        env.bucket("STAGING")?.put(key, bytes).execute().await?;
        Ok(())
    })
}

pub(crate) struct IndexStore {
    id: String,
    put: StoreFuture,
    xml: String,
}

impl IndexStore {
    pub(crate) async fn finish(self, env: &Env) {
        let Self { id, put, xml } = self;
        if put.await.is_ok() || store_index(env, &id, xml.into_bytes()).await.is_ok() {
            return;
        }
        observability::note("index_store_failed");
        let failed = async {
            Db::new(env)?
                .sql(
                    "UPDATE jobs SET state = 'failed', phase = 'NZB store failed',
                     failure = 'Could not store the NZB', finished = unixepoch()
                     WHERE id = ? AND running = 0 AND state IN ('queued', 'paused')",
                    &[id.as_str().into()],
                )?
                .run()
                .await
        };
        if failed.await.is_err() {
            observability::note("index_store_failure_unrecorded");
        }
    }
}

pub(crate) async fn admit(
    env: &Env,
    db: &Db,
    settings: &config::Settings,
    sealed: Option<&str>,
    prefetched: bool,
    defer: bool,
    job: NewJob,
) -> Result<UploadAdmission> {
    use futures_util::future::{select, Either};

    let id = job.id.clone();
    let media = settings.media_duplicates.intake(&job.name);
    if media.action != media_duplicates::Action::Allow
        && !media_duplicates::index_older_jobs(db).await?
    {
        return Err(error("Media duplicate indexing is in progress"));
    }
    let put = route_io(
        Binding::R2,
        store_index(env, &id, job.xml.as_bytes().to_vec()),
    );
    let commit = commit_upload(db, settings, &job, (settings, sealed), true);
    let (committed, put) = match select(Box::pin(commit), Box::pin(put)).await {
        Either::Left((committed, put)) => (committed, Put::Pending(put)),
        Either::Right((stored, commit)) => (commit.await, Put::Done(stored)),
    };
    // A batch error may follow a commit, so the index stays for the job it may serve.
    let committed = match committed {
        Ok(committed) => committed,
        Err(failure) => {
            if put.settle().await.is_err() {
                observability::note("index_store_failed");
                let _ = withdraw_upload(db, &id).await;
            }
            return Err(failure);
        }
    };
    let (reserved, added, put) = match committed {
        UploadCommit::Decided(reserved, added) => (reserved, added, put),
        UploadCommit::ConfigChanged(sealed) if prefetched => {
            if put.settle().await.is_ok() {
                route_io(Binding::R2, staging_delete(env, &id)).await?;
            }
            return Ok(UploadAdmission::StaleSettings {
                sealed,
                xml: job.xml,
            });
        }
        UploadCommit::ConfigChanged(current) => {
            put.settle()
                .await
                .map_err(|_| error("could not store the NZB"))?;
            let latest = config::decode(env, current.clone()).unwrap_or_else(|_| {
                observability::note("intake_notification_failed");
                config::Settings::default()
            });
            let UploadCommit::Decided(reserved, added) =
                commit_upload(db, settings, &job, (&latest, current.as_deref()), false).await?
            else {
                return Err(error("unexpected queue intake configuration check"));
            };
            (reserved, added, Put::Done(Ok(())))
        }
    };
    if !reserved {
        if put.settle().await.is_ok() {
            route_io(Binding::R2, staging_delete(env, &id)).await?;
        }
        if settings.backup_duplicate_indexes
            && route_io(Binding::R2, staging::backup_duplicate(env, &id, job.xml))
                .await
                .is_err()
        {
            observability::note("duplicate_index_backup_failed");
        }
        link_job(&id, added);
        return Ok(UploadAdmission::Decided(added, None));
    }
    let sorted = if added {
        sort_on_arrival(db, settings).await
    } else {
        Ok(())
    };
    let store = match put {
        Put::Pending(put) if defer && added && sorted.is_ok() => Some(IndexStore {
            id: id.clone(),
            put,
            xml: job.xml,
        }),
        put => {
            if put.settle().await.is_err() {
                observability::note("index_store_failed");
                withdraw_upload(db, &id).await?;
                return Err(error("could not store the NZB"));
            }
            None
        }
    };
    sorted?;
    link_job(&id, added);
    Ok(UploadAdmission::Decided(added, store))
}

async fn staging_delete(env: &Env, id: &str) -> Result<()> {
    env.bucket("STAGING")?.delete(index_key(id)).await
}

async fn withdraw_upload(db: &Db, id: &str) -> Result<()> {
    let statements = vec![
        db.sql(
            "UPDATE jobs SET state = 'deleted', phase = 'Intake failed', cleanup = 1
             WHERE id = ? AND running = 0 AND state IN ('ingesting', 'queued', 'paused')",
            &[id.into()],
        )?,
        db.sql(
            "DELETE FROM service_notifications WHERE id = ? AND finished = 0
             AND EXISTS (SELECT 1 FROM jobs WHERE id = ? AND state = 'deleted'
                         AND phase = 'Intake failed')",
            &[format!("{id}-added").into(), id.into()],
        )?,
    ];
    route_io(Binding::D1, db.0.batch(statements)).await?;
    Ok(())
}

enum UploadCommit {
    Decided(bool, bool),
    ConfigChanged(Option<String>),
}

async fn commit_upload(
    db: &Db,
    settings: &config::Settings,
    job: &NewJob,
    notification: (&config::Settings, Option<&str>),
    check_config: bool,
) -> Result<UploadCommit> {
    #[derive(Deserialize)]
    struct CurrentConfig {
        sealed: Option<String>,
    }

    let (notify_settings, sealed) = notification;
    let fence = if check_config {
        IntakeFence::Sealed(sealed)
    } else {
        IntakeFence::Unchecked
    };
    let mut statements = Vec::new();
    if check_config {
        statements
            .push(db.prepare("SELECT (SELECT sealed FROM configuration WHERE id = 1) AS sealed"));
    }
    statements.push(reservation(db, settings, job, None, fence)?);
    statements.extend(sealed.and_then(|sealed| {
        prepare_added_notification(db, job, notify_settings, sealed, check_config)
    }));
    statements.push(release(db, &job.id, fence)?);
    let mut results = route_io(Binding::D1, db.0.batch(statements))
        .await?
        .into_iter();
    let missing = || error("missing queue intake result");
    if check_config {
        let current = results
            .next()
            .ok_or_else(missing)?
            .results::<CurrentConfig>()?
            .pop()
            .ok_or_else(missing)?
            .sealed;
        if current.as_deref() != sealed {
            return Ok(UploadCommit::ConfigChanged(current));
        }
    }
    let reserved = changed(results.next().ok_or_else(missing)?)?;
    let added = changed(results.last().ok_or_else(missing)?)?;
    Ok(UploadCommit::Decided(reserved, added))
}

#[derive(Clone, Copy)]
enum IntakeFence<'a> {
    Unchecked,
    Sealed(Option<&'a str>),
}

impl IntakeFence<'_> {
    fn bindings(self) -> [JsValue; 2] {
        match self {
            Self::Unchecked => [0.into(), JsValue::NULL],
            Self::Sealed(sealed) => [1.into(), sealed.map_or(JsValue::NULL, Into::into)],
        }
    }
}

async fn admit_index(
    env: &Env,
    db: &Db,
    settings: &config::Settings,
    mut job: NewJob,
    parent: Option<&str>,
) -> Result<bool> {
    let id = job.id.as_str();
    let media = settings.media_duplicates.intake(&job.name);
    if media.action != media_duplicates::Action::Allow
        && !media_duplicates::index_older_jobs(db).await?
    {
        return Err(error("Media duplicate indexing is in progress"));
    }
    let inserted = reservation(db, settings, &job, parent, IntakeFence::Unchecked)?
        .run()
        .await?;
    if !changed(inserted)? {
        if parent.is_none()
            && settings.backup_duplicate_indexes
            && staging::backup_duplicate(env, id, job.xml).await.is_err()
        {
            observability::note("duplicate_index_backup_failed");
        }
        return Ok(false);
    }
    let write = env
        .bucket("STAGING")?
        .put(index_key(id), std::mem::take(&mut job.xml).into_bytes())
        .execute()
        .await;
    if write.is_err() {
        if parent.is_some() {
            return Err(error("could not stage the nested NZB"));
        }
        db.sql(
            "UPDATE jobs SET state = 'deleted', phase = 'Intake failed', cleanup = 1
             WHERE id = ? AND state = 'ingesting'",
            &[id.into()],
        )?
        .run()
        .await?;
        return Err(error("could not store the NZB"));
    }
    if let Some(parent) = parent {
        let ready = changed(db.sql(
            "UPDATE jobs SET phase = 'Nested NZB ready' WHERE id = ? AND nested_parent = ? AND state = 'ingesting'",
            &[id.into(), parent.into()],
        )?.run().await?)?;
        if !ready {
            env.bucket("STAGING")?.delete(index_key(id)).await?;
        }
        return Ok(ready);
    }
    let mut statements = Vec::new();
    statements.extend(added_notification(env, db, &job).await);
    statements.push(release(db, id, IntakeFence::Unchecked)?);
    let mut results = db.0.batch(statements).await?;
    let added = changed(
        results
            .pop()
            .ok_or_else(|| error("missing queue intake result"))?,
    )?;
    if added {
        sort_on_arrival(db, settings).await?;
    }
    Ok(added)
}

fn reservation(
    db: &Db,
    settings: &config::Settings,
    job: &NewJob,
    parent: Option<&str>,
    fence: IntakeFence<'_>,
) -> Result<worker::D1PreparedStatement> {
    let id = job.id.as_str();
    let media = settings.media_duplicates.intake(&job.name);
    let mut bindings = vec![
        id.into(),
        job.name.as_str().into(),
        job.category.as_str().into(),
        job.priority.into(),
        (job.bytes as f64).into(),
        job.fingerprint
            .as_deref()
            .map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
        job.sealed_password
            .as_deref()
            .map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
        job.post_processing.into(),
        (job.posted_at as f64).into(),
        u8::from(settings.reject_duplicate_names).into(),
        parent.map_or(worker::wasm_bindgen::JsValue::NULL, Into::into),
    ];
    bindings.extend(media.bindings());
    bindings.extend(fence.bindings());
    bindings.push(fixture_binding(job.proof_fixture));
    let verdict = media_duplicates::VERDICT;
    db.sql(
        &format!("WITH incoming(id, parent, media_key, media_revision, minimum_revision, action) AS
             (VALUES (?1, ?11, ?12, ?13, ?14, ?15)),
         admission AS MATERIALIZED (SELECT incoming.*, {verdict} AS duplicate FROM incoming
             WHERE NOT ?16 OR (SELECT sealed FROM configuration WHERE id = 1) IS ?17)
         INSERT OR IGNORE INTO jobs (id, name, category, priority, bytes, state, hidden, fingerprint,
             sealed_password, post_processing, posted_at, nested_parent, media_key, media_revision, media_duplicate, proof_fixture)
         SELECT ?1, ?2, ?3, ?4, ?5, 'ingesting', 1, ?6, ?7, ?8, ?9, ?11, media_key, media_revision, duplicate,
             CASE WHEN ?11 IS NULL THEN ?18 ELSE (SELECT proof_fixture FROM jobs WHERE id = ?11) END
         FROM admission WHERE duplicate <> 3
         AND (?11 IS NULL OR EXISTS (SELECT 1 FROM jobs WHERE id = ?11 AND running = 1
             AND phase = 'Publishing' AND state <> 'cancelling' AND nested_parent IS NULL))
         AND (NOT ?10 OR NOT EXISTS (
            SELECT 1 FROM jobs WHERE name = ?2 COLLATE NOCASE AND (?11 IS NULL OR id NOT IN (?1, ?11))
            AND state IN ('ingesting', 'queued', 'paused', 'active', 'cancelling', 'completed')
            AND (state <> 'ingesting' OR grab_payload IS NULL)
         )) AND (?11 IS NULL OR ?6 IS NULL OR NOT EXISTS (
            SELECT 1 FROM jobs WHERE fingerprint = ?6 AND id NOT IN (?1, ?11)
            AND state IN ('ingesting', 'queued', 'paused', 'active', 'cancelling', 'completed')
         ))
         ON CONFLICT(id) DO UPDATE SET state = 'ingesting', phase = 'Waiting', created = unixepoch(),
            finished = NULL, name = excluded.name, category = excluded.category,
            priority = excluded.priority, bytes = excluded.bytes, fingerprint = excluded.fingerprint,
            sealed_password = excluded.sealed_password, post_processing = excluded.post_processing,
            posted_at = excluded.posted_at, nested_parent = excluded.nested_parent,
            media_key = excluded.media_key, media_revision = excluded.media_revision, media_duplicate = excluded.media_duplicate,
            proof_fixture = excluded.proof_fixture
         WHERE ((jobs.state = 'deleted' AND jobs.cleanup = 0 AND jobs.phase = 'Intake failed')
            OR (jobs.nested_parent = ?11 AND jobs.state = 'ingesting' AND jobs.hidden = 1))
            AND (excluded.fingerprint IS NULL OR NOT EXISTS (
                SELECT 1 FROM jobs AS duplicate WHERE duplicate.fingerprint = excluded.fingerprint
                AND duplicate.id <> ?1 AND (?11 IS NULL OR duplicate.id <> ?11)
                AND duplicate.state IN ('ingesting', 'queued', 'paused', 'active', 'cancelling', 'completed')
            ))"),
        &bindings,
    )
}

fn fixture_binding(fixture: Option<crate::failure::ProofFixture>) -> JsValue {
    fixture.map_or(JsValue::NULL, |fixture| fixture.as_str().into())
}

fn release(db: &Db, id: &str, fence: IntakeFence<'_>) -> Result<worker::D1PreparedStatement> {
    let [check, sealed] = fence.bindings();
    db.sql(
        "UPDATE jobs SET state = iif(priority = -2 OR media_duplicate = 2, 'paused', 'queued'),
             phase = iif(media_duplicate = 2, ?2, 'Waiting'), hidden = 0
             WHERE id = ?1 AND state = 'ingesting'
             AND (NOT ?3 OR (SELECT sealed FROM configuration WHERE id = 1) IS ?4)",
        &[
            id.into(),
            media_duplicates::HOLD_PHASE.into(),
            check,
            sealed,
        ],
    )
}

async fn added_notification(
    env: &Env,
    db: &Db,
    job: &NewJob,
) -> Option<worker::D1PreparedStatement> {
    let notification: Result<_> = async {
        let Some(sealed) = config::sealed_current(db).await? else {
            return Ok(None);
        };
        let settings = config::decode(env, Some(sealed.clone()))?;
        Ok(prepare_added_notification(
            db, job, &settings, &sealed, false,
        ))
    }
    .await;
    notification.unwrap_or_else(|_| {
        observability::note("intake_notification_failed");
        None
    })
}

fn prepare_added_notification(
    db: &Db,
    job: &NewJob,
    settings: &config::Settings,
    sealed: &str,
    check_config: bool,
) -> Option<worker::D1PreparedStatement> {
    let id = job.id.as_str();
    let message = Message::new(Kind::JobAdded, &job.category, &job.name);
    let guard = if check_config {
        Guard::FencedIntake(id)
    } else {
        Guard::Intake(id)
    };
    events::prepare(
        db,
        settings,
        sealed,
        &format!("{id}-added"),
        &message,
        guard,
    )
    .unwrap_or_else(|_| {
        observability::note("intake_notification_failed");
        None
    })
}

async fn sort_on_arrival(db: &Db, settings: &config::Settings) -> Result<()> {
    if settings.queue_arrival_sort != QueueSort::Manual {
        route_io(
            Binding::D1,
            db.sort_queue(
                settings.queue_arrival_sort,
                settings.queue_arrival_descending,
            ),
        )
        .await?;
    }
    Ok(())
}

#[cfg(not(feature = "articles-worker"))]
async fn set_priority(db: &Db, ids: Vec<String>, priority: i32) -> Result<PriorityResult> {
    #[derive(Deserialize)]
    struct Updated {
        id: String,
    }

    #[derive(Deserialize)]
    struct Position {
        id: String,
        position: u32,
    }

    let requested = JsValue::from(serde_json::to_string(&ids)?);
    let update = db.sql(
        "UPDATE jobs SET priority = ?1, queue_position = NULL, state = CASE
         WHEN ?1 = -2 THEN 'paused'
         WHEN state = 'paused' AND priority = -2 THEN CASE running WHEN 1 THEN 'active' ELSE 'queued' END
         ELSE state END
         WHERE id IN (SELECT value FROM json_each(?2))
         AND state IN ('queued', 'paused', 'active') AND hidden = 0
         AND phase NOT IN ('Waiting for archive password', 'Waiting for extension policy', 'Possible media duplicate')
         RETURNING id",
        &[priority.into(), requested.clone()],
    )?;
    let positions = db.sql(
        &format!(
            "SELECT id, position FROM (
                SELECT id, row_number() OVER (ORDER BY running DESC, {QUEUE_ORDER}) - 1 AS position
                FROM jobs WHERE hidden = 0 AND finished IS NULL
             ) WHERE id IN (SELECT value FROM json_each(?1))"
        ),
        &[requested],
    )?;
    let results = db.0.batch(vec![update, positions]).await?;
    let [updated, positions] = <[worker::D1Result; 2]>::try_from(results)
        .map_err(|_| error("missing queue priority result"))?;

    // SQLite does not guarantee RETURNING order.
    let mut updated: std::collections::HashSet<_> = updated
        .results::<Updated>()?
        .into_iter()
        .map(|row| row.id)
        .collect();
    let ids: Vec<_> = ids.into_iter().filter(|id| updated.remove(id)).collect();
    let position = match ids.first() {
        Some(first) => positions
            .results::<Position>()?
            .into_iter()
            .find(|row| &row.id == first)
            .map(|row| row.position),
        None => None,
    };
    Ok(PriorityResult { ids, position })
}

fn changed(result: worker::D1Result) -> Result<bool> {
    Ok(result.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0)
}

fn link_job(id: &str, accepted: bool) {
    if let Some(context) = observability::current() {
        context.finish_job(id, if accepted { 200 } else { 409 });
    }
}

async fn wake_storage(storage: &worker::Storage, delay: Duration) -> Result<()> {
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

fn coordinator_name(env: &Env) -> String {
    crate::runtime::placement_hint(env).map_or_else(
        || LEGACY_NAME.into(),
        |hint| format!("{LEGACY_NAME}-{hint}"),
    )
}

const LEGACY_NAME: &str = "queue";
/// Cloudflare's default deferred code update moves an active object to a new version within
/// 300 seconds of the deploy; the margin covers clock skew between objects.
const HANDOVER_FENCE: Duration = Duration::from_secs(330);

pub async fn command(env: &Env, command: Command) -> Result<bool> {
    command_result(env, command).await
}

pub(crate) async fn priority_batch(
    env: &Env,
    ids: &[&str],
    priority: i32,
) -> Result<Option<PriorityResult>> {
    let mut response = send_command(
        env,
        &coordinator_name(env),
        crate::runtime::placement_hint(env),
        PRIORITY_BATCH_PATH,
        Command::PriorityBatch {
            ids: ids.iter().map(|id| (*id).into()).collect(),
            priority,
        },
    )
    .await?;
    match response.status_code() {
        200 => response.json().await.map(Some),
        404 => Ok(None),
        _ => Err(error("queue coordinator unavailable")),
    }
}

pub(crate) async fn job_batch(
    env: &Env,
    ids: &[&str],
    change: &JobChange,
) -> Result<Option<Vec<String>>> {
    let mut response = send_command(
        env,
        &coordinator_name(env),
        crate::runtime::placement_hint(env),
        JOB_BATCH_PATH,
        Command::JobBatch {
            ids: ids.iter().map(|id| (*id).into()).collect(),
            change: change.clone(),
        },
    )
    .await?;
    match response.status_code() {
        200 => response.json().await.map(Some),
        404 => Ok(None),
        _ => Err(error("queue coordinator unavailable")),
    }
}

pub async fn command_result<T: serde::de::DeserializeOwned>(
    env: &Env,
    command: Command,
) -> Result<T> {
    let hint = crate::runtime::placement_hint(env);
    command_to(env, &coordinator_name(env), hint, command).await
}

async fn command_to<T: serde::de::DeserializeOwned>(
    env: &Env,
    name: &str,
    hint: Option<&str>,
    command: Command,
) -> Result<T> {
    let mut response = send_command(env, name, hint, COMMAND_PATH, command).await?;
    if response.status_code() != 200 {
        return Err(error("queue coordinator unavailable"));
    }
    response.json().await
}

async fn send_command(
    env: &Env,
    name: &str,
    hint: Option<&str>,
    path: &str,
    command: Command,
) -> Result<worker::Response> {
    use worker::{wasm_bindgen::JsValue, RequestInit};
    let body = serde_json::to_string(&command).map_err(|_| error("invalid queue command"))?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post)
        .with_headers(observability::headers()?)
        .with_body(Some(JsValue::from(body)));
    let request = Request::new_with_init(&format!("https://queue.internal{path}"), &init)?;
    let namespace = env.durable_object("QUEUE")?;
    let stub = match hint {
        Some(hint) => namespace.get_by_name_with_location_hint(name, hint)?,
        None => namespace.get_by_name(name)?,
    };
    stub.fetch_with_request(request).await
}
