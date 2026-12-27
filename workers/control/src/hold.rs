//! How a run waits while the user pauses its job or the queue, or a bandwidth schedule pauses downloads.
//!
//! The Workflow engine cannot do it. If a step runs, the engine lets it do its work and then fails
//! it, and with it the job. So the queue leaves the run alone, and every attempt of a step asks D1
//! first whether the job may go on. If not, the run waits for an event between two steps. A row then
//! says that nothing works on the job, and only with that row does the queue free its slot.
//!
//! The event only wakes the run. What counts is the answer when the step asks again, so an event
//! that is lost, late or sent twice changes nothing.

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use futures_channel::oneshot;
use futures_util::{
    future::{LocalBoxFuture, Shared},
    lock::Mutex,
    FutureExt,
};
use serde::Deserialize;
use worker::{Env, Result};

use crate::{config, coordinator::Command, db::Db, error, runtime::EngineStep};

const ROW: &str = "'_staging/' || jobs.id || '-held'";
/// Neither the job nor the queue is paused.
pub(crate) const WANTED: &str = "jobs.state = 'active' AND (jobs.priority = 2 OR NOT (
    SELECT paused AND (pause_until IS NULL OR pause_until > unixepoch())
    FROM queue_control WHERE id = 1))";

/// The job has the slot and is not paused. A cancelled job goes on to its end. `?2` says whether the
/// bandwidth schedule pauses downloads.
fn goes_on() -> String {
    format!(
        "(jobs.running = 1 AND jobs.cleanup = 0
          AND (jobs.state = 'cancelling' OR (NOT ?2 AND {WANTED})))"
    )
}

/// The run waits between two steps, so nothing works on the job.
pub(crate) fn held() -> String {
    format!("EXISTS (SELECT 1 FROM staging_uploads WHERE job_id = jobs.id AND object_key = {ROW})")
}

pub(crate) async fn is_held(db: &Db, id: &str) -> Result<bool> {
    let held: Option<u8> = db
        .sql(
            &format!("SELECT {} AS held FROM jobs WHERE id = ?1", held()),
            &[id.into()],
        )?
        .first(Some("held"))
        .await?;
    Ok(held == Some(1))
}

/// The schedule is sealed, so check it after the SQL claim and before writing output.
pub(crate) async fn may_publish(env: &Env, db: &Db, claimed: bool) -> Result<bool> {
    if claimed && !config::live_bandwidth(env, db).await?.paused {
        return Ok(true);
    }
    crate::meter::refuse();
    Ok(false)
}

pub(crate) struct Standing {
    pub goes_on: bool,
    held: bool,
    scheduled_pause: bool,
}

pub(crate) async fn standing(env: &Env, db: &Db, id: &str) -> Result<Standing> {
    #[derive(Deserialize)]
    struct Row {
        cancelled: u8,
        wanted: u8,
        held: u8,
        sealed: Option<String>,
        speed_limit: Option<i64>,
    }
    let row: Row = db
        .sql(
            &format!(
                "SELECT running = 1 AND cleanup = 0 AND state = 'cancelling' AS cancelled,
                        running = 1 AND cleanup = 0 AND {WANTED} AS wanted,
                        {} AS held,
                        (SELECT sealed FROM configuration WHERE id = 1) AS sealed,
                        (SELECT speed_limit FROM queue_control WHERE id = 1) AS speed_limit
                 FROM jobs WHERE id = ?1",
                held()
            ),
            &[id.into()],
        )?
        .first(None)
        .await?
        .ok_or_else(|| error("job unavailable"))?;
    let settings = config::decode_cached(env, "live", row.sealed)?;
    let scheduled_pause = settings
        .bandwidth(row.speed_limit, worker::Date::now().as_millis())
        .paused;
    Ok(Standing {
        goes_on: row.cancelled == 1 || (row.wanted == 1 && !scheduled_pause),
        held: row.held == 1,
        scheduled_pause,
    })
}

/// What the steps of one run ask before they start.
pub(crate) struct Gate {
    env: Env,
    job: String,
    /// Steps that run or wait for their next attempt.
    busy: Cell<usize>,
    idle: RefCell<Option<oneshot::Sender<()>>>,
    /// Keeps the row and the questions of the steps apart, so that the row cannot miss a step.
    turn: Mutex<()>,
    waits: Cell<u32>,
    /// All steps that were refused wait together, because an event wakes only one wait.
    waiting: RefCell<Option<Waiting>>,
    let_go: RefCell<Option<Box<dyn Fn()>>>,
}

type Waiting = Shared<LocalBoxFuture<'static, std::result::Result<(), String>>>;

pub(crate) struct Busy<'a>(&'a Gate);

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.0.busy.set(self.0.busy.get() - 1);
        if self.0.busy.get() == 0 {
            if let Some(waiter) = self.0.idle.take() {
                let _ = waiter.send(());
            }
        }
    }
}

impl Gate {
    pub fn new(env: &Env, job: &str) -> Self {
        Self {
            env: env.clone(),
            job: job.into(),
            busy: Cell::default(),
            idle: RefCell::default(),
            turn: Mutex::default(),
            waits: Cell::default(),
            waiting: RefCell::default(),
            let_go: RefCell::default(),
        }
    }

    /// Sets what ends the steps that wait for another step of the run.
    pub fn before_wait(&self, let_go: impl Fn() + 'static) {
        self.let_go.replace(Some(Box::new(let_go)));
    }

    pub fn busy(&self) -> Busy<'_> {
        self.busy.set(self.busy.get() + 1);
        Busy(self)
    }

    /// Asks whether a step may run. A row of an earlier wait goes in the statement that allows it.
    pub async fn allows(&self) -> Result<bool> {
        let _turn = self.turn.lock().await;
        let db = Db::new(&self.env)?;
        let now = standing(&self.env, &db, &self.job).await?;
        if !now.goes_on || !now.held {
            return Ok(now.goes_on);
        }
        let cleared = db
            .sql(
                &format!(
                    "DELETE FROM staging_uploads WHERE (job_id, object_key) IN (
                        SELECT jobs.id, {ROW} FROM jobs WHERE jobs.id = ?1 AND {})",
                    goes_on()
                ),
                &[self.job.as_str().into(), 0.into()],
            )?
            .run()
            .await?;
        Ok(cleared.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0)
    }

    /// Records that the run waits. Returns whether it has to, or `None` if it cannot tell yet.
    async fn mark(&self) -> Result<Option<bool>> {
        let _turn = self.turn.lock().await;
        if self.busy.get() != 0 {
            return Ok(None);
        }
        let db = Db::new(&self.env)?;
        let now = standing(&self.env, &db, &self.job).await?;
        if now.goes_on || now.held {
            return Ok(Some(!now.goes_on));
        }
        let marked = db
            .sql(
                &format!(
                    "INSERT INTO staging_uploads (job_id, object_key, upload_id)
                     SELECT jobs.id, {ROW}, NULL FROM jobs WHERE jobs.id = ?1 AND NOT {}
                     ON CONFLICT DO NOTHING",
                    goes_on()
                ),
                &[
                    self.job.as_str().into(),
                    u8::from(now.scheduled_pause).into(),
                ],
            )?
            .run()
            .await?;
        Ok((marked.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0).then_some(true))
    }

    /// Waits until the job may go on again, as far as this run can tell.
    pub async fn wait(self: &Rc<Self>, engine: &EngineStep) -> Result<()> {
        let waiting = self
            .waiting
            .borrow_mut()
            .get_or_insert_with(|| {
                let (gate, engine) = (self.clone(), engine.clone());
                async move {
                    let result = gate.wait_alone(&engine).await;
                    gate.waiting.take();
                    result.map_err(|err| err.to_string())
                }
                .boxed_local()
                .shared()
            })
            .clone();
        waiting.await.map_err(error)
    }

    async fn wait_alone(self: &Rc<Self>, engine: &EngineStep) -> Result<()> {
        if let Some(let_go) = &*self.let_go.borrow() {
            let_go();
        }
        loop {
            while self.busy.get() != 0 {
                let (sender, receiver) = oneshot::channel();
                self.idle.replace(Some(sender));
                receiver
                    .await
                    .map_err(|_| error("the steps of the run ended without a sign"))?;
            }
            let number = self.waits.get() + 1;
            self.waits.set(number);
            let gate = self.clone();
            let marked = engine
                .step(&format!("hold the job {number}"), move || {
                    let gate = gate.clone();
                    async move {
                        let marked = gate.mark().await?;
                        if marked == Some(true) {
                            crate::pipeline::announce(&gate.env, Command::Wake).await;
                        }
                        Ok(marked)
                    }
                })
                .await?;
            match marked {
                Some(false) => return Ok(()),
                Some(true)
                    if engine
                        .wait_for_resume(&format!("wait for the job {number}"))
                        .await? =>
                {
                    return Ok(())
                }
                Some(true) | None => {}
            }
        }
    }
}
