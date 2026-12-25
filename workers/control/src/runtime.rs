use std::{future::Future, rc::Rc, time::Duration};

use futures_util::future::LocalBoxFuture;
use nzb_core::observability::{self, Observation};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use wasm_bindgen::{prelude::*, JsCast};
use worker::{
    js_sys::{self, Function, Object, Promise, Reflect},
    wasm_bindgen_futures::{future_to_promise, JsFuture},
    Env, Result,
};

pub use crate::failure::safe_failure;
use crate::{error, hold::Gate};

pub fn poll_interval(env: &Env, base: Duration) -> Duration {
    env.var("POLL_DIVISOR")
        .ok()
        .and_then(|value| value.to_string().parse::<u32>().ok())
        .filter(|divisor| *divisor > 1)
        .map_or(base, |divisor| base / divisor)
}

const LOCATION_HINTS: [&str; 10] = [
    "wnam", "enam", "sam", "weur", "eeur", "apac", "apac-ne", "apac-se", "oc", "afr",
];

/// The object called `name`. The hint places only an object created now; an existing one
/// keeps its location and state.
pub fn object(env: &Env, namespace: &str, name: &str) -> worker::Result<worker::Stub> {
    let namespace = env.durable_object(namespace)?;
    match placement_hint(env) {
        Some(hint) => namespace.get_by_name_with_location_hint(name, hint),
        None => namespace.get_by_name(name),
    }
}

/// An internal POST that carries the trace headers.
pub fn post(body: &str) -> worker::Result<worker::RequestInit> {
    let mut init = worker::RequestInit::new();
    init.with_method(worker::Method::Post)
        .with_headers(observability::headers()?)
        .with_body(Some(body.into()));
    Ok(init)
}

pub fn placement_hint(env: &Env) -> Option<&'static str> {
    configured_placement_hint(env, true)
}

fn configured_placement_hint(env: &Env, report_invalid: bool) -> Option<&'static str> {
    let value = env.var("PLACEMENT_HINT").ok()?.to_string();
    let hint = LOCATION_HINTS.into_iter().find(|hint| *hint == value);
    if report_invalid && hint.is_none() && !value.is_empty() {
        observability::note("placement_hint_invalid");
    }
    hint
}

/// Whether the optional `BYOB_READS` var is `1`. Provider sockets and article batch bodies
/// then read through a BYOB reader, which returns every buffered byte per read where the
/// default reader returns at most 4 KiB.
pub fn byob_reads(env: &Env) -> bool {
    env.var("BYOB_READS")
        .is_ok_and(|value| value.to_string() == "1")
}

#[derive(Serialize, Deserialize)]
struct Launch {
    id: String,
    job: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LaunchFailure {
    Binding,
    Placement,
    CreateUnconfirmed,
    Lookup,
    Status,
}

impl LaunchFailure {
    pub(crate) fn class(&self) -> &'static str {
        match self {
            Self::Binding => "workflow_launch_binding_failed",
            Self::Placement => "workflow_launch_placement_failed",
            Self::CreateUnconfirmed => "workflow_launch_create_unconfirmed",
            Self::Lookup => "workflow_launch_lookup_failed",
            Self::Status => "workflow_launch_status_failed",
        }
    }
}

#[cfg_attr(
    not(any(feature = "articles-worker", feature = "archive-worker")),
    worker::durable_object
)]
pub struct PipelineLauncher {
    env: Env,
}

#[cfg(not(any(feature = "articles-worker", feature = "archive-worker")))]
impl worker::DurableObject for PipelineLauncher {
    fn new(_state: worker::State, env: Env) -> Self {
        Self { env }
    }

    async fn fetch(&self, mut request: worker::Request) -> Result<worker::Response> {
        let context = Observation::request("launcher", "/start", &request, true);
        let Ok(launch) = request.json::<Launch>().await else {
            return context.with_reference(worker::Response::error(
                "Internal service unavailable",
                500,
            )?);
        };
        let result = async {
            Workflow::new(&self.env)
                .map_err(|_| LaunchFailure::Binding)?
                .ensure_started(&launch.id, &launch.job)
                .await
        }
        .await;
        let response = match result {
            Ok(_) => worker::Response::empty()?,
            Err(failure) => worker::Response::from_json(&failure)?.with_status(500),
        };
        context.with_reference(response)
    }
}

#[wasm_bindgen]
extern "C" {
    #[derive(Clone)]
    pub type EngineStep;

    #[wasm_bindgen(method, catch, js_name = do)]
    fn run_step(
        this: &EngineStep,
        name: &str,
        options: &JsValue,
        callback: &Function,
    ) -> std::result::Result<Promise, JsValue>;

    #[wasm_bindgen(method, catch, js_name = waitForEvent)]
    fn wait_for_event(
        this: &EngineStep,
        name: &str,
        options: &JsValue,
    ) -> std::result::Result<Promise, JsValue>;

    type WorkflowBinding;

    #[wasm_bindgen(method, catch)]
    fn create(this: &WorkflowBinding, options: &JsValue) -> std::result::Result<Promise, JsValue>;

    #[wasm_bindgen(method, catch)]
    fn get(this: &WorkflowBinding, id: &str) -> std::result::Result<Promise, JsValue>;

    pub type Instance;

    #[wasm_bindgen(method, catch, js_name = status)]
    fn get_status(this: &Instance) -> std::result::Result<Promise, JsValue>;

    #[wasm_bindgen(method, catch, js_name = resume)]
    fn request_resume(this: &Instance) -> std::result::Result<Promise, JsValue>;

    #[wasm_bindgen(method, catch, js_name = terminate)]
    fn request_terminate(this: &Instance) -> std::result::Result<Promise, JsValue>;

    #[wasm_bindgen(method, catch, js_name = sendEvent)]
    fn request_event(this: &Instance, event: &JsValue) -> std::result::Result<Promise, JsValue>;
}

#[derive(Deserialize)]
pub struct Status {
    pub status: String,
    pub output: Option<crate::pipeline::Outcome>,
    pub error: Option<WorkflowError>,
}

#[derive(Deserialize)]
pub struct WorkflowError {
    pub message: String,
}

pub struct Workflow(WorkflowBinding);

impl Workflow {
    pub fn new(env: &Env) -> Result<Self> {
        let binding =
            Reflect::get(env, &"PIPELINE".into()).map_err(|_| error("missing workflow binding"))?;
        if binding.is_null() || binding.is_undefined() {
            return Err(error("missing workflow binding"));
        }
        Ok(Self(binding.unchecked_into()))
    }

    pub async fn instance(&self, id: &str) -> Result<Instance> {
        Ok(await_call(self.0.get(id)).await?.unchecked_into())
    }

    /// Starts the job's pipeline next to the deployment's data. A Workflow instance runs near
    /// the caller that creates it, so with `PLACEMENT_HINT` set the instance is created by a
    /// launcher object placed in that region rather than wherever the queue object lives.
    pub(crate) async fn start(
        env: &Env,
        id: &str,
        job_id: &str,
    ) -> std::result::Result<Instance, LaunchFailure> {
        let workflow = Self::new(env).map_err(|_| LaunchFailure::Binding)?;
        let Some(hint) = configured_placement_hint(env, false) else {
            return workflow.ensure_started(id, job_id).await;
        };
        let mut response = Self::request_launch(env, id, job_id, hint)
            .await
            .map_err(|_| LaunchFailure::Placement)?;
        match response.status_code() {
            200 => workflow
                .instance(id)
                .await
                .map_err(|_| LaunchFailure::Lookup),
            500 => Err(response.json().await.unwrap_or(LaunchFailure::Placement)),
            _ => Err(LaunchFailure::Placement),
        }
    }

    async fn request_launch(
        env: &Env,
        id: &str,
        job_id: &str,
        hint: &str,
    ) -> Result<worker::Response> {
        let body = serde_json::to_string(&Launch {
            id: id.into(),
            job: job_id.into(),
        })
        .map_err(|_| error("invalid pipeline launch"))?;
        let mut init = worker::RequestInit::new();
        init.with_method(worker::Method::Post)
            .with_headers(observability::headers()?)
            .with_body(Some(body.into()));
        env.durable_object("LAUNCHER")?
            .get_by_name_with_location_hint(&format!("pipeline-{hint}"), hint)?
            .fetch_with_request(worker::Request::new_with_init(
                "https://launcher.internal/start",
                &init,
            )?)
            .await
    }

    async fn ensure_started(
        &self,
        id: &str,
        job_id: &str,
    ) -> std::result::Result<Instance, LaunchFailure> {
        #[derive(Serialize)]
        struct Options<'a> {
            id: &'a str,
            params: &'a str,
        }
        let options = serde_wasm_bindgen::to_value(&Options { id, params: job_id })
            .map_err(|_| LaunchFailure::CreateUnconfirmed)?;
        match await_call(self.0.create(&options)).await {
            Ok(instance) => Ok(instance.unchecked_into()),
            Err(_) => {
                let instance = self.instance(id).await.map_err(|_| LaunchFailure::Lookup)?;
                let status = instance.status().await.map_err(|_| LaunchFailure::Status)?;
                if status.status == "unknown" {
                    return Err(LaunchFailure::CreateUnconfirmed);
                }
                Ok(instance)
            }
        }
    }
}

impl Instance {
    pub async fn status(&self) -> Result<Status> {
        Ok(serde_wasm_bindgen::from_value(
            await_call(self.get_status()).await?,
        )?)
    }

    pub async fn resume(&self) -> Result<()> {
        await_call(self.request_resume()).await?;
        Ok(())
    }

    pub async fn terminate(&self) -> Result<()> {
        await_call(self.request_terminate()).await?;
        Ok(())
    }

    /// Wakes a run that waits for its job.
    pub async fn wake(&self) -> Result<()> {
        let event = Object::new();
        Reflect::set(&event, &"type".into(), &RESUME.into())?;
        Reflect::set(&event, &"payload".into(), &Object::new())?;
        await_call(self.request_event(&event)).await?;
        Ok(())
    }
}

const RESUME: &str = "resume";
/// How long a run waits before it asks again by itself. The queue wakes it as long as the job is to
/// go on, so this only counts after a rollback to a version that does not know such a run.
const RESUME_WAIT: &str = "1 hour";

/// The steps of a run. The gate holds them back while the job is paused.
pub struct WorkflowStep {
    engine: EngineStep,
    gate: Option<Rc<Gate>>,
}

impl WorkflowStep {
    pub fn new(engine: EngineStep, gate: Gate) -> Self {
        Self {
            engine,
            gate: Some(Rc::new(gate)),
        }
    }

    pub fn gate(&self) -> Option<&Gate> {
        self.gate.as_deref()
    }
}

impl EngineStep {
    /// A step that a pause does not hold back.
    pub async fn step<T, F, Fut>(&self, name: &str, action: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + 'static,
        F: Fn() -> Fut + 'static,
        Fut: Future<Output = Result<T>> + 'static,
    {
        let ungated = WorkflowStep {
            engine: self.clone(),
            gate: None,
        };
        step(&ungated, name, action).await
    }

    /// Returns whether the event came.
    pub async fn wait_for_resume(&self, name: &str) -> Result<bool> {
        let options = Object::new();
        Reflect::set(&options, &"type".into(), &RESUME.into())?;
        Reflect::set(&options, &"timeout".into(), &RESUME_WAIT.into())?;
        match await_call(self.wait_for_event(name, &options)).await {
            Ok(_) => Ok(true),
            Err(err) if err.to_string().contains("timed out") => Ok(false),
            Err(err) => Err(err),
        }
    }
}

/// The result of a step that a pause held back. No other step has such a result, so a version that
/// does not know it fails the job instead of taking it for one.
fn held_back() -> Result<JsValue> {
    let result = Object::new();
    Reflect::set(&result, &"held".into(), &true.into())?;
    Ok(result.into())
}

fn is_held_back(result: &JsValue) -> bool {
    Reflect::get(result, &"held".into()).is_ok_and(|held| held == JsValue::TRUE)
}

async fn await_call(result: std::result::Result<Promise, JsValue>) -> Result<JsValue> {
    Ok(JsFuture::from(result?).await?)
}

fn duration_ms(text: &str) -> u64 {
    let (count, unit) = text.split_once(' ').unwrap_or((text, "seconds"));
    let count: u64 = count.parse().unwrap_or(0);
    let unit_ms = match unit.trim_end_matches('s') {
        "millisecond" => 1,
        "second" => 1_000,
        "minute" => 60_000,
        "hour" => 3_600_000,
        "day" => 86_400_000,
        "week" => 604_800_000,
        _ => 0,
    };
    count.saturating_mul(unit_ms)
}

pub async fn step<T, F, Fut>(workflow: &WorkflowStep, name: &str, action: F) -> Result<T>
where
    T: Serialize + DeserializeOwned + 'static,
    F: Fn() -> Fut + 'static,
    Fut: Future<Output = Result<T>> + 'static,
{
    step_with_timeout(workflow, name, "2 hours", action).await
}

pub async fn step_with_timeout<T, F, Fut>(
    workflow: &WorkflowStep,
    name: &str,
    timeout: &str,
    action: F,
) -> Result<T>
where
    T: Serialize + DeserializeOwned + 'static,
    F: Fn() -> Fut + 'static,
    Fut: Future<Output = Result<T>> + 'static,
{
    step_with_timeout_and_attempt(workflow, name, timeout, move |_| action()).await
}

pub async fn step_with_timeout_and_attempt<T, F, Fut>(
    workflow: &WorkflowStep,
    name: &str,
    timeout: &str,
    action: F,
) -> Result<T>
where
    T: Serialize + DeserializeOwned + 'static,
    F: Fn(bool) -> Fut + 'static,
    Fut: Future<Output = Result<T>> + 'static,
{
    let action = Box::new(move |first_attempt| {
        let future = action(first_attempt);
        Box::pin(async move { Ok(serde_wasm_bindgen::to_value(&future.await?)?) })
            as LocalBoxFuture<'static, Result<JsValue>>
    });
    let parent = observability::current().expect("Workflow observation");
    let context = parent.step(name);
    run_behind(workflow, name, timeout, parent, action)
        .await
        .and_then(|value| Ok(serde_wasm_bindgen::from_value(value)?))
        .map_err(|err| traced_failure(&context, &err.to_string()))
}

type StepAction = dyn Fn(bool) -> LocalBoxFuture<'static, Result<JsValue>>;

/// Runs a step. If a pause holds it back, it waits and runs again under another name.
async fn run_behind(
    workflow: &WorkflowStep,
    name: &str,
    timeout: &str,
    parent: Rc<Observation>,
    action: Box<StepAction>,
) -> Result<JsValue> {
    let Some(gate) = &workflow.gate else {
        return run_step(&workflow.engine, name, timeout, parent, action).await;
    };
    let action = Rc::new(action);
    let mut again = name.to_owned();
    let mut pauses = 0;
    loop {
        let result = {
            let _busy = gate.busy();
            let asked = ask_first(gate.clone(), action.clone());
            run_step(&workflow.engine, &again, timeout, parent.clone(), asked).await?
        };
        if !is_held_back(&result) {
            return Ok(result);
        }
        gate.wait(&workflow.engine).await?;
        pauses += 1;
        again = format!("{name} after pause {pauses}");
    }
}

/// Every attempt of a step asks whether the job may go on, and at the end whether it was refused to publish.
fn ask_first(gate: Rc<Gate>, action: Rc<Box<StepAction>>) -> Box<StepAction> {
    Box::new(move |first_attempt| {
        let (gate, action) = (gate.clone(), action.clone());
        Box::pin(async move {
            if !gate.allows().await? {
                return held_back();
            }
            let result = action(first_attempt).await;
            if crate::meter::refused() {
                return held_back();
            }
            result
        })
    })
}

async fn run_step(
    engine: &EngineStep,
    name: &str,
    timeout: &str,
    parent: Rc<Observation>,
    action: Box<StepAction>,
) -> Result<JsValue> {
    let timeout_ms = duration_ms(timeout);
    let step_name = name.to_owned();
    let callback: Closure<dyn Fn(JsValue) -> Promise> = Closure::new(move |step_context| {
        let context = parent.step(&step_name);
        context.start();
        let first_attempt = Reflect::get(&step_context, &"attempt".into())
            .ok()
            .and_then(|value| value.as_f64())
            == Some(1.0);
        let future = crate::meter::deadline_scope(
            crate::meter::now().saturating_add(timeout_ms),
            action(first_attempt),
        );
        future_to_promise(async move {
            match observability::scope(Some(context.clone()), future).await {
                Ok(value) => {
                    context.finish(200);
                    Ok(value)
                }
                Err(err) => {
                    let message = safe_failure(&err.to_string());
                    context.failure(
                        crate::failure::cause(&message).unwrap_or("workflow_attempt_failed"),
                    );
                    Err(js_sys::Error::new(&message).into())
                }
            }
        })
    });
    let options = Object::new();
    let retries = Object::new();
    Reflect::set(&retries, &"limit".into(), &3.into())?;
    Reflect::set(&retries, &"delay".into(), &"10 seconds".into())?;
    Reflect::set(&retries, &"backoff".into(), &"exponential".into())?;
    Reflect::set(&options, &"retries".into(), &retries)?;
    Reflect::set(&options, &"timeout".into(), &timeout.into())?;
    await_call(engine.run_step(name, &options, callback.as_ref().unchecked_ref())).await
}

pub fn checkpoint_failure(name: &str, err: worker::Error) -> worker::Error {
    let context = observability::current()
        .expect("Workflow observation")
        .step(name);
    traced_failure(&context, &err.to_string())
}

fn traced_failure(context: &Observation, message: &str) -> worker::Error {
    let message = safe_failure(message);
    context.failure(crate::failure::cause(&message).unwrap_or("workflow_step_failed"));
    error(context.reference().failure(&message))
}
