//! JavaScript ABI for the platform Workflow binding and durable step callback.
use std::{future::Future, time::Duration};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use wasm_bindgen::{prelude::*, JsCast};
use worker::{
    js_sys::{self, Function, Object, Promise, Reflect},
    wasm_bindgen_futures::{future_to_promise, JsFuture},
    Env, Result,
};

use crate::error;

/// Divides background poll intervals by the optional `POLL_DIVISOR` var.
/// Deployments leave it unset; the workerd smoke sets it to shorten its waits.
pub fn poll_interval(env: &Env, base: Duration) -> Duration {
    env.var("POLL_DIVISOR")
        .ok()
        .and_then(|value| value.to_string().parse::<u32>().ok())
        .filter(|divisor| *divisor > 1)
        .map_or(base, |divisor| base / divisor)
}

#[wasm_bindgen]
extern "C" {
    #[derive(Clone)]
    pub type WorkflowStep;

    #[wasm_bindgen(method, catch, js_name = do)]
    fn run_step(
        this: &WorkflowStep,
        name: &str,
        options: &JsValue,
        callback: &Function,
    ) -> std::result::Result<Promise, JsValue>;

    type WorkflowBinding;

    #[wasm_bindgen(method, catch)]
    fn create(this: &WorkflowBinding, options: &JsValue) -> std::result::Result<Promise, JsValue>;

    #[wasm_bindgen(method, catch)]
    fn get(this: &WorkflowBinding, id: &str) -> std::result::Result<Promise, JsValue>;

    pub type Instance;

    #[wasm_bindgen(method, catch, js_name = status)]
    fn get_status(this: &Instance) -> std::result::Result<Promise, JsValue>;

    #[wasm_bindgen(method, catch, js_name = pause)]
    fn request_pause(this: &Instance) -> std::result::Result<Promise, JsValue>;

    #[wasm_bindgen(method, catch, js_name = resume)]
    fn request_resume(this: &Instance) -> std::result::Result<Promise, JsValue>;

    #[wasm_bindgen(method, catch, js_name = terminate)]
    fn request_terminate(this: &Instance) -> std::result::Result<Promise, JsValue>;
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

    pub async fn ensure_started(&self, id: &str, job_id: &str) -> Result<Instance> {
        #[derive(Serialize)]
        struct Options<'a> {
            id: &'a str,
            params: &'a str,
        }
        let options = serde_wasm_bindgen::to_value(&Options { id, params: job_id })?;
        match await_call(self.0.create(&options)).await {
            Ok(instance) => Ok(instance.unchecked_into()),
            Err(_) => {
                let instance = self.instance(id).await?;
                let status = instance.status().await?;
                if status.status == "unknown" {
                    return Err(error("workflow creation unavailable"));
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

    pub async fn pause(&self) -> Result<()> {
        await_call(self.request_pause()).await?;
        Ok(())
    }

    pub async fn resume(&self) -> Result<()> {
        await_call(self.request_resume()).await?;
        Ok(())
    }

    pub async fn terminate(&self) -> Result<()> {
        await_call(self.request_terminate()).await?;
        Ok(())
    }
}

async fn await_call(result: std::result::Result<Promise, JsValue>) -> Result<JsValue> {
    Ok(JsFuture::from(result?).await?)
}

/// Parses Workflow durations such as "2 hours" or "7 days" into milliseconds.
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
    let timeout_ms = duration_ms(timeout);
    let callback: Closure<dyn Fn() -> Promise> = Closure::new(move || {
        let future =
            crate::meter::deadline_scope(crate::meter::now().saturating_add(timeout_ms), action());
        future_to_promise(async move {
            match future.await {
                Ok(result) => serde_wasm_bindgen::to_value(&result).map_err(|_| {
                    js_sys::Error::new("Could not serialize workflow checkpoint").into()
                }),
                Err(err) => Err(js_sys::Error::new(&err.to_string()).into()),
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
    let value =
        await_call(workflow.run_step(name, &options, callback.as_ref().unchecked_ref())).await?;
    Ok(serde_wasm_bindgen::from_value(value)?)
}
