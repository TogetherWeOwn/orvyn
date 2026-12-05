use std::{
    cell::Cell,
    future::{poll_fn, Future},
    pin::pin,
    rc::Rc,
};

use worker::{Date, Env, Headers, Request, Response, Result, WorkerVersionMetadata};

use super::{
    error_class, ArticleBatchOutcome, Event, FeedPreviewDegradation, Par2BlockVerdict,
    Par2RecoveryDispatch, Reference, HEADER,
};

const JOB_HEADER: &str = "x-job-reference";

pub type Context = Rc<Observation>;

pub struct Observation {
    reference: Reference,
    job_ref: Option<Reference>,
    service: &'static str,
    route: Option<String>,
    step: Option<String>,
    started: u64,
    rss_claim_attempted: Cell<Option<bool>>,
    application_error_class: Cell<Option<&'static str>>,
}

thread_local! {
    static CURRENT: std::cell::RefCell<Option<Context>> = const { std::cell::RefCell::new(None) };
}

impl Observation {
    pub fn request(
        service: &'static str,
        route: impl Into<String>,
        request: &Request,
        internal: bool,
    ) -> Context {
        let inherited = |name| {
            request
                .headers()
                .get(name)
                .ok()
                .flatten()
                .as_deref()
                .and_then(Reference::internal)
        };
        let upstream = internal.then(|| inherited(HEADER)).flatten();
        let job_ref = upstream
            .as_ref()
            .and_then(|_| inherited(JOB_HEADER))
            .filter(|reference| reference.as_str().starts_with("j-"));
        let reference = upstream
            .or_else(|| {
                request
                    .headers()
                    .get("cf-ray")
                    .ok()
                    .flatten()
                    .as_deref()
                    .and_then(Reference::ray)
            })
            .unwrap_or_else(random);
        Rc::new(Self {
            reference,
            job_ref,
            service,
            route: Some(route.into()),
            step: None,
            started: now(),
            rss_claim_attempted: Cell::new(None),
            application_error_class: Cell::new(None),
        })
    }

    pub fn background(service: &'static str, step: &str) -> Context {
        Self::background_with(service, step, random(), None)
    }

    pub fn job(service: &'static str, id: &str, step: &str) -> Context {
        let job = Reference::job(id);
        Self::background_with(service, step, job.step(step), Some(job))
    }

    pub fn job_outcome(
        service: &'static str,
        id: &str,
        step: &str,
        reference: Option<Reference>,
    ) -> Context {
        let job = Reference::job(id);
        let reference = reference.unwrap_or_else(|| job.step("download pipeline"));
        Self::background_with(service, step, reference, Some(job))
    }

    pub fn step(&self, name: &str) -> Context {
        let job = self.job_ref.as_ref().unwrap_or(&self.reference);
        Self::background_with(self.service, name, job.step(name), self.job_ref.clone())
    }

    pub fn operation(&self, service: &'static str, step: &str) -> Context {
        Self::background_with(service, step, self.reference.clone(), self.job_ref.clone())
    }

    fn background_with(
        service: &'static str,
        step: &str,
        reference: Reference,
        job_ref: Option<Reference>,
    ) -> Context {
        Rc::new(Self {
            reference,
            job_ref,
            service,
            route: None,
            step: Some(step.into()),
            started: now(),
            rss_claim_attempted: Cell::new(None),
            application_error_class: Cell::new(None),
        })
    }

    pub fn reference(&self) -> &Reference {
        &self.reference
    }

    pub fn started_ms(&self) -> u64 {
        self.started
    }

    pub fn set_rss_claim_attempted(&self, attempted: bool) {
        self.rss_claim_attempted.set(Some(attempted));
    }

    /// Classify a failure reported inside a successful HTTP response.
    pub fn set_application_error_class(&self, class: &'static str) {
        self.application_error_class.set(Some(class));
    }

    pub fn finish(&self, status: u16) {
        let class = error_class(status).or(self.application_error_class.get());
        self.emit(status, class, self.job_ref.as_ref(), None);
    }

    pub fn finish_operation(&self, status: u16, result: &'static str) {
        let class = error_class(status).or(self.application_error_class.get());
        let mut event = self.event(status, class, self.job_ref.as_ref(), None);
        event.result = Some(result);
        log(&event);
    }

    /// Record the execution reference before work that the runtime can interrupt.
    pub fn start(&self) {
        self.emit(0, None, self.job_ref.as_ref(), None);
    }

    pub fn finish_with_failed_tasks(&self, failed_tasks: &[&'static str]) {
        let status = if failed_tasks.is_empty() { 200 } else { 500 };
        let mut event = self.event(status, error_class(status), self.job_ref.as_ref(), None);
        event.failed_tasks = Some(failed_tasks);
        log(&event);
    }

    pub fn with_reference(&self, response: Response) -> Result<Response> {
        // Responses forwarded from another Worker can have immutable headers.
        let headers = response.headers().clone();
        headers.set(HEADER, self.reference.as_str())?;
        Ok(response.with_headers(headers))
    }

    pub fn finish_job(&self, id: &str, status: u16) {
        self.emit(status, error_class(status), Some(&Reference::job(id)), None);
    }

    pub fn failure(&self, class: &'static str) {
        self.failure_status(500, class);
    }

    pub fn failure_status(&self, status: u16, class: &'static str) {
        self.emit(status, Some(class), self.job_ref.as_ref(), None);
    }

    fn emit(
        &self,
        status: u16,
        error_class: Option<&'static str>,
        job_ref: Option<&Reference>,
        connections: Option<(usize, usize, u16)>,
    ) {
        log(&self.event(status, error_class, job_ref, connections));
    }

    fn event<'a>(
        &'a self,
        status: u16,
        error_class: Option<&'static str>,
        job_ref: Option<&'a Reference>,
        connections: Option<(usize, usize, u16)>,
    ) -> Event<'a> {
        Event {
            reference: &self.reference,
            job_ref,
            service: self.service,
            route: self.route.as_deref(),
            step: self.step.as_deref(),
            version: env!("CARGO_PKG_VERSION"),
            commit: option_env!("GITHUB_SHA").filter(|sha| super::hex(sha, 40)),
            duration_ms: now().saturating_sub(self.started),
            result: None,
            error_class,
            failed_tasks: None,
            status,
            rss_claim_attempted: self.rss_claim_attempted.get(),
            connection_peak: connections.map(|(_, peak, _)| peak),
            server_slot: connections.map(|(slot, _, _)| slot),
            connection_limit: connections.map(|(_, _, limit)| limit),
            par2_block_verdict: None,
            article_batch: None,
            par2_recovery_dispatch: None,
            feed_preview_degradation: None,
        }
    }
}

fn log(event: &Event<'_>) {
    let serializer = serde_wasm_bindgen::Serializer::new().serialize_missing_as_null(true);
    if let Ok(value) = serde::Serialize::serialize(event, &serializer) {
        if event.error_class.is_some() {
            web_sys::console::error_1(&value);
        } else {
            web_sys::console::log_1(&value);
        }
    }
}

fn now() -> u64 {
    Date::now().as_millis()
}

fn random() -> Reference {
    let mut bytes = [0; 10];
    getrandom::fill(&mut bytes).expect("Worker cryptographic randomness");
    Reference::encode("r-", &bytes)
}

pub fn current() -> Option<Context> {
    CURRENT.with_borrow(Clone::clone)
}

/// Restore the enclosing context after each poll, including when unrelated
/// invocations and concurrently executing Workflow steps share an isolate.
pub async fn scope<T>(context: Option<Context>, future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    poll_fn(|cx| {
        let previous = CURRENT.replace(context.clone());
        let result = future.as_mut().poll(cx);
        CURRENT.replace(previous);
        result
    })
    .await
}

pub fn capture<T>(future: impl Future<Output = T>) -> impl Future<Output = T> {
    scope(current(), future)
}

pub fn headers() -> Result<Headers> {
    let headers = Headers::new();
    if let Some(context) = current() {
        headers.set(HEADER, context.reference.as_str())?;
        if let Some(job) = &context.job_ref {
            headers.set(JOB_HEADER, job.as_str())?;
        }
    }
    Ok(headers)
}

pub fn note(class: &'static str) {
    if let Some(context) = current() {
        context.failure(class);
    }
}

pub fn deployed_failure(env: &Env, status: u16, class: &'static str) {
    if let Some(context) = current() {
        let version = env.get_binding::<WorkerVersionMetadata>("WORKER_VERSION");
        let tag = version.ok().map(|version| version.tag());
        let mut event = context.event(status, Some(class), context.job_ref.as_ref(), None);
        // A release can deploy a tested bundle from an equivalent Git tree.
        event.commit = tag
            .as_deref()
            .filter(|sha| super::hex(sha, 40))
            .or(event.commit);
        log(&event);
    }
}

pub fn connection_peak(server_slot: usize, peak: usize, limit: u16) {
    if let Some(context) = current() {
        context.emit(
            200,
            None,
            context.job_ref.as_ref(),
            Some((server_slot, peak, limit)),
        );
    }
}

pub fn par2_block_verdict(verdict: Par2BlockVerdict, deployment_tag: Option<&str>) {
    if let Some(context) = current() {
        let mut event = deployment_event(&context, deployment_tag);
        event.par2_block_verdict = Some(verdict);
        log(&event);
    }
}

pub fn article_batch_outcome(env: &Env, outcome: ArticleBatchOutcome) {
    if outcome.missing == 0 && outcome.provider_errors == 0 && outcome.rejected_yenc == 0 {
        return;
    }
    if let Some(context) = current() {
        let deployment_tag = env
            .get_binding::<WorkerVersionMetadata>("WORKER_VERSION")
            .ok()
            .map(|version| version.tag());
        let mut event = context.event(
            200,
            Some("article_batch_outcome"),
            context.job_ref.as_ref(),
            None,
        );
        event.commit = deployment_tag
            .as_deref()
            .filter(|sha| super::hex(sha, 40))
            .or(event.commit);
        event.article_batch = Some(outcome);
        log(&event);
    }
}

pub fn par2_recovery_dispatch(dispatch: Par2RecoveryDispatch, deployment_tag: Option<&str>) {
    if let Some(context) = current() {
        let mut event = deployment_event(&context, deployment_tag);
        event.par2_recovery_dispatch = Some(dispatch);
        log(&event);
    }
}

pub fn feed_preview_degradation(
    degradation: FeedPreviewDegradation,
    status: u16,
    deployment_tag: Option<&str>,
) {
    if let Some(context) = current() {
        let mut event = context.event(status, Some("feed_sources_unavailable"), None, None);
        event.commit = serving_commit(deployment_tag, event.commit);
        event.feed_preview_degradation = Some(degradation);
        log(&event);
    }
}

fn deployment_event<'a>(context: &'a Observation, tag: Option<&'a str>) -> Event<'a> {
    let mut event = context.event(200, None, context.job_ref.as_ref(), None);
    event.commit = serving_commit(tag, event.commit);
    event
}

fn serving_commit<'a>(
    deployment_tag: Option<&'a str>,
    build_sha: Option<&'a str>,
) -> Option<&'a str> {
    // A release can deploy a tested bundle from an equivalent Git tree.
    deployment_tag
        .filter(|sha| super::hex(sha, 40))
        .or(build_sha)
}

/// Complete a private HTTP invocation without letting raw Worker errors reach
/// the runtime's exception logs.
pub async fn http(
    context: Context,
    future: impl Future<Output = Result<Response>>,
) -> Result<Response> {
    let response = match scope(Some(context.clone()), future).await {
        Ok(response) => response,
        // Not 503: internal callers read 503 as a provider cooldown.
        Err(_) => Response::error("Internal service unavailable", 500)?,
    };
    context.finish(response.status_code());
    context.with_reference(response)
}

pub async fn background<T>(context: Context, future: impl Future<Output = Result<T>>) -> Result<T> {
    match scope(Some(context.clone()), future).await {
        Ok(value) => {
            context.finish(200);
            Ok(value)
        }
        Err(_) => {
            context.failure("background_failed");
            Err(worker::Error::RustError(
                "Background operation failed".into(),
            ))
        }
    }
}
