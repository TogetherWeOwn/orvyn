//! Per-task usage counters for stage receipts and route attribution.
//!
//! A Worker isolate interleaves requests and Workflow steps. `scope` installs a
//! meter only while its own future is polled, so concurrent work in the same
//! isolate never shares counters.

use std::{
    cell::{Cell, RefCell},
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

#[derive(Default)]
pub struct Meter {
    pub d1_queries: Cell<u32>,
    pub service_calls: Cell<u32>,
    pub bytes: Cell<u64>,
    pub wire_bytes: Cell<u64>,
    pub wire_ms: Cell<u64>,
    pub started_ms: Cell<Option<u64>>,
    pub attempt: Cell<u32>,
    pub first_output_ms: Cell<Option<u64>>,
    /// When the last input of the output being published landed in staging.
    pub inputs_landed_ms: Cell<Option<u64>>,
    /// Time from that landing to the first published file.
    pub first_output_lag_ms: Cell<Option<u64>>,
    pub route_io: Option<RouteIo>,
}

#[derive(Default)]
pub struct IoTiming {
    pub calls: Cell<u32>,
    pub ms: Cell<u64>,
}

#[derive(Default)]
pub struct RouteIo {
    pub action: Cell<&'static str>,
    pub d1: IoTiming,
    pub r2: IoTiming,
}

pub enum Binding {
    D1,
    R2,
}

pub fn route_action(action: &'static str) {
    with(|meter| {
        if let Some(io) = &meter.route_io {
            io.action.set(action);
        }
    });
}

pub async fn route_io<T>(binding: Binding, operation: impl Future<Output = T>) -> T {
    let start = now();
    let result = operation.await;
    with(|meter| {
        if let Some(io) = &meter.route_io {
            let timing = match binding {
                Binding::D1 => &io.d1,
                Binding::R2 => &io.r2,
            };
            bump(&timing.calls, 1);
            bump(&timing.ms, now().saturating_sub(start));
        }
    });
    result
}

thread_local! {
    static CURRENT: RefCell<Option<Rc<Meter>>> = const { RefCell::new(None) };
    static DEADLINE: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Exposes a Workflow step's deadline (epoch ms) to the code it runs, per poll like `scope`.
pub struct Deadline<F> {
    at: u64,
    inner: Pin<Box<F>>,
}

impl<F: Future> Future for Deadline<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        let outer = DEADLINE.replace(Some(this.at));
        let result = this.inner.as_mut().poll(cx);
        DEADLINE.set(outer);
        result
    }
}

pub fn deadline_scope<F: Future>(at: u64, inner: F) -> Deadline<F> {
    Deadline {
        at,
        inner: Box::pin(inner),
    }
}

pub fn deadline() -> Option<u64> {
    DEADLINE.get()
}

pub struct Scoped<F> {
    meter: Rc<Meter>,
    inner: Pin<Box<F>>,
}

impl<F: Future> Future for Scoped<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        let outer = CURRENT.replace(Some(this.meter.clone()));
        let result = this.inner.as_mut().poll(cx);
        CURRENT.set(outer);
        result
    }
}

pub fn scope<F: Future>(meter: Rc<Meter>, inner: F) -> Scoped<F> {
    Scoped {
        meter,
        inner: Box::pin(inner),
    }
}

fn with(update: impl FnOnce(&Meter)) {
    CURRENT.with_borrow(|meter| {
        if let Some(meter) = meter {
            update(meter);
        }
    });
}

fn bump<T: Copy + std::ops::Add<Output = T>>(cell: &Cell<T>, by: T) {
    cell.set(cell.get() + by);
}

/// D1 queries counted so far by the current task's meter.
pub fn d1_queries() -> u32 {
    CURRENT.with_borrow(|meter| meter.as_ref().map_or(0, |meter| meter.d1_queries.get()))
}

pub fn d1_query() {
    with(|meter| bump(&meter.d1_queries, 1));
}

pub fn service_call() {
    with(|meter| bump(&meter.service_calls, 1));
}

pub fn processed(bytes: u64) {
    with(|meter| bump(&meter.bytes, bytes));
}

pub fn wire(bytes: u64, ms: u64) {
    with(|meter| {
        bump(&meter.wire_bytes, bytes);
        bump(&meter.wire_ms, ms);
    });
}

pub fn started(attempt: u32) {
    with(|meter| {
        meter.started_ms.set(Some(now()));
        meter.attempt.set(attempt);
    });
}

pub fn output(bytes: u64) {
    with(|meter| {
        bump(&meter.bytes, bytes);
        if meter.first_output_ms.get().is_none() {
            let at = now();
            meter.first_output_ms.set(Some(at));
            meter.first_output_lag_ms.set(
                meter
                    .inputs_landed_ms
                    .get()
                    .and_then(|landed| at.checked_sub(landed)),
            );
        }
    });
}

/// Records when the last input of the files about to be published landed.
pub fn inputs_landed(at: Option<u64>) {
    with(|meter| meter.inputs_landed_ms.set(at));
}

pub fn now() -> u64 {
    worker::Date::now().as_millis()
}
