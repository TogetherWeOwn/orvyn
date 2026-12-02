use worker::{AnalyticsEngineDataPointBuilder, Env};

pub(crate) const METRICS: &str = "METRICS";

/// Count failed handler responses independently of Workers Logs sampling.
pub(crate) fn record_failure(env: &Env, operation: &'static str, status: u16) {
    if status < 400 {
        return;
    }
    let Ok(metrics) = env.analytics_engine(METRICS) else {
        return;
    };
    if AnalyticsEngineDataPointBuilder::new()
        .indexes([operation])
        .add_blob("worker_error")
        .add_blob(operation)
        .add_double(status)
        .write_to(&metrics)
        .is_err()
    {
        nzb_core::observability::note("worker_failure_count_write_failed");
    }
}
