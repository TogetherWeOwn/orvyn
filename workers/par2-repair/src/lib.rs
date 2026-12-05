//! Deploy as a private service bound to the coordinator, the job staging
//! bucket and the R2 completed bucket.

#[cfg(target_arch = "wasm32")]
#[path = "../../analytics.rs"]
mod analytics;

#[cfg(target_arch = "wasm32")]
use nzb_core::observability::{self, Observation};
#[cfg(target_arch = "wasm32")]
use worker::{
    event, AnalyticsEngineDataPointBuilder, Context, Env, Request, Response, Result,
    WorkerVersionMetadata,
};

#[cfg(target_arch = "wasm32")]
#[event(fetch)]
async fn fetch(request: Request, env: Env, _ctx: Context) -> Result<Response> {
    let route = match request.path().as_str() {
        "/stripe" => "/stripe",
        "/verify" => "/verify",
        "/part" => "/part",
        "/publish" => "/publish",
        _ => "unknown",
    };
    observability::http(Observation::request("par2", route, &request, true), async {
        let response = match env.bucket("STAGING") {
            Ok(bucket) => {
                let completed = env
                    .bucket("COMPLETED")
                    .ok()
                    .map(nzb_storage::workers::R2Store);
                let deployment_tag = env
                    .get_binding::<WorkerVersionMetadata>("WORKER_VERSION")
                    .ok()
                    .map(|version| version.tag());
                nzb_par2::workers::serve(
                    request,
                    &nzb_storage::workers::R2Store(bucket),
                    completed.as_ref(),
                    deployment_tag.as_deref(),
                )
                .await
            }
            Err(error) => Err(error),
        };
        // The correlated HTTP handler reports backend errors as 500.
        let status = response.as_ref().map_or(500, Response::status_code);
        record_request(&env, route, status);
        analytics::record_failure(&env, "par2", status);
        response
    })
    .await
}

#[cfg(target_arch = "wasm32")]
fn record_request(env: &Env, route: &'static str, status: u16) {
    let Ok(metrics) = env.analytics_engine(analytics::METRICS) else {
        return;
    };
    if AnalyticsEngineDataPointBuilder::new()
        .indexes([route])
        .add_blob("par2_request")
        .add_blob(route)
        .add_double(status)
        .write_to(&metrics)
        .is_err()
    {
        observability::note("par2_request_count_write_failed");
    }
}
