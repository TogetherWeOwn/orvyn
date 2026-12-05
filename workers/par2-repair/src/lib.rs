//! Deploy as a private service bound to the coordinator, the job staging
//! bucket and the R2 completed bucket.

#[cfg(target_arch = "wasm32")]
#[path = "../../analytics.rs"]
mod analytics;

#[cfg(target_arch = "wasm32")]
use nzb_core::observability::{self, Observation};
#[cfg(target_arch = "wasm32")]
use worker::{event, Context, Env, Request, Response, Result, WorkerVersionMetadata};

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
        analytics::record_failure(
            &env,
            "par2",
            response.as_ref().map_or(500, Response::status_code),
        );
        response
    })
    .await
}
