//! Deploy as a private service bound to the coordinator and job staging bucket.

#[cfg(target_arch = "wasm32")]
use worker::{event, Context, Env, Request, Response, Result};

#[cfg(target_arch = "wasm32")]
#[event(fetch)]
async fn fetch(request: Request, env: Env, _ctx: Context) -> Result<Response> {
    let store = nzb_storage::workers::R2Store(env.bucket("STAGING")?);
    nzb_par2::workers::serve(request, &store).await
}
