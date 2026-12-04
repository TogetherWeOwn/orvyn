#![cfg(target_arch = "wasm32")]

use wasm_bindgen::{prelude::*, JsCast};
use wasm_bindgen_futures::JsFuture;
use web_sys::{Request, RequestRedirect, Response, Url, WorkerGlobalScope};
use worker::js_sys;

#[wasm_bindgen]
#[derive(Default)]
pub struct Relay;

#[wasm_bindgen]
impl Relay {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Relay {
        Relay
    }

    pub async fn send(&self, request: Request) -> Result<Response, JsValue> {
        let invalid = || JsValue::from_str("invalid egress request");
        let url = Url::new(&request.url()).map_err(|_| invalid())?;
        if !matches!(url.protocol().as_str(), "http:" | "https:")
            || !url.username().is_empty()
            || !url.password().is_empty()
            || request.redirect() != RequestRedirect::Manual
        {
            return Err(invalid());
        }

        let scope: WorkerGlobalScope = js_sys::global().unchecked_into();
        // Keep platform errors inside this Worker. They can contain the target URL.
        let failed = || JsValue::from_str("egress request failed");
        JsFuture::from(scope.fetch_with_request(&request))
            .await
            .map_err(|_| failed())?
            .dyn_into()
            .map_err(|_| failed())
    }
}
