#![cfg(target_arch = "wasm32")]

use wasm_bindgen::prelude::*;
use worker::web_sys::{Request, RequestRedirect, Url};

#[wasm_bindgen]
#[derive(Default)]
pub struct Relay;

#[wasm_bindgen]
impl Relay {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Relay {
        Relay
    }

    pub fn validate(&self, request: &Request) -> Result<(), JsValue> {
        let invalid = || JsValue::from_str("invalid egress request");
        let url = Url::new(&request.url()).map_err(|_| invalid())?;
        if !matches!(url.protocol().as_str(), "http:" | "https:")
            || !url.username().is_empty()
            || !url.password().is_empty()
            || request.redirect() != RequestRedirect::Manual
        {
            return Err(invalid());
        }

        Ok(())
    }
}
