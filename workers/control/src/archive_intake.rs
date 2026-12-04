use js_sys::{Array, Uint8Array};
use wasm_bindgen::prelude::*;

use crate::{
    api::{MAX_EXPANDED_BUNDLE, MAX_UPLOAD_ENTRIES},
    pipeline::MAX_INDEX,
};

#[wasm_bindgen]
#[derive(Default)]
pub struct ArchiveIntakeDecoder;

#[wasm_bindgen]
impl ArchiveIntakeDecoder {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        Self
    }

    pub async fn unpack(&self, bytes: Vec<u8>, password: String) -> Result<Array, JsValue> {
        let invalid = || JsValue::from_str("Invalid NZB archive");
        if bytes.len() > MAX_INDEX {
            return Err(invalid());
        }
        let bundle = nzb_unpack::index_bundle(
            &bytes,
            (!password.is_empty()).then_some(password),
            MAX_UPLOAD_ENTRIES,
            MAX_INDEX,
            MAX_EXPANDED_BUNDLE,
        )
        .await
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
        let output = Array::new();
        for (name, bytes) in bundle {
            output.push(&Array::of2(
                &name.into(),
                &Uint8Array::from(bytes.as_slice()),
            ));
        }
        Ok(output)
    }
}
