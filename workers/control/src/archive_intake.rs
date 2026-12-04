use js_sys::{Array, Uint8Array};
use wasm_bindgen::prelude::*;

use crate::{
    api::{MAX_EXPANDED_BUNDLE, MAX_UPLOAD_ENTRIES},
    archive_client::{INVALID_ARCHIVE, PASSWORD_ERROR},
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

    pub async fn unpack(&self, bytes: Vec<u8>, password: String) -> JsValue {
        if bytes.len() > MAX_INDEX {
            return INVALID_ARCHIVE.into();
        }
        // Return fixed codes as RPC values so transport errors stay distinct.
        let bundle = match nzb_unpack::index_bundle(
            &bytes,
            (!password.is_empty()).then_some(password),
            MAX_UPLOAD_ENTRIES,
            MAX_INDEX,
            MAX_EXPANDED_BUNDLE,
        )
        .await
        {
            Ok(Some(bundle)) => bundle,
            Err(error) if error.is_password_error() => return PASSWORD_ERROR.into(),
            _ => return INVALID_ARCHIVE.into(),
        };
        let output = Array::new();
        for (name, bytes) in bundle {
            output.push(&Array::of2(
                &name.into(),
                &Uint8Array::from(bytes.as_slice()),
            ));
        }
        output.into()
    }
}
