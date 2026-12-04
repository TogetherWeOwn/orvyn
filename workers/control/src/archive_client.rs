use js_sys::{Array, Promise, Reflect, Uint8Array};
use wasm_bindgen::{prelude::*, JsCast};
use wasm_bindgen_futures::JsFuture;
use worker::{Env, Result};

use crate::error;

#[wasm_bindgen]
extern "C" {
    type ArchiveIntake;

    #[wasm_bindgen(method, catch)]
    fn unpack(
        this: &ArchiveIntake,
        bytes: Uint8Array,
        password: &str,
    ) -> std::result::Result<Promise, JsValue>;
}

pub(crate) async fn unpack_indexes(
    env: &Env,
    bytes: &[u8],
    password: &str,
) -> Result<Vec<(String, Vec<u8>)>> {
    let intake: ArchiveIntake = Reflect::get(env, &"ARCHIVE_INTAKE".into())?.unchecked_into();
    crate::meter::service_call();
    let entries: Array = JsFuture::from(intake.unpack(Uint8Array::from(bytes), password)?)
        .await?
        .dyn_into()?;
    entries
        .iter()
        .map(|entry| {
            let entry: Array = entry.dyn_into()?;
            let name = entry
                .get(0)
                .as_string()
                .ok_or_else(|| error("missing bundle member name"))?;
            let bytes: Uint8Array = entry.get(1).dyn_into()?;
            Ok((name, bytes.to_vec()))
        })
        .collect()
}
