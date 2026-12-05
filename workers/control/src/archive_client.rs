use js_sys::{Array, Promise, Reflect, Uint8Array};
use nzb_core::observability::{self, Observation};
use wasm_bindgen::{prelude::*, JsCast};
use wasm_bindgen_futures::JsFuture;
use worker::{Env, Result};

use crate::error;

pub(super) const INVALID_ARCHIVE: &str = "invalid_archive";
pub(super) const PASSWORD_ERROR: &str = "password_error";
const RPC_FAILED: &str = "rpc_failed";

type Bundle = Vec<(String, Vec<u8>)>;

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

pub(crate) async fn unpack_indexes(env: &Env, bytes: &[u8], password: &str) -> Result<Bundle> {
    const STEP: &str = "decode NZB archive";
    const SERVICE: &str = "control";
    let observation = match observability::current() {
        Some(parent) => parent.operation(SERVICE, STEP),
        None => Observation::background(SERVICE, STEP),
    };
    match decode(env, bytes, password).await {
        Ok(bundle) => {
            observation.finish_operation(200, "ok");
            Ok(bundle)
        }
        Err(code) => {
            let status = if code == RPC_FAILED { 500 } else { 400 };
            observation.finish_operation(status, code);
            Err(error("Invalid NZB archive"))
        }
    }
}

async fn decode(
    env: &Env,
    bytes: &[u8],
    password: &str,
) -> std::result::Result<Bundle, &'static str> {
    let outcome = call_decoder(env, bytes, password)
        .await
        .map_err(|_| RPC_FAILED)?;
    if outcome == INVALID_ARCHIVE {
        return Err(INVALID_ARCHIVE);
    }
    if outcome == PASSWORD_ERROR {
        return Err(PASSWORD_ERROR);
    }
    bundle_entries(outcome).map_err(|_| RPC_FAILED)
}

async fn call_decoder(env: &Env, bytes: &[u8], password: &str) -> Result<JsValue> {
    let intake: ArchiveIntake = Reflect::get(env, &"ARCHIVE_INTAKE".into())?.unchecked_into();
    crate::meter::service_call();
    Ok(JsFuture::from(intake.unpack(Uint8Array::from(bytes), password)?).await?)
}

fn bundle_entries(outcome: JsValue) -> Result<Bundle> {
    let entries: Array = outcome.dyn_into()?;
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
