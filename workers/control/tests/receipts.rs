#![cfg(not(target_arch = "wasm32"))]

#[allow(dead_code, reason = "the test uses part of the module")]
#[path = "../src/receipts/report.rs"]
mod report;

#[allow(dead_code, reason = "the test uses the asset router")]
#[path = "../src/ui_assets.rs"]
mod ui_assets;
