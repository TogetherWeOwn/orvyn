#![cfg(not(target_arch = "wasm32"))]

// The Worker reads the remaining fields and constants.
#[allow(dead_code)]
#[path = "../src/receipts/report.rs"]
mod report;
