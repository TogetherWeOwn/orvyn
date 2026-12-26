#[path = "../src/download/batch.rs"]
mod batch;

use batch::Batch;

#[test]
fn direct_decode_requires_a_consumer_that_understands_opaque_names() {
    let legacy = r#"{"job":"fixture","server":0,"ids":["<abc>"],"return_counters":true}"#;
    let mut request: Batch = serde_json::from_str(legacy).unwrap();
    assert!(request.send_raw(true));

    request.opaque_names = true;
    let current: Batch = serde_json::from_slice(&serde_json::to_vec(&request).unwrap()).unwrap();
    assert!(!current.send_raw(true));
    assert!(current.send_raw(false));

    request.stat = true;
    assert!(request.send_raw(true));
}
