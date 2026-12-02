#![cfg(not(target_arch = "wasm32"))]

#[path = "../src/failure.rs"]
mod failure;

use failure::{safe_failure, storage_limit};

#[test]
fn storage_limit_failures_stay_detectable_after_sanitising() {
    for raw in [
        "multipart upload exceeds 10000 parts",
        "storage backend upload failed: multipart upload exceeds 10000 parts",
        "S3 UploadPart returned HTTP 507",
        "Error: S3 PutObject returned HTTP 507",
        "cleanup failed ([S3Response(\"AbortMultipartUpload\")]) after operation error \
         Some(S3Status { operation: \"UploadPart\", status: 507 })",
        "cleanup failed ([]) after operation error Some(PartLimit(10000))",
    ] {
        assert!(storage_limit(raw), "{raw}");
        let safe = safe_failure(raw);
        assert!(storage_limit(&safe), "{raw} -> {safe}");
    }
    assert!(!storage_limit(&safe_failure(
        "S3 PutObject returned HTTP 500"
    )));
}

#[test]
fn provider_failures_keep_their_fixed_message() {
    assert_eq!(
        safe_failure(
            "storage backend download articles failed: a required provider is unavailable"
        ),
        "a required provider is unavailable"
    );
    assert_eq!(
        safe_failure("secret host nntp.example:563 refused"),
        "Pipeline step failed"
    );
}
