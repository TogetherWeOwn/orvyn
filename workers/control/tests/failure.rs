#![cfg(not(target_arch = "wasm32"))]

#[path = "../src/failure.rs"]
mod failure;

use failure::{cause, safe_failure, storage_limit, ProofFixture};

#[test]
fn proof_tags_are_explicit_and_bounded() {
    for tag in ["damaged", "cancel"] {
        let fixture = ProofFixture::parse(tag).unwrap();
        assert_eq!(fixture.as_str(), tag);
        assert_eq!(serde_json::to_value(fixture).unwrap(), tag);
    }
    assert!(ProofFixture::parse("damaged archive").is_none());
}

#[test]
fn terminal_causes_survive_sanitizing_and_correlation() {
    for (message, class) in [
        ("Error: Worker exceeded CPU time limit.", Some("cpu_limit")),
        ("Workflow terminated", Some("workflow_terminated")),
        (
            "The provider refused logins over its connection limit. Lower Connections for this server",
            Some("provider_connection_limit"),
        ),
        ("Post-processing cancelled", Some("user_cancelled")),
        (
            "Insufficient PAR2 recovery: 15 missing or damaged blocks, 0 recovery blocks available",
            Some("insufficient_recovery"),
        ),
        ("archive title with a password", None),
    ] {
        let message = safe_failure(message);
        let reference = nzb_core::observability::Reference::job("job").step("verify");
        assert_eq!(cause(&reference.failure(&message)), class);
    }
}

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
        "cleanup failed ([S3Status { operation: \"AbortMultipartUpload\", status: 507 }]) \
         after operation error Some(S3Status { operation: \"UploadPart\", status: 500 })",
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
fn backend_failures_keep_their_fixed_message() {
    let missing = "storage backend upload R2 part failed: Error: uploadPart: \
                   The specified multipart upload does not exist. (10024)";
    let safe = safe_failure(missing);
    assert_eq!(safe, "R2 multipart upload no longer exists (10024)");
    assert_eq!(safe_failure(&format!("Error: {safe}")), safe);
    assert_eq!(
        safe_failure(&format!("{missing} private details")),
        "Pipeline step failed"
    );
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

#[test]
fn yenc_file_mismatches_keep_their_message() {
    assert_eq!(
        failure::YENC_FILENAME_MISMATCH,
        "Articles in the same file have different yEnc filenames"
    );
    assert_eq!(
        failure::YENC_SIZE_MISMATCH,
        "Articles in the same file declare different yEnc sizes"
    );
    for expected in [failure::YENC_FILENAME_MISMATCH, failure::YENC_SIZE_MISMATCH] {
        let raw = format!("storage backend download articles failed: {expected}");
        let safe = safe_failure(&raw);
        assert_eq!(safe, expected);
        let reference = nzb_core::observability::Reference::job("job").step("download");
        assert_eq!(cause(&reference.failure(&safe)), Some("yenc_mismatch"));
    }
}

#[test]
fn file_names_cannot_fake_a_storage_limit() {
    for raw in [
        "missing part movie-PartLimit(10000).mp4.002",
        "missing part movie-multipart upload exceeds 3 parts.mp4.002",
        "invalid file S3 x returned HTTP 507.bin",
        "missing part S3Status { operation: \"UploadPart\", status: 507 }.002",
        "cleanup failed ([Backend { operation: \"x\", message: \"a) after operation error Some(PartLimit(1))\" }]) after operation error None",
        "cleanup failed ([Backend { operation: \"x\", message: \"S3Status { operation: \\\"UploadPart\\\", status: 507 }\" }]) after operation error None",
        "cleanup failed ([S3Status { operation: \"AbortMultipartUpload\", status: 5070 }]) after operation error None",
    ] {
        assert!(!storage_limit(raw), "{raw}");
        assert!(!storage_limit(&safe_failure(raw)), "{raw}");
    }
}

#[test]
fn exhausted_recovery_completes_the_check_with_a_failure() {
    for retain in [false, true] {
        let message = failure::plan_failure(
            nzb_par2::Error::InsufficientRecovery {
                missing: 3,
                available: 1,
            },
            retain,
        )
        .expect("exhausted recovery must not retry the workflow step");
        assert_eq!(
            safe_failure(&message),
            "PAR2 repair needs more recovery data"
        );
        assert!(
            failure::plan_failure(nzb_par2::Error::Worker("temporary".into()), retain).is_err()
        );
    }
}
