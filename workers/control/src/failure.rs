use nzb_core::observability::split_failure;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProofFixture {
    Damaged,
    Cancel,
}

impl ProofFixture {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "damaged" => Some(Self::Damaged),
            "cancel" => Some(Self::Cancel),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Damaged => "damaged",
            Self::Cancel => "cancel",
        }
    }
}

pub const YENC_FILENAME_MISMATCH: &str = "Articles in the same file have different yEnc filenames";
pub const YENC_SIZE_MISMATCH: &str = "Articles in the same file declare different yEnc sizes";

/// Callers request deferred volumes first. Returning a failure as step output
/// prevents the workflow from retrying verification with the same inputs.
pub fn plan_failure(err: nzb_par2::Error, retain: bool) -> nzb_par2::Result<String> {
    use nzb_par2::Error;
    match err {
        Error::InsufficientRecovery { .. } => Ok(err.to_string()),
        Error::RepairMatrixLimit { .. } | Error::RepairChecksum if retain => Ok(err.to_string()),
        _ => Err(err),
    }
}

/// Platform Workflow exceptions can be collected by Workers Logs. Only send
/// fixed messages, with numeric substitutions where the shape is known.
pub fn safe_failure(message: &str) -> String {
    let message = message.strip_prefix("Error: ").unwrap_or(message);
    let (_, message) = split_failure(message);
    let message = message
        .strip_prefix("storage backend download articles failed: ")
        .unwrap_or(message);
    match message {
        "job unavailable"
        | "waiting for the job to regain the queue slot"
        | "NZB exceeds the workflow step budget"
        | "Too many missing articles to meet the completion threshold"
        | "provider errors prevented confirming whether some articles are missing"
        | "The provider refused logins over its connection limit. Lower Connections for this server"
        | "Download has missing or damaged articles and recovery is disabled"
        | "Download has missing or damaged files and no PAR2 recovery data"
        | "staged object changed after it was written"
        | "download has conflicting whole-file checksums"
        | "download has missing or damaged files or invalid filenames"
        | "download has missing or damaged files without usable recovery data"
        | YENC_FILENAME_MISMATCH
        | YENC_SIZE_MISMATCH
        | "PAR2 found damage outside its recoverable files"
        | "extracted PAR2 found damage outside its recoverable files"
        | "extracted PAR2 data is damaged and leaves files unchecked"
        | "No supplied archive password worked"
        | "A nested NZB could not be queued because it duplicates another job"
        | "output contains an unwanted file extension"
        | "file exceeds the R2 multipart part limit"
        | "R2 multipart upload no longer exists (10024)"
        | "too many nested archives"
        | "too many files from nested archives"
        | "no files remain after output filtering"
        | "output filenames collide"
        | "two files claim the same archive volume"
        | "repaired file checksum did not match"
        | "invalid archive or checksum"
        | "Archive read failed"
        | "ZIP extraction or checksum verification failed"
        | "a required provider is unavailable"
        | "provider connection capacity is busy"
        | "article service unavailable"
        | "Post-processing cancelled"
        | "Workflow terminated"
        | "Workflow completed without publishing output"
        | "Aborted because output contains an unwanted file extension"
        | "Not all nested NZBs were ready to queue"
        | "Worker exceeded CPU time limit."
        | "Worker exceeded memory limit."
        | "Worker exceeded memory limits."
        | "Pipeline step failed" => message.into(),
        "storage backend upload R2 part failed: Error: uploadPart: \
         The specified multipart upload does not exist. (10024)" => {
            "R2 multipart upload no longer exists (10024)".into()
        }
        "archive I/O failed: Invalid checksum" | "Archive checksum mismatch" => {
            "Archive checksum mismatch".into()
        }
        message if message.starts_with("SFV checksum mismatch") => "SFV checksum mismatch".into(),
        message if message.starts_with("MD5 checksum mismatch") => "MD5 checksum mismatch".into(),
        message if message.starts_with("invalid archive:") => "invalid archive or checksum".into(),
        message if message.starts_with("archive I/O failed:") => "Archive read failed".into(),
        message if message.starts_with("ZIP extraction failed:") => {
            "ZIP extraction or checksum verification failed".into()
        }
        message if message.starts_with("PAR2 repair needs ") => {
            "PAR2 repair needs more recovery data".into()
        }
        message if limit(message) == Some(Limit::Full) => "S3 destination returned HTTP 507".into(),
        message if limit(message) == Some(Limit::Parts) => {
            "multipart upload exceeds the destination part limit".into()
        }
        _ => recovery_counts(message).unwrap_or_else(|| "Pipeline step failed".into()),
    }
}

pub fn cause(message: &str) -> Option<&'static str> {
    let (_, message) = split_failure(message);
    Some(match message {
        "job unavailable" => "job_unavailable",
        "waiting for the job to regain the queue slot" => "queue_slot_unavailable",
        "NZB exceeds the workflow step budget" => "workflow_step_budget",
        "Too many missing articles to meet the completion threshold" => "completion_threshold",
        "provider errors prevented confirming whether some articles are missing"
        | "a required provider is unavailable" => "provider_unavailable",
        "provider connection capacity is busy" => "provider_capacity",
        "The provider refused logins over its connection limit. Lower Connections for this server" => {
            "provider_connection_limit"
        }
        "article service unavailable" => "article_service_unavailable",
        "Download has missing or damaged articles and recovery is disabled" => "recovery_disabled",
        "Download has missing or damaged files and no PAR2 recovery data"
        | "download has missing or damaged files without usable recovery data"
        | "extracted PAR2 data is damaged and leaves files unchecked" => "no_recovery_data",
        "staged object changed after it was written" => "staged_object_changed",
        "download has conflicting whole-file checksums"
        | "download has missing or damaged files or invalid filenames" => "invalid_download",
        YENC_FILENAME_MISMATCH | YENC_SIZE_MISMATCH => "yenc_mismatch",
        "PAR2 repair needs more recovery data" => "insufficient_recovery",
        "PAR2 found damage outside its recoverable files"
        | "extracted PAR2 found damage outside its recoverable files" => "uncovered_damage",
        "repaired file checksum did not match" => "repair_checksum",
        "No supplied archive password worked" => "archive_password",
        "Archive read failed" => "archive_read",
        "invalid archive or checksum"
        | "Archive checksum mismatch"
        | "SFV checksum mismatch"
        | "MD5 checksum mismatch"
        | "ZIP extraction or checksum verification failed" => "archive_integrity",
        "A nested NZB could not be queued because it duplicates another job" => {
            "duplicate_nested_nzb"
        }
        "Not all nested NZBs were ready to queue" => "nested_nzb_intake",
        "too many nested archives" | "too many files from nested archives" => {
            "nested_archive_limit"
        }
        "output contains an unwanted file extension"
        | "Aborted because output contains an unwanted file extension"
        | "no files remain after output filtering" => "output_filter",
        "output filenames collide" | "two files claim the same archive volume" => {
            "filename_conflict"
        }
        "file exceeds the R2 multipart part limit"
        | "multipart upload exceeds the destination part limit" => "multipart_part_limit",
        "S3 destination returned HTTP 507" => "destination_full",
        "Post-processing cancelled" => "user_cancelled",
        "Workflow terminated" => "workflow_terminated",
        "Workflow completed without publishing output" => "missing_workflow_output",
        "Worker exceeded CPU time limit." => "cpu_limit",
        "Worker exceeded memory limit." | "Worker exceeded memory limits." => "memory_limit",
        message if recovery_counts(message).is_some() => "insufficient_recovery",
        _ => return None,
    })
}

fn recovery_counts(message: &str) -> Option<String> {
    let (missing, available) = message
        .strip_prefix("Insufficient PAR2 recovery: ")?
        .strip_suffix(" recovery blocks available")?
        .split_once(" missing or damaged blocks, ")?;
    let (missing, available) = (missing.parse::<u32>().ok()?, available.parse::<u32>().ok()?);
    Some(format!("Insufficient PAR2 recovery: {missing} missing or damaged blocks, {available} recovery blocks available"))
}

pub fn storage_limit(message: &str) -> bool {
    limit(message).is_some()
}

#[derive(PartialEq)]
enum Limit {
    Parts,
    Full,
}

fn limit(message: &str) -> Option<Limit> {
    let message = message.strip_prefix("Error: ").unwrap_or(message);
    let (_, message) = split_failure(message);
    let message = message
        .strip_prefix("storage backend ")
        .and_then(|rest| rest.split_once(" failed: "))
        .filter(|(operation, _)| words(operation))
        .map_or(message, |(_, rest)| rest);
    if part_limit(message) {
        Some(Limit::Parts)
    } else {
        destination_full(message).then_some(Limit::Full)
    }
}

fn part_limit(message: &str) -> bool {
    message == "multipart upload exceeds the destination part limit"
        || message
            .strip_prefix("multipart upload exceeds ")
            .and_then(|rest| rest.strip_suffix(" parts"))
            .is_some_and(digits)
        || cleanup_cause(message)
            .and_then(|cause| cause.strip_prefix("PartLimit("))
            .and_then(|rest| rest.strip_suffix(')'))
            .is_some_and(digits)
}

fn destination_full(message: &str) -> bool {
    message == "S3 destination returned HTTP 507"
        || message
            .strip_prefix("S3 ")
            .and_then(|rest| rest.strip_suffix(" returned HTTP 507"))
            .is_some_and(words)
        || cleanup_cause(message)
            .and_then(|cause| cause.strip_prefix("S3Status { operation: \""))
            .and_then(|rest| rest.strip_suffix("\", status: 507 }"))
            .is_some_and(words)
        || cleanup_failures(message).is_some_and(|failures| {
            // Debug output escapes quotes inside strings, so an unescaped
            // `operation: "` here is a real `S3Status`, not a quoted name.
            failures
                .split("S3Status { operation: \"")
                .skip(1)
                .any(|rest| {
                    rest.split_once("\", status: ")
                        .is_some_and(|(operation, status)| {
                            words(operation) && status.starts_with("507 }")
                        })
                })
        })
}

fn cleanup_failures(message: &str) -> Option<&str> {
    message
        .strip_prefix("cleanup failed (")?
        .rsplit_once(") after operation error ")
        .map(|(failures, _)| failures)
}

fn cleanup_cause(message: &str) -> Option<&str> {
    message
        .strip_prefix("cleanup failed (")?
        .rsplit_once(") after operation error Some(")?
        .1
        .strip_suffix(')')
}

fn digits(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn words(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b' ')
}
