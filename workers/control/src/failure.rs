//! Failure messages that may leave the Worker: Workflow errors, job history,
//! webhooks and *arr responses. Host-tested in `tests/failure.rs`.

use nzb_core::observability::split_failure;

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
        | "Download has missing or damaged articles and recovery is disabled"
        | "Download has missing or damaged files and no PAR2 recovery data"
        | "download has missing or damaged files or invalid filenames"
        | "download has missing or damaged files without usable recovery data"
        | "PAR2 found damage outside its recoverable files"
        | "extracted PAR2 found damage outside its recoverable files"
        | "No supplied archive password worked"
        | "A nested NZB could not be queued because it duplicates another job"
        | "output contains an unwanted file extension"
        | "file exceeds the R2 multipart part limit"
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
        | "Pipeline step failed" => message.into(),
        "archive I/O failed: Invalid checksum" | "Archive checksum mismatch" => {
            "Archive checksum mismatch".into()
        }
        message if message.starts_with("SFV checksum mismatch") => "SFV checksum mismatch".into(),
        message if message.starts_with("invalid archive:") => "invalid archive or checksum".into(),
        message if message.starts_with("archive I/O failed:") => "Archive read failed".into(),
        message if message.starts_with("ZIP extraction failed:") => {
            "ZIP extraction or checksum verification failed".into()
        }
        message if message.starts_with("PAR2 repair needs ") => {
            "PAR2 repair needs more recovery data".into()
        }
        // Storage-limit notifications match these shapes after sanitising.
        message if limit(message) == Some(Limit::Full) => "S3 destination returned HTTP 507".into(),
        message if limit(message) == Some(Limit::Parts) => {
            "multipart upload exceeds the destination part limit".into()
        }
        _ => recovery_counts(message).unwrap_or_else(|| "Pipeline step failed".into()),
    }
}

fn recovery_counts(message: &str) -> Option<String> {
    let (missing, available) = message
        .strip_prefix("Insufficient PAR2 recovery: ")?
        .strip_suffix(" recovery blocks available")?
        .split_once(" missing or damaged blocks, ")?;
    let (missing, available) = (missing.parse::<u32>().ok()?, available.parse::<u32>().ok()?);
    Some(format!("Insufficient PAR2 recovery: {missing} missing or damaged blocks, {available} recovery blocks available"))
}

/// Failures that mean the destination ran out of space or parts, including the
/// fixed messages `safe_failure` keeps for them. Only whole known shapes match,
/// because other failures can quote file names.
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

/// The debug list of cleanup steps that also failed, such as an abort that
/// answered 507 after the upload itself failed differently.
fn cleanup_failures(message: &str) -> Option<&str> {
    message
        .strip_prefix("cleanup failed (")?
        .rsplit_once(") after operation error ")
        .map(|(failures, _)| failures)
}

/// The debug form of the operation error a `StorageError::Cleanup` wraps. It is
/// always printed last, so earlier cleanup failures cannot supply it.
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
