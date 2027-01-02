use serde::Serialize;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

pub const HEADER: &str = "x-request-id";

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct Reference(String);

impl Reference {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[cfg(any(target_arch = "wasm32", test))]
    fn ray(value: &str) -> Option<Self> {
        let (id, location) = value.split_once('-').unwrap_or((value, ""));
        let valid_location =
            location.len() == 3 && location.bytes().all(|b| b.is_ascii_uppercase());
        (hex(id, 16) && (value.len() == 16 || valid_location)).then(|| Self(value.into()))
    }

    #[cfg(any(target_arch = "wasm32", test))]
    fn internal(value: &str) -> Option<Self> {
        Self::ray(value).or_else(|| {
            let (prefix, id) = value.split_once('-')?;
            (matches!(prefix, "r" | "j") && hex(id, 20)).then(|| Self(value.into()))
        })
    }

    pub fn job(id: &str) -> Self {
        Self::digest(id, "job")
    }

    pub fn from_failure(message: &str) -> Option<Self> {
        split_failure(message)
            .0
            .map(|reference| Self(reference.into()))
    }

    pub fn step(&self, name: &str) -> Self {
        Self::digest(self.as_str(), name)
    }

    fn digest(id: &str, name: &str) -> Self {
        let mut hash = Sha256::new();
        hash.update(id);
        hash.update([0]);
        hash.update(name);
        Self::encode("j-", &hash.finalize()[..10])
    }

    fn encode(prefix: &str, bytes: &[u8]) -> Self {
        let mut value = String::from(prefix);
        for byte in bytes {
            let _ = write!(value, "{byte:02x}");
        }
        Self(value)
    }

    pub fn failure(&self, message: &str) -> String {
        format!("[{}] {message}", self.as_str())
    }
}

pub fn split_failure(message: &str) -> (Option<&str>, &str) {
    if let Some((id, message)) = message
        .strip_prefix('[')
        .and_then(|value| value.split_once("] "))
    {
        if id.strip_prefix("j-").is_some_and(|id| hex(id, 20)) {
            return (Some(id), message);
        }
    }
    (None, message)
}

fn hex(value: &str, len: usize) -> bool {
    value.len() == len && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(any(target_arch = "wasm32", test))]
#[derive(Default, Serialize)]
pub struct Par2BlockVerdict {
    pub verified: usize,
    pub damaged: usize,
    pub missing: usize,
}

#[cfg(any(target_arch = "wasm32", test))]
#[derive(Clone, Copy, Serialize)]
pub struct Par2RecoveryDispatch {
    pub round: usize,
    pub requested_blocks: usize,
    pub selected_volumes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArticleRejection {
    Checksum,
    Size,
    Framing,
    Name,
}

#[cfg(any(target_arch = "wasm32", test))]
fn is_zero(count: &usize) -> bool {
    *count == 0
}

#[cfg(any(target_arch = "wasm32", test))]
#[derive(Default, Serialize)]
pub struct ArticleBatchOutcome {
    pub missing: usize,
    pub provider_errors: usize,
    pub rejected_yenc: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub rejected_checksum: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub rejected_size: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub rejected_framing: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub rejected_name: usize,
}

#[cfg(any(target_arch = "wasm32", test))]
impl ArticleBatchOutcome {
    pub fn record_rejection(&mut self, reason: ArticleRejection) {
        self.rejected_yenc += 1;
        match reason {
            ArticleRejection::Checksum => self.rejected_checksum += 1,
            ArticleRejection::Size => self.rejected_size += 1,
            ArticleRejection::Framing => self.rejected_framing += 1,
            ArticleRejection::Name => self.rejected_name += 1,
        }
    }
}

#[cfg(any(target_arch = "wasm32", test))]
#[derive(Serialize)]
pub struct FeedPreviewDegradation {
    pub total_sources: usize,
    pub unavailable_sources: usize,
}

#[cfg(any(target_arch = "wasm32", test))]
#[derive(Serialize)]
struct Event<'a> {
    #[serde(rename = "ref")]
    reference: &'a Reference,
    #[serde(skip_serializing_if = "Option::is_none")]
    job_ref: Option<&'a Reference>,
    service: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    route: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    step: Option<&'a str>,
    version: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<&'a str>,
    duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<&'static str>,
    error_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    failed_tasks: Option<&'a [&'static str]>,
    status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    rss_claim_attempted: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    connection_peak: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_slot: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    connection_limit: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    par2_block_verdict: Option<Par2BlockVerdict>,
    #[serde(skip_serializing_if = "Option::is_none")]
    article_batch: Option<ArticleBatchOutcome>,
    #[serde(skip_serializing_if = "Option::is_none")]
    par2_recovery_dispatch: Option<Par2RecoveryDispatch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    feed_preview_degradation: Option<FeedPreviewDegradation>,
}

#[cfg(any(target_arch = "wasm32", test))]
const ARTICLE_BATCH_OUTCOME: &str = "article_batch_outcome";

#[cfg(any(target_arch = "wasm32", test))]
fn dispatch_log(
    error_class: Option<&str>,
    batch: Option<&ArticleBatchOutcome>,
    log: impl FnOnce(),
    error: impl FnOnce(),
) {
    let ordinary_batch = error_class == Some(ARTICLE_BATCH_OUTCOME)
        && batch.is_some_and(|outcome| outcome.provider_errors == 0);
    if error_class.is_some() && !ordinary_batch {
        error();
    } else {
        log();
    }
}

pub fn error_class(status: u16) -> Option<&'static str> {
    Some(match status {
        0..=399 => return None,
        401 => "unauthorized",
        403 => "forbidden",
        404 => "not_found",
        409 | 423 => "conflict",
        429 => "rate_limited",
        400..=499 => "invalid_request",
        502..=504 => "unavailable",
        _ => "internal",
    })
}

#[cfg(target_arch = "wasm32")]
mod workers;
#[cfg(target_arch = "wasm32")]
pub use workers::*;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn article_batch_reports_only_provider_errors_at_error_level() {
        fn level(class: Option<&str>, batch: Option<&ArticleBatchOutcome>) -> Option<&'static str> {
            let logged = std::cell::Cell::new(None);
            dispatch_log(
                class,
                batch,
                || logged.set(Some("log")),
                || logged.set(Some("error")),
            );
            logged.get()
        }
        let batch = Some(ARTICLE_BATCH_OUTCOME);
        for (class, missing, rejected_yenc, provider_errors, expected) in [
            (batch, 0, 0, 0, "log"),
            (batch, 1, 0, 0, "log"),
            (batch, 0, 1, 0, "log"),
            (batch, 1, 1, 0, "log"),
            (batch, 0, 0, 1, "error"),
            (batch, 1, 1, 1, "error"),
            (Some("rate_limited"), 1, 0, 0, "error"),
            (Some("internal"), 0, 1, 0, "error"),
        ] {
            let outcome = ArticleBatchOutcome {
                missing,
                rejected_yenc,
                provider_errors,
                ..ArticleBatchOutcome::default()
            };
            assert_eq!(
                level(class, Some(&outcome)),
                Some(expected),
                "class={class:?}, missing={missing}, rejected_yenc={rejected_yenc}, provider_errors={provider_errors}"
            );
        }
        assert_eq!(level(batch, None), Some("error"));
        assert_eq!(level(error_class(429), None), Some("error"));
        assert_eq!(level(error_class(500), None), Some("error"));
        assert_eq!(level(error_class(200), None), Some("log"));
    }

    #[test]
    fn article_batch_records_numeric_rejection_reasons_compatibly() {
        let mut outcome = ArticleBatchOutcome::default();
        outcome.record_rejection(ArticleRejection::Checksum);
        outcome.record_rejection(ArticleRejection::Size);
        outcome.record_rejection(ArticleRejection::Framing);
        outcome.record_rejection(ArticleRejection::Name);
        outcome.record_rejection(ArticleRejection::Checksum);
        assert_eq!(
            serde_json::to_value(&outcome).unwrap(),
            json!({
                "missing": 0,
                "provider_errors": 0,
                "rejected_yenc": 5,
                "rejected_checksum": 2,
                "rejected_size": 1,
                "rejected_framing": 1,
                "rejected_name": 1,
            })
        );
        let mut single = ArticleBatchOutcome::default();
        single.record_rejection(ArticleRejection::Framing);
        assert_eq!(
            serde_json::to_value(&single).unwrap(),
            json!({
                "missing": 0,
                "provider_errors": 0,
                "rejected_yenc": 1,
                "rejected_framing": 1,
            })
        );
    }

    #[test]
    fn accepts_ray_ids_and_bounded_internal_references() {
        let ray = Reference::ray("8a123456789abcde-SEA").unwrap();
        assert_eq!(ray.as_str(), "8a123456789abcde-SEA");
        assert!(Reference::ray("8a123456789abcde").is_some());
        assert!(Reference::ray("8a123456789abcde-").is_none());
        assert!(Reference::ray("8a123456789abcde-SEA,8a123456789abcdf-LAX").is_none());
        assert!(Reference::internal("invite-key=private").is_none());
        let job = Reference::job("job-123");
        let step = job.step("download part 0");
        assert_eq!(Reference::internal(step.as_str()), Some(step.clone()));
        assert_ne!(job, step);
        assert_ne!(step, job.step("download part 1"));
        assert_eq!(
            split_failure(&step.failure("Failed")),
            (Some(step.as_str()), "Failed")
        );
        assert_eq!(
            split_failure("[archive] Failed"),
            (None, "[archive] Failed")
        );
    }

    #[test]
    fn event_shape_excludes_request_and_error_details() {
        let ray = Reference::ray("8a123456789abcde-SEA").unwrap();
        let event = Event {
            reference: &ray,
            job_ref: None,
            service: "control",
            route: Some("/api/jobs/:id"),
            step: None,
            version: "0.1.0",
            commit: None,
            duration_ms: 87,
            result: None,
            error_class: error_class(403),
            failed_tasks: None,
            status: 403,
            rss_claim_attempted: None,
            connection_peak: None,
            server_slot: None,
            connection_limit: None,
            par2_block_verdict: None,
            article_batch: None,
            par2_recovery_dispatch: None,
            feed_preview_degradation: None,
        };
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            json!({
                "ref": "8a123456789abcde-SEA", "service": "control",
                "route": "/api/jobs/:id", "version": "0.1.0", "duration_ms": 87,
                "error_class": "forbidden", "status": 403,
            }),
        );

        let degraded = Event {
            route: Some("/api/feeds/preview"),
            error_class: Some("feed_sources_unavailable"),
            status: 200,
            feed_preview_degradation: Some(FeedPreviewDegradation {
                total_sources: 3,
                unavailable_sources: 1,
            }),
            ..event
        };
        assert_eq!(
            serde_json::to_value(degraded).unwrap(),
            json!({
                "ref": ray, "service": "control", "route": "/api/feeds/preview",
                "version": "0.1.0", "duration_ms": 87,
                "error_class": "feed_sources_unavailable", "status": 200,
                "feed_preview_degradation": {"total_sources": 3, "unavailable_sources": 1},
            }),
        );
    }

    #[test]
    fn par2_block_verdict_serializes_only_counts_and_request_context() {
        let job_ref = Reference::job("job-123");
        let reference = job_ref.step("verify");
        let event = Event {
            reference: &reference,
            job_ref: Some(&job_ref),
            service: "par2",
            route: Some("/verify"),
            step: None,
            version: "0.1.0",
            commit: Some("4894e765d1adb230edcef547f16ac1ce2cc31c4c"),
            duration_ms: 12,
            result: None,
            error_class: None,
            failed_tasks: None,
            status: 200,
            rss_claim_attempted: None,
            connection_peak: None,
            server_slot: None,
            connection_limit: None,
            par2_block_verdict: Some(Par2BlockVerdict {
                verified: 2,
                damaged: 1,
                missing: 3,
            }),
            article_batch: None,
            par2_recovery_dispatch: None,
            feed_preview_degradation: None,
        };
        assert_eq!(
            serde_json::to_value(event).unwrap(),
            json!({
                "ref": reference, "job_ref": job_ref, "service": "par2",
                "route": "/verify", "version": "0.1.0",
                "commit": "4894e765d1adb230edcef547f16ac1ce2cc31c4c",
                "duration_ms": 12, "error_class": null, "status": 200,
                "par2_block_verdict": {"verified": 2, "damaged": 1, "missing": 3},
            }),
        );
    }

    #[test]
    fn par2_recovery_dispatch_serializes_only_counts_and_workflow_context() {
        let job_ref = Reference::job("job-123");
        let step = "download from file 3 part 1";
        let reference = job_ref.step(step);
        let event = Event {
            reference: &reference,
            job_ref: Some(&job_ref),
            service: "control",
            route: None,
            step: Some(step),
            version: "0.1.0",
            commit: Some("4894e765d1adb230edcef547f16ac1ce2cc31c4c"),
            duration_ms: 0,
            result: None,
            error_class: None,
            failed_tasks: None,
            status: 200,
            rss_claim_attempted: None,
            connection_peak: None,
            server_slot: None,
            connection_limit: None,
            par2_block_verdict: None,
            article_batch: None,
            par2_recovery_dispatch: Some(Par2RecoveryDispatch {
                round: 2,
                requested_blocks: 3,
                selected_volumes: 1,
            }),
            feed_preview_degradation: None,
        };
        assert_eq!(
            serde_json::to_value(event).unwrap(),
            json!({
                "ref": reference, "job_ref": job_ref, "service": "control",
                "step": step, "version": "0.1.0",
                "commit": "4894e765d1adb230edcef547f16ac1ce2cc31c4c",
                "duration_ms": 0, "error_class": null, "status": 200,
                "par2_recovery_dispatch": {"round": 2, "requested_blocks": 3, "selected_volumes": 1},
            }),
        );
    }
}
