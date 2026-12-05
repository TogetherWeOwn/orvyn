//! Provider quota and cooldown checks for one article batch.
//!
//! The first pass runs before the capacity wait. After the wait, the saved settings can
//! have changed and provider usage can have grown, so the checks run again. A batch that
//! did not wait has nothing new to observe, so it does not repeat either read.

use std::future::Future;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    QuotaReached,
    CoolingDown,
}

pub(super) trait Reads {
    type Error;

    fn quota_reached(&self) -> impl Future<Output = Result<bool, Self::Error>>;
    fn cooling_down(&self) -> impl Future<Output = Result<bool, Self::Error>>;
}

/// The monthly quota check. A provider without a quota never reads usage.
pub(super) async fn quota<R: Reads>(
    reads: &R,
    quota_capped: bool,
) -> Result<Option<Refusal>, R::Error> {
    if quota_capped && reads.quota_reached().await? {
        return Ok(Some(Refusal::QuotaReached));
    }
    Ok(None)
}

pub(super) async fn cooldown<R: Reads>(reads: &R) -> Result<Option<Refusal>, R::Error> {
    if reads.cooling_down().await? {
        return Ok(Some(Refusal::CoolingDown));
    }
    Ok(None)
}

/// The second pass, after the capacity wait: quota first, then the block, which is read
/// last so it is as fresh as possible when the sockets open.
pub(super) async fn recheck<R: Reads>(
    reads: &R,
    quota_capped: bool,
    waited: bool,
) -> Result<Option<Refusal>, R::Error> {
    if !waited {
        return Ok(None);
    }
    if let Some(refusal) = quota(reads, quota_capped).await? {
        return Ok(Some(refusal));
    }
    cooldown(reads).await
}
