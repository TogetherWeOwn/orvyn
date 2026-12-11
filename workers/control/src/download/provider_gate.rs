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
