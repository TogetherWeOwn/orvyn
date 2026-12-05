#[path = "../src/download/provider_gate.rs"]
#[allow(dead_code)]
mod provider_gate;

use std::{
    cell::Cell,
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
};

use provider_gate::{cooldown, quota, recheck, Reads, Refusal};

fn block_on<T>(future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut context) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the fake reads never suspend"),
    }
}

/// Counts every usage query and cooldown read. Both answer from the current state, which the
/// replay changes while a batch waits.
#[derive(Default)]
struct Counting {
    used: Cell<u64>,
    quota: Cell<u64>,
    cooling: Cell<bool>,
    usage_reads: Cell<u32>,
    cooldown_reads: Cell<u32>,
}

impl Reads for Counting {
    type Error = ();

    async fn quota_reached(&self) -> Result<bool, ()> {
        self.usage_reads.set(self.usage_reads.get() + 1);
        Ok(self.used.get() >= self.quota.get())
    }

    async fn cooling_down(&self) -> Result<bool, ()> {
        self.cooldown_reads.set(self.cooldown_reads.get() + 1);
        Ok(self.cooling.get())
    }
}

/// One batch against a quota-capped provider: first pass, the optional wait (which runs
/// `during_wait`), then the second pass. Mirrors the batch handler's order of reads.
fn batch(reads: &Counting, waited: bool, during_wait: impl FnOnce(&Counting)) -> Option<Refusal> {
    block_on(async {
        if let Some(refusal) = quota(reads, true).await? {
            return Ok::<_, ()>(Some(refusal));
        }
        if let Some(refusal) = cooldown(reads).await? {
            return Ok(Some(refusal));
        }
        if waited {
            during_wait(reads);
        }
        recheck(reads, true, waited).await
    })
    .unwrap()
}

fn replay(
    waited: bool,
    during_wait: impl Fn(&Counting) + Copy,
) -> (Counting, Vec<Option<Refusal>>) {
    let reads = Counting::default();
    reads.quota.set(1 << 40);
    let decisions = (0..64)
        .map(|_| batch(&reads, waited, during_wait))
        .collect();
    (reads, decisions)
}

#[test]
fn unwaited_batches_read_quota_and_cooldown_once() {
    let (reads, decisions) = replay(false, |_| unreachable!());
    assert_eq!(reads.usage_reads.get(), 64);
    assert_eq!(reads.cooldown_reads.get(), 64);
    assert!(decisions.iter().all(Option::is_none));
}

#[test]
fn waited_batches_read_both_twice() {
    let (reads, decisions) = replay(true, |_| {});
    assert_eq!(reads.usage_reads.get(), 128);
    assert_eq!(reads.cooldown_reads.get(), 128);
    assert!(decisions.iter().all(Option::is_none));
}

#[test]
fn quota_reached_refuses_before_the_cooldown_read() {
    let reads = Counting::default();
    reads.quota.set(10);
    reads.used.set(10);
    reads.cooling.set(true);
    assert_eq!(batch(&reads, false, |_| {}), Some(Refusal::QuotaReached));
    assert_eq!(
        (reads.usage_reads.get(), reads.cooldown_reads.get()),
        (1, 0)
    );
}

#[test]
fn cooling_down_refuses_unwaited_and_waited_batches() {
    for waited in [false, true] {
        let reads = Counting::default();
        reads.quota.set(10);
        reads.cooling.set(true);
        assert_eq!(batch(&reads, waited, |_| {}), Some(Refusal::CoolingDown));
        assert_eq!(
            (reads.usage_reads.get(), reads.cooldown_reads.get()),
            (1, 1)
        );
    }
}

#[test]
fn quota_crossed_while_waiting_is_refused() {
    let reads = Counting::default();
    reads.quota.set(10);
    let decision = batch(&reads, true, |reads| reads.used.set(10));
    assert_eq!(decision, Some(Refusal::QuotaReached));
    assert_eq!(
        (reads.usage_reads.get(), reads.cooldown_reads.get()),
        (2, 1)
    );
}

#[test]
fn block_set_while_waiting_is_refused() {
    let reads = Counting::default();
    reads.quota.set(10);
    let decision = batch(&reads, true, |reads| reads.cooling.set(true));
    assert_eq!(decision, Some(Refusal::CoolingDown));
    assert_eq!(
        (reads.usage_reads.get(), reads.cooldown_reads.get()),
        (2, 2)
    );
}

#[test]
fn provider_without_a_quota_never_reads_usage() {
    let reads = Counting::default();
    assert_eq!(block_on(quota(&reads, false)).unwrap(), None);
    assert_eq!(block_on(recheck(&reads, false, true)).unwrap(), None);
    assert_eq!(reads.usage_reads.get(), 0);
    assert_eq!(reads.cooldown_reads.get(), 1);
}
