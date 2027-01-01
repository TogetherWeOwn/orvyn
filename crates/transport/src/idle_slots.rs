use std::cell::Cell;
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Poll, Waker};

use tokio::sync::Mutex;

#[derive(Default)]
struct Pool {
    used: Cell<usize>,
    turn: Mutex<()>,
    released: Cell<Option<Waker>>,
}

// Only the lane holding the FIFO lock can wait for a close. Clear its waker
// before releasing the lock, including on cancellation or deadline expiry.
struct Waiter<'a>(&'a Cell<Option<Waker>>);

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.0.set(None);
    }
}

pub(crate) struct Permit(Rc<Pool>);

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.used.set(self.0.used.get() - 1);
        if let Some(waiter) = self.0.released.take() {
            waiter.wake();
        }
    }
}

/// Each lane keeps its reservation across the asynchronous settings check.
#[derive(Default)]
pub(crate) struct Slots {
    pool: Rc<Pool>,
    reserved: Cell<Option<Permit>>,
}

impl Slots {
    pub fn lane(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            reserved: Cell::default(),
        }
    }

    pub fn occupancy(&self) -> usize {
        self.pool.used.get()
    }

    fn take_free(&self, cap: usize) -> Option<Permit> {
        let used = self.occupancy();
        if used >= cap {
            return None;
        }
        self.pool.used.set(used + 1);
        Some(Permit(self.pool.clone()))
    }

    pub fn acquire(&self, cap: usize) -> Option<Permit> {
        self.reserved.take().or_else(|| {
            let _turn = self.pool.turn.try_lock().ok()?;
            self.take_free(cap)
        })
    }

    async fn reserve(&self, cap: usize) {
        if let Some(permit) = self.reserved.take() {
            self.reserved.set(Some(permit));
            return;
        }
        // This pool is isolate-local. No other lane can close between checking
        // occupancy and registering this waker in the same poll.
        let _turn = self.pool.turn.lock().await;
        let waiter = Waiter(&self.pool.released);
        poll_fn(|cx| {
            if let Some(permit) = self.reserved.take().or_else(|| self.take_free(cap)) {
                self.reserved.set(Some(permit));
                Poll::Ready(())
            } else {
                waiter.0.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
        .await
    }

    /// Keep the same queue position across cancellation polls. A ready first
    /// poll needs no settings recheck, even when the wait budget has expired.
    pub async fn wait<F: Future<Output = ()>>(
        &self,
        cap: usize,
        deadline: u64,
        halted: &dyn Fn() -> bool,
        now: impl Fn() -> u64,
        delay: impl Fn(u64) -> F,
    ) -> bool {
        let mut reserve = pin!(self.reserve(cap));
        let mut waited = false;
        loop {
            let remaining = deadline.saturating_sub(now());
            let mut timer = pin!(async { delay(remaining).await });
            if poll_fn(|cx| {
                if halted()
                    || (waited && now() >= deadline)
                    || reserve.as_mut().poll(cx).is_ready()
                    || remaining == 0
                {
                    return std::task::Poll::Ready(true);
                }
                waited = true;
                timer.as_mut().poll(cx).map(|()| false)
            })
            .await
            {
                return waited;
            }
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};

    #[derive(Default)]
    struct Signal(AtomicBool);

    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    struct MockSocket {
        permit: Option<Permit>,
        close_at: u64,
    }

    impl MockSocket {
        fn tick(&mut self, now: u64) {
            if now >= self.close_at {
                self.permit.take();
            }
        }
    }

    fn wait<'a>(lane: &'a Slots, clock: &'a Cell<u64>) -> impl Future<Output = bool> + 'a {
        lane.wait(
            2,
            50,
            &|| false,
            move || clock.get(),
            move |_| {
                let at = clock.get() + 5;
                poll_fn(move |_| {
                    if clock.get() >= at {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
            },
        )
    }

    #[test]
    fn two_delayed_closes_reserve_one_slot_each_through_settings_checks() {
        let pool = Slots::default();
        let [mut x, mut y] = [10, 20].map(|close_at| MockSocket {
            permit: Some(pool.acquire(2).expect("socket")),
            close_at,
        });
        let (a, b) = (pool.lane(), pool.lane());
        let clock = Cell::new(0);
        let mut first = pin!(wait(&a, &clock));
        let mut second = pin!(wait(&b, &clock));
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(signal.clone());
        let cx = &mut Context::from_waker(&waker);
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(second.as_mut().poll(cx).is_pending());
        clock.set(5);
        x.tick(clock.get());
        assert!(first.as_mut().poll(cx).is_pending());
        assert_eq!(pool.occupancy(), 2);
        signal.0.store(false, Ordering::Relaxed);
        clock.set(10);
        x.tick(clock.get());
        assert!(signal.0.load(Ordering::Relaxed));
        assert!(pool.acquire(2).is_none());
        assert!(second.as_mut().poll(cx).is_pending());
        assert_eq!(first.as_mut().poll(cx), Poll::Ready(true));
        assert!(second.as_mut().poll(cx).is_pending());
        assert_eq!(pin!(wait(&a, &clock)).poll(cx), Poll::Ready(false));
        clock.set(20);
        y.tick(clock.get());
        assert_eq!(second.as_mut().poll(cx), Poll::Ready(true));
        assert!(pool.acquire(2).is_none());
        let two = b.acquire(2).expect("second reservation");
        let one = a.acquire(2).expect("first reservation");
        assert!(a.acquire(2).is_none());
        drop((one, two));
        assert_eq!(pool.occupancy(), 0);
    }

    #[test]
    fn both_closes_before_repoll_wake_both_lanes_in_order() {
        let pool = Slots::default();
        let sockets = [(); 2].map(|()| pool.acquire(2).expect("socket"));
        let (a, b) = (pool.lane(), pool.lane());
        let clock = Cell::new(0);
        let mut first = pin!(wait(&a, &clock));
        let mut second = pin!(wait(&b, &clock));
        let cx = &mut Context::from_waker(Waker::noop());
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(signal.clone());
        let next = &mut Context::from_waker(&waker);
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(second.as_mut().poll(next).is_pending());
        drop(sockets);
        assert!(second.as_mut().poll(next).is_pending());
        assert_eq!(first.as_mut().poll(cx), Poll::Ready(true));
        assert!(signal.0.load(Ordering::Relaxed));
        assert_eq!(second.as_mut().poll(next), Poll::Ready(true));
        assert_eq!(pool.occupancy(), 2);
    }

    #[test]
    fn early_return_releases_reservation_and_wakes_next_lane() {
        let pool = Slots::default();
        let socket = pool.acquire(2).expect("socket");
        let clock = Cell::new(0);
        let next = pool.lane();
        let mut waiting = pin!(wait(&next, &clock));
        let cx = &mut Context::from_waker(Waker::noop());
        let closing = pool.acquire(2).expect("closing");
        let check_settings = || {
            let abandoned = pool.lane();
            let mut first = pin!(wait(&abandoned, &clock));
            assert!(first.as_mut().poll(cx).is_pending());
            drop(closing);
            assert_eq!(first.as_mut().poll(cx), Poll::Ready(true));
            assert!(waiting.as_mut().poll(cx).is_pending());
            Err::<(), _>("job stopped")
        };
        assert!(check_settings().is_err());
        assert_eq!(waiting.as_mut().poll(cx), Poll::Ready(true));
        drop(socket);
        drop(next.acquire(2).expect("survivor"));
        assert_eq!(pool.occupancy(), 0);
    }

    #[test]
    fn cancelled_head_drops_its_waker_before_the_next_lane_waits() {
        let pool = Slots::default();
        let first = pool.lane();
        let second = pool.lane();
        let sockets = [(); 2].map(|()| pool.acquire(2).expect("socket"));
        let clock = Cell::new(0);
        let cancelled = Arc::new(Signal::default());
        let next = Arc::new(Signal::default());
        let mut waiting = pin!(wait(&second, &clock));
        let next_waker = Waker::from(next.clone());
        let cx = &mut Context::from_waker(&next_waker);
        {
            let cancelled_waker = Waker::from(cancelled.clone());
            let mut head = pin!(wait(&first, &clock));
            assert!(head
                .as_mut()
                .poll(&mut Context::from_waker(&cancelled_waker))
                .is_pending());
            assert!(waiting.as_mut().poll(cx).is_pending());
        }
        assert_eq!(Arc::strong_count(&cancelled), 1);
        assert!(next.0.swap(false, Ordering::Relaxed));
        assert!(waiting.as_mut().poll(cx).is_pending());
        drop(sockets);
        assert!(next.0.load(Ordering::Relaxed));
        assert!(!cancelled.0.load(Ordering::Relaxed));
        assert_eq!(waiting.as_mut().poll(cx), Poll::Ready(true));
        drop(second.acquire(2).expect("the next lane can open"));
        assert_eq!(pool.occupancy(), 0);
    }

    #[test]
    fn cancelled_head_and_expired_wait_leave_no_claim() {
        let pool = Slots::default();
        let socket = pool.acquire(2).expect("socket");
        let (a, b) = (pool.lane(), pool.lane());
        let clock = Cell::new(0);
        let cx = &mut Context::from_waker(Waker::noop());
        let mut second = pin!(wait(&b, &clock));
        {
            let mut first =
                pin!(a.wait(1, 50, &|| false, || clock.get(), |_| std::future::pending()));
            assert!(first.as_mut().poll(cx).is_pending());
            assert!(second.as_mut().poll(cx).is_pending());
        }
        assert_eq!(second.as_mut().poll(cx), Poll::Ready(true));
        let mut expired = pin!(wait(&a, &clock));
        assert!(expired.as_mut().poll(cx).is_pending());
        clock.set(50);
        assert_eq!(expired.as_mut().poll(cx), Poll::Ready(true));
        drop(socket);
        assert!(pool.acquire(2).is_some());
    }
}
