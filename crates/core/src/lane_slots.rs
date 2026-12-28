use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum ClaimState {
    Waiting,
    Granted,
}

pub struct Claim {
    count: Cell<usize>,
    alive_until: Rc<Cell<u64>>,
    state: Cell<ClaimState>,
}

impl Claim {
    pub fn release(&self, count: usize) {
        self.count.set(self.count.get().saturating_sub(count));
    }
}

/// Slots that the download lanes of one isolate share, in the order they were asked for.
///
/// An aborted Durable Object is never polled or dropped again, so its claims stay listed. They
/// count only while the lane that made them keeps moving `alive_until` ahead.
pub struct Slots {
    limit: usize,
    claims: RefCell<Vec<Rc<Claim>>>,
}

impl Slots {
    pub const fn new(limit: usize) -> Self {
        Self {
            limit,
            claims: RefCell::new(Vec::new()),
        }
    }

    pub fn claim(&self, count: usize, alive_until: Rc<Cell<u64>>) -> Rc<Claim> {
        let claim = Rc::new(Claim {
            count: Cell::new(count),
            alive_until,
            state: Cell::new(ClaimState::Waiting),
        });
        self.claims.borrow_mut().push(claim.clone());
        claim
    }

    pub fn granted(&self, claim: &Rc<Claim>, now: u64) -> bool {
        let mut claims = self.claims.borrow_mut();
        claims.retain(|other| Rc::strong_count(other) > 1);
        if claim.alive_until.get() <= now {
            return false;
        }
        let Some(position) = claims.iter().position(|other| Rc::ptr_eq(other, claim)) else {
            return false;
        };
        if claim.state.get() == ClaimState::Granted {
            return true;
        }
        let Some(mut remaining) = self.limit.checked_sub(claim.count.get()) else {
            return false;
        };
        for (index, other) in claims.iter().enumerate() {
            if index == position
                || (index > position && other.state.get() != ClaimState::Granted)
                || other.alive_until.get() <= now
                || other.count.get() > self.limit
            {
                continue;
            }
            let Some(next) = remaining.checked_sub(other.count.get()) else {
                return false;
            };
            remaining = next;
        }
        claim.state.set(ClaimState::Granted);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lane_that_stopped_running_no_longer_holds_or_waits_for_slots() {
        let slots = Slots::new(12);
        let (aborted, live) = (Rc::new(Cell::new(30)), Rc::new(Cell::new(30)));
        let held = slots.claim(8, aborted.clone());
        let queued = slots.claim(8, aborted);
        let first = slots.claim(8, live.clone());
        let second = slots.claim(8, live.clone());
        assert!(slots.granted(&held, 20));
        assert!(!slots.granted(&queued, 20) && !slots.granted(&first, 20));

        live.set(60);
        assert!(slots.granted(&first, 40));
        assert!(!slots.granted(&second, 40));
        first.release(4);
        assert!(slots.granted(&second, 40));
        let third = slots.claim(8, live);
        assert!(!slots.granted(&third, 40));
        drop(first);
        drop(second);
        assert!(slots.granted(&third, 40));
    }
}
