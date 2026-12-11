pub(super) fn slots(sizes: impl IntoIterator<Item = u64>, lanes: usize) -> Vec<usize> {
    let mut queued = vec![0u64; lanes];
    sizes
        .into_iter()
        .map(|size| {
            let (slot, bytes) = queued
                .iter_mut()
                .enumerate()
                .min_by_key(|(_, bytes)| **bytes)
                .expect("at least one download lane");
            *bytes = bytes.saturating_add(size.max(1));
            slot
        })
        .collect()
}

pub(super) struct Lane {
    pub missing: usize,
    pub unfinished: bool,
    pub damaged: bool,
}

#[derive(Clone, Copy, Default)]
pub(super) struct Order {
    missing: usize,
    stopped: bool,
}

impl Order {
    pub(super) fn stopped(self) -> bool {
        self.stopped
    }

    pub(super) fn admit(&mut self, lane: Option<Lane>, allowance: usize) -> bool {
        let Some(lane) = lane.filter(|_| !self.stopped) else {
            self.stopped = true;
            return false;
        };
        self.missing += lane.missing;
        let counts = self.missing <= allowance && !lane.unfinished;
        self.stopped = !counts || lane.damaged;
        counts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_files_do_not_take_the_place_of_large_volumes() {
        let volumes = [1, 200, 200, 200, 200, 1, 200, 200, 200, 200];
        let schedule = slots(volumes, 4);
        let mut large = [0; 4];
        for (size, slot) in volumes.into_iter().zip(schedule) {
            large[slot] += usize::from(size == 200);
        }
        assert_eq!(large, [2; 4]);
    }

    #[test]
    fn replay_keeps_slots_for_the_same_file_order() {
        let sizes = [8, 6, 1, 5, 1, 2, 4, 3];
        let before_retry = slots(sizes, 3);
        assert_eq!(before_retry, [0, 1, 2, 2, 1, 2, 1, 0]);
        assert_eq!(slots(sizes, 3)[4..], before_retry[4..]);
    }
}
