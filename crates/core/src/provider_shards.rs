//! Grouped lanes read through several provider objects, which lease their connections from the
//! original one.

use std::ops::Range;

/// Objects per provider that grouped lanes may use besides the original one.
pub const MAX_SHARDS: u8 = 4;
/// Sockets one object can hold open at once.
pub const POOL: u16 = 4;
/// How long a lease is reused before the object asks again, which is also how long a
/// cooldown set elsewhere takes to reach it.
pub const LEASE_MS: u64 = 1_000;

/// Minimum time between idle close alarms for one object.
pub const IDLE_CLOSE_MS: u64 = 6_000;

/// The alarm times used to close idle connections in groups.
pub fn idle_close_tick(expires: u64) -> u64 {
    expires
        .div_ceil(IDLE_CLOSE_MS)
        .saturating_mul(IDLE_CLOSE_MS)
}

/// The objects that read for `share` concurrent lanes, or zero when the original object reads
/// alone. Each has a connection, and one is left for the original object.
pub fn count(share: u32, cap: u8) -> u8 {
    let shards = share
        .min(u32::from(MAX_SHARDS))
        .min(u32::from(cap.saturating_sub(1)));
    if shards < 2 {
        0
    } else {
        shards as u8
    }
}

/// The part of a batch that each object reads, in proportion to its connections. Without other
/// objects the original one, number zero, reads it all.
pub fn split(articles: usize, cap: u8, shards: u8) -> impl Iterator<Item = (u8, Range<usize>)> {
    let part = move |shard| usize::from(wanted(cap, shards, shard));
    let objects = shards.min(1)..=shards;
    let total = objects.clone().map(part).sum::<usize>().max(1);
    let (mut start, mut connections) = (0, 0);
    objects.filter_map(move |shard| {
        connections += part(shard);
        let from = start;
        start = (articles * connections).div_ceil(total);
        (from != start).then_some((shard, from..start))
    })
}

/// The object that tries a part again after `shard` failed.
pub fn next(shard: u8, shards: u8) -> u8 {
    shard % shards.max(1) + shards.min(1)
}

/// The provider's connections an object may use: the cap split across the objects, as far as
/// one object's sockets reach.
pub fn wanted(cap: u8, shards: u8, shard: u8) -> u16 {
    let shards = shards.max(1);
    let index = shard.saturating_sub(1);
    let split = cap / shards + u8::from(index < cap % shards);
    u16::from(split).min(POOL)
}

/// Connections the other objects hold, kept by the original object. A lease has no expiry:
/// sockets can outlive any clock, so it ends only when its object says it holds none.
#[derive(Default)]
pub struct Leases {
    /// Connections and serial number of each object's lease, by object number less one.
    held: [(u16, u32); MAX_SHARDS as usize],
}

impl Leases {
    /// The ledger as an earlier run of the original object saved its `counts`.
    pub fn restore(counts: u64) -> Self {
        let [first, second, third, fourth, ..] = counts.to_le_bytes();
        Self {
            held: [first, second, third, fourth].map(|count| (u16::from(count), 0)),
        }
    }

    /// The leased connections, one byte for each object.
    pub fn counts(&self) -> u64 {
        self.held
            .iter()
            .rev()
            .fold(0, |all, (count, _)| all << 8 | u64::from(*count))
    }

    /// Everything leased out now.
    pub fn total(&self) -> u16 {
        self.held.iter().map(|(count, _)| count).sum()
    }

    /// The objects that hold a lease now, with the serial `release` needs.
    pub fn shards(&self) -> Vec<(u8, u32)> {
        (1..=MAX_SHARDS)
            .zip(self.held)
            .filter(|(_, (count, _))| *count != 0)
            .map(|(shard, (_, serial))| (shard, serial))
            .collect()
    }

    /// Grants `shard` up to `wanted` connections of what the provider's `cap` leaves after
    /// the original object's `own` and the other leases. The grant replaces the shard's
    /// previous one, but the ledger keeps counting the sockets it is still `holding`.
    pub fn grant(&mut self, shard: u8, wanted: u16, holding: u16, cap: u8, own: usize) -> u16 {
        let total = self.total();
        let Some((count, serial)) = usize::from(shard)
            .checked_sub(1)
            .and_then(|index| self.held.get_mut(index))
        else {
            return 0;
        };
        let free = u16::from(cap)
            .saturating_sub(u16::try_from(own).unwrap_or(u16::MAX))
            .saturating_sub(total - *count);
        let granted = wanted.min(free);
        *count = granted.max(holding.min(POOL));
        *serial = serial.wrapping_add(1);
        granted
    }

    /// Ends the lease `shard` gave back, unless it was granted another one meanwhile.
    pub fn release(&mut self, shard: u8, serial: u32) {
        if let Some(held) = usize::from(shard)
            .checked_sub(1)
            .and_then(|index| self.held.get_mut(index))
            .filter(|held| held.1 == serial)
        {
            held.0 = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_close_ticks_coalesce_staggered_expiries() {
        let expiries = (0..16).map(|batch| 5_000 + batch * 4_000);
        let mut alarms = Vec::new();
        for expires in expiries {
            let at = idle_close_tick(expires);
            assert!((expires..expires + 6_000).contains(&at));
            if alarms.last() != Some(&at) {
                alarms.push(at);
            }
        }
        assert_eq!(
            alarms,
            (1..=11).map(|tick| tick * 6_000).collect::<Vec<_>>()
        );
        assert!(alarms
            .windows(11)
            .all(|minute| minute[10] - minute[0] >= 60_000));
        assert_eq!(idle_close_tick(6_000), 6_000);
        assert_eq!(idle_close_tick(6_001), 12_000);
    }

    #[test]
    fn lanes_use_other_objects_only_when_a_connection_is_left_for_the_original() {
        assert_eq!([1, 2, 3, 5].map(|lanes| count(lanes, 4)), [0, 2, 3, 3]);
        assert_eq!([1, 2, 3, 40].map(|cap| count(5, cap)), [0, 0, 2, 4]);
    }

    #[test]
    fn a_failed_part_goes_to_another_object() {
        assert_eq!([1, 2, 3].map(|shard| next(shard, 3)), [2, 3, 1]);
        assert_eq!(next(0, 0), 0);
    }

    #[test]
    fn a_batch_is_split_by_connections() {
        let parts = |articles, cap, shards| split(articles, cap, shards).collect::<Vec<_>>();
        assert_eq!(parts(16, 4, 3), [(1, 0..8), (2, 8..12), (3, 12..16)]);
        assert_eq!(parts(1, 4, 3), [(1, 0..1)]);
        assert_eq!(parts(16, 1, 0), [(0, 0..16)]);
        for cap in 1..=40 {
            for articles in 1..=16 {
                let mut next = 0;
                for (_, part) in split(articles, cap, count(4, cap)) {
                    assert_eq!(part.start, next);
                    next = part.end;
                }
                assert_eq!(next, articles);
            }
        }
    }

    #[test]
    fn shares_use_available_connections_without_exceeding_socket_limits() {
        assert_eq!([1, 2, 3].map(|id| wanted(4, 3, id)), [2, 1, 1]);
        for cap in 1..=40 {
            for shards in 1..=MAX_SHARDS {
                let mut total = 0;
                for id in 1..=shards {
                    let share = wanted(cap, shards, id);
                    assert!(share <= POOL);
                    total += share;
                }
                assert_eq!(total, u16::from(cap).min(u16::from(shards) * POOL));
            }
        }
    }

    #[test]
    fn renewals_respect_other_leases_and_the_original_objects_sockets() {
        let mut leases = Leases::default();
        assert_eq!(leases.grant(1, 2, 0, 4, 1), 2);
        assert_eq!(leases.grant(2, 2, 0, 4, 1), 1);
        assert_eq!(leases.grant(3, 1, 0, 4, 1), 0);
        assert_eq!(leases.grant(1, 2, 0, 4, 1), 2);
        assert_eq!(leases.total(), 3);
    }

    #[test]
    fn lowering_the_cap_reclaims_connections_on_renewal() {
        let mut leases = Leases::default();
        assert_eq!(leases.grant(1, 2, 0, 4, 0), 2);
        assert_eq!(leases.grant(2, 2, 0, 4, 0), 2);
        assert_eq!(leases.grant(1, 1, 0, 2, 0), 0);
        assert_eq!(leases.grant(2, 1, 0, 2, 0), 1);
        assert_eq!(leases.shards(), [(2, 2)]);
    }

    #[test]
    fn sockets_a_smaller_grant_leaves_open_stay_counted() {
        let mut leases = Leases::default();
        assert_eq!(leases.grant(1, 2, 0, 4, 0), 2);
        assert_eq!(leases.grant(1, 0, 2, 4, 0), 0);
        assert_eq!(leases.grant(2, 4, 0, 4, 0), 2);
        assert_eq!(leases.grant(1, 0, 0, 4, 0), 0);
        assert_eq!(leases.grant(2, 4, 2, 4, 0), 4);
    }

    #[test]
    fn a_restarted_original_object_still_counts_the_leases() {
        let mut leases = Leases::default();
        leases.grant(1, 2, 0, 4, 0);
        leases.grant(2, 1, 0, 4, 0);
        let mut leases = Leases::restore(leases.counts());
        assert_eq!(leases.grant(3, 4, 0, 4, 0), 1);
        for (shard, serial) in leases.shards() {
            leases.release(shard, serial);
        }
        assert_eq!(leases.total(), 0);
    }

    #[test]
    fn a_late_release_does_not_end_a_newer_lease() {
        let mut leases = Leases::default();
        leases.grant(1, 2, 0, 4, 0);
        leases.grant(3, 2, 0, 4, 0);
        let held = leases.shards();
        assert_eq!(held, [(1, 1), (3, 1)]);
        leases.grant(1, 2, 0, 4, 0);
        for (shard, serial) in held {
            leases.release(shard, serial);
        }
        assert_eq!(leases.shards(), [(1, 2)]);
        assert_eq!(leases.grant(2, 4, 0, 4, 0), 2);
    }
}
