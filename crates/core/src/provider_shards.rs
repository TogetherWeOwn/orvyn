//! Grouped lanes lease connections from the original provider object.

/// Objects per provider that grouped lanes may use besides the original one.
pub const MAX_SHARDS: u8 = 4;
/// Sockets one object can hold open at once.
pub const POOL: u16 = 4;
/// How long a lease is reused before the object asks again, which is also how long a
/// cooldown set elsewhere takes to reach it.
pub const LEASE_RENEW_MS: u64 = 5_000;

/// Spreads `share` concurrent lanes over up to `MAX_SHARDS` objects, never more than the
/// provider has connections. Returns the lane's 1-based object number and the number of
/// objects, or zeros when the lane stays on the original object.
pub fn plan(lane: u32, share: u32, cap: u8) -> (u8, u8) {
    let shards = share.min(u32::from(MAX_SHARDS)).min(u32::from(cap));
    if shards < 2 {
        return (0, 0);
    }
    ((lane % shards) as u8 + 1, shards as u8)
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

    pub fn holds(&self, shard: u8) -> bool {
        self.shards().iter().any(|(held, _)| *held == shard)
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

/// An object's last lease from the original object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Held {
    pub granted: u16,
    pub at: u64,
    pub wanted: u16,
}

impl Held {
    /// Whether the lease can serve a batch without asking again. A lease smaller than
    /// wanted is asked again every batch, so freed connections are picked up at once.
    pub fn fresh(&self, wanted: u16, now: u64) -> bool {
        self.wanted == wanted
            && self.granted >= wanted
            && now.saturating_sub(self.at) < LEASE_RENEW_MS
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lanes_share_only_when_connections_or_objects_run_out() {
        let routes = |lanes, cap| {
            (0..lanes)
                .map(|lane| plan(lane, lanes, cap))
                .collect::<Vec<_>>()
        };
        assert_eq!(routes(1, 4), [(0, 0)]);
        assert_eq!(routes(3, 1), [(0, 0); 3]);
        assert_eq!(routes(3, 4), [(1, 3), (2, 3), (3, 3)]);
        assert_eq!(routes(3, 2), [(1, 2), (2, 2), (1, 2)]);
        assert_eq!(routes(5, 8), [(1, 4), (2, 4), (3, 4), (4, 4), (1, 4)]);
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

    #[test]
    fn only_a_recent_full_grant_for_the_same_share_can_be_reused() {
        let held = Held {
            granted: 2,
            at: 100,
            wanted: 2,
        };
        assert!(held.fresh(2, 100 + LEASE_RENEW_MS - 1));
        assert!(!held.fresh(2, 100 + LEASE_RENEW_MS));
        assert!(!held.fresh(1, 100));
        assert!(!Held { granted: 1, ..held }.fresh(2, 100));
    }
}
