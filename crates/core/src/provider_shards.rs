//! Grouped lanes lease connections from the original provider object.

/// Objects per provider that grouped lanes may use besides the original one.
pub const MAX_SHARDS: u8 = 4;
/// Sockets one object can hold open at once.
pub const POOL: u16 = 4;
/// How long a lease holds connections that were not renewed.
pub const LEASE_TTL_MS: u64 = 30_000;
/// How long a lease is reused before the object asks again, which is also how long a
/// cooldown set elsewhere takes to reach it.
pub const LEASE_RENEW_MS: u64 = 5_000;

/// The object one lane reads through.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Plan {
    /// 1-based object number; 0 is the original object.
    pub shard: u8,
    pub shards: u8,
    /// Lanes that read through this object.
    pub lanes: u32,
}

/// Spreads `share` concurrent lanes over up to `MAX_SHARDS` objects, never more than the
/// provider has connections. `None` keeps the lane on the original object.
pub fn plan(lane: u32, share: u32, cap: u8) -> Option<Plan> {
    let shards = share.min(u32::from(MAX_SHARDS)).min(u32::from(cap));
    if shards < 2 {
        return None;
    }
    let index = lane % shards;
    Some(Plan {
        shard: u8::try_from(index + 1).ok()?,
        shards: u8::try_from(shards).ok()?,
        lanes: share.saturating_sub(index).div_ceil(shards),
    })
}

/// The provider's connections an object may use: the cap split across the objects, as far as
/// one object's sockets reach.
pub fn wanted(cap: u8, shards: u8, shard: u8) -> u16 {
    let shards = shards.max(1);
    let index = shard.saturating_sub(1);
    let split = cap / shards + u8::from(index < cap % shards);
    u16::from(split).min(POOL)
}

/// Connections the other objects hold, kept by the original object.
#[derive(Default)]
pub struct Leases {
    /// Connections and expiry of each object's lease, by object number less one.
    held: [(u16, u64); MAX_SHARDS as usize],
}

impl Leases {
    fn live(&self, now: u64) -> impl Iterator<Item = (u8, u16)> + '_ {
        (1..=MAX_SHARDS)
            .zip(self.held)
            .filter(move |(_, (_, until))| *until > now)
            .map(|(shard, (count, _))| (shard, count))
    }

    /// Everything leased out now.
    pub fn total(&self, now: u64) -> u16 {
        self.live(now).map(|(_, count)| count).sum()
    }

    /// The objects that hold a lease now.
    pub fn shards(&self, now: u64) -> Vec<u8> {
        self.live(now).map(|(shard, _)| shard).collect()
    }

    /// Grants `shard` up to `wanted` connections of what the provider's `cap` leaves after
    /// the original object's own sockets and the other leases. The grant replaces the
    /// shard's previous one and expires after `LEASE_TTL_MS`.
    pub fn grant(&mut self, shard: u8, wanted: u16, cap: u8, own: usize, now: u64) -> u16 {
        let Some(index) = usize::from(shard)
            .checked_sub(1)
            .filter(|&i| i < self.held.len())
        else {
            return 0;
        };
        let others: u16 = self
            .live(now)
            .filter(|(other, _)| *other != shard)
            .map(|(_, count)| count)
            .sum();
        let free = u16::from(cap)
            .saturating_sub(u16::try_from(own).unwrap_or(u16::MAX))
            .saturating_sub(others);
        let granted = wanted.min(free);
        self.held[index] = if granted == 0 {
            (0, 0)
        } else {
            (granted, now + LEASE_TTL_MS)
        };
        granted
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

    const _: () = assert!(LEASE_RENEW_MS * 2 <= LEASE_TTL_MS);

    #[test]
    fn lanes_share_only_when_connections_or_objects_run_out() {
        let routes = |lanes, cap| {
            (0..lanes)
                .filter_map(|lane| plan(lane, lanes, cap))
                .map(|p| (p.shard, p.shards, p.lanes))
                .collect::<Vec<_>>()
        };
        assert!(routes(1, 4).is_empty());
        assert!(routes(3, 1).is_empty());
        assert_eq!(routes(3, 4), [(1, 3, 1), (2, 3, 1), (3, 3, 1)]);
        assert_eq!(routes(3, 2), [(1, 2, 2), (2, 2, 1), (1, 2, 2)]);
        assert_eq!(
            routes(5, 8),
            [(1, 4, 2), (2, 4, 1), (3, 4, 1), (4, 4, 1), (1, 4, 2)]
        );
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
        assert_eq!(leases.grant(1, 2, 4, 1, 0), 2);
        assert_eq!(leases.grant(2, 2, 4, 1, 0), 1);
        assert_eq!(leases.grant(3, 1, 4, 1, 0), 0);
        assert_eq!(leases.grant(1, 2, 4, 1, 100), 2);
        assert_eq!(leases.total(100), 3);
    }

    #[test]
    fn lowering_the_cap_reclaims_connections_on_renewal() {
        let mut leases = Leases::default();
        assert_eq!(leases.grant(1, 2, 4, 0, 0), 2);
        assert_eq!(leases.grant(2, 2, 4, 0, 0), 2);
        assert_eq!(leases.grant(1, 1, 2, 0, 100), 0);
        assert_eq!(leases.grant(2, 1, 2, 0, 100), 1);
        assert_eq!(leases.shards(100), [2]);
    }

    #[test]
    fn released_and_expired_leases_free_capacity_and_stop_receiving_commands() {
        let mut leases = Leases::default();
        leases.grant(1, 2, 4, 0, 0);
        leases.grant(3, 2, 4, 0, 0);
        assert_eq!(leases.shards(0), [1, 3]);
        leases.grant(1, 0, 4, 0, 10);
        assert_eq!(leases.shards(LEASE_TTL_MS - 1), [3]);
        assert_eq!(leases.total(LEASE_TTL_MS - 1), 2);
        assert!(leases.shards(LEASE_TTL_MS).is_empty());
        assert_eq!(leases.grant(2, 4, 4, 0, LEASE_TTL_MS), 4);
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
