//! Per-lane provider objects.
//!
//! One provider object is one isolate: its sockets, TLS, SOCKS5 relay and yEnc decoding all
//! run on one thread, so every download lane that reads through it shares that thread. A
//! grouped download gives each lane its own object instead. The original object (shard 0)
//! stays the authority for the provider: it owns the cooldowns and hands the other objects
//! their connections as short leases, so the provider's connection cap holds across all of
//! them.

/// Objects per provider that grouped lanes may use besides the original one.
pub(super) const MAX_SHARDS: u8 = 4;
/// Sockets one object can hold open at once.
pub(super) const POOL: u16 = 4;
/// How long a lease holds connections that were not renewed.
pub(super) const LEASE_TTL_MS: u64 = 30_000;
/// How long a lease is reused before the object asks again, which is also how long a
/// cooldown set elsewhere takes to reach it.
pub(super) const LEASE_RENEW_MS: u64 = 5_000;

/// The object one lane reads through.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Plan {
    /// 1-based object number; 0 is the original object.
    pub shard: u8,
    pub shards: u8,
    /// Lanes that read through this object.
    pub lanes: u32,
}

/// Spreads `share` concurrent lanes over up to `MAX_SHARDS` objects, never more than the
/// provider has connections. `None` keeps the lane on the original object.
pub(super) fn plan(lane: u32, share: u32, cap: u8) -> Option<Plan> {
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
pub(super) fn wanted(cap: u8, shards: u8, shard: u8) -> u16 {
    let shards = shards.max(1);
    let index = shard.saturating_sub(1);
    let split = cap / shards + u8::from(index < cap % shards);
    u16::from(split).min(POOL)
}

/// Connections the other objects hold, kept by the original object.
#[derive(Default)]
pub(super) struct Leases {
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
pub(super) struct Held {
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
