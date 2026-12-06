#[path = "../src/download/shards.rs"]
#[allow(dead_code)]
mod shards;

use shards::{plan, wanted, Held, Leases, Plan, LEASE_RENEW_MS, LEASE_TTL_MS, MAX_SHARDS, POOL};

#[test]
fn lanes_spread_over_separate_objects() {
    let plans: Vec<Plan> = (0..3).map(|lane| plan(lane, 3, 4).unwrap()).collect();
    let shards: Vec<u8> = plans.iter().map(|plan| plan.shard).collect();
    assert_eq!(shards, [1, 2, 3]);
    assert!(plans.iter().all(|plan| plan.shards == 3 && plan.lanes == 1));
}

#[test]
fn extra_lanes_share_objects_and_count_per_object() {
    // Six lanes over four objects: two objects carry two lanes.
    let plans: Vec<Plan> = (0..6).map(|lane| plan(lane, 6, 20).unwrap()).collect();
    assert!(plans.iter().all(|plan| plan.shards == MAX_SHARDS));
    let mut carried = [0u32; MAX_SHARDS as usize];
    for plan in &plans {
        carried[usize::from(plan.shard) - 1] += 1;
    }
    assert_eq!(carried, [2, 2, 1, 1]);
    for plan in &plans {
        assert_eq!(plan.lanes, carried[usize::from(plan.shard) - 1]);
    }
}

#[test]
fn a_lane_keeps_its_object_across_calls() {
    for lane in 0..8 {
        assert_eq!(plan(lane, 3, 4), plan(lane, 3, 4));
    }
}

#[test]
fn one_lane_or_one_connection_stays_on_the_original_object() {
    assert_eq!(plan(0, 1, 20), None);
    assert_eq!(plan(0, 0, 20), None);
    assert_eq!(plan(0, 3, 1), None);
    assert_eq!(plan(2, 3, 0), None);
}

#[test]
fn objects_never_outnumber_the_connections() {
    let two = plan(0, 3, 2).unwrap();
    assert_eq!(two.shards, 2);
    let lanes: u32 = (0..2).map(|shard| plan(shard, 3, 2).unwrap().lanes).sum();
    assert_eq!(lanes, 3);
}

#[test]
fn the_cap_is_split_across_objects() {
    assert_eq!(
        (1..=3).map(|shard| wanted(4, 3, shard)).collect::<Vec<_>>(),
        [2, 1, 1]
    );
    assert_eq!(
        (1..=3).map(|shard| wanted(3, 3, shard)).collect::<Vec<_>>(),
        [1, 1, 1]
    );
    assert_eq!(
        (1..=2).map(|shard| wanted(2, 2, shard)).collect::<Vec<_>>(),
        [1, 1]
    );
    for cap in 1..=40u8 {
        for shards in 1..=MAX_SHARDS {
            let total: u16 = (1..=shards).map(|shard| wanted(cap, shards, shard)).sum();
            assert!(total <= u16::from(cap), "{cap} over {shards}");
            assert!(
                total == u16::from(cap)
                    || (1..=shards).any(|shard| wanted(cap, shards, shard) == POOL),
                "{cap} over {shards} leaves connections idle"
            );
        }
    }
}

#[test]
fn an_object_wants_no_more_than_its_sockets_hold() {
    assert_eq!(wanted(20, 2, 1), POOL);
    assert_eq!(wanted(20, 4, 4), POOL);
}

#[test]
fn leases_never_exceed_the_cap() {
    let mut leases = Leases::default();
    let now = 1_000;
    assert_eq!(leases.grant(1, 2, 4, 0, now), 2);
    assert_eq!(leases.grant(2, 1, 4, 0, now), 1);
    assert_eq!(leases.grant(3, 1, 4, 0, now), 1);
    assert_eq!(leases.total(now), 4);
    // The cap is used up: another object waits.
    assert_eq!(leases.grant(4, 1, 4, 0, now), 0);
    assert_eq!(leases.total(now), 4);
}

#[test]
fn the_original_objects_own_sockets_count_against_the_cap() {
    let mut leases = Leases::default();
    assert_eq!(leases.grant(1, 2, 4, 3, 0), 1);
    assert_eq!(leases.grant(2, 2, 4, 3, 0), 0);
    assert_eq!(leases.total(0), 1);
}

#[test]
fn renewing_replaces_the_objects_earlier_lease() {
    let mut leases = Leases::default();
    assert_eq!(leases.grant(1, 2, 4, 0, 0), 2);
    assert_eq!(leases.grant(2, 2, 4, 0, 0), 2);
    // Object 1 asks again for the same two; its own lease is not counted against it.
    assert_eq!(leases.grant(1, 2, 4, 0, 1_000), 2);
    assert_eq!(leases.total(1_000), 4);
}

#[test]
fn a_cooling_provider_releases_the_lease() {
    let mut leases = Leases::default();
    assert_eq!(leases.grant(1, 2, 4, 0, 0), 2);
    assert_eq!(leases.grant(1, 0, 4, 0, 10), 0);
    assert_eq!(leases.total(10), 0);
    assert!(leases.shards(10).is_empty());
}

#[test]
fn a_lease_that_is_not_renewed_expires() {
    let mut leases = Leases::default();
    assert_eq!(leases.grant(1, 2, 4, 0, 0), 2);
    assert_eq!(leases.total(LEASE_TTL_MS - 1), 2);
    assert_eq!(leases.shards(LEASE_TTL_MS - 1), [1]);
    assert_eq!(leases.total(LEASE_TTL_MS), 0);
    assert!(leases.shards(LEASE_TTL_MS).is_empty());
    // Its connections go to another object.
    assert_eq!(leases.grant(2, 4, 4, 0, LEASE_TTL_MS), 4);
}

#[test]
fn a_lowered_cap_shrinks_the_next_grant() {
    let mut leases = Leases::default();
    assert_eq!(leases.grant(1, 2, 4, 0, 0), 2);
    assert_eq!(leases.grant(2, 2, 4, 0, 0), 2);
    // The cap drops to two: object 1 renews and keeps what its neighbour leaves.
    assert_eq!(leases.grant(1, 1, 2, 0, 1_000), 0);
    assert_eq!(leases.grant(2, 1, 2, 0, 1_000), 1);
}

#[test]
fn shards_lists_the_objects_to_tell_of_a_command() {
    let mut leases = Leases::default();
    leases.grant(3, 1, 8, 0, 0);
    leases.grant(1, 1, 8, 0, 0);
    assert_eq!(leases.shards(0), [1, 3]);
}

#[test]
fn a_fresh_lease_is_reused_until_it_is_old_or_short() {
    let held = Held {
        granted: 2,
        at: 1_000,
        wanted: 2,
    };
    assert!(held.fresh(2, 1_000));
    assert!(held.fresh(2, 1_000 + LEASE_RENEW_MS - 1));
    assert!(!held.fresh(2, 1_000 + LEASE_RENEW_MS));
    // The wanted share changed.
    assert!(!held.fresh(1, 1_000));
    let short = Held {
        granted: 1,
        at: 1_000,
        wanted: 2,
    };
    assert!(!short.fresh(2, 1_000));
}

// A lease is renewed at least twice before it expires.
const _: () = assert!(LEASE_RENEW_MS * 2 <= LEASE_TTL_MS);
