use std::{
    cell::Cell,
    collections::{HashMap, VecDeque},
    rc::Rc,
};

use nzb_core::lane_slots::{Claim, Slots};

const BASE_NOW: u64 = 1_000;
const TICK_MS: u64 = 10;
const LEASE_TICKS: u8 = 2;
const LEASE_MS: u64 = LEASE_TICKS as u64 * TICK_MS;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Phase {
    Idle,
    Waiting,
    Holding,
    AbandonedWaiting,
    AbandonedHolding,
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct LaneKey {
    phase: Phase,
    count: u8,
    ttl: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct StateKey<const N: usize> {
    lanes: [LaneKey; N],
    queue: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Op {
    Submit { lane: u8, count: u8 },
    Renew { lane: u8 },
    PollGrant { lane: u8 },
    PartialRelease { lane: u8 },
    FinishHolding { lane: u8 },
    CancelWaiting { lane: u8 },
    Abandon { lane: u8 },
    Tick,
}

trait SlotOracle {
    type Handle;

    fn new(limit: usize) -> Self;
    fn claim(&self, count: usize, alive_until: Rc<Cell<u64>>) -> Self::Handle;
    fn granted(&self, claim: &Self::Handle, now: u64) -> bool;
    fn release(claim: &Self::Handle, count: usize);
}

impl SlotOracle for Slots {
    type Handle = Rc<Claim>;

    fn new(limit: usize) -> Self {
        Slots::new(limit)
    }

    fn claim(&self, count: usize, alive_until: Rc<Cell<u64>>) -> Self::Handle {
        self.claim(count, alive_until)
    }

    fn granted(&self, claim: &Self::Handle, now: u64) -> bool {
        self.granted(claim, now)
    }

    fn release(claim: &Self::Handle, count: usize) {
        claim.release(count);
    }
}

struct NoExpiryClaim {
    count: Cell<usize>,
}

struct NoExpirySlots {
    limit: usize,
    claims: std::cell::RefCell<Vec<Rc<NoExpiryClaim>>>,
}

impl SlotOracle for NoExpirySlots {
    type Handle = Rc<NoExpiryClaim>;

    fn new(limit: usize) -> Self {
        Self {
            limit,
            claims: std::cell::RefCell::new(Vec::new()),
        }
    }

    fn claim(&self, count: usize, _alive_until: Rc<Cell<u64>>) -> Self::Handle {
        let claim = Rc::new(NoExpiryClaim {
            count: Cell::new(count),
        });
        self.claims.borrow_mut().push(claim.clone());
        claim
    }

    fn granted(&self, claim: &Self::Handle, _now: u64) -> bool {
        let mut claims = self.claims.borrow_mut();
        claims.retain(|other| Rc::strong_count(other) > 1);
        let ahead: usize = claims
            .iter()
            .take_while(|other| !Rc::ptr_eq(other, claim))
            .map(|other| other.count.get())
            .sum();
        ahead + claim.count.get() <= self.limit
    }

    fn release(claim: &Self::Handle, count: usize) {
        claim.count.set(claim.count.get().saturating_sub(count));
    }
}

struct Machine<S: SlotOracle, const N: usize> {
    limit: usize,
    now: u64,
    slots: S,
    phase: [Phase; N],
    count: [u8; N],
    alive_until: [Rc<Cell<u64>>; N],
    claims: [Option<S::Handle>; N],
    abandoned_leaks: Vec<S::Handle>,
    queue: Vec<u8>,
}

impl<S: SlotOracle, const N: usize> Machine<S, N> {
    fn new(limit: usize, initial_ttl: u8) -> Self {
        let now = BASE_NOW;
        let initial_alive = now + u64::from(initial_ttl) * TICK_MS;
        Self {
            limit,
            now,
            slots: S::new(limit),
            phase: [Phase::Idle; N],
            count: [0; N],
            alive_until: std::array::from_fn(|_| Rc::new(Cell::new(initial_alive))),
            claims: std::array::from_fn(|_| None),
            abandoned_leaks: Vec::new(),
            queue: Vec::new(),
        }
    }

    fn key(&self) -> StateKey<N> {
        let lanes = std::array::from_fn(|idx| {
            let phase = self.phase[idx];
            let ttl = if phase == Phase::Done {
                0
            } else {
                let rem = self.alive_until[idx].get().saturating_sub(self.now);
                u8::try_from(rem / TICK_MS).expect("ttl fits in u8")
            };
            LaneKey {
                phase,
                count: self.count[idx],
                ttl,
            }
        });
        let queue = self
            .queue
            .iter()
            .copied()
            .filter(|&lane| self.phase[usize::from(lane)] != Phase::Done)
            .collect();
        StateKey { lanes, queue }
    }

    fn active_held(&self) -> usize {
        (0..N)
            .filter(|&idx| self.phase[idx] == Phase::Holding)
            .map(|idx| usize::from(self.count[idx]))
            .sum()
    }

    fn step(&mut self, op: Op, check_safety: bool) -> Result<bool, String> {
        match op {
            Op::Submit { lane, count } => {
                let idx = usize::from(lane);
                assert_eq!(self.phase[idx], Phase::Idle);
                let handle = self
                    .slots
                    .claim(usize::from(count), self.alive_until[idx].clone());
                self.claims[idx] = Some(handle);
                self.phase[idx] = Phase::Waiting;
                self.count[idx] = count;
                self.queue.push(lane);
                Ok(true)
            }
            Op::Renew { lane } => {
                let idx = usize::from(lane);
                self.alive_until[idx].set(self.now + LEASE_MS);
                Ok(true)
            }
            Op::PollGrant { lane } => {
                let idx = usize::from(lane);
                assert_eq!(self.phase[idx], Phase::Waiting);
                let active_before = self.active_held();
                let handle = self.claims[idx].as_ref().expect("waiting lane owns claim");
                let granted = self.slots.granted(handle, self.now);
                if granted {
                    if check_safety {
                        if self.alive_until[idx].get() <= self.now {
                            return Err(format!(
                                "lane {lane} granted while expired (alive_until={} <= now={})",
                                self.alive_until[idx].get(),
                                self.now
                            ));
                        }
                        if active_before + usize::from(self.count[idx]) > self.limit {
                            return Err(format!(
                                "active slot bound exceeded on lane {lane}: {active_before} + {} > {}",
                                self.count[idx], self.limit
                            ));
                        }
                        let mut earlier_live_waiters = 0usize;
                        for &ahead in self.queue.iter().take_while(|&&queued| queued != lane) {
                            let aidx = usize::from(ahead);
                            if self.phase[aidx] == Phase::Waiting
                                && self.alive_until[aidx].get() > self.now
                                && usize::from(self.count[aidx]) <= self.limit
                            {
                                let ahead_count = usize::from(self.count[aidx]);
                                earlier_live_waiters =
                                    earlier_live_waiters.saturating_add(ahead_count);
                                if active_before
                                    .saturating_add(ahead_count)
                                    .saturating_add(usize::from(self.count[idx]))
                                    > self.limit
                                {
                                    return Err(format!(
                                        "FIFO bypass: lane {lane} (count {}) granted ahead of live waiter {ahead} (count {ahead_count}) with active {active_before} / limit {}",
                                        self.count[idx], self.limit
                                    ));
                                }
                            }
                        }
                        if earlier_live_waiters > 0
                            && active_before
                                .saturating_add(earlier_live_waiters)
                                .saturating_add(usize::from(self.count[idx]))
                                > self.limit
                        {
                            return Err(format!(
                                "FIFO cumulative bypass: lane {lane} (count {}) granted ahead of earlier live waiters totaling {earlier_live_waiters} with active {active_before} / limit {}",
                                self.count[idx], self.limit
                            ));
                        }
                    }
                    self.phase[idx] = Phase::Holding;
                    if check_safety {
                        for hidx in 0..N {
                            if self.phase[hidx] == Phase::Holding
                                && self.alive_until[hidx].get() > self.now
                            {
                                let h = self.claims[hidx].as_ref().expect("holder owns claim");
                                if !self.slots.granted(h, self.now) {
                                    return Err(format!(
                                        "live holder {hidx} failed idempotent granted() recheck"
                                    ));
                                }
                            }
                        }
                    }
                }
                Ok(granted)
            }
            Op::PartialRelease { lane } => {
                let idx = usize::from(lane);
                assert_eq!(self.phase[idx], Phase::Holding);
                assert!(self.count[idx] > 0);
                let handle = self.claims[idx].as_ref().expect("holding lane owns claim");
                S::release(handle, 1);
                self.count[idx] -= 1;
                Ok(true)
            }
            Op::FinishHolding { lane } => {
                let idx = usize::from(lane);
                assert_eq!(self.phase[idx], Phase::Holding);
                self.claims[idx] = None;
                self.phase[idx] = Phase::Done;
                self.count[idx] = 0;
                Ok(true)
            }
            Op::CancelWaiting { lane } => {
                let idx = usize::from(lane);
                assert_eq!(self.phase[idx], Phase::Waiting);
                self.claims[idx] = None;
                self.phase[idx] = Phase::Done;
                self.count[idx] = 0;
                Ok(true)
            }
            Op::Abandon { lane } => {
                let idx = usize::from(lane);
                self.phase[idx] = match self.phase[idx] {
                    Phase::Waiting => Phase::AbandonedWaiting,
                    Phase::Holding => Phase::AbandonedHolding,
                    other => panic!("cannot abandon lane in phase {other:?}"),
                };
                if let Some(handle) = self.claims[idx].take() {
                    self.abandoned_leaks.push(handle);
                }
                Ok(true)
            }
            Op::Tick => {
                self.now += TICK_MS;
                Ok(true)
            }
        }
    }
}

fn enabled_ops<const N: usize>(
    state: &StateKey<N>,
    requests: &[u8],
    allow_cancel: bool,
) -> Vec<Op> {
    let mut ops = Vec::new();
    let mut any_positive_ttl = false;
    let mut holders_can_tick = true;

    for (idx, lane) in state.lanes.iter().enumerate() {
        let id = u8::try_from(idx).expect("lane fits in u8");
        if lane.ttl > 0 {
            any_positive_ttl = true;
        }
        if lane.phase == Phase::Holding && lane.ttl <= 1 {
            holders_can_tick = false;
        }
        match lane.phase {
            Phase::Idle => {
                for &req in requests {
                    ops.push(Op::Submit {
                        lane: id,
                        count: req,
                    });
                }
                if lane.ttl < LEASE_TICKS {
                    ops.push(Op::Renew { lane: id });
                }
            }
            Phase::Waiting => {
                if lane.ttl < LEASE_TICKS {
                    ops.push(Op::Renew { lane: id });
                }
                ops.push(Op::PollGrant { lane: id });
                if allow_cancel {
                    ops.push(Op::CancelWaiting { lane: id });
                }
                ops.push(Op::Abandon { lane: id });
            }
            Phase::Holding => {
                if lane.ttl < LEASE_TICKS {
                    ops.push(Op::Renew { lane: id });
                }
                if lane.count > 0 {
                    ops.push(Op::PartialRelease { lane: id });
                }
                ops.push(Op::FinishHolding { lane: id });
                ops.push(Op::Abandon { lane: id });
            }
            Phase::AbandonedWaiting | Phase::AbandonedHolding | Phase::Done => {}
        }
    }

    if any_positive_ttl && holders_can_tick {
        ops.push(Op::Tick);
    }
    ops
}

fn replay<S: SlotOracle, const N: usize>(
    limit: usize,
    initial_ttl: u8,
    parents: &[Option<(usize, Op)>],
    state_id: usize,
) -> Machine<S, N> {
    let mut trace = Vec::new();
    let mut cur = state_id;
    while let Some((prev, op)) = parents[cur] {
        trace.push(op);
        cur = prev;
    }
    trace.reverse();
    let mut machine = Machine::<S, N>::new(limit, initial_ttl);
    for op in trace {
        machine
            .step(op, false)
            .expect("previously verified replay prefix must succeed");
    }
    machine
}

fn trace_of(parents: &[Option<(usize, Op)>], state_id: usize) -> Vec<Op> {
    let mut trace = Vec::new();
    let mut cur = state_id;
    while let Some((prev, op)) = parents[cur] {
        trace.push(op);
        cur = prev;
    }
    trace.reverse();
    trace
}

struct Exploration<const N: usize> {
    states: Vec<StateKey<N>>,
    parents: Vec<Option<(usize, Op)>>,
    edges: Vec<Vec<(Op, usize)>>,
}

fn explore<S: SlotOracle, const N: usize>(
    limit: usize,
    initial_ttl: u8,
    requests: &[u8],
    allow_cancel: bool,
    check_safety: bool,
) -> Result<Exploration<N>, String> {
    let init = Machine::<S, N>::new(limit, initial_ttl).key();
    let mut index: HashMap<StateKey<N>, usize> = HashMap::new();
    index.insert(init.clone(), 0);
    let mut states = vec![init];
    let mut parents = vec![None];
    let mut edges: Vec<Vec<(Op, usize)>> = vec![Vec::new()];
    let mut queue = VecDeque::from([0usize]);

    while let Some(u) = queue.pop_front() {
        let ops = enabled_ops(&states[u], requests, allow_cancel);
        for op in ops {
            let mut machine = replay::<S, N>(limit, initial_ttl, &parents, u);
            let changed = match machine.step(op, check_safety) {
                Ok(changed) => changed,
                Err(err) => {
                    let mut trace = trace_of(&parents, u);
                    trace.push(op);
                    return Err(format!("{err} along trace {trace:?}"));
                }
            };
            if !changed {
                continue;
            }
            let next_key = machine.key();
            let v = if let Some(&existing) = index.get(&next_key) {
                existing
            } else {
                let id = states.len();
                index.insert(next_key.clone(), id);
                states.push(next_key);
                parents.push(Some((u, op)));
                edges.push(Vec::new());
                queue.push_back(id);
                id
            };
            edges[u].push((op, v));
        }
    }

    Ok(Exploration {
        states,
        parents,
        edges,
    })
}

fn tarjan_sccs(nodes: &[usize], adj: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let n = adj.len();
    let mut in_subset = vec![false; n];
    for &u in nodes {
        in_subset[u] = true;
    }
    let mut disc = vec![usize::MAX; n];
    let mut low = vec![0usize; n];
    let mut on_stack = vec![false; n];
    let mut stack = Vec::new();
    let mut timer = 0usize;
    let mut sccs = Vec::new();

    for &start in nodes {
        if disc[start] != usize::MAX {
            continue;
        }
        let mut call_stack = vec![(start, 0usize)];
        while let Some((u, edge_idx)) = call_stack.pop() {
            if edge_idx == 0 {
                disc[u] = timer;
                low[u] = timer;
                timer += 1;
                stack.push(u);
                on_stack[u] = true;
            }
            if edge_idx < adj[u].len() {
                let v = adj[u][edge_idx];
                call_stack.push((u, edge_idx + 1));
                if !in_subset[v] {
                    continue;
                }
                if disc[v] == usize::MAX {
                    call_stack.push((v, 0));
                } else if on_stack[v] {
                    low[u] = low[u].min(disc[v]);
                }
            } else {
                if let Some(&(parent, _)) = call_stack.last() {
                    low[parent] = low[parent].min(low[u]);
                }
                if low[u] == disc[u] {
                    let mut comp = Vec::new();
                    while let Some(w) = stack.pop() {
                        on_stack[w] = false;
                        comp.push(w);
                        if w == u {
                            break;
                        }
                    }
                    sccs.push(comp);
                }
            }
        }
    }
    sccs
}

fn find_fair_stall<const N: usize>(graph: &Exploration<N>, target_lane: usize) -> Option<Vec<Op>> {
    let n = graph.states.len();
    let mut active = vec![false; n];
    for (id, state) in graph.states.iter().enumerate() {
        if state.lanes[target_lane].phase == Phase::Waiting {
            active[id] = true;
        }
    }

    let wf_ops: Vec<Op> = (0..N)
        .flat_map(|lane| {
            let id = u8::try_from(lane).expect("lane fits in u8");
            [Op::Renew { lane: id }, Op::FinishHolding { lane: id }]
        })
        .chain(std::iter::once(Op::Tick))
        .collect();
    let sf_ops: Vec<Op> = (0..N)
        .map(|lane| Op::PollGrant {
            lane: u8::try_from(lane).expect("lane fits in u8"),
        })
        .collect();

    loop {
        let nodes: Vec<usize> = (0..n).filter(|&u| active[u]).collect();
        if nodes.is_empty() {
            return None;
        }
        let mut adj = vec![Vec::new(); n];
        for &u in &nodes {
            for &(_, v) in &graph.edges[u] {
                if active[v] {
                    adj[u].push(v);
                }
            }
        }

        let sccs = tarjan_sccs(&nodes, &adj);
        let mut pruned = false;

        for comp in sccs {
            let mut in_comp = vec![false; n];
            for &u in &comp {
                in_comp[u] = true;
            }

            let has_internal_edge = comp
                .iter()
                .any(|&u| graph.edges[u].iter().any(|&(_, v)| in_comp[v]));
            if !has_internal_edge {
                let u = comp[0];
                let any_fair_enabled = graph.edges[u]
                    .iter()
                    .any(|&(op, _)| wf_ops.contains(&op) || sf_ops.contains(&op));
                if any_fair_enabled {
                    active[u] = false;
                    pruned = true;
                    continue;
                }
                return Some(trace_of(&graph.parents, u));
            }

            let mut violates_wf = false;
            for &wf in &wf_ops {
                let enabled_everywhere = comp
                    .iter()
                    .all(|&u| graph.edges[u].iter().any(|&(op, _)| op == wf));
                let taken_inside = comp
                    .iter()
                    .any(|&u| graph.edges[u].iter().any(|&(op, v)| op == wf && in_comp[v]));
                if enabled_everywhere && !taken_inside {
                    violates_wf = true;
                    break;
                }
            }
            if violates_wf {
                for &u in &comp {
                    active[u] = false;
                }
                pruned = true;
                continue;
            }

            let mut removed_sf = false;
            for &sf in &sf_ops {
                let taken_inside = comp
                    .iter()
                    .any(|&u| graph.edges[u].iter().any(|&(op, v)| op == sf && in_comp[v]));
                if !taken_inside {
                    for &u in &comp {
                        if graph.edges[u].iter().any(|&(op, _)| op == sf) {
                            active[u] = false;
                            removed_sf = true;
                        }
                    }
                }
            }
            if removed_sf {
                pruned = true;
                continue;
            }

            return Some(trace_of(&graph.parents, comp[0]));
        }

        if !pruned {
            return None;
        }
    }
}

#[test]
fn uninitialized_or_expired_claim_is_not_granted() {
    let slots = Slots::new(12);
    let uninitialized = Rc::new(Cell::new(0));
    let live = Rc::new(Cell::new(60));
    let first = slots.claim(8, uninitialized.clone());
    let second = slots.claim(8, live);

    assert!(!slots.granted(&first, 20));
    assert!(slots.granted(&second, 20));

    uninitialized.set(20);
    assert!(!slots.granted(&first, 20));
    uninitialized.set(60);
    assert!(!slots.granted(&first, 20));
    second.release(4);
    assert!(slots.granted(&first, 20));
}

#[test]
fn renewed_waiter_counts_later_claim_granted_during_its_lapse() {
    let slots = Slots::new(12);
    let first_alive = Rc::new(Cell::new(30));
    let second_alive = Rc::new(Cell::new(30));
    let first = slots.claim(8, first_alive.clone());
    let second = slots.claim(8, second_alive.clone());

    second_alive.set(60);
    assert!(slots.granted(&second, 30));

    first_alive.set(60);
    assert!(!slots.granted(&first, 30));
    assert!(slots.granted(&second, 30));

    second.release(4);
    assert!(slots.granted(&first, 30));
}

#[test]
fn renewed_waiter_waits_for_abandoned_holder_behind_it_until_expiry() {
    let slots = Slots::new(12);
    let first_alive = Rc::new(Cell::new(30));
    let second_alive = Rc::new(Cell::new(60));
    let first = slots.claim(8, first_alive.clone());
    let second = slots.claim(8, second_alive);

    assert!(slots.granted(&second, 30));
    let _abandoned_holder = second;

    first_alive.set(90);
    assert!(!slots.granted(&first, 30));
    assert!(!slots.granted(&first, 59));
    assert!(slots.granted(&first, 60));
}

#[test]
fn fifo_partial_release_and_abandoned_lanes_work_with_deterministic_clocks() {
    let slots = Slots::new(12);
    let a_alive = Rc::new(Cell::new(30));
    let b_alive = Rc::new(Cell::new(30));
    let c_alive = Rc::new(Cell::new(30));

    let a = slots.claim(8, a_alive.clone());
    let b = slots.claim(8, b_alive.clone());
    let c = slots.claim(4, c_alive.clone());

    assert!(slots.granted(&a, 10));
    assert!(!slots.granted(&c, 10));
    assert!(!slots.granted(&b, 10));

    a.release(4);
    assert!(!slots.granted(&c, 10));
    assert!(slots.granted(&b, 10));
    assert!(!slots.granted(&c, 10));

    let _abandoned = (a, b);
    c_alive.set(60);
    assert!(!slots.granted(&c, 29));
    assert!(slots.granted(&c, 30));
}

#[test]
fn fifo_reserves_cumulative_earlier_live_waiters_not_only_max() {
    let slots = Slots::new(3);
    let a_alive = Rc::new(Cell::new(60));
    let b_alive = Rc::new(Cell::new(60));
    let c_alive = Rc::new(Cell::new(60));

    let a = slots.claim(2, a_alive);
    let b = slots.claim(2, b_alive);
    let c = slots.claim(1, c_alive);

    assert!(!slots.granted(&c, 10));
    assert!(slots.granted(&a, 10));
    assert!(!slots.granted(&b, 10));
    assert!(!slots.granted(&c, 10));

    a.release(1);
    assert!(slots.granted(&b, 10));
    assert!(!slots.granted(&c, 10));

    drop(a);
    assert!(slots.granted(&c, 10));
}

#[test]
fn foreign_claim_overflow_and_oversized_waiter_are_handled_safely() {
    let slots_a = Slots::new(12);
    let slots_b = Slots::new(12);
    let live = Rc::new(Cell::new(60));
    let foreign = slots_a.claim(4, live.clone());
    assert!(!slots_b.granted(&foreign, 10));

    let max_slots = Slots::new(usize::MAX);
    let huge = max_slots.claim(usize::MAX, live.clone());
    let one = max_slots.claim(1, live.clone());
    assert!(max_slots.granted(&huge, 10));
    assert!(!max_slots.granted(&one, 10));

    let bounded = Slots::new(12);
    let oversized = bounded.claim(13, live.clone());
    let normal = bounded.claim(8, live.clone());
    assert!(!bounded.granted(&oversized, 10));
    assert!(bounded.granted(&normal, 10));

    let empty = Slots::new(0);
    let zero = empty.claim(0, live.clone());
    let nonzero = empty.claim(1, live.clone());
    assert!(empty.granted(&zero, 10));
    assert!(!empty.granted(&nonzero, 10));
    live.set(u64::MAX);
    assert!(!empty.granted(&zero, u64::MAX));
}

#[test]
fn sequential_batches_on_one_lane_release_and_replace_claims_cleanly() {
    let slots = Slots::new(12);
    let lane_a = Rc::new(Cell::new(60));
    let lane_b = Rc::new(Cell::new(60));

    let batch_1 = slots.claim(8, lane_a.clone());
    assert!(slots.granted(&batch_1, 10));
    let other = slots.claim(8, lane_b.clone());
    assert!(!slots.granted(&other, 10));

    for _ in 0..8 {
        batch_1.release(1);
    }
    batch_1.release(4);
    assert!(slots.granted(&other, 10));

    let batch_2 = slots.claim(8, lane_a);
    assert!(!slots.granted(&batch_2, 10));
    drop(batch_1);

    other.release(4);
    assert!(slots.granted(&batch_2, 10));
    drop(other);
    drop(batch_2);

    let after = slots.claim(12, lane_b);
    assert!(slots.granted(&after, 10));
}

#[test]
fn phase_select_poll_order_admits_after_watch_renews_without_over_admission() {
    let slots = Slots::new(2);
    let now = 1_000u64;
    let lease_ms = 30_000u64;

    let mut alive = Vec::new();
    let mut claims = Vec::new();
    for _ in 0..3 {
        let cell = Rc::new(Cell::new(0));
        let claim = slots.claim(1, cell.clone());
        assert!(!slots.granted(&claim, now));
        cell.set(now + lease_ms);
        alive.push(cell);
        claims.push(claim);
    }

    let next_poll = now + 20;
    assert!(slots.granted(&claims[0], next_poll));
    assert!(slots.granted(&claims[1], next_poll));
    assert!(!slots.granted(&claims[2], next_poll));

    let _abandoned = claims.remove(0);
    alive[1].set(now + lease_ms + 30_000);
    alive[2].set(now + lease_ms + 30_000);
    assert!(!slots.granted(&claims[1], now + lease_ms - 1));
    assert!(slots.granted(&claims[1], now + lease_ms));
}

#[test]
fn pre_325_no_expiry_slots_exhibits_fair_scheduling_stall() {
    let graph = explore::<NoExpirySlots, 2>(3, LEASE_TICKS, &[2], false, false)
        .expect("exploration completes");
    let stall = find_fair_stall(&graph, 0).or_else(|| find_fair_stall(&graph, 1));
    assert!(
        stall.is_some(),
        "expected pre-#325 no-expiry slots to stall a surviving lane behind an abandoned lane"
    );
}

#[test]
fn model_check_two_lanes_from_uninitialized_leases_proves_safety_and_progress() {
    let graph = explore::<Slots, 2>(3, 0, &[1, 2], true, true)
        .expect("all reachable 2-lane states must satisfy active slot bound and FIFO");
    assert!(graph.states.len() > 100);
    for lane in 0..2 {
        if let Some(trace) = find_fair_stall(&graph, lane) {
            panic!("surviving lane {lane} stalled under fair scheduling along {trace:?}");
        }
    }
}

#[test]
fn model_check_proof_lanes_limit_two_proves_safety_and_progress() {
    let graph = explore::<Slots, 3>(2, 0, &[1], true, true)
        .expect("all reachable PROOF_LANES states must satisfy active slot bound and FIFO");
    assert!(graph.states.len() > 500);
    for lane in 0..3 {
        if let Some(trace) = find_fair_stall(&graph, lane) {
            panic!("surviving proof lane {lane} stalled under fair scheduling along {trace:?}");
        }
    }
}

#[test]
fn model_check_three_lanes_proves_active_bound_fifo_and_fair_progress() {
    let graph = explore::<Slots, 3>(3, 0, &[1, 2], true, true)
        .expect("all reachable 3-lane states must satisfy active slot bound and FIFO");
    assert!(graph.states.len() > 1_000);
    for lane in 0..3 {
        if let Some(trace) = find_fair_stall(&graph, lane) {
            panic!("surviving lane {lane} stalled under fair scheduling along {trace:?}");
        }
    }
}
