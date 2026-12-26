---
name: verify-lane-slots
description: Exhaustively verify lane slot expiry, FIFO admission, partial release, active slot bounds, and fair progress for surviving download lanes. Use when changing crates/core/src/lane_slots.rs or how Phase::watch, Phase::claim_slots, PROOF_LANES, or GROUPED_ARTICLES use Slots.
---

# Verify download lane slots

Surviving download lanes must never stall behind an aborted lane or exceed the isolate slot limit.
A broken lease or admission check can stall downloads for days after a Durable Object abort or admit too many concurrent articles and exhaust isolate memory.

## Run

Run the offline Rust model checker from the repository root.

```sh
cargo test -p nzb-core --test lane_slots_model --locked
```

Require exit zero and all 12 tests passing. The test binary drives the real `nzb_core::lane_slots::Slots` implementation with deterministic clocks. It checks safety invariants on every transition and uses strongly connected component fair-cycle elimination to prove progress.

Run `/statechart` on both TLA+ configurations.

- Check [LaneSlots.tla](model/LaneSlots.tla) with [LaneSlots.cfg](model/LaneSlots.cfg) for full 3-lane verification. Require 260,406 explored states and all rules holding (`ActiveSlotBound`, `FifoAdmission`, `LiveHoldersValid`, `NoDeadlock`, `SurvivingLanesProgress`).
- Check [LaneSlots.tla](model/LaneSlots.tla) with [LaneSlotsChart.cfg](model/LaneSlotsChart.cfg) and [view.mjs](model/view.mjs) for the statechart diagram. Require 476 explored states, 5 chart states, 11 arrows, and all rules holding.

## Scope

The checks cover claim expiry at `alive_until <= now`, pairwise and cumulative FIFO admission, and partial release via `Claim::release`. They also cover abandoned claims whose `Rc<Claim>` is never dropped, cancelled waiters, uninitialized `alive_until = 0` startup matching `Phase`, foreign claims, oversized waiters, and `usize` overflow boundaries.

Both [LaneSlots.cfg](model/LaneSlots.cfg) and [lane_slots_model.rs](../../../crates/core/tests/lane_slots_model.rs) check up to 3 lanes at `Limit = 3`, requests in `{1, 2}`, `Lease = 2` ticks, and at most one claim per lane. Only [lane_slots_model.rs](../../../crates/core/tests/lane_slots_model.rs) checks `PROOF_LANES` at 3 lanes, `Limit = 2`, and requests `{1}`, plus sequential multi-batch claiming on one lane. Progress assumes weak fairness on `Renew`, `FinishHolding`, and `Tick`, and strong fairness on `PollGrant`. Safety assumes live holders keep renewing before `alive_until`.

The checks exclude wall-clock jumps, a live holder whose renewal lapses after grant, Cloudflare Durable Object runtime timers, unread article batch eviction in `download.rs`, and `Phase::watch` cancellation polling in `pipeline.rs`.

## Investigate a failure

Replay the reported action trace step by step against `Slots::claim`, `Slots::granted`, and `Claim::release` in [lane_slots.rs](../../../crates/core/src/lane_slots.rs). If every step matches real `Slots` calls, report a product defect. If a TLA+ step cannot happen in `Slots`, fix [LaneSlots.tla](model/LaneSlots.tla) instead of weakening any invariant or property.

## Reproduce the negative controls

1. In a clean scratch edit of [lane_slots.rs](../../../crates/core/src/lane_slots.rs), remove `|| other.alive_until.get() <= now` from `Slots::granted` to recreate the #325 stall.
2. Run `cargo test -p nzb-core --test lane_slots_model --locked`. Expect the abandoned-lane regression tests and all three multi-lane model checks to fail with surviving-lane stalls.
3. Undo that edit, then remove `if claim.alive_until.get() <= now { return false; }` or drop the `ClaimState::Granted` check for claims after `position`.
4. Rerun `cargo test -p nzb-core --test lane_slots_model --locked`. Expect the targeted counterexample tests and all three multi-lane model checks to fail on `ActiveSlotBound`, `FIFO bypass`, or expired admission.
5. Undo that edit, then reserve only the maximum earlier waiting claim instead of summing earlier waiting claims in `Slots::granted`.
6. Rerun `cargo test -p nzb-core --test lane_slots_model --locked`. Expect `fifo_reserves_cumulative_earlier_live_waiters_not_only_max`, `model_check_proof_lanes_limit_two_proves_safety_and_progress`, and `model_check_three_lanes_proves_active_bound_fifo_and_fair_progress` to fail on `FIFO cumulative bypass`.
7. Undo the scratch edit and rerun. Require all 12 tests to pass.

## Keep the check in sync

Last confirmed at `6a60e3998a92e477c83eb8336d4c348b4280c687`.

- [lane_slots.rs](../../../crates/core/src/lane_slots.rs) owns `Claim`, `Claim::release`, `Slots::claim`, and `Slots::granted`.
- [pipeline.rs](../../../workers/control/src/pipeline.rs) owns `Phase::alive_until`, `Phase::watch`, `Phase::claim_slots`, and `PROOF_LANES`. Inspect separately.
- [download.rs](../../../workers/control/src/download.rs) owns `GROUPED_ARTICLES`, `FileStream::append`, and `FileStream::advance`. Inspect separately.

Diff these files against the sync commit, including local edits. Update [lane_slots_model.rs](../../../crates/core/tests/lane_slots_model.rs) and [LaneSlots.tla](model/LaneSlots.tla) when the state machine changes. Change an invariant or property only with evidence of a changed contract. Advance the sync commit only after confirming the mapping and rerunning the checks and negative controls. Use `/maintain-formal-verification-skill` after unverified changes.
