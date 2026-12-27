---
name: verify-prodproof-restore
description: Model-check prodproof settings restoration and recovery schedules against Run.restore and Target. Use when changing ops/prodproof/proof.py, ops/prodproof/target.py, or Control's /api/settings revision and CAS path.
---

# Verify prodproof settings restore

Dispatch must stay paused until `Run.restore` writes the recorded baseline back with a new settings revision, confirms owned fields by readback, and persists cleared flags to `state.json`. A bug here resumes ordinary production jobs while the fixture provider is installed or while a delayed configure write can still land.

## Run

Run the offline schedule model checker from the repository root with Python 3.11 or later. It uses only the Python standard library and never contacts external services or production fixtures.

```sh
python3 -m unittest discover -s ops/prodproof -p test_restore_model.py
```

Require exit zero and all 9 tests to pass. The suite drives real `proof.Run` and `target.Target` against an in-process fake Control service that enforces `X-Settings-Revision` checks (`412`) and sealed compare-and-set (`409` and `423`).

Check the TLA+ protocol model in [ProdproofRestore.tla](specs/ProdproofRestore.tla) with the `/statechart` skill:

1. Check [hardened.cfg](specs/hardened.cfg) with [view.mjs](specs/view.mjs) for the full 9,970-state run. Require all six rules (`TypeOK`, `NoDispatchWithFixture`, `NoResumeWhileUnproven`, `NoLateFixtureCanLandAfterResume`, `NoResumeOperatorPause`, and `NoDeadlock`) to hold.
2. Check [chart.cfg](specs/chart.cfg) with [view.mjs](specs/view.mjs) to inspect the 155-state transition diagram.

## Scope

The TLA+ model covers `Run.configure`, `Run.restore`, `Run.recover`, `Run.journal`, `Target.save_settings`, and Control's two-stage `PUT /api/settings` write. Under [hardened.cfg](specs/hardened.cfg), TLC checks every reachable interleaving up to `MaxRev = 5` and `MaxRestarts = 2`. That bound includes delayed configure and restore writes (`before_check` and `before_cas`), lost replies, `412`, `409`, and `423` rejections, settings lock toggles, owned-field drift before readback, failed journal writes, operator-paused queues, and recovery restarts.

`ops/prodproof/test_restore_model.py` executes 228 deterministic schedules through real `proof.Run` and `target.Target`. Those schedules cover the same fault classes plus deleted baseline providers, resume failures, unchanged or missing `X-Settings-Revision` headers on `PUT`, and failed `state.json` replacement.

Both checks exclude the compiled Control Worker in `workerd`, live Cloudflare D1 and R2 behavior, and unrelated items of issue #57 (job ownership, proof lease SQL, R2 grant scoping, firewall recovery, and watch probes).

## Investigate a failure

Replay any TLA+ counterexample step by step against `ops/prodproof/test_restore_model.py`.

- If the real code fails on that sequence, report a restore bug and keep the failing schedule as a test.
- If a step in the trace cannot happen in `ops/prodproof/proof.py`, `ops/prodproof/target.py`, or `workers/control/src/`, fix the model instead of weakening an invariant.

## Reproduce the negative controls

Run the broken TLA+ configs with `/statechart` and [view.mjs](specs/view.mjs):

- [pre341.cfg](specs/pre341.cfg) fails `NoDispatchWithFixture`, `NoResumeWhileUnproven`, and `NoLateFixtureCanLandAfterResume` in 5 steps.
- [noop_rev_unguarded.cfg](specs/noop_rev_unguarded.cfg) fails `NoLateFixtureCanLandAfterResume` in 7 steps and `NoDispatchWithFixture` in 8 steps.
- [journal_split_bug.cfg](specs/journal_split_bug.cfg) fails `NoResumeWhileUnproven` in 7 steps.

Confirm the Python checker fails on a real code break:

1. In a clean scratch copy, remove the `if not owned_restored(restored, baseline, fixture):` check in `Run.restore` inside [proof.py](../../../ops/prodproof/proof.py), or remove the `updated == revision` check in `Target.save_settings` inside [target.py](../../../ops/prodproof/target.py).
2. Run `python3 -m unittest discover -s ops/prodproof -p test_restore_model.py` and confirm it fails.
3. Discard the scratch edit and confirm all 9 tests pass again.

## Keep the check in sync

Last confirmed at `37654b6e226a34eeb605db90f3d367b8d7f279ba`.

- [proof.py](../../../ops/prodproof/proof.py) owns `Run.journal`, `Run.settings_unproven`, `Run.hold_queue`, `Run.configure`, `Run.restore`, `Run.recover`, `restore_owned`, and `owned_restored`.
- [target.py](../../../ops/prodproof/target.py) owns `Target.settings` and `Target.save_settings`, including `X-Settings-Revision` forwarding and advancement checks.
- [api.rs](../../../workers/control/src/api.rs), [admin.rs](../../../workers/control/src/admin.rs), [scheduler.rs](../../../workers/control/src/scheduler.rs), and [config.rs](../../../workers/control/src/config.rs) own `settings_revision`, `412` pre-check, `409` and `423` CAS in `scheduler::save`, `x-settings-revision` response headers, and fresh AES-GCM nonces in `seal_with`.

Diff these files against the sync commit whenever they change. Update the model and offline fake Control service from the code before rerunning, change an invariant only with evidence of an intentional contract change, and advance the sync commit only after both checks and the negative controls pass. Use `/maintain-formal-verification-skill` after unverified changes.
