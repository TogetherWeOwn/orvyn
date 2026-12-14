---
name: verify-orvyn
description: Verify Orvyn client API workflows in local workerd. Use for NZB submission, queue edits, completed files and history at the root and under APP_BASE_PATH.
---

# Verify Orvyn client workflows

Read the [feature map](features/README.md). One run covers all three features. Dashboard changes also need a browser walkthrough.

## Launch

Run the blocks in order in one Bash shell at the repository root. Use the [development toolchain](../../../docs/operations/00_development.md#first-checkout) and the cached Wrangler version pinned in [workerd-smoke.sh](../../../ops/workerd-smoke.sh). Reuse a build from the same sources or run `bash .github/scripts/build-workers.sh` once. Separate concurrent builds by worktree.

```bash
set -euo pipefail
export npm_config_offline=true NODE_DISABLE_COMPILE_CACHE=1
mkdir -p target/verify-orvyn
proof=$(mktemp -d target/verify-orvyn/run.XXXXXX)
echo "$proof"
git rev-parse HEAD > "$proof/head"
sha256sum workers/{control/{build,archive-build,articles-build},par2-repair/build,egress/build}/index{.js,_bg.wasm} > "$proof/bundles.sha256"
```

Each smoke command starts its own workerd, migrates fresh local D1 and uses temporary R2 buckets. Miniflare assigns ports. The smoke supplies synthetic Access and API credentials. Never attach to a running service or load `.dev.vars`.

## Doctor

Run this first and after an unexpected result. Require both paths to report `ready` and an empty queue, then `workerd smoke passed (doctor)`. The authenticated GETs check the client version, advertised API path and queue. The process exits after the check.

```bash
sha256sum -c "$proof/bundles.sha256"
bash ops/workerd-smoke.sh --built doctor | tee "$proof/doctor.log"
```

## Drive

```bash
bash ops/workerd-smoke.sh --built client | tee "$proof/client.log"
```

The drive repeats the doctor on its own instance. It saves fixture settings through the API, then submits a different NZB at each path. Follow each job ID through the map. Require exit zero and `workerd smoke passed (client)`.

## Known file

```bash
for run in sample-manual sample-app; do
  SAMPLE_PROOF_DIR="$PWD/$proof" bash ops/workerd-smoke.sh --built "$run" | tee "$proof/$run.log"
done
```

Each run submits the same 20-segment NZB on a fresh instance, as the dashboard does under the base path or as a client does at `/api`. While the last article is held, the job must stay in the queue with nothing under `tv/`. The client picks up only a `Completed` history row and must read the original bytes at the reported location. The same NZB without segment 2 must fail by default and return 422 when incomplete NZBs are refused. Each run writes `evidence.json`, the NZBs and the delivered file under `$proof/manual` or `$proof/app`.

## Resume after an interruption

```bash
for run in sample-resume-manual sample-resume-app; do
  SAMPLE_PROOF_DIR="$PWD/$proof" bash ops/workerd-smoke.sh --built "$run" | tee "$proof/$run.log"
done
```

Each run downloads the known file once without interruption and lists every D1, R2 and queue write the job made. It then submits the file again for each write and step boundary. The job stops for good just before or just after that point, and the Workflow replays the step. Every replay must deliver one file with the original digest and reread no bytes that a valid download checkpoint covered. A lost queue message must still complete. After the final commit, a sweep and the same NZB sent again must read nothing upstream. A corrupt checkpoint or a staged file changed after its checkpoint must fail the job. A changed NZB or changed articles must never splice two sources. Each run writes `evidence.json` under `$proof/resume-manual` or `$proof/resume-app`. The file lists the restart result, digest, upstream reads, reread bytes, queue state and pickup for every point.

## Provider failure

```bash
for run in sample-failure-manual sample-failure-app; do
  SAMPLE_PROOF_DIR="$PWD/$proof" bash ops/workerd-smoke.sh --built "$run" | tee "$proof/$run.log"
done
```

Each run submits the known file through one path and breaks the stubbed provider. A two-second outage of both providers must still deliver one whole file and one completion notice. An outage that never ends must stop the job with a reason after at most 16 reads of one article: 4 Workflow tries times 2 attempts on each of 2 providers. A Retry after the provider recovers must deliver the file. A part missing on every provider must fail without a file at the destination. A Retry while the part is still missing must fail with the same reason, and a Retry after it returns must deliver the file. Deleting a failed job with its files must remove `_indexes/<id>.nzb`, and a later Retry must return 409. A replayed publish step or a repeated completion command must leave one job, one file and one notice. A client that picks up again after a lost acknowledgment, or repeats the acknowledgment, must read the same bytes at the same location without an upstream read. Workerd then restarts on the same local storage, and the queue, history and completed files must not change. Each run writes `evidence.json` under `$proof/failure-manual` or `$proof/failure-app` with upstream reads, retries and reread bytes for every case.

## Evidence

Keep the printed directory with the checkout revision, bundle hashes and both logs. Report each path, action, readback and destination check. Keep headers and payloads out of proof. To verify network isolation, record interfaces in a loopback-only namespace or trace connections. The npm flag only controls package fetching.

## Cleanup

The smoke calls `mf.dispose()` in `finally`, including on assertion failure. Wait for exit. If interrupted, stop only the invocation you started through its shell. Keep partial logs on failure. After a successful run, confirm the proof survived teardown.

```bash
grep -Fx 'workerd smoke passed (doctor)' "$proof/doctor.log"
grep -Fx 'workerd smoke passed (client)' "$proof/client.log"
```

## Helpers

Extend [clientSmoke](../../../workers/control/tests/workerd.mjs) for new client actions. Use public requests, compare history with the delivered bytes and stub only external services. For the full suite, follow [test-workers](../test-workers/SKILL.md).
