# Testing

## What to test

"Assert what the code's users can observe, so that the test fails when that behavior breaks and keeps passing when only the internals change." ([pstack](https://github.com/backnotprop/pstack/blob/main/skills/principle-test-behavior-not-implementation/SKILL.md))

The rules in `crates/*` are pure and run on the host. The workerd smoke covers the Worker paths end to end against the built Workers. Tests use fixtures, never a real news server.

## Suites

CI runs every suite in [`ci.yml`](../../.github/workflows/ci.yml); [00 · Development](../operations/00_development.md#checks) lists the local commands. The release proof harness runs only by hand ([control Worker runbook](../operations/01_control-worker.md#release-proof-harness)).
