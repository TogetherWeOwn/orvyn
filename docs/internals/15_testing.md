# Testing

## What to test

Test the rules in `crates/*` on the host: NNTP and yEnc, NZB parsing, PAR2, archive formats and multipart storage are pure, so a unit test there is cheap and exact. The Worker paths are covered end to end by the workerd smoke against the built Workers.

- **Proof is not a permanent test.** Every fix needs proof in the PR: a repro, a temporary test or a workerd smoke run. Zero new tests is a valid outcome for a narrow fix.
- **Keep bar.** Commit a new test only when it catches a realistic regression that types, clippy and existing tests miss, and either a job would fail or return wrong files, or it guards decoding, PAR2 repair, unpacking, credentials or the client API.
- **Leave out:** what types guarantee, trivial logic, mock-call mirrors, exotic edges with harmless outcomes and dashboard copy.
- **Extend before you add.** Add a case or a fixture to an existing test before writing a new one, at the lowest crate that fails on `main`.
- **No sleeps and no live providers.** Tests use fixtures, never a real news server.

## Suites

CI runs every suite in [`ci.yml`](../../.github/workflows/ci.yml); [00 · Development](../operations/00_development.md#checks) lists the local commands. The `ops/prodproof` tests and the release proof harness run only by hand ([control Worker runbook](../operations/01_control-worker.md#release-proof-harness)).
