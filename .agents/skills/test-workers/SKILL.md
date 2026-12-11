---
name: test-workers
description: Verify an Orvyn change end to end on the host, from unit tests to the built Workers in workerd. Use after changing crates/*, workers/* or the build and deploy scripts.
---

# Test the Workers

1. `cargo test -p <crate> <name>` for the test that covers the change. For code that runs in Wasm, also run that crate's wasm tests (the `Run WebAssembly tests` step in `.github/workflows/ci.yml`).
2. `bash .github/scripts/build-workers.sh` (needs worker-build 0.9.0) to build the four Workers and check the Wasm budgets.
3. `bash ops/workerd-smoke.sh --built` to run them against stubbed NNTP, S3, RSS and webhook endpoints.

Never deploy to staging or production. Report which checks ran, their output, and anything you could not run.
