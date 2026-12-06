# Testing

## What to test

Test the rules in `crates/*` on the host: NNTP and yEnc, NZB parsing, PAR2, archive formats and multipart storage are pure, so a unit test there is cheap and exact. The Worker paths are covered end to end by the workerd smoke against the built Workers. TODO(owner): the keep bar for new tests, and what is not worth testing.

## Suites

- `cargo test --workspace --locked`: host unit and integration tests. Fixtures live under `crates/par2/fixtures` and `crates/unpack/fixtures`.
- wasm unit tests: `cargo test -p <crate> --lib --target wasm32-unknown-unknown --locked` with `wasm-bindgen-test-runner` for `nzb-transport`, `nzb-storage`, `nzb-par2` and `nzb-unpack`.
- `bash ops/workerd-smoke.sh --built`: the built Workers in workerd against stubbed NNTP, S3, RSS and webhook endpoints.
- `python3 -m unittest discover -s tools`, `PYTHONPATH=.github/scripts python3 -m unittest discover -s .github/scripts/tests` and the `ops/prodproof` tests: the operator scripts.
- The release proof harness (`ops/prodproof/prodproof.py`) is manual; see the [control Worker runbook](../operations/01_control-worker.md).
