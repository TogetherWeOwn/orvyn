# Development

## First checkout

Install rustup (stable with rustfmt, Clippy and the `wasm32-unknown-unknown` target; `rust-toolchain.toml` pins them), Python 3.11+, Node.js 24, Gitleaks and worker-build 0.9.0:

```sh
cargo install --locked worker-build --version 0.9.0
make setup
```

`make setup` fetches the locked dependencies and turns on the pre-commit hook (`.githooks/pre-commit`, which runs `make staged`).

## Checks

CI runs the same commands (`.github/workflows/ci.yml`):

| Command | What it checks |
| --- | --- |
| `make fmt-check` | `cargo fmt --all --check` |
| `make lint` | Clippy on the host workspace with `-D warnings` |
| `RUSTFLAGS='-C target-feature=+simd128' cargo clippy --workspace --target wasm32-unknown-unknown --locked -- -D warnings` | Clippy for wasm32 (CI adds the `archive-worker` and `articles-worker` features of `nzb-control-worker`) |
| `make typecheck` / `make test` | `cargo check` / `cargo test` on the workspace |
| `make deny` | advisories, bans, licenses and sources (`deny.toml`) |
| `bash .github/scripts/build-workers.sh` | builds the four Workers and checks the raw Wasm size budgets; `workers/wasm-rustflags.sh` remaps the crate registry path so sizes match on every machine |
| `bash ops/workerd-smoke.sh --built` | runs the built Workers in workerd against stubbed endpoints |
| `python3 -m unittest discover -s tools` and `PYTHONPATH=.github/scripts python3 -m unittest discover -s .github/scripts/tests` | the operator and test-site scripts |
| `gitleaks dir --redact .` | no committed secrets |

The wasm unit tests of `nzb-transport`, `nzb-storage`, `nzb-par2` and `nzb-unpack` run with `wasm-bindgen-test-runner` (see the Test job in `ci.yml`).

Run `bash ops/workerd-smoke.sh` alone for a local build without the size-optimization pass. It exercises Direct Unpack before a later RAR volume commits, PAR2 recovery of damaged and obfuscated volumes, 128 MiB RAR and 1 GiB 7z dictionaries, and stubbed NNTP, S3, RSS and webhook endpoints. Set `NZB_SMOKE_BYTES=2147483661` for a 2 GiB multipart transfer or `NZB_SMOKE_ACTIVE=1` to exercise pause, resume and cancellation.

## Running the Workers locally

Put local settings in `workers/control/.dev.vars` (ignored by git; see `.env.example` for the names), then from the workspace root:

```sh
npx --yes wrangler@4.169.0 d1 migrations apply DB --local -c workers/control/wrangler.toml
npx --yes wrangler@4.169.0 dev --local -c workers/control/wrangler.toml \
  -c workers/control/wrangler.articles.toml -c workers/par2-repair/wrangler.toml \
  -c workers/egress/wrangler.toml
```

Cloud test D1 is never a load-test bench: seed at most 5,000 rows per disposable D1 and run scale or timing work on local D1. More operator detail is in the [control Worker runbook](./01_control-worker.md).

## Test sites

Test sites live on workers.dev only. Every resource of a site is named `ts-<project>-<key>`, where `<key>` is `pr<N>` or a lowercase alphanumeric row slug. `test-site-sweep.yml` runs hourly on the operations host and deletes a key when its pull request closes, after 24 idle hours, or 72 hours after creation. A test site with a custom domain is detached and deleted, and the run fails. No workflow creates test sites; an agent or the operator creates one by hand when a change needs a real Cloudflare run (local `wrangler dev` covers everything else).

To create one, with `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` set:

1. Pick the prefix `P=ts-orvyn-<key>`, with `<key>` as `pr<N>` for a pull request.
2. Build the bundles with `bash .github/scripts/build-workers.sh`.
3. Copy `workers/control/wrangler.toml`, `workers/control/wrangler.articles.toml`, `workers/par2-repair/wrangler.toml` and `workers/egress/wrangler.toml` to a scratch folder outside the repository. In the copies, rename every Worker, D1 database, R2 bucket and Workflow to start with `$P` (for example `$P`, `$P-articles`, `$P-par2`, `$P-egress`, `$P-db`, `$P-staging`, `$P-completed`, `$P-download`), point service bindings and `script_name` at the renamed Workers, and set `workers_dev = true`, `routes = []` and `preview_urls = false`. Never add a custom domain.
4. Create the database and buckets (`wrangler d1 create $P-db`, `wrangler r2 bucket create $P-staging`, `wrangler r2 bucket create $P-completed`) and put the new database ID in the control copy.
5. Deploy in the order `deploy-workers.sh` uses: `wrangler d1 migrations apply DB --remote` with the control copy, then the articles, par2 and egress Workers, then the control Worker. Set fixture-only `API_KEY` and `CONFIG_KEY` secrets with `wrangler secret put`; never reuse production values.
6. Seed with synthetic data only (at most 5,000 rows, as above).

Delete the site when you are done with `python3 .github/scripts/test_site_sweep.py --project orvyn --only <key> --apply`; the hourly sweep removes anything left behind.
