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
| `node --test .github/scripts/*.test.cjs` | the release, workflow-safety and migration scripts |
| `node .github/scripts/check-migrations.cjs <base-sha>` | a pull request's D1 migrations are rollback-safe ([release runbook](./03_release.md#migrations)); CI runs it as the `Migrations` job |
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

Test sites live on workers.dev only. Every resource of a site is named `ts-<project>-<key>`, where `<key>` is `pr<N>` or a lowercase alphanumeric row slug. `test-site-sweep.yml` runs hourly on the operations host and deletes a key when its pull request closes, after 24 idle hours, or 72 hours after creation. A test site with a custom domain is detached and deleted, and the run fails.

**PR previews.** Label a same-repository PR into `main` `preview`. `preview.yml` (run from `main`) builds the PR in a job without secrets, then a second job lays the PR's built Worker files over `main`'s checkout, so the Wrangler configs and scripts are `main`'s: a PR that changes a Wrangler config previews with `main`'s config. It creates `ts-orvyn-pr<N>` (a D1 database, two R2 buckets, a Workflow and the four Workers on workers.dev, from the `[env.staging]` blocks renamed by `.github/scripts/preview_config.py`) with `.github/scripts/deploy-preview.sh`, and comments the URL. Every push redeploys it over the same database and buckets, and a newer push replaces a build still running. The site has random fixture `API_KEY` and `CONFIG_KEY` secrets, no cron, no composed publication and no custom domain; set your own with `wrangler secret put` against the generated configs when a check needs a known key. Removing the label or closing the PR runs `preview-cleanup.yml`, which deletes the site with `test_site_sweep.py --only ts-orvyn-pr<N> --force --apply`. Control denies requests until the repository variables `PREVIEW_CF_ACCESS_TEAM_DOMAIN` and `PREVIEW_CF_ACCESS_AUD` name an Access application for the site.

**By hand**, when a change needs a site that is not tied to a PR, with `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` set:

1. Pick the prefix `P=ts-orvyn-<key>`, with `<key>` as a row slug.
2. Build the bundles with `bash .github/scripts/build-workers.sh`.
3. Create the database and buckets (`wrangler d1 create $P-db`, `wrangler r2 bucket create $P-input`, `wrangler r2 bucket create $P-output`), then write the configs with `python3 .github/scripts/preview_config.py --key <key> --database-id <uuid>`. They land next to the originals as `wrangler.preview*.toml` and are git-ignored.
4. Deploy in the order `deploy-workers.sh` uses, with `--env staging`: `wrangler d1 migrations apply DB --remote` on the control config, then the articles, par2 and egress Workers, then control. Set fixture-only `API_KEY` and `CONFIG_KEY` secrets with `wrangler secret put`; never reuse production values.
5. Seed with synthetic data only (at most 5,000 rows, as above).

Delete a site when you are done with `python3 .github/scripts/test_site_sweep.py --project orvyn --only ts-orvyn-<key> --force --apply`; the hourly sweep removes anything left behind.
