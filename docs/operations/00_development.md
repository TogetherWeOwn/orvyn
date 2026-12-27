# Development

## First checkout

Install rustup (`rust-toolchain.toml` pins the Rust release, rustfmt, Clippy and the `wasm32-unknown-unknown` target), Python 3.11+, Node.js 24, Gitleaks and worker-build 0.9.0:

```sh
cargo install --locked worker-build --version 0.9.0
make setup
```

`make setup` fetches the locked dependencies and turns on the pre-commit hook (`.githooks/pre-commit`, which runs `make staged`).

## Checks

CI's `Check` runs every job in [`ci.yml`](../../.github/workflows/ci.yml); each step there is a command you can run locally. `make check` runs the host subset.

Checkouts can share one `CARGO_TARGET_DIR`: `.cargo/config.toml` gives each checkout path its own build directory. The path is all that separates them, so unpack a source archive over an existing checkout with `tar -xm`. Without `-m` the files keep their archived times, and Cargo reuses the build of the old source.

Run `bash ops/workerd-smoke.sh` alone for a local build without the size-optimization pass, or `--built` after `bash .github/scripts/build-workers.sh`. Set `NZB_SMOKE_BYTES=2147483661` for a 2 GiB multipart transfer or `NZB_SMOKE_ACTIVE=1` to exercise pause, resume and cancellation.

The `promised-bytes` workerd shard rotates cases across four modes by default, so each case runs once. For a full check after building the Workers, run `PROMISED_BYTES=0,1,2,3 node workers/control/tests/workerd.mjs "$(command -v wrangler)" promised-bytes`. This runs every case with raw and decoded articles, each with recovery volumes fetched up front and on demand. Set `PROMISED_CASE` to a regular expression to select case names.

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

Test sites live on workers.dev only, named `ts-<project>-<key>` with `<key>` either `pr<N>` or a lowercase alphanumeric row slug. The hourly sweep (`.github/scripts/test_site_sweep.py`, whose docstring has the deletion rules) removes them.

**PR previews.** Label a same-repository PR into `main` `preview`; `preview.yml` deploys it as `ts-orvyn-pr<N>` from the `[env.staging]` blocks and comments the URL, and removing the label or closing the PR deletes it. The PR's built Worker files are laid over `main`'s checkout, so a PR that changes a Wrangler config or a deploy script previews with `main`'s. The site gets random fixture `API_KEY` and `CONFIG_KEY` secrets; set your own with `wrangler secret put` against the generated configs when a check needs a known key. Control denies requests until the repository variables `PREVIEW_CF_ACCESS_TEAM_DOMAIN` and `PREVIEW_CF_ACCESS_AUD` name an Access application for the site.

**By hand**, when a change needs a site that is not tied to a PR, with `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` set:

1. Pick the prefix `P=ts-orvyn-<key>`, with `<key>` as a row slug.
2. Build the bundles with `bash .github/scripts/build-workers.sh`.
3. Create the database and buckets (`wrangler d1 create $P-db`, `wrangler r2 bucket create $P-input`, `wrangler r2 bucket create $P-output`), then write the configs with `python3 .github/scripts/preview_config.py --key <key> --database-id <uuid>`. They land next to the originals as `wrangler.preview*.toml` and are git-ignored.
4. Deploy in the order `deploy-workers.sh` uses, with `--env staging`: `wrangler d1 migrations apply DB --remote` on the control config, then each Worker in the script's `configs` order. Set fixture-only `API_KEY` and `CONFIG_KEY` secrets with `wrangler secret put`; never reuse production values.
5. Seed with synthetic data only (at most 5,000 rows, as above).

Delete a site when you are done with `python3 .github/scripts/test_site_sweep.py --project orvyn --only ts-orvyn-<key> --force --apply`; the hourly sweep removes anything left behind.
