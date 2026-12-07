# Architecture

Durable decisions and the boundaries code must respect. The Wrangler configs (`workers/control/wrangler.toml`, `workers/control/wrangler.articles.toml`, `workers/par2-repair/wrangler.toml`, `workers/egress/wrangler.toml`) are the source of truth for every number below. If you change a setting there, change this page in the same PR.

## Four Workers, pure crates

- Orvyn is 100% Rust on Cloudflare Workers, R2, Durable Objects, Workflows and D1, built with worker-build 0.9.0 for wasm32 with `simd128`.
- **control** (`nzb-control`) is the public Worker: the dashboard, the API, the queue and the `DownloadPipeline` Workflow. It loads its archive module only when archive intake, the Workflow or a Durable Object first needs it. **articles** (`nzb-articles`) holds the `ProviderConnections` objects that fetch and decode article batches, and loads its own Wasm module on first fetch or alarm. **par2** (`nzb-par2`) verifies and repairs. **egress** (`nzb-egress`) is the bounded outbound HTTP transport. Articles, par2 and egress are service-only.
- The control, archive and articles modules have raw Wasm size budgets that `.github/scripts/build-workers.sh` enforces.
- `crates/*` hold every rule that needs no I/O (NNTP and yEnc in `transport`, NZB parsing in `nzb`, PAR2 in `par2`, archives in `unpack`, the paged dictionary window in `window`, R2/S3 multipart in `storage`), so they are tested on the host. `vendor/` holds patched archive crates.

## No containers

- Keep all downloading, yEnc decoding, parity verification and repair, and archive extraction inside Workers and Durable Objects. Never add Cloudflare Containers.
- Fan article fetching and decoding out across parallel Workers. Shard PAR2 Reed-Solomon work across byte stripes. Dictionaries larger than one isolate's memory go to the `DictionaryShard` Durable Object RAM pool (`PagedWindow`) over internal RPC.

## Data

- D1 is the only SQL database, one per environment, shared by control and articles. Migrations live in `workers/control/migrations`.
- SQLite-backed Durable Objects: `QueueCoordinator` (job queue), `DictionaryShard` (dictionary pool), `PipelineLauncher` (starts Workflows) and `DownloadLane` (one file of a grouped download step).
- R2 `nzb-staging` holds temporary data in 16 MiB multipart parts (`PART_SIZE`), never one object per article, and is cleaned up on completion or cancellation. The final destination is `nzb-completed` or an external S3-compatible bucket, chosen at runtime in the dashboard.
- Each Workflow step adds to a per-job stage receipt in D1 (`job_stage_receipts`). Route, job and failure data points go to the `nzb_control_metrics` Analytics Engine dataset.
- A daily job exports D1 to a private R2 bucket and verifies the archive (`.github/workflows/d1-backup.yml`).

## Transport

- Direct TLS through Workers runtime sockets, or an optional SOCKS5 proxy with pure-Rust `tokio-rustls` end-to-end TLS so servers see one outbound IP.
- Pipelined NNTP (`AUTHINFO USER/PASS`, `MODE READER`, `STAT`, `ARTICLE`, `BODY`, `QUIT`) and `simd128` yEnc decoding.

## Environments and access

- Production control answers on its custom domain with workers.dev and preview URLs off, under `/downloads` (`APP_BASE_PATH`) as well as root. Staging is `[env.staging]` in each config, with its own Workers, D1, R2 and Workflow bindings.
- The dashboard, its assets and the API sit behind Cloudflare Access (`CF_ACCESS_TEAM_DOMAIN`, `CF_ACCESS_AUD`); API routes also need the API key. Missing Access settings deny every request outside local development.
- Workflows and Durable Objects start near `PLACEMENT_HINT` (`weur`), the region of D1 and both R2 buckets.
- A 15-minute cron runs feed checks even when idle.

## Observability

- All four Workers keep structured logs at full sampling with invocation logs off and query strings redacted. Production traces sample 5%; staging control and egress sample 100% for release probes.
