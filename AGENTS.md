# Engineering Guidelines

## Production facts

> Ground truth for measuring, optimizing or changing infra in this repo. Read this before any climb, cost/perf work or deploy change. Each fact cites the file and line on `main` it comes from; `t3-prodfacts` (server, hourly + before every climb/codepass) fails when a cited snippet no longer matches. If you change a cited config, update the fact in the same PR.

- **Hosting/runtime:** three pure-Rust Workers built by worker-build: control (public), articles and par2 (service-only). The control build uses wasm-opt with SIMD, and Articles uses a separate size-optimized build. [`workers/control/wrangler.toml:1`] `name = "nzb-control"` [`workers/control/wrangler.toml:41`] `worker-build --release` [`workers/control/Cargo.toml:14`] `wasm-opt = ["-O3", "--enable-simd"]` [`workers/control/wrangler.articles.toml:1`] `name = "nzb-articles"` [`workers/par2-repair/wrangler.toml:1`] `name = "nzb-par2"`
- **Database:** Cloudflare D1 is the only SQL backend in production, one database shared by control and articles. [`workers/control/wrangler.toml:43`] `[[d1_databases]]` [`workers/control/wrangler.articles.toml:31`] `[[d1_databases]]` [`workers/control/wrangler.toml`] !`hyperdrive`
- **Durable Objects:** SQLite-backed QueueCoordinator (job queue) and DictionaryShard (paged RAR/7z dictionary RAM pool). [`workers/control/wrangler.toml:81`] `new_sqlite_classes = ["QueueCoordinator"]` [`workers/control/wrangler.toml:85`] `new_sqlite_classes = ["DictionaryShard"]` PipelineLauncher starts Workflows, and DownloadLane runs one file of a grouped download step per invocation. [`workers/control/wrangler.toml:89`] `new_sqlite_classes = ["PipelineLauncher", "DownloadLane"]`
- **Workflows:** each download runs as the DownloadPipeline Workflow. [`workers/control/wrangler.toml:94`] `class_name = "DownloadPipeline"`
- **Placement:** a Workflow runs near the caller that creates it, and a Durable Object stays where it was first created. Pipelines, download lanes and provider sessions therefore start in the region of D1 and both R2 buckets. [`workers/control/wrangler.toml:30`] `PLACEMENT_HINT = "weur"` [`workers/control/wrangler.articles.toml:50`] `PLACEMENT_HINT = "weur"`
- **Storage:** the pipeline stages data in R2 with 16 MiB multipart parts. The destination is configurable between R2 and external S3. [`workers/control/wrangler.toml:51`] `bucket_name = "nzb-staging"` [`workers/control/wrangler.toml:55`] `bucket_name = "nzb-completed"` [`workers/par2-repair/wrangler.toml:33`] `bucket_name = "nzb-staging"` [`crates/storage/src/multipart.rs:8`] `pub const PART_SIZE: usize = 16 * 1024 * 1024;` [`workers/control/OPERATIONS.md:96`] `choose Cloudflare R2 or External S3.`
- **Service bindings:** control sends PAR2 verify/repair to nzb-par2 and provider commands to nzb-articles. Article batches go directly to nzb-articles' ProviderConnections objects, which fetch and decode them. [`workers/control/wrangler.toml:77`] `script_name = "nzb-articles"` [`workers/control/wrangler.toml:101`] `service = "nzb-articles"` [`workers/control/wrangler.toml:105`] `service = "nzb-par2"`
- **Hot path:** the articles Worker builds ArticleService and ProviderConnections into a separate Wasm module from the control crate. [`workers/control/articles.mjs:1`] `import { ArticleService }` [`workers/control/src/download.rs:256`] `pub struct ArticleService;`
- **Costs:** the benchmark estimates Workers Paid requests and CPU, Durable Object requests and duration, and R2 Class A/B operations per decoded GB. Large-job limits are raised. [`workers/control/OPERATIONS.md:602`] `The cost model uses Workers Paid marginal request and CPU rates` [`workers/control/wrangler.toml:35`] `cpu_ms = 300000`
- **Usage metering:** every Workflow step adds to a per-job stage receipt in D1. Control writes route and finished-job data points to Analytics Engine. All three Workers share the environment's dataset for failure counts. [`workers/control/migrations/0019_stage_receipts.sql:1`] `CREATE TABLE job_stage_receipts (` [`workers/control/wrangler.toml:109`] `dataset = "nzb_control_metrics"` [`workers/control/wrangler.articles.toml:46`] `dataset = "nzb_control_metrics"` [`workers/par2-repair/wrangler.toml:37`] `dataset = "nzb_control_metrics"`
- **Background load:** a 15-minute cron runs feed checks even when idle. [`workers/control/wrangler.toml:32`] `crons = ["*/15 * * * *"]`
- **Observability:** Workers Logs records invocations with query strings removed. Workers Traces is enabled on the articles and PAR2 services. Control uses Workers Issues for failures because outbound fetch spans can capture credentials carried in URL paths. [`workers/control/wrangler.toml:13`] `[observability.logs]` [`workers/control/wrangler.toml:15`] `invocation_logs = true` [`workers/control/wrangler.toml:11`] `redact_query_string = true` [`workers/control/wrangler.toml:19`] `enabled = false` [`workers/control/wrangler.articles.toml:16`] `[observability.traces]` [`workers/control/wrangler.articles.toml:17`] `enabled = true` [`workers/par2-repair/wrangler.toml:16`] `[observability.traces]` [`workers/par2-repair/wrangler.toml:17`] `enabled = true`
- **Deploy path:** every CI run runs the full checks; a push to main uploads the Worker bundle it tested. Release requires the repository SHA and staged-bundle digest variables plus an annotated `production-authorized` tag carrying that commit and digest. An active tag ruleset reserves writes to that ref for organization administrators. The production environment job verifies the upload's ID, run, name and digest before downloading it. It reads the live tag immediately before applying D1 migrations and before deploying each Worker version with the exact Git SHA. [`.github/workflows/ci.yml:6`] `branches: [main]` [`.github/workflows/ci.yml:126`] `needs: rust` [`.github/workflows/ci.yml:142`] `vars.PRODUCTION_RELEASE_SHA` [`.github/workflows/ci.yml:143`] `vars.PRODUCTION_RELEASE_DIGEST` [`.github/workflows/ops/production-authorization.sh:15`] `ref=refs/tags/production-authorized` [`workers/control/OPERATIONS.md:235`] `restrict creation, updates, and deletion of` [`.github/workflows/ops/tested-bundle.sh:15`] `.workflow_run.id == $run` [`.github/workflows/ci.yml:164`] `name: production` [`.github/workflows/ops/deploy.sh:34`] `bash "$authorization"` [`.github/workflows/ops/deploy.sh:35`] `d1 migrations apply DB` [`.github/workflows/ops/deploy.sh:40`] `bash "$authorization"` [`.github/workflows/ops/deploy.sh:41`] `--tag "$GITHUB_SHA"`
- **Environments:** production control uses dl.pyr8zdl.com with workers.dev and preview URLs off. Production and staging expose the dashboard and API under /downloads as well as root. The staging config has separate Workers, D1, R2 and Workflow bindings. [`workers/control/wrangler.toml:4`] `workers_dev = false` [`workers/control/wrangler.toml:5`] `preview_urls = false` [`workers/control/wrangler.toml:6`] `pattern = "dl.pyr8zdl.com"` [`workers/control/wrangler.toml:28`] `APP_BASE_PATH = "/downloads"` [`workers/control/wrangler.toml:111`] `[env.staging]` [`workers/control/wrangler.toml:121`] `APP_BASE_PATH = "/downloads"` [`workers/control/wrangler.toml:128`] `database_name = "nzb-control-staging"`
- **Backups:** a daily GitHub Actions job exports D1 to a private R2 bucket and verifies the uploaded archive. [`.github/workflows/d1-backup.yml:5`] `23 4 * * *` [`.github/workflows/d1-backup.yml:21`] `environment: production-backup` [`.github/workflows/ops/backup.sh:41`] `cmp --silent`

## Runtime & Architecture
- **100% pure Rust on Cloudflare Workers + R2 + Durable Objects + Workflows + D1.**
- **No Cloudflare Containers:** keep all downloading, yEnc decoding, parity verification/repair, and archive extraction inside Cloudflare Workers and Durable Objects.
  - Fan out NNTP article fetching and yEnc decoding across parallel Workers.
  - Shard PAR2 Reed-Solomon verification and repair across byte stripes in parallel Workers.
  - For compressed archives with dictionaries larger than a single Worker isolate's memory limit, use a Durable Object distributed RAM pool (`PagedWindow`) over internal RPC instead of spinning up containers.

## Naming & Rename-Proof Rule
- **Never hardcode the repository name or product brand name** inside Rust crate names, library identifiers, Worker source, UI text, API payloads, or tests.
- Always read display branding from a single configuration/environment key (`APP_NAME`, falling back to `"NZB Worker"`), and keep deployment-specific service identifiers confined to Wrangler configuration files only.

## Repository Hygiene
- **Never add a `README.md`.**
- **Never reference external Python newsreaders or upstream newsreader project names** anywhere in code, comments, tests, docs, commit messages, or PR titles/bodies.
- **Never commit secrets, credentials, proxy passwords, or tokens.**

## Storage Architecture
- Use **Cloudflare R2** as temporary download/repair staging with **16–32 MiB multipart chunks** (never store individual small articles as separate R2 objects) and automatically delete temporary staging artifacts on completion or cancellation.
- Support a **configurable final storage destination** editable at runtime in the Web UI: either permanent retention in **R2** or streaming upload to any **external S3-compatible provider**.

## Transport & Protocol
- Support both **Direct TLS** (via Cloudflare Workers runtime sockets) and an optional **SOCKS5 proxy + pure-Rust `tokio-rustls` end-to-end TLS** path so Usenet servers see a single outbound IP when desired.
- Implement pipelined NNTP (`AUTHINFO USER/PASS`, `MODE READER`, `STAT`, `ARTICLE`, `BODY`, `QUIT`) and WASM `simd128`-accelerated yEnc decoding.
- Provide standard `*arr`-compatible HTTP JSON API endpoints alongside a clean, reactive Web UI.

## Engineering Discipline
- Follow `/home/ubuntu/t3-handoff/T3-WORKING-MODEL.md` for task execution, reviews, and release gates.
- Run `cargo fmt --check`, `cargo clippy`, `cargo test`, and `wasm32-unknown-unknown` build checks locally before pushing.
- Keep GitHub Actions workflows lean with `concurrency` cancellation (`cancel-in-progress: true`).
