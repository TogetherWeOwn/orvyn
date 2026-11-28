# Engineering Guidelines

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
