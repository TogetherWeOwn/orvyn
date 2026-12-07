# Orvyn

Orvyn is a private, pure-Rust Usenet download service on Cloudflare Workers: four Workers (control, articles, par2, egress) built with worker-build for wasm32 with SIMD, plus D1, R2, Durable Objects and Workflows. It fetches and yEnc-decodes NNTP articles, verifies and repairs with PAR2, unpacks RAR, 7z and ZIP archives, and stores the result in R2 or an external S3 bucket. It offers a web dashboard and a `*arr`-compatible JSON API. Pure logic lives in `crates/*` and is unit-tested on the host. The Workers in `workers/*` wire it to Cloudflare.


## What makes Orvyn special?

- **Finished files are whole.** A job is done only when every article is verified, PAR2 repair succeeded and the unpacked files reached their destination. A failure says so; it never hands back a partial file as finished.
- **Credentials stay private.** Provider logins, API keys and destination keys stay in Worker secrets and encrypted storage, never in logs, commits or responses.
- **Standalone.** Orvyn shares no code, bindings or databases with other projects; anything that connects to it uses its generic API or webhooks.
- **Fast and cheap.** Pure Rust on wasm32 with SIMD; a cost improvement that is worth doing is done now.
- **Measured.** Requests carry an `x-request-id`, and telemetry records counts, never content or credentials.

## A note from Ricky

I like ambitious ideas, simple systems, and software that feels obvious. Do not preserve complexity just because it already exists. Do not introduce machinery because it looks architecturally impressive. Understand the real constraint, then fight for the smallest model that makes the correct behavior unsurprising.

Channel both "measure twice, cut once" and "yagni". Fight scope creep. Try to honor the dev's intent in both a minimal and realistic fashion.

The rest of this document is meant to help you navigate the codebase and make changes effectively. Think of these instructions less as "hard rules", more as "good defaults". The developer's preferences should be able to override anything here.

Of note: Most Orvyn changes come from AI agents running in T3 Code on a shared machine that also runs other projects' dev servers and agents. Be careful with processes, ports and data that are not yours. When you find a problem, fix its cause instead of working around it, and write code the next agent can read and change safely.

## Terminology

Say owner for the person running Orvyn, client for a `*arr`-compatible program using the API, and we, us or maintainers for Ricky and the agents building Orvyn.
- Domain terms (job, article, provider, lane, staging bucket, destination, PAR2 stripe, dictionary shard, stage receipt, test site, workerd smoke): [00_glossary.md](docs/internals/00_glossary.md).

## The ways to hurt yourself

1. **Killing by pattern.** Never `pkill -f`, `pgrep | kill`, or `kill` a PID you found by matching a name, path, or worktree string. Your own agent process has this worktree's path in its argv, and this machine runs several other dev servers at once. Kill only a PID you captured at spawn, or the owner of your port from `ss -H -ltnp` after confirming `/proc/<pid>/cwd` is your worktree.
1. **Committing a secret.** API keys, provider passwords, proxy passwords, S3 keys and tokens live in Worker secrets, D1 (encrypted) and GitHub environment secrets only. Never commit one, never echo one in a log, PR or comment. Gitleaks runs in CI.
1. **Naming an upstream newsreader.** Never reference external newsreader projects by name anywhere: code, comments, tests, docs, commit messages, PR titles or bodies. CI fails on the names it knows.
1. **Hardcoding the product name.** Orvyn must stay rename-proof: never put the repository or product name in crate names, identifiers, Worker source, UI text, API payloads or tests. Read it from `APP_NAME` (falling back to `"NZB Worker"`); deployment identifiers stay in the Wrangler configs.
1. **Reaching for Containers.** All work stays in Workers and Durable Objects. A memory or CPU limit is solved by fanning out, sharding or the dictionary pool, never by a container.
1. **Blowing the Wasm budget.** Control, archive and articles have raw Wasm size budgets. A new dependency in a Worker crate can push one over; `build-workers.sh` fails when it does.
1. **Using cloud D1 as a bench.** Seed at most 5,000 rows per disposable D1. Run scale and timing work on local D1.


## Hit every surface

The most common defect in this repo is a change that works on the path you tested and is missing everywhere else. Before calling Worker work done, walk this list and say which entries applied:

- **API.** A route, field or error change keeps the `*arr`-compatible API working for existing clients, at root and under `APP_BASE_PATH`.
- **Dashboard.** UI text stays translatable (the Spanish catalog ships with the assets) and reads the product name from `APP_NAME`.
- **Bindings and deploys.** A new binding, bucket, Durable Object class or secret lands in the Wrangler config for both production and `[env.staging]` (the template PR previews are made from), and in `.github/scripts/deploy-workers.sh` when it needs a secret.
- **Migrations.** A D1 schema change is a new numbered file in `workers/control/migrations`; the deploy applies it before deploying the Workers. Production deploys on merge, so it must be rollback-safe: expand now, contract in a later release. CI fails a drop or rename of anything the live code still uses and a `NOT NULL` column without a `DEFAULT`.
- **Budgets.** A Worker change keeps control, archive and articles within their Wasm size budgets.

- **Docs.** Check whether the change makes existing guidance inaccurate. Follow [Documentation](#documentation).

## Production deploy path

Merging a PR to `main` is the production deploy: `.github/workflows/deploy-production.yml` runs on every push to `main` (and by `workflow_dispatch` on `main` to redeploy), in the `production` environment whose only protection is a `main` branch policy. It builds the four Workers, applies D1 migrations, deploys egress, articles, PAR2 and control, and posts the `deploy / production` commit status; it times out after 15 minutes, and one deploy runs at a time. There is no staging deploy, exact-SHA dispatch, release reviewer or approval step. `release.yml` only tags the live commit with nightly and stable versions. Check the release after a deploy with `tools/obs-watch.py --watch-release "$SHA"` and fix forward, or roll back as in the [release runbook](docs/operations/03_release.md#recovering).

## Dev servers and test data

See [00_development.md](docs/operations/00_development.md) for setup, the checks CI runs, running the Workers locally, and test sites. Agent-specific rules:

- **Never deploy by hand.** Production deploys from `.github/workflows/deploy-production.yml` on every merge to `main`, with no approval step ([release runbook](docs/operations/03_release.md)); do not run `wrangler deploy` against production yourself. To run a change on Cloudflare before merging, label its PR `preview` for a `ts-orvyn-pr<N>` test site.
- **No containers.** Keep all work in Workers and Durable Objects ([architecture](docs/internals/01_architecture.md#no-containers)).

- **Process lifecycle:** Start dev servers, and builds from your own shell so they exit with your session—never detach with `systemd-run`, `nohup`, `setsid`, or `tmux` unless asked. Stop background tasks with your harness's own stop.
- **Secrets:** local Worker settings go in `workers/control/.dev.vars`, which git ignores. Never paste a key or token into code, tests, logs or a PR.
- **Cloud D1 is not a bench:** seed at most 5,000 rows per disposable D1; run scale and timing work on local D1.
- **Extra checkouts:** Put `git worktree add` next to this worktree, not in `/tmp`, and remove it when done.

## Verifying

- Before you push, run `cargo fmt --check`, `cargo clippy -p <crate> --all-targets -- -D warnings`, and `cargo test -p <crate>` for each crate you touched. **Do not run workspace-wide checks** (`cargo clippy --workspace`, `cargo test --workspace`) unless asked—CI owns the full suite.
- Iterate with `cargo test -p <crate> <name>` for one test and `cargo check -p <crate>` for the type check.
- Proof of a fix is not automatically a permanent test: commit a new test only when it clears the keep bar in [15_testing.md](docs/internals/15_testing.md) (zero new tests is valid, and almost never add a new standalone test file for a single bug fix). Follow [15_testing.md](docs/internals/15_testing.md).
- Give user-visible Worker changes one integrated pass in a real client: `test-workers` (primary agent only; subagents do not launch dev servers). Inspect the rendered result and walk the flow as a user using the feature—checking layout, visual hierarchy, and ergonomics—and fix anything rough until you are satisfied before handing back. Report the checks you ran and their output, and the smoke sections that ran.

## Pull requests

- Never make a PR unless the developer explicitly asks you to do so. Merging one deploys production, so a PR is not done until its `Check` is green.
- Conventional commit titles, plain language: `fix(par2): retry a failed stripe repair once`.
- Body: the problem in a sentence or two, then how you fixed it. In Verification, list your proof (including ephemeral repro output or captures); `Tests kept: none` is normal when a fix does not clear the keep bar. End with the model and harness that did the work.
- UI changes need before/after images; motion or timing needs a short video. Upload PR evidence to GitHub—never commit PR-only screenshots or assets.
- One request is one PR. Split only when asked. Outside contributions follow [CONTRIBUTING.md](CONTRIBUTING.md#one-problem).
- When babysitting: watch the PR with your forge tooling and end your turn. Do not poll or sleep. Verify each bot finding against the source, fix real ones, dismiss false positives with a written reason. Stay quiet when nothing is new; stop when bots are green on the latest commit.

## Documentation

Most code changes do not need an internal documentation change. Agents can read the code.

- `docs/internals/` is for architectural decisions and their reasons, constraints that span components, and implementation traps that are hard to discover from the source. Before adding a paragraph, ask what a maintainer would get wrong without it. If reading the relevant code answers the question, leave it out.
- Do not document every feature, enumerate fields, methods, constants, timeouts, or migration numbers, narrate control flow, maintain file catalogs, or append PR summaries. Anything that can drift will drift; types, tests, and code already record the implementation. The glossary defines shared vocabulary; it is not a feature index.
- A local reason the code can't show goes in a short nearby code comment. Use an internal doc when the reasoning crosses boundaries or needs context the code cannot carry well. Link to the relevant source instead of copying it.
- When a documented decision or constraint changes, rewrite or remove the affected text. Do not append another account of the new behavior. A new internal page needs a distinct, durable reason to exist.
- `docs/user/` helps users accomplish tasks in the shipped product's voice, without implementation details or contributor tooling. Focus on what a feature does, how to start, and anything unintuitive—not descriptions of buttons, layouts, or UI tweaks.
- `docs/operations/` holds maintainer setup, release, and debugging runbooks. Keep end-user server instructions in `docs/user/`.

## Plans and work artifacts

- Do not commit implementation plans, research notes, or agent scratch files (keep temporary material outside the worktree).
- Track active maintainer work in its GitHub issue or project item; external proposals belong in Ideas discussions. A merged PR is the implementation record.

## Where code lives

- `crates/core` (`nzb-core`): shared types and job rules. `crates/nzb` (`nzb-index`): NZB parsing. `crates/transport` (`nzb-transport`): NNTP, TLS, SOCKS5 and yEnc. `crates/storage` (`nzb-storage`): R2 and S3 multipart. `crates/par2` (`nzb-par2`): PAR2 verify and repair. `crates/unpack` (`nzb-unpack`): RAR, 7z and ZIP. `crates/window` (`nzb-window`): the paged dictionary window.
- `workers/control` (`nzb-control-worker`): the public Worker. Start at `src/lib.rs`; the API in `src/api.rs`, the pipeline in `src/pipeline/`, the queue in `src/coordinator.rs`, the dashboard in `ui/`, D1 migrations in `migrations/`. It also builds the articles Worker (`wrangler.articles.toml`, `articles.mjs`) and the archive module (`build-control.sh`).
- `workers/par2-repair` (`par2-repair-worker`) and `workers/egress` (`nzb-egress-worker`): the service-only Workers.
- `vendor/`: patched archive crates (`unrar-rs`, `sevenz-rust2`, `lzma-rust2`).
- `ops/`: workerd smoke, the release proof harness, the dashboard browser check and D1 fixture tools. `tools/obs-watch.py`: the observability check.
- `.github/scripts`: Worker build, production deploy and PR preview deploy, the migration check, D1 backup, alerts and the test-site sweep.


### Internal docs by area

Read the matching doc before changing code in that area; code review enforces them.

| Area | Read first |
| ---- | ---------- |
| Architecture | [00_glossary.md](docs/internals/00_glossary.md), [01_architecture.md](docs/internals/01_architecture.md) |
| Testing | [15_testing.md](docs/internals/15_testing.md) |
| Operating the Workers | [01_control-worker.md](docs/operations/01_control-worker.md) |
| Deploys, previews and releases | [03_release.md](docs/operations/03_release.md), [00_development.md](docs/operations/00_development.md) |

## Taste

- Complexity belongs in `crates/*`, which are pure and tested on the host. The Workers only wire them to Cloudflare and pass work between stages.
- Inferred types over annotations. `unwrap()` and `unsafe` are the enemy.
- Default to no comment. Write one only for a constraint, external quirk, or invariant the code can't show (1–4 lines max; reviewers enforce this).
- Security matters, but do not over-index on dev-mode or maintainer-only features. Read [SECURITY.md](SECURITY.md) before auditing or triaging reports.
- If a rule here fights the task in front of you, say so loudly and get a human sign-off before breaking it.
