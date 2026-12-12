# Orvyn

Orvyn is a private, pure-Rust Usenet download service on Cloudflare Workers.

## What makes Orvyn special?

- **Finished files are whole.** A job is done only when every article is verified, PAR2 repair succeeded and the unpacked files reached their destination. A failure says so; it never hands back a partial file as finished.
- **Standalone.** Orvyn shares no code, bindings or databases with other projects; anything that connects to it uses its generic API or webhooks.
- **Fast and cheap.** Make worthwhile cost improvements now.
- **Measured.** Requests carry an `x-request-id`, and telemetry records counts, never content or credentials.

## A note from Ricky

I like ambitious ideas, simple systems, and software that feels obvious. Do not preserve complexity just because it already exists. Do not introduce machinery because it looks architecturally impressive. Understand the real constraint, then fight for the smallest model that makes the correct behavior unsurprising.

Keep changes small and within scope. Fix the cause and leave code the next maintainer can change safely.
These defaults yield to the developer's explicit instructions.

## Terminology

Say owner for the person running Orvyn, client for a `*arr`-compatible program using the API, and we, us or maintainers for Ricky and the agents building Orvyn. Domain terms are in the [glossary](docs/internals/00_glossary.md).

## Shared machine and secrets

- Protect other projects' processes, ports and data. Never use `pkill -f`, pipe `pgrep` into `kill` or kill by name, path or worktree string. Your own agent's arguments include the worktree path. Kill only a PID you captured at spawn or the owner of your port from `ss -H -ltnp` after confirming `/proc/<pid>/cwd` is this worktree.
- Start builds and dev servers from your shell so they exit with your session. Never detach them unless asked. Stop background tasks through the harness that started them.
- Put extra Git worktrees next to this one, never in `/tmp`. Remove them when done.
- Keep API keys, provider and proxy passwords, destination keys and tokens in Worker secrets, encrypted D1 or GitHub environment secrets. Use the ignored `workers/control/.dev.vars` locally. Keep credentials out of commits, responses, logs, traces, PRs and comments.
- Never name external newsreader projects in code, comments, tests, docs, commits, PR titles or bodies.
- Seed at most 5,000 rows per disposable cloud D1. Run scale and timing work on local D1.

## Hit every surface

Before finishing Worker work, report which checks apply.

- **API.** A route, field or error change keeps the `*arr`-compatible API working for existing clients, at root and under `APP_BASE_PATH`.
- **Dashboard.** UI text stays translatable (the Spanish catalog ships with the assets).
- **Secrets.** A new Worker secret lands in `.github/scripts/deploy-workers.sh`.
- **Migrations.** Keep D1 compatible with the previous release. [Expand now and contract in a later release](docs/operations/03_release.md#migrations).
- **Docs.** Check whether the change makes existing guidance inaccurate. Follow [Documentation](#documentation).

## Deploys

Never deploy by hand. Every merge to `main` deploys production without approval.
For a [test site](docs/operations/00_development.md#test-sites), label the PR `preview`.
Follow the [release runbook](docs/operations/03_release.md) to watch or roll back a release.

## Verifying

- Before you push, run `cargo fmt --check`, `cargo clippy -p <crate> --all-targets -- -D warnings`, and `cargo test -p <crate>` for each crate you touched. Do not run workspace-wide checks unless asked. CI owns the full suite.
- Apply the [keep bar](docs/internals/15_testing.md#what-to-test) before committing a test. A single fix rarely needs its own test file.
- For user-visible Worker changes, the primary agent runs `test-workers` and walks the changed flow in a real client. Subagents do not launch dev servers. Inspect the rendered result and fix rough spots in layout, visual hierarchy and usability. Report the checks, their output and the smoke sections that ran.

## Pull requests

- Open a PR only on explicit request. A PR is done only when its `Check` is green.
- Follow the [PR template](.github/pull_request_template.md) for the title, evidence and agent attribution.
- One request is one PR. Split only when asked. Outside contributions follow [CONTRIBUTING.md](CONTRIBUTING.md#one-problem).
- When babysitting: watch the PR with your forge tooling and end your turn. Do not poll or sleep. Verify each bot finding against the source, fix real ones, dismiss false positives with a written reason. Stay quiet when nothing is new; stop when bots are green on the latest commit.

## Documentation

- Reserve `docs/internals/` for architectural decisions and their reasons, cross-component constraints and traps a maintainer could miss in the source. Most code changes need no internal doc edit.
- Link to the source. Leave out feature lists, field and method catalogs, constants, timeouts, migration numbers, control flow, file catalogs and PR summaries. The glossary defines shared vocabulary.
- When a documented decision or constraint changes, rewrite or remove the affected text. Do not append another account of the new behavior. A new internal page needs a distinct, durable reason to exist.
- `docs/user/` helps users accomplish tasks in the shipped product's voice, without implementation details or contributor tooling. Focus on what a feature does, how to start, and anything unintuitive—not descriptions of buttons, layouts, or UI tweaks.
- `docs/operations/` holds maintainer setup, release, and debugging runbooks. Keep end-user server instructions in `docs/user/`.

## Plans and work artifacts

- Do not commit implementation plans, research notes, or agent scratch files (keep temporary material outside the worktree).
- Track active maintainer work in its GitHub issue or project item; external proposals belong in Ideas discussions. A merged PR is the implementation record.

## Internal docs by area

Read the matching doc before changing code in that area.

| Area | Read first |
| ---- | ---------- |
| Architecture | [00_glossary.md](docs/internals/00_glossary.md), [01_architecture.md](docs/internals/01_architecture.md) |
| Testing | [15_testing.md](docs/internals/15_testing.md) |
| Operating the Workers | [01_control-worker.md](docs/operations/01_control-worker.md) |
| Deploys, previews and releases | [03_release.md](docs/operations/03_release.md), [00_development.md](docs/operations/00_development.md) |

## Taste

- Put pure logic in host-tested `crates/*`. Workers wire it to Cloudflare and pass work between stages. For CPU and memory limits, [fan out, shard or use the dictionary pool](docs/internals/01_architecture.md#no-containers).
- Inferred types over annotations. `unwrap()` and `unsafe` are the enemy.
- Security matters, but do not over-index on dev-mode or maintainer-only features. Read [SECURITY.md](SECURITY.md) before auditing or triaging reports.
- If a rule here fights the task in front of you, say so loudly and get a human sign-off before breaking it.
