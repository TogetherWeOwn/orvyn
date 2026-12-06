# Security

Report vulnerabilities privately through GitHub:
[report a vulnerability](https://github.com/TogetherWeOwn/orvyn/security/advisories/new). The
[security policy](.github/SECURITY.md) covers disclosure and safe harbor.

The rest of this file is for agents and maintainers auditing Orvyn or triaging
reports. It defines who is trusted with what, which boundaries a real finding
crosses, and what is intended. The reasoning behind each boundary lives in
[architecture](docs/internals/01_architecture.md) and the [control Worker runbook](docs/operations/01_control-worker.md),
in their area.

## The model in one paragraph

Orvyn trusts the operator behind Cloudflare Access, the API key in `API_KEY`, the Cloudflare account and the GitHub environment secrets. The dashboard, its assets and the API check Access's signed assertion, and API routes also need the API key. Missing or partial Access settings deny every request outside local development. Articles, par2 and egress answer only service bindings. Provider and destination credentials are encrypted with `CONFIG_KEY` and never leave the Worker in a response. Logs redact query strings and keep invocation logs off. TODO(owner): what is out of scope (for example the content of NZBs users submit, or the news providers' own terms).


## How to audit and triage

- Name the precondition first: anonymous caller, an Access identity without the API key, an API client with the key, or the operator. TODO(owner): confirm the actor list.
- Read tests and comments beside the code before calling a behaviour a defect.
  They show author intent and are evidence, not a decision: a test can pin a
  behaviour nobody chose, and a comment can be stale. Only this file and the
  docs say what is intended. If only a test or comment supports a behaviour,
  report it and say so.
- Follow the claim to its effect. A guard in a caller, a schema, or a version
  check elsewhere often means the cited lines cannot do what the report says.
- Rate severity by what the attacker gains.
- Score severity with CVSS v3.1 and report it with GitHub's advisory levels: critical (9.0–10.0),
  high (7.0–8.9), moderate (4.0–6.9) or low (0.1–3.9).
- Check the reported commit against `main`. Reports often trail fixes.
- Prove a finding with a failing test at the lowest layer that shows it, as
  [Verifying](AGENTS.md#verifying) describes. Do not run a PoC against
  the production Workers, the staging Workers, D1, the R2 buckets or a configured news provider or any live environment; use a dev server on seeded data.
- Treat report attachments as untrusted. Extract them into an empty directory
  outside the worktree and read PoCs before running anything.
- Fix confirmed findings rather than filing them. Keep advisory details out of
  public PRs until the fix ships.
- When a boundary here changes, update this file and the internal doc that
  explains it in the same PR.
