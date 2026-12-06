# Control Worker

Run the commands from the workspace root. Install the matching build tool for this checkout with
`cargo install --locked worker-build --version 0.9.0 --root "$PWD/target/lane-tools/worker-build"`.
In the same shell, run `export PATH="$PWD/target/lane-tools/worker-build/bin:$PATH"` before building or deploying.

## Local Worker

Apply the D1 migrations and start the Workers with Wrangler.

```sh
wrangler d1 migrations apply DB --local -c workers/control/wrangler.toml
wrangler dev --local -c workers/control/wrangler.toml \
  -c workers/control/wrangler.articles.toml -c workers/par2-repair/wrangler.toml \
  -c workers/egress/wrangler.toml
```

Set `API_KEY` and `CONFIG_KEY` in the ignored `workers/control/.dev.vars`
file. Use a fresh random API key and a Base64-encoded 32-byte encryption key.
Set `CF_ACCESS_DEV_BYPASS=true` in that file for local HTTP development on
`localhost`, `127.0.0.1`, or `[::1]`. Both Access settings must be absent.
API routes still require the API key.
Set `APP_NAME` there or as a Worker variable to customize the dashboard title.
Set `APP_BASE_PATH` to an optional mount such as `/downloads`. Use a leading
slash and slash-separated segments made of letters, numbers, underscores, or
hyphens. The dashboard is at `/downloads/` and the compatibility API is at
`/downloads/api`. Root routes remain available to existing clients. The
Cloudflare Access application must cover both paths.

## Local checks

Install the required pre-push hook from the workspace root in each checkout
or linked worktree. Setup preserves the existing Git hooks.

```sh
.githooks/install
```

Fetch `origin/main` before pushing from a clean checkout of the commit being sent.
The hook needs Python 3.11+, Gitleaks, and stable Rust with rustfmt and Clippy. Rust changes also need the
`wasm32-unknown-unknown` target. For Worker builds and smoke, put Node 24 and
`worker-build` 0.9.0 on PATH.

The hook scans outgoing commits with Gitleaks and checks Rust formatting.
It lints and type-checks changed crates for the host and Wasm targets and
runs their library unit tests. It builds affected Worker bundles without
wasm-opt and compares their raw Wasm size with the same Control and Articles
limits as CI. Because wasm-opt only shrinks a module, a raw size within the limit
passes. The hook runs the optimized build only for a module whose raw size is over
its limit, and CI repeats the optimized build as the final size gate.
When `t3-server-busy` reports a busy server, the hook runs the Clippy, unit test and
Worker build steps in one `t3-boat-offload` session instead of locally. It falls back
to local runs when the tool is missing or Boat cannot start a session. Set
`T3_HANDOFF_BIN` to look for both tools in another directory. Worker file changes also
run the three workerd smoke shards against the local bundles.
Run `python3 ops/pre_push.py` before prereview to check the branch against
its merge base with `origin/main`.

The hook builds through `ops/cargo_slot.py`. Intermediate build output goes to
shared slots under `~/.cache/cargo-slots`, so each worktree keeps only final
artifacts in `target/`. Each running build locks its own slot, so builds never
wait for each other. Run `python3 ops/cargo_slot.py install-shim` once per host
so plain `cargo` in a worktree uses a slot too. `status` lists the slots and
`prune` removes stale build units.

To run only smoke, use `bash ops/workerd-smoke.sh` for a local build that
skips the size-optimization pass.
For CI artifacts already built from the current source, use
`bash ops/workerd-smoke.sh --built`. Add `all` after `--built` to run the daily
CI variant, which runs the sections in sequence on the same fixtures.
The smoke exercises Direct Unpack before a later RAR volume commits, PAR2
recovery of damaged and obfuscated volumes, 128 MiB RAR and 1 GiB 7z
dictionaries, and stubbed NNTP, S3, RSS and webhook endpoints. Set
`NZB_SMOKE_BYTES=2147483661` for a 2 GiB multipart transfer or
`NZB_SMOKE_ACTIVE=1` to exercise active pause, resume, and cancellation. The
window unit test additionally simulates 50 GiB of logical decoder history.

## Cloudflare Access

Place the control route behind a Cloudflare Access application. Set
`CF_ACCESS_TEAM_DOMAIN` to your team domain, such as
`https://team.cloudflareaccess.com`, and `CF_ACCESS_AUD` to the application's
AUD tag. The Worker checks Access's signed assertion on the dashboard, its
assets and the API. Missing or partial configuration denies requests outside the
explicit local development case.

For automated API clients, use an Access policy that accepts a service token or
another noninteractive Access identity. Configure the client or its gateway to
present that credential in addition to the Worker API key.

## Dashboard language

Dashboard preferences support English and Spanish as a shared default or a
browser override. Compatible clients can read or set the shared `misc.language`
value as `en` or `es`. Use `mode=translate&lang=es&value=Queue` for one message
or omit `value` for the catalog. Omit `lang` to use the shared default.

## Staging reconciliation

Administrators can find unowned NZBs and temporary objects from Settings or
`mode=status&name=orphans`. Use `kind=index` or `kind=artifact` and follow the
returned `cursor` when present. Objects with a D1 job are excluded. The
compatibility mutations use POST and take exact IDs in `value`.
`add_orphan` and `add_all_orphan` rebuild valid original NZBs as new paused
jobs under current category settings. Artifacts and grab fragments alone lack
the state required to resume a workflow. `delete_orphan` and
`delete_all_orphan` remove objects for selected unowned IDs. Bulk requests
accept up to eight IDs. A `more` result means the same ID has more objects
to delete. The age-based staging sweep still runs automatically.

## Bindings and storage

The Worker configuration uses the Workers Paid CPU and subrequest budgets for
large jobs. Use the development runtime to check the bindings and pipeline
before deploying.

Control and articles share the D1 database in their Wrangler configs. Both
need the same `CONFIG_KEY` Worker secret. Set `API_KEY` on control. Keep the
article and repair Workers service-only. Production control serves
`https://dl.pyr8zdl.com` behind Access.

Set the staging bucket's incomplete multipart expiry to one day. Enable
incomplete multipart expiry on each final bucket, including an external S3
target. When a workflow stops, the queue aborts journaled staging uploads and
removes temporary objects. For unsuccessful jobs it also aborts journaled final
uploads and deletes their output keys. Bucket lifecycle rules cover uploads
whose IDs never reach D1. The scheduled handler sweeps orphaned job artifacts, NZBs, and
benchmark objects older than 24 hours while protecting jobs that can still run.

Set the completed path to the location where connected media managers can read
the destination bucket. The history API returns that path plus the object
prefix, which includes the category and the unique job ID. A media manager
needs a bucket mount or equivalent filesystem mapping to import the files.
Use **Settings → Completed downloads** to choose Cloudflare R2 or External S3.
Enter the provider's HTTPS endpoint, signing region, bucket, and credentials.
Enable virtual-hosted addressing when the bucket is part of the hostname.
For Cloudflare R2's S3 endpoint, use path-style addressing and region `auto`.
Jobs capture the destination when they start.

For a media client that can copy from a read-only source, configure a bucket
mount on its host with a bucket-scoped read credential. For example, configure
an S3-compatible rclone remote using the selected destination's endpoint and
region, then mount its bucket at the client's download mount point.

```sh
rclone mount completed-remote:bucket /mnt/worker-downloads --read-only --vfs-cache-mode off \
  --exclude '/_duplicates/**' --exclude '/_indexes/**'
```

If the Worker reports `/downloads/complete`, map that remote path to
`/mnt/worker-downloads` in the media client for the same download client host.
Make the mount visible inside the media client's runtime and enable completed
download handling. With a read-only mount, use copy import and disable
client-side source deletion. Test the client's Access-authenticated API
connection, then submit a known release and verify the client imported the
file from the exact `storage` directory reported in history.

ZIP, RAR and 7z intake accepts up to 24 members in a single-volume archive.
NZBs have a 2 MiB per-index limit and the bundle has an 8 MiB decoded limit.
Public HTTPS grabs return a job ID before fetching. A grab can contain one
NZB, including one member from a ZIP, RAR or 7z archive. Upload archives with
multiple indexes as files. A transient fetch failure
gets up to three attempts. Failed grabs show the error in history and can be
retried with the same ID. The Worker encrypts the URL while it needs it for
retry and clears it after a successful grab or deletion. The history archive
retains failed jobs for retry, and restored rows stay visible until archived
again. If duplicate index backups are enabled, rejected indexes go to
`_duplicates/` in completed R2, even for an external final destination. These
indexes can contain archive password metadata. Exclude this prefix and
`_indexes/` from client mounts. A bucket lifecycle rule can expire duplicates.

Before rolling back to a build that predates migration 0010, record any timed
pause and let URL grabs and the jobs they created finish. If work must be
recovered after rollback, use
the verified pre-deploy D1 bookmark or re-submit any affected source URLs.
Reset a lingering manual pause after rollback when it came from a timer.


RAR and 7z LZ dictionaries up to 1 GiB can use the internal dictionary
binding. Decoders keep up to four 2 MiB pages resident per paged dictionary.
Dictionary shards cache their last page and use private Durable Object storage
to preserve history through idle eviction. Each extraction uses fresh shard
IDs. Completion, failure and cancellation release touched shards, with a
three-hour alarm to cover interrupted cleanup. RAR PPMd and 7z PPMd keep the
smaller local memory cap.

Direct Unpack uses NZB subjects to recognize volumes. ZIP and 7z can start
when their catalog-bearing volumes arrive. Large resumable RAR5 jobs can start
extracting into an R2 multipart upload on the first volume, which locks the
job's name and category. Publication waits for verification. If PAR2 replaces
any extracted input, the workflow extracts the repaired archive again.

History actions can archive a job, permanently remove its history entry, or
remove the history entry and files. Completed-file removal requires an
administrator and covers the exact keys recorded by publication in R2 or the
original S3 destination. Earlier downloads without a publication manifest can
still be removed from history. Their files need to be removed at the destination.
The compatibility command is `mode=history&name=delete`. Pass job IDs in
`value`, use `value=filtered` with filters, use `value=page` with the displayed
`nzo_ids`, or use `value=all` for the whole matching view. Set `archive=1` for
archived history and `del_files=1` to include completed files. The response
returns the accepted job IDs. Background cleanup processes up to 24 recorded
keys per job in a batch. For S3 it issues up to four deletes at a time against
the destination saved at publication, even after a settings change. A missing
S3 key counts as deleted. If a delete fails, cleanup waits for the batch to
settle and retries the recorded keys after five minutes. R2 uses a single bulk
delete for each batch.

Server tiers run from 0 through 7. Within a tier, the configured order breaks
ties by default. Enable parallel downloads within a tier to share requests among
its providers before falling back to higher tiers. The article Worker routes each
provider to a shared Durable Object that owns its NNTP connections. Article
Worker invocations decode batches in parallel. Known aliases share the lowest
configured connection cap. A provider that reports a connection limit or an
account that fails authentication cools down while the downloader tries backups.
Provider quotas start on the first day of each UTC month. The quota counts wire
bytes plus the configured starting usage. It stops admission of new article
batches once the limit is reached. Batches already admitted can finish. Resetting
server statistics and resetting its quota affect their own counters.
Category defaults control priority and the output directory.
Enabled RSS and Atom feeds are checked at the configured interval or on demand
using the feed rules below. Feed URLs, webhook URLs and the archive password list are stored
in the encrypted configuration. Webhook receivers may receive a retry with the
same `Idempotency-Key` header.

The optional **Outbound proxy** routes RSS and Atom, URL grabs, indexer calls,
webhooks, service notifications, the network self-test, and external S3 through
SOCKS5. Usenet servers that use direct TLS inherit it. A server with its own
SOCKS5 route keeps that route. Use a proxy you trust with its optional login.
HTTPS integrations resolve through Cloudflare's public DNS resolver and tunnel
to a public address. TLS verifies the original hostname and the integration's
existing redirect policy still applies. If the proxy fails, those requests
fail closed. Cloudflare Access verification and account analytics continue to
use their existing Cloudflare control-plane routes.

## Staging and production releases

The default Wrangler targets are the existing production services. Stage with
`--env staging` on all four configs. Provision the D1 database and two R2
buckets named in those blocks. Staging uses its own Workflow, Durable Objects,
and service bindings, with Cron disabled. For remote smoke tests, give
staging control a separate Access-protected custom domain using
`--domains "$STAGING_HOST"`. Configure the staging Access settings, a fresh
API key, and a fresh shared control/articles encryption key. Composed
publication is on in staging too: set staging control's `R2_S3_ACCOUNT_ID`,
`R2_S3_ACCESS_KEY_ID` and `R2_S3_SECRET_ACCESS_KEY` secrets from a separate R2
token scoped to exactly the staging buckets. Use synthetic fixtures and keep
external integrations disabled.

On a push to `main`, **Rust CI** reuses a Worker bundle if a complete PR run
tested the same Git tree with the whole workspace. Otherwise, it runs the full
checks and builds a bundle. A pull request tests only the workspace packages
its diff changes and every package that depends on them, builds Workers only
when a package changes, and reuses a passed **Rust checks** result for the
same merge commit, so such a run never supplies a main bundle. **Rust checks** records the source run, artifact ID, and digest. Its
summary also records both tree hashes when it reuses a PR bundle. Staging and
production fetch the exact selected artifact and check its digest. Production
also verifies the artifact's provenance before deploying it.

In a checkout of the main SHA, use the completed main run and the attempt that
selected the bundle. Give the staging caller a read-only token with Actions
access (the job's `GITHUB_TOKEN` when running in Actions). With Wrangler 4.169.0:

```sh
receipt=$(bash .github/workflows/ops/fetch-tested-bundle.sh "$REPO" "$SHA" "$RUN_ID" "$BUILD_ATTEMPT")
unzip -oq "$(jq -er .archive <<< "$receipt")" -d workers
jq -er .digest <<< "$receipt"
export WRANGLER_BUILD_PREBUILT=1
wrangler d1 migrations apply DB --remote --env staging -c workers/control/wrangler.toml
wrangler deploy --env staging -c workers/egress/wrangler.toml
wrangler deploy --env staging --keep-vars -c workers/control/wrangler.articles.toml
wrangler deploy --env staging --keep-vars -c workers/par2-repair/wrangler.toml
wrangler deploy --env staging --keep-vars --domains "$STAGING_HOST" -c workers/control/wrangler.toml
```

The receipt and digest-checked archive are cached under `${XDG_CACHE_HOME:-$HOME/.cache}`
by repository, SHA, main run, and attempt. The first fetch reads the attempt
and artifact metadata, then downloads the selection record and the Worker
bundle. Reuse before expiry makes zero GitHub requests. For a pending run,
use the workflow completion notification and then fetch the tested bundle.

From a staging Access client, verify the dashboard and authenticated API
respond, and run the synthetic benchmark for a write/read/cleanup smoke test.
Publish a single-volume stored ZIP holding a 32 MiB member to R2 (archives
whose volumes are all 5 MiB or smaller are never composed). Once it completes,
confirm the staging completed bucket shows `UploadPartCopy` operations in its
R2 metrics for that minute and that control logged no `copying` warning.
Record the SHA, staging smoke, and release review before authorizing the SHA.
Review any pending schema migration and rehearse its undo in isolation first.
Keep the production gate closed for feature SHAs until the final cut.

The GitHub `production` environment restricts deployments to `main` and
disables administrator bypass. The CI release gate requires two repository
variables set by a repository administrator: `PRODUCTION_RELEASE_SHA`, the full
reviewed SHA, and `PRODUCTION_RELEASE_DIGEST`, the SHA-256 digest of the staged
Worker bundle. It also requires a live annotated tag `production-authorized`
pointing directly at that commit, with the single-line message `sha256:<digest>`.
Keep the **Production release authorization tag** ruleset active. It must
restrict creation, updates, and deletion of `refs/tags/production-authorized`,
with only organization administrators allowed to bypass it. A writer could
otherwise recreate the tag after revocation while a deploy still holds its
original variables. After the release review approves, an organization
administrator sets both variables and publishes the tag:

```bash
git tag --annotate --no-sign --message "sha256:${DIGEST#sha256:}" production-authorized "$SHA"
git push origin refs/tags/production-authorized
```

Rerun the **Check production release SHA** job and its dependents in the
original push run. That rerun keeps the Rust check's artifact ID and digest
and deploys the staged bundle. Use the workflow completion notification to
verify the result. A full workflow rerun can select a different bundle. Stage
and authorize it again if the digest changes.

To revoke authorization, delete the remote tag first with
`git push origin --delete production-authorized` and clear both variables.
A running job reads the tag immediately before invoking each production
command and stops on a missing, unreadable, or mismatched tag. A command
whose check already passed can still reach Cloudflare.
Cancel the run as well, then check whether any write completed and follow the
rollback plan if needed. After a successful release, delete the remote tag and
clear both variables. Delete your local copy of the tag before creating a new
one. If the seven-day artifact has expired, revoke authorization, rerun all
jobs, and repeat staging and release verification using the resulting artifact.

Set `CLOUDFLARE_ACCOUNT_ID` as an environment variable. Have the
Operator provision `CLOUDFLARE_API_TOKEN` as an environment secret with
Workers Scripts Edit, D1 Edit, and permission to update the production custom
domain. The release watch also uses this token for Workers deployments,
Account Analytics Read and Web Analytics site access. Store the alert URL
in the `OPS_ALERT_WEBHOOK` environment secret.
Create a Cloudflare Web Analytics site for the production hostname with manual
snippet installation and automatic injection off. Store its public site token in
the production environment secret `WEB_ANALYTICS_SITE_TOKEN` before the release.
The protected job installs it with the bundle. On staging, supply a site token
for the staging hostname when deploying control. Verify that the dashboard and
HTML errors each contain one beacon, the browser can POST to the
collector, and a Worker-generated error shows the ID from `X-Request-ID`.
Set `CLOUDFLARE_OBSERVABILITY_TOKEN` in the production environment to an
account-scoped Workers Observability Read token for the release watch.

**Deploy production** waits for Rust checks and release authorization. It
rechecks the tag while verifying the tested bundle and immediately before each
Worker deploy. Before migrations, it checks the live tag and the tip of `main`
in one GraphQL request. The workflow uses its own `GITHUB_TOKEN` for these
reads and the artifact metadata check. The job records the current
versions and D1 Time Travel bookmark, applies D1 migrations, and then deploys
egress, articles, PAR2, and control in that order. The workflow summary records the
revision, attempt, and verified serving version of each Worker. Each Worker
version carries the full Git SHA and a link back to the run. A first proof
against the existing deployment should use an approved operations-only
revision. After deployment, the protected job verifies all four serving
versions against the Git SHA and runs `tools/obs-watch.py --watch-release SHA`.
It checks invocation failures every five minutes and evaluates the full
30-minute window after two minutes of ingestion time. The Actions summary
shows the verdict and the step log contains its JSON. Continue the production
hostname health probes during the watch. Record the run and the verdict in the
release thread. Investigate failures immediately and use the protected
rollback procedure for a regression.

For a read-only investigation, set `CLOUDFLARE_ACCOUNT_ID`,
`CLOUDFLARE_ANALYTICS_TOKEN` (Account Analytics Read with Web Analytics site
access), and `CLOUDFLARE_OBSERVABILITY_TOKEN` (Workers Observability Read).

```sh
tools/obs-watch.py
tools/obs-watch.py --from 2026-12-04T20:20:00Z --to 2026-12-04T20:55:00Z \
  --version "$WORKER=$VERSION_UUID" --request-id "$REQUEST_ID"
```

The default window is the last 30 minutes ending two minutes ago. Repeat
`--version` to select several exact Worker versions. Match the same UTC bounds
and version filters in Workers Analytics. The error rate is the fraction
`errors / requests`, CPU percentiles are milliseconds, and
`exceededResources` is the count of that invocation outcome. Logs and spans
are retained event counts. RUM covers the dashboard entry paths on the
production hostname over the same time window because the beacon does not
carry the Worker version. It reports milliseconds for LCP and INP, the CLS
score, and eligible sample counts. A missing percentile or error rate is
`null`. Sparse browser and service activity is normal. Worker errors, no
invocation samples, provider read failures, or an unresolved requested ID
produce `FAIL` and exit 1.

#### Attributing runtime disconnects

For Control HTTP, join Workers Logs on the serving version and the platform
request ID. The Control event with `status: 0` records the reference and the
allowlisted route before handling starts. The event with
`result: "response_ready"` records the HTTP status after Control prepares the
response and adds `X-Request-ID`. Match that reference to the caller's
`X-Request-ID` or the ray ID in zone analytics when available. A prepared
response can coexist with a disconnect during delivery. An observed
disconnect with only a start event identifies the interrupted route. Treat
a missing prepared event alone as insufficient evidence of cancellation.
The `--request-id` lookup reports the prepared response when available and
returns `status: 0` when only the route start is retained.

For a Workflow, use the platform request ID to identify an invocation's
`DownloadPipeline.run` and step events. A `status: 0` step event identifies the
attempted step by its name and hashed reference. Compare the attempt with the
Workflow's step and instance status. A later successful retry or completed
instance does not settle the outcome of an earlier invocation. The step
reference stays the same across retries, so keep the platform request ID and
attempt timing when correlating events.

Keep `clientDisconnected` counts from Workers Analytics grouped by service,
serving version, runtime event type and response status. Workers Analytics
does not supply per-invocation IDs. Leave those counts aggregate-only where
they cannot be joined to retained runtime evidence. In particular, a
successful Egress probe has a caller HTTP 200 and a matching `egress_ref`
in the Egress completion log even when RPC invocations in that window are
counted as `clientDisconnected`. A zero Worker response status or an Egress
RPC disconnect count alone does not establish an abandoned caller.

Control passes opaque integration and S3 requests to the private `EGRESS`
service as RPC arguments. Each Egress call writes a structured log with
`ref`, `route`, `status`, `outcome` and `duration_ms`. Retained
`outbound.fetch` spans carry the same reference in `request.id`. A status
of 400 with `invalid_request` means Egress rejected the request before
dispatch. A status of 502 with `transport_error` means no upstream response
arrived. The Worker Loader runs the native HTTP fetch
in a fixed transport isolate with no telemetry destination or tail. Keep
requests in RPC arguments across both boundaries so opaque URLs never appear
as invocation URLs. Keep the relay private, keep redirects manual, and use
fixed messages for runtime errors that could contain a destination URL.

Run `GET /api/admin/egress-probe` with an admin Cloudflare Access identity
and the active full API key in `X-API-Key`. The probe sends a fixed HEAD
request to Cloudflare's public robots.txt through the same relay, with no
member data or caller headers. HTTP 200 means the target returned 2xx.
HTTP 502 means the probe failed. A 503 from Control means the relay did not
return a probe result. Match the response body's `egress_ref`
to the Egress log's `ref` and the span's `request.id` on the serving
version. Production traces are sampled at 5%, so repeat the probe with
fresh HTTP requests to obtain a retained span.

Verify changes on an isolated site with distinct synthetic values in the URL
path, query, credential headers and body. Confirm the fixture received every
value, then export the complete correlated span events and Worker logs from
Cloudflare. Keep raw exports and canaries in private scratch storage. Run
`ops/prodproof/check_egress_telemetry.py` with `--canaries`, `--logs`,
`--traces` and the export's `--row-limit`. Require the exercised operations
with `--expect-span WORKER NAME`, including Egress `outbound.fetch`. Use
`--forbid-span WORKER fetch` for Egress. Supply encoded credentials sent on the
wire as separate canaries. Record the scanner summary and delete the test site.

### Dashboard Web Analytics browser check

Deploy the Control bundle to an isolated `ts-*` test site with
`workers_dev = true`, `routes = []`, and preview URLs disabled. Configure
`APP_BASE_PATH = "/downloads"`, the fixture host allowlist, a Cloudflare
Access service-token policy, and a Web Analytics site for the test hostname
with automatic injection off. Bind its token as `WEB_ANALYTICS_SITE_TOKEN`
and keep the normal `UI_ASSETS` configuration. Bind a fresh fixture D1 database
as `DB` and per-site buckets as `STAGING` and `COMPLETED`. Set fixture-only
`API_KEY` and `CONFIG_KEY` secrets. Apply the repository's D1 migrations, then
load the synthetic completed job from the repository root.

```sh
wrangler d1 execute DB --remote --config "$FIXTURE_CONFIG" --file ops/rum-matrix/fixture-job.sql
```

In the fixture bundle, copy `ops/rum-matrix/fixture-entry.mjs` next to
`entry.mjs`. Set the fixture config's `main` to `fixture-entry.mjs` and add
`entry.mjs` to its ESModule rule. The fixture entry removes the Access
assertion for the two 401 navigations after the edge has authenticated them,
so those navigations reach Control's own HTML error handler.

Supply the fixture's `CF_ACCESS_CLIENT_ID`, `CF_ACCESS_CLIENT_SECRET` and
`RUM_FIXTURE_API_KEY` (the fixture's `API_KEY`) through the environment.
Run the check from the repository root with Node.js 20 or later.

```sh
npm --prefix ops/rum-matrix ci
npm --prefix ops/rum-matrix exec -- playwright-core install chromium
npm --prefix ops/rum-matrix run check -- "$FIXTURE_ORIGIN"
```

The JSON receipt covers the 200, 401 and 404 HTML responses at both `/` and
`/downloads/`. Each case requires one initial beacon accepted with HTTP 204
and no enforcing CSP violations. Error pages must display the matching
`X-Request-ID`. For each dashboard case the check then unlocks the dashboard,
opens the History job details, waits for audit and file activity, and returns
to Queue in the same document. With the queue empty and no dialog open it then
counts `/api/jobs` requests over a 60 s window (at most 6; an idle dashboard backs
off to a 10 s poll) and clicks Pause queue and Resume queue to confirm each
mutation refreshes at once and polls again one refresh interval later. It
inspects collector POSTs through the final tab hide for the probe query value
and fixture job identifiers. The receipt records statuses and failures without
recording collector bodies.

The check verifies the loaded script and stylesheet are immutable and their
URLs carry fingerprints derived from their bytes. Both mounts must report
the same asset digests. To verify commit neutrality, deploy the same dashboard
sources under two different commit tags on the fixture and compare the
`assets` entries in both receipts.

Record the receipts, then delete the fixture Worker, Access app and service
token, Web Analytics site, D1 database and R2 buckets.

### Batch compatible pull requests

1. Select compatible PRs for the same release. Check their diffs and staging
   receipts together for conflicts in behavior and rollback. Give schema,
   credential, and release-gate changes separate cuts. Before each squash,
   verify the exact head, required checks, tier approvals (both T0 approvals
   for T0 changes), clean mergeability, and resolved review conversations.
2. With strict status checks disabled, ordinary merges do not acquire a lease.
   Check for an active protected cut before advancing `main` and coordinate
   with its writer if one is active. Squash independent eligible PRs in
   parallel through the repository's GitHub App, with a pinned head for each
   PR: `gh pr merge <number> -R "$REPO" --squash --match-head-commit <reviewed-sha>`.
   Verify each squash on `main` and record its SHA and merge time. Recheck any
   rejected merge against the new tip before retrying.
3. Coordinate with the current release writer. After the eligible PRs land,
   take one protected cut from the newest `main`. Check the live lease with
   `t3-reconcile --merge-window-status --json`, wait for the holder to release
   it, then use `--acquire-merge-window <product> <draft-pr> --ttl-min 60
   --reason <batch-identifier>`. Anchor the lease on a separate positive-number
   PR and keep it open and in draft through release of the lease. The
   reconciler pauses other auto-merges while the lease is active. Coordinate
   manual merges with the cut writer. Record the original acquisition time and
   renew before the 60-minute maximum expires using the same PR and reason.
   If the lease lapses, stop and recheck `main` and the release state.
4. Confirm the tip contains the intended squashes and has its own main push
   run. Cancel superseded Rust CI runs still queued for older main push SHAs,
   after confirming they belong to the same workflow and none owns a protected
   attempt. Record the final main SHA, run, build attempt, artifact ID, and
   digest selected by green CI. Stage that bundle for the release smoke.
   Repeat affected acceptance checks when the merged tree changes what the
   PRs exercised. Use isolated `workers.dev` sites with fixture-only resources
   for those checks and verify their cleanup. Record rollback versions and
   obtain independent release approval for the pinned SHA and digest. Once the
   previous writer finishes its watch, recheck the tip, authorize only that
   pair, and rerun **Check production release SHA** and its dependents. If
   `main` advances before deployment, revoke any authorization, cancel any
   pending protected attempt, and reverify the new cut before authorizing it.
5. After the protected deploy succeeds, verify all four Workers serve the
   pinned SHA at 100%. Revoke authorization and verify on GitHub that the tag
   and both release variables are absent. Record the readback and revocation
   times before releasing the batch lease with `--release-merge-window
   <product> <draft-pr>`. Record the release time and verify the batch lease
   is gone.
   If deployment, readback, or revocation fails, resolve the production state
   before handing the lease over. Revoke authorization, stop pending writes,
   and follow the rollback plan for a partial or unhealthy rollout.
6. The same writer owns production through at least 30 minutes of dashboard,
   authenticated API, and Worker health monitoring and one successful run of
   each scheduled job that runs on the deployed version, including Control's
   15-minute maintenance cron. Ordinary merges can resume once the cut lease
   is released. The next production deploy waits for this watch to pass.
   Roll back on a regression and record the outcome.

Record the reviewed heads, their merge times and squash SHAs, the final
bundle identity, staging and approval receipts, protected run and attempt,
serving versions, revocation readback, and watch outcome. To measure time
saved, record when the next PR is ready and when its merge can start given
the lease and any other merge blockers. Compare that time with the later of
the watch completion and the same PR's readiness under a watch-held lease.
For the first exercise, confirm the next PR is ready at lease release and
require at least 30 minutes between the two times. Record the next lease
acquisition or merge timestamp when available.

### Release proof harness

`ops/prodproof/prodproof.py` runs the staging and production acceptance proof
without manual steps. It needs Python 3.11+, `par2`, `7z`, `lego`, `sudo -n
iptables`, and an operator config outside the repository
(`$PRODPROOF_CONFIG`, default `~/.config/prodproof/config.json`). The config
holds references to secret files, the fixture origin address, the firewall
chain, and per-target lock files. Worker, D1, bucket and Workflow names come
from the Wrangler files.

```sh
python3 ops/prodproof/prodproof.py preflight --target staging --sha "$SHA"
python3 ops/prodproof/prodproof.py run --target production --sha "$SHA" \
  --case zip --case repair --case 7z --watch 30
python3 ops/prodproof/prodproof.py recover "$RUN_DIR"   # after a crash or kill -9
```

`run` holds the target's acceptance lock and checks several things before it
changes anything:

- the target URL is a custom domain of that environment's control Worker, and
  that Worker's live D1 and R2 bindings are the ones the run reads and audits;
- all four Workers serve 100% of `$SHA`;
- the queue is idle;
- no integrations, history limit or transfer quota are configured.

It builds deterministic SHAKE-256 fixtures. `repair` ships a damaged ZIP with
PAR2 recovery, and `--case DIR` accepts any directory with an `expected.json`.
It publishes the fixtures from a temporary authenticated NNTP/TLS origin, with
a DNS-only name under `<label>.<zone>`, one firewall rule, and a CA wildcard
certificate for `*.<label>.<zone>` that every run shares. The certificate is
kept under the config's `acme_path` (default `~/.local/state/prodproof/acme`)
and requested only when it is missing, does not match its key, or has less than
14 days left, because the CA limits new certificates per registered domain each
week. `<label>.<zone>` and every name under it are reserved for prodproof: no
other ACME client may request certificates for them, because a run removes the
challenge TXT records its own request leaves at `_acme-challenge.<label>.<zone>`.

The grouped fetch proof can set `PROVIDER_LANE_SOCKET=1`,
`PROVIDER_SHARD_ZONE=<label>.<zone>` and `DOWNLOAD_LANES=4` on Control. The
option applies to the temporary proof host when it is the only enabled provider,
its connection cap is four and its quota is disabled. Run it within the
acceptance harness's exclusive proof window. Each lane holds one connection
and reads and stages its data directly. Keep the fixture provider and the
lane count fixed while that proof runs so file retries keep the same slots.

`--transport socks5` also starts an authenticated SOCKS5 relay on the config's
`socks_port` (default origin port + 1), opens a second firewall rule for it, and
points the fixture provider at the origin through that relay. The relay accepts
only a CONNECT to the run's own hostname and port, so a proof can cover the
SOCKS5 + end-to-end TLS transport. Two limits come from the protocol: the relay
port is open to any source, and each connection holds one of the session
slots (2 per origin connection) from accept until its handler exits: through
an authenticated tunnel's whole life, or until the 10-second handshake
deadline if it never authenticates. Sustained scanning can fill the slots, so
new Worker connections are rejected. A proof may then fail, or still pass over
tunnels it already holds; either way the receipt counts the rejections. SOCKS5
sends the per-run relay password before TLS, so an on-path observer can reuse
it during the run; that reaches only the fixture origin, which needs its own
NNTP login. The lease journals the firewall chain, ports and iptables variant
before inserting rules, plus an expiry 6 hours out that every rule carries
(`-m time --datestop`), so a rule no cleanup removed stops matching on its own.
Each insert runs as `sudo flock -s <run>/firewall.lock iptables …`: the
harness, its child (killed with the harness until it has started sudo), sudo
and root flock hold the lock in turn, and iptables inherits it from flock, so
it stays held until iptables exits even when a timeout kills sudo. Retirement
waits for that lock, then searches every chain of
the filter table in every installed iptables variant (`iptables-nft` and
`iptables-legacy`) for the run's hostname comment. It deletes only ACCEPT rules
on the journaled ports, and keeps the marker while any ACCEPT rule with that
comment remains. Recovery reads `lease.json` only through the run directory it
opened and checked: owned by the operator, writable by no one else, and the
journal mode 0600.

Then it pauses ordinary dispatch and points only the provider list at that
origin. It submits each case at Force priority, so real jobs wait and never
start with the fixture provider. If another job starts during that window,
the run aborts. Each job's published key set must match the manifest
exactly. Every member is streamed from R2 through a bucket-scoped expiring
grant and its SHA-256 is compared. The run then deletes history with files.
It audits staging objects, multipart uploads, failed-output keys, journal
rows and the job row's terminal flags, and checks that serving versions did
not change.

Every change is first written to `state.json` in the run directory, and
settings are journaled from the same revision the run edits. The safety
conditions above are checked again on that revision, and the queue must still
be idle after dispatch is paused. A rejected settings write clears its intent,
and a write whose response was lost is confirmed before anything is restored. Restoration puts
back only the provider flags and download fields the run changed, so
concurrent settings edits survive. Files are deleted with history only when
every journaled key sits under the job's own output folder. Restoration
resumes the queue only if the run paused it and settings were verifiably
restored. It confirms no other job started during the window, finds jobs by
the run tag (including submissions whose response was lost), and clears
scoped provider counters. It also marks removed proof jobs as outside
transfer-quota accounting, revokes grants by name, and retires the origin by
its unique hostname after any certificate request has stopped. `recover`
rereads the journal under the same lock and checks that the target still
matches it, then repeats restoration. When R2 access is unavailable it
reports cleanup as unverified.
`--watch` then probes the dashboard and API every minute and counts
non-success Worker invocations. Missing telemetry is a failure.

stdout is one verdict line, and credentials are redacted. Exit 0 means PASS,
1 means FAIL. The receipt JSON sits next to it and holds per-job phase
timings and the origin's served-article counts. A FAIL is classified by
deterministic rules (`wait`, `transient`, `credentials`, `platform-limit`,
`regression`, `harness`). Only failures that no rule matches go to the
Workers AI decision model.

For a failed or partial deployment, use the run summary and Cloudflare's
Deployments tab to identify the services that changed. If the previous Worker
versions support the current schema, use Cloudflare version rollback on the
affected services and verify authenticated health. Before rolling control back past the
placed queue coordinator, follow the coordinator rollback steps under
`PLACEMENT_HINT` below; otherwise two coordinators can dispatch at once. Roll control back before
the PAR2 service: control copies stored ZIP members through the PAR2 service's
`/publish` route, so an older PAR2 version under a newer control fails those
publications. When rolling back across a dictionary checkpoint layout change
(4 KiB rows or the version 3 column layout), an active large RAR5 extraction
using the newer layout fails its next slice. Retry that job after
the rollback. If a migration needs an
undo, pause writers and use the rehearsed recovery procedure and the recorded
bookmark. Time Travel replaces data written after the bookmark, so reconcile
that data before restoring. Recheck the queue, service bindings and API after
recovery.

Cloudflare does not roll a Worker back past a Durable Object migration. Control
versions from migration `v3` onward define `PipelineLauncher` and
`DownloadLane`, so an earlier control version cannot be restored that way. To
return downloads to one file at a time, started from the queue object, deploy
the serving control version again with `DOWNLOAD_LANES` set to `1` and
`PLACEMENT_HINT` set to an empty string. The Articles Worker's
`PLACEMENT_HINT` only places provider objects created later. Code that is older
again ships as a new version that still exports both classes.

#### Compare archived proofs

Use the inner proof receipt or the outer `prodproof run` receipt for each
completed single-job run. Supply the fixture manifest, its detached
signature and the trusted signing public key. Comparison runs locally with
Python and OpenSSL and needs no operator config or Cloudflare access.

```sh
python3 ops/prodproof/prodproof.py compare before/receipt.json after/receipt.json \
  --manifest fixture-manifest.json --signature fixture-manifest.sig \
  --public-key fixture-manifest.pub.pem
```

The command verifies the manifest signature, matches the recorded fixture
case and input counts, and checks every output path, size and digest against
the signed manifest. The signature covers the manifest. The receipts
provide the job measurements, transport and cleanup audits. For archived
inputs, fixture matching uses the recorded file and article counts and
the total input bytes.

The JSON report gives before, after and after-minus-before values for job
wall time, D1 query counts and each stage. In `totals`, `elapsed_ms` spans
the whole job and `step_wall_ms` sums all step durations, including
overlapping work. For a stage, `elapsed_ms` spans its first step start
through its last step end and `wall_ms` sums its step durations.
Add `--cpu BEFORE_METER AFTER_METER`
for archived Articles and PAR2 invocation measurements. Add
`--r2 BEFORE_METER AFTER_METER` for archived publish-window R2 analytics. The
command checks each measurement against its proof. Missing stages or
unsupplied measurements are shown as `null`.

For isolated test-site teardown audits, pass both
`--before-site INVENTORY REMOVED` and `--after-site INVENTORY REMOVED`,
using each site's final bucket inventory and resource removal JSON. A
successful comparison exits 0. A mismatched or incomplete receipt or
supplied audit exits 1 with a JSON error.

## Failure alerts

The deploy and backup jobs POST a short JSON `text` message with the SHA and
run link to `OPS_ALERT_WEBHOOK` when a step fails. Configure an HTTPS
receiver that accepts this payload. A failed delivery also fails the alert
step and appears in the Actions run.

The Cloudflare Workers real-time issue alert policy routes errors to the
operations channel. Use a restricted receiver because Cloudflare can include
diagnostics with the event. If the policy covers the full account, filter
the alert by the production Worker name during triage. Use the deployment
run to correlate errors and keep request contents and credentials out of
notifications.

## D1 backup and restore

**D1 backup** exports production D1 at 04:23 UTC daily and can be run manually
from `main`. Use a separate `production-backup` GitHub environment restricted
to `main`, with scheduled runs allowed. Set `CLOUDFLARE_ACCOUNT_ID` and
`D1_BACKUP_BUCKET` as environment variables, and have the Operator provision
its own D1/R2 API token and alert URL as `CLOUDFLARE_API_TOKEN` and
`OPS_ALERT_WEBHOOK` secrets.

Use a dedicated R2 bucket with private access and a 30-day expiration rule on
`d1/`. The job gzips the export, includes its SHA-256 in the object key,
verifies the upload by reading it back, and records the object in the job
summary. It deletes temporary files and keeps SQL out of Actions logs and
artifacts. Export holds up other D1 requests while running, and Wrangler's R2
upload accepts compressed archives up to 300 MiB. Review backup failures and
the age of the latest verified object before a release.

Use an empty, isolated D1 database and a local private scratch directory to
recover a backup. Keep Cron, queue runners and external integrations off
during verification. Rehearse backups that exceed the disposable D1 cap on
local D1 with `wrangler d1 execute --local`. For a live recovery, use the
object key from the backup run summary and the recovery database UUID from
Cloudflare:

```sh
umask 077
wrangler r2 object get "$BACKUP_OBJECT" --remote --file d1.sql.gz
archive_name=${BACKUP_OBJECT##*/}
expected_sha=${archive_name##*-}
printf '%s  d1.sql.gz\n' "${expected_sha%.sql.gz}" | sha256sum -c -
gzip -dc d1.sql.gz > d1.sql
wrangler d1 execute "$RESTORE_DB_ID" --remote --yes --file d1.sql
```

The SQL includes schema, data, and migration history. Check row counts for
jobs, audits, configuration and final objects, then check foreign keys and
the migration count. If recovering a live database, verify control and
article reads with their normal bindings and retain access to the original
encryption key. Plan how to resume queue and R2 state before switching both
Workers to the recovered database. Delete rehearsal resources and temporary
files, and confirm deletion in Cloudflare.

### Synthetic recovery rehearsal

With Python 3.11+, Node.js 24 and npm, export `CLOUDFLARE_ACCOUNT_ID` and
`CLOUDFLARE_API_TOKEN` for an account where the token can create, read, write
and delete test D1 databases, R2 buckets and R2 objects. Run from the repository
root:

```sh
python3 ops/d1_fixture_restore.py
```

The command uses two fresh D1 databases and one private R2 bucket under a
unique test-site prefix. It applies the checked-out Control migrations and
inserts 200 synthetic jobs into the source. It reads the gzip export back
from R2, verifies the SHA-256 from the object key, and imports into the empty
restore database. The checks cover job and audit counts, configuration and
final-object counts, decoded bytes, every migration history row, foreign keys,
and the restored audit trigger. The command creates no Workers or public routes.

The rehearsal checks both SQL inputs against the 5,000-write cap in local D1
before applying them remotely. Run `python3 ops/d1_fixture_restore.py --check-budget`
to check the source fixture locally without Cloudflare credentials.

For isolated parity-name replays, use `ops/prodproof/parity_fixture.py` after
verifying the signed fixture. It keeps the original ZIP bytes and expected
output hashes, combines volumes, and rebuilds the PAR2 name index. Check the
replay budget before submitting jobs. Run the wide matcher benchmark locally.

A pass requires verified Cloudflare deletion of both databases and the bucket,
removal of the local scratch files, and a total runtime of at most five minutes.
On failure or interruption the command still attempts cleanup and reports the
test-site names. The hourly test-site sweep covers any resources left behind.

**Rehearsal on 2026-11-30.** With Wrangler 4.169.0, applied the five migrations
to a synthetic source on Cloudflare. Exported to a temporary R2 bucket,
verified the gzip SHA-256 on download, and imported into a fresh remote D1
database. Readback found one completed job, two audit rows, one configuration
row, one final-object row, 123 decoded bytes, five migration records, and
zero foreign-key violations. Updating the job phase added a third audit row.
Cloudflare listed zero rehearsal databases and zero rehearsal buckets after
cleanup.

## Queue and bandwidth controls

Set `propagation_delay_seconds` in `/api/settings` to hold new jobs until the
latest posting timestamp in the NZB is old enough. It defaults to zero. Older
eligible jobs can download while newer jobs wait.

While jobs are active the queue re-checks them every 10 seconds, and a job
waiting for paused post-processing re-checks every 10 seconds. Leave the
`POLL_DIVISOR` variable unset in deployments; the local workerd smoke sets it
to 10 to shorten those intervals.

`GET /api/server-stats` returns cumulative totals by server host and port.
`bytes` counts received NNTP article body bytes before yEnc decoding.
`articles_ok` counts decoded articles, `articles_missing` counts NNTP
unavailable replies, and `errors` counts failed connections, pipelines, or
decodes. Attempts across providers and retries contribute to these totals.

Compatibility queue mutations use `value` for the job ID and `value2` for the
new category, priority, name, or switch destination. A switch destination is a
queued job ID or a zero-based position in the full queue. Moving across priority
groups gives the job the destination's priority, including its pause behavior.
Failed jobs can be retried with the same job ID. The queue moves the NZB to
the private `_indexes/` prefix in the completed R2 bucket until a successful
retry, cancellation, or removal from history. Previously retained NZBs remain
available for retry and move when the queue next cleans up the job.

After each batch, an authenticated NNTP session stays open for up to 5 seconds.
The next batch for the same endpoint, credentials, proxy and connection
settings reuses it, even when it belongs to another job. Enable **Keep idle connections open for up to 30
seconds** on a provider to also keep them across longer gaps. Idle sessions
count toward the provider's account cap. **Disconnect** closes idle and active
sessions for the selected endpoint immediately.

A job with several files downloads up to three of them at once. Each one runs in
its own lane, which is a separate invocation that fetches articles, decodes them,
hashes them and uploads its parts. A lane call downloads up to 1 GiB of its file,
and the next step resumes a larger file from its journal. Control sends article batches straight to the
Articles Worker's provider session objects through its `PROVIDERS` binding.
Without that binding, batches go through the `ARTICLES` service. The lanes
share the provider's connection cap. When the cap is full, a batch waits up to 10 seconds for a free connection.
After a job finds its first damaged file, the rest of the job downloads one file
at a time, so recovery capacity is checked before later files start. While a
global, scheduled or provider speed limit or a pause is in effect, files
download one at a time so every wave keeps to the cap. If a limit starts
while lanes are running, each lane paces itself to its share. Taken together,
the lanes stay within the limit. Set the control Worker's `DOWNLOAD_LANES` var
to `1` to turn lanes off or `2` to run fewer.

`BYOB_READS = "1"` makes provider sockets and article batch bodies use BYOB
reads. Without it, the runtime's default reader returns at most 4 KiB per read,
so every MiB costs hundreds of reads and copies in the provider object and the
lane. With it, a socket read returns up to 64 KiB and a body read up to 2 MiB.
Both Wrangler files set it for production and staging: the Articles Worker
uses it for socket reads and the control Worker for batch bodies. To go back to
the default reader, set it to `"0"` in both files and release, or roll the two
Workers back to versions that have it off. Deleting the line is not enough:
deploys keep existing vars, so the old value would stay.

`PLACEMENT_HINT` names the Durable Object region of the deployment's D1
database and R2 buckets, for example `weur`. A Workflow runs near the caller
that creates it, and a Durable Object stays where it was first created. With
the hint set, a launcher object in that region starts each pipeline. Download
lanes and newly created provider session objects are placed there too, so article
traffic, part uploads and journal writes stay inside one region. A provider
object that already exists keeps its location, sessions, cap and blocks. Leave the hint unset to
create pipelines from the queue object as before. Set the same value on the
control and Articles Workers.

The hint also names and places the queue coordinator (`queue-weur` for `weur`,
`queue` without a hint). Each queue command and tick runs several D1 queries,
so the coordinator belongs next to D1. All queue state lives in D1, including
which name last ticked and since when (`queue_control.coordinator` and
`coordinator_since`). Whenever that name changes, however long any object was
idle, the new coordinator serves commands at once but waits 330 seconds before
its first tick, because Cloudflare can keep the previous object on its earlier
code and configuration for up to 300 seconds after a deploy. The first move
also records the legacy `queue` as the predecessor. After the wait, the new
coordinator wakes the predecessor until it acknowledges retirement. The
predecessor waits for the new coordinator to accept its wake, deletes its own
alarm, and clears `previous_coordinator`. Dispatch and staging cleanup resume
after that acknowledgement, normally about six minutes after the name changes.
Running pipelines continue during the handover.

To roll back to a control version older than this behaviour (migration
`0023_queue_coordinator.sql`):

1. Set `PLACEMENT_HINT` to an empty string on the serving version.
2. Wait until `queue_control.previous_coordinator` is `NULL` and
   `coordinator` is `queue`, about six minutes later. The regional object
   clears that column itself, after deleting its alarm, so a `NULL` means it
   has stopped. Its logs show `queue_coordinator_retired`.
3. Deploy the older version. Older code ignores the added columns.

`addfile` and `addurl` accept `pp` values `0` (download only), `1` (verify and
repair), `2` (verify, repair, and extract while retaining the archives), and
`3` (verify, repair, and extract). The default is `3`. A submitted archive
`password` is tried before NZB metadata and configured
passwords.

Set `global_bytes_per_second` in `/api/settings` for a baseline cap. Zero is
unlimited. `mode=config&name=speedlimit` interprets a bare number as a percent.
`mode=config&name=set_speedlimit` and `mode=speedlimit` use KiB/s for a bare
number. All accept explicit values such as `50%`, `400K` (KiB/s), and `1M`
(MiB/s). Percentages use the configured global cap or the highest configured
provider cap if the global cap is zero. `100%` restores the settings baseline.
Zero overrides the baseline with unlimited speed. Changes persist across
restarts. `/api/speedlimit` reports the current cap and schedule.

`bandwidth_schedules` uses UTC weekdays (`0` for Sunday) and whole hours.
Ranges include the start hour and end before the end hour. An end hour earlier
than the start hour wraps into the next day. Use `0` to `24` for a full day.
The last matching rule wins. `throttle` applies the lower of the scheduled and
baseline caps. `pause` stops new article waves and `resume` restores the
baseline. A manual pause remains in effect. Each article wave may briefly burst
before the downloader paces the next wave.

## Post-processing

Jobs use the output policy saved when they start. Choose a processing level and
an optional archive password when adding a download. The processing level can
also be changed before the first start. A title suffix such as
`Release{{password}}` is stripped from the display name and used as a password
candidate when the submission does not supply one explicitly.

The dashboard's first enabled sorter matching the job category and release
type supplies the relative output folder. Episode, season, movie and date
sorters recognize names such as `Show.S02E03`, `Show.S02`, `Movie.2024`
and `Show.2024.02.29`. A release sorter can match any title. Sorters can
rename media above a size floor and label multiple matches with `{part}`.
Each output folder ends in the job ID. Preview uses the same evaluator with a
sample ID and, optionally, a sample filename and size.

Cleanup extensions and sample filtering remove staged files before
publication. Opaque media detected from its bytes can inherit the release
name. Companion files with the same source stem follow that rename. The
unwanted-extension policy checks the resulting filenames case-insensitively.
An allow list treats any extension outside the list as unwanted. The policy
can allow or skip those files, fail the job, pause the job, or abort and
discard it. Flattening, folder collapse, character substitutions and collision
handling operate inside the job's output prefix.

Recovery volumes with conventional PAR2 names are deferred while the pipeline
verifies the data. A verified set skips unused recovery volumes. Missing blocks
or an incomplete PAR2 index cause additional volumes to be fetched as needed.
Enable **Download all PAR2 volumes** to receive every indexed volume. **Publish
downloaded PAR2 files** retains complete volumes in the final destination.

Enable **Retain downloaded files for manual recovery after repair fails** to
save received files in a private R2 prefix when recovery is exhausted. The job
stays failed and reports no completed storage path to clients. An administrator
can list the retained files at `GET /api/jobs/failed-output/<job-id>` and
stream an attachment at `GET /api/jobs/failed-output/<job-id>/<part>`. Retrying,
deleting, or marking the job complete removes the retained files. History
limits and purge also remove them. Archiving hides the files until an
administrator restores the history entry.

Stored (uncompressed) ZIP members published to R2 are copied range by range
through the PAR2 service. With composed publication on, control instead builds
each final object from the staged volumes with R2's S3 `UploadPartCopy`, so R2
copies the bytes without the Workers reading them. Downloads record the CRC-32
of every 16 MiB part, and the member's checksum is combined from those values;
only its unaligned ends, parts that cross a volume boundary and repaired
volumes are read. The `PUBLISH_COMPOSE = "on"` variable in the Wrangler
configuration turns it on; release a change to it like any other. Deploys use
`--keep-vars`, so an older build redeployed keeps the variable: set it to `off`
to turn composition off. It needs an
R2 API token with Object Read and Write on exactly the staging and completed
buckets. Store its access key ID and secret access key as the
`R2_S3_ACCESS_KEY_ID` and `R2_S3_SECRET_ACCESS_KEY` secrets of the `production`
GitHub environment. The production deploy adds them, with the account ID as
`R2_S3_ACCOUNT_ID` (requests go only to that account's
`r2.cloudflarestorage.com` origin), to the control Worker's version as secrets;
it stops before any change when either is missing. Without these secrets the
switch stays off. The `BENCHMARK_STAGING_BUCKET` and
`BENCHMARK_COMPLETED_BUCKET` variables name the buckets. Before copying, control
checks that the S3 API reports each staged volume with the binding's ETag and
with the ETag its part CRCs were recorded for, and writes a probe under
`_staging/compose-probe/` through the staging and completed bindings that the
S3 API must see under the configured bucket names. Before completing each
member it rechecks each volume's ETag through both APIs and its R2 version, so
a volume rewritten during the copy, even with the same bytes, is not used.
After each member, the bound completed bucket must hold it. Add an R2
lifecycle rule on the staging and completed buckets that deletes
`_staging/compose-probe/` objects after one day, for interrupted invocations or
failed deletes. Control retries a failed probe delete once. If it still fails,
control logs the binding and probe key for cleanup and copies the members.
If the volumes do not match, R2 rejects the credentials, or a member's upload
fails and is aborted before completion, that member and the rest are copied the
old way. External S3 destinations always use the decoder.

When no password works, the job can fail, wait for a replacement password, or
publish the encrypted archive. **Retry with password** submits a replacement
through the request body. Password and extension holds release the queue slot
after staging cleanup. Retrying a password hold or resuming an extension hold
starts a fresh attempt from the retained NZB.

## Webhooks

Set `events` to `completed`, `failed`, or both. Omitting it defaults to both
events for new webhooks. An optional `secret` signs the exact JSON request body
with HMAC-SHA256. The `X-Webhook-Signature` header contains `sha256=` followed by
the lowercase hexadecimal digest. Verify the raw request body before parsing it.
After verification, use a digest of that same body to deduplicate retries. The
signed `timestamp` lets receivers apply a freshness window. Set `secret` to an
empty string to remove a saved signing secret.

Set `enabled` to `false` to pause automatic deliveries. Set `categories` to
configured category names, using `default` for uncategorized jobs. An empty list
subscribes to all categories. Jobs use the webhook settings captured when they
start, including the target URL and signing secret.

Send `POST /api/webhooks/test` with the usual `X-API-Key` header and a JSON body
such as `{"name":"automation","event":"completed"}`. The event is optional.
The test uses the saved destination and signing secret and sets `test` to
`true` in the payload. A test can exercise either event even while automatic
deliveries are disabled.

## Benchmarks

Open **Benchmarks → Estimated cost per GB** for the marginal USD/GB view.
The staging smoke on 2026-11-29 processed 111.4 MB at an estimated
`$0.026/GB`. Use that run as a reference for comparable samples. Volume,
parity and retries affect the estimate.

`GET /api/benchmarks` reports the current download speed in decimal MB/s and
usage for a closed 24-hour window. The window ends at a five-minute boundary
at least five minutes in the past to allow for analytics ingestion. D1 sums
decoded bytes from completed downloads, including jobs hidden from history.
Cost per GB uses those decoded bytes, including downloaded parity and archive
volumes. A download finished by an older Worker lacks a measurement, so the API
withholds the cost estimate until the 24-hour window contains only measured
completions. Failed jobs contribute to the failure count and their Cloudflare
usage remains in the numerator.

For live Cloudflare usage, set the `BENCHMARK_ACCOUNT_ID` Worker variable and
the `BENCHMARK_API_TOKEN` Worker secret. Scope the token to the deployment account
with Analytics Read access. Set the script and bucket variables in the control
Wrangler config to the deployed names. The report reads aggregate usage from
Cloudflare GraphQL and can report download throughput before Cloudflare
analytics are configured.

The cost model uses Workers Paid marginal request and CPU rates, Durable Object
request and duration rates, and Standard R2 Class A and B rates. Durable Object
duration sums invocation wall time at 128 MB, which can differ from billed
active duration. The estimate excludes included allowances, subscription fees,
stored bytes, Workflow steps and state, database and Durable Object storage,
logging, and external provider charges. Missing usage sources and unclassified
R2 operations suppress the total estimate. Cloudflare may sample or delay
analytics data.

`POST /api/benchmarks/run` decodes a fixed 16 MiB yEnc fixture, writes one R2
multipart part, checks the SHA-256 on readback, and deletes the object. It
returns elapsed time, throughput, and the Standard R2 operation estimate for
that sample. The fixture and checksum are repeatable. Latency varies by
runtime and storage location. Run it from the dashboard or call it with a
valid Access assertion and `X-API-Key`. The workerd integration runs it twice
and compares the payload checksum, operation counts, and cleanup.

## Stage receipts and route usage

Every Workflow step adds its usage to the job's stage receipt in D1. Each
stage records:

- steps and failed steps;
- bytes processed and wall time;
- D1 queries and article or PAR2 service calls;
- for fetch, raw article bytes and per-connection transfer time.

`GET /api/receipts/<job-id>` returns the receipt (`job-receipt/v1`) for the
job's latest attempt. It includes:

- time to first published file from the start of the attempt;
- `first_file`, with the publication time and the landing time of the last
  archive volume needed for that file in Unix milliseconds. For standalone files,
  this uses the landing time of the downloaded file itself. `latency_ms` is the
  difference. The landing time and latency are null when an input has no recorded
  landing time. Historical receipts may use the latest available input timestamp;
- pipeline and fetch rates;
- `origin_mb_s_per_connection`, the article server's throughput per
  connection, without decode, R2 or D1 time.

`GET /api/receipts?since_ms=<epoch ms>&limit=<1-200>` lists finished jobs,
newest first. Both routes need the Reader role.

Workers cannot read their own CPU time, so receipts carry no CPU figures. Join
them with Cloudflare analytics:

- control CPU per job comes from the Workflow instance;
- service and Durable Object CPU comes from the job's time window, because only
  one job runs at a time.

A step that the runtime stops at the CPU limit cannot record itself. A receipt
write that takes longer than two seconds is dropped so it never holds a
finished step open. Job data points are written when cleanup records the
finish time; held jobs are not counted until they finish.

With the `METRICS` Analytics Engine binding, control writes one data point per
finished job (`blob1 = 'job'`). It also writes one per HTTP request
(`blob1 = 'route'`) with the route label, wall time, D1 queries and status.
Route labels use known route words only. Other path segments become `:id`, and
unknown compatibility modes become `other`. The D1 count covers the request
itself, not work it defers with `waitUntil`. Without the binding, receipts
still accumulate in D1.

For `addfile` and history list and delete requests, `blob5` records the
operation. `double4` and `double5` record D1 calls and elapsed binding time
in milliseconds. A D1 batch counts as one call. `double6` and `double7`
record the corresponding R2 calls and time. Deferred coordinator wakes
write `route_wake` points with the route in `blob2`, elapsed milliseconds
in `double1`, success in `double2`, and retry in `double3`.

Article and PAR2 service failures and scheduled control failures write to the
same dataset as `blob1 = 'worker_error'`, with the operation in `blob2` and
the status in `double1`. The Articles service writes these failure points for
5xx responses other than provider cooldown (503). Platform terminations remain
visible in Worker invocation analytics.

Each completed HTTP request at the Articles `ProviderConnections` Durable
Object writes one `provider_request` point. `blob2` and `index1` contain the
allowlisted operation (`/articles`, `/provider`, or `unknown`) and `double1`
contains the final HTTP status. These points carry only the operation and status.
They cover both direct calls from Control and calls forwarded through the
Articles service. Scheduled alarms are tracked by Worker invocation analytics.

Run this query against the environment's `METRICS` dataset. Use
`SUM(_sample_interval)` for both request and failure counts to account for
Analytics Engine sampling.

```sql
SELECT blob2 AS operation, double1 AS status, SUM(_sample_interval) AS requests
FROM nzb_control_metrics
WHERE blob1 = 'provider_request' AND timestamp >= NOW() - INTERVAL '1' HOUR
GROUP BY blob2, double1
ORDER BY operation, status
```

For `/articles`, a 200 is a completed batch envelope. Inspect the batch-outcome
logs for missing articles, provider errors, or rejected yEnc within that
envelope. Status 429 indicates local capacity pressure, 423 an exhausted provider
quota, 409 a disconnected session, and 503 provider cooldown. Other 5xx values
indicate service errors.

For PAR2 HTTP request volume and failures by endpoint, query
`blob1 = 'par2_request'`. Each completed request contributes one point with
its allowlisted route in `blob2` (`/stripe`, `/verify`, `/part`, `/publish`,
or `unknown`) and HTTP status in `double1`. Use the dataset configured for
the `METRICS` binding.

```sql
SELECT blob2 AS route, double1 AS status, SUM(_sample_interval) AS requests
FROM metrics_dataset
WHERE blob1 = 'par2_request' AND timestamp >= NOW() - INTERVAL '1' HOUR
GROUP BY route, status
```

To calculate a server failure rate for an endpoint, divide its weighted 5xx
count by its weighted total from this series.

## Media duplicate policy

The Media duplicates settings apply to recognized episode, season pack and movie release names. The policy compares the normalized title and the episode, season or movie year with queued and completed jobs, including archived history. Each class can allow, warn, hold for explicit resume, or reject a match. The newer PROPER and REPACK option admits a correction when its revision exceeds all matching revisions. Article-index and exact-name rejection rules still apply. The defaults allow all three media classes.

On the first use of a media policy, the queue indexes older active and completed jobs in batches of 64. Large histories can take several minutes. During indexing, retry media-policy submissions that return HTTP 503. URL grabs, feeds and inbox scans resume after indexing. Existing queued downloads continue to run.

## Feed rules

The queue checks enabled feeds on UTC quarter-hours that match
`feed_poll_minutes`. If a scheduled poll is missed, the next queue wake picks
it up. The interval defaults to 15 and accepts multiples of 15 through 1440.
**Poll enabled feeds** requests an immediate check outside that schedule.
A release must satisfy every enabled Require rule and match no
enabled Reject rule. The first matching Accept rule can override the feed's
category, priority and processing level. Missing priority inherits the category
priority and missing processing level inherits the standard extract-and-discard
behavior. Leave **Prefer NZB filename** off to use the feed title first.
Title and category regular expressions are case-insensitive by default. Existing
title substrings can be combined with the new criteria.
Feed category matching uses the categories in the entry, such as an RSS
category name, an Atom category term, or a Newznab category ID.

Size bounds are inclusive and measured in bytes. The poller uses the Newznab
size attribute first, then the enclosure length. If neither is present and
the decision needs a size, it reads the NZB and uses the sum of its segment
sizes. A successfully handled entry is remembered by its feed and GUID or
Atom ID, with its link as a fallback. Unavailable NZBs back off for an hour.

**Preview saved feed** calls `POST /api/feeds/preview` with `{"name":"movies"}`
and the API key header. It evaluates up to 25 downloadable entries using the
saved rules, even for a disabled feed. Preview only fetches the feed. It leaves
the queue and item history untouched and marks decisions that require an NZB
size as pending. The response omits the saved feed URL and download links.

A logical feed can read a primary URL and up to three alternate URLs. Save all
replacements together, or leave the alternate URL field blank to keep them.
The first source to present a GUID, Atom ID or download link wins. A title
cleanup expression removes matching text before rule evaluation. Age rules
use RSS publication dates or Atom timestamps. Episode thresholds compare
season and episode in that order. They accept feed metadata, `S01E02`, and
`1x02` release names. Set a show name to restrict the threshold to that show.
An Accept rule can override the job name. The feed's duplicate override
permits releases with the same NZB contents while continuing to dedupe the
same feed entry.

Queue an item with `POST /api/feeds/grab` using its preview `id` and the
saved feed `name`. Manual selection can override a rule rejection and
continues to enforce intake size limits. Read up to 100 recent outcomes with
`POST /api/feeds/activity` and clear history with `DELETE /api/feeds/activity`,
sending the feed name for either request. Clearing activity keeps the records
that prevent refetching handled NZBs. Activity expires after 90 days.
Use **Poll enabled RSS feeds** in a scheduled action for a specific UTC
time, or call compatibility mode `rss_now` to request a poll immediately.

## Managed R2 inbox

Under **Settings → Managed R2 inbox**, choose a prefix under `inbox/` in the
bound staging bucket. End the prefix with a slash. Choose a scan interval
in multiples of 15 minutes and an optional download category. Drop `.nzb`,
`.nzb.gz` or `.nzb.bz2` objects there or use **Scan saved inbox** to request an
immediate pass. The API exposes the same action as `POST /api/inbox/scan`.
The coordinator scans in bounded pages and keeps each source object. It
deduplicates queued items by R2 object key and version. A transient intake
failure keeps the version eligible for retry. Replace an invalid source
object or a version rejected by duplicate protection to submit it again.
Apply an R2 lifecycle
policy or remove sources after intake when they no longer need to be retained.

## Verify a Radarr grab and import

The **Sonarr and Radarr** settings panel shows the host, API path, completed
path and category directories. The authenticated `GET /api/media-client`
endpoint returns the same path and category mappings used by compatibility
clients. Set the path and categories under **Completed downloads**.

1. Run Radarr 7.0.3.10918 on loopback with a temporary data directory and a
   separate empty library. Use the official Linux release with
   `Radarr -nobrowser -data=<data-dir>`. Bind it to `127.0.0.1` and set its
   listening port before startup in `<data-dir>/config.xml`.
2. Bind a gateway to another loopback port. Forward `/api` to
   `https://dl.pyr8zdl.com`, preserving the query, HTTP method and multipart
   body. Inject the Access service token headers at the gateway. Add the
   compatible Usenet download client in Radarr with the gateway host and port,
   no URL base, the Worker API key, and the `movies` category. Use the client's
   **Test** action to verify the connection and category.
3. Add a Remote Path Mapping for the gateway host. Use the Worker's
   `get_config` value for `misc.complete_dir` as the remote path and a writable
   scratch directory as the local path. Keep the category directory and job
   folder under that directory exactly as returned in history. Mount the
   completed bucket there or copy the one test job's objects there once it
   completes.
4. Add **Big Buck Bunny** (TMDb 10378) to the test library with the **Any**
   quality profile and monitoring enabled. To obtain a small test NZB, search
   Easynews for the standalone `Big_Buck_Bunny.mp4` posted in
   `alt.binaries.test` on May 29, 2023 (196,796,887 bytes and 282 segments).
   Confirm each segment is available with NNTP `STAT` before submitting.
   Use a different posting if this download is already recorded and duplicate
   rejection is enabled. Serve the NZB at a URL reachable by Radarr. The film
   was released under Creative Commons Attribution.
5. Grab the release by sending Radarr an authenticated
   `POST /api/v3/release/push` with `title` set to
   `Big.Buck.Bunny.2008.720p.WEB-DL.H264-M6F`, `downloadUrl` set to the NZB
   URL, `protocol` set to `usenet`, `size` set to `196796887`, `publishDate`
   set to the current UTC timestamp and `downloadClientId` set to the client
   created in step 2. Check that Radarr sends a multipart `addfile` request
   with `cat=movies` and that the successful response returns a job ID.
6. Check the Worker's category-filtered `queue` and `history` for that job ID.
   Once history reports `Completed`, check that the media file at the mapped
   history path is readable. Run Radarr's `RefreshMonitoredDownloads` command
   or wait for its scheduled import. Verify `downloadFolderImported` for the
   same download ID in Radarr's history and verify the size or SHA-256 of the
   file it put in the library. Stop the temporary client and gateway, revoke
   test credentials and remove the test data.

## Dashboard scheduling and administration

Settings use UTC. Bandwidth windows accept minute offsets from midnight and
continue to accept existing hour-based rules. The last enabled matching window
wins. An end offset of 1440 is midnight at the end of the start day. The
scheduler runs enabled events in saved order once per UTC minute. It can recover
events from the previous 15 minutes after an alarm interruption. Download
resume clears the persistent queue pause, while active bandwidth windows still
apply. Post-processing pause takes effect before the next verification,
extraction, or publication step. A job waiting in that phase keeps its queue slot.

The monthly quota counts completed download bytes within the current UTC month,
including hidden history. When it reaches the configured limit, the queue holds
new jobs. Jobs already started can finish. This quota can be enabled or disabled
under Access and administration or set by a scheduled action.

GET /api/settings returns redacted settings and an X-Settings-Revision header.
Send that revision header on PUT to protect against concurrent changes. Blank
credential fields reuse saved credentials when their endpoint and identity match.

The Access and administration panel shows the current Cloudflare Access mode
and links to Access sign-out. Manage Access identities, sessions and automation
tokens in Cloudflare Zero Trust. The settings lock blocks settings edits and
restore. Scheduled actions and queue controls continue to run. The lock uses
the same Access and API key requirements as the other administrative controls.
When a manual queue or quota change overlaps a scheduled action, the last
committed change determines the state.

A manual or scheduled settings backup replaces the latest encrypted settings
copy in D1. Restore uses the deployment's configuration encryption key and
replaces the saved configuration, including credentials and schedules. The
backup covers settings only. History actions that hide old jobs preserve
completed objects.

Deploy the corresponding control and article Worker versions together. Before
rolling back to a release that accepts hour-based bandwidth windows, restore
a pre-upgrade settings copy or remove the minute-based windows while the new
Worker is active. Keep the additive D1 migration in place.

## NNTP connection diagnostics

Provider connection logs report rising `connection_peak` values by job and `server_slot`.
The count measures shared socket permits, including connections that are
dialing or closing. Compare it with `connection_limit` and use server counters
to confirm successful article retrieval.

## Look up an error reference

The dashboard offers **Copy reference** on request and job errors. API errors
return the same reference in `ref` and `X-Request-ID`. Failed history entries
return `failure_ref`. Search for the reference as the `ref` field in Workers
Logs. The same field follows a request or step through its service bindings.
For a failed download, expand the search to the event's `job_ref` to see other
steps and the correlated queue submission. Check `route` or `step`, `service`,
`version`, `duration_ms`, `error_class` and `status` on each event.

## Search indexers

Under **Settings → Newznab indexers**, enter the HTTPS origin, API path and
provider API key, then save. **Test saved indexer** reads the supported
operations and category IDs. The **Search** tab queries enabled indexers and
lets operators queue a release in a download category. Search reports
unavailable providers alongside any results. A grab rechecks that the release
is still among the selected indexer's first 25 matches.

The authenticated JSON API uses `POST /api/indexers/caps` with `name` and
`POST /api/indexers/search` with `query` and an optional numeric `category`.
Send the same search fields plus the returned `indexer` and `id` to
`POST /api/indexers/grab`. An optional `job_category` applies the saved
download category defaults.

Settings store indexer keys encrypted and return empty key fields on reads.
A blank key on save retains the current key only when the indexer name, origin
and path match. Indexer requests, NZB links and redirects stay on the
configured HTTPS origin.

The global **Enable indexer search** setting controls searches and grabs.
Saved indexer connectivity tests remain available while search is disabled.
Compatibility clients can call `mode=nzbsearch&search=...` with an optional
comma-separated `cat`, `mode=nzbsearch&name=caps`, or
`mode=config&name=test_indexer&indexer=...`. Search results contain a
same-origin NZB download path. Send the existing Access and API
credentials when resolving that path. Provider download links and keys
stay on the server.

## Service notifications

Open **Settings → Notification destinations** to configure an HTTPS email
sender, Prowl, Pushover, Pushbullet, or a JSON webhook. Each destination can
subscribe to events and restrict job notifications to selected categories.
Priorities run from lowest to urgent. Pushbullet uses the configured priority
for dispatch order. Prowl and Pushover also receive it in their requests.
Configure Pushover retry and expiry for urgent events.

The HTTPS email endpoint accepts a JSON POST with `from`, `to`, `subject`,
`text`, `account` and `event`. A configured token is sent in the
`Authorization: Bearer` header. Email uses the same subscriptions as other
destinations, including job completion, failure, storage limits and RSS polls.
The generic event webhook accepts JSON with `event`, `category`, `title`,
`message`, `priority` and `test`, and can sign it with HMAC SHA-256. Requests
carry an idempotency key that stays stable across delivery retries. Editing a
destination's provider settings or turning its subscription off cancels pending
deliveries for the prior settings. The dashboard's **Test saved destination** button sends a test with saved settings.

Compatibility modes `test_email`, `test_prowl`, `test_pushover` and
`test_pushbullet` select a configured provider. Pass `notification` to
choose a saved destination by name. Compatibility `config/create_backup`
writes the same encrypted D1 snapshot as the dashboard.

Use the **Warnings** tab to dismiss individual download alerts or service
warnings. Toggle setup and service warnings under Settings. The compatibility
`warnings` mode accepts `name=show` or `name=clear`.

After an approved release passes its health check, post
`{"kind":"service_ready","release":"<full SHA>"}` to
`/api/notifications/event` to announce the release once per destination.
The same route accepts `{"kind":"other","message":"..."}` for an operator
message. Both use Cloudflare Access and the full API key. A browser login
event represents the first dashboard visit for an Access user assertion.
The event carries no personal identity. Enable each destination only for
events it may receive.

## Service diagnostics

Benchmarks shows recent redacted events and can export them as JSON. Events
aggregate counts and maximum duration by minute, event class and HTTP status.
The export excludes request targets, query parameters, bodies, provider
identifiers and credentials. Events are retained for 24 hours. Diagnostic
settings control the log threshold, API request logging and credential warnings
after Cloudflare Access. Provider tests share the same connection cap as
downloads. For a transfer measurement use the Message-ID of a known small
article on a saved provider. A test reads at most 2 MiB and retains no article.
For a saved-provider connection failure, search Workers Logs by the API
response's `X-Request-ID` and service `provider_connections`. The extra event
classifies credential rejection (`provider_test_authentication`), a provider
connection limit (`provider_test_connection_limit`), an identified TLS handshake
failure (`provider_test_tls`), or another connection failure
(`provider_test_connection`). The last class includes native socket failures
where the runtime groups TCP and TLS errors together.

An optional `RELEASE_AVAILABLE_VERSION` Worker variable advertises an approved
stable version as three decimal components. The dashboard compares it with the
running control package's version, ignoring absent and malformed announcements.

Compatibility clients can query the public settings projection with
`mode=get_config`, optional `section`, and optional `keyword`. The mutable
`misc` keys are `complete_dir`, `quota_period`, `quota_rollover_day`,
`history_retention_number`, `history_retention_option` (set to `all`),
`log_level`, `api_logging` and `api_warnings`. Set a key with
`mode=set_config&section=misc&keyword=KEY&value=VALUE` and restore its default
with `mode=set_config_default` or `mode=del_config`. Delete an unused category
or a sorter by selecting its section and passing its name as the keyword.
`mode=showlog` returns the redacted report. Add `name=download` for an attachment.

The compatibility projection preserves the legacy global sorting indicators.
Inspect the individual `sorters` entries for the configured category scope.
Sorter names are zero-based positions in the current settings. Refresh after a deletion.

## Application ingress and credentials

Every dashboard and API request still requires its Cloudflare Access assertion.
The optional `ACCESS_ALLOWED_HOSTS` Worker variable narrows ingress to a
comma-separated list of exact hostnames that are already routed and covered by
Access. Include the current hostname and omit schemes, ports and wildcards.

Dashboard CSS, JavaScript and the Spanish catalog use the `UI_ASSETS` static
asset binding. The Worker validates Access before fetching the assets and
sends fingerprinted URLs with private, immutable browser caching. Keep
`run_worker_first = true` so host and role checks also cover direct asset
requests. The HTML shell and legacy asset URLs use ETag revalidation.

An optional `ACCESS_ROLE_MAP` Worker variable is a JSON object mapping
`subject:<verified sub claim>` or `service:<verified common_name claim>` to
`admin`, `operator`, `reader` or `submitter`. The service claim is used for
assertions with no subject. With a map set, unlisted identities are denied.
Without it, the existing Access and full-key administration behavior applies.
Admins manage settings. Operators can read and operate the queue. Readers can
read queue, history and compatibility metadata. Submitters can only add NZBs.
The interactive dashboard requires the admin role and the current full key.

The current full key is required to rotate credentials. The first full key is
the deployment's `API_KEY` secret. The admin can rotate it in Settings or by
posting to `/api/admin/credentials/full`. A separate generated submit key can
be issued at `/api/admin/credentials/submit`. Copy the returned key before
leaving the response. The application stores digests. The previous full key
can operate the queue for ten minutes while clients migrate. It cannot reach
administrative routes during overlap. Rotating the submit credential replaces
it immediately. `DELETE /api/admin/credentials/submit` revokes it.

Submit keys can use `POST /api/submit` with a multipart NZB in the `name`
field, or compatibility `addfile` and `addurl`. Use the `X-API-Key` header
or the compatibility `apikey` or `nzbkey` query parameter. A submit key still
requires Access and respects the identity's role. `mode=auth` can report the
required scope behind Access even before supplying an API key.
`POST /api?mode=config&name=set_apikey` and the corresponding `set_nzbkey`
mode generate new keys in the response. They do not accept caller-chosen keys.

An admin with the current full key can restore the deployment's secret with
`DELETE /api/admin/credentials/full`. If a rotation response is lost, an
authorized Cloudflare operator can recover by deleting the `full` scope row
from D1 to restore the deployment secret. Check the serving environment and
record that recovery alongside the audit before changing the credential row.

## Portable configuration and audit

Settings export uses AES-256-GCM and PBKDF2-SHA-256 (600,000 iterations) with a
fresh salt and nonce. Keep the passphrase separate from the archive and use
it to import into either the same deployment or another deployment. The
archive declares the derivation algorithm and work factor. Import
checks settings validity and uses the existing settings lock and compare-and-
swap. The archive covers Worker-managed settings and saved integration
credentials. It excludes Access policy, Worker secrets, API keys and jobs.

Settings changes, configuration transfers, provider controls and credential
changes record signed intent before dispatch and a signed HTTP outcome after return. A missing outcome means the result
could not be recorded. Settings shows the most recent 200 records. Signatures
use HMAC-SHA-256 with a domain-separated key from `CONFIG_KEY`. The signed
data contains an opaque Access actor ID, action label, timestamp and outcome.
Database row deletion is outside per-record signature verification.

### Job reliability

Operators using an admin Access identity and the current full key can set the
`proof_fixture` query parameter to `damaged` or `cancel` on NZB upload or URL
grab. Set it at submission so it follows the job through retries, replacement
NZBs and nested submissions. The release proof sets it for the damaged ZIP
case and honors the same field in custom fixture manifests.

Use the `job-outcome` Analytics Engine points for the job success rate. Each
settled Workflow attempt has its job ID in `index1`, final state in `blob2`,
fixture tag or `ordinary` in `blob3`, cause in `blob4`, request reference in
`blob5`, Workflow instance ID in `blob6`, and attempt number in `double1`.
Filter to `blob3 = 'ordinary'`, count `completed` as successes, and report
`failed` and `deleted` separately. Use the same half-open UTC window for
before and after comparisons and weight counts by `_sample_interval`. Held
jobs appear when they settle. A rate with no ordinary attempts has no
denominator.

A Workflow can finish normally while its job fails for a known input or
recovery issue. Compare the job outcome points with the Workflow instance
statuses and inspect step attempts for CPU-limit errors, including those
followed by a successful retry. Reconcile Control, Articles, PAR2 and Egress
`scriptThrewException` and `exceededResources` counts against Workflow step
attempts and Workers Logs. Workflow step logs with status `0` carry the
execution reference before the step starts. Look up the reference with the
invocation's platform request ID, which groups start, failure and exception
records even if the Worker was interrupted. Report unmatched errors or job
failures with `unattributed` as gaps.

### Production Worker observability settings

Use the full commit SHA from the successful protected deployment or the
recorded rollback. The `production-authorized` tag is removed after a
successful rollout. Use a Cloudflare token with Workers Scripts Read for the
production account and run from a checkout that contains the release commit.

```sh
python3 -I ops/prodproof/check_worker_observability.py \
  --release "$RELEASE_SHA" --token-env /path/to/workers-read.env
```

The token file supplies `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`.
For a file with comma-separated `CLOUDFLARE_ACCOUNT_IDS`, pass
`--account-id "$PRODUCTION_ACCOUNT_ID"` to select the production account.

The check reads the four production Wrangler configs from the pinned commit.
It verifies that each Worker serves a single version at 100% with that commit
tag, then compares the live settings for log and trace persistence, sampling,
invocation logs, query redaction and issue detection. Every Cloudflare request
is a GET. A passing run prints one `PASS 4/4` verdict. Drift, missing
metadata, a deployment change during the check or an unreadable API response
produces one `FAIL` verdict, diagnostics on stderr and a nonzero exit status.
Persistence verifies Cloudflare storage is enabled for both signals. See
Cloudflare's [Workers Logs limits](https://developers.cloudflare.com/workers/observability/logs/workers-logs/#limits)
and [trace retention](https://developers.cloudflare.com/workers/observability/traces/#limits)
for the platform retention windows.

Run the response fixtures with
`python3 -B -m unittest discover -s ops/prodproof -p test_check_worker_observability.py`.

### Per-release job costs

The optloop collector reads finished attempts from Analytics Engine and joins
Cloudflare Workers, Durable Objects, R2 and D1 usage by UTC minute. Run it
from the repository root with the read-only optloop token file.

```sh
python3 -I ops/prodproof/job_cost.py \
  --token-env /path/to/analytics-read.env \
  --since 2026-12-04T07:10:00Z --until 2026-12-04T14:15:00Z
```

The token file supplies `CLOUDFLARE_API_TOKEN` and
`CLOUDFLARE_ACCOUNT_ID` or `CLOUDFLARE_ACCOUNT_IDS`. The control and service
deployment histories and their version tags identify the serving commit.
Attempts that cross a release or a mixed rollout are counted without assigning
a release cost. A release with an empty class list has no matched attempts in
the queried window. Use an end time that allows telemetry to settle. The
collector accepts up to seven days per query.

The receipt groups attempts by outcome and staged size. Small jobs stage at
most 1 GB, and larger jobs split by whether they recorded extracted output.
Zero-byte attempts have their own class. List USD per job covers Workers CPU
and requests, Durable Object requests, active GB-seconds and storage operations,
Standard R2 Class A and B operations, and D1 rows. Durable Object CPU is
included in the CPU-seconds figures and its price is covered by the active
duration line. An unclassified R2 operation withholds the total. List prices
apply before included usage, fixed fees, retained bytes, Workflow steps and
state, and external services.

This is a window estimate. A minute's usage is divided by elapsed overlap when
job attempts share it. The estimate can include API traffic, cleanup or
background work during active minutes. The receipt exposes the count of sampled
job records and keeps per-job figures based on observed attempts. It reports
CPU-seconds per staged decimal GB alongside the average per job.

`usageAccounting` covers the full window, including days with no receipts.
It reports the queried counters, the sum assigned to release classes, and the
unattributed total. Each class exposes its unrounded `accountedUsage`. A
minute must be entirely within one serving interval to contribute to that
class. The existing per-job estimates still use each attempt's overlap
with queried minutes, including minutes that straddle a cutover.

- `rollout` covers mixed or unknown serving versions and minutes that straddle a release boundary.
- `noObservedJob` covers stable minutes without a timed receipt in the query, including idle traffic and work that has yet to emit a receipt.
- `unassignedJob` covers the share of a stable minute allocated to attempts without a single serving interval in the report window.

The collector checks the sum of those amounts and the class totals against
each queried counter at 99.9% or better. Counters absent from a usage map have
zero recorded usage there. The accounting includes D1 read and write query counts
alongside the combined count, and includes free and unpriced R2 operations.
The scope is the Workers, current Durable Object namespaces, D1 database and
two R2 buckets configured for the selected target. The fractions reconcile
Cloudflare Analytics query results, which may be sampled and can arrive late.
