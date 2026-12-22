# Release runbook

How Orvyn ships. Every merge to `main` deploys production, with no approval step. The flow lives in `.github/workflows/deploy-production.yml`; version tags are in `release.yml`. Operator detail for the Workers is in [01 · Control Worker](./01_control-worker.md#deploys).

## What a merge does

A pull request merges only when the required `Check` is green and review is done. The push to `main` runs `deploy-production.yml` (its header and `.github/scripts/deploy-workers.sh` say what it does), which posts the `deploy / production` commit status the version tags follow and alerts `OPS_ALERT_WEBHOOK` when it fails. Run it again for `main` with `gh workflow run deploy-production.yml --ref main`.

Pull requests preview as test sites instead of a shared staging deploy ([00 · Development](./00_development.md#test-sites)).

## Migrations

Production deploys the moment a PR merges, so the previous release must keep working against the new schema. Ship a D1 change in two releases:

1. **Expand.** Add tables, nullable columns and indexes. Give each new `NOT NULL` column a non-null default so the previous release can still insert rows. Release the code that uses them.
2. **Contract.** Once no live code mentions a column or table, drop or rename it in its own PR.

The `Migrations` job in `Check` (`.github/scripts/check-migrations.cjs`) catches the mechanical violations.

## Version tags

`release.yml` only labels what is live; it never deploys. Its header and inputs describe the nightly, stable and preview channels. Set the repository variable `PAUSE_NIGHTLY=true` to stop scheduled nightlies.

## One-time setup

1. Environment `production` holds `CLOUDFLARE_API_TOKEN`, `R2_S3_ACCESS_KEY_ID`, `R2_S3_SECRET_ACCESS_KEY`, `WEB_ANALYTICS_SITE_TOKEN`, `CLOUDFLARE_OBSERVABILITY_TOKEN` and `OPS_ALERT_WEBHOOK` as secrets and `CLOUDFLARE_ACCOUNT_ID` as a variable. Its only protection is a branch policy for `main`.
2. Environment `staging` holds the non-production `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`, the `WORKERS_DEV_SUBDOMAIN` variable and the test-site sweep key. Its branch policy admits `main` only; `preview.yml` runs from `main` (`pull_request_target`) and builds PR code in a job without secrets. Optional variables `PREVIEW_CF_ACCESS_TEAM_DOMAIN` and `PREVIEW_CF_ACCESS_AUD` put an Access application in front of previews; without them preview control denies requests.
3. The `preview` label exists in the repository.
4. Optional: add `DISCORD_RELEASE_WEBHOOK_URL` for announcements.

## After a deploy

Watch the release for 30 minutes with `tools/obs-watch.py --watch-release "$SHA"`. A regression is fixed forward with a new PR, or rolled back first as below.

## Recovering

- A failed deploy is never cancelled by a newer run. Fix the cause, then re-run the failed job or run `deploy-production.yml` again on `main`.
- The deploy summary records each Worker's previous version and the D1 Time Travel bookmark taken before migrations. Roll a Worker back with `wrangler rollback <version> -c <config>`, and D1 with `wrangler d1 time-travel restore DB --bookmark <bookmark>` only when a migration must be undone. Rollback-safe migrations make the Worker rollback enough.
- Or merge a revert; it deploys like any other change.
- `Previous versions` in a run's summary is what was live before that run. `Deployed` is what the run put live, so rolling back to the `Deployed` version of the last run changes nothing: Cloudflare restarts a Durable Object only for [a different version](https://developers.cloudflare.com/durable-objects/deployments/durable-objects-code-updates/).
- Going back to a version without the `/lane-articles` route has [its own steps](#going-back-past-the-lane-fix). Between versions that have it, any order is safe.
- `wrangler rollback` does not change the `deploy / production` status, so version tags keep following the last successful deploy until the next one; hold the nightly (`PAUSE_NIGHTLY=true`) while rolled back.
- A release stuck as a draft holds no tag. Delete it and start again.

### Going back past the lane fix

Before the `/lane-articles` route in `workers/control/src/download.rs`, a job could stay at `Downloading` for good: three download lanes in one isolate block each other, and the provider object keeps counting a batch that an aborted lane never read.

First set a speed limit above your line speed on the dashboard, such as `1000000` (KiB/s), and keep it for as long as the older version runs. With any limit a job downloads with one reader and no lanes, in every version. Then:

- **By hand.** Run `wrangler rollback <version> -c workers/control/wrangler.toml` with the `Previous versions` ID from the `deploy-production.yml` run that shipped the change you are leaving. Leave Articles as it is, because the newer one serves an older Control. If Articles has to go back as well, the order does not matter.
- **With a merged revert.** Nothing more to do. The run uploads Articles first, and it refuses the newer lanes until they are replaced or hand their step back to the Workflow. That takes three minutes for each attempt per article, so six by default.
- **When that run stops between Articles and Control.** Finish it with `gh run rerun <run-id> --failed`. To drop the revert instead, roll Articles back to the `Previous versions` ID of the run's first attempt, which is the version with the fix. A later attempt lists the reverted version there. Until one of the two is done, a job without a speed limit waits and then fails with a provider error; retry it afterwards.
- **When a job already stands still on the older version.** Only a different version frees it, so go forward: roll Articles and then Control to the `Deployed` IDs of the run that shipped the fix, with `--durable-objects-code-update-mode immediate`. It takes both, because the old lanes hold on to their places as well. This brings the change you left back.
