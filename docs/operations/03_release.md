# Release runbook

How Orvyn ships. Every merge to `main` deploys production, with no approval step. The flow lives in `.github/workflows/deploy-production.yml`; version tags are in `release.yml`. Operator detail for the Workers is in [01 · Control Worker](./01_control-worker.md#deploys).

## What a merge does

1. A pull request merges only when the required `Check` is green (see [00 · Development](./00_development.md#checks)) and review is done.
2. The push to `main` starts **Deploy production** (`deploy-production.yml`). It builds the four Workers with `.github/scripts/build-workers.sh`, then `.github/scripts/deploy-workers.sh` records each Worker's previous version and the D1 Time Travel bookmark, applies D1 migrations, and deploys egress, articles, PAR2 and control, each tagged with the commit SHA.
3. The job posts the `deploy / production` commit status on the merge commit and alerts `OPS_ALERT_WEBHOOK` when it fails.

One deploy runs at a time (`concurrency: workers-production`, never cancelled; GitHub keeps only the newest waiting run, and the newest merge always deploys). The job times out after 15 minutes. Run it again for `main` with `gh workflow run deploy-production.yml --ref main`; a run from any other branch is skipped.

The `production` environment holds the Cloudflare credentials and admits only `main`. It has no required reviewers and no wait timer.

## Previews instead of staging

Label a same-repository PR `preview` to deploy it as test site `ts-orvyn-pr<N>` on workers.dev, with its own D1 database, R2 buckets, Workflow and four Workers (`preview.yml`, `.github/scripts/deploy-preview.sh`). Every push to the PR redeploys it and the PR gets a comment with the URL. Removing the label or closing the PR deletes the site (`preview-cleanup.yml`); the hourly test-site sweep is the backstop. Details: [00 · Development](./00_development.md#test-sites).

## Migrations

Production deploys the moment a PR merges, so the previous release must keep working against the new schema. Ship a D1 change in two releases:

1. **Expand.** Add tables, nullable columns, columns with a `DEFAULT`, and indexes. Release the code that uses them.
2. **Contract.** Once no live code mentions a column or table, drop or rename it in its own PR.

The `Migrations` job in `Check` fails a PR whose migration drops or renames a table or column that the code on the base commit still mentions, or adds a `NOT NULL` column without a `DEFAULT` (`.github/scripts/check-migrations.cjs`).

## Version tags

`release.yml` only labels what is live; it never deploys.

| Channel | Trigger | What it produces |
| --- | --- | --- |
| nightly | Scheduled (`17 9 * * *`) or manual `nightly` | A prerelease tagged `vX.Y.Z-nightly.YYYYMMDD.N` on the live commit (the newest `main` commit with a successful `deploy / production` status). Only when that commit is at least 20 hours and one commit past the last nightly |
| stable | Manual `stable`, or push a `vX.Y.Z` tag | A release tagged `vX.Y.Z` on the live commit. Without a `version` input it takes the version the latest nightly previewed |
| preview | Manual only | An untagged draft release for any branch. Nothing is deployed |

Set the repository variable `PAUSE_NIGHTLY=true` to stop scheduled nightlies. Versions are semver, tagged `vX.Y.Z`; no file carries the version.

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
- `wrangler rollback` does not change the `deploy / production` status, so version tags keep following the last successful deploy until the next one; hold the nightly (`PAUSE_NIGHTLY=true`) while rolled back.
- A release stuck as a draft holds no tag. Delete it and start again.
