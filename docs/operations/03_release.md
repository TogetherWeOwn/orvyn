# Release runbook

How Orvyn ships. The whole flow lives in `.github/workflows/release.yml`; this page explains the parts a person has to know or set up once. Operator detail for the Workers is in [01 · Control Worker](./01_control-worker.md#staging-and-production-releases).

## Channels

| Channel | Trigger | What it produces |
| --- | --- | --- |
| nightly | Scheduled (`17 9 * * *`) or manual `nightly` | The four Workers built from `main` and deployed to staging (`--env staging`), then a prerelease tagged `vX.Y.Z-nightly.YYYYMMDD.N`. Only when `main` is at least 20 hours and one commit past the last nightly |
| stable | Manual `stable`, or push a `vX.Y.Z` tag | The commit the latest published nightly staged, built again and deployed to production, then a release tagged `vX.Y.Z`. Stable never ships a commit nightly has not staged |
| preview | Manual only | An untagged draft release for any branch. Nothing is deployed |

Set the repository variable `PAUSE_NIGHTLY=true` to stop scheduled nightlies. Manual runs still work.

Agents may start a release themselves (a manual `nightly`, `stable` or `preview` run of `release.yml`) whenever they are working toward a specific release; it needs no separate approval. The scheduled nightly stays daily at 09:17 UTC.

## How a version is decided

Versions are semver, tagged `vX.Y.Z`; the first release starts the series. The version comes from the tag. Every Worker version is tagged with the full commit SHA (`wrangler deploy --tag`), and the crates are not published, so no file carries the version and there is no finalize job.

## One-time setup

1. Environment `staging` holds `CLOUDFLARE_API_TOKEN`, `R2_S3_ACCESS_KEY_ID`, `R2_S3_SECRET_ACCESS_KEY` and `OPS_ALERT_WEBHOOK` as secrets, and `STAGING_HOST` as a variable. `CLOUDFLARE_ACCOUNT_ID` is a variable.
2. Environment `production` holds the same secrets for production plus `WEB_ANALYTICS_SITE_TOKEN`. It admits only `main` and `v*` tags and should require a reviewer. The token is static, so no OIDC federation is needed.
3. Optional: add `DISCORD_RELEASE_WEBHOOK_URL` for announcements.

## Cutting a stable release

1. Confirm the latest nightly is healthy: its staging deploy passed and the staging checks in [01 · Control Worker](./01_control-worker.md#staging-and-production-releases) look right.
2. Review any pending D1 migration and rehearse its undo in isolation first.
3. Run `gh workflow run release.yml --ref main -f channel=stable`. Without a `version` input, stable takes the version the latest nightly previewed.
4. Approve the `production` deployment, then watch **Deploy to production**: it applies D1 migrations and deploys egress, articles, PAR2 and control, and checks every Worker serves the commit.
5. Watch the release for 30 minutes with `tools/obs-watch.py --watch-release "$SHA"`.

## Recovering

- A failed deploy is never cancelled by a newer run. Fix the cause and re-run the failed jobs.
- A release stuck as a draft holds no tag. Delete it and start again.
- The deploy summary records each Worker's previous version and the D1 Time Travel bookmark taken before migrations. Roll a Worker back with `wrangler rollback <version> -c <config>`, and D1 with `wrangler d1 time-travel restore DB --bookmark <bookmark>` only when a migration must be undone.
