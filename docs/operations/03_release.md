# Release runbook

How Orvyn ships. A merge to `main` changes nothing in production; a maintainer starts each deploy by hand. The flow lives in `.github/workflows/deploy-production.yml`; version tags are in `release.yml`. Operator detail for the Workers is in [01 · Control Worker](./01_control-worker.md#deploys).

## Deploying

A pull request merges only when the required `Check` is green and review is done. Start a deploy of the head of `main` once its own `Check` is green:

```sh
gh workflow run deploy-production.yml --ref main
```

Nothing else starts `deploy-production.yml`. `.github/scripts/release-gate.sh` runs before the job reads a secret and stops the run when `main` has moved on or its `Check` has not passed. Start a new run then; a rerun keeps the old commit. A deploy ships every merge since the live release, so `.github/scripts/live-release.sh` finds that release, every later commit whose deploy may have changed production and the versions that Cloudflare serves after a rollback by hand, and the same check runs against each before anything migrates. The deploy marks each version with its commit, which is how the script knows what serves. A version uploaded by hand without that mark (`--tag` with the full commit) stops the next deploy until you roll back to a marked one. When a migration stops the deploy, revert the migration that drops or renames. Then deploy code that no longer uses the name, and merge a drop again after that. Replace a rename: add the new name, move the code, then drop the old one. This works only while no deploy can have applied the migration, and CI lets only a plain drop go that no later migration builds on. Anything else, a rename too, goes only together with all code and migrations merged since the live release. One that a deploy can have applied stays, and the code has to work without the name. `.github/scripts/deploy-workers.sh` says what the deploy does. The run posts the `deploy / production` commit status the version tags follow and alerts `OPS_ALERT_WEBHOOK` when it fails.

Pull requests preview as test sites instead of a shared staging deploy ([00 · Development](./00_development.md#test-sites)).

## Migrations

A deploy migrates before the new version is live, so the previous release must keep working against the new schema. Ship a D1 change in two releases:

1. **Expand.** Add tables, nullable columns and indexes. Give each new `NOT NULL` column a non-null default so the previous release can still insert rows. Release the code that uses them.
2. **Contract.** Once no live code mentions a column or table, drop or rename it in its own PR.

The `Migrations` job in `Check` (`.github/scripts/check-migrations.cjs`) catches the mechanical violations.

## Version tags

`release.yml` only labels a commit; it never deploys. Its header and inputs describe the nightly, stable and preview channels. Set the repository variable `PAUSE_NIGHTLY=true` to stop scheduled nightlies.

## One-time setup

1. Environment `production` holds `CLOUDFLARE_API_TOKEN`, `R2_S3_ACCESS_KEY_ID`, `R2_S3_SECRET_ACCESS_KEY`, `WEB_ANALYTICS_SITE_TOKEN`, `CLOUDFLARE_OBSERVABILITY_TOKEN` and `OPS_ALERT_WEBHOOK` as secrets and `CLOUDFLARE_ACCOUNT_ID` as a variable. Its only protection is a branch policy for `main`.
2. Environment `staging` holds the non-production `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`, the `WORKERS_DEV_SUBDOMAIN` variable and the test-site sweep key. Its branch policy admits `main` only; `preview.yml` runs from `main` (`pull_request_target`) and builds PR code in a job without secrets. Optional variables `PREVIEW_CF_ACCESS_TEAM_DOMAIN` and `PREVIEW_CF_ACCESS_AUD` put an Access application in front of previews; without them preview control denies requests.
3. The `preview` label exists in the repository.
4. Each workflow that uses `pull_request_target` has an [Actions policy](#actions-policies).
5. Optional: add `DISCORD_RELEASE_WEBHOOK_URL` for announcements.

### Actions policies

GitHub [blocks `pull_request_target` by default](https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target) in public repositories. Each workflow that uses it needs a repository policy that targets the file. The policies live in **Settings > Actions > Policies**, not in git, so no check in CI notices a missing one.

| Workflow | Policy | Allowed events |
| -------- | ------ | -------------- |
| `pr-vouch.yml` | `Events for pr-vouch` (39642) | `pull_request_target`, `issue_comment`, `push` |
| `pr-limits.yml` | `Events for pr-limits` (39643) | `pull_request_target`, `schedule`, `workflow_dispatch` |
| `preview-cleanup.yml` | `Events for preview-cleanup` (39648) | `pull_request_target`, `workflow_dispatch` |
| `preview.yml` | `Events for preview` (39649) | `pull_request_target` |

A policy blocks every event it does not list, so it must name each event under the file's `on:`. When you rename one of these files or change its events, update the policy too. Before you allow `pull_request_target` for another file, confirm that no job runs PR code with secrets or a write token. Print the live policies with:

```sh
repo=repos/TogetherWeOwn/orvyn
gh api "$repo/actions/policies" --jq '.policies[].id' | while read -r id; do
  gh api "$repo/actions/policies/$id" --jq '"\(.id) \(.enforcement) \(.conditions.workflow_path.include) \(.rules[].parameters.allowed_events)"'
done
```

**When a run has no jobs.** A blocked run ends at once as `startup_failure` with zero jobs and no log. `gh run view` blames "a workflow file issue", but the file can be valid, and its other events can still pass. **Policy insights**, below **Policies** in the settings sidebar, lists blocked runs. An organization owner can read the reason in the audit log:

```sh
gh api -X GET orgs/TogetherWeOwn/audit-log -f per_page=5 \
  -f phrase='repo:TogetherWeOwn/orvyn action:workflows.actions_policy_violation' \
  --jq '.[] | "\(.created_at / 1000 | todate) \(.event_name): \(.violations[].message)"'
```

**To verify a policy.** GitHub refuses to re-run a `startup_failure`, so open a new pull request. Check it before you push to it again: the lookup below uses the latest commit, and a push does not start PR Limits.

1. Find the number of the new PR with `gh pr list --repo TogetherWeOwn/orvyn`.
2. Set `pr` to that number, for example `pr=340`.
3. List the runs for its head commit:

```sh
head_sha=$(gh pr view "${pr:?set pr to the PR number}" --repo TogetherWeOwn/orvyn --json headRefOid --jq .headRefOid) &&
  gh run list --repo TogetherWeOwn/orvyn --commit "${head_sha:?no head commit found}" --event pull_request_target \
    --json headSha,workflowName,status,conclusion,url
```

Keep both `:?` guards. Given an empty value, `gh pr view` uses the current branch's PR and `gh run list` lists the runs of every commit, so another PR's `success` can look like proof.

- **PR Vouch and PR Limits** start when the PR opens. Both must end in `success`, and PR Vouch must leave one `vouch:` label on the PR.
- **Deploy preview** does not start when a PR opens. It deploys when someone adds the `preview` label, and again when a PR with that label gets a push or is reopened.
- **Clean up preview** deletes the site when someone removes the `preview` label, even though the PR no longer has it, or when a PR that still has it closes.

Both preview workflows also start for other labels, and for PRs without `preview`, but those runs end as `skipped`. A skipped run is not proof that a preview works. Check both the next time a PR needs a [preview](./00_development.md#test-sites): the first must comment the site's URL, and the second must delete the site.

## After a deploy

Watch the release for 30 minutes with `tools/obs-watch.py --watch-release "$SHA"`. A regression is fixed forward with a new PR, or rolled back first as below.

## Recovering

- A failed deploy is never cancelled by a newer run. Fix the cause, then start `deploy-production.yml` again on `main`.
- The deploy summary records each Worker's previous version and the D1 Time Travel bookmark taken before migrations. Roll a Worker back with `wrangler rollback <version> -c <config>`, and D1 with `wrangler d1 time-travel restore DB --bookmark <bookmark>` only when a migration must be undone. Rollback-safe migrations make the Worker rollback enough.
- Or merge a revert and deploy it. A revert of the change that made deploys manual (#417) brings back the deploy on every merge, so first run `gh workflow disable deploy-production.yml`.
- `Previous versions` in a run's summary is what was live before that run. `Deployed` is what the run put live, so rolling back to the `Deployed` version of the last run changes nothing: Cloudflare restarts a Durable Object only for [a different version](https://developers.cloudflare.com/durable-objects/deployments/durable-objects-code-updates/).
- Going back to a version without the `/lane-articles` route has [its own steps](#going-back-past-the-lane-fix). Between versions that have it, any order is safe.
- `wrangler rollback` does not change the `deploy / production` status, so version tags keep following the last successful deploy until the next one; hold the nightly (`PAUSE_NIGHTLY=true`) while rolled back.
- A release stuck as a draft holds no tag. Delete it and start again.

### Going back past the lane fix

Before the `/lane-articles` route in `workers/control/src/download.rs`, a job could stay at `Downloading` for good: three download lanes in one isolate block each other, and the provider object keeps counting a batch that an aborted lane never read.

First set a speed limit above your line speed on the dashboard, such as `1000000` (KiB/s), and keep it for as long as the older version runs. With any limit a job downloads with one reader and no lanes, in every version. Then:

- **By hand.** Run `wrangler rollback <version> -c workers/control/wrangler.toml` with the `Previous versions` ID from the `deploy-production.yml` run that shipped the change you are leaving. Leave Articles as it is, because the newer one serves an older Control. If Articles has to go back as well, the order does not matter.
- **With a merged revert.** Start a deploy of `main`. The run uploads Articles first, and it refuses the newer lanes until they are replaced or hand their step back to the Workflow. That takes three minutes for each attempt per article, so six by default.
- **When that run stops between Articles and Control.** Finish it with a new run from `main`, which includes the revert. To drop the revert instead, roll Articles back to the `Previous versions` ID of the run that stopped, which is the version with the fix. A later run lists the reverted version there. Until one of the two is done, a job without a speed limit waits and then fails with a provider error; retry it afterwards.
- **When a job already stands still on the older version.** Only a different version frees it, so go forward: roll Articles and then Control to the `Deployed` IDs of the run that shipped the fix, with `--durable-objects-code-update-mode immediate`. It takes both, because the old lanes hold on to their places as well. This brings the change you left back.
