# Release runbook

How Orvyn ships. Every merge to `main` deploys production, with no approval step, unless it changes only the files that the deploy workflow lists in `paths-ignore`, mainly tests. The flow lives in `.github/workflows/deploy-production.yml`; version tags are in `release.yml`. Operator detail for the Workers is in [01 · Control Worker](./01_control-worker.md#deploys).

## What a merge does

A pull request merges only when the required `Check` is green and review is done. The push to `main` runs `deploy-production.yml` (its header and `.github/scripts/deploy-workers.sh` say what it does), which posts the `deploy / production` commit status the version tags follow and alerts `OPS_ALERT_WEBHOOK` when it fails. Run it again for `main` with `gh workflow run deploy-production.yml --ref main`.

Pull requests preview as test sites instead of a shared staging deploy ([00 · Development](./00_development.md#test-sites)).

## Migrations

Production deploys the moment a PR merges, so the previous release must keep working against the new schema. Ship a D1 change in two releases:

1. **Expand.** Add tables, nullable columns and indexes. Give each new `NOT NULL` column a non-null default so the previous release can still insert rows. Release the code that uses them.
2. **Contract.** Once no live code mentions a column or table, drop or rename it in its own PR.

The `Migrations` job in `Check` (`.github/scripts/check-migrations.cjs`) catches the mechanical violations.

A schema that the previous release can use does not make that release's own results correct. Before you merge #329, [empty the queue](./01_control-worker.md#deploying-the-par2-check-for-the-first-time).

## Version tags

`release.yml` only labels what is live; it never deploys. Its header and inputs describe the nightly, stable and preview channels. Set the repository variable `PAUSE_NIGHTLY=true` to stop scheduled nightlies.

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

- A failed deploy is never cancelled by a newer run. Fix the cause, then run `deploy-production.yml` again on `main`. A re-run deploys the commit of the original run, even when `main` has moved on, so re-run a failed job only in the latest run.
- The deploy summary records each Worker's previous version and the D1 Time Travel bookmark taken before migrations. Roll a Worker back with `wrangler rollback <version> -c <config>`, and D1 with `wrangler d1 time-travel restore DB --bookmark <bookmark>` only when a migration must be undone. Rollback-safe migrations make the Worker rollback enough. Always name the version, because Wrangler otherwise picks one itself.
- After `wrangler rollback` or `wrangler versions deploy`, run `wrangler deployments status -c <config>` and go on only when it shows the version you named, alone at 100%. Wrangler can end with success after you decline its prompt, with nothing changed.
- Or merge a revert; it deploys like any other change. Do not merge one that takes Articles below its [rollback floor](#lease-reports).
- `Previous versions` in a run's summary is what was live before that run. `Deployed` is what the run put live, so rolling back to the `Deployed` version of the last run changes nothing: Cloudflare restarts a Durable Object only for [a different version](https://developers.cloudflare.com/durable-objects/deployments/durable-objects-code-updates/).
- Do not go back to a version from before the PAR2 check (#329) while any job waits or runs, by hand or with a revert. That version can damage files on its own, so fix forward or follow [the steps for it](./01_control-worker.md#going-back-past-the-par2-check).
- Going back to a version without the `/lane-articles` route has [its own steps](#going-back-past-the-lane-fix). Articles has a [rollback floor](#lease-reports): do not take it back to a version without `lease-reports=1`.
- `wrangler rollback` does not change the `deploy / production` status, so version tags keep following the last successful deploy until the next one; hold the nightly (`PAUSE_NIGHTLY=true`) while rolled back.
- A release stuck as a draft holds no tag. Delete it and start again.

### Lease reports

A lane object reports a failed login to the provider's original object, which may run another version. `deploy-workers.sh` starts the message of each Articles version with `lease-reports=1` when its original objects take reports of both kinds: a `failure`, as every version so far sends it, and a `refused` login that older original objects cannot misread. No lane object sends `refused` yet. A version that reads `refused` but does not send it is a **bridge**.

**Rollback floor.** Once a version with `lease-reports=1` has been live, do not take Articles back to one without it, by rollback, by revert or by hand. An older original object can charge a refused login to the login that replaced it, or hold back every account after a connection limit. If the version with the message is broken, fix it forward.

**Land the bridge on its own.** The change that makes lane objects send `refused` must be a later PR. Do not merge or squash it together with the first `lease-reports=1`, because older original objects drop such reports and start no cooldown. `deploy-workers.sh` does not look at the live version, so nothing stops that merge for you. Before you merge the later PR:

1. Wait until the bridge's `deploy-production.yml` run has succeeded.
2. Run this from the root of an up-to-date clone, with Wrangler 4.169.0. It changes nothing:

   ```sh
   (
     live=$(wrangler deployments status -c workers/control/wrangler.articles.toml --json |
       jq -er '.versions | select(length == 1 and .[0].percentage == 100) | .[0].version_id') &&
       tag=$(wrangler versions view "${live:?}" -c workers/control/wrangler.articles.toml --json |
         jq -er '.annotations | select((.["workers/message"] // "" | split(" ")[0]) == "lease-reports=1")
           | .["workers/tag"] // "" | select(test("^[0-9a-f]{40}$"))') &&
       commit=$(git rev-parse --verify --quiet "${tag:?}^{commit}") &&
       git show "${commit:?}:.github/scripts/deploy-workers.sh" | grep -x 'lease_reports=1' &&
       git grep -qF 'refused: None,' "${commit:?}" -- workers/control/src/download.rs &&
       echo "bridge $live from $commit is live at 100%"
   )
   ```

3. Merge only when the last line starts with `bridge`. Then hold other deploys, rollbacks and variable edits of Articles until the merge has deployed.

**If the check prints no `bridge` line, stop.** Do not merge the later PR, and do not copy the message onto a version by hand. The live version is unmarked, the traffic is split, or the version could not be read. First check that `main` is a bridge:

```sh
git fetch origin main &&
  git show origin/main:.github/scripts/deploy-workers.sh | grep -x 'lease_reports=1' &&
  git grep -qF 'refused: None,' origin/main -- workers/control/src/download.rs &&
  echo 'main is a bridge'
```

If it is, run `deploy-production.yml` on `main`, which puts one new Articles version live at 100%, and check again. If it is not, or the live check still fails, leave Articles as it is and find the cause.

A deployment at 100% says which version new objects start, not which version each running object has. An older original object can remain until it restarts, and nothing reports that.

### Going back past the lane fix

Before the `/lane-articles` route in `workers/control/src/download.rs`, a job could stay at `Downloading` for good: three download lanes in one isolate block each other, and the provider object keeps counting a batch that an aborted lane never read.

First set a speed limit above your line speed on the dashboard, such as `1000000` (KiB/s), and keep it for as long as the older version runs. With any limit a job downloads with one reader and no lanes, in every version. Articles stays at or above its [rollback floor](#lease-reports), so only Control goes back:

- **By hand.** Run `wrangler rollback <version> -c workers/control/wrangler.toml` with the `Previous versions` ID of Control from the `deploy-production.yml` run that shipped the change you are leaving. Leave Articles as it is, because the newer one serves an older Control.
- **Not with a merged revert.** It takes Articles below the floor as well, and nothing stops it.
- **When such a revert was merged anyway,** wherever its run stopped, do not re-run it. Merge a PR that undoes it. While `main` is a bridge, that run puts a bridge live again. Until then, a job without a speed limit can wait and then fail with a provider error; retry it afterwards.
- **When a job already stands still on the older Control.** Only a different version frees it, so go forward. This brings the change you left back.
  1. Roll Control to its `Deployed` ID of the run that shipped the fix, with `--durable-objects-code-update-mode immediate`.
  2. If the job still stands still, a provider object may hold its places too, so Articles needs a different version as well. Run `deploy-production.yml` on `main`, which uploads a new one.
