# Release runbook

How Orvyn ships. A merge to `main` changes nothing in production; a maintainer starts each deploy by hand. The flow lives in `.github/workflows/deploy-production.yml`; version tags are in `release.yml`. Operator detail for the Workers is in [01 · Control Worker](./01_control-worker.md#deploys).

## Deploying

A pull request merges only when the required `Check` is green and review is done. Once the head of `main` has its own green `Check`, tag that commit and start a deploy on the tag.

Before the first deploy that contains #329, [empty the queue](./01_control-worker.md#deploying-the-par2-check-for-the-first-time). Nothing in the workflow checks this. Then run:

```sh
tag=production-$(date -u +%Y%m%d-%H%M%S)
gh api 'repos/{owner}/{repo}/git/refs' -f ref="refs/tags/$tag" -f sha="$(gh api 'repos/{owner}/{repo}/commits/main' --jq .sha)"
gh workflow run deploy-production.yml --ref "$tag"
```

The `production` environment gives its secrets only to a run on a `production-*` tag, and only the release app and organization owners can make or move one. So a run on `main`, also an old one that starts late, gets none of them.

Nothing else starts `deploy-production.yml`. Before it changes anything, the run makes two checks:

1. `.github/scripts/release-gate.sh` runs before the job reads a secret. It stops the run when `main` has moved on or its `Check` has not passed. Tag the new head and start again then, because a re-run keeps the old commit.
2. `scripts/shared-check live-base` asks Cloudflare which commit each Worker serves, also after a rollback by hand, and asks D1 which migrations it has. A deploy ships every merge since the live release, so all migrations that production lacks have to work with the serving code and with the new code.

Then `.github/scripts/deploy-workers.sh` migrates and uploads. It marks each version with its commit, as the variable `RELEASE_SHA` and as the version tag. The job alerts `OPS_ALERT_WEBHOOK` on failure or cancellation. To undo a deploy, see [Recovering](#recovering).

If preflight refuses the deploy, the deploy step is skipped, or writing the start marker fails, this run changes nothing in production and leaves any previous successful `deploy / production` status on that commit intact.

The workflow posts the `deploy / production` status that version tags follow only if the deploy step reports `started=true`. This marks the first attempt to apply D1 migrations. A failed or cancelled run after that point can replace an earlier success even if nothing changed.

Check the run log for changes this attempt made and the job result to see whether it completed successfully. To see which versions serve traffic now, run `wrangler deployments status -c <config>` for each Worker.

Pull requests preview as test sites instead of a shared staging deploy ([00 · Development](./00_development.md#test-sites)).

## Migrations

A deploy migrates before the new version is live, so the previous release must keep working against the new schema. Ship a D1 change in two releases:

1. **Expand.** Add tables, nullable columns and indexes. Give each new `NOT NULL` column a non-null default so the previous release can still insert rows. Release the code that uses them.
2. **Contract.** Once no live code mentions a column or table, drop or rename it in its own PR. Deploy the release that stopped using it before you merge that PR. Otherwise the next deploy finds the old code still live and refuses the drop.

The `Migrations` job in `Check` (`.github/scripts/check-migrations.cjs`) compares with `main` and fails a pull request that breaks these rules. `main` can be ahead of production, so the deploy runs the same check against production.

A migration on `main` stays as it is: put a change in a new file.

### When the check stops a deploy

Nothing has changed in production. The log names the reason:

- **A migration drops or renames something that the code still uses.** The drop was merged before the release that stopped using it was live, or a Worker was rolled back since. After a rollback, [put the newer version live again](#recovering) and start a new run. Otherwise the drop has to come out of its file. The `Migrations` check refuses every edit, so this needs a reviewed change to the check for that one file. That review runs the new code's inserts on the schema that keeps the column or table.
- **A pending `CREATE` creates nothing.** Production already has something with that name, so D1 would skip the statement. This needs a reviewed change to the check too.
- **A Worker serves a version that no deploy marked, or a commit that is not on `main`.** Somebody uploaded it or changed a variable by hand. [Roll back](#recovering) to a version from a deploy, then start again. Articles stays above its [rollback floor](#lease-reports).
- **A migration had more than one text on `main`.** D1 records only the name of a migration, and the serving code lacks this one because a deploy stopped halfway. Compare the production schema and data with each text (`git log -p -- FILE`). Then add `--applied FILE=BLOB` to the step in a pull request, with the blob from `git rev-parse COMMIT:FILE`.
- **Production has a migration that this commit lacks.** Put the file back as it was.
- **Cloudflare gave no answer.** Start a new run.

## Version tags

`release.yml` only labels a commit; it never deploys. Its header and inputs describe the nightly, stable and preview channels. Set the repository variable `PAUSE_NIGHTLY=true` to stop scheduled nightlies.

## One-time setup

1. Environment `production` holds `CLOUDFLARE_API_TOKEN`, `R2_S3_ACCESS_KEY_ID`, `R2_S3_SECRET_ACCESS_KEY`, `WEB_ANALYTICS_SITE_TOKEN`, `CLOUDFLARE_OBSERVABILITY_TOKEN` and `OPS_ALERT_WEBHOOK` as secrets and `CLOUDFLARE_ACCOUNT_ID` as a variable. Its only protection is a deployment policy that admits only `production-*` tags.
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

- A failed deploy is never cancelled by a newer run. Fix the cause, then tag `main` and start `deploy-production.yml` again. A re-run keeps its old commit, so it stops when `main` has moved on. Either way, first [check the commit](#checking-an-articles-target) that it deploys.
- The deploy summary records each Worker's previous version and the D1 Time Travel bookmark taken before migrations. Roll a Worker back with `wrangler rollback <version> -c <config>`, and D1 with `wrangler d1 time-travel restore DB --bookmark <bookmark>` only when a migration must be undone. Rollback-safe migrations make the Worker rollback enough. Always name the version, because Wrangler otherwise picks one itself.
- After `wrangler rollback` or `wrangler versions deploy`, run `wrangler deployments status -c <config>` and go on only when it shows the version you named, alone at 100%. Wrangler can end with success after you decline its prompt, with nothing changed.
- Before you roll Articles back, [check](#checking-an-articles-target) the live side as well as the target. Neither `Previous versions` nor `Deployed` shows that a version is above the rollback floor. `wrangler deployments status -c workers/control/wrangler.articles.toml` lists every live version with its share.
  - **Every live version passes.** Roll back to a target that passes.
  - **A live version fails, whatever its share.** Do not roll back to the target yet, even if it passes. [Get back to a marked version](#getting-back-to-a-marked-version) first, which puts a bridge live. If only a variable or secret edit removed the message, follow [that case](#lease-reports) instead.
- Or merge a revert and deploy it. Check the resulting commit first, and do not merge a revert that fails. A revert of the change that made deploys manual (#417) brings back the deploy on every merge, so first run `gh workflow disable deploy-production.yml`.
- `Previous versions` in a run's summary is what was live before that run. `Deployed` is what the run put live, so rolling back to the `Deployed` version of the last run changes nothing: Cloudflare restarts a Durable Object only for [a different version](https://developers.cloudflare.com/durable-objects/deployments/durable-objects-code-updates/).
- Do not go back to a version from before the PAR2 check (#329) while any job waits or runs, by hand or with a revert. That version can damage files on its own, so fix forward or follow [the steps for it](./01_control-worker.md#going-back-past-the-par2-check).
- Going back to a version without the `/lane-articles` route has [its own steps](#going-back-past-the-lane-fix). Articles has a [rollback floor](#lease-reports): do not take it back to a version without `lease-reports=1`.
- `wrangler rollback` does not change `deploy / production` statuses. Nightly and manually dispatched stable version tags follow the newest commit whose latest production deploy status is `success`. If a retry of the same commit posts `failure`, it supersedes the earlier success, so tags may follow an older eligible commit. Verify the serving version separately for each Worker with `wrangler deployments status -c <config>`. Hold the nightly (`PAUSE_NIGHTLY=true`) while rolled back.
- A release stuck as a draft holds no tag. Delete it and start again.

### Lease reports

A lane object reports a failed login to the provider's original object, which may run another version. It names a refused login or connection limit in `refused`, because original objects from before that field could charge them to an account that did not fail. Those ignore the field, so they start no cooldown.

`deploy-workers.sh` starts the message of each Articles version with `lease-reports=1` when its original objects read `refused`. Before it changes anything, the script requires the live Articles Worker to run one such version at 100%, with a release tag. A first deploy passes.

**Land the bridge on its own.** The first commit with `lease-reports=1` reads `refused`, but its lane objects do not send it. Merge that commit in its own PR, without the change that sends `refused`. Merge that change only after the first commit's Articles version is live at 100% and passes the [check](#checking-an-articles-target). If one merge or squash holds both, `main` has no bridge to deploy, and the script stops the deploy because the live version is unmarked.

When `deploy-workers.sh` stops a deploy for this reason:

- **The live version is older.** [Get back to a marked version](#getting-back-to-a-marked-version), then run the deploy again.
- **The deployment is split.** [Check](#checking-an-articles-target) both versions. If both pass, move the deployment to one of them with `wrangler versions deploy <version>@100% -c workers/control/wrangler.articles.toml`, and [check that it is live](#recovering) before you go on. If either fails, get back to a marked version, even when the other one passes.
- **A variable or secret edit made a version without the message.** Check the commit that was running, from the last run's summary. If it passes, its original objects read `refused`. Deploy its Articles with [the commands for a commit](#getting-back-to-a-marked-version), without their `refused: None,` line. This records the message again. If it fails, or if someone edited the code, get back to a marked version. Do not copy the message onto a build that you have not checked.

**Rollback floor.** Do not take Articles back to a version whose message does not start with `lease-reports=1`, by rollback, by revert or by hand. That includes the `Previous versions` ID of the run that first shipped the message. A step through the first such version does not make it safe. Its lane objects still name a refused login in `failure`, and an older original object can charge that to the login that replaced the refused one, or hold back every account after a connection limit. Newer lane objects name it in `refused`, which the older original object drops, so it starts no cooldown. If a version with the message is broken, fix it forward, or go back to another one that passes the [check](#checking-an-articles-target).

A deployment at 100% says which version new objects start, not which version each running object has. Lane objects and original objects change version separately, and nothing reports which one an object still runs. An original object from before the message can therefore remain:

- **While the first version with the message rolls out,** it can still hold back an account that did not fail, whether the lane object that reports to it is old or new. Original objects that did change still cannot place every report from an older lane object, and then start no cooldown.
- **After the check passed,** it starts no cooldown for the refused logins that newer lane objects report, so the account can be tried again with each batch. For a lane object that still names them in `failure`, it can hold back an account that did not fail. Both last until it restarts.

The check also cannot see a deploy or rollback that someone makes while the script runs, and it does not cover previews, staging or deploys by hand.

### Checking an Articles target

Check every version that you are about to make live, whichever list or summary it comes from. `wrangler versions list -c workers/control/wrangler.articles.toml` shows the ones that can still be deployed. For staging, add `--env=staging` to the list command and set `env=staging` in the check below. Run the check in an up-to-date clone:

```bash
(
  set -o pipefail
  env=''
  version='<version>'
  tag=$(wrangler versions view "${version:?}" -c workers/control/wrangler.articles.toml ${env:+"--env=$env"} --json |
    jq -er '.annotations | select((.["workers/message"] // "" | split(" ")[0]) == "lease-reports=1")
      | .["workers/tag"] // "" | select(test("^[0-9a-f]{40}$"))') &&
    commit=$(git rev-parse --verify --quiet "${tag:?}^{commit}") &&
    echo "commit $commit" &&
    git show "${commit:?}:.github/scripts/deploy-workers.sh" | grep -x 'lease_reports=1'
)
```

The version passes only when this prints its commit and `lease_reports=1`. To check a commit instead, such as one that a run is about to deploy:

```sh
(
  tag='<commit>'
  commit=$(git rev-parse --verify --quiet "${tag:?}^{commit}") &&
    echo "commit $commit" &&
    git show "${commit:?}:.github/scripts/deploy-workers.sh" | grep -x 'lease_reports=1' &&
    if git grep -qF 'refused: None,' "${commit:?}" -- workers/control/src/download.rs; then
      echo bridge
    else
      echo 'not a bridge'
    fi
)
```

It passes only when this prints `lease_reports=1`. The last line matters only for [getting back to a marked version](#getting-back-to-a-marked-version). Run both checks from the repository root. Do not shorten them: without a commit, `git show` reads the files in your index and can pass.

The lane fix is no substitute. Versions from between the `/lane-articles` route and `lease-reports=1` have the fix and are below the floor.

### Getting back to a marked version

Use this when an Articles version that fails the [check](#checking-an-articles-target) has any share of the traffic. Its original objects do not read `refused`, so the next version must be a **bridge**: one that passes the check and whose lane objects do not send `refused` yet. The first version with `lease-reports=1` is one. A newer version is not, and neither is `origin/main` once its lane objects send `refused`, even though both pass the check. The bridge must also be another version than the live one, or no object restarts.

Use the same target throughout. The commands default to production. For staging, use `--env=staging` on every Wrangler command in this procedure and set `env=staging` in the block below. Staging uses its own Workers and D1. Keep the release owner informed and stop concurrent deploys, rollbacks, D1 schema changes and environment edits until recovery is complete. Because D1 has no cross-CLI lock between the guard and `d1 migrations apply`, require exclusive D1 schema-write access across that window; if another schema change lands before migrations apply, stop and re-run the guard.

1. **An uploaded bridge exists.** Take the newest version that passes, whose commit prints `bridge`, and that ran with the live Control or the Control before it. Run `wrangler versions deploy <version>@100% -c workers/control/wrangler.articles.toml` (add `--env=staging` in staging), then go to step 3.
2. **There is none.** Deploy Articles from a commit that passes and prints `bridge`:
   - `origin/main`, if it does.
   - Otherwise the last bridge on `main`, if only the commit that ended it has changed `workers` or `crates` since and every currently serving Worker commit is an ancestor of that bridge (`scripts/shared-check live-base` requires every serving commit to be an ancestor of the checked-out `HEAD`, and `--known` does not bypass that check; if any Worker serves a newer commit, use the forward-bridge branch below instead). This prints that bridge and then those changes:

     ```sh
     (
       git fetch origin main &&
         ended=$(git log --first-parent -1 --format=%H -S'refused: None,' origin/main -- workers/control/src/download.rs) &&
         bridge=$(git rev-parse --verify --quiet "${ended:?}^{commit}^") &&
         echo "bridge $bridge" &&
         git log --oneline "$bridge..origin/main" -- workers crates
     )
     ```
   - Otherwise nobody has tested that old build with the live Control and D1. Make a branch from `main`, without any revert that took it below the floor, whose lane objects name a refused login in `failure` again and leave `refused: None,`. Have it reviewed and checked, and merge it, because the next normal deploy stops when Articles runs a commit that is not on `main`. Then deploy that commit of `main`.

   In a clean checkout of that commit, build and deploy only Articles, with its full SHA for `<commit>` and Wrangler 4.169.0. Before migrations, check all serving versions and D1. Supply one `--known` pair for every unmarked version with traffic, using the full commit from its verified deployment record. This supplies the missing version-to-commit link to the same guard the normal deploy uses; if `live-base` stops because any serving Worker runs a descendant of the checked-out commit, switch to the reviewed forward-bridge branch from `main` above rather than bypassing the guard. If you cannot prove a serving version's commit, stop before migrating. Append the printed D1 bookmark and attempt ID to the operator's recovery record; never overwrite earlier records from an interrupted run. Confirm the production UUID in this example matches the reviewed Control config. For staging, set `env` to `staging` and `staging_database` to the UUID from that environment's provisioning record. Stop if the record is unavailable. Use an independent record for this comparison. Because checked-in `[env.staging]` omits `database_id`, the staging path renders temporary git-ignored configs under `workers/control/wrangler.preview.recovery-*.toml` with `database_id` set to `staging_database` and removes them on exit.

   The live deployment can be split here. Wrangler then asks whether to deploy the new version globally, and you answer `y`. It can end with success after you decline a prompt, so the commands also stop unless every migration is applied and Articles runs the version from this run at 100% with this invocation's unique attempt ID. At the migration prompt, Ctrl-C stops them too. To resume after a partial stop, keep the earlier bookmark and attempt record intact, inspect `wrangler deployments status` (with `--env=staging` in staging), and start a fresh invocation so a new unique attempt ID verifies the retry.

   ```sh
   (
     set -o pipefail
     commit='<commit>'
     env=''
     staging_database=''
     production_database='9f8bcee6-65c1-462f-91d6-0ceed0bc4cc5'
     expected=$production_database
     if [ "$env" = staging ]; then expected=$staging_database; fi
     known=(--known '<version-id>=<verified-commit>')
     suffix=${env:+-$env}
     control=workers/control/wrangler.toml
     articles=workers/control/wrangler.articles.toml
     staging_configs=()
     trap 'rm -f -- ${staging_configs[@]+"${staging_configs[@]}"}' EXIT
     with_staging_db() {
       local src=$1 dst=$2
       node -e '
         const fs = require("node:fs");
         const [src, dst, id] = process.argv.slice(1);
         const marker = "\ndatabase_name = \"nzb-control-staging\"\n";
         const text = fs.readFileSync(src, "utf8");
         const parts = text.split(marker);
         if (parts.length !== 2 || parts[1].includes("database_id =")) process.exit(1);
         fs.writeFileSync(dst, `${parts[0]}${marker}database_id = "${id}"\n${parts[1]}`);
       ' "$src" "$dst" "$expected"
     }
     { [ -z "$env" ] || [ "$env" = staging ]; } &&
       attempt=$(node -e 'console.log(require("node:crypto").randomUUID())') &&
       [[ "$attempt" =~ ^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$ ]] &&
       message="lease-reports=1 by hand $attempt" &&
       test "$(git rev-parse HEAD)" = "${commit:?}" &&
       changes=$(git status --porcelain --untracked-files) && test -z "$changes" &&
       [[ "$expected" =~ ^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$ ]] &&
       { [ -z "$env" ] || [ "$expected" != "$production_database" ]; } &&
       if [ "$env" = staging ]; then
         staging_control="workers/control/wrangler.preview.recovery-$attempt.toml"
         staging_articles="workers/control/wrangler.preview.recovery-$attempt.articles.toml"
         staging_configs=("$staging_control" "$staging_articles")
         with_staging_db "$control" "$staging_control" &&
           with_staging_db "$articles" "$staging_articles" &&
           control=$staging_control &&
           articles=$staging_articles
       fi &&
       grep -x 'lease_reports=1' .github/scripts/deploy-workers.sh &&
       grep 'refused: None,' workers/control/src/download.rs &&
       bash .github/scripts/build-workers.sh &&
       changes=$(git status --porcelain --untracked-files) && test -z "$changes" &&
       export WRANGLER_BUILD_PREBUILT=1 &&
       database=$(wrangler d1 info DB -c "$control" ${env:+"--env=$env"} --json |
         jq -ser --arg name "nzb-control$suffix" --arg expected "$expected" '
           select(length == 1) | .[0] | select(.name == $name and .uuid == $expected) | .uuid') &&
       scripts/shared-check live-base --worker "nzb-egress$suffix" --worker "nzb-articles$suffix" \
         --worker "nzb-par2$suffix" --worker "nzb-control$suffix" "${known[@]}" \
         --d1 "workers/control/migrations/=$database" -- node .github/scripts/check-migrations.cjs '{base}' &&
       bookmark=$(wrangler d1 time-travel info DB -c "$control" ${env:+"--env=$env"} --json |
         jq -ser 'select(length == 1) | .[0].bookmark | select(type == "string" and length > 0 and (test("[[:space:][:cntrl:]]") | not))') &&
       test -n "$bookmark" &&
       printf 'D1 bookmark for %s before migrations (attempt %s): %s\n' "$database" "$attempt" "$bookmark" &&
       wrangler d1 migrations apply DB --remote -c "$control" ${env:+"--env=$env"} &&
       wrangler d1 migrations list DB --remote -c "$control" ${env:+"--env=$env"} | grep 'No migrations to apply' &&
       wrangler deploy --keep-vars -c "$articles" ${env:+"--env=$env"} --var "RELEASE_SHA:$commit" --tag "$commit" --message "$message" &&
       live=$(wrangler deployments status -c "$articles" ${env:+"--env=$env"} --json |
         jq -ser 'select(length == 1 and (.[0] | type == "object")) | .[0].versions |
           select(type == "array" and length == 1 and (.[0] | type == "object") and .[0].percentage == 100) |
           .[0].version_id | select(type == "string" and length > 0 and (test("[[:space:][:cntrl:]]") | not))') &&
       wrangler versions view "$live" -c "$articles" ${env:+"--env=$env"} --json |
         jq -se --arg tag "$commit" --arg message "$message" \
           'length == 1 and (.[0] | type == "object") and (.[0].annotations | type == "object" and .["workers/tag"] == $tag and .["workers/message"] == $message)' &&
       echo "Articles runs $commit"
   )
   ```

   Until there is a bridge, leave Articles as it is. No older version and no newer one is a safe substitute.
3. Whatever Wrangler's exit status was, `wrangler deployments status -c workers/control/wrangler.articles.toml` (add `--env=staging` in staging) must show the version you meant to deploy, alone at 100%, and that version must pass the check. In production, continue with `deploy-production.yml` only for a `main` that passes. In staging, continue with the [hand deploy in staging](./01_control-worker.md#deploys). Otherwise stop here.

This does not undo what unmarked objects do until they restart, as [above](#lease-reports): they can still hold back an account that did not fail, or start no cooldown.

### Going back past the lane fix

Before the `/lane-articles` route in `workers/control/src/download.rs`, a job could stay at `Downloading` for good: three download lanes in one isolate block each other, and the provider object keeps counting a batch that an aborted lane never read.

A version from before this fix is also from before the PAR2 check (#329). Once #329 has been live, follow [the steps for that](./01_control-worker.md#going-back-past-the-par2-check) too. The older Control then runs no job, so leave out the test job below.

First set a speed limit above your line speed on the dashboard, such as `1000000` (KiB/s), and keep it for as long as the older version runs. With any limit a job downloads with one reader and no lanes, in every version. Articles stays at or above its [rollback floor](#lease-reports), so only Control goes back:

- **By hand.** Run `wrangler rollback <version> -c workers/control/wrangler.toml` with the `Previous versions` ID of Control from the `deploy-production.yml` run that shipped the change you are leaving. Leave Articles as it is if the live version passes the [check](#checking-an-articles-target); otherwise [get back to a marked version](#getting-back-to-a-marked-version) first. No check in CI covers this pair of versions, so download a test job afterwards.
- **Not with a merged revert.** Its deploy takes Articles below the floor as well, and the reverted script has no check that stops it.
- **When such a revert was merged anyway,** do not deploy it. Merge a PR that undoes it, and check that commit. If a run already deployed the revert, wherever it stopped:
  1. Do not re-run it, and do not start `deploy-production.yml` while the revert is on `main`.
  2. Merge the PR that undoes the revert. This changes nothing in production yet.
  3. Check the live Articles version. If it fails or the deployment is split, [get back to a marked version](#getting-back-to-a-marked-version). The new `main` is no bridge if its lane objects send `refused`. `Previous versions` of the run's first attempt is only a candidate to check. A later attempt lists the reverted version there.
  4. [Deploy `main`](#deploying). Its run deploys all Workers.

  While Articles lacks the route and Control has it, a job without a speed limit waits and then fails with a provider error; retry it afterwards.
- **When a job already stands still on the older Control.** Only a different version frees it, so go forward. This brings the change you left back.
  1. Check the live Articles version. If it fails or the deployment is split, get back to a marked version.
  2. Roll Control forward with `wrangler rollback <version> -c workers/control/wrangler.toml --durable-objects-code-update-mode immediate`. Use the version that was live before you went back. It must differ from the live one, and its `workers/tag` must be a commit with the lane fix: `git grep -F '"/lane-articles"' '<commit>^{commit}' -- workers/control/src/download.rs` must print the route. If no such version is left, [deploy `main`](#deploying), if it passes.
  3. If the job still stands still, a provider object may hold its places too, so Articles needs a different version as well. Use another one that passes, or deploy Articles from the commit of the live one again with [the commands for a commit](#getting-back-to-a-marked-version), without their `refused: None,` line: each upload makes a new version. Naming the live ID again changes nothing.
