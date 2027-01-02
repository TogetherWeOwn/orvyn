# Control Worker

Operator runbook for the four Workers: setup the repository cannot do, hand deploys and rollback, recovery, and debugging. Run the commands from the workspace root; building needs worker-build 0.9.0 on `PATH`. Local development and checks are in [00 · Development](./00_development.md) and releases in [03 · Release](./03_release.md). What a feature does, its API and its limits are in the code (start at `workers/control/src/api.rs`).

## Cloudflare Access

Place the control route behind a Cloudflare Access application that covers both root and `APP_BASE_PATH`. Set `CF_ACCESS_TEAM_DOMAIN` to your team domain, such as `https://team.cloudflareaccess.com`, and `CF_ACCESS_AUD` to the application's AUD tag. For automated API clients, use an Access policy that accepts a service token or another noninteractive Access identity, and have the client or its gateway present that credential in addition to the Worker API key.

Two optional Worker variables narrow access further (`workers/control/src/access.rs` parses both):

- `ACCESS_ALLOWED_HOSTS`: a comma-separated list of exact hostnames that are already routed and covered by Access. Include the current hostname.
- `ACCESS_ROLE_MAP`: a JSON object mapping `subject:<sub claim>` or `service:<common_name claim>` to `admin`, `operator`, `reader` or `submitter`. With a map set, unlisted identities are denied.

If a full-key rotation response is lost, an authorized Cloudflare operator can recover by deleting the `full` scope row from D1, which restores the deployment's `API_KEY` secret. Check the serving environment and record that recovery alongside the audit before changing the credential row.

## Bindings and storage

Control and articles share the D1 database and both need the same `CONFIG_KEY` Worker secret, a Base64-encoded 32-byte key. Set `API_KEY` on control. Keep the articles, PAR2 and egress Workers service-only.

Set the staging bucket's incomplete multipart expiry to one day, and enable incomplete multipart expiry on each final bucket, including an external S3 target: bucket lifecycle rules cover uploads whose IDs never reach D1.

For a media client that imports from the destination bucket, mount the bucket on its host with a bucket-scoped read credential and map the Worker's completed path to the mount. Exclude `_duplicates/` and `_indexes/`: they hold rejected and retained NZBs, which can carry archive password metadata.

```sh
rclone mount completed-remote:bucket /mnt/worker-downloads --read-only --vfs-cache-mode off \
  --dir-cache-time 0 --exclude '/_duplicates/**' --exclude '/_indexes/**'
```

Keep this mount read-only. Through a writable mount, an app that moves files removes the finished file from the bucket. Apps that can copy import straight from the read-only mount. Apps that always move fail on it, and a failed upgrade can leave the library with neither the old file nor the new one. [Choose how the app reads finished files](#choose-how-the-app-reads-finished-files) lists both groups.

Keep `--dir-cache-time 0`. Without it, rclone reuses a folder listing for five minutes, so the next job in the same category stays hidden and some apps stop looking for it.

With it, every lookup lists the folders again. Allow about four list requests each time an app checks a job, and one more for each further 1,000 jobs in the category. An app that checks one waiting job every minute sends about 175,000 a month. An idle mount sends none. R2 bills list requests as [Class A operations](https://developers.cloudflare.com/r2/pricing/).

For live benchmark costs, set the `BENCHMARK_ACCOUNT_ID` Worker variable and the `BENCHMARK_API_TOKEN` Worker secret, scoped to the deployment account with Analytics Read.

## Deploys

The default Wrangler targets are the production services, and a maintainer deploys them from a tag of `main` ([03 · Release](./03_release.md)). The `[env.staging]` blocks are the template for PR preview sites and for hand-run staging proofs. For remote smoke tests that need a custom domain, give a hand-run staging control a separate Access-protected domain with `--domains "$STAGING_HOST"`, its own Access settings, a fresh API key and a fresh shared control/articles encryption key, and set its `R2_S3_ACCOUNT_ID`, `R2_S3_ACCESS_KEY_ID` and `R2_S3_SECRET_ACCESS_KEY` secrets from a separate R2 token scoped to exactly the staging buckets. Use synthetic fixtures and keep external integrations disabled.

To deploy by hand in an emergency, first check the live Articles version and the commit you are about to deploy as [03 · Release](./03_release.md#checking-an-articles-target) says. If either fails, stop and [get back to a marked version](./03_release.md#getting-back-to-a-marked-version), which has its own commands. Take a commit of `main`, because the next normal deploy [stops](./03_release.md#when-the-check-stops-a-deploy) when a Worker serves any other one. Then use a clean checkout of the reviewed commit and Wrangler 4.169.0. The commands check the live Articles version again, except when there is none and `first` is `yes`. They do not check the queue: the first deploy that contains #329 needs [an empty one](#deploying-the-par2-check-for-the-first-time).

Set the following values before running the commands.

- `commit` is the full SHA of the reviewed commit.
- `env` stays empty for production. For a staging copy, set it to `staging` in both the linked Articles version check and the deploy block below, and use the staging names.
- Check the production UUID below against `DB` in the reviewed `workers/control/wrangler.toml`. For staging, set `staging_database` to the UUID in the staging provisioning record. Stop if that record is missing or disagrees with the target. Never copy the UUID from the command you are checking. Because checked-in `[env.staging]` omits `database_id`, the staging path renders temporary git-ignored configs under `workers/control/wrangler.preview.recovery-*.toml` with `database_id` set to `staging_database` and removes them on exit.
- `first` stays `no`. Set it to `yes` only when you know that the account does not have all of these Workers yet.

Before any change, each Worker must run one version at 100%. The commands also stop when they cannot read what a Worker runs. They check one Worker at a time and lock nothing, so first make sure that nobody else deploys, rolls back, runs D1 migrations or schema changes, or edits a variable or secret until they finish. Because D1 has no cross-CLI lock between the guard and `d1 migrations apply`, require exclusive D1 schema-write access across that window; if another schema change lands before migrations apply, stop and re-run from the beginning.

If traffic is split, use the affected Worker's config and the row for its running environment. Keep separate production and staging recovery records. For each serving version and any rollback target, record the Worker, version ID and full commit SHA from that environment's verified deployment or rollback evidence. Stop if any mapping is missing. For Articles, [check all live versions and the target](./03_release.md#lease-reports) first.

Get operator approval for the environment, Worker and exact version. Choose **one** action. Move traffic to a serving version, or follow [Rolling back](#rolling-back) to restore a named, schema-compatible previous version from that environment's deploy summary.

| Running environment | Move traffic | Roll back | Check before and after |
| --- | --- | --- | --- |
| Production (default) | `wrangler versions deploy <prod-live>@100% -c <config>` | `wrangler rollback <prod-previous> -c <config>` | `wrangler deployments status -c <config>` |
| Staging | `wrangler versions deploy <staging-live>@100% -c <config> --env=staging` | `wrangler rollback <staging-previous> -c <config> --env=staging` | `wrangler deployments status -c <config> --env=staging` |

Keep `--env=staging` on every staging command, including checks in linked procedures. Record both status results and [verify the approved version alone serves 100%](./03_release.md#recovering) regardless of exit status. Verify authenticated health, then restart the checks for the same environment.

Before migrations, the commands check pending changes against every serving commit and the target D1 schema. An initial deploy with no serving Workers has no live commits to compare, so the commands refuse to skip `live-base` unless the target D1 database has no existing user schema or migration history (`sqlite_schema` is empty of non-internal objects). Stop if the database is retained and inspect or restore it before applying migrations. Append the D1 bookmark and attempt ID printed before migrations to the operator's recovery record; never overwrite earlier records from an interrupted run.

Wrangler can end with success after you decline a prompt, so its exit status does not prove a change. The commands therefore stop unless every migration is applied, and unless each Worker runs the version from this run at 100% with this invocation's unique attempt ID. At the migration prompt, Ctrl-C stops them too. A stop can leave some Workers deployed. All of them are deployed only when the last line says `all Workers run` and the commit. To resume after a partial stop, check `wrangler deployments status` for each Worker (with `--env=staging` in staging), restore any split Worker to a single 100% version using the table above, keep the earlier bookmark and attempt record intact, and start a fresh invocation so a new unique attempt ID verifies the retry.

```sh
(
  set -o pipefail
  commit='<commit>'
  env=''
  staging_database=''
  production_database='9f8bcee6-65c1-462f-91d6-0ceed0bc4cc5'
  expected=$production_database
  if [ "$env" = staging ]; then expected=$staging_database; fi
  first=no
  egress=workers/egress/wrangler.toml
  articles=workers/control/wrangler.articles.toml
  par2=workers/par2-repair/wrangler.toml
  control=workers/control/wrangler.toml
  configs=("$egress" "$articles" "$par2" "$control")
  names=(nzb-egress nzb-articles nzb-par2 nzb-control)
  suffix=${env:+-$env}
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
  live() {
    wrangler deployments status -c "$1" ${env:+"--env=$env"} --json |
      jq -ser 'select(length == 1 and (.[0] | type == "object")) | .[0].versions |
        select(type == "array" and length == 1 and (.[0] | type == "object") and .[0].percentage == 100) |
        .[0].version_id | select(type == "string" and length > 0 and (test("[[:space:][:cntrl:]]") | not))'
  }
  missing() {
    if answer=$(wrangler deployments status -c "$1" ${env:+"--env=$env"} --json 2>&1); then
      return 1
    fi
    case $answer in
      *'This Worker does not exist on your account. [code: 10007]'*) ;;
      *) return 1 ;;
    esac
  }
  marked() {
    wrangler versions view "$1" -c "$articles" ${env:+"--env=$env"} --json |
      jq -se 'length == 1 and (.[0] | type == "object") and (.[0].annotations | type == "object"
        and (.["workers/message"] | type == "string" and (split(" ")[0] == "lease-reports=1"))
        and (.["workers/tag"] | type == "string" and length == 40 and (test("[^0-9a-f]") | not)))'
  }
  ready() {
    local index config version
    live_workers=()
    for index in "${!configs[@]}"; do
      config=${configs[index]}
      if version=$(live "$config"); then
        [ "$config" != "$articles" ] || marked "$version" || return 1
        live_workers+=(--worker "${names[index]}$suffix")
      else
        [ "$first" = yes ] && missing "$config" || return 1
      fi
    done
  }
  put() {
    config=$1 message=$2
    shift 2
    wrangler deploy "$@" -c "$config" ${env:+"--env=$env"} \
      --var "RELEASE_SHA:$commit" --tag "$commit" --message "$message" &&
      version=$(live "$config") &&
      wrangler versions view "$version" -c "$config" ${env:+"--env=$env"} --json |
        jq -se --arg tag "$commit" --arg message "$message" \
          'length == 1 and (.[0] | type == "object") and (.[0].annotations | type == "object" and .["workers/tag"] == $tag and .["workers/message"] == $message)'
  }
  { [ -z "$env" ] || [ "$env" = staging ]; } &&
  attempt=$(node -e 'console.log(require("node:crypto").randomUUID())') &&
  [[ "$attempt" =~ ^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$ ]] &&
  run="by hand $attempt" &&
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
        articles=$staging_articles &&
        configs=("$egress" "$articles" "$par2" "$control")
    fi &&
    grep -x 'lease_reports=1' .github/scripts/deploy-workers.sh &&
    ready &&
    bash .github/scripts/build-workers.sh &&
    changes=$(git status --porcelain --untracked-files) && test -z "$changes" &&
    ready &&
    export WRANGLER_BUILD_PREBUILT=1 &&
    database=$(wrangler d1 info DB -c "$control" ${env:+"--env=$env"} --json |
      jq -ser --arg name "nzb-control$suffix" --arg expected "$expected" '
        select(length == 1) | .[0] | select(.name == $name and .uuid == $expected) | .uuid') &&
    if [ "${#live_workers[@]}" -eq 0 ]; then
      wrangler d1 execute DB --remote --yes -c "$control" ${env:+"--env=$env"} --json \
        --command "SELECT count(*) AS n FROM sqlite_schema WHERE lower(name) NOT GLOB 'sqlite_*' AND lower(name) NOT GLOB '_cf_*'" |
        jq -se 'length == 1 and (.[0] | type == "array" and length == 1 and .[0].success == true and (.[0].results | type == "array" and length == 1) and .[0].results[0].n == 0)'
    else
      scripts/shared-check live-base "${live_workers[@]}" \
        --d1 "workers/control/migrations/=$database" -- node .github/scripts/check-migrations.cjs '{base}'
    fi &&
    bookmark=$(wrangler d1 time-travel info DB -c "$control" ${env:+"--env=$env"} --json |
      jq -ser 'select(length == 1) | .[0].bookmark | select(type == "string" and length > 0 and (test("[[:space:][:cntrl:]]") | not))') &&
    test -n "$bookmark" &&
    printf 'D1 bookmark for %s before migrations (attempt %s): %s\n' "$database" "$attempt" "$bookmark" &&
    wrangler d1 migrations apply DB --remote -c "$control" ${env:+"--env=$env"} &&
    wrangler d1 migrations list DB --remote -c "$control" ${env:+"--env=$env"} | grep 'No migrations to apply' &&
    put "$egress" "$run" &&
    put "$articles" "lease-reports=1 $run" --keep-vars &&
    put "$par2" "$run" --keep-vars &&
    put "$control" "$run" --keep-vars &&
    echo "all Workers run $commit"
)
```

From an Access client, verify the dashboard and authenticated API respond, and run the synthetic benchmark for a write/read/cleanup smoke test. With composed publication on, publish a single-volume stored ZIP holding a 32 MiB member to R2 (archives whose volumes are all 5 MiB or smaller are never composed); once it completes, confirm the completed bucket shows `UploadPartCopy` operations in its R2 metrics for that minute and that control logged no `copying` warning. After a release passes its health check, post `{"kind":"service_ready","release":"<full SHA>"}` to `/api/notifications/event` with Access and the full API key to announce it once per notification destination.

The production `CLOUDFLARE_API_TOKEN` needs Workers Scripts Edit, D1 Edit, and permission to update the production custom domain. Create a Cloudflare Web Analytics site for the production hostname with manual snippet installation and automatic injection off, and store its public site token as the production environment secret `WEB_ANALYTICS_SITE_TOKEN` before the first deploy. For a staging copy, supply a site token for its hostname when deploying control. Verify that the dashboard and HTML errors each contain one beacon, the browser can POST to the collector, and a Worker-generated error shows the ID from `X-Request-ID`.

During the post-deploy watch ([03 · Release](./03_release.md#after-a-deploy)), keep the production hostname health probes running. For a read-only investigation, set `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_ANALYTICS_TOKEN` (Account Analytics Read with Web Analytics site access) and `CLOUDFLARE_OBSERVABILITY_TOKEN` (Workers Observability Read); `tools/obs-watch.py --help` lists its options.

```sh
tools/obs-watch.py
tools/obs-watch.py --from 2026-12-04T20:20:00Z --to 2026-12-04T20:55:00Z \
  --version "$WORKER=$VERSION_UUID" --request-id "$REQUEST_ID"
```

### Rolling back

For a failed or partial deployment, use the run summary and Cloudflare's Deployments tab to identify the services that changed. If the previous Worker versions support the current schema, use Cloudflare version rollback on the affected services and verify authenticated health. Name each version yourself. Then:

- Roll control back before the PAR2 service: control copies stored ZIP members through the PAR2 service's `/publish` route, so an older PAR2 version under a newer control fails those publications.
- Do not take Articles below its [rollback floor](./03_release.md#lease-reports), even when the previous version supports the current schema. [Check](./03_release.md#checking-an-articles-target) each Articles version before you make it live. This holds for every rollback below as well.
- Deploy the corresponding control and articles versions together, except when that Articles version fails the check or you go [back past the lane fix](./03_release.md#going-back-past-the-lane-fix). Then only control goes back. No check in CI covers that pair, so download a test job afterwards.
- Across a dictionary checkpoint layout change (4 KiB rows or the version 3 column layout), an active large RAR5 extraction using the newer layout fails its next slice. Retry that job after the rollback.
- **Fix forward past the stricter PAR2 check (#329).** No older build can run jobs safely, so do not roll back to one while any job waits or runs, and do not download a test job on it. See [Going back past the PAR2 check](#going-back-past-the-par2-check).
- If a migration needs an undo, pause writers and use the rehearsed recovery procedure and the recorded bookmark. Time Travel replaces data written after the bookmark, so reconcile that data before restoring. Recheck the queue, service bindings and API after recovery.
- `--keep-vars` keeps a variable an older build does not set. To turn `BYOB_READS` or `PUBLISH_COMPOSE` off, set it to `"0"` or `off` in the Wrangler files and release, or roll back to versions that have it off; deleting the line is not enough.
- Before rolling back to a build that predates migration 0010, record any timed pause and let URL grabs and the jobs they created finish. If work must be recovered after rollback, use the verified pre-deploy D1 bookmark or re-submit any affected source URLs. Reset a lingering manual pause after rollback when it came from a timer.
- Before rolling back to a build without `workers/control/src/hold.rs`, stop new submissions and pause requests. Clear manual and timed queue pauses, disable bandwidth pause windows and resume post-processing. Resume or cancel paused jobs and let active runs finish or cancel them. Confirm both `SELECT count(*) FROM jobs WHERE running = 1` and `SELECT count(*) FROM staging_uploads WHERE object_key LIKE '%-held'` return 0 before rollback. A running step can still enter a hold after the pause request. Older coordinators cannot send the `resume` event that releases a held Workflow.
- Before rolling back to a build that predates migration 0030, let deferred cleanups finish if you can: wait until `SELECT count(*) FROM jobs WHERE cleanup = 1 AND quota_charged_at IS NOT NULL` returns 0. The older build ignores a deferred download's quota charge until that job's cleanup finishes, so it can start another download at the quota. It then charges the job at that time, even if you reset the quota or a new period began after the first charge. It never counts a download that you deleted from the queue while its cleanup was deferred.
- Before rolling back to a release that accepts only hour-based bandwidth windows, restore a pre-upgrade settings copy or remove the minute-based windows while the new Worker is active. Keep the additive D1 migration in place.

Cloudflare does not roll a Worker back past a Durable Object migration. Control versions from migration `v3` onward define `PipelineLauncher` and `DownloadLane`, so an earlier control version cannot be restored that way. To return downloads to one file at a time, started from the queue object, deploy the serving control version again with `DOWNLOAD_LANES` set to `1` and `PLACEMENT_HINT` set to an empty string. The Articles Worker's `PLACEMENT_HINT` only places provider objects created later. Code that is older again ships as a new version that still exports both classes.

`PLACEMENT_HINT` names the queue coordinator, and a renamed coordinator waits out Cloudflare's post-deploy overlap before it ticks (`HANDOVER_FENCE` in `workers/control/src/coordinator.rs`), so dispatch pauses for about six minutes after the name changes. To roll back to a control version older than the coordinator handover (migration `0023_queue_coordinator.sql`):

1. Set `PLACEMENT_HINT` to an empty string on the serving version.
2. Wait until `queue_control.previous_coordinator` is `NULL` and `coordinator` is `queue`, about six minutes later. The regional object clears that column itself, after deleting its alarm, so a `NULL` means it has stopped. Its logs show `queue_coordinator_retired`.
3. Deploy the older version. Older code ignores the added columns.

### Deploying the PAR2 check for the first time

Merging #329 deploys nothing. Once it is merged, the next [deploy](./03_release.md#deploying) ships it, also one that you start for another change. The build before it can show a job as `Completed` with a damaged file, and it goes on starting jobs until the new one has taken over. The newer build does not check a job that is already in history. So empty the queue before that deploy:

1. Look for a draft of the migration. The deploy workflow also stops by itself when the production database already ran one. A deploy that skips the workflow, such as one by hand or to a staging copy, needs this check: run `SELECT name FROM d1_migrations WHERE name LIKE '%publication_folder.sql'` on every database that the deploy reaches. If it returns a row, stop and do not deploy. That database already ran a draft of the migration, so the deploy would skip the final one, or fail on it before it uploads a Worker. Do not rename the row. Compare the schema first, or recreate the database if it is disposable.
2. [Empty the queue](#empty-the-queue-before-a-version-change) on the older build.
3. Start the deploy, and finish the last steps of that procedure.

If you cannot stop every source of jobs, or if the count does not stay at 0, do not deploy.

### Empty the queue before a version change

A paused queue is not enough. It still starts a `Force` job, and a feed, the inbox, a scheduled action, an app or a nested NZB can add one or resume the queue at any time. Only a bandwidth rule that pauses all transfers holds a `Force` job too, but it also holds the job that runs. So that rule comes last:

1. Write down the time. Stop the sources of jobs, and keep them stopped until step 8. Stop your apps from adding jobs. In the settings, turn off every feed, the inbox and every scheduled action. Write down what was on.
2. Keep the jobs that wait from starting. Pause each waiting job by itself, also each `Force` job. Do not pause the queue yet, because that can fail the job that runs. Set the transfer quota to a tiny number such as `0.000001` GiB, and make sure that the quota is enabled. The quota also holds the nested NZBs that the running job still adds. It works only if the text below it says that new downloads are held. It does not say so when nothing was downloaded in this quota period. Then a nested NZB can still start, so wait for it too.
3. Wait until no job runs.
4. In the settings, add a bandwidth rule that pauses all days from 0:00 to 24:00. It must be the last rule in the list, because the last rule that matches wins. Then pause the queue without a time limit, and pause each job that still waits by itself.
5. Check that this returns 0. If not, find the source that is still on, wait for the job or pause it, and check again.

   ```sql
   SELECT count(*) FROM jobs WHERE running = 1 OR cleanup = 1
     OR state IN ('queued', 'active', 'cancelling', 'ingesting');
   ```

6. Change the version. Wait until the deploy has succeeded, and then six minutes more, because the older queue object can go on for that long.
7. Run the query of step 5 again. Then run this with the UTC time at which you finished step 4. A job that it returns may have run on the older build.

   ```sql
   SELECT id, name, state FROM jobs
   WHERE max(coalesce(started_at_ms, 0) / 1000, coalesce(finished, 0)) > unixepoch('YYYY-MM-DD HH:MM');
   ```

8. Remove the bandwidth rule, and set the quota back to what it was. Resume the queue and the jobs. Then turn on the feeds, the inbox, the scheduled actions and your apps.
9. If the older build is one from before #329, [check every job](#check-a-job-that-an-older-build-finished) that finished on it after step 1, and every job that step 7 found. An older result has the same risk, so check those that you need to trust too.

### Going back past the PAR2 check

A build from before #329 can show a job as `Completed` with a damaged file. The best known case is a file that the post renamed and that needs PAR2 repair. The defect is in the older build itself. It damages such a job there with or without an upgrade before it, and also a job that the newer build had started. So fix a problem forward if you can.

If you must go back, for example to get the dashboard or the API working, let the older build run no job at all:

1. Do steps 1 to 5 of [Empty the queue](#empty-the-queue-before-a-version-change) on the newer build. Also pause clients that import single files from the history field `storage`. Even with the queue empty, the older build returns the folder for a single file published in a numbered folder. The file stays in place. If those clients must keep working, fix forward.
2. Roll back. The rule, the quota and the pauses stay. Until the newer build is back, do not remove them, do not resume or retry a job, do not add one, and do not turn a feed, the inbox or a scheduled action on.
3. Deploy the newer build again. Then do steps 6 to 9 of the same procedure. Before restarting those clients in step 8, check that `storage` for a single file published in a numbered folder again includes the filename.

The database limits the damage if a job gets through, but it does not make the older build safe:

- **It enforces** that the older build fails a job that the newer build was publishing or had started again. It never shows half of the files as `Completed`. Retry the job on the newer build. A retry on the older build of a job that was started again fails once more, and history then says that a newer version started it again.
- **It does not enforce** that the older build leaves other jobs alone. It runs a job that waits, that you retry or resume, or that has `Force` priority, and it can damage it.

What happens to a job that the older build did run depends on whether history already showed it when the newer build returned:

- **Not in history yet.** The job needs no manual step. It starts again and downloads its files again. The newer build publishes in a folder whose name ends in a number, such as `-1` or `-2`, and the older build never writes to such a folder. The older build's files are removed before history says `Completed`, and nested NZBs that were not queued yet are withdrawn. A job can start again more than once while a deploy is under way. If the older build had already deleted the job's NZB, the job fails and asks you to add the NZB again.
- **Files that land late.** A write that the older build had already begun can finish after that. It can leave a file in the older build's folder, which has the same name without the number. That folder is never the job's `path`. **Delete history and files** on a `Completed` job removes the file too, if the database still lists it. It does not find a file that lands after the deletion, one of a job that has failed, or one that the older build wrote while it cleaned up the same job. Then delete that folder yourself.
- **In history.** The job keeps the older build's result and files, and the newer build does not check them. [Check a job that an older build finished](#check-a-job-that-an-older-build-finished) if you need to trust them.

The older build can also publish a job again in its own folder and leave the newer build's copy in the numbered folder. **Delete history and files** removes both.

### Check a job that an older build finished

Add the job's NZB again on the newer build and compare the results. You need the original NZB file. Do this for one job at a time:

1. In the settings, above **Media duplicates**, note whether **Reject matching article indexes** and **Reject matching job names** are on. The first one is on by default. While it is on, the NZB is refused with status 409, even after you delete the old job from history.
2. Turn both off and save. Add the NZB with the same category and post-processing. Then set both back to what they were and save. Do this right away, because any duplicate is accepted while they are off. If **Media duplicates** holds or rejects the job, set that to **Allow** for the same moment.
3. Wait until history shows the new job as `Completed` or `Failed`. The old job and its files are still there, unchanged.
4. If the new job is `Completed`, use the files in the folder in its `path`. The newer build found nothing in the post that shows damage. It [cannot see damage](../user/faq.md#can-a-completed-file-be-damaged) in a file without any checksum. If it is `Failed`, the newer build could not prove the files, so do not trust the old ones either.
5. Choose **Delete history and files** on the old job. This removes only files that this job wrote, also those outside the folder in its `path`. Then delete the copies that you or an app made of them, as described in [Read a job only when it is done](#read-a-job-only-when-it-is-done).

### Composed publication

`PUBLISH_COMPOSE = "on"` makes control build stored ZIP members in R2 with S3 `UploadPartCopy` instead of copying them through the PAR2 service (`workers/control/src/pipeline/compose.rs`). It needs an R2 API token with Object Read and Write on exactly the staging and completed buckets; store its access key ID and secret access key as the `R2_S3_ACCESS_KEY_ID` and `R2_S3_SECRET_ACCESS_KEY` secrets of the `production` GitHub environment, and the deploy adds them to control. Add an R2 lifecycle rule on the staging and completed buckets that deletes `_staging/compose-probe/` objects after one day, for interrupted invocations or failed deletes.

### Attributing runtime disconnects

For Control HTTP, join Workers Logs on the serving version and the platform request ID. Control logs a start event before handling and a prepared-response event once the response and its `X-Request-ID` are ready. A prepared response can coexist with a disconnect during delivery. An observed disconnect with only a start event identifies the interrupted route. Treat a missing prepared event alone as insufficient evidence of cancellation.

For a Workflow, use the platform request ID to identify an invocation's `DownloadPipeline.run` and step events. A later successful retry or completed instance does not settle the outcome of an earlier invocation. The step reference stays the same across retries, so keep the platform request ID and attempt timing when correlating events.

Keep `clientDisconnected` counts from Workers Analytics grouped by service, serving version, runtime event type and response status. Workers Analytics does not supply per-invocation IDs, so leave those counts aggregate-only where they cannot be joined to retained runtime evidence. A successful Egress probe can still be counted as `clientDisconnected`: a zero Worker response status or an Egress RPC disconnect count alone does not establish an abandoned caller.

Run `GET /api/admin/egress-probe` with an admin Cloudflare Access identity and the active full API key in `X-API-Key`. It sends a fixed HEAD request through the Egress relay with no member data or caller headers. Match the response body's `egress_ref` to the Egress log's `ref` and the span's `request.id` on the serving version. Production traces are sampled, so repeat the probe with fresh HTTP requests to obtain a retained span.

Verify Egress telemetry changes on an isolated site with distinct synthetic values in the URL path, query, credential headers and body. Confirm the fixture received every value, then export the complete correlated span events and Worker logs from Cloudflare into private scratch storage and run `ops/prodproof/check_egress_telemetry.py` over them, supplying encoded credentials sent on the wire as separate canaries. Record the scanner summary and delete the test site.

### Dashboard Web Analytics browser check

Deploy the Control bundle to an isolated `ts-*` test site with `workers_dev = true`, `routes = []`, and preview URLs disabled. Configure `APP_BASE_PATH = "/downloads"`, the fixture host allowlist, a Cloudflare Access service-token policy, and a Web Analytics site for the test hostname with automatic injection off. Bind its token as `WEB_ANALYTICS_SITE_TOKEN` and keep the normal `UI_ASSETS` configuration. Bind a fresh fixture D1 database as `DB` and per-site buckets as `STAGING` and `COMPLETED`. Set fixture-only `API_KEY` and `CONFIG_KEY` secrets. Apply the repository's D1 migrations, then load the synthetic completed job from the repository root.

```sh
wrangler d1 execute DB --remote --config "$FIXTURE_CONFIG" --file ops/rum-matrix/fixture-job.sql
```

In the fixture bundle, copy `ops/rum-matrix/fixture-entry.mjs` next to `entry.mjs`. Set the fixture config's `main` to `fixture-entry.mjs` and add `entry.mjs` to its ESModule rule. Supply the fixture's `CF_ACCESS_CLIENT_ID`, `CF_ACCESS_CLIENT_SECRET` and `RUM_FIXTURE_API_KEY` (the fixture's `API_KEY`) through the environment, and run the check from the repository root with Node.js 20 or later.

```sh
npm --prefix ops/rum-matrix ci
npm --prefix ops/rum-matrix exec -- playwright-core install chromium
npm --prefix ops/rum-matrix run check -- "$FIXTURE_ORIGIN"
```

To verify commit neutrality, deploy the same dashboard sources under two different commit tags on the fixture and compare the `assets` entries in both receipts. Record the receipts, then delete the fixture Worker, Access app and service token, Web Analytics site, D1 database and R2 buckets.

### Release proof harness

`ops/prodproof/prodproof.py` runs the staging and production acceptance proof without manual steps; its docstring lists the commands and exit codes. It needs Python 3.11+, `par2`, `7z`, `lego`, passwordless `sudo` for its firewall rules, and an operator config outside the repository (`$PRODPROOF_CONFIG`, default `~/.config/prodproof/config.json`) holding references to secret files, the fixture origin address, the firewall chain, and per-target lock files.

Limit the passwordless `sudo` to `ops/prodproof/firewall_helper.py`, whose docstring has the installation steps. Install a root-owned copy with a root-owned policy, set `origin.firewall_helper` in the operator config to its path, and then remove `iptables` and `flock` from sudoers. The helper only opens the ports in its policy, only with an expiry about six hours away at most, and only deletes proof rules. Without that setting the harness still calls `iptables` directly.

```sh
python3 ops/prodproof/prodproof.py preflight --target staging --sha "$SHA"
python3 ops/prodproof/prodproof.py run --target production --sha "$SHA" \
  --case zip --case repair --case 7z --watch 30
python3 ops/prodproof/prodproof.py recover "$RUN_DIR"   # after a crash or kill -9
python3 ops/prodproof/prodproof.py compare before/receipt.json after/receipt.json \
  --manifest fixture-manifest.json --signature fixture-manifest.sig \
  --public-key fixture-manifest.pub.pem
```

`<label>.<zone>` and every name under it are reserved for prodproof: no other ACME client may request certificates for them, because a run removes the challenge TXT records its own request leaves at `_acme-challenge.<label>.<zone>`. The shared wildcard certificate is reused because the CA limits new certificates per registered domain each week.

The grouped fetch proof can set `PROVIDER_LANE_SOCKET=1`, `PROVIDER_SHARD_ZONE=<label>.<zone>` and `DOWNLOAD_LANES=4` on Control. Run it only within the acceptance harness's exclusive proof window, with the temporary proof host as the only enabled provider, and keep the fixture provider and the lane count fixed while it runs.

`queue_control.dispatch_tag` makes the proof window exclusive. It is `NULL` by default. While it holds a tag, only jobs named `<tag>-…` start, and every other job waits, including Force jobs. The harness sets it after it pauses the queue and before it changes providers. The harness clears the tag only after it verifies the restored settings. It resumes the queue only if it paused the queue. Otherwise, it wakes the coordinator for held Force jobs without changing the queue pause.

Migration 0035 records when a proof pauses the queue. An operator pause, resume, or timed pause replaces that ownership. Recovery clears a pause only while the same proof still owns it. When recovering a journal written before migration 0035, a remaining pause stays in place. Review settings and resume manually when appropriate.

The tag never expires. Resuming the queue does not clear it. If a run dies or reports a dispatch window cleanup failure, run `recover` for that run. If `preflight` finds an open window, it identifies the run by its tag, even when jobs are waiting.

If a provider was deleted during a proof run so `recover` can no longer restore the saved settings, stop the proof process first so no settings request remains in flight. Then verify the live provider settings in the dashboard (or via `GET /api/settings`) to confirm the fixture host is removed and the intended production providers are configured. Once settings are confirmed, clear the stranded tag using the Control Wrangler config (`--config workers/control/wrangler.toml`; add `--env staging` for staging)—and release `paused` only if this proof still owns an indefinite pause, preserving any operator pause—then wake the coordinator (for example, `POST /api?mode=rss_now`):

```sh
wrangler d1 execute DB --remote --config workers/control/wrangler.toml --command \
  "UPDATE queue_control
   SET dispatch_tag = NULL,
       paused = CASE WHEN paused = 1 AND pause_until IS NULL AND proof_pause_owner = '<tag>' THEN 0 ELSE paused END,
       proof_pause_owner = CASE WHEN proof_pause_owner = '<tag>' THEN NULL ELSE proof_pause_owner END
   WHERE id = 1 AND dispatch_tag = '<tag>'"
```

With `--transport socks5`, the relay port is open to any source and the per-run relay password travels before TLS, so an on-path observer can reuse it during the run; that reaches only the fixture origin, which needs its own NNTP login. Sustained scanning can fill the relay's session slots, and the receipt counts the rejected connections.

## Failure alerts

The deploy and backup jobs POST a short JSON `text` message to `OPS_ALERT_WEBHOOK` when a step fails; configure an HTTPS receiver that accepts it. The Cloudflare Workers real-time issue alert policy routes errors to the operations channel. Use a restricted receiver because Cloudflare can include diagnostics with the event. If the policy covers the full account, filter the alert by the production Worker name during triage. Keep request contents and credentials out of notifications.

## D1 backup and restore

**D1 backup** (`.github/workflows/d1-backup.yml`) exports production D1 daily and can be run manually from `main`. Use a separate `production-backup` GitHub environment restricted to `main`, with scheduled runs allowed. Set `CLOUDFLARE_ACCOUNT_ID` and `D1_BACKUP_BUCKET` as environment variables, and have the Operator provision its own D1/R2 API token and alert URL as `CLOUDFLARE_API_TOKEN` and `OPS_ALERT_WEBHOOK` secrets. Use a dedicated R2 bucket with private access and a 30-day expiration rule on `d1/`. Export holds up other D1 requests while running, and Wrangler's R2 upload accepts compressed archives up to 300 MiB. Review backup failures and the age of the latest verified object before a release.

Use an empty, isolated D1 database and a local private scratch directory to recover a backup. Keep Cron, queue runners and external integrations off during verification. Rehearse backups that exceed the disposable D1 cap on local D1 with `wrangler d1 execute --local`. For a live recovery, use the object key from the backup run summary and the recovery database UUID from Cloudflare:

```sh
umask 077
wrangler r2 object get "$BACKUP_OBJECT" --remote --file d1.sql.gz
archive_name=${BACKUP_OBJECT##*/}
expected_sha=${archive_name##*-}
printf '%s  d1.sql.gz\n' "${expected_sha%.sql.gz}" | sha256sum -c -
gzip -dc d1.sql.gz > d1.sql
wrangler d1 execute "$RESTORE_DB_ID" --remote --yes --file d1.sql
```

The SQL includes schema, data, and migration history. Check row counts for jobs, audits, configuration and final objects, then check foreign keys and the migration count. If recovering a live database, verify control and article reads with their normal bindings and retain access to the original encryption key. Plan how to resume queue and R2 state before switching both Workers to the recovered database. Delete rehearsal resources and temporary files, and confirm deletion in Cloudflare.

### Synthetic recovery rehearsal

With Python 3.11+, Node.js 24 and npm, export `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` for an account where the token can create, read, write and delete test D1 databases, R2 buckets and R2 objects, then run `python3 ops/d1_fixture_restore.py` from the repository root. It creates its own test-site resources, verifies the restore and deletes them; the hourly test-site sweep covers anything left behind. `--check-budget` checks the source fixture locally without Cloudflare credentials. For isolated parity-name replays, use `ops/prodproof/parity_fixture.py` after verifying the signed fixture.

## Connect a Usenet app

Choose the Usenet client that uses an API key and sends `addfile` or `addurl` requests to `/api`. In the Servarr apps, look for the profile with a category and a **URL Base** field. These apps share the same JSON API. The list is based on published client behavior and automated Worker checks. Actual imports depend on the app version and its filesystem access.

| Use | Apps and setup references |
| --- | --- |
| TV, movies and sports | [Sonarr](https://wiki.servarr.com/sonarr/settings), [Radarr](https://wiki.servarr.com/radarr/settings), [Whisparr](https://github.com/Whisparr/Whisparr), [Bonarr](https://github.com/WallyZ/Bonarr), [Sportarr](https://wiki.sportarr.net/features/download-clients/) |
| Music | [Lidarr](https://wiki.servarr.com/lidarr/settings) |
| Books and audio | [Readarr](https://wiki.servarr.com/readarr/settings) (retired), [Bookshelf](https://github.com/pennydreadful/bookshelf), [BookshelfNG](https://github.com/snapetech-org/bookshelfng) (retired), [Chaptarr](https://github.com/Chaptarr/chaptarr), [ChaptarrNG](https://github.com/snapetech-org/chaptarrng), [Librarr](https://github.com/Rorqualx/Librarr), [Listenarr](https://github.com/Listenarrs/Listenarr), [Livrarr](https://github.com/kkodecs/livrarr), [Shelfarr](https://github.com/Pedro-Revez-Silva/shelfarr) |
| Comics and manga | [Comicarr](https://github.com/frankieramirez/comicarr), [Issuarr](https://github.com/issuarr/issuarr), [Mangarr](https://github.com/Kha-kis/manga-arr) |
| Games | [Gamearr](https://github.com/Eckobrew/gamearr), [Gamarr](https://github.com/gamarr-app/Gamarr), [Playerr](https://github.com/Maikboarder/Playerr), [Questarr](https://github.com/Doezer/Questarr), [QuestarrNG](https://github.com/snapetech-org/QuestarrNG), [Romarr](https://github.com/sharkhunterr/romarr) |
| Mixed libraries | [AoNarr](https://github.com/aon082910/AoNarr), [HolyArrs](https://github.com/HolyArrs/HolyArrs) |
| Direct grabs from manual searches | [Prowlarr](https://wiki.servarr.com/prowlarr/quick-start-guide) sends the download. Configure each library app's own client for automated grabs and imports. |

1. In Orvyn, create a separate category for each app. Leave sorting off for those categories and set the visible history limit to zero so entries stay available through import. **Connect a Usenet app** shows the host, API path, completed path and category folders. The authenticated `GET /api/media-client` returns the same mappings.
2. Allow the app through Cloudflare Access. For clients without service-token headers, use a trusted gateway that adds the headers and preserves the method, query and body. Use the full Worker API key and an Operator identity for submission, polling and queue management. Without `ACCESS_ROLE_MAP`, every Access identity is Admin. [Map the app's identity](#cloudflare-access) to `operator`, and map each other identity that needs access. Keep keys and request URLs out of logs.
3. In the app's download client settings, enable SSL, enter the host and port (normally 443), and match the category exactly. Leave **URL Base** blank for `/api`, or enter `/downloads` for `/downloads/api`. A client with a fixed `/api` path needs a root endpoint or a gateway mapping. Use **Test** where available. Check `version`, `get_cats`, `get_config` and `fullstatus` if setup fails.
4. For imports, [choose how the app reads finished files](#choose-how-the-app-reads-finished-files): the read-only mount or a working copy. Map the exact client host and remote `misc.complete_dir` to that folder, or use identical paths if the app has no mapping feature. For an app that reads the mount, mapping `/media/incoming` to `/mnt/worker-downloads` makes the job folder `/media/incoming/tv/job` visible at `/mnt/worker-downloads/tv/job`. Preserve the category and job folders. Keep the library outside both folders.

In completed history, `path` is the job folder. For a single published file, `storage` points to that file, including any subfolders. For several files or older jobs without an object record, `storage` points to the job folder. Comicarr and Issuarr check for a file at `storage`, so use a release that produces one file and make its full path readable by the app. The dashboard and webhook still report the job folder.

Prefer an NZB upload when the indexer is private. Apps that submit by URL, including Mangarr, Playerr and Shelfarr, need a public HTTPS NZB URL reachable by the Worker. Track the returned `nzo_ids` by matching `nzo_id` and category in queue and history. Import only a `Completed` entry with readable files. Verify the app records the same ID and the library file matches the output. See the [Radarr walkthrough](#verify-a-radarr-grab-and-import).

For `Failed`, inspect `fail_message` and `failure_ref`, then retry by ID or remove the failed entry. Never import a partial folder.

### Choose how the app reads finished files

| App | Map the completed path to |
| --- | --- |
| Sonarr, Radarr, Lidarr, Readarr, Whisparr, Bonarr, Bookshelf, BookshelfNG, Chaptarr, ChaptarrNG, Librarr, Gamearr, Gamarr | A working copy. Automatic imports from this client always move the file, and there is no copy setting. |
| AoNarr | The read-only mount. Set **Import Strategy** to **Hardlink**, which copies when the library is on another filesystem. |
| Comicarr | The read-only mount. With the app stopped, set `file_opts = copy` under `[PostProcess]` in `config.ini`. The settings page does not show this option. |
| Issuarr | The read-only mount. Set **Into the library by** to **Copy**. |
| Mangarr | The read-only mount. Set **Import Mode** to **Copy**. |
| HolyArrs, Listenarr, Livrarr, Questarr, QuestarrNG, Romarr, Shelfarr, Sportarr | The read-only mount, with the default import settings. |
| Playerr | The read-only mount of [its own folder only](#keep-other-apps-files-out-of-playerr), with the default import settings. It ignores categories, so never give it the mount of the whole bucket. |

Prowlarr does not import files.

Before you start an app that reads the mount, [check that it can](#check-the-mount-before-you-start-an-app). Before you allow upgrades, [make sure you can get old library files back](#keep-old-library-files-recoverable).

Never map an app that always moves to the bucket mount. On a read-only mount the import fails. For an upgrade, most of these apps delete the old library file before they move the new one, so a failed move leaves neither. On a writable mount the import works, but the finished file is gone from the bucket. Turning off automatic removal prevents neither. Do not put an overlay filesystem over the mount either. Linux does not support changes beneath a mounted overlay, and every new job changes the bucket.

To make a working copy, save this script as `copy-job.sh`. `completed-remote` is the rclone remote behind the read-only mount. `/srv/worker-imports` is a folder on local storage with room for the job.

```sh
#!/bin/sh
set -eu
job=$1
work=/srv/worker-imports
mkdir -p "$work/staging" "$(dirname "$work/ready/$job")"
rclone copy "completed-remote:bucket/$job" "$work/staging/$job"
rclone check --download "completed-remote:bucket/$job" "$work/staging/$job"
mv -T "$work/staging/$job" "$work/ready/$job"
```

1. Map `misc.complete_dir` to `/srv/worker-imports/ready`. The job folder `/media/incoming/tv/job` is then `/srv/worker-imports/ready/tv/job`. Give the app write access to `ready`, but do not map or scan `staging`.
2. When history reports `Completed`, run `sh copy-job.sh 'tv/job'` with the category and job folder from `path`. Keep the single quotes, because folder names can contain spaces. If the name contains an apostrophe, type it as `'\''`. Run it as the app's user so the app can move the files.
3. Let the app import. Until the folder appears in `ready`, the app reports a missing path, leaves the library alone and tries again. ChaptarrNG stops instead, so choose **Retry import** there once the copy is ready.
4. Check the library file, then delete what is left of the job in `ready`.

The script compares every byte with the bucket and moves the job into `ready` only if all files match. If it fails, the app sees nothing. Fix the cause and run it again. Do not copy straight into `ready`: the app can import a partial file and delete the old library file for it. Keep `staging` and `ready` on the same filesystem so that the folder appears all at once. Copy from the remote, not from the mount, so that the check reads the bucket itself.

The import takes the working copy, and the finished files stay in the bucket until you delete them.

### Read a job only when it is done

Files appear in the bucket, and on a mount of it, before their job is done. A job can still remove them, for example when it starts again after a deploy or a rollback. Until then they can be damaged, and `copy-job.sh` copies them all the same: it proves that the copy matches the bucket, not that the files are good.

- Wait until history says `Completed`, or for the `download.completed` webhook. Then read only the folder in the job's `path`. Do not use a folder that you found by listing the bucket, because a job that starts again publishes in another folder, and an older build can leave damaged files in a folder that is not the job's `path`.
- If you copied a job earlier than that, delete the copy from `staging` and `ready`, and from the library if an app imported it. Once history says `Completed`, copy the folder in `path`. Do this even if the folder has the same name.
- If history says `Failed`, delete the copy and do not make another.

### Keep other apps' files out of Playerr

A separate category is not enough for Playerr. It ignores the category you set in it and reads one page of Orvyn's **History** with jobs from every app. It tries each completed job on that page and imports any it can read that has an `.nsp`, `.xci`, `.pkg`, `.iso`, `.exe`, `.zip`, `.rar` or `.7z` file.

For each job, Playerr tries the folder you map. If the job is outside that folder, it tries the path that Orvyn reports. Close off both before you start Playerr:

1. Choose a folder name that no other category has ever used, such as `playerr`. No other category may ever have used a folder inside it either, such as `playerr/software`. Moving or renaming the other category does not free its old folder. Orvyn leaves finished jobs where it published them, so Playerr can still import them and replace a library file.
2. Before you set anything up, list that folder in the bucket:

   ```sh
   rclone lsf completed-remote:bucket/playerr
   echo $?
   ```

   The only output must be `0`, which means that the listing worked and the folder is empty.
   - If it lists anything, choose another unused name and run the check again. Never clear the folder to make it pass, because it can hold another app's finished jobs.
   - If it prints an error or another number, stop. Fix the error and run the check again. A failed listing does not show that the folder is empty.
   - If you are not sure that the name is unused, choose another one, even if the folder is empty. Its files may have been deleted, or a job may not have finished yet.
3. In Orvyn, add a category with that name, `playerr`, that only Playerr uses. Do not use `default`, where downloads without a category can go. Under **Category defaults**, leave **Output directory** blank so that the folder gets the category's name. Leave **Indexer category aliases** blank too, so that tagged downloads from other apps stay out.
4. Compare the folders listed under **Connect a Usenet app**, including **Default**. No other category may use the folder `playerr` or a folder inside it. Playerr's folder must not be inside another category's folder either. Check this again whenever you add a category or change a folder. If another category ever uses Playerr's folder, even for one job, stop Playerr and start again at step 1 with a new name.
5. Give Playerr its own mount of that folder only:

   ```sh
   rclone mount completed-remote:bucket/playerr /mnt/playerr --read-only --vfs-cache-mode off --dir-cache-time 0
   ```

   This works before the first job finishes. A folder inside the mount of the whole bucket does not exist until then, so a container cannot map it.
6. Keep the path that Orvyn reports away from Playerr:
   - **In a container**, map only `/mnt/playerr` from the bucket. Never map the whole bucket, even if it shows only Playerr's folder today.
   - **Without a container**, do not mount or link anything at the reported path. Mount the bucket for other apps somewhere else, such as `/mnt/worker-downloads`. If another app on the same machine needs the reported path, run Playerr in a container.
7. In Playerr's download client, set **Category** to `playerr`, then set **Remote Path** to `/media/incoming/playerr` and **Local Path** to `/mnt/playerr`.
8. Run `ls -d /media/incoming` as Playerr's user. If Playerr runs in a container, use a container with the same image and folder mapping. The command must report that the path does not exist. If the path exists, do not start Playerr, whatever the folder shows. Another category's folder appears there only when its first job finishes. Go back to step 6.

Step 8 does not check Playerr's own folder, so do steps 1 to 4 as well. If you have ever changed the completed path, older jobs still report the earlier one. Run step 8 for that path too.

Playerr forgets what it has tried when it stops. At the next start it imports its listed jobs again and replaces library files with the same name. Choose **Archive** in **History** for each Playerr job once you have [checked its library file](#recover-a-download-an-app-missed).

The page holds at most the newest 500 entries, even if you keep unlimited history. Failed jobs and other apps' jobs count too. An older job can return to the page when you archive or delete newer entries.

### Check the mount before you start an app

Start the mount first, then the apps that read it. Before you start an app, read one byte of a finished file through the mount:

```sh
head -c 1 '/mnt/worker-downloads/tv/job/file.mkv' | wc -c
```

Use a job that **History** lists as `Completed`. Run the command as the app's user. If the app runs in a container, run it in a container with the same folder mapping, and use the path the app sees. If you have no finished job yet, add a small NZB in Orvyn first.

The mount is readable if the command prints `1`. If it prints `0` or does not answer, leave the app stopped and fix the mount. Seeing the folder is not enough, because it is still there but empty when the mount is down. A container that started before the mount can keep seeing the empty folder, so restart it.

The check covers only that moment. If the mount or the bucket fails later, [look for downloads an app missed](#recover-a-download-an-app-missed).

### Keep old library files recoverable

An upgrade replaces a file in the library. The bucket still has the new file if the import fails, but the old one can be gone. In apps that use a working copy, set **Recycling Bin** where there is one.

On the read-only mount, four apps remove or overwrite the old file before the new one is complete when they import automatically. They are Sportarr, Issuarr, Comicarr and Playerr. Mangarr is a fifth case, but only in **Manual Import**. If the bucket stops answering during the copy, the import can fail and leave a partial file in the library. rclone retries some failures, but do not count on it to cover an outage.

- **Sportarr** removes the old file first. Under **Media Management**, set **Recycle Bin Path** to a folder outside the library. Create the folder yourself and let Sportarr write to it. If it is missing or not writable, the old file can be deleted for good. **Recycle Bin Cleanup** empties the bin after 7 days unless you change it.
- **Issuarr** has no recycle bin. With **Copy**, it writes over a library file that has the same name. **Move duplicates to a folder** does not help, because it only works with **Move**. Back up the library before an upgrade. Use separate copies or snapshots, not hard links, which Issuarr overwrites too.
- **Comicarr** and **Playerr** have no recycle bin either and replace a file that has the same name. Back up their libraries in the same way. Playerr can also [repeat earlier imports](#keep-other-apps-files-out-of-playerr) each time it starts.
- **Mangarr** has two kinds of import. A normal import copies to a staging folder first, so a failed copy leaves the library file alone. **Manual Import** with **Copy** writes straight over a library file that has the same name, and does not ask first. If that copy fails, the old file is gone. If you set a volume, Mangarr names the file by your naming format, so it can replace a file even when the source name is different. The **Recycle Bin** in Mangarr keeps series you remove, not files that an import overwrites. Back up the series folder before every manual import.

To back up a folder, copy it to a new place outside the library while no import is running:

```sh
cp -a '/library/Series' '/backup/Series before import'
```

Use a new name for each backup, so that a damaged file never replaces a good copy. Keep the backup until you have opened the new file.

To restore a file, stop the app, copy the old file back and compare the two:

```sh
cp -a '/backup/Series before import/file.cbz' '/library/Series/file.cbz'
cmp '/backup/Series before import/file.cbz' '/library/Series/file.cbz'
```

`cmp` prints nothing when the files are the same. If the failed import used a new file name, delete that partial file. [Check the mount](#check-the-mount-before-you-start-an-app) before you start the app and import again.

Sportarr does not put the old file back after a failed upgrade. Copy it from the bin and remove the date and time from the front of its name. The bin can also hold a partial file from the failed attempt, so check that the file plays.

Sportarr can read a working copy instead of the mount. It waits until the folder appears, and an outage can no longer interrupt its import. Do not do this with Issuarr, which checks for the file once and then stops looking.

### Recover a download an app missed

Issuarr, Comicarr and Playerr look for a finished download once. If the mount is down or the bucket does not answer at that moment, they can stop looking, and fixing the mount does not make them look again. The finished file stays in the bucket until you delete it.

1. [Check that the mount is readable](#check-the-mount-before-you-start-an-app).
2. Find the job in Orvyn's **History** and leave it there until the import has succeeded. Issuarr can only find a job that is listed. If you archived it, switch **View** to **Archive** and choose **Restore**.
3. [Back up the library](#keep-old-library-files-recoverable) if the import can replace a file.
4. Bring the job into the app:
   - **Issuarr**: choose **Restart** in its menu. When it starts, it looks again for its own downloads that are still marked **Snatched** and still listed in Orvyn. **Completed download handling** must be on. The length of **History** does not matter, because Issuarr asks for each job by its ID.

     Issuarr forgets a download that is more than 90 days old when it sends a new one. A restart then does not find it. Open **Tools**, then **Post-processing**, enter the job folder in **Folder** and choose **Process folder**. Enter only that job's folder, because Issuarr also processes every folder inside it.
   - **Playerr**: do not restart it to recover a job. A restart repeats earlier imports, and it misses a job that is not among the newest 500 entries. Copy the job to a new folder in the library instead, then compare the two:

     ```sh
     mkdir '/library/job' && cp -a '/mnt/playerr/job/.' '/library/job/'
     diff -r '/mnt/playerr/job' '/library/job'
     ```

     If the job finished in a folder that Playerr used before, copy it from the mount of the whole bucket instead. If `mkdir` reports that the folder exists, use another name in both commands. `diff` prints nothing when every file is whole. If the copy failed or `diff` prints anything, delete the folder you just made and copy again. Then choose **Scan Now** next to **Library (Scan Folder)** in Playerr's settings. The scan needs IGDB credentials and skips `.zip`, `.rar` and `.7z` files by default.
   - **Comicarr**: no restart is needed. Open **Activity**, then **Needs you**, and choose **Import** on the download. **Folder** must be the job folder as Comicarr sees it. Put the name of the finished file in **File or folder name**, then choose **Import**.
5. Check that the import succeeded, not only that the app tried. Playerr logs `Successfully processed download` even when the file was missing or the copy failed. Compare the library file with the finished file, or open it. Then archive the job. Do not archive a job that another app has yet to import.

### Turn off automatic removal

With the recommended Operator identity, turn off the app's automatic removal of completed and failed downloads. In Sonarr, Radarr, Lidarr, Readarr and Whisparr, turn off **Remove Completed** and **Remove Failed** on the download client. Both are on by default. These apps always send `del_files=1`, which requires Admin, so an Operator gets HTTP 403. The refused request changes nothing, so the entry and its files stay. The app repeats a refused completed removal each time it processes downloads.

Clear the entries yourself. In **History**, choose **Archive** for an imported job and **Delete history** for a failed one. An Operator can do both, and neither deletes finished files. The API equivalents are `GET /api?mode=history&name=delete&value=<id>&del_files=0` with `archive=1` for a completed job and `archive=0` for a failed one.

Published client versions send these requests for one job:

| Automatic removal | Request | Operator | Admin |
| --- | --- | --- | --- |
| Completed, Servarr apps and their forks except Bonarr | `archive=1&del_files=1` | 403, no change | Archives the entry once and keeps the files |
| Failed, the same apps | `archive=0&del_files=1` | 403, no change | Permanently removes the failed job |
| Completed or failed, AoNarr, Bonarr, HolyArrs, Shelfarr and Sportarr, and Listenarr when set to delete files | `del_files=1` without `archive=1` | 403, no change | **Permanently deletes the job and its finished files** |
| Completed, Comicarr and Issuarr | Neither option | Permanently removes the entry and keeps the files | Same |
| Failed, Comicarr and Issuarr | `del_files=1` | 403, no change | Permanently removes the failed job |

Do not give an app an Admin identity to make removal work. Admin can also change settings and delete finished files. You can restore an archived entry from **History**. You cannot restore a permanently removed one.

These settings do not change how an app imports. A Servarr app moves the file either way, and before it sends a completed removal it deletes what is left of the download through its own path. The Worker cannot prevent either, so [give the app a working copy](#choose-how-the-app-reads-finished-files) and never a writable bucket mount.

## Verify a Radarr grab and import

1. Run Radarr 7.0.3.10918 on loopback with a temporary data directory and a
   separate empty library. Use the official Linux release with
   `Radarr -nobrowser -data=<data-dir>`. Bind it to `127.0.0.1` and set its
   listening port before startup in `<data-dir>/config.xml`.
2. Bind a gateway to another loopback port. Forward `/api` to the
   configured Worker over HTTPS, preserving the query, HTTP method and multipart
   body. Inject the Access service token headers at the gateway. Add the
   compatible Usenet download client in Radarr with the gateway host and port,
   no URL base, the Worker API key, and the `movies` category. Use the client's
   **Test** action to verify the connection and category.
3. Add a Remote Path Mapping for the gateway host. Use the Worker's
   `get_config` value for `misc.complete_dir` as the remote path and the
   `ready` folder of a [working copy](#choose-how-the-app-reads-finished-files)
   as the local path. Keep the category directory and job folder under that
   directory exactly as returned in history. Do not mount the bucket there:
   Radarr moves the file when it imports.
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
   Once history reports `Completed`, run `sh copy-job.sh 'movies/job'` with the
   job folder from `path`. Radarr reports a missing path until the script
   succeeds, and can import as soon as it does. Run Radarr's
   `RefreshMonitoredDownloads` command or wait for its scheduled import. Verify
   `downloadFolderImported` for the same download ID in Radarr's history and
   verify the size or SHA-256 of the file it put in the library. Check that the finished file is still in the
   bucket. Stop the temporary client and gateway, revoke test credentials and
   remove the test data.

## Debugging

**Error references.** The dashboard offers **Copy reference** on request and job errors. API errors return the same reference in `ref` and `X-Request-ID`, and failed history entries return `failure_ref`. Search for the reference as the `ref` field in Workers Logs; the same field follows a request or step through its service bindings. For a failed download, expand the search to the event's `job_ref` to see other steps and the correlated queue submission. For a saved-provider connection failure, search by the response's `X-Request-ID` and service `provider_connections`.

**NNTP connections.** Provider connection logs report rising `connection_peak` values by job and `server_slot`. The count measures shared socket permits, including connections that are dialing or closing. A grouped download reads through several provider objects that share the limit, and each reports its own peak. Compare it with `connection_limit` and use server counters to confirm successful article retrieval.

**Provider errors.** A download step that ends with `provider errors prevented confirming whether some articles are missing` does not say what failed. Search for the step's `ref` and read `error_class`. Each failed batch logs one of these, without hosts, credentials or article IDs:

| `error_class` | What failed |
| --- | --- |
| `proxy_connect_failed` | The socket to the SOCKS5 proxy did not open. The log does not separate a DNS failure from a refused connection. |
| `proxy_handshake_failed` | The proxy answered but refused the login or the tunnel, or dropped the connection. |
| `provider_connect_failed` | The direct connection to the provider did not open. |
| `provider_tls_failed` | TLS with the provider failed inside the proxy tunnel. |
| `provider_session_failed` | The provider refused the login or dropped the session before it accepted a request. |
| `provider_connect_timeout` | The connection did not become ready within the provider's timeout, at any of these stages. |
| `article_service_unavailable` | Control could not reach the Articles Worker, or it returned an error. No provider connection is implied. |
| `provider_capacity` | Every allowed connection to the provider stayed busy. |
| `article_batch_failed` | Control could not use the reply, for example because it was cut short. |

An `article_batch_outcome` event with `provider_errors` and none of these classes means that the connection opened and reading failed, or that another download held the connection. An article counts as missing only when a provider says so. A failed connection says nothing about the article, so the step fails and the Workflow retries it.

**Connection limit.** `The provider refused logins over its connection limit. Lower Connections for this server` means that the provider accepted no connection at all, so the download paused for a minute at a time until its retries ran out. Another client may use the account, or the plan may allow fewer connections. While the provider accepts some, the download goes on with those and tries the others again every minute. Set **Connections** to what the plan allows to avoid the refused logins.

**CPU per job.** Workers cannot read their own CPU time, so stage receipts carry no CPU figures. Join them with Cloudflare analytics: control CPU per job comes from the Workflow instance, and service and Durable Object CPU from the job's time window, because only one job runs at a time. A step that the runtime stops at the CPU limit cannot record itself.

**Job outcomes.** Analytics Engine samples, so weight every count from the `METRICS` dataset by `SUM(_sample_interval)`. A Workflow can finish normally while its job fails for a known input or recovery issue. Compare the job-outcome points with the Workflow instance statuses and inspect step attempts for CPU-limit errors, including those followed by a successful retry. Reconcile Control, Articles, PAR2 and Egress `scriptThrewException` and `exceededResources` counts against Workflow step attempts and Workers Logs, and report unmatched errors or job failures as `unattributed` gaps.

### Production Worker observability settings

Use the full commit SHA from the successful production deployment or the recorded rollback, a Cloudflare token with Workers Scripts Read for the production account, and a checkout that contains the release commit. The token file supplies `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`; for a file with comma-separated `CLOUDFLARE_ACCOUNT_IDS`, add `--account-id "$PRODUCTION_ACCOUNT_ID"`.

```sh
python3 -I ops/prodproof/check_worker_observability.py \
  --release "$RELEASE_SHA" --token-env /path/to/workers-read.env
python3 -B -m unittest discover -s ops/prodproof -p test_check_worker_observability.py
```

### Per-release job costs

`ops/prodproof/job_cost.py` joins finished attempts from Analytics Engine with Cloudflare usage by UTC minute and reports list-price costs per serving release. Run it with the read-only optloop token file, and use an end time that allows telemetry to settle.

```sh
python3 -I ops/prodproof/job_cost.py \
  --token-env /path/to/analytics-read.env \
  --since 2026-12-04T07:10:00Z --until 2026-12-04T14:15:00Z
```

It is a window estimate: a minute's usage is divided among the job attempts that share it, and can include API traffic, cleanup or background work during active minutes. Cloudflare Analytics may sample and can arrive late.
