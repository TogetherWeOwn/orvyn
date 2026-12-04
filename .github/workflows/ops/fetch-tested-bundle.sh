#!/usr/bin/env bash
# Fetch the exact tested main bundle once for a repository, SHA, run and attempt.
# Print a receipt on stdout. A running or failed attempt returns immediately.
set -euo pipefail
umask 077

repo=${1:?Pass owner/repository}
sha=${2:?Pass the full tested SHA}
run=${3:?Pass the workflow run ID}
attempt=${4:?Pass the attempt that built the bundle}
if [[ ! $repo =~ ^[A-Za-z0-9_-]+/[A-Za-z0-9_.-]+$ || $repo == */. || $repo == */.. ||
      ! $sha =~ ^[0-9a-f]{40}$ || ! $run =~ ^[1-9][0-9]*$ || ! $attempt =~ ^[1-9][0-9]*$ ]]; then
  echo 'Invalid repository, SHA, run ID, or attempt' >&2
  exit 1
fi

cache="${XDG_CACHE_HOME:-$HOME/.cache}/tested-worker-bundles/${repo,,}/$sha/$run/$attempt"
mkdir -p "$cache"
exec 9>"$cache/lock"
flock -x 9
archive="$cache/workers-$sha.zip"
receipt="$cache/receipt.json"
verify_archive() {
  printf '%s  %s\n' "$digest" "$1" | sha256sum --check --status
}

if [[ -f $receipt ]] &&
   digest=$(jq -er --arg repo "$repo" --arg sha "$sha" --argjson run "$run" --argjson attempt "$attempt" '
      select(.repository == $repo and .sha == $sha and .run == $run and .attempt == $attempt
        and (.expires_at | fromdateiso8601) > now)
      | .digest | select(test("^[0-9a-f]{64}$"))' "$receipt") &&
   [[ -f $archive ]] && verify_archive "$archive"; then
  cat "$receipt"
  exit 0
fi

window=$(gh api "repos/$repo/actions/runs/$run/attempts/$attempt" |
  jq -er --arg sha "$sha" --argjson run "$run" --argjson attempt "$attempt" '
    select(.id == $run and .run_attempt == $attempt and .head_sha == $sha and
      .path == ".github/workflows/ci.yml" and .event == "push" and .head_branch == "main" and
      .status == "completed" and .conclusion == "success")
    | [.run_started_at, .updated_at] | map(fromdateiso8601) | @tsv') ||
  { echo 'The requested main CI attempt has not completed successfully' >&2; exit 1; }
read -r started completed <<< "$window"

artifacts=$(gh api --paginate --slurp "repos/$repo/actions/runs/$run/artifacts?per_page=100" |
  jq -ec --arg sha "$sha" --argjson run "$run" --argjson started "$started" --argjson completed "$completed" '
    [.[] | .artifacts[] | select(.workflow_run.id == $run and .workflow_run.head_sha == $sha and
      (.created_at | fromdateiso8601 | . >= $started and . <= $completed))]')

scratch=$(mktemp -d "$cache/.fetch.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
selection_name="tested-worker-bundle-$attempt"
source_run=$run
if jq -e --arg name "$selection_name" 'any(.name == $name)' <<< "$artifacts" > /dev/null; then
  selection=$(jq -er --arg name "$selection_name" '
    map(select(.name == $name)) | select(length == 1) | .[0] |
    select(.expired == false and (.id | type == "number" and . > 0) and
      (.digest | test("^sha256:[0-9a-f]{64}$"))) | [.id, (.digest | sub("^sha256:"; ""))] | @tsv' <<< "$artifacts")
  read -r selection_id digest <<< "$selection"
  gh api "repos/$repo/actions/artifacts/$selection_id/zip" > "$scratch/selection.zip"
  verify_archive "$scratch/selection.zip"
  selection=$(unzip -p "$scratch/selection.zip" tested-worker-bundle.json |
    jq -er --arg sha "$sha" --argjson run "$run" --argjson attempt "$attempt" '
      select(.sha == $sha and .run == $run and .attempt == $attempt and
        (.source_run | type == "number" and . > 0) and (.artifact | type == "number" and . > 0) and
        (.digest | test("^[0-9a-f]{64}$"))) | [.source_run, .artifact, .digest] | @tsv')
  read -r source_run id digest <<< "$selection"
  bundle=$(gh api "repos/$repo/actions/artifacts/$id" |
    jq -ec --argjson id "$id" --argjson source_run "$source_run" --arg digest "sha256:$digest" '
      select(.id == $id and .workflow_run.id == $source_run and .digest == $digest)')
else
  # Main runs predating reuse published only the Worker archive.
  bundle=$(jq -ec --arg name "workers-$sha" 'map(select(.name == $name)) | select(length == 1) | .[0]' <<< "$artifacts")
fi

metadata=$(jq -ec --arg repo "$repo" --arg sha "$sha" --argjson run "$run" --argjson attempt "$attempt" \
    --argjson source_run "$source_run" --arg archive "$archive" '
  select(.expired == false and (.expires_at | fromdateiso8601) > now and
    (.digest | test("^sha256:[0-9a-f]{64}$")) and (.id | type == "number" and . > 0)) |
  {repository: $repo, sha: $sha, run: $run, attempt: $attempt, source_run: $source_run,
   artifact: .id, digest: (.digest | sub("^sha256:"; "")), expires_at, archive: $archive}' <<< "$bundle")
read -r id digest < <(jq -er '[.artifact, .digest] | @tsv' <<< "$metadata")
gh api "repos/$repo/actions/artifacts/$id/zip" > "$scratch/bundle.zip"
verify_archive "$scratch/bundle.zip" ||
  { echo 'The downloaded Worker bundle digest does not match GitHub metadata' >&2; exit 1; }
printf '%s\n' "$metadata" > "$scratch/receipt.json"
mv -f -- "$scratch/bundle.zip" "$archive"
mv -f -- "$scratch/receipt.json" "$receipt"
cat "$receipt"
