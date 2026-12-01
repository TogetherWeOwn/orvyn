#!/usr/bin/env bash
# Finds Worker builds that already passed the full Rust checks for the same
# code. The key hashes every tracked path except Markdown, so a
# documentation-only change reuses one build.
#
# A build is reused only from a successful main push run of this workflow
# whose head commit has the same key, recomputed here from that commit's tree,
# and whose Rust checks job ran the tests and the workerd smoke itself. Every
# other case, including any failed lookup, runs the full checks.
set -euo pipefail

code_key() {
  grep -v '\.md$' | git hash-object --stdin
}

key=$(git ls-tree -r HEAD | code_key)
echo "key=$key" >> "$GITHUB_OUTPUT"

# A failed lookup falls back to a full run.
trap 'exit 0' ERR

# Scheduled and manual runs always rebuild so they refresh the caches.
[[ $GITHUB_EVENT_NAME == push || $GITHUB_EVENT_NAME == pull_request ]] || exit 0

runs=$(gh api "repos/$GITHUB_REPOSITORY/actions/artifacts?name=workers-tree-$key&per_page=30" \
  --jq '[.artifacts[] | select(.expired | not) | .workflow_run.id] | unique | reverse | .[]')
for run in $runs; do
  source=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run")
  jq -e '.path == ".github/workflows/ci.yml" and .conclusion == "success"
    and .event == "push" and .head_branch == "main"' <<< "$source" > /dev/null || continue
  head=$(jq -r '.head_sha' <<< "$source")
  attempt=$(jq -r '.run_attempt' <<< "$source")

  # The source commit's code must hash to this run's key.
  tree=$(gh api "repos/$GITHUB_REPOSITORY/git/commits/$head" --jq '.tree.sha')
  source_key=$(gh api "repos/$GITHUB_REPOSITORY/git/trees/$tree?recursive=1" | jq -er '
      if .truncated then error("truncated tree") else . end
      | .tree[] | select(.type != "tree")
      | "\(.mode) \(.type) \(.sha)\t\(.path)"' | code_key)
  [[ $source_key == "$key" ]] || continue

  # The source attempt must have run the full checks, not reused a result.
  gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run/attempts/$attempt/jobs" | jq -e '
      [.jobs[] | select(.name == "Rust checks" and .conclusion == "success") | .steps[]
        | select(.conclusion == "success") | .name] as $passed
      | ["Test", "Build and lint Workers", "Run WebAssembly tests",
         "Run queue, archive, and integration smoke tests"]
      | all(. as $step | $passed | index($step))' > /dev/null || continue

  echo "run=$run" >> "$GITHUB_OUTPUT"
  printf 'Reused Worker builds from main run %s attempt %s (commit %s, code %s); that attempt passed Test, Build and lint Workers, WebAssembly tests and the workerd smoke\n' \
    "$run" "$attempt" "$head" "$key" >> "$GITHUB_STEP_SUMMARY"
  exit 0
done
