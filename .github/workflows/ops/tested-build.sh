#!/usr/bin/env bash
# Finds Worker builds that already passed Rust checks for the same code. The
# key hashes every tracked path except Markdown, so documentation-only changes
# and a push whose tree equals its pull request's tested merge reuse one build.
set -euo pipefail

key=$(git ls-tree -r HEAD | grep -v '\.md$' | git hash-object --stdin)
echo "key=$key" >> "$GITHUB_OUTPUT"

# A failed lookup falls back to a full run.
trap 'exit 0' ERR

# Scheduled and manual runs always rebuild so they refresh the caches.
[[ $GITHUB_EVENT_NAME == push || $GITHUB_EVENT_NAME == pull_request ]] || exit 0

# Worker bytes are reused only from main push runs of this workflow, which
# ran reviewed code. On a main push, a passing run for the final head of the
# pull request that produced this commit also proves the checks passed, but
# the push still builds its own Worker bytes.
prs='[]'
if [[ $GITHUB_EVENT_NAME == push ]]; then
  prs=$(gh api "repos/$GITHUB_REPOSITORY/commits/$GITHUB_SHA/pulls" \
    --jq '[.[] | select(.base.ref == "main") | .head.sha]')
fi
runs=$(gh api "repos/$GITHUB_REPOSITORY/actions/artifacts?name=workers-tree-$key&per_page=30" \
  --jq '[.artifacts[] | select(.expired | not) | .workflow_run.id] | unique | reverse | .[]')
tested=
for run in $runs; do
  source=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run" | jq -r --argjson prs "$prs" '
    select(.path == ".github/workflows/ci.yml" and .conclusion == "success")
    | if .event == "push" and .head_branch == "main" then "main"
      elif .event == "pull_request" and (.head_sha as $sha | $prs | index($sha)) then "pull_request"
      else empty end')
  if [[ $source == main ]]; then
    echo "run=$run" >> "$GITHUB_OUTPUT"
    printf 'Reused Worker builds from main run %s for code %s\n' "$run" "$key" >> "$GITHUB_STEP_SUMMARY"
    exit 0
  fi
  if [[ $source == pull_request && -z $tested ]]; then
    tested=$run
  fi
done
if [[ -n $tested ]]; then
  echo "tested=$tested" >> "$GITHUB_OUTPUT"
  printf 'Checks passed in pull request run %s for code %s; building Workers only\n' "$tested" "$key" >> "$GITHUB_STEP_SUMMARY"
fi
