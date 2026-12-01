#!/usr/bin/env bash
# Finds Worker builds that already passed Rust checks for the same code. The
# key hashes every tracked path except Markdown, so documentation-only changes
# and a push whose tree equals its pull request's tested merge reuse one build.
set -euo pipefail

key=$(git ls-tree -r HEAD | grep -v '\.md$' | git hash-object --stdin)
echo "key=$key" >> "$GITHUB_OUTPUT"

# Scheduled and manual runs always rebuild so they refresh the caches.
[[ $GITHUB_EVENT_NAME == push || $GITHUB_EVENT_NAME == pull_request ]] || exit 0

# Only builds from this workflow are trusted: main pushes, or on a main push
# the run for the final head of the pull request that produced this commit.
heads='[]'
if [[ $GITHUB_EVENT_NAME == push ]]; then
  heads=$(gh api "repos/$GITHUB_REPOSITORY/commits/$GITHUB_SHA/pulls" --jq '[.[].head.sha]')
fi
runs=$(gh api "repos/$GITHUB_REPOSITORY/actions/artifacts?name=workers-tree-$key&per_page=30" \
  --jq '[.artifacts[] | select(.expired | not) | .workflow_run.id] | unique | .[]')
for run in $runs; do
  if gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run" | jq -e --argjson heads "$heads" '
      select(.path == ".github/workflows/ci.yml" and .conclusion == "success")
      | select((.event == "push" and .head_branch == "main")
          or (.event == "pull_request" and (.head_sha as $sha | $heads | index($sha))))
      | .id' > /dev/null; then
    echo "run=$run" >> "$GITHUB_OUTPUT"
    printf 'Reused Worker builds tested in run %s for code %s\n' "$run" "$key" >> "$GITHUB_STEP_SUMMARY"
    exit 0
  fi
done
