#!/usr/bin/env bash
# Verify provenance and release authorization before downloading by immutable ID.
set -euo pipefail

[[ $ARTIFACT_ID =~ ^[0-9]+$ ]] || { echo '::error::Missing tested Worker bundle ID' >&2; exit 1; }
[[ $ARTIFACT_RUN_ID =~ ^[0-9]+$ ]] || { echo '::error::Missing tested Worker bundle run' >&2; exit 1; }
digest=${ARTIFACT_DIGEST#sha256:}
[[ $digest =~ ^[0-9a-f]{64}$ ]] || { echo '::error::Missing tested Worker bundle digest' >&2; exit 1; }
ops=$(dirname "$0")
bash "$ops/production-authorization.sh"

if [[ $ARTIFACT_RUN_ID == "$GITHUB_RUN_ID" ]]; then
  gh api "repos/$GITHUB_REPOSITORY/actions/artifacts/$ARTIFACT_ID" | jq -e \
    --arg name "^workers-$GITHUB_SHA-[1-9][0-9]*$" --arg digest "sha256:$digest" --argjson run "$GITHUB_RUN_ID" '
    (.name | test($name)) and .digest == $digest and (.expired | not) and .workflow_run.id == $run
    and .workflow_run.head_sha == env.GITHUB_SHA' > /dev/null ||
    { echo '::error::The Worker bundle is not the one this run tested' >&2; exit 1; }
else
  python3 "$ops/pr-bundle.py" "$ARTIFACT_ID" >> "$GITHUB_STEP_SUMMARY"
fi
printf 'Deploying tested Worker bundle %s (%s) from run %s\n' \
  "$ARTIFACT_ID" "sha256:$digest" "$ARTIFACT_RUN_ID" >> "$GITHUB_STEP_SUMMARY"
