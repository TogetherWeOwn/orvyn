#!/usr/bin/env bash
# Confirms that the Worker bundle about to be deployed is the exact upload made
# by this run's Rust checks job after the full checks passed, and that its
# digest is the one authorized for production (the bundle that was staged).
# The download step then fetches it by this immutable ID and fails on any
# digest mismatch.
set -euo pipefail

[[ $ARTIFACT_ID =~ ^[0-9]+$ ]] || { echo '::error::Missing tested Worker bundle ID' >&2; exit 1; }
digest=${ARTIFACT_DIGEST#sha256:}
[[ $digest =~ ^[0-9a-f]{64}$ ]] || { echo '::error::Missing tested Worker bundle digest' >&2; exit 1; }
# Rechecked here, before migrations, against the authorization as it stands now.
[[ ${RELEASE_DIGEST#sha256:} == "$digest" ]] ||
  { echo '::error::The Worker bundle is not the one authorized for production' >&2; exit 1; }
gh api "repos/$GITHUB_REPOSITORY/actions/artifacts/$ARTIFACT_ID" | jq -e \
    --arg name "workers-$GITHUB_SHA" --arg digest "sha256:$digest" --argjson run "$GITHUB_RUN_ID" '
    .name == $name and .digest == $digest and (.expired | not) and .workflow_run.id == $run
    and .workflow_run.head_sha == env.GITHUB_SHA' > /dev/null ||
  { echo '::error::The Worker bundle is not the one this run tested' >&2; exit 1; }
printf 'Deploying Worker bundle %s (%s) uploaded by this run after the full checks\n' \
  "$ARTIFACT_ID" "sha256:$digest" >> "$GITHUB_STEP_SUMMARY"
