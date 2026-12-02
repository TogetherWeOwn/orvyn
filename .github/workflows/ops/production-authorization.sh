#!/usr/bin/env bash
# The variables identify the approved bundle. The live tag can revoke that
# approval after a job has already received its variables.
set -euo pipefail

sha=${GITHUB_SHA:?}
digest=${ARTIFACT_DIGEST#sha256:}
if [[ ! $sha =~ ^[0-9a-f]{40}$ || $RELEASE_SHA != "$sha" ||
      ! $digest =~ ^[0-9a-f]{64}$ || ${RELEASE_DIGEST#sha256:} != "$digest" ]]; then
  echo '::error::The revision and bundle do not match the production release variables' >&2
  exit 1
fi

# The repository's tag ruleset reserves changes to this ref for org admins.
ref=refs/tags/production-authorized
repo="repos/$GITHUB_REPOSITORY/git"
read_tag_ref() {
  gh api -H 'Cache-Control: no-cache' "$repo/ref/${ref#refs/}" |
    jq -er --arg ref "$ref" '
      select(.ref == $ref and .object.type == "tag")
      | .object.sha | select(type == "string" and test("^[0-9a-f]{40}$"))'
}

if ! tag=$(read_tag_ref) ||
   ! gh api "$repo/tags/$tag" | jq -e --arg tag "$tag" --arg name "${ref#refs/tags/}" \
      --arg sha "$sha" --arg message "sha256:$digest" '
      .sha == $tag and .tag == $name and .object.type == "commit" and .object.sha == $sha
      and (.message == $message or .message == ($message + "\n"))' > /dev/null ||
   ! current_tag=$(read_tag_ref) || [[ $current_tag != "$tag" ]]; then
  echo '::error::The live production-authorized tag is missing, unreadable, or mismatched' >&2
  exit 1
fi
