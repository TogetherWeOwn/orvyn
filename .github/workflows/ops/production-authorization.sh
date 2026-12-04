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
# Read the live ref and its annotated target together before each write.
ref=refs/tags/production-authorized
check_main=${CHECK_MAIN:-false}
# shellcheck disable=SC2016
query='query($owner: String!, $repo: String!, $ref: String!, $checkMain: Boolean!) {
  repository(owner: $owner, name: $repo) {
    authorization: ref(qualifiedName: $ref) {
      name
      target {
        __typename
        ... on Tag { name message target { __typename oid } }
      }
    }
    main: ref(qualifiedName: "refs/heads/main") @include(if: $checkMain) {
      target { __typename oid }
    }
  }
}'
if ! result=$(gh api graphql -H 'Cache-Control: no-cache' -f query="$query" \
      -f owner="${GITHUB_REPOSITORY%/*}" -f repo="${GITHUB_REPOSITORY#*/}" \
      -f ref="$ref" -F checkMain="$check_main") ||
   ! jq -e --arg name "${ref#refs/tags/}" --arg sha "$sha" --arg message "sha256:$digest" '
      ((.errors // []) | length == 0) and
      (.data.repository.authorization |
       .name == $name and
       (.target | .__typename == "Tag" and .name == $name and
        (.target | .__typename == "Commit" and .oid == $sha) and
        (.message == $message or .message == ($message + "\n"))))' <<< "$result" > /dev/null; then
  echo '::error::The live production-authorized tag is missing, unreadable, or mismatched' >&2
  exit 1
fi
if [[ $check_main == true ]] &&
   ! jq -e --arg sha "$sha" '.data.repository.main.target | .__typename == "Commit" and .oid == $sha' \
      <<< "$result" > /dev/null; then
  echo '::error::The approved revision is no longer main' >&2
  exit 1
fi
