#!/usr/bin/env bash
set -euo pipefail

: "${CLOUDFLARE_ACCOUNT_ID:?Configure the production Cloudflare account ID}"
: "${CLOUDFLARE_API_TOKEN:?Configure the production Cloudflare API token}"
export WRANGLER_SEND_METRICS=false
export WRANGLER_BUILD_PREBUILT=1

wrangler=(npm exec --offline --yes --package=wrangler@4.169.0 -- wrangler)
control=workers/control/wrangler.toml
configs=(workers/control/wrangler.articles.toml workers/par2-repair/wrangler.toml "$control")
run_url="$GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID"

printf '## Production deployment\n\nRevision %s · attempt %s\n\n' \
  "$GITHUB_SHA" "$GITHUB_RUN_ATTEMPT" >> "$GITHUB_STEP_SUMMARY"
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"

# Validate all bundles and collect rollback versions before touching D1.
for config in "${configs[@]}"; do
  "${wrangler[@]}" deploy --config "$config" --dry-run
  previous=$("${wrangler[@]}" deployments status --config "$config" --json |
    jq -er '.versions | map("\(.version_id) (\(.percentage)%)") | select(length > 0) | join(", ")')
  printf -- '- Previous versions for %s · %s\n' "$config" "$previous" >> "$GITHUB_STEP_SUMMARY"
done
bookmark=$("${wrangler[@]}" d1 time-travel info DB --config "$control" --json | jq -er '.bookmark')
printf -- '- D1 bookmark before migrations · %s\n' "$bookmark" >> "$GITHUB_STEP_SUMMARY"

# A job rerun can reuse the release job's output after authorization was cleared.
# RELEASE_SHA is the value when this job started; the workflow token cannot read
# repository variables, so revoking a running deploy means cancelling the run.
if [[ ${RELEASE_SHA:-} != "$GITHUB_SHA" ]]; then
  echo "::error::The revision is no longer authorized for production"
  exit 1
fi
if [[ $(gh api "repos/$GITHUB_REPOSITORY/git/ref/heads/main" --jq .object.sha) != "$GITHUB_SHA" ]]; then
  echo "::error::The approved revision is no longer main"
  exit 1
fi
"${wrangler[@]}" d1 migrations apply DB --config "$control" --remote
printf -- '- D1 migrations applied or already current\n' >> "$GITHUB_STEP_SUMMARY"

# Update both service bindings before the public control Worker.
for config in "${configs[@]}"; do
  "${wrangler[@]}" deploy --config "$config" --keep-vars --tag "$GITHUB_SHA" --message "$run_url"
  version=$("${wrangler[@]}" deployments status --config "$config" --json |
    jq -er '.versions[] | select(.percentage == 100) | .version_id')
  "${wrangler[@]}" versions view "$version" --config "$config" --json |
    jq -e --arg sha "$GITHUB_SHA" '.annotations["workers/tag"] == $sha' > /dev/null
  printf -- '- Deployed %s · version %s\n' "$config" "$version" >> "$GITHUB_STEP_SUMMARY"
done
