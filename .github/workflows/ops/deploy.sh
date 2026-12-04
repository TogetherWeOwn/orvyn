#!/usr/bin/env bash
set -euo pipefail
# Credentials are expanded below; never trace them.
{ set +x; } 2>/dev/null

: "${CLOUDFLARE_ACCOUNT_ID:?Configure the production Cloudflare account ID}"
: "${CLOUDFLARE_API_TOKEN:?Configure the production Cloudflare API token}"
: "${R2_S3_ACCESS_KEY_ID:?Configure the R2 S3 access key for composed publication}"
: "${R2_S3_SECRET_ACCESS_KEY:?Configure the R2 S3 secret key for composed publication}"
declare +x compose_s3_access_key_id="$R2_S3_ACCESS_KEY_ID" compose_s3_secret_access_key="$R2_S3_SECRET_ACCESS_KEY"
unset R2_S3_ACCESS_KEY_ID R2_S3_SECRET_ACCESS_KEY
export WRANGLER_SEND_METRICS=false
export WRANGLER_BUILD_PREBUILT=1

wrangler=(npm exec --offline --yes --package=wrangler@4.169.0 -- wrangler)
control=workers/control/wrangler.toml
configs=(workers/control/wrangler.articles.toml workers/par2-repair/wrangler.toml "$control")
run_url="$GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID"
authorization="$(dirname "$0")/production-authorization.sh"
# Composed publication's R2 S3 credentials are added to control's version as secrets.
secrets=$(umask 077 && mktemp)
trap 'rm -f -- "$secrets"' EXIT
# jq reads them from its environment, so they never appear in a process's arguments.
R2_S3_ACCESS_KEY_ID="$compose_s3_access_key_id" R2_S3_SECRET_ACCESS_KEY="$compose_s3_secret_access_key" \
  jq -n '{R2_S3_ACCOUNT_ID: env.CLOUDFLARE_ACCOUNT_ID, R2_S3_ACCESS_KEY_ID: env.R2_S3_ACCESS_KEY_ID,
  R2_S3_SECRET_ACCESS_KEY: env.R2_S3_SECRET_ACCESS_KEY}' > "$secrets"
unset compose_s3_access_key_id compose_s3_secret_access_key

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

if ! main_sha=$(gh api "repos/$GITHUB_REPOSITORY/git/ref/heads/main" --jq .object.sha) ||
   [[ $main_sha != "$GITHUB_SHA" ]]; then
  echo "::error::The approved revision is no longer main"
  exit 1
fi
bash "$authorization"
"${wrangler[@]}" d1 migrations apply DB --config "$control" --remote
printf -- '- D1 migrations applied or already current\n' >> "$GITHUB_STEP_SUMMARY"

# Update both service bindings before the public control Worker.
for config in "${configs[@]}"; do
  extra=()
  if [[ $config == "$control" ]]; then
    extra=(--secrets-file "$secrets")
  fi
  bash "$authorization"
  "${wrangler[@]}" deploy --config "$config" --keep-vars "${extra[@]}" --tag "$GITHUB_SHA" --message "$run_url"
  version=$("${wrangler[@]}" deployments status --config "$config" --json |
    jq -er '.versions[] | select(.percentage == 100) | .version_id')
  "${wrangler[@]}" versions view "$version" --config "$config" --json |
    jq -e --arg sha "$GITHUB_SHA" '.annotations["workers/tag"] == $sha' > /dev/null
  printf -- '- Deployed %s · version %s\n' "$config" "$version" >> "$GITHUB_STEP_SUMMARY"
done
