#!/usr/bin/env bash
# Deploys the four Workers built by build-workers.sh to staging (a nightly) or production
# (a stable release). Adapted from the pre-blueprint .github/workflows/ops/deploy.sh: same
# Wrangler, same order (D1 migrations, then the service-only Workers, then the public control
# Worker), same version tag check. The production-authorized tag and the
# PRODUCTION_RELEASE_SHA/DIGEST variables are gone: the release train only promotes the commit
# the latest nightly already ran on staging, and the `production` environment gates the job.
#
# Usage: deploy-workers.sh staging|production <sha>
set -euo pipefail
# Credentials are expanded below; never trace them.
{ set +x; } 2>/dev/null

target=${1:?Expected staging or production}
sha=${2:?Expected the release commit SHA}
case "$target" in
  staging) env_args=(--env staging) ;;
  production) env_args=() ;;
  *) echo "Unknown target $target" >&2; exit 2 ;;
esac

: "${CLOUDFLARE_ACCOUNT_ID:?Configure the Cloudflare account ID}"
: "${CLOUDFLARE_API_TOKEN:?Configure the Cloudflare API token}"
: "${R2_S3_ACCESS_KEY_ID:?Configure the R2 S3 access key for composed publication}"
: "${R2_S3_SECRET_ACCESS_KEY:?Configure the R2 S3 secret key for composed publication}"
if [[ "$target" == production && ! ${WEB_ANALYTICS_SITE_TOKEN:-} =~ ^[[:xdigit:]]{32}$ ]]; then
  echo "::error::Configure the production Web Analytics site token"
  exit 1
fi
declare +x compose_s3_access_key_id="$R2_S3_ACCESS_KEY_ID" compose_s3_secret_access_key="$R2_S3_SECRET_ACCESS_KEY"
declare +x rum_site_token="${WEB_ANALYTICS_SITE_TOKEN:-}"
unset R2_S3_ACCESS_KEY_ID R2_S3_SECRET_ACCESS_KEY WEB_ANALYTICS_SITE_TOKEN
export WRANGLER_SEND_METRICS=false
# build-workers.sh already built every bundle; the wrangler [build] commands skip on this.
export WRANGLER_BUILD_PREBUILT=1

summary=${GITHUB_STEP_SUMMARY:-/dev/null}
wrangler=(npm exec --yes --package=wrangler@4.169.0 -- wrangler)
control=workers/control/wrangler.toml
egress=workers/egress/wrangler.toml
configs=("$egress" workers/control/wrangler.articles.toml workers/par2-repair/wrangler.toml "$control")
run_url="${GITHUB_SERVER_URL:-https://github.com}/${GITHUB_REPOSITORY:-}/actions/runs/${GITHUB_RUN_ID:-local}"
# Add control-only bindings to the exact version being deployed.
secrets=$(umask 077 && mktemp)
status_error=
trap 'rm -f -- "$secrets" "${status_error:-}"' EXIT
status_error=$(mktemp)
# jq reads them from its environment, so they never appear in a process's arguments.
R2_S3_ACCESS_KEY_ID="$compose_s3_access_key_id" R2_S3_SECRET_ACCESS_KEY="$compose_s3_secret_access_key" \
  WEB_ANALYTICS_SITE_TOKEN="$rum_site_token" \
  jq -n '{R2_S3_ACCOUNT_ID: env.CLOUDFLARE_ACCOUNT_ID, R2_S3_ACCESS_KEY_ID: env.R2_S3_ACCESS_KEY_ID,
  R2_S3_SECRET_ACCESS_KEY: env.R2_S3_SECRET_ACCESS_KEY}
  + (if env.WEB_ANALYTICS_SITE_TOKEN != "" then {WEB_ANALYTICS_SITE_TOKEN: env.WEB_ANALYTICS_SITE_TOKEN} else {} end)' > "$secrets"
unset compose_s3_access_key_id compose_s3_secret_access_key rum_site_token

printf '## %s deployment\n\nRevision %s\n\n' "$target" "$sha" >> "$summary"
test "$(git rev-parse HEAD)" = "$sha"

# Validate all bundles and collect rollback versions before touching D1.
for config in "${configs[@]}"; do
  "${wrangler[@]}" deploy --config "$config" "${env_args[@]}" --dry-run
  if status=$("${wrangler[@]}" deployments status --config "$config" "${env_args[@]}" --json 2>"$status_error"); then
    previous=$(jq -er '.versions | map("\(.version_id) (\(.percentage)%)") | select(length > 0) | join(", ")' <<< "$status")
  elif [[ $(<"$status_error") == *"This Worker does not exist on your account. [code: 10007]"* ]]; then
    previous="none (first deploy)"
  else
    cat "$status_error" >&2
    exit 1
  fi
  printf -- '- Previous versions for %s · %s\n' "$config" "$previous" >> "$summary"
done
bookmark=$("${wrangler[@]}" d1 time-travel info DB --config "$control" "${env_args[@]}" --json | jq -er '.bookmark')
printf -- '- D1 bookmark before migrations · %s\n' "$bookmark" >> "$summary"

"${wrangler[@]}" d1 migrations apply DB --config "$control" "${env_args[@]}" --remote
printf -- '- D1 migrations applied or already current\n' >> "$summary"

# Update the service-only Workers before the public control Worker.
for config in "${configs[@]}"; do
  extra=()
  if [[ $config == "$control" ]]; then
    extra=(--secrets-file "$secrets")
    if [[ "$target" == staging && -n "${STAGING_HOST:-}" ]]; then
      extra+=(--domains "$STAGING_HOST")
    fi
  fi
  "${wrangler[@]}" deploy --config "$config" "${env_args[@]}" --keep-vars "${extra[@]}" --tag "$sha" --message "$run_url"
  version=$("${wrangler[@]}" deployments status --config "$config" "${env_args[@]}" --json |
    jq -er '.versions[] | select(.percentage == 100) | .version_id')
  "${wrangler[@]}" versions view "$version" --config "$config" "${env_args[@]}" --json |
    jq -e --arg sha "$sha" '.annotations["workers/tag"] == $sha' > /dev/null
  printf -- '- Deployed %s · version %s\n' "$config" "$version" >> "$summary"
done
