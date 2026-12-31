#!/usr/bin/env bash
set -euo pipefail
{ set +x; } 2>/dev/null

target=${1:?Expected production}
sha=${2:?Expected the release commit SHA}
case "$target" in
  production) env_args=() ;;
  *) echo "Unknown target $target" >&2; exit 2 ;;
esac

: "${CLOUDFLARE_ACCOUNT_ID:?Configure the Cloudflare account ID}"
: "${CLOUDFLARE_API_TOKEN:?Configure the Cloudflare API token}"
: "${R2_S3_ACCESS_KEY_ID:?Configure the R2 S3 access key for composed publication}"
: "${R2_S3_SECRET_ACCESS_KEY:?Configure the R2 S3 secret key for composed publication}"
if [[ ! ${WEB_ANALYTICS_SITE_TOKEN:-} =~ ^[[:xdigit:]]{32}$ ]]; then
  echo "::error::Configure the production Web Analytics site token"
  exit 1
fi
declare +x compose_s3_access_key_id="$R2_S3_ACCESS_KEY_ID" compose_s3_secret_access_key="$R2_S3_SECRET_ACCESS_KEY"
declare +x rum_site_token="${WEB_ANALYTICS_SITE_TOKEN:-}"
unset R2_S3_ACCESS_KEY_ID R2_S3_SECRET_ACCESS_KEY WEB_ANALYTICS_SITE_TOKEN
export WRANGLER_SEND_METRICS=false
export WRANGLER_BUILD_PREBUILT=1

summary=${GITHUB_STEP_SUMMARY:-/dev/null}
wrangler=(npm exec --yes --package=wrangler@4.169.0 -- wrangler)
control=workers/control/wrangler.toml
egress=workers/egress/wrangler.toml
articles=workers/control/wrangler.articles.toml
# What this Articles build understands, recorded with its version: docs/operations/03_release.md.
lease_reports=1
configs=("$egress" "$articles" workers/par2-repair/wrangler.toml "$control")
run_url="${GITHUB_SERVER_URL:-https://github.com}/${GITHUB_REPOSITORY:-}/actions/runs/${GITHUB_RUN_ID:-local}"
secrets=$(umask 077 && mktemp)
status_error=
pending_marker=
cleanup() {
  if [[ -s $pending_marker ]]; then
    truncate -s "$(<"$pending_marker")" -- "$GITHUB_OUTPUT" ||
      echo "::error::Could not retract the deployment marker" >&2
  fi
  rm -f -- "$secrets" "$status_error" "$pending_marker"
}
trap cleanup EXIT
status_error=$(mktemp)
R2_S3_ACCESS_KEY_ID="$compose_s3_access_key_id" R2_S3_SECRET_ACCESS_KEY="$compose_s3_secret_access_key" \
  WEB_ANALYTICS_SITE_TOKEN="$rum_site_token" \
  jq -n '{R2_S3_ACCOUNT_ID: env.CLOUDFLARE_ACCOUNT_ID, R2_S3_ACCESS_KEY_ID: env.R2_S3_ACCESS_KEY_ID,
  R2_S3_SECRET_ACCESS_KEY: env.R2_S3_SECRET_ACCESS_KEY}
  + (if env.WEB_ANALYTICS_SITE_TOKEN != "" then {WEB_ANALYTICS_SITE_TOKEN: env.WEB_ANALYTICS_SITE_TOKEN} else {} end)' > "$secrets"
unset compose_s3_access_key_id compose_s3_secret_access_key rum_site_token

printf '## %s deployment\n\nRevision %s\n\n' "$target" "$sha" >> "$summary"
test "$(git rev-parse HEAD)" = "$sha"

for config in "${configs[@]}"; do
  "${wrangler[@]}" deploy --config "$config" "${env_args[@]}" --dry-run
  if status=$("${wrangler[@]}" deployments status --config "$config" "${env_args[@]}" --json 2>"$status_error"); then
    previous=$(jq -er '.versions | map("\(.version_id) (\(.percentage)%)") | select(length > 0) | join(", ")' <<< "$status")
  elif [[ $(<"$status_error") == *"This Worker does not exist on your account. [code: 10007]"* ]]; then
    previous="none (first deploy)"
    status=
  else
    cat "$status_error" >&2
    exit 1
  fi
  printf -- '- Previous versions for %s · %s\n' "$config" "$previous" >> "$summary"
  # This version's lane objects send reports that only a compatible original object records.
  if [[ $config == "$articles" && -n $status ]]; then
    live=$(jq -r '.versions | if length == 1 and .[0].percentage == 100 then .[0].version_id else empty end' <<< "$status")
    if [[ -z $live ]] || ! "${wrangler[@]}" versions view "$live" --config "$config" "${env_args[@]}" --json |
      jq -e --arg reports "lease-reports=$lease_reports" '.annotations | (.["workers/tag"] // "" | test("^[0-9a-f]{40}$"))
        and (.["workers/message"] // "" | split(" ")[0] == $reports)' > /dev/null; then
      echo "::error::Articles must run one version at 100% that takes lease reports $lease_reports. See Lease reports in docs/operations/03_release.md. Nothing was changed."
      exit 1
    fi
  fi
done
bookmark=$("${wrangler[@]}" d1 time-travel info DB --config "$control" "${env_args[@]}" --json | jq -er '.bookmark')
printf -- '- D1 bookmark before migrations · %s\n' "$bookmark" >> "$summary"

# Save the byte count before adding either the separator or the marker.
pending_marker=$(mktemp)
if [[ -n ${GITHUB_OUTPUT:-} ]]; then
  : >> "$GITHUB_OUTPUT"
  wc -c < "$GITHUB_OUTPUT" > "$pending_marker"
  if [[ -s $GITHUB_OUTPUT ]]; then
    newlines=$(tail -c 1 -- "$GITHUB_OUTPUT" | wc -l)
    if (( newlines == 0 )); then
      printf '\n' >> "$GITHUB_OUTPUT"
    fi
  fi
  printf 'started=true\n' >> "$GITHUB_OUTPUT"
fi
# Bash clears the saved length at launch, then closes fd 3 before exec. A failure
# or signal from here on counts as an attempt, even in the gap before exec.
"${wrangler[@]}" d1 migrations apply DB --config "$control" "${env_args[@]}" --remote 3>"$pending_marker" 3>&-
printf -- '- D1 migrations applied or already current\n' >> "$summary"

for config in "${configs[@]}"; do
  extra=()
  message=$run_url
  if [[ $config == "$articles" ]]; then
    message="lease-reports=$lease_reports $run_url"
  fi
  if [[ $config == "$control" ]]; then
    extra=(--secrets-file "$secrets")
  fi
  # The next deploy asks Cloudflare for both marks (scripts/shared-check live-base). A changed secret keeps only the variable.
  "${wrangler[@]}" deploy --config "$config" "${env_args[@]}" --keep-vars "${extra[@]}" \
    --var "RELEASE_SHA:$sha" --tag "$sha" --message "$message"
  version=$("${wrangler[@]}" deployments status --config "$config" "${env_args[@]}" --json |
    jq -er '.versions[] | select(.percentage == 100) | .version_id')
  "${wrangler[@]}" versions view "$version" --config "$config" "${env_args[@]}" --json |
    jq -e --arg sha "$sha" '.annotations["workers/tag"] == $sha' > /dev/null
  printf -- '- Deployed %s · version %s\n' "$config" "$version" >> "$summary"
done
