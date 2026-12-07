#!/usr/bin/env bash
# Deploys the four Workers built by build-workers.sh as one PR preview test site,
# `ts-<project>-pr<N>` on workers.dev (preview.yml). Creates the site's D1 database and R2
# buckets once, then every push redeploys over them in the order deploy-workers.sh uses. The
# fixture API_KEY and CONFIG_KEY are random and set only when the site is first created, so
# data sealed with CONFIG_KEY survives later pushes. preview-cleanup.yml deletes the site.
#
# Usage: deploy-preview.sh <pr-number> <sha of the PR head, used as the version tag>
# Runs from the default branch with the PR's built Worker files laid over workers/ (preview.yml).
# Env: CLOUDFLARE_ACCOUNT_ID, CLOUDFLARE_API_TOKEN, WORKERS_DEV_SUBDOMAIN; optional
# PREVIEW_CF_ACCESS_TEAM_DOMAIN and PREVIEW_CF_ACCESS_AUD (without them control denies requests).
set -euo pipefail
{ set +x; } 2>/dev/null

pr=${1:?Expected the pull request number}
sha=${2:?Expected the commit SHA}
[[ $pr =~ ^[0-9]+$ ]] || { echo "Bad pull request number $pr" >&2; exit 2; }
: "${CLOUDFLARE_ACCOUNT_ID:?Configure the Cloudflare account ID}"
: "${CLOUDFLARE_API_TOKEN:?Configure the Cloudflare API token}"
: "${WORKERS_DEV_SUBDOMAIN:?Configure the account workers.dev subdomain}"
export WRANGLER_SEND_METRICS=false
export WRANGLER_BUILD_PREBUILT=1

key="pr$pr"
prefix="ts-orvyn-$key"
summary=${GITHUB_STEP_SUMMARY:-/dev/null}
wrangler=(npm exec --yes --package=wrangler@4.169.0 -- wrangler)
run_url="${GITHUB_SERVER_URL:-https://github.com}/${GITHUB_REPOSITORY:-}/actions/runs/${GITHUB_RUN_ID:-local}"

# One D1 database and two R2 buckets per site, created once.
db_id=$("${wrangler[@]}" d1 list --json | jq -r --arg n "$prefix-db" '.[] | select(.name == $n) | .uuid')
if [[ -z $db_id ]]; then
  "${wrangler[@]}" d1 create "$prefix-db" --location weur
  db_id=$("${wrangler[@]}" d1 list --json | jq -er --arg n "$prefix-db" '.[] | select(.name == $n) | .uuid')
fi
for bucket in "$prefix-input" "$prefix-output"; do
  "${wrangler[@]}" r2 bucket info "$bucket" > /dev/null 2>&1 || "${wrangler[@]}" r2 bucket create "$bucket" --location weur
done

extra_vars=()
if [[ -n ${PREVIEW_CF_ACCESS_TEAM_DOMAIN:-} && -n ${PREVIEW_CF_ACCESS_AUD:-} ]]; then
  extra_vars=(--var "CF_ACCESS_TEAM_DOMAIN=$PREVIEW_CF_ACCESS_TEAM_DOMAIN" --var "CF_ACCESS_AUD=$PREVIEW_CF_ACCESS_AUD")
fi
python3 .github/scripts/preview_config.py --key "$key" --database-id "$db_id" "${extra_vars[@]}" > /dev/null

control=workers/control/wrangler.preview.toml
articles=workers/control/wrangler.preview.articles.toml
par2=workers/par2-repair/wrangler.preview.toml
egress=workers/egress/wrangler.preview.toml
env_args=(--env staging)

# A site without a control Worker is new: give control and articles one shared fixture CONFIG_KEY.
control_secrets=
articles_secrets=
trap 'rm -f -- "${control_secrets:-}" "${articles_secrets:-}"' EXIT
status_error=$(mktemp)
if "${wrangler[@]}" deployments status --config "$control" "${env_args[@]}" --json > /dev/null 2>"$status_error"; then
  new_site=false
elif [[ $(<"$status_error") == *"This Worker does not exist on your account. [code: 10007]"* ]]; then
  new_site=true
else
  cat "$status_error" >&2
  exit 1
fi
rm -f -- "$status_error"
if [[ $new_site == true ]]; then
  control_secrets=$(umask 077 && mktemp)
  articles_secrets=$(umask 077 && mktemp)
  CONFIG_KEY=$(openssl rand -base64 32) API_KEY=$(openssl rand -hex 24) \
    jq -n '{API_KEY: env.API_KEY, CONFIG_KEY: env.CONFIG_KEY}' > "$control_secrets"
  jq '{CONFIG_KEY}' "$control_secrets" > "$articles_secrets"
fi

"${wrangler[@]}" d1 migrations apply DB --config "$control" "${env_args[@]}" --remote

deploy() { # <config> [secrets file]
  local extra=()
  [[ -z ${2:-} ]] || extra=(--secrets-file "$2")
  "${wrangler[@]}" deploy --config "$1" "${env_args[@]}" --keep-vars "${extra[@]}" --tag "$sha" --message "$run_url"
}
deploy "$egress"
deploy "$articles" "$articles_secrets"
deploy "$par2"
deploy "$control" "$control_secrets"

url="https://$prefix.$WORKERS_DEV_SUBDOMAIN.workers.dev"
for _ in 1 2 3 4 5 6; do
  code=$(curl --silent --output /dev/null --write-out '%{http_code}' --max-time 20 "$url/downloads/" || true)
  [[ $code =~ ^[1-4][0-9][0-9]$ ]] && break
  sleep 10
done
[[ $code =~ ^[1-4][0-9][0-9]$ ]] || { echo "::error::$url answered $code"; exit 1; }

printf '## Preview %s\n\n%s (HTTP %s) at revision %s\n' "$prefix" "$url" "$code" "$sha" >> "$summary"
echo "url=$url" >> "${GITHUB_OUTPUT:-/dev/null}"
