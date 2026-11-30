#!/usr/bin/env bash
set -euo pipefail

: "${D1_BACKUP_BUCKET:?Configure the private D1 backup bucket}"
mode=${1:?Expected --remote or --local}
case "$mode" in
  --remote)
    : "${CLOUDFLARE_ACCOUNT_ID:?Configure the production backup Cloudflare account ID}"
    : "${CLOUDFLARE_API_TOKEN:?Configure the production backup Cloudflare API token}"
    ;;
  --local) ;;
  *) exit 2 ;;
esac

export WRANGLER_SEND_METRICS=false
wrangler=(npm exec --offline --yes --package=wrangler@4.169.0 -- wrangler)
config=workers/control/wrangler.toml
umask 077
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

run_private() {
  local operation=$1
  shift
  if ! "${wrangler[@]}" "$@" > "$scratch/wrangler.log" 2>&1; then
    printf '::error::D1 backup %s failed\n' "$operation" >&2
    exit 1
  fi
}

run_private export d1 export DB --config "$config" "$mode" --skip-confirmation --output "$scratch/database.sql"
test -s "$scratch/database.sql"
gzip -n -c "$scratch/database.sql" > "$scratch/database.sql.gz"
digest=$(sha256sum "$scratch/database.sql.gz" | cut -d ' ' -f1)
date_path=$(date -u +%Y/%m/%d)
key="d1/$date_path/$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT-$digest.sql.gz"
run_private upload r2 object put "$D1_BACKUP_BUCKET/$key" --config "$config" "$mode" \
  --file "$scratch/database.sql.gz" --content-type application/gzip
run_private readback r2 object get "$D1_BACKUP_BUCKET/$key" --config "$config" "$mode" \
  --file "$scratch/readback.sql.gz"
cmp --silent "$scratch/database.sql.gz" "$scratch/readback.sql.gz"
printf '## Verified D1 backup\n\n- Object %s/%s\n- Workflow SHA %s\n' \
  "$D1_BACKUP_BUCKET" "$key" "$GITHUB_SHA" >> "$GITHUB_STEP_SUMMARY"
