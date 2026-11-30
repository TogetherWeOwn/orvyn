#!/usr/bin/env bash
set -euo pipefail

: "${OPS_ALERT_WEBHOOK:?Configure the operations alert webhook}"
run_url="$GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID"
jq -n --arg text "$1 ($GITHUB_SHA, attempt $GITHUB_RUN_ATTEMPT): $run_url" '{text: $text}' |
  curl --silent --fail --output /dev/null --proto '=https' --max-time 15 \
    --retry 2 --retry-max-time 30 --header 'Content-Type: application/json' \
    --data-binary @- -- "$OPS_ALERT_WEBHOOK" ||
  { echo "::error::Delivery to the operations alert webhook failed"; exit 1; }
