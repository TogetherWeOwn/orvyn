#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
case "${1:-}" in
  "") build=true; mode=shards; [[ $# == 0 ]] || mode=invalid ;;
  --built) build=false; mode=${2:-shards} ;;
  *) mode=invalid ;;
esac
if [[ ! "$mode" =~ ^(shards|all|doctor|client|sample-manual|sample-app|sample-resume-manual|sample-resume-app|sample-failure-manual|sample-failure-app)$ ]] || (( $# > 2 )); then
  echo "Usage: $0 [--built [shards|all|doctor|client|sample-manual|sample-app|sample-resume-manual|sample-resume-app|sample-failure-manual|sample-failure-app]]" >&2
  exit 2
fi

for fixture in workers/control/tests/*.mjs; do
  node --check "$fixture"
done

if [[ "$build" == true ]]; then
  if [[ "$(worker-build --version)" != 0.9.0 ]]; then
    echo "Install worker-build 0.9.0 as described in docs/operations/00_development.md." >&2
    exit 1
  fi
  (
    cd workers
    export RUSTFLAGS='-C target-feature=+simd128'
    worker-build control --profile control --no-opt
    worker-build control --profile control --out-dir archive-build --no-opt --features archive-worker
    worker-build control --profile articles --out-dir articles-build --no-opt --features articles-worker
    worker-build par2-repair --release --no-opt
    worker-build egress --release --no-opt
  )
fi

# shellcheck disable=SC2016
npx --yes --prefer-offline --package=wrangler@4.169.0 -- bash -c '
  set -euo pipefail
  wrangler=$(command -v wrangler)
  test=workers/control/tests/workerd.mjs
  if [[ "$1" == all ]]; then
    exec node "$test" "$wrangler"
  elif [[ "$1" != shards ]]; then
    exec node "$test" "$wrangler" "$1"
  fi
  # The all run chains queue, archives and operations in one database, where a reused article ID is refused.
  shards=(all step-stats lanes)
  pids=()
  for shard in "${shards[@]}"; do
    node "$test" "$wrangler" "$shard" &
    pids+=("$!")
  done
  status=0
  for index in "${!pids[@]}"; do
    if ! wait "${pids[index]}"; then
      echo "workerd smoke failed (${shards[index]})" >&2
      status=1
    fi
  done
  exit "$status"
' workerd-smoke "$mode"
