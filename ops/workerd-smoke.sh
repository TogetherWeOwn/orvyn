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
  # Each group runs in a process of its own. xargs runs all of them, also after a failure, and then fails.
  # Each one writes down which tests it called. ran.mjs then fails if a test or a group is missing there.
  export SMOKE_RAN=$(mktemp -d)
  trap "rm -rf \"$SMOKE_RAN\"" EXIT
  groups=$(node -e "import(\"./workers/control/tests/groups.mjs\").then(({ groups }) => console.log(groups.join(\"\\n\")))")
  xargs -P "${SMOKE_PROCESSES:-6}" -I GROUP bash -c "
    SECONDS=0
    if node $test \"$wrangler\" GROUP; then
      echo \"workerd smoke: GROUP took \$SECONDS seconds\"
    else
      echo \"workerd smoke failed (GROUP)\" >&2
      exit 1
    fi" <<< "$groups"
  node workers/control/tests/ran.mjs
' workerd-smoke "$mode"
