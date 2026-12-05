#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
export RUSTFLAGS='-C target-feature=+simd128'
component=${1:-all}
case "$component" in
  all|control|archive) ;;
  *) echo "Unknown Control component: $component" >&2; exit 1 ;;
esac
if [[ "$component" != archive ]]; then
  worker-build --profile control
fi
if [[ "$component" != control ]]; then
  worker-build --profile control --out-dir archive-build --features archive-worker
fi
