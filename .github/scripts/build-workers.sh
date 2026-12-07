#!/usr/bin/env bash
# Builds the four Worker bundles (control, archive, articles, par2, egress) for wasm32 with
# worker-build 0.9.0 and enforces the raw Wasm size budgets. CI's Build job and both deploy
# jobs run this, so what ships is what CI measured. Moved from the pre-blueprint
# .github/workflows/worker-build.yml; the budgets are unchanged.
set -euo pipefail

cd "$(dirname "$0")/../../workers"
if [[ "$(worker-build --version)" != "0.9.0" ]]; then
  echo "Install worker-build 0.9.0: cargo install --locked worker-build --version 0.9.0" >&2
  exit 1
fi
# simd128 plus the CARGO_HOME remap (see wasm-rustflags.sh), so the sizes below match
# on every machine.
RUSTFLAGS=$(bash ./wasm-rustflags.sh)
export RUSTFLAGS

# budget <wasm> <max bytes>
budget() {
  local size
  size=$(wc -c < "$1")
  echo "$1: $size bytes (limit $2)"
  if (( size > $2 )); then
    echo "::error::$1 is $size bytes, over its $2 byte budget" >&2
    exit 1
  fi
}

bash control/build-control.sh control
budget control/build/index_bg.wasm 5000000
bash control/build-control.sh archive
budget control/archive-build/index_bg.wasm 5850000
worker-build control --profile articles --out-dir articles-build --features articles-worker
budget control/articles-build/index_bg.wasm 1048576
worker-build par2-repair --release --no-opt
worker-build egress --release --no-opt
