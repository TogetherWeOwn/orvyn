#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../../workers"
if [[ "$(worker-build --version)" != "0.9.0" ]]; then
  echo "Install worker-build 0.9.0: cargo install --locked worker-build --version 0.9.0" >&2
  exit 1
fi
RUSTFLAGS=$(bash ./wasm-rustflags.sh)
export RUSTFLAGS
GITHUB_SHA=${GITHUB_SHA:-$(git rev-parse HEAD)}
export GITHUB_SHA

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
