#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
export RUSTFLAGS='-C target-feature=+simd128'
worker-build --profile control
worker-build --profile control --out-dir archive-build --features archive-worker
