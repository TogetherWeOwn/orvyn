#!/usr/bin/env bash
# usage: build.sh <output folder>   Builds the fuzz driver against this checkout's crates.
set -euo pipefail
out=$(realpath -m "$1")
cd "$(dirname "$0")/decoder"
cp ../../../../../Cargo.lock Cargo.lock
trap "rm -f Cargo.lock" EXIT
features=()
if grep -q ArchiveHeap ../../../../../crates/unpack/src/lib.rs; then features=(--features archive-heap); fi
RUSTFLAGS='-C target-feature=+simd128' CARGO_TARGET_DIR="$out/target" cargo build --release --target wasm32-unknown-unknown "${features[@]}"
"${WASM_BINDGEN:-$HOME/.cache/worker-build/wasm-bindgen-x86_64-unknown-linux-musl-0.2.130/wasm-bindgen}" \
  --target web --out-dir "$out/driver" "$out/target/wasm32-unknown-unknown/release/worker_memory_decoder.wasm"
mv "$out/driver/worker_memory_decoder.js" "$out/driver/driver.mjs"
