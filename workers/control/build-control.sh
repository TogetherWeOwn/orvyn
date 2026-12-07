#!/usr/bin/env bash
set -euo pipefail
# Keep `set -e` active inside `$(...)`, so a failed download or checksum stops the build.
shopt -s inherit_errexit

cd "$(dirname "$0")"
# simd128 plus the CARGO_HOME remap that keeps bundle sizes machine-independent.
RUSTFLAGS=$(bash ../wasm-rustflags.sh)
export RUSTFLAGS
component=${1:-all}
case "$component" in
  all|control|archive) ;;
  *) echo "Unknown Control component: $component" >&2; exit 1 ;;
esac

# worker-build 0.9.0 reads one wasm-opt list for every `--profile <name>` (the
# `custom` key in Cargo.toml), so the archive module cannot get its own list
# through a profile. It is built with --no-opt and optimized below instead.
# The archive module is the largest, and `-Oz --converge` took about 147 s on it
# for 0.2% less size than one `-Oz` pass.
binaryen=133
archive_wasm_opt=(-Oz --strip-debug --enable-simd)
# The features worker-build 0.9.0 appends to every wasm-opt run.
worker_build_features=(
  --enable-mutable-globals --enable-sign-ext --enable-nontrapping-float-to-int
  --enable-bulk-memory --enable-multivalue --enable-reference-types
  --enable-exception-handling
)

# Print the path of the binaryen wasm-opt that worker-build 0.9.0 pairs with.
find_wasm_opt() {
  if [[ -n "${WASM_OPT_BIN:-}" ]] && command -v "$WASM_OPT_BIN" >/dev/null; then
    command -v "$WASM_OPT_BIN"
    return
  fi
  local target sha256
  case "$(uname -s)-$(uname -m)" in
    Linux-x86_64)
      target=x86_64-linux
      sha256=2dc9c7813f5375db93d96ead4b78222fcc3e2677bbb832297af4797782a37489 ;;
    Linux-aarch64|Linux-arm64)
      target=aarch64-linux
      sha256=89c07ea56faf38d0fbecf36ca8ec0721756716185f265b568e133d427f299bf8 ;;
    *) echo "No pinned wasm-opt for $(uname -s)-$(uname -m); set WASM_OPT_BIN." >&2; return 1 ;;
  esac
  # Same cache directory worker-build uses, so its own runs find the download.
  local root="${XDG_CACHE_HOME:-$HOME/.cache}/worker-build/wasm-opt-$target-$binaryen"
  if [[ ! -x "$root/bin/wasm-opt" ]]; then
    local tmp
    tmp=$(mktemp -d)
    # Runs in the `$(find_wasm_opt)` subshell, so this fires when the lookup ends.
    trap "rm -rf '$tmp'" EXIT
    curl --fail --silent --show-error --location --retry 5 --retry-all-errors \
      --output "$tmp/binaryen.tar.gz" \
      "https://github.com/WebAssembly/binaryen/releases/download/version_$binaryen/binaryen-version_$binaryen-$target.tar.gz" || return 1
    echo "$sha256  $tmp/binaryen.tar.gz" | sha256sum --check --status || return 1
    # Unpack outside the cache and move the finished file in, so the cache that
    # worker-build also reads never holds a partial or unchecked binary.
    tar -xzf "$tmp/binaryen.tar.gz" --strip-components=2 -C "$tmp" "binaryen-version_$binaryen/bin/wasm-opt" || return 1
    mkdir -p "$root/bin" || return 1
    mv "$tmp/wasm-opt" "$root/bin/wasm-opt" || return 1
  fi
  echo "$root/bin/wasm-opt"
}

optimize_archive() {
  if [[ "$(worker-build --version)" != "0.9.0" ]]; then
    echo "Install worker-build 0.9.0 as described in docs/operations/00_development.md." >&2
    exit 1
  fi
  local wasm_opt wasm=archive-build/index_bg.wasm
  wasm_opt=$(find_wasm_opt)
  trap "rm -f '$wasm.opt'" EXIT
  "$wasm_opt" "$wasm" -o "$wasm.opt" "${archive_wasm_opt[@]}" "${worker_build_features[@]}"
  mv "$wasm.opt" "$wasm"
}

if [[ "$component" != archive ]]; then
  worker-build --profile control
fi
if [[ "$component" != control ]]; then
  worker-build --profile control --out-dir archive-build --no-opt --features archive-worker
  optimize_archive
fi
