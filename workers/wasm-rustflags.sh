#!/usr/bin/env bash
# Prints the RUSTFLAGS for the release Worker builds (build-workers.sh, build-control.sh).
#
# Panic locations embed each dependency's absolute source path, and those paths start
# with CARGO_HOME: /home/runner/.cargo on GitHub, something else on every other machine.
# About 290 such strings sit in the archive module, so its size moved with the machine
# (CI built 2.9 KB more than a local build) and every byte of the prefix shipped in all
# four Workers. Remapping the registry prefix to `registry` makes the bundles the same
# size everywhere and drops the dead prefix bytes. The crate name, version and file stay
# in every panic location.
set -euo pipefail
shopt -s inherit_errexit

cd "$(dirname "$0")/.."
# Ask cargo where the sources live rather than guessing CARGO_HOME: a rustup or
# container setup can point it somewhere other than the environment says. Reading the
# metadata also fetches every crate, so the folders exist before the build.
mapfile -t sources < <(
  cargo metadata --locked --quiet --format-version 1 |
    grep -oE '"manifest_path":"[^"]*/registry/src/[^/"]+/' |
    sed -e 's/^"manifest_path":"//' -e 's#/$##' | sort -u
)
if (( ${#sources[@]} == 0 )); then
  echo "cargo metadata listed no registry sources; cannot remap them." >&2
  exit 1
fi
flags=(-C target-feature=+simd128)
for src in "${sources[@]}"; do
  flags+=("--remap-path-prefix=$src=registry")
done
echo "${flags[*]}"
