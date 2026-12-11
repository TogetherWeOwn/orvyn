#!/usr/bin/env bash
# Panic locations embed each dependency's absolute source path, and those paths start
# with CARGO_HOME: /home/runner/.cargo on GitHub, something else on every other machine.
# Remapping the registry prefix to `registry` makes the bundles the same size everywhere.
set -euo pipefail
shopt -s inherit_errexit

cd "$(dirname "$0")/.."
# Ask cargo where the sources live rather than guessing CARGO_HOME: a rustup or
# container setup can point it somewhere other than the environment says.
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
