#!/usr/bin/env bash
# Builds two copies of a revision into one CARGO_TARGET_DIR. The second copy does not compile, but
# its files are older than the first copy's build, so Cargo sees the break only if the copies keep
# separate build directories (.cargo/config.toml).
# Usage: scripts/replay-shared-target.sh [revision]
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

rev=$(git rev-parse --verify "${1:-HEAD}^{commit}")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
unset CARGO_BUILD_BUILD_DIR
export CARGO_TARGET_DIR="$work/shared-target"

for tree in first second; do
  mkdir "$work/$tree"
  git archive "$rev" | tar -x -C "$work/$tree"
done
source_file=crates/core/src/lib.rs
echo 'compile_error!("second tree was compiled");' >>"$work/second/$source_file"
touch -r "$work/first/$source_file" "$work/second/$source_file"

run() {
  (cd "$work/$1" && cargo test -p nzb-core --lib --locked) >"$work/$1.log" 2>&1
}
fail() {
  cat "$work/$2.log" >&2
  echo "FAIL $rev: $1" >&2
  exit 1
}

run first || fail "the first tree does not pass" first
if run second; then
  fail "the broken second tree passed on the first tree's build" second
fi
grep -q 'second tree was compiled' "$work/second.log" || fail "the second tree failed for another reason" second
run first || fail "the first tree does not pass after the second" first
# A build-dir in the user's own Cargo config also separates the trees and would hide a missing fix.
[[ -d "$work/first/target/cache" && -d "$work/second/target/cache" ]] ||
  fail "this machine's Cargo config kept the trees apart, not .cargo/config.toml" second
echo "PASS $rev: the first tree passes and the broken second tree fails"
