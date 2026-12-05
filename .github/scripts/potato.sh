#!/usr/bin/env bash
# Fast deterministic checks that t3-prereview-check runs before review.
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo fmt --all --check
python3 ops/ci_config_check.py
python3 ops/test_ci_config_check.py
