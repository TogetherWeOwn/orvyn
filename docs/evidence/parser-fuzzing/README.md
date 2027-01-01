# Parser fuzzing evidence

This document records the parser fuzzing targets, invariants, execution counts, coverage plateaus, findings, and repeating commands for Orvyn.

## Targets and invariants

The standalone `fuzz/` workspace defines nine libFuzzer targets backed by `fuzz/harness` (`nzb-fuzz-harness`).

| Target | Entry points covered | Invariants checked beyond panics |
| --- | --- | --- |
| `nzb` | `NzbDocument::parse`, `NzbXmlFiles::parse`, `select`, `into_selection`, `subject_filename`, `archive_volume`, `parity_name` | Parser agreement between `NzbDocument` and `NzbXmlFiles`, monotonic segment numbering, exact byte and segment totals, selection round-trip equality, heap growth limit (`<= 32 MiB`) |
| `yenc` | `yenc::filename`, `yenc::begin`, `yenc::decode`, `yenc::decode_owned` | Slice and owned decoder equality, exact CRC-32 match, `file_crc32` absent on single-part, encode-decode round-trip equality, heap growth limit (`<= 32 MiB`) |
| `nntp` | `nntp::Client::connect`, `pipeline`, `quit`, `Credentials`, `Limits` | Dot-stuffing exactness oracle (`FZNN`), reply count and article byte cap enforcement, heap growth limit (`<= 32 MiB`) |
| `par2` | `probe_set_id`, `RecoverySet::read_index`, `RecoverySet::read`, `FileNames`, `verify`, `verify_parallel`, `repair_plan`, `stage_files`, `File::checksum`, `identify`, `VerificationJob`, `StripeJob`, `PartJob` | Local vs. parallel verification equivalence, exact ground-truth repair oracle (`FZOR`), RPC deserialization (`FZJB`), checksum-repaired mutation (`FZP2`), metered read and write budgets, heap growth limit (`<= 80 MiB`) |
| `rar` | `decode_outputs`, `verify_archive`, `opaque_rar_sets`, `large_rar5_member`, `decode_rar5_range`, `stream_rar5_catalog`, `stage_streaming_rar`, `index_bundle`, `publication_paths` | Path safety, no duplicate paths, no staging or upload leaks, RAR5 paged-window and checkpoint resume (`FZPG`, `FZMP`), streaming catalog (`FZST`), CRC-repaired mutation (`FZRR`), metered read and write budgets, heap growth limit (`<= 80 MiB`) |
| `sevenz` | `decode_outputs`, `verify_archive`, `catalog_paths`, `index_bundle`, `publication_paths` | Path safety, `decode_outputs` vs. `verify_archive` agreement, paged window (`FZPG`), CRC-repaired mutation (`FZS7`), split volumes (`FZMV`), metered budgets, heap growth limit (`<= 80 MiB`) |
| `zip` | `decode_outputs`, `verify_archive`, `catalog_paths`, `stored_zip`, `stored_member_crc`, `index_bundle`, `publication_paths` | Path safety, `stored_zip` CRC-32 exactness vs. decoded bytes, split ZIP and ZIP64 (`FZMV`), metered read and write budgets, heap growth limit (`<= 80 MiB`) |
| `tar` | `decode_outputs`, `verify_archive`, `publication_paths` | Path safety, uncompressed output never exceeds archive byte length when detected as TAR, checksum-repaired mutation (`FZTR`), metered budgets, heap growth limit (`<= 80 MiB`) |
| `pipeline` | End-to-end `NzbDocument` through `yenc`, `run_job`, `RecoverySet`, `unpack_group`, and R2 publication | Ground-truth exact-or-refused oracle (`FZEO`) across TAR, stored ZIP, and deflated ZIP under six corruption modes; refused jobs publish zero files; clean jobs publish exact ground truth; no staging leaks; heap growth limit (`<= 80 MiB`) |

All libFuzzer binaries compile with `overflow-checks = true` and a process-wide `CountingAlloc` (`GlobalAlloc`) guard. `MemoryGuard` caps per-invocation heap growth (peak live bytes above the invocation baseline, excluding memory already resident before the call) at `80 MiB` for archive, PAR2, and pipeline targets and `32 MiB` for text and wire targets, with a `256 MiB` total live-heap emergency stop.

## Execution counts and coverage plateaus

Two campaigns ran with libFuzzer (`-timeout=10`, `-rss_limit_mb=512`, `overflow-checks = true`, counted strictly from libFuzzer worker logs without `driver.log` double-counting):

1. **Campaign 1 (2026-12-24, Boat sandbox `bx_zsf83a2b`, 4 vCPU, base `e735d239` with in-progress fixes)**: Phases 1, `par2-v2`, 2, 3A, and 3B. Total: `975,255,160` executions. Discovered the PAR2 `block_size` hang (`timeout-8ab3143b...`) and the RAR5 truncated LZ block infinite loop (`timeout-19c6bcdf...`).
2. **Campaign 2 (2026-12-26, 32-core host with `nice -n 15 -jobs=8 -workers=8`, pre-split commit `3b9aad6c` on `origin/main` `827b6b40` plus extended `zip` rounds `zip_r4` and `zip_r5` on the fixed harness with identical non-test parser code)**: Full re-run from the 64 fixture seeds plus saved regressions, with Rounds 2 and 3 driving `rar`, `sevenz`, and `tar` to plateau and Rounds 4 and 5 extending `zip` alone by 30 additional minutes (8 workers). Total: `283,060,942` executions. Discovered the multi-volume ZIP EOCD backtracking R2 range-read amplification bug (`crash-b9661aa0...`) and the 39-byte RAR5 `kdf_count = 24` CPU-burn timeout (`timeout-9dbc7140...`).

| Target | Campaign 1 (`e735d239`) | Campaign 2 (`3b9aad6c` + `zip_r4..r5`) | Combined executions | Final `cov` (Campaign 2) | Final `ft` (Campaign 2) | 99% `cov` reached at (Campaign 2) | Growth in final 10% of Campaign 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `nzb` | 22,428,100 | 15,064,910 | 37,493,010 | 2,590 | 9,554 | 11,540,796 | +0.54% (2,576 to 2,590) |
| `yenc` | 868,653,797 | 168,489,244 | 1,037,143,041 | 375 | 1,217 | 20,523,571 | +0.00% (375 to 375) |
| `nntp` | 57,384,058 | 31,188,966 | 88,573,024 | 710 | 2,575 | 5,147,204 | +0.00% (710 to 710) |
| `par2` | 6,750,683 | 10,358,549 | 17,109,232 | 5,680 | 19,587 | 6,415,047 | +0.35% (5,660 to 5,680) |
| `rar` | 1,570,063 | 6,649,009 | 8,219,072 | 16,263 | 58,993 | 5,926,926 | +0.89% (16,119 to 16,263) |
| `sevenz` | 4,135,756 | 8,359,828 | 12,495,584 | 9,566 | 32,014 | 7,512,963 | +0.74% (9,496 to 9,566) |
| `zip` | 4,994,715 | 25,542,913 | 30,537,628 | 11,149 | 40,998 | 24,375,251 | +3.02% (10,822 to 11,149) |
| `tar` | 6,409,233 | 11,429,014 | 17,838,247 | 6,228 | 19,347 | 9,592,096 | +0.44% (6,201 to 6,228) |
| `pipeline` | 2,928,755 | 5,978,509 | 8,907,264 | 7,723 | 18,660 | 5,079,530 | +0.40% (7,692 to 7,723) |
| **Total** | **975,255,160** | **283,060,942** | **1,258,316,102** | | | | |

Extended `zip` round-by-round curve across Campaign 2 (all five rounds from `fuzz-*.log` worker logs):

| Round | Round executions | Cumulative executions | Max `cov` | Max `ft` |
| --- | ---: | ---: | ---: | ---: |
| `zip` (R1) | 3,898,747 | 3,898,747 | 7,382 | 22,490 |
| `zip_r2` (R2) | 3,924,549 | 7,823,296 | 8,500 | 27,431 |
| `zip_r3` (R3) | 3,089,320 | 10,912,616 | 9,124 | 30,235 |
| `zip_r4` (R4, 15 min) | 7,554,054 | 18,466,670 | 10,170 | 36,054 |
| `zip_r5` (R5, 15 min) | 7,076,243 | 25,542,913 | 11,149 | 40,998 |

Where coverage stopped growing (and where it did not):

- `yenc` and `nntp` reached flat 0.00% growth early (at 20.5M and 5.1M executions). Remaining missed lines are unreachable error arms or transport paths that require connection-drop timing.
- `nzb`, `par2`, `tar`, and `pipeline` slowed to +0.35% to +0.54% in the final 10% of Campaign 2. Remaining missed regions in `par2` are mostly `wasm32`-only Workers HTTP executors (`workers.rs` is cfg-gated) and large multi-stripe repair cases.
- `rar` and `sevenz` slowed below +0.90% across three rounds (+0.89% and +0.74% in the final 10% of Campaign 2; +0.40% and +0.24% in the final 10% of Round 3). Remaining missed regions in `unpack/src/window.rs` (`42.48%` lines) are fallback trait methods and `read_fragments` error paths.
- `zip` has **not** reached a libFuzzer edge plateau when stopped at 25,542,913 executions: it still grew +3.02% (`10,822` to `11,149`) across the final 10% of the cumulative run (+0.79%, `11,062` to `11,149`, in the final 10% of Round 5). Inspecting the `zip` corpus prefixes explains why: `fuzz_zip` calls `decode_outputs` (which dispatches by file signature) with `-dict=fuzz/dict/archive.dict` (which includes RAR5 and 7z signatures), so 25,035 of the 55,379 generated corpus files were RAR5 (`15,119` standalone, `5,232` `FZMV`) or 7z (`2,915` standalone, `1,769` `FZMV`) spillover inputs re-exploring `unrar-rs` and `sevenz-rust2` edges. Across all 14.63M executions of `zip_r4` and `zip_r5`, Orvyn's own ZIP code gained only 1 region and 1 line (`unpack/src/codecs.rs` stayed at `97.98%` lines; `unpack/src/codecs/split_zip.rs` moved from `97.39%` to `97.76%` lines).

## Coverage before and after

Measured with `llvm-cov report` on identical non-test parser code (rebased on `origin/main` `827b6b40`) across all 21 non-test source files in `crates/nzb`, `crates/par2`, `crates/unpack`, and `crates/transport/{yenc,nntp}.rs`:

- **Before (no fuzz targets)**: 0 fuzz targets, 0 saved inputs.
- **Seed baseline (64 fixture seeds)**: 77.85% regions (5,538/7,114), 85.26% functions (642/753), 82.44% lines (5,057/6,134).
- **After (7,628 PC-minimized corpus inputs in 9 bundles under `fuzz/corpus/*.zip` + 5 saved regressions, 4.07 MiB total)**: **86.35% regions (6,143/7,114)**, **89.11% functions (671/753)**, **88.83% lines (5,449/6,134)**.

| File | Before regions | After regions | Before lines | After lines | Delta lines |
| --- | ---: | ---: | ---: | ---: | ---: |
| `nzb/src/lib.rs` | 75.53% | 96.56% | 86.11% | 98.99% | +12.88 pp |
| `nzb/src/names.rs` | 85.65% | 99.55% | 91.61% | 99.35% | +7.74 pp |
| `nzb/src/postprocess.rs` | 83.33% | 84.52% | 88.75% | 88.75% | +0.00 pp |
| `par2/src/gf.rs` | 83.20% | 84.00% | 86.00% | 87.00% | +1.00 pp |
| `par2/src/identify.rs` | 92.54% | 98.51% | 95.38% | 100.00% | +4.62 pp |
| `par2/src/lib.rs` | 86.36% | 86.36% | 86.30% | 86.30% | +0.00 pp |
| `par2/src/packets.rs` | 71.62% | 78.30% | 71.91% | 77.72% | +5.81 pp |
| `par2/src/repair.rs` | 85.78% | 87.18% | 86.17% | 87.88% | +1.71 pp |
| `par2/src/verify.rs` | 89.11% | 94.06% | 90.10% | 95.05% | +4.95 pp |
| `par2/src/verify_stripes.rs` | 75.56% | 80.81% | 78.25% | 83.16% | +4.91 pp |
| `transport/src/nntp.rs` | 66.40% | 89.15% | 69.59% | 89.66% | +20.07 pp |
| `transport/src/yenc.rs` | 85.84% | 97.72% | 94.35% | 98.87% | +4.52 pp |
| `unpack/src/bridge.rs` | 95.12% | 95.12% | 97.73% | 97.73% | +0.00 pp |
| `unpack/src/codecs.rs` | 78.89% | 93.49% | 84.93% | 97.98% | +13.05 pp |
| `unpack/src/codecs/split_zip.rs` | 86.24% | 94.66% | 92.91% | 97.76% | +4.85 pp |
| `unpack/src/codecs/tar.rs` | 69.83% | 95.53% | 75.57% | 96.18% | +20.61 pp |
| `unpack/src/input.rs` | 88.81% | 89.86% | 93.22% | 93.56% | +0.34 pp |
| `unpack/src/lib.rs` | 78.30% | 81.00% | 85.31% | 87.53% | +2.22 pp |
| `unpack/src/output_paths.rs` | 89.08% | 89.08% | 90.62% | 90.62% | +0.00 pp |
| `unpack/src/rar5.rs` | 67.39% | 77.28% | 75.04% | 83.31% | +8.27 pp |
| `unpack/src/window.rs` | 36.97% | 37.82% | 41.59% | 42.48% | +0.89 pp |
| **Total** | **77.85%** | **86.35%** | **82.44%** | **88.83%** | **+6.39 pp** |

PC-only greedy set-cover minimization packed the merged libFuzzer corpus into 7,628 inputs across 9 deterministic ZIP bundles (4.07 MiB total) with zero missed regions or lines lost compared to the unminimized merges.

## Findings, tests, fixes, and issues

| # | Source | Defect | Permanent test | Resolution |
| --- | --- | --- | --- | --- |
| 1 | Fuzzer (`par2`, `timeout-8ab3143b`) | Unbounded PAR2 `block_size` (up to `u64::MAX - 3`) hangs `verify()` hashing petabytes of zero padding and overflows `identify.rs` and `repair.rs`. | `crates/par2/tests/fuzz_regressions.rs` (`verify_rejects_oversized_block_size_without_hanging`, `recovery_set_read_rejects_oversized_block_size_at_parse_boundary`, `file_checksum_does_not_overflow_or_hang_on_oversized_block_size` and `identify_does_not_wrap_block_numbers_to_32_bits`); `fuzz/regressions/par2/oversized-block-size.par2` | Fixed in `crates/par2/src/packets.rs` (`RecoverySet::read` rejects `block_size > MAX_BLOCK_BYTES`, which keeps the products in `identify.rs` and `repair.rs` within `u64`) and `identify.rs` (padding without a loop, whole block numbers). See #390. |
| 2 | Fuzzer (`rar`, `timeout-19c6bcdf`) | Truncated RAR5 LZ block causes an infinite 100% CPU loop in `vendor/unrar-rs/src/decompress/lz/mod.rs` (`decode_block` returns `Ok(())` on EOF while `block_bits_remaining > 0`). Also fixed `unpacked_size` vs. `decode_limit()` mismatch in three chunked decode loops. | `vendor/unrar-rs/src/decompress/lz/mod.rs::truncated_rar5_block_terminates_without_spinning` (native and 32-bit `wasm32-wasip1` in CI), `crates/unpack/tests/fuzz_regressions.rs::truncated_rar5_block_is_refused_without_hanging` (native and `wasm32` in CI); `fuzz/regressions/rar/truncated-rar5-block.fzpg` | Fixed across all six decode loops in `vendor/unrar-rs/src/decompress/lz/mod.rs`. Reproducer drops from infinite hang to 1 to 2 ms. |
| 3 | Fuzzer (`zip`, `crash-b9661aa0`) | Multi-volume ZIP with repeated `PK\x05\x06` signatures triggers quadratic R2 range-read amplification (169 `read_range` calls for 1,396 bytes in one `verify_archive` call) because `codecs::open_zip` omits `Reader::set_catalog_budget`. | `crates/unpack/tests/fuzz_regressions.rs::multivolume_zip_fake_eocds_do_not_amplify_range_reads` (`#[ignore]`) | Tracked in #393 (`codecs.rs`, `input.rs`, and `split_zip.rs` are modified by open PR #335). |
| 4 | Integer cast audit (`split_zip.rs:271`) | Split ZIP64 declaring `disk == u32::MAX` wraps `disk + 1` to `0` on `wasm32` release builds and panics out-of-bounds (`len is 3, index is 4294967295`); debug builds panic on overflow. | `crates/unpack/tests/fuzz_regressions.rs::split_zip64_disk_u32_max_is_refused_on_wasm32` (`#[ignore]`) | Tracked in #391 (`split_zip.rs` is modified by open PR #335). |
| 5 | Integer cast audit (`unrar-rs`) | RAR5 `volume_number >= 2^32` silently truncates to `0` via `as usize` in `probe.rs:99` (`wasm32`) and `as u32` in `archive/facts.rs:1639` (all architectures), misidentifying multi-volume archives as the first volume. | `crates/unpack/tests/fuzz_regressions.rs::rar5_probe_rejects_volume_number_above_cap_without_truncating` and `rar5_volume_facts_rejects_volume_number_above_cap_without_truncating` (native and `wasm32` in CI) | Fixed at the header parse boundary (`vendor/unrar-rs/src/header/main_archive.rs`) plus checked conversions in `probe.rs` and `archive/facts.rs`. |
| 6 | Integer cast audit (`unrar-rs`) | `extract_store` in `vendor/unrar-rs/src/rar4/mod.rs:1211` truncates `unpacked_size as usize` on `wasm32`, turning `2^32` into `0` and returning `Ok(vec![])`. | `vendor/unrar-rs/src/rar4/mod.rs::extract_store_rejects_unpacked_size_above_u32_max` (native and 32-bit `wasm32-wasip1` in CI) | Fixed with `usize::try_from(unpacked_size)` returning `RarError::CorruptArchive`. |
| 7 | Fuzzer (`zip_r5`, `timeout-9dbc7140`) | 39-byte RAR5 file with corrupt encryption header CRC (`0x00000000`) and `kdf_count = 24` (`2^24` PBKDF2-HMAC-SHA256 iterations) burns 4.96s of CPU on x86_64 release builds because `unrar-rs` ignores header CRC mismatch and accepts up to `kdf_count = 24`. | Reproducer recorded in #398 | Tracked in #398. |

Pre-existing parser behaviors on `main` filed during PR #395 review: #396 (RAR archives truncated after the signature decode as success with zero files) and #397 (damaged ZIP, TAR extended path, and RAR5 headers extract valid bytes under a corrupted filename).

Saved harness regressions (`fuzz/regressions/`): `par2/oversized-block-size.par2`, `par2/fzor-exceeds-max-blocks.fzor`, `rar/truncated-rar5-block.fzpg`, `rar/fzrr-data-size-overflow.fzrr`, and `tar/small-deflated-zip.zip`.

Compiler enforcement added: `#![warn(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_possible_wrap)]` on `crates/nzb`, `crates/par2/src/verify.rs`, `crates/transport/src/nntp.rs`, and `crates/unpack/src/{codecs/tar.rs,output_paths.rs,window.rs}`.

## Repeating commands

Replay all 7,633 saved inputs and CLI checks (`replay` job in `.github/workflows/fuzz-replay.yml`, measured at 3.92s test execution and 4.18s wall):

```bash
cargo test --manifest-path fuzz/Cargo.toml -p nzb-fuzz-harness --release --locked
```

Run the native, 32-bit `wasm32-wasip1`, and `wasm32-unknown-unknown` regression tests (`regressions` job in `.github/workflows/fuzz-replay.yml`):

```bash
cargo test -p unrar-rs --lib --locked -- truncated_rar5_block_terminates_without_spinning extract_store_rejects_unpacked_size_above_u32_max --nocapture
rustup target add wasm32-unknown-unknown wasm32-wasip1
CARGO_TARGET_WASM32_WASIP1_RUNNER="node $PWD/fuzz/wasi-runner.cjs" \
	cargo test -p unrar-rs --lib --target wasm32-wasip1 --locked -- \
	truncated_rar5_block_terminates_without_spinning extract_store_rejects_unpacked_size_above_u32_max \
	--nocapture --test-threads=1
RUSTFLAGS="-C target-feature=+simd128" CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner \
	cargo test -p nzb-par2 --test fuzz_regressions --target wasm32-unknown-unknown --locked
RUSTFLAGS="-C target-feature=+simd128" CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner \
	cargo test -p nzb-unpack --test fuzz_regressions --target wasm32-unknown-unknown --locked
```

Measure `llvm-cov` coverage on the saved corpus and regressions (install `llvm-tools-preview` for the active toolchain first):

```bash
rustup component add llvm-tools-preview
LLVM_BIN="$(dirname "$(find "$(rustc --print sysroot)" -name llvm-cov | head -n1)")"
RUSTFLAGS="-C instrument-coverage" CARGO_TARGET_DIR=target/fuzz-cov \
	cargo build --manifest-path fuzz/Cargo.toml -p nzb-fuzz-harness --bin replay --release --locked
LLVM_PROFILE_FILE=target/fuzz-cov/after.profraw target/fuzz-cov/release/replay
"$LLVM_BIN/llvm-profdata" merge -sparse target/fuzz-cov/after.profraw -o target/fuzz-cov/after.profdata
"$LLVM_BIN/llvm-cov" report target/fuzz-cov/release/replay \
	--instr-profile=target/fuzz-cov/after.profdata \
	--ignore-filename-regex="/\.cargo/|/rustc/|/fuzz/|/vendor/|tests\.rs$|test_support\.rs$|postprocess_tests\.rs$" \
	crates/nzb/src crates/par2/src crates/unpack/src crates/transport/src/yenc.rs crates/transport/src/nntp.rs
```

Run an AddressSanitizer replay pass across all 7,633 saved inputs (measured clean in 22.19s):

```bash
RUSTFLAGS="-Z sanitizer=address" CARGO_TARGET_DIR=target/fuzz-asan \
	cargo +nightly build --manifest-path fuzz/Cargo.toml -p nzb-fuzz-harness --bin replay --release --locked --target x86_64-unknown-linux-gnu
ASAN_OPTIONS=detect_leaks=0:halt_on_error=1 target/fuzz-asan/x86_64-unknown-linux-gnu/release/replay
```

Unpack the saved bundles and continue live libFuzzer runs on any target:

```bash
cargo run --manifest-path fuzz/Cargo.toml -p nzb-fuzz-harness --bin replay --release --locked -- --unpack /tmp/orvyn-corpus
RUSTFLAGS="-C passes=sancov-module -C llvm-args=-sanitizer-coverage-level=4 -C llvm-args=-sanitizer-coverage-inline-8bit-counters -C llvm-args=-sanitizer-coverage-pc-table -C llvm-args=-sanitizer-coverage-trace-compares --cfg fuzzing" \
	cargo +nightly build --manifest-path fuzz/Cargo.toml -p nzb-fuzz --bin rar --release --locked --target x86_64-unknown-linux-gnu
fuzz/target/x86_64-unknown-linux-gnu/release/rar /tmp/orvyn-corpus/rar -jobs=4 -workers=4 -max_total_time=300 -timeout=10 -rss_limit_mb=512 -dict=fuzz/dict/archive.dict
```
