# Parser fuzzing evidence

This document records the parser fuzzing targets, invariants, execution counts, coverage plateaus, findings, and repeating commands for Orvyn.

## Targets and invariants

The standalone `fuzz/` workspace defines nine libFuzzer targets backed by `fuzz/harness` (`nzb-fuzz-harness`).

| Target | Entry points covered | Invariants checked beyond panics |
| --- | --- | --- |
| `nzb` | `NzbDocument::parse`, `NzbXmlFiles::parse`, `select`, `into_selection`, `subject_filename`, `archive_volume`, `parity_name` | Parser agreement between `NzbDocument` and `NzbXmlFiles`, monotonic segment numbering, exact byte and segment totals, selection round-trip equality, heap delta limit (`<= 32 MiB`) |
| `yenc` | `yenc::filename`, `yenc::begin`, `yenc::decode`, `yenc::decode_owned` | Slice and owned decoder equality, exact CRC-32 match, `file_crc32` absent on single-part, encode-decode round-trip equality, heap delta limit (`<= 32 MiB`) |
| `nntp` | `nntp::Client::connect`, `pipeline`, `quit`, `Credentials`, `Limits` | Dot-stuffing exactness oracle (`FZNN`), reply count and article byte cap enforcement, heap delta limit (`<= 32 MiB`) |
| `par2` | `probe_set_id`, `RecoverySet::read_index`, `RecoverySet::read`, `FileNames`, `verify`, `verify_parallel`, `repair_plan`, `stage_files`, `File::checksum`, `identify`, `VerificationJob`, `StripeJob`, `PartJob` | Local vs. parallel verification equivalence, exact ground-truth repair oracle (`FZOR`), RPC deserialization (`FZJB`), checksum-repaired mutation (`FZP2`), metered read and write budgets, Worker heap delta limit (`<= 80 MiB`) |
| `rar` | `decode_outputs`, `verify_archive`, `opaque_rar_sets`, `large_rar5_member`, `decode_rar5_range`, `stream_rar5_catalog`, `stage_streaming_rar`, `index_bundle`, `publication_paths` | Path safety, no duplicate paths, no staging or upload leaks, RAR5 paged-window and checkpoint resume (`FZPG`, `FZMP`), streaming catalog (`FZST`), CRC-repaired mutation (`FZRR`), metered read and write budgets, Worker heap delta limit (`<= 80 MiB`) |
| `sevenz` | `decode_outputs`, `verify_archive`, `catalog_paths`, `index_bundle`, `publication_paths` | Path safety, `decode_outputs` vs. `verify_archive` agreement, paged window (`FZPG`), CRC-repaired mutation (`FZS7`), split volumes (`FZMV`), metered budgets, Worker heap delta limit (`<= 80 MiB`) |
| `zip` | `decode_outputs`, `verify_archive`, `catalog_paths`, `stored_zip`, `stored_member_crc`, `index_bundle`, `publication_paths` | Path safety, `stored_zip` CRC-32 exactness vs. decoded bytes, split ZIP and ZIP64 (`FZMV`), metered read and write budgets, Worker heap delta limit (`<= 80 MiB`) |
| `tar` | `decode_outputs`, `verify_archive`, `publication_paths` | Path safety, uncompressed output never exceeds archive byte length, checksum-repaired mutation (`FZTR`), metered budgets, Worker heap delta limit (`<= 80 MiB`) |
| `pipeline` | End-to-end `NzbDocument` through `yenc`, `run_job`, `RecoverySet`, `unpack_group`, and R2 publication | Ground-truth exact-or-refused oracle (`FZEO`) across TAR, stored ZIP, and deflated ZIP under six corruption modes; refused jobs publish zero files; clean jobs publish exact ground truth; no staging leaks; Worker heap delta limit (`<= 80 MiB`) |

All libFuzzer binaries compile with `overflow-checks = true` and a process-wide `CountingAlloc` (`GlobalAlloc`) guard that enforces Cloudflare's 128 MiB isolate ceiling (`80 MiB` per-invocation heap delta ceiling for archive, PAR2, and pipeline targets; `32 MiB` for text and wire targets; `256 MiB` emergency hard cap).

## Execution counts and coverage plateaus

Two campaigns ran with libFuzzer (`-timeout=10`, `-rss_limit_mb=512`, `overflow-checks = true`, counted strictly from libFuzzer worker logs without `driver.log` double-counting):

1. **Campaign 1 (2026-12-24, Boat sandbox `bx_zsf83a2b`, 4 vCPU, base `e735d239` with in-progress fixes)**: Phases 1, `par2-v2`, 2, 3A, and 3B. Total: `975,255,160` executions. Discovered the PAR2 `block_size` hang (`timeout-8ab3143b...`) and the RAR5 truncated LZ block infinite loop (`timeout-19c6bcdf...`).
2. **Campaign 2 (2026-12-26, 32-core host with `nice -n 15 -jobs=8 -workers=8`, pre-split commit `3b9aad6c` on `origin/main` `827b6b40`, identical non-test parser code)**: Full re-run from the 64 fixture seeds plus both saved regressions, with Rounds 2 and 3 driving `rar`, `sevenz`, `zip`, and `tar` to plateau. Total: `268,430,645` executions. Discovered the multi-volume ZIP EOCD backtracking R2 range-read amplification bug (`crash-b9661aa0...`).

| Target | Campaign 1 (`e735d239`) | Campaign 2 (`3b9aad6c`) | Combined executions | Final `cov` (Campaign 2) | Final `ft` (Campaign 2) | 99% `cov` reached at (Campaign 2) | Growth in final 10% of Campaign 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `nzb` | 22,428,100 | 15,064,910 | 37,493,010 | 2,590 | 9,554 | 11,540,796 | +0.54% (2,576 to 2,590) |
| `yenc` | 868,653,797 | 168,489,244 | 1,037,143,041 | 375 | 1,217 | 20,523,571 | +0.00% (375 to 375) |
| `nntp` | 57,384,058 | 31,188,966 | 88,573,024 | 710 | 2,575 | 5,147,204 | +0.00% (710 to 710) |
| `par2` | 6,750,683 | 10,358,549 | 17,109,232 | 5,680 | 19,587 | 6,415,047 | +0.35% (5,660 to 5,680) |
| `rar` | 1,570,063 | 6,649,009 | 8,219,072 | 16,263 | 58,993 | 5,926,926 | +0.89% (16,119 to 16,263) |
| `sevenz` | 4,135,756 | 8,359,828 | 12,495,584 | 9,566 | 32,014 | 7,512,963 | +0.74% (9,496 to 9,566) |
| `zip` | 4,994,715 | 10,912,616 | 15,907,331 | 9,124 | 30,235 | 10,393,474 | +2.36% (8,914 to 9,124) |
| `tar` | 6,409,233 | 11,429,014 | 17,838,247 | 6,228 | 19,347 | 9,592,096 | +0.44% (6,201 to 6,228) |
| `pipeline` | 2,928,755 | 5,978,509 | 8,907,264 | 7,723 | 18,660 | 5,079,530 | +0.40% (7,692 to 7,723) |
| **Total** | **975,255,160** | **268,430,645** | **1,243,685,805** | | | | |

Where coverage stopped growing:

- `yenc` and `nntp` reached flat 0.00% growth early (at 20.5M and 5.1M executions). Remaining missed lines are unreachable error arms or transport paths that require connection-drop timing.
- `nzb`, `par2`, `tar`, and `pipeline` slowed to +0.35% to +0.54% in the final 10% of Campaign 2. Remaining missed regions in `par2` are mostly `wasm32`-only Workers HTTP executors (`workers.rs` is cfg-gated) and large multi-stripe repair cases.
- `rar` and `sevenz` slowed below +0.90% across three rounds (+0.89% and +0.74% in the final 10% of Campaign 2; +0.40% and +0.24% in the final 10% of Round 3). Remaining missed regions in `unpack/src/window.rs` (`42.48%` lines) are fallback trait methods and `read_fragments` error paths.
- `zip` gained +2.36% (`8,914` to `9,124`) across the final 10% of Campaign 2 before slowing to +0.68% (`9,062` to `9,124`) in the final 10% of Round 3 and +0.20% (`9,106` to `9,124`) in the final 5% of Round 3. Orvyn's own ZIP code is already saturated (`unpack/src/codecs.rs` 97.98% lines, `unpack/src/codecs/split_zip.rs` 97.39% lines), with late edge growth occurring inside third-party ZIP and decompressor internals.

## Coverage before and after

Measured with `llvm-cov report` on pre-split commit `3b9aad6c` (on `origin/main` `827b6b40`, identical non-test parser code) across all 21 non-test source files in `crates/nzb`, `crates/par2`, `crates/unpack`, and `crates/transport/{yenc,nntp}.rs`:

- **Before (no fuzz targets)**: 0 fuzz targets, 0 saved inputs.
- **Seed baseline (64 fixture seeds)**: 77.85% regions (5,538/7,114), 85.26% functions (642/753), 82.44% lines (5,057/6,134).
- **After (6,941 PC-minimized corpus inputs in 9 bundles under `fuzz/corpus/*.zip` + 2 saved regressions, 3.87 MiB total)**: **86.34% regions (6,142/7,114)**, **89.11% functions (671/753)**, **88.82% lines (5,448/6,134)**.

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
| `unpack/src/codecs/split_zip.rs` | 86.24% | 94.38% | 92.91% | 97.39% | +4.48 pp |
| `unpack/src/codecs/tar.rs` | 69.83% | 95.53% | 75.57% | 96.18% | +20.61 pp |
| `unpack/src/input.rs` | 88.81% | 89.86% | 93.22% | 93.56% | +0.34 pp |
| `unpack/src/lib.rs` | 78.30% | 81.00% | 85.31% | 87.53% | +2.22 pp |
| `unpack/src/output_paths.rs` | 89.08% | 89.08% | 90.62% | 90.62% | +0.00 pp |
| `unpack/src/rar5.rs` | 67.39% | 77.28% | 75.04% | 83.31% | +8.27 pp |
| `unpack/src/window.rs` | 36.97% | 37.82% | 41.59% | 42.48% | +0.89 pp |
| **Total** | **77.85%** | **86.34%** | **82.44%** | **88.82%** | **+6.38 pp** |

PC-only greedy set-cover minimization reduced the merged libFuzzer corpus from 30,013 files (142 MB on disk, 42.96s instrumented replay) to 6,941 inputs packed in 9 deterministic ZIP bundles (3.87 MiB total) with identical `llvm-cov` coverage (zero missed regions or lines lost).

## Findings, tests, fixes, and issues

| # | Source | Defect | Permanent test | Resolution |
| --- | --- | --- | --- | --- |
| 1 | Fuzzer (`par2`, `timeout-8ab3143b`) | Unbounded PAR2 `block_size` (up to `u64::MAX - 3`) hangs `verify()` hashing petabytes of zero padding and overflows `identify.rs` and `repair.rs`. | `crates/par2/tests/fuzz_regressions.rs` (`verify_rejects_oversized_block_size_without_hanging`, plus ignored tests for `packets.rs` and `identify.rs`); `fuzz/regressions/par2/oversized-block-size.par2` | Fixed in `crates/par2/src/verify.rs` (rejects `block_size > MAX_BLOCK_BYTES` in 0 ms). Open-PR-locked `packets.rs`, `identify.rs`, and `repair.rs` tracked in #390. |
| 2 | Fuzzer (`rar`, `timeout-19c6bcdf`) | Truncated RAR5 LZ block causes an infinite 100% CPU loop in `vendor/unrar-rs/src/decompress/lz/mod.rs` (`decode_block` returns `Ok(())` on EOF while `block_bits_remaining > 0`). Also fixed `unpacked_size` vs. `decode_limit()` mismatch in three chunked decode loops. | `vendor/unrar-rs/src/decompress/lz/mod.rs::truncated_rar5_block_terminates_without_spinning`, `crates/unpack/tests/fuzz_regressions.rs::truncated_rar5_block_is_refused_without_hanging` (native and `wasm32`); `fuzz/regressions/rar/truncated-rar5-block.fzpg` | Fixed across all six decode loops in `vendor/unrar-rs/src/decompress/lz/mod.rs`. Reproducer drops from infinite hang to 1 to 2 ms. |
| 3 | Fuzzer (`zip`, `crash-b9661aa0`) | Multi-volume ZIP with repeated `PK\x05\x06` signatures triggers quadratic R2 range-read amplification (169 `read_range` calls for 1,396 bytes in one `verify_archive` call) because `codecs::open_zip` omits `Reader::set_catalog_budget`. | `crates/unpack/tests/fuzz_regressions.rs::multivolume_zip_fake_eocds_do_not_amplify_range_reads` (`#[ignore]`) | Tracked in #393 (`codecs.rs`, `input.rs`, and `split_zip.rs` are modified by open PR #335). |
| 4 | Integer cast audit (`split_zip.rs:271`) | Split ZIP64 declaring `disk == u32::MAX` wraps `disk + 1` to `0` on `wasm32` release builds and panics out-of-bounds (`len is 3, index is 4294967295`); debug builds panic on overflow. | `crates/unpack/tests/fuzz_regressions.rs::split_zip64_disk_u32_max_is_refused_on_wasm32` (`#[ignore]`) | Tracked in #391 (`split_zip.rs` is modified by open PR #335). |
| 5 | Integer cast audit (`unrar-rs`) | RAR5 `volume_number >= 2^32` silently truncates to `0` via `as usize` in `probe.rs:99` (`wasm32`) and `as u32` in `archive/facts.rs:1639` (all architectures), misidentifying multi-volume archives as the first volume. | `crates/unpack/tests/fuzz_regressions.rs::rar5_probe_rejects_volume_number_above_cap_without_truncating` and `rar5_volume_facts_rejects_volume_number_above_cap_without_truncating` (native and `wasm32`) | Fixed at the header parse boundary (`vendor/unrar-rs/src/header/main_archive.rs`) plus checked conversions in `probe.rs` and `archive/facts.rs`. |
| 6 | Integer cast audit (`unrar-rs`) | `extract_store` in `vendor/unrar-rs/src/rar4/mod.rs:1211` truncates `unpacked_size as usize` on `wasm32`, turning `2^32` into `0` and returning `Ok(vec![])`. | `vendor/unrar-rs/src/rar4/mod.rs::extract_store_rejects_unpacked_size_above_u32_max` | Fixed with `usize::try_from(unpacked_size)` returning `RarError::CorruptArchive`. |

Compiler enforcement added: `#![warn(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_possible_wrap)]` on `crates/nzb`, `crates/par2/src/verify.rs`, `crates/transport/src/nntp.rs`, and `crates/unpack/src/{codecs/tar.rs,output_paths.rs,window.rs}`.

## Repeating commands

Replay all 6,943 saved inputs (CI job in `.github/workflows/fuzz-replay.yml`, measured at 2.72s test execution and 9.25s total with incremental compile):

```bash
cargo test --manifest-path fuzz/Cargo.toml -p nzb-fuzz-harness --release --locked
```

Measure `llvm-cov` coverage on the saved corpus and regressions:

```bash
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

Run an AddressSanitizer replay pass across all 6,943 saved inputs (measured clean in 12.69s):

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
