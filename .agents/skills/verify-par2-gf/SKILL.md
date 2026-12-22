---
name: verify-par2-gf
description: Exhaustively check PAR2 repair arithmetic in WebAssembly. Use when changing GF(2^16) multiplication, SIMD byte planes, or their use in StripeJob.
---

# Verify PAR2 stripe arithmetic

Each repair term must XOR the product of its input word and factor into the current sum.
A wrong word can make a recoverable file fail its repair checksum.

## Run

Run at the repository root with the `wasm32-unknown-unknown` target installed. To reproduce the check, use rustc 1.100.1 and Node.js 24.22.3.

```sh
node .agents/skills/verify-par2-gf/scripts/check.mjs
```

Require exit zero and a `PASS` for both `+simd128` and `-simd128`. The [runner](scripts/check.mjs) compiles the current `gf.rs` twice to exercise the Worker's SIMD path and the scalar fallback.

## Scope

The [check](scripts/check.rs) packs all 65,536 little-endian words in ascending order into one 128 KiB stripe. For each 16-bit factor it starts every sum at `0xa55a`, applies one term and checks every output word. A pass proves agreement with the reference for all 2³² pairs in that layout.

The reference multiplies binary polynomials and takes the remainder modulo `0x1100b`. Multiplication distributes over XOR, so it computes the two byte contributions separately and XORs them together. Keep this modulus independent of the production constant.

The check trusts rustc and Node's Wasm runtime. It excludes other word positions, stripe lengths, starting sums, odd tails, repeated terms and the rest of the repair pipeline.

## Investigate a failure

Check the reported word's position and byte order against the caller. Recompute the product modulo `0x1100b` and XOR it with `0xa55a`. If this gives `expected` and the input is valid, report the mismatch as a repair bug. Otherwise investigate the reference or layout. A build error or trap leaves the check incomplete.

## Reproduce the negative control

1. In a clean scratch checkout, change the `1 =>` arm of `Planes::mul_add` to `_ if factor as u8 == 1 =>`.
2. Run the check. Both builds must fail on factor `0x0101` and word `0x0001`. Dropping the factor's high byte gives `actual=0xa55b` where `expected=0xa45b`.
3. Undo just that edit and rerun. Require both builds to pass.

This factor occurs when the first of two blocks is missing and the only recovery slice has exponent 3542. See `RepairPlan::repair_terms` in [repair.rs](../../../crates/par2/src/repair.rs).

## Keep the check in sync

Last confirmed at `80fc5d21a325e31ea4e2dba2d32de26b178c1ab6`.

- [gf.rs](../../../crates/par2/src/gf.rs) supplies `Planes::{zeroed, load, mul_add, join}`, including the zero and unit shortcuts, scalar byte tables and SIMD shuffles.
- [repair.rs](../../../crates/par2/src/repair.rs) defines the term layout and accumulation in `StripeJob::execute`. Inspect this caller separately. The check invokes the planes directly.

Diff both files against the sync commit, including local edits. If the caller or representation changed, update the inputs and bounds to match. Change the property only with evidence of a changed contract. Advance the sync commit only after confirming the mapping at the new commit and rerunning the check and its control. Use `/maintain-formal-verification-skill` after unverified changes.
