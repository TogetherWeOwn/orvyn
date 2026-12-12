import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const source = fileURLToPath(new URL("check.rs", import.meta.url));
for (const feature of ["+simd128", "-simd128"]) {
  const wasm = execFileSync("rustc", [
    "--edition=2021", "--target=wasm32-unknown-unknown", "--crate-type=cdylib",
    `-Ctarget-feature=${feature}`, "-O", "-Cstrip=debuginfo", source, "-o", "-",
  ]);
  const { instance } = await WebAssembly.instantiate(wasm);
  const result = instance.exports.check();
  if (result === 0n) {
    console.log(`PASS ${feature} all 2^32 PAR2 word and factor pairs`);
    continue;
  }
  const hex = BigInt.asUintN(64, result).toString(16).padStart(16, "0");
  const [factor, word, expected, actual] = hex.match(/.{4}/g);
  console.error(`FAIL ${feature} factor=0x${factor} word=0x${word} expected=0x${expected} actual=0x${actual}`);
  process.exitCode = 1;
}
