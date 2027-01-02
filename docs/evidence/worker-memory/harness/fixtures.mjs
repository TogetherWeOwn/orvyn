// usage: node fixtures.mjs <folder>   Writes the archives that crates/unpack/src/tests.rs decodes.
import { writeFileSync } from "node:fs";
import { build } from "./build.mjs";

const MIB = 1024 * 1024;
const windows = [8, 12, 16, 24, 32, 48];
const fixtures = {
  // Every member needs a larger window than the one before.
  "windows.rar": { format: "rar5", members: windows.map((size) => ({ size: 500, dictionary: size * MIB })) },
  // One member that starts a second PPMd model.
  "arenas.rar": { format: "rar4", members: [{ size: 500, arenas: [47, 48], order: 6 }] },
  // `7z a -m0=lzma:d=48m` over 48 MiB of zeros.
  "window.7z": { format: "sevenZip", blocks: [{ size: 48 * MIB, coders: [{ type: "lzma", dictionary: 48 * MIB, lc: 3, lp: 0, pb: 2 }] }] },
  // Each coder asks for 6 MiB of literal tables and a 4 KiB window.
  "coders.7z": { format: "sevenZip", blocks: [{ size: 100, coders: Array(64).fill({ type: "lzma", dictionary: 4096, lc: 8, lp: 4, pb: 0 }) }] },
  // The catalog itself went through 64 coders of 460 KiB each.
  "header.7z": { format: "sevenZip", headerCoders: Array(64).fill({ type: "lzma", dictionary: 65536, lc: 8, lp: 0, pb: 0 }), blocks: [{ size: 100, coders: [{ type: "copy" }] }] },
};
for (const [name, plan] of Object.entries(fixtures)) {
  writeFileSync(`${process.argv[2]}/${name}`, build(plan)[0]);
}
