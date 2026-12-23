// usage: node speed.mjs <driver> <driver> [turns]
// Decodes each archive with one driver and then the other, `turns` times, in a new process every time. Prints the median
// and range of the processor time and the number of R2 reads. Processor time changes less than elapsed time on a busy server.
import "./bounds.mjs";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { build } from "./build.mjs";

const MIB = 1024 * 1024;
const PLANS = {
  "7z, 48 MiB window": { format: "sevenZip", blocks: [{ size: 100 * MIB, coders: [{ type: "lzma2", dictionary: 48 * MIB }] }] },
  "7z, 1 MiB window": { format: "sevenZip", blocks: [{ size: 100 * MIB, coders: [{ type: "lzma2", dictionary: MIB }] }] },
  // RAR calls a block above 128 KiB large.
  "RAR5, 64 KiB blocks": { format: "rar5", members: [{ size: 100 * MIB, dictionary: 48 * MIB, block: MIB / 16 }] },
  "RAR5, 128 KiB blocks": { format: "rar5", members: [{ size: 100 * MIB, dictionary: 48 * MIB, block: MIB / 8 }] },
  "RAR5, 1 MiB blocks": { format: "rar5", members: [{ size: 100 * MIB, dictionary: 48 * MIB, block: MIB }] },
  "RAR5, 1 MiB window": { format: "rar5", members: [{ size: 100 * MIB, dictionary: MIB, block: MIB / 8 }] },
  "RAR4": { format: "rar4", members: [{ size: 100 * MIB }] },
  "ZIP, stored": { format: "zip", entries: 1, size: 100 * MIB, method: 0 },
  "RAR5, 2,000 small files": { format: "rar5", members: Array(2000).fill({ size: 20_000, dictionary: MIB }) },
};

const [first, second, turns = 7] = process.argv.slice(2);
if (process.env.PLAN) {
  const { decode } = await import("./decode.mjs");
  const volumes = [build(PLANS[process.env.PLAN])].flat();
  const from = process.cpuUsage();
  const { requests, errors } = await decode([{ route: "r2", volumes }]);
  const { user, system } = process.cpuUsage(from);
  if (errors[0]) throw new Error(errors[0]);
  console.log(JSON.stringify({ ms: (user + system) / 1000, requests }));
} else {
  for (const PLAN of Object.keys(PLANS)) {
    const rows = [[], []];
    for (let turn = 0; turn < turns; turn += 1) {
      for (const which of turn % 2 ? [1, 0] : [0, 1]) {
        const env = { ...process.env, PLAN, DRIVER: [first, second][which] };
        rows[which].push(JSON.parse(execFileSync(process.execPath, ["--experimental-wasm-jspi", fileURLToPath(import.meta.url)], { env })));
      }
    }
    const text = rows.map((row) => {
      const ms = row.map((one) => one.ms).sort((a, b) => a - b).map(Math.round);
      return `${ms[ms.length >> 1]} ms (${ms[0]} to ${ms.at(-1)}), ${row[0].requests} reads`;
    });
    console.log(`${PLAN.padEnd(24)} ${text.join("  ->  ")}`);
  }
}
