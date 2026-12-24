// usage: WRANGLER=<path> node throughput.mjs <checkout> <checkout> <cases.json> <out.json> [turns]
// Runs whole jobs through the built Workers of one checkout and then the other, `turns` times and in turns, each in a
// fresh isolate. Prints the median and range of the seconds from submitting a job to its end, the same for the processor
// time of the whole run, and its R2 requests. Processor time includes building and checking the files, which both sides
// do alike, and depends less on what else the computer does. Fails when two runs of a job give different outputs.
// Everything runs on this computer. R2 answers at once unless a family has a `readDelay` or a job here a `writeDelay`,
// so the processor is the limit.
import { spawnSync } from "node:child_process";
import { randomFillSync } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { casesOf, harness, revision } from "./revision.mjs";

const [first, second, cases, out, turns = 5] = process.argv.slice(2);
const checkouts = [first, second];
const revisions = checkouts.map(revision);
const measured = { cases: casesOf(cases), harness: harness() };
const folder = mkdtempSync(join(tmpdir(), "worker-throughput-"));
const files = Array.from({ length: 6 }, (_, number) => {
  const path = join(folder, `plain${number}.bin`);
  writeFileSync(path, randomFillSync(Buffer.alloc(100_000_000)));
  return path;
});
const JOBS = {
  "600 MB in six files, three lanes": { args: files, lanes: 3 },
  "600 MB in six files, three lanes, R2 confirms after 250 ms": { args: files, lanes: 3, writeDelay: 250 },
  "600 MB in six files, one lane": { args: files, lanes: 1 },
  "two RAR5 archives at once, three lanes": { args: [cases, "two rar5 at once"], lanes: 3 },
  "three sets of volumes at once, three lanes": { args: [cases, "three sets of volumes at once"], lanes: 3 },
};
const median = (values) => values.toSorted((a, b) => a - b)[values.length >> 1];
const range = (values) => `${median(values).toFixed(1)} s (${Math.min(...values).toFixed(1)} to ${Math.max(...values).toFixed(1)})`;
const results = [];
try {
  for (const [name, { args, lanes, writeDelay = 0 }] of Object.entries(JOBS)) {
    const rows = [[], []];
    for (let turn = 0; turn < turns; turn += 1) {
      for (const which of turn % 2 ? [1, 0] : [0, 1]) {
        const env = { SECONDS_LIMIT: "500", ...process.env, CHECKOUT: checkouts[which], LANES: String(lanes), WRITE_DELAY: String(writeDelay) };
        const run = ["-c", 'TIMEFORMAT="processor %U %S"; time "$@"', "job", process.execPath, fileURLToPath(new URL("job.mjs", import.meta.url)), ...args];
        const { status, stdout, stderr } = spawnSync("bash", run, { env, encoding: "utf8", maxBuffer: 1 << 28 });
        if (status !== 0) throw new Error(`${name}: ${stderr.slice(-2000)}`);
        const row = JSON.parse(stdout.trim());
        if (row.status !== "Completed") throw new Error(`${name}: ${row.status} ${row.message}`);
        const [, user, system] = /^processor (\S+) (\S+)$/m.exec(stderr);
        rows[which].push({ ...row, processor: Number(user) + Number(system) });
      }
    }
    if (new Set(rows.flat().map(({ outputs }) => outputs.sha256)).size !== 1) throw new Error(`${name}: the outputs differ`);
    for (const [which, of] of rows.entries()) {
      const seconds = of.map((row) => row.seconds);
      const processor = of.map((row) => row.processor);
      const { requests, outputs: { sha256: outputs } } = of[0];
      results.push({ name, ...revisions[which], ...measured, seconds, processor, requests, outputs, totals: of.map((row) => row.total) });
      console.log(`${name}, ${revisions[which].commit.slice(0, 8)}: ${range(seconds)}, processor ${range(processor)}, ${JSON.stringify(requests)}`);
    }
    writeFileSync(out, `[\n${results.map((row) => JSON.stringify(row)).join(",\n")}\n]\n`);
  }
} finally {
  rmSync(folder, { recursive: true });
}
