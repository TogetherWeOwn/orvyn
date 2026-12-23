// usage: WRANGLER=<path> CHECKOUT=<checkout> node matrix.mjs <cases.json> <out.json> <lanes> [<family pattern>]
// Runs the jobs of each family, one family after another and each in a fresh isolate, and adds a row per job to
// out.json with the commit of the checkout. A family that is already in out.json for this commit and these lanes is
// skipped. A run that fails or loses a process adds nothing and is tried again, three times at most.
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const [cases, out, lanes, pattern = "."] = process.argv.slice(2);
const checkout = process.env.CHECKOUT ?? fileURLToPath(new URL("../../../../", import.meta.url));
const commit = execFileSync("git", ["-C", checkout, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
const rows = existsSync(out) ? JSON.parse(readFileSync(out, "utf8")) : [];
const capped = process.env.V8_FLAGS?.includes("wasm-max-mem-pages") ?? false;
let failed = 0;
for (const { family } of JSON.parse(readFileSync(cases, "utf8")).families) {
  if (!new RegExp(pattern).test(family)) continue;
  if (rows.some((row) => row.family === family && row.commit === commit && row.lanes === Number(lanes) && row.capped === capped)) continue;
  for (let attempt = 1; ; attempt += 1) {
    const { status, stdout, stderr } = spawnSync(process.execPath, [fileURLToPath(new URL("job.mjs", import.meta.url)), cases, family],
      { encoding: "utf8", maxBuffer: 1 << 28, env: { SECONDS_LIMIT: "500", ...process.env, LANES: lanes } });
    if (status === 0) {
      const jobs = stdout.trim().split("\n").map((line) => JSON.parse(line));
      rows.push(...jobs.map((job, order) => ({ family, commit, lanes: Number(lanes), capped, order: order + 1, ...job })));
      writeFileSync(out, `[\n${rows.map((row) => JSON.stringify(row)).join(",\n")}\n]\n`);
      for (const job of jobs) console.log(`${lanes} lanes, ${family}, ${job.name}: ${job.status}, ${(job.total / 1e6).toFixed(1)} MB, ${job.seconds} s, ${job.shared} parts while another unpack wrote`);
      break;
    }
    console.log(`rejected, attempt ${attempt}: ${family}: ${stderr.slice(-300)}`);
    if (attempt === 3) { failed += 1; break; }
  }
}
process.exit(failed ? 1 : 0);
