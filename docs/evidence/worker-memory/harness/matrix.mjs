// usage: WRANGLER=<path> CHECKOUT=<checkout> node matrix.mjs <cases.json> <out.json> <lanes> [<family pattern>]
// Runs the jobs of each family, one family after another and each in a fresh isolate, and writes a row per job.
// out.json belongs to one commit, its built Workers, one set of cases, one harness and one group of settings. When any
// of them is different, nothing runs and out.json stays as it is, so take a new file. A run that stopped can go on in
// its own file. A family is written only when all its jobs completed with the right outputs, and when two archives
// unpacked at once in the phase that its `overlap` names. Otherwise it is tried again, three times at most.
import { spawnSync } from "node:child_process";
import { existsSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { jobsOf } from "./cases.mjs";
import { casesOf, harness, revision } from "./revision.mjs";

const [cases, out, lanes, pattern = "."] = process.argv.slice(2);
const checkout = process.env.CHECKOUT ?? fileURLToPath(new URL("../../../../", import.meta.url));
const { families } = JSON.parse(readFileSync(cases, "utf8"));
const measured = () => ({
  ...revision(checkout), cases: casesOf(cases), harness: harness(), lanes: Number(lanes),
  v8: process.env.V8_FLAGS ?? "", output: process.env.OUTPUT ?? "", writeDelay: process.env.WRITE_DELAY ?? "", wrangler: JSON.parse(readFileSync(process.env.WRANGLER.replace(/\/\.bin\/wrangler$/, "/wrangler/package.json"), "utf8")).version,
});
const of = measured();
const saved = existsSync(out) ? JSON.parse(readFileSync(out, "utf8")) : { of, rows: [] };
for (const key of Object.keys(of)) {
  if (saved.of?.[key] !== of[key]) throw new Error(`${out} was measured with ${key} ${saved.of?.[key]}, not ${of[key]}. Use a new file.`);
}
const PHASE = { "during the download": "download, 2 unpack", "after the download": "2 unpack" };
/** The phase in which two archives of a family have to unpack at once. It can depend on the number of lanes. */
const wanted = ({ overlap }) => typeof overlap === "object" ? overlap[lanes] : overlap;
for (const family of families) if (family.overlap && !(wanted(family) in PHASE)) throw new Error(`"${family.family}" names no overlap for ${lanes} lanes`);
const overlaps = (family, { phases }) => !family.overlap || PHASE[wanted(family)] in phases;
const isWhole = (family, rows) => rows.length === jobsOf(family) && rows.every((row, index) => row.order === index + 1 && row.status === "Completed" && row.exact && overlaps(family, row));
let failed = 0;
for (const family of families.filter(({ family }) => new RegExp(pattern).test(family))) {
  const known = saved.rows.filter((row) => row.family === family.family);
  if (known.length && !isWhole(family, known)) throw new Error(`${out} has only a part of "${family.family}". Use a new file.`);
  if (known.length) continue;
  for (let attempt = 1; ; attempt += 1) {
    const { status, stdout, stderr } = spawnSync(process.execPath, [fileURLToPath(new URL("job.mjs", import.meta.url)), cases, family.family],
      { encoding: "utf8", maxBuffer: 1 << 28, env: { SECONDS_LIMIT: "500", ...process.env, CHECKOUT: checkout, LANES: lanes } });
    const rows = stdout.trim().split("\n").filter(Boolean).map((line, index) => ({ family: family.family, order: index + 1, ...JSON.parse(line) }));
    if (status === 0 && isWhole(family, rows)) {
      // The build could have been replaced while the job ran.
      if (JSON.stringify(measured()) !== JSON.stringify(of)) throw new Error("the checkout, the cases or the harness changed during the run");
      saved.rows.push(...rows);
      writeFileSync(`${out}.new`, `{"of":${JSON.stringify(of)},"rows":[\n${saved.rows.map((row) => JSON.stringify(row)).join(",\n")}\n]}\n`);
      renameSync(`${out}.new`, out);
      for (const row of rows) console.log(`${lanes} lanes, ${family.family}, ${row.name}: ${(row.atOnce / 1e6).toFixed(1)} MB at once, ${(row.total / 1e6).toFixed(1)} MB at most, ${row.seconds} s`);
      break;
    }
    console.log(`rejected, attempt ${attempt}: ${family.family}: ${rows.length} of ${jobsOf(family)} jobs, ${rows.map((row) => `${row.status} ${row.message}${overlaps(family, row) ? "" : ` without two unpacks ${wanted(family)}`}`)} ${/^\w*Error.*$/m.exec(stderr)?.[0] ?? stderr.slice(-400)}`);
    if (attempt === 3) { failed += 1; break; }
  }
}
process.exit(failed ? 1 : 0);
