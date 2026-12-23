// usage: WRANGLER=<path> node job.mjs <archive> [<volume> ...]
//        WRANGLER=<path> node job.mjs <result.json> [<family>]
// The first form runs one job in a fresh isolate. The second builds the archives of a fuzz.mjs result, by default the
// ones it ran in one isolate, and runs one job after another in one isolate. Prints one JSON line per job.
// CHECKOUT      the checkout whose built Workers run, by default this one
// SECONDS_LIMIT how long a job may take, 50 by default
// LANES         the number of download lanes, 3 by default as deployed; workerd runs them all in this isolate
// OUTPUT        output settings as JSON, by default with TAR unpacking switched on
// A family with "together" sends the volumes of all its archives in turn in one job and lets two archives unpack at once.
// V8_FLAGS      --wasm-max-mem-pages=<n> makes V8 refuse to grow a WebAssembly memory past n pages of 64 KiB
import { scope } from "./bounds.mjs";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { basename } from "node:path";
import { build, sizeOf, slice, unpack } from "./build.mjs";
import { LIMIT, Site } from "./site.mjs";

const EXTENSION = { sevenZip: "7z", rar4: "rar", rar5: "rar", zip: "zip", tar: "tar" };

function archive({ route, ...plan }, index) {
  const volumes = build(plan).map((volume) => Buffer.from(slice(volume, 0, sizeOf(volume))));
  const last = EXTENSION[plan.format];
  const extension = (part) => volumes.length === 1 ? last : plan.format === "zip" ? ["z01", "zip"][part] : `part${part + 1}.${last}`;
  return volumes.map((data, part) => ({ name: `archive${index}.${extension(part)}`, data }));
}

const paths = process.argv.slice(2);
const planned = async ([path, name]) => {
  const { families, everything } = JSON.parse(await readFile(path));
  const { best = everything, s3, long, together } = name ? families.find(({ family }) => family === name) : {};
  const jobs = unpack(best.plan).filter(({ route }) => route !== "intake").map(archive);
  const volumes = Math.max(...jobs.map((files) => files.length));
  const mixed = Array.from({ length: volumes }, (_, volume) => jobs.flatMap((files) => files[volume] ?? [])).flat();
  return { s3, long, together, jobs: together ? [mixed] : jobs };
};
const { s3, long, together, jobs } = paths[0].endsWith(".json")
  ? await planned(paths)
  : { jobs: [await Promise.all(paths.map(async (path) => ({ name: basename(path), data: await readFile(path) })))] };
const site = await Site.open();
try {
  await site.configure({ s3, output: {
    unpack_tar: true, ...together && { direct_unpack_concurrency: 2 }, ...JSON.parse(process.env.OUTPUT ?? "{}"),
  } });
  for (const files of jobs) {
    const { logs, ...row } = await site.measure(files[0].name, files, Number(process.env.SECONDS_LIMIT ?? 50), long);
    row.over = row.total > LIMIT;
    row.input = createHash("sha256").update(files[0].data).digest("hex").slice(0, 12);
    const outputs = Object.entries(row.outputs);
    if (outputs.length > 4) row.outputs = `${outputs.length} files, ${createHash("sha256").update(JSON.stringify(outputs.sort())).digest("hex").slice(0, 8)}`;
    if (process.env.LOGS) row.logs = logs;
    if (row.status === "Timed out") throw new Error(`${row.name}: ${row.message}`);
    console.log(JSON.stringify(row));
  }
} finally {
  await site.close();
}
const { peak, killed } = scope();
console.error(`the run itself held at most ${Math.round(peak / 1e6)} MB, ${killed} processes killed`);
process.exit(killed ? 1 : 0);
