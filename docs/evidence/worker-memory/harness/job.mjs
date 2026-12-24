// usage: WRANGLER=<path> node job.mjs <archive> [<volume> ...]
//        WRANGLER=<path> node job.mjs <result.json> [<family>]
// The first form runs one job in a fresh isolate. The second builds the archives of a fuzz.mjs result, by default the
// ones it ran in one isolate, and runs one job after another in one isolate. Prints one JSON line per job. Fails when an
// output isn't exactly what an archive was built from.
// CHECKOUT      the checkout whose built Workers run, by default this one
// SECONDS_LIMIT how long a job may take, 50 by default
// LANES         the number of download lanes, 3 by default as deployed; workerd runs them all in this isolate
// WRITE_DELAY   the writeDelay of a family without its own, 0 by default
// OUTPUT        output settings as JSON, by default with TAR unpacking switched on
// V8_FLAGS      --wasm-max-mem-pages=<n> makes V8 refuse to grow a WebAssembly memory past n pages of 64 KiB
// A family can have these settings:
// s3         the outputs go to S3 instead of R2
// long       the job file nears the 2 MiB that the API accepts
// together   one job sends the volumes of all archives in turn, and two archives may unpack at once
// overlap    when two archives have to unpack at once, "during the download" or "after the download". matrix.mjs
//            rejects a run without it. It can name one for each number of lanes. A single lane is so slow that the
//            first archive is done before the last download ends.
// readDelay  how many milliseconds R2 takes to answer a read. Local R2 answers at once, so one archive is often done
//            before the other one starts.
// writeDelay how many milliseconds R2 takes to confirm a write after its last byte. What a write holds in memory stays
//            there until then. WRITE_DELAY sets it for families without their own.
// slow       a backup server with a low speed limit, which no article needs. Any limit makes the download take one file
//            at a time, and a low one makes it collect each part before it goes to R2.
// sfv        "saved" adds an SFV file with the checksum of every volume. "read" also drops the checksums that the
//            download saved, as an older version did, so the check has to read every volume.
import { scope } from "./bounds.mjs";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { basename } from "node:path";
import { crc32 } from "node:zlib";
import { build, contents, sizeOf, slice } from "./build.mjs";
import { archivesOf } from "./cases.mjs";
import { LIMIT, Site } from "./site.mjs";

const EXTENSION = { sevenZip: "7z", rar4: "rar", rar5: "rar", zip: "zip", tar: "tar" };
/** A row names every output of a job that has at most this many. The hash covers the paths and hashes of all of them. */
const LISTED = 60;
const sha256 = (data) => createHash("sha256").update(data).digest("hex");

function archive(plan, index) {
  const volumes = build({ ...plan, archive: index }).map((volume) => Buffer.from(slice(volume, 0, sizeOf(volume))));
  const last = EXTENSION[plan.format];
  const extension = (part) => volumes.length === 1 ? last : plan.format === "zip" ? ["z01", "zip"][part] : `part${part + 1}.${last}`;
  const name = `archive${index}`;
  // The Worker unpacks each archive into a folder of its own name.
  const expected = contents({ ...plan, archive: index }).map(([path, hash]) => [`${name}/${path}`, hash]);
  return { files: volumes.map((data, part) => ({ name: `${name}.${extension(part)}`, data })), expected };
}
function together(jobs, sfv) {
  const volumes = Math.max(...jobs.map(({ files }) => files.length));
  const files = Array.from({ length: volumes }, (_, volume) => jobs.flatMap(({ files }) => files[volume] ?? [])).flat();
  const listed = files.map(({ name, data }) => `${name} ${crc32(data).toString(16).padStart(8, "0")}\n`).join("");
  if (sfv) files.push({ name: "archives.sfv", data: Buffer.from(listed) });
  return { files, expected: jobs.flatMap(({ expected }) => expected) };
}

const paths = process.argv.slice(2);
const planned = async ([path, name]) => {
  const result = JSON.parse(await readFile(path));
  const family = name ? result.families.find(({ family }) => family === name) : { best: result.everything };
  const jobs = archivesOf(family).map(archive);
  return { ...family, jobs: family.together ? [together(jobs, family.sfv)] : jobs };
};
const { jobs, ...settings } = paths[0].endsWith(".json")
  ? await planned(paths)
  : { jobs: [{ files: await Promise.all(paths.map(async (path) => ({ name: basename(path), data: await readFile(path) }))) }] };
const { readDelay = 0, writeDelay = Number(process.env.WRITE_DELAY ?? 0) } = settings;
const site = await Site.open({ readDelay, writeDelay, unsaved: settings.sfv === "read" });
try {
  await site.configure({ s3: settings.s3, slow: settings.slow, output: {
    unpack_tar: true, ...settings.together && { direct_unpack_concurrency: 2 }, ...JSON.parse(process.env.OUTPUT ?? "{}"),
  } });
  for (const { files, expected } of jobs) {
    const { logs, outputs, ...row } = await site.measure(files[0].name, files, Number(process.env.SECONDS_LIMIT ?? 50), settings.long);
    row.over = row.total > LIMIT;
    Object.assign(row, { readDelay, writeDelay });
    row.input = sha256(files.map(({ data }) => sha256(data)).join());
    const found = Object.entries(outputs).sort(([a], [b]) => a < b ? -1 : 1);
    row.outputs = { files: found.length, sha256: sha256(JSON.stringify(found)) };
    if (found.length <= LISTED) row.outputs.paths = Object.fromEntries(found);
    if (process.env.LOGS) row.logs = logs;
    if (row.status === "Timed out") throw new Error(`${row.name}: ${row.message}`);
    if (expected && row.status === "Completed") {
      // Files that are no archive are published as they were sent.
      const plain = [...files.filter(({ name }) => name.endsWith(".sfv")), ...settings.long ? site.notes : []].map(({ name, data }) => [name, sha256(data)]);
      const wanted = [...expected, ...plain].sort(([a], [b]) => a < b ? -1 : 1);
      row.exact = JSON.stringify(wanted) === JSON.stringify(found);
      if (!row.exact) {
        const wrong = wanted.find(([path, hash]) => outputs[path] !== hash);
        throw new Error(`${row.name}: ${found.length} outputs differ from the ${wanted.length} files that were packed, first ${wrong?.[0].slice(0, 200)}, found ${found[0]?.[0].slice(0, 200)}`);
      }
    }
    console.log(JSON.stringify(row));
  }
} finally {
  await site.close();
}
const { peak, killed } = scope();
console.error(`the run itself held at most ${Math.round(peak / 1e6)} MB, ${killed} processes killed`);
process.exit(killed ? 1 : 0);
