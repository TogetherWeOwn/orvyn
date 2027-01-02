// usage: node compare.mjs <cases.json> <before.json> <after.json> [<before.json> <after.json>]
// Reads pairs of results of matrix.mjs, one pair for each number of lanes. Prints a table with a row per job, and one
// with the moments in which two archives unpacked at once. Fails when a result misses a family, when the two sides ran
// other cases, scripts or settings, when an input or an output differs, or when a job of `after` can need 128 MB or more.
import { readFileSync } from "node:fs";
import { jobsOf } from "./cases.mjs";
import { casesOf } from "./revision.mjs";

const LIMIT = 128_000_000;
const [cases, ...paths] = process.argv.slice(2);
const { families } = JSON.parse(readFileSync(cases, "utf8"));
const results = paths.map((path) => JSON.parse(readFileSync(path, "utf8")));
const pairs = Array.from({ length: results.length / 2 }, (_, index) => results.slice(2 * index, 2 * index + 2));
const problems = [];
for (const [before, after] of pairs) {
  for (const key of ["cases", "harness", "lanes", "v8", "output", "writeDelay", "wrangler"]) if (before.of[key] !== after.of[key]) problems.push(`the two sides differ in ${key}`);
  if (before.of.cases !== casesOf(cases)) problems.push(`${before.of.lanes} lanes: measured with other cases`);
}
const count = ({ of }) => `${of.lanes} lane${of.lanes === 1 ? "" : "s"}`;
const jobs = families.flatMap((family) => Array.from({ length: jobsOf(family) }, (_, index) => {
  const order = index + 1;
  const rows = pairs.map((pair) => pair.map((result) => {
    const row = result.rows.find((row) => row.family === family.family && row.order === order);
    if (!row) problems.push(`${family.family}, job ${order}: missing for ${result.of.commit.slice(0, 8)} with ${count(result)}`);
    return row;
  }));
  for (const [before, after] of rows) {
    if (before && after && (before.input !== after.input || before.outputs.sha256 !== after.outputs.sha256)) problems.push(`${family.family}, job ${order}: other input or outputs`);
    if (after?.total >= LIMIT) problems.push(`${family.family}, job ${order}: up to ${after.total} bytes`);
  }
  return { family: family.family, order, rows };
}));
const mb = (bytes) => (bytes / 1e6).toFixed(1);
const marked = (bytes) => bytes >= LIMIT ? `**${mb(bytes)}**` : mb(bytes);
const writes = ({ requests: { put = 0, createMultipartUpload = 0, uploadPart = 0, complete = 0, list = 0 } }) => put + createMultipartUpload + uploadPart + complete + list;
const reads = ({ requests: { get = 0, head = 0 } }) => get + head;
console.log(`| Job | Archive | ${pairs.map(([result]) => `Before, ${count(result)} | After, ${count(result)}`).join(" | ")} | R2 writes | R2 reads | MB read from R2 |`);
console.log(`|${"---|".repeat(5 + 2 * pairs.length)}`);
for (const { family, order, rows } of jobs) {
  const [before, after] = rows[0];
  const change = (of) => before && after ? `${of(before)} → ${of(after)}` : "";
  const cells = rows.flatMap((pair) => pair.map((row) => row ? marked(row.total) : ""));
  console.log(`| ${order === 1 ? family : ""} | ${order}. ${(before ?? after)?.name.split(".").pop().toUpperCase()} | ${cells.join(" | ")} | ${change(writes)} | ${change(reads)} | ${change(({ requests }) => Math.round((requests.readBytes ?? 0) / 1e6))} |`);
}
/** One moment, as "WebAssembly + buffers of unpack uploads + other buffers + heap". */
const parts = ({ need, wasm, operations, heap }) => {
  const uploads = operations.filter(({ op, by }) => op === "uploadPart" && by.startsWith("direct")).reduce((sum, { bytes }) => sum + bytes, 0);
  return `${marked(need + heap)} = ${mb(wasm)} + ${mb(uploads)} + ${mb(need - wasm - uploads)} + ${mb(heap)}`;
};
console.log("\n| Job | Lanes | Two archives unpack | Before | After |\n|---|---|---|---|---|");
for (const { family, rows } of jobs) for (const [index, pair] of rows.entries()) {
  for (const [phase, when] of [["download, 2 unpack", "during the download"], ["2 unpack", "after the download"]]) {
    if (pair.some((row) => row?.phases[phase])) {
      console.log(`| ${family} | ${pairs[index][0].of.lanes} | ${when} | ${pair.map((row) => row?.phases[phase] ? parts(row.phases[phase]) : "").join(" | ")} |`);
    }
  }
}
for (const problem of problems) console.error(problem);
process.exit(problems.length ? 1 : 0);
