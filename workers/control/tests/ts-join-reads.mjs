// Generate signed inputs and a Workflow adapter for isolated Workers deployments.
// Usage: node ts-join-reads.mjs <fixture-directory>
// Compare receipts: node ts-join-reads.mjs <fixture-directory> <main.json> <candidate.json>
import assert from "node:assert/strict";
import { createHash, generateKeyPairSync, sign, verify } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

const packetBytes = 188;
const packetsPerPart = 4096;
const maxRangeBytes = 16 * 1024 * 1024;
const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");

function transportPart(part, packets = packetsPerPart) {
  const bytes = Buffer.alloc(packets * packetBytes, part);
  for (let offset = 0; offset < bytes.length; offset += packetBytes) {
    bytes[offset] = 0x47;
  }
  return bytes;
}

function cases() {
  const parts = Array.from({ length: 16 }, (_, part) => [
    `video.part${String(part + 1).padStart(3, "0")}.ts`, transportPart(part + 1),
  ]);
  const malformed = parts.slice();
  const [lastName, lastBytes] = malformed.at(-1);
  const damaged = Buffer.from(lastBytes);
  damaged[packetBytes] = 0; // The second sync byte of the last part.
  malformed[malformed.length - 1] = [lastName, damaged];
  const generic = [["joined.bin.001", Buffer.from("begin ")], ["joined.bin.002", Buffer.from("end")]];
  const spanning = [
    ["large.01.ts", transportPart(1, Math.floor(maxRangeBytes / packetBytes) + 1)],
    ["large.02.ts", transportPart(2, 1)],
  ];
  return [
    ["valid", parts, "video.ts", "completed"],
    ["malformed", malformed, null, "failed"],
    ["cancel", parts, null, "deleted"],
    ["generic", generic, "joined.bin", "completed"],
    ["gap", [generic[0], ["joined.bin.003", generic[1][1]]], null, "failed"],
    ["collision", [...generic, ["JOINED.BIN", Buffer.from("existing")]], null, "failed"],
    ["spanning", spanning, "large.ts", "completed"],
  ];
}

// Serialized into the test site's entry module. Every intercepted operation
// delegates to real R2. Only the cancellation case waits after opening an upload.
function fixtureWorkflow(WorkflowEntrypoint) {
  return class extends WorkflowEntrypoint {
    async run(event, step) {
      const { PipelineRunner } = await import("./archive-build/index.js");
      const job = event.payload;
      const bucket = this.env.STAGING;
      const db = this.env.DB;
      let trace;
      const staging = new Proxy(bucket, {
        get(target, property) {
          if (property === "get") {
            return async (key, options) => {
              const range = options?.range;
              if (trace && range) {
                trace.ranges.push({ key, offset: range.offset, length: range.length });
                if (trace.hold && trace.uploads.length > 0) {
                  await scheduler.wait(20_000);
                }
              }
              return target.get(key, options);
            };
          }
          if (property === "createMultipartUpload") {
            return async (key, options) => {
              const upload = await target.createMultipartUpload(key, options);
              trace?.uploads.push(key);
              return upload;
            };
          }
          const value = Reflect.get(target, property, target);
          return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
        },
      });
      const env = Object.assign(Object.create(this.env), { STAGING: staging });
      const observedStep = {
        do(name, options, action) {
          if (name !== "join numbered files") {
            return step.do(name, options, action);
          }
          return step.do(name, options, async () => {
            const row = await db.prepare("SELECT name FROM jobs WHERE id = ?").bind(job).first();
            trace = { hold: /-cancel(?:\.nzb)?$/i.test(row.name), ranges: [], uploads: [] };
            try {
              return await action();
            } finally {
              const { ranges, uploads } = trace;
              trace = undefined;
              await db.prepare("INSERT INTO ts_join_fixture (job_id, ranges, uploads) VALUES (?, ?, ?)")
                .bind(job, JSON.stringify(ranges), JSON.stringify(uploads)).run();
            }
          });
        },
      };
      return new PipelineRunner().run(job, env, observedStep);
    }
  };
}

async function checkReceipts(directory, baselinePath, candidatePath) {
  const manifest = await readFile(join(directory, "manifest.json"));
  const signature = await readFile(join(directory, "manifest.sig"));
  const publicKey = await readFile(join(directory, "manifest.pub.pem"));
  assert.ok(verify(null, manifest, publicKey, signature));
  const fixture = JSON.parse(manifest);
  assert.deepEqual(
    [fixture.packetBytes, fixture.packetsPerPart, fixture.maxRangeBytes],
    [packetBytes, packetsPerPart, maxRangeBytes],
  );
  const receipts = await Promise.all([baselinePath, candidatePath].map(async (path) =>
    JSON.parse(await readFile(path)),
  ));
  for (const receipt of receipts) {
    assert.ok(receipt.ok, JSON.stringify(receipt.failure));
    assert.deepEqual(receipt.cleanup_errors, []);
  }
  for (const { label, state, manifestSha256 } of fixture.cases) {
    const expected = await readFile(join(directory, label, "expected.json"));
    assert.equal(digest(expected), manifestSha256);
    const { files, members } = JSON.parse(expected);
    for (const [site, receipt] of receipts.entries()) {
      const baseline = site === 0;
      const job = receipt.jobs[label];
      assert.equal(job.state, state, label);
      assert.deepEqual(job.cleanup, {}, label);
      assert.deepEqual(job.readback ?? [], members, label);
      if (state !== "completed") {
        assert.deepEqual(job.beforeRemoval, {
          joinedObjects: 0, openJoinUploads: 0, publishedObjects: 0,
        }, label);
      }

      const transport = ["valid", "malformed", "spanning"].includes(label);
      const prefixes = baseline && transport
        ? files.map(({ bytes }) => [0, Math.min(bytes, 2 * packetBytes)])
        : [];
      const payload = state === "completed" || (!baseline && label === "malformed")
        ? files.flatMap(({ bytes }) => Array.from({ length: Math.ceil(bytes / maxRangeBytes) },
          (_, part) => [part * maxRangeBytes, Math.min(bytes - part * maxRangeBytes, maxRangeBytes)]))
        : [];
      assert.ok(job.join.length > 0, label);
      for (const { ranges, uploads } of job.join) {
        assert.ok(ranges.every(({ length }) => length > 0 && length <= maxRangeBytes), label);
        if (label === "cancel") {
          assert.equal(job.openUploadsBeforeCancellation, 1);
          assert.equal(uploads.length, 1);
          continue;
        }
        assert.deepEqual(ranges.map(({ offset, length }) => [offset, length]), [...prefixes, ...payload], label);
        assert.equal(uploads.length, Number(payload.length > 0), label);
        if (transport && label !== "spanning") {
          const uniqueKeys = new Set(ranges.map(({ key }) => key));
          assert.equal(uniqueKeys.size, files.length, label);
        }
      }
      if (label === "valid") assert.equal(job.join.length, 1, label);
    }
  }
  const [main, candidate] = receipts.map((receipt) => receipt.jobs.valid);
  console.log(JSON.stringify({
    rangeGets: { main: main.join[0].ranges.length, candidate: candidate.join[0].ranges.length },
    sha256: candidate.readback[0].sha256,
  }));
}

const [directory, baselinePath, candidatePath] = process.argv.slice(2);
if (!directory) throw new Error("Pass an output directory for the signed fixture");
if (baselinePath || candidatePath) {
  if (!baselinePath || !candidatePath) throw new Error("Pass both site receipt paths");
  await checkReceipts(directory, baselinePath, candidatePath);
  process.exit(0);
}
await mkdir(directory, { recursive: true });

const entries = [];
for (const [label, files, output, state] of cases()) {
  const path = join(directory, label);
  await mkdir(path);
  for (const [name, bytes] of files) await writeFile(join(path, name), bytes);
  const member = output && Buffer.concat(files.map(([, bytes]) => bytes));
  const manifest = JSON.stringify({
    case: label,
    files: files.map(([name, bytes]) => ({ name, bytes: bytes.length, sha256: digest(bytes) })),
    members: output ? [{ path: output, bytes: member.length, sha256: digest(member) }] : [],
  });
  await writeFile(join(path, "expected.json"), manifest);
  entries.push({ label, state, manifestSha256: digest(manifest) });
}
const manifest = Buffer.from(JSON.stringify({ packetBytes, packetsPerPart, maxRangeBytes, cases: entries }));
const { privateKey, publicKey } = generateKeyPairSync("ed25519");
const signature = sign(null, manifest, privateKey);
if (!verify(null, manifest, publicKey, signature)) throw new Error("Fixture signature did not verify");
await writeFile(join(directory, "manifest.json"), manifest);
await writeFile(join(directory, "manifest.sig"), signature);
await writeFile(join(directory, "manifest.pub.pem"), publicKey.export({ type: "spki", format: "pem" }));
await writeFile(join(directory, "fixture-entry.mjs"), `
import { WorkflowEntrypoint } from "cloudflare:workers";
export { default } from "./entry.mjs";
export { ArchiveIntake, DictionaryShard, DownloadLane, PipelineLauncher, QueueCoordinator } from "./entry.mjs";
const fixtureWorkflow = ${fixtureWorkflow.toString()};
export const DownloadPipeline = fixtureWorkflow(WorkflowEntrypoint);
`);
