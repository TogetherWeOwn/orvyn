// Generate signed inputs and a Workflow adapter for isolated Workers deployments.
// Usage: node ts-join-reads.mjs <fixture-directory>
import { createHash, generateKeyPairSync, sign, verify } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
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

const [directory] = process.argv.slice(2);
if (!directory) throw new Error("Pass an output directory for the signed fixture");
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
