// Runs one job through the built Workers in local workerd and measures the memory of the isolate that unpacks it.
//
// The Workers under test are the bytes build-workers.sh wrote. A prelude module knows the memory of every WebAssembly
// instance and counts each JavaScript buffer that a storage call, a request, a response or a stream holds, so no peak
// falls between two samples. V8's own trace gives the size of the live JavaScript heap after each full collection.
// The prelude also says which unpacks ran at the same time and counts the requests to R2 and to the dictionary shards.
import childProcess from "node:child_process";
import { createHash, generateKeyPairSync, randomBytes, sign } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath, pathToFileURL } from "node:url";

// "Each isolate can consume up to 128 MB of memory, including the JavaScript heap and WebAssembly allocations."
// https://developers.cloudflare.com/workers/platform/limits/#memory
export const LIMIT = 128_000_000;

process.env.MINIFLARE_WORKERD_V8_FLAGS = ["--expose-gc", "--trace-gc", process.env.V8_FLAGS].filter(Boolean).join(" ");
const wrangler = process.env.WRANGLER;
if (!wrangler) throw new Error("set WRANGLER to the wrangler 4.169.0 executable");
const checkout = pathToFileURL(`${process.env.CHECKOUT ?? fileURLToPath(new URL("../../../../", import.meta.url))}/`);
const require = createRequire(await realpath(wrangler));
const { Miniflare, convertV4MiniflareOptions } = require("miniflare");
const { migrate } = await import(new URL("workers/control/tests/migrations.mjs", checkout));

const SEGMENT = 768 * 1024;
const TEAM = "fixture.cloudflareaccess.com";
const AUDIENCE = "fixture-audience";

const prelude = (readDelay, writeDelay) => `
const instances = [];
const Instance = WebAssembly.Instance;
WebAssembly.Instance = new Proxy(Instance, {
  construct(target, args) {
    const instance = new target(...args);
    if (instance.exports.memory) instances.push(new WeakRef(instance.exports.memory));
    return instance;
  },
});
const memories = () => instances.map((memory) => memory.deref()?.buffer.byteLength ?? 0);

/** The storage calls, requests and reads that run now, with the bytes that each one holds in JavaScript. */
const operations = new Set();
/** The chunk that each JavaScript stream passes on. A stream that was given up is collected. */
const chunks = new Map();
/** The Workflow steps that run now, all of this job, and what those of each kind read from R2. */
const steps = { open: new Set(), all: [], read: new Map() };
const running = (kind) => [...steps.open].filter((step) => step.kind === kind).length;
/** "download, 2 unpack" while a download step and two unpack steps run. */
const phase = () => [running("download") ? "download" : "", running("unpack") ? running("unpack") + " unpack" : ""].filter(Boolean).join(", ") || "other steps";
/** The moment that needed the most in each phase, and the one in which unpacks had the most bytes in upload calls. */
let phases = {}, uploads = { bytes: 0 }, calls = 0;
function note() {
  const wasm = memories().reduce((sum, bytes) => sum + bytes, 0);
  let transfers = 0, streams = 0, uploading = 0;
  for (const { op, by, bytes } of operations) {
    transfers += bytes;
    if (by.startsWith("direct") && (op === "uploadPart" || op === "put")) uploading += bytes;
  }
  for (const [stream, bytes] of chunks) stream.deref() ? streams += bytes : chunks.delete(stream);
  const need = wasm + transfers + streams, now = phase();
  for (const step of steps.open) step.need = Math.max(step.need, need);
  if (need <= (phases[now]?.need ?? 0) && uploading <= uploads.bytes) return;
  const moment = {
    at: Date.now(), need, wasm, memories: memories(), streams,
    steps: [...steps.open].map(({ name }) => name), operations: [...operations].map((operation) => ({ ...operation })),
  };
  if (need > (phases[now]?.need ?? 0)) phases[now] = moment;
  if (uploading > uploads.bytes) uploads = { bytes: uploading, ...moment };
}
const KINDS = [["download from", "download"], ["direct unpack", "unpack"], ["PAR2 verification", "check"]];
/** Follows each step. "unsaved" makes downloads look as if an older version had saved them, without checksums to rely on. */
export const watched = (step, unsaved) => ({
  do: (name, options, action) => step.do(name, options, async (context) => {
    // A step inside another one only saves its result again.
    const kind = name.includes("(saved by version") ? "saved" : KINDS.find(([start]) => name.startsWith(start))?.[1] ?? "other";
    const own = { name, kind, from: Date.now(), need: 0 }, before = requests.get("readBytes") ?? 0;
    if (kind !== "saved") { steps.open.add(own); steps.all.push(own); }
    note();
    try {
      const result = await action(context);
      if (unsaved) for (const { artifact } of result?.committed ?? []) delete artifact.crcs?.version;
      return result;
    } finally {
      note();
      steps.open.delete(own);
      Object.assign(own, { to: Date.now(), readBytes: (requests.get("readBytes") ?? 0) - before });
    }
  }),
});
/** Adds to a number in a map and forgets it at zero. */
function add(map, key, by) {
  const sum = (map.get(key) ?? 0) + by;
  if (sum) map.set(key, sum); else map.delete(key);
}
function begin(op, by, bytes) {
  if (bytes >= 1 << 20 || calls++ % 64 === 0) gc(); // V8 traces what is live now.
  const operation = { op, by, bytes };
  operations.add(operation);
  note();
  return operation;
}
function end(operation) { note(); operations.delete(operation); }

const queued = new WeakMap();
const controller = ReadableStreamDefaultController.prototype;
for (const name of ["enqueue", "close", "error"]) {
  const original = controller[name];
  controller[name] = function (chunk) {
    const stream = queued.get(this) ?? new WeakRef(this);
    queued.set(this, stream);
    note();
    chunks.delete(stream);
    if (name === "enqueue") {
      if (calls++ % 64 === 0) gc();
      chunks.set(stream, sizeOf(chunk));
      note();
    }
    return original.call(this, chunk);
  };
}

/** The last part of a staging scope says whose file it is: "d3" for the fourth download, "direct1" for the second unpack. */
const ownerOf = (key) => key.startsWith("_staging/") ? key.split("/")[1].split("-").pop() : "published";
const requests = new Map();
/** The unpacks that write a file now, and the parts that one unpack uploaded while another wrote a file too. */
const unpacks = { open: new Map(), shared: 0 };
const sizeOf = (value) => value instanceof ArrayBuffer || ArrayBuffer.isView(value) ? value.byteLength : 0;
/** Follows a storage call from start to end, with the bytes of its body unless that is a stream. */
function follows(owner, name, keyOf, bytesOf = () => 0, then) {
  const original = owner[name];
  owner[name] = async function (...args) {
    add(requests, name, 1);
    const by = keyOf.call(this, args);
    const unpack = by.startsWith("direct");
    if (unpack && name === "uploadPart" && unpacks.open.size > 1) unpacks.shared += 1;
    const operation = begin(name, by, bytesOf(args));
    if (args.some((value) => value instanceof ReadableStream)) operation.streamed = true;
    try {
      if (name === "get" && ${readDelay}) await scheduler.wait(${readDelay});
      const value = await original.apply(this, args);
      if (${writeDelay} && (name === "uploadPart" || name === "put")) await scheduler.wait(${writeDelay});
      if (unpack && name === "createMultipartUpload") add(unpacks.open, by, 1);
      if (unpack && (name === "complete" || name === "abort")) add(unpacks.open, by, -1);
      then?.(value);
      return value;
    } finally {
      end(operation);
    }
  };
}
/** Counts what the call takes until the call is over. */
function sends(owner, name, bytesOf) {
  const original = owner[name];
  owner[name] = function (...args) {
    const operation = begin(name, "", bytesOf(args));
    const sent = original.apply(this, args);
    Promise.resolve(sent).then(() => end(operation), () => end(operation));
    return sent;
  };
}
/** Counts what the call returns until Rust, which wakes a few microtasks later, has copied it. */
function receives(owner, name) {
  const original = owner[name];
  owner[name] = async function (...args) {
    const value = await original.apply(this, args);
    const operation = begin(name, "", sizeOf(value));
    (async () => {
      for (let turn = 0; turn < 20; turn += 1) await null;
      end(operation);
    })();
    return value;
  };
}

const bodies = new WeakMap();
const bodyOf = ([request]) => bodies.get(request) ?? 0;
globalThis.Request = new Proxy(Request, {
  construct(target, args) {
    const request = new target(...args);
    bodies.set(request, sizeOf(args[1]?.body));
    return request;
  },
});
receives(Response.prototype, "arrayBuffer");
receives(Request.prototype, "arrayBuffer");
sends(ReadableStreamBYOBReader.prototype, "read", ([view]) => view.buffer.byteLength);

class Fetcher {
  constructor(stub) { this.stub = stub; }
  send(request) { return this.stub.send(request); }
  probe() { return this.stub.probe(); }
}
sends(Fetcher.prototype, "send", bodyOf);
export const metered = (env) => Object.create(env, { EGRESS: { value: new Fetcher(env.EGRESS) } });

let ready;
async function prepare(env) {
  const bucket = Object.getPrototypeOf(env.STAGING);
  const upload = Object.getPrototypeOf(env.STAGING.resumeMultipartUpload("probe", "probe"));
  const shard = Object.getPrototypeOf(env.DICTIONARIES.get(env.DICTIONARIES.newUniqueId()));
  await env.STAGING.put("probe", "probe");
  receives(Object.getPrototypeOf(await env.STAGING.get("probe")), "arrayBuffer");
  await env.STAGING.delete("probe");
  const first = ([key]) => ownerOf(String(key)), own = function () { return ownerOf(this.key); }, second = ([, body]) => sizeOf(body);
  follows(bucket, "get", first, undefined, (object) => { if (object?.body) add(requests, "readBytes", object.range?.length ?? object.size); });
  follows(bucket, "put", first, second);
  for (const name of ["head", "createMultipartUpload"]) follows(bucket, name, first);
  follows(bucket, "list", () => "");
  follows(upload, "uploadPart", own, second);
  for (const name of ["complete", "abort"]) follows(upload, name, own);
  follows(shard, "fetch", () => "shards", bodyOf);
}
export async function meter(env) {
  await (ready ??= prepare(env));
  note();
  const measured = { phases, uploads, memories: memories(), requests: Object.fromEntries(requests), shared: unpacks.shared, steps: steps.all };
  phases = {};
  uploads = { bytes: 0 };
  steps.all = [];
  requests.clear();
  unpacks.shared = 0;
  return Response.json(measured);
}
`;
const entry = (unsaved) => `
import { meter, metered, watched } from "./prelude.mjs";
import worker, { DownloadPipeline as Pipeline } from "./entry.mjs";
export * from "./entry.mjs";
export class DownloadPipeline extends Pipeline {
  constructor(ctx, env) {
    super(ctx, env);
    Object.defineProperty(this, "env", { value: metered(env) });
  }
  run(event, step) { return super.run(event, watched(step, ${unsaved})); }
}
export default class extends worker {
  fetch(request) {
    if (new URL(request.url).pathname === "/__meter") return meter(this.env);
    return super.fetch(request);
  }
}
`;

async function modules(base, entry, build = "build") {
  const files = [["ESModule", `${build}/index.js`], ["CompiledWasm", `${build}/index_bg.wasm`]];
  if (entry) files.unshift(["ESModule", entry]);
  return Promise.all(files.map(async ([type, path]) => ({
    type, path: fileURLToPath(new URL(path, base)), contents: await readFile(new URL(path, base)),
  })));
}

/**
 * The live JavaScript heap after each full collection, which V8 reports as
 * "[<process>:<isolate>] 6201 ms: Mark-Compact 31.0 (45.0) -> 20.5 (40.0) MB, … testing". The simulated storage runs in
 * isolates of the same process. Only the Worker's isolate asks for collections, and V8 calls those "testing". V8 counts
 * its milliseconds from the start of the isolate, and the line that got here fastest says when that was.
 */
const heap = {
  isolate: "", start: Infinity, samples: [],
  take() {
    const samples = heap.samples.map(({ ms, live }) => ({ at: heap.start + ms, live }));
    heap.samples = [];
    return samples;
  },
};
const { spawn } = childProcess;
childProcess.spawn = (...args) => { // Miniflare drops every line that isn't a log of its own.
  const child = spawn(...args);
  createInterface({ input: child.stdout }).on("line", (line) => {
    const [, isolate, ms, live] = /^\[\d+:(\w+)\]\s+(\d+) ms: Mark-Compact.*? -> ([\d.]+) /.exec(line) ?? [];
    if (line.includes("testing")) heap.isolate = isolate;
    if (!isolate || isolate !== heap.isolate) return;
    heap.start = Math.min(heap.start, Date.now() - ms);
    heap.samples.push({ ms: Number(ms), live: live * (1 << 20) });
  });
  return child;
};

export class Site {
  static async open({ readDelay = 0, writeDelay = 0, unsaved = false } = {}) {
    process.chdir(fileURLToPath(checkout)); // workerd refuses modules outside the current folder.
    const control = new URL("workers/control/", checkout);
    const repair = new URL("workers/par2-repair/", checkout);
    const egress = new URL("workers/egress/", checkout);
    const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
    const kid = "fixture";
    const jwks = { keys: [{ ...publicKey.export({ format: "jwk" }), kid, alg: "RS256", use: "sig" }] };
    const now = Math.floor(Date.now() / 1000);
    const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64url");
    const message = `${encode({ alg: "RS256", kid })}.${encode({
      iss: `https://${TEAM}`, aud: [AUDIENCE], exp: now + 86_400, nbf: now - 1, email: "fixture@example.net", sub: "fixture",
    })}`;
    const site = new Site();
    site.key = randomBytes(24).toString("base64url");
    site.assertion = `${message}.${sign("RSA-SHA256", Buffer.from(message), privateKey).toString("base64url")}`;
    site.files = new Map();
    site.logs = [];
    site.objects = new Map();
    const virtual = (path, contents) => ({ type: "ESModule", path: fileURLToPath(new URL(path, control)), contents });
    site.mf = new Miniflare(convertV4MiniflareOptions({
      handleStructuredLogs: ({ message }) => { site.logs.push(message); },
      workers: [{
        name: "control", compatibilityDate: "2026-04-01",
        modules: [
          virtual("memory-entry.mjs", entry(unsaved)), virtual("prelude.mjs", prelude(readDelay, writeDelay)),
          ...await modules(control, "entry.mjs"), ...await modules(control, null, "archive-build"),
        ],
        bindings: {
          API_KEY: site.key, CONFIG_KEY: randomBytes(32).toString("base64"), APP_BASE_PATH: "/downloads",
          CF_ACCESS_TEAM_DOMAIN: `https://${TEAM}`, CF_ACCESS_AUD: AUDIENCE, CF_ACCESS_DEV_BYPASS: "true", BYOB_READS: "1",
          POLL_DIVISOR: "20", DOWNLOAD_LANES: process.env.LANES ?? "3",
        },
        d1Databases: { DB: "memory-db" }, r2Buckets: { STAGING: "staging", COMPLETED: "completed" },
        durableObjects: {
          QUEUE: { className: "QueueCoordinator", useSQLite: true },
          DICTIONARIES: { className: "DictionaryShard", useSQLite: true },
          LANES: { className: "DownloadLane", useSQLite: true },
          LAUNCHER: { className: "PipelineLauncher", useSQLite: true },
        },
        workflows: { PIPELINE: { name: "download", className: "DownloadPipeline" } },
        serviceBindings: {
          ARTICLES: (request) => site.articles(request), PAR2: "repair", EGRESS: { name: "egress", entrypoint: "Egress" },
        },
        outboundService: (request) => site.outbound(request, jwks),
      }, {
        name: "repair", compatibilityDate: "2026-04-01", modules: await modules(repair, null),
        r2Buckets: { STAGING: "staging", COMPLETED: "completed" },
      }, {
        name: "egress", compatibilityDate: "2026-04-01", modules: await modules(egress, "entry.mjs"),
        workerLoaders: { TRANSPORT: {} }, outboundService: (request) => site.outbound(request, jwks),
      }],
    }));
    await site.mf.ready;
    await migrate(await site.mf.getD1Database("DB", "control"), wrangler);
    await site.meter();
    return site;
  }

  async outbound(request, jwks) {
    const url = new URL(request.url);
    if (url.hostname === TEAM) return Response.json(jwks);
    if (url.hostname !== "objects.example.net") return new Response(null, { status: 404 });
    if (request.method === "POST" && url.searchParams.has("uploads")) {
      return new Response("<InitiateMultipartUploadResult><UploadId>fixture</UploadId></InitiateMultipartUploadResult>");
    }
    if (request.method === "PUT") {
      const parts = this.objects.get(url.pathname) ?? new Map();
      this.objects.set(url.pathname, parts); // Parts arrive at the same time, so all of them have to find this map.
      parts.set(Number(url.searchParams.get("partNumber")), Buffer.from(await request.arrayBuffer()));
      return new Response(null, { headers: { etag: '"fixture"' } });
    }
    if (request.method === "POST") {
      return new Response("<CompleteMultipartUploadResult><ETag>fixture</ETag></CompleteMultipartUploadResult>");
    }
    return new Response(null, { status: request.method === "DELETE" ? 204 : 404 });
  }

  async articles(request) {
    const { ids, stat } = await request.json();
    const segments = ids.map((id) => {
      const [, file, index] = /^<(.*)-(\d+)>$/.exec(id);
      const { name, data, segment } = this.files.get(file);
      const offset = Number(index) * segment;
      return { name, offset, size: data.length, body: data.subarray(offset, offset + segment) };
    });
    const wire = segments.reduce((sum, { body }) => sum + body.length, 0);
    const header = Buffer.from(JSON.stringify(stat ? {
      articles: ids.map(() => null), present: ids.map((_, index) => index), wire_bytes: 0, wire_ms: 1, errors: [],
    } : {
      articles: segments.map(({ name, offset, size, body }) => ({ name, offset, size, bytes: body.length })),
      wire_bytes: wire, wire_ms: 1, errors: [],
    }));
    const length = Buffer.alloc(4);
    length.writeUInt32LE(header.length);
    return new Response(Buffer.concat([length, header, ...stat ? [] : segments.map(({ body }) => body)]));
  }

  async api(path, options = {}) {
    const response = await this.mf.dispatchFetch(`http://localhost${path}`, {
      ...options, headers: { "Cf-Access-Jwt-Assertion": this.assertion, "X-API-Key": this.key, ...options.headers },
    });
    const text = await response.text();
    if (response.status !== 200) throw new Error(`${path}: ${response.status} ${text.slice(0, 400)}`);
    return JSON.parse(text);
  }

  async configure({ output = {}, s3, slow } = {}) {
    const destination = s3 ? { kind: "s3", external: {
      endpoint: "https://objects.example.net", bucket: "fixture", region: "auto", access_key: "fixture", secret_key: "fixture",
    } } : { kind: "r2" };
    const server = { host: "news.example.net", port: 563, tier: 0, connections: 4, transport: { mode: "direct_tls" },
      login: { username: "fixture", password: "fixture" } };
    const backup = { ...server, host: "backup.example.net", tier: 1, bytes_per_second: 65_536 };
    await this.api("/api/settings", { method: "PUT", body: JSON.stringify({
      servers: slow ? [server, backup] : [server],
      destination, completed_path: "/completed", categories: ["tv"],
    }) });
    if (Object.keys(output).length) {
      const settings = await this.api("/api/settings");
      settings.output = { ...settings.output, ...output };
      await this.api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
    }
  }

  /** `long` adds small files in 35,000 articles, so the job file nears the 2 MiB that the API accepts. */
  async submit(name, files, long) {
    const prefix = randomBytes(6).toString("hex");
    const sent = files.map((file) => ({ ...file, segment: SEGMENT }));
    if (long) for (let part = 0; part < 50; part += 1) sent.push({ name: `notes${part}.bin`, data: Buffer.alloc(700 * 9), segment: 9 });
    this.notes = sent.slice(files.length);
    const listed = sent.map(({ name, data, segment }, index) => {
      const id = `${index < files.length ? prefix : prefix.slice(0, 4)}-${index}`;
      this.files.set(id, { name, data, segment });
      const count = Math.max(1, Math.ceil(data.length / segment));
      const segments = Array.from({ length: count }, (_, part) =>
        `<segment bytes="${Math.min(segment, data.length - part * segment)}" number="${part + 1}">${id}-${part}</segment>`);
      return `<file poster="fixture" date="1" subject='"${name}" yEnc (1/${count})'><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file>`;
    });
    const form = new FormData();
    form.set("name", new File([`<nzb>${listed.join("")}</nzb>`], `${name}.nzb`, { type: "application/x-nzb" }));
    const upload = new Request("https://fixture/", { method: "POST", body: form });
    const query = new URLSearchParams({ mode: "addfile", cat: "tv", priority: "0", pp: "3", apikey: this.key, output: "json" });
    const result = await this.api(`/api?${query}`, {
      method: "POST", body: await upload.arrayBuffer(), headers: { "Content-Type": upload.headers.get("content-type") },
    });
    return result.nzo_ids[0];
  }

  async finished(id, seconds = 600) {
    for (let tries = 0; tries < seconds * 4; tries += 1) {
      const { history } = await this.api(`/api?mode=history&apikey=${this.key}&output=json`);
      const job = history.slots.find(({ nzo_id }) => nzo_id === id);
      if (job) return job;
      await sleep(250);
    }
    return { status: "Timed out", fail_message: `no history row after ${seconds} s` };
  }

  async meter() {
    const response = await this.mf.dispatchFetch("http://localhost/__meter");
    if (response.status !== 200) throw new Error(`meter: ${await response.text()}`);
    return response.json();
  }

  /**
   * What a job left for its user, as a path below its output folder and a SHA-256, and what the Worker keeps for itself.
   * Fails when the bucket and the records of the job name other files.
   */
  async left(id) {
    const db = await this.mf.getD1Database("DB", "control");
    // Workers from before migration 0031 have no column `folder`. They keep the folder in output_prefix.
    const job = await db.prepare("SELECT * FROM jobs WHERE id = ?").bind(id).first();
    const folder = job.folder ?? job.output_prefix;
    const { results } = await db.prepare("SELECT object_key FROM completed_objects WHERE job_id = ?1 UNION SELECT object_key FROM final_objects WHERE job_id = ?1").bind(id).all();
    const found = new Map(), internal = [];
    const bucket = await this.mf.getR2Bucket("COMPLETED", "control");
    for (let page = { truncated: true }; page.truncated;) {
      page = await bucket.list({ cursor: page.cursor, limit: 100 }); // Local R2 fails on a larger page of long keys.
      for (const { key } of page.objects) {
        if (key.startsWith("_indexes/")) internal.push(key.replace(id, "<job>"));
        else if (key.includes(id)) found.set(key, async () => (await bucket.get(key)).body);
      }
    }
    for (const [key, parts] of this.objects) found.set(key.slice("/fixture/".length), async () => [...parts].sort(([a], [b]) => a - b).map(([, data]) => data));
    this.objects.clear();
    const outputs = {};
    for (const [key, open] of found) {
      if (!folder || !key.startsWith(`${folder}/`)) throw new Error(`${key} is outside the output folder ${folder}`);
      const hash = createHash("sha256");
      for await (const chunk of await open()) hash.update(chunk);
      outputs[key.slice(folder.length + 1)] = hash.digest("hex");
    }
    const recorded = results.map(({ object_key: key }) => key).sort(), stored = [...found.keys()].sort();
    if (JSON.stringify(recorded) !== JSON.stringify(stored)) {
      throw new Error(`${stored.length} files are stored and ${recorded.length} are recorded, such as ${stored[0]} and ${recorded[0]}`);
    }
    return { outputs, internal, folder: folder?.replace(id, "<job>") };
  }

  /**
   * Runs one job. All times are milliseconds since it was sent. `need` is the most WebAssembly memory and JavaScript
   * buffers at one moment. `phases` has the moment of the peak in each phase, with what ran then and the live heap of the
   * collection nearest to it. `heap` is the most the heap held, which can be at another time. `total` adds the two most,
   * so it is a bound that no moment has to reach.
   */
  async measure(name, files, limit, long) {
    const before = this.logs.length;
    await this.meter();
    heap.take();
    const started = Date.now();
    const id = await this.submit(name, files, long);
    const job = await this.finished(id, limit);
    const took = Date.now() - started;
    const { phases, uploads, steps, ...measured } = await this.meter();
    const samples = heap.take();
    const since = (time) => Math.round(time - started);
    const moment = ({ at, ...rest }) => {
      const near = samples.reduce((best, sample) => Math.abs(sample.at - at) < Math.abs(best.at - at) ? sample : best, { at: -Infinity, live: 0 });
      return { at: since(at), ...rest, heap: near.live, heapAt: since(near.at) };
    };
    const moments = Object.fromEntries(Object.entries(phases).map(([phase, peak]) => [phase, moment(peak)]));
    const peak = Object.values(moments).reduce((most, one) => one.need > most.need ? one : most);
    const most = samples.reduce((most, sample) => sample.live > most.live ? sample : most, { at: started, live: 0 });
    return {
      name, status: job.status, message: job.fail_message ?? "", stages: (job.stage_log ?? []).map(({ name }) => name),
      seconds: Number((took / 1000).toFixed(1)), need: peak.need, wasm: peak.wasm, atOnce: peak.need + peak.heap,
      heap: most.live, heapAt: since(most.at), total: peak.need + most.live, phases: moments, uploads: uploads.bytes ? moment(uploads) : { bytes: 0 },
      ...measured, steps: steps.map(({ from, to, ...step }) => ({ ...step, from: since(from), to: since(to) })),
      ...await this.left(id), logs: this.logs.slice(before),
    };
  }

  close() { return this.mf.dispose(); }
}
