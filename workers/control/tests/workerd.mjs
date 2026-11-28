// Run after building both Rust Workers with worker-build 0.9 and +simd128:
// npx --yes --package=wrangler@4.169.0 -- sh -c 'node workers/control/tests/workerd.mjs "$(command -v wrangler)"'
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(process.argv[2]))("miniflare");
const root = new URL("../", import.meta.url);
const repair = new URL("../../par2-repair/", import.meta.url);
const fixture = new URL("../../../crates/", import.meta.url);
const read = (base, path) => readFile(new URL(path, base));

async function modules(base, entry) {
  const files = [
    ["ESModule", "build/index.js"],
    ["CompiledWasm", "build/index_bg.wasm"],
  ];
  if (entry !== "build/index.js") files.unshift(["ESModule", entry]);
  return Promise.all(files.map(async ([type, path]) => ({
    type, path: fileURLToPath(new URL(path, base)), contents: await read(base, path),
  })));
}

const empty = Buffer.from("plain fixture");
const parts = new Map([
  ["<alpha>", ["alpha.bin", Buffer.from("12345678XXXXXXXxZ")]],
  ["<par2>", ["set.par2", await read(fixture, "par2/fixtures/set.par2")]],
  ["<recovery>", ["set.vol1+3.par2", await read(fixture, "par2/fixtures/set.vol1+3.par2")]],
  ["<zip>", ["encrypted.zip", await read(fixture, "unpack/fixtures/encrypted.zip")]],
  ["<plain>", ["plain.txt", empty]],
]);

function index(ids, password = "") {
  return `<nzb><head>${password}</head>${ids.map((id) => {
    const part = parts.get(`<${id}>`);
    const name = part?.[0] ?? "beta.bin";
    return `<file poster="fixture" date="1" subject='"${name}" yEnc'><groups><group>alt.test</group></groups><segments><segment bytes="${part?.[1].length ?? 11}" number="1">${id}</segment></segments></file>`;
  }).join("")}</nzb>`;
}

async function articles(request) {
  const { ids } = await request.json();
  const segments = ids.map((id) => parts.get(id));
  const payloads = segments.flatMap((part) => part ? [part[1]] : []);
  const header = Buffer.from(JSON.stringify({
    articles: segments.map((part) => part ? {
      name: part[0], offset: 0, size: part[1].length, bytes: part[1].length,
    } : null),
    wire_bytes: payloads.reduce((sum, part) => sum + part.length, 0),
  }));
  const length = Buffer.alloc(4);
  length.writeUInt32LE(header.length);
  return new Response(Buffer.concat([length, header, ...payloads]));
}

const uploads = new Map();
const final = new Map();
async function outbound(request) {
  const url = new URL(request.url);
  if (url.hostname === "index.example.net") {
    return new Response(index(["plain"]), { headers: { "content-type": "application/x-nzb" } });
  }
  assert.equal(url.hostname, "objects.example.net");
  assert.match(request.headers.get("authorization"), /^AWS4-HMAC-SHA256 /);
  if (url.searchParams.has("uploads")) {
    uploads.set(url.pathname, []);
    return new Response("<InitiateMultipartUploadResult><UploadId>fixture</UploadId></InitiateMultipartUploadResult>");
  }
  if (request.method === "PUT") {
    uploads.get(url.pathname).push(Buffer.from(await request.arrayBuffer()));
    return new Response(null, { headers: { etag: '"fixture"' } });
  }
  if (request.method === "POST" && url.searchParams.has("uploadId")) {
    final.set(url.pathname, Buffer.concat(uploads.get(url.pathname)));
    uploads.delete(url.pathname);
    return new Response("<CompleteMultipartUploadResult><ETag>fixture</ETag></CompleteMultipartUploadResult>");
  }
  return new Response("", { status: 404 });
}

const key = randomBytes(24).toString("base64url");
const inputConfig = {
  servers: [{
    host: "news.example.net", port: 563, connections: 2,
    login: { username: "fixture-user", password: randomBytes(12).toString("base64url") },
    transport: { mode: "direct_tls" },
  }],
  destination: { kind: "r2" }, completed_path: "/media/incoming", categories: ["tv"],
};
const mf = new Miniflare(convertV4MiniflareOptions({
  workers: [
    {
      name: "control", compatibilityDate: "2026-04-01",
      modules: await modules(root, "entry.mjs"),
      bindings: { API_KEY: key, CONFIG_KEY: randomBytes(32).toString("base64"), APP_NAME: "Fixture <Worker>" },
      d1Databases: { DB: "smoke-db" }, r2Buckets: { STAGING: "staging", COMPLETED: "completed" },
      durableObjects: { QUEUE: { className: "QueueCoordinator", useSQLite: true } },
      workflows: { PIPELINE: { name: "download", className: "DownloadPipeline" } },
      serviceBindings: { ARTICLES: articles, PAR2: "repair" },
      outboundService: outbound,
    },
    {
      name: "repair", compatibilityDate: "2026-04-01", r2Buckets: { STAGING: "staging" },
      modules: await modules(repair, "build/index.js"),
    },
  ],
}));

function request(path, options = {}) {
  return mf.dispatchFetch(`http://fixture${path}`, options);
}
async function api(path, options = {}) {
  const response = await request(path, { ...options, headers: { ...options.headers, "X-API-Key": key } });
  const data = await response.json();
  assert.equal(response.status, 200, JSON.stringify(data));
  assert.notEqual(data.status, false);
  return data;
}
async function add(name, ids, priority, password) {
  const payload = new FormData();
  payload.set("name", new File([index(ids, password)], `${name}.nzb`, { type: "application/x-nzb" }));
  const upload = new Request("https://fixture/", { method: "POST", body: payload });
  const result = await api(`/api?mode=addfile&cat=tv&priority=${priority}`, {
    method: "POST", body: await upload.arrayBuffer(),
    headers: { "Content-Type": upload.headers.get("content-type") },
  });
  return result.nzo_ids[0];
}
async function until(get) {
  for (let attempt = 0; attempt < 75; attempt += 1) {
    const result = await get();
    if (result) return result;
    await setTimeout(1000);
  }
  throw new Error("Timed out waiting for the durable job");
}
async function finished(id) {
  return until(async () => (await api("/api?mode=history")).history.slots.find((job) => job.nzo_id === id));
}

try {
  const db = await mf.getD1Database("DB", "control");
  const migration = await read(root, "migrations/0001_control.sql");
  const lines = migration.toString().split(/^\s*(?=CREATE |INSERT INTO queue_control)/m);
  for (const statement of lines.filter((line) => line.trim())) {
    await db.exec(statement.replace(/\s+/g, " ").trim());
  }
  assert.equal((await request("/api?mode=version")).status, 401);
  assert.equal((await request(`/api?mode=version&apikey=${key}`)).status, 200);
  assert.match(await (await request("/")).text(), /Fixture &lt;Worker&gt;/);
  await api("/api/settings", { method: "PUT", body: JSON.stringify(inputConfig) });
  const settings = await api("/api/settings");
  assert.equal(settings.servers[0].login.password, "");
  assert.equal((await api("/api?mode=fullstatus")).status.complete_dir, "/media/incoming");

  await api("/api?mode=pause");
  const low = await add("Queued", ["plain"], -1);
  const job = await add("Reconstruction", ["alpha", "missing", "par2", "recovery", "zip"], 1,
    '<meta type="password">fixture-pass</meta>');
  assert.deepEqual((await api("/api?mode=queue")).queue.slots.map((slot) => slot.nzo_id), [job, low]);
  await api(`/api?mode=queue&name=pause&value=${low}`);
  assert.equal((await api("/api?mode=queue")).queue.slots[1].status, "Paused");
  await api(`/api?mode=queue&name=delete&value=${low}`);
  await api("/api?mode=resume");

  const result = await finished(job);
  assert.equal(result.status, "Completed", result.fail_message);
  assert.equal(result.storage, `/media/incoming/tv/Reconstruction-${job}`);
  const bucket = await mf.getR2Bucket("COMPLETED", "control");
  const prefix = `tv/Reconstruction-${job}/`;
  assert.equal(await (await bucket.get(`${prefix}alpha.bin`)).text(), "12345678abcdefghZ");
  assert.equal(await (await bucket.get(`${prefix}beta.bin`)).text(), "ABCDEFGHijk");
  assert.equal((await bucket.list({ prefix: `${prefix}encrypted/` })).objects.length, 1);
  const staging = await mf.getR2Bucket("STAGING", "control");
  assert.deepEqual((await staging.list()).objects, []);
  assert.ok((await api(`/api/audit/${job}`)).some((event) => event.phase === "Verifying and repairing"));
  await api(`/api?mode=history&name=delete&value=${job}`);
  assert.deepEqual((await api("/api?mode=history")).history.slots, []);

  settings.destination = { kind: "s3", external: {
    endpoint: "https://objects.example.net", bucket: "fixture-bucket", region: "auto",
    access_key: "fixture-client", secret_key: randomBytes(16).toString("base64url"),
  } };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const external = await api("/api?mode=addurl&name=https%3A%2F%2Findex.example.net%2Fplain.nzb");
  assert.equal((await finished(external.nzo_ids[0])).status, "Completed");
  assert.deepEqual(final.get(`/fixture-bucket/default/plain-${external.nzo_ids[0]}/plain.txt`), empty);
  assert.deepEqual((await staging.list()).objects, []);
  process.stdout.write("workerd smoke passed\n");
} finally {
  await mf.dispose();
}
