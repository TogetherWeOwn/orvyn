// Counts how often the dashboard job view and the compatible queue and status
// polls unseal and parse the saved configuration, and how many serial D1 rounds
// the status poll needs.
// Usage: node settings-decode.mjs <wrangler-path>
// Set SETTINGS_DECODE_MODE=baseline and SETTINGS_DECODE_CONTROL_DIR=<previous build's
// worker directory> to assert the counts from before the settings cache covered these
// routes. A baseline run and a candidate run with SETTINGS_DECODE_DIGESTS=<file> write
// response digests that must match for the responses to be byte-identical.
import assert from "node:assert/strict";
import { createCipheriv, createHash, randomBytes } from "node:crypto";
import { readdir, readFile, realpath, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

const [target] = process.argv.slice(2);
// argv[3] already names the workerd smoke shard, so the pairing options come from the environment.
const mode = process.env.SETTINGS_DECODE_MODE ?? "candidate";
const controlDir = process.env.SETTINGS_DECODE_CONTROL_DIR;
const candidate = mode !== "baseline";
const polls = 100;
const root = new URL("../", import.meta.url);
const apiKey = randomBytes(16).toString("hex");
const configKey = randomBytes(32);
let mf;

function seal(settings) {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", configKey, iv);
  const data = Buffer.concat([cipher.update(JSON.stringify(settings), "utf8"), cipher.final()]);
  return Buffer.concat([iv, data, cipher.getAuthTag()]).toString("base64");
}

const settings = (completedPath, quotaPeriod = "daily") => ({
  destination: { kind: "r2" }, completed_path: completedPath, categories: ["default"],
  monthly_quota_bytes: 1024, quota_period: quotaPeriod,
  servers: [{ host: "news.example.net", port: 563, connections: 2, transport: { mode: "direct_tls" } }],
});

try {
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
  const build = new URL("build/", controlDir ? pathToFileURL(controlDir + "/") : root);
  const modules = await Promise.all([
    ["ESModule", new URL("tests/settings-decode-fixture.mjs", root), "tests/settings-decode-fixture.mjs"],
    ["ESModule", new URL("index.js", build), "build/index.js"],
    ["CompiledWasm", new URL("index_bg.wasm", build), "build/index_bg.wasm"],
  ].map(async ([type, url, path]) => ({
    type, path: fileURLToPath(new URL(path, root)), contents: await readFile(url),
  })));
  mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs(log) { if (process.env.SD_LOGS) console.error(JSON.stringify(log).slice(0, 400)); },
    workers: [{
      name: "settings-decode", compatibilityDate: "2026-04-01", modules,
      bindings: {
        API_KEY: apiKey, CONFIG_KEY: configKey.toString("base64"),
        CF_ACCESS_DEV_BYPASS: "true", APP_NAME: "Fixture Worker",
      },
      d1Databases: { DB: "settings-decode" },
      durableObjects: { QUEUE: { className: "QueueCoordinator", useSQLite: true } },
    }],
  }));
  const db = await mf.getD1Database("DB");
  const migrations = new URL("migrations/", root);
  for (const file of (await readdir(migrations)).filter((file) => file.endsWith(".sql")).sort()) {
    const sql = await readFile(new URL(file, migrations), "utf8");
    const statements = file === "0001_control.sql"
      ? sql.split(/^\s*(?=CREATE |INSERT INTO queue_control)/m) : sql.split(";");
    await db.batch(statements.filter((statement) => statement.trim()).map((statement) => db.prepare(statement)));
  }
  const save = (value) =>
    db.prepare("INSERT OR REPLACE INTO configuration (id, sealed) VALUES (1, ?)").bind(seal(value)).run();
  const dispatch = (path, init) => mf.dispatchFetch("http://localhost" + path, init);
  const reads = async () => (await dispatch("/__proof/read")).json();

  const routes = [
    ["jobs", "/api/jobs"],
    ["queue", `/api?mode=queue&output=json&apikey=${apiKey}`],
    ["status", `/api?mode=status&output=json&apikey=${apiKey}`],
  ];
  const poll = async (path) => {
    const response = await dispatch(path, { headers: { "X-API-Key": apiKey } });
    const body = await response.text();
    assert.equal(response.status, 200, `${path}: ${body}`);
    return body;
  };
  const digests = {};
  for (const [name, path] of routes) {
    // A fresh sealed value misses the per-isolate decoded settings cache.
    await save(settings("/fixture/one"));
    await dispatch("/__proof/reset");
    const bodies = new Set([await poll(path)]);
    const cold = await reads();
    let rounds = Infinity;
    for (let i = 1; i < polls; i++) {
      const before = (await reads()).rounds;
      bodies.add(await poll(path));
      rounds = Math.min(rounds, (await reads()).rounds - before);
    }
    const warm = await reads();
    assert.equal(bodies.size, 1, `${name}: every poll returns the same body`);
    digests[name] = createHash("sha256").update([...bodies][0]).digest("hex");
    // Other per-request work may read the key too, so compare the 99 later polls with the first.
    const later = warm.keyReads - cold.keyReads;
    if (candidate) {
      // One later read is allowed: an unrelated periodic read of the key elsewhere in the
      // request path can land during a long run. The baseline reads it on every poll.
      assert.ok(later <= 1, `${name}: ${later} unseals across the 99 polls after the first`);
    } else {
      assert.ok(later >= polls - 1, `${name}: ${later} unseals across the 99 polls after the first`);
    }
    console.log(`${mode}: ${name}: ${warm.keyReads} unseal(s) in ${polls} polls (${later} after the first), ${rounds} serial D1 round(s) per warm poll`);
    if (name === "status") {
      // Both counts include the one authentication round every request starts with.
      assert.equal(rounds, candidate ? 2 : 3, `status: ${rounds} serial D1 rounds per poll`);
    }
  }

  // A saved change must decode again on the next poll and never serve the old value.
  for (const [name, path] of routes) {
    await save(settings(`/fixture/${name}`));
    await dispatch("/__proof/reset");
    const next = await poll(path);
    assert.ok((await reads()).keyReads >= 1, `${name}: a changed configuration is decoded again`);
    if (name !== "jobs") {
      assert.ok(next.includes(`/fixture/${name}`), `${name}: the poll serves the saved value`);
    }
    await dispatch("/__proof/reset");
    for (let i = 0; i < 10; i++) assert.equal(await poll(path), next);
    // Ten polls of an unchanged value: a build without the cache reads the key ten times.
    if (candidate) assert.ok((await reads()).keyReads <= 1, `${name}: the unchanged value is not decoded again`);
  }

  // A quota window change in the saved value must reach the status poll's usage query.
  // The previous status poll left a daily window decoded, so the guessed window is wrong:
  // the poll repeats the usage query after the group (authentication, group, repeat).
  await save(settings("/fixture/window", "weekly"));
  const before = (await reads()).rounds;
  const weekly = JSON.parse(await poll(routes[2][1])).status.quota;
  const staleRounds = (await reads()).rounds - before;
  assert.equal(weekly.period, "weekly");
  if (candidate) assert.equal(staleRounds, 3, `status: a changed quota window took ${staleRounds} serial D1 rounds`);
  const settled = (await reads()).rounds;
  assert.equal(JSON.parse(await poll(routes[2][1])).status.quota.started, weekly.started);
  if (candidate) assert.equal((await reads()).rounds - settled, 2, "status: the guessed window now matches");

  if (process.env.SETTINGS_DECODE_DIGESTS) {
    await writeFile(process.env.SETTINGS_DECODE_DIGESTS, JSON.stringify(digests));
  }
  console.log(`${mode}: response digests ${JSON.stringify(digests)}`);
} finally {
  await mf?.dispose();
}
