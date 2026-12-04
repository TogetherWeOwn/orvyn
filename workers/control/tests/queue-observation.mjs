import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

const [target, mode = "candidate", controlDir] = process.argv.slice(2);
const expectedReads = mode === "baseline" ? 3 : 1;
const root = new URL("../", import.meta.url);
const remote = target.startsWith("https://");
const key = remote ? process.env.QUEUE_PROOF_KEY : randomBytes(32).toString("hex");
let mf;
try {
  if (!remote) {
    const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
    const build = new URL("build/", controlDir ? pathToFileURL(controlDir + "/") : root);
    const modules = await Promise.all([
      ["ESModule", new URL("tests/queue-observation-fixture.mjs", root), "tests/queue-observation-fixture.mjs"],
      ["ESModule", new URL("index.js", build), "build/index.js"],
      ["CompiledWasm", new URL("index_bg.wasm", build), "build/index_bg.wasm"],
    ].map(async ([type, url, path]) => ({
      type, path: fileURLToPath(new URL(path, root)), contents: await readFile(url),
    })));
    mf = new Miniflare(convertV4MiniflareOptions({
      handleStructuredLogs() {},
      workers: [{
        name: "queue-observation", compatibilityDate: "2026-04-01", modules,
        bindings: { PROOF_KEY: key, CONFIG_KEY: randomBytes(32).toString("base64") },
        d1Databases: { DB: "queue-observation" },
        durableObjects: { QUEUE: { className: "QueueCoordinator", useSQLite: true } },
      }],
    }));
    const db = await mf.getD1Database("DB");
    const migrations = new URL("migrations/", root);
    for (const file of (await readdir(migrations)).filter(file => file.endsWith(".sql")).sort()) {
      const sql = await readFile(new URL(file, migrations), "utf8");
      const statements = file === "0001_control.sql"
        ? sql.split(/^\s*(?=CREATE |INSERT INTO queue_control)/m) : sql.split(";");
      await db.batch(statements.filter(statement => statement.trim()).map(statement => db.prepare(statement)));
    }
  }
  const phase = async (path) => {
    const init = { method: "POST", headers: { authorization: `Bearer ${key}` }, signal: AbortSignal.timeout(45_000) };
    const res = remote ? await fetch(target + path, init) : await mf.dispatchFetch("http://fixture" + path, init);
    assert.ok(res.ok, `${path}: ${res.status} ${!res.ok ? await res.text() : ""}`);
    return res.json();
  };
  const expect = (result, observation, events) => {
    assert.deepEqual(result.observation, observation);
    assert.deepEqual(result.events.map(({ id, target }) => [id, target]), events);
  };
  const legacy = { revision: 41, paused: 0, busy: 1, quota: 0, no_providers: 0 };
  expect(await phase("/seed"), legacy, []);
  const reads = [];
  for (let i = 0; i < 10; i++) reads.push(...await phase("/steady"));
  assert.deepEqual(reads, Array(100).fill(expectedReads));
  console.log(`${mode}: 100 matched ticks, ${expectedReads} observation-specific D1 read(s) each`);
  if (mode === "candidate") {
    const events = [];
    let current = legacy;
    for (const [phaseName, update, kinds, target = "old"] of [
      ["/pause", { paused: 1 }, ["paused"]],
      ["/resume", { paused: 0 }, ["resumed"]],
      ["/drain", { busy: 0 }, ["queue_drained"]],
      ["/quota", { quota: 1 }, ["quota"]],
      ["/replace-recipient", {}, []],
      ["/observe-replacement", { paused: 1, no_providers: 1 }, ["paused", "warning"], "new"],
      ["/edit-destination", {}, [], "new"],
      ["/resume-edited", { paused: 0 }, ["resumed"], "new"],
    ]) {
      current = { ...current, ...update, revision: current.revision + Number(kinds.length > 0) };
      events.push(...kinds.map(kind => [`queue-${current.revision}-${kind}`, target]));
      const result = await phase(phaseName);
      expect(result, current, events);
      if (kinds.length > 0) {
        assert.ok(result.events.slice(-kinds.length).every(event => event.current_settings === 1));
      }
    }
    console.log("Exactly one outbox event per transition under concurrent wakes, including recipient replacement and edit");
  }
} finally {
  await mf?.dispose();
}
