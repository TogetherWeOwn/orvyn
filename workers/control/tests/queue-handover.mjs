import assert from "node:assert/strict";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(process.argv[2]))("miniflare");
const root = new URL("../", import.meta.url);
const modules = [
  { type: "ESModule", path: fileURLToPath(new URL("handover-fixture.mjs", root)), contents: `
    import { QueueCoordinator as Coordinator } from "./build/index.js";

    export default { fetch: () => new Response(null, { status: 404 }) };

    export class QueueCoordinator {
      constructor(state, env) {
        const legacy = state.id.equals(env.QUEUE.idFromName("queue"));
        const PLACEMENT_HINT = legacy ? env.LEGACY_HINT : env.REGIONAL_HINT;
        this.coordinator = new Coordinator(state, { ...env, PLACEMENT_HINT });
      }

      // Drive each alarm explicitly to keep the rollout order deterministic.
      async alarm() {}

      async fetch(request) {
        if (new URL(request.url).pathname !== "/test-alarm") return this.coordinator.fetch(request);
        await this.coordinator.alarm();
        return new Response(null, { status: 204 });
      }
    }
  ` },
  ...await Promise.all([
    ["ESModule", "build/index.js"],
    ["CompiledWasm", "build/index_bg.wasm"],
  ].map(async ([type, file]) => {
    const url = new URL(file, root);
    return { type, path: fileURLToPath(url), contents: await readFile(url) };
  })),
];

const options = (LEGACY_HINT, REGIONAL_HINT) => convertV4MiniflareOptions({
  handleStructuredLogs() {},
  workers: [{
    name: "handover", compatibilityDate: "2026-04-01", modules,
    bindings: { LEGACY_HINT, REGIONAL_HINT },
    d1Databases: { DB: "handover-db" }, r2Buckets: { STAGING: "staging", COMPLETED: "completed" },
    durableObjects: { QUEUE: { className: "QueueCoordinator", useSQLite: true } },
  }],
});

const mf = new Miniflare(options("weur", "weur"));
try {
  let db = await mf.getD1Database("DB");
  const setHints = async (legacy, regional) => {
    await mf.setOptions(options(legacy, regional));
    db = await mf.getD1Database("DB");
  };
  const migrationDir = new URL("migrations/", root);
  for (const file of (await readdir(migrationDir)).filter((file) => file.endsWith(".sql")).sort()) {
    const sql = await readFile(new URL(file, migrationDir), "utf8");
    const statements = file === "0001_control.sql"
      ? sql.split(/^\s*(?=CREATE |INSERT INTO queue_control)/m)
      : sql.split(";");
    await db.batch(statements.filter((statement) => statement.trim()).map((statement) => db.prepare(statement)));
  }

  const handover = () => db.prepare("SELECT coordinator, previous_coordinator FROM queue_control").first();
  const finishWaiting = () => db.prepare("UPDATE queue_control SET coordinator_since = unixepoch() - 330").run();
  const send = async (name, path, body) => {
    const queue = await mf.getDurableObjectNamespace("QUEUE");
    return queue.get(queue.idFromName(name)).fetch(`http://queue.internal/${path}`, { method: "POST", body });
  };
  const alarm = async (name) => {
    const response = await send(name, "test-alarm");
    assert.equal(response.status, 204, await response.text());
  };
  const bucket = await mf.getR2Bucket("STAGING");
  const stagedKey = "_staging/handover-fixture-volume";
  await bucket.put(stagedKey, "staged bytes");
  await db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, cleanup)
    VALUES ('handover-fixture', 'fixture', 'default', 0, 0, 'deleted', 1)`).run();

  await alarm("queue-weur");
  assert.deepEqual(await handover(), { coordinator: "queue-weur", previous_coordinator: "queue" });
  await finishWaiting();
  await alarm("queue-weur");
  assert.ok(await bucket.head(stagedKey), "cleanup must wait for the predecessor's acknowledgement");
  await alarm("queue");
  assert.deepEqual(await handover(), { coordinator: "queue-weur", previous_coordinator: null });
  await alarm("queue-weur");
  assert.equal(await bucket.head(stagedKey), null);

  // The regional object has the rollback configuration while the legacy object still has the hint.
  await setHints("weur", "");
  const staleWake = await send("queue", "commands", JSON.stringify({ action: "wake_current" }));
  assert.equal(await staleWake.json(), false);
  await alarm("queue-weur");
  assert.deepEqual(await handover(), { coordinator: "queue-weur", previous_coordinator: null });

  await setHints("", "");
  await alarm("queue");
  assert.deepEqual(await handover(), { coordinator: "queue", previous_coordinator: "queue-weur" });
  await finishWaiting();
  await alarm("queue");
  assert.deepEqual(await handover(), { coordinator: "queue", previous_coordinator: "queue-weur" });
  await alarm("queue-weur");
  assert.deepEqual(await handover(), { coordinator: "queue", previous_coordinator: null });
  console.log("Queue handover waits for retirement on placement and rollback");
} finally {
  await mf.dispose();
}
