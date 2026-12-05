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
        this.storage = state.storage;
        const legacy = state.id.equals(env.QUEUE.idFromName("queue"));
        const PLACEMENT_HINT = legacy ? env.LEGACY_HINT : env.REGIONAL_HINT;
        this.coordinator = new Coordinator(state, { ...env, PLACEMENT_HINT });
      }

      // Drive each alarm explicitly to keep the rollout order deterministic.
      async alarm() {}

      async fetch(request) {
        const path = new URL(request.url).pathname;
        if (path === "/test-alarm-at") return Response.json(await this.storage.getAlarm());
        if (path !== "/test-alarm") return this.coordinator.fetch(request);
        await this.storage.deleteAlarm();
        await this.coordinator.alarm();
        const next = await this.storage.getAlarm();
        return new Response(null, { status: 204, headers: { "test-next-alarm": JSON.stringify(next) } });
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
    return JSON.parse(response.headers.get("test-next-alarm"));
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

  // Use undecodable fixture snapshots to exercise the retry path without outbound traffic.
  await db.prepare(`INSERT INTO notification_outbox (job_id, hook, sealed, attempts, next_attempt)
    VALUES ('handover-fixture', 'legacy', 'fixture', 4, unixepoch() + 120)`).run();
  await db.prepare(`INSERT INTO webhook_deliveries (job_id, attempt, hook, sealed, payload)
    VALUES ('handover-fixture', 1, 'current', 'fixture', '{}')`).run();
  const retry = db.prepare("SELECT attempts, next_attempt FROM webhook_deliveries WHERE hook = 'current'");
  const scheduled = await alarm("queue-weur");
  const first = await retry.first();
  assert.equal(first.attempts, 1);
  assert.ok(Math.abs(scheduled - first.next_attempt * 1000) < 1000, "wake at the first webhook retry");
  const early = await alarm("queue-weur");
  assert.ok(Math.abs(early - scheduled) < 1000, "unrelated wakes preserve the deadline");
  assert.deepEqual(await retry.first(), first);
  await db.prepare("UPDATE webhook_deliveries SET attempts = 4, next_attempt = 0").run();
  const legacy = await db.prepare("SELECT next_attempt FROM notification_outbox").first();
  const next = await alarm("queue-weur");
  assert.ok(Math.abs(next - legacy.next_attempt * 1000) < 1000, "legacy outbox still schedules a wake");
  assert.equal(await retry.first(), null);
  await db.prepare("UPDATE notification_outbox SET next_attempt = 0").run();
  const wake = await send("queue-weur", "commands", JSON.stringify({ action: "wake_current" }));
  assert.equal(await wake.json(), true);
  const immediate = await (await send("queue-weur", "test-alarm-at")).json();
  assert.ok(immediate !== null && immediate <= Date.now() + 1000, "fresh work advances the pending alarm");
  assert.equal(await alarm("queue-weur"), null, "exhausting the outbox leaves no polling alarm");
  assert.equal(await db.prepare("SELECT next_attempt FROM notification_outbox").first(), null);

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
