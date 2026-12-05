// Run after building Control: node workers/control/tests/maintenance.mjs <wrangler-bin>
import assert from "node:assert/strict";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(process.argv[2]))("miniflare");
const root = new URL("../", import.meta.url);
const module = async (type, file) => ({
  type, path: fileURLToPath(new URL(file, root)), contents: await readFile(new URL(file, root)),
});
const retained = [];
const runtime = new Miniflare(convertV4MiniflareOptions({
  handleStructuredLogs() {},
  workers: [{
    name: "maintenance",
    compatibilityDate: "2026-04-01",
    modulesRoot: fileURLToPath(root),
    modules: await Promise.all([
      module("ESModule", "tests/maintenance-fixture.mjs"),
      module("ESModule", "build/index.js"),
      module("CompiledWasm", "build/index_bg.wasm"),
    ]),
    d1Databases: { DB: "maintenance" },
    r2Buckets: { STAGING: "maintenance" },
    tails: ["capture"],
  }, {
    name: "capture",
    modules: true,
    script: `export default { async tail(events, env) {
      await env.CAPTURE.fetch("http://capture", { method: "POST", body: JSON.stringify(events) });
    } };`,
    serviceBindings: { CAPTURE: async (request) => {
      retained.push(...await request.json());
      return new Response(null, { status: 204 });
    } },
  }],
}));

try {
  const db = await runtime.getD1Database("DB", "maintenance");
  for (const file of ["0009_service_notifications", "0011_diagnostic_events", "0024_benchmark_uploads"]) {
    const sql = await readFile(new URL(`migrations/${file}.sql`, root), "utf8");
    await db.batch(sql.split(";").filter(statement => statement.trim()).map(statement => db.prepare(statement)));
  }
  const control = await runtime.getWorker("maintenance");
  const staging = await runtime.getR2Bucket("STAGING", "maintenance");
  const hour = Math.floor(Date.now() / 3_600_000) * 3_600_000;
  const quarter = hour + 15 * 60_000;
  const entry = ["queue_wake", "d1_binding"];
  const probe = [...entry, "retention_probe"];
  const sweep = ["benchmark_cleanup", "staging_probe"];
  const idle = [...probe, ...sweep];
  const due = [...probe, "diagnostics_prune", "notifications_prune"];
  const cases = [
    [[], [], [...probe, "warnings_prune", ...sweep], hour],
    [["queue_wake"], ["queue_wake"], idle],
    [["d1_binding"], ["d1_binding"], entry],
    [["diagnostics_prune"], ["diagnostics_prune"], [...due, ...sweep], quarter, true],
    [["notifications_prune"], ["notifications_prune"], [...due, ...sweep], quarter, true],
    [[], [], [...probe, "notifications_prune", ...sweep]],
    [["warnings_prune"], ["notifications_prune"], [...probe, "warnings_prune", ...sweep], hour],
    [["staging_sweep"], ["staging_sweep"], [...idle, "staging_sweep"]],
    [["staging_probe"], [], [...idle, "staging_sweep"]],
    [["benchmark_cleanup"], ["staging_sweep"], idle],
    [["retention_probe"], [], [...due, ...sweep]],
    [["queue_wake", "metrics_write"], ["queue_wake"], idle],
    [["queue_wake", "diagnostics_prune", "notifications_prune", "staging_sweep"],
      ["queue_wake", "diagnostics_prune", "notifications_prune", "staging_sweep"],
      [...due, ...sweep, "staging_sweep"], quarter, true],
    [[], [], [...due, ...sweep], quarter, true],
  ];
  const seedExpired = () => db.batch([
    db.prepare("INSERT OR REPLACE INTO diagnostic_events VALUES (1, 'old', 500, 1, 1)"),
    db.prepare(`INSERT OR REPLACE INTO service_notifications
      (id,target,message,sealed,priority,finished) VALUES ('old','fixture','{}','',0,1)`),
  ]);
  await db.batch([
    db.prepare("INSERT INTO diagnostic_events VALUES (unixepoch() / 60, 'recent', 200, 1, 1)"),
    db.prepare(`INSERT INTO service_notifications (id,target,message,sealed,priority,finished)
      VALUES ('recent','fixture','{}','',0,unixepoch()), ('pending','fixture','{}','',0,0)`),
    db.prepare("INSERT INTO dismissed_warnings VALUES ('old',1), ('recent',unixepoch())"),
  ]);
  const references = new Set();
  async function tick(failures, failedTasks, attempts, at = quarter) {
    const scenario = failures.join(",") || "successful tick";
    const before = retained.length;
    await control.scheduled({ cron: failures.join(","), scheduledTime: new Date(at) });
    for (let attempt = 0; retained.length === before && attempt < 100; attempt++) await setTimeout(20);
    const ticks = retained.slice(before);
    assert.equal(ticks.length, 1, "one retained invocation per tick");
    const [tick] = ticks;
    assert.ok(!JSON.stringify(tick).includes("fixture_only_maintenance_secret"));
    assert.equal(tick.outcome, "ok", JSON.stringify({ exceptions: tick.exceptions, logs: tick.logs }));
    const messages = tick.logs.flatMap(log => log.message);
    const report = messages.find(message => message.maintenance_fixture)?.maintenance_fixture;
    assert.deepEqual(report?.attempts, attempts, `${scenario} attempts`);
    assert.deepEqual(report.metrics, failedTasks.map(task => ({ task, status: 500 })), `${scenario} metrics`);
    assert.match(report.ref, /^r-[0-9a-f]{20}$/);
    assert.ok(!references.has(report.ref), "each tick has its own reference");
    references.add(report.ref);
    const events = messages.filter(message => message.service === "control" && message.step === "scheduled maintenance");
    assert.equal(events.length, 1, "exactly one terminal maintenance event");
    const [event] = events;
    assert.equal(event.ref, report.ref);
    assert.match(event.version, /^\d+\.\d+\.\d+$/);
    assert.equal(event.status, failedTasks.length ? 500 : 200);
    assert.equal(event.error_class, failedTasks.length ? "internal" : null);
    assert.deepEqual(event.failed_tasks, failedTasks);
  }
  await tick([], [], idle);
  assert.ok(await db.prepare("SELECT id FROM dismissed_warnings WHERE id = 'old'").first());
  for (const [failures, failedTasks, attempts, at, seed] of cases) {
    if (seed) await seedExpired();
    await tick(failures, failedTasks, attempts, at);
  }
  await staging.put("_staging/orphan", "fixture");
  await tick([], [], [...idle, "staging_sweep"]);
  assert.ok(await staging.head("_staging/orphan"));
  await tick([], [], [...idle, "staging_sweep"], quarter + 25 * 3_600_000);
  assert.deepEqual((await db.prepare("SELECT event FROM diagnostic_events").all()).results, [{ event: "recent" }]);
  assert.deepEqual((await db.prepare("SELECT id FROM service_notifications ORDER BY id").all()).results,
    [{ id: "pending" }, { id: "recent" }]);
  assert.deepEqual((await db.prepare("SELECT id FROM dismissed_warnings").all()).results, [{ id: "recent" }]);
  assert.equal(await staging.head("_staging/orphan"), null);
  console.log("Scheduled maintenance skips idle prunes, processes due work and retains one redacted outcome per tick");
} finally {
  await runtime.dispose();
}
