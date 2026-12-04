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
  const allTasks = ["queue_wake", "d1_binding", "diagnostics_prune", "notifications_prune",
    "benchmark_cleanup", "staging_sweep"];
  const cases = [
    [[], []],
    [["queue_wake"], ["queue_wake"]],
    [["d1_binding"], ["d1_binding"]],
    [["diagnostics_prune"], ["diagnostics_prune"]],
    [["notifications_prune"], ["notifications_prune"]],
    [["staging_sweep"], ["staging_sweep"]],
    [["benchmark_cleanup"], ["staging_sweep"]],
    [["queue_wake", "metrics_write"], ["queue_wake"]],
    [["queue_wake", "diagnostics_prune", "notifications_prune", "staging_sweep"],
      ["queue_wake", "diagnostics_prune", "notifications_prune", "staging_sweep"]],
  ];
  const references = new Set();
  for (const [failures, failedTasks] of cases) {
    const before = retained.length;
    await control.scheduled({ cron: failures.join(","), scheduledTime: new Date() });
    for (let attempt = 0; retained.length === before && attempt < 100; attempt++) await setTimeout(20);
    const ticks = retained.slice(before);
    assert.equal(ticks.length, 1, "one retained invocation per tick");
    const [tick] = ticks;
    assert.ok(!JSON.stringify(tick).includes("fixture_only_maintenance_secret"));
    assert.equal(tick.outcome, "ok", JSON.stringify({ exceptions: tick.exceptions, logs: tick.logs }));
    const messages = tick.logs.flatMap(log => log.message);
    const report = messages.find(message => message.maintenance_fixture)?.maintenance_fixture;
    assert.deepEqual(report?.attempts, failures.includes("d1_binding") ? allTasks.slice(0, 2) : allTasks);
    assert.deepEqual(report.metrics, failedTasks.map(task => ({ task, status: 500 })));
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
  console.log("Scheduled maintenance reports one retained, redacted outcome per tick");
} finally {
  await runtime.dispose();
}
