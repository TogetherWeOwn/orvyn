import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

// Hook deliveries per case, in the order the queue must send them. Names are the idempotency keys.
const expected = {
  success: { sent: ["job-success-1-a"], rows: [], deliveries: 1 },
  retry: {
    sent: ["job-retry-1-a", "job-retry-1-a"],
    // Attempts 1 and 2 back off 20 and 40 seconds.
    rows: [[{ attempts: 1, due_in: 20 }], [{ attempts: 2, due_in: 40 }]],
    deliveries: 2,
  },
  exhausted: { sent: ["job-exhausted-1-a"], rows: [], deliveries: 1 },
  // The snapshot has no such hook, so the row backs off without a send.
  missing: { sent: [], rows: [[{ attempts: 1, due_in: 20 }]], deliveries: 1 },
  multi: { sent: ["job-multi-1-a", "job-multi-1-b", "job-multi-1-c"], rows: [2, 1, 0], deliveries: 3 },
  legacy: { sent: ["job-legacy-a"], rows: [], deliveries: 1 },
  mixed: { sent: ["job-mixed-1-a"], rows: [[{ attempts: 0, due_in: 3600 }]], deliveries: 1 },
  idle: { sent: [], rows: [[{ attempts: 0, due_in: 3600 }]], deliveries: 0 },
};
// Round trips for one delivered row: read the head row, write its outcome, read the next wake deadline.
const trips = {
  baseline: [["head"], ["finish"], ["deadline"]],
  candidate: [["head"], ["finish", "deadline"]],
};

// Runs queue ticks against workerd D1 with a counting D1 and egress. "baseline" expects the outcome write and the
// deadline read as separate round trips and one sealed-config decode per row; "candidate" expects one batch and one
// decode per distinct snapshot. Queue state, wake deadline and delivery order must match in both modes.
export async function assertWebhookTail(target, mode = "candidate", controlDir) {
  assert.ok(["baseline", "candidate"].includes(mode));
  const root = new URL("../", import.meta.url);
  const key = randomBytes(32).toString("hex");
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
  const build = new URL("build/", controlDir ? pathToFileURL(controlDir + "/") : root);
  const modules = await Promise.all([
    ["ESModule", new URL("tests/webhook-tail-fixture.mjs", root), "tests/webhook-tail-fixture.mjs"],
    ["ESModule", new URL("index.js", build), "build/index.js"],
    ["CompiledWasm", new URL("index_bg.wasm", build), "build/index_bg.wasm"],
  ].map(async ([type, url, path]) => ({
    type, path: fileURLToPath(new URL(path, root)), contents: await readFile(url),
  })));
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "webhook-tail", compatibilityDate: "2026-04-01", compatibilityFlags: ["nodejs_compat"], modules,
      bindings: { PROOF_KEY: key, CONFIG_KEY: randomBytes(32).toString("base64") },
      d1Databases: { DB: "webhook-tail" },
      durableObjects: { QUEUE: { className: "QueueCoordinator", useSQLite: true } },
    }],
  }));
  try {
    const db = await mf.getD1Database("DB");
    const migrations = new URL("migrations/", root);
    for (const file of (await readdir(migrations)).filter(file => file.endsWith(".sql")).sort()) {
      const sql = await readFile(new URL(file, migrations), "utf8");
      const statements = file === "0001_control.sql"
        ? sql.split(/^\s*(?=CREATE |INSERT INTO queue_control)/m) : sql.split(";");
      await db.batch(statements.filter(statement => statement.trim()).map(statement => db.prepare(statement)));
    }
    const init = { method: "POST", headers: { authorization: `Bearer ${key}` }, signal: AbortSignal.timeout(90_000) };
    const res = await mf.dispatchFetch("http://fixture/", init);
    assert.ok(res.ok, `${res.status} ${!res.ok ? await res.text() : ""}`);
    const receipt = await res.json();

    const summary = [];
    for (const [name, want] of Object.entries(expected)) {
      const { ticks, sent } = receipt[name];
      assert.deepEqual(sent, want.sent, `${name} delivery order`);

      // Queue state after each tick: attempts and backoff per row, with a few seconds of slack for the clock.
      const rows = ticks.map(tick => tick.rows);
      const state = rows.map(tick => tick.map(({ attempts, due_in }) => ({ attempts, due_in })));
      if (name === "multi") {
        assert.deepEqual(rows.map(tick => tick.length), want.rows, `${name} rows left`);
        assert.deepEqual(rows.map(tick => tick.map(row => row.hook)), [["b", "c"], ["c"], []], `${name} remaining hooks`);
      } else {
        assert.equal(state.length, want.rows.length || 1, `${name} ticks`);
        for (const [tick, left] of state.entries()) {
          const rowsWanted = want.rows[tick] ?? [];
          assert.equal(left.length, rowsWanted.length, `${name} tick ${tick} rows`);
          for (const [index, row] of left.entries()) {
            assert.equal(row.attempts, rowsWanted[index].attempts, `${name} attempts`);
            assert.ok(Math.abs(row.due_in - rowsWanted[index].due_in) <= 5, `${name} next attempt ${row.due_in}`);
          }
        }
      }

      // The wake alarm follows the earliest remaining row that is not already due.
      for (const [index, tick] of ticks.entries()) {
        const next = tick.rows[0];
        if (next && next.due_in > 2) {
          assert.ok(tick.alarmIn !== null && Math.abs(tick.alarmIn - next.due_in) <= 5, `${name} wake ${index}`);
        }
      }

      // Round trips per tick that delivered a row, and sealed-config decodes across the case.
      const delivering = ticks.filter(tick => tick.trips.length);
      assert.equal(delivering.length, want.deliveries, `${name} delivering ticks`);
      for (const tick of delivering) assert.deepEqual(tick.trips, trips[mode], `${name} round trips`);
      // Each tick reads the key once for its own configuration work; the rest are snapshot decodes.
      const decodes = ticks.reduce((sum, tick) => sum + tick.keyReads - 1, 0);
      // The decoded snapshot is reused while the sealed value is unchanged, including across ticks.
      assert.equal(decodes, mode === "candidate" ? Math.min(want.deliveries, 1) : want.deliveries,
        `${name} sealed-config decodes`);
      const line = {
        mode, case: name, deliveries: want.deliveries,
        roundTrips: delivering.reduce((sum, tick) => sum + tick.trips.length, 0), decodes,
      };
      summary.push(line);
      console.log(JSON.stringify(line));
    }
    return summary;
  } finally {
    await mf.dispose();
  }
}

if (import.meta.main) await assertWebhookTail(...process.argv.slice(2));
