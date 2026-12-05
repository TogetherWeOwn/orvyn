// Run after building Control: node workers/control/tests/notify-tail.mjs <wrangler-bin> [baseline|candidate] [build-dir]
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

const [target, mode = "candidate", controlDir] = process.argv.slice(2);
const baseline = mode === "baseline";
const root = new URL("../", import.meta.url);
const key = randomBytes(32).toString("hex");
const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
const build = new URL("build/", controlDir ? pathToFileURL(controlDir + "/") : root);
const modules = await Promise.all([
  ["ESModule", new URL("tests/notify-tail-fixture.mjs", root), "tests/notify-tail-fixture.mjs"],
  ["ESModule", new URL("index.js", build), "build/index.js"],
  ["CompiledWasm", new URL("index_bg.wasm", build), "build/index_bg.wasm"],
].map(async ([type, url, path]) => ({
  type, path: fileURLToPath(new URL(path, root)), contents: await readFile(url),
})));
const mf = new Miniflare(convertV4MiniflareOptions({
  handleStructuredLogs() {},
  workers: [{
    name: "notify-tail", compatibilityDate: "2026-04-01", modules,
    bindings: { PROOF_KEY: key, CONFIG_KEY: randomBytes(32).toString("base64") },
    d1Databases: { DB: "notify-tail" },
    durableObjects: { QUEUE: { className: "QueueCoordinator", useSQLite: true } },
  }],
}));

// Label each round trip by the statements it carried, so the proof does not depend on SQL spelling.
const labels = [
  ["claim", /^UPDATE service_notifications SET next_attempt = unixepoch\(\) \+ 30/],
  ["sealed", /^SELECT sealed FROM configuration WHERE id = 1$/],
  ["finalize", /^UPDATE service_notifications SET attempts/],
  ["delay", /^SELECT max\(1, next_attempt - unixepoch\(\)\) AS delay/],
];
const label = (trip) => {
  const [kind, ...rest] = trip.split(": ");
  const names = rest.join(": ").split(" ; ").map(query => {
    const text = query.replace(/\s+/g, " ").trim();
    return labels.find(([, pattern]) => pattern.test(text))?.[0] ?? text.slice(0, 40);
  });
  return `${kind}:${names.join("+")}`;
};
// Keep only the notification statements; other tick work is the same before and after.
const notification = (trips) => trips.map(label).filter(trip => /^\w+:(claim|sealed|finalize|delay)(\+(claim|sealed|finalize|delay))*$/.test(trip));

const cases = [
  { name: "success", queued: ["primary"], status: 204, sends: 1, decodes: 1, trips: "sealed",
    outbox: { attempts: 1, finished: 1 }, delay: null },
  { name: "retry", queued: ["primary"], status: 500, sends: 1, decodes: 1, trips: "sealed",
    outbox: { attempts: 1, finished: 0 }, delay: 20 },
  { name: "exhausted", queued: ["primary"], status: 500, attempts: 4, sends: 1, decodes: 1, trips: "sealed",
    outbox: { attempts: 5, finished: 1 }, delay: null },
  { name: "resaved settings", queued: ["primary"], current: ["primary"], status: 204, sends: 1, decodes: 2,
    trips: "sealed", outbox: { attempts: 1, finished: 1 }, delay: null },
  { name: "removed target", queued: ["primary"], current: ["other"], status: 204, sends: 0, decodes: 2,
    trips: "sealed", outbox: { attempts: 1, finished: 1 }, delay: null },
  { name: "absent from snapshot", queued: ["other"], status: 204, sends: 0, decodes: 1, trips: "none",
    outbox: { attempts: 1, finished: 1 }, delay: null },
];

try {
  const db = await mf.getD1Database("DB");
  const migrations = new URL("migrations/", root);
  for (const file of (await readdir(migrations)).filter(file => file.endsWith(".sql")).sort()) {
    const sql = await readFile(new URL(file, migrations), "utf8");
    const statements = file === "0001_control.sql"
      ? sql.split(/^\s*(?=CREATE |INSERT INTO queue_control)/m) : sql.split(";");
    await db.batch(statements.filter(statement => statement.trim()).map(statement => db.prepare(statement)));
  }
  for (const item of cases) {
    const res = await mf.dispatchFetch("http://fixture/case", {
      method: "POST",
      headers: { authorization: `Bearer ${key}` },
      body: JSON.stringify(item),
      signal: AbortSignal.timeout(45_000),
    });
    assert.ok(res.ok, `${item.name}: ${res.status} ${!res.ok ? await res.text() : ""}`);
    const { idle, delivery, sends, outbox } = await res.json();
    const rest = item.trips === "sealed" ? ["first:sealed"] : [];
    const finish = baseline ? ["run:finalize", "first:delay"] : ["batch:finalize+delay"];
    assert.deepEqual(notification(delivery.trips).sort(), ["first:claim", ...rest, ...finish].sort(),
      `${item.name}: round trips`);
    assert.deepEqual(notification(idle.trips).sort(), ["first:claim", "first:delay"].sort(),
      `${item.name}: idle tick`);
    const decodes = item.decodes + (baseline && item.trips === "sealed" && item.decodes === 1 ? 1 : 0);
    assert.equal(delivery.decodes - idle.decodes, decodes, `${item.name}: decodes`);
    assert.equal(sends.length, item.sends, `${item.name}: sends`);
    assert.equal(outbox.length, 1, `${item.name}: outbox rows`);
    const [row] = outbox;
    assert.equal(row.attempts, item.outbox.attempts, `${item.name}: attempts`);
    assert.equal(row.finished, item.outbox.finished, `${item.name}: finished`);
    if (item.outbox.finished) {
      assert.equal(row.sealed, "", `${item.name}: sealed cleared`);
      assert.equal(row.message, "", `${item.name}: message cleared`);
    } else {
      assert.notEqual(row.sealed, "", `${item.name}: sealed kept`);
      assert.notEqual(row.message, "", `${item.name}: message kept`);
      assert.ok(row.wait > item.delay - 3 && row.wait <= item.delay, `${item.name}: retry wait ${row.wait}`);
    }
    const [delay = null] = delivery.delays;
    assert.equal(delivery.delays.length, 1, `${item.name}: delay reads`);
    if (item.delay === null) assert.equal(delay, null, `${item.name}: delay`);
    else assert.ok(delay > item.delay - 3 && delay <= item.delay, `${item.name}: delay ${delay}`);
  }
  console.log(`notify tail (${mode}): ok`);
} finally {
  await mf.dispose();
}
