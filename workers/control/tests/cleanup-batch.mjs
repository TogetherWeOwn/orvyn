import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

// Mirrors the fixture's cases.
const cases = {
  empty: { count: 0 },
  single: { count: 1 },
  full: { count: 64 },
  over: { count: 65 },
  retry: { count: 65, failDelete: true },
};
const STAGING_PAGE = 64;
const FINAL_PAGE = 24;

const pages = (count, size) => Array.from({ length: Math.ceil(count / size) },
  (_, page) => Math.min(size, count - page * size));

// Runs the queue cleanup against workerd R2 and D1. "baseline" expects one delete call and one
// journal statement per row; "candidate" expects one of each per page. Leftovers must match.
export async function assertCleanupBatch(target, mode = "candidate", controlDir) {
  assert.ok(["baseline", "candidate"].includes(mode));
  const root = new URL("../", import.meta.url);
  const key = randomBytes(32).toString("hex");
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
  const build = new URL("build/", controlDir ? pathToFileURL(controlDir + "/") : root);
  const modules = await Promise.all([
    ["ESModule", new URL("tests/cleanup-batch-fixture.mjs", root), "tests/cleanup-batch-fixture.mjs"],
    ["ESModule", new URL("index.js", build), "build/index.js"],
    ["CompiledWasm", new URL("index_bg.wasm", build), "build/index_bg.wasm"],
  ].map(async ([type, url, path]) => ({
    type, path: fileURLToPath(new URL(path, root)), contents: await readFile(url),
  })));
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "cleanup-batch", compatibilityDate: "2026-04-01", modules,
      bindings: { PROOF_KEY: key },
      d1Databases: { DB: "cleanup-batch" },
      r2Buckets: { STAGING: "cleanup-batch-input", COMPLETED: "cleanup-batch-output" },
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

    const summary = [];
    for (const [name, { count, failDelete = false }] of Object.entries(cases)) {
      const init = { method: "POST", headers: { authorization: `Bearer ${key}` }, signal: AbortSignal.timeout(90_000) };
      const res = await mf.dispatchFetch(`http://fixture/${name}`, init);
      assert.ok(res.ok, `${name}: ${res.status} ${!res.ok ? await res.text() : ""}`);
      const { ticks, interrupted, aborted, audit, neighbors } = await res.json();
      const id = "job-" + name.padEnd(22, "a");
      const staged = `_staging/${id}-d0/`;
      const published = `/failed/${id}/`;

      // Per tick: delete calls and journal statements that touched this job's rows.
      // The tick that hit the injected failure is checked by the interrupted audit instead.
      const work = ticks.filter(tick => !tick.failed).map(({ r2, d1 }) => {
        const calls = (bucket, prefix) => r2.filter(call => call.bucket === bucket && call.keys.some(k => k.startsWith(prefix)));
        const staging = calls("staging", staged);
        const final = calls("completed", published);
        return {
          staging: { keys: staging.reduce((n, call) => n + call.keys.length, 0), r2: staging.length,
            d1: d1.filter(table => table === "staging_uploads").length, multiple: staging.every(call => call.multiple) },
          final: { keys: final.reduce((n, call) => n + call.keys.length, 0), r2: final.length,
            d1: d1.filter(table => table === "final_objects").length, multiple: final.every(call => call.multiple) },
        };
      });
      for (const [stage, size] of [["staging", STAGING_PAGE], ["final", FINAL_PAGE]]) {
        const done = work.map(tick => tick[stage]).filter(tick => tick.keys);
        assert.deepEqual(done.map(tick => tick.keys), pages(count, size), `${name} ${stage} pages`);
        for (const tick of done) {
          const expected = mode === "candidate" ? { r2: 1, d1: 1, multiple: true } : { r2: tick.keys, d1: tick.keys, multiple: false };
          assert.deepEqual({ r2: tick.r2, d1: tick.d1, multiple: tick.multiple }, expected, `${name} ${stage} per page`);
        }
      }

      // Identical leftover audit in both modes.
      assert.deepEqual(audit, { journal: 0, finals: 0, staged: 0, published: 0,
        row: { state: "failed", cleanup: 0, finished: 1 } }, `${name} audit`);
      assert.deepEqual(neighbors, { staging: ["keep", "keep"], completed: "keep", journal: 2 }, `${name} neighbors`);
      assert.equal(aborted, count ? true : null, `${name} multipart abort`);
      if (failDelete) {
        assert.ok(interrupted, `${name} delete failure`);
        assert.deepEqual(interrupted.row, { state: "failed", cleanup: 1, finished: 0 }, name);
        // A failed batch delete keeps the whole page journaled and staged for the retry.
        if (mode === "candidate") {
          assert.deepEqual({ ...interrupted, row: undefined },
            { journal: count, finals: count, staged: count, published: count, row: undefined }, name);
        }
      } else {
        assert.equal(interrupted, null, name);
      }
      const total = stage => work.reduce((sum, tick) => ({ r2: sum.r2 + tick[stage].r2, d1: sum.d1 + tick[stage].d1 }), { r2: 0, d1: 0 });
      const line = { mode, case: name, rows: count, staging: total("staging"), final: total("final"), ticks: ticks.length };
      summary.push(line);
      console.log(JSON.stringify(line));
    }
    return summary;
  } finally {
    await mf.dispose();
  }
}

if (import.meta.main) await assertCleanupBatch(...process.argv.slice(2));
