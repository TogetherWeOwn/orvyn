import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

export async function assertStagingFinish(target, mode = "candidate", controlDir) {
  assert.ok(["baseline", "candidate"].includes(mode));
  const root = new URL("../", import.meta.url);
  const remote = target.startsWith("https://");
  const key = remote ? process.env.STAGING_FINISH_PROOF_KEY : randomBytes(32).toString("hex");
  assert.ok(key);
  const nzbHash = "e14cf19cf2b9a70f16ae7edff5735dafad0e6f48da2b2de6d6f57594363761ea";
  let mf;
  try {
    if (!remote) {
      const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
      const build = new URL("build/", controlDir ? pathToFileURL(controlDir + "/") : root);
      const modules = await Promise.all([
        ["ESModule", new URL("tests/staging-finish-fixture.mjs", root), "tests/staging-finish-fixture.mjs"],
        ["ESModule", new URL("index.js", build), "build/index.js"],
        ["CompiledWasm", new URL("index_bg.wasm", build), "build/index_bg.wasm"],
      ].map(async ([type, url, path]) => ({
        type, path: fileURLToPath(new URL(path, root)), contents: await readFile(url),
      })));
      mf = new Miniflare(convertV4MiniflareOptions({
        handleStructuredLogs() {},
        workers: [{
          name: "staging-finish", compatibilityDate: "2026-04-01", modules,
          bindings: { PROOF_KEY: key },
          d1Databases: { DB: "staging-finish" },
          r2Buckets: { STAGING: "staging-finish-input", COMPLETED: "staging-finish-output" },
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

    for (const [name, count] of Object.entries({ empty: 0, single: 1, full: 128, several: 257, retry: 129, cancel: 129 })) {
      const init = { method: "POST", headers: { authorization: `Bearer ${key}` }, signal: AbortSignal.timeout(90_000) };
      const path = `/${name}`;
      const res = remote ? await fetch(target + path, init) : await mf.dispatchFetch("http://fixture" + path, init);
      assert.ok(res.ok, `${path}: ${res.status} ${!res.ok ? await res.text() : ""}`);
      const { trace, failedKeys, interrupted, row, keys, neighbors, retainedHash, stagedIndex } = await res.json();
      const prefix = "_staging/job-" + name.padEnd(22, "a") + "-";
      const seeded = Array.from({ length: count }, (_, i) => `${prefix}d0/${String(i).padStart(3, "0")}`);
      const page = (list, truncated) => ({ list, truncated, prefix, limit: 128, cursor: null });
      const expected = [];
      for (let offset = 0; offset < seeded.length; offset += 128) {
        const deleted = seeded.slice(offset, offset + 128);
        const listed = page(deleted.length, offset + deleted.length < seeded.length);
        expected.push(listed);
        if (name === "retry" && !listed.truncated) expected.push(listed);
        expected.push({ deleted });
      }
      if (count === 0 || mode === "baseline") expected.push(page(0, false));
      assert.deepEqual(trace, expected, name);
      assert.deepEqual(keys, [], name);
      assert.deepEqual(neighbors, ["keep", "keep"], name);
      assert.equal(stagedIndex, false, name);
      assert.equal(retainedHash, name === "cancel" ? null : nzbHash, name);
      assert.deepEqual([row.state, row.running, row.cleanup], [name === "cancel" ? "deleted" : "failed", 0, 0], name);
      assert.ok(row.finished, name);
      if (name === "retry") {
        assert.deepEqual(failedKeys, seeded.slice(128));
        assert.deepEqual(interrupted, {
          failed: true, row: { state: "failed", running: 0, cleanup: 1, finished: null },
          keys: failedKeys, retainedHash: nzbHash, stagedIndex: false,
        });
      } else {
        assert.deepEqual(failedKeys, [], name);
        assert.equal(interrupted, null, name);
      }
      console.log(JSON.stringify({ mode, case: name, lists: trace.filter(entry => "list" in entry).map(entry => entry.list),
        deleted: trace.flatMap(entry => entry.deleted ?? []).length, retainedHash }));
    }
  } finally {
    await mf?.dispose();
  }
}

if (import.meta.main) await assertStagingFinish(...process.argv.slice(2));
