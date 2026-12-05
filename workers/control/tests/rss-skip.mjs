import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

// Pass the Wrangler executable for local D1, or an isolated fixture site's URL.
// The optional Control directory supplies a separately built baseline bundle.
const [target, mode = "candidate", controlDir] = process.argv.slice(2);
const root = new URL("../", import.meta.url);
const remote = target.startsWith("https://");
const key = remote ? process.env.RSS_PROOF_KEY : randomBytes(32).toString("hex");
let mf;
try {
  if (!remote) {
    const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
    const build = new URL("build/", controlDir ? pathToFileURL(controlDir + "/") : root);
    const modules = await Promise.all([
      ["ESModule", "tests/rss-skip-fixture.mjs", new URL("tests/rss-skip-fixture.mjs", root)],
      ["ESModule", "build/index.js", new URL("index.js", build)],
      ["CompiledWasm", "build/index_bg.wasm", new URL("index_bg.wasm", build)],
    ].map(async ([type, path, source]) => ({
      type, path: fileURLToPath(new URL(path, root)), contents: await readFile(source),
    })));
    mf = new Miniflare(convertV4MiniflareOptions({
      handleStructuredLogs() {},
      workers: [{
        name: "rss-skip", compatibilityDate: "2026-04-01", compatibilityFlags: ["nodejs_compat"], modules,
        bindings: { PROOF_KEY: key, CONFIG_KEY: randomBytes(32).toString("base64") },
        d1Databases: { DB: "rss-skip" },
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
  const request = { method: "POST", headers: { authorization: `Bearer ${key}` },
    signal: AbortSignal.timeout(45_000) };
  const response = remote ? await fetch(target, request) : await mf.dispatchFetch("http://fixture/", request);
  assert.ok(response.ok, `RSS skip fixture returned ${response.status} ${!response.ok ? await response.text() : ""}`);
  const receipt = await response.json();
  assert.equal(receipt.downloads, 0);
  for (const [phase, result] of Object.entries(receipt)) {
    if (phase === "downloads") continue;
    assert.equal(result.rows, 200);
    const expected = mode === "baseline" ? 7 : phase === "short" ? 1 : 2;
    assert.equal(result.writes.length, expected, phase);
    assert.ok(result.writes.every(bytes => bytes <= 256 * 1024), phase);
  }
  console.log(JSON.stringify(receipt));
} finally {
  await mf?.dispose();
}
