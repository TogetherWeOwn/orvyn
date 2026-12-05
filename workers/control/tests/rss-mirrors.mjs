import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

// Invoke with a Wrangler executable or an isolated fixture site's HTTPS URL.
// For a sequential comparison, pass "baseline" and its built Control directory.
const [target, mode, controlDir] = process.argv.slice(2);
const root = new URL("../", import.meta.url);
const remote = target.startsWith("https://");
const key = remote ? process.env.RSS_PROOF_KEY : randomBytes(32).toString("hex");
const baseline = mode === "baseline";
assert.ok(key, "missing fixture key");

const entry = (id, title) => ({
  id: createHash("sha256").update(id).digest("base64url"), title, result: "no_accept_rule", category: null,
});
const primary = [entry("a", "Primary ID winner"), entry("b", "Primary link winner"), entry("c", "Primary only")];
const mirrors = [entry("e", "First mirror winner"), entry("f", "Second mirror only"), entry("g", "Third mirror only")];

function verify(name, result, entries, unavailable, count = 4) {
  assert.equal(result.status, unavailable === count ? 502 : 200, `${name}: ${JSON.stringify(result.body)}`);
  const expectedRequests = Array.from({ length: count }, (_, i) => `GET https://index.example.net/${name}/${i}`);
  assert.deepEqual(result.requests, expectedRequests, name);
  assert.equal(result.maxInFlight, baseline || count === 1 ? 1 : 2, name);
  assert.ok(result.fetchMs > 0, name);
  if (unavailable === count) {
    assert.equal(result.body.status, false);
    assert.equal(result.body.error, "Could not read the saved RSS or Atom feed");
  } else {
    assert.deepEqual(result.body, { entries, truncated: false, unavailable_sources: unavailable }, name);
  }
}

let mf;
try {
  if (!remote) {
    const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
    const build = new URL("build/", controlDir ? pathToFileURL(controlDir + "/") : root);
    const modules = await Promise.all([
      ["ESModule", "tests/rss-mirrors-fixture.mjs", new URL("tests/rss-mirrors-fixture.mjs", root)],
      ["ESModule", "build/index.js", new URL("index.js", build)],
      ["CompiledWasm", "build/index_bg.wasm", new URL("index_bg.wasm", build)],
    ].map(async ([type, path, source]) => ({
      type, path: fileURLToPath(new URL(path, root)), contents: await readFile(source),
    })));
    mf = new Miniflare(convertV4MiniflareOptions({
      handleStructuredLogs() {},
      workers: [{
        name: "rss-mirrors", compatibilityDate: "2026-04-01", compatibilityFlags: ["nodejs_compat"], modules,
        bindings: { PROOF_KEY: key, CONFIG_KEY: randomBytes(32).toString("base64") },
        d1Databases: { DB: "rss-mirrors" },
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
  const request = { method: "POST", headers: { authorization: `Bearer ${key}` }, signal: AbortSignal.timeout(45_000) };
  const response = remote ? await fetch(target, request) : await mf.dispatchFetch("http://fixture/", request);
  assert.ok(response.ok, `RSS mirrors fixture returned ${response.status} ${!response.ok ? await response.text() : ""}`);
  const receipt = await response.json();
  assert.equal(receipt.equal.length, 5);
  for (const result of receipt.equal) verify("equal", result, [...primary, ...mirrors], 0);
  verify("skewed", receipt.skewed, [...primary, ...mirrors], 0);
  assert.equal(receipt.skewed.completed[0], baseline ? 0 : 1, "mirror must finish before the primary in the overlapping run");
  verify("degraded", receipt.degraded, [entry("a", "Duplicate ID"), entry("d", "Duplicate link"), ...mirrors], 1);
  verify("unavailable", receipt.unavailable, [], 4);
  verify("single", receipt.single, primary, 0, 1);
  assert.deepEqual(receipt.ledger, [{
    feed: "fixture", item: "existing", seen: 123, retry_after: 456, title: "Existing activity", outcome: "fetch_failed",
  }]);
  const samples = receipt.equal.map(({ fetchMs }) => fetchMs);
  const medianFetchMs = samples.toSorted((a, b) => a - b)[2];
  if (["all", "queue"].includes(mode)) console.log(`RSS mirrors fixture passed (${medianFetchMs} ms median)`);
  else console.log(JSON.stringify({ ...receipt, medianFetchMs }));
} finally {
  await mf?.dispose();
}
