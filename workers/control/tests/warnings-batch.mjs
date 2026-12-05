// Run after building Control: node workers/control/tests/warnings-batch.mjs <wrangler-bin>
import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(process.argv[2]))("miniflare");
const root = new URL("../", import.meta.url);
const module = async (type, file) => ({
  type, path: fileURLToPath(new URL(file, root)), contents: await readFile(new URL(file, root)),
});
const configKey = randomBytes(32).toString("base64");
const apiKey = randomBytes(16).toString("hex");
const runtime = new Miniflare(convertV4MiniflareOptions({
  handleStructuredLogs() {},
  workers: [{
    name: "warnings-batch",
    compatibilityDate: "2026-04-01",
    modulesRoot: fileURLToPath(root),
    modules: await Promise.all([
      module("ESModule", "tests/warnings-batch-fixture.mjs"),
      module("ESModule", "build/index.js"),
      module("CompiledWasm", "build/index_bg.wasm"),
    ]),
    bindings: { API_KEY: apiKey, CONFIG_KEY: configKey, CF_ACCESS_DEV_BYPASS: "true" },
    d1Databases: { DB: "warnings-batch" },
    r2Buckets: { STAGING: "warnings-batch", COMPLETED: "warnings-batch" },
  }],
}));

async function seal(config) {
  const key = await crypto.subtle.importKey("raw", Buffer.from(configKey, "base64"), "AES-GCM", false, ["encrypt"]);
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const data = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, new TextEncoder().encode(JSON.stringify(config)));
  return Buffer.from([...iv, ...new Uint8Array(data)]).toString("base64");
}

try {
  const db = await runtime.getD1Database("DB");
  const migrations = new URL("migrations/", root);
  for (const file of (await readdir(migrations)).filter(file => file.endsWith(".sql")).sort()) {
    const sql = await readFile(new URL(file, migrations), "utf8");
    const statements = file === "0001_control.sql"
      ? sql.split(/^\s*(?=CREATE |INSERT INTO queue_control)/m) : sql.split(";");
    await db.batch(statements.filter(statement => statement.trim()).map(statement => db.prepare(statement)));
  }

  const now = Math.floor(Date.now() / 1000);
  const dayStart = now - now % 86400;
  const minute = Math.floor(now / 60);
  const setup = async (config) => {
    const sealed = await seal(config);
    await db.prepare("INSERT OR REPLACE INTO configuration (id, sealed) VALUES (1, ?)").bind(sealed).run();
    return sealed;
  };
  const get = async (path) => {
    const response = await runtime.dispatchFetch(`http://localhost${path}`, {
      headers: { "X-API-Key": apiKey },
    });
    if (response.status !== 200) assert.fail(`${path}: ${response.status} ${await response.text()}`);
    const calls = Number(response.headers.get("x-d1-calls"));
    const configReads = Number(response.headers.get("x-config-reads"));
    return { body: await response.json(), calls, configReads, queries: JSON.parse(response.headers.get("x-d1-queries")) };
  };
  // System alerts carry the request time as their finish time.
  const shape = ({ alerts }) => alerts.map(({ finished, failure_ref, ...alert }) => {
    if (alert.state === "failed") assert.match(failure_ref, /^j-/);
    if (alert.category === "System") assert.ok(Math.abs(finished - now) < 120 || alert.id === "api-credentials");
    return alert;
  });
  const base = {
    destination: { kind: "r2" }, completed_path: "", categories: ["default"],
    monthly_quota_bytes: 1000, quota_period: "daily", servers: [],
    helpful_warnings: true, api_warnings: true, log_level: "warn",
    alerts: { failures: true, completions: false, categories: [] },
  };
  const sealed = await setup(base);
  const revision = createHash("sha256").update(sealed).digest().subarray(0, 12).toString("base64url");
  await db.batch([
    db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, hidden, finished, attempt)
      VALUES ('done', 'quota fixture', 'default', 0, 2000, 'completed', 0, ?1, 1),
             ('bad', 'failed fixture', 'default', 0, 10, 'failed', 0, ?1, 1),
             ('seen', 'dismissed fixture', 'default', 0, 10, 'failed', 0, ?1, 1)`).bind(now),
    db.prepare("INSERT INTO dismissed_warnings (id) VALUES (?)").bind(`seen-1-${now}`),
    db.prepare("INSERT INTO diagnostic_events (minute, event, status, elapsed_ms, hits) VALUES (?, 'credential_rejected', 401, 1, 1)")
      .bind(minute),
  ]);

  const system = (id, name, dismiss) => ({
    id, dismiss_id: dismiss, name, category: "System", state: "warning", failure: null,
  });
  const providers = system("providers", "No enabled Usenet provider", `system-providers-${revision}`);
  const quota = system("quota", "Download quota reached", `system-quota-${dayStart}`);
  const credentials = system("api-credentials", "API credential rejected", `system-api-credentials-${minute}`);
  const failed = {
    id: "bad", dismiss_id: `bad-1-${now}`, name: "failed fixture", category: "default", state: "failed", failure: null,
  };
  const check = (result, expected, calls) => {
    assert.deepEqual(shape(result.body), expected);
    assert.ok(result.calls <= calls, `${result.calls} D1 calls, expected at most ${calls}: ${result.queries.join(" | ")}`);
    assert.equal(result.configReads, 1, "configuration is read once");
  };

  // Provider, quota and credential alerts with a dismissed job: sealed read, one batch, dismissal lookup.
  check(await get("/api/warnings"), [failed, providers, quota, credentials], 3);
  // The compatible route reports the same names through the same reads.
  const compatible = await get("/api?mode=warnings&output=json&apikey=" + apiKey);
  assert.deepEqual(compatible.body, {
    warnings: ["failed fixture", "No enabled Usenet provider", "Download quota reached", "API credential rejected"],
  });
  assert.ok(compatible.calls <= 3 && compatible.configReads === 1);

  // A disabled quota schedule drops the quota alert even though usage is fetched in the batch.
  await db.prepare("UPDATE queue_control SET quota_enabled = 0").run();
  check(await get("/api/warnings"), [failed, providers, credentials], 3);
  await db.prepare("UPDATE queue_control SET quota_enabled = 1").run();

  // Dismissed system alerts drop out of the result.
  await db.prepare("INSERT INTO dismissed_warnings (id) VALUES (?), (?)").bind(quota.dismiss_id, credentials.dismiss_id).run();
  check(await get("/api/warnings"), [failed, providers], 3);

  // A configured provider and a quota below its limit leave only the job alert, in a single batch.
  await setup({
    ...base, monthly_quota_bytes: 1_000_000,
    servers: [{ host: "news.example.net", port: 563, connections: 1, transport: { mode: "direct_tls" } }],
    api_warnings: false,
  });
  check(await get("/api/warnings"), [failed], 2);

  // Every optional warning off: configuration read plus one job query.
  await setup({ ...base, helpful_warnings: false, api_warnings: false, monthly_quota_bytes: 0 });
  check(await get("/api/warnings"), [failed], 2);
  console.log("Warnings read in at most three D1 calls with one configuration read");
} finally {
  await runtime.dispose();
}
