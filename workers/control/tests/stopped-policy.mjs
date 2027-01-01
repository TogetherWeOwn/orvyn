import assert from "node:assert/strict";
import { createCipheriv, createHash, randomBytes } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { crc32 } from "node:zlib";
import { migrate } from "./migrations.mjs";

const root = new URL("../", import.meta.url);
const configKey = randomBytes(32);

function seal(settings) {
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", configKey, nonce);
  return Buffer.concat([nonce, cipher.update(JSON.stringify(settings)), cipher.final(), cipher.getAuthTag()])
    .toString("base64");
}
const digest = (sealed) => createHash("sha256").update(sealed).digest("hex").slice(0, 32);

const refusals = { outage: "close", auth: "502 permission denied", limit: "502 too many connections" };
const usual = { outage_backoff_seconds: 60 };

/// The policy that is saved while the batch runs, and how many seconds its failure then holds the
/// endpoint back.
const policies = {
  "backoff off": { policy: { outage_backoff_seconds: 0 }, seconds: 0 },
  "backoff shortened": { policy: { outage_backoff_seconds: 20 }, seconds: 20 },
  "backoff lengthened": { policy: { outage_backoff_seconds: 90 }, seconds: 90 },
  "penalties off": { policy: { ...usual, disable_penalties: true }, seconds: 0 },
  "policy unchanged": { policy: usual, seconds: 60 },
};

const outages = Object.entries(policies).flatMap(([name, saved]) =>
  ["stopped", "replaced", "running"].map((job) => ({ kind: "outage", name, job, ...saved })));
const cases = [
  ...outages,
  // Without a live policy for the endpoint, the one that the failed batch read with counts.
  { kind: "outage", name: "server removed", job: "stopped", policy: usual, elsewhere: true, seconds: 60 },
  { kind: "outage", name: "live settings unreadable", job: "stopped", policy: usual, failing: "live", seconds: 60 },
  { kind: "auth", name: "refused login", job: "stopped", policy: usual, seconds: 300, alone: true },
  { kind: "auth", name: "refused login", job: "replaced", policy: usual, seconds: 300, alone: true },
  { kind: "limit", name: "connection limit, backoff off", job: "replaced", policy: { outage_backoff_seconds: 0 }, seconds: 60, alone: true },
  { kind: "outage", name: "job unreadable", job: "stopped", policy: usual, failing: "job", status: 500 },
].flatMap((one) => [false, true].map((cold) => ({ ...one, cold })));

const faults = [
  { kind: "auth", drop: "before", seconds: 300, alone: true },
  { kind: "auth", drop: "always" },
  { kind: "limit", drop: "before" },
  { kind: "limit", drop: "after" },
  { kind: "limit", drop: "after", cold: true },
  { kind: "limit", drop: "after", legacy: true },
  { kind: "limit", drop: "always" },
  { kind: "outage", failing: "job", seconds: 0, warm: true },
];

/// Checks that a failure which a lane object reports after its job stopped or was replaced holds
/// the provider back as the live policy says, whether or not the original object still has the
/// job's settings. `build` is the articles build to test.
export async function assertStoppedPolicy(wrangler, build = fileURLToPath(new URL("articles-build", root))) {
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(wrangler))("miniflare");
  const load = async (path, from, type = "ESModule") =>
    ({ type, path: fileURLToPath(new URL(path, root)), contents: await readFile(from ?? new URL(path, root)) });
  const modules = await Promise.all([
    load("tests/stopped-policy-fixture.mjs"),
    load("tests/article-batches-fixture.mjs"),
    ...["articles", "lane", "original", "restarted"].flatMap((name) => [
      load(`${name}-build/index.js`, `${build}/index.js`),
      load(`${name}-build/index_bg.wasm`, `${build}/index_bg.wasm`, "CompiledWasm"),
    ]),
  ]);
  for (const module of modules.filter(({ path }) => path.endsWith("-build/index.js"))) {
    const contents = module.contents.toString();
    module.contents = contents.replace('"cloudflare:sockets"', '"../tests/article-batches-fixture.mjs"');
    assert.notEqual(module.contents, contents, "the fixture replaces the provider's sockets");
  }
  let lost = 0;
  let onLogin;
  let onReport;
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs({ message }) {
      if (message.includes("provider_failure_report_lost")) lost += 1;
    },
    workers: [{
      name: "stopped-policy", compatibilityDate: "2026-04-01", modules,
      bindings: { CONFIG_KEY: configKey.toString("base64"), BYOB_READS: "1" },
      d1Databases: { DB: "stopped-policy" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
      async outboundService(request) {
        const event = new URL(request.url).hostname.split(".")[0];
        const detail = await request.json();
        if (event === "login") return new Response(await onLogin?.() ?? "");
        if (event === "report") return new Response(JSON.stringify(onReport()));
        const crc = crc32(Buffer.from("abc")).toString(16).padStart(8, "0");
        return new Response(Buffer.from(`222 0 ${detail.id}\r\n=ybegin line=128 size=3 name=a.txt\r\n\x8b\x8c\x8d\r\n=yend size=3 crc32=${crc}\r\n.\r\n`, "latin1"));
      },
    }],
  }));
  const wrong = [];
  try {
    const db = await mf.getD1Database("DB");
    await migrate(db, wrangler);
    const providers = await mf.getDurableObjectNamespace("PROVIDERS");
    const pass = async (seconds) => (await mf.dispatchFetch(`https://fixture/?seconds=${seconds}`)).json();
    const configure = (sealed) =>
      db.prepare("INSERT INTO configuration (id, sealed) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET sealed = excluded.sealed").bind(sealed).run();
    const start = (id, sealed) => db.batch([
      db.prepare("UPDATE jobs SET running = 0 WHERE id <> ?").bind(id),
      db.prepare("INSERT OR IGNORE INTO jobs (id, name, category, priority, bytes) VALUES (?1, ?1, 'fixture', 0, 3)").bind(id),
      db.prepare("UPDATE jobs SET state = 'active', running = 1, started = 1, cleanup = 0, snapshot = ? WHERE id = ?").bind(sealed, id),
    ]);
    const checks = cases.concat(faults.map((fault) => ({
      name: fault.drop ?? "backoff disabled after warmup", job: "running", policy: usual, ...fault,
    })));
    for (const [index, test] of checks.entries()) {
      const { kind, name, job, policy, seconds, alone, elsewhere, failing, status, cold, drop, warm, legacy } = test;
      const limit = drop && kind === "limit";
      const host = `case-${index}.example.net`;
      const id = `job-${index}`;
      const settings = (username, policy, at = host) => seal({ servers: [{
        host: at, port: 563, connections: 4, login: { username, password: "synthetic" }, transport: { mode: "direct_tls" }, policy,
      }] });
      const send = async (object, route, body) => {
        const response = await providers.get(providers.idFromName(object))
          .fetch(`https://provider.internal/${route}`, { method: "POST", body: JSON.stringify(body) });
        await response.arrayBuffer();
        return response.status;
      };
      const batch = (job, sealed) => ({ job, server: 0, ids: [`<${job}>`], snapshot: digest(sealed), lanes: 1 });
      const label = `${kind} ${name}, job ${job}, ${cold ? "restarted" : "warm"} original object`;
      const check = (what, actual, expected) => {
        if (actual !== expected) wrong.push(`${label}: ${what} ${actual}, expected ${expected}`);
      };

      const before = settings("first", usual);
      await configure(before);
      await start(id, before);
      const lane = (pair = false) => send(`${host}#1`, "lane", {
        ...batch(id, before), ...(pair && { ids: ["<one>", "<two>"] }), shard: 1, shards: 2,
      });
      const leaseResponse = async (shard, holding = 0, cap = 4) => {
        const response = await providers.get(providers.idFromName(host)).fetch("https://provider.internal/lease", {
          method: "POST",
          body: JSON.stringify({
            job: id, server: 0, snapshot: digest(before), shard, shards: 2, holding, cap, limited: 0,
          }),
        });
        const text = await response.text();
        return { status: response.status, granted: response.status === 200 ? JSON.parse(text) : undefined };
      };
      const lease = async (shard, holding = 0, cap = 4) => (await leaseResponse(shard, holding, cap)).status;
      // Two other connections survive the limit. Applying it twice would leave none.
      if (limit) {
        const other = await leaseResponse(2);
        check("other lease", other.status, 200);
        check("other granted", other.granted, 2);
      }
      if (warm) {
        // Reuse the lease but ask for two sockets. The new login fails under
        // the updated policy while the original still remembers the old one.
        check("warmup", await lane(), 200);
        await configure(settings("first", { outage_backoff_seconds: 0 }));
      }
      onLogin = warm || drop ? () => refusals[kind] : async () => {
        onLogin = undefined;
        const login = job === "replaced" ? "second" : "first";
        if (job !== "running") {
          await db.prepare("UPDATE jobs SET state = 'completed', running = 0, snapshot = NULL WHERE id = ?").bind(id).run();
        }
        const saved = settings(login, policy, elsewhere && "elsewhere.example.net");
        await configure(saved);
        if (job === "replaced") await start(id, saved);
        return refusals[kind];
      };
      let reports = 0;
      onReport = () => {
        reports += 1;
        return {
          cold,
          failing,
          legacy,
          attempt: legacy ? reports - 1 : reports,
          drop: drop === "always" ? "before" : (legacy ? reports === 2 : reports === 1) && drop,
        };
      };
      const prior = lost;
      const answer = await lane(limit || warm);
      onLogin = undefined;
      check("reports", reports, drop ? 2 : 1);
      if (drop) {
        check("lost reports", lost - prior, drop === "always" || legacy ? 1 : 0);
        if (limit) {
          if (legacy) {
            // A legacy receiver that answers 404 on /lease-report falls back once to /lease and
            // does not retry a lost reply, so the limit is applied once and allowed stays at 2.
            check("batch", answer, 200);
            check("next lease", await lease(1), 421);
            const next = await leaseResponse(2, 2, 2);
            check("surviving lease", next.status, 200);
            check("surviving granted", next.granted, 1);
          } else {
            check("batch", answer, drop === "always" ? 200 : 429);
            check("next lease", await lease(1), drop === "always" ? 200 : 421);
            if (drop !== "always") {
              const surviving = await leaseResponse(2, 2, 2);
              check("surviving lease", surviving.status, 200);
              check("surviving granted", surviving.granted, 1);
            }
          }
        }
        if (limit || drop === "always") continue;
      }
      const report = await pass(0);
      check("answer", report.status, warm ? 500 : status ?? (job !== "running" ? 409 : seconds ? 503 : 200));
      if (job !== "running") check("leased connections", report.after, report.before);
      if (status) continue;

      // Whether the next batch of a login is held back, once the endpoint is saved with a policy
      // that observes every cooldown.
      let probes = 0;
      const held = async (login) => {
        const probe = `${id}-${probes += 1}`;
        const sealed = settings(login, usual);
        await configure(sealed);
        await start(probe, sealed);
        let answer;
        while ((answer = await send(host, "original", batch(probe, sealed))) === 429) await setTimeout(10);
        assert.ok([200, 503].includes(answer), `${label}: a batch answers ${answer}`);
        return answer === 503;
      };
      let last = 0;
      for (const at of [1, 19, 21, 59, 61, 89, 91, 299, 301]) {
        const { passed } = await pass(at);
        assert.ok(passed < at + 1, `${label}: ${passed} s have passed by ${at} s`);
        if (await held("first")) last = at;
        if (at === 1) check("other login held back", await held("second"), seconds !== 0 && !alone);
      }
      check("seconds held back", last && last + 1, seconds);
      await pass(3_600);
    }
  } finally {
    await mf.dispose();
  }
  assert.deepEqual(wrong, [], `stopped jobs' failures\n${wrong.join("\n")}`);
  process.stdout.write(`Stopped jobs' failures follow the live policy: ${cases.length + faults.length} cases\n`);
}

if (import.meta.main) await assertStoppedPolicy(...process.argv.slice(2));
