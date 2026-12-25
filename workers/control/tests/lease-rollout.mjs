import assert from "node:assert/strict";
import { createCipheriv, createHash, randomBytes } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { crc32 } from "node:zlib";
import { migrate } from "./migrations.mjs";

const root = new URL("../", import.meta.url);
const current = fileURLToPath(new URL("articles-build", root));
const configKey = randomBytes(32);

function seal(settings) {
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", configKey, nonce);
  return Buffer.concat([nonce, cipher.update(JSON.stringify(settings)), cipher.final(), cipher.getAuthTag()])
    .toString("base64");
}
const digest = (sealed) => createHash("sha256").update(sealed).digest("hex").slice(0, 32);

const refusals = { auth: "502 permission denied", limit: "502 too many connections", outage: "close" };

const cleared = "state = 'completed', running = 0, cleanup = 0, snapshot = NULL";
/// What happens to the job before its failed login is reported. `stored`: its settings are still
/// in the database. `read`: the original object has read the replacement's settings since.
const changes = {
  "still running": { stored: true },
  "restarted with the same settings": { job: cleared, again: true, stored: true },
  cleared: { job: cleared, stored: true },
  "cleared, new login saved": { job: cleared, login: true },
  "waiting for cleanup, new login saved": { job: "state = 'completed', running = 0, cleanup = 1", login: true, stored: true },
  "restarted with a new login": { job: cleared, login: true, again: true },
  "restarted with a new login that was read": { job: cleared, login: true, again: true, read: true },
};

/// Every case that a failed login's report can meet: when the job changed, whether the original
/// object then restarted, and how many of its next reads of the settings fail.
const cases = Object.keys(changes).flatMap((change) =>
  (changes[change].job ? ["before the login ended", "after the report left"] : [""]).flatMap((when) =>
    [false, true].flatMap((restarts) =>
      [0, 1, 1e9].map((faults) => ({ change, when, restarts, faults })))));

/// Reports failed logins from a lane object of the build `lane` to an original object of the build
/// `original`, which restarts as `restarted`. Returns for every case what the next batches of the
/// account that failed and of another one on the same host met:
/// - right: exactly those that the provider refused are held back;
/// - lost: neither is;
/// - narrow: a running job's connection limit holds back its own account alone;
/// - wrong: an account that did not fail is held back.
export async function reportFailures(wrangler, { lane = current, original = current, restarted = original, legacy = false, only = () => true }) {
  const results = await Promise.all(Object.keys(refusals).map((kind) =>
    run(wrangler, kind, { lane, original, restarted, legacy }, cases.filter(only))));
  return results.flat();
}

/// Checks what a failed login holds back when the lane object that met it and the provider's
/// original object run different versions. In the pairs below it is never an account that did not
/// fail, but some reports start no cooldown. Not checked is an older original object that gets a
/// refused login in `failure`, which can hold back another account.
///
/// `older` is the directory of the articles build of a version from before cooldowns were
/// reported. Without one, a lane object of this version stands in for the older lane objects. To
/// check against a real one, build the older version's articles Worker as
/// `.github/scripts/build-workers.sh` does, keep a copy of its `articles-build`, and run this from
/// the root of a checkout whose own `articles-build` is built:
///
///   node workers/control/tests/lease-rollout.mjs "$wrangler" "$older"
export async function assertLeaseRollout(wrangler, older) {
  const orders = {
    "same version": {},
    "older lane": { lane: older, legacy: !older },
    ...(older && {
      "older lane, original updated on its restart": { lane: older, original: older, restarted: current, only: ({ restarts }) => restarts },
      "older original": { original: older },
      "older original, updated on its restart": { original: older, restarted: current, only: ({ restarts }) => restarts },
      "original rolled back on its restart": { restarted: older, only: ({ restarts }) => restarts },
    }),
  };
  const wrong = [];
  const verdicts = { right: 0, lost: 0 };
  for (const [order, builds] of Object.entries(orders)) {
    const modern = !builds.lane && !builds.legacy;
    for (const result of await reportFailures(wrangler, builds)) {
      const { kind, change, when, restarts, faults, stale, verdict, status, failed, stopped, report } = result;
      verdicts[verdict] += 1;
      const check = (label, actual, expected) => {
        try {
          assert.deepEqual(actual, expected);
        } catch {
          const name = [order, kind, change, when, restarts && "original restarts", faults && `${faults === 1 ? "one read" : "every read"} fails`];
          wrong.push(`${name.filter(Boolean).join(", ")}: ${label} ${JSON.stringify(actual)}, expected ${JSON.stringify(expected)}`);
        }
      };
      // Original objects of an older version find a refused login nowhere but in `failure`.
      if (modern) {
        const named = { auth: [undefined, "Auth"], limit: [undefined, "Limit"], outage: ["Other", undefined] }[kind];
        check("failure and refused login named", [report.failure, report.refused], named);
      }
      // The report always arrives after the restart.
      const receiver = (restarts && builds.restarted) || builds.original;
      if (modern && older && receiver === older) {
        if (kind === "outage") check("cooldown is right or lost", ["right", "lost"].includes(verdict), true);
        else check("cooldown", verdict, "lost");
        continue;
      }
      // An older lane object names only its settings. The original object knows them from the
      // database, or from before when it neither restarted nor read others for the job.
      const { stored, read } = changes[change];
      const known = modern || (stored && !faults) || (!restarts && !read);
      check("cooldown", verdict, known ? "right" : "lost");
      check("answer", status, faults ? 500 : stale ? 409 : 503);
      check("failed reads", failed.length > 0, faults > 0);
      if (modern && stale) check("stopped job's next batch", stopped, [409, []]);
    }
  }
  assert.deepEqual(wrong, [], `lease rollout\n${wrong.join("\n")}`);
  const { right, lost } = verdicts;
  process.stdout.write(`Lease reports in the checked version pairs: ${right + lost} as expected, ${right} started the right cooldown, ${lost} started none\n`);
}

async function run(wrangler, kind, { lane, original, restarted, legacy }, chosen) {
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(wrangler))("miniflare");
  const load = async (path, from, type = "ESModule") =>
    ({ type, path: fileURLToPath(new URL(path, root)), contents: await readFile(from ?? new URL(path, root)) });
  const modules = await Promise.all([
    load("tests/lease-rollout-fixture.mjs"),
    load("tests/article-batches-fixture.mjs"),
    ...Object.entries({ articles: current, lane, original, restarted }).flatMap(([name, build]) => [
      load(`${name}-build/index.js`, `${build}/index.js`),
      load(`${name}-build/index_bg.wasm`, `${build}/index_bg.wasm`, "CompiledWasm"),
    ]),
  ]);
  for (const module of modules.filter(({ path }) => path.endsWith("-build/index.js"))) {
    const contents = module.contents.toString();
    module.contents = contents.replace('"cloudflare:sockets"', '"../tests/article-batches-fixture.mjs"');
    assert.notEqual(module.contents, contents, "the fixture replaces the provider's sockets");
  }

  const logins = [];
  let onLogin;
  let onReport;
  let report;
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "lease-rollout", compatibilityDate: "2026-04-01", modules,
      bindings: { CONFIG_KEY: configKey.toString("base64"), BYOB_READS: "1", LEGACY_LANE: legacy ? "1" : "0" },
      d1Databases: { DB: "lease-rollout" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
      async outboundService(request) {
        const event = new URL(request.url).hostname.split(".")[0];
        const detail = await request.json();
        if (event === "login") {
          logins.push(detail.user);
          return new Response(await onLogin?.() ?? "");
        }
        if (event === "reporting") return new Response(String(await onReport()));
        if (event === "reported") report = detail;
        if (event !== "news") return new Response(null, { status: 204 });
        const crc = crc32(Buffer.from("abc")).toString(16).padStart(8, "0");
        return new Response(Buffer.from(`222 0 ${detail.id}\r\n=ybegin line=128 size=3 name=a.txt\r\n\x8b\x8c\x8d\r\n=yend size=3 crc32=${crc}\r\n.\r\n`, "latin1"));
      },
    }],
  }));
  try {
    const db = await mf.getD1Database("DB");
    await migrate(db, wrangler);
    const providers = await mf.getDurableObjectNamespace("PROVIDERS");
    const configure = (sealed) =>
      db.prepare("INSERT INTO configuration (id, sealed) VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET sealed = excluded.sealed").bind(sealed).run();
    const start = (id, sealed) => db.batch([
      db.prepare("UPDATE jobs SET running = 0 WHERE id <> ?").bind(id),
      db.prepare("INSERT OR IGNORE INTO jobs (id, name, category, priority, bytes) VALUES (?1, ?1, 'fixture', 0, 3)").bind(id),
      db.prepare("UPDATE jobs SET state = 'active', running = 1, started = 1, cleanup = 0, snapshot = ? WHERE id = ?").bind(sealed, id),
    ]);
    const object = async (name, route, body) => {
      const response = await providers.get(providers.idFromName(name))
        .fetch(`https://provider.internal/${route}`, { method: "POST", body: JSON.stringify(body) });
      await response.arrayBuffer();
      return response.status;
    };
    const batch = (job, sealed) => ({ job, server: 0, ids: [`<${job}>`], snapshot: digest(sealed), lanes: 1 });

    const results = [];
    for (const [index, { change, when, restarts, faults }] of chosen.entries()) {
      const { job, login, again, read } = changes[change];
      // Every case has a provider and jobs of its own.
      const host = `case-${index}.example.net`;
      const id = `job-${index}`;
      const settings = (username) => seal({ servers: [{
        host, port: 563, connections: 4, login: { username, password: "synthetic" },
        transport: { mode: "direct_tls" }, policy: { outage_backoff_seconds: 60 },
      }] });
      const [failing, other] = [settings("failing"), settings("other")];
      const original = async (job, sealed) => {
        const from = logins.length;
        const deadline = Date.now() + 30_000;
        let status;
        while ((status = await object(host, "original", batch(job, sealed))) === 429) {
          assert.ok(Date.now() < deadline, `${job}: the original object answers`);
          await setTimeout(50);
        }
        return [status, logins.slice(from)];
      };
      const happen = async () => {
        if (login) await configure(other);
        if (job) await db.prepare(`UPDATE jobs SET ${job} WHERE id = ?`).bind(id).run();
        if (again) await start(id, login ? other : failing);
        if (read) assert.deepEqual(await original(id, other), [200, ["other"]], "the replacement's batch is read");
        if (restarts) await object(host, "fixture-restart");
      };
      const late = when === "after the report left";
      await configure(failing);
      await start(id, failing);
      report = undefined;
      onLogin = async () => {
        onLogin = undefined;
        if (!late) await happen();
        return refusals[kind];
      };
      onReport = async () => {
        if (late) await happen();
        return faults;
      };
      const send = () => object(`${host}#1`, "lane", { ...batch(id, failing), shard: 1, shards: 2 });
      assert.equal(await send(), 200, "the batch whose login failed ends without articles");
      assert.ok(report, "the lane object reports the failed login");
      const stale = Boolean(job && !(again && !login));
      let stopped;
      if (stale) {
        const from = logins.length;
        stopped = [await send(), logins.slice(from)];
      }

      const held = {};
      for (const [account, sealed] of Object.entries({ failing, other })) {
        await start(`${id}-${account}`, sealed);
        const answer = await original(`${id}-${account}`, sealed);
        held[account] = answer[0] === 503;
        assert.deepEqual(answer, held[account] ? [503, []] : [200, [account]], `${id}: the next batch is read or held back`);
      }
      // A connection limit holds back the host only while the job that met it is known to run.
      const everyone = kind === "limit" && !stale && !faults;
      const verdict = !held.failing ? (held.other ? "wrong" : "lost")
        : held.other === (kind === "outage" || everyone) ? "right" : held.other ? "wrong" : "narrow";
      const { status, failed, ...sent } = report;
      results.push({ kind, change, when, restarts, faults, stale, verdict, status, failed, stopped, report: sent });
    }
    return results;
  } finally {
    await mf.dispose();
  }
}

if (import.meta.main) await assertLeaseRollout(...process.argv.slice(2));
