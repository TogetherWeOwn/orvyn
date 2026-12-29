import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import { migrate } from "./migrations.mjs";

const root = new URL("../", import.meta.url);
const CONNECTIONS = 4;
const FILES = ["a", "b", "c"];
const ARTICLES = 60;

const modules = (entries) => Promise.all(entries.map(async (path) => ({
  type: path.endsWith(".wasm") ? "CompiledWasm" : "ESModule",
  path: fileURLToPath(new URL(path, root)), contents: await readFile(new URL(path, root)),
})));

/// Downloads through the built Control and Articles Workers from a provider that allows fewer
/// connections than its server is set up with. `refused` checks a provider that allows none, which
/// takes 75 seconds because the retry delays are real.
export async function assertConnectionLimit(wrangler, refused = false) {
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(wrangler))("miniflare");
  const articleModules = await modules(["tests/connection-limit-fixture.mjs", "articles-build/index.js", "articles-build/index_bg.wasm"]);
  const contents = articleModules[1].contents.toString();
  articleModules[1].contents = contents.replace('"cloudflare:sockets"', '"../tests/connection-limit-fixture.mjs"');
  assert.notEqual(articleModules[1].contents, contents, "the fixture replaces the provider's sockets");

  const key = randomBytes(16).toString("hex");
  const CONFIG_KEY = randomBytes(32).toString("base64");
  const compatibilityDate = "2026-04-01";
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "control", compatibilityDate,
      modules: await modules(["entry.mjs", "build/index.js", "build/index_bg.wasm", "archive-build/index.js", "archive-build/index_bg.wasm"]),
      bindings: { API_KEY: key, CONFIG_KEY, CF_ACCESS_DEV_BYPASS: "true", BYOB_READS: "1" },
      d1Databases: { DB: "connection-limit" }, r2Buckets: { STAGING: "staging", COMPLETED: "completed" },
      durableObjects: {
        QUEUE: { className: "QueueCoordinator", useSQLite: true },
        DICTIONARIES: { className: "DictionaryShard", useSQLite: true },
        LANES: { className: "DownloadLane", useSQLite: true },
        PROVIDERS: { className: "ProviderConnections", scriptName: "articles", useSQLite: true },
      },
      workflows: { PIPELINE: { name: "download", className: "DownloadPipeline" } },
      serviceBindings: { ARTICLES: "articles" },
    }, {
      name: "articles", compatibilityDate, modules: articleModules,
      bindings: { CONFIG_KEY, BYOB_READS: "1" }, d1Databases: { DB: "connection-limit" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
    }],
  }));
  try {
    const db = await mf.getD1Database("DB", "control");
    await migrate(db, wrangler);
    const providers = await mf.getDurableObjectNamespace("PROVIDERS", "articles");
    const articles = await mf.getWorker("articles");
    const bucket = await mf.getR2Bucket("COMPLETED", "control");
    const api = async (path, options = {}) => {
      const response = await mf.dispatchFetch(`http://localhost${path}`, {
        ...options, headers: { ...options.headers, "X-API-Key": key },
      });
      const data = await response.json();
      assert.equal(response.status, 200, JSON.stringify(data));
      return data;
    };
    const provider = async (changes = {}) => (await articles.fetch("https://articles.internal/fixture-provider", {
      method: "POST", body: JSON.stringify(changes),
    })).json();
    /// Uses a provider with its own objects, so that no case meets the limit of another one.
    let round = 0;
    const serve = async (name, limit, { lag = 0, article_attempts = 2 } = {}) => {
      await api("/api/settings", { method: "PUT", body: JSON.stringify({
        servers: [{
          host: `${name}.example.net`, port: 563, connections: CONNECTIONS, transport: { mode: "direct_tls" },
          login: { username: "fixture-user", password: randomBytes(12).toString("base64url") },
          policy: { article_attempts },
        }],
        destination: { kind: "r2" }, completed_path: "/media/incoming", categories: ["tv"],
      }) });
      await provider({ round: round += 1, limit, lag, open: 0, most: 0, accepted: 0, refused: 0, bodies: 0 });
    };
    const submit = async (name, count = ARTICLES) => {
      const nzb = `<nzb>${FILES.map((letter) => {
        const file = `${name}-${letter}`;
        return `<file poster="fixture" date="1" subject='"${file}.bin" yEnc'><groups><group>alt.test</group></groups><segments>${
          Array.from({ length: count }, (_, i) => `<segment bytes="1000" number="${i + 1}">${file}-${i}-${count}</segment>`).join("")}</segments></file>`;
      }).join("")}</nzb>`;
      const form = new FormData();
      form.set("name", new File([nzb], `${name}.nzb`, { type: "application/x-nzb" }));
      form.set("pp", "0");
      const upload = new Request("https://fixture/", { method: "POST", body: form });
      const { nzo_ids: [id] } = await api("/api?mode=addfile&cat=tv&output=json", {
        method: "POST", body: await upload.arrayBuffer(), headers: { "Content-Type": upload.headers.get("content-type") },
      });
      return id;
    };
    const finished = async (id, seconds) => {
      const started = performance.now();
      for (;;) {
        const job = (await api("/api?mode=history")).history.slots.find((slot) => slot.nzo_id === id);
        const took = (performance.now() - started) / 1000;
        if (job) return { status: job.status, message: job.fail_message, took };
        assert.ok(took < seconds, `the job ends within ${seconds} seconds: ${JSON.stringify(await provider())}`);
        await setTimeout(100);
      }
    };
    const complete = async (name, seconds) => {
      const id = await submit(name);
      const { status, message, took } = await finished(id, seconds);
      const seen = await provider();
      process.stdout.write(`${name}: ${status} in ${took.toFixed(1)} s, ${JSON.stringify(seen)} ${message}\n`);
      assert.equal(status, "Completed", `${name}: ${message} ${JSON.stringify(seen)}`);
      for (const letter of FILES) {
        const object = await bucket.get(`tv/${name}-${id}-1/${name}-${letter}.bin`);
        assert.deepEqual(Buffer.from(await object.arrayBuffer()), Buffer.alloc(ARTICLES * 1000, letter), `${name}: ${letter} is exact`);
      }
      return seen;
    };

    const wrong = [];
    const attempt = async (name, run) => {
      try {
        await run();
      } catch (error) {
        wrong.push(`${name}: ${error.message}`);
      }
    };
    const every = FILES.length * ARTICLES;
    if (!refused) for (const [limit, options] of [[1], [2], [3], [2, { article_attempts: 1 }], [3, { lag: 500 }], [2, { lag: 500 }]]) {
      const name = `allows-${limit}-of-${CONNECTIONS}${options?.lag ? "-late" : ""}${options?.article_attempts ? "-once" : ""}`;
      await attempt(name, async () => {
        await serve(name, limit, options);
        const seen = await complete(name, 100);
        assert.equal(seen.bodies, every, `${name}: every article is read once`);
        const over = CONNECTIONS - limit;
        if (!options?.lag) assert.ok(seen.refused <= over, `${name}: ${seen.refused} logins over the limit`);
      });
    }

    if (!refused) await attempt("minute", async () => {
      // The lower cap holds for its minute, then the provider is asked for the other connections again.
      await serve("minute", 2);
      const first = await complete("minute-first", 100);

      const object = providers.get(providers.idFromName("minute.example.net"));
      const ask = async (route, body) => {
        const response = await object.fetch(`https://provider.internal/${route}`, { method: "POST", body: JSON.stringify(body) });
        await response.arrayBuffer();
        return response.status;
      };
      // The kept connections of the download are all that the provider allows.
      assert.equal(await ask("provider", { host: "minute.example.net", port: 563, action: "test", message_id: null }), 429,
        "a connection test does not log in over the lower cap");
      await db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, running, started, snapshot)
        SELECT 'lease', 'lease', 'tv', 0, 1, 'active', 1, 1, sealed FROM configuration WHERE id = 1`).run();
      const lease = { job: "lease", server: 0, shard: 1, shards: 3, cap: CONNECTIONS, holding: 0 };
      assert.equal(await ask("lease", { ...lease, limited: 0 }), 421, "a lane object sends its batch to the original object");
      assert.equal(await ask("lease", lease), 429, "a lane object of an older version waits");
      await db.prepare("UPDATE jobs SET state = 'deleted', hidden = 1, running = 0, snapshot = NULL WHERE id = 'lease'").run();
      assert.equal((await provider()).refused, first.refused, "none of these logs in over the limit");

      await provider({ forward: 30_000 });
      const second = await complete("minute-second", 100);
      assert.equal(second.refused, first.refused, "no login goes over the limit during the minute");
      await provider({ forward: 61_000, limit: CONNECTIONS, most: 0 });
      const third = await complete("minute-third", 100);
      assert.equal(third.refused, first.refused, "the provider has all connections again");
      assert.ok(third.most > 2, `the cap ends: ${third.most} connections`);
    });

    if (refused) await attempt("nothing", async () => {
      await serve("allows-none", 0);
      const { status, message, took } = await finished(await submit("allows-none"), 200);
      const seen = await provider();
      process.stdout.write(`allows-none: ${status} in ${took.toFixed(1)} s, ${JSON.stringify(seen)} ${message}\n`);
      assert.equal(status, "Failed");
      assert.ok(seen.refused <= 2 * CONNECTIONS, `the provider pauses for a minute: ${seen.refused} logins`);
      assert.match(message, /connection limit/);
    });
    assert.deepEqual(wrong, [], `connection limit\n${wrong.join("\n")}`);
    if (!refused) process.stdout.write("Downloads finish with the connections that a provider allows\n");
  } finally {
    await mf.dispose();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  await assertConnectionLimit(process.argv[2], process.argv[3] === "refused");
}
