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

const server = (host, username, connections = 4) => ({
  host, port: 563, connections, login: { username, password: randomBytes(12).toString("hex") },
  transport: { mode: "direct_tls" },
});
const first = seal({ servers: [server("first.example.net", "first"), server("narrow.example.net", "narrow", 1)] });
const second = seal({ servers: [server("second.example.net", "second")] });
const live = seal({ servers: [] });

const stopped = {
  "finished and cleaned up": "state = 'completed', running = 0, cleanup = 0, snapshot = NULL",
  "waiting for its cleanup": "state = 'completed', running = 0, cleanup = 1",
  "being cleaned up": "state = 'completed', running = 1, cleanup = 1",
  "being cancelled": "state = 'cancelling', running = 1",
  "paused without the slot": "state = 'paused', running = 0",
};

/// Sends article batches that arrive after their job stopped or got other settings.
export async function assertArticleBatches(wrangler) {
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(wrangler))("miniflare");
  const modules = await Promise.all([
    ["ESModule", "tests/article-batches-fixture.mjs"],
    ["ESModule", "articles-build/index.js"],
    ["CompiledWasm", "articles-build/index_bg.wasm"],
  ].map(async ([type, path]) => ({
    type, path: fileURLToPath(new URL(path, root)), contents: await readFile(new URL(path, root)),
  })));
  const contents = modules[1].contents.toString();
  modules[1].contents = contents.replace('"cloudflare:sockets"', '"../tests/article-batches-fixture.mjs"');
  assert.notEqual(modules[1].contents, contents, "the fixture replaces the provider's sockets");

  const asked = [];
  const held = Promise.withResolvers();
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "article-batches", compatibilityDate: "2026-04-01", modules,
      bindings: { CONFIG_KEY: configKey.toString("base64"), BYOB_READS: "1" },
      d1Databases: { DB: "article-batches" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
      async outboundService(request) {
        const { hostname, user, id } = await request.json();
        asked.push(`${user}@${hostname} ${id}`);
        if (id === "<held>") await held.promise;
        const body = Buffer.from("abc");
        const crc = crc32(body).toString(16).padStart(8, "0");
        const data = Buffer.from(body.map((byte) => byte + 42)).toString("latin1");
        return new Response(Buffer.from(`222 0 ${id}\r\n=ybegin line=128 size=3 name=a.txt\r\n${data}\r\n=yend size=3 crc32=${crc}\r\n.\r\n`, "latin1"));
      },
    }],
  }));
  try {
    const db = await mf.getD1Database("DB");
    await migrate(db, wrangler);
    const articles = await mf.getWorker("article-batches");
    const providers = await mf.getDurableObjectNamespace("PROVIDERS");
    await db.batch([
      db.prepare("INSERT INTO configuration (id, sealed) VALUES (1, ?)").bind(live),
      ...["a", "b"].map((id) =>
        db.prepare("INSERT INTO jobs (id, name, category, priority, bytes) VALUES (?1, ?1, 'fixture', 0, 3)").bind(id)),
    ]);
    const run = (id, sealed) => db.batch([
      db.prepare("UPDATE jobs SET running = 0 WHERE id <> ?").bind(id),
      db.prepare("UPDATE jobs SET state = 'active', running = 1, started = 1, cleanup = 0, snapshot = ? WHERE id = ?").bind(sealed, id),
    ]);
    const stop = (id, change) => db.prepare(`UPDATE jobs SET ${change} WHERE id = ?`).bind(id).run();

    // The three ways a batch reaches a provider: through the Articles Worker, straight to the
    // provider's original object, and to a lane object that leases its connections.
    const routes = {
      service: (body) => articles.fetch("https://articles.internal/articles", { method: "POST", body }),
      original: (body) => providers.get(providers.idFromName("first.example.net"))
        .fetch("https://provider.internal/original", { method: "POST", body }),
      lane: (body) => providers.get(providers.idFromName("first.example.net#1"))
        .fetch("https://provider.internal/lane", { method: "POST", body }),
    };
    let sent = 0;
    const send = async (route, job, sealed, { id = `<batch-${sent += 1}>`, server = 0 } = {}) => {
      const before = asked.length;
      const response = await routes[route](JSON.stringify({
        job, server, ids: [id], ...(sealed && { snapshot: digest(sealed) }),
        ...(route === "lane" && { shard: 1, shards: 2, lanes: 2 }),
      }));
      const body = Buffer.from(await response.arrayBuffer());
      const read = response.status === 200
        && JSON.parse(body.subarray(4, 4 + body.readUInt32LE())).articles.filter(Boolean).length;
      return { status: response.status, read, asked: asked.slice(before).map((line) => line.split(" ")[0]) };
    };
    const used = async () => (await articles.fetch("https://articles.internal/fixture-used")).json();
    const served = (user) => ({ status: 200, read: 1, asked: [`${user}@${user}.example.net`] });
    const refused = { status: 409, read: false, asked: [] };
    const wrong = [];
    const check = async (label, result, expected) => {
      const actual = await result;
      try {
        assert.deepEqual(actual, expected);
      } catch {
        wrong.push(`${label}: ${JSON.stringify(actual)}, expected ${JSON.stringify(expected)}`);
      }
    };

    await run("a", first);
    await used();
    await check("the first batch", send("original", "a", first), served("first"));
    const cold = await used();
    assert.ok(cold.decrypts > 0, "the fixture sees the first batch decrypt its settings");
    await check("the next batch", send("original", "a", first), served("first"));
    const warm = await used();
    await check("the next batch's decrypts", warm.decrypts, 0);
    await check("the next batch's settings queries", warm.queries, cold.queries);

    for (const route of Object.keys(routes)) {
      for (const [label, change] of Object.entries(stopped)) {
        await run("a", first);
        await check(`${route}, running job`, send(route, "a", first), served("first"));
        await stop("a", change);
        await check(`${route}, job ${label}`, send(route, "a", first), refused);
      }

      await run("a", first);
      await stop("a", "state = 'paused'");
      await check(`${route}, step that finishes before its pause`, send(route, "a", first), served("first"));

      await run("a", first);
      await check(`${route}, batch of an earlier version`, send(route, "a"), served("first"));
      await stop("a", stopped["finished and cleaned up"]);
      await check(`${route}, late batch of an earlier version`, send(route, "a"), refused);

      await run("a", second);
      await check(`${route}, old settings of a restarted job`, send(route, "a", first), refused);
      await check(`${route}, new settings of a restarted job`, send(route, "a", second), served("second"));
      await check(`${route}, old settings after the new ones`, send(route, "a", first), refused);

      await run("a", first);
      await send(route, "a", first);
      await stop("a", stopped["finished and cleaned up"]);
      await run("b", first);
      await check(`${route}, first job while a second one has the same settings`, send(route, "a", first), refused);
      await check(`${route}, second job with the same settings`, send(route, "b", first), served("first"));
      await run("b", second);
      await check(`${route}, second job's own settings`, send(route, "b", second), served("second"));
      await check(`${route}, first job's settings for the second job`, send(route, "b", first), refused);
      await check(`${route}, second job's settings for the first job`, send(route, "a", second), refused);
    }

    await run("a", first);
    const reading = send("service", "a", first, { id: "<held>", server: 1 });
    while (!asked.some((line) => line.endsWith("<held>"))) await setTimeout(10);
    const waiting = send("service", "a", first, { id: "<waited>", server: 1 });
    await setTimeout(500);
    await stop("a", stopped["finished and cleaned up"]);
    held.resolve();
    assert.equal((await reading).status, 200, "a batch that was already reading ends normally");
    await check("batch that waited for a connection while its job stopped",
      waiting.then(({ status }) => [status, asked.some((line) => line.endsWith("<waited>"))]), [409, false]);

    assert.deepEqual(wrong, [], `article batches\n${wrong.join("\n")}`);
    process.stdout.write(`Article batches follow their job: ${sent} batches, ${asked.length} articles read\n`);
  } finally {
    held.resolve();
    await mf.dispose();
  }
}
