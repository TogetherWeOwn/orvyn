import assert from "node:assert/strict";
import { createCipheriv, createHash, randomBytes } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { crc32 } from "node:zlib";
import { readArticleCount } from "./article-batch-response.mjs";
import { migrate } from "./migrations.mjs";

const root = new URL("../", import.meta.url);
const configKey = randomBytes(32);
const CONNECTIONS = 2;

function seal(settings) {
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", configKey, nonce);
  return Buffer.concat([nonce, cipher.update(JSON.stringify(settings)), cipher.final(), cipher.getAuthTag()])
    .toString("base64");
}

function article(id) {
  const body = Buffer.from("abc");
  const crc = crc32(body).toString(16).padStart(8, "0");
  const data = Buffer.from(body.map((byte) => byte + 42)).toString("latin1");
  return Buffer.from(`222 0 ${id}\r\n=ybegin line=128 size=3 name=a.txt\r\n${data}\r\n=yend size=3 crc32=${crc}\r\n.\r\n`, "latin1");
}

async function until(done, label) {
  const deadline = Date.now() + 30_000;
  while (!await done()) {
    assert.ok(Date.now() < deadline, label);
    await setTimeout(20);
  }
}

/// Stops a job while the provider's original object logs in for it. The provider holds every
/// login open until the test answers, and all its connections are taken meanwhile.
export async function assertStoppedLogin(wrangler) {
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

  // The logins and closed connections of the case's own provider, in order.
  let events = [];
  let host;
  let login;
  let body;
  let settings;
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "stopped-login", compatibilityDate: "2026-04-01", modules,
      bindings: { CONFIG_KEY: configKey.toString("base64"), BYOB_READS: "1" },
      d1Databases: { DB: "stopped-login" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
      async outboundService(request) {
        const event = new URL(request.url).hostname.split(".")[0];
        const { hostname, user, id } = await request.json();
        if (event === "news") return await body?.(id) ? new Response(null, { status: 204 }) : new Response(article(id));
        if (hostname === host && event === "closing") events.push("closed");
        if (event === "settings") return new Response(await settings?.());
        if (event !== "login") return new Response(null, { status: 204 });
        if (hostname === host) events.push(user);
        return new Response(await login?.(user));
      },
    }],
  }));
  let release = () => {};
  try {
    const db = await mf.getD1Database("DB");
    await migrate(db, wrangler);
    const articles = await mf.getWorker("stopped-login");
    const providers = await mf.getDurableObjectNamespace("PROVIDERS");
    await db.batch([
      db.prepare("INSERT INTO configuration (id, sealed) VALUES (1, '')"),
      ...["a", "b"].map((id) =>
        db.prepare("INSERT INTO jobs (id, name, category, priority, bytes) VALUES (?1, ?1, 'fixture', 0, 3)").bind(id)),
    ]);
    const stop = db.prepare("UPDATE jobs SET state = 'completed', running = 0, cleanup = 0, snapshot = NULL WHERE running = 1");
    const run = (id, sealed) => db.batch([
      stop,
      db.prepare("UPDATE configuration SET sealed = ? WHERE id = 1").bind(sealed),
      db.prepare("UPDATE jobs SET state = 'active', running = 1, started = 1, cleanup = 0, snapshot = ? WHERE id = ?").bind(sealed, id),
    ]);
    const polls = async () => (await (await articles.fetch("https://articles.internal/fixture-used")).json()).polls;

    const wrong = [];
    const check = (label, actual, expected) => {
      try {
        assert.deepEqual(actual, expected);
      } catch {
        wrong.push(`${label}: ${JSON.stringify(actual)}, expected ${JSON.stringify(expected)}`);
      }
    };

    const refused = [409, false, []];
    const cooling = [503, false, []];
    /// A provider of its own with two accounts, read through its original object.
    const open = (name, policy, connections = CONNECTIONS) => {
      host = `closing-${name.replaceAll(", ", "-")}.example.net`;
      events = [];
      [login, body, settings] = [];
      const [before, after] = ["before", "after"].map((username) => seal({ servers: [{
        host, port: 563, connections, login: { username, password: "password" },
        transport: { mode: "direct_tls" }, policy,
      }] }));
      const object = providers.get(providers.idFromName(host));
      let sent = 0;
      const send = async (job, sealed, count = CONNECTIONS) => {
        const ids = Array.from({ length: count }, () => `<${host}-${sent += 1}>`);
        const response = await object.fetch("https://provider.internal/original", {
          method: "POST",
          body: JSON.stringify({ job, server: 0, ids, lanes: 1, snapshot: createHash("sha256").update(sealed).digest("hex").slice(0, 32) }),
        });
        const reply = Buffer.from(await response.arrayBuffer());
        return [response.status, response.status === 200
          && readArticleCount(response, reply)];
      };
      const logins = (from = 0) => events.slice(from).filter((event) => event !== "closed");
      // An answer and the logins it took. The object can answer 429 until old connections closed.
      const attempt = async (job, sealed) => {
        let answer;
        const from = events.length;
        await until(async () => (answer = await send(job, sealed))[0] !== 429, `${name}: a batch is answered`);
        return [...answer, logins(from)];
      };
      return { before, after, send, attempt, logins };
    };
    /// Fails when a batch ends before what the test waits for.
    const beforeEnd = (batch, done, label) => {
      const early = batch.then((answer) => assert.fail(`${label}: the batch ended with ${answer}`));
      early.catch(() => {});
      return Promise.race([early, until(done, label)]);
    };

    // The provider's answers to the two logins that wait, in order. `dead` kept connections die
    // first, so that many of the logins follow a settings check that passed. Their provider has
    // connections to spare, because a dead one counts until it has closed.
    const limit = "502 too many connections";
    const reuse = { reuse_connections: true };
    const kinds = {
      limit: { replies: [limit, limit] },
      "limit-unpenalized": { replies: [limit, limit], policy: { disable_penalties: true } },
      "accepted-then-limit": { replies: ["", limit], policy: reuse },
      "limit-then-accepted": { replies: [limit, ""], policy: reuse },
      "dead-beside-limit": { replies: ["", limit], policy: reuse, dead: 1 },
      "dead-then-limit": { replies: [limit, limit], policy: reuse, dead: 2 },
      auth: { replies: Array(2).fill("502 permission denied") },
      accepted: { replies: ["", ""] },
      // The provider never answers, so the logins end at their time limit.
      silent: { policy: { timeout_seconds: 5 } },
    };
    // What happens to the job meanwhile: it stops and another job starts, it restarts with another
    // account or the same one, it keeps running, or the database fails until the batch has ended.
    const during = async (kind, change) => {
      const name = `${kind}, ${change}`;
      const { replies, policy, dead = 0 } = kinds[kind];
      const { before, after, send, attempt, logins } = open(name, policy, dead ? 2 * CONNECTIONS : CONNECTIONS);
      const both = Array(CONNECTIONS).fill("before");
      await run("a", before);
      if (dead) {
        check(`${name}, batch that leaves connections`, await send("a", before, dead), [200, dead]);
        events = [];
      }
      let dying = dead;
      let read = 0;
      body = () => {
        if (dying) return dying--;
        read += 1;
        return false;
      };
      const gates = Array.from({ length: CONNECTIONS }, () => Promise.withResolvers());
      release = () => gates.forEach(({ resolve }) => resolve());
      let next = 0;
      login = (user) => user === "before" ? gates[next++]?.promise : "";
      const pending = send("a", before);
      await beforeEnd(pending, () => logins().length === CONNECTIONS, `${name}: the batch logs in`);
      check(`${name}, logins under way`, logins(), both);

      const replaced = { stopped: "b", "other-login": "a" }[change];
      let waiting;
      if (replaced) {
        await run(replaced, after);
        check(`${name}, stale batch during the logins`, await attempt("a", before), refused);
      }
      if (replaced && !dead) {
        await polls();
        waiting = send(replaced, after);
        let seen = 0;
        await beforeEnd(waiting, async () => (seen += await polls()) >= 5, `${name}: the replacement waits`);
        check(`${name}, connections while the replacement waits`, logins(), both);
      } else if (change === "same-login") {
        await run("a", before);
      } else if (change === "database-error") {
        await db.prepare("ALTER TABLE configuration RENAME TO configuration_gone").run();
      }

      const closed = events.length;
      for (const [index, reply] of (replies ?? []).entries()) {
        gates[index].resolve(reply);
        if (replies[0] === replies[1] || index) continue;
        // The first answer has its effect before the second one.
        await until(() => reply === "" ? read === 1 : events.length > closed, `${name}: the first login ends`);
      }
      const good = (replies ?? []).filter((reply) => reply === "").length;
      const limited = replies?.includes(limit);
      // The batch looks at its job again only for a connection limit. Without an answer it keeps
      // the articles it has.
      check(`${name}, batch whose logins waited`, await pending, limited && replaced ? [409, false] : [200, good]);
      if (change === "database-error") {
        await db.prepare("ALTER TABLE configuration_gone RENAME TO configuration").run();
      }
      check(`${name}, logins of the batch`, logins().filter((user) => user === "before"), both);
      if (waiting) {
        // The replacement may still meet the old account's connections while they close.
        let result = await waiting;
        if (result[0] === 429 && good) result = (await attempt(replaced, after)).slice(0, 2);
        check(`${name}, replacement that waited`, result, [200, CONNECTIONS]);
        let count = 0;
        const most = Math.max(...events.map((event) => count += event === "closed" ? -1 : 1));
        check(`${name}, most connections at once`, most, CONNECTIONS);
        check(`${name}, stale batch after the logins`, await attempt("a", before), refused);
      }

      [login, body] = [];
      // Only when the job that met a limit still runs unchanged does it count for every account.
      // It then holds them all back, or leaves them the one connection that the provider accepted.
      const counts = limited && (change === "running" || change === "same-login");
      const lowered = counts && good > 0;
      const everyone = counts && !lowered;
      await run("b", after);
      // It may read less than it asks for while a kept connection of the first account closes.
      const [status, count] = await attempt("b", after);
      check(`${name}, next batch of the other account`, [status, count > 0], everyone ? [503, false] : [200, true]);
      await run("b", before);
      check(`${name}, next batch of the same account`, await attempt("b", before),
        lowered ? [200, CONNECTIONS, ["before"]] : limited || kind === "auth" ? cooling : [200, CONNECTIONS, both]);
      release();
    };
    for (const kind of Object.keys(kinds)) {
      const changes = ["stopped", "other-login", "running"];
      if (kinds[kind].replies?.includes(limit)) changes.push("same-login", "database-error");
      for (const change of changes) await during(kind, change);
    }

    // The provider has connections to spare while the batch that met its limit looks at its job.
    // The account must not log in again meanwhile.
    const { before, after, send, attempt, logins } = open("slow-check", undefined, 4);
    const [answered, asked, go] = [0, 0, 0].map(() => Promise.withResolvers());
    release = () => { answered.resolve(limit); go.resolve(); };
    login = () => answered.promise;
    await run("a", before);
    const pending = send("a", before, 1);
    await beforeEnd(pending, () => logins().length === 1, "slow check: the batch logs in");
    settings = () => {
      asked.resolve();
      return go.promise;
    };
    await articles.fetch("https://articles.internal/fixture-watch", { method: "POST", body: "settings" });
    answered.resolve(limit);
    await Promise.race([asked.promise, pending]);
    settings = undefined;
    check("slow check, batch of the same account meanwhile", await attempt("a", before), cooling);
    go.resolve();
    check("slow check, batch that met the limit", await pending, [200, 0]);
    await articles.fetch("https://articles.internal/fixture-watch", { method: "POST", body: "" });
    await run("b", after);
    check("slow check, next batch of the other account", await attempt("b", after), cooling);

    assert.deepEqual(wrong, [], `stopped login\n${wrong.join("\n")}`);
    process.stdout.write("A job that stops while it logs in leaves its connections to the next one\n");
  } finally {
    release();
    await mf.dispose();
  }
}
