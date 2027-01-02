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
/// How long a lane object uses a lease before it asks for another one.
const LEASE_MS = 1_000;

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

/// Sends batches of two accounts through one lane object. Only the provider's original object
/// knows the cooldowns, so a lease that it granted for one account says nothing about the other.
export async function assertLaneAccount(wrangler) {
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(wrangler))("miniflare");
  const modules = await Promise.all([
    ["ESModule", "tests/lane-account-fixture.mjs"],
    ["ESModule", "tests/article-batches-fixture.mjs"],
    ["ESModule", "articles-build/index.js"],
    ["CompiledWasm", "articles-build/index_bg.wasm"],
  ].map(async ([type, path]) => ({
    type, path: fileURLToPath(new URL(path, root)), contents: await readFile(new URL(path, root)),
  })));
  const contents = modules[2].contents.toString();
  modules[2].contents = contents.replace('"cloudflare:sockets"', '"../tests/article-batches-fixture.mjs"');
  assert.notEqual(modules[2].contents, contents, "the fixture replaces the provider's sockets");

  const logins = [];
  let leases = 0;
  let leaseDelay = 0;
  let onLease;
  let login;
  let body;
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "lane-account", compatibilityDate: "2026-04-01", modules,
      bindings: { CONFIG_KEY: configKey.toString("base64"), BYOB_READS: "1" },
      d1Databases: { DB: "lane-account" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
      async outboundService(request) {
        const event = new URL(request.url).hostname.split(".")[0];
        const { user, id } = await request.json();
        if (event === "news") {
          await body?.(id);
          return new Response(article(id));
        }
        if (event === "leased") {
          leases += 1;
          await onLease?.();
          await setTimeout(leaseDelay);
        }
        if (event !== "login") return new Response(null, { status: 204 });
        logins.push(user);
        return new Response(await login?.(user));
      },
    }],
  }));
  let release = () => {};
  try {
    const db = await mf.getD1Database("DB");
    await migrate(db, wrangler);
    const articles = await mf.getWorker("lane-account");
    const providers = await mf.getDurableObjectNamespace("PROVIDERS");
    await db.batch([
      db.prepare("INSERT INTO configuration (id, sealed) VALUES (1, '')"),
      ...["a", "b"].map((id) =>
        db.prepare("INSERT INTO jobs (id, name, category, priority, bytes) VALUES (?1, ?1, 'fixture', 0, 3)").bind(id)),
    ]);
    const stop = db.prepare("UPDATE jobs SET state = 'completed', running = 0, cleanup = 0, snapshot = NULL WHERE running = 1");
    /// Cleans up the job that runs and starts `id` with these settings, which are also the live ones.
    const run = (id, sealed) => db.batch([
      stop,
      db.prepare("UPDATE configuration SET sealed = ? WHERE id = 1").bind(sealed),
      db.prepare("UPDATE jobs SET state = 'active', running = 1, started = 1, snapshot = ? WHERE id = ?").bind(sealed, id),
    ]);
    const fixture = (path, sent) => articles.fetch(`https://articles.internal/fixture-${path}`, { method: "POST", body: sent });
    const advance = (ms) => fixture("advance", String(ms));
    const polls = async () => (await (await fixture("used")).json()).polls;

    const wrong = [];
    const check = (label, actual, expected) => {
      try {
        assert.deepEqual(actual, expected);
      } catch {
        wrong.push(`${label}: ${JSON.stringify(actual)}, expected ${JSON.stringify(expected)}`);
      }
    };

    const settings = (host, username, policy, port = 563) => ({
      host, port, connections: 8, login: { username, password: "password" },
      transport: { mode: "direct_tls" }, policy: { reuse_connections: true, ...policy },
    });
    let sent = 0;
    /// Sends one batch through the original object, a numbered lane object or the Articles Worker.
    const send = async (host, route, job, sealed, { count = 1, server = 0 } = {}) => {
      const lane = typeof route === "number";
      const target = route === "service" ? articles : providers.get(providers.idFromName(lane ? `${host}#${route}` : host));
      const response = await target.fetch(`https://provider.internal/${{ service: "articles", original: "original" }[route] ?? "lane"}`, {
        method: "POST",
        body: JSON.stringify({
          job, server, lanes: 1, ids: Array.from({ length: count }, () => `<${host}-${sent += 1}>`),
          snapshot: createHash("sha256").update(sealed).digest("hex").slice(0, 32),
          ...(lane && { shard: route, shards: 2 }),
        }),
      });
      const reply = Buffer.from(await response.arrayBuffer());
      return [response.status, response.status === 200
        && readArticleCount(response, reply)];
    };
    /// A batch's answer and the logins it took. An object can answer 429 while connections close.
    const attempt = async (...batch) => {
      const from = logins.length;
      let answer;
      await until(async () => (answer = await send(...batch))[0] !== 429, `${batch[0]}: a batch is answered`);
      return [...answer, logins.slice(from)];
    };

    // The provider refuses a login while its job is cleaned up, and the next job has another
    // account, another port of the same host after an outage, or the same account with penalties
    // turned off. `reader` met the refusal, and lane object 2 did not. With `warm` that one had
    // read for the refused account just before.
    const refusals = {
      auth: { reply: "502 permission denied" },
      limit: { reply: "502 too many connections" },
      outage: { reply: "close", policy: { outage_backoff_seconds: 60 }, next: { user: "refused", port: 443 } },
      unpenalized: { reply: "502 permission denied", next: { user: "refused", policy: { disable_penalties: true } } },
    };
    const refuse = async (kind, reader, warm) => {
      const name = `${kind}-${reader === 1 ? "lane" : reader}-${warm ? "warm" : "cold"}`;
      const host = `${name}.example.net`;
      const { reply, policy, next = {} } = refusals[kind];
      const { user = "other", port } = next;
      const refused = seal({ servers: [settings(host, "refused", policy)] });
      const replacement = seal({ servers: [settings(host, user, { ...policy, ...next.policy }, port)] });
      await run("a", refused);
      if (warm) check(`${name}, lane object 2 before the refusal`, await attempt(host, 2, "a", refused), [200, 1, ["refused"]]);
      login = async () => {
        await stop.run();
        return reply;
      };
      const from = logins.length;
      const [, read] = await send(host, reader, "a", refused);
      login = undefined;
      check(`${name}, articles and logins of the refused batch`, [Boolean(read), logins.slice(from)], [false, ["refused"]]);

      await run("b", replacement);
      // With penalties off the same account may still have a connection that it left.
      const [status, count, users] = await attempt(host, 2, "b", replacement);
      check(`${name}, replacement`, [status, count, users.every((name) => name === user)], [200, 1, true]);
      for (const route of [2, 1, "original", "service"]) {
        await run("a", refused);
        check(`${name}, refused account again, ${route}`, await attempt(host, route, "a", refused), [503, false, []]);
        await run("b", replacement);
        check(`${name}, replacement after that`, (await attempt(host, 2, "b", replacement)).slice(0, 2), [200, 1]);
      }
      // The cooldown ends for this lane object too.
      await advance(300_000);
      await run("a", refused);
      check(`${name}, refused account after its cooldown`, await attempt(host, 2, "a", refused), [200, 1, ["refused"]]);
    };
    for (const kind of Object.keys(refusals)) {
      for (const warm of [false, true]) {
        await refuse(kind, 1, warm);
        // A limit that the original object meets itself holds back the whole host.
        if (kind !== "limit") await refuse(kind, "original", warm);
      }
    }

    // One account asks for its lease once a second, whichever job reads with it.
    const warm = "warm.example.net";
    const only = [0, 1].map(() => seal({ servers: [settings(warm, "only")] }));
    const asked = [];
    for (const [index, wait] of [0, 0, LEASE_MS - 1, 1, 0].entries()) {
      await advance(wait);
      const before = leases;
      const job = index % 2 ? "b" : "a";
      await run(job, only[index % 2]);
      check(`warm lane object, batch ${index + 1}`, await attempt(warm, 2, job, only[index % 2]), [200, 1, index ? [] : ["only"]]);
      asked.push(leases - before);
    }
    check("warm lane object, leases asked for with each batch", asked, [1, 0, 0, 1, 0]);

    // One account's login fails without a cooldown, so its report is answered with a new lease. That
    // answer does not count for the other account, whose own is almost a second old.
    const reported = "reported.example.net";
    const pair = seal({ servers: [settings(reported, "one"), settings(reported, "two", {}, 443)] });
    await run("a", pair);
    const [dialing, failing] = [0, 0].map(() => Promise.withResolvers());
    release = () => failing.resolve("close");
    login = (user) => {
      if (user !== "one") return undefined;
      dialing.resolve();
      return failing.promise;
    };
    const failed = send(reported, 2, "a", pair);
    await Promise.race([dialing.promise, failed.then((answer) => assert.fail(`the batch ended with ${answer}`))]);
    check("failure report, other account", await attempt(reported, 2, "a", pair, { server: 1 }), [200, 1, ["two"]]);
    await advance(LEASE_MS - 1);
    const unreported = leases;
    release();
    check("failure report, batch whose login failed", await failed, [200, 0]);
    login = undefined;
    check("failure report, requests to the original object", leases - unreported, 1);
    await advance(1);
    check("failure report, other account a second later", (await attempt(reported, 2, "a", pair, { server: 1 })).slice(0, 2), [200, 1]);
    check("failure report, leases asked for in all", leases - unreported, 2);

    // Batches of two accounts wait for the same lane object's connections. Each asks for its own
    // lease once, however often it looks for a free connection while the slow answers come.
    const busy = "busy.example.net";
    const both = seal({ servers: [settings(busy, "one"), settings(busy, "two", {}, 443)] });
    await run("a", both);
    const gate = Promise.withResolvers();
    release = gate.resolve;
    let reading = 0;
    body = () => {
      reading += 1;
      return gate.promise;
    };
    const batches = [send(busy, 2, "a", both, { count: 4 })];
    await until(() => reading === 4, "busy lane object: a batch reads on every connection");
    const before = leases;
    leaseDelay = 100;
    await polls();
    batches.push(send(busy, 2, "a", both), send(busy, 2, "a", both, { server: 1 }));
    let seen = 0;
    await until(async () => (seen += await polls()) >= 40, "busy lane object: both accounts wait");
    check("busy lane object, leases asked for while two accounts wait", leases - before, 2);
    check("busy lane object, articles asked for meanwhile", reading, 4);
    gate.resolve();
    // The last one can still get 429, because it needs one of the other account's connections closed.
    check("busy lane object, first two batches", (await Promise.all(batches)).slice(0, 2), [[200, 4], [200, 1]]);

    // Batches of both accounts wait for the lane object's connections when the provider refuses
    // one account's logins or the owner blocks its port. What the original object told them before
    // that does not count any more, even when the other account gets a new lease first.
    const block = async (host) => {
      const command = JSON.stringify({ host, port: 563, action: "block", seconds: 60 });
      const target = providers.get(providers.idFromName(host));
      return (await target.fetch("https://provider.internal/provider", { method: "POST", body: command })).status;
    };
    const interrupt = async (kind, order) => {
      const name = `${kind}-while-${order.join("")}-wait`;
      const host = `${name}.example.net`;
      const sealed = seal({ servers: [settings(host, "one"), settings(host, "two", {}, 443)] });
      await run("a", sealed);
      const held = Promise.withResolvers();
      release = () => held.resolve("502 permission denied");
      let open = 0;
      const hold = () => {
        open += 1;
        return held.promise;
      };
      if (kind === "blocked") body = hold;
      else login = (user) => user === "one" ? hold() : undefined;
      leaseDelay = 20;
      const first = send(host, 2, "a", sealed, { count: 4 });
      await until(() => open === 4, `${name}: a batch has every connection`);
      await polls();
      const waiting = order.map((server) => send(host, 2, "a", sealed, { server }));
      let looked = 0;
      await until(async () => (looked += await polls()) >= 30 * order.length, `${name}: the other batches wait`);
      const from = logins.length;
      if (kind === "blocked") check(`${name}, block`, await block(host), 200);
      release();
      check(`${name}, batch that had the connections`, await first, [200, kind === "blocked" ? 4 : 0]);
      const answers = await Promise.all(waiting);
      const to = (account) => answers.filter((_, index) => order[index] === account);
      check(`${name}, that account's batches`, to(0), to(0).map(() => [503, false]));
      check(`${name}, that account's logins`, logins.slice(from).filter((user) => user === "one"), []);
      // A batch can get 429 while the first one's connections close.
      check(`${name}, other account's batches`, to(1).every(([status]) => status === 200 || status === 429), true);
      check(`${name}, other account afterwards`, (await attempt(host, 2, "a", sealed, { server: 1 })).slice(0, 2), [200, 1]);
      [login, body] = [];
    };
    for (const kind of ["refused", "blocked"]) {
      for (const order of [[0, 1, 0, 1, 0, 1], [1, 0, 1, 0, 1, 0]]) await interrupt(kind, order);
    }
    leaseDelay = 0;

    // The owner's block arrives while the original object's answer is on its way.
    const late = "late.example.net";
    const single = seal({ servers: [settings(late, "one")] });
    await run("a", single);
    onLease = async () => {
      onLease = undefined;
      check("late lease, block", await block(late), 200);
    };
    for (const batch of ["batch that asked for it", "next batch"]) {
      check(`late lease, ${batch}`, await attempt(late, 2, "a", single), [503, false, []]);
    }

    assert.deepEqual(wrong, [], `lane account\n${wrong.join("\n")}`);
    process.stdout.write(`A lane object asks for a lease for each account: ${sent} articles\n`);
  } finally {
    release();
    await mf.dispose();
  }
}
