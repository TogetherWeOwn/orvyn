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
const first = seal({ servers: [server("first.example.net", "first"), { ...server("narrow.example.net", "narrow", 1), policy: { quota_bytes: 1e9 } }] });
const second = seal({ servers: [server("second.example.net", "second")] });
const live = seal({ servers: [] });

const stopped = {
  "finished and cleaned up": "state = 'completed', running = 0, cleanup = 0, snapshot = NULL",
  "waiting for its cleanup": "state = 'completed', running = 0, cleanup = 1",
  "being cleaned up": "state = 'completed', running = 1, cleanup = 1",
  "being cancelled": "state = 'cancelling', running = 1",
  "paused without the slot": "state = 'paused', running = 0",
};

/// Polls until `done`, and fails as soon as one of `batches` ends before that.
async function until(done, label, batches = []) {
  const deadline = Date.now() + 30_000;
  let ended;
  for (const batch of batches) batch.then((answer) => ended = answer, (err) => ended = String(err));
  while (!await done()) {
    assert.ok(!ended, `${label}: a batch ended first with ${JSON.stringify(ended)}`);
    assert.ok(Date.now() < deadline, label);
    await setTimeout(20);
  }
}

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
  const holds = new Map([["<held>", held]]);
  const logins = [];
  const on = {};
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "article-batches", compatibilityDate: "2026-04-01", modules,
      bindings: { CONFIG_KEY: configKey.toString("base64"), BYOB_READS: "1" },
      d1Databases: { DB: "article-batches" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
      async outboundService(request) {
        const event = new URL(request.url).hostname.split(".")[0];
        const detail = await request.json();
        const { hostname, user, id } = detail;
        if (event === "login") logins.push(`${user}@${hostname}`);
        if (event !== "news") {
          const reply = await on[event]?.(hostname, detail);
          return typeof reply === "string" ? new Response(reply) : new Response(null, { status: 204 });
        }
        asked.push(`${user}@${hostname} ${id}`);
        await holds.get(id)?.promise;
        if (await on.body?.(id)) return new Response(null, { status: 204 });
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
      original: (body, host) => providers.get(providers.idFromName(host))
        .fetch("https://provider.internal/original", { method: "POST", body }),
      lane: (body, host) => providers.get(providers.idFromName(`${host}#1`))
        .fetch("https://provider.internal/lane", { method: "POST", body }),
    };
    let sent = 0;
    const send = async (route, job, sealed, { ids = [`<batch-${sent += 1}>`], server = 0, host = "first.example.net", lanes = 2, opaqueNames } = {}) => {
      const before = asked.length;
      const response = await routes[route](JSON.stringify({
        job, server, ids, ...(sealed && { snapshot: digest(sealed) }),
        ...(opaqueNames && { opaque_names: true }),
        ...(route === "lane" && { shard: 1, shards: 2, lanes }),
      }), host);
      const body = Buffer.from(await response.arrayBuffer());
      let read = false;
      if (response.status === 200) {
        const headerEnd = 4 + body.readUInt32LE();
        const header = JSON.parse(body.subarray(4, headerEnd));
        const raw = response.headers.get("x-raw-articles") === "1";
        assert.equal(raw, !opaqueNames);
        const envelope = raw ? header.batch : header;
        read = envelope.articles.filter(Boolean).length;
      }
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
    // Every batch queries them twice: to choose its provider, and again right before it reads.
    await check("settings queries of the first and the next batch", [cold.queries, warm.queries], [2, 2]);

    for (const route of Object.keys(routes)) {
      await run("a", first);
      await check(`${route}, caller accepts opaque names`, send(route, "a", first, { opaqueNames: true }), served("first"));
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
    const reading = send("service", "a", first, { ids: ["<held>"], server: 1 });
    await until(() => asked.some((line) => line.endsWith("<held>")), "the first batch reads", [reading]);
    await used();
    const waiting = send("service", "a", first, { ids: ["<waited>"], server: 1 });
    let polled = 0;
    await until(async () => (polled += (await used()).polls) >= 5, "the second batch waits", [reading, waiting]);
    await stop("a", stopped["finished and cleaned up"]);
    held.resolve();
    assert.equal((await reading).status, 200, "a batch that was already reading ends normally");
    await check("batch that waited for a connection while its job stopped",
      waiting.then(({ status }) => [status, asked.some((line) => line.endsWith("<waited>"))]), [409, false]);
    // The check right after the wait refuses it, so it does not get to the provider's quota.
    await check("quota queries after that wait", used().then(({ quotas }) => quotas), 0);

    const read = (id) => asked.filter((line) => line.endsWith(` ${id}`)).map((line) => line.split(" ")[0]);
    const restart = (sealed) => db.batch([
      db.prepare(`UPDATE jobs SET ${stopped["finished and cleaned up"]} WHERE id = 'a'`),
      db.prepare("UPDATE configuration SET sealed = ? WHERE id = 1").bind(sealed),
      db.prepare("UPDATE jobs SET state = 'active', running = 1, snapshot = ? WHERE id = 'a'").bind(sealed),
    ]);
    // The provider's only free connections are taken, so the next batch waits. It names no
    // settings, as in earlier versions, unless `tagged`.
    const wait = async (route, change, tagged) => {
      const name = `${route}-${change}${tagged ? "-tagged" : ""}`;
      const host = `${name}.example.net`;
      const connections = route === "lane" ? 4 : 1;
      const before = seal({ servers: [server(host, "before", connections)] });
      const laterHost = change === "host" ? `later-${host}` : host;
      const after = change === "same" || change === "running" ? before
        : seal({ servers: [server(laterHost, "after", connections)] });
      await run("a", before);
      await restart(before);
      const ids = route === "lane" ? [`<held-${name}-1>`, `<held-${name}-2>`] : [`<held-${name}>`];
      const gate = Promise.withResolvers();
      ids.forEach((id) => holds.set(id, gate));
      const waited = `<waited-${name}>`;
      const holder = send(route, "a", before, { ids, host, lanes: 1 });
      try {
        await until(() => ids.every((id) => read(id).length), `${name}: the first batch reads`, [holder]);
        await used();
        const late = send(route, "a", tagged && before, { ids: [waited], host });
        let polls = 0;
        await until(async () => (polls += (await used()).polls) >= 5, `${name}: the second batch waits`, [holder, late]);
        assert.deepEqual(read(waited), [], `${name}: the second batch has not read`);
        if (change !== "running") await restart(after);
        gate.resolve();
        const { status, read: count } = await holder;
        await check(`${name}, batch that was already reading`, [status, count], [200, ids.length]);
        await check(`${name}, batch that waited`, late.then(({ status }) => [status, read(waited)]),
          after === before ? [200, [`before@${host}`]] : [409, []]);
      } finally {
        gate.resolve();
      }
      if (after === before) return;
      // The provider can refuse the new login until the old one's connections are closed.
      let next;
      await until(async () => (next = await send(route, "a", after, { host: laterHost })).status !== 429,
        `${name}: the new settings are read`);
      await check(`${name}, new settings`, next, { status: 200, read: 1, asked: [`after@${laterHost}`] });
    };
    for (const route of Object.keys(routes)) {
      for (const change of ["login", "host", "same", "running"]) await wait(route, change, false);
      await wait(route, "login", true);
    }

    // Settings replaced after the route or a lane object chose them, before the provider's
    // original object reads. A lane object forwards a batch when the provider has one connection.
    for (const route of ["service", "lane"]) {
      const host = `forwarded-${route}.example.net`;
      const id = `<forwarded-${route}>`;
      const before = seal({ servers: [server(host, "before", 1)] });
      const after = seal({ servers: [server(host, "after", 1)] });
      await run("a", before);
      on.forwarded = undefined;
      await check(`${route}, forwarded batch`, send(route, "a", undefined, { ids: [`<forwarded-first-${route}>`], host }),
        { status: 200, read: 1, asked: [`before@${host}`] });
      on.forwarded = () => restart(after);
      await check(`${route}, forwarded batch whose settings were replaced`,
        send(route, "a", undefined, { ids: [id], host }), refused);
    }

    on.forwarded = undefined;

    // A batch that finds connections free only after a request to another provider object:
    // - reclaim: the original object takes back a lane object's lease, which closes its sockets;
    // - lease: a lane object's lease waits until the original object closed its own sockets;
    // - granted: the job changes after the lease was granted, before the lane object has it;
    // - ledger, lane-ledger: the object records that it opens sockets before it does;
    // - reused: the kept connection it reads on is dead, so it logs in again.
    // The job changes while that is under way.
    const watch = (body) => articles.fetch("https://articles.internal/fixture-watch", { method: "POST", body });
    const delay = async (path, change, tagged) => {
      const name = `${path}-${change}${tagged ? "-tagged" : ""}`;
      const host = `closing-${name}.example.net`;
      const kept = change === "same" || change === "running";
      const provider = (hostname, user) =>
        seal({ servers: [{ ...server(hostname, user), policy: { reuse_connections: true } }] });
      const before = provider(host, "before");
      const laterHost = change === "host" ? `later-${host}` : host;
      const after = kept ? before : provider(laterHost, "after");
      await run("a", before);
      await restart(before);
      const primes = { reclaim: "lane", lease: "original", reused: "original" };
      if (primes[path]) {
        const ids = Array.from({ length: path === "reused" ? 1 : 4 }, (_, i) => `<prime-${name}-${i}>`);
        const { status, read: count } = await send(primes[path], "a", before, { ids, host, lanes: 1 });
        await check(`${name}, batch that leaves connections`, [status, count], [200, ids.length]);
      }
      const late = `<late-${name}>`;
      const events = [];
      let changed;
      const route = ["lease", "granted", "lane-ledger"].includes(path) ? "lane" : "original";
      const object = providers.idFromName(route === "lane" ? `${host}#1` : host).toString();
      const watched = path.endsWith("ledger") && "ledger";
      const swap = () => changed ??= (async () => {
        events.push("under way");
        if (change === "cleared") await stop("a", stopped["finished and cleaned up"]);
        else if (change !== "running") await restart(after);
        events.push("changed");
      })();
      if (path === "granted") on.leased = swap;
      else if (path === "reused") on.body = async (id) => id === late && !changed && (await swap(), true);
      else if (watched) on[watched] = (id) => id === object && swap();
      else on.closing = (hostname) => hostname === host && swap();
      const from = logins.length;
      if (watched) await watch(watched);
      const { status } = await send(route, "a", tagged && before, { ids: [late], host });
      events.push("answered");
      if (watched) await watch("");
      delete on[watched];
      delete on.leased;
      delete on.body;
      delete on.closing;
      await check(`${name}, order`, events, ["under way", "changed", "answered"]);
      const login = `before@${host}`;
      const already = path === "reused" ? [login] : [];
      await check(`${name}, status, articles and logins`, [status, read(late), logins.slice(from)],
        kept ? [200, [...already, login], [login]] : [409, already, []]);
      if (change !== "login" || !tagged) return;
      let next;
      await until(async () => (next = await send(route, "a", after, { host })).status !== 429,
        `${name}: the new settings are read`);
      await check(`${name}, new settings`, next, { status: 200, read: 1, asked: [`after@${host}`] });
    };
    for (const path of ["reclaim", "lease", "granted", "ledger", "lane-ledger", "reused"]) {
      for (const change of ["cleared", "login", "host", "same", "running"]) {
        for (const tagged of [true, false]) await delay(path, change, tagged);
      }
    }

    // The gates that a warm batch passes before it reads on a kept connection. The job changes
    // when a gate has its answer and the batch does not know it yet. A batch that renews its
    // lease passes both gates again after the wait.
    const gate = async (path, change, tagged) => {
      const name = `${path}-${change}${tagged ? "-tagged" : ""}`;
      const host = `gate-${name}.example.net`;
      const kept = change === "same" || change === "running";
      const provider = (hostname, user, policy) => seal({ servers: [{ ...server(hostname, user),
        policy: { reuse_connections: true, quota_bytes: 1e9, ...policy } }] });
      const before = provider(host, "before");
      const after = kept ? before : provider(change === "host" ? `later-${host}` : host, "after");
      await run("a", before);
      await restart(before);
      const [, route, renewed, watched] = /^(original|lane)(-renewed)?-(quota|cooldown)$/.exec(path);
      await check(`${name}, batch that leaves a connection`, send(route, "a", before, { host, lanes: 1 }),
        { status: 200, read: 1, asked: [`before@${host}`] });
      if (renewed) await setTimeout(1100);
      const late = `<late-${name}>`;
      const events = [];
      const object = providers.idFromName(route === "lane" ? `${host}#1` : host).toString();
      let skip = renewed && watched === "quota" ? 1 : 0;
      on[watched] = async (id) => {
        if (id !== object || events.length || skip-- > 0) return;
        events.push("under way");
        if (change === "cleared") await stop("a", stopped["finished and cleaned up"]);
        else if (change !== "running") await restart(after);
        events.push("changed");
      };
      const from = logins.length;
      await used();
      await watch(watched);
      const { status } = await send(route, "a", tagged && before, { ids: [late], host, lanes: 1 });
      events.push("answered");
      await watch("");
      delete on[watched];
      const { queries, quotas } = await used();
      await check(`${name}, order`, events, ["under way", "changed", "answered"]);
      await check(`${name}, status, articles and logins`, [status, read(late), logins.slice(from)],
        kept ? [200, [`before@${host}`], []] : [409, [], []]);
      if (kept && tagged && !renewed) await check(`${name}, settings and quota queries`, [queries, quotas], [2, 1]);
    };
    for (const path of ["original-quota", "original-cooldown", "lane-quota"]) {
      for (const change of ["cleared", "login", "host", "same", "running"]) {
        for (const tagged of [true, false]) await gate(path, change, tagged);
      }
    }
    for (const path of ["lane-renewed-quota", "lane-renewed-cooldown"]) {
      for (const change of ["cleared", "login", "same"]) await gate(path, change, true);
    }

    // A login that the provider refuses while the job changes. The failure is the account's or the
    // endpoint's, so its cooldown starts even when the job that met it has stopped. In `beside`
    // the refused login shares its batch with a kept connection that dies, which is where the
    // batch learns that its job has stopped.
    const refusals = {
      auth: { reply: "502 permission denied" },
      limit: { reply: "502 too many connections" },
      "limit-unpenalized": { reply: "502 too many connections", policy: { disable_penalties: true } },
      "auth-unpenalized": { reply: "502 permission denied", policy: { disable_penalties: true }, none: true },
      outage: { reply: "close", policy: { outage_backoff_seconds: 60 }, endpoint: true },
      "outage-without-backoff": { reply: "close", none: true },
    };
    const refuse = async (path, kind, change) => {
      const name = `refused-${path}-${kind}-${change}`;
      const host = `${name}.example.net`;
      const { reply, policy, none, endpoint } = refusals[kind];
      const provider = (user) => seal({ servers: [{ ...server(host, user), policy: { reuse_connections: true, ...policy } }] });
      const [before, after] = [provider("before"), provider("after")];
      const stale = change === "cleared" || change === "login";
      const [route, beside] = path.split("-");
      await run("a", before);
      await restart(before);
      if (beside) {
        await check(`${name}, batch that leaves a connection`, send(route, "a", before, { host, lanes: 1 }),
          { status: 200, read: 1, asked: [`before@${host}`] });
      }
      const changeJob = async () => {
        if (change === "cleared") await stop("a", stopped["finished and cleaned up"]);
        else if (change !== "running") await restart(change === "login" ? after : before);
      };
      const reports = [];
      const refusal = Promise.withResolvers();
      on.leased = (_, lease) => {
        if (lease.failure) reports.push([lease.status, Number(lease.answer) > 0]);
      };
      on.login = async () => {
        if (!beside) await changeJob();
        refusal.resolve();
        return reply;
      };
      if (beside) {
        on.body = async () => {
          await refusal.promise;
          await changeJob();
          return true;
        };
      }
      const ids = beside ? [`<${name}-1>`, `<${name}-2>`] : [`<${name}>`];
      const { status, read: count } = await send(route, "a", before, { ids, host, lanes: 1 });
      for (const event of ["leased", "login", "body"]) delete on[event];
      await check(`${name}, refused batch`, [status, count], beside ? [409, false] : [200, 0]);
      if (route === "lane") {
        await check(`${name}, reports and grants`, reports,
          [stale ? [409, false] : [none ? 200 : 503, none === true]]);
      }

      // Another job has the same account, then one has the other account.
      const attempt = async (job, sealed, by) => {
        await run(job, sealed);
        const from = logins.length;
        let answer;
        await until(async () => (answer = await send(by, job, sealed, { host })).status !== 429, `${name}: the next batch is answered`);
        return [answer.status, answer.read, logins.slice(from)];
      };
      const cooling = [503, false, []];
      for (const by of none ? ["lane"] : ["original", "lane"]) {
        await check(`${name}, next batch of the same account, ${by}`, attempt("b", before, by),
          none ? [200, 1, [`before@${host}`]] : cooling);
      }
      // A connection limit that a running job met holds back the whole host, as it always did.
      await check(`${name}, next batch of another account`, attempt("b", after, "original"),
        endpoint || (kind.startsWith("limit") && !stale) ? cooling : [200, 1, [`after@${host}`]]);
      // Unblocking lifts every cooldown but a connection limit, and says when one is left.
      const unblock = async () => (await providers.get(providers.idFromName(host)).fetch("https://provider.internal/provider", {
        method: "POST", body: JSON.stringify({ host, port: 563, action: "unblock" }),
      })).json();
      if (route === "lane" && !beside && change === "cleared") {
        await check(`${name}, unblock`, unblock(), { status: true, connection_limit_cooldown: kind.startsWith("limit") });
        await check(`${name}, next batch after unblocking`, attempt("b", before, "original"),
          kind.startsWith("limit") ? cooling : [200, 1, [`before@${host}`]]);
      }
    };
    for (const kind of Object.keys(refusals)) {
      for (const change of ["cleared", "login", "same", "running"]) await refuse("lane", kind, change);
    }
    for (const path of ["original-beside", "lane-beside"]) {
      for (const kind of ["auth", "limit", "outage", "outage-without-backoff"]) {
        for (const change of ["cleared", "login"]) await refuse(path, kind, change);
      }
    }
    for (const kind of ["auth", "limit", "outage"]) await refuse("original", kind, "running");

    // A kept connection dies beside a login, and the settings query before it logs in again
    // fails or finds the job stopped. The batch asks the provider for nothing more, and a
    // refusal of the login counts whether it arrives before or after that query's answer. In an
    // `outage` the usage write fails too, which the batch waits for when the provider has a quota.
    const recheck = async (route, kind, change, order, fault = "fault") => {
      const name = `recheck-${route}-${kind}-${change}-${order}-${fault || "none"}`;
      const host = `closing-${name}.example.net`;
      const { reply, policy, endpoint } = refusals[kind] ?? {};
      const quota = fault === "outage" && { quota_bytes: 1e9 };
      const provider = (user) => seal({ servers: [{ ...server(host, user), policy: { reuse_connections: true, ...policy, ...quota } }] });
      const [before, after] = [provider("before"), provider("after")];
      const twoDead = order === "two-dead";
      await run("a", before);
      await restart(before);
      const primes = Array.from({ length: twoDead ? 2 : 1 }, (_, i) => `<prime-${name}-${i}>`);
      const { status: primed, read: kept } = await send(route, "a", before, { ids: primes, host, lanes: 1 });
      await check(`${name}, batch that leaves connections`, [primed, kept], [200, primes.length]);
      const object = providers.idFromName(route === "lane" ? `${host}#1` : host).toString();
      const [started, refused, answered] = [0, 0, 0].map(() => Promise.withResolvers());
      const reports = [];
      let dead = 0;
      let queries = 0;
      let answering = false;
      let used = 0;
      on.leased = (_, lease) => {
        if (lease.failure) reports.push([lease.status, Number(lease.answer) > 0]);
      };
      on.login = async () => {
        if (answering) used += 1;
        started.resolve();
        if (order === "recheck-first") await answered.promise;
        return reply;
      };
      on.closing = () => refused.resolve();
      on.body = async () => {
        if (answering) used += 1;
        if (!twoDead) await (order === "refusal-first" ? refused : started).promise;
        dead += 1;
        return true;
      };
      on.settings = async (id) => {
        if (id !== object || !dead) return undefined;
        queries += 1;
        // The other dead connection's query succeeds, but only after this one's failure.
        if (queries > 1) return answered.promise;
        if (twoDead) await until(() => dead === 2, `${name}: both connections die`);
        // Both dead connections had their article to read before the first query. Its answer is
        // what ends the batch, so a login or an article asked for from here on is a new one.
        answering = true;
        if (change === "cleared") await stop("a", stopped["finished and cleaned up"]);
        else if (change === "login") await restart(after);
        // Without a fault nothing tells when the batch has the answer.
        if (!fault) globalThis.setTimeout(answered.resolve, 100);
        return fault ? "fail" : undefined;
      };
      let unsaved = 0;
      on.usage = (id) => {
        if (id !== object || !queries || !quota) return undefined;
        unsaved += 1;
        return "fail";
      };
      on.failed = () => answered.resolve();
      const from = logins.length;
      await watch("settings");
      const { status, read: count } = await send(route, "a", before, { ids: [`<${name}-1>`, `<${name}-2>`], host, lanes: 1 });
      await watch("");
      for (const event of Object.keys(on)) delete on[event];
      await check(`${name}, batch`, [status, count], [fault ? 500 : 409, false]);
      await check(`${name}, logins, and logins and articles after the query`, [logins.length - from, used], [twoDead ? 0 : 1, 0]);
      if (quota) await check(`${name}, failed usage writes`, unsaved, 1);
      const running = change === "running";
      if (route === "lane") await check(`${name}, reports and grants`, reports, reply ? [[running ? 503 : 409, false]] : []);

      const attempt = async (sealed, by) => {
        await run("b", sealed);
        const start = logins.length;
        let answer;
        await until(async () => (answer = await send(by, "b", sealed, { host })).status !== 429, `${name}: the next batch is answered`);
        return [answer.status, answer.read, reply ? logins.length - start : 0];
      };
      for (const by of new Set(["original", route])) {
        await check(`${name}, next batch of the same account, ${by}`, attempt(before, by), reply ? [503, false, 0] : [200, 1, 0]);
      }
      if (!reply) return;
      // The original object cannot tell whether the job stopped, so a limit it met itself holds
      // back only the account. It does look at the job again when a lane object reports one.
      const wholeHost = endpoint || (kind === "limit" && route === "lane" && running);
      await check(`${name}, next batch of another account`, attempt(after, "original"), wholeHost ? [503, false, 0] : [200, 1, 1]);
    };
    for (const route of ["original", "lane"]) {
      for (const kind of ["auth", "limit", "outage"]) {
        for (const order of ["refusal-first", "recheck-first"]) {
          for (const change of ["running", "cleared", "login"]) await recheck(route, kind, change, order);
        }
        await recheck(route, kind, "cleared", "recheck-first", false);
        for (const order of ["refusal-first", "recheck-first"]) await recheck(route, kind, "running", order, "outage");
      }
      // A login that the provider accepts, and a second dead connection.
      for (const order of ["recheck-first", "two-dead"]) {
        await recheck(route, "accepted", "running", order);
        await recheck(route, "accepted", "cleared", order, false);
      }
    }

    // The connection beside the dead one has read articles when the settings query fails. The
    // batch still fails as a whole, returns none of them, and counts what it transferred. With
    // `reading`, that connection has an article under way and one more to ask for.
    const partial = async (route, reading) => {
      const name = `partial-${route}-${reading ? "reading" : "done"}`;
      const host = `closing-${name}.example.net`;
      const sealed = seal({ servers: [{ ...server(host, "partial"),
        policy: { reuse_connections: true, pipeline_depth: 1, quota_bytes: 1e9 } }] });
      const usage = async () => db.prepare("SELECT bytes, tried, failed FROM server_transfer_daily WHERE host = ?").bind(host).first();
      await run("a", sealed);
      await restart(sealed);
      await check(`${name}, batch that leaves a connection`, send(route, "a", sealed, { host, lanes: 1 }),
        { status: 200, read: 1, asked: [`partial@${host}`] });
      const one = await usage();
      await check(`${name}, usage of one article`, [one.bytes > 0, one.tried, one.failed], [true, 1, 0]);

      const object = providers.idFromName(route === "lane" ? `${host}#1` : host).toString();
      const [read, failed] = [0, 0].map(() => Promise.withResolvers());
      const each = reading ? 3 : 1;
      const ids = Array.from({ length: 2 * each }, (_, i) => `<${name}-${i}>`);
      const from = asked.length;
      let dead = false;
      on.body = async (id) => {
        const place = ids.indexOf(id);
        if (place === 0) {
          await read.promise;
          return dead = true;
        }
        // Asking for the next article shows that the batch has the one before it.
        if (reading && place === each + 1) {
          read.resolve();
          await failed.promise;
        } else if (!reading) globalThis.setTimeout(read.resolve, 100);
        return false;
      };
      on.settings = async (id) => id === object && dead ? "fail" : undefined;
      on.failed = () => failed.resolve();
      await watch("settings");
      const response = await routes[route](JSON.stringify({
        job: "a", server: 0, ids, snapshot: digest(sealed), lanes: route === "lane" ? 1 : 2,
        ...(route === "lane" && { shard: 1, shards: 2 }),
      }), host);
      const text = Buffer.from(await response.arrayBuffer()).toString("latin1");
      await watch("");
      for (const event of Object.keys(on)) delete on[event];
      await check(`${name}, status and leaked articles`, [response.status, /articles|=ybegin|abc/.test(text)], [500, false]);
      const wanted = [ids[0], ...ids.slice(each, reading ? each + 2 : each + 1)];
      await check(`${name}, articles asked for`, asked.slice(from).map((line) => line.split(" ")[1]).sort(), wanted.sort());
      const total = await usage();
      const good = reading ? 2 : 1;
      await check(`${name}, usage`, [total.bytes - one.bytes, total.tried - 1, total.failed], [good * one.bytes, good + 1, 1]);
      const start = logins.length;
      let next;
      await until(async () => (next = await send(route, "a", sealed, { host })).status !== 429, `${name}: the next batch is answered`);
      await check(`${name}, next batch`, [next.status, next.read, logins.length - start], [200, 1, 1]);
    };
    for (const route of ["original", "lane"]) {
      for (const reading of [true, false]) await partial(route, reading);
    }

    // A lease without a failure is refused for a stopped job, and records nothing.
    const leaseHost = "lease-stopped.example.net";
    const leased = seal({ servers: [server(leaseHost, "leased")] });
    const lease = async () => {
      const reply = await providers.get(providers.idFromName(leaseHost)).fetch("https://provider.internal/lease", {
        method: "POST",
        body: JSON.stringify({ job: "a", server: 0, snapshot: digest(leased), shard: 1, shards: 2, cap: 4, holding: 0 }),
      });
      return [reply.status, Number(await reply.text()) > 0];
    };
    await run("a", leased);
    await check("lease of a running job", lease(), [200, true]);
    await stop("a", stopped["finished and cleaned up"]);
    await check("lease of a stopped job", lease(), [409, false]);
    await run("a", leased);
    await check("lease after a stopped job's", lease(), [200, true]);

    // A lane object that still holds its lease queries only its batch's settings, first of all and
    // right before it reads. A lease lasts a second.
    // The provider is this check's own: an object that had sockets and was evicted while idle
    // refuses batches for a second when it starts again.
    const warmHost = "warm-lane.example.net";
    const warmLane = seal({ servers: [server(warmHost, "warm")] });
    await run("a", warmLane);
    let leases = 0;
    on.leased = () => { leases += 1; };
    const lane = () => send("lane", "a", warmLane, { host: warmHost });
    const warmed = { status: 200, read: 1, asked: [`warm@${warmHost}`] };
    await check("lane, first batch", lane(), warmed);
    await until(async () => {
      await used();
      leases = 0;
      await check("lane, warm batch", lane(), warmed);
      const { queries, decrypts } = await used();
      // A renewed lease adds the original object's query and the check after the wait.
      await check(`lane, settings queries and decrypts with ${leases} new leases`, [queries, decrypts], [2 + 2 * leases, 0]);
      return !leases;
    }, "a warm batch uses the lease of the one before it");
    delete on.leased;

    assert.deepEqual(wrong, [], `article batches\n${wrong.join("\n")}`);
    process.stdout.write(`Article batches follow their job: ${sent} batches, ${asked.length} articles read\n`);
  } finally {
    holds.forEach(({ resolve }) => resolve());
    await mf.dispose();
  }
}
