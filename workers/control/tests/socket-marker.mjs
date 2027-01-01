import assert from "node:assert/strict";
import { createCipheriv, createHash, randomBytes } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { crc32 } from "node:zlib";
import { migrate } from "./migrations.mjs";

const root = new URL("../", import.meta.url);
const configKey = randomBytes(32);
// How long an object that may have lost its sockets refuses batches after a restart.
const SETTLE_MS = 1_000;
const WAIT_MS = 30_000;

async function within(promise, label) {
  let timer;
  const late = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label} took over ${WAIT_MS} ms`)), WAIT_MS);
  });
  try {
    return await Promise.race([promise, late]);
  } finally {
    clearTimeout(timer);
  }
}

/// Waits until a batch reaches a point where the test holds it, and fails as soon as it ends first.
const reach = (reached, answer, label) => Promise.race([
  reached,
  answer.then((status) => assert.fail(`${label} ended early: ${JSON.stringify(status)}`)),
]);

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
  return `222 0 ${id}\r\n=ybegin line=128 size=3 name=a.txt\r\n${data}\r\n=yend size=3 crc32=${crc}\r\n.\r\n`;
}

/// Restarts provider objects after the last settings check refused a batch. The object marks that
/// it may have sockets before that check, and an object that starts with the mark refuses batches
/// for a second.
export async function assertSocketMarker(wrangler) {
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(wrangler))("miniflare");
  const modules = await Promise.all([
    ["ESModule", "tests/socket-marker-fixture.mjs"],
    ["ESModule", "articles-build/index.js"],
    ["CompiledWasm", "articles-build/index_bg.wasm"],
  ].map(async ([type, path]) => ({
    type, path: fileURLToPath(new URL(path, root)), contents: await readFile(new URL(path, root)),
  })));
  const contents = modules[1].contents.toString();
  modules[1].contents = contents.replace('"cloudflare:sockets"', '"../tests/socket-marker-fixture.mjs"');
  assert.notEqual(modules[1].contents, contents, "the fixture replaces the provider's sockets");

  const on = {};
  const checks = new Map();
  const gates = new Set();
  /// A promise that the test resolves, or that ends with the test.
  const gate = () => {
    const made = Promise.withResolvers();
    gates.add(made);
    return made;
  };
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "socket-marker", compatibilityDate: "2026-04-01", modules,
      bindings: { CONFIG_KEY: configKey.toString("base64"), BYOB_READS: "1" },
      d1Databases: { DB: "socket-marker" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
      async outboundService(request) {
        const event = new URL(request.url).hostname.split(".")[0];
        const detail = await request.json();
        if (event === "check") checks.set(detail.object, (checks.get(detail.object) ?? 0) + 1);
        const reply = await on[event]?.(detail);
        return new Response(event === "body" ? article(detail.id) : reply);
      },
    }],
  }));
  try {
    const db = await mf.getD1Database("DB");
    await migrate(db, wrangler);
    const worker = await mf.getWorker("socket-marker");
    const providers = await mf.getDurableObjectNamespace("PROVIDERS");
    await db.batch([
      db.prepare("INSERT INTO configuration (id, sealed) VALUES (1, ?)").bind(seal({ servers: [] })),
      db.prepare("INSERT INTO jobs (id, name, category, priority, bytes) VALUES ('a', 'a', 'fixture', 0, 3)"),
    ]);
    const stop = () => db.prepare("UPDATE jobs SET state = 'completed', running = 0 WHERE id = 'a'").run();
    const fixture = (path, body) => within(
      worker.fetch(`https://fixture.internal/${path}`, { method: "POST", body }).then((reply) => reply.json()), `fixture ${path}`);
    const advance = (ms) => fixture("advance", String(ms));
    const clock = async () => (await fixture("")).clock;

    const wrong = [];
    const check = (label, actual, expected) => {
      try {
        assert.deepEqual(actual, expected);
      } catch {
        wrong.push(`${label}: ${JSON.stringify(actual)}, expected ${JSON.stringify(expected)}`);
      }
    };

    /// A provider of its own, read through its original object or through a lane object.
    const provider = async (route, name, connections = 4) => {
      const host = `${route}-${name}.example.net`;
      const server = {
        host, port: 563, connections, login: { username: "user", password: "password" },
        transport: { mode: "direct_tls" }, policy: { reuse_connections: true },
      };
      const sealed = seal({ servers: [server] });
      const id = providers.idFromName(route === "lane" ? `${host}#1` : host);
      const call = (path, body) => within((async () => {
        const response = await providers.get(id).fetch(`https://provider.internal/${path}`, { method: "POST", body });
        return { status: response.status, body: await response.text() };
      })(), `${host} ${path}`);
      const run = () => db.prepare("UPDATE jobs SET state = 'active', running = 1, started = 1, cleanup = 0, snapshot = ? WHERE id = 'a'")
        .bind(sealed).run();
      let sent = 0;
      const saveSettings = (settings) => db.prepare("UPDATE configuration SET sealed = ? WHERE id = 1")
        .bind(seal(settings(server))).run();
      // An object keeps the sockets only of a provider that is still saved.
      await db.prepare("UPDATE configuration SET sealed = ? WHERE id = 1").bind(sealed).run();
      await run();
      const request = (count = 1) => call(route, JSON.stringify({
        job: "a", server: 0, ids: Array.from({ length: count }, () => `<${route}-${name}-${sent += 1}>`), lanes: 1,
        snapshot: createHash("sha256").update(sealed).digest("hex").slice(0, 32),
        ...(route === "lane" && { shard: 1, shards: 2 }),
      }));
      return {
        object: id.toString(),
        run,
        request,
        send: async (count) => (await request(count)).status,
        saveSettings,
        save: (policy, enabled = true) => saveSettings(() => ({
          servers: [{ ...server, enabled, policy: { ...server.policy, ...policy } }],
        })),
        checks: () => checks.get(id.toString()) ?? 0,
        faults: async () => (await fixture("")).faults[id.toString()] ?? [],
        marked: async () => JSON.parse((await call("fixture-marked")).body),
        due: async () => JSON.parse((await call("fixture-due")).body),
        expire: async () => JSON.parse((await call("fixture-expire")).body),
        alarm: async () => JSON.parse((await call("fixture-alarm")).body),
        restart: () => assert.rejects(call("fixture-restart"), /fixture restart/),
        connects: async () => (await fixture("")).connects[host] ?? 0,
      };
    };
    /// Holds the next batches at their last settings check. `skip` counts the checks before it
    /// when other batches have already set the marker.
    const hold = (target, count = 1, skip) => {
      const held = Array.from({ length: count }, () => ({ reached: gate(), go: gate() }));
      let next = 0;
      on.check = ({ object, marked }) => {
        if (object !== target.object || next === count) return;
        if (skip === undefined ? !marked : skip-- > 0) return;
        const { reached, go } = held[next++];
        reached.resolve(marked);
        return go.promise;
      };
      return held;
    };
    const refuse = async (target, skip) => {
      const [last] = hold(target, 1, skip);
      const answer = target.send();
      const marked = await reach(last.reached.promise, answer, "the batch to refuse");
      await stop();
      last.go.resolve();
      const status = await answer;
      await target.run();
      return [marked, status];
    };
    /// Shows that `skip` finds the last check: the same batch reads without another one.
    const checkLast = async (label, target, skip) => {
      const [last] = hold(target, 1, skip);
      const answer = target.send();
      const marked = await reach(last.reached.promise, answer, label);
      const before = target.checks();
      last.go.resolve();
      check(`${label}, marker at its last check, answer and later checks`,
        [marked, await answer, target.checks() - before], [true, 200, 0]);
    };
    /// Starts a batch whose article the provider does not send until `go`.
    const read = async (target) => {
      const reached = gate();
      const go = gate();
      on.body = () => {
        delete on.body;
        reached.resolve();
        return go.promise;
      };
      const answer = target.send().catch(() => "lost");
      await reach(reached.promise, answer, "the batch to read");
      return { answer, go: go.resolve };
    };
    /// A restart that lost sockets keeps new batches off the provider for exactly the delay.
    const delayed = async (label, target) => {
      await target.restart();
      const before = await target.connects();
      const statuses = [await target.send()];
      await advance(SETTLE_MS - 1);
      statuses.push(await target.send());
      check(`${label}, connections during the delay`, await target.connects() - before, 0);
      await advance(1);
      statuses.push(await target.send());
      check(`${label}, batches after the restart`, statuses, [429, 429, 200]);
    };

    // Deliver the 6 s alarm just before the renewed socket expires. Keep sending
    // batches every 4 s, delivering subsequent alarms on time, even between batches.
    {
      const target = await provider("original", "staggered", 1);
      await target.save({ reuse_connections: false });
      const start = Math.ceil(await clock() / 6_000) * 6_000;
      const until = async (at) => advance(start + at - await clock());
      const alarms = [];
      const fire = async () => {
        assert.equal(await target.alarm(), true);
        alarms.push(await clock() - start);
      };
      for (const at of [0, 4_000, 7_000]) {
        await until(at);
        assert.equal(await target.send(), 200);
      }
      assert.equal(await target.due(), start + 6_000);
      await until(11_999);
      await fire();
      for (let at = 12_000; at <= 72_000; at += 4_000) {
        const due = await target.due();
        if (due !== null && due <= start + at) await fire();
        await until(at);
        assert.equal(await target.send(), 200);
      }
      // Deliver late again, this time with no replacement client until after
      // the close. A new batch would otherwise arm the next tick just 5 s later.
      await until(85_000);
      await fire();
      assert.equal(await target.due(), null);
      assert.equal(await target.send(), 200);
      await fire();
      check("after the last close", [await target.marked(), await target.due()], [false, null]);
      for (let i = 10; i < alarms.length; i++) {
        assert.ok(alarms[i] - alarms[i - 10] >= 60_000, `rolling minute: ${alarms}`);
      }
      assert.deepEqual(alarms.slice(0, 2), [11_999, 17_999]);
      assert.ok(alarms.every((at, i) => !i || at - alarms[i - 1] >= 6_000), `alarm spacing: ${alarms}`);
    }

    // Run expiry early, just before each cutoff, and late after the replacement.
    // Neither changes the last millisecond in which a socket can be reused.
    for (const hold of [5_000, 30_000]) {
      const target = await provider("original", `cutoff-${hold}`, 1);
      await target.save({ reuse_connections: hold === 30_000 });
      for (let i = 0; i < 2; i++) {
        assert.equal(await target.send(), 200);
        await advance(hold - 1);
        assert.equal(await target.expire(), true);
        assert.equal(await target.due(), await clock() + 6_000);
        assert.equal(await target.send(), 200);
        assert.equal(await target.connects(), 2 * i + 1);
        await advance(hold);
        assert.equal(await target.send(), 200);
        assert.equal(await target.connects(), 2 * i + 2);
        await advance(hold + 6_000);
        assert.equal(await target.expire(), true);
        assert.equal(await target.marked(), false);
        assert.equal(await target.alarm(), false);
      }
    }

    // Save another provider at the final read on both attempts. A spurious
    // 409 on each would use up the default article retry budget.
    {
      const target = await provider("original", "unrelated");
      const statuses = [];
      let bodies = 0;
      on.body = () => { bodies++; };
      for (const connections of [1, 2]) {
        const [last] = hold(target, 1, 1);
        const answer = target.send();
        await reach(last.reached.promise, answer, "unrelated save");
        await target.saveSettings(server => ({
          servers: [{ ...server, host: "other.example.net", connections }, server],
        }));
        last.go.resolve();
        statuses.push(await answer);
      }
      delete on.check;
      delete on.body;
      check("unrelated saves, statuses, dials and bodies", [statuses, await target.connects(), bodies],
        [[200, 200], 1, 2]);
    }

    // The final read must still guard a kept socket, even when time alone
    // makes the provider ineligible while the database is answering.
    for (const [action, expected] of Object.entries({
      cap: 409, proxy: 409, policy: 409, expired: 409, fail: 500, metadata: 200, retries: 200,
    })) {
      const target = await provider("original", `last-${action}`);
      if (action === "expired") await target.save({ expires_at: Math.floor(await clock() / 1000) + 1 });
      assert.equal(await target.send(), 200);
      const [last] = hold(target, 1, 1);
      let bodies = 0;
      on.body = () => { bodies++; };
      const answer = target.send();
      await reach(last.reached.promise, answer, action);
      if (action === "cap") {
        // A second endpoint can lower this provider's connection cap.
        await target.saveSettings(server => ({ servers: [server, { ...server, port: 443, connections: 1 }] }));
      }
      if (action === "proxy") await target.saveSettings(server => ({
        servers: [server], outbound_proxy: { host: "proxy.example.net", port: 1080 },
      }));
      if (action === "policy") await target.save({ reuse_connections: false });
      if (action === "retries") await target.save({ article_attempts: 3 });
      if (action === "expired") await advance(1000);
      if (action === "metadata") await target.saveSettings(server => ({
        servers: [{ ...server, notes: "edited" }], download: { direct_decode: false },
      }));
      last.go.resolve(action === "fail" ? "fail" : undefined);
      check(`${action} before reuse, status, dials and bodies`, [await answer, await target.connects(), bodies],
        [expected, 1, expected === 200 ? 1 : 0]);
      delete on.check;
      delete on.body;
    }

    // The last settings read happens after the waiter picks up the reader's
    // policy. Changing that policy again must also stop a reused connection.
    for (const disable of [false, true]) {
      const label = disable ? "disabled before reuse" : "stable before reuse";
      const target = await provider("original", `reuse-wait-${disable}`, 1);
      for (let attempt = 0; attempt < 2; attempt++) {
        const reader = await read(target);
        await target.save({ timeout_seconds: 10 });
        const waiting = gate();
        on.waiting = waiting.resolve;
        await fixture("watch-poll");
        const [last] = hold(target, 1, 2);
        const late = target.send();
        await reach(waiting.promise, late, label);
        delete on.waiting;
        await target.save({ timeout_seconds: 30 });
        reader.go();
        check(`${label}, reader`, await reader.answer, 200);
        await reach(last.reached.promise, late, label);
        let bodies = 0;
        on.body = () => { bodies++; };
        if (disable) await target.save({ timeout_seconds: 30 }, false);
        last.go.resolve();
        check(`${label}, status and reads`, [await late, bodies], disable ? [409, 0] : [200, 1]);
        delete on.body;
        delete on.check;
        if (disable) await target.save({ timeout_seconds: 30 });
        check(`${label}, next batch`, await target.send(), 200);
        if (!disable) check(`${label}, total dials`, await target.connects(), 1);
      }
    }

    // The first wait refreshes the live policy. The socket left by the reader
    // has a different timeout, so the next batch must also wait for its close.
    for (const revert of [false, true]) {
      const label = revert ? "changed again during close" : "stable after refresh";
      const target = await provider("original", `closing-refresh-${revert}`, 1);
      const reader = await read(target);
      await target.save({ timeout_seconds: 10 });
      const waiting = gate();
      on.waiting = waiting.resolve;
      await fixture("watch-poll");
      const late = target.send();
      await reach(waiting.promise, late, label);
      delete on.waiting;
      await target.save({ timeout_seconds: 20 });
      const closing = gate();
      on.closing = async () => {
        delete on.closing;
        closing.resolve();
        if (revert) await target.save({ timeout_seconds: 10 });
      };
      reader.go();
      check(`${label}, reader`, await reader.answer, 200);
      await reach(closing.promise, late, label);
      check(`${label}, status and total dials`, [await late, await target.connects()],
        revert ? [409, 1] : [200, 2]);
    }

    // Deliver the last idle alarm while a replacement owns the released slot
    // but is still checking the job. No socket has opened to arm another alarm.
    for (const action of ["cancel", "fail", "read", "compete"]) {
      const label = `alarm during replacement, ${action}`;
      const cap = action === "compete" ? 2 : 1;
      const target = await provider("original", `closing-alarm-${action}`, cap);
      assert.equal(await target.send(cap), 200);
      await advance(30_000);
      const closing = gate();
      const release = gate();
      let closed = 0;
      on.closing = () => {
        if (++closed === cap) closing.resolve();
        return release.promise;
      };
      const answer = target.request();
      await reach(closing.promise, answer, label);
      const [last] = hold(target);
      release.resolve();
      assert.equal(await reach(last.reached.promise, answer, label), true);
      delete on.closing;
      assert.equal(await target.alarm(), true);
      assert.deepEqual([await target.marked(), await target.due(), await target.connects()], [true, null, cap]);

      let competitor;
      if (action === "compete") {
        const [other] = hold(target, 1, 1);
        const second = target.send();
        await reach(other.reached.promise, second, label);
        competitor = { other, second };
      }
      if (action === "cancel" || competitor) await stop();
      last.go.resolve(action === "fail" ? "fail" : undefined);
      const response = await answer;
      if (action === "read") {
        assert.deepEqual([response.status, await target.connects(), await target.marked()], [200, 2, true]);
        await delayed(label, target);
        continue;
      }
      if (action === "fail") {
        assert.deepEqual(response, { status: 500, body: "Internal service unavailable" });
        assert.deepEqual(await target.faults(), [true]);
      } else {
        assert.equal(response.status, 409);
      }
      if (competitor) {
        assert.equal(await target.marked(), true);
        competitor.other.go.resolve();
        assert.equal(await competitor.second, 409);
      }
      check(label, [await target.marked(), await target.connects()], [false, cap]);
      await target.run();
      await target.restart();
      check(`${label}, immediate restart`, await target.send(), 200);
    }

    // Both lanes find expired sockets. Keep each close pending independently.
    for (const [action, expected] of Object.entries({
      cancel: [409, 0, 0],
      change: [409, 0, 0],
      unrelated: [200, 2, 2],
      busy: [429, 0, 0],
      one: [200, 1, 1],
    })) {
      const target = await provider("original", `closing-${action}`, 2);
      check(`${action}, prime`, [await target.send(2), await target.connects()], [200, 2]);
      await advance(30_000);
      const closing = [gate(), gate()];
      let count = 0;
      const both = gate();
      on.closing = () => {
        const close = closing[count++];
        if (count === 2) both.resolve();
        return close.promise;
      };
      const reading = gate();
      let bodies = 0;
      on.body = () => { bodies++; reading.resolve(); };
      const late = target.send(2);
      await reach(both.promise, late, action);
      if (action === "cancel") await stop();
      if (action === "change") await target.save({ timeout_seconds: 10 });
      if (action === "unrelated") {
        await target.saveSettings(server => ({ servers: [server, { ...server, host: "other.example.net" }] }));
        closing[1].resolve();
      }
      if (action !== "busy") closing[0].resolve();
      if (action === "one") await reach(reading.promise, late, action);
      if (action === "busy" || action === "one") await advance(10_000);
      const status = await late;
      closing.forEach(({ resolve }) => resolve());
      delete on.closing;
      delete on.body;
      check(`${action}, status, new dials and bodies`, [status, await target.connects() - 2, bodies], expected);
    }

    for (const route of ["original", "lane"]) {
      // The refusals below hold a batch at its last check in these four states.
      let control = await provider(route, "last-fresh");
      await checkLast(`${route}, first batch`, control);
      await checkLast(`${route}, batch beside a kept socket`, control, 1);
      control = await provider(route, "last-reading");
      const other = await read(control);
      await checkLast(`${route}, batch beside a reading one`, control, 1);
      other.go();
      check(`${route}, reading batch beside it`, await other.answer, 200);
      control = await provider(route, "last-restarted");
      check(`${route}, batch before the restart`, await control.send(), 200);
      await control.restart();
      check(`${route}, batch right after the control's restart`, await control.send(), 429);
      await advance(SETTLE_MS);
      await checkLast(`${route}, batch after the restart's delay`, control, route === "lane" ? 2 : 1);

      // Nothing opened a socket, so no restart delays a batch, however often the object restarts.
      let target = await provider(route, "refused");
      check(`${route}, refused batch`, await refuse(target), [true, 409]);
      check(`${route}, marker and connections after the refusal`, [await target.marked(), await target.connects()], [false, 0]);
      await stop();
      const probes = [];
      for (let restart = 0; restart < 3; restart += 1) {
        await target.restart();
        // A stopped job's batch is refused with 409 unless the restart delays it.
        probes.push(await target.send());
        await advance(SETTLE_MS);
      }
      check(`${route}, batches right after each restart`, probes, [409, 409, 409]);
      await target.run();
      await target.restart();
      check(`${route}, running job's batch right after a restart`, await target.send(), 200);

      // The last check may fail instead of refusing the batch.
      target = await provider(route, "failed");
      const [failing] = hold(target);
      const failed = target.request();
      check(`${route}, marker at the check that fails`,
        await reach(failing.reached.promise, failed, `${route}, batch whose last check fails`), true);
      check(`${route}, failed checks before the last one`, await target.faults(), []);
      const before = target.checks();
      failing.go.resolve("fail");
      // The object answers any error with this response. The fixture says which read threw it.
      check(`${route}, batch whose last check failed`, await failed, { status: 500, body: "Internal service unavailable" });
      check(`${route}, failed checks, later checks and connections`,
        [await target.faults(), target.checks() - before, await target.connects()], [[true], 0, 0]);
      check(`${route}, marker after the failed check`, await target.marked(), false);
      await target.restart();
      check(`${route}, batch right after the failed check's restart`, await target.send(), 200);

      // The object stopped before the last check answered. It cannot know that it had no sockets,
      // so it delays once, and the next refusal clears the marker.
      target = await provider(route, "crashed");
      const [crashed] = hold(target);
      const lost = target.send().catch(() => "lost");
      check(`${route}, marker during the last check`, await reach(crashed.reached.promise, lost, `${route}, batch that the restart loses`), true);
      await target.restart();
      crashed.go.resolve();
      check(`${route}, batch that the restart lost`, await lost, "lost");
      check(`${route}, batch after a restart during the last check`, await target.send(), 429);
      await advance(SETTLE_MS);
      // A lane object lost its lease too, and a batch that asks for one checks once more.
      check(`${route}, batch refused after the delay`, await refuse(target, route === "lane" ? 2 : 1), [true, 409]);
      check(`${route}, marker after that refusal`, await target.marked(), false);
      await target.restart();
      check(`${route}, batch after the second restart`, await target.send(), 200);

      // Another batch is reading on its socket.
      target = await provider(route, "reading");
      let reading = await read(target);
      check(`${route}, batch refused beside a reading one`, await refuse(target, 1), [true, 409]);
      check(`${route}, marker while the other batch reads`, await target.marked(), true);
      await delayed(`${route}, reading batch lost`, target);
      reading.go();
      check(`${route}, reading batch that the restart lost`, await reading.answer, "lost");

      // The other batch ends normally, so the alarm clears the marker once its socket closed.
      target = await provider(route, "ended");
      reading = await read(target);
      check(`${route}, batch refused before the other one ends`, await refuse(target, 1), [true, 409]);
      reading.go();
      check(`${route}, batch that ends after the refusal`, await reading.answer, 200);
      check(`${route}, marker while its socket is kept`, await target.marked(), true);
      check(`${route}, alarm and marker after it`, [await target.alarm(), await target.marked()], [true, false]);
      check(`${route}, no alarm after the last close`, await target.alarm(), false);

      // Only a kept socket is left.
      target = await provider(route, "idle");
      check(`${route}, batch that leaves its socket`, await target.send(), 200);
      check(`${route}, batch refused beside a kept socket`, await refuse(target, 1), [true, 409]);
      check(`${route}, marker while the socket is kept`, await target.marked(), true);
      await delayed(`${route}, kept socket lost`, target);

      // Two batches are past the marker and have no socket yet. The first refusal leaves the
      // marker to the other batch, which opens a socket or clears the marker itself.
      for (const second of ["reads", "refused"]) {
        const label = `${route}, second batch ${second}`;
        target = await provider(route, `both-${second}`);
        const [one, two] = hold(target, 2);
        const first = target.send();
        await reach(one.reached.promise, first, `${label}, first batch`);
        // Every check now finds the marker, so let the second batch's first check pass.
        const last = on.check;
        let passed = false;
        on.check = (detail) => {
          if (detail.object === target.object && !passed) {
            passed = true;
            return;
          }
          return last(detail);
        };
        const late = second === "reads" ? read(target) : target.send();
        await reach(two.reached.promise, late, `${label}, second batch`);
        const before = target.checks();
        await stop();
        one.go.resolve();
        check(`${label}, first batch`, await first, 409);
        check(`${label}, marker after the first batch`, await target.marked(), true);
        if (second === "reads") await target.run();
        two.go.resolve();
        if (second === "refused") {
          check(`${label}, second batch`, await late, 409);
          check(`${label}, marker after both`, [await target.marked(), await target.connects()], [false, 0]);
          await target.run();
          await target.restart();
          check(`${label}, batch right after the restart`, await target.send(), 200);
        } else {
          const { go } = await late;
          check(`${label}, checks after its last one`, target.checks() - before, 0);
          await delayed(label, target);
          go();
        }
      }
      delete on.check;
    }

    assert.deepEqual(wrong, [], `socket marker\n${wrong.join("\n")}`);
    process.stdout.write("Socket marker outlives a refused batch only while another batch has sockets\n");
  } finally {
    gates.forEach(({ resolve }) => resolve());
    await mf.dispose();
  }
}
