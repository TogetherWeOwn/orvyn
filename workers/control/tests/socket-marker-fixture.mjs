import { DurableObject } from "cloudflare:workers";
import { ProviderConnections as Provider } from "../articles-build/index.js";

// Time stands still unless the test moves it, so a delay after a restart is exact.
const RealDate = Date;
let clock = RealDate.now();
globalThis.Date = class extends RealDate {
  constructor(...args) {
    super(...(args.length ? args : [clock]));
  }

  static now() {
    return clock;
  }
};

// Let the test release a reader only once its successor is waiting for capacity.
let watchPoll = false;
const { setTimeout } = globalThis;
globalThis.setTimeout = (run, delay, ...args) => {
  if (watchPoll && delay === 20) {
    watchPoll = false;
    void tell("waiting", {});
  }
  return setTimeout(run, delay, ...args);
};

const connects = {};
/// For each object, whether the marker was set at each settings read that the test made fail.
const faults = {};
const alarms = new Map();
const marked = async (storage) => Number(await storage.get("leases") ?? 0) >= 2 ** 32;
const tell = async (event, detail) =>
  (await fetch(`https://${event}.example.net/`, { method: "POST", body: JSON.stringify(detail) })).text();

/// Stands in for "cloudflare:sockets". The test decides when a BODY command is answered.
export function connect({ hostname }) {
  connects[hostname] = (connects[hostname] ?? 0) + 1;
  const { readable, writable } = new IdentityTransformStream();
  const wire = writable.getWriter();
  const closed = Promise.withResolvers();
  const decoder = new TextDecoder();
  const say = (text) => wire.write(new TextEncoder().encode(text));
  const answer = async (line) => {
    if (line.startsWith("AUTHINFO USER ")) return say("381 more\r\n");
    if (line.startsWith("AUTHINFO PASS ")) return say("281 ok\r\n");
    if (line.startsWith("BODY ")) return say(await tell("body", { id: line.slice(5) }));
    return say(line === "QUIT" ? "205 bye\r\n" : "200 ok\r\n");
  };
  let answers = say("200 ready\r\n").catch(() => {});
  let pending = "";
  const close = async () => {
    if (hostname.startsWith("original-closing-")) await tell("closing", { hostname });
    await wire.close().catch(() => {});
    closed.resolve();
  };
  return {
    readable,
    writable: new WritableStream({
      write(chunk) {
        pending += decoder.decode(chunk, { stream: true });
        const lines = pending.split("\r\n");
        pending = lines.pop();
        for (const line of lines) answers = answers.then(() => answer(line)).catch(() => {});
      },
      close,
      abort: close,
    }),
    opened: Promise.resolve({ remoteAddress: "fixture", localAddress: "fixture" }),
    closed: closed.promise,
    close,
  };
}

class D1Database {
  constructor(inner, ctx) {
    this.inner = inner;
    this.ctx = ctx;
  }

  prepare(query) {
    const statement = this.inner.prepare(query);
    if (!query.includes("snapshot IS NOT NULL")) return statement;
    return { bind: (...values) => {
      const bound = statement.bind(...values);
      return { first: async (...args) => {
        const detail = { object: String(this.ctx.id), marked: await marked(this.ctx.storage) };
        if (await tell("check", detail) === "fail") {
          (faults[detail.object] ??= []).push(detail.marked);
          throw new Error("fixture database error");
        }
        return bound.first(...args);
      } };
    } };
  }

  batch(statements) {
    return this.inner.batch(statements);
  }
}

function proxy(target, replaced) {
  return new Proxy(target, {
    get(inner, property) {
      if (property in replaced) return replaced[property];
      const value = Reflect.get(inner, property, inner);
      return typeof value === "function" ? value.bind(inner) : value;
    },
  });
}

/// Keeps restarted objects from being garbage collected, which closes their connections outside
/// any request.
const providers = [];

export class ProviderConnections extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    const id = String(ctx.id);
    // The test runs the alarm, because the real one does not follow the fixture's clock.
    const storage = proxy(ctx.storage, {
      getAlarm: async () => alarms.get(id) ?? null,
      setAlarm: async (due) => { alarms.set(id, Number(due)); },
    });
    this.provider = new Provider(proxy(ctx, { storage }), proxy(env, { DB: new D1Database(env.DB, ctx) }));
    providers.push(this.provider);
  }

  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/fixture-marked") return Response.json(await marked(this.ctx.storage));
    if (pathname === "/fixture-restart") {
      await this.ctx.storage.sync();
      this.ctx.abort("fixture restart");
    }
    if (pathname === "/fixture-due") return Response.json(alarms.get(String(this.ctx.id)) ?? null);
    if (pathname === "/fixture-alarm" || pathname === "/fixture-expire") {
      const due = alarms.get(String(this.ctx.id));
      if (due === undefined) return Response.json(false);
      alarms.delete(String(this.ctx.id));
      if (pathname === "/fixture-alarm") clock = Math.max(clock, due);
      await this.provider.alarm();
      return Response.json(true);
    }
    return this.provider.fetch(request);
  }
}

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/advance") clock += Number(await request.text());
    if (pathname === "/watch-poll") watchPoll = true;
    return Response.json({ connects, faults, clock });
  },
};
