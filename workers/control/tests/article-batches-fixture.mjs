import { DurableObject } from "cloudflare:workers";
import { ArticleService, ProviderConnections as Provider } from "../articles-build/index.js";

const used = { queries: 0, quotas: 0, decrypts: 0, polls: 0 };

// A batch that waits for a connection looks again on a timer of this length.
const { setTimeout } = globalThis;
globalThis.setTimeout = (run, delay, ...rest) => {
  if (delay === 20 || delay === 500) used.polls++;
  return setTimeout(run, delay, ...rest);
};

class D1Database {
  constructor(inner, ctx) {
    this.inner = inner;
    this.ctx = ctx;
  }

  prepare(query) {
    if (/\bsealed\b/.test(query)) used.queries++;
    const statement = this.inner.prepare(query);
    if (this.ctx && watched === "settings" && /\bsealed\b/.test(query)) {
      return { bind: (...values) => ({ first: (...args) => this.failing("settings", "first", statement.bind(...values), args) }) };
    }
    if (this.ctx && watched === "settings" && query.includes("INSERT INTO server_transfer_daily")) {
      return { bind: (...values) => ({ run: (...args) => this.failing("usage", "run", statement.bind(...values), args) }) };
    }
    if (!this.ctx || !query.includes("SELECT quota_used_bytes")) return statement;
    used.quotas++;
    return { bind: (...values) => {
      const bound = statement.bind(...values);
      return { first: (...args) => watch("quota", this.ctx, () => bound.first(...args)) };
    } };
  }

  /// The test may make the query fail, and hears when the batch has the error.
  async failing(event, method, statement, args) {
    const hostname = String(this.ctx.id);
    if (await (await tell(event, { hostname })).text() !== "fail") return statement[method](...args);
    const failed = () => setTimeout(() => this.ctx.waitUntil(tell("failed", { hostname })), 0);
    return this.inner.prepare("SELECT 1 FROM injected_failure")[method]().finally(failed);
  }

  batch(statements) {
    return this.inner.batch(statements);
  }
}

function observed(env, ctx) {
  const database = new D1Database(env.DB, ctx);
  return new Proxy(env, {
    get(target, property) {
      if (property === "CONFIG_KEY") used.decrypts++;
      return property === "DB" ? database : Reflect.get(target, property, target);
    },
  });
}

/// The operation after which the test may change the job, set through `/fixture-watch`.
let watched = "";
async function watch(name, ctx, run) {
  const result = await run();
  if (watched === name) await tell(name, { hostname: String(ctx.id) });
  return result;
}

const tell = (event, detail) =>
  fetch(`https://${event}.example.net/`, { method: "POST", body: JSON.stringify(detail) });

/// Stands in for "cloudflare:sockets". The test answers each BODY command.
export function connect({ hostname }) {
  const { readable, writable } = new IdentityTransformStream();
  const wire = writable.getWriter();
  const closed = Promise.withResolvers();
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();
  const say = (line) => wire.write(encoder.encode(`${line}\r\n`));
  let user = "";
  let pending = "";
  const answer = async (line) => {
    if (line.startsWith("AUTHINFO USER ")) {
      user = line.slice(14);
      // The test may answer in the provider's place, or close the connection.
      const reply = await (await tell("login", { hostname, user })).text();
      return reply === "close" ? wire.close() : say(reply || "381 more");
    }
    if (line.startsWith("AUTHINFO PASS ")) return say("281 ok");
    if (line.startsWith("BODY ")) {
      const reply = await fetch("https://news.example.net/", {
        method: "POST", body: JSON.stringify({ hostname, user, id: line.slice(5) }),
      });
      if (reply.status === 204) return wire.close();
      return wire.write(new Uint8Array(await reply.arrayBuffer()));
    }
    return say(line === "QUIT" ? "205 bye" : "200 ok");
  };
  let answers = say("200 ready").catch(() => {});
  const close = async () => {
    if (hostname.startsWith("closing-")) await tell("closing", { hostname });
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

function watchedState(ctx) {
  const pass = (target, property) => {
    const value = Reflect.get(target, property, target);
    return typeof value === "function" ? value.bind(target) : value;
  };
  const storage = new Proxy(ctx.storage, {
    get(target, property) {
      if (property === "get") {
        return (...args) => args[0]?.includes?.("retry_after") && Array.isArray(args[0])
          ? watch("cooldown", ctx, () => target.get(...args)) : target.get(...args);
      }
      if (property !== "put") return pass(target, property);
      return (...args) => args[0] === "leases" ? watch("ledger", ctx, () => target.put(...args)) : target.put(...args);
    },
  });
  return new Proxy(ctx, {
    get: (target, property) => property === "storage" ? storage : pass(target, property),
  });
}

/// Keeps evicted objects from being garbage collected. That closes their kept connections
/// outside any request, and a batch that runs at that moment can then wait forever.
const providers = [];

export class ProviderConnections extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.provider = new Provider(watchedState(ctx), observed(env, ctx));
    providers.push(this.provider);
  }

  async fetch(request) {
    // Lets the test change the job between the batch's route and its provider object.
    const { pathname } = new URL(request.url);
    if (pathname === "/original" && (await request.clone().text()).includes("<forwarded")) {
      await tell("forwarded", {});
    }
    const lease = (pathname === "/lease" || pathname === "/lease-report") && await request.clone().json();
    const response = await this.provider.fetch(request);
    if (lease) {
      const answer = await response.clone().text();
      await tell("leased", { job: lease.job, failure: lease.failure ?? lease.refused, status: response.status, answer });
    }
    return response;
  }

  alarm() {
    return this.provider.alarm();
  }
}

export default {
  async fetch(request, env) {
    const { pathname } = new URL(request.url);
    if (pathname === "/fixture-watch") {
      watched = await request.text();
      return new Response(null, { status: 204 });
    }
    if (pathname === "/fixture-used") {
      const seen = { ...used };
      Object.assign(used, { queries: 0, quotas: 0, decrypts: 0, polls: 0 });
      return Response.json(seen);
    }
    return new ArticleService().fetch(request, observed(env));
  },
};
