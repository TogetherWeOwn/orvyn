import { DurableObject } from "cloudflare:workers";
import { ProviderConnections as Lane } from "../lane-build/index.js";
import { ProviderConnections as Original } from "../original-build/index.js";
import { ProviderConnections as Restarted } from "../restarted-build/index.js";

/// Time moves only when the test moves it or a timer runs out.
let now = Date.UTC(2027, 0);
const RealDate = Date;
globalThis.Date = class extends RealDate {
  constructor(...args) {
    super(...(args.length ? args : [now]));
  }
  static now() {
    return now;
  }
};
const { setTimeout } = globalThis;
globalThis.setTimeout = (run, delay = 0, ...rest) => setTimeout((...args) => {
  now += delay;
  run(...args);
}, delay, ...rest);

const tell = async (event) => (await fetch(`https://${event}.example.net/`, { method: "POST", body: "{}" })).text();
const reads = { job: "FROM jobs WHERE id", live: "SELECT sealed FROM configuration WHERE id = 1" };
let report = {};

/// The Worker knows a D1 binding by the name of its class.
class D1Database {
  failing = "";

  constructor(inner) {
    this.inner = inner;
  }

  prepare(query) {
    const fails = this.failing && query.trimStart().startsWith("SELECT")
      && (this.failing === "live" ? query.startsWith(reads.live) : query.includes(reads.job));
    if (!fails) return this.inner.prepare(query);
    const statement = this.inner.prepare("SELECT 1 FROM injected_failure");
    return { bind: () => statement, first: (...args) => statement.first(...args) };
  }

  batch(statements) {
    return this.inner.batch(statements);
  }
}

/// Each build is a module instance with a cache of its own, so a restarted original object knows
/// no job's settings.
export class ProviderConnections extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.database = new D1Database(env.DB);
    this.observed = new Proxy(env, {
      get: (target, property) => property === "DB" ? this.database : Reflect.get(target, property, target),
    });
    this.provider = new (ctx.id.name.includes("#") ? Lane : Original)(ctx, this.observed);
  }

  async fetch(request) {
    const pathname = new URL(request.url).pathname;
    if (pathname !== "/lease" && pathname !== "/lease-report") return this.provider.fetch(request);
    const lease = await request.json();
    const reported = Boolean(lease.failure ?? lease.refused);
    const leased = async () => Number(await this.ctx.storage.get("leases") ?? 0);
    const fault = reported && JSON.parse(await tell("report"));
    if (reported && fault.legacy && pathname === "/lease-report") {
      return new Response("Not Found", { status: 404 });
    }
    if (reported) {
      const { cold, failing, drop } = fault;
      if (cold && (drop !== "after" || fault.attempt === 2)) {
        this.provider = new Restarted(this.ctx, this.observed);
      }
      this.database.failing = failing ?? "";
      report = { at: now, before: await leased() };
      if (drop === "before") return new Response("unavailable", { status: 503 });
    }
    const response = await this.provider.fetch(new Request(request.url, { method: "POST", body: JSON.stringify(lease) }));
    if (reported) {
      this.database.failing = "";
      if (fault.drop === "after") return new Response("reply lost", { status: 503 });
      Object.assign(report, { status: response.status, after: await leased() });
    }
    return response;
  }

  alarm() {
    return this.provider.alarm();
  }
}

export default {
  async fetch(request) {
    const seconds = Number(new URL(request.url).searchParams.get("seconds"));
    now = Math.max(now, report.at + seconds * 1000);
    return Response.json({ ...report, passed: (now - report.at) / 1000 });
  },
};
