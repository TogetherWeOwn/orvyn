import { DurableObject } from "cloudflare:workers";
import { ProviderConnections as Lane } from "../lane-build/index.js";
import { ProviderConnections as Original } from "../original-build/index.js";
import { ProviderConnections as Restarted } from "../restarted-build/index.js";

const tell = async (event, detail) =>
  (await fetch(`https://${event}.example.net/`, { method: "POST", body: JSON.stringify(detail) })).text();

/// The provider object's database. Its next `failing` reads of settings run a query that the local
/// D1 rejects instead, so the Worker gets D1's own error. Every version reads the live settings,
/// some of them alone when it still has the job's decoded.
class D1Database {
  failing = 0;
  failed = [];

  constructor(inner) {
    this.inner = inner;
  }

  prepare(query) {
    const observe = (statement) => ({
      bind: (...values) => observe(statement.bind(...values)),
      first: (...args) => {
        if (this.failing <= 0) return statement.first(...args);
        this.failing -= 1;
        this.failed.push(query.includes("FROM jobs") ? "job" : "live");
        return this.inner.prepare("SELECT 1 FROM injected_failure").first(...args);
      },
    });
    const statement = this.inner.prepare(query);
    return query.includes("SELECT sealed FROM configuration") ? observe(statement) : statement;
  }

  batch(statements) {
    return this.inner.batch(statements);
  }
}

/// The lane objects and the original object of a provider each run a build of their own. Every
/// build is a module instance, so none sees the settings another has decoded.
export class ProviderConnections extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    const database = new D1Database(env.DB);
    this.database = database;
    this.observed = new Proxy(env, {
      get: (target, property) => property === "DB" ? database : Reflect.get(target, property, target),
    });
    this.provider = new (ctx.id.name.includes("#") ? Lane : Original)(ctx, this.observed);
  }

  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/fixture-restart") {
      this.provider = new Restarted(this.ctx, this.observed);
      return new Response(null, { status: 204 });
    }
    if (pathname !== "/lease" && pathname !== "/lease-report") return this.provider.fetch(request);
    const lease = await request.json();
    const { failure, refused, cooldown } = lease;
    const report = failure || refused || cooldown;
    // Turns the report into that of a lane object from before cooldowns were reported.
    if (report && this.env.LEGACY_LANE === "1") {
      lease.failure = failure ?? refused;
      delete lease.refused;
      delete lease.report;
      delete lease.cooldown;
    }
    if (report) this.database.failing = Number(await tell("reporting", {}));
    const response = await this.provider.fetch(new Request(request.url, { method: "POST", body: JSON.stringify(lease) }));
    if (report) {
      const failed = this.database.failed.splice(0);
      this.database.failing = 0;
      await tell("reported", { failure, refused, cooldown, status: response.status, failed });
    }
    return response;
  }

  alarm() {
    return this.provider.alarm();
  }
}

export default { fetch: () => new Response(null, { status: 404 }) };
