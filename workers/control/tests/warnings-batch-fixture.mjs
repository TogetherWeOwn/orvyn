import { WorkerEntrypoint } from "cloudflare:workers";
import Control from "../build/index.js";

// Runs the real Control module against a D1 binding that counts round trips and
// configuration reads, and reports both in response headers.
export default class extends WorkerEntrypoint {
  async fetch(request) {
    let calls = 0;
    let configReads = 0;
    const seen = [];
    const real = new WeakMap();
    const note = (query) => {
      // The credential check and background diagnostics bookkeeping are not part of the route.
      if (query.startsWith("SELECT scope,digest")) {
        calls--;
        return;
      }
      seen.push(query.replace(/\s+/g, " ").slice(0, 60));
      if (query.includes("FROM configuration")) configReads++;
    };
    const wrap = (statement, query) => {
      const proxy = new Proxy(statement, {
        get(target, property) {
          const value = Reflect.get(target, property);
          if (property === "bind") return (...args) => wrap(target.bind(...args), query);
          if (["first", "all", "run", "raw"].includes(property)) {
            return (...args) => {
              calls++;
              note(query);
              return value.apply(target, args);
            };
          }
          return typeof value === "function" ? value.bind(target) : value;
        },
      });
      real.set(proxy, { statement, query });
      return proxy;
    };
    const DB = new Proxy(this.env.DB, {
      get(target, property) {
        const value = Reflect.get(target, property);
        if (property === "prepare") return (query) => wrap(target.prepare(query), query);
        if (property === "batch") {
          return (statements) => {
            calls++;
            for (const item of statements) note(real.get(item).query);
            return value.call(target, statements.map((item) => real.get(item).statement));
          };
        }
        return property !== "constructor" && typeof value === "function" ? value.bind(target) : value;
      },
    });
    const env = Object.assign(Object.create(this.env), { DB });
    // Hold background work until the route's own reads are counted.
    const background = [];
    const ctx = Object.create(this.ctx);
    let route;
    ctx.waitUntil = (promise) => {
      // Reads after the first background task belong to bookkeeping, not the route.
      route ??= { calls, configReads, seen: [...seen] };
      background.push(promise);
    };
    const response = await new Control(ctx, env).fetch(request);
    const counted = new Response(response.body, response);
    route ??= { calls, configReads, seen };
    counted.headers.set("x-d1-calls", String(route.calls));
    counted.headers.set("x-d1-queries", JSON.stringify(route.seen));
    counted.headers.set("x-config-reads", String(route.configReads));
    await Promise.allSettled(background);
    return counted;
  }
}
