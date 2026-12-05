import { DictionaryShard as Shard } from "../archive-build/index.js";

const runner = scope => `rar5-extract-${scope}`;

export default {
  async fetch(request, env) {
    if (request.method !== "POST" || !env.PROOF_KEY
      || request.headers.get("authorization") !== `Bearer ${env.PROOF_KEY}`) {
      return new Response(null, { status: 404 });
    }
    const url = new URL(request.url);
    const job = url.searchParams.get("job");
    const scope = url.searchParams.get("scope");
    const stub = env.DICTIONARIES.getByName(runner(scope));
    const forward = (path, init) => stub.fetch(`https://dictionary.internal${path}`, { method: "POST", ...init });
    switch (url.pathname) {
      case "/cleanup":
        return forward("/extract-cleanup", { body: JSON.stringify({ job, scope, index: 0, deadline: 0, overlap: false }) });
      case "/seed":
      case "/inspect":
      case "/fail-get":
        return forward(`/__fixture${url.pathname}`);
      default:
        return new Response(null, { status: 404 });
    }
  },
};

// Runs the real Wasm dictionary object. Requests it issues through its own environment are
// counted here: one per shard request and one per STAGING class B read.
export class DictionaryShard {
  constructor(state, env) {
    this.state = state;
    this.trace = { shards: [], gets: [] };
    this.failGet = false;
    this.shard = new Shard(state, {
      ...env,
      DICTIONARIES: this.namespace(env.DICTIONARIES),
      STAGING: this.bucket(env.STAGING),
    });
  }

  namespace(target) {
    const count = (real, name) =>
      new Proxy(real, {
        get: (stub, property) => {
          if (property === "fetch") return (...args) => {
            const request = new Request(...args);
            this.trace.shards.push({ name, method: request.method, path: new URL(request.url).pathname });
            return stub.fetch(request);
          };
          const value = Reflect.get(stub, property);
          return typeof value === "function" && property !== "constructor" ? value.bind(stub) : value;
        },
      });
    return new Proxy(target, {
      get: (namespace, property) => {
        if (property === "getByName") return name => count(namespace.getByName(name), name);
        if (property === "get") return id => count(namespace.get(id), id.name ?? String(id));
        const value = Reflect.get(namespace, property);
        return typeof value === "function" && property !== "constructor" ? value.bind(namespace) : value;
      },
    });
  }

  bucket(target) {
    return new Proxy(target, {
      get: (bucket, property) => {
        if (property === "get" || property === "head") return async (...args) => {
          this.trace.gets.push({ call: property, key: args[0] });
          if (this.failGet) throw new Error("fixture staging read failure");
          return bucket[property](...args);
        };
        const value = Reflect.get(bucket, property);
        return typeof value === "function" && property !== "constructor" ? value.bind(bucket) : value;
      },
    });
  }

  async fetch(request) {
    const { pathname } = new URL(request.url);
    const storage = this.state.storage;
    if (pathname === "/__fixture/seed") {
      // Runner state a real slice leaves behind: key-value rows, SQLite tables and a lifetime alarm.
      await storage.put("fixture", "state");
      storage.sql.exec("CREATE TABLE IF NOT EXISTS fixture_pages (page INTEGER PRIMARY KEY, body BLOB)");
      storage.sql.exec("INSERT OR REPLACE INTO fixture_pages VALUES (1, x'00')");
      await storage.setAlarm(Date.now() + 3_600_000);
      return Response.json(null);
    }
    if (pathname === "/__fixture/inspect") {
      const tables = storage.sql.exec("SELECT count(*) AS n FROM sqlite_master WHERE name = 'fixture_pages'").one().n;
      return Response.json({ keys: (await storage.list()).size, tables, alarm: await storage.getAlarm() });
    }
    if (pathname === "/__fixture/fail-get") {
      this.failGet = true;
      return Response.json(null);
    }
    this.trace = { shards: [], gets: [] };
    const response = await this.shard.fetch(request);
    // Sharded dictionary requests are the same class, so a trace header needs no extra route.
    const headers = new Headers(response.headers);
    headers.set("x-fixture-trace", JSON.stringify(this.trace));
    return new Response(response.body, { status: response.status, headers });
  }

  alarm() {
    return this.shard.alarm();
  }
}
