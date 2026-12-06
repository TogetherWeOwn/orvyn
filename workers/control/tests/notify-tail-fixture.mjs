import { QueueCoordinator as Coordinator } from "../build/index.js";

const claim = "UPDATE service_notifications SET next_attempt = unixepoch() + 30";
const delaySelect = "SELECT max(1, next_attempt - unixepoch()) AS delay";

// Counts each D1 round trip: one per executed statement and one per batch.
class D1Database {
  constructor(db) {
    this.db = db;
    this.trips = [];
    this.delays = [];
    this.delayReads = 0;
  }

  wrap(statement, query) {
    const record = (kind) => this.trips.push(`${kind}: ${query}`);
    return {
      statement,
      bind: (...args) => this.wrap(statement.bind(...args), query),
      first: async (column) => {
        record("first");
        const value = await statement.first(column);
        if (query.startsWith(delaySelect)) {
          this.delayReads++;
          this.delays.push(value ?? null);
        }
        return value;
      },
      run: async () => {
        record("run");
        return statement.run();
      },
      all: async () => {
        record("all");
        return statement.all();
      },
      raw: async (options) => {
        record("raw");
        return statement.raw(options);
      },
      query,
    };
  }

  prepare(query) {
    return this.wrap(this.db.prepare(query), query);
  }

  async batch(statements) {
    this.trips.push(`batch: ${statements.map(statement => statement.query).join(" ; ")}`);
    const results = await this.db.batch(statements.map(statement => statement.statement));
    statements.forEach((statement, index) => {
      if (statement.query.startsWith(delaySelect)) {
        this.delayReads++;
        this.delays.push(results[index].results?.[0]?.delay ?? null);
      }
    });
    return results;
  }
}

export default {
  fetch(request, env) {
    if (request.method !== "POST" || !env.PROOF_KEY
      || request.headers.get("authorization") !== `Bearer ${env.PROOF_KEY}`) {
      return new Response(null, { status: 404 });
    }
    return env.QUEUE.getByName("queue").fetch(request);
  },
};

// Runs real coordinator ticks. The fixture counts D1 round trips, config-key
// reads (one per configuration decode) and webhook sends around the tick.
export class QueueCoordinator {
  constructor(state, env) {
    this.db = env.DB;
    this.binding = new D1Database(env.DB);
    this.configKey = env.CONFIG_KEY;
    this.decodes = 0;
    this.sends = [];
    this.status = 204;
    const control = { ...env, DB: this.binding };
    control.EGRESS = new class Fetcher {
      async send(request) {
        const body = await request.text();
        fixture.sends.push({ url: request.url, body });
        return new Response(null, { status: fixture.status });
      }
    }();
    const fixture = this;
    Object.defineProperty(control, "CONFIG_KEY", {
      get() {
        fixture.decodes++;
        return fixture.configKey;
      },
    });
    this.coordinator = new Coordinator(state, control);
  }

  // The driver explicitly runs each tick.
  async alarm() {}

  async seal(config) {
    const key = await crypto.subtle.importKey("raw", Uint8Array.from(atob(this.configKey), c => c.charCodeAt(0)),
      "AES-GCM", false, ["encrypt"]);
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const data = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key,
      new TextEncoder().encode(JSON.stringify(config)));
    return btoa(String.fromCharCode(...iv, ...new Uint8Array(data)));
  }

  async save(targets) {
    const sealed = await this.seal({
      destination: { kind: "r2" },
      completed_path: "",
      categories: ["default"],
      monthly_quota_bytes: 1,
      quota_period: "daily",
      servers: [{ host: "news.example.net", port: 563, connections: 1, transport: { mode: "direct_tls" } }],
      notifications: targets.map(name => ({
        name, enabled: true, kind: "webhook", url: `https://${name}.example.net/hook`,
        events: { paused: 0, queue_drained: 0, quota: 0, warning: 0 },
      })),
    });
    await this.db.prepare("INSERT OR REPLACE INTO configuration (id, sealed) VALUES (1, ?)").bind(sealed).run();
    return sealed;
  }

  async tick() {
    const response = await this.coordinator.alarm();
    if (!response.ok || await response.text() !== "ok") throw new Error("queue tick failed");
  }

  // The coordinator delivers in the background; both an idle and a delivering run end with a delay read.
  async measure(deliver) {
    this.binding.trips = [];
    this.binding.delays = [];
    this.binding.delayReads = 0;
    this.decodes = 0;
    this.sends = [];
    await this.tick();
    for (let i = 0; this.binding.delayReads === 0; i++) {
      if (i > 200) throw new Error(deliver ? "delivery did not finish" : "idle tick did not finish");
      await new Promise(resolve => setTimeout(resolve, 25));
    }
    await new Promise(resolve => setTimeout(resolve, 50));
    return { trips: this.binding.trips, decodes: this.decodes, delays: this.binding.delays };
  }

  async outbox() {
    const { results } = await this.db.prepare(`SELECT id, target, attempts, finished > 0 AS finished,
      next_attempt - unixepoch() AS wait, sealed, message FROM service_notifications ORDER BY sequence`).all();
    return results;
  }

  async fetch(request) {
    const { queued, current = null, status = 204, attempts = 0 } = await request.json();
    await this.db.prepare("DELETE FROM service_notifications").run();
    const sealed = await this.save(queued);
    // Saving again re-seals the settings, so the queued row's snapshot is stale.
    if (current) await this.save(current);
    this.status = status;
    // Settle ticks so decoded settings and observation state match on both measured ticks.
    await this.tick();
    await this.tick();
    await new Promise(resolve => setTimeout(resolve, 500));
    const idle = await this.measure(false);
    await this.db.prepare(`INSERT INTO service_notifications (id, target, message, sealed, priority, attempts)
      VALUES ('proof', 'primary', ?, ?, 0, ?)`).bind(JSON.stringify({ kind: "warning", category: "", body: "proof" }),
      sealed, attempts).run();
    const delivery = await this.measure(true);
    return Response.json({ idle, delivery, sends: this.sends, outbox: await this.outbox() });
  }
}
