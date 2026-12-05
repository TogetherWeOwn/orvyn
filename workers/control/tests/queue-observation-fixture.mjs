import { QueueCoordinator as Coordinator } from "../build/index.js";

// Run actual coordinator alarms with an isolated D1 binding. Hold the outbox
// rows at enqueue so the fixture can check the recipient and settings snapshot.
class D1Database {
  constructor(db) {
    this.db = db;
    this.observationReads = 0;
  }

  prepare(query) {
    if (query.startsWith("SELECT")
      && (query.includes("FROM notification_observation")
        || query.startsWith("SELECT sealed FROM configuration")
        || query.startsWith("SELECT count(*) AS total FROM jobs"))) {
      this.observationReads++;
    }
    if (query.startsWith("UPDATE service_notifications SET next_attempt = unixepoch() + 30")) {
      return { first: async () => null };
    }
    return this.db.prepare(query);
  }

  async batch(statements) {
    await this.beforeBatch?.();
    return this.db.batch(statements);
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

export class QueueCoordinator {
  constructor(state, env) {
    this.db = env.DB;
    this.binding = new D1Database(env.DB);
    this.configKey = env.CONFIG_KEY;
    this.coordinator = new Coordinator(state, { ...env, DB: this.binding });
  }

  // The driver explicitly runs each tick.
  async alarm() {}

  async settings(name, providers, recipient) {
    const config = {
      destination: { kind: "r2" },
      completed_path: "",
      categories: ["default"],
      monthly_quota_bytes: 1,
      quota_period: "daily",
      servers: providers ? [{ host: "news.example.net", port: 563, connections: 1,
        transport: { mode: "direct_tls" } }] : [],
      notifications: [{ name, enabled: true, kind: "webhook", url: `https://${recipient}.example.net/hook`,
        events: { paused: 0, queue_drained: 0, quota: 0, warning: 0 } }],
    };
    const key = await crypto.subtle.importKey("raw", Uint8Array.from(atob(this.configKey), c => c.charCodeAt(0)),
      "AES-GCM", false, ["encrypt"]);
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const data = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key,
      new TextEncoder().encode(JSON.stringify(config)));
    const sealed = btoa(String.fromCharCode(...iv, ...new Uint8Array(data)));
    await this.db.prepare("INSERT OR REPLACE INTO configuration (id, sealed) VALUES (1, ?)").bind(sealed).run();
  }

  async tick() {
    const response = await this.coordinator.alarm();
    if (!response.ok || await response.text() !== "ok") throw new Error("queue tick failed");
  }

  async concurrentTicks() {
    await Promise.all([
      this.tick(), this.tick(), this.tick(),
      ...Array.from({ length: 3 }, async () => {
        const response = await this.coordinator.fetch(new Request("https://queue.internal/commands", {
          method: "POST", body: JSON.stringify({ action: "wake" }),
        }));
        if (!response.ok) throw new Error("queue wake failed");
      }),
    ]);
  }

  async fetch(request) {
    const phase = new URL(request.url).pathname;
    const pause = (paused) => this.db.prepare("UPDATE queue_control SET paused = ?").bind(paused).run();
    switch (phase) {
      case "/seed":
        await this.settings("old", true, "old");
        await this.db.batch([
          this.db.prepare("UPDATE notification_observation SET revision = 41, busy = 1"),
          this.db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, hidden) VALUES
            ('visible', 'fixture', 'default', 0, 0, 'paused', 0),
            ('hidden', 'fixture', 'default', 0, 0, 'paused', 1)`),
        ]);
        await this.tick();
        break;
      case "/steady": {
        const reads = [];
        for (let i = 0; i < 10; i++) {
          const before = this.binding.observationReads;
          await this.tick();
          reads.push(this.binding.observationReads - before);
        }
        return Response.json(reads);
      }
      case "/pause": {
        await pause(1);
        // Make at least two ticks contend for the same observation revision.
        const { promise, resolve } = Promise.withResolvers();
        let batches = 0;
        this.binding.beforeBatch = () => ++batches === 1 ? promise : resolve();
        try {
          await this.concurrentTicks();
        } finally {
          this.binding.beforeBatch = undefined;
        }
        break;
      }
      case "/resume":
        await pause(0);
        await this.concurrentTicks();
        break;
      case "/drain":
        await this.db.prepare("UPDATE jobs SET hidden = 1 WHERE id = 'visible'").run();
        await this.concurrentTicks();
        break;
      case "/quota":
        await this.db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, finished)
          VALUES ('completed', 'fixture', 'default', 0, 1, 'completed', unixepoch())`).run();
        await this.concurrentTicks();
        break;
      case "/replace-recipient":
        await pause(1);
        // Save settings after the old recipient has been prepared, before its
        // transaction reaches D1. A stale tick must leave the transition pending.
        this.binding.beforeBatch = async () => {
          this.binding.beforeBatch = undefined;
          await this.settings("new", false, "new");
        };
        await this.tick();
        if (this.binding.beforeBatch) throw new Error("fixture did not reach the observation write");
        break;
      case "/observe-replacement":
        await this.concurrentTicks();
        break;
      case "/edit-destination":
        await this.settings("new", false, "edited");
        await this.concurrentTicks();
        break;
      case "/resume-edited":
        await pause(0);
        await this.concurrentTicks();
        break;
      default:
        return new Response(null, { status: 404 });
    }
    const observation = await this.db.prepare(
      "SELECT revision, paused, busy, quota, no_providers FROM notification_observation",
    ).first();
    const { results: events } = await this.db.prepare(`SELECT n.id, n.target,
      n.sealed = c.sealed AS current_settings FROM service_notifications n CROSS JOIN configuration c
      ORDER BY n.sequence`).all();
    return Response.json({ observation, events });
  }
}
