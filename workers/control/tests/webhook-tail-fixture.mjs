import { randomBytes } from "node:crypto";
import { QueueCoordinator as Coordinator } from "../build/index.js";

const origin = "https://hooks.example.net";
const hook = (name, path) => ({ name, url: `${origin}/${path}` });

// Each case seeds delivery rows, then runs queue ticks until the outbox is empty or its ticks are spent.
// `age` is how many seconds overdue each row is, which fixes the delivery order.
export const cases = {
  success: { hooks: [hook("a", "ok")], ticks: 1 },
  retry: { hooks: [hook("a", "fail")], ticks: 2, force: true },
  exhausted: { hooks: [hook("a", "fail")], ticks: 1, attempts: 4 },
  missing: { hooks: [hook("a", "ok")], rows: ["ghost"], ticks: 1 },
  multi: { hooks: [hook("a", "ok"), hook("b", "ok"), hook("c", "ok")], ticks: 3 },
  legacy: { hooks: [hook("a", "ok")], legacy: true, ticks: 1 },
  // The delivered row is deleted and the deadline read must already see the later row.
  mixed: { hooks: [hook("a", "ok"), hook("b", "ok")], offsets: [-30, 3600], ticks: 1 },
  idle: { hooks: [hook("a", "ok")], future: 3600, ticks: 1 },
};

const kinds = [
  ["head", /^SELECT job_id, attempt, hook, sealed/],
  ["finish", /^(DELETE FROM|UPDATE) (webhook_deliveries|notification_outbox)\b/],
  ["deadline", /^SELECT min\(next_attempt\) AS deadline/],
];
const kind = sql => kinds.find(([, pattern]) => pattern.test(sql.trim()))?.[0];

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
    this.state = state;
    this.db = env.DB;
    this.configKey = env.CONFIG_KEY;
    this.trips = [];
    this.keyReads = 0;
    this.sent = [];
    const fixture = this;
    // A statement counts as one D1 round trip when it runs. A batch is one round trip however many statements it holds.
    const statement = (sql, real) => ({
      sql,
      real,
      bind: (...args) => statement(sql, real.bind(...args)),
      ...Object.fromEntries(["run", "first", "all", "raw"].map(method => [method, (...args) => {
        fixture.trip([kind(sql)]);
        return real[method](...args);
      }])),
    });
    const db = new Proxy(env.DB, {
      get(target, property) {
        if (property === "prepare") return sql => statement(sql, target.prepare(sql));
        if (property === "batch") return list => {
          fixture.trip(list.map(item => kind(item.sql)));
          return target.batch(list.map(item => item.real ?? item));
        };
        const value = Reflect.get(target, property, target);
        return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
      },
    });
    const egress = new (class Fetcher {
      send(request) {
        fixture.sent.push(request.headers.get("idempotency-key"));
        return new Response(null, { status: new URL(request.url).pathname === "/ok" ? 204 : 500 });
      }
    })();
    const counted = { ...env, DB: db, EGRESS: egress };
    // Every sealed-configuration decode reads the key, so the reads count decodes.
    Object.defineProperty(counted, "CONFIG_KEY", {
      enumerable: true,
      get: () => (fixture.keyReads++, fixture.configKey),
    });
    this.coordinator = new Coordinator(state, counted);
  }

  trip(list) {
    // Only the delivery statements are measured; other queue reads are the same in every mode.
    const found = list.filter(Boolean);
    if (found.length) this.trips.push(found);
  }

  // The driver runs each tick explicitly.
  async alarm() {}

  async seal(config) {
    const key = await crypto.subtle.importKey("raw", Buffer.from(this.configKey, "base64"),
      "AES-GCM", false, ["encrypt"]);
    const iv = randomBytes(12);
    const data = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key,
      new TextEncoder().encode(JSON.stringify(config)));
    return Buffer.concat([iv, Buffer.from(data)]).toString("base64");
  }

  rows() {
    return this.db.prepare(`SELECT job_id AS job, hook, attempts, next_attempt - unixepoch() AS due_in FROM (
        SELECT job_id, hook, attempts, next_attempt FROM webhook_deliveries
        UNION ALL SELECT job_id, hook, attempts, next_attempt FROM notification_outbox
      ) ORDER BY next_attempt, hook`).all().then(({ results }) => results);
  }

  async run(name, { hooks, rows = hooks.map(item => item.name), ticks, attempts = 0, legacy = false, future = 0, force = false, offsets }) {
    const job = `job-${name}`;
    const snapshot = await this.seal({
      webhooks: hooks, servers: [], destination: { kind: "r2" }, completed_path: "", categories: ["default"],
    });
    await this.db.batch([
      this.db.prepare("DELETE FROM webhook_deliveries"),
      this.db.prepare("DELETE FROM notification_outbox"),
      this.db.prepare("DELETE FROM jobs WHERE id = ?").bind(job),
      this.db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, finished)
        VALUES (?, ?, 'default', 0, 0, 'completed', unixepoch())`).bind(job, name),
      ...rows.map((hookName, index) => legacy
        ? this.db.prepare(`INSERT INTO notification_outbox (job_id, hook, sealed, attempts, next_attempt)
            VALUES (?, ?, ?, ?, unixepoch() + ?)`).bind(job, hookName, snapshot, attempts, offsets?.[index] ?? (future || -30) + index)
        : this.db.prepare(`INSERT INTO webhook_deliveries (job_id, attempt, hook, sealed, payload, attempts, next_attempt)
            VALUES (?, 1, ?, ?, '{"event":"download.completed"}', ?, unixepoch() + ?)`)
          .bind(job, hookName, snapshot, attempts, offsets?.[index] ?? (future || -30) + index)),
    ]);
    const log = [];
    this.sent = [];
    for (let tick = 0; tick < ticks; tick++) {
      if (force && tick) await this.db.batch([
        this.db.prepare("UPDATE webhook_deliveries SET next_attempt = unixepoch() - 1"),
      ]);
      await this.state.storage.deleteAlarm();
      this.trips = [];
      this.keyReads = 0;
      const response = await this.coordinator.alarm();
      if (!response.ok || await response.text() !== "ok") throw new Error(`${name} queue tick failed`);
      const alarm = await this.state.storage.getAlarm();
      const remaining = await this.rows();
      log.push({
        trips: this.trips, keyReads: this.keyReads, rows: remaining,
        alarmIn: alarm === null ? null : Math.round((alarm - Date.now()) / 1000),
      });
    }
    return { ticks: log, sent: this.sent };
  }

  async fetch() {
    // One tick first decodes the live configuration, so later ticks only decode delivery snapshots.
    const live = await this.seal({
      servers: [], destination: { kind: "r2" }, completed_path: "", categories: ["default"],
    });
    await this.db.batch([
      this.db.prepare("INSERT OR REPLACE INTO configuration (id, sealed) VALUES (1, ?)").bind(live),
      this.db.prepare("UPDATE feed_poll SET next_poll = 4102444800 WHERE id = 1"),
    ]);
    await this.coordinator.alarm();
    const receipt = {};
    for (const [name, spec] of Object.entries(cases)) receipt[name] = await this.run(name, spec);
    return Response.json(receipt);
  }
}
