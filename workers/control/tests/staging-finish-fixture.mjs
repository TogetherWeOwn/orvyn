import { QueueCoordinator as Coordinator } from "../build/index.js";

const cases = {
  empty: { count: 0 },
  single: { count: 1 },
  full: { count: 128 },
  several: { count: 257 },
  retry: { count: 129, failFinalDelete: true },
  cancel: { count: 129, cancel: true },
};
const nzb = '<nzb><file poster="fixture" date="1" subject="fixture.txt"><groups><group>alt.test</group></groups>'
  + '<segments><segment bytes="1" number="1">staging-fixture@invalid</segment></segments></file></nzb>';

export default {
  fetch(request, env) {
    if (request.method !== "POST" || !env.PROOF_KEY
      || request.headers.get("authorization") !== `Bearer ${env.PROOF_KEY}`) {
      return new Response(null, { status: 404 });
    }
    return env.QUEUE.getByName("queue").fetch(request);
  },
};

async function hash(object) {
  if (!object) return null;
  const digest = await crypto.subtle.digest("SHA-256", await object.arrayBuffer());
  return Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, "0")).join("");
}

export class QueueCoordinator {
  constructor(state, env) {
    this.env = env;
    this.coordinator = new Coordinator(state, { ...env, STAGING: this.observe(env.STAGING) });
  }

  // The driver explicitly runs each tick to inspect the failed state before retry.
  async alarm() {}

  observe(bucket) {
    return new Proxy(bucket, {
      get: (target, property) => {
        if (property === "list") return async (options) => {
          const page = await target.list(options);
          this.trace.push({ list: page.objects.length, truncated: page.truncated,
            prefix: options.prefix, limit: options.limit, cursor: options.cursor ?? null });
          return page;
        };
        if (property === "delete") return async (keys) => {
          if (Array.isArray(keys) && this.failFinalDelete && !this.trace.at(-1).truncated) {
            this.failFinalDelete = false;
            this.failedKeys = keys;
            throw new Error("fixture final delete failure");
          }
          await target.delete(keys);
          if (Array.isArray(keys)) this.trace.push({ deleted: keys });
        };
        const value = Reflect.get(target, property);
        return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
      },
    });
  }

  async tick() {
    const response = await this.coordinator.alarm();
    if (!response.ok || await response.text() !== "ok") throw new Error("queue tick failed");
  }

  async fetch(request) {
    const name = new URL(request.url).pathname.slice(1);
    if (!Object.hasOwn(cases, name)) return new Response(null, { status: 404 });
    const { count, failFinalDelete = false, cancel = false } = cases[name];
    const { DB: db, STAGING: staging, COMPLETED: completed } = this.env;
    const id = "job-" + name.padEnd(22, "a");
    const prefix = `_staging/${id}-`;
    const permanent = `_indexes/${id}.nzb`;
    const staged = failFinalDelete ? `_indexes/grab/${id}/1-1.nzb` : permanent;
    const neighbors = [`_staging/${id.slice(0, -1)}b-d0/keep`, `_staging/${id}0-d0/keep`];
    const keys = Array.from({ length: count }, (_, i) => `${prefix}d0/${String(i).padStart(3, "0")}`);
    const row = () => db.prepare("SELECT state, running, cleanup, finished FROM jobs WHERE id = ?").bind(id).first();
    await db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, cleanup, grab_index_key)
      VALUES (?, ?, 'default', 0, 0, ?, ?, ?)`)
      .bind(id, name, cancel ? "paused" : "failed", cancel ? 0 : 1, failFinalDelete ? staged : null).run();
    try {
      await staging.put(staged, nzb);
      await Promise.all(neighbors.map(key => staging.put(key, "keep")));
      if (cancel) await completed.put(permanent, nzb);
      for (let offset = 0; offset < keys.length; offset += 32) {
        await Promise.all(keys.slice(offset, offset + 32).map(key => staging.put(key, "fixture")));
      }

      this.trace = [];
      this.failedKeys = [];
      this.failFinalDelete = failFinalDelete;
      if (cancel) {
        const response = await this.coordinator.fetch(new Request("https://queue.internal/commands", {
          method: "POST",
          body: JSON.stringify({ action: "purge", history: false, filters: {
            ids: [id], search: "", categories: [], statuses: [], priorities: [], archive: false,
          } }),
        }));
        if (!response.ok || await response.json() !== true) throw new Error("fixture cancellation failed");
      }
      let interrupted = null;
      if (failFinalDelete) {
        let failed = false;
        try {
          await this.tick();
        } catch {
          failed = true;
        }
        interrupted = {
          failed, row: await row(), keys: (await staging.list({ prefix })).objects.map(object => object.key),
          retainedHash: await hash(await completed.get(permanent)), stagedIndex: await staging.head(staged) !== null,
        };
      }
      await this.tick();
      return Response.json({
        trace: this.trace, failedKeys: this.failedKeys, interrupted,
        row: await row(), keys: (await staging.list({ prefix })).objects.map(object => object.key),
        neighbors: await Promise.all(neighbors.map(async key => (await staging.get(key))?.text())),
        retainedHash: await hash(await completed.get(permanent)), stagedIndex: await staging.head(staged) !== null,
      });
    } finally {
      await Promise.all([
        staging.delete([...keys, ...neighbors, staged]), completed.delete(permanent),
        db.batch([
          db.prepare("DELETE FROM job_audit WHERE job_id = ?").bind(id),
          db.prepare("DELETE FROM jobs WHERE id = ?").bind(id),
        ]),
      ]);
    }
  }
}
