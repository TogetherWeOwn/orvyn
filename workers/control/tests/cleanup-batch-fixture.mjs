import { QueueCoordinator as Coordinator } from "../build/index.js";

const cases = {
  empty: { count: 0 },
  single: { count: 1 },
  full: { count: 64 },
  over: { count: 65 },
  retry: { count: 65, failDelete: true },
};
const FAILED_PREFIX = "/failed/";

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
    this.env = env;
    this.coordinator = new Coordinator(state, {
      ...env,
      STAGING: this.bucket(env.STAGING, "staging"),
      COMPLETED: this.bucket(env.COMPLETED, "completed"),
      DB: this.database(env.DB),
    });
  }

  // The driver runs each tick explicitly.
  async alarm() {}

  bucket(target, name) {
    return new Proxy(target, {
      get: (bucket, property) => {
        if (property === "delete") return async (keys) => {
          if (this.failDelete && name === "staging") {
            this.failDelete = false;
            throw new Error("fixture staging delete failure");
          }
          this.tickTrace?.r2.push({ bucket: name, keys: Array.isArray(keys) ? keys : [keys], multiple: Array.isArray(keys) });
          return bucket.delete(keys);
        };
        const value = Reflect.get(bucket, property);
        return typeof value === "function" && property !== "constructor" ? value.bind(bucket) : value;
      },
    });
  }

  database(target) {
    return new Proxy(target, {
      get: (db, property) => {
        if (property === "prepare") return (sql) => {
          const table = /DELETE FROM (staging_uploads|final_objects)/.exec(sql)?.[1];
          if (table) this.tickTrace?.d1.push(table);
          return db.prepare(sql);
        };
        const value = Reflect.get(db, property);
        return typeof value === "function" && property !== "constructor" ? value.bind(db) : value;
      },
    });
  }

  async fetch(request) {
    const name = new URL(request.url).pathname.slice(1);
    if (!Object.hasOwn(cases, name)) return new Response(null, { status: 404 });
    const { count, failDelete = false } = cases[name];
    const { DB: db, STAGING: staging, COMPLETED: completed } = this.env;
    const id = "job-" + name.padEnd(22, "a");
    const neighbor = id.slice(0, -1) + "b";
    const prefix = `_staging/${id}-`;
    const finalPrefix = `${FAILED_PREFIX}${id}/`;
    const keys = Array.from({ length: count }, (_, i) => `${prefix}d0/${String(i).padStart(3, "0")}`);
    const finals = Array.from({ length: count }, (_, i) => `${finalPrefix}${String(i).padStart(3, "0")}`);
    // Neighbors share the job's key prefix but belong to another job, or sit just past its staging prefix.
    const stagingNeighbors = [`_staging/${neighbor}-d0/keep`, `_staging/${id}0-d0/keep`];
    const finalNeighbor = `${FAILED_PREFIX}${neighbor}/keep`;
    const audit = async () => ({
      journal: (await db.prepare("SELECT count(*) AS n FROM staging_uploads WHERE job_id = ?").bind(id).first()).n,
      finals: (await db.prepare("SELECT count(*) AS n FROM final_objects WHERE job_id = ?").bind(id).first()).n,
      staged: (await staging.list({ prefix })).objects.length,
      published: (await completed.list({ prefix: finalPrefix })).objects.length,
      row: await db.prepare("SELECT state, cleanup, finished IS NOT NULL AS finished FROM jobs WHERE id = ?").bind(id).first(),
    });
    const insertJob = (job, state, cleanup) => db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, cleanup)
      VALUES (?, ?, 'default', 0, 0, ?, ?)`).bind(job, job, state, cleanup);
    await db.batch([insertJob(id, "failed", 1), insertJob(neighbor, "completed", 0)]);
    let multipart = null;
    try {
      for (let offset = 0; offset < count; offset += 32) {
        await Promise.all([
          ...keys.slice(offset, offset + 32).map(key => staging.put(key, "fixture")),
          ...finals.slice(offset, offset + 32).map(key => completed.put(key, "fixture")),
        ]);
      }
      await Promise.all([...stagingNeighbors.map(key => staging.put(key, "keep")), completed.put(finalNeighbor, "keep")]);
      // The first staged key also has an open multipart upload, which cleanup must abort on its own.
      if (count) multipart = await staging.createMultipartUpload(keys[0]);
      const rows = [];
      keys.forEach((key, i) => rows.push(db.prepare("INSERT INTO staging_uploads VALUES (?, ?, ?)")
        .bind(id, key, i === 0 ? multipart.uploadId : null)));
      finals.forEach(key => rows.push(db.prepare("INSERT INTO final_objects VALUES (?, ?)").bind(id, key)));
      rows.push(db.prepare("INSERT INTO staging_uploads VALUES (?, ?, NULL)").bind(neighbor, stagingNeighbors[0]));
      rows.push(db.prepare("INSERT INTO final_objects VALUES (?, ?)").bind(neighbor, finalNeighbor));
      await db.batch(rows);

      this.failDelete = failDelete;
      const ticks = [];
      let interrupted = null;
      for (let tick = 0; tick < 16 && !(await audit()).row.finished; tick++) {
        this.tickTrace = { r2: [], d1: [] };
        try {
          const response = await this.coordinator.alarm();
          if (!response.ok || await response.text() !== "ok") throw new Error("queue tick failed");
        } catch (error) {
          if (!failDelete || interrupted) throw error;
          interrupted = await audit();
          this.tickTrace.failed = true;
        }
        ticks.push(this.tickTrace);
        this.tickTrace = null;
      }
      let aborted = null;
      if (multipart) {
        try {
          await staging.resumeMultipartUpload(keys[0], multipart.uploadId).uploadPart(1, "late");
          aborted = false;
        } catch {
          aborted = true;
        }
      }
      return Response.json({
        ticks, interrupted, aborted, audit: await audit(),
        neighbors: {
          staging: await Promise.all(stagingNeighbors.map(async key => (await staging.get(key))?.text() ?? null)),
          completed: (await completed.get(finalNeighbor))?.text() ? "keep" : null,
          journal: (await db.prepare("SELECT (SELECT count(*) FROM staging_uploads WHERE job_id = ?1)"
            + " + (SELECT count(*) FROM final_objects WHERE job_id = ?1) AS n").bind(neighbor).first()).n,
        },
      });
    } finally {
      await Promise.all([
        staging.delete([...keys, ...stagingNeighbors]),
        completed.delete([...finals, finalNeighbor]),
      ]);
      await db.batch([id, neighbor].flatMap(job => [
        db.prepare("DELETE FROM staging_uploads WHERE job_id = ?").bind(job),
        db.prepare("DELETE FROM final_objects WHERE job_id = ?").bind(job),
        db.prepare("DELETE FROM job_audit WHERE job_id = ?").bind(job),
        db.prepare("DELETE FROM jobs WHERE id = ?").bind(job),
      ]));
    }
  }
}
