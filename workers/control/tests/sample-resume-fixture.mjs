// Simulates a process that dies at one durable write of a sample job. Every
// D1, R2 and queue write of the Workflow is numbered and reported to the smoke,
// which answers "pass", "before", "after" or "lose". On a cut the dying attempt
// hangs forever, the smoke may change the world, and the step fails so the
// Workflow engine replays it as it would after an eviction. Outside a step
// there is no step to replay, so the smoke can only lose that write.
export const sampleResumeName = /^Resume sample (manual|app) /;

const never = new Promise(() => {});
const jobs = new Map();
const writes = /\b(INSERT|UPDATE|DELETE|REPLACE)\b/i;
const statementSql = new WeakMap();

export function sampleResumeFixture(env, id, name) {
  const job = jobs.get(id) ?? { ops: 0, frozen: false, step: null };
  jobs.set(id, job);
  const ask = async (event) => {
    const response = await fetch(`https://sample-resume.example.net/${id}`, {
      method: "POST", body: JSON.stringify({ name, ...event }),
    });
    return (await response.json()).action;
  };
  const cut = async (event) => {
    job.frozen = true;
    const fail = job.step?.fail;
    await ask({ ...event, type: "cut" });
    fail?.(new Error(`Simulated restart at ${event.at}`));
    return never;
  };
  const durable = async (kind, detail, operation) => {
    if (job.frozen) return never;
    job.ops += 1;
    const event = { type: "op", n: job.ops, kind, detail, step: job.step?.name, attempt: job.step?.attempt };
    const action = await ask(event);
    if (action === "before") return cut({ ...event, at: `before op ${event.n}` });
    if (action === "lose") {
      await ask({ ...event, type: "cut", at: `lost op ${event.n}` });
      throw new Error(`Simulated lost write ${event.n}`);
    }
    const result = await operation();
    if (action === "after") return cut({ ...event, at: `after op ${event.n}` });
    return result;
  };
  const wrap = (target, intercept) => new Proxy(target, {
    get(target, property) {
      const value = intercept(property) ?? Reflect.get(target, property);
      return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
    },
  });
  const statement = (sql, real) => {
    const normalized = sql.replace(/\s+/g, " ").trim();
    const gated = wrap(real, (property) => {
      if (property === "bind") return (...args) => statement(sql, real.bind(...args));
      if (!["run", "first", "all", "raw"].includes(property)) return undefined;
      if (normalized.startsWith("SELECT") || !writes.test(normalized)) return undefined;
      return (...args) => durable("d1", normalized.slice(0, 160), () => real[property](...args));
    });
    statementSql.set(gated, { real, sql: normalized });
    return gated;
  };
  const db = wrap(env.DB, (property) => {
    if (property === "prepare") return (sql) => statement(sql, env.DB.prepare(sql));
    if (property === "batch") return (statements) => durable("d1 batch",
      statements.map((s) => statementSql.get(s)?.sql.slice(0, 80) ?? "?").join(" ; "),
      () => env.DB.batch(statements.map((s) => statementSql.get(s)?.real ?? s)));
    return undefined;
  });
  const upload = (bucket, label, real) => wrap(real, (property) => {
    if (!["uploadPart", "complete", "abort"].includes(property)) return undefined;
    return (...args) => durable(`${label} ${property}`, real.key, () => real[property](...args));
  });
  const bucket = (label, target) => wrap(target, (property) => {
    if (property === "put" || property === "delete") {
      return (key, ...rest) => durable(`${label} ${property}`, String(key), () => target[property](key, ...rest));
    }
    if (property === "createMultipartUpload") {
      return (key, ...rest) => durable(`${label} create`, key, async () => upload(target, label, await target.createMultipartUpload(key, ...rest)));
    }
    if (property === "resumeMultipartUpload") {
      return (...args) => upload(target, label, target.resumeMultipartUpload(...args));
    }
    return undefined;
  });

  const queue = wrap(env.QUEUE, (property) => ["get", "getByName"].includes(property) ? (...args) => {
    const stub = env.QUEUE[property](...args);
    return wrap(stub, (property) => property === "fetch"
      ? (request, ...rest) => durable("queue", new URL(request.url ?? request).pathname, () => stub.fetch(request, ...rest))
      : undefined);
  } : undefined);

  return {
    env: Object.assign(Object.create(env), {
      DB: db, STAGING: bucket("staging", env.STAGING), COMPLETED: bucket("completed", env.COMPLETED), QUEUE: queue,
    }),
    async run(step, callback, context) {
      job.frozen = false;
      return new Promise((resolve, reject) => {
        const attempt = { name: step, attempt: context.attempt, fail: reject };
        job.step = attempt;
        (async () => {
          if (await ask({ type: "step", phase: "start", step, attempt: context.attempt }) === "before") {
            return cut({ type: "step", step, attempt: context.attempt, at: `before step ${step}` });
          }
          const result = await callback(context);
          if (job.frozen) return never;
          if (await ask({ type: "step", phase: "end", step, attempt: context.attempt }) === "after") {
            return cut({ type: "step", step, attempt: context.attempt, at: `after step ${step}` });
          }
          return result;
        })().then(resolve, reject).finally(() => {
          if (job.step === attempt) job.step = null;
        });
      });
    },
  };
}
