export function publicationJournalFixture(env, id, mode, report) {
  const { DB, STAGING } = env;
  const prefix = `_staging/${id}-publish`;
  const wrap = (target, intercept) => new Proxy(target, {
    get(target, property) {
      const value = intercept(property) ?? Reflect.get(target, property);
      return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
    },
  });
  let trace;
  let releasePut;
  const db = wrap(DB, (property) => property === "prepare" ? (sql) => {
    const statement = DB.prepare(sql);
    if (!trace) return statement;
    if (mode === "cancel" && sql === "SELECT state FROM jobs WHERE id = ?") {
      return { bind: (...args) => ({ first: async (column) => {
        const value = await statement.bind(...args).first(column);
        if (value === "cancelling") setTimeout(() => releasePut?.(), 0);
        return value;
      } }) };
    }
    if (!sql.startsWith("INSERT INTO staging_uploads")) return statement;
    const batched = sql.includes("json_each(?2)");
    return { bind: (...args) => ({ run: async () => {
      const keys = batched ? JSON.parse(args[1]) : [args[1]];
      if (keys.every((key) => key.startsWith(prefix))) {
        trace.journal.push(keys.length);
        if (mode === "journal" && trace.attempt === 1) {
          trace.fault = "journal";
          // A real constraint failure rolls back the preceding inserts in this statement.
          args[1] = batched ? JSON.stringify([...keys, null]) : null;
        }
      }
      return statement.bind(...args).run();
    } }) };
  } : undefined);

  const putManifest = async (key, args) => {
    if (mode === "write" && trace.attempt === 1 && trace.manifests.length === 2) {
      trace.fault = "write";
      throw new Error("fixture output manifest put failed");
    }
    const object = await STAGING.put(key, ...args);
    const body = new TextDecoder().decode(args[0]);
    trace.manifests.push([key.slice(prefix.length), body.replaceAll(id, "<job>")]);
    if (mode === "cancel" && trace.manifests.length === 1) {
      const blocked = new Promise((resolve) => { releasePut = resolve; });
      await report({ waiting: true });
      await blocked;
    }
    return object;
  };
  const staging = wrap(STAGING, (operation) => {
    if (!trace || !["get", "head", "put", "list", "delete", "resumeMultipartUpload",
      "createMultipartUpload"].includes(operation)) return;
    return (key, ...args) => {
      trace.r2[operation] = (trace.r2[operation] ?? 0) + 1;
      if (operation === "put" && key.startsWith(prefix)) return putManifest(key, args);
      return STAGING[operation](key, ...args);
    };
  });

  return {
    env: Object.assign(Object.create(env), { DB: db, STAGING: staging }),
    async run(name, callback, context) {
      if (name !== "prepare publication" && name !== "prepare and publish standalone files") {
        return callback(context);
      }
      const sample = { attempt: context.attempt, journal: [], manifests: [], r2: {}, completed: false };
      trace = sample;
      try {
        const result = await callback(context);
        if (mode === "inline" && sample.attempt === 1) {
          sample.fault = "checkpoint";
          throw new Error("fixture lost the inline publication checkpoint");
        }
        sample.completed = true;
        return result;
      } finally {
        trace = undefined;
        const { results } = await DB.prepare(`SELECT object_key, upload_id FROM staging_uploads
          WHERE job_id = ? AND object_key GLOB ? ORDER BY object_key`).bind(id, prefix + "*").all();
        await report({ ...sample, pending: results.map(({ object_key, upload_id }) =>
          [object_key.slice(prefix.length), upload_id]) });
      }
    },
  };
}
