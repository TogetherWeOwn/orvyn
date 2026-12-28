// Asks the test before every staging put and counter write, so it can hold one or make it fail.
// A 202 asks to be called again once the write has committed, so its result can be held or lost.
const ask = async (event) => {
  const reply = await fetch("https://counter-writes.example.net/", { method: "POST", body: JSON.stringify(event) });
  if (!reply.ok) throw new Error("fixture counter write failure");
  return reply.status === 202;
};
const answered = async (write, commit) => {
  const askAgain = await ask(write);
  const result = await commit();
  if (askAgain) await ask({ ...write, committed: true });
  return result;
};
const proxied = (target, methods) => new Proxy(target, {
  get(object, property) {
    if (Object.hasOwn(methods, property)) return methods[property];
    const value = Reflect.get(object, property);
    return typeof value === "function" && property !== "constructor" ? value.bind(object) : value;
  },
});

export const heldCounterWrites = (env) => {
  const bound = new WeakMap();
  const bucket = proxied(env.STAGING, {
    put: async (key, ...rest) => {
      await ask({ kind: "put", key });
      return env.STAGING.put(key, ...rest);
    },
  });
  const db = proxied(env.DB, {
    prepare: (sql) => {
      const statement = env.DB.prepare(sql);
      if (sql.startsWith("UPDATE jobs SET phase = CASE")) {
        const bind = statement.bind.bind(statement);
        statement.bind = (...args) => {
          const ready = bind(...args);
          const all = ready.all.bind(ready);
          ready.all = async () => {
            const claimed = await all();
            await ask({ kind: "claim", phase: args[1] });
            return claimed;
          };
          return ready;
        };
        return statement;
      }
      const table = /^INSERT INTO (job_file_progress|server_stats) /.exec(sql)?.[1];
      if (!table) return statement;
      const bind = statement.bind.bind(statement);
      statement.bind = (...args) => {
        const ready = bind(...args);
        const run = ready.run.bind(ready);
        bound.set(ready, { table, args });
        ready.run = () => answered(event([ready]), run);
        return ready;
      };
      return statement;
    },
    batch: async (statements) => {
      const write = event(statements);
      const commit = () => env.DB.batch(statements);
      return write.file !== undefined || write.counters ? answered(write, commit) : commit();
    },
  });
  const event = (statements) => {
    const args = (table) => statements.map((statement) => bound.get(statement)).find((entry) => entry?.table === table)?.args;
    const counters = args("server_stats");
    return { kind: "write", file: args("job_file_progress")?.[1], counters: counters && JSON.parse(counters[0]) };
  };
  return proxied(env, { STAGING: bucket, DB: db });
};
