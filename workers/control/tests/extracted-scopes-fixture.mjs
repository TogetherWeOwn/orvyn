// Counts staging journal reads during the extracted PAR2 verification step.
const verifyStep = /^verify extracted archive \d+$/;
const journalRead = "SELECT object_key, upload_id FROM staging_uploads";

export function extractedScopesFixture(env, report) {
  let active;
  const db = new Proxy(env.DB, {
    get(target, property) {
      if (property === "prepare") return (sql) => {
        if (active && sql.includes(journalRead)) {
          if (sql.includes(" IN (")) active.batched++;
          else active.paged++;
        }
        return target.prepare(sql);
      };
      const value = Reflect.get(target, property);
      return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
    },
  });
  return {
    env: Object.assign(Object.create(env), { DB: db }),
    async run(name, callback) {
      if (!verifyStep.test(name)) return callback();
      const proof = { step: name, batched: 0, paged: 0, completed: false };
      active = proof;
      try {
        const result = await callback();
        proof.completed = true;
        return result;
      } finally {
        active = undefined;
        await report(proof);
      }
    },
  };
}

export const extractedScopeFiles = 300;
