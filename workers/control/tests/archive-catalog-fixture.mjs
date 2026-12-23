const checkStep = "check paths and extract to destination 0";
const legacyCheckStep = "check ZIP publication paths";
export const catalogDelayMs = 80;

export function archiveCatalogFixture(env, id, mode) {
  let active;
  let measuring;
  let attempt = 0;
  let reportedFailure = false;
  const report = async (data) => {
    await fetch(`https://catalog-proof.example.net/${id}`, {
      method: "POST", body: JSON.stringify(data),
    });
  };
  const prefix = () => env.DB.prepare("SELECT output_prefix FROM jobs WHERE id = ?")
    .bind(id).first("output_prefix");
  const wrap = (target, intercept) => new Proxy(target, {
    get(target, property) {
      const overridden = intercept(property);
      if (overridden) return overridden;
      const value = Reflect.get(target, property);
      return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
    },
  });
  const db = wrap(env.DB, (property) => property === "prepare" && ((sql) => {
    if (measuring && sql.startsWith("UPDATE jobs SET phase = 'Publishing'")) {
      active.catalogsAtPublication = active.keys.length;
      measuring = false;
    }
    const statement = env.DB.prepare(sql);
    if (measuring && mode === "precedence" && sql.includes("AND object_key IN (")) {
      return { bind: (...args) => {
        if (args[1]?.includes(`${id}-d1/`)) {
          return { all: async () => {
            reportedFailure = true;
            throw new Error("fixture archive staging metadata read failed");
          } };
        }
        return statement.bind(...args);
      } };
    }
    return statement;
  }));
  const staging = wrap(env.STAGING, (property) => property === "get" && (async (key, options) => {
    const proof = active;
    if (measuring && options?.range && !proof.keys.includes(key)) {
      proof.keys.push(key);
      proof.start ??= Date.now();
      proof.pending++;
      proof.peak = Math.max(proof.peak, proof.pending);
      try {
        if (mode === "cancel") await fetch(`https://catalog-proof.example.net/${id}`);
        else await new Promise((resolve) => setTimeout(resolve, catalogDelayMs));
        if (mode === "retry" && attempt === 2) throw new Error("fixture archive catalog read failed");
      } finally {
        proof.pending--;
      }
    }
    const object = await env.STAGING.get(key, options);
    if (measuring && options?.range) proof.elapsedMs = Date.now() - proof.start;
    return object;
  }));
  const completed = wrap(env.COMPLETED, (property) => property === "createMultipartUpload" && ((key, options) => {
    active?.writes.push(key);
    return env.COMPLETED.createMultipartUpload(key, options);
  }));
  return {
    env: Object.assign(Object.create(env), { DB: db, STAGING: staging, COMPLETED: completed }),
    async run(name, callback) {
      // This second step runs beside the measured one.
      if (name.includes(" (saved by version ")) return callback();
      if (mode === "legacy" && name === "read NZB file plan") {
        const files = await callback();
        for (const file of files) delete file.check_multi_archive_paths;
        return files;
      }
      measuring = name === checkStep || name === legacyCheckStep;
      if (!measuring && !name.startsWith("extract to destination ")) return callback();
      active = { name, keys: [], pending: 0, peak: 0, writes: [], completed: false };
      try {
        if (measuring) attempt++;
        const result = await callback();
        if (name === checkStep && mode === "retry" && attempt === 1) {
          throw new Error("fixture lost the publication step result after writing its first archive");
        }
        active.completed = true;
        return result;
      } finally {
        measuring = false;
        const proof = active;
        active = undefined;
        await report({ ...proof, prefix: await prefix(), reportedFailure });
      }
    },
  };
}
