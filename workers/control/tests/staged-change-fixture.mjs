const publishSteps = ["prepare and publish standalone files", "publish standalone files"];

/// Changes one staged file after the PAR2 check and reports how each publishing attempt read it.
export function stagedChangeFixture(env, id, [object, when], report) {
  const { STAGING } = env;
  let reads;
  const staging = new Proxy(STAGING, {
    get(bucket, property) {
      const value = Reflect.get(bucket, property);
      if (typeof value !== "function" || property === "constructor") return value;
      return (key, ...args) => {
        if (reads && (property === "get" || property === "head")) reads.push([property, key]);
        return bucket[property](key, ...args);
      };
    },
  });
  const find = async () => {
    const prefix = `_staging/${id}-${object === "repaired" ? "repair" : "d"}`;
    for (const { key } of (await STAGING.list({ prefix })).objects) {
      const body = new Uint8Array(await (await STAGING.get(key)).arrayBuffer());
      if (object === "repaired" ? /\/file-\d+$/.test(key) : new TextDecoder().decode(body).startsWith("bytes two")) {
        return { key, body };
      }
    }
    throw new Error(`no ${object} file is staged`);
  };
  let file;
  return {
    env: Object.assign(Object.create(env), { STAGING: staging }),
    async run(name, callback, context) {
      if (!publishSteps.includes(name)) return callback(context);
      const { attempt } = context;
      file ??= await find();
      if (when !== "unchanged" && attempt === (when === "interrupted" ? 2 : 1)) {
        const changed = file.body.slice();
        changed[changed.length - 1] ^= 1;
        await STAGING.put(file.key, changed);
      }
      if (when === "restored" && attempt === 2) await STAGING.put(file.key, file.body);
      reads = [];
      try {
        const result = await callback(context);
        if (when === "interrupted" && attempt === 1) throw new Error("fixture lost the publication checkpoint");
        return result;
      } finally {
        const own = reads.filter(([, key]) => key === file.key).map(([operation]) => operation);
        reads = undefined;
        await report({ name, attempt, reads: own });
      }
    },
  };
}
