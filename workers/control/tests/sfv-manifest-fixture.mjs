const checkStep = "PAR2 verification and repair";
export const manifestDelayMs = 100;
// Whole-manifest reads are distinct from the initial 16 KiB PAR2 probes.
export const manifestSizes = [17_001, 17_002, 17_003, 17_004];

export function sfvManifestFixture(env, mode, report) {
  let active;
  let failedOnce = false;
  const staging = new Proxy(env.STAGING, {
    get(bucket, property) {
      if (property === "head" && active) return (...args) => {
        active.heads++;
        // The first file CRC lookup follows all manifest reads and parsing.
        if (active.start !== undefined) active.elapsedMs ??= Date.now() - active.start;
        return bucket.head(...args);
      };
      if (property === "get" && active) return async (key, options) => {
        const proof = active;
        proof.gets++;
        const index = manifestSizes.indexOf(options?.range?.length);
        if (index < 0) return bucket.get(key, options);
        proof.start ??= Date.now();
        proof.manifests.push(index);
        proof.pending++;
        proof.peak = Math.max(proof.peak, proof.pending);
        try {
          await new Promise((resolve) => setTimeout(resolve, manifestDelayMs));
          if (mode === "retry" && index === 1 && !failedOnce) {
            failedOnce = proof.injectedFailure = true;
            throw new Error("fixture SFV manifest read failed");
          }
          return await bucket.get(key, options);
        } finally {
          proof.pending--;
        }
      };
      const value = Reflect.get(bucket, property);
      return typeof value === "function" && property !== "constructor" ? value.bind(bucket) : value;
    },
  });
  return {
    env: Object.assign(Object.create(env), { STAGING: staging }),
    async run(name, callback) {
      if (name !== checkStep) return callback();
      const proof = { manifests: [], pending: 0, peak: 0, gets: 0, heads: 0, injectedFailure: false, completed: false };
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
