/// Saves the results of a job's first attempt the way an earlier version did. That version accepted
/// every file, and it did not say which object it checked.
export function earlierVersionFixture(env, { payload: id, instanceId }, mode) {
  const { DB, STAGING, COMPLETED } = env;
  const state = `_staging/${id}-overlap0-rar5/manifest.json`;
  const files = [];
  let restarts = 0;
  return async (name, callback, context) => {
    if (instanceId !== id) {
      if (await STAGING.head(state)) throw new Error("the new attempt can resume old state");
      return callback(context);
    }
    if (name.startsWith("download from file ")) {
      const result = await callback(context);
      for (const committed of result.committed) {
        const { etag, ...artifact } = committed.artifact;
        if (mode === "digest" && artifact.name === "film.bin") {
          delete artifact.crcs;
          const key = `_staging/${artifact.scope}/${artifact.key}`;
          const body = new Uint8Array(await (await STAGING.get(key)).arrayBuffer());
          body[0] ^= 1;
          await STAGING.put(key, body);
        }
        committed.artifact = artifact;
        files.push(artifact);
      }
      return result;
    }
    if (name === "PAR2 verification and repair" && mode !== "digest") {
      if (mode === "published") {
        const root = await DB.prepare("SELECT 'tv/' || name || '-' || id AS root FROM jobs WHERE id = ?").bind(id).first("root");
        await COMPLETED.put(`${root}/stale.bin`, "published by the earlier version");
        await STAGING.put(state, "{}");
        await DB.batch([
          DB.prepare("INSERT INTO staging_uploads (job_id, object_key) VALUES (?, ?)").bind(id, state),
          DB.prepare("INSERT INTO final_objects (job_id, object_key) VALUES (?, ?)").bind(id, `${root}/stale.bin`),
          DB.prepare("UPDATE jobs SET output_prefix = ? WHERE id = ?").bind(root, id),
        ]);
      }
      return files.filter((file) => !file.name.endsWith(".par2"));
    }
    if (name !== "start a new attempt") return callback(context);
    restarts += 1;
    const slot = (running) => DB.prepare("UPDATE jobs SET running = ? WHERE id = ? AND attempt = 0").bind(running, id).run();
    await slot(restarts === 1 ? 0 : 1);
    const result = await callback(context);
    if (restarts === 2) throw new Error("fixture lost the result of the restart");
    return result;
  };
}
