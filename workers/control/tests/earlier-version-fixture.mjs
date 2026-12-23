/// Saves the results of a job's first attempt the way an earlier version did. That version accepted
/// every file, and it did not say which object it checked. In the last two modes it took over after
/// this version's check: it kept a damaged archive, or saved a publication plan.
export function earlierVersionFixture(env, { payload: id, instanceId }, mode) {
  const { DB, STAGING, COMPLETED } = env;
  const state = `_staging/${id}-overlap0-rar5/manifest.json`;
  const files = [];
  let checked;
  let restarts = 0;
  const publish = async (key, body) => {
    const root = await DB.prepare("SELECT 'tv/' || name || '-' || id AS root FROM jobs WHERE id = ?").bind(id).first("root");
    await COMPLETED.put(`${root}/${key}`, body);
    await DB.batch([
      DB.prepare("INSERT OR IGNORE INTO final_objects (job_id, object_key) VALUES (?, ?)").bind(id, `${root}/${key}`),
      DB.prepare("UPDATE jobs SET output_prefix = ? WHERE id = ?").bind(root, id),
    ]);
  };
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
    if (name === "PAR2 verification and repair") {
      if (["digest", "kept", "planned"].includes(mode)) return checked = await callback(context);
      if (mode === "published") {
        await publish("stale.bin", "published by the earlier version");
        await STAGING.put(state, "{}");
        await DB.prepare("INSERT INTO staging_uploads (job_id, object_key) VALUES (?, ?)").bind(id, state).run();
      }
      if (mode === "nested") {
        await DB.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, phase, hidden, nested_parent)
          VALUES (?, 'nested one', 'tv', 0, 1, 'ingesting', 'Nested NZB ready', 1, ?)`)
          .bind(`job-${id.slice(4).split("").reverse().join("")}`, id).run();
      }
      return files.filter((file) => !file.name.endsWith(".par2"));
    }
    if (name === "extract archive 0" && mode === "kept") {
      await publish("stale.bin", "published by the earlier version");
      return false;
    }
    if (name === "prepare and publish standalone files" && mode === "planned") {
      const [{ etag, crcs, ...file }] = checked;
      await publish(file.name, "");
      await STAGING.put(`_staging/${id}-publish0/manifest.json`, JSON.stringify([file]));
      await STAGING.put(`_staging/${file.scope}/${file.key}`, new Uint8Array(file.bytes));
      return callback(context);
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
