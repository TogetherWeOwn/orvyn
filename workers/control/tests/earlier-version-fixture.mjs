/// Saves the results of a job's first attempt the way an earlier version did. That version accepted
/// every file, and it did not say which object it checked. In "kept", "planned" and "extra" it took
/// over after this version's check: it kept a damaged archive, saved a publication plan, or published
/// two files and lost that result. In "early" it published an archive before its PAR2 check, and in
/// "recorded" it ended the attempt. In "returned" it also took over the next attempt. In "early",
/// "extra" and "returned" its last writes land when the job is about to end. In "cleaned" only its
/// cleanup is left. A step that ran out of time does not stop, so it goes on beside this version.
export function earlierVersionFixture(env, { payload: id, instanceId }, mode) {
  const { DB, STAGING, COMPLETED, PIPELINE } = env;
  const state = `_staging/${id}-overlap0-rar5/manifest.json`;
  const files = [];
  let checked;
  let late = false;
  let lost = false;
  const write = async (key, body) => {
    const root = await DB.prepare("SELECT 'tv/' || name || '-' || id AS root FROM jobs WHERE id = ?").bind(id).first("root");
    await COMPLETED.put(`${root}/${key}`, body);
    return root;
  };
  const publish = async (key, body) => {
    const root = await write(key, body);
    await DB.batch([
      DB.prepare("INSERT OR IGNORE INTO final_objects (job_id, object_key) VALUES (?, ?)").bind(id, `${root}/${key}`),
      DB.prepare("UPDATE jobs SET output_prefix = coalesce(output_prefix, ?) WHERE id = ?").bind(root, id),
    ]);
  };
  const clean = async () => { // lists the job's files and deletes them, as that version did
    const { results } = await DB.prepare("SELECT object_key FROM final_objects WHERE job_id = ? LIMIT 24").bind(id).all();
    const keys = results.map(({ object_key }) => object_key);
    if (!keys.length) return;
    await COMPLETED.delete(keys);
    await DB.prepare("DELETE FROM final_objects WHERE job_id = ? AND object_key IN (SELECT value FROM json_each(?))")
      .bind(id, JSON.stringify(keys)).run();
  };
  const steps = async (name, callback, context) => {
    if (mode === "cleaned") {
      const result = await callback(context);
      await clean();
      return result;
    }
    if (instanceId !== id) {
      if (name === "prepare and publish standalone files" && mode === "returned" && !lost) {
        lost = true;
        await publish("film.bin", "published by the earlier version");
        throw new Error("fixture lost the earlier version's result");
      }
      if (await STAGING.head(state)) throw new Error("the new attempt can resume old state");
      if (mode === "published" && !late) {
        late = true;
        // An earlier version goes on with every attempt that has not ended, and its last writes can
        // land after the cleanup.
        const { status } = await (await PIPELINE.get(id)).status();
        if (!["complete", "errored", "terminated"].includes(status)) throw new Error("the ended attempt can still publish");
        for (const key of ["stale.bin", "film.bin"]) await write(key, "landed late");
      }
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
      if (["digest", "kept", "planned", "extra", "early", "recorded"].includes(mode)) return checked = await callback(context);
      if (["published", "returned"].includes(mode)) {
        await publish("stale.bin", "published by the earlier version");
        await publish("film.bin", "published by the earlier version");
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
    if (name === "publish verified archive 0" && mode === "early") {
      await publish("first/first.txt", "published by the earlier version");
      return { Published: "" };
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
    if (name === "prepare and publish standalone files" && mode === "extra" && !lost) {
      lost = true;
      await publish("stale.bin", "published by the earlier version");
      await publish("film.bin", "published by the earlier version");
      throw new Error("fixture lost the earlier version's result");
    }
    return callback(context);
  };
  const outcome = async ({ version, ...result }) => {
    if (["early", "extra"].includes(mode) || mode === "returned" && instanceId !== id) {
      for (const key of mode === "early" ? ["first/first.txt"] : ["film.bin", "stale.bin"]) await write(key, "landed late");
    }
    return mode === "recorded" && instanceId === id ? result : { version, ...result };
  };
  return { steps, outcome };
}
