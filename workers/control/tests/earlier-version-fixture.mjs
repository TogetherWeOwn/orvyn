/// Saves the results of a job's first attempt the way an earlier version did. That version
/// accepted every file, and it did not say which object it checked, or which download had
/// checksums. In "kept", "planned" and "extra" it took over after this version's check: it kept a
/// damaged archive, saved a publication plan, or published two files and lost that result. In
/// "early" it published an archive before its PAR2 check, and in "recorded" it ended the attempt.
/// In "returned" it also took over the next attempt. In "early", "extra" and "returned" its last
/// writes land when the job is about to end. In "cleaned" only its cleanup is left. A step that
/// ran out of time does not stop, so it goes on beside this version. In "late" and "denied" its
/// queue had also read how the first attempt ended, and it saves that when the second attempt has
/// published. In "cleared" its cleanup ends between two publications, and then it takes over the
/// second one. In "beside" it put the job in history while the first attempt still ran, and it
/// publishes that attempt to the folder of the owner's retry. In "replaced" it started the retry
/// itself beside the first attempt, and this version takes over both runs.
export function earlierVersionFixture(env, { payload: id, instanceId }, mode) {
  const { DB, STAGING, COMPLETED, PIPELINE } = env;
  const state = `_staging/${id}-overlap0-rar5/manifest.json`;
  const files = [];
  const ended = ["recorded", "late", "denied"].includes(mode);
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
  const running = async () => !["complete", "errored", "terminated"].includes((await (await PIPELINE.get(id)).status()).status);
  const steps = async (name, callback, context) => {
    if (mode === "cleaned") {
      const result = await callback(context);
      await clean();
      return result;
    }
    if (instanceId === id && mode === "replaced") {
      const result = await callback(context);
      if (!lost) {
        lost = true;
        await DB.prepare("UPDATE jobs SET attempt = 1 WHERE id = ?").bind(id).run();
        await PIPELINE.create({ id: `${id}-1`, params: id });
      } else if (name.startsWith("download from file ") && result) {
        const folder = await DB.prepare("SELECT 'tv/' || name || '-' || id || '-' || folder_number AS folder FROM jobs WHERE id = ?")
          .bind(id).first("folder");
        await COMPLETED.put(`${folder}/other.bin`, "published by the replaced run");
      }
      return result;
    }
    if (name === "publish archive 1" && mode === "cleared" && !lost) {
      lost = true;
      await DB.prepare("UPDATE jobs SET output_prefix = NULL WHERE id = ?").bind(id).run();
      const prefix = await DB.prepare("SELECT output_prefix FROM jobs WHERE id = ?").bind(id).first("output_prefix");
      if (prefix?.startsWith("/failed/")) throw new Error("invalid publication path");
      const output = `/media/incoming/${await write("second/second.txt", "published by the earlier version")}`;
      await DB.prepare(`UPDATE jobs SET state = 'completed', phase = 'Cleaning staging', cleanup = 1, output = ?
        WHERE id = ? AND running = 1 AND cleanup = 0`).bind(output, id).run();
      return output;
    }
    if (name === "prepare and publish standalone files" && mode === "beside") {
      if (instanceId === id) {
        await DB.prepare(`UPDATE jobs SET state = 'failed', phase = 'Failed', failure = 'Pipeline step failed', running = 0,
          cleanup = 0, finished = unixepoch() WHERE id = ?`).bind(id).run();
        await new Promise((resolve) => setTimeout(resolve, 60_000));
        throw new Error("fixture held the first attempt too long");
      }
      const result = await callback(context);
      const folder = await DB.prepare("SELECT folder FROM jobs WHERE id = ?").bind(id).first("folder");
      if (await running()) await COMPLETED.put(`${folder}/film.bin`, "published by the earlier version");
      return result;
    }
    if (instanceId === `${id}-1` && ["late", "denied"].includes(mode) && name === "prepare and publish standalone files") {
      const result = await callback(context);
      await DB.prepare(`UPDATE jobs SET state = iif(?2, 'completed', 'failed'), failure = iif(?2, NULL, 'Pipeline step failed'),
        phase = 'Cleaning staging', cleanup = 1, output = iif(?2, '/media/incoming/tv/' || name || '-' || id, NULL)
        WHERE id = ?1 AND running = 1 AND cleanup = 0`).bind(id, Number(mode === "late")).run();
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
        if (await running()) throw new Error("the ended attempt can still publish");
        for (const key of ["stale.bin", "film.bin"]) await write(key, "landed late");
      }
      return callback(context);
    }
    if (name.startsWith("download from file ")) {
      const result = await callback(context);
      for (const committed of result.committed) {
        const { etag, checked: known, ...artifact } = committed.artifact;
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
      if (ended || ["digest", "kept", "planned", "extra", "early", "cleared", "beside"].includes(mode)) return checked = await callback(context);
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
    if (mode === "cleared" && !lost) throw new Error("fixture never cleared the path");
    if (["early", "extra"].includes(mode) || mode === "returned" && instanceId !== id) {
      for (const key of mode === "early" ? ["first/first.txt"] : ["film.bin", "stale.bin"]) await write(key, "landed late");
    }
    return ended && instanceId === id ? result : { version, ...result };
  };
  return { steps, outcome };
}
