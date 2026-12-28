import assert from "node:assert/strict";
import { createCipheriv, randomBytes } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import { migrate } from "./migrations.mjs";

const POLL_DIVISOR = 10;
const TICK_MS = 10_000 / POLL_DIVISOR;
const RETRY_MS = 30_000 / POLL_DIVISOR;
const CLEANUP_BATCH = 8;
const QUOTA_BYTES = 100;

const jobId = name => `job-${name.padEnd(22, "a")}`;
const stagedKey = name => `_staging/${jobId(name)}-d0/file`;

export async function assertCleanupRetry(target, controlDir) {
  const root = new URL("../", import.meta.url);
  const key = randomBytes(32).toString("hex");
  const configKey = randomBytes(32);
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
  const build = new URL("build/", controlDir ? pathToFileURL(controlDir + "/") : root);
  const modules = await Promise.all([
    ["ESModule", new URL("tests/cleanup-retry-fixture.mjs", root), "tests/cleanup-retry-fixture.mjs"],
    ["ESModule", new URL("index.js", build), "build/index.js"],
    ["CompiledWasm", new URL("index_bg.wasm", build), "build/index_bg.wasm"],
  ].map(async ([type, url, path]) => ({
    type, path: fileURLToPath(new URL(path, root)), contents: await readFile(url),
  })));
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "cleanup-retry", compatibilityDate: "2026-04-01", modules,
      bindings: { PROOF_KEY: key, CONFIG_KEY: configKey.toString("base64"), POLL_DIVISOR: String(POLL_DIVISOR) },
      d1Databases: { DB: "cleanup-retry" },
      r2Buckets: { STAGING: "cleanup-retry-input", COMPLETED: "cleanup-retry-output" },
      durableObjects: { QUEUE: { className: "QueueCoordinator", useSQLite: true } },
      workflows: { PIPELINE: { name: "download", className: "FixturePipeline" } },
    }],
  }));
  try {
    const db = await mf.getD1Database("DB");
    const staging = await mf.getR2Bucket("STAGING");
    await migrate(db, target);
    await db.batch([
      db.prepare("CREATE TABLE fixture_events (kind TEXT NOT NULL, name TEXT NOT NULL, at INTEGER NOT NULL)"),
      db.prepare("CREATE TABLE fixture_refused (object_key TEXT PRIMARY KEY)"),
    ]);

    const post = async (path, command = { action: "wake" }) => {
      const res = await mf.dispatchFetch(`http://fixture${path}`, {
        method: "POST", headers: { authorization: `Bearer ${key}` }, body: JSON.stringify(command),
        signal: AbortSignal.timeout(30_000),
      });
      assert.equal(res.status, 200, path);
      return res.json();
    };
    const row = name => db.prepare(`SELECT state, running, started, cleanup, finished IS NOT NULL AS finished,
      (SELECT count(*) FROM staging_uploads WHERE job_id = jobs.id) AS journal FROM jobs WHERE id = ?`).bind(jobId(name)).first();
    const events = async (kind, name) => (await db.prepare("SELECT at FROM fixture_events WHERE kind = ? AND name = ? ORDER BY at")
      .bind(kind, name).all()).results.map(({ at }) => at);
    const lastEvent = async (kind, name) => (await db.prepare("SELECT max(rowid) AS id FROM fixture_events WHERE kind = ? AND name = ?")
      .bind(kind, name).first())?.id ?? 0;
    const aborts = name => events("abort", stagedKey(name));
    const starts = name => events("start", jobId(name));
    const until = async (what, check, ms = 20_000) => {
      for (const deadline = Date.now() + ms; Date.now() < deadline; await setTimeout(100)) {
        if (await check()) return;
      }
      const { results: jobs } = await db.prepare("SELECT id, state, running, started, cleanup FROM jobs ORDER BY sequence").all();
      const { results: seen } = await db.prepare("SELECT kind, name, count(*) AS count FROM fixture_events GROUP BY kind, name").all();
      assert.fail(`${what} did not happen in ${ms} ms: ${JSON.stringify({ jobs, seen }, null, 1)}`);
    };
    const insert = (name, state, bytes = 0) => db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, hidden, cleanup, finished)
      VALUES (?1, ?2, 'default', 0, ?4, ?3, ?3 = 'deleted', ?3 = 'deleted', iif(?3 = 'deleted', unixepoch(), NULL))`)
      .bind(jobId(name), name, state, bytes).run();
    const uploads = new Map();
    const refuseAbort = async (name) => {
      const upload = await staging.createMultipartUpload(stagedKey(name));
      uploads.set(name, upload);
      await db.batch([
        db.prepare("INSERT INTO staging_uploads VALUES (?, ?, ?)").bind(jobId(name), stagedKey(name), upload.uploadId),
        db.prepare("INSERT INTO fixture_refused VALUES (?)").bind(stagedKey(name)),
      ]);
    };
    const deleted = async (name) => {
      await insert(name, "deleted");
      await staging.put(stagedKey(name), "fixture");
      await db.prepare("INSERT INTO staging_uploads VALUES (?, ?, NULL)").bind(jobId(name), stagedKey(name)).run();
    };
    const cleaned = async name => (await row(name)).cleanup === 0;
    const refused = { state: "completed", running: 0, started: 1, cleanup: 1, finished: 0, journal: 1 };

    await insert("first", "queued");
    await refuseAbort("first");
    await post("/wake");
    await until("the first refused abort", async () => (await aborts("first")).length > 0);

    await insert("second", "queued");
    await deleted("neighbor");
    await post("/wake");
    await until("the start of the second download", async () => (await row("second")).started === 1);
    await until("cleanup of another job", () => cleaned("neighbor"));
    assert.equal(await staging.head(stagedKey("neighbor")), null);
    assert.deepEqual(await row("first"), refused, "the refused upload stays recorded");

    const stuck = Array.from({ length: CLEANUP_BATCH }, (_, index) => `stuck${index}`);
    for (const name of stuck) {
      await insert(name, "paused");
      await refuseAbort(name);
    }
    await db.prepare("UPDATE jobs SET state = 'deleted', hidden = 1, cleanup = 1, finished = unixepoch() WHERE name LIKE 'stuck%'").run();
    await deleted("last");
    await until("cleanup behind a full batch of refused jobs", () => cleaned("last"));

    await post(`/finish?job=${jobId("second")}`);
    await until("the end of the second download", async () => (await row("second")).finished === 1);

    const from = Date.now();
    const before = (await aborts("first")).length;
    await setTimeout(4 * RETRY_MS);
    const waited = Date.now() - from;
    const attempts = await aborts("first");
    const idleTicks = (await events("tick", "")).filter(at => at >= from).length;
    const gaps = attempts.slice(1).map((at, index) => at - attempts[index]);
    assert.ok(attempts.length >= before + 2, `the refused abort is retried: ${attempts.length - before}`);
    assert.ok(Math.min(...gaps) >= RETRY_MS - 1_000, `retries are spaced: ${gaps}`);
    assert.ok(idleTicks <= waited / TICK_MS + 2, `${idleTicks} ticks in ${waited} ms`);
    assert.deepEqual(await row("first"), refused, "the refused upload stays recorded");

    await db.prepare("DELETE FROM fixture_refused").run();
    for (const name of ["first", ...stuck]) {
      await until(`cleanup of ${name} once R2 recovers`, () => cleaned(name));
      assert.equal((await row(name)).journal, 0, name);
      await assert.rejects(uploads.get(name).uploadPart(1, "late"), undefined, `${name} upload is closed`);
    }
    assert.deepEqual(await row("first"), { ...refused, cleanup: 0, finished: 1, journal: 0 });
    await until("an idle queue", async () => await post("/alarm") === null);
    for (const name of ["first", "second"]) assert.equal((await starts(name)).length, 1, `${name} starts once`);
    console.log(JSON.stringify({ refusedAborts: attempts.length, retryGapsMs: gaps, idleTicks, waitedMs: waited,
      starts: { first: 1, second: 1 } }));

    const nonce = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", configKey, nonce);
    const settings = { destination: { kind: "r2" }, completed_path: "", categories: ["default"], servers: [],
      monthly_quota_bytes: QUOTA_BYTES, quota_period: "monthly" };
    const sealed = Buffer.concat([nonce, cipher.update(JSON.stringify(settings)), cipher.final(), cipher.getAuthTag()]);
    await db.prepare("INSERT INTO configuration (id, sealed) VALUES (1, ?)").bind(sealed.toString("base64")).run();

    const resetQuota = () => db.prepare("UPDATE queue_control SET quota_epoch = quota_epoch + 1 WHERE id = 1").run();
    const ticks = async (count) => {
      for (; count; count--) {
        const seen = (await events("tick_done", "")).length;
        await post("/wake");
        await until("a queue tick", async () => (await events("tick_done", "")).length > seen);
      }
    };
    const held = async (name) => {
      await ticks(3);
      assert.deepEqual([(await row(name)).state, (await starts(name)).length], ["queued", 0], `${name} waits for the quota`);
    };
    const downloaded = async (name) => {
      await post("/wake");
      await until(`the download of ${name}`, async () => (await row(name)).finished === 1);
      assert.equal((await starts(name)).length, 1, `${name} starts once`);
    };
    const abortSettled = async (name, minCount) => (await aborts(name)).length >= minCount
      && await lastEvent("tick_done", "") > await lastEvent("abort", stagedKey(name));
    const quotaCases = {
      limit: { bytes: QUOTA_BYTES, before: [[1, held]], after: [[1, held]] },
      below: { bytes: 40, before: [[40, downloaded], [19, downloaded]], after: [[1, downloaded], [1, held]] },
      reset: { bytes: QUOTA_BYTES, during: resetQuota, before: [[1, downloaded]], after: [[99, downloaded], [1, held]] },
      period: {
        bytes: QUOTA_BYTES,
        during: name => db.prepare("UPDATE jobs SET quota_charged_at = quota_charged_at - 32 * 86400 WHERE id = ?").bind(jobId(name)).run(),
        before: [[1, downloaded]], after: [[99, downloaded], [1, held]],
      },
      cancelled: {
        bytes: QUOTA_BYTES,
        during: name => post("/wake", { action: "purge", history: false, filters: {
          ids: [jobId(name)], search: "", categories: [], statuses: [], priorities: [], archive: false,
        } }),
        before: [[1, held]], after: [[1, held]],
      },
      failed: { bytes: QUOTA_BYTES, state: "failed", before: [[1, downloaded]], after: [[99, downloaded], [1, held]] },
    };
    for (const [name, { bytes, state = "completed", during, before: first, after: then }] of Object.entries(quotaCases)) {
      await resetQuota();
      await insert(name, "queued", bytes);
      await refuseAbort(name);
      // Have the next byte waiting when the first refused abort frees the slot.
      if (name === "limit") await insert("immediate", "queued", 1);
      await post("/wake");
      await until(`deferred cleanup of ${name}`, async () => await abortSettled(name, 1) && (await row(name)).running === 0);
      if (name === "limit") await held("immediate");
      await during?.(name);
      const beforeRetry = (await aborts(name)).length;
      await until(`repeated refused abort of ${name}`, () => abortSettled(name, beforeRetry + 1));
      await deleted(`${name}neighbor`);
      const admit = async (jobs, stage) => {
        for (const [index, [size, outcome]] of jobs.entries()) {
          await insert(`${name}${stage}${index}`, "queued", size);
          await outcome(`${name}${stage}${index}`);
        }
      };
      await admit(first, "during");
      await until(`cleanup beside ${name}`, () => cleaned(`${name}neighbor`));
      const waiting = await row(name);
      assert.deepEqual([waiting.cleanup, waiting.journal], [1, 1], `${name} stays recorded`);
      if (name !== "cancelled") assert.deepEqual([waiting.state, waiting.finished], [state, 0], `${name} is not in history yet`);

      const refusedAborts = (await aborts(name)).length;
      await db.prepare("DELETE FROM fixture_refused").run();
      await until(`cleanup of ${name} once R2 recovers`, () => cleaned(name));
      assert.equal((await row(name)).finished, 1, name);
      assert.equal((await row(name)).journal, 0, name);
      await assert.rejects(uploads.get(name).uploadPart(1, "late"), undefined, `${name} upload is closed`);
      await admit(then, "after");
      assert.equal((await starts(name)).length, 1, `${name} starts once`);
      await db.prepare("UPDATE jobs SET state = 'deleted', hidden = 1 WHERE state = 'queued'").run();
      console.log(JSON.stringify({ quotaCase: name, refusedAborts, passed: true }));
    }
  } finally {
    await mf.dispose();
  }
}

if (import.meta.main) await assertCleanupRetry(...process.argv.slice(2));
