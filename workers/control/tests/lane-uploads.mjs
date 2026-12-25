import assert from "node:assert/strict";
import { createHash } from "node:crypto";

const PART = 16 * 1024 ** 2;
const ARTICLE = 700_001;
const LANES = [0, 1, 2];

/** Bytes that differ between files and between places in a file. */
function content(seed, size) {
  const block = createHash("shake256", { outputLength: 65_537 }).update(seed).digest();
  return Buffer.alloc(size, block);
}
const digest = (data) => createHash("sha256").update(data).digest("hex");

/** Uploads that stall, fail or are cancelled, and files whose size or gaps change how a part ends. */
export async function laneUploadsSmoke({ events, addIndex, finished, until, arr, parts, articleGates, calls, db, bucket, staging, lane, limit }) {
  const segments = (size) => Math.ceil(size / ARTICLE);
  const submit = async (job, files, pp = "0") => addIndex(job, `<nzb>${files.map(({ size, missing = [], extra = 0 }, number) => {
    const name = `${job}-${number}.bin`;
    const data = content(name, size);
    return `<file poster="fixture" date="1" subject='"${name}" yEnc'><groups><group>alt.test</group></groups><segments>${
      Array.from({ length: segments(size) + extra }, (_, at) => {
        const id = `${job}-${number}-${at}`;
        const body = data.subarray(at * ARTICLE, (at + 1) * ARTICLE);
        if (at < segments(size) && !missing.includes(at)) parts.set(`<${id}>`, [name, body, at * ARTICLE, size]);
        return `<segment bytes="${body.length || 1_000}" number="${at + 1}">${id}</segment>`;
      }).join("")}</segments></file>`;
  }).join("")}</nzb>`, 0, { pp });
  /** Compares each file with what was posted, with zeros for missing articles. */
  const compare = async (job, files, read) => {
    const found = [];
    for (const [number, { size, missing = [] }] of files.entries()) {
      const name = `${job}-${number}.bin`;
      const expected = missing.length < segments(size) ? Buffer.from(content(name, size)) : Buffer.alloc(0);
      for (const at of missing) expected.fill(0, Math.min(expected.length, at * ARTICLE), Math.min(expected.length, (at + 1) * ARTICLE));
      const object = await read(number, name);
      found.push(object && (digest(Buffer.from(await object.arrayBuffer())) === digest(expected) ? "identical" : `differs, ${object.size}`));
    }
    return found;
  };
  const outputs = (job, id, files) => compare(job, files, (_, name) => bucket.get(`tv/${job}-${id}-1/${name}`));
  const gate = (article) => {
    const reached = Promise.withResolvers();
    const release = Promise.withResolvers();
    articleGates.set(`<${article}>`, () => {
      reached.resolve();
      return release.promise;
    });
    return { reached: reached.promise, release: release.resolve };
  };
  const ended = async (id, expected) => {
    const { status, fail_message: message } = await finished(id);
    assert.equal(status, expected, `${message}\n${status === expected ? "" : events(id).join("\n")}`);
  };
  const reads = (job) => calls.filter(([article]) => article.startsWith(`<${job}-`)).length;
  const cleared = async (id) => {
    assert.deepEqual((await staging.list({ prefix: `_staging/${id}-` })).objects, []);
    assert.equal(await db.prepare("SELECT count(*) AS count FROM staging_uploads WHERE job_id = ?").bind(id).first("count"), 0);
  };
  const large = LANES.map((number) => ({ size: 2 * PART + 5_000_003 + number }));
  const articles = large.reduce((sum, { size }) => sum + segments(size), 0);
  /** Starts a job with an upload fault in one lane, and opens the job once the lane has it. */
  const faulty = async (job, number, mode) => {
    const first = gate(`${job}-${number}-0`);
    const id = await submit(job, large);
    await first.reached;
    const stub = await lane(id, number);
    const fault = (path) => stub.fetch(`https://lane.internal/fixture-upload/${path}`);
    await fault(mode);
    first.release();
    await fault("reached");
    return { id, fault };
  };
  const files = async (id) => (await arr("get_files", { nzo_id: id })).files;

  // The other lanes finish while R2 takes nothing from one of them.
  const held = await faulty("lane-held", 0, "hold");
  const others = await until(async () => {
    const now = await files(held.id);
    return now.slice(1).every(({ mbleft }) => Number(mbleft) === 0) && now;
  });
  assert.ok(Number(others[0].mbleft) > 0, "the held lane is not done");
  await held.fault("release");
  await ended(held.id, "Completed");
  assert.deepEqual(await outputs("lane-held", held.id, large), LANES.map(() => "identical"));
  assert.equal(reads("lane-held"), articles, "a slow upload rereads nothing");
  await cleared(held.id);

  const unconfirmed = await faulty("lane-unconfirmed", 0, "confirm");
  const secondPart = `<lane-unconfirmed-0-${Math.floor(2 * PART / ARTICLE)}>`;
  await until(() => calls.some(([article]) => article === secondPart));
  await unconfirmed.fault("release");
  await ended(unconfirmed.id, "Completed");
  assert.deepEqual(await outputs("lane-unconfirmed", unconfirmed.id, large), LANES.map(() => "identical"));
  assert.equal(reads("lane-unconfirmed"), articles, "a late answer rereads nothing");
  await cleared(unconfirmed.id);

  const refused = await faulty("lane-refused", 1, "refuse");
  await ended(refused.id, "Completed");
  assert.deepEqual(await outputs("lane-refused", refused.id, large), LANES.map(() => "identical"));
  const reread = reads("lane-refused") - articles;
  assert.ok(reread <= Math.ceil(PART / ARTICLE) + 16, `a refused part is read again, and no other: ${reread}`);
  await cleared(refused.id);

  const cancelled = await faulty("lane-cancelled", 2, "hold");
  await arr("queue", { name: "delete", value: cancelled.id });
  await cancelled.fault("release");
  await until(async () => await db.prepare("SELECT count(*) AS count FROM staging_uploads WHERE job_id = ?")
    .bind(cancelled.id).first("count") === 0 && !(await staging.list({ prefix: `_staging/${cancelled.id}-` })).objects.length);
  assert.equal((await bucket.list({ prefix: `tv/lane-cancelled-${cancelled.id}` })).objects.length, 0);

  const whole = [{ size: PART }, { size: PART + 1 }, { size: 2 * PART }];
  const wholeJob = await submit("lane-whole", whole);
  await ended(wholeJob, "Completed");
  assert.deepEqual(await outputs("lane-whole", wholeJob, whole), LANES.map(() => "identical"));
  await cleared(wholeJob);

  // Nothing publishes a file with gaps, so these are read from the staging bucket while one more file is on its way.
  const last = segments(PART) - 1;
  const gaps = {
    ends: [{ size: PART + 1, missing: [last] }, { size: 2 * PART, missing: [0] }, { size: PART, missing: [last] }],
    extra: [{ size: PART, extra: 1 }, { size: 2 * PART, extra: 2 }, { size: 10, extra: 1 }],
    lost: [{ size: 3 * PART, missing: Array.from({ length: 30 }, (_, at) => at + 20) }, { size: 2_000_000, missing: [0, 1, 2] }, { size: ARTICLE + 1, missing: [1] }],
  };
  for (const [name, set] of Object.entries(gaps)) {
    const job = `lane-${name}`;
    const open = gate(`${job}-3-0`);
    const id = await submit(job, [...set, { size: 10 }], "1");
    const staged = (number) => staging.get(`_staging/${id}-d${number}/file`);
    await until(async () => (await Promise.all(LANES.map((number) => staging.head(`_staging/${id}-d${number}/file`)))).every(Boolean));
    assert.deepEqual(await compare(job, set, staged), LANES.map(() => "identical"), name);
    open.release();
    await ended(id, "Failed");
    await cleared(id);
  }
  // Without repair, a file is thrown away as soon as an article is missing.
  const unrepaired = await submit("lane-unrepaired", gaps.ends);
  await ended(unrepaired, "Failed");
  await cleared(unrepaired);

  // R2 may give up an upload that waits for articles, so a slow download only opens one once a part is whole.
  await limit(1024 ** 2 - 1);
  const slow = [{ size: PART + 1_000_003 }];
  const middle = gate("lane-slow-0-22");
  const slowJob = await submit("lane-slow", slow);
  await middle.reached;
  assert.equal(await db.prepare("SELECT count(*) AS count FROM staging_uploads WHERE job_id = ? AND upload_id IS NOT NULL")
    .bind(slowJob).first("count"), 0, "a slow download holds no upload open");
  middle.release();
  await ended(slowJob, "Completed");
  assert.deepEqual(await outputs("lane-slow", slowJob, slow), ["identical"]);
  assert.equal(reads("lane-slow"), segments(slow[0].size), "a slow download rereads nothing");
  await cleared(slowJob);
  const slowDamaged = await submit("lane-slow-damaged", [{ size: 2_000_000, missing: [1] }]);
  await ended(slowDamaged, "Failed");
  await cleared(slowDamaged);
  process.stdout.write(`Lanes kept their bytes through held, refused and cancelled uploads, ${reread} articles read again\n`);
}
