// Pauses a download at bad moments, against the built Workers and the local Workflow engine.
//   node paused-download.mjs <wrangler> [case...]     VERBOSE=1 prints what happens
import assert from "node:assert/strict";
import { createCipheriv, createHash, randomBytes } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { mkdtemp, readFile, realpath, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { crc32 } from "node:zlib";
import { migrate } from "./migrations.mjs";
import { par2Index } from "./par2-index.mjs";

const [, , wrangler, ...wanted] = process.argv;
const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(wrangler))("miniflare");
const root = new URL("../", import.meta.url), repairRoot = new URL("../par2-repair/", root);
const MiB = 1024 ** 2, PART = 16 * MiB, ARTICLE = 768 * 1024;
const key = randomBytes(24).toString("base64url"), configKey = randomBytes(32).toString("base64");

const modules = (from, paths) => Promise.all(paths.map(async (path) => {
  const url = new URL(path, from);
  return { type: path.endsWith(".wasm") ? "CompiledWasm" : "ESModule", path: fileURLToPath(url), contents: await readFile(url) };
}));
const control = await modules(root, ["tests/paused-download-fixture.mjs", "entry.mjs",
  "build/index.js", "build/index_bg.wasm", "archive-build/index.js", "archive-build/index_bg.wasm"]);
const repair = await modules(repairRoot, ["build/index.js", "build/index_bg.wasm"]);
/** Its only file has 272 MiB, so the steps let a Durable Object unpack it in slices. */
const slicedRar = await readFile(new URL("tests/fixtures/resume.rar", root));
const slicedSum = "8a206e3582c4282279bf51520bbce0c604e7e23f0669909e660c92f955af1b44";

const sha = (data) => createHash("sha256").update(data).digest("hex");
const noise = (bytes, label) => createCipheriv("aes-128-ctr", createHash("md5").update(label).digest(), Buffer.alloc(16))
  .update(Buffer.alloc(bytes));

/** One control Worker with its own D1, R2, queue and Workflow engine, and a news server. */
class Bench {
  articles = new Map(); served = []; events = []; holds = []; logs = []; settings = {};
  started = Date.now();

  note(text) {
    this.logs.push(`${String(Date.now() - this.started).padStart(6)} ${text}`);
    if (process.env.VERBOSE === "1") console.log(this.logs.at(-1));
  }

  async start() {
    const restart = Boolean(this.mf);
    if (restart) await this.mf.dispose();
    else this.storage = await mkdtemp(join(tmpdir(), "paused-"));
    this.mf = new Miniflare(convertV4MiniflareOptions({
      resourcePersistencePath: this.storage,
      handleStructuredLogs() {},
      workers: [{
        name: "control", compatibilityDate: "2026-04-01", modulesRoot: fileURLToPath(root), modules: control,
        bindings: {
          API_KEY: key, CONFIG_KEY: configKey, CF_ACCESS_DEV_BYPASS: "true", APP_BASE_PATH: "/downloads",
          POLL_DIVISOR: "10", BYOB_READS: "1", DOWNLOAD_LANES: "1",
        },
        d1Databases: { DB: "paused-db" }, r2Buckets: { STAGING: "staging", COMPLETED: "completed" },
        durableObjects: {
          QUEUE: { className: "QueueCoordinator", useSQLite: true },
          DICTIONARIES: { className: "DictionaryShard", useSQLite: true },
          LANES: { className: "DownloadLane", useSQLite: true },
        },
        workflows: { PIPELINE: { name: "download", className: "DownloadPipeline" } },
        serviceBindings: { ARTICLES: (request) => this.news(request), GATE: (request) => this.gate(request), PAR2: "repair" },
      }, {
        name: "repair", compatibilityDate: "2026-04-01", modulesRoot: fileURLToPath(repairRoot), modules: repair,
        r2Buckets: { STAGING: "staging", COMPLETED: "completed" },
      }],
    }));
    this.db = await this.mf.getD1Database("DB", "control");
    if (!restart) await migrate(this.db, wrangler);
    this.staging = await this.mf.getR2Bucket("STAGING", "control");
    this.completed = await this.mf.getR2Bucket("COMPLETED", "control");
    this.pipeline = (await this.mf.getBindings("control")).PIPELINE;
    if (!restart) await this.configure();
  }

  configure(settings = {}) {
    return this.api("/downloads/api/settings", { method: "PUT", body: JSON.stringify({
      servers: [{ host: "news.example.net", port: 563, tier: 0, connections: 4, transport: { mode: "direct_tls" } }],
      destination: { kind: "r2" }, completed_path: "/media/incoming", categories: ["tv"], ...settings,
    }) });
  }

  async api(path, options = {}) {
    const response = await this.mf.dispatchFetch(`http://localhost${path}`, { ...options, headers: { ...options.headers, "X-API-Key": key } });
    const text = await response.text();
    assert.equal(response.status, 200, `${path}: ${text.slice(0, 400)}`);
    return JSON.parse(text);
  }

  async news(request) {
    const { ids } = await request.json(), found = ids.map((id) => this.articles.get(id));
    for (const id of ids) this.served.push({ id, at: Date.now() });
    await this.holds.find((hold) => hold.article && !hold.used && found.some((one) => one && hold.article(one)))?.enter();
    const payloads = found.flatMap((one) => one ? [one.data] : []), length = Buffer.alloc(4);
    const header = Buffer.from(JSON.stringify({
      articles: found.map((one) => one ? { name: one.name, offset: one.offset, size: one.size, bytes: one.data.length } : null),
      wire_bytes: payloads.reduce((sum, { length }) => sum + length, 0), wire_ms: 1, errors: [],
    }));
    length.writeUInt32LE(header.length);
    return new Response(Buffer.concat([length, header, ...payloads]));
  }

  async gate(request) {
    const event = await request.json();
    this.events.push(event);
    if (event.when === "engine") this.note(`the queue calls ${event.call}`);
    const hold = this.holds.find((one) => one.call && !one.used && one.call(event));
    return Response.json({ earlier: this.earlier, ...await hold?.enter() });
  }

  /** Stops the first article or call that fits until the test releases it. */
  hold(label, on) {
    const reached = Promise.withResolvers(), released = Promise.withResolvers();
    const hold = {
      ...on, release: released.resolve, enter() { this.used = true; reached.resolve(true); return released.promise; },
      reached: async () => {
        assert.ok(await Promise.race([reached.promise, sleep(40_000, false, { ref: false })]), `not reached: ${label}`);
        this.note(`reached: ${label}`);
      },
    };
    this.holds.push(hold);
    return hold;
  }
  /** Stops the news server in the middle of a part, so that the step runs and the parts before it are saved. */
  async holdPart(job, file, part) {
    const { size } = [...this.articles.values()].find((one) => one.name === file), start = (part - 1) * PART;
    const middle = Math.floor((start + Math.min(PART, size - start) / 2) / ARTICLE);
    const gate = this.hold(`part ${part} of ${file}`, { article: (one) => one.name === file && one.offset === middle * ARTICLE });
    await gate.reached();
    await this.until(`the parts of ${file} before it are saved`, async () => (await this.db
      .prepare("SELECT done_bytes FROM job_file_progress WHERE job_id = ?1 AND position = ?2")
      .bind(job.id, job.files.findIndex(([name]) => name === file)).first("done_bytes")) >= start);
    return gate;
  }

  async submit(name, files, { priority = 0, pp = 0 } = {}) {
    const described = files.map(([file, data], position) => {
      const segments = [];
      for (let offset = 0; offset < data.length; offset += ARTICLE) {
        const id = `${name}-${position}-${segments.length}@fixture`, piece = data.subarray(offset, offset + ARTICLE);
        this.articles.set(`<${id}>`, { name: file, offset, size: data.length, data: piece });
        segments.push(`<segment bytes="${piece.length}" number="${segments.length + 1}">${id}</segment>`);
      }
      return `<file poster="fixture" date="1" subject='"${file}" yEnc'><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file>`;
    });
    const form = new FormData();
    form.set("name", new File([`<nzb>${described.join("")}</nzb>`], `${name}.nzb`, { type: "application/x-nzb" }));
    form.set("pp", String(pp));
    const upload = new Request("https://fixture/", { method: "POST", body: form });
    const reply = await this.api(`/downloads/api?mode=addfile&cat=tv&priority=${priority}&output=json&apikey=${key}`, {
      method: "POST", body: Buffer.from(await upload.arrayBuffer()), headers: { "Content-Type": upload.headers.get("content-type") },
    });
    return { id: reply.nzo_ids[0], name, files };
  }
  async user(what, job) {
    this.note(`user: ${what} ${job.name}`);
    const reply = await this.api(`/downloads/api?mode=queue&name=${what}&value=${job.id}&output=json&apikey=${key}`);
    assert.deepEqual(reply.nzo_ids, [job.id], `${what} was refused`);
  }
  queue(what) {
    this.note(`user: ${what} the queue`);
    return this.api(`/downloads/api?mode=${what}&output=json&apikey=${key}`);
  }

  async until(what, get, limit = 40_000) {
    for (const end = Date.now() + limit; Date.now() < end; await sleep(50)) {
      const value = await get();
      if (value) { this.note(`seen: ${what}`); return value; }
    }
    assert.fail(`not seen: ${what}`);
  }
  row(job) { return this.db.prepare("SELECT state, running, phase, failure FROM jobs WHERE id = ?").bind(job.id).first(); }
  /** The user has paused the job, and the queue has freed its slot. */
  paused(job) {
    return this.until(`${job.name} is paused without the slot`, async () => {
      const { state, running, failure } = await this.row(job);
      assert.ok(!["failed", "completed"].includes(state), `the paused job is ${state}: ${failure}`);
      return state === "paused" && !running;
    });
  }
  /** Nothing is downloaded or published for a while. */
  async quiet(job) {
    const from = Date.now(), before = await this.published(job);
    await sleep(2_000);
    assert.equal(this.fetched({ from }), 0, "a paused job downloads");
    assert.deepEqual(await this.published(job), before, "a paused job publishes");
  }
  fetched({ from, file, parts }) {
    return this.served.filter(({ id, at }) => {
      const one = this.articles.get(id);
      return at >= from && (!file || one?.name === file) && (!parts || parts.includes(Math.floor(one.offset / PART) + 1));
    }).length;
  }
  async outcome(job) {
    const slot = await this.until(`${job.name} has ended`, async () =>
      (await this.api(`/downloads/api?mode=history&output=json&apikey=${key}`)).history.slots.find((one) => one.nzo_id === job.id), 90_000);
    this.note(`${job.name}: ${slot.status} ${slot.fail_message}`);
    return slot;
  }
  async published(job) {
    const { objects } = await this.completed.list(), found = {};
    for (const { key: path } of objects.filter((one) => one.key.includes(job.id) && !one.key.startsWith("_indexes/"))) {
      const sum = createHash("sha256");
      for await (const chunk of (await this.completed.get(path)).body) sum.update(chunk);
      found[path.split("/").at(-1)] = sum.digest("hex");
    }
    return found;
  }
  /** The job is completed with exactly these files, and nothing of it is left in staging. */
  exact(job, files = job.files) { return this.matches(job, Object.fromEntries(files.map(([name, data]) => [name, sha(data)]))); }
  async matches(job, sums) {
    const slot = await this.outcome(job);
    assert.equal(slot.status, "Completed", `${job.name}: ${slot.fail_message}`);
    assert.deepEqual(await this.published(job), sums);
    await this.gone(job);
  }
  gone(job) {
    return this.until(`nothing of ${job.name} is left in staging`, async () =>
      !(await this.staging.list({ prefix: `_staging/${job.id}` })).objects.length
      && !(await this.db.prepare("SELECT count(*) AS n FROM staging_uploads WHERE job_id = ?").bind(job.id).first("n")));
  }
}

const small = (name) => [[`${name}.txt`, Buffer.from(`the file of ${name}`)]];
const BIG = "big.bin";
const large = () => [["sibling.bin", noise(17 * MiB, "sibling")], [BIG, noise(100 * MiB + 13, "big")], ["last.bin", noise(MiB, "last")]];
/** A ZIP file whose members are not compressed. */
const zip = (files) => {
  const local = [], central = [];
  let offset = 0;
  for (const [name, data] of files) {
    const fields = Buffer.alloc(26), place = Buffer.alloc(14);
    fields.writeUInt16LE(20, 0);
    fields.writeUInt32LE(crc32(data), 10);
    fields.writeUInt32LE(data.length, 14);
    fields.writeUInt32LE(data.length, 18);
    fields.writeUInt16LE(name.length, 22);
    place.writeUInt32LE(offset, 10);
    local.push(Buffer.from("PK\x03\x04"), fields, Buffer.from(name), data);
    central.push(Buffer.from("PK\x01\x02\x14\x00"), fields, place, Buffer.from(name));
    offset += 30 + name.length + data.length;
  }
  const end = Buffer.alloc(18);
  end.writeUInt16LE(files.length, 4);
  end.writeUInt16LE(files.length, 6);
  end.writeUInt32LE(Buffer.concat(central).length, 8);
  end.writeUInt32LE(offset, 12);
  return Buffer.concat([...local, ...central, Buffer.from("PK\x05\x06"), end]);
};

/** Longer than the queue takes to look at the job again. */
const LOOK = 1_500;
/** A download stands in the middle of a step with four parts saved, and another job waits behind it. */
const middle = async (bench) => {
  const first = await bench.submit("first", large()), next = await bench.submit("next", small("next"));
  return { first, next, gate: await bench.holdPart(first, BIG, 5) };
};
/** The user pauses that download, and only then the step ends. */
const parked = async (bench) => {
  const { first, next, gate } = await middle(bench);
  await bench.user("pause", first);
  await sleep(LOOK);
  gate.release();
  await bench.paused(first);
  await bench.exact(next);
  await bench.quiet(first);
  return first;
};
/** The files are exact, and no part from before the pause is downloaded again. */
const finished = async (bench, job, from) => {
  await bench.exact(job);
  assert.equal(bench.fetched({ from, file: "sibling.bin" }) + bench.fetched({ from, file: BIG }), 0, "accepted parts were downloaded again");
};

const cases = {
  async "restart after two pauses"(bench) {
    const files = [2, 2, 184, 20, 2, 2].map((size, i) => [`inner${i}.bin`, noise(size * MiB, String(i))]);
    const archives = files.map((file, i) => [`a${i}.zip`, zip([file])]);
    const job = await bench.submit("replay", [...archives, ["set.par2", par2Index(archives, MiB)]], { pp: 3 });
    // A verified archive now waits for the entire job to be checked before publication.
    const last = bench.hold("publishing the fifth archive", {
      call: ({ when, name }) => when === "step" && ["publish archive 4", "extract to destination 4"].includes(name),
    });
    const part = await bench.holdPart(job, "a2.zip", 5);
    await bench.user("pause", job);
    part.release();
    await bench.paused(job);
    assert.deepEqual(await bench.published(job), {});
    await bench.user("resume", job);
    const next = await bench.holdPart(job, "a3.zip", 2);
    assert.deepEqual(await bench.published(job), {});
    next.release();
    await last.reached();
    assert.deepEqual(await bench.published(job), Object.fromEntries(files.slice(0, 4).map(([name, data]) => [name, sha(data)])));
    await bench.user("pause", job);
    last.release();
    await bench.paused(job);
    await bench.start();
    await bench.user("resume", job);
    await bench.exact(job, files);
  },

  async "pause in a step"(bench) {
    const first = await parked(bench), from = Date.now();
    await bench.user("resume", first);
    await finished(bench, first, from);
  },
  async "a new version takes over a paused job"(bench) {
    bench.earlier = true;
    const first = await parked(bench);
    bench.earlier = false;
    await bench.start();
    const from = Date.now();
    await bench.user("resume", first);
    await finished(bench, first, from);
  },
  async "pause and resume in one step"(bench) {
    const { first, next, gate } = await middle(bench), from = Date.now();
    await bench.user("pause", first);
    await sleep(LOOK);
    await bench.user("resume", first);
    await sleep(LOOK);
    gate.release();
    await bench.exact(first);
    await bench.exact(next);
    assert.equal(bench.fetched({ from, file: BIG, parts: [1, 2, 3, 4] }), 0, "accepted parts were downloaded again");
  },
  /** A job with force priority runs although the queue is paused. */
  async "pause the queue"(bench) {
    const { first, next, gate } = await middle(bench);
    await bench.queue("pause");
    await sleep(LOOK);
    gate.release();
    await sleep(LOOK);
    await bench.quiet(first);
    await bench.exact(await bench.submit("forced", small("forced"), { priority: 2 }));
    await bench.quiet(first);
    const from = Date.now();
    await bench.queue("resume");
    await finished(bench, first, from);
    await bench.exact(next);
  },
  /** The schedule pauses downloads when a step has done its work. The job keeps its slot. */
  async "bandwidth schedule"(bench) {
    const first = await bench.submit("first", large());
    let steps = 0;
    const gate = bench.hold("a download step has done its work", { call: ({ when, name }) => when === "done" && /^download/.test(name) && !name.includes("(saved by version ") && ++steps === 2 });
    await gate.reached();
    await bench.configure({ bandwidth_schedules: [{ days: [0, 1, 2, 3, 4, 5, 6], start_hour: 0, end_hour: 24, action: "pause" }] });
    await sleep(LOOK);
    gate.release();
    await sleep(LOOK);
    await bench.quiet(first);
    const { state, running, failure } = await bench.row(first);
    assert.deepEqual({ state, running, failure }, { state: "active", running: 1, failure: null });
    await bench.configure({ bandwidth_schedules: [] });
    await bench.exact(first);
  },
  async "schedule changes at publication"(bench) {
    const gate = bench.hold("publication claim", { call: ({ when }) => when === "publish" });
    const job = await bench.submit("scheduled", small("scheduled"));
    await gate.reached();
    await bench.configure({ bandwidth_schedules: [{ days: [0, 1, 2, 3, 4, 5, 6], start_hour: 0, end_hour: 24, action: "pause" }] });
    gate.release();
    await bench.until("publication waits for resume", async () => {
      assert.equal((await bench.row(job)).state, "active");
      return bench.events.some(({ name }) => name === "hold the job 1");
    });
    assert.deepEqual(await bench.published(job), {});
    await bench.configure({ bandwidth_schedules: [] });
    await bench.exact(job);
  },
  /** The pause comes just before the statement with which the job begins to publish. */
  async "pause before publishing"(bench) {
    const gate = bench.hold("the job begins to publish", { call: ({ when }) => when === "publish" });
    const first = await bench.submit("first", large()), next = await bench.submit("next", small("next"));
    await gate.reached();
    await bench.user("pause", first);
    await sleep(LOOK);
    gate.release();
    await bench.paused(first);
    await bench.exact(next);
    assert.deepEqual(await bench.published(first), {}, "the paused job published files");
    const from = Date.now();
    await bench.user("resume", first);
    await finished(bench, first, from);
  },
  /** Unpacking runs beside the download and waits for a file that the pause holds back. */
  async "pause while unpacking"(bench) {
    const inner = [["one.bin", noise(90 * MiB, "one")], ["two.txt", Buffer.from("the second file")]], files = [["first.zip", zip(inner)]];
    const first = await bench.submit("first", files, { pp: 2 }), next = await bench.submit("next", small("next")), gate = await bench.holdPart(first, "first.zip", 5);
    assert.ok(bench.events.some(({ when, name }) => when === "step" && /^direct unpack/.test(name)), "nothing unpacks beside the download");
    await bench.user("pause", first);
    await sleep(LOOK);
    gate.release();
    await bench.paused(first);
    await bench.exact(next);
    await bench.quiet(first);
    const from = Date.now();
    await bench.user("resume", first);
    await bench.exact(first, [...inner, ...files]);
    assert.equal(bench.fetched({ from, file: "first.zip", parts: [1, 2, 3, 4] }), 0, "accepted parts were downloaded again");
  },
  /** A step waits because post-processing is paused. The user can still pause its job. */
  async "pause while post-processing is paused"(bench) {
    await bench.queue("pause_pp");
    const inner = small("inner"), first = await bench.submit("first", [["first.zip", zip(inner)]], { pp: 3 });
    await bench.until("the job waits for post-processing", async () => (await bench.row(first)).phase === "Waiting for post-processing");
    await bench.user("pause", first);
    await bench.paused(first);
    await bench.queue("resume_pp");
    await bench.quiet(first);
    await bench.user("resume", first);
    await bench.exact(first, inner);
  },
  async "older RAR5 caller waits through a pause"(bench) {
    const gate = bench.hold("first slice", { call: ({ when, name }) => when === "step" && name === "extract RAR5 0 slice 0" });
    const job = await bench.submit("legacy", [["first.rar", slicedRar]], { pp: 3 });
    await gate.reached();
    await bench.queue("pause_pp");
    await bench.user("pause", job);
    const scope = `${job.id}-unpack0`;
    const shards = await bench.mf.getDurableObjectNamespace("DICTIONARIES", "control");
    const response = shards.getByName(`rar5-extract-${scope}`).fetch("https://dictionary.internal/extract-slice", {
      method: "POST", body: JSON.stringify({ job: job.id, scope, index: 0, deadline: Date.now() + 60_000, overlap: false }),
    });
    await bench.until("legacy slice waits", async () => (await bench.row(job)).phase === "Waiting for post-processing");
    await bench.user("resume", job);
    await bench.queue("resume_pp");
    const slice = await response;
    assert.equal(slice.status, 200);
    assert.equal(typeof await slice.json(), "boolean");
    gate.release();
    await bench.matches(job, { "payload.bin": slicedSum });
  },
  /** The same for a slice of a large RAR5 file, which waits in a Durable Object and not in the step. */
  async "pause a RAR5 slice that waits"(bench) {
    const gate = bench.hold("the first slice begins", { call: ({ when, name }) => when === "step" && name === "extract RAR5 0 slice 0" });
    const first = await bench.submit("first", [["first.rar", slicedRar]], { pp: 3 });
    await gate.reached();
    await bench.queue("pause_pp");
    gate.release();
    await bench.until("the slice waits for post-processing", async () => (await bench.row(first)).phase === "Waiting for post-processing");
    await bench.user("pause", first);
    await bench.paused(first);
    // The job goes on, the slice waits again, and now the whole queue is paused.
    await bench.user("resume", first);
    await bench.until("the slice begins again", () => bench.events.some(({ when, name }) => when === "step" && name === "extract RAR5 0 slice 0 after pause 1"));
    await sleep(LOOK);
    await bench.queue("pause");
    await sleep(LOOK);
    await bench.queue("resume_pp");
    await bench.quiet(first);
    assert.equal((await bench.row(first)).failure, null);
    await bench.queue("resume");
    await bench.matches(first, { "payload.bin": slicedSum });
  },
  async "delete a paused job"(bench) {
    const first = await parked(bench);
    await bench.user("delete", first);
    await bench.gone(first);
    await bench.until("its run has ended", async () => (await (await bench.pipeline.get(first.id)).status()).status === "terminated");
    await bench.exact(await bench.submit("last", small("last")));
  },
  /** The first two calls that let the run go on get lost. */
  async "lost resume"(bench) {
    const first = await parked(bench), from = Date.now();
    const lost = [1, 2].map((number) => bench.hold(`call ${number}`, { call: ({ when, call }) => when === "engine" && ["resume", "sendEvent"].includes(call) }));
    for (const call of lost) call.release({ lost: true });
    await bench.user("resume", first);
    await finished(bench, first, from);
    assert.ok(lost.every(({ used }) => used), "no call was lost");
  },
  /** A job that really fails still does, and the next one starts. */
  async "real failure"(bench) {
    const { first, next, gate } = await middle(bench);
    for (const [id, one] of bench.articles) if (one.name === "last.bin") bench.articles.delete(id);
    await bench.user("pause", first);
    await sleep(LOOK);
    gate.release();
    await bench.paused(first);
    await bench.user("resume", first);
    const slot = await bench.outcome(first);
    assert.equal(slot.status, "Failed");
    assert.match(slot.fail_message, /missing or damaged/);
    await bench.exact(next);
  },
};

async function check(names) {
  const failed = [];
  for (const name of names) {
    const bench = new Bench();
    try {
      await bench.start();
      await cases[name](bench);
      console.log(`PASS ${name} (${Date.now() - bench.started} ms)`);
    } catch (error) {
      failed.push(name);
      console.log(`FAIL ${name}: ${error.message}`);
      if (process.env.VERBOSE !== "1") console.log(bench.logs.join("\n"));
    } finally {
      for (const hold of bench.holds) hold.release();
      await bench.mf?.dispose();
      if (bench.storage) await rm(bench.storage, { recursive: true, force: true });
    }
  }
  assert.deepEqual(failed, [], "paused download cases failed");
}

export const assertPausedDownloads = () => check(Object.keys(cases));
if (process.argv[1] === fileURLToPath(import.meta.url)) await check(wanted.length ? wanted : Object.keys(cases));
