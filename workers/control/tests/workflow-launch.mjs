import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const target = process.argv[2];
const remote = target.startsWith("https://");
const key = remote ? process.env.LAUNCH_PROOF_KEY : randomBytes(32).toString("hex");
const canary = remote ? process.env.LAUNCH_CANARY : randomBytes(32).toString("hex");
const root = new URL("../", import.meta.url);
const observations = [];
let secretLogged = false;
let mf;
try {
  if (!remote) {
    const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
    const modules = await Promise.all([
      ["ESModule", "tests/workflow-launch-fixture.mjs"],
      ["ESModule", "build/index.js"],
      ["CompiledWasm", "build/index_bg.wasm"],
    ].map(async ([type, path]) => {
      const url = new URL(path, root);
      return { type, path: fileURLToPath(url), contents: await readFile(url) };
    }));
    mf = new Miniflare(convertV4MiniflareOptions({
      handleStructuredLogs({ message }) {
        secretLogged ||= message.includes(key) || message.includes(canary);
        if (message.includes("job_ref:")) observations.push(message);
      },
      workers: [{
        name: "workflow-launch", compatibilityDate: "2026-04-01", modules,
        bindings: { PROOF_KEY: key, LAUNCH_CANARY: canary },
        d1Databases: { DB: "workflow-launch" },
        durableObjects: {
          QUEUE: { className: "QueueCoordinator", useSQLite: true },
          LAUNCHER: { className: "PipelineLauncher", useSQLite: true },
        },
        workflows: { PIPELINE: { name: "download", className: "FixturePipeline" } },
      }],
    }));
    const db = await mf.getD1Database("DB");
    const migrations = new URL("migrations/", root);
    for (const file of (await readdir(migrations)).filter(file => file.endsWith(".sql")).sort()) {
      const sql = await readFile(new URL(file, migrations), "utf8");
      const statements = file === "0001_control.sql"
        ? sql.split(/^\s*(?=CREATE |INSERT INTO queue_control)/m) : sql.split(";");
      await db.batch(statements.filter(statement => statement.trim()).map(statement => db.prepare(statement)));
    }
  }
  const expected = [];
  for (const [placed, fault, classification, attempt = 0] of [
    [false, "healthy", null],
    [false, "adopt", null, 2],
    [false, "invalid-hint", null],
    [false, "binding", "binding_failed"],
    [false, "create", "create_unconfirmed"],
    [false, "lookup", "lookup_failed"],
    [false, "status", "status_failed"],
    [false, "first-poll", "status_failed", 1],
    [true, "healthy", null],
    [true, "adopt", null, 2],
    [true, "placement", "placement_failed"],
    [true, "reply", "placement_failed"],
    [true, "launcher-binding", "binding_failed"],
    [true, "create", "create_unconfirmed"],
    [true, "lookup", "lookup_failed"],
    [true, "status", "status_failed"],
    [true, "placed-lookup", "lookup_failed", 3],
  ]) {
    const id = `${fault}_${randomBytes(8).toString("hex")}`;
    const instance = attempt ? `${id}-${attempt}` : id;
    const retry = (classification !== null && !placed) || fault === "placed-lookup";
    const url = (remote ? target : "http://fixture") + (placed ? "/placed" : "/direct");
    const init = {
      method: "POST",
      headers: { authorization: `Bearer ${key}` },
      body: JSON.stringify({ id, fault, attempt, retry }),
      signal: AbortSignal.timeout(45_000),
    };
    const res = remote ? await fetch(url, init) : await mf.dispatchFetch(url, init);
    assert.ok(res.ok, `${fault}: fixture returned ${res.status}`);
    const result = await res.json();
    const failed = classification !== null;
    assert.deepEqual(result.first, {
      failed, started: Number(!failed || fault === "first-poll"), running: 1, attempt,
    }, fault);
    assert.deepEqual(result.next, retry ? { failed: false, started: 1, running: 1, attempt } : null, fault);
    if (!failed || retry) assert.ok(["queued", "running", "waiting"].includes(result.status), fault);
    for (const [op, observedId, params] of result.calls) {
      assert.equal(observedId, instance, fault);
      if (op === "create") assert.equal(params, id, fault);
    }
    if (!placed && fault === "adopt") assert.deepEqual(result.calls, [["create", instance, id], ["lookup", instance]]);
    if (fault === "first-poll") assert.deepEqual(result.calls, [["create", instance, id], ["lookup", instance]]);
    if (fault === "placed-lookup") assert.deepEqual(result.calls, [["lookup", instance], ["lookup", instance]]);
    const jobRef = "j-" + createHash("sha256").update(id + "\0job").digest("hex").slice(0, 20);
    const error = classification && `workflow_launch_${classification}`;
    expected.push({ jobRef, error, instance, exists: !failed || result.next !== null });
  }
  if (remote) {
    console.log(JSON.stringify(expected));
  } else {
    for (const { jobRef, error, instance } of expected) {
      const logs = observations.filter(message => message.includes(jobRef));
      assert.equal(logs.length, error ? 1 : 0, JSON.stringify(logs));
      if (error) {
        assert.ok(logs[0].includes(`error_class: '${error}'`), logs[0]);
        assert.ok(logs[0].includes("service: 'queue'"), logs[0]);
        assert.ok(!logs[0].includes(instance), logs[0]);
      }
    }
    assert.equal(secretLogged, false, "launch logs contain fixture secrets");
    console.log("Workflow launch classes, quiet adoption and same-instance retries passed");
  }
} finally {
  await mf?.dispose();
}
