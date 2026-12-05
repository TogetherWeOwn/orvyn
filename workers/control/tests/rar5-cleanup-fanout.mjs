// Run after building Control: node workers/control/tests/rar5-cleanup-fanout.mjs <wrangler-bin>
// RAR5_CLEANUP_MODE=baseline expects today's 33 requests everywhere; RAR5_CLEANUP_BUILD points at
// another checkout's workers/control directory to measure its archive-build.
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

const SHARD_REQUESTS = 32;
const state = (localDictionary) => JSON.stringify({
  next: 0, progress: null, slots: null, upload: null, etags: [], tail: 0, finished: false,
  local_dictionary: localDictionary,
});
// Each case seeds the scope's journaled state, cleans it up, and may clean it up once more.
const cases = {
  local: { state: state(true), local: true, repeat: { local: true } },
  "false-flag": { state: state(false) },
  missing: { state: null },
  corrupt: { state: state(true).slice(0, 40) },
  "no-flag": { state: JSON.stringify({ next: 0, etags: [], tail: 0, finished: false }) },
  "r2-error": { state: state(true), failGet: true },
  // The journal deletes the state object after the first cleanup, so the retry cannot skip.
  "second-call": { state: state(true), local: true, repeat: { dropState: true } },
};

export async function assertRar5CleanupFanout(target, mode = "candidate", controlDir) {
  assert.ok(["baseline", "candidate"].includes(mode));
  const root = new URL("../", import.meta.url);
  const key = randomBytes(32).toString("hex");
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(target))("miniflare");
  const build = new URL("archive-build/", controlDir ? pathToFileURL(controlDir + "/") : root);
  const modules = await Promise.all([
    ["ESModule", new URL("tests/rar5-cleanup-fixture.mjs", root), "tests/rar5-cleanup-fixture.mjs"],
    ["ESModule", new URL("index.js", build), "archive-build/index.js"],
    ["CompiledWasm", new URL("index_bg.wasm", build), "archive-build/index_bg.wasm"],
  ].map(async ([type, url, path]) => ({
    type, path: fileURLToPath(new URL(path, root)), contents: await readFile(url),
  })));
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "rar5-cleanup", compatibilityDate: "2026-04-01", modules,
      bindings: { PROOF_KEY: key },
      r2Buckets: { STAGING: "rar5-cleanup-input" },
      durableObjects: { DICTIONARIES: { className: "DictionaryShard", useSQLite: true } },
    }],
  }));
  try {
    const staging = await mf.getR2Bucket("STAGING");
    const post = async (path, name, scope) => {
      const url = `http://fixture${path}?job=${name}&scope=${scope}`;
      const res = await mf.dispatchFetch(url, {
        method: "POST", headers: { authorization: `Bearer ${key}` }, signal: AbortSignal.timeout(60_000),
      });
      assert.equal(res.status, 200, `${name} ${path}: ${res.status} ${res.status === 200 ? "" : await res.text()}`);
      return res;
    };
    const summary = [];
    for (const [name, spec] of Object.entries(cases)) {
      const job = `job-${name.replaceAll("-", "").padEnd(22, "a")}`;
      const scope = `${job}-unpack0`;
      const stateKey = `_staging/${scope}-rar5/manifest.json`;
      const cleanup = async ({ local, dropState = false, failGet = false }, round) => {
        if (spec.state !== null && !dropState) await staging.put(stateKey, spec.state);
        if (dropState) await staging.delete(stateKey);
        await post("/seed", job, scope);
        if (failGet) await post("/fail-get", job, scope);
        const res = await post("/cleanup", job, scope);
        assert.equal(await res.text(), "", `${name} ${round} body`);
        const { shards, gets } = JSON.parse(res.headers.get("x-fixture-trace"));
        // The runner itself is the one request every cleanup costs.
        const skipped = mode === "candidate" && local;
        const label = `${name} ${round}`;
        assert.deepEqual({ requests: 1 + shards.length, gets: gets.length }, skipped
          ? { requests: 1, gets: 1 }
          : { requests: 1 + SHARD_REQUESTS, gets: mode === "candidate" ? 1 : 0 }, label);
        if (mode === "candidate") assert.deepEqual(gets, [{ call: "get", key: stateKey }], `${label} read`);
        // Fallback keeps the full discard: both slots of every shard in the job-owned namespace.
        if (!skipped) {
          assert.deepEqual(shards.map(shard => shard.method + " " + shard.path), Array(SHARD_REQUESTS).fill("DELETE /window"), label);
          assert.deepEqual(new Set(shards.map(shard => shard.name)).size, SHARD_REQUESTS, `${label} shards`);
          assert.ok(shards.every(shard => shard.name.startsWith(`rar5-pages-${scope}-`)), `${label} namespace`);
        }
        const inspected = await (await post("/inspect", job, scope)).json();
        assert.deepEqual(inspected, { keys: 0, tables: 0, alarm: null }, `${label} runner storage`);
        return { requests: 1 + shards.length, gets: gets.length };
      };
      try {
        const first = await cleanup({ local: spec.local, failGet: spec.failGet }, "first");
        const repeat = spec.repeat && await cleanup({ local: false, ...spec.repeat }, "repeat");
        const line = { mode, case: name, first, ...(repeat && { repeat }) };
        summary.push(line);
        console.log(JSON.stringify(line));
      } finally {
        await staging.delete(stateKey);
      }
    }
    return summary;
  } finally {
    await mf.dispose();
  }
}

await assertRar5CleanupFanout(process.argv[2], process.env.RAR5_CLEANUP_MODE ?? "candidate", process.env.RAR5_CLEANUP_BUILD);
