// Run after building the PAR2 Worker: node workers/par2-repair/tests/analytics.mjs <wrangler-bin>
import assert from "node:assert/strict";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(process.argv[2]))("miniflare");
const root = new URL("../", import.meta.url);
const pathFor = (file) => fileURLToPath(new URL(file, root));
const buildModule = async (type, file) => ({
  type, path: pathFor(file), contents: await readFile(pathFor(file)),
});

const runtime = new Miniflare(convertV4MiniflareOptions({
  handleStructuredLogs() {},
  compatibilityDate: "2026-04-01",
  modulesRoot: fileURLToPath(root),
  modules: [{
    type: "ESModule", path: pathFor("analytics-fixture.mjs"), contents: `
      import Repair from "./build/index.js";
      export default { async fetch(request, env, ctx) {
        const mode = request.headers.get("x-fixture-mode");
        const points = [];
        const METRICS = mode === "no-metrics" ? undefined : { writeDataPoint(point) {
          points.push(point);
          if (mode === "write-fails") throw new Error("fixture write failed");
        } };
        const STAGING = mode === "no-staging" ? undefined : env.STAGING;
        const response = await new Repair(ctx, { METRICS, STAGING }).fetch(request);
        await response.arrayBuffer();
        return Response.json(points, { status: response.status });
      } };
    `,
  },
  await buildModule("ESModule", "build/index.js"),
  await buildModule("CompiledWasm", "build/index_bg.wasm")],
  r2Buckets: { STAGING: "analytics-staging" },
}));

try {
  const stripe = JSON.stringify({ length: 2, outputs: 1, terms: [] });
  for (const [path, body, mode, route, status] of [
    ["/stripe", stripe, "", "/stripe", 200],
    ["/verify?token=fixture-only", "opaque payload", "", "/verify", 400],
    ["/opaque-job-id", "opaque payload", "", "unknown", 404],
    ["/part", "invalid part", "no-staging", "/part", 500],
    ["/publish", "invalid part", "write-fails", "/publish", 400],
    ["/stripe", stripe, "no-metrics", "/stripe", 200],
  ]) {
    const response = await runtime.dispatchFetch(`https://fixture.internal${path}`, {
      method: "POST", body, headers: { "x-fixture-mode": mode },
    });
    assert.equal(response.status, status);
    const expected = [];
    if (mode !== "no-metrics") {
      expected.push({ indexes: [route], blobs: ["par2_request", route], doubles: [status] });
      if (status >= 400) {
        expected.push({ indexes: ["par2"], blobs: ["worker_error", "par2"], doubles: [status] });
      }
    }
    assert.deepEqual(await response.json(), expected);
  }
  console.log("PAR2 HTTP responses emit bounded counts by route and preserve failure counters");
} finally {
  await runtime.dispose();
}
