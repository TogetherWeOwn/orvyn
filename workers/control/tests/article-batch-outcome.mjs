// Build the Articles Worker with GITHUB_SHA set to the revision under test.
// prepare DIR writes an isolated Worker entry, a sealed D1 seed and fixture secrets.
// probe URL DIR checks HTTP envelopes. verify TAIL_JSON DIR SHA [BUILD_SHA] checks Workers logs.
// probe-counts URL DIR checks HTTP statuses. On a fresh Analytics Engine dataset,
// run the operations guide's weighted query and its equivalent for worker_error,
// then pass both JSON results to verify-counts COUNTS_JSON FAILURES_JSON.
import assert from "node:assert/strict";
import { createCipheriv, createHash, randomBytes } from "node:crypto";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { crc32 } from "node:zlib";

const [command, ...args] = process.argv.slice(2);
const root = new URL("../", import.meta.url);
const definitions = {
  missing: ["missing", "missing"],
  protocol: ["protocol", "missing"],
  corrupt: ["corrupt", "corrupt"],
  mixed: ["clean", "missing", "corrupt", "protocol"],
  clean: ["clean"],
};

// Stand-in for cloudflare:sockets at the fixture origin. The production NNTP
// client still parses and pipelines the replies through the real Wasm module.
function fixtureSocket(origin) {
  return function connect(address, options) {
    if (address.hostname !== origin.host || address.port !== 563 || options.secureTransport !== "on") {
      throw new Error("Unexpected fixture socket");
    }
    const encoder = new TextEncoder();
    const decoder = new TextDecoder();
    let input = "";
    let authenticated = false;
    let stream;
    const send = (payload) => stream.enqueue(typeof payload === "string" ? encoder.encode(payload) : Uint8Array.from(payload));
    const readable = new ReadableStream({
      type: "bytes",
      start(controller) {
        stream = controller;
        send("201 fixture greeting\r\n");
      },
    });
    const writable = new WritableStream({
      write(chunk) {
        input += decoder.decode(chunk, { stream: true });
        let end;
        while ((end = input.indexOf("\r\n")) !== -1) {
          const line = input.slice(0, end);
          input = input.slice(end + 2);
          if (line === "MODE READER") send("201 reader mode\r\n");
          else if (line === `AUTHINFO USER ${origin.username}`) send("381 send password\r\n");
          else if (line === `AUTHINFO PASS ${origin.password}`) {
            authenticated = true;
            send("281 authenticated\r\n");
          } else if (authenticated && line === "QUIT") send("205 closing\r\n");
          else if (authenticated && /^(BODY|STAT) /.test(line)) {
            const [verb, id] = line.split(" ");
            switch (origin.ids[id]) {
              case "hold": break; // Hold the only connection until a disconnect command.
              case "missing": send("430 missing\r\n"); break;
              case "protocol": send("300 unexpected reply\r\n"); break;
              case "clean":
              case "corrupt":
                send(`${verb === "STAT" ? 223 : 222} 0 ${id}\r\n`);
                if (verb === "BODY") {
                  send(origin.bodies[origin.ids[id]]);
                  send(".\r\n");
                }
                break;
              default: send("500 unknown fixture\r\n");
            }
          } else send("481 authentication rejected\r\n");
        }
      },
    });
    return { readable, writable, opened: Promise.resolve({}), close: async () => {} };
  };
}

const hex = () => randomBytes(10).toString("hex");
async function prepare(directory) {
  await mkdir(join(directory, "articles-build"), { recursive: true });
  const key = randomBytes(32);
  const gate = hex();
  const clean = `fixture-content-${hex()}`;
  const filename = `fixture-file-${hex()}.bin`;
  const encoded = Buffer.from([...Buffer.from(clean)].map((byte) => byte + 42));
  const body = (checksum) => Buffer.concat([
    Buffer.from(`=ybegin line=128 size=${clean.length} name=${filename}\r\n`), encoded,
    Buffer.from(`\r\n=yend size=${clean.length} crc32=${checksum}\r\n`),
  ]);
  const origin = {
    host: `fixture-origin-${hex()}.invalid`, username: `fixture-user-${hex()}`, password: `fixture-password-${hex()}`,
    ids: Object.fromEntries(["missing", "protocol", "corrupt", "clean", "hold"].map((kind) => [`<${hex()}@fixture.invalid>`, kind])),
    bodies: { clean: [...body(crc32(clean).toString(16).padStart(8, "0"))], corrupt: [...body("00000000")] },
  };
  const id = Object.fromEntries(Object.entries(origin.ids).map(([id, kind]) => [kind, id]));
  const job = { decoded: hex(), raw: hex() };
  const server = {
    host: origin.host, port: 563, connections: 1, login: { username: origin.username, password: origin.password },
    transport: { mode: "direct_tls" }, policy: { pipeline_depth: 4, disable_penalties: true },
  };
  const quotaHost = `fixture-quota-${hex()}.invalid`;
  const settings = { servers: [server, {
    ...server, host: quotaHost, policy: { quota_bytes: 1, quota_starting_bytes: 1 },
  }] };
  function seal(direct_decode) {
    const nonce = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", key, nonce);
    return Buffer.concat([nonce, cipher.update(JSON.stringify({ ...settings, download: { direct_decode } })),
      cipher.final(), cipher.getAuthTag()]).toString("base64");
  }
  await writeFile(join(directory, "seed.sql"), `INSERT INTO configuration VALUES (1, '${seal(true)}');
INSERT INTO jobs (id, name, category, priority, bytes, snapshot) VALUES
('${job.decoded}', 'fixture', 'default', 0, 0, '${seal(true)}'),
('${job.raw}', 'fixture', 'default', 0, 0, '${seal(false)}');\n`);
  await writeFile(join(directory, "secrets.json"), JSON.stringify({ CONFIG_KEY: key.toString("base64"), FIXTURE_KEY: gate }), { mode: 0o600 });
  const bundle = new URL("articles-build/", root);
  const glue = await readFile(new URL("index.js", bundle), "utf8");
  assert.ok(glue.includes("cloudflare:sockets"), "socket import missing from generated glue");
  await writeFile(join(directory, "articles-build/index.js"), glue.replaceAll("cloudflare:sockets", "../socket.mjs"));
  await copyFile(new URL("index_bg.wasm", bundle), join(directory, "articles-build/index_bg.wasm"));
  await copyFile(new URL("articles.mjs", root), join(directory, "articles.mjs"));
  await writeFile(join(directory, "socket.mjs"), `export const connect = (${fixtureSocket})(${JSON.stringify(origin)});\n`);
  await writeFile(join(directory, "entry.mjs"), `import articles from "./articles.mjs";
export { ProviderConnections } from "./articles.mjs";
export default {
  fetch(request, env) {
    if (!env.FIXTURE_KEY || request.headers.get("x-fixture-key") !== env.FIXTURE_KEY) {
      return new Response(null, { status: 401 });
    }
    const url = new URL(request.url);
    if (url.pathname.startsWith("/direct/")) {
      url.pathname = url.pathname.slice("/direct".length);
      return env.PROVIDERS.getByName("direct-fixture").fetch(new Request(url, request));
    }
    return articles.fetch(request, env);
  },
};\n`);
  const canaries = [gate, key.toString("base64"), origin.host, quotaHost, origin.username, origin.password, filename, clean,
    encoded.toString("latin1"), encoded.toString("base64"), ...Object.keys(origin.ids).map((id) => id.slice(1, -1))];
  await writeFile(join(directory, "fixtures.json"), JSON.stringify({ gate, id, job, origin, filename, clean, canaries }), { mode: 0o600 });
}

async function probe(url, directory) {
  const { gate, id, job, origin, filename, clean } = JSON.parse(await readFile(join(directory, "fixtures.json")));
  const expected = [];
  assert.equal((await fetch(`${url}/articles`, { method: "POST" })).status, 401);
  for (const [mode, fixtures] of Object.entries({ decoded: definitions, raw: { mixed: definitions.mixed }, stat: definitions })) {
    const jobId = mode === "decoded" ? job.decoded : job.raw;
    const jobRef = `j-${createHash("sha256").update(`${jobId}\0job`).digest("hex").slice(0, 20)}`;
    for (const [label, kinds] of Object.entries(fixtures)) {
      const ref = `r-${hex()}`;
      const stat = mode === "stat";
      const raw = mode !== "decoded";
      const response = await fetch(`${url}/articles`, {
        method: "POST", redirect: "error",
        headers: { "x-fixture-key": gate, "x-request-id": ref, "x-job-reference": jobRef },
        body: JSON.stringify({ job: jobId, server: 0, ids: kinds.map((kind) => id[kind]), stat, return_counters: true }),
      });
      assert.equal(response.status, 200, `${mode}/${label} HTTP status`);
      assert.equal(response.headers.get("x-request-id"), ref);
      assert.equal(response.headers.get("x-raw-articles"), raw ? "1" : null);
      const bytes = Buffer.from(await response.arrayBuffer());
      const length = bytes.readUInt32LE();
      const metadata = JSON.parse(bytes.subarray(4, 4 + length));
      const { batch = metadata, counters } = metadata;
      const good = kinds.flatMap((kind, index) => kind === "clean" || kind === "corrupt" ? [index] : []);
      const protocol = kinds.indexOf("protocol");
      const errors = protocol < 0 ? [] : kinds.slice(protocol).map((_, index) => protocol + index);
      const missing = kinds.slice(0, protocol < 0 ? kinds.length : protocol).filter((kind) => kind === "missing").length;
      const rejected = mode === "decoded" ? kinds.filter((kind) => kind === "corrupt").length : 0;
      const frames = stat ? [] : good.map((i) => Buffer.from(origin.bodies[kinds[i]]));
      const wire = frames.reduce((sum, frame) => sum + frame.length, 0);
      assert.equal(typeof batch.wire_ms, "number");
      assert.deepEqual({ ...batch, wire_ms: 0 }, {
        articles: kinds.map((kind) => {
          if (stat || !Object.hasOwn(origin.bodies, kind)) return null;
          if (raw) return origin.bodies[kind].length;
          return kind === "clean" ? { name: filename, offset: 0, size: clean.length, bytes: clean.length } : null;
        }),
        wire_bytes: wire, wire_ms: 0, errors, blocked: false, unavailable: protocol >= 0,
        ...(stat && good.length ? { present: good } : {}),
        ...(!raw ? { counters: { bytes: wire, articles_ok: good.length - rejected, articles_missing: missing, errors: Number(protocol >= 0) + rejected } } : {}),
      });
      if (raw) assert.deepEqual(counters, { bytes: wire, articles_ok: 0, articles_missing: missing, errors: Number(protocol >= 0) });
      assert.ok(bytes.subarray(4 + length).equals(raw ? Buffer.concat(frames) : Buffer.from(good.length > rejected ? clean : "")), `${mode}/${label} frames`);
      const outcome = mode === "raw" || (!missing && !errors.length && !rejected) ? null
        : { missing, provider_errors: errors.length, rejected_yenc: rejected };
      expected.push({ ref, jobRef, outcome, mode, label });
    }
  }
  await writeFile(join(directory, "expected.json"), JSON.stringify(expected));
  console.log(`Verified ${expected.length} raw and decoded response envelopes`);
}

async function verify(path, directory, commit, buildCommit = commit) {
  assert.match(commit, /^[a-f0-9]{40}$/);
  const expected = JSON.parse(await readFile(join(directory, "expected.json")));
  const { canaries } = JSON.parse(await readFile(join(directory, "fixtures.json")));
  const records = (await readFile(path, "utf8")).trim().split(/\n(?=\{)/).map((line) => JSON.parse(line));
  const events = records.flatMap(({ logs }) => logs.flatMap(({ message }) => message));
  assert.ok(!canaries.some((canary) => JSON.stringify(events).includes(canary)), "fixture data appeared in logs");
  assert.ok(records.every(({ exceptions }) => !exceptions.length), "unexpected Worker exception");
  const outcomes = events.filter((event) => event?.error_class === "article_batch_outcome");
  assert.equal(outcomes.length, expected.filter(({ outcome }) => outcome).length);
  for (const { ref, jobRef, mode, label, outcome } of expected) {
    const correlated = events.filter((event) => event?.ref === ref);
    for (const service of ["articles", "provider_connections"]) {
      assert.ok(correlated.some((event) => event.service === service && event.job_ref === jobRef &&
        event.commit === buildCommit && event.status === 200 && event.error_class === null), `${mode}/${label} terminal ${service}`);
    }
    const seen = outcomes.filter((event) => event.ref === ref);
    assert.equal(seen.length, Number(!!outcome), `${mode}/${label} outcome cardinality`);
    if (!outcome) continue;
    const { duration_ms, version, ...event } = seen[0];
    assert.equal(typeof duration_ms, "number");
    assert.equal(typeof version, "string");
    assert.deepEqual(event, { ref, job_ref: jobRef, service: "provider_connections", route: "/articles",
      commit, status: 200, error_class: "article_batch_outcome", article_batch: outcome });
  }
  console.log(`Verified ${outcomes.length} bounded, correlated outcomes and zero fixture data in logs for ${commit}`);
}

async function probeCounts(url, directory) {
  const { gate, id, job, origin } = JSON.parse(await readFile(join(directory, "fixtures.json")));
  const post = async (path, body) => {
    const response = await fetch(`${url}${path}`, {
      method: "POST", redirect: "error", signal: AbortSignal.timeout(45_000),
      headers: { "x-fixture-key": gate }, body: JSON.stringify(body),
    });
    await response.arrayBuffer();
    return response.status;
  };
  const batch = (kind, server = 0) => post("/articles", { job: job.decoded, server, ids: [id[kind]] });
  const manage = (action, fields) => post("/provider", { host: origin.host, port: 563, action, ...fields });
  assert.equal(await batch("clean"), 200);
  assert.equal(await batch("clean", 1), 423);
  assert.equal(await manage("block", { seconds: 60 }), 200);
  assert.equal(await batch("clean"), 503);
  assert.equal(await manage("unblock"), 200);
  const held = [batch("hold"), batch("hold")];
  const capacity = await Promise.race(held);
  assert.equal(await manage("disconnect"), 200);
  assert.equal(capacity, 429);
  assert.deepEqual((await Promise.all(held)).sort(), [409, 429]);
  assert.equal(await post(`/direct/${origin.host}`, {}), 404);
  assert.equal(await post("/direct/articles", {}), 500);
  assert.equal(await post("/articles", {}), 502); // The outer handler's legacy failure point.
  console.log("Verified provider and service HTTP responses");
}

async function verifyCounts(path, failuresPath) {
  const rows = async (file) => {
    const { data } = JSON.parse(await readFile(file, "utf8"));
    // The SQL API serializes UInt64 totals as JSON strings.
    return data.map((row) => ({
      ...row, requests: typeof row.requests === "string" ? Number(row.requests) : row.requests,
    }));
  };
  assert.deepEqual(await rows(path), [
    { operation: "/articles", status: 200, requests: 1 },
    { operation: "/articles", status: 409, requests: 1 },
    { operation: "/articles", status: 423, requests: 1 },
    { operation: "/articles", status: 429, requests: 1 },
    { operation: "/articles", status: 500, requests: 1 },
    { operation: "/articles", status: 503, requests: 1 },
    { operation: "/provider", status: 200, requests: 3 },
    { operation: "unknown", status: 404, requests: 1 },
  ]);
  assert.deepEqual(await rows(failuresPath), [{ operation: "articles", status: 502, requests: 1 }]);
  console.log("Verified weighted ProviderConnections counts and legacy failure counts");
}

await { prepare, probe, verify, "probe-counts": probeCounts, "verify-counts": verifyCounts }[command](...args);
