import assert from "node:assert/strict";

// Generate a separate entry next to a Control build with node orphan-delete.mjs --entry.
// Bind a fresh migrated D1 database, STAGING bucket, SQLite QUEUE Durable Object,
// and dedicated FIXTURE_KEY and CONFIG_KEY secrets. Deploy both arms on workers.dev
// with previews and routes disabled. Run with FIXTURE_KEY in the environment:
//   node orphan-delete.mjs <baseline-origin> <candidate-origin>
const samples = 20;
const delay = 100;
const operations = ["head", "artifacts", "grabs"];
const ids = Array.from({ length: 9 }, (_, i) => "job-" + String(i).padStart(22, "0"));
const [first, paged, missing, , owned] = ids;
const selected = ids.slice(0, 8);
const index = id => "_indexes/" + id + ".nzb";
const artifacts = id => "_staging/" + id + "-";
const grabs = id => "_indexes/grab/" + id + "/";
const fixtureKeys = ids.flatMap(id => id === missing ? [] : [
  index(id),
  ...Array.from({ length: id === paged ? 49 : 1 }, (_, part) =>
    artifacts(id) + String(part).padStart(2, "0")),
  grabs(id) + "0.nzb",
]);
const remaining = fixtureKeys.filter(key =>
  key === artifacts(paged) + "48" ||
  [owned, ids[8]].some(id => key === index(id) ||
    key.startsWith(artifacts(id)) || key.startsWith(grabs(id))),
).sort();

function fixtureEntry(Control, RustQueue, DurableObject) {
  function binding(target, overrides) {
    return new Proxy(target, {
      get(source, property) {
        if (Object.hasOwn(overrides, property)) return overrides[property];
        const value = Reflect.get(source, property, source);
        return typeof value === "function" && property !== "constructor"
          ? value.bind(source)
          : value;
      },
    });
  }

  class QueueCoordinator extends DurableObject {
    // Only the explicit reconciliation command should touch fixture data.
    async alarm() {}

    async fetch(request) {
      const bucket = this.env.STAGING;
      const database = this.env.DB;
      const fail = request.headers.get("x-fail-read");
      const events = [];
      const times = {};
      let active = 0;
      let peak = 0;
      const read = async (id, name, operation) => {
        events.push([name, id]);
        const time = times[id] ??= { start: Date.now(), end: 0 };
        peak = Math.max(peak, ++active);
        try {
          await new Promise(resolve => setTimeout(resolve, delay));
          if (id === first && fail === name) throw new Error("Injected fixture read failure");
          return await operation();
        } finally {
          time.end = Date.now();
          active--;
        }
      };
      const STAGING = binding(bucket, {
        head: key => read(selected.find(id => index(id) === key), "head", () => bucket.head(key)),
        list: options => {
          const fragments = options.prefix.startsWith("_indexes/grab/");
          const prefix = fragments ? grabs : artifacts;
          const name = fragments ? "grabs" : "artifacts";
          return read(selected.find(id => prefix(id) === options.prefix), name, () => bucket.list(options));
        },
        delete: keys => {
          if (active) throw new Error("Attempted deletion before metadata settled");
          events.push(["delete", selected.find(id => keys.includes(index(id)))]);
          return bucket.delete(keys);
        },
      });
      const DB = binding(database, {
        prepare(query) {
          const statement = database.prepare(query);
          if (query !== "SELECT * FROM jobs WHERE id = ?") return statement;
          return binding(statement, {
            bind(id) {
              const bound = statement.bind(id);
              return binding(bound, {
                async first(column) {
                  const job = column == null ? await bound.first() : await bound.first(column);
                  events.push(["owner", id]);
                  return job;
                },
              });
            },
          });
        },
      });
      const coordinator = new RustQueue(this.ctx, { ...this.env, DB, STAGING });
      const response = await coordinator.fetch(request);
      const metadataMs = Object.values(times).reduce((sum, { start, end }) => sum + end - start, 0);
      const headers = new Headers(response.headers);
      headers.set("x-fixture-trace", JSON.stringify({ events, metadataMs, peak, active }));
      return new Response(response.body, { status: response.status, headers });
    }
  }

  return {
    QueueCoordinator,
    async fetch(request, env, ctx) {
      if (!env.FIXTURE_KEY || request.headers.get("x-api-key") !== env.FIXTURE_KEY) {
        return new Response(null, { status: 401 });
      }
      const fail = new URL(request.url).searchParams.get("fail") ?? "";
      if (request.method !== "POST" || (fail && !operations.includes(fail))) {
        return new Response(null, { status: 400 });
      }

      const bucket = env.STAGING;
      if ((await bucket.list({ limit: 1 })).objects.length) {
        return new Response("Fixture requires an empty bucket", { status: 409 });
      }
      await env.DB.prepare("INSERT OR IGNORE INTO jobs (id, name, category, priority, bytes, state) " +
        "VALUES (?, 'fixture', 'default', 0, 0, 'queued')").bind(owned).run();
      try {
        for (let offset = 0; offset < fixtureKeys.length; offset += 6) {
          await Promise.all(fixtureKeys.slice(offset, offset + 6).map(key => bucket.put(key, "fixture")));
        }

        let trace;
        const QUEUE = binding(env.QUEUE, {
          getByName(name) {
            const stub = env.QUEUE.getByName(name);
            return {
              async fetch(command) {
                const headers = new Headers(command.headers);
                headers.set("x-fail-read", fail);
                const response = await stub.fetch(new Request(command, { headers }));
                trace = JSON.parse(response.headers.get("x-fixture-trace"));
                return response;
              },
            };
          },
        });
        // The outer fixture key authenticates the request. Use the existing
        // loopback development mode to call the real authenticated API route.
        const control = new Control(ctx, {
          ...env, QUEUE, API_KEY: env.FIXTURE_KEY, CF_ACCESS_DEV_BYPASS: "true",
        });
        const url = new URL("http://localhost/api");
        url.search = new URLSearchParams({
          mode: "status", name: "delete_all_orphan", value: selected.slice().reverse().join(","),
        });
        const response = await control.fetch(new Request(url, { method: "POST", headers: request.headers }));
        const after = await bucket.list();
        return Response.json({
          status: response.status,
          body: await response.json(),
          trace,
          keys: after.objects.map(object => object.key).sort(),
        });
      } finally {
        await bucket.delete(fixtureKeys);
      }
    },
  };
}

function emitEntry() {
  const values = { delay, operations, first, owned, selected, fixtureKeys };
  for (const [name, value] of Object.entries(values)) {
    console.log("const " + name + " = " + JSON.stringify(value) + ";");
  }
  for (const [name, fn] of Object.entries({ index, artifacts, grabs, fixtureEntry })) {
    console.log("const " + name + " = " + fn.toString() + ";");
  }
  console.log('import { DurableObject } from "cloudflare:workers";');
  console.log('import Control, { QueueCoordinator as RustQueue } from "./build/index.js";');
  console.log("const fixture = fixtureEntry(Control, RustQueue, DurableObject);");
  console.log("export const QueueCoordinator = fixture.QueueCoordinator;");
  console.log("export default { fetch: fixture.fetch };");
}

function assertSuccess(result, expectedPeak) {
  const states = ["deleted", "more", "missing", "deleted", "owned", "deleted", "deleted", "deleted"];
  assert.equal(result.status, 200);
  assert.deepEqual(result.body, { status: true, results: selected.map((id, i) => ({ id, state: states[i] })) });
  assert.deepEqual(result.keys, remaining);
  assert.equal(result.trace.peak, expectedPeak);
  assert.equal(result.trace.active, 0);
  const events = result.trace.events.slice();
  for (const id of selected) {
    assert.deepEqual(events.shift(), ["owner", id]);
    if (id === owned) continue;
    const reads = events.splice(0, 3);
    assert.ok(reads.every(([, readId]) => readId === id), "Reads stay within one selected ID");
    assert.deepEqual(reads.map(([name]) => name).sort(), operations.slice().sort());
    if (id !== missing) assert.deepEqual(events.shift(), ["delete", id]);
  }
  assert.deepEqual(events, []);
  return result.trace.metadataMs;
}

function assertFailed(result, fail, expectedPeak) {
  assert.equal(result.status, 503);
  assert.equal(result.body.status, false);
  assert.equal(result.body.error, "Request could not be processed");
  assert.deepEqual(result.keys, fixtureKeys.slice().sort());
  assert.equal(result.trace.active, 0);
  assert.equal(result.trace.peak, expectedPeak);
  const [owner, ...reads] = result.trace.events;
  assert.deepEqual(owner, ["owner", first]);
  assert.ok(reads.every(([, id]) => id === first));
  const baselineReads = operations.slice(0, operations.indexOf(fail) + 1);
  assert.deepEqual(reads.map(([name]) => name).sort(),
    (expectedPeak === 1 ? baselineReads : operations).slice().sort());
}

function endpoint(raw, local) {
  const url = new URL(raw);
  assert.equal(url.href, url.origin + "/");
  if (local) {
    assert.equal(url.protocol, "http:");
    assert.equal(url.hostname, "127.0.0.1");
  } else {
    assert.equal(url.protocol, "https:");
    assert.match(url.hostname, /^ts-[a-z0-9-]+\.[a-z0-9-]+\.workers\.dev$/);
    assert.equal(url.port, "");
  }
  return url;
}

function median(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  return (sorted[samples / 2 - 1] + sorted[samples / 2]) / 2;
}

async function run(args) {
  const local = args[0] === "--local";
  if (local) args.shift();
  assert.equal(args.length, 2, "Supply baseline and candidate origins");
  const arms = args.map(raw => endpoint(raw, local));
  assert.notEqual(arms[0].origin, arms[1].origin);
  const key = process.env.FIXTURE_KEY;
  assert.ok(key?.length >= 32, "Supply a dedicated FIXTURE_KEY");
  const probe = async (arm, fail = "") => {
    const url = new URL(arms[arm]);
    if (fail) url.searchParams.set("fail", fail);
    const response = await fetch(url, {
      method: "POST", headers: { "x-api-key": key }, redirect: "error", signal: AbortSignal.timeout(60_000),
    });
    assert.equal(response.status, 200, await response.clone().text());
    return response.json();
  };

  for (const arm of [0, 1]) {
    const response = await fetch(arms[arm], { method: "POST", redirect: "error" });
    assert.equal(response.status, 401);
  }
  const times = [[], []];
  for (let pair = 0; pair < samples; pair++) {
    for (const arm of pair % 2 ? [1, 0] : [0, 1]) {
      times[arm].push(assertSuccess(await probe(arm), arm === 0 ? 1 : 3));
    }
  }
  for (const [arm, peak] of [[0, 1], [1, 3]]) {
    for (const fail of operations) assertFailed(await probe(arm, fail), fail, peak);
  }
  const [baselineMedianMs, candidateMedianMs] = times.map(median);
  const reduction = (baselineMedianMs - candidateMedianMs) / baselineMedianMs;
  console.log(JSON.stringify({
    samples, injectedMs: delay, baselineMedianMs, candidateMedianMs, reduction,
    baselineMaxInFlight: 1, candidateMaxInFlight: 3, failures: operations, times,
  }, null, 2));
  assert.ok(reduction >= 0.4, "Expected at least 40% lower median metadata wall time");
}

if (process.argv[2] === "--entry") emitEntry();
else await run(process.argv.slice(2));
