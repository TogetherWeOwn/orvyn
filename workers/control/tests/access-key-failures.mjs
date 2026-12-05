import assert from "node:assert/strict";
import { generateKeyPairSync, sign } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(process.argv[2]))("miniflare");
const build = new URL("../build/", import.meta.url);
const issuer = "https://key-failure-fixture.cloudflareaccess.com";
const kid = "fixture-private-key-id";
const unknownKid = "fixture-unknown-key-id";
const audience = "access-key-fixture";
const failureClass = "access_signing_keys_failed";
const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
const jwks = { keys: [{ ...publicKey.export({ format: "jwk" }), kid }] };
const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64url");
const assertion = (kid) => {
  const message = `${encode({ alg: "RS256", kid })}.${encode({
    iss: issuer, aud: audience, exp: Math.floor(Date.now() / 1000) + 600,
  })}`;
  return `${message}.${sign("RSA-SHA256", Buffer.from(message), privateKey).toString("base64url")}`;
};
const valid = assertion(kid);
const unknown = assertion(unknownKid);
const [header, claims, signature] = valid.split(".");
const badSignature = `${header}.${claims}.${signature[0] === "A" ? "B" : "A"}${signature.slice(1)}`;
const modules = await Promise.all([["ESModule", "index.js"], ["CompiledWasm", "index_bg.wasm"]]
  .map(async ([type, name]) => ({
    type,
    path: fileURLToPath(new URL(name, build)),
    contents: await readFile(new URL(name, build)),
  })));

const logs = [];
let fetches = 0;
let reply;
const mf = new Miniflare(convertV4MiniflareOptions({
  rootPath: fileURLToPath(build),
  handleStructuredLogs({ message }) {
    logs.push(message);
  },
  workers: [{
    name: "access-key-fixture",
    compatibilityDate: "2026-04-01",
    modules: [{
      type: "ESModule",
      path: fileURLToPath(new URL("fixture.mjs", build)),
      contents: 'export { default } from "./index.js";',
    }, ...modules],
    bindings: { APP_BASE_PATH: "/downloads", CF_ACCESS_TEAM_DOMAIN: issuer, CF_ACCESS_AUD: audience },
    outboundService(request) {
      assert.equal(request.url, `${issuer}/cdn-cgi/access/certs`);
      fetches += 1;
      return reply();
    },
  }],
}));

async function visit(path, token, status, expectFailure = false) {
  const headers = { accept: "text/html" };
  if (token) headers["cf-access-jwt-assertion"] = token;
  const response = await mf.dispatchFetch(`http://localhost${path}`, { headers });
  assert.equal(response.status, status);
  const ref = response.headers.get("x-request-id");
  assert.match(ref, /^r-[\da-f]{20}$/);
  const body = await response.text();
  const correlated = () => logs.filter((line) => line.includes(`ref: '${ref}'`));
  const deadline = Date.now() + 5_000;
  while (!correlated().some((line) => line.includes("result: 'response_ready'")) && Date.now() < deadline) {
    await setTimeout(10);
  }
  const events = correlated();
  assert.equal(events.length, expectFailure ? 3 : 2, `${path} status ${status} log count`);
  assert.match(events[0], /status: 0\b/);
  assert.ok(events.at(-1).includes("result: 'response_ready'"));
  assert.match(events.at(-1), new RegExp(`status: ${status}\\b`));
  if (expectFailure) {
    assert.ok(events[1].includes(`error_class: '${failureClass}'`));
    assert.ok(events[1].includes("service: 'control'"));
  }
  return {
    body: body.replaceAll(ref, "fixture-reference"),
    headers: [...response.headers].filter(([name]) => name !== "x-request-id" && name !== "date"),
  };
}

try {
  const mounts = ["/", "/downloads/"];
  const rejected = await Promise.all(mounts.map((path) => visit(path, null, 401)));
  assert.equal(fetches, 0);
  for (const upstream of [
    () => new Response(issuer, { status: 503 }),
    () => Response.json({ keys: { [kid]: issuer } }),
  ]) {
    reply = upstream;
    const failures = await Promise.all(mounts.map((path) => visit(path, valid, 401, true)));
    assert.deepEqual(failures, rejected);
  }
  assert.equal(fetches, 4, "each failure reaches the key service");

  reply = () => Response.json(jwks);
  assert.deepEqual(await visit("/", unknown, 401), rejected[0]);
  assert.equal(fetches, 5, "a successful lookup can return no matching key");
  for (const [index, path] of mounts.entries()) {
    await visit(path, valid, 200);
    for (const token of [unknown, badSignature, "malformed-assertion"]) {
      assert.deepEqual(await visit(path, token, 401), rejected[index]);
    }
  }
  assert.equal(fetches, 5, "successful lookups and ordinary rejections use the warm cache");
  assert.equal(logs.filter((line) => line.includes(failureClass)).length, 4);
  for (const canary of [issuer, kid, unknownKid, valid, unknown, badSignature]) {
    assert.ok(logs.every((line) => !line.includes(canary)), "Access fixture value entered the logs");
  }
} finally {
  await mf.dispose();
}
