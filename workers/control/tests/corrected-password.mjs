import assert from "node:assert/strict";
import { createCipheriv, randomBytes } from "node:crypto";
import { readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { crc32 } from "node:zlib";
import { readArticleCount } from "./article-batch-response.mjs";
import { migrate } from "./migrations.mjs";

const root = new URL("../", import.meta.url);
const configKey = randomBytes(32);

function seal(settings) {
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", configKey, nonce);
  return Buffer.concat([nonce, cipher.update(JSON.stringify(settings)), cipher.final(), cipher.getAuthTag()])
    .toString("base64");
}

/// Saves the right password after the provider refused a wrong one for the same username. The
/// wrong one stays on its cooldown, and the right one is used at once.
export async function assertCorrectedPassword(wrangler) {
  const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(wrangler))("miniflare");
  const modules = await Promise.all([
    ["ESModule", "tests/article-batches-fixture.mjs"],
    ["ESModule", "articles-build/index.js"],
    ["CompiledWasm", "articles-build/index_bg.wasm"],
  ].map(async ([type, path]) => ({
    type, path: fileURLToPath(new URL(path, root)), contents: await readFile(new URL(path, root)),
  })));
  const contents = modules[1].contents.toString();
  modules[1].contents = contents.replace('"cloudflare:sockets"', '"../tests/article-batches-fixture.mjs"');
  assert.notEqual(modules[1].contents, contents, "the fixture replaces the provider's sockets");

  let logins = 0;
  let refuse;
  const mf = new Miniflare(convertV4MiniflareOptions({
    handleStructuredLogs() {},
    workers: [{
      name: "corrected-password", compatibilityDate: "2026-04-01", modules,
      bindings: { CONFIG_KEY: configKey.toString("base64"), BYOB_READS: "1" },
      d1Databases: { DB: "corrected-password" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
      async outboundService(request) {
        const event = new URL(request.url).hostname.split(".")[0];
        const { id } = await request.json();
        if (event === "news") {
          const crc = crc32(Buffer.from("abc")).toString(16).padStart(8, "0");
          return new Response(Buffer.from(`222 0 ${id}\r\n=ybegin line=128 size=3 name=a.txt\r\n\x8b\x8c\x8d\r\n=yend size=3 crc32=${crc}\r\n.\r\n`, "latin1"));
        }
        if (event !== "login") return new Response(null, { status: 204 });
        logins += 1;
        return new Response(refuse ? "481 login refused" : "");
      },
    }],
  }));
  try {
    const db = await mf.getD1Database("DB");
    await migrate(db, wrangler);
    const articles = await mf.getWorker("corrected-password");
    const providers = await mf.getDurableObjectNamespace("PROVIDERS");
    await db.batch([
      db.prepare("INSERT INTO configuration (id, sealed) VALUES (1, '')"),
      db.prepare("INSERT INTO jobs (id, name, category, priority, bytes) VALUES ('a', 'a', 'fixture', 0, 3)"),
    ]);
    /// Saves this password, and starts the job again with it as a retry does.
    const save = async (host, password) => {
      refuse = password !== "right";
      const sealed = seal({ servers: [{
        host, port: 563, connections: 4, login: { username: "user", password }, transport: { mode: "direct_tls" },
      }] });
      await db.batch([
        db.prepare("UPDATE configuration SET sealed = ? WHERE id = 1").bind(sealed),
        db.prepare("UPDATE jobs SET state = 'active', running = 1, started = 1, snapshot = ? WHERE id = 'a'").bind(sealed),
      ]);
    };
    /// The status, the articles read or the message, and the logins it took.
    const counted = async (request) => {
      const before = logins;
      const response = await request;
      const reply = Buffer.from(await response.arrayBuffer());
      const read = () => readArticleCount(response, reply);
      const json = response.headers.get("content-type")?.includes("json") && JSON.parse(reply);
      return [response.status, json ? json.error ?? json.status : response.status === 200 && read(), logins - before];
    };
    const batch = (route, host) => counted(providers.get(providers.idFromName(route === "lane" ? `${host}#1` : host))
      .fetch(`https://provider.internal/${route}`, {
        method: "POST",
        body: JSON.stringify({ job: "a", server: 0, ids: ["<a>"], ...(route === "lane" && { shard: 1, shards: 2, lanes: 2 }) }),
      }));
    const test = (host) => counted(articles.fetch("https://articles.internal/provider", {
      method: "POST", body: JSON.stringify({ host, port: 563, action: "test" }),
    }));

    for (const [name, ask, refused, cooling, accepted] of [
      ["original", (host) => batch("original", host), [200, 0, 1], [503, false, 0], [200, 1, 1]],
      ["lane", (host) => batch("lane", host), [200, 0, 1], [503, false, 0], [200, 1, 1]],
      ["test", test, [502, "Provider rejected the saved credentials", 1], [409, "Provider is cooling down", 0], [200, true, 1]],
    ]) {
      const host = `${name}.example.net`;
      await save(host, "wrong");
      assert.deepEqual(await ask(host), refused, `${name}: the provider refuses the wrong password`);
      assert.deepEqual(await ask(host), cooling, `${name}: the wrong password is not tried again`);
      await save(host, "right");
      assert.deepEqual(await ask(host), accepted, `${name}: the corrected password is used at once`);
      await save(host, "wrong");
      // A lane may still hold the connections it was granted, so ask the object that owns them.
      assert.deepEqual(await batch("original", host), [503, false, 0], `${name}: the wrong password still cools down`);
    }
    process.stdout.write("A corrected password is used while the wrong one cools down\n");
  } finally {
    await mf.dispose();
  }
}
