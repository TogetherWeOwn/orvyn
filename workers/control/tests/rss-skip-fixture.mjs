import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { QueueCoordinator as Coordinator } from "../build/index.js";

const origin = "https://index.example.net";
const digest = value => createHash("sha256").update(value).digest("base64url");
const ids = Array.from({ length: 200 }, (_, index) => String(index));

function title(id, path) {
  const prefix = `Fixture ${id} é&" `;
  return path === "/short" ? prefix.trim() : prefix + "\\".repeat(1024 - Buffer.byteLength(prefix));
}

function entry(id, title, path) {
  return `<item><title><![CDATA[${title}]]></title><guid>${id}</guid><enclosure url="/nzb${path}/${id}"/></item>`;
}

export default {
  fetch(request, env) {
    if (request.method !== "POST" || !env.PROOF_KEY
      || request.headers.get("authorization") !== `Bearer ${env.PROOF_KEY}`) {
      return new Response(null, { status: 404 });
    }
    return env.QUEUE.getByName("queue").fetch(request);
  },
};

export class QueueCoordinator {
  constructor(state, env) {
    this.db = env.DB;
    this.configKey = env.CONFIG_KEY;
    this.writes = [];
    this.downloads = 0;
    const fixture = this;
    const db = new Proxy(env.DB, {
      get(target, property) {
        if (property === "prepare") return sql => {
          const prepared = target.prepare(sql);
          if (!sql.includes("INSERT INTO feed_items") || !sql.includes("json_each")) return prepared;
          return {
            bind(...args) {
              const statement = prepared.bind(...args);
              return {
                async run() {
                  const result = await statement.run();
                  fixture.writes.push(Buffer.byteLength(args[1]));
                  return result;
                },
              };
            },
          };
        };
        const value = Reflect.get(target, property, target);
        return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
      },
    });
    const egress = new (class Fetcher {
      send(request) {
        const path = new URL(request.url).pathname;
        if (path === "/mirror") {
          return new Response(`<rss><channel>${entry(ids[1], "Duplicate title", path)}</channel></rss>`);
        }
        if (path === "/short" || path === "/long") {
          const rows = ids.map(id => entry(id, title(id, path), path)).join("");
          return new Response(`<rss><channel>${rows}</channel></rss>`);
        }
        fixture.downloads++;
        return new Response(null, { status: 502 });
      }
    })();
    this.coordinator = new Coordinator(state, { ...env, DB: db, EGRESS: egress });
  }

  // Only the driver advances the queue between checks.
  async alarm() {}

  async configure(path, filters) {
    const feeds = [{
      name: "fixture",
      url: origin + path,
      alternate_urls: path === "/long" ? [origin + "/mirror"] : [],
      filters,
    }];
    const key = await crypto.subtle.importKey("raw", Buffer.from(this.configKey, "base64"),
      "AES-GCM", false, ["encrypt"]);
    const iv = randomBytes(12);
    const config = { feeds, servers: [], destination: { kind: "r2" }, completed_path: "", categories: ["default"] };
    const data = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key,
      new TextEncoder().encode(JSON.stringify(config)));
    const sealed = Buffer.concat([iv, Buffer.from(data)]).toString("base64");
    await this.db.batch([
      this.db.prepare("INSERT OR REPLACE INTO configuration (id, sealed) VALUES (1, ?)").bind(sealed),
      this.db.prepare("UPDATE feed_poll SET next_poll = 0 WHERE id = 1"),
    ]);
  }

  async poll(path, outcome, preserved, earlier) {
    this.writes.length = 0;
    const response = await this.coordinator.alarm();
    assert.equal(await response.text(), "ok");
    const feed = digest(origin + path);
    const { results } = await this.db.prepare(
      "SELECT item, title, outcome, retry_after, seen > ? AS refreshed FROM feed_items WHERE feed = ? ORDER BY item",
    ).bind(earlier, feed).all();
    const expected = ids.map(id => ({
      item: digest(id), title: title(id, path), outcome, retry_after: -1, refreshed: 1,
      ...preserved[id],
    })).sort((a, b) => a.item < b.item ? -1 : 1);
    assert.equal(results.length, expected.length);
    for (const [index, row] of results.entries()) assert.deepEqual(row, expected[index], row.item);
    return { writes: [...this.writes], rows: results.length, digest: digest(JSON.stringify(results)) };
  }

  async fetch() {
    this.downloads = 0;
    const earlier = Math.floor(Date.now() / 1000) - 120;
    const preserved = {
      0: { title: "Terminal title", outcome: "queued_manually", retry_after: 0, refreshed: 0 },
      199: { title: "Reserved title", outcome: "fetch_failed", retry_after: 4102444800, refreshed: 0 },
    };
    await this.db.prepare("DELETE FROM feed_items").run();
    await this.configure("/short", []);
    const short = await this.poll("/short", "no_accept_rule", {}, earlier);

    const insert = this.db.prepare(
      "INSERT INTO feed_items (feed, item, seen, title, outcome, retry_after) VALUES (?, ?, ?, ?, ?, ?)",
    );
    const feed = digest(origin + "/long");
    await this.db.batch(Object.entries(preserved).map(([id, row]) =>
      insert.bind(feed, digest(id), earlier, row.title, row.outcome, row.retry_after)));
    await this.configure("/long", []);
    const long = await this.poll("/long", "no_accept_rule", preserved, earlier);

    await this.db.prepare("UPDATE feed_items SET seen = ? WHERE feed = ?").bind(earlier, feed).run();
    await this.configure("/long", []);
    const unchanged = Object.fromEntries(ids.map(id => [id, { refreshed: 0, ...preserved[id] }]));
    const replay = await this.poll("/long", "no_accept_rule", unchanged, earlier);
    await this.configure("/long", [{ action: "reject" }]);
    const changed = await this.poll("/long", "rejected", preserved, earlier);
    return Response.json({ short, long, replay, changed, downloads: this.downloads });
  }
}
