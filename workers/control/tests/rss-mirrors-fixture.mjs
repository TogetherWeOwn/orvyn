import Control from "../build/index.js";

const origin = "https://index.example.net";
const sources = [
  [["a", "Primary ID winner", "primary"], ["b", "Primary link winner", "shared"], ["c", "Primary only", "c"]],
  [["a", "Duplicate ID", "mirror-a"], ["d", "Duplicate link", "shared"], ["e", "First mirror winner", "e"]],
  [["d", "Previously seen ID", "mirror-d"], ["e", "Later mirror duplicate", "mirror-e"], ["f", "Second mirror only", "f"]],
  [["g", "Third mirror only", "g"]],
];
const scenarios = {
  equal: { delays: [80, 80, 80, 80], failed: [] },
  skewed: { delays: [80, 10, 20, 20], failed: [] },
  degraded: { delays: [10, 20, 20, 20], failed: [0] },
  unavailable: { delays: [20, 20, 20, 20], failed: [0, 1, 2, 3] },
  single: { delays: [20], failed: [] },
};

async function seed(env) {
  const feeds = Object.entries(scenarios).map(([name, { delays }]) => ({
    name, url: `${origin}/${name}/0`,
    alternate_urls: delays.slice(1).map((_, index) => `${origin}/${name}/${index + 1}`),
    filters: [],
  }));
  const key = await crypto.subtle.importKey("raw", Buffer.from(env.CONFIG_KEY, "base64"),
    "AES-GCM", false, ["encrypt"]);
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const config = { feeds, servers: [], destination: { kind: "r2" }, completed_path: "", categories: ["default"] };
  const sealed = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key,
    new TextEncoder().encode(JSON.stringify(config)));
  await env.DB.batch([
    env.DB.prepare("INSERT OR REPLACE INTO configuration (id, sealed) VALUES (1, ?)")
      .bind(Buffer.concat([iv, Buffer.from(sealed)]).toString("base64")),
    env.DB.prepare(`INSERT OR REPLACE INTO feed_items (feed, item, seen, retry_after, title, outcome)
      VALUES ('fixture', 'existing', 123, 456, 'Existing activity', 'fetch_failed')`),
  ]);
}

async function preview(env, ctx, name) {
  const { delays, failed } = scenarios[name];
  const requests = [];
  const completed = [];
  let started;
  let inFlight = 0;
  let maxInFlight = 0;
  // Only the upstream responses are simulated. The saved-feed route, parser,
  // fetch scheduler and merge all run in the actual Control Wasm module.
  const egress = new (class Fetcher {
    async send(request) {
      started ??= performance.now();
      requests.push(`${request.method} ${request.url}`);
      const index = delays.findIndex((_, i) => request.url === `${origin}/${name}/${i}`);
      if (request.method !== "GET" || index < 0) throw new Error("Unexpected fixture source request");
      maxInFlight = Math.max(maxInFlight, ++inFlight);
      await new Promise(resolve => setTimeout(resolve, delays[index]));
      inFlight--;
      completed.push(index);
      if (failed.includes(index)) return new Response(null, { status: 503 });
      const entries = sources[index].map(([id, title, link]) =>
        `<item><guid>${id}</guid><title>${title}</title><link>/nzb/${link}</link></item>`).join("");
      return new Response(`<rss><channel>${entries}</channel></rss>`);
    }
  })();
  const control = new Control(ctx, { ...env, API_KEY: env.PROOF_KEY, CF_ACCESS_DEV_BYPASS: "true", EGRESS: egress });
  const response = await control.fetch(new Request("http://localhost/api/feeds/preview", {
    method: "POST", headers: { "X-API-Key": env.PROOF_KEY }, body: JSON.stringify({ name }),
  }));
  const fetchMs = performance.now() - started;
  return { status: response.status, body: await response.json(), requests, completed, maxInFlight, fetchMs };
}

export default {
  async fetch(request, env, ctx) {
    if (request.method !== "POST" || !env.PROOF_KEY
      || request.headers.get("authorization") !== `Bearer ${env.PROOF_KEY}`) {
      return new Response(null, { status: 404 });
    }
    await seed(env);
    const equal = [];
    for (let i = 0; i < 5; i++) equal.push(await preview(env, ctx, "equal"));
    const skewed = await preview(env, ctx, "skewed");
    const degraded = await preview(env, ctx, "degraded");
    const unavailable = await preview(env, ctx, "unavailable");
    const single = await preview(env, ctx, "single");
    const { results: ledger } = await env.DB.prepare("SELECT * FROM feed_items ORDER BY feed, item").all();
    return Response.json({ equal, skewed, degraded, unavailable, single, ledger });
  },
};
