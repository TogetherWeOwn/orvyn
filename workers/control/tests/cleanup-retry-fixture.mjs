import { DurableObject, WorkflowEntrypoint } from "cloudflare:workers";
import { QueueCoordinator as Coordinator } from "../build/index.js";

const record = (db, kind, name) => db.prepare("INSERT INTO fixture_events (kind, name, at) VALUES (?, ?, ?)")
  .bind(kind, name, Date.now()).run();

function proxy(target, overrides) {
  return new Proxy(target, {
    get(object, property) {
      if (Object.hasOwn(overrides, property)) return overrides[property];
      const value = Reflect.get(object, property);
      return typeof value === "function" && property !== "constructor" ? value.bind(object) : value;
    },
  });
}

export default {
  async fetch(request, env) {
    if (request.method !== "POST" || !env.PROOF_KEY
      || request.headers.get("authorization") !== `Bearer ${env.PROOF_KEY}`) {
      return new Response(null, { status: 404 });
    }
    const url = new URL(request.url);
    if (url.pathname === "/finish") {
      const instance = await env.PIPELINE.get(url.searchParams.get("job"));
      await instance.sendEvent({ type: "finish", payload: null });
      return Response.json(true);
    }
    return env.QUEUE.getByName("queue").fetch(request);
  },
};

export class QueueCoordinator extends DurableObject {
  constructor(state, env) {
    super(state, env);
    this.coordinator = new Coordinator(state, {
      ...env,
      STAGING: proxy(env.STAGING, {
        resumeMultipartUpload: (key, id) => {
          const upload = env.STAGING.resumeMultipartUpload(key, id);
          return proxy(upload, {
            abort: async () => {
              await record(env.DB, "abort", key);
              if (await env.DB.prepare("SELECT 1 FROM fixture_refused WHERE object_key = ?").bind(key).first()) {
                throw new Error("abortMultipartUpload: We encountered an internal error. Please try again. (10001)");
              }
              return upload.abort();
            },
          });
        },
      }),
      PIPELINE: proxy(env.PIPELINE, {
        create: async (options) => {
          await record(env.DB, "start", options.params);
          return env.PIPELINE.create(options);
        },
      }),
    });
  }

  async alarm() {
    await record(this.env.DB, "tick", "");
    try {
      return await this.coordinator.alarm();
    } finally {
      await record(this.env.DB, "tick_done", "");
    }
  }

  async fetch(request) {
    if (new URL(request.url).pathname === "/alarm") return Response.json(await this.ctx.storage.getAlarm());
    return this.coordinator.fetch(new Request("https://queue.internal/commands", {
      method: "POST", body: await request.text(),
    }));
  }
}

export class FixturePipeline extends WorkflowEntrypoint {
  async run(event, step) {
    if (event.payload.startsWith("job-second")) await step.waitForEvent("Hold the queue slot", { type: "finish" });
    if (event.payload === `job-${"failed".padEnd(22, "a")}`) return { output: null };
    // Successful results need the current workflow version or the queue restarts the job.
    return { output: `default/${event.payload}`, version: 2 };
  }
}
