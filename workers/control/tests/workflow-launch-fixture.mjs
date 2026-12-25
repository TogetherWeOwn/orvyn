import { DurableObject, WorkflowEntrypoint } from "cloudflare:workers";
import { PipelineLauncher as Launcher, QueueCoordinator as Coordinator } from "../build/index.js";

export default {
  async fetch(request, env) {
    if (request.method !== "POST" || !env.PROOF_KEY
      || request.headers.get("authorization") !== `Bearer ${env.PROOF_KEY}`) {
      return new Response(null, { status: 404 });
    }
    const placed = new URL(request.url).pathname === "/placed";
    return env.QUEUE.getByName(placed ? "queue-weur" : "queue").fetch(request);
  },
};

function pipeline(env, fault, calls, instanceId) {
  const fail = () => new Error(env.LAUNCH_CANARY);
  if (fault === "binding") return undefined;
  return {
    async create(options) {
      calls?.push(["create", options.id, options.params]);
      switch (fault) {
        case "create": case "lookup": case "status":
          throw fail();
      }
      const instance = await env.PIPELINE.create(options);
      if (fault === "first-poll") {
        return { status() { throw fail(); } };
      }
      return instance;
    },
    get(id) {
      if (instanceId && id !== instanceId) {
        calls.push(["earlier", id]);
        return env.PIPELINE.get(id);
      }
      calls?.push(["lookup", id]);
      switch (fault) {
        case "lookup": case "placed-lookup":
          return Promise.reject(fail());
        case "create":
          return Promise.resolve({ status: async () => ({ status: "unknown" }) });
        case "status":
          return Promise.resolve({ status: async () => { throw fail(); } });
        default:
          return env.PIPELINE.get(id);
      }
    },
  };
}

export class PipelineLauncher extends DurableObject {
  async fetch(request) {
    if (this.ctx.id.toString() !== this.env.LAUNCHER.idFromName("pipeline-weur").toString()) {
      return new Response(null, { status: 404 });
    }
    const { job } = await request.clone().json();
    const fault = job.split("_")[0];
    if (fault === "reply") return new Response(this.env.LAUNCH_CANARY, { status: 500 });
    const bindingFault = fault === "launcher-binding" ? "binding" : fault === "placed-lookup" ? "healthy" : fault;
    return new Launcher(this.ctx, {
      PIPELINE: pipeline(this.env, bindingFault),
    }).fetch(request);
  }
}

export class QueueCoordinator extends DurableObject {
  async alarm() {}

  async fetch(request) {
    const { id, fault, attempt, retry } = await request.json();
    const placed = new URL(request.url).pathname === "/placed";
    const instanceId = attempt === 0 ? id : `${id}-${attempt}`;
    const db = this.env.DB;
    const row = () => db.prepare("SELECT started, running, attempt FROM jobs WHERE id = ?").bind(id).first();
    await db.batch([
      db.prepare(`UPDATE queue_control SET coordinator = ?, coordinator_since = 0,
                  previous_coordinator = NULL WHERE id = 1`).bind(placed ? "queue-weur" : "queue"),
      db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, running, attempt)
                  VALUES (?, 'fixture', 'default', 0, 0, 'active', 1, ?)`).bind(id, attempt),
    ]);
    const calls = [];
    const tick = async (problem) => {
      const coordinator = new Coordinator(this.ctx, {
        ...this.env,
        PLACEMENT_HINT: placed ? "weur" : problem === "invalid-hint" ? this.env.LAUNCH_CANARY : undefined,
        PIPELINE: pipeline(this.env, problem, calls, instanceId),
        LAUNCHER: problem === "placement" ? undefined : this.env.LAUNCHER,
      });
      let failed = false;
      try {
        await coordinator.alarm();
      } catch {
        failed = true;
      }
      return { failed, ...await row() };
    };
    try {
      if (fault === "adopt") {
        await this.env.PIPELINE.create({ id: instanceId, params: id });
      }
      const first = await tick(fault);
      const next = retry ? await tick("healthy") : null;
      const status = first.failed && !next ? null : await (await this.env.PIPELINE.get(instanceId)).status();
      return Response.json({ first, next, calls, status: status?.status });
    } finally {
      await this.ctx.storage.deleteAlarm();
      await db.batch([
        db.prepare("DELETE FROM job_audit WHERE job_id = ?").bind(id),
        db.prepare("DELETE FROM jobs WHERE id = ?").bind(id),
      ]);
    }
  }
}

export class FixturePipeline extends WorkflowEntrypoint {
  async run(event, step) {
    await step.sleep("Keep fixture running", "1 hour");
  }
}
