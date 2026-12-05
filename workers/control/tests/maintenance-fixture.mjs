import { WorkerEntrypoint } from "cloudflare:workers";
import Control from "../build/index.js";

const canary = "fixture_only_maintenance_secret";

export default class extends WorkerEntrypoint {
  async scheduled(controller) {
    const report = await this.#tick(controller, controller.cron.split(","));
    console.log({ maintenance_fixture: report });
  }

  async fetch(request) {
    if (request.method !== "POST" || !this.env.FIXTURE_KEY ||
        request.headers.get("authorization") !== `Bearer ${this.env.FIXTURE_KEY}`) {
      return new Response(null, { status: 404 });
    }
    const failures = await request.json();
    return Response.json(await this.#tick({ cron: "", scheduledTime: Date.now() }, failures));
  }

  async #tick(controller, failures) {
    const attempts = new Set();
    const metrics = [];
    let ref;
    const fail = (task) => failures.includes(task);
    const reject = () => Promise.reject(new Error(canary));
    const DB = new Proxy(this.env.DB, {
      get(target, property) {
        if (property !== "prepare") return Reflect.get(target, property);
        return (query) => {
          for (const [table, task] of [
            ["diagnostic_events", "diagnostics_prune"],
            ["service_notifications", "notifications_prune"],
            ["benchmark_uploads", "benchmark_cleanup"],
          ]) {
            if (!query.includes(table)) continue;
            attempts.add(task);
            if (fail(task)) query = query.replaceAll(table, canary);
          }
          return target.prepare(query);
        };
      },
    });
    const STAGING = new Proxy(this.env.STAGING, {
      get(target, property) {
        if (property !== "list") return Reflect.get(target, property);
        return (options) => {
          attempts.add("staging_sweep");
          return fail("staging_sweep") ? reject() : target.list(options);
        };
      },
    });
    const QUEUE = new class DurableObjectNamespace {
      getByName() {
        return { async fetch(request) {
          attempts.add("queue_wake");
          ref = request.headers.get("x-request-id");
          return fail("queue_wake") ? reject() : Response.json(true);
        } };
      }
    }();
    const METRICS = { writeDataPoint(point) {
      metrics.push({ task: point.indexes[0], status: point.doubles[0] });
      if (fail("metrics_write")) throw new Error(canary);
    } };
    const env = Object.assign(Object.create(this.env), {
      QUEUE, STAGING, METRICS, PLACEMENT_HINT: "",
    });
    Object.defineProperty(env, "DB", { get() {
      attempts.add("d1_binding");
      if (fail("d1_binding")) throw new Error(canary);
      return DB;
    } });
    await new Control(this.ctx, env).scheduled(controller);
    return { attempts: [...attempts], metrics, ref };
  }
}
