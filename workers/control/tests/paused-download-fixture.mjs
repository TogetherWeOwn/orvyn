// The built Workers, unchanged, behind bindings that report some calls to the test and can hold them.
// Nothing here decides what a download does.
import * as built from "../entry.mjs";

const report = async (env, event) => (await env.GATE.fetch("https://gate.internal/", { method: "POST", body: JSON.stringify(event) })).json();
const methods = (target, own) => new Proxy(target, { get(object, property) {
  if (Object.hasOwn(own, property)) return own[property];
  const value = Reflect.get(object, property);
  return typeof value === "function" && property !== "constructor" ? value.bind(object) : value;
} });

/** The Workflow engine as the queue sees it. A call that changes a run can get lost. */
const watchedEngine = (env) => Object.assign(Object.create(env), { PIPELINE: methods(env.PIPELINE, {
  get: async (instance) => {
    const run = await env.PIPELINE.get(instance);
    return methods(run, Object.fromEntries(["pause", "resume", "terminate", "sendEvent"].map((call) => [call, async (...args) => {
      if (!(await report(env, { when: "engine", instance, call })).lost) return run[call](...args);
    }])));
  },
}) });

/** The database as a step sees it. It reports the statements with which a job can begin to publish. */
const publishes = /^\s*(WITH gate|UPDATE jobs SET phase = 'Publishing')/;
const watchedDatabase = (env) => {
  const wrap = (statement) => methods(statement, {
    bind: (...values) => wrap(statement.bind(...values)),
    ...Object.fromEntries(["first", "run", "all", "raw"].map((method) => [method, async (...options) => {
      await report(env, { when: "publish" });
      return statement[method](...options);
    }])),
  });
  const DB = methods(env.DB, { prepare: (sql) => publishes.test(sql) ? wrap(env.DB.prepare(sql)) : env.DB.prepare(sql) });
  return Object.assign(Object.create(env), { DB });
};

/** Reports when a step begins and when it has done its work but the engine does not know yet. An earlier version does not
 *  save which version ran a step. */
const watchedStep = (step, env) => ({
  waitForEvent: (...args) => step.waitForEvent(...args),
  do: async (name, options, callback) => {
    const { earlier } = await report(env, { when: "step", name });
    if (earlier && name.includes("(saved by version ")) return callback();
    return step.do(name, { ...options, retries: { ...options.retries, delay: 1_000 } }, async (...args) => {
      const value = await callback(...args);
      await report(env, { when: "done", name });
      return value;
    });
  },
});

export default class extends built.default {}
export class DownloadPipeline extends built.DownloadPipeline {
  run(event, step) {
    return built.DownloadPipeline.prototype.run.call({ env: watchedDatabase(this.env), ctx: this.ctx }, event, watchedStep(step, this.env));
  }
}
export class QueueCoordinator extends built.QueueCoordinator {
  constructor(ctx, env) { super(ctx, watchedEngine(env)); }
}
export const { DictionaryShard, DownloadLane, ArchiveIntake, PipelineLauncher } = built;
