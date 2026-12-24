import { DurableObject, WorkerEntrypoint, WorkflowEntrypoint } from "cloudflare:workers";
import worker, { QueueCoordinator as RustQueueCoordinator, PipelineLauncher } from "./build/index.js";

export { PipelineLauncher };

// The runtime supplies this loopback binding to entrypoints and durable objects.
function withArchiveIntake(ctx, env) {
  return Object.assign(Object.create(env), { ARCHIVE_INTAKE: ctx.exports.ArchiveIntake });
}

export default class extends worker {
  constructor(ctx, env) {
    super(ctx, withArchiveIntake(ctx, env));
  }
}

export class QueueCoordinator extends RustQueueCoordinator {
  constructor(ctx, env) {
    super(ctx, withArchiveIntake(ctx, env));
  }
}

export class ArchiveIntake extends WorkerEntrypoint {
  async unpack(bytes, password) {
    const { ArchiveIntakeDecoder } = await import("./archive-build/index.js");
    return new ArchiveIntakeDecoder().unpack(bytes, password);
  }
}

export class DownloadPipeline extends WorkflowEntrypoint {
  async run(event, step) {
    const { PipelineRunner } = await import("./archive-build/index.js");
    return new PipelineRunner().run(event.payload, this.env, step, event.instanceId);
  }
}

export class DictionaryShard extends DurableObject {
  #shard;

  constructor(ctx, env) {
    super(ctx, env);
    this.#shard = ctx.blockConcurrencyWhile(async () => {
      const { DictionaryShard } = await import("./archive-build/index.js");
      return new DictionaryShard(ctx, env);
    });
  }

  async fetch(request) {
    return (await this.#shard).fetch(request);
  }

  async alarm() {
    return (await this.#shard).alarm();
  }
}

export class DownloadLane extends DurableObject {
  #lane;

  constructor(ctx, env) {
    super(ctx, env);
    this.#lane = ctx.blockConcurrencyWhile(async () => {
      const { DownloadLane } = await import("./archive-build/index.js");
      return new DownloadLane(ctx, env);
    });
  }

  async fetch(request) {
    return (await this.#lane).fetch(request);
  }
}
