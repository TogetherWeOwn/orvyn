import { WorkflowEntrypoint } from "cloudflare:workers";
import worker, { QueueCoordinator, PipelineRunner } from "./build/index.js";

export { QueueCoordinator };
export default worker;

export class DownloadPipeline extends WorkflowEntrypoint {
  run(event, step) {
    return new PipelineRunner().run(event.payload, this.env, step);
  }
}
