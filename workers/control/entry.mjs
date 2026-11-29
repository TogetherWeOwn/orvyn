import { WorkflowEntrypoint } from "cloudflare:workers";
import worker, { QueueCoordinator, DictionaryShard, PipelineRunner } from "./build/index.js";

export { QueueCoordinator, DictionaryShard };
export default worker;

export class DownloadPipeline extends WorkflowEntrypoint {
  run(event, step) {
    return new PipelineRunner().run(event.payload, this.env, step);
  }
}
