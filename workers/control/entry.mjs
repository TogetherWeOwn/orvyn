import { WorkflowEntrypoint } from "cloudflare:workers";
import worker, {
  QueueCoordinator,
  DictionaryShard,
  PipelineLauncher,
  DownloadLane,
  PipelineRunner,
} from "./build/index.js";

export { QueueCoordinator, DictionaryShard, PipelineLauncher, DownloadLane };
export default worker;

export class DownloadPipeline extends WorkflowEntrypoint {
  run(event, step) {
    return new PipelineRunner().run(event.payload, this.env, step);
  }
}
