import { WorkerEntrypoint } from "cloudflare:workers";
import { send } from "./build/index.js";

export class Egress extends WorkerEntrypoint {
  send(request) {
    return send(request);
  }
}
