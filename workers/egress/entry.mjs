import { WorkerEntrypoint } from "cloudflare:workers";
import { Relay } from "./build/index.js";

export class Egress extends WorkerEntrypoint {
  send(request) {
    return new Relay().send(request);
  }
}
