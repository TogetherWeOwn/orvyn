import { WorkerEntrypoint, tracing } from "cloudflare:workers";
import { Relay } from "./build/index.js";

// This fixed isolate has no observability destinations or tail. Pass requests
// as RPC arguments so opaque targets never become an invocation URL.
const transport = `
import { WorkerEntrypoint } from "cloudflare:workers";
export class Transport extends WorkerEntrypoint {
  async send(request) {
    try {
      return await fetch(request);
    } catch {
      throw new Error("egress request failed");
    }
  }
}
`;

export class Egress extends WorkerEntrypoint {
  send(request) {
    new Relay().validate(request);
    return tracing.enterSpan("outbound.fetch", async (span) => {
      try {
        // Bump the loader ID when the transport source or settings change.
        const worker = this.env.TRANSPORT.get("egress-http-v1", () => ({
          compatibilityDate: "2026-04-01",
          mainModule: "transport.js",
          modules: { "transport.js": transport },
        }));
        const response = await worker.getEntrypoint("Transport").send(request);
        span.setAttribute("http.response.status_code", response.status);
        return response;
      } catch {
        span.setAttribute("error.type", "egress_request_failed");
        throw new Error("egress request failed");
      }
    });
  }
}
