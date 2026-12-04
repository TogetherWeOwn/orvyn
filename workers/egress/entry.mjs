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
    return this.#send(request, crypto.randomUUID(), "send");
  }

  async probe() {
    const ref = crypto.randomUUID();
    const request = new Request("https://www.cloudflare.com/robots.txt", {
      method: "HEAD",
      redirect: "manual",
    });
    const response = await this.#send(request, ref, "probe").catch(() => null);
    return Response.json({ egress_ref: ref }, { status: response?.ok ? 200 : 502 });
  }

  #send(request, ref, route) {
    const started = Date.now();
    return tracing.enterSpan("outbound.fetch", async (span) => {
      let status = 400;
      let outcome = "invalid_request";
      try {
        new Relay().validate(request);
        status = 502;
        outcome = "transport_error";
        // Bump the loader ID when the transport source or settings change.
        const worker = this.env.TRANSPORT.get("egress-http-v1", () => ({
          compatibilityDate: "2026-04-01",
          mainModule: "transport.js",
          modules: { "transport.js": transport },
        }));
        const response = await worker.getEntrypoint("Transport").send(request);
        status = response.status;
        outcome = response.ok ? "success" : status < 400 ? "redirect" : "upstream_error";
        span.setAttribute("http.response.status_code", status);
        return response;
      } catch {
        const invalid = outcome === "invalid_request";
        span.setAttribute("error.type", invalid ? "invalid_egress_request" : "egress_request_failed");
        throw new Error(invalid ? "invalid egress request" : "egress request failed");
      } finally {
        span.setAttribute("request.id", ref);
        console.log({
          ref,
          service: "egress",
          route,
          status,
          outcome,
          duration_ms: Math.max(0, Date.now() - started),
        });
      }
    });
  }
}
