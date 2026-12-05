import Control from "./entry.mjs";

export * from "./entry.mjs";

export default class extends Control {
  fetch(request) {
    // Cloudflare Access authenticates the fixture first. Exercise Control's
    // real missing-assertion response behind that edge protection.
    if (request.headers.get("x-rum-fixture-case") === "missing-assertion") {
      const headers = new Headers(request.headers);
      headers.delete("cf-access-jwt-assertion");
      request = new Request(request, { headers });
    }
    return super.fetch(request);
  }
}
