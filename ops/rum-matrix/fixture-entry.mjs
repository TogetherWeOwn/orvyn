import Control from "./entry.mjs";

export * from "./entry.mjs";

export default class extends Control {
  fetch(request) {
    if (request.headers.get("x-rum-fixture-case") === "missing-assertion") {
      const headers = new Headers(request.headers);
      headers.delete("cf-access-jwt-assertion");
      request = new Request(request, { headers });
    }
    return super.fetch(request);
  }
}
