import fixture from "./article-batches-fixture.mjs";

export { connect, ProviderConnections } from "./article-batches-fixture.mjs";

// Time stands still unless the test moves it, so a lease lasts as long as the test needs.
const RealDate = Date;
let clock = RealDate.now();
globalThis.Date = class extends RealDate {
  constructor(...args) {
    super(...(args.length ? args : [clock]));
  }

  static now() {
    return clock;
  }
};

export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname !== "/fixture-advance") return fixture.fetch(request, env);
    clock += Number(await request.text());
    return new Response(null, { status: 204 });
  },
};
