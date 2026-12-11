import { DurableObject } from "cloudflare:workers";

export class ProviderConnections extends DurableObject {
  #provider;

  async #load() {
    const { ProviderConnections: Provider } = await import("./articles-build/index.js");
    return this.#provider ??= new Provider(this.ctx, this.env);
  }

  async fetch(request) {
    return (await this.#load()).fetch(request);
  }

  async alarm() {
    return (await this.#load()).alarm();
  }
}

export default {
  async fetch(request, env) {
    const { ArticleService } = await import("./articles-build/index.js");
    return new ArticleService().fetch(request, env);
  },
};
