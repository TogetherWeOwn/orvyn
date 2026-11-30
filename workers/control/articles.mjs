import { ArticleService } from "./build/index.js";

export { ProviderConnections } from "./build/index.js";

export default {
  fetch(request, env) {
    return new ArticleService().fetch(request, env);
  },
};
