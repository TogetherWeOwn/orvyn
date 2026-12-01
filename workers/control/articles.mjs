import { ArticleService } from "./articles-build/index.js";

export { ProviderConnections } from "./articles-build/index.js";

export default {
  fetch(request, env) {
    return new ArticleService().fetch(request, env);
  },
};
