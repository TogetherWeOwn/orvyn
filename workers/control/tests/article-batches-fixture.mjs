import { DurableObject } from "cloudflare:workers";
import { ArticleService, ProviderConnections as Provider } from "../articles-build/index.js";

const used = { queries: 0, decrypts: 0 };

class D1Database {
  constructor(inner) {
    this.inner = inner;
  }

  prepare(query) {
    if (/\bsealed\b/.test(query)) used.queries++;
    return this.inner.prepare(query);
  }

  batch(statements) {
    return this.inner.batch(statements);
  }
}

function observed(env) {
  const database = new D1Database(env.DB);
  return new Proxy(env, {
    get(target, property) {
      if (property === "CONFIG_KEY") used.decrypts++;
      return property === "DB" ? database : Reflect.get(target, property, target);
    },
  });
}

/// Stands in for "cloudflare:sockets". The test answers each BODY command.
export function connect({ hostname }) {
  const { readable, writable } = new IdentityTransformStream();
  const wire = writable.getWriter();
  const closed = Promise.withResolvers();
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();
  const say = (line) => wire.write(encoder.encode(`${line}\r\n`));
  let user = "";
  let pending = "";
  const answer = async (line) => {
    if (line.startsWith("AUTHINFO USER ")) {
      user = line.slice(14);
      return say("381 more");
    }
    if (line.startsWith("AUTHINFO PASS ")) return say("281 ok");
    if (line.startsWith("BODY ")) {
      const reply = await fetch("https://news.example.net/", {
        method: "POST", body: JSON.stringify({ hostname, user, id: line.slice(5) }),
      });
      return wire.write(new Uint8Array(await reply.arrayBuffer()));
    }
    return say(line === "QUIT" ? "205 bye" : "200 ok");
  };
  let answers = say("200 ready").catch(() => {});
  const close = async () => {
    await wire.close().catch(() => {});
    closed.resolve();
  };
  return {
    readable,
    writable: new WritableStream({
      write(chunk) {
        pending += decoder.decode(chunk, { stream: true });
        const lines = pending.split("\r\n");
        pending = lines.pop();
        for (const line of lines) answers = answers.then(() => answer(line)).catch(() => {});
      },
      close,
      abort: close,
    }),
    opened: Promise.resolve({ remoteAddress: "fixture", localAddress: "fixture" }),
    closed: closed.promise,
    close,
  };
}

export class ProviderConnections extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.provider = new Provider(ctx, observed(env));
  }

  fetch(request) {
    return this.provider.fetch(request);
  }

  alarm() {
    return this.provider.alarm();
  }
}

export default {
  fetch(request, env) {
    if (new URL(request.url).pathname === "/fixture-used") {
      const seen = { ...used };
      Object.assign(used, { queries: 0, decrypts: 0 });
      return Response.json(seen);
    }
    return new ArticleService().fetch(request, observed(env));
  },
};
