import Control from "../build/index.js";

// Wraps the real Control Worker's bindings so a test can count how often it
// unseals the saved configuration and how many serial D1 rounds a request needs.
// Every unseal reads the CONFIG_KEY secret once. A D1 round starts whenever a
// call begins while no other call is in flight, so reads issued together count once.
const proof = { keyReads: 0, rounds: 0, inflight: 0 };

async function tracked(work) {
  if (proof.inflight++ === 0) proof.rounds++;
  try {
    return await work();
  } finally {
    proof.inflight--;
  }
}

class Statement {
  constructor(inner) {
    this.inner = inner;
  }

  bind(...values) {
    return new Statement(this.inner.bind(...values));
  }

  first(...args) {
    return tracked(() => this.inner.first(...args));
  }

  all() {
    return tracked(() => this.inner.all());
  }

  run() {
    return tracked(() => this.inner.run());
  }

  raw(...args) {
    return tracked(() => this.inner.raw(...args));
  }
}

class D1Database {
  constructor(inner) {
    this.inner = inner;
  }

  prepare(query) {
    return new Statement(this.inner.prepare(query));
  }

  batch(statements) {
    return tracked(() => this.inner.batch(statements.map((statement) => statement.inner ?? statement)));
  }
}

function observed(env) {
  const database = new D1Database(env.DB);
  return new Proxy(env, {
    get(target, property) {
      if (property === "CONFIG_KEY") proof.keyReads++;
      if (property === "DB") return database;
      return Reflect.get(target, property, target);
    },
  });
}

export default class extends Control {
  constructor(ctx, env) {
    super(ctx, observed(env));
  }

  async fetch(request, ...rest) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__proof/reset") {
      Object.assign(proof, { keyReads: 0, rounds: 0, inflight: 0 });
      return new Response(null, { status: 204 });
    }
    if (pathname === "/__proof/read") {
      return Response.json({ keyReads: proof.keyReads, rounds: proof.rounds });
    }
    return super.fetch(request, ...rest);
  }
}

export { QueueCoordinator } from "../build/index.js";
