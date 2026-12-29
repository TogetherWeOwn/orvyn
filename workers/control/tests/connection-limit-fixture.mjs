import { DurableObject } from "cloudflare:workers";
import { ArticleService, ProviderConnections as Provider } from "../articles-build/index.js";

// The test moves this clock instead of waiting for a cooldown to end.
const RealDate = Date;
let ahead = 0;
globalThis.Date = class extends RealDate {
  constructor(...args) {
    super(...(args.length ? args : [RealDate.now() + ahead]));
  }

  static now() {
    return RealDate.now() + ahead;
  }
};

/// The fake provider's login limit, how long it still counts a closed connection, and what it saw.
/// A connection from before the last `round` no longer counts.
const provider = { round: 0, limit: 0, lag: 0, open: 0, most: 0, accepted: 0, refused: 0, bodies: 0 };

function crc32(bytes) {
  let crc = -1;
  for (const byte of bytes) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit += 1) crc = crc >>> 1 ^ (crc & 1 && 0xedb88320);
  }
  return (~crc >>> 0).toString(16).padStart(8, "0");
}

/// `<file-part-parts>` is one of the equal parts of a file of the letter that ends its name.
function article(id) {
  const [, name, part, parts] = /^<(.+)-(\d+)-(\d+)>$/.exec(id);
  const size = 1000;
  const body = new Uint8Array(size).fill(name.charCodeAt(name.length - 1));
  const data = String.fromCharCode(...body.map((byte) => byte + 42));
  const lines = data.match(/.{1,128}/gs).join("\r\n");
  const begin = part * size;
  return `222 0 ${id}\r\n=ybegin part=${Number(part) + 1} total=${parts} line=128 size=${parts * size} name=${name}.bin\r\n`
    + `=ypart begin=${begin + 1} end=${begin + size}\r\n${lines}\r\n=yend size=${size} part=${Number(part) + 1} pcrc32=${crc32(body)}\r\n.\r\n`;
}

/// Stands in for "cloudflare:sockets".
export function connect() {
  const { readable, writable } = new IdentityTransformStream();
  const wire = writable.getWriter();
  const closed = Promise.withResolvers();
  const say = (text) => wire.write(Uint8Array.from(text, (letter) => letter.charCodeAt(0)));
  const decoder = new TextDecoder();
  let pending = "";
  let counted;
  const answer = (line) => {
    if (line.startsWith("AUTHINFO USER ")) {
      if (provider.open >= provider.limit) {
        provider.refused += 1;
        return say("502 too many connections\r\n");
      }
      counted = provider.round;
      provider.accepted += 1;
      provider.open += 1;
      provider.most = Math.max(provider.most, provider.open);
      return say("381 more\r\n");
    }
    if (line.startsWith("AUTHINFO PASS ")) return say("281 ok\r\n");
    if (line.startsWith("BODY ")) {
      provider.bodies += 1;
      return say(article(line.slice(5)));
    }
    if (line.startsWith("STAT ")) return say(`223 0 ${line.slice(5)}\r\n`);
    return say(line === "QUIT" ? "205 bye\r\n" : "200 ok\r\n");
  };
  let answers = say("200 ready\r\n").catch(() => {});
  const close = async () => {
    const round = counted;
    counted = undefined;
    const free = () => {
      if (round === provider.round) provider.open -= 1;
    };
    if (provider.lag) setTimeout(free, provider.lag);
    else free();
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
    this.provider = new Provider(ctx, env);
  }

  fetch(request) {
    return this.provider.fetch(request);
  }

  alarm() {
    return this.provider.alarm();
  }
}

export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname !== "/fixture-provider") return new ArticleService().fetch(request, env);
    const { forward = 0, ...changes } = await request.json();
    ahead += forward;
    return Response.json(Object.assign(provider, changes));
  },
};
