// Stands in for "cloudflare:sockets": a peer that speaks NNTP and gets each BODY reply from the test.
export function connect() {
  const { readable, writable } = new IdentityTransformStream();
  const wire = writable.getWriter();
  const closed = Promise.withResolvers();
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();
  const say = (line) => wire.write(encoder.encode(`${line}\r\n`));
  let pending = "";
  const answer = async (line) => {
    if (line.startsWith("BODY ")) {
      const reply = await fetch("https://nntp-articles.example.net/", { method: "POST", body: line.slice(5) });
      return wire.write(new Uint8Array(await reply.arrayBuffer()));
    }
    if (line === "QUIT") return say("205 bye");
    return say(line.startsWith("AUTHINFO USER") ? "381 more" : line.startsWith("AUTHINFO") ? "281 ok" : "200 ok");
  };
  const greeting = say("200 ready").catch(() => {});
  let answers = greeting;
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
