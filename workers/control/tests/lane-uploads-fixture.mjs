/** Lets a test hold the next upload of a file's part, hold only its answer, or refuse it once some of it has arrived. */
export class LaneUploads {
  #next = null;

  fault(mode) {
    this.#next = { mode, reached: Promise.withResolvers(), released: Promise.withResolvers() };
  }

  reached() {
    return this.#next.reached.promise;
  }

  release() {
    this.#next.released.resolve();
  }

  wrap(bucket) {
    const upload = async (send, body) => {
      const fault = this.#next;
      if (!fault?.mode) return send(body);
      const { mode } = fault;
      fault.mode = null;
      fault.reached.resolve();
      if (mode === "refuse") {
        if (body instanceof ReadableStream) {
          const reader = body.getReader();
          await reader.read();
          await reader.cancel("fixture refused part");
        }
        throw new Error("fixture refused part");
      }
      const sent = mode === "confirm" && await send(body);
      await fault.released.promise;
      return sent || send(body);
    };
    const wrap = (target, replaced) => new Proxy(target, {
      get(inner, property) {
        if (Object.hasOwn(replaced, property)) return replaced[property];
        const value = Reflect.get(inner, property);
        return typeof value === "function" && property !== "constructor" ? value.bind(inner) : value;
      },
    });
    return wrap(bucket, {
      put: (key, body, ...rest) => key.endsWith("/file")
        ? upload((sent) => bucket.put(key, sent, ...rest), body) : bucket.put(key, body, ...rest),
      resumeMultipartUpload: (key, id) => {
        const multipart = bucket.resumeMultipartUpload(key, id);
        return wrap(multipart, {
          uploadPart: (number, body, ...rest) => upload((sent) => multipart.uploadPart(number, sent, ...rest), body),
        });
      },
    });
  }
}
