// Decodes one archive in a fresh WebAssembly instance and reports how large its linear memory became.
// Linear memory never shrinks, so its size at the end is the most the decoder ever held.
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { workerData } from "node:worker_threads";
import { sizeOf, slice } from "./build.mjs";

const PAGE = 2 * 1024 * 1024;
const FRAGMENT = 4096;
const folder = pathToFileURL(`${process.env.DRIVER}/`);
export const compiled = workerData?.compiled ?? new WebAssembly.Module(await readFile(new URL("worker_memory_decoder_bg.wasm", folder)));
let instances = 0;

setFlagsFromString("--expose-gc");
const collect = runInNewContext("gc");

class Host {
  constructor(volumes, memory) {
    this.volumes = volumes;
    this.memory = memory;
    this.need = 0;
    this.pages = new Map();
    this.reads = new Map();
    this.held = 0;
    this.most = 0;
    this.written = 0;
    this.requests = 0;
    this.copied = 0;
  }
  hold(bytes) {
    // V8 lets gigabytes of finished copies pile up. That is memory of this simulation, not of the Worker.
    this.copied += bytes;
    if (this.copied > 256 << 20) {
      this.copied = 0;
      collect();
    }
    this.held += bytes;
    this.most = Math.max(this.most, this.held);
    this.need = Math.max(this.need, this.memory.buffer.byteLength + this.held);
  }
  // Request bodies live in JavaScript until the request ends. Uploads take longest, so reads overlap them.
  async during(bytes, value, turns = 1) {
    this.hold(bytes);
    for (let turn = 0; turn < turns; turn += 1) await new Promise(setImmediate);
    this.held -= bytes;
    return value;
  }
  // Response bodies live there from their arrival until Rust copies them.
  async read(id, volume, offset, length) {
    this.reads.set(id, 0);
    this.requests += 1;
    await new Promise(setImmediate);
    if (!this.reads.has(id)) return new ArrayBuffer(0);
    this.reads.set(id, length);
    this.hold(length);
    return slice(this.volumes[volume], offset, length);
  }
  /** With LANES set, that many download lanes share the isolate and one of them always has a part on its way out. */
  lanes() {
    const lanes = Number(process.env.LANES ?? 0);
    if (lanes) this.hold(16 << 20);
    return lanes;
  }
  taken(id) { this.held -= this.reads.get(id) ?? 0; this.reads.delete(id); }
  upload(bytes) { this.written += bytes.length; return this.during(bytes.length, undefined, 4); }
  readPage(window, page) { return this.during(PAGE, this.pages.get(`${window}/${page}`).slice().buffer); }
  readFragments(window, indices) {
    const bytes = new Uint8Array(indices.length * FRAGMENT);
    indices.forEach((index, position) => {
      const start = index * FRAGMENT % PAGE;
      bytes.set(this.pages.get(`${window}/${Math.floor(index * FRAGMENT / PAGE)}`).subarray(start, start + FRAGMENT), position * FRAGMENT);
    });
    return this.during(bytes.length, [bytes.buffer]);
  }
  writePages(window, pages, bytes) {
    pages.forEach((page, index) => this.pages.set(`${window}/${page}`, bytes.slice(index * PAGE, (index + 1) * PAGE)));
    return this.during(bytes.length);
  }
  release(window) { for (const key of this.pages.keys()) if (key.startsWith(`${window}/`)) this.pages.delete(key); }
}

/**
 * Decodes archives one after another in one instance, as one isolate does for the archives of a job and for later jobs.
 * Each archive is `{ route, volumes, password }`.
 */
export async function decode(archives) {
  const driver = await import(new URL(`driver.mjs?${instances++}`, folder));
  const { memory } = driver.initSync({ module: compiled });
  const start = memory.buffer.byteLength;
  const errors = [];
  let js = 0, need = 0, written = 0, requests = 0;
  for (const { route, volumes, password } of archives) {
    const host = new Host(volumes, memory);
    let error;
    try {
      error = route === "intake"
        ? await driver.intake(volumes[0], 24, 2 << 20, 8 << 20)
        : await driver.run(host, volumes.map(sizeOf), route, password);
    } catch (trap) {
      error = `trap: ${trap.message ?? trap}`;
    }
    errors.push(error ?? null);
    js = Math.max(js, host.most);
    need = Math.max(need, host.need, memory.buffer.byteLength);
    written += host.written;
    requests += host.requests;
    if (error?.startsWith("trap")) break;
  }
  return { need, memory: memory.buffer.byteLength, start, live: driver.peak(), js, written, requests, errors };
}
