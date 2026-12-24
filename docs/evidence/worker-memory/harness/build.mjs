// Builds archives from plain-object plans. Every plan is small JSON, so a finding can be stored and rebuilt.
// Digests are left out where the decoders treat them as optional and memory does not depend on them.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join as path } from "node:path";
import { crc32, deflateRawSync } from "node:zlib";

const u16 = (value) => { const b = Buffer.alloc(2); b.writeUInt16LE(value & 0xffff); return b; };
const u32 = (value) => { const b = Buffer.alloc(4); b.writeUInt32LE(value >>> 0); return b; };
const u64 = (value) => { const b = Buffer.alloc(8); b.writeBigUInt64LE(BigInt(value)); return b; };
const join = (...parts) => Buffer.concat(parts.flat(Infinity).map((part) => typeof part === "number" ? Buffer.of(part) : Buffer.from(part)));

/** An LZMA stream of `data`: literals, and repeats of the previous byte. No end marker. */
export function lzma(data, { lc = 3, lp = 0, pb = 2 } = {}) {
  const out = [];
  let low = 0, range = 0xffffffff, cache = 0, pending = 1;
  const shift = () => {
    if (low < 0xff000000 || low > 0xffffffff) {
      const carry = low > 0xffffffff ? 1 : 0;
      do { out.push((cache + carry) & 0xff); cache = 0xff; } while (--pending);
      cache = Math.floor(low / 0x1000000) & 0xff;
    }
    pending += 1;
    low = (low % 0x1000000) * 256;
  };
  const bit = (probs, index, value) => {
    const bound = (range >>> 11) * probs[index];
    if (value) { low += bound; range -= bound; probs[index] -= probs[index] >> 5; }
    else { range = bound; probs[index] += (2048 - probs[index]) >> 5; }
    while (range < 0x1000000) { range = range * 256 >>> 0; shift(); }
  };
  const table = (size) => new Uint16Array(size).fill(1024);
  const tree = (probs, base, bits, value) => {
    let node = 1;
    for (let at = bits - 1; at >= 0; at -= 1) { const b = value >> at & 1; bit(probs, base + node, b); node = node << 1 | b; }
  };
  const match = table(192), rep = table(12), rep0 = table(12), long = table(192), literal = table(0x300 << lc + lp);
  const choice = table(2), short = table(256), middle = table(256), tall = table(256);
  let state = 0;
  for (let at = 0; at < data.length;) {
    const position = at & (1 << pb) - 1;
    const previous = at ? data[at - 1] : 0;
    let run = 0;
    while (at && run < 273 && at + run < data.length && data[at + run] === previous) run += 1;
    if (run >= 2) {
      bit(match, state << 4 | position, 1);
      bit(rep, state, 1); bit(rep0, state, 0); bit(long, state << 4 | position, 1);
      const length = run - 2;
      if (length < 8) { bit(choice, 0, 0); tree(short, position << 3, 3, length); }
      else if (length < 16) { bit(choice, 0, 1); bit(choice, 1, 0); tree(middle, position << 3, 3, length - 8); }
      else { bit(choice, 0, 1); bit(choice, 1, 1); tree(tall, 0, 8, length - 16); }
      state = state < 7 ? 8 : 11;
      at += run;
      continue;
    }
    bit(match, state << 4 | position, 0);
    const base = 0x300 * (((at & (1 << lp) - 1) << lc) + (previous >> 8 - lc));
    let node = 1, matched = state >= 7, reference = previous;
    for (let place = 7; place >= 0; place -= 1) {
      const b = data[at] >> place & 1;
      const hint = reference >> 7 & 1;
      reference = reference << 1 & 0xff;
      bit(literal, base + (matched ? 0x100 * (1 + hint) : 0) + node, b);
      node = node << 1 | b;
      if (hint !== b) matched = false;
    }
    state = state < 4 ? 0 : state < 10 ? state - 3 : state - 6;
    at += 1;
  }
  for (let turn = 0; turn < 5; turn += 1) shift();
  return Buffer.from(out);
}

/** An LZMA2 stream that stores `data`. Stored bytes still pass through the dictionary. */
function lzma2(data) {
  const chunks = Math.ceil(data.length / 65536);
  const out = Buffer.alloc(data.length + chunks * 3 + 1);
  for (let chunk = 0, at = 0; chunk < chunks; chunk += 1) {
    const part = data.subarray(chunk * 65536, (chunk + 1) * 65536);
    out[at] = chunk ? 2 : 1;
    out.writeUInt16BE(part.length - 1, at + 1);
    part.copy(out, at + 3);
    at += part.length + 3;
  }
  return out;
}

/** The largest LZMA2 dictionary property that stays at or below `bytes`. */
function dictionaryProperty(bytes) {
  let best = 0;
  for (let value = 0; value < 40; value += 1) if ((2 | value & 1) * 2 ** ((value >> 1) + 11) <= bytes) best = value;
  return best;
}

/** The PPMd stream the 7z tool makes of `data`. */
function ppmd(data, { order, dictionary }) {
  const folder = mkdtempSync(path(tmpdir(), "worker-memory-"));
  try {
    writeFileSync(path(folder, "m"), data);
    execFileSync("7z", ["a", "-y", `-m0=ppmd:o=${order}:mem=${dictionary}b`, "a.7z", "m"], { cwd: folder, stdio: "ignore" });
    const archive = readFileSync(path(folder, "a.7z"));
    return archive.subarray(32, 32 + packedSize(archive));
  } finally {
    rmSync(folder, { recursive: true });
  }
}
/** The first pack size, which follows 01 04 06 <position> 01 09 in a plain header. */
function packedSize(archive) {
  let at = 32 + Number(archive.readBigUInt64LE(12)) + 6;
  const first = archive[at];
  let extra = 0;
  while (first & 0x80 >> extra) extra += 1;
  let value = 0;
  for (let index = 0; index < extra; index += 1) value += archive[at + 1 + index] * 256 ** index;
  return value + (first & (0x7f >> extra)) * 256 ** extra;
}

const CODERS = {
  lzma: (data, coder) => ({
    id: [3, 1, 1], properties: join((coder.pb * 5 + coder.lp) * 9 + coder.lc, u32(coder.dictionary)), packed: lzma(data, coder),
  }),
  lzma2: (data, coder) => ({ id: [0x21], properties: [dictionaryProperty(coder.dictionary)], packed: lzma2(data) }),
  ppmd: (data, coder) => ({ id: [3, 4, 1], properties: join(coder.order, u32(coder.dictionary)), packed: ppmd(data, coder) }),
  deflate: (data) => ({ id: [4, 1, 8], properties: [], packed: deflateRawSync(data, { level: 1 }) }),
  delta: (data) => ({ id: [3], properties: [0], packed: data.length > 1 << 20 ? data : data.map((byte, at) => byte - (at ? data[at - 1] : 0)) }),
  copy: (data) => ({ id: [0], properties: [], packed: data }),
};

function noise(length, first) {
  const bytes = Buffer.alloc(length);
  let value = 0x9e3779b9;
  for (let at = 0; at + 4 <= length; at += 4) {
    value ^= value << 13; value ^= value >>> 17; value ^= value << 5;
    bytes.writeInt32LE(value | 0, at);
  }
  if (first !== undefined && length) bytes[0] = first;
  return bytes;
}

function number(value) {
  for (let extra = 0; extra < 8; extra += 1) {
    if (value < 2 ** (7 * (extra + 1))) {
      const bytes = [];
      for (let at = 0, rest = value; at < extra; at += 1) { bytes.push(rest % 256); rest = Math.floor(rest / 256); }
      return [(0xff00 >> extra & 0xff) | Math.floor(value / 256 ** extra), ...bytes];
    }
  }
  throw new RangeError("number");
}

/**
 * What file `index` of an archive holds, zeros by default. "mixed" differs between files and archives, and repeats only
 * after a prime number of bytes, so a part in the wrong place shows. Its bytes stay below 254, which the RAR streams
 * here need.
 */
function content({ size, content }, archive = 0, index = 0) {
  if (content === "noise") return noise(size);
  if (content !== "mixed") return Buffer.alloc(size);
  const block = createHash("shake256", { outputLength: 65_521 }).update(`${archive}-${index}`).digest();
  return Buffer.alloc(size, block.map((byte) => byte % 254));
}

/** `data` through a chain of coders. */
function chain(data, coders) {
  const sizes = [], fields = [];
  for (const coder of coders) {
    sizes.push(number(data.length));
    const { id, properties, packed } = CODERS[coder.type](data, coder);
    fields.push(id.length | (properties.length ? 0x20 : 0), id, properties.length ? [number(properties.length), properties] : []);
    data = packed;
  }
  const pairs = coders.slice(1).map((_, index) => [number(index), number(index + 1)]);
  return { folder: join(number(coders.length), fields, pairs), packed: data, sizes };
}

/** The Worker shortens folder and file names above 240 bytes, so a long path has many short folders. */
function named(index, length, fill) {
  if (length < 100) return String(index).padStart(length, fill);
  return `${index}/`.padEnd(length, `${fill.repeat(99)}/`).replace(/\/$/, fill);
}

/** `headerCoders` compresses the catalog too. */
function sevenZip({ blocks, empty = 0, padding = 0, nameLength = 4, headerCoders, archive }) {
  const chains = blocks.map((block, index) => chain(content(block, archive, index), block.coders));
  const packs = chains.map(({ packed }) => packed), folders = chains.map(({ folder }) => folder), sizes = chains.map(({ sizes }) => sizes);
  const files = blocks.length + empty;
  const names = nameLength ? Buffer.concat(Array.from({ length: files }, (_, index) =>
    Buffer.from(`${named(index, nameLength, "a")}\0`, "utf16le"))) : null;
  const streams = Buffer.alloc(Math.ceil(files / 8));
  for (let index = blocks.length; index < files; index += 1) streams[index >> 3] |= 0x80 >> (index & 7);
  let header = join(
    1, blocks.length ? [4,
      6, number(0), number(packs.length), 9, packs.map((pack) => number(pack.length)), 0,
      7, 11, number(folders.length), 0, folders, 12, sizes, 0,
      8, 0, 0] : [],
    5, number(files),
    empty ? [14, number(streams.length), streams] : [],
    names ? [17, number(names.length + 1), 0, names] : [],
    padding ? [25, number(padding), Buffer.alloc(padding)] : [],
    0, 0,
  );
  let body = Buffer.concat(packs);
  if (headerCoders) {
    const { folder, packed, sizes } = chain(header, headerCoders);
    header = join(0x17, 6, number(body.length), 1, 9, number(packed.length), 0, 7, 11, 1, 0, folder, 12, sizes, 0, 0);
    body = join(body, packed);
  }
  const start = join(u64(body.length), u64(header.length), u32(crc32(header)));
  return Buffer.concat([Buffer.from("377abcaf271c0004", "hex"), u32(crc32(start)), start, body, header]);
}

class Bits {
  constructor() { this.bytes = []; this.count = 0; }
  put(value, width) {
    for (let at = width - 1; at >= 0; at -= 1) {
      if (this.count % 8 === 0) this.bytes.push(0);
      if (value >> at & 1) this.bytes[this.bytes.length - 1] |= 0x80 >> this.count % 8;
      this.count += 1;
    }
  }
}

/** Appends `data`, whose codes are the bytes themselves, right after the bits. */
function append(bits, data) {
  const shift = bits.count % 8;
  if (!shift) return Buffer.concat([Buffer.from(bits.bytes), data]);
  const out = Buffer.alloc(bits.bytes.length + data.length);
  out.set(bits.bytes);
  for (let at = 0, to = bits.bytes.length - 1; at < data.length; at += 1, to += 1) {
    out[to] |= data[at] >> shift;
    out[to + 1] = data[at] << 8 - shift;
  }
  return out;
}

/** RAR5 blocks that decode to `data`. Literals 0 to 254 take 8 bits; 255 and the filter symbol take 9. */
function rar5Stream(data, filter, symbols, block = 1 << 20) {
  const size = data.length;
  const parts = [];
  for (let done = 0; done < size || !done;) {
    const count = Math.min(block, size - done);
    const bits = new Bits();
    if (!done) {
      // The code-length code: lengths 8 and 9 and the two zero runs, 2 bits each.
      for (let symbol = 0; symbol < 20; symbol += 1) bits.put([8, 9, 18, 19].includes(symbol) ? 2 : 0, 4);
      const lengths = { 8: 0, 9: 1, 18: 2, 19: 3 };
      for (let symbol = 0; symbol < 255; symbol += 1) bits.put(lengths[8], 2);
      bits.put(lengths[9], 2); bits.put(lengths[9], 2);
      for (let rest = symbols - 257; rest;) {
        const run = Math.min(rest, 138);
        if (run >= 11) { bits.put(lengths[19], 2); bits.put(run - 11, 7); } else { bits.put(lengths[18], 2); bits.put(run - 3, 3); }
        rest -= run;
      }
    }
    if (filter && count >= filter.length) {
      bits.put(511, 9);
      bits.put(0, 2); bits.put(0, 8);
      bits.put(2, 2);
      for (let byte = 0; byte < 3; byte += 1) bits.put(filter.length >> 8 * byte & 0xff, 8);
      bits.put(filter.type, 3);
      if (filter.type === 0) bits.put(filter.channels - 1, 5);
    }
    const width = bits.count + count * 8;
    const length = Math.ceil(width / 8);
    const last = done + count >= size;
    const flags = (done ? 0 : 0x80) | (last ? 0x40 : 0) | 2 << 3 | (width - 1) % 8;
    const sizes = [length & 0xff, length >> 8 & 0xff, length >> 16];
    parts.push(Buffer.from([flags, 0x5a ^ flags ^ sizes[0] ^ sizes[1] ^ sizes[2], ...sizes]), append(bits, data.subarray(done, done + count)));
    done += count;
  }
  return Buffer.concat(parts);
}

function vint(value) {
  const bytes = [];
  for (; value >= 128; value = Math.floor(value / 128)) bytes.push(value % 128 | 128);
  return [...bytes, value];
}
function rar5Block(...fields) {
  const body = join(fields);
  const sized = join(vint(body.length), body);
  return join(u32(crc32(sized)), sized);
}

const DICTIONARY = 1 << 17;
const steps = ({ dictionary = DICTIONARY }) => Math.floor(Math.log2(dictionary / DICTIONARY));
/** The 32nds a dictionary adds to its power of two. Any at all make it a RAR 7 stream, whose tables hold 446 symbols. */
const fraction = (member) => Math.floor(((member.dictionary ?? DICTIONARY) / DICTIONARY / 2 ** steps(member) - 1) * 32);

/** The Worker decodes an archive in slices only with a `checksum`. */
function rar5({ members, volumes = 1, names = 4, checksum, archive }) {
  const plain = (index) => content(members[index], archive, index);
  const packed = members.map((member, index) => member.stored ? plain(index) : rar5Stream(plain(index), member.filter, fraction(member) ? 446 : 430, member.block));
  const total = packed.reduce((sum, data) => sum + data.length, 0);
  const room = Math.ceil(total / volumes);
  const sets = [];
  let member = 0, offset = 0;
  for (let index = 0; index < volumes; index += 1) {
    const last = index + 1 === volumes;
    const out = [Buffer.from("526172211a070100", "hex"),
      rar5Block(vint(1), vint(0), volumes === 1 ? vint(0) : index ? [vint(3), vint(index)] : vint(1))];
    for (let left = room; member < members.length && (left > 0 || last);) {
      const { size, stored, solid } = members[member];
      const data = packed[member].subarray(offset, last ? undefined : offset + left);
      const before = offset > 0, after = offset + data.length < packed[member].length;
      const compression = (fraction(members[member]) ? 1 : 0) | (solid && member ? 0x40 : 0) | (stored ? 0 : 3 << 7)
        | steps(members[member]) << 10 | fraction(members[member]) << 15;
      const name = Buffer.from(named(member, names, "m"));
      // A piece that continues in the next volume has the checksum of its packed bytes.
      const crc = checksum ? u32(crc32(after ? data : stored ? packed[member] : plain(member))) : [];
      out.push(rar5Block(vint(2), vint(2 | (before ? 8 : 0) | (after ? 16 : 0)), vint(data.length), vint(checksum ? 4 : 0), vint(size), vint(0x20), crc,
        vint(compression), vint(0), vint(name.length), name), data);
      left -= data.length;
      offset += data.length;
      if (!after) { member += 1; offset = 0; } else break;
    }
    out.push(rar5Block(vint(5), vint(0), vint(last ? 0 : 1)));
    sets.push(Buffer.concat(out));
  }
  return sets;
}

function rar4Block(kind, flags, ...fields) {
  const body = join(kind, u16(flags), u16(7 + join(fields).length), fields);
  return join(u16(crc32(body)), body);
}

/**
 * A PPMd block that ends at once. In a fresh model all 257 slots are equally likely, so the first four bytes select
 * symbol 2, the escape, and then symbol 0, which ends the block. The range coder reads two more bytes by then.
 */
function emptyPpmd(arena, order) {
  const slot = Math.floor(0xffffffff / 257);
  const code = Buffer.alloc(4);
  code.writeUInt32BE(2 * slot + Math.floor(slot / 261 / 2));
  return join(0x80 | 0x20 | order - 1, arena - 1, code, Buffer.alloc(2));
}

/** A RAR4 LZ block that decodes to `data`. Its literals take 8 bits, so the archive is as large as its output. */
function rar4Lz(data) {
  const bits = new Bits();
  bits.put(0, 2);
  const lengths = { 1: [0, 2], 8: [1, 2], 19: [2, 2], 0: [6, 3], 9: [7, 3] };
  for (let symbol = 0; symbol < 20; symbol += 1) bits.put(lengths[symbol]?.[1] ?? 0, 4);
  const length = (symbol, times = 1) => { for (let index = 0; index < times; index += 1) bits.put(...lengths[symbol]); };
  const zeros = (count) => { length(19); bits.put(count - 11, 7); };
  length(8, 254); length(9, 3); zeros(41); length(9);
  // Two codes each in the distance, low distance and length tables.
  for (const symbols of [60, 17, 28]) { length(1, 2); zeros(symbols - 2); }
  return Buffer.concat([append(bits, data), Buffer.alloc(1)]);
}

/** Each member starts a PPMd model of every size in `arenas`, in MiB, and keeps the last one while it decodes an LZ block. */
function rar4({ members, names = 2, archive }) {
  const out = [Buffer.from("526172211a0700", "hex"), rar4Block(0x73, 0, Buffer.alloc(6))];
  members.forEach((member, index) => {
    const { size, arenas = [], order = 16, stored } = member;
    const plain = content(member, archive, index);
    const data = stored ? plain : join(arenas.map((arena) => emptyPpmd(arena, order)), rar4Lz(plain));
    const name = Buffer.from(named(index, names, "m"));
    out.push(rar4Block(0x74, 0x8000 | 6 << 5, u32(data.length), u32(size), 2, u32(crc32(plain)), u32(0), 29, stored ? 0x30 : 0x33,
      u16(name.length), u32(0x20), name), data);
  });
  out.push(rar4Block(0x7b, 0x4000));
  return Buffer.concat(out);
}

/** `split` puts the central directory in a second volume. */
function zip({ entries, size, method = 0, nameLength = 8, extraLength = 0, commentLength = 0, split, content: kind }) {
  const locals = [], central = [];
  let offset = 0;
  const plain = content({ size, content: kind });
  const packed = method === 8 ? deflateRawSync(plain, { level: 1 }) : plain;
  const checksum = crc32(plain);
  for (let index = 0; index < entries; index += 1) {
    const name = Buffer.from(named(index, nameLength, "z"));
    const extra = extraLength >= 4 ? join(u16(0x9999), u16(extraLength - 4), Buffer.alloc(extraLength - 4)) : Buffer.alloc(0);
    const shared = join(u16(20), u16(0), u16(method), u32(0x21), u32(checksum), u32(packed.length), u32(size), u16(name.length));
    locals.push(join(0x50, 0x4b, 3, 4, shared, u16(0), name), packed);
    central.push(join(0x50, 0x4b, 1, 2, u16(20), shared, u16(extra.length), u16(commentLength), u16(0), u16(0), u32(0), u32(offset), name, extra,
      Buffer.alloc(commentLength, 0x63)));
    offset += locals.at(-2).length + packed.length;
  }
  const directory = Buffer.concat(central);
  const disk = Number(Boolean(split));
  const end = join(0x50, 0x4b, 5, 6, u16(disk), u16(disk), u16(entries), u16(entries), u32(directory.length), u32(split ? 0 : offset), u16(0));
  return split ? [Buffer.concat(locals), Buffer.concat([directory, end])] : Buffer.concat([...locals, directory, end]);
}

function tar({ members, size, metadata = 0, names = 0 }) {
  const out = [];
  const header = (name, length, type) => {
    const block = Buffer.alloc(512);
    block.write(name, 0); block.write("0000644\0", 100); block.write("0000000\0", 108); block.write("0000000\0", 116);
    block.write(`${length.toString(8).padStart(11, "0")}\0`, 124); block.write("00000000000\0", 136);
    block.write("        ", 148); block.write(type, 156); block.write("ustar\0" + "00", 257);
    block.write(`${block.reduce((sum, byte) => sum + byte, 0).toString(8).padStart(6, "0")}\0 `, 148);
    return block;
  };
  const pad = (length) => Buffer.alloc(length + 511 & ~511);
  for (let index = 0; index < members; index += 1) {
    for (const [key, value] of [["comment", "c".repeat(metadata)], ["path", names ? named(index, names, "m") : ""]]) {
      if (!value) continue;
      const record = Buffer.from(`${key}=${value}\n`);
      const text = Buffer.concat([Buffer.from(`${record.length + 5} `.padStart(5, "0")), record]);
      const body = pad(text.length); text.copy(body);
      out.push(header("pax", text.length, "x"), body);
    }
    out.push(header(`m${index}`, size, "0"), pad(size));
  }
  return Buffer.concat([...out, Buffer.alloc(1024)]);
}

/** A volume is a Buffer, or `{ size, head, fill }` for a large one whose bytes after `head` come from `fill(offset, bytes)`. */
export const sizeOf = (volume) => volume.size ?? volume.length;

export function slice(volume, offset, length) {
  const bytes = new Uint8Array(length);
  if (volume.size === undefined) bytes.set(volume.subarray(offset, offset + length));
  else {
    volume.fill?.(offset, bytes);
    if (offset < volume.head.length) bytes.set(volume.head.subarray(offset, offset + length));
    const tail = volume.size - (volume.tail?.length ?? 0);
    if (volume.tail && offset + length > tail) {
      const from = Math.max(offset, tail);
      bytes.set(volume.tail.subarray(from - tail, offset + length - tail), from - offset);
    }
  }
  return bytes.buffer;
}

const FORMATS = { sevenZip, rar5, rar4, zip, tar };
/** A plan with runs of equal members, blocks and coders written once, as `{ times, ...item }`. */
export function pack(value) {
  if (!Array.isArray(value)) return value && typeof value === "object" ? Object.fromEntries(Object.entries(value).map(([key, item]) => [key, pack(item)])) : value;
  const runs = [];
  for (const item of value.map(pack)) {
    const text = JSON.stringify(item);
    if (runs.at(-1)?.text === text && typeof item === "object") runs.at(-1).times += 1; else runs.push({ text, item, times: 1 });
  }
  return runs.map(({ item, times }) => times === 1 ? item : { times, ...item });
}

export function unpack(value) {
  if (Array.isArray(value)) return value.flatMap(({ times = 1, ...item }) => Array(times).fill(unpack(item)));
  return value && typeof value === "object" ? Object.fromEntries(Object.entries(value).map(([key, item]) => [key, Array.isArray(item) && typeof item[0] !== "object" ? item : unpack(item)])) : value;
}

/** The name of file `index`, as each format writes it. */
const NAMES = {
  sevenZip: ({ nameLength = 4 }, index) => named(index, nameLength, "a"),
  rar5: ({ names = 4 }, index) => named(index, names, "m"),
  rar4: ({ names = 2 }, index) => named(index, names, "m"),
  zip: ({ nameLength = 8 }, index) => named(index, nameLength, "z"),
  tar: ({ names }, index) => names ? named(index, names, "m") : `m${index}`,
};
/** The path and the SHA-256 of every file in an archive. */
export function contents({ members, blocks, entries, archive, format, ...plan }) {
  const files = members?.length ? members : blocks ?? Array(entries ?? members).fill(plan);
  const known = new Map();
  return files.map((file, index) => {
    const key = file.content === "mixed" ? index : `${file.size} ${file.content}`;
    if (!known.has(key)) known.set(key, createHash("sha256").update(content(file, archive, index)).digest("hex"));
    return [NAMES[format](plan, index), known.get(key)];
  });
}

/** The volumes of one archive. `archive` is its number in the job. */
export function build({ format, ...plan }) { return [FORMATS[format](plan)].flat(); }
