import { createHash } from "node:crypto";
import { crc32 } from "node:zlib";

export function par2Index(files, blockSize = 4096, recovery = false) {
  const md5 = (...parts) => createHash("md5").update(Buffer.concat(parts)).digest();
  const u32 = (value) => { const bytes = Buffer.alloc(4); bytes.writeUInt32LE(value); return bytes; };
  const u64 = (value) => { const bytes = Buffer.alloc(8); bytes.writeBigUInt64LE(BigInt(value)); return bytes; };
  const sum = Buffer.alloc(blockSize);
  const described = files.map(([name, body]) => {
    const head = md5(body.subarray(0, 16 * 1024));
    const label = Buffer.from(name);
    const id = md5(head, u64(body.length), label);
    const slices = [];
    for (let at = 0; at < body.length; at += blockSize) {
      const slice = Buffer.alloc(blockSize);
      body.copy(slice, 0, at, Math.min(at + blockSize, body.length));
      slices.push(md5(slice), u32(crc32(slice)));
      if (recovery) slice.forEach((byte, position) => { sum[position] ^= byte; });
    }
    const padding = Buffer.alloc((4 - (label.length % 4)) % 4);
    return { id, description: Buffer.concat([id, md5(body), head, u64(body.length), label, padding]),
      checksums: Buffer.concat([id, ...slices]) };
  });
  const main = Buffer.concat([u64(blockSize), u32(files.length),
    ...described.map(({ id }) => id).sort(Buffer.compare)]);
  const set = md5(main);
  const packet = (type, body) => {
    const tail = Buffer.concat([set, Buffer.from(type, "latin1"), body]);
    return Buffer.concat([Buffer.from("PAR2\0PKT", "latin1"), u64(64 + body.length), md5(tail), tail]);
  };
  // The recovery slice with exponent 0 is the XOR of all source slices.
  const repair = recovery ? [packet("PAR 2.0\0RecvSlic", Buffer.concat([u32(0), sum]))] : [];
  return Buffer.concat([...repair, packet("PAR 2.0\0Main\0\0\0\0", main), ...described.flatMap(({ description, checksums }) =>
    [packet("PAR 2.0\0FileDesc", description), packet("PAR 2.0\0IFSC\0\0\0\0", checksums)])]);
}
