import "./ran.mjs";
import assert from "node:assert/strict";
import { createCipheriv, createHash, createHmac, generateKeyPairSync, randomBytes, sign } from "node:crypto";
import { mkdir, readFile, realpath, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { setTimeout } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { crc32, gzipSync } from "node:zlib";
import { par2Index } from "./par2-index.mjs";
import { migrate } from "./migrations.mjs";
import { catalogDelayMs } from "./archive-catalog-fixture.mjs";
import { extractedScopeFiles } from "./extracted-scopes-fixture.mjs";
import { checkServerStats } from "./server-stats.mjs";
import { promisedBytesSmoke } from "./promised-bytes.mjs";
import { groups, manual, parts as groupParts } from "./groups.mjs";
import { publishClaimSmoke } from "./publish-claim.mjs";
import { manifestDelayMs, manifestSizes } from "./sfv-manifest-fixture.mjs";
import { laneUploadsSmoke } from "./lane-uploads.mjs";
import { abortCanary, installStagingAbortFaults, journalCanary, stagingAbortFixture } from "./staging-abort-fixture.mjs";

if (process.argv[3] === "paused") {
  // These cases start Workers of their own.
  const { assertPausedDownloads } = await import("./paused-download.mjs");
  await assertPausedDownloads();
  process.exit();
}

const shard = process.argv[3] ?? "all";
if (!["all", ...groups, ...Object.keys(groupParts), ...manual].includes(shard)) {
  throw new Error(`Unknown workerd smoke shard: ${shard}`);
}
if (shard === "all" || shard === "operations") {
  await import("./maintenance.mjs");
  const { assertCorrectedPassword } = await import("./corrected-password.mjs");
  await assertCorrectedPassword(process.argv[2]);
  await import("./warnings-batch.mjs");
  const { assertConnectionLimit } = await import("./connection-limit.mjs");
  // Waits for the real retry delays, so it runs beside the other checks.
  const refused = assertConnectionLimit(process.argv[2], true);
  refused.catch(() => {});
  await assertConnectionLimit(process.argv[2]);
  const { assertStoppedLogin } = await import("./stopped-login.mjs");
  await assertStoppedLogin(process.argv[2]);
  const { assertArticleBatches } = await import("./article-batches.mjs");
  await assertArticleBatches(process.argv[2]);
  const { assertLaneAccount } = await import("./lane-account.mjs");
  await assertLaneAccount(process.argv[2]);
  const { assertSocketMarker } = await import("./socket-marker.mjs");
  await assertSocketMarker(process.argv[2]);
  const { assertStoppedPolicy } = await import("./stopped-policy.mjs");
  await assertStoppedPolicy(process.argv[2]);
  await import("../../par2-repair/tests/analytics.mjs");
  const { assertLeaseRollout } = await import("./lease-rollout.mjs");
  await assertLeaseRollout(process.argv[2]);
  await refused;
}
if (shard === "all" || shard === "queue") {
  await import("./access-key-failures.mjs");
  await import("./queue-handover.mjs");
  await import("./queue-observation.mjs");
  await import("./notify-tail.mjs");
  await import("./settings-decode.mjs");
  await import("./rss-mirrors.mjs");
  await import("./rss-skip.mjs");
  const { assertCleanupBatch } = await import("./cleanup-batch.mjs");
  await assertCleanupBatch(process.argv[2]);
  const { assertCleanupRetry } = await import("./cleanup-retry.mjs");
  await assertCleanupRetry(process.argv[2]);
  const { assertWebhookTail } = await import("./webhook-tail.mjs");
  await assertWebhookTail(process.argv[2]);
  const { assertStagingFinish } = await import("./staging-finish.mjs");
  await assertStagingFinish(process.argv[2]);
  await import("./workflow-launch.mjs");
}
if (shard === "all" || shard === "archives") await import("./rar5-cleanup-fanout.mjs");

const { Miniflare, convertV4MiniflareOptions } = createRequire(await realpath(process.argv[2]))("miniflare");
const root = new URL("../", import.meta.url);
const repair = new URL("../../par2-repair/", import.meta.url);
const egress = new URL("../../egress/", import.meta.url);
const fixture = new URL("../../../crates/", import.meta.url);
const read = (base, path) => readFile(new URL(path, base));

async function modules(base, entry, build = "build") {
  const files = [
    ["ESModule", `${build}/index.js`],
    ["CompiledWasm", `${build}/index_bg.wasm`],
  ];
  if (entry !== `${build}/index.js`) files.unshift(["ESModule", entry]);
  return Promise.all(files.map(async ([type, path]) => ({
    type, path: fileURLToPath(new URL(path, base)), contents: await read(base, path),
  })));
}

const empty = Buffer.from("plain fixture");
const parts = new Map([
  ["<alpha>", ["alpha.bin", Buffer.from("12345678XXXXXXXxZ")]],
  ["<par2>", ["set.par2", await read(fixture, "par2/fixtures/set.par2")]],
  ["<recovery>", ["set.vol1+3.par2", await read(fixture, "par2/fixtures/set.vol1+3.par2")]],
  ["<zip>", ["encrypted.zip", await read(fixture, "unpack/fixtures/encrypted.zip")]],
  ["<plain>", ["plain.txt", empty]],
  ["<paused>", ["paused.txt", empty]],
  ["<cancelled>", ["cancelled.txt", empty]],
]);
const quarantineExtras = Array.from({ length: 6 }, (_, index) => {
  const id = `retain-${index}`;
  parts.set(`<${id}>`, [`extra-${index}.txt`, Buffer.from(`retained bytes ${index}`)]);
  return id;
});
const singlesPublish = "Singles publish journal";
const singlesPublishIds = Array.from({ length: 8 }, (_, index) => {
  const id = `single-publish-${index}`;
  parts.set(`<${id}>`, [`single-${index}.txt`, Buffer.from(`single publish bytes ${index}`)]);
  return id;
});

const rarPart1 = await read(root, "tests/fixtures/large.part00001.rar");
const rarPart2 = await read(root, "tests/fixtures/large.part00002.rar");
const damagedPart2 = Buffer.from(rarPart2);
damagedPart2[200] ^= 0x80;
parts.set("<rar-first>", ["e6347ce0b6ab4b82a1b6f168", rarPart1]);
parts.set("<rar-last>", ["e0d4148a1a954d0db92bfd0f", rarPart2]);
parts.set("<rar-damaged>", ["e0d4148a1a954d0db92bfd0f", damagedPart2]);
parts.set("<rar-repair-first>", parts.get("<rar-first>"));
parts.set("<rar-parity>", ["049112b805304a6ea293b04f", await read(root, "tests/fixtures/volume.par2")]);
parts.set("<rar-recovery>", ["2d52092be0024b789f4bd12f", await read(root, "tests/fixtures/volume.vol0+6.par2")]);
parts.set("<dictionary-7z>", ["history.7z", await read(fixture, "unpack/fixtures/history-1024.7z")]);
parts.set("<rar-literals>", ["mixed.rar", await read(root, "tests/fixtures/mixed.rar")]);
parts.set("<rar-resume>", ["resume.rar", await read(root, "tests/fixtures/resume.rar")]);
parts.set("<feed>", ["feed.txt", empty]);
const earlyZips = [["first.zip", storedZip([["first.txt", Buffer.from("published early")]])],
  ["second.zip", storedZip([["second.txt", Buffer.from("published after verification")]])]];
const film = Buffer.from(Array.from({ length: 20000 }, (_, i) => (i * 31 + 7) % 251));
const corruptCopy = Buffer.from(film);
corruptCopy[18000] ^= 0xff;
parts.set("<corrupt-copy>", ["5c0e8a2f9d4b4f71a3e6b2d8", corruptCopy]);
// The film itself. It was damaged on the way, in an article without a checksum.
parts.set("<spoiled-film>", ["5c0e8a2f9d4b4f71a3e6b2d8", corruptCopy, 0, film.length, crc32(film), false]);
parts.set("<swap-par2>", ["swap.par2", await read(root, "tests/fixtures/swap.par2")]);
parts.set("<swap-recovery>", ["swap.vol0+2.par2", await read(root, "tests/fixtures/swap.vol0+2.par2")]);
parts.set("<early-first>", earlyZips[0]);
parts.set("<early-second>", earlyZips[1]);
parts.set("<early-par2>", ["early.par2", par2Index(earlyZips)]);
parts.set("<early-partial-par2>", ["partial.par2", par2Index([earlyZips[0]])]);
parts.set("<early-truncated-par2>", ["truncated.par2", par2Index(earlyZips, 8192).subarray(0, 64)]);
const earlyDamaged = Buffer.from(earlyZips[1][1]);
earlyDamaged[30 + "second.txt".length] ^= 1;
parts.set("<early-damaged>", ["second.zip", earlyDamaged]);
const earlyPack = storedZip([["pack.txt", Buffer.from("published before grouping")]]);
parts.set("<early-pack>", ["pack.zip", earlyPack]);
parts.set("<early-pack-alias>", ["Pack.zip", storedZip([["alias.txt", Buffer.from("alias")]])]);
parts.set("<early-pack-par2>", ["pack.par2", par2Index([["pack.zip", earlyPack]])]);
const partialNotes = Buffer.from("covered by the partial PAR2 set");
parts.set("<partial-notes>", ["notes.txt", partialNotes]);
parts.set("<partial-par2>", ["notes.par2", par2Index([["notes.txt", partialNotes]])]);
const sharedBytes = Buffer.from("bytes two PAR2 sets describe");
parts.set("<shared-a>", ["a.bin", sharedBytes]);
parts.set("<shared-a-par2>", ["a.par2", par2Index([["a.bin", sharedBytes]])]);
parts.set("<shared-b-par2>", ["b.par2", par2Index([["b.bin", sharedBytes]])]);
parts.set("<shared-c-par2>", ["c6.par2", par2Index([["c6.bin", sharedBytes]])]);
const splitVolumes = splitZip("split", Buffer.from(Array.from({ length: 6000 }, (_, i) => i % 253)), 3000);
parts.set("<split-first>", splitVolumes[0]);
parts.set("<split-last>", splitVolumes[1]);
const damagedSplit = Buffer.from(splitVolumes[0][1]);
damagedSplit[30 + "split.bin".length + 100] ^= 1;
parts.set("<split-damaged>", [splitVolumes[0][0], damagedSplit]);
parts.set("<split-par2>", ["split.par2", par2Index([splitVolumes[1]])]);
parts.set("<split-index-alias>", ["split.z01", par2Index([splitVolumes[1]])]);
parts.set("<opaque-rar-first>", ["e6347ce0b6ab4b82a1b6f168", rarPart1]);
parts.set("<opaque-rar-last>", ["e0d4148a1a954d0db92bfd0f", rarPart2]);
parts.set("<opaque-rar-par2>", ["first.par2", par2Index([["first.rar", rarPart1]])]);
const aliasHead = Buffer.from(Array.from({ length: 16384 }, (_, i) => (i * 7 + 3) % 251));
const aliasX = Buffer.concat([aliasHead, Buffer.alloc(3616, 0x11)]);
const aliasY = Buffer.concat([aliasHead, Buffer.alloc(3616, 0x22)]);
const queueAliasIds = ["alias-a2-par2", "alias-b2-par2", "alias-c2-par2", "alias-a2", "alias-obfuscated"];
parts.set("<alias-a2>", ["a2.bin", aliasX]);
parts.set("<alias-obfuscated>", ["obfuscated.bin", aliasY]);
parts.set("<alias-a2-par2>", ["a2.par2", par2Index([["a2.bin", aliasX]])]);
parts.set("<alias-b2-par2>", ["b2.par2", par2Index([["b2.bin", aliasX], ["obfuscated.bin", aliasY]])]);
parts.set("<alias-c2-par2>", ["c2.par2", par2Index([["b2.bin", aliasX], ["c2.bin", aliasY]])]);
const casePack = storedZip([["inside.txt", "aliased archive 1"]]);
parts.set("<case-pack>", ["pack.zip", casePack]);
parts.set("<case-pack-par2>", ["pack.par2", par2Index([["pack.zip", casePack]])]);
parts.set("<case-upper-par2>", ["pack-upper.par2", par2Index([["Pack.zip", casePack]])]);
parts.set("<alias-par2>", ["alias.par2", par2Index([["bundle.7z", Buffer.from("first volume")]])]);
parts.set("<feed-sized>", ["sized.txt", Buffer.from("feed payload")]);
parts.set("<following>", ["following.txt", empty]);
parts.set("<zip-list>", parts.get("<zip>"));
parts.set("<zip-remote>", parts.get("<zip>"));
parts.set("<queue-move>", ["move.txt", empty]);
parts.set("<throttle>", ["throttle.bin", Buffer.alloc(384 * 1024)]);
parts.set("<throttle-next>", ["next.txt", empty]);
parts.set("<retry>", ["retry.txt", empty]);
parts.set("<retry-first>", ["retry-parts.bin", Buffer.from("abc"), 0, 6]);
parts.set("<retry-second>", ["retry-parts.bin", Buffer.from("def"), 3, 6]);
parts.set("<tail-first>", ["tail.bin", Buffer.from("abc"), 0, 6]);
parts.set("<tail-second>", ["tail.bin", Buffer.from("def"), 3, 6]);
parts.set("<fresh>", ["fresh.txt", empty]);
parts.set("<aged>", ["aged.txt", empty]);
parts.set("<policy-aged>", ["policy-aged.txt", empty]);
parts.set("<policy-expired>", ["policy-expired.txt", empty]);
parts.set("<policy-outage-required>", ["policy-outage-required.txt", empty]);
parts.set("<policy-outage-optional>", ["policy-outage-optional.txt", empty]);
parts.set("<policy-retry-limit>", ["policy-retry-limit.txt", empty]);
const rawParts = Array.from({ length: 16 }, (_, position) => {
  const size = [130, 251, 173, 211][position % 4] * 1024;
  return Buffer.alloc(size, 65 + position);
});
const rawBytes = rawParts.reduce((total, part) => total + part.length, 0);
const rawName = "raw size=999 part=9.txt";
const rawFrames = new Map();
let rawOffset = 0;
for (const [position, part] of rawParts.entries()) {
  const number = position + 1;
  const newline = position % 2 === 0 ? "\r\n" : "\n";
  const preamble = position % 4 < 2 ? "" : ["Subject: raw fixture", "", ""].join(newline);
  const line = String.fromCharCode(part[0] + 42).repeat(128) + newline;
  const end = rawOffset + part.length;
  const crc = crc32(part).toString(16).padStart(8, "0");
  const frame = Buffer.from(
    preamble
    + `=ybegin part=${number} line=128 size=${rawBytes} name=${rawName}${newline}`
    + `=ypart begin=${rawOffset + 1} end=${end}${newline}`
    + line.repeat(part.length / 128)
    + `=yend size=${part.length} part=${number} pcrc32=${crc}${newline}`, "latin1",
  );
  for (const batchSize of [8, 16]) {
    const id = `<download-raw-${batchSize}-${position}>`;
    rawFrames.set(id, frame);
    parts.set(id, [rawName, part]);
  }
  rawOffset = end;
}
/** One article of a file as it is on the server. `whole` is the checksum of the whole file. */
function yencFrame(name, file, offset, part, number, whole, checked = true) {
  const hex = (checksum) => checksum.toString(16).padStart(8, "0");
  const body = [...part].flatMap((byte) => {
    const coded = (byte + 42) % 256;
    return [0, 10, 13, 61].includes(coded) ? [61, (coded + 64) % 256] : [coded];
  });
  // No range fits a part without bytes, so an empty file is posted without parts.
  if (!file.length) return Buffer.from(`=ybegin line=128 size=0 name=${name}\r\n=yend size=0 crc32=00000000\r\n`);
  return Buffer.concat([
    Buffer.from(`=ybegin part=${number} line=128 size=${file.length} name=${name}\r\n`
      + `=ypart begin=${offset + 1} end=${offset + part.length}\r\n`),
    Buffer.from(body),
    Buffer.from(`\r\n=yend size=${part.length} part=${number}${checked ? ` pcrc32=${hex(crc32(part))}` : ""}${whole === undefined ? "" : ` crc32=${hex(whole)}`}\r\n`),
  ]);
}
const rawYencFaults = new Map([
  ["corrupt", ["raw.txt", 3, "052441c2"]],
  ["wrong-size", ["raw.txt", 4, "352441c2"]],
]);
const rawFaults = [...rawYencFaults.keys(), "truncated", "trailing", "limited"];
for (const fault of rawFaults) parts.set(`<download-raw-${fault}>`, ["raw.txt", Buffer.from("abc")]);
const invalidNameFrame = Buffer.from(
  "=ybegin line=128 size=3 name=../raw.txt\r\n\x8b\x8c\x8d\r\n=yend size=3 crc32=352441c2\r\n",
  "latin1",
);
for (const id of ["<download-raw-invalid-name>", "<download-raw-invalid-name-subject>"]) {
  rawFrames.set(id, invalidNameFrame);
  parts.set(id, ["raw.txt", Buffer.from("abc")]);
}
const rawYencRejectionReferences = new Map();
const cooldownSegments = Array.from({ length: 16 }, (_, position) => `policy-cooldown-${position}`);
for (const [position, segment] of cooldownSegments.entries()) {
  parts.set(`<${segment}>`, ["cooldown.bin", Buffer.from([position]), position, cooldownSegments.length]);
}

function storedZip(files) {
  const local = [];
  const directory = [];
  let offset = 0;
  for (const [name, content] of files) {
    const filename = Buffer.from(name);
    const data = Buffer.from(content);
    const header = Buffer.alloc(30);
    header.writeUInt32LE(0x04034b50);
    header.writeUInt16LE(20, 4);
    header.writeUInt32LE(crc32(data), 14);
    header.writeUInt32LE(data.length, 18);
    header.writeUInt32LE(data.length, 22);
    header.writeUInt16LE(filename.length, 26);
    local.push(header, filename, data);
    const record = Buffer.alloc(46);
    record.writeUInt32LE(0x02014b50);
    record.writeUInt16LE(20, 4);
    header.copy(record, 6, 4, 30);
    record.writeUInt32LE(offset, 42);
    directory.push(record, filename);
    offset += header.length + filename.length + data.length;
  }
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50);
  end.writeUInt16LE(files.length, 8);
  end.writeUInt16LE(files.length, 10);
  end.writeUInt32LE(directory.reduce((sum, record) => sum + record.length, 0), 12);
  end.writeUInt32LE(offset, 16);
  return Buffer.concat([...local, ...directory, end]);
}

function storedTar(name, data, type = 48, end = true) {
  const header = Buffer.alloc(512);
  header.write(name);
  header.write(`${data.length.toString(8).padStart(11, "0")}\0`, 124);
  header.fill(32, 148, 156);
  header[156] = type;
  header.write("ustar\0", 257);
  const checksum = header.reduce((sum, byte) => sum + byte, 0);
  header.write(`${checksum.toString(8).padStart(6, "0")}\0 `, 148);
  return Buffer.concat([header, data, Buffer.alloc((512 - data.length % 512) % 512 + (end ? 1024 : 0))]);
}

const tar = Buffer.concat([
  storedTar("pax", Buffer.from("16 comment=test\n"), 103, false),
  storedTar("nested.zip", storedZip([["message.txt", empty]])),
]);
const unsafeTar = storedTar("../escape.txt", empty);
const damagedZip = storedZip([["message.txt", empty]]);
damagedZip[30 + "message.txt".length] ^= 1;
const transportPacket = Buffer.alloc(188, 0xaa);
transportPacket[0] = 0x47;
parts.set("<bundle-tar>", ["bundle.tar", tar]);
parts.set("<tar-passthrough>", ["passthrough.tar", unsafeTar]);
parts.set("<verify-encrypted>", parts.get("<zip>"));
parts.set("<unsafe-tar>", ["unsafe.tar", unsafeTar]);
parts.set("<bad-checksum-zip>", ["damaged.zip", damagedZip]);
parts.set("<numbered-first>", ["joined.bin.001", Buffer.from("begin ")]);
parts.set("<numbered-second>", ["joined.bin.002", Buffer.from("end")]);
parts.set("<stream-first>", ["clip.part01.ts", transportPacket]);
parts.set("<stream-second>", ["clip.part02.ts", transportPacket]);
parts.set("<sfv-target>", ["file with spaces.txt", empty]);
parts.set("<sfv-ok>", ["files.sfv", Buffer.concat([Buffer.from([59, 233, 13, 10]), Buffer.from(`FILE WITH SPACES.TXT ${crc32(empty).toString(16).padStart(8, "0")}\r\nunknown.txt 00000000\r\n`)])]);
parts.set("<sfv-bad>", ["files.sfv", Buffer.from("file with spaces.txt 00000000\n")]);

const opaqueOne = "0123456789abcdef0123456789abcdef";
const opaqueTwo = "fedcba9876543210fedcba9876543210";
const mkv = Buffer.concat([Buffer.from([0x1a, 0x45, 0xdf, 0xa3]), Buffer.alloc(28, 0xa1)]);
const flac = Buffer.concat([Buffer.from("fLaC"), Buffer.alloc(28, 0xa2)]);
parts.set("<sorted-output>", ["package.zip", storedZip([
  [`wrapper/${opaqueOne}.bin`, mkv],
  [`wrapper/${opaqueOne}.en.srt`, "one subtitle"],
  [`wrapper/${opaqueTwo}.flac`, flac],
  [`wrapper/${opaqueTwo}.nfo`, "two notes"],
  ["wrapper/music/notes.txt", "first notes"],
  ["wrapper/video/notes.txt", "second notes"],
  ["wrapper/sample.mkv", mkv],
  ["wrapper/ending.mp4", "small clip"],
  ["wrapper/payload.EXE", "filtered payload"],
  ["wrapper/bookmark.url", "filtered link"],
])]);
parts.set("<filter-zipped>", ["filter.zip", storedZip([["inner/test.EXE", empty]])]);
parts.set("<filter-plain>", ["keep.mkv", mkv]);
parts.set("<filter-paused>", ["pause.EXE", empty]);
parts.set("<filter-kept>", [opaqueOne, mkv]);
parts.set("<healthy-obfuscated-index>", ["masked.par2", parts.get("<par2>")[1]]);
parts.set("<password-pause>", parts.get("<zip>"));
parts.set("<password-title>", parts.get("<zip>"));
parts.set("<password-continue>", parts.get("<zip>"));
parts.set("<alpha-good>", ["alpha.bin", Buffer.from("12345678abcdefghZ")]);
parts.set("<beta-good>", ["beta.bin", Buffer.from("ABCDEFGHijk")]);
// The first article of beta.bin.
parts.set("<beta-head>", ["beta.bin", Buffer.from("ABC"), 0, 11]);
parts.set("<recovery-cancel>", parts.get("<recovery>"));
parts.set("<processing-cancel>", ["processing.txt", empty]);
parts.set("<post-extract-parity>", ["nested-parity.zip", storedZip([
  ["content/ALPHA.BIN", parts.get("<alpha>")[1]],
  ["content/set.par2", parts.get("<par2>")[1]],
  ["content/set.vol1+3.par2", parts.get("<recovery>")[1]],
])]);
const directPauseMembers = new Map([
  ["first", Buffer.from("first archive crosses a volume boundary")],
  ["second", Buffer.from("second archive crosses a volume boundary")],
]);
for (const [stem, member] of directPauseMembers) {
  for (const [name, data] of splitZip(stem, member, 50)) {
    parts.set(`<direct-pause-${name}>`, [name, data]);
  }
}
parts.set("<direct-pause-tail>", ["tail.txt", empty]);
parts.set("<nested-leaf>", ["leaf.txt", empty]);
const sampleSegments = 20;
const sampleSegmentBytes = 65_536;
const sampleFile = Buffer.from(Array.from({ length: 19 * sampleSegmentBytes + 12_345 }, (_, i) => (i * 131 + (i >> 9)) % 251));
for (let number = 1; number <= sampleSegments; number += 1) {
  const offset = (number - 1) * sampleSegmentBytes;
  parts.set(`<sample-${number}>`, ["known.bin", sampleFile.subarray(offset, offset + sampleSegmentBytes), offset, sampleFile.length]);
}
const sampleIndex = (numbers) => `<?xml version="1.0" encoding="utf-8"?>\n<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">`
  + `<file poster="fixture" date="1" subject='Known file [1/1] - "known.bin" yEnc (1/20)'><groups><group>alt.test</group></groups><segments>`
  + numbers.map((number) => `<segment bytes="${parts.get(`<sample-${number}>`)[1].length}" number="${number}">sample-${number}</segment>`).join("")
  + `</segments></file></nzb>\n`;
const articleGates = new Map();
let counterWrites;
const sampleFailure = { fault: undefined, log: [], hooks: [] };

const subjects = new Map([
  ["rar-first", "large.part00001.rar"],
  ["rar-repair-first", "large.part00001.rar"],
  ["rar-last", "large.part00002.rar"],
  ["rar-damaged", "large.part00002.rar"],
  ["healthy-obfuscated-index", "set.par2"],
  ["unavailable-recovery", "set.vol10+3.par2"],
  ["recovery-cancel", "set.vol1+3.par2"],
  ["missing-alpha", "alpha.bin"],
  ["early-pack-alias", "other.zip"],
]);
const postedAt = new Map();

function index(ids, password = "") {
  return `<nzb><head>${password}</head>${ids.map((file) => {
    const articles = [file].flat();
    const name = subjects.get(articles[0]) ?? parts.get(`<${articles[0]}>`)?.[0] ?? "beta.bin";
    const segments = articles.map((id, position) => (
      `<segment bytes="${parts.get(`<${id}>`)?.[1].length ?? 11}" number="${position + 1}">${id}</segment>`
    )).join("");
    return `<file poster="fixture" date="${postedAt.get(articles[0]) ?? 1}" subject='"${name}" yEnc'><groups><group>alt.test</group></groups><segments>${segments}</segments></file>`;
  }).join("")}</nzb>`;
}

parts.set("<nested-child>", ["child.nzb", Buffer.from(index(["nested-leaf"]))]);
const nestedSiblings = [["container.nzb", index(["nested-child"])]];
for (const name of ["fourth", "second", "third"]) {
  const article = "nested-" + name;
  parts.set(`<${article}>`, [`${name}.txt`, empty]);
  nestedSiblings.push([`${name}.nzb`, index([article])]);
}
parts.set("<nested-parent>", ["wrapper.zip", storedZip(nestedSiblings)]);
parts.set("<nested-malformed>", ["malformed-wrapper.zip", storedZip([
  nestedSiblings[0], ["invalid.nzb", "<invalid>"], nestedSiblings[2],
])]);
parts.set("<nested-duplicate>", ["duplicate-wrapper.zip", storedZip([
  ["a-new.nzb", index(["nested-leaf"])], ["z-existing.nzb", index(["nested-child"])],
])]);

const largeBytes = Number(process.env.NZB_SMOKE_BYTES || 20 * 1024 * 1024 + 13);
const segmentBytes = (largeBytes > 1024 ** 3 ? 1536 : 768) * 1024 + 137;
const filler = Buffer.alloc(segmentBytes, 0x61);
const partBytes = 16 * 1024 * 1024;
const sfvLarge = Buffer.alloc(partBytes + 53, 0x61);
sfvLarge.fill(0x62, partBytes);
const sfvSmall = Buffer.alloc(20 * 1024 + 17, 0x63);
const sfvReads = new Map();
const sfvManifestReads = new Map();
const extractedScopeReads = new Map();
const stagedChangeReads = new Map();
let slowRetention = false;
let simulatedFailures = 0;
let releasePaused;
let releaseCancelled;
let releaseRarVolume;
// Articles that the provider holds back until a test lets them go.
const held = new Map();
const earlyReads = [];
const stagedHeads = [];
const checkpointReads = [];
let releaseRecovery;
let releasePublish;
let releaseInterruptedPublish;
const calls = [];
const statCalls = [];
const rawBatches = [];
const notifications = [];
const throttleTimes = [];
const peerBatchRequests = [];
let activePeerBatches = 0;
let peakPeerBatches = 0;
let quotaRaceCharged;
let quotaRaceOpen = false;
let switchedOff;
let serverOnAgain = false;
const rejectedFeedItems = [];
let retryArticleAvailable = false;
let articleFailures = 0;
let rejectedCooldownBatches = 0;
const pauseManifests = new Map();

function multipartSize(prefix) {
  if (prefix === "double-rollback" || prefix === "dbl0") return 3 * partBytes + 13;
  if (prefix === "relabeldone") return partBytes + 13;
  return prefix === "relabel" ? 2 * partBytes + 13 : largeBytes;
}

function largeIndex(prefix = "large") {
  const bytes = multipartSize(prefix);
  const segments = Array.from({ length: Math.ceil(bytes / segmentBytes) }, (_, i) => {
    const length = Math.min(segmentBytes, bytes - i * segmentBytes);
    return `<segment bytes="${length}" number="${i + 1}">${prefix}-${i}</segment>`;
  });
  return `<nzb><file poster="fixture" date="1" subject="Multipart fixture"><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file></nzb>`;
}

const spannedMember = randomBytes(34 * 1024 * 1024);
const spannedVolumes = splitZip("spanned", spannedMember, 33 * 1024 * 1024 + 5);

function splitZip(stem, member, split) {
  const whole = storedZip([[`${stem}.bin`, member], ["after.txt", empty]]);
  const directory = whole.indexOf(Buffer.from("PK\x01\x02", "latin1"), 30 + stem.length + 4 + member.length);
  const second = whole.indexOf(Buffer.from("PK\x01\x02", "latin1"), directory + 4);
  const eocd = whole.lastIndexOf(Buffer.from("PK\x05\x06", "latin1"));
  whole.writeUInt16LE(1, second + 34);
  whole.writeUInt32LE(whole.readUInt32LE(second + 42) - split, second + 42);
  whole.writeUInt16LE(1, eocd + 4);
  whole.writeUInt16LE(1, eocd + 6);
  whole.writeUInt32LE(directory - split, eocd + 16);
  return [[`${stem}.z01`, whole.subarray(0, split)], [`${stem}.zip`, whole.subarray(split)]];
}
let spannedFailures = 0;

function spannedIndex(prefix = "spanned") {
  const files = spannedVolumes.map(([name, data], volume) => {
    const segments = Array.from({ length: Math.ceil(data.length / segmentBytes) }, (_, i) => {
      const length = Math.min(segmentBytes, data.length - i * segmentBytes);
      return `<segment bytes="${length}" number="${i + 1}">${prefix}-${volume}-${i}</segment>`;
    });
    return `<file poster="fixture" date="1" subject='"${name}" yEnc'><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file>`;
  });
  return `<nzb>${files.join("")}</nzb>`;
}

function segment(id) {
  const sfvSegment = /^<(sfvproof-(?:matched|legacy)-large\.bin)-(\d+)>$/.exec(id);
  if (sfvSegment) {
    const [, name, part] = sfvSegment;
    const offset = Number(part) * segmentBytes;
    return [name, sfvLarge.subarray(offset, offset + segmentBytes), offset, sfvLarge.length];
  }
  const spannedId = /^<spanned[a-z]*-(\d+)-(\d+)>$/.exec(id);
  if (spannedId) {
    const [volume, index] = spannedId.slice(1).map(Number);
    const [name, data] = spannedVolumes[volume];
    const offset = index * segmentBytes;
    return [name, data.subarray(offset, offset + segmentBytes), offset, data.length];
  }
  const largeSegment = /^<(large|abort-fixture|receipt-ok|receipt-changed|legacy|stripped|relabel|relabeldone|double-rollback|dbl0)-(\d+)>$/.exec(id);
  if (!largeSegment) return parts.get(id);
  const bytes = multipartSize(largeSegment[1]);
  const offset = Number(largeSegment[2]) * segmentBytes;
  return ["large.bin", filler.subarray(0, Math.min(segmentBytes, bytes - offset)), offset, bytes];
}

async function articles(request) {
  if (new URL(request.url).pathname === "/provider") {
    return (await mf.getWorker("provider-controls")).fetch(request);
  }
  const { ids, server, stat, opaque_names, posted_at } = await request.json();
  if (!stat && ids.some((id) => id.startsWith("<latin1-direct-"))) {
    assert.equal(opaque_names, true);
  }
  if (slowRetention && server === 1) {
    await setTimeout(4_500);
    if (Date.now() / 1000 - posted_at > 30 * 86_400) return new Response(null, { status: 204 });
  }
  if (ids.includes("<missing-preflight>")) preflightReferences.add(request.headers.get("x-request-id"));
  if (server === 1 && ids.includes("<policy-cooldown-0>")) {
    rejectedCooldownBatches += 1;
    return new Response("Cooling down", { status: 503 });
  }
  if (!quotaRaceOpen && server === 1 && ids.some((id) => (
    id.startsWith("<quota-running-") && Number(id.slice(15, -1)) > 16
  ))) {
    quotaRaceCharged ??= (async () => {
      const db = await mf.getD1Database("DB", "control");
      return db.prepare("UPDATE server_transfer_daily SET bytes = bytes + 900 WHERE host = ? AND port = 563")
        .bind("news.example.net").run();
    })();
    await quotaRaceCharged;
    return new Response("Provider transfer quota is reached", { status: 423 });
  }
  if (!serverOnAgain && ids.includes("<switched-off-17>")) {
    // The lane read the settings before this, so it still asks. The provider object refuses it.
    switchedOff ??= api("/api/settings").then((settings) => {
      settings.servers[server].enabled = false;
      return api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
    });
    await switchedOff;
    return new Response(null, { status: 204 });
  }
  if (server === 1 && ids.some((id) => id.startsWith("<quota-wave-"))) {
    return new Response("Provider transfer quota is reached", { status: 423 });
  }
  if (ids.some((id) => id.startsWith("<peer-"))) {
    peerBatchRequests.push([server, ids.length]);
    activePeerBatches += 1;
    peakPeerBatches = Math.max(peakPeerBatches, activePeerBatches);
    await setTimeout(50);
    activePeerBatches -= 1;
  }
  if (stat || ids.some((id) => id.startsWith("<download-raw-"))) {
    if (stat) for (const id of ids) statCalls.push([id, server]);
    else for (const id of ids) calls.push([id, server]);
    const fault = rawFaults.find((name) => ids.includes(`<download-raw-${name}>`));
    const [name, size, crc] = rawYencFaults.get(fault) ?? ["raw.txt", 3, "352441c2"];
    const single = Buffer.from(
      `=ybegin line=128 size=3 name=${name}\r\n\x8b\x8c\x8d\r\n=yend size=${size} crc32=${crc}\r\n`, "latin1",
    );
    if (!stat && rawYencFaults.has(fault)) {
      const references = rawYencRejectionReferences.get(fault) ?? [];
      references.push(request.headers.get("x-request-id"));
      rawYencRejectionReferences.set(fault, references);
    }
    if (!stat) {
      for (const id of ids) {
        if (id.startsWith("<download-raw-yenc-") || id === "<download-raw-invalid-name>") {
          const references = rawYencRejectionReferences.get(id) ?? [];
          references.push(request.headers.get("x-request-id"));
          rawYencRejectionReferences.set(id, references);
        }
      }
    }
    const present = stat ? ids.flatMap((id, i) => parts.has(id) ? [i] : []) : [];
    const frames = ids.map((id) => stat || rawFrames.get(id) === null ? null : rawFrames.get(id) ?? single);
    const payloads = frames.filter(Boolean);
    if (!stat && !fault) rawBatches.push(payloads.map((frame) => frame.length));
    const wireBytes = payloads.reduce((sum, frame) => sum + frame.length, 0);
    const header = Buffer.from(JSON.stringify({
      batch: {
        articles: frames.map((frame) => frame && (fault === "limited" ? 2 * 1024 ** 2 + 1 : frame.length)),
        wire_bytes: wireBytes,
        wire_ms: 1,
        present,
      },
      counters: {
        bytes: wireBytes,
        articles_ok: 0,
        articles_missing: stat ? 0 : frames.filter((frame) => frame === null).length,
        errors: 0,
      },
    }));
    const length = Buffer.alloc(4);
    length.writeUInt32LE(header.length);
    let body = Buffer.concat([length, header, ...payloads]);
    if (!stat && fault === "truncated") body = body.subarray(0, -1);
    if (!stat && fault === "trailing") body = Buffer.concat([body, Buffer.from("\n")]);
    return new Response(body, { headers: { "x-raw-articles": "1" } });
  }
  for (const id of ids) calls.push([id, server]);
  for (const id of ids) {
    const refused = await articleGates.get(id)?.();
    if (refused instanceof Response) return refused;
  }
  if (ids.some((id) => id.startsWith("<sample-"))) {
    const fault = sampleFailure.fault?.(ids, server);
    for (const id of ids) sampleFailure.log.push({ article: id, server, outcome: fault ?? (parts.has(id) ? "ok" : "missing") });
    if (fault === "dropped") throw new Error("fixture connection reset");
    if (fault) return new Response("Article batch unavailable", { status: 502 });
  }
  const pauseBoundary = ids.find((id) => id === "<direct-pause-second.zip>" || id === "<direct-pause-tail>");
  if (pauseBoundary) {
    const bucket = await mf.getR2Bucket("STAGING", "control");
    pauseManifests.set(pauseBoundary, (await bucket.list()).objects.map(({ key }) => key));
  }
  if (ids.some((id) => id.startsWith("<throttle"))) throttleTimes.push(Date.now());
  for (const id of ids) {
    held.get(id)?.reached.resolve();
    await held.get(id)?.released.promise;
  }
  if (ids.includes("<rar-last>") && server === 1) {
    await new Promise((resolve) => { releaseRarVolume = resolve; });
  }
  if (ids.includes("<paused>") || ids.includes("<compat-yield>")) await new Promise((resolve) => { releasePaused = resolve; });
  if (ids.includes("<cancelled>")) await new Promise((resolve) => { releaseCancelled = resolve; });
  if (ids.includes("<recovery-cancel>") && !releaseRecovery) {
    await new Promise((resolve) => { releaseRecovery = resolve; });
  }
  if (ids.includes("<spanned-0-30>") && spannedFailures < 2) {
    spannedFailures += 1;
    return new Response("temporary fixture failure", { status: 502 });
  }
  if (ids.includes("<large-23>") && simulatedFailures < 2) {
    simulatedFailures += 1;
    return new Response("temporary fixture failure", { status: 502 });
  }
  if (server === 1 && ids.some((id) => ["<feed>", "<policy-outage-required>", "<policy-outage-optional>"].includes(id))) {
    return new Response("Cooling down", { status: 503 });
  }
  if (server === 1 && ids.includes("<policy-retry-limit>")) return new Response("Temporary provider failure", { status: 502 });
  const segments = ids.map((id) => {
    if ((id === "<retry>" && !retryArticleAvailable) || (server === 0 && id === "<policy-cooldown-15>")) return null;
    if ((server === 0 && id === "<partial-peers-0>") || (server === 1 && id === "<partial-peers-8>")) return null;
    return segment(id);
  });
  const errors = [];
  const retryPosition = ids.indexOf("<retry-second>");
  if (server === 1 && retryPosition >= 0) {
    errors.push(retryPosition);
    segments[retryPosition] = null;
    articleFailures += 1;
  }
  const payloads = segments.flatMap((part) => part ? [part[1]] : []);
  const wireBytes = payloads.reduce((sum, part) => sum + part.length, 0);
  const header = Buffer.from(JSON.stringify({
    articles: segments.map((part) => part ? {
      name: part[0], offset: part[2] ?? 0, size: part[3] ?? part[1].length, bytes: part[1].length,
      file_crc32: part[4], checked: part[5] ?? true,
    } : null),
    wire_bytes: wireBytes,
    wire_ms: 1,
    errors,
    ...(ids.every((id) => id.startsWith("<step-stats-")) ? {
      counters: { bytes: wireBytes, articles_ok: payloads.length, articles_missing: 0, errors: 0 },
    } : {}),
  }));
  const length = Buffer.alloc(4);
  length.writeUInt32LE(header.length);
  return new Response(Buffer.concat([length, header, ...payloads]));
}

const par2Requests = [];
const preflightReferences = new Set();
const uploads = new Map();
const final = new Map();
let historyDeletes;
const feedRequests = [];
const replayItems = Array.from({ length: 24 }, (_, i) => `consumed-${i}`);
const replayDownloads = [];
let replayExtraItems = [];
let resumeReplayFetch;
const indexerKey = randomBytes(24).toString("base64");
const indexerPath = `/indexer-path-${randomBytes(12).toString("hex")}`;
const emptyIndexerQuery = "Fixture Empty Search Title";
const providerRequests = [];
const deliveryCases = new Map();
let retryOperator = true;
const providerHosts = [
  "mail-notify.example.net", "api.prowlapp.com", "api.pushover.net", "api.pushbullet.com", "service-hooks.example.net",
];
let offsiteRequests = 0;
let disabledIndexerRequests = 0;
let grabRequests = 0;
let selftestRequests = 0;
const selftestDnsQueries = [];
let composeAvailable = true;
let composeCopyStatus = null;
let composeRewriteSource = false;
let composeProbeDeleteFailures = 0;
const composeProbeDeletes = [];
let composeRefuses = () => false;
let composeFault = async () => null;
let composeOpened = async () => {};
const composeCalls = [];
const composeUploads = new Map();
const composeSecret = randomBytes(18).toString("base64url");
async function compose(request, url) {
  const authorization = request.headers.get("authorization");
  assert.match(authorization, /^AWS4-HMAC-SHA256 Credential=fixture-compose\/\d{8}\/auto\/s3\/aws4_request, /);
  assert.equal(url.protocol, "https:");
  const [, bucketName, ...segments] = url.pathname.split("/");
  const objectKey = segments.map(decodeURIComponent).join("/");
  if (request.method === "HEAD") {
    const binding = { "fixture-staging": "STAGING", "fixture-completed": "COMPLETED" }[bucketName];
    assert.ok(binding);
    composeCalls.push("head");
    const staged = await (await mf.getR2Bucket(binding, "control")).head(objectKey);
    return staged ? new Response(null, { headers: { etag: `"${staged.etag}"` } }) : new Response(null, { status: 404 });
  }
  assert.equal(bucketName, "fixture-completed");
  const completed = await mf.getR2Bucket("COMPLETED", "control");
  const uploadId = url.searchParams.get("uploadId");
  const fault = await composeFault(objectKey, uploadId);
  if (fault) return new Response("<Error><Code>InternalError</Code></Error>", { status: fault });
  if (request.method === "POST" && url.searchParams.has("uploads")) {
    composeCalls.push("create");
    if (!composeAvailable || composeRefuses(objectKey)) return new Response("<Error><Code>AccessDenied</Code></Error>", { status: 403 });
    // A real upload in the bound bucket, as R2's S3 API and binding share uploads.
    const { uploadId: id } = await completed.createMultipartUpload(objectKey);
    composeUploads.set(id, { objectKey, parts: new Map() });
    await composeOpened(objectKey, id);
    return new Response(`<InitiateMultipartUploadResult><UploadId>${id}</UploadId></InitiateMultipartUploadResult>`);
  }
  if (request.method === "PUT" && !uploadId) {
    composeCalls.push("put");
    if (!composeAvailable) return new Response(null, { status: 403 });
    await completed.put(objectKey, new Uint8Array());
    return new Response(null, { headers: { etag: '"empty"' } });
  }
  if (request.method === "DELETE") {
    composeCalls.push("abort");
    composeUploads.delete(uploadId);
    await completed.resumeMultipartUpload(objectKey, uploadId).abort().catch(() => {});
    return new Response(null, { status: 204 });
  }
  const upload = composeUploads.get(uploadId);
  assert.equal(upload?.objectKey, objectKey);
  if (request.method === "PUT") {
    const number = Number(url.searchParams.get("partNumber"));
    const source = request.headers.get("x-amz-copy-source");
    let bytes;
    if (source && composeCopyStatus) {
      composeCalls.push("copy-failed");
      return new Response("<Error><Code>SlowDown</Code></Error>", { status: composeCopyStatus });
    }
    if (source) {
      assert.match(authorization, /SignedHeaders=host;x-amz-content-sha256;x-amz-copy-source;x-amz-copy-source-range;x-amz-date,/);
      const [, sourceBucket, ...sourceSegments] = source.split("/");
      assert.equal(sourceBucket, "fixture-staging");
      const [, first, last] = /^bytes=(\d+)-(\d+)$/.exec(request.headers.get("x-amz-copy-source-range"));
      const stagedBucket = await mf.getR2Bucket("STAGING", "control");
      const sourceKey = sourceSegments.map(decodeURIComponent).join("/");
      assert.ok((await stagedBucket.head(sourceKey)).size > 5 * 1024 * 1024, "ranged copies need a source over 5 MB");
      const staged = await stagedBucket.get(sourceKey,
        { range: { offset: Number(first), length: Number(last) - Number(first) + 1 } });
      bytes = Buffer.from(await staged.arrayBuffer());
      if (composeRewriteSource) {
        composeRewriteSource = false;
        const before = await stagedBucket.head(sourceKey);
        const whole = Buffer.from(await (await stagedBucket.get(sourceKey)).arrayBuffer());
        const rewrite = await stagedBucket.createMultipartUpload(sourceKey);
        // Staged in 16 MiB parts, so the same split keeps the multipart ETag.
        const slices = [];
        for (let offset = 0, number = 1; offset < whole.length; offset += 16 * 1024 * 1024, number += 1) {
          slices.push(await rewrite.uploadPart(number, whole.subarray(offset, offset + 16 * 1024 * 1024)));
        }
        await rewrite.complete(slices);
        const after = await stagedBucket.head(sourceKey);
        assert.equal(after.etag, before.etag, "the rewrite keeps the volume's ETag");
        assert.notEqual(after.version, before.version);
        composeCalls.push("rewrite");
      }
      composeCalls.push("copy");
    } else {
      bytes = Buffer.from(await request.arrayBuffer());
      composeCalls.push("upload");
    }
    upload.parts.set(number, bytes);
    const etag = `"${createHash("md5").update(bytes).digest("hex")}"`;
    return source
      ? new Response(`<CopyPartResult><ETag>${etag.replaceAll('"', "&quot;")}</ETag></CopyPartResult>`)
      : new Response(null, { headers: { etag } });
  }
  if (request.method === "POST") {
    composeCalls.push("complete");
    const listed = [...(await request.text()).matchAll(/<PartNumber>(\d+)<\/PartNumber>/g)].map(([, n]) => Number(n));
    const sizes = listed.map((number) => upload.parts.get(number).length);
    // R2 requires equal parts except the last.
    assert.ok(sizes.slice(0, -1).every((size) => size === sizes[0]));
    await completed.put(objectKey, Buffer.concat(listed.map((number) => upload.parts.get(number))));
    await completed.resumeMultipartUpload(objectKey, uploadId).abort().catch(() => {});
    composeUploads.delete(uploadId);
    return new Response("<CompleteMultipartUploadResult><ETag>composed</ETag></CompleteMultipartUploadResult>");
  }
  throw new Error(`unexpected composed upload request ${request.method}`);
}

const nestedReads = new Map();
const publicationJournalProofs = new Map();
const singlesPublishReads = new Map();
const stageTrips = new Map();
const publishClaimProofs = new Map();
const catalogProofs = new Map();
const catalogCancel = { waiting: 0, release: Promise.withResolvers() };
const egressProbes = [];
let egressProbeStatus = 200;
async function outbound(request) {
  const url = new URL(request.url);
  if (url.hostname === "sample-failure.example.net") {
    const { event, id, failure, timestamp, duration_ms } = JSON.parse(await request.text());
    const attempt = Number(request.headers.get("idempotency-key").slice(id.length).split("-")[1]) || 0;
    sampleFailure.hooks.push({ event, id, failure: failure ?? null, attempt, finished_ms: Date.parse(timestamp), wall_ms: duration_ms });
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "sample-resume.example.net") {
    return Response.json({ action: await sampleResumeEvent(url.pathname.slice(1), await request.json()) });
  }
  if (url.hostname === "publication-journal-proof.example.net") {
    const id = url.pathname.slice(1);
    const proofs = publicationJournalProofs.get(id) ?? [];
    proofs.push(await request.json());
    publicationJournalProofs.set(id, proofs);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "publish-claim-proof.example.net") {
    const id = url.pathname.slice(1);
    const proofs = publishClaimProofs.get(id) ?? [];
    proofs.push(await request.json());
    publishClaimProofs.set(id, proofs);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "catalog-proof.example.net") {
    if (request.method === "GET") {
      catalogCancel.waiting++;
      await catalogCancel.release.promise;
    } else {
      const id = url.pathname.slice(1);
      const proofs = catalogProofs.get(id) ?? [];
      proofs.push(await request.json());
      catalogProofs.set(id, proofs);
    }
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "signature-proof.example.net") {
    const job = url.pathname.slice(1);
    const attempts = signatureReads.get(job) ?? [];
    attempts.push(await request.json());
    signatureReads.set(job, attempts);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "early-par2-reads.example.net") {
    earlyReads.push(await request.json());
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "staged-heads.example.net") {
    stagedHeads.push(await request.text());
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "checkpoint-reads.example.net") {
    checkpointReads.push(await request.json());
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "sfv-proof.example.net") {
    sfvReads.set(url.pathname.slice(1), await request.json());
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "sfv-manifest-proof.example.net") {
    const id = url.pathname.slice(1);
    const attempts = sfvManifestReads.get(id) ?? [];
    attempts.push(await request.json());
    sfvManifestReads.set(id, attempts);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "extracted-scope-proof.example.net") {
    const id = url.pathname.slice(1);
    const attempts = extractedScopeReads.get(id) ?? [];
    attempts.push(await request.json());
    extractedScopeReads.set(id, attempts);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "staged-change-proof.example.net") {
    const id = url.pathname.slice(1);
    const attempts = stagedChangeReads.get(id) ?? [];
    attempts.push(await request.json());
    stagedChangeReads.set(id, attempts);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "singles-proof.example.net") {
    const job = url.pathname.slice(1);
    const attempts = singlesPublishReads.get(job) ?? [];
    attempts.push(await request.json());
    singlesPublishReads.set(job, attempts);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "stage-journal-proof.example.net") {
    const [job, object] = await request.json();
    const trips = stageTrips.get(job) ?? new Map();
    trips.set(object, (trips.get(object) ?? 0) + 1);
    stageTrips.set(job, trips);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "counter-writes.example.net") {
    const reply = await counterWrites?.(await request.json());
    return new Response(null, { status: reply === "ask again" ? 202 : reply ? 500 : 204 });
  }
  if (url.hostname === "nntp-articles.example.net") {
    const id = await request.text();
    calls.push([id, 0]);
    const refused = await articleGates.get(id)?.();
    if (refused instanceof Response) return refused;
    const [name, data] = parts.get(id);
    return new Response(Buffer.concat([
      Buffer.from(`222 body\r\n=ybegin line=${data.length} size=${data.length} name=${name}\r\n`),
      data.map((byte) => byte + 42),
      Buffer.from(`\r\n=yend size=${data.length} crc32=${crc32(data).toString(16).padStart(8, "0")}\r\n.\r\n`),
    ]));
  }
  if (url.hostname === "nested-proof.example.net") {
    const job = url.pathname.slice(1);
    const attempts = nestedReads.get(job) ?? [];
    attempts.push(await request.json());
    nestedReads.set(job, attempts);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === `${"b".repeat(32)}.r2.cloudflarestorage.com`) return compose(request, url);
  if (url.hostname === "compose-probe-delete.example.net") {
    composeProbeDeletes.push(url.pathname.slice(1));
    if (composeProbeDeleteFailures > 0) {
      composeProbeDeleteFailures -= 1;
      return new Response(null, { status: 503 });
    }
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "www.cloudflare.com") {
    assert.equal(url.href, "https://www.cloudflare.com/robots.txt");
    assert.equal(request.method, "HEAD");
    assert.equal(request.headers.get("authorization"), null);
    assert.equal(request.headers.get("x-api-key"), null);
    assert.equal(request.headers.get("cf-access-jwt-assertion"), null);
    egressProbes.push(request.method);
    return new Response(null, { status: egressProbeStatus });
  }
  if (url.hostname === "cloudflare-dns.com" && url.searchParams.get("name") === "network-selftest.example.net") {
    const type = url.searchParams.get("type");
    selftestDnsQueries.push(type);
    return Response.json({ Status: 0, Answer: [{ type: type === "A" ? 1 : 28, data: type === "A" ? "127.0.0.1" : "::1" }] });
  }
  if (url.hostname === "network-selftest.example.net") {
    selftestRequests += 1;
    assert.equal(url.protocol, "https:");
    assert.equal(request.headers.get("authorization"), null);
    return new Response("203.0.113.12\n");
  }
  if (providerHosts.includes(url.hostname)) {
    const body = await request.text();
    const payload = request.headers.get("content-type").startsWith("application/json")
      ? JSON.parse(body) : Object.fromEntries(new URLSearchParams(body));
    providerRequests.push({
      url, payload, body, auth: request.headers.get("authorization"),
      access: request.headers.get("access-token"), signature: request.headers.get("x-webhook-signature"),
      id: request.headers.get("idempotency-key"),
    });
    if (url.hostname === "service-hooks.example.net" && deliveryCases.has(payload.message)) {
      return deliveryCases.get(payload.message)();
    }
    if (url.hostname === "service-hooks.example.net" && payload.event === "other" && !payload.test && retryOperator) {
      retryOperator = false;
      return new Response(null, { status: 503 });
    }
    return new Response(null, { status: 200 });
  }
  if (url.hostname === "disabled-indexer.example.net") {
    disabledIndexerRequests += 1;
    return new Response(null, { status: 503 });
  }
  if (url.hostname === "offsite.example.net") {
    offsiteRequests += 1;
    return new Response(null, { status: 503 });
  }
  if (url.hostname === "search.example.net") {
    if (url.pathname === "/release.nzb") return new Response(index(["search-result"]));
    if (url.pathname === "/redirect.nzb") {
      return Response.redirect("https://offsite.example.net/redirected.nzb", 302);
    }
    assert.equal(url.searchParams.get("apikey"), indexerKey);
    if (url.pathname === `${indexerPath}/rejected`) return new Response(null, { status: 503 });
    if (url.pathname === `${indexerPath}/invalid`) {
      return new Response(`<error code="100" description="${indexerKey} ${emptyIndexerQuery}"/>`);
    }
    assert.equal(url.pathname, "/v1/api");
    if (url.searchParams.get("t") === "caps") {
      return new Response('<caps><searching><search available="yes"/><tv-search available="no"/></searching><categories><category id="2000" name="Movies"><subcat id="2040" name="HD"/></category></categories></caps>');
    }
    assert.equal(url.searchParams.get("t"), "search");
    assert.ok(["2040", "2040,2050"].includes(url.searchParams.get("cat")));
    assert.equal(url.searchParams.get("limit"), "25");
    if (url.searchParams.get("q") === emptyIndexerQuery) return new Response("<rss><channel/></rss>");
    assert.equal(url.searchParams.get("q"), "Fixture & Movies");
    return new Response(`<rss xmlns:newznab="http://www.newznab.com/DTD/2010/feeds/attributes/"><channel>
      <newznab:response offset="0" total="42"/>
      <item><title>Fixture Search Release</title><guid>guid-containing-${indexerKey}</guid><enclosure url="/release.nzb?credential=fixture" length="1234"/></item>
      <item><title>Redirected release</title><guid>redirected</guid><enclosure url="/redirect.nzb"/></item>
      <item><title>Invalid download origin</title><guid>invalid</guid><enclosure url="https://offsite.example.net/release.nzb"/></item>
    </channel></rss>`);
  }
  if (url.hostname === "index.example.net") {
    if (url.pathname === "/replay.xml") {
      const entries = [...replayExtraItems, ...replayItems].map((id) =>
        `<item><title>RSS replay ${id}</title><guid>${id}</guid><enclosure url="/replay/${id}.nzb"/></item>`);
      return new Response(`<rss><channel>${entries.join("")}</channel></rss>`);
    }
    if (url.pathname.startsWith("/replay/")) {
      const id = url.pathname.slice("/replay/".length, -".nzb".length);
      replayDownloads.push(id);
      if (id === "fresh") await new Promise((resolve) => { resumeReplayFetch = resolve; });
      return new Response(index([`rss-replay-${id}`]));
    }
    if (url.pathname === "/notify-grab.nzb") {
      return new Response(index(["notification-grab"]));
    }
    if (url.pathname === "/grab-retry.nzb") {
      grabRequests += 1;
      return new Response(grabRequests === 1 ? "invalid index"
        : storedZip([["Grab retry.nzb", index(["grab-retry"])]]));
    }
    if (url.pathname === "/episodes.xml") {
      feedRequests.push(url.pathname);
      const published = new Date(Date.now() - 3_600_000).toUTCString();
      return new Response(`<rss><channel>
        <item><title>[Mirror] Some.Show.S02E03</title><guid>named</guid><pubDate>${published}</pubDate><enclosure url="/episode.nzb"/></item>
        <item><title>[Mirror] Other.Show.S02E04</title><guid>wrong-show</guid><pubDate>${published}</pubDate><enclosure url="/other.nzb"/></item>
        <item><title>Some.Show.S02E02</title><guid>early-episode</guid><pubDate>${published}</pubDate><enclosure url="/early.nzb"/></item>
      </channel></rss>`);
    }
    if (url.pathname === "/seasons.atom") {
      assert.equal(url.searchParams.get("token"), "alternate-fixture-token");
      const old = new Date(Date.now() - 86_400_000).toISOString();
      const fresh = new Date(Date.now() - 3_600_000).toISOString();
      return new Response(`<feed xmlns="http://www.w3.org/2005/Atom">
        <entry><title>Some Show S02E03 from mirror</title><id>named</id><link rel="enclosure" href="/mirror.nzb"/></entry>
        <entry><title>Some Show 3x01</title><id>old</id><published>${old}</published><link rel="enclosure" href="/old.nzb"/></entry>
        <entry><title>Second feed S05E04</title><id>second</id><published>${fresh}</published><link rel="enclosure" href="/second.nzb"/></entry>
      </feed>`);
    }
    if (url.pathname.startsWith("/unavailable-")) {
      rejectedFeedItems.push(url.pathname);
      return new Response(null, { status: 503 });
    }
    if (["/rss.xml", "/disabled.xml"].includes(url.pathname)) {
      feedRequests.push(url.pathname);
      return new Response(`<rss xmlns:newznab="http://www.newznab.com/DTD/2010/feeds/attributes/"><channel>
        ${Array.from({ length: 6 }, (_, i) => `<item><title>Unavailable Movie ${i}</title><guid>unavailable-${i}</guid><category>Movies</category><enclosure url="/unavailable-${i}.nzb" length="1000000"/></item>`).join("")}
        <item><title>Fixture Movie</title><guid>movie-01</guid><newznab:attr name="category" value="2040"/><newznab:attr name="size" value="2000000"/><enclosure url="/feed.nzb" length="1"/></item>
        <item><title>Fixture Movie duplicate</title><guid>movie-01</guid><category>Movies</category><enclosure url="/excluded-duplicate.nzb" length="1000000"/></item>
        <item><title>Fixture Movie sample</title><guid>sample</guid><category>Movies</category><enclosure url="/excluded-sample.nzb" length="1000000"/></item>
        <item><title>Fixture Movie category</title><guid>wrong-category</guid><category>TV</category><enclosure url="/excluded-category.nzb" length="1000000"/></item>
        <item><title>Fixture Movie small</title><guid>small</guid><category>Movies</category><enclosure url="/excluded-small.nzb" length="999999"/></item>
        <item><title>Fixture Movie large</title><guid>large</guid><category>Movies</category><enclosure url="/excluded-large.nzb" length="2000001"/></item>
        <item><title>Documentary</title><guid>wrong-title</guid><category>Movies</category><enclosure url="/excluded-title.nzb" length="1000000"/></item>
        <item><title>Size from Index</title><guid>size-from-index</guid><category>Movies</category><enclosure url="/sized.nzb"/></item>
        <item><title>Size rejected after fetch</title><guid>size-rejected</guid><category>Movies</category><enclosure url="/size-rejected.nzb"/></item>
      </channel></rss>`);
    }
    if (["/feed.nzb", "/sized.nzb", "/size-rejected.nzb"].includes(url.pathname) || url.pathname.startsWith("/excluded-")) {
      feedRequests.push(url.pathname);
    }
    if (url.pathname === "/sized.nzb") return new Response(index(["feed-sized"]));
    if (url.pathname === "/Remote%20secured%20archive.nzb") {
      assert.equal(url.searchParams.get("token"), "signed+a&b");
      return new Response(index(["zip-remote"]));
    }
    return new Response(index([url.pathname === "/feed.nzb" ? "feed" : "plain"]));
  }
  if (url.hostname === "hooks.example.net") {
    assert.equal(url.pathname, `/events/${webhookPathCanary}`);
    assert.equal(url.searchParams.get("key"), webhookQueryCanary);
    const body = await request.text();
    notifications.push([request.headers.get("idempotency-key"), JSON.parse(body),
      request.headers.get("x-webhook-signature"), body]);
    return new Response(null, { status: 204 });
  }
  if (url.hostname === "api.cloudflare.com") {
    assert.equal(request.method, "POST");
    assert.equal(request.headers.get("authorization"), `Bearer ${analyticsToken}`);
    const body = await request.json();
    analyticsRequests.push(body);
    assert.equal(url.pathname, "/client/v4/graphql");
    assert.equal(Date.parse(body.variables.end) - Date.parse(body.variables.start), 86_400_000);
    if (body.query.includes("r2OperationsAdaptiveGroups")) {
      assert.equal(body.variables.staging, "fixture-staging");
      assert.equal(body.variables.completed, "fixture-completed");
      const row = (actionType, requests) => ({ dimensions: { actionType }, sum: { requests } });
      return Response.json({ data: { viewer: { accounts: [{
        staging: [row("UploadPart", 5), row("CreateMultipartUpload", 2), row("DeleteObject", 9)],
        completed: [row("GetObject", 10), row("PutObject", 3)],
      }] } }, errors: null });
    }
    const durable = body.query.includes("durableObjectsInvocationsAdaptiveGroups");
    const dataset = durable ? "durableObjectsInvocationsAdaptiveGroups" : "workersInvocationsAdaptive";
    assert.ok(body.query.includes(dataset));
    assert.match(body.query, /scriptName_in: \$scripts/);
    const unobserved = body.variables.scripts[0] === "fixture-unobserved";
    if (!unobserved) assert.deepEqual(body.variables.scripts, ["fixture-control", "fixture-articles", "fixture-repair"]);
    const rows = unobserved
      ? (durable ? [{ sum: { requests: 0, wallTime: 0 } }] : [])
      : [{ sum: durable ? { requests: 12, wallTime: 15_000_000 } : { requests: 100, cpuTimeUs: 250_000_000 } }];
    return Response.json({ data: { viewer: { accounts: [{ [dataset]: rows }] } }, errors: null });
  }
  assert.equal(url.hostname, "objects.example.net");
  assert.match(request.headers.get("authorization"), /^AWS4-HMAC-SHA256 /);
  if (url.searchParams.has("uploads")) {
    uploads.set(url.pathname, []);
    return new Response("<InitiateMultipartUploadResult><UploadId>fixture</UploadId></InitiateMultipartUploadResult>");
  }
  if (request.method === "DELETE") {
    if (historyDeletes && url.pathname.includes(historyDeletes.job)) {
      const batch = historyDeletes;
      batch.paths.push(url.pathname);
      batch.active += 1;
      batch.peak = Math.max(batch.peak, batch.active);
      try {
        await setTimeout(40);
        if (url.pathname === batch.failPath) return new Response(null, { status: 503 });
        return new Response(null, { status: final.delete(url.pathname) ? 204 : 404 });
      } finally {
        batch.active -= 1;
      }
    }
    if (url.searchParams.has("uploadId")) uploads.delete(url.pathname);
    else final.delete(url.pathname);
    return new Response(null, { status: 204 });
  }
  if (request.method === "PUT") {
    if (url.pathname.includes("Cancel_publish") && !releasePublish) {
      await new Promise((resolve) => { releasePublish = resolve; });
    }
    uploads.get(url.pathname).push(Buffer.from(await request.arrayBuffer()));
    if (url.pathname.includes("Interrupt_publish") && !releaseInterruptedPublish) {
      await new Promise((resolve) => { releaseInterruptedPublish = resolve; });
    }
    return new Response(null, { headers: { etag: '"fixture"' } });
  }
  if (request.method === "POST" && url.searchParams.has("uploadId")) {
    final.set(url.pathname, Buffer.concat(uploads.get(url.pathname)));
    uploads.delete(url.pathname);
    return new Response("<CompleteMultipartUploadResult><ETag>fixture</ETag></CompleteMultipartUploadResult>");
  }
  return new Response("", { status: 404 });
}

const team = "fixture.cloudflareaccess.com";
const issuer = `https://${team}`;
const audience = "fixture-audience";
const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048 });
const kid = "fixture-signing-key";
const jwks = { keys: [{ ...publicKey.export({ format: "jwk" }), kid, alg: "RS256", use: "sig" }] };
const signingKeyService = {
  name: "smoke-outbound",
  compatibilityDate: "2026-04-01",
  bindings: { TEAM: team, JWKS: jwks },
  serviceBindings: { OTHER: outbound },
  modules: [{
    type: "ESModule", path: "smoke-outbound.mjs", contents: `
      let signingKeyRequests = 0;
      export default {
        fetch(request, env) {
          const url = new URL(request.url);
          if (url.hostname === "fixture.internal" && url.pathname === "/signing-key-requests") {
            return Response.json(signingKeyRequests);
          }
          if (url.hostname !== env.TEAM) return env.OTHER.fetch(request);
          if (request.method !== "GET" || url.pathname !== "/cdn-cgi/access/certs") {
            return new Response(null, { status: 404 });
          }
          signingKeyRequests += 1;
          return Response.json(env.JWKS);
        },
      };
    `,
  }],
};
const analyticsRequests = [];
const token = (claims = {}, header = {}) => {
  const now = Math.floor(Date.now() / 1000);
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const message = [
    encode({ alg: "RS256", kid, ...header }),
    encode({ iss: issuer, aud: ["another-app", audience], exp: now + 7200, nbf: now - 1, ...claims }),
  ].join(".");
  return `${message}.${sign("RSA-SHA256", Buffer.from(message), privateKey).toString("base64url")}`;
};
const validAssertion = token();
const key = randomBytes(24).toString("base64url");
const configKey = randomBytes(32).toString("base64");
const analyticsToken = randomBytes(24).toString("base64url");
const benchmarkBindings = {
  BENCHMARK_ACCOUNT_ID: "a".repeat(32), BENCHMARK_API_TOKEN: analyticsToken,
  BENCHMARK_STAGING_BUCKET: "fixture-staging", BENCHMARK_COMPLETED_BUCKET: "fixture-completed",
};
const composeBindings = {
  PUBLISH_COMPOSE: "on", R2_S3_ACCOUNT_ID: "b".repeat(32),
  R2_S3_ACCESS_KEY_ID: "fixture-compose", R2_S3_SECRET_ACCESS_KEY: composeSecret,
};
const inputConfig = {
  servers: [
    { host: "backup.example.net", port: 563, tier: 3, connections: 1, transport: { mode: "direct_tls" } },
    {
      host: "news.example.net", port: 563, tier: 0, connections: 2,
      login: { username: "fixture-user", password: randomBytes(12).toString("base64url") },
      transport: { mode: "direct_tls" },
    }
  ],
  destination: { kind: "r2" }, completed_path: "/media/incoming", categories: ["tv"],
};
const pollDivisor = 10;
const signatureReads = new Map();
const signatureDelayMs = 40;
const signatureRelease = "Signature reads";
const signatureRetry = "Signature read retry";
const stageJournalFixture = "Stage journal fixture";
const retryEntry = `import { DurableObject } from "cloudflare:workers";
import Control, { QueueCoordinator as Coordinator, DictionaryShard, DownloadLane as Lane, DownloadPipeline as Pipeline } from "./entry.mjs";
import { archiveCatalogFixture } from "./tests/archive-catalog-fixture.mjs";
import { publicationJournalFixture } from "./tests/publication-journal-fixture.mjs";
import { publishClaimFixture } from "./tests/publish-claim-fixture.mjs";
import { sampleResumeFixture, sampleResumeName } from "./tests/sample-resume-fixture.mjs";
import { sfvManifestFixture } from "./tests/sfv-manifest-fixture.mjs";
import { extractedScopesFixture } from "./tests/extracted-scopes-fixture.mjs";
import { stagedChangeFixture } from "./tests/staged-change-fixture.mjs";
import { earlierVersionFixture } from "./tests/earlier-version-fixture.mjs";
import { stagingAbortFixture, withStagingAbortFaults } from "./tests/staging-abort-fixture.mjs";
import { LaneUploads } from "./tests/lane-uploads-fixture.mjs";
import { heldCounterWrites } from "./tests/counter-writes-fixture.mjs";
const stageJournal = (db) => {
  const inner = new WeakMap();
  const staged = new WeakMap();
  const report = (args) => fetch("https://stage-journal-proof.example.net/", {
    method: "POST", body: JSON.stringify([args[0], args[1]]),
  });
  const wrap = (statement, sql, args) => {
    const wrapped = { bind: (...next) => wrap(statement.bind(...next), sql, next) };
    const stage = args.length >= 2 && args[2] == null;
    for (const method of ["first", "run", "all", "raw"]) {
      wrapped[method] = async (...options) => {
        const result = await statement[method](...options);
        if (stage) await report(args);
        return result;
      };
    }
    inner.set(wrapped, statement);
    if (stage) staged.set(wrapped, args);
    return wrapped;
  };
  return new Proxy(db, {
    get(target, property) {
      if (property === "prepare") return (sql) => {
        const statement = target.prepare(sql);
        return /^(INSERT INTO|SELECT upload_id FROM) staging_uploads /.test(sql) ? wrap(statement, sql, []) : statement;
      };
      if (property === "batch") return async (statements) => {
        const results = await target.batch(statements.map((statement) => inner.get(statement) ?? statement));
        const args = statements.map((statement) => staged.get(statement)).find(Boolean);
        if (args) await report(args);
        return results;
      };
      const value = Reflect.get(target, property);
      return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
    },
  });
};
export default class extends Control {
  fetch(request) {
    if (request.headers.has("x-fixture-fail-index-put")) {
      const { DB: db, STAGING: bucket } = this.env;
      const failing = new Proxy(bucket, {
        get(target, property) {
          if (property === "put") return async (key, ...rest) => {
            const name = key.startsWith("_indexes/") ? key.slice("_indexes/".length) : "";
            if (name.includes("/") || !name.endsWith(".nzb")) return target.put(key, ...rest);
            const id = name.slice(0, -".nzb".length);
            for (let attempt = 0; attempt < 200; attempt++) {
              if (await db.prepare("SELECT 1 FROM jobs WHERE id = ? AND hidden = 0").bind(id).first()) break;
              await new Promise((resolve) => setTimeout(resolve, 10));
            }
            throw new Error("fixture index store failure");
          };
          const value = Reflect.get(target, property);
          return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
        },
      });
      return new Control(this.ctx, Object.assign(Object.create(this.env), { STAGING: failing })).fetch(request);
    }
    const sealed = request.headers.get("x-fixture-replace-settings");
    const fileOrder = request.headers.get("x-fixture-file-order");
    if (fileOrder !== null) {
      const { DB: db } = this.env;
      const changing = new Proxy(db, {
        get(target, property) {
          if (property === "prepare") return (sql) => {
            const statement = target.prepare(sql);
            if (!sql.startsWith("UPDATE jobs SET file_order = ?2")) return statement;
            return { bind: (...args) => ({ async run() {
              await target.prepare("UPDATE jobs SET file_order = ? WHERE id = ?").bind(fileOrder, args[0]).run();
              return statement.bind(...args).run();
            } }) };
          };
          const value = Reflect.get(target, property);
          return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
        },
      });
      return new Control(this.ctx, Object.assign(Object.create(this.env), { DB: changing })).fetch(request);
    }
    if (sealed === null) return super.fetch(request);
    const db = this.env.DB;
    let firstBatch = true;
    const changing = new Proxy(db, {
      get(target, property) {
        if (property === "batch") return async (statements) => {
          const results = await target.batch(statements);
          if (firstBatch) {
            firstBatch = false;
            await target.prepare("UPDATE configuration SET sealed = ? WHERE id = 1").bind(sealed).run();
          }
          return results;
        };
        const value = Reflect.get(target, property);
        return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
      },
    });
    const env = Object.assign(Object.create(this.env), { DB: changing });
    return new Control(this.ctx, env).fetch(request);
  }
}
export class QueueCoordinator extends Coordinator {
  constructor(ctx, env) {
    const reads = [];
    const journalDeletes = [];
    const deleteStatements = new WeakMap();
    const feedQueries = [];
    const report = env.HISTORY_READS;
    const db = new Proxy(env.DB, {
      get(target, property) {
        if (property === "prepare") return (sql) => {
          if (sql.includes("SELECT item FROM feed_items")) feedQueries.push("lookup");
          if (sql.includes("RETURNING retry_after")) feedQueries.push("reservation");
          if (sql.includes("DELETE FROM feed_items WHERE seen")) feedQueries.push("prune");
          if (/SELECT id FROM inbox_ignored/i.test(sql)) console.log("inbox lookup fixture");
          const statement = target.prepare(sql);
          if (!report) return statement;
          const selection = sql.startsWith("SELECT id, publication_destination") ||
            sql.startsWith("SELECT object_key FROM completed_objects");
          if (sql.startsWith("DELETE FROM completed_objects")) {
            const observe = (prepared) => {
              const wrapped = {
                bind: (...args) => observe(prepared.bind(...args)),
                async run() {
                  const result = await prepared.run();
                  journalDeletes.push(1);
                  return result;
                },
              };
              deleteStatements.set(wrapped, prepared);
              return wrapped;
            };
            return observe(statement);
          }
          if (!selection) return statement;
          const observe = (prepared) => ({
            bind: (...args) => observe(prepared.bind(...args)),
            async all() {
              const results = await prepared.all();
              reads.push({ sql, rows: results.results });
              return results;
            },
          });
          return observe(statement);
        };
        if (property === "batch") return async (statements) => {
          const deletes = statements.filter((statement) => deleteStatements.has(statement)).length;
          const results = await target.batch(statements.map((statement) => deleteStatements.get(statement) ?? statement));
          if (deletes) journalDeletes.push(deletes);
          return results;
        };
        const value = Reflect.get(target, property);
        return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
      },
    });
    super(ctx, Object.assign(Object.create(env), { DB: db }));
    this.reads = reads;
    this.journalDeletes = journalDeletes;
    this.report = report;
    this.feedQueries = feedQueries;
    this.fixtureStorage = ctx.storage;
    this.commands = 0;
  }
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/fixture-settled") {
      const id = new URL(request.url).searchParams.get("id");
      return Response.json(await this.fixtureStorage.get("settled/" + id) === true);
    }
    if (path === "/fixture-feed-queries") {
      return Response.json(this.feedQueries.splice(0));
    }
    if (path === "/fixture-legacy-priority") {
      this.legacyPriority = true;
      return new Response(null, { status: 204 });
    }
    if (path === "/commands/priority" && this.legacyPriority) {
      this.legacyPriority = false;
      return new Response(null, { status: 404 });
    }
    if (path === "/fixture-legacy-jobs") {
      this.legacyJobs = true;
      return new Response(null, { status: 204 });
    }
    if (path === "/commands/jobs" && this.legacyJobs) {
      this.legacyJobs = false;
      return new Response(null, { status: 404 });
    }
    if (path === "/fixture-command-count") {
      const count = this.commands;
      this.commands = 0;
      return Response.json(count);
    }
    if (path === "/commands") {
      this.commands++;
      const { action, id } = await request.clone().json();
      if (action === "settle") {
        const response = await super.fetch(request);
        if (response.ok) await this.fixtureStorage.put("settled/" + id, true);
        return response;
      }
    }
    return super.fetch(request);
  }
  async alarm() {
    const result = await super.alarm();
    if (this.reads.length) {
      await this.report.fetch("https://fixture/history-tick", {
        method: "POST",
        body: JSON.stringify({ reads: this.reads.splice(0), journalDeletes: this.journalDeletes.splice(0) }),
      });
    }
    return result;
  }
}
const countStagedHeads = (bucket, counting = () => true) => new Proxy(bucket, {
  get(target, property) {
    if (property === "head") return async (key) => {
      if (counting() && key.startsWith("_staging/") && key.endsWith("/file")) {
        await fetch("https://staged-heads.example.net/", { method: "POST", body: key });
      }
      return target.head(key);
    };
    const value = Reflect.get(target, property);
    return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
  },
});
class CountingDownloadLane extends Lane {
  constructor(ctx, env) {
    if (${shard === "lane-stats"}) {
      super(ctx, heldCounterWrites(env));
      return;
    }
    const uploads = new LaneUploads();
    super(ctx, new Proxy(env, {
      get: (target, property) => {
        if (property === "STAGING") return uploads.wrap(countStagedHeads(target.STAGING));
        if (property === "DB") return stageJournal(target.DB);
        return Reflect.get(target, property);
      },
    }));
    this.uploads = uploads;
  }
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/fixture-abort") this.ctx.abort("fixture lane abort");
    const fault = /^\\/fixture-upload\\/(\\w+)$/.exec(pathname)?.[1];
    if (fault) {
      if (["reached", "release"].includes(fault)) await this.uploads[fault]();
      else this.uploads.fault(fault);
      return new Response(null, { status: 204 });
    }
    return super.fetch(request);
  }
}
let olderArticles = null;
export class LaneProviders extends DurableObject {
  #unread = [];
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/fixture-older") {
      const asked = olderArticles?.asked ?? [];
      if (request.method === "PUT") olderArticles = { route: await request.text(), asked: [] };
      if (request.method === "DELETE") olderArticles = null;
      return Response.json(asked);
    }
    if (olderArticles && pathname !== "/provider") {
      olderArticles.asked.push(pathname);
      if (pathname !== olderArticles.route) return new Response("Unknown provider route", { status: 404 });
    }
    if (pathname !== "/fixture-unread") return this.env.ARTICLES.fetch(request);
    const response = await this.env.UNREAD_ARTICLES.fetch("https://articles.internal/articles", request);
    this.#unread.push(response);
    return new Response(null, { status: response.status });
  }
}
export { DictionaryShard, CountingDownloadLane as DownloadLane };
export { ArchiveIntake } from "./entry.mjs";
const units = { millisecond: 1, second: 1e3, minute: 6e4, hour: 36e5, day: 864e5 };
const scaled = (delay, divisor) => {
  const [, count, unit] = /^(\\d+) (millisecond|second|minute|hour|day)s?$/.exec(delay) ?? [];
  if (!unit) throw new Error(\`Invalid Workflow retry delay \${delay}\`);
  return \`\${Math.ceil(count * units[unit] / divisor)} milliseconds\`;
};
const fast = (step, run, divisor = ${pollDivisor}) => new Proxy(step, {
  get(target, property) {
    const value = Reflect.get(target, property);
    if (property !== "do") return typeof value === "function" ? value.bind(target) : value;
    return (name, options, callback) => typeof options === "function"
      ? target.do(name, options)
      : target.do(name, { ...options, retries: options.retries && { ...options.retries, delay: scaled(options.retries.delay, divisor) } },
          (context) => run(name, callback, context));
  },
});
export class DownloadPipeline extends Pipeline {
  async run(event, step) {
    const { PipelineRunner } = await import("./archive-build/index.js");
    const { DB, STAGING } = this.env;
    const jobName = await DB.prepare("SELECT name FROM jobs WHERE id = ?").bind(event.payload).first("name");
    if (${shard === "lane-stats"}) {
      return new PipelineRunner().run(event.payload, heldCounterWrites(this.env),
        fast(step, (name, callback, context) => callback(context)), event.instanceId);
    }
    const journalMode = /^Publication journal (paired|journal|write|inline|cancel)(?: |$)/.exec(jobName)?.[1];
    if (journalMode) {
      const fixture = publicationJournalFixture(this.env, event.payload, journalMode, (proof) =>
        fetch("https://publication-journal-proof.example.net/" + event.payload, {
          method: "POST", body: JSON.stringify(proof),
        }));
      return new PipelineRunner().run(event.payload, fixture.env, fast(step, fixture.run), event.instanceId);
    }
    const claimMode = /^Publish claim (paired|retry|category|rename|cancel|failed|s3|plain)(?: |$)/.exec(jobName)?.[1];
    if (claimMode) {
      const fixture = publishClaimFixture(this.env, event.payload, claimMode, (proof) =>
        fetch("https://publish-claim-proof.example.net/" + event.payload, {
          method: "POST", body: JSON.stringify(proof),
        }));
      return new PipelineRunner().run(event.payload, fixture.env, fast(step, fixture.run), event.instanceId);
    }
    if (sampleResumeName.test(jobName)) {
      const fixture = sampleResumeFixture(this.env, event.payload, jobName);
      return new PipelineRunner().run(event.payload, fixture.env, fast(step, fixture.run), event.instanceId);
    }
    const catalogMode = /^Archive catalogs (legacy|static|dynamic|precedence|retry|cancel)(?: |$)/.exec(jobName)?.[1];
    if (catalogMode) {
      const fixture = archiveCatalogFixture(this.env, event.payload, catalogMode);
      return new PipelineRunner().run(event.payload, fixture.env, fast(step, fixture.run), event.instanceId);
    }
    const sfvMode = /^SFV manifests (match|conflict|badcase|retry) /.exec(jobName)?.[1];
    if (sfvMode) {
      const fixture = sfvManifestFixture(this.env, sfvMode, (proof) =>
        fetch("https://sfv-manifest-proof.example.net/" + event.payload, {
          method: "POST", body: JSON.stringify(proof),
        }));
      return new PipelineRunner().run(event.payload, fixture.env, fast(step, fixture.run), event.instanceId);
    }
    if (jobName.startsWith("Extracted scopes ")) {
      const fixture = extractedScopesFixture(this.env, (proof) =>
        fetch("https://extracted-scope-proof.example.net/" + event.payload, {
          method: "POST", body: JSON.stringify(proof),
        }));
      return new PipelineRunner().run(event.payload, fixture.env, fast(step, fixture.run), event.instanceId);
    }
    if (jobName.startsWith("Staged change ")) {
      const fixture = stagedChangeFixture(this.env, event.payload, jobName.split(" ").slice(2), (proof) =>
        fetch("https://staged-change-proof.example.net/" + event.payload, {
          method: "POST", body: JSON.stringify(proof),
        }));
      return new PipelineRunner().run(event.payload, fixture.env, fast(step, fixture.run), event.instanceId);
    }
    if (jobName.startsWith("Earlier version ")) {
      const { steps, outcome } = earlierVersionFixture(this.env, event, jobName.split(" ")[2]);
      return await outcome(await new PipelineRunner().run(event.payload, this.env, fast(step, steps), event.instanceId));
    }
    const stagingBucket = jobName === stagingAbortFixture ? withStagingAbortFaults(STAGING, DB, event.payload) : STAGING;
    let nested;
    let singles;
    let failNestedRead = jobName === "NZB wrapper";
    const resumed = jobName.startsWith("PAR2 resumed ");
    let interruptMultipart = resumed || ["Multipart", "legacy", "stripped"].includes(jobName);
    const rollbackParts = jobName === "double-rollback" ? [3, 2]
      : jobName === "dbl0" ? [2, 0]
      : ["relabel", "relabeldone"].includes(jobName) ? [2] : [];
    let loseCommit = false;
    const db = new Proxy(DB, {
      get(target, property) {
        if (property === "prepare") return (sql) => {
          if (rollbackParts.length && sql.startsWith("INSERT INTO job_file_progress")) {
            return { bind: (...args) => {
              const { upload, first, receipt } = JSON.parse(args[8]);
              if (rollbackParts[0] === 0 && receipt.etag) return { run: async () => {
                const saved = await target.prepare(
                  "SELECT download_checkpoint FROM job_file_progress WHERE job_id=? AND file_id=?",
                ).bind(args[0], args[1]).first("download_checkpoint");
                const prior = JSON.parse(saved);
                if (prior.upload) {
                  const key = "_staging/" + args[0] + "-d0/file";
                  await STAGING.resumeMultipartUpload(key, prior.upload).uploadPart(3, "rollback probe");
                }
                rollbackParts.shift();
                throw new Error("fixture interrupted before saving replacement part one");
              } };
              if (!receipt.next_etags?.length) return target.prepare(sql).bind(...args);
              const legacy = target.prepare(
                "UPDATE job_file_progress SET position=?, done_bytes=max(done_bytes, ?), download_checkpoint=? WHERE job_id=? AND file_id=?",
              ).bind(args[2], args[6], JSON.stringify({ upload, first, receipt }), args[0], args[1]);
              const part = first + receipt.next_etags.length;
              if (part < rollbackParts[0]) return legacy;
              rollbackParts.shift();
              if (receipt.done || part === 3) {
                loseCommit = true;
                return legacy;
              }
              return { run: async () => {
                await legacy.run();
                throw new Error("fixture interrupted the rollback writer");
              } };
            } };
          }
          if (resumed && interruptMultipart && sql.startsWith("INSERT INTO job_file_progress")) {
            return { bind: (...args) => {
              const statement = target.prepare(sql).bind(...args);
              if (JSON.parse(args[8]).receipt.done) return statement;
              interruptMultipart = false;
              return { run: async () => {
                await statement.run();
                console.log("fixture interrupted ref: 'j-" + event.payload + "'");
                throw new Error("fixture lost the first multipart checkpoint response");
              } };
            } };
          }
          if (interruptMultipart && sql.startsWith("INSERT INTO job_file_progress")) {
            interruptMultipart = false;
            return { bind: (...args) => ({ run: async () => {
              await target.prepare(sql).bind(...args).run();
              if (jobName !== "Multipart") {
                await target.prepare(
                  "UPDATE job_file_progress SET download_checkpoint = json_remove(download_checkpoint, '$.checksum', '$.tail'), " +
                  "checkpoint_version = ? WHERE job_id = ? AND file_id = ?",
                ).bind(jobName === "legacy" ? 0 : 1, args[0], args[1]).run();
              }
              throw new Error("fixture lost the first multipart checkpoint response");
            } }) };
          }
          const journal = nested ?? singles;
          if (journal && sql.includes("SELECT object_key, upload_id FROM staging_uploads")) journal.opens += 1;
          if (checkpointStep && sql.startsWith("SELECT") && sql.includes("job_file_progress.download_checkpoint")) {
            checkpointStep.reads += 1;
          }
          return target.prepare(sql);
        };
        const value = Reflect.get(target, property);
        return typeof value === "function" && property !== "constructor" ? value.bind(target) : value;
      },
    });
    let signatureProof;
    let checkpointStep;
    let failSignatureRead = jobName === ${JSON.stringify(signatureRetry)};
    let activeReads;
    const trace = async (stepName, callback) => {
      const reads = [];
      activeReads = reads;
      try {
        return await callback();
      } finally {
        activeReads = undefined;
        await fetch("https://early-par2-reads.example.net/", {
          method: "POST", body: JSON.stringify({ stepName, reads }),
        });
      }
    };
    const dataKeys = new Set();
    let measuring = false;
    let reads = 0;
    let downloadSteps = 0;
    const run = async (name, callback) => {
      if (jobName === ${JSON.stringify(stageJournalFixture)} && name.startsWith("download from file 0 part ")) {
        const key = "_staging/" + event.payload + "-d0/file";
        const upload = await STAGING.createMultipartUpload(key);
        const seeded = await DB.prepare("INSERT OR IGNORE INTO fixture_stage_live VALUES (?, ?)")
          .bind(event.payload, upload.uploadId).run();
        if (seeded.meta.changes) {
          await DB.prepare("INSERT INTO staging_uploads VALUES (?, ?, ?)").bind(event.payload, key, upload.uploadId).run();
        } else {
          await upload.abort();
        }
      }
      if (name === "prepare publication" &&
          [${JSON.stringify(signatureRelease)}, ${JSON.stringify(signatureRetry)}].includes(jobName)) {
        const proof = {
          count: 0, pending: 0, peak: 0, elapsedMs: 0, gets: 0, puts: 0, injectedFailure: false, completed: false,
        };
        signatureProof = proof;
        try {
          const result = await callback();
          proof.completed = true;
          return result;
        } finally {
          signatureProof = undefined;
          await fetch("https://signature-proof.example.net/" + event.payload, {
            method: "POST", body: JSON.stringify(proof),
          });
        }
      }
      if (jobName === "NZB wrapper" && name === "prepare publication") {
        nested = { opens: 0, keys: [] };
        try {
          return await callback();
        } finally {
          const sample = nested;
          nested = undefined;
          await fetch("https://nested-proof.example.net/" + event.payload, {
            method: "POST", body: JSON.stringify(sample),
          });
        }
      }
      if (jobName === ${JSON.stringify(singlesPublish)} && name === "publish standalone files") {
        singles = { opens: 0 };
        try {
          return await callback();
        } finally {
          const sample = singles;
          singles = undefined;
          await fetch("https://singles-proof.example.net/" + event.payload, {
            method: "POST", body: JSON.stringify(sample),
          });
        }
      }
      if (name.startsWith("publish verified archive ") ||
          (jobName === "Composed archive" && name.startsWith("check paths and extract to destination "))) return trace(name, callback);
      if (name === "PAR2 verification and repair" && dataKeys.size) {
        measuring = true;
        reads = 0;
        try {
          return await callback();
        } finally {
          measuring = false;
          await fetch("https://sfv-proof.example.net/" + event.payload, {
            method: "POST", body: JSON.stringify(reads),
          });
        }
      }
      if (!name.startsWith("download from file ")) return callback();
      downloadSteps += 1;
      const sample = { reads: 0, files: 0 };
      checkpointStep = sample;
      let result;
      try {
        result = await callback();
      } finally {
        downloadSteps -= 1;
        checkpointStep = undefined;
      }
      if (loseCommit) {
        loseCommit = false;
        throw new Error("fixture lost the rollback commit response");
      }
      sample.files = (result?.committed?.length ?? 0) + (result?.open ? 1 : 0);
      await fetch("https://checkpoint-reads.example.net/", { method: "POST", body: JSON.stringify(sample) });
      for (const { artifact } of result?.committed ?? []) {
        const mode = /^sfvproof-([a-z]+)-.*[.]bin$/.exec(artifact.name)?.[1];
        if (!mode) continue;
        const key = "_staging/" + artifact.scope + "/" + artifact.key;
        const bucket = this.env.STAGING;
        dataKeys.add(key);
        if (!artifact.crcs?.version) throw new Error("Missing generation-bound download CRCs");
        if (mode === "legacy" || mode === "legacybad") delete artifact.crcs.version;
        if (mode === "repaired") {
          delete artifact.crcs;
          delete artifact.digest;
          delete artifact.landed_ms;
        }
        if (mode === "stale" || mode === "rewritten") {
          const before = await bucket.get(key);
          const bytes = new Uint8Array(await before.arrayBuffer());
          if (mode === "rewritten") bytes[bytes.length - 1] ^= 1;
          const after = await bucket.put(key, bytes);
          if (before.version === after.version || (mode === "stale" && before.etag !== after.etag)) {
            throw new Error("Unexpected generation or ETag after fixture rewrite");
          }
        }
      }
      return result;
    };
    const staging = new Proxy(stagingBucket, {
      get(bucket, property) {
        const value = Reflect.get(bucket, property);
        if (property === "resumeMultipartUpload" && jobName.startsWith("receipt-")) return (key, id) => {
          const upload = bucket.resumeMultipartUpload(key, id);
          return {
            uploadPart: upload.uploadPart.bind(upload),
            abort: upload.abort.bind(upload),
            async complete(parts) {
              await upload.complete(parts);
              if (jobName === "receipt-changed") {
                const bytes = new Uint8Array(await (await bucket.get(key)).arrayBuffer());
                bytes[bytes.length - 1] ^= 1;
                await bucket.put(key, bytes);
              }
              // Replay after the first completion response was lost.
              return upload.complete(parts);
            },
          };
        };
        if (property === "put" && signatureProof) return (...args) => {
          signatureProof.puts += 1;
          return bucket.put(...args);
        };
        if (property === "get") return (key, options) => {
          if (jobName.endsWith("replace shared") && options?.range?.length === 64 && options.range.offset === 0) return (async () => {
            const before = await bucket.get(key);
            if (before?.size === ${parts.get("<recovery>")[1].length}) {
              const data = new Uint8Array(await before.arrayBuffer());
              if (data.subarray(0, 64).every(byte => byte === 0)) {
                data[0] = 1;
                const after = await bucket.put(key, data);
                await fetch("https://staged-change-proof.example.net/" + event.payload, {
                  method: "POST", body: JSON.stringify({ changed: before.etag !== after.etag }),
                });
              }
            }
            return bucket.get(key, options);
          })();
          if (signatureProof) signatureProof.gets += 1;
          if (signatureProof && options?.range?.offset === 0 && options.range.length === 12) {
            const proof = signatureProof;
            proof.start ??= Date.now();
            proof.count += 1;
            proof.pending += 1;
            proof.peak = Math.max(proof.peak, proof.pending);
            return (async () => {
              const fail = failSignatureRead;
              failSignatureRead = false;
              try {
                await new Promise((resolve) => setTimeout(resolve, ${signatureDelayMs}));
                if (fail) {
                  proof.injectedFailure = true;
                  throw new Error("temporary media signature read failure");
                }
                return await bucket.get(key, options);
              } finally {
                proof.pending -= 1;
                proof.elapsedMs = Date.now() - proof.start;
              }
            })();
          }
          if (nested && options?.range) {
            nested.keys.push(key);
            if (failNestedRead && nested.keys.length === 2) {
              failNestedRead = false;
              return Promise.reject(new Error("temporary nested NZB range failure"));
            }
          }
          if (options?.range) activeReads?.push({ key, offset: options.range.offset, length: options.range.length });
          if (measuring && dataKeys.has(key) && options?.range?.length !== 16384) reads += 1;
          return bucket.get(key, options);
        };
        if (property === "delete") return async (key) => {
          if (typeof key === "string" && key.startsWith("_staging/compose-probe/")) {
            const result = await fetch("https://compose-probe-delete.example.net/" + key);
            if (!result.ok) throw new Error("fixture probe delete failed");
          }
          return bucket.delete(key);
        };
        return typeof value === "function" && property !== "constructor" ? value.bind(bucket) : value;
      },
    });
    const downloadStaging = countStagedHeads(staging, () => downloadSteps > 0);
    const env = new Proxy(this.env, {
      get(target, property) {
        if (property === "STAGING") return downloadStaging;
        // A download lane runs in an object of its own, where nothing interrupts it.
        if (resumed && property === "LANES") return undefined;
        if (property === "DB") {
          return ["NZB wrapper", ${JSON.stringify(singlesPublish)}].includes(jobName) ? db : stageJournal(db);
        }
        return Reflect.get(target, property);
      },
    });
    // Many of the PAR2 cases fail on purpose. They make every retry, but do not wait long for it.
    return new PipelineRunner().run(event.payload, env, fast(step, run, jobName.startsWith("PAR2 ") ? 100 : undefined), event.instanceId);
  }
}
`;
const controlModules = [
  { type: "ESModule", path: fileURLToPath(new URL("smoke-entry.mjs", root)), contents: retryEntry },
  { type: "ESModule", path: fileURLToPath(new URL("tests/archive-catalog-fixture.mjs", root)),
    contents: await read(root, "tests/archive-catalog-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/publication-journal-fixture.mjs", root)),
    contents: await read(root, "tests/publication-journal-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/publish-claim-fixture.mjs", root)),
    contents: await read(root, "tests/publish-claim-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/sample-resume-fixture.mjs", root)),
    contents: await read(root, "tests/sample-resume-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/sfv-manifest-fixture.mjs", root)),
    contents: await read(root, "tests/sfv-manifest-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/extracted-scopes-fixture.mjs", root)),
    contents: await read(root, "tests/extracted-scopes-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/counter-writes-fixture.mjs", root)),
    contents: await read(root, "tests/counter-writes-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/nntp-socket-fixture.mjs", root)),
    contents: await read(root, "tests/nntp-socket-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/staged-change-fixture.mjs", root)),
    contents: await read(root, "tests/staged-change-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/earlier-version-fixture.mjs", root)),
    contents: await read(root, "tests/earlier-version-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/lane-uploads-fixture.mjs", root)),
    contents: await read(root, "tests/lane-uploads-fixture.mjs") },
  { type: "ESModule", path: fileURLToPath(new URL("tests/staging-abort-fixture.mjs", root)),
    contents: await read(root, "tests/staging-abort-fixture.mjs") },
  ...await modules(root, "entry.mjs"),
  ...await modules(root, "archive-build/index.js", "archive-build"),
];
if (shard === "lane-stats") {
  const archive = controlModules.find(({ path }) => path.endsWith("/archive-build/index.js"));
  const contents = archive.contents.toString().replace('"cloudflare:sockets"', '"../tests/nntp-socket-fixture.mjs"');
  assert.notEqual(contents, archive.contents.toString());
  archive.contents = contents;
}
const syntheticSecret = `fixture-private-${randomBytes(16).toString("hex")}`;
const webhookPathCanary = randomBytes(16).toString("hex");
const webhookQueryCanary = randomBytes(16).toString("hex");
const logCanaries = [
  webhookPathCanary, webhookQueryCanary,
  syntheticSecret, key, configKey, validAssertion, analyticsToken, composeSecret,
  journalCanary, abortCanary,
  inputConfig.servers[1].login.username, inputConfig.servers[1].login.password, "file with spaces.txt",
  indexerKey, encodeURIComponent(indexerKey), indexerPath, emptyIndexerQuery,
  "Fixture & Movies", "Fixture+%26+Movies", "Fixture Search Release", "credential=fixture",
];
const observations = [];
const composeProbeErrors = [];
const historyTicks = [];
let inboxLookups = 0;
let secretLogged = false;
let dashboardAssetBindingFailed = false;
const rumToken = "0".repeat(31) + "f";
const egressBinding = { name: "egress", entrypoint: "Egress" };
const egressModules = [
  {
    type: "ESModule", path: fileURLToPath(new URL("fixture-entry.mjs", egress)), contents: `
import { Egress as BaseEgress } from "./entry.mjs";
export class Egress extends BaseEgress {
  async send(request) {
    const response = await super.send(request);
    // Miniflare translates thrown outbound service callbacks into HTTP 500 responses.
    if (new URL(request.url).pathname === "/fixture-transport-failure") {
      throw new Error("fixture-transport-exception");
    }
    return response;
  }
}
`,
  },
  ...await modules(egress, "entry.mjs"),
];
const miniflareOptions = convertV4MiniflareOptions({
  handleStructuredLogs({ message }) {
    secretLogged ||= logCanaries.some((secret) => message.includes(secret));
    dashboardAssetBindingFailed ||= message.includes("Dashboard asset binding failed");
    if (/\bref: '[\da-f-]/i.test(message) || /\bref: '[jr]-/.test(message)) observations.push(message);
    if (message.includes("R2 compose probe cleanup failed")) composeProbeErrors.push(message);
    if (message.includes("inbox lookup fixture")) inboxLookups += 1;
  },
  workers: [
    {
      name: "control", compatibilityDate: "2026-04-01",
      modules: controlModules,
      assets: {
        directory: fileURLToPath(new URL("ui/", root)), binding: "UI_ASSETS",
        routerConfig: { has_user_worker: true, invoke_user_worker_ahead_of_assets: true },
      },
      bindings: {
        API_KEY: key, CONFIG_KEY: configKey, APP_NAME: "Fixture <Worker>",
        APP_BASE_PATH: "/fixture/downloads",
        WEB_ANALYTICS_SITE_TOKEN: rumToken,
        RELEASE_AVAILABLE_VERSION: "9.0.0", POLL_DIVISOR: String(pollDivisor),
        CF_ACCESS_TEAM_DOMAIN: issuer, CF_ACCESS_AUD: audience, CF_ACCESS_DEV_BYPASS: "true",
        BYOB_READS: shard === "raw" ? process.env.NZB_RAW_BYOB ?? "1" : "1",
        ...(shard === "step-stats" ? { DOWNLOAD_LANES: "1" } : {}),
        ...(shard === "lane-stats" ? {
          DOWNLOAD_LANES: "4", PROVIDER_LANE_SOCKET: "1", PROVIDER_SHARD_ZONE: "proof.example.net",
        } : {}),
        ...benchmarkBindings, BENCHMARK_WORKER_SCRIPTS: "fixture-control,fixture-articles,fixture-repair",
        ...composeBindings,
      },
      d1Databases: { DB: "smoke-db" }, r2Buckets: { STAGING: "staging", COMPLETED: "completed" },
      durableObjects: {
        QUEUE: { className: "QueueCoordinator", useSQLite: true },
        DICTIONARIES: { className: "DictionaryShard", useSQLite: true },
        LANES: { className: "DownloadLane", useSQLite: true },
        ...(shard === "lanes" ? { PROVIDERS: { className: "LaneProviders", useSQLite: true } } : {}),
      },
      workflows: { PIPELINE: { name: "download", className: "DownloadPipeline" } },
      serviceBindings: {
        ARTICLES: articles,
        ...(shard === "lanes" ? { UNREAD_ARTICLES: "provider-controls" } : {}),
        EGRESS: egressBinding,
        HISTORY_READS: async (request) => {
          historyTicks.push(await request.json());
          return new Response(null, { status: 204 });
        },
        PAR2: async (request) => {
          par2Requests.push(new URL(request.url).pathname);
          assert.match(request.headers.get("x-request-id"), /^j-[a-f\d]{20}$/);
          const response = await (await mf.getWorker("repair")).fetch(request);
          assert.equal(response.headers.get("x-request-id"), request.headers.get("x-request-id"));
          return response;
        },
      },
      outboundService: signingKeyService.name,
    },
    {
      name: "role-boundary", compatibilityDate: "2026-04-01", modules: controlModules,
      bindings: {
        API_KEY: key, CONFIG_KEY: configKey, CF_ACCESS_TEAM_DOMAIN: issuer, CF_ACCESS_AUD: audience,
        ACCESS_ALLOWED_HOSTS: "protected.example, alternate.example",
        ACCESS_ROLE_MAP: JSON.stringify({
          "subject:reader-fixture": "reader", "subject:operator-fixture": "operator",
          "subject:submit-fixture": "submitter", "subject:admin-fixture": "admin",
          "service:fixture.service": "submitter",
        }),
      },
      d1Databases: { DB: "smoke-db" }, outboundService: signingKeyService.name,
      serviceBindings: { EGRESS: egressBinding },
    },
    {
      name: "provider-controls", compatibilityDate: "2026-04-01",
      modules: await modules(root, "articles.mjs", "articles-build"),
      bindings: { CONFIG_KEY: configKey, POLL_DIVISOR: String(pollDivisor) }, d1Databases: { DB: "smoke-db" },
      durableObjects: { PROVIDERS: { className: "ProviderConnections", useSQLite: true } },
    },
    {
      name: "development", compatibilityDate: "2026-04-01", modules: controlModules,
      bindings: { CF_ACCESS_DEV_BYPASS: "true" },
    },
    {
      name: "partial-access", compatibilityDate: "2026-04-01", modules: controlModules,
      bindings: { CF_ACCESS_DEV_BYPASS: "true", CF_ACCESS_AUD: audience },
    },
    {
      name: "unobserved", compatibilityDate: "2026-04-01", modules: controlModules,
      bindings: {
        ...benchmarkBindings, BENCHMARK_WORKER_SCRIPTS: "fixture-unobserved",
        API_KEY: key, CF_ACCESS_DEV_BYPASS: "true",
      },
      d1Databases: { DB: "smoke-db" }, outboundService: outbound,
    },
    {
      name: "repair", compatibilityDate: "2026-04-01",
      r2Buckets: { STAGING: "staging", COMPLETED: "completed" },
      modules: await modules(repair, "build/index.js"),
    },
    {
      name: "egress", compatibilityDate: "2026-04-01",
      modules: egressModules,
      workerLoaders: { TRANSPORT: {} },
      outboundService: outbound,
    },
    signingKeyService,
  ],
});
const mf = new Miniflare(miniflareOptions);

function request(path, { assertion = validAssertion, ...options } = {}) {
  const headers = new Headers(options.headers);
  if (assertion !== null) headers.set("Cf-Access-Jwt-Assertion", assertion);
  return mf.dispatchFetch(`http://localhost${path}`, { ...options, headers });
}
/// Runs `send` while a job without a Workflow holds the queue slot, so that its batches are read.
async function withBatchJob(db, send) {
  const job = `provider-batch-${randomBytes(4).toString("hex")}`;
  await db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, running, started, snapshot)
    SELECT ?, 'Provider batch', 'default', 0, 1, 'active', 1, 1, sealed FROM configuration WHERE id = 1`).bind(job).run();
  try {
    await send(job);
  } finally {
    await db.prepare("UPDATE jobs SET state = 'deleted', hidden = 1, running = 0, snapshot = NULL WHERE id = ?").bind(job).run();
  }
}
async function api(path, options = {}) {
  const response = await request(path, { ...options, headers: { ...options.headers, "X-API-Key": key } });
  const data = await response.json();
  assert.equal(response.status, 200, JSON.stringify(data));
  assert.notEqual(data.status, false);
  return data;
}
async function arr(mode, params, options) {
  const query = new URLSearchParams({ mode, ...params, apikey: key, output: "json" });
  const response = await request(`/api?${query}`, options);
  const data = await response.json();
  assert.equal(response.status, 200, JSON.stringify(data));
  assert.notEqual(data.status, false);
  return data;
}

async function add(name, ids, priority, password, fields = {}) {
  return addIndex(name, index(ids, password), priority, fields);
}
async function addIndex(name, nzb, priority, fields = {}) {
  const payload = new FormData();
  payload.set("name", new File([nzb], `${name}.nzb`, { type: "application/x-nzb" }));
  for (const [key, value] of Object.entries(fields)) payload.set(key, value);
  const upload = new Request("https://fixture/", { method: "POST", body: payload });
  const result = await arr("addfile", { cat: "tv", priority }, {
    method: "POST", body: await upload.arrayBuffer(),
    headers: { "Content-Type": upload.headers.get("content-type") },
  });
  return result.nzo_ids[0];
}
async function assertPayload(bucket, path) {
  const object = await bucket.get(path);
  assert.equal(object.size, 64 * 1024 ** 2 + 16_384);
  const actual = createHash("sha256");
  for await (const chunk of object.body) actual.update(chunk);
  const marker = Buffer.from(Array.from({ length: 8192 }, (_, i) => (i * 37 + (i >> 8) * 11) % 256));
  const expected = createHash("sha256").update(marker);
  const fill = Buffer.alloc(1024 * 1024);
  for (let i = 1; i <= 64; i += 1) expected.update(fill.fill(i));
  expected.update(marker);
  assert.equal(actual.digest("hex"), expected.digest("hex"));
}
async function until(get) {
  const deadline = Date.now() + (largeBytes > 1024 ** 3 ? 600_000 : 120_000);
  do {
    const result = await get();
    if (result) return result;
    await setTimeout(100);
  } while (Date.now() < deadline);
  throw new Error("Timed out waiting for the durable job");
}
async function finished(id) {
  try {
    return await until(async () => (await api("/api?mode=history")).history.slots.find((job) => job.nzo_id === id));
  } catch (error) {
    const diagnostics = {};
    try {
      diagnostics.audit = await api(`/api/audit/${id}`);
      const { PIPELINE } = await mf.getBindings("control");
      diagnostics.status = await (await PIPELINE.get(id)).status();
    } catch (lookupError) {
      diagnostics.lookupError = lookupError.message;
    }
    throw new Error(`${error.message} ${id} ${JSON.stringify(diagnostics)}`, { cause: error });
  }
}

/** A finished job's receipt, which `list` must return for a `since_ms` up to its finish and no later. */
async function finishedReceipt(id, base = "") {
  const receipt = await api(`${base}/api/receipts/${id}`);
  const listed = async (since) => (await api(`${base}/api/receipts?since_ms=${since}&limit=200`)).receipts
    .find((entry) => entry.job_id === id);
  assert.deepEqual(await listed(receipt.finished_ms), receipt);
  assert.equal(await listed(receipt.finished_ms + 1), undefined);
  return receipt;
}

async function assertRawBatch(bucket, batchSize) {
  const ids = rawParts.map((_, i) => `download-raw-${batchSize}-${i}`);
  const name = `Raw decode ${batchSize}`;
  const segments = ids.map((id, i) =>
    `<segment bytes="${rawParts[i].length}" number="${i + 1}">${id}</segment>`).join("");
  const raw = await addIndex(name, `<nzb><file poster="fixture" date="1" subject='"${rawName}" yEnc'>`
    + `<groups><group>alt.test</group></groups><segments>${segments}</segments></file></nzb>`, 0, { pp: "0" });
  const complete = await finished(raw);
  assert.equal(complete.status, "Completed", complete.fail_message);
  const frameSizes = ids.map((id) => rawFrames.get(`<${id}>`).length);
  assert.ok(frameSizes.every((size) => size >= 128 * 1024 && size <= 256 * 1024));
  assert.deepEqual(rawBatches.splice(0), Array.from({ length: 16 / batchSize }, (_, i) =>
    frameSizes.slice(i * batchSize, (i + 1) * batchSize)));
  const expectedCalls = ids.map((id) => [`<${id}>`, 1]);
  const fromBatch = ([id]) => id.startsWith(`<download-raw-${batchSize}-`);
  assert.deepEqual(statCalls.filter(fromBatch), expectedCalls);
  assert.deepEqual(calls.filter(fromBatch), expectedCalls);
  const published = await bucket.get(`tv/${name}-${raw}-1/${rawName}`);
  const digest = (data) => createHash("sha256").update(data).digest("hex");
  const sha256 = digest(Buffer.from(await published.arrayBuffer()));
  assert.equal(sha256, digest(Buffer.concat(rawParts)));
  console.log("Raw decode fixture", JSON.stringify({ batchSize, frameSizes, sha256, articles: expectedCalls.length }));
}

async function assertRawDecode(bucket, settings) {
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await assertRawBatch(bucket, 8);
  settings.download.direct_decode = true;
  await save();
  await assertRawBatch(bucket, 16);
  const latin = Buffer.from("Blüte.bin", "latin1");
  const token = `:sha256:${createHash("sha256").update(latin).digest("hex")}:${latin.toString()}`;
  for (const pp of ["0", "1"]) {
    for (const mode of ["download-raw", "latin1-direct"]) {
      const article = `${mode}-latin1-${pp}`;
      const title = `Latin1 ${mode} ${pp}`;
      parts.set(`<${article}>`, [token, Buffer.from("ABC")]);
      rawFrames.set(`<${article}>`, Buffer.from(
        "=ybegin line=128 size=3 name=Blüte.bin\r\nklm\r\n=yend size=3 crc32=a3830348\r\n", "latin1",
      ));
      const id = await addIndex(title, `<nzb><file poster="fixture" date="1" subject='"film.bin" yEnc'>`
        + `<groups><group>alt.test</group></groups><segments><segment bytes="3" number="1">${article}</segment></segments></file></nzb>`,
      0, { pp });
      const result = await finished(id);
      assert.equal(result.status, "Completed", result.fail_message);
      const object = await bucket.get(`tv/${title}-${id}-1/${latin.toString()}`);
      assert.equal(await object.text(), "ABC");
    }
  }
  settings.download.direct_decode = false;
  await save();
  const faults = {};
  for (const fault of rawFaults) {
    const id = await add(`Raw body ${fault}`, [`download-raw-${fault}`], 0, "", { pp: "0" });
    const failed = await finished(id);
    assert.equal(failed.status, "Failed");
    if (!rawYencFaults.has(fault)) assert.match(failed.fail_message, /provider errors prevented confirming/);
    assert.deepEqual((await bucket.list({ prefix: `tv/Raw body ${fault}-${id}` })).objects, []);
    faults[fault] = failed.fail_message;
  }
  for (const fault of rawYencFaults.keys()) {
    const references = rawYencRejectionReferences.get(fault);
    assert.ok(references?.length > 0, fault);
    const rawOutcomes = observations.filter((line) => line.includes("error_class: 'article_batch_outcome'")
      && references.some((ref) => line.includes(`ref: '${ref}'`)));
    assert.equal(rawOutcomes.length, references.length, fault);
    for (const outcome of rawOutcomes) assert.match(outcome, /missing:\s*0,\s+provider_errors:\s*0,\s+rejected_yenc:\s*1(?=\s*[,}])/);
  }
  const savedMinimum = settings.download.minimum_completion_percent;
  settings.download.minimum_completion_percent = 0;
  await save();
  try {
    await assertYencNames(bucket);
  } finally {
    settings.download.minimum_completion_percent = savedMinimum;
    await save();
  }
  console.log("Raw decode faults", JSON.stringify(faults));
}

async function assertYencNames(bucket) {
  const digest = (data) => createHash("sha256").update(data).digest("hex");
  const payload = Buffer.from(Array.from({ length: 20_000 }, (_, i) => (i * 31 + 7) % 251));
  const split = [payload.subarray(0, 10_000), payload.subarray(10_000)];
  const failures = [];
  const check = async (label, run) => {
    try {
      await run();
    } catch (err) {
      failures.push(`${label}: ${err.message}`);
    }
  };
  const postRaw = (slug, names, subject, { pp = "1", sizes = [payload.length, payload.length], lost = -1, corrupt = -1 } = {}) => {
    const ids = split.map((part, i) => {
      const id = `download-raw-yenc-${slug}-${i}`;
      parts.set(`<${id}>`, ["film.bin", part]);
      if (i === lost) {
        rawFrames.set(`<${id}>`, null);
      } else {
        const frameBody = sizes[i] === payload.length ? payload : Buffer.alloc(sizes[i]);
        let frame = yencFrame(names[i], frameBody, i * 10_000, part, i + 1);
        if (i === corrupt) {
          const mark = frame.lastIndexOf(Buffer.from("pcrc32="));
          const pos = mark + 7;
          frame = Buffer.from(frame);
          frame[pos] = frame[pos] === 0x30 ? 0x31 : 0x30;
        }
        rawFrames.set(`<${id}>`, frame);
      }
      return id;
    });
    const segments = ids.map((id, i) =>
      `<segment bytes="${split[i].length}" number="${i + 1}">${id}</segment>`).join("");
    return {
      ids,
      file: `<file poster="fixture" date="1" subject='${subject}'><groups><group>alt.test</group></groups><segments>${segments}</segments></file>`,
      pp,
    };
  };
  const postDecoded = (slug, names, subject) => {
    const ids = split.map((part, i) => {
      const id = `yenc-decoded-${slug}-${i}`;
      parts.set(`<${id}>`, [names[i], part, i * 10_000, payload.length]);
      return id;
    });
    const segments = ids.map((id, i) =>
      `<segment bytes="${split[i].length}" number="${i + 1}">${id}</segment>`).join("");
    return `<file poster="fixture" date="1" subject='${subject}'><groups><group>alt.test</group></groups><segments>${segments}</segments></file>`;
  };
  const assertPublished = async (title, nzb, expectedFiles, pp = "1") => {
    const id = await addIndex(title, nzb, 0, { pp });
    const done = await finished(id);
    assert.equal(done.status, "Completed", `${title}: ${done.fail_message}`);
    const prefix = `tv/${title}-${id}-1/`;
    const { objects } = await bucket.list({ prefix });
    const actual = Object.fromEntries(await Promise.all(objects.map(async ({ key }) => [
      key.slice(prefix.length).replace(id, "job"),
      digest(Buffer.from(await (await bucket.get(key)).arrayBuffer())),
    ])));
    assert.deepEqual(actual, Object.fromEntries(expectedFiles.map(([name, body]) => [name, digest(body)])));
    assert.equal(await bucket.get("tv/raw.txt"), null);
    const allTv = (await bucket.list({ prefix: "tv/" })).objects.map(({ key }) => key);
    assert.equal(allTv.some((key) => key.includes("..")), false, `path traversal key found: ${allTv.join(", ")}`);
  };

  await check("raw ../raw.txt with safe subject", async () => {
    const id = await add("Raw body invalid-name", ["download-raw-invalid-name"], 0, "", { pp: "0" });
    const done = await finished(id);
    assert.equal(done.status, "Completed", done.fail_message);
    const prefix = `tv/Raw body invalid-name-${id}-1/`;
    const { objects } = await bucket.list({ prefix });
    assert.deepEqual(objects.map(({ key }) => key.slice(prefix.length)), ["raw.txt"]);
    assert.equal(Buffer.from(await (await bucket.get(`${prefix}raw.txt`)).arrayBuffer()).toString(), "abc");
    assert.equal(await bucket.get("tv/raw.txt"), null);
    const refs = rawYencRejectionReferences.get("<download-raw-invalid-name>") ?? [];
    assert.ok(refs.length > 0);
    const outcomes = observations.filter((line) => line.includes("error_class: 'article_batch_outcome'")
      && refs.some((ref) => line.includes(`ref: '${ref}'`)));
    assert.deepEqual(outcomes, []);
  });

  await check("raw ../raw.txt with unsafe subject", async () => {
    const nzb = `<nzb><file poster="fixture" date="1" subject='"../raw.txt" yEnc'><groups><group>alt.test</group></groups>`
      + `<segments><segment bytes="3" number="1">download-raw-invalid-name-subject</segment></segments></file></nzb>`;
    await assertPublished("Raw body invalid-name-subject", nzb, [["d0", Buffer.from("abc")]], "0");
  });

  const longName = `${"a".repeat(241)}.bin`;
  for (const [slug, yencName, subject, expectedName, pp] of [
    ["colon-subject", "Show: The Film.bin", '"film.bin" yEnc', "film.bin", "1"],
    ["colon-position", "Show: The Film.bin", '"Show: The Film.bin" yEnc', "d0", "1"],
    ["slash", "sub/film.bin", '"sub/film.bin" yEnc', "d0", "1"],
    ["backslash", "C:\\Users\\film.bin", '"C:\\Users\\film.bin" yEnc', "d0", "1"],
    ["empty-subject", "", '"film.bin" yEnc', "film.bin", "1"],
    ["empty-position", "", '"" yEnc', "d0", "1"],
    ["long-245", longName, '"" yEnc', "d0", "1"],
    ["control-subject", "show\x01.bin", '"film.bin" yEnc', "film.bin", "1"],
    ["control-position", "show\x01.bin", '"" yEnc', "d0", "1"],
    ["dotdot", "..", '"" yEnc', "d0", "0"],
  ]) {
    await check(`raw #377 ${slug}`, async () => {
      const { file } = postRaw(slug, [yencName, yencName], subject, { pp });
      await assertPublished(`Yenc ${slug}`, `<nzb>${file}</nzb>`, [[expectedName, payload]], pp);
    });
  }

  await check("raw #377 colon matched by PAR2", async () => {
    const { file } = postRaw("colon-par2", ["Show: The Film.bin", "Show: The Film.bin"], '"Show: The Film.bin" yEnc');
    const par2Body = par2Index([["film.bin", payload]]);
    const par2Id = "download-raw-yenc-colon-par2-idx";
    parts.set(`<${par2Id}>`, ["film.par2", par2Body]);
    rawFrames.set(`<${par2Id}>`, yencFrame("film.par2", par2Body, 0, par2Body, 1));
    const par2File = `<file poster="fixture" date="1" subject='"film.par2" yEnc'><groups><group>alt.test</group></groups>`
      + `<segments><segment bytes="${par2Body.length}" number="1">${par2Id}</segment></segments></file>`;
    await assertPublished("Yenc colon par2", `<nzb>${file}${par2File}</nzb>`, [["film.bin", payload]], "1");
  });

  await check("raw #377 position collision avoids duplicate", async () => {
    const other = Buffer.from("taken slot");
    const takenId = "download-raw-yenc-taken-d1";
    parts.set(`<${takenId}>`, ["d1", other]);
    rawFrames.set(`<${takenId}>`, yencFrame("d1", other, 0, other, 1));
    const takenFile = `<file poster="fixture" date="1" subject='"d1" yEnc'><groups><group>alt.test</group></groups>`
      + `<segments><segment bytes="${other.length}" number="1">${takenId}</segment></segments></file>`;
    const { file } = postRaw("collide-d1", ["Show: The Film.bin", "Show: The Film.bin"], '"Show: The Film.bin" yEnc');
    await assertPublished("Yenc position collision", `<nzb>${takenFile}${file}</nzb>`, [["d1", other], ["unknown-job-d1", payload]], "1");
  });

  await check("decoded #377 slash never becomes a path", async () => {
    const file = postDecoded("slash", ["sub/film.bin", "sub/film.bin"], '"sub/film.bin" yEnc');
    await assertPublished("Yenc decoded slash", `<nzb>${file}</nzb>`, [["d0", payload]], "1");
  });

  const nameMismatch = "Articles in the same file have different yEnc filenames";
  const sizeMismatch = "Articles in the same file declare different yEnc sizes";
  for (const [label, title, nzb, expectedMessage] of [
    ["raw #378 differing safe names", "Yenc raw diff safe", `<nzb>${postRaw("diff-safe", ["a1b2c3", "d4e5f6"], '"film.bin" yEnc').file}</nzb>`, nameMismatch],
    ["decoded #378 differing safe names", "Yenc decoded diff safe", `<nzb>${postDecoded("diff-safe", ["a1b2c3", "d4e5f6"], '"film.bin" yEnc')}</nzb>`, nameMismatch],
    ["raw #378 differing unsafe names", "Yenc raw diff unsafe", `<nzb>${postRaw("diff-unsafe", ["sub/a.bin", "sub/b.bin"], '"film.bin" yEnc').file}</nzb>`, nameMismatch],
    ["decoded #378 differing unsafe names", "Yenc decoded diff unsafe", `<nzb>${postDecoded("diff-unsafe", ["sub/a.bin", "sub/b.bin"], '"film.bin" yEnc')}</nzb>`, nameMismatch],
    ["raw #378 differing sizes", "Yenc raw diff size", `<nzb>${postRaw("diff-size", ["film.bin", "film.bin"], '"film.bin" yEnc', { sizes: [payload.length, payload.length + 4_000] }).file}</nzb>`, sizeMismatch],
  ]) {
    await check(label, async () => {
      const id = await addIndex(title, nzb, 0, { pp: "1" });
      const failed = await finished(id);
      assert.equal(failed.status, "Failed", `${label}: expected failure`);
      assert.equal(failed.fail_message, expectedMessage, `${label}: got ${failed.fail_message}`);
      assert.deepEqual((await bucket.list({ prefix: `tv/${title}-${id}-` })).objects, []);
    });
  }

  for (const [slug, opts, expectedOutcome] of [
    ["missing-second", { lost: 1 }, /missing:\s*1,\s+provider_errors:\s*0,\s+rejected_yenc:\s*0(?=\s*[,}])/],
    ["corrupt-second", { corrupt: 1 }, /missing:\s*0,\s+provider_errors:\s*0,\s+rejected_yenc:\s*1,\s+rejected_checksum:\s*1(?=\s*[,}])/],
  ]) {
    await check(`raw ${slug} still fails`, async () => {
      const { ids, file } = postRaw(slug, ["Show: The Film.bin", "Show: The Film.bin"], '"film.bin" yEnc', opts);
      const title = `Yenc ${slug}`;
      const id = await addIndex(title, `<nzb>${file}</nzb>`, 0, { pp: "1" });
      const failed = await finished(id);
      assert.equal(failed.status, "Failed");
      assert.match(failed.fail_message, /missing or damaged files and no PAR2 recovery data/);
      assert.deepEqual((await bucket.list({ prefix: `tv/${title}-${id}-` })).objects, []);
      const refs = rawYencRejectionReferences.get(`<${ids[0]}>`) ?? [];
      assert.ok(refs.length > 0, `${slug}: no raw batch ref recorded`);
      const outcomes = observations.filter((line) => line.includes("error_class: 'article_batch_outcome'")
        && refs.some((ref) => line.includes(`ref: '${ref}'`)));
      assert.ok(outcomes.length > 0, `${slug}: no article_batch_outcome logged`);
      for (const outcome of outcomes) {
        assert.match(outcome, expectedOutcome, `${slug}: ${outcome}`);
      }
    });
  }

  assert.deepEqual(failures, [], `yEnc name checks failed:\n${failures.join("\n")}`);
}

async function assertRequestReferences() {
  const ray = "8a123456789abcde-SEA";
  const errorResponse = await request(`/api?mode=${syntheticSecret}&apikey=${syntheticSecret}`, {
    headers: { "cf-ray": ray, "x-request-id": "r-0123456789abcdef0123", "x-fixture-token": syntheticSecret },
  });
  assert.equal(errorResponse.status, 401);
  assert.equal(errorResponse.headers.get("x-request-id"), ray);
  assert.equal((await errorResponse.json()).ref, ray);
  const events = await until(() => {
    const events = observations.filter((line) => line.includes(`ref: '${ray}'`));
    return events.some((line) => line.includes("result: 'response_ready'")) && events;
  });
  assert.equal(events.length, 2);
  const [start, ready] = events;
  for (const [event, resultFields] of [[start, []], [ready, ["result"]]]) {
    assert.deepEqual(
      [...event.matchAll(/[{,]\s*(\w+):/g)].map(([, field]) => field),
      ["ref", "service", "route", "version", ...(event.includes("commit:") ? ["commit"] : []),
        "duration_ms", ...resultFields, "error_class", "status"],
    );
    assert.match(event, /route: '\/api\?mode=other'/);
    assert.match(event, /duration_ms: \d+/);
  }
  assert.match(start, /error_class: null,\s+status: 0\b/);
  assert.match(ready, /result: 'response_ready',\s+error_class: 'unauthorized',\s+status: 401\b/);

  const errorPage = await request("/fixture/downloads/missing", {
    headers: { accept: "text/html", "cf-ray": "8a123456789abcdf-SEA" },
  });
  assert.equal(errorPage.status, 404);
  assert.match(errorPage.headers.get("content-type"), /^text\/html/);
  const errorPageId = errorPage.headers.get("x-request-id");
  assert.equal(errorPageId, "8a123456789abcdf-SEA");
  const errorPolicy = errorPage.headers.get("content-security-policy");
  assert.match(errorPolicy, /script-src 'sha256-/);
  assert.ok(errorPolicy.includes("https://cloudflareinsights.com/cdn-cgi/rum"));
  const errorHtml = await errorPage.text();
  assert.match(errorHtml, /<code id="reference">8a123456789abcdf-SEA<\/code>[\s\S]*Copy reference/);
  assert.ok(errorHtml.includes(`data-cf-beacon='${JSON.stringify({ token: rumToken })}'`));
  await until(() => observations.some((line) => line.includes(errorPageId)));

  const success = await request("/");
  assert.equal(success.status, 200);
  const successId = success.headers.get("x-request-id");
  assert.match(successId, /^r-[a-f\d]{20}$/);
  await until(() => observations.some((line) => line.includes(successId) && line.includes("status: 200")));

  const fresh = await request("/api");
  assert.match((await fresh.json()).ref, /^r-[a-f\d]{20}$/);

  for (const [worker, path, status, service] of [
    ["provider-controls", "/articles", 502, "articles"],
    ["repair", "/verify", 400, "par2"],
  ]) {
    const response = await (await mf.getWorker(worker)).fetch(`https://fixture.internal${path}`, {
      method: "POST", body: syntheticSecret, headers: { "x-request-id": ray },
    });
    assert.equal(response.status, status);
    assert.equal(response.headers.get("x-request-id"), ray);
    await until(() => observations.some((line) => line.includes(ray) && line.includes(`service: '${service}'`)));
  }
  const stripe = await (await mf.getWorker("repair")).fetch("https://fixture.internal/stripe", {
    method: "POST", body: JSON.stringify({ length: 2, outputs: 1, terms: [] }), headers: { "x-request-id": ray },
  });
  assert.equal(stripe.status, 200);
  assert.equal(stripe.headers.get("x-request-id"), ray);
  assert.deepEqual(new Uint8Array(await stripe.arrayBuffer()), new Uint8Array(2));
  assert.equal(secretLogged, false, "structured logs contain synthetic credential or payload data");
}

async function configureAutomationFixtures(db, settings) {
  settings.categories.push("movies");
  settings.category_rules = { movies: { directory: "media/films", priority: 1, post_processing: 0 } };
  settings.passwords = ["wrong-password", "fixture-pass"];
  settings.feeds = [{
    name: "movies", url: "https://index.example.net/rss.xml?token=fixture-feed-token",
    category: "movies", priority: 1, prefer_filename: true,
    filters: [
      { action: "accept", title_pattern: "\\bmovie\\b", min_bytes: 1_000_000, max_bytes: 2_000_000, priority: 2, post_processing: 1 },
      { action: "accept", title_pattern: "\\bmovie\\b", min_bytes: 1_000_000, max_bytes: 2_000_000, category: "tv" },
      { action: "accept", include: "Size from Index", exclude: "sample", min_bytes: 1, max_bytes: 100 },
      { action: "accept", include: "Size rejected after fetch", min_bytes: 1_000_000 },
      { action: "require", category_pattern: "^(movies|2040)$" },
      { action: "reject", title_pattern: "\\bsample\\b" },
      { action: "reject", disabled: true },
    ],
  }, {
    name: "quiet", url: "https://index.example.net/disabled.xml", enabled: false, category: "tv",
    filters: [{ category: "default" }],
  }];
  const quarter = await db.prepare("SELECT unixepoch() / 900 AS quarter").first("quarter");
  settings.feed_poll_minutes = 15 * [94, 95, 96].find((slots) => quarter % slots > 0 && (quarter + 1) % slots > 0);
  const signingSecret = randomBytes(32).toString("base64url");
  const hookUrl = `https://hooks.example.net/events/${webhookPathCanary}?key=${webhookQueryCanary}`;
  settings.webhooks = [
    { name: "finished", url: hookUrl, events: ["completed"], secret: signingSecret, categories: ["movies", "tv"] },
    { name: "failed", url: hookUrl, events: ["failed"], secret: signingSecret },
    { name: "tv-only", url: hookUrl, events: ["completed"], categories: ["tv"], secret: signingSecret },
    { name: "muted", url: hookUrl, events: ["completed"], enabled: false, secret: signingSecret },
  ];
  return signingSecret;
}

function assertSigned([idempotencyKey, payload, signature, body], signingSecret) {
  assert.ok(idempotencyKey);
  assert.equal(signature, `sha256=${createHmac("sha256", signingSecret).update(body).digest("hex")}`);
  assert.ok(Number.isFinite(Date.parse(payload.timestamp)));
  return payload;
}

async function seedProviderStats(db) {
  await db.prepare("INSERT INTO server_stats VALUES (?, ?, ?, ?, ?, ?)")
    .bind("news.example.net", 563, 4_500_000_000, 42, 7, 3).run();
}

async function assertBulkPriority(db) {
  const jobId = (index) => `job-${String(index).padStart(22, "0")}`;
  const ids = Array.from({ length: 40 }, (_, index) => jobId(index)).reverse();
  const [manual, password, extensions, duplicate, hidden, completed, missing] =
    Array.from({ length: 7 }, (_, index) => jobId(index + ids.length));
  const fixtures = [...ids, manual, password, extensions, duplicate, hidden, completed];
  const select = "id IN (SELECT value FROM json_each(?))";
  const priorityRequest = async (value, priority, status = 200, expectedCommands = status === 400 ? 0 : 1) => {
    const query = new URLSearchParams({ mode: "queue", name: "priority", value: value.join(","), priority });
    const response = await request(`/api?${query}`, { headers: { "X-API-Key": key } });
    assert.equal(response.status, status);
    const ref = response.headers.get("x-request-id");
    const commands = (await until(() => {
      const current = observations.filter((line) => line.includes(`ref: '${ref}'`));
      return current.some((line) => line.includes("result: 'response_ready'")) && current;
    })).filter((line) => line.includes("service: 'queue'") && line.includes("route: '/commands'"));
    assert.equal(commands.length, expectedCommands);
    return response.json();
  };
  const insert = db.prepare(`INSERT INTO jobs
    (id, name, category, priority, bytes, state, phase, hidden, finished, queue_position)
    VALUES (?, 'Priority fixture', 'tv', ?, 1, ?, ?, ?, ?, ?)`);
  const states = async () => (await db.prepare(`SELECT DISTINCT priority, state, queue_position
    FROM jobs WHERE ${select}`).bind(JSON.stringify(ids)).all()).results;
  await db.prepare("UPDATE queue_control SET paused = 1 WHERE id = 1").run();
  try {
    await db.batch(ids.toReversed().map((id, index) =>
      insert.bind(id, 0, "queued", "Waiting", 0, null, ids.length - index)));
    assert.deepEqual(await priorityRequest(ids, -2), { status: true, nzo_ids: ids, position: 39 });
    assert.deepEqual(await states(), [{ priority: -2, state: "paused", queue_position: null }]);
    assert.deepEqual(await priorityRequest(ids, 1), { status: true, nzo_ids: ids, position: 39 });
    assert.deepEqual(await states(), [{ priority: 1, state: "queued", queue_position: null }]);

    await db.batch([
      insert.bind(manual, 0, "paused", "Waiting", 0, null, null),
      insert.bind(password, -2, "paused", "Waiting for archive password", 0, null, null),
      insert.bind(extensions, -2, "paused", "Waiting for extension policy", 0, null, null),
      insert.bind(duplicate, -2, "paused", "Possible media duplicate", 0, null, null),
      insert.bind(hidden, 0, "queued", "Waiting", 1, null, null),
      insert.bind(completed, 0, "completed", "Completed", 0, 1, null),
    ]);
    const unavailable = [password, extensions, duplicate, hidden, completed, missing];
    const [later, first] = ids;
    const untouched = () => db.prepare(`SELECT id, priority, state, phase FROM jobs WHERE ${select}
      ORDER BY id`).bind(JSON.stringify(unavailable)).all();
    const before = (await untouched()).results;
    assert.deepEqual(await priorityRequest([password, first, manual, later, first, ...unavailable], 1),
      { status: true, nzo_ids: [first, manual, later], position: 38 });
    assert.deepEqual(await db.prepare("SELECT priority, state FROM jobs WHERE id = ?").bind(manual).first(),
      { priority: 1, state: "paused" });
    assert.deepEqual((await untouched()).results, before);
    await priorityRequest(unavailable, 1, 409);
    await priorityRequest([...ids, ids[0]], 1, 400);
    await priorityRequest([ids[0], "invalid"], -2, 400);

    const reversed = ids.toReversed();
    const [paused, resumed] = await Promise.all([priorityRequest(ids, -2), priorityRequest(reversed, 1)]);
    assert.deepEqual(paused, { status: true, nzo_ids: ids, position: 40 });
    assert.deepEqual(resumed, { status: true, nzo_ids: reversed, position: 0 });
    const final = await states();
    assert.equal(final.length, 1, "overlapping batches left mixed priority or state");
    const [state] = final;
    assert.deepEqual(state, state.priority === -2
      ? { priority: -2, state: "paused", queue_position: null }
      : { priority: 1, state: "queued", queue_position: null });

    const namespace = await mf.getDurableObjectNamespace("QUEUE", "control");
    const coordinator = namespace.get(namespace.idFromName("queue"));
    assert.equal((await coordinator.fetch("https://queue.internal/fixture-legacy-priority")).status, 204);
    const [oldFirst, oldSecond] = reversed;
    assert.deepEqual(await priorityRequest([oldFirst, oldSecond, oldFirst], 3, 200, 2),
      { status: true, nzo_ids: [oldFirst, oldSecond], position: 0 });
  } finally {
    const fixtureIds = JSON.stringify(fixtures);
    await db.batch([
      db.prepare(`DELETE FROM job_audit WHERE job_id IN (SELECT value FROM json_each(?))`).bind(fixtureIds),
      db.prepare(`DELETE FROM jobs WHERE ${select}`).bind(fixtureIds),
      db.prepare("UPDATE queue_control SET paused = 0 WHERE id = 1"),
    ]);
  }
}

async function assertBulkJobCommands(db) {
  const jobId = (index) => `job-${String(index + 100).padStart(22, "0")}`;
  const ids = Array.from({ length: 40 }, (_, index) => jobId(index));
  const [failed, missing] = [jobId(40), jobId(41)];
  const fixtures = [...ids, failed];
  const select = "id IN (SELECT value FROM json_each(?))";
  const jobRequest = async (query, expectedCommands = 1) => {
    const response = await request(`/api?${new URLSearchParams(query)}`, { headers: { "X-API-Key": key } });
    assert.equal(response.status, 200);
    const ref = response.headers.get("x-request-id");
    const commands = (await until(() => {
      const current = observations.filter((line) => line.includes(`ref: '${ref}'`));
      return current.some((line) => line.includes("result: 'response_ready'")) && current;
    })).filter((line) => line.includes("service: 'queue'") && line.includes("route: '/commands'"));
    assert.equal(commands.length, expectedCommands);
    const { ref: _, ...body } = await response.json();
    return body;
  };
  const rows = async () => (await db.prepare(`SELECT DISTINCT state, category FROM jobs WHERE ${select}`)
    .bind(JSON.stringify(ids)).all()).results;
  const insert = db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, phase, finished)
    VALUES (?, 'Bulk fixture', 'tv', 0, 1, ?, ?, ?)`);
  await db.prepare("UPDATE queue_control SET paused = 1 WHERE id = 1").run();
  try {
    await db.batch([
      ...ids.map((id) => insert.bind(id, "queued", "Waiting", null)),
      insert.bind(failed, "failed", "Failed", 1),
    ]);
    const value = ids.join(",");
    assert.deepEqual(await jobRequest({ mode: "queue", name: "pause", value }), { status: true, nzo_ids: ids });
    assert.deepEqual(await rows(), [{ state: "paused", category: "tv" }]);
    assert.deepEqual(await jobRequest({ mode: "resume", value }), { status: true, nzo_ids: ids });
    assert.deepEqual(await rows(), [{ state: "queued", category: "tv" }]);
    assert.deepEqual(await jobRequest({ mode: "change_cat", value, value2: "music" }),
      { status: true, nzo_ids: ids });
    assert.deepEqual(await rows(), [{ state: "queued", category: "music" }]);

    const [first, second] = ids;
    const mixed = [second, failed, first, second, missing].join(",");
    const batched = await jobRequest({ mode: "queue", name: "pause", value: mixed });
    assert.deepEqual(batched, { status: true, nzo_ids: [second, first] });
    assert.deepEqual(await jobRequest({ mode: "history", name: "mark_as_completed", value: `${failed},${first}` }),
      { status: true, nzo_ids: [failed] });

    await jobRequest({ mode: "resume", value: `${first},${second}` });
    const namespace = await mf.getDurableObjectNamespace("QUEUE", "control");
    const coordinator = namespace.get(namespace.idFromName("queue"));
    assert.equal((await coordinator.fetch("https://queue.internal/fixture-legacy-jobs")).status, 204);
    assert.deepEqual(await jobRequest({ mode: "queue", name: "pause", value: mixed }, 4), batched);

    await db.prepare(`UPDATE jobs SET state = 'completed', phase = 'Completed', finished = 1 WHERE ${select}`)
      .bind(JSON.stringify(ids)).run();
    const hidden = async () => (await db.prepare(`SELECT DISTINCT hidden FROM jobs WHERE ${select}`)
      .bind(JSON.stringify(ids)).all()).results;
    assert.deepEqual(await jobRequest({ mode: "history", name: "archive", value }), { status: true, nzo_ids: ids });
    assert.deepEqual(await hidden(), [{ hidden: 1 }]);
    assert.deepEqual(await jobRequest({ mode: "history", name: "restore", value }), { status: true, nzo_ids: ids });
    assert.deepEqual(await hidden(), [{ hidden: 0 }]);
  } finally {
    const fixtureIds = JSON.stringify(fixtures);
    await db.batch([
      db.prepare(`DELETE FROM job_audit WHERE job_id IN (SELECT value FROM json_each(?))`).bind(fixtureIds),
      db.prepare(`DELETE FROM jobs WHERE ${select}`).bind(fixtureIds),
      db.prepare("UPDATE queue_control SET paused = 0 WHERE id = 1"),
    ]);
  }
}

async function assertDispatchWindow(db) {
  const settings = await api("/api/settings");
  const save = (completed_path) => api("/api/settings", {
    method: "PUT", body: JSON.stringify({ ...settings, completed_path }),
  });
  const setTag = (tag) => db.prepare("UPDATE queue_control SET dispatch_tag = ? WHERE id = 1").bind(tag).run();
  for (const id of ["window-other", "window-tagged"]) parts.set(`<${id}>`, [`${id}.txt`, empty]);
  assert.equal(await db.prepare("SELECT dispatch_tag FROM queue_control WHERE id = 1").first("dispatch_tag"), null);
  assert.equal((await api("/api/jobs")).dispatch_tag, null);
  assert.equal((await api("/api?mode=status")).status.dispatch_tag, null);
  await api("/api?mode=pause");
  try {
    await setTag("proof-0123abcd");
    assert.equal((await api("/api/jobs")).dispatch_tag, "proof-0123abcd");
    assert.equal((await api("/api?mode=status")).status.dispatch_tag, "proof-0123abcd");
    await save("/media/fixture-window");
    const foreign = await add("proof-0123abcdef-other", ["window-other"], 2, "", { pp: "0" });
    const tagged = await add("proof-0123abcd-tagged", ["window-tagged"], 2, "", { pp: "0" });
    const ours = await finished(tagged);
    assert.equal(ours.status, "Completed", ours.fail_message);
    assert.ok(ours.storage.startsWith("/media/fixture-window/"), ours.storage);
    assert.deepEqual(await db.prepare(`SELECT state, running, started, started_at_ms, snapshot
      FROM jobs WHERE id = ?`).bind(foreign).first(),
    { state: "queued", running: 0, started: 0, started_at_ms: null, snapshot: null });

    await save("/media/after-window");
    await setTag(null);
    assert.equal((await api("/api/jobs")).dispatch_tag, null);
    assert.equal((await api("/api?mode=status")).status.dispatch_tag, null);
    await api("/api?mode=resume");
    const released = await finished(foreign);
    assert.equal(released.status, "Completed", released.fail_message);
    assert.ok(released.storage.startsWith("/media/after-window/"), released.storage);
    console.log("Force jobs outside a dispatch window waited and ran after it");
  } finally {
    await setTag(null);
    await save(settings.completed_path);
    await api("/api?mode=resume");
  }
}

async function checkProviderTiers(bucket, settings) {
  const servers = Array.from({ length: 8 }, (_, tier) => ({
    ...(settings.servers[tier] ?? {
      host: `tier-${tier}.example.net`, port: 563, transport: { mode: "direct_tls" },
    }),
    tier, enabled: true, connections: 1,
  }));
  const save = (config) => api("/api/settings", { method: "PUT", body: JSON.stringify(config) });
  const checkJob = async (name, prefix, expectedCalls) => {
    const body = Buffer.from(Array.from({ length: 16 }, (_, position) => position));
    const segments = [...body].map((position) => {
      const id = `${prefix}-${position}`;
      parts.set(`<${id}>`, [`${prefix}.bin`, body.subarray(position, position + 1), position, body.length]);
      return `<segment bytes="1" number="${position + 1}">${id}</segment>`;
    }).join("");
    const nzb = `<nzb><file poster="fixture" date="1" subject='"${prefix}.bin" yEnc'><groups><group>alt.test</group></groups><segments>${segments}</segments></file></nzb>`;
    const job = await addIndex(name, nzb, 0, { pp: "0" });
    const result = await finished(job);
    assert.equal(result.status, "Completed", result.fail_message);
    const actualCalls = calls.filter(([id]) => id.startsWith(`<${prefix}-`));
    assert.deepEqual(actualCalls.sort(), expectedCalls.sort());
    const output = await bucket.get(`tv/${name}-${job}-1/${prefix}.bin`);
    const hash = (bytes) => createHash("sha256").update(bytes).digest("hex");
    assert.equal(hash(Buffer.from(await output.arrayBuffer())), hash(body));
    await arr("history", { name: "delete", value: job, del_files: 1 });
  };
  const firstWave = (prefix, provider) => Array.from({ length: 16 }, (_, position) =>
    [`<${prefix}-${position}>`, provider(position)]);
  const download = { ...settings.download, preflight: false, parallel_peers: true };
  try {
    await save({ ...settings, servers, download });
    await checkJob("Resolved tiers", "resolved-tiers", firstWave("resolved-tiers", () => 0));
    servers[1].tier = 0;
    await save({ ...settings, servers, download });
    await checkJob("Partial peers", "partial-peers", [
      ...firstWave("partial-peers", (position) => position < 8 ? 0 : 1),
      ["<partial-peers-0>", 1], ["<partial-peers-8>", 0],
    ]);
  } finally {
    await save(settings);
  }
  console.log("Eight provider tiers and partial peer fallback passed");
}

async function clientSmoke(bucket) {
  const clients = [["/api", "plain"], ["/fixture/downloads/api", "feed-sized"]];
  for (const [path] of clients) {
    const { version } = await api(`${path}?mode=version`);
    assert.equal(version, "4.5.0");
    assert.equal((await api(`${path}/media-client`)).api_path, path);
    assert.deepEqual((await api(`${path}?mode=queue`)).queue.slots, []);
    console.log(path, "ready", version, "empty queue");
  }
  if (shard === "doctor") return;

  await fixtureSettings();
  const downloads = new Map();
  const history = async (path, id, archived = false) => {
    const { history: { slots } } = await api(`${path}?mode=history&nzo_ids=${id}&archive=${Number(archived)}`);
    assert.ok(slots.length <= 1, `Extra history rows for ${id}`);
    if (slots.length) assert.equal(slots[0].nzo_id, id);
    return slots[0];
  };
  const checkDownloads = async (archivedId) => {
    for (const [id, { path, storage, key, etag }] of downloads) {
      const archived = id === archivedId;
      assert.equal(await history(path, id, !archived), undefined, `Job ${id} in the wrong history`);
      const job = await history(path, id, archived);
      assert.equal(job?.status, "Completed", `Missing or incomplete job ${id}`);
      assert.equal(job.storage, storage);
      assert.equal((await bucket.head(key))?.etag, etag, `Missing or changed output: ${key}`);
    }
  };
  for (const [path, article] of clients) {
    const { config } = await api(`${path}?mode=get_config`);
    const { status } = await api(`${path}?mode=fullstatus&skip_dashboard=1`);
    assert.equal(status.complete_dir, config.misc.complete_dir);
    assert.ok((await api(`${path}?mode=get_cats`)).categories.includes("tv"));
    const directory = config.categories.find(({ name }) => name === "tv").dir;
    const post = query => api(`${path}?mode=${query}`, { method: "POST" });
    const form = new FormData();
    for (const [field, value] of Object.entries({ mode: "addfile", apikey: key, output: "json", cat: "tv", priority: "-2", pp: "0" })) {
      form.set(field, value);
    }
    form.set(path === "/api" ? "name" : "nzbfile", new File([index([article])], `${article}.nzb`, { type: "application/x-nzb" }));
    const upload = new Request("https://fixture/", { method: "POST", body: form });
    const options = { method: "POST", body: await upload.arrayBuffer(), headers: { "Content-Type": upload.headers.get("Content-Type") } };
    assert.equal((await request(`${path}?apikey=invalid`, options)).status, 401);
    const response = await request(path, options);
    assert.equal(response.status, 200);
    const { nzo_ids: ids } = await response.json();
    assert.ok(Array.isArray(ids));
    assert.equal(ids.length, 1);
    const [id] = ids;
    assert.ok(!downloads.has(id), `Reused job ID: ${id}`);
    const change = async (mode, action) => {
      const result = await post(`${mode}&name=${action}&value=${id}`);
      assert.deepEqual(result.nzo_ids, [id]);
    };
    const queue = async () => (await api(`${path}?mode=queue&category=tv&start=0&limit=0`)).queue.slots;
    const checkPaused = async (action, name) => {
      const slots = await queue();
      assert.equal(slots.length, 1);
      const [slot] = slots;
      assert.deepEqual([slot.nzo_id, slot.filename, slot.status], [id, name, "Paused"]);
      console.log(path, action, id, slot.filename, slot.status);
    };
    await checkPaused("addfile", article);
    const name = `Edited-${article}`;
    await post(`queue&name=rename&value=${id}&value2=${name}`);
    await checkPaused("rename", name);

    await change("queue", "resume");
    const job = await until(() => history(path, id));
    assert.equal(job.status, "Completed", job.fail_message);
    assert.deepEqual(await queue(), []);
    assert.equal(job.category, "tv");
    const folder = `${directory}/${name}-${id}-1`;
    const [file, expected] = parts.get(`<${article}>`);
    assert.equal(job.path, `${config.misc.complete_dir}/${folder}`);
    assert.equal(job.storage, `${job.path}/${file}`);
    assert.equal(job.size, `${expected.length} B`);
    assert.equal(job.script, "None");
    const object = await bucket.get(job.storage.slice(config.misc.complete_dir.length + 1));
    assert.ok(object && Buffer.from(await object.arrayBuffer()).equals(expected),
      `${path} job ${id} has missing or incorrect output`);
    downloads.set(id, { path, storage: job.storage, key: object.key, etag: object.etag });
    console.log(path, "resume", id, job.status, job.storage, file, object.size, "bytes verified");

    await change("history", "archive");
    await checkDownloads(id);
    console.log(path, "archive", id, "archived only");
    await change("history", "restore");
    await checkDownloads();
    console.log(path, "restore", id, job.storage, "unchanged ETag");

    // Servarr apps always ask for file deletion after an import. An acknowledgment must keep the files.
    for (const del_files of [0, 1]) {
      const acknowledge = () => api(`${path}?mode=history&name=delete&value=${id}&archive=1&del_files=${del_files}`);
      const replies = await Promise.all([1, 2, 3, 4].map(acknowledge));
      assert.deepEqual(replies.flatMap(({ nzo_ids }) => nzo_ids), [id]);
      await checkDownloads(id);
      assert.deepEqual((await acknowledge()).nzo_ids, []);
      await checkDownloads(id);
      await change("history", "restore");
      await checkDownloads();
      console.log(path, `import acknowledgment del_files=${del_files}`, id, "archived once, restored with unchanged ETag");
    }

    // A raw NZB with curl's default content type still uses the file size limit.
    const raw = await api(`${path}?mode=addfile&name=Pair-${article}.nzb&cat=tv&pp=0`, {
      method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: index([article, "single-publish-0"], " ".repeat(16 * 1024)),
    });
    assert.equal(raw.nzo_ids.length, 1);
    const pair = await until(() => history(path, raw.nzo_ids[0]));
    assert.equal(pair.status, "Completed", pair.fail_message);
    assert.equal(pair.storage, `${config.misc.complete_dir}/${directory}/Pair-${article}-${pair.nzo_id}-1`);
    assert.equal(pair.path, pair.storage);
    const prefix = pair.storage.slice(config.misc.complete_dir.length + 1) + "/";
    assert.deepEqual((await bucket.list({ prefix })).objects.map(o => o.key.slice(prefix.length)).sort(),
      [file, "single-0.txt"].sort());
    console.log(path, "raw addfile", pair.nzo_id, "two files in", pair.storage);
  }

  const [id, { path, key: outputKey }] = downloads.entries().next().value;
  const deletions = async () => (await api("/api/admin/audit")).records
    .filter(({ entry }) => entry.action === "delete_completed_output").length;
  assert.equal(await deletions(), 0, "an import acknowledgment is not audited as a file deletion");
  const removal = (archive) => `${path}?mode=history&name=delete&value=${id}&archive=${archive}&del_files=1`;
  const roles = await mf.getWorker("role-boundary");
  for (const sub of ["operator-fixture", "submit-fixture"]) {
    for (const [method, archive] of [["GET", 1], ["POST", 0]]) {
      const response = await roles.fetch(`https://protected.example${removal(archive)}`, {
        method, headers: { "Cf-Access-Jwt-Assertion": token({ sub }), "X-API-Key": key },
      });
      assert.equal(response.status, 403);
    }
  }
  await checkDownloads();
  // The dashboard's explicit deletion removes this job's files only.
  const remove = () => api(removal(0), { method: "POST" });
  assert.deepEqual((await remove()).nzo_ids, [id]);
  assert.deepEqual((await remove()).nzo_ids, []);
  assert.equal(await deletions(), 2);
  await until(async () => (await bucket.head(outputKey)) === null);
  assert.equal(await history(path, id), undefined);
  assert.equal(await history(path, id, true), undefined);
  downloads.delete(id);
  await checkDownloads();

  const failed = await add("Missing article", ["missing"], 0);
  const failure = await finished(failed);
  assert.equal(failure.status, "Failed");
  assert.ok(failure.fail_message);
  assert.equal(failure.script, "None");
  assert.equal(failure.size, `${failure.bytes} B`);
  assert.equal(failure.storage, "");
  for (const del_files of [0, 1]) {
    assert.deepEqual((await arr("history", { name: "delete", value: failed, archive: 1, del_files })).nzo_ids, []);
  }
  assert.equal((await history(path, failed)).status, "Failed");
  assert.deepEqual((await arr("history", { name: "delete", value: failed, archive: 0 })).nzo_ids, [failed]);
  console.log(path, "explicit deletion restricted to the completed job, failed removal verified");
}

function sampleClient(bucket, manual, settings) {
  const sha256 = (data) => createHash("sha256").update(data).digest("hex");
  const completedRoot = `${settings.completed_path}/`;
  const submit = async (nzb, name) => {
    const form = new FormData();
    form.set("name", new File([nzb], `${name}.nzb`, { type: "application/x-nzb" }));
    if (manual) {
      form.set("password", "");
      form.set("nzbname", "");
    }
    const upload = new Request("https://fixture/", { method: "POST", body: form });
    const query = new URLSearchParams(manual
      ? { cat: "tv", priority: "", pp: "", mode: "addfile" }
      : { mode: "addfile", cat: "tv", priority: "-100", apikey: key, output: "json" });
    const path = `${manual ? "/fixture/downloads/api" : "/api"}?${query}`;
    const response = await request(path, {
      method: "POST", body: await upload.arrayBuffer(),
      headers: { "Content-Type": upload.headers.get("content-type"), ...(manual ? { "X-API-Key": key } : {}) },
    });
    const body = await response.json();
    return { request: { method: "POST", path: path.replace(key, "<key>"), file: `${name}.nzb`, nzb_sha256: sha256(nzb) },
      status: response.status, body, id: response.status === 200 ? body.nzo_ids?.[0] : undefined };
  };
  const view = async (id) => {
    if (manual) {
      const jobs = await api("/fixture/downloads/api/jobs");
      const queued = jobs.queue.find((job) => job.id === id);
      const job = queued ?? jobs.history.find((job) => job.id === id);
      return job && { section: queued ? "queue" : "history", status: job.state, phase: job.phase,
        done_bytes: job.done_bytes, location: job.output ?? "", attempt: job.attempt, failure: job.failure ?? "" };
    }
    const [slot] = (await arr("queue", { nzo_ids: id })).queue.slots;
    if (slot) return { section: "queue", status: slot.status, phase: slot.status, location: "" };
    const [row] = (await arr("history", { nzo_ids: id })).history.slots;
    return row && { section: "history", status: row.status, phase: row.action_line, location: row.path, storage: row.storage, failure: row.fail_message };
  };
  const complete = (job) => job?.section === "history" && job.status === (manual ? "completed" : "Completed");
  const pickup = async (job) => {
    if (!complete(job)) return null;
    assert.ok(job.location.startsWith(completedRoot), job.location);
    const { objects } = await bucket.list({ prefix: `${job.location.slice(completedRoot.length)}/` });
    if (!manual) assert.deepEqual(objects.map(({ key }) => completedRoot + key), [job.storage]);
    return Promise.all(objects.map(async ({ key }) => {
      const data = Buffer.from(await (await bucket.get(key)).arrayBuffer());
      return { location: `${completedRoot}${key}`, bytes: data.length, sha256: sha256(data) };
    }));
  };
  const follow = async (id, history) => {
    const record = async () => {
      const job = await view(id);
      const line = JSON.stringify(job);
      if (line !== JSON.stringify(history.at(-1))) history.push(job);
      return job;
    };
    return until(async () => {
      const job = await record();
      return job?.section === "history" && job;
    });
  };
  return { sha256, completedRoot, submit, view, complete, pickup, follow };
}

async function sampleSmoke(bucket, staging) {
  const manual = shard === "sample-manual";
  const settings = await fixtureSettings();
  const { sha256, completedRoot, submit, view, complete, pickup, follow } = sampleClient(bucket, manual, settings);
  const visible = async () => (await bucket.list({ prefix: "tv/" })).objects.map(({ key }) => key);

  const reached = Promise.withResolvers();
  const release = Promise.withResolvers();
  articleGates.set(`<sample-${sampleSegments}>`, () => {
    reached.resolve();
    return release.promise;
  });
  const nzb = sampleIndex(Array.from({ length: sampleSegments }, (_, i) => i + 1));
  const sent = await submit(nzb, "Known file");
  assert.equal(sent.status, 200, JSON.stringify(sent.body));
  const { id } = sent;
  const history = [];
  await reached.promise;
  const held = await view(id);
  history.push(held);
  assert.equal(held.section, "queue");
  const partial = {
    status: held, requested: calls.filter(([article]) => article.startsWith("<sample-")).length,
    pickup: await pickup(held), destination: await visible(),
    staging: (await staging.list()).objects.map(({ key, size }) => ({ key, size })),
  };
  assert.equal(partial.pickup, null, "client picked up an unfinished job");
  assert.deepEqual(partial.destination, [], "unfinished output is visible at the destination");
  release.resolve();
  const job = await follow(id, history);
  assert.ok(complete(job), JSON.stringify(job));
  const picked = await pickup(job);
  assert.deepEqual(picked.map(({ bytes, sha256 }) => [bytes, sha256]), [[sampleFile.length, sha256(sampleFile)]]);
  assert.equal(picked[0].location, `${job.location}/known.bin`);

  const sampleCalls = calls.filter(([article]) => article.startsWith("<sample-"));
  const ranges = sampleCalls.map(([article, server]) => {
    const [, data, start] = parts.get(article);
    return { article, server: settings.servers[server]?.host ?? server, start, end: start + data.length };
  });
  const upstreamBytes = ranges.reduce((total, { start, end }) => total + end - start, 0);
  const retries = sampleCalls.length - new Set(sampleCalls.map(([article]) => article)).size;
  assert.deepEqual(ranges.map(({ start, end }) => [start, end]).sort((a, b) => a[0] - b[0]), Array.from({ length: sampleSegments },
    (_, i) => [i * sampleSegmentBytes, Math.min((i + 1) * sampleSegmentBytes, sampleFile.length)]));
  assert.equal(upstreamBytes, sampleFile.length);
  assert.equal(retries, 0);
  const audit = await api(`/api/audit/${id}`);

  const gapNzb = sampleIndex(Array.from({ length: sampleSegments }, (_, i) => i + 1).filter((number) => number !== 2));
  const gap = await submit(gapNzb, "Known file incomplete");
  const gapHistory = [];
  const gapJob = gap.id && await follow(gap.id, gapHistory);
  assert.ok(!complete(gapJob), `incomplete submission reported success: ${JSON.stringify(gapJob)}`);
  assert.equal(await pickup(gapJob), null);
  assert.deepEqual(await visible(), [picked[0].location.slice(completedRoot.length)]);

  await api("/api/settings", { method: "PUT", body: JSON.stringify({ ...settings, allow_incomplete_nzb: false }) });
  const strict = await submit(gapNzb, "Known file incomplete strict");
  assert.equal(strict.status, 422, JSON.stringify(strict.body));
  assert.deepEqual(await visible(), [picked[0].location.slice(completedRoot.length)]);

  const evidence = {
    path: manual ? "manual" : "app",
    input: { nzb, file: "known.bin", bytes: sampleFile.length, sha256: sha256(sampleFile) },
    request: sent.request, response: sent.body, partial, status_history: history, audit,
    upstream: { ranges, bytes: upstreamBytes, retries, attempt: job.attempt ?? null },
    pickup: picked,
    incomplete: {
      default: { request: gap.request, status: gap.status, response: gap.body, status_history: gapHistory, pickup: null },
      strict: { request: strict.request, status: strict.status, response: strict.body },
    },
  };
  if (process.env.SAMPLE_PROOF_DIR) {
    const dir = `${process.env.SAMPLE_PROOF_DIR}/${evidence.path}`;
    await mkdir(dir, { recursive: true });
    await writeFile(`${dir}/evidence.json`, `${JSON.stringify(evidence, null, 2)}\n`);
    await writeFile(`${dir}/known.nzb`, nzb);
    await writeFile(`${dir}/incomplete.nzb`, gapNzb);
    await writeFile(`${dir}/known.bin`, Buffer.from(await (await bucket.get(picked[0].location.slice(completedRoot.length))).arrayBuffer()));
  }
  console.log(evidence.path, "sample", id, job.location, picked[0].sha256, `upstream ${upstreamBytes} bytes`, `retries ${retries}`);
  console.log(evidence.path, "incomplete", gap.status, gapJob?.status ?? "rejected", gapJob?.failure ?? gap.body.error ?? "", "strict", strict.status);
}

const sampleResume = { plans: new Map(), traces: new Map() };
const sampleSignature = (id, name, event) => event.type === "op"
  ? `${event.step} | ${event.kind} | ${String(event.detail).replaceAll(id, "<id>").replaceAll(name, "<name>")}`
  : `${event.step} | step ${event.phase}`;
async function sampleResumeEvent(id, { name, ...event }) {
  let trace = sampleResume.traces.get(id);
  if (!trace) sampleResume.traces.set(id, trace = { name, events: [], seen: new Map(), decided: null, cut: null });
  const plan = sampleResume.plans.get(name) ?? {};
  if (event.type === "cut") {
    trace.events.push(event);
    trace.cut = { at: event.at, ...await plan.onCut?.(id, event) };
    return "pass";
  }
  const signature = sampleSignature(id, name, event);
  const occurrence = (trace.seen.get(signature) ?? 0) + 1;
  trace.seen.set(signature, occurrence);
  trace.events.push({ ...event, signature, occurrence });
  const point = plan.point;
  if (trace.decided || point?.signature !== signature || point.occurrence !== occurrence) return "pass";
  trace.decided = point.when;
  return point.when;
}

async function sampleResumeSmoke(db, bucket, staging, runSweep) {
  const path = shard === "sample-resume-manual" ? "manual" : "app";
  const settings = { ...await fixtureSettings(), reject_duplicates: false };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const { sha256, submit, view, complete, pickup, follow } = sampleClient(bucket, path === "manual", settings);
  const expected = sha256(sampleFile);
  const numbers = Array.from({ length: sampleSegments }, (_, i) => i + 1);
  const nzb = sampleIndex(numbers);
  const original = new Map(numbers.map((number) => [number, parts.get(`<sample-${number}>`)]));
  const changedFile = Buffer.from(sampleFile.map((byte) => byte ^ 0x5a));
  const changed = (number) => {
    const [name, data, offset, size] = original.get(number);
    return [name, changedFile.subarray(offset, offset + data.length), offset, size];
  };
  for (const number of numbers) parts.set(`<sample-changed-${number}>`, changed(number));
  const changedNzb = nzb.replaceAll(/>sample-(\d+)</g, ">sample-changed-$1<");
  const range = (article) => {
    const [, data, start] = parts.get(article);
    return [start, start + data.length];
  };
  const jobFiles = async (prefix) => (await bucket.list({ prefix })).objects.map(({ key }) => key);
  const destinationFiles = async (prefix) => Promise.all((await bucket.list({ prefix })).objects.map(async ({ key }) => {
    const data = Buffer.from(await (await bucket.get(key)).arrayBuffer());
    return { key: key.slice(prefix.length).replace(/^[^/]*\//, ""), bytes: data.length, sha256: sha256(data) };
  }));
  const safe = async (get) => {
    try {
      return await get();
    } catch (error) {
      return { error: error.message };
    }
  };
  const indexKey = async (id) => (await db.prepare("SELECT grab_index_key FROM jobs WHERE id = ?").bind(id).first("grab_index_key"))
    ?? `_indexes/${id}.nzb`;
  const progress = (id) => db.prepare(`SELECT p.attempt, j.attempt AS job_attempt, p.done_bytes, p.complete, p.download_checkpoint
    FROM job_file_progress p JOIN jobs j ON j.id = p.job_id WHERE p.job_id = ?`).bind(id).first();

  const run = async (label, point, mutate) => {
    const name = `Resume sample ${path} ${label}`;
    const prefix = `tv/${name}-`;
    const start = calls.length;
    let cutReads;
    sampleResume.plans.set(name, {
      point,
      async onCut(id) {
        cutReads = calls.length;
        const job = await view(id);
        const row = await progress(id);
        let checkpoint = null;
        try {
          checkpoint = row?.download_checkpoint && row.attempt === row.job_attempt ? JSON.parse(row.download_checkpoint) : null;
        } catch {}
        const snapshot = {
          status: job, pickup: await safe(() => pickup(job)), destination: await destinationFiles(prefix),
          staging: (await staging.list({ prefix: `_staging/${id}-` })).objects.map(({ key, size }) => ({ key, size })),
          reads: cutReads - start,
          checkpoint: checkpoint && { done: checkpoint.receipt.done, covered: checkpoint.receipt.cursor.received },
        };
        snapshot.mutation = await mutate?.(id, row);
        return snapshot;
      },
    });
    const sent = await submit(nzb, name);
    assert.equal(sent.status, 200, JSON.stringify(sent.body));
    const { id } = sent;
    const history = [];
    let job;
    const cron = setInterval(() => runSweep(Date.now()).catch(() => {}), 5_000);
    try {
      job = await follow(id, history);
    } catch (error) {
      const { PIPELINE } = await mf.getBindings("control");
      job = { section: "hung", error: error.message, workflow: await safe(async () => (await (await PIPELINE.get(id)).status()).status) };
      await safe(async () => (await PIPELINE.get(id)).terminate());
    } finally {
      clearInterval(cron);
    }
    for (const number of numbers) parts.set(`<sample-${number}>`, original.get(number));
    const trace = sampleResume.traces.get(id);
    const picked = await safe(() => pickup(job));
    const reads = calls.slice(start).filter(([article]) => article.startsWith("<sample-")).map(([article]) => article);
    const counts = new Map();
    for (const article of reads) counts.set(article, (counts.get(article) ?? 0) + 1);
    const bytes = (articles) => articles.reduce((total, article) => {
      const [from, to] = range(article);
      return total + to - from;
    }, 0);
    const reread = [...counts].flatMap(([article, count]) => Array(count - 1).fill(article));
    const covered = trace?.cut?.checkpoint?.covered ?? 0;
    const before = new Set(cutReads === undefined ? [] : calls.slice(start, cutReads).map(([article]) => article));
    const coveredReread = cutReads === undefined ? [] : calls.slice(cutReads).map(([article]) => article)
      .filter((article) => article.startsWith("<sample-") && before.has(article) && range(article)[1] <= covered);
    await until(async () => (await staging.list({ prefix: `_staging/${id}-` })).objects.length === 0 || job.section === "hung");
    return {
      label, point: point && `${point.when} ${point.signature} #${point.occurrence}`, id,
      cut: trace?.cut ?? null,
      result: { status: job, history, pickup: picked, destination: await jobFiles(prefix),
        staging: (await staging.list({ prefix: `_staging/${id}-` })).objects.map(({ key }) => key) },
      upstream: { reads: reads.length, bytes: bytes(reads), retries: reads.length - counts.size, reread_bytes: bytes(reread),
        covered_reread_bytes: bytes(coveredReread), uncovered_reread_bytes: bytes(reread) - bytes(coveredReread) },
      events: trace?.events.map(({ signature, occurrence, type, at }) => at ?? `${signature} #${occurrence}`) ?? [],
    };
  };
  const whole = (row) => {
    const files = row.result.pickup;
    return complete(row.result.status) && Array.isArray(files) && files.length === 1 && files[0].sha256 === expected
      && files[0].bytes === sampleFile.length && row.result.destination.length === 1;
  };
  const problems = (row) => {
    const found = [];
    if (!whole(row)) found.push("final output is not one whole file with the sample digest");
    if (row.upstream.covered_reread_bytes) found.push(`reread ${row.upstream.covered_reread_bytes} checkpointed bytes`);
    if (row.result.staging.length) found.push("staging left behind");
    const cut = row.cut;
    if (row.point && !cut) found.push("interruption point never reached");
    const early = cut?.pickup;
    if (early && (early.error || early.length !== 1 || early[0].sha256 !== expected)) found.push("client saw a partial or wrong file during the interruption");
    if (cut?.destination?.some((file) => file.sha256 !== expected) || cut?.destination?.length > 1) {
      found.push("destination held a partial or extra file during the interruption");
    }
    return found;
  };

  const discovery = await run("discovery");
  assert.deepEqual(problems(discovery), [], JSON.stringify(discovery, null, 2));
  const trace = sampleResume.traces.get(discovery.id).events;
  // Outside a step only the Workflow engine's replay of run() would model a
  // crash, which this harness cannot do. A queue message can still be lost.
  const replayOnly = trace.filter(({ type, step, kind }) => type === "op" && !step && kind !== "queue");
  const points = trace.filter((event) => !replayOnly.includes(event)).map(({ type, phase, step, signature, occurrence }) => ({
    signature, occurrence, when: type === "step" ? (phase === "start" ? "before" : "after") : step ? null : "lose",
  })).flatMap((point) => point.when ? [point] : [{ ...point, when: "before" }, { ...point, when: "after" }]);
  console.log(path, "discovery", JSON.stringify(trace.map(({ signature, occurrence }) => `${signature} #${occurrence}`), null, 1));
  const rows = [];
  for (const [index, point] of points.entries()) {
    const row = await run(`p${String(index + 1).padStart(2, "0")}`, point);
    row.problems = problems(row);
    rows.push(row);
    console.log(path, row.label, row.point, row.result.status.status ?? row.result.status.section,
      `reads ${row.upstream.reads}`, `reread ${row.upstream.reread_bytes}`, row.problems.join("; ") || "ok");
  }

  const checkpointOp = trace.find((event) => event.type === "op" && /INSERT INTO job_file_progress/.test(event.detail));
  assert.ok(checkpointOp, "the sample writes a download checkpoint");
  const at = (when) => ({ signature: checkpointOp.signature, occurrence: checkpointOp.occurrence, when });
  const swapIndex = async (id) => {
    const key = await indexKey(id);
    assert.ok(await staging.head(key), key);
    await staging.put(key, changedNzb);
    return `replaced ${key.replaceAll(id, "<id>")}`;
  };
  const swapArticles = () => {
    for (const number of numbers) parts.set(`<sample-${number}>`, changed(number));
    return "every sample article now serves different bytes";
  };
  const corrupt = (edit) => async (id, row) => {
    await db.prepare("UPDATE job_file_progress SET download_checkpoint = ? WHERE job_id = ?").bind(edit(row.download_checkpoint), id).run();
    return "rewrote download_checkpoint";
  };
  const indexGap = "pipeline.rs Pipeline::index and staging.rs load_index_cached reload the NZB on every step, and the checkpoint is not bound to its digest";
  const articleGap = "download.rs FileStream and pipeline.rs download_range keep nothing durable about article bytes before the part checkpoint";
  const negatives = {
    "changed nzb after checkpoint": [at("after"), swapIndex, { gap: indexGap }],
    "changed nzb before checkpoint": [at("before"), swapIndex, { gap: indexGap }],
    "changed articles after checkpoint": [at("after"), swapArticles, { unread: true }],
    "changed articles before checkpoint": [at("before"), swapArticles, { gap: articleGap }],
    "corrupt checkpoint json": [at("after"), corrupt((text) => text.slice(0, text.length >> 1)), {}],
    "corrupt checkpoint receipt": [at("after"), corrupt((text) => {
      const checkpoint = JSON.parse(text);
      checkpoint.receipt.cursor.received = Math.floor(checkpoint.receipt.cursor.received / 2);
      checkpoint.receipt.single_put = { ...checkpoint.receipt.single_put, etag: "0".repeat(32), size: 1 };
      return JSON.stringify(checkpoint);
    }), {}],
    "corrupt staged file": [at("after"), async (id) => {
      const { objects } = await staging.list({ prefix: `_staging/${id}-` });
      assert.equal(objects.length, 1);
      await staging.put(objects[0].key, changedFile);
      return `rewrote ${objects[0].key.replaceAll(id, "<id>")}`;
    }, {}],
  };
  const sources = new Set([expected, sha256(changedFile)]);
  const rejected = [];
  for (const [label, [point, mutate, { gap, unread }]] of Object.entries(negatives)) {
    const row = await run(label.replaceAll(" ", "-"), point, mutate);
    const files = Array.isArray(row.result.pickup) ? row.result.pickup : [];
    row.outcome = complete(row.result.status)
      ? `reported success with ${files.map(({ sha256 }) => sha256 === expected ? "the original file" : `a different file ${sha256}`).join(", ") || "no file"}`
      : `not reported as success: ${row.result.status.status ?? row.result.status.section} ${row.result.status.failure ?? row.result.status.error ?? ""}`.trim();
    row.rejected = !complete(row.result.status) && row.result.destination.length === 0;
    row.expected = gap ? `known gap: ${gap}` : unread ? "the change is never read, so the original file is delivered" : "rejected";
    row.problems = [];
    if (gap) {
      if (row.result.destination.length > 1 || files.some((file) => !sources.has(file.sha256))) row.problems.push("spliced or partial output");
    } else if (unread) {
      if (!whole(row) || row.upstream.reread_bytes) row.problems.push("expected the original file with no reread");
    } else if (!row.rejected) {
      row.problems.push(row.outcome);
    }
    rejected.push(row);
    console.log(path, "negative", label, row.outcome, `reads ${row.upstream.reads}`, `reread ${row.upstream.reread_bytes}`,
      row.problems.join("; ") || "as expected");
  }

  await api("/api/settings", { method: "PUT", body: JSON.stringify({ ...settings, reject_duplicates: true }) });
  const committed = await run("after-final-commit");
  const reads = calls.length;
  await runSweep(Date.now());
  const again = await submit(nzb, `Resume sample ${path} after-final-commit`);
  await runSweep(Date.now() + 60_000);
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const after = await view(committed.id);
  const settled = {
    job: committed, sweep_and_replay: { status: after, pickup: await pickup(after), resubmit: { status: again.status, response: again.body },
      upstream_reads: calls.length - reads },
  };
  settled.problems = problems(committed);
  if (again.status !== 409) settled.problems.push(`resubmitting the finished NZB returned ${again.status}`);
  if (settled.sweep_and_replay.upstream_reads) settled.problems.push("the sweep or the replay read upstream again");
  if (JSON.stringify(settled.sweep_and_replay.pickup) !== JSON.stringify(committed.result.pickup)) settled.problems.push("pickup changed after the sweep");
  console.log(path, "after final commit", after.status, `resubmit ${again.status}`, `reads ${settled.sweep_and_replay.upstream_reads}`,
    settled.problems.join("; ") || "ok");

  const evidence = {
    path, input: { nzb, file: "known.bin", bytes: sampleFile.length, sha256: expected },
    model: "Each point hangs the Workflow's work at one durable write or step boundary for good, then fails that step so the Workflow engine replays it.",
    discovery, points: rows, not_simulated: replayOnly.map(({ signature }) => signature), after_commit: settled, negatives: rejected,
  };
  if (process.env.SAMPLE_PROOF_DIR) {
    const dir = `${process.env.SAMPLE_PROOF_DIR}/resume-${path}`;
    await mkdir(dir, { recursive: true });
    await writeFile(`${dir}/evidence.json`, `${JSON.stringify(evidence, null, 2)}\n`);
    await writeFile(`${dir}/known.nzb`, nzb);
    await writeFile(`${dir}/changed.nzb`, changedNzb);
  }
  console.log(path, "resume", `${rows.length} points`, `${rows.filter((row) => !row.problems.length).length} whole without checkpoint rereads`,
    `${rejected.filter((row) => row.rejected).length}/${rejected.length} changed or corrupt sources rejected`);
  if (process.env.SAMPLE_RESUME_RECORD) return;
  const failed = [...rows, settled, ...rejected].filter((row) => row.problems.length);
  assert.deepEqual(failed.map(({ label, job, point, problems }) => ({ label: label ?? job.label, point, problems })), []);
}

async function sampleFailureSmoke() {
  const path = shard === "sample-failure-manual" ? "manual" : "app";
  const manual = path === "manual";
  const connect = async () => {
    const control = await mf.getWorker("control");
    return {
      db: await mf.getD1Database("DB", "control"), bucket: await mf.getR2Bucket("COMPLETED", "control"),
      staging: await mf.getR2Bucket("STAGING", "control"), sweep: (time) => control.scheduled({ scheduledTime: new Date(time) }),
    };
  };
  let live = await connect();
  const settings = { ...await fixtureSettings(), reject_duplicates: false, webhooks: [{
    name: "sample", url: "https://sample-failure.example.net/hook", events: ["completed", "failed"],
    secret: randomBytes(32).toString("base64url"),
  }] };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  let client = sampleClient(live.bucket, manual, settings);
  const expected = client.sha256(sampleFile);
  const numbers = Array.from({ length: sampleSegments }, (_, i) => i + 1);
  const nzb = sampleIndex(numbers);
  const size = (article) => {
    const number = Number(/^<sample-(\d+)>$/.exec(article)[1]);
    return Math.min(sampleSegmentBytes, sampleFile.length - (number - 1) * sampleSegmentBytes);
  };
  const policies = (await api("/api/settings")).servers.map(({ host, policy }) => ({ host, article_attempts: policy.article_attempts }));
  const stepTries = 4;
  const bound = stepTries * policies.reduce((sum, { article_attempts }) => sum + article_attempts, 0);

  const call = async (params) => {
    const response = manual
      ? await request(`/fixture/downloads/api?${new URLSearchParams(params)}`, { method: "POST", headers: { "X-API-Key": key } })
      : await request(`/api?${new URLSearchParams({ ...params, apikey: key, output: "json" })}`);
    return { request: { path: manual ? "/fixture/downloads/api" : "/api", ...params }, status: response.status, body: await response.json() };
  };
  const owned = async (store, id) => (await store.list()).objects.filter(({ key }) => key.includes(id))
    .map(({ key, size }) => ({ key: key.replaceAll(id, "<id>"), size }));
  const row = (id) => live.db.prepare(`SELECT state, phase, attempt, failure, finished IS NOT NULL AS finished, cleanup, running,
    output FROM jobs WHERE id = ?`).bind(id).first();
  const snapshot = async (id) => {
    const status = await client.view(id);
    const job = await row(id);
    let picked;
    try {
      picked = await client.pickup(status);
    } catch (error) {
      picked = { error: error.message };
    }
    const mask = (value) => JSON.parse(JSON.stringify(value ?? null).replaceAll(id, "<id>"));
    return {
      status: mask(status), job: mask(job), pickup: mask(picked),
      destination: await owned(live.bucket, id), staging: await owned(live.staging, id),
      hooks: sampleFailure.hooks.filter((hook) => hook.id === id).map(({ event, failure }) => ({ event, failure })),
      receipt: status?.section === "history" ? await finishedReceipt(id, manual ? "/fixture/downloads" : "") : null,
    };
  };
  const account = (from, to) => {
    const log = sampleFailure.log.slice(from, to).filter(({ article }) => /^<sample-\d+>$/.test(article));
    const reads = new Map();
    const outcomes = {};
    const delivered = new Set();
    let bytes = 0;
    let reread = 0;
    for (const { article, outcome } of log) {
      reads.set(article, (reads.get(article) ?? 0) + 1);
      outcomes[outcome] = (outcomes[outcome] ?? 0) + 1;
      if (outcome !== "ok") continue;
      bytes += size(article);
      if (delivered.has(article)) reread += size(article);
      delivered.add(article);
    }
    return { reads: log.length, retries: log.length - reads.size, outcomes, bytes, reread_bytes: reread,
      max_reads_per_article: Math.max(0, ...reads.values()) };
  };
  const finish = async (id, attempt) => {
    const history = [];
    const cron = setInterval(() => live.sweep(Date.now()).catch(() => {}), 5_000);
    try {
      await until(async () => {
        const status = await client.view(id);
        if (JSON.stringify(status) !== JSON.stringify(history.at(-1))) history.push(status);
        const job = await row(id);
        return job.attempt >= attempt && job.finished && !job.cleanup && status?.section === "history";
      });
    } catch (error) {
      history.push({ section: "hung", error: error.message });
    } finally {
      clearInterval(cron);
    }
    return history;
  };
  const whole = (state) => client.complete(state.status) && state.pickup?.length === 1 && state.pickup[0].sha256 === expected
    && state.pickup[0].bytes === sampleFile.length && state.destination.filter(({ key }) => key.startsWith("tv/")).length === 1;
  const stopped = (state) => !client.complete(state.status) && state.status?.section === "history" && !!state.status.failure
    && state.pickup === null && !state.destination.some(({ key }) => key.startsWith("tv/"));
  const eventually = async (get) => {
    try {
      return await until(get);
    } catch {
      return false;
    }
  };
  const cases = [];
  const submitted = async (label, fault, name = `Failure sample ${path} ${label}`) => {
    sampleFailure.fault = fault;
    const from = sampleFailure.log.length;
    const sent = await client.submit(nzb, name);
    assert.equal(sent.status, 200, JSON.stringify(sent.body));
    const { attempt } = await row(sent.id);
    const history = await finish(sent.id, attempt);
    const entry = { label, id: sent.id, name, from, request: sent.request, status_history: history, result: await snapshot(sent.id),
      upstream: account(from), actions: [], problems: [] };
    entry.to = sampleFailure.log.length;
    if (entry.result.job?.attempt !== attempt) entry.problems.push(`the job retried itself: attempt ${attempt} became ${entry.result.job?.attempt}`);
    cases.push(entry);
    return entry;
  };
  const act = async (entry, label, params, fault) => {
    sampleFailure.fault = fault;
    const from = sampleFailure.log.length;
    const before = await row(entry.id);
    const response = await call({ ...params, value: entry.id });
    const after = await row(entry.id);
    const history = before && after && after.attempt > before.attempt ? await finish(entry.id, after.attempt) : [];
    if (!history.length && after) await eventually(async () => !(await row(entry.id))?.cleanup);
    if (params.name === "delete") await eventually(async () => (await owned(live.staging, entry.id)).length === 0);
    const action = { label, request: response.request, status: response.status, response: response.body, status_history: history,
      result: await snapshot(entry.id), upstream: account(from) };
    entry.actions.push(action);
    entry.to = sampleFailure.log.length;
    return action;
  };
  const bounded = (entry, upstream) => {
    if (upstream.max_reads_per_article > bound) {
      entry.problems.push(`runaway retries: ${upstream.max_reads_per_article} reads of one article, bound ${bound} per attempt`);
    }
  };

  const outageMs = 2_000;
  let outage;
  let drops = 0;
  const temporary = await submitted("temporary outage", (ids) => {
    outage ??= ids.includes("<sample-5>") ? { started: Date.now(), last: 0 } : undefined;
    if (!outage || Date.now() - outage.started >= outageMs) return undefined;
    outage.last = Date.now() - outage.started;
    drops += 1;
    return drops % 2 ? "refused" : "dropped";
  });
  temporary.outage = { ms: outageMs, last_failure_ms: outage?.last ?? null, mode: "both providers fail every sample batch; refused is HTTP 502 from the articles Worker, dropped is a reset connection" };
  if (!whole(temporary.result)) temporary.problems.push("did not finish as one whole file");
  if (!temporary.upstream.outcomes.refused) temporary.problems.push("the outage never hit the job");
  if (temporary.result.hooks.length !== 1) temporary.problems.push(`${temporary.result.hooks.length} completion notices`);
  bounded(temporary, temporary.upstream);

  const firstPickup = temporary.result.pickup;
  const ackFrom = sampleFailure.log.length;
  const again = await snapshot(temporary.id);
  const location = (await client.view(temporary.id)).location;
  const ack = await call({ mode: "history", name: "delete", value: temporary.id, del_files: 0 });
  const retried = await call({ mode: "history", name: "delete", value: temporary.id, del_files: 0 });
  const reread = await Promise.all((await live.bucket.list({ prefix: `${location.slice(client.completedRoot.length)}/` })).objects
    .map(async ({ key }) => ({ key: key.replaceAll(temporary.id, "<id>"),
      sha256: client.sha256(Buffer.from(await (await live.bucket.get(key)).arrayBuffer())) })));
  const lostAck = {
    first_pickup: firstPickup, pickup_after_lost_ack: again.pickup, status_after_lost_ack: again.status,
    ack: { status: ack.status, response: ack.body }, ack_retry: { status: retried.status, response: retried.body },
    after_ack: await snapshot(temporary.id), reread_at_location: reread, upstream: account(ackFrom),
  };
  lostAck.problems = [];
  if (JSON.stringify(again.pickup) !== JSON.stringify(firstPickup)) lostAck.problems.push("second pickup differs");
  if (ack.status !== 200 || retried.status !== 200) lostAck.problems.push("acknowledgment or its retry was refused");
  if (lostAck.upstream.reads) lostAck.problems.push("pickup or acknowledgment read upstream");
  if (reread.length !== 1 || reread[0].sha256 !== expected) lostAck.problems.push("the file left its reported location after the acknowledgment");
  temporary.lost_ack = lostAck;

  const longOutage = { failing: true };
  const persistent = await submitted("outage beyond the retry bound", () => longOutage.failing ? "refused" : undefined);
  if (!stopped(persistent.result)) persistent.problems.push("an outage beyond the retry bound did not stop with a reason");
  bounded(persistent, persistent.upstream);
  longOutage.failing = false;
  const recovered = await act(persistent, "retry after the provider recovers", { mode: "retry" });
  if (!whole(recovered.result)) persistent.problems.push("retry after recovery did not finish one whole file");

  const missing = "<sample-7>";
  const gone = parts.get(missing);
  parts.delete(missing);
  const lost = await submitted("permanently missing part", undefined);
  if (!stopped(lost.result)) lost.problems.push("a missing part did not stop with a reason and no file");
  bounded(lost, lost.upstream);
  const retryMissing = await act(lost, "retry while the part is still missing", { mode: "retry" });
  if (!stopped(retryMissing.result)) lost.problems.push("retry with the part still missing did not stop with a reason");
  if (retryMissing.result.status?.failure !== lost.result.status?.failure) lost.problems.push("retry changed the failure reason");
  bounded(lost, retryMissing.upstream);
  parts.set(missing, gone);
  const retryFound = await act(lost, "retry after the part is available", { mode: "retry" });
  if (!whole(retryFound.result)) lost.problems.push("retry with the part available did not finish one whole file");

  parts.delete(missing);
  const cancelled = await submitted("missing part then cancel", undefined);
  if (!stopped(cancelled.result)) cancelled.problems.push("a missing part did not stop with a reason and no file");
  parts.set(missing, gone);
  const cancel = await act(cancelled, "cancel (delete history and files)", { mode: "history", name: "delete", del_files: 1 });
  if (cancel.result.status !== null || cancel.result.destination.length || cancel.result.staging.length) {
    cancelled.problems.push("cancel left a history row, files or staged objects");
  }
  const retryCancelled = await act(cancelled, "retry after cancel", { mode: "retry" });
  if (retryCancelled.status === 200 || retryCancelled.upstream.reads) cancelled.problems.push("a cancelled job could be retried");

  for (const [label, point] of [
    ["duplicate completion record", { signature: "prepare and publish standalone files | step end", occurrence: 1, when: "after" }],
    ["duplicate completion notice", null],
  ]) {
    const name = `Resume sample ${path} ${label}`;
    sampleResume.plans.set(name, { point });
    const entry = await submitted(label, undefined, name);
    if (!point) {
      const queue = await mf.getDurableObjectNamespace("QUEUE", "control");
      const settle = await queue.get(queue.idFromName("queue")).fetch("https://queue.internal/commands", {
        method: "POST", body: JSON.stringify({ action: "settle", id: entry.id }),
      });
      entry.duplicate = { delivered: "a second Settle command to the queue coordinator after the job finished", status: settle.status };
      await live.sweep(Date.now());
      await eventually(async () => !(await row(entry.id)).cleanup);
      entry.result = await snapshot(entry.id);
    } else {
      const trace = sampleResume.traces.get(entry.id);
      entry.duplicate = { delivered: "the Workflow replays the publish step after it recorded completion", cut: trace?.cut?.at ?? null };
      if (!trace?.cut) entry.problems.push("the publish step was never replayed");
    }
    const rows = await live.db.prepare("SELECT count(*) AS n FROM jobs WHERE name = ?").bind(name).first("n");
    entry.history_rows = rows;
    if (!whole(entry.result)) entry.problems.push("did not finish as one whole file");
    if (entry.upstream.reads !== sampleSegments || entry.upstream.reread_bytes) entry.problems.push("read upstream more than once");
    if (rows !== 1) entry.problems.push(`${rows} jobs for one submission`);
    if (entry.result.hooks.length !== 1) entry.problems.push(`${entry.result.hooks.length} completion notices`);
  }

  for (const entry of cases) entry.total = account(entry.from, entry.to);
  const settledState = async () => {
    const jobs = (await live.db.prepare(`SELECT id, state, phase, attempt, failure, finished IS NOT NULL AS finished, cleanup, running
      FROM jobs ORDER BY sequence`).all()).results;
    const files = await Promise.all((await live.bucket.list()).objects.map(async ({ key, size }) => ({
      key, size, sha256: client.sha256(Buffer.from(await (await live.bucket.get(key)).arrayBuffer())),
    })));
    const dashboard = await api("/fixture/downloads/api/jobs");
    return {
      queue: dashboard.queue.map(({ id, state }) => ({ id, state })),
      history: dashboard.history.map(({ id, state, failure }) => ({ id, state, failure: failure ?? "" })),
      jobs, completed: files, staging: (await live.staging.list()).objects.map(({ key, size }) => ({ key, size })),
    };
  };
  const before = await settledState();
  const restartFrom = sampleFailure.log.length;
  const hooksBefore = sampleFailure.hooks.length;
  await mf.setOptions(miniflareOptions);
  live = await connect();
  client = sampleClient(live.bucket, manual, settings);
  await live.sweep(Date.now());
  await live.sweep(Date.now() + 60_000);
  await setTimeout(2_000);
  const after = await settledState();
  const restart = {
    model: "Miniflare#setOptions restarts workerd with the same local storage, then two cron sweeps run",
    before, after, upstream: account(restartFrom), new_notices: sampleFailure.hooks.length - hooksBefore,
    problems: [],
  };
  if (!before.jobs.length) restart.problems.push("no jobs before the restart");
  if (JSON.stringify(before) !== JSON.stringify(after)) restart.problems.push("the final directory or the queue changed across the restart");
  if (restart.upstream.reads) restart.problems.push("the restart read upstream");
  if (restart.new_notices) restart.problems.push("the restart sent completion notices again");

  const notices = { counts: [], receipts: [], problems: [] };
  for (const entry of cases) {
    const outcomes = new Map([entry.result, ...entry.actions.map(({ result }) => result)]
      .flatMap(({ job }) => job ? [[job.attempt, job.state]] : []));
    const sent = sampleFailure.hooks.filter((hook) => hook.id === entry.id).map(({ event }) => event);
    const count = (state, event) => [[...outcomes.values()].filter((value) => value === state).length,
      sent.filter((value) => value === event).length];
    const [completed, failed] = [count("completed", "download.completed"), count("failed", "download.failed")];
    notices.counts.push({ label: entry.label, expected: { completed: completed[0], failed: failed[0] }, sent: { completed: completed[1], failed: failed[1] } });
    if (completed[0] !== completed[1] || failed[0] !== failed[1]) notices.problems.push(`${entry.label}: notices do not match finished attempts`);
    for (const { receipt } of [entry.result, ...entry.actions.map(({ result }) => result)]) {
      if (!receipt) continue;
      const notice = sampleFailure.hooks.find(({ id, attempt }) => id === entry.id && attempt === receipt.attempt);
      const timing = { attempt: receipt.attempt, finished_ms: receipt.finished_ms, wall_ms: receipt.wall_ms,
        notice_finished_ms: notice?.finished_ms, notice_wall_ms: notice?.wall_ms };
      notices.receipts.push({ label: entry.label, ...timing });
      if (timing.finished_ms !== timing.notice_finished_ms || timing.wall_ms !== timing.notice_wall_ms) {
        notices.problems.push(`${entry.label}: receipt and notice differ ${JSON.stringify(timing)}`);
      }
    }
  }

  const evidence = {
    path, input: { nzb, file: "known.bin", bytes: sampleFile.length, sha256: expected, missing_part: missing },
    retry_bound: { per_article_per_job_attempt: bound, step_tries: stepTries, providers: policies,
      source: "runtime.rs run_step (1 try + 3 Workflow retries); download.rs retry_batch (article_attempts per provider)" },
    cases, restart, notices,
  };
  if (process.env.SAMPLE_PROOF_DIR) {
    const dir = `${process.env.SAMPLE_PROOF_DIR}/failure-${path}`;
    await mkdir(dir, { recursive: true });
    await writeFile(`${dir}/evidence.json`, `${JSON.stringify(evidence, null, 2)}\n`);
    await writeFile(`${dir}/known.nzb`, nzb);
  }
  for (const entry of cases) {
    console.log(path, entry.label, entry.result.status?.status ?? entry.result.status?.section, entry.result.status?.failure ?? "",
      `reads ${entry.upstream.reads}`, `retries ${entry.upstream.retries}`, `max/article ${entry.upstream.max_reads_per_article}`,
      `reread ${entry.upstream.reread_bytes}`, `total reads ${entry.total.reads} bytes ${entry.total.bytes} reread ${entry.total.reread_bytes}`,
      entry.problems.join("; ") || "ok");
    for (const action of entry.actions) {
      console.log(path, " ", action.label, action.status, action.result.status?.status ?? "no history row", action.result.status?.failure ?? "",
        `reads ${action.upstream.reads}`, `reread ${action.upstream.reread_bytes}`);
    }
  }
  console.log(path, "lost acknowledgment", `ack ${lostAck.ack.status}`, `retry ${lostAck.ack_retry.status}`,
    `reads ${lostAck.upstream.reads}`, lostAck.problems.join("; ") || "ok");
  console.log(path, "notices", JSON.stringify(notices.counts.map(({ sent }) => sent)), notices.problems.join("; ") || "ok");
  console.log(path, "restart", `jobs ${after.jobs.length}`, `files ${after.completed.length}`, `reads ${restart.upstream.reads}`,
    restart.problems.join("; ") || "ok");
  if (process.env.SAMPLE_FAILURE_RECORD) return;
  const failed = [...cases, lostAck, restart, notices].filter(({ problems }) => problems.length);
  assert.deepEqual(failed.map(({ label, problems }) => ({ label: label ?? "", problems })), []);
}

async function queueSmoke(db, bucket, staging, runSweep) {
  const dictionary = await mf.getDurableObjectNamespace("DICTIONARIES", "control");
  const shard = dictionary.get(dictionary.idFromName("fragment-order"));
  const dictionaryUrl = "https://dictionary.internal";
  const fragmentBytes = 4 * 1024;
  const fragmentsPerPage = 512;
  function fragmentValue(index) {
    return (index + Math.floor(index / fragmentsPerPage) * 17) % 251;
  }
  try {
    function dictionaryPage(page) {
      const bytes = Buffer.alloc(fragmentBytes * fragmentsPerPage);
      for (let fragment = 0; fragment < fragmentsPerPage; fragment += 1) {
        bytes.fill(
          fragmentValue(page * fragmentsPerPage + fragment),
          fragment * fragmentBytes,
          (fragment + 1) * fragmentBytes,
        );
      }
      return bytes;
    }
    assert.equal((await shard.fetch(`${dictionaryUrl}/pages/0`, {
      method: "PUT", body: dictionaryPage(0),
    })).status, 200);
    assert.equal((await shard.fetch(`${dictionaryUrl}/chunked-pages/2,1`, {
      method: "PUT", body: Buffer.concat([dictionaryPage(2), dictionaryPage(1)]),
    })).status, 200);
    for (const page of [3, 4]) {
      assert.equal((await shard.fetch(`${dictionaryUrl}/chunked-pages/${page}`, {
        method: "PUT", body: dictionaryPage(page),
      })).status, 200);
    }
    const fragments = [1024, 256, 511, 767, 255, 256, 1280];
    const response = await shard.fetch(`${dictionaryUrl}/fragments`, {
      method: "POST", body: JSON.stringify(fragments),
    });
    assert.equal(response.status, 200);
    const bytes = Buffer.from(await response.arrayBuffer());
    assert.equal(bytes.length, fragments.length * fragmentBytes);
    for (const [position, index] of fragments.entries()) {
      assert.deepEqual(
        bytes.subarray(position * fragmentBytes, (position + 1) * fragmentBytes),
        Buffer.alloc(fragmentBytes, fragmentValue(index)),
      );
    }
    const reloaded = await shard.fetch(`${dictionaryUrl}/pages/1`);
    assert.equal(reloaded.status, 200);
    const page = Buffer.from(await reloaded.arrayBuffer());
    assert.equal(page.length, fragmentBytes * fragmentsPerPage);
    assert.equal(page[(767 % fragmentsPerPage) * fragmentBytes], fragmentValue(767));
    assert.equal((await shard.fetch(`${dictionaryUrl}/fragments`, {
      method: "POST", body: JSON.stringify([256, 2560]),
    })).status, 410);
    for (const path of ["chunked-pages/5", "pages/5", "chunked-pages/6", "chunked-pages/7"]) {
      assert.equal((await shard.fetch(`${dictionaryUrl}/${path}`, {
        method: "PUT", body: dictionaryPage(Number(path.split("/")[1])),
      })).status, 200);
    }
    const legacy = await shard.fetch(`${dictionaryUrl}/pages/5`);
    assert.equal(legacy.status, 200);
    assert.deepEqual(Buffer.from(await legacy.arrayBuffer()), dictionaryPage(5));
  } finally {
    assert.equal((await shard.fetch(`${dictionaryUrl}/window`, { method: "DELETE" })).status, 200);
  }

  const defaultAdmin = {
    access: "verified", role: "admin", settings_locked: false, backup_at: null,
    post_processing_paused: false, quota_enabled: true, quota_limit_bytes: 0,
    quota_used_bytes: 0, quota_period: "monthly", quota_rollover_day: 1, quota_reached: false,
  };
  assert.deepEqual(await api("/api/admin"), defaultAdmin);
  assert.deepEqual(await api("/fixture/downloads/api/admin"), defaultAdmin);
  await assertRequestReferences();
  await assertBulkPriority(db);
  await assertBulkJobCommands(db);
  const development = await mf.getWorker("development");
  assert.equal((await development.fetch("http://localhost/")).status, 200);
  assert.equal((await development.fetch("http://fixture.example/")).status, 401);
  assert.equal((await development.fetch("https://localhost/")).status, 401);
  assert.equal((await development.fetch("http://localhost/api/jobs")).status, 401);
  const partial = await mf.getWorker("partial-access");
  assert.equal((await partial.fetch("http://localhost/")).status, 401);
  const missing = await request("/", { assertion: null, headers: { "X-API-Key": key } });
  assert.equal(missing.status, 401, "configured Access always requires a JWT, including on loopback");
  assert.equal(missing.headers.get("x-frame-options"), "DENY");
  assert.equal((await request("/app.js", { assertion: null })).status, 401);
  const [header, claims, signature] = validAssertion.split(".");
  const badSignature = `${signature[0] === "A" ? "B" : "A"}${signature.slice(1)}`;
  for (const assertion of [
    "not-a-jwt", `${header}.${claims}.${badSignature}`, token({}, { alg: "HS256" }),
    token({}, { kid: "unknown" }), token({}, { crit: ["fixture"] }),
    token({ aud: ["different-app"] }), token({ aud: "different-app", nbf: undefined }),
    token({ iss: "https://other.cloudflareaccess.com" }),
    token({ exp: Math.floor(Date.now() / 1000) }), token({ nbf: Math.floor(Date.now() / 1000) + 60 }),
    token({ nbf: null }),
  ]) {
    assert.equal((await request("/api/jobs", { assertion, headers: { "X-API-Key": key } })).status, 401);
  }
  assert.equal((await request("/", { assertion: token({ nbf: undefined }) })).status, 200);
  const serviceAssertion = token({ aud: audience, nbf: undefined });
  assert.equal((await request("/", { assertion: serviceAssertion })).status, 200);
  const shell = await request("/");
  const policy = shell.headers.get("content-security-policy");
  const scriptSrc = policy.split("; ").find((directive) => directive.startsWith("script-src "));
  assert.match(scriptSrc, /^script-src 'self' 'sha256-[A-Za-z0-9+/]+=*' /);
  assert.ok(scriptSrc.endsWith(
    "https://static.cloudflareinsights.com/beacon.min.js https://static.cloudflareinsights.com/beacon.min.js/"
  ));
  assert.doesNotMatch(policy, /nonce|strict-dynamic/);
  const html = await shell.text();
  assert.ok(html.includes(`data-cf-beacon='${JSON.stringify({ token: rumToken })}'`));
  assert.doesNotMatch(html, /nonce/);
  const inlineScript = html.match(/<script>([\s\S]*?)<\/script>/)[1];
  const inlineHash = createHash("sha256").update(inlineScript).digest("base64");
  assert.ok(policy.includes(`'sha256-${inlineHash}'`), "CSP allows the rendered inline script");
  const scriptPath = inlineScript.match(/import\("\.(\/app\.[0-9a-f]{16}\.js)"\)/)[1];
  const settingsPath = `/settings.${html.match(/data-settings-hash="([0-9a-f]{16})"/)[1]}.js`;
  const stylePath = html.match(/href="\.(\/app\.[0-9a-f]{16}\.css)"/)[1];
  const catalogPath = `/translations/es.${html.match(/data-catalog-hash="([0-9a-f]{16})"/)[1]}.json`;
  const jobsCatalogPath = `/translations/es-jobs.${html.match(/data-jobs-catalog-hash="([0-9a-f]{16})"/)[1]}.json`;
  const etag = shell.headers.get("etag");
  assert.match(etag, /^"[0-9a-f]{16}-[0-9a-f]{16}"$/);
  assert.equal(shell.headers.get("cache-control"), "no-cache");
  for (const ifNoneMatch of [etag, `W/${etag}`]) {
    const revalidated = await request("/", { headers: { "If-None-Match": ifNoneMatch } });
    assert.equal(revalidated.status, 304);
    assert.match(revalidated.headers.get("x-request-id"), /^r-[a-f\d]{20}$/);
    assert.equal(await revalidated.text(), "");
    assert.equal(revalidated.headers.get("etag"), etag);
    assert.equal(revalidated.headers.get("content-security-policy"), policy);
    assert.equal(revalidated.headers.get("x-frame-options"), "DENY");
  }
  assert.equal((await request("/", { headers: { "If-None-Match": '"stale"' } })).status, 200);
  assert.equal((await request("/", { assertion: null, headers: { "If-None-Match": etag } })).status, 401);
  for (const base of ["", "/fixture/downloads"]) {
    for (const path of [scriptPath, settingsPath, stylePath, catalogPath, jobsCatalogPath]) {
      const hashed = await request(`${base}${path}`);
      assert.equal(hashed.status, 200, path);
      const fingerprint = createHash("sha256").update(await hashed.text()).digest("hex").slice(0, 16);
      assert.equal(hashed.headers.get("etag"), `"${fingerprint}"`);
      assert.ok(path.includes(`.${fingerprint}.`));
      const immutable = "private, max-age=31536000, immutable";
      assert.equal(hashed.headers.get("cache-control"), immutable);
      const validator = { "If-None-Match": `W/"${fingerprint}"` };
      const revalidated = await request(`${base}${path}`, { headers: validator });
      assert.equal(revalidated.status, 304);
      assert.equal(revalidated.headers.get("etag"), `"${fingerprint}"`);
      assert.equal(revalidated.headers.get("cache-control"), immutable);
      assert.equal(await revalidated.text(), "");
      assert.equal((await request(`${base}${path}`, { assertion: null, headers: validator })).status, 401);
    }
  }
  assert.equal((await request("/es-jobs.json")).status, 404, "binding source paths are not public routes");
  for (const base of ["", "/fixture/downloads"]) {
    for (const path of ["/app.0000000000000000.js", "/settings.0000000000000000.js", "/app.0000000000000000.css"]) {
      const missing = await request(`${base}${path}`);
      assert.equal(missing.status, 404, `${base}${path} belongs to another build`);
      assert.equal(missing.headers.get("cache-control"), "no-store");
      assert.equal(missing.headers.get("etag"), null);
    }
  }
  const staleCatalog = await request("/translations/es.0000000000000000.json");
  assert.equal(staleCatalog.status, 200);
  assert.equal(staleCatalog.headers.get("cache-control"), "no-store");
  assert.equal(staleCatalog.headers.get("etag"), null);
  assert.equal(await staleCatalog.text(), await (await request(catalogPath)).text());
  assert.equal((await request("/app.not-a-hash.js")).status, 404);
  const legacyScript = await request("/app.js");
  assert.equal(legacyScript.headers.get("cache-control"), "no-cache");
  assert.equal(legacyScript.headers.get("etag"), (await request(scriptPath)).headers.get("etag"));
  assert.equal((await request("/api?mode=version")).headers.get("cache-control"), "no-store");
  const mount = "/fixture/downloads";
  assert.equal((await request(mount, { assertion: null, redirect: "manual" })).status, 401);
  const mountRedirect = await request(mount, { redirect: "manual" });
  assert.equal(mountRedirect.status, 308);
  assert.equal(mountRedirect.headers.get("location"), `${mount}/`);
  assert.equal((await request(`${mount}//`)).status, 404);
  assert.equal((await request(`${mount}-other/api?mode=auth`)).status, 404);
  assert.equal((await request(`${mount}/api/jobs`)).status, 401);
  const mountedDashboard = await request(`${mount}/`);
  assert.equal(await mountedDashboard.text(), html);
  assert.equal(mountedDashboard.headers.get("etag"), etag);
  assert.equal((await request(`${mount}${scriptPath}`, { assertion: null })).status, 401);
  assert.equal((await request(`${mount}${scriptPath}`)).status, 200);
  assert.equal((await request(`${mount}${stylePath}`)).status, 200);
  assert.equal((await request(`${mount}/app.js`)).status, 200);
  assert.equal((await request(`${mount}/app.css`)).status, 200);
  const spanish = await api(`${mount}${catalogPath}`);
  assert.equal(spanish.Queue, "Cola");
  assert.equal((await api(`${mount}/api/media-client`)).api_path, `${mount}/api`);
  assert.equal((await api(`${mount}/api?mode=version`)).version, "4.5.0");
  assert.equal((await api(`${mount}/translations/es.json`)).Queue, "Cola");
  assert.deepEqual(await api(`${mount}/api?mode=translate&lang=es&value=Queue`), {
    language: "es", translation: "Cola",
  });
  assert.equal((await request(`${mount}/api?mode=translate&lang=invalid`, {
    headers: { "X-API-Key": key },
  })).status, 400);
  assert.match(html, /Fixture &lt;Worker&gt;/);
  const clientHelp = html.match(/<h2>Connect a Usenet app<\/h2>[\s\S]*?<div id="media-client"/)?.[0];
  assert.ok(clientHelp);
  assert.match(clientHelp, /Sonarr, Radarr, Lidarr, Readarr, Whisparr/);
  for (const [, message] of clientHelp.matchAll(/>([^<>]+)</g)) {
    if (message.trim()) assert.ok(spanish[message], `Missing Spanish setup text: ${message}`);
  }
  assert.match(html, /Preview saved feed/);
  assert.match(html, /Test saved indexer/);
  assert.match(html, /Search enabled indexers/);
  assert.match(policy, /frame-ancestors 'none'/);
  assert.match(policy, /style-src 'self'/);
  assert.equal(shell.headers.get("x-frame-options"), "DENY");
  assert.equal(shell.headers.get("x-content-type-options"), "nosniff");
  assert.equal(shell.headers.get("referrer-policy"), "no-referrer");
  assert.match(shell.headers.get("permissions-policy"), /geolocation=\(\)/);
  const stylesheet = await request("/app.css");
  assert.equal(stylesheet.status, 200);
  assert.match(stylesheet.headers.get("content-type"), /^text\/css/);
  assert.match((await request("/app.js")).headers.get("content-type"), /^text\/javascript/);
  assert.equal(dashboardAssetBindingFailed, false, "dashboard assets were served from the binding");
  const signingKeys = await mf.getWorker(signingKeyService.name);
  const keyRequests = await signingKeys.fetch("https://fixture.internal/signing-key-requests");
  assert.equal(await keyRequests.json(), 1, "valid key is cached and unknown keys are rate-limited");
  assert.equal((await request("/api?mode=version")).status, 401);
  assert.equal((await request(`/api?mode=version&apikey=${key}`)).status, 200);
  assert.equal((await api("/api/jobs")).access, "verified");
  const liveReport = await api("/api/benchmarks");
  assert.equal(liveReport.estimated_usd_per_gb, null, "no completed data to normalize against");
  assert.equal(liveReport.downloads.decoded_bytes, 0);
  assert.deepEqual(liveReport.usage.workers, { operations: 100, milliseconds: 250_000 });
  assert.equal(liveReport.usage.durable_objects.milliseconds, 15_000);
  assert.equal(liveReport.usage.r2.class_a_ops, 10);
  assert.equal(liveReport.usage.r2.class_b_ops, 10);
  const past = Math.floor(liveReport.window.end_ms / 1000) - 1;
  const legacy = "fixture-legacy-metrics";
  await db.prepare(`INSERT INTO jobs (id, name, category, state, priority, hidden, bytes, finished)
      VALUES (?, 'Legacy benchmark', '', 'completed', 0, 1, 42, ?)`).bind(legacy, past).run();
  const noMeasurement = await api("/api/benchmarks");
  assert.equal(noMeasurement.downloads.completed_jobs, 1);
  assert.equal(noMeasurement.downloads.measured_jobs, 0);
  assert.equal(noMeasurement.estimated_usd_per_gb, null);
  await db.prepare("UPDATE jobs SET benchmark_download_bytes = 2000000000 WHERE id = ?").bind(legacy).run();
  const measured = await api("/api/benchmarks");
  assert.deepEqual(measured.r2_ops_per_gb, { class_a: 5, class_b: 5 });
  assert.ok(Math.abs(measured.estimated_usd_per_gb - 0.0025522) < 1e-12);
  if (measured.window.end_ms === liveReport.window.end_ms) {
    assert.equal(analyticsRequests.length, 3, "dashboard reads share cached usage for the closed window");
  }
  const unobserved = await mf.getWorker("unobserved");
  const withoutUsage = await unobserved.fetch("http://localhost/api/benchmarks", {
    headers: { "X-API-Key": key },
  });
  assert.equal(withoutUsage.status, 200);
  const partialReport = await withoutUsage.json();
  assert.equal(partialReport.downloads.measured_jobs, 1);
  assert.equal(partialReport.usage.configured, true);
  assert.equal(partialReport.usage.workers, null);
  assert.equal(partialReport.usage.durable_objects, null);
  assert.deepEqual(partialReport.r2_ops_per_gb, { class_a: 5, class_b: 5 });
  assert.equal(partialReport.estimated_usd_per_gb, null, "R2 data alone cannot establish compute cost");
  await db.prepare("DELETE FROM job_audit WHERE job_id = ?").bind(legacy).run();
  await db.prepare("DELETE FROM jobs WHERE id = ?").bind(legacy).run();
  assert.equal((await request("/api/benchmarks/run", { method: "POST" })).status, 401);
  const checksum = createHash("sha256").update(Buffer.alloc(16 * 1024 ** 2, "A")).digest("hex");
  for (let run = 0; run < 2; run += 1) {
    const sample = await api("/api/benchmarks/run", { method: "POST" });
    assert.equal(sample.fixture, "yenc-r2-round-trip-v1");
    assert.equal(sample.decoded_bytes, 16 * 1024 ** 2);
    assert.equal(sample.sha256, checksum);
    assert.equal(sample.r2_class_a_ops, 3);
    assert.equal(sample.r2_class_b_ops, 1);
    assert.ok(sample.elapsed_ms >= 0);
    assert.equal(sample.throughput_mb_s, sample.elapsed_ms === 0 ? null : sample.decoded_bytes / sample.elapsed_ms / 1000);
  }
  const benchmarkBucket = await mf.getR2Bucket("STAGING", "control");
  assert.deepEqual((await benchmarkBucket.list({ prefix: "_benchmarks/" })).objects, []);
  assert.equal((await db.prepare("SELECT count(*) AS count FROM benchmark_uploads").first()).count, 0);
  console.log("Access, security headers and repeatable benchmarks passed");
  await api("/api/settings", { method: "PUT", body: JSON.stringify(inputConfig) });
  const settings = await api("/api/settings");
  assert.equal(settings.servers[1].login.password, "");
  assert.equal(settings.servers[1].policy.pipeline_depth, 4);
  const savedEndpoint = { host: settings.servers[1].host, port: settings.servers[1].port };
  const serverAction = (action, extra = {}) => ({ method: "POST", body: JSON.stringify({ ...savedEndpoint, action, ...extra }) });
  const unknownProvider = await request("/api/servers/control", {
    ...serverAction("test", { host: "unknown.example.net" }), headers: { "X-API-Key": key },
  });
  assert.equal(unknownProvider.status, 404);
  await api("/api/servers/control", serverAction("block", { seconds: 300 }));
  const blocked = await request("/api?mode=config&name=test_server&value=1", { headers: { "X-API-Key": key } });
  assert.equal(blocked.status, 409);
  assert.equal(blocked.headers.get("cache-control"), "no-store");
  assert.equal(blocked.headers.get("x-content-type-options"), "nosniff");
  assert.match((await blocked.json()).error, /cooling down/);
  await api("/api?mode=status&name=unblock_server&value=1");
  await api("/api/servers/control", serverAction("unblock"));
  assert.equal(settings.feed_poll_minutes, 15);
  assert.match((await arr("version")).version, /^\d+\.\d+\.\d+$/);
  assert.deepEqual(await arr("get_cats"), { categories: ["*", "tv"] });
  const { config: arrConfig } = await arr("get_config");
  assert.equal(arrConfig.misc.complete_dir, "/media/incoming");
  assert.equal(arrConfig.misc.history_retention_option, "all");
  assert.equal(arrConfig.categories.find((category) => category.name === "tv").dir, "tv");
  assert.deepEqual(arrConfig.sorters, []);
  assert.deepEqual(arrConfig.servers[1].policy, settings.servers[1].policy);
  assert.deepEqual(await arr("get_config", { section: "misc", keyword: "complete_dir" }), {
    config: { misc: { complete_dir: "/media/incoming" } },
  });
  assert.deepEqual(await arr("get_config", { section: "categories", keyword: "tv" }), {
    config: { categories: [arrConfig.categories.find(({ name }) => name === "tv")] },
  });
  await api("/api/settings", { method: "PUT", body: JSON.stringify({
    ...settings,
    history_max_entries: 50,
    output: { ...settings.output, sorters: [
      { kind: "episode", categories: ["tv"], folder: "{release}" },
      { enabled: false, categories: ["default"], folder: "{release}" },
    ] },
  }) });
  const { config: sortedConfig } = await arr("get_config");
  assert.equal(sortedConfig.misc.enable_tv_sorting, false);
  assert.deepEqual(sortedConfig.sorters[0].categories, ["tv"]);
  assert.deepEqual(sortedConfig.sorters.map(rule => [rule.is_active, rule.sort_cats]), [[true, ["tv"]], [false, ["Default"]]]);
  assert.equal(sortedConfig.misc.history_retention_option, "number-archive");
  assert.equal(sortedConfig.misc.history_retention_number, 50);
  await arr("set_config", { section: "misc", keyword: "log_level", value: "info" });
  await arr("set_config", { section: "misc", keyword: "api_logging", value: "1" });
  await arr("set_config", { section: "misc", keyword: "api_warnings", value: "true" });
  const unsupportedXml = await request("/api?mode=unknown_fixture_mode&output=xml", {
    headers: { "X-API-Key": key },
  });
  assert.equal(unsupportedXml.status, 400);
  assert.match(await unsupportedXml.text(), /<status>False<\/status>/);
  await until(() => db.prepare(
    "SELECT hits FROM diagnostic_events WHERE event = 'compatibility_api' AND status = 400",
  ).first("hits"));
  const denied = await request("/api?mode=get_config&apikey=redaction-fixture");
  assert.equal(denied.status, 401);
  const warning = await until(async () =>
    (await api("/api/warnings")).alerts.find(({ id }) => id === "api-credentials"),
  );
  assert.equal(warning.name, "API credential rejected");
  const exportResult = await request("/api/diagnostics/export", { headers: { "X-API-Key": key } });
  assert.equal(exportResult.status, 200);
  assert.match(exportResult.headers.get("content-disposition"), /^attachment/);
  const report = await exportResult.json();
  assert.ok(report.events.some(({ event, status }) => event === "credential_rejected" && status === 401));
  assert.ok(report.events.some(({ event }) => event === "api_read" || event === "compatibility_api"));
  assert.ok(report.events.every((entry) => Object.keys(entry).sort().join() === "elapsed_ms,event,hits,minute,status"));
  assert.ok(!JSON.stringify(await arr("showlog")).includes("redaction-fixture"));
  const releaseNotice = await api("/api/release");
  assert.equal(releaseNotice.available, "9.0.0");
  assert.equal(releaseNotice.update_available, true);
  const invalidMessage = await request("/api/servers/control", {
    ...serverAction("test", { message_id: "<bad\r\ncommand>" }), headers: { "X-API-Key": key },
  });
  assert.equal(invalidMessage.status, 400);
  await arr("set_config_default", { section: "misc", keyword: "log_level" });
  await arr("del_config", { section: "misc", keyword: "api_logging" });
  await arr("del_config", { section: "misc", keyword: "api_warnings" });
  const diagnosticDefaults = await api("/api/settings");
  assert.equal(diagnosticDefaults.log_level, "warn");
  assert.equal(diagnosticDefaults.api_logging, false);
  assert.equal(diagnosticDefaults.api_warnings, false);
  console.log("Diagnostic settings, redacted export, release notice and provider input bounds passed");
  const nowUtc = new Date();
  const todayStart = Date.UTC(nowUtc.getUTCFullYear(), nowUtc.getUTCMonth(), nowUtc.getUTCDate());
  const weekStart = todayStart - ((nowUtc.getUTCDay() + 6) % 7) * 86_400_000;
  const cycleStart = Date.UTC(nowUtc.getUTCFullYear(), nowUtc.getUTCMonth() - Number(nowUtc.getUTCDate() < 28), 28);
  for (const [period, start] of [["daily", todayStart], ["weekly", weekStart], ["monthly", cycleStart]]) {
    await api("/api/settings", { method: "PUT", body: JSON.stringify({
      ...settings, monthly_quota_bytes: 100000, quota_period: period, quota_rollover_day: 28,
    }) });
    const before = (await api("/api/admin")).quota_used_bytes;
    await db.batch([1, 0].map((ago) => db.prepare(
      "INSERT INTO jobs (id, name, category, priority, bytes, state, finished) VALUES (?, 'Quota fixture', 'tv', 0, 30, 'completed', ?)",
    ).bind(`quota-boundary-${ago}`, start / 1000 - ago)));
    const usage = await api("/api/admin");
    assert.equal(usage.quota_period, period);
    assert.equal(usage.quota_used_bytes, before + 30);
    await db.batch([
      db.prepare("DELETE FROM job_audit WHERE job_id IN ('quota-boundary-0', 'quota-boundary-1')"),
      db.prepare("DELETE FROM jobs WHERE id IN ('quota-boundary-0', 'quota-boundary-1')"),
    ]);
  }
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  for (const base of ["", mount]) {
    assert.deepEqual(await api(`${base}/api/media-client`), {
      api_path: `${base}/api`, completed_path: arrConfig.misc.complete_dir, categories: arrConfig.categories,
    });
    assert.equal((await request(`${base}/api/media-client`, { headers: { "X-API-Key": "invalid" } })).status, 401);
  }
  const roleWorker = await mf.getWorker("role-boundary");
  const protectedRequest = (path, { host = "protected.example", subject, service, apiKey = key, ...options } = {}) => {
    const headers = new Headers(options.headers);
    if (subject || service) headers.set("Cf-Access-Jwt-Assertion", token({ sub: subject, common_name: service }));
    if (apiKey) headers.set("X-API-Key", apiKey);
    return roleWorker.fetch(`https://${host}${path}`, { ...options, headers });
  };
  assert.equal((await protectedRequest("/", { host: "wrong.example", subject: "admin-fixture" })).status, 421);
  assert.equal((await protectedRequest("/", { host: "alternate.example", subject: "admin-fixture" })).status, 200);
  assert.equal((await protectedRequest("/api?mode=auth", { apiKey: "" })).status, 401);
  assert.equal((await protectedRequest("/api/jobs", { subject: "unmapped-fixture" })).status, 401);
  assert.equal((await protectedRequest("/api/jobs", { subject: "reader-fixture" })).status, 200);
  assert.equal((await protectedRequest("/api?mode=queue", { subject: "reader-fixture" })).status, 200);
  assert.equal((await protectedRequest("/api?mode=history", { subject: "reader-fixture", method: "POST" })).status, 200);
  assert.equal((await protectedRequest("/api?mode=history&status=invalid", { subject: "submit-fixture" })).status, 403);
  assert.equal((await protectedRequest("/api?mode=queue&sort=invalid", { subject: "submit-fixture" })).status, 403);
  assert.equal((await protectedRequest("/api?mode=queue&name=purge", { subject: "reader-fixture" })).status, 403);
  assert.equal((await protectedRequest("/api/settings", { subject: "operator-fixture" })).status, 403);
  assert.equal((await protectedRequest("/api?mode=history&name=delete&value=all&del_files=1", {
    subject: "operator-fixture",
  })).status, 403);
  assert.equal((await protectedRequest("/api/jobs", { subject: "operator-fixture" })).status, 200);
  assert.equal((await protectedRequest("/api/jobs", { subject: "submit-fixture" })).status, 403);
  assert.equal((await protectedRequest("/api/settings", { subject: "admin-fixture" })).status, 200);
  assert.equal((await protectedRequest("/api?mode=status&name=orphans", { subject: "operator-fixture" })).status, 403);

  const probePath = "/api/admin/egress-probe";
  const probeAdmin = { subject: "admin-fixture" };
  assert.equal((await protectedRequest(probePath)).status, 401);
  assert.equal((await protectedRequest(probePath, { ...probeAdmin, apiKey: "" })).status, 401);
  assert.equal((await protectedRequest(probePath, { subject: "operator-fixture" })).status, 403);
  assert.equal((await protectedRequest(probePath, { ...probeAdmin, method: "POST" })).status, 405);
  assert.deepEqual(egressProbes, []);
  const probeRefs = new Set();
  for (const [upstream, status, outcome] of [
    [200, 200, "success"], [307, 502, "redirect"], [503, 502, "upstream_error"],
  ]) {
    egressProbeStatus = upstream;
    const response = await protectedRequest(probePath + "?target=https://ignored.example", probeAdmin);
    assert.equal(response.status, status);
    assert.equal(response.headers.get("cache-control"), "no-store");
    const { egress_ref: ref } = await response.json();
    assert.match(ref, /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/);
    probeRefs.add(ref);
    await until(() => observations.some((line) => [ref, "service: 'egress'", "route: 'probe'",
      `status: ${upstream}`, `outcome: '${outcome}'`, "duration_ms:"].every((field) => line.includes(field))));
  }
  assert.equal(probeRefs.size, 3);
  assert.deepEqual(egressProbes, ["HEAD", "HEAD", "HEAD"]);

  const discovery = await api("/api?mode=auth");
  assert.equal(discovery.auth, "apikey");
  assert.equal(discovery.credential, "full");
  assert.equal((await (await request("/api?mode=auth")).json()).credential, null);
  const authAsXml = await request("/api?mode=auth&output=xml");
  assert.equal(authAsXml.status, 200);
  assert.match(authAsXml.headers.get("content-type"), /^text\/xml/);
  assert.match(await authAsXml.text(), /<auth>apikey<\/auth>/);

  const submitKey = (await arr("config", { name: "set_nzbkey" }, { method: "POST" })).api_key;
  const withSubmit = { headers: { "X-API-Key": submitKey } };
  const submitDiscovery = await request("/api?mode=auth", withSubmit);
  assert.equal((await submitDiscovery.json()).auth, "nzbkey");
  assert.equal((await request("/api/jobs", withSubmit)).status, 403);
  assert.equal((await request(`${mount}/api/media-client`, withSubmit)).status, 403);
  assert.equal((await request("/api?mode=queue", withSubmit)).status, 403);
  assert.equal((await request("/api?mode=history", { ...withSubmit, method: "POST" })).status, 403);
  assert.equal((await request("/api?mode=config&name=set_apikey", { ...withSubmit, method: "POST" })).status, 403);
  assert.equal((await request("/api/submit", { ...withSubmit, assertion: null, method: "POST" })).status, 401);
  assert.equal((await request("/api/submit", { ...withSubmit, method: "POST" })).status, 400, "invalid NZB reaches submit validation");
  assert.equal((await request(`/api?mode=addfile&nzbkey=${submitKey}`, { method: "POST" })).status, 400);
  assert.equal((await request("/api?mode=addfile&proof_fixture=damaged", { ...withSubmit, method: "POST" })).status, 403);
  assert.equal((await request("/api/submit?proof_fixture=cancel", { ...withSubmit, method: "POST" })).status, 403);
  assert.equal((await protectedRequest("/api/submit", { apiKey: submitKey, subject: "reader-fixture", method: "POST" })).status, 403);
  assert.equal((await protectedRequest("/api/submit", { apiKey: submitKey, service: "fixture.service", method: "POST" })).status, 400);
  await api("/api/admin/credentials/submit", { method: "DELETE" });
  assert.equal((await request("/api/submit", { ...withSubmit, method: "POST" })).status, 401);

  const rotations = await Promise.all([0, 1].map(() => request("/api?mode=config&name=set_apikey", {
    method: "POST", headers: { "X-API-Key": key },
  })));
  assert.equal(rotations.filter((response) => response.ok).length, 1);
  const rotated = await rotations.find((response) => response.ok).json();
  assert.ok(rotated.previous_until > Date.now() / 1000);
  assert.equal((await request("/api/jobs", { headers: { "X-API-Key": key } })).status, 200);
  assert.equal((await request("/api/admin/credentials/full", { method: "DELETE", headers: { "X-API-Key": key } })).status, 403);
  const withFull = { headers: { "X-API-Key": rotated.api_key } };
  assert.equal((await request("/api/settings", withFull)).status, 200);
  assert.equal((await request("/api/media-client", withFull)).status, 200);
  const activeQueue = await request("/api?mode=queue", withFull);
  assert.equal(activeQueue.status, 200);
  assert.deepEqual(await api(`${mount}/api?mode=queue`), await activeQueue.json(), "retired key reads the queue during overlap");
  const activeHistory = await request("/api?mode=history", { ...withFull, method: "POST" });
  assert.equal(activeHistory.status, 200);
  assert.deepEqual(await api(`${mount}/api?mode=history`), await activeHistory.json(), "retired key reads history during overlap");
  await db.prepare("UPDATE api_credentials SET previous_until = 1 WHERE scope = 'full'").run();
  assert.equal((await request("/api?mode=queue", { headers: { "X-API-Key": key } })).status, 401);
  assert.equal((await request("/api?mode=history", { headers: { "X-API-Key": key }, method: "POST" })).status, 401);
  await db.prepare("UPDATE api_credentials SET previous_until = ? WHERE scope = 'full'")
    .bind(rotated.previous_until).run();
  assert.equal((await request(`${mount}/api/media-client`, { headers: { "X-API-Key": key } })).status, 200);
  assert.equal((await request("/api/admin/credentials/full", { ...withFull, method: "DELETE" })).status, 200);
  assert.equal((await request("/api/jobs", withFull)).status, 401);
  assert.equal((await request("/api/media-client", withFull)).status, 401);

  const passphrase = randomBytes(24).toString("base64url");
  const archive = await api("/api/admin/configuration/export", { method: "POST", body: JSON.stringify({ passphrase }) });
  assert.deepEqual(Object.keys(archive).sort(), ["ciphertext", "iterations", "kdf", "salt", "version"]);
  assert.equal(archive.kdf, "pbkdf2-sha256");
  assert.equal(archive.iterations, 600000);
  assert.ok(!JSON.stringify(archive).includes("fixture-user"));
  const importConfiguration = (passphrase, archive) => ({
    method: "POST", body: JSON.stringify({ passphrase, archive }), headers: { "X-API-Key": key },
  });
  assert.equal((await request("/api/admin/configuration/import", importConfiguration("a different fixture phrase", archive))).status, 400);
  assert.equal((await request("/api/admin/configuration/import", importConfiguration(passphrase, { ...archive, iterations: 1 }))).status, 400);
  await api("/api/admin/settings-lock", { method: "PUT", body: JSON.stringify({ enabled: true }) });
  assert.equal((await request("/api/admin/configuration/import", importConfiguration(passphrase, archive))).status, 423);
  await api("/api/admin/settings-lock", { method: "PUT", body: JSON.stringify({ enabled: false }) });
  await api("/api/settings", { method: "PUT", body: JSON.stringify({ ...settings, completed_path: "/fixture-changed" }) });
  await api("/api/admin/configuration/import", importConfiguration(passphrase, archive));
  assert.equal((await api("/api/settings")).completed_path, settings.completed_path);
  const { records } = await api("/api/admin/audit");
  assert.ok(records.every(({ verified }) => verified));
  const imported = records.find(({ entry }) => entry.action === "import_configuration" && entry.outcome === 200).entry;
  const auditKey = createHmac("sha256", Buffer.from(configKey, "base64")).update("admin-audit/key/v1").digest();
  const expectedSignature = createHmac("sha256", auditKey).update("admin-audit/entry/v1\0").update(
    JSON.stringify([imported.id, imported.created_ms, imported.actor, imported.action, 200]),
  ).digest("base64url");
  assert.equal(imported.outcome_signature, expectedSignature);
  assert.ok(!JSON.stringify(records).includes(passphrase));
  assert.ok(!JSON.stringify(records).includes(rotated.api_key));
  assert.equal((await request("/api/admin/audit", withSubmit)).status, 401);
  console.log("Host and Access roles, credential scopes, key rotation, encrypted transfer and signed audit passed");
  assert.equal((await request("/api/media-client")).status, 401);
  const wrongKey = await request("/api?mode=get_config&apikey=wrong&output=json");
  assert.equal(wrongKey.status, 401);
  assert.equal((await wrongKey.json()).status, false);
  const configuration = await request("/api/settings", { headers: { "X-API-Key": key } });
  const revision = configuration.headers.get("x-settings-revision");
  assert.ok(revision);
  const settingsQueue = (await mf.getDurableObjectNamespace("QUEUE", "control")).getByName("queue");
  const takeSettingsCommands = async () =>
    (await settingsQueue.fetch("https://queue.internal/fixture-command-count")).json();
  const proxyPassword = randomBytes(12).toString("base64url");
  const storageSecret = randomBytes(24).toString("base64url");
  const scheduled = {
    ...settings,
    destination: {
      kind: "s3",
      external: {
        endpoint: "https://s3.example.net", bucket: "test-outputs", region: "auto",
        access_key: "fixture-access", secret_key: storageSecret, virtual_hosted: true,
      },
    },
    servers: [{
      ...settings.servers[1], enabled: false, connections: 1, tier: 7, bytes_per_second: 65_537,
      transport: {
        mode: "socks5",
        proxy: { host: "proxy.example.net", port: 1080, login: { username: "proxy-user", password: proxyPassword } },
      },
    }],
    propagation_delay_seconds: 25,
    global_bytes_per_second: 750_001,
    monthly_quota_bytes: 9_007_199_254_740_991,
    bandwidth_schedules: [
      { days: [0, 1, 2, 3, 4, 5, 6], start_hour: 0, end_hour: 24, action: "throttle", bytes_per_second: 123_456 },
      { days: [0, 1, 2, 3, 4, 5, 6], start_minute: 0, end_minute: 1440, action: "pause", enabled: false },
    ],
    scheduled_actions: [{ days: [2], minute: 85, action: "enable_server", host: "news.example.net", port: 563, enabled: false }],
    alerts: { failures: true, completions: true, categories: ["tv"] },
  };
  await takeSettingsCommands();
  await api("/api/settings", { method: "PUT", headers: { "X-Settings-Revision": revision }, body: JSON.stringify(scheduled) });
  assert.equal(await takeSettingsCommands(), 1, "an operational settings edit wakes the queue");
  let redacted = await api("/api/settings");
  assert.deepEqual(redacted.destination, {
    ...scheduled.destination, external: { ...scheduled.destination.external, secret_key: "" },
  });
  assert.deepEqual(redacted.servers, scheduled.servers.map((server) => ({
    ...server,
    transport: {
      ...server.transport, proxy: {
        ...server.transport.proxy, login: { username: "proxy-user", password: "" },
      },
    },
  })));
  assert.deepEqual(redacted.scheduled_actions, scheduled.scheduled_actions);
  assert.deepEqual(redacted.alerts, scheduled.alerts);
  assert.equal(redacted.propagation_delay_seconds, 25);
  assert.equal(redacted.monthly_quota_bytes, scheduled.monthly_quota_bytes);
  assert.equal((await api("/api/speedlimit")).bytes_per_second, 123_456);
  assert.equal(redacted.dashboard.refresh_seconds, 3);
  assert.equal(redacted.interface_language, "en");
  const dashboardSettings = { ...redacted.dashboard, refresh_seconds: 12, compact: true, theme: "plum" };
  const putDashboard = (revision, dashboard = dashboardSettings) => request("/api/settings/dashboard", {
    method: "PUT", headers: { "X-API-Key": key, "X-Settings-Revision": revision },
    body: JSON.stringify({ ...dashboard, language: "es" }),
  });
  assert.equal((await putDashboard(revision)).status, 412);
  const latest = (await request("/api/settings", { headers: { "X-API-Key": key } })).headers.get("x-settings-revision");
  assert.equal((await putDashboard(latest, { ...dashboardSettings, refresh_seconds: 0 })).status, 400);
  const updatedDashboard = await putDashboard(latest);
  assert.equal(updatedDashboard.status, 200);
  assert.equal(await takeSettingsCommands(), 0, "dashboard preferences never contact the queue");
  assert.notEqual(updatedDashboard.headers.get("x-settings-revision"), latest);
  assert.deepEqual(await api("/api/settings"), { ...redacted, dashboard: dashboardSettings, interface_language: "es" });
  assert.deepEqual(await arr("translate", { value: "Queue" }), { language: "es", translation: "Cola" });
  assert.equal((await request("/api/settings", {
    method: "PUT", headers: { "X-API-Key": key, "X-Settings-Revision": revision }, body: JSON.stringify(settings),
  })).status, 412);
  const displayEdit = {
    ...redacted,
    interface_language: "es",
    dashboard: dashboardSettings,
    helpful_warnings: !redacted.helpful_warnings,
    servers: redacted.servers.map((server) => ({ ...server, notes: "Fixture notes" })),
  };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(displayEdit) });
  assert.equal(await takeSettingsCommands(), 0, "display edits through the full route never contact the queue");
  assert.deepEqual(await api("/api/settings"), displayEdit);
  redacted = { ...displayEdit, helpful_warnings: redacted.helpful_warnings, servers: redacted.servers };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(redacted) });
  await arr("set_config", { section: "misc", keyword: "language", value: "en" });
  assert.equal((await api("/api/settings")).interface_language, "en");
  await arr("set_config", { section: "misc", keyword: "language", value: "es" });
  assert.equal(await takeSettingsCommands(), 0, "compatibility language edits never contact the queue");
  delete redacted.dashboard;
  delete redacted.interface_language;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(redacted) });
  redacted = await api("/api/settings");
  assert.deepEqual(redacted.dashboard, dashboardSettings);
  assert.equal(redacted.interface_language, "es");
  assert.ok((await api("/api/admin/audit")).records.some(({ verified, entry }) =>
    verified && entry.action === "save_dashboard_preferences" && entry.outcome === 200,
  ));

  assert.equal((await request("/api/admin/backup", { method: "POST" })).status, 401);
  await api("/api/admin/backup", { method: "POST" });
  await api("/api/admin/settings-lock", { method: "PUT", body: JSON.stringify({ enabled: true }) });
  assert.equal((await api("/api/admin")).settings_locked, true);
  const lockedRevision = (await request("/api/settings", { headers: { "X-API-Key": key } })).headers.get("x-settings-revision");
  await takeSettingsCommands();
  assert.equal((await putDashboard(lockedRevision)).status, 423);
  assert.equal((await request("/api/settings", {
    method: "PUT", headers: { "X-API-Key": key }, body: JSON.stringify(settings),
  })).status, 423);
  assert.equal((await request("/api/admin/restore", {
    method: "POST", headers: { "X-API-Key": key },
  })).status, 423);
  assert.equal(await takeSettingsCommands(), 0, "rejected settings writes never contact the queue");
  await api("/api/admin/settings-lock", { method: "PUT", body: JSON.stringify({ enabled: false }) });
  await api("/api/settings", { method: "PUT", body: JSON.stringify({
    ...settings, servers: inputConfig.servers,
  }) });
  await api("/api/admin/restore", { method: "POST" });
  assert.deepEqual(await api("/api/settings"), redacted);

  await api("/api?mode=pause");
  const day = new Date(Date.now() - 2 * 86_400_000);
  await db.batch([
    db.prepare("INSERT INTO jobs (id, name, category, priority, bytes, state, failure, finished) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
      .bind("schedule-failed", "Schedule failure", "tv", 0, 1, "failed", "Fixture failure", Math.floor(day / 1000)),
    db.prepare("INSERT INTO jobs (id, name, category, priority, bytes, state) VALUES (?, ?, ?, ?, ?, ?)")
      .bind("schedule-held", "Schedule hold", "tv", 0, 1, "queued"),
    db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, phase)
      VALUES ('schedule-media', 'Media hold', 'tv', 0, 1, 'paused', 'Possible media duplicate')`),
  ]);
  assert.deepEqual((await api("/api/warnings")).alerts.map(({ id, state, failure }) => [id, state, failure]), [
    ["schedule-failed", "failed", "Fixture failure"],
    ["providers", "warning", null],
  ]);
  const millisIntoMinute = Date.now() % 60_000;
  if (millisIntoMinute > 57_000) {
    await setTimeout(60_000 - millisIntoMinute + 25);
  }
  const now = new Date();
  const slot = { days: [now.getUTCDay()], minute: now.getUTCHours() * 60 + now.getUTCMinutes() };
  await api("/api/settings", { method: "PUT", body: JSON.stringify({
    ...redacted,
    scheduled_actions: [
      { ...slot, action: "pause_all" },
      { ...slot, action: "resume_downloads" },
      { ...slot, action: "pause_priority", priority: 0 },
      { ...slot, action: "resume_category", category: "tv" },
      { ...slot, action: "pause_category", category: "tv" },
      { ...slot, action: "enable_server", host: "news.example.net", port: 563 },
      { ...slot, action: "backup_settings" },
      { ...slot, action: "disable_server", host: "news.example.net", port: 563 },
      { ...slot, action: "hide_failed", age_days: 1 },
      { ...slot, action: "disable_quota" },
    ],
  }) });
  await until(async () => !(await api("/api/admin")).quota_enabled);
  const controls = await api("/api/admin");
  assert.equal(controls.post_processing_paused, true);
  assert.ok(controls.backup_at);
  assert.equal((await api("/api/jobs")).paused, false);
  assert.equal((await api("/api/settings")).servers[0].enabled, false);
  assert.equal((await db.prepare("SELECT state FROM jobs WHERE id = 'schedule-held'").first()).state, "paused");
  assert.deepEqual((await db.prepare("SELECT state FROM job_audit WHERE job_id = 'schedule-media'").all()).results,
    [{ state: "paused" }], "category scheduling cannot resume a media hold");
  assert.deepEqual((await api("/api/warnings")).alerts.map(({ id, state }) => [id, state]), [
    ["providers", "warning"],
  ]);
  await api("/api/admin/restore", { method: "POST" });
  assert.equal((await api("/api/settings")).servers[0].enabled, true, "backup captures state at its place in the action list");
  await until(async () => (await db.prepare("SELECT cleanup FROM jobs WHERE id = 'schedule-failed'").first()).cleanup === 0);
  await db.batch([
    db.prepare("DELETE FROM job_audit WHERE job_id IN ('schedule-failed', 'schedule-held', 'schedule-media')"),
    db.prepare("DELETE FROM jobs WHERE id IN ('schedule-failed', 'schedule-held', 'schedule-media')"),
  ]);
  await api("/api/admin/post-processing-pause", { method: "PUT", body: JSON.stringify({ enabled: false }) });
  await api("/api/admin/quota", { method: "PUT", body: JSON.stringify({ enabled: true }) });
  await api("/api/settings", { method: "PUT", body: JSON.stringify({ ...settings, servers: inputConfig.servers }) });
  console.log("Settings round trips, credential redaction, scheduler, alerts and administrative controls passed");
  assert.equal((await api("/api?mode=fullstatus")).status.complete_dir, "/media/incoming");
  assert.deepEqual(await api("/api?mode=get_scripts"), { scripts: [] });

  await arr("config", { name: "set_pause", value: 10 });
  assert.ok((await api("/api/jobs")).pause_until > Math.floor(Date.now() / 1000));
  await db.prepare("UPDATE queue_control SET pause_until = unixepoch() - 1 WHERE id = 1").run();
  assert.equal((await arr("queue")).queue.paused, false, "timed pause expires without operator action");
  await api("/api?mode=pause");
  const mediaSettings = await api("/api/settings");
  const mediaPolicy = { episode: "hold", season: "warn", movie: "reject", allow_corrections: true };
  const legacyMediaId = "legacy-media-fixture";
  await db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, finished, hidden)
    VALUES (?, 'Fixture.Movie.1998.1080p', 'movies', 0, 0, 'completed', unixepoch(), 1)`).bind(legacyMediaId).run();
  await api("/api/settings", { method: "PUT", body: JSON.stringify({ ...mediaSettings, media_duplicates: mediaPolicy }) });
  assert.deepEqual((await api("/api/settings")).media_duplicates, mediaPolicy);
  const episode = await add("Fixture.Show.S01E02.1080p", ["duplicate-episode-1"], -2);
  const heldEpisode = await add("fixture_show_1x02_720p", ["duplicate-episode-2"], 0);
  const episodeQueue = async () => (await arr("queue", { nzo_ids: heldEpisode })).queue.slots[0];
  assert.equal((await episodeQueue()).status, "Paused");
  assert.deepEqual((await episodeQueue()).labels, ["Possible media duplicate"]);
  await arr("queue", { name: "switch", value: heldEpisode, value2: episode });
  assert.equal((await episodeQueue()).status, "Paused");
  await arr("queue", { name: "resume", value: heldEpisode });
  assert.equal((await episodeQueue()).stage, "Waiting");
  const season = await add("Fixture.Show.S01.Complete", ["duplicate-season-1"], -2);
  const warnedSeason = await add("Fixture Show S01 WEB", ["duplicate-season-2"], 0);
  const seasonSlot = (await arr("queue", { nzo_ids: warnedSeason })).queue.slots[0];
  assert.equal(seasonSlot.status, "Queued");
  assert.deepEqual(seasonSlot.labels, ["Possible media duplicate"]);
  const movieUpload = (name, article) => request(`/api?${new URLSearchParams({ mode: "addfile", name: `${name}.nzb` })}`, {
    method: "POST", headers: { "X-API-Key": key }, body: index([article]),
  });
  assert.equal((await movieUpload("Fixture Movie 1998 WEB", "duplicate-movie-1")).status, 409);
  const proper = await add("Fixture.Movie.1998.PROPER.1080p", ["duplicate-movie-2"], -2);
  assert.equal((await movieUpload("Fixture Movie 1998 REPACK WEB", "duplicate-movie-3")).status, 409);
  const repack = await add("Fixture.Movie.1998.REPACK2.WEB", ["duplicate-movie-4"], -2);
  const simultaneous = await Promise.all([
    movieUpload("Another.Fixture.1998.1080p", "duplicate-race-1"),
    movieUpload("Another Fixture 1998 WEB", "duplicate-race-2"),
  ]);
  assert.deepEqual(simultaneous.map(({ status }) => status).sort(), [200, 409]);
  const concurrentWinner = (await simultaneous.find(({ ok }) => ok).json()).nzo_ids[0];
  const remoteResponse = await request("/api?mode=addurl&output=json", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      apikey: key, name: "https://index.example.net/plain.nzb", nzbname: "Fixture.Show.S01E02.Remote",
    }).toString(),
  });
  assert.equal(remoteResponse.status, 200);
  const remoteDuplicate = (await remoteResponse.json()).nzo_ids[0];
  const remoteSlot = await until(async () =>
    (await arr("queue", { nzo_ids: remoteDuplicate })).queue.slots.find(({ status }) => status === "Paused"));
  assert.equal(remoteSlot.stage, "Possible media duplicate");
  const mediaJobs = [episode, heldEpisode, season, warnedSeason, proper, repack, concurrentWinner, remoteDuplicate];
  await arr("queue", { name: "delete", value: mediaJobs.join(",") });
  await db.batch([
    db.prepare("DELETE FROM job_audit WHERE job_id = ?").bind(legacyMediaId),
    db.prepare("DELETE FROM jobs WHERE id = ?").bind(legacyMediaId),
  ]);
  await api("/api/settings", { method: "PUT", body: JSON.stringify(mediaSettings) });
  console.log("Media identities, archived duplicates, corrections, warning, hold, and URL intake passed");
  const intakeSettings = structuredClone(settings);
  intakeSettings.max_job_bytes = 100;
  intakeSettings.servers[0].display_name = "Primary fixture";
  intakeSettings.servers[0].notes = "Synthetic server";
  intakeSettings.categories = ["tv", "music"];
  intakeSettings.allow_incomplete_nzb = false;
  intakeSettings.reject_duplicate_names = true;
  intakeSettings.backup_duplicate_indexes = true;
  intakeSettings.category_rules.tv = { directory: "media/tv", priority: 1, post_processing: 0, aliases: ["2040", "Shows"] };
  intakeSettings.category_rules.music = { aliases: ["Shows"] };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(intakeSettings) });
  const savedIntake = await api("/api/settings");
  assert.equal(savedIntake.servers[0].display_name, "Primary fixture");
  assert.equal(savedIntake.servers[0].notes, "Synthetic server");
  assert.equal(savedIntake.max_job_bytes, 100);
  const { config: intakeConfig } = await arr("get_config");
  assert.equal(intakeConfig.servers[0].name, "Primary fixture");
  assert.deepEqual(intakeConfig.categories.find(({ name }) => name === "tv"),
    { name: "tv", dir: "media/tv", priority: 1, pp: "0", script: "None", newzbin: "2040,Shows" });
  assert.deepEqual(await arr("get_cats"), { categories: ["*", "tv", "music"] });
  const incomplete = await request("/api?mode=addfile&name=Incomplete.nzb", {
    method: "POST", headers: { "X-API-Key": key }, body: index(["gap"]).replace('number="1"', 'number="2"'),
  });
  assert.equal(incomplete.status, 422);
  const strict = await db.prepare("SELECT sealed FROM configuration WHERE id = 1").first("sealed");
  await api("/api/settings", {
    method: "PUT", body: JSON.stringify({ ...intakeSettings, allow_incomplete_nzb: true }),
  });
  const permissive = await db.prepare("SELECT sealed FROM configuration WHERE id = 1").first("sealed");
  const changingUpload = (sealed) => request("/api?mode=addfile&name=Settings-race.nzb&priority=-2&proof_fixture=damaged", {
    method: "POST",
    headers: { "X-API-Key": key, "x-fixture-replace-settings": sealed },
    body: index(["settings-race"]).replace('number="1"', 'number="2"'),
  });
  const intakeBucket = await mf.getR2Bucket("STAGING", "control");
  const priorIndexes = new Set((await intakeBucket.list({ prefix: "_indexes/" })).objects.map(({ key }) => key));
  try {
    assert.equal((await changingUpload(strict)).status, 422);
    assert.equal(await db.prepare("SELECT id FROM jobs WHERE name = 'Settings-race'").first(), null);
    const { objects } = await intakeBucket.list({ prefix: "_indexes/" });
    assert.deepEqual(objects.filter(({ key }) => !priorIndexes.has(key)), []);
    const accepted = await changingUpload(permissive);
    const data = await accepted.json();
    assert.equal(accepted.status, 200, JSON.stringify(data));
    const id = data.nzo_ids[0];
    await until(async () => await intakeBucket.head(`_indexes/${id}.nzb`));
    assert.equal(await db.prepare("SELECT proof_fixture FROM jobs WHERE id = ?").bind(id).first("proof_fixture"), "damaged");
    await arr("queue", { name: "delete", value: id });
  } finally {
    await db.prepare("UPDATE configuration SET sealed = ? WHERE id = 1").bind(strict).run();
  }
  const jobsBefore = await db.prepare("SELECT count(*) AS total FROM jobs").first("total");
  const malformed = await request("/api?mode=addfile&name=Malformed.nzb&output=json", {
    method: "POST", headers: { "X-API-Key": key }, body: "<nzb><file>",
  });
  assert.equal(malformed.status, 400);
  assert.match((await malformed.json()).error, /Invalid NZB index/);
  assert.equal(await db.prepare("SELECT count(*) AS total FROM jobs").first("total"), jobsBefore);
  const failedStore = await request("/api?mode=addfile&name=Store-failure.nzb&output=json", {
    method: "POST", headers: { "X-API-Key": key, "x-fixture-fail-index-put": "1" }, body: index(["store-failure"]),
  });
  const failedStoreBody = await failedStore.json();
  assert.equal(failedStore.status, 200, JSON.stringify(failedStoreBody));
  const [failedStoreId] = failedStoreBody.nzo_ids;
  const storeFailure = "SELECT state, phase, failure FROM jobs WHERE id = ?";
  await until(async () => (await db.prepare(storeFailure).bind(failedStoreId).first())?.state === "failed");
  assert.deepEqual({ ...await db.prepare(storeFailure).bind(failedStoreId).first() },
    { state: "failed", phase: "NZB store failed", failure: "Could not store the NZB" });
  assert.equal(await intakeBucket.head(`_indexes/${failedStoreId}.nzb`), null);
  await arr("history", { name: "delete", value: failedStoreId });
  const memberName = "decoder-test-member.nzb";
  const uploadPassword = "decoder-test-rejected-password";
  logCanaries.push(memberName, uploadPassword);
  for (const [label, body, status, result] of [
    ["valid", storedZip([[memberName, index(["decoder-test-valid"])]]), 200, "ok"],
    ["malformed", Buffer.from("504b030400000000", "hex"), 400, "invalid_archive"],
    ["wrong-password", parts.get("<zip>")[1], 400, "password_error"],
    ["plain", index(["decoder-test-plain"]), 200, null],
  ]) {
    const filename = `decoder-test-${label}-upload` + (result ? ".zip" : ".nzb");
    logCanaries.push(filename);
    const form = new FormData();
    form.set("name", new File([body], filename));
    form.set("priority", "-2");
    if (label === "wrong-password") form.set("password", uploadPassword);
    const upload = new Request("https://fixture/", { method: "POST", body: form });
    const response = await request("/api?mode=addfile&output=json", {
      method: "POST", headers: { "X-API-Key": key, "Content-Type": upload.headers.get("Content-Type") },
      body: await upload.arrayBuffer(),
    });
    assert.equal(response.status, status, label);
    const data = await response.json();
    if (status === 400) assert.match(data.error, /Could not read the NZB bundle/, label);
    const ref = response.headers.get("x-request-id");
    assert.ok(ref, label);
    await until(() => observations.some((line) => line.includes(ref) && line.includes("result: 'response_ready'")));
    const decoderEvents = observations.filter((line) => line.includes(ref) && line.includes("step: 'decode NZB archive'"));
    assert.equal(decoderEvents.length, result ? 1 : 0, label);
    if (result) {
      assert.match(decoderEvents[0], new RegExp(`result: '${result}'`), label);
      assert.match(decoderEvents[0], /duration_ms: \d+/, label);
    }
    if (status === 200) await arr("queue", { name: "delete", value: data.nzo_ids.join(",") });
  }
  assert.equal(secretLogged, false, "archive fixture data appeared in logs");
  const bundleOptions = [
    ["zip", storedZip([
      ["First.nzb", index(["bundle-first"], '<meta type="category">Shows</meta>')],
      ["nested/Second.nzb", index(["bundle-second"], '<meta type="tag">2040</meta>')],
      ["info.txt", "extra metadata"],
    ])],
    ["rar", await read(root, "tests/fixtures/indexes.rar")],
    ["7z", await read(root, "tests/fixtures/indexes.7z")],
  ];
  for (const [format, body] of bundleOptions) {
    const bundle = await arr("addfile", { name: `Fixture.${format}` }, { method: "POST", body });
    assert.equal(bundle.nzo_ids.length, 2, format);
    if (format === "zip") {
      const { queue: mapped } = await arr("queue", { nzo_ids: bundle.nzo_ids.join(",") });
      assert.deepEqual(mapped.slots.map(({ cat }) => cat), ["tv", "tv"], "first configured alias wins");
    }
    await arr("queue", { name: "delete", value: bundle.nzo_ids.join(",") });
  }
  const multi = new FormData();
  multi.set("mode", "addfile");
  multi.set("apikey", key);
  multi.set("cat", "2040");
  multi.append("name", new File([index(["multi-first"])], "First.nzb"));
  multi.append("name", new File([index(["multi-second"])], "Second.nzb"));
  const multiRequest = new Request("https://fixture/", { method: "POST", body: multi });
  const multiResponse = await request("/api", {
    method: "POST", body: await multiRequest.arrayBuffer(),
    headers: { "Content-Type": multiRequest.headers.get("Content-Type") },
  });
  assert.equal(multiResponse.status, 200);
  const uploaded = await multiResponse.json();
  assert.equal(uploaded.nzo_ids.length, 2);
  assert.ok((await arr("queue", { nzo_ids: uploaded.nzo_ids.join(",") })).queue.slots.every(({ cat }) => cat === "tv"));
  await arr("queue", { name: "delete", value: uploaded.nzo_ids.join(",") });
  const gzip = await arr("addfile", { name: "Compressed.nzb.gz", cat: "tv", nzbname: "Renamed upload" }, {
    method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: gzipSync(index(["gzip"])),
  });
  const bzip = await arr("addfile", { name: "Bzip.nzb.bz2", cat: "tv", pp: 2 }, {
    method: "POST", body: Buffer.from(
      "QlpoOTFBWSZTWangiQkAABSdgFCBoAcCAD/33nAgAJSEqp+lDzJJieRGjaekDQmU000aMgDQKoMTBvDoEliCS8xIrSvUyUwBW6oZzUZUWNAgi11JryWvVYuux5elIWHoGIVj21/54hDuIiWKiSc96ODzDTDD9qExiKEhGCGckRmE8XX7zt87Wbq/KHoroASE46MDH4u5IpwoSFTwRISA",
      "base64",
    ),
  });
  for (const [id, name, post_processing] of [[gzip.nzo_ids[0], "Renamed upload", 0], [bzip.nzo_ids[0], "Bzip", 2]]) {
    assert.deepEqual(await db.prepare("SELECT name, priority, post_processing FROM jobs WHERE id = ?").bind(id).first(),
      { name, priority: 1, post_processing });
  }
  const grab = (await arr("addurl", { name: "https://index.example.net/grab-retry.nzb?token=fixture-grab-query",
    cat: "2040", priority: -2 })).nzo_ids[0];
  const failedGrab = await finished(grab);
  assert.equal(failedGrab.status, "Failed");
  assert.equal(failedGrab.script, "None");
  assert.equal(typeof failedGrab.size, "string");
  assert.match(failedGrab.fail_message, /Invalid NZB index/);
  const { grab_payload: sealedGrab } = await db.prepare("SELECT grab_payload FROM jobs WHERE id = ?").bind(grab).first();
  assert.ok(sealedGrab && !sealedGrab.includes("fixture-grab-query"));
  await db.prepare("UPDATE jobs SET file_order = '[5]' WHERE id = ?").bind(grab).run();
  assert.deepEqual(await arr("retry_all", { nzo_ids: grab }), { status: true, nzo_ids: [grab] });
  await until(async () => (await arr("queue", { nzo_ids: grab })).queue.slots.some(
    ({ status, cat }) => status === "Paused" && cat === "tv"));
  assert.equal(grabRequests, 2);
  const grabRow = await db.prepare("SELECT grab_payload, grab_index_key, file_order, bytes FROM jobs WHERE id = ?").bind(grab).first();
  assert.equal(grabRow.grab_payload, null);
  assert.equal(grabRow.file_order, null);
  assert.equal(grabRow.bytes, 11);
  assert.deepEqual((await arr("get_files", { value: grab })).files.map(({ nzf_id }) => nzf_id), ["file-1"]);
  assert.equal(grabRow.grab_index_key, `_indexes/grab/${grab}/1-1.nzb`);
  const stageBucket = await mf.getR2Bucket("STAGING", "control");
  assert.ok(await stageBucket.head(grabRow.grab_index_key));
  await arr("queue", { name: "delete", value: grab });
  await until(async () => (await stageBucket.head(grabRow.grab_index_key)) === null);
  const named = (await arr("addfile", { name: "Existing title.nzb", cat: "music" }, {
    method: "POST", body: index(["existing-name"]),
  })).nzo_ids[0];
  const nameDuplicate = await request("/api?mode=addfile&name=EXISTING%20TITLE.nzb", {
    method: "POST", headers: { "X-API-Key": key }, body: index(["different-articles"]),
  });
  assert.equal(nameDuplicate.status, 409);
  const backupBucket = await mf.getR2Bucket("COMPLETED", "control");
  const backups = (await backupBucket.list({ prefix: "_duplicates/" })).objects;
  assert.equal(backups.length, 1);
  assert.match(await (await backupBucket.get(backups[0].key)).text(), /different-articles/);
  await backupBucket.delete(backups[0].key);
  await api("/api/categories/rename", { method: "POST", body: JSON.stringify({ from: "music", to: "audio" }) });
  assert.equal((await arr("queue", { nzo_ids: named })).queue.slots[0].cat, "audio");
  assert.deepEqual((await api("/api/settings")).category_rules.audio.aliases, ["Shows"]);
  await arr("queue", { name: "delete", value: named });
  const oversized = await request("/api?mode=addfile&name=Oversize.nzb", {
    method: "POST", headers: { "X-API-Key": key }, body: index(["gzip"]).replace('bytes="11"', 'bytes="101"'),
  });
  assert.equal(oversized.status, 413);
  const expanded = await request("/api?mode=addfile&name=Oversize.nzb.gz", {
    method: "POST", headers: { "X-API-Key": key }, body: gzipSync(" ".repeat(2 * 1024 ** 2) + "é"),
  });
  assert.equal(expanded.status, 400);
  assert.match((await expanded.json()).error, /Expanded NZB exceeds/);
  await api(`/api?mode=queue&name=delete&value=${gzip.nzo_ids[0]},${bzip.nzo_ids[0]}`);
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const historyIds = Array.from({ length: 3 }, () => `job-${randomBytes(16).toString("base64url")}`);
  const finishedFixture = (id, age) => db.prepare(
    "INSERT INTO jobs(id,name,category,priority,bytes,state,finished) VALUES (?, 'Retention fixture', 'tv', 0, 1, 'completed', unixepoch() - ?)"
  ).bind(id, age).run();
  await finishedFixture(historyIds[0], 300);
  await finishedFixture(historyIds[1], 200);
  const retentionSettings = { ...settings, history_max_entries: 1 };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(retentionSettings) });
  await until(async () => (await arr("history", { archive: 1, nzo_ids: historyIds[0] })).history.noofslots === 1);
  await arr("history", { name: "restore", value: historyIds[0] });
  await finishedFixture(historyIds[2], 100);
  await db.prepare("UPDATE jobs SET cleanup = 1 WHERE id = ?").bind(historyIds[2]).run();
  await arr("pause");
  await until(async () => (await arr("history", { archive: 1, nzo_ids: historyIds[1] })).history.noofslots === 1);
  assert.equal((await arr("history", { nzo_ids: historyIds[0] })).history.noofslots, 1,
    "a user-restored history entry stays visible on subsequent retention passes");
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  for (const id of historyIds) {
    await db.batch([
      db.prepare("DELETE FROM job_audit WHERE job_id = ?").bind(id),
      db.prepare("DELETE FROM jobs WHERE id = ?").bind(id),
    ]);
  }
  const indexer = {
    name: "fixture", endpoint: "https://search.example.net", api_path: "/v1/api",
    enabled: true, api_key: indexerKey, notes: "Newznab smoke fixture",
  };
  await api("/api/settings", { method: "PUT", body: JSON.stringify({
    ...settings,
    indexers: [
      indexer,
      { ...indexer, name: "disabled", endpoint: "https://disabled-indexer.example.net", enabled: false },
    ],
  }) });
  const indexerSettings = await api("/api/settings");
  assert.deepEqual(indexerSettings.indexers[0], { ...indexer, api_key: "" });
  await api("/api/settings", { method: "PUT", body: JSON.stringify(indexerSettings) });
  const changedIndexer = structuredClone(indexerSettings);
  changedIndexer.indexers[0].endpoint = "https://offsite.example.net";
  assert.equal((await request("/api/settings", {
    method: "PUT", headers: { "X-API-Key": key }, body: JSON.stringify(changedIndexer),
  })).status, 400, "saved key cannot move to a different origin");
  const indexerRequest = (path, body) => api(`/api/indexers/${path}`, {
    method: "POST", body: JSON.stringify(body),
  });
  assert.equal((await request("/api/indexers/caps", { method: "POST", body: '{"name":"fixture"}' })).status, 401);
  assert.deepEqual(await indexerRequest("caps", { name: "fixture" }), {
    operations: ["search"], categories: [{ id: 2000, name: "Movies", children: [{ id: 2040, name: "HD", children: [] }] }],
  });
  const criteria = { query: "Fixture & Movies", category: 2040 };
  const results = await indexerRequest("search", criteria);
  assert.deepEqual(results.unavailable, []);
  assert.equal(results.releases.length, 2);
  assert.equal(disabledIndexerRequests, 0);
  assert.ok(!JSON.stringify(results).includes(indexerKey) && !JSON.stringify(results).includes("credential=fixture"));
  const compatibility = (await arr("nzbsearch", { search: criteria.query, cat: "2040,2050" })).nzbsearch;
  assert.equal(compatibility.query, criteria.query);
  assert.equal(compatibility.total, 2);
  assert.equal(compatibility.total_available, 42);
  assert.ok(!JSON.stringify(compatibility).includes(indexerKey) && !JSON.stringify(compatibility).includes("credential=fixture"));
  const searchReplies = async (query, expected, jsonReply, compatReply) => {
    const responses = await Promise.all([
      request("/api/indexers/search", {
        method: "POST", headers: { "X-API-Key": key }, body: JSON.stringify({ ...criteria, query }),
      }),
      request(`/api?${new URLSearchParams({ mode: "nzbsearch", search: query, cat: "2040,2050" })}`, {
        headers: { "X-API-Key": key },
      }),
    ]);
    const refs = responses.map((response) => response.headers.get("x-request-id"));
    assert.notEqual(refs[0], refs[1]);
    for (const [position, response] of responses.entries()) {
      assert.equal(response.status, 200);
      const ref = refs[position];
      assert.ok(ref);
      const route = position === 0 ? "/api/indexers/search" : "/api?mode=nzbsearch";
      const matching = () => observations.filter((line) => line.includes(`ref: '${ref}'`));
      await until(() => matching().some((line) => line.includes("result: 'response_ready'")));
      const events = matching();
      assert.equal(events.length, 2);
      const [start, ready] = events;
      assert.ok(events.every((line) => line.includes(`route: '${route}'`)));
      assert.match(start, /status: 0\b/);
      assert.match(ready, /status: 200\b/);
      assert.ok(ready.includes(`error_class: ${expected ? `'${expected}'` : "null"}`));
      const reply = await response.json();
      if (position === 0) {
        assert.deepEqual(reply, jsonReply);
      } else {
        assert.deepEqual(reply, { nzbsearch: compatReply });
      }
    }
  };
  const emptyCompat = { query: emptyIndexerQuery, total: 0, results: [], total_available: 0 };
  await searchReplies(emptyIndexerQuery, null, { releases: [], unavailable: [] }, emptyCompat);
  const unavailable = ["rejected-search", "invalid-search"];
  const failingIndexers = unavailable.map((name, position) => ({
    ...indexer, name, api_path: `${indexerPath}/${["rejected", "invalid"][position]}`,
  }));
  const saveIndexers = (indexers) => api("/api/settings", {
    method: "PUT", body: JSON.stringify({ ...indexerSettings, indexers }),
  });
  await saveIndexers([failingIndexers[0], ...indexerSettings.indexers, failingIndexers[1]]);
  await searchReplies(criteria.query, "indexer_search_partial_failure", { ...results, unavailable }, compatibility);
  await searchReplies(emptyIndexerQuery, "indexer_search_partial_failure", { releases: [], unavailable }, emptyCompat);
  await saveIndexers([...indexerSettings.indexers.map((item) => ({ ...item, enabled: false })), ...failingIndexers]);
  await searchReplies(emptyIndexerQuery, "indexer_search_failed", { releases: [], unavailable }, emptyCompat);
  await saveIndexers(indexerSettings.indexers);
  assert.equal(secretLogged, false, "structured logs contain synthetic credentials, URLs or titles");
  const protectedLink = compatibility.results[0].url;
  const download = await request(protectedLink, { headers: { "X-API-Key": key } });
  assert.equal(download.headers.get("content-type"), "application/x-nzb");
  assert.equal(await download.text(), index(["search-result"]));
  assert.equal((await request(protectedLink)).status, 401);
  assert.deepEqual((await arr("nzbsearch", { name: "caps" })).nzbsearch, {
    indexers: ["fixture"],
    categories: [{ id: 2000, name: "Movies", subcats: [{ id: 2040, name: "HD", subcats: [] }] }],
  });
  assert.equal((await arr("config", { name: "test_indexer", indexer: "fixture" })).result, true);
  assert.equal((await arr("config", {
    name: "test_indexer", indexer: "fixture", host: "https://offsite.example.net", api_key: "****",
  })).result, false);
  await api("/api/settings", {
    method: "PUT", body: JSON.stringify({ ...indexerSettings, enable_nzbsearch: false }),
  });
  assert.equal((await request("/api/indexers/search", {
    method: "POST", headers: { "X-API-Key": key }, body: JSON.stringify(criteria),
  })).status, 409);
  await api("/api/settings", { method: "PUT", body: JSON.stringify(indexerSettings) });
  const redirect = results.releases.find(({ title }) => title === "Redirected release");
  assert.equal((await request("/api/indexers/grab", {
    method: "POST", headers: { "X-API-Key": key }, body: JSON.stringify({ ...criteria, ...redirect }),
  })).status, 502);
  assert.equal(offsiteRequests, 0);
  const [release] = results.releases;
  const searchJob = (await indexerRequest("grab", { ...criteria, ...release, job_category: "tv" })).nzo_ids[0];
  assert.deepEqual(await db.prepare("SELECT name, category FROM jobs WHERE id = ?").bind(searchJob).first(),
    { name: "Fixture Search Release", category: "tv" });
  await api(`/api?mode=queue&name=delete&value=${searchJob}`);
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const low = await add("Queued", ["plain"], -1);
  const duplicate = await request("/api?mode=addfile&name=Duplicate.nzb", {
    method: "POST", body: index(["plain"], '<meta type="note">different metadata</meta>'),
    headers: { "X-API-Key": key },
  });
  assert.equal(duplicate.status, 409);
  // Nobody posted beta.bin, so PAR2 makes it.
  const job = await add("Reconstruction", ["alpha", "par2", "recovery", "zip"], 1,
    '<meta type="password">fixture-pass</meta>');
  const clientQueue = (await arr("queue", { start: 0, limit: 0, category: "tv" })).queue;
  assert.deepEqual(clientQueue.slots.map((slot) => slot.nzo_id), [job, low]);
  assert.deepEqual(clientQueue.slots.map(({ filename, cat, status }) => [filename, cat, status]),
    [["Reconstruction", "tv", "Queued"], ["Queued", "tv", "Queued"]]);
  assert.equal((await arr("queue", { start: 1, limit: 1, category: "tv" })).queue.slots[0].nzo_id, low);
  assert.deepEqual(await arr("queue", { name: "pause", value: low }),
    { status: true, nzo_ids: [low] });
  assert.equal((await api("/api?mode=queue")).queue.slots[1].status, "Paused");
  await api(`/api?mode=change_cat&value=${low}&value2=music`);
  await api(`/api?mode=queue&name=rename&value=${low}&value2=Retitled.nzb`);
  const moved = await add("Moving", ["queue-move"], 0);
  await api(`/api?mode=queue&name=priority&value=${moved}&value2=1`);
  await api(`/api?mode=queue&name=switch&value=${moved}&value2=${job}`);
  await api(`/api?mode=queue&name=switch&value=${low}&value2=1`);
  const queue = (await api("/api?mode=queue")).queue.slots;
  assert.deepEqual(queue.map((slot) => slot.nzo_id), [moved, low, job]);
  assert.equal(queue[1].filename, "Retitled");
  assert.equal(queue[1].cat, "music");
  assert.equal(queue[1].status, "Paused");
  assert.equal(queue[0].priority, "1");
  assert.equal((await api("/api?mode=queue&category=music")).queue.slots[0].index, 1);
  const queueFilters = { category: "tv,music", priority: "1", status: "Paused",
    search: "TITLED", nzo_ids: `${low},${moved}` };
  const filteredQueue = (await arr("queue", queueFilters)).queue;
  assert.equal(filteredQueue.noofslots, 1);
  assert.equal(filteredQueue.noofslots_total, 3);
  assert.equal(filteredQueue.slots[0].nzo_id, low);
  assert.equal(filteredQueue.slots[0].index, 1);
  const pastEnd = (await arr("queue", { ...queueFilters, start: 1, limit: 1 })).queue;
  assert.deepEqual(pastEnd.slots, []);
  assert.equal(pastEnd.noofslots, 1);
  assert.equal(pastEnd.noofslots_total, 3);
  assert.equal(pastEnd.mb, filteredQueue.mb);
  assert.equal(pastEnd.mbleft, filteredQueue.mbleft);
  const noMatches = (await arr("queue", { category: "unmatched" })).queue;
  assert.deepEqual(noMatches.slots, []);
  assert.equal(noMatches.noofslots, 0);
  assert.equal(noMatches.noofslots_total, 3);
  assert.equal(Number(noMatches.mb), 0);
  const sortedQueue = (await arr("queue", { sort: "name", direction: "desc", limit: 1 })).queue;
  assert.equal(sortedQueue.noofslots, 3);
  assert.equal(sortedQueue.noofslots_total, 3);
  assert.equal(sortedQueue.slots[0].nzo_id, low);
  const dashboardPage = await api("/api/jobs?queue_search=Moving&queue_limit=1&history_limit=25");
  assert.equal(dashboardPage.queue_total, 1);
  assert.equal(dashboardPage.queue_size, 3);
  assert.equal(dashboardPage.queue[0].id, moved);
  const dashboardPastEnd = await api("/api/jobs?queue_search=Moving&queue_start=1&history_start=4294967295");
  assert.deepEqual(dashboardPastEnd.queue, []);
  assert.equal(dashboardPastEnd.queue_total, 1);
  assert.equal(dashboardPastEnd.queue_size, 3);
  assert.deepEqual(dashboardPastEnd.history, []);
  assert.equal(dashboardPastEnd.history_total, dashboardPage.history_total);
  assert.equal(dashboardPastEnd.recent_completed, dashboardPage.recent_completed);
  const dashboardNoMatches = await api("/api/jobs?queue_category=unmatched&history_category=unmatched");
  assert.deepEqual(dashboardNoMatches.queue, []);
  assert.deepEqual(dashboardNoMatches.history, []);
  assert.equal(dashboardNoMatches.queue_total, 0);
  assert.equal(dashboardNoMatches.history_total, 0);
  assert.equal(dashboardNoMatches.queue_size, 3);
  await api(`/api?mode=queue&name=priority&value=${low}&value2=-2`);
  await api(`/api?mode=queue&name=switch&value=${moved}&value2=999`);
  const pausedMove = (await api("/api?mode=queue")).queue.slots.at(-1);
  assert.equal(pausedMove.nzo_id, moved);
  assert.equal(pausedMove.priority, "-2");
  assert.equal(pausedMove.status, "Paused");
  await api(`/api?mode=queue&name=switch&value=${moved}&value2=0`);
  const resumedMove = (await api("/api?mode=queue")).queue.slots[0];
  assert.equal(resumedMove.nzo_id, moved);
  assert.equal(resumedMove.priority, "1");
  assert.equal(resumedMove.status, "Queued");
  await arr("queue", { name: "sort", sort: "avg_age", dir: "desc" });
  await arr("queue", { name: "sort", sort: "name", dir: "asc" });
  const persistOrder = (await arr("queue")).queue.slots;
  assert.equal(persistOrder[0].nzo_id, moved);
  const selected = await api("/api/jobs/selection?section=queue&search=retitled");
  assert.deepEqual(selected.nzo_ids, [low]);
  const late = await add("Retitled after confirmation", ["late-match"], 0);
  await api("/api/jobs/purge", { method: "POST", body: JSON.stringify({ history: false, ...selected }) });
  assert.deepEqual((await arr("queue")).queue.slots.map((slot) => slot.nzo_id), [moved, job, late]);
  await arr("queue", { name: "purge", value: "filtered", search: "after confirmation" });
  assert.deepEqual((await arr("queue")).queue.slots.map((slot) => slot.nzo_id), [moved, job]);
  assert.deepEqual(await arr("queue", { name: "delete", value: moved }),
    { status: true, nzo_ids: [moved] });
  await api("/api?mode=pause_pp");
  await api("/api?mode=resume");
  await until(async () => (await api("/api/jobs")).queue.some((entry) =>
    entry.id === job && entry.phase === "Waiting for post-processing"));
  await api("/api?mode=resume_pp");

  const result = await finished(job);
  const history = (await arr("history", { start: 0, limit: 20, category: "tv" })).history.slots;
  assert.deepEqual(history.find((slot) => slot.nzo_id === job), result);
  assert.equal(result.status, "Completed", result.fail_message);
  assert.equal(result.storage, `/media/incoming/tv/Reconstruction-${job}-1`);
  assert.equal(result.category, "tv");
  assert.equal(result.nzb_name, "Reconstruction.nzb");
  assert.equal(result.fail_message, "");
  assert.equal(result.script_line, "");
  assert.equal(result.action_line, "Completed");
  assert.ok(result.stage_log[0].actions.length > 0);
  const prefix = `tv/Reconstruction-${job}-1/`;
  assert.equal(await (await bucket.get(`${prefix}alpha.bin`)).text(), "12345678abcdefghZ");
  assert.equal(await (await bucket.get(`${prefix}beta.bin`)).text(), "ABCDEFGHijk");
  assert.equal((await bucket.list({ prefix: `${prefix}encrypted/` })).objects.length, 1);
  const receipt = await api(`/api/receipts/${job}`);
  assert.equal(receipt.schema, "job-receipt/v1");
  assert.equal(receipt.job_id, job);
  assert.equal(receipt.state, "completed");
  const { fetch: fetched, publish } = receipt.stages;
  assert.ok(fetched.steps > 0 && fetched.bytes > 0 && fetched.service_calls > 0, JSON.stringify(receipt));
  assert.ok(fetched.wire_bytes >= fetched.bytes && fetched.d1_queries >= fetched.steps, JSON.stringify(receipt));
  assert.ok(publish.bytes > 0 && publish.first_output_ms >= publish.first_ms, JSON.stringify(receipt));
  assert.equal(receipt.time_to_first_file_ms, publish.first_output_ms - receipt.started_ms);
  assert.ok(receipt.wall_ms >= 0 && receipt.totals.steps >= fetched.steps + publish.steps);
  assert.ok((await api("/api/receipts?limit=200")).receipts.some((entry) => entry.job_id === job));
  await arr("pause_pp");
  const processingCancel = await add("Cancel post-processing", ["processing-cancel"], -2);
  const tooEarly = await request(`/api?mode=cancel_pp&value=${processingCancel}`, { headers: { "X-API-Key": key } });
  assert.equal(tooEarly.status, 409);
  await arr("queue", { name: "resume", value: processingCancel });
  await until(async () => (await api("/api/jobs")).queue.some((entry) =>
    entry.id === processingCancel && entry.phase === "Waiting for post-processing"));
  await arr("cancel_pp", { value: processingCancel }, { method: "POST" });
  await arr("resume_pp");
  const processingResult = await finished(processingCancel);
  assert.equal(processingResult.status, "Failed");
  assert.equal(processingResult.fail_message, "Post-processing cancelled");
  assert.equal(processingResult.storage, "");
  assert.ok(await bucket.head(`_indexes/${processingCancel}.nzb`));
  assert.equal((await bucket.list({ prefix: `tv/Cancel post-processing-${processingCancel}` })).objects.length, 0);
  await arr("history", { name: "delete", value: processingCancel });
  await until(async () => (await bucket.head(`_indexes/${processingCancel}.nzb`)) === null);
  await until(async () => (await staging.list()).objects.length === 0);
  assert.ok((await api(`/api/audit/${job}`)).some((event) => event.phase === "Verifying and repairing"));
  const historyFilters = { search: "struction", status: "Completed", nzo_ids: job, category: "tv,music" };
  const { history: historyPage } = await arr("history", historyFilters);
  assert.equal(historyPage.noofslots, 1);
  assert.equal(historyPage.slots[0].nzo_id, job);
  assert.ok(historyPage.last_history_update);
  assert.ok(+historyPage.total_size >= +historyPage.day_size);
  const unchanged = (await arr("history", { ...historyFilters, last_history_update: historyPage.last_history_update })).history;
  assert.equal(unchanged.noofslots, 1);
  assert.deepEqual(unchanged.slots, []);
  await arr("history", { ...historyFilters, name: "purge", value: "page", start: 0, limit: 1 });
  assert.deepEqual((await api("/api?mode=history")).history.slots, []);
  assert.equal((await arr("history", { ...historyFilters, archive: 1 })).history.slots[0].nzo_id, job);
  assert.deepEqual(await arr("history", { name: "restore", value: job }), { status: true, nzo_ids: [job] });
  assert.equal((await arr("history", historyFilters)).history.slots[0].nzo_id, job);
  assert.deepEqual((await arr("history", { ...historyFilters, name: "delete", value: "filtered" })).nzo_ids, [job]);
  assert.equal((await arr("history", { ...historyFilters, archive: 1 })).history.noofslots, 0);
  assert.ok((await bucket.list({ prefix })).objects.length);

  settings.destination = { kind: "s3", external: {
    endpoint: "https://objects.example.net", bucket: "fixture-bucket", region: "auto",
    access_key: "fixture-client", secret_key: randomBytes(16).toString("base64url"),
  } };
  settings.retain_completed_nzbs = true;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const external = await api("/api?mode=addurl&name=https%3A%2F%2Findex.example.net%2Fplain.nzb");
  assert.equal((await finished(external.nzo_ids[0])).status, "Completed");
  assert.deepEqual(final.get(`/fixture-bucket/default/plain-${external.nzo_ids[0]}-1/plain.txt`), empty);
  assert.equal(await (await bucket.get(`_indexes/${external.nzo_ids[0]}.nzb`)).text(), index(["plain"]));
  assert.deepEqual((await staging.list()).objects, []);

  const externalId = external.nzo_ids[0];
  const externalRoot = `default/plain-${externalId}-1`;
  const extraKeys = Array.from({ length: 25 }, (_, i) => `${externalRoot}/${i.toString().padStart(2, "0")}.txt`);
  const originalPaths = [...extraKeys, `${externalRoot}/plain.txt`].map((path) => `/fixture-bucket/${path}`);
  const [failPath, absentPath] = originalPaths;
  await db.batch(extraKeys.map((path) => db.prepare("INSERT INTO completed_objects VALUES (?, ?)").bind(externalId, path)));
  for (const path of originalPaths) {
    if (path !== absentPath) final.set(path, empty);
  }
  const unrelatedPath = `/fixture-bucket/default/unrelated-${externalId}/00.txt`;
  const newDestinationPath = `/switched-bucket/${extraKeys[0]}`;
  const wrongR2Key = extraKeys[0];
  await bucket.put(wrongR2Key, "different destination");
  final.set(unrelatedPath, empty);
  final.set(newDestinationPath, empty);
  const r2Jobs = new Map();
  for (let i = 0; i < 3; i++) {
    const id = `history-r2-${i}`;
    const nonce = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", Buffer.from(configKey, "base64"), nonce);
    cipher.setAAD(Buffer.from(`publication-destination:${id}`));
    const sealed = Buffer.concat([nonce, cipher.update('{"kind":"r2"}'), cipher.final(), cipher.getAuthTag()]);
    const keys = Array.from({ length: 26 }, (_, j) => `${id}/"résumé-${j.toString().padStart(2, "0")}.txt`);
    await db.batch([
      db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, finished, output,
        hidden, history_removed, publication_destination)
        VALUES (?, ?, 'default', 0, 0, 'completed', unixepoch(), ?, 1, 1, ?)`)
        .bind(id, id, id, sealed.toString("base64")),
      ...keys.map((key) => db.prepare("INSERT INTO completed_objects VALUES (?, ?)").bind(id, key)),
    ]);
    await Promise.all(keys.map((key) => bucket.put(key, "cleanup fixture")));
    r2Jobs.set(id, keys);
  }
  const cleanupIds = [externalId, ...r2Jobs.keys()];
  const baseline = await Promise.all(cleanupIds.map(async (id) => {
    const { results } = await db.prepare("SELECT object_key FROM completed_objects WHERE job_id = ? LIMIT 24")
      .bind(id).all();
    return [id, results.map(({ object_key }) => object_key)];
  }));
  const firstS3Paths = baseline[0][1].map((key) => `/fixture-bucket/${key}`);
  historyDeletes = { job: externalId, failPath, paths: [], active: 0, peak: 0 };
  const { QUEUE } = await mf.getBindings("control");
  const wakeCleanup = async () => {
    const response = await QUEUE.getByName("queue").fetch("https://queue/commands", {
      method: "POST", body: JSON.stringify({ action: "wake" }),
    });
    assert.equal(response.status, 200);
  };
  const cleanupRow = (id) => db.prepare(`SELECT output, publication_destination, remove_output_after,
    (SELECT count(*) FROM completed_objects WHERE job_id = jobs.id) AS journal FROM jobs WHERE id = ?`)
    .bind(id).first();
  try {
    settings.retain_completed_nzbs = false;
    settings.destination.external.bucket = "switched-bucket";
    await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
    await db.prepare(`UPDATE jobs SET hidden = 1, history_removed = 1, remove_output_after = unixepoch()
      WHERE id IN (SELECT value FROM json_each(?))`).bind(JSON.stringify(cleanupIds)).run();
    await wakeCleanup();
    const { reads: firstReads, journalDeletes } = await until(() =>
      historyTicks.find(({ reads }) => reads[0].rows.some(({ id }) => id === externalId)));
    assert.equal(firstReads.length, 1, "history selection round trips in one alarm");
    assert.deepEqual(journalDeletes, [3], "one D1 call acknowledges the three successful R2 deletes");
    const [{ sql, rows }] = firstReads;
    assert.equal(rows.reduce((total, row) => total + JSON.parse(row.object_keys).length, 0), 96);
    assert.deepEqual(rows.map(({ id, object_keys }) => [id, JSON.parse(object_keys)]), baseline);
    const { results: plan } = await db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all();
    assert.ok(plan.some(({ detail }) => /SEARCH jobs USING INDEX history_output_cleanup/.test(detail)), JSON.stringify(plan));
    assert.ok(plan.some(({ detail }) => /SEARCH completed_objects USING PRIMARY KEY \(job_id=\?\)/.test(detail)), JSON.stringify(plan));
    assert.ok(plan.every(({ detail }) => !/USE TEMP B-TREE/.test(detail)), JSON.stringify(plan));
    const deferred = await until(async () => {
      const row = await cleanupRow(externalId);
      return row.remove_output_after > Date.now() / 1000 && row;
    });
    assert.equal(deferred.journal, 26);
    assert.ok(deferred.output && deferred.publication_destination);
    assert.equal(historyDeletes.peak, 4);
    assert.equal(historyDeletes.active, 0);
    assert.deepEqual(historyDeletes.paths.slice().sort(), firstS3Paths);
    assert.deepEqual(originalPaths.filter((path) => final.has(path)), [failPath, ...originalPaths.slice(24)]);

    historyDeletes.failPath = null;
    historyDeletes.paths.length = 0;
    await db.prepare("UPDATE jobs SET remove_output_after = unixepoch() WHERE id = ?").bind(externalId).run();
    await wakeCleanup();
    for (const id of cleanupIds) {
      await until(async () => (await cleanupRow(id)).remove_output_after === null);
      assert.deepEqual(await cleanupRow(id), { output: null, publication_destination: null, remove_output_after: null, journal: 0 });
    }
    assert.deepEqual(historyDeletes.paths.slice().sort(), originalPaths.slice().sort());
    assert.ok(originalPaths.every((path) => !final.has(path)));
    assert.ok(final.has(unrelatedPath) && final.has(newDestinationPath));
    assert.equal(await (await bucket.get(wrongR2Key)).text(), "different destination");
    for (const id of r2Jobs.keys()) assert.deepEqual((await bucket.list({ prefix: `${id}/` })).objects, []);
  } finally {
    historyDeletes = undefined;
    final.delete(unrelatedPath);
    final.delete(newDestinationPath);
    await bucket.delete(wrongR2Key);
  }
  settings.destination = { kind: "r2" };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const repairOnly = await add("Repair only", ["alpha", ["beta-head", "missing"], "par2", "recovery"], 0, "", { pp: "1" });
  assert.equal((await finished(repairOnly)).status, "Completed");
  const repairRoot = `tv/Repair only-${repairOnly}-1`;
  assert.equal(await (await bucket.get(`${repairRoot}/beta.bin`)).text(), "ABCDEFGHijk");
  assert.equal((await api(`/api/jobs?history_nzo_ids=${repairOnly}`)).history[0].can_remove_output, 1);
  await bucket.put(`${repairRoot}/unmanaged.txt`, "neighbor");
  const importAck = { name: "delete", value: repairOnly, archive: 1, del_files: 0 };
  assert.deepEqual((await arr("history", importAck)).nzo_ids, [repairOnly]);
  assert.deepEqual((await arr("history", importAck)).nzo_ids, []);
  assert.deepEqual((await arr("history", {
    name: "delete", value: "all", archive: 1, nzo_ids: repairOnly, status: "Completed", del_files: 1,
  })).nzo_ids, [repairOnly]);
  await until(async () => (await bucket.head(`${repairRoot}/beta.bin`)) === null);
  assert.equal(await (await bucket.get(`${repairRoot}/unmanaged.txt`)).text(), "neighbor");
  await bucket.delete(`${repairRoot}/unmanaged.txt`);
  assert.equal((await arr("history", { archive: 1, nzo_ids: repairOnly })).history.noofslots, 0);
  const copyJob = await add("Corrupt copy", ["corrupt-copy", "swap-par2", "swap-recovery"], 0, "", { pp: "1" });
  const copyResult = await finished(copyJob);
  assert.equal(copyResult.status, "Completed", copyResult.fail_message);
  const copyRoot = `tv/Corrupt copy-${copyJob}-1`;
  assert.deepEqual(Buffer.from(await (await bucket.get(`${copyRoot}/film.bin`)).arrayBuffer()), film);
  assert.deepEqual((await bucket.list({ prefix: `${copyRoot}/` })).objects.map(({ key }) => key),
    [`${copyRoot}/5c0e8a2f9d4b4f71a3e6b2d8`, `${copyRoot}/film.bin`]);
  assert.deepEqual((await arr("history", {
    name: "delete", value: copyJob, del_files: 1,
  })).nzo_ids, [copyJob]);
  await until(async () => (await bucket.list({ prefix: `${copyRoot}/` })).objects.length === 0);
  const sharedJob = await add("Shared PAR2 bytes", ["shared-a-par2", "shared-b-par2", "shared-c-par2", "shared-a"], 0, "",
    { pp: "1" });
  const sharedResult = await finished(sharedJob);
  assert.equal(sharedResult.status, "Completed", sharedResult.fail_message);
  const sharedRoot = `tv/Shared PAR2 bytes-${sharedJob}-1`;
  assert.deepEqual((await bucket.list({ prefix: `${sharedRoot}/` })).objects.map(({ key }) => key).sort(),
    [`${sharedRoot}/a.bin`, `${sharedRoot}/b.bin`, `${sharedRoot}/c6.bin`]);
  for (const name of ["a.bin", "b.bin", "c6.bin"]) {
    assert.deepEqual(Buffer.from(await (await bucket.get(`${sharedRoot}/${name}`)).arrayBuffer()), sharedBytes);
  }
  const aliasJob = await add("Aliased PAR2 candidates", queueAliasIds, 0, "", { pp: "1" });
  const aliasResult = await finished(aliasJob);
  assert.equal(aliasResult.status, "Completed", aliasResult.fail_message);
  const aliasRoot = `tv/Aliased PAR2 candidates-${aliasJob}-1`;
  for (const [name, body] of [["a2.bin", aliasX], ["b2.bin", aliasX], ["c2.bin", aliasY], ["obfuscated.bin", aliasY]]) {
    assert.deepEqual(Buffer.from(await (await bucket.get(`${aliasRoot}/${name}`)).arrayBuffer()), body, name);
  }
  const legacyOutput = `job-${randomBytes(16).toString("base64url")}`;
  await db.prepare(
    "INSERT INTO jobs(id,name,category,priority,bytes,state,finished,output) VALUES (?, 'Legacy output', 'tv', 0, 1, 'completed', unixepoch(), 'tv/legacy')",
  ).bind(legacyOutput).run();
  const protectedObjects = db.prepare("SELECT object_key FROM completed_objects WHERE job_id = ? ORDER BY object_key")
    .bind(sharedJob);
  const sharedJournal = (await protectedObjects.all()).results;
  assert.ok(sharedJournal.length > 0);
  assert.equal((await request(`/api?mode=history&name=delete&value=${legacyOutput},${sharedJob}&del_files=1`, {
    headers: { "X-API-Key": key },
  })).status, 409);
  assert.equal((await arr("history", { nzo_ids: legacyOutput })).history.noofslots, 1);
  assert.equal((await arr("history", { nzo_ids: sharedJob })).history.noofslots, 1);
  assert.deepEqual((await protectedObjects.all()).results, sharedJournal);
  assert.equal(await db.prepare("SELECT remove_output_after FROM jobs WHERE id = ?")
    .bind(sharedJob).first("remove_output_after"), null);
  await db.prepare("INSERT INTO completed_objects VALUES (?, ?)").bind(legacyOutput, "tv/legacy/a.txt").run();
  await arr("history", { name: "delete", value: legacyOutput });
  assert.equal(await db.prepare("SELECT count(*) AS count FROM completed_objects WHERE job_id = ?")
    .bind(legacyOutput).first("count"), 0, "history removed without its files drops its object journal");
  settings.output.retain_failed_output = true;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const retainedIds = ["alpha", "missing", ...quarantineExtras, "par2"];
  const retainedJob = await add("Retain unrepairable output", retainedIds, 0, "", { pp: "1" });
  const retainedResult = await finished(retainedJob);
  assert.equal(retainedResult.status, "Failed");
  assert.match(retainedResult.fail_message, /PAR2 repair needs/);
  assert.equal(retainedResult.storage, "");
  const retainedPath = `/api/jobs/failed-output/${retainedJob}`;
  assert.equal((await request(retainedPath, { assertion: null })).status, 401);
  const { files: retainedFiles } = await api(retainedPath);
  const retainedBodies = new Map(retainedIds.flatMap((id) => {
    const part = parts.get(`<${id}>`);
    return part ? [part] : [];
  }));
  assert.deepEqual(retainedFiles.map(({ name }) => name).sort(), [...retainedBodies.keys()].sort());
  for (const { part, name } of retainedFiles) {
    const object = await bucket.get(`/failed/${retainedJob}/${part}/${name}`);
    assert.deepEqual(Buffer.from(await object.arrayBuffer()), retainedBodies.get(name));
  }
  assert.equal(await db.prepare("SELECT count(*) AS count FROM final_uploads WHERE job_id = ?")
    .bind(retainedJob).first("count"), 0);
  const retainedPart = retainedFiles.find(({ name }) => name === "alpha.bin").part;
  const retainedDownload = await request(`${retainedPath}/${retainedPart}`, { headers: { "X-API-Key": key } });
  assert.equal(retainedDownload.status, 200);
  assert.equal(retainedDownload.headers.get("content-disposition"), "attachment; filename*=UTF-8''alpha%2Ebin");
  assert.equal(await retainedDownload.text(), "12345678XXXXXXXxZ");
  assert.equal((await staging.list({ prefix: `_staging/${retainedJob}-` })).objects.length, 0);
  await arr("history", { name: "delete", value: retainedJob });
  await until(async () => (await bucket.list({ prefix: `/failed/${retainedJob}/` })).objects.length === 0);
  assert.equal((await request(retainedPath, { headers: { "X-API-Key": key } })).status, 404);
  const retryRetained = await add("Retry retained output", ["alpha", "missing", "par2"], 0, "", { pp: "1" });
  assert.equal((await finished(retryRetained)).status, "Failed");
  assert.ok((await api(`/api/jobs/failed-output/${retryRetained}`)).files.length);
  settings.output.retain_failed_output = false;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await arr("retry", { value: retryRetained }, { method: "POST" });
  assert.equal((await finished(retryRetained)).status, "Failed");
  assert.equal((await bucket.list({ prefix: `/failed/${retryRetained}/` })).objects.length, 0);
  await arr("history", { name: "delete", value: retryRetained });
  const twoSegments = (prefix) => `<file poster="fixture" date="1" subject='"${prefix}.bin" yEnc'><groups><group>alt.test</group></groups><segments>
    <segment bytes="3" number="1">${prefix}-first</segment>
    <segment bytes="3" number="2">${prefix}-second</segment>
    </segments></file>`;
  const retriedPart = (await api("/api?mode=addfile&name=Retry%20articles.nzb&pp=0", {
    method: "POST", body: `<nzb>${twoSegments("retry")}</nzb>`,
  })).nzo_ids[0];
  assert.equal((await finished(retriedPart)).status, "Completed");
  assert.equal(articleFailures, 2);
  assert.deepEqual(calls.filter(([id]) => id === "<retry-first>").map(([, server]) => server), [1]);
  assert.deepEqual(calls.filter(([id]) => id === "<retry-second>").map(([, server]) => server), [1, 1, 0]);
  assert.equal(await (await bucket.get(`default/Retry articles-${retriedPart}-1/retry-parts.bin`)).text(), "abcdef");

  settings.output.download_all_parity = true;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const hopeless = (await api("/api?mode=addfile&name=Hopeless.nzb&pp=1", {
    method: "POST", body: index(["missing", "missing-alpha", "par2", "recovery"])
      .replace("</nzb>", `${twoSegments("tail")}</nzb>`),
  })).nzo_ids[0];
  const hopelessResult = await finished(hopeless);
  assert.equal(hopelessResult.status, "Failed");
  const retryIndex = await request(`/api/jobs/retry-index/${hopeless}`, { headers: { "X-API-Key": key } });
  assert.equal(retryIndex.status, 200);
  assert.equal(retryIndex.headers.get("content-type"), "application/x-nzb");
  const reducedIndex = await retryIndex.text();
  assert.match(reducedIndex, /<segment[^>]+>missing-alpha<\/segment>/);
  assert.doesNotMatch(reducedIndex, /<segment[^>]+>par2<\/segment>/);
  assert.match(hopelessResult.fail_message, /Insufficient PAR2 recovery: 5 missing or damaged blocks, 3 recovery blocks available/);
  assert.deepEqual(await arr("history", { name: "archive", value: hopeless }), { status: true, nzo_ids: [hopeless] });
  assert.equal((await arr("history", { archive: 1, nzo_ids: hopeless })).history.slots[0].status, "Failed");
  assert.ok(await bucket.head(`_indexes/${hopeless}.nzb`), "archiving preserves the failed job's retry index");
  assert.deepEqual(await arr("history", { name: "restore", value: hopeless }), { status: true, nzo_ids: [hopeless] });
  assert.ok(calls.some(([id]) => id === "<tail-first>"), "probe must rule out obfuscated parity");
  assert.ok(!calls.some(([id]) => id === "<tail-second>"), "abort must skip the rest of the pending file");
  await api(`/api?mode=history&name=delete&value=${hopeless}`);
  await until(async () => (await staging.head(`_indexes/${hopeless}.nzb`)) === null);
  settings.output.fast_fail = false;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const completeAttempt = (await api("/api?mode=addfile&name=Complete%20attempt.nzb&pp=1", {
    method: "POST", body: index(["missing", "missing-alpha", "par2", "recovery"])
      .replace("</nzb>", `${twoSegments("tail")}</nzb>`),
  })).nzo_ids[0];
  assert.equal((await finished(completeAttempt)).status, "Failed");
  assert.ok(calls.some(([id]) => id === "<tail-second>"), "disabled fast fail downloads the pending file");
  assert.deepEqual(await arr("history", { name: "mark_as_completed", value: completeAttempt }),
    { status: true, nzo_ids: [completeAttempt] });
  assert.equal((await finished(completeAttempt)).action_line, "Marked completed");
  await api(`/api?mode=history&name=delete&value=${completeAttempt}`);
  await until(async () => (await bucket.head(`_indexes/${completeAttempt}.nzb`)) === null);
  settings.output.fast_fail = true;

  const saveSettings = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await checkProviderTiers(bucket, settings);
  const defaultProviderPolicy = structuredClone(settings.servers[1].policy);
  for (const [id, patch, firstProvider, state] of [
    ["policy-aged", { retention_days: 1 }, 0, "Completed"],
    ["policy-expired", { expires_at: 86400 }, 0, "Completed"],
    ["policy-outage-required", { required: true }, 1, "Failed"],
    ["policy-outage-optional", { required: false }, 1, "Completed"],
    ["policy-retry-limit", { article_attempts: 1 }, 1, "Completed"],
  ]) {
    settings.servers[1].policy = { ...defaultProviderPolicy, ...patch };
    settings.retain_completed_nzbs = id === "policy-retry-limit";
    await saveSettings();
    const job = await add(id, [id], 0, "", { pp: "0" });
    const result = await finished(job);
    assert.equal(result.status, state, result.fail_message);
    const attempts = calls.filter(([article]) => article === `<${id}>`).map(([, server]) => server);
    assert.equal(attempts[0], firstProvider);
    if (id === "policy-outage-required") assert.ok(attempts.every((server) => server === 1));
    if (id === "policy-outage-optional") assert.ok(attempts.includes(0));
    if (id === "policy-retry-limit") {
      assert.deepEqual(attempts, [1, 0]);
      const archivedIndex = `_indexes/${job}.nzb`;
      assert.equal(await (await bucket.get(archivedIndex)).text(), index([id]));
      assert.equal(await staging.head(archivedIndex), null);
      assert.equal((await db.prepare("SELECT sealed_password FROM jobs WHERE id = ?").bind(job).first()).sealed_password, null);
    }
  }
  settings.servers[1].policy = defaultProviderPolicy;
  settings.retain_completed_nzbs = false;
  const previousConnections = settings.servers[1].connections;
  settings.servers[1].connections = 3;
  await saveSettings();
  const skipped = (await api("/api?mode=addfile&name=Provider%20cooldown.nzb&pp=0", {
    method: "POST", body: `<nzb><file poster="fixture" date="1" subject="cooldown.bin">
      <groups><group>alt.test</group></groups><segments>
      ${cooldownSegments.map((id, i) => `<segment bytes="1" number="${i + 1}">${id}</segment>`).join("")}
      </segments></file></nzb>`,
  })).nzo_ids[0];
  const skippedResult = await finished(skipped);
  assert.equal(skippedResult.status, "Failed");
  assert.match(skippedResult.fail_message, /provider errors prevented confirming/);
  assert.ok(rejectedCooldownBatches > 0, "the primary must reject the batched request during cooldown");
  assert.ok(rejectedCooldownBatches <= 4, "check cooldown once per Workflow attempt, including the three retries");
  const skippedRequests = calls.filter(([id]) => id === "<policy-cooldown-15>");
  assert.ok(skippedRequests.length > 0, "the backup must try the skipped article");
  assert.ok(skippedRequests.every(([, server]) => server === 0), "only the backup may attempt the last article");
  settings.servers[1].connections = previousConnections;
  await saveSettings();
  settings.output.download_all_parity = false;
  settings.propagation_delay_seconds = 12;
  await saveSettings();
  assert.equal((await api("/api/settings")).propagation_delay_seconds, 12);
  const postedAt = Math.floor(Date.now() / 1000);
  const fresh = (await api("/api?mode=addfile&name=Fresh.nzb&priority=2&pp=0", {
    method: "POST", body: index(["fresh"]).replace('date="1"', `date="${postedAt}"`),
  })).nzo_ids[0];
  await add("Aged", ["aged"], 0, "", { pp: "0" });
  assert.equal((await finished(fresh)).status, "Completed");
  assert.ok(calls.findIndex(([id]) => id === "<aged>") < calls.findIndex(([id]) => id === "<fresh>"));
  const freshJob = await db.prepare("SELECT started_at_ms FROM jobs WHERE id = ?").bind(fresh).first();
  assert.ok(freshJob.started_at_ms >= (postedAt + 12) * 1_000);
  settings.propagation_delay_seconds = 0;
  await saveSettings();

  await seedProviderStats(db);
  assert.deepEqual((await api("/api/server-stats")).servers, [{
    host: "news.example.net", port: 563, bytes: 4_500_000_000, articles_ok: 42, articles_missing: 7, errors: 3,
  }]);
  const defaultDownload = settings.download;
  settings.download = {
    preflight: true, parallel_peers: false, minimum_completion_percent: 100, article_cache_mib: 32,
    direct_decode: false, retry_delay_ms: 10,
  };
  settings.servers[1].policy.disable_penalties = true;
  await saveSettings();
  const downloadSettings = await api("/api/settings");
  assert.deepEqual(downloadSettings.download, settings.download);
  assert.equal(downloadSettings.servers[1].policy.disable_penalties, true);
  assert.deepEqual((await arr("get_config", { section: "misc", keyword: "pre_check" })).config.misc, { pre_check: true });
  await assertRawDecode(bucket, settings);
  const missingPreflight = (await arr("addfile", { name: "Missing preflight.nzb", proof_fixture: "damaged" }, {
    method: "POST", body: index(["missing-preflight"], ""),
  })).nzo_ids[0];
  const failedPreflight = await finished(missingPreflight);
  assert.equal(failedPreflight.status, "Failed");
  assert.match(failedPreflight.fail_message, /completion threshold/);
  assert.match(failedPreflight.failure_ref, /^j-[a-f\d]{20}$/);
  assert.ok(preflightReferences.has(failedPreflight.failure_ref));
  const { PIPELINE: failurePipeline } = await mf.getBindings("control");
  assert.equal((await (await failurePipeline.get(missingPreflight)).status()).status, "complete");
  assert.equal(await db.prepare("SELECT proof_fixture FROM jobs WHERE id = ?").bind(missingPreflight).first("proof_fixture"), "damaged");
  await until(() => observations.some((line) => line.includes(failedPreflight.failure_ref)
    && line.includes("error_class: 'completion_threshold'")));
  const dashboardFailure = (await api("/api/jobs")).history.find((job) => job.id === missingPreflight);
  assert.equal(dashboardFailure.failure_ref, failedPreflight.failure_ref);
  assert.equal(dashboardFailure.failure, failedPreflight.fail_message);
  assert.equal(secretLogged, false, "structured logs contain synthetic credential or payload data");
  assert.deepEqual(statCalls.filter(([id]) => id === "<missing-preflight>"), [
    ["<missing-preflight>", 1], ["<missing-preflight>", 0],
  ]);
  assert.equal(calls.some(([id]) => id === "<missing-preflight>"), false);
  settings.download.preflight = false;
  await saveSettings();
  const missingBody = await add("Missing without preflight", ["missing-body"], 0, "");
  assert.match((await finished(missingBody)).fail_message, /completion threshold/);
  settings.download = defaultDownload;
  settings.servers[1].policy.disable_penalties = false;
  await saveSettings();
  const secured = (await arr("addurl", {
    name: "https://index.example.net/Remote%20secured%20archive.nzb?token=signed%2Ba%26b",
    password: "fixture-pass", cat: "tv", priority: "-100", pp: "2",
  })).nzo_ids[0];
  assert.equal((await finished(secured)).status, "Completed");
  assert.equal((await bucket.list({ prefix: `tv/Remote secured archive-${secured}-1/encrypted/` })).objects.length, 1);
  assert.ok(await bucket.head(`tv/Remote secured archive-${secured}-1/encrypted.zip`));
  const multipart = await api("/api?mode=addfile&name=Multipart.nzb", { method: "POST", body: largeIndex() });
  const multipartId = multipart.nzo_ids[0];
  const finishedMultipart = await finished(multipartId);
  assert.equal(finishedMultipart.status, "Completed", finishedMultipart.fail_message);
  const firstPart = Array.from({ length: Math.ceil(partBytes / segmentBytes) }, (_, i) => `<large-${i}>`);
  assert.deepEqual(calls.map(([id]) => id).filter((id) => firstPart.includes(id)).sort(), firstPart.sort(),
    "a retry must skip every article in the first part, including the split article");
  assert.equal(simulatedFailures, 2, "the fixture must exhaust the in-step retries");
  const keyName = `default/Multipart-${multipartId}-1/large.bin`;
  assert.equal((await bucket.head(keyName)).size, largeBytes);
  const end = await bucket.get(keyName, { range: { offset: largeBytes - 7, length: 7 } });
  assert.equal(await end.text(), "aaaaaaa");
  assert.deepEqual((await staging.list()).objects, []);
  for (const [name, status, reads] of [
    ["legacy", "Completed", 2], ["stripped", "Failed", 1],
    ["receipt-ok", "Completed", 1], ["receipt-changed", "Failed", 1],
    ["relabel", "Completed", 2], ["relabeldone", "Completed", 1],
    ["double-rollback", "Completed", 3], ["dbl0", "Completed", 3],
  ]) {
    const { nzo_ids: [id] } = await api(`/api?mode=addfile&name=${name}.nzb&pp=0`, {
      method: "POST", body: largeIndex(name),
    });
    const result = await finished(id);
    assert.equal(result.status, status, `${name}: ${result.fail_message}`);
    if (name === "receipt-changed") {
      assert.equal(result.fail_message, "staged object changed after it was written");
      assert.deepEqual((await bucket.list({ prefix: `default/${name}-${id}-` })).objects, []);
    }
    assert.equal(calls.filter(([article]) => article === `<${name}-0>`).length, reads);
    const object = await bucket.head(`default/${name}-${id}-1/large.bin`);
    assert.equal(object?.size, status === "Completed" ? multipartSize(name) : undefined);
  }
  await installStagingAbortFaults(db);
  const { nzo_ids: [abortJob] } = await api(`/api?mode=addfile&name=${encodeURIComponent(stagingAbortFixture)}.nzb&pp=0`, {
    method: "POST", body: largeIndex("abort-fixture"),
  });
  const abortResult = await finished(abortJob);
  assert.equal(abortResult.status, "Completed", abortResult.fail_message);
  assert.equal((await bucket.head(`default/${stagingAbortFixture}-${abortJob}-1/large.bin`)).size, largeBytes);
  const jobRef = `j-${createHash("sha256").update(abortJob).update("\0job").digest("hex").slice(0, 20)}`;
  await until(() => observations.some((line) => line.includes(`job_ref: '${jobRef}'`) && line.includes("staging_multipart_abort_failed")));
  const jobEvents = observations.filter((line) => line.includes(`job_ref: '${jobRef}'`));
  assert.equal(jobEvents.filter((line) => line.includes("staging_multipart_abort_failed")).length, 1);
  assert.equal(jobEvents.filter((line) => line.includes("workflow_attempt_failed")).length, 2);
  const fileKey = `_staging/${abortJob}-d0/file`;
  const { results: [aborted, orphan] } = await db.prepare(
    "SELECT upload_id FROM fixture_staging_aborts ORDER BY attempt",
  ).all();
  assert.ok(aborted.upload_id && orphan.upload_id && aborted.upload_id !== orphan.upload_id);
  const orphanUpload = staging.resumeMultipartUpload(fileKey, orphan.upload_id);
  try {
    for (const canary of [fileKey, aborted.upload_id, orphan.upload_id, journalCanary, abortCanary]) {
      assert.ok(jobEvents.every((line) => !line.includes(canary)), "job events contain fixture storage details");
    }
    assert.equal(await db.prepare("SELECT count(*) AS count FROM staging_uploads WHERE job_id = ?")
      .bind(abortJob).first("count"), 0);
    assert.deepEqual((await staging.list({ prefix: `_staging/${abortJob}-` })).objects, []);
    await assert.rejects(staging.resumeMultipartUpload(fileKey, aborted.upload_id).uploadPart(1, "fixture"));
    await orphanUpload.uploadPart(1, "fixture");
  } finally {
    await orphanUpload.abort();
  }
  await db.prepare("CREATE TABLE fixture_stage_live (job_id TEXT PRIMARY KEY, upload_id TEXT NOT NULL)").run();
  const stageJob = await add(stageJournalFixture, quarantineExtras, 0, "", { pp: "0" });
  const stageResult = await finished(stageJob);
  assert.equal(stageResult.status, "Completed", stageResult.fail_message);
  const liveKey = `_staging/${stageJob}-d0/file`;
  const stagedFiles = Array.from(quarantineExtras, (_, index) => `_staging/${stageJob}-d${index}/file`);
  const trips = [...stageTrips.get(stageJob) ?? []].filter(([object]) => /-d\d+\/file$/.test(object));
  assert.deepEqual(trips.sort(), stagedFiles.map((object) => [object, object === liveKey ? 2 : 1]).sort());
  const seededUpload = await db.prepare("SELECT upload_id FROM fixture_stage_live WHERE job_id = ?").bind(stageJob).first("upload_id");
  await assert.rejects(staging.resumeMultipartUpload(liveKey, seededUpload).uploadPart(1, "fixture"));
  assert.equal(await db.prepare("SELECT count(*) AS count FROM staging_uploads WHERE job_id = ?")
    .bind(stageJob).first("count"), 0);
  console.log("Queue, PAR2, S3 and multipart fixtures passed");
  const direct = await add("Direct RAR", ["rar-first", "rar-last"], 0);
  try {
    await until(() => releaseRarVolume);
    const marker = await until(() => staging.get(`_staging/${direct}-direct0/unpacked/large/marker.txt`));
    assert.equal(await marker.text(), "first entry ready\n");
    assert.equal((await bucket.list({ prefix: `tv/Direct RAR-${direct}` })).objects.length, 0);
  } finally {
    releaseRarVolume?.();
  }
  const directResult = await finished(direct);
  assert.equal(directResult.status, "Completed", directResult.fail_message);
  await assertPayload(bucket, `tv/Direct RAR-${direct}-1/large/payload.bin`);
  const directAudit = await api(`/api/audit/${direct}`);
  assert.ok(directAudit.some((event) => event.phase === "Direct Unpack"));
  assert.ok(directAudit.every((event) => event.phase !== "Extracting archives"));

  const repaired = await add("Repaired RAR", ["rar-repair-first", "rar-damaged", "rar-parity", "rar-recovery"], 0);
  const repairedResult = await finished(repaired);
  assert.equal(repairedResult.status, "Completed", repairedResult.fail_message);
  await assertPayload(bucket, `tv/Repaired RAR-${repaired}-1/large/payload.bin`);
  const repairedAudit = await api(`/api/audit/${repaired}`);
  assert.ok(repairedAudit.some((event) => event.phase === "Direct Unpack"));
  assert.ok(repairedAudit.some((event) => event.phase === "Extracting archives"));
  assert.deepEqual((await staging.list()).objects, []);

  const mixed = await add("Paged RAR literals", ["rar-literals"], 0);
  const mixedResult = await finished(mixed);
  assert.equal(mixedResult.status, "Completed", mixedResult.fail_message);
  const mixedObject = await bucket.get(`tv/Paged RAR literals-${mixed}-1/mixed/mixed.bin`);
  assert.equal(mixedObject.size, 75_497_472);
  const mixedDigest = createHash("sha256");
  for await (const chunk of mixedObject.body) mixedDigest.update(chunk);
  assert.equal(mixedDigest.digest("hex"), "5e673d3a7fc8687b06fecfb69903dcf99aa0e317681f6b84dc7a30b4cd7bc551");
  const mixedAudit = await api(`/api/audit/${mixed}`);
  assert.ok(mixedAudit.some(({ phase }) => phase === "Direct Unpack"));
  assert.ok(mixedAudit.every(({ phase }) => phase !== "Extracting archives"));
  assert.deepEqual((await staging.list()).objects, []);

  const resumeObservations = observations.length;
  const resumed = await add("Resumed RAR", ["rar-resume"], 0);
  const resumedResult = await finished(resumed);
  assert.equal(resumedResult.status, "Completed", resumedResult.fail_message);
  const resumedObject = await bucket.get(`tv/Resumed RAR-${resumed}-1/resume/payload.bin`);
  assert.equal(resumedObject.size, 272 * 1024 ** 2);
  const resumedDigest = createHash("sha256");
  for await (const chunk of resumedObject.body) resumedDigest.update(chunk);
  assert.equal(resumedDigest.digest("hex"), "8a206e3582c4282279bf51520bbce0c604e7e23f0669909e660c92f955af1b44");
  const resumedLogs = observations.slice(resumeObservations);
  assert.ok(resumedLogs.some((line) => line.includes("route: '/extract-slice'")));
  assert.ok(resumedLogs.every((line) => !line.includes("route: '/fragments'")));
  assert.deepEqual((await staging.list()).objects, []);

  const seven = await add("Large dictionary", ["dictionary-7z"], 0);
  const sevenResult = await finished(seven);
  assert.equal(sevenResult.status, "Completed", sevenResult.fail_message);
  await assertPayload(bucket, `tv/Large dictionary-${seven}-1/history/payload.bin`);

  console.log("Direct Unpack, repaired volumes and large dictionaries passed");
  const allDay = { days: [0, 1, 2, 3, 4, 5, 6], start_hour: 0, end_hour: 24 };
  settings.global_bytes_per_second = 512 * 1024;
  settings.bandwidth_schedules = [{ ...allDay, action: "pause" }];
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await api("/api?mode=config&name=speedlimit&value=400K");
  assert.equal((await api("/api/speedlimit")).bytes_per_second, 400 * 1024);
  await api("/api?mode=config&name=speedlimit&value=50");
  assert.equal((await api("/api/speedlimit")).bytes_per_second, 256 * 1024);
  await api("/api?mode=config&name=speedlimit&value=394216");
  assert.equal((await api("/api/speedlimit")).bytes_per_second, 394216);
  assert.equal((await request("/api?mode=config&name=speedlimit&value=101%25", { headers: { "X-API-Key": key } })).status, 400);
  await api("/api?mode=config&name=set_speedlimit&value=50%25");
  assert.equal((await api("/api/speedlimit")).bytes_per_second, 256 * 1024);
  const throttle = await add("Upload filename", ["throttle", "throttle-next"], 1, "", {
    nzbname: "Scheduled", password: "unused-fixture", pp: "0",
  });
  assert.equal((await api("/api?mode=queue")).queue.paused, true);
  assert.equal((await api("/api/speedlimit")).schedule, "pause");
  assert.deepEqual(throttleTimes, []);
  assert.equal((await db.prepare("SELECT started FROM jobs WHERE id = ?").bind(throttle).first()).started, 0);
  await api("/api?mode=pause");
  settings.bandwidth_schedules.push({ ...allDay, action: "resume" });
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  assert.equal((await api("/api/speedlimit")).paused, false);
  assert.equal((await api("/api?mode=status")).status.paused, true);
  const manuallyPaused = (await arr("queue")).queue;
  assert.equal(manuallyPaused.paused, true);
  assert.equal(manuallyPaused.status, "Paused");
  assert.equal(Number(manuallyPaused.speedlimit), 50);
  assert.equal(Number(manuallyPaused.speedlimit_abs), 256);
  settings.bandwidth_schedules.push({ ...allDay, action: "throttle", bytes_per_second: 128 * 1024 });
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  assert.equal((await api("/api/jobs")).bandwidth.schedule, "throttle");
  await api("/api?mode=resume");
  const live = await until(async () => {
    const { queue } = await api("/api?mode=queue");
    return Number(queue.kbpersec) > 0 && queue;
  });
  assert.ok(Number(live.kbpersec) > 0 && Number(live.kbpersec) <= 128);
  assert.equal(Number(live.speedlimit_abs), 128);
  assert.equal(Number(live.speedlimit), 50);
  assert.notEqual(live.speed, "0");
  assert.notEqual(live.timeleft, "0:00:00");
  const liveStatus = (await api("/api?mode=status")).status;
  assert.ok(Number(liveStatus.kbpersec) > 0);
  assert.equal(Number(liveStatus.speedlimit_abs), 128);
  assert.equal((await finished(throttle)).storage, `/media/incoming/tv/Scheduled-${throttle}-1`);
  assert.ok(throttleTimes[1] - throttleTimes[0] >= 2_800, "pace article waves at the scheduled cap");
  assert.ok((await api(`/api/audit/${throttle}`)).every((event) => event.phase !== "Verifying and repairing"));
  settings.bandwidth_schedules = [];
  settings.global_bytes_per_second = 0;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await api("/api?mode=config&name=speedlimit&value=100");
  assert.equal((await api("/api/speedlimit")).bytes_per_second, 0);
  await api("/api?mode=speedlimit&value=1024");
  assert.equal((await api("/api/speedlimit")).bytes_per_second, 1024 ** 2);
  await api("/api?mode=speedlimit&value=0");
  assert.equal((await api("/api/speedlimit")).bytes_per_second, 0);

  const signingSecret = await configureAutomationFixtures(db, settings);
  for (const [change, message] of [
    [(config) => { config.feeds[0].filters[0].title_pattern = "["; }, /regular expression/],
    [(config) => { config.feed_poll_minutes = 16; }, /poll interval/],
    [(config) => { config.feeds[0].post_processing = 4; }, /processing level/],
    [(config) => { config.webhooks[0].categories = ["unknown"]; }, /categories for webhooks/],
  ]) {
    const invalid = structuredClone(settings);
    change(invalid);
    const response = await request("/api/settings", {
      method: "PUT", headers: { "X-API-Key": key }, body: JSON.stringify(invalid),
    });
    assert.equal(response.status, 400);
    assert.match((await response.json()).error, message);
  }
  const wakeBurst = () => Promise.all(Array.from({ length: 4 }, () => runSweep(Date.now())));
  await db.prepare("UPDATE feed_poll SET next_poll = unixepoch() + 900").run();
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const saved = await api("/api/settings");
  assert.equal(saved.password_count, 2);
  assert.equal(saved.passwords, null);
  assert.equal(saved.feeds[0].url, "");
  assert.ok(saved.feeds[0].enabled, "legacy feeds default to enabled");
  assert.equal(saved.feeds[1].enabled, false);
  assert.equal(saved.feeds[0].category, "movies");
  assert.equal(saved.feeds[0].prefer_filename, true);
  assert.equal(saved.feeds[0].filters[0].post_processing, 1);
  assert.equal(saved.feeds[0].filters.at(-1).disabled, true);
  assert.equal(saved.feed_poll_minutes, settings.feed_poll_minutes);
  assert.equal(saved.webhooks[0].url, "");
  assert.equal(saved.webhooks[0].secret, undefined);
  assert.deepEqual(saved.webhooks[0].categories, ["movies", "tv"]);
  assert.equal(saved.webhooks[3].enabled, false);
  const legacySettings = structuredClone(saved);
  for (const feed of legacySettings.feeds) {
    for (const key of ["enabled", "category", "priority", "post_processing", "prefer_filename"]) delete feed[key];
  }
  for (const hook of legacySettings.webhooks) {
    delete hook.enabled;
    delete hook.categories;
  }
  delete legacySettings.feed_poll_minutes;
  delete legacySettings.category_rules.movies.post_processing;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(legacySettings) });
  assert.deepEqual(await api("/api/settings"), saved, "older settings clients preserve saved integration controls");
  const sealed = await db.prepare("SELECT sealed FROM configuration WHERE id = 1").first("sealed");
  assert.ok(!sealed.includes(signingSecret) && !sealed.includes("fixture-feed-token"));
  const { categories: mappings } = await api("/api/media-client");
  assert.equal(mappings.find(({ name }) => name === "movies").dir, "media/films");
  await api("/api/webhooks/test", { method: "POST", body: JSON.stringify({ name: "failed" }) });
  const test = assertSigned(notifications.find(([, payload]) => payload.test), signingSecret);
  assert.equal(test.event, "download.failed");
  assert.equal(test.failure, "Webhook test event");
  await api("/api/webhooks/test", { method: "POST", body: JSON.stringify({ name: "muted", event: "completed" }) });
  assert.equal(assertSigned(notifications.at(-1), signingSecret).event, "download.completed");
  assert.equal(notifications.at(-1)[1].test, true);
  const quietPreview = await api("/api/feeds/preview", { method: "POST", body: JSON.stringify({ name: "quiet" }) });
  assert.deepEqual(quietPreview.entries.find(({ title }) => title === "Fixture Movie"), {
    id: createHash("sha256").update("movie-01").digest("base64url"),
    title: "Fixture Movie", result: "accepted", category: "default",
  });
  const { entries } = await api("/api/feeds/preview", { method: "POST", body: JSON.stringify({ name: "movies" }) });
  const decisions = Object.fromEntries(entries.map((entry) => [entry.title, entry]));
  assert.equal(decisions["Fixture Movie"].category, "movies");
  assert.equal(decisions["Fixture Movie sample"].result, "rejected");
  assert.equal(decisions["Fixture Movie category"].result, "required_rule_failed");
  assert.equal(decisions["Size from Index"].result, "needs_size");
  assert.equal(decisions["Size rejected after fetch"].result, "needs_size");
  assert.ok(!JSON.stringify(entries).includes(".nzb"));
  assert.equal(await db.prepare("SELECT count(*) AS count FROM feed_items").first("count"), 0);
  assert.deepEqual(feedRequests.splice(0), ["/disabled.xml", "/rss.xml"]);
  const unknownFeed = await request("/api/feeds/preview", {
    method: "POST", headers: { "X-API-Key": key }, body: JSON.stringify({ name: "missing" }),
  });
  assert.equal(unknownFeed.status, 404);
  const queueNamespace = await mf.getDurableObjectNamespace("QUEUE", "control");
  const coordinator = queueNamespace.get(queueNamespace.idFromName("queue"));
  const rssTick = (message) => message.includes("step: 'queue tick'") &&
    message.includes("status: 200") && message.includes("rss_claim_attempted:");
  let observed = observations.length;
  for (let i = 0; i < 100; i += 1) {
    const wake = await coordinator.fetch("https://queue.internal/commands", {
      method: "POST", body: JSON.stringify({ action: "wake" }),
    });
    assert.equal(await wake.json(), true);
    const ticks = await until(() => {
      const completed = observations.slice(observed).filter(rssTick);
      return completed.length && completed;
    });
    assert.ok(ticks.every((message) => message.includes("rss_claim_attempted: false")),
      "waiting for the next poll must issue zero claim statements");
    observed = observations.length;
  }
  assert.deepEqual(feedRequests, []);
  await db.prepare("UPDATE feed_poll SET next_poll = unixepoch() - 1").run();
  await runSweep(Date.now());
  assert.deepEqual(feedRequests, []);
  async function pollScheduledFeed() {
    await db.prepare("UPDATE feed_poll SET next_poll = 0").run();
    await runSweep(Date.now());
  }
  await Promise.all([arr("rss_now", {}), wakeBurst()]);
  await until(() => rejectedFeedItems.length === 6);
  assert.deepEqual(feedRequests, ["/rss.xml"], "one manual poll under concurrent wakes");
  const nextPoll = await db.prepare("SELECT next_poll FROM feed_poll").first("next_poll");
  assert.equal(nextPoll % 900, 0, "automatic polls remain aligned with the cron");
  await pollScheduledFeed();
  const feed = await until(async () => (await api("/api?mode=history")).history.slots.find((job) => job.name === "feed"));
  assert.equal(feed.status, "Completed", feed.fail_message);
  const sized = await until(async () => (await arr("history", { category: "movies" })).history.slots
    .find((job) => job.name === "sized"));
  assert.equal(sized.status, "Completed", sized.fail_message);
  assert.equal(sized.bytes, parts.get("<feed-sized>")[1].length);
  assert.equal(feed.path, `/media/incoming/media/films/feed-${feed.nzo_id}-1`);
  assert.equal(feed.storage, `${feed.path}/feed.txt`);
  assert.equal(feed.size, `${feed.bytes} B`);
  assert.equal(feed.script, "None");
  for (const [job, priority, post_processing] of [[feed, 2, 1], [sized, 1, 0]]) {
    assert.deepEqual(await db.prepare("SELECT priority, post_processing FROM jobs WHERE id = ?").bind(job.nzo_id).first(),
      { priority, post_processing });
  }
  assert.equal(rejectedFeedItems.length, 6);
  assert.deepEqual(calls.filter(([id]) => id === "<feed>"), [["<feed>", 1], ["<feed>", 0]]);
  await until(() => notifications.find(([, payload]) => payload.id === feed.nzo_id));
  const feedDelivery = notifications.find(([, payload]) => payload.id === feed.nzo_id);
  const feedEvent = assertSigned(feedDelivery, signingSecret);
  assert.equal(feedDelivery[0], `${feed.nzo_id}-finished`);
  assert.equal(feedEvent.event, "download.completed");
  assert.equal(feedEvent.name, "feed");
  assert.equal(feedEvent.category, "movies");
  assert.equal(feedEvent.output_prefix, `media/films/feed-${feed.nzo_id}-1`);
  assert.equal(feedEvent.output, feed.path);
  assert.equal(feedEvent.bytes, feed.bytes);
  assert.ok(feedEvent.duration_ms >= 0);
  assert.equal(feedEvent.failure, undefined);
  const rejectedItem = createHash("sha256").update("size-rejected").digest("base64url");
  await db.prepare("UPDATE feed_items SET retry_after = 1 WHERE item = ? AND retry_after > 0")
    .bind(rejectedItem).run();
  await db.prepare("UPDATE feed_poll SET next_poll = (CAST(unixepoch() / ?1 AS INTEGER) - 1) * CAST(?1 AS INTEGER)")
    .bind(settings.feed_poll_minutes * 60).run();
  await wakeBurst();
  await until(() => feedRequests.filter((path) => path === "/rss.xml").length === 3);
  const passwordJob = await add("Password list", ["zip-list"], 0);
  assert.equal((await finished(passwordJob)).status, "Completed");
  await until(() => notifications.find(([delivery]) => delivery === `${passwordJob}-tv-only`));
  assert.ok(notifications.every(([delivery]) => delivery !== `${feed.nzo_id}-tv-only` && !delivery.endsWith("-muted")));
  assert.equal((await api("/api?mode=history")).history.slots.filter((job) => job.name === "feed").length, 1);
  assert.deepEqual(feedRequests, ["/rss.xml", "/rss.xml", "/feed.nzb", "/sized.nzb", "/size-rejected.nzb", "/rss.xml"]);
  assert.equal(await db.prepare("SELECT retry_after FROM feed_items WHERE item = ?")
    .bind(rejectedItem).first("retry_after"), 0);

  const replayUrl = "https://index.example.net/replay.xml";
  const digest = (value) => createHash("sha256").update(value).digest("base64url");
  const replayKey = digest(replayUrl);
  const replayRow = db.prepare("INSERT INTO feed_items (feed, item, retry_after, outcome) VALUES (?, ?, ?, ?)");
  await db.batch(replayItems.map((id) => replayRow.bind(replayKey, digest(id), 0, null)));
  const replaySettings = structuredClone(settings);
  replaySettings.feeds = [{ name: "replay", url: replayUrl, category: "movies", priority: -2, filters: [{}] }];
  const takeFeedQueries = async () => (await coordinator.fetch("http://queue.internal/fixture-feed-queries")).json();
  await takeFeedQueries();
  await api("/api/settings", { method: "PUT", body: JSON.stringify(replaySettings) });
  await arr("rss_now", {});
  const replayQueries = [];
  await until(async () => {
    replayQueries.push(...await takeFeedQueries());
    return replayQueries.includes("prune");
  });
  assert.deepEqual(replayQueries, ["lookup", "prune"]);
  assert.deepEqual(replayDownloads, []);

  replayExtraItems = ["fresh", "soft", "retry", "manual", "future"];
  const future = Math.floor(Date.now() / 1000) + 3600;
  await db.batch([
    replayRow.bind(replayKey, digest("soft"), -1, "no_accept_rule"),
    replayRow.bind(replayKey, digest("retry"), future, "fetch_failed"),
    replayRow.bind(replayKey, digest("future"), future, "fetch_failed"),
  ]);
  await arr("rss_now", {});
  await until(() => resumeReplayFetch);
  let grabbed;
  try {
    await db.prepare("UPDATE feed_items SET retry_after = 1 WHERE feed = ? AND item = ?")
      .bind(replayKey, digest("retry")).run();
    grabbed = (await api("/api/feeds/grab", { method: "POST",
      body: JSON.stringify({ name: "replay", id: digest("manual") }) })).nzo_ids[0];
  } finally {
    resumeReplayFetch();
  }
  const mixedQueries = [];
  await until(async () => {
    mixedQueries.push(...await takeFeedQueries());
    return mixedQueries.includes("prune");
  });
  assert.deepEqual(mixedQueries, ["lookup", ...Array(5).fill("reservation"), "prune"]);
  assert.deepEqual(replayDownloads, ["fresh", "manual", "soft", "retry"]);
  const replayOutcome = db.prepare("SELECT retry_after, outcome FROM feed_items WHERE feed = ? AND item = ?");
  for (const [id, retry_after, outcome] of [
    ["fresh", 0, "queued"], ["soft", 0, "queued"], ["retry", 0, "queued"],
    ["manual", 0, "queued_manually"], ["future", future, "fetch_failed"],
  ]) {
    assert.deepEqual(await replayOutcome.bind(replayKey, digest(id)).first(), { retry_after, outcome });
  }
  const replayJobs = (await db.prepare(
    "SELECT id FROM jobs WHERE name IN ('RSS replay fresh', 'RSS replay soft', 'RSS replay retry')",
  ).all()).results;
  assert.equal(replayJobs.length, 3);
  await api(`/api?mode=queue&name=delete&value=${[grabbed, ...replayJobs.map(({ id }) => id)].join(",")}`);
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });

  const automation = structuredClone(await api("/api/settings"));
  automation.feeds.forEach((feed) => { feed.enabled = false; });
  automation.feeds.push({
    name: "episodes", url: "https://index.example.net/episodes.xml",
    alternate_urls: ["https://index.example.net/seasons.atom?token=alternate-fixture-token"],
    title_cleanup: "^\\[Mirror\\] +", fetch_duplicates: true, priority: -2,
    filters: [
      { episode: { season: 2, episode: 3, show: "Some Show" }, min_age_hours: 0, max_age_hours: 2, job_name: "Named episode" },
      { episode: { season: 5, episode: 4 }, min_age_hours: 0, max_age_hours: 2, job_name: "Global episode" },
    ],
  });
  automation.inbox = { prefix: "inbox/fixture/", minutes: 30, category: "movies" };
  automation.category_rules.movies.priority = -2;
  const inboxKey = "inbox/fixture/watched.nzb";
  const fillerKeys = Array.from({ length: 12 }, (_, i) => `inbox/fixture/ignored-${i}.txt`);
  await Promise.all(fillerKeys.map((name) => staging.put(name, "not a NZB")));
  const putInbox = async (key, body) => {
    const { version } = await staging.put(key, body);
    const digest = createHash("sha256").update(key).update("\0").update(version).digest();
    return "job-" + createHash("sha256").update("r2-inbox").update(digest)
      .digest().subarray(0, 16).toString("base64url");
  };
  const inboxId = await putInbox(inboxKey, index(["plain"]));
  const brokenKey = "inbox/fixture/malformed.nzb.gz";
  const brokenId = await putInbox(brokenKey, "not gzip");
  const invalidKey = "inbox/fixture/malformed.nzb";
  const invalidId = await putInbox(invalidKey, "<invalid>");
  const seenKeys = Array.from({ length: 9 }, (_, i) => `inbox/fixture/seen-${i}.nzb`);
  const seenIds = await Promise.all(seenKeys.map((key) => putInbox(key, index(["plain"]))));
  for (const [i, id] of seenIds.entries()) {
    await (i % 2 === 0
      ? db.prepare("INSERT INTO jobs (id, name, category, priority, bytes, state, phase, hidden) VALUES (?, 'Seen inbox item', 'movies', -2, 1, 'deleted', 'Deleted', 1)")
      : db.prepare("INSERT INTO inbox_ignored (id) VALUES (?)")).bind(id).run();
  }
  await db.prepare("UPDATE inbox_scan SET prefix = ?, next_scan = unixepoch() + 900").bind(automation.inbox.prefix).run();
  const utc = new Date(Date.now() - 2 * 60_000);
  const scheduleMinute = Math.floor(+utc / 60_000);
  await db.batch([
    db.prepare("UPDATE feed_poll SET next_poll = unixepoch() + 900"),
    db.prepare("UPDATE queue_control SET scheduled_minute = ?").bind(scheduleMinute),
  ]);
  automation.scheduled_actions = [{
    action: "poll_feeds", enabled: true,
    minute: utc.getUTCHours() * 60 + utc.getUTCMinutes(), days: [utc.getUTCDay()],
  }];
  await api("/api/settings", { method: "PUT", body: JSON.stringify(automation) });
  const savedAutomation = await api("/api/settings");
  assert.deepEqual(savedAutomation.feeds.at(-1).alternate_urls, [""]);
  await api("/api/settings", { method: "PUT", body: JSON.stringify(savedAutomation) });
  const feedAction = (action, body, method = "POST") => api(`/api/feeds/${action}`, {
    method, body: JSON.stringify({ name: "episodes", ...body }),
  });
  const advanced = await feedAction("preview");
  assert.deepEqual(advanced.entries.map(({ title, result }) => [title, result]), [
    ["Some.Show.S02E03", "accepted"], ["Other.Show.S02E04", "no_accept_rule"],
    ["Some.Show.S02E02", "no_accept_rule"], ["Some Show 3x01", "no_accept_rule"],
    ["Second feed S05E04", "accepted"],
  ]);
  assert.equal(advanced.unavailable_sources, 0);
  const manual = (await feedAction("grab", { id: advanced.entries[3].id })).nzo_ids[0];
  assert.equal((await db.prepare("SELECT state FROM jobs WHERE id = ?").bind(manual).first()).state, "paused");

  const episodesBefore = feedRequests.filter((path) => path === "/episodes.xml").length;
  if (episodesBefore !== 2) {
    console.error(`feed polled before the scheduled rewind: ${JSON.stringify({
      episodesBefore,
      jobs: (await db.prepare("SELECT name, state FROM jobs WHERE name IN ('Named episode','Global episode')").all()).results,
      feed_poll: await db.prepare("SELECT next_poll, unixepoch() AS now FROM feed_poll WHERE id = 1").first(),
      schedule: await db.prepare("SELECT scheduled_minute, schedule_revision_minute FROM queue_control WHERE id = 1").first(),
      rule_minute: scheduleMinute,
    })}`);
  }
  await db.prepare("UPDATE queue_control SET schedule_revision_minute = ?, scheduled_minute = ?")
    .bind(scheduleMinute, scheduleMinute - 1).run();
  await wakeBurst();
  const automatic = await until(async () => {
    const { results } = await db.prepare("SELECT id, name, state FROM jobs WHERE name IN ('Named episode','Global episode') ORDER BY name").all();
    return results.length === 2 &&
      feedRequests.filter((path) => path === "/episodes.xml").length > episodesBefore && results;
  });
  assert.deepEqual(automatic.map(({ name, state }) => [name, state]), [
    ["Global episode", "paused"], ["Named episode", "paused"],
  ]);
  assert.equal(feedRequests.filter((path) => path === "/episodes.xml").length, episodesBefore + 1,
    "one scheduled poll under concurrent wakes despite the probe's future deadline");
  const { entries: activity } = await until(async () => {
    const activity = await feedAction("activity");
    return activity.entries.length === 5 && activity;
  });
  assert.ok(activity.some(({ result }) => result === "queued_manually"));
  assert.ok(activity.some(({ result }) => result === "no_accept_rule"));
  await feedAction("activity", {}, "DELETE");
  assert.deepEqual((await feedAction("activity")).entries, []);
  const feedKey = createHash("sha256").update(automation.feeds.at(-1).url).digest("base64url");
  assert.deepEqual((await db.prepare("SELECT retry_after, outcome FROM feed_items WHERE feed = ?").bind(feedKey).all()).results, [
    { retry_after: 0, outcome: null }, { retry_after: 0, outcome: null }, { retry_after: 0, outcome: null },
  ]);

  assert.equal(await db.prepare("SELECT count(*) AS total FROM jobs WHERE name = 'watched'").first("total"), 0);
  savedAutomation.reject_duplicates = false;
  savedAutomation.scheduled_actions = [];
  await db.prepare("INSERT INTO jobs (id, name, category, priority, bytes, state, phase, hidden) VALUES (?, 'Failed inbox intake', 'movies', -2, 1, 'deleted', 'Intake failed', 1)")
    .bind(inboxId).run();
  await api("/api/settings", { method: "PUT", body: JSON.stringify(savedAutomation) });
  const inboxScanned = async (expectedLookups) => {
    await until(async () => (await db.prepare("SELECT next_scan FROM inbox_scan WHERE lease = 0 AND prefix = ?")
      .bind(savedAutomation.inbox.prefix).first("next_scan")) > Date.now() / 1000);
    await until(() => inboxLookups >= expectedLookups);
    assert.equal(inboxLookups, expectedLookups);
  };
  const scanInbox = async (expectedLookups) => {
    await api("/api/inbox/scan", { method: "POST" });
    await inboxScanned(expectedLookups);
  };
  const inboxRows = async () => (await db.prepare(
    "SELECT id, state, category FROM jobs WHERE name IN ('watched', 'malformed') ORDER BY sequence",
  ).all()).results;
  const pausedInbox = (id) => ({ id, state: "paused", category: "movies" });
  await scanInbox(1);
  assert.deepEqual(await inboxRows(), [pausedInbox(inboxId)]);
  const ignoredIds = async () => (await db.prepare("SELECT id FROM inbox_ignored ORDER BY id").all())
    .results.map(({ id }) => id);
  const expectedIgnored = [brokenId, invalidId, ...seenIds.filter((_, i) => i % 2 !== 0)].sort();
  assert.deepEqual(await ignoredIds(), expectedIgnored);

  await scanInbox(2);
  assert.deepEqual(await inboxRows(), [pausedInbox(inboxId)]);
  assert.deepEqual(await ignoredIds(), expectedIgnored);
  const watchedReplacement = await putInbox(inboxKey, index(["paused"]));
  const malformedReplacement = await putInbox(invalidKey, index(["cancelled"]));
  await scanInbox(3);
  assert.deepEqual(await inboxRows(), [inboxId, malformedReplacement, watchedReplacement].map(pausedInbox));
  assert.deepEqual(await ignoredIds(), expectedIgnored);
  assert.ok(await staging.head(inboxKey));

  const { cursor } = await staging.list({ prefix: savedAutomation.inbox.prefix, limit: 12 });
  assert.ok(cursor);
  await db.prepare("UPDATE inbox_scan SET cursor = ?").bind(cursor).run();
  savedAutomation.inbox.prefix = "inbox/changed/";
  const changedKey = `${savedAutomation.inbox.prefix}watched.nzb`;
  const changedId = await putInbox(changedKey, index(["plain"]));
  await api("/api/settings", { method: "PUT", body: JSON.stringify(savedAutomation) });
  await inboxScanned(4);
  assert.deepEqual(await inboxRows(), [inboxId, malformedReplacement, watchedReplacement, changedId].map(pausedInbox));
  await staging.delete([...fillerKeys, ...seenKeys, inboxKey, brokenKey, invalidKey, changedKey]);
  const intakeJobs = [manual, inboxId, malformedReplacement, watchedReplacement, changedId, ...automatic.map(({ id }) => id)];
  await api(`/api?mode=queue&name=delete&value=${intakeJobs.join(",")}`);
  await api("/api/settings", { method: "PUT", body: JSON.stringify({ ...settings, inbox: null }) });
  await until(async () => {
    const indexes = await Promise.all(intakeJobs.map((id) => staging.head(`_indexes/${id}.nzb`)));
    return indexes.every((index) => index === null);
  });

  // A finished job whose sealed settings cannot be read must not hold back the jobs behind it.
  const unreadable = `job-${randomBytes(16).toString("base64url")}`;
  await db.prepare("INSERT INTO jobs (id, name, category, priority, bytes, state, phase, hidden, cleanup, snapshot) VALUES (?, 'Unreadable settings', 'movies', 0, 1, 'failed', 'Failed', 1, 1, 'unreadable')")
    .bind(unreadable).run();
  const retry = await add("Retry", ["retry"], 0, "", { pp: "0" });
  const failed = await finished(retry);
  assert.equal(await db.prepare("SELECT cleanup FROM jobs WHERE id = ?").bind(unreadable).first("cleanup"), 0);
  assert.equal(failed.status, "Failed");
  assert.match(failed.fail_message, /missing or damaged/);
  assert.deepEqual((await staging.list()).objects, []);
  assert.ok(await bucket.head(`_indexes/${retry}.nzb`));
  const failureDelivery = await until(() => notifications.find(([delivery]) => delivery === `${retry}-failed`));
  const failedEvent = assertSigned(failureDelivery, signingSecret);
  assert.equal(failedEvent.event, "download.failed");
  assert.equal(failedEvent.failure, failed.fail_message);
  const assertFinish = async (attempt, { timestamp, duration_ms }) => {
    const { attempt: finishedAttempt, finished_ms, started_ms, wall_ms, stages } = await finishedReceipt(retry);
    assert.deepEqual([finishedAttempt, finished_ms, wall_ms], [attempt, Date.parse(timestamp), duration_ms]);
    assert.equal(finished_ms - started_ms, wall_ms);
    assert.deepEqual(Object.keys(stages).filter((stage) => !["ingest", "preflight", "fetch", "verify", "publish"].includes(stage)), []);
  };
  await assertFinish(0, failedEvent);
  await api(`/api?mode=retry&value=${retry}`);
  assert.equal((await finished(retry)).status, "Failed");
  const secondFailure = await until(() => notifications.find(([delivery]) => delivery === `${retry}-1-failed`));
  await assertFinish(1, assertSigned(secondFailure, signingSecret));
  retryArticleAvailable = true;
  await api(`/api?mode=restart&value=${retry}`);
  assert.equal((await finished(retry)).status, "Completed");
  const retryBytes = await db.prepare("SELECT benchmark_download_bytes FROM jobs WHERE id = ?").bind(retry).first();
  assert.equal(retryBytes.benchmark_download_bytes, empty.length);
  const retryDelivery = await until(() => notifications.find(([delivery]) => delivery === `${retry}-2-finished`));
  const completedEvent = assertSigned(retryDelivery, signingSecret);
  assert.equal(completedEvent.event, "download.completed");
  await assertFinish(2, completedEvent);
  assert.ok(notifications.every(([delivery]) => delivery !== `${retry}-finished`));
  assert.equal(await staging.head(`_indexes/${retry}.nzb`), null);
  assert.equal(await bucket.head(`_indexes/${retry}.nzb`), null);

  const expired = await add("Expired workflow", ["expired-article"], 0, "", {
    pp: "0", password: "expiry-fixture",
  });
  assert.equal((await finished(expired)).status, "Failed");
  assert.equal(await staging.head(`_indexes/${expired}.nzb`), null);
  assert.ok(await bucket.head(`_indexes/${expired}.nzb`));
  const retained = await db.prepare("SELECT sealed_password FROM jobs WHERE id = ?").bind(expired).first();
  assert.ok(retained.sealed_password);
  await db.prepare("UPDATE jobs SET attempt = 1000 WHERE id = ?").bind(expired).run();
  await api(`/api?mode=history&name=delete&value=${expired}`);
  const removed = await until(async () => {
    const row = await db.prepare("SELECT hidden, cleanup, sealed_password FROM jobs WHERE id = ?").bind(expired).first();
    return row.hidden === 1 && row.cleanup === 0 && row;
  });
  assert.equal(removed.sealed_password, null);
  assert.equal(await staging.head(`_indexes/${expired}.nzb`), null);
  assert.equal(await bucket.head(`_indexes/${expired}.nzb`), null);

  const requeued = await add("Retried in the second it failed", ["expired-article"], 0, "", { pp: "0" });
  assert.equal((await finished(requeued)).status, "Failed");
  const failedSecond = Math.floor((await finishedReceipt(requeued)).finished_ms / 1_000);
  const firstFinish = failedSecond * 1_000 + 345;
  await db.prepare("UPDATE job_stage_receipts SET last_ms = ? WHERE job_id = ? AND stage = 'finish'").bind(firstFinish, requeued).run();
  assert.equal((await finishedReceipt(requeued)).finished_ms, firstFinish);
  await api("/api?mode=pause");
  await api(`/api?mode=retry&value=${requeued}`);
  assert.equal((await api(`/api/receipts/${requeued}`)).finished_ms, null);
  await arr("queue", { name: "delete", value: requeued });
  await db.prepare("UPDATE jobs SET finished = ? WHERE id = ?").bind(failedSecond, requeued).run();
  const cancelledReceipt = await finishedReceipt(requeued);
  assert.deepEqual([cancelledReceipt.attempt, cancelledReceipt.state], [1, "deleted"]);
  assert.equal(cancelledReceipt.finished_ms, failedSecond * 1_000, "the first attempt's milliseconds are not this one's");
  await api("/api?mode=resume");
  const secondsOnly = `job-${randomBytes(16).toString("base64url")}`;
  await db.prepare(`INSERT INTO jobs (id, name, category, priority, bytes, state, phase, hidden, created, finished)
    VALUES (?1, 'Finished in seconds', 'tv', 0, 1, 'failed', 'Failed', 1, ?2 - 5, ?2)`).bind(secondsOnly, failedSecond).run();
  const { finished_ms: secondsFinish, wall_ms: secondsWall } = await finishedReceipt(secondsOnly);
  assert.deepEqual([secondsFinish, secondsWall], [failedSecond * 1_000, 5_000]);
  const listedFinishes = (await api("/api/receipts?limit=200")).receipts.map(({ finished_ms }) => finished_ms);
  assert.deepEqual(listedFinishes, listedFinishes.toSorted((a, b) => b - a));

  await assertDispatchWindow(db);
  console.log("Bandwidth schedules, feeds, inbox and notifications passed");
  return settings;
}

async function fixtureSettings() {
  await api("/api/settings", { method: "PUT", body: JSON.stringify(inputConfig) });
  return api("/api/settings");
}

async function archiveCatalogSmoke(db, bucket, staging, settings) {
  const saved = settings.output;
  settings.output = { ...saved, direct_unpack: true, deobfuscate: true };
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await save();
  const standalone = shard === "catalogs";
  const samples = standalone ? 7 : 1;
  const times = { legacy: [], static: [] };
  const digest = (body) => createHash("sha256").update(body).digest("hex");
  const modes = [...Array.from({ length: samples }, () => ["legacy", "static"]).flat(), "dynamic", "precedence", "retry", "cancel"];
  const published = {};
  for (const [sample, mode] of modes.entries()) {
    const dynamic = mode === "dynamic" || mode === "precedence";
    const members = Array.from({ length: 4 }, (_, i) => {
      const stem = `archive-${i}`;
      const member = dynamic && i === 0 ? `${"ab".repeat(12)}.txt` : "message.txt";
      const bytes = Buffer.from(`archive catalog fixture ${i}\n`);
      const article = `catalog-${sample}-${i}`;
      parts.set(`<${article}>`, [`${stem}.zip`, storedZip([[member, bytes]])]);
      return { article, path: `${stem}/${member}`, sha256: digest(bytes) };
    });
    const name = `Archive catalogs ${mode} ${sample}`;
    const id = await add(name, members.map(({ article }) => article), 0, "", { pp: "3" });
    const root = `tv/${name}-${id}-1/`;
    if (mode === "cancel") {
      try {
        await until(() => catalogCancel.waiting === 2);
        await arr("cancel_pp", { value: id }, { method: "POST" });
      } finally {
        catalogCancel.release.resolve();
      }
      await until(async () => {
        const job = await db.prepare("SELECT state, finished, cleanup, failure, output_prefix FROM jobs WHERE id = ?").bind(id).first();
        if (!job?.finished || job.cleanup) return false;
        assert.equal(job.state, "failed");
        assert.equal(job.failure, "Post-processing cancelled");
        assert.equal(job.output_prefix, null);
        return true;
      });
      assert.deepEqual((await bucket.list({ prefix: root })).objects, []);
      assert.deepEqual(catalogProofs.get(id).flatMap(({ writes }) => writes), []);
    } else {
      const result = await finished(id);
      assert.equal(result.status, "Completed", result.fail_message);
      const proofs = catalogProofs.get(id);
      const step = mode === "legacy" ? "check ZIP publication paths" : "check paths and extract to destination 0";
      const checks = proofs.filter(({ name }) => name === step);
      const objects = (await bucket.list({ prefix: root })).objects;
      const actual = await Promise.all(objects.map(async ({ key }) => ({
        path: key.slice(root.length), sha256: digest(Buffer.from(await (await bucket.get(key)).arrayBuffer())),
      })));
      assert.deepEqual(actual, members.map(({ path, sha256 }) => ({ path, sha256 })));
      assert.equal(result.stage_log.some(({ name }) => name === "Extracting archives"), dynamic);
      if (dynamic) {
        assert.equal(checks.length, 1);
        assert.equal(checks[0].prefix, null);
        assert.deepEqual(checks[0].writes, []);
        assert.equal(checks[0].reportedFailure, mode === "precedence");
      } else {
        const successful = checks.at(-1);
        assert.equal(successful.peak, mode === "legacy" ? 1 : 2);
        assert.equal(successful.pending, 0);
        assert.equal(successful.keys.length, 4);
        if (mode !== "legacy") assert.equal(successful.catalogsAtPublication, 4);
        const writes = proofs.filter(({ completed }) => completed).flatMap(({ writes }) => writes.map((key) => key.slice(root.length)));
        assert.deepEqual(writes, members.map(({ path }) => path));
        if (mode === "retry") {
          assert.deepEqual(checks.map(({ completed }) => completed), [false, false, true]);
          assert.ok(checks.every(({ prefix }) => prefix === root.slice(0, -1)));
          assert.deepEqual(checks[0].writes, [root + members[0].path]);
          assert.deepEqual(checks[1].writes, []);
        } else {
          assert.equal(checks.length, 1);
          assert.ok(successful.elapsedMs > 0);
          times[mode].push(successful.elapsedMs);
          published[mode] = writes.map((path) => actual.find((object) => object.path === path));
        }
      }
    }
    assert.deepEqual((await staging.list({ prefix: `_staging/${id}-` })).objects, []);
    catalogProofs.delete(id);
  }
  settings.output = saved;
  await save();
  assert.deepEqual(published.static, published.legacy);
  if (standalone) {
    const median = (rows) => rows.toSorted((a, b) => a - b)[Math.floor(rows.length / 2)];
    const reduction = 1 - median(times.static) / median(times.legacy);
    assert.ok(reduction >= 0.3, `Expected a 30% reduction in catalog-phase median, got ${reduction}`);
    console.log(JSON.stringify({ delayMs: catalogDelayMs, times, reduction, published: published.static, cases: [...new Set(modes)] }));
  }
}

async function signatureSmoke(bucket, settings) {
  const saved = settings.output;
  settings.output = {
    ...saved, deobfuscate: true, direct_unpack: false, collapse_folders: true, rename_ignore_extensions: ["keep"],
  };
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await save();
  const stems = Array.from({ length: 7 }, (_, index) => String(index + 1).repeat(24));
  const mp4 = Buffer.concat([Buffer.from([0, 0, 0, 16]), Buffer.from("ftyp"), Buffer.alloc(24, 0xa3)]);
  const media = [mkv, flac, mp4, flac, mkv, mp4, mkv, flac]
    .map((body, index) => Buffer.concat([body, Buffer.from([index])]));
  const extensions = ["mkv", "flac", "mp4", "flac", "mkv", "mp4", "mkv", "flac"];
  const opaqueNames = [`${stems[0]}.bin`, `${stems[0]}.raw`, ...stems.slice(1).map((stem) => `${stem}.bin`)];
  const ambiguous = [`${stems[0]}.srt`, Buffer.from("ambiguous")];
  const unique = [`${stems[1]}.en.srt`, Buffer.from("unique subtitle")];
  const ignored = ["e".repeat(24) + ".keep", mp4];
  const short = ["f".repeat(24) + ".bin", Buffer.from("fLaC")];
  const zip = storedZip([...opaqueNames.map((name, index) => [name, media[index]]), ambiguous, unique, ignored, short].reverse());
  const standalone = shard === "signatures";
  const expectedPeak = standalone && process.env.SIGNATURE_BASELINE === "1" ? 1 : 4;
  const samples = standalone ? Number(process.env.SIGNATURE_SAMPLES ?? 1) : 1;
  assert.ok(Number.isSafeInteger(samples) && samples > 0);
  const digest = (body) => createHash("sha256").update(body).digest("hex");
  const timings = [];
  let published;
  for (let sample = 0; sample <= samples; sample += 1) {
    const name = sample === samples ? signatureRetry : signatureRelease;
    const article = `signature-media-${sample}`;
    parts.set(`<${article}>`, ["signatures.zip", zip]);
    const id = await add(name, [article], 0, "", { pp: "3" });
    const result = await finished(id);
    assert.equal(result.status, "Completed", result.fail_message);
    const prefix = `tv/${name}-${id}-1/`;
    const objects = (await bucket.list({ prefix })).objects;
    const actual = Object.fromEntries(await Promise.all(objects.map(async ({ key }) => [
      key.slice(prefix.length), digest(Buffer.from(await (await bucket.get(key)).arrayBuffer())),
    ])));
    const part = (index) => `${name} - Part ${index + 1}`;
    const expected = Object.fromEntries(extensions.map((ext, index) => [`${part(index)}.${ext}`, digest(media[index])]));
    Object.assign(expected, {
      [ambiguous[0]]: digest(ambiguous[1]), [`${part(2)}.en.srt`]: digest(unique[1]),
      [ignored[0]]: digest(ignored[1]), [short[0]]: digest(short[1]),
    });
    assert.deepEqual(actual, expected);
    const attempts = signatureReads.get(id);
    assert.deepEqual(attempts.map(({ injectedFailure, completed }) => [injectedFailure, completed]),
      name === signatureRetry ? [[true, false], [false, true]] : [[false, true]]);
    const { count, peak, elapsedMs, gets, puts, pending } = attempts.at(-1);
    assert.equal(count, 8, "one signature range read per eligible media member");
    assert.equal(pending, 0);
    assert.equal(peak, expectedPeak);
    if (expectedPeak !== 1) {
      const receipt = await api(`/api/receipts/${id}`);
      assert.equal(receipt.stages.publish.steps, attempts.length + 1, "preparation and archive publication only");
    }
    if (name === signatureRelease) {
      timings.push({ elapsedMs, count, peak, gets, puts });
      published = actual;
    }
    signatureReads.delete(id);
  }
  settings.output = saved;
  await save();
  if (standalone) console.log(JSON.stringify({ delayMs: signatureDelayMs, timings, published, failureRetry: "passed" }));
}

async function sfvManifestSmoke(bucket, staging, settings) {
  const saved = settings.output;
  settings.output = { ...saved, collision: "suffix" };
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await save();
  const standalone = shard === "sfv";
  const expectedPeak = standalone && process.env.SFV_BASELINE === "1" ? 1 : 2;
  const samples = standalone ? 7 : 1;
  const upper = Buffer.from("first case-sensitive file");
  const lower = Buffer.from("second case-sensitive file");
  const crc = (bytes) => crc32(bytes).toString(16).padStart(8, "0");
  const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");
  const timings = [];
  const verdicts = {};
  let published;
  const modes = [...Array(samples).fill("match"), "conflict", "badcase", "retry"];
  for (const [sample, mode] of modes.entries()) {
    const name = `SFV manifests ${mode} ${sample}`;
    const lines = [
      `Case.txt ${crc(upper)}\n`,
      mode === "conflict" ? `Case.txt ${crc(lower)}\n` : `case.txt ${mode === "badcase" ? crc(upper) : crc(lower)}\n`,
      "CASE.TXT 00000000\n",
      `Case.txt ${crc(upper)}\n`,
    ];
    const manifests = lines.map((line, index) => [
      `${index + 1}.${index === 0 ? "SFV" : "sfv"}`,
      Buffer.from(`${line};${" ".repeat(manifestSizes[index] - line.length - 2)}\n`),
    ]);
    const files = [["Case.txt", upper], ["case.txt", lower], ...manifests];
    const ids = files.map((file, index) => {
      const article = `sfv-manifest-${sample}-${index}`;
      parts.set(`<${article}>`, file);
      return article;
    });
    const id = await add(name, ids.reverse(), 0, "", { pp: "1" });
    const result = await finished(id);
    const prefix = `tv/${name}-${id}-1/`;
    const objects = (await bucket.list({ prefix })).objects;
    const attempts = sfvManifestReads.get(id);
    if (mode === "conflict" || mode === "badcase") {
      assert.equal(result.status, "Failed");
      assert.equal(result.fail_message, mode === "conflict" ? "Pipeline step failed" : "SFV checksum mismatch");
      assert.deepEqual(objects, []);
      assert.ok(attempts.every(({ completed, heads }) => !completed && heads === Number(mode === "badcase") * 2));
    } else {
      assert.equal(result.status, "Completed", result.fail_message);
      assert.deepEqual(attempts.map(({ injectedFailure, completed }) => [injectedFailure, completed]),
        mode === "retry" ? [[true, false], [false, true]] : [[false, true]]);
      const { manifests: reads, peak, elapsedMs, gets, heads, pending } = attempts.at(-1);
      assert.deepEqual(reads.toSorted(), [0, 1, 2, 3]);
      assert.equal(peak, expectedPeak);
      assert.ok(elapsedMs >= manifestDelayMs);
      assert.equal(pending, 0);
      assert.equal(gets, files.length + manifests.length, "one probe per file and one full read per manifest");
      assert.equal(heads, 2, "both exact case spellings must be checked");
      const actual = Object.fromEntries(await Promise.all(objects.map(async ({ key }) => [
        key.slice(prefix.length), digest(Buffer.from(await (await bucket.get(key)).arrayBuffer())),
      ])));
      assert.deepEqual(actual, Object.fromEntries([
        ["Case.txt", upper], ["case (2).txt", lower], ...manifests,
      ].map(([path, bytes]) => [path, digest(bytes)])));
      if (mode === "match") {
        timings.push({ elapsedMs, peak, gets, heads });
        published = actual;
      } else {
        assert.deepEqual(actual, published);
      }
    }
    assert.deepEqual((await staging.list({ prefix: `_staging/${id}-` })).objects, []);
    verdicts[mode] = { status: result.status, failure: result.fail_message, attempts: attempts.length };
    sfvManifestReads.delete(id);
  }
  settings.output = saved;
  await save();
  if (standalone) console.log(JSON.stringify({ delayMs: manifestDelayMs, timings, published, verdicts }));
}

// Adds a job that must complete, and compares the files that it publishes. Its ID goes into `jobs`.
function publisher(bucket, staging, jobs = []) {
  const digest = (body) => createHash("sha256").update(body).digest("hex");
  return async (name, articles, expected, fields = {}, notice) => {
    const nzb = Array.isArray(articles) ? index(articles) : articles;
    const id = await addIndex(name, nzb, 0, { pp: "1", ...fields });
    jobs.push(id);
    const result = await finished(id);
    assert.equal(result.status, "Completed", `${name}: ${result.fail_message}`);
    if (notice) assert.ok(result.stage_log.some((stage) => stage.actions.includes("notice") && stage.name === notice), name);
    const prefix = `tv/${name}-${id}-1/`;
    const { objects } = await bucket.list({ prefix });
    const actual = Object.fromEntries(await Promise.all(objects.map(async ({ key }) => [
      key.slice(prefix.length).replace(id, "job"), digest(Buffer.from(await (await bucket.get(key)).arrayBuffer())),
    ])));
    assert.deepEqual(actual, Object.fromEntries(expected.map(([path, body]) => [path, digest(body)])));
    assert.deepEqual((await staging.list({ prefix: `_staging/${id}-` })).objects, []);
    return actual;
  };
}

// A PAR2 file that cannot be read, and an archive with a password in an article without a checksum.
const unreadablePar2 = ["swap.par2", Buffer.alloc(504)];
function uncheckedEncrypted() {
  const [name, body] = parts.get("<zip>");
  parts.set("<parity-blank-index>", unreadablePar2);
  parts.set("<parity-unchecked-encrypted>", [name, body, 0, body.length, undefined, false]);
}

async function parityNameSmoke(bucket, staging, settings) {
  const saved = settings.output;
  settings.output = { ...saved, download_all_parity: true, direct_unpack: false, quick_verify: true };
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await save();
  const jobs = [];
  const published = publisher(bucket, staging, jobs);

  const files = Array.from({ length: shard === "parity-names" ? 128 : 8 }, (_, position) => {
    const body = Buffer.alloc(20_000, 0x61);
    body.writeUInt32LE(position);
    return [`payload-${String(position).padStart(3, "0")}.bin`, body];
  });
  const articles = files.map(([, body], position) => {
    const article = `parity-name-${position}`;
    parts.set(`<${article}>`, [`masked-${String(files.length - position).padStart(3, "0")}.bin`, body]);
    return article;
  });
  parts.set("<parity-names-index>", ["names.par2", par2Index(files)]);
  const headsBefore = stagedHeads.length;
  const wide = await published("PAR2 digest names", [...articles, "parity-names-index"], files);
  const singlePutHeads = stagedHeads.slice(headsBefore).filter((key) => key.startsWith(`_staging/${jobs.at(-1)}-d`));
  assert.deepEqual(singlePutHeads, [], `${articles.length + 1} single-part downloads need no HEAD`);
  console.log(`Committed ${articles.length + 1} single-part downloads with 0 staged-object HEADs`);

  const identical = Buffer.from("ambiguous bytes!");
  parts.set("<parity-ambiguous-input>", ["opaque.bin", identical]);
  parts.set("<parity-ambiguous-index>", ["ambiguous.par2", await read(root, "tests/fixtures/ambiguous-names.par2")]);
  const ambiguous = await published("PAR2 ambiguous names", ["parity-ambiguous-input", "parity-ambiguous-index"],
    [["left.bin", identical], ["right.bin", identical], ["opaque.bin", identical]]);

  const copy = ["film-copy-21.bin", film];
  const copyIndex = par2Index([copy]);
  assert.ok(Buffer.compare(copyIndex.subarray(32, 48), parts.get("<swap-par2>")[1].subarray(32, 48)) > 0);
  parts.set("<parity-repaired-index>", ["copy.par2", copyIndex]);
  const repaired = await published("PAR2 repaired name", ["corrupt-copy", "swap-par2", "swap-recovery", "parity-repaired-index"],
    [["film.bin", film], copy, parts.get("<corrupt-copy>")]);
  const headless = Buffer.from(parts.get("<swap-recovery>")[1]).fill(0, 0, 64);
  parts.set("<parity-headless-recovery>", ["swap.vol0+2.par2", headless]);
  const rejoined = await published("PAR2 volume without a set ID", ["spoiled-film", "swap-par2", "parity-headless-recovery"],
    [["film.bin", film], parts.get("<parity-headless-recovery>")]);
  settings.output.download_all_parity = false;
  await save();
  // Every article of these has a checksum, so they arrived as they were posted. A file that is not made
  // of PAR2 packets is published too, whatever its name.
  const blank = unreadablePar2;
  uncheckedEncrypted();
  const separate = await published("PAR2 damaged index beside another set",
    ["spoiled-film", "parity-blank-index", "swap-recovery", "shared-a-par2", "shared-a"],
    [["film.bin", film], ["a.bin", sharedBytes], blank]);
  parts.set("<parity-damaged-film>", ["film.bin", corruptCopy]);
  parts.set("<parity-shared-name>", ["swap.par2", parts.get("<shared-a-par2>")[1]]);
  const shared = await published("PAR2 damaged index with another set's name",
    ["spoiled-film", "parity-blank-index", "swap-recovery", "parity-shared-name", "shared-a"],
    [["film.bin", film], ["a.bin", sharedBytes], blank]);
  const halves = (article, [name, body]) => [body.subarray(0, 256), body.subarray(256)].map((half, position) => {
    parts.set(`<${article}-${position}>`, [name, half, position * 256, body.length]);
    return `${article}-${position}`;
  });
  const filmVolume = halves("parity-film-volume", parts.get("<swap-recovery>"));
  const sharedVolume = halves("parity-shared-volume", ["swap.vol2+2.par2", parts.get("<shared-a-par2>")[1]]);
  const note = ["note.txt", Buffer.from("a file that no PAR2 set describes")];
  parts.set("<parity-note>", note);
  parts.set("<parity-film>", ["film.bin", film]);
  for (const [volume, ...more] of [[filmVolume], ["parity-headless-recovery", parts.get("<parity-headless-recovery>")]]) {
    await published("PAR2 shared name without an index",
      ["parity-damaged-film", sharedVolume, volume, "parity-shared-name", "shared-a"],
      [["film.bin", film], ["a.bin", sharedBytes], ["d0", corruptCopy], ...more]);
  }
  await published("PAR2 set beside another file", ["parity-film", "swap-par2", filmVolume, "parity-note"],
    [["film.bin", film], note]);
  const recentVolume = halves("parity-recent-volume", ["swap.vol2+2.par2", parts.get("<swap-recovery>")[1]]);
  const day = 86_400;
  const boundary = Math.floor(Date.now() / 1000) - 30 * day;
  postedAt.set(recentVolume[0], boundary + 3_600).set(filmVolume[0], boundary - 3_600);
  const { reject_duplicates } = settings;
  const { policy } = settings.servers[1];
  settings.reject_duplicates = false;
  settings.servers[1].policy = { ...policy, retention_days: 30 };
  await save();
  for (const volumes of [[filmVolume, recentVolume], [recentVolume, filmVolume]]) {
    const start = calls.length;
    await published("PAR2 volumes on both sides of a retention limit", ["parity-film", "swap-par2", ...volumes, "parity-note"],
      [["film.bin", film], note]);
    const reads = calls.slice(start).filter(([id]) => volumes.flat().includes(id.slice(1, -1))).toSorted();
    assert.deepEqual(reads, [...filmVolume.map((id) => [`<${id}>`, 0]), ...recentVolume.map((id) => [`<${id}>`, 1])],
      "each volume is read once, from the first provider that still has posts of its age");
  }
  postedAt.set(filmVolume[0], Math.floor(Date.now() / 1000) - 30 * day + 3);
  const slowStart = calls.length;
  slowRetention = true;
  await published("PAR2 volume that passes a retention limit during a request", ["parity-film", "swap-par2", filmVolume, recentVolume, "parity-note"], [["film.bin", film], note]);
  slowRetention = false;
  assert.ok(calls.slice(slowStart).some(([id, provider]) => id === `<${recentVolume[0]}>` && provider === 1),
    "a newer volume keeps its provider when an older one passes the limit");
  settings.reject_duplicates = reject_duplicates;
  settings.servers[1].policy = policy;
  postedAt.clear();
  await save();
  parts.set("<parity-note-sfv>", ["note.sfv", Buffer.from(`note.txt ${crc32(note[1]).toString(16).padStart(8, "0")}\n`)]);
  subjects.set("parity-lost", "lost.par2").set("parity-lost-volume", "swap.vol2+2.par2");
  parts.set("<parity-unrelated-sfv>", ["other.sfv", Buffer.from("absent.bin 12345678\n")]);
  // Posted with these bytes, as the checksums of its articles show. PAR2 data can describe another version.
  const altered = ["a.bin", Buffer.from(sharedBytes).fill(0, 0, 16)];
  parts.set("<parity-altered-other>", altered);
  // The same files in an article without a checksum, so they can be damaged.
  const unchecked = ([name, body]) => [name, body, 0, body.length, undefined, false];
  parts.set("<parity-damaged-other>", unchecked(altered));
  parts.set("<parity-unchecked-film>", unchecked(parts.get("<parity-damaged-film>")));
  parts.set("<parity-unchecked-note>", unchecked(note));
  parts.set("<parity-unchecked-sfv>", unchecked(parts.get("<parity-unrelated-sfv>")));
  // PAR2 repairs the film from it. This copy differs where an article matched its checksum, so it is kept.
  parts.set("<parity-mixed-film-0>", ["film.bin", corruptCopy.subarray(0, 256), 0, film.length, undefined, false]);
  parts.set("<parity-mixed-film-1>", ["film.bin", corruptCopy.subarray(256), 256, film.length]);
  parts.set("<parity-silent-volume>", ["swap.vol2+2.par2", Buffer.alloc(parts.get("<shared-a-par2>")[1].length)]);
  for (const [name, articles] of [
    ["PAR2 lost volume of another set with its name", ["spoiled-film", "swap-par2", "swap-recovery", "parity-lost-volume", "parity-damaged-other"]],
    ["PAR2 unreadable volume of another set with its name", ["spoiled-film", "swap-par2", "swap-recovery", "parity-silent-volume", "parity-damaged-other"]],
    ["PAR2 lost volume beside another file", ["spoiled-film", "swap-par2", "swap-recovery", "parity-lost-volume", "parity-unchecked-note"]],
    ["PAR2 unreadable beside a list of unrelated files", ["parity-blank-index", "parity-unchecked-sfv", "shared-a-par2", "shared-a"]],
    ["PAR2 without a readable index", ["parity-unchecked-film", "parity-blank-index"]],
    // The unreadable file may describe the download that is not the film.
    ["PAR2 without a readable index beside a repaired film",
      [["parity-mixed-film-0", "parity-mixed-film-1"], "parity-blank-index", "swap-recovery", "parity-shared-name", "shared-a"]],
    ["PAR2 never arrived", ["parity-unchecked-film", "parity-lost"]],
    ["PAR2 of one set unreadable", ["parity-unchecked-film", "parity-blank-index", "shared-a-par2", "shared-a"]],
  ]) {
    const id = await add(name, articles, 0, "", { pp: "1" });
    const result = await finished(id);
    assert.equal(result.status, "Failed", name);
    assert.match(result.fail_message, /without usable recovery data/, name);
    assert.deepEqual((await bucket.list({ prefix: `tv/${name}-${id}` })).objects, [], name);
  }
  const missingVolume = ["spoiled-film", "swap-par2", "swap-recovery", "parity-lost-volume"];
  const notice = "swap.vol2+2.par2 could not be checked.";
  await published("PAR2 lost volume and no other file", missingVolume, [["film.bin", film]], {}, notice);
  await published("PAR2 lost volume beside a file with an SFV", [...missingVolume, "parity-note", "parity-note-sfv"],
    [["film.bin", film], note, parts.get("<parity-note-sfv>")], {}, notice);
  // The checksums of its articles prove a file that no readable set covers.
  const posted = ["film.bin", corruptCopy];
  const [silent, unreadable] = [parts.get("<parity-silent-volume>"), "swap.par2 could not be checked."];
  for (const [name, articles, expected, message] of [
    ["PAR2 lost volume beside a checked file", [...missingVolume, "parity-note"], [["film.bin", film], note], notice],
    ["PAR2 lost volume beside another version of a file", [...missingVolume, "parity-altered-other"], [["film.bin", film], altered], notice],
    ["PAR2 unreadable volume beside another version of a file",
      ["spoiled-film", "swap-par2", "swap-recovery", "parity-silent-volume", "parity-altered-other"], [["film.bin", film], altered, silent], notice],
    ["PAR2 unreadable beside a checked list", ["parity-blank-index", "parity-unrelated-sfv", "shared-a-par2", "shared-a"],
      [["a.bin", sharedBytes], parts.get("<parity-unrelated-sfv>"), blank], unreadable],
    ["PAR2 never arrived for a checked file", ["parity-damaged-film", "parity-lost"], [posted], "lost.par2 could not be checked."],
    ["PAR2 without a readable index for a checked file", ["parity-damaged-film", "parity-blank-index"], [posted, blank], unreadable],
    ["PAR2 without a readable index beside a repaired film and its checked copy",
      ["parity-damaged-film", "parity-blank-index", "swap-recovery", "parity-shared-name", "shared-a"],
      [["film.bin", film], ["a.bin", sharedBytes], ["d0", corruptCopy], blank], unreadable],
    ["PAR2 of one set unreadable for a checked file", ["parity-damaged-film", "parity-blank-index", "shared-a-par2", "shared-a"],
      [posted, ["a.bin", sharedBytes], blank], unreadable],
  ]) await published(name, articles, expected, {}, message);
  settings.output.download_all_parity = true;
  await save();
  parts.set("<parity-film-sfv>", ["film.sfv", Buffer.from(`film.bin ${crc32(film).toString(16).padStart(8, "0")}\n`)]);
  const zip = ["film.zip", storedZip([["film.bin", film]])];
  parts.set("<parity-film-zip>", zip);
  await published("SFV beside an unreadable PAR2", ["parity-film", "parity-film-sfv", "parity-blank-index"],
    [["film.bin", film], parts.get("<parity-film-sfv>"), blank]);
  await published("SFV beside one unreadable PAR2 set",
    ["parity-film", "parity-film-sfv", "parity-blank-index", "shared-a-par2", "shared-a"],
    [["film.bin", film], parts.get("<parity-film-sfv>"), ["a.bin", sharedBytes], blank]);
  await published("ZIP beside an unreadable PAR2", ["parity-film-zip", "parity-blank-index"], [zip, blank]);
  const { passwords } = settings;
  const encrypted = parts.get("<zip>");
  parts.set("<parity-encrypted>", encrypted);
  settings.passwords = [];
  settings.reject_duplicates = false;
  settings.output.password_action = "keep_archive";
  await save();
  await published("Encrypted ZIP without PAR2 or its password", ["parity-encrypted"], [encrypted]);
  await published("Encrypted ZIP with its password beside an unreadable PAR2", ["parity-encrypted", "parity-blank-index"],
    [encrypted, blank], { password: "fixture-pass" });
  for (const [level, action] of [["1", "keep_archive"], ["1", "fail"], ["2", "keep_archive"], ["3", "keep_archive"]]) {
    settings.output.password_action = action;
    await save();
    const name = `Encrypted ZIP beside an unreadable PAR2 ${level} ${action}`;
    // The checksums of its articles prove the archive, so it is kept like one without PAR2.
    await published(`${name} checked`, ["parity-encrypted", "parity-blank-index"], [encrypted, blank], { pp: level }, unreadable);
    const id = await add(name, ["parity-unchecked-encrypted", "parity-blank-index"], 0, "", { pp: level });
    const result = await finished(id);
    assert.equal(result.status, "Failed", name);
    assert.match(result.fail_message, /password/, name);
    assert.deepEqual((await bucket.list({ prefix: `tv/${name}-${id}` })).objects, [], name);
  }
  Object.assign(settings, { passwords, reject_duplicates });
  const archiveAliasIds = queueAliasIds.map((article) => {
    const id = `parity-name-${article}`;
    parts.set(`<${id}>`, parts.get(`<${article}>`));
    return id;
  });
  const aliases = await published("PAR2 aliased names", archiveAliasIds,
    [["a2.bin", aliasX], ["b2.bin", aliasX], ["c2.bin", aliasY], ["obfuscated.bin", aliasY]]);

  settings.output = saved;
  await save();
  if (shard === "parity-names") console.log(JSON.stringify({ wide, ambiguous, repaired, rejoined, separate, shared, aliases }));
}

// Runs the cases of `smoke` with recovery volumes fetched when they are `needed`, or `all` of them at once.
async function parityModeSmoke(smoke, mode, bucket, staging, settings, more = {}) {
  const { output, reject_duplicates } = settings;
  Object.assign(settings, {
    output: { ...output, download_all_parity: mode === "all", direct_unpack: false, quick_verify: true, password_action: "keep_archive" },
  }, more);
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await save();
  await smoke(bucket, publisher(bucket, staging), mode);
  Object.assign(settings, { output, reject_duplicates });
  await save();
}

// A PAR2 file whose Main packets are all damaged.
const withoutMain = (body) => {
  const copy = Buffer.from(body);
  for (let at = 0; (at = copy.indexOf("PAR 2.0\0Main", at, "latin1")) >= 0;) copy.fill(0, at, at + 16);
  return copy;
};

// The first packet of a type in a PAR2 file.
const firstPacket = (body, type) => {
  const at = body.indexOf(`PAR 2.0\0${type}`, 0, "latin1") - 48;
  return body.subarray(at, at + Number(body.readBigUInt64LE(at + 8)));
};

// Every kind of damage to the recovery volume of a one-block set. Its slice is a copy of `file`, which
// holds PAR2 packets. `volume` starts with the slice.
function damagedCopies(file, volume) {
  const slice = Number(volume.readBigUInt64LE(8));
  const packets = [];
  for (let at = 0; (at = file.indexOf("PAR2\0PKT", at, "latin1")) >= 0; at += Number(file.readBigUInt64LE(at + 8))) packets.push(at);
  const last = packets.at(-1);
  const cuts = {
    "in the header": 32, "after the header": 64, "before the copy": 68,
    ...Object.fromEntries(packets.map((at, number) => [`before copied packet ${number}`, 68 + at])),
    "after the last copied packet": 68 + last + Number(file.readBigUInt64LE(last + 8)),
    "before the last byte of the copy": 68 + file.length - 1, "after the copy": 68 + file.length,
    "one byte into the padding": 68 + file.length + 1, "in the padding": slice - 14, "before the last byte of the slice": slice - 1,
    "after the slice": slice, "in the next header": slice + 32,
    "after the next packet": slice + Number(volume.readBigUInt64LE(slice + 8)), "before the last byte": volume.length - 1,
  };
  const flips = { magic: 0, length: 8, checksum: 16, "set ID": 32, type: 48, exponent: 64, "first copied byte": 68,
    "copied packet": 68 + packets[0] + 70, padding: 4150, "next packet": slice + 20 };
  // The copied Main packet is whole from here on, but the volume does not end where a packet ends.
  const shows = 68 + last + Number(file.readBigUInt64LE(last + 8));
  const whole = [cuts["after the slice"], cuts["after the next packet"]];
  return [["intact", volume, {}],
    ...Object.entries(cuts).map(([place, end]) => [`cut ${place}`, volume.subarray(0, end),
      { framed: whole.includes(end), shows: end >= shows && !whole.includes(end) }]),
    ...Object.entries(flips).map(([place, at]) => {
      const copy = Buffer.from(volume);
      copy[at] ^= 1;
      return [`flipped ${place}`, copy, { headless: ["magic", "length"].includes(place) }];
    })];
}

// PAR2 files whose first set describes only `first`. The other sets are read for files that are missing.
// Each row has the PAR2 file and the files beside it.
function furtherSets(first, extra) {
  const own = par2Index([first]);
  const stale = (name) => [name, Buffer.from("what another version of the file held")];
  const join = (...bodies) => Buffer.concat(bodies);
  const recovery = (files) => par2Index(files, 4096, true);
  const many = Array.from({ length: 30 }, (_, number) => par2Index([extra], 4 * (number + 1)));
  return {
    "overlap": [join(own, par2Index([first, extra])), [first, extra]],
    "overlap, larger set first": [join(par2Index([first, extra]), own), [first, extra]],
    "overlap, file missing": [join(own, recovery([first, extra])), [first]],
    "other content of the first file": [join(own, par2Index([stale(first[0]), extra])), [first, extra]],
    "other content of the second file": [join(own, par2Index([stale(extra[0])])), [first, extra]],
    "file description only": [join(own, firstPacket(par2Index([extra]), "FileDesc")), [first, extra]],
    "thirty sets": [join(own, ...many), [first, extra]],
    "name with a folder": [join(own, par2Index([[`sub/${extra[0]}`, extra[1]]])), [first, [`sub/${extra[0]}`, extra[1]]]],
    "PAR2 name": [join(own, par2Index([["old.par2", extra[1]]])), [first, extra]],
  };
}

function conflictingFurtherSet(first, extra) {
  const index = par2Index([extra]);
  const desc = Buffer.from(firstPacket(index, "FileDesc"));
  desc[64 + 16] ^= 1;
  createHash("md5").update(desc.subarray(32)).digest().copy(desc, 16);
  return Buffer.concat([par2Index([first]), index, desc]);
}

// The first header of a volume can name another set. Its other packets show what it describes.
async function misplacedVolumeSmoke(bucket, published, mode) {
  const extra = ["extra.bin", Buffer.from("bytes that only a PAR2 set can rebuild")];
  const zip = ["movie.zip", storedZip([["inside.txt", Buffer.from("stored in the archive")]])];
  const own = parts.get("<shared-a-par2>")[1];
  const files = { "misplaced-a": ["a.bin", sharedBytes], "misplaced-a-par2": ["a.par2", own], "misplaced-zip": zip };
  for (const [id, file] of Object.entries(files)) parts.set(`<${id}>`, file);
  const headers = {
    intact: (body) => body,
    zeroed: (body) => Buffer.from(body).fill(0, 0, 64),
    "other set": (body) => { const copy = Buffer.from(body); own.copy(copy, 32, 32, 48); return copy; },
  };
  const verdicts = {};
  const check = async (label, articles, expected, fields = {}) => {
    try {
      if (Array.isArray(expected)) {
        await published(`Misplaced PAR2 ${mode} ${label}`, articles, expected, fields);
      } else {
        const name = `Misplaced PAR2 ${mode} ${label}`;
        const id = await add(name, articles, 0, "", { pp: "1" });
        const result = await finished(id);
        assert.equal(result.status, "Failed", name);
        if (expected !== "fails") assert.match(result.fail_message, expected ?? /without usable recovery data/);
        assert.deepEqual((await bucket.list({ prefix: `tv/${name}-${id}` })).objects, []);
      }
      verdicts[label] = "ok";
    } catch (error) {
      verdicts[label] = error.message;
    }
  };
  for (const [header, damage] of Object.entries(headers)) {
    for (const [beside, archive] of [["", []], [" beside a ZIP", [zip]]]) {
      const described = [...archive, extra];
      const index = par2Index(described);
      const name = archive.length ? "movie" : "extra";
      const volume = damage(Buffer.concat([index, par2Index(described, 4096, true)]));
      const kept = header === "intact" ? [] : [volume];
      parts.set("<misplaced-volume>", [`${name}.par2`, volume]);
      parts.set("<misplaced-index>", [`${name}.par2`, index]);
      parts.set("<misplaced-recovery>", [`${name}.vol0+1.par2`, volume]);
      const posted = ["misplaced-a", ...archive.map(() => "misplaced-zip")];
      const whole = [["a.bin", sharedBytes], ...described];
      const stray = kept.map((body) => [`${name}.par2`, body]);
      await check(`${header}${beside}`, [...posted, "misplaced-a-par2", "misplaced-volume"], [...whole, ...stray]);
      await check(`${header}${beside}, volume first`, ["misplaced-volume", ...posted, "misplaced-a-par2"], [...whole, ...stray]);
      await check(`${header}${beside}, own index`, [...posted, "misplaced-a-par2", "misplaced-index", "misplaced-recovery"],
        [...whole, ...kept.map((body) => [`${name}.vol0+1.par2`, body])]);
      if (archive.length) {
        await check(`${header}${beside}, unpacked`, [...posted, "misplaced-a-par2", "misplaced-volume"],
          [["a.bin", sharedBytes], ["movie/inside.txt", Buffer.from("stored in the archive")], extra, ...stray], { pp: "3" });
      }
    }
  }
  const both = ["both.par2", Buffer.concat([own, par2Index([extra]), par2Index([extra], 4096, true)])];
  parts.set("<misplaced-both>", both);
  await check("two sets in one file", ["misplaced-a", "misplaced-both"], [["a.bin", sharedBytes], extra, both]);
  const disagree = ["disagree.par2", Buffer.concat([own, par2Index([["a.bin", extra[1]]])])];
  parts.set("<misplaced-disagree>", disagree);
  await check("two sets that name different files the same", ["misplaced-a", "misplaced-disagree"], [["a.bin", sharedBytes], disagree]);
  // A recovery slice can be in a volume that describes only files of another set.
  const mixed = [firstPacket(par2Index([extra], 4096, true), "RecvSlic"), firstPacket(own, "FileDesc")];
  parts.set("<mixed-index>", ["extra.par2", par2Index([extra])]);
  for (const [order, packets] of [["first", mixed], ["last", mixed.toReversed()]]) {
    const combined = ["combined.par2", Buffer.concat(packets)];
    parts.set("<mixed-volume>", combined);
    await check(`slice ${order} in a volume of another set`, ["misplaced-a", "mixed-index", "mixed-volume", "misplaced-a-par2"],
      [["a.bin", sharedBytes], extra, combined]);
  }
  for (const [label, [body, posted]] of Object.entries(furtherSets(["a.bin", sharedBytes], extra))) {
    if (label === "name with a folder") continue;
    const volume = ["further.par2", body];
    const articles = [...posted, volume].map((file, number) => {
      parts.set(`<further-${number}>`, file);
      return `further-${number}`;
    });
    const whole = [...posted, ...(label.endsWith("file missing") ? [extra] : []), volume];
    await check(`further set, ${label}`, articles, whole);
  }
  {
    const a = ["a.bin", sharedBytes];
    const refused = ["refused.par2", conflictingFurtherSet(a, extra)];
    parts.set("<refused-par2>", refused);
    parts.set("<refused-extra>", extra);
    await check("refused further set, file missing", ["misplaced-a", "refused-par2"], "fails");
    await check("refused further set, file present", ["misplaced-a", "refused-extra", "refused-par2"], [a, extra, refused]);
    const subSame = ["sub-same.par2", Buffer.concat([own, par2Index([["sub/a.bin", sharedBytes]])])];
    parts.set("<sub-same-par2>", subSame);
    await check("unused set, unpublishable path, same content", ["misplaced-a", "sub-same-par2"], [a, subSame]);
    const flippedMain = (files) => {
      const body = Buffer.from(par2Index(files));
      body[64] ^= 1;
      return body;
    };
    const subDamaged = ["w.par2", flippedMain([["sub/a.bin", sharedBytes]])];
    parts.set("<sub-damaged-par2>", subDamaged);
    await check("unused set, damaged main, unpublishable path, same content", ["misplaced-a", "misplaced-a-par2", "sub-damaged-par2"], [a, subDamaged]);
    const subMissing = ["w-miss.par2", flippedMain([["sub/missing.bin", extra[1]]])];
    parts.set("<sub-missing-par2>", subMissing);
    await check("unused set, damaged main, unpublishable path, missing content", ["misplaced-a", "misplaced-a-par2", "sub-missing-par2"], null);
    const upperSame = ["upper-same.par2", Buffer.concat([own, par2Index([["A.BIN", sharedBytes]])])];
    parts.set("<upper-same-par2>", upperSame);
    await check("unused set, case-colliding name, same content", ["misplaced-a", "upper-same-par2"], [a, upperSame]);
    const zipUpper = ["movie-upper.par2", Buffer.concat([par2Index([zip]), par2Index([["Movie.zip", zip[1]]])])];
    parts.set("<zip-upper-par2>", zipUpper);
    await check("unused set, case-colliding archive name, same content", ["misplaced-zip", "zip-upper-par2"],
      [["movie/inside.txt", Buffer.from("stored in the archive")], zipUpper], { pp: "3" });
  }
  const inner = ["inner.txt", Buffer.from("a file inside the container")];
  // The base uses only the set of the first volume here. The other index may not fail the job.
  for (const [label, index] of [["old", par2Index([["a.bin", inner[1]]])], ["current", own]]) {
    const both = par2Index([["a.bin", sharedBytes], extra]);
    const volume = ["movie.par2", Buffer.concat([both, both])];
    index.copy(volume[1], 32, 32, 48);
    const posted = [volume, ["a.bin", sharedBytes], extra, ["a.par2", index]];
    posted.forEach((file, number) => parts.set(`<misnamed-${number}>`, file));
    await check(`wrong set ID first, all files present, ${label} index`, posted.map((_, number) => `misnamed-${number}`),
      label === "old" ? posted : posted.slice(0, 3));
  }
  // Two files can have the same length and the same first 16 KiB. One of them does not show that the other arrived.
  const plain = Buffer.alloc(20_000, 7);
  const twin = (at) => { const copy = Buffer.from(plain); copy[at] = 8; return ["y.bin", copy]; };
  for (const [place, at] of [["start", 0], ["16K", 16_384], ["end", plain.length - 1]]) {
    const [x, y] = [["x.bin", plain], twin(at)];
    const index = par2Index([x], 32_768);
    const renamed = ["renamed.bin", y[1]];
    for (const header of ["own", "other"]) {
      const volume = (recovery) => {
        const body = Buffer.concat([par2Index([y], 32_768), ...(recovery ? [par2Index([y], 32_768, true)] : [])]);
        if (header === "other") index.copy(body, 32, 32, 48);
        return ["y.par2", body];
      };
      const led = volume(true);
      const kept = header === "other" ? [led] : [];
      const lookalikes = {
        "missing": [[x, ["x.par2", index], led], [x, y, ...kept]],
        "missing, volume first": [[led, x, ["x.par2", index]], [x, y, ...kept]],
        "missing, no recovery": [[x, ["x.par2", index], volume(false)], "fails"],
        "missing, no Main packet": [[x, ["x.par2", index], ["y.par2", withoutMain(volume(false)[1])]], "fails"],
        "present": [[x, y, ["x.par2", index], led], [x, y, ...kept]],
        "renamed": [[x, renamed, ["x.par2", index], led], [x, header === "own" ? y : renamed, ...kept]],
        "renamed, volume first": [[led, x, renamed, ["x.par2", index]], [x, y, ...kept]],
      };
      for (const [label, [posted, expected]] of Object.entries(lookalikes)) {
        posted.forEach((file, number) => parts.set(`<twin-${number}>`, file));
        await check(`twin ${label}, ${place}, ${header}`, posted.map((_, number) => `twin-${number}`), expected);
      }
    }
  }
  // Two described files can have the same content. One download does not show that both arrived.
  {
    const same = Buffer.from("matching data");
    const [x, left, right, odd] = [["x.bin", Buffer.from("other data")], ...["left.bin", "right.bin", "odd.bin"].map((name) => [name, same])];
    const index = ["x.par2", par2Index([x])];
    for (const header of ["own", "other"]) {
      const volume = (name, described, recovery = true) => {
        const body = Buffer.concat([par2Index(described), ...(recovery ? [par2Index(described, 4096, true)] : [])]);
        if (header === "other") index[1].copy(body, 32, 32, 48);
        return [name, body];
      };
      const pair = volume("pair.par2", [left, right]);
      const kept = header === "other" ? [pair] : [];
      const rows = {
        "one missing": [[x, left, index, pair], [x, left, right, ...kept]],
        "one missing, volume first": [[pair, x, left, index], [x, left, right, ...kept]],
        "both present": [[x, left, right, index, pair], [x, left, right, ...kept]],
      };
      if (header === "other") {
        const [bare, first, second] = [volume("pair.par2", [left, right], false), volume("left.par2", [left]), volume("right.par2", [right])];
        const nameless = ["pair.par2", withoutMain(bare[1])];
        const known = ["left.par2", par2Index([left])];
        Object.assign(rows, {
          "one missing, no recovery": [[x, left, index, bare], [x, left, right, bare]],
          "one missing, no Main packet": [[x, left, index, nameless], [x, left, right, nameless]],
          "both present, no Main packet": [[x, left, right, index, nameless], [x, left, right, nameless]],
          "one renamed, one missing": [[x, odd, index, pair], [x, odd, right, pair]],
          "one set each, right missing": [[x, left, index, first, second], [x, left, right, first, second]],
          "one set each, left missing": [[x, right, index, first, second], [x, left, right, first, second]],
          "other set is used": [[x, left, index, known, second], [x, left, right, second]],
          // One recovery block cannot rebuild two files.
          "both missing": [[x, index, pair], "fails"],
          "both missing, no recovery": [[x, index, bare], "fails"],
        });
      }
      for (const [label, [posted, expected]] of Object.entries(rows)) {
        posted.forEach((file, number) => parts.set(`<same-${number}>`, file));
        await check(`same ${label}, ${header}`, posted.map((_, number) => `same-${number}`), expected);
      }
    }
  }
  // A name that only a further set gives is published as a copy. The checksum lists count for it too.
  {
    const same = Buffer.from("matching data");
    const other = Buffer.from("other data");
    const [x, left, right, odd] = [["x.bin", other], ["left.bin", same], ["right.bin", same], ["odd.bin", same]];
    const own = par2Index([x]);
    const further = (...files) => Buffer.concat([par2Index(files), par2Index(files, 4096, true)]);
    const misled = (body) => { const copy = Buffer.from(body); own.copy(copy, 32, 32, 48); return copy; };
    const pair = further(left, right);
    const index = ["x.par2", own];
    const causes = {
      "header of another set": [index, ["pair.par2", misled(pair)]],
      "no Main packet": [index, ["pair.par2", withoutMain(misled(par2Index([left, right])))]],
      "after another index": [["x.par2", Buffer.concat([own, pair])]],
    };
    const kinds = {
      sfv: (name, body) => `${name} ${crc32(body).toString(16).padStart(8, "0")}\n`,
      md5: (name, body) => `${createHash("md5").update(body).digest("hex")}  ${name}\n`,
    };
    for (const [kind, line] of Object.entries(kinds)) {
      const mismatch = new RegExp(`${kind.toUpperCase()} checksum mismatch`);
      const list = (...lines) => [`release.${kind}`, Buffer.from(lines.map(([name, body]) => line(name, body)).join(""))];
      const [wrong, correct] = [[right[0], other], right];
      const rows = [];
      for (const [cause, volumes] of Object.entries(causes)) {
        const kept = volumes.filter(([name]) => name === "pair.par2" || volumes.length === 1);
        for (const [label, said] of [["wrong", [wrong]], ["correct", [correct]], ["correct for left, wrong for right", [left, wrong]]]) {
          const listed = list(...said);
          rows.push([`${cause}, ${label}`, [x, left, ...volumes, listed], said.includes(wrong) ? mismatch : [x, left, right, ...kept, listed]]);
        }
      }
      const volumes = causes["header of another set"];
      const kept = volumes[1];
      const add = (label, posted, expected) => rows.push([label, posted, expected]);
      add("wrong for left", [x, left, ...volumes, list([left[0], other], correct)], mismatch);
      add("correct for left only", [x, left, ...volumes, list(left)], [x, left, right, kept, list(left)]);
      add("two lines for right", [x, left, ...volumes, list(correct, wrong)], /Pipeline step failed/);
      add("right posted, wrong", [x, left, right, ...volumes, list(wrong)], mismatch);
      add("scrambled source, wrong", [x, odd, ...volumes, list([odd[0], same], wrong)], mismatch);
      add("scrambled source, correct", [x, odd, ...volumes, list([odd[0], same], correct)], [x, odd, right, kept, list([odd[0], same], correct)]);
      // Another file was posted as right.bin, and PAR2 gives it its own name. The copy is right.bin now.
      const film = ["film.bin", Buffer.from("another file")];
      const both = par2Index([x, film]);
      const renamed = Buffer.from(pair);
      both.copy(renamed, 32, 32, 48);
      const swapped = [x, left, [right[0], film[1]], ["x.par2", both], ["pair.par2", renamed]];
      add("other file posted as right, wrong", [...swapped, list([right[0], film[1]])], mismatch);
      add("other file posted as right, correct", [...swapped, list(correct)], [x, left, right, film, ["pair.par2", renamed], list(correct)]);
      // A copy can be a list. It counts like a list that was posted.
      for (const [label, said] of [["wrong", [x[0], same]], ["correct", x]]) {
        const text = Buffer.from(line(...said));
        const [source, copied] = [["left.txt", text], [`right.${kind}`, text]];
        const volume = ["pair.par2", misled(further(source, copied))];
        add(`copied list, ${label}`, [x, source, index, volume], label === "wrong" ? mismatch : [x, source, copied, volume]);
      }
      for (const [label, posted, expected] of rows) {
        posted.forEach((file, number) => parts.set(`<listed-${number}>`, file));
        await check(`${kind} list, ${label}`, posted.map((_, number) => `listed-${number}`), expected);
      }
    }
  }
  // With one block, the recovery slice is a copy of the file, so it holds the PAR2 packets in that file.
  for (const [holds, recovery] of [["an index", false], ["an index and recovery", true]]) {
    const members = [inner, ["inner.par2", par2Index([inner], 64, recovery)]];
    for (const [name, unpacked] of [["disc.bin", false], ["disc.zip", true]]) {
      const disc = [name, storedZip(members)];
      parts.set("<one-block>", disc);
      parts.set("<one-block-index>", ["disc.par2", par2Index([disc])]);
      parts.set("<one-block-recovery>", ["disc.vol0+1.par2", par2Index([disc], 4096, true)]);
      await check(`one block that holds ${holds}${unpacked ? ", unpacked" : ""}`, ["one-block", "one-block-index", "one-block-recovery"],
        unpacked ? members.map(([path, body]) => [`disc/${path}`, body]) : [disc], unpacked ? { pp: "3" } : {});
      if (recovery || unpacked) continue;
      for (const [damage, body, { framed, shows, headless }] of damagedCopies(disc[1], parts.get("<one-block-recovery>")[1])) {
        const volume = ["disc.vol0+1.par2", body];
        parts.set("<one-block-damaged>", volume);
        for (const [order, articles] of Object.entries({
          "index first": ["one-block", "one-block-index", "one-block-damaged"],
          "volume first": ["one-block-damaged", "one-block", "one-block-index"],
        })) {
          // Only the order can place a volume that shows no end or has a damaged header.
          const fails = (headless || shows) && mode === "all" && order === "volume first";
          await check(`copy ${damage}, ${order}`, articles, fails ? "fails" : damage === "intact" || framed ? [disc] : [disc, volume]);
        }
      }
    }
  }
  // Nothing can rebuild what it describes, but it names the missing file.
  const named = (described) => ["named.par2", withoutMain(headers["other set"](par2Index(described)))];
  parts.set("<misplaced-named>", named([extra]));
  await check("no Main packet, file missing", ["misplaced-a", "misplaced-a-par2", "misplaced-named"], null);
  const film = ["renamed.zip", zip[1]];
  parts.set("<misplaced-renamed>", film);
  parts.set("<misplaced-present>", named([zip]));
  await check("no Main packet, file present", ["misplaced-a", "misplaced-a-par2", "misplaced-renamed", "misplaced-present"],
    [["a.bin", sharedBytes], film, parts.get("<misplaced-present>")]);
  if (shard !== "all") console.log(JSON.stringify({ misplaced: mode, verdicts }, null, 2));
  assert.deepEqual(Object.entries(verdicts).filter(([, verdict]) => verdict !== "ok"), []);
}

async function stagedChangeSmoke(bucket, staging, settings) {
  const { output, reject_duplicates } = settings;
  settings.output = { ...output, download_all_parity: true, direct_unpack: false, quick_verify: true };
  settings.reject_duplicates = false;
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await save();
  const others = ["first", "second"].map((label) => [`${label}.txt`, Buffer.from(`${label} other file`)]);
  others.forEach((file, index) => parts.set(`<staged-other-${index}>`, file));
  const verdicts = {};
  for (const [object, when, extra] of [
    ["download", "unchanged", 0], ["download", "changed", 0], ["download", "restored", 0], ["download", "interrupted", 0],
    ["repaired", "unchanged", 0], ["repaired", "changed", 0], ["repaired", "interrupted", 0],
    ["download", "unchanged", 2], ["download", "changed", 2], ["download", "interrupted", 2],
    ["repaired", "unchanged", 2], ["repaired", "changed", 2],
  ]) {
    // Up to three files are published by the step that prepares them.
    const name = `Staged change ${object} ${when} ${extra}`;
    const id = await add(name, ["spoiled-film", "swap-par2", "swap-recovery", "shared-a", "shared-a-par2",
      ...others.slice(0, extra).map((_, index) => `staged-other-${index}`)], 0, "", { pp: "1" });
    const result = await finished(id);
    const prefix = `tv/${name}-${id}-1/`;
    const { objects } = await bucket.list({ prefix });
    const attempts = stagedChangeReads.get(id);
    const step = extra ? "publish standalone files" : "prepare and publish standalone files";
    assert.ok(attempts.every((attempt) => attempt.name === step), name);
    if (when === "changed" || when === "interrupted") {
      assert.equal(result.status, "Failed", name);
      assert.deepEqual(objects, [], name);
    } else {
      assert.equal(result.status, "Completed", result.fail_message);
      assert.equal(attempts.length, when === "restored" ? 2 : 1, name);
      const published = Object.fromEntries(await Promise.all(objects.map(async ({ key }) => [
        key.slice(prefix.length), Buffer.from(await (await bucket.get(key)).arrayBuffer()).toString("base64"),
      ])));
      assert.deepEqual(published, Object.fromEntries([["film.bin", film], ["a.bin", sharedBytes], ...others.slice(0, extra)]
        .map(([path, body]) => [path, body.toString("base64")])), name);
    }
    for (const { reads } of attempts) assert.deepEqual(reads, ["get"], `${name}: one request for a staged file`);
    assert.deepEqual((await staging.list({ prefix: `_staging/${id}-` })).objects, [], name);
    verdicts[name] = { status: result.status, attempts: attempts.length };
    stagedChangeReads.delete(id);
  }
  Object.assign(settings, { output, reject_duplicates });
  await save();
  if (shard === "parity-names") console.log(JSON.stringify(verdicts));
}

async function earlierVersionSmoke(db, bucket, staging, settings) {
  const { output, reject_duplicates, passwords } = settings;
  settings.output = { ...output, download_all_parity: true, direct_unpack: false, quick_verify: true };
  settings.reject_duplicates = false;
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await save();
  const damaged = ["spoiled-film", "swap-par2", "swap-recovery", "parity-lost-volume", "parity-damaged-other"];
  const encrypted = parts.get("<parity-encrypted>");
  const verdicts = {};
  for (const name of ["first", "second", "par2"]) {
    for (const copy of ["earlier", "cleaned", "cleared"]) parts.set(`<${copy}-${name}>`, parts.get(`<early-${name}>`));
  }
  const lookAlike = Buffer.from(film);
  lookAlike[5_000] ^= 0xff;
  parts.set("<earlier-look-alike>", ["other.bin", lookAlike]);
  settings.passwords = [];
  for (const [mode, articles, attempt, expected, pp = "1"] of [
    ["good", ["parity-film", "swap-par2"], 1, [["film.bin", film]]],
    ["published", ["parity-film", "swap-par2"], 1, [["film.bin", film]]],
    ["recorded", ["parity-film", "swap-par2"], 1, [["film.bin", film]]],
    ["returned", ["parity-film", "swap-par2"], 1, [["film.bin", film]]],
    ["late", ["parity-film", "swap-par2"], 2, [["film.bin", film]]],
    ["denied", ["parity-film", "swap-par2"], 2, [["film.bin", film]]],
    ["beside", ["parity-film", "swap-par2"], 1, [["film.bin", film]]],
    ["replaced", ["parity-film", "swap-par2"], 1, [["film.bin", film]]],
    ["extra", ["parity-film", "swap-par2"], 0, [["film.bin", film]]],
    ["early", ["earlier-par2", "earlier-first", "earlier-second"], 0, [
      ["first/first.txt", Buffer.from("published early")], ["second/second.txt", Buffer.from("published after verification")],
    ], "3"],
    ["cleaned", ["parity-film", "swap-par2"], 0, [["film.bin", film]]],
    ["cleaned", ["cleaned-par2", "cleaned-first", "cleaned-second"], 0, [
      ["first/first.txt", Buffer.from("published early")], ["second/second.txt", Buffer.from("published after verification")],
    ], "3"],
    ["cleared", ["cleared-par2", "cleared-first", "cleared-second"], 0, [
      ["first/first.txt", Buffer.from("published early")], ["second/second.txt", Buffer.from("published after verification")],
    ], "3"],
    ["refused", damaged, 1, []],
    ["digest", ["parity-film", "swap-par2", "swap-recovery"], 0, [["film.bin", film]]],
    // This version publishes the look-alike as well, but only when it knows that every article had a checksum.
    ["digest", ["earlier-look-alike", "swap-par2", "swap-recovery"], 0, []],
    ["planned", ["parity-film", "swap-par2"], 0, []],
    ["kept", ["parity-encrypted"], 1, [encrypted], "3"],
    // The earlier version did not record whether the blank file arrived whole, so the check already refuses.
    ["kept", ["parity-encrypted", "parity-blank-index"], 0, [], "2"],
    ["kept", ["parity-encrypted", "parity-blank-index"], 0, [], "3"],
  ]) {
    const early = mode === "early";
    Object.assign(settings.output, { direct_unpack: early || mode === "cleaned", password_action: early ? "fail" : "keep_archive" });
    await save();
    const name = `Earlier version ${mode} ${pp} ${expected.length}`;
    const id = await add(name, articles, 0, "", { pp });
    if (mode === "beside") {
      assert.equal((await finished(id)).status, "Failed", name);
      await arr("retry", { value: id }, { method: "POST" });
    }
    const result = await finished(id);
    const prefix = `tv/${name}-${id}`;
    const left = async () => (await bucket.list({ prefix })).objects.map(({ key }) => key);
    const folder = `${result.path.replace("/media/incoming/", "")}/`;
    const published = (await left()).filter((key) => key.startsWith(folder));
    const actual = await Promise.all(published.map(async (key) => [
      key.slice(folder.length), Buffer.from(await (await bucket.get(key)).arrayBuffer()).toString("base64"),
    ]));
    assert.equal(result.status, expected.length ? "Completed" : "Failed", `${name}: ${result.fail_message}`);
    assert.deepEqual(actual, expected.map(([path, body]) => [path, body.toString("base64")]), name);
    if (expected.length) assert.equal(folder, `${prefix}-${attempt + 1}/`, name);
    if (expected.length === 1) assert.equal(result.storage, `${result.path}/${expected[0][0]}`, name);
    const landed = { early: ["first/first.txt"], extra: ["film.bin", "stale.bin"], returned: ["film.bin", "stale.bin"] };
    const late = (landed[mode] ?? []).map((file) => `${prefix}/${file}`);
    // Terminal cleanup removes the late writes before the job appears in history.
    assert.deepEqual((await left()).filter((key) => !published.includes(key)), [], name);
    assert.equal(await db.prepare("SELECT attempt FROM jobs WHERE id = ?").bind(id).first("attempt"), attempt, name);
    assert.deepEqual((await staging.list({ prefix: `_staging/${id}-` })).objects, [], name);
    verdicts[name] = result.status;
    if (late.length) { // deleting the job with its files also deletes post-completion late writes, and no other file
      for (const key of late) await bucket.put(key, "landed after history");
      const other = `${prefix} other/film.bin`;
      await bucket.put(other, "another job");
      await arr("history", { name: "delete", value: id, del_files: 1 });
      await until(async () => (await left()).length === 1);
      assert.deepEqual(await left(), [other], name);
      assert.equal(await db.prepare("SELECT count(*) AS n FROM final_objects WHERE job_id = ?").bind(id).first("n"), 0, name);
      await bucket.delete(other);
    }
    if (mode === "late") { // the earlier version's last statement ends a job, also one that waits to start again
      await assert.rejects(db.batch([
        db.prepare("UPDATE jobs SET state = 'queued', cleanup = 1, finished = NULL WHERE id = ?").bind(id),
        db.prepare("UPDATE jobs SET running = 0, cleanup = 0, finished = unixepoch() WHERE id = ? AND cleanup = 1").bind(id),
      ]), /started again/);
    }
    // The same result, but its version had also deleted the NZB. It had put off a failed cleanup, or not.
    for (const running of mode === "recorded" ? [1, 0] : []) {
      await db.prepare(`UPDATE jobs SET state = 'completed', output = ?, attempt = 0, running = ?, cleanup = 1,
        ended_attempt = NULL, finished = NULL WHERE id = ?`).bind(result.path, running, id).run();
      await api("/api?mode=resume");
      const { status, fail_message } = await finished(id);
      assert.equal(status, "Failed", `${name} ${running}`);
      assert.match(fail_message, /Add the NZB again/);
      assert.deepEqual(await left(), [], name);
    }
  }
  parts.set("<earlier-child-1>", ["one.txt", Buffer.from("first nested file")]);
  parts.set("<earlier-child-2>", ["two.txt", Buffer.from("second nested file")]);
  parts.set("<earlier-nested>", ["nested.zip", storedZip([
    ["nested one.nzb", Buffer.from(index(["earlier-child-1"]))], ["nested two.nzb", Buffer.from(index(["earlier-child-2"]))],
  ])]);
  settings.output.resubmit_nzb_only = true;
  const children = async (id) => (await db.prepare("SELECT id, name, hidden, state FROM jobs WHERE nested_parent = ? ORDER BY name, hidden").bind(id).all()).results;
  const { reject_duplicate_names } = settings;
  for (const rejects of [false, true]) {
    settings.reject_duplicate_names = rejects;
    await save();
    const id = await add(`Earlier version nested ${rejects}`, ["earlier-nested"], 0, "", { pp: "3" });
    const result = await finished(id);
    assert.equal(result.status, "Completed", result.fail_message);
    const queued = await children(id);
    assert.deepEqual(queued.map(({ name, hidden }) => [name, hidden]), [["nested one", 0], ["nested one", 1], ["nested two", 0]]);
    for (const child of queued.filter(({ hidden }) => !hidden)) assert.equal((await finished(child.id)).status, "Completed");
    if (rejects) {
      const repeated = await add("Earlier version nested again", ["earlier-nested"], 0, "", { pp: "3" });
      assert.match((await finished(repeated)).fail_message, /nested NZB.*duplicates/);
      assert.ok((await children(repeated)).every(({ hidden, state }) => hidden && state === "deleted"));
      assert.deepEqual((await children(id)).map(({ state }) => state), ["completed", "deleted", "completed"]);
    } else {
      for (const { id: child } of queued) await db.prepare("UPDATE jobs SET name = name || ' ' || id WHERE id = ?").bind(child).run();
    }
    verdicts[`nested ${rejects}`] = result.status;
  }
  Object.assign(settings, { output, reject_duplicates, reject_duplicate_names, passwords });
  await save();
  if (shard === "parity-names") console.log(JSON.stringify(verdicts));
}

// Files with scrambled names whose first 16 KiB are damaged or lost.
let posted = 0;
async function damagedStartSmoke(bucket, published, fetched) {
  // Posts a file in articles of the given sizes. Lost articles are in the NZB, but not on the server.
  // `whole` is the file whose checksum the poster wrote on the last article, as Nyuu does. `sums`
  // gives the checksum of the whole file that each article has. `bare` is the first article without a
  // checksum of its own.
  const post = (body, { sizes = [body.length], lost = -1, name, whole, raw, sums, bare = -1 } = {}) => {
    const id = `${raw ? "download-raw" : "damaged"}-start-${posted++}`;
    name ??= createHash("md5").update(id).digest("hex").slice(0, 24);
    let offset = 0;
    const segments = sizes.map((size, number) => {
      const part = body.subarray(offset, offset + size);
      const checksum = sums ? sums[number] : whole && number === sizes.length - 1 ? crc32(whole) : undefined;
      if (raw) {
        rawFrames.set(`<${id}-${number}>`, [lost].flat().includes(number) ? null : yencFrame(name, body, offset, part, number + 1, checksum, number !== bare));
      } else if (![lost].flat().includes(number)) {
        parts.set(`<${id}-${number}>`, [name, part, offset, body.length, checksum, number !== bare]);
      }
      offset += size;
      return `<segment bytes="${size}" number="${number + 1}">${id}-${number}</segment>`;
    });
    assert.equal(offset, body.length);
    return `<file poster="fixture" date="1" subject='"${name}" yEnc'><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file>`;
  };
  const changed = (body, ...offsets) => {
    const copy = Buffer.from(body);
    for (const offset of offsets) copy[offset] ^= 0xff;
    return copy;
  };
  const [index, volume] = ["<swap-par2>", "<swap-recovery>"].map((article) => parts.get(article));
  const parity = () => [post(index[1], { name: index[0] }), post(volume[1], { name: volume[0] })];
  const repaired = [["film.bin", film]];
  const copy = "damaged-copy.bin";
  // The poster sent the film as three articles, and the first one is lost.
  const lostStart = { sizes: [4_096, 4_096, 11_808], lost: 0 };

  // One block holds the whole file, so no block of the download is intact.
  const note = ["note.bin", Buffer.from(Array.from({ length: 6_000 }, (_, i) => (i * i + 5) % 253))];
  const noteSet = par2Index([note], 8_192, true);
  // Two sets describe two versions with the same later blocks. Only the version in the set that is
  // checked last was posted. The other set may borrow its blocks, but must not take it away.
  const versions = [1, 2].map((version) => {
    const file = [`version-${version}.bin`, Buffer.from(film)];
    file[1].fill(version, 0, 64);
    return { file, setId: par2Index([file]).subarray(32, 48) };
  }).sort((left, right) => Buffer.compare(left.setId, right.setId)).map(({ file }) => file);
  const lone = Buffer.from(Array.from({ length: 9_000 }, (_, i) => (i * 7 + 1) % 241));
  // Files that PAR2 does not describe. Each differs from the film in the named places only.
  const other = changed(film, 5_000);
  const sfv = ["other.sfv", Buffer.from(`other.bin ${crc32(other).toString(16).padStart(8, "0")}\n`)];
  const otherStart = changed(film, 5, 100, 4_000);
  const otherZeros = Buffer.from(film).fill(0, 4_200, 4_300);
  const inside = ["inside.txt", Buffer.from(Array.from({ length: 18_000 }, (_, i) => (i * 13 + 3) % 239))];
  const zip = ["inside.zip", storedZip([inside])];
  const splitRar = await Promise.all(Array.from({ length: 7 }, (_, i) => read(fixture, `unpack/fixtures/split-${i}.rar`)));
  const rarSet = (...extensions) => splitRar.map((volume, i) => post(volume, { name: `old.${extensions[i]}` }));
  const rarOutput = ["old/payload.txt", Buffer.from("archive output archive output archive output\n".repeat(5))];
  const sidecar = Buffer.from("independent sidecar");
  // Another file with the size and the first 16 KiB of the film. All bytes after that differ.
  const tail = Buffer.from(film.map((byte, offset) => offset < 16_384 ? byte : byte ^ 0xff));
  const lostTail = { sizes: [16_384, 1_808, 1_808], lost: 1 };
  // Another file with the size and the CRC-32 of the film. The bytes are the CRC-32 polynomial.
  const twin = Buffer.from(film);
  [0x41, 0x06, 0x71, 0xdb, 0x01].forEach((bits, position) => { twin[5_000 + position] ^= bits; });
  assert.equal(crc32(twin), crc32(film));
  const lostVolume = post(volume[1], { name: "swap.vol2+2.par2", lost: 0 });
  const scrambled = "0f3c5a7e9b1d2f4068a7c9e1b3d5f702";
  // PAR2 has the name in Latin-1. The article service reports the yEnc name of the same file like this.
  const latin = Buffer.from("Bl\u00fcte.bin", "latin1");
  const latinName = "Bl\ufffdte.bin";
  // Files that end with PAR2 packets, but are not PAR2 volumes. The archive carries its own set.
  // In `lostMain` only the packet that lists the files of that set is lost.
  const backup = Buffer.concat([lone, index[1]]);
  const lostBackup = { name: "backup.bin", sizes: [4_096, backup.length - 4_096], lost: 0 };
  const packed = ["packed.7z", parts.get("<dictionary-7z>")[1]];
  const bundle = Buffer.concat([packed[1], par2Index([packed], 4_096, true)]);
  const mainAt = bundle.indexOf("PAR 2.0\0Main") - 48;
  const lostMain = { name: "bundle.7z", sizes: [mainAt, 92, bundle.length - mainAt - 92], lost: 1 };
  // An ordinary file, and one that only begins with packets of the film's set.
  const plain = (body, name, lost = {}) => [post(film), ...parity(), post(body, { ...lost, name })];
  const mixed = Buffer.concat([index[1], lone]);
  const sliceSizes = [4_500, 1_000, volume[1].length - 5_500];
  const lostMixed = { sizes: [4_096, 1_000, mixed.length - 5_096], lost: 1 };
  // Sets of another file that are checked before and after the set of the film.
  const neighbours = [-1, 1].map((order) => {
    for (let seed = 1; ; seed += 1) {
      const file = ["film-notes.bin", Buffer.from(Array.from({ length: 6_000 }, (_, i) => (i * i + seed) % 253))];
      const set = par2Index([file], 8_192, true);
      if (Math.sign(Buffer.compare(set.subarray(32, 48), index[1].subarray(32, 48))) === order) return { file, set };
    }
  });
  // One slice fills most articles of this volume.
  const [largeIndex, large] = [false, true].map((recovery) => par2Index(repaired, 16_384, recovery));
  const largeVolume = { name: "large.vol0+1.par2", sizes: [...Array(8).fill(2_000), large.length - 16_000] };
  // One slice of 1 MiB fills all articles but the last.
  const [hugeIndex, huge] = [false, true].map((recovery) => par2Index(repaired, 1_048_576, recovery));
  const hugeSizes = [...Array(8).fill(131_072), huge.length - 1_048_576];
  const smallSizes = [...Array(9).fill(1_000), volume[1].length - 9_000];
  const zipVolume = par2Index([zip], 4_096, true);
  const zipSizes = [...Array(4).fill(1_000), zipVolume.length - 4_000];
  // A lost article in the packet of the block checksums. The index holds the same packet.
  const checksumsAt = large.indexOf("PAR 2.0\0IFSC") - 48;
  const checksumSizes = [checksumsAt + 70, 20, large.length - checksumsAt - 90];
  // Other bytes in some articles. The packet headers, the size and the article checksums stay valid.
  const foreign = (body, sizes, ...articles) => {
    const copy = Buffer.from(body);
    let offset = 0;
    for (const [number, size] of sizes.entries()) {
      if (articles.includes(number)) for (let at = offset; at < offset + size; at += 1) copy[at] = (at * 7 + 1) % 241;
      offset += size;
    }
    return copy;
  };
  const interior = [1, 2, 3, 4, 5, 6, 7];
  // The packets of the film's volume, with other packets between the slices as in the larger volumes
  // of par2cmdline.
  const packets = [];
  for (let at = 0; at < volume[1].length; at += packets.at(-1).length) {
    packets.push(volume[1].subarray(at, at + Number(volume[1].readBigUInt64LE(at + 8))));
  }
  const [slice, main, description, checksums, nextSlice] = packets;
  const woven = Buffer.concat([slice, main, nextSlice, description, checksums, ...packets.slice(5)]);
  const articles = (body, size) => Array.from({ length: Math.ceil(body.length / size) }, (_, n) => Math.min(size, body.length - n * size));
  // The volume beside a film. `body` is what was posted, and one of its articles is lost.
  const wovenLost = (size, lost, damaged, body = woven, sums) => [post(film, damaged ? { ...lostTail, name: "film.bin" } : {}),
    ...parity(), post(body, { name: "suspect.vol0+2.par2", sizes: articles(woven, size), lost, sums })];
  // The damaged film has a second, genuine volume that repairs it.
  const beside = (set, spare, damaged, ...suspect) => [post(film, damaged ? { ...lostTail, name: "film.bin" } : {}),
    post(set, { name: "set.par2" }), ...damaged ? [post(spare, { name: "spare.vol0+1.par2" })] : [], post(...suspect)];
  const video = ["show.mkv", Buffer.from(film)];
  video[1].set([0x1a, 0x45, 0xdf, 0xa3]);

  // An extra copy of the film, or a file that differs from it. `marks` are the checksums, as below.
  const copySizes = [4_096, 4_096, 4_096, 4_096, 3_616];
  const extra = (name, body, lost, marks = "") => post(body, { name, sizes: copySizes, lost, raw: true,
    sums: [...marks].map((mark) => ({ w: crc32(film), b: crc32(body), o: 0x12345678 })[mark]) });
  const inGap = (lost) => foreign(film, copySizes, lost);
  // The lost bytes of this film are zeros, so PAR2 finds nothing wrong with what arrived.
  const zeroFilm = ["film.bin", Buffer.from(film).fill(0, 4_096, 8_192)];
  const zeroSet = () => post(par2Index([zeroFilm]), { name: "zero.par2" });
  const zeroGap = (name, sums) => post(zeroFilm[1], { name, sizes: copySizes, lost: 1, raw: true, sums });
  const empty = ["empty.bin", Buffer.alloc(0)];
  // gzip ends with the checksum of its data, so these different files have one size and one CRC-32.
  const dumps = [65, 66].map((byte) => gzipSync(Buffer.alloc(20_000, byte), { level: 0 }));
  assert.deepEqual([dumps[0].length, crc32(dumps[0])], [dumps[1].length, crc32(dumps[1])]);
  const [gzip, different] = dumps;
  assert.equal(gzip.length, 20_023);
  assert.equal(crc32(gzip), crc32(different));
  const gzipJob = (body) => [
    post(gzip, { name: "backup.gz" }),
    post(par2Index([["backup.gz", gzip]]), { name: "backup.par2" }),
    post(body, { name: "other.gz", sizes: [4_096, 4_096, 11_831], lost: 1, whole: body }),
  ];

  const zeroTail = ["zeros.bin", Buffer.from(film).fill(0, 16_384, 18_192)];
  const lostMiddle = { sizes: [4_096, 4_096, dumps[1].length - 8_192], lost: 1, whole: dumps[1] };
  const duplicateBody = Buffer.alloc(16 * 1024 ** 2 + 9_000, film);
  const duplicateSizes = Array.from({ length: 17 }, (_, i) => Math.min(1024 ** 2, duplicateBody.length - i * 1024 ** 2));

  // Nothing proves that an incomplete file is the whole one with its name, so no copy of it is dropped.
  const dump = (which, options) => post(dumps[which], { ...options, name: "backup.gz" });
  const dumpIndex = () => post(par2Index([["backup.gz", dumps[0]]]), { name: "backup.par2" });
  const cutFilm = () => post(film, { ...lostTail, name: "film.bin", whole: film });
  const named = (body) => post(body, { name: "film.bin" });
  for (const [title, files, pp] of [
    ["Two files with one name", [named(film), named(tail)], "1"],
    ...["0", "1", "3"].flatMap((pp) => [[`Two dumps with one name ${pp}`, [dump(0), dump(1)], pp],
      [`Two dumps with one name in reverse ${pp}`, [dump(1), dump(0)], pp]]),
    ["Incomplete dump and another whole one", [dump(1, lostMiddle), dump(0), dumpIndex()], "1"],
    ["Whole dump and another incomplete one", [dump(0), dump(1, lostMiddle), dumpIndex()], "1"],
    ["Incomplete film before the whole one", [cutFilm(), named(film), ...parity()], "1"],
    ["Whole film before the incomplete one", [named(film), cutFilm(), ...parity()], "1"],
    ["Incomplete film and another whole one", [cutFilm(), named(other), ...parity()], "1"],
  ]) {
    const id = await addIndex(title, `<nzb><head></head>${files.join("")}</nzb>`, 0, { pp });
    const result = await finished(id);
    assert.equal(result.status, "Failed", `${title}: a job that would lose a file must fail`);
    assert.match(result.fail_message, /^(output filenames collide|download has missing or damaged files|Insufficient PAR2 recovery)/, title);
    assert.deepEqual((await bucket.list({ prefix: `tv/${title}-${id}` })).objects, []);
  }

  const unchecked = (name, output = repaired) => [output, "1", name + " could not be checked."];
  for (const [name, files, expected, pp, notice] of [
    ...["d0", "D0"].map((target) => {
      const download = Buffer.alloc(3_000, 0x44);
      const recovered = [target, Buffer.alloc(2_000, 0x43)];
      return [`unrelated recovery named ${target}`, [post(download, { name: "" }),
        post(par2Index([recovered], 4_096, true), { name: "unrelated.par2" })],
      [recovered, ["unknown-job-d0", download]]];
    }),
    ["last byte of the first 16 KiB", [post(changed(film, 16_383), { name: copy }), ...parity()],
      [...repaired, [copy, changed(film, 16_383)]]],
    ["first byte after the first 16 KiB", [post(changed(film, 16_384), { name: copy }), ...parity()],
      [...repaired, [copy, changed(film, 16_384)]]],
    ["byte 100", [post(changed(film, 100), { name: copy }), ...parity()], [...repaired, [copy, changed(film, 100)]]],
    // The film was never posted. The only candidate is another file with four of its five blocks.
    ["sole whole look-alike", [post(other, { name: "other.bin" }), ...parity()], [...repaired, ["other.bin", other]]],
    ["two whole look-alikes", [post(changed(film, 100), { name: copy }), ...parity(), post(other, { name: "other.bin" })],
      [...repaired, [copy, changed(film, 100)], ["other.bin", other]]],
    // The first 16 KiB are equal, and that proves nothing about the rest.
    ["whole look-alike with the same start", [post(tail, { name: "other.bin" }), ...parity()], [...repaired, ["other.bin", tail]]],
    // It also keeps a name that is changed in other files.
    ["scrambled video", [post(changed(video[1], 18_000), { name: scrambled }), post(par2Index([video], 4_096, true), { name: "show.par2" })],
      [video, [scrambled, changed(video[1], 18_000)]]],
    ["name in another case", [post(changed(film, 18_000), { name: "Film.BIN" }), ...parity()], [...repaired, ["d0", changed(film, 18_000)]]],
    ["name that is not UTF-8", [post(film, { name: latinName }), post(par2Index([[latin, film]]), { name: "latin.par2" })], [[latinName, film]]],
    ["scrambled name for one that is not UTF-8", [post(film, { name: scrambled }), post(par2Index([[latin, film]]), { name: "latin.par2" })],
      [[latinName, film]]],
    ["lost article of a name that is not UTF-8", [post(note[1], { name: latinName, sizes: [2_000, 4_000], lost: 1 }),
      post(par2Index([[latin, note[1]]], 8_192, true), { name: "latin.par2" })], [[latinName, note[1]]]],
    // PAR2 describes a file that is not in the NZB. This one only has a name that reads the same.
    ["other file with a name that is not UTF-8", [post(tail.subarray(0, 6_000), { name: latinName }),
      post(par2Index([[latin, note[1]]], 8_192, true), { name: "latin.par2" })], [[latinName, note[1]], ["d0", tail.subarray(0, 6_000)]]],
    ["look-alike without a name", [post(tail, { name: "" }), ...parity()], [...repaired, ["d0", tail]]],
    // The name of the note and a path cannot be used, so the position in the NZB is the name.
    ["look-alikes without a usable name", [post(tail, { name: "Note.BIN" }), ...parity(), post(note[1]),
      post(par2Index([note]), { name: "note.par2" }), post(changed(video[1], 18_000), { name: "C:\\show.mkv" }),
      post(par2Index([video], 4_096, true), { name: "show.par2" })],
      [...repaired, note, video, ["d0", tail], ["d5", changed(video[1], 18_000)]]],
    // Both have the first 16 KiB of the film. PAR2 proves that one of them is the film.
    ["film and a look-alike with the same start", [post(film, { name: "upload-1.bin" }), post(changed(film, 18_000), { name: "upload-2.bin" }),
      ...parity()], [...repaired, ["upload-2.bin", changed(film, 18_000)]]],
    // The damaged copy of an archive is kept, but not unpacked.
    ...[["damaged archive", 9_000], ["archive with a damaged end", 17_000]].map(([name, offset]) => [name,
      [post(changed(zip[1], offset), { name: scrambled }), post(par2Index([zip], 4_096, true), { name: "zip.par2" })],
      [["inside/inside.txt", inside[1]], [scrambled, changed(zip[1], offset)]], "3"]),
    // The first article of these has no checksum, so nothing shows that it arrived undamaged.
    ...[["start", 100], ["end", 18_000]].flatMap(([place, offset]) => [
      [`look-alike with another ${place} and no checksum`, [post(changed(film, offset), { name: copy, bare: 0 }), ...parity()], null],
      [`film with a damaged ${place}`, [post(changed(film, offset), { name: copy, bare: 0, whole: film }), ...parity()], repaired],
    ]),
    ["look-alike with one article without a checksum",
      [post(other, { name: "other.bin", sizes: [4_096, 4_096, 11_808], bare: 1, raw: true }), ...parity()], null],
    ["look-alike whose checksum is of another file", [post(other, { bare: 0, whole: lone }), ...parity()], null],
    ["look-alike with a checksum of the whole file only", [post(other, { name: "other.bin", bare: 0, whole: other }), ...parity()],
      [...repaired, ["other.bin", other]]],
    ["look-alike with the CRC-32 of the film", [post(twin, { name: "other.bin", bare: 0, whole: twin }), ...parity()],
      [...repaired, ["other.bin", twin]]],
    ["look-alike in an SFV", [post(other, { name: "other.bin", bare: 0 }), ...parity(), post(sfv[1], { name: sfv[0] })],
      [...repaired, ["other.bin", other], sfv]],
    // Only one of the two lends its blocks to the film.
    ["two look-alikes and one checksum", [post(changed(film, 100), { name: copy }), ...parity(),
      post(other, { name: "other.bin", bare: 0 })], null],
    // The lost volume can describe the look-alike. The checksums of its articles still show that it is what was posted.
    ["look-alike beside a lost volume", [post(other, { name: "other.zip" }), ...parity(), lostVolume],
      ...unchecked("swap.vol2+2.par2", [...repaired, ["other.zip", other]])],
    ["look-alike with an unchecked article beside a lost volume",
      [post(other, { name: "other.zip", sizes: [4_096, 15_904], bare: 0 }), ...parity(), lostVolume], null],
    ["RAR volumes after r99", rarSet("rar", "r98", "r99", "s00", "s01", "s02", "s03"), [rarOutput], "3"],
    // The set ends at `.r99`. These names look like volumes far behind it, but the files are no part of it.
    ...["old.x64", "old.s+1"].map((name) => [`RAR set up to r99 and ${name}`,
      [...rarSet("rar", "r94", "r95", "r96", "r97", "r98", "r99"), post(sidecar, { name })], [rarOutput, [name, sidecar]], "3"]),
    ["different gzip with the same CRC32", gzipJob(different), null],
    ["incomplete second post under another name", gzipJob(gzip), [["backup.gz", gzip]]],
    ["lost article staged as matching zeros", [post(film, lostTail),
      post(par2Index([zeroTail]), { name: "zeros.par2" })], null],
    ...[[1, false], [0, false], [1, true]].map(([lost, all]) => [
      `scrambled 7z missing article ${lost}, scrambled parity ${all}`,
      [post(packed[1], { sizes: [4_096, 4_096, packed[1].length - 8_192], lost, whole: packed[1] }),
        post(par2Index([packed], 4_096, true), all ? {} : { name: "packed.par2" })], [packed]]),
    ["lost later article", [post(film, { ...lostTail, whole: film }), ...parity()], repaired],
    ["lost first article", [post(film, { ...lostStart, whole: film }), ...parity()], repaired],
    ["lost first yEnc article", [post(film, { ...lostStart, whole: film, raw: true }), ...parity()], repaired],
    ["lost first article of one block", [post(note[1], { sizes: [2_000, 4_000], lost: 0, whole: note[1] }),
      post(par2Index([note], 8_192, true), { name: "note.par2" })], [note]],
    // Every article has the checksum. Without it, the job says that nothing shows what was lost.
    ...[true, false].map((summed) => [`scrambled volume with a lost end${summed ? "" : " and no checksum"}`,
      [post(changed(film, 18_000), { name: copy }), parity()[0], post(volume[1], { name: scrambled, sizes: [4_500, volume[1].length - 4_500], lost: 1,
        sums: summed ? Array(2).fill(crc32(volume[1])) : undefined })],
      ...summed ? [[...repaired, [copy, changed(film, 18_000)]]] : unchecked(scrambled, [...repaired, [copy, changed(film, 18_000)]])]),
    ["scrambled volume with other data after its lost article", [post(film), parity()[0],
      post(Buffer.concat([volume[1].subarray(0, 5_500), lone.subarray(0, volume[1].length - 5_500)]), { name: scrambled, sizes: sliceSizes, lost: 1 })], null],
    ["file listed twice", [post(film, { name: "film.bin" }), post(film, { name: "film.bin" }), post(lone, { name: "lone.bin" })],
      [...repaired, ["lone.bin", lone]]],
    ["file listed twice without processing", [post(film, { name: "film.bin" }), post(film, { name: "film.bin" })], repaired, "0"],
    ["file of two parts listed twice", [1, 2].map(() => post(duplicateBody, { name: "large.bin", sizes: duplicateSizes })), [["large.bin", duplicateBody]]],
    ["archive and PAR2 listed twice", [post(zip[1], { name: zip[0] }), post(zip[1], { name: zip[0] }),
      ...[1, 2].map(() => post(par2Index([zip]), { name: "zip.par2" }))], [["inside/inside.txt", inside[1]]], "3"],
    // Nothing tells whether this was a volume, or another file with PAR2 packets at its end.
    ["scrambled volume with a lost start", [post(film), parity()[0],
      post(volume[1], { sizes: [4_500, volume[1].length - 4_500], lost: 0 })], null],
    ["whole files that end with PAR2 data", [post(film), ...parity(), post(backup, { name: "backup.bin" }), post(bundle, { name: "bundle.7z" })],
      [...repaired, ["backup.bin", backup], ["bundle.7z", bundle]]],
    ["incomplete file that ends with PAR2 data", [post(film), ...parity(), post(backup, lostBackup)], null],
    ["incomplete file that ends with PAR2 data and has a checksum",
      [post(film), ...parity(), post(backup, { ...lostBackup, whole: backup })], null],
    ["incomplete archive that ends with PAR2 data", [post(film), ...parity(), post(bundle, { ...lostMain, whole: bundle })], null],
    ["two versions", [post(versions[1][1]), post(par2Index([versions[0]], 4_096, true), { name: "first.par2" }),
      post(par2Index([versions[1]]), { name: "last.par2" })], versions],
    // The first set takes the look-alike for its file, and then the last set has a file with its name.
    ["look-alike with the name of another file", [post(changed(versions[0][1], 18_000), { name: versions[1][0] }), post(versions[1][1]),
      post(par2Index([versions[0]], 4_096, true), { name: "first.par2" }), post(par2Index([versions[1]]), { name: "last.par2" })],
      [...versions, ["d0", changed(versions[0][1], 18_000)]]],
    ["incomplete look-alike with the name of another file", [post(versions[0][1], { ...lostTail, name: versions[1][0] }), post(versions[1][1]),
      post(par2Index([versions[0]], 4_096, true), { name: "first.par2" }), post(par2Index([versions[1]]), { name: "last.par2" })], null],
    // It lends its blocks to the film, whose set has the lower ID. Then the other set repairs the note in its place.
    ["look-alike that a later set repairs", [post(other, { name: "note.bin" }), post(par2Index(repaired, 8_192, true), { name: "film.par2" }),
      post(par2Index([note], 8_192, true), { name: "note.par2" })], [...repaired, note, ["d0", other]]],
    // This one differs from both files in the first block only, so it can be a damaged copy of the file with its name.
    ["damaged file with blocks of another file", [post(changed(versions[1][1], 100), { name: versions[1][0] }),
      ...versions.map((file, position) => post(par2Index([file], 4_096, true), { name: `${position}.par2` }))],
      [...versions, ["d0", changed(versions[1][1], 100)]]],
    ["file without PAR2", [post(film), ...parity(), post(lone, { sizes: [4_096, 4_904], lost: 0, whole: lone })], null],
    // Every byte that arrived is a byte of the film. Only the lost article was different.
    ["look-alike with a different lost start", [post(otherStart, { ...lostStart, whole: otherStart }), ...parity()], null],
    // A hundred zeros arrived where the film has other bytes. They are not a gap.
    ["look-alike with different zeros", [post(otherZeros, { ...lostStart, whole: otherZeros }), ...parity()], null],
    // The other file is taken for the film and repaired. The film itself is incomplete.
    // The second set sees only the repaired film.
    ["look-alike with the same start", [post(tail, { name: scrambled }), post(film, { ...lostStart, whole: film }),
      post(par2Index(repaired, 8_192, true), { name: "film.par2" }), ...parity()], [...repaired, [scrambled, tail]]],
    ["incomplete look-alike with the same start", [post(tail, { ...lostTail, whole: tail }), ...parity()], null],
    // Without the poster's checksum, the film and the look-alikes cannot be told apart.
    ["lost first article without a checksum", [post(film, lostStart), ...parity()], null],
    // These two posts differ at byte 18,000 only. That byte is lost, so the same bytes arrive.
    ["lost later article without a checksum", [post(film, lostTail), ...parity()], null],
    ["look-alike with a different lost article", [post(changed(film, 18_000), lostTail), ...parity()], null],
    // PAR2 files are known by their packets, not by their names.
    ["ordinary file named like PAR2", plain(lone, "x.par2"), [...repaired, ["x.par2", lone]]],
    ["ordinary file named like a volume", plain(lone, "x.vol0+1.par2"), [...repaired, ["x.vol0+1.par2", lone]]],
    ["incomplete file named like PAR2", plain(lone, "x.par2", { sizes: [4_096, 4_904], lost: 0 }), ...unchecked("x.par2")],
    ["incomplete file named like PAR2 with a checksum",
      plain(lone, "x.par2", { sizes: [4_096, 4_904], lost: 1, whole: lone }), null],
    ["lost file named like PAR2", plain(lone, "x.par2", { lost: 0 }), ...unchecked("x.par2")],
    ["file that begins with PAR2 packets", plain(mixed, "mixed.bin"), [...repaired, ["mixed.bin", mixed]]],
    ["PAR2 name and packets before other data", plain(mixed, "mixed.par2"), [...repaired, ["mixed.par2", mixed]]],
    ["incomplete file that begins with PAR2 packets", plain(mixed, "mixed.bin", { ...lostMixed, whole: mixed }), null],
    ["incomplete PAR2 name and packets before other data", plain(mixed, "mixed.par2", lostMixed), null],
    // The packets arrived whole. What follows them is another file, however little of it is left.
    ...[[40, 7], [56, 7], [1_000, 7], [1_000, 100], [1_000, 179], [1_000, 180], [5_000, 3_000]].flatMap(([gap, left]) =>
      [false, true].map((summed) => {
        const body = Buffer.concat([index[1], lone.subarray(0, gap + left)]);
        return [`other data after packets ${gap} ${left}${summed ? " with a checksum" : ""}`,
          plain(body, "mixed.par2", { sizes: [index[1].length, gap, left], lost: 1, whole: summed ? body : undefined }), null];
      })),
    ...["mixed.par2", "mixed.bin"].map((name) => [`lost data after packets in ${name}`,
      plain(mixed, name, { sizes: [index[1].length, lone.length], lost: 1 }), null]),
    ["other data after packets and a damaged film", [post(film, { ...lostTail, name: "film.bin" }), ...parity(),
      post(mixed, { name: "mixed.par2", sizes: [index[1].length, 1_000, 8_000], lost: 1 })], null],
    ...neighbours.map(({ file, set }, order) => [`other data after packets and set ${order}`,
      [post(file[1], { name: file[0] }), post(set, { name: "notes.par2" }), ...plain(mixed.subarray(0, 1_604), "mixed.par2",
        { sizes: [index[1].length, 1_000, 100], lost: 1 })], null]),
    ["other data after packets with an archive", [post(zip[1], { name: zip[0] }), post(par2Index([zip], 4_096, true), { name: "zip.par2" }),
      ...plain(mixed.subarray(0, 1_604), "mixed.par2", { sizes: [index[1].length, 1_000, 100], lost: 1 })], null, "3"],
    // On demand, a file with the name of a volume is downloaded after the first check.
    ...[["whole", {}], ["damaged", lostTail]].flatMap(([state, damage]) => {
      const files = (body, lost) => [post(film, { ...damage, name: "film.bin" }), ...parity(), post(body, { ...lost, name: "swap.vol2+1.par2" })];
      return [[`ordinary volume name beside a ${state} film`, files(lone), [...repaired, ["swap.vol2+1.par2", lone]]],
        [`packets and other data in a volume name beside a ${state} film`, files(mixed), [...repaired, ["swap.vol2+1.par2", mixed]]],
        [`incomplete ordinary volume name beside a ${state} film`, files(lone, { sizes: [4_096, 4_904], lost: 1 }), null],
        [`lost ordinary volume name beside a ${state} film`, files(lone, { lost: 0 }), ...unchecked("swap.vol2+1.par2")]];
    }),
    ["ordinary volume name beside an archive", [post(zip[1], { name: zip[0] }), post(par2Index([zip], 4_096, true), { name: "zip.par2" }),
      post(lone, { name: "zip.vol1+1.par2" })], [["inside/inside.txt", inside[1]], ["zip.vol1+1.par2", lone]], "3"],
    ["incomplete PAR2 name and packets after other data", plain(backup, "backup.par2", lostBackup), null],
    // Another file with the name of the film.
    ["different film", [post(tail, { name: "film.bin" }), ...parity()], [...repaired, ["d0", tail]]],
    ["different film in another case", [post(tail, { name: "FILM.BIN" }), ...parity()], [...repaired, ["d0", tail]]],
    ...["film.bin", "FILM.BIN"].flatMap((name) => [
      [`incomplete different ${name}`, [post(tail, { ...lostStart, name }), ...parity()], null],
      [`incomplete ${name} with different zeros`, [post(otherZeros, { ...lostTail, name }), ...parity()], null],
      [`${name} with a different lost article`, [post(changed(film, 18_000), { ...lostTail, name, whole: changed(film, 18_000) }), ...parity()], null],
      [`damaged ${name}`, [post(film, { ...lostTail, name }), ...parity()], repaired],
    ]),
    // The NZB must name exactly the member that the set can rebuild.
    ...["note.bin", "NOTE.BIN"].map((name) => [`wholly lost ${name}`,
      [post(note[1], { name, lost: 0 }), post(noteSet, { name: "note.par2" })], name === note[0] ? [note] : null,
      "1", "note.bin was rebuilt from PAR2. No part of the original arrived."]),
    ["file that was not posted", [post(noteSet, { name: "note.par2" })], [note]],
    ["empty file", [post(film), ...parity(), post(empty[1], { name: empty[0] })], [...repaired, empty]],
    ["empty file that PAR2 names", [post(film), post(empty[1], { name: empty[0] }), post(par2Index([...repaired, empty]), { name: "both.par2" })],
      [...repaired, empty]],
    ["lost empty file that PAR2 names", [post(film), post(empty[1], { name: empty[0], lost: 0 }),
      post(par2Index([...repaired, empty]), { name: "both.par2" })], null],
    // The whole film arrived too, so another download with its name is one more file.
    ...["film.bin", "FILM.BIN"].flatMap((name, spelling) => [0, 1, 2, 3, 4].flatMap((lost) => {
      const whole = lost % 2 ? scrambled : "holiday.bin";
      const files = (one) => (lost + spelling) % 2 ? [one, post(film, { name: whole }), ...parity()] : [post(film, { name: whole }), one, ...parity()];
      return [
        [`whole film and an extra ${name} without article ${lost}`, files(extra(name, lost % 2 ? film : inGap(lost), lost)), null],
        ...lost % 2 ? [] : [[`whole film and a proven ${name} without article ${lost}`, files(extra(name, film, lost, "wwwww")),
          // With equal first 16 KiB, neither of the two is taken for the film, so the whole copy keeps its name.
          spelling && lost < 4 ? repaired : [...repaired, [whole, film]]]],
      ];
    })),
    ["whole film and another film.bin with a checksum", [post(film, { name: "holiday.bin" }), extra("film.bin", inGap(1), 1, "bbbbb"), ...parity()], null],
    ["two damaged films", [extra("film.bin", film, 1), extra("FILM.BIN", film, 3), ...parity()], null],
    ["damaged film and a proven copy", [extra("film.bin", film, 1), extra("holiday.bin", film, 3, "wwwww"), ...parity()], null],
    ["proven film and a proven copy", [extra("film.bin", film, 1, "wwwww"), extra("holiday.bin", film, 3, "wwwww"), ...parity()], repaired],
    // The checksum is the one of the film, but a byte that arrived is not.
    ...["holiday.bin", "FILM.BIN"].flatMap((name) => [[0, 4, "w----"], [16_383, 1, "w----"], [17_000, 0, "-w---"], [19_999, [1, 2], "----w"]]
      .map(([at, lost, marks]) => [`${name} with another byte ${at} and the checksum of the film`,
        [post(film), extra(name, changed(film, at), lost, marks), ...parity()], null])),
    ["copy of the film with two checksums", [post(film), extra("holiday.bin", film, 1, "w---o"), ...parity()], null],
    ...[[4, "w----"], [0, "-w---"], [[1, 3], "----w"]].map(([lost, marks]) => [`copy of the film without article ${lost}`,
      [post(film, { name: "film.bin" }), extra("holiday.bin", film, lost, marks), ...parity()], repaired]),
    // A name in another case is another name, unless the file begins like the film.
    ["damaged FILM.BIN without its first article", [extra("FILM.BIN", film, 0), ...parity()], null],
    ["other FILM.BIN without its first article", [extra("FILM.BIN", changed(film, 18_000), 0), ...parity()], null],
    ["film with zeros in its gap", [zeroGap("film.bin"), zeroSet()], [zeroFilm]],
    ["film with zeros in its gap and another checksum", [zeroGap("film.bin", [0x12345678]), zeroSet()], null],
    ["other name with zeros in its gap", [zeroGap("holiday.bin"), zeroSet()], null],
    ["other name with zeros in its gap and a checksum", [zeroGap("holiday.bin", [crc32(zeroFilm[1])]), zeroSet()], [zeroFilm]],
    ["zeros in the gap of an extra film", [zeroGap("film.bin"), post(zeroFilm[1], { name: "holiday.bin" }), zeroSet()], null],
    ["damaged film with a checksum", [post(film, { ...lostStart, name: "film.bin", whole: film }), ...parity()], repaired],
    ...neighbours.flatMap(({ file, set }, order) => {
      const files = (lost) => [post(tail, { name: file[0], ...lost }), ...parity(), post(set, { name: "notes.par2" })];
      // Once the other set has replaced the look-alike, nothing is left to repair the film with.
      return [[`look-alike with a name of set ${order}`, files(), order ? [...repaired, file, ["d0", tail]] : null],
        [`film and a look-alike with a name of set ${order}`, [...files(), post(film)], [...repaired, file, ["d0", tail]]],
        [`incomplete look-alike with a name of set ${order}`, files(lostTail), null]];
    }),
    // All that arrived is what the set and the film give for it. The checksum of the poster shows that
    // the lost bytes are too. Without it, the volume and a file with other lost bytes look the same.
    ...[0, 1, 2].flatMap((lost) => [true, false].flatMap((summed) => {
      const [suffix, sums] = summed ? [" with a checksum", Array(3).fill(crc32(volume[1]))] : ["", undefined];
      const damaged = () => post(volume[1], { name: volume[0], sizes: sliceSizes, lost, sums });
      return [[`volume without article ${lost}${suffix}`, [post(film, { ...lostTail, name: "film.bin" }), parity()[0], damaged()], ...summed ? [repaired] : unchecked(volume[0])],
        [`whole film and a volume without article ${lost}${suffix}`, [post(film), parity()[0], damaged()], ...summed ? [repaired] : unchecked(volume[0])]];
    })),
    // The extra post has the same name as an existing volume, so it remains ambiguous.
    ["other data after a slice", [post(film), ...parity(), post(Buffer.concat([volume[1].subarray(0, 5_500), lone.subarray(0, volume[1].length - 5_500)]),
      { name: volume[0], sizes: [4_500, 1_000, volume[1].length - 5_500], lost: 2 })], null],
    // The checksum of the whole file can be on any article, before or after the lost one. `w` is that
    // checksum, `o` the one of another file, `p` the one of the article and `-` none.
    ...[["www", 2, true], ["w--", 2, true], ["-w-", 2, true], ["pw-", 2, true], ["w--", 1, true], ["--w", 1, true],
      ["www", 1, true], ["-w-", 0, true], ["--w", 0, true], ["--w", 2, false], ["wo-", 2, false], ["w-o", 1, false], ["ppp", 2, false],
    ].flatMap(([marks, lost, known]) => {
      const other = lost === 2 ? Buffer.concat([volume[1].subarray(0, 5_500), lone.subarray(0, volume[1].length - 5_500)])
        : foreign(volume[1], sliceSizes, lost);
      const files = (body) => [post(film), ...parity(), post(body, { name: volume[0], sizes: sliceSizes, lost, raw: true,
        sums: [...marks].map((mark, number) => {
          const start = [0, 4_500, 5_500][number];
          return { w: crc32(body), o: 0x12345678, p: crc32(body.subarray(start, start + sliceSizes[number])) }[mark];
        }) })];
      return [[`volume without article ${lost} and checksums ${marks}`, files(volume[1]), known ? repaired : null],
        // The pairs that nothing tells apart are above, without a checksum.
        ...known ? [[`other data in article ${lost} and checksums ${marks}`, files(other), null]] : []];
    }),
    ["scrambled film with a checksum on its second article",
      [post(film, { ...lostStart, sums: [undefined, crc32(film)], raw: true }), ...parity()], repaired],
    ...[[film, repaired], [otherStart, null]].map(([body, expected]) => [`${expected ? "film" : "look-alike"} with a checksum on its second article`,
      [post(body, { ...lostStart, name: "film.bin", sums: [undefined, crc32(body)], raw: true }), ...parity()], expected]),
    ["named film with two checksums", [post(film, { ...lostStart, name: "film.bin", sums: [undefined, crc32(film), 0x12345678], raw: true }), ...parity()], null],
    ["film with two checksums", [post(film, { ...lostStart, sums: [undefined, crc32(film), 0x12345678], raw: true }), ...parity()], null],
    // The other data is lost too. The article after it has the checksum, or the length is not that of packets.
    ...[["another checksum", [4_500, 1_000, 3_000, 732], true], ["another length", [4_500, 1_000, 3_736], false]].map(([place, sizes, summed]) => {
      const body = Buffer.concat([volume[1].subarray(0, 5_500), lone.subarray(0, 3_000), volume[1].subarray(8_500), Buffer.alloc(summed ? 0 : 4)]);
      return [`lost other data after a slice, ${place}`, [post(film), ...parity(),
        post(body, { name: volume[0], sizes, lost: 2, whole: summed ? body : undefined })], null];
    }),
    ["other data in a slice without a header", [post(film), parity()[0], post(Buffer.concat([volume[1].subarray(0, 5_500), changed(volume[1], 6_001).subarray(5_500)]),
      { name: volume[0], sizes: [4_500, 1_000, volume[1].length - 5_500], lost: 1 })], null],
    // Packet boundaries and the set ID say nothing about the bytes inside a packet.
    ...[false, true].flatMap((damaged) => [
      ["a 1 MiB slice", hugeIndex, huge, hugeSizes, "holiday.bin", interior],
      ["most of a slice", largeIndex, large, largeVolume.sizes, "holiday.bin", interior],
      ["a part of a slice", largeIndex, large, largeVolume.sizes, "suspect.vol0+1.par2", [3]],
      ["the first of two slices", index[1], volume[1], smallSizes, "suspect.vol0+2.par2", [3]],
    ].flatMap(([place, set, genuine, sizes, name, articles]) => {
      const [body, state] = [foreign(genuine, sizes, ...articles), damaged ? "damaged" : "whole"];
      return [
        [`other data in ${place} beside a ${state} film`, beside(set, genuine, damaged, body, { name, sizes }), [...repaired, [name, body]]],
        // What arrived contradicts the packet. The gap does not excuse it.
        ...damaged ? [] : [[`other data in ${place} and a lost article`, beside(set, genuine, damaged, body, { name, sizes, lost: 6 }), null]],
        [`lost article in ${place} beside a ${state} film`, beside(set, genuine, damaged, genuine, { name, sizes, lost: 3, whole: genuine }), repaired],
        ...damaged ? [] : [[`lost article in ${place} without a checksum`, beside(set, genuine, damaged, genuine, { name, sizes, lost: 3 }), ...unchecked(name)]],
      ];
    })),
    ["other data in a slice and a lost article beside a damaged film", beside(largeIndex, large, true, foreign(large, largeVolume.sizes, 3),
      { name: "suspect.vol0+1.par2", sizes: largeVolume.sizes, lost: 6 }), null],
    ...[true, false].map((summed) => [`lost part of the block checksums${summed ? "" : " and no checksum"}`, beside(largeIndex, large, false, large,
      { name: "suspect.vol0+1.par2", sizes: checksumSizes, lost: 1, whole: summed ? large : undefined }), ...summed ? [repaired] : unchecked("suspect.vol0+1.par2")]),
    ["lost part of other block checksums", beside(largeIndex, large, false, changed(large, large.length - 1),
      { name: "suspect.vol0+1.par2", sizes: checksumSizes, lost: 1 }), null],
    ...[-1, 1].map((lost) => [`other data in a slice beside an archive${lost < 0 ? "" : " and a lost article"}`,
      [post(zip[1], { name: zip[0] }), post(par2Index([zip], 4_096), { name: "zip.par2" }),
        post(foreign(zipVolume, zipSizes, 2), { name: "zip.vol0+1.par2", sizes: zipSizes, lost })],
      lost < 0 ? [["inside/inside.txt", inside[1]], ["zip.vol0+1.par2", foreign(zipVolume, zipSizes, 2)]] : null, "3"]),
    // A lost article can hold the end of one packet, whole packets, and the start of one more.
    ...[3_000, 5_000].flatMap((size) => articles(woven, size).flatMap((_, lost) => [false, true].map((damaged) => [
      `interleaved volume without article ${lost} of ${size} beside a ${damaged ? "damaged" : "whole"} film`,
      wovenLost(size, lost, damaged, woven, articles(woven, size).map(() => crc32(woven))), repaired]))),
    // The lost article differs, or it does not. Nothing that arrived shows which.
    ...[woven, foreign(woven, articles(woven, 3_000), 1)].map((body) => [
      `interleaved ${body === woven ? "volume" : "other data"} without article 1 and no checksum`, wovenLost(3_000, 1, false, body), ...unchecked("suspect.vol0+2.par2")]),
    ...[1, 3].map((lost) => [`interleaved volume without article ${lost} and another byte beside it`,
      wovenLost(3_000, lost, false, changed(woven, lost * 3_000 - 1)), null]),
    // The poster gave the checksum of the whole file.
    ...[0, 1, 2].map((lost) => [`interleaved volume without article ${lost} and its checksum`,
      wovenLost(3_000, lost, true, woven, [,,, crc32(woven)]), repaired]),
    ["interleaved volume without article 1 and another checksum",
      wovenLost(3_000, 1, false, changed(woven, 3_100), [,,, crc32(changed(woven, 3_100))]), null],
    // Only the lost article holds other bytes, and the checksum of the whole file shows it.
    ...[
      ["a 1 MiB slice", hugeIndex, huge, hugeSizes, 6, "holiday.bin"],
      ["most of a slice", largeIndex, large, largeVolume.sizes, 6, "suspect.vol0+1.par2"],
      ["the first of two slices", index[1], volume[1], smallSizes, 2, "holiday.bin"],
      ["the block checksums", largeIndex, large, checksumSizes, 1, "suspect.vol0+1.par2"],
    ].flatMap(([place, set, genuine, sizes, lost, name]) => {
      const body = foreign(genuine, sizes, lost);
      return [[`other data only in the lost article of ${place}`,
        beside(set, genuine, false, body, { name, sizes, lost, whole: body }), null],
      [`lost article in ${place} with its checksum`,
        beside(set, genuine, true, genuine, { name: "suspect.vol0+1.par2", sizes, lost, whole: genuine }), repaired]];
    }),
    // The set of this volume is the only one that describes the note.
    ["volume of another set", [post(film), ...parity(), post(noteSet, { name: "swap.vol2+1.par2" })], [...repaired, note]],
    ...[["first", 0], ["last", 8]].flatMap(([place, lost]) => [true, false].map((summed) => [
      `large volume without its ${place} article${summed ? "" : " and no checksum"}`, [post(film), post(largeIndex, { name: "large.par2" }),
        post(large, { ...largeVolume, lost, sums: summed ? Array(9).fill(crc32(large)) : undefined })], ...summed ? [repaired] : unchecked(largeVolume.name)])),
    // The only volume of another set lost its first packet. It must not hide the set of the film.
    ...[true, false].map((summed) => [`damaged volume of another set${summed ? "" : " and no checksum"}`,
      [post(noteSet, { name: "note.par2", sizes: [200, noteSet.length - 200], lost: 0, whole: summed ? noteSet : undefined }), post(note[1], { name: note[0] }),
        post(film, { ...lostTail, name: "film.bin" }), ...parity()], ...summed ? [[...repaired, note]] : unchecked("note.par2", [...repaired, note])]),
    // The end of the index holds packets that the volume has too.
    ...[true, false].map((summed) => [`PAR2 index without its end${summed ? "" : " and no checksum"}`, [post(film), post(index[1],
      { name: index[0], sizes: [index[1].length - 100, 100], lost: 1, sums: summed ? [crc32(index[1])] : undefined }), parity()[1]], ...summed ? [repaired] : unchecked(index[0])]),
    // Only the index has another copy of the last packet, so without it the lost bytes are unknown.
    ...[true, false].map((copied) => [`volume without its end${copied ? "" : " and no index"}`, [post(film), ...copied ? [parity()[0]] : [],
      post(volume[1], { name: volume[0], sizes: [volume[1].length - 40, 40], lost: 1, sums: [crc32(volume[1])] })], copied ? repaired : null]),
    // A wholly missing recovery post is reported by its name.
    ["lost PAR2 index", [post(film), post(index[1], { name: index[0], lost: 0 }), parity()[1]], ...unchecked(index[0])],
    ["lost checksum", [post(note[1], { sizes: [2_000, 4_000], lost: 1, whole: note[1] }),
      post(par2Index([note], 8_192, true), { name: "note.par2" })], null],
  ]) {
    const nzb = `<nzb><head></head>${files.join("")}</nzb>`;
    if (expected) {
      await published(`PAR2 ${name} ${fetched}`, nzb, expected, pp && { pp }, notice);
      continue;
    }
    const id = await addIndex(`PAR2 ${name} ${fetched}`, nzb, 0, { pp: "1" });
    const result = await finished(id);
    assert.equal(result.status, "Failed", `${name}: a job that could hide a file must fail`);
    assert.match(result.fail_message, /without usable recovery data|needs more recovery data/, name);
    assert.deepEqual((await bucket.list({ prefix: `tv/PAR2 ${name} ${fetched}-${id}` })).objects, []);
  }
  // The first article has the checksum. The download is interrupted after its first part is saved,
  // and an article of the second part is lost.
  const [longIndex, long] = [false, true].map((recovery) => par2Index(repaired, 18 * 1024 * 1024, recovery));
  const longSizes = articles(long, 1_000_000);
  // A copy of a long film, with the checksum of that film. Another byte came before or after the interruption.
  const longFilm = ["film.bin", Buffer.from(long).map((byte, at) => byte ^ (at % 249 + 1))];
  const longSet = par2Index([longFilm], 1024 * 1024);
  const besideVolume = [film, longIndex, "film.vol0+1.par2"];
  const besideFilm = [longFilm[1], longSet, "holiday.bin"];
  for (const [title, body, last, expected, [whole, set, label], given = body] of [
    ["volume", long, undefined, film, besideVolume],
    ["other data", foreign(long, longSizes, 17), undefined, null, besideVolume],
    ["volume with two checksums", long, 0x12345678, null, besideVolume],
    ["copy", longFilm[1], undefined, longFilm[1], besideFilm],
    ["other start", changed(longFilm[1], 100), undefined, null, besideFilm, longFilm[1]],
    ["other end", changed(longFilm[1], long.length - 100), undefined, null, besideFilm, longFilm[1]],
    ["copy with two checksums", longFilm[1], 0x12345678, null, besideFilm],
  ]) {
    const name = `PAR2 resumed ${title} ${fetched}`;
    const first = `<damaged-start-${posted}-0>`;
    const start = calls.length;
    const file = post(body, { name: label, sizes: longSizes, lost: 17, sums: Object.assign([crc32(given)], { [longSizes.length - 1]: last }) });
    const id = await addIndex(name, `<nzb><head></head>${file}${post(whole, { name: "film.bin", sizes: articles(whole, 1_000_000) })}${post(set, { name: "film.par2" })}</nzb>`, 0, { pp: "1" });
    const result = await finished(id);
    assert.equal(calls.slice(start).filter(([article]) => article === first).length, 1, `${name} continues from its checkpoint`);
    await until(() => observations.some((line) => line.includes(`fixture interrupted ref: 'j-${id}'`)));
    const { objects } = await bucket.list({ prefix: `tv/${name}-${id}` });
    assert.equal(result.status, expected ? "Completed" : "Failed", `${name}: ${result.fail_message}`);
    assert.deepEqual(objects.map(({ key }) => key.split("/").pop()), expected ? ["film.bin"] : []);
    if (expected) assert.ok(expected.equals(Buffer.from(await (await bucket.get(objects[0].key)).arrayBuffer())), name);
  }
  // Only its bytes show that a file is a volume, so all of it is downloaded. On demand, that is after the film.
  for (const [title, set, body, sizes] of [
    ["one slice", largeIndex, large, largeVolume.sizes],
    ["two slices", index[1], volume[1], smallSizes],
  ]) {
    const start = calls.length;
    const id = `<damaged-start-${posted}-`;
    const recovery = post(body, { name: "set.vol0+2.par2", sizes });
    const source = `<damaged-start-${posted}-0>`;
    await published(`PAR2 ${title} ${fetched}`,
      `<nzb><head></head>${recovery}${post(film)}${post(set, { name: "set.par2" })}</nzb>`, repaired);
    const fetches = calls.slice(start).map(([article]) => article);
    const articles = fetches.filter((article) => article.startsWith(id)).map((article) => Number(article.slice(id.length, -1)));
    assert.deepEqual([...new Set(articles)].sort((a, b) => a - b), sizes.map((_, number) => number), title);
    if (fetched === "needed") {
      assert.ok(fetches.findIndex((article) => article.startsWith(id)) > fetches.indexOf(source), title);
    }
  }
}

async function publicationJournalSmoke(db, bucket, staging, settings) {
  const saved = settings.output;
  settings.output = { ...saved, direct_unpack: false, flat: true, deobfuscate: false };
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await save();
  const baseline = shard === "publication-journal" && process.env.PUBLICATION_JOURNAL_BASELINE === "1";
  const modes = baseline ? ["paired"] : ["paired", "journal", "write", "inline", "cancel"];
  const digest = (body) => createHash("sha256").update(body).digest("hex");
  let paired;
  for (const mode of modes) {
    const inline = mode === "inline";
    const expected = Object.fromEntries(Array.from({ length: inline ? 1 : 7 }, (_, index) => {
      const article = `publication-journal-${mode}-${index}`;
      const path = `member-${index}.txt`;
      const body = Buffer.from(`Output manifest fixture ${index}\n`);
      parts.set(`<${article}>`, inline ? [path, body] : [`fixture-${index}.zip`, storedZip([[path, body]])]);
      return [path, digest(body)];
    }));
    const name = `Publication journal ${mode}`;
    const ids = Object.keys(expected).map((_, index) => `publication-journal-${mode}-${index}`);
    const id = await add(name, ids, 0, "", { pp: "3" });
    const root = `tv/${name}-${id}-1/`;
    if (mode === "cancel") {
      await until(() => publicationJournalProofs.get(id)?.some(({ waiting }) => waiting));
      await arr("cancel_pp", { value: id }, { method: "POST" });
    }
    const result = await finished(id);
    await until(async () => (await db.prepare("SELECT cleanup FROM jobs WHERE id = ?").bind(id).first("cleanup")) === 0);
    const proofs = publicationJournalProofs.get(id).filter(({ waiting }) => !waiting);
    const successful = proofs.at(-1);
    const [first] = proofs;
    const objects = (await bucket.list({ prefix: root })).objects;
    const published = Object.fromEntries(await Promise.all(objects.map(async ({ key }) => [
      key.slice(root.length), digest(Buffer.from(await (await bucket.get(key)).arrayBuffer())),
    ])));
    if (mode === "cancel") {
      assert.equal(result.status, "Failed", result.fail_message);
      assert.equal(result.fail_message, "Post-processing cancelled");
      assert.deepEqual(published, {});
      assert.equal(first.manifests.length, 1);
      assert.deepEqual(first.pending, paired.pending);
    } else {
      assert.equal(result.status, "Completed", result.fail_message);
      assert.deepEqual(published, expected);
    }
    if (mode === "paired") {
      assert.equal(proofs.length, 1);
      assert.deepEqual(first.journal, baseline ? Array(8).fill(1) : [8]);
      assert.equal(first.manifests.length, 8);
      assert.equal(first.r2.put, 8);
      assert.deepEqual(first.pending, first.manifests.map(([key]) => [key, null]));
      paired = first;
      if (shard === "publication-journal") {
        console.log(JSON.stringify({ case: "paired", ...paired, published }));
      }
    } else if (mode === "inline") {
      assert.deepEqual(proofs.map(({ journal, completed }) => [journal, completed]), [[[1], false], [[], true]]);
      assert.equal(first.fault, "checkpoint");
      assert.equal(first.manifests.length, 1);
      assert.equal(successful.r2.put, undefined);
      assert.equal(successful.r2.get > 0, true);
    } else if (mode !== "cancel") {
      assert.deepEqual(proofs.map(({ journal, completed }) => [journal, completed]), [[[8], false], [[8], true]]);
      assert.equal(first.fault, mode);
      assert.equal(first.r2.put ?? 0, mode === "journal" ? 0 : 3);
      assert.deepEqual(first.pending, mode === "journal" ? [] : paired.pending);
      assert.deepEqual(first.manifests, mode === "journal" ? [] : paired.manifests.slice(0, 2));
      assert.deepEqual(successful.manifests, paired.manifests);
      assert.deepEqual(successful.r2, paired.r2);
    }
    assert.deepEqual((await staging.list({ prefix: `_staging/${id}-` })).objects, []);
    assert.equal(await db.prepare("SELECT count(*) FROM staging_uploads WHERE job_id = ?").bind(id).first("count(*)"), 0);
    publicationJournalProofs.delete(id);
    if (mode !== "paired" && shard === "publication-journal") console.log(JSON.stringify({ case: mode, proofs, published }));
  }
  settings.output = saved;
  await save();
}

async function extractedScopeSmoke(bucket, staging, settings) {
  const saved = settings.output;
  settings.output = { ...saved, verify_extracted_parity: true };
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await save();
  const standalone = shard === "extracted-scopes";
  const count = standalone ? extractedScopeFiles : 8;
  const digest = (body) => createHash("sha256").update(body).digest("hex");
  const covered = Array.from({ length: count }, (_, position) => {
    const body = Buffer.alloc(96, position % 251);
    body.writeUInt32LE(position);
    return [`file-${String(position).padStart(3, "0")}.bin`, body];
  });
  const members = [
    ...covered.map(([name, body]) => [`content/${name}`, body]),
    ["content/files.par2", par2Index(covered)],
    ["repair/ALPHA.BIN", parts.get("<alpha>")[1]],
    ["repair/set.par2", parts.get("<par2>")[1]],
    ["repair/set.vol1+3.par2", parts.get("<recovery>")[1]],
  ];
  const name = `Extracted scopes ${count}`;
  parts.set("<extracted-scopes>", ["extracted-scopes.zip", storedZip(members)]);
  const id = await add(name, ["extracted-scopes"], 0, "", { pp: "3" });
  const result = await finished(id);
  assert.equal(result.status, "Completed", result.fail_message);
  const prefix = `tv/${name}-${id}-1/`;
  const { objects } = await bucket.list({ prefix });
  const actual = Object.fromEntries(await Promise.all(objects.map(async ({ key }) => [
    key.slice(prefix.length), digest(Buffer.from(await (await bucket.get(key)).arrayBuffer())),
  ])));
  const expected = Object.fromEntries([
    ...covered.map(([file, body]) => [`content/${file}`, body]),
    ["repair/ALPHA.BIN", Buffer.from("12345678abcdefghZ")],
    ["repair/beta.bin", Buffer.from("ABCDEFGHijk")],
  ].map(([path, body]) => [`extracted-scopes/${path}`, digest(body)]));
  assert.deepEqual(actual, expected);
  assert.deepEqual((await staging.list({ prefix: `_staging/${id}-` })).objects, []);
  const attempts = extractedScopeReads.get(id);
  assert.deepEqual(attempts.map(({ completed }) => completed), [true]);
  const [{ batched, paged }] = attempts;
  if (process.env.EXTRACTED_SCOPES_BASELINE !== "1") {
    assert.equal(batched, Math.ceil(members.length / 99), "one batched read per 99 extracted files");
    assert.ok(paged <= 2, `only the target scope reset pages the journal (${paged})`);
  }
  extractedScopeReads.delete(id);
  settings.output = saved;
  await save();
  if (standalone) console.log(JSON.stringify({ files: members.length, batched, paged, outputs: actual }));
}

async function extractedParitySmoke(bucket, staging, settings) {
  const { output, reject_duplicates } = settings;
  settings.output = { ...output, verify_extracted_parity: true };
  settings.reject_duplicates = false;
  const save = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const digest = (body) => createHash("sha256").update(body).digest("hex");
  const fixture = (article) => parts.get(`<${article}>`)[1];
  const changed = (body, change) => { const copy = Buffer.from(body); change(copy); return copy; };
  const headless = (body) => changed(body, (copy) => copy.fill(0, 0, 64));
  const headed = (body) => changed(body, (copy) => copy.fill(0, 64));
  const renamed = (body) => changed(body, (copy) => { copy[32] ^= 1; });
  const [alpha, beta] = [["alpha.bin", fixture("alpha-good")], ["beta.bin", fixture("beta-good")]];
  const damaged = ["alpha.bin", fixture("alpha")];
  const index = ["set.par2", fixture("par2")];
  const recovery = ["set.vol1+3.par2", fixture("recovery")];
  const changedFile = ([name, body]) => [name, changed(body, (copy) => { copy[0] ^= 1; })];
  const blank = ([name, body]) => [name, Buffer.alloc(body.length)];
  const other = [["a.bin", sharedBytes], ["a.par2", fixture("shared-a-par2")]];
  const shared = [alpha, [recovery[0], headless(recovery[1])], other[0], ["set.par2", other[1][1]]];
  const note = ["note.txt", Buffer.from("a file that no PAR2 set describes")];
  const inside = (directory, files) => files.map(([name, body]) => [`${directory}/${name}`, body]);
  const inner = ["inner.txt", Buffer.from("a file inside the container")];
  const disc = ["disc.bin", storedZip([inner, ["inner.par2", par2Index([inner], 64)]])];
  const [small, large] = [par2Index([other[0]]), par2Index([other[0]], 8192)];
  const extra = ["extra.bin", Buffer.from("bytes that only a PAR2 set can rebuild")];
  const mixed = [firstPacket(par2Index([extra], 4096, true), "RecvSlic"), firstPacket(other[1][1], "FileDesc")];
  // Every Main packet of the recovery volume is damaged. Its packet lengths lead to its end, until one of
  // the breaks cuts that chain.
  const mainless = changed(recovery[1], (copy) => {
    for (let at = 0; (at = copy.indexOf("PAR 2.0\0Main", at, "latin1")) >= 0; at += 16) copy[at + 16] ^= 1;
  });
  const misled = (body) => changed(body, (copy) => other[1][1].copy(copy, 32, 32, 48));
  const second = Number(recovery[1].readBigUInt64LE(8));
  const breaks = {
    "first length": (body) => changed(body, (copy) => { copy[8] ^= 4; }),
    "first magic": (body) => changed(body, (copy) => { copy[0] ^= 1; }),
    "second length": (body) => changed(body, (copy) => { copy[second + 8] ^= 4; }),
    "second magic": (body) => changed(body, (copy) => { copy[second] ^= 1; }),
    "last byte": (body) => body.subarray(0, -1),
  };
  const verdicts = {};
  const mismatches = [];
  // Cut so early that nothing of the copy is left. The header names a set that is checked.
  const leadless = ["cut in the header", "cut after the header", "cut before the copy", "cut before copied packet 0"];
  for (const [label, members, expected, keep_parity = false] of [
    ["two shared sets", shared, [alpha, beta, other[0]]],
    ["replace shared", shared, null],
    ["same ID in damaged first header", [
      other[0], ["set.par2", other[1][1]], alpha,
      [recovery[0], changed(recovery[1], copy => other[1][1].copy(copy, 32, 32, 48))],
    ], [alpha, beta, other[0]]],
    ["two sets in one volume", [other[0], alpha, ["both.par2", Buffer.concat([other[1][1], recovery[1]])]], [alpha, beta, other[0]]],
    ["one block that holds an index", [disc, ["disc.par2", par2Index([disc])], ["disc.vol0+1.par2", par2Index([disc], 4096, true)]], [disc]],
    ...[["first", mixed], ["last", mixed.toReversed()]].map(([order, packets]) => [`slice ${order} in a volume of another set`,
      [...other, ["combined.par2", Buffer.concat(packets)], ["extra.par2", par2Index([extra])]], [other[0], extra]]),
    ...damagedCopies(disc[1], par2Index([disc], 4096, true)).map(([damage, body, { framed }]) => [`copy ${damage}`,
      [disc, ["disc.par2", par2Index([disc])], ["disc.vol0+1.par2", body]],
      damage.startsWith("cut") && !framed && !leadless.includes(damage) || ["flipped magic", "flipped length"].includes(damage) ? "fails" : [disc]]),
    ...Object.entries(furtherSets(other[0], extra)).map(([label, [body, posted]]) => [`further set, ${label}`,
      [...posted, ["further.par2", body]], label.endsWith("file missing") ? [...posted, extra] : posted]),
    ["refused further set, file missing", [other[0], ["refused.par2", conflictingFurtherSet(other[0], extra)]], null],
    ["refused further set, file present", [other[0], extra, ["refused.par2", conflictingFurtherSet(other[0], extra)]], [other[0], extra]],
    ["damaged Main type on second index of checked file", [other[0], ["a.par2", small],
      ["b.par2", changed(large, (copy) => { copy[48] ^= 1; })]], [other[0]]],
    ["damaged Main type on second index with missing file", [other[0], ["a.par2", small],
      ["b.par2", changed(par2Index([other[0], extra], 8192), (copy) => { copy[48] ^= 1; })]], null],
    ["further set, overlap, first file damaged", [changedFile(other[0]), extra, ["further.par2", Buffer.concat([
      par2Index([other[0]], 4096, true), par2Index([other[0], extra], 4096, true)])]], [other[0], extra]],
    ["further set, overlap, first file damaged and second missing", [changedFile(other[0]), ["further.par2", Buffer.concat([
      par2Index([other[0]], 4096, true), par2Index([other[0], extra], 4096, true)])]], [other[0], extra]],
    ["overlapping sets in two volumes", [other[0], extra, ["a.par2", small], ["b.par2", par2Index([other[0], extra])]], [other[0], extra]],
    ["two sets of one file in one volume", [other[0], ["a.par2", Buffer.concat([small, large])]], [other[0]]],
    ["two sets of one file in two volumes", [other[0], ["a.par2", small], ["b.par2", large]], [other[0]]],
    ["two sets that name different files the same", [other[0], ["a.par2", Buffer.concat([small, par2Index([["a.bin", note[1]]])])]], [other[0]]],
    ["no Main packet beside checked files", [...other,
      [recovery[0], withoutMain(changed(recovery[1], (copy) => other[1][1].copy(copy, 32, 32, 48)))]], null],
    ["damaged Main packets beside checked files", [...other, [recovery[0], misled(mainless)]], null],
    ...[["nothing", (body) => body], ...Object.entries(breaks)].map(([place, damage]) => [`damaged Main packets and ${place} damaged beside their index`,
      [alpha, beta, index, [recovery[0], damage(mainless)]], [alpha, beta]]),
    ["no Main packet beside its index", [alpha, index, [recovery[0], withoutMain(headless(recovery[1]))]], [alpha, beta]],
    ["recovery volume lost its first packet", [alpha, index, [recovery[0], headless(recovery[1])]], [alpha, beta]],
    ["recovery volume has a wrong set ID", [alpha, index, [recovery[0], renamed(recovery[1])]], [alpha, beta]],
    ["index lost its first packet", [damaged, beta, [index[0], headless(index[1])], recovery], [alpha, beta]],
    ["only volume lost its first packet", [alpha, [recovery[0], headless(recovery[1])]], [alpha, beta]],
    ["unreadable volume beside checked files", [alpha, beta, index, blank(recovery)], [alpha, beta]],
    ["unreadable volume kept", [alpha, beta, index, blank(recovery)], [alpha, beta, index, blank(recovery)], true],
    ["unreadable volume beside another file", [alpha, beta, index, blank(recovery), note], null],
    ["no readable volume", [damaged, beta, blank(index), blank(recovery)], null],
    ["empty volume", [damaged, beta, [index[0], Buffer.alloc(0)]], null],
    ["one set unreadable", [damaged, beta, blank(index), ...other], null],
    ["only a header left, its set checked", [alpha, beta, index, [recovery[0], headed(recovery[1])]], [alpha, beta]],
    ["only a header left, its set lost", [...other, alpha, [recovery[0], headed(recovery[1])]], null],
    ["only a header left, its set lost, all files covered", [...other, [recovery[0], headed(recovery[1])]], null],
    ["one directory unreadable", [...inside("bad", [damaged, beta, blank(index)]), ...inside("good", other)], null],
    ["one directory checked", [...inside("good", [alpha, beta, index, blank(recovery)]), note],
      [...inside("good", [alpha, beta]), note]],
    ["no PAR2", [damaged, note], [damaged, note]],
  ]) {
    settings.output.keep_parity = keep_parity;
    await save();
    const name = `Extracted PAR2 ${label}`;
    parts.set("<extracted-parity>", ["pack.zip", storedZip(members)]);
    const id = await add(name, ["extracted-parity"], 0, "", { pp: "3" });
    const result = await finished(id);
    const prefix = `tv/${name}-${id}-1/pack/`;
    const { objects } = await bucket.list({ prefix: `tv/${name}-${id}` });
    const files = (list) => Object.fromEntries(list.map(([path, body]) => [path, digest(body)]).toSorted());
    const actual = files(await Promise.all(objects.map(async ({ key }) => [
      key.slice(prefix.length), Buffer.from(await (await bucket.get(key)).arrayBuffer()),
    ])));
    verdicts[label] = { status: result.status, message: result.fail_message, files: Object.keys(actual) };
    try {
      const outputs = Array.isArray(expected) ? expected : [];
      assert.equal(result.status, Array.isArray(expected) ? "Completed" : "Failed", result.fail_message);
      if (label === "replace shared") {
        assert.ok(stagedChangeReads.get(id)?.some(attempt => attempt.changed));
        stagedChangeReads.delete(id);
        assert.equal(result.fail_message, "staged object changed after it was written");
      } else if (!expected) {
        assert.match(result.fail_message, /extracted PAR2 data is damaged and leaves files unchecked/);
      }
      assert.deepEqual(actual, files(outputs));
      assert.deepEqual((await staging.list({ prefix: `_staging/${id}-` })).objects, []);
    } catch (error) {
      mismatches.push(`${label}: ${error.message}`);
    }
  }
  Object.assign(settings, { output, reject_duplicates });
  await save();
  if (shard === "extracted-scopes") console.log(JSON.stringify(verdicts, null, 2));
  assert.deepEqual(mismatches, []);
}

const publishClaim = (db, bucket, settings) => publishClaimSmoke({
  add, finished, until, arr, parts, storedZip, db, bucket, final, proofs: publishClaimProofs, settings,
  save: () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) }), configKey, shard,
});

const promisedBytes = (bucket, staging, settings) => promisedBytesSmoke({
  addIndex, api, bucket, crc32, film, finished, par2Index, parts, rawFrames, settings, stagedHeads, staging, storedZip, yencFrame,
  save: () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) }),
});

async function archiveSmoke(db, bucket, staging, runSweep, existingSettings) {
  const settings = existingSettings ?? await fixtureSettings();
  const signingSecret = existingSettings
    ? settings.webhooks.find(({ name }) => name === "finished").secret
    : await configureAutomationFixtures(db, settings);
  const saveSettings = () => api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await signatureSmoke(bucket, settings);
  await sfvManifestSmoke(bucket, staging, settings);
  await publicationJournalSmoke(db, bucket, staging, settings);
  await publishClaim(db, bucket, settings);

  const defaults = structuredClone(settings.output);
  const savedPasswords = settings.passwords;
  settings.passwords = [];
  await archiveCatalogSmoke(db, bucket, staging, settings);
  settings.output = { ...defaults, deobfuscate: true };
  await saveSettings();
  parts.set("<direct-destination>", ["direct.zip", storedZip([["message.txt", empty], ["zero.txt", Buffer.alloc(0)]])]);
  const publishStart = par2Requests.length;
  const directDestination = await add("Archive to destination", ["direct-destination"], 0, "", { pp: "3" });
  const destinationResult = await finished(directDestination);
  assert.equal(destinationResult.status, "Completed", destinationResult.fail_message);
  assert.ok(destinationResult.stage_log.some(({ name }) => name === "Publishing"));
  assert.ok(destinationResult.stage_log.every(({ name }) => name !== "Extracting archives" && name !== "Direct Unpack"));
  assert.equal(await (await bucket.get(`tv/Archive to destination-${directDestination}-1/direct/message.txt`)).text(), empty.toString());
  assert.equal((await bucket.head(`tv/Archive to destination-${directDestination}-1/direct/zero.txt`)).size, 0);
  assert.equal((await staging.list({ prefix: `_staging/${directDestination}-` })).objects.length, 0);
  assert.ok(par2Requests.slice(publishStart).includes("/publish"), "stored ZIP members are copied part by part");
  assert.deepEqual(composeCalls, []);

  const repairWorker = await mf.getWorker("repair");
  const streamKey = "fixture/streamed-part";
  const sourceA = "_staging/streamed-part/a";
  const sourceB = "_staging/streamed-part/b";
  const upload = await bucket.createMultipartUpload(streamKey);
  const firstRange = Buffer.concat([Buffer.alloc(1024 * 1024, 0x61), Buffer.from("def")]);
  await staging.put(sourceA, Buffer.concat([Buffer.from("x"), firstRange]));
  await staging.put(sourceB, "ghi");
  const namespace = await mf.getDurableObjectNamespace("LANES", "control");
  const publishLane = namespace.get(namespace.idFromName("publish/streamed-part/0"));
  const streamPart = (ranges, worker = repairWorker) => worker.fetch("https://internal/publish", {
    method: "POST",
    headers: { "x-request-id": "j-0123456789abcdef0123" },
    body: JSON.stringify({
      key: streamKey, upload_id: upload.uploadId, number: 1, ranges, coalesce_reads: true,
    }),
  });
  const ranges = [
    { key: sourceA, offset: 1, length: 1024 * 1024 },
    { key: sourceA, offset: 1 + 1024 * 1024, length: 3 },
    { key: sourceB, offset: 0, length: 3 },
  ];
  const shortPart = await streamPart([ranges[0], { ...ranges[1], length: 4 }, ranges[2]]);
  assert.equal(shortPart.status, 502);
  await shortPart.text();
  const streamedPart = await streamPart(ranges, publishLane);
  assert.equal(streamedPart.status, 200);
  const { etag: streamedEtag, crc32: streamedCrc } = await streamedPart.json();
  const expectedPart = Buffer.concat([firstRange, Buffer.from("ghi")]);
  assert.equal(streamedCrc, crc32(expectedPart));
  await upload.complete([{ partNumber: 1, etag: streamedEtag }]);
  assert.deepEqual(Buffer.from(await (await bucket.get(streamKey)).arrayBuffer()), expectedPart);
  const closedPart = await streamPart(ranges);
  assert.equal(closedPart.status, 502);
  await closedPart.text();
  await staging.delete([sourceA, sourceB]);
  await bucket.delete(streamKey);

  const composeStart = composeCalls.length;
  const par2Before = par2Requests.length;
  const retryDeleteStart = composeProbeDeletes.length;
  const composedReadStart = earlyReads.length;
  composeProbeDeleteFailures = 1;
  const composed = await addIndex("Composed archive", spannedIndex(), 0, { pp: "3" });
  const composedResult = await finished(composed);
  assert.equal(spannedFailures, 2, "the composed archive's download resumed after a failure");
  assert.equal(composedResult.status, "Completed", composedResult.fail_message);
  const composedRoot = `tv/Composed archive-${composed}-1/spanned/spanned.bin`;
  assert.ok(Buffer.from(await (await bucket.get(composedRoot)).arrayBuffer()).equals(spannedMember));
  assert.equal(await (await bucket.get(composedRoot.replace(/spanned\.bin$/, "after.txt"))).text(), empty.toString());
  const composedCalls = composeCalls.slice(composeStart);
  assert.ok(composedCalls.includes("head"), "staged volumes are matched before copying");
  // The receipt covers the resumed volume's slices after the first. Past the partial first slice,
  // only the part spanning both volumes is read, to upload it.
  const memberOffset = 30 + "spanned.bin".length;
  const memberReads = earlyReads.slice(composedReadStart).flatMap(({ reads }) => reads)
    .filter(({ key, offset, length }) => key === `_staging/${composed}-d0/file` && offset + length >= partBytes)
    .map(({ offset, length }) => [offset, length]);
  const spanning = 2 * partBytes + memberOffset;
  assert.deepEqual(memberReads, [[memberOffset, partBytes - memberOffset], [spanning, spannedVolumes[0][1].length - spanning]],
    "slices checksummed in the resumed receipt are not read again");
  assert.equal(composedCalls.filter((call) => call === "copy").length, 2, "parts inside one volume are copied by R2");
  assert.equal(composedCalls.filter((call) => call === "upload").length, 2);
  assert.ok(!par2Requests.slice(par2Before).includes("/publish"));
  assert.equal(composeUploads.size, 0);
  assert.equal((await staging.list({ prefix: `_staging/${composed}-` })).objects.length, 0);
  assert.equal((await bucket.list({ prefix: "_staging/compose-probe/" })).objects.length, 0);
  assert.equal((await staging.list({ prefix: "_staging/compose-probe/" })).objects.length, 0);
  const retryDeletes = composeProbeDeletes.slice(retryDeleteStart);
  assert.equal(retryDeletes.length, 2);
  assert.equal(retryDeletes[0], retryDeletes[1], "a failed delete retries the same probe");
  assert.deepEqual(composeProbeErrors, []);
  const failedDeleteStart = composeProbeDeletes.length;
  const cleanupComposeStart = composeCalls.length;
  const cleanupPar2Start = par2Requests.length;
  composeProbeDeleteFailures = 2;
  const cleanupFailed = await addIndex("Probe cleanup failed", spannedIndex("spannedcleanup"), 0, { pp: "3" });
  const cleanupResult = await finished(cleanupFailed);
  assert.equal(cleanupResult.status, "Completed", cleanupResult.fail_message);
  const failedDeletes = composeProbeDeletes.slice(failedDeleteStart);
  assert.equal(failedDeletes.length, 2);
  assert.equal(failedDeletes[0], failedDeletes[1]);
  assert.ok(await staging.head(failedDeletes[0]), "the written probe still needs cleanup");
  await until(() => composeProbeErrors.some((message) => message.includes(`STAGING for ${failedDeletes[0]}`)));
  assert.ok(!composeCalls.slice(cleanupComposeStart).includes("create"));
  assert.ok(par2Requests.slice(cleanupPar2Start).includes("/publish"));
  assert.ok(Buffer.from(await (await bucket.get(`tv/Probe cleanup failed-${cleanupFailed}-1/spanned/spanned.bin`)).arrayBuffer())
    .equals(spannedMember));
  await staging.delete(failedDeletes[0]);
  composeAvailable = false;
  const refusedStart = composeCalls.length;
  const refusedPar2 = par2Requests.length;
  const refused = await addIndex("Refused composition", spannedIndex("spannedrefused"), 0, { pp: "3" });
  const refusedResult = await finished(refused);
  composeAvailable = true;
  assert.equal(refusedResult.status, "Completed", refusedResult.fail_message);
  assert.ok(composeCalls.slice(refusedStart).includes("create"), "composition is tried first");
  assert.ok(!composeCalls.slice(refusedStart).includes("copy"));
  for (const probed of [staging, bucket]) {
    assert.deepEqual((await probed.list({ prefix: "_staging/compose-probe/" })).objects.map(({ key }) => key), [],
      "a refused composition leaves no probe");
  }
  assert.ok(par2Requests.slice(refusedPar2).includes("/publish"));
  assert.ok(Buffer.from(await (await bucket.get(`tv/Refused composition-${refused}-1/spanned/spanned.bin`)).arrayBuffer())
    .equals(spannedMember));
  composeCopyStatus = 429;
  const throttledStart = composeCalls.length;
  const throttledPar2 = par2Requests.length;
  const throttled = await addIndex("Throttled composition", spannedIndex("spannedthrottled"), 0, { pp: "3" });
  const throttledResult = await finished(throttled);
  composeCopyStatus = null;
  assert.equal(throttledResult.status, "Completed", throttledResult.fail_message);
  const throttledCalls = composeCalls.slice(throttledStart);
  assert.ok(throttledCalls.includes("copy-failed"));
  assert.ok(throttledCalls.includes("abort"), "the opened upload is aborted");
  assert.ok(!throttledCalls.includes("complete"));
  assert.ok(par2Requests.slice(throttledPar2).includes("/publish"));
  assert.equal(composeUploads.size, 0);
  assert.ok(Buffer.from(await (await bucket.get(`tv/Throttled composition-${throttled}-1/spanned/spanned.bin`)).arrayBuffer())
    .equals(spannedMember));
  composeRewriteSource = true;
  const rewrittenStart = composeCalls.length;
  const rewrittenPar2 = par2Requests.length;
  const rewritten = await addIndex("Rewritten composition", spannedIndex("spannedrewritten"), 0, { pp: "3" });
  const rewrittenResult = await finished(rewritten);
  assert.equal(composeRewriteSource, false, "a volume was rewritten during the copy");
  assert.equal(rewrittenResult.status, "Completed", rewrittenResult.fail_message);
  const rewrittenCalls = composeCalls.slice(rewrittenStart);
  assert.ok(rewrittenCalls.includes("rewrite"));
  assert.ok(!rewrittenCalls.includes("complete"), "nothing is completed from a rewritten volume");
  assert.ok(par2Requests.slice(rewrittenPar2).includes("/publish"));
  assert.equal(composeUploads.size, 0);
  assert.ok(Buffer.from(await (await bucket.get(`tv/Rewritten composition-${rewritten}-1/spanned/spanned.bin`)).arrayBuffer())
    .equals(spannedMember));
  const padding = randomBytes(6 * 1024 * 1024);
  const batchIndex = (stem, names) => {
    const zip = storedZip([["padding.bin", padding], ...names.map((name) => [`${name}.txt`, name])]);
    const segments = Array.from({ length: Math.ceil(zip.length / segmentBytes) }, (_, i) => {
      const data = zip.subarray(i * segmentBytes, (i + 1) * segmentBytes);
      parts.set(`<${stem}-${i}>`, [`${stem}.zip`, data, i * segmentBytes, zip.length]);
      return `<segment bytes="${data.length}" number="${i + 1}">${stem}-${i}</segment>`;
    });
    return `<nzb><file poster="fixture" date="1" subject='"${stem}.zip" yEnc'><groups><group>alt.test</group></groups>`
      + `<segments>${segments.join("")}</segments></file></nzb>`;
  };
  composeRefuses = (objectKey) => objectKey.endsWith("/second.txt");
  const oneRefusedStart = composeCalls.length;
  const oneRefusedPar2 = par2Requests.length;
  const oneRefused = await addIndex("Partly refused composition",
    batchIndex("oneRefused", ["first", "second", "third"]), 0, { pp: "3" });
  const oneRefusedResult = await finished(oneRefused);
  composeRefuses = () => false;
  assert.equal(oneRefusedResult.status, "Completed", oneRefusedResult.fail_message);
  assert.equal(composeCalls.slice(oneRefusedStart).filter((call) => call === "complete").length, 3);
  assert.ok(par2Requests.slice(oneRefusedPar2).includes("/publish"));
  const oneRefusedRoot = `tv/Partly refused composition-${oneRefused}-1/`;
  const oneRefusedKeys = (await bucket.list({ prefix: oneRefusedRoot })).objects.map(({ key }) => key).sort();
  assert.deepEqual(oneRefusedKeys.map((key) => key.split("/").pop()),
    ["first.txt", "padding.bin", "second.txt", "third.txt"]);
  const oneRefusedFolder = oneRefusedKeys[0].slice(0, -"first.txt".length);
  assert.ok(Buffer.from(await (await bucket.get(`${oneRefusedFolder}padding.bin`)).arrayBuffer()).equals(padding));
  for (const name of ["first", "second", "third"]) {
    const object = await bucket.get(`${oneRefusedFolder}${name}.txt`);
    assert.equal(await object.text(), name);
    assert.equal(object.etag.includes("-"), name === "second", `${name}.txt written once, by its own path`);
  }
  // "failing" fails while the reply that names "pending"'s upload is still on its way. R2's S3 API
  // then refuses to write or abort that upload, so only its journaled ID lets cleanup close it.
  const pendingOpened = Promise.withResolvers();
  const peerFailed = Promise.withResolvers();
  const pendingUploads = [];
  const pendingJournaled = [];
  composeOpened = async (objectKey, id) => {
    if (!objectKey.endsWith("/pending.txt")) return;
    pendingUploads.push([objectKey, id]);
    pendingOpened.resolve();
    await peerFailed.promise;
    await setTimeout(1_000);
  };
  composeFault = async (objectKey, uploadId) => {
    if (objectKey.endsWith("/failing.txt")) {
      await pendingOpened.promise;
      peerFailed.resolve();
      return 500;
    }
    if (!uploadId || !objectKey.endsWith("/pending.txt")) return null;
    pendingJournaled.push(await db.prepare("SELECT upload_id FROM folder_objects WHERE object_key = ?")
      .bind(objectKey).first("upload_id"));
    return 500;
  };
  const batchFailed = await addIndex("Batch failure with a pending upload",
    batchIndex("batchFailed", ["failing", "pending"]), 0, { pp: "3" });
  const batchFailedResult = await finished(batchFailed);
  composeFault = async () => null;
  composeOpened = async () => {};
  assert.equal(batchFailedResult.status, "Failed");
  assert.equal(pendingUploads.length, 1);
  const [[pendingKey, pendingId]] = pendingUploads;
  assert.equal(pendingJournaled[0], pendingId, "the delayed upload ID reached the journal");
  await assert.rejects(bucket.resumeMultipartUpload(pendingKey, pendingId).uploadPart(1, "late"), /NoSuchUpload|does not exist/i,
    "cleanup closed the delayed upload");
  assert.deepEqual((await bucket.list({ prefix: `tv/Batch failure with a pending upload-${batchFailed}` })).objects, []);
  assert.equal(await db.prepare("SELECT count(*) AS total FROM final_objects WHERE job_id = ?").bind(batchFailed).first("total"), 0);
  const damagedDirect = storedZip([["message.txt", empty]]);
  damagedDirect[30 + "message.txt".length] ^= 1;
  parts.set("<direct-damaged>", ["damaged-direct.zip", damagedDirect]);
  const damagedDestination = await add("Damaged archive to destination", ["direct-damaged"], 0, "", { pp: "3" });
  const damagedResult = await finished(damagedDestination);
  assert.equal(damagedResult.status, "Failed");
  assert.match(damagedResult.fail_message, /checksum/i);
  assert.equal((await bucket.list({ prefix: `tv/Damaged archive to destination-${damagedDestination}` })).objects.length, 0);
  assert.equal((await staging.list({ prefix: `_staging/${damagedDestination}-` })).objects.length, 0);
  // Runs a job whose second archive waits, and records every output that anyone could see until the job ends.
  const watched = async (title, nzb) => {
    const gate = { reached: Promise.withResolvers(), released: Promise.withResolvers() };
    held.set("<early-second>", gate);
    const job = await addIndex(title, nzb, 0, { pp: "3" });
    const seen = new Set();
    let done = false;
    const look = async () => {
      for (const { key } of (await bucket.list({ prefix: `tv/${title}-${job}` })).objects) seen.add(key.split("/").pop());
      return seen.size;
    };
    if (nzb.includes("early-second")) {
      try {
        await Promise.race([
          gate.reached.promise,
          setTimeout(20_000, undefined, { ref: false }).then(() => { throw new Error("Second archive was not requested"); }),
        ]);
        await until(async () => await look() || await staging.head(`_staging/${job}-direct0/manifest.json`));
        assert.deepEqual([...seen], [], `${title}: the first archive is unpacked, but not visible`);
      } finally {
        gate.released.resolve();
        held.delete("<early-second>");
      }
    }
    const watcher = (async () => { while (!done) { await look(); await setTimeout(20); } })();
    const result = await finished(job).finally(() => { done = true; });
    await watcher;
    if (result.status === "Failed") {
      assert.deepEqual([...seen], [], `${title}: output was visible before the job failed`);
      assert.ok(!result.stage_log.some(({ name }) => name === "Publishing"), JSON.stringify(result.stage_log));
    }
    return [job, result];
  };
  const [early, earlyResult] = await watched("Early publication",
    index(["early-truncated-par2", "early-par2", "early-first", "early-second"]));
  assert.equal(earlyResult.status, "Completed", earlyResult.fail_message);
  assert.equal(await (await bucket.get(`tv/Early publication-${early}-1/second/second.txt`)).text(),
    "published after verification");
  assert.deepEqual((await bucket.list({ prefix: `tv/Early publication-${early}-1/` })).objects.map(({ key }) => key).sort(),
    [`tv/Early publication-${early}-1/first/first.txt`, `tv/Early publication-${early}-1/second/second.txt`,
      // No packet of it is whole, so nothing shows that it is PAR2 data.
      `tv/Early publication-${early}-1/truncated.par2`]);
  assert.equal((await staging.list({ prefix: `_staging/${early}-` })).objects.length, 0);
  const earlyDelivery = await until(() => notifications.find(([delivery]) => delivery === `${early}-finished`));
  const earlyEvent = assertSigned(earlyDelivery, signingSecret);
  assert.equal(earlyEvent.event, "download.completed");
  assert.equal(earlyEvent.output_prefix, `tv/Early publication-${early}-1`);
  assert.equal(earlyEvent.output, earlyResult.storage);

  const uncovered = await add("Early uncovered archive", ["early-partial-par2", "early-first", "early-second"],
    0, "", { pp: "3" });
  const uncoveredResult = await finished(uncovered);
  assert.equal(uncoveredResult.status, "Completed", uncoveredResult.fail_message);
  for (const [prefix, body] of [["first", "published early"], ["second", "published after verification"]]) {
    assert.equal(await (await bucket.get(`tv/Early uncovered archive-${uncovered}-1/${prefix}/${prefix}.txt`)).text(), body);
  }
  assert.equal((await staging.list({ prefix: `_staging/${uncovered}-` })).objects.length, 0);
  const damaged = await add("Early damaged archive", ["early-par2", "early-first", "early-damaged"],
    0, "", { pp: "3" });
  const earlyDamagedResult = await finished(damaged);
  assert.equal(earlyDamagedResult.status, "Failed");
  assert.match(earlyDamagedResult.fail_message, /PAR2|recovery/i);
  assert.ok(!earlyReads.some(({ reads }) => reads.some(({ key }) => key === `_staging/${damaged}-d2/file`)),
    "the damaged archive is never published early");
  assert.equal((await bucket.list({ prefix: `tv/Early damaged archive-${damaged}` })).objects.length, 0);
  assert.equal((await staging.list({ prefix: `_staging/${damaged}-` })).objects.length, 0);
  const earlyAmbiguous = await add("Early ambiguous volume", ["early-pack-par2", "early-pack", "early-pack-alias"], 0, "",
    { pp: "3" });
  const earlyAmbiguousResult = await finished(earlyAmbiguous);
  assert.equal(earlyAmbiguousResult.status, "Failed");
  assert.match(earlyAmbiguousResult.fail_message, /two files claim the same archive volume/);
  assert.ok(!earlyAmbiguousResult.stage_log.some(({ name }) => name === "Publishing"), JSON.stringify(earlyAmbiguousResult.stage_log));
  assert.equal((await bucket.list({ prefix: `tv/Early ambiguous volume-${earlyAmbiguous}` })).objects.length, 0);
  assert.equal((await staging.list({ prefix: `_staging/${earlyAmbiguous}-` })).objects.length, 0);
  // The archives are whole. The last file is not PAR2 data, whatever its name.
  const unrelated = Buffer.from(Array.from({ length: 9_000 }, (_, i) => (i * 7 + 1) % 241));
  const earlyIndex = parts.get("<early-par2>")[1];
  const earlyMixed = Buffer.concat([earlyIndex, unrelated.subarray(0, 1_100)]);
  const archives = ["early-par2", "early-first", "early-second"];
  for (const download_all_parity of [false, true]) {
    settings.output = { ...settings.output, download_all_parity };
    await saveSettings();
    for (const [title, name, body, sizes, lost, ids] of [
      ["mixed", "mixed.par2", earlyMixed, [earlyIndex.length, 1_000, 100], 1, archives],
      ["incomplete", "x.par2", unrelated, [4_096, 4_904], 1, archives],
      ["incomplete single", "x.par2", unrelated, [4_096, 4_904], 1, ["early-pack-par2", "early-pack"]],
      ["ordinary", "early.vol1+1.par2", unrelated, [unrelated.length], -1, archives],
    ]) {
      const id = `early-${title.replace(" ", "-")}-${download_all_parity}`;
      let offset = 0;
      const segments = sizes.map((size, number) => {
        if (number !== lost) parts.set(`<${id}-${number}>`, [name, body.subarray(offset, offset + size), offset, body.length]);
        offset += size;
        return `<segment bytes="${size}" number="${number + 1}">${id}-${number}</segment>`;
      });
      const file = `<file poster="fixture" date="1" subject='"${name}" yEnc'><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file>`;
      const label = `Early ${title} data ${download_all_parity}`;
      const [job, result] = await watched(label, index(ids).replace("</nzb>", `${file}</nzb>`));
      const outputs = (await bucket.list({ prefix: `tv/${label}-${job}-1/` })).objects.map(({ key }) => key.split("/").pop()).sort();
      if (title === "ordinary") {
        assert.equal(result.status, "Completed", result.fail_message);
        assert.deepEqual(outputs, [name, "first.txt", "second.txt"], label);
        assert.ok(Buffer.from(await (await bucket.get(`tv/${label}-${job}-1/${name}`)).arrayBuffer()).equals(unrelated));
      } else {
        assert.equal(result.status, "Failed", label);
        assert.deepEqual(outputs, [], label);
      }
    }
  }
  settings.output = { ...settings.output, download_all_parity: false };
  await saveSettings();
  parts.set("<case-upper>", ["Pack.zip", storedZip([["upper.txt", "upper"]])]);
  parts.set("<case-lower>", ["pack.zip", storedZip([["lower.txt", "lower"]])]);
  parts.set("<alias-first>", ["bundle.7z", Buffer.from("first volume")]);
  parts.set("<alias-zero>", ["bundle.7z.000", Buffer.from("volume zero")]);
  for (const [title, ids, pp] of [
    ["Case volume", ["case-upper", "case-lower"], "3"],
    ["Same volume", ["alias-first", "alias-zero"], "3"],
    ["Same volume verified", ["alias-first", "alias-zero"], "1"],
    ["Same volume partly verified", ["partial-par2", "alias-first", "alias-zero", "partial-notes"], "1"],
    ["Same volume one verified", ["alias-par2", "alias-first", "alias-zero"], "1"],
  ]) {
    const job = await add(title, ids, 0, "", { pp });
    const result = await finished(job);
    assert.equal(result.status, "Failed", title);
    assert.match(result.fail_message, /two files claim the same archive volume/, title);
    assert.equal((await bucket.list({ prefix: `tv/${title}-${job}` })).objects.length, 0, title);
    assert.equal((await staging.list({ prefix: `_staging/${job}-` })).objects.length, 0, title);
  }
  settings.output = { ...settings.output, unpack_7z: false };
  await saveSettings();
  const packedVolume = await add("Same volume packed", ["alias-first", "alias-zero"], 0, "", { pp: "3" });
  const packedResult = await finished(packedVolume);
  assert.equal(packedResult.status, "Completed", packedResult.fail_message);
  assert.deepEqual((await bucket.list({ prefix: `tv/Same volume packed-${packedVolume}-1/` })).objects.map(({ key }) => key).sort(),
    [`tv/Same volume packed-${packedVolume}-1/bundle.7z`, `tv/Same volume packed-${packedVolume}-1/bundle.7z.000`]);
  settings.output = { ...settings.output, unpack_7z: true };
  await saveSettings();
  const caseAlias = await add("Case alias archive", ["case-pack-par2", "case-upper-par2", "case-pack"], 0, "", { pp: "3" });
  const caseAliasResult = await finished(caseAlias);
  assert.equal(caseAliasResult.status, "Completed", caseAliasResult.fail_message);
  const caseOutputs = (await bucket.list({ prefix: `${caseAliasResult.path.replace("/media/incoming/", "")}/` })).objects.map(({ key }) => key);
  assert.ok(caseOutputs.some((key) => key.endsWith("/inside.txt")), JSON.stringify(caseOutputs));
  const earlyReceipt = await api(`/api/receipts/${early}`);
  const firstFile = earlyReceipt.first_file;
  assert.ok(Number.isInteger(firstFile?.last_volume_landed_ms), JSON.stringify(earlyReceipt));
  assert.equal(firstFile.published_ms - firstFile.last_volume_landed_ms, firstFile.latency_ms);
  assert.equal(firstFile.latency_ms, earlyReceipt.first_file_lag_ms);
  assert.ok(firstFile.latency_ms >= 0, JSON.stringify(earlyReceipt));
  assert.equal(earlyReceipt.stages.fetch.steps, 4, "each archive and index uses one fetch step");
  // The extra file, truncated.par2, is published after the archives.
  assert.ok(earlyReceipt.totals.steps - earlyReceipt.stages.fetch.steps <= 11, JSON.stringify(earlyReceipt));
  const whole = await add("Early publication without damage", ["early-par2", "early-first", "early-second"], 0, "", { pp: "3" });
  assert.equal((await finished(whole)).status, "Completed");
  const wholeReceipt = await api(`/api/receipts/${whole}`);
  // Two archives take one step each to unpack to staging. After the check, their output is prepared and published.
  assert.ok(wholeReceipt.totals.steps - wholeReceipt.stages.fetch.steps <= 8, JSON.stringify(wholeReceipt));
  const queue = await mf.getDurableObjectNamespace("QUEUE", "control");
  const coordinator = queue.get(queue.idFromName("queue"));
  const settled = await coordinator.fetch(`https://queue.internal/fixture-settled?id=${early}`);
  assert.equal(await settled.json(), true, "the pipeline announced its exit to the queue coordinator");
  settings.passwords = savedPasswords;
  settings.output = { ...defaults, direct_unpack_concurrency: 1, pause_download_during_processing: true, resubmit_nzb_only: true };
  await saveSettings();
  const stagedSets = await add("Archive boundary pause", [
    "direct-pause-first.z01", "direct-pause-first.zip", "direct-pause-second.z01", "direct-pause-second.zip", "direct-pause-tail",
  ], -2);
  await arr("move_nzf_bulk", { name: "top", value: stagedSets, nzf_ids: "file-3" });
  await arr("queue", { name: "resume", value: stagedSets });
  const stagedResult = await finished(stagedSets);
  assert.equal(stagedResult.status, "Completed", stagedResult.fail_message);
  for (const [article, count] of [["<direct-pause-second.zip>", 1], ["<direct-pause-tail>", 2]]) {
    const manifests = pauseManifests.get(article).filter((key) => key.endsWith("/manifest.json") && key.includes(`${stagedSets}-direct`));
    assert.deepEqual(manifests, Array.from({ length: count }, (_, n) => `_staging/${stagedSets}-direct${n}/manifest.json`));
  }
  const prefix = `tv/Archive boundary pause-${stagedSets}-1/`;
  const expected = new Map([["tail.txt", empty]]);
  for (const [stem, bytes] of directPauseMembers) {
    expected.set(`${stem}/${stem}.bin`, bytes);
    expected.set(`${stem}/after.txt`, empty);
  }
  const actual = new Map(await Promise.all((await bucket.list({ prefix })).objects.map(async ({ key }) => [
    key.slice(prefix.length), Buffer.from(await (await bucket.get(key)).arrayBuffer()),
  ])));
  assert.deepEqual(actual, expected);
  settings.output.pause_download_during_processing = false;
  settings.output.direct_unpack_concurrency = 2;
  await saveSettings();
  const overlappingSets = await add("Two Direct Unpack archives", [
    "direct-pause-second.z01", "direct-pause-first.z01", "direct-pause-second.zip", "direct-pause-first.zip",
  ], 0);
  assert.equal((await finished(overlappingSets)).status, "Completed");
  const malformedNested = await add("Malformed NZB wrapper", ["nested-malformed"], 0);
  assert.equal((await finished(malformedNested)).status, "Completed");
  assert.equal(await db.prepare("SELECT count(*) AS count FROM jobs WHERE nested_parent = ?").bind(malformedNested).first("count"), 0);
  const malformedOutput = (await bucket.list({ prefix: `tv/Malformed NZB wrapper-${malformedNested}-1/` })).objects;
  const invalid = malformedOutput.find(({ key }) => key.endsWith("/invalid.nzb"));
  assert.ok(invalid);
  assert.equal(await (await bucket.get(invalid.key)).text(), "<invalid>");

  const singlesJob = await add(singlesPublish, singlesPublishIds, 0, "", { pp: "0" });
  const singlesResult = await finished(singlesJob);
  assert.equal(singlesResult.status, "Completed", singlesResult.fail_message);
  const singlesReads = await until(() => singlesPublishReads.get(singlesJob));
  assert.deepEqual(singlesReads, [{ opens: Math.ceil(singlesPublishIds.length / 99) }]);
  const singlesOutputs = (await bucket.list({ prefix: `tv/${singlesPublish}-${singlesJob}-1/` })).objects;
  assert.equal(singlesOutputs.length, singlesPublishIds.length);
  for (const id of singlesPublishIds) {
    const [name, body] = parts.get(`<${id}>`);
    const object = await bucket.get(`tv/${singlesPublish}-${singlesJob}-1/${name}`);
    assert.deepEqual(Buffer.from(await object.arrayBuffer()), body);
  }

  const nestedParent = await add("NZB wrapper", ["nested-parent"], 0);
  const parentResult = await finished(nestedParent);
  assert.equal(parentResult.status, "Completed", parentResult.fail_message);
  const parent = await db.prepare("SELECT output, attempt FROM jobs WHERE id = ?").bind(nestedParent).first();
  assert.equal(parent.output, null);
  const { results: siblings } = await db.prepare(
    "SELECT id, name, category FROM jobs WHERE nested_parent = ? ORDER BY sequence",
  ).bind(nestedParent).all();
  const attempt = Buffer.alloc(4);
  attempt.writeUInt32LE(parent.attempt);
  assert.deepEqual(siblings, nestedSiblings.map(([filename, xml], position) => {
    const ordinal = Buffer.alloc(4);
    ordinal.writeUInt32LE(position);
    const digest = createHash("sha256").update("nested-nzb\0").update(nestedParent)
      .update(attempt).update(ordinal).update(xml).digest();
    return { id: "job-" + digest.subarray(0, 16).toString("base64url"), name: filename.slice(0, -4), category: "tv" };
  }));
  const attempts = await until(() => nestedReads.get(nestedParent)?.length === 2 && nestedReads.get(nestedParent));
  assert.deepEqual(attempts.map(({ opens, keys }) => [opens, keys.length]), [[1, 2], [1, 4]]);
  assert.deepEqual(attempts[0].keys, attempts[1].keys.slice(0, 2));
  assert.equal(new Set(attempts[1].keys.map((key) => key.split("/")[1])).size, 1);
  for (const child of siblings) assert.equal((await finished(child.id)).status, "Completed");
  const [nestedChild] = siblings;
  const childOutput = (await bucket.list({ prefix: `tv/container-${nestedChild.id}-1/` })).objects;
  assert.ok(childOutput.some(({ key }) => key.endsWith("/child.nzb")));
  const duplicateNested = await add("Duplicate child wrapper", ["nested-duplicate"], 0);
  assert.match((await finished(duplicateNested)).fail_message, /nested NZB.*duplicates/);
  const rejectedChild = await until(async () => db.prepare(
    "SELECT id FROM jobs WHERE nested_parent = ? AND state = 'deleted' AND hidden = 1 AND cleanup = 0"
  ).bind(duplicateNested).first());
  assert.equal(await staging.head(`_indexes/${rejectedChild.id}.nzb`), null);
  assert.equal((await bucket.list({ prefix: `tv/Duplicate child wrapper-${duplicateNested}` })).objects.length, 0);
  const pausedParent = `job-${randomBytes(16).toString("base64url")}`;
  const pausedChild = `job-${randomBytes(16).toString("base64url")}`;
  const staleIntake = `job-${randomBytes(16).toString("base64url")}`;
  await db.batch([
    db.prepare("INSERT INTO jobs(id, name, category, priority, bytes, state, phase) VALUES (?, 'Paused wrapper', 'tv', 0, 1, 'paused', 'Publishing')").bind(pausedParent),
    db.prepare("INSERT INTO jobs(id, name, category, priority, bytes, state, phase, hidden, created, nested_parent) VALUES (?, 'Staged child', 'tv', 0, 1, 'ingesting', 'Nested NZB ready', 1, unixepoch() - 601, ?)").bind(pausedChild, pausedParent),
    db.prepare("INSERT INTO jobs(id, name, category, priority, bytes, state, hidden, created) VALUES (?, 'Stale intake', 'tv', 0, 1, 'ingesting', 1, unixepoch() - 601)").bind(staleIntake),
  ]);
  await staging.put(`_indexes/${pausedChild}.nzb`, index(["nested-leaf"]));
  await runSweep(Date.now());
  await until(async () => (await db.prepare("SELECT state FROM jobs WHERE id = ?").bind(staleIntake).first("state")) === "deleted");
  assert.equal(await db.prepare("SELECT phase FROM jobs WHERE id = ?").bind(pausedChild).first("phase"), "Nested NZB ready");
  assert.ok(await staging.head(`_indexes/${pausedChild}.nzb`));
  await api(`/api?mode=queue&name=delete&value=${pausedParent}`);
  await until(async () => (await db.prepare("SELECT state FROM jobs WHERE id = ?").bind(pausedChild).first("state")) === "deleted"
    && (await staging.head(`_indexes/${pausedChild}.nzb`)) === null);
  settings.output = structuredClone(defaults);
  const passthrough = await add("TAR left untouched", ["tar-passthrough"], 0);
  assert.equal((await finished(passthrough)).status, "Completed");
  assert.deepEqual(Buffer.from(await (await bucket.get(`tv/TAR left untouched-${passthrough}-1/passthrough.tar`)).arrayBuffer()), unsafeTar);
  const previousPasswords = settings.passwords;
  settings.passwords = [];
  settings.output = {
    ...defaults, unpack_tar: true, recursive_unpack: true, join_numbered_parts: true, join_transport_streams: true,
  };
  await saveSettings();
  const archiveJob = await add("Archive processing fixtures", [
    "bundle-tar", "numbered-second", "stream-second", "numbered-first", "stream-first",
  ], 0);
  const archiveHistory = await finished(archiveJob);
  assert.equal(archiveHistory.status, "Completed", archiveHistory.fail_message);
  const archiveRoot = `tv/Archive processing fixtures-${archiveJob}-1/`;
  assert.equal(await (await bucket.get(`${archiveRoot}bundle/nested/message.txt`)).text(), empty.toString());
  assert.equal(await (await bucket.get(`${archiveRoot}joined.bin`)).text(), "begin end");
  assert.deepEqual(Buffer.from(await (await bucket.get(`${archiveRoot}clip.ts`)).arrayBuffer()), Buffer.concat([transportPacket, transportPacket]));
  assert.equal(await bucket.head(`${archiveRoot}bundle/nested.zip`), null);

  const checkedArchive = await add("Verify archive fixture", ["bundle-tar"], 0, "", { pp: "1" });
  const checkedHistory = await finished(checkedArchive);
  assert.equal(checkedHistory.status, "Completed", checkedHistory.fail_message);
  assert.deepEqual((await bucket.list({ prefix: `tv/Verify archive fixture-${checkedArchive}-1/` })).objects.map(({ key }) => key.split("/").at(-1)), ["bundle.tar"]);
  const encryptedCheck = await add("Verify encrypted fixture", ["verify-encrypted"], 0, "", { pp: "1" });
  assert.equal((await finished(encryptedCheck)).status, "Completed");
  assert.ok(await bucket.head(`tv/Verify encrypted fixture-${encryptedCheck}-1/encrypted.zip`));
  const splitCheck = await add("Verify partly covered split", ["split-par2", "split-first", "split-last"], 0, "", { pp: "1" });
  const splitResult = await finished(splitCheck);
  assert.equal(splitResult.status, "Completed", splitResult.fail_message);
  assert.deepEqual((await bucket.list({ prefix: `tv/Verify partly covered split-${splitCheck}-1/` })).objects
    .map(({ key }) => key.split("/").at(-1)).sort(), ["split.z01", "split.zip"]);
  const opaqueCheck = await add("Verify partly covered RAR", ["opaque-rar-par2", "opaque-rar-first", "opaque-rar-last"], 0, "",
    { pp: "1" });
  const opaqueResult = await finished(opaqueCheck);
  assert.equal(opaqueResult.status, "Completed", opaqueResult.fail_message);
  const checkedSfv = await add("Verify SFV fixture", ["sfv-ok", "sfv-target"], 0, "", { pp: "1" });
  assert.equal((await finished(checkedSfv)).status, "Completed");
  for (const [mode, reads, fails] of [
    ["matched", 0, false],
    ["legacy", 3, false],
    ["bad", 0, true],
    ["legacybad", 1, true],
    ["stale", 1, false],
    // The initial 16 KiB probe rejects a replaced object before the SFV scan.
    ["rewritten", 0, true],
    ["repaired", 1, false],
  ]) {
    const tag = `sfvproof-${mode}`;
    const small = `${tag}-small.bin`;
    const large = `${tag}-large.bin`;
    const multipart = mode === "matched" || mode === "legacy";
    const crcHex = (value) => value.toString(16).padStart(8, "0");
    const lines = [`${small} ${crcHex(crc32(sfvSmall) + Number(mode.endsWith("bad")))}`];
    if (multipart) lines.push(`${large} ${crcHex(crc32(sfvLarge))}`);
    parts.set(`<${small}>`, [small, sfvSmall]);
    parts.set(`<${tag}.sfv>`, [`${tag}.sfv`, Buffer.from(lines.join("\n") + "\n")]);
    let nzb = index([small, `${tag}.sfv`]).slice(0, -6);
    if (multipart) {
      const segments = Array.from({ length: Math.ceil(sfvLarge.length / segmentBytes) }, (_, i) =>
        `<segment bytes="${Math.min(segmentBytes, sfvLarge.length - i * segmentBytes)}" number="${i + 1}">${large}-${i}</segment>`);
      nzb += `<file poster="fixture" date="1" subject='"${large}" yEnc'><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file>`;
    }
    const sfvJob = await addIndex(tag, nzb + "</nzb>", 0, { pp: "1" });
    const result = await finished(sfvJob);
    assert.equal(result.status, fails ? "Failed" : "Completed", `${mode}: ${result.fail_message}`);
    if (fails) assert.equal(result.fail_message, mode === "rewritten" ? "staged object changed after it was written" : "SFV checksum mismatch", mode);
    assert.equal(sfvReads.get(sfvJob), reads, `${mode} SFV data range GETs`);
  }
  console.log("SFV validation used 0 candidate versus 3 legacy data range GETs and preserved checksum failures");
  for (const [name, ids, failure] of [
    ["Reject corrupt archive", ["bad-checksum-zip"], /checksum/i],
    ["Reject partly verified archive", ["partial-par2", "partial-notes", "bad-checksum-zip"], /checksum/i],
    ["Reject partly covered split", ["split-par2", "split-damaged", "split-last"], /checksum/i],
    ["Reject unsafe archive", ["unsafe-tar"], /invalid archive/],
    ["Reject SFV mismatch", ["sfv-bad", "sfv-target"], /SFV checksum mismatch/],
  ]) {
    const id = await add(name, ids, 0, "", { pp: "1" });
    const result = await finished(id);
    assert.equal(result.status, "Failed");
    assert.match(result.fail_message, failure);
    assert.equal((await bucket.list({ prefix: `tv/${name}-${id}` })).objects.length, 0);
    assert.equal((await staging.list({ prefix: `_staging/${id}-` })).objects.length, 0);
  }

  settings.passwords = previousPasswords;
  settings.output = {
    ...defaults, direct_unpack: false, flat: true, collision: "suffix", replace_spaces: true,
    unwanted_extensions: [".exe"], unwanted_action: "skip", cleanup_extensions: ["url"], ignore_samples: true,
    sorters: [
      { enabled: false, kind: "release", folder: "Disabled" },
      { kind: "release", categories: ["movies"], folder: "Wrong category" },
      {
        kind: "episode", categories: ["tv"], folder: "Series/{title}/Season {season}",
        filename: "{title} S{season}E{episode}", part_label: " Disc{part}", minimum_bytes: 20,
      },
      { kind: "release", folder: "Fallback/{release}" },
    ],
  };
  await saveSettings();
  const preview = await api("/api/output/preview", {
    method: "POST", body: JSON.stringify({
      title: "Mystery.Show.S02E03.1080p", category: "tv", filename: "video.mkv", bytes: 32, output: settings.output,
    }),
  });
  assert.equal(preview.path, "/media/incoming/tv/Series/Mystery_Show/Season_02-job-0000000000000000000000-1/Mystery_Show_S02E03.mkv");
  const compatiblePreview = await api("/api?mode=eval_sort&cat=tv&value=Mystery.Show.S02E03");
  assert.equal(compatiblePreview.path, preview.path.slice(0, preview.path.lastIndexOf("/")));
  for (const [kind, title, folder, expected] of [
    ["season", "Mystery.Show.S02", "{title}/{season}", "Mystery_Show/02"],
    ["movie", "Mystery.Movie.2024.1080p", "{title}/{year}", "Mystery_Movie/2024"],
    ["date", "Daily.Show.2024.02.29", "{title}/{date}", "Daily_Show/2024-02-29"],
    ["release", "Generic.Release", "{release}", "Generic.Release"],
  ]) {
    const output = { ...settings.output, sorters: [{ kind, folder }] };
    const result = await api("/api/output/preview", { method: "POST", body: JSON.stringify({
      title, category: "tv", filename: "", bytes: 0, output,
    }) });
    assert.equal(result.path, `/media/incoming/tv/${expected}-job-0000000000000000000000-1`);
  }
  const invalidPreview = await request("/api/output/preview", {
    method: "POST", headers: { "X-API-Key": key },
    body: JSON.stringify({ title: "Fixture", category: "tv", filename: "", bytes: 0,
      output: { sorters: [{ folder: "../{release}" }] } }),
  });
  assert.equal(invalidPreview.status, 400);

  const sorted = await add("Mystery.Show.S02E03.1080p", ["sorted-output"], -2, "", { pp: "0" });
  await api(`/api?mode=change_opts&value=${sorted}&value2=3`);
  await api(`/api?mode=queue&name=resume&value=${sorted}`);
  const sortedJob = await finished(sorted);
  assert.equal(sortedJob.status, "Completed", sortedJob.fail_message);
  const sortedRoot = `tv/Series/Mystery_Show/Season_02-${sorted}-1/`;
  const sortedPaths = (await bucket.list({ prefix: sortedRoot })).objects.map(({ key }) => key.slice(sortedRoot.length));
  assert.deepEqual(sortedPaths.sort(), [
    "Mystery_Show_S02E03_Disc1.en.srt", "Mystery_Show_S02E03_Disc1.mkv",
    "Mystery_Show_S02E03_Disc2.flac", "Mystery_Show_S02E03_Disc2.nfo", "ending.mp4", "notes (2).txt", "notes.txt",
  ]);
  assert.deepEqual(Buffer.from(await (await bucket.get(`${sortedRoot}Mystery_Show_S02E03_Disc1.mkv`)).arrayBuffer()), mkv);
  assert.equal(await (await bucket.get(`${sortedRoot}Mystery_Show_S02E03_Disc1.en.srt`)).text(), "one subtitle");
  assert.equal(await (await bucket.get(`${sortedRoot}notes (2).txt`)).text(), "second notes");

  settings.output = { ...defaults, extension_mode: "allow_list", unwanted_extensions: ["mkv"], unwanted_action: "fail" };
  await saveSettings();
  const rejected = await add("Filtered archive", ["filter-zipped", "filter-plain"], 0);
  const rejectedJob = await finished(rejected);
  assert.equal(rejectedJob.status, "Failed");
  assert.match(rejectedJob.fail_message, /unwanted file extension/);
  assert.equal((await bucket.list({ prefix: `tv/Filtered archive-${rejected}` })).objects.length, 0);

  settings.output.unwanted_action = "pause";
  await saveSettings();
  const heldExtension = await add("Extension hold", ["filter-paused", "filter-kept"], 0);
  const waitHeld = (id, phase) => until(async () => {
    const row = await db.prepare("SELECT state, phase, running, cleanup FROM jobs WHERE id = ?").bind(id).first();
    return row?.state === "paused" && row.phase === phase && row.running === 0 && row.cleanup === 0;
  });
  await waitHeld(heldExtension, "Waiting for extension policy");
  settings.output.unwanted_action = "fail";
  settings.output.cleanup_extensions = ["exe"];
  await saveSettings();
  await api(`/api?mode=queue&name=resume&value=${heldExtension}`);
  const resumedExtension = await finished(heldExtension);
  assert.equal(resumedExtension.status, "Completed", resumedExtension.fail_message);
  // The resumed job is a second attempt, which has its own folder.
  const heldRoot = `tv/Extension hold-${heldExtension}`;
  const heldKeys = (await bucket.list({ prefix: heldRoot })).objects.map(({ key }) => key);
  assert.deepEqual(heldKeys, [`${heldRoot}-2/Extension hold.mkv`]);
  assert.deepEqual(Buffer.from(await (await bucket.get(heldKeys[0])).arrayBuffer()), mkv);

  settings.passwords = [];
  settings.output = { ...defaults, password_action: "pause" };
  await saveSettings();
  const passwordPause = await add("Password required", ["password-pause"], 0, "", { password: "incorrect" });
  await waitHeld(passwordPause, "Waiting for archive password");
  const pausedPassword = await db.prepare("SELECT sealed_password FROM jobs WHERE id = ?").bind(passwordPause).first();
  assert.ok(pausedPassword.sealed_password);
  assert.ok(!pausedPassword.sealed_password.includes("incorrect"));
  const corrected = await api("/api/jobs/retry", { method: "POST", body: JSON.stringify({
    id: passwordPause, password: "fixture-pass",
  }) });
  assert.equal(corrected.nzo_id, passwordPause);
  assert.equal((await finished(passwordPause)).status, "Completed");
  assert.equal((await db.prepare("SELECT sealed_password FROM jobs WHERE id = ?").bind(passwordPause).first()).sealed_password, null);

  uncheckedEncrypted();
  const unproven = await add("Password required beside an unreadable PAR2", ["parity-unchecked-encrypted", "parity-blank-index"], 0, "", { pp: "1" });
  await waitHeld(unproven, "Waiting for archive password");
  await api("/api/jobs/retry", { method: "POST", body: JSON.stringify({ id: unproven, password: "fixture-pass" }) });
  assert.equal((await finished(unproven)).status, "Completed");

  const titled = await add("Secured title{{fixture-pass}}", ["password-title"], 0);
  const titledJob = await finished(titled);
  assert.equal(titledJob.status, "Completed", titledJob.fail_message);
  assert.equal(titledJob.name, "Secured title");
  assert.ok(!titledJob.storage.includes("fixture-pass"));

  settings.output.password_action = "keep_archive";
  await saveSettings();
  const encrypted = await add("Keep encryption", ["password-continue"], 0);
  assert.equal((await finished(encrypted)).status, "Completed");
  assert.ok(await bucket.head(`tv/Keep encryption-${encrypted}-1/encrypted.zip`));
  assert.equal((await bucket.list({ prefix: `tv/Keep encryption-${encrypted}-1/encrypted/` })).objects.length, 0);

  settings.output = { ...defaults };
  settings.reject_duplicates = false;
  settings.output.quick_verify = true;
  await saveSettings();
  let callStart = calls.length;
  let verifyStart = par2Requests.length;
  const healthy = await add("Healthy parity", ["alpha-good", "beta-good", "healthy-obfuscated-index", "recovery"], 0);
  assert.equal((await finished(healthy)).status, "Completed");
  assert.equal(calls.slice(callStart).filter(([id]) => id === "<recovery>").length, 1,
    "the only article of a volume shows that it is one");
  assert.deepEqual(par2Requests.slice(verifyStart), [], "matching download digests avoid verification reads");
  settings.output.quick_verify_ignored_extensions = ["BIN"];
  settings.output.verify_extracted_parity = true;
  await saveSettings();
  verifyStart = par2Requests.length;
  const fullCheck = await add("Excluded from quick check", ["alpha-good", "beta-good", "par2"], 0);
  assert.equal((await finished(fullCheck)).status, "Completed");
  assert.ok(par2Requests.slice(verifyStart).includes("/verify"), "ignored extensions use full verification");
  const extractedParity = await add("Repair extracted parity", ["post-extract-parity"], 0);
  const extractedResult = await finished(extractedParity);
  assert.equal(extractedResult.status, "Completed", extractedResult.fail_message);
  const extractedRoot = `tv/Repair extracted parity-${extractedParity}-1/`;
  const extractedKeys = (await bucket.list({ prefix: extractedRoot })).objects.map(({ key }) => key);
  assert.equal(extractedKeys.length, 2);
  assert.equal(await (await bucket.get(extractedKeys.find((key) => key.endsWith("/ALPHA.BIN")))).text(), "12345678abcdefghZ");
  assert.equal(await (await bucket.get(extractedKeys.find((key) => key.endsWith("/beta.bin")))).text(), "ABCDEFGHijk");
  settings.output.quick_verify_ignored_extensions = [];
  settings.output.verify_extracted_parity = false;
  await saveSettings();
  callStart = calls.length;
  const degraded = await add("Degraded parity", ["alpha-good", "missing", "par2", "unavailable-recovery", "recovery"], 0);
  const degradedJob = await finished(degraded);
  assert.equal(degradedJob.status, "Completed", degradedJob.fail_message);
  assert.deepEqual(degradedJob.stage_log.filter((stage) => stage.actions.includes("notice")).map((stage) => stage.name), [
    "beta.bin was rebuilt from PAR2. No part of the original arrived. set.vol10+3.par2 could not be checked.",
  ]);
  const degradedCalls = calls.slice(callStart).map(([id]) => id);
  assert.ok(degradedCalls.indexOf("<unavailable-recovery>") > degradedCalls.indexOf("<missing>"));
  assert.ok(degradedCalls.indexOf("<recovery>") > degradedCalls.indexOf("<unavailable-recovery>"));
  const degradedRoot = `tv/Degraded parity-${degraded}-1/`;
  const degradedOutput = await bucket.list({ prefix: `tv/Degraded parity-${degraded}` });
  assert.deepEqual(degradedOutput.objects.map(({ key }) => key).sort(), [degradedRoot + "alpha.bin", degradedRoot + "beta.bin"]);
  assert.equal(await (await bucket.get(degradedRoot + "alpha.bin")).text(), "12345678abcdefghZ");
  assert.equal(await (await bucket.get(degradedRoot + "beta.bin")).text(), "ABCDEFGHijk");
  const recovered = await add("Recovered parity", ["alpha-good", ["beta-head", "missing"], "par2", "recovery"], 0);
  assert.equal((await finished(recovered)).status, "Completed");
  assert.equal(await (await bucket.get(`tv/Recovered parity-${recovered}-1/beta.bin`)).text(), "ABCDEFGHijk");

  settings.output.download_all_parity = true;
  settings.output.keep_parity = true;
  await saveSettings();
  callStart = calls.length;
  const allParity = await add("Retained parity", ["alpha-good", "beta-good", "par2", "recovery"], 0);
  assert.equal((await finished(allParity)).status, "Completed");
  assert.ok(calls.slice(callStart).some(([id]) => id === "<recovery>"));
  assert.ok(await bucket.head(`tv/Retained parity-${allParity}-1/set.vol1+3.par2`));
  settings.output.collision = "suffix";
  await saveSettings();
  const indexAlias = await add("Retained index alias", ["split-damaged", "split-last", "split-index-alias"], 0, "",
    { pp: "1" });
  const indexAliasResult = await finished(indexAlias);
  assert.equal(indexAliasResult.status, "Failed", "the damaged split.z01 is not published");
  assert.match(indexAliasResult.fail_message, /checksum/i);
  assert.equal((await bucket.list({ prefix: `tv/Retained index alias-${indexAlias}` })).objects.length, 0);
  const healthyAlias = await add("Retained index beside volume", ["split-first", "split-last", "split-index-alias"], 0, "",
    { pp: "1" });
  const healthyAliasResult = await finished(healthyAlias);
  assert.equal(healthyAliasResult.status, "Completed", healthyAliasResult.fail_message);
  const healthyBodies = await Promise.all((await bucket.list({ prefix: `tv/Retained index beside volume-${healthyAlias}-1/` }))
    .objects.map(async ({ key }) => Buffer.from(await (await bucket.get(key)).arrayBuffer())));
  for (const [, body] of splitVolumes) assert.ok(healthyBodies.some((published) => published.equals(body)));

  settings.output = { ...defaults };
  await saveSettings();
  const cancelledRecovery = await add("Cancel recovery", ["alpha-good", "missing", "par2", "recovery-cancel"], 0);
  try {
    await until(() => releaseRecovery);
    await api(`/api?mode=queue&name=delete&value=${cancelledRecovery}`);
    assert.equal(await db.prepare("SELECT state FROM jobs WHERE id = ?").bind(cancelledRecovery).first("state"), "cancelling");
  } finally {
    releaseRecovery?.();
  }
  const waitDeleted = (id) => until(async () => {
    const row = await db.prepare("SELECT state, finished, cleanup FROM jobs WHERE id = ?").bind(id).first();
    return row?.state === "deleted" && row.finished && row.cleanup === 0;
  });
  await waitDeleted(cancelledRecovery);
  const cancelledJobRef = `j-${createHash("sha256").update(cancelledRecovery).update("\0job").digest("hex").slice(0, 20)}`;
  const cancelledOutcomeRef = `j-${createHash("sha256").update(cancelledJobRef).update("\0download pipeline").digest("hex").slice(0, 20)}`;
  const cancellationEvents = () => observations.filter((line) => line.includes(`ref: '${cancelledOutcomeRef}'`)
    && line.includes("step: 'finish job'") && line.includes("error_class: 'user_cancelled'"));
  await until(() => cancellationEvents().length > 0);
  assert.equal(cancellationEvents().length, 1);
  assert.equal((await staging.list({ prefix: `_staging/${cancelledRecovery}-` })).objects.length, 0);
  assert.equal((await bucket.list({ prefix: `tv/Cancel recovery-${cancelledRecovery}` })).objects.length, 0);

  settings.destination = { kind: "s3", external: {
    endpoint: "https://objects.example.net", bucket: "fixture-bucket", region: "auto",
    access_key: "fixture-client", secret_key: randomBytes(16).toString("base64url"),
  } };
  settings.output.replace_spaces = true;
  await saveSettings();
  const cancelledPublish = await add("Cancel publish", ["filter-plain"], 0);
  try {
    await until(() => releasePublish);
    const lateCancel = await request(`/api?mode=cancel_pp&value=${cancelledPublish}`, {
      method: "POST", headers: { "X-API-Key": key },
    });
    assert.equal(lateCancel.status, 409);
    await api(`/api?mode=queue&name=delete&value=${cancelledPublish}`);
    assert.equal(await db.prepare("SELECT state FROM jobs WHERE id = ?").bind(cancelledPublish).first("state"), "cancelling");
  } finally {
    releasePublish?.();
  }
  await waitDeleted(cancelledPublish);
  assert.ok(![...final.keys(), ...uploads.keys()].some((path) => path.includes(cancelledPublish)));
  assert.equal((await staging.list({ prefix: `_staging/${cancelledPublish}-` })).objects.length, 0);

  const interruptedPublish = await add("Interrupt publish", ["filter-plain"], 0);
  try {
    await until(() => releaseInterruptedPublish);
    assert.equal(await db.prepare("SELECT upload_id FROM folder_objects WHERE job_id = ?")
      .bind(interruptedPublish).first("upload_id"), "fixture");
    assert.ok([...uploads.keys()].some((path) => path.includes(interruptedPublish)));
    const { PIPELINE } = await mf.getBindings("control");
    await (await PIPELINE.get(interruptedPublish)).terminate();
    assert.equal((await finished(interruptedPublish)).status, "Failed");
    assert.ok(![...final.keys(), ...uploads.keys()].some((path) => path.includes(interruptedPublish)));
    assert.equal((await staging.list({ prefix: `_staging/${interruptedPublish}-` })).objects.length, 0);
    for (const table of ["staging_uploads", "folder_objects", "final_objects", "final_uploads"]) {
      assert.equal(await db.prepare(`SELECT count(*) AS count FROM ${table} WHERE job_id = ?`)
        .bind(interruptedPublish).first("count"), 0);
    }
  } finally {
    releaseInterruptedPublish?.();
  }

  settings.destination = { kind: "r2" };
  settings.output = defaults;
  await saveSettings();
  console.log("Sorting, extension policy, password retry and deferred PAR2 fixtures passed");
}

async function operationsSmoke(db, bucket, staging, runSweep, existingSettings) {
  if (!existingSettings) {
    await fixtureSettings();
    await seedProviderStats(db);
  }
  const held = await add("Held for orphan sweep", ["orphan-sweep"], -2);
  const heldIndex = `_indexes/${held}.nzb`;
  const heldArtifact = `_staging/${held}-d0/file`;
  const orphanId = `job-${randomBytes(16).toString("base64url")}`;
  const orphans = [`_indexes/${orphanId}.nzb`, `_staging/${orphanId}-d0/file`, "_benchmarks/interrupted"];
  await Promise.all([...orphans, heldArtifact].map((key) => staging.put(key, "fixture")));
  const recoveredIds = Array.from({ length: 3 }, () => `job-${randomBytes(16).toString("base64url")}`);
  await Promise.all(recoveredIds.map((id, i) => staging.put(`_indexes/${id}.nzb`, index([`recover-${i}`]))));
  const listed = (await arr("status", { name: "orphans" })).orphans;
  assert.equal(listed.filter(({ id }) => recoveredIds.includes(id)).length, 3);
  assert.ok(!listed.some(({ id }) => id === held));
  assert.equal((await arr("status", { name: "orphans", kind: "artifact" })).orphans[0].id, orphanId);
  const recover = (name, value) => arr("status", { name, value }, { method: "POST" });
  const single = (await recover("add_orphan", recoveredIds[0])).results[0];
  assert.equal(single.state, "recovered");
  assert.deepEqual((await recover("add_orphan", recoveredIds[0])).results[0], single);
  const bulk = (await recover("add_all_orphan", recoveredIds.slice(1).join(","))).results;
  assert.ok(bulk.every(({ state }) => state === "recovered"));
  const rebuilt = [single, ...bulk].map(({ job_id }) => job_id);
  assert.ok(rebuilt.every((id) => !recoveredIds.includes(id)));
  assert.equal((await arr("queue", { nzo_ids: rebuilt.join(","), status: "Paused" })).queue.noofslots, 3);
  assert.equal((await recover("delete_orphan", held)).results[0].state, "owned");
  assert.equal((await recover("delete_orphan", recoveredIds[0])).results[0].state, "deleted");
  assert.ok((await recover("delete_all_orphan", recoveredIds.slice(1).join(","))).results.every(({ state }) => state === "deleted"));
  for (const id of recoveredIds) assert.equal(await staging.head(`_indexes/${id}.nzb`), null);
  await arr("queue", { name: "delete", value: rebuilt.join(",") });
  await until(async () => (await staging.list()).objects.length === 5);
  const failedJob = `job-${randomBytes(16).toString("base64url")}`;
  const failedArtifact = `_staging/${failedJob}-d0/file`;
  await db.prepare(
    "INSERT INTO jobs(id,name,category,priority,bytes,state,finished) VALUES (?, 'Failed before sweep', 'tv', 0, 1, 'failed', unixepoch())",
  ).bind(failedJob).run();
  await staging.put(failedArtifact, "fixture");
  const started = Date.now();
  const interrupted = await Promise.all([0, 1, 2].map(async (i) => {
    const key = `_benchmarks/dead-run-${i}`;
    const upload = await staging.createMultipartUpload(key);
    const part = await upload.uploadPart(1, "unfinished benchmark part");
    await db.prepare("INSERT INTO benchmark_uploads(object_key, upload_id, started_ms) VALUES (?, ?, ?)")
      .bind(key, upload.uploadId, started).run();
    return { key, upload, part };
  }));
  // R2 refuses a key this long, so this upload can never be aborted. It sorts first.
  const stuckUpload = `_benchmarks/${"0".repeat(1024)}`;
  await db.prepare("INSERT INTO benchmark_uploads(object_key, upload_id, started_ms) VALUES (?, 'stuck', ?)")
    .bind(stuckUpload, started).run();
  const benchmarkJournal = () => db.prepare("SELECT count(*) AS count FROM benchmark_uploads WHERE object_key <> ?")
    .bind(stuckUpload).first("count");
  assert.equal((await runSweep(started)).outcome, "ok");
  assert.ok(await staging.head(orphans[0]));
  assert.equal(await benchmarkJournal(), interrupted.length, "recent benchmark uploads are left running");
  assert.equal((await runSweep(started + 86_400_000)).outcome, "ok");
  assert.equal(await benchmarkJournal(), interrupted.length, "uploads at the cutoff are left running");
  assert.equal((await runSweep(started + 86_400_000 + 1_000)).outcome, "ok");
  assert.equal(await benchmarkJournal(), 0, "an upload that cannot be aborted holds back no other");
  assert.equal((await db.prepare("DELETE FROM benchmark_uploads WHERE object_key = ?").bind(stuckUpload).run()).meta.changes, 1);
  for (const { key, upload, part } of interrupted) {
    await assert.rejects(upload.complete([part]));
    assert.equal(await staging.head(key), null);
  }
  assert.deepEqual((await staging.list()).objects.map(({ key }) => key).sort(),
    [heldIndex, heldArtifact, failedArtifact].sort(), "the sweep keeps a failed job's artifacts for its retry");
  await staging.delete(failedArtifact);
  await db.batch([
    db.prepare("DELETE FROM job_audit WHERE job_id = ?").bind(failedJob),
    db.prepare("DELETE FROM jobs WHERE id = ?").bind(failedJob),
  ]);
  await api(`/api?mode=queue&name=delete&value=${held}`);
  await until(async () => (await staging.list()).objects.length === 0);

  if (process.env.NZB_SMOKE_ACTIVE === "1") {
    const paused = await add("Active pause", ["paused"], 0);
    await until(() => releasePaused);
    await api(`/api?mode=queue&name=pause&value=${paused}`);
    const { PIPELINE } = await mf.getBindings("control");
    const instance = await PIPELINE.get(paused);
    await until(async () => ["waitingForPause", "paused"].includes((await instance.status()).status));
    releasePaused();
    await until(async () => (await instance.status()).status === "paused");
    const following = await add("Following", ["following"], 0);
    assert.equal((await finished(following)).status, "Completed");
    await api(`/api?mode=queue&name=resume&value=${paused}`);
    assert.equal((await finished(paused)).status, "Completed");

    const cancelled = await add("Active cancellation", ["cancelled"], 0);
    await until(() => releaseCancelled);
    await api(`/api?mode=queue&name=delete&value=${cancelled}`);
    releaseCancelled();
    await until(async () => {
      const row = await db.prepare("SELECT state, finished FROM jobs WHERE id = ?").bind(cancelled).first();
      return row?.state === "deleted" && row.finished;
    });
    assert.deepEqual((await staging.list()).objects, []);
    assert.deepEqual((await bucket.list({ prefix: `tv/Active cancellation-${cancelled}` })).objects, []);
  }
  {
    const notificationSettings = structuredClone(inputConfig);
    notificationSettings.retain_completed_nzbs = true;
    const providerKey = randomBytes(23).toString("base64url");
    const webhookKey = randomBytes(29).toString("base64url");
    const event = (body) => api("/api/notifications/event", { method: "POST", body: JSON.stringify(body) });
    const deliveryLogs = () => observations.filter((line) => line.includes("event: 'service_notification_delivery'"));
    const isolatedTarget = {
      name: "fixture-delivery", kind: "webhook", enabled: true,
      url: "https://service-hooks.example.net/events?recipient=fixture-recipient-id", secret: webhookKey,
    };
    logCanaries.push(isolatedTarget.name, isolatedTarget.url, "fixture-recipient-id", providerKey, webhookKey);
    const configure = (enabled, url = isolatedTarget.url, otherPriority = 0) => api("/api/settings", {
      method: "PUT",
      body: JSON.stringify({ ...inputConfig, notifications: [{ ...isolatedTarget, enabled, url, events: { other: otherPriority } }] }),
    });
    for (const [outcome, status, reply] of [
      ["accepted", 204, () => new Response(null, { status: 204 })],
      ["rejected_response", 503, () => new Response("fixture-rejected-payload", { status: 503 })],
      ["transport_failure", null, () => new Response(null, { status: 204 })],
      ["timeout", null, async () => { await setTimeout(14_000); return new Response(); }],
    ]) {
      const url = new URL(isolatedTarget.url);
      if (outcome === "transport_failure") url.pathname = "/fixture-transport-failure";
      await configure(true, url.href);
      const message = `Fixture payload ${randomBytes(12).toString("hex")}`;
      logCanaries.push(message);
      deliveryCases.set(message, reply);
      const before = deliveryLogs().length;
      await event({ kind: "other", message });
      const delivery = await until(async () => {
        const row = await db.prepare(
          "SELECT sequence, attempts, finished, next_attempt - unixepoch() AS delay FROM service_notifications WHERE target = ? ORDER BY sequence DESC LIMIT 1",
        ).bind(isolatedTarget.name).first();
        return row?.attempts === 1 && row;
      });
      const line = await until(() => deliveryLogs()[before]);
      assert.equal(deliveryLogs().length, before + 1);
      assert.equal(providerRequests.filter(({ payload }) => payload.message === message).length, 1);
      assert.match(line, new RegExp(`outcome: '${outcome}'`));
      const reference = line.match(/ref: '(r-[\da-f]{20})'/)?.[1];
      assert.ok(reference, line);
      await until(() => observations.some((entry) => entry.includes(`ref: '${reference}'`)
        && entry.includes("step: 'queue tick'")));
      if (process.env.GITHUB_SHA) assert.ok(line.includes(`commit: '${process.env.GITHUB_SHA}'`), line);
      assert.deepEqual([...line.matchAll(/[{,]\s*(\w+):/g)].map(([, field]) => field), [
        "event", "ref", ...(line.includes("commit:") ? ["commit"] : []), "outcome", ...(status === null ? [] : ["status"]),
      ]);
      if (status !== null) assert.ok(line.includes(`status: ${status}`), line);
      assert.equal(delivery.finished > 0, outcome === "accepted");
      if (!delivery.finished) assert.ok(delivery.delay > 0 && delivery.delay <= 20, delivery);
      assert.ok(!line.includes("fixture-rejected-payload") && !line.includes("fixture-transport-exception"));
      if (outcome === "rejected_response") {
        await configure(true, url.href, -3);
        await db.prepare("UPDATE service_notifications SET next_attempt = unixepoch() WHERE sequence = ?")
          .bind(delivery.sequence).run();
        await runSweep(Date.now());
        await until(async () => (await db.prepare("SELECT finished FROM service_notifications WHERE sequence = ?")
          .bind(delivery.sequence).first("finished")) > 0);
        assert.equal(providerRequests.filter(({ payload }) => payload.message === message).length, 1);
        assert.equal(deliveryLogs().length, before + 1);
      }
      await db.prepare("DELETE FROM service_notifications WHERE target = ?").bind(isolatedTarget.name).run();
      deliveryCases.delete(message);
    }
    await configure(false);
    const beforeDisabled = deliveryLogs().length;
    const beforeDisabledRequests = providerRequests.length;
    await event({ kind: "other", message: "Disabled notification fixture" });
    assert.equal(await db.prepare("SELECT count(*) AS count FROM service_notifications WHERE target = ?")
      .bind(isolatedTarget.name).first("count"), 0);
    assert.equal(providerRequests.length, beforeDisabledRequests);
    assert.equal(deliveryLogs().length, beforeDisabled);
    assert.equal(secretLogged, false, "structured logs contain notification fixture data");
    providerRequests.length = 0;

    const allEvents = Object.fromEntries([
      "service_ready", "job_added", "paused", "processing", "completed", "failed",
      "storage_limit", "quota", "new_login", "warning", "error", "queue_drained", "rss", "other",
    ].map((name) => [name, 0]));
    notificationSettings.notifications = [
      { name: "mail", kind: "email", enabled: true, categories: ["tv"], events: { completed: 0, rss: 0 },
        url: "https://mail-notify.example.net/send?token=fixture-endpoint", from: "sender@example.net",
        to: ["recipient@example.net"], account: "fixture", token: providerKey },
      { name: "mobile", kind: "pushover", enabled: true, events: { other: 2 }, token: providerKey, user_key: providerKey,
        device: "fixture-mobile", emergency_retry: 45, emergency_expire: 600 },
      { name: "push", kind: "pushbullet", enabled: true, events: {}, api_key: providerKey, device: "fixture-device" },
      { name: "prowl", kind: "prowl", enabled: true, events: { other: -1 }, api_key: providerKey },
      { name: "service", kind: "webhook", enabled: true, events: allEvents,
        url: "https://service-hooks.example.net/events", secret: webhookKey },
    ];
    await api("/api/settings", { method: "PUT", body: JSON.stringify(notificationSettings) });
    const redacted = await api("/api/settings");
    assert.ok(!JSON.stringify(redacted).includes(providerKey) && !JSON.stringify(redacted).includes(webhookKey));
    assert.equal(redacted.notifications[0].url, "");
    await api("/api/settings", { method: "PUT", body: JSON.stringify(redacted) });
    for (const mode of ["test_email", "test_prowl", "test_pushover", "test_pushbullet"]) {
      assert.equal((await arr(mode)).result, true);
    }
    const [{ auth, payload: mail }, { payload: prowl }, { payload: pushover }, push] = providerRequests.splice(0);
    assert.equal(auth, `Bearer ${providerKey}`);
    assert.deepEqual(mail.to, ["recipient@example.net"]);
    assert.equal(mail.from, "sender@example.net");
    assert.equal(mail.account, "fixture");
    assert.equal(prowl.apikey, providerKey);
    assert.equal(prowl.priority, "-1");
    assert.equal(pushover.token, providerKey);
    assert.equal(pushover.user, providerKey);
    assert.equal(pushover.device, "fixture-mobile");
    assert.equal(pushover.priority, "2");
    assert.equal(pushover.retry, "45");
    assert.equal(pushover.expire, "600");
    assert.equal(push.access, providerKey);
    assert.equal(push.payload.device_iden, "fixture-device");

    const emitted = (kind, message) => providerRequests.filter(({ url, payload }) => url.hostname === "service-hooks.example.net"
      && payload.event === kind && (!message || payload.message === message));
    await event({ kind: "service_ready", release: "a".repeat(40) });
    await event({ kind: "service_ready", release: "a".repeat(40) });
    await until(() => emitted("service_ready").length === 1);
    const ready = emitted("service_ready")[0];
    assert.equal(ready.signature, `sha256=${createHmac("sha256", webhookKey).update(ready.body).digest("hex")}`);
    await event({ kind: "other", message: "Controlled delivery retry" });
    await until(() => emitted("other", "Controlled delivery retry").length === 1);
    await until(() => db.prepare("SELECT sequence FROM service_notifications WHERE target = 'service' AND finished = 0 AND attempts = 1").first());
    await db.prepare("UPDATE service_notifications SET next_attempt = unixepoch() WHERE target = 'service' AND finished = 0").run();
    await runSweep(Date.now());
    await until(() => emitted("other", "Controlled delivery retry").length === 2);
    assert.equal(emitted("other", "Controlled delivery retry")[0].id, emitted("other", "Controlled delivery retry")[1].id);
    assert.equal(emitted("service_ready").length, 1);

    const assertion = token({ email: "user@example.net", sub: "fixture-browser", iat: Math.floor(Date.now() / 1000) });
    assert.equal((await request("/", { assertion })).status, 200);
    assert.equal((await request("/", { assertion })).status, 200);
    await until(() => emitted("new_login").length === 1);
    assert.ok(!JSON.stringify(emitted("new_login")).includes("user@example.net"));
    await arr("pause", {});
    await until(() => emitted("paused").length === 1);
    parts.set("<fixture-notification>", ["notification.txt", Buffer.from("notification fixture")]);
    const notified = await add("Notification fixture", ["fixture-notification"], 0, "", { pp: "1", cat: "tv" });
    await until(() => emitted("job_added", "Notification fixture").length === 1);
    await arr("resume", {});
    assert.equal((await finished(notified)).status, "Completed");
    const notificationArchive = await mf.getR2Bucket("COMPLETED", "control");
    assert.ok(await notificationArchive.head(`_indexes/${notified}.nzb`));
    for (const kind of ["resumed", "processing", "completed", "queue_drained"]) {
      await until(() => emitted(kind).length > 0);
    }
    assert.ok(providerRequests.some(({ url, payload }) => (
      url.hostname === "mail-notify.example.net" && payload.event === "completed" && payload.text === "Notification fixture"
    )));
    assert.equal(emitted("new_login").length, 1);
    const remoteNotified = (await arr("addurl", {
      name: "https://index.example.net/notify-grab.nzb", nzbname: "Notification grab", priority: -2, cat: "tv",
    })).nzo_ids[0];
    await until(() => emitted("job_added", "Notification grab").length === 1);
    const remoteRow = await db.prepare("SELECT state, category, grab_index_key FROM jobs WHERE id = ?")
      .bind(remoteNotified).first();
    assert.deepEqual([remoteRow.state, remoteRow.category], ["paused", "tv"]);
    await arr("queue", { name: "delete", value: remoteNotified });
    const notificationStaging = await mf.getR2Bucket("STAGING", "control");
    await until(async () => (await notificationStaging.head(remoteRow.grab_index_key)) === null);

    const quota = { ...notificationSettings, monthly_quota_bytes: 1, quota_period: "daily" };
    await api("/api/settings", { method: "PUT", body: JSON.stringify(quota) });
    await until(() => emitted("quota").length === 1);
    const quotaAlert = (await api("/api/warnings")).alerts.find(({ id }) => id === "quota");
    assert.ok(quotaAlert);
    const quotaStart = await db.prepare("SELECT unixepoch('now', 'start of day') AS start").first("start");
    assert.equal(quotaAlert.dismiss_id, `system-quota-${quotaStart}`);
    await api("/api/warnings", { method: "DELETE", body: JSON.stringify({ id: quotaAlert.dismiss_id }) });
    assert.ok(!(await api("/api/warnings")).alerts.some(({ id }) => id === "quota"));
    assert.ok(Array.isArray((await arr("warnings", { name: "show" })).warnings));
    assert.deepEqual(await arr("warnings", { name: "clear" }), { warnings: [] });
    assert.equal((await arr("config", { name: "create_backup" })).result, true);
    await api("/api/settings", { method: "PUT", body: JSON.stringify({
      ...inputConfig, notifications: [], monthly_quota_bytes: 0,
    }) });
    assert.equal((await api("/api/settings")).monthly_quota_bytes, 0);
  }

  await api("/api/settings", { method: "PUT", body: JSON.stringify({
    ...inputConfig, destination: { kind: "r2" }, notifications: [], retain_completed_nzbs: false,
  }) });
  await api("/api?mode=resume");
  parts.set("<compat-first>", ["compat-first.txt", Buffer.from("first")]);
  parts.set("<compat-second>", ["compat-second.txt", Buffer.from("second")]);
  parts.set("<compat-third>", ["compat-third.txt", Buffer.from("third")]);
  const fileJob = await add("Compatibility files", ["compat-first", "compat-second", "compat-third"], -2, "", { pp: "0" });
  const listFiles = (nzo_id) => arr("get_files", { nzo_id });
  const initialFiles = await listFiles(fileJob);
  assert.equal(initialFiles.editable, true);
  assert.deepEqual(initialFiles.files.map(({ nzf_id }) => nzf_id), ["file-1", "file-2", "file-3"]);
  await arr("move_nzf_bulk", { name: "top", value: fileJob, nzf_ids: "file-2,file-3" });
  assert.deepEqual((await listFiles(fileJob)).files.map(({ nzf_id }) => nzf_id), ["file-2", "file-3", "file-1"]);
  await arr("queue", { name: "delete_nzf", nzo_id: fileJob, nzf_ids: "file-2" });
  assert.deepEqual((await listFiles(fileJob)).files.map(({ nzf_id }) => nzf_id), ["file-3", "file-1"]);
  const fileEdit = { nzo_id: fileJob, nzf_ids: "file-1" };
  assert.deepEqual(await arr("move_nzf_bulk", { ...fileEdit, direction: "up" }),
    { status: true, nzf_ids: ["file-1"] });
  assert.deepEqual((await listFiles(fileJob)).files.map(({ nzf_id }) => nzf_id), ["file-1", "file-3"]);
  await arr("move_nzf_bulk", { ...fileEdit, direction: "bottom", size: "ignored" });
  assert.deepEqual((await listFiles(fileJob)).files.map(({ nzf_id }) => nzf_id), ["file-3", "file-1"]);
  const conflictQuery = new URLSearchParams({ mode: "move_nzf_bulk", ...fileEdit, direction: "down" });
  const conflict = await request(`/api?${conflictQuery}`, {
    headers: { "X-API-Key": key, "x-fixture-file-order": "[0,2]" },
  });
  assert.equal(conflict.status, 409);
  const { ref: conflictRef, ...conflictBody } = await conflict.json();
  assert.match(conflictRef, /^r-[a-f\d]{20}$/);
  assert.deepEqual(conflictBody, {
    status: false, error: "File selection changed or the job started. Reload the files.",
  });
  assert.deepEqual((await listFiles(fileJob)).files.map(({ nzf_id }) => nzf_id), ["file-1", "file-3"]);
  await arr("move_nzf_bulk", { ...fileEdit, direction: "down" });
  assert.deepEqual((await listFiles(fileJob)).files.map(({ nzf_id, bytes }) => [nzf_id, bytes]),
    [["file-3", 5], ["file-1", 5]]);

  const renamePassword = randomBytes(12).toString("base64url");
  await arr("queue", { name: "rename", value: fileJob, value2: "Compatibility & <files>", value3: renamePassword });
  const sealedPassword = await db.prepare("SELECT sealed_password FROM jobs WHERE id = ?").bind(fileJob).first("sealed_password");
  assert.ok(sealedPassword && !sealedPassword.includes(renamePassword));
  const xmlQueue = await request(`/api?mode=queue&output=xml&nzo_ids=${fileJob}`, { headers: { "X-API-Key": key } });
  assert.equal(xmlQueue.status, 200);
  assert.ok(xmlQueue.headers.get("content-type").startsWith("text/xml"));
  const reportXml = await xmlQueue.text();
  assert.match(reportXml, /<queue>.*<slots><slot>.*<filename>Compatibility &amp; &lt;files&gt;<\/filename>/);
  assert.ok(!reportXml.includes(renamePassword));
  await arr("queue", { name: "rename", value: fileJob, value2: "Compatibility files", value3: "" });
  assert.equal(await db.prepare("SELECT sealed_password FROM jobs WHERE id = ?").bind(fileJob).first("sealed_password"), null);
  const filtered = (await arr("queue", { search: "Compatibility files", status: "Paused", limit: 1 })).queue;
  assert.equal(filtered.noofslots, 1);
  assert.equal(filtered.limit, 1);
  assert.equal(filtered.mb, "0.000");
  assert.equal(filtered.slots[0].nzo_id, fileJob);

  const cancellation = await add("Compatibility cancellation", ["compat-cancel"], -2);
  assert.deepEqual(await arr("queue", { name: "delete", search: "compatibility cancellation", del_files: "0" }),
    { status: true, nzo_ids: [cancellation] });
  assert.equal((await arr("queue", { nzo_ids: fileJob })).queue.noofslots, 1);
  assert.equal((await arr("status")).status.storage.kind, "r2");
  assert.ok(Array.isArray((await arr("fullstatus")).status.servers));

  await arr("queue", { name: "resume", value: fileJob });
  assert.equal((await finished(fileJob)).status, "Completed");
  const completedFilesBucket = await mf.getR2Bucket("COMPLETED", "control");
  const fileIndexKey = `_indexes/${fileJob}.nzb`;
  await until(async () => !(await staging.head(fileIndexKey)) && !(await completedFilesBucket.head(fileIndexKey)));
  const filesAfter = await listFiles(fileJob);
  assert.equal(filesAfter.editable, false);
  assert.deepEqual(filesAfter.files.map(({ nzf_id, filename, status, transfer_state, bytes_downloaded }) =>
    [nzf_id, filename, status, transfer_state, bytes_downloaded]),
    [["file-3", "compat-third.txt", "finished", "Finished", 5], ["file-1", "compat-first.txt", "finished", "Finished", 5]]);
  assert.equal((await request(`/api?mode=queue&name=delete_nzf&nzo_id=${fileJob}&nzf_ids=file-3`,
    { headers: { "X-API-Key": key } })).status, 409);

  const replacementJob = await add("Compatibility replacement", ["compat-not-found"], 0, "", { pp: "0" });
  assert.equal((await finished(replacementJob)).status, "Failed");
  assert.equal((await request(`/api?mode=retry&value=${replacementJob}`, {
    method: "POST", body: "<invalid>", headers: { "X-API-Key": key, "Content-Type": "application/x-nzb" },
  })).status, 400);
  assert.equal((await finished(replacementJob)).status, "Failed");
  await db.prepare(
    `INSERT OR REPLACE INTO job_file_progress (job_id, file_id, attempt, position, name, posted_at, bytes, done_bytes, complete)
     SELECT id, 0, attempt, 0, 'old-attempt.txt', 1, 11, 6, 0 FROM jobs WHERE id = ?`,
  ).bind(replacementJob).run();
  await arr("pause");
  parts.set("<compat-replacement>", ["compat-replacement.txt", Buffer.from("replacement")]);
  const replacement = await arr("retry", { value: replacementJob }, {
    method: "POST", body: index(["compat-replacement"]), headers: { "Content-Type": "application/x-nzb" },
  });
  assert.equal(replacement.nzo_id, replacementJob);
  const replacementFiles = await listFiles(replacementJob);
  assert.equal(replacementFiles.editable, true);
  assert.deepEqual(replacementFiles.files.map(({ nzf_id, filename, transfer_state, bytes_downloaded }) =>
    [nzf_id, filename, transfer_state, bytes_downloaded]), [["file-1", "compat-replacement.txt", "Queued", 0]]);
  await arr("resume");
  assert.equal((await finished(replacementJob)).status, "Completed");
  assert.deepEqual((await listFiles(replacementJob)).files.map(({ filename }) => filename), ["compat-replacement.txt"]);
  await arr("pause");
  parts.set("<compat-force>", ["compat-force.txt", Buffer.from("forced")]);
  const normal = await add("Compatibility normal", ["compat-normal"], 0, "", { pp: "0" });
  const forced = await add("Compatibility force", ["compat-force"], 2, "", { pp: "0" });
  assert.equal((await finished(forced)).status, "Completed");
  assert.equal((await arr("queue", { nzo_ids: normal })).queue.slots[0].status, "Queued");
  assert.deepEqual(await arr("queue", { name: "delete", value: "all", search: "Compatibility normal" }),
    { status: true, nzo_ids: [normal] });
  const all = await add("Compatibility all", ["compat-all"], -2);
  assert.deepEqual(await arr("queue", { name: "delete", value: "all" }), { status: true, nzo_ids: [all] });
  await arr("resume");
  if (process.env.NZB_SMOKE_ACTIVE === "1") {
    releasePaused = undefined;
    parts.set("<compat-yield>", ["compat-yield.txt", Buffer.from("yield")]);
    parts.set("<compat-preempt>", ["compat-preempt.txt", Buffer.from("force")]);
    const yielding = await add("Compatibility yielding", ["compat-yield"], 0, "", { pp: "0" });
    await until(() => releasePaused);
    await arr("pause");
    const { PIPELINE } = await mf.getBindings("control");
    const instance = await PIPELINE.get(yielding);
    await until(async () => ["waitingForPause", "paused"].includes((await instance.status()).status));
    const preempting = await add("Compatibility preempting", ["compat-preempt"], 2, "", { pp: "0" });
    releasePaused();
    assert.equal((await finished(preempting)).status, "Completed");
    assert.equal((await instance.status()).status, "paused");
    assert.equal((await arr("queue", { nzo_ids: yielding })).queue.slots[0].status, "Queued");
    await arr("resume");
    assert.equal((await finished(yielding)).status, "Completed");
  }
  process.stdout.write("Queue file controls, replacement retry, XML and compatibility status passed\n");
  const transferSettings = await api("/api/settings");
  const restoreTransfer = structuredClone(transferSettings);
  const [backupProvider, primaryProvider] = transferSettings.servers;
  backupProvider.tier = primaryProvider.tier;
  backupProvider.enabled = primaryProvider.enabled = true;
  backupProvider.connections = primaryProvider.connections = 2;
  backupProvider.policy.pipeline_depth = primaryProvider.policy.pipeline_depth = 2;
  backupProvider.policy.quota_bytes = backupProvider.policy.quota_starting_bytes = 1;
  primaryProvider.policy.quota_bytes = 900;
  primaryProvider.policy.quota_starting_bytes = 650;
  primaryProvider.policy.tls = "tls13_chacha20";
  transferSettings.selftest_host = "network-selftest.example.net";
  transferSettings.download.preflight = false;
  transferSettings.download.parallel_peers = true;
  transferSettings.monthly_quota_bytes = Number.MAX_SAFE_INTEGER;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(transferSettings) });
  const tlsSettings = await api("/api/settings");
  assert.equal(tlsSettings.servers[1].policy.tls, "tls13_chacha20");
  assert.equal(tlsSettings.selftest_host, "network-selftest.example.net");
  assert.equal((await arr("get_config", { section: "misc", keyword: "selftest_host" })).config.misc.selftest_host,
    "network-selftest.example.net");
  assert.deepEqual((await api("/api/benchmarks/run", { method: "POST" })).network_selftest,
    { status: true, address: "203.0.113.12" });
  const directSelftests = selftestRequests;
  const proxyConfig = {
    ...tlsSettings,
    outbound_proxy: {
      host: "proxy.example.net", port: 1080,
      login: { username: "fixture-user", password: randomBytes(16).toString("base64url") },
    },
  };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(proxyConfig) });
  const proxyReadback = await api("/api/settings");
  assert.equal(proxyReadback.outbound_proxy.login.password, "");
  await api("/api/settings", { method: "PUT", body: JSON.stringify(proxyReadback) });
  proxyReadback.outbound_proxy.host = "other-proxy.example.net";
  assert.equal((await request("/api/settings", {
    method: "PUT", headers: { "X-API-Key": key }, body: JSON.stringify(proxyReadback),
  })).status, 400, "redacted credentials cannot move to a new proxy host");
  assert.equal((await api("/api/benchmarks/run", { method: "POST" })).network_selftest.status, false);
  assert.deepEqual(selftestDnsQueries, ["A", "AAAA"]);
  assert.equal(selftestRequests, directSelftests, "private DNS results must never fall back to direct HTTPS");
  const providerWorker = await mf.getWorker("provider-controls");
  proxyConfig.outbound_proxy.host = "127.0.0.1";
  proxyConfig.outbound_proxy.port = 1;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(proxyConfig) });
  await withBatchJob(db, async (job) => {
    const ref = "8a123456789abce0-SEA";
    const response = await providerWorker.fetch("https://articles.internal/articles", {
      method: "POST", headers: { "x-request-id": ref },
      body: JSON.stringify({ job, server: 1, ids: ["<proxy-refused@fixture>"] }),
    });
    const body = Buffer.from(await response.arrayBuffer());
    const envelope = JSON.parse(body.subarray(4, 4 + body.readUInt32LE()));
    assert.deepEqual((envelope.batch ?? envelope).errors, [0], "an unreachable proxy cannot confirm a missing article");
    await until(() => observations.some((line) => line.includes(`ref: '${ref}'`)
      && line.includes("error_class: 'proxy_connect_failed'")));
  });
  await api("/api/settings", { method: "PUT", body: JSON.stringify({ ...tlsSettings, outbound_proxy: null }) });
  await db.prepare("INSERT INTO server_transfer_daily VALUES (?, ?, unixepoch('now', 'start of day'), ?, ?, ?)")
    .bind(primaryProvider.host, primaryProvider.port, 250, 5, 2).run();
  const statusBefore = await arr("server_stats");
  assert.equal(statusBefore.servers[primaryProvider.host].quota_used, 900);
  assert.equal(statusBefore.day, 250);
  await withBatchJob(db, async (job) => {
    assert.equal((await providerWorker.fetch("https://articles.internal/articles", {
      method: "POST", body: JSON.stringify({ job, server: 1, ids: ["<quota-test@fixture>"] }),
    })).status, 423);
  });
  parts.set("<quota-held>", ["quota.txt", empty]);
  const heldByProviders = await add("Provider quota hold", ["quota-held"], 0, "", { pp: "0" });
  await setTimeout(300);
  assert.equal(await db.prepare("SELECT state FROM jobs WHERE id = ?").bind(heldByProviders).first("state"), "queued");
  assert.ok(calls.every(([id]) => id !== "<quota-held>"));
  await arr("queue", { name: "delete", value: heldByProviders });
  await arr("reset_quota", { value: 0 }, { method: "POST" });
  await arr("reset_quota", { value: 1 }, { method: "POST" });
  let providerStats = (await arr("server_stats")).servers[primaryProvider.host];
  assert.equal(providerStats.quota_used, 0);
  assert.equal(providerStats.day, 250);
  await api("/api/server-stats/reset", {
    method: "POST", body: JSON.stringify({ host: primaryProvider.host, port: primaryProvider.port }),
  });
  providerStats = (await arr("server_stats")).servers[primaryProvider.host];
  assert.equal(providerStats.day, 0);
  assert.equal(providerStats.quota_used, 0);
  assert.equal(await db.prepare("SELECT bytes FROM server_stats WHERE host = ?").bind(primaryProvider.host).first("bytes"), 0);
  await arr("disconnect", { value: 1 }, { method: "POST" });
  assert.ok((await api("/api/admin")).quota_used_bytes > 0);
  await arr("reset_quota", {}, { method: "POST" });
  assert.equal(await db.prepare("SELECT quota_epoch FROM queue_control WHERE id = 1").first("quota_epoch"), 1);
  assert.equal((await api("/api/admin")).quota_used_bytes, 0);
  const peerSegments = Array.from({ length: 8 }, (_, position) => {
    const id = `peer-${position + 1}`;
    parts.set(`<${id}>`, ["peer.txt", Buffer.from("abc"), position * 3, 24]);
    return `<segment bytes="3" number="${position + 1}">${id}</segment>`;
  }).join("");
  const peer = (await api("/api?mode=addfile&name=Parallel%20peers.nzb&pp=0", {
    method: "POST", body: `<nzb><file poster="fixture" date="1" subject='"peer.txt" yEnc'><groups><group>alt.test</group></groups><segments>${peerSegments}</segments></file></nzb>`,
  })).nzo_ids[0];
  assert.equal((await finished(peer)).status, "Completed");
  assert.equal((await api("/api/admin")).quota_used_bytes, 24);
  assert.equal(peakPeerBatches, 2, "both provider batches must run concurrently");
  assert.deepEqual(peerBatchRequests.sort(([left], [right]) => left - right), [[0, 4], [1, 4]],
    "send one four-article batch to each provider");
  backupProvider.enabled = false;
  transferSettings.download.parallel_peers = false;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(transferSettings) });
  const runningQuotaSegments = Array.from({ length: 24 }, (_, position) => {
    const id = `quota-running-${position + 1}`;
    parts.set(`<${id}>`, ["quota-running.txt", Buffer.from("abc"), position * 3, 72]);
    return `<segment bytes="3" number="${position + 1}">${id}</segment>`;
  }).join("");
  const runningQuota = (await api("/api?mode=addfile&name=Quota%20during%20download.nzb&pp=0", {
    method: "POST", body: `<nzb><file poster="fixture" date="1" subject='"quota-running.txt" yEnc'><groups><group>alt.test</group></groups><segments>${runningQuotaSegments}</segments></file></nzb>`,
  })).nzo_ids[0];
  await until(() => quotaRaceCharged);
  await setTimeout(200);
  assert.equal(await db.prepare("SELECT state FROM jobs WHERE id = ?").bind(runningQuota).first("state"), "active");
  assert.equal((await arr("server_stats")).servers[primaryProvider.host].quota_used, 900);
  quotaRaceOpen = true;
  await arr("reset_quota", { value: 1 }, { method: "POST" });
  assert.equal((await finished(runningQuota)).status, "Completed");
  assert.equal(calls.filter(([id]) => id === "<quota-running-1>").length, 1);
  const switchedOffSegments = Array.from({ length: 24 }, (_, position) => {
    const id = `switched-off-${position + 1}`;
    parts.set(`<${id}>`, ["switched-off.txt", Buffer.from("abc"), position * 3, 72]);
    return `<segment bytes="3" number="${position + 1}">${id}</segment>`;
  }).join("");
  const switchedOffJob = (await api("/api?mode=addfile&name=Server%20off%20during%20download.nzb&pp=0", {
    method: "POST", body: `<nzb><file poster="fixture" date="1" subject='"switched-off.txt" yEnc'><groups><group>alt.test</group></groups><segments>${switchedOffSegments}</segments></file></nzb>`,
  })).nzo_ids[0];
  await until(() => switchedOff);
  await switchedOff;
  await setTimeout(200);
  assert.equal(await db.prepare("SELECT state FROM jobs WHERE id = ?").bind(switchedOffJob).first("state"), "active",
    "a download waits while its only server is switched off");
  assert.equal(calls.filter(([id]) => id === "<switched-off-17>").length, 0);
  serverOnAgain = true;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(transferSettings) });
  const switchedOn = await finished(switchedOffJob);
  assert.equal(switchedOn.status, "Completed", switchedOn.fail_message);
  assert.equal(calls.filter(([id]) => id === "<switched-off-1>").length, 1);
  backupProvider.enabled = true;
  backupProvider.tier = 3;
  transferSettings.download.parallel_peers = false;
  transferSettings.download.preflight = true;
  transferSettings.download.minimum_completion_percent = 100;
  await api("/api/settings", { method: "PUT", body: JSON.stringify(transferSettings) });
  const quotaSegments = Array.from({ length: 24 }, (_, position) => {
    const id = `quota-wave-${position + 1}`;
    if (position < 16) parts.set(`<${id}>`, ["quota-wave.txt", Buffer.from("abc"), position * 3, 72]);
    return `<segment bytes="3" number="${position + 1}">${id}</segment>`;
  }).join("");
  const quotaWave = (await api("/api?mode=addfile&name=Quota%20during%20preflight.nzb&pp=0", {
    method: "POST", body: `<nzb><file poster="fixture" date="1" subject='"quota-wave.txt" yEnc'><groups><group>alt.test</group></groups><segments>${quotaSegments}</segments></file></nzb>`,
  })).nzo_ids[0];
  assert.match((await finished(quotaWave)).fail_message, /provider errors prevented confirming/);
  await api("/api/settings", { method: "PUT", body: JSON.stringify(restoreTransfer) });
  await checkServerStats(api, (sql, params) => db.prepare(sql).bind(...params).run());
  process.stdout.write("Batched provider history and quota fixtures passed for eight providers\n");
  process.stdout.write("Provider quota, counters, TLS and same-tier routing fixtures passed\n");
}

async function stepStatsSmoke(db) {
  await fixtureSettings();
  const files = Array.from({ length: 16 }, (_, position) => {
    const article = `step-stats-${position}`;
    parts.set(`<${article}>`, [`step-${String(position).padStart(2, "0")}.bin`, Buffer.alloc(1_000 + position, 0x61 + position)]);
    return article;
  });
  await db.batch([
    db.prepare("CREATE TABLE fixture_stats_writes (host TEXT NOT NULL)"),
    ...["INSERT", "UPDATE"].map((event) => db.prepare(`CREATE TRIGGER fixture_stats_${event.toLowerCase()}
      AFTER ${event} ON server_stats BEGIN INSERT INTO fixture_stats_writes VALUES (new.host); END`)),
  ]);
  const id = await add("Step stats", files, 0, "", { pp: "0" });
  const result = await finished(id);
  assert.equal(result.status, "Completed", result.fail_message);
  const writes = (await db.prepare("SELECT host FROM fixture_stats_writes").all()).results;
  assert.ok(writes.length <= files.length, `counters are written at most once per file checkpoint: ${writes.length}`);
  assert.deepEqual(await db.prepare("SELECT bytes, articles_ok, articles_missing, errors FROM server_stats").all()
    .then(({ results }) => results), [{ bytes: 16_120, articles_ok: 16, articles_missing: 0, errors: 0 }]);
  await db.batch(["fixture_stats_insert", "fixture_stats_update"].map((name) => db.prepare(`DROP TRIGGER ${name}`)));
  process.stdout.write("Grouped step counters written with their checkpoints\n");
  await stepStatsResetSmoke(db);
  await stepStatsRetrySmoke(db);
  await stepStatsEvictionSmoke(db);
}

const stepStatsTotals = (sizes) => ({
  bytes: sizes.reduce((sum, size) => sum + size, 0), articles_ok: sizes.length, articles_missing: 0, errors: 0,
});
const readStepStats = (db) => db.prepare("SELECT bytes, articles_ok, articles_missing, errors FROM server_stats").first();
function gateStepStats(name, held) {
  const sizes = Array.from({ length: 16 }, (_, position) => 2_000 + position);
  const files = sizes.map((size, position) => {
    const article = `step-stats-${name}-${position}`;
    parts.set(`<${article}>`, [`${name}-${String(position).padStart(2, "0")}.bin`, Buffer.alloc(size, 0x61 + position)]);
    return article;
  });
  const gates = held.map((position) => {
    const gate = { position, reached: Promise.withResolvers(), release: Promise.withResolvers() };
    articleGates.set(`<${files[position]}>`, () => {
      gate.reached.resolve();
      return gate.release.promise;
    });
    return gate;
  });
  return { sizes, files, gates };
}

async function stepStatsResetSmoke(db) {
  const { sizes, files, gates } = gateStepStats("reset", [4, 10]);
  const { host, port } = await db.prepare("SELECT host, port FROM server_stats").first();
  const id = await add("Step stats reset", files, 0, "", { pp: "0" });
  const zero = stepStatsTotals([]);
  let since = 0;
  for (const { position, reached, release } of gates) {
    await reached.promise;
    await api("/api/server-stats/reset", { method: "POST", body: JSON.stringify({ host, port }) });
    assert.deepEqual(await readStepStats(db), zero);
    release.resolve();
    since = position + 1;
  }
  const result = await finished(id);
  assert.equal(result.status, "Completed", result.fail_message);
  assert.deepEqual(await readStepStats(db), stepStatsTotals(sizes.slice(since)),
    "batches sent before a reset stay out of the counters and later ones count");
  process.stdout.write("Batches in flight during a counter reset stay out of the counters\n");
}

const reached = (point, name) => Promise.race([
  point.promise,
  setTimeout(30_000, undefined, { ref: false }).then(() => { throw new Error(`The fixture never reached ${name}`); }),
]);

// The first try of an article is held across a reset for longer than a control refresh, then refused.
// The retry is sent after the reset, so it counts.
async function resetDuringRetry(article, refusal) {
  const held = Promise.withResolvers();
  const release = Promise.withResolvers();
  let tries = 0;
  articleGates.set(`<${article}>`, async () => {
    tries += 1;
    if (tries > 1) return undefined;
    held.resolve();
    await release.promise;
    return refusal();
  });
  const id = await add(`Counters ${article}`, [article], 0, "", { pp: "0" });
  await reached(held, "held");
  const { servers } = await api("/api/settings");
  for (const { host, port } of servers) {
    await api("/api/server-stats/reset", { method: "POST", body: JSON.stringify({ host, port }) });
  }
  await setTimeout(5_000 / pollDivisor + 100);
  release.resolve();
  const result = await finished(id);
  assert.equal(result.status, "Completed", result.fail_message);
  assert.equal(tries, 2, "the article is read once more after the refusal");
}

async function stepStatsRetrySmoke(db) {
  for (const status of [429, 502]) {
    const article = `step-stats-retry-${status}`;
    parts.set(`<${article}>`, [`${article}.bin`, Buffer.alloc(3_000, 0x61)]);
    await resetDuringRetry(article, () => new Response("fixture refusal", { status }));
    assert.deepEqual(await readStepStats(db), stepStatsTotals([3_000]), `a retry after a ${status} counts in the new generation`);
  }
  process.stdout.write("Retries sent after a counter reset are counted\n");
}

async function laneStatsSmoke(db) {
  const settings = await fixtureSettings();
  await laneOwnershipSmoke(db, "failed");
  await laneOwnershipSmoke(db, "interrupted");
  await delayedClaimSmoke(db);
  await counterFlushSmoke(db);
  db = await checkpointResultSmoke(db);

  settings.servers = [{ ...inputConfig.servers[1], host: "abcdef01.proof.example.net", connections: 4 }];
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  await db.prepare("DELETE FROM server_stats").run();
  const article = "nntp-retry";
  parts.set(`<${article}>`, [`${article}.bin`, Buffer.alloc(3_000, 0x61)]);
  await resetDuringRetry(article, () => new Response("500 try again\r\n"));
  const { articles_ok, errors } = await readStepStats(db) ?? {};
  assert.deepEqual({ articles_ok, errors }, { articles_ok: 1, errors: 0 }, "a lane's own retry counts in the new generation");
  process.stdout.write("Lane socket retries sent after a counter reset are counted\n");
}

const fileCheckpoint = (db, id, file) => db.prepare(`SELECT download_checkpoint FROM job_file_progress
  WHERE job_id = ? AND file_id = ? AND download_checkpoint IS NOT NULL`).bind(id, file).first();
function deferredWrite() {
  return { reached: Promise.withResolvers(), release: Promise.withResolvers() };
}

// Lane 0 writes its counters while lane 1 has read its article but not checkpointed it.
async function laneOwnershipSmoke(db, outcome) {
  await db.prepare("DELETE FROM server_stats").run();
  const sizes = [4_000, 5_000];
  const files = sizes.map((size, lane) => {
    const article = `step-stats-lane-${outcome}-${lane}`;
    parts.set(`<${article}>`, [`${outcome}-${lane}.bin`, Buffer.alloc(size, 0x61 + lane)]);
    return article;
  });
  const lane0 = Promise.withResolvers();
  articleGates.set(`<${files[0]}>`, () => lane0.promise);
  const upload = deferredWrite();
  const write = deferredWrite();
  counterWrites = async (event) => {
    if (event.kind === "put" && event.key.endsWith("-d1/file")) {
      upload.reached.resolve();
      await upload.release.promise;
    }
    if (event.kind === "write" && event.file === 0 && event.counters) {
      write.reached.resolve(event.counters);
      return write.release.promise;
    }
    return false;
  };
  const id = await add(`Counter lanes ${outcome}`, files, 0, "", { pp: "0" });
  await reached(upload.reached, "upload.reached");
  lane0.resolve();
  const written = await reached(write.reached, "write.reached");
  upload.release.resolve();
  await until(() => fileCheckpoint(db, id, 1));
  assert.deepEqual(await readStepStats(db), stepStatsTotals([sizes[1]]),
    "a lane's checkpoint includes its counters while another lane's write is pending");
  assert.deepEqual(written.map(([, , bytes]) => bytes), [sizes[0]], "a lane writes only its own counters");
  if (outcome === "interrupted") {
    const lanes = await mf.getDurableObjectNamespace("LANES", "control");
    await assert.rejects(lanes.get(lanes.idFromName(`${id}-f0`)).fetch("https://lane.internal/fixture-abort"), /fixture lane abort/);
  }
  counterWrites = undefined;
  write.release.resolve(true);
  const result = await finished(id);
  assert.equal(result.status, "Completed", result.fail_message);
  // A failed checkpoint keeps its counters and the step reads the article again. An aborted lane keeps nothing.
  assert.deepEqual(await readStepStats(db),
    stepStatsTotals(outcome === "failed" ? [sizes[0], ...sizes] : sizes));
  process.stdout.write(`Lane counters stay with their checkpoint when another lane's write is ${outcome}\n`);
}

async function delayedClaimSmoke(db) {
  await db.prepare("DELETE FROM server_stats").run();
  const article = "step-stats-delayed-claim";
  parts.set(`<${article}>`, [`${article}.bin`, Buffer.alloc(3_000, 0x61)]);
  const { servers } = await api("/api/settings");
  const sent = () => calls.some(([id]) => id === `<${article}>`);
  let delayed = 0;
  counterWrites = async (event) => {
    if (event.kind !== "claim" || event.phase !== "Downloading" || sent()) return false;
    for (const { host, port } of servers) {
      await api("/api/server-stats/reset", { method: "POST", body: JSON.stringify({ host, port }) });
    }
    await setTimeout(5_000 / pollDivisor + 100);
    delayed += 1;
    return false;
  };
  const id = await add("Counters after a delayed claim", [article], 0, "", { pp: "0" });
  const result = await finished(id);
  counterWrites = undefined;
  assert.equal(result.status, "Completed", result.fail_message);
  assert.ok(delayed > 0, "the claim that seeds the download is delayed");
  assert.deepEqual(await readStepStats(db), stepStatsTotals([3_000]),
    "a batch sent after a delayed claim counts in the new generation");
  process.stdout.write("Batches sent after a delayed phase claim are counted\n");
}

// What a checkpoint write did, by what happens before its step hears about it. The provider's own
// call log says how often the article was sent.
async function checkpointResultSmoke(db) {
  const seen = {};
  for (const outcome of ["committed", "refused", "lost"]) {
    for (const then of ["retry", "restart", "reset"]) {
      const article = `step-stats-checkpoint-${outcome}-${then}`;
      parts.set(`<${article}>`, [`${article}.bin`, Buffer.alloc(4_000, 0x61)]);
      let counts;
      [db, counts] = await checkpointResult(db, outcome, then, index([article]), article);
      seen[`${outcome}, ${then}`] = counts;
    }
  }
  const data = Buffer.alloc(20 * 1024 * 1024 + 13, 0x61);
  const segments = Array.from({ length: Math.ceil(data.length / segmentBytes) }, (_, i) => {
    const body = data.subarray(i * segmentBytes, (i + 1) * segmentBytes);
    parts.set(`<step-stats-checkpoint-parts-${i}>`, ["parts.bin", body, i * segmentBytes, data.length]);
    return `<segment bytes="${body.length}" number="${i + 1}">step-stats-checkpoint-parts-${i}</segment>`;
  });
  const [, { sent, counted }] = await checkpointResult(db, "lost", "retry",
    `<nzb><file poster="fixture" date="1" subject='"parts.bin" yEnc'><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file></nzb>`,
    "step-stats-checkpoint-parts");
  seen["lost, retry, first of three parts"] = { extra: counted - sent };
  process.stdout.write(`Checkpoint results: ${JSON.stringify(seen)}\n`);
  const once = { sent: 1, counted: 1, writes: 1 };
  assert.deepEqual(seen, {
    "committed, retry": once,
    "committed, restart": once,
    "committed, reset": { ...once, counted: 0 },
    // The refused step reads the article again. A restart forgets the first read, a reset leaves it out.
    "refused, retry": { sent: 2, counted: 2, writes: 3 },
    "refused, restart": { sent: 2, counted: 1, writes: 2 },
    "refused, reset": { sent: 2, counted: 1, writes: 3 },
    "lost, retry": once,
    "lost, restart": once,
    "lost, reset": { ...once, counted: 0 },
    "lost, retry, first of three parts": { extra: 0 },
  });
  process.stdout.write("A checkpoint that commits without its result being heard is counted once\n");
  return db;
}

async function checkpointResult(db, outcome, then, nzb, article) {
  await db.prepare("DELETE FROM server_stats").run();
  const held = deferredWrite();
  let writes = 0;
  counterWrites = async (event) => {
    if (event.kind !== "write" || !event.counters) return false;
    if (!event.committed) {
      writes += 1;
      if (writes > 1) return false;
      if (outcome !== "refused") return "ask again";
    }
    held.reached.resolve();
    await held.release.promise;
    return outcome !== "committed";
  };
  const id = await addIndex(article, nzb, 0, { pp: "0" });
  await reached(held.reached, "the checkpoint write");
  assert.equal(await fileCheckpoint(db, id, 0) !== null, outcome !== "refused", `${article} is in the database unless refused`);
  if (then === "restart") {
    await mf.setOptions(miniflareOptions);
    db = await mf.getD1Database("DB", "control");
    // A local restart leaves the workflow where it was. Starting it over resumes from the checkpoints.
    await (await (await mf.getBindings("control")).PIPELINE.get(id)).restart();
  }
  if (then === "reset") {
    const { servers } = await api("/api/settings");
    for (const { host, port } of servers) {
      await api("/api/server-stats/reset", { method: "POST", body: JSON.stringify({ host, port }) });
    }
  }
  held.release.resolve();
  const result = await finished(id);
  assert.equal(result.status, "Completed", result.fail_message);
  counterWrites = undefined;
  const sent = calls.filter(([name]) => name.startsWith(`<${article}`)).length;
  return [db, { sent, counted: (await readStepStats(db))?.articles_ok ?? 0, writes }];
}

// The 15 second write takes the counters of a part whose checkpoint is still being uploaded.
async function counterFlushSmoke(db) {
  await db.prepare("DELETE FROM server_stats").run();
  const data = Buffer.alloc(20 * 1024 * 1024 + 13, 0x61);
  const segments = Array.from({ length: Math.ceil(data.length / segmentBytes) }, (_, i) => {
    const body = data.subarray(i * segmentBytes, (i + 1) * segmentBytes);
    parts.set(`<step-stats-flush-${i}>`, ["flush.bin", body, i * segmentBytes, data.length]);
    return `<segment bytes="${body.length}" number="${i + 1}">step-stats-flush-${i}</segment>`;
  });
  const last = Promise.withResolvers();
  articleGates.set(`<step-stats-flush-${segments.length - 1}>`, () => last.promise);
  const tail = deferredWrite();
  const flush = deferredWrite();
  counterWrites = async (event) => {
    if (event.kind === "put" && event.key.endsWith("/tail-1")) {
      tail.reached.resolve();
      await tail.release.promise;
    }
    if (event.kind === "write" && event.file === undefined) {
      flush.reached.resolve();
      return flush.release.promise;
    }
    return false;
  };
  const id = await addIndex("Counter flush", `<nzb><file poster="fixture" date="1" subject='"flush.bin" yEnc'><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file></nzb>`, 0, { pp: "0" });
  await reached(tail.reached, "tail.reached");
  await setTimeout(15_500);
  last.resolve();
  await reached(flush.reached, "flush.reached");
  tail.release.resolve();
  await setTimeout(1_000);
  assert.equal(await fileCheckpoint(db, id, 0), null, "a checkpoint waits for the write that has its counters");
  counterWrites = undefined;
  flush.release.resolve(true);
  const result = await finished(id);
  assert.equal(result.status, "Completed", result.fail_message);
  const { bytes, articles_ok } = await readStepStats(db);
  assert.deepEqual({ bytes, articles_ok }, { bytes: data.length, articles_ok: segments.length },
    "counters of a failed timed write land with the checkpoint");
  process.stdout.write("A checkpoint waits for a timed counter write and keeps its counters when it fails\n");
}

// Restarts workerd in the middle of a step, which drops everything the isolates held in memory.
async function stepStatsEvictionSmoke(db) {
  const { sizes, files, gates: [gate] } = gateStepStats("evicted", [6]);
  await db.prepare("DELETE FROM server_stats").run();
  const id = await add("Step stats evicted", files, 0, "", { pp: "0" });
  await gate.reached.promise;
  await mf.setOptions(miniflareOptions);
  gate.release.resolve();
  const restarted = await mf.getD1Database("DB", "control");
  const { results } = await restarted.prepare(`SELECT download_checkpoint FROM job_file_progress
    WHERE job_id = ? AND download_checkpoint IS NOT NULL`).bind(id).all();
  assert.equal(results.length, gate.position, "every file before the held one has its checkpoint");
  assert.deepEqual(await readStepStats(restarted), stepStatsTotals(sizes.slice(0, gate.position)),
    "the counters of checkpointed files survive the loss of the isolate");
  process.stdout.write("Checkpointed counters survive an isolate eviction\n");
}

async function laneSmoke(db, bucket) {
  const settings = await fixtureSettings();
  const lanes = [0, 1, 2];
  const segments = 16;
  const bytes = 1_000;
  const submit = (name) => addIndex(name, `<nzb>${lanes.map((lane) => {
    const file = `${name}-${lane}.bin`;
    return `<file poster="fixture" date="1" subject='"${file}" yEnc'><groups><group>alt.test</group></groups><segments>${
      Array.from({ length: segments }, (_, i) => {
        const id = `${name}-${lane}-${i}`;
        parts.set(`<${id}>`, [file, Buffer.alloc(bytes, 0x61 + lane), i * bytes, segments * bytes]);
        return `<segment bytes="${bytes}" number="${i + 1}">${id}</segment>`;
      }).join("")}</segments></file>`;
  }).join("")}</nzb>`, 0, { pp: "0" });
  const completed = async (name, id) => {
    const result = await finished(id);
    assert.equal(result.status, "Completed", result.fail_message);
    for (const lane of lanes) {
      const object = await bucket.get(`tv/${name}-${id}-1/${name}-${lane}.bin`);
      assert.deepEqual(Buffer.from(await object.arrayBuffer()), Buffer.alloc(segments * bytes, 0x61 + lane));
    }
    return calls.filter(([article]) => article.startsWith(`<${name}-`)).length;
  };

  const reached = Promise.withResolvers();
  const release = Promise.withResolvers();
  articleGates.set("<lanes-aborted-0-0>", () => {
    reached.resolve();
    return release.promise;
  });
  const aborted = await submit("lanes-aborted");
  await reached.promise;
  const namespace = await mf.getDurableObjectNamespace("LANES", "control");
  for (const lane of lanes) {
    const stub = namespace.get(namespace.idFromName(`${aborted}-f${lane}`));
    await assert.rejects(stub.fetch("https://lane.internal/fixture-abort"), /fixture lane abort/);
  }
  release.resolve();
  const reread = await completed("lanes-aborted", aborted) - lanes.length * segments;
  assert.ok(reread <= 12, `an aborted lane rereads at most what the lanes held: ${reread}`);
  assert.equal(await completed("lanes-later", await submit("lanes-later")), lanes.length * segments);

  // A version of Articles that keeps unread batches only knows /articles. Lanes wait for the next one.
  // The version after it reads for every lane itself, once no lane's own object holds a connection.
  const providers = await mf.getDurableObjectNamespace("PROVIDERS", "control");
  const fixture = providers.get(providers.idFromName("fixture"));
  const older = async (method, body) => (await fixture.fetch("https://provider.internal/fixture-older", { method, body })).json();
  const times = (asked, route) => asked.filter((path) => path === route).length;
  await older("PUT", "/articles");
  const waiting = await submit("lanes-older");
  for (let tries = 0; tries < 60 && times(await older("GET"), "/lane-articles") <= lanes.length; tries += 1) await setTimeout(500);
  const refused = await older("DELETE");
  assert.ok(times(refused, "/lane-articles") > lanes.length && !refused.includes("/articles"),
    `a lane leaves nothing with an Articles version that never frees it: ${refused}`);
  assert.equal(await completed("lanes-older", waiting), lanes.length * segments);

  await older("PUT", "/lane-articles");
  assert.equal(await completed("lanes-alone", await submit("lanes-alone")), lanes.length * segments);
  const alone = await older("DELETE");
  assert.ok(times(alone, "/lane-articles") >= lanes.length && alone.every((_, at) =>
    times(alone.slice(0, at + 1), "/release") >= 4 * times(alone.slice(0, at + 1), "/lane-articles")),
    `every lane object lets go before a version without leases reads: ${alone}`);

  // The proxy is unreachable, so every batch comes back at once with only errors in its body.
  settings.outbound_proxy = { host: "127.0.0.1", port: 1 };
  await api("/api/settings", { method: "PUT", body: JSON.stringify(settings) });
  const unread = providers.get(providers.idFromName("unread"));
  await withBatchJob(db, async (job) => {
    const body = JSON.stringify({ job, server: 1, ids: Array.from({ length: 16 }, (_, i) => `<unread-${i}>`) });
    for (const batch of [1, 2]) {
      const { status } = await unread.fetch("https://provider.internal/fixture-unread", { method: "POST", body });
      assert.equal(status, 200, `batch ${batch} is served although nobody reads the one before it`);
    }
  });
  process.stdout.write(`Aborted download lanes gave their article slots back, ${reread} articles read again\n`);
}

try {
  const db = await mf.getD1Database("DB", "control");
  await migrate(db, process.argv[2]);
  const bucket = await mf.getR2Bucket("COMPLETED", "control");
  const staging = await mf.getR2Bucket("STAGING", "control");
  const control = await mf.getWorker("control");
  const runSweep = (time) => control.scheduled({ scheduledTime: new Date(time) });
  let queued;
  // Each group starts from the settings of the queue if it runs after it, or else from the fixture.
  const current = async () => queued ?? fixtureSettings();
  const starts = async (mode) => parityModeSmoke(damagedStartSmoke, mode, bucket, staging, await current());
  const misplaced = async (mode) =>
    parityModeSmoke(misplacedVolumeSmoke, mode, bucket, staging, await current(), { reject_duplicates: false });
  const run = {
    queue: async () => { queued = await queueSmoke(db, bucket, staging, runSweep); },
    "parity-names": async () => {
      const settings = await current();
      await parityNameSmoke(bucket, staging, settings);
      await stagedChangeSmoke(bucket, staging, settings);
      await earlierVersionSmoke(db, bucket, staging, settings);
    },
    "damaged-starts-needed": () => starts("needed"),
    "damaged-starts-all": () => starts("all"),
    "misplaced-volumes-needed": () => misplaced("needed"),
    "misplaced-volumes-all": () => misplaced("all"),
    "extracted-scopes": async () => {
      await extractedScopeSmoke(bucket, staging, await current());
      await extractedParitySmoke(bucket, staging, await current());
    },
    archives: () => archiveSmoke(db, bucket, staging, runSweep, queued),
    operations: () => operationsSmoke(db, bucket, staging, runSweep, queued),
    "promised-bytes": async () => promisedBytes(bucket, staging, await current()),
    // These need Workers with other settings, so `all` leaves them out.
    "step-stats": () => stepStatsSmoke(db),
    "lane-stats": () => laneStatsSmoke(db),
    lanes: () => laneSmoke(db, bucket),
    "lane-uploads": async () => {
      const settings = await fixtureSettings();
      const namespace = await mf.getDurableObjectNamespace("LANES", "control");
      await laneUploadsSmoke({
        events: (id) => {
          const ref = `j-${createHash("sha256").update(id).update("\0job").digest("hex").slice(0, 20)}`;
          return observations.filter((line) => line.includes(`job_ref: '${ref}'`));
        },
        addIndex, finished, until, arr, parts, articleGates, calls, db, bucket, staging,
        lane: (id, number) => namespace.get(namespace.idFromName(`${id}-f${number}`)),
        limit: (rate) => api("/api/settings", { method: "PUT", body: JSON.stringify({ ...settings, global_bytes_per_second: rate }) }),
      });
    },
  };
  const runPart = {
    signatures: async () => signatureSmoke(bucket, await fixtureSettings()),
    sfv: async () => sfvManifestSmoke(bucket, staging, await fixtureSettings()),
    "publication-journal": async () => publicationJournalSmoke(db, bucket, staging, await fixtureSettings()),
    "publish-claim": async () => publishClaim(db, bucket, await fixtureSettings()),
    catalogs: async () => archiveCatalogSmoke(db, bucket, staging, await fixtureSettings()),
    "dispatch-window": async () => {
      await fixtureSettings();
      await assertDispatchWindow(db);
    },
    raw: async () => {
      await api("/api/settings", { method: "PUT", body: JSON.stringify({
        ...inputConfig, download: { preflight: true, direct_decode: false, article_cache_mib: 32, retry_delay_ms: 10 },
      }) });
      await assertRawDecode(bucket, await api("/api/settings"));
    },
  };
  // `paused` ends before this.
  assert.deepEqual([...Object.keys(run), "paused"].toSorted(), groups.toSorted(), "groups.mjs lists every group");
  assert.deepEqual(Object.keys(runPart).toSorted(), Object.keys(groupParts).toSorted(), "groups.mjs lists every part");
  if (shard === "doctor" || shard === "client") await clientSmoke(bucket);
  else if (shard === "sample-manual" || shard === "sample-app") await sampleSmoke(bucket, staging);
  else if (shard.startsWith("sample-resume-")) await sampleResumeSmoke(db, bucket, staging, runSweep);
  else if (shard.startsWith("sample-failure-")) await sampleFailureSmoke();
  else if (shard === "all") {
    for (const group of Object.keys(run)) {
      if (!["step-stats", "lane-stats", "lanes", "lane-uploads"].includes(group)) await run[group]();
    }
  } else await (run[shard] ?? runPart[shard])();
  assert.ok(checkpointReads.every(({ reads }) => reads <= 1),
    `a download step reads its files' progress rows in one query: ${JSON.stringify(checkpointReads)}`);
  if (shard === "all" || shard === "queue") {
    assert.ok(checkpointReads.some(({ reads, files }) => reads === 1 && files > 1),
      `a serial download step covered several files: ${JSON.stringify(checkpointReads)}`);
  }
  assert.equal(secretLogged, false, "structured logs contain synthetic credential or payload data");
  console.log(`workerd smoke passed (${shard})`);
} finally {
  await mf.dispose();
}
