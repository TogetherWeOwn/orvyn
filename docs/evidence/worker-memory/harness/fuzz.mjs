// usage: DRIVER=<folder> node --experimental-wasm-jspi fuzz.mjs <out.json> [seconds] [seed]
//        DRIVER=<folder> node --experimental-wasm-jspi fuzz.mjs --replay <out.json>
// Searches for the archives that need the most memory: random plans first, then changes to the worst ones so far.
// One family runs at a time, each in its own process. The same seed proposes the same first plans; later ones depend on
// what it measured. A family that fails ends the run, and only a complete run writes a result.
// LANES=3 adds the download lanes to the archives that decode while later volumes still download.
// --replay measures the archives in a result again, so its numbers are exact.
import { scope } from "./bounds.mjs";
import { spawnSync } from "node:child_process";
import { once } from "node:events";
import { readFileSync, rmSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { isMainThread, parentPort, Worker, workerData } from "node:worker_threads";
import { build, pack, unpack } from "./build.mjs";
import { compiled, decode } from "./decode.mjs";

const KIB = 1024, MIB = 1024 * KIB;
const MOST = 160 * MIB;
const SLICED = new Set(["slices", "overlap"]);
const FAMILIES = ["lzma", "chain", "ppmd", "catalog", "rar5", "rar4", "members", "zip", "tar", "intake", "mixed", "rising", "sliced"];

function random(seed) {
  let state = seed >>> 0;
  const next = () => {
    state = state + 0x6d2b79f5 >>> 0;
    let value = Math.imul(state ^ state >>> 15, 1 | state);
    value = value + Math.imul(value ^ value >>> 7, 61 | value) ^ value;
    return ((value ^ value >>> 14) >>> 0) / 2 ** 32;
  };
  const between = (low, high) => low + Math.floor(next() * (high - low + 1));
  const pick = (values) => values[between(0, values.length - 1)];
  return { next, between, pick, chance: (share) => next() < share, list: (low, high, make) => Array.from({ length: between(low, high) }, make) };
}

// The archives that need the most by themselves. A job may send one after anything else.
const LARGEST = [
  { route: "r2", format: "sevenZip", blocks: [{ size: 60 * MIB, coders: [{ type: "lzma2", dictionary: 48 * MIB }] }] },
  { route: "r2", format: "rar5", members: [{ size: 60 * MIB, dictionary: 48 * MIB, filter: { type: 0, length: 4 * MIB - 1, channels: 4 } }] },
  { route: "r2", format: "rar4", members: [{ size: 60 * MIB, arenas: [47, 48], order: 6 }] },
];

function generators(r) {
  // Powers of two and one and a half times them are the sizes real archivers declare.
  const dictionary = (low = 12, high = 27) => r.pick([2, 3]) * 2 ** (r.between(low, high) - 1);
  const size = () => r.pick([1, 70 * KIB, MIB, 9 * MIB, 17 * MIB, 34 * MIB, 50 * MIB, 70 * MIB, 100 * MIB]);
  const small = () => r.pick([1, 3 * KIB, 70 * KIB, MIB]);
  const lzma = (dictionaryBytes) => ({ type: "lzma", dictionary: dictionaryBytes, lc: r.between(0, 8), lp: r.between(0, 4), pb: r.between(0, 4) });
  const route = () => r.pick(["r2", "r2", "s3", "stage", "verify"]);
  // A storage key holds 1024 bytes, so these are among the longest paths the Worker accepts.
  const names = () => r.pick([4, 200, 940]);
  const make = {
    lzma: () => ({ route: route(), format: "sevenZip", blocks: r.list(1, 4, () => ({
      size: size(), coders: [r.chance(0.5) ? lzma(dictionary()) : { type: "lzma2", dictionary: dictionary() }],
    })) }),
    chain: () => {
      const top = r.pick([12, 16, 21, 26]);
      const same = r.chance(0.5) ? lzma(dictionary(12, top)) : null;
      return { route: route(), format: "sevenZip", blocks: [{
        size: small(), coders: r.list(1, 64, () => same ? { ...same } : r.chance(0.8) ? lzma(dictionary(12, top)) : r.pick([
          { type: "lzma2", dictionary: dictionary(12, top) }, { type: "delta" }, { type: "copy" }, { type: "deflate" },
        ])),
      }] };
    },
    ppmd: () => ({ route: route(), format: "sevenZip", blocks: r.list(1, 3, () => ({
      size: r.pick([1, MIB, 18 * MIB, 40 * MIB]),
      coders: [{ type: "ppmd", dictionary: r.between(1, 52) * MIB, order: r.pick([2, 6, 16, 32]) },
        ...r.chance(0.3) ? [{ type: "lzma2", dictionary: dictionary(12, 25) }] : []],
    })) }),
    catalog: () => ({ route: r.pick(["r2", "catalog", "opaque"]), format: "sevenZip", blocks: [{ size: 1, coders: [{ type: "copy" }] }],
      empty: r.pick([0, 4000, 5000, 50_000, 200_000, 460_000, 500_000]), padding: r.pick([0, 60_000, 400_000, 500_000]), nameLength: r.pick([0, 0, 6, 50]),
      ...r.chance(0.5) ? { headerCoders: r.list(1, 64, () => ({ type: "lzma", dictionary: r.pick([4096, 65536]), lc: 8, lp: 0, pb: 0 })), padding: 0 } : {},
      ...r.chance(0.3) ? { blocks: Array(r.pick([100, 4000, 16_000, 100_000])).fill({ size: 1, coders: [{ type: "copy" }] }), empty: 0, padding: 0, nameLength: 0 } : {},
      ...r.chance(0.3) ? { route: route(), empty: 0, padding: 0, nameLength: r.pick([4, 200, 400]), blocks: [
        ...Array(r.pick([500, 2000, 4000])).fill({ size: r.pick([1, 5000]), coders: [{ type: "lzma2", dictionary: 65536 }] }),
        { size: 60 * MIB, coders: [{ type: "lzma2", dictionary: dictionary(23, 26) }] },
      ] } : {} }),
    rar5: () => {
      const members = r.list(1, 5, () => ({
        size: size(), dictionary: dictionary(18, 30), solid: r.chance(0.3), stored: r.chance(0.2),
        ...r.chance(0.5) ? { filter: { type: r.between(0, 3), length: r.pick([1, 60 * KIB, 4 * MIB - 1]), channels: r.between(1, 32) } } : {},
      }));
      const volumes = r.chance(0.4) ? r.between(2, 6) : 1;
      return { route: r.pick([route(), "direct", "opaque", "large"]), format: "rar5", members, volumes };
    },
    // The Worker decodes these 128 MiB at a time, after the download or during it.
    sliced: () => ({ route: r.pick(["slices", "overlap"]), format: "rar5", checksum: true, volumes: r.between(2, 8), members: [{
      size: r.between(257, 330) * MIB, dictionary: dictionary(26, 30),
      ...r.chance(0.5) ? { filter: { type: r.between(0, 3), length: r.pick([1, 60 * KIB, 4 * MIB - 1]), channels: r.between(1, 32) } } : {},
    }] }),
    members: () => {
      const format = r.pick(["rar4", "rar5"]);
      const [little, large] = format === "rar4"
        ? [{ arenas: r.pick([[], [1], [3, 4]]), order: 6 }, { arenas: [r.between(16, 48)], order: 6 }]
        : [{ dictionary: dictionary(18, 26) }, { dictionary: dictionary(23, 26) }];
      return { route: format === "rar5" ? r.pick([route(), "direct"]) : route(), format, names: names(), members: [
        ...Array(r.pick([500, 4000])).fill({ size: r.pick([1, 5000, 20_000]), ...little }),
        ...r.chance(0.5) ? [{ size: 60 * MIB, ...large }] : [],
      ] };
    },
    rar4: () => ({ route: route(), format: "rar4", members: r.list(1, 4, () => ({
      size: r.pick([1, MIB, 18 * MIB, 40 * MIB]), arenas: r.list(0, 6, () => r.between(1, 48)), order: r.pick([2, 6, 16]), stored: r.chance(0.2),
    })) }),
    zip: () => ({ route: r.pick([route(), "catalog", "stored"]), format: "zip", entries: r.pick([1, 3, 400, 4096]), size: r.pick([0, 10, 20 * KIB]),
      method: r.pick([0, 8]), nameLength: r.pick([8, 200, 940, 1900]), extraLength: r.pick([0, 100, 1900]), commentLength: r.pick([0, 100, 1900]), split: r.chance(0.5) }),
    tar: () => ({ route: route(), format: "tar", names: names(), metadata: r.pick([0, 100, 8000]), ...r.chance(0.7) ? { members: r.between(1, 6), size: size() } : { members: r.pick([1000, 4000]), size: r.pick([0, 1, 5000]) } }),
    intake: () => {
      const plan = r.pick([
        () => ({ ...make.chain(), blocks: [{ size: small(), coders: r.list(1, 64, () => lzma(dictionary(12, 23))) }] }),
        () => ({ ...make.catalog(), padding: 0 }),
        () => ({ ...make.lzma(), blocks: r.list(1, 4, () => ({ size: small(), coders: [lzma(dictionary(12, 23))] })) }),
        () => ({ ...make.rar5(), volumes: 1, members: r.list(1, 4, () => ({ size: small(), dictionary: dictionary(18, 24) })) }),
        () => ({ ...make.rar4(), members: r.list(1, 4, () => ({ size: small(), arenas: r.list(1, 4, () => r.between(1, 9)) })) }),
      ])();
      return { ...plan, route: "intake" };
    },
  };
  // Each window is a little larger than the one before, so none fits the space the last one left.
  make.rising = () => {
    const from = r.pick([lzmaBlock, ppmdBlock, rar5Member, rar4Member]);
    const top = r.pick([5, 16, 48]), step = from === rar5Member || from === lzmaBlock ? 8 : 1;
    const windows = r.list(3, 12, () => r.between(step, top * step) / step).sort((a, b) => a - b);
    const items = windows.map((window) => from(window, r.pick([0.2, 1, 6, 17, 20])));
    const key = from === lzmaBlock || from === ppmdBlock ? "blocks" : "members";
    const archive = { route: from === rar5Member ? r.pick([route(), "direct"]) : route(), format: from === rar5Member ? "rar5" : from === rar4Member ? "rar4" : "sevenZip" };
    return r.chance(0.7) ? [{ ...archive, [key]: items }] : items.map((item) => ({ ...archive, [key]: [item] }));
  };
  function lzmaBlock(window, extra) {
    return { size: Math.round(window * MIB + extra * MIB / 4), coders: [{ type: "lzma2", dictionary: window * MIB }] };
  }
  function ppmdBlock(window, size) {
    return { size: Math.round(size * MIB), coders: [{ type: "ppmd", dictionary: window * MIB, order: r.pick([2, 6, 16]) }] };
  }
  function rar5Member(window, size) {
    return { size: Math.round(size * MIB), dictionary: window * MIB, ...r.chance(0.3) ? { filter: { type: r.between(0, 3), length: 4 * MIB - 1, channels: 4 } } : {} };
  }
  function rar4Member(window, size) {
    return { size: Math.round(size * MIB), arenas: [window], order: r.pick([2, 6, 16]) };
  }
  make.mixed = () => r.chance(0.3) ? r.pick(LARGEST) : make[r.pick(["lzma", "ppmd", "rar5", "rar4", "chain", "catalog", "zip", "tar", "intake", "members", "sliced"])]();
  return make;
}

const total = (archive) => {
  const items = archive.blocks ?? (Array.isArray(archive.members) ? archive.members : []);
  return items.length ? items.reduce((sum, { size }) => sum + size, 0) : (archive.size ?? 0) * (archive.entries ?? archive.members ?? 1);
};

/** Regenerates, drops, repeats or reorders one item, or moves one number. */
function change(r, make, family, plan) {
  const next = structuredClone(plan);
  const archive = r.pick(next);
  const lists = [next.length > 1 || family === "mixed" ? next : null, archive.blocks, Array.isArray(archive.members) ? archive.members : null,
    archive.blocks?.length ? r.pick(archive.blocks).coders : null].filter(Boolean);
  const numbers = [];
  const visit = (value) => {
    for (const [key, item] of Object.entries(value)) {
      if (typeof item === "number") numbers.push([value, key]); else if (typeof item === "object") visit(item);
    }
  };
  visit(archive);
  const action = r.between(0, 4);
  if (action <= 1 && lists.length) {
    const list = r.pick(lists);
    const at = r.between(0, list.length - 1);
    if (r.chance(0.5)) list.splice(at, 0, ...Array.from({ length: r.pick([1, 1, 4, 16]) }, () => structuredClone(list[at])));
    else if (list.length > 1) list.splice(at, 1);
  } else if (action === 2) {
    const fresh = [make[family]()].flat()[0];
    const donor = fresh.blocks ?? (Array.isArray(fresh.members) ? fresh.members : null);
    const target = archive.blocks ?? (Array.isArray(archive.members) ? archive.members : null);
    if (donor && target && fresh.format === archive.format) target[r.between(0, target.length - 1)] = donor[0]; else archive.route = fresh.route;
  } else if (numbers.length) {
    const [owner, key] = r.pick(numbers);
    const top = { lc: 8, lp: 4, pb: 4, order: 32, volumes: 9, type: 3, channels: 32, entries: 5000, empty: 500_000, padding: 500_000,
      nameLength: 2000, names: 1000, extraLength: 2000, commentLength: 2000, metadata: 8100, length: 4 * MIB - 1, dictionary: 2 ** 30, size: (SLICED.has(archive.route) ? 340 : 120) * MIB }[key] ?? (Array.isArray(owner) ? 256 : 100);
    const low = { order: 2, volumes: 1, channels: 1, entries: 1, members: 1, length: 1, size: 1, dictionary: 4096 }[key] ?? Number(Array.isArray(owner));
    const moved = r.pick([owner[key] * 2, owner[key] / 2, owner[key] * 1.5, owner[key] + 1, owner[key] - 1, top]);
    owner[key] = Math.max(low, Math.min(top, key === "dictionary" ? Math.ceil(moved / 4096) * 4096 : Math.round(moved)));
  }
  return next;
}

const UPLOAD = 2 * MIB; // MAX_INDEX, the largest bundle the API accepts.

/** A plan the formats allow and this search can afford. */
function usable(plan) {
  return plan.length <= 12 && plan.every((archive) => {
    // These routes refuse a second member, and each one would take 300 MB to build. A mutation can also give them an
    // archive of another format, which has no list of members.
    if (SLICED.has(archive.route) && archive.members?.length !== 1) return false;
    for (const block of archive.blocks ?? []) {
      if (!block.coders.length || block.coders.length > 64) return false;
      if (block.coders.length > 4 && block.size > 2 * MIB) return false;
    }
    if ((archive.blocks?.length ?? 0) > 100 && archive.blocks.some((block) => block.coders[0].type === "ppmd")) return false;
    if ((archive.headerCoders?.length ?? 0) > 64 || archive.headerCoders?.length === 0) return false;
    return (archive.blocks?.length ?? 0) <= 100_000 && (archive.members?.length ?? 0) <= 5000
      && (archive.nameLength ?? 0) + (archive.extraLength ?? 0) + (archive.commentLength ?? 0) < 60_000
      && (archive.empty ?? 0) * Math.max(archive.nameLength ?? 4, 1) < 8e6;
  }) && plan.reduce((sum, archive) => sum + (SLICED.has(archive.route) ? 0 : total(archive)), 0) <= MOST;
}

/** Node keeps an imported driver and its memory as long as the thread, so every plan gets a thread of its own. */
export async function measure(plan) {
  const thread = new Worker(new URL(import.meta.url), { workerData: { plan, compiled } });
  try {
    const [result] = await once(thread, "message");
    return result && { plan, ...result };
  } catch (error) {
    throw new Error(`${JSON.stringify(pack({ plan }).plan).slice(0, 1500)} failed`, { cause: error });
  } finally {
    await thread.terminate();
  }
}

if (!isMainThread) {
  let refused = false;
  const archives = function* () {
    for (const { route, ...archive } of workerData.plan) {
      const volumes = build(archive);
      refused ||= route === "intake" && volumes[0].length > UPLOAD;
      if (refused) return;
      yield { route, volumes };
    }
  };
  const result = await decode(archives());
  parentPort.postMessage(refused ? null : result);
}

async function search(family, seconds, seed) {
  const r = random(seed * 100 + FAMILIES.indexOf(family));
  const make = generators(r);
  const best = [];
  const until = performance.now() + seconds * 1000;
  let runs = 0;
  while (performance.now() < until) {
    const plan = best.length < 4 || r.chance(0.3)
      ? family === "mixed" ? r.list(2, 3, () => make.mixed()) : family === "rising" ? make.rising() : [make[family]()]
      : change(r, make, family, r.pick(best).plan);
    if (!usable(plan)) continue;
    const result = await measure(plan);
    if (!result) continue;
    runs += 1;
    if (best.some(({ plan: known }) => JSON.stringify(known) === JSON.stringify(plan))) continue;
    best.push(result);
    best.sort((a, b) => b.need - a.need);
    best.length = Math.min(best.length, 6);
  }
  const followed = [];
  for (const largest of best.length ? LARGEST : []) followed.push(await measure([...best[0].plan, largest]));
  return { family, runs, best, followed: followed.sort((a, b) => b.need - a.need) };
}

/** The worst archives of every family one after another in one isolate, with the largest ones before and after them. */
async function everything(families) {
  const plans = families.map(({ best }) => best).sort((a, b) => a.need - b.need);
  return measure([...LARGEST, ...plans.flatMap(({ plan }) => plan), ...LARGEST]);
}

const mb = (bytes) => (bytes / 1e6).toFixed(1).padStart(6);
const line = (name, { need, memory, js }) => `${name.padEnd(28)} need ${mb(need)} MB, wasm ${mb(memory)}, js ${mb(js)}`;

if (isMainThread && process.argv[1] === fileURLToPath(import.meta.url)) {
  const [out, seconds = "60", seed = "1", family] = process.argv.slice(2);
  if (out === "--replay") {
    const { families, everything } = JSON.parse(readFileSync(seconds));
    for (const { family: name, best, followed } of families) {
      if (best) console.log(line(name, await measure(unpack(best.plan))));
      if (followed) console.log(line(`${name}, then a large one`, await measure(unpack(followed.plan))));
    }
    if (everything) console.log(line("everything in one isolate", await measure(unpack(everything.plan))));
    console.log(`the replay itself held at most ${mb(scope().peak)} MB`);
  } else if (family === "everything") {
    writeFileSync(out, JSON.stringify(await everything(JSON.parse(readFileSync(`${out}.families`)))));
  } else if (family) {
    writeFileSync(out, JSON.stringify(await search(family, Number(seconds), Number(seed))));
  } else {
    const started = performance.now();
    const clock = () => Math.round((performance.now() - started) / 1000);
    const part = `${out}.part`;
    const run = (name, tries = 5) => {
      const from = clock();
      const { status, signal, error, stderr } = spawnSync(process.execPath, [...process.execArgv, process.argv[1], part, seconds, seed, name],
        { stdio: ["ignore", "inherit", "pipe"], encoding: "utf8", maxBuffer: 1 << 28 });
      const { killed } = scope();
      // V8 in Node 24 sometimes fails this check of its own while it frees the code of an ended thread.
      if (!killed && tries > 1 && stderr?.includes("Check failed: jit_page_")) {
        console.log(`${name}: V8 crashed between two archives, so this search starts again`);
        return run(name, tries - 1);
      }
      if (status !== 0 || killed) throw new Error(`${name} did not finish (${signal ?? error ?? `status ${status}`}, ${killed} killed)\n${stderr?.slice(0, 2000)}`);
      return { from, until: clock(), ...JSON.parse(readFileSync(part)) };
    };
    try {
      const found = FAMILIES.map((name) => {
        const result = run(name);
        if (!result.best.length || result.followed.length !== LARGEST.length) throw new Error(`${name} has no complete result`);
        const { best: [best], followed: [followed], ...rest } = result;
        console.log(`${line(name, best)}, ${String(rest.runs).padStart(4)} runs, then a large archive ${mb(followed.need)}`);
        return { ...rest, best, followed };
      });
      writeFileSync(`${part}.families`, JSON.stringify(found));
      const all = run("everything");
      console.log(line("everything in one isolate", all));
      const memory = scope();
      console.log(`the search itself held at most ${mb(memory.peak)} MB of ${mb(memory.limit)}`);
      writeFileSync(out, `${JSON.stringify({ seed: Number(seed), seconds: Number(seconds), scope: memory, families: found.map(pack), everything: pack(all) })}\n`);
    } finally {
      for (const path of [part, `${part}.families`]) rmSync(path, { force: true });
    }
  }
}
