// Checks that a job either fails with an empty folder, or puts every file that was posted into the folder
// that its history names. What was posted decides the verdict, not what the job reports.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";

const hash = (body) => createHash("sha256").update(body).digest("hex");

export async function promisedBytesSmoke(context) {
  const { addIndex, bucket, crc32, film, finished, par2Index, parts, rawFrames, save, settings, staging, yencFrame } = context;
  let posted = 0;
  // A file in articles of the given sizes. Lost articles are in the NZB, but not on the server. `sums` has one
  // mark for each article: the checksum of the whole file that it gives. `w` is the one of the film, `b` the
  // one of this file, `o` the one of a third file and `-` none. `arrives` are the bytes that the server has, when
  // they are not the ones that were posted. That shows only in the articles that have no checksum, the `bare` ones.
  const article = (file, raw) => {
    const { body, name, arrives = body, sizes = [body.length], lost = [], sums = "", bare = [] } = file;
    const id = `${raw ? "download-raw" : "promised"}-bytes-${posted++}`;
    let offset = 0;
    const segments = sizes.map((size, number) => {
      const part = arrives.subarray(offset, offset + size);
      const whole = { w: crc32(film), b: crc32(body), o: 0x12345678 }[sums[number]];
      const gone = [lost].flat().includes(number);
      const checked = !bare.includes(number);
      if (raw) rawFrames.set(`<${id}-${number}>`, gone ? null : yencFrame(name, body, offset, part, number + 1, whole, checked));
      else if (!gone) parts.set(`<${id}-${number}>`, [name, part, offset, body.length, whole, checked]);
      offset += size;
      return `<segment bytes="${size}" number="${number + 1}">${id}-${number}</segment>`;
    });
    assert.equal(offset, body.length, name);
    return `<file poster="fixture" date="1" subject='"${name}" yEnc'><groups><group>alt.test</group></groups><segments>${segments.join("")}</segments></file>`;
  };

  const [index, volume] = ["<swap-par2>", "<swap-recovery>"].map((id) => parts.get(id));
  // Files that are PAR2 volumes are not promised: a job leaves them out when it has what it needs.
  const parity = ([name, body], more) => ({ name, body, parity: true, ...more });
  const pair = [parity(index), parity(volume)];
  // One block holds the whole film, so this set rebuilds it from nothing.
  const enough = parity(["film.par2", par2Index([["film.bin", film]], 20_000, true)]);
  const five = [4_096, 4_096, 4_096, 4_096, 3_616];
  const changed = (body, ...offsets) => {
    const copy = Buffer.from(body);
    for (const offset of offsets) copy[offset] ^= 0xff;
    return copy;
  };
  // The film, but the bytes of one article are others.
  const gap = (lost) => film.map((byte, at) => at >= lost * 4_096 && at < (lost + 1) * 4_096 ? (at * 7 + 1) % 241 : byte);
  const lone = Buffer.from(Array.from({ length: 9_000 }, (_, i) => (i * 7 + 1) % 241));
  const tail = film.map((byte, at) => at < 16_384 ? byte : byte ^ 0xff);
  const leading = Buffer.concat([index[1], lone]);
  const scrambled = "0f3c5a7e9b1d2f4068a7c9e1b3d5f702";
  const [whole, hurt] = [{ name: "film.bin", body: film }, { name: "film.bin", body: film, sizes: five, lost: 1 }];
  const described = [["film.bin", film]];

  const cases = [];
  // Each case has the downloads and whether the job must fail, or `either` if it may. `files` are what the sets
  // describe.
  const either = "either";
  const check = (name, downloads, refuse = false, files = described) => cases.push({ name, downloads, refuse, files });

  // Files that a set does not describe, but that look like its volumes or have the name of its file.
  for (const [state, base] of [["whole", whole], ["damaged", hurt]]) {
    for (const name of ["x.par2", "X.PAR2", "swap.vol2+1.par2"]) {
      const more = { name, body: lone };
      check(`ordinary ${name} beside a ${state} film`, [base, ...pair, more]);
      check(`ordinary ${name} with a checksum beside a ${state} film`, [base, ...pair, { ...more, sums: "b" }]);
      for (const lost of [0, 1]) {
        const cut = { ...more, sizes: [4_096, 4_904], lost };
        check(`incomplete ${name} without article ${lost} beside a ${state} film`, [base, ...pair, cut], true);
        check(`incomplete ${name} without article ${lost} and with a checksum beside a ${state} film`, [base, ...pair, { ...cut, sums: "bb" }], true);
      }
      check(`lost ${name} beside a ${state} film`, [base, ...pair, { ...more, lost: 0 }], true);
    }
    for (const name of ["data.bin", "data.par2"]) {
      const more = { name, body: leading };
      check(`${name} that starts with packets beside a ${state} film`, [base, ...pair, more]);
      check(`incomplete ${name} that starts with packets beside a ${state} film`, [base, ...pair, { ...more, sizes: [leading.length - 4_000, 4_000], lost: 1 }], true);
    }
  }
  for (const name of ["film.bin", "FILM.BIN"]) {
    for (const [kind, body] of [["short", lone], ["equally long", film.map((byte) => byte ^ 0x5a)], ["equally begun", tail]]) {
      // A job may refuse a file that takes the name of the film but does not begin like it, and two names that
      // differ only in case.
      const [begun, cased] = [kind === "equally begun", name === "FILM.BIN"];
      check(`${kind} other ${name} and enough recovery data`, [{ name, body }, enough], cased && !begun ? either : false);
      check(`${kind} other ${name} beside a scrambled film`, [{ name: scrambled, body: film }, ...pair, { name, body }], cased || !begun ? either : false);
    }
  }

  // The whole film arrived, so another download with its name is one more file.
  for (const name of ["film.bin", "FILM.BIN"]) {
    for (const other of [scrambled, "holiday.bin"]) {
      for (const lost of [0, 1, 2, 3, 4]) {
        for (const first of [true, false]) {
          const order = (extra) => first ? [extra, { name: other, body: film }, ...pair] : [{ name: other, body: film }, extra, ...pair];
          const title = `extra ${name} without article ${lost} ${first ? "before" : "after"} a whole film named ${other}`;
          check(title, order({ name, body: film, sizes: five, lost }), true);
          check(`other ${title}`, order({ name, body: gap(lost), sizes: five, lost }), true);
          if (first) check(`proven ${title}`, order({ name, body: film, sizes: five, lost, sums: "wwwww" }));
          else check(`other ${title} and with a checksum`, order({ name, body: gap(lost), sizes: five, lost, sums: "bbbbb" }), true);
        }
      }
    }
  }
  check("two damaged films", [hurt, { name: "FILM.BIN", body: film, sizes: five, lost: 3 }, ...pair], true);
  check("two proven damaged films", [{ ...hurt, sums: "wwwww" }, { name: "FILM.BIN", body: film, sizes: five, lost: 3, sums: "wwwww" }, ...pair]);

  // Nothing arrived, so nothing shows what it was.
  for (const name of ["film.bin", "FILM.BIN", "holiday.bin", scrambled]) {
    for (const sizes of [[20_000], five]) {
      const gone = { name, body: film, sizes, lost: sizes.map((_, number) => number) };
      check(`lost ${name} of ${sizes.length} articles and enough recovery data`, [gone, enough], true);
      check(`lost ${name} of ${sizes.length} articles beside the film`, [{ name: "copy.bin", body: film }, gone, enough], true);
    }
  }
  check("film that nobody posted", [enough]);
  const empty = ["empty.bin", Buffer.alloc(0)];
  check("empty file", [whole, ...pair, { name: empty[0], body: empty[1] }]);
  check("empty file that a set describes", [whole, { name: empty[0], body: empty[1] }, parity(["both.par2", par2Index([...described, empty])])], false, [...described, empty]);

  // The poster gave the checksum of the film, but a byte that arrived is not in the film.
  for (const name of ["holiday.bin", "FILM.BIN", scrambled]) {
    for (const [state, base] of [["whole", [whole]], ...name === "FILM.BIN" ? [["missing", []]] : [["damaged", [{ ...hurt, sums: "wwwww" }]]]]) {
      for (const [at, lost, sums] of [[0, 4, "w----"], [0, 4, "wwwww"], [4_095, 1, "w----"], [8_192, 1, "----w"], [16_383, 1, "w----"],
        [17_000, 0, "-w---"], [19_999, [1, 2], "----w"], [19_999, 0, "-w---"]]) {
        check(`${name} with another byte ${at} without article ${lost} and film checksums ${sums} beside a ${state} film`,
          [...base, { name, body: changed(film, at), sizes: five, lost, sums }, ...pair], true);
      }
      check(`${name} with two checksums beside a ${state} film`, [...base, { name, body: film, sizes: five, lost: 1, sums: "w---o" }, ...pair], true);
      for (const [lost, sums] of [[4, "w----"], [0, "-w---"], [3, "----w"], [2, "wwwww"]]) {
        check(`${name} without article ${lost} and film checksums ${sums} beside a ${state} film`,
          [...base, { name, body: film, sizes: five, lost, sums }, ...pair]);
      }
    }
  }

  // Ordinary damage that a set repairs, and the same damage with a byte that contradicts it.
  for (const name of ["film.bin", "FILM.BIN"]) {
    for (const lost of [0, 1, 2, 3, 4]) {
      check(`damaged ${name} without article ${lost}`, [{ name, body: film, sizes: five, lost }, ...pair]);
      const at = lost ? 100 : 18_000;
      check(`damaged ${name} without article ${lost} and with another byte ${at}`, [{ name, body: changed(film, at), sizes: five, lost }, ...pair], true);
    }
  }
  for (const lost of [0, 2, 4]) {
    check(`scrambled film without article ${lost} and with its checksum`, [{ name: scrambled, body: film, sizes: five, lost, sums: "wwwww" }, ...pair]);
    check(`scrambled film without article ${lost}`, [{ name: scrambled, body: film, sizes: five, lost }, ...pair], true);
  }

  // A volume with a lost article. Only the checksum of the whole volume shows what the article was.
  const slices = [4_500, 1_000, volume[1].length - 5_500];
  for (const [state, base] of [["whole", whole], ["damaged", { ...hurt, lost: 4 }]]) {
    for (const lost of [0, 1, 2]) {
      const cut = { sizes: slices, lost };
      check(`volume without article ${lost} beside a ${state} film`, [base, pair[0], parity(volume, cut)], true);
      check(`volume without article ${lost} and with its checksum beside a ${state} film`, [base, pair[0], parity(volume, { ...cut, sums: "bbb" })]);
      const start = [0, 4_500, 5_500][lost];
      const foreign = volume[1].map((byte, at) => at >= start && at < start + slices[lost] ? (at * 7 + 1) % 241 : byte);
      check(`other data in the lost article ${lost} of a volume beside a ${state} film`, [base, ...pair, { name: volume[0], body: foreign, ...cut }], true);
      check(`other data in the lost article ${lost} of a volume with a checksum beside a ${state} film`, [base, ...pair, { name: volume[0], body: foreign, ...cut, sums: "bbb" }], true);
    }
  }

  // Two sets, and a file that looks like the film but has the name of a file of the other set. Sets are checked in
  // the order of their IDs. `scarce` is the set that needs blocks of the look-alike to rebuild the film.
  const setId = (set) => {
    const main = set.indexOf("PAR 2.0\0Main") - 16;
    return set.subarray(main, main + 16);
  };
  const second = ["lone.bin", lone];
  const versions = (files, size) => Array.from({ length: 16 }, (_, step) => par2Index(files, size + 4 * step, true));
  for (const [amount, films] of [["enough", versions(described, 20_000)], ["scarce", versions(described, 4_096)]]) {
    for (const [order, sign] of [["first", 1], ["last", -1]]) {
      const [own, others] = films.flatMap((a) => versions([second], 9_000).map((b) => [a, b]))
        .find(([a, b]) => Math.sign(Buffer.compare(setId(a), setId(b))) === sign);
      const sets = [parity(["film.par2", own]), parity(["lone.par2", others])];
      const both = [...described, second];
      const title = `named like a file of the ${order} set and ${amount} recovery data`;
      const alike = { name: "lone.bin", body: changed(film, 5_000) };
      // Without the blocks of the look-alike, which the first set replaced, the film cannot be rebuilt.
      check(`look-alike ${title}`, [alike, ...sets], order === "first" && amount === "scarce" ? either : false, both);
      check(`look-alike ${title} beside the film`, [alike, { name: scrambled, body: film }, ...sets], false, both);
      check(`look-alike without a checksum ${title}`, [{ ...alike, sizes: five, bare: [1] }, ...sets], true, both);
      for (const [lost, sums] of [[1, ""], [4, ""], [4, "bbbbb"]]) {
        check(`incomplete look-alike without article ${lost}${sums && " and with a checksum"} ${title}`,
          [{ ...alike, sizes: five, lost, sums }, { name: scrambled, body: film }, ...sets], true, both);
      }
      // The file itself, damaged on its way in an article without a checksum.
      const spoiled = { name: "lone.bin", body: lone, arrives: changed(lone, 5_000), sizes: [4_096, 4_904], bare: [1] };
      for (const sums of ["", "bb"]) {
        check(`damaged file ${title}${sums && " and with a checksum"}`, [spoiled, { name: scrambled, body: film }, ...sets].map((file) => file === spoiled ? { ...file, sums } : file), false, both);
      }
    }
  }

  // Three sets with one recovery slice each. The first file lost an article, and the poster gave its checksum. The
  // others have look-alikes with an article that has no checksum. An SFV or the poster's checksum of the whole
  // file proves them. The names decide in which order the downloads are looked at.
  const reels = [film, ...[3, 5].map((step) => film.map((byte, at) => (byte + at * step) % 256))].map((body, number) => [`reel-${number}.bin`, body]);
  const slices3 = reels.map((file) => parity([`${file[0]}.par2`, par2Index([file], 4_096, true)]));
  for (const names of [["a", "b"], ["a", "y"], ["z", "b"], ["z", "y"], ["y", "z"]]) {
    const [listed, summed] = names.map((letter, number) => ({ name: `${letter}-look.bin`, body: changed(reels[number + 1][1], 5_000), sizes: five, bare: [2] }));
    const list = Buffer.from(`${listed.name} ${crc32(listed.body).toString(16).padStart(8, "0")}\n`);
    const lostStart = { name: "m-copy.bin", body: film, sizes: five, lost: 0, sums: "wwwww" };
    for (const [title, downloads, refuse] of [
      ["proven", [lostStart, listed, { ...summed, sums: "----b" }, { name: "look.sfv", body: list }], false],
      ["without the SFV", [lostStart, listed, { ...summed, sums: "----b" }], true],
      ["without the checksum of a look-alike", [lostStart, listed, summed, { name: "look.sfv", body: list }], true],
      ["without the checksum of the incomplete file", [{ ...lostStart, sums: "" }, listed, { ...summed, sums: "----b" }, { name: "look.sfv", body: list }], true],
    ]) check(`look-alikes ${names.join(" and ")} ${title}`, [...downloads, ...slices3], refuse, reels);
  }

  // Each case runs in one of the four modes: with articles that the lane decodes or that arrive decoded, and
  // with all volumes from the start or on demand. `PROMISED_BYTES=0,1` runs all cases in these modes.
  const modes = [[false, false], [true, true], [false, true], [true, false]];
  const chosen = process.env.PROMISED_BYTES?.split(",").map(Number);
  const wanted = new RegExp(process.env.PROMISED_CASE ?? "");
  const { output, reject_duplicates } = settings;
  settings.reject_duplicates = false;
  const wrong = [];
  let jobs = 0;
  for (const [mode, [raw, all]] of modes.entries()) {
    settings.output = { ...output, download_all_parity: all, direct_unpack: false, quick_verify: true };
    await save();
    for (const [position, { name, downloads, refuse, files }] of cases.entries()) {
      if (chosen ? !chosen.includes(mode) : position % modes.length !== mode) continue;
      if (!wanted.test(name)) continue;
      const title = `${name} (${raw ? "raw" : "decoded"}, ${all ? "all" : "needed"} volumes)`;
      const job = `PAR2 promised ${mode}-${position}`;
      const id = await addIndex(job, `<nzb><head></head>${downloads.map((file) => article(file, raw)).join("")}</nzb>`, 0, { pp: "1" });
      const { status, fail_message, path, storage } = await finished(id);
      const { objects } = await bucket.list({ prefix: `tv/${job}-${id}` });
      const folder = `${path?.replace("/media/incoming/", "")}/`;
      const found = new Map(await Promise.all(objects.map(async ({ key }) =>
        [key.startsWith(folder) ? key.slice(folder.length) : `outside ${key}`, hash(Buffer.from(await (await bucket.get(key)).arrayBuffer()))])));
      const problems = [];
      if (status === "Failed") {
        if (objects.length) problems.push(`failed with ${[...found.keys()].join(", ")}`);
        if (refuse === false) problems.push(`refused: ${fail_message}`);
      } else {
        if (!storage?.startsWith(path)) problems.push(`history names ${storage}`);
        const known = new Map([...files, ...downloads.map(({ name, body }) => [name, body])].map(([name, body]) => [hash(body), name]));
        for (const [name, body] of files) if (found.get(name) !== hash(body)) problems.push(`lost ${name}`);
        for (const file of downloads.filter((file) => !file.parity)) {
          if (![...found.values()].includes(hash(file.body))) problems.push(`lost the ${[file.lost ?? []].flat().length ? "incomplete" : "whole"} download ${file.name}`);
        }
        for (const [name, sum] of found) if (!known.has(sum)) problems.push(`unknown bytes in ${name}`);
        // The job cannot know that these are the bytes that were posted.
        if (refuse === true && !problems.length) problems.push("completed without proof");
      }
      if ((await staging.list({ prefix: `_staging/${id}-` })).objects.length) problems.push("left staged objects");
      jobs += 1;
      if (chosen) console.log(`${problems.length ? "RED  " : "green"} ${title} | ${status} | ${[...found.keys()].join(", ") || "-"} | ${problems.join("; ")}`);
      if (problems.length) wrong.push(`${title}: ${problems.join("; ")}`);
    }
  }
  Object.assign(settings, { output, reject_duplicates });
  await save();
  console.log(`Every posted file accounted for in ${jobs - wrong.length} of ${jobs} jobs`);
  assert.deepEqual(wrong, [], `${wrong.length} of ${jobs} jobs`);
}
