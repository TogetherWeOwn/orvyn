// Checks that a job either fails with an empty folder, or puts every file that was posted into the folder
// that its history names. What was posted decides the verdict, not what the job reports.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";

const hash = (body) => createHash("sha256").update(body).digest("hex");

export async function promisedBytesSmoke(context) {
  const { addIndex, bucket, crc32, film, finished, par2Index, parts, rawFrames, save, settings, stagedHeads, staging, storedZip, yencFrame } = context;
  let posted = 0;
  // A file in articles of the given sizes. Lost articles are in the NZB, but not on the server. `sums` has one
  // mark for each article: the checksum of the whole file that it gives. `w` is the one of the film, `b` the
  // one of this file, `o` the one of a third file and `-` none. `arrives` are the bytes that the server has, when
  // they are not the ones that were posted. That shows only in the articles that have no checksum, the `bare` ones.
  // With `own`, an article gives its own checksum in the place of the one of the whole file, as some posters do.
  const article = (file, raw) => {
    const { body, name, arrives = body, sizes = [body.length], lost = [], sums = "", bare = [], own = false } = file;
    const id = `${raw ? "download-raw" : "promised"}-bytes-${posted++}`;
    let offset = 0;
    const segments = sizes.map((size, number) => {
      const part = arrives.subarray(offset, offset + size);
      const whole = own ? crc32(body.subarray(offset, offset + size)) : { w: crc32(film), b: crc32(body), o: 0x12345678 }[sums[number]];
      const gone = [lost].flat().includes(number);
      const checked = !bare.includes(number) || whole === crc32(part);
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
  const check = (name, downloads, refuse = false, files = described, pp = "1", notes) => cases.push({ name, downloads, refuse, files, pp, notes });

  const omittedParity = (name) => [false, described, "1", [name + " could not be checked."]];

  // Files that a set does not describe, but that look like its volumes or have the name of its file.
  for (const [state, base] of [["whole", whole], ["damaged", hurt]]) {
    for (const name of ["x.par2", "X.PAR2", "swap.vol2+1.par2"]) {
      const more = { name, body: lone };
      check(`ordinary ${name} beside a ${state} film`, [base, ...pair, more]);
      check(`ordinary ${name} with a checksum beside a ${state} film`, [base, ...pair, { ...more, sums: "b" }]);
      for (const lost of [0, 1]) {
        const cut = { ...more, sizes: [4_096, 4_904], lost };
        check(`incomplete ${name} without article ${lost} beside a ${state} film`, [base, ...pair, cut], ...(lost === 0 ? omittedParity(name) : [true]));
        check(`incomplete ${name} without article ${lost} and with a checksum beside a ${state} film`, [base, ...pair, { ...cut, sums: "bb" }], true);
      }
      check(`lost ${name} beside a ${state} film`, [base, ...pair, { ...more, lost: 0 }], ...omittedParity(name));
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

  // Without an article, only an exact name and size can identify one missing file.
  for (const name of ["film.bin", "FILM.BIN", "holiday.bin", scrambled]) {
    for (const sizes of [[20_000], five]) {
      const gone = { name, body: film, sizes, lost: sizes.map((_, number) => number) };
      check(`lost ${name} of ${sizes.length} articles and enough recovery data`, [gone, enough], name !== "film.bin",
        described, "1", ["film.bin was rebuilt from PAR2. No part of the original arrived."]);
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

  // PAR2 can verify the zero fill without writing a replacement. One surviving article has no part CRC.
  const zeros = [["film.bin", Buffer.from(film).fill(0, 4_096, 8_192)]];
  const zeroSet = parity(["zero.par2", par2Index(zeros)]);
  for (const [sums, refuse] of [["----b", false], ["----o", true], ["b---o", true]]) {
    check(`zero gap with whole checksums ${sums}`,
      [{ ...hurt, body: zeros[0][1], bare: [2], sums }, zeroSet], refuse, zeros);
  }

  // Ordinary damage that a set repairs, and the same damage with a byte that contradicts it. The name of the film in
  // another case counts only if the first 16 KiB arrived.
  for (const name of ["film.bin", "FILM.BIN"]) {
    for (const lost of [0, 1, 2, 3, 4]) {
      check(`damaged ${name} without article ${lost}`, [{ name, body: film, sizes: five, lost }, ...pair], name === "FILM.BIN" && lost < 4);
      const at = lost ? 100 : 18_000;
      check(`damaged ${name} without article ${lost} and with another byte ${at}`, [{ name, body: changed(film, at), sizes: five, lost }, ...pair], true);
    }
  }
  for (const lost of [0, 2, 4]) {
    check(`scrambled film without article ${lost} and with its checksum`, [{ name: scrambled, body: film, sizes: five, lost, sums: "wwwww" }, ...pair]);
    check(`scrambled film without article ${lost}`, [{ name: scrambled, body: film, sizes: five, lost }, ...pair], true);
  }

  // With no whole checksum, report a unique damaged volume by name. Duplicate names are ambiguous.
  const slices = [4_500, 1_000, volume[1].length - 5_500];
  for (const [state, base] of [["whole", whole], ["damaged", { ...hurt, lost: 4 }]]) {
    for (const lost of [0, 1, 2]) {
      const cut = { sizes: slices, lost };
      check(`volume without article ${lost} beside a ${state} film`, [base, pair[0], parity(volume, cut)], ...omittedParity(volume[0]));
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
      ["original name", [{ ...lostStart, name: reels[0][0] }, listed, { ...summed, sums: "----b" }, { name: "look.sfv", body: list }], false],
      ["proven", [lostStart, listed, { ...summed, sums: "----b" }, { name: "look.sfv", body: list }], false],
      ["without the SFV", [lostStart, listed, { ...summed, sums: "----b" }], true],
      ["without the checksum of a look-alike", [lostStart, listed, summed, { name: "look.sfv", body: list }], true],
      ["without the checksum of the incomplete file", [{ ...lostStart, sums: "" }, listed, { ...summed, sums: "----b" }, { name: "look.sfv", body: list }], true],
    ]) check(`look-alikes ${names.join(" and ")} ${title}`, [...downloads, ...slices3], refuse, reels);
  }

  // A file that no set describes. All its articles arrived, but one has another byte and no checksum. What else the
  // post says of the file shows the damage. In the healthy twin, the same bytes arrived and the post says the same of
  // them.
  const extra = Buffer.concat([lone, lone]).subarray(0, 14_000);
  const received = changed(extra, 5_000);
  const hex = (body) => crc32(body).toString(16).padStart(8, "0");
  const md5 = (body) => createHash("md5").update(body).digest("hex");
  const list = (name, text) => ({ name, body: Buffer.from(text) });
  const extraFile = (body, more) => ({ name: "extra.mkv", body, arrives: received, sizes: [4_096, 4_096, 5_808], bare: [1], ...more });
  const conflicting = "two checksums of the file";
  const posts = {
    "the checksum of the file in its last article": (body) => [extraFile(body, { sums: "--b" })],
    "the checksum of the file in every article": (body) => [extraFile(body, { sums: "bbb", bare: [0, 1, 2] })],
    [conflicting]: (body) => [extraFile(body, { sums: "b-o" })],
    "the checksum of each article in the wrong place": (body) => [extraFile(body, { own: true, bare: [0, 1, 2] })],
    "an SFV": (body) => [extraFile(body), list("extra.sfv", `extra.mkv ${hex(body)}\n`)],
    "an MD5 list": (body) => [extraFile(body, { bare: [0, 1, 2] }), list("sums.md5", `${md5(body)} *extra.mkv\n`)],
    "an MD5 list and one unchecked article": (body) => [extraFile(body), list("sums.md5", `${md5(body)} *extra.mkv\n`)],
    "an MD5SUMS file": (body) => [list("MD5SUMS", `${md5(film)}  film.bin\n${md5(body)}  extra.mkv\n`), extraFile(body)],
    "an md5sum.txt file with paths": (body) => [extraFile(body), list("md5sum.txt", `${md5(body)}  ./release/extra.mkv\n`)],
    "an MD5 list of another tool": (body) => [extraFile(body), list("Sums.MD5", `\ufeff; made by a tool\r\nMD5 (EXTRA.mkv) = ${md5(body).toUpperCase()}\r\n`)],
    "a long MD5 list": (body) => [extraFile(body), list("sums.md5", `${md5(body)} *extra.mkv\n`.padStart(256 * 1_024, "\n"))],
  };
  const settings3 = [["beside a whole film", [whole, enough], described], ["beside a damaged film", [hurt, enough], described], ["without PAR2", [], []]];
  for (const [title, post] of Object.entries(posts)) {
    for (const [beside, others, files] of settings3) {
      check(`extra file with ${title}, damaged, ${beside}`, [...others, ...post(extra)], true, files);
      check(`extra file with ${title}, healthy, ${beside}`, [...others, ...post(received)], title === conflicting, files);
    }
  }
  check("extra file that is not repaired, damaged", posts["the checksum of the file in its last article"](extra), true, [], "0");
  check("extra file that is not repaired, healthy", posts["the checksum of the file in its last article"](received), false, [], "0");
  check("extra file without a checksum", [whole, enough, extraFile(received, { bare: [0, 1, 2] })]);

  // Another file has the name of the film, and it differs only where nothing arrived or where no checksum was. A list
  // tells it from the film. If all of it arrived, both are published.
  const lists = { "an SFV": (name, body) => list("film.sfv", `${name} ${hex(body)}\n`), "an MD5 list": (name, body) => list("film.md5", `${md5(body)} *${name}\n`) };
  const unchecked = (body) => ({ name: "film.bin", body, arrives: changed(film, 5_000), sizes: five, bare: [1] });
  const cut = (body, name = "film.bin") => ({ name, body, sizes: five, lost: 1 });
  for (const [title, listed] of Object.entries(lists)) {
    for (const [body, other] of [[film, false], [changed(film, 5_000), true]]) {
      const kind = other ? "other film.bin" : "film";
      check(`${kind} with an unchecked article and ${title}`, [unchecked(body), enough, listed("film.bin", body)]);
      check(`${kind} with a lost article and ${title}`, [cut(body), enough, listed("film.bin", body)], other);
      check(`${kind} posted as holiday.bin with a lost article, the film's checksum and ${title}`,
        [{ ...cut(film, "holiday.bin"), sums: "wwwww" }, enough, listed("holiday.bin", body)], other);
      check(`film posted under a scrambled name and ${title} for that name of the ${kind}`, [{ name: scrambled, body: film }, enough, listed(scrambled, body)], other);
      check(`film posted under a scrambled name and ${title} for the name of the ${kind}`, [{ name: scrambled, body: film }, enough, listed("film.bin", body)], other);
      check(`whole film and ${title} of the ${kind}`, [whole, enough, listed("film.bin", body)], other);
    }
    check(`film.bin and FILM.BIN in ${title}`, [whole, enough, { name: "FILM.BIN", body: tail, sizes: five, bare: [4] }, listed("FILM.BIN", tail)], either);
    check(`film.bin and a damaged FILM.BIN in ${title}`, [whole, enough, { name: "FILM.BIN", body: tail, arrives: changed(tail, 19_000), sizes: five, bare: [4] }, listed("FILM.BIN", tail)], true);
  }
  // A list can name the file that numbered parts are joined to. The folder has that file and not its parts.
  const split = (body) => [body.subarray(0, 7_000), body.subarray(7_000)];
  for (const [title, name, text] of [["an SFV", "joined.sfv", (body) => `joined.bin ${hex(body)}\n`], ["an MD5 list", "joined.md5", (body) => `${md5(body)} *joined.bin\n`]]) {
    for (const [state, body] of [["damaged", changed(extra, 9_000)], ["healthy", extra]]) {
      const [first, last] = split(body);
      check(`numbered parts with ${title}, ${state}`, [parity(["joined.bin.001", first]), parity(["joined.bin.002", last], { arrives: split(extra)[1], bare: [0] }), list(name, text(body))],
        state === "damaged", [["joined.bin", body]], "2");
    }
  }

  // The name of the film in another case is another name, and nothing else shows what was lost.
  for (const body of [film, changed(film, 5_000)]) check(`FILM.BIN with a lost article ${body === film ? "of the film" : "of another file"}`, [cut(body, "FILM.BIN"), enough], true);

  // What a list says is no reason to refuse these.
  const healthy = [whole, enough, extraFile(received)];
  for (const [title, name, text] of [
    ["has no usable line", "sums.md5", "see the web site\n"], ["is empty", "sums.md5", ""], ["is no text", "MD5SUMS", Buffer.from(Array.from({ length: 900 }, (_, at) => at % 256))],
    ["has no usable line", "sums.sfv", "see the web site\n"],
    ["is too long to read", "sums.md5", `${md5(received)} *extra.mkv\n`.padEnd(256 * 1_024 + 1, "; a comment\n")],
    ["names a file that the NZB does not have", "sums.md5", `${md5(received)} *extra.mkv\n${md5(lone)} *lone.bin\n`],
    ["names a file that the NZB does not have", "sums.sfv", `extra.mkv ${hex(received)}\nlone.bin ${hex(lone)}\n`],
    ["names itself", "MD5SUMS", `${md5(Buffer.alloc(0))}  MD5SUMS\n${md5(received)}  extra.mkv\n`],
    ["names a volume", "sums.md5", `${md5(enough.body)} *film.par2\n${md5(film)} *film.bin\n`],
    ["has the checksums of an archive's files", "sums.md5", `${md5(lone)} *disc/film.bin\n${md5(film)} *film.bin\n`],
  ]) check(`healthy extra file and a list ${name} that ${title}`, [...healthy, list(name, text)]);
  check("empty file and an MD5 list", [whole, enough, { name: empty[0], body: empty[1] }, list("sums.md5", `${md5(empty[1])} *empty.bin\n`)]);

  // Lists that do not agree, and a list that is damaged.
  const both = [lists["an SFV"]("extra.mkv", received), lists["an MD5 list"]("extra.mkv", received)];
  check("healthy extra file and an SFV and an MD5 list", [...healthy, ...both]);
  check("healthy extra file and an SFV of another file and an MD5 list", [...healthy, lists["an SFV"]("extra.mkv", extra), both[1]], true);
  check("healthy extra file and an MD5 list of another file and an SFV", [...healthy, both[0], lists["an MD5 list"]("extra.mkv", extra)], true);
  check("healthy extra file and two MD5 lists that differ", [...healthy, both[1], list("more.md5", `${md5(extra)} *extra.mkv\n`)], true);
  const line = both[1].body;
  check("healthy extra file and a damaged MD5 list", [...healthy, { ...both[1], arrives: Buffer.from(line.map((byte, at) => at === 3 ? (byte === 48 ? 49 : 48) : byte)), bare: [0] }], true);
  check("healthy extra file and a damaged MD5 list with its checksum", [...healthy, { ...both[1], arrives: changed(line, line.length - 1), sizes: [30, line.length - 30], bare: [1], sums: "-b" }], true);
  const kept = parity(["list.par2", par2Index([["film.md5", line]], 100, true)]);
  check("healthy extra file and a damaged MD5 list that PAR2 repairs", [...healthy, { ...both[1], sizes: [30, line.length - 30], lost: 1 }, kept], false, [...described, ["film.md5", line]]);

  check("conflicting whole checksums with checked articles", [extraFile(received, { sums: "o-b", bare: [] })], true, []);

  check("SFV conflict across case variants", [extraFile(extra),
    list("sums.sfv", `EXTRA.MKV ${hex(extra)}\nextra.mkv ${hex(received)}\n`)], true, []);
  check("checked CRC mismatch", [extraFile(extra, { sums: "--b", bare: [] }),
    list("sums.md5", `${md5(received)} *extra.mkv\n`)], true, []);
  check("checked CRC match", [extraFile(received, { sums: "--b", bare: [] }),
    list("sums.md5", `${md5(received)} *extra.mkv\n`)], false, []);
  check("CRC vs MD5", [extraFile(extra, { sums: "--b" }),
    list("sums.md5", `${md5(received)} *extra.mkv\n`)], true, []);
  check("CRC vs SFV", [extraFile(extra, { sums: "--b" }),
    list("sums.sfv", `extra.mkv ${hex(received)}\n`)], true, []);
  check("same path twice", [extraFile(extra),
    list("sums.md5", `${md5(received)} *./extra.mkv\n${md5(extra)} *./extra.mkv\n`)], true, []);
  check("two lists", [extraFile(extra),
    list("one.md5", `${md5(extra)} *dir/extra.mkv\n`),
    list("two.md5", `${md5(received)} *dir/extra.mkv\n`)], true, []);
  check("consistent CRC and MD5", [extraFile(received, { sums: "--b" }),
    list("sums.md5", `${md5(received)} *extra.mkv\n`)], false, []);

  check("independent checked CRC alone", [extraFile(extra, { sums: "--b", bare: [] })], true, []);
  check("independent checked CRC first", [extraFile(extra, { sums: "b--", bare: [] })], true, []);
  check("independent matching CRC alone", [{ ...extraFile(received, { sums: "--b", bare: [] }), noHead: true }], false, []);
  check("independent matching CRC first", [extraFile(received, { sums: "b--", bare: [] })], false, []);

  {
    const part = (n) => Buffer.from(Array.from({ length: 20_000 }, (_, i) => (i * (7 + n) + n * 13) % 251));
    const set = [0, 1, 2].map((n) => [`show.part${n + 1}.bin`, part(n)]);
    const f = (n, more) => ({ name: set[n][0], body: part(n), sizes: five, sums: "----b", ...more });
    const index = parity(["show.par2", par2Index(set, 20_000)]);
    const body = par2Index(set, 20_000, true);
    const vol = (name, more) => ({ ...parity([name, body]), sizes: [body.length - 9_000, 9_000], sums: "-b", ...more });
    const one = (name, more) => ({ ...parity([name, body]), sums: "b", ...more });
    const all = [f(0), f(1), f(2)], hurt2 = [f(0), f(1, { lost: 2 }), f(2)];
    const spare = one("show.vol1+1.par2", { lost: 0 });
    const good = vol("show.vol0+1.par2");
    const gone = f(1, { lost: [0, 1, 2, 3, 4] });
    const restored = [f(0), gone, f(2), index, good];
    const rebuilt = "show.part2.bin was rebuilt from PAR2. No part of the original arrived.";
    const rr = (name, downloads, ...notes) => check(`recovery note ${name}`, downloads, false, set, "3", notes);
    rr("intact", [...all, index, good]);
    rr("one repair", [...hurt2, index, good]);
    rr("missing member", restored, rebuilt);
    rr("different original, same missing member", [f(0), { ...gone, body: Buffer.alloc(20_000, 87) }, f(2), index, good], rebuilt);
    const missingIndex = { ...index, lost: 0 };
    for (const [title, arrived, missing] of [
      ["volume missing its end", [...all, index], { ...good, lost: 1 }],
      ["missing volume", [...all, index], one(good.name, { lost: 0 })],
      ["missing spare", [...all, index, good], spare],
      ["missing index", [...all, good], missingIndex],
      ["repair without spare", [...hurt2, index, good], spare],
    ]) {
      const note = missing.name + " could not be checked.";
      rr(title, [...arrived, missing], note);
      const other = Buffer.from(missing.body);
      other.fill(87, missing.lost === 1 ? missing.sizes[0] : 0);
      rr(title + " with ordinary data", [...arrived, { ...missing, body: other, parity: false }], note);
    }
    rr("two missing", [...all, good, missingIndex, spare],
      "show.par2 could not be checked.", "show.vol1+1.par2 could not be checked.");
    const reject = (name, downloads) => check("recovery note conflict " + name, downloads, true, set, "3");
    reject("SFV", [...restored, list("show.sfv", `${gone.name} ${hex(part(0))}\n`)]);
    reject("MD5", [...restored, list("MD5SUMS", `${md5(part(0))} *${gone.name}\n`)]);
    reject("CRC", [f(0), f(1, { lost: 1, sums: "----o" }), f(2), index, good]);
    reject("survivor", [f(0), f(1, { lost: 1, arrives: changed(part(1), 100) }), f(2), index, good]);
    reject("size", [f(0), { ...gone, body: part(1).subarray(1), sizes: [19_999], lost: 0 }, f(2), index, good]);
    reject("two posts", [...restored, gone]);
    reject("two spellings", [...restored, { ...gone, name: "SHOW.PART2.BIN" }]);
    reject("duplicate volume name", [...all, index, good, { ...spare, name: good.name }]);
    reject("missing ordinary post", [...all, index, good, { ...spare, name: "another.bin" }]);
    for (const n of [0, 1]) {
      reject("second set " + n, [...restored, parity(["other.par2", par2Index([[gone.name, part(n)]], 20_000, true)])]);
    }
  }

  // Every ordinary file arrived, and each of its articles matched a checksum. Only posts named like PAR2 are lost or
  // damaged, so the job completes and names them.
  {
    const part = (n) => Buffer.from(Array.from({ length: 20_000 }, (_, i) => (i * (9 + n) + n * 17) % 247));
    const set = [0, 1, 2].map((n) => [`own.part${n + 1}.bin`, part(n)]);
    const f = (n, more) => ({ name: set[n][0], body: part(n), sizes: five, sums: "----b", ...more });
    const all = [f(0), f(1), f(2)];
    const [ibody, vbody] = [par2Index(set, 20_000), par2Index(set, 20_000, true)];
    const index = (more) => ({ ...parity(["own.par2", ibody]), sums: "b", ...more });
    const vol = (name, more) => ({ ...parity([name, vbody]), sizes: [vbody.length - 9_000, 9_000], sums: "-b", ...more });
    const v0 = (more) => vol("own.vol0+1.par2", more), v1 = (more) => vol("own.vol1+1.par2", more);
    const gone = { lost: [0, 1] };
    const text = ["own.nfo", Buffer.from("Release notes. ".repeat(40))];
    const nfo = (more) => ({ name: text[0], body: text[1], sums: "b", ...more });
    const pack = ["movie.zip", storedZip([["inner.bin", part(5)]])];
    const zip = (more) => ({ ...parity(pack), sizes: [10_000, pack[1].length - 10_000], sums: "-b", ...more });
    const zidx = (more) => ({ ...parity(["movie.par2", par2Index([pack], 12_288)]), sums: "b", ...more });
    const zvol = (n, more) => ({ ...parity([`movie.vol${n}+1.par2`, par2Index([pack], 12_288, true)]), sums: "b", ...more });
    const [withNfo, unpacked] = [[...set, text], [["movie/inner.bin", part(5)], text]];
    const whole3 = (name, downloads, files, ...missing) =>
      check(`intact files ${name}`, downloads, false, files, "3", missing.map((post) => post + " could not be checked."));
    whole3("control with PAR2", [...all, nfo(), index(), v0(), v1()], withNfo);
    whole3("control archive with PAR2", [zip(), nfo(), zidx(), zvol(0), zvol(1)], unpacked);
    // The ten kinds that failed the trial.
    whole3("archive and nfo, one of two volumes lost", [zip(), nfo(), zidx(), zvol(0), zvol(1, { lost: 0 })], unpacked, "movie.vol1+1.par2");
    whole3("archive and nfo, index lost", [zip(), nfo(), zidx({ lost: 0 }), zvol(0), zvol(1)], unpacked, "movie.par2");
    whole3("nfo, one of two volumes lost", [...all, nfo(), index(), v0(), v1(gone)], withNfo, "own.vol1+1.par2");
    whole3("nfo, a volume lost one article", [...all, nfo(), index(), v0({ lost: 1 })], withNfo, "own.vol0+1.par2");
    whole3("nfo, index lost", [...all, nfo(), index({ lost: 0 }), v0(), v1()], withNfo, "own.par2");
    whole3("only PAR2 post lost", [...all, index({ lost: 0 })], set, "own.par2");
    whole3("one file, only PAR2 post lost", [f(0), index({ lost: 0 })], [set[0]], "own.par2");
    whole3("index and both volumes lost", [...all, index({ lost: 0 }), v0(gone), v1(gone)], set, "own.par2", "own.vol0+1.par2", "own.vol1+1.par2");
    const [badVolume, badIndex] = [{ arrives: changed(vbody, 200) }, { arrives: changed(ibody, 200) }];
    whole3("volume contradicts its checksum", [...all, index(), v0(badVolume)], set, "own.vol0+1.par2");
    whole3("index contradicts its checksum", [...all, index(badIndex), v0()], set, "own.par2");
    // Neighbours of them.
    whole3("archive, only PAR2 post lost", [zip(), nfo(), zidx({ lost: 0 })], unpacked, "movie.par2");
    whole3("all PAR2 damaged", [...all, nfo(), index(badIndex), v0({ ...badVolume, sums: "--" })], [...withNfo, ["own.vol0+1.par2", badVolume.arrives]],
      "own.par2", "own.vol0+1.par2");
    whole3("only PAR2 post contradicts its checksum", [...all, index(badIndex)], set, "own.par2");
    whole3("damaged volume has an article without a checksum", [...all, index(), v0({ ...badVolume, bare: [0], sums: "--" })], set, "own.vol0+1.par2");
    // No set can be read, so nothing shows what the volume lost.
    const short = { sizes: [9_000, vbody.length - 9_000] };
    whole3("only volume lost its start", [...all, v0({ sizes: [vbody.length - 100, 100], lost: 0 })], set, "own.vol0+1.par2");
    whole3("only volume lost its end", [...all, nfo(), v0({ ...short, lost: 1 })], withNfo, "own.vol0+1.par2");
    whole3("volume of another set lost its end", [zip(), zidx(), ...all, v0({ ...short, lost: 1 })], [unpacked[0], ...set], "own.vol0+1.par2");
    const names = list("own.sfv", [...set, ["own.vol1+1.par2", vbody]].map(([name, body]) => `${name} ${hex(body)}\n`).join(""));
    whole3("lost volume that an SFV names", [...all, names, index(), v0(), v1(gone)], [...set, [names.name, names.body]], "own.vol1+1.par2");
    // Without a checksum of its articles, a file can be damaged, and the lost PAR2 data could have shown it.
    const refuse = (name, downloads) => check(`intact files refused ${name}`, downloads, true, set, "3");
    const unproven = { bare: [0], sums: "-----" };
    refuse("unchecked nfo beside a lost index", [...all, nfo(unproven), index({ lost: 0 }), v0()]);
    for (const [title, more] of [["lost", { lost: 0 }], ["damaged", badIndex]]) {
      refuse(`unchecked file, only PAR2 post ${title}`, [f(0), f(1, unproven), f(2), index(more)]);
      refuse(`damaged unchecked file, only PAR2 post ${title}`, [f(0), f(1, { ...unproven, arrives: changed(part(1), 100) }), f(2), index(more)]);
      refuse(`file that contradicts its checksum, only PAR2 post ${title}`, [f(0), f(1, { arrives: changed(part(1), 100) }), f(2), index(more)]);
      refuse(`file without one article, only PAR2 post ${title}`, [f(0), f(1, { lost: 2 }), f(2), index(more)]);
      refuse(`lost file, only PAR2 post ${title}`, [f(0), f(1, { lost: [0, 1, 2, 3, 4] }), f(2), index(more)]);
      refuse(`file that an SFV contradicts, only PAR2 post ${title}`, [...all, list("own.sfv", `${set[1][0]} ${hex(part(0))}\n`), index(more)]);
    }
    refuse("ordinary data named like PAR2 that contradicts its checksum", [...all, index(), v0(), { name: "x.par2", body: lone, arrives: changed(lone, 100), sums: "b" }]);
  }

  // The names of these PAR2 posts do not show what they are. What arrived of them does, so each case above with a lost or
  // damaged PAR2 post comes once more with scrambled names. Nothing shows it if the start of the post is lost.
  const veil = (name) => createHash("md5").update(`veil ${name}`).digest("hex");
  for (const one of [...cases]) {
    const names = new Map();
    let [damaged, shown] = [false, true];
    const downloads = one.downloads.map((file) => {
      if (!/\.par2$/i.test(file.name)) return file;
      names.set(file.name, veil(file.name));
      damaged ||= file.lost !== undefined || file.arrives !== undefined;
      shown &&= ![file.lost].flat().includes(0);
      return { ...file, name: names.get(file.name) };
    });
    if (!damaged) continue;
    const veiled = (text) => [...names].reduce((all, [from, to]) => all.replace(from, to), text);
    cases.push({ ...one, name: `scrambled PAR2 ${one.name}`, downloads, refuse: shown ? one.refuse : true,
      files: one.files.map(([name, body]) => [veiled(name), body]), notes: one.notes?.map(veiled) });
  }

  // Ordinary posts, whose articles have checksums of their own only. The PAR2 posts have scrambled names.
  {
    const part = (n) => Buffer.from(Array.from({ length: 20_000 }, (_, i) => (i * (9 + n) + n * 17) % 247));
    const set = [0, 1, 2].map((n) => [`own.part${n + 1}.bin`, part(n)]);
    const f = (n, more) => ({ name: veil(n), body: part(n), sizes: five, ...more });
    const all = [f(0), f(1), f(2)];
    const [ibody, slice] = [par2Index(set, 20_000), par2Index(set, 20_000, true)];
    // A recovery slice, and then what describes the set three times, each in an article.
    const vbody = Buffer.concat([slice, ibody, ibody]), sizes = [slice.length, ibody.length, ibody.length];
    const [i, a, b] = [10, 11, 12].map(veil);
    const post = (name, body, more) => ({ ...parity([name, body]), ...more });
    const vol = (name, more) => post(name, vbody, { sizes, ...more });
    const [index, spare] = [post(i, ibody), vol(a)];
    const pack = ["movie.zip", storedZip([["inner.bin", part(5)]])];
    const zip = { ...parity(pack), name: veil(5), sizes: [10_000, pack[1].length - 10_000] };
    const [zslice, zindex] = [par2Index([pack], 12_288, true), par2Index([pack], 12_288)];
    const zvol = (name, more) => post(name, Buffer.concat([zslice, zindex, zindex]), { sizes: [zslice.length, zindex.length, zindex.length], ...more });
    const done = (name, downloads, missing, files = set) => check(`scrambled ${name}`, downloads, false, files, "3", missing.toSorted().map((post) => `${post} could not be checked.`));
    const refuse = (name, downloads, files = set) => check(`scrambled refused ${name}`, downloads, true, files, "3");
    const named = [0, 1, 2].map((n) => ({ ...all[n], name: set[n][0] }));
    done("control, everything arrived", [...all, index, spare, vol(b)], []);
    done("control, PAR2 has its own names, a volume lost one article", [...all, { ...index, name: "own.par2" }, { ...spare, name: "own.vol0+1.par2" }, vol("own.vol1+1.par2", { lost: 1 })], ["own.vol1+1.par2"]);
    // Two posts share one .par2 name: only an incomplete copy whose arrived bytes match the set may be omitted.
    done("two posts with one .par2 name, second lost article 1", [...all, { ...index, name: "dup.par2" }, { ...spare, name: "dup.vol0+1.par2" }, vol("dup.vol0+1.par2", { lost: 1 })], ["dup.vol0+1.par2"]);
    refuse("two posts with one .par2 name, second has foreign bytes", [...all, { ...index, name: "dup.par2" }, { ...spare, name: "dup.vol0+1.par2" }, vol("dup.vol0+1.par2", { body: changed(vbody, 200), lost: 1 })]);
    refuse("two posts with one .par2 name, second lost all articles", [...all, { ...index, name: "dup.par2" }, { ...spare, name: "dup.vol0+1.par2" }, vol("dup.vol0+1.par2", { lost: [0, 1, 2] })]);
    for (const lost of [1, 2, [1, 2]]) {
      done(`one of two volumes lost article ${lost}`, [...all, index, spare, vol(b, { lost })], [b]);
      done(`only PAR2, one of two volumes lost article ${lost}`, [...named, index, spare, vol(b, { lost })], [b]);
      done(`the only volume lost article ${lost}`, [...all, index, vol(a, { lost })], [a]);
      done(`the only PAR2 post lost article ${lost}`, [...all, vol(a, { lost })], [a]);
      done(`archive, one of two volumes lost article ${lost}`, [zip, post(i, zindex), zvol(a), zvol(b, { lost })], [b], [["movie/inner.bin", part(5)]]);
      done(`one article of a file lost, a volume repairs it, a spare volume lost article ${lost}`, [all[0], { ...all[1], lost: 2, sums: "----b" }, all[2], index, spare, vol(b, { lost })], [b]);
    }
    done("both volumes lost an article", [...all, index, vol(a, { lost: 1 }), vol(b, { lost: 2 })], [a, b]);
    // The packets of a post without a readable set must follow each other from its start.
    const cut = (body, size) => Array.from({ length: Math.ceil(body.length / size) }, (_, n) => Math.min(size, body.length - n * size));
    for (const lost of [1, 7, cut(slice, 1_500).length - 1]) {
      // No set can be read, so the files keep the names that they were posted with.
      done(`the only PAR2 post has one copy of each packet and lost article ${lost}`, [...named, post(a, slice, { sizes: cut(slice, 1_500), lost })], [a]);
    }
    // Nothing else shows how this post begins or ends, or its last packet, of which there is one copy.
    const single = Buffer.concat([ibody.subarray(0, 64), Buffer.from("the only one")]);
    single.writeUInt32LE(single.length, 8);
    single.write("PAR 2.0\0Creator\0", 48, "latin1");
    createHash("md5").update(single.subarray(32)).digest().copy(single, 16);
    for (const [title, body] of [["", vbody], [" and one more packet", Buffer.concat([vbody, single])]]) {
      const small = cut(body, 1_500);
      for (const lost of [13, 14, 15].filter((article) => article < small.length)) {
        done(`the only PAR2 post has three copies${title} and lost article ${lost}`, [...all, post(a, body, { sizes: small, lost })], [a]);
      }
      done(`the only PAR2 post has three copies${title} and lost its last bytes`, [...all, post(a, body, { sizes: [body.length - 10, 10], lost: 1 })], [a]);
    }
    // The slice in this volume is not the one that its name gives.
    done("a volume with a wrong number in its name lost its first article", [...named, { ...index, name: "own.par2" }, { ...spare, name: "own.vol0+1.par2" },
      post("own.vol1+1.par2", vbody, { sizes: cut(vbody, 1_500), lost: 0 })], ["own.vol1+1.par2"]);
    for (const lost of [1, 2]) done(`index lost article ${lost}`, [...all, spare, post(i, ibody, { sizes: cut(ibody, 200), lost })], [i]);
    // A byte is damaged on its way: in the header of the first packet, in the one of the next packet, or in a packet.
    const fields = { "the magic": 1, "the length": 8, "the packet checksum": 17, "the set ID": 33, "the type": 50 };
    const places = [...[["first", 0], ["next", slice.readUInt32LE(8)]].flatMap(([order, start]) =>
      Object.entries(fields).map(([field, at]) => [`${field} of the ${order} packet`, start + at])), ["a slice", 200], ["the last packet", vbody.length - 1]];
    for (const [place, at] of places) {
      const hit = { arrives: changed(vbody, at) };
      done(`a volume contradicts its checksum in ${place}`, [...all, index, spare, vol(b, { ...hit, sums: "--b" })], [b]);
      done(`an article without a checksum is damaged in ${place}`, [...all, index, spare, vol(b, { ...hit, bare: [0, 1, 2] })], [b]);
      done(`the only PAR2 post contradicts its checksum in ${place}`, [...all, vol(b, { ...hit, sums: "--b" })], [b]);
      done(`the only PAR2 post has no checksum and is damaged in ${place}`, [...all, vol(b, { ...hit, bare: [0, 1, 2] })], [b]);
    }
    // The header of the only slice is lost. Its exponent is the one after the slices of the other volume, or 0.
    const swap = parts.get("<swap-par2>")[1];
    const packets = [];
    for (let at = 0; at < volume[1].length; at += packets.at(-1).length) packets.push(volume[1].subarray(at, at + volume[1].readUInt32LE(at + 8)));
    const [first, last] = packets.filter((packet) => packet.includes("RecvSlic"));
    for (const [title, early, late] of [["second", first, last], ["first", last, first]]) {
      const body = Buffer.concat([swap, late, swap]);
      const cutSlice = post(b, body, { sizes: [swap.length - 10, 200, body.length - swap.length - 190], lost: 1 });
      for (const [beside, others] of [["the other slice", [post(a, Buffer.concat([early, swap]))]], ["both slices", [post(a, volume[1])]], ["no slice", []]]) {
        done(`the header of the ${title} slice is lost beside ${beside}`, [whole, post(i, swap), ...others, cutSlice], [b], described);
      }
    }
    // Ordinary bytes arrived in these, whatever they are named, or nothing shows what they are.
    const [ahead, mixed] = [Buffer.concat([ibody, lone]), Buffer.concat([ibody, lone, ibody])];
    for (const [beside, others] of [["beside a set", [index, spare]], ["without another set", []]]) {
      for (const name of ["data.bin", b]) {
        for (const [kind, body] of [["and other data", ahead], ["around other data", mixed]]) {
          done(`control, whole ${name} with packets ${kind}, ${beside}`, [...all, ...others, { name, body }], [], [...set, [name, body]]);
        }
        refuse(`packets and other data in ${name}, one article lost, ${beside}`, [...all, ...others, { name, body: ahead, sizes: [ahead.length - 4_000, 4_000], lost: 1 }]);
        refuse(`packets and other data in ${name} against its checksum, ${beside}`, [...all, ...others, { name, body: ahead, arrives: changed(ahead, ahead.length - 9), sums: "b" }]);
        for (const [field, at] of Object.entries(fields)) {
          refuse(`packets and other data in ${name}, damaged in ${field} of the first packet, ${beside}`, [...all, ...others, { name, body: ahead, arrives: changed(ahead, at), sums: "b" }]);
        }
        for (const lost of [1, 2, 3]) {
          refuse(`other data between packets in ${name}, article ${lost} lost, ${beside}`, [...all, ...others, { name, body: mixed, sizes: [ibody.length, 3_000, 3_000, 3_000, ibody.length], lost }]);
        }
      }
      refuse(`a PAR2 post lost its first article, ${beside}`, [...all, ...others, vol(b, { lost: 0 })]);
      refuse(`a PAR2 post lost all its articles, ${beside}`, [...all, ...others, vol(b, { lost: [0, 1, 2] })]);
      refuse(`a file lost an article like a PAR2 post, ${beside}`, [all[0], { ...all[1], lost: 2 }, all[2], ...others, vol(b, { lost: 1 })]);
    }
    // What is left after the start of the last packet can be other data, and there is no other PAR2 post to compare it with.
    refuse("the only PAR2 post lost the start of its last packet", [...all, post(i, ibody, { sizes: cut(ibody, 200), lost: 3 })]);
    // All other data is lost. If another post shows how a volume of this set ends, this is none.
    const cutOff = { name: "data.bin", body: ahead, sizes: [ibody.length, lone.length], lost: 1 };
    refuse("packets in data.bin, all other data lost, beside a set", [...all, index, spare, cutOff]);
    done("packets in data.bin, all other data lost, without another set", [...all, cutOff], ["data.bin"]);
    // Nothing that arrived of it differs from a volume, and the note says so.
    done("other data in the lost article of a volume", [...all, index, spare, vol(b, { body: Buffer.concat([slice, lone.subarray(0, ibody.length), ibody]), lost: 1 })], [b]);
    refuse("other data in a slice and a lost article", [...all, index, spare, vol(b, { body: changed(vbody, 200), lost: 1 })]);
  }

  const sameContent = [["clip-one.bin", lone], ["clip-two.bin", lone]];
  check("same-content downloads keep both named outputs", [whole, enough, ...sameContent.map(([name, body]) => ({ name, body }))],
    false, [...described, ...sameContent]);

  // Each case runs in one of the four modes: with articles that the lane decodes or that arrive decoded, and
  // with all volumes from the start or on demand. The digest of a download is known in two of them.
  // `PROMISED_BYTES=0,1` runs all cases in these modes.
  const modes = [[false, false], [true, true], [false, true], [true, false]];
  const chosen = process.env.PROMISED_BYTES?.split(",").map((mode) => {
    assert.match(mode, /^[0-3]$/, "PROMISED_BYTES must select modes 0–3");
    return Number(mode);
  });
  const wanted = new RegExp(process.env.PROMISED_CASE ?? "");
  const { output, reject_duplicates } = settings;
  settings.reject_duplicates = false;
  const wrong = [];
  let jobs = 0;
  for (const [mode, [raw, all]] of modes.entries()) {
    settings.output = { ...output, download_all_parity: all, direct_unpack: false, quick_verify: raw === all, join_numbered_parts: true };
    await save();
    for (const [position, { name, downloads, refuse, files, pp, notes }] of cases.entries()) {
      if (chosen ? !chosen.includes(mode) : position % modes.length !== mode) continue;
      if (!wanted.test(name)) continue;
      const title = `${name} (${raw ? "raw" : "decoded"}, ${all ? "all" : "needed"} volumes)`;
      const job = `PAR2 promised ${mode}-${position}`;
      const id = await addIndex(job, `<nzb><head></head>${downloads.map((file) => article(file, raw)).join("")}</nzb>`, 0, { pp });
      const { status, fail_message, path, storage, stage_log } = await finished(id);
      const { objects } = await bucket.list({ prefix: `tv/${job}-${id}` });
      const folder = `${path?.replace("/media/incoming/", "")}/`;
      const found = new Map(await Promise.all(objects.map(async ({ key }) =>
        [key.startsWith(folder) ? key.slice(folder.length) : `outside ${key}`, hash(Buffer.from(await (await bucket.get(key)).arrayBuffer()))])));
      const problems = [];
      if (downloads[0].noHead && stagedHeads.some((key) => key.startsWith(`_staging/${id}-d`))) {
        problems.push("unexpected HEAD for a fresh single PUT");
      }
      if (status === "Failed") {
        if (objects.length) problems.push(`failed with ${[...found.keys()].join(", ")}`);
        if (refuse === false) problems.push(`refused: ${fail_message}`);
      } else {
        if (objects.some(({ key }) => !key.startsWith(folder))) problems.push("output outside history folder");
        if (!storage?.startsWith(path)) problems.push(`history names ${storage}`);
        const known = new Map([...files, ...downloads.map(({ name, body }) => [name, body])].map(([name, body]) => [hash(body), name]));
        for (const [name, body] of files) if (found.get(name) !== hash(body)) problems.push(`lost ${name}`);
        if (notes) {
          if (status !== "Completed") problems.push("did not complete");
          const notices = stage_log.filter((stage) => stage.actions.includes("notice")).map((stage) => stage.name);
          const audit = (await context.api(`/api/audit/${id}`)).filter((event) => event.state === "notice").map((event) => event.phase);
          for (const messages of [notices, audit]) {
            if (messages.length !== Number(notes.length > 0) || (messages[0] ?? "") !== notes.join(" ")) {
              problems.push("unexpected notes " + JSON.stringify(messages));
            }
          }
          if (found.size !== files.length) problems.push("unexpected output count");
        }
        const expectedDigests = new Set(files.map(([, body]) => hash(body)));
        const remaining = new Map();
        for (const sum of found.values()) remaining.set(sum, (remaining.get(sum) ?? 0) + 1);
        for (const file of downloads.filter((file) => !file.parity)) {
          if (notes?.includes(file.name + " could not be checked.") ||
              notes?.includes(file.name + " was rebuilt from PAR2. No part of the original arrived.")) continue;
          const sum = hash(file.body);
          const count = remaining.get(sum) ?? 0;
          // PAR2 can make one canonical output stand for several arrivals. The explicit output paths
          // were already checked separately above, so a canonical match cannot hide a missing path.
          const represented = expectedDigests.has(sum) ? [...found.values()].includes(sum) : count > 0;
          if (!represented) problems.push(`lost the ${[file.lost ?? []].flat().length ? "incomplete" : "whole"} download ${file.name}`);
          if (count > 0) remaining.set(sum, count - 1);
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
  assert.ok(jobs > 0, "no promised-bytes cases selected");
  console.log(`Every posted file accounted for in ${jobs - wrong.length} of ${jobs} jobs`);
  assert.deepEqual(wrong, [], `${wrong.length} of ${jobs} jobs`);
}
