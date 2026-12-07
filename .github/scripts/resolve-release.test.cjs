const assert = require("node:assert/strict");
const fs = require("node:fs");
const Module = require("node:module");
const path = require("node:path");
const test = require("node:test");

// The scheme is fixed per repository, but both are tested here, so switching a repository's
// scheme never ships untested code. Each load gets its own copy of the module.
const SOURCE = path.join(__dirname, "resolve-release.cjs");
function load(scheme, style = "semver") {
  const text = fs
    .readFileSync(SOURCE, "utf8")
    .replace(/^#!.*\n/, "")
    .replace(/const VERSION_SCHEME = "[^"]*";/, `const VERSION_SCHEME = "${scheme}";`)
    .replace(/const VERSION_STYLE = "[^"]*";/, `const VERSION_STYLE = "${style}";`);
  const copy = new Module(SOURCE, module);
  copy.filename = SOURCE;
  copy.paths = module.paths;
  copy._compile(text, SOURCE);
  return copy.exports;
}

const P = "";
const sha = "0123456789abcdef0123";

test("this repository uses the scheme it was rendered with", () => {
  assert.equal(require("./resolve-release.cjs").VERSION_SCHEME, "semver");
});

test.describe("semver", () => {
  const { resolveBaseVersion, resolvePreviousTag, resolveReleaseMetadata, resolveStableMetadata } =
    load("semver");
  const tags = [
    `${P}v0.9.0`,
    `${P}v1.0.0`,
    `${P}v1.1.0`,
    `${P}v1.2.0-nightly.20260901.5`,
    `${P}v1.2.0-nightly.20260902.7`,
    `${P}v1.2.0-nightly.20260902.12`,
    `${P}v1.2.0-preview.20260903.9`,
    "other-v9.9.9",
  ];

  test("the next version is the newest stable tag plus one patch", () => {
    assert.equal(resolveBaseVersion(tags), "1.1.1");
    assert.equal(resolveBaseVersion([]), "0.0.1");
  });

  test("a nightly carries date and run number, and previews use their own identifier", () => {
    const nightly = resolveReleaseMetadata({ baseVersion: "1.1.1", channel: "nightly", date: "20260905", runNumber: 123, sha });
    assert.equal(nightly.version, "1.1.1-nightly.20260905.123");
    assert.equal(nightly.tag, `${P}v1.1.1-nightly.20260905.123`);
    assert.equal(nightly.short_sha, "0123456789ab");
    const preview = resolveReleaseMetadata({ baseVersion: "1.1.1", channel: "preview", date: "20260905", runNumber: 4, sha });
    assert.equal(preview.tag, `${P}v1.1.1-preview.20260905.4`);
    assert.match(preview.name, /do not install/);
  });

  test("the package version follows the configured style", () => {
    const nightly = { baseVersion: "1.1.1", channel: "nightly", date: "20260905", runNumber: 123, sha };
    assert.equal(load("semver", "semver").resolveReleaseMetadata(nightly).package_version, "1.1.1-nightly.20260905.123");
    assert.equal(load("semver", "pep440").resolveReleaseMetadata(nightly).package_version, "1.1.1.dev202609050123");
  });

  test("stable ships the version the nightly previewed, or the pushed tag", () => {
    assert.deepEqual(resolveStableMetadata(tags, { version: "1.2.0" }), {
      version: "1.2.0",
      package_version: "1.2.0",
      tag: `${P}v1.2.0`,
      name: "Orvyn v1.2.0",
      is_prerelease: "false",
      make_latest: "true",
    });
    assert.equal(resolveStableMetadata(tags, { version: "v1.2.1-rc.1", fromTag: true }).is_prerelease, "true");
    assert.throws(() => resolveStableMetadata(tags, { version: "1.2" }), /Invalid release version/);
  });

  test("release notes diff against the previous build of the same channel", () => {
    assert.equal(resolvePreviousTag(tags, "stable", `${P}v1.2.0`), `${P}v1.1.0`);
    assert.equal(resolvePreviousTag(tags, "stable", `${P}v0.9.0`), "");
    assert.equal(resolvePreviousTag(tags, "stable", `${P}v1.10.0`), `${P}v1.1.0`);
    assert.equal(resolvePreviousTag(tags, "nightly", `${P}v1.2.0-nightly.20260903.20`), `${P}v1.2.0-nightly.20260902.12`);
    assert.equal(resolvePreviousTag(tags, "preview", `${P}v1.2.0-preview.20260904.1`), `${P}v1.2.0-preview.20260903.9`);
    assert.equal(resolvePreviousTag([], "nightly", `${P}v0.0.1-nightly.20260905.1`), "");
  });
});

test.describe("calver-yyyy.mmdd.n", () => {
  const { resolveBaseVersion, resolvePreviousTag, resolveReleaseMetadata, resolveStableMetadata } =
    load("calver-yyyy.mmdd.n", "semver");
  const tags = [
    `${P}v2026.0930.0`,
    `${P}v2026.1204.0`,
    `${P}v2026.1204.1`,
    `${P}v2026.1205.0-nightly.40`,
    `${P}v2026.1205.0-nightly.41`,
    `${P}v2026.1206.0-preview.20261206.3`,
    "other-v2027.0101.0",
  ];

  test("the counter starts at 0 each day and moves past that day's stable releases", () => {
    assert.equal(resolveBaseVersion(tags, "20261205"), "2026.1205.0");
    assert.equal(resolveBaseVersion(tags, "20261204"), "2026.1204.2");
    assert.equal(resolveBaseVersion([], "20270105"), "2027.0105.0");
    assert.throws(() => resolveBaseVersion(tags, "2026-12-05"), /YYYYMMDD/);
  });

  test("a nightly carries the run number, a preview the date and run number", () => {
    const nightly = resolveReleaseMetadata({ baseVersion: "2026.1205.0", channel: "nightly", date: "20261205", runNumber: 42, sha });
    assert.equal(nightly.tag, `${P}v2026.1205.0-nightly.42`);
    assert.equal(nightly.package_version, "2026.1205.0-nightly.42");
    const preview = resolveReleaseMetadata({ baseVersion: "2026.1206.0", channel: "preview", date: "20261206", runNumber: 4, sha });
    assert.equal(preview.tag, `${P}v2026.1206.0-preview.20261206.4`);
  });

  test("package files never get a leading zero", () => {
    const january = resolveReleaseMetadata({ baseVersion: "2027.0105.0", channel: "nightly", date: "20270105", runNumber: 7, sha });
    assert.equal(january.tag, `${P}v2027.0105.0-nightly.7`);
    assert.equal(january.package_version, "2027.105.0-nightly.7");
    assert.equal(
      load("calver-yyyy.mmdd.n", "pep440").resolveReleaseMetadata({ baseVersion: "2027.0105.0", channel: "nightly", date: "20270105", runNumber: 7, sha }).package_version,
      "2027.105.0.dev7",
    );
  });

  test("stable keeps the nightly's day and takes that day's next counter", () => {
    assert.equal(resolveStableMetadata(tags, { version: "2026.1205.0" }).tag, `${P}v2026.1205.0`);
    assert.equal(resolveStableMetadata(tags, { version: "2026.1204.0" }).tag, `${P}v2026.1204.2`);
    const pushed = resolveStableMetadata(tags, { version: "v2026.1204.1", fromTag: true });
    assert.equal(pushed.version, "2026.1204.1");
    assert.equal(pushed.make_latest, "true");
    assert.equal(resolveStableMetadata([], { version: "2027.0105.0" }).package_version, "2027.105.0");
    assert.throws(() => resolveStableMetadata(tags, { version: "1.2.3" }), /Not a calver version/);
  });

  test("release notes diff against the previous build of the same channel", () => {
    assert.equal(resolvePreviousTag(tags, "stable", `${P}v2026.1205.0`), `${P}v2026.1204.1`);
    assert.equal(resolvePreviousTag(tags, "stable", `${P}v2026.1204.1`), `${P}v2026.1204.0`);
    assert.equal(resolvePreviousTag(tags, "stable", `${P}v2026.0930.0`), "");
    assert.equal(resolvePreviousTag(tags, "nightly", `${P}v2026.1206.0-nightly.42`), `${P}v2026.1205.0-nightly.41`);
    assert.equal(
      resolvePreviousTag([...tags, `${P}v2026.1205.1-nightly.43`], "nightly", `${P}v2026.1206.0-nightly.44`),
      `${P}v2026.1205.1-nightly.43`,
    );
    assert.equal(resolvePreviousTag(tags, "preview", `${P}v2026.1206.0-preview.20261206.4`), `${P}v2026.1206.0-preview.20261206.3`);
  });
});
