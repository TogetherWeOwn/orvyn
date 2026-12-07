const assert = require("node:assert/strict");
const test = require("node:test");
const { setReleaseVersion } = require("./set-release-version.cjs");

test("rewrites only the top-level version of a package.json", () => {
  const source = '{\n  "name": "app",\n  "version": "1.2.3",\n  "dependencies": {\n    "version": "9.9.9"\n  }\n}\n';
  const next = setReleaseVersion(source, "1.3.0", { kind: "package-json" });
  assert.equal(next, source.replace('"1.2.3"', '"1.3.0"'));
});

test("rewrites the [package] version of a Cargo.toml and leaves dependencies alone", () => {
  const source = '[package]\nname = "app"\nversion = "0.1.0"\n\n[dependencies]\nserde = { version = "1.0.0" }\nversion = "7.7.7"\n';
  const next = setReleaseVersion(source, "0.2.0", { kind: "cargo-toml" });
  assert.equal(next, source.replace('version = "0.1.0"', 'version = "0.2.0"'));
});

test("rewrites the [project] version of a pyproject.toml", () => {
  const source = '[build-system]\nrequires = ["hatchling"]\n\n[project]\nname = "app"\nversion = "0.1.0"\n\n[tool.x]\nversion = "5.5.5"\n';
  const next = setReleaseVersion(source, "0.1.1", { kind: "pyproject" });
  assert.equal(next, source.replace('version = "0.1.0"', 'version = "0.1.1"'));
});

test("accepts a PEP 440 development version for a Python nightly", () => {
  const source = '[project]\nname = "app"\nversion = "0.1.0"\n';
  assert.match(setReleaseVersion(source, "0.1.1.dev202609050123", { kind: "pyproject" }), /"0\.1\.1\.dev202609050123"/);
});

test("replaces a VERSION file wholesale", () => {
  assert.equal(setReleaseVersion("0.1.0\n", "0.2.0", { kind: "version-file" }), "0.2.0\n");
});

test("rewrites the named package in a lockfile", () => {
  const source = '[[package]]\nname = "other"\nversion = "1.0.0"\n\n[[package]]\nname = "app"\nversion = "0.1.0"\n';
  const next = setReleaseVersion(source, "0.2.0", { kind: "lock-package", name: "app" });
  assert.equal(next, '[[package]]\nname = "other"\nversion = "1.0.0"\n\n[[package]]\nname = "app"\nversion = "0.2.0"\n');
});

test("rejects an invalid version and a manifest without exactly one version", () => {
  assert.throws(() => setReleaseVersion("{}", "latest", { kind: "package-json" }), /Invalid release version/);
  assert.throws(() => setReleaseVersion("{}\n", "1.0.0", { kind: "package-json" }), /exactly one/);
  assert.throws(() => setReleaseVersion("[package]\nname = 'x'\n", "1.0.0", { kind: "cargo-toml" }), /Expected a version/);
  assert.throws(() => setReleaseVersion("", "1.0.0", { kind: "nope" }), /Unknown version file kind/);
});

test("is idempotent", () => {
  const source = '{\n  "version": "1.0.0"\n}\n';
  assert.equal(setReleaseVersion(source, "1.0.0", { kind: "package-json" }), source);
});
