const fs = require("node:fs");

// One entry per file that carries the release version, with the one-line rewrite that fits its type:
//   package-json  the top-level `"version"` line of a package.json
//   cargo-toml    `version = "..."` inside [package] (or [workspace.package]) of a Cargo.toml
//   pyproject     `version = "..."` inside [project] of a pyproject.toml
//   version-file  a plain VERSION file holding only the version
//   lock-package  `version = "..."` of the named package in Cargo.lock or uv.lock
// A project with no committed version (Go: the tag is the version) lists nothing.
const RELEASE_VERSION_FILES = [];
const VERSION_PATTERN = /^[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$/;

function replaceOnce(source, pattern, replacement, what) {
  const matches = source.match(pattern);
  if (matches?.length !== 1) {
    throw new Error(`Expected exactly one ${what}, found ${matches?.length ?? 0}`);
  }
  return source.replace(pattern, replacement);
}

// Replaces the first `version = "..."` line below a TOML table header.
function replaceTomlVersion(source, tables, version) {
  const lines = source.split("\n");
  let inTable = false;
  let replaced = 0;
  const next = lines.map((line) => {
    if (/^\s*\[/.test(line)) inTable = tables.includes(line.trim());
    if (inTable && replaced === 0 && /^version\s*=\s*"[^"]*"/.test(line)) {
      replaced += 1;
      return line.replace(/^(version\s*=\s*")[^"]*(")/, `$1${version}$2`);
    }
    return line;
  });
  if (replaced !== 1) throw new Error(`Expected a version in ${tables.join(" or ")}`);
  return next.join("\n");
}

// The block of one `[[package]]` entry in a lockfile.
function replaceLockVersion(source, name, version) {
  const block = new RegExp(`(\\[\\[package\\]\\]\\nname = "${name}"\\nversion = ")[^"]*(")`, "g");
  return replaceOnce(source, block, `$1${version}$2`, `lockfile entry for ${name}`);
}

const REWRITERS = {
  "package-json": (source, version) =>
    replaceOnce(
      source,
      /^( {2}"version": ")[^"]*(",?)$/gm,
      `$1${version}$2`,
      "top-level version in the manifest",
    ),
  "cargo-toml": (source, version) =>
    replaceTomlVersion(source, ["[package]", "[workspace.package]"], version),
  pyproject: (source, version) => replaceTomlVersion(source, ["[project]"], version),
  "version-file": (_source, version) => `${version}\n`,
  "lock-package": (source, version, entry) => replaceLockVersion(source, entry.name, version),
};

// Replaces one string literal, so the result needs no formatter and no dependencies.
function setReleaseVersion(source, version, entry) {
  if (!VERSION_PATTERN.test(version)) {
    throw new Error(`Invalid release version: '${version}'.`);
  }
  const rewrite = REWRITERS[entry.kind];
  if (!rewrite) throw new Error(`Unknown version file kind: '${entry.kind}'.`);
  return rewrite(source, version, entry);
}

if (require.main === module) {
  for (const entry of RELEASE_VERSION_FILES) {
    const source = fs.readFileSync(entry.path, "utf8");
    const next = setReleaseVersion(source, process.argv[2] ?? "", entry);
    if (next !== source) fs.writeFileSync(entry.path, next);
  }
}

module.exports = { RELEASE_VERSION_FILES, setReleaseVersion };
