const fs = require("node:fs");

const INERT = [
  /^docs\//,
  /^\.(agents|cursor|vscode|devcontainer)\//,
  /^[^/]+\.md$/,
  /^LICENSE$/,
];

const RUNS_EVERYTHING = new Set(["Cargo.toml", "Cargo.lock", "rust-toolchain", "rust-toolchain.toml", "build.rs", "Makefile", "justfile"]);

const SOURCE_DIRS = ["crates", "workers", "vendor"];
const TEST_DIRS = [];
const inDirs = (file, dirs) => dirs.some((dir) => file === dir || file.startsWith(`${dir}/`));

function gatesOf(file) {
  if (INERT.some((pattern) => pattern.test(file))) return [];
  if (RUNS_EVERYTHING.has(file.split("/").pop())) return null;
  if (inDirs(file, SOURCE_DIRS)) return ["typecheck", "build", "test"];
  if (inDirs(file, TEST_DIRS)) return ["typecheck", "test"];
  return null;
}

function decide(files, full) {
  const gates = new Set();
  let everything = full || files === null;

  for (const file of files ?? []) {
    const owned = gatesOf(file);
    if (owned === null) {
      everything = true;
      console.error(`Runs everything: ${file}`);
    } else {
      for (const gate of owned) gates.add(gate);
    }
  }

  const has = (gate) => everything || gates.has(gate);
  return {
    affected: everything ? ["everything"] : [...gates].sort(),
    outputs: {
      typecheck: has("typecheck"),
      build: has("build"),
      test: has("test"),
      test_packages: "",
    },
  };
}

function main() {
  const args = process.argv.slice(2);
  const pathsIndex = args.indexOf("--paths");
  const files =
    pathsIndex === -1
      ? null
      : fs
          .readFileSync(args[pathsIndex + 1], "utf8")
          .split("\n")
          .filter(Boolean);
  const { affected, outputs } = decide(files, args.includes("--full"));

  console.error(`Affected gates: ${affected.join(", ") || "none"}`);
  for (const [key, value] of Object.entries(outputs)) console.log(`${key}=${value}`);
}

module.exports = { decide, gatesOf };

if (require.main === module) main();
