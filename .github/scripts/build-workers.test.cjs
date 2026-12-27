"use strict";

const assert = require("node:assert/strict");
const { execFileSync, spawnSync } = require("node:child_process");
const {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} = require("node:fs");
const { tmpdir } = require("node:os");
const { dirname, join, relative } = require("node:path");
const test = require("node:test");

const REPO_ROOT = join(__dirname, "..", "..");
const SCRIPT_FILES = [
  ".github/scripts/build-workers.sh",
  "workers/control/build-control.sh",
  "workers/wasm-rustflags.sh",
];
const EXPECTED_BUNDLES = [
  "control/archive-build/index_bg.wasm",
  "control/articles-build/index_bg.wasm",
  "control/build/index_bg.wasm",
  "egress/build/index_bg.wasm",
  "par2-repair/build/index_bg.wasm",
];
const EXPLICIT_SHA = "1111111111111111111111111111111111111111";
const OTHER_EXPLICIT_SHA = "2222222222222222222222222222222222222222";

const WORKER_BUILD_DOUBLE = String.raw`
"use strict";
const { appendFileSync, mkdirSync, realpathSync, writeFileSync } = require("node:fs");
const { dirname, resolve } = require("node:path");
const args = process.argv.slice(2);
if (args.length === 1 && args[0] === "--version") {
  process.stdout.write("0.9.0\n");
  process.exit(0);
}
const valueFlags = new Set(["--profile", "--out-dir", "--features", "--target", "--mode", "--out-name"]);
let crateDir = ".";
let outDir = "build";
for (let i = 0; i < args.length; i += 1) {
  const arg = args[i];
  if (arg === "--out-dir") {
    outDir = args[++i];
  } else if (arg.startsWith("--out-dir=")) {
    outDir = arg.slice("--out-dir=".length);
  } else if (valueFlags.has(arg)) {
    i += 1;
  } else if (!arg.startsWith("-")) {
    crateDir = arg;
  }
}
const cwd = realpathSync(process.cwd());
const output = resolve(cwd, crateDir, outDir, "index_bg.wasm");
mkdirSync(dirname(output), { recursive: true });
writeFileSync(output, "wasm\n");
appendFileSync(
  process.env.CAPTURE_LOG,
  JSON.stringify({
    tool: "worker-build",
    output,
    githubShaSet: Object.hasOwn(process.env, "GITHUB_SHA"),
    githubSha: process.env.GITHUB_SHA ?? null,
    rustflags: process.env.RUSTFLAGS ?? null,
  }) + "\n",
);
`;

const CARGO_DOUBLE = String.raw`
"use strict";
const args = process.argv.slice(2);
if (args[0] !== "metadata") {
  process.stderr.write("offline test double only supports cargo metadata: " + args.join(" ") + "\n");
  process.exit(97);
}
process.stdout.write('{"packages":[{"manifest_path":"/offline-cargo/registry/src/fixture/dummy-0.1.0/Cargo.toml"}]}\n');
`;

const WASM_OPT_DOUBLE = String.raw`
"use strict";
const { appendFileSync, copyFileSync, realpathSync } = require("node:fs");
const { resolve } = require("node:path");
const args = process.argv.slice(2);
const outIndex = args.indexOf("-o");
const outputArg = outIndex === -1 ? null : args[outIndex + 1];
const inputArg = args.find((arg, index) => index !== outIndex + 1 && !arg.startsWith("-"));
if (!inputArg || !outputArg) {
  process.stderr.write("unexpected wasm-opt arguments: " + args.join(" ") + "\n");
  process.exit(96);
}
const cwd = realpathSync(process.cwd());
const input = resolve(cwd, inputArg);
const output = resolve(cwd, outputArg);
copyFileSync(input, output);
appendFileSync(process.env.CAPTURE_LOG, JSON.stringify({ tool: "wasm-opt", input, output }) + "\n");
`;

function writeNodeDouble(binDir, name, source) {
  const scriptPath = join(binDir, `${name}.cjs`);
  const wrapperPath = join(binDir, name);
  writeFileSync(scriptPath, source);
  writeFileSync(wrapperPath, `#!/bin/sh\nexec "${process.execPath}" "${scriptPath}" "$@"\n`);
  chmodSync(wrapperPath, 0o755);
  return wrapperPath;
}

function populateCheckout(dir) {
  for (const rel of SCRIPT_FILES) {
    const target = join(dir, rel);
    mkdirSync(dirname(target), { recursive: true });
    copyFileSync(join(REPO_ROOT, rel), target);
  }
  for (const worker of ["par2-repair", "egress"]) {
    const keep = join(dir, "workers", worker, ".keep");
    mkdirSync(dirname(keep), { recursive: true });
    writeFileSync(keep, "");
  }
}

function createFixture(t) {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "build-workers-")));
  t.after(() => rmSync(root, { recursive: true, force: true }));

  const binDir = join(root, "bin");
  const homeDir = join(root, "home");
  const tempDir = join(root, "tmp");
  const cargoHome = join(root, "unused-cargo-home");
  const xdgCacheHome = join(root, "unused-xdg-cache");
  mkdirSync(binDir, { recursive: true });
  mkdirSync(homeDir, { recursive: true });
  mkdirSync(tempDir, { recursive: true });

  writeNodeDouble(binDir, "worker-build", WORKER_BUILD_DOUBLE);
  writeNodeDouble(binDir, "cargo", CARGO_DOUBLE);
  const wasmOptBin = writeNodeDouble(binDir, "wasm-opt", WASM_OPT_DOUBLE);
  const curlDouble = join(binDir, "curl");
  writeFileSync(curlDouble, "#!/bin/sh\necho 'offline test must not invoke curl' >&2\nexit 99\n");
  chmodSync(curlDouble, 0o755);

  const baseEnv = {
    PATH: `${binDir}:${process.env.PATH ?? "/usr/bin:/bin"}`,
    HOME: homeDir,
    TMPDIR: tempDir,
    WASM_OPT_BIN: wasmOptBin,
    CARGO_HOME: cargoHome,
    XDG_CACHE_HOME: xdgCacheHome,
    GIT_CONFIG_GLOBAL: "/dev/null",
    GIT_CONFIG_NOSYSTEM: "1",
    GIT_CEILING_DIRECTORIES: root,
    GIT_AUTHOR_NAME: "test",
    GIT_AUTHOR_EMAIL: "test@example.invalid",
    GIT_COMMITTER_NAME: "test",
    GIT_COMMITTER_EMAIL: "test@example.invalid",
  };

  const git = (cwd, ...args) => execFileSync("git", args, { cwd, env: baseEnv, encoding: "utf8" }).trim();

  const primaryDir = join(root, "primary");
  populateCheckout(primaryDir);
  git(primaryDir, "init", "-q");
  git(primaryDir, "add", "-A");
  git(primaryDir, "commit", "-qm", "primary");
  const primaryHead = git(primaryDir, "rev-parse", "HEAD");

  const linkedDir = join(root, "linked");
  git(primaryDir, "worktree", "add", "-q", "-b", "linked", linkedDir);
  writeFileSync(join(linkedDir, "worktree-marker.txt"), "linked\n");
  git(linkedDir, "add", "worktree-marker.txt");
  git(linkedDir, "commit", "-qm", "linked");
  const linkedHead = git(linkedDir, "rev-parse", "HEAD");
  assert.notEqual(linkedHead, primaryHead);

  const nonGitDir = join(root, "non-git");
  populateCheckout(nonGitDir);

  let runCounter = 0;
  function runBuild(checkoutDir, { cwd = checkoutDir, githubSha } = {}) {
    runCounter += 1;
    const captureLog = join(root, `capture-${runCounter}.jsonl`);
    const env = { ...baseEnv, CAPTURE_LOG: captureLog };
    if (githubSha !== undefined) env.GITHUB_SHA = githubSha;
    const result = spawnSync("bash", [join(checkoutDir, ".github/scripts/build-workers.sh")], {
      cwd,
      env,
      encoding: "utf8",
    });
    const events = existsSync(captureLog)
      ? readFileSync(captureLog, "utf8")
          .split("\n")
          .filter(Boolean)
          .map((line) => JSON.parse(line))
      : [];
    const workersDir = join(checkoutDir, "workers");
    const builds = events
      .filter((event) => event.tool === "worker-build")
      .map((event) => ({
        bundle: relative(workersDir, event.output),
        githubShaSet: event.githubShaSet,
        githubSha: event.githubSha,
        rustflags: event.rustflags,
      }));
    const optimized = events
      .filter((event) => event.tool === "wasm-opt")
      .map((event) => relative(workersDir, event.input));
    assert.equal(existsSync(cargoHome), false, "offline test must not create CARGO_HOME");
    assert.equal(existsSync(xdgCacheHome), false, "offline test must not create XDG_CACHE_HOME");
    return { result, builds, optimized };
  }

  return { primaryDir, primaryHead, linkedDir, linkedHead, nonGitDir, runBuild };
}

function assertEffectiveRevision(run, expectedSha) {
  assert.equal(run.result.status, 0, run.result.stdout + run.result.stderr);
  assert.deepEqual(
    run.builds.map((entry) => entry.bundle).sort(),
    EXPECTED_BUNDLES,
  );
  for (const entry of run.builds) {
    assert.equal(entry.githubShaSet, true, `${entry.bundle} built without GITHUB_SHA in env`);
    assert.equal(entry.githubSha, expectedSha, `${entry.bundle} saw ${entry.githubSha}, expected ${expectedSha}`);
    assert.match(entry.rustflags ?? "", /--remap-path-prefix=\/offline-cargo\/registry\/src\/fixture=registry/);
  }
  assert.deepEqual(run.optimized, ["control/archive-build/index_bg.wasm"]);
}

test("missing and empty GITHUB_SHA default to checkout HEAD for every Worker", (t) => {
  const { primaryDir, primaryHead, runBuild } = createFixture(t);
  assertEffectiveRevision(runBuild(primaryDir), primaryHead);
  assertEffectiveRevision(runBuild(primaryDir, { githubSha: "" }), primaryHead);
});

test("explicit GITHUB_SHA survives for every Worker, including outside git", (t) => {
  const { primaryDir, primaryHead, nonGitDir, runBuild } = createFixture(t);
  assert.notEqual(EXPLICIT_SHA, primaryHead);
  assertEffectiveRevision(runBuild(primaryDir, { githubSha: EXPLICIT_SHA }), EXPLICIT_SHA);
  assertEffectiveRevision(runBuild(nonGitDir, { githubSha: EXPLICIT_SHA }), EXPLICIT_SHA);
});

test("linked worktrees with distinct heads use their own HEAD and keep explicit GITHUB_SHA", (t) => {
  const { primaryDir, primaryHead, linkedDir, linkedHead, runBuild } = createFixture(t);
  assertEffectiveRevision(runBuild(linkedDir, { cwd: primaryDir }), linkedHead);
  assertEffectiveRevision(runBuild(linkedDir, { githubSha: "" }), linkedHead);
  assertEffectiveRevision(runBuild(linkedDir, { githubSha: OTHER_EXPLICIT_SHA }), OTHER_EXPLICIT_SHA);
  assertEffectiveRevision(runBuild(primaryDir, { cwd: linkedDir }), primaryHead);
});

test("missing or empty GITHUB_SHA outside git fails before building any Worker", (t) => {
  const { nonGitDir, runBuild } = createFixture(t);
  for (const options of [{}, { githubSha: "" }]) {
    const run = runBuild(nonGitDir, options);
    assert.notEqual(run.result.status, 0, "expected non-zero exit when git cannot resolve HEAD");
    assert.deepEqual(run.builds, []);
    assert.deepEqual(run.optimized, []);
  }
});
