const assert = require("node:assert/strict");
const { execFileSync, spawnSync } = require("node:child_process");
const {
  copyFileSync,
  cpSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} = require("node:fs");
const { tmpdir } = require("node:os");
const { join, resolve } = require("node:path");
const { test } = require("node:test");

const ROOT = resolve(__dirname, "../..");
const SCRIPT = join(ROOT, "scripts", "lint-workflows.sh");

function runLint(cwd, args = []) {
  return spawnSync("bash", ["scripts/lint-workflows.sh", ...args], {
    cwd,
    encoding: "utf8",
  });
}

function git(cwd, args) {
  return execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
}

function initGitRepo(dir) {
  git(dir, ["init", "-q", "-b", "main"]);
  git(dir, ["config", "user.email", "test@example.invalid"]);
  git(dir, ["config", "user.name", "Test"]);
}

function makeSyntheticRepo(files, { commit = true } = {}) {
  const dir = mkdtempSync(join(tmpdir(), "wf-lint-test-"));
  initGitRepo(dir);
  mkdirSync(join(dir, "scripts"), { recursive: true });
  copyFileSync(SCRIPT, join(dir, "scripts", "lint-workflows.sh"));
  for (const [relPath, content] of Object.entries(files)) {
    const absPath = join(dir, relPath);
    mkdirSync(resolve(absPath, ".."), { recursive: true });
    writeFileSync(absPath, content, "utf8");
  }
  if (commit) {
    git(dir, ["add", "."]);
    git(dir, ["commit", "-q", "-m", "init"]);
  }
  return dir;
}

function makeRealGithubCopy() {
  const dir = mkdtempSync(join(tmpdir(), "wf-lint-real-"));
  initGitRepo(dir);
  mkdirSync(join(dir, "scripts"), { recursive: true });
  copyFileSync(SCRIPT, join(dir, "scripts", "lint-workflows.sh"));
  cpSync(join(ROOT, ".github"), join(dir, ".github"), { recursive: true });
  git(dir, ["add", "."]);
  git(dir, ["commit", "-q", "-m", "init"]);
  return dir;
}

const BROKEN_EXPR_WORKFLOW = `name: Planted broken expression
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - run: echo "\${{ github.planted_nonexistent_property }}"
`;

const UNSAFE_TRIGGER_WORKFLOW = `name: Planted unsafe trigger
on:
  pull_request_target:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - run: echo "ok"
`;

const VALID_WORKFLOW = `name: Valid synthetic check
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - run: echo "ok"
`;

test("repository workflows pass pinned actionlint and zizmor", () => {
  const res = runLint(ROOT);
  assert.equal(res.status, 0, `scripts/lint-workflows.sh failed:\n${res.stdout}${res.stderr}`);
});

test("workflow lint refuses a planted broken expression", () => {
  const dir = makeSyntheticRepo({ ".github/workflows/planted.yml": BROKEN_EXPR_WORKFLOW });
  try {
    const res = runLint(dir);
    assert.notEqual(res.status, 0, "expected actionlint to fail on undefined expression");
    assert.match(`${res.stdout}${res.stderr}`, /planted_nonexistent_property/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("workflow lint refuses a planted unsafe trigger", () => {
  const dir = makeSyntheticRepo({ ".github/workflows/planted.yml": UNSAFE_TRIGGER_WORKFLOW });
  try {
    const res = runLint(dir);
    assert.notEqual(res.status, 0, "expected zizmor to fail on unreviewed pull_request_target");
    assert.match(`${res.stdout}${res.stderr}`, /dangerous-triggers/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("deleted or renamed referenced local action fails staged and full lint, while updated rename and caller removal pass", () => {
  const dir = makeRealGithubCopy();
  try {
    const ciPath = join(dir, ".github/workflows/ci.yml");
    const origCi = readFileSync(ciPath, "utf8");
    assert.match(origCi, /uses:\s+\.\/\.github\/actions\/ci-changes/);

    // 1. Deleting referenced local action fails in both staged and full modes.
    git(dir, ["rm", "-q", ".github/actions/ci-changes/action.yml"]);
    const delStaged = runLint(dir, ["--staged"]);
    assert.notEqual(delStaged.status, 0, "expected staged lint to refuse deleted local action");
    assert.match(`${delStaged.stdout}${delStaged.stderr}`, /missing local action.*ci-changes/);

    const delFull = runLint(dir);
    assert.notEqual(delFull.status, 0, "expected full lint to refuse deleted local action");
    assert.match(`${delFull.stdout}${delFull.stderr}`, /missing local action.*ci-changes/);

    // 2. Legitimate caller removal alongside action deletion passes both modes.
    writeFileSync(ciPath, origCi.replace("uses: ./.github/actions/ci-changes", "run: echo ok"));
    git(dir, ["add", ".github/workflows/ci.yml"]);
    const removedStaged = runLint(dir, ["--staged"]);
    assert.equal(
      removedStaged.status,
      0,
      `expected staged lint to pass after caller removal:\n${removedStaged.stdout}${removedStaged.stderr}`,
    );
    const removedFull = runLint(dir);
    assert.equal(
      removedFull.status,
      0,
      `expected full lint to pass after caller removal:\n${removedFull.stdout}${removedFull.stderr}`,
    );

    // Reset back to clean commit for rename scenarios.
    git(dir, ["reset", "-q", "--hard", "HEAD"]);

    // 3. Renaming referenced local action without updating caller fails both modes.
    git(dir, ["mv", ".github/actions/ci-changes", ".github/actions/ci-changes-renamed"]);
    const renStaged = runLint(dir, ["--staged"]);
    assert.notEqual(renStaged.status, 0, "expected staged lint to refuse unupdated action rename");
    assert.match(`${renStaged.stdout}${renStaged.stderr}`, /missing local action.*ci-changes/);

    const renFull = runLint(dir);
    assert.notEqual(renFull.status, 0, "expected full lint to refuse unupdated action rename");
    assert.match(`${renFull.stdout}${renFull.stderr}`, /missing local action.*ci-changes/);

    // 4. Updating caller to the renamed local action passes both modes.
    writeFileSync(
      ciPath,
      origCi.replace(
        "uses: ./.github/actions/ci-changes",
        "uses: ./.github/actions/ci-changes-renamed",
      ),
    );
    git(dir, ["add", ".github/workflows/ci.yml"]);
    const renOkStaged = runLint(dir, ["--staged"]);
    assert.equal(
      renOkStaged.status,
      0,
      `expected staged lint to pass after caller update:\n${renOkStaged.stdout}${renOkStaged.stderr}`,
    );
    const renOkFull = runLint(dir);
    assert.equal(
      renOkFull.status,
      0,
      `expected full lint to pass after caller update:\n${renOkFull.stdout}${renOkFull.stderr}`,
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("supplied --tree determines changed files after index mutation, including initial commits", () => {
  // Existing HEAD: capture tree with broken workflow, then clear index and delete file.
  const dir = makeSyntheticRepo({ ".github/workflows/ok.yml": VALID_WORKFLOW });
  try {
    writeFileSync(join(dir, ".github/workflows/broken.yml"), BROKEN_EXPR_WORKFLOW, "utf8");
    git(dir, ["add", ".github/workflows/broken.yml"]);
    const capturedTree = git(dir, ["write-tree"]);
    git(dir, ["reset", "-q", "HEAD", "--", ".github/workflows/broken.yml"]);
    rmSync(join(dir, ".github/workflows/broken.yml"));

    const res = runLint(dir, ["--staged", "--tree", capturedTree]);
    assert.notEqual(res.status, 0, "expected --tree lint to refuse broken workflow after unstage");
    assert.match(`${res.stdout}${res.stderr}`, /planted_nonexistent_property/);

    const badTree = runLint(dir, [
      "--staged",
      "--tree",
      "0000000000000000000000000000000000000000",
    ]);
    assert.notEqual(badTree.status, 0, "expected invalid --tree to fail");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }

  // Initial commit (unborn HEAD): capture tree with broken workflow, then unstage.
  const initDir = makeSyntheticRepo(
    { ".github/workflows/broken.yml": BROKEN_EXPR_WORKFLOW },
    { commit: false },
  );
  try {
    git(initDir, ["add", ".github/workflows/broken.yml"]);
    const initTree = git(initDir, ["write-tree"]);
    git(initDir, ["rm", "-q", "--cached", ".github/workflows/broken.yml"]);
    rmSync(join(initDir, ".github/workflows/broken.yml"));

    const res = runLint(initDir, ["--staged", "--tree", initTree]);
    assert.notEqual(res.status, 0, "expected initial-commit --tree lint to refuse broken workflow");
    assert.match(`${res.stdout}${res.stderr}`, /planted_nonexistent_property/);

    // Initial commit with unrelated file takes the fast path and succeeds.
    writeFileSync(join(initDir, "README.md"), "hello\n", "utf8");
    git(initDir, ["add", "README.md"]);
    const unrelated = runLint(initDir, ["--staged"]);
    assert.equal(
      unrelated.status,
      0,
      `expected initial-commit unrelated file to pass:\n${unrelated.stdout}${unrelated.stderr}`,
    );
  } finally {
    rmSync(initDir, { recursive: true, force: true });
  }
});

test("changed reusable workflow rechecks unchanged callers in staged mode", () => {
  const reusableV1 = `name: Reusable
on:
  workflow_call:
    inputs:
      target:
        required: true
        type: string
permissions:
  contents: read
jobs:
  run:
    runs-on: ubuntu-24.04
    steps:
      - env:
          TARGET: \${{ inputs.target }}
        run: echo "$TARGET"
`;
  const caller = `name: Caller
on:
  pull_request:
permissions:
  contents: read
jobs:
  call:
    uses: ./.github/workflows/reusable.yml
    with:
      target: web
`;
  const dir = makeSyntheticRepo({
    ".github/zizmor.yml": "rules:\n  self-repository:\n    disable: true\n",
    ".github/workflows/reusable.yml": reusableV1,
    ".github/workflows/caller.yml": caller,
  });
  try {
    const clean = runLint(dir);
    assert.equal(clean.status, 0, `${clean.stdout}${clean.stderr}`);

    // Rename input in reusable workflow only; unchanged caller must fail staged lint.
    const reusableV2 = reusableV1.replace(/target/g, "env_name");
    writeFileSync(join(dir, ".github/workflows/reusable.yml"), reusableV2, "utf8");
    git(dir, ["add", ".github/workflows/reusable.yml"]);
    const res = runLint(dir, ["--staged"]);
    assert.notEqual(res.status, 0, "expected staged lint to recheck unchanged caller");
    assert.match(`${res.stdout}${res.stderr}`, /caller\.yml/);

    // Deleting reusable workflow without updating caller must also fail staged lint.
    git(dir, ["reset", "-q", "--hard", "HEAD"]);
    git(dir, ["rm", "-q", ".github/workflows/reusable.yml"]);
    const delRes = runLint(dir, ["--staged"]);
    assert.notEqual(
      delRes.status,
      0,
      "expected staged lint to fail when reusable workflow deleted",
    );
    assert.match(`${delRes.stdout}${delRes.stderr}`, /caller\.yml|missing local workflow/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("unrelated staged changes skip workflow linters and ignore unstaged broken workflows", () => {
  const dir = makeSyntheticRepo({ ".github/workflows/ok.yml": VALID_WORKFLOW });
  try {
    writeFileSync(join(dir, ".github/workflows/unstaged-broken.yml"), BROKEN_EXPR_WORKFLOW, "utf8");
    writeFileSync(join(dir, "README.md"), "hello\n", "utf8");
    git(dir, ["add", "README.md"]);
    const res = runLint(dir, ["--staged"]);
    assert.equal(
      res.status,
      0,
      `expected unrelated staged file to pass:\n${res.stdout}${res.stderr}`,
    );

    // Staging a separate valid non-reusable workflow still ignores the unstaged broken file.
    writeFileSync(join(dir, ".github/workflows/other.yml"), VALID_WORKFLOW, "utf8");
    git(dir, ["add", ".github/workflows/other.yml"]);
    const wfRes = runLint(dir, ["--staged"]);
    assert.equal(
      wfRes.status,
      0,
      `expected valid non-reusable workflow to pass:\n${wfRes.stdout}${wfRes.stderr}`,
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
