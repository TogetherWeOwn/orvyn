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
  git(dir, ["config", "user.email", "test@example.com"]);
  git(dir, ["config", "user.name", "Test"]);
  git(dir, ["config", "commit.gpgsign", "false"]);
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

test("quoted uses keys catch missing local actions in block and flow mappings without false positives", () => {
  const validAction = `name: Valid action
description: Valid synthetic local action
runs:
  using: composite
  steps:
    - run: echo ok
      shell: bash
`;
  const missingWorkflow = `name: Missing quoted uses
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          persist-credentials: false
      - "uses": ./.github/actions/missing-block-dq
      - 'uses': ./.github/actions/missing-block-sq
      - { name: "step #1", "uses": "./.github/actions/missing-flow-dq" }
      - { 'uses': './.github/actions/missing-flow-sq', name: "uses: ./.github/actions/decoy" }
`;
  const validWorkflow = `name: Valid quoted uses and block scalar non-matches
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          persist-credentials: false
      - "uses": ./.github/actions/valid-act
      - 'uses': './.github/actions/valid-act'
      - { name: "step #1", "uses": "./.github/actions/valid-act" }
      - { 'uses': './.github/actions/valid-act', name: "uses: ./.github/actions/not-a-key" }
      - run: "echo '{ uses: ./.github/actions/fake-inline-run }'"
      - run: |
          "uses": ./.github/actions/fake-block-dq
          'uses': ./.github/actions/fake-block-sq
          - { "uses": "./.github/actions/fake-block-flow" }
      - "run": |-
          "uses": ./.github/actions/fake-quoted-block
      # "uses": ./.github/actions/fake-comment
`;
  const dir = makeSyntheticRepo({
    ".github/zizmor.yml": "rules:\n  self-repository:\n    disable: true\n",
    ".github/actions/valid-act/action.yml": validAction,
    ".github/workflows/valid.yml": validWorkflow,
  });
  try {
    // Valid positives and block scalar non-matches pass both full and staged modes.
    const validFull = runLint(dir);
    assert.equal(validFull.status, 0, `${validFull.stdout}${validFull.stderr}`);

    writeFileSync(join(dir, ".github/workflows/valid.yml"), `${validWorkflow}\n`, "utf8");
    git(dir, ["add", ".github/workflows/valid.yml"]);
    const validStaged = runLint(dir, ["--staged"]);
    assert.equal(validStaged.status, 0, `${validStaged.stdout}${validStaged.stderr}`);

    // Missing local actions via single/double quoted block and flow mappings fail both modes.
    writeFileSync(join(dir, ".github/workflows/missing.yml"), missingWorkflow, "utf8");
    git(dir, ["add", ".github/workflows/missing.yml"]);
    for (const args of [["--staged"], []]) {
      const res = runLint(dir, args);
      const out = `${res.stdout}${res.stderr}`;
      assert.notEqual(res.status, 0, `expected failure for args=${JSON.stringify(args)}`);
      assert.match(out, /missing-block-dq/);
      assert.match(out, /missing-block-sq/);
      assert.match(out, /missing-flow-dq/);
      assert.match(out, /missing-flow-sq/);
      assert.doesNotMatch(out, /decoy/);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("large reusable workflow (>=90KB) with early workflow_call rechecks unchanged callers under pipefail", () => {
  const padding = Array.from(
    { length: 1100 },
    (_, i) => `      - run: echo line-${String(i).padStart(5, "0")} ${"x".repeat(70)}\n`,
  ).join("");
  const reusableV1 = `name: Large Reusable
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
${padding}`;
  assert.ok(Buffer.byteLength(reusableV1, "utf8") >= 90 * 1024);

  const caller = `name: Caller
on:
  pull_request:
permissions:
  contents: read
jobs:
  call:
    uses: ./.github/workflows/big-reusable.yml
    with:
      target: web
`;
  const dir = makeSyntheticRepo({
    ".github/zizmor.yml": "rules:\n  self-repository:\n    disable: true\n",
    ".github/workflows/big-reusable.yml": reusableV1,
    ".github/workflows/caller.yml": caller,
  });
  try {
    const clean = runLint(dir);
    assert.equal(clean.status, 0, `${clean.stdout}${clean.stderr}`);

    writeFileSync(
      join(dir, ".github/workflows/big-reusable.yml"),
      reusableV1.replace(/target/g, "env_name"),
      "utf8",
    );
    git(dir, ["add", ".github/workflows/big-reusable.yml"]);
    const res = runLint(dir, ["--staged"]);
    assert.notEqual(res.status, 0, "expected staged lint to recheck unchanged caller");
    assert.match(`${res.stdout}${res.stderr}`, /caller\.yml/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("deleting, renaming, or editing an in-repo action outside .github validates callers in staged and full modes", () => {
  const extAction = `name: External local action
description: In-repo action outside .github
runs:
  using: composite
  steps:
    - run: echo ok
      shell: bash
`;
  const extCaller = `name: External action caller
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          persist-credentials: false
      - uses: ./tools/ext-act
`;
  const dir = makeSyntheticRepo({
    ".github/zizmor.yml": "rules:\n  self-repository:\n    disable: true\n",
    "tools/ext-act/action.yml": extAction,
    ".github/workflows/ext-caller.yml": extCaller,
  });
  try {
    const clean = runLint(dir);
    assert.equal(clean.status, 0, `${clean.stdout}${clean.stderr}`);

    // 1. Deleting referenced action outside .github fails both staged and full modes.
    git(dir, ["rm", "-q", "tools/ext-act/action.yml"]);
    for (const args of [["--staged"], []]) {
      const res = runLint(dir, args);
      assert.notEqual(res.status, 0, `expected delete failure for args=${JSON.stringify(args)}`);
      assert.match(`${res.stdout}${res.stderr}`, /missing local action.*tools\/ext-act/);
    }

    // 2. Legitimate caller removal alongside deletion passes both modes.
    writeFileSync(
      join(dir, ".github/workflows/ext-caller.yml"),
      extCaller.replace("uses: ./tools/ext-act", "run: echo ok"),
      "utf8",
    );
    git(dir, ["add", ".github/workflows/ext-caller.yml"]);
    for (const args of [["--staged"], []]) {
      const res = runLint(dir, args);
      assert.equal(res.status, 0, `${res.stdout}${res.stderr}`);
    }

    // 3. Renaming action outside .github without updating caller fails both modes.
    git(dir, ["reset", "-q", "--hard", "HEAD"]);
    git(dir, ["mv", "tools/ext-act", "tools/ext-act-v2"]);
    for (const args of [["--staged"], []]) {
      const res = runLint(dir, args);
      assert.notEqual(res.status, 0, `expected rename failure for args=${JSON.stringify(args)}`);
      assert.match(`${res.stdout}${res.stderr}`, /missing local action.*tools\/ext-act/);
    }

    // 4. Updating caller to renamed action outside .github passes both modes.
    writeFileSync(
      join(dir, ".github/workflows/ext-caller.yml"),
      extCaller.replace("uses: ./tools/ext-act", "uses: ./tools/ext-act-v2"),
      "utf8",
    );
    git(dir, ["add", ".github/workflows/ext-caller.yml"]);
    for (const args of [["--staged"], []]) {
      const res = runLint(dir, args);
      assert.equal(res.status, 0, `${res.stdout}${res.stderr}`);
    }

    // 5. Adding a required input to action outside .github rechecks unchanged workflow caller.
    git(dir, ["reset", "-q", "--hard", "HEAD"]);
    writeFileSync(
      join(dir, "tools/ext-act/action.yml"),
      `name: External local action
description: In-repo action outside .github
inputs:
  req_outside:
    description: Required input
    required: true
runs:
  using: composite
  steps:
    - run: echo ok
      shell: bash
`,
      "utf8",
    );
    git(dir, ["add", "tools/ext-act/action.yml"]);
    const inputRes = runLint(dir, ["--staged"]);
    assert.notEqual(inputRes.status, 0, "expected staged lint to fail on missing required input");
    assert.match(`${inputRes.stdout}${inputRes.stderr}`, /req_outside/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("workflow-only staged edit checks unchanged external action metadata, and full and zm_all zizmor audit external actions", () => {
  const reqAction = `name: External required input action
description: In-repo action outside .github
inputs:
  req_outside:
    description: Required input
    required: true
runs:
  using: composite
  steps:
    - run: echo ok
      shell: bash
`;
  const callerOk = `name: External caller
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          persist-credentials: false
      - uses: ./tools/ext-act
        with:
          req_outside: ok
`;
  const dir = makeSyntheticRepo({
    ".github/zizmor.yml": "rules:\n  self-repository:\n    disable: true\n",
    "tools/ext-act/action.yml": reqAction,
    ".github/workflows/caller.yml": callerOk,
  });
  try {
    const clean = runLint(dir);
    assert.equal(clean.status, 0, `${clean.stdout}${clean.stderr}`);

    // Workflow-only staged edit omitting req_outside must fail staged actionlint.
    const callerMissingInput = callerOk.replace("        with:\n          req_outside: ok\n", "");
    writeFileSync(join(dir, ".github/workflows/caller.yml"), callerMissingInput, "utf8");
    git(dir, ["add", ".github/workflows/caller.yml"]);
    const wfOnly = runLint(dir, ["--staged"]);
    assert.notEqual(
      wfOnly.status,
      0,
      "expected workflow-only staged edit to fail on missing req_outside",
    );
    assert.match(`${wfOnly.stdout}${wfOnly.stderr}`, /req_outside/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }

  // External action containing zizmor template-injection must fail both full mode and simultaneous zm_all edit.
  const vulnAction = `name: Vulnerable external action
description: External composite action with template injection
runs:
  using: composite
  steps:
    - run: echo "\${{ github.event.pull_request.title }}"
      shell: bash
`;
  const zmDir = makeSyntheticRepo({
    ".github/zizmor.yml": "rules:\n  self-repository:\n    disable: true\n",
    ".github/workflows/ok.yml": VALID_WORKFLOW,
    "tools/ext-act/action.yml": vulnAction,
  });
  try {
    const fullRes = runLint(zmDir);
    assert.notEqual(fullRes.status, 0, "expected full mode zizmor to audit external action");
    assert.match(`${fullRes.stdout}${fullRes.stderr}`, /template-injection/);

    writeFileSync(
      join(zmDir, ".github/zizmor.yml"),
      "# trigger zm_all\nrules:\n  self-repository:\n    disable: true\n",
      "utf8",
    );
    writeFileSync(
      join(zmDir, "tools/ext-act/action.yml"),
      vulnAction.replace("External composite", "Edited external composite"),
      "utf8",
    );
    git(zmDir, ["add", ".github/zizmor.yml", "tools/ext-act/action.yml"]);
    const zmAllRes = runLint(zmDir, ["--staged"]);
    assert.notEqual(zmAllRes.status, 0, "expected zm_all staged mode to audit external action");
    assert.match(`${zmAllRes.stdout}${zmAllRes.stderr}`, /template-injection/);
  } finally {
    rmSync(zmDir, { recursive: true, force: true });
  }
});

test("handles YAML context, apostrophes, multiline flow maps, relocated checkouts, non-action files, export-ignore, and git errors", () => {
  const validAction = `name: Valid action
description: Action with uses input
inputs:
  uses:
    description: Non-action input named uses
    default: ./not-an-action
runs:
  using: composite
  steps:
    - run: echo ok
      shell: bash
`;
  const complexValid = `name: Complex valid workflow
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    env:
      uses: ./cache
    steps:
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          persist-credentials: false
      - uses: ./.github/actions/valid
        with:
          uses: ./tools/input-dir
      - {
          uses: ./.github/actions/valid,
          name: multiline-unquoted
        }
      - {
          "uses": "./.github/actions/valid",
          name: multiline-quoted
        }
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          persist-credentials: false
          path: src
      - uses: ./src/.github/actions/valid
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          repository: owner/other
          persist-credentials: false
          path: ext
      - uses: ./ext/.github/actions/foreign-tool
`;
  const dir = makeSyntheticRepo({
    ".gitattributes": ".github/workflows/complex.yml export-ignore\n",
    ".github/zizmor.yml": "rules:\n  self-repository:\n    disable: true\n",
    ".github/actions/valid/action.yml": validAction,
    ".github/workflows/complex.yml": complexValid,
    "fixtures/action.yml": "kind: webhook\ntarget: local\n",
  });
  try {
    // Valid complex workflow + non-action fixtures/action.yml pass both full and staged modes (even with export-ignore).
    const fullOk = runLint(dir);
    assert.equal(fullOk.status, 0, `${fullOk.stdout}${fullOk.stderr}`);

    writeFileSync(join(dir, ".github/workflows/complex.yml"), `${complexValid}\n`, "utf8");
    writeFileSync(join(dir, "fixtures/action.yml"), "kind: webhook\ntarget: staging\n", "utf8");
    git(dir, ["add", ".github/workflows/complex.yml", "fixtures/action.yml"]);
    const stagedOk = runLint(dir, ["--staged"]);
    assert.equal(stagedOk.status, 0, `${stagedOk.stdout}${stagedOk.stderr}`);

    // Deleting same-repo action still fails relocated ./src/.github/actions/valid reference.
    git(dir, ["reset", "-q", "--hard", "HEAD"]);
    git(dir, ["rm", "-q", ".github/actions/valid/action.yml"]);
    const delRelocated = runLint(dir, ["--staged"]);
    assert.notEqual(delRelocated.status, 0, "expected deleted relocated same-repo action to fail");
    assert.match(
      `${delRelocated.stdout}${delRelocated.stderr}`,
      /missing local action "\.\/src\/\.github\/actions\/valid"/,
    );

    // Root checkout with another ref allows ./legacy-action; self checkout after foreign root catches ./missing.
    git(dir, ["reset", "-q", "--hard", "HEAD"]);
    const rootRefWf = `name: Root ref checkout
on:
  pull_request:
permissions:
  contents: read
jobs:
  legacy:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          persist-credentials: false
          ref: v1
      - uses: ./legacy-action
`;
    writeFileSync(join(dir, ".github/workflows/root-ref.yml"), rootRefWf, "utf8");
    git(dir, ["add", ".github/workflows/root-ref.yml"]);
    for (const args of [["--staged"], []]) {
      const res = runLint(dir, args);
      assert.equal(
        res.status,
        0,
        `expected root ref checkout to pass for ${JSON.stringify(args)}:\n${res.stdout}${res.stderr}`,
      );
    }

    const resetRootWf = `name: Self checkout clears foreign root
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          repository: owner/other
          persist-credentials: false
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803
        with:
          persist-credentials: false
      - uses: ./missing-after-self
`;
    writeFileSync(join(dir, ".github/workflows/reset-root.yml"), resetRootWf, "utf8");
    git(dir, ["add", ".github/workflows/reset-root.yml"]);
    for (const args of [["--staged"], []]) {
      const res = runLint(dir, args);
      assert.notEqual(
        res.status,
        0,
        `expected missing action after self checkout to fail for ${JSON.stringify(args)}`,
      );
      assert.match(`${res.stdout}${res.stderr}`, /missing local action "\.\/missing-after-self"/);
    }

    // Action manifest in another .github subdirectory (.github/tools/action.yml) is linted in staged and full modes.
    git(dir, ["reset", "-q", "--hard", "HEAD"]);
    rmSync(join(dir, ".github/workflows/root-ref.yml"), { force: true });
    rmSync(join(dir, ".github/workflows/reset-root.yml"), { force: true });
    const badGhToolAction = `name: Tool action inside .github
description: Composite action outside .github/actions
runs:
  using: composite
  steps:
    - uses: ./missing-gh-tool-helper
`;
    mkdirSync(join(dir, ".github/tools"), { recursive: true });
    writeFileSync(join(dir, ".github/tools/action.yml"), badGhToolAction, "utf8");
    git(dir, ["add", ".github/tools/action.yml"]);
    for (const args of [["--staged"], []]) {
      const res = runLint(dir, args);
      assert.notEqual(
        res.status,
        0,
        `expected .github/tools/action.yml missing helper to fail for ${JSON.stringify(args)}`,
      );
      assert.match(
        `${res.stdout}${res.stderr}`,
        /missing local action "\.\/missing-gh-tool-helper"/,
      );
    }

    // Unstaged .gitattributes ident conversion must not corrupt raw staged workflow blobs.
    git(dir, ["reset", "-q", "--hard", "HEAD"]);
    rmSync(join(dir, ".github/tools"), { recursive: true, force: true });
    const identWf = `name: $Id$
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - run: echo ok
`;
    writeFileSync(join(dir, ".github/workflows/ident.yml"), identWf, "utf8");
    git(dir, ["add", ".github/workflows/ident.yml"]);
    writeFileSync(
      join(dir, ".gitattributes"),
      ".github/workflows/complex.yml export-ignore\n.github/workflows/ident.yml ident\n",
      "utf8",
    );
    const identRes = runLint(dir, ["--staged"]);
    assert.equal(
      identRes.status,
      0,
      `expected raw staged blob materialization to ignore unstaged ident attribute:\n${identRes.stdout}${identRes.stderr}`,
    );

    // Apostrophe in one-line flow step { name: Don't, uses: ./x } still catches missing ./x.
    git(dir, ["reset", "-q", "--hard", "HEAD"]);
    rmSync(join(dir, ".github/workflows/ident.yml"), { force: true });
    const dontWf = `name: Apostrophe flow step
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    steps:
      - { name: Don't, uses: ./x }
`;
    writeFileSync(join(dir, ".github/workflows/dont.yml"), dontWf, "utf8");
    git(dir, ["add", ".github/workflows/dont.yml"]);
    for (const args of [["--staged"], []]) {
      const res = runLint(dir, args);
      assert.notEqual(
        res.status,
        0,
        `expected apostrophe flow step to fail for ${JSON.stringify(args)}`,
      );
      assert.match(`${res.stdout}${res.stderr}`, /missing local action "\.\/x"/);
    }

    // Corrupted git subtree object fails closed instead of silently exiting 0.
    const capturedTree = git(dir, ["write-tree"]);
    const ghTree = git(dir, ["rev-parse", `${capturedTree}:.github`]);
    const objPath = join(dir, ".git", "objects", ghTree.slice(0, 2), ghTree.slice(2));
    rmSync(objPath, { force: true });
    const corruptRes = runLint(dir, ["--staged", "--tree", capturedTree]);
    assert.notEqual(
      corruptRes.status,
      0,
      "expected corrupted tree diff-tree failure to fail closed",
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
