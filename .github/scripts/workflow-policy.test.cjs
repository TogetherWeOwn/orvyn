const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { join } = require("node:path");
const { test } = require("node:test");

const dir = join(__dirname, "..", "workflows");
const workflows = readdirSync(dir)
  .filter((f) => /\.ya?ml$/.test(f))
  .map((f) => ({
    file: f,
    text: readFileSync(join(dir, f), "utf8").replace(/^\s*#.*\n/gm, ""),
  }));

function jobs(text) {
  const body = text.split(/^jobs:\n/m)[1] ?? "";
  const found = {};
  for (const block of body.split(/^(?=  [\w-]+:\n)/m)) {
    const name = /^  ([\w-]+):\n/.exec(block)?.[1];
    if (name) found[name] = block;
  }
  return found;
}

const workflow = (file) => workflows.find((w) => w.file === file).text;
// A shell other than bash can skip a script and still succeed.
const otherShell = (text) => /^ *["']?shell["']?\s*:(?! *bash *$)/m.test(text);
const header = (block) => block.split(/^ {4}steps:\n/m)[0];
const steps = (block) => block.split(/^ {6}- /m).slice(1);
const canWrite = (block) =>
  /contents: write|write-all|create-github-app-token|packages: write/.test(block);
const runsProjectCode = (block) =>
  /setup-ci-deps|setup-vp@|\b(?:vp|pnpm|npm|npx|yarn|bun|cargo|uv|pip|poetry|go|make) (?:install|i|ci|run|build|test|exec|sync|get|generate)\b/.test(
    block,
  );

for (const { file, text } of workflows) {
  test(`${file}: third-party actions are pinned to a full commit SHA`, () => {
    for (const m of text.matchAll(/^\s*-?\s*uses:\s*([^\s#]+)/gm)) {
      const ref = m[1];
      // ./ and $/ are actions in this repository; $/ reads them at the workflow's own commit.
      if (ref.startsWith("./") || ref.startsWith("$/") || ref.startsWith("docker://")) continue;
      assert.match(ref, /@[0-9a-f]{40}$/, `${ref} is not pinned to a commit SHA`);
    }
  });

  test(`${file}: permissions are declared, at the top or on every job`, () => {
    if (/^permissions:/m.test(text)) return;
    for (const [name, block] of Object.entries(jobs(text))) {
      assert.match(header(block), /^ {4}permissions:/m, `${name} has no permissions block`);
    }
  });

  test(`${file}: secrets reach steps, never the whole workflow or job`, () => {
    const top = text.split(/^jobs:\n/m)[0];
    assert.doesNotMatch(top, /\$\{\{(?:(?!\}\}).)*\bsecrets\b/i, "workflow-level env holds a secret");
    for (const [name, block] of Object.entries(jobs(text))) {
      if (/^ {4}uses: /m.test(block)) continue; // reusable workflow call passes secrets: explicitly
      const env = /^ {4}env:\n((?: {6}.*\n)*)/m.exec(header(block))?.[1] ?? "";
      assert.doesNotMatch(env, /\$\{\{(?:(?!\}\}).)*\bsecrets\b/i, `${name} puts a secret in job-level env`);
    }
  });

  test(`${file}: no job both holds a write token and installs or runs project code`, () => {
    for (const [name, block] of Object.entries(jobs(text))) {
      if (/^ {4}uses: /m.test(block)) continue;
      assert.ok(!(canWrite(block) && runsProjectCode(block)), `${name} can write and runs code`);
    }
  });

  if (/^\s*pull_request_target:/m.test(text)) {
    // pull_request_target runs with secrets, so a job may check out the pull request's code
    // only when it holds none: no environment, no secrets, and nothing but read access.
    test(`${file}: pull_request_target checks out the pull request's code only in a job without secrets`, () => {
      for (const [name, block] of Object.entries(jobs(text))) {
        if (!/ref:\s*\$\{\{\s*github\.event\.pull_request\.head\.(?:sha|ref)/.test(block)) continue;
        assert.doesNotMatch(block, /^ {4}environment:/m, `${name} checks out PR code in an environment`);
        assert.doesNotMatch(block, /\$\{\{(?:(?!\}\}).)*\bsecrets\b/i, `${name} checks out PR code and reads a secret`);
        assert.ok(!canWrite(block) && !/: write\b/.test(block), `${name} checks out PR code with write access`);
      }
    });

    test(`${file}: pull_request_target checks out only a same-repository pull request's code`, () => {
      for (const [name, block] of Object.entries(jobs(text))) {
        if (!/ref:\s*\$\{\{\s*github\.event\.pull_request\.head\.(?:sha|ref)/.test(block)) continue;
        const condition = /^ {4}if:(.*\n(?: {6}.*\n)*)/m.exec(header(block))?.[1] ?? "";
        assert.match(
          condition,
          /github\.event\.pull_request\.head\.repo\.full_name == github\.repository/,
          `${name} checks out a fork's code`,
        );
      }
    });
  }
}

// The names under `on:`, in any of the forms that GitHub accepts. An inline mapping also returns its inner keys.
function triggers(text) {
  const [, inline, block] = /^["']?on["']?:(.*)\n((?:(?: .*)?\n)*)/m.exec(text);
  const flow = inline.replace(/#.*/, "").trim();
  if (flow) return `${flow}\n${block.replace(/#.*/g, "")}`.match(/\w+/g) ?? [];
  const indent = /^ +/.exec(block)[0];
  return [...block.matchAll(new RegExp(`^${indent}(?:- *)?["']?(\\w+)`, "gm"))].map((m) => m[1]);
}

// A job reaches production through the environment that holds its credentials, or by starting a workflow that does.
// A workflow that names a production deploy counts, however it would start one. A message about it does not.
const reachesProduction = (text) =>
  Object.values(jobs(text)).some((block) =>
    /production|\$\{\{/i.test(/^ {4}environment:(.*\n(?: {6}.*\n)*)/m.exec(block)?.[1] ?? ""),
  ) || /deploy(?:-[\w-]*| )production/i.test(text.replace(/^name:.*$|^ *#.*$|^ *echo "(?:[^"$`]|\$\{?\w)*"(?: >&2)?$/gm, ""));

// These hold a production credential and run on a schedule. None of them publishes code.
const scheduled = {
  // Exports the production D1 database to R2.
  "d1-backup.yml": ["schedule", "workflow_dispatch"],
};

test("only a manual run starts a workflow that can reach production", () => {
  const reaching = workflows.filter(({ text }) => reachesProduction(text));
  assert.ok(reaching.some(({ file }) => file === "deploy-production.yml"), "deploy-production.yml is not recognized");
  for (const { file, text } of reaching) {
    assert.deepEqual(triggers(text), scheduled[file] ?? ["workflow_dispatch"], `${file} can reach production without a manual run`);
  }
});

test("the manual-run rule sees every way to name a production deploy", () => {
  for (const command of [
    "gh workflow run deploy-production.yml --ref main",
    "gh workflow run \\\n            deploy-production.yml",
    "gh workflow run --ref main deploy-production.yml",
    "gh workflow run -R o/r 'Deploy production'",
    "gh api -X POST repos/o/r/actions/workflows/deploy-production.yml/dispatches",
    'echo "$(gh workflow run --ref main deploy-production.yml)"',
  ]) {
    assert.equal(reachesProduction(`on: push\njobs:\n  a:\n    steps:\n      - run: |\n            ${command}\n`), true, command);
  }
  assert.equal(reachesProduction('on: push\njobs:\n  a:\n    steps:\n      # deploy-production.yml\n      - run: |\n          echo "Start deploy-production.yml."\n'), false);
});

test("no automatic workflow has a token that can start another workflow", () => {
  const starts = (text) => /actions["']?: *["']?write|write-all/.test(text) || !/^permissions:/m.test(text);
  // Closes issues without an answer; it needs the permission for its own saved state.
  const allowed = ["stale-needs-more-info.yml"];
  const found = workflows.filter(({ file, text }) => starts(text) && triggers(text).some((name) => name !== "workflow_dispatch") && !allowed.includes(file));
  assert.deepEqual(found.map(({ file }) => file), []);
});

test("the manual-run rule sees an automatic trigger in every form", () => {
  for (const on of [
    "on:\n  push:\n    branches:\n      - main\n  workflow_dispatch:\n",
    "on:\n  workflow_dispatch:\n  schedule:\n    - cron: \"17 9 * * *\"\n",
    "on:\n  workflow_run: # after CI\n    workflows: [CI]\n",
    "on:\n  - workflow_dispatch\n  - push\n",
    "on: [push, workflow_dispatch]\n",
    "on: [workflow_dispatch,\n  push]\n",
    "on: [\n  workflow_dispatch, push]\n",
    "on: push\n",
    "on: { push: { branches: [main] } }\n",
  ]) {
    assert.notDeepEqual(triggers(`name: x\n\n${on}\njobs:\n`), ["workflow_dispatch"], on);
  }
  assert.deepEqual(triggers("on:\n  workflow_dispatch:\n    inputs:\n      push:\n        type: string\n\njobs:\n"), [
    "workflow_dispatch",
  ]);
});

test("a run that stops before it deploys leaves the production status of its commit alone", () => {
  const publish = jobs(workflow("deploy-production.yml"));
  const step = steps(publish["deploy_production"]).find((text) => text.includes("createCommitStatus"));
  assert.match(step, /^ {8}if: .*always\(\).*steps\.deploy\.outcome != '' && steps\.deploy\.outcome != 'skipped'/m);
  assert.ok(steps(publish["deploy_production"]).some((text) => /^(?: {8})?id: deploy$/m.test(text)));
});

test("a release stops unless its commit is the head of main with a passed Check", (t) => {
  const bin = mkdtempSync(join(tmpdir(), "release-gate-"));
  t.after(() => rmSync(bin, { recursive: true }));
  writeFileSync(
    join(bin, "gh"),
    '#!/usr/bin/env bash\ncase $2 in\n  */commits/main) cat "$MAIN" ;;\n  */check-runs\\?check_name=Check*) echo "$CHECKS"; [[ -z $NEXT ]] || echo "$NEXT" > "$MAIN" ;;\n  *) exit 1 ;;\nesac\n',
    { mode: 0o755 },
  );
  const sha = "a".repeat(40);
  // `next` is where main moves to while the gate reads the Check.
  const gateWhile = (next, main, ...check_runs) => {
    writeFileSync(join(bin, "main"), main && JSON.stringify({ sha: main }));
    return spawnSync("bash", [join(__dirname, "release-gate.sh")], {
      encoding: "utf8",
      env: {
        PATH: `${bin}:${process.env.PATH}`,
        GITHUB_REPOSITORY: "o/r",
        GITHUB_SHA: sha,
        MAIN: join(bin, "main"),
        NEXT: next && JSON.stringify({ sha: next }),
        CHECKS: JSON.stringify({ check_runs }),
      },
    });
  };
  const gate = (...answers) => gateWhile("", ...answers);
  const passed = { status: "completed", conclusion: "success" };
  assert.equal(gate(sha, passed).status, 0);
  const moved = gate("b".repeat(40), passed);
  assert.equal(moved.status, 1);
  assert.match(moved.stdout, /main is at b{40}/);
  assert.equal(gateWhile("b".repeat(40), sha, passed).status, 1, "main moved while the gate read the Check");
  for (const [name, stopped] of Object.entries({
    failed: gate(sha, { status: "completed", conclusion: "failure" }),
    "still running": gate(sha, { status: "in_progress", conclusion: null }),
    "one of two failed": gate(sha, passed, { status: "completed", conclusion: "failure" }),
    missing: gate(sha),
    "unreadable main": gate("", passed),
  })) {
    assert.notEqual(stopped.status, 0, `a release starts with a Check that is ${name}`);
  }
});

// The gate counts only as a step of its own that always runs and whose failure stops the job.
const gateStep = (step) =>
  /^ {8}run: bash \.github\/scripts\/release-gate\.sh$/m.test(step) && !otherShell(step) && !/^(?: {8})?["']?(?:if|continue-on-error)["']?\s*:/m.test(step);

function ungatedJobs(text) {
  return Object.entries(jobs(text))
    .filter(([, block]) => {
      const all = steps(block);
      const secret = all.findIndex((step) => /\$\{\{(?:(?!\}\}).)*\bsecrets\b/i.test(step));
      const gate = all.findIndex(gateStep);
      return /^ {4}["']?continue-on-error["']?\s*:/m.test(header(block)) || otherShell(text.split(/^jobs:/m)[0]) || otherShell(header(block)) || (secret >= 0 && (gate < 0 || gate >= secret));
    })
    .map(([name]) => name);
}

test("each production job checks its commit before it reads a secret", () => {
  const text = workflow("deploy-production.yml");
  assert.deepEqual(ungatedJobs(text), []);
  const run = "        run: bash .github/scripts/release-gate.sh\n";
  for (const broken of [
    "",
    `        if: false\n${run}`,
    `        continue-on-error: true\n${run}`,
    `        shell: echo {0}\n${run}`,
    `        "continue-on-error": true\n${run}`,
    `        'if': false\n${run}`,
    `${run}        env:\n          TOKEN: \${{ secrets.TOKEN }}\n`,
    `${run}        env:\n          TOKEN: \${{ secrets['TOKEN'] }}\n`,
    `${run}        env:\n          ALL: \${{ toJSON(secrets) }}\n`,
  ]) {
    assert.notDeepEqual(ungatedJobs(text.replace(run, broken)), [], broken || "the gate removed");
  }
  const shell = "defaults:\n  run:\n    shell: echo {0}\n";
  for (const broken of [text.replace(/^jobs:/m, `${shell}$&`), text.replace(/^ {4}steps:/gm, `${shell.replace(/^/gm, "    ").trimEnd()}\n$&`)]) {
    assert.notDeepEqual(ungatedJobs(broken), [], "a shell that does not run the gate");
  }
});

test("a deploy checks its migrations against every release that can be live, not against the merge before", (t) => {
  const block = jobs(workflow("deploy-production.yml"))["deploy_production"];
  assert.match(block, /fetch-depth: 0/, "the live release is not in a shallow checkout");
  assert.match(block, /^ {6}actions: read\b/m, "the deploy runs are unreadable");
  const all = steps(block);
  const check = all.findIndex((step) => step.includes("live-release.sh"));
  assert.ok(check > all.findIndex((step) => step.includes("release-gate.sh")), "no check follows the release gate");
  assert.doesNotMatch(all[check], /^(?: {8})?["']?(?:if|continue-on-error)["']?\s*:/m);
  assert.ok(all.slice(0, check).every((step) => !/\$\{\{(?:(?!\}\}).)*\bsecrets\b/i.test(step)), "a step before the check reads a secret");
  const script = /^ {8}run: \|\n((?: {10}.*\n)+)/m.exec(all[check])[1].replace(/^ {10}/gm, "");

  const repo = mkdtempSync(join(tmpdir(), "live-release-"));
  t.after(() => rmSync(repo, { recursive: true }));
  const git = (...args) => {
    const done = spawnSync("git", ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgSign=false", ...args], { cwd: repo, encoding: "utf8" });
    assert.equal(done.status, 0, done.stderr);
    return done.stdout.trim();
  };
  const commit = (files) => {
    for (const [file, text] of Object.entries(files)) {
      spawnSync("mkdir", ["-p", join(repo, file, "..")]);
      writeFileSync(join(repo, file), text);
    }
    git("add", "-A");
    git("commit", "--allow-empty", "-qm", "x");
    return git("rev-parse", "HEAD");
  };
  git("init", "-q");
  const scripts = Object.fromEntries(
    [".github/scripts/live-release.sh", ".github/scripts/removed-migrations.cjs", ".github/scripts/check-migrations.cjs"].map((file) => [file, readFileSync(join(__dirname, "../..", file), "utf8")]),
  );
  const before = commit({ ...scripts, "workers/a.rs": "SELECT id FROM things\n", "workers/control/migrations/0001_things.sql": "CREATE TABLE things (id TEXT, live_col TEXT);\n" });
  const reads = commit({ "workers/a.rs": "SELECT live_col FROM things\n" });
  // GitHub names the step that decides whether a deploy goes on, so its name has to be the one the script looks for.
  const liveCheck = /^check="(.+)"$/m.exec(scripts[".github/scripts/live-release.sh"])?.[1] ?? "Check the migrations against the live release";
  const named = `      - name: ${liveCheck}\n`;
  assert.ok(block.includes(named), "the script looks for another step");
  const stopped = commit({ "workers/a.rs": "SELECT id FROM things\n", ".github/workflows/deploy-production.yml": named });
  const drops = commit({ "workers/control/migrations/0002_drop.sql": "ALTER TABLE things DROP COLUMN live_col;\n" });
  writeFileSync(
    join(repo, ".git/gh"),
    '#!/usr/bin/env bash\n[[ -z $BROKEN || $2 != *"$BROKEN"* ]] || exit 1\npath=${2#repos/o/r/}\nif [[ $path == */statuses* ]]; then none="[]"; else none="{\\"total_count\\": 0, \\"workflow_runs\\": []}"; fi\njq -c --arg path "${path%[?&]per_page=*}" --argjson none "$none" ".[\\$path] // \\$none" <<<"$ANSWERS"\n',
    { mode: 0o755 },
  );
  writeFileSync(
    join(repo, ".git/curl"),
    '#!/usr/bin/env bash\nfor url; do :; done\npath=${url##*/scripts/}\n[[ -z $BROKEN || $path != *"$BROKEN"* ]] || exit 22\nkey=${path#*/}\n[[ $key != deployments || -z $ONLY || ${path%%/*} == "$ONLY" ]] || key=unchanged\njq -ec --arg key "$key" ".[\\$key]" <<<"$SERVING"\n',
    { mode: 0o755 },
  );
  // The newest success serves, and `back` serves next to it after a rollback by hand. The deploy marked each version with
  // its commit. A version in `unmarked` was uploaded by hand, or before deploys did that.
  const serving = (states, { back, by = "version_upload", twin, other, unmarked = [], marks = {} } = {}) => {
    const live = git("rev-list", "HEAD").split("\n").find((sha) => states[sha]?.includes("success"));
    const cloudflare = {};
    const items = [];
    const version = (id, number, code, trigger, commit = code) => {
      const mark = marks[id] ?? commit;
      const annotations = { "workers/triggered_by": trigger, ...(unmarked.includes(id) || trigger === "secret" ? {} : { "workers/tag": mark }) };
      items.unshift({ id, number, annotations });
      cloudflare[`versions/${id}`] = { result: { number, resources: { script: { etag: code } }, annotations } };
    };
    if (twin) version("twin", 5, back, "upload", twin);
    if (other) version("other", 6, other, "upload");
    if (back && by === "secret") version("source", 10, back, "upload");
    if (live) version("now", 30, live, "upload");
    if (back && by === "secret") version("secret", 35, back, by);
    if (back) version("back", by === "version_upload" ? 20 : 40, back, by);
    const list = (names) => ({ result: { deployments: [{ versions: names.map((name) => ({ version_id: name, percentage: 50 })) }] } });
    const names = [...(live ? ["now"] : []), ...(back ? ["back"] : [])];
    return { ...cloudflare, deployments: list(names), unchanged: list(["now"]), "versions?per_page=100": { result: { items } } };
  };
  // A started deploy is a commit, or a commit with what its migration check said in each attempt.
  const answers = (states, started) => {
    const all = {};
    for (const [sha, list] of Object.entries(states)) {
      all[`commits/${sha}/statuses`] = list.map((state) => ({ context: "deploy / production", ...(state === "superseded" ? { state: "success", description: "Superseded by a newer main deploy." } : { state }) }));
    }
    for (const [id, run] of (started ?? []).entries()) {
      const { sha = run, checks = ["success"], status = "completed", listed = checks, unlisted = {} } = run;
      all[`actions/workflows/deploy-production.yml/runs?head_sha=${sha}`] = {
        total_count: 1 + (unlisted.runs ?? 0),
        workflow_runs: [{ id, status, run_attempt: checks.length }],
      };
      all[`actions/runs/${id}/jobs?filter=all`] = {
        total_count: listed.length * 2 + (unlisted.jobs ?? 0),
        jobs: listed.flatMap((conclusion, attempt) => [
          { run_attempt: attempt + 1, conclusion: "failure", steps: [{ name: "Checkout", conclusion: "success" }, { name: liveCheck, conclusion }] },
          { run_attempt: attempt + 1, conclusion: "skipped", steps: [] },
        ]),
      };
    }
    if (!started) {
      for (const sha of git("rev-list", "HEAD").split("\n")) {
        all[`actions/workflows/deploy-production.yml/runs?head_sha=${sha}`] = {};
      }
    }
    return all;
  };
  const deploy = (states, broken = "", started = [], run = script, base = "", hand = {}) =>
    spawnSync("bash", ["-e", "-c", run], {
      cwd: repo,
      encoding: "utf8",
      env: {
        PATH: `${join(repo, ".git")}:${process.env.PATH}`,
        GITHUB_REPOSITORY: "o/r",
        BROKEN: broken,
        BASE_SHA: base,
        ANSWERS: JSON.stringify(answers(states, started)),
        SERVING: JSON.stringify(serving(states, hand)),
        ONLY: hand.only ?? "",
        CLOUDFLARE_ACCOUNT_ID: "account",
        CLOUDFLARE_API_TOKEN: "token",
        API_WORKER: "API_WORKER",
        CONSOLE_WORKER: "CONSOLE_WORKER",
      },
    });
  const batch = deploy({ [reads]: ["success"] });
  assert.notEqual(batch.status, 0, "a column goes while the live release still reads it");
  assert.match(batch.stdout + batch.stderr, /live_col/);
  assert.notEqual(deploy({ [stopped]: ["failure"], [reads]: ["success"] }).status, 0, "a failed deploy counts as live");
  const skipped = deploy({ [stopped]: ["superseded"], [reads]: ["success"] }, "", [], "bash .github/scripts/live-release.sh");
  assert.ok(skipped.stdout.split("\n").includes(reads), "a commit that a newer deploy skipped counts as live");
  const next = deploy({ [stopped]: ["success"], [reads]: ["success"] });
  assert.equal(next.status, 0, next.stdout + next.stderr);
  assert.equal(deploy({ [stopped]: ["failure", "success"] }).status, 0, "a later failed run hides the live release");
  assert.equal(deploy({ [drops]: ["success"] }).status, 0, "the live release cannot be deployed again");
  assert.notEqual(deploy({}).status, 0, "a deploy goes on without a known live release");
  assert.notEqual(deploy({ [stopped]: ["success"] }, drops).status, 0, "a deploy goes on when GitHub does not answer");
  assert.equal(deploy({ [before]: ["success"] }).status, 0, "a merge that was never deployed counts as live");
  for (const states of [{}, { [reads]: ["failure"] }]) {
    const lost = deploy({ ...states, [before]: ["success"] }, "", [reads]);
    assert.notEqual(lost.status, 0, "a column goes while a deploy without a recorded success can still read it");
    assert.match(lost.stdout + lost.stderr, /live_col/);
  }
  assert.equal(deploy({ [stopped]: ["success"] }, "", [reads]).status, 0, "a deploy before the live release counts as live");
  assert.notEqual(deploy({ [before]: ["success"] }, "", null).status, 0, "a deploy goes on when the deploy runs are unreadable");

  // A rollback by hand puts an older release back. GitHub still calls the newer one the last success.
  const releases = { [reads]: ["success"], [stopped]: ["success"] };
  const after = (hand, broken) => deploy(releases, broken, [], script, "", hand);
  assert.equal(after({}).status, 0, "a drop that no serving version reads is refused");
  const workers = [...script.matchAll(/live-release\.sh((?: [^\s)]+)*)\)/g)].flatMap(([, list]) => list.trim().split(" ")).map((name) => name.replace(/["$]|:.*/g, ""));
  assert.deepEqual(workers, ["nzb-egress", "nzb-articles", "nzb-par2", "nzb-control"], "the deploy ships other Workers than the check asks for");
  for (const only of workers) {
    const rolled = after({ back: reads, only });
    assert.notEqual(rolled.status, 0, `a column goes while a rollback of ${only} still reads it`);
    assert.match(rolled.stdout + rolled.stderr, /live_col/);
  }
  // Without a mark nobody knows which code serves. Another upload of the same code can have one, but it can have come with
  // another container.
  const one = (hand) => deploy({ [stopped]: ["success"] }, "", [], script, "", hand);
  for (const [why, hand] of Object.entries({
    "an upload by hand": { back: stopped, unmarked: ["back"] },
    "an upload by hand of code that a deploy uploaded too": { back: stopped, twin: stopped, unmarked: ["back"] },
    "a changed secret after an upload by hand": { back: stopped, by: "secret", unmarked: ["source"] },
    "a changed secret when only the newer upload is marked": { back: stopped, by: "secret", twin: reads, unmarked: ["twin"] },
    "a changed secret when only the older upload is marked": { back: stopped, by: "secret", twin: stopped, unmarked: ["source"] },
    "a mark that is no commit": { back: stopped, marks: { back: "v1.2.3" } },
    "a mark that is a branch": { back: stopped, marks: { back: "HEAD" } },
    "a mark of a commit that is not on main": { back: stopped, marks: { back: git("commit-tree", "HEAD^{tree}", "-m", "x") } },
    "a mark of a commit that does not exist": { back: stopped, marks: { back: "0".repeat(40) } },
  })) {
    const missing = one(hand);
    assert.notEqual(missing.status, 0, `a deploy goes on after ${why}`);
    assert.match(missing.stderr, /not marked with a commit of main/, why);
  }
  const newer = deploy({ [before]: ["success"] }, "", [], script, "", { back: reads });
  assert.notEqual(newer.status, 0, "a column goes while Cloudflare serves a later commit than the last recorded release");
  assert.match(newer.stdout + newer.stderr, /live_col/);
  const gone = one({ back: reads, by: "edge", unmarked: ["back"] });
  assert.match(gone.stderr, /not marked with a commit of main/, "a deploy goes on when no upload of the serving code is left");
  // A changed secret makes a new version of older code without its mark, so the uploads of that code tell what it can be.
  for (const [why, hand] of Object.entries({
    "after a changed secret": { back: reads, by: "secret" },
    "that two releases share": { back: stopped, by: "secret", twin: reads },
    "from a marked version that only changed a secret": { back: reads, by: "create_version_api" },
  })) {
    const hidden = one(hand);
    assert.notEqual(hidden.status, 0, `a column goes while Cloudflare serves code ${why}`);
    assert.match(hidden.stdout + hidden.stderr, /live_col/, why);
  }
  assert.equal(one({ back: stopped, by: "secret", twin: stopped }).status, 0, "two uploads of a known commit stop a safe drop");
  assert.equal(after({ back: stopped, by: "secret", other: reads }).status, 0, "a changed secret stops a deploy although its code is known");
  for (const broken of ["/deployments", "/versions/"]) {
    assert.notEqual(after({}, broken).status, 0, `a deploy goes on when ${broken} does not answer`);
  }
  assert.notEqual(after({ back: stopped, by: "secret" }, "versions?per_page").status, 0, "a deploy goes on when the older versions are unreadable");
  // A drop that is applied already must not stop the deploy that brings newer code back.
  for (const hand of [{ back: reads }, { back: reads, by: "secret" }]) {
    const past = deploy({ ...releases, [drops]: ["success"] }, "", [], script, "", hand);
    assert.equal(past.status, 0, `a rollback past an applied drop stops every deploy: ${past.stdout}${past.stderr}`);
  }
  // The check also reads the code of this commit, so a Worker whose source did not change since needs no older release.
  const asks = (worker) => deploy(releases, "", [], `bash .github/scripts/live-release.sh ${worker}`, "", { back: reads }).stdout.trim().split("\n").length === 3;
  assert.equal(asks("one"), true, "the release that serves again is missing");
  assert.equal(asks("one:workers"), true, "a Worker with other source than this commit is left out");
  assert.equal(asks("one:docs"), false, "a Worker with the source of this commit still counts as older");

  // A merge is no release: the pull request that takes the drop out again has to pass CI, or no deploy can start any more.
  const runs = [...workflow("ci.yml").matchAll(/^ {8}run: (?:\|\n((?: {10}.*\n)+)|(.*)\n)/gm)].map(([, lines, line]) => lines ?? line);
  const ci = runs.find((run) => run.includes('node .github/scripts/check-migrations.cjs "$BASE_SHA"')).replace(/^ {10}/gm, "");
  git("rm", "-q", "workers/control/migrations/0002_drop.sql");
  commit({});
  const revert = (states, broken, started) => deploy(states, broken, started, ci, drops);
  const undone = revert({ [reads]: ["success"] });
  assert.equal(undone.status, 0, `a drop that was never deployed cannot be reverted: ${undone.stdout}${undone.stderr}`);
  assert.notEqual(revert({ [reads]: ["success"] }, "", [drops]).status, 0, "a migration that a deploy can have applied goes");
  assert.notEqual(revert({ [reads]: ["success"] }, drops).status, 0, "a migration goes when GitHub does not answer");

  // The live check stopped a deploy of the drop before it changed anything. That deploy must not stand in the way of the revert.
  const live = { [reads]: ["success"] };
  const refusedRun = (checks, more) => revert(live, "", [{ sha: drops, checks, ...more }]);
  const names = (checks, more, sha = drops) => {
    const run = deploy(live, "", [{ sha, checks, ...more }], "bash .github/scripts/live-release.sh");
    assert.equal(run.status, 0, run.stdout + run.stderr);
    return run.stdout.split("\n").includes(sha);
  };
  for (const checks of [["failure"], ["skipped"], ["cancelled"], ["failure", "failure"]]) {
    const refused = refusedRun(checks);
    assert.equal(refused.status, 0, `a deploy that was stopped (${checks}) blocks its revert: ${refused.stdout}${refused.stderr}`);
    assert.equal(names(checks), false, `a deploy that was stopped (${checks}) counts as live`);
  }
  for (const [why, checks, more, sha] of [
    ["passed the check", ["success"]],
    ["passed it before a retry was stopped", ["success", "failure"]],
    ["passed it in a retry", ["failure", "success"]],
    ["lost its runner", [null]],
    ["is still running", ["failure"], { status: "in_progress" }],
    ["has an attempt that GitHub does not list", ["failure", "failure"], { listed: ["failure"] }],
    ["has a job that GitHub does not list", ["failure"], { unlisted: { jobs: 1 } }],
    ["has a run that GitHub does not list", ["failure"], { unlisted: { runs: 1 } }],
    ["had no such check yet", ["failure"], {}, reads],
  ]) {
    if (sha) assert.equal(deploy({ [before]: ["success"] }, "", [{ sha, checks, ...more }], "bash .github/scripts/live-release.sh").stdout.split("\n").includes(sha), true, `a deploy that ${why} does not count as live`);
    else assert.equal(names(checks, more), true, `a deploy that ${why} does not count as live`);
  }
  assert.notEqual(deploy(live, "/jobs", [{ sha: drops, checks: ["failure"] }]).status, 0, "a deploy goes on when the jobs of a run are unreadable");

  // Code that stays can need what a merged migration adds. The live release is `stopped`, and `more` is another merge.
  const clean = git("rev-parse", "HEAD");
  const listed = () => ({});
  const more = { "workers/b.rs": "SELECT 1\n" };
  const takeOut = (sql, stays, broken) => {
    git("reset", "-q", "--hard", clean);
    commit({ "workers/control/migrations/0002_next.sql": sql, ...stays });
    const both = commit(listed("0001_things.sql", "0002_next.sql"));
    git("rm", "-q", "workers/control/migrations/0002_next.sql");
    commit(listed("0001_things.sql"));
    return deploy({ [stopped]: ["success"] }, broken, [], ci, both);
  };
  const column = "ALTER TABLE things ADD COLUMN generation INTEGER NOT NULL DEFAULT 0;\n";
  const index = "CREATE UNIQUE INDEX things_id ON things (id);\n";
  const reader = (text) => ({ "workers/a.rs": `${text}\n` });
  for (const [why, sql, stays] of [
    ["adds a column that the code reads", column, reader("SELECT generation FROM things")],
    ["adds a table that the code reads", "CREATE TABLE extra (id TEXT);\n", reader("SELECT id FROM extra")],
    ["renames a column that the code reads", "ALTER TABLE things RENAME COLUMN live_col TO new_col;\n", reader("SELECT new_col FROM things")],
    ["adds an index that the code relies on", index, reader("INSERT INTO things (id) VALUES (1) ON CONFLICT (id) DO NOTHING")],
    ["drops one column and adds another", `ALTER TABLE things DROP COLUMN live_col;\n${column}`, reader("SELECT generation FROM things")],
    ["hides an addition behind a comment", `-- '\n${column}-- '\n`, reader("SELECT generation FROM things")],
    ["adds a column that no code names", column, more],
    ["writes rows", "INSERT INTO things (id) VALUES ('a');\n", more],
  ]) {
    const partial = takeOut(sql, stays);
    assert.notEqual(partial.status, 0, `a migration goes that ${why}`);
    assert.match(partial.stdout, /Keep this migration/, `${why}: ${partial.stdout}${partial.stderr}`);
  }
  for (const [why, sql, stays] of [
    ["only drops a column", "-- Unused.\nALTER TABLE things DROP COLUMN live_col;\n", more],
    ["adds an index, with all code as in the live release", index, {}],
  ]) {
    const whole = takeOut(sql, stays);
    assert.equal(whole.status, 0, `a migration has to stay that ${why}: ${whole.stdout}${whole.stderr}`);
  }
  // Only what the same database still gets in the same order is kept. Both sides are what follows the first migration.
  const single = { "0002_next.sql": column };
  const swap = (why, from, to) => {
    git("reset", "-q", "--hard", clean);
    const put = (files) => {
      commit(Object.fromEntries(Object.entries(files).map(([file, sql]) => [file.startsWith("/") ? file.slice(1) : `workers/control/migrations/${file}`, sql])));
      return git("rev-parse", "HEAD");
    };
    commit(reader("SELECT generation FROM things"));
    const both = put(from);
    for (const file of Object.keys(from)) if (!to[file]) git("rm", "-q", `workers/control/migrations/${file}`);
    put(to);
    return deploy({ [stopped]: ["success"] }, "", [], `node .github/scripts/removed-migrations.cjs ${both} ${stopped} workers/control/migrations/`);
  };
  const fill = "UPDATE things SET generation = 1;\nUPDATE things SET generation = 2;\n";
  const dropped = "ALTER TABLE things DROP COLUMN generation;\n";
  for (const [why, from, to] of [
    ["leaves a copy in the docs", single, { "/docs/design/schema.sql": column }],
    ["leaves a copy without a number", single, { "next.sql": column }],
    ["leaves a copy for another database", single, { "/other/migrations/0002_next.sql": column }],
    ["has an older twin that was dropped again", { ...single, "0003_drop.sql": dropped, "0004_again.sql": column }, { ...single, "0003_drop.sql": dropped }],
    ["now comes before the drop", { "0002_drop.sql": dropped, "0003_next.sql": column }, { "0002_next.sql": column, "0003_drop.sql": dropped }],
    ["is used after the drop now", { ...single, "0003_fill.sql": fill, "0004_drop.sql": dropped }, { ...single, "0003_drop.sql": dropped, "0004_fill.sql": fill }],
    ["has other spaces in a quoted name", { "0002_next.sql": 'ALTER TABLE things ADD COLUMN "full  name" TEXT;\n' }, { "0002_next.sql": 'ALTER TABLE things ADD COLUMN "full name" TEXT;\n' }],
    ["has other spaces in a value", { "0002_next.sql": "INSERT INTO things (id) VALUES ('a  b');\n" }, { "0002_next.sql": "INSERT INTO things (id) VALUES ('a b');\n" }],
    ["has other spaces next to a semicolon in a value", { "0002_next.sql": "INSERT INTO things (id) VALUES ('a ; b');\n" }, { "0002_next.sql": "INSERT INTO things (id) VALUES ('a;b');\n" }],
    ["was replaced in its file", single, { "0002_next.sql": index }],
  ]) {
    const moved = swap(why, from, to);
    assert.notEqual(moved.status, 0, `the code loses a column when its migration ${why}`);
    assert.match(moved.stdout, /Keep this migration/, `${why}: ${moved.stderr}`);
  }
  for (const [why, from, to] of [
    ["has another name", single, { "0003_next.sql": column }],
    ["has a new comment", single, { "0002_next.sql": `-- For the counter.\n${column}` }],
    ["loses a drop with a time limit", { "0002_drop.sql": "SET lock_timeout = '5s';\nALTER TABLE things DROP COLUMN live_col;\n" }, {}],
    ["is split", { "0002_next.sql": `BEGIN;\n${column}${index}COMMIT;\n` }, { "0002_next.sql": column, "0003_index.sql": index }],
  ]) {
    const same = swap(why, from, to);
    assert.equal(same.status, 0, `a migration is refused although it only ${why}: ${same.stdout}${same.stderr}`);
  }
  // SQL that stays can need it too, also when the code is that of the live release.
  const trigger = "CREATE TRIGGER note AFTER INSERT ON things BEGIN INSERT INTO history (id) VALUES (NEW.id); END;\n";
  const history = "CREATE TABLE history (id TEXT);\n";
  const unused = "ALTER TABLE things DROP COLUMN live_col;\n";
  const pending = (from, keep, code, how = ci) => {
    git("reset", "-q", "--hard", clean);
    const files = Object.keys(from);
    commit({ ...Object.fromEntries(files.map((file) => [`workers/control/migrations/${file}`, from[file]])), ...code });
    const both = commit(listed("0001_things.sql", ...files));
    for (const file of files) if (!keep.includes(file)) git("rm", "-q", `workers/control/migrations/${file}`);
    commit(listed("0001_things.sql", ...keep));
    return deploy({ [stopped]: ["success"] }, "", [], how.replace("BOTH", both), both);
  };
  for (const code of [{}, more]) {
    const because = `with ${code === more ? "other" : "the live"} code`;
    for (const [why, from, keep] of [
      ["makes the table that a trigger writes to", { "0002_history.sql": history, "0003_note.sql": trigger }, ["0003_note.sql"]],
      ["drops what a later one adds again", { "0002_drop.sql": unused, "0003_again.sql": "ALTER TABLE things ADD COLUMN live_col TEXT;\n" }, ["0003_again.sql"]],
      ["drops a table whose index name a later one uses", { "0002_a.sql": "CREATE TABLE history (id TEXT);\nCREATE INDEX by_id ON history (id);\n", "0003_drop.sql": "DROP TABLE history;\n", "0004_b.sql": "CREATE INDEX by_id ON things (id);\n" }, ["0002_a.sql", "0004_b.sql"]],
      ["drops what other tables hold on to", { "0002_drop.sql": "DROP TABLE history CASCADE;\n", "0003_other.sql": "CREATE TABLE other (id TEXT);\n" }, ["0003_other.sql"]],
      ["drops the table that a later one makes again", { "0002_drop.sql": "DROP TABLE IF EXISTS history;\n", "0003_history.sql": history }, ["0003_history.sql"]],
    ]) {
      const partial = pending(from, keep, code);
      assert.notEqual(partial.status, 0, `a migration goes that ${why}, ${because}`);
      assert.match(partial.stdout, /Keep this migration/, `${why}, ${because}: ${partial.stdout}${partial.stderr}`);
    }
    const apart = pending({ "0002_drop.sql": unused, "0003_history.sql": history }, ["0003_history.sql"], code, `node .github/scripts/removed-migrations.cjs BOTH ${stopped} workers/control/migrations/`);
    assert.equal(apart.status, 0, `a drop has to stay that no later migration builds on, ${because}: ${apart.stdout}${apart.stderr}`);
  }
  const taken = pending({ "0002_drop.sql": unused }, [], more, `both=BOTH; node .github/scripts/removed-migrations.cjs $both "${stopped} $both" workers/control/migrations/`);
  assert.notEqual(taken.status, 0, "a drop goes that a deploy may have applied");
  assert.match(taken.stdout, /Keep this migration/, taken.stderr);
  const whole = pending({ "0002_history.sql": history, "0003_note.sql": trigger }, [], {});
  assert.equal(whole.status, 0, `a full revert is refused: ${whole.stdout}${whole.stderr}`);
  // CI asks this for a file that is edited in place too.
  git("reset", "-q", "--hard", clean);
  commit({ "workers/control/migrations/0002_next.sql": column, ...reader("SELECT generation FROM things") });
  const added = commit(listed("0001_things.sql", "0002_next.sql"));
  commit({ "workers/control/migrations/0002_next.sql": index });
  commit(listed("0001_things.sql", "0002_next.sql"));
  assert.notEqual(deploy({ [stopped]: ["success"] }, "", [], ci, added).status, 0, "CI lets an edit take out what the code needs");
  assert.notEqual(takeOut(column, more, "/statuses").status, 0, "a migration goes when the live release is unknown");
  git("reset", "-q", "--hard", clean);

  // Main reads the column again and nothing is deployed yet. A drop now breaks the code that the same deploy ships.
  const again = commit({ "workers/a.rs": "SELECT live_col FROM things\n" });
  commit({ "workers/control/migrations/0002_drop.sql": "ALTER TABLE things DROP COLUMN live_col;\n" });
  assert.notEqual(deploy({ [before]: ["success"] }, "", [], ci, again).status, 0, "a column goes that the new code reads");
  assert.notEqual(deploy({ [before]: ["success"] }).status, 0, "a deploy drops a column that its own code reads");
});

test("every job that checks out code does not keep the token unless it pushes", () => {
  for (const { file, text } of workflows) {
    for (const [name, block] of Object.entries(jobs(text))) {
      for (const step of steps(block)) {
        if (!/uses: actions\/checkout@/.test(step)) continue;
        if (/persist-credentials: true/.test(step)) {
          assert.ok(canWrite(block), `${file} ${name} keeps checkout credentials but never writes`);
        }
      }
    }
  }
});

test("ci.yml: Check needs every other job", () => {
  const all = jobs(workflow("ci.yml"));
  const needs = /^ {4}needs:\s*\[([^\]]*)\]/m.exec(all.check)[1].split(",").map((name) => name.trim());
  assert.deepEqual(
    needs.filter(Boolean).sort(),
    Object.keys(all)
      .filter((name) => name !== "check")
      .sort(),
  );
});

test("ci.yml: Check lets a job skip only when changes cleared every gate it stands for", () => {
  const program = /jq -e '([^']+)'/.exec(jobs(workflow("ci.yml")).check)[1];
  const gate = (outputs) =>
    spawnSync("jq", ["-e", program], {
      input: JSON.stringify({
        changes: { result: "success", outputs },
        lint: { result: "success", outputs: {} },
        build: { result: "skipped", outputs: {} },
      }),
    }).status;
  assert.equal(gate({ typecheck: "false", build: "false", test: "true" }), 0);
  assert.notEqual(gate({ typecheck: "false", build: "true", test: "true" }), 0);
  assert.notEqual(gate({ typecheck: "true", build: "false", test: "true" }), 0);
});

test("a preview teardown waits for its own pull request's deploy", () => {
  for (const [file, name] of [
    ["preview.yml", "deploy"],
    ["preview-cleanup.yml", "cleanup_pr"],
  ]) {
    assert.match(
      header(jobs(workflow(file))[name]),
      /^ {4}concurrency:\n {6}group: preview-\$\{\{ github\.event\.pull_request\.number\b.*\n {6}cancel-in-progress: false\n/m,
      `${file} ${name} does not share the preview-<number> group`,
    );
  }
});

test("deploy scripts record rollback points, migrate, then deploy the control Worker last", () => {
  const production = readFileSync(join(__dirname, "deploy-workers.sh"), "utf8");
  assert.match(production, /^configs=\(.* "\$control"\)$/m, "deploy-workers.sh deploys control before another Worker");
  const order = ["--dry-run", "d1 time-travel info", "d1 migrations apply", '--tag "$sha"'];
  const at = order.map((step) => production.indexOf(step));
  assert.ok(
    at.every((index, n) => index >= 0 && (n === 0 || index > at[n - 1])),
    `deploy-workers.sh must run ${order.join(", then ")}`,
  );
  const preview = readFileSync(join(__dirname, "deploy-preview.sh"), "utf8");
  const migrate = preview.indexOf("d1 migrations apply");
  const deploys = [...preview.matchAll(/^deploy "\$(\w+)"/gm)];
  assert.ok(migrate >= 0 && deploys.every((deploy) => deploy.index > migrate), "deploy-preview.sh deploys before migrating");
  assert.equal(deploys.at(-1)?.[1], "control", "deploy-preview.sh deploys control before another Worker");
});

test("deploy scripts turn tracing off before they read a credential", () => {
  for (const file of readdirSync(__dirname).filter((f) => /^deploy-.*\.sh$/.test(f))) {
    const text = readFileSync(join(__dirname, file), "utf8");
    const quiet = text.indexOf("{ set +x; } 2>/dev/null");
    assert.ok(quiet >= 0 && quiet < text.search(/TOKEN|KEY/), `${file} can trace a credential`);
    assert.doesNotMatch(text, /\bset -[a-z]*x|xtrace/, `${file} turns tracing on`);
  }
});
