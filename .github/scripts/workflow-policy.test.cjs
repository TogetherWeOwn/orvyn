const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { join } = require("node:path");
const { test } = require("node:test");
const { jobs, steps, productionStatus } = require("./tests/workflow.cjs");

const dir = join(__dirname, "..", "workflows");
const workflows = readdirSync(dir)
  .filter((f) => /\.ya?ml$/.test(f))
  .map((f) => ({
    file: f,
    text: readFileSync(join(dir, f), "utf8").replace(/^\s*#.*\n/gm, ""),
  }));

const workflow = (file) => workflows.find((w) => w.file === file).text;
// A shell other than bash can skip a script and still succeed.
const otherShell = (text) => /^ *["']?shell["']?\s*:(?! *bash *$)/m.test(text);
const header = (block) => block.split(/^ {4}steps:\n/m)[0];
const canWrite = (block) =>
  /contents: write|write-all|create-github-app-token|packages: write/.test(block);
const runsProjectCode = (block) =>
  /setup-ci-deps|setup-vp@|\b(?:vp|pnpm|npm|npx|yarn|bun|cargo|uv|pip|poetry|go|make) (?:install|i|ci|run|build|test|exec|sync|get|generate)\b/.test(
    block,
  );

// A secret that an expression reads. The word alone is text.
const readsSecret = /\$\{\{[^}]*\bsecrets\b/i;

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
    assert.doesNotMatch(top, /secrets\./, "workflow-level env holds a secret");
    for (const [name, block] of Object.entries(jobs(text))) {
      if (/^ {4}uses: /m.test(block)) continue; // reusable workflow call passes secrets: explicitly
      const env = /^ {4}env:\n((?: {6}.*\n)*)/m.exec(header(block))?.[1] ?? "";
      assert.doesNotMatch(env, /secrets\./, `${name} puts a secret in job-level env`);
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
        assert.doesNotMatch(block, /secrets\./, `${name} checks out PR code and reads a secret`);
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

const productionTag = "refs/tags/production-20261228-180000";
const ownIf = (block) =>
  (/^ {4}if:(.*\n(?: {6,}.*\n)*)/m.exec(header(block))?.[1] ?? "true").replace(/^\s*[>|]-?\s*\n/, "").replace(/\$\{\{|\}\}/g, "").trim();
const needed = (block) => {
  const [, inline, list] = /^ {4}needs:(.*)\n((?: {6}- .*\n)*)/m.exec(header(block)) ?? [null, "", ""];
  return `${inline}\n${list}`.match(/[\w-]+(?=[\s,\]]|$)/g)?.filter((name) => name !== "-") ?? [];
};
// A condition that reads a value this test doesn't vary fails the test instead of passing unseen.
const strict = (context, values) =>
  new Proxy(values, {
    get(target, key) {
      assert.ok(key in target, `Give this test values for ${context}.${String(key)}`);
      return target[key];
    },
  });
// Whether a job can start on `ref` for some event, attempt and result of the jobs it needs. A job that needs a skipped
// one is skipped too, unless its own condition asks for the state of the run.
function canStart(all, name, ref, inputs = {}) {
  const condition = ownIf(all[name]);
  const needs = needed(all[name]);
  const asks = /\b(?:always|cancelled|failure|success)\(\)/.test(condition);
  if (!asks && !needs.every((need) => canStart(all, need, ref, inputs))) return false;
  const evaluate = new Function("github", "inputs", "needs", "startsWith", "always", "cancelled", "failure", `return (${condition})`);
  const [, type, refName] = /^refs\/(head|tag)s\/(.+)$/.exec(ref);
  const known = { repository: "TogetherWeOwn/orvyn", ref, ref_name: refName, ref_type: type === "head" ? "branch" : "tag" };
  const runs = ["workflow_dispatch", "schedule", "push"].flatMap((event_name) =>
    [1, 2].flatMap((run_attempt) => [true, false].map((ref_protected) => ({ ...known, event_name, run_attempt, ref_protected }))),
  );
  return runs.some((github) => ["success", "failure"].some((result) =>
    evaluate(
      strict("github", github),
      strict("inputs", inputs),
      Object.fromEntries(needs.map((need) => [need, { result, outputs: { pending: "true", attempt: 1 } }])),
      (value, prefix) => value.startsWith(prefix),
      () => true,
      () => false,
      () => result === "failure",
    ),
  ));
}
const environmentName = (block) => {
  const [, inline, nested] = /^ {4}environment:(.*)\n((?: {6}.*\n)*)/m.exec(block) ?? [null, "", ""];
  const value = `${inline}\n${nested}`;
  return (/\bname["']?: *["']?(\$\{\{.*?\}\}[\w-]*|[\w-]+)/.exec(value)?.[1] ?? value).trim();
};
// An expression can be `production`. The daily backup has an environment and a token of its own that cannot deploy.
const productionJobs = (all) =>
  all.flatMap(({ file, text }) =>
    Object.entries(jobs(text))
      .filter(([, block]) => /production|\$\{\{/i.test(environmentName(block)) && environmentName(block) !== "production-backup")
      .map(([name]) => ({ file, name, all: jobs(text) })),
  );

test("a job gets a production environment only on a production- tag", () => {
  for (const [environment, count] of [
    [" production", 1],
    ["\n      name: production", 1],
    ["\n      name: 'production'", 1],
    ['\n      "name": "production"', 1],
    [" 'production'", 1],
    [" {\n      name: production }", 1],
    [" { name: production, deployment: false }", 1],
    [" ${{ inputs.target }}", 1],
    ["\n      url: https://example.com\n      name: ${{ inputs.target || 'production' }}", 1],
    [" staging", 0],
    ["\n      name: staging\n      url: ${{ steps.x.outputs.url }}", 0],
  ]) {
    const text = `on: workflow_dispatch\njobs:\n  new:\n    environment:${environment}\n    steps:\n      - run: true\n`;
    const found = productionJobs([{ file: "new.yml", text }]);
    assert.equal(found.length, count, environment);
    for (const { all, name } of found) assert.equal(canStart(all, name, "refs/heads/main"), true, "a job without a condition passes");
  }
  const tagOr = (more) => ({ new: `    if: startsWith(github.ref, 'refs/tags/production-') || ${more}\n    steps:\n` });
  for (const more of ["github.run_attempt > 1", "github.event_name == 'schedule'", "github.ref_name == 'main'", "!github.ref_protected"]) {
    assert.equal(canStart(tagOr(more), "new", "refs/heads/main"), true, more);
  }
  assert.throws(() => canStart(tagOr("github.actor == 'x'"), "new", "refs/heads/main"), /values for github\.actor/);
  const found = productionJobs(workflows);
  assert.deepEqual(found.map(({ file, name }) => `${file} ${name}`).sort(), [
    "deploy-production.yml deploy_production",
  ]);
  for (const { file, name, all } of found) {
    assert.ok([{}].some((input) => canStart(all, name, productionTag, input)), `${file} ${name} refuses the tag`);
    for (const ref of ["refs/heads/main", "refs/heads/production-x", "refs/tags/main", "refs/tags/v2026.1228.0", "refs/tags/preproduction-1", "refs/tags/production", "refs/tags/productionTest"]) {
      for (const input of [{}]) assert.equal(canStart(all, name, ref, input), false, `${file} ${name} gets production on ${ref}`);
    }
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
  const { publisher } = productionStatus(workflow("deploy-production.yml"));
  assert.match(publisher, /^ {8}if: always\(\) && steps\.deploy\.outputs\.started == 'true'$/m);
  assert.match(publisher, /^ {10}JOB_STATUS: \$\{\{ job\.status \}\}$/m);
});

test("only the production deploy owns the output read by a single publisher", () => {
  const text = workflow("deploy-production.yml");
  const { publisher } = productionStatus(text);
  const id = "        id: deploy\n";
  const onBuild = (source) => source.replace("        run: bash .github/scripts/build-workers.sh", id + "$&");
  assert.throws(() => productionStatus(onBuild(text.replace(id, ""))), /must own id: deploy/);
  assert.throws(() => productionStatus(onBuild(text)), /duplicate deploy id/);
  const twice = text.replace(publisher, () => publisher + "\n      - " + publisher);
  assert.throws(() => productionStatus(twice), /expected one production status publisher/);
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
      const secret = all.findIndex((step) => readsSecret.test(step));
      const gate = all.findIndex(gateStep);
      return /^ {4}["']?continue-on-error["']?\s*:/m.test(header(block)) || otherShell(text.split(/^jobs:/m)[0]) || otherShell(header(block)) || (secret >= 0 && (gate < 0 || gate >= secret));
    })
    .map(([name]) => name);
}

test("each production job checks its commit before it reads a secret", () => {
  const text = workflow("deploy-production.yml");
  assert.deepEqual(ungatedJobs(text), []);
  const renamed = text.replace(/^( {6}- name: ).*$/gm, "$1No secrets here");
  assert.deepEqual(ungatedJobs(renamed), [], "a step name is no secret");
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

test("a deploy asks production before it changes anything", () => {
  const block = jobs(workflow("deploy-production.yml"))["deploy_production"];
  assert.match(block, /fetch-depth: 0/, "the live commit is not in a shallow checkout");
  const all = steps(block);
  const check = all.findIndex((step) => step.includes("scripts/shared-check live-base"));
  const deploy = all.findIndex((step) => step.includes("deploy-workers.sh"));
  const gate = all.findIndex(gateStep);
  assert.ok(gate >= 0 && check > gate, "no check follows the release gate");
  assert.ok(deploy > check, "the deploy starts before the check");
  assert.doesNotMatch(all[check], /^(?: {8})?["']?(?:if|continue-on-error|shell)["']?\s*:|\|\||set \+e/m);
  assert.ok(all.slice(0, check).every((step) => !readsSecret.test(step)), "a step before the check reads a secret");

  const root = join(__dirname, "../..");
  const script = readFileSync(join(__dirname, "deploy-workers.sh"), "utf8");
  const path = (word) => (word.startsWith("$") ? new RegExp(`^${word.slice(1)}=(.+)$`, "m").exec(script)[1] : word);
  const configs = /^configs=\((.+)\)$/m.exec(script)[1].replaceAll('"', "").split(" ").map((word) => readFileSync(join(root, path(word)), "utf8"));
  const asked = [...all[check].matchAll(/--worker (\S+)/g)].map(([, name]) => name);
  assert.deepEqual(asked.sort(), configs.map((text) => /^name = "(.+)"$/m.exec(text)[1]).sort(), "the check asks about other Workers than the deploy changes");
  // The first environment in each file is production.
  const databases = new Set(configs.flatMap((text) => [...text.split(/^\[env\./m)[0].matchAll(/^database_id = "(.+)"$/gm)].map(([, id]) => id)));
  assert.deepEqual([...all[check].matchAll(/--d1 (\S+)/g)].map(([, pair]) => pair), [...databases].map((id) => `workers/control/migrations/=${id}`));
  assert.match(all[check], /-- node \.github\/scripts\/check-migrations\.cjs "\{base\}"$/m);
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

test("ci.yml: a migration finding fails the job", () => {
  const step = steps(jobs(workflow("ci.yml"))["migrations"]).find((text) => text.includes("check-migrations.cjs"));
  assert.doesNotMatch(step, /^(?: {8})?["']?(?:if|continue-on-error|shell)["']?\s*:/m);
  assert.match(step, /^ {8}run: \|\n {10}node --test \.github\/scripts\/check-migrations\.test\.cjs\n {10}node \.github\/scripts\/check-migrations\.cjs "\$BASE_SHA"\n*$/m);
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
