const assert = require("node:assert/strict");
const { execFileSync, spawnSync } = require("node:child_process");
const { mkdtempSync, readFileSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { delimiter, join } = require("node:path");
const test = require("node:test");
const { runInNewContext } = require("node:vm");
const { resolveLiveCommit } = require("./check-nightly-release.cjs");
const { productionStatus } = require("./tests/workflow.cjs");

const root = join(__dirname, "../..");
const sha = execFileSync("git", ["rev-parse", "HEAD"], { cwd: root, encoding: "utf8" }).trim();
const articles = "workers/control/wrangler.articles.toml";

// Answers as Wrangler does. `live` holds what each config's Worker runs.
const stub = `#!${process.execPath}
const { appendFileSync, readFileSync, writeFileSync } = require("node:fs");
const { STUB } = process.env;
const args = process.argv.slice(2);
const option = (name) => args[args.indexOf(name) + 1];
const state = JSON.parse(readFileSync(STUB + "/state.json", "utf8"));
appendFileSync(STUB + "/calls", JSON.stringify(args) + "\\n");
function interrupt(phase) {
  if (state.interrupt !== phase) return;
  writeFileSync(STUB + "/at-interrupt", readFileSync(process.env.GITHUB_OUTPUT));
  process.kill(Number(process.env.DEPLOY_PID), "SIGTERM");
  process.exit(1);
}
const live = state.live[option("--config")];
if (args[0] === "deployments") {
  if (live === undefined) {
    console.error("This Worker does not exist on your account. [code: 10007]");
    process.exit(1);
  }
  if (live === null) {
    console.error("Authentication error [code: 10000]");
    process.exit(1);
  }
  console.log(JSON.stringify({ versions: live }));
} else if (args[0] === "versions") {
  console.log(JSON.stringify({ id: args[2], annotations: state.versions[args[2]] }));
} else if (args[0] === "d1" && args[1] === "time-travel") {
  interrupt("bookmark");
  if (state.bookmarkError) {
    console.error("D1 bookmark unavailable");
    process.exit(1);
  }
  console.log('{"bookmark":"bookmark"}');
} else if (args[0] === "d1" && args[1] === "migrations") {
  appendFileSync(STUB + "/output-at-first-write", readFileSync(process.env.GITHUB_OUTPUT));
  interrupt("migration");
  if (state.migrationError) process.exit(1);
} else if (args[0] === "deploy" && !args.includes("--dry-run")) {
  interrupt(option("--config"));
  if (state.uploadError === option("--config")) process.exit(1);
  const version = "new-" + option("--config");
  state.live[option("--config")] = [{ version_id: version, percentage: 100 }];
  state.versions[version] = { "workers/tag": option("--tag"), "workers/message": option("--message") };
  writeFileSync(STUB + "/state.json", JSON.stringify(state));
}
`;

/// Runs the deploy script against Workers in this state, and returns how it ended.
function deploy(t, state, runId = 1) {
  const directory = mkdtempSync(join(tmpdir(), "deploy-workers-"));
  t.after(() => rmSync(directory, { recursive: true }));
  writeFileSync(join(directory, "wrangler"), stub, { mode: 0o755 });
  writeFileSync(join(directory, "npm"), `#!/bin/sh
while [ "$1" != -- ]; do shift; done
shift
${state.launchError ? 'case " $* " in *" d1 migrations apply "*) exit 43 ;; esac' : ""}
exec "$@"
`, { mode: 0o755 });
  if (state.cleanupError) {
    writeFileSync(join(directory, "truncate"), "#!/bin/sh\nexit 1\n", { mode: 0o755 });
  }
  writeFileSync(join(directory, "state.json"), JSON.stringify(state));
  const output = join(directory, "github-output");
  const atFirstWrite = join(directory, "output-at-first-write");
  writeFileSync(output, state.priorOutput ?? "");
  writeFileSync(atFirstWrite, "");
  const env = {};
  if (["SIGTERM", "SIGKILL", "refusal"].includes(state.interrupt)) {
    // Stop immediately before Bash runs the migration, without racing npm.
    env.BASH_ENV = join(directory, "interrupt.sh");
    writeFileSync(env.BASH_ENV, `
      trap '
        if [[ $BASH_COMMAND == *"d1 migrations apply"* ]]; then
          trap - DEBUG
          cat "$GITHUB_OUTPUT" > "$STUB/at-interrupt"
          ${state.interrupt === "refusal" ? "exit 42" : `kill -s ${state.interrupt} "$DEPLOY_PID"`}
        fi
      ' DEBUG
    `);
  }
  // The bookmark runs in a pipeline, so its parent need not be the deploy shell.
  const command = ["-c", 'export DEPLOY_PID=$$; exec bash "$@"', "bash", join(__dirname, "deploy-workers.sh"), "production", sha];
  const { status, signal, stderr } = spawnSync("bash", command, {
    cwd: root, encoding: "utf8", env: {
      ...env, GITHUB_OUTPUT: state.outputError ? join(directory, "missing", "github-output") : output,
      PATH: `${directory}${delimiter}${process.env.PATH}`, HOME: directory, STUB: directory, TMPDIR: directory,
      CLOUDFLARE_ACCOUNT_ID: "synthetic", CLOUDFLARE_API_TOKEN: "synthetic",
      R2_S3_ACCESS_KEY_ID: "synthetic", R2_S3_SECRET_ACCESS_KEY: "synthetic",
      WEB_ANALYTICS_SITE_TOKEN: "0".repeat(32), GITHUB_REPOSITORY: "example/orvyn", GITHUB_RUN_ID: String(runId),
    },
  });
  const calls = readFileSync(join(directory, "calls"), "utf8").trim().split("\n").map((line) => JSON.parse(line));
  const changes = calls.filter((args) => !args.includes("--dry-run") &&
    (args[0] === "deploy" || args.slice(0, 2).join(" ") === "d1 migrations"));
  return {
    runId, status, signal, stderr, changes, output: readFileSync(output, "utf8"),
    outputAtInterrupt: state.interrupt && readFileSync(join(directory, "at-interrupt"), "utf8"),
    outputAtFirstWrite: readFileSync(atFirstWrite, "utf8"),
    state: JSON.parse(readFileSync(join(directory, "state.json"), "utf8")),
  };
}

test("a deploy records with Articles, and with no other Worker, which lease reports it understands", (t) => {
  const { status, stderr, state } = deploy(t, { live: {}, versions: {} });
  assert.equal(status, 0, stderr);
  const run = "https://github.com/example/orvyn/actions/runs/1";
  const messages = Object.fromEntries(Object.entries(state.versions).map(([id, version]) => [id.slice(4), version["workers/message"]]));
  assert.equal(messages[articles], `lease-reports=1 ${run}`);
  assert.equal(Object.keys(messages).length, 4);
  for (const [config, message] of Object.entries(messages)) if (config !== articles) assert.equal(message, run);
});

test("a deploy marks every Worker with its commit, as a variable and as the tag", (t) => {
  const { status, stderr, changes } = deploy(t, { live: {}, versions: {} });
  assert.equal(status, 0, stderr);
  const uploads = changes.filter(([command]) => command === "deploy");
  assert.equal(uploads.length, 4);
  for (const args of uploads) {
    assert.equal(args[args.indexOf("--var") + 1], `RELEASE_SHA:${sha}`);
    assert.equal(args[args.indexOf("--tag") + 1], sha);
  }
});

const id = "live-articles";
const known = { "workers/tag": "a".repeat(40), "workers/message": "lease-reports=1 https://example.com/run" };
const running = (annotations, versions = [{ version_id: id, percentage: 100 }]) =>
  ({ live: { [articles]: versions }, versions: { [id]: annotations } });

test("a compatible Articles version lets this release and the next one deploy", (t) => {
  const first = deploy(t, running(known));
  assert.equal(first.status, 0, first.stderr);
  const next = deploy(t, first.state);
  assert.equal(next.status, 0, next.stderr);
});

function stepOutputs(output) {
  const outputs = Object.create(null);
  const lines = output.split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    if (!lines[i]) continue;
    const [, name, separator, value] = /^(.+?)(=|<<)(.*)$/su.exec(lines[i]);
    if (separator === "=") {
      outputs[name] = value;
    } else {
      const end = lines.indexOf(value, i + 1);
      assert.notEqual(end, -1, "Missing output delimiter " + value);
      outputs[name] = lines.slice(i + 1, end).join("\n");
      i = end;
    }
  }
  return outputs;
}

// Exercise the workflow's publisher and the nightly release's reader against the same newest-first history.
function production() {
  const workflow = readFileSync(join(__dirname, "../workflows/deploy-production.yml"), "utf8");
  const { deployId, publisher } = productionStatus(workflow);
  const condition = /^        if: (.+)$/m.exec(publisher)[1];
  const script = /^          script: \|\n((?: {12}.*\n?)+)/m.exec(publisher)[1];
  const context = {
    repo: { owner: "example", repo: "orvyn" }, sha, serverUrl: "https://example.invalid",
    payload: { repository: { default_branch: "main" } },
  };
  const success = { context: "deploy / production", state: "success" };
  const writes = [];
  const repos = {
    async createCommitStatus(status) { writes.unshift({ ...status }); },
    async listCommits() { return { data: [{ sha }, { sha: "older" }] }; },
    async listCommitStatusesForRef({ ref }) {
      return { data: [...writes.filter((status) => status.sha === ref), success] };
    },
  };
  const github = { rest: { repos } };
  return {
    writes,
    live: () => resolveLiveCommit({ github, context, core: { info() {} } }),
    async finish({ output, status, signal, runId, skipped = false }) {
      const jobStatus = signal ? "cancelled" : status === 0 ? "success" : "failure";
      const outcome = skipped ? "skipped" : jobStatus;
      const outputs = stepOutputs(skipped ? "" : output);
      if (!runInNewContext(condition, { always: () => true, steps: { [deployId]: { outputs, outcome } } })) return;
      await runInNewContext(`(async () => {\n${script}\n})()`, {
        github, context: { ...context, runId }, process: { env: { JOB_STATUS: jobStatus } },
      });
    },
  };
}

const notes = "notes<<END\nstarted=true\nEND\n";
for (const [name, output, started] of [
  ["marker inside notes only", notes, false],
  ["explicit marker after notes", notes + "started=true\n", true],
  ["several CRLF values", "a=✓=1\r\nb<<STOP\r\n雪\r\nstarted=true\r\nSTOP\r\nc=x=y\r\n", false],
  ["extra equals in the marker value", "started=true=more\n", false],
  ["CRLF marker before another value", "started=true\r\nother=✓\r\n", true],
]) {
  test("deployment step outputs: " + name, async () => {
    const client = production();
    await client.finish({ output, status: 1, runId: 1 });
    assert.deepEqual(client.writes.map((post) => post.state), started ? ["failure"] : []);
    assert.equal(await client.live(), started ? "older" : sha);
  });
}

test("a failed job that skips the deploy leaves the live commit's deployment status alone", async () => {
  const client = production();
  await client.finish({ skipped: true, status: 1, runId: 1 });
  assert.deepEqual(client.writes, []);
  assert.equal(await client.live(), sha);
});

test("a failed bookmark leaves the live commit's deployment status alone", async (t) => {
  const result = deploy(t, { ...running(known), bookmarkError: true });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /D1 bookmark unavailable/);
  assert.deepEqual(result.changes, []);
  assert.equal(result.output, "");
  const client = production();
  await client.finish(result);
  assert.deepEqual(client.writes, []);
  assert.equal(await client.live(), sha);
});

for (const interrupt of ["SIGTERM", "refusal"]) {
  test(`${interrupt} before migration preserves the live commit`, async (t) => {
    const priorOutput = "other=keep\n";
    const result = deploy(t, { ...running(known), priorOutput, interrupt });
    if (interrupt === "SIGTERM") assert.equal(result.signal, "SIGTERM", result.stderr);
    else assert.equal(result.status, 42, result.stderr);
    assert.equal(result.outputAtInterrupt, priorOutput);
    assert.deepEqual(result.changes, []);
    const client = production();
    await client.finish(result);
    assert.deepEqual(client.writes, []);
    assert.equal(await client.live(), sha);
    assert.equal(result.output, priorOutput);
  });
}

for (const [name, interrupt, cleanupError, status, signal] of [
  ["SIGKILL", "SIGKILL", false, null, "SIGKILL"],
  ["failed truncation", "refusal", true, 42, null],
]) {
  test(`${name} before migration preserves the earlier production success`, async (t) => {
    const priorOutput = "notes<<END\nfirst ✓\nEND\nother=keep";
    const result = deploy(t, { ...running(known), priorOutput, interrupt, cleanupError }, 2);
    assert.equal(result.status, status, result.stderr);
    assert.equal(result.signal, signal, result.stderr);
    assert.deepEqual(result.changes, []);
    const client = production();
    assert.equal(await client.live(), sha);
    await client.finish(result);
    assert.deepEqual({
      statuses: client.writes.map((post) => post.state),
      live: await client.live(),
      output: result.output,
    }, { statuses: [], live: sha, output: priorOutput });
  });
}

test("a failed migration reports failure after an unterminated step output", async (t) => {
  const result = deploy(t, { ...running(known), priorOutput: "other=keep", migrationError: true });
  assert.equal(result.status, 1, result.stderr);
  assert.equal(result.changes.length, 1);
  assert.equal(result.outputAtFirstWrite, "other=keep\nstarted=true\n");
  assert.equal(result.output, result.outputAtFirstWrite);
  const client = production();
  await client.finish(result);
  assert.deepEqual(client.writes.map((post) => post.state), ["failure"]);
});

test("a failed npm migration launch preserves the earlier production success", async (t) => {
  const result = deploy(t, { ...running(known), launchError: true }, 2);
  assert.equal(result.status, 43, result.stderr);
  assert.deepEqual(result.changes, []);
  assert.equal(result.output, "");
  const client = production();
  await client.finish(result);
  assert.deepEqual(client.writes, []);
  assert.equal(await client.live(), sha);
});

test("a failed start marker write stops before migration", async (t) => {
  const result = deploy(t, { ...running(known), outputError: true });
  assert.equal(result.status, 1, result.stderr);
  assert.match(result.stderr, /github-output: No such file or directory/);
  assert.deepEqual(result.changes, []);
  const client = production();
  await client.finish(result);
  assert.deepEqual(client.writes, []);
  assert.equal(await client.live(), sha);
});

test("an interrupted retry preserves its own outputs and leaves the first success alone", async (t) => {
  const client = production();
  const priorOutput = "notes<<END\nfirst\nsecond ✓\nEND\nother=keep";
  const first = deploy(t, { ...running(known), priorOutput });
  assert.equal(first.status, 0, first.stderr);
  assert.equal(first.outputAtFirstWrite, priorOutput + "\nstarted=true\n");
  assert.equal(first.output, first.outputAtFirstWrite);
  await client.finish(first);

  const retry = deploy(t, { ...first.state, priorOutput, interrupt: "refusal" }, 2);
  assert.equal(retry.status, 42, retry.stderr);
  assert.deepEqual(retry.changes, []);
  assert.equal(retry.outputAtInterrupt, priorOutput);
  assert.equal(retry.output, priorOutput);
  await client.finish(retry);
  assert.deepEqual(client.writes.map((post) => post.state), ["success"]);
  assert.equal(await client.live(), sha);
});

test("a deployment can report failure once it attempts its first remote change", async (t) => {
  const result = deploy(t, { ...running(known), migrationError: true });
  assert.notEqual(result.status, 0);
  assert.equal(result.changes.length, 1);
  assert.deepEqual(result.changes[0].slice(0, 3), ["d1", "migrations", "apply"]);
  assert.equal(result.outputAtFirstWrite, "started=true\n");
  assert.equal(result.output, "started=true\n");
  const client = production();
  await client.finish(result);
  assert.deepEqual(client.writes.map((post) => post.state), ["failure"]);
  assert.equal(await client.live(), "older");
});

for (const [phase, commands] of [
  ["bookmark", []],
  ["migration", ["d1"]],
  [articles, ["d1", "deploy", "deploy"]],
]) {
  test(`SIGTERM during ${phase} publishes an error only if a write was attempted`, async (t) => {
    const result = deploy(t, { ...running(known), interrupt: phase });
    assert.equal(result.signal, "SIGTERM", result.stderr);
    assert.deepEqual(result.changes.map(([command]) => command), commands);
    const started = phase !== "bookmark";
    const marker = started ? "started=true\n" : "";
    assert.equal(result.outputAtInterrupt, marker);
    assert.equal(result.outputAtFirstWrite, marker);
    assert.equal(result.output, marker);
    const client = production();
    await client.finish(result);
    assert.deepEqual(client.writes.map((post) => post.state), started ? ["error"] : []);
    assert.equal(await client.live(), started ? "older" : sha);
  });
}

test("replaying a completion preserves the live commit unless the same run posts a conflicting status", async (t) => {
  const client = production();
  const completed = deploy(t, running(known));
  assert.equal(completed.status, 0, completed.stderr);
  assert.equal(completed.output, "started=true\n");
  await client.finish(completed);
  assert.deepEqual(client.writes.map((post) => post.state), ["success"]);
  await client.finish(completed);
  assert.equal(client.writes.length, 2);
  assert.deepEqual(client.writes[0], client.writes[1]);
  assert.deepEqual(client.writes[0], {
    owner: "example", repo: "orvyn", sha, state: "success", context: "deploy / production",
    description: "Production deploy completed.", target_url: "https://example.invalid/example/orvyn/actions/runs/1",
  });
  assert.equal(await client.live(), sha);

  // The reader sees the latest status even when the run URL is unchanged.
  await client.finish({ ...completed, status: 1 });
  assert.equal(client.writes.length, 3);
  assert.equal(client.writes[0].target_url, client.writes[1].target_url);
  assert.equal(client.writes[0].state, "failure");
  assert.equal(await client.live(), "older");
});

test("a new deployment of the same commit reports a genuine Worker upload failure", async (t) => {
  const client = production();
  const first = deploy(t, running(known));
  assert.equal(first.status, 0, first.stderr);
  await client.finish(first);
  const failed = deploy(t, { ...first.state, uploadError: articles }, 2);
  assert.equal(failed.status, 1, failed.stderr);
  assert.equal(failed.output, "started=true\n");
  assert.deepEqual(failed.changes.map(([command]) => command), ["d1", "deploy", "deploy"]);
  await client.finish(failed);
  assert.deepEqual(client.writes.map((post) => post.state), ["failure", "success"]);
  assert.equal(client.writes[0].target_url, "https://example.invalid/example/orvyn/actions/runs/2");
  assert.notEqual(client.writes[1].target_url, client.writes[0].target_url);
  assert.equal(await client.live(), "older");
});

const { "workers/tag": tag, "workers/message": message } = known;
for (const [name, state] of Object.entries({
  "from before the stamp": running({ "workers/tag": tag, "workers/message": "https://example.com/run" }),
  "with other lease reports": running({ "workers/tag": tag, "workers/message": "lease-reports=10 https://example.com/run" }),
  "with the stamp elsewhere in its message": running({ "workers/tag": tag, "workers/message": "fix lease-reports=1" }),
  "without a release tag": running({ "workers/message": message }),
  "without annotations": running(undefined),
  "split between versions": running(known, [{ version_id: id, percentage: 90 }, { version_id: "other", percentage: 10 }]),
  "below 100%": running(known, [{ version_id: id, percentage: 90 }]),
  "without versions": running(known, []),
  "with an unreadable status": running(known, null),
})) {
  test(`an Articles deployment ${name} stops the deploy before any change`, (t) => {
    const { status, changes, output, stderr } = deploy(t, state);
    assert.notEqual(status, 0);
    if (state.live[articles] === null) assert.match(stderr, /Authentication error \[code: 10000\]/);
    assert.deepEqual(changes, []);
    assert.equal(output, "");
  });
}

test("the recorded lease reports are the ones that the original object reads", () => {
  const source = readFileSync(join(root, "workers/control/src/download.rs"), "utf8");
  const script = readFileSync(join(__dirname, "deploy-workers.sh"), "utf8");
  const recorded = script.match(/^lease_reports=(\d+)$/m)?.[1];
  assert.equal(recorded === "1", source.includes("request.failure.or(request.refused)"));
});
