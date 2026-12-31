const assert = require("node:assert/strict");
const { execFileSync, spawnSync } = require("node:child_process");
const { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { delimiter, join } = require("node:path");
const test = require("node:test");

const root = join(__dirname, "../..");
const sha = execFileSync("git", ["rev-parse", "HEAD"], { cwd: root, encoding: "utf8" }).trim();
const articles = "workers/control/wrangler.articles.toml";

// Stands in for npm and answers as Wrangler does. `live` holds what each config's Worker runs.
const stub = `#!${process.execPath}
const { appendFileSync, readFileSync, writeFileSync } = require("node:fs");
const { STUB } = process.env;
const args = process.argv.slice(process.argv.indexOf("wrangler") + 1);
const option = (name) => args[args.indexOf(name) + 1];
const state = JSON.parse(readFileSync(STUB + "/state.json", "utf8"));
appendFileSync(STUB + "/calls", JSON.stringify(args) + "\\n");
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
  if (state.bookmarkError) process.exit(1);
  console.log('{"bookmark":"bookmark"}');
} else if (args[0] === "d1" && args[1] === "migrations") {
  appendFileSync(STUB + "/output-at-first-write", readFileSync(process.env.GITHUB_OUTPUT));
  if (state.migrationError) process.exit(1);
} else if (args[0] === "deploy" && !args.includes("--dry-run")) {
  const version = "new-" + option("--config");
  state.live[option("--config")] = [{ version_id: version, percentage: 100 }];
  state.versions[version] = { "workers/tag": option("--tag"), "workers/message": option("--message") };
  writeFileSync(STUB + "/state.json", JSON.stringify(state));
}
`;

/// Runs the deploy script against Workers in this state, and returns how it ended.
function deploy(t, state) {
  const directory = mkdtempSync(join(tmpdir(), "deploy-workers-"));
  t.after(() => rmSync(directory, { recursive: true }));
  writeFileSync(join(directory, "npm"), stub);
  chmodSync(join(directory, "npm"), 0o755);
  writeFileSync(join(directory, "state.json"), JSON.stringify(state));
  const output = join(directory, "github-output");
  const atFirstWrite = join(directory, "output-at-first-write");
  writeFileSync(output, "");
  writeFileSync(atFirstWrite, "");
  const { status, stderr } = spawnSync("bash", [join(__dirname, "deploy-workers.sh"), "production", sha], {
    cwd: root, encoding: "utf8", env: {
      GITHUB_OUTPUT: output, PATH: `${directory}${delimiter}${process.env.PATH}`, HOME: directory, STUB: directory,
      CLOUDFLARE_ACCOUNT_ID: "synthetic", CLOUDFLARE_API_TOKEN: "synthetic",
      R2_S3_ACCESS_KEY_ID: "synthetic", R2_S3_SECRET_ACCESS_KEY: "synthetic",
      WEB_ANALYTICS_SITE_TOKEN: "0".repeat(32), GITHUB_REPOSITORY: "example/orvyn", GITHUB_RUN_ID: "1",
    },
  });
  const calls = readFileSync(join(directory, "calls"), "utf8").trim().split("\n").map((line) => JSON.parse(line));
  const changes = calls.filter((args) => !args.includes("--dry-run") &&
    (args[0] === "deploy" || args.slice(0, 2).join(" ") === "d1 migrations"));
  return {
    status, stderr, changes, output: readFileSync(output, "utf8"),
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

test("a failed bookmark leaves the live commit's deployment status alone", (t) => {
  const result = deploy(t, { ...running(known), bookmarkError: true });
  assert.notEqual(result.status, 0);
  assert.deepEqual(result.changes, []);
  assert.equal(result.output, "");
});

test("a deployment can report failure once it attempts its first remote change", (t) => {
  const result = deploy(t, { ...running(known), migrationError: true });
  assert.notEqual(result.status, 0);
  assert.equal(result.changes.length, 1);
  assert.deepEqual(result.changes[0].slice(0, 3), ["d1", "migrations", "apply"]);
  assert.equal(result.outputAtFirstWrite, "started=true\n");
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
    const { status, changes, output } = deploy(t, state);
    assert.notEqual(status, 0);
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
