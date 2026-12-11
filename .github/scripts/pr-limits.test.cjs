const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const { mock, test } = require("node:test");
const { decide, enforceOpenLimit, parseExemptions, sweep } = require("./pr-limits.cjs");

process.chdir(join(__dirname, "..", ".."));

const HOUR_MS = 60 * 60 * 1000;
const ago = (hours) => new Date(Date.now() - hours * HOUR_MS).toISOString();
const repo = { owner: "owner", repo: "repo" };
const core = { info() {}, notice() {}, warning() {} };

function listed(number, labels, { mergeable = "CONFLICTING", updated = 1, labeled = {} } = {}) {
  return {
    number,
    mergeable,
    baseRefName: "main",
    updatedAt: ago(updated),
    author: { login: "outsider" },
    labels: { nodes: labels.map((name) => ({ name })) },
    timelineItems: {
      nodes: Object.entries(labeled).map(([name, hours]) => ({ createdAt: ago(hours), label: { name } })),
    },
  };
}

function fakeGithub({ prs = [], fresh = {}, search = [], permission, createComment } = {}) {
  const write = () => mock.fn(async () => ({}));
  return {
    graphql: mock.fn(async (_query, variables) => {
      if ("q" in variables) return { search: { nodes: search.map((number) => ({ number })) } };
      if ("number" in variables) {
        const pr = prs.find((candidate) => candidate.number === variables.number);
        return { repository: { pullRequest: { ...pr, state: "OPEN", ...fresh } } };
      }
      return { repository: { pullRequests: { pageInfo: { hasNextPage: false }, nodes: prs } } };
    }),
    rest: {
      issues: { createComment: mock.fn(createComment ?? (async () => ({}))), addLabels: write(), removeLabel: write() },
      pulls: { update: write() },
      repos: {
        getCollaboratorPermissionLevel: mock.fn(permission ?? (async () => ({ data: { permission: "read" } }))),
      },
    },
  };
}

const writes = ({ rest }) =>
  [rest.issues.createComment, rest.issues.addLabels, rest.issues.removeLabel, rest.pulls.update]
    .map((fn) => fn.mock.callCount())
    .reduce((a, b) => a + b);

async function runSweep(t, github, dryRun = false) {
  t.mock.timers.reset();
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const run = sweep({ github, context: { repo }, core, dryRun });
  let settled = false;
  run.then(
    () => (settled = true),
    () => (settled = true),
  );
  while (!settled) {
    await new Promise(setImmediate);
    t.mock.timers.runAll();
  }
  return run;
}

function opened(number, { action = "opened", sender = "outsider" } = {}) {
  return {
    repo,
    payload: {
      action,
      sender: { login: sender },
      pull_request: { number, user: { login: "outsider", type: "User" }, labels: [] },
    },
  };
}

const failing = (status) => async () => {
  throw Object.assign(new Error(`HTTP ${status}`), { status });
};

test("the exemption list fails closed when it is empty or malformed", () => {
  assert.throws(() => parseExemptions("# only a comment\n"), /no entries/);
  assert.throws(() => parseExemptions("github:owner\nnot a login\n"), /malformed/);
});

test("activity after the triage notice clears it instead of closing", () => {
  const pr = listed(1, ["triage:closing"], { updated: 1, labeled: { "triage:closing": 80 } });
  assert.equal(decide(pr, new Set(), Date.now()), "clear-notice");
});

test("the sweep closes nothing while mergeability is unknown or once the PR is no longer open", async (t) => {
  const idle = { updated: 200 };
  for (const [prs, fresh] of [
    [[listed(1, ["vouch:unvouched", "needs-rebase"], { ...idle, mergeable: "UNKNOWN" })], {}],
    [[listed(1, ["vouch:unvouched", "needs-rebase"], idle)], { mergeable: "UNKNOWN" }],
    [[listed(1, ["vouch:unvouched", "needs-rebase"], idle)], { state: "MERGED" }],
  ]) {
    const github = fakeGithub({ prs, fresh });
    await runSweep(t, github);
    assert.equal(github.rest.pulls.update.mock.callCount(), 0);
  }
});

test("a failed rebase request is sent once and starts no clock", async (t) => {
  const github = fakeGithub({ prs: [listed(1, ["vouch:unvouched"])], createComment: failing(502) });
  await assert.rejects(runSweep(t, github), /HTTP 502/);
  assert.equal(github.rest.issues.createComment.mock.callCount(), 1);
  assert.equal(github.rest.issues.addLabels.mock.callCount(), 0);
});

test("closing after the triage notice removes the notice label", async (t) => {
  const github = fakeGithub({
    prs: [listed(1, ["triage:closing"], { updated: 80, labeled: { "triage:closing": 80 } })],
  });
  await runSweep(t, github);
  assert.equal(github.rest.pulls.update.mock.callCount(), 1);
  assert.deepEqual(
    github.rest.issues.removeLabel.mock.calls.map((call) => call.arguments[0].name),
    ["triage:closing"],
  );
});

test("pr-limits.yml runs dry unless PR_LIMITS_ENFORCE is true", () => {
  const steps = readFileSync(".github/workflows/pr-limits.yml", "utf8")
    .split(/^ {6}- /m)
    .filter((step) => step.includes("pr-limits.cjs"));
  assert.ok(steps.length > 0);
  for (const step of steps) {
    assert.match(step, /DRY_RUN: \$\{\{ vars\.PR_LIMITS_ENFORCE != 'true'/);
    assert.match(step, /dryRun: process\.env\.DRY_RUN === "true"/);
  }
});

test("a dry run labels, comments on and closes nothing", async (t) => {
  const github = fakeGithub({
    prs: [
      listed(1, ["vouch:unvouched"]),
      listed(2, ["needs-rebase"], { mergeable: "MERGEABLE" }),
      listed(3, ["vouch:unvouched", "needs-rebase"], { updated: 200 }),
      listed(4, ["triage:closing"], { updated: 1, labeled: { "triage:closing": 80 } }),
      listed(5, ["triage:closing"], { updated: 80, labeled: { "triage:closing": 80 } }),
    ],
    search: [1, 2, 3],
  });
  const count = await runSweep(t, github, true);
  assert.deepEqual(Object.keys(count).sort(), [
    "clear-notice",
    "clear-rebase",
    "close-conflict",
    "close-notice",
    "request-rebase",
  ]);
  await enforceOpenLimit({ github, context: opened(10), core, dryRun: true });
  assert.equal(writes(github), 0);
});

test("a failed trust lookup closes nothing", async () => {
  const github = fakeGithub({ search: [1, 2, 3], permission: failing(500) });
  await assert.rejects(enforceOpenLimit({ github, context: opened(10), core, dryRun: false }), /HTTP 500/);
  assert.equal(github.rest.pulls.update.mock.callCount(), 0);
});

test("a reopen by someone other than the author overrides the open PR limit", async () => {
  for (const [sender, closes] of [
    ["maintainer", 0],
    ["outsider", 1],
  ]) {
    const github = fakeGithub({ search: [1, 2, 3, 10] });
    await enforceOpenLimit({ github, context: opened(10, { action: "reopened", sender }), core, dryRun: false });
    assert.equal(github.rest.pulls.update.mock.callCount(), closes, sender);
  }
});

test("a new PR counts only the author's older open PRs", async () => {
  for (const [number, closes] of [
    [13, 0],
    [14, 1],
  ]) {
    const github = fakeGithub({ search: [10, 11, 13, 14] });
    await enforceOpenLimit({ github, context: opened(number), core, dryRun: false });
    assert.equal(github.rest.pulls.update.mock.callCount(), closes, `#${number}`);
  }
});
