const assert = require("node:assert/strict");
const test = require("node:test");
const {
  MINIMUM_RELEASE_GAP_HOURS,
  TAG_PREFIX,
  assertCommitOnDefaultBranch,
  assertReleaseSource,
  isNightlyTag,
  resolveLatestNightlyCommit,
  resolveLiveCommit,
  shouldReleaseNightly,
} = require("./check-nightly-release.cjs");

const now = Date.parse("2026-09-05T12:00:00Z");
const hour = 60 * 60 * 1000;
const nightlyTag = (run) => `${TAG_PREFIX}v1.0.1-nightly.20260905.${run}`;
const nightly = (hoursAgo, overrides = {}) => ({
  tagName: nightlyTag(123),
  isDraft: false,
  publishedAt: new Date(now - hoursAgo * hour).toISOString(),
  ...overrides,
});

function releaseSourceFixture({
  comparisonStatus = "ahead",
  eventName = "workflow_dispatch",
  ref = "refs/heads/main",
  sha = "candidate",
} = {}) {
  const calls = [];
  return {
    calls,
    options: {
      context: {
        eventName,
        payload: { repository: { default_branch: "main" } },
        ref,
        repo: { owner: "example", repo: "app" },
        sha,
      },
      github: {
        rest: {
          repos: {
            async compareCommitsWithBasehead(params) {
              calls.push(params);
              return { data: { status: comparisonStatus } };
            },
          },
        },
      },
    },
  };
}

for (const releaseChannel of ["stable", "nightly"]) {
  test(`rejects a manual ${releaseChannel} release from a feature branch`, async () => {
    const { options, calls } = releaseSourceFixture({ ref: "refs/heads/feature" });
    await assert.rejects(
      assertReleaseSource({ ...options, releaseChannel }),
      new RegExp(`${releaseChannel} releases must be dispatched from main`),
    );
    assert.equal(calls.length, 0);
  });
}

for (const comparisonStatus of ["behind", "diverged"]) {
  test(`rejects a release commit that is ${comparisonStatus} from the default branch`, async () => {
    const { options } = releaseSourceFixture({ comparisonStatus, eventName: "push" });
    await assert.rejects(
      assertCommitOnDefaultBranch({ ...options, sha: "release-commit" }),
      new RegExp(`not contained in main \\(${comparisonStatus}\\)`),
    );
  });
}

function fixture({ releases = [nightly(MINIMUM_RELEASE_GAP_HOURS + 1)], pages = [releases], comparisonStatus = "ahead" } = {}) {
  const calls = [];
  const cursors = [];
  return {
    calls,
    cursors,
    options: {
      now,
      context: { repo: { owner: "example", repo: "app" }, sha: "new" },
      core: { info() {} },
      github: {
        rest: {
          repos: {
            async compareCommitsWithBasehead(params) {
              calls.push(params);
              return { data: { status: comparisonStatus } };
            },
          },
        },
        async graphql(_query, { owner, repo, cursor }) {
          assert.deepEqual({ owner, repo }, { owner: "example", repo: "app" });
          cursors.push(cursor);
          const index = cursor === null ? 0 : Number(cursor);
          const hasNextPage = index + 1 < pages.length;
          return {
            repository: {
              releases: {
                nodes: pages[index],
                pageInfo: { hasNextPage, endCursor: hasNextPage ? String(index + 1) : null },
              },
            },
          };
        },
      },
    },
  };
}

test("uses publication time, not release order or the tagged commit date", async () => {
  const gap = MINIMUM_RELEASE_GAP_HOURS;
  const { options } = fixture({
    releases: [
      nightly(gap + 4),
      nightly(gap - 1),
      nightly(gap + 14, { tagName: "other-v0.9.0-nightly.20260101.1" }),
    ],
  });
  assert.equal(await shouldReleaseNightly(options), false);
});

test("compares against the newest nightly across pages once the gap has passed", async () => {
  const { options, calls } = fixture({
    pages: [
      [nightly(MINIMUM_RELEASE_GAP_HOURS + 4, { tagName: nightlyTag(100) })],
      [nightly(MINIMUM_RELEASE_GAP_HOURS + 2)],
    ],
  });
  assert.equal(await shouldReleaseNightly(options), true);
  assert.deepEqual(
    calls.map((call) => call.basehead),
    [`${nightlyTag(123)}...new`],
  );
});

for (const status of ["behind", "diverged"]) {
  test(`skips a candidate commit that is ${status} relative to the last nightly`, async () => {
    const { options } = fixture({ comparisonStatus: status });
    assert.equal(await shouldReleaseNightly(options), false);
  });
}

function nightlyCommitFixture({ releases, pages, commitSha = "abc123" }) {
  const refs = [];
  const { options } = fixture({ releases, pages });
  options.github.rest.repos.getCommit = async ({ ref }) => {
    refs.push(ref);
    return { data: { sha: commitSha } };
  };
  return { options, refs };
}

test("stable releases resolve the commit of the newest published nightly", async () => {
  const { options, refs } = nightlyCommitFixture({
    releases: [
      nightly(10, { tagName: nightlyTag(100) }),
      nightly(1, { tagName: nightlyTag(123) }),
      nightly(0, { tagName: `${TAG_PREFIX}v1.0.0` }),
      nightly(0, { isDraft: true, tagName: nightlyTag(999) }),
    ],
    commitSha: "deadbeef",
  });
  assert.deepEqual(await resolveLatestNightlyCommit(options), {
    tag: nightlyTag(123),
    sha: "deadbeef",
    version: "1.0.1",
  });
  assert.deepEqual(refs, [nightlyTag(123)]);
});

test("a calver nightly previews its own day and counter", async () => {
  const calverTag = `${TAG_PREFIX}v2026.1205.0-nightly.42`;
  const { options } = nightlyCommitFixture({
    releases: [nightly(1, { tagName: calverTag })],
    commitSha: "deadbeef",
  });
  assert.equal(isNightlyTag(calverTag), true);
  assert.equal(isNightlyTag(`${TAG_PREFIX}v2026.1205.0`), false);
  assert.deepEqual(await resolveLatestNightlyCommit(options), {
    tag: calverTag,
    sha: "deadbeef",
    version: "2026.1205.0",
  });
});

function liveFixture(statusesBySha, shas = Object.keys(statusesBySha)) {
  return {
    context: { payload: { repository: { default_branch: "main" } }, repo: { owner: "example", repo: "app" } },
    core: { info() {} },
    github: {
      rest: {
        repos: {
          async listCommits({ per_page }) {
            return { data: shas.slice(0, per_page).map((sha) => ({ sha })) };
          },
          async listCommitStatusesForRef({ ref }) {
            return { data: (statusesBySha[ref] ?? []).map(([context, state]) => ({ context, state })) };
          },
        },
      },
    },
  };
}

test("the live commit is the newest one whose production deploy succeeded", async () => {
  const options = liveFixture({
    newest: [["deploy / production", "pending"]],
    failed: [["deploy / production", "failure"], ["ci", "success"]],
    live: [["deploy / production", "success"]],
    older: [["deploy / production", "success"]],
  });
  assert.equal(await resolveLiveCommit(options), "live");
});

test("a commit whose latest production deploy status is a failure is not live", async () => {
  const options = liveFixture({
    redeployed: [["deploy / production", "failure"], ["deploy / production", "success"]],
    earlier: [["deploy / production", "success"]],
  });
  assert.equal(await resolveLiveCommit(options), "earlier");
});

test("the live commit is found behind a run of merges that deployed nothing", async () => {
  const statuses = Object.fromEntries(Array.from({ length: 99 }, (_, n) => [`tests-only-${n}`, []]));
  const options = liveFixture({ ...statuses, live: [["deploy / production", "success"]] });
  assert.equal(await resolveLiveCommit(options), "live");
});

test("no deployed commit among the recent ones is an error", async () => {
  const options = liveFixture({ a: [["ci", "success"]], b: [] });
  await assert.rejects(resolveLiveCommit(options), /successful "deploy \/ production" status/);
});
