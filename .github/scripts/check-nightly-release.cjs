// Nightly tags look like `<TAG_PREFIX>vX.Y.Z-nightly.YYYYMMDD.RUN` (semver) or
// `<TAG_PREFIX>vYYYY.MMDD.N-nightly.RUN` (calver); either way the part before `-nightly.` is the
// version the nightly previews. The prefix is empty for a single-product repository and names the
// package in a monorepo (for example `core-api-`).
const TAG_PREFIX = "";
const MINIMUM_RELEASE_GAP_HOURS = 20;
const MINIMUM_RELEASE_GAP_MS = MINIMUM_RELEASE_GAP_HOURS * 60 * 60 * 1000;
const escapeRegExp = (text) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
const NIGHTLY_TAG = new RegExp(
  `^${escapeRegExp(TAG_PREFIX)}v(\\d+\\.\\d+\\.\\d+)-nightly\\.`,
);

function repositoryDefaultBranch(context) {
  const branch = context.payload.repository?.default_branch;
  if (!branch) {
    throw new Error("GitHub did not provide the repository default branch.");
  }
  return branch;
}

async function assertCommitOnDefaultBranch({ github, context, sha }) {
  const defaultBranch = repositoryDefaultBranch(context);
  const { data: comparison } = await github.rest.repos.compareCommitsWithBasehead({
    ...context.repo,
    basehead: `${sha}...${defaultBranch}`,
    per_page: 1,
  });
  if (comparison.status !== "ahead" && comparison.status !== "identical") {
    throw new Error(
      `Release commit ${sha} is not contained in ${defaultBranch} (${comparison.status}).`,
    );
  }
}

async function assertReleaseSource({ github, context, releaseChannel }) {
  if (releaseChannel === "preview") return;
  if (releaseChannel !== "stable" && releaseChannel !== "nightly") {
    throw new Error(`Unsupported release channel: ${releaseChannel}`);
  }

  const defaultBranch = repositoryDefaultBranch(context);
  if (context.eventName === "workflow_dispatch" && context.ref !== `refs/heads/${defaultBranch}`) {
    throw new Error(
      `${releaseChannel} releases must be dispatched from ${defaultBranch}; selected ${context.ref}. Use the preview channel for branch builds.`,
    );
  }

  await assertCommitOnDefaultBranch({ github, context, sha: context.sha });
}

const isNightlyTag = (tag) => NIGHTLY_TAG.test(tag);

// Only the three fields the gate reads. The REST list also returns every asset,
// which made a full scan tens of megabytes.
const RELEASES_QUERY = `
  query ($owner: String!, $repo: String!, $cursor: String) {
    repository(owner: $owner, name: $repo) {
      releases(first: 100, after: $cursor, orderBy: { field: CREATED_AT, direction: DESC }) {
        pageInfo { hasNextPage endCursor }
        nodes { tagName isDraft publishedAt }
      }
    }
  }
`;

// Returns the nightly with the newest publishedAt. Release order follows the
// tagged commit date, not publication, so every page is read unless `isSettled`
// says the newest nightly seen so far already decides the caller's answer.
async function findLatestNightly({ github, context, isSettled = () => false }) {
  let latest;
  let cursor = null;
  do {
    const { repository } = await github.graphql(RELEASES_QUERY, { ...context.repo, cursor });
    const { nodes, pageInfo } = repository.releases;
    for (const release of nodes) {
      if (release.isDraft || !release.publishedAt || !isNightlyTag(release.tagName)) continue;
      if (!latest || Date.parse(release.publishedAt) > Date.parse(latest.publishedAt)) {
        latest = release;
      }
    }
    if (latest && isSettled(latest)) return latest;
    cursor = pageInfo.hasNextPage ? pageInfo.endCursor : null;
  } while (cursor);
  return latest;
}

// The status deploy-production.yml posts on every commit it deploys.
const LIVE_STATUS_CONTEXT = "deploy / production";
const LIVE_SEARCH_DEPTH = 30;

// The live commit is the newest default-branch commit whose latest `deploy / production`
// status succeeded. A newer commit whose deploy failed or is still running is not live yet.
async function resolveLiveCommit({ github, context, core }) {
  const { data: commits } = await github.rest.repos.listCommits({
    ...context.repo,
    sha: repositoryDefaultBranch(context),
    per_page: LIVE_SEARCH_DEPTH,
  });
  for (const { sha } of commits) {
    const { data: statuses } = await github.rest.repos.listCommitStatusesForRef({
      ...context.repo,
      ref: sha,
      per_page: 100,
    });
    // Newest first, so the first match is the commit's latest deploy result.
    const deploy = statuses.find((status) => status.context === LIVE_STATUS_CONTEXT);
    if (deploy?.state === "success") {
      core.info(`Production is live on ${sha}.`);
      return sha;
    }
  }
  throw new Error(
    `None of the last ${LIVE_SEARCH_DEPTH} commits on the default branch has a successful "${LIVE_STATUS_CONTEXT}" status.`,
  );
}

async function shouldReleaseNightly({ github, context, core, sha = context.sha, now = Date.now() }) {
  const isInGap = (release) => now - Date.parse(release.publishedAt) < MINIMUM_RELEASE_GAP_MS;
  // Any nightly inside the gap means the newest one is too, so stop reading.
  const lastNightly = await findLatestNightly({ github, context, isSettled: isInGap });

  if (!lastNightly) {
    core.info("No published nightly found. Proceeding with release.");
    return true;
  }

  const tag = lastNightly.tagName;
  if (isInGap(lastNightly)) {
    core.info(`Nightly ${tag} was published less than ${MINIMUM_RELEASE_GAP_HOURS} hours ago. Skipping.`);
    return false;
  }

  const { data: comparison } = await github.rest.repos.compareCommitsWithBasehead({
    ...context.repo,
    basehead: `${tag}...${sha}`,
    per_page: 1,
  });
  if (comparison.status !== "ahead") {
    core.info(`Candidate commit is ${comparison.status} relative to ${tag}. Skipping.`);
    return false;
  }

  core.info(`New commits since ${tag}, and the ${MINIMUM_RELEASE_GAP_HOURS}-hour gap has passed.`);
  return true;
}

async function resolveLatestNightlyCommit({ github, context, core }) {
  const lastNightly = await findLatestNightly({ github, context });
  if (!lastNightly) {
    throw new Error("No published nightly found. Stable releases build the latest nightly commit.");
  }

  const tag = lastNightly.tagName;
  const { data: commit } = await github.rest.repos.getCommit({ ...context.repo, ref: tag });
  const version = NIGHTLY_TAG.exec(tag)?.[1];
  if (!version) {
    throw new Error(`Cannot derive a stable version from nightly tag ${tag}.`);
  }

  core.info(`Latest nightly ${tag} shipped ${commit.sha} as a preview of ${version}.`);
  return { tag, sha: commit.sha, version };
}

module.exports = {
  MINIMUM_RELEASE_GAP_HOURS,
  TAG_PREFIX,
  assertCommitOnDefaultBranch,
  assertReleaseSource,
  isNightlyTag,
  resolveLiveCommit,
  shouldReleaseNightly,
  resolveLatestNightlyCommit,
};
