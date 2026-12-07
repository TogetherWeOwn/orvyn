#!/usr/bin/env node
// Derives release names from git tags, so no pull request or manifest holds "the next version".
//   resolve-release.cjs version  --channel nightly|preview --date YYYYMMDD --run-number N --sha SHA
//   resolve-release.cjs stable   --version X [--from-tag]
//   resolve-release.cjs previous --channel stable|nightly|preview --current-tag TAG
// Add --github-output to append the values to $GITHUB_OUTPUT instead of printing them.
const { execFileSync } = require("node:child_process");
const fs = require("node:fs");

// Tags look like `<TAG_PREFIX>v<version>`. The prefix is empty for a single-product repository and
// names the package in a monorepo (for example `core-api-`), so each package has its own train.
const TAG_PREFIX = "";
const PRODUCT_NAME = "Orvyn";
// How a version is written. Keep whatever the repository's existing tags use.
//   semver    stable vX.Y.Z (newest stable plus one patch), nightly vX.Y.Z-nightly.YYYYMMDD.RUN,
//             preview vX.Y.Z-preview.YYYYMMDD.RUN
//   calver    stable vYYYY.MMDD.N (N counts that day's stable releases from 0), nightly
//             vYYYY.MMDD.N-nightly.RUN, preview vYYYY.MMDD.N-preview.YYYYMMDD.RUN
const VERSION_SCHEME = "semver";
// How the version is written into package files. `semver` keeps the tag's version, except that a
// calver month below 10 drops its leading zero there (2026.0105.0 becomes 2026.105.0), because
// semver forbids leading zeros. `pep440` writes the nightly as X.Y.Z.devNNNN, because PyPI rejects
// `-nightly.` and the number must be an integer.
const VERSION_STYLE = "semver";

const escapeRegExp = (text) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
const PREFIX = escapeRegExp(TAG_PREFIX);
const CORE = VERSION_SCHEME === "calver-yyyy.mmdd.n" ? "(\\d{4})\\.(\\d{4})\\.(\\d+)" : "(\\d+)\\.(\\d+)\\.(\\d+)";
const STABLE_TAG = new RegExp(`^${PREFIX}v${CORE}$`);
// The numbers after the version core that order builds of one channel.
const PRERELEASE_TAG = (channel) =>
  VERSION_SCHEME === "calver-yyyy.mmdd.n" && channel === "nightly"
    ? new RegExp(`^${PREFIX}v${CORE}-nightly\\.(\\d+)$`)
    : new RegExp(`^${PREFIX}v${CORE}-${escapeRegExp(channel)}\\.(\\d{8})\\.(\\d+)$`);

const LABELS = {
  nightly: "Nightly",
  preview: "Preview (maintainer test build, do not install)",
};

const compareNumbers = (left, right) => {
  for (let index = 0; index < Math.max(left.length, right.length); index++) {
    if ((left[index] ?? 0) !== (right[index] ?? 0)) return (left[index] ?? 0) - (right[index] ?? 0);
  }
  return 0;
};

const stableVersions = (tags) =>
  tags
    .map((tag) => STABLE_TAG.exec(tag))
    .filter(Boolean)
    .map((match) => match.slice(1, 4).map(Number))
    .sort(compareNumbers);

// The next stable version for a build made on `date` (YYYYMMDD). semver: the newest stable tag
// plus one patch, or 0.0.1. calver: that day's next free counter.
function resolveBaseVersion(tags, date) {
  if (VERSION_SCHEME === "calver-yyyy.mmdd.n") {
    if (!/^\d{8}$/.test(date ?? "")) throw new Error("calver needs the build date as YYYYMMDD.");
    const [year, monthDay] = [date.slice(0, 4), date.slice(4)];
    const taken = stableVersions(tags).filter(([y, md]) => y === Number(year) && md === Number(monthDay));
    const next = taken.length ? taken.at(-1)[2] + 1 : 0;
    return `${year}.${monthDay}.${next}`;
  }
  const [major, minor, patch] = stableVersions(tags).at(-1) ?? [0, 0, 0];
  return `${major}.${minor}.${patch + 1}`;
}

// semver forbids leading zeros, so package files get 2026.105.0 for the tag v2026.0105.0.
const packageCore = (version) =>
  version.replace(/^(\d+)\.(\d+)\.(\d+)/, (_, a, b, c) => `${Number(a)}.${Number(b)}.${Number(c)}`);

function resolveReleaseMetadata({ baseVersion, channel, date, runNumber, sha }) {
  const shortSha = sha.slice(0, 12);
  const version =
    VERSION_SCHEME === "calver-yyyy.mmdd.n" && channel === "nightly"
      ? `${baseVersion}-nightly.${runNumber}`
      : `${baseVersion}-${channel}.${date}.${runNumber}`;
  const packageVersion =
    VERSION_STYLE === "pep440"
      ? `${packageCore(baseVersion)}.dev${VERSION_SCHEME === "calver-yyyy.mmdd.n" ? runNumber : `${date}${String(runNumber).padStart(4, "0")}`}`
      : packageCore(version);
  return {
    base_version: baseVersion,
    version,
    package_version: packageVersion,
    tag: `${TAG_PREFIX}v${version}`,
    name: `${PRODUCT_NAME} ${LABELS[channel]} ${version} (${shortSha})`,
    short_sha: shortSha,
  };
}

// A stable release. From a pushed tag (a hotfix, or a maintainer's manual release) the tag is the
// version. Otherwise `version` is what the latest nightly previewed: semver ships it as is; calver
// keeps its day and takes that day's next free counter, so a second stable that day bumps N.
function resolveStableMetadata(tags, { version, fromTag }) {
  const raw = version.replace(/^v/, "");
  if (!/^[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$/.test(raw)) {
    throw new Error(`Invalid release version: ${version}`);
  }
  let resolved = raw;
  if (VERSION_SCHEME === "calver-yyyy.mmdd.n" && !fromTag) {
    const day = /^(\d{4})\.(\d{4})\.\d+$/.exec(raw);
    if (!day) throw new Error(`Not a calver version (YYYY.MMDD.N): ${version}`);
    resolved = resolveBaseVersion(tags, `${day[1]}${day[2]}`);
  }
  const plain = /^[0-9]+\.[0-9]+\.[0-9]+$/.test(resolved);
  return {
    version: resolved,
    package_version: packageCore(resolved),
    tag: `${TAG_PREFIX}v${resolved}`,
    name: `${PRODUCT_NAME} v${resolved}`,
    is_prerelease: String(!plain),
    make_latest: String(plain),
  };
}

// The tag release notes diff against: the last stable for stable, the last build of the same
// channel otherwise.
function resolvePreviousTag(tags, channel, currentTag) {
  const candidates = tags.filter((tag) => tag !== currentTag);
  if (channel === "stable") {
    const stable = candidates
      .map((tag) => [tag, STABLE_TAG.exec(tag)])
      .filter(([, match]) => match)
      .map(([tag, match]) => [tag, match.slice(1, 4).map(Number)])
      .sort(([, left], [, right]) => compareNumbers(left, right));
    const current = STABLE_TAG.exec(currentTag)?.slice(1, 4).map(Number);
    const older = current
      ? stable.filter(([, parts]) => compareNumbers(parts, current) < 0)
      : stable;
    return older.at(-1)?.[0] ?? "";
  }
  const pattern = PRERELEASE_TAG(channel);
  // semver builds sort by date and run; calver nightlies by day and run (the counter can move
  // within a day when a stable release takes it).
  const order = (parts) =>
    VERSION_SCHEME === "calver-yyyy.mmdd.n" && channel === "nightly"
      ? [parts[0], parts[1], parts[3]]
      : parts.slice(3);
  const builds = candidates
    .map((tag) => [tag, pattern.exec(tag)])
    .filter(([, match]) => match)
    .map(([tag, match]) => [tag, match.slice(1).map(Number)])
    .sort(([, left], [, right]) => compareNumbers(order(left), order(right)));
  return builds.at(-1)?.[0] ?? "";
}

function listTags() {
  return execFileSync("git", ["tag", "--list"], { encoding: "utf8" }).split("\n").filter(Boolean);
}

function parseArgs(argv) {
  const [command, ...rest] = argv;
  const flags = {};
  for (let index = 0; index < rest.length; index++) {
    const key = rest[index].replace(/^--/, "");
    if (key === "github-output" || key === "from-tag") flags[key] = true;
    else flags[key] = rest[++index];
  }
  return { command, flags };
}

function emit(entries, githubOutput) {
  const text = Object.entries(entries)
    .map(([key, value]) => `${key}=${value}\n`)
    .join("");
  if (githubOutput) fs.appendFileSync(process.env.GITHUB_OUTPUT, text);
  else process.stdout.write(text);
}

function main(argv) {
  const { command, flags } = parseArgs(argv);
  const githubOutput = Boolean(flags["github-output"]);
  if (command === "version") {
    const channel = flags.channel ?? "nightly";
    if (!(channel in LABELS)) throw new Error(`Unsupported prerelease channel: ${channel}`);
    if (!/^\d{8}$/.test(flags.date ?? "")) throw new Error("--date must be YYYYMMDD.");
    if (!/^[1-9]\d*$/.test(flags["run-number"] ?? "")) throw new Error("--run-number must be >= 1.");
    if (!/^[0-9a-f]{7,40}$/i.test(flags.sha ?? "")) throw new Error("--sha must be a commit sha.");
    emit(
      resolveReleaseMetadata({
        baseVersion: resolveBaseVersion(listTags(), flags.date),
        channel,
        date: flags.date,
        runNumber: Number(flags["run-number"]),
        sha: flags.sha,
      }),
      githubOutput,
    );
  } else if (command === "stable") {
    emit(
      resolveStableMetadata(listTags(), { version: flags.version ?? "", fromTag: Boolean(flags["from-tag"]) }),
      githubOutput,
    );
  } else if (command === "previous") {
    const channel = flags.channel ?? "stable";
    if (channel !== "stable" && !(channel in LABELS))
      throw new Error(`Unsupported release channel: ${channel}`);
    emit(
      { previous_tag: resolvePreviousTag(listTags(), channel, flags["current-tag"] ?? "") },
      githubOutput,
    );
  } else {
    throw new Error("Usage: resolve-release.cjs version|stable|previous [flags]");
  }
}

if (require.main === module) main(process.argv.slice(2));

module.exports = {
  VERSION_SCHEME,
  resolveBaseVersion,
  resolvePreviousTag,
  resolveReleaseMetadata,
  resolveStableMetadata,
};
