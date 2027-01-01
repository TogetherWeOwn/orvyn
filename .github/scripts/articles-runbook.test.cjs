const assert = require("node:assert/strict");
const { execFileSync, spawnSync } = require("node:child_process");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const test = require("node:test");

const root = join(__dirname, "../..");
const runbook = readFileSync(join(root, "docs/operations/03_release.md"), "utf8");
const sha = execFileSync("git", ["rev-parse", "HEAD"], { cwd: root, encoding: "utf8" }).trim();
const version = /### Checking an Articles target\n[\s\S]*?```(?:ba)?sh\n([\s\S]*?)\n```/.exec(runbook)[1];

function check(target, mark = "lease-reports=1 fixture", wranglerStatus = 0) {
  const command = version.replace("version='<version>'", `version='${target}-version'`)
    .replace("env=''", target === "production" ? "env=''" : `env='${target}'`);

  // The production and staging Workers have different version IDs.
  const wrangler = `
    wrangler() {
      printf 'Wrangler arguments: %s\\n' "$*" >&2
      case "$*" in
        'versions view production-version -c workers/control/wrangler.articles.toml --json' | \\
        'versions view staging-version -c workers/control/wrangler.articles.toml --env=staging --json')
          printf '%s\\n' "$ARTICLES_VERSION"
          return "$WRANGLER_STATUS"
          ;;
        *) return 1 ;;
      esac
    }
  `;

  return spawnSync("bash", ["-c", wrangler + command], {
    cwd: root,
    encoding: "utf8",
    env: {
      PATH: process.env.PATH,
      ARTICLES_VERSION: JSON.stringify({ annotations: { "workers/tag": sha, "workers/message": mark } }),
      WRANGLER_STATUS: String(wranglerStatus),
    },
  });
}

for (const target of ["production", "staging"]) {
  test(`the runbook checks the Articles version in ${target}`, () => {
    const result = check(target);
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, `commit ${sha}\nlease_reports=1\n`);
  });
}

test("the runbook rejects an unmarked staging version", () => {
  const result = check("staging", "fixture without the lease-reports mark");
  assert.match(result.stderr, /--env=staging/);
  assert.equal(result.status, 4, "jq found no matching lease-reports mark");
  assert.equal(result.stdout, "");
});

test("the runbook rejects a failed Wrangler lookup even if it printed a mark", () => {
  const result = check("production", "lease-reports=1 fixture", 1);
  assert.equal(result.status, 1);
  assert.equal(result.stdout, "");
});
