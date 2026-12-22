"use strict";

const { execFileSync } = require("node:child_process");
const { readFileSync } = require("node:fs");
const { stripTypeScriptTypes } = require("node:module");

const TEST_FILE = /(^|\/)(tests\/|tests\.rs$|test_support\.rs$)/;

const RULES = [
  {
    name: "discarded await",
    pattern: /let _ =[^;]*?\.await/g,
    paths: /^(crates|workers)\/.*\.rs$/,
    skip: TEST_FILE,
    max: 11,
    fix: "Do not discard a fallible await with `let _ =`: return the error with `?`, or count it with nzb_core::observability::note as Phase::begin_tracked_upload does.",
  },
  {
    name: "Worker source included into a host test",
    pattern: /#\[path = "\.\.\/src\//g,
    paths: /^workers\/[^/]+\/tests\/[^/]+\.rs$/,
    max: 13,
    fix: "Put logic that needs no I/O in crates/* and test it there instead of including Worker source with #[path].",
  },
  {
    name: "short-circuiting join in the pipeline",
    pattern: /\b(try_join_all|try_join|try_for_each_concurrent|try_collect)\b/g,
    paths: /^workers\/control\/src\/pipeline(\.rs|\/)/,
    max: 1,
    fix: "Run every sibling write to its end before returning an error (join, join_all, or drain the stream), so none outlives the step or drops an upload before its ID is journaled. Only read-only probes may short-circuit.",
  },
  {
    name: "unreferenced Control smoke module",
    paths: /^workers\/control\/tests\/[^/]+\.mjs$/,
    max: 0,
    fix: "Link the module from workers/control/tests/workerd.mjs or a helper with a literal path. Keep one-off proofs out of the repository.",
    find(paths, read) {
      const dir = "workers/control/tests/";
      const reference = /["'`](?:\.\/|tests\/|\.\/tests\/)([^/"'`\n]+\.mjs)["'`]/g;
      const relativeUrl = /\bnew\s+URL\s*\(\s*["'`]([^/"'`\n]+\.mjs)["'`]\s*,\s*import\.meta\.url\s*,?\s*\)/g;
      const unused = new Set(paths);
      const pending = [dir + "workerd.mjs"];
      while (pending.length) {
        const path = pending.pop();
        if (!unused.delete(path)) continue;
        // Node's transform parses regex literals and emits the module without comments.
        const source = stripTypeScriptTypes(read(path), { mode: "transform" });
        for (const pattern of [reference, relativeUrl]) {
          for (const [, file] of source.matchAll(pattern)) pending.push(dir + file);
        }
      }
      return [...unused];
    },
  },
  {
    name: "product name",
    pattern: /orvyn/gi,
    paths: /^(crates|workers)\//,
    skip: /(^|\/)wrangler[^/]*\.toml$/,
    max: 0,
    fix: "Read the product name from APP_NAME through nzb_core::AppBranding; deployment identifiers stay in the Wrangler configs.",
  },
];

function git(args) {
  return execFileSync("git", args, { encoding: "utf8", maxBuffer: 256 * 1024 * 1024 });
}

function files(rule, rev) {
  const listed = rev ? git(["ls-tree", "-r", "--name-only", rev]) : git(["ls-files"]);
  return listed.split("\n").filter((path) => rule.paths.test(path) && !(rule.skip && rule.skip.test(path)));
}

function matches(rule, text) {
  return [...text.matchAll(rule.pattern)].map((match) => text.slice(0, match.index).split("\n").length);
}

function find(rule, rev) {
  const paths = files(rule, rev);
  const read = (path) => (rev ? git(["show", `${rev}:${path}`]) : readFileSync(path, "utf8"));
  if (rule.find) return rule.find(paths, read);
  return paths.flatMap((path) => matches(rule, read(path)).map((line) => `${path}:${line}`));
}

function check(rev) {
  const failures = [];
  for (const rule of RULES) {
    const found = find(rule, rev);
    if (found.length > rule.max) {
      failures.push(`${rule.name}: ${found.length} found, at most ${rule.max} allowed. ${rule.fix}\n  ${found.join("\n  ")}`);
    } else if (found.length < rule.max) {
      failures.push(`${rule.name}: ${found.length} found. Lower its max in .github/scripts/check-patterns.cjs to ${found.length} so it cannot grow back.`);
    }
  }
  return failures;
}

if (require.main === module) {
  const revFlag = process.argv.indexOf("--rev");
  const rev = revFlag === -1 ? undefined : process.argv[revFlag + 1];
  if (process.argv.includes("--count")) {
    for (const rule of RULES) console.log(`${rule.name}: ${find(rule, rev).length}`);
  } else {
    const failures = check(rev);
    for (const failure of failures) console.error(failure);
    process.exitCode = failures.length ? 1 : 0;
  }
}

module.exports = { RULES, matches };
