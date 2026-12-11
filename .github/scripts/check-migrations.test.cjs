const assert = require("node:assert/strict");
const { execFileSync, spawnSync } = require("node:child_process");
const { mkdirSync, mkdtempSync, rmSync, writeFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const { dirname, join } = require("node:path");
const test = require("node:test");
const { findViolations } = require("./check-migrations.cjs");

const used = new Set(["legacy_note", "old_jobs", "jobs"]);
const check = (sql) => findViolations(sql, (name) => used.has(name.toLowerCase()));

test("adding tables, nullable columns, defaulted NOT NULL columns and indexes is safe", () => {
  assert.deepEqual(
    check(`
      -- expand step
      CREATE TABLE audit (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
      ALTER TABLE jobs ADD COLUMN note TEXT;
      ALTER TABLE jobs ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
      CREATE INDEX jobs_note ON jobs (note);
      DROP INDEX jobs_old_index;
    `),
    [],
  );
});

test("dropping or renaming a column the live code still uses fails", () => {
  assert.equal(check("ALTER TABLE jobs DROP COLUMN legacy_note;").length, 1);
  assert.equal(check("ALTER TABLE jobs RENAME COLUMN legacy_note TO note;").length, 1);
});

test("dropping or renaming a table the live code still uses fails", () => {
  assert.equal(check("DROP TABLE old_jobs;").length, 1);
  assert.equal(check("DROP TABLE IF EXISTS `old_jobs`;").length, 1);
  assert.equal(check("ALTER TABLE jobs RENAME TO jobs_v2;").length, 1);
});

test("the contract step passes once the live code no longer uses the name", () => {
  assert.deepEqual(check("ALTER TABLE jobs DROP COLUMN retired_flag; DROP TABLE retired_jobs;"), []);
});

test("a scratch table made and dropped in the same file is safe", () => {
  assert.deepEqual(check("CREATE TABLE old_jobs (id INTEGER); INSERT INTO old_jobs VALUES (1); DROP TABLE old_jobs;"), []);
});

test("a NOT NULL column without a default fails", () => {
  assert.equal(check("ALTER TABLE jobs ADD COLUMN owner TEXT NOT NULL;").length, 1);
  assert.equal(check("ALTER TABLE jobs ADD owner TEXT NOT NULL;").length, 1);
});

test("comments do not count", () => {
  assert.deepEqual(check("-- DROP TABLE old_jobs;\n/* ALTER TABLE jobs DROP COLUMN legacy_note; */ SELECT 1;"), []);
});

test("SQLite shorthand and schema-qualified forms are caught", () => {
  assert.equal(check("ALTER TABLE jobs DROP legacy_note;").length, 1);
  assert.equal(check("ALTER TABLE jobs RENAME legacy_note TO note;").length, 1);
  assert.equal(check("ALTER TABLE main.jobs RENAME TO jobs2;").length, 1);
  assert.equal(check("DROP TABLE main.old_jobs;").length, 1);
});

test("a drop is judged against the base commit's code, not the pull request's", (t) => {
  const repo = mkdtempSync(join(tmpdir(), "check-migrations-"));
  t.after(() => rmSync(repo, { recursive: true, force: true }));
  const env = {
    ...process.env,
    GIT_CONFIG_GLOBAL: "/dev/null",
    GIT_CONFIG_NOSYSTEM: "1",
    GIT_AUTHOR_NAME: "test",
    GIT_AUTHOR_EMAIL: "test@example.invalid",
    GIT_COMMITTER_NAME: "test",
    GIT_COMMITTER_EMAIL: "test@example.invalid",
  };
  const git = (...args) => execFileSync("git", args, { cwd: repo, env, encoding: "utf8" }).trim();
  const commit = (files) => {
    for (const [path, text] of Object.entries(files)) {
      mkdirSync(dirname(join(repo, path)), { recursive: true });
      writeFileSync(join(repo, path), text);
    }
    git("add", "-A");
    git("commit", "-qm", "change");
    return git("rev-parse", "HEAD");
  };
  git("init", "-q");
  const base = commit({ "workers/jobs.rs": "row.legacy_note\n" });
  commit({
    "workers/jobs.rs": "row.note\n",
    "workers/control/migrations/0001_drop.sql": "ALTER TABLE jobs DROP COLUMN legacy_note;\n",
  });
  const run = spawnSync(process.execPath, [join(__dirname, "check-migrations.cjs"), base], {
    cwd: repo,
    env,
    encoding: "utf8",
  });
  assert.equal(run.status, 1, run.stderr);
  assert.match(run.stdout, /drops column "legacy_note"/);
});
