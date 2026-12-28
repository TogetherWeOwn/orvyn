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
      ALTER TABLE jobs ADD destination TEXT CHECK(destination IS NULL OR destination = 'default' OR output IS NOT NULL);
      ALTER TABLE jobs ADD tags TEXT NOT NULL CHECK(tags NOT LIKE '%;%') DEFAULT '';
      ALTER TABLE jobs ADD marker TEXT NOT NULL DEFAULT 'NULL';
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

test("a required column needs a non-null default for existing writers", () => {
  assert.equal(check("ALTER TABLE jobs ADD COLUMN owner TEXT NOT NULL;").length, 1);
  assert.equal(check("ALTER TABLE jobs ADD owner TEXT NOT NULL;").length, 1);
  assert.equal(check("ALTER TABLE jobs ADD tags TEXT NOT NULL CHECK(tags NOT LIKE '%;%') DEFAULT NULL;").length, 1);
  assert.equal(check("ALTER TABLE jobs ADD mode TEXT CHECK(mode IN ('default', 'manual')) NOT NULL;").length, 1);
  assert.equal(check("ALTER TABLE jobs ADD owner TEXT DEFAULT (null) NOT NULL;").length, 1);
  assert.equal(check('ALTER TABLE main . "jobs" ADD COLUMN "default" TEXT NOT NULL;').length, 1);
});

test("comments and string values do not count as schema changes", () => {
  assert.deepEqual(check("-- DROP TABLE old_jobs;\n/* ALTER TABLE jobs DROP COLUMN legacy_note; */ SELECT 1;"), []);
  assert.deepEqual(check("INSERT INTO audit VALUES ('don''t -- DROP TABLE jobs;');"), []);
  assert.equal(check("INSERT INTO audit VALUES ('/* CREATE TABLE jobs */'); DROP TABLE jobs;").length, 1);
  assert.equal(check('CREATE TABLE history(stmt TEXT DEFAULT "CREATE TABLE jobs"); DROP TABLE "jobs";').length, 1);
  assert.deepEqual(check('CREATE TABLE history(stmt TEXT DEFAULT "note; DROP TABLE jobs;");'), []);
  assert.equal(check("ALTER TABLE jobs ADD label TEXT NOT NULL CHECK(label <> '--default');").length, 1);
});

test("SQLite shorthand and schema-qualified forms are caught", () => {
  assert.equal(check("ALTER TABLE jobs DROP legacy_note;").length, 1);
  assert.equal(check("ALTER TABLE jobs RENAME legacy_note TO note;").length, 1);
  assert.equal(check("ALTER TABLE main.jobs RENAME TO jobs2;").length, 1);
  assert.equal(check("DROP TABLE main.old_jobs;").length, 1);
});

test("migrations extend the base schema and keep the base code working", (t) => {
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
  const initial = "workers/control/migrations/0001_jobs.sql";
  const schema = "CREATE TABLE jobs (legacy_note TEXT DEFAULT '--pending');\n";
  const base = commit({ "workers/jobs.rs": "row.legacy_note\n", [initial]: schema });
  const checkHead = () => spawnSync(process.execPath, [join(__dirname, "check-migrations.cjs"), base], {
    cwd: repo,
    env,
    encoding: "utf8",
  });
  commit({
    [initial]: "-- Existing jobs\n" + schema,
    "workers/control/migrations/0003_note.sql": "ALTER TABLE jobs ADD COLUMN note TEXT;\n",
  });
  const expand = checkHead();
  assert.equal(expand.status, 0, expand.stdout + expand.stderr);

  commit({
    "workers/jobs.rs": "row.note\n",
    [initial]: schema.replace("pending", "done"),
    "workers/control/migrations/0001_other.sql": "SELECT 1;\n",
    "workers/control/migrations/0003_other.sql": "SELECT 1;\n",
    "workers/control/migrations/0004_drop.sql": "ALTER TABLE jobs DROP COLUMN legacy_note;\n",
    "workers/control/migrations/change.sql": "SELECT 1;\n",
  });
  const run = checkHead();
  assert.equal(run.status, 1, run.stderr);
  for (const file of ["0001_jobs.sql", "0001_other.sql", "0003_other.sql", "change.sql"]) {
    assert.ok(run.stdout.includes(`file=workers/control/migrations/${file}::`), run.stdout);
  }
  assert.match(run.stdout, /drops column "legacy_note"/);

  // A search that Git could not do says nothing about the live code.
  const real = execFileSync("sh", ["-c", "command -v git"], { encoding: "utf8" }).trim();
  mkdirSync(join(repo, "bin"));
  writeFileSync(join(repo, "bin/git"), `#!/bin/sh\n[ "$1" = grep ] && exit 128\nexec "${real}" "$@"\n`, { mode: 0o755 });
  env.PATH = `${join(repo, "bin")}:${env.PATH}`;
  const failed = checkHead();
  assert.notEqual(failed.status, 0);
  assert.doesNotMatch(failed.stdout, /file\(s\) checked\.$/m);
});

// Checks an edit of a migration that is on the base already. `after` null removes the file.
function edit(t, before, after, { column = "legacy TEXT", added = {} } = {}) {
  const repo = mkdtempSync(join(tmpdir(), "edit-migration-"));
  t.after(() => rmSync(repo, { recursive: true, force: true }));
  const env = Object.fromEntries(Object.entries(process.env).filter(([name]) => !name.startsWith("GIT_")));
  const git = (...args) => execFileSync("git", ["-c", "user.name=test", "-c", "user.email=test@example.invalid", "-c", "core.hooksPath=/dev/null", ...args], { cwd: repo, env, encoding: "utf8" }).trim();
  const folder = join(repo, "workers/control/migrations");
  mkdirSync(folder, { recursive: true });
  writeFileSync(join(folder, "0001_users.sql"), `CREATE TABLE users (id INTEGER, ${column}); CREATE TABLE old_users (id INTEGER);\n`);
  writeFileSync(join(folder, "0002_change.sql"), before);
  git("init", "-q");
  git("add", "-A");
  git("commit", "-qm", "base");
  const base = git("rev-parse", "HEAD");
  if (after === null) rmSync(join(folder, "0002_change.sql"));
  else writeFileSync(join(folder, "0002_change.sql"), after);
  for (const [name, sql] of Object.entries(added)) writeFileSync(join(folder, name), sql);
  git("add", "-A");
  git("commit", "-qm", "edit");
  return spawnSync(process.execPath, [join(__dirname, "check-migrations.cjs"), base], { cwd: repo, env, encoding: "utf8" });
}
const ADD = "ALTER TABLE users ADD COLUMN reader_key TEXT;\n";
const DROP = "ALTER TABLE users DROP COLUMN legacy;\n";
const FILL = "UPDATE users SET reader_key = 'a;  b';\n";

test("a refused drop can be postponed when everything else stays", (t) => {
  for (const [before, after, options] of [
    [ADD + FILL + DROP, ADD + FILL],
    [DROP, "-- The drop comes later.\n"],
    [ADD + 'ALTER TABLE main."users" DROP `legacy`;', ADD],
    [ADD + "DROP TABLE IF EXISTS old_users;", ADD],
    [ADD + DROP, ADD, { column: "legacy TEXT NOT NULL DEFAULT ''" }],
    // The drop comes back under the next number, so the column does not stay.
    [ADD + DROP, ADD, { column: "legacy TEXT NOT NULL", added: { "0003_drop.sql": DROP } }],
  ]) {
    const run = edit(t, before, after, options);
    assert.equal(run.status, 0, `${before} -> ${after}\n${run.stdout}${run.stderr}`);
    assert.match(run.stdout, /^::warning file=workers\/control\/migrations\/0002_change\.sql::A drop is postponed/m);
  }
});

test("a postponed drop takes nothing else with it", (t) => {
  for (const [before, after] of [
    [ADD + DROP, ""],
    [ADD + DROP, null],
    [ADD + DROP, `${ADD}\n${DROP}`], // No drop is taken out.
    [ADD + DROP, ADD.replace("TEXT", "INTEGER")],
    [ADD + FILL + DROP, ADD],
    [ADD + FILL + DROP, FILL + ADD],
    [ADD + FILL + DROP, ADD + FILL.replace("a;  b", "a; b")],
    [`${ADD}CREATE UNIQUE INDEX keys ON users (reader_key);\n${DROP}`, ADD],
    [DROP, "UPDATE users SET id = 2;"],
    [ADD + "DROP INDEX IF EXISTS keys;", ADD],
    [ADD + "ALTER TABLE users RENAME COLUMN legacy TO modern;", ADD],
    [ADD + "INSERT INTO users (reader_key) VALUES ('a; DROP TABLE old_users; b');", ADD + "INSERT INTO users (reader_key) VALUES ('a;  b');"],
  ]) {
    const run = edit(t, before, after);
    assert.equal(run.status, 1, `${before} -> ${after}\n${run.stdout}${run.stderr}`);
    assert.match(run.stdout, /Restore the migration/);
  }
});

test("a drop of a required column without a default can't be postponed", (t) => {
  const run = edit(t, ADD + DROP, ADD, { column: "legacy TEXT NOT NULL" });
  assert.equal(run.status, 1, run.stdout + run.stderr);
  assert.match(run.stdout, /"users\.legacy" is NOT NULL without a default/);
});
