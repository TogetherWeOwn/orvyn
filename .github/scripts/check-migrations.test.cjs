const assert = require("node:assert/strict");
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
