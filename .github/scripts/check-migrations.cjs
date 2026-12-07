// Fails a pull request whose D1 migration cannot be rolled back with the Workers. Production
// deploys on every merge to main, so the previous release must keep working against the new
// schema: expand first, contract in a later release (docs/operations/03_release.md#migrations).
//
// A migration may not
//   - drop or rename a table or column that the code live on the base commit still mentions;
//     stop using it in one release, drop it in the next;
//   - add a NOT NULL column without a DEFAULT, which the live code cannot fill.
//
// Usage: node check-migrations.cjs <base-sha>   (run in the pull request's checkout)
const { execFileSync } = require("node:child_process");
const { readFileSync } = require("node:fs");

const MIGRATIONS = "workers/control/migrations/";
const NAME = String.raw`[\`"\[]?([A-Za-z_][A-Za-z0-9_]*)[\`"\]]?`;
const TABLE = String.raw`(?:[\`"\[]?\w+[\`"\]]?\.)?${NAME}`;
const dropOrRename = [
  [new RegExp(String.raw`\bDROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?${TABLE}`, "i"), "drops table"],
  [new RegExp(String.raw`\bALTER\s+TABLE\s+${TABLE}\s+RENAME\s+TO\b`, "i"), "renames table"],
  [new RegExp(String.raw`\bALTER\s+TABLE\s+${TABLE}\s+DROP\s+(?:COLUMN\s+)?${NAME}`, "i"), "drops column", 2],
  [new RegExp(String.raw`\bALTER\s+TABLE\s+${TABLE}\s+RENAME\s+(?:COLUMN\s+)?${NAME}\s+TO\b`, "i"), "renames column", 2],
];
const created = new RegExp(String.raw`\bCREATE\s+(?:TEMP(?:ORARY)?\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?${NAME}`, "gi");

const stripComments = (sql) => sql.replace(/\/\*[\s\S]*?\*\//g, " ").replace(/--[^\n]*/g, " ");

// `isUsed(name)` says whether the live code still mentions the table or column.
function findViolations(sql, isUsed) {
  const text = stripComments(sql);
  const madeHere = new Set([...text.matchAll(created)].map((m) => m[1].toLowerCase()));
  const found = [];
  for (const statement of text.split(";")) {
    const trimmed = statement.trim().replace(/\s+/g, " ");
    if (!trimmed) continue;
    for (const [pattern, verb, group = 1] of dropOrRename) {
      const match = pattern.exec(trimmed);
      // A column rule reports its second name; the first is the table it belongs to.
      const name = match && match[group];
      if (name && !madeHere.has(name.toLowerCase()) && isUsed(name)) {
        found.push(`${verb} "${name}", which the live code still uses: ${trimmed.slice(0, 100)}`);
      }
    }
    if (/\bADD\s+(?:COLUMN\s+)?[^,]*\bNOT\s+NULL\b/i.test(trimmed) && !/\bDEFAULT\b/i.test(trimmed)) {
      found.push(`adds a NOT NULL column without a DEFAULT: ${trimmed.slice(0, 100)}`);
    }
  }
  return found;
}

function git(...args) {
  return execFileSync("git", args, { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });
}

function main(base) {
  if (!/^[0-9a-f]{40}$/.test(base ?? "")) {
    console.log("No pull request base commit; migrations were checked before this merge.");
    return 0;
  }
  const files = git("diff", "--name-only", "--no-renames", "--diff-filter=AM", base, "HEAD", "--", MIGRATIONS)
    .split("\n")
    .filter((file) => file.endsWith(".sql"));
  const isUsed = (name) => {
    try {
      git("grep", "-qwiF", name, base, "--", "workers", "crates", `:!${MIGRATIONS}`);
      return true;
    } catch {
      return false;
    }
  };
  let failed = false;
  for (const file of files) {
    for (const problem of findViolations(readFileSync(file, "utf8"), isUsed)) {
      console.log(`::error file=${file}::Not rollback-safe: ${problem}`);
      failed = true;
    }
  }
  console.log(`${files.length} migration file(s) checked.`);
  return failed ? 1 : 0;
}

if (require.main === module) process.exit(main(process.argv[2]));

module.exports = { findViolations };
