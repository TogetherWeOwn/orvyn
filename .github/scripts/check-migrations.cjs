const { execFileSync } = require("node:child_process");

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

const quotedOrComment = /'(?:''|[^'])*'|"(?:""|[^"])*"|`[^`]*`|\[[^\]]*\]|(\/\*[\s\S]*?\*\/|--[^\n]*)/g;
function stripComments(sql, { maskStrings = false } = {}) {
  return sql.replace(quotedOrComment, (text, comment) => {
    if (comment) return " ";
    return maskStrings && text.startsWith("'") ? "''" : text;
  });
}

function findViolations(sql, isUsed) {
  const text = stripComments(sql, { maskStrings: true });
  const madeHere = new Set([...text.matchAll(created)].map((m) => m[1].toLowerCase()));
  const found = [];
  for (const statement of text.split(";")) {
    const trimmed = statement.trim().replace(/\s+/g, " ");
    if (!trimmed) continue;
    for (const [pattern, verb, group = 1] of dropOrRename) {
      const match = pattern.exec(trimmed);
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

function migrations(rev) {
  const files = new Map();
  const tree = git("ls-tree", "-rz", "--format=%(objectname) %(path)", rev, "--", MIGRATIONS);
  for (const entry of tree.split("\0")) {
    if (!entry.endsWith(".sql")) continue;
    const space = entry.indexOf(" ");
    files.set(entry.slice(space + 1), entry.slice(0, space));
  }
  return files;
}

function main(base) {
  if (!/^[0-9a-f]{40}$/.test(base ?? "")) {
    console.log("No pull request base commit; migrations were checked before this merge.");
    return 0;
  }
  const applied = migrations(base);
  const pending = migrations("HEAD");
  const isUsed = (name) => {
    try {
      git("grep", "-qwiF", name, base, "--", "workers", "crates", `:!${MIGRATIONS}`);
      return true;
    } catch {
      return false;
    }
  };
  let failed = false;
  const fail = (file, problem) => {
    console.log(`::error file=${file}::Not rollback-safe: ${problem}`);
    failed = true;
  };
  const number = (file) => /^(\d{4})_[^/]+\.sql$/.exec(file.slice(MIGRATIONS.length))?.[1];
  const sql = (blob) => git("cat-file", "blob", blob);
  const statements = (blob) => stripComments(sql(blob)).trim();
  let last = "0000";
  for (const [file, blob] of applied) {
    const current = pending.get(file);
    if (!current || (current !== blob && statements(current) !== statements(blob))) {
      fail(file, "Restore the applied migration and put schema changes in a new numbered file.");
    }
    pending.delete(file);
    last = number(file) ?? last;
  }
  for (const [file, blob] of pending) {
    const next = number(file);
    if (!next || next <= last) {
      fail(file, `Use a new NNNN_name.sql migration in ${MIGRATIONS} with a number above ${last}.`);
      continue;
    }
    last = next;
    for (const problem of findViolations(sql(blob), isUsed)) fail(file, problem);
  }
  console.log(`${pending.size} new migration file(s) checked.`);
  return failed ? 1 : 0;
}

if (require.main === module) process.exit(main(process.argv[2]));

module.exports = { findViolations };
