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
    if (!maskStrings) return text;
    return /^["`\[]\w+["`\]]$/.test(text) ? text : "''";
  });
}

function needsDefault(statement) {
  const tokens = statement.replace(quotedOrComment, "?").toUpperCase().match(/\w+|\S/g);
  if (tokens[0] !== "ALTER" || tokens[1] !== "TABLE" || !tokens.includes("ADD")) return false;
  let depth = 0;
  let required = false;
  let hasDefault = false;
  for (const [i, token] of tokens.entries()) {
    if (token === "(") depth++;
    if (token === ")") depth--;
    if (depth) continue;
    if (token === "NOT" && tokens[i + 1] === "NULL") required = true;
    if (token === "DEFAULT") {
      let value = i + 1;
      while (tokens[value] === "(") value++;
      hasDefault = value < tokens.length && tokens[value] !== "NULL";
    }
  }
  return required && !hasDefault;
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
    if (needsDefault(trimmed)) {
      found.push(`adds a NOT NULL column without a non-null DEFAULT: ${trimmed.slice(0, 100)}`);
    }
  }
  return found;
}

// `after` may leave out drops of `before` and nothing else. Returns those drops, or null for any other edit.
const statement = /(?:'(?:''|[^'])*'|"(?:""|[^"])*"|`[^`]*`|\[[^\]]*\]|[^;])+/g;
const drop = new RegExp(String.raw`^(?:DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?${TABLE}|ALTER\s+TABLE\s+${TABLE}\s+DROP\s+(?:COLUMN\s+)?${NAME})$`, "i");
function postponedDrops(before, after) {
  const [old, kept] = [before, after].map((sql) => (stripComments(sql).match(statement) ?? []).map((text) => text.trim()).filter(Boolean));
  const drops = [];
  for (const text of old) {
    const match = drop.exec(text);
    if (kept[0] === text) kept.shift();
    else if (match) drops.push({ table: match[1] ?? match[2], column: match[3] });
    else return null;
  }
  return kept.length || !drops.length ? null : drops;
}

// The new code no longer fills a dropped column. SQLite can't lift its NOT NULL, so without a default each insert fails.
function refusesInserts(files, drops) {
  const { DatabaseSync } = require("node:sqlite");
  const db = new DatabaseSync(":memory:", { enableForeignKeyConstraints: false });
  for (const sql of files) db.exec(sql);
  const columns = db.prepare('SELECT name, "notnull" AS required, dflt_value AS value, pk FROM pragma_table_info(?)');
  return drops.filter(({ table, column }) => column && columns.all(table).some((c) => c.name.toLowerCase() === column.toLowerCase() && (c.required || c.pk) && c.value === null));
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
    } catch (error) {
      // 1 is "not found". Anything else is a search that did not run.
      if (error.status === 1) return false;
      throw error;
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
  const sorted = [...pending].sort(([a], [b]) => (a < b ? -1 : 1)).map(([, blob]) => blob);
  let last = "0000";
  for (const [file, blob] of applied) {
    const current = pending.get(file);
    if (!current || (current !== blob && statements(current) !== statements(blob))) {
      const drops = current && postponedDrops(sql(blob), sql(current));
      if (!drops) {
        fail(file, "Restore the migration and put schema changes in a new numbered file. Only a drop can be taken out.");
      } else {
        for (const { table, column } of refusesInserts(sorted.map(sql), drops)) {
          fail(file, `"${table}.${column}" is NOT NULL without a default, so the new code can't insert rows while it stays.`);
        }
        // Main can be ahead of production. The deploy compares the schema with production and stops if this one was applied.
        console.log(`::warning file=${file}::A drop is postponed. If production applied it, the next deploy stops.`);
      }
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

module.exports = { findViolations, postponedDrops };
