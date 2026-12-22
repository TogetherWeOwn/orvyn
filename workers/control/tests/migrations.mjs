import { readdir, readFile, realpath } from "node:fs/promises";
import { createRequire } from "node:module";

const directory = new URL("../migrations/", import.meta.url);

export async function migrate(db, wrangler, files) {
  const { unstable_splitSqlQuery: splitSqlQuery } = createRequire(await realpath(wrangler))("wrangler");
  const migrations = files ?? (await readdir(directory)).filter(file => file.endsWith(".sql")).sort();
  for (const file of migrations) {
    const sql = await readFile(new URL(file, directory), "utf8");
    const statements = splitSqlQuery(sql);
    if (statements.length) await db.batch(statements.map(statement => db.prepare(statement)));
  }
}
