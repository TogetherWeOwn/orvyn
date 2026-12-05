import { readFileSync, realpathSync } from "node:fs";
import { createRequire } from "node:module";

const { Miniflare, convertV4MiniflareOptions } = createRequire(realpathSync(process.argv[2]))("miniflare");
const runtime = new Miniflare(convertV4MiniflareOptions({
  modules: true, script: "export default {}", d1Databases: ["DB"],
}));

try {
  const db = await runtime.getD1Database("DB");
  const statements = JSON.parse(readFileSync(0, "utf8"));
  const results = await db.batch(statements.map(sql => db.prepare(sql)));
  console.log(results.reduce((total, result) => total + result.meta.rows_written, 0));
} finally {
  await runtime.dispose();
}
