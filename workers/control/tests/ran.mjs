// Which test files the workerd smoke really loaded, and which tests it called. A test is a top-level function
// named `...Smoke` or `assert...`. workerd.mjs imports this file first. With SMOKE_RAN set to a folder, each
// process writes both there, as V8 counted them, so a call in a comment does not count.
//   SMOKE_RAN=<folder> node ran.mjs     fails if a group called no test, or if none loaded a file or called a test
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { Session } from "node:inspector";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const folder = process.env.SMOKE_RAN;
const tests = new URL("./", import.meta.url);
const isTest = (name) => /^(assert[A-Z]\w*|\w+Smoke)$/.test(name);
// Only the runs that a person or an agent checks call these.
const manual = ["clientSmoke", "sampleSmoke", "sampleResumeSmoke", "sampleFailureSmoke"];

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { groups } = await import("./groups.mjs");
  const called = new Set();
  const problems = [];
  for (const group of groups) {
    let names = [];
    try {
      names = JSON.parse(readFileSync(join(folder, group), "utf8"));
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    if (!names.some((name) => name.includes(" "))) problems.push(`the group ${group} called no test`);
    for (const name of names) called.add(name);
  }
  for (const file of readdirSync(tests).filter((name) => name.endsWith(".mjs"))) {
    // The fixtures run inside workerd, so Node does not load them.
    if (!file.endsWith("-fixture.mjs") && !called.has(file)) problems.push(`no group loaded ${file}`);
    const source = readFileSync(new URL(file, tests), "utf8");
    for (const [, name] of source.matchAll(/^(?:export )?(?:(?:async )?function|const) (\w+)/gm)) {
      if (isTest(name) && !manual.includes(name) && !called.has(`${file} ${name}`)) problems.push(`no group called ${name} in ${file}`);
    }
  }
  for (const problem of problems) console.error(`workerd smoke failed: ${problem}`);
  if (problems.length > 0) process.exit(1);
} else if (folder) {
  const session = new Session();
  session.connect();
  session.post("Profiler.enable");
  session.post("Profiler.startPreciseCoverage", { callCount: true, detailed: false });
  process.on("exit", () => session.post("Profiler.takePreciseCoverage", (error, coverage) => {
    if (error) throw new Error(error.message);
    const names = coverage.result.filter(({ url }) => url.startsWith(tests.href)).flatMap(({ url, functions }) => {
      const file = url.slice(tests.href.length);
      return [file, ...functions.filter(({ functionName, ranges }) => isTest(functionName) && ranges[0].count > 0)
        .map(({ functionName }) => `${file} ${functionName}`)];
    });
    writeFileSync(join(folder, process.argv[3]), JSON.stringify(names));
  }));
}
