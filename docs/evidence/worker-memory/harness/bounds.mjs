// Import this before anything else. It starts the script again in a systemd scope of its own, where the script and
// every process it starts hold at most 16 GiB together and never swap. All runs take turns on one lock, so two
// searches or two versions never use memory at the same time. Without these limits nothing runs.
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { isMainThread } from "node:worker_threads";

const LIMIT = 16 * 2 ** 30;
const group = `/sys/fs/cgroup${/^0::(.*)$/m.exec(readFileSync("/proc/self/cgroup", "utf8"))?.[1]}`;
const read = (name) => readFileSync(`${group}/${name}`, "utf8").trim();

if (isMainThread && !process.env.WORKER_MEMORY_SCOPE) {
  const { status, signal, error } = spawnSync("systemd-run", [
    "--user", "--scope", "--quiet", "--collect", "-p", "MemoryMax=16G", "-p", "MemorySwapMax=0",
    "flock", `${tmpdir()}/worker-memory.lock`, process.execPath, ...process.execArgv, ...process.argv.slice(1),
  ], { stdio: "inherit", env: { ...process.env, WORKER_MEMORY_SCOPE: "1" } });
  if (error) console.error(`no memory limit, so nothing ran: ${error.message}`);
  else if (signal) console.error(`the run ended with ${signal}`);
  process.exit(status || (error || signal ? 1 : 0));
}
if (!(Number(read("memory.max")) <= LIMIT && read("memory.swap.max") === "0")) {
  throw new Error(`no memory limit, so nothing runs: ${group} allows ${read("memory.max")} bytes and ${read("memory.swap.max")} of swap`);
}

/** What all processes of this run together held at most, and how many of them the kernel ended for it. */
export function scope() {
  return { limit: Number(read("memory.max")), peak: Number(read("memory.peak")), killed: Number(/^oom_kill (\d+)$/m.exec(read("memory.events"))[1]) };
}
