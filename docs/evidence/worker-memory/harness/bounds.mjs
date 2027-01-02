// Import this before anything else. It starts the script again in a systemd scope of its own, where the script and
// every process it starts hold at most 16 GiB together and never swap. The scope is in a slice that holds everything
// for this proof to 24 GiB and 1 GiB of swap, builds included. All runs take turns on one lock, so two searches or
// two versions never use memory at the same time. Without these limits nothing runs.
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname } from "node:path";
import { isMainThread } from "node:worker_threads";

const SLICE = "workermemory.slice";
const GIB = 2 ** 30;
const group = `/sys/fs/cgroup${/^0::(.*)$/m.exec(readFileSync("/proc/self/cgroup", "utf8"))?.[1]}`;
const read = (name, owner = group) => readFileSync(`${owner}/${name}`, "utf8").trim();
/** Whether a group has a limit of its own of at most this much memory and swap. */
const holds = (owner, memory, swap) => Number(read("memory.max", owner)) <= memory && Number(read("memory.swap.max", owner)) <= swap;

if (isMainThread && !process.env.WORKER_MEMORY_SCOPE) {
  spawnSync("systemctl", ["--user", "set-property", "--runtime", SLICE, "MemoryMax=24G", "MemorySwapMax=1G"], { stdio: "inherit" });
  const { status, signal, error } = spawnSync("systemd-run", [
    "--user", "--scope", "--quiet", "--collect", `--slice=${SLICE}`, "-p", "MemoryMax=16G", "-p", "MemorySwapMax=0",
    "flock", `${tmpdir()}/worker-memory.lock`, process.execPath, ...process.execArgv, ...process.argv.slice(1),
  ], { stdio: "inherit", env: { ...process.env, WORKER_MEMORY_SCOPE: "1" } });
  if (error) console.error(`no memory limit, so nothing ran: ${error.message}`);
  else if (signal) console.error(`the run ended with ${signal}`);
  process.exit(status || (error || signal ? 1 : 0));
}
if (!holds(group, 16 * GIB, 0) || !holds(dirname(group), 24 * GIB, GIB)) {
  throw new Error(`no memory limit, so nothing runs: ${group} or the slice around it allows too much`);
}

/** What all processes of this run together held at most, and how many of them the kernel ended for it. */
export function scope() {
  return { limit: Number(read("memory.max")), peak: Number(read("memory.peak")), killed: Number(/^oom_kill (\d+)$/m.exec(read("memory.events"))[1]) };
}
