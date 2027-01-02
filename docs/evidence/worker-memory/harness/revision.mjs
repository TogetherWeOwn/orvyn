// What a result was measured with. Rows from anything else must not end up in the same file.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

/** Every file that site.mjs loads into workerd. */
const BUILT = [
  ...["control/build", "control/archive-build", "par2-repair/build", "egress/build"].flatMap((folder) => [`${folder}/index.js`, `${folder}/index_bg.wasm`]),
  "control/entry.mjs", "egress/entry.mjs",
];
const digest = (paths) => {
  const hash = createHash("sha256");
  for (const path of paths) hash.update(createHash("sha256").update(readFileSync(path)).digest());
  return hash.digest("hex");
};

/** The commit of a checkout and the hash of its built Workers. Fails when they don't belong together. */
export function revision(checkout) {
  const git = (...args) => execFileSync("git", ["-C", checkout, ...args], { encoding: "utf8" }).trim();
  const commit = git("rev-parse", "HEAD");
  const changed = git("status", "--porcelain", "--", "crates", "workers", "vendor", "Cargo.toml", "Cargo.lock");
  if (changed) throw new Error(`${checkout} has changes that are not in ${commit}:\n${changed}`);
  // build-workers.sh writes the commit into these two modules.
  for (const folder of ["build", "archive-build"]) {
    if (!readFileSync(`${checkout}/workers/control/${folder}/index_bg.wasm`).includes(commit)) {
      throw new Error(`workers/control/${folder} in ${checkout} was not built from ${commit}`);
    }
  }
  return { commit, built: digest(BUILT.map((path) => `${checkout}/workers/${path}`)) };
}

/** The hash of the scripts that build archives, run jobs and count memory. */
export function harness() {
  const folder = fileURLToPath(new URL(".", import.meta.url));
  return digest(["bounds.mjs", "build.mjs", "cases.mjs", "job.mjs", "matrix.mjs", "site.mjs"].map((name) => folder + name));
}
export const casesOf = (path) => digest([path]);
