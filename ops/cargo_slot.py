#!/usr/bin/env python3
"""Share Cargo build output between the worktrees of this repository.

Every worktree used to keep its own full `target/` (about 3 GB after a pre-push build). This tool keeps
intermediate build output in a pool of shared build directories ("slots") under
`~/.cache/cargo-slots/<repo key>/`. A command run through `run` locks one free slot for its whole lifetime and
points Cargo at it with `CARGO_BUILD_BUILD_DIR`, so registry dependencies are compiled once per slot instead of
once per worktree. The worktree's `target/` keeps only final artifacts, which Cargo hard-links from the slot.

Cargo holds one lock per build directory for a whole build, so a single shared directory would make concurrent
worktree builds wait for each other. Slots avoid that: a run takes the slot its worktree used last when it is
free, otherwise the lowest free slot, and creates a new slot when all are busy. No run ever waits for another.

Commands:
  run -- CMD...   run CMD with a locked slot (nested runs and an explicit CARGO_BUILD_BUILD_DIR pass through)
  status          list slots, their size, age and whether a build holds them
  prune           delete stale build units and idle slots (runs automatically at most every PRUNE_EVERY)
  install-shim    install a `cargo` shim in ~/.local/bin so plain `cargo` in a worktree uses a slot

Machine setup (one time per host): `python3 ops/cargo_slot.py install-shim`. It needs `~/.local/bin` ahead of the
other Cargo entries on PATH. sccache (`rustc-wrapper` with `incremental = false`, already in the host Cargo config)
stays the compile cache; slots only remove the duplicate on-disk output. CI does not use this tool.
"""

import argparse
import fcntl
import hashlib
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parent.parent
POOL_HOME = Path(os.environ.get("CARGO_SLOT_POOL", Path.home() / ".cache" / "cargo-slots"))
MAX_SLOTS = 32
DAY = 86400
UNIT_IDLE = 3 * DAY
SLOT_IDLE = 7 * DAY
SLOT_CAP = 12 * 1024**3
PRUNE_EVERY = 6 * 3600
SHIM = Path.home() / ".local" / "bin" / "cargo"
SHIM_MARK = "# cargo-slot shim"


def git_path(*args, cwd=ROOT):
    return Path(subprocess.check_output(["git", *args], cwd=cwd, text=True).strip())


def pool():
    common = git_path("rev-parse", "--path-format=absolute", "--git-common-dir")
    return POOL_HOME / hashlib.sha256(os.fsencode(common)).hexdigest()[:12]


def try_lock(path):
    stream = open(path, "a+")
    try:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        stream.close()
        return None
    return stream


def acquire(base, worktree):
    """Lock the worktree's previous slot if free, else the lowest free slot."""
    base.mkdir(parents=True, exist_ok=True)
    affinity = base / "affinity" / hashlib.sha256(os.fsencode(worktree)).hexdigest()[:16]
    order = list(range(MAX_SLOTS))
    try:
        order.insert(0, order.pop(int(affinity.read_text())))
    except (OSError, ValueError, IndexError):
        pass
    for index in order:
        lock = try_lock(base / f"slot-{index}.lock")
        if lock:
            affinity.parent.mkdir(exist_ok=True)
            affinity.write_text(str(index))
            slot = base / f"slot-{index}"
            slot.mkdir(exist_ok=True)
            os.utime(slot)
            return index, slot, lock
    return None, None, None


def run(command):
    if not command:
        sys.exit("cargo_slot.py run needs a command.")
    if os.environ.get("CARGO_BUILD_BUILD_DIR"):
        os.execvp(command[0], command)
    worktree = git_path("rev-parse", "--show-toplevel", cwd=Path.cwd())
    base = pool()
    index, slot, lock = acquire(base, worktree)
    if lock is None:
        print(f"cargo-slot: all {MAX_SLOTS} slots are busy; building in the worktree target.", file=sys.stderr)
        os.execvp(command[0], command)
    env = dict(os.environ, CARGO_BUILD_BUILD_DIR=str(slot), CARGO_SLOT=str(index))
    child = subprocess.Popen(command, env=env)
    # Ctrl-C already reaches the child through the terminal's process group.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    for signum in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, lambda signum, frame: child.send_signal(signum))
    code = child.wait()
    lock.close()
    stamp = base / ".pruned"
    if not stamp.exists() or time.time() - stamp.stat().st_mtime > PRUNE_EVERY:
        stamp.touch()
        try:
            prune(base, quiet=True)
        except OSError as error:
            print(f"cargo-slot: prune skipped: {error}", file=sys.stderr)
    sys.exit(code if code >= 0 else 128 - code)


def tree_size(path):
    total = 0
    for directory, _, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(directory, name)).st_blocks * 512
            except OSError:
                pass
    return total


def last_used(path):
    newest = 0
    for directory, _, files in os.walk(path):
        for name in files:
            try:
                info = os.lstat(os.path.join(directory, name))
            except OSError:
                continue
            newest = max(newest, info.st_atime, info.st_mtime)
    return newest


def profiles(slot):
    for path in [*slot.glob("*"), *slot.glob("*/*")]:
        if (path / ".fingerprint").is_dir() or (path / "build").is_dir() or (path / "deps").is_dir():
            yield path


def stale_units(profile, now):
    """Yield the paths of each build unit whose fingerprint has not been read for UNIT_IDLE.

    Cargo reads every unit's fingerprint on each build, so its access time tracks use. A unit's fingerprint is
    always deleted first: a missing fingerprint makes Cargo rebuild the unit, so an interrupted prune is safe.
    """
    build = profile / "build"
    # Cargo 1.100+: build/<package>/<hash>/{fingerprint,out,...}
    for unit in build.glob("*/*/fingerprint"):
        if now - last_used(unit) > UNIT_IDLE:
            yield [unit, unit.parent]
    # Earlier Cargo: .fingerprint/<package>-<hash>, deps/*-<hash>*, build/<package>-<hash>
    fingerprints = profile / ".fingerprint"
    if fingerprints.is_dir():
        deps = profile / "deps"
        for unit in fingerprints.iterdir():
            if now - last_used(unit) <= UNIT_IDLE:
                continue
            digest = unit.name.rsplit("-", 1)[-1]
            yield [unit, *build.glob(f"*-{digest}"), *deps.glob(f"*-{digest}*")]


def remove(path):
    try:
        size = tree_size(path) if path.is_dir() and not path.is_symlink() else path.lstat().st_blocks * 512
        shutil.rmtree(path) if path.is_dir() and not path.is_symlink() else path.unlink()
    except FileNotFoundError:
        return 0
    return size


def prune(base, quiet=False):
    now = time.time()
    freed = 0
    for lock_path in sorted(base.glob("slot-*.lock")):
        lock = try_lock(lock_path)
        if lock is None:
            continue
        with lock:
            slot = lock_path.with_suffix("")
            if not slot.exists():
                continue
            if now - slot.stat().st_mtime > SLOT_IDLE:
                freed += remove(slot)
                continue
            for profile in list(profiles(slot)):
                for paths in list(stale_units(profile, now)):
                    freed += sum(remove(path) for path in paths)
            if tree_size(slot) > SLOT_CAP:
                freed += remove(slot)
                slot.mkdir()
    if freed or not quiet:
        print(f"cargo-slot: pruned {freed / 1024**3:.2f} GiB from {base}", file=sys.stderr)


def status(base):
    print(base)
    for lock_path in sorted(base.glob("slot-*.lock"), key=lambda p: int(p.stem.split("-")[1])):
        slot = lock_path.with_suffix("")
        lock = try_lock(lock_path)
        busy = "free" if lock else "busy"
        if lock:
            lock.close()
        if slot.exists():
            age = (time.time() - slot.stat().st_mtime) / 3600
            print(f"{slot.name}: {busy}, {tree_size(slot) / 1024**3:.2f} GiB, last taken {age:.1f} h ago")


def install_shim():
    if SHIM.exists() and SHIM_MARK not in SHIM.read_text(errors="replace"):
        sys.exit(f"{SHIM} exists and is not a cargo-slot shim; leaving it alone.")
    SHIM.parent.mkdir(parents=True, exist_ok=True)
    SHIM.write_text(f"""#!/bin/sh
{SHIM_MARK}: installed by ops/cargo_slot.py install-shim.
# Inside a checkout that carries ops/cargo_slot.py, run cargo through a shared build-directory slot.
# Everywhere else, and for nested calls that already have a slot, run the next cargo on PATH unchanged.
self_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
real=
old_ifs=$IFS; IFS=:
for dir in $PATH; do
  [ -n "$dir" ] && [ -x "$dir/cargo" ] && ! [ "$dir" -ef "$self_dir" ] && ! [ "$dir/cargo" -ef "$self_dir/cargo" ] && {{ real=$dir/cargo; break; }}
done
IFS=$old_ifs
[ -n "$real" ] || {{ echo "cargo-slot shim: no other cargo on PATH" >&2; exit 127; }}
if [ -z "${{CARGO_BUILD_BUILD_DIR:-}}" ] && [ "${{CARGO_SLOT_DISABLE:-}}" != 1 ]; then
  d=$PWD
  while [ "$d" != / ]; do
    if [ -f "$d/ops/cargo_slot.py" ] && [ -e "$d/.git" ]; then
      exec python3 "$d/ops/cargo_slot.py" run -- "$real" "$@"
    fi
    d=$(dirname -- "$d")
  done
fi
exec "$real" "$@"
""")
    SHIM.chmod(0o755)
    found = shutil.which("cargo")
    print(f"Installed {SHIM}.")
    if found != str(SHIM):
        print(f"Warning: `cargo` resolves to {found}; put {SHIM.parent} first on PATH.", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["run", "status", "prune", "install-shim"])
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if args.action == "run":
        run(command)
    elif args.action == "install-shim":
        install_shim()
    elif args.action == "status":
        status(pool())
    else:
        prune(pool())


if __name__ == "__main__":
    main()
