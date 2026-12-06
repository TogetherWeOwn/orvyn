#!/usr/bin/env python3
"""Check the commits being pushed from this worktree."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import tomllib


ROOT = Path(__file__).resolve().parent.parent
CARGO = ["cargo", "+stable"]
WASM = "wasm32-unknown-unknown"
WASM_FLAGS = "-C target-feature=+simd128"
CONTROL = Path("workers/control")
REPAIR = Path("workers/par2-repair")
EGRESS = Path("workers/egress")
WORKERS = {CONTROL, REPAIR, EGRESS}
# Shared server tooling. Override the directory with T3_HANDOFF_BIN; a tool missing from it is looked up on PATH.
HANDOFF_BIN = Path(os.environ.get("T3_HANDOFF_BIN") or Path.home() / "t3-handoff" / "bin")


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def config(key, *options):
    result = subprocess.run(
        ["git", "config", *options, "--get", key], capture_output=True, check=False
    )
    if result.returncode == 1:
        return ""
    result.check_returncode()
    return os.fsdecode(result.stdout).rstrip("\n")


def install():
    previous = Path(os.fsdecode(git("rev-parse", "--path-format=absolute", "--git-path", "hooks")).rstrip("\n"))
    hooks = Path(os.fsdecode(git("rev-parse", "--absolute-git-dir")).rstrip("\n")) / "pre-push-hooks"
    if previous != hooks:
        if config("extensions.worktreeConfig", "--local", "--bool") != "true":
            if config("core.worktree", "--local") or config("core.bare", "--local", "--bool") == "true":
                raise ValueError("Move core.worktree or core.bare to the main worktree config before installing.")
            git("config", "--local", "extensions.worktreeConfig", "true")
        hooks.mkdir(exist_ok=True)
        if previous.is_dir():
            for hook in previous.iterdir():
                if hook.name != "pre-push" and not hook.name.endswith(".sample"):
                    link = hooks / hook.name
                    if not link.is_symlink():
                        link.symlink_to(hook)
        inherited = hooks / "pre-push.previous"
        if not inherited.is_symlink():
            inherited.symlink_to(previous / "pre-push")
    hook = hooks / "pre-push"
    hook.write_text(
        '#!/bin/sh\n'
        'if ! test -f ops/pre_push.py; then\n'
        '    echo "Update this branch from origin/main to get the required pre-push checks." >&2\n'
        '    exit 1\n'
        'fi\n'
        'exec python3 ops/pre_push.py --hook "$@" "$(dirname "$0")/pre-push.previous"\n'
    )
    hook.chmod(0o755)
    git("config", "--worktree", "core.hooksPath", str(hooks))
    print("Installed pre-push checks for this worktree.")


def run(*args, **kwargs):
    subprocess.run(args, check=True, **kwargs)


def handoff_tool(name):
    candidate = HANDOFF_BIN / name
    if candidate.is_file() and os.access(candidate, os.X_OK):
        return str(candidate)
    return shutil.which(name)


def server_busy():
    """True when t3-server-busy exits 0. A missing or failing tool (CI, other machines) means not busy."""
    tool = handoff_tool("t3-server-busy")
    if not tool:
        return False
    try:
        return subprocess.run([tool], capture_output=True, check=False).returncode == 0
    except OSError:
        return False


def require_clean(head):
    if git("rev-parse", "HEAD").strip().decode() != head or git("status", "--porcelain"):
        raise ValueError("Check out the commit you are pushing and commit or stash worktree changes.")


def main_base(remote, head):
    try:
        return git("merge-base", f"refs/remotes/{remote}/main", head).strip().decode()
    except subprocess.CalledProcessError:
        raise ValueError(f"Fetch {remote}/main before checking this branch.") from None


def changes_for_push(remote, refs, head):
    ranges = set()
    for update in refs.splitlines():
        local_ref, local_oid, remote_ref, old_oid = update.split()
        if local_ref == "(delete)":
            continue
        tip = git("rev-parse", "--verify", f"{local_oid}^{{commit}}").strip().decode()
        if old_oid != "0" * len(old_oid):
            try:
                base = git("rev-parse", "--verify", f"{old_oid}^{{commit}}").strip().decode()
            except subprocess.CalledProcessError:
                raise ValueError(f"Fetch {remote_ref} from {remote} before pushing it.") from None
        else:
            base = main_base(remote, tip)
        if remote_ref.startswith("refs/tags/") and tip == main_base(remote, tip):
            # Release tags can name an already published main commit.
            continue
        if tip != head:
            raise ValueError(f"Check out {local_ref} and push it separately so its contents can be tested.")
        ranges.add((base, tip))
    return ranges


def git_paths(*args):
    return {Path(os.fsdecode(path)) for path in git(*args, "-z", "--").split(b"\0") if path}


def dependents(graph, affected):
    affected = set(affected)
    while True:
        callers = {package for package, deps in graph.items() if affected & deps}
        if callers <= affected:
            return affected
        affected.update(callers)


def lock_changes(ranges):
    def packages(data):
        return {(p["name"], p["version"], p.get("source")): p for p in tomllib.loads(data)["package"]}

    current = packages(Path("Cargo.lock").read_text())
    names = set()
    for base, _ in ranges:
        old = packages(git("show", f"{base}:Cargo.lock").decode())
        names.update(key[0] for key in old.keys() | current.keys() if old.get(key) != current.get(key))
    return names


def plan_rust(paths, smoke, ranges):
    """Return the changed package names to lint and test, and the Workers to build."""
    lock_changed = Path("Cargo.lock") in paths
    global_rust = any(
        p in {Path("Cargo.toml"), Path("rust-toolchain"), Path("rust-toolchain.toml")}
        or p.parts[0] == ".cargo"
        for p in paths
    )
    vendor_paths = {p for p in paths if p.parts[0] == "vendor" and p.suffix.lower() != ".md"}
    rust_paths = {
        p for p in paths
        if p.parts[0] in {"crates", "workers"}
        and (p.suffix == ".rs" or p.name == "Cargo.toml"
             or p.parts[2:3] == ("fixtures",) or CONTROL / "ui" in p.parents)
    }
    if not (global_rust or lock_changed or vendor_paths or rust_paths):
        return [], (WORKERS if smoke else set())

    resolve = (lock_changed or bool(vendor_paths)) and not global_rust
    metadata = [*CARGO, "metadata", "--locked", "--format-version", "1"]
    if not resolve:
        metadata.append("--no-deps")
    meta = json.loads(subprocess.check_output(metadata))
    packages = {}
    consumers = {}
    member_dirs = {}
    for package in meta["packages"]:
        if package["id"] not in meta["workspace_members"]:
            continue
        directory = Path(package["manifest_path"]).parent.relative_to(ROOT)
        packages[directory] = package["name"]
        member_dirs[package["id"]] = directory
        consumers[directory] = {
            Path(dep["path"]).relative_to(ROOT) for dep in package["dependencies"]
            if dep.get("path") and Path(dep["path"]).is_relative_to(ROOT)
        }

    if global_rust:
        changed = set(packages)
    else:
        changed = {directory for directory in packages if any(directory in path.parents for path in rust_paths)}
    if resolve:
        changed_names = lock_changes(ranges) if lock_changed else set()
        seeds = {
            p["id"] for p in meta["packages"]
            if p["name"] in changed_names
            or any(Path(p["manifest_path"]).parent in (ROOT / path).parents for path in vendor_paths)
        }
        graph = {node["id"]: set(node["dependencies"]) for node in meta["resolve"]["nodes"]}
        changed.update(member_dirs[p] for p in dependents(graph, seeds) & member_dirs.keys())
    names = [packages[path] for path in sorted(changed)]
    return names, (WORKERS if smoke else dependents(consumers, changed) & WORKERS)


def check_packages(names):
    if not names:
        return
    selection = [arg for name in names for arg in ("-p", name)]
    run(*CARGO, "clippy", *selection, "--all-targets", "--locked", "--", "-D", "warnings")
    run(*CARGO, "clippy", *selection, "--all-targets", "--target", WASM, "--locked", "--", "-D", "warnings",
        env=dict(os.environ, RUSTFLAGS=WASM_FLAGS))
    run(*CARGO, "test", *selection, "--lib", "--locked")


def articles_build(env, optimize):
    flags = [] if optimize else ["--no-opt"]
    run("worker-build", "control", "--profile", "articles", "--out-dir", "articles-build", *flags,
        "--features", "articles-worker", cwd="workers", env=env)


def raw_control_builds(env):
    """Build Control's three modules without wasm-opt."""
    run("worker-build", "control", "--profile", "control", "--no-opt", cwd="workers", env=env)
    run("worker-build", "control", "--profile", "control", "--out-dir", "archive-build", "--no-opt",
        "--features", "archive-worker", cwd="workers", env=env)
    articles_build(env, optimize=False)


def optimize_bundle(bundle, env):
    """Rebuild one over-limit bundle with wasm-opt."""
    if bundle == CONTROL / "build":
        run("bash", "control/build-control.sh", "control", cwd="workers", env=env)
    elif bundle == CONTROL / "archive-build":
        run("bash", "control/build-control.sh", "archive", cwd="workers", env=env)
    elif bundle == CONTROL / "articles-build":
        articles_build(env, optimize=True)
    else:
        raise ValueError(f"{bundle} has no optimized build.")


def wasm_size(bundle):
    wasm = bundle / "index_bg.wasm"
    with wasm.open("rb") as stream:
        if stream.read(8) != b"\0asm\x01\0\0\0":
            raise ValueError(f"{wasm} is missing the Wasm module header.")
    return wasm, wasm.stat().st_size


def check_workers(workers, smoke):
    if not workers:
        return
    version = subprocess.check_output(["worker-build", "--version"], text=True).strip()
    if version != "0.9.0":
        raise ValueError("Install worker-build 0.9.0 as described in workers/control/OPERATIONS.md.")
    env = dict(os.environ, RUSTUP_TOOLCHAIN="stable", RUSTFLAGS=WASM_FLAGS)
    bundles = {}
    if CONTROL in workers:
        for feature in ("archive-worker", "articles-worker"):
            run(*CARGO, "clippy", "-p", "nzb-control-worker", "--features", feature,
                "--target", WASM, "--locked", "--", "-D", "warnings", env=env)
        # wasm-opt only shrinks a module, so a raw module under its limit passes without it.
        # CI repeats the optimized build and stays the size gate.
        raw_control_builds(env)
        # Match the raw Wasm limits in .github/workflows/worker-build.yml.
        bundles.update({CONTROL / "build": 5_000_000, CONTROL / "archive-build": 5_830_000,
                        CONTROL / "articles-build": 1_048_576})
    for worker in sorted(workers - {CONTROL}):
        run("worker-build", worker.name, "--release", "--no-opt", cwd="workers", env=env)
        bundles[worker / "build"] = None
    for bundle, limit in bundles.items():
        wasm, size = wasm_size(bundle)
        if limit is not None and size > limit:
            print(f"{wasm} is {size:,} bytes raw, over its {limit:,}-byte limit; running the wasm-opt build.",
                  flush=True)
            optimize_bundle(bundle, env)
            wasm, size = wasm_size(bundle)
            if size > limit:
                raise ValueError(f"{wasm} is {size:,} bytes and exceeds its {limit:,}-byte limit.")
        elif limit is not None:
            print(f"{wasm} is {size:,} bytes raw, within its {limit:,}-byte limit; skipping wasm-opt.",
                  flush=True)
        js = bundle / "index.js"
        if not js.stat().st_size:
            raise ValueError(f"{js} is empty.")
        run("node", "--check", str(js))
    if smoke:
        run("bash", "ops/workerd-smoke.sh", "--built")


def heavy(names, workers, smoke):
    check_packages(names)
    check_workers(workers, smoke)


def check_toolchain(workers):
    """Fail when this machine cannot run the heavy steps. Used to vet an offload box."""
    missing = [tool for tool in ("cargo", "rustup", "node", "worker-build") if not shutil.which(tool)]
    if missing:
        raise ValueError(f"Missing {', '.join(missing)}.")
    targets = subprocess.check_output(["rustup", "target", "list", "--installed"], text=True).split()
    if WASM not in targets:
        raise ValueError(f"Missing the {WASM} target.")
    if workers:
        version = subprocess.check_output(["worker-build", "--version"], text=True).strip()
        if version != "0.9.0":
            raise ValueError(f"worker-build is {version}, not 0.9.0.")


KEEPALIVE_SECONDS = 600
SESSION_MINUTES = 180
EXEC_SECONDS = 9000


def offload(head, names, workers, smoke):
    """Run the heavy steps in one Boat session. Return False when the box is unusable (nothing was checked)."""
    tool = handoff_tool("t3-boat-offload")
    if not tool:
        return False
    label = f"prepush-{head[:8]}-{os.getpid()}"
    workers_arg = ",".join(sorted(str(w) for w in workers))
    remote = ["python3", "ops/pre_push.py", "--heavy"]
    if names:
        remote += ["--packages", ",".join(names)]
    if workers_arg:
        remote += ["--workers", workers_arg]
    if smoke:
        remote.append("--smoke")
    probe = ["python3", "ops/pre_push.py", "--toolchain"]
    if workers_arg:
        probe += ["--workers", workers_arg]
    exec_args = [tool, "session", "exec", label, "--cwd", "src"]
    started = subprocess.run([tool, "session", "start", label, "--ttl-min", str(SESSION_MINUTES)], check=False)
    if started.returncode:
        return False
    stop = threading.Event()

    def keepalive():
        # The sweep deletes sessions idle for 30 minutes, and a long exec only counts as use when it starts.
        while not stop.wait(KEEPALIVE_SECONDS):
            subprocess.run([*exec_args, "--timeout", "60", "--", "true"], check=False,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    try:
        with tempfile.TemporaryDirectory() as scratch:
            source = Path(scratch) / "src"
            source.mkdir()
            # Send the verified commit, not the worktree with its target directory.
            archive = subprocess.Popen(["git", "archive", head], cwd=ROOT, stdout=subprocess.PIPE)
            try:
                run("tar", "-x", "-C", str(source), stdin=archive.stdout)
            finally:
                archive.stdout.close()
                archive.wait()
            if archive.returncode:
                raise ValueError("git archive failed.")
            if subprocess.run([tool, "session", "push", label, str(source)], check=False).returncode:
                return False
        if subprocess.run([*exec_args, "--timeout", "600", "--", *probe], check=False).returncode:
            return False
        thread = threading.Thread(target=keepalive, daemon=True)
        thread.start()
        run(*exec_args, "--timeout", str(EXEC_SECONDS), "--", *remote)
        return True
    finally:
        stop.set()
        subprocess.run([tool, "session", "delete", label], check=False)


def run_heavy(head, names, workers, smoke):
    if not (names or workers):
        return
    if server_busy():
        print("Server is busy; running the heavy checks in a Boat session.", flush=True)
        if offload(head, names, workers, smoke):
            return
        print("Boat offload is unavailable; running the heavy checks here.", flush=True)
    heavy(names, workers, smoke)


def check(head, ranges):
    if not ranges:
        return
    require_clean(head)
    paths = set()
    for base, tip in sorted(ranges):
        if base == tip:
            continue
        print(f"Pre-push range {base[:12]}..{tip[:12]}", flush=True)
        run("gitleaks", "git", "--no-banner", "--redact", "--log-opts", f"--full-history -m {base}..{tip}", ".")
        paths.update(git_paths("diff", "--name-only", "--no-renames", base, tip))

    run(*CARGO, "fmt", "--all", "--check")
    # Literal required-check names and guarded Rust wrappers; both failed every CI run.
    run("python3", "ops/ci_config_check.py")
    if any(p.parts[0] == ".github" or p.name in {"ci_config_check.py", "test_ci_config_check.py"} for p in paths):
        run("python3", "ops/test_ci_config_check.py")
    authorization = Path(".github/workflows/ops")
    if paths & {
        authorization / "test-production-authorization.py",
        authorization / "production-authorization.sh",
        authorization / "deploy.sh",
    }:
        # The release authorization unit tests have failed independently of Rust.
        run("python3", ".github/workflows/ops/test-production-authorization.py")
    smoke = any(
        (p.parts[0] == "workers" and p.suffix.lower() != ".md") or p == Path("ops/workerd-smoke.sh")
        for p in paths
    )
    if smoke:
        for path in sorted(paths):
            if path.parts[0] == "workers" and path.suffix in {".js", ".mjs"} and path.is_file():
                run("node", "--check", str(path))
    names, workers = plan_rust(paths, smoke, ranges)
    run_heavy(head, names, workers, smoke)
    require_clean(head)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--install", action="store_true", help="install the Git hook for this worktree")
    mode.add_argument("--hook", nargs=3, metavar=("REMOTE", "URL", "PREVIOUS"), help=argparse.SUPPRESS)
    mode.add_argument("--heavy", action="store_true", help=argparse.SUPPRESS)
    mode.add_argument("--toolchain", action="store_true", help=argparse.SUPPRESS)
    mode.add_argument("--base", help="compare HEAD with this commit instead of its origin/main merge base")
    parser.add_argument("--packages", default="", help=argparse.SUPPRESS)
    parser.add_argument("--workers", default="", help=argparse.SUPPRESS)
    parser.add_argument("--smoke", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    os.chdir(ROOT)
    if args.toolchain:
        check_toolchain({Path(w) for w in args.workers.split(",") if w})
        return
    if args.heavy:
        # Runs inside the offload session on the commit that was pushed there.
        heavy([n for n in args.packages.split(",") if n], {Path(w) for w in args.workers.split(",") if w},
              args.smoke)
        return
    if args.install:
        install()
        return
    if not os.environ.get("CARGO_BUILD_BUILD_DIR"):
        # Build in a shared slot instead of a per-worktree target/; see ops/cargo_slot.py.
        slot = [sys.executable, str(ROOT / "ops" / "cargo_slot.py"), "run", "--"]
        os.execv(sys.executable, [*slot, sys.executable, str(Path(__file__).resolve()), *sys.argv[1:]])
    started = time.monotonic()
    head = git("rev-parse", "HEAD").strip().decode()
    if args.hook:
        remote, url, previous = args.hook
        refs = sys.stdin.buffer.read()
        check(head, changes_for_push(remote, os.fsdecode(refs), head))
        if os.access(previous, os.X_OK):
            if subprocess.run([previous, remote, url], input=refs, check=False).returncode:
                raise ValueError("The previous pre-push hook failed.")
    else:
        base = git("rev-parse", "--verify", f"{args.base}^{{commit}}").strip().decode() if args.base else main_base("origin", head)
        check(head, {(base, head)})
    print(f"Pre-push checks passed in {time.monotonic() - started:.1f}s.", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Pre-push checks failed. {error}")
