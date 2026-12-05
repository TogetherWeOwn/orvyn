"""Decide which pull request checks a diff can affect.

Reads NUL-separated changed paths on stdin and `cargo metadata --no-deps`
JSON from the file named by the first argument. Prints GitHub step outputs:

  rust     any heavy check runs
  workers  build the Worker components and run the workerd smoke
  packages "workspace", "none", or the space-separated workspace packages to test
  tooling  run the Python release tooling tests

A path that is not documentation, tooling or inside a workspace package
selects the whole suite.
"""
import json
import os
import re
import sys


DOCS = re.compile(r"(^docs/|\.(md|markdown)$|^ops/(prodproof|rum-matrix)/)", re.IGNORECASE)
# Checked by the tooling tests, the secret scan or nothing that builds Rust.
TOOLING = re.compile(
    r"^(tools/|\.github/workflows/ops/|\.github/scripts/|\.githooks/|ops/[^/]+\.(py|mjs|sql)$"
    r"|\.gitleaks\.toml$|\.gitleaksignore$|\.gitignore$)"
)


def package_dirs(metadata, root):
    dirs = {}
    for package in metadata["packages"]:
        path = os.path.relpath(os.path.dirname(package["manifest_path"]), root)
        dirs[path.replace(os.sep, "/") + "/"] = package["name"]
    return dirs


def dependents(metadata, root):
    """Map each workspace package to the workspace packages that depend on it."""
    by_dir = {os.path.dirname(p["manifest_path"]): p["name"] for p in metadata["packages"]}
    users = {name: set() for name in by_dir.values()}
    for package in metadata["packages"]:
        for dependency in package["dependencies"]:
            target = by_dir.get(dependency.get("path") or "")
            if target and target != package["name"]:
                users[target].add(package["name"])
    return users


def scope(paths, metadata, root):
    dirs = package_dirs(metadata, root)
    changed, tooling = set(), False
    for path in paths:
        if DOCS.search(path):
            continue
        if TOOLING.search(path):
            tooling = True
            continue
        owner = max((d for d in dirs if path.startswith(d)), key=len, default=None)
        if owner is None:
            return {"rust": True, "workers": True, "packages": "workspace", "tooling": True}
        changed.add(dirs[owner])

    # The release tooling tests also read the Worker Wrangler configs.
    tooling = tooling or bool(changed)
    users = dependents(metadata, root)
    affected, pending = set(), list(changed)
    while pending:
        name = pending.pop()
        if name not in affected:
            affected.add(name)
            pending.extend(users[name])
    return {
        "rust": bool(affected) or tooling,
        "workers": bool(affected),
        "packages": " ".join(sorted(affected)) or "none",
        "tooling": tooling,
    }


def main():
    with open(sys.argv[1]) as source:
        metadata = json.load(source)
    paths = [p for p in sys.stdin.read().split("\0") if p]
    result = scope(paths, metadata, metadata["workspace_root"])
    for key, value in result.items():
        print(f"{key}={str(value).lower() if isinstance(value, bool) else value}")


if __name__ == "__main__":
    main()
