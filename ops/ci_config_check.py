#!/usr/bin/env python3
"""Check GitHub workflow files for mistakes that failed CI on every run.

- Every required status check must be the literal `name:` of a job in a
  workflow that runs on pull requests. The overflow executor matches the raw
  YAML text, so a `${{ }}` name never satisfies a required check there.
- A step may set RUSTC_WRAPPER (or CARGO_BUILD_RUSTC_WRAPPER) to a command only
  after `command -v` finds it. An unconditional wrapper breaks every Rust build
  on a runner that lacks the tool.

`--live` also compares REQUIRED_CHECKS with the repository rulesets via `gh`.
"""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys

import yaml


ROOT = Path(__file__).resolve().parent.parent
REPOSITORY = "TogetherWeOwn/orvyn"
# Keep in step with the repository ruleset for main (checked by --live).
REQUIRED_CHECKS = ("Rust checks",)
WRAPPER_KEYS = ("RUSTC_WRAPPER", "CARGO_BUILD_RUSTC_WRAPPER")
WRAPPER_SET = re.compile(r"\b(?:%s)=['\"]?([^'\"\s>;|&()]+)" % "|".join(WRAPPER_KEYS))


def load(path):
    with open(path, encoding="utf-8") as handle:
        return yaml.safe_load(handle) or {}


def triggers(workflow):
    # PyYAML reads the bare key `on` as True.
    on = workflow.get("on", workflow.get(True))
    if isinstance(on, str):
        return {on}
    if isinstance(on, list):
        return set(on)
    return set(on or {})


def check_required_names(workflows, required=REQUIRED_CHECKS):
    errors = []
    literal = {}
    for path, workflow in workflows:
        for job_id, job in (workflow.get("jobs") or {}).items():
            name = str((job or {}).get("name") or job_id)
            if "${{" in name:
                hits = [check for check in required if check in name]
                if hits:
                    errors.append(
                        f"{path}: job `{job_id}` builds required check {hits[0]!r} from an expression "
                        f"({name!r}); use the literal name and handle the condition in `if:` or a step"
                    )
                continue
            if "pull_request" in triggers(workflow):
                literal.setdefault(name, []).append(f"{path}:{job_id}")
    for check in required:
        if check not in literal:
            errors.append(f"required check {check!r} is not the literal name of any pull request job")
        elif len(literal[check]) > 1:
            errors.append(f"required check {check!r} names several jobs: {', '.join(literal[check])}")
    return errors


def steps(workflow):
    for job_id, job in (workflow.get("jobs") or {}).items():
        for index, step in enumerate((job or {}).get("steps") or []):
            yield job_id, step.get("name") or step.get("uses") or f"step {index + 1}", step


def env_maps(workflow):
    yield "workflow env", workflow.get("env")
    for job_id, job in (workflow.get("jobs") or {}).items():
        yield f"job `{job_id}` env", (job or {}).get("env")
        for _, name, step in steps({"jobs": {job_id: job}}):
            yield f"job `{job_id}` step {name!r} env", step.get("env")


def check_wrappers(workflows):
    errors = []
    for path, workflow in workflows:
        for where, env in env_maps(workflow):
            for key in WRAPPER_KEYS:
                value = str((env or {}).get(key) or "")
                if value and not value.startswith("/") and "${{" not in value:
                    errors.append(f"{path}: {where} sets {key}={value} without checking it is installed")
        for job_id, name, step in steps(workflow):
            script = str(step.get("run") or "")
            for tool in WRAPPER_SET.findall(script):
                if tool.startswith(("/", "$")):
                    continue
                # The wrapper must sit behind the check: `if command -v x` or `command -v x ... &&`.
                guard = r"(?:\bif\s+command -v\s+{0}\b|\bcommand -v\s+{0}\b[^\n;|]*&&)".format(re.escape(tool))
                if not re.search(guard, script):
                    errors.append(
                        f"{path}: job `{job_id}` step {name!r} sets a Rust wrapper to {tool} "
                        f"without `command -v {tool}`"
                    )
    return errors


def live_required():
    rules = json.loads(subprocess.check_output(
        ["gh", "api", f"repos/{REPOSITORY}/rules/branches/main"], text=True
    ))
    return sorted(
        check["context"]
        for rule in rules
        if rule.get("type") == "required_status_checks"
        for check in rule["parameters"]["required_status_checks"]
    )


def workflow_files(root):
    folder = root / ".github" / "workflows"
    return sorted([*folder.glob("*.yml"), *folder.glob("*.yaml")])


def run(root=ROOT, live=False):
    workflows = [(path.relative_to(root), load(path)) for path in workflow_files(root)]
    errors = check_required_names(workflows) + check_wrappers(workflows)
    if live:
        actual = live_required()
        if actual != sorted(REQUIRED_CHECKS):
            errors.append(f"ruleset requires {actual}, ops/ci_config_check.py lists {sorted(REQUIRED_CHECKS)}")
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--live", action="store_true", help="also compare the required checks with GitHub")
    errors = run(live=parser.parse_args().live)
    for error in errors:
        print(f"ci-config: {error}", file=sys.stderr)
    if errors:
        sys.exit(1)
    print("CI workflow names and Rust wrappers passed.")


if __name__ == "__main__":
    main()
