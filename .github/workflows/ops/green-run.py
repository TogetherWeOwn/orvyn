"""Find a passed Rust checks result for the exact pull request merge commit.

A rerun keeps the merge commit of its first attempt. A new run for the same
head (reopen, ready again) tests the same content when GitHub's merge commit
has the same parents and tree. Either way the earlier attempt must have
passed the protected Rust checks job, not just a draft or docs-only run.
"""
import json
import os
import re
import subprocess
import sys


SHA = re.compile(r"[0-9a-f]{40}")


def api(endpoint):
    repo = os.environ["GITHUB_REPOSITORY"]
    return json.loads(subprocess.check_output(
        ["gh", "api", f"repos/{repo}/{endpoint}"], text=True, timeout=8,
    ))


def checks_passed(run_id, attempt):
    jobs = api(f"actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=50")["jobs"]
    return any(
        job["name"] == "Rust checks" and job["conclusion"] == "success"
        and any(step["name"] == "Require preflight and build results"
                and step["conclusion"] == "success" for step in job["steps"])
        for job in jobs
    )


def merge_commit(run, repo):
    prefix = f"{repo}/.github/workflows/rust-checks.yml@"
    for workflow in run.get("referenced_workflows") or []:
        sha = workflow["path"].removeprefix(prefix)
        if workflow["path"].startswith(prefix) and SHA.fullmatch(sha) and workflow.get("sha") == sha:
            return sha
    return None


def same_content(sha, merge, tree, parents):
    if sha == merge:
        return True
    commit = api(f"git/commits/{sha}")
    return commit["tree"]["sha"] == tree and [p["sha"] for p in commit["parents"]] == parents


def find(env, tree, parents):
    repo, run_id = env["GITHUB_REPOSITORY"], int(env["GITHUB_RUN_ID"])
    merge, head = env["GITHUB_SHA"], env["HEAD_SHA"]
    for attempt in range(int(env["GITHUB_RUN_ATTEMPT"]) - 1, 0, -1):
        if api(f"actions/runs/{run_id}/attempts/{attempt}")["conclusion"] == "success" \
                and checks_passed(run_id, attempt):
            return f"Run {run_id} attempt {attempt} passed Rust checks for merge commit {merge}."

    runs = api(f"actions/workflows/ci.yml/runs?event=pull_request&head_sha={head}"
               f"&status=success&per_page=20")["workflow_runs"]
    for run in runs:
        if run["id"] == run_id or run["head_sha"] != head or run["path"] != ".github/workflows/ci.yml":
            continue
        sha = merge_commit(run, repo)
        if sha and same_content(sha, merge, tree, parents) and checks_passed(run["id"], run["run_attempt"]):
            return (f"Run {run['id']} attempt {run['run_attempt']} passed Rust checks for merge commit "
                    f"{sha}: tree {tree}, parents {' '.join(parents)}.")
    return None


def main():
    merge = os.environ["GITHUB_SHA"]
    try:
        tree = subprocess.check_output(["git", "rev-parse", f"{merge}^{{tree}}"], text=True).strip()
        parents = subprocess.check_output(["git", "rev-parse", f"{merge}^1", f"{merge}^2"], text=True).split()
        proof = find(os.environ, tree, parents)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(f"::warning::Earlier run metadata unavailable ({type(error).__name__})", file=sys.stderr)
        proof = None
    if proof:
        print(proof)
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"proof={proof}", file=output)
    else:
        print("No passed run for this merge commit.")


if __name__ == "__main__":
    main()
