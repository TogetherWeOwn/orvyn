"""Find or verify an immutable Worker bundle from a full, same-tree PR run."""
import json
import os
import re
import subprocess
import sys


SHA = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
FULL_JOBS = {
    "Rust checks", "Rust preflight",
    "Full suite / Native Rust",
    "Full suite / WebAssembly lint and tests",
    "Full suite / Control / Build Worker component",
    "Full suite / Archive / Build Worker component",
    "Full suite / Articles, PAR2 and egress / Build Worker component",
}
FULL_STEPS = {
    # Main runs its own audit even when it reuses a PR bundle.
    "Rust preflight": {"Scan for secrets", "Format", "Lint native Rust"},
    # A pull request that tested only its affected packages is not a full suite.
    "Full suite / Native Rust": {"Test"},
    "Full suite / WebAssembly lint and tests": {"Lint WebAssembly", "Run WebAssembly tests"},
    "Rust checks": {"Run workerd smoke", "Save tested Worker builds"},
}


def api(endpoint):
    repo = os.environ["GITHUB_REPOSITORY"]
    return json.loads(subprocess.check_output(
        ["gh", "api", f"repos/{repo}/{endpoint}"], text=True, timeout=8,
    ))


def merged_pr(commit, repo_id):
    for pr in api(f"commits/{commit}/pulls?per_page=30"):
        if (pr["merge_commit_sha"] == commit and pr["merged_at"]
                and pr["base"]["ref"] == "main" and pr["base"]["repo"]["id"] == repo_id
                and (pr["head"]["repo"] or {}).get("id") == repo_id
                and SHA.fullmatch(pr["head"]["sha"])):
            return pr
    return None


def tested_commit(run, pr, tree, repo_id, repo):
    head = pr["head"]
    if (run["event"] != "pull_request" or run["path"] != ".github/workflows/ci.yml"
            or run["head_sha"] != head["sha"] or run["head_branch"] != head["ref"]
            or (run["head_repository"] or {}).get("id") != repo_id
            or run["status"] != "completed" or run["conclusion"] != "success"):
        return None

    # GitHub records the resolution of the local reusable workflow to the
    # caller's merge commit. Read that SHA from GitHub, never from an upload.
    prefix = f"{repo}/.github/workflows/rust-checks.yml@"
    for workflow in run["referenced_workflows"]:
        sha = workflow["sha"]
        if (not SHA.fullmatch(sha) or workflow["path"] != prefix + sha
                or workflow.get("ref") != f"refs/pull/{pr['number']}/merge"):
            continue
        commit = api(f"git/commits/{sha}")
        parents = commit["parents"]
        if len(parents) == 2 and parents[1]["sha"] == head["sha"] and commit["tree"]["sha"] == tree:
            return sha
    return None


def complete_attempt(run):
    attempt = run["run_attempt"]
    jobs = api(f"actions/runs/{run['id']}/attempts/{attempt}/jobs?per_page=30")["jobs"]
    passed = {job["name"]: job for job in jobs
              if job["run_attempt"] == attempt and job["conclusion"] == "success"}
    return FULL_JOBS <= passed.keys() and all(
        required <= {step["name"] for step in passed[job]["steps"] if step["conclusion"] == "success"}
        for job, required in FULL_STEPS.items()
    )


def valid_artifact(artifact, name, run, repo_id):
    source = artifact["workflow_run"]
    return (
        artifact["name"] == name and not artifact["expired"]
        and DIGEST.fullmatch(artifact["digest"] or "") and source
        and source["id"] == run["id"] and source["head_sha"] == run["head_sha"]
        and source["repository_id"] == source["head_repository_id"] == repo_id
    )


def bundle(commit, selected=None):
    repo = os.environ["GITHUB_REPOSITORY"]
    repo_id = int(os.environ["GITHUB_REPOSITORY_ID"])
    pr = merged_pr(commit, repo_id)
    if pr is None:
        return None
    tree = subprocess.check_output(["git", "rev-parse", f"{commit}^{{tree}}"], text=True).strip()

    if selected:
        # Production rechecks the exact attempt even if the PR run was
        # subsequently rerun. The selected ID and release digest are immutable.
        name = re.fullmatch(r"workers-pr-([1-9][0-9]*)-([1-9][0-9]*)-[0-9a-f]{40}", selected["name"])
        if not name or int(name[1]) != pr["number"]:
            return None
        run_id = int(os.environ["ARTIFACT_RUN_ID"])
        runs = [api(f"actions/runs/{run_id}/attempts/{name[2]}")]
    else:
        head = pr["head"]["sha"]
        runs = api(f"actions/workflows/ci.yml/runs?event=pull_request&head_sha={head}&status=success&per_page=10")["workflow_runs"]

    for run in runs:
        sha = tested_commit(run, pr, tree, repo_id, repo)
        if not sha:
            continue
        name = f"workers-pr-{pr['number']}-{run['run_attempt']}-{sha}"
        artifacts = ([selected] if selected else
                     api(f"actions/runs/{run['id']}/artifacts?name={name}&per_page=30")["artifacts"])
        for artifact in artifacts:
            if valid_artifact(artifact, name, run, repo_id) and complete_attempt(run):
                # The tested tree is the same tree checked above from the merge commit API.
                proof = (f"Main commit {commit}, tree {tree}; PR #{pr['number']} tested commit {sha}, "
                         f"tree {tree}; source run {run['id']} attempt {run['run_attempt']}.")
                return artifact, proof
    return None


def main():
    commit = os.environ["GITHUB_SHA"]
    verifying = len(sys.argv) > 1
    try:
        selected = api(f"actions/artifacts/{int(sys.argv[1])}") if verifying else None
        result = bundle(commit, selected)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(f"::warning::PR bundle metadata unavailable ({type(error).__name__})", file=sys.stderr)
        result = None

    if verifying:
        if result is None or result[0]["digest"] != f"sha256:{os.environ['ARTIFACT_DIGEST'].removeprefix('sha256:')}":
            sys.exit("::error::The selected PR bundle failed provenance or digest verification")
        print(result[1])
    elif result:
        artifact, proof = result
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"artifact={artifact['id']}", f"digest={artifact['digest']}",
                  f"run={artifact['workflow_run']['id']}", f"proof={proof}", sep="\n", file=output)
    else:
        print("No matching PR bundle. Running the full suite.")


if __name__ == "__main__":
    main()
