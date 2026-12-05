import copy
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch


MODULE = runpy.run_path(str(Path(__file__).with_name("green-run.py")))
OPS = MODULE["find"].__globals__
SLUG = "owner/repo"
MERGE, OLD, HEAD, BASE, TREE = ("a" * 40, "b" * 40, "c" * 40, "d" * 40, "e" * 40)
ENV = {"GITHUB_REPOSITORY": SLUG, "GITHUB_RUN_ID": "9", "GITHUB_RUN_ATTEMPT": "1",
       "GITHUB_SHA": MERGE, "HEAD_SHA": HEAD}
RUN = {"id": 7, "head_sha": HEAD, "path": ".github/workflows/ci.yml", "run_attempt": 1,
       "referenced_workflows": [{"path": f"{SLUG}/.github/workflows/rust-checks.yml@{OLD}", "sha": OLD}]}


def jobs(name="Rust checks", conclusion="success", step="success"):
    return {"jobs": [{"name": name, "conclusion": conclusion,
                      "steps": [{"name": "Require preflight and build results", "conclusion": step}]}]}


RUNS = f"actions/workflows/ci.yml/runs?event=pull_request&head_sha={HEAD}&status=success&per_page=20"
ENDPOINTS = {
    RUNS: {"workflow_runs": [RUN]},
    f"git/commits/{OLD}": {"tree": {"sha": TREE}, "parents": [{"sha": BASE}, {"sha": HEAD}]},
    "actions/runs/7/attempts/1/jobs?per_page=50": jobs(),
    "actions/runs/9/attempts/1": {"conclusion": "success"},
    "actions/runs/9/attempts/1/jobs?per_page=50": jobs(),
}


class GreenRun(unittest.TestCase):
    def setUp(self):
        self.endpoints = copy.deepcopy(ENDPOINTS)
        patcher = patch.dict(OPS, {"api": lambda endpoint: self.endpoints[endpoint]})
        patcher.start()
        self.addCleanup(patcher.stop)

    def find(self, **env):
        return MODULE["find"]({**ENV, **env}, TREE, [BASE, HEAD])

    def test_rerun_reuses_its_passed_attempt(self):
        self.assertIn("Run 9 attempt 1", self.find(GITHUB_RUN_ATTEMPT="2"))

    def test_rerun_after_failure_does_not_reuse(self):
        self.endpoints["actions/runs/9/attempts/1"] = {"conclusion": "failure"}
        self.endpoints[RUNS] = {"workflow_runs": []}
        self.assertIsNone(self.find(GITHUB_RUN_ATTEMPT="2"))

    def test_new_run_reuses_same_merge_content(self):
        self.assertIn("Run 7 attempt 1", self.find())

    def test_moved_base_or_tree_runs_again(self):
        for commit in ({"tree": {"sha": "f" * 40}, "parents": [{"sha": BASE}, {"sha": HEAD}]},
                       {"tree": {"sha": TREE}, "parents": [{"sha": "f" * 40}, {"sha": HEAD}]}):
            with self.subTest(commit=commit):
                self.endpoints[f"git/commits/{OLD}"] = commit
                self.assertIsNone(self.find())

    def test_draft_docs_or_failed_checks_are_not_green(self):
        for result in (jobs("Rust checks (runs when ready)"), jobs(conclusion="skipped"), jobs(step="skipped")):
            with self.subTest(result=result):
                self.endpoints["actions/runs/7/attempts/1/jobs?per_page=50"] = result
                self.assertIsNone(self.find())

    def test_other_workflows_and_heads_are_ignored(self):
        for change in ({"path": ".github/workflows/other.yml"}, {"head_sha": "f" * 40},
                       {"referenced_workflows": []}, {"id": 9}):
            with self.subTest(change=change):
                self.endpoints[RUNS] = {"workflow_runs": [{**RUN, **change}]}
                self.assertIsNone(self.find())


if __name__ == "__main__":
    unittest.main()
