import copy
import os
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch


MODULE = runpy.run_path(str(Path(__file__).with_name("pr-bundle.py")))
OPS = MODULE["bundle"].__globals__
MAIN = "a" * 40
MERGE = "b" * 40
HEAD = "c" * 40
TREE = "d" * 40
DIGEST = "sha256:" + "e" * 64
SLUG = "owner/repo"
NAME = f"workers-pr-42-2-{MERGE}"
REPO = {"id": 100}
PR = {"number": 42, "merged_at": "2026-12-04T12:00:00Z", "merge_commit_sha": MAIN,
      "base": {"ref": "main", "repo": REPO}, "head": {"ref": "topic", "sha": HEAD, "repo": REPO}}
RUN = {"id": 123, "event": "pull_request", "path": ".github/workflows/ci.yml",
       "head_sha": HEAD, "head_branch": "topic", "head_repository": REPO,
       "status": "completed", "conclusion": "success", "run_attempt": 2,
       "referenced_workflows": [{"path": f"{SLUG}/.github/workflows/rust-checks.yml@{MERGE}",
                                 "sha": MERGE, "ref": "refs/pull/42/merge"}]}
ARTIFACT = {"id": 456, "name": NAME, "expired": False, "digest": DIGEST,
            "workflow_run": {"id": 123, "head_sha": HEAD, "repository_id": 100, "head_repository_id": 100}}
ENDPOINTS = {
    f"commits/{MAIN}/pulls?per_page=30": [PR],
    f"actions/workflows/ci.yml/runs?event=pull_request&head_sha={HEAD}&status=success&per_page=10":
        {"workflow_runs": [RUN]},
    "actions/runs/123/attempts/2": RUN,
    f"git/commits/{MERGE}": {"parents": [{"sha": "f" * 40}, {"sha": HEAD}], "tree": {"sha": TREE}},
    f"actions/runs/123/artifacts?name={NAME}&per_page=30": {"artifacts": [ARTIFACT]},
    "actions/runs/123/attempts/2/jobs?per_page=30": {
        "jobs": [{"name": name, "run_attempt": 2, "conclusion": "success",
                  "steps": [{"name": step, "conclusion": "success"} for step in sorted(MODULE["BUNDLE_STEPS"])]
                  if name == "Rust checks" else []}
                 for name in sorted(MODULE["FULL_JOBS"])],
    },
}


class TestedPullRequestBundle(unittest.TestCase):
    def setUp(self):
        self.endpoints = copy.deepcopy(ENDPOINTS)
        env = patch.dict(os.environ, GITHUB_REPOSITORY=SLUG, GITHUB_REPOSITORY_ID="100", ARTIFACT_RUN_ID="123")
        api = patch.dict(OPS, api=self.endpoints.__getitem__)
        git = patch.object(MODULE["subprocess"], "check_output", return_value=TREE + "\n")
        for fixture in (env, api, git):
            fixture.start()
            self.addCleanup(fixture.stop)

    def test_squash_commit_reuses_tested_merge_tree(self):
        artifact, proof = OPS["bundle"](MAIN)
        self.assertEqual(artifact["id"], 456)
        for value in (MAIN, MERGE, TREE, "source run 123 attempt 2"):
            self.assertIn(value, proof)

    def test_other_tree_and_missing_workflow_provenance_require_a_full_run(self):
        commit = self.endpoints[f"git/commits/{MERGE}"]
        commit["tree"]["sha"] = "0" * 40
        self.assertIsNone(OPS["bundle"](MAIN))
        commit["tree"]["sha"] = TREE
        # A reusable workflow loaded from some other ref is not this PR checkout.
        self.endpoints["actions/runs/123/attempts/2"]["referenced_workflows"][0]["ref"] = "refs/heads/topic"
        self.assertIsNone(OPS["bundle"](MAIN))

    def test_failed_skipped_or_previously_run_jobs_are_insufficient(self):
        jobs = self.endpoints["actions/runs/123/attempts/2/jobs?per_page=30"]["jobs"]
        for job in jobs:
            for conclusion in ("skipped", "failure", "cancelled"):
                with self.subTest(job=job["name"], conclusion=conclusion):
                    job["conclusion"] = conclusion
                    self.assertIsNone(OPS["bundle"](MAIN))
            job.update(conclusion="success", run_attempt=1)
            with self.subTest(job=job["name"], attempt=1):
                self.assertIsNone(OPS["bundle"](MAIN))
            job["run_attempt"] = 2

    def test_skipped_smoke_or_upload_requires_a_full_run(self):
        jobs = self.endpoints["actions/runs/123/attempts/2/jobs?per_page=30"]["jobs"]
        gate = next(job for job in jobs if job["name"] == "Rust checks")
        for step in gate["steps"]:
            with self.subTest(step=step["name"]):
                step["conclusion"] = "skipped"
                self.assertIsNone(OPS["bundle"](MAIN))
                step["conclusion"] = "success"

    def test_fork_and_expired_artifact_require_a_full_run(self):
        artifact = self.endpoints[f"actions/runs/123/artifacts?name={NAME}&per_page=30"]["artifacts"][0]
        artifact["workflow_run"]["head_repository_id"] += 1
        self.assertIsNone(OPS["bundle"](MAIN))
        artifact["workflow_run"]["head_repository_id"] -= 1
        artifact["expired"] = True
        self.assertIsNone(OPS["bundle"](MAIN))

    def test_deploy_revalidates_specified_run_attempt_and_artifact(self):
        self.assertEqual(OPS["bundle"](MAIN, ARTIFACT)[0]["id"], 456)
        self.assertIsNone(OPS["bundle"](MAIN, ARTIFACT | {"name": NAME.replace("pr-42", "pr-43")}))
        self.assertIsNone(OPS["bundle"](MAIN, ARTIFACT | {"workflow_run": ARTIFACT["workflow_run"] | {"id": 789}}))


if __name__ == "__main__":
    unittest.main()
