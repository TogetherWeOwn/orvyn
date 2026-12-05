#!/usr/bin/env python3
"""Unit tests for ops/ci_config_check.py and the CI steps it protects."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ci_config_check as check  # noqa: E402


def workflow(text):
    return [(Path("ci.yml"), yaml.safe_load(text))]


PR_JOB = """
on:
  pull_request:
jobs:
  rust:
    name: {name}
    runs-on: ubuntu-latest
    steps:
      - run: {run}
"""


class RequiredNames(unittest.TestCase):
    def errors(self, name, run="true"):
        return check.check_required_names(workflow(PR_JOB.format(name=name, run=run)))

    def test_literal_name_passes(self):
        self.assertEqual(self.errors("Rust checks"), [])

    def test_expression_name_fails(self):
        name = "${{ github.event.pull_request.draft && 'Rust checks (runs when ready)' || 'Rust checks' }}"
        errors = self.errors(repr(name))
        self.assertTrue(any("from an expression" in error for error in errors), errors)

    def test_missing_required_check_fails(self):
        errors = self.errors("Something else")
        self.assertEqual(errors, ["required check 'Rust checks' is not the literal name of any pull request job"])

    def test_name_outside_pull_request_workflow_fails(self):
        text = PR_JOB.format(name="Rust checks", run="true").replace("pull_request:", "push:")
        self.assertTrue(check.check_required_names(workflow(text)))

    def test_job_id_counts_when_unnamed(self):
        text = "on: [pull_request]\njobs:\n  Rust checks:\n    runs-on: x\n"
        self.assertEqual(check.check_required_names(workflow(text)), [])


class Wrappers(unittest.TestCase):
    def errors(self, run):
        return check.check_wrappers(workflow(PR_JOB.format(name="Rust checks", run=f"|\n          {run}")))

    def test_unconditional_wrapper_fails(self):
        self.assertTrue(self.errors("echo 'RUSTC_WRAPPER=sccache' >> \"$GITHUB_ENV\""))

    def test_guarded_wrapper_passes(self):
        self.assertEqual(
            self.errors("if command -v sccache >/dev/null; then echo 'RUSTC_WRAPPER=sccache' >> \"$GITHUB_ENV\"; fi"),
            [],
        )

    def test_unused_command_check_fails(self):
        self.assertTrue(self.errors("command -v sccache || true; echo 'RUSTC_WRAPPER=sccache' >> \"$GITHUB_ENV\""))

    def test_and_guard_passes(self):
        self.assertEqual(self.errors("command -v sccache >/dev/null && echo 'RUSTC_WRAPPER=sccache' >> \"$GITHUB_ENV\""), [])

    def test_one_line_guard_passes(self):
        self.assertEqual(
            self.errors("if command -v sccache >/dev/null; then export RUSTC_WRAPPER=sccache; fi"), [])

    def test_env_wrapper_fails(self):
        text = "on: [pull_request]\nenv:\n  RUSTC_WRAPPER: sccache\njobs: {}\n"
        self.assertTrue(check.check_wrappers(workflow(text)))

    def test_cargo_build_wrapper_fails(self):
        self.assertTrue(self.errors("export CARGO_BUILD_RUSTC_WRAPPER=sccache"))


class Repository(unittest.TestCase):
    def test_repository_workflows_pass(self):
        self.assertEqual(check.run(), [])


class RecordBundle(unittest.TestCase):
    """Runs the 'Record tested Worker bundle selection' script from ci.yml."""

    @classmethod
    def setUpClass(cls):
        ci = check.load(check.ROOT / ".github/workflows/ci.yml")
        cls.script = next(
            step["run"] for step in ci["jobs"]["rust"]["steps"]
            if step.get("name") == "Record tested Worker bundle selection"
        )

    def record(self, **env):
        with tempfile.TemporaryDirectory() as temp:
            base = {
                "PATH": os.environ["PATH"], "RUNNER_TEMP": temp,
                "GITHUB_OUTPUT": f"{temp}/output", "GITHUB_STEP_SUMMARY": f"{temp}/summary",
                "GITHUB_EVENT_NAME": "push", "GITHUB_SHA": "a" * 40,
                "GITHUB_RUN_ID": "7", "GITHUB_RUN_ATTEMPT": "1", "FULL": "success",
                "FULL_ARTIFACT": "42", "FULL_DIGEST": "sha256:" + "b" * 64,
            }
            # GitHub runs `run:` scripts with `bash -eo pipefail`.
            return subprocess.run(
                ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", self.script],
                env={**base, **env}, capture_output=True, text=True, check=False,
            )

    def test_complete_upload_outputs_pass(self):
        result = self.record()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_missing_digest_names_the_output(self):
        result = self.record(FULL_DIGEST="")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("artifact digest is missing", result.stdout)

    def test_reused_bundle_passes(self):
        result = self.record(FULL="skipped", PROOF="same tree", PR_ARTIFACT="43",
                             PR_DIGEST="sha256:" + "c" * 64, PR_RUN="8")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_missing_reused_run_names_the_output(self):
        result = self.record(FULL="skipped", PROOF="same tree", PR_ARTIFACT="43",
                             PR_DIGEST="sha256:" + "c" * 64, PR_RUN="")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("source run is missing", result.stdout)

    def test_missing_artifact_id_names_the_output(self):
        result = self.record(FULL_ARTIFACT="")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("artifact ID is missing", result.stdout)


if __name__ == "__main__":
    unittest.main()
