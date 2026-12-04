"""Use Wrangler and Cloudflare response fixtures to exercise the read-only CLI."""

from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import check_worker_observability as checker


RELEASE = "a" * 40
PREVIOUS = "b" * 40
ACCOUNT = "c" * 32
DEPLOYMENT = "00000000-0000-0000-0000-000000000001"
VERSION = "00000000-0000-0000-0000-000000000002"
SCRIPTS = ("fixture-control", "fixture-articles", "fixture-parity", "fixture-egress")
WRANGLER = """
[observability]
enabled = true
head_sampling_rate = 1.0
redact_query_string = true

[observability.logs]
enabled = true
invocation_logs = false

[observability.traces]
enabled = true
head_sampling_rate = 0.05

[observability.issues]
enabled = true

[env.staging.observability.traces]
enabled = true
head_sampling_rate = 1.0
"""
SETTINGS = {
    "enabled": True,
    "head_sampling_rate": 1,
    "redact_query_string": True,
    "logs": {"enabled": True, "head_sampling_rate": 1, "invocation_logs": False, "persist": True},
    "traces": {"enabled": True, "head_sampling_rate": 0.05, "persist": True},
    "issues": {"enabled": True},
}


class WorkerObservabilityTest(unittest.TestCase):
    def setUp(self):
        self.payloads = {}
        self.reads = []
        self.configs = dict(zip(checker.CONFIGS, SCRIPTS, strict=True))
        for script in SCRIPTS:
            self.payloads[script] = {
                "deployments": {"deployments": [{
                    "id": DEPLOYMENT,
                    "versions": [{"version_id": VERSION, "percentage": 100}],
                }]},
                f"versions/{VERSION}": {"id": VERSION, "annotations": {"workers/tag": RELEASE}},
                "settings": {"observability": deepcopy(SETTINGS)},
            }

    def git(self, args, **kwargs):
        git, command, pinned = args
        self.assertEqual((git, command), ("git", "show"))
        release, path = pinned.split(":", 1)
        self.assertEqual(release, RELEASE)
        return subprocess.CompletedProcess(args, 0, stdout=f'name = "{self.configs[path]}"\n{WRANGLER}')

    def request(self, url, *, method, headers, timeout):
        self.assertEqual(method, "GET")
        self.assertEqual(headers, {"Authorization": "Bearer fixture-token"})
        prefix = f"{checker.cloud.API}/accounts/{ACCOUNT}/workers/scripts/"
        self.assertTrue(url.startswith(prefix))
        script, endpoint = url.removeprefix(prefix).split("/", 1)
        self.reads.append((script, endpoint))
        return 200, {}, json.dumps({"success": True, "result": self.payloads[script][endpoint]})

    def run_check(self, request=None):
        stdout, stderr = StringIO(), StringIO()
        with tempfile.TemporaryDirectory() as directory:
            credentials = Path(directory) / "read.env"
            credentials.write_text(f"CLOUDFLARE_ACCOUNT_ID={ACCOUNT}\nCLOUDFLARE_API_TOKEN=fixture-token\n")
            with (
                patch.object(checker.subprocess, "run", side_effect=self.git) as git,
                patch.object(checker.cloud, "request", side_effect=request or self.request),
                redirect_stdout(stdout),
                redirect_stderr(stderr),
            ):
                code = checker.main(["--release", RELEASE, "--token-env", str(credentials)])
            self.assertEqual(git.call_count, 4)
        self.assertEqual(len(stdout.getvalue().splitlines()), 1)
        return code, stdout.getvalue(), stderr.getvalue()

    def test_all_four_workers_match_pinned_production_settings(self):
        code, stdout, stderr = self.run_check()
        self.assertEqual(code, 0)
        self.assertIn(f"PASS 4/4 Workers match observability settings for release {RELEASE}", stdout)
        self.assertEqual(stderr, "")
        for script in SCRIPTS:
            self.assertEqual([path for name, path in self.reads if name == script], [
                "deployments", f"versions/{VERSION}", "settings", "deployments",
            ])

    def test_missing_retention_flag_fails(self):
        del self.payloads[SCRIPTS[1]]["settings"]["observability"]["logs"]["persist"]
        code, stdout, stderr = self.run_check()
        self.assertEqual(code, 1)
        self.assertIn("FAIL 3/4", stdout)
        self.assertIn(f"{SCRIPTS[1]}: observability.logs.persist missing", stderr)

    def test_missing_observability_object_fails(self):
        self.payloads[SCRIPTS[1]]["settings"] = {}
        code, stdout, stderr = self.run_check()
        self.assertEqual(code, 1)
        self.assertIn("FAIL 3/4", stdout)
        self.assertIn(f"{SCRIPTS[1]}: observability.enabled missing", stderr)
        self.assertIn(f"{SCRIPTS[1]}: observability.traces.persist missing", stderr)

    def test_wrong_sampling_rate_fails(self):
        self.payloads[SCRIPTS[2]]["settings"]["observability"]["traces"]["head_sampling_rate"] = 1
        code, stdout, stderr = self.run_check()
        self.assertEqual(code, 1)
        self.assertIn("FAIL 3/4", stdout)
        self.assertIn("observability.traces.head_sampling_rate expected 0.05, got 1", stderr)

    def test_stale_serving_version_fails_even_with_matching_settings(self):
        self.payloads[SCRIPTS[3]][f"versions/{VERSION}"]["annotations"]["workers/tag"] = PREVIOUS
        code, stdout, stderr = self.run_check()
        self.assertEqual(code, 1)
        self.assertIn("FAIL 3/4", stdout)
        self.assertIn(f"{SCRIPTS[3]}: serving version release tag {PREVIOUS}, expected {RELEASE}", stderr)

    def test_version_detail_with_wrong_id_fails(self):
        self.payloads[SCRIPTS[3]][f"versions/{VERSION}"]["id"] = VERSION.replace("2", "3")
        code, stdout, stderr = self.run_check()
        self.assertEqual(code, 1)
        self.assertIn("FAIL 3/4", stdout)
        self.assertIn(f"{SCRIPTS[3]}: version detail does not match the serving version ID", stderr)

    def test_api_failure_on_one_worker_fails_without_exposing_response(self):
        def request(url, **kwargs):
            if url.endswith(f"/{SCRIPTS[0]}/settings"):
                return 200, {}, json.dumps({"success": False, "errors": [{"message": "private details"}]})
            return self.request(url, **kwargs)

        code, stdout, stderr = self.run_check(request)
        self.assertEqual(code, 1)
        self.assertIn("FAIL 3/4", stdout)
        self.assertEqual(stderr, f"{SCRIPTS[0]}: Cloudflare request failed\n")

    def test_split_traffic_fails(self):
        versions = self.payloads[SCRIPTS[0]]["deployments"]["deployments"][0]["versions"]
        versions[0]["percentage"] = 99
        versions.append({"version_id": VERSION.replace("2", "3"), "percentage": 1})
        code, stdout, stderr = self.run_check()
        self.assertEqual(code, 1)
        self.assertIn("FAIL 3/4", stdout)
        self.assertIn("expected one serving version at 100%", stderr)

    def test_deployment_change_during_settings_reads_fails(self):
        def request(url, **kwargs):
            if url.endswith(f"/{SCRIPTS[0]}/settings"):
                self.payloads[SCRIPTS[0]]["deployments"]["deployments"][0]["id"] = DEPLOYMENT.replace("1", "3")
            return self.request(url, **kwargs)

        code, stdout, stderr = self.run_check(request)
        self.assertEqual(code, 1)
        self.assertIn("FAIL 3/4", stdout)
        self.assertIn("serving deployment changed during the check", stderr)


if __name__ == "__main__":
    unittest.main()
