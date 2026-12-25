from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import cloud
import deployment
import prodproof
import target
from test_prodproof import FakeWorld


class WatchTest(unittest.TestCase):
    JOBS = {"queue": [], "queue_total": 0, "history": [{"id": "job-1"}], "history_total": 7}

    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))
        self.world = FakeWorld(deployment.load("staging"))
        self.world.graphql = lambda query, variables: {"viewer": {"accounts": [{"workersInvocationsAdaptive": [
            {"dimensions": {"scriptName": self.world.plan.control, "status": "success"}, "sum": {"requests": 5}}]}]}}
        self.sent, self.jobs = [], {"/api/jobs": self.JOBS, "/downloads/api/jobs": self.JOBS}

    def respond(self, url, method, body, headers):
        path = url.removeprefix("https://control.example")
        self.sent.append((path, headers["X-API-Key"]))
        kind = "text/html" if path in ("/", "/downloads/") else "application/json"
        answers = {"/api?mode=version": {"version": "1"}, "/api?mode=queue": {"queue": {"slots": []}},
                   "/api/media-client": {"api_path": "/api"}, **self.jobs}
        if isinstance(answer := answers.get(path), Exception):
            raise answer
        return 200, {"Content-Type": kind}, json.dumps(answer).encode()

    def watch(self):
        settings = {"url": "https://control.example", "access_client_id": "client-id",
                    "access_client_secret": "client-secret", "api_keys": ["watch-api-key"]}
        with tempfile.TemporaryDirectory() as tmp:
            output = io.StringIO()
            with (patch.object(deployment, "operator", return_value={"cloudflare": {}, "targets": {"staging": settings}}),
                  patch.object(prodproof.cloud_api, "Cloudflare", return_value=self.world),
                  patch.object(target, "request", self.respond), redirect_stdout(output)):
                status = prodproof.main(["watch", "--target", "staging", "--minutes", "0", "--out", tmp])
            return status, json.loads((Path(tmp) / "receipt.json").read_text()), output.getvalue()

    def test_a_healthy_target_is_probed_at_both_mounts(self):
        status, receipt, output = self.watch()
        self.assertEqual(status, 0, output)
        self.assertEqual(receipt["watch"]["probe_failures"], [])
        self.assertEqual({path for path, _ in self.sent},
                         {"/", "/downloads/", "/api?mode=version", "/api?mode=queue", "/api/media-client",
                          "/api/jobs", "/downloads/api/jobs"})

    def test_no_credentials_are_sent_before_the_target_is_proven_ours(self):
        def refuse(*_):
            raise cloud.HttpError("GET", "https://api.cloudflare.com/client/v4/workers/domains", 403)
        for name, answer, reason in (("domains", lambda service: {"moved.example"}, "not a custom domain"),
                                     ("bindings", lambda script: {"DB": "other"}, "different database or bucket"),
                                     ("domains", refuse, "HTTP 403")):
            with self.subTest(reason=reason), patch.object(self.world, name, answer):
                self.sent.clear()
                status, receipt, output = self.watch()
                self.assertEqual(self.sent, [])
                self.assertEqual(status, 1)
                self.assertEqual(receipt["failure"]["step"], "watch")
                self.assertIn(reason, receipt["failure"]["reason"])
                self.assertIn("FAIL prodproof watch staging", output)

    def test_a_broken_jobs_answer_fails_the_watch_at_the_mount_that_gave_it(self):
        for mount in ("", "/downloads"):
            for answer in (cloud.HttpError("GET", "https://control.example/api/jobs", 500), {}, [],
                           {**self.JOBS, "queue": None}, {**self.JOBS, "history": {}},
                           {**self.JOBS, "history_total": "7"}):
                with self.subTest(mount=mount, answer=answer), \
                        patch.dict(self.jobs, {f"{mount}/api/jobs": answer}):
                    status, receipt, _ = self.watch()
                    self.assertEqual(status, 1)
                    [probe] = receipt["watch"]["probe_failures"]
                    [problem] = probe["problems"]
                    self.assertTrue(problem.startswith(f"{mount}/api/jobs"), problem)
                    self.assertEqual(receipt["triage"]["class"], "regression")


if __name__ == "__main__":
    unittest.main()
