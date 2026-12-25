from datetime import datetime
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch
import urllib.parse

import cloud
import deployment
import fixtures
import origin
import proof
from test_prodproof import FakeLease, FakeWorld


class GrantWorld(FakeWorld):
    """Uses the real token and object requests, and records them."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.issued, self.refuse_delete = [], None

    def r2_grant(self, *args):
        return cloud.Cloudflare.r2_grant(self, *args)

    def delete_object(self, bucket, key):
        return cloud.Cloudflare.delete_object(self, bucket, key)

    def call(self, path, method="GET", body=None):
        if path == "/tokens":
            self.issued.append((time.time(), body))
            return {"id": "key", "value": "value-of-the-token"}
        assert method == "DELETE" and path.startswith("/r2/buckets/"), (method, path)
        if self.refuse_delete:
            raise self.refuse_delete
        bucket, key = path.removeprefix("/r2/buckets/").split("/objects/")
        self.s3.objects.pop((bucket, urllib.parse.unquote(key)), None)


class GrantTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))

    def prove(self, world, timeout=1800, jobs=1):
        with (tempfile.TemporaryDirectory() as tmp, patch.object(origin, "Lease", FakeLease),
              patch.object(cloud, "S3", lambda *_: world.s3)):
            # Further jobs come from prepared directories: the other built-in cases need par2 or 7z.
            cases = ["zip"] + [str(Path(tmp) / f"zip{number}") for number in range(1, jobs)]
            for case in cases[1:]:
                fixtures.build("zip", case)
            operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}
            run = proof.Run(world, world, world.plan, operator, "a" * 40, cases, Path(tmp) / "run", timeout)
            receipt = run.execute()
            world.issued_by_run = list(world.issued)
            recovery = proof.Run(world, world, world.plan, operator, "a" * 40, [], Path(tmp) / "run").recover()
        return receipt, recovery

    def lifetimes(self, issued):
        return [round(datetime.fromisoformat(body["expires_on"]).timestamp() - at) for at, body in issued]

    def test_grants_only_read_and_the_runs_objects_are_still_removed(self):
        world = GrantWorld(deployment.load("staging"))
        receipt, recovery = self.prove(world)
        self.assertEqual(len(world.issued), 2)
        for _, body in world.issued:
            [policy] = body["policies"]
            self.assertEqual(policy["permission_groups"], [{"id": "6a018a9f2fc74eb6b293b0c548f38b39"}])
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assertTrue(recovery["ok"], recovery.get("failure"))
        self.assertEqual(world.s3.objects, {})

    def test_a_grant_lasts_as_long_as_its_run_can(self):
        for timeout, jobs, run, recovery in ((1800, 1, 3600, 1800), (1800, 2, 4200, 2400), (14400, 1, 16200, 1800)):
            with self.subTest(timeout=timeout, jobs=jobs):
                world = GrantWorld(deployment.load("staging"))
                self.prove(world, timeout, jobs)
                for actual, expected in zip(self.lifetimes(world.issued), (run, recovery), strict=True):
                    self.assertAlmostEqual(actual, expected, delta=2)

    def test_a_grant_that_cannot_list_uploads_fails_before_the_queue_is_touched(self):
        world = GrantWorld(deployment.load("staging"))

        def uploads(bucket, prefix):
            raise cloud.HttpError("GET", f"https://r2.example/{bucket}/", 501)
        world.s3.uploads = uploads
        receipt, _ = self.prove(world)
        self.assertEqual(receipt["failure"]["step"], "publish")
        self.assertNotIn(("pause", None), world.calls)

    def test_an_index_that_stays_is_reported(self):
        for status, reason in ((404, "the object remains"), (403, "HTTP 403")):
            with self.subTest(status=status):
                world = GrantWorld(deployment.load("staging"))
                world.refuse_delete = cloud.HttpError("DELETE", "https://api.cloudflare.com/client/v4/r2", status)
                receipt, _ = self.prove(world)
                self.assertFalse(receipt["ok"])
                [error] = receipt["cleanup_errors"]
                self.assertIn(reason, error)


if __name__ == "__main__":
    unittest.main()
