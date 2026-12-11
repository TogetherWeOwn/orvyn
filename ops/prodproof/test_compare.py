from contextlib import redirect_stdout
from copy import deepcopy
import io
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import compare
from job_cost import iso
import prodproof


class CompareTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        digest = "a" * 64
        self.fixture = {
            "case": "grouped", "root": "archive",
            "files": [{"name": "archive.zip", "bytes": 25}],
            "members": [{"path": "output", "bytes": 20, "sha256": digest}],
        }
        self.signing_key = self.root / "key.pem"
        self.key = str(self.root / "pub.pem")
        self.signature = str(self.root / "manifest.sig")
        subprocess.run(["openssl", "genpkey", "-algorithm", "Ed25519", "-out", self.signing_key], check=True)
        subprocess.run(["openssl", "pkey", "-in", self.signing_key, "-pubout", "-out", self.key], check=True)
        self.sign_fixture()
        self.site = "test-lane"
        worker_names = [f"{self.site}-{role}" for role in ("control", "articles", "par2", "egress")]
        self.before = {
            "ok": True, "target": "test-site", "transport": "direct", "sha": "b" * 40,
            "cleanup_errors": [], "settings_identical": True, "sha256": {"matched": 1, "expected": 1},
            "steps": [
                {"step": "preflight", "serving": dict.fromkeys(worker_names, [])},
                {"step": "fixtures", "articles": 4, "cases": {"grouped": {"files": 1, "members": 1, "bytes": 25}}},
                {"step": "cleanup_audit", "clean": True},
                {"step": "restore", "errors": 0},
            ],
            "jobs": {"grouped": {
                "id": "first-job", "state": "completed", "cleanup": {}, "published": 1, "prefix": "job/",
                "submitted": 1, "finished": 3,
                "readback": [{"path": "output", "key": "job/archive/output", "bytes": 20, "sha256": digest, "ok": True}],
                "stage_receipt": {
                    "schema": "job-receipt/v1", "job_id": "first-job", "state": "completed",
                    "wall_ms": 2000, "totals": {"d1_queries": 7, "wall_ms": 2200}, "decoded_bytes": 25,
                    "stages": {
                        "fetch": {"bytes": 25, "wall_ms": 800, "first_ms": 1000, "last_ms": 1500,
                                  "d1_queries": 4, "service_calls": 1},
                        "publish": {"bytes": 20, "wall_ms": 1400, "first_ms": 1600, "last_ms": 3000,
                                    "d1_queries": 3, "service_calls": 1},
                    },
                },
            }},
        }
        self.after = deepcopy(self.before)
        self.after.update(transport="direct_tls", sha="c" * 40)
        job = self.after["jobs"]["grouped"]
        job["id"] = job["stage_receipt"]["job_id"] = "second-job"
        job["stage_receipt"]["stages"]["publish"].update(last_ms=2600, wall_ms=1000, d1_queries=1)
        job["stage_receipt"].update(wall_ms=1600, totals={"d1_queries": 5, "wall_ms": 1800})

    def sign_fixture(self):
        self.manifest = self.write("manifest", self.fixture)
        subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", self.signing_key,
                        "-in", self.manifest, "-out", self.signature], check=True)

    def write(self, name, value):
        path = self.root / f"{name}.json"
        path.write_text(json.dumps(value))
        return str(path)

    def cli(self, *options, after=None):
        output = io.StringIO()
        with redirect_stdout(output):
            status = prodproof.main([
                "compare", self.write("before", self.before), self.write("after", after or self.after),
                "--manifest", self.manifest, "--signature", self.signature, "--public-key", self.key, *options,
            ])
        return status, json.loads(output.getvalue())

    def test_compare_wrapped_receipt_and_distinct_wall_time_metrics(self):
        wrapped = {"schema": "prodproof/1", "command": "run", "ok": True,
                   "target": self.after["target"], "sha": self.after["sha"], "proof": self.after}
        status, report = self.cli(after=wrapped)
        self.assertEqual(status, 0)
        self.assertEqual(report["transport"], "direct_tls")
        self.assertEqual(report["totals"]["elapsed_ms"], {"before": 2000, "after": 1600, "delta": -400})
        self.assertEqual(report["totals"]["step_wall_ms"], {"before": 2200, "after": 1800, "delta": -400})
        self.assertEqual(report["totals"]["d1_queries"]["delta"], -2)
        self.assertEqual(report["stages"]["fetch"]["elapsed_ms"]["before"], 500)
        self.assertEqual(report["stages"]["fetch"]["wall_ms"]["before"], 800)
        self.assertIsNone(report["cpu"])
        self.assertIsNone(report["r2"])
        wrapped["sha"] = self.before["sha"]
        status, report = self.cli(after=wrapped)
        self.assertEqual(status, 1)
        self.assertIn("invalid outer run receipt", report["error"])

    def test_reject_mismatches(self):
        for problem, field, value in [
            ("transport", ("transport",), "socks5"),
            ("article counts", ("steps", 1, "articles"), 5),
            ("fixture counts", ("steps", 1, "cases", "grouped", "bytes"), 26),
            ("readback digests", ("jobs", "grouped", "readback", 0, "sha256"), "d" * 64),
            ("readback keys", ("jobs", "grouped", "readback", 0, "key"), "elsewhere/output"),
            ("job cleanup", ("jobs", "grouped", "cleanup"), None),
            ("proof cleanup", ("cleanup_errors",), ["restore failed"]),
            ("proof cleanup", ("steps", 2, "clean"), False),
            ("D1 total", ("jobs", "grouped", "stage_receipt", "totals", "d1_queries"), 0),
        ]:
            with self.subTest(problem=problem):
                after = deepcopy(self.after)
                target = after
                for part in field[:-1]:
                    target = target[part]
                target[field[-1]] = value
                status, report = self.cli(after=after)
                self.assertEqual(status, 1)
                self.assertFalse(report["ok"])
                self.assertIn(problem, report["error"])
                self.assertNotIn("stages", report)

    def test_parses_the_bytes_openssl_verified(self):
        run = subprocess.run

        def verify_then_swap(*args, **kwargs):
            result = run(*args, **kwargs)
            Path(self.manifest).write_text(json.dumps({"case": "swapped"}))
            return result
        with patch.object(compare.subprocess, "run", verify_then_swap):
            fixture, _ = compare.signed_fixture(SimpleNamespace(
                manifest=self.manifest, signature=self.signature, public_key=self.key))
        self.assertEqual(fixture, self.fixture)

    def test_reject_changed_manifest(self):
        path = Path(self.manifest)
        path.write_bytes(path.read_bytes() + b"\n")
        status, report = self.cli()
        self.assertEqual(status, 1)
        self.assertIn("signature", report["error"])

    def meters(self, arm, cpu_ms, reads):
        job = arm["jobs"]["grouped"]
        stage = job["stage_receipt"]["stages"]
        publish = stage["publish"]
        cpu = {
            "sha": arm["sha"], "partial": False, "site": self.site, "window_ms": [1000, 4000],
            "stages": stage, "staged_bytes": 25, "sha256_pass": 1,
            "total_cpu_seconds": {"articles": cpu_ms / 1000, "par2": 0.01},
            "trace_split": [
                {"role": "articles", "route": "/articles", "cpu_ms": cpu_ms, "invocations": 1},
                {"role": "par2", "route": "/publish", "cpu_ms": 10, "invocations": 1},
            ],
        }
        r2 = {
            "sha": arm["sha"], "sha256": arm["sha256"], "cleanup": {}, "output_gib": 20 / (1 << 30),
            "publish_window": {"start": iso(publish["first_ms"]), "end": iso(publish["last_ms"])},
            "publish_service_calls": 1, "publish_class_b": reads, "output_upload_parts": 1, "staging_gets": reads,
            "r2_analytics": [
                {"dimensions": {"bucketName": f"{self.site}-{bucket}", "actionType": action}, "sum": {"requests": n}}
                for bucket, action, n in (("input", "GetObject", reads), ("output", "UploadPart", 1))
            ],
        }
        return cpu, r2

    def test_compare_and_reject_mismatched_cpu_and_r2(self):
        old_cpu, old_r2 = self.meters(self.before, 20, 7)
        new_cpu, new_r2 = self.meters(self.after, 15, 2)

        def run():
            return self.cli(
                "--cpu", self.write("old-cpu", old_cpu), self.write("new-cpu", new_cpu),
                "--r2", self.write("old-r2", old_r2), self.write("new-r2", new_r2),
            )

        status, report = run()
        self.assertEqual(status, 0)
        self.assertEqual(report["cpu"]["total_ms"]["delta"], -5)
        self.assertEqual(report["r2"]["publish_class_b"]["delta"], -5)
        new_r2["publish_window"] = old_r2["publish_window"]
        status, report = run()
        self.assertEqual(status, 1)
        self.assertIn("R2 measurement", report["error"])
        new_cpu["window_ms"] = [1000, 3000]
        status, report = run()
        self.assertEqual(status, 1)
        self.assertIn("CPU measurement", report["error"])

    def test_reject_unremoved_test_site(self):
        bucket_names = {f"{self.site}-input", f"{self.site}-output"}
        inventory = self.write("inventory", {bucket: {"objects": 0, "multipart": 0} for bucket in bucket_names})
        resources = dict.fromkeys(
            [f"/workers/scripts/{name}" for name in self.before["steps"][0]["serving"]]
            + [f"/r2/buckets/{bucket}" for bucket in bucket_names]
            + [f"/workflows/{self.site}-pipeline", "/d1/database/db", "/access/apps/app", "/access/service_tokens/key"],
            True,
        )
        removed = self.write("removed", resources)
        resources[f"/workflows/{self.site}-pipeline"] = False
        dirty = self.write("dirty", resources)
        status, report = self.cli("--before-site", inventory, removed, "--after-site", inventory, dirty)
        self.assertEqual(status, 1)
        self.assertIn("after: site resource removal", report["error"])

    def test_reject_r2_measurement_for_empty_output(self):
        self.fixture["members"][0]["bytes"] = 0
        self.sign_fixture()
        meters = []
        for label, arm in (("before", self.before), ("after", self.after)):
            job = arm["jobs"]["grouped"]
            job["readback"][0]["bytes"] = 0
            job["stage_receipt"]["stages"]["publish"]["bytes"] = 0
            _, meter = self.meters(arm, 20, 7)
            meters.append(self.write(f"{label}-r2", dict(meter, output_gib=0)))
        status, report = self.cli("--r2", *meters)
        self.assertEqual(status, 1)
        self.assertIn("R2 measurement requires positive published bytes", report["error"])
