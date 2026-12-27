from contextlib import closing
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import deployment
import fixtures
import origin
import proof
from test_prodproof import FakeLease, FakeWorld


class SharedQueue(FakeWorld):
    """A queue that also holds jobs of others. The job lookups run on SQLite."""

    def sql(self, database, query, *params):
        if query.lstrip().startswith("SELECT") and any(part in query for part in ("started_at_ms", "WHERE name", "(name")):
            return self.query_jobs(query, params)
        return super().sql(database, query, *params)

    def query_jobs(self, query, params):
        with closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            db.execute("CREATE TABLE jobs (id TEXT, name TEXT, started_at_ms INTEGER)")
            db.executemany("INSERT INTO jobs VALUES (?, ?, ?)",
                           [(job, row["name"], row.get("started_at_ms", 1 << 50)) for job, row in self.jobs.items()])
            return [dict(row) for row in db.execute(query, params)]

    def outside(self, name, **row):
        """A finished job that this run did not submit."""
        job = f"job-{'o' * 20}{len(self.jobs):02d}"
        self.jobs[job] = {"name": name, "state": "completed", "phase": "Completed", "finished": 1, "running": 0,
                          "cleanup": 0, "hidden": 0, "history_removed": 0, "output": f"/complete/default/{name}-{job}",
                          "remove_output_after": None, "failure": None, "done_bytes": 1, "snapshot_cleared": 1,
                          "started_at_ms": None, **row}
        return job


class OwnershipTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))

    def run_proof(self, world, cases=("zip",)):
        with tempfile.TemporaryDirectory() as tmp, patch.object(origin, "Lease", FakeLease):
            operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}
            run = proof.Run(world, world, world.plan, operator, "a" * 40, list(cases), Path(tmp) / "run")
            return {**run.execute(), "state": run.state}

    @staticmethod
    def tag(world):
        return next(iter(world.jobs.values()))["name"].removesuffix("-zip")

    def test_jobs_that_share_the_run_tag_are_left_alone(self):
        for suffix in ("zip", "zip-copy", "notes"):
            with self.subTest(suffix=suffix):
                world, added = SharedQueue(deployment.load("staging")), []

                def arrive(world=world, added=added, suffix=suffix):
                    job = world.outside(f"{self.tag(world)}-{suffix}")
                    added.append((job, dict(world.jobs[job])))
                world.on_readback = arrive
                receipt = self.run_proof(world)
                [(job, row)] = added
                self.assertEqual(world.jobs[job], row)
                self.assertNotIn(job, receipt["state"]["jobs"].values())
                self.assertTrue(receipt["ok"], receipt.get("failure"))

    def test_a_started_job_that_shares_the_run_tag_is_foreign(self):
        world = SharedQueue(deployment.load("staging"))
        world.on_readback = lambda: world.outside(f"{self.tag(world)}-other", started_at_ms=1 << 50)
        receipt = self.run_proof(world)
        self.assertFalse(receipt["ok"])
        self.assertIn("other jobs started", receipt["failure"]["reason"])

    def lost_response(self, *suffixes):
        world = SharedQueue(deployment.load("staging"), crash_after_submit=True)
        submit = world.submit

        def lose(*args, **kwargs):
            try:
                submit(*args, **kwargs)
            finally:
                for suffix in suffixes:
                    world.outside(f"{self.tag(world)}-{suffix}")
        world.submit = lose
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "submit")
        self.assertEqual(world.paused, 0)
        ours, *others = world.jobs
        return world, receipt, ours, others

    def test_confirmed_job_survives_failed_journal_write_with_a_namesake(self):
        world = SharedQueue(deployment.load("staging"))
        submit, replace = world.submit, Path.replace
        failed = False

        def with_namesake(name, *args, **kwargs):
            job = submit(name, *args, **kwargs)
            world.outside(world.jobs[job]["name"])
            return job

        def fail_confirmation(path, destination):
            nonlocal failed
            if world.jobs and not failed and destination.name == "state.json":
                failed = True
                raise OSError("disk full")
            return replace(path, destination)

        with patch.object(world, "submit", with_namesake), patch.object(Path, "replace", fail_confirmation):
            receipt = self.run_proof(world)
        self.assertTrue(failed)
        self.assertEqual(receipt["failure"]["step"], "submit")
        ours, other = world.jobs
        self.assertEqual(receipt["state"]["jobs"], {"zip": ours})
        self.assertEqual(world.jobs[ours]["history_removed"], 1)
        self.assertEqual(world.jobs[other]["history_removed"], 0)
        self.assertEqual(world.s3.objects, {})
        self.assertEqual(world.paused, 0)
        self.assertEqual(receipt["cleanup_errors"], [])

    def test_a_lost_submission_is_matched_by_its_exact_name(self):
        world, receipt, ours, [other] = self.lost_response("zip-copy")
        self.assertEqual(receipt["state"]["jobs"], {"zip": ours})
        self.assertEqual(world.jobs[ours]["history_removed"], 1)
        self.assertEqual(world.jobs[other]["history_removed"], 0)
        self.assertEqual(receipt["cleanup_errors"], [])

    def test_an_ambiguous_lost_submission_is_reported_and_left_alone(self):
        world, receipt, ours, [other] = self.lost_response("zip")
        self.assertEqual(receipt["state"]["jobs"], {})
        self.assertEqual([row["history_removed"] for row in world.jobs.values()], [0, 0])
        [error] = [e for e in receipt["cleanup_errors"] if e.startswith("submissions")]
        self.assertIn(ours, error)
        self.assertIn(other, error)
        self.assertEqual(list(receipt["state"]["submitting"]), ["zip"])

    def test_a_job_name_that_control_would_shorten_is_refused_before_the_queue_is_touched(self):
        world = SharedQueue(deployment.load("staging"))
        with tempfile.TemporaryDirectory() as tmp:
            case = Path(tmp) / ("long-" * 14)
            fixtures.build("zip", case)
            receipt = self.run_proof(world, cases=(str(case),))
        self.assertEqual(receipt["failure"]["step"], "fixtures")
        self.assertIn("shorten the job name", receipt["failure"]["reason"])
        self.assertNotIn(("pause", None), world.calls)


if __name__ == "__main__":
    unittest.main()
