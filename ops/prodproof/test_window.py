import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

import deployment
import origin
import proof
from test_prodproof import FakeLease, FakeWorld


class WindowTest(unittest.TestCase):
    OUTSIDE = "job-" + "f" * 22

    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.world = FakeWorld(deployment.load("staging"))
        # Someone submits an unrelated Force job just before the providers change.
        self.world.before_configure = lambda config: self.world.waiting.append(self.OUTSIDE)
        lease = patch.object(origin, "Lease", FakeLease)
        lease.start()
        self.addCleanup(lease.stop)

    def new_run(self, cases=()):
        operator = {"targets": {"staging": {"lock": str(self.root / "lock")}}, "origin": {}}
        return proof.Run(self.world, self.world, self.world.plan, operator, "a" * 40, list(cases), self.root / "run")

    def assert_window_closed(self, paused=0):
        self.assertIsNone(self.world.tag)
        self.assertEqual(self.world.paused, paused)
        self.assertEqual(self.world.started, {self.OUTSIDE: ["real"]})

    def assert_window_open(self, receipt):
        self.assertFalse(receipt["ok"])
        self.assertEqual(self.world.tag, receipt["tag"])
        self.assertEqual(self.world.paused, 1)
        self.assertEqual(self.world.started, {})

    def test_an_unrelated_force_job_waits_and_then_runs_with_the_production_settings(self):
        receipt = self.new_run(["zip"]).execute()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed()

    def test_a_held_force_job_is_woken_when_the_operator_had_paused_the_queue(self):
        self.world.paused = 1
        receipt = self.new_run(["zip"]).execute()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed(paused=1)

    def test_the_window_stays_open_until_the_settings_are_restored(self):
        self.world.on_readback = lambda: setattr(self.world, "outage", "write")
        self.assert_window_open(self.new_run(["zip"]).execute())
        self.assert_window_open(self.new_run().recover())
        self.world.outage = None
        receipt = self.new_run().recover()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed()

    def test_the_queue_stays_paused_until_the_window_is_closed(self):
        self.world.on_readback = lambda: setattr(self.world, "window_fault", "not applied")
        receipt = self.new_run(["zip"]).execute()
        self.assert_window_open(receipt)
        self.assertIn("queue left paused because the dispatch window is still open; run recover",
                      receipt["cleanup_errors"])
        self.world.window_fault = None
        receipt = self.new_run().recover()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed()

    def test_a_window_that_may_not_have_opened_stops_the_run_before_the_providers_change(self):
        for fault in ("not applied", "applied"):
            with self.subTest(fault=fault):
                shutil.rmtree(self.root / "run", ignore_errors=True)
                self.world.window_fault = fault
                self.world.calls.clear()
                receipt = self.new_run(["zip"]).execute()
                self.assertEqual(receipt["failure"]["step"], "configure")
                self.assertFalse([call for call in self.world.calls if call[0] == "settings"])
                self.world.window_fault = None
                receipt = self.new_run().recover()
                self.assertTrue(receipt["ok"], receipt.get("failure"))
                self.assertEqual((self.world.tag, self.world.paused), (None, 0))

    def test_a_late_request_cannot_tag_a_resumed_queue(self):
        with self.assertRaisesRegex(proof.ProofFailure, "did not open"):
            self.new_run().open_window()
        self.assertIsNone(self.world.tag)

    def test_preflight_needs_the_column_and_a_closed_window(self):
        for change, reason in (({"migrated": False}, "deploy migration 0033 first"),
                               ({"migrated": True, "tag": "proof-0123abcd"}, "window of proof-0123abcd is open")):
            with self.subTest(reason=reason):
                shutil.rmtree(self.root / "run", ignore_errors=True)
                vars(self.world).update(change)
                receipt = self.new_run(["zip"]).execute()
                self.assertEqual(receipt["failure"]["step"], "preflight")
                self.assertIn(reason, receipt["failure"]["reason"])
                self.assertEqual(self.world.tag, change.get("tag"))
                self.assertNotIn(("pause", None), self.world.calls)

    def test_a_journal_from_before_the_window_recovers_without_the_column(self):
        crashed = self.new_run()
        crashed.preflight()
        crashed.hold_queue()
        crashed.state.pop("dispatch_tag")
        crashed.configure(FakeLease(None, None, None).open({}, 1))
        self.world.tag, self.world.migrated = None, False
        receipt = self.new_run().recover()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assertEqual(self.world.paused, 0)


if __name__ == "__main__":
    unittest.main()
