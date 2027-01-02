import argparse
from contextlib import redirect_stdout
import io
import os
from pathlib import Path
import shutil
import signal
import tempfile
import unittest
from unittest.mock import patch

import deployment
import origin
import prodproof
import proof
import triage
from test_prodproof import FakeLease, FakeWorld


class WindowTest(unittest.TestCase):
    OUTSIDE = "job-" + "f" * 22
    IN_WINDOW = "job-" + "b" * 22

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

    def assert_clean_recoveries(self, paused=0):
        for _ in range(2):
            receipt = self.new_run().recover()
            self.assertTrue(receipt["ok"], receipt.get("failure"))
            self.assert_window_closed(paused)

    def test_an_unrelated_force_job_waits_and_then_runs_with_the_production_settings(self):
        receipt = self.new_run(["zip"]).execute()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed()

    def test_foreign_job_survives_interruption_after_tag_journal_before_receipt(self):
        run = self.new_run()
        run.preflight()
        run.hold_queue()
        run.configure(FakeLease(None, None, None).open({}, 1))
        self.world.foreign.append(self.IN_WINDOW)
        with patch.object(run, "release_pause", side_effect=proof.Interrupted), self.assertRaises(proof.Interrupted):
            run.restore(None)
        self.assertFalse(proof.read_recovery_journal(run.directory)["dispatch_tag"])
        self.assertIsNone(self.world.tag)
        self.assertFalse((run.directory / "receipt.json").exists())
        self.world.foreign.clear()
        for _ in range(2):
            receipt = self.new_run().recover()
            self.assertFalse(receipt["ok"])
            self.assertIn(self.IN_WINDOW, receipt["failure"]["reason"])
            self.assertNotIn(self.OUTSIDE, receipt["failure"]["reason"])
            self.assert_window_closed()
        self.assertEqual(self.world.calls.count(("release-proof-pause", None)), 1)

    def test_force_after_database_clear_before_tag_journal_is_outside_the_window(self):
        run = self.new_run(["zip"])
        sql = self.world.sql

        def interrupt_after_clear(database, query, *params):
            rows = sql(database, query, *params)
            if "SET dispatch_tag = NULL" in query:
                self.world.dispatch()
                raise proof.Interrupted
            return rows

        with patch.object(self.world, "sql", interrupt_after_clear), self.assertRaises(proof.Interrupted):
            run.execute()
        self.assertTrue(proof.read_recovery_journal(run.directory)["dispatch_tag"])
        self.assertFalse((run.directory / "receipt.json").exists())
        self.assert_window_closed(paused=1)
        self.assertEqual(self.world.pause_owner, run.tag)
        self.assert_clean_recoveries()
        self.assertEqual(self.world.calls.count(("release-proof-pause", None)), 1)

    def test_cancellation_does_not_make_later_force_work_a_proof_failure(self):
        self.world.on_readback = lambda: signal.raise_signal(signal.SIGTERM)
        receipt = self.new_run(["zip"]).execute()
        self.assertIn("SIGTERM", receipt["failure"]["reason"])
        self.assertEqual(receipt["cleanup_errors"], [])
        self.assert_window_closed()
        self.world.mode("pause", "POST")
        self.assert_clean_recoveries(paused=1)
        self.assertEqual(self.world.calls.count(("release-proof-pause", None)), 1)

    def test_failed_window_journal_holds_the_tag_until_recovery(self):
        run = self.new_run(["zip"])
        journal = run.journal

        def fail_check_write(**changes):
            if "window_foreign" in changes:
                raise OSError("disk full")
            journal(**changes)

        with patch.object(run, "journal", fail_check_write):
            receipt = run.execute()
        self.assert_window_open(receipt)
        self.assertIn("disk full", receipt["failure"]["reason"])
        self.assertEqual(self.world.pause_owner, run.tag)
        self.arrange_pause_before_release()
        self.assert_clean_recoveries(paused=1)
        self.assertEqual(self.world.calls.count(("attempt-proof-pause-release", None)), 1)
        self.assertNotIn(("release-proof-pause", None), self.world.calls)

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

    def test_recovery_releases_a_delayed_open_on_an_operator_pause(self):
        self.world.paused = 1
        sql, delayed = self.world.sql, []

        def delay_open(database, query, *params):
            if query.startswith("UPDATE queue_control SET dispatch_tag = ?"):
                delayed.append((database, query, *params))
                self.world.elapsed += 60
                raise TimeoutError("open")
            return sql(database, query, *params)

        self.world.sql = delay_open
        receipt = self.new_run(["zip"]).execute()
        self.assertEqual(receipt["failure"]["step"], "configure")
        self.assertFalse(any(action == "settings" for action, _ in self.world.calls))
        sql(*delayed[0])
        self.world.waiting.append(self.OUTSIDE)
        self.world.dispatch()
        receipt = self.new_run().recover()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed(paused=1)

    def test_recovery_waits_for_a_pending_open_until_it_lands_or_expires(self):
        for paused in (0, 1):
            for before_deadline in (True, False):
                with self.subTest(paused=paused, before_deadline=before_deadline):
                    shutil.rmtree(self.root / "run", ignore_errors=True)
                    self.world = FakeWorld(deployment.load("staging"))
                    self.world.paused = paused
                    run = self.new_run()
                    sql = self.world.sql
                    now = 1000
                    pending, landed = [], []

                    def delay_open(database, query, *params):
                        if query.startswith("UPDATE queue_control SET dispatch_tag = ?"):
                            pending.append((database, query, *params))
                            raise TimeoutError("open")
                        return sql(database, query, *params)

                    def advance(seconds):
                        nonlocal now
                        wake_at = now + seconds
                        if pending and arrives_at <= wake_at:
                            now = arrives_at
                            sql(*pending.pop())
                            landed.append(self.world.tag == run.tag)
                        now = wake_at

                    with patch.multiple(proof.time, time=lambda: now, monotonic=lambda: now, sleep=advance):
                        run.preflight()
                        with patch.object(self.world, "sql", delay_open), self.assertRaisesRegex(TimeoutError, "open"):
                            run.hold_queue()
                        deadline = proof.read_recovery_journal(run.directory)["open_before"]
                        arrives_at = deadline - int(before_deadline)
                        self.world.waiting.append(self.OUTSIDE)
                        receipt = self.new_run().recover()
                        finished_at = now
                        # Deliver even if recovery returned early, to expose a tag stranded after cleanup.
                        advance(max(0, arrives_at - now))

                        self.assertTrue(receipt["ok"], receipt.get("failure"))
                        self.assertEqual(landed, [before_deadline])
                        self.assert_window_closed(paused)
                        self.assertIsNone(self.world.pause_owner)
                        self.assertGreaterEqual(finished_at, arrives_at)
                        if before_deadline:
                            self.assertLessEqual(finished_at, deadline)
                        self.assert_clean_recoveries(paused)

    def test_an_operator_resume_survives_the_cleanup_wake(self):
        self.world.paused = 1
        mode = self.world.mode

        def resume_before_wake(command, method="GET", **params):
            if method == "POST" and self.world.waiting and self.world.tag is None:
                mode("resume", "POST")
            return mode(command, method, **params)

        self.world.mode = resume_before_wake
        receipt = self.new_run(["zip"]).execute()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed()

    def test_failed_clear_on_an_operator_pause_directs_triage_and_preflight_to_recover(self):
        self.world.paused = 1
        self.world.on_readback = lambda: setattr(self.world, "window_fault", "not applied")
        receipt = self.new_run(["zip"]).execute()
        self.assert_window_open(receipt)
        self.assertIn("recover", triage.classify(receipt["failure"])["action"])
        self.assertIn("recover", receipt["failure"]["reason"])
        with self.assertRaises(proof.ProofFailure) as failure:
            self.new_run().preflight()
        self.assertIn(receipt["tag"], failure.exception.reason)
        self.assertIn("recover", failure.exception.reason)

    def test_a_window_left_open_puts_recover_before_the_advice_for_the_first_failure(self):
        sql = self.world.sql

        def lose_clear(database, query, *params):
            if "SET dispatch_tag = NULL" in query:
                raise ConnectionError("POST /query: TimeoutError")
            return sql(database, query, *params)

        self.world.sql, self.world.window_fault = lose_clear, "applied"
        run = self.new_run(["zip"]).execute()
        self.assert_window_open(run)
        self.assertEqual(triage.classify(run["failure"])["action"], "re-run once; escalate if it repeats")
        path = self.root / "receipt.json"
        receipt = {"command": "run", "target": "staging", "ok": False, "proof": run, "failure": run["failure"]}
        args = argparse.Namespace(receipt=str(path), config=str(self.root / "no-config.json"))
        with redirect_stdout(io.StringIO()) as out:
            prodproof.finish(receipt, path, None)
            prodproof.cmd_triage(args)
            args.receipt = str(self.root / "run" / "receipt.json")
            prodproof.cmd_triage(args)
        verdict, *advice = out.getvalue().splitlines()
        self.assertIn("step=configure class=transient next=recover", verdict)
        self.assertEqual(len(advice), 2)
        for line in advice:
            self.assertIn('class=transient by=rule action="run recover for this run first; then re-run once', line)

    def test_a_regression_stays_a_regression_when_cleanup_needs_recover(self):
        failure = {"step": "readback", "reason": "zip: SHA-256 mismatch"}
        for errors, action in (([], "block the release"), (["x; run recover"], "run recover for this run first; then block")):
            result = triage.advise({"failure": failure, "cleanup_errors": errors})
            self.assertEqual(result["class"], "regression")
            self.assertTrue(result["action"].startswith(action), result)

    def test_lost_clear_response_is_confirmed_before_resume(self):
        self.world.on_readback = lambda: setattr(self.world, "window_fault", "applied")
        receipt = self.new_run(["zip"]).execute()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed()

    def test_recovery_wakes_held_force_work_after_an_operator_resume(self):
        self.world.paused = 1
        self.world.on_readback = lambda: setattr(self.world, "window_fault", "not applied")
        self.assert_window_open(self.new_run(["zip"]).execute())
        self.world.mode("resume", "POST")
        self.assertFalse(self.world.started)
        self.world.window_fault = None
        receipt = self.new_run().recover()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed()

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

    def test_preflight_refuses_to_open_without_pause_ownership(self):
        self.world.pause_migrated = False
        receipt = self.new_run(["zip"]).execute()
        self.assertEqual(receipt["failure"]["step"], "preflight")
        self.assertIn("deploy migration 0035 first", receipt["failure"]["reason"])
        self.assertIsNone(self.world.tag)
        self.assertEqual(self.world.paused, 0)

    def test_a_journal_from_before_the_window_recovers_without_the_column(self):
        crashed = self.new_run()
        crashed.preflight()
        crashed.hold_queue()
        crashed.state.pop("dispatch_tag")
        crashed.state.pop("proof_pause")
        crashed.configure(FakeLease(None, None, None).open({}, 1))
        self.world.tag, self.world.migrated = None, False
        receipt = self.new_run().recover()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assertEqual(self.world.paused, 1)
        self.assertIn("without verified proof ownership", receipt["queue_pause"])
        self.assertNotIn(("resume", None), self.world.calls)
        self.world.mode("resume", "POST")
        self.assertEqual(self.world.paused, 0)
        self.world.mode("pause", "POST")
        self.assertEqual(self.world.paused, 1)

    def test_recovery_keeps_a_newer_operator_pause(self):
        for initially_paused in (0, 1):
            with self.subTest(initially_paused=initially_paused):
                shutil.rmtree(self.root / "run", ignore_errors=True)
                self.world = FakeWorld(deployment.load("staging"))
                self.world.before_configure = lambda config: self.world.waiting.append(self.OUTSIDE)
                self.world.paused = initially_paused
                self.world.restore_conflict = True
                self.assert_window_open(self.new_run(["zip"]).execute())
                self.assertEqual(self.world.pause_owner, None if initially_paused else self.world.tag)
                self.world.mode("resume", "POST")
                self.assertEqual(self.world.paused, 0)
                self.world.mode("pause", "POST")
                self.assertEqual(self.world.paused, 1)
                self.assertIsNone(self.world.pause_owner)
                self.world.restore_conflict = False
                for _ in range(2):
                    receipt = self.new_run().recover()
                    self.assertTrue(receipt["ok"], receipt.get("failure"))
                    self.assert_window_closed(paused=1)
                    self.assertEqual(self.world.calls.count(("attempt-proof-pause-release", None)),
                                     0 if initially_paused else 1)
                self.assertNotIn(("release-proof-pause", None), self.world.calls)

    def arrange_pause_before_release(self):
        sql = self.world.sql

        def pause_before_release(database, query, *params):
            if "SET paused = 0" in query:
                self.assertIsNotNone(self.world.pause_owner)
                self.world.mode("pause", "POST")
                self.assertIsNone(self.world.pause_owner)
            return sql(database, query, *params)

        self.world.sql = pause_before_release

    def test_operator_pause_between_readback_and_release_is_preserved(self):
        self.arrange_pause_before_release()
        receipt = self.new_run(["zip"]).execute()
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assert_window_closed(paused=1)
        self.assertIn(("pause", None), self.world.calls)
        self.assertIn(("attempt-proof-pause-release", None), self.world.calls)
        self.assertNotIn(("release-proof-pause", None), self.world.calls)

    def test_opening_and_closing_window_leave_another_runs_tag_alone(self):
        other_tag = "proof-deadbeef"
        self.world.tag = other_tag
        self.world.paused = 1
        run = self.new_run()
        with self.assertRaisesRegex(proof.ProofFailure, "did not open"):
            run.open_window()
        self.assertEqual(self.world.tag, other_tag)

        run.journal(dispatch_tag=True, open_before=None)
        run.close_window()
        self.assertEqual(self.world.tag, other_tag)

    def test_close_window_waits_for_a_pending_opening_write(self):
        sql, delayed, polls = self.world.sql, [], [0]

        def delay_open(database, query, *params):
            if query.startswith("UPDATE queue_control SET dispatch_tag = ?"):
                delayed.append((database, query, *params))
                raise TimeoutError("open write in flight")
            if "SELECT dispatch_tag, paused, unixepoch()" in query and delayed:
                polls[0] += 1
                if polls[0] == 2:
                    # The delayed opening write lands on D1 while close_window is waiting.
                    sql(*delayed.pop())
            return sql(database, query, *params)

        self.world.sql = delay_open
        run = self.new_run()
        run.journal(paused_by_run=True)
        with self.assertRaises(TimeoutError):
            run.open_window()
        self.assertIsNone(self.world.tag)
        self.assertIsNotNone(run.state["open_before"])
        with patch.object(proof.time, "sleep", lambda _: None):
            run.close_window()
        self.assertEqual(delayed, [], "close_window must wait for the pending opening write to land")
        self.assertIsNone(self.world.tag)
        self.assertFalse(proof.read_recovery_journal(run.directory)["dispatch_tag"])


if __name__ == "__main__":
    unittest.main()
