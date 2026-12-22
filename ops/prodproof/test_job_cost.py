from contextlib import redirect_stderr
import io
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

import job_cost


class JobCostTest(unittest.TestCase):
    def row(self, job, start, end, size=1_000_000_000, extracted=0, attempt=0):
        return {"job": job, "attempt": attempt, "started": start, "finished": end,
                "decoded": size, "extracted": extracted, "state": "completed", "weight": 1}

    def test_release_cutovers_and_rollbacks_require_every_worker_on_one_sha(self):
        histories = [[(0, "a"), (80, "b"), (130, "a")],
                     [(0, "a"), (90, "b"), (120, "a")],
                     [(0, "a"), (70, "b"), (125, "a")]]
        self.assertEqual(job_cost.release_intervals(histories, 10, 170),
                         [(10, 70, "a"), (70, 90, None), (90, 120, "b"),
                          (120, 130, None), (130, 170, "a")])
        self.assertEqual(job_cost.release_intervals([[(0, "a")], [(5, "a")]], 10, 100),
                         [(10, 100, "a")])

    def test_repeated_receipt_and_mixed_release_job_share_each_minute_once(self):
        small = self.row("small", 1, 15001)
        cutover = self.row("crosses", 15001, 60001)
        rows = [small, small, cutover]
        analytics = {0: {"workerCpuMs": 60000, "workerRequests": 60},
                     60000: {"workerCpuMs": 1000}}
        report = job_cost.report(rows, analytics, [(0, 30000, "a"), (30000, 120000, "b")])
        small_report = report["releases"][0]["classes"][0]
        self.assertEqual(report["unassignedJobs"], 1)
        self.assertEqual(report["releases"][1]["classes"], [])
        self.assertEqual(small_report["jobs"], 1)
        self.assertEqual(small_report["usagePerJob"]["workerRequests"], 15.00025)
        self.assertEqual(small_report["cpuSecondsPerStagedGb"], 15.00025)
        self.assertEqual(small_report["accountedUsage"], {})
        self.assertEqual(report["usageAccounting"]["unattributedByReason"]["rollout"],
                         analytics[0])

    def test_completed_small_job_latency_is_scoped_to_each_stable_serving_interval(self):
        small = [self.row(f"small-{i}", 1, 1 + i * 100) for i in range(1, 21)]
        small[0].update(timeToFirstFileMs="0", firstFileLagMs=-1, weight=99)
        small[1].update(timeToFirstFileMs=100, firstFileLagMs=0)
        small[2].update(timeToFirstFileMs=None, firstFileLagMs=75)
        small[3].update(timeToFirstFileMs=-1, firstFileLagMs="NaN")
        retry = self.row(small[0]["job"], 6200, 6700, attempt=1)
        rows = [*small, small[0], retry,
                self.row("crosses", 2500, 4700), self.row("rollout", 3200, 3500),
                self.row("zero", 1, 90, size=0), self.row("large", 1, 99, size=1_000_000_001),
                {**self.row("failed", 1, 2), "state": "failed"},
                {**self.row("deleted", 1, 2), "state": "deleted"}]
        report = job_cost.report(rows, {}, [(0, 3000, "a"), (3000, 4000, None),
                                           (4000, 6000, "b"), (6000, 9000, "a")])
        original, intermediate, rollback = [r["smallJobLatency"] for r in report["releases"]]
        no_samples = {"samples": 0, "p50": None, "p95": None}
        self.assertEqual(original, {
            "wallMs": {"samples": 20, "p50": 1050, "p95": 1900},
            "timeToFirstFileMs": {"samples": 2, "p50": 50, "p95": 100},
            "firstFileLagMs": {"samples": 2, "p50": 37.5, "p95": 75},
        })
        self.assertEqual(intermediate, dict.fromkeys(original, no_samples))
        self.assertEqual(rollback, {**intermediate,
                                    "wallMs": {"samples": 1, "p50": 500, "p95": 500}})
        self.assertEqual(report["unassignedJobs"], 2)

    def test_idle_overlap_and_rollout_reconcile_each_counter(self):
        rows = [self.row("small", 10000, 40000),
                self.row("large", 20000, 50000, size=2_000_000_000),
                self.row("crosses", 65000, 210000),
                self.row("later", 180000, 210000)]
        counts = {"workerCpuMs": 11.5, "doCpuMs": 3.2, "d1ReadQueries": 2,
                  "d1WriteQueries": 3, "d1RowsRead": 9, "d1RowsWritten": 5,
                  "r2ClassA": 1, "r2ClassB": 2, "r2FreeRequests": 3, "unpricedR2Requests": 4}
        analytics = dict.fromkeys(range(0, 300000, 60000), counts)
        releases = [(0, 90000, "a"), (90000, 135000, None), (135000, 300000, "b")]
        report = job_cost.report(rows, analytics, releases)
        accounting = report["usageAccounting"]
        self.assertEqual(report["unassignedJobs"], 1)
        classes = [item for release in report["releases"] for item in release["classes"]]
        self.assertEqual([item["jobs"] for item in classes], [1, 1, 1])
        for name, count in counts.items():
            with self.subTest(counter=name):
                for item in classes:
                    self.assertAlmostEqual(item["accountedUsage"][name], count / 2)
                self.assertAlmostEqual(accounting["queried"][name], 5 * count)
                self.assertAlmostEqual(accounting["attributed"][name], 1.5 * count)
                self.assertAlmostEqual(accounting["unattributed"][name], 3.5 * count)
                self.assertAlmostEqual(accounting["unattributedByReason"]["rollout"][name], 2 * count)
                self.assertAlmostEqual(accounting["unattributedByReason"]["noObservedJob"][name], count)
                self.assertAlmostEqual(accounting["unattributedByReason"]["unassignedJob"][name], count / 2)
                self.assertAlmostEqual(accounting["reconciledFraction"][name], 1)
        self.assertNotIn("d1ReadQueries", classes[0]["usagePerJob"])
        self.assertNotIn("r2FreeRequests", classes[0]["usagePerJob"])

    def test_collect_queries_the_whole_window_without_receipts(self):
        api = Mock()
        api.pages.return_value = [{"created_on": job_cost.iso(0),
                                   "versions": [{"version_id": "v", "percentage": 100}]}]
        api.rest.side_effect = lambda path: (
            [{"id": "ns", "script": "worker", "class": "Queue", "use_sqlite": True}]
            if path.startswith("/workers/durable_objects") else {"annotations": {"workers/tag": "a" * 40}}
        )
        api.jobs.return_value = []
        api.usage.side_effect = lambda kind, names, lo, hi: (
            [{"dimensions": {"datetimeMinute": job_cost.iso(lo)},
              "sum": {"cpuTimeUs": 1000, "requests": 1, "errors": 0}}] if kind == "worker" else []
        )
        plan = SimpleNamespace(scripts=("worker",), metrics_dataset="dataset", database_id="db",
                               staging_bucket="input", completed_bucket="output")
        start, midnight, end = job_cost.DAY - job_cost.MINUTE, job_cost.DAY, job_cost.DAY + job_cost.MINUTE
        report = job_cost.collect(api, plan, start, end)
        api.usage.assert_has_calls([
            call(kind, names, lo, hi)
            for lo, hi in [(start, midnight), (midnight, end)]
            for kind, names in {"worker": ["worker"], "doTime": ["ns"], "doCalls": ["ns"],
                                "d1": ["db"], "r2": ["input", "output"]}.items()
        ], any_order=True)
        self.assertEqual(api.usage.call_count, 10)
        self.assertEqual(report["releases"][0]["classes"], [])
        self.assertEqual(report["usageAccounting"]["unattributedByReason"]["noObservedJob"]["workerCpuMs"], 2)

    def test_sqlite_and_d1_charge_separately_and_unclassified_r2_withholds_total(self):
        namespace = {"ns": {"use_sqlite": True, "class": "DictionaryShard"}}
        do = job_cost.usage_counts("doTime", {"dimensions": {"namespaceId": "ns"}, "sum": {
            "cpuTime": 500_000, "activeTime": 2_000_000, "rowsRead": 2_000_000,
            "rowsWritten": 700_000,
        }}, namespace)
        self.assertEqual(do["dictionaryCpuMs"], 500)
        rows = [self.row("fedora-shape", 1, 60000, size=3_000_000_000, extracted=1)]
        usage = {0: {**do, "d1RowsRead": 2_000_000, "d1RowsWritten": 20_000, "r2ClassA": 1}}
        by_class = job_cost.report(rows, usage, [(0, 120000, "a")])["releases"][0]["classes"][0]
        self.assertEqual(by_class["class"], "large-extract")
        self.assertEqual(by_class["usdListPerJob"]["durableObjects"], 0.7020032)
        self.assertEqual(by_class["usdListPerJob"]["d1"], 0.022)
        self.assertEqual(by_class["usdListPerJob"]["total"], 0.7240077)
        usage[0].update(job_cost.usage_counts("r2", {
            "dimensions": {"actionType": "Unknown"}, "sum": {"requests": 1},
        }, {}))
        by_class = job_cost.report(rows, usage, [(0, 120000, "a")])["releases"][0]["classes"][0]
        self.assertIsNone(by_class["usdListPerJob"]["total"])
        self.assertEqual(job_cost.usage_counts("r2", {
            "dimensions": {"actionType": "DeleteObjects"}, "sum": {"requests": 10},
        }, {}), {"r2FreeRequests": 10})

    def test_failure_report_names_only_the_error_type(self):
        stderr = io.StringIO()
        with TemporaryDirectory() as tmp:
            env = Path(tmp) / "token.env"
            env.write_text(f"CLOUDFLARE_ACCOUNT_ID={'a' * 32}\nCLOUDFLARE_API_TOKEN=tok-SECRET\n")
            argv = ["job_cost", "--token-env", str(env), "--since", "2026-12-01T00:00Z", "--until", "2026-12-02T00:00Z"]
            plan = SimpleNamespace(metrics_dataset="dataset", database_id="db")
            with (patch.object(sys, "argv", argv), patch.object(job_cost.deployment, "load", return_value=plan),
                  patch.object(job_cost, "collect", side_effect=RuntimeError("tok-SECRET /home/x")),
                  redirect_stderr(stderr)):
                self.assertEqual(job_cost.main(), 1)
        self.assertIn("RuntimeError", stderr.getvalue())
        self.assertNotIn("tok-SECRET", stderr.getvalue())
        self.assertNotIn("/home/x", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
