import unittest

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
        }, {}), {})


if __name__ == "__main__":
    unittest.main()
