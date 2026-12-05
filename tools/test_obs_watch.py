"""Regression tests for the Cloudflare release readout."""

from datetime import timedelta
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

spec = importlib.util.spec_from_file_location("obs_watch", Path(__file__).with_name("obs-watch.py"))
obs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(obs)

START = obs.parse_time("2026-12-01T10:00:00Z")
END = obs.parse_time("2026-12-01T10:30:00Z")
VERSION = "12345678-2222-3333-4444-123456789abc"
REF = "abcdef0123456789"


class Observability(unittest.TestCase):
    def test_worker_counts_and_percentiles_preserve_scope(self):
        cloud = Mock()
        cloud.graphql.return_value = {
            "totals": [{"dimensions": {"scriptName": "control"}, "sum": {"requests": 100, "errors": 2},
                        "quantiles": {"cpuTimeP50": 4500, "cpuTimeP99": 23000}}],
            "outcomes": [{"dimensions": {"scriptName": "control", "status": "exceededResources"},
                          "sum": {"requests": 1}}],
        }
        stats = obs.worker_metrics(cloud, START, END, {"control": VERSION, "articles": VERSION})
        self.assertEqual(cloud.graphql.call_args.args[1]["OR"],
                         [{"scriptName": name, "scriptVersion": VERSION} for name in stats])
        self.assertEqual(stats["control"]["error_rate"], 0.02)
        self.assertEqual(stats["control"]["exceededResources"], 1)
        self.assertEqual(stats["control"]["cpu_p50_ms"], 4.5)
        self.assertEqual(stats["control"]["cpu_p99_ms"], 23)
        self.assertIsNone(stats["articles"]["error_rate"])
        self.assertEqual(obs.worker_failures(stats), ["control: Worker failures"])

    def test_rum_projects_only_dashboard_paths_and_reports_unsampled_inp(self):
        cloud = Mock()
        cloud.rest.return_value = [{"site_tag": "a" * 32, "host": "dashboard.example"}, {"site_tag": "b" * 32}]
        cloud.graphql.return_value = {
            "lcp_ms": [{"count": 10, "quantiles": {"largestContentfulPaintP75": 253000}}],
            "inp_ms": [],
            "cls": [{"count": 8, "quantiles": {"cumulativeLayoutShiftP75": 0.024}}],
        }
        metrics = obs.rum(cloud, START, END, "dashboard.example", "/downloads")
        scope = cloud.graphql.call_args.args[1]
        self.assertEqual(scope["requestPath_in"], ["/", "/downloads", "/downloads/"])
        self.assertEqual(scope["siteTag"], "a" * 32)
        self.assertEqual(metrics["lcp_ms"], {"p75": 253, "samples": 10})
        self.assertEqual(metrics["inp_ms"], {"p75": None, "samples": 0})
        self.assertEqual(metrics["cls"], {"p75": 0.024, "samples": 8})

    def test_lookup_projects_structured_route_and_ignores_raw_request(self):
        cloud = Mock()
        record = {"source": {"ref": REF, "route": "/api/audit/:id", "status": 404},
                  "$workers": {"scriptVersion": {"id": VERSION}},
                  "$metadata": {"service": "control"},
                  "request": {"url": "https://dashboard.example/?secret=example"}}
        cloud.telemetry.return_value = {"events": {"events": [record, record]}}
        match = obs.lookup(cloud, START, END, {"control": VERSION}, REF)
        self.assertEqual(match, {"route": "/api/audit/:id", "status": 404, "version": VERSION})
        for route in ("/app.js", "/translations/es.json", "/api?mode=add_orphan"):
            with self.subTest(route=route):
                record["source"]["route"] = route
                self.assertEqual(obs.lookup(cloud, START, END, {"control": VERSION}, REF)["route"], route)
        record["source"]["route"] = "/api?token=example"
        with self.assertRaises(ValueError):
            obs.lookup(cloud, START, END, {"control": VERSION}, REF)

    def test_lookup_prefers_response_and_can_resolve_a_start_on_its_own(self):
        cloud = Mock()
        route = "/api?mode=queue"
        start = {"source": {"ref": REF, "route": route, "status": 0},
                 "$workers": {"scriptVersion": {"id": VERSION}},
                 "$metadata": {"service": "control"}}
        ready = {**start, "source": {**start["source"], "status": 200, "result": "response_ready"}}
        cloud.telemetry.return_value = {"events": {"events": [start, ready]}}
        self.assertEqual(obs.lookup(cloud, START, END, {"control": VERSION}, REF),
                         {"route": route, "status": 200, "version": VERSION})
        cloud.telemetry.return_value = {"events": {"events": [start]}}
        self.assertEqual(obs.lookup(cloud, START, END, {"control": VERSION}, REF),
                         {"route": route, "status": 0, "version": VERSION})

    def test_unavailable_source_cannot_pass(self):
        cloud = Mock()
        cloud.graphql.side_effect = obs.Unavailable("Workers Analytics unavailable")
        cloud.rest.return_value = []
        cloud.telemetry.return_value = {"calculations": [{"aggregates": []}], "events": {"events": []}}
        report = obs.readout(cloud, START, END, {"control": VERSION}, "dashboard.example", "", REF)
        self.assertEqual(report["failures"], [
            "workers: Workers Analytics unavailable",
            "rum: expected one Web Analytics site for the dashboard hostname",
            "request ID not found in retained logs",
        ])
        self.assertEqual(report["trace_spans"], {"control": 0})

    def test_release_checks_full_window_and_pins_final_readout(self):
        plan = SimpleNamespace(scripts=("control",), control="control", route_host="dashboard.example", base_path="")
        versions = {"control": VERSION}
        metrics = {"control": {"errors": 0, "failed_outcomes": {}}}
        cloud = Mock()
        with (patch.object(obs, "utc_now", return_value=START),
              patch.object(obs.time, "sleep") as sleep,
              patch.object(obs, "serving", return_value=versions) as serving,
              patch.object(obs, "worker_metrics", return_value=metrics) as analytics,
              patch.object(obs, "readout", return_value={"failures": []}) as readout):
            result = obs.watch(cloud, plan, "a" * 40)
        self.assertEqual(sleep.call_count, 6)
        self.assertEqual(analytics.call_args.args, (cloud, START, END, {"control": None}))
        self.assertEqual(readout.call_args.args[:4], (cloud, START, END, versions))
        self.assertEqual(serving.call_count, 2)
        self.assertFalse(result["failures"])

    def test_release_reports_regression_at_first_checkpoint(self):
        plan = SimpleNamespace(scripts=("control",), control="control", route_host="dashboard.example", base_path="")
        metrics = {"control": {"errors": 1, "failed_outcomes": {"exceededResources": 1}}}
        with (patch.object(obs, "utc_now", return_value=START), patch.object(obs.time, "sleep") as sleep,
              patch.object(obs, "serving", return_value={"control": VERSION}),
              patch.object(obs, "worker_metrics", return_value=metrics),
              patch.object(obs, "readout", return_value={"failures": []}) as readout):
            result = obs.watch(Mock(), plan, "a" * 40)
        sleep.assert_called_once_with(5 * 60 + obs.LAG_SECONDS)
        self.assertEqual(readout.call_args.args[2], START + timedelta(minutes=5))
        self.assertEqual(result["failures"], ["control: Worker failures"])


if __name__ == "__main__":
    unittest.main()
