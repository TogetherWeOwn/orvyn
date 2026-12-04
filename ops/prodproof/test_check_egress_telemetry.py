import unittest
from urllib.parse import quote, quote_plus

from check_egress_telemetry import VerificationError, verify


CANARY = "fixture%2Fpath%2Bquery val&2"
WORKER = "fixture-egress"


def export(*rows):
    return {"success": True, "result": {"events": {"events": rows}}}


def row(kind, name=None, **source):
    return {"$metadata": {"type": kind, "service": WORKER}, "source": {"name": name, **source}}


class TelemetryScanTest(unittest.TestCase):
    def scan(self, logs, traces, row_limit=100):
        return verify(
            {"fixture_token": CANARY},
            logs,
            traces,
            [(WORKER, "outbound.fetch")],
            [(WORKER, "fetch")],
            row_limit,
        )

    def test_scans_complete_clean_samples(self):
        result = self.scan(export(row("cf-worker")), export(row("span", "outbound.fetch")))
        self.assertEqual(result["credential_matches"], 0)
        self.assertEqual(result["outbound_spans"], [(WORKER, "outbound.fetch")])

    def test_rejects_plain_and_encoded_canaries_without_printing_values(self):
        clean_logs = export(row("cf-worker"))
        with self.assertRaisesRegex(VerificationError, "logs/fixture_token") as finding:
            self.scan(export(row("cf-worker", message=CANARY)), export(row("span", "outbound.fetch")))
        self.assertNotIn(CANARY, str(finding.exception))
        encoded = quote(CANARY, safe="")
        for value in (encoded, quote_plus(CANARY, safe=""), quote(encoded, safe="")):
            with self.subTest(encoded=value), self.assertRaisesRegex(VerificationError, "traces/fixture_token"):
                self.scan(clean_logs, export(row("span", "outbound.fetch", target=value)))
        with self.assertRaisesRegex(VerificationError, "traces/fixture_token"):
            self.scan(clean_logs, export(row("span_event", message=CANARY[:18].upper()),
                                         row("span", "outbound.fetch")))

    def test_rejects_missing_coverage_and_native_egress_fetch(self):
        clean_logs = export(row("cf-worker"))
        with self.assertRaisesRegex(VerificationError, "missing expected outbound spans"):
            self.scan(clean_logs, export(row("span", "handler")))
        with self.assertRaisesRegex(VerificationError, "forbidden outbound spans"):
            self.scan(clean_logs, export(row("span", "outbound.fetch"), row("span", "fetch")))
        with self.assertRaisesRegex(VerificationError, "query row limit"):
            self.scan(clean_logs, export(row("span", "outbound.fetch")), row_limit=1)


if __name__ == "__main__":
    unittest.main()
