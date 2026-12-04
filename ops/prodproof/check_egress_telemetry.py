"""Verify credential canaries and outbound spans in Cloudflare telemetry exports."""

import argparse
import json
import re
from pathlib import Path
from urllib.parse import unquote


class VerificationError(ValueError):
    """A safe finding to report without printing the export."""


def verify(canaries, log_export, trace_export, expected, forbidden):
    if not isinstance(canaries, dict) or not canaries or any(
        not re.fullmatch(r"[a-z][a-z0-9_]*", label)
        or not isinstance(value, str)
        or len(value) < 16
        for label, value in canaries.items()
    ) or len(set(canaries.values())) != len(canaries):
        raise VerificationError("use distinct labeled fixture canaries of at least 16 characters")

    exports = {"logs": log_export, "traces": trace_export}
    for kind, export in exports.items():
        if export.get("success") is not True:
            raise VerificationError(f"{kind} export did not succeed")
    logs = log_export["result"]["events"]["events"]
    traces = trace_export["result"]["events"]["events"]
    if not logs or any(row.get("$metadata", {}).get("type") != "cf-worker" for row in logs):
        raise VerificationError("the log export must contain Worker log records")
    spans = [
        row for row in traces if row.get("$metadata", {}).get("type") == "span"
    ]
    if not spans:
        raise VerificationError("the trace export must contain span records")

    findings = []
    for kind, export in exports.items():
        raw = json.dumps(export, ensure_ascii=False)
        decoded = unquote(unquote(raw))
        for label, value in canaries.items():
            escaped = json.dumps(value, ensure_ascii=False)[1:-1]
            if escaped in raw or value in decoded or escaped in decoded:
                findings.append((kind, label))
    if findings:
        labels = ", ".join(f"{kind}/{label}" for kind, label in findings)
        raise VerificationError(f"credential canaries appeared in telemetry ({labels})")

    expected = set(expected)
    observed = {
        (row["$metadata"].get("service"), row.get("source", {}).get("name"))
        for row in spans
    }
    if missing := sorted(expected - observed):
        raise VerificationError(f"missing expected outbound spans: {missing}")
    if unexpected := sorted(set(forbidden) & observed):
        raise VerificationError(f"found forbidden outbound spans: {unexpected}")
    return {
        "logs": len(logs),
        "spans": len(spans),
        "canaries_checked": len(canaries),
        "credential_matches": 0,
        "outbound_spans": sorted(expected),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--canaries", type=Path, required=True)
    parser.add_argument("--logs", type=Path, required=True)
    parser.add_argument("--traces", type=Path, required=True)
    parser.add_argument(
        "--expect-span", nargs=2, action="append", metavar=("WORKER", "NAME"), required=True
    )
    parser.add_argument(
        "--forbid-span", nargs=2, action="append", metavar=("WORKER", "NAME"), default=[]
    )
    args = parser.parse_args()
    try:
        result = verify(
            *(json.loads(path.read_text()) for path in (args.canaries, args.logs, args.traces)),
            map(tuple, args.expect_span),
            map(tuple, args.forbid_span),
        )
    except VerificationError as error:
        parser.exit(1, f"{error}\n")
    except (OSError, ValueError, AttributeError, KeyError, TypeError):
        parser.exit(1, "could not read Cloudflare telemetry exports and fixture canaries\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
