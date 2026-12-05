#!/usr/bin/env python3
"""Read Cloudflare Worker health, retained telemetry and dashboard Web Vitals."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import re
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ops" / "prodproof"))
from cloud import API, HttpError, request  # noqa: E402
from deployment import load  # noqa: E402

ID = re.compile(r"[0-9a-f]{32}", re.I)
VERSION = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)
REFERENCE = re.compile(r"(?:[\da-fA-F]{16}(?:-[A-Z]{3})?|r-[\da-fA-F]{20})", re.ASCII)
ROUTE = re.compile(r"(?:/(?:[a-z0-9.-]+|:id)){0,6}/?|/api\?mode=[a-z0-9_-]+")
LAG_SECONDS = 120
WATCH_MINUTES = 30
CHECK_MINUTES = 5

WORKERS = """
query ($account: string!, $scope: AccountWorkersInvocationsAdaptiveFilter_InputObject!) {
  viewer { accounts(filter: {accountTag: $account}) {
    totals: workersInvocationsAdaptive(limit: 100, filter: $scope) {
      dimensions { scriptName }
      sum { requests errors }
      quantiles { cpuTimeP50 cpuTimeP99 }
    }
    outcomes: workersInvocationsAdaptive(limit: 100, filter: {
      AND: [$scope, {status_notin: ["success", "clientDisconnected"]}]
    }) {
      dimensions { scriptName status }
      sum { requests }
    }
  } }
}
"""

# Query each metric over its eligible samples. Missing INP samples, for example,
# must not move the percentile when a visitor leaves without interacting.
VITALS = {
    "lcp_ms": ("largestContentfulPaint", 1000),
    "inp_ms": ("interactionToNextPaint", 1000),
    "cls": ("cumulativeLayoutShift", 1),
}
RUM = """
query ($account: string!, $scope: AccountRumWebVitalsEventsAdaptiveGroupsFilter_InputObject!) {
  viewer { accounts(filter: {accountTag: $account}) {
    %s
  } }
}
""" % "\n".join(
    f"{key}: rumWebVitalsEventsAdaptiveGroups(limit: 1, filter: {{AND: [$scope, {{{metric}_geq: 0}}]}}) "
    f"{{ count quantiles {{ {metric}P75 }} }}" for key, (metric, _) in VITALS.items()
)


class Unavailable(RuntimeError):
    """Fixed diagnostic safe to include in a release receipt."""


class Cloud:
    def __init__(self):
        self.account = os.getenv("CLOUDFLARE_ACCOUNT_ID", "")
        self.analytics = os.getenv("CLOUDFLARE_ANALYTICS_TOKEN", "")
        self.observability = os.getenv("CLOUDFLARE_OBSERVABILITY_TOKEN", "")
        if not ID.fullmatch(self.account) or not self.analytics or not self.observability:
            raise Unavailable("configure Cloudflare account, Analytics and Observability credentials")

    def get(self, path, body=None, *, source, token):
        try:
            _, _, raw = request(API + path, "GET" if body is None else "POST", body,
                                {"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                                timeout=15, retry=True)
            return json.loads(raw)
        except HttpError as error:
            raise Unavailable(f"{source} returned HTTP {error.status}") from None
        except (ValueError, OSError):
            raise Unavailable(f"{source} response unavailable") from None

    def graphql(self, query, scope, source):
        data = self.get("/graphql", {"query": query, "variables": {"account": self.account, "scope": scope}},
                        source=source, token=self.analytics)
        if data.get("errors"):
            raise Unavailable(f"{source} GraphQL query rejected")
        return data["data"]["viewer"]["accounts"][0]

    def rest(self, path, source, body=None, observability=False):
        data = self.get(f"/accounts/{self.account}{path}", body, source=source,
                        token=self.observability if observability else self.analytics)
        if data.get("success") is not True:
            raise Unavailable(f"{source} query rejected")
        return data["result"]

    def telemetry(self, start, end, view, limit, parameters):
        body = {"queryId": "ops-obs-watch", "dry": True, "view": view, "limit": limit,
                "timeframe": {"from": int(start.timestamp()) * 1000, "to": int(end.timestamp()) * 1000},
                "parameters": parameters}
        if view == "calculations":
            body["chartType"] = "aggregate"
        data = self.rest("/workers/observability/telemetry/query", "Workers Observability", body, observability=True)
        if data["run"]["status"] != "COMPLETED":
            raise Unavailable("Workers Observability query incomplete")
        return data


def iso(moment):
    return moment.isoformat(timespec="seconds").replace("+00:00", "Z")


def utc_now():
    return datetime.now(timezone.utc).replace(microsecond=0)


def window(start, end):
    return {"datetime_geq": iso(start), "datetime_lt": iso(end)}


def number(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError("invalid metric")
    return value


def worker_metrics(cloud, start, end, scripts):
    scope = {**window(start, end), "isPreview": 0}
    if all(scripts.values()):
        scope["OR"] = [{"scriptName": script, "scriptVersion": version} for script, version in scripts.items()]
    else:
        scope["scriptName_in"] = list(scripts)
    data = cloud.graphql(WORKERS, scope, "Workers Analytics")
    if len(data["outcomes"]) >= 100:
        raise Unavailable("Worker outcome results reached the query limit")
    stats = {script: {"version": version, "requests": 0, "errors": 0, "error_rate": None,
                      "cpu_p50_ms": None, "cpu_p99_ms": None, "exceededResources": 0, "failed_outcomes": {}}
             for script, version in scripts.items()}
    for row in data["totals"]:
        item = stats[row["dimensions"]["scriptName"]]
        requests = number(row["sum"]["requests"])
        errors = number(row["sum"]["errors"])
        item.update(requests=requests, errors=errors, error_rate=errors / requests if requests else None)
        if requests:
            item["cpu_p50_ms"] = number(row["quantiles"]["cpuTimeP50"]) / 1000
            item["cpu_p99_ms"] = number(row["quantiles"]["cpuTimeP99"]) / 1000
    for row in data["outcomes"]:
        item = stats[row["dimensions"]["scriptName"]]
        item["failed_outcomes"][row["dimensions"]["status"]] = number(row["sum"]["requests"])
    for item in stats.values():
        item["exceededResources"] = item["failed_outcomes"].get("exceededResources", 0)
    return stats


def rum(cloud, start, end, host, base_path):
    sites = cloud.rest("/rum/site_info/list", "Web Analytics sites")
    tags = [site["site_tag"] for site in sites if site.get("host") == host]
    if len(tags) != 1 or not ID.fullmatch(tags[0]):
        raise Unavailable("expected one Web Analytics site for the dashboard hostname")
    paths = ["/", base_path, base_path + "/"] if base_path else ["/"]
    scope = {**window(start, end), "siteTag": tags[0], "requestHost": host, "requestPath_in": paths}
    data = cloud.graphql(RUM, scope, "Web Analytics Core Web Vitals")
    result = {"host": host, "paths": paths}
    for key, (metric, divisor) in VITALS.items():
        rows = data[key]
        samples = number(rows[0]["count"]) if rows else 0
        value = number(rows[0]["quantiles"][f"{metric}P75"]) / divisor if samples else None
        result[key] = {"p75": value, "samples": samples}
    return result


def term(key, *values):
    return {"key": key, "type": "string", "operation": "eq" if len(values) == 1 else "in",
            "value": ",".join(values)}


def telemetry_counts(cloud, start, end, scripts, kind, version_key):
    group = "$metadata.service"
    filters = [term(group, *scripts), term("$metadata.type", kind)]
    if all(scripts.values()):
        filters.append(term(version_key, *scripts.values()))
    data = cloud.telemetry(start, end, "calculations", len(scripts) + 1, {
        "filters": filters, "groupBys": [{"type": "string", "value": group}],
        "calculations": [{"operator": "count", "alias": "events"}],
    })
    calculation, = data["calculations"]
    counts = dict.fromkeys(scripts, 0)
    for row in calculation["aggregates"]:
        name = row["groupKey"]
        if name not in counts:
            raise ValueError("unexpected Worker in telemetry")
        counts[name] = number(row["value"])
    return counts


def lookup(cloud, start, end, scripts, ref):
    limit = 20
    filters = [term("$metadata.service", *scripts), term("$metadata.type", "cf-worker"), term("ref", ref)]
    if all(scripts.values()):
        filters.append(term("$workers.scriptVersion.id", *scripts.values()))
    data = cloud.telemetry(start, end, "events", limit, {"filters": filters})
    starts = set()
    matches = set()
    events = data["events"]["events"]
    if len(events) >= limit:
        raise Unavailable("request ID results reached the query limit")
    for row in events:
        # Project only the Worker-authored, redacted route label and metadata.
        src = row["source"]
        worker = row["$metadata"]["service"]
        if src.get("ref") != ref or worker not in scripts or "route" not in src:
            continue
        version = row["$workers"]["scriptVersion"]["id"]
        route, status = src["route"], src["status"]
        if scripts[worker] and scripts[worker] != version:
            continue
        if not VERSION.fullmatch(version) or not route or not ROUTE.fullmatch(route) or type(status) is not int:
            raise ValueError("invalid request record")
        if status == 0 and src.get("result") is None:
            starts.add((status, route, version))
            continue
        if not 100 <= status <= 599:
            raise ValueError("invalid request record")
        matches.add((status, route, version))
    matches = matches or starts
    if len(matches) > 1:
        raise Unavailable("request ID matched different route records")
    if matches:
        status, route, version = matches.pop()
        return {"status": status, "route": route, "version": version}
    return None


def collect(report, key, read):
    try:
        report[key] = read()
    except Unavailable as error:
        report["failures"].append(f"{key}: {error}")
    except (ValueError, TypeError, KeyError, IndexError, AttributeError):
        report["failures"].append(f"{key}: unexpected Cloudflare response")


def worker_failures(workers, required=None):
    failures = []
    if required and not workers[required]["requests"]:
        failures.append(f"{required}: no invocation samples")
    for script, row in workers.items():
        if row["errors"] or any(row["failed_outcomes"].values()):
            failures.append(f"{script}: Worker failures")
    return failures


def readout(cloud, start, end, scripts, host, base_path, ref=None, required=None):
    report = {"from": iso(start), "to": iso(end), "failures": []}
    reads = {
        "workers": lambda: worker_metrics(cloud, start, end, scripts),
        "log_events": lambda: telemetry_counts(cloud, start, end, scripts, "cf-worker", "$workers.scriptVersion.id"),
        "trace_spans": lambda: telemetry_counts(cloud, start, end, scripts, "span", "faas.version"),
        "rum": lambda: rum(cloud, start, end, host, base_path),
    }
    if ref:
        reads["request_ids"] = lambda: {ref: lookup(cloud, start, end, scripts, ref)}
    with ThreadPoolExecutor(max_workers=len(reads)) as pool:
        futures = {key: pool.submit(read) for key, read in reads.items()}
        for key, future in futures.items():
            collect(report, key, future.result)
    if "workers" in report:
        report["failures"].extend(worker_failures(report["workers"], required))
    if ref and "request_ids" in report and report["request_ids"][ref] is None:
        report["failures"].append("request ID not found in retained logs")
    if not required and "workers" in report and not any(row["requests"] for row in report["workers"].values()):
        report["failures"].append("no invocation samples")
    return report


def serving(cloud, scripts, sha):
    versions = {}
    for script in scripts:
        deployments = cloud.rest(f"/workers/scripts/{script}/deployments", "Workers deployments")
        active, = deployments["deployments"][0]["versions"]
        version = active["version_id"]
        if active["percentage"] != 100 or not VERSION.fullmatch(version):
            raise Unavailable(f"{script}: expected one serving version at 100%")
        detail = cloud.rest(f"/workers/scripts/{script}/versions/{version}", "Workers versions")
        if detail["annotations"]["workers/tag"] != sha:
            raise Unavailable(f"{script}: serving version does not match the release SHA")
        versions[script] = version
    return versions


def watch(cloud, plan, sha):
    scripts = serving(cloud, plan.scripts, sha)
    start = utc_now()
    for minutes in range(CHECK_MINUTES, WATCH_MINUTES + 1, CHECK_MINUTES):
        end = start + timedelta(minutes=minutes)
        time.sleep(max(0, (end - utc_now()).total_seconds() + LAG_SECONDS))
        # Include unversioned platform failures in the health check. The final
        # report is filtered to the exact versions verified above.
        check = {"failures": []}
        collect(check, "health", lambda: worker_metrics(cloud, start, end, dict.fromkeys(scripts)))
        if "health" in check:
            check["failures"].extend(worker_failures(check["health"]))
        if check["failures"]:
            break
    report = readout(cloud, start, end, scripts, plan.route_host, plan.base_path, required=plan.control)
    report["failures"].extend(check["failures"])
    collect(report, "serving_versions", lambda: serving(cloud, scripts, sha))
    if "serving_versions" in report and report["serving_versions"] != scripts:
        report["failures"].append("serving versions changed during the watch")
    report["release_sha"] = sha
    return report


def parse_time(value):
    try:
        moment = datetime.fromisoformat(value)
        if moment.utcoffset() is not None and not moment.microsecond:
            return moment.astimezone(timezone.utc)
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected an ISO 8601 timestamp with timezone and whole seconds")


def worker_selection(parser, names, versions):
    selected = {}
    for value in versions:
        name, _, version = value.partition("=")
        if name not in names or name in selected or not VERSION.fullmatch(version):
            parser.error("--version expects a unique configured WORKER=UUID")
        selected[name] = version.lower()
    return selected or dict.fromkeys(names)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="start", type=parse_time, help="inclusive window start")
    parser.add_argument("--to", dest="end", type=parse_time, help="exclusive window end")
    parser.add_argument("--version", action="append", default=[], metavar="WORKER=UUID",
                        help="select exact Worker versions (repeatable)")
    parser.add_argument("--request-id", help="look up a retained X-Request-ID in the same window")
    parser.add_argument("--watch-release", metavar="GIT_SHA", help="watch a verified release for 30 minutes")
    args = parser.parse_args()
    if args.watch_release and (args.start or args.end or args.version or args.request_id
                               or not re.fullmatch(r"[a-f0-9]{40}", args.watch_release)):
        parser.error("--watch-release requires a full Git SHA and supplies its own window and versions")
    if bool(args.start) != bool(args.end) or args.start and args.start >= args.end:
        parser.error("--from and --to must describe a nonempty window")
    if args.request_id and not REFERENCE.fullmatch(args.request_id):
        parser.error("--request-id must be a Worker request reference")

    plan = load("production")
    scripts = worker_selection(parser, plan.scripts, args.version)
    report = {"failures": []}
    try:
        if not plan.route_host:
            raise Unavailable("production dashboard hostname missing from Wrangler configuration")
        cloud = Cloud()
        if args.watch_release:
            report = watch(cloud, plan, args.watch_release)
        else:
            end = args.end or utc_now() - timedelta(seconds=LAG_SECONDS)
            start = args.start or end - timedelta(minutes=WATCH_MINUTES)
            report = readout(cloud, start, end, scripts, plan.route_host, plan.base_path, args.request_id)
    except Unavailable as error:
        report["failures"].append(str(error))
    except (ValueError, TypeError, KeyError, IndexError, AttributeError):
        report["failures"].append("unexpected Cloudflare response")

    passed = not report["failures"]
    print("PASS obs-watch" if passed else "FAIL obs-watch")
    print(json.dumps(report, sort_keys=True, separators=(",", ":"), allow_nan=False))
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
