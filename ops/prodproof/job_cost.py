#!/usr/bin/env python3
"""Read Cloudflare analytics and emit list-price job costs grouped by serving release."""

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from math import ceil, isfinite
from pathlib import Path
import re
from statistics import median
import sys
from urllib.parse import quote

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cloud
import deployment

MINUTE = 60_000
DAY = 24 * 60 * MINUTE
LIMIT = 10_000
PRICES = {
    "cpu": {"workerCpuMs": 0.02},
    "requests": {"workerRequests": 0.30},
    "durableObjects": {"doRequests": 0.15, "doActiveGbSeconds": 12.50,
                       "doSqlRowsRead": 0.001, "doSqlRowsWritten": 1.00,
                       "doKvReadUnits": 0.20, "doKvWriteUnits": 1.00, "doKvDeletes": 1.00},
    "r2ClassA": {"r2ClassA": 4.50},
    "r2ClassB": {"r2ClassB": 0.36},
    "d1": {"d1RowsRead": 0.001, "d1RowsWritten": 1.00},
}
R2_A = set("""ListBuckets PutBucket ListObjects PutObject CopyObject CompleteMultipartUpload
    CreateMultipartUpload LifecycleStorageTierTransition ListMultipartUploads UploadPart UploadPartCopy
    ListParts PutBucketEncryption PutBucketCors PutBucketLifecycleConfiguration""".split())
R2_B = set("""HeadBucket HeadObject GetObject UsageSummary GetBucketEncryption GetBucketLocation
    GetBucketCors GetBucketLifecycleConfiguration""".split())
R2_FREE = {"DeleteObject", "DeleteObjects", "DeleteBucket", "AbortMultipartUpload"}
ACCOUNTING_ONLY = {"d1ReadQueries", "d1WriteQueries", "r2FreeRequests"}

QUERIES = {
    "worker": ("workersInvocationsAdaptive", "scriptName_in:$n", "scriptName",
               "requests cpuTimeUs errors"),
    "doTime": ("durableObjectsPeriodicGroups", "namespaceId_in:$n", "namespaceId",
               "cpuTime activeTime rowsRead rowsWritten storageReadUnits storageWriteUnits storageDeletes"),
    "doCalls": ("durableObjectsInvocationsAdaptiveGroups", "namespaceId_in:$n", "namespaceId",
                "requests"),
    "r2": ("r2OperationsAdaptiveGroups", "bucketName_in:$n", "actionType", "requests"),
    "d1": ("d1AnalyticsAdaptiveGroups", "databaseId_in:$n", "databaseId",
           "readQueries writeQueries rowsRead rowsWritten"),
}


def parse_time(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("time requires a UTC offset")
    return int(dt.timestamp() * 1000)


def timestamp(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc)


def iso(ms):
    return timestamp(ms).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Analytics:
    def __init__(self, account, token):
        if not re.fullmatch(r"[a-f0-9]{32}", account):
            raise ValueError("invalid Cloudflare account ID")
        self.account = account
        self.headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    def fetch(self, path, body=None, headers=None):
        _, _, data = cloud.request(cloud.API + path, "GET" if body is None else "POST",
                                   body, self.headers | (headers or {}), retry=True)
        return json.loads(data)

    def rest(self, path):
        payload = self.fetch(f"/accounts/{self.account}{path}")
        if not payload.get("success"):
            raise ValueError("Cloudflare REST request failed")
        return payload["result"]

    def pages(self, path, key):
        for page in range(1, cloud.MAX_PAGES + 1):
            payload = self.fetch(f"/accounts/{self.account}{path}?per_page=100&page={page}")
            if not payload.get("success"):
                raise ValueError("Cloudflare history request failed")
            items = payload["result"][key]
            yield from items
            if len(items) < 100:
                return
        raise ValueError("Cloudflare history exceeded the page limit")

    def jobs(self, dataset, start, end):
        if not re.fullmatch(r"[A-Za-z0-9_]+", dataset):
            raise ValueError("invalid receipt dataset")
        lo, hi = (timestamp(t).strftime("%Y-%m-%d %H:%M:%S") for t in (start, end))
        sql = f"""SELECT index1 AS job, blob2 AS state, double1 AS started, double2 AS finished,
            double4 AS decoded, double12 AS extracted, double19 AS attempt, _sample_interval AS weight,
            double5 AS timeToFirstFileMs, double20 AS firstFileLagMs
            FROM {dataset} WHERE blob1 = 'job' AND blob3 = 'job-receipt/v1'
            AND timestamp >= toDateTime('{lo}') AND timestamp < toDateTime('{hi}')
            ORDER BY finished LIMIT {LIMIT} FORMAT JSON"""
        result = self.fetch(f"/accounts/{self.account}/analytics_engine/sql", sql.encode(),
                            {"Content-Type": "text/plain"})
        rows = result["data"]
        if len(rows) == LIMIT:
            raise ValueError("job receipt query reached its row limit")
        return rows

    def usage(self, kind, names, start, end):
        source, names_filter, dimension, sums = QUERIES[kind]
        field = "datetimeMinute" if kind == "doTime" else "datetime"
        query = f"""query($a:String!,$s:Time!,$e:Time!,$n:[String!]){{viewer{{
            accounts(filter:{{accountTag:$a}}){{{source}(limit:{LIMIT},
            filter:{{{field}_geq:$s,{field}_lt:$e,{names_filter}}}){{
            dimensions{{datetimeMinute {dimension}}} sum{{{sums}}}}}}}}}}}"""
        result = self.fetch("/graphql", {"query": query, "variables": {
            "a": self.account, "s": iso(start), "e": iso(end), "n": names,
        }})
        accounts = (result.get("data") or {}).get("viewer", {}).get("accounts", [])
        if result.get("errors") or len(accounts) != 1:
            raise ValueError(f"{source} unavailable")
        rows = accounts[0][source]
        if len(rows) < LIMIT:
            return rows
        mid = ((start + end) // 2 // MINUTE) * MINUTE
        if mid <= start:
            raise ValueError(f"{source} reached its row limit in one minute")
        return self.usage(kind, names, start, mid) + self.usage(kind, names, mid, end)


def deploy_history(api, script, start):
    path = f"/workers/scripts/{quote(script, safe='')}"
    tags = {}
    events = []
    for item in api.pages(path + "/deployments", "deployments"):
        at = parse_time(item["created_on"])
        versions = item["versions"]
        sha = None
        if len(versions) == 1 and versions[0]["percentage"] == 100:
            version = versions[0]["version_id"]
            if version not in tags:
                detail = api.rest(f"{path}/versions/{quote(version, safe='')}")
                tags[version] = (detail.get("annotations") or {}).get("workers/tag")
            tag = tags[version]
            if isinstance(tag, str) and re.fullmatch(r"[0-9a-f]{40}", tag):
                sha = tag
        events.append((at, sha))
        if at <= start:
            break
    return events


def release_intervals(histories, start, end):
    """Keep cutovers and split deployments as gaps in release attribution."""
    active = [None] * len(histories)
    changes = sorted((at, i, sha) for i, history in enumerate(histories) for at, sha in history if at < end)
    intervals = [(start, None)]
    for at, i, sha in changes:
        active[i] = sha
        common = active[0] if all(tag == active[0] for tag in active) else None
        at = max(start, at)
        if intervals[-1][0] == at:
            intervals[-1] = (at, common)
        elif intervals[-1][1] != common:
            intervals.append((at, common))
    return [(lo, hi, sha) for (lo, sha), (hi, _) in zip(intervals, intervals[1:] + [(end, None)])]


def usage_counts(kind, row, namespaces):
    values = row["sum"]
    if kind == "worker":
        return {"workerCpuMs": values["cpuTimeUs"] / 1000, "workerRequests": values["requests"],
                "workerErrors": values["errors"]}
    if kind == "doTime":
        counts = {"doCpuMs": values["cpuTime"] / 1000,
                  "doActiveGbSeconds": values["activeTime"] / 1e6 * 0.128}
        namespace = namespaces[row["dimensions"]["namespaceId"]]
        if namespace["class"] == "DictionaryShard":
            counts["dictionaryCpuMs"] = counts["doCpuMs"]
        if namespace["use_sqlite"]:
            return {**counts, "doSqlRowsRead": values["rowsRead"], "doSqlRowsWritten": values["rowsWritten"]}
        return {**counts, "doKvReadUnits": values["storageReadUnits"],
                "doKvWriteUnits": values["storageWriteUnits"], "doKvDeletes": values["storageDeletes"]}
    if kind == "doCalls":
        return {"doRequests": values["requests"]}
    if kind == "d1":
        return {"d1Queries": values["readQueries"] + values["writeQueries"],
                "d1ReadQueries": values["readQueries"], "d1WriteQueries": values["writeQueries"],
                "d1RowsRead": values["rowsRead"], "d1RowsWritten": values["rowsWritten"]}
    action = row["dimensions"]["actionType"]
    if action in R2_FREE:
        return {"r2FreeRequests": values["requests"]}
    key = "r2ClassA" if action in R2_A else "r2ClassB" if action in R2_B else "unpricedR2Requests"
    return {key: values["requests"]}


def job_class(job):
    size = int(job["decoded"])
    if size == 0:
        return "zero-staged"
    if size <= 1_000_000_000:
        return "small"
    return "large-extract" if int(job["extracted"]) else "large-other"


def small_job_latency(jobs):
    samples = {"wallMs": [], "timeToFirstFileMs": [], "firstFileLagMs": []}
    for job in jobs:
        samples["wallMs"].append(int(job["finished"]) - int(job["started"]))
        for field in ("timeToFirstFileMs", "firstFileLagMs"):
            raw = job.get(field)
            if raw is not None:
                value = float(raw)
                if isfinite(value) and value >= 0:
                    samples[field].append(value)

    latency = {}
    for field, values in samples.items():
        values.sort()
        n = len(values)
        latency[field] = {"samples": n, "p50": median(values) if n else None,
                          "p95": values[ceil(n * 0.95) - 1] if n else None}
    return latency


def job_overlaps(jobs, minutes):
    """Find the elapsed overlap of each observed attempt with each queried minute."""
    active = defaultdict(list)
    for i, job in enumerate(jobs):
        lo, hi = int(job["started"]), int(job["finished"])
        begin = bisect_left(minutes, lo // MINUTE * MINUTE)
        end = bisect_left(minutes, hi)
        for minute in minutes[begin:end]:
            active[minute].append((i, min(minute + MINUTE, hi) - max(minute, lo)))
    return active


def allocate(jobs, analytics, releases, cohorts):
    """Allocate the legacy estimates and reconcile the same source counters by minute."""
    starts = [lo for lo, _, _ in releases]
    active = job_overlaps(jobs, sorted(analytics))
    costs = [Counter() for _ in jobs]
    classes = defaultdict(Counter)
    remainder = {reason: Counter() for reason in ("rollout", "noObservedJob", "unassignedJob")}
    queried = Counter()
    for minute, counts in analytics.items():
        queried.update(counts)
        k = bisect_right(starts, minute) - 1
        stable = k >= 0 and releases[k][2] is not None and minute + MINUTE <= releases[k][1]
        matches = active.get(minute, [])
        if not stable:
            remainder["rollout"].update(counts)
        elif not matches:
            remainder["noObservedJob"].update(counts)
        elapsed = sum(overlap for _, overlap in matches)
        for i, overlap in matches:
            share = {name: count * overlap / elapsed for name, count in counts.items()}
            costs[i].update(share)
            if stable:
                cohort = cohorts[i]
                if cohort is None:
                    remainder["unassignedJob"].update(share)
                else:
                    classes[cohort].update(share)

    attributed, unattributed = Counter(), Counter()
    for counts in classes.values():
        attributed.update(counts)
    for counts in remainder.values():
        unattributed.update(counts)
    fractions = {}
    for name, total in sorted(queried.items()):
        covered = attributed[name] + unattributed[name]
        fraction = 1 - abs(covered - total) / total if total else float(covered == 0)
        if not fraction >= 0.999:
            raise ValueError(f"{name} usage failed 99.9% reconciliation")
        fractions[name] = fraction
    return costs, classes, {
        "queried": queried,
        "attributed": attributed,
        "unattributed": unattributed,
        "unattributedByReason": remainder,
        "reconciledFraction": fractions,
    }


def report(rows, analytics, releases):
    jobs = list({(j["job"], j["attempt"]): j for j in rows if int(j["finished"]) > int(j["started"])}.values())
    starts = [lo for lo, _, _ in releases]
    cohorts = []
    for job in jobs:
        k = bisect_right(starts, int(job["started"])) - 1
        if k < 0 or int(job["finished"]) >= releases[k][1] or releases[k][2] is None:
            cohorts.append(None)
        else:
            cohorts.append((k, job_class(job), job["state"]))
    costs, accounted, accounting = allocate(jobs, analytics, releases, cohorts)
    release_costs = defaultdict(Counter)
    completed_small_jobs = defaultdict(list)
    for job, key, usage in zip(jobs, cohorts, costs):
        if key is not None:
            k, workload, state = key
            if workload == "small" and state == "completed":
                completed_small_jobs[k].append(job)
            release_costs[key].update({name: count for name, count in usage.items() if name not in ACCOUNTING_ONLY})
            release_costs[key].update({"jobs": 1, "sampledReceipts": int(float(job["weight"]) > 1),
                                       "stagedBytes": int(job["decoded"]),
                                       "wallMs": int(job["finished"]) - int(job["started"])})
    by_interval = defaultdict(list)
    for (k, workload, state), total in sorted(release_costs.items()):
        n = total.pop("jobs")
        samples = total.pop("sampledReceipts")
        bytes_staged = total["stagedBytes"]
        average = {key: round(total[key] / n, 6) for key in sorted(total.keys() | {
            unit for units in PRICES.values() for unit in units
        } | {"doCpuMs", "dictionaryCpuMs", "d1Queries", "workerErrors", "unpricedR2Requests"})}
        usd = {key: sum(total[unit] * rate for unit, rate in units.items()) / n / 1e6
               for key, units in PRICES.items()}
        usd["total"] = None if total["unpricedR2Requests"] else sum(usd.values())
        cpu = (total["workerCpuMs"] + total["doCpuMs"]) / 1000
        by_interval[k].append({
            "class": workload, "state": state, "jobs": n, "sampledReceipts": samples,
            "usagePerJob": average, "cpuSecondsPerJob": round(cpu / n, 6),
            "usdListPerJob": {key: round(cost, 9) if cost is not None else None for key, cost in usd.items()},
            "cpuSecondsPerStagedGb": round(cpu / (bytes_staged / 1e9), 6) if bytes_staged else None,
            "accountedUsage": accounted[k, workload, state],
        })
    return {
        "schema": "job-cost/v1",
        "attribution": "telemetry in active job minutes, split by overlap",
        "unassignedJobs": cohorts.count(None),
        "jobsWithoutTimedWindow": len({(j["job"], j["attempt"]) for j in rows}) - len(jobs),
        "usageAccounting": accounting,
        "releases": [{"sha": sha, "from": iso(lo), "until": iso(hi), "classes": by_interval[k],
                      "smallJobLatency": small_job_latency(completed_small_jobs[k])}
                     for k, (lo, hi, sha) in enumerate(releases) if sha is not None],
    }


def collect(api, plan, start, end):
    with ThreadPoolExecutor(max_workers=len(plan.scripts)) as pool:
        histories = list(pool.map(lambda script: deploy_history(api, script, start), plan.scripts))
    releases = release_intervals(histories, start, end)
    jobs = api.jobs(plan.metrics_dataset, start, end)
    namespaces = api.rest("/workers/durable_objects/namespaces?per_page=1000")
    owned = {ns["id"]: ns for ns in namespaces if ns["script"] in plan.scripts}
    if not owned or len(namespaces) >= 1000:
        raise ValueError("Durable Object namespace inventory unavailable or incomplete")
    resources = {
        "worker": list(plan.scripts), "doTime": list(owned), "doCalls": list(owned),
        "r2": [plan.staging_bucket, plan.completed_bucket], "d1": [plan.database_id],
    }
    # Query every minute even when Analytics Engine has no finished attempt.
    queries = [(kind, names, max(start, day), min(end, day + DAY))
               for day in range(start // DAY * DAY, end, DAY)
               for kind, names in resources.items()]
    analytics = defaultdict(Counter)
    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = [(args[0], pool.submit(api.usage, *args)) for args in queries]
        for kind, future in futures:
            for row in future.result():
                minute = parse_time(row["dimensions"]["datetimeMinute"])
                analytics[minute].update(usage_counts(kind, row, owned))
    return report(jobs, analytics, releases)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=deployment.TARGETS, default="production")
    parser.add_argument("--token-env", required=True, type=Path)
    parser.add_argument("--since", required=True)
    parser.add_argument("--until", required=True)
    args = parser.parse_args()
    try:
        start, end = (parse_time(value) // MINUTE * MINUTE for value in (args.since, args.until))
        if not 0 < end - start <= 7 * DAY:
            raise ValueError("expected a positive window of at most seven days")
        values = deployment.read_env(args.token_env)
        accounts = (values.get("CLOUDFLARE_ACCOUNT_IDS") or values["CLOUDFLARE_ACCOUNT_ID"]).split(",")
        token = values["CLOUDFLARE_API_TOKEN"]
        if not token:
            raise ValueError("Cloudflare analytics token is empty")
        plan = deployment.load(args.target)
        if not plan.metrics_dataset or not plan.database_id:
            raise ValueError("missing Analytics Engine or D1 binding")
        for account in accounts:
            try:
                output = collect(Analytics(account.strip(), token), plan, start, end)
            except cloud.HttpError as error:
                if error.status in (403, 404) and account != accounts[-1]:
                    continue
                raise
            print(json.dumps({"target": args.target, "window": [iso(start), iso(end)], **output}, indent=2))
            return 0
    except (OSError, RuntimeError, TypeError, ValueError, KeyError) as error:
        # Keep paths, response payloads, and token values out of the report.
        detail = str(error) if isinstance(error, (cloud.HttpError, ValueError)) else type(error).__name__
        print(f"job cost receipt unavailable ({detail})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
