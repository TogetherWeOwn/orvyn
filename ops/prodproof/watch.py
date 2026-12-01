"""Post-release probe watch: HTTP probes every interval plus Workers invocation outcomes."""

from datetime import datetime, timedelta, timezone
import time

from deployment import redact

QUERY = """
query ($account: string!, $start: Time!, $end: Time!, $scripts: [string!]!) {
  viewer { accounts(filter: {accountTag: $account}) {
    workersInvocationsAdaptive(limit: 1000, filter: {
      scriptName_in: $scripts, datetime_geq: $start, datetime_lt: $end
    }) { dimensions { scriptName status } sum { requests errors subrequests } }
  } }
}
"""
# A client hanging up is not a Worker failure.
BENIGN = {"success", "clientDisconnected"}


def iso(moment):
    return moment.isoformat(timespec="seconds").replace("+00:00", "Z")


def outcomes(cloud, scripts, start, end, required, attempts=4, delay=60, clock=time):
    """Invocation rows for the window; ``required`` scripts must show traffic (the probes hit them)."""
    for attempt in range(attempts):
        try:
            data = cloud.graphql(QUERY, {"account": cloud.account, "start": iso(start), "end": iso(end),
                                         "scripts": list(scripts)})
            rows = data["viewer"]["accounts"][0]["workersInvocationsAdaptive"]
            seen = {row["dimensions"]["scriptName"] for row in rows if row["sum"]["requests"]}
            if set(required) <= seen:
                return rows
            error = RuntimeError("invocation analytics has no rows for the probed Worker yet")
        except Exception as failure:  # noqa: BLE001 - analytics lag or timeouts; retry then report
            error = failure
        if attempt < attempts - 1:
            clock.sleep(delay)
    raise error


def summarize(rows):
    by_script, errors, unexpected = {}, 0, []
    for row in rows:
        script, status = row["dimensions"]["scriptName"], row["dimensions"]["status"]
        totals = by_script.setdefault(script, {})
        totals[status] = totals.get(status, 0) + row["sum"]["requests"]
        if status not in BENIGN:
            errors += row["sum"]["requests"]
            unexpected.append({"script": script, "status": status, "requests": row["sum"]["requests"]})
    return {"by_script": by_script, "errors": errors, "unexpected": unexpected}


def watch(cloud, target, minutes=30, interval=60, max_errors=0, clock=time):
    start = datetime.now(timezone.utc)
    end = start + timedelta(minutes=minutes)
    probes, failures = 0, []
    while True:
        moment = datetime.now(timezone.utc)
        probes += 1
        if problems := target.probe():
            failures.append({"at": iso(moment), "problems": problems})
        if moment >= end:
            break
        clock.sleep(max(0.0, min(interval, (end - datetime.now(timezone.utc)).total_seconds())))
    receipt = {"start": iso(start), "end": iso(datetime.now(timezone.utc)), "minutes": minutes,
               "probes": probes, "probe_failures": failures}
    try:
        summary = summarize(outcomes(cloud, target.deployment.scripts, start, datetime.now(timezone.utc),
                                     [target.deployment.control], clock=clock))
        receipt["workers"] = summary
        receipt["ok"] = not failures and summary["errors"] <= max_errors
    except Exception as error:  # noqa: BLE001
        receipt["workers"] = {"error": redact(f"{type(error).__name__}: {error}")}
        receipt["ok"] = False
    if failures:
        receipt["failure"] = {"step": "watch", "reason": f"{len(failures)} probe failures"}
    elif "error" in receipt["workers"]:
        receipt["failure"] = {"step": "watch", "reason": "invocation analytics unavailable"}
    elif not receipt["ok"]:
        receipt["failure"] = {"step": "watch", "reason": f"{receipt['workers']['errors']} Worker errors"}
    return receipt
