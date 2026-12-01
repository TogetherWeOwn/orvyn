"""One end-to-end proof run against a deployed target.

preflight -> fixture publish -> submit -> SHA-256 readback -> history and file removal
-> staging/journal cleanup audit, with settings, provider counters, the R2 grant and the
fixture origin always restored. Each step lands in the receipt; nothing is inferred.
"""

from contextlib import ExitStack
import copy
import fcntl
import json
from pathlib import Path
import re
import secrets
import time

import fixtures
import origin

JOB = re.compile(r"job-[A-Za-z0-9_-]{22}")
TERMINAL = {"completed", "failed", "deleted"}
JOURNALS = ("staging_uploads", "final_uploads", "completed_objects")
PROVIDER_TABLES = ("server_stats", "server_transfer_daily", "server_quota_reset", "server_counters_reset")
INTEGRATIONS = ("webhooks", "notifications", "feeds", "scheduled_actions")


class ProofFailure(Exception):
    def __init__(self, step, reason):
        super().__init__(f"{step}: {reason}")
        self.step, self.reason = step, reason


def check(condition, step, reason):
    if not condition:
        raise ProofFailure(step, reason)


def wait(probe, timeout, interval=5):
    end = time.monotonic() + timeout
    while True:
        if result := probe():
            return result
        if time.monotonic() >= end:
            return None
        time.sleep(interval)


def phases(audit):
    """Seconds spent in each phase, oldest first, from the job audit trail."""
    events = sorted((event for event in audit if isinstance(event.get("at"), int)), key=lambda e: e["at"])
    out = []
    for current, following in zip(events, events[1:] + [None], strict=True):
        out.append({"phase": current["phase"], "state": current["state"], "at": current["at"],
                    "seconds": (following["at"] - current["at"]) if following else None})
    return out


class Run:
    def __init__(self, cloud, target, deployment, operator, sha, cases, directory, timeout=1800):
        self.cloud, self.target, self.deployment = cloud, target, deployment
        self.operator, self.sha, self.cases = operator, sha, cases
        self.directory = Path(directory)
        self.timeout = timeout
        self.tag = "proof-" + secrets.token_hex(4)
        self.database = deployment.database_id or cloud.database_id(deployment.database)
        self.receipt = {"target": target.name, "sha": sha, "tag": self.tag, "steps": [], "jobs": {},
                        "cleanup_errors": []}
        self.jobs = {}
        self.endpoint = None

    # -- bookkeeping -----------------------------------------------------------------
    def step(self, name, **detail):
        self.receipt["steps"].append({"step": name, "at": int(time.time()), **detail})

    def row(self, job):
        check(JOB.fullmatch(job), "submit", f"unexpected job id {job!r}")
        found = self.cloud.sql(self.database, """
            SELECT state, phase, finished, running, cleanup, hidden, history_removed, output,
                   remove_output_after, failure, done_bytes, snapshot IS NULL AS snapshot_cleared
            FROM jobs WHERE id = ?""", job)
        return found[0] if found else None

    # -- steps -----------------------------------------------------------------------
    def lock(self, stack):
        path = self.operator["targets"][self.target.name]["lock"]
        handle = stack.enter_context(open(path, "a"))
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ProofFailure("lock", f"another acceptance run holds {path}") from None
        self.step("lock", path=path)

    def preflight(self):
        serving = {}
        for script in self.deployment.scripts:
            versions = self.cloud.serving(script)
            serving[script] = [{"version": v, "percent": p, "tag": t} for v, p, t in versions]
            check(len(versions) == 1 and versions[0][1] == 100 and versions[0][2] == self.sha, "preflight",
                  f"{script} serves {[(p, t) for _, p, t in versions]} instead of 100% {self.sha[:12]}")
        baseline, _ = self.target.settings()
        check(baseline["destination"]["kind"] == "r2", "preflight",
              f"destination is {baseline['destination']['kind']}, readback needs r2")
        check(not self.target.mode("queue")["queue"]["slots"], "preflight", "queue is not empty")
        busy = self.cloud.sql(self.database, "SELECT id FROM jobs WHERE running OR cleanup LIMIT 3")
        check(not busy, "preflight", f"jobs still running or cleaning: {[r['id'] for r in busy]}")
        check(not self.target.json("/api/admin")["post_processing_paused"], "preflight",
              "post-processing is paused")
        active = [key for key in INTEGRATIONS if baseline.get(key)]
        check(not active, "preflight", f"fixture jobs would trigger configured {', '.join(active)}")
        self.baseline = baseline
        self.step("preflight", serving=serving, destination="r2")

    def prepare(self):
        self.manifests, self.items, self.indexes = {}, {}, {}
        for case in self.cases:
            source = Path(case) if Path(case).is_dir() else None
            label = source.name if source else case
            directory = source or (self.directory / "fixtures" / case)
            if not source:
                fixtures.build(case, directory)
            manifest = fixtures.load(directory)
            nzb = self.directory / f"{label}.nzb"
            self.items.update(origin.publish(directory, nzb))
            self.manifests[label] = manifest
            self.indexes[label] = nzb
        self.step("fixtures", cases={label: {"files": len(m["files"]), "members": len(m["members"]),
                                             "bytes": sum(f["bytes"] for f in m["files"])}
                                     for label, m in self.manifests.items()}, articles=len(self.items))

    def configure(self, endpoint):
        cfg = self.operator["origin"]

        def edit(config):
            for provider in config["servers"]:
                provider["enabled"] = False
            config["servers"].append({
                "host": endpoint["host"], "port": endpoint["port"], "connections": cfg.get("connections", 4),
                "tier": 0, "enabled": True, "transport": {"mode": "direct_tls"},
                "login": {"username": endpoint["credentials"]["user"],
                          "password": endpoint["credentials"]["password"]},
            })
            config["reject_duplicates"] = False
            config["reject_duplicate_names"] = False
            config["download"].update(preflight=False, minimum_completion_percent=0)
        self.target.save_settings(edit)
        self.step("configure", provider=endpoint["host"])

    def submit(self):
        for label, nzb in self.indexes.items():
            job = self.target.submit(f"{self.tag}-{label}.nzb", nzb.read_bytes())
            check(JOB.fullmatch(job), "submit", f"unexpected job id {job!r}")
            self.jobs[label] = job
            self.receipt["jobs"][label] = {"id": job, "submitted": int(time.time())}
        self.step("submit", jobs=dict(self.jobs))

    def settle(self):
        for label, job in self.jobs.items():
            entry = self.receipt["jobs"][label]
            remaining = max(60, self.timeout - (time.time() - entry["submitted"]))
            row = wait(lambda job=job: (r := self.row(job)) and r["state"] in TERMINAL and not r["cleanup"] and r,
                       remaining, interval=10)
            entry["audit"] = phases(self.target.audit(job))
            check(row, "terminal", f"{label} {job} not terminal after {self.timeout}s")
            entry.update(state=row["state"], done_bytes=row["done_bytes"], finished=row["finished"],
                         seconds=(row["finished"] or int(time.time())) - entry["submitted"])
            check(row["state"] == "completed", "terminal", f"{label} {job} {row['state']}: {row['failure']}")
            base = self.baseline["completed_path"].rstrip("/") + "/"
            check(row["output"] and row["output"].startswith(base), "terminal",
                  f"{label} output {row['output']!r} is outside {base}")
            entry["prefix"] = row["output"][len(base):].rstrip("/") + "/"
        self.step("terminal", jobs={label: self.receipt["jobs"][label]["state"] for label in self.jobs})

    def readback(self, s3):
        bucket, matched, total = self.deployment.completed_bucket, 0, 0
        for label in self.jobs:
            entry = self.receipt["jobs"][label]
            listed = s3.list(bucket, entry["prefix"])
            entry["published"] = len(listed)
            results = []
            for member in self.manifests[label]["members"]:
                total += 1
                keys = [key for key in listed if key == entry["prefix"] + member["path"]
                        or key.endswith("/" + member["path"])]
                check(len(keys) == 1, "readback", f"{label}: {member['path']} published {len(keys)} times")
                size, digest = s3.sha256(bucket, keys[0])
                ok = size == member["bytes"] and digest == member["sha256"]
                results.append({"path": member["path"], "key": keys[0], "bytes": size, "sha256": digest, "ok": ok})
                matched += ok
            entry["readback"] = results
            check(all(r["ok"] for r in results), "readback", f"{label}: SHA-256 mismatch")
        self.receipt["sha256"] = {"matched": matched, "expected": total}
        self.step("readback", matched=matched, expected=total)

    def remove(self):
        for label, job in self.jobs.items():
            self.target.mode("history", "POST", name="delete", value=job, del_files=1)
            row = wait(lambda job=job: (r := self.row(job)) and r["history_removed"] and not r["cleanup"]
                       and r["remove_output_after"] is None and r, 300)
            check(row, "remove", f"{label} {job} history and files not removed within 300s")
        self.step("remove", jobs=len(self.jobs))

    def leftovers(self, s3, label, job):
        """Staging objects, multipart uploads, journal rows and published files left for one job."""
        staging, completed = self.deployment.staging_bucket, self.deployment.completed_bucket
        found = {}
        for prefix in (f"_staging/{job}-", f"_indexes/{job}.nzb", f"_indexes/grab/{job}/"):
            if keys := s3.list(staging, prefix):
                found[f"{staging}/{prefix}"] = len(keys)
            if uploads := s3.uploads(staging, prefix):
                found[f"{staging}/{prefix} uploads"] = len(uploads)
        if prefix := self.receipt["jobs"][label].get("prefix"):
            if keys := s3.list(completed, prefix):
                found[f"{completed}/{prefix}"] = len(keys)
            if uploads := s3.uploads(completed, prefix):
                found[f"{completed}/{prefix} uploads"] = len(uploads)
        for table in JOURNALS:
            if self.cloud.sql(self.database, f"SELECT 1 FROM {table} WHERE job_id = ? LIMIT 1", job):
                found[table] = 1
        row = self.row(job)
        if not (row and row["finished"] and row["snapshot_cleared"] and not row["running"]):
            found["job row"] = 1
        return found

    def audit(self, s3):
        leftovers = {}
        for label, job in self.jobs.items():
            found = self.receipt["jobs"][label]["cleanup"] = self.leftovers(s3, label, job)
            if found:
                leftovers[label] = found
        self.step("cleanup_audit", clean=not leftovers)
        check(not leftovers, "cleanup_audit", f"leftovers {leftovers}")

    # -- always-run restoration -------------------------------------------------------
    def restore(self, s3):
        errors = self.receipt["cleanup_errors"]

        def attempt(label, action):
            try:
                action()
            except Exception as error:  # noqa: BLE001 - restoration must try everything
                errors.append(f"{label}: {type(error).__name__}: {error}")

        for job in self.jobs.values():
            def settle_job(job=job):
                row = self.row(job)
                if row and row["finished"] is None:
                    self.target.mode("queue", "POST", name="delete", value=job)
                    row = wait(lambda: (r := self.row(job)) and r["finished"] is not None and not r["cleanup"]
                               and r, 300)
                if row and not row["history_removed"] and row["state"] in {"completed", "failed"}:
                    self.target.mode("history", "POST", name="delete", value=job, archive=row["hidden"],
                                     del_files=1)
                    wait(lambda: (r := self.row(job)) and r["history_removed"] and not r["cleanup"]
                         and r["remove_output_after"] is None, 300)
            attempt(f"job {job}", settle_job)
        if hasattr(self, "baseline"):
            def settings():
                self.target.save_settings(lambda config: (config.clear(), config.update(copy.deepcopy(self.baseline))))
                restored, _ = self.target.settings()
                if restored != self.baseline:
                    raise RuntimeError("settings differ from the recorded baseline")
            attempt("settings", settings)
        if self.endpoint:
            host, port = self.endpoint["host"], self.endpoint["port"]
            for table in PROVIDER_TABLES:
                def counters(table=table):
                    if self.cloud.sql(self.database, "SELECT 1 FROM sqlite_master WHERE type='table' AND name = ?",
                                      table):
                        self.cloud.sql(self.database, f"DELETE FROM {table} WHERE host = ? AND port = ?", host, port)
                        if self.cloud.sql(self.database, f"SELECT 1 FROM {table} WHERE host = ? AND port = ? LIMIT 1",
                                          host, port):
                            raise RuntimeError("rows remain")
                attempt(f"provider counters {table}", counters)
        if s3:
            for label, job in self.jobs.items():
                # The pipeline keeps a history copy of the index in the completed bucket.
                attempt(f"history index {job}", lambda job=job: s3.delete(
                    self.deployment.completed_bucket, f"_indexes/{job}.nzb"))
                if prefix := self.receipt["jobs"][label].get("prefix"):
                    def leftover(prefix=prefix):
                        for key in s3.list(self.deployment.completed_bucket, prefix):
                            s3.delete(self.deployment.completed_bucket, key)
                    attempt(f"published files {job}", leftover)
            for label, job in self.jobs.items():
                entry = self.receipt["jobs"][label]
                if "cleanup" in entry:
                    continue

                def audit_job(label=label, job=job, entry=entry):
                    entry["cleanup"] = self.leftovers(s3, label, job)
                    if entry["cleanup"]:
                        raise RuntimeError(f"leftovers {entry['cleanup']}")
                attempt(f"cleanup audit {job}", audit_job)
        self.step("restore", errors=len(errors))

    # -- driver ----------------------------------------------------------------------
    def execute(self):
        self.directory.mkdir(parents=True, exist_ok=True)
        lease = origin.Lease(self.cloud, self.operator["origin"], self.directory)
        failure, current = None, "start"
        try:
            with ExitStack() as stack:
                current = "lock"
                self.lock(stack)
                s3 = None
                try:
                    current = "preflight"
                    self.preflight()
                    current = "fixtures"
                    self.prepare()
                    current = "publish"
                    s3 = stack.enter_context(self.cloud.r2_grant(
                        (self.deployment.staging_bucket, self.deployment.completed_bucket), f"proof {self.tag}"))
                    self.endpoint = lease.open(self.items, self.operator["origin"].get("connections", 4))
                    self.step("publish", host=self.endpoint["host"], port=self.endpoint["port"])
                    steps = (("configure", lambda: self.configure(self.endpoint)),
                             ("submit", self.submit), ("terminal", self.settle),
                             ("readback", lambda: self.readback(s3)), ("remove", self.remove),
                             ("cleanup_audit", lambda: self.audit(s3)))
                    for current, action in steps:  # noqa: B007 - the except clause reads current
                        action()
                except ProofFailure as error:
                    failure = error
                except Exception as error:  # noqa: BLE001 - unexpected errors become a FAIL receipt
                    failure = ProofFailure(current, f"{type(error).__name__}: {error}")
                finally:
                    self.receipt["origin"] = lease.stats()
                    self.restore(s3)
                    self.receipt["cleanup_errors"] += lease.retire()
        except ProofFailure as error:
            failure = failure or error
        except Exception as error:  # noqa: BLE001 - grant revocation or lock release failed
            self.receipt["cleanup_errors"].append(f"teardown: {type(error).__name__}: {error}")
        if failure is None and self.receipt["cleanup_errors"]:
            failure = ProofFailure("restore", "; ".join(self.receipt["cleanup_errors"]))
        self.receipt["ok"] = failure is None
        if failure:
            self.receipt["failure"] = {"step": failure.step, "reason": failure.reason}
        (self.directory / "receipt.json").write_text(json.dumps(self.receipt, indent=2, default=str) + "\n")
        return self.receipt
