from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import copy
import fcntl
import json
import os
from pathlib import Path
import re
import secrets
import signal
import stat
import time
import urllib.parse

from cloud import HttpError
from deployment import redact, register_secret
import fixtures
import origin

JOB = re.compile(r"job-[A-Za-z0-9_-]{22}")
TAG = re.compile(r"proof-[0-9a-f]{8}")
TERMINAL = {"completed", "failed", "deleted"}
JOURNALS = ("staging_uploads", "folder_objects", "final_uploads", "final_objects", "completed_objects")
PROVIDER_TABLES = ("server_stats", "server_transfer_daily", "server_quota_reset", "server_counters_reset")
INTEGRATIONS = ("webhooks", "notifications", "feeds", "scheduled_actions")
FORCE = 2
OPEN_TIMEOUT = 10
JOB_NAME_CHARS = 80
READBACK_STREAMS = 4
GRANT_SECONDS, GRANT_SECONDS_PER_JOB = 1200, 600  # A job may take 300 s to stop and 300 s to be removed.


class ProofFailure(Exception):
    def __init__(self, step, reason):
        reason = redact(reason)
        super().__init__(f"{step}: {reason}")
        self.step, self.reason = step, reason


class Interrupted(BaseException):
    pass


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
    events = sorted((event for event in audit if isinstance(event.get("at"), int)), key=lambda e: e["at"])
    out = []
    for current, following in zip(events, events[1:] + [None], strict=True):
        out.append({"phase": current["phase"], "state": current["state"], "at": current["at"],
                    "seconds": (following["at"] - current["at"]) if following else None})
    return out


def owned(settings):
    return {
        "servers": {f"{s['host']}:{s['port']}": bool(s.get("enabled")) for s in settings["servers"]},
        "reject_duplicates": settings.get("reject_duplicates"),
        "reject_duplicate_names": settings.get("reject_duplicate_names"),
        "preflight": settings["download"].get("preflight"),
        "minimum_completion_percent": settings["download"].get("minimum_completion_percent"),
    }


def restore_owned(config, baseline, fixture):
    config["servers"] = [s for s in config["servers"] if f"{s['host']}:{s['port']}" != fixture]
    for server in config["servers"]:
        key = f"{server['host']}:{server['port']}"
        if key in baseline["servers"]:
            server["enabled"] = baseline["servers"][key]
    for key in ("reject_duplicates", "reject_duplicate_names"):
        config[key] = baseline[key]
    config["download"]["preflight"] = baseline["preflight"]
    config["download"]["minimum_completion_percent"] = baseline["minimum_completion_percent"]


def owned_restored(settings, baseline, fixture):
    current = owned(settings)
    return (fixture not in current["servers"]
            and all(current["servers"].get(key) == value for key, value in baseline["servers"].items())
            and all(current[key] == baseline[key] for key in baseline if key != "servers"))


def read_recovery_journal(directory):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC
    path = directory / "state.json"
    with ExitStack() as stack:
        dfd = os.open(directory, flags | os.O_DIRECTORY)
        stack.callback(os.close, dfd)
        origin._owned(dfd, directory, 0o022)
        fd = os.open(path.name, flags | os.O_NONBLOCK, dir_fd=dfd)
        stack.callback(os.close, fd)
        if not stat.S_ISREG(origin._owned(fd, path, 0o077).st_mode):
            raise PermissionError(f"{path} is not a regular file")
        with open(fd, encoding="utf-8", closefd=False) as handle:
            return json.load(handle)


class Run:
    def __init__(self, cloud, target, deployment, operator, sha, cases, directory, timeout=1800, state=None,
                 transport="direct_tls"):
        self.cloud, self.target, self.deployment = cloud, target, deployment
        self.operator, self.sha, self.cases = operator, sha, cases
        self.directory = Path(directory)
        self.timeout = timeout
        self.transport = transport
        self.database = deployment.database_id or cloud.database_id(deployment.database)
        self.receipt = {"target": target.name, "sha": sha, "transport": transport, "steps": [], "jobs": {},
                        "cleanup_errors": []}
        self.load(state or {"target": target.name, "sha": sha, "tag": "proof-" + secrets.token_hex(4),
                            "control": deployment.control, "database": self.database,
                            "host": urllib.parse.urlsplit(target.url).hostname, "jobs": {}, "prefixes": {}})

    def load(self, state):
        self.state = state
        self.state.setdefault("prefixes", {})
        self.tag = self.receipt["tag"] = self.state["tag"]
        for label, job in self.state["jobs"].items():
            self.receipt["jobs"].setdefault(label, {"id": job})

    @property
    def jobs(self):
        return self.state["jobs"]

    def journal(self, **changes):
        updated = {**self.state, **changes}
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = self.directory / "state.json"
        pending = path.with_suffix(".pending")
        pending.write_text(json.dumps(updated, indent=2) + "\n")
        pending.replace(path)
        self.state.update(changes)

    def record_fact(self, **changes):
        """Record an already-confirmed external fact in memory before attempting disk persistence."""
        self.state.update(changes)
        self.journal()

    @staticmethod
    def grant_seconds(jobs, keys):
        # Reserve ten minutes for fixed work and one second per listing (objects and uploads).
        return GRANT_SECONDS_PER_JOB * jobs + max(GRANT_SECONDS, 600 + 2 * keys)

    def settings_unproven(self):
        return bool(self.state.get("settings_intent") or self.state.get("settings_applied"))

    def step(self, name, **detail):
        self.receipt["steps"].append({"step": name, "at": int(time.time()), **detail})

    def row(self, job):
        check(JOB.fullmatch(job), "submit", f"unexpected job id {job!r}")
        found = self.cloud.sql(self.database, """
            SELECT name, state, phase, finished, running, cleanup, hidden, history_removed, output,
                   remove_output_after, failure, done_bytes, snapshot IS NULL AS snapshot_cleared
            FROM jobs WHERE id = ?""", job)
        return found[0] if found else None

    def submitted_as(self, name):
        """Jobs that hold the exact name of one submission. Control drops the .nzb suffix. One match is
        the lost submission, because the random run tag is journaled before the request is sent."""
        check(TAG.fullmatch(self.tag), "restore", "invalid run tag")
        rows = self.cloud.sql(self.database, "SELECT id FROM jobs WHERE name = ? LIMIT 5",
                              name.removesuffix(".nzb"))
        return [row["id"] for row in rows if JOB.fullmatch(row["id"])]

    def output_root(self, job, output):
        base = self.state.get("completed_path", "").rstrip("/") + "/"
        if not output or not output.startswith(base):
            return None
        root = output[len(base):].rstrip("/") + "/"
        return root if re.search(rf"-{job}(-\d+)?/$", root) and root.count("/") >= 2 else None

    def queue_control(self):
        rows = self.cloud.sql(self.database, "SELECT paused, pause_until FROM queue_control WHERE id = 1")
        return rows[0] if rows else {"paused": 0, "pause_until": None}

    def dispatch_window(self):
        [row] = self.cloud.sql(self.database, """
            SELECT dispatch_tag, paused, unixepoch() AS now FROM queue_control WHERE id = 1""")
        return row

    def open_window(self):
        """Only jobs named after this run can start from here on, Force jobs included."""
        # Bound delivery of the request on the database clock. An installed tag never expires.
        deadline = self.dispatch_window()["now"] + OPEN_TIMEOUT
        owns_pause = self.state.get("paused_by_run", False)
        self.journal(dispatch_tag=True, open_before=deadline, proof_pause=owns_pause)
        self.cloud.sql(self.database, """UPDATE queue_control SET dispatch_tag = ?, paused = 1,
            proof_pause_owner = ?
            WHERE id = 1 AND dispatch_tag IS NULL AND proof_pause_owner IS NULL
            AND paused = ? AND pause_until IS NULL AND unixepoch() < ?""",
                       self.tag, self.tag if owns_pause else None, int(not owns_pause), deadline)
        check(self.dispatch_window()["dispatch_tag"] == self.tag, "configure", "the dispatch window did not open")
        self.journal(open_before=None, window_start_ms=int(time.time() * 1000))

    def close_window(self):
        if deadline := self.state.get("open_before"):
            # A missing tag is inconclusive while the opening request can still land.
            def settled():
                row = self.dispatch_window()
                return row["dispatch_tag"] == self.tag or row["now"] >= deadline
            check(wait(settled, OPEN_TIMEOUT + 1, interval=1), "restore", "dispatch request still pending")

        failure = None
        try:
            self.cloud.sql(self.database, """UPDATE queue_control SET dispatch_tag = NULL
                WHERE id = 1 AND dispatch_tag = ?""", self.tag)
        except Exception as error:  # noqa: BLE001 - read back even if we lost the response
            failure = error
        row = self.dispatch_window()
        if row["dispatch_tag"] == self.tag:
            errors = self.receipt["cleanup_errors"]
            prefix = "queue left paused because the " if row["paused"] else ""
            errors.append(prefix + "dispatch window is still open; run recover")
            if failure:
                errors.append(redact(f"dispatch window: {type(failure).__name__}: {failure}"))
            return
        if failure and row["dispatch_tag"] is not None:
            raise failure
        if not self.state.get("paused_by_run"):
            self.wake_queue()
        self.journal(dispatch_tag=False, open_before=None)

    def wake_queue(self):
        # PollFeeds wakes Control without writing the queue pause. Proof targets have no feeds.
        self.target.mode("rss_now", "POST")

    def release_pause(self):
        if self.state.get("proof_pause"):
            rows = self.cloud.sql(self.database, """UPDATE queue_control SET paused = 0,
                proof_pause_owner = NULL WHERE id = 1 AND paused = 1 AND pause_until IS NULL
                AND dispatch_tag IS NULL AND proof_pause_owner = ? RETURNING id""", self.tag)
            if rows:
                self.receipt["queue_pause"] = "proof pause released"
            elif self.cloud.sql(self.database, """SELECT 1 FROM queue_control
                WHERE id = 1 AND proof_pause_owner = ?""", self.tag):
                raise RuntimeError("proof-owned pause is still set")
        if self.queue_control()["paused"]:
            self.receipt["queue_pause"] = "preserved pause without verified proof ownership"
        self.wake_queue()
        self.record_fact(paused_by_run=False, proof_pause=False)

    def held(self):
        control = self.queue_control()
        return bool(control["paused"]) and control["pause_until"] is None

    def foreign_dispatch(self, *, final=False):
        # A recorded list (including an empty one) ends the check before clearing
        # the database tag can let unrelated Force jobs start.
        if "window_foreign" in self.state:
            return self.state["window_foreign"]
        if "window_start_ms" not in self.state or self.state.get("dispatch_tag") is False:
            return []
        ours = list(self.jobs.values()) or [""]
        rows = self.cloud.sql(self.database, f"""
            SELECT id FROM jobs WHERE started_at_ms >= ? AND id NOT IN ({','.join('?' * len(ours))})
            LIMIT 5""", self.state["window_start_ms"], *ours)
        foreign = [row["id"] for row in rows]
        if foreign or final:
            self.journal(window_foreign=foreign)
        return foreign

    def guard(self, step):
        foreign = self.foreign_dispatch()
        check(not foreign, step, f"other jobs started during the proof window: {foreign}")
        check(self.held(), step, "ordinary dispatch resumed during the proof window")

    def published_keys(self, job):
        rows = self.cloud.sql(self.database, "SELECT object_key FROM completed_objects WHERE job_id = ?", job)
        return [row["object_key"] for row in rows]

    def lock(self, stack):
        path = self.operator["targets"][self.target.name]["lock"]
        handle = stack.enter_context(open(path, "a"))
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ProofFailure("lock", f"another acceptance run holds {path}") from None
        self.step("lock", path=path)

    def identity(self, step):
        host = urllib.parse.urlsplit(self.target.url).hostname
        check(self.state["control"] == self.deployment.control and self.state["database"] == self.database
              and self.state["host"] == host, step, "the configured target no longer matches the run journal")
        check(host in self.cloud.domains(self.deployment.control), step,
              f"{host} is not a custom domain of {self.deployment.control}")
        bindings = self.cloud.bindings(self.deployment.control)
        expected = {"DB": self.database, "STAGING": self.deployment.staging_bucket,
                    "COMPLETED": self.deployment.completed_bucket}
        check(all(bindings.get(name) == value for name, value in expected.items()), step,
              "the serving control Worker is bound to a different database or bucket than this run uses")

    def serving(self):
        out = {}
        for script in self.deployment.scripts:
            versions = self.cloud.serving(script)
            out[script] = [{"version": v, "percent": p, "tag": t} for v, p, t in versions]
            check(len(versions) == 1 and versions[0][1] == 100 and versions[0][2] == self.sha, "preflight",
                  f"{script} serves {[(p, t) for _, p, t in versions]} instead of 100% {self.sha[:12]}")
        return out

    def unsafe(self, settings):
        problems = []
        if settings["destination"]["kind"] != "r2":
            problems.append(f"destination is {settings['destination']['kind']}, readback needs r2")
        if active := [key for key in INTEGRATIONS if settings.get(key)]:
            problems.append(f"fixture jobs would trigger configured {', '.join(active)}")
        if settings.get("history_max_entries"):
            problems.append("history retention limit is set")
        if settings.get("monthly_quota_bytes"):
            problems.append("transfer quota is set")
        return problems

    def idle(self, step):
        check(not self.target.mode("queue")["queue"]["slots"], step, "queue is not empty")
        busy = self.cloud.sql(self.database, "SELECT id FROM jobs WHERE running OR cleanup LIMIT 3")
        check(not busy, step, f"jobs still running or cleaning: {[r['id'] for r in busy]}")

    def preflight(self):
        self.identity("preflight")
        self.serving_before = self.serving()
        baseline, _ = self.target.settings()
        problems = self.unsafe(baseline)
        check(not problems, "preflight", "; ".join(problems))
        check(self.cloud.sql(self.database, """SELECT 1 FROM sqlite_master WHERE type = 'table'
            AND name = 'queue_control' AND instr(sql, 'dispatch_tag')"""), "preflight",
              "the database has no queue_control.dispatch_tag; deploy migration 0033 first")
        check(self.cloud.sql(self.database, """SELECT 1 FROM sqlite_master WHERE type = 'table'
            AND name = 'queue_control' AND instr(sql, 'proof_pause_owner')"""), "preflight",
              "the database has no queue_control.proof_pause_owner; deploy migration 0035 first")
        [control] = self.cloud.sql(self.database, """
            SELECT dispatch_tag, proof_pause_owner FROM queue_control WHERE id = 1""")
        check((tag := control["dispatch_tag"]) is None, "preflight",
              f"the dispatch window of {tag} is open; run recover for that run")
        check((owner := control["proof_pause_owner"]) is None, "preflight",
              f"the queue pause of {owner} is still owned by that proof; run recover for that run")
        self.idle("preflight")
        check(not self.target.json("/api/admin")["post_processing_paused"], "preflight",
              "post-processing is paused")
        check(self.queue_control()["pause_until"] is None, "preflight", "a timed queue pause is active")
        self.journal(completed_path=baseline["completed_path"])
        self.step("preflight", serving=self.serving_before, destination="r2")

    def prepare(self):
        self.manifests, self.items, self.indexes = {}, {}, {}
        for case in self.cases:
            source = Path(case) if Path(case).is_dir() else None
            label = re.sub(r"[^a-z0-9]+", "-", (source.name if source else case).lower()).strip("-")
            directory = source or (self.directory / "fixtures" / case)
            if not source:
                fixtures.build(case, directory.resolve())
            manifest = fixtures.load(directory)
            paths = [member["path"] for member in manifest["members"]]
            check(len(set(paths)) == len(paths) and label not in self.manifests, "fixtures",
                  f"{label}: duplicate case or member paths in the manifest")
            check(len(f"{self.tag}-{label}") <= JOB_NAME_CHARS, "fixtures",
                  f"{label}: Control would shorten the job name")
            nzb = self.directory / f"{label}.nzb"
            self.items.update(origin.publish(directory, nzb))
            self.manifests[label] = manifest
            self.indexes[label] = nzb
        self.step("fixtures", cases={label: {"files": len(m["files"]), "members": len(m["members"]),
                                             "bytes": sum(f["bytes"] for f in m["files"])}
                                     for label, m in self.manifests.items()}, articles=len(self.items))

    def hold_queue(self):
        self.journal(paused_by_run=not self.held())
        self.open_window()
        self.idle("configure")

    def configure(self, endpoint):
        cfg = self.operator["origin"]
        fixture = f"{endpoint['host']}:{endpoint['port']}"
        transport = {"mode": "direct_tls"}
        if self.transport == "socks5":
            proxy = endpoint["proxy"]
            transport = {"mode": "socks5", "proxy": {
                "host": endpoint["host"], "port": endpoint["socks_port"],
                "login": {"username": proxy["user"], "password": proxy["password"]}}}

        def edit(config):
            problems = self.unsafe(config)
            check(not problems, "configure", "; ".join(problems))
            self.baseline = copy.deepcopy(config)
            self.journal(baseline=owned(config), settings_intent=True, fixture_provider=fixture)
            for provider in config["servers"]:
                provider["enabled"] = False
            config["servers"].append({
                "host": endpoint["host"], "port": endpoint["port"], "connections": cfg.get("connections", 4),
                "tier": 0, "enabled": True, "transport": transport,
                "login": {"username": endpoint["credentials"]["user"],
                          "password": endpoint["credentials"]["password"]},
            })
            config["reject_duplicates"] = False
            config["reject_duplicate_names"] = False
            config["download"].update(preflight=False, minimum_completion_percent=0)
        try:
            self.target.save_settings(edit)
        except HttpError as error:
            if 400 <= error.status < 500:
                self.record_fact(settings_intent=False)
            raise
        self.journal(settings_applied=True, settings_intent=False)
        self.step("configure", provider=endpoint["host"], queue_paused_by_run=self.state["paused_by_run"])

    def submit(self):
        for label, nzb in self.indexes.items():
            name = f"{self.tag}-{label}.nzb"
            self.journal(submitting={**self.state.get("submitting", {}), label: name})
            fixture = self.manifests[label].get("proof_fixture")
            job = self.target.submit(name, nzb.read_bytes(), priority=FORCE, proof_fixture=fixture)
            check(JOB.fullmatch(job), "submit", f"unexpected job id {job!r}")
            pending = dict(self.state["submitting"])
            pending.pop(label)
            self.record_fact(jobs={**self.jobs, label: job}, submitting=pending)
            self.receipt["jobs"][label] = {"id": job, "submitted": int(time.time())}
        self.step("submit", jobs=dict(self.jobs))

    def settle(self):
        for label, job in self.jobs.items():
            entry = self.receipt["jobs"][label]
            remaining = max(60, self.timeout - (time.time() - entry["submitted"]))

            def done(job=job, label=label):
                self.guard("terminal")
                row = self.row(job)
                root = row and self.output_root(job, row["output"])
                if root and self.state["prefixes"].get(label) != root:
                    self.journal(prefixes={**self.state["prefixes"], label: root})
                return row if row and row["state"] in TERMINAL and not row["cleanup"] else None
            row = wait(done, remaining, interval=10)
            entry["audit"] = phases(self.target.audit(job))
            try:
                entry["stage_receipt"] = self.target.json(f"/api/receipts/{job}")
            except Exception as error:  # noqa: BLE001 - measurement is best effort
                entry["stage_receipt"] = {"error": str(error)[:200]}
            check(row, "terminal", f"{label} {job} not terminal after {self.timeout}s")
            entry.update(state=row["state"], done_bytes=row["done_bytes"], finished=row["finished"],
                         seconds=(row["finished"] or int(time.time())) - entry["submitted"])
            check(row["state"] == "completed", "terminal", f"{label} {job} {row['state']}: {row['failure']}")
            root = self.output_root(job, row["output"])
            check(root, "terminal", f"{label} output {row['output']!r} is not a job-specific path")
            entry["prefix"] = root
            self.journal(prefixes={**self.state["prefixes"], label: root})
        self.step("terminal", jobs={label: self.receipt["jobs"][label]["state"] for label in self.jobs})

    def readback(self, s3, readers):
        self.guard("readback")
        bucket, total = self.deployment.completed_bucket, 0
        outputs = {}
        for label in self.jobs:
            entry = self.receipt["jobs"][label]
            manifest = self.manifests[label]
            root = entry["prefix"] + (manifest["root"].strip("/") + "/" if manifest.get("root") else "")
            expected = {root + member["path"]: member for member in manifest["members"]}
            listed = s3.list(bucket, entry["prefix"])
            entry["published"] = len(listed)
            extra, missing = sorted(set(listed) - set(expected)), sorted(set(expected) - set(listed))
            check(not extra and not missing, "readback",
                  f"{label}: published keys differ (missing {missing[:3]}, unexpected {extra[:3]})")
            outputs[label] = expected

        def checksum(key, member):
            size, digest = s3.sha256(bucket, key)
            ok = size == member["bytes"] and digest == member["sha256"]
            return {"path": member["path"], "key": key, "bytes": size, "sha256": digest, "ok": ok}

        streams = ThreadPoolExecutor(max_workers=READBACK_STREAMS)
        readers.callback(streams.shutdown, cancel_futures=True)
        pending = {label: [streams.submit(checksum, key, member) for key, member in expected.items()]
                   for label, expected in outputs.items()}
        for label, futures in pending.items():
            results = [future.result() for future in futures]
            self.receipt["jobs"][label]["readback"] = results
            check(all(result["ok"] for result in results), "readback", f"{label}: SHA-256 mismatch")
            total += len(results)
        self.receipt["sha256"] = {"matched": total, "expected": total}
        self.step("readback", matched=total, expected=total)

    def delete_history(self, job, row, root):
        keys = self.published_keys(job)
        observed = self.state.setdefault("observed_keys", {})
        self.journal(observed_keys={**observed, job: sorted(set(observed.get(job, [])) | set(keys))})
        files = bool(root) and all(key.startswith(root) for key in keys)
        self.target.mode("history", "POST", name="delete", value=job, archive=row["hidden"], del_files=int(files))
        removed = wait(lambda: (r := self.row(job)) and r["history_removed"] and not r["cleanup"]
                       and r["remove_output_after"] is None and r, 300)
        if not removed:
            raise RuntimeError("history removal did not finish within 300s")
        if keys and not files:
            raise RuntimeError(f"published keys outside the job root were left in place: {keys[:3]}")

    def remove(self):
        self.guard("remove")
        for label, job in self.jobs.items():
            try:
                self.delete_history(job, self.row(job), self.state["prefixes"].get(label))
            except RuntimeError as error:
                raise ProofFailure("remove", f"{label} {job}: {error}") from None
        self.step("remove", jobs=len(self.jobs))

    def leftovers(self, s3, label, job, prefix):
        staging, completed = self.deployment.staging_bucket, self.deployment.completed_bucket
        found = {}
        scopes = [(staging, f"_staging/{job}-"), (staging, f"_indexes/{job}.nzb"), (staging, f"_indexes/grab/{job}/"),
                  (completed, f"failed/{job}/"), (completed, f"/failed/{job}/")]
        scopes += [(completed, f"{folder}{self.tag}-{label}-{job}") for folder in s3.folders(completed)]
        if prefix:
            scopes.append((completed, prefix))
        recorded = self.cloud.sql(
            self.database, "SELECT coalesce(folder, output_prefix) AS output_prefix FROM jobs WHERE id = ?", job)
        if recorded and recorded[0]["output_prefix"]:
            scopes.append((completed, recorded[0]["output_prefix"].rstrip("/") + "/"))
        scopes += [(completed, key) for key in self.state.get("observed_keys", {}).get(job, [])]
        for bucket, scope in dict.fromkeys(scopes):
            if keys := s3.list(bucket, scope):
                found[f"{bucket}/{scope}"] = len(keys)
            if uploads := s3.uploads(bucket, scope):
                found[f"{bucket}/{scope} uploads"] = len(uploads)
        for table in JOURNALS:
            if self.cloud.sql(self.database, f"SELECT 1 FROM {table} WHERE job_id = ? LIMIT 1", job):
                found[table] = 1
        row = self.row(job)
        if not (row and row["finished"] and row["snapshot_cleared"] and not row["running"] and not row["cleanup"]
                and (row["history_removed"] or row["state"] == "deleted") and row["remove_output_after"] is None):
            found["job row"] = 1
        return found

    def audit(self, s3):
        self.guard("cleanup_audit")
        leftovers = {}
        for label, job in self.jobs.items():
            entry = self.receipt["jobs"][label]
            found = entry["cleanup"] = self.leftovers(s3, label, job, self.state["prefixes"].get(label))
            if found:
                leftovers[label] = found
        check(self.serving() == self.serving_before, "cleanup_audit", "serving versions changed during the proof")
        self.step("cleanup_audit", clean=not leftovers)
        check(not leftovers, "cleanup_audit", f"leftovers {leftovers}")

    def restore(self, s3, *, recovery_stack=None):
        errors = self.receipt["cleanup_errors"]

        def attempt(label, action):
            try:
                action()
                return True
            except Exception as error:  # noqa: BLE001 - restoration must try everything
                errors.append(redact(f"{label}: {type(error).__name__}: {error}"))
                return False

        if self.settings_unproven():
            def settings():
                # Always write: the new revision rejects a configure request that is still in flight.
                baseline, fixture = self.state["baseline"], self.state["fixture_provider"]
                self.target.save_settings(lambda config: restore_owned(config, baseline, fixture))
                restored, _ = self.target.settings()
                if not owned_restored(restored, baseline, fixture):
                    raise RuntimeError("owned settings differ from the recorded baseline")
                if hasattr(self, "baseline"):
                    self.receipt["settings_identical"] = restored == self.baseline
                self.journal(settings_applied=False, settings_intent=False)
            attempt("settings", settings)

        def reconcile():
            for _ in range(12):
                ambiguous = {}
                for label, name in self.state.get("submitting", {}).items():
                    found = [] if label in self.jobs else self.submitted_as(name)
                    if len(found) > 1:
                        ambiguous[name] = found
                    elif found:
                        self.receipt["jobs"].setdefault(label, {"id": found[0]})
                        self.record_fact(jobs={**self.jobs, label: found[0]})
                pending = {label: name for label, name in self.state.get("submitting", {}).items()
                           if label not in self.jobs}
                self.journal(submitting=pending)
                if ambiguous:
                    raise RuntimeError(f"several jobs share a submitted name, all left alone: {ambiguous}")
                if not pending:
                    return
                time.sleep(10)
            raise RuntimeError(f"unresolved submissions {sorted(pending.values())}; run recover again")
        attempt("submissions", reconcile)

        for label, job in self.jobs.items():
            entry = self.receipt["jobs"].setdefault(label, {"id": job})

            def settle_job(job=job, label=label):
                def stopped():
                    row = self.row(job)
                    if row and row["finished"] is not None and not row["cleanup"]:
                        return row
                    if row and row["state"] not in TERMINAL:
                        self.target.mode("queue", "POST", name="delete", value=job)
                    return None
                row = self.row(job)
                if row and (row["finished"] is None or row["cleanup"]):
                    row = wait(stopped, 300, interval=15)
                    if not row:
                        raise RuntimeError("job did not stop within 300s")
                if row and row["state"] in {"completed", "failed"} and not row["history_removed"]:
                    root = self.state["prefixes"].get(label) or self.output_root(job, row["output"])
                    if root:
                        self.journal(prefixes={**self.state["prefixes"], label: root})
                    self.delete_history(job, row, root)
            attempt(f"job {job}", settle_job)

        def window():
            if foreign := self.foreign_dispatch(final=not self.settings_unproven()):
                errors.append(redact(f"proof window: jobs started while the fixture provider was configured: {foreign}"))
        checked = attempt("proof window", window)
        if self.state.get("dispatch_tag"):
            if self.settings_unproven():
                errors.append("dispatch window left open because settings were not restored; run recover")
            elif not checked:
                errors.append("dispatch window left open because the check was not recorded; run recover")
            else:
                attempt("dispatch window cleanup failed; run recover", self.close_window)
        if self.state.get("paused_by_run"):
            if self.settings_unproven():
                errors.append("queue left paused because settings were not restored; run recover")
            elif not self.state.get("dispatch_tag"):
                attempt("queue resume", self.release_pause)
        if fixture := self.state.get("fixture_provider"):
            host, port = fixture.rsplit(":", 1)
            for table in PROVIDER_TABLES:
                def counters(table=table):
                    if self.cloud.sql(self.database, "SELECT 1 FROM sqlite_master WHERE type='table' AND name = ?",
                                      table):
                        self.cloud.sql(self.database, f"DELETE FROM {table} WHERE host = ? AND port = ?",
                                       host, int(port))
                        if self.cloud.sql(self.database, f"SELECT 1 FROM {table} WHERE host = ? AND port = ? LIMIT 1",
                                          host, int(port)):
                            raise RuntimeError("rows remain")
                attempt(f"provider counters {table}", counters)
        for job in self.jobs.values():
            attempt(f"quota {job}", lambda job=job: self.cloud.sql(
                self.database, """UPDATE jobs SET quota_epoch = -1 WHERE id = ? AND substr(name, 1, ?) = ?
                                  AND history_removed = 1""", job, len(self.tag) + 1, self.tag + "-"))
        if recovery_stack is not None:
            # Settling interrupted jobs above may have recorded their keys for the first time.
            try:
                keys = sum(len(self.state.get("observed_keys", {}).get(job, [])) for job in self.jobs.values())
                s3 = recovery_stack.enter_context(self.cloud.r2_grant(
                    (self.deployment.staging_bucket, self.deployment.completed_bucket),
                    f"proof {self.tag} recovery", self.grant_seconds(len(self.jobs), keys)))
            except Exception as error:  # noqa: BLE001 - index deletion uses independent account access
                errors.append(redact(f"R2 access: {type(error).__name__}: {error}"))
        for label, job in self.jobs.items():
            entry = self.receipt["jobs"][label]

            def history_index(job=job):
                bucket, key = self.deployment.completed_bucket, f"_indexes/{job}.nzb"
                self.cloud.delete_object(bucket, key)
                if s3 is not None and s3.list(bucket, key):
                    raise RuntimeError("the object remains")
            attempt(f"history index {job}", history_index)
            if s3 is None:
                errors.append(f"cleanup audit {job}: R2 access unavailable, cleanup unverified")
                continue
            if "cleanup" not in entry:
                def audit_job(job=job, label=label, entry=entry):
                    entry["cleanup"] = self.leftovers(s3, label, job, self.state["prefixes"].get(label))
                    if entry["cleanup"]:
                        raise RuntimeError(f"leftovers {entry['cleanup']}")
                attempt(f"cleanup audit {job}", audit_job)
        self.step("restore", errors=len(errors))

    def execute(self):
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        lease = origin.Lease(self.cloud, self.operator["origin"], self.directory)
        failure, current = None, "start"
        stopping = False

        def interrupt(signum, _frame):
            nonlocal stopping
            if stopping:
                return
            stopping = True
            if signum == signal.SIGINT:
                raise KeyboardInterrupt
            raise Interrupted(signal.Signals(signum).name)
        previous = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT)}
        try:
            with ExitStack() as held:
                try:
                    self.lock(held)
                except ProofFailure as error:
                    return self.finish(error, journal=False)
                try:
                    with ExitStack() as stack:
                        self.journal()
                        s3 = None
                        readers = ExitStack()
                        try:
                            current = "preflight"
                            self.preflight()
                            current = "fixtures"
                            self.prepare()
                            current = "publish"
                            keys = sum(len(m["members"]) for m in self.manifests.values())
                            s3 = stack.enter_context(self.cloud.r2_grant(
                                (self.deployment.staging_bucket, self.deployment.completed_bucket),
                                f"proof {self.tag}", self.timeout + self.grant_seconds(len(self.indexes), keys)))
                            self.endpoint = lease.open(self.items, self.operator["origin"].get("connections", 4),
                                                       socks5=self.transport == "socks5")
                            register_secret(self.endpoint["credentials"]["password"])
                            if self.transport == "socks5":
                                register_secret(self.endpoint["proxy"]["password"])
                            self.step("publish", host=self.endpoint["host"], port=self.endpoint["port"])
                            steps = (("configure", self.hold_queue),
                                     ("configure", lambda: self.configure(self.endpoint)),
                                     ("submit", self.submit), ("terminal", self.settle),
                                     ("readback", lambda: self.readback(s3, readers)), ("remove", self.remove),
                                     ("cleanup_audit", lambda: self.audit(s3)))
                            for current, action in steps:  # noqa: B007 - the except clause reads current
                                action()
                        except ProofFailure as error:
                            failure = error
                        except (Exception, KeyboardInterrupt, Interrupted) as error:
                            failure = ProofFailure(current, f"{type(error).__name__}: {error}")
                        finally:
                            stopping = True
                            readers.close()
                            self.receipt["origin"] = lease.stats()
                            self.restore(s3)
                            self.receipt["cleanup_errors"] += [redact(e) for e in lease.retire()]
                except Exception as error:  # noqa: BLE001
                    self.receipt["cleanup_errors"].append(redact(f"teardown: {type(error).__name__}: {error}"))
                return self.finish(failure)
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)

    def finish(self, failure, journal=True):
        if failure is None and self.receipt["cleanup_errors"]:
            failure = ProofFailure("restore", "; ".join(self.receipt["cleanup_errors"]))
        self.receipt["ok"] = failure is None
        if failure:
            self.receipt["failure"] = {"step": failure.step, "reason": failure.reason}
        if journal:
            self.journal(finished=True, ok=self.receipt["ok"])
        (self.directory / "receipt.json").write_text(json.dumps(self.receipt, indent=2, default=str) + "\n")
        return self.receipt

    def recover(self):
        with ExitStack() as stack:
            try:
                self.lock(stack)
                self.load(read_recovery_journal(self.directory))
                self.identity("recover")
            except ProofFailure as error:
                return self.finish(error, journal=False)
            errors = self.receipt["cleanup_errors"]
            try:
                lease = origin.Lease(self.cloud, self.operator["origin"], self.directory)
            except (OSError, ValueError) as error:
                lease = None
                errors.append(redact(f"origin lease: {type(error).__name__}: {error}"))
            grant = f"proof {self.tag}"
            access = ExitStack()
            try:
                self.restore(None, recovery_stack=access)
                if lease:
                    errors += [redact(e) for e in lease.retire()]
            finally:
                for label, action in (("R2 recovery grant", access.close),
                                      ("R2 grant", lambda: self.cloud.revoke_tokens(grant))):
                    try:
                        action()
                    except Exception as error:  # noqa: BLE001
                        errors.append(redact(f"{label}: {type(error).__name__}: {error}"))
            return self.finish(None)
