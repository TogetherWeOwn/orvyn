import base64
from contextlib import nullcontext, suppress
import copy
from dataclasses import dataclass
import hashlib
from http.client import HTTPMessage
import json
import os
import sqlite3
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import urllib.parse

import cloud
import deployment
import origin
import proof
import target

FIXTURE_ENDPOINT = {
    "host": "fixture-1.offline.invalid",
    "port": 1565,
    "credentials": {"user": "u", "password": "p"},
}
FIXTURE_KEY = f"{FIXTURE_ENDPOINT['host']}:{FIXTURE_ENDPOINT['port']}"
TARGET_HOST = "control.offline.invalid"
TARGET_URL = f"https://{TARGET_HOST}"


def settings_revision(sealed):
    return base64.urlsafe_b64encode(hashlib.sha256(sealed.encode()).digest()).decode().rstrip("=")


def json_headers(**extra):
    headers = HTTPMessage()
    headers["Content-Type"] = "application/json"
    for name, value in extra.items():
        headers[name] = value
    return headers


class EmptyS3:
    def list(self, bucket, prefix):
        return {}

    def uploads(self, bucket, prefix):
        return []

    def folders(self, bucket):
        return []

    def delete(self, bucket, key):
        pass


@dataclass
class InFlightPut:
    kind: str
    body: dict
    expected_revision: str | None
    stage: str
    captured_sealed: str | None = None
    status: int | None = None


class FakeControlService:
    def __init__(self, plan, operator_paused=False):
        self.plan = plan
        self.operator_paused = operator_paused
        self.queue = sqlite3.connect(":memory:")
        self.queue.row_factory = sqlite3.Row
        self.queue.execute("CREATE TABLE queue_control (id INTEGER, paused INTEGER, pause_until INTEGER, dispatch_tag TEXT)")
        self.queue.executescript(
            (deployment.REPO / "workers/control/migrations/0035_proof_pause_owner.sql").read_text())
        self.queue.execute("INSERT INTO queue_control (id, paused) VALUES (1, ?)", (operator_paused,))
        self.settings_locked = False
        self.advance_revision_on_noop = True
        self.omit_put_revision_header = False
        self.nonce = 1
        self.sealed = "sealed-1"
        self.config = {
            "destination": {"kind": "r2"},
            "completed_path": "/complete",
            "servers": [{"host": "real.offline.invalid", "port": 563, "enabled": True}],
            "download": {"preflight": True, "minimum_completion_percent": 100},
            "reject_duplicates": True,
            "reject_duplicate_names": True,
            "speed_limit": 0,
            **{key: [] for key in proof.INTEGRATIONS},
        }
        self.baseline = copy.deepcopy(self.config)
        self.baseline_owned = proof.owned(self.baseline)
        self.require_baseline = False
        self.in_flight = []
        self.violations = []
        self.put_log = []
        self.resumes = 0
        self.get_faults = []
        self.put_faults = []
        self.resume_faults = []
        self.on_before_get = None
        self.on_before_put = None
        self.on_after_put = None
        self.on_before_resume = None

    @property
    def paused(self):
        return self.queue.execute("SELECT paused FROM queue_control WHERE id = 1").fetchone()[0]

    def fixture_installed(self):
        return any(f"{server['host']}:{server['port']}" == FIXTURE_KEY for server in self.config["servers"])

    def can_commit(self, put):
        if put.status is not None or self.settings_locked:
            return False
        if put.stage == "before_check":
            return put.expected_revision is None or put.expected_revision == settings_revision(self.sealed)
        return put.captured_sealed == self.sealed

    def _check_safety(self, event):
        if self.operator_paused and not self.paused:
            self.violations.append(f"{event}: operator-paused queue resumed")
        if not self.paused and self.fixture_installed():
            self.violations.append(f"{event}: dispatch running with fixture provider installed")
        if (
            not self.paused
            and self.require_baseline
            and not proof.owned_restored(self.config, self.baseline_owned, FIXTURE_KEY)
        ):
            self.violations.append(f"{event}: dispatch running without confirmed baseline")
        if not self.paused and any(put.kind == "fixture" and self.can_commit(put) for put in self.in_flight):
            self.violations.append(f"{event}: dispatch running while late fixture write can still commit")

    def mutate_operator(self, edit):
        edit(self.config)
        self.nonce += 1
        self.sealed = f"sealed-{self.nonce}"
        self._check_safety("operator_edit")

    def _apply_cas(self, body, previous_sealed):
        if self.settings_locked:
            return 423
        if self.sealed != previous_sealed:
            return 409
        same = body == self.config
        self.config = copy.deepcopy(body)
        if self.advance_revision_on_noop or not same:
            self.nonce += 1
            self.sealed = f"sealed-{self.nonce}"
        self._check_safety("settings_commit")
        return 200

    def release(self, put):
        if put.status is not None:
            return put.status
        if put.stage == "before_check":
            previous = self.sealed
            if put.expected_revision is not None and put.expected_revision != settings_revision(previous):
                put.status = 412
                self.put_log.append((put.kind, "late", 412))
                return 412
            put.status = self._apply_cas(put.body, previous)
            self.put_log.append((put.kind, "late", put.status))
            return put.status
        put.status = self._apply_cas(put.body, put.captured_sealed)
        self.put_log.append((put.kind, "late", put.status))
        return put.status

    def release_all(self, kind=None):
        statuses = []
        for put in list(self.in_flight):
            if put.status is None and (kind is None or put.kind == kind):
                statuses.append(self.release(put))
        return statuses

    def _next_fault(self, queue):
        return queue.pop(0) if queue else "ok"

    def request(self, url, method="GET", body=None, headers=None, timeout=60, stream=False, retry=None):
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme != "https" or parsed.hostname != TARGET_HOST:
            raise AssertionError(f"unexpected offline request to {url}")
        path = parsed.path
        query = {key: values[0] for key, values in urllib.parse.parse_qs(parsed.query).items()}
        headers = headers or {}
        if path == "/api/settings" and method == "GET":
            return self._handle_get_settings(url)
        if path == "/api/settings" and method == "PUT":
            return self._handle_put_settings(url, body, headers)
        if path == "/api" and method == "GET" and query.get("mode") == "queue":
            return 200, json_headers(), json.dumps({"queue": {"slots": []}}).encode()
        if path == "/api" and method == "POST" and query.get("mode") in ("pause", "resume"):
            return self._handle_queue_mode(url, query["mode"])
        if path == "/api" and method == "POST" and query.get("mode") == "rss_now":
            return 200, json_headers(), json.dumps({"status": True}).encode()
        if path == "/api/admin" and method == "GET":
            return 200, json_headers(), json.dumps({"post_processing_paused": False}).encode()
        raise AssertionError(f"unexpected endpoint {method} {url}")

    def _handle_get_settings(self, url):
        if self.on_before_get:
            callback = self.on_before_get
            self.on_before_get = None
            callback()
        fault = self._next_fault(self.get_faults)
        if fault == "lost":
            raise ConnectionError("GET /api/settings: response lost")
        if fault == "http_500":
            raise cloud.HttpError("GET", url, 500)
        if fault == "drift_field":
            self.mutate_operator(lambda cfg: cfg.update(reject_duplicates=False))
        elif fault == "drift_fixture":
            def add_fixture(cfg):
                if not any(f"{s['host']}:{s['port']}" == FIXTURE_KEY for s in cfg["servers"]):
                    cfg["servers"].append({"host": FIXTURE_ENDPOINT["host"], "port": FIXTURE_ENDPOINT["port"],
                                           "enabled": True})
            self.mutate_operator(add_fixture)
        elif fault == "delete_baseline_server":
            self.mutate_operator(lambda cfg: cfg.update(
                servers=[{"host": "replacement.offline.invalid", "port": 563, "enabled": True}]
            ))
        raw = json.dumps(self.config).encode()
        return 200, json_headers(**{"x-settings-revision": settings_revision(self.sealed)}), raw

    def _handle_put_settings(self, url, body, headers):
        if self.on_before_put:
            callback = self.on_before_put
            self.on_before_put = None
            callback()
        payload = json.loads(body.decode()) if isinstance(body, bytes) else copy.deepcopy(body)
        kind = "fixture" if any(f"{s['host']}:{s['port']}" == FIXTURE_KEY for s in payload["servers"]) else "restore"
        expected_rev = headers.get("X-Settings-Revision")
        fault = self._next_fault(self.put_faults)

        if fault == "drop":
            self.put_log.append((kind, "drop", None))
            raise ConnectionError("PUT /api/settings: connection dropped")
        if fault == "delay_before_check":
            self.in_flight.append(InFlightPut(kind, payload, expected_rev, "before_check"))
            self.put_log.append((kind, "delay_before_check", None))
            raise ConnectionError("PUT /api/settings: TimeoutError")
        if fault == "lock_423":
            self.settings_locked = True
        if fault == "conflict_412":
            self.mutate_operator(lambda cfg: cfg["servers"][0].update(enabled=False))

        previous = self.sealed
        if expected_rev is not None and expected_rev != settings_revision(previous):
            self.put_log.append((kind, "sync", 412))
            raise cloud.HttpError("PUT", url, 412)
        if fault == "delay_before_cas":
            self.in_flight.append(InFlightPut(kind, payload, expected_rev, "before_cas", previous))
            self.put_log.append((kind, "delay_before_cas", None))
            raise ConnectionError("PUT /api/settings: TimeoutError")
        if fault == "conflict_409":
            self.mutate_operator(lambda cfg: cfg["servers"][0].update(enabled=False))

        status = self._apply_cas(payload, previous)
        self.put_log.append((kind, "sync", status))
        if status != 200:
            raise cloud.HttpError("PUT", url, status)
        if self.on_after_put:
            callback = self.on_after_put
            self.on_after_put = None
            callback()
        if fault == "commit_lost":
            raise ConnectionError("PUT /api/settings: response lost after commit")
        if fault == "commit_500":
            raise cloud.HttpError("PUT", url, 500)
        extra = {} if self.omit_put_revision_header else {"x-settings-revision": settings_revision(self.sealed)}
        return 200, json_headers(**extra), json.dumps({"status": True}).encode()

    def _handle_queue_mode(self, url, mode):
        if mode == "pause":
            self.queue.execute("UPDATE queue_control SET paused = 1 WHERE id = 1")
            self._check_safety("pause")
            return 200, json_headers(), json.dumps({"status": True}).encode()
        if self.on_before_resume:
            callback = self.on_before_resume
            self.on_before_resume = None
            callback()
        fault = self._next_fault(self.resume_faults)
        if fault == "drop":
            raise ConnectionError("POST /api?mode=resume: connection dropped")
        if fault == "stuck_paused":
            return 200, json_headers(), json.dumps({"status": True}).encode()
        self.queue.execute("UPDATE queue_control SET paused = 0 WHERE id = 1")
        self.resumes += 1
        self._check_safety("resume")
        if fault == "commit_lost":
            raise ConnectionError("POST /api?mode=resume: response lost after commit")
        return 200, json_headers(), json.dumps({"status": True}).encode()

    def database_id(self, name):
        return "db"

    def domains(self, service):
        return {TARGET_HOST}

    def bindings(self, script):
        return {"DB": "db", "STAGING": self.plan.staging_bucket, "COMPLETED": self.plan.completed_bucket}

    def serving(self, script):
        return [("v1", 100, "a" * 40)]

    def r2_grant(self, buckets, label, seconds):
        return nullcontext(EmptyS3())

    def revoke_tokens(self, name, user=False):
        pass

    def sql(self, database, query, *params):
        if "SET paused = 0" in query and "proof_pause_owner" in query:
            if self.on_before_resume:
                callback = self.on_before_resume
                self.on_before_resume = None
                callback()
            fault = self._next_fault(self.resume_faults)
            if fault == "drop":
                raise ConnectionError("queue release: connection dropped")
            if fault == "stuck_paused":
                return []
            rows = [dict(row) for row in self.queue.execute(query, params)]
            self.resumes += len(rows)
            self._check_safety("release proof pause")
            if fault == "commit_lost":
                raise ConnectionError("queue release: response lost after commit")
            return rows
        if "queue_control" in query:
            return [dict(row) for row in self.queue.execute(query, params)]
        return []


class NullLease:
    def __init__(self, cloud_client, config, directory):
        pass

    def retire(self):
        return []


class Harness:
    def __init__(self, operator_paused=False):
        self.plan = deployment.load("staging")
        self.service = FakeControlService(self.plan, operator_paused=operator_paused)
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.run_dir = self.root / "run"
        self.operator = {
            "targets": {
                "staging": {
                    "lock": str(self.root / "lock"),
                    "url": TARGET_URL,
                    "access_client_id": "sim",
                    "access_client_secret": "sim",
                    "api_keys": ["sim"],
                }
            },
            "origin": {},
        }
        self.tgt = target.Target("staging", self.operator["targets"]["staging"], self.plan)

    def close(self):
        self.service.queue.close()
        self.tmp.cleanup()

    def new_run(self):
        return proof.Run(self.service, self.tgt, self.plan, self.operator, "a" * 40, [], self.run_dir)

    def read_journal(self):
        return json.loads((self.run_dir / "state.json").read_text())

    def start_after_configure(self, configure_outcome):
        self.service.put_faults = [] if configure_outcome == "commit_ok" else [configure_outcome]
        run = self.new_run()
        with patch.object(target, "request", self.service.request):
            run.preflight()
            run.hold_queue()
            with suppress(ConnectionError, cloud.HttpError):
                run.configure(FIXTURE_ENDPOINT)
        self.service.require_baseline = configure_outcome not in ("conflict_412", "conflict_409", "lock_423")
        self.service.settings_locked = False
        return run

    def run_restore(self, run):
        with patch.object(target, "request", self.service.request):
            run.restore(EmptyS3())
        return run

    def run_recover(self):
        with (
            patch.object(target, "request", self.service.request),
            patch.object(origin, "Lease", NullLease),
        ):
            return self.new_run().recover()


class RestoreModelCheckTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))

    def _arm_restore_fault(self, service, fault):
        if fault == "none":
            return
        if fault in ("get_lost", "get_500"):
            service.get_faults = ["lost" if fault == "get_lost" else "http_500"]
        elif fault in ("put_drop", "put_delay_before_check", "put_delay_before_cas",
                       "put_commit_lost", "put_commit_500", "put_lock_423",
                       "put_conflict_412", "put_conflict_409"):
            service.put_faults = [fault.removeprefix("put_")]
        elif fault in ("readback_lost", "readback_drift_field", "readback_drift_fixture"):
            readback = fault.removeprefix("readback_")
            service.get_faults = ["ok", readback]
        else:
            raise AssertionError(f"unknown restore fault {fault}")

    def test_exhaustive_configure_restore_and_restart_schedules(self):
        configure_outcomes = (
            "commit_ok",
            "commit_lost",
            "commit_500",
            "drop",
            "delay_before_check",
            "delay_before_cas",
        )
        restore_faults = (
            "none",
            "get_lost",
            "get_500",
            "put_drop",
            "put_delay_before_check",
            "put_delay_before_cas",
            "put_commit_lost",
            "put_commit_500",
            "put_lock_423",
            "put_conflict_412",
            "put_conflict_409",
            "readback_lost",
            "readback_drift_field",
            "readback_drift_fixture",
        )
        restart_faults = ("get_lost", "put_commit_lost", "readback_lost", "readback_drift_field", "put_lock_423")

        checked = 0
        for operator_paused in (False, True):
            for outcome in configure_outcomes:
                for idx, fault in enumerate(restore_faults):
                    with self.subTest(operator_paused=operator_paused, outcome=outcome, fault=fault):
                        h = Harness(operator_paused=operator_paused)
                        self.addCleanup(h.close)
                        run = h.start_after_configure(outcome)
                        self._arm_restore_fault(h.service, fault)
                        h.run_restore(run)

                        if fault == "none":
                            self.assertEqual(run.receipt["cleanup_errors"], [])
                            self.assertEqual(h.service.paused, 1 if operator_paused else 0)
                            self.assertEqual(h.service.resumes, 0 if operator_paused else 1)
                            self.assertFalse(h.service.fixture_installed())
                            self.assertTrue(proof.owned_restored(h.service.config, h.service.baseline_owned, FIXTURE_KEY))
                        else:
                            self.assertEqual(h.service.paused, 1)
                            self.assertEqual(h.service.resumes, 0)
                            self.assertTrue(any("queue left paused" in e for e in run.receipt["cleanup_errors"])
                                            or operator_paused)

                            h.service.settings_locked = False
                            second = restart_faults[idx % len(restart_faults)]
                            self._arm_restore_fault(h.service, second)
                            failed = h.run_recover()
                            self.assertFalse(failed["ok"])
                            self.assertEqual(h.service.paused, 1)
                            self.assertEqual(h.service.resumes, 0)

                            h.service.settings_locked = False
                            h.service.get_faults.clear()
                            h.service.put_faults.clear()
                            recovered = h.run_recover()
                            self.assertTrue(recovered["ok"], recovered.get("failure"))
                            self.assertEqual(h.service.paused, 1 if operator_paused else 0)
                            self.assertEqual(h.service.resumes, 0 if operator_paused else 1)

                        late_fixture = h.service.release_all(kind="fixture")
                        for status in late_fixture:
                            self.assertIn(status, (409, 412))
                        h.service.release_all(kind="restore")

                        extra = h.run_recover()
                        self.assertTrue(extra["ok"], extra.get("failure"))
                        self.assertEqual(h.service.paused, 1 if operator_paused else 0)
                        self.assertEqual(h.service.resumes, 0 if operator_paused else 1)
                        self.assertFalse(h.service.fixture_installed())
                        self.assertTrue(proof.owned_restored(h.service.config, h.service.baseline_owned, FIXTURE_KEY))
                        self.assertEqual(h.service.violations, [])
                        checked += 1
        self.assertEqual(checked, len(configure_outcomes) * len(restore_faults) * 2)

    def test_delayed_configure_write_interleavings_at_every_restore_boundary(self):
        boundaries = (
            "before_get",
            "between_get_and_put",
            "between_put_and_readback",
            "before_resume",
            "after_resume",
        )
        for stage in ("delay_before_check", "delay_before_cas"):
            for boundary in boundaries:
                for restore_fault in ("none", "readback_lost", "put_commit_lost"):
                    with self.subTest(stage=stage, boundary=boundary, restore_fault=restore_fault):
                        h = Harness()
                        self.addCleanup(h.close)
                        run = h.start_after_configure(stage)
                        self.assertEqual(len(h.service.in_flight), 1)
                        cfg_put = h.service.in_flight[0]
                        self._arm_restore_fault(h.service, restore_fault)

                        if boundary == "before_get":
                            h.service.on_before_get = lambda p=cfg_put: h.service.release(p)
                        elif boundary == "between_get_and_put":
                            h.service.on_before_put = lambda p=cfg_put: h.service.release(p)
                        elif boundary == "between_put_and_readback":
                            h.service.on_after_put = lambda p=cfg_put: h.service.release(p)
                        elif boundary == "before_resume":
                            h.service.on_before_resume = lambda p=cfg_put: h.service.release(p)

                        h.run_restore(run)

                        if boundary == "after_resume" and restore_fault == "none":
                            self.assertEqual(h.service.paused, 0)
                            self.assertEqual(h.service.release(cfg_put), 412 if stage == "delay_before_check" else 409)
                        elif boundary == "between_get_and_put":
                            self.assertEqual(cfg_put.status, 200)
                            self.assertEqual(h.service.paused, 1)
                            self.assertEqual(h.service.resumes, 0)
                            h.service.get_faults.clear()
                            h.service.put_faults.clear()
                            recovered = h.run_recover()
                            self.assertTrue(recovered["ok"], recovered.get("failure"))
                        elif restore_fault != "none":
                            self.assertEqual(h.service.paused, 1)
                            self.assertEqual(h.service.resumes, 0)
                            h.service.get_faults.clear()
                            h.service.put_faults.clear()
                            recovered = h.run_recover()
                            self.assertTrue(recovered["ok"], recovered.get("failure"))
                            if cfg_put.status is None:
                                self.assertIn(h.service.release(cfg_put), (409, 412))
                        else:
                            self.assertEqual(h.service.paused, 0)
                            if boundary in ("between_put_and_readback", "before_resume"):
                                self.assertEqual(cfg_put.status, 412 if stage == "delay_before_check" else 409)

                        self.assertEqual(h.service.paused, 0)
                        self.assertEqual(h.service.resumes, 1)
                        self.assertFalse(h.service.fixture_installed())
                        self.assertTrue(proof.owned_restored(h.service.config, h.service.baseline_owned, FIXTURE_KEY))
                        self.assertEqual(h.service.violations, [])

    def test_delayed_restore_write_across_recovery_restarts(self):
        for cfg_outcome in ("commit_lost", "delay_before_check"):
            for res_stage in ("put_delay_before_check", "put_delay_before_cas"):
                for release_at in ("before_get", "between_get_and_put", "after_resume"):
                    with self.subTest(cfg_outcome=cfg_outcome, res_stage=res_stage, release_at=release_at):
                        h = Harness()
                        self.addCleanup(h.close)
                        run = h.start_after_configure(cfg_outcome)
                        self._arm_restore_fault(h.service, res_stage)
                        h.run_restore(run)
                        self.assertEqual(h.service.paused, 1)
                        res_puts = [p for p in h.service.in_flight if p.kind == "restore"]
                        self.assertEqual(len(res_puts), 1)
                        res_put = res_puts[0]

                        if release_at == "before_get":
                            h.service.on_before_get = lambda p=res_put: h.service.release(p)
                        elif release_at == "between_get_and_put":
                            h.service.on_before_put = lambda p=res_put: h.service.release(p)

                        first_recover = h.run_recover()
                        if release_at == "between_get_and_put":
                            self.assertFalse(first_recover["ok"])
                            self.assertEqual(h.service.paused, 1)
                            second_recover = h.run_recover()
                            self.assertTrue(second_recover["ok"], second_recover.get("failure"))
                        else:
                            self.assertTrue(first_recover["ok"], first_recover.get("failure"))
                            if release_at == "after_resume":
                                self.assertIn(h.service.release(res_put), (409, 412))

                        for status in h.service.release_all(kind="fixture"):
                            self.assertIn(status, (409, 412))
                        self.assertEqual(h.service.paused, 0)
                        self.assertEqual(h.service.resumes, 1)
                        self.assertFalse(h.service.fixture_installed())
                        self.assertTrue(proof.owned_restored(h.service.config, h.service.baseline_owned, FIXTURE_KEY))
                        self.assertEqual(h.service.violations, [])

    def test_definite_configure_4xx_keeps_operator_edits_without_restore_put(self):
        for fault, status in (("conflict_412", 412), ("conflict_409", 409), ("lock_423", 423)):
            for operator_paused in (False, True):
                with self.subTest(fault=fault, operator_paused=operator_paused):
                    h = Harness(operator_paused=operator_paused)
                    self.addCleanup(h.close)
                    run = h.start_after_configure(fault)
                    h.run_restore(run)
                    self.assertEqual(h.service.put_log, [("fixture", "sync", status)])
                    self.assertEqual(h.service.paused, 1 if operator_paused else 0)
                    self.assertEqual(h.service.resumes, 0 if operator_paused else 1)
                    if fault != "lock_423":
                        self.assertFalse(h.service.config["servers"][0]["enabled"])
                    self.assertEqual(h.service.violations, [])

    def test_deleted_baseline_provider_blocks_until_readded(self):
        for outcome in ("commit_ok", "commit_lost", "drop"):
            with self.subTest(outcome=outcome):
                h = Harness()
                self.addCleanup(h.close)
                run = h.start_after_configure(outcome)
                saved_servers = copy.deepcopy(h.service.baseline["servers"])
                h.service.mutate_operator(
                    lambda cfg: cfg.update(servers=[{"host": "other.offline.invalid", "port": 563, "enabled": True}])
                )
                h.run_restore(run)
                self.assertEqual(h.service.paused, 1)
                self.assertEqual(h.service.resumes, 0)
                stuck = h.run_recover()
                self.assertFalse(stuck["ok"])
                self.assertEqual(h.service.paused, 1)
                self.assertEqual(h.service.resumes, 0)

                h.service.mutate_operator(lambda cfg: cfg["servers"].extend(copy.deepcopy(saved_servers)))
                recovered = h.run_recover()
                self.assertTrue(recovered["ok"], recovered.get("failure"))
                self.assertEqual(h.service.paused, 0)
                self.assertEqual(h.service.resumes, 1)
                self.assertEqual(h.service.violations, [])

    def test_resume_faults_converge_without_rewriting_confirmed_settings(self):
        for resume_fault in ("drop", "commit_lost", "stuck_paused"):
            with self.subTest(resume_fault=resume_fault):
                h = Harness()
                self.addCleanup(h.close)
                run = h.start_after_configure("delay_before_check")
                h.service.resume_faults = [resume_fault]
                h.run_restore(run)
                self.assertTrue(run.receipt["cleanup_errors"])
                puts_after_first = len(h.service.put_log)
                h.service.require_baseline = False
                h.service.mutate_operator(lambda cfg: cfg.update(reject_duplicates=False))
                recovered = h.run_recover()
                self.assertTrue(recovered["ok"], recovered.get("failure"))
                self.assertEqual(len(h.service.put_log), puts_after_first)
                self.assertFalse(h.service.config["reject_duplicates"])
                self.assertEqual(h.service.paused, 0)
                for status in h.service.release_all(kind="fixture"):
                    self.assertIn(status, (409, 412))
                self.assertEqual(h.service.violations, [])

    def test_restore_refuses_unchanged_revision_so_late_configure_cannot_land(self):
        for stage in ("delay_before_check", "delay_before_cas"):
            for land_while_paused in (False, True):
                with self.subTest(stage=stage, land_while_paused=land_while_paused):
                    h = Harness()
                    self.addCleanup(h.close)
                    run = h.start_after_configure(stage)
                    h.service.advance_revision_on_noop = False
                    h.run_restore(run)
                    self.assertEqual(h.service.paused, 1)
                    self.assertEqual(h.service.resumes, 0)
                    self.assertTrue(h.read_journal()["settings_intent"])
                    if land_while_paused:
                        self.assertEqual(h.service.release_all(kind="fixture"), [200])
                        self.assertTrue(h.service.fixture_installed())
                    self.assertEqual(h.service.violations, [])

                    h.service.advance_revision_on_noop = True
                    recovered = h.run_recover()
                    self.assertTrue(recovered["ok"], recovered.get("failure"))
                    for status in h.service.release_all(kind="fixture"):
                        self.assertIn(status, (409, 412))
                    self.assertEqual(h.service.paused, 0)
                    self.assertFalse(h.service.fixture_installed())
                    self.assertEqual(h.service.violations, [])

    def test_missing_put_revision_header_keeps_queue_paused(self):
        h = Harness()
        self.addCleanup(h.close)
        run = h.start_after_configure("delay_before_check")
        h.service.omit_put_revision_header = True
        h.run_restore(run)
        self.assertEqual(h.service.paused, 1)
        self.assertEqual(h.service.resumes, 0)
        self.assertTrue(h.read_journal()["settings_intent"])
        self.assertEqual(h.service.violations, [])

    def test_restore_keeps_queue_paused_when_journal_write_fails(self):
        h = Harness()
        self.addCleanup(h.close)
        run = h.start_after_configure("commit_lost")
        real_replace = Path.replace
        failed_once = False

        def fail_clear_journal(path_self, dest):
            nonlocal failed_once
            if not failed_once and dest == h.run_dir / "state.json":
                failed_once = True
                raise OSError("simulated disk full")
            return real_replace(path_self, dest)

        with patch.object(Path, "replace", fail_clear_journal):
            h.run_restore(run)

        self.assertTrue(failed_once)
        self.assertEqual(h.service.paused, 1)
        self.assertEqual(h.service.resumes, 0)
        self.assertTrue(h.read_journal()["settings_intent"])
        self.assertTrue(run.settings_unproven())
        self.assertEqual(h.service.violations, [])

        recovered = h.run_recover()
        self.assertTrue(recovered["ok"], recovered.get("failure"))
        self.assertEqual(h.service.paused, 0)
        self.assertEqual(h.service.resumes, 1)
        self.assertEqual(h.service.violations, [])


if __name__ == "__main__":
    unittest.main()
