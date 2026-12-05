#!/usr/bin/env python3
"""Rehearse the D1 backup restore on freshly created Cloudflare resources."""

from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import UUID, uuid4


OPS = Path(__file__).resolve().parent
MIGRATIONS = OPS.parent / "workers/control/migrations"
WRANGLER = ("npm", "exec", "--yes", "--package=wrangler@4.169.0", "--", "wrangler")
LIMIT_SECONDS = 300
ROW_CAP = 5000
COUNTS = {
    "jobs": 200,
    "completed": 200,
    "job_audit": 400,
    "configuration": 1,
    "final_objects": 200,
    "decoded_bytes": 20100,
}
AUDIT_PROBE = "UPDATE jobs SET phase = 'Restored' WHERE id = 'fixture-00001';"
SNAPSHOT = """\
SELECT count(*) AS jobs, count(*) FILTER (WHERE state = 'completed') AS completed,
       (SELECT count(*) FROM job_audit) AS job_audit,
       (SELECT count(*) FROM configuration) AS configuration,
       (SELECT count(*) FROM final_objects) AS final_objects,
       sum(done_bytes) AS decoded_bytes
FROM jobs;
SELECT id, name, applied_at FROM d1_migrations ORDER BY id;
PRAGMA foreign_key_check;
"""


class RehearsalError(Exception):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise RehearsalError("time limit exceeded")
    return seconds


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def statements(sql):
    start = 0
    for end, char in enumerate(sql, 1):
        if char == ";" and sqlite3.complete_statement(sql[start:end]):
            yield sql[start:end]
            start = end
    if sql[start:].strip():
        yield sql[start:]


def check_writes(label, sql, deadline):
    try:
        result = subprocess.run(
            (*WRANGLER[:-1], "sh", "-c", 'exec node "$1" "$(command -v wrangler)"',
             "sh", str(OPS / "d1_fixture_writes.mjs")),
            input=json.dumps(list(statements(sql))), text=True, capture_output=True,
            timeout=remaining(deadline), check=True,
        )
    except subprocess.CalledProcessError as error:
        detail = error.stderr.strip()[-1500:]
        raise RehearsalError(f"{label}: local D1 preflight failed ({error.returncode})\n{detail}") from None
    writes = int(result.stdout)
    if writes > ROW_CAP:
        raise RehearsalError(f"{label}: {writes} D1 rows written exceeds the {ROW_CAP} cap")
    print(f"{label}: {writes} D1 rows written in local preflight (cap {ROW_CAP})", flush=True)


def source_sql(migrations, fixture):
    history = """CREATE TABLE d1_migrations (
        id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE,
        applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
    );"""
    sql = [history]
    for path in migrations:
        name = path.name.replace("'", "''")
        sql.extend([path.read_text(), f"INSERT INTO d1_migrations(name) VALUES ('{name}');"])
    return "\n".join([*sql, fixture])


class Rehearsal:
    def __init__(self, account, token, scratch, deadline):
        self.api = f"https://api.cloudflare.com/client/v4/accounts/{account}"
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "User-Agent": "D1-fixture-restore/1",
        }
        self.opener = build_opener(NoRedirect())
        self.scratch = scratch
        self.deadline = deadline
        # The hourly test-site sweep discovers leftovers by this deployment prefix.
        self.prefix = f"ts-orvyn-d1{uuid4().hex[:16]}"
        self.resources = {}
        self.pending_create = None
        self.object_key = None
        self.env = {
            **os.environ,
            "CI": "true",
            "WRANGLER_SEND_METRICS": "false",
            "WRANGLER_WRITE_LOGS": "false",
            "CLOUDFLARE_API_BASE_URL": "https://api.cloudflare.com/client/v4",
        }

    def request(self, method, path, body=None, *, allow_missing=False):
        request = Request(self.api + "/" + path, method=method, headers=self.headers,
                          data=None if body is None else json.dumps(body).encode())
        try:
            with self.opener.open(request, timeout=min(20, remaining(self.deadline))) as response:
                data = json.load(response)
        except HTTPError as error:
            with error:
                if allow_missing and error.code == 404:
                    return None
                try:
                    codes = [item["code"] for item in json.load(error).get("errors", [])]
                except (AttributeError, KeyError, TypeError, ValueError):
                    codes = []
            raise RehearsalError(f"{method} {path} failed (HTTP {error.code}, API codes {codes})") from None
        if not isinstance(data, dict) or data.get("success") is not True:
            raise RehearsalError(f"{method} {path} failed")
        # Some successful deletes return a null result. Only HTTP 404 means missing.
        return data

    def create(self, collection, role):
        name = f"{self.prefix}-{role}"
        path = f"{collection}/{name}"
        if self.request("GET", path, allow_missing=True) is not None:
            raise RehearsalError(f"disposable resource name already exists: {name}")
        # Arm cleanup by name before POST in case creation succeeds but the reply is lost.
        self.pending_create = name
        self.resources[name] = path
        result = self.request("POST", collection, {"name": name})["result"]
        if result["name"] != name:
            raise RehearsalError(f"unexpected resource name for {name}")
        if collection == "d1/database":
            self.resources[name] = f"{collection}/{UUID(result['uuid'])}"
        self.pending_create = None
        return name

    def query(self, database, sql):
        result = self.request("POST", f"{self.resources[database]}/query", {"sql": sql})["result"]
        if not result or any(entry.get("success") is not True for entry in result):
            raise RehearsalError(f"D1 query failed on {database}")
        return [entry["results"] for entry in result]

    def wrangler(self, operation, *args):
        print(operation, flush=True)
        timeout = remaining(self.deadline)
        command = (*WRANGLER, *args, "--config", "wrangler.json")
        with subprocess.Popen(command, cwd=self.scratch, env=self.env, stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, start_new_session=True,
                              text=True, errors="replace") as process:
            try:
                _, stderr = process.communicate(timeout=timeout)
            except BaseException:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                raise
        if process.returncode:
            message = "\n".join(stderr.strip().splitlines()[-12:])
            token = self.headers["Authorization"].removeprefix("Bearer ")
            raise RehearsalError(f"{operation} failed ({process.returncode})\n{message.replace(token, '[redacted]')}")

    def run(self):
        shutil.copytree(MIGRATIONS, self.scratch / "migrations")
        migrations = sorted((self.scratch / "migrations").glob("*.sql"))
        if not migrations:
            raise RehearsalError("no Control migrations found")
        migration_names = [path.name for path in migrations]
        fixture = (OPS / "d1_restore_fixtures.sql").read_text()
        check_writes("Source", source_sql(migrations, fixture), self.deadline)

        print(f"Disposable test site {self.prefix}", flush=True)
        source = self.create("d1/database", "source")
        restore = self.create("d1/database", "restore")
        bucket = self.create("r2/buckets", "backup")
        (self.scratch / "wrangler.json").write_text(json.dumps({
            "d1_databases": [
                {"database_name": name, "database_id": self.resources[name].split("/")[-1],
                 "binding": binding, "migrations_dir": "migrations"}
                for name, binding in ((source, "SOURCE"), (restore, "RESTORE"))
            ],
        }))

        self.wrangler("Apply Control migrations", "d1", "migrations", "apply", "SOURCE", "--remote")
        self.query(source, fixture)
        counts, history, violations = self.query(source, SNAPSHOT)
        if counts != [COUNTS] or violations:
            raise RehearsalError(f"source fixture mismatch: counts={counts}, FK violations={len(violations)}")
        if [row["name"] for row in history] != migration_names:
            raise RehearsalError("source migration history differs from the checked-out migrations")

        self.wrangler("Export fixture database", "d1", "export", "SOURCE", "--remote",
                      "--skip-confirmation", "--output", "export.sql")
        sql = self.scratch / "export.sql"
        if sql.stat().st_size == 0:
            raise RehearsalError("empty D1 export")
        archive = self.scratch / "export.sql.gz"
        with sql.open("rb") as src, archive.open("wb") as target:
            with gzip.GzipFile(filename="", fileobj=target, mode="wb", mtime=0) as zipped:
                shutil.copyfileobj(src, zipped)
        date_path = datetime.now(timezone.utc).strftime("%Y/%m/%d")
        self.object_key = f"{bucket}/d1/{date_path}/fixture-{sha256(archive)}.sql.gz"
        self.wrangler("Upload backup", "r2", "object", "put", self.object_key, "--remote",
                      "--file", archive.name, "--content-type", "application/gzip")
        readback = self.scratch / "readback.sql.gz"
        self.wrangler("Download backup", "r2", "object", "get", self.object_key, "--remote",
                      "--file", readback.name)
        expected_sha = self.object_key.rsplit("-", 1)[-1].removesuffix(".sql.gz")
        if sha256(readback) != expected_sha:
            raise RehearsalError("downloaded backup failed SHA-256 verification")
        print(f"Backup SHA-256 verified {expected_sha}", flush=True)
        with gzip.open(readback, "rb") as src, (self.scratch / "restore.sql").open("wb") as target:
            shutil.copyfileobj(src, target)

        check_writes("Restore", (self.scratch / "restore.sql").read_text() + "\n" + AUDIT_PROBE,
                     self.deadline)
        self.wrangler("Restore verified backup", "d1", "execute", "RESTORE", "--remote",
                      "--yes", "--file", "restore.sql")
        restored_counts, restored_history, violations = self.query(restore, SNAPSHOT)
        if restored_counts != counts:
            raise RehearsalError(f"restored counts differ: {restored_counts}")
        if restored_history != history:
            raise RehearsalError("restored migration history differs from the source")
        if violations:
            raise RehearsalError(f"restored database has {len(violations)} FK violations")
        _, audit = self.query(restore, AUDIT_PROBE + """
            SELECT COUNT(*) AS audit_rows FROM job_audit WHERE job_id = 'fixture-00001';
        """)
        if audit != [{"audit_rows": 3}]:
            raise RehearsalError("restored job audit trigger did not fire")
        print(f"Restored counts {json.dumps(restored_counts[0], sort_keys=True)}", flush=True)
        print(f"Matched {len(history)} migration records, zero FK violations, audit trigger verified",
              flush=True)

    def cleanup(self):
        errors = []
        if self.object_key:
            self.deadline = time.monotonic() + 30
            try:
                self.wrangler("Delete backup object", "r2", "object", "delete", self.object_key, "--remote")
            except Exception as error:
                errors.append(f"{self.object_key}: {error}")
        for name, path in reversed(self.resources.items()):
            self.deadline = time.monotonic() + 40
            try:
                if name == self.pending_create:
                    # A lost create reply can precede the resource appearing in the API.
                    for delay in (0, 1, 2, 4):
                        time.sleep(delay)
                        lookup = self.request("GET", path, allow_missing=True)
                        if lookup is not None:
                            break
                    else:
                        raise RehearsalError("create outcome remains unknown; test-site sweep will recheck")
                    if path == f"d1/database/{name}":
                        path = f"d1/database/{UUID(lookup['result']['uuid'])}"
                self.request("DELETE", path, allow_missing=True)
                if self.request("GET", path, allow_missing=True) is not None:
                    raise RehearsalError("resource still exists after deletion")
                print(f"Teardown verified for {name}", flush=True)
            except Exception as error:
                errors.append(f"{name}: {error}")
        if errors:
            raise RehearsalError("teardown failed: " + "; ".join(errors))


def interrupt(signum, _frame):
    raise RehearsalError(f"interrupted by {signal.Signals(signum).name}")


def main():
    if sys.argv[1:] == ["--check-budget"]:
        fixture = (OPS / "d1_restore_fixtures.sql").read_text()
        check_writes("Source", source_sql(sorted(MIGRATIONS.glob("*.sql")), fixture),
                     time.monotonic() + LIMIT_SECONDS)
        return
    if len(sys.argv) != 1:
        raise RehearsalError("usage: python3 ops/d1_fixture_restore.py [--check-budget]")
    account = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
    token = os.environ.get("CLOUDFLARE_API_TOKEN", "")
    if not re.fullmatch(r"[a-fA-F0-9]{32}", account) or not token:
        raise RehearsalError("set CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN")
    started = time.monotonic()
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGINT, interrupt)
    with tempfile.TemporaryDirectory(prefix="d1-fixture-restore-") as directory:
        drill = Rehearsal(account, token, Path(directory), started + LIMIT_SECONDS)
        try:
            drill.run()
        finally:
            run_error = sys.exception()
            try:
                drill.cleanup()
            except RehearsalError as cleanup_error:
                if run_error is None:
                    raise
                raise RehearsalError(f"{run_error}\n{cleanup_error}") from None
    elapsed = time.monotonic() - started
    if elapsed > LIMIT_SECONDS:
        raise RehearsalError(f"rehearsal took {elapsed:.1f}s (limit {LIMIT_SECONDS}s)")
    print(f"PASS: restored {COUNTS['jobs']} synthetic jobs and verified teardown in {elapsed:.1f}s")


if __name__ == "__main__":
    try:
        main()
    except (RehearsalError, URLError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        sys.exit(f"FAIL: {error}")
