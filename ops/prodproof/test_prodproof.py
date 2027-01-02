from contextlib import ExitStack, closing, redirect_stdout, suppress
from datetime import datetime, timezone
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import shlex
import signal
import shutil
import socket
import socketserver
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch
import urllib.error
import urllib.parse
from zipfile import ZipFile

import cloud
import deployment
import fixtures
import origin
import prodproof
import proof
import triage
import watch


def ydecode(lines):
    out, escape = bytearray(), False
    for line in lines:
        if line.startswith(b".."):
            line = line[1:]
        for byte in line:
            if escape:
                out.append((byte - 64 - 42) & 255)
                escape = False
            elif byte == 61:
                escape = True
            else:
                out.append((byte - 42) & 255)
    return bytes(out)


class DeploymentTest(unittest.TestCase):
    def test_production_and_staging_come_from_wrangler(self):
        production, staging = deployment.load("production"), deployment.load("staging")
        self.assertEqual(len(set(production.scripts)), 4)
        self.assertEqual(len(set(production.scripts) | set(staging.scripts)), 8)
        self.assertTrue(production.database_id)
        self.assertIsNone(staging.database_id)
        self.assertNotEqual(production.staging_bucket, staging.staging_bucket)
        self.assertNotEqual(production.completed_bucket, staging.completed_bucket)
        self.assertNotEqual(production.workflow, staging.workflow)
        self.assertTrue(production.route_host)
        self.assertIsNone(staging.route_host)
        self.assertEqual(production.base_path, staging.base_path)

    def test_secret_refs(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = Path(tmp) / "a.env"
            env.write_text("# note\nexport TOKEN='abc'\nOTHER=x=y\n")
            doc = Path(tmp) / "a.json"
            doc.write_text('{"key": "v"}')
            self.assertEqual(deployment.secret({"file": str(env), "key": "TOKEN"}), "abc")
            self.assertEqual(deployment.secret({"file": str(env), "key": "OTHER"}), "x=y")
            self.assertEqual(deployment.secret({"file": str(doc), "json": "key"}), "v")
            self.assertIsNone(deployment.optional_secret({"file": str(Path(tmp) / "gone"), "key": "K"}))


class SigV4Test(unittest.TestCase):
    KEY, SECRET = "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
    WHEN = datetime(2013, 5, 24, tzinfo=timezone.utc)

    def test_get_object_vector(self):
        headers = cloud.sign_v4("GET", "https://examplebucket.s3.amazonaws.com/test.txt", {"Range": "bytes=0-9"},
                                cloud.EMPTY, self.KEY, self.SECRET, "us-east-1", now=self.WHEN)
        self.assertTrue(headers["authorization"].endswith(
            "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"))

    def test_list_objects_vector(self):
        headers = cloud.sign_v4("GET", "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J", {},
                                cloud.EMPTY, self.KEY, self.SECRET, "us-east-1", now=self.WHEN)
        self.assertTrue(headers["authorization"].endswith(
            "Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"))


    def test_checksum_streams_one_get(self):
        data = b"fixture" * (1 << 18)
        response = io.BytesIO(data)
        s3 = cloud.S3("https://r2.example", self.KEY, self.SECRET)
        with patch.object(cloud, "request", return_value=response) as request:
            self.assertEqual(s3.sha256("bucket", "object"), (len(data), hashlib.sha256(data).hexdigest()))
        request.assert_called_once()
        self.assertEqual(request.call_args.args[1], "GET")
        self.assertTrue(request.call_args.kwargs["stream"])
        self.assertFalse(request.call_args.kwargs["retry"])
        self.assertTrue(response.closed)


class FixtureTest(unittest.TestCase):
    def test_zip_is_deterministic_and_matches_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = fixtures.build("zip", Path(tmp) / "a")
            second = fixtures.build("zip", Path(tmp) / "b")
            self.assertEqual(first, second)
            [archive] = Path(tmp, "a").glob("*.zip")
            with ZipFile(archive) as reader:
                for member in first["members"]:
                    data = reader.read(member["path"])
                    self.assertEqual(hashlib.sha256(data).hexdigest(), member["sha256"])
                    self.assertEqual(len(data), member["bytes"])

    @unittest.skipUnless(shutil.which("par2"), "par2 not installed")
    def test_repair_case_is_damaged_and_repairable(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "r"
            manifest = fixtures.build("repair", directory)
            [archive] = directory.glob("*.zip")
            with ZipFile(archive) as reader:
                self.assertIsNotNone(reader.testzip())
            import subprocess
            subprocess.run(["par2", "repair", "-q", "-q", next(directory.glob("*.par2")).name], cwd=directory,
                           check=True, stdout=subprocess.DEVNULL)
            with ZipFile(archive) as reader:
                for member in manifest["members"]:
                    self.assertEqual(hashlib.sha256(reader.read(member["path"])).hexdigest(), member["sha256"])


class OriginTest(unittest.TestCase):
    def test_nntp_round_trip_returns_exact_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "fixture"
            source.mkdir()
            data = bytes(range(256)) * 9000 + b"=\r\n.\x00" * 1000
            (source / "x.bin").write_bytes(data)
            nzb = Path(tmp) / "x.nzb"
            items = origin.publish(source, nzb, token="t")
            server = origin.Origin(("127.0.0.1", 0), items, "u", "p", connections=2)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                with socket.create_connection(server.server_address, timeout=10) as conn:
                    reader = conn.makefile("rb")
                    self.assertTrue(reader.readline().startswith(b"201"))

                    def command(line):
                        conn.sendall(line + b"\r\n")
                        return reader.readline()

                    self.assertTrue(command(b"BODY <t.0.1@fixture.invalid>").startswith(b"480"))
                    command(b"AUTHINFO USER u")
                    self.assertTrue(command(b"AUTHINFO PASS p").startswith(b"281"))
                    self.assertTrue(command(b"STAT <missing@fixture.invalid>").startswith(b"430"))
                    out = bytearray()
                    for number in range(1, len(items) + 1):
                        self.assertTrue(command(f"BODY <t.0.{number}@fixture.invalid>".encode()).startswith(b"222"))
                        lines = []
                        while (line := reader.readline()) != b".\r\n":
                            lines.append(line.rstrip(b"\r\n"))
                        self.assertTrue(lines[0].startswith(b"=ybegin") and lines[-1].startswith(b"=yend"))
                        out += ydecode(lines[2:-1])
                    self.assertEqual(bytes(out), data)
                self.assertEqual(server.stats["served"], len(items))
                self.assertEqual(server.stats["missing"], 1)
            finally:
                server.shutdown()
                server.server_close()
            self.assertIn(b"t.0.1@fixture.invalid", nzb.read_bytes())


class SharedCertificateTest(unittest.TestCase):

    LEGO = """#!/bin/sh
here=$(dirname "$0")
echo "$@" >> "$here/calls"
[ -e "$here/fail" ] && exit 1
path=$4; name=$6; base=$path/certificates/$8
mkdir -p "$path/certificates"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$name" \\
    -days "$(cat "$here/days")" -keyout "$base.key" -out "$base.crt" 2>/dev/null
echo '{}' > "$base.json"
"""
    NAME = "_acme-challenge.proof.example.test"

    class Cloud:
        def __init__(self):
            self.tokens, self.records, self.broken = [], {}, False

        def call(self, path, method="GET", body=None, account=True, retry=None):
            if path == "/user/tokens":
                self.tokens.append(body["name"])
                self.records[f"r{len(self.records)}"] = {
                    "name": SharedCertificateTest.NAME, "type": "TXT",
                    "created_on": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")}
                return {"value": "scoped"}
            if method == "DELETE":
                self.records.pop(path.rsplit("/", 1)[1])
                return {}
            if self.broken:
                raise OSError("DNS listing failed")
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
            return [dict(record, id=key) for key, record in self.records.items()
                    if record["name"] == query["name"][0] and record["type"] == query["type"][0]]

        def revoke_tokens(self, name, user=False):
            self.tokens.remove(name)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "lego").write_text(self.LEGO)
        (self.root / "lego").chmod(0o700)
        (self.root / "days").write_text("90")
        self.cloud = self.Cloud()
        self.cloud.records["foreign"] = {"name": self.NAME, "type": "TXT", "created_on": "2026-01-01T00:00:00Z"}

    def tearDown(self):
        self.tmp.cleanup()

    def lease(self, run):
        config = {"lego": str(self.root / "lego"), "acme_path": str(self.root / "acme"), "port": 1}
        lease = origin.Lease(self.cloud, config, self.root / run)
        lease._save(host=f"{run}.proof.example.test", token_name=f"proof DNS {run}",
                    wildcard="*.proof.example.test")
        return lease

    def calls(self):
        return (self.root / "calls").read_text().splitlines()

    def test_runs_share_one_certificate_and_request_again_near_expiry(self):
        first = self.lease("a")._certificate("zone")
        self.assertEqual(self.lease("b")._certificate("zone"), first)
        self.assertEqual(first[0].name, "_.proof.example.test.crt")
        self.assertEqual(len(self.calls()), 1)
        self.assertIn("--domains *.proof.example.test --cert.name _.proof.example.test", self.calls()[0])
        (self.root / "days").write_text("10")
        first[0].unlink()
        with self.assertRaises(RuntimeError):
            self.lease("c")._certificate("zone")
        (self.root / "days").write_text("90")
        self.lease("d")._certificate("zone")
        self.assertEqual(len(self.calls()), 3)
        self.assertTrue(origin._valid_for(first, origin.RENEW_BEFORE))
        self.assertEqual(self.cloud.tokens, [])
        self.assertEqual(list(self.cloud.records), ["foreign"])

    def test_damaged_or_mismatched_entries_are_replaced(self):
        crt, key = self.lease("a")._certificate("zone")
        self.lease("b")._request("zone", "*.proof.example.test", "other")
        (crt.parent / "other.crt").replace(crt)
        self.assertFalse(origin._valid_for((crt, key), origin.RENEW_BEFORE))
        self.lease("c")._certificate("zone")
        self.assertTrue(origin._valid_for((crt, key), origin.RENEW_BEFORE))
        crt.write_text("")
        self.lease("d")._certificate("zone")
        self.assertTrue(origin._valid_for((crt, key), origin.RENEW_BEFORE))
        self.assertEqual(list(self.cloud.records), ["foreign"])

    def test_a_failed_request_reports_its_own_error_and_retire_clears_its_record(self):
        (self.root / "fail").touch()
        lease = self.lease("a")
        original = self.cloud.revoke_tokens

        def revoke(name, user=False):
            original(name, user)
            self.cloud.broken = True
        self.cloud.revoke_tokens = revoke
        with self.assertRaises(subprocess.CalledProcessError):
            lease._certificate("zone")
        self.assertEqual(len(self.cloud.records), 2)
        self.assertTrue(lease.state["challenge"])
        self.cloud.broken = False
        self.assertEqual(origin.Lease(self.cloud, lease.config, self.root / "a").retire(), [])
        self.assertEqual(list(self.cloud.records), ["foreign"])
        self.assertEqual(self.cloud.tokens, [])

    def test_retire_kills_a_running_certificate_request(self):
        lease = self.lease("a")
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)", lease.state["wildcard"]])
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        lease._save(lego_pid=child.pid, lego_started=origin._started(child.pid))
        with patch.object(origin.time, "sleep"):
            self.assertEqual(lease.retire(), [])
        self.assertEqual(child.wait(timeout=5), -signal.SIGKILL)

    def test_a_reused_pid_is_not_taken_for_the_request(self):
        started = origin._started(os.getpid())
        self.assertIsNotNone(started)
        marker = Path(f"/proc/{os.getpid()}/cmdline").read_bytes().split(b"\\0")[0].decode()
        self.assertTrue(origin._alive(os.getpid(), marker, started))
        self.assertFalse(origin._alive(os.getpid(), marker, started + 1))


class FirewallRecoveryTest(unittest.TestCase):

    HOST = "a1b2.proof.example.test"

    class Tables:
        def __init__(self, stuck=False):
            self.chains, self.stuck, self.guarded, self.flocked = {}, stuck, [], []

        def __call__(self, *args, preexec_fn=None, pass_fds=()):
            if args[0] == "flock":
                assert args[1:4] == ("-s", "-w", "10"), args
                self.flocked.append(args[4])
                args = args[5:]
            assert args[0] in ("iptables", "iptables-nft", "iptables-legacy") and args[1:3] == ("-w", "5"), args
            op = args[3]
            if op == "-S":
                assert len(args) == 4, "list the whole filter table"
                return "".join(f"-P {chain} ACCEPT\n" for chain in self.chains) + "".join(
                    f"-A {chain} {shlex.join(rule)}\n" for chain, rules in self.chains.items() for rule in rules)
            chain, rest = args[4], list(args[5:])
            rules = self.chains.setdefault(chain, [])
            if op == "-I":
                self.guarded.append((preexec_fn is not None, [self.held(fd) for fd in pass_fds]))
                rules.insert(int(rest[0]) - 1, rest[1:])
            elif op == "-D" and not self.stuck:
                rules.remove(rest)
            return ""

        @staticmethod
        def held(fd):
            probe = os.open(f"/proc/self/fd/{fd}", os.O_RDONLY)
            try:
                fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return False
            except BlockingIOError:
                return os.path.basename(os.readlink(f"/proc/self/fd/{fd}")) == "firewall.lock"
            finally:
                os.close(probe)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.config = {"interface": "eth0", "address": "192.0.2.1", "port": 1, "chain": "inserted"}
        self.tables = self.Tables()
        self.use(self.tables)
        for name, value in (("_backend", lambda: "iptables"), ("_backends", lambda: ["iptables"])):
            self.addCleanup(setattr, origin, name, getattr(origin, name))
            setattr(origin, name, value)

    def use(self, sudo):
        original = origin._sudo
        origin._sudo = sudo
        self.addCleanup(setattr, origin, "_sudo", original)

    def lease(self, chain="inserted", **state):
        lease = origin.Lease(None, dict(self.config, chain=chain), Path(self.tmp.name) / "run")
        lease._listening = lambda port=None: ""
        if state:
            lease._save(**state)
        return lease

    def insert(self, chain, rule):
        self.tables("iptables", "-w", "5", "-I", chain, "1", *rule)

    def test_open_journals_then_inserts_guarded(self):
        lease = self.lease(host=self.HOST, port=1)
        lease._open_firewall([1, 2])
        recorded = lease.state["firewall"]
        self.assertEqual({k: v for k, v in recorded.items() if k != "expires"},
                         {"chain": "inserted", "ports": [1, 2], "backend": "iptables"})
        expires = datetime.strptime(recorded["expires"], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        self.assertLess(abs(expires - datetime.now(timezone.utc) - origin.FIREWALL_EXPIRY).total_seconds(), 60)
        for rule in self.tables.chains["inserted"]:
            self.assertEqual(rule[rule.index("--datestop") + 1], recorded["expires"])
        self.assertEqual(self.tables.flocked, [str(lease.directory / "firewall.lock")] * 2)
        self.assertEqual(len(self.tables.chains["inserted"]), 2)
        self.assertEqual(self.tables.guarded, [(True, [True]), (True, [True])])

    def test_recovery_ignores_the_configured_chain(self):
        lease = self.lease(host=self.HOST, port=1, socks_port=2)
        lease._open_firewall([1, 2])
        other = ["-i", "eth0", "-p", "tcp", "--dport", "22", "-j", "ACCEPT"]
        self.insert("inserted", other)
        for recorded in ({"chain": "inserted", "ports": [1, 2]}, True):
            with self.subTest(recorded=recorded):
                for port in (1, 2):
                    if lease._rule(port) not in self.tables.chains["inserted"]:
                        self.insert("inserted", lease._rule(port))
                self.lease(host=self.HOST, firewall=recorded)
                self.tables.chains.setdefault("elsewhere", [])
                recovered = self.lease(chain="elsewhere")
                self.assertEqual(recovered.retire(), [])
                self.assertEqual(self.tables.chains["inserted"], [other])
                self.assertFalse(recovered.state["firewall"])

    def test_only_the_runs_accept_rules_are_deleted(self):
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1]})
        drop = lease._rule(1)[:-1] + ["DROP"]
        self.insert("inserted", lease._rule(1))
        self.insert("emergency", drop)
        self.assertEqual(lease.retire(), [])
        self.assertEqual(self.tables.chains, {"inserted": [], "emergency": [drop]})

    def test_an_unexpected_accept_keeps_the_marker(self):
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1]})
        self.insert("inserted", lease._rule(1))
        self.insert("inserted", lease._rule(9))
        [error] = lease.retire()
        self.assertIn("1 ACCEPT rule(s) for a1b2.proof.example.test remain", error)
        self.assertEqual(self.tables.chains["inserted"], [lease._rule(9)])
        self.assertEqual(lease.state["firewall"], {"chain": "inserted", "ports": [1]})

    def test_crash_after_the_first_insert_is_recovered_from_the_journal(self):
        class Killed(BaseException):
            pass

        def killed_once_the_first_rule_lands(*args, preexec_fn=None, pass_fds=()):
            self.tables(*args, preexec_fn=preexec_fn, pass_fds=pass_fds)
            if "-I" in args:
                raise Killed

        self.use(killed_once_the_first_rule_lands)
        lease = self.lease(host=self.HOST, port=1)
        with self.assertRaises(Killed):
            lease._open_firewall([1, 2])
        self.assertEqual(len(self.tables.chains["inserted"]), 1)
        self.use(self.tables)
        recovered = self.lease(chain="elsewhere")
        self.assertEqual(recovered.retire(), [])
        self.assertEqual(self.tables.chains["inserted"], [])
        self.assertFalse(recovered.state["firewall"])

    def test_a_look_alike_process_does_not_block_cleanup(self):
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1]})
        self.insert("inserted", lease._rule(1))
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)",
                                  "iptables", "-I", "inserted", "--comment", self.HOST])
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        started = time.monotonic()
        self.assertEqual(lease.retire(), [])
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual(self.tables.chains["inserted"], [])

    def test_recovery_searches_every_iptables_variant(self):
        legacy, nft = self.Tables(), self.Tables()

        def route(*args, preexec_fn=None, pass_fds=()):
            return {"iptables-legacy": legacy, "iptables-nft": nft}[args[5] if args[0] == "flock" else args[0]](
                *args, preexec_fn=preexec_fn, pass_fds=pass_fds)
        self.use(route)
        origin._backend = lambda: "iptables-legacy"
        lease = self.lease(host=self.HOST, port=1)
        lease._open_firewall([1])
        self.assertEqual(lease.state["firewall"]["backend"], "iptables-legacy")
        self.assertEqual(len(legacy.chains["inserted"]), 1)
        origin._backend, origin._backends = (lambda: "iptables-nft"), (lambda: ["iptables-nft"])
        recovered = self.lease(chain="elsewhere")
        self.assertEqual(recovered.retire(), [])
        self.assertEqual(legacy.chains["inserted"], [])
        self.assertFalse(recovered.state["firewall"])

    def test_a_variant_that_cannot_be_listed_does_not_stop_cleanup_of_the_others(self):
        nft = self.Tables()

        def route(*args, preexec_fn=None, pass_fds=()):
            if args[0] == "iptables-legacy":
                raise subprocess.CalledProcessError(1, args)
            return nft(*args, preexec_fn=preexec_fn, pass_fds=pass_fds)
        self.use(route)
        origin._backends = lambda: ["iptables-nft", "iptables-legacy"]
        lease = self.lease(host=self.HOST, port=1,
                           firewall={"chain": "inserted", "ports": [1], "backend": "iptables-nft"})
        nft("iptables-nft", "-w", "5", "-I", "inserted", "1", *lease._rule(1))
        [error] = lease.retire()
        self.assertEqual(nft.chains["inserted"], [])
        self.assertIn("unverified iptables-legacy", error)
        self.assertTrue(lease.state["firewall"])

    def test_a_rule_that_cannot_be_deleted_does_not_keep_the_others(self):
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1, 2]})
        stuck = lease._rule(1)
        self.insert("inserted", lease._rule(2))
        self.insert("inserted", stuck)

        def refuse_stuck(*args, **kwargs):
            if "-D" in args and list(args[5:]) == stuck:
                raise subprocess.CalledProcessError(1, args)
            return self.tables(*args, **kwargs)
        self.use(refuse_stuck)
        [error] = lease.retire()
        self.assertEqual(self.tables.chains["inserted"], [stuck])
        self.assertIn("delete in iptables inserted", error)
        self.assertTrue(lease.state["firewall"])

    def test_journal_backend_must_be_a_known_variant(self):
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1], "backend": "-F"})
        [error] = lease.retire()
        self.assertIn("invalid iptables variant", error)
        self.assertTrue(lease.state["firewall"])

    def test_marker_kept_until_rules_are_gone(self):
        self.tables.stuck = True
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1, 2]})
        for port in (1, 2):
            self.insert("inserted", lease._rule(port))
        [error] = lease.retire()
        self.assertIn("2 ACCEPT rule(s) for a1b2.proof.example.test remain", error)
        self.assertEqual(lease.state["firewall"], {"chain": "inserted", "ports": [1, 2]})

    def test_retire_waits_for_a_child_holding_the_firewall_lock(self):
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1]})
        lock = lease._firewall_lock()
        fcntl.flock(lock, fcntl.LOCK_EX)
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], pass_fds=(lock,))
        os.close(lock)
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)

        def lands_late():
            time.sleep(0.5)
            self.insert("inserted", lease._rule(1))
            child.kill()

        thread = threading.Thread(target=lands_late)
        thread.start()
        self.addCleanup(thread.join)
        recovered = self.lease(chain="elsewhere")
        self.assertEqual(recovered.retire(), [])
        thread.join()
        self.assertEqual(self.tables.chains["inserted"], [])
        self.assertFalse(recovered.state["firewall"])

    def test_retire_waits_while_the_command_holds_the_lock_after_its_wrapper_dies(self):
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1]})
        os.close(lease._firewall_lock())
        wrapper = subprocess.Popen(["flock", "-s", str(lease.directory / "firewall.lock"),
                                    sys.executable, "-c", "import time; time.sleep(30)"])
        self.addCleanup(wrapper.wait)
        self.addCleanup(wrapper.kill)
        time.sleep(0.5)
        [command] = [int(pid) for pid in Path(f"/proc/{wrapper.pid}/task/{wrapper.pid}/children").read_text().split()]
        wrapper.kill()
        self.addCleanup(lambda: os.kill(command, signal.SIGKILL) if Path(f"/proc/{command}").exists() else None)

        def lands_late():
            time.sleep(0.5)
            self.insert("inserted", lease._rule(1))
            os.kill(command, signal.SIGKILL)

        thread = threading.Thread(target=lands_late)
        thread.start()
        self.addCleanup(thread.join)
        self.assertEqual(lease.retire(), [])
        thread.join()
        self.assertEqual(self.tables.chains["inserted"], [])

    def test_marker_kept_while_the_firewall_lock_is_held(self):
        wait = origin.INSERT_WAIT
        origin.INSERT_WAIT = 0.3
        self.addCleanup(setattr, origin, "INSERT_WAIT", wait)
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1]})
        lock = lease._firewall_lock()
        self.addCleanup(os.close, lock)
        fcntl.flock(lock, fcntl.LOCK_EX)
        [error] = self.lease().retire()
        self.assertIn("firewall lock for a1b2.proof.example.test still held", error)

    def test_a_comment_with_other_line_separators_does_not_block_cleanup(self):
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1]})
        self.insert("inserted", lease._rule(1))
        # How iptables prints someone else's comment holding U+2028 (one record, quoted).
        foreign = ["-p", "tcp", "--dport", "80", "-m", "comment", "--comment", "a\u2028b", "-j", "ACCEPT"]
        self.insert("INPUT", foreign)
        self.assertEqual(lease.retire(), [])
        self.assertEqual(self.tables.chains, {"inserted": [], "INPUT": [foreign]})

    def test_an_unparsable_line_with_the_hostname_keeps_the_marker(self):
        lease = self.lease(host=self.HOST, port=1, firewall={"chain": "inserted", "ports": [1]})
        broken = self.tables.__call__

        def listing(*args, **kw):
            out = broken(*args, **kw)
            return out + f'-A INPUT -m comment --comment "{self.HOST}\n' if args[3] == "-S" else out
        self.use(listing)
        [error] = lease.retire()
        self.assertIn("ValueError", error)
        self.assertTrue(lease.state["firewall"])

    def test_journal_stays_in_the_checked_directory(self):
        lease = self.lease(host=self.HOST, port=1)
        moved = Path(self.tmp.name) / "moved"
        (Path(self.tmp.name) / "run").rename(moved)
        decoy = Path(self.tmp.name) / "decoy"
        decoy.mkdir(mode=0o700)
        (Path(self.tmp.name) / "run").symlink_to(decoy)
        lease._save(port=2)
        self.assertEqual(json.loads((moved / "lease.json").read_text())["port"], 2)
        self.assertEqual(list(decoy.iterdir()), [])

    def test_chain_names_cannot_be_options(self):
        for bad in ("-X", "--list", "", "a b", "x" * 30, None):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                origin._chain(bad)
        self.assertEqual(origin._chain("ufw-user-input"), "ufw-user-input")
        lease = self.lease(chain="-F", host=self.HOST, port=1)
        with self.assertRaises(ValueError):
            lease._open_firewall([1])
        self.assertEqual(self.tables.chains, {})

    def test_recovery_refuses_a_journal_it_does_not_own_privately(self):
        lease = self.lease(host=self.HOST, port=1, firewall=True)
        self.assertEqual(lease.path.stat().st_mode & 0o777, 0o600)
        lease.path.chmod(0o644)
        with self.assertRaises(PermissionError):
            self.lease()
        lease.path.chmod(0o600)
        lease.path.parent.chmod(0o777)
        self.addCleanup(lease.path.parent.chmod, 0o700)
        with self.assertRaises(PermissionError):
            self.lease()
        lease.path.parent.chmod(0o700)
        link = Path(self.tmp.name) / "link"
        link.mkdir(mode=0o700)
        (link / "lease.json").symlink_to(lease.path)
        with self.assertRaises(OSError):
            origin.Lease(None, self.config, link)


class TriageTest(unittest.TestCase):
    def test_rules(self):
        cases = {
            ("lock", "another acceptance run holds /tmp/x"): "wait",
            ("preflight", "worker-a serves [(100, 'abc')] instead of 100% def"): "wait",
            ("terminal", "GET /api: HTTP 401"): "credentials",
            ("terminal", "repair failed: Worker exceeded CPU time limit"): "platform-limit",
            ("readback", "zip: SHA-256 mismatch"): "regression",
            ("cleanup_audit", "leftovers {...}"): "regression",
            ("watch", "invocation analytics unavailable"): "transient",
            ("submit", "URLError: timed out"): "transient",
            ("publish", "CalledProcessError: lego"): "harness",
        }
        for (step, reason), expected in cases.items():
            self.assertEqual(triage.classify({"step": step, "reason": reason})["class"], expected, (step, reason))
        self.assertEqual(triage.classify({"step": "other", "reason": "odd"})["class"], "unknown")


class ReceiptTest(unittest.TestCase):
    def test_preflight_writes_receipt_when_database_lookup_is_forbidden(self):
        plan = deployment.load("staging")
        client = cloud.Cloudflare({"email": "operator@example.invalid", "global_key": "test-key",
                                   "account_id": "test-account"})
        target = SimpleNamespace(name="staging")
        url = f"{cloud.API}/accounts/{client.account}/d1/database"
        forbidden = urllib.error.HTTPError(url, 403, "Forbidden", {}, None)
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(prodproof, "context", return_value=({}, plan, client, target)),
              patch.object(cloud._OPENER, "open", side_effect=forbidden) as opened,
              redirect_stdout(io.StringIO())):
            out = Path(tmp) / "preflight"
            args = SimpleNamespace(target="staging", sha="a" * 40, out=str(out))
            self.assertEqual(prodproof.cmd_preflight(args), 1)
            receipt = json.loads((out / "receipt.json").read_text())

        opened.assert_called_once()
        request = opened.call_args.args[0]
        self.assertEqual(request.get_method(), "GET")
        self.assertEqual(urllib.parse.urlsplit(request.full_url).path, urllib.parse.urlsplit(url).path)
        self.assertFalse(receipt["ok"])
        self.assertEqual(receipt["failure"]["step"], "preflight")
        self.assertIn("/d1/database: HTTP 403", receipt["failure"]["reason"])

    def test_preflight_keeps_exit_2_on_constructor_value_error(self):
        plan = deployment.load("staging")
        client = cloud.Cloudflare({"email": "operator@example.invalid", "global_key": "bad\nkey",
                                   "account_id": "test-account"})
        target = SimpleNamespace(name="staging")
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(prodproof, "context", return_value=({}, plan, client, target)),
              redirect_stdout(io.StringIO()) as output):
            out = Path(tmp) / "preflight"
            status = prodproof.main(["preflight", "--target", "staging", "--sha", "a" * 40, "--out", str(out)])
            self.assertFalse((out / "receipt.json").exists())
        self.assertEqual(status, 2)
        self.assertIn("FAIL prodproof preflight config", output.getvalue())

    def test_phase_durations(self):
        audit = [{"state": "completed", "phase": "Completed", "at": 130},
                 {"state": "active", "phase": "Downloading", "at": 100},
                 {"state": "queued", "phase": "Waiting", "at": 90}]
        self.assertEqual([(p["phase"], p["seconds"]) for p in proof.phases(audit)],
                         [("Waiting", 10), ("Downloading", 30), ("Completed", None)])

    def test_verdict_line(self):
        receipt = {"ok": True, "command": "run", "target": "production", "sha": "a" * 40, "path": "/r.json",
                   "proof": {"jobs": {"zip": {"seconds": 41, "cleanup": {}}}, "sha256": {"matched": 2, "expected": 2},
                             "cleanup_errors": []},
                   "watch": {"minutes": 30, "probe_failures": [], "workers": {"errors": 0}}}
        self.assertEqual(prodproof.verdict(receipt),
                         "PASS prodproof run production aaaaaaaaaaaa cases=zip sha256=2/2 cleanup=clean "
                         "slowest=41s watch=30m:0probe-fail:0err receipt=/r.json")
        receipt.update(ok=False, failure={"step": "readback", "reason": "zip: SHA-256\nmismatch"},
                       triage={"class": "regression"})
        self.assertIn('step=readback class=regression "zip: SHA-256 mismatch"', prodproof.verdict(receipt))

    def test_watch_summary_ignores_disconnects(self):
        rows = [{"dimensions": {"scriptName": "a", "status": "success"}, "sum": {"requests": 9}},
                {"dimensions": {"scriptName": "a", "status": "clientDisconnected"}, "sum": {"requests": 2}},
                {"dimensions": {"scriptName": "b", "status": "exceededResources"}, "sum": {"requests": 1}}]
        summary = watch.summarize(rows)
        self.assertEqual(summary["errors"], 1)
        self.assertEqual(summary["unexpected"], [{"script": "b", "status": "exceededResources", "requests": 1}])


if __name__ == "__main__":
    unittest.main()


class FakeS3:
    def __init__(self):
        self.objects = {}

    def list(self, bucket, prefix):
        return {k: len(v) for (b, k), v in self.objects.items() if b == bucket and k.startswith(prefix)}

    def uploads(self, bucket, prefix):
        return []

    def folders(self, bucket):
        return sorted({k.split("/", 1)[0] + "/" for (b, k) in self.objects if b == bucket and "/" in k})

    def sha256(self, bucket, key):
        data = self.objects[(bucket, key)]
        return len(data), hashlib.sha256(data).hexdigest()


class FakeWorld:

    def __init__(self, plan, corrupt=False, leave_staging=False, extra_file=False,
                 crash_after_submit=False):
        self.plan, self.corrupt, self.leave_staging = plan, corrupt, leave_staging
        self.extra_file, self.crash_after_submit = extra_file, crash_after_submit
        self.s3, self.jobs, self.calls, self.paused = FakeS3(), {}, [], 0
        self.foreign, self.journaled, self.restore_conflict, self.on_readback = [], {}, False, None
        self.bound, self.configure_fault, self.before_configure, self.output_prefixes = None, None, None, {}
        self.outage, self.revision, self.in_flight = None, 1, None
        self.tag, self.migrated, self.window_fault, self.waiting, self.started = None, True, None, [], {}
        self.pause_owner, self.pause_migrated = None, True
        self.elapsed = 0
        self.url = "https://control.example"
        self.config = {"destination": {"kind": "r2"}, "completed_path": "/complete",
                       "servers": [{"host": "real", "port": 563, "enabled": True}],
                       "download": {"preflight": True, "minimum_completion_percent": 100},
                       "reject_duplicates": True, "reject_duplicate_names": True}
        for key in proof.INTEGRATIONS:
            self.config[key] = []

    account = "acct"

    def database_id(self, name):
        return "db"

    def bindings(self, script):
        return self.bound or {"DB": "db", "STAGING": self.plan.staging_bucket,
                              "COMPLETED": self.plan.completed_bucket}

    def domains(self, service):
        return {"control.example"}

    def revoke_tokens(self, name, user=False):
        self.calls.append(("revoke", name))

    def serving(self, script):
        return [("v1", 100, "a" * 40)]

    def r2_grant(self, buckets, label, seconds):
        from contextlib import nullcontext
        return nullcontext(self.s3)

    def delete_object(self, bucket, key):
        self.calls.append(("delete object", key))
        self.s3.objects.pop((bucket, key), None)

    def sql(self, database, query, *params):
        if "AS output_prefix" in query:
            return [{"output_prefix": self.output_prefixes.get(params[0])}]
        if "FROM jobs WHERE id" in query:
            return [dict(self.jobs[params[0]])] if params[0] in self.jobs else []
        if "staging_uploads" in query and self.leave_staging:
            return [{"1": 1}]
        if "queue_control" in query:
            return self.queue_control(query, params)
        if "started_at_ms" in query:
            return [{"id": job} for job in self.foreign]
        if query.lstrip().startswith("UPDATE jobs SET quota_epoch"):
            self.jobs[params[0]]["quota_epoch"] = -1
            return []
        if "FROM completed_objects" in query and "object_key" in query:
            return [{"object_key": key} for key in self.journaled.get(params[0], [])]
        if "WHERE name = ?" in query:
            return [{"id": job} for job, row in self.jobs.items() if row["name"] == params[0]]
        return []

    def queue_control(self, query, params):
        with closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            db.create_function("unixepoch", 0, lambda: int(time.time()) + self.elapsed)
            db.execute("CREATE TABLE queue_control (id INTEGER, paused INTEGER, pause_until INTEGER"
                       + (", dispatch_tag TEXT)" if self.migrated else ")"))
            db.execute("INSERT INTO queue_control (id, paused) VALUES (1, ?)", (self.paused,))
            if self.migrated:
                db.execute("UPDATE queue_control SET dispatch_tag = ?", (self.tag,))
                if self.pause_migrated:
                    db.executescript(
                        (deployment.REPO / "workers/control/migrations/0035_proof_pause_owner.sql").read_text())
                    db.execute("UPDATE queue_control SET proof_pause_owner = ?", (self.pause_owner,))
            fault = self.window_fault if query.startswith("UPDATE queue_control SET dispatch_tag") else None
            if fault == "not applied":
                self.elapsed += 60
                raise ConnectionError("POST /query: TimeoutError")
            rows = [dict(row) for row in db.execute(query, params)]
            if "SET paused = 0" in query:
                self.calls.append(("attempt-proof-pause-release", self.pause_owner))
                if rows:
                    self.calls.append(("release-proof-pause", None))
            [self.paused] = db.execute("SELECT paused FROM queue_control").fetchone()
            if self.migrated:
                [self.tag] = db.execute("SELECT dispatch_tag FROM queue_control").fetchone()
                if self.pause_migrated:
                    self.pause_owner = db.execute("SELECT proof_pause_owner FROM queue_control").fetchone()[0]
            if fault:
                raise ConnectionError("POST /query: response lost")
            return rows

    def dispatch(self):
        """The coordinator starts a waiting Force job, paused queue or not, unless a tag holds it."""
        while self.waiting and self.tag is None:
            job = self.waiting.pop()
            self.started[job] = [s["host"] for s in self.config["servers"] if s["enabled"]]
            self.foreign.append(job)

    name = "staging"

    @property
    def deployment(self):
        return self.plan

    def settings(self):
        import copy
        if self.outage == "read":
            raise ConnectionError("GET /api/settings: response lost")
        return copy.deepcopy(self.config), f"r{self.revision}"

    def save_settings(self, edit):
        config, _ = self.settings()
        if self.outage == "write":
            raise ConnectionError("PUT /api/settings: response lost")
        if self.restore_conflict and any(srv["host"].startswith("fixture") for srv in config["servers"]):
            raise RuntimeError("PUT /api/settings: HTTP 409")
        if self.before_configure and not any(srv["host"].startswith("fixture") for srv in config["servers"]):
            self.before_configure(config)
        edit(config)
        if self.configure_fault == "rejected" and any(srv["host"].startswith("fixture") for srv in config["servers"]):
            self.configure_fault = None
            self.config["servers"][0]["enabled"] = False
            raise cloud.HttpError("PUT", "https://control.example/api/settings", 412)
        if self.configure_fault == "lost" and any(srv["host"].startswith("fixture") for srv in config["servers"]):
            self.configure_fault = None
            self.config = config
            self.revision += 1
            raise ConnectionError("PUT /api/settings: response lost")
        if self.configure_fault == "in flight" and any(srv["host"].startswith("fixture") for srv in config["servers"]):
            self.configure_fault = None
            self.in_flight = (self.revision, config)
            raise ConnectionError("PUT /api/settings: TimeoutError")
        self.calls.append(("settings", [s["host"] for s in config["servers"] if s["enabled"]]))
        self.config = config
        self.revision += 1
        if self.outage == "readback":
            self.outage = "read"

    def land_in_flight(self):
        revision, config = self.in_flight
        if revision == self.revision:
            self.config = config
            self.revision += 1

    def json(self, path):
        if path.startswith("/api/receipts/"):
            job = path.rsplit("/", 1)[1]
            return {"schema": "job-receipt/v1", "job_id": job, "stages": {"verify": {"wall_ms": 5}}}
        return {"post_processing_paused": False}

    def mode(self, mode, method="GET", **params):
        self.calls.append((mode, params.get("name")))
        if mode == "queue" and params.get("name") is None:
            return {"queue": {"slots": self.waiting}}
        if mode in ("pause", "resume"):
            self.queue_control("UPDATE queue_control SET paused = ?, pause_until = NULL WHERE id = 1",
                               (int(mode == "pause"),))
        if mode in ("pause", "resume", "rss_now"):
            self.dispatch()
        if mode == "history" and params.get("name") == "delete":
            job = self.jobs[params["value"]]
            job["history_removed"] = 1
            self.calls.append(("del_files", params.get("del_files")))
            if params.get("del_files"):
                for key in list(self.s3.list(self.plan.completed_bucket, job["output"][len("/complete/"):])):
                    self.s3.objects.pop((self.plan.completed_bucket, key))
        return {}

    def submit(self, name, nzb, priority=0, proof_fixture=None):
        enabled = [s["host"] for s in self.config["servers"] if s["enabled"]]
        assert enabled and enabled[0].startswith("fixture"), "submitted before the fixture origin was configured"
        assert self.paused and priority == proof.FORCE, "fixtures must run at Force priority on a paused queue"
        self.dispatch()
        job = f"job-{len(self.jobs):022d}"
        case = name.rsplit("-", 1)[1].removesuffix(".nzb")
        prefix = f"default/{name.removesuffix('.nzb')}-{job}-1/"
        stem = hashlib.sha256(f"prodproof v1 {case}".encode()).hexdigest()[:12]
        for path, data in fixtures._members(case, "prodproof v1").items():
            if self.corrupt:
                data = data[:-1] + b"!"
            self.s3.objects[(self.plan.completed_bucket, f"{prefix}{stem}/{path}")] = data
        if self.extra_file:
            self.s3.objects[(self.plan.completed_bucket, f"{prefix}{stem}/stray.bin")] = b"x"
        self.s3.objects[(self.plan.completed_bucket, f"_indexes/{job}.nzb")] = b"index"
        self.jobs[job] = {"name": name.removesuffix(".nzb"), "state": "completed",
                          "phase": "Completed", "finished": 1, "running": 0, "cleanup": 0,
                          "hidden": 0, "history_removed": 0, "output": "/complete/" + prefix.rstrip("/"),
                          "remove_output_after": None, "failure": None, "done_bytes": 1, "snapshot_cleared": 1}
        if self.crash_after_submit:
            raise ConnectionError("response lost")
        return job

    def audit(self, job):
        if self.on_readback:
            self.on_readback()
        return [{"state": "completed", "phase": "Completed", "at": 2}, {"state": "queued", "phase": "Waiting", "at": 1}]


class Socks5RelayTest(unittest.TestCase):
    def setUp(self):
        self.echo = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Echo)
        self.echo.daemon_threads = True
        threading.Thread(target=self.echo.serve_forever, daemon=True).start()
        self.relay = origin.Socks5Relay(("127.0.0.1", 0), "fixture-1.example", self.echo.server_address,
                                        "relay", "secret")
        threading.Thread(target=self.relay.serve_forever, daemon=True).start()

    def tearDown(self):
        for server in (self.relay, self.echo):
            server.shutdown()
            server.server_close()

    def connect(self, password=b"secret", host=b"fixture-1.example", port=None):
        conn = socket.create_connection(self.relay.server_address, timeout=10)
        conn.sendall(b"\x05\x01\x02")
        self.assertEqual(origin._exact(conn, 2), b"\x05\x02")
        conn.sendall(b"\x01\x05relay" + bytes([len(password)]) + password)
        status = origin._exact(conn, 2)
        if status != b"\x01\x00":
            return conn, status
        port = self.echo.server_address[1] if port is None else port
        conn.sendall(b"\x05\x01\x00\x03" + bytes([len(host)]) + host + port.to_bytes(2, "big"))
        return conn, origin._exact(conn, 10)[:2]

    def test_tunnels_only_to_the_origin(self):
        conn, status = self.connect()
        with conn:
            self.assertEqual(status, b"\x05\x00")
            payload = os.urandom(200_000)
            conn.sendall(payload)
            self.assertEqual(origin._exact(conn, len(payload)), payload)
        for kwargs in ({"host": b"elsewhere.example"}, {"port": 1}):
            conn, status = self.connect(**kwargs)
            conn.close()
            self.assertEqual(status, b"\x05\x02")
        conn, status = self.connect(password=b"wrong")
        conn.close()
        self.assertEqual(status, b"\x01\x01")
        self.assertEqual(self.relay.stats, {"tunnels": 1, "refused": 3, "rejected_connections": 0})

    def test_slow_handshake_is_cut_at_the_deadline(self):
        original, origin.HANDSHAKE_SECONDS = origin.HANDSHAKE_SECONDS, 0.5
        try:
            with socket.create_connection(self.relay.server_address, timeout=10) as conn:
                conn.sendall(b"\x05")
                time.sleep(0.2)
                conn.sendall(b"\x01")
                self.assertEqual(conn.recv(10), b"")
        finally:
            origin.HANDSHAKE_SECONDS = original

    def test_sessions_are_capped_before_a_thread_starts_and_close_ends_them(self):
        relay = origin.Socks5Relay(("127.0.0.1", 0), "fixture-1.example", self.echo.server_address,
                                   "relay", "secret", sessions=1)
        thread = threading.Thread(target=relay.serve_forever, daemon=True)
        thread.start()
        held = socket.create_connection(relay.server_address, timeout=10)
        try:
            for _ in range(50):
                if relay.open_sockets:
                    break
                time.sleep(0.02)
            with socket.create_connection(relay.server_address, timeout=10) as extra:
                self.assertEqual(extra.recv(10), b"")
            self.assertEqual(relay.stats["rejected_connections"], 1)
            relay.shutdown()
            relay.close(wait=5)
            self.assertEqual(held.recv(10), b"")
            self.assertEqual(relay.open_sockets, set())
        finally:
            held.close()

    def test_offering_no_password_method_is_refused(self):
        with socket.create_connection(self.relay.server_address, timeout=10) as conn:
            conn.sendall(b"\x05\x01\x00")
            self.assertEqual(origin._exact(conn, 2), b"\x05\xff")


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        while data := self.request.recv(65536):
            self.request.sendall(data)


class FakeLease:
    retired = 0

    def __init__(self, cloud, config, directory):
        pass

    def open(self, items, connections, socks5=False):
        endpoint = {"host": "fixture-1.example", "port": 1565, "credentials": {"user": "u", "password": "p"}}
        if socks5:
            endpoint.update(socks_port=1566, proxy={"user": "relay", "password": "rp"})
        return endpoint

    def stats(self):
        return {"served": 0}

    def retire(self):
        FakeLease.retired += 1
        return []


class ReadbackTest(unittest.TestCase):
    def setUp(self):
        plan = deployment.load("staging")
        world = FakeWorld(plan)
        self.run = proof.Run(world, world, plan, {}, "a" * 40, [], ".")
        self.s3 = world.s3
        self.bucket = plan.completed_bucket
        self.keys = []
        self.run.manifests = {}
        for label in ("first", "second", "third", "fourth"):
            prefix = f"{label}/"
            self.run.jobs[label] = label
            self.run.receipt["jobs"][label] = {"prefix": prefix}
            members = []
            for path in ("b.bin", "a.bin"):
                key = prefix + path
                data = key.encode()
                self.keys.append(key)
                self.s3.objects[self.bucket, key] = data
                members.append({"path": path, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
            self.run.manifests[label] = {"members": members}

    def test_streams_across_jobs_with_four_workers_and_keeps_manifest_order(self):
        wave = threading.Barrier(4, timeout=5)
        lock = threading.Lock()
        active = peak = 0
        hashed = []
        sha256 = self.s3.sha256

        def checksum(bucket, key):
            nonlocal active, peak
            with lock:
                hashed.append(key)
                active += 1
                peak = max(peak, active)
            try:
                wave.wait()
                return sha256(bucket, key)
            finally:
                with lock:
                    active -= 1

        with patch.object(self.run, "guard"), patch.object(self.s3, "sha256", checksum):
            with ExitStack() as readers:
                self.run.readback(self.s3, readers)
        self.assertEqual(peak, 4)
        self.assertCountEqual(hashed, self.keys)
        self.assertEqual(self.run.receipt["sha256"], {"matched": 8, "expected": 8})
        results = [result for job in self.run.receipt["jobs"].values() for result in job["readback"]]
        self.assertEqual([result["key"] for result in results], self.keys)
        self.assertTrue(all(result["ok"] for result in results))

    def test_reports_missing_and_unexpected_objects_before_streaming(self):
        self.s3.objects.pop((self.bucket, "second/b.bin"))
        self.s3.objects[self.bucket, "second/stray.bin"] = b"unexpected"
        with patch.object(self.run, "guard"), patch.object(self.s3, "sha256") as checksum:
            with self.assertRaisesRegex(proof.ProofFailure, r"missing \['second/b.bin'\], unexpected \['second/stray.bin'\]"):
                with ExitStack() as readers:
                    self.run.readback(self.s3, readers)
        checksum.assert_not_called()


class RunTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))

    def run_proof(self, world, cases=("zip",)):
        with tempfile.TemporaryDirectory() as tmp:
            operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}
            original, origin.Lease = origin.Lease, FakeLease
            try:
                run = proof.Run(world, world, world.plan, operator, "a" * 40, list(cases), Path(tmp) / "run")
                receipt = run.execute()
                receipt["state"] = run.state
                return receipt
            finally:
                origin.Lease = original

    def test_pass_path_reads_back_and_restores_everything(self):
        world = FakeWorld(deployment.load("staging"))
        baseline = world.settings()[0]
        before = FakeLease.retired
        receipt = self.run_proof(world)
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assertEqual([s["step"] for s in receipt["steps"]],
                         ["lock", "preflight", "fixtures", "publish", "configure", "submit", "terminal", "readback",
                          "remove", "cleanup_audit", "restore"])
        self.assertEqual(receipt["sha256"], {"matched": 2, "expected": 2})
        for entry in receipt["jobs"].values():
            self.assertEqual(entry["stage_receipt"]["stages"]["verify"], {"wall_ms": 5})
        self.assertEqual(world.settings()[0], baseline)
        self.assertEqual(world.s3.objects, {})
        self.assertEqual(FakeLease.retired, before + 1)
        self.assertEqual(world.paused, 0)
        self.assertTrue(receipt["settings_identical"])

    def test_run_lock_is_held_through_the_final_journal_write(self):
        finish, held = proof.Run.finish, []

        def probed_finish(run, failure, journal=True):
            with open(run.operator["targets"]["staging"]["lock"], "a") as probe:
                try:
                    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    held.append(False)
                except BlockingIOError:
                    held.append(True)
            return finish(run, failure, journal)
        with patch.object(proof.Run, "finish", probed_finish):
            self.assertTrue(self.run_proof(FakeWorld(deployment.load("staging")))["ok"])
        self.assertEqual(held, [True])

    def test_socks5_transport_points_the_fixture_provider_at_the_relay(self):
        world = FakeWorld(deployment.load("staging"))
        seen = []
        original = world.save_settings

        def save(edit):
            original(edit)
            seen.extend(s for s in world.config["servers"] if s["host"] == "fixture-1.example")
        world.save_settings = save
        with tempfile.TemporaryDirectory() as tmp:
            operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}
            original_lease, origin.Lease = origin.Lease, FakeLease
            try:
                receipt = proof.Run(world, world, world.plan, operator, "a" * 40, ["zip"], Path(tmp) / "run",
                                    transport="socks5").execute()
            finally:
                origin.Lease = original_lease
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assertEqual(receipt["transport"], "socks5")
        self.assertEqual(seen[0]["transport"], {"mode": "socks5", "proxy": {
            "host": "fixture-1.example", "port": 1566, "login": {"username": "relay", "password": "rp"}}})

    def test_mismatch_fails_readback_and_still_cleans_up(self):
        world = FakeWorld(deployment.load("staging"), corrupt=True)
        baseline = world.settings()[0]
        receipt = self.run_proof(world)
        self.assertFalse(receipt["ok"])
        self.assertEqual(receipt["failure"]["step"], "readback")
        self.assertEqual(world.settings()[0], baseline)
        self.assertEqual(world.s3.objects, {})
        self.assertEqual(receipt["cleanup_errors"], [])

    def test_signals_during_reader_shutdown_preserve_cleanup(self):
        world = FakeWorld(deployment.load("staging"), corrupt=True)
        shutdown = proof.ThreadPoolExecutor.shutdown

        def noisy_shutdown(executor, **kwargs):
            signal.raise_signal(signal.SIGHUP)
            signal.raise_signal(signal.SIGINT)
            shutdown(executor, **kwargs)

        with patch.object(proof.ThreadPoolExecutor, "shutdown", noisy_shutdown):
            receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "readback")
        self.assertIn("SHA-256 mismatch", receipt["failure"]["reason"])
        self.assertEqual(receipt["cleanup_errors"], [])
        self.assertEqual(world.s3.objects, {})

    def test_journal_leftover_fails_cleanup_audit(self):
        receipt = self.run_proof(FakeWorld(deployment.load("staging"), leave_staging=True))
        self.assertFalse(receipt["ok"])
        self.assertEqual(receipt["failure"]["step"], "cleanup_audit")
        self.assertEqual(triage.classify(receipt["failure"])["class"], "regression")

    def test_unexpected_published_file_fails_readback(self):
        world = FakeWorld(deployment.load("staging"), extra_file=True)
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "readback")
        self.assertIn("unexpected", receipt["failure"]["reason"])
        self.assertEqual(world.s3.objects, {})

    def test_lost_submit_response_is_found_by_tag_and_cleaned(self):
        world = FakeWorld(deployment.load("staging"), crash_after_submit=True)
        baseline = world.settings()[0]
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "submit")
        self.assertEqual(len(receipt["state"]["jobs"]), 1)
        self.assertTrue(all(job["history_removed"] for job in world.jobs.values()))
        self.assertEqual(world.settings()[0], baseline)
        self.assertEqual(world.paused, 0)

    def test_recover_restores_owned_settings_from_the_journal(self):
        world = FakeWorld(deployment.load("staging"))
        baseline = world.settings()[0]
        with tempfile.TemporaryDirectory() as tmp:
            operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}
            original, origin.Lease = origin.Lease, FakeLease
            try:
                crashed = proof.Run(world, world, world.plan, operator, "a" * 40, ["zip"], Path(tmp) / "run")
                crashed.preflight()
                crashed.hold_queue()
                crashed.configure(FakeLease(None, None, None).open({}, 1))
                world.config["servers"].append({"host": "new", "port": 563, "enabled": True})
                state = __import__("json").loads((Path(tmp) / "run" / "state.json").read_text())
                world.r2_grant = lambda buckets, label, seconds: __import__("contextlib").nullcontext(world.s3)
                receipt = proof.Run(world, world, world.plan, operator, "a" * 40, [], Path(tmp) / "run",
                                    state=state).recover()
            finally:
                origin.Lease = original
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assertEqual(world.paused, 0)
        self.assertEqual([s["host"] for s in world.config["servers"]], ["real", "new"])
        self.assertEqual({k: v for k, v in world.config.items() if k != "servers"},
                         {k: v for k, v in baseline.items() if k != "servers"})


class RecoveryJournalTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))

    def crashed_run(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        operator = {"targets": {"staging": {"lock": str(root / "lock")}}, "origin": {}, "cloudflare": {}}
        world = FakeWorld(deployment.load("staging"))
        run = proof.Run(world, world, world.plan, operator, "a" * 40, ["zip"], root / "proof")
        run.preflight()
        run.hold_queue()
        run.configure(FakeLease(None, None, None).open({}, 1))
        job = world.submit(f"{run.tag}-zip.nzb", b"", priority=proof.FORCE)
        run.state.pop("prefixes")
        run.journal(jobs={"zip": job})
        world.calls.clear()
        world.r2_grant = Mock(wraps=world.r2_grant)
        return run, world

    def recover(self, entry, crashed, world):
        if entry == "locked":
            run = proof.Run(world, world, world.plan, crashed.operator, crashed.sha, [], crashed.directory)
            receipt = run.recover()
            self.assertTrue(receipt["ok"], receipt.get("failure"))
            return receipt
        output = io.StringIO()
        with (patch.object(deployment, "operator", return_value=crashed.operator),
              patch.object(prodproof.cloud_api, "Cloudflare", return_value=world),
              patch.object(prodproof.target_api, "Target", return_value=world), redirect_stdout(output)):
            status = prodproof.main(["recover", str(crashed.directory.parent)])
        return status, output.getvalue()

    def test_cli_recover_deletes_history_index_when_r2_grant_fails(self):
        run, world = self.crashed_run()
        job = run.jobs["zip"]
        bucket, key = world.plan.completed_bucket, f"_indexes/{job}.nzb"
        self.assertIn((bucket, key), world.s3.objects)
        grant = MagicMock()
        grant.__enter__.side_effect = RuntimeError("HTTP 429")
        world.r2_grant.return_value = grant
        lease = Mock(state={}, retire=Mock(return_value=[]))

        with (patch.object(origin, "Lease", return_value=lease),
              patch.object(world, "delete_object", wraps=world.delete_object) as delete,
              patch.object(proof.Run, "leftovers", autospec=True) as audit):
            status, output = self.recover("cli", run, world)

        delete.assert_called_once_with(bucket, key)
        self.assertNotIn((bucket, key), world.s3.objects)
        grant.__enter__.assert_called_once()
        audit.assert_not_called()
        self.assertEqual(status, 1, output)
        self.assertIn("cleanup=unverified", output)
        receipt = json.loads((run.directory / "recovery.json").read_text())
        self.assertEqual(receipt["failure"]["step"], "restore")
        self.assertIn("R2 access: RuntimeError: HTTP 429", receipt["proof"]["cleanup_errors"])

    def test_large_recovery_audits_every_key_before_expiry(self):
        members = {f"{i}.bin": b"x" for i in range(4000)}
        with patch.object(fixtures, "_members", return_value=members):
            run, world = self.crashed_run()
        keys = [key for _, key in world.s3.objects if not key.startswith("_")]
        world.journaled[run.jobs["zip"]] = keys
        checked = []

        def uploads(bucket, prefix):
            # Two sequential 250 ms listings per scope.
            if len(checked) * 0.5 >= world.r2_grant.call_args.args[2]:
                raise cloud.HttpError("GET", "uploads", 403)
            checked.append(prefix)
            return []

        world.s3.uploads = uploads
        with patch.object(origin, "Lease", return_value=Mock(state={}, retire=list)):
            status, output = self.recover("cli", run, world)
        self.assertEqual(status, 0, output)
        self.assertTrue(set(keys).issubset(checked))
        self.assertEqual(world.s3.objects, {})

    def test_recovers_legacy_journal_twice(self):
        for entry in ("cli", "locked"):
            with self.subTest(entry=entry):
                run, world = self.crashed_run()
                lease = Mock(state={})
                lease.retire.return_value = []
                with patch.object(origin, "Lease", return_value=lease):
                    for _ in range(2):
                        result = self.recover(entry, run, world)
                        if entry == "cli":
                            status, output = result
                            self.assertEqual(status, 0, output)
                            result = json.loads((run.directory / "recovery.json").read_text())["proof"]
                        self.assertEqual(result["jobs"]["zip"]["cleanup"], {})
                        self.assertEqual(world.s3.objects, {})
                        self.assertEqual(world.settings()[0], run.baseline)
                        self.assertEqual(world.paused, 0)
                        self.assertTrue(world.jobs[run.jobs["zip"]]["history_removed"])
                self.assertEqual(world.calls.count(("settings", ["real"])), 1)
                self.assertEqual(world.calls.count(("release-proof-pause", None)), 1)
                self.assertEqual(world.calls.count(("history", "delete")), 1)
                self.assertEqual(world.calls.count(("revoke", f"proof {run.tag}")), 2)
                self.assertEqual(world.r2_grant.call_count, 2)
                self.assertEqual(lease.retire.call_count, 2)

    def assert_recovery_rejected(self, entry, run, world):
        settings, paused = world.settings()[0], world.paused
        jobs = {job: row.copy() for job, row in world.jobs.items()}
        objects = world.s3.objects.copy()
        with patch.object(origin, "Lease") as lease:
            if entry == "cli":
                status, output = self.recover(entry, run, world)
                self.assertEqual(status, 2, output)
                self.assertIn("FAIL prodproof recover config", output)
            else:
                with self.assertRaises(OSError):
                    self.recover(entry, run, world)
            lease.assert_not_called()
        world.r2_grant.assert_not_called()
        self.assertEqual(world.calls, [])
        self.assertEqual(world.settings()[0], settings)
        self.assertEqual(world.paused, paused)
        self.assertEqual(world.jobs, jobs)
        self.assertEqual(world.s3.objects, objects)
        self.assertFalse((run.directory / "recovery.json").exists())
        self.assertFalse((run.directory / "receipt.json").exists())

    def test_rejects_bad_file_types_and_permissions(self):
        for entry in ("cli", "locked"):
            for kind in ("symlink", "dangling symlink", "directory", "fifo", "file mode", "directory mode",
                         "directory symlink"):
                with self.subTest(entry=entry, kind=kind):
                    run, world = self.crashed_run()
                    journal = run.directory / "state.json"
                    if kind in ("symlink", "dangling symlink"):
                        original = journal.with_name("original.json")
                        journal.rename(original)
                        journal.symlink_to(original if kind == "symlink" else journal.with_name("missing.json"))
                    elif kind == "directory":
                        journal.unlink()
                        journal.mkdir()
                    elif kind == "fifo":
                        journal.unlink()
                        os.mkfifo(journal, 0o600)
                    elif kind == "file mode":
                        journal.chmod(0o644)
                    elif kind == "directory mode":
                        run.directory.chmod(0o770)
                    else:
                        original = run.directory.with_name("original")
                        run.directory.rename(original)
                        run.directory.symlink_to(original, target_is_directory=True)
                    self.assert_recovery_rejected(entry, run, world)

    def test_rejects_wrong_owner_on_file_and_directory(self):
        for entry in ("cli", "locked"):
            for name in (".", "state.json"):
                with self.subTest(entry=entry, name=name):
                    run, world = self.crashed_run()
                    expected = (run.directory / name).stat()
                    fstat = os.fstat

                    def wrong_owner(fd):
                        info = fstat(fd)
                        if os.path.samestat(info, expected):
                            return SimpleNamespace(st_uid=os.getuid() + 1, st_mode=info.st_mode)
                        return info

                    with patch.object(os, "fstat", side_effect=wrong_owner):
                        self.assert_recovery_rejected(entry, run, world)

    def test_cli_rechecks_journal_after_locking(self):
        run, world = self.crashed_run()
        lock = proof.Run.lock

        def lock_then_change_mode(recovery, stack):
            lock(recovery, stack)
            (run.directory / "state.json").chmod(0o644)

        lease = Mock(state={})
        with patch.object(proof.Run, "lock", lock_then_change_mode), patch.object(origin, "Lease", return_value=lease):
            status, output = self.recover("cli", run, world)
        self.assertEqual(status, 2, output)
        lease.retire.assert_not_called()
        world.r2_grant.assert_not_called()
        self.assertEqual(world.calls, [])

    def test_cli_recover_with_an_untrusted_lease_still_restores_the_target(self):
        run, world = self.crashed_run()
        with patch.object(origin, "Lease", side_effect=PermissionError("not private")):
            status, output = self.recover("cli", run, world)
        self.assertEqual(status, 1, output)
        self.assertIn("origin lease: PermissionError", output)
        self.assertEqual(world.paused, 0)
        self.assertEqual(world.settings()[0], run.baseline)

    def test_cli_recovers_origin_when_journal_is_absent(self):
        run, world = self.crashed_run()
        (run.directory / "state.json").unlink()
        lease = Mock()
        lease.retire.return_value = []
        with patch.object(origin, "Lease", return_value=lease):
            status, output = self.recover("cli", run, world)
        self.assertEqual(status, 0, output)
        self.assertIn("PASS prodproof recover origin", output)
        lease.retire.assert_called_once_with()
        world.r2_grant.assert_not_called()
        self.assertEqual(world.calls, [])


class SafetyTest(unittest.TestCase):
    def test_redaction(self):
        deployment.register_secret("s3cr3t-value")
        deployment.register_secret("s3cr3t")
        self.assertEqual(deployment.redact("header s3cr3t-value leaked"), "header *** leaked")

    def test_only_idempotent_requests_are_retried(self):
        url = "https://api.example/x"
        for method, attempts in (("POST", 1), ("GET", 2)):
            lost = urllib.error.HTTPError(url, 502, "Bad Gateway", {}, None)
            with (self.subTest(method=method), patch.object(cloud.time, "sleep"),
                  patch.object(cloud._OPENER, "open", side_effect=[lost, MagicMock(status=200)]) as opened):
                with suppress(cloud.HttpError):
                    cloud.request(url, method)
                self.assertEqual(opened.call_count, attempts)
        cf = cloud.Cloudflare.__new__(cloud.Cloudflare)
        with patch.object(cloud.Cloudflare, "call", return_value=[]) as call:
            cf.sql("db", "UPDATE jobs SET quota_epoch = -1")
            cf.sql("db", "SELECT 1")
        self.assertEqual([c.kwargs["retry"] for c in call.call_args_list], [False, True])

    def test_r2_grant_is_revoked_after_a_lost_create_and_verified_gone(self):
        cf = cloud.Cloudflare.__new__(cloud.Cloudflare)
        cf.account, cf.call, cf.revoke_tokens = "acct", Mock(side_effect=ConnectionError("lost")), Mock()
        with self.assertRaises(ConnectionError), cf.r2_grant(["b"], "x", 60):
            pass
        cf.revoke_tokens.assert_called_once_with("x")
        cf = cloud.Cloudflare.__new__(cloud.Cloudflare)
        cf.call, cf.tokens = Mock(), Mock(return_value=[{"id": "t", "name": "x"}])
        with self.assertRaises(RuntimeError):
            cf.revoke_tokens("x")

    def test_a_timed_pause_does_not_hold_the_queue(self):
        run = proof.Run.__new__(proof.Run)
        run.queue_control = lambda: {"paused": 1, "pause_until": 1}
        self.assertFalse(run.held())

    def test_http_and_redirects_are_refused(self):
        with self.assertRaises(ValueError):
            cloud.request("http://example.invalid/")
        self.assertIsNone(cloud._NoRedirect().redirect_request(None, None, 302, "", {}, "https://x"))

    def test_repeated_cursor_stops_listing(self):
        seen = set()
        cloud.S3._advance(seen, "a")
        with self.assertRaises(RuntimeError):
            cloud.S3._advance(seen, "a")
        with self.assertRaises(RuntimeError):
            cloud.S3._advance(seen, None)

    def test_output_root_must_be_job_specific(self):
        run = proof.Run.__new__(proof.Run)
        run.state = {"completed_path": "/complete"}
        job = "job-" + "a" * 22
        self.assertEqual(run.output_root(job, f"/complete/default/x-{job}"), f"default/x-{job}/")
        self.assertEqual(run.output_root(job, f"/complete/default/x-{job}-2"), f"default/x-{job}-2/")
        self.assertIsNone(run.output_root(job, "/complete/default"))
        self.assertIsNone(run.output_root(job, f"/elsewhere/default/x-{job}"))

    def test_unaudited_cleanup_is_not_clean(self):
        receipt = {"ok": False, "command": "run", "target": "staging",
                   "proof": {"jobs": {"zip": {}}, "cleanup_errors": []}}
        self.assertIn("cleanup=unverified", prodproof.verdict(receipt))


class RoundTwoTest(RunTest):
    def test_queue_stays_paused_when_settings_cannot_be_restored(self):
        world = FakeWorld(deployment.load("staging"), corrupt=True)
        world.restore_conflict = True
        receipt = self.run_proof(world)
        self.assertFalse(receipt["ok"])
        self.assertEqual(world.paused, 1)
        self.assertTrue(receipt["state"]["settings_applied"])
        self.assertTrue(any("queue left paused" in e for e in receipt["cleanup_errors"]))

    def test_provider_added_before_configure_is_restored_enabled(self):
        world = FakeWorld(deployment.load("staging"))
        original = proof.Run.prepare

        def prepare(run):
            original(run)
            world.config["servers"].append({"host": "added", "port": 119, "enabled": True})
        proof.Run.prepare = prepare
        try:
            receipt = self.run_proof(world)
        finally:
            proof.Run.prepare = original
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assertEqual({s["host"]: s["enabled"] for s in world.config["servers"]}, {"real": True, "added": True})

    def test_foreign_dispatch_after_settle_fails_the_proof(self):
        world = FakeWorld(deployment.load("staging"))
        world.on_readback = lambda: world.foreign.append("job-" + "f" * 22)
        receipt = self.run_proof(world)
        self.assertFalse(receipt["ok"])
        self.assertIn("other jobs started", receipt["failure"]["reason"])

    def test_dispatch_resumed_after_settle_fails_the_proof(self):
        world = FakeWorld(deployment.load("staging"))
        world.on_readback = lambda: setattr(world, "paused", 0)
        receipt = self.run_proof(world)
        self.assertFalse(receipt["ok"])
        self.assertIn("ordinary dispatch resumed", receipt["failure"]["reason"])

    def test_files_are_kept_when_journaled_keys_leave_the_job_root(self):
        world = FakeWorld(deployment.load("staging"))
        world.journaled["job-" + "0" * 22] = ["default/unrelated.bin"]
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "remove")
        self.assertIn(("del_files", 0), world.calls)
        self.assertNotIn(("del_files", 1), world.calls)

    def test_proof_jobs_leave_quota_accounting(self):
        world = FakeWorld(deployment.load("staging"))
        self.assertTrue(self.run_proof(world)["ok"])
        self.assertEqual([job["quota_epoch"] for job in world.jobs.values()], [-1])

    def test_recover_refuses_a_different_deployment(self):
        world = FakeWorld(deployment.load("staging"))
        with tempfile.TemporaryDirectory() as tmp:
            operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}
            run = proof.Run(world, world, world.plan, operator, "a" * 40, [], Path(tmp) / "run")
            run.journal(host="other.example", settings_applied=True, fixture_provider="f:1",
                        baseline=proof.owned(world.config))
            world.config["servers"][0]["enabled"] = False
            receipt = proof.Run(world, world, world.plan, operator, "a" * 40, [], Path(tmp) / "run").recover()
            state = __import__("json").loads((Path(tmp) / "run" / "state.json").read_text())
        self.assertFalse(receipt["ok"])
        self.assertFalse(world.config["servers"][0]["enabled"])
        self.assertNotIn("finished", state)

    def test_recover_with_an_untrusted_lease_still_restores_the_target(self):
        world = FakeWorld(deployment.load("staging"))

        class Refused(FakeLease):
            def __init__(self, *args):
                raise PermissionError("lease.json must be owned by uid 1000 and private")

        with tempfile.TemporaryDirectory() as tmp:
            operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}
            original, origin.Lease = origin.Lease, FakeLease
            try:
                crashed = proof.Run(world, world, world.plan, operator, "a" * 40, ["zip"], Path(tmp) / "run")
                crashed.preflight()
                crashed.hold_queue()
                crashed.configure(FakeLease(None, None, None).open({}, 1))
                origin.Lease = Refused
                receipt = proof.Run(world, world, world.plan, operator, "a" * 40, [], Path(tmp) / "run").recover()
            finally:
                origin.Lease = original
        self.assertFalse(receipt["ok"])
        self.assertEqual(world.paused, 0)
        self.assertEqual([s["host"] for s in world.config["servers"]], ["real"])
        self.assertTrue(any(e.startswith("origin lease: PermissionError") for e in receipt["cleanup_errors"]))

    def test_recover_without_r2_still_restores_and_reports_unverified(self):
        world = FakeWorld(deployment.load("staging"))
        with tempfile.TemporaryDirectory() as tmp:
            operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}
            original, origin.Lease = origin.Lease, FakeLease
            try:
                crashed = proof.Run(world, world, world.plan, operator, "a" * 40, ["zip"], Path(tmp) / "run")
                crashed.preflight()
                crashed.hold_queue()
                crashed.configure(FakeLease(None, None, None).open({}, 1))
                job = world.submit(f"{crashed.tag}-zip.nzb", b"", priority=proof.FORCE)
                crashed.journal(jobs={"zip": job})

                def refused(buckets, label, seconds):
                    raise RuntimeError("HTTP 429")
                world.r2_grant = refused
                receipt = proof.Run(world, world, world.plan, operator, "a" * 40, [], Path(tmp) / "run").recover()
            finally:
                origin.Lease = original
        self.assertNotIn((world.plan.completed_bucket, f"_indexes/{job}.nzb"), world.s3.objects)
        self.assertFalse(receipt["ok"])
        self.assertEqual(world.paused, 0)
        self.assertEqual([s["host"] for s in world.config["servers"]], ["real"])
        self.assertTrue(any("unverified" in e for e in receipt["cleanup_errors"]))
        self.assertIn("cleanup=unverified", prodproof.verdict(
            {"ok": False, "command": "recover", "target": "staging", "proof": receipt}))

    def test_duplicate_manifest_paths_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            case = Path(tmp) / "custom"
            fixtures.build("zip", case)
            manifest = __import__("json").loads((case / "expected.json").read_text())
            manifest["members"].append(dict(manifest["members"][0], sha256="0" * 64))
            (case / "expected.json").write_text(__import__("json").dumps(manifest))
            receipt = self.run_proof(FakeWorld(deployment.load("staging")), cases=(str(case),))
        self.assertEqual(receipt["failure"]["step"], "fixtures")

    def test_recover_leaves_a_finishing_job_alone_and_accepts_deleted_jobs(self):
        world = FakeWorld(deployment.load("staging"))
        with tempfile.TemporaryDirectory() as tmp:
            operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}
            original, origin.Lease = origin.Lease, FakeLease
            try:
                crashed = proof.Run(world, world, world.plan, operator, "a" * 40, ["zip"], Path(tmp) / "run")
                crashed.preflight()
                crashed.hold_queue()
                crashed.configure(FakeLease(None, None, None).open({}, 1))
                job = world.submit(f"{crashed.tag}-zip.nzb", b"", priority=proof.FORCE)
                crashed.journal(jobs={"zip": job})
                world.jobs[job].update(state="deleted", output=None, cleanup=1)
                for key in list(world.s3.objects):
                    if job in key[1] and not key[1].startswith("_indexes/"):
                        world.s3.objects.pop(key)
                world.r2_grant = lambda buckets, label, seconds: __import__("contextlib").nullcontext(world.s3)
                with patch.object(proof.time, "sleep", lambda _: world.jobs[job].update(cleanup=0)):
                    receipt = proof.Run(world, world, world.plan, operator, "a" * 40, [], Path(tmp) / "run").recover()
            finally:
                origin.Lease = original
        self.assertTrue(receipt["ok"], receipt.get("failure"))
        self.assertNotIn(("queue", "delete"), world.calls)
        self.assertNotIn(("history", "delete"), world.calls)

    def test_tag_folder_scan_finds_output_without_a_journaled_prefix(self):
        world = FakeWorld(deployment.load("staging"))
        run = proof.Run(world, world, world.plan, {"targets": {}, "origin": {}}, "a" * 40, [], "/nonexistent")
        job = "job-" + "1" * 22
        world.jobs[job] = {"name": f"{run.tag}-zip.nzb", "state": "deleted", "finished": 1, "running": 0,
                           "cleanup": 0, "hidden": 1, "history_removed": 0, "output": None,
                           "remove_output_after": None, "snapshot_cleared": 1}
        world.s3.objects[(world.plan.completed_bucket, f"movies/{run.tag}-zip-{job}-2/x.bin")] = b"x"
        found = run.leftovers(world.s3, "zip", job, None)
        self.assertEqual(list(found), [f"{world.plan.completed_bucket}/movies/{run.tag}-zip-{job}"])


class RoundThreeTest(RunTest):
    def test_rejected_configure_write_leaves_operator_edit_alone(self):
        world = FakeWorld(deployment.load("staging"))
        world.configure_fault = "rejected"
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "configure")
        self.assertFalse(world.config["servers"][0]["enabled"])
        self.assertFalse(receipt["state"].get("settings_applied"))
        self.assertEqual(world.paused, 0)

    def test_lost_configure_response_is_confirmed_and_restored(self):
        world = FakeWorld(deployment.load("staging"))
        world.configure_fault = "lost"
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "configure")
        self.assertEqual([(s["host"], s["enabled"]) for s in world.config["servers"]], [("real", True)])
        self.assertEqual(world.paused, 0)

    def test_lost_configure_response_and_failed_confirmation_keep_the_queue_paused(self):
        world = FakeWorld(deployment.load("staging"))
        world.configure_fault = "lost"
        original = world.save_settings

        def save(edit):
            try:
                original(edit)
            except ConnectionError:
                world.outage = "read"
                raise
        world.save_settings = save
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "configure")
        self.assertTrue(any(s["host"].startswith("fixture") for s in world.config["servers"]))
        self.assertEqual(world.paused, 1)
        self.assertNotIn(("release-proof-pause", None), world.calls)
        self.assertTrue(any("queue left paused" in e for e in receipt["cleanup_errors"]))

    def test_recover_resumes_only_after_readback_proves_restoration(self):
        for fault in ("lost", None):
            for outage in ("read", "write", "readback"):
                with self.subTest(fault=fault, outage=outage), tempfile.TemporaryDirectory() as tmp, \
                        patch.object(origin, "Lease", FakeLease):
                    world = FakeWorld(deployment.load("staging"))
                    baseline = world.settings()[0]
                    operator = {"targets": {"staging": {"lock": str(Path(tmp) / "lock")}}, "origin": {}}

                    def new_run(world=world, operator=operator, tmp=tmp):
                        return proof.Run(world, world, world.plan, operator, "a" * 40, [], Path(tmp) / "run")
                    crashed = new_run()
                    crashed.preflight()
                    crashed.hold_queue()
                    world.configure_fault = fault
                    with suppress(ConnectionError):
                        crashed.configure(FakeLease(None, None, None).open({}, 1))
                    self.assertEqual(crashed.state["settings_intent"], fault == "lost")

                    for _ in range(2):
                        world.outage = outage
                        receipt = new_run().recover()
                        self.assertFalse(receipt["ok"])
                        self.assertEqual(world.paused, 1)
                        self.assertNotIn(("release-proof-pause", None), world.calls)

                    world.outage = None
                    receipt = new_run().recover()
                    self.assertTrue(receipt["ok"], receipt.get("failure"))
                    self.assertEqual(world.settings()[0], baseline)
                    self.assertEqual(world.paused, 0)
                    self.assertEqual(world.calls.count(("release-proof-pause", None)), 1)

    def test_a_configure_write_still_in_flight_cannot_land_after_the_queue_resumes(self):
        world = FakeWorld(deployment.load("staging"))
        world.configure_fault = "in flight"
        baseline = world.settings()[0]
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "configure")
        self.assertEqual(world.paused, 0)
        world.land_in_flight()
        self.assertEqual(world.settings()[0], baseline)

    def test_safety_is_rechecked_on_the_revision_being_edited(self):
        for setting, reason in (({"history_max_entries": 10}, "history retention"),
                                ({"monthly_quota_bytes": 1}, "transfer quota")):
            with self.subTest(reason=reason):
                world = FakeWorld(deployment.load("staging"))
                world.before_configure = lambda config, setting=setting: config.update(setting)
                receipt = self.run_proof(world)
                self.assertEqual(receipt["failure"]["step"], "configure")
                self.assertIn(reason, receipt["failure"]["reason"])
                self.assertFalse(any(s["host"].startswith("fixture") for s in world.config["servers"]))

    def test_preflight_names_the_proof_that_still_owns_a_pause(self):
        world = FakeWorld(deployment.load("staging"))
        world.paused = 1
        world.pause_owner = "previous-proof"
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "preflight")
        self.assertIn("previous-proof", receipt["failure"]["reason"])
        self.assertIn("run recover", receipt["failure"]["reason"])
        self.assertEqual(world.pause_owner, "previous-proof")
        self.assertEqual(world.paused, 1)

    def test_rebound_database_is_refused(self):
        world = FakeWorld(deployment.load("staging"))
        world.bound = {"DB": "restored-db", "STAGING": world.plan.staging_bucket,
                       "COMPLETED": world.plan.completed_bucket}
        receipt = self.run_proof(world)
        self.assertEqual(receipt["failure"]["step"], "preflight")
        self.assertIn("different database", receipt["failure"]["reason"])

    def test_audit_scans_recorded_output_prefix_and_observed_keys(self):
        world = FakeWorld(deployment.load("staging"))
        run = proof.Run(world, world, world.plan, {"targets": {}, "origin": {}}, "a" * 40, [], "/nonexistent")
        job = "job-" + "2" * 22
        world.jobs[job] = {"name": f"{run.tag}-zip.nzb", "state": "completed", "finished": 1, "running": 0,
                           "cleanup": 0, "hidden": 1, "history_removed": 1, "output": None,
                           "remove_output_after": None, "snapshot_cleared": 1}
        world.output_prefixes[job] = f"tv/show/{run.tag}-zip-{job}"
        world.s3.objects[(world.plan.completed_bucket, f"tv/show/{run.tag}-zip-{job}/x.bin")] = b"x"
        world.s3.objects[(world.plan.completed_bucket, "default/stray.bin")] = b"y"
        run.state["observed_keys"] = {job: ["default/stray.bin"]}
        found = run.leftovers(world.s3, "zip", job, None)
        bucket = world.plan.completed_bucket
        self.assertEqual(set(found), {f"{bucket}/tv/show/{run.tag}-zip-{job}/", f"{bucket}/default/stray.bin"})

    def test_busy_lock_writes_no_journal(self):
        world = FakeWorld(deployment.load("staging"))
        with tempfile.TemporaryDirectory() as tmp:
            lock = Path(tmp) / "lock"
            operator = {"targets": {"staging": {"lock": str(lock)}}, "origin": {}}
            import fcntl
            with open(lock, "a") as holder:
                fcntl.flock(holder, fcntl.LOCK_EX)
                receipt = proof.Run(world, world, world.plan, operator, "a" * 40, ["zip"],
                                    Path(tmp) / "run").execute()
            self.assertEqual(receipt["failure"]["step"], "lock")
            self.assertFalse((Path(tmp) / "run" / "state.json").exists())


class SingleJournalWriteFailureTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))

    def _fail_write_at(self, index):
        real_replace = Path.replace
        seen = [0]

        def replace(path_self, dest):
            if dest.name == "state.json":
                current = seen[0]
                seen[0] += 1
                if current == index:
                    raise OSError("disk full")
            return real_replace(path_self, dest)

        return patch.object(Path, "replace", replace)

    def _count_writes(self, action):
        real_replace = Path.replace
        count = [0]

        def spy(path_self, dest):
            if dest.name == "state.json":
                count[0] += 1
            return real_replace(path_self, dest)

        with patch.object(Path, "replace", spy):
            action()
        return count[0]

    def test_single_failed_journal_write_preserves_operator_disabled_server_on_rejected_configure(self):
        def run_once():
            world = FakeWorld(deployment.load("staging"))
            world.configure_fault = "rejected"
            runner = RunTest()
            try:
                try:
                    runner.run_proof(world)
                except OSError:
                    pass
                return world
            finally:
                runner.doCleanups()

        with patch.object(proof.time, "sleep"):
            writes = self._count_writes(run_once)
            self.assertGreater(writes, 0)
            saw_rejection = False
            for idx in range(writes):
                with self.subTest(journal_write=idx):
                    with self._fail_write_at(idx):
                        world = run_once()
                    self.assertEqual([c for c in world.calls if c[0] == "settings"], [])
                    # Only the rejected fixture PUT consumes the fault and applies the operator edit.
                    if world.configure_fault is None:
                        saw_rejection = True
                        self.assertFalse(world.config["servers"][0]["enabled"])
            self.assertTrue(saw_rejection)

    def test_single_failed_journal_write_never_lifts_operator_pause(self):
        def run_op_paused():
            world = FakeWorld(deployment.load("staging"))
            world.mode("pause", "POST")
            runner = RunTest()
            try:
                try:
                    runner.run_proof(world)
                except OSError:
                    pass
                return world.paused, world.calls.count(("release-proof-pause", None))
            finally:
                runner.doCleanups()

        with patch.object(proof.time, "sleep"):
            writes = self._count_writes(run_op_paused)
            self.assertGreater(writes, 0)
            for idx in range(writes):
                with self.subTest(phase="operator_paused_run", journal_write=idx):
                    with self._fail_write_at(idx):
                        paused, resumes = run_op_paused()
                    self.assertEqual(paused, 1)
                    self.assertEqual(resumes, 0)

        def run_recover_once(fail_idx=None):
            helper = RecoveryJournalTest()
            crashed, world = helper.crashed_run()
            FakeLease.state = {}
            try:
                with patch.object(origin, "Lease", FakeLease):
                    cm = self._fail_write_at(fail_idx) if fail_idx is not None else __import__("contextlib").nullcontext()
                    with cm:
                        try:
                            helper.recover("cli", crashed, world)
                        except OSError:
                            pass
                    resumed_on_first = world.calls.count(("release-proof-pause", None))
                    world.mode("pause", "POST")
                    rc2, _ = helper.recover("cli", crashed, world)
                    return resumed_on_first, rc2, world.paused, world.calls.count(("release-proof-pause", None))
            finally:
                helper.doCleanups()

        with patch.object(proof.time, "sleep"):
            real_replace = Path.replace
            helper = RecoveryJournalTest()
            crashed, world = helper.crashed_run()
            FakeLease.state = {}
            writes = [0]

            def count_recover(path_self, dest):
                if dest.name == "state.json":
                    writes[0] += 1
                return real_replace(path_self, dest)

            try:
                with patch.object(origin, "Lease", FakeLease), patch.object(Path, "replace", count_recover):
                    helper.recover("cli", crashed, world)
            finally:
                helper.doCleanups()

            self.assertGreater(writes[0], 0)
            for idx in range(writes[0]):
                with self.subTest(phase="recover_then_operator_pause", journal_write=idx):
                    resumed_on_first, rc2, paused, total_resumes = run_recover_once(idx)
                    self.assertEqual(rc2, 0)
                    self.assertLessEqual(total_resumes, 1)
                    if resumed_on_first:
                        self.assertEqual(paused, 1)

    def test_single_failed_journal_write_still_cleans_discovered_job_after_lost_submit(self):
        real_replace = Path.replace
        failed_on_jobs = [False]

        def fail_jobs_write(path_self, dest):
            if (
                not failed_on_jobs[0]
                and dest.name == "state.json"
                and json.loads(path_self.read_text()).get("jobs")
            ):
                failed_on_jobs[0] = True
                raise OSError("disk full")
            return real_replace(path_self, dest)

        world = FakeWorld(deployment.load("staging"), crash_after_submit=True)
        runner = RunTest()
        try:
            with patch.object(proof.time, "sleep"), patch.object(Path, "replace", fail_jobs_write):
                receipt = runner.run_proof(world)
            self.assertTrue(failed_on_jobs[0])
            self.assertEqual(len(receipt["jobs"]), 1)
            self.assertEqual([job["history_removed"] for job in world.jobs.values()], [1])
            self.assertEqual(len(world.s3.objects), 0)
            self.assertEqual(world.paused, 0)
        finally:
            runner.doCleanups()
