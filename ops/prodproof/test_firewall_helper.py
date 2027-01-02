from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import fcntl
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

import firewall_helper as helper
import origin

HOST = "a1b2c3d4.proof.example.test"
# Keeps its rules in a file, and prints them as iptables -S does.
IPTABLES = '''#!{python}
import json, pathlib, shlex, sys
state = pathlib.Path({state!r})
rules = json.loads(state.read_text())
op, args = sys.argv[3], sys.argv[4:]
if op == "-S":
    print("-P INPUT DROP")
    for chain, *rule in rules:
        print("-A", chain, shlex.join(rule))
elif op == "-I":
    rules.insert(0, [args[0], *args[2:]])
elif op == "-D":
    rules.remove(args)
state.write_text(json.dumps(rules))
'''


class FirewallHelperTest(unittest.TestCase):
    OTHERS = [["ufw-user-input", "-p", "tcp", "--dport", "22", "-j", "ACCEPT"],
              ["INPUT", "-p", "tcp", "--dport", "80", "-m", "comment", "--comment", "a\u2028b", "-j", "ACCEPT"]]

    def setUp(self):
        self.addCleanup(os.umask, os.umask(0o077))
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.rules, self.policy = self.root / "rules.json", self.root / "policy.json"
        self.rules.write_text(json.dumps(self.OTHERS))
        self.policy.write_text(json.dumps({"chain": "ufw-user-input", "interface": "eth0", "address": "192.0.2.1",
                                           "ports": [1565, 1566], "hosts": "proof.example.test"}))
        iptables = self.root / "iptables"
        iptables.write_text(IPTABLES.format(python=sys.executable, state=str(self.rules)))
        iptables.chmod(0o700)
        self.config = {"interface": "eth0", "address": "192.0.2.1", "port": 1565, "chain": "ufw-user-input",
                       "firewall_helper": "/helper"}
        for item in (patch.object(helper, "POLICY", str(self.policy)), patch.object(helper, "SYSTEM_PATH", str(self.root)),
                     patch.dict(os.environ, {"SUDO_UID": str(os.getuid())}), patch.object(helper, "LOCK_SECONDS", 0.3),
                     patch.object(origin, "_backend", lambda: "iptables"),
                     patch.object(origin, "_backends", lambda: ["iptables"]), patch.object(origin, "_sudo", self.sudo)):
            item.start()
            self.addCleanup(item.stop)

    def sudo(self, *args, preexec_fn=None, pass_fds=()):
        self.assertEqual(args[0], "/helper", "a command bypassed the helper")
        return self.call(*args[1:])

    def call(self, *arguments):
        """Runs the helper. The command that would replace it runs as a child instead, and then drops
        the lock as the end of that process would."""
        self.locked = None
        held, hold = [], helper.hold

        def execute(path, argv, env):
            lock = self.root / "run" / "firewall.lock"
            if lock.exists():
                with lock.open() as probe:
                    try:
                        fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        self.locked = False
                    except BlockingIOError:
                        self.locked = True
            subprocess.run([path, *argv[1:]], check=True)
        with redirect_stdout(io.StringIO()) as out, \
                patch.object(helper, "hold", lambda path: held.append(hold(path))):
            try:
                helper.run(list(arguments), execute)
            finally:
                for fd in held:
                    os.close(fd)
        return out.getvalue()

    def lease(self):
        lease = origin.Lease(None, self.config, self.root / "run")
        lease._listening = lambda port=None: ""
        return lease

    def opened(self):
        lease = self.lease()
        lease._save(host=HOST, port=1565)
        lease._open_firewall([1565, 1566])
        return lease

    def current(self):
        return json.loads(self.rules.read_text())

    def test_a_lease_opens_and_retires_its_rules_through_the_helper(self):
        lease = self.opened()
        self.assertTrue(self.locked, "iptables runs without the lock that recovery waits for")
        self.assertEqual(self.current(), [["ufw-user-input", *lease._rule(port)] for port in (1566, 1565)] + self.OTHERS)
        self.assertEqual(len([line for line in self.call("iptables", "-w", "5", "-S").splitlines() if line]), 2)
        self.assertEqual(self.lease().retire(), [])
        self.assertEqual(self.current(), self.OTHERS)

    def insert(self, rule, chain="ufw-user-input", lock=None):
        lock = lock or self.root / "run" / "firewall.lock"
        return self.call("flock", "-s", "-w", "10", str(lock), "iptables", "-w", "5", "-I", chain, "1", *rule)

    def assert_refused(self, action, *args, **kwargs):
        before = self.current()
        with self.assertRaises((helper.Refused, OSError)):
            action(*args, **kwargs)
        self.assertEqual(self.current(), before)

    def test_only_rules_that_match_the_policy_are_inserted(self):
        rule = self.opened()._rule(1565)
        late = (datetime.now(timezone.utc) + timedelta(hours=7)).strftime("%Y-%m-%dT%H:%M:%S")
        past = (datetime.now(timezone.utc) - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S")
        for index, value in ((1, "lo"), (3, "0.0.0.0/0"), (5, "udp"), (7, "22"), (11, late), (11, past),
                             (11, "1970-01-01T00:00:00"), (11, "never"), (11, ""),
                             (15, "a1b2c3d4.other.example"), (15, "x.a1b2c3d4.proof.example.test"), (17, "DROP"),
                             (0, "--modprobe=/tmp/x")):
            with self.subTest(index=index, value=value):
                self.assert_refused(self.insert, [*rule[:index], value, *rule[index + 1:]])
        for changed in (rule[:-2], [*rule, "--modprobe=/tmp/x"], rule[:8] + rule[12:], []):
            with self.subTest(changed=changed):
                self.assert_refused(self.insert, changed)
        self.assert_refused(self.insert, rule, chain="INPUT")

    def test_the_lock_must_be_a_file_of_the_caller(self):
        rule = self.opened()._rule(1565)
        link, fifo = self.root / "link", self.root / "fifo"
        link.symlink_to(self.root / "run" / "firewall.lock")
        os.mkfifo(fifo)
        for lock in (link, fifo, self.root, self.root / "missing"):
            with self.subTest(lock=lock.name):
                self.assert_refused(self.insert, rule, lock=lock)
        self.assertFalse((self.root / "missing").exists())
        with patch.dict(os.environ, {"SUDO_UID": str(os.getuid() + 1)}):
            self.assert_refused(self.insert, rule)

    def test_an_insert_waits_for_recovery_to_release_the_lock(self):
        rule = self.opened()._rule(1565)
        with (self.root / "run" / "firewall.lock").open() as recovery:
            fcntl.flock(recovery, fcntl.LOCK_EX)
            self.assert_refused(self.insert, rule)
            release = threading.Timer(0.1, fcntl.flock, (recovery, fcntl.LOCK_UN))
            release.start()
            self.addCleanup(release.join)
            with patch.object(helper, "LOCK_SECONDS", 10):
                self.insert(rule)

    def test_only_listed_proof_rules_are_deleted(self):
        rule = self.opened()._rule(1565)
        drop = ["ufw-user-input", *rule[:-1], "DROP"]
        self.rules.write_text(json.dumps([drop, *self.current()]))
        for changed in (self.OTHERS[0], self.OTHERS[1], drop, ["ufw-user-input", *rule, "--modprobe=/tmp/x"],
                        ["INPUT", *rule], ["ufw-user-input", "1"], ["ufw-user-input"]):
            with self.subTest(changed=changed):
                self.assert_refused(self.call, "iptables", "-w", "5", "-D", *changed)
        self.call("iptables", "-w", "5", "-D", "ufw-user-input", *rule)
        self.assertNotIn(["ufw-user-input", *rule], self.current())

    def test_other_commands_are_refused(self):
        self.opened()
        for command in ("", "sh -c id", "iptables -F", "iptables -w 5 -F", "iptables -w 5 -S INPUT", "ip6tables -w 5 -S",
                        "/tmp/iptables -w 5 -S", "iptables -w 5 -A ufw-user-input -j ACCEPT",
                        "flock -s -w 10 x sh -w 5 -I ufw-user-input 1"):
            with self.subTest(command=command):
                self.assert_refused(self.call, *shlex.split(command))

    def test_a_policy_that_others_can_write_is_refused(self):
        self.opened()
        self.policy.chmod(0o620)
        self.assert_refused(self.call, "iptables", "-w", "5", "-S")
        self.policy.chmod(0o600)
        self.policy.rename(self.root / "moved")
        self.policy.symlink_to(self.root / "moved")
        self.assert_refused(self.call, "iptables", "-w", "5", "-S")

    def test_a_refusal_is_one_line_and_a_failure_status(self):
        done = subprocess.run([sys.executable, "-I", helper.__file__, "iptables", "-F"], capture_output=True, text=True,
                              check=False)
        self.assertEqual((done.returncode, done.stdout), (1, ""))
        self.assertRegex(done.stderr, r"\Aprodproof-firewall: .*\n\Z")

    def test_retire_refuses_and_keeps_record_when_policy_excludes_lease_host(self):
        lease = self.opened()
        self.policy.write_text(json.dumps({"chain": "ufw-user-input", "interface": "eth0", "address": "192.0.2.1",
                                           "ports": [1565, 1566], "hosts": "other.example.test"}))
        errors = lease.retire()
        self.assertTrue(errors, "expected retire to report an error when policy excludes lease host")
        self.assertIn("not covered by the policy", errors[0])
        self.assertTrue(self.lease().state.get("firewall"), "expected firewall record to be kept")

    def test_hold_checks_lstat_before_open_and_marks_fd_inheritable(self):
        self.opened()
        lock = self.root / "run" / "firewall.lock"
        fifo = self.root / "fifo"
        os.mkfifo(fifo)
        with patch.object(helper.os, "open", side_effect=AssertionError("os.open must not run on non-regular lock")):
            with self.assertRaises(helper.Refused):
                helper.hold(str(fifo))
        fd = helper.hold(str(lock))
        try:
            self.assertTrue(os.get_inheritable(fd), "lock descriptor must remain inheritable across execve")
        finally:
            os.close(fd)
        # Replacing the lock between lstat() and open() must be refused.
        other = self.root / "run" / "other.lock"
        other.write_text("")
        real_open = helper.os.open
        def swap_open(path, flags):
            return real_open(str(other), flags)
        with patch.object(helper.os, "open", side_effect=swap_open):
            with self.assertRaisesRegex(helper.Refused, "changed while opening"):
                helper.hold(str(lock))

    def test_triage_distinguishes_cloudflare_auth_and_non_owned_domain(self):
        import triage
        cf_auth = triage.rules({"step": "preflight", "reason": "GET /client/v4/accounts/abc/d1/database: HTTP 403"})
        self.assertEqual(cf_auth["class"], "credentials")
        self.assertIn("Cloudflare credentials", cf_auth["action"])
        worker_auth = triage.rules({"step": "terminal", "reason": "GET /api: HTTP 401"})
        self.assertEqual(worker_auth["class"], "credentials")
        self.assertIn("Access service token", worker_auth["action"])
        domain = triage.rules({"step": "preflight", "reason": "paused.example is not a custom domain of nzb-control"})
        self.assertEqual(domain["class"], "harness")
        self.assertIn("custom domain", domain["action"])


if __name__ == "__main__":
    unittest.main()
