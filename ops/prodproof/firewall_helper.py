#!/usr/bin/python3 -I
"""The only command the proof harness needs to run as root: a filter in front of iptables.

Install a root-owned copy, give it a root-owned policy, and allow only that copy in sudoers:

  sudo install -o root -g root -m 0755 ops/prodproof/firewall_helper.py /usr/local/sbin/prodproof-firewall
  /etc/prodproof-firewall.json: {"chain": "ufw-user-input", "interface": "eth0", "address": "192.0.2.1",
                                 "ports": [1565, 1566], "hosts": "proof.example.com"}
  /etc/sudoers.d/prodproof:     operator ALL=(root) NOPASSWD: /usr/local/sbin/prodproof-firewall

It takes the three commands that origin.py runs and refuses everything else: insert an expiring ACCEPT
rule that matches the policy, list the proof rules, and delete one listed proof rule.

Note on concurrency: if `sudo` is killed before `hold()` acquires `LOCK_SH`, an in-flight insert could
race past `retire()` releasing `LOCK_EX`. Every rule therefore carries a bounded `--datestop` expiry.
"""

from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import time

POLICY = "/etc/prodproof-firewall.json"
BACKENDS = ("iptables", "iptables-nft", "iptables-legacy")
SYSTEM_PATH = "/usr/sbin:/sbin:/usr/bin:/bin"
LONGEST = timedelta(hours=6, minutes=5)  # origin.FIREWALL_EXPIRY, and time for the call
LOCK_SECONDS = 10


class Refused(Exception):
    pass


def require(condition, reason):
    if not condition:
        raise Refused(reason)


def policy():
    with open(os.open(POLICY, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC), encoding="utf-8") as handle:
        info = os.fstat(handle.fileno())
        require(info.st_uid == os.geteuid() and not info.st_mode & 0o022, f"{POLICY} must be writable by root only")
        return json.load(handle)


def binary(backend):
    require(backend in BACKENDS, f"unknown iptables variant {backend!r}")
    path = shutil.which(backend, path=SYSTEM_PATH)
    require(path, f"{backend} is not installed")
    return path


def proof_host(rules, host):
    return re.fullmatch(rf"[0-9a-f]{{8}}\.{re.escape(rules['hosts'])}", host) is not None


def listing(rules, backend):
    out = subprocess.run([binary(backend), "-w", "5", "-S"], check=True, capture_output=True, text=True,
                         timeout=20, env={"PATH": SYSTEM_PATH}).stdout
    # Records end only at "\n": a quoted comment may hold other line separators.
    return [line for line in out.split("\n") if "." + rules["hosts"] in line]


def check_insert(rules, chain, rule):
    require(len(rule) == 18, "incomplete rule")
    port, expires, host = rule[7], rule[11], rule[15]
    require(chain == rules["chain"] and rule == [
        "-i", rules["interface"], "-d", rules["address"], "-p", "tcp", "--dport", port,
        "-m", "time", "--datestop", expires, "-m", "comment", "--comment", host, "-j", "ACCEPT"],
        "the rule differs from the policy")
    require(port in map(str, rules["ports"]), f"port {port} is not in the policy")
    require(proof_host(rules, host), f"{host!r} is not a proof hostname")
    try:
        end = datetime.strptime(expires, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        raise Refused(f"invalid expiry {expires!r}") from None
    now = datetime.now(timezone.utc)
    require(end >= now, "the rule expiry is in the past")
    require(end <= now + LONGEST, "the rule would stay open too long")


def hold(path):
    """Shares the harness's lock. The returned descriptor passes to iptables, so recovery cannot
    overlook an insert that is still running. If `sudo` is killed before `LOCK_SH` is acquired, the
    insert's bounded `--datestop` expiry ensures any late rule expires automatically."""
    caller = int(os.environ["SUDO_UID"])
    # Pre-check type and ownership before opening; fstat below re-validates against replacement.
    before = os.lstat(path)
    require(stat.S_ISREG(before.st_mode) and before.st_uid == caller, f"{path} is not your lock file")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == caller, f"{path} is not your lock file")
        require((info.st_dev, info.st_ino) == (before.st_dev, before.st_ino),
                f"{path} changed while opening")
        deadline = time.monotonic() + LOCK_SECONDS
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                os.set_inheritable(fd, True)
                return fd
            except BlockingIOError:
                require(time.monotonic() < deadline, "the firewall lock is held")
                time.sleep(0.1)
    except Exception:
        os.close(fd)
        raise


def run(arguments, execute=os.execve):
    rules = policy()
    match arguments:
        case ["flock", "-s", "-w", "10", lock, backend, "-w", "5", "-I", chain, "1", *rule]:
            check_insert(rules, chain, rule)
            path = binary(backend)
            hold(lock)
            execute(path, arguments[5:], {"PATH": SYSTEM_PATH})
        case [backend, "-w", "5", "-S"]:
            print("\n".join(listing(rules, backend)))
        case [backend, "-w", "5", "-S", host]:
            require(proof_host(rules, host), f"{host!r} is not covered by the policy")
            print("\n".join(listing(rules, backend)))
        case [backend, "-w", "5", "-D", chain, *rule]:
            # Only words that iptables itself printed are passed on, so no option can be smuggled in.
            listed = []
            for line in listing(rules, backend):
                try:
                    listed.append(shlex.split(line))
                except ValueError:
                    continue
            require(["-A", chain, *rule] in listed and rule[-2:] == ["-j", "ACCEPT"] and "--comment" in rule
                    and proof_host(rules, rule[rule.index("--comment") + 1]), "no such proof rule")
            execute(binary(backend), arguments, {"PATH": SYSTEM_PATH})
        case _:
            raise Refused("unknown command")


if __name__ == "__main__":
    try:
        run(sys.argv[1:])
    except (Refused, OSError, KeyError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f"prodproof-firewall: {type(error).__name__}: {error}")
