"""Fixture publishing: a read-only, authenticated NNTP/TLS origin for synthetic articles.

``publish`` turns fixture files into yEnc articles under random message IDs and an NZB.
``Lease`` provisions a short-lived public endpoint for one proof run (DNS-only record,
CA-issued certificate via lego DNS-01 with a scoped expiring token, one firewall rule)
and records each resource in ``lease.json`` so ``retire`` can remove all of them even
after a crash.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import socketserver
import ssl
import subprocess
import threading
import time
import urllib.parse
from xml.etree import ElementTree as ET
import zlib

PART_BYTES = 1536 * 1024
LINE_BYTES = 128
GROUP = "alt.binaries.test"
SHIFT = bytes((byte + 42) & 255 for byte in range(256))
DNS_EDIT = "4755a26eedb94da69e1066d98aa820be"
ZONE_READ = "c8fed203ed3043cba015a93ad1616f1f"


@dataclass(frozen=True)
class Article:
    source: Path
    name: str
    size: int
    offset: int
    length: int
    number: int
    parts: int


def publish(directory, nzb_path, token=None):
    """Index the fixture files in ``directory`` as articles and write the NZB."""
    token = token or secrets.token_hex(12)
    items = {}
    date = str(int(datetime.now(timezone.utc).timestamp()))
    index = ET.Element("nzb", xmlns="http://www.newzbin.com/DTD/2003/nzb")
    files = sorted(path for path in Path(directory).iterdir()
                   if path.is_file() and path.name != "expected.json" and not path.name.startswith("."))
    if not files:
        raise ValueError(f"{directory}: no fixture files")
    for position, source in enumerate(files):
        name = source.name
        if not name.isascii() or any(ord(ch) < 33 or ch in '<>"' for ch in name):
            raise ValueError("fixture filenames must be ASCII without spaces or delimiters")
        size = source.stat().st_size
        parts = (size + PART_BYTES - 1) // PART_BYTES
        if not parts:
            raise ValueError(f"{name} is empty")
        file = ET.SubElement(index, "file", poster="fixture", date=date, subject=f'"{name}" yEnc')
        ET.SubElement(ET.SubElement(file, "groups"), "group").text = GROUP
        segments = ET.SubElement(file, "segments")
        for number, offset in enumerate(range(0, size, PART_BYTES), start=1):
            length = min(PART_BYTES, size - offset)
            message = f"{token}.{position}.{number}@fixture.invalid"
            ET.SubElement(segments, "segment", bytes=str(length), number=str(number)).text = message
            items[f"<{message}>".encode()] = Article(source, name, size, offset, length, number, parts)
    encoded = ET.tostring(index, encoding="utf-8", xml_declaration=True)
    if len(encoded) > 2 * 1024 * 1024:
        raise ValueError("fixture NZB exceeds 2 MiB")
    Path(nzb_path).write_bytes(encoded)
    return items


def yenc(article):
    with article.source.open("rb") as source:
        source.seek(article.offset)
        data = source.read(article.length)
    if len(data) != article.length:
        raise OSError("fixture source changed")
    encoded = data.translate(SHIFT).replace(b"=", b"=}")
    for byte in (0, 10, 13):
        encoded = encoded.replace(bytes([byte]), bytes([61, byte + 64]))
    out = bytearray(f"=ybegin part={article.number} total={article.parts} line={LINE_BYTES} "
                    f"size={article.size} name={article.name}\r\n"
                    f"=ypart begin={article.offset + 1} end={article.offset + article.length}\r\n".encode())
    pos = 0
    while pos < len(encoded):
        end = min(len(encoded), pos + LINE_BYTES)
        if end != len(encoded) and encoded[end - 1] == 61:
            end -= 1
        if encoded[pos] == 46:
            out.append(46)
        out.extend(encoded[pos:end])
        out.extend(b"\r\n")
        pos = end
    out.extend(f"=yend size={len(data)} part={article.number} pcrc32={zlib.crc32(data):08x}\r\n.\r\n".encode())
    return bytes(out)


class Handler(socketserver.StreamRequestHandler):
    def send(self, line):
        self.wfile.write(line + b"\r\n")

    def handle(self):
        self.connection.settimeout(120)
        self.send(b"201 read-only fixture origin")
        authenticated = matched_user = False
        while line := self.rfile.readline(1025):
            if len(line) > 1024 or not line.endswith(b"\n"):
                return
            words = line.strip().split()
            if not words:
                continue
            command, arguments = words[0].upper(), words[1:]
            if command == b"QUIT":
                self.send(b"205 closing")
                return
            if command == b"MODE" and [a.upper() for a in arguments] == [b"READER"]:
                self.send(b"201 read-only fixture origin")
                continue
            if command == b"CAPABILITIES":
                self.wfile.write(b"101 capability list\r\nVERSION 2\r\nREADER\r\nAUTHINFO USER\r\n.\r\n")
                continue
            if command == b"AUTHINFO" and len(arguments) == 2:
                kind, value = arguments[0].upper(), arguments[1]
                if kind == b"USER":
                    matched_user = hmac.compare_digest(value, self.server.user)
                    self.send(b"381 send password")
                elif kind == b"PASS":
                    authenticated = matched_user and hmac.compare_digest(value, self.server.password)
                    self.send(b"281 authenticated" if authenticated else b"481 authentication rejected")
                    if not authenticated:
                        return
                else:
                    self.send(b"501 invalid auth command")
                continue
            if not authenticated:
                self.send(b"480 authentication required")
                continue
            if command == b"GROUP" and arguments == [GROUP.encode()]:
                count = len(self.server.items)
                self.send(f"211 {count} 1 {count} {GROUP}".encode())
                continue
            if command not in (b"ARTICLE", b"BODY", b"STAT") or len(arguments) != 1:
                self.send(b"500 unsupported command")
                continue
            article = self.server.items.get(arguments[0])
            if article is None:
                self.send(b"430 no article")
                self.server.count("missing")
                continue
            code = {b"ARTICLE": b"220", b"BODY": b"222", b"STAT": b"223"}[command]
            self.send(code + b" 0 " + arguments[0])
            if command == b"ARTICLE":
                self.wfile.write(b"Message-ID: " + arguments[0] + b"\r\n\r\n")
            if command != b"STAT":
                body = yenc(article)
                self.wfile.write(body)
                self.server.count("served", len(body))


class Origin(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address, items, user, password, certificate=None, key=None, connections=4):
        self.items = items
        self.user, self.password = user.encode(), password.encode()
        self.slots = threading.BoundedSemaphore(connections)
        self.stats = {"served": 0, "served_bytes": 0, "missing": 0, "rejected_connections": 0}
        self._lock = threading.Lock()
        self.context = None
        if certificate:
            self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self.context.minimum_version = ssl.TLSVersion.TLSv1_2
            self.context.load_cert_chain(certificate, key)
        super().__init__(address, Handler)

    def count(self, field, size=0):
        with self._lock:
            self.stats[field] += 1
            if size:
                self.stats["served_bytes"] += size

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.count("rejected_connections")
            self.close_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            request.settimeout(30)
            if self.context:
                with self.context.wrap_socket(request, server_side=True) as conn:
                    self.finish_request(conn, client_address)
            else:
                self.finish_request(request, client_address)
        except (OSError, ValueError):
            pass
        finally:
            self.close_request(request)
            self.slots.release()


def _sudo(*args):
    return subprocess.run(["sudo", "-n", *args], check=True, capture_output=True, text=True, timeout=30).stdout


class Lease:
    """One proof run's public fixture endpoint. Every resource is journaled in ``lease.json``."""

    def __init__(self, cloud, config, directory):
        self.cloud, self.config = cloud, config
        self.directory = Path(directory)
        self.path = self.directory / "lease.json"
        self.state = json.loads(self.path.read_text()) if self.path.exists() else {}
        self.server = None
        self.acme = Path(config["acme_path"]) if config.get("acme_path") else self.directory / "acme"

    def _save(self):
        pending = self.path.with_suffix(".pending")
        pending.write_text(json.dumps(self.state, indent=2) + "\n")
        pending.replace(self.path)

    def _zone_call(self, path, method="GET", body=None):
        return self.cloud.call(path, method, body, account=False)

    def _rule(self):
        cfg = self.config
        return ["-i", cfg["interface"], "-d", cfg["address"], "-p", "tcp", "--dport", str(cfg["port"]),
                "-m", "comment", "--comment", self.state["host"], "-j", "ACCEPT"]

    def open(self, items, connections):
        cfg = self.config
        label = cfg.get("label", "proof")
        if not re.fullmatch(r"[a-z0-9-]{1,20}", label):
            raise ValueError("origin label must be short lowercase DNS text")
        self.state = {"host": f"{label}-{secrets.token_hex(4)}.{cfg['zone']}", "port": cfg["port"]}
        self._save()
        if subprocess.run(["ss", "-ltnH", f"( sport = :{cfg['port']} )"], capture_output=True,
                          text=True, check=True).stdout.strip():
            raise RuntimeError(f"port {cfg['port']} is already listening")
        [zone] = self._zone_call("/zones?" + urllib.parse.urlencode({"name": cfg["zone"]}))
        records = f"/zones/{zone['id']}/dns_records"
        host = self.state["host"]
        for name in (host, "_acme-challenge." + host):
            if self._zone_call(records + "?" + urllib.parse.urlencode({"name": name})):
                raise RuntimeError("fixture hostname already has DNS records")
        record = self._zone_call(records, "POST", {
            "name": host, "type": "A", "content": cfg["address"], "proxied": False, "ttl": 60,
            "comment": "Temporary proof fixture origin",
        })
        self.state["dns"] = {"zone": zone["id"], "id": record["id"]}
        self._save()
        self._certificate(zone["id"])
        self.state["credentials"] = {"user": "fixture", "password": secrets.token_urlsafe(32)}
        certificates = self.acme / "certificates"
        self.server = Origin((cfg["address"], cfg["port"]), items, self.state["credentials"]["user"],
                             self.state["credentials"]["password"], certificates / f"{host}.crt",
                             certificates / f"{host}.key", connections)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        _sudo("iptables", "-w", "5", "-I", cfg.get("chain", "ufw-user-input"), "1", *self._rule())
        self.state["firewall"] = True
        self._save()
        return self.state

    def _certificate(self, zone):
        expires = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(timespec="seconds")
        token = self._zone_call("/user/tokens", "POST", {
            "name": f"proof DNS {self.state['host']}",
            "expires_on": expires.replace("+00:00", "Z"),
            "policies": [{"effect": "allow",
                          "permission_groups": [{"id": DNS_EDIT}, {"id": ZONE_READ}],
                          "resources": {f"com.cloudflare.api.account.zone.{zone}": "*"}}],
        })
        self.state["dns_token"] = token["id"]
        self._save()
        try:
            env = {**os.environ, "CF_DNS_API_TOKEN": token["value"], "CF_ZONE_API_TOKEN": token["value"]}
            with (self.directory / "certificate.log").open("wb") as log:
                subprocess.run([self.config["lego"], "run", "--accept-tos", "--path", str(self.acme),
                                "--domains", self.state["host"], "--dns", "cloudflare"],
                               env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=300)
            self.state["certificate"] = True
        finally:
            self._zone_call(f"/user/tokens/{token['id']}", "DELETE")
            self.state.pop("dns_token")
            self._save()

    def stats(self):
        return dict(self.server.stats) if self.server else {}

    def retire(self):
        """Remove every journaled resource. Safe to call repeatedly and after a crash."""
        errors = []
        if not self.state:
            return errors
        cfg, host = self.config, self.state["host"]
        chain = cfg.get("chain", "ufw-user-input")
        steps = []
        if self.server:
            def stop():
                self.server.shutdown()
                self.server.server_close()
                self.server = None
            steps.append(("listener", stop))
        if self.state.get("firewall"):
            def firewall():
                rules = _sudo("iptables", "-w", "5", "-S", chain)
                for line in rules.splitlines():
                    words = shlex.split(line)
                    if words[:2] == ["-A", chain] and "--comment" in words and \
                            words[words.index("--comment") + 1] == host:
                        _sudo("iptables", "-w", "5", "-D", chain, *words[2:])
                self.state["firewall"] = False
            steps.append(("firewall", firewall))
        if self.state.get("dns_token"):
            def token():
                self._zone_call(f"/user/tokens/{self.state['dns_token']}", "DELETE")
                self.state.pop("dns_token")
            steps.append(("dns token", token))
        if self.state.get("dns"):
            def dns():
                info = self.state["dns"]
                path = f"/zones/{info['zone']}/dns_records"
                for record in self._zone_call(path + "?" + urllib.parse.urlencode({"name": host})):
                    if record["id"] == info["id"]:
                        self._zone_call(f"{path}/{record['id']}", "DELETE")
                for name in (host, "_acme-challenge." + host):
                    if self._zone_call(path + "?" + urllib.parse.urlencode({"name": name})):
                        raise RuntimeError(f"DNS record {name} remains")
                self.state.pop("dns")
            steps.append(("dns", dns))
        if self.state.get("certificate"):
            def certificate():
                with (self.directory / "revocation.log").open("wb") as log:
                    subprocess.run([cfg["lego"], "certificates", "revoke", "--path", str(self.acme),
                                    "--cert.name", host, "--reason", "5"],
                                   stdout=log, stderr=subprocess.STDOUT, check=True, timeout=120)
                for suffix in (".key", ".crt", ".issuer.crt", ".json"):
                    (self.acme / "certificates" / f"{host}{suffix}").unlink(missing_ok=True)
                self.state["certificate"] = False
            steps.append(("certificate", certificate))
        if self.state.get("credentials"):
            steps.append(("credentials", lambda: self.state.pop("credentials")))
        for label, step in steps:
            try:
                step()
            except Exception as error:  # noqa: BLE001 - keep retiring the rest
                errors.append(f"{label}: {type(error).__name__}: {error}")
            finally:
                self._save()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            listening = subprocess.run(["ss", "-ltnH", f"( sport = :{cfg['port']} )"], capture_output=True,
                                       text=True).stdout.strip()
            if not listening:
                break
            time.sleep(1)
        else:
            errors.append("listener: port still open")
        self.state["retired"] = not errors
        self._save()
        return errors

