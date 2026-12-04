"""Fixture publishing: a read-only, authenticated NNTP/TLS origin for synthetic articles.

``publish`` turns fixture files into yEnc articles under random message IDs and an NZB.
``Lease`` provisions a short-lived public endpoint for one proof run (DNS-only record,
a shared CA-issued wildcard certificate obtained via lego DNS-01 with a scoped expiring
token only when missing or near expiry, one firewall rule)
and records each resource in ``lease.json`` so ``retire`` can remove all of them even
after a crash.
"""

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import fcntl
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import signal
import socket
import socketserver
import ssl
import stat
import subprocess
import threading
import time
import urllib.parse
import weakref
from xml.etree import ElementTree as ET
import zlib

PART_BYTES = 1536 * 1024
LINE_BYTES = 128
GROUP = "alt.binaries.test"
SHIFT = bytes((byte + 42) & 255 for byte in range(256))
DNS_EDIT = "4755a26eedb94da69e1066d98aa820be"
ZONE_READ = "c8fed203ed3043cba015a93ad1616f1f"
# Renew the shared certificate once it has less than this left, well before any run could outlast it.
RENEW_BEFORE = timedelta(days=14)
REQUEST_SECONDS = 300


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


HANDSHAKE_SECONDS = 10


def _exact(sock, size, deadline=None):
    """Read exactly ``size`` bytes; with ``deadline`` (monotonic), the whole read must finish by then."""
    data = b""
    while len(data) < size:
        if deadline is not None:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("SOCKS5 handshake deadline")
            sock.settimeout(left)
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ConnectionError("SOCKS5 client closed")
        data += chunk
    return data


def _pump(source, sink):
    try:
        while chunk := source.recv(65536):
            sink.sendall(chunk)
    except OSError:
        pass
    finally:
        try:
            sink.shutdown(socket.SHUT_WR)
        except OSError:
            pass


class Relay(socketserver.BaseRequestHandler):
    """RFC 1928/1929: username/password, CONNECT by DNS name, only to the run's origin."""

    def handle(self):
        server, client = self.server, self.request
        deadline = time.monotonic() + HANDSHAKE_SECONDS

        def read(size):
            return _exact(client, size, deadline)
        version, count = read(2)
        if version != 5 or 2 not in read(count):
            client.sendall(b"\x05\xff")
            return
        client.sendall(b"\x05\x02")
        if read(1) != b"\x01":
            return
        user = read(read(1)[0])
        password = read(read(1)[0])
        if not (hmac.compare_digest(user, server.user) & hmac.compare_digest(password, server.password)):
            client.sendall(b"\x01\x01")
            server.count("refused")
            return
        client.sendall(b"\x01\x00")
        version, command, _, kind = read(4)
        host = read(read(1)[0]) if kind == 3 else None
        port = int.from_bytes(read(2), "big") if kind == 3 else None
        if version != 5 or command != 1 or host != server.origin_host or port != server.origin_port:
            client.sendall(b"\x05\x02\x00\x01" + bytes(6))
            server.count("refused")
            return
        upstream = socket.create_connection(server.upstream, timeout=30)
        with upstream:
            server.track(upstream)
            try:
                client.sendall(b"\x05\x00\x00\x01" + bytes(6))
                server.count("tunnels")
                client.settimeout(300)
                upstream.settimeout(300)
                back = threading.Thread(target=_pump, args=(upstream, client), daemon=True)
                back.start()
                _pump(client, upstream)
                back.join(300)
            finally:
                server.untrack(upstream)


class Socks5Relay(socketserver.ThreadingTCPServer):
    """An authenticated SOCKS5 proxy in front of the fixture origin, so a proof can exercise the
    Workers' SOCKS5 + end-to-end TLS transport. It refuses every destination but the origin,
    admits at most ``sessions`` connections at once (refused before a thread starts), and
    ``close`` ends every open session."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address, origin_host, upstream, user, password, sessions=8):
        self.origin_host, self.origin_port = origin_host.encode(), upstream[1]
        self.upstream = upstream
        self.user, self.password = user.encode(), password.encode()
        self.stats = {"tunnels": 0, "refused": 0, "rejected_connections": 0}
        self.slots = threading.BoundedSemaphore(sessions)
        self.open_sockets, self.handlers = set(), set()
        self._lock = threading.Lock()
        super().__init__(address, Relay)

    def count(self, field):
        with self._lock:
            self.stats[field] += 1

    def track(self, sock):
        with self._lock:
            self.open_sockets.add(sock)

    def untrack(self, sock):
        with self._lock:
            self.open_sockets.discard(sock)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            self.count("rejected_connections")
            self.close_request(request)
            return
        self.track(request)
        thread = None
        try:
            thread = threading.Thread(target=self.process_request_thread, args=(request, client_address),
                                      daemon=True)
            with self._lock:
                self.handlers.add(thread)
            thread.start()
        except BaseException:
            with self._lock:
                self.handlers.discard(thread)
            self.untrack(request)
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            self.finish_request(request, client_address)
        except Exception:  # noqa: BLE001, S110 - a bad client only ends its own session
            pass
        finally:
            self.untrack(request)
            self.close_request(request)
            self.slots.release()
            with self._lock:
                self.handlers.discard(threading.current_thread())

    def close(self, wait=10):
        """Stop accepting, then end every open session and wait for its handler."""
        self.server_close()
        with self._lock:
            sockets, handlers = list(self.open_sockets), list(self.handlers)
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        deadline = time.monotonic() + wait
        for thread in handlers:
            thread.join(max(0, deadline - time.monotonic()))
        if any(thread.is_alive() for thread in handlers):
            raise RuntimeError("relay sessions did not stop")


def _die_with(parent):
    """Child setup before exec: the kernel kills it if the harness dies (PR_SET_PDEATHSIG)."""
    def setup():
        import ctypes
        if ctypes.CDLL("libc.so.6", use_errno=True).prctl(1, signal.SIGKILL) != 0 or os.getppid() != parent:
            os._exit(1)  # the harness already died between fork and prctl
    return setup


def _started(pid):
    """The process start time in clock ticks since boot, which tells a reused PID apart."""
    try:
        return int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19])
    except (OSError, IndexError, ValueError):
        return None


def _alive(pid, marker, started=None):
    try:
        alive = marker.encode() in Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return False
    return alive and (started is None or _started(pid) == started)


def _valid_for(files, margin):
    """True when the certificate is valid for at least ``margin`` and belongs to the key.

    lego writes the two files separately, so a request killed between the writes can leave
    a new certificate beside the old key; such a pair is treated as missing.
    """
    certificate, key = files
    if not (certificate.exists() and key.exists()):
        return False
    check = subprocess.run(["openssl", "x509", "-noout", "-checkend", str(int(margin.total_seconds())),
                            "-in", str(certificate)], capture_output=True, timeout=30)
    if check.returncode != 0:
        return False
    try:
        ssl.create_default_context(ssl.Purpose.CLIENT_AUTH).load_cert_chain(certificate, key)
    except (ssl.SSLError, OSError):
        return False
    return True


def _owned(fd, what, mask):
    """Refuse an opened file or directory recovery must not act on: not this user's, or open to others."""
    info = os.fstat(fd)
    if info.st_uid != os.getuid() or info.st_mode & mask:
        raise PermissionError(f"{what} must be owned by uid {os.getuid()} and private (mode & {mask:o} == 0)")
    return info


def _backend():
    """The iptables variant ``iptables`` currently selects, named explicitly so recovery uses it
    even if the host's alternative changes later."""
    out = subprocess.run(["iptables", "-V"], capture_output=True, text=True, timeout=10, check=False).stdout
    return "iptables-nft" if "nf_tables" in out else "iptables-legacy" if "legacy" in out else "iptables"


def _backends():
    """Every installed iptables variant: a rule is searched for in each, whichever one inserted it."""
    found = [name for name in ("iptables-nft", "iptables-legacy")
             if shutil.which(name, path=os.pathsep.join([os.environ.get("PATH", ""), "/usr/sbin", "/sbin"]))]
    return found or ["iptables"]


INSERT_WAIT = 60
# Longer than any proof run; a rule that outlives every cleanup stops matching after this.
FIREWALL_EXPIRY = timedelta(hours=6)


def _variant(name):
    """An iptables binary name taken from the journal: only the known variants."""
    if name not in ("iptables", "iptables-nft", "iptables-legacy"):
        raise ValueError(f"invalid iptables variant {name!r}")
    return name


def _chain(name):
    """An iptables chain name that cannot be read as an option."""
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,28}", name):
        raise ValueError(f"invalid firewall chain {name!r}")
    return name


def _sudo(*args, preexec_fn=None, pass_fds=()):
    return subprocess.run(["sudo", "-n", *args], check=True, capture_output=True, text=True, timeout=30,
                          preexec_fn=preexec_fn, pass_fds=pass_fds).stdout


class Lease:
    """One proof run's public fixture endpoint.

    Each resource is journaled in ``lease.json`` as an intent before it is created, and
    retirement reconciles by the run's unique hostname, so a create whose response was
    lost, or a crash between steps, still gets cleaned up.
    """

    def __init__(self, cloud, config, directory):
        self.cloud, self.config = cloud, config
        self.directory = Path(directory)
        self.path = self.directory / "lease.json"
        self._dfd = None
        self.state = self._load()
        self.server = None
        self.relay = None
        # The shared certificate needs one directory across runs; leases from before it
        # kept their per-host certificate in the run directory.
        self.acme = Path(config.get("acme_path") or Path.home() / ".local/state/prodproof/acme")
        self.legacy_acme = Path(config["acme_path"]) if config.get("acme_path") else self.directory / "acme"

    def _dir(self, create=False):
        """The run directory, opened once and checked, so every journal read and write and the
        firewall lock stay in the directory that was checked even if a path component changes."""
        if self._dfd is None:
            if create:
                self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            try:
                fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
            except FileNotFoundError:
                return None
            try:
                _owned(fd, self.directory, 0o022)
            except BaseException:
                os.close(fd)
                raise
            self._dfd = fd
            weakref.finalize(self, os.close, fd)
        return self._dfd

    def _load(self):
        if (dfd := self._dir()) is None:
            return {}
        try:
            fd = os.open("lease.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=dfd)
        except FileNotFoundError:
            return {}
        with os.fdopen(fd) as handle:
            if not stat.S_ISREG(_owned(fd, self.path, 0o077).st_mode):
                raise PermissionError(f"{self.path} is not a regular file")
            return json.loads(handle.read())

    def _save(self, **changes):
        self.state.update(changes)
        dfd = self._dir(create=True)
        try:
            os.unlink("lease.pending", dir_fd=dfd)
        except FileNotFoundError:
            pass
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
        with os.fdopen(os.open("lease.pending", flags, 0o600, dir_fd=dfd), "w") as handle:
            handle.write(json.dumps(self.state, indent=2) + "\n")
        os.replace("lease.pending", "lease.json", src_dir_fd=dfd, dst_dir_fd=dfd)

    def _firewall_lock(self):
        """A lock that every firewall insert holds until its sudo command has exited: the insert
        child inherits it, and sudo keeps it while the command runs, so it outlives a killed harness."""
        return os.open("firewall.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600,
                       dir_fd=self._dir(create=True))

    def _zone_call(self, path, method="GET", body=None, retry=None):
        return self.cloud.call(path, method, body, account=False, retry=retry)

    def _rule(self, port):
        cfg = self.config
        recorded = self.state.get("firewall")
        # A rule stops matching at the journaled expiry even if no retirement ever removes it.
        expiry = ["-m", "time", "--datestop", recorded["expires"]] \
            if isinstance(recorded, dict) and recorded.get("expires") else []
        return ["-i", cfg["interface"], "-d", cfg["address"], "-p", "tcp", "--dport", str(port), *expiry,
                "-m", "comment", "--comment", self.state["host"], "-j", "ACCEPT"]

    def _socks_port(self):
        return int(self.config.get("socks_port", int(self.config["port"]) + 1))

    def _listening(self, port=None):
        port = self.config["port"] if port is None else port
        return subprocess.run(["ss", "-ltnH", f"( sport = :{port} )"], capture_output=True,
                              text=True, check=True).stdout.strip()

    def open(self, items, connections, socks5=False):
        """Serve the fixtures. With ``socks5``, also start an authenticated SOCKS5 relay that
        reaches only this origin, on the config's ``socks_port`` (default ``port`` + 1)."""
        cfg = self.config
        label = cfg.get("label", "proof")
        if not re.fullmatch(r"[a-z0-9-]{1,20}", label):
            raise ValueError("origin label must be short lowercase DNS text")
        host = f"{secrets.token_hex(4)}.{label}.{cfg['zone']}"
        self._save(host=host, port=cfg["port"], token_name=f"proof DNS {host}", wildcard=f"*.{label}.{cfg['zone']}")
        if self._listening():
            raise RuntimeError(f"port {cfg['port']} is already listening")
        if socks5 and self._listening(self._socks_port()):
            raise RuntimeError(f"port {self._socks_port()} is already listening")
        [zone] = self._zone_call("/zones?" + urllib.parse.urlencode({"name": cfg["zone"]}))
        self._save(zone=zone["id"])
        for name in (host, "_acme-challenge." + host):
            if self._zone_call(f"/zones/{zone['id']}/dns_records?" + urllib.parse.urlencode({"name": name})):
                raise RuntimeError("fixture hostname already has DNS records")
        self._save(dns=True)
        self._zone_call(f"/zones/{zone['id']}/dns_records", "POST", {
            "name": host, "type": "A", "content": cfg["address"], "proxied": False, "ttl": 60,
            "comment": "Temporary proof fixture origin",
        })
        certificate, key = self._certificate(zone["id"])
        password = secrets.token_urlsafe(32)
        self._save(credentials={"user": "fixture", "password": password})
        self.server = Origin((cfg["address"], cfg["port"]), items, "fixture", password,
                             certificate, key, connections)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        ports = [cfg["port"]]
        if socks5:
            proxy = {"user": "relay", "password": secrets.token_urlsafe(32)}
            self._save(socks_port=self._socks_port(), proxy=proxy)
            relay = Socks5Relay((cfg["address"], self._socks_port()), host, (cfg["address"], cfg["port"]),
                                proxy["user"], proxy["password"], sessions=2 * connections)
            try:
                threading.Thread(target=relay.serve_forever, daemon=True).start()
            except BaseException:
                relay.server_close()
                raise
            # Assigned only once serving, so retire's shutdown() never waits on a loop that never ran.
            self.relay = relay
            ports.append(self._socks_port())
        self._open_firewall(ports)
        return self.state

    def _open_firewall(self, ports):
        # Journal the chain before inserting, so recovery removes from the chain actually used
        # even if the operator config changes in between.
        chain, backend = _chain(self.config.get("chain", "ufw-user-input")), _backend()
        expires = (datetime.now(timezone.utc) + FIREWALL_EXPIRY).strftime("%Y-%m-%dT%H:%M:%S")
        lock = self._firewall_lock()
        try:
            # Shared, so the root flock below can join it; retirement needs it exclusively.
            fcntl.flock(lock, fcntl.LOCK_SH)
            self._save(firewall={"chain": chain, "ports": ports, "backend": backend, "expires": expires})
            for port in ports:
                # The lock is held without a gap until iptables exits: by the harness, by the child
                # it inherits into (killed with the harness until it has exec'd sudo), by sudo, and
                # by root flock, whose iptables child keeps it even if sudo or flock is killed (a
                # subprocess timeout kills only sudo).
                _sudo("flock", "-s", "-w", "10", str(self.directory / "firewall.lock"),
                      backend, "-w", "5", "-I", chain, "1", *self._rule(port),
                      preexec_fn=_die_with(os.getpid()), pass_fds=(lock,))
        finally:
            os.close(lock)

    def _certificate(self, zone):
        """Return the shared wildcard certificate, requesting it only when needed.

        Every run serves one certificate for ``*.<label>.<zone>`` kept under ``acme_path``,
        because the CA caps new certificates per registered domain each week and one per
        run exhausts that cap for the whole zone. A request for the same name set counts
        as a renewal, which that cap exempts. The lock keeps concurrent runs from
        requesting it twice.
        """
        name = self.state["wildcard"]
        stem = self.acme / "certificates" / name.replace("*", "_")
        files = (stem.with_name(stem.name + ".crt"), stem.with_name(stem.name + ".key"))
        with self._lock():
            if not _valid_for(files, RENEW_BEFORE):
                # A damaged, mismatched or expiring entry can stop lego before it asks the CA,
                # so the request always starts from an empty slot.
                for suffix in (".crt", ".key", ".issuer.crt", ".json"):
                    stem.with_name(stem.name + suffix).unlink(missing_ok=True)
                self._request(zone, name, stem.name)
                if not _valid_for(files, RENEW_BEFORE):
                    raise RuntimeError(f"certificate for {name} is missing or expiring after the request")
        return files

    @contextmanager
    def _lock(self):
        self.acme.mkdir(parents=True, exist_ok=True)
        with (self.acme / "prodproof.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def _challenges(self, zone):
        name = "_acme-challenge." + self.state["wildcard"].removeprefix("*.")
        path = f"/zones/{zone}/dns_records"
        records = self._zone_call(path + "?" + urllib.parse.urlencode({"name": name, "type": "TXT"}))
        return path, [record for record in records if record["name"] == name and record["type"] == "TXT"]

    def _clear_challenge(self):
        """Remove only the TXT records this run's request created.

        A record is ours when it was absent before the request and created inside the
        request's window, so records of other ACME clients for the same name stay.
        """
        journal = self.state.get("challenge")
        if not journal:
            return
        start = journal["since"] - 60
        end = journal["since"] + REQUEST_SECONDS + 60

        def ours(record):
            created = datetime.fromisoformat(record["created_on"].replace("Z", "+00:00")).timestamp()
            return record["id"] not in journal["before"] and start <= created <= end

        path, records = self._challenges(journal["zone"])
        for record in filter(ours, records):
            self._zone_call(f"{path}/{record['id']}", "DELETE")
        if any(map(ours, self._challenges(journal["zone"])[1])):
            raise RuntimeError("an ACME challenge record from this run remains")
        self._save(challenge=None)

    def _request(self, zone, name, cert_name):
        _, before = self._challenges(zone)
        self._save(challenge={"zone": zone, "before": [record["id"] for record in before], "since": time.time()})
        expires = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(timespec="seconds")
        self._save(dns_token=True)
        done = False
        try:
            token = self._zone_call("/user/tokens", "POST", {
                "name": self.state["token_name"],
                "expires_on": expires.replace("+00:00", "Z"),
                "policies": [{"effect": "allow",
                              "permission_groups": [{"id": DNS_EDIT}, {"id": ZONE_READ}],
                              "resources": {f"com.cloudflare.api.account.zone.{zone}": "*"}}],
            })
            env = {**os.environ, "CF_DNS_API_TOKEN": token["value"], "CF_ZONE_API_TOKEN": token["value"]}
            with (self.directory / "certificate.log").open("wb") as log:
                child = subprocess.Popen([self.config["lego"], "run", "--accept-tos", "--path", str(self.acme),
                                          "--domains", name, "--cert.name", cert_name,
                                          "--dns", "cloudflare", "--no-random-sleep"],
                                         env=env, stdout=log, stderr=subprocess.STDOUT,
                                         preexec_fn=_die_with(os.getpid()))
                try:
                    self._save(lego_pid=child.pid, lego_started=_started(child.pid))
                    if child.wait(timeout=REQUEST_SECONDS):
                        raise subprocess.CalledProcessError(child.returncode, "lego run")
                except BaseException:
                    child.kill()
                    child.wait()
                    raise
                self._save(lego_pid=None)
            done = True
        finally:
            # Each cleanup runs even if another fails; what is left stays journaled for retire,
            # and a cleanup error never hides the request's own failure.
            failures = []
            try:
                self.cloud.revoke_tokens(self.state["token_name"], user=True)
                self._save(dns_token=False)
            except Exception as error:  # noqa: BLE001
                failures.append(error)
            try:
                self._clear_challenge()
            except Exception as error:  # noqa: BLE001
                failures.append(error)
            if failures and done:
                raise failures[0]

    def stats(self):
        out = dict(self.server.stats) if self.server else {}
        if self.relay:
            out["socks5"] = dict(self.relay.stats)
        return out

    def retire(self):
        """Remove every run-owned resource. Safe to repeat and to run after a crash."""
        errors = []
        if not self.state.get("host"):
            return errors
        cfg, host = self.config, self.state["host"]
        steps = []
        if pid := self.state.get("lego_pid"):
            def provisioning():
                # A certificate request still running would recreate what we are about to remove.
                marker, started = self.state.get("wildcard", host), self.state.get("lego_started")
                if _alive(pid, marker, started):
                    os.kill(pid, signal.SIGKILL)
                deadline = time.monotonic() + 10
                while _alive(pid, marker, started):
                    if time.monotonic() > deadline:
                        raise RuntimeError("certificate request process did not stop")
                    time.sleep(0.5)
                self._save(lego_pid=None)
            steps.append(("certificate request", provisioning))
        if self.server:
            def stop():
                self.server.shutdown()
                self.server.server_close()
                self.server = None
            steps.append(("listener", stop))
        if self.relay:
            def stop_relay():
                self.relay.shutdown()
                self.relay.close()
                self.relay = None
            steps.append(("relay", stop_relay))
        if recorded := self.state.get("firewall"):
            # Leases from before the ports were journaled recorded only ``True``.
            ports = recorded["ports"] if isinstance(recorded, dict) else \
                [self.state.get("port", cfg["port"])] + ([self.state["socks_port"]] if self.state.get("socks_port") else [])
            ports = {str(port) for port in ports}
            backends = list(dict.fromkeys(
                _backends() + ([recorded["backend"]] if isinstance(recorded, dict) and "backend" in recorded else [])))

            def tagged():
                # Every chain of the filter table in every iptables variant, so a renamed or
                # reconfigured chain, or a changed iptables alternative, cannot hide a rule.
                # A variant that cannot be listed is reported, and does not stop the others.
                rules, unverified = [], []
                for backend in backends:
                    try:
                        rules += listed(backend)
                    except Exception as error:  # noqa: BLE001 - every other variant is still cleaned
                        unverified.append(f"{backend}: {type(error).__name__}: {error}")
                return rules, unverified

            def listed(backend):
                rules = []
                # Records end only at "\n": a quoted comment may hold other line separators.
                for line in _sudo(_variant(backend), "-w", "5", "-S").split("\n"):
                    try:
                        words = shlex.split(line)
                    except ValueError:
                        # Someone else's rule we cannot parse; ours are generated and always parse.
                        if host in line:
                            raise
                        continue
                    if words[:1] == ["-A"] and "--comment" in words[:-1] and \
                            words[words.index("--comment") + 1] == host:
                        rules.append([backend, *words[1:]])
                return rules

            def removable(rule):
                port = rule[rule.index("--dport") + 1] if "--dport" in rule[:-1] else None
                return rule[-2:] == ["-j", "ACCEPT"] and port in ports

            def accepting(rules):
                return [rule for rule in rules if rule[-2:] == ["-j", "ACCEPT"]]

            def firewall():
                # An insert started by a harness that was killed can still land; its sudo holds the
                # firewall lock until iptables exits. Judge the table only once the lock is free.
                lock = self._firewall_lock()
                try:
                    deadline = time.monotonic() + INSERT_WAIT
                    while True:
                        try:
                            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            break
                        except BlockingIOError:
                            if time.monotonic() > deadline:
                                raise RuntimeError(f"firewall lock for {host} still held by an insert") from None
                            time.sleep(0.2)
                    remove()
                finally:
                    os.close(lock)

            def remove():
                failed = []
                for backend, chain, *rule in tagged()[0]:
                    if removable(rule):
                        try:
                            _sudo(_variant(backend), "-w", "5", "-D", _chain(chain), *rule)
                        except Exception as error:  # noqa: BLE001 - keep removing the rest
                            failed.append(f"delete in {backend} {chain}: {type(error).__name__}: {error}")
                # Other verdicts carrying the hostname (an operator's DROP, say) are left alone;
                # an ACCEPT for any other port is not ours to judge and keeps the marker, as does
                # any variant that could not be listed.
                rules, unverified = tagged()
                left = accepting(rules)
                if left or unverified or failed:
                    raise RuntimeError("; ".join(
                        ([f"{len(left)} ACCEPT rule(s) for {host} remain: "
                          + "; ".join(" ".join(rule) for rule in left)] if left else [])
                        + [f"unverified {u}" for u in unverified] + failed))
                self._save(firewall=False)
            steps.append(("firewall", firewall))
        if self.state.get("dns_token"):
            def token():
                self.cloud.revoke_tokens(self.state["token_name"], user=True)
                self._save(dns_token=False)
            steps.append(("dns token", token))
        if self.state.get("dns") and self.state.get("zone"):
            def dns():
                path = f"/zones/{self.state['zone']}/dns_records"
                # The hostname is unique to this run, so every record under it is ours,
                # including an ACME TXT record left by an interrupted lego run.
                for name in (host, "_acme-challenge." + host):
                    for record in self._zone_call(path + "?" + urllib.parse.urlencode({"name": name})):
                        if record["name"] == name:
                            self._zone_call(f"{path}/{record['id']}", "DELETE")
                    if self._zone_call(path + "?" + urllib.parse.urlencode({"name": name})):
                        raise RuntimeError(f"DNS record {name} remains")
                self._save(dns=False)
            steps.append(("dns", dns))
        if self.state.get("challenge"):
            def challenge():
                # The lock waits out any other run's request before records are judged.
                with self._lock():
                    self._clear_challenge()
            steps.append(("challenge", challenge))
        if self.state.get("certificate"):
            # Only leases from before the shared certificate own a per-host certificate.
            def certificate():
                certificates = self.legacy_acme / "certificates"
                if (certificates / f"{host}.crt").exists():
                    with (self.directory / "revocation.log").open("wb") as log:
                        subprocess.run([cfg["lego"], "certificates", "revoke", "--path", str(self.legacy_acme),
                                        "--cert.name", host, "--reason", "5"],
                                       stdout=log, stderr=subprocess.STDOUT, check=True, timeout=120)
                for suffix in (".key", ".crt", ".issuer.crt", ".json"):
                    (certificates / f"{host}{suffix}").unlink(missing_ok=True)
                self._save(certificate=False)
            steps.append(("certificate", certificate))
        if self.state.get("credentials") or self.state.get("proxy"):
            steps.append(("credentials", lambda: self._save(credentials=None, proxy=None)))
        for label, step in steps:
            if label in ("dns", "challenge", "certificate") and any(e.startswith("certificate request") for e in errors):
                errors.append(f"{label}: skipped while a certificate request may still be running")
                continue
            try:
                step()
            except Exception as error:  # noqa: BLE001 - keep retiring the rest
                errors.append(f"{label}: {type(error).__name__}: {error}")
        for port in [cfg["port"]] + ([self.state["socks_port"]] if self.state.get("socks_port") else []):
            deadline = time.monotonic() + 10
            while self._listening(port):
                if time.monotonic() > deadline:
                    errors.append(f"listener: port {port} still open")
                    break
                time.sleep(1)
        self._save(retired=not errors)
        return errors
