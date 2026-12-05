"""Compact the signed parity-name coverage input for a cloud replay."""

import hashlib
import json
from pathlib import Path
import re
import struct
import zlib


ROW_CAP = 5000
VOLUMES_PER_ARCHIVE = 8
VOLUME_NAME = re.compile(r"(sample-\d+\.zip)\.(\d{3})")


def md5(data):
    return hashlib.md5(data, usedforsecurity=False).digest()


def packet(set_id, label, body):
    tail = set_id + (b"PAR 2.0\0" + label).ljust(16, b"\0") + body
    return b"PAR2\0PKT" + struct.pack("<Q", 32 + len(tail)) + md5(tail) + tail


def parity_index(files):
    block_size = 4096
    records = {}
    for name, body in files.items():
        name = name.encode("ascii")
        identity = md5(body[:16384]) + struct.pack("<Q", len(body)) + name
        file_id = md5(identity)
        description = file_id + md5(body) + identity + bytes(-len(name) % 4)
        checksums = [file_id]
        for offset in range(0, len(body), block_size):
            block = body[offset:offset + block_size].ljust(block_size, b"\0")
            checksums.append(md5(block) + struct.pack("<I", zlib.crc32(block)))
        records[file_id] = (description, b"".join(checksums))
    main = struct.pack("<QI", block_size, len(records)) + b"".join(sorted(records))
    set_id = md5(main)
    return packet(set_id, b"Main", main) + b"".join(
        packet(set_id, b"FileDesc", desc) + packet(set_id, b"IFSC", checksums)
        for desc, checksums in records.values()
    )


def compact_coverage(source: Path, destination: Path):
    """Repartition the verified ZIP bytes and rebuild their PAR2 name index."""
    manifest = json.loads((source / "expected.json").read_text())
    archives = {}
    for entry in sorted(manifest["files"], key=lambda entry: entry["name"]):
        name = entry["name"]
        volume = VOLUME_NAME.fullmatch(name)
        if volume is None:
            if name not in {"00-truncated.par2", "01-covered.par2"}:
                raise ValueError(f"unexpected coverage fixture file: {name}")
            continue
        parts = archives.setdefault(volume[1], [])
        if int(volume[2]) != len(parts) + 1:
            raise ValueError(f"nonconsecutive coverage volume: {name}")
        parts.append((source / name).read_bytes())
    if len(archives) != len(manifest["members"]) or not archives:
        raise ValueError("coverage needs one split ZIP per expected member")

    files = {}
    for name, parts in archives.items():
        body = b"".join(parts)
        if len(body) < VOLUMES_PER_ARCHIVE:
            raise ValueError(f"coverage archive is too small to split: {name}")
        for volume in range(VOLUMES_PER_ARCHIVE):
            start = volume * len(body) // VOLUMES_PER_ARCHIVE
            end = (volume + 1) * len(body) // VOLUMES_PER_ARCHIVE
            files[f"{name}.{volume + 1:03d}"] = body[start:end]
    files["01-covered.par2"] = parity_index(files)
    files["00-truncated.par2"] = (source / "00-truncated.par2").read_bytes()
    destination.mkdir(parents=True, exist_ok=False)
    for name, body in files.items():
        (destination / name).write_bytes(body)
    manifest["files"] = [{"name": name, "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}
                         for name, body in sorted(files.items())]
    (destination / "expected.json").write_text(json.dumps(manifest, indent=2) + "\n")


def check_replay_budget(jobs, files, articles):
    # Allow for initialization/cleanup, per-job state and index/audit writes,
    # per-file progress, staging and receipts, and article accounting.
    estimate = 512 + 256 * jobs + 24 * files + 4 * articles
    if estimate > ROW_CAP:
        raise ValueError(f"parity replay estimates {estimate} D1 writes (cap {ROW_CAP}); run scale locally")
    return estimate
