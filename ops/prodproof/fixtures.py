"""Deterministic fixture sets with an expected-output manifest.

Every payload byte is SHAKE-256 of a seed, so the expected member digests are known
before anything is uploaded. A fixture directory holds the posted files plus
``expected.json``::

    {"case": str, "root": str (optional), "proof_fixture": str (optional),
     "files": [{"name", "bytes", "sha256"}],
     "members": [{"path", "bytes", "sha256"}]}

``members`` are the paths the pipeline must publish, relative to the job output
folder plus the optional ``root`` folder. Readback requires exactly that key set.
Any directory with that manifest can be used as a custom case.
"""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
from zipfile import ZIP_STORED, ZipFile, ZipInfo

MIB = 1024 * 1024
EPOCH = 315532800  # 1980-01-01, the earliest ZIP timestamp
CASES = ("zip", "repair", "7z")


def payload(seed, size):
    return hashlib.shake_256(seed.encode()).digest(size)


def _members(case, seed):
    return {
        f"{case}/alpha.bin": payload(f"{seed} {case} alpha", 6 * MIB),
        f"{case}/beta.bin": payload(f"{seed} {case} beta", 3 * MIB + 12345),
    }


def _zip(path, members):
    with ZipFile(path, "w", ZIP_STORED) as archive:
        for name, data in members.items():
            info = ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.external_attr = 0o644 << 16
            archive.writestr(info, data, compress_type=ZIP_STORED)


def _run(*command, cwd):
    subprocess.run(command, cwd=cwd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=300)


def build(case, directory, seed="prodproof v1"):
    """Create ``directory`` with the posted files and ``expected.json`` for ``case``."""
    if case not in CASES:
        raise ValueError(f"unknown fixture case {case}; choose from {', '.join(CASES)}")
    directory = Path(directory).resolve()
    directory.mkdir(parents=True)
    members = _members(case, seed)
    stem = hashlib.sha256(f"{seed} {case}".encode()).hexdigest()[:12]
    if case in ("zip", "repair"):
        archive = directory / f"{stem}.zip"
        _zip(archive, members)
        if case == "repair":
            if not shutil.which("par2"):
                raise RuntimeError("the repair case needs the par2 command")
            _run("par2", "create", "-q", "-q", "-r10", "-n1", f"{stem}.par2", archive.name, cwd=directory)
            # Damage one byte inside the first member after parity exists; repair must restore it.
            with archive.open("r+b") as handle:
                handle.seek(2 * MIB + 77)
                original = handle.read(1)
                handle.seek(-1, os.SEEK_CUR)
                handle.write(bytes([original[0] ^ 0xFF]))
    else:
        if not shutil.which("7z"):
            raise RuntimeError("the 7z case needs the 7z command")
        source = directory / ".source"
        for name, data in members.items():
            path = source / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            os.utime(path, (EPOCH, EPOCH))
        _run("7z", "a", "-t7z", "-m0=lzma2:d=16m", "-mx=5", "-mmt=1", str(directory / f"{stem}.7z"), case,
             cwd=source)
        shutil.rmtree(source)
    manifest = {
        "case": case,
        "seed": seed,
        # The pipeline publishes an archive's members under a folder named after the archive.
        "root": stem,
        "files": [{"name": path.name, "bytes": path.stat().st_size,
                   "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
                  for path in sorted(directory.iterdir()) if path.is_file()],
        "members": [{"path": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
                    for name, data in sorted(members.items())],
    }
    if case == "repair":
        manifest["proof_fixture"] = "damaged"
    (directory / "expected.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def load(directory):
    manifest = json.loads((Path(directory) / "expected.json").read_text())
    if not manifest.get("members"):
        raise ValueError(f"{directory}: expected.json lists no members")
    return manifest
