"""Offline comparison of two successful single-job archive proof receipts."""

from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

from job_cost import R2_A, R2_B, R2_FREE, iso

GIB = 1 << 30
TRANSPORTS = {"direct": "direct_tls", "direct_tls": "direct_tls", "socks5": "socks5"}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def count(value):
    require(type(value) is int and value >= 0, "expected a nonnegative integer")
    return value


def unique_object(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate JSON field")
    return result


def invalid_constant(_value):
    raise ValueError("nonfinite JSON value")


def read_json(path):
    return json.loads(Path(path).read_bytes(), object_pairs_hook=unique_object, parse_constant=invalid_constant)


def signed_fixture(args):
    # Verify a copy so the file checked by OpenSSL is exactly what we parse and hash.
    raw = Path(args.manifest).read_bytes()
    with TemporaryDirectory() as directory:
        manifest = Path(directory) / "manifest.json"
        manifest.write_bytes(raw)
        verified = subprocess.run(
            ["openssl", "pkeyutl", "-verify", "-rawin", "-pubin",
             "-inkey", args.public_key, "-sigfile", args.signature, "-in", str(manifest)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False,
        )
        require(verified.returncode == 0, "fixture manifest signature verification failed")
        fixture = read_json(manifest)
    return fixture, hashlib.sha256(raw).hexdigest()


def named_entries(entries, name):
    require(isinstance(entries, list) and entries, "missing fixture files or readback digests")
    found = {}
    for entry in entries:
        path = entry[name]
        require(isinstance(path, str) and path and path not in found, "invalid or duplicate fixture path")
        found[path] = entry
    return found


def member_digests(entries):
    digests = {}
    for path, entry in named_entries(entries, "path").items():
        digest = entry["sha256"]
        require(re.fullmatch(r"[a-f0-9]{64}", digest), "invalid SHA-256 digest")
        digests[path] = (count(entry["bytes"]), digest)
    return digests


def step(proof, name):
    matches = [entry for entry in proof["steps"] if entry["step"] == name]
    require(len(matches) == 1, f"expected one {name} step")
    return matches[0]


def validate_proof(path, fixture, summary, members):
    proof = read_json(path)
    if "proof" in proof:
        outer, proof = proof, proof["proof"]
        require(outer.get("schema") == "prodproof/1" and outer.get("command") == "run"
                and outer.get("ok") is True
                and all(outer[key] == proof[key] for key in ("sha", "target")), "invalid outer run receipt")
    require(proof.get("cleanup_errors") == [] and proof.get("settings_identical") is True
            and step(proof, "cleanup_audit").get("clean") is True
            and count(step(proof, "restore")["errors"]) == 0,
            "proof cleanup failed or was unverified")
    require(proof.get("ok") is True, "proof did not pass")
    require(re.fullmatch(r"[a-f0-9]{40}", proof["sha"]), "invalid build SHA")
    require(proof["transport"] in TRANSPORTS, "unknown transport")
    case = fixture["case"]
    require(set(proof["jobs"]) == {case}, "proof job does not match signed fixture case")
    fixtures = step(proof, "fixtures")
    articles = count(fixtures["articles"])
    require(articles > 0, "proof fixture contains no articles")
    require(fixtures["cases"] == {case: summary}, "proof fixture counts or input bytes differ from manifest")
    job = proof["jobs"][case]
    require(job.get("cleanup") == {}, "job cleanup failed or was unverified")
    require(job["state"] == "completed", "job did not complete")
    matches = {"matched": len(members), "expected": len(members)}
    require(proof["sha256"] == matches and job["published"] == len(members)
            and all(entry.get("ok") is True for entry in job["readback"])
            and member_digests(job["readback"]) == members, "readback digests differ from signed fixture")
    root = fixture.get("root", "").strip("/")
    prefix = job["prefix"] + (root + "/" if root else "")
    require(all(entry["key"] == prefix + entry["path"] for entry in job["readback"]),
            "readback keys differ from signed fixture")
    stage = job["stage_receipt"]
    require(stage.get("schema") == "job-receipt/v1" and stage["job_id"] == job["id"]
            and stage["state"] == "completed", "missing or mismatched stage receipt")
    require(stage["decoded_bytes"] == stage["stages"]["fetch"]["bytes"] == summary["bytes"]
            and stage["stages"]["publish"]["bytes"] == sum(size for size, _ in members.values()),
            "stage bytes differ from signed fixture")
    return proof, job, articles


def measurements(job):
    receipt = job["stage_receipt"]
    stages = {}
    for name, row in receipt["stages"].items():
        window_ms = count(row["last_ms"]) - count(row["first_ms"])
        require(window_ms >= 0, "invalid stage time window")
        stages[name] = {
            "elapsed_ms": window_ms,
            "wall_ms": count(row["wall_ms"]),
            "d1_queries": count(row["d1_queries"]),
        }
    totals = {
        "elapsed_ms": count(receipt["wall_ms"]),
        "step_wall_ms": count(receipt["totals"]["wall_ms"]),
        "d1_queries": count(receipt["totals"]["d1_queries"]),
    }
    require(totals["step_wall_ms"] == sum(stage["wall_ms"] for stage in stages.values()),
            "step wall total differs from its stage durations")
    require(totals["d1_queries"] == sum(stage["d1_queries"] for stage in stages.values()),
            "D1 total differs from its stage counts")
    return totals, stages


def proof_site(proof):
    serving = step(proof, "preflight")["serving"]
    controls = [name for name in serving if name.endswith("-control")]
    require(proof["target"] == "test-site" and len(controls) == 1, "expected isolated test-site preflight")
    return controls[0].removesuffix("-control"), serving


def site_cleanup(paths, proof):
    inventory, removed = (read_json(path) for path in paths)
    site, serving = proof_site(proof)
    buckets = {f"{site}-input", f"{site}-output"}
    require(set(inventory) == buckets and all(
        set(bucket) == {"objects", "multipart"} and all(count(value) == 0 for value in bucket.values())
        for bucket in inventory.values()
    ), "site bucket cleanup failed or was unverified")
    expected = ({"/workers/scripts/" + name for name in serving}
                | {"/r2/buckets/" + name for name in buckets}
                | {f"/workflows/{site}-pipeline"})
    resource_kinds = Counter(path.rsplit("/", 1)[0] for path in removed.keys() - expected)
    require(expected <= removed.keys() and all(value is True for value in removed.values())
            and resource_kinds == {"/d1/database": 1, "/access/apps": 1, "/access/service_tokens": 1},
            "site resource removal failed or was unverified")


def cpu_metrics(path, proof, job):
    meter = read_json(path)
    stage = job["stage_receipt"]
    site, _ = proof_site(proof)
    require(meter["partial"] is False and meter["sha"] == proof["sha"] and meter["site"] == site
            and meter["window_ms"] == [job["submitted"] * 1000, (job["finished"] + 1) * 1000]
            and meter["stages"] == stage["stages"] and meter["staged_bytes"] == stage["decoded_bytes"]
            and meter["sha256_pass"] == job["published"],
            "CPU measurement is partial or does not match the proof")
    role_ms = Counter()
    invocations = Counter()
    for row in meter["trace_split"]:
        role_ms[row["role"]] += count(row["cpu_ms"])
        invocations[row["role"], row["route"]] += count(row["invocations"])
    require(set(role_ms) == {"articles", "par2"}
            and meter["total_cpu_seconds"] == {role: ms / 1000 for role, ms in role_ms.items()},
            "CPU trace totals differ from the recorded role totals")
    stages = stage["stages"]
    verify = sum(invocations["par2", route] for route in ("/verify", "/stripe", "/part"))
    require(invocations["articles", "/articles"] >= stages["fetch"]["service_calls"]
            and invocations["par2", "/publish"] >= stages["publish"]["service_calls"]
            and verify >= stages.get("verify", {}).get("service_calls", 0), "CPU trace coverage is incomplete")
    return {
        "total_ms": sum(role_ms.values()),
        "cpu_seconds_per_staged_gb": sum(role_ms.values()) * 1_000_000 / stage["decoded_bytes"],
        **{f"{role}_ms": ms for role, ms in role_ms.items()},
    }


def r2_metrics(path, proof, job):
    meter = read_json(path)
    publish = job["stage_receipt"]["stages"]["publish"]
    site, _ = proof_site(proof)
    start, end = publish["first_ms"], publish["last_ms"]
    output_gib = count(publish["bytes"]) / GIB
    require(output_gib > 0, "R2 measurement requires positive published bytes")
    require(meter["sha"] == proof["sha"] and meter["cleanup"] == {} and meter["sha256"] == proof["sha256"]
            and meter["output_gib"] == output_gib
            and meter["publish_window"] == {"start": iso(start), "end": iso(end)}
            and meter["publish_service_calls"] == publish["service_calls"],
            "R2 measurement does not match the proof's publish window")
    reads, writes = f"{site}-input", f"{site}-output"
    requests = {}
    for row in meter["r2_analytics"]:
        bucket, action = row["dimensions"]["bucketName"], row["dimensions"]["actionType"]
        key = (bucket, action)
        require(bucket in (reads, writes) and key not in requests
                and action in R2_A | R2_B | R2_FREE, "unexpected or duplicate R2 analytics row")
        requests[key] = count(row["sum"]["requests"])
    class_b = sum(n for (_, action), n in requests.items() if action in R2_B)
    staging_gets = requests.get((reads, "GetObject"), 0)
    upload_parts = requests.get((writes, "UploadPart"), 0)
    require(class_b == meter["publish_class_b"] and staging_gets == meter["staging_gets"] > 0
            and upload_parts == meter["output_upload_parts"] > 0, "R2 analytics totals differ from the measurement")
    return {
        "publish_class_a": sum(n for (_, action), n in requests.items() if action in R2_A),
        "publish_class_b": class_b,
        "publish_class_b_per_gib": class_b / output_gib,
        "staging_gets": staging_gets,
        "output_upload_parts": upload_parts,
    }


def deltas(before, after):
    result = {}
    for key in sorted(before.keys() | after.keys()):
        old, new = before.get(key), after.get(key)
        result[key] = {"before": old, "after": new, "delta": new - old if None not in (old, new) else None}
    return result


INPUT_ERRORS = (AttributeError, KeyError, TypeError, ValueError, OSError, OverflowError)


def read_arm(args, arm, index, fixture, summary, members):
    try:
        proof, job, articles = validate_proof(getattr(args, arm), fixture, summary, members)
        totals, stages = measurements(job)
        if cleanup := getattr(args, f"{arm}_site"):
            site_cleanup(cleanup, proof)
        return {
            "identity": {"sha": proof["sha"], "job_id": job["id"]},
            "target": proof["target"], "transport": TRANSPORTS[proof["transport"]], "articles": articles,
            "totals": totals, "stages": stages,
            "cpu": cpu_metrics(args.cpu[index], proof, job) if args.cpu else None,
            "r2": r2_metrics(args.r2[index], proof, job) if args.r2 else None,
        }
    except INPUT_ERRORS as error:
        raise ValueError(f"{arm}: {error}") from error


def compare(args):
    fixture, digest = signed_fixture(args)
    files = named_entries(fixture["files"], "name")
    members = member_digests(fixture["members"])
    size = sum(count(entry["bytes"]) for entry in files.values())
    require(size > 0, "signed fixture contains no input bytes")
    summary = {"bytes": size, "files": len(files), "members": len(members)}
    before = read_arm(args, "before", 0, fixture, summary, members)
    after = read_arm(args, "after", 1, fixture, summary, members)
    require(before["target"] == after["target"], "proof targets differ")
    require(before["transport"] == after["transport"], "proof transport differs")
    require(before["articles"] == after["articles"], "fixture article counts differ")
    require(before["identity"]["job_id"] != after["identity"]["job_id"], "before and after refer to the same job")
    old_stages, new_stages = before["stages"], after["stages"]
    return {
        "ok": True,
        "fixture": {"case": fixture["case"], "manifest_sha256": digest, **summary},
        "target": before["target"],
        "transport": before["transport"],
        "before": before["identity"],
        "after": after["identity"],
        "totals": deltas(before["totals"], after["totals"]),
        "stages": {name: deltas(old_stages.get(name, {}), new_stages.get(name, {}))
                   for name in sorted(old_stages.keys() | new_stages.keys())},
        "cpu": deltas(before["cpu"], after["cpu"]) if args.cpu else None,
        "r2": deltas(before["r2"], after["r2"]) if args.r2 else None,
        "cleanup": {"jobs": "clean", "sites": "removed" if args.before_site else None},
    }


def command(args):
    try:
        require(bool(args.before_site) == bool(args.after_site), "supply cleanup evidence for both sites")
        report = compare(args)
    except INPUT_ERRORS as error:
        print(json.dumps({"ok": False, "error": str(error)}))
        return 1
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


def add_parser(sub):
    parser = sub.add_parser("compare", help="compare two archive proof receipts offline")
    parser.add_argument("before")
    parser.add_argument("after")
    parser.add_argument("--manifest", required=True, help="signed fixture manifest JSON")
    parser.add_argument("--signature", required=True, help="detached manifest signature")
    parser.add_argument("--public-key", required=True, help="trusted fixture signing public key PEM")
    parser.add_argument("--cpu", nargs=2, metavar=("BEFORE", "AFTER"), help="paired Worker CPU measurements")
    parser.add_argument("--r2", nargs=2, metavar=("BEFORE", "AFTER"), help="paired publish-window R2 measurements")
    parser.add_argument("--before-site", nargs=2, metavar=("INVENTORY", "REMOVED"), help="before site cleanup evidence")
    parser.add_argument("--after-site", nargs=2, metavar=("INVENTORY", "REMOVED"), help="after site cleanup evidence")
    parser.set_defaults(func=command)
