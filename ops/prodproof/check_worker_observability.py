"""Verify the four production Workers' live observability settings for a pinned release."""

import argparse
from http.client import HTTPException
import json
from pathlib import Path
import re
import subprocess
import sys
import tomllib
from urllib.parse import quote

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cloud
import deployment


CONFIGS = (deployment.CONTROL, deployment.ARTICLES, deployment.PAR2, deployment.EGRESS)
SHA = re.compile(r"[a-f0-9]{40}")
UUID = re.compile(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
MISSING = object()


def expected_settings(obs):
    logs = obs["logs"]
    traces = obs["traces"]
    # Wrangler inherits the common log rate and persists both signals by default.
    expected = {
        "enabled": obs["enabled"],
        "head_sampling_rate": obs["head_sampling_rate"],
        "redact_query_string": obs["redact_query_string"],
        "logs.enabled": logs["enabled"],
        "logs.head_sampling_rate": logs.get("head_sampling_rate", obs["head_sampling_rate"]),
        "logs.invocation_logs": logs["invocation_logs"],
        "logs.persist": logs.get("persist", True),
        "traces.enabled": traces["enabled"],
        "traces.head_sampling_rate": traces["head_sampling_rate"],
        "traces.persist": traces.get("persist", True),
        "issues.enabled": obs["issues"]["enabled"],
    }
    for field, value in expected.items():
        if field.endswith("head_sampling_rate"):
            valid = type(value) in (int, float) and 0 <= value <= 1
        else:
            valid = type(value) is bool
        if not valid:
            raise ValueError(f"invalid pinned observability setting {field}")
    return expected


def load_expected(release):
    workers = {}
    for path in CONFIGS:
        result = subprocess.run(
            ["git", "show", f"{release}:{path}"], cwd=deployment.REPO, capture_output=True,
            text=True, timeout=15, check=False,
        )
        if result.returncode:
            raise ValueError(f"cannot read {path} at the pinned release")
        try:
            config = tomllib.loads(result.stdout)
            script = config["name"]
            if not isinstance(script, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", script):
                raise ValueError("invalid Worker name")
            if script in workers:
                raise ValueError("duplicate Worker name")
            workers[script] = expected_settings(config["observability"])
        except (KeyError, AttributeError, TypeError, ValueError):
            raise ValueError(f"invalid production observability config in {path}") from None
    return workers


def cloudflare_reader(token_env, account):
    values = deployment.read_env(token_env)
    accounts = (values.get("CLOUDFLARE_ACCOUNT_IDS") or values.get("CLOUDFLARE_ACCOUNT_ID", "")).split(",")
    accounts = [value.strip() for value in accounts]
    if account is None and len(accounts) == 1:
        account = accounts[0]
    if not account or not re.fullmatch(r"[a-f0-9]{32}", account) or account not in accounts:
        raise ValueError("select a valid account from the token file with --account-id")
    token = values.get("CLOUDFLARE_API_TOKEN")
    if not token:
        raise ValueError("missing Cloudflare API token")

    def get(path):
        url = f"{cloud.API}/accounts/{account}{path}"
        try:
            _, _, body = cloud.request(url, method="GET", headers={"Authorization": f"Bearer {token}"}, timeout=15)
            response = json.loads(body)
        except cloud.HttpError as error:
            raise ValueError(f"Cloudflare HTTP {error.status} on {path.rsplit('/', 1)[-1]}") from None
        except (HTTPException, OSError, ValueError):
            raise ValueError("Cloudflare response unavailable or invalid") from None
        if not isinstance(response, dict) or response.get("success") is not True:
            raise ValueError("Cloudflare request failed")
        result = response.get("result")
        if not isinstance(result, dict):
            raise ValueError("Cloudflare result missing or invalid")
        return result

    return get


def serving(get, path):
    # Cloudflare lists Worker deployments newest first, including rollbacks.
    deployments = get(f"{path}/deployments").get("deployments")
    if not isinstance(deployments, list) or not deployments or not isinstance(deployments[0], dict):
        raise ValueError("missing serving deployment")
    active = deployments[0]
    versions = active.get("versions")
    if not isinstance(versions, list) or len(versions) != 1 or not isinstance(versions[0], dict):
        raise ValueError("expected one serving version at 100%")
    version = versions[0]
    if version.get("percentage") != 100:
        raise ValueError("expected one serving version at 100%")
    ids = active.get("id"), version.get("version_id")
    if any(not isinstance(value, str) or not UUID.fullmatch(value) for value in ids):
        raise ValueError("missing or invalid deployment or version ID")
    return ids


def compare_settings(expected, observed):
    for field, value in expected.items():
        actual = observed
        for key in field.split("."):
            actual = actual.get(key, MISSING) if isinstance(actual, dict) else MISSING
        if actual is MISSING:
            yield f"observability.{field} missing"
        elif type(actual) not in ((bool,) if type(value) is bool else (int, float)):
            yield f"observability.{field} has an invalid type"
        elif actual != value:
            yield f"observability.{field} expected {value}, got {actual}"


def check(get, workers, release):
    paths = {name: f"/workers/scripts/{quote(name, safe='')}" for name in workers}
    before = {}
    findings = {name: [] for name in workers}
    for name, path in paths.items():
        try:
            before[name] = serving(get, path)
        except ValueError as error:
            findings[name].append(str(error))

    for name, (_, version) in before.items():
        path = paths[name]
        try:
            detail = get(f"{path}/versions/{version}")
            annotations = detail.get("annotations")
            tag = annotations.get("workers/tag") if isinstance(annotations, dict) else None
            if detail.get("id") != version:
                findings[name].append("version detail does not match the serving version ID")
            if tag != release:
                actual = tag if isinstance(tag, str) and SHA.fullmatch(tag) else "missing or invalid"
                findings[name].append(f"serving version release tag {actual}, expected {release}")
            settings = get(f"{path}/settings")
            findings[name].extend(compare_settings(workers[name], settings.get("observability")))
        except ValueError as error:
            findings[name].append(str(error))

    for name, snapshot in before.items():
        try:
            if serving(get, paths[name]) != snapshot:
                findings[name].append("serving deployment changed during the check")
        except ValueError as error:
            findings[name].append(f"could not confirm serving deployment ({error})")
    return findings


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", required=True, help="full Git SHA of the expected live release")
    parser.add_argument("--token-env", required=True, type=Path, help="env file with a Workers Scripts Read token")
    parser.add_argument("--account-id", help="select the account when the token file lists multiple accounts")
    args = parser.parse_args(argv)
    passed = 0
    release = args.release if SHA.fullmatch(args.release) else None
    try:
        if release is None:
            raise ValueError("release must be a full lowercase Git SHA")
        workers = load_expected(release)
        reader = cloudflare_reader(args.token_env, args.account_id)
        findings = check(reader, workers, release)
        for worker, errors in findings.items():
            for error in errors:
                print(f"{worker}: {error}", file=sys.stderr)
        passed = sum(not errors for errors in findings.values())
    except (OSError, subprocess.TimeoutExpired, UnicodeError):
        print("could not read pinned configs or token file", file=sys.stderr)
    except ValueError as error:
        print(error, file=sys.stderr)
    ok = passed == len(CONFIGS)
    verdict = "PASS" if ok else "FAIL"
    target = f"release {release}" if release else "the pinned release"
    print(f"{verdict} {passed}/{len(CONFIGS)} Workers match observability settings for {target}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
