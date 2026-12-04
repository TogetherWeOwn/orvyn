"""Run the reviewed sweep behind a restricted SSH key on the operations host."""

import argparse
import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_site_sweep as sweep


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--account", required=True)
    parser.add_argument("--auth-file", type=Path, required=True)
    args = parser.parse_args()
    action = os.environ.get("SSH_ORIGINAL_COMMAND")
    if action not in ("sweep", "selftest"):
        raise SystemExit("expected sweep or selftest")
    if not re.fullmatch(r"[a-z0-9]{2,20}", args.project):
        raise SystemExit("invalid project")
    if not re.fullmatch(r"[a-f0-9]{32}", args.account):
        raise SystemExit("invalid account")

    credentials = {}
    for line in args.auth_file.read_text().splitlines():
        key, sep, value = line.strip().removeprefix("export ").partition("=")
        if sep and key in ("CLOUDFLARE_EMAIL", "CLOUDFLARE_GLOBAL_API_KEY"):
            credentials[key] = value.strip().strip('"').strip("'")
    headers = {"X-Auth-Email": credentials["CLOUDFLARE_EMAIL"],
               "X-Auth-Key": credentials["CLOUDFLARE_GLOBAL_API_KEY"]}
    opener = build_opener(NoRedirect())

    def request(method, url, _token, body=None, ctype="application/json"):
        destination = urlsplit(url)
        if (destination.scheme, destination.netloc) != ("https", "api.cloudflare.com") or not (
            destination.path.startswith(f"/client/v4/accounts/{args.account}/")
        ):
            raise RuntimeError("unexpected Cloudflare destination")
        data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
        req = Request(url, method=method, data=data, headers={**headers, "Content-Type": ctype})
        try:
            with opener.open(req, timeout=60) as response:
                return response.status, json.loads(response.read() or b"{}")
        except HTTPError as error:
            return error.code, {}

    def lookup(number):
        try:
            result = subprocess.run(["gh", "pr", "view", str(number), "--repo", args.repository,
                                     "--json", "state", "--jq", ".state"], capture_output=True,
                                    text=True, timeout=20)
        except (OSError, subprocess.TimeoutExpired):
            return None
        return result.stdout.strip().lower() if result.returncode == 0 else None

    if action == "selftest":
        code, result = request("GET", f"{sweep.CF}/accounts/{args.account}/workers/subdomain", "")
        if code != 200:
            raise SystemExit(f"workers.dev lookup failed: {code}")
        os.environ.update(CLOUDFLARE_API_TOKEN="", CLOUDFLARE_ACCOUNT_ID=args.account,
                          WORKERS_DEV_SUBDOMAIN=result["result"]["subdomain"], TEST_SITE_PROJECT=args.project)
        sweep.http = request
        runpy.run_path(str(Path(__file__).with_name("test_site_selftest.py")), run_name="__main__")
        return 0

    cf = sweep.Cloudflare("", args.account, http=request)
    return sweep.main(["--project", args.project, "--apply"], cf=cf, pr_lookup=lookup)


if __name__ == "__main__":
    sys.exit(main())
