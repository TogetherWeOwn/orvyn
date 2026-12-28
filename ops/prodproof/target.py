import json
import urllib.parse

from cloud import HttpError, request
from deployment import optional_secret, redact, secret


def job_lists(payload):
    """Whether an /api/jobs answer holds the lists and totals that the dashboard renders."""
    return all(isinstance(payload[name], list) and type(payload[f"{name}_total"]) is int
               for name in ("queue", "history"))


class Target:
    def __init__(self, name, config, deployment):
        self.name = name
        self.deployment = deployment
        ref = config.get("url", deployment.route_host)
        url = secret({**ref, "public": True}) if isinstance(ref, dict) else ref
        url = url if "://" in url else "https://" + url
        if urllib.parse.urlsplit(url).scheme != "https":
            raise ValueError(f"{name}: the target URL must use HTTPS")
        self.url = url.rstrip("/")
        self.access = {"CF-Access-Client-Id": secret(config["access_client_id"]),
                       "CF-Access-Client-Secret": secret(config["access_client_secret"])}
        self.keys = [key for key in (optional_secret(ref) for ref in config["api_keys"]) if key]
        if not self.keys:
            raise RuntimeError(f"{name}: no API key resolved")

    def raw(self, path, method="GET", body=None, ctype="application/json", headers=None):
        last = None
        for key in dict.fromkeys(self.keys):
            try:
                return request(self.url + path, method, body,
                               {**self.access, "X-API-Key": key, "Content-Type": ctype, **(headers or {})})
            except HttpError as error:
                if error.status != 401:
                    raise
                last = error
        raise last

    def json(self, path, method="GET", body=None, ctype="application/json"):
        status, headers, raw = self.raw(path, method, body, ctype)
        if status != 200 or "json" not in headers.get("Content-Type", ""):
            raise RuntimeError(f"{self.name} {urllib.parse.urlsplit(path).path} returned {status}")
        return json.loads(raw)

    def mode(self, mode, method="GET", **params):
        query = urllib.parse.urlencode({"mode": mode, **params})
        return self.json(f"/api?{query}", method)

    def settings(self):
        _, headers, raw = self.raw("/api/settings")
        return json.loads(raw), headers["X-Settings-Revision"]

    def save_settings(self, edit):
        config, revision = self.settings()
        edit(config)
        _, headers, raw = self.raw("/api/settings", "PUT", config, headers={"X-Settings-Revision": revision})
        if json.loads(raw).get("status") is not True:
            raise RuntimeError(f"{self.name}: settings update was rejected")
        updated = headers.get("X-Settings-Revision")
        if not updated or updated == revision:
            raise RuntimeError(f"{self.name}: settings revision did not change")

    def submit(self, name, nzb, pp=3, priority=0, proof_fixture=None):
        params = {"mode": "addfile", "name": name, "pp": pp, "priority": priority}
        if proof_fixture is not None:
            params["proof_fixture"] = proof_fixture
        query = urllib.parse.urlencode(params)
        result = self.json(f"/api?{query}", "POST", nzb, "application/x-nzb")
        [job] = result["nzo_ids"]
        return job

    def history(self, job, archive=0):
        return self.mode("history", nzo_ids=job, archive=archive)["history"]["slots"]

    def audit(self, job):
        return self.json(f"/api/audit/{urllib.parse.quote(job)}")

    def probe(self):
        failures = []
        mounts = list(dict.fromkeys(("", self.deployment.base_path)))
        for path, kind in [(mount + "/", "text/html") for mount in mounts]:
            try:
                status, headers, _ = self.raw(path)
                if status != 200 or kind not in headers.get("Content-Type", ""):
                    failures.append(f"{path} {status}")
            except Exception as error:  # noqa: BLE001 - every failure is a probe result
                failures.append(redact(f"{path} {type(error).__name__}: {error}"))
        for label, call in (
            ("version", lambda: self.mode("version")["version"]),
            ("queue", lambda: isinstance(self.mode("queue")["queue"]["slots"], list) or None),
            ("media-client", lambda: self.json("/api/media-client")["api_path"] == "/api" or None),
            *((f"{mount}/api/jobs", lambda mount=mount: job_lists(self.json(f"{mount}/api/jobs")))
              for mount in mounts),
        ):
            try:
                if not call():
                    failures.append(label)
            except Exception as error:  # noqa: BLE001
                failures.append(redact(f"{label} {type(error).__name__}: {error}"))
        return failures
