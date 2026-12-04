"""Deployment identifiers from the Wrangler files and operator settings from a local file.

Worker, database, bucket and Workflow names are read from the checked-in Wrangler
configuration so this tool never repeats them. Credentials, hostnames that are not in
Wrangler, the fixture origin and lock paths live in an operator file outside the
repository (``PRODPROOF_CONFIG``).
"""

from dataclasses import dataclass
import json
import os
from pathlib import Path
import tomllib

TARGETS = ("staging", "production")
REPO = Path(__file__).resolve().parents[2]
CONTROL = "workers/control/wrangler.toml"
ARTICLES = "workers/control/wrangler.articles.toml"
PAR2 = "workers/par2-repair/wrangler.toml"
EGRESS = "workers/egress/wrangler.toml"


@dataclass(frozen=True)
class Deployment:
    target: str
    control: str
    articles: str
    par2: str
    egress: str
    database: str
    database_id: str | None
    staging_bucket: str
    completed_bucket: str
    workflow: str
    base_path: str
    route_host: str | None
    metrics_dataset: str | None = None

    @property
    def scripts(self):
        return (self.control, self.articles, self.par2, self.egress)


def _section(doc, target):
    if target == "production":
        return doc
    if target not in TARGETS:
        raise ValueError(f"unknown target {target}")
    return doc.get("env", {}).get(target) or {}


def _one(items, field, label):
    values = [item[field] for item in items or [] if field in item]
    if len(values) != 1:
        raise ValueError(f"{label}: expected exactly one {field}")
    return values[0]


def _binding(items, binding, field, label):
    matches = [item[field] for item in items or [] if item.get("binding") == binding]
    if len(matches) != 1:
        raise ValueError(f"{label}: expected one {binding} binding")
    return matches[0]


def load(target, repo=REPO):
    paths = (CONTROL, ARTICLES, PAR2, EGRESS)
    docs = {path: tomllib.loads((Path(repo) / path).read_text()) for path in paths}
    control, articles, par2, egress = (_section(docs[path], target) for path in paths)
    base = docs[CONTROL]
    names = [section.get("name") for section in (control, articles, par2, egress)]
    if not all(names):
        raise ValueError(f"{target}: every Worker needs a name")
    databases = control.get("d1_databases")
    buckets = control.get("r2_buckets")
    variables = control.get("vars") or {}
    routes = control.get("routes", base.get("routes") if target == "production" else [])
    hosts = [route["pattern"] for route in routes or [] if route.get("custom_domain")]
    return Deployment(
        target=target,
        control=names[0],
        articles=names[1],
        par2=names[2],
        egress=names[3],
        database=_one(databases, "database_name", CONTROL),
        database_id=next((item.get("database_id") for item in databases or []), None),
        staging_bucket=_binding(buckets, "STAGING", "bucket_name", CONTROL),
        completed_bucket=_binding(buckets, "COMPLETED", "bucket_name", CONTROL),
        workflow=_binding(control.get("workflows"), "PIPELINE", "name", CONTROL),
        base_path=variables.get("APP_BASE_PATH", "").rstrip("/"),
        route_host=hosts[0] if len(hosts) == 1 else None,
        metrics_dataset=next((item["dataset"] for item in control.get("analytics_engine_datasets", [])
                              if item.get("binding") == "METRICS"), None),
    )


def read_env(path):
    values = {}
    for line in Path(path).read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.removeprefix("export ").partition("=")
        if sep:
            values[key.strip()] = value.strip().strip('"').strip("'")
    return values


_SECRETS = set()


def register_secret(value):
    if isinstance(value, str) and len(value) >= 6:
        _SECRETS.add(value)
    return value


def redact(text):
    """Replace every resolved secret in text, longest first, so none reaches a receipt or stdout."""
    text = str(text)
    for value in sorted(_SECRETS, key=len, reverse=True):
        text = text.replace(value, "***")
    return text


def secret(ref):
    """Resolve ``{"file": path, "key": NAME}`` (env file) or ``{"file": path, "json": NAME}``."""
    if isinstance(ref, str):
        return register_secret(ref)
    path = Path(ref["file"]).expanduser()
    if "json" in ref:
        value = json.loads(path.read_text())[ref["json"]]
    else:
        value = read_env(path)[ref["key"]]
    if ref.get("public"):
        return value
    return register_secret(value)


def optional_secret(ref):
    try:
        return secret(ref)
    except (FileNotFoundError, KeyError):
        return None


def operator(path=None):
    path = Path(path or os.environ.get("PRODPROOF_CONFIG") or Path.home() / ".config/prodproof/config.json")
    doc = json.loads(path.expanduser().read_text())
    for key in ("cloudflare", "targets"):
        if key not in doc:
            raise ValueError(f"operator config {path} is missing {key}")
    return doc
