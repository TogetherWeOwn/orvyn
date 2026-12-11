#!/usr/bin/env python3
import argparse, re, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CONFIGS = {
    "control": "workers/control/wrangler.toml",
    "articles": "workers/control/wrangler.articles.toml",
    "par2": "workers/par2-repair/wrangler.toml",
    "egress": "workers/egress/wrangler.toml",
}
STAGING_D1 = 'database_name = "nzb-control-staging"'


def site_names(prefix):
    return {
        "nzb-control-staging": prefix,
        "nzb-articles-staging": f"{prefix}-articles",
        "nzb-par2-staging": f"{prefix}-par2",
        "nzb-egress-staging": f"{prefix}-egress",
        "nzb-download-staging": f"{prefix}-download",
        "nzb-stage-input": f"{prefix}-input",
        "nzb-stage-output": f"{prefix}-output",
    }


def render(role, text, prefix, database_id, extra_vars=()):
    section = "\n[env.staging]\n"
    if section not in text:
        raise ValueError(f"{CONFIGS[role]} has no [env.staging] block")
    head, tail = text.split(section, 1)
    tail = tail.replace(STAGING_D1, f'database_name = "{prefix}-db"\ndatabase_id = "{database_id}"')
    for old, new in site_names(prefix).items():
        tail = tail.replace(old, new)
    if role == "control":
        tail = tail.replace("workers_dev = false", "workers_dev = true", 1)
        tail = tail.replace('PUBLISH_COMPOSE = "on"', 'PUBLISH_COMPOSE = "off"')
        if extra_vars:
            lines = "".join(f'{n} = "{v}"\n' for n, v in extra_vars)
            tail = tail.replace("[env.staging.vars]\n", "[env.staging.vars]\n" + lines, 1)
    return head + section + tail


def output_path(role):
    path = ROOT / CONFIGS[role]
    return path.with_name(path.name.replace("wrangler", "wrangler.preview", 1))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", default="orvyn")
    ap.add_argument("--key", required=True)
    ap.add_argument("--database-id", required=True)
    ap.add_argument("--var", action="append", default=[], help="NAME=VALUE added to the control Worker's variables")
    a = ap.parse_args(argv)
    if not re.fullmatch(r"[a-z0-9]{2,20}", a.project) or not re.fullmatch(r"[a-z][a-z0-9]{0,23}", a.key):
        raise SystemExit("project and key must be lower-case letters and digits")
    if not re.fullmatch(r"[0-9a-f-]{36}", a.database_id):
        raise SystemExit("database id must be a UUID")
    extra = []
    for item in a.var:
        name, sep, value = item.partition("=")
        if not sep or not re.fullmatch(r"[A-Z][A-Z0-9_]*", name) or not re.fullmatch(r"[A-Za-z0-9:/._-]*", value):
            raise SystemExit(f"bad --var {name!r}")
        if value:
            extra.append((name, value))
    prefix = f"ts-{a.project}-{a.key}"
    for role, rel in CONFIGS.items():
        output_path(role).write_text(render(role, (ROOT / rel).read_text(), prefix, a.database_id, extra))
    print(prefix)


if __name__ == "__main__":
    sys.exit(main())
