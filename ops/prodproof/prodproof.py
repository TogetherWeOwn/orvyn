#!/usr/bin/env python3
"""Deterministic production proof: one command, one verdict line, one receipt JSON.

  prodproof.py preflight --target production --sha SHA
  prodproof.py run --target production --sha SHA [--case zip --case repair --case 7z | --case DIR]
                   [--watch 30] [--out DIR]
  prodproof.py watch --target production [--minutes 30]
  prodproof.py recover RUN_DIR
  prodproof.py fixture CASE DIR
  prodproof.py triage RECEIPT
  prodproof.py compare BEFORE AFTER --manifest FILE --signature FILE --public-key FILE

Exit status: 0 PASS, 1 FAIL, 2 usage or configuration error. stdout carries exactly one
verdict line for live proofs. Compare emits JSON. See docs/operations/01_control-worker.md.
"""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

import cloud as cloud_api
import compare
import deployment
import fixtures
import origin
import proof
import target as target_api
import triage
import watch as watch_api

SCHEMA = "prodproof/1"


def stamp():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def clef_config(operator):
    refs = operator.get("clef")
    if not refs:
        return None
    account, token = (deployment.optional_secret(refs.get(key)) for key in ("account", "token"))
    return {"account": account, "token": token} if account and token else None


def verdict(receipt):
    words = ["PASS" if receipt["ok"] else "FAIL", "prodproof", receipt["command"], receipt["target"]]
    if receipt.get("sha"):
        words.append(receipt["sha"][:12])
    run = receipt.get("proof") or {}
    if run.get("jobs"):
        words.append("cases=" + ",".join(run["jobs"]))
    if run.get("sha256"):
        words.append(f"sha256={run['sha256']['matched']}/{run['sha256']['expected']}")
    if "cleanup_errors" in run:
        audits = [job.get("cleanup") for job in run["jobs"].values()]
        if any(audits):
            words.append("cleanup=dirty")
        elif not audits or any(audit is None for audit in audits):
            words.append("cleanup=unverified")
        else:
            words.append("cleanup=" + ("dirty" if run["cleanup_errors"] else "clean"))
    if run.get("jobs"):
        seconds = [job["seconds"] for job in run["jobs"].values() if "seconds" in job]
        if seconds:
            words.append(f"slowest={max(seconds)}s")
    if seen := receipt.get("watch"):
        errors = seen.get("workers", {}).get("errors", "?")
        words.append(f"watch={seen['minutes']}m:{len(seen['probe_failures'])}probe-fail:{errors}err")
    if failure := receipt.get("failure"):
        words.append(f"step={failure['step']}")
        if verdict_class := receipt.get("triage"):
            words.append(f"class={verdict_class['class']}")
            if "run recover" in verdict_class.get("action", ""):
                words.append("next=recover")
        reason = re.sub(r"\s+", " ", failure["reason"])[:160]
        words.append(json.dumps(reason))
    if receipt.get("path"):
        words.append(f"receipt={receipt['path']}")
    return " ".join(str(word) for word in words)


def finish(receipt, path, operator):
    receipt["finished"] = stamp()
    if not receipt["ok"]:
        receipt["triage"] = triage.advise(receipt, clef_config(operator) if operator else None)
    receipt["path"] = str(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(receipt, indent=2, default=str) + "\n")
    print(verdict(receipt), flush=True)
    return 0 if receipt["ok"] else 1


def context(args):
    operator = deployment.operator(args.config)
    plan = deployment.load(args.target)
    client = cloud_api.Cloudflare(operator["cloudflare"])
    tgt = target_api.Target(args.target, operator["targets"][args.target], plan)
    return operator, plan, client, tgt


def default_out(args, label):
    root = Path(os.environ.get("PRODPROOF_RUNS", Path.home() / ".local/state/prodproof"))
    return root / f"{args.target}-{label}-{stamp()}"


def failed(error, step):
    if isinstance(error, proof.ProofFailure):
        return {"step": error.step, "reason": error.reason}
    return {"step": step, "reason": deployment.redact(f"{type(error).__name__}: {error}")}


def cmd_preflight(args):
    operator, plan, client, tgt = context(args)
    out = Path(args.out or default_out(args, "preflight"))
    receipt = {"schema": SCHEMA, "command": "preflight", "target": args.target, "sha": args.sha,
               "started": stamp(), "ok": True}
    try:
        run = proof.Run(client, tgt, plan, operator, args.sha, [], out)
    except (OSError, KeyError, ValueError):
        raise
    except Exception as error:  # noqa: BLE001
        receipt.update(ok=False, failure=failed(error, "preflight"))
        return finish(receipt, out / "receipt.json", operator)
    try:
        run.preflight()
        receipt["proof"] = {"steps": run.receipt["steps"]}
    except Exception as error:  # noqa: BLE001
        receipt.update(ok=False, failure=failed(error, "preflight"))
    return finish(receipt, out / "receipt.json", operator)


def cmd_run(args):
    operator, plan, client, tgt = context(args)
    out = Path(args.out or default_out(args, args.sha[:12]))
    if out.exists() and any(out.iterdir()):
        raise SystemExit(f"{out} is not empty")
    receipt = {"schema": SCHEMA, "command": "run", "target": args.target, "sha": args.sha, "started": stamp()}
    run = proof.Run(client, tgt, plan, operator, args.sha, args.case or ["zip"], out / "proof", args.timeout,
                    transport=args.transport)
    receipt["proof"] = run.execute()
    receipt["ok"] = receipt["proof"]["ok"]
    receipt["failure"] = receipt["proof"].get("failure")
    if receipt["ok"] and args.watch:
        receipt["watch"] = watch_api.watch(client, tgt, args.watch)
        receipt["ok"] = receipt["watch"]["ok"]
        receipt["failure"] = receipt["watch"].get("failure")
    if receipt["failure"] is None:
        receipt.pop("failure")
    return finish(receipt, out / "receipt.json", operator)


def cmd_watch(args):
    operator, plan, client, tgt = context(args)
    out = Path(args.out or default_out(args, "watch"))
    receipt = {"schema": SCHEMA, "command": "watch", "target": args.target, "sha": args.sha, "started": stamp()}
    try:
        # Every probe carries the operator's credentials, so prove first that the host is ours.
        proof.Run(client, tgt, plan, operator, args.sha, [], out).identity("watch")
    except Exception as error:  # noqa: BLE001
        receipt.update(ok=False, failure=failed(error, "watch"))
        return finish(receipt, out / "receipt.json", operator)
    receipt["watch"] = watch_api.watch(client, tgt, args.minutes, args.interval)
    receipt["ok"] = receipt["watch"]["ok"]
    if not receipt["ok"]:
        receipt["failure"] = receipt["watch"]["failure"]
    return finish(receipt, out / "receipt.json", operator)


def cmd_recover(args):
    operator = deployment.operator(args.config)
    client = cloud_api.Cloudflare(operator["cloudflare"])
    directory = Path(args.directory)
    directory = directory / "proof" if (directory / "proof").is_dir() else directory
    try:
        state = proof.read_recovery_journal(directory)
    except FileNotFoundError:
        lease = origin.Lease(client, operator["origin"], directory)
        errors = [deployment.redact(error) for error in lease.retire()]
        receipt = {"schema": SCHEMA, "command": "recover", "target": "origin", "ok": not errors}
        if errors:
            receipt["failure"] = {"step": "restore", "reason": "; ".join(errors)}
        return finish(receipt, directory / "recovery.json", operator)
    plan = deployment.load(state["target"])
    tgt = target_api.Target(state["target"], operator["targets"][state["target"]], plan)
    try:
        lease_state = origin.Lease(client, operator["origin"], directory).state
    except (OSError, ValueError):
        lease_state = {}
    run = proof.Run(client, tgt, plan, operator, state["sha"], [], directory, state=state,
                    transport="socks5" if lease_state.get("socks_port") else "direct_tls")
    receipt = {"schema": SCHEMA, "command": "recover", "target": state["target"], "sha": state["sha"],
               "started": stamp()}
    receipt["proof"] = run.recover()
    receipt["ok"] = receipt["proof"]["ok"]
    if not receipt["ok"]:
        receipt["failure"] = receipt["proof"]["failure"]
    return finish(receipt, directory / "recovery.json", operator)


def cmd_fixture(args):
    manifest = fixtures.build(args.case, args.directory)
    print(f"PASS prodproof fixture {args.case} files={len(manifest['files'])} members={len(manifest['members'])} "
          f"dir={args.directory}")
    return 0


def cmd_triage(args):
    receipt = json.loads(Path(args.receipt).read_text())
    if not (receipt.get("failure") or (receipt.get("proof") or {}).get("failure")):
        print("PASS prodproof triage nothing-to-triage")
        return 0
    operator = None
    try:
        operator = deployment.operator(args.config)
    except (OSError, ValueError):
        pass
    result = triage.advise(receipt, clef_config(operator) if operator else None)
    print(f"FAIL prodproof triage class={result['class']} by={result['by']} action={json.dumps(result['action'])}")
    return 1


def git_sha(value):
    if not re.fullmatch(r"[0-9a-f]{40}", value):
        raise argparse.ArgumentTypeError("pass the full 40-character Git SHA")
    return value


def parser():
    top = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    top.add_argument("--config", help="operator config (default $PRODPROOF_CONFIG or ~/.config/prodproof/config.json)")
    sub = top.add_subparsers(dest="command", required=True)

    def targeted(name, sha_required):
        command = sub.add_parser(name)
        command.add_argument("--target", choices=deployment.TARGETS, required=True)
        command.add_argument("--sha", required=sha_required, type=git_sha)
        command.add_argument("--out")
        return command

    targeted("preflight", True).set_defaults(func=cmd_preflight)
    run = targeted("run", True)
    run.add_argument("--case", action="append",
                     help=f"built-in case ({', '.join(fixtures.CASES)}) or a fixture directory; repeatable")
    run.add_argument("--watch", type=int, default=0, metavar="MINUTES", help="probe watch after a passing proof")
    run.add_argument("--timeout", type=int, default=1800, help="seconds for every job to finish")
    run.add_argument("--transport", choices=("direct_tls", "socks5"), default="direct_tls",
                     help="reach the fixture origin directly or through an authenticated SOCKS5 relay")
    run.set_defaults(func=cmd_run)
    watched = targeted("watch", False)
    watched.add_argument("--minutes", type=int, default=30)
    watched.add_argument("--interval", type=int, default=60)
    watched.set_defaults(func=cmd_watch)
    recover = sub.add_parser("recover")
    recover.add_argument("directory")
    recover.set_defaults(func=cmd_recover)
    fixture = sub.add_parser("fixture")
    fixture.add_argument("case", choices=fixtures.CASES)
    fixture.add_argument("directory")
    fixture.set_defaults(func=cmd_fixture)
    triaged = sub.add_parser("triage")
    triaged.add_argument("receipt")
    triaged.set_defaults(func=cmd_triage)
    compare.add_parser(sub)
    return top


def main(argv=None):
    os.umask(0o077)
    args = parser().parse_args(argv)
    try:
        return args.func(args)
    except (OSError, KeyError, ValueError) as error:
        reason = deployment.redact(f"{type(error).__name__}: {error}")
        print(f"FAIL prodproof {args.command} config {json.dumps(reason)}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
