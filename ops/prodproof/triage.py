import json
import re

from cloud import request

RULES = (
    ("harness", "update the target hostname or custom domain binding before retrying", None,
     r"not a custom domain of"),
    ("harness", "run recover for the affected proof before retrying", ("preflight", "restore"),
     r"dispatch window.*run recover"),
    ("wait", "re-run when the other acceptance run finishes", ("lock",), r"another acceptance run"),
    ("wait", "re-run after the deploy job tags every Worker", ("preflight",), r"serves \["),
    ("wait", "re-run when the target is idle", ("preflight",), r"queue is not empty|still running|paused"),
    ("credentials", "check or rotate the Cloudflare credentials (email/global key or API token) and permissions", None,
     r"/client/v4/.*HTTP 40[13]\b"),
    ("credentials", "rotate the Access service token or API key in the operator files", None,
     r"HTTP 40[13]\b"),
    ("platform-limit", "record the Worker CPU or memory wall as an honest floor", None,
     r"exceeded (?:CPU|resources|memory)|exceededResources|exceededCpu"),
    ("regression", "block the release: published bytes differ", ("readback",), r"mismatch|published \d+ times"),
    ("regression", "block the release: cleanup left state behind", ("cleanup_audit", "remove"), r"."),
    ("regression", "block the release: the job did not complete", ("terminal",), r"failed|not terminal"),
    ("regression", "block the release: health probes or Workers failed during the watch", ("watch",),
     r"probe failures|Worker errors"),
    ("transient", "re-run once; escalate if it repeats", None,
     r"HTTP (?:429|5\d\d)\b|timed out|TimeoutError|URLError|ConnectionError|analytics unavailable"),
    ("harness", "fix the proof tooling, not the product", ("fixtures", "publish", "restore", "configure"), r"."),
)


def rules(failure):
    step, reason = failure.get("step", ""), failure.get("reason", "")
    for kind, action, steps, pattern in RULES:
        if (steps is None or step in steps) and re.search(pattern, reason):
            return {"class": kind, "action": action, "by": "rule"}
    return None


QUESTIONS = {
    "transient": {"type": "noul",
                  "instructions": "Is this failure a temporary network, rate-limit or platform blip that "
                  "a plain re-run would most likely pass?",
                  "criteria": {"true": "Timeouts, resets, 429/5xx, analytics lag.",
                               "false": "Wrong output, missing data, configuration or code errors."}},
    "regression": {"type": "noul", "instructions": "Does this failure show the deployed product behaving wrongly "
                   "(wrong bytes, failed job, leftover state, errors)?",
                   "criteria": {"true": "The product under test misbehaved.",
                                "false": "The test tooling, credentials or environment failed."}},
}


def clef(failure, config, timeout=30):
    if not config:
        return None
    url = (f"https://api.cloudflare.com/client/v4/accounts/{config['account']}/ai/run/@cf/cloudflare/clef")
    state = json.dumps(failure)[:3500]
    try:
        _, _, body = request(url, "POST", {"model": "clef", "state": state, "questions": QUESTIONS},
                             {"Authorization": f"Bearer {config['token']}", "Content-Type": "application/json"},
                             timeout=timeout, retry=True)
        raw = json.loads(body)
        answers = raw.get("result", raw)["answers"]
        scores = {key: float(answers[key]["noul"]) for key in QUESTIONS}
    except Exception:
        return None
    if scores["transient"] >= 0.8 and scores["regression"] <= 0.2:
        return {"class": "transient", "action": "re-run once; escalate if it repeats", "by": "clef", "scores": scores}
    if scores["regression"] >= 0.8:
        return {"class": "regression", "action": "block the release and hand the receipt to an agent",
                "by": "clef", "scores": scores}
    return {"class": "unknown", "action": "an agent reads the receipt", "by": "clef", "scores": scores}


def classify(failure, clef_config=None):
    return rules(failure) or clef(failure, clef_config) or {
        "class": "unknown", "action": "an agent reads the receipt", "by": "none"}


def advise(receipt, clef_config=None):
    """Classifies a failed receipt. Unfinished cleanup comes first, because it can hold every job."""
    run = receipt.get("proof") or receipt
    result = classify(receipt.get("failure") or run["failure"], clef_config)
    if "run recover" not in result["action"] and any("run recover" in e for e in run.get("cleanup_errors", [])):
        result["action"] = f"run recover for this run first; then {result['action']}"
    return result
