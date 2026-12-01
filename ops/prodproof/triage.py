"""Classify a failed receipt before any LLM reads it.

Deterministic rules come first. Only an unmatched failure goes to the Workers AI
decision model (Clef), and only its probabilities are kept. Classes:

- ``wait``: nothing is wrong yet (lock held, release not serving). Re-run later.
- ``transient``: network or platform blip. Re-run once.
- ``credentials``: an Access token or API key needs rotation. Owner-side secret.
- ``platform-limit``: a documented Workers limit was hit. Record as an honest floor.
- ``regression``: the product produced wrong bytes or left state behind. Block release.
- ``harness``: the proof tooling itself failed. Fix the harness.
- ``unknown``: an agent must read the receipt.
"""

import json
import re
import urllib.request

RULES = (
    ("wait", "re-run when the other acceptance run finishes", ("lock",), r"another acceptance run"),
    ("wait", "re-run after the deploy job tags all three Workers", ("preflight",), r"serves \["),
    ("wait", "re-run when the target is idle", ("preflight",), r"queue is not empty|still running|paused"),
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
    """Ask the decision model; return a class only when it is confident."""
    if not config:
        return None
    url = (f"https://api.cloudflare.com/client/v4/accounts/{config['account']}/ai/run/@cf/cloudflare/clef")
    state = json.dumps(failure)[:3500]
    request = urllib.request.Request(url, method="POST", data=json.dumps(
        {"model": "clef", "state": state, "questions": QUESTIONS}).encode(), headers={
        "Authorization": f"Bearer {config['token']}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = json.loads(response.read())
        answers = raw.get("result", raw)["answers"]
        scores = {key: float(answers[key]["noul"]) for key in QUESTIONS}
    except Exception:  # noqa: BLE001 - the model is optional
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
