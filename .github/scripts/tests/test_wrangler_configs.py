import tomllib
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
PATHS = {
    "control": "workers/control/wrangler.toml",
    "articles": "workers/control/wrangler.articles.toml",
    "par2": "workers/par2-repair/wrangler.toml",
    "egress": "workers/egress/wrangler.toml",
}
SERVICE_ONLY = ("articles", "par2", "egress")
BINDING_KINDS = (
    "vars", "d1_databases", "r2_buckets", "kv_namespaces", "queues", "durable_objects", "workflows",
    "services", "analytics_engine_datasets", "version_metadata", "worker_loaders", "hyperdrive", "ai",
)


def load(paths=PATHS):
    return {worker: tomllib.loads((ROOT / path).read_text()) for worker, path in paths.items()}


def environments(config):
    return {"production": config, "staging": config["env"]["staging"]}


def binding_names(value):
    if isinstance(value, list):
        return sorted(item.get("binding") or item["name"] for item in value)
    if "bindings" in value:
        return binding_names(value["bindings"])
    if "binding" in value:
        return [value["binding"]]
    return sorted(value)


def violations(configs):
    found = []
    for worker, config in configs.items():
        envs = environments(config)
        production, staging = (
            {kind: binding_names(env[kind]) for kind in BINDING_KINDS if kind in env} for env in envs.values()
        )
        for kind in sorted(production.keys() | staging.keys()):
            if production.get(kind) != staging.get(kind):
                found.append(f"{worker} {kind}: production {production.get(kind)} != env.staging {staging.get(kind)}")
        for name, env in envs.items():
            where = f"{worker} {name}"
            if "containers" in env:
                found.append(f"{where}: containers are not used; fan out across Workers and Durable Objects")
            if env.get("observability", {}).get("redact_query_string") is not True:
                found.append(f"{where}: observability.redact_query_string must be true")
            if env.get("observability", {}).get("logs", {}).get("invocation_logs") is not False:
                found.append(f"{where}: observability.logs.invocation_logs must be false")
            if "POLL_DIVISOR" in env.get("vars", {}):
                found.append(f"{where}: POLL_DIVISOR is for the workerd smoke only")
            if worker in SERVICE_ONLY and (env.get("workers_dev") is not False or env.get("routes")):
                found.append(f"{where}: answers service bindings only, so workers_dev = false and no routes")
    if configs["control"].get("assets", {}).get("run_worker_first") is not True:
        found.append("control: assets.run_worker_first must be true so Access checks every asset")
    for name in ("production", "staging"):
        hints = {worker: environments(configs[worker])[name].get("vars", {}).get("PLACEMENT_HINT") for worker in ("control", "articles")}
        if hints["control"] != hints["articles"]:
            found.append(f"{name}: PLACEMENT_HINT differs between control and articles: {hints}")
    return found


class WranglerConfigTest(unittest.TestCase):
    def test_checked_in_configs_hold_every_invariant(self):
        self.assertEqual(violations(load()), [])

    def test_a_binding_missing_from_staging_is_reported(self):
        configs = load()
        configs["par2"]["env"]["staging"]["r2_buckets"].pop()
        self.assertEqual(len(violations(configs)), 1)


if __name__ == "__main__":
    unittest.main()
