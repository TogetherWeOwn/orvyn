import re, tomllib, unittest
from pathlib import Path
import preview_config as P

PREFIX = "ts-demo-pr12"
DB = "11111111-2222-3333-4444-555555555555"


def render(role, **kw):
    text = (P.ROOT / P.CONFIGS[role]).read_text()
    return P.render(role, text, PREFIX, DB, kw.get("extra", ()))


def staging(role, **kw):
    return tomllib.loads(render(role, **kw))["env"]["staging"]


class PreviewConfig(unittest.TestCase):
    def test_every_config_parses_and_leaves_no_shared_staging_name(self):
        for role in P.CONFIGS:
            text = render(role)
            tomllib.loads(text)
            tail = text.split("\n[env.staging]\n", 1)[1]
            for name in ("nzb-control-staging", "nzb-articles-staging", "nzb-par2-staging",
                         "nzb-egress-staging", "nzb-download-staging", "nzb-stage-input", "nzb-stage-output"):
                self.assertNotIn(name, tail, f"{role} still names {name}")

    def test_worker_names_share_the_test_site_prefix(self):
        names = {role: staging(role)["name"] for role in P.CONFIGS}
        self.assertEqual(names, {"control": PREFIX, "articles": f"{PREFIX}-articles",
                                 "par2": f"{PREFIX}-par2", "egress": f"{PREFIX}-egress"})

    def test_control_bindings_point_at_the_site_resources(self):
        c = staging("control")
        self.assertEqual(c["d1_databases"], [{"binding": "DB", "database_name": f"{PREFIX}-db", "database_id": DB,
                                              "migrations_dir": "migrations"}])
        self.assertEqual({b["binding"]: b["bucket_name"] for b in c["r2_buckets"]},
                         {"STAGING": f"{PREFIX}-input", "COMPLETED": f"{PREFIX}-output"})
        self.assertEqual(c["workflows"][0]["name"], f"{PREFIX}-download")
        self.assertEqual({s["binding"]: s["service"] for s in c["services"]},
                         {"ARTICLES": f"{PREFIX}-articles", "PAR2": f"{PREFIX}-par2", "EGRESS": f"{PREFIX}-egress"})
        providers = [b for b in c["durable_objects"]["bindings"] if b["name"] == "PROVIDERS"][0]
        self.assertEqual(providers["script_name"], f"{PREFIX}-articles")
        self.assertEqual(c["vars"]["BENCHMARK_WORKER_SCRIPTS"],
                         ",".join([PREFIX, f"{PREFIX}-articles", f"{PREFIX}-par2", f"{PREFIX}-egress"]))

    def test_articles_and_par2_share_the_site_database_and_buckets(self):
        a = staging("articles")
        self.assertEqual(a["d1_databases"], [{"binding": "DB", "database_name": f"{PREFIX}-db", "database_id": DB}])
        p = staging("par2")
        self.assertEqual({b["binding"]: b["bucket_name"] for b in p["r2_buckets"]},
                         {"STAGING": f"{PREFIX}-input", "COMPLETED": f"{PREFIX}-output"})

    def test_only_control_is_on_workers_dev_and_nothing_has_a_domain_or_cron(self):
        for role in P.CONFIGS:
            c = staging(role)
            self.assertEqual(c["workers_dev"], role == "control", role)
            self.assertEqual(c.get("routes", []), [])
            self.assertEqual(c.get("triggers", {}).get("crons", []), [])
        self.assertEqual(staging("control")["vars"]["PUBLISH_COMPOSE"], "off")

    def test_production_blocks_are_untouched(self):
        for role, rel in P.CONFIGS.items():
            original = (P.ROOT / rel).read_text()
            self.assertEqual(render(role).split("\n[env.staging]\n")[0], original.split("\n[env.staging]\n")[0])

    def test_extra_vars_land_in_the_control_variables(self):
        c = staging("control", extra=(("CF_ACCESS_TEAM_DOMAIN", "https://team.example"), ("CF_ACCESS_AUD", "abc")))
        self.assertEqual(c["vars"]["CF_ACCESS_AUD"], "abc")
        self.assertEqual(c["vars"]["CF_ACCESS_TEAM_DOMAIN"], "https://team.example")

    def test_rendered_names_stay_in_the_sweep_namespace(self):
        text = render("control")
        for name in re.findall(r'"(ts-demo-[a-z0-9-]+)"', text):
            self.assertEqual(name.split("-")[2], "pr12")


SERVICE_ONLY = ("articles", "par2", "egress")
BINDING_KINDS = (
    "vars", "d1_databases", "r2_buckets", "kv_namespaces", "queues", "durable_objects", "workflows",
    "services", "analytics_engine_datasets", "version_metadata", "worker_loaders", "hyperdrive", "ai",
)


def checked_in():
    return {worker: tomllib.loads((P.ROOT / path).read_text()) for worker, path in P.CONFIGS.items()}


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
        live, test_site = (
            {kind: binding_names(env[kind]) for kind in BINDING_KINDS if kind in env} for env in envs.values()
        )
        for kind in sorted(live.keys() | test_site.keys()):
            if live.get(kind) != test_site.get(kind):
                found.append(f"{worker} {kind}: production {live.get(kind)} != env.staging {test_site.get(kind)}")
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
            if worker in SERVICE_ONLY and (
                env.get("workers_dev") is not False or env.get("preview_urls") or env.get("route") or env.get("routes")
            ):
                found.append(f"{where}: service bindings only. Disable workers_dev and preview_urls and remove route and routes.")
    if configs["control"].get("assets", {}).get("run_worker_first") is not True:
        found.append("control: assets.run_worker_first must be true so Access checks every asset")
    for name in ("production", "staging"):
        hints = {worker: environments(configs[worker])[name].get("vars", {}).get("PLACEMENT_HINT") for worker in ("control", "articles")}
        if hints["control"] != hints["articles"]:
            found.append(f"{name}: PLACEMENT_HINT differs between control and articles: {hints}")
    return found


class CheckedInConfig(unittest.TestCase):
    def test_checked_in_configs_hold_every_invariant(self):
        self.assertEqual(violations(checked_in()), [])

    def test_a_binding_missing_from_staging_is_reported(self):
        configs = checked_in()
        configs["par2"]["env"]["staging"]["r2_buckets"].pop()
        self.assertEqual(len(violations(configs)), 1)


if __name__ == "__main__":
    unittest.main()
