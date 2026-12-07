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


if __name__ == "__main__":
    unittest.main()
