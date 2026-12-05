from pathlib import Path
import runpy
import unittest


SCOPE = runpy.run_path(str(Path(__file__).with_name("change-scope.py")))["scope"]
ROOT = "/repo"


def package(name, path, *deps):
    return {"name": name, "manifest_path": f"{ROOT}/{path}/Cargo.toml",
            "dependencies": [{"name": d, "path": f"{ROOT}/{p}"} for d, p in deps]
            + [{"name": "serde"}]}


METADATA = {"packages": [
    package("core", "crates/core"),
    package("storage", "crates/storage"),
    package("par2", "crates/par2", ("core", "crates/core"), ("storage", "crates/storage")),
    package("transport", "crates/transport"),
    package("control", "workers/control", ("par2", "crates/par2"), ("transport", "crates/transport")),
    package("repair", "workers/par2-repair", ("par2", "crates/par2")),
    package("egress", "workers/egress"),
]}


def scope(*paths):
    return SCOPE(list(paths), METADATA, ROOT)


class ChangeScope(unittest.TestCase):
    def test_docs_run_nothing(self):
        self.assertEqual(scope("docs/a.txt", "workers/control/OPERATIONS.md", "ops/prodproof/x.json"),
                         {"rust": False, "workers": False, "packages": "none", "tooling": False})

    def test_tooling_skips_rust(self):
        self.assertEqual(scope("tools/obs-watch.py", ".github/workflows/ops/pr-bundle.py", "ops/pre_push.py"),
                         {"rust": True, "workers": False, "packages": "none", "tooling": True})

    def test_worker_change_tests_only_that_package(self):
        self.assertEqual(scope("workers/control/src/lib.rs", "workers/control/tests/workerd.mjs")["packages"],
                         "control")

    def test_package_change_runs_tooling_tests(self):
        # The release tooling tests assert on the Worker Wrangler configs.
        result = scope("workers/egress/wrangler.toml")
        self.assertEqual((result["packages"], result["tooling"]), ("egress", True))

    def test_shared_crate_selects_its_dependents(self):
        result = scope("crates/core/src/lib.rs")
        self.assertEqual(result["packages"], "control core par2 repair")
        self.assertTrue(result["workers"])
        self.assertEqual(scope("crates/transport/src/lib.rs")["packages"], "control transport")

    def test_longest_package_prefix_wins(self):
        metadata = {"packages": METADATA["packages"] + [package("inner", "crates/core/inner")]}
        self.assertEqual(SCOPE(["crates/core/inner/src/lib.rs"], metadata, ROOT)["packages"], "inner")

    def test_unowned_inputs_run_everything(self):
        for path in ("Cargo.lock", "vendor/unrar-rs/src/lib.rs", "workers/analytics.rs",
                     ".github/workflows/ci.yml", "ops/workerd-smoke.sh", "workers/controlx/a.rs"):
            with self.subTest(path=path):
                self.assertEqual(scope("docs/a.md", path)["packages"], "workspace")


if __name__ == "__main__":
    unittest.main()
