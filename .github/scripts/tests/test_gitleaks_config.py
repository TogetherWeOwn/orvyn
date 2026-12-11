import re
import subprocess
import tomllib
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


class GitleaksConfigTest(unittest.TestCase):
    def test_only_generic_api_key_is_relaxed_and_only_for_named_test_fixtures(self):
        config = tomllib.loads((ROOT / ".gitleaks.toml").read_text())
        self.assertEqual(config.keys(), {"extend", "allowlists"})
        self.assertEqual(config["extend"], {"useDefault": True})
        listed = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True)
        tracked = listed.stdout.splitlines()
        for allowlist in config["allowlists"]:
            self.assertEqual(allowlist.keys() - {"description"}, {"targetRules", "paths"})
            self.assertEqual(allowlist["targetRules"], ["generic-api-key"])
            for pattern in allowlist["paths"]:
                matches = [path for path in tracked if re.search(pattern, path)]
                self.assertEqual(len(matches), 1, f"{pattern} must name one tracked file")
                self.assertIn("tests", Path(matches[0]).parent.parts, pattern)


if __name__ == "__main__":
    unittest.main()
