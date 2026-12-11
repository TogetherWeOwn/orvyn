import ast
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


def outside_imports(files):
    local = {path.stem for path in files}
    found = []
    for path in files:
        for node in ast.walk(ast.parse((ROOT / path).read_text(), str(path))):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                names = [node.module]
            else:
                continue
            for name in names:
                top = name.split(".")[0]
                if top not in sys.stdlib_module_names and top not in local:
                    found.append(f"{path}:{node.lineno} imports {name}")
    return found


class PythonStdlibTest(unittest.TestCase):
    def test_tracked_python_imports_only_the_standard_library(self):
        listed = subprocess.run(["git", "ls-files", "*.py", ":!vendor/"], cwd=ROOT, capture_output=True, text=True, check=True)
        files = [Path(line) for line in listed.stdout.splitlines()]
        self.assertGreater(len(files), 0)
        self.assertEqual(outside_imports(files), [], "Python scripts run on a bare runner; use the standard library")


if __name__ == "__main__":
    unittest.main()
