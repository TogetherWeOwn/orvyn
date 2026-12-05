from contextlib import contextmanager
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock


SPEC = importlib.util.spec_from_file_location(
    "pre_push", Path(__file__).resolve().parents[3] / "ops" / "pre_push.py")
pre_push = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pre_push)

HEADER = b"\0asm\x01\0\0\0"
BUILD = "build"
ARTICLES = "articles-build"


def write_wasm(path, size):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(HEADER)
    with path.open("r+b") as stream:
        stream.truncate(size)
    path.with_name("index.js").write_text("export {};\n")


@contextmanager
def workspace(control_size, articles_size):
    """A scratch tree holding the three Control bundles at the given raw sizes."""
    previous = Path.cwd()
    with tempfile.TemporaryDirectory() as scratch:
        os.chdir(scratch)
        try:
            control = Path("workers/control")
            write_wasm(control / BUILD / "index_bg.wasm", control_size)
            write_wasm(control / "archive-build" / "index_bg.wasm", 9_000_000)
            write_wasm(control / ARTICLES / "index_bg.wasm", articles_size)
            yield Path(scratch)
        finally:
            os.chdir(previous)


def check_control(runner):
    with mock.patch.object(pre_push, "run", runner), \
            mock.patch.object(pre_push.subprocess, "check_output", return_value="0.9.0\n"):
        pre_push.check_workers({pre_push.CONTROL}, smoke=False)


class SizeFirstTest(unittest.TestCase):
    def test_raw_size_under_limit_never_runs_wasm_opt(self):
        calls = []
        with workspace(4_999_999, 1_048_576):
            check_control(lambda *args, **kwargs: calls.append(args))
        builds = [call for call in calls if call[0] in {"worker-build", "bash"}]
        self.assertEqual(3, len(builds), builds)
        for call in builds:
            self.assertEqual("worker-build", call[0], call)
            self.assertIn("--no-opt", call, call)
        self.assertFalse([call for call in calls if "control/build-control.sh" in call], calls)

    def test_raw_size_over_limit_runs_only_that_optimized_build(self):
        calls = []

        def runner(*args, **kwargs):
            calls.append(args)
            if "control/build-control.sh" in args:
                write_wasm(Path("workers/control") / BUILD / "index_bg.wasm", 4_000_000)

        with workspace(5_000_001, 1_048_576):
            check_control(runner)
        optimized = [call for call in calls if call[0] in {"worker-build", "bash"} and "--no-opt" not in call]
        self.assertEqual([("bash", "control/build-control.sh", "control")], optimized)

    def test_articles_over_limit_runs_the_optimized_articles_build(self):
        calls = []

        def runner(*args, **kwargs):
            calls.append(args)
            if args[0] == "worker-build" and "--no-opt" not in args:
                write_wasm(Path("workers/control") / ARTICLES / "index_bg.wasm", 900_000)

        with workspace(4_000_000, 1_048_577):
            check_control(runner)
        optimized = [call for call in calls if call[0] == "worker-build" and "--no-opt" not in call]
        self.assertEqual(1, len(optimized), optimized)
        self.assertIn(ARTICLES, optimized[0])

    def test_still_over_limit_after_wasm_opt_fails(self):
        with workspace(5_000_001, 1_048_576), self.assertRaisesRegex(ValueError, "exceeds its 5,000,000"):
            check_control(lambda *args, **kwargs: None)


class OffloadTest(unittest.TestCase):
    def test_busy_server_offloads_heavy_steps(self):
        with mock.patch.object(pre_push, "server_busy", return_value=True), \
                mock.patch.object(pre_push, "offload", return_value=True) as offload, \
                mock.patch.object(pre_push, "heavy") as heavy:
            pre_push.run_heavy("a" * 40, ["core"], {pre_push.CONTROL}, False)
        offload.assert_called_once_with("a" * 40, ["core"], {pre_push.CONTROL}, False)
        heavy.assert_not_called()

    def test_idle_server_runs_heavy_steps_locally(self):
        with mock.patch.object(pre_push, "server_busy", return_value=False), \
                mock.patch.object(pre_push, "offload") as offload, \
                mock.patch.object(pre_push, "heavy") as heavy:
            pre_push.run_heavy("a" * 40, ["core"], set(), False)
        offload.assert_not_called()
        heavy.assert_called_once_with(["core"], set(), False)

    def test_unavailable_offload_falls_back_to_local(self):
        with mock.patch.object(pre_push, "server_busy", return_value=True), \
                mock.patch.object(pre_push, "offload", return_value=False), \
                mock.patch.object(pre_push, "heavy") as heavy:
            pre_push.run_heavy("a" * 40, [], {pre_push.CONTROL}, True)
        heavy.assert_called_once_with([], {pre_push.CONTROL}, True)

    def test_nothing_to_run_skips_the_busy_check(self):
        with mock.patch.object(pre_push, "server_busy") as busy:
            pre_push.run_heavy("a" * 40, [], set(), False)
        busy.assert_not_called()


class ToolTest(unittest.TestCase):
    def tool_dir(self, **scripts):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        for name, body in scripts.items():
            path = Path(directory.name) / name
            path.write_text("#!/bin/sh\n" + body)
            path.chmod(0o755)
        return Path(directory.name)

    def test_server_busy_follows_the_exit_status(self):
        for body, expected in (("exit 0\n", True), ("exit 1\n", False), ("exit 2\n", False)):
            with mock.patch.object(pre_push, "HANDOFF_BIN", self.tool_dir(**{"t3-server-busy": body})):
                self.assertIs(expected, pre_push.server_busy(), body)

    def test_missing_server_busy_tool_means_not_busy(self):
        with mock.patch.object(pre_push, "HANDOFF_BIN", self.tool_dir()), \
                mock.patch.object(pre_push.shutil, "which", return_value=None):
            self.assertFalse(pre_push.server_busy())

    def test_offload_runs_one_session_and_always_deletes_it(self):
        for exec_status in (0, 3):
            directory = self.tool_dir()
            log = directory / "calls.log"
            script = directory / "t3-boat-offload"
            script.write_text(
                f'#!/bin/sh\necho "$@" >> "{log}"\n'
                f'if [ "$2" = exec ]; then exit {exec_status}; fi\n')
            script.chmod(0o755)
            head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
            with mock.patch.object(pre_push, "HANDOFF_BIN", directory):
                if exec_status:
                    with self.assertRaises(subprocess.CalledProcessError):
                        pre_push.offload(head, ["core", "store"], {pre_push.CONTROL}, True)
                else:
                    self.assertTrue(pre_push.offload(head, ["core", "store"], {pre_push.CONTROL}, True))
            lines = log.read_text().splitlines()
            self.assertEqual(["session start", "session push", "session exec", "session delete"],
                             [" ".join(line.split()[:2]) for line in lines], lines)
            self.assertEqual(1, len({line.split()[2] for line in lines}), "one session per push")
            self.assertTrue(lines[2].endswith(
                "ops/pre_push.py --heavy --packages core,store --workers workers/control --smoke"), lines[2])

    def test_failed_session_start_reports_unavailable(self):
        directory = self.tool_dir(**{"t3-boat-offload": "exit 1\n"})
        with mock.patch.object(pre_push, "HANDOFF_BIN", directory):
            self.assertFalse(pre_push.offload("HEAD", [], {pre_push.CONTROL}, False))


if __name__ == "__main__":
    unittest.main()
