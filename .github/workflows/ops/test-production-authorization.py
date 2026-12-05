import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
import zipfile


OPS = Path(__file__).resolve().parent
SHA = "a" * 40
DIGEST = "c" * 64
REF = "refs/tags/production-authorized"
WRITES = [
    "migration", "workers/egress/wrangler.toml", "workers/control/wrangler.articles.toml",
    "workers/par2-repair/wrangler.toml", "workers/control/wrangler.toml",
]
ARCHIVE = b"fixture worker bundle"
ARCHIVE_DIGEST = hashlib.sha256(ARCHIVE).hexdigest()


def mock_fetch(args, state):
    endpoint = args[-1]
    with (state / "github-calls").open("a") as log:
        log.write(endpoint + "\n")
    mode = (state / "fetch-mode").read_text()
    reused = mode in ("reused", "selection-mismatch", "reused-digest-mismatch")
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as selection:
        # Metadata and download are served by separate mock processes.
        selection.writestr(zipfile.ZipInfo("tested-worker-bundle.json"), json.dumps({
            "sha": SHA, "run": 456, "attempt": 2 if mode == "selection-mismatch" else 1,
            "source_run": 789, "artifact": 123,
            "digest": DIGEST if mode == "reused-digest-mismatch" else ARCHIVE_DIGEST,
        }))
    selection_zip = archive.getvalue()
    artifact = {
        "id": 123, "name": f"workers-{SHA}", "digest": f"sha256:{ARCHIVE_DIGEST}",
        "workflow_run": {"id": 789 if reused else 456, "head_sha": SHA}, "expired": False,
        "created_at": "2026-01-01T11:00:00Z", "expires_at": "2099-01-01T00:00:00Z",
    }
    if "/attempts/" in endpoint:
        print(json.dumps({
            "id": 456, "run_attempt": int(endpoint.split("/")[-1]), "head_sha": SHA,
            "head_branch": "main", "path": ".github/workflows/ci.yml", "event": "push",
            "status": "in_progress" if mode == "running" else "completed", "conclusion": "success",
            "run_started_at": "2026-01-01T10:00:00Z", "updated_at": "2026-01-01T12:00:00Z",
        }))
    elif "/runs/456/artifacts?" in endpoint:
        created_at = {"old-attempt": "2026-01-01T09:00:00Z", "later-attempt": "2026-01-01T13:00:00Z"}
        listed = artifact | {"created_at": created_at.get(mode, artifact["created_at"])}
        if reused:
            listed = artifact | {
                "id": 234, "name": "tested-worker-bundle-1",
                "digest": f"sha256:{hashlib.sha256(selection_zip).hexdigest()}",
                "workflow_run": {"id": 456, "head_sha": SHA},
            }
        print(json.dumps([{"artifacts": [listed]}]))
    elif endpoint == "repos/owner/repo/actions/artifacts/234/zip":
        sys.stdout.buffer.write(selection_zip)
    elif endpoint == "repos/owner/repo/actions/artifacts/123":
        print(json.dumps(artifact))
    elif endpoint == "repos/owner/repo/actions/artifacts/123/zip":
        sys.stdout.buffer.write(b"bad download" if mode == "bad-digest" else ARCHIVE)
    else:
        raise AssertionError(args)


def mock_command(command, args):
    state = Path(os.environ["MOCK_STATE"])
    has_control_bindings = any(name in os.environ for name in (
        "R2_S3_ACCESS_KEY_ID", "R2_S3_SECRET_ACCESS_KEY",
        "compose_s3_access_key_id", "compose_s3_secret_access_key",
        "WEB_ANALYTICS_SITE_TOKEN", "rum_site_token",
    ))
    if has_control_bindings and not (command == "jq" and args[:1] == ["-n"]):
        with (state / "inherited").open("a") as log:
            log.write(command + "\n")
    if command in ("dirname", "mktemp", "jq"):
        os.execv(os.environ[f"MOCK_REAL_{command.upper()}"], [command, *args])
    if command == "git":
        assert args == ["rev-parse", "HEAD"]
        print(SHA)
    elif command == "gh":
        if (state / "fetch-mode").is_file():
            return mock_fetch(args, state)
        with (state / "github-calls").open("a") as log:
            log.write(("graphql" if args[1] == "graphql" else "rest") + "\n")
        if args[:2] == ["api", "graphql"]:
            assert args[2:4] == ["-H", "Cache-Control: no-cache"]
            assert f"ref={REF}" in args
            mode = (state / "tag-mode").read_text()
            if mode == "read-error":
                sys.exit(1)
            name = REF.removeprefix("refs/tags/")
            repository = {
                "authorization": None if mode == "missing" else {
                    "name": name,
                    "target": {
                        "__typename": "Commit" if mode == "lightweight" else "Tag",
                        "name": "another-tag" if mode == "tag-name" else name,
                        "target": {"__typename": "Tag" if mode == "nested-tag" else "Commit",
                                   "oid": "d" * 40 if mode == "sha" else SHA},
                        "message": f"sha256:{DIGEST}\n" + ("extra\n" if mode == "message" else ""),
                    },
                },
            }
            if "checkMain=true" in args:
                repository["main"] = {"target": {"__typename": "Commit",
                                                  "oid": "d" * 40 if mode == "moved-main" else SHA}}
            result = {"data": {"repository": repository}}
            if mode == "partial-error":
                result["errors"] = [{"message": "incomplete response"}]
            print(json.dumps(result))
        elif args == ["api", "repos/owner/repo/actions/artifacts/123"]:
            print(json.dumps({
                "name": f"workers-{SHA}-1", "digest": f"sha256:{DIGEST}", "expired": False,
                "workflow_run": {"id": 456, "head_sha": SHA},
            }))
        else:
            raise AssertionError(args)
    elif command == "npm":
        args = args[args.index("wrangler") + 1:]
        if args[:2] == ["deploy", "--config"] and "--dry-run" in args:
            return
        if args[:2] == ["deployments", "status"]:
            config = args[args.index("--config") + 1]
            if os.environ.get("MISSING_WORKER") == config and config not in (state / "writes").read_text().splitlines():
                print("This Worker does not exist on your account. [code: 10007]", file=sys.stderr)
                sys.exit(1)
            print('{"versions":[{"version_id":"version","percentage":100}]}')
        elif args[:2] == ["versions", "view"]:
            print(json.dumps({"annotations": {"workers/tag": SHA}}))
        elif args[:3] == ["d1", "time-travel", "info"]:
            print('{"bookmark":"bookmark"}')
            if os.environ.get("REVOKE_AFTER") == "0":
                (state / "tag-mode").write_text("missing")
        elif args[:3] == ["d1", "migrations", "apply"] or args[0] == "deploy":
            write = "migration" if args[0] == "d1" else args[2]
            if "--secrets-file" in args:
                secrets = Path(args[args.index("--secrets-file") + 1])
                assert secrets.stat().st_mode & 0o077 == 0
                (state / f"secrets-{Path(write).parent.name}-{Path(write).name}").write_text(secrets.read_text())
            with (state / "writes").open("a") as log:
                log.write(write + "\n")
            if os.environ.get("REVOKE_AFTER") == str(len((state / "writes").read_text().splitlines())):
                (state / "tag-mode").write_text("missing")
        else:
            raise AssertionError(args)


class ProductionAuthorization(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.state = Path(temp.name)
        self.env = os.environ | {
            "PATH": f"{self.state}:{os.environ['PATH']}", "MOCK_STATE": str(self.state),
            "GITHUB_SHA": SHA, "GITHUB_REPOSITORY": "owner/repo", "GITHUB_RUN_ID": "456",
            "GITHUB_SERVER_URL": "https://github.com", "GITHUB_RUN_ATTEMPT": "1",
            "GITHUB_STEP_SUMMARY": str(self.state / "summary"), "ARTIFACT_ID": "123",
            "ARTIFACT_RUN_ID": "456", "ARTIFACT_DIGEST": f"sha256:{DIGEST}", "RELEASE_SHA": SHA, "RELEASE_DIGEST": DIGEST,
            "CLOUDFLARE_ACCOUNT_ID": "mock", "CLOUDFLARE_API_TOKEN": "mock",
            "R2_S3_ACCESS_KEY_ID": "mock-key", "R2_S3_SECRET_ACCESS_KEY": "mock-secret",
            "WEB_ANALYTICS_SITE_TOKEN": "0" * 31 + "f",
        }
        for name in ("dirname", "mktemp", "jq"):
            self.env[f"MOCK_REAL_{name.upper()}"] = shutil.which(name)
        for name in ("gh", "git", "npm", "dirname", "mktemp", "jq"):
            command = self.state / name
            command.write_text(f"#!/usr/bin/env python3\nimport runpy, sys\n"
                               f"runpy.run_path({__file__!r})['mock_command']({name!r}, sys.argv[1:])\n")
            command.chmod(0o700)

    def run_script(self, script, mode="valid", revoke_after=None, trace=False, **variables):
        (self.state / "tag-mode").write_text(mode)
        (self.state / "writes").write_text("")
        (self.state / "github-calls").write_text("")
        env = self.env | variables | {"REVOKE_AFTER": str(revoke_after)}
        return subprocess.run(["bash", *(["-x"] if trace else []), OPS / script], env=env, text=True,
                              capture_output=True)

    def test_exact_release_can_verify_bundle_and_deploy(self):
        for script, calls in (
            ("production-authorization.sh", ["graphql"]),
            ("tested-bundle.sh", ["graphql", "rest"]),
            ("deploy.sh", ["graphql"] * len(WRITES)),
        ):
            with self.subTest(script=script):
                result = self.run_script(script)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((self.state / "github-calls").read_text().splitlines(), calls)
        self.assertEqual((self.state / "writes").read_text().splitlines(), WRITES)

    def test_control_alone_gets_publication_credentials_and_web_analytics(self):
        result = self.run_script("deploy.sh")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse((self.state / "inherited").exists(), "only the secrets-file jq inherits the credentials")
        delivered = sorted(path.name for path in self.state.glob("secrets-*"))
        self.assertEqual(delivered, ["secrets-control-wrangler.toml"])
        self.assertEqual(json.loads((self.state / delivered[0]).read_text()), {
            "R2_S3_ACCOUNT_ID": "mock", "R2_S3_ACCESS_KEY_ID": "mock-key",
            "R2_S3_SECRET_ACCESS_KEY": "mock-secret",
            "WEB_ANALYTICS_SITE_TOKEN": self.env["WEB_ANALYTICS_SITE_TOKEN"],
        })

    def test_traced_deploy_does_not_print_the_credentials(self):
        result = self.run_script("deploy.sh", trace=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        for value in ("mock-key", "mock-secret", self.env["WEB_ANALYTICS_SITE_TOKEN"]):
            self.assertNotIn(value, result.stdout + result.stderr)

    def test_only_egress_can_be_created_on_first_deploy(self):
        result = self.run_script("deploy.sh", MISSING_WORKER=WRITES[1])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.state / "writes").read_text().splitlines(), WRITES)
        result = self.run_script("deploy.sh", MISSING_WORKER=WRITES[-1])
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.state / "writes").read_text(), "")

    def test_missing_composed_publication_credentials_stop_before_any_write(self):
        for variable in ("R2_S3_ACCESS_KEY_ID", "R2_S3_SECRET_ACCESS_KEY"):
            with self.subTest(variable=variable):
                result = self.run_script("deploy.sh", **{variable: ""})
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertEqual((self.state / "writes").read_text(), "")

    def test_invalid_web_analytics_token_stops_before_any_write(self):
        for token in ("", "invalid"):
            with self.subTest(token=token):
                result = self.run_script("deploy.sh", WEB_ANALYTICS_SITE_TOKEN=token)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertEqual((self.state / "writes").read_text(), "")

    def test_missing_or_mismatched_tag_holds_the_release(self):
        for mode in ("missing", "lightweight", "nested-tag", "tag-name", "sha", "message",
                     "read-error", "partial-error"):
            with self.subTest(mode=mode):
                result = self.run_script("production-authorization.sh", mode=mode)
                self.assertNotEqual(result.returncode, 0, result.stdout)
        result = self.run_script("tested-bundle.sh", mode="missing")
        self.assertNotEqual(result.returncode, 0, result.stdout)

    def test_main_must_still_match_before_migration(self):
        result = self.run_script("deploy.sh", mode="moved-main")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("no longer main", result.stderr)
        self.assertEqual((self.state / "writes").read_text(), "")

    def test_matching_tag_cannot_override_variables(self):
        for variable in ("RELEASE_SHA", "RELEASE_DIGEST"):
            with self.subTest(variable=variable):
                result = self.run_script("production-authorization.sh", **{variable: ""})
                self.assertNotEqual(result.returncode, 0, result.stdout)

    def test_revocation_stops_before_each_production_write(self):
        for completed in range(len(WRITES)):
            with self.subTest(completed=completed):
                result = self.run_script("deploy.sh", revoke_after=completed)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("production-authorized", result.stderr)
                self.assertEqual((self.state / "writes").read_text().splitlines(), WRITES[:completed])

    def test_articles_version_metadata_in_both_environments(self):
        root = OPS.parents[2]
        articles = tomllib.loads((root / WRITES[2]).read_text())
        for config in (articles, articles["env"]["staging"]):
            self.assertEqual(config["version_metadata"]["binding"], "WORKER_VERSION")

    def test_egress_is_private_with_traces_and_no_invocation_logs(self):
        root = OPS.parents[2]
        control, egress = (tomllib.loads((root / path).read_text()) for path in (WRITES[-1], WRITES[1]))
        for caller, relay in ((control, egress), (control["env"]["staging"], egress["env"]["staging"])):
            self.assertFalse(relay["workers_dev"])
            self.assertFalse(relay["preview_urls"])
            self.assertEqual(relay["routes"], [])
            observability = relay["observability"]
            self.assertTrue(observability["enabled"])
            self.assertTrue(observability["redact_query_string"])
            self.assertTrue(observability["logs"]["enabled"])
            self.assertFalse(observability["logs"]["invocation_logs"])
            self.assertTrue(observability["traces"]["enabled"])
            self.assertEqual(relay["worker_loaders"], [{"binding": "TRANSPORT"}])
            binding, = [service for service in caller["services"] if service["binding"] == "EGRESS"]
            self.assertEqual(binding, {"binding": "EGRESS", "service": relay["name"], "entrypoint": "Egress"})

    def fetch_bundle(self, mode="valid", attempt="1"):
        (self.state / "fetch-mode").write_text(mode)
        calls = self.state / "github-calls"
        calls.write_text("")
        result = subprocess.run(
            ["bash", OPS / "fetch-tested-bundle.sh", "owner/repo", SHA, "456", attempt],
            env=self.env | {"XDG_CACHE_HOME": str(self.state / "cache")},
            text=True, capture_output=True,
        )
        return result, calls.read_text().splitlines()

    def test_artifact_cache_reuses_one_verified_download(self):
        cold, calls = self.fetch_bundle()
        self.assertEqual(cold.returncode, 0, cold.stderr)
        self.assertEqual(len(calls), 3)
        self.assertEqual(sum(call.endswith("/zip") for call in calls), 1)
        archive = Path(json.loads(cold.stdout)["archive"])
        self.assertEqual(archive.read_bytes(), ARCHIVE)

        warm, calls = self.fetch_bundle()
        self.assertEqual(warm.returncode, 0, warm.stderr)
        self.assertEqual(warm.stdout, cold.stdout)
        self.assertEqual(calls, [])

        archive.write_bytes(b"corrupt")
        repaired, calls = self.fetch_bundle()
        self.assertEqual(repaired.returncode, 0, repaired.stderr)
        self.assertEqual(len(calls), 3)
        self.assertEqual(archive.read_bytes(), ARCHIVE)

    def test_pending_or_different_attempt_holds_staging(self):
        for mode, call_count in (("running", 1), ("old-attempt", 2), ("later-attempt", 2), ("bad-digest", 3)):
            with self.subTest(mode=mode):
                result, calls = self.fetch_bundle(mode, attempt="2")
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(len(calls), call_count)
                self.assertFalse(list((self.state / "cache").rglob("receipt.json")))

    def test_staging_uses_the_main_attempts_exact_reused_bundle(self):
        result, calls = self.fetch_bundle("reused")
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = json.loads(result.stdout)
        self.assertEqual((receipt["run"], receipt["source_run"], receipt["artifact"]), (456, 789, 123))
        self.assertEqual(receipt["digest"], ARCHIVE_DIGEST)
        self.assertEqual(calls[-1], "repos/owner/repo/actions/artifacts/123/zip")
        self.assertEqual(self.fetch_bundle("reused")[1], [])

    def test_staging_rejects_mismatched_selection_attempt_or_bundle_digest(self):
        for mode in ("selection-mismatch", "reused-digest-mismatch"):
            with self.subTest(mode=mode):
                result, calls = self.fetch_bundle(mode)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("repos/owner/repo/actions/artifacts/123/zip", calls)


if __name__ == "__main__":
    unittest.main()
