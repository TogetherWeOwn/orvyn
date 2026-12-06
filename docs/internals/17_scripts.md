# Scripts

- `.github/scripts/build-workers.sh` and `deploy-workers.sh` build and deploy the four Workers for the release workflow. `backup.sh` and `alert.sh` serve the D1 backup and failure alerts.
- `.github/scripts/*test_site*.py` are the test-site sweep, with unit tests in `.github/scripts/tests`.
- `.github/scripts/*.cjs` are the blueprint's release and workflow-policy scripts; `node --test .github/scripts/*.test.cjs` covers them.
- `ops/workerd-smoke.sh` is the local and CI smoke. `ops/prodproof/` is the release proof harness. `ops/rum-matrix/` is the dashboard browser check. `ops/d1_fixture_*` restore D1 fixtures.
- `tools/obs-watch.py` is a read-only Workers observability check for operators.
- `scripts/setup-worktree.sh` and `scripts/check-changed.sh` come from the blueprint.
- Keep the Python scripts on the standard library and never print a secret value.
