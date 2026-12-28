# BYOP CLI starter export and offline container grading

The main command-line entry point (`python -m engine.cli`) lets an engineer export a standalone starter repository (`init`), run its baseline unit tests, grade a service fix against the running Grader HTTP API (`grade --server`), and grade an acceptance `spec.py` directly in an offline OCI container (`grade`), while the Grader HTTP API exposes health, deterministic starter archives, replay fixtures, and fail-closed request validation.

## Sub-features

- `cli-init-and-guard` exports a clean runnable `pr01` starter repository and exits `2` when targeting a non-empty directory without `--force`.
- `cli-starter-unittests` runs `python3 -m unittest discover -s tests -v` inside the exported starter and confirms the buggy starter passes its visible unit tests.
- `cli-grade-http` submits the buggy starter `checkout.py` to the running Grader HTTP API (`--server`) and confirms offline container execution exits `1` (`ok: true`, `passed: false`) across all three schedules.
- `cli-grade-direct` grades a synthetic passing `spec.py` directly through the CLI offline sandbox runner and exits `0` (`8/8` defects caught, `2/2` valid accepted, `consistent: true`).
- `api-contract-and-parity` checks `/api/health`, `/api/scenarios/pr01/fixture`, byte-identical starter archive parity between `/api/starters/pr01.tar.gz` and the web proxy `/api/starter/pr01`, and HTTP `400` fail-closed validation on invalid `/api/grade` payloads.

## How to get to it (user POV)

- Run `uv run python -m engine.cli init pr01 --dir <dir>` in a terminal.
- Run `python3 -m unittest discover -s tests -v` inside `<dir>`.
- Run `uv run python -m engine.cli grade --scenario pr01 --kind fix --file <dir>/checkout.py --server http://127.0.0.1:8787 --json`.
- Run `uv run python -m engine.cli grade --scenario pr01 --kind spec --file <spec.py> --json`.
- Call `GET /api/health`, `GET /api/starters/pr01.tar.gz`, `GET /api/scenarios/pr01/fixture`, and `POST /api/grade` on the local Grader HTTP API.

## Driving it with verify-proofrig

Preconditions:

- `VERIFY=.agents/skills/verify-proofrig/scripts/verify-proofrig` and `RUN_DIR` point to a launched verification run.
- `"$VERIFY" doctor --run-dir "$RUN_DIR"` reports `"ok": true`.

- **Export PR-01 starter repository and verify non-empty refusal.** Run `"$VERIFY" cli --run-dir "$RUN_DIR" --assert-stdout "Exported runnable PR01 starter repository" --evidence cli-byop/init-pr01.json -- init pr01 --dir "$RUN_DIR/scratch/pr01-starter"`, then confirm overwriting without `--force` fails with `"$VERIFY" cli --run-dir "$RUN_DIR" --expect-exit 2 --assert-stderr "already exists and is not empty" --evidence cli-byop/init-refuse-nonempty.json -- init pr01 --dir "$RUN_DIR/scratch/pr01-starter"`. The clean starter exports with exit `0` and a second run without `--force` exits `2`.
- **Run the exported starter's own baseline unit tests.** Run `"$VERIFY" cli --run-dir "$RUN_DIR" --starter-tests pr01-starter --assert-stderr "Ran 2 tests" --assert-stderr "OK" --evidence cli-byop/starter-unittests.json`. The buggy starter passes its two visible baseline tests (`OK`, exit `0`).
- **Grade the buggy starter `checkout.py` through the local Grader HTTP API.** Run `"$VERIFY" cli --run-dir "$RUN_DIR" --use-server --expect-exit 1 --assert "ok=true" --assert "passed=false" --assert "scenario=pr01" --assert "submission_kind=fix" --assert "executionMode=container-sandbox" --assert "report.schedules.#=3" --assert "report.schedules.0.passed=false" --evidence cli-byop/grade-starter-fix-http.json -- grade --scenario pr01 --kind fix --file "$RUN_DIR/scratch/pr01-starter/checkout.py" --json`. Offline container grading exits `1` with `"ok": true`, `"passed": false`, and three schedule verdicts.
- **Grade a synthetic passing `spec.py` directly via the CLI offline container runner.** Run `"$VERIFY" prep --run-dir "$RUN_DIR" --write pr01-passing-spec.py --line "def check(t) -> bool:" --line "    sla_ok = t.pool_timeouts == 0 and (t.is_crash_restart or (t.p99_ms is not None and t.p99_ms < 750.0))" --line "    http_ok = True if t.is_crash_restart else (t.http_5xx == 0)" --line "    return sla_ok and http_ok and t.duplicate_charges == 0 and t.orphaned_paid_charges == 0 and t.verified_paid_matches == t.total_orders"`, then `"$VERIFY" cli --run-dir "$RUN_DIR" --expect-exit 0 --assert "ok=true" --assert "passed=true" --assert "scenario=pr01" --assert "submission_kind=spec" --assert "report.defects_caught=8" --assert "report.defects_total=8" --assert "report.valid_accepted=2" --assert "report.valid_total=2" --assert "report.consistent=true" --evidence cli-byop/grade-passing-spec-direct.json -- grade --scenario pr01 --kind spec --file "$RUN_DIR/scratch/pr01-passing-spec.py" --json`. Direct container grading exits `0` with `8/8` defects caught, `2/2` valid fixes accepted, and `consistent: true`.
- **Verify Grader API health, replay fixture, deterministic archive parity, and invalid-input `400` guard.** Run `"$VERIFY" api --run-dir "$RUN_DIR" GET /api/health --expect-status 200 --assert "ok=true" --assert "executionMode=container-sandbox" --assert "scenarios.#=3" --evidence cli-byop/api-health.json`, then `"$VERIFY" api --run-dir "$RUN_DIR" GET /api/scenarios/pr01/fixture --expect-status 200 --assert "ok=true" --assert "scenario=pr01" --evidence cli-byop/api-fixture-pr01.json`, then `"$VERIFY" api --run-dir "$RUN_DIR" GET /api/starters/pr01.tar.gz --expect-status 200 --save-body "api-pr01-starter.tar.gz" --assert-gzip-member "proofrig-pr01-starter/checkout.py" --evidence cli-byop/api-starter-pr01.json`, then `"$VERIFY" api --run-dir "$RUN_DIR" --target web GET /api/starter/pr01 --expect-status 200 --assert-bytes-match "api-pr01-starter.tar.gz" --evidence cli-byop/api-web-starter-parity.json`, and `"$VERIFY" api --run-dir "$RUN_DIR" POST /api/grade --body-json '{"scenario":"unknown","kind":"spec","source":"def check(t): return True"}' --expect-status 400 --assert "ok=false" --assert "error~=Unknown scenario" --evidence cli-byop/api-grade-invalid-400.json`. Direct and proxied starter archives match byte for byte, the replay fixture loads cleanly, and invalid payloads fail closed with HTTP `400`.

## Gotchas

- Offline grading uses `--network=none --pull=never` with `docker.io/library/python:3.14-slim`. If that image is missing from local Podman or Docker storage, `grade` fails cleanly with exit `2` instead of pulling from the network.
- `PR-01` fix grading defaults to out-of-container mode across three SQLite and host-owned Stripe mock schedules and takes about 6 to 10 seconds per invocation.
