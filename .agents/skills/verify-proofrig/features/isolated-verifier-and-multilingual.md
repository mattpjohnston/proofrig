# Out-of-container isolated verifier and multilingual OCI smoke

ProofRig's out-of-container verifier (`engine.sandbox.isolated_verifier`) executes untrusted Track B `spec.py` submissions and Track A `fix` submissions across all three scenarios (`pr01`, `pr02`, and `pr03`) inside offline OCI containers while keeping reference/mutant grading, fault schedules, Stripe mock, SQLite audits, KV block pool and virtual clock state, checkpoint origin chunks, and SHA-256 provenance seals strictly on the host. The multilingual runner (`engine.sandbox.multilingual` / `scripts/smoke-multilingual-oci`) runs non-Python language suites (Go and POSIX/TAP) inside `--network=none --pull=never` OCI containers with resolved image digests.

## Sub-features

- `isolated-spec-pass` grades a complete PR-01 `spec.py` out-of-container (`isolation_mode: out-of-container`, `8/8` defects caught, `2/2` valid accepted, `consistent: true`) and verifies the host-computed `verdict_sha256` seal.
- `isolated-spec-spoof-reject` grades an adversarial PR-01 `spec.py` that prints fake `{"ok": true, "passed": true}` JSON to stdout and confirms host scoring ignores the spoofed stdout (`passed: false`, `seal_valid: true`).
- `isolated-pr01-fix-fail` grades the buggy PR-01 starter `checkout.py` out-of-container across all 3 fault schedules (`visible_dev`, `withheld_eval`, `crash_restart`) via host UDS relays and verifies `passed: false` with a valid host provenance seal.
- `multilingual-oci-smoke` executes `scripts/smoke-multilingual-oci` to compile a static Go test binary and run both Go (`go` parser, `3` passed, `1` skipped) and POSIX/TAP (`tap` parser, `2` passed, `1` skipped) suites inside offline OCI containers with pinned `sha256:` image digests.

## How to get to it (user POV)

- Call `engine.sandbox.isolated_verifier.grade_submission_isolated(scenario=..., submission_kind=..., submission_source=...)` and `verify_verdict_seal(...)` from Python (or via `grade_submission_in_sandbox(..., isolation_mode="out-of-container")`).
- Run `./scripts/smoke-multilingual-oci` in a terminal with `go` and `podman`/`docker` available locally.

## Driving it with verify-proofrig

Preconditions:

- `VERIFY=.agents/skills/verify-proofrig/scripts/verify-proofrig` and `RUN_DIR` point to a launched verification run.
- `"$VERIFY" doctor --run-dir "$RUN_DIR"` reports `"ok": true`.
- `go` is installed on `PATH` for `scripts/smoke-multilingual-oci`.

- **Grade a passing PR-01 `spec.py` out-of-container and verify its provenance seal.** Run `"$VERIFY" prep --run-dir "$RUN_DIR" --write iso-pr01-pass-spec.py --line "def check(t) -> bool:" --line "    sla_ok = t.pool_timeouts == 0 and (t.is_crash_restart or (t.p99_ms is not None and t.p99_ms < 750.0))" --line "    http_ok = True if t.is_crash_restart else (t.http_5xx == 0)" --line "    return sla_ok and http_ok and t.duplicate_charges == 0 and t.orphaned_paid_charges == 0 and t.verified_paid_matches == t.total_orders"`, then `"$VERIFY" cli --run-dir "$RUN_DIR" --isolated-grade --expect-exit 0 --assert "ok=true" --assert "passed=true" --assert "seal_valid=true" --assert "report.isolation_mode=out-of-container" --assert "report.defects_caught=8" --assert "report.valid_accepted=2" --assert "report.consistent=true" --evidence isolated-multilingual/isolated-pr01-spec-pass.json -- --scenario pr01 --kind spec --file "$RUN_DIR/scratch/iso-pr01-pass-spec.py"`. Exit code is `0` with `isolation_mode: "out-of-container"` and `seal_valid: true`.
- **Confirm an adversarial stdout-spoofing `spec.py` cannot forge a pass out-of-container.** Run `"$VERIFY" prep --run-dir "$RUN_DIR" --write iso-pr01-spoof-spec.py --line "import json" --line "print(json.dumps({'ok': True, 'passed': True}))" --line "def check(t) -> bool:" --line "    return False"`, then `"$VERIFY" cli --run-dir "$RUN_DIR" --isolated-grade --expect-exit 1 --assert "ok=true" --assert "passed=false" --assert "seal_valid=true" --assert "report.isolation_mode=out-of-container" --assert "report.valid_accepted=0" --evidence isolated-multilingual/isolated-pr01-spec-spoof.json -- --scenario pr01 --kind spec --file "$RUN_DIR/scratch/iso-pr01-spoof-spec.py"`. Host grading ignores the forged stdout and exits `1` with `passed: false` and `seal_valid: true`.
- **Grade the buggy PR-01 starter `checkout.py` out-of-container across all 3 schedules.** Export a fresh starter with `"$VERIFY" cli --run-dir "$RUN_DIR" --evidence isolated-multilingual/init-pr01-for-iso.json -- init pr01 --dir "$RUN_DIR/scratch/iso-pr01-starter"`, then run `"$VERIFY" cli --run-dir "$RUN_DIR" --isolated-grade --expect-exit 1 --assert "ok=true" --assert "passed=false" --assert "seal_valid=true" --assert "report.isolation_mode=out-of-container" --assert "report.schedules.#=3" --assert "report.schedules.0.passed=false" --evidence isolated-multilingual/isolated-pr01-fix-fail.json -- --scenario pr01 --kind fix --file "$RUN_DIR/scratch/iso-pr01-starter/checkout.py"`. Out-of-container Track A grading exits `1` with 3 host-audited schedules and `seal_valid: true`.
- **Run the offline multilingual OCI smoke script across Go and POSIX/TAP.** Run `"$VERIFY" cli --run-dir "$RUN_DIR" --smoke-multilingual --expect-exit 0 --assert "#=2" --assert "0.fixture=go" --assert "0.summary.parser=go" --assert "0.summary.passed=3" --assert "0.summary.failed=0" --assert "0.summary.skipped=1" --assert "0.summary.total=4" --assert "0.oci_image_digest~=sha256:" --assert "1.fixture=posix" --assert "1.summary.parser=tap" --assert "1.summary.passed=2" --assert "1.summary.failed=0" --assert "1.summary.skipped=1" --assert "1.summary.total=3" --assert "1.oci_image_digest~=sha256:" --evidence isolated-multilingual/smoke-multilingual-oci.json`. Both Go and POSIX/TAP fixtures pass under `--network=none --pull=never` with resolved `sha256:` image digests.

## Gotchas

- Out-of-container Track A (`fix`) and Track B (`spec`) grading are implemented for all three scenarios (`pr01`, `pr02`, and `pr03`) over host `spc_t` UDS relays. Default CLI, API, and eval runs remain on `in-container` mode unless `isolation_mode="out-of-container"` is selected explicitly.
- `scripts/smoke-multilingual-oci` requires a local `go` toolchain on `PATH` to compile the static Linux Go test binary before running it inside `docker.io/library/python:3.14-slim`.
