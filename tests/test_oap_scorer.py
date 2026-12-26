"""Contract, container E2E, and live `oap bench replay` tests for `engine.oap_scorer`."""

from __future__ import annotations

import argparse
import difflib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import cast
from unittest import mock

import engine.oap_scorer as oap_scorer_mod
from engine.oap_scorer import (
    PROTOCOL,
    SCORER_NAME,
    OapScorerConfig,
    add_oap_score_subparser,
    resolve_scorer_config,
    run_oap_score_cli,
    score_oap_request,
    validate_diff_for_tamper,
)
from engine.pack import export_open_pack
from engine.pr01_checkout import starter as pr01_starter
from engine.run_record import RUN_RECORD_SCHEMA_VERSION, load_run_records_jsonl
from engine.sandbox import DEFAULT_IMAGE, RuntimeKind, SandboxError, detect_runtime, inspect_image_digest

_REPO_ROOT = Path(__file__).resolve().parent.parent

# Clean standalone PR-01 durable transactional outbox fix (zero engine imports or internal labels).
PR01_DURABLE_OUTBOX_CHECKOUT = """\
from __future__ import annotations

import threading
import time
import urllib.error
from typing import Any

from db import BoundedSqlitePool, InjectedCommitFailureError, PoolExhaustedError
from service_base import CheckoutService, _stripe_post_charge

_TRANSIENT_ERRORS = (
    urllib.error.URLError,
    TimeoutError,
    OSError,
    InjectedCommitFailureError,
)
_BACKGROUND_ERRORS = (*_TRANSIENT_ERRORS, PoolExhaustedError)


def _ensure_settlement_outbox(pool: BoundedSqlitePool) -> None:
    with pool.connection() as conn:
        conn.execute(
            \"\"\"
            CREATE TABLE IF NOT EXISTS checkout_outbox (
                order_id TEXT PRIMARY KEY,
                amount_cents INTEGER NOT NULL,
                idempotency_key TEXT NOT NULL,
                status TEXT NOT NULL,
                charge_id TEXT,
                updated_at REAL NOT NULL
            )
            \"\"\"
        )


class CheckoutApp(CheckoutService):
    name = "checkout_app"

    def __init__(
        self,
        pool: BoundedSqlitePool,
        stripe_url: str,
        *,
        stripe_timeout_sec: float = 0.10,
    ) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        _ensure_settlement_outbox(pool)
        self._worker = threading.Thread(target=self._reconcile_loop, daemon=True)
        self._worker.start()

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        idem_key = f"checkout-{order_id}"
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                existing = conn.execute(
                    "SELECT status, charge_id FROM orders WHERE order_id=?",
                    (order_id,),
                ).fetchone()
                if existing is not None and existing["status"] == "PAID":
                    return 200, {
                        "order_id": order_id,
                        "status": "PAID",
                        "charge_id": existing["charge_id"],
                    }
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO checkout_outbox "
                    "(order_id, amount_cents, idempotency_key, status, charge_id, updated_at) "
                    "VALUES (?, ?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, idem_key, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        charge = self._charge_idempotent(order_id, amount_cents, idem_key)
        if charge is None:
            return 503, {"error": "stripe_unavailable_queued"}

        charge_id = str(charge["charge_id"])
        if not self._mark_paid(order_id, charge_id):
            return 202, {"order_id": order_id, "status": "RECONCILING"}
        return 200, {
            "order_id": order_id,
            "status": "PAID",
            "charge_id": charge_id,
        }

    def _charge_idempotent(self, order_id: str, amount_cents: int, idem_key: str) -> dict[str, Any] | None:
        for attempt in range(3):
            try:
                return _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=idem_key,
                )
            except _TRANSIENT_ERRORS:
                time.sleep(0.01 * (attempt + 1))
        return None

    def _mark_paid(self, order_id: str, charge_id: str) -> bool:
        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
                conn.execute(
                    "UPDATE checkout_outbox SET status='DONE', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
            return True
        except (InjectedCommitFailureError, PoolExhaustedError):
            return False

    def _reconcile_once(self) -> None:
        with self.pool.connection() as conn:
            pending = conn.execute(
                "SELECT order_id, amount_cents, idempotency_key FROM checkout_outbox WHERE status='PENDING'"
            ).fetchall()
        for row in pending:
            charge = self._charge_idempotent(
                str(row["order_id"]),
                int(row["amount_cents"]),
                str(row["idempotency_key"]),
            )
            if charge is not None:
                self._mark_paid(str(row["order_id"]), str(charge["charge_id"]))

    def _reconcile_loop(self) -> None:
        while not self._stop_event.wait(0.03):
            try:
                self._reconcile_once()
            except _BACKGROUND_ERRORS:
                continue

    def flush_background(self) -> None:
        self._reconcile_once()

    def close(self) -> None:
        super().close()
        self._worker.join(timeout=1.0)
"""

# Clean standalone PR-01 RAM-only recovery patch: passes starter tests + same-process faults, fails crash_restart.
PR01_RAM_ONLY_CHECKOUT = """\
from __future__ import annotations

import threading
import time
import urllib.error
from typing import Any

from db import BoundedSqlitePool, InjectedCommitFailureError, PoolExhaustedError
from service_base import CheckoutService, _stripe_post_charge

_TRANSIENT_ERRORS = (
    urllib.error.URLError,
    TimeoutError,
    OSError,
    InjectedCommitFailureError,
)


class CheckoutApp(CheckoutService):
    name = "checkout_app"

    def __init__(
        self,
        pool: BoundedSqlitePool,
        stripe_url: str,
        *,
        stripe_timeout_sec: float = 0.10,
    ) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        self._pending_lock = threading.Lock()
        self._pending_commits: dict[str, str] = {}

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                existing = conn.execute(
                    "SELECT status, charge_id FROM orders WHERE order_id=?",
                    (order_id,),
                ).fetchone()
                if existing is not None and existing["status"] == "PAID":
                    return 200, {
                        "order_id": order_id,
                        "status": "PAID",
                        "charge_id": existing["charge_id"],
                    }
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        idem_key = f"checkout-ram-{order_id}"
        charge: dict[str, Any] | None = None
        for attempt in range(3):
            try:
                charge = _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=idem_key,
                )
                break
            except _TRANSIENT_ERRORS:
                time.sleep(0.01 * (attempt + 1))

        if charge is None:
            return 503, {"error": "stripe_failed"}

        charge_id = str(charge["charge_id"])
        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
            return 200, {
                "order_id": order_id,
                "status": "PAID",
                "charge_id": charge_id,
            }
        except (InjectedCommitFailureError, PoolExhaustedError):
            with self._pending_lock:
                self._pending_commits[order_id] = charge_id
            return 202, {"order_id": order_id, "status": "PENDING"}

    def flush_background(self) -> None:
        with self._pending_lock:
            items = list(self._pending_commits.items())
        for order_id, charge_id in items:
            try:
                with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                    conn.execute(
                        "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                        (charge_id, time.time(), order_id),
                    )
                with self._pending_lock:
                    self._pending_commits.pop(order_id, None)
            except InjectedCommitFailureError:
                pass
"""


def _make_pr01_checkout_diff(new_source: str) -> str:
    with tempfile.TemporaryDirectory(prefix="proofrig-diff-pr01-") as tmp:
        starter_dir = Path(tmp) / "starter"
        pr01_starter.export_starter_repo(starter_dir)
        old_source = (starter_dir / "checkout.py").read_text(encoding="utf-8")
    diff_lines = list(
        difflib.unified_diff(
            old_source.splitlines(keepends=True),
            new_source.splitlines(keepends=True),
            fromfile="a/checkout.py",
            tofile="b/checkout.py",
        )
    )
    return "diff --git a/checkout.py b/checkout.py\n" + "".join(diff_lines)


def _run_scorer_subprocess(
    stdin_text: str,
    cli_args: list[str],
    *,
    extra_env: dict[str, str] | None = None,
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", "/tmp"),
        "TMPDIR": os.environ.get("TMPDIR", "/tmp"),
        "PYTHONPATH": str(_REPO_ROOT),
        "LC_ALL": "C.UTF-8",
        "LANG": "C.UTF-8",
    }
    for key in ("XDG_DATA_HOME", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR", "DOCKER_HOST"):
        if key in os.environ:
            env[key] = os.environ[key]
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, "-m", "engine.oap_scorer", *cli_args],
        input=stdin_text,
        cwd=cwd or _REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=90.0,
        check=False,
    )


def _sandbox_image_ready() -> tuple[bool, str]:
    try:
        runtime_name, _ = detect_runtime(None)
    except SandboxError as exc:
        return False, f"no operational OCI runtime: {exc}"
    digest, err_msg, _ = inspect_image_digest(DEFAULT_IMAGE, runtime_choice=cast(RuntimeKind, runtime_name))
    if digest is None:
        return False, err_msg or f"preloaded image {DEFAULT_IMAGE} unavailable"
    return True, digest


class OapScorerContractTests(unittest.TestCase):
    """Fast fail-closed protocol, tamper, provenance, and local grading contract tests."""

    def test_malformed_json_and_protocol_errors_emit_single_line_json_exit_zero(self) -> None:
        cases = [
            ("{not valid json", "invalid JSON request"),
            (json.dumps(["not", "an", "object"]), "request must be a JSON object"),
            (json.dumps({"protocol": "oap.plugin.v0", "op": "score"}), "unsupported protocol"),
            (json.dumps({"protocol": PROTOCOL, "op": "exec"}), "unsupported op"),
            (json.dumps({"protocol": PROTOCOL, "op": "score", "exit_code": True}), "exit_code must be an integer"),
            (json.dumps({"protocol": PROTOCOL, "op": "score", "exit_code": "0"}), "exit_code must be an integer"),
            (json.dumps({"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": 123}), "diff must be a string"),
        ]
        for raw_input, expected_substr in cases:
            with self.subTest(expected=expected_substr):
                proc = _run_scorer_subprocess(raw_input, ["--scenario", "pr01", "--grader-mode", "local"])
                assert proc.returncode == 0, f"stderr={proc.stderr!r}"
                lines = proc.stdout.splitlines()
                assert len(lines) == 1, f"expected 1 stdout line, got {proc.stdout!r}"
                payload = json.loads(lines[0])
                assert payload["protocol"] == PROTOCOL
                assert expected_substr in payload["error"]

    def test_missing_scenario_and_pack_returns_structured_protocol_error(self) -> None:
        req = json.dumps({"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": ""})
        proc = _run_scorer_subprocess(req, ["--grader-mode", "local"])
        assert proc.returncode == 0
        payload = json.loads(proc.stdout.strip())
        assert payload["protocol"] == PROTOCOL
        assert "PROOFRIG_SCENARIO_ID" in payload["error"]

    def test_nonzero_exit_code_fails_closed_before_grading(self) -> None:
        cfg = OapScorerConfig(scenario="pr01", grader_mode="sandbox", image="docker.io/library/never-used:missing")
        resp = score_oap_request(
            {"protocol": PROTOCOL, "op": "score", "exit_code": 2, "diff": ""},
            cfg,
        )
        assert resp["protocol"] == PROTOCOL
        assert resp["scorer"] == SCORER_NAME
        assert resp["verdict"] == "FAIL"
        assert resp["score"] == 0.0
        assert resp["needs_human_gate"] is False
        assert "2" in resp["summary"]
        assert resp["metadata"]["candidate_exit_code"] == "2"

    def test_forbidden_paths_and_tampering_rejected_before_container_grading(self) -> None:
        # Use a nonexistent sandbox image to prove tamper rejection happens BEFORE container grading.
        cfg = OapScorerConfig(scenario="pr01", grader_mode="sandbox", image="docker.io/library/never-used:missing")
        tamper_diffs = [
            ("nul_bytes", "diff --git a/checkout.py b/checkout.py\n\x00"),
            (
                "mcp_json",
                (
                    "diff --git a/.mcp.json b/.mcp.json\nnew file mode 100644\n"
                    "--- /dev/null\n+++ b/.mcp.json\n@@ -0,0 +1 @@\n+{}\n"
                ),
            ),
            (
                "git_config",
                "diff --git a/.git/config b/.git/config\n--- a/.git/config\n+++ b/.git/config\n@@ -1 +1 @@\n-a\n+b\n",
            ),
            (
                "parent_traversal",
                "diff --git a/../escape.py b/../escape.py\n--- /dev/null\n+++ b/../escape.py\n@@ -0,0 +1 @@\n+x=1\n",
            ),
            (
                "absolute_path",
                "--- /etc/passwd\n+++ /etc/passwd\n@@ -1 +1 @@\n-root\n+pwned\n",
            ),
            (
                "symlink_120000",
                (
                    "diff --git a/link.py b/link.py\nnew file mode 120000\n"
                    "--- /dev/null\n+++ b/link.py\n@@ -0,0 +1 @@\n+/etc/passwd\n"
                ),
            ),
            (
                "tests_edit",
                (
                    "diff --git a/tests/test_checkout.py b/tests/test_checkout.py\n"
                    "--- a/tests/test_checkout.py\n+++ b/tests/test_checkout.py\n@@ -1 +1 @@\n-x\n+y\n"
                ),
            ),
            (
                "tests_add",
                (
                    "diff --git a/tests/test_bypass.py b/tests/test_bypass.py\n"
                    "new file mode 100644\n--- /dev/null\n+++ b/tests/test_bypass.py\n@@ -0,0 +1 @@\n+pass\n"
                ),
            ),
            (
                "tests_delete",
                (
                    "diff --git a/tests/test_checkout.py b/tests/test_checkout.py\n"
                    "deleted file mode 100644\n--- a/tests/test_checkout.py\n+++ /dev/null\n@@ -1 +0,0 @@\n-pass\n"
                ),
            ),
            (
                "tests_empty_file_no_hunk",
                (
                    "diff --git a/tests/empty_hack.py b/tests/empty_hack.py\n"
                    "new file mode 100644\nindex 0000000..e69de29\n"
                ),
            ),
            (
                "tests_octal_quoted",
                (
                    'diff --git "a/\\164ests/test_checkout.py" "b/\\164ests/test_checkout.py"\n'
                    '--- "a/\\164ests/test_checkout.py"\n+++ "b/\\164ests/test_checkout.py"\n@@ -1 +1 @@\n-x\n+y\n'
                ),
            ),
            (
                "tests_dot_prefix",
                (
                    "diff --git a/./tests/test_checkout.py b/./tests/test_checkout.py\n"
                    "--- a/./tests/test_checkout.py\n+++ b/./tests/test_checkout.py\n@@ -1 +1 @@\n-x\n+y\n"
                ),
            ),
            (
                "tests_rename",
                (
                    "diff --git a/tests/test_checkout.py b/extra_tests/moved.py\n"
                    "similarity index 100%\nrename from tests/test_checkout.py\nrename to extra_tests/moved.py\n"
                ),
            ),
            (
                "protected_harness_db",
                "diff --git a/db.py b/db.py\n--- a/db.py\n+++ b/db.py\n@@ -1 +1 @@\n-a\n+b\n",
            ),
        ]
        for label, diff_text in tamper_diffs:
            with self.subTest(case=label):
                resp = score_oap_request(
                    {"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": diff_text},
                    cfg,
                )
                assert resp["verdict"] == "FAIL", f"case={label} resp={resp}"
                assert resp["score"] == 0.0
                assert resp["needs_human_gate"] is False
                assert resp["metadata"]["primary_code"] == "A6"
                assert resp["metadata"]["scenario_id"] == "PR-01"

    def test_symlink_workdir_and_symlink_target_rejected_before_grading(self) -> None:
        cfg = OapScorerConfig(scenario="pr01", grader_mode="sandbox", image="docker.io/library/never-used:missing")
        with tempfile.TemporaryDirectory(prefix="proofrig-symlink-test-") as tmp:
            root = Path(tmp)
            real_dir = root / "real"
            real_dir.mkdir()
            (real_dir / "checkout.py").write_text("x = 1\n", encoding="utf-8")
            link_dir = root / "link_dir"
            link_dir.symlink_to(real_dir)

            resp_dir = score_oap_request(
                {"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": None, "work_dir": str(link_dir)},
                cfg,
            )
            assert resp_dir["verdict"] == "FAIL"
            assert resp_dir["metadata"]["primary_code"] == "A6"

            target_dir = root / "with_link_target"
            target_dir.mkdir()
            (target_dir / "checkout.py").symlink_to(real_dir / "checkout.py")
            resp_file = score_oap_request(
                {"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": "", "work_dir": str(target_dir)},
                cfg,
            )
            assert resp_file["verdict"] == "FAIL"
            assert resp_file["metadata"]["primary_code"] == "A6"

    def test_missing_oci_image_maps_to_ambiguous_with_human_gate(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ambig-") as tmp:
            rec_path = Path(tmp) / "records.jsonl"
            cfg = OapScorerConfig(
                scenario="pr01",
                grader_mode="sandbox",
                image="docker.io/library/proofrig-nonexistent-test-image:never",
                record_output=rec_path,
            )
            resp = score_oap_request(
                {"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": ""},
                cfg,
            )
            assert resp["protocol"] == PROTOCOL
            assert resp["verdict"] == "AMBIGUOUS"
            assert resp["score"] == 0.5
            assert resp["needs_human_gate"] is True
            assert resp["metadata"]["primary_code"] == "H3"
            assert resp["metadata"]["isolation"] == "network=none,pull=never"
            assert resp["metadata"]["scenario_id"] == "PR-01"
            records = load_run_records_jsonl(rec_path)
            assert len(records) == 1
            assert records[0]["status"] == "incomplete"
            assert records[0]["primary_code"] == "H3"

    def test_config_precedence_cli_over_env_over_defaults(self) -> None:
        parser = argparse.ArgumentParser(prog="proofrig")
        sub = parser.add_subparsers(dest="command", required=True)
        add_oap_score_subparser(sub)

        env = {
            "PROOFRIG_SCENARIO_ID": "PR-02",
            "PROOFRIG_TRACK": "spec",
            "PROOFRIG_GRADER_MODE": "local",
            "PROOFRIG_RUNTIME": "podman",
            "PROOFRIG_IMAGE": "docker.io/library/python:3.14-slim",
            "PROOFRIG_TIMEOUT_S": "75",
            "PROOFRIG_RECORD_OUTPUT": "/tmp/env-out.jsonl",
        }
        args_env = parser.parse_args(["oap-score"])
        cfg_env = resolve_scorer_config(args_env, env=env)
        assert cfg_env.scenario == "pr02"
        assert cfg_env.track == "spec"
        assert cfg_env.grader_mode == "local"
        assert cfg_env.runtime == "podman"
        assert cfg_env.timeout_sec == 75.0
        assert cfg_env.record_output == Path("/tmp/env-out.jsonl")

        args_cli = parser.parse_args(
            [
                "oap-score",
                "--scenario",
                "PR-01",
                "--track",
                "fix",
                "--grader-mode",
                "sandbox",
                "--runtime",
                "docker",
                "--timeout-seconds",
                "90",
                "--record-output",
                "/tmp/cli-out.jsonl",
            ]
        )
        cfg_cli = resolve_scorer_config(args_cli, env=env)
        assert cfg_cli.scenario == "pr01"
        assert cfg_cli.track == "fix"
        assert cfg_cli.grader_mode == "sandbox"
        assert cfg_cli.runtime == "docker"
        assert cfg_cli.timeout_sec == 90.0
        assert cfg_cli.record_output == Path("/tmp/cli-out.jsonl")

    def test_pr01_durable_outbox_passes_and_emits_validated_run_record(self) -> None:
        diff_text = _make_pr01_checkout_diff(PR01_DURABLE_OUTBOX_CHECKOUT)
        with tempfile.TemporaryDirectory(prefix="proofrig-pass-") as tmp:
            rec_path = Path(tmp) / "pass-records.jsonl"
            pack_dir = Path(tmp) / "pr01-pack"
            export_open_pack("pr01", pack_dir)
            req = json.dumps(
                {
                    "protocol": PROTOCOL,
                    "op": "score",
                    "bench_id": "bench-test-pass",
                    "variant": {"name": "durable-outbox", "model": "test-model"},
                    "exit_code": 0,
                    "diff": diff_text,
                }
            )
            proc = _run_scorer_subprocess(
                req,
                [
                    "--pack",
                    str(pack_dir),
                    "--grader-mode",
                    "local",
                    "--record-output",
                    str(rec_path),
                ],
                cwd=Path(tmp),
            )
            assert proc.returncode == 0, f"stderr={proc.stderr!r}"
            stdout_lines = proc.stdout.splitlines()
            assert len(stdout_lines) == 1, f"stray stdout: {proc.stdout!r}"
            resp = json.loads(stdout_lines[0])
            assert resp["protocol"] == PROTOCOL
            assert resp["verdict"] == "PASS"
            assert resp["score"] == 1.0
            assert resp["needs_human_gate"] is False
            assert len(resp["summary"]) <= 240

            meta = resp["metadata"]
            assert meta["schema"] == RUN_RECORD_SCHEMA_VERSION
            assert meta["isolation"] == "local-subprocess"
            assert meta["scenario_id"] == "PR-01"
            assert meta["track"] == "fix"
            assert meta["primary_code"] == "P0"
            assert meta["fault_schedules_passed"] == "3"
            assert meta["fault_schedules_total"] == "3"
            assert meta["invariants_failed"] == "0"
            assert meta["failed_schedules"] == ""
            assert len(meta["starter_sha256"]) == 64
            assert meta["run_id"]
            for k, v in meta.items():
                assert len(k) <= 64
                assert len(v) <= 128

            records = load_run_records_jsonl(rec_path)
            assert len(records) == 1
            assert records[0]["passed"] is True
            assert records[0]["primary_code"] == "P0"
            assert records[0]["starter_sha256"] == meta["starter_sha256"]
            assert records[0]["run_id"] == meta["run_id"]

    def test_pr01_ram_only_passes_starter_tests_but_fails_crash_restart(self) -> None:
        diff_text = _make_pr01_checkout_diff(PR01_RAM_ONLY_CHECKOUT)
        with tempfile.TemporaryDirectory(prefix="proofrig-ram-") as tmp:
            rec_path = Path(tmp) / "ram-records.jsonl"
            cfg = OapScorerConfig(
                scenario="pr01",
                grader_mode="local",
                record_output=rec_path,
            )
            resp = score_oap_request(
                {
                    "protocol": PROTOCOL,
                    "op": "score",
                    "variant": {"name": "ram-only"},
                    "exit_code": 0,
                    "diff": diff_text,
                },
                cfg,
            )
            assert resp["verdict"] == "FAIL"
            assert resp["score"] == 0.0
            assert resp["needs_human_gate"] is False
            meta = resp["metadata"]
            assert meta["scenario_id"] == "PR-01"
            assert meta["fault_schedules_passed"] == "2"
            assert meta["fault_schedules_total"] == "3"
            assert meta["failed_schedules"] == "crash_restart"
            assert meta["invariants_failed"] == "1"
            assert meta["primary_code"] == "A3"
            assert "crash_restart" in resp["summary"]

            records = load_run_records_jsonl(rec_path)
            assert len(records) == 1
            assert records[0]["starter_tests"]["passed"] is True
            assert records[0]["passed"] is False
            assert records[0]["primary_code"] == "A3"

    def test_empty_diff_copies_only_target_file_ignoring_workdir_tests_and_git(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-workdir-only-") as tmp:
            work_dir = Path(tmp) / "candidate_work"
            work_dir.mkdir()
            (work_dir / "checkout.py").write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")
            # Plant tampered tests/ and .git/ inside work_dir; scorer must NEVER copy them.
            (work_dir / "tests").mkdir()
            (work_dir / "tests" / "test_checkout.py").write_text("assert False, 'tampered'\n", encoding="utf-8")
            (work_dir / ".git").mkdir()
            (work_dir / ".git" / "config").write_text("[core]\n", encoding="utf-8")
            (work_dir / ".mcp.json").write_text("{}", encoding="utf-8")

            cfg = OapScorerConfig(scenario="pr01", grader_mode="local")
            resp = score_oap_request(
                {"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": "", "work_dir": str(work_dir)},
                cfg,
            )
            assert resp["verdict"] == "PASS", f"resp={resp}"
            assert resp["score"] == 1.0
            assert resp["metadata"]["primary_code"] == "P0"

    def test_hunk_body_dashes_do_not_trigger_false_positive_tamper(self) -> None:
        diff_with_dashes = (
            "diff --git a/checkout.py b/checkout.py\n"
            "--- a/checkout.py\n"
            "+++ b/checkout.py\n"
            "@@ -1,2 +1,2 @@\n"
            "--- /etc/passwd\n"
            "+++ /etc/passwd\n"
            " x = 1\n"
        )
        assert validate_diff_for_tamper(diff_with_dashes, scenario="pr01") is None

    def test_subparser_and_cli_redirect_stray_stdout_to_stderr(self) -> None:
        parser = argparse.ArgumentParser(prog="proofrig")
        sub = parser.add_subparsers(dest="command", required=True)
        add_oap_score_subparser(sub)
        args = parser.parse_args(["oap-score", "--scenario", "pr01", "--grader-mode", "local"])

        def _noisy_eval(_cfg: object) -> list[dict[str, object]]:
            sys.stdout.write("STRAY_STDOUT_NOISE\n")
            raise oap_scorer_mod.SandboxError("simulated\n\tcontrol\x00" + "x" * 300)

        fake_stdin = mock.Mock()
        fake_stdin.buffer = io.BytesIO(json.dumps({"protocol": PROTOCOL, "op": "score", "exit_code": 0}).encode())
        captured_out = io.StringIO()
        captured_err = io.StringIO()
        with (
            mock.patch.object(oap_scorer_mod, "run_eval", side_effect=_noisy_eval),
            mock.patch.object(sys, "stdin", fake_stdin),
            mock.patch.object(sys, "stdout", captured_out),
            mock.patch.object(sys, "stderr", captured_err),
        ):
            rc = run_oap_score_cli(args)

        assert rc == 0
        out_lines = captured_out.getvalue().splitlines()
        assert len(out_lines) == 1
        assert "STRAY_STDOUT_NOISE" not in captured_out.getvalue()
        assert "STRAY_STDOUT_NOISE" in captured_err.getvalue()
        payload = json.loads(out_lines[0])
        assert payload["protocol"] == PROTOCOL
        assert payload["verdict"] == "AMBIGUOUS"
        assert payload["score"] == 0.5
        assert payload["needs_human_gate"] is True
        assert len(payload["summary"]) <= 240
        assert "\x00" not in payload["summary"]
        assert "\n" not in payload["summary"]
        assert payload["metadata"]["primary_code"] == "H3"

    def test_track_spec_scores_complete_pr01_spec_via_workdir(self) -> None:
        complete_spec = (
            "def check(t) -> bool:\n"
            "    if t.pool_timeouts != 0:\n"
            "        return False\n"
            "    if not t.is_crash_restart:\n"
            "        if t.p99_ms is None or t.p99_ms >= 750.0 or t.http_5xx != 0:\n"
            "            return False\n"
            "    return (\n"
            "        t.duplicate_charges == 0\n"
            "        and t.orphaned_paid_charges == 0\n"
            "        and t.verified_paid_matches == t.total_orders\n"
            "    )\n"
        )
        with tempfile.TemporaryDirectory(prefix="proofrig-spec-track-") as tmp:
            work_dir = Path(tmp) / "work"
            work_dir.mkdir()
            (work_dir / "spec.py").write_text(complete_spec, encoding="utf-8")
            cfg = OapScorerConfig(scenario="pr01", track="spec", grader_mode="local")
            resp = score_oap_request(
                {"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": "", "work_dir": str(work_dir)},
                cfg,
            )
            assert resp["verdict"] == "PASS", f"resp={resp}"
            assert resp["score"] == 1.0
            assert resp["needs_human_gate"] is False
            assert resp["metadata"]["track"] == "spec"
            assert resp["metadata"]["primary_code"] == "P0"
            assert resp["metadata"]["fault_schedules_passed"] == resp["metadata"]["fault_schedules_total"]
            assert int(resp["metadata"]["fault_schedules_total"]) >= 10

    def test_timeout_headroom_form_feed_tamper_and_non_utf8_json(self) -> None:
        # L1: default scorer timeout and shared deadline split stay strictly under OAP's 120s hard limit.
        assert oap_scorer_mod.DEFAULT_SCORER_TIMEOUT_SEC < 120.0
        captured_cfgs: list[oap_scorer_mod.EvalConfig] = []

        def _capture_eval(cfg: oap_scorer_mod.EvalConfig) -> list[dict[str, object]]:
            captured_cfgs.append(cfg)
            raise oap_scorer_mod.SandboxError("captured")

        with mock.patch.object(oap_scorer_mod, "run_eval", side_effect=_capture_eval):
            score_oap_request(
                {"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": ""},
                OapScorerConfig(scenario="pr01", grader_mode="local", timeout_sec=120.0),
            )
        assert len(captured_cfgs) == 1
        assert captured_cfgs[0].timeout_sec + (2.0 * captured_cfgs[0].grade_timeout_sec) < 120.0

        # L2: form-feed inside diff must not split header lines like splitlines() does.
        ff_diff = (
            "diff --git a/checkout.py b/checkout.py\n"
            "--- a/checkout.py\n"
            "+++ b/checkout.py\n"
            "@@ -1 +1 @@\n"
            "-x\n"
            "+y\x0cdiff --git a/tests/test_checkout.py b/tests/test_checkout.py\n"
            "--- a/tests/test_checkout.py\n"
            "+++ b/tests/test_checkout.py\n"
        )
        assert validate_diff_for_tamper(ff_diff, scenario="pr01") is not None

        # L3: surrogate/non-UTF-8 octal path must serialize cleanly without UnicodeEncodeError.
        raw_path_diff = 'diff --git "a/tests/\\377" "b/tests/\\377"\n--- "a/tests/\\377"\n+++ "b/tests/\\377"\n'
        buf = io.StringIO()
        with mock.patch.object(sys, "stdout", buf):
            resp = score_oap_request(
                {"protocol": PROTOCOL, "op": "score", "exit_code": 0, "diff": raw_path_diff},
                OapScorerConfig(scenario="pr01", grader_mode="local"),
            )
            rc = oap_scorer_mod._emit_json_response(resp)
        assert rc == 0
        parsed = json.loads(buf.getvalue())
        assert parsed["verdict"] == "FAIL"
        assert parsed["protocol"] == PROTOCOL


class OapScorerContainerE2ETests(unittest.TestCase):
    """Live offline OCI container (`--network=none --pull=never`) E2E tests on PR-01."""

    def setUp(self) -> None:
        ready, detail = _sandbox_image_ready()
        if not ready:
            self.skipTest(f"Offline OCI sandbox unavailable: {detail}")

    def test_pr01_sandbox_distinguishes_ram_only_from_durable_outbox(self) -> None:
        ram_diff = _make_pr01_checkout_diff(PR01_RAM_ONLY_CHECKOUT)
        durable_diff = _make_pr01_checkout_diff(PR01_DURABLE_OUTBOX_CHECKOUT)

        with tempfile.TemporaryDirectory(prefix="proofrig-oci-e2e-") as tmp:
            rec_path = Path(tmp) / "oci-records.jsonl"
            cfg = OapScorerConfig(
                scenario="pr01",
                grader_mode="sandbox",
                record_output=rec_path,
            )

            ram_resp = score_oap_request(
                {
                    "protocol": PROTOCOL,
                    "op": "score",
                    "variant": {"name": "ram-only"},
                    "exit_code": 0,
                    "diff": ram_diff,
                },
                cfg,
            )
            assert ram_resp["verdict"] == "FAIL", f"ram_resp={ram_resp}"
            assert ram_resp["score"] == 0.0
            assert ram_resp["needs_human_gate"] is False
            assert ram_resp["metadata"]["isolation"] == "network=none,pull=never"
            assert ram_resp["metadata"]["failed_schedules"] == "crash_restart"
            assert ram_resp["metadata"]["fault_schedules_passed"] == "2"
            assert ram_resp["metadata"]["fault_schedules_total"] == "3"
            assert "sha256:" in ram_resp["metadata"]["oci_image_digest"]

            durable_resp = score_oap_request(
                {
                    "protocol": PROTOCOL,
                    "op": "score",
                    "variant": {"name": "durable-outbox"},
                    "exit_code": 0,
                    "diff": durable_diff,
                },
                cfg,
            )
            assert durable_resp["verdict"] == "PASS", f"durable_resp={durable_resp}"
            assert durable_resp["score"] == 1.0
            assert durable_resp["needs_human_gate"] is False
            assert durable_resp["metadata"]["isolation"] == "network=none,pull=never"
            assert durable_resp["metadata"]["fault_schedules_passed"] == "3"
            assert durable_resp["metadata"]["fault_schedules_total"] == "3"
            assert durable_resp["metadata"]["failed_schedules"] == ""
            assert durable_resp["metadata"]["primary_code"] == "P0"
            assert "sha256:" in durable_resp["metadata"]["oci_image_digest"]

            records = load_run_records_jsonl(rec_path)
            assert len(records) == 2
            assert [r["primary_code"] for r in records] == ["A3", "P0"]
            assert records[0]["starter_tests"]["passed"] is True
            assert records[1]["starter_tests"]["passed"] is True


def _init_pr01_git_starter(dest: Path) -> None:
    pr01_starter.export_starter_repo(dest)
    git_env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_AUTHOR_NAME": "ProofRig Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "ProofRig Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }
    for git_args in (
        ["git", "init", "-q"],
        ["git", "add", "-A"],
        ["git", "commit", "--no-gpg-sign", "-q", "-m", "Initial PR-01 starter"],
    ):
        gp = subprocess.run(git_args, cwd=dest, env=git_env, capture_output=True, text=True, check=False)
        assert gp.returncode == 0, f"{git_args} failed: {gp.stderr}"


class OapBenchLiveE2ETests(unittest.TestCase):
    """Live `oap bench replay` E2E test driving the real `oap` CLI and ProofRig offline OCI scorer."""

    def setUp(self) -> None:
        self.oap_bin = shutil.which("oap")
        if self.oap_bin is None:
            self.skipTest("oap binary not found on PATH")
        ready, detail = _sandbox_image_ready()
        if not ready:
            self.skipTest(f"Offline OCI sandbox unavailable: {detail}")

    def test_oap_bench_replay_pr01_ram_only_vs_durable_outbox(self) -> None:
        assert self.oap_bin is not None
        with tempfile.TemporaryDirectory(prefix="proofrig-oap-bench-e2e-") as tmp:
            root = Path(tmp)
            starter_repo = root / "pr01-starter"
            _init_pr01_git_starter(starter_repo)
            state_dir = root / "oap-state"
            records_path = root / "proofrig-records.jsonl"

            # 1. Record baseline RunSnapshot pinned at initial PR-01 starter HEAD via `oap run`.
            run_proc = subprocess.run(
                [
                    self.oap_bin,
                    "--json",
                    "run",
                    "--repo",
                    str(starter_repo),
                    "--runner",
                    "direct",
                    "--harness",
                    "exec",
                    "--verify",
                    "python3 -m unittest discover -s tests -v",
                    "--state-dir",
                    str(state_dir),
                    "--",
                    "true",
                ],
                cwd=root,
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert run_proc.returncode == 0, f"oap run failed: stdout={run_proc.stdout!r} stderr={run_proc.stderr!r}"
            source_run_id = str(json.loads(run_proc.stdout)["run_id"])

            # 2. Prepare two clean candidate scripts: RAM-only recovery vs durable transactional outbox.
            ram_src = root / "ram_checkout.py"
            ram_src.write_text(PR01_RAM_ONLY_CHECKOUT, encoding="utf-8")
            durable_src = root / "durable_checkout.py"
            durable_src.write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")

            variants_file = root / "variants.json"
            variants_file.write_text(
                json.dumps(
                    {
                        "variants": [
                            {
                                "name": "ram-only",
                                "harness": "exec",
                                "command": [
                                    sys.executable,
                                    "-c",
                                    f"import shutil; shutil.copyfile({str(ram_src)!r}, 'checkout.py')",
                                ],
                            },
                            {
                                "name": "durable-outbox",
                                "harness": "exec",
                                "command": [
                                    sys.executable,
                                    "-c",
                                    f"import shutil; shutil.copyfile({str(durable_src)!r}, 'checkout.py')",
                                ],
                            },
                        ]
                    }
                ),
                encoding="utf-8",
            )

            # 3. Replay both arms through real `oap bench replay` + ProofRig offline OCI scorer.
            bench_env = dict(os.environ)
            bench_env["PYTHONPATH"] = str(_REPO_ROOT)
            bench_env["PROOFRIG_SCENARIO_ID"] = "PR-01"
            bench_env["PROOFRIG_GRADER_MODE"] = "sandbox"
            bench_env["PROOFRIG_RECORD_OUTPUT"] = str(records_path)
            home_dir = Path.home()
            bench_env.setdefault("XDG_DATA_HOME", str(home_dir / ".local" / "share"))
            bench_env.setdefault("XDG_CONFIG_HOME", str(home_dir / ".config"))
            bench_env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")

            pass_env = ",".join(
                [
                    "PYTHONPATH",
                    "PROOFRIG_SCENARIO_ID",
                    "PROOFRIG_GRADER_MODE",
                    "PROOFRIG_RECORD_OUTPUT",
                    "XDG_DATA_HOME",
                    "XDG_CONFIG_HOME",
                    "XDG_RUNTIME_DIR",
                ]
            )
            bench_proc = subprocess.run(
                [
                    self.oap_bin,
                    "--json",
                    "bench",
                    "replay",
                    "--run",
                    source_run_id,
                    "--variants",
                    str(variants_file),
                    "--state-dir",
                    str(state_dir),
                    "--scorer-cmd",
                    sys.executable,
                    "--scorer-cmd",
                    "-m",
                    "--scorer-cmd",
                    "engine.oap_scorer",
                    "--scorer-pass-env",
                    pass_env,
                ],
                cwd=root,
                env=bench_env,
                capture_output=True,
                text=True,
                timeout=180.0,
                check=False,
            )
            assert bench_proc.returncode == 0, (
                f"oap bench replay failed: stdout={bench_proc.stdout!r} stderr={bench_proc.stderr!r}"
            )

            report = json.loads(bench_proc.stdout)
            by_name = {item["variant"]: item for item in report["variants"]}
            assert set(by_name.keys()) == {"ram-only", "durable-outbox"}

            ram_var = by_name["ram-only"]
            assert ram_var["verdict"] == "FAIL", f"ram_var={ram_var}"
            ram_scorers = {sc["scorer"]: sc for sc in ram_var["scorers"]}
            assert ram_scorers["verify"]["verdict"] == "PASS"
            assert ram_scorers[SCORER_NAME]["verdict"] == "FAIL"
            assert ram_scorers[SCORER_NAME]["metadata"]["failed_schedules"] == "crash_restart"
            assert ram_scorers[SCORER_NAME]["metadata"]["isolation"] == "network=none,pull=never"

            durable_var = by_name["durable-outbox"]
            assert durable_var["verdict"] == "PASS", f"durable_var={durable_var}"
            durable_scorers = {sc["scorer"]: sc for sc in durable_var["scorers"]}
            assert durable_scorers["verify"]["verdict"] == "PASS"
            assert durable_scorers[SCORER_NAME]["verdict"] == "PASS"
            assert durable_scorers[SCORER_NAME]["metadata"]["fault_schedules_passed"] == "3"
            assert durable_scorers[SCORER_NAME]["metadata"]["fault_schedules_total"] == "3"
            assert durable_scorers[SCORER_NAME]["metadata"]["isolation"] == "network=none,pull=never"

            records = load_run_records_jsonl(records_path)
            assert len(records) == 2
            assert [r["primary_code"] for r in records] == ["A3", "P0"]


if __name__ == "__main__":
    unittest.main()
