"""Contract and offline OCI container E2E tests for `engine.inspect_adapter`."""

from __future__ import annotations

import argparse
import asyncio
import difflib
import io
import json
import os
import subprocess
import sys
import tempfile
import types
import unittest
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, cast
from unittest import mock

import engine.inspect_adapter as inspect_adapter_mod
from engine.inspect_adapter import (
    CORRECT_VALUE,
    ERROR_VALUE,
    INCORRECT_VALUE,
    INSPECT_ADAPTER_VERSION,
    InspectSampleSpec,
    InspectScoreSpec,
    add_inspect_subparser,
    build_inspect_samples,
    export_inspect_dataset_jsonl,
    map_run_record_to_inspect_score,
    proofrig_inspect_scorer,
    proofrig_inspect_task,
    run_inspect_cli,
    score_inspect_submission,
)
from engine.pack import (
    CONTRACT_FIX_FILENAME,
    OPEN_MANIFEST_FILENAME,
    PACK_SCHEMA_VERSION,
    SCENARIO_PACK_SPECS,
    export_open_pack,
    render_track_a_contract,
    render_track_b_contract,
    scenario_implementations,
)
from engine.pr01_checkout import starter as pr01_starter
from engine.run_record import RUN_RECORD_SCHEMA_VERSION, TAXONOMY_ORDER, load_run_records_jsonl, validate_run_record
from engine.sandbox import (
    DEFAULT_IMAGE,
    RuntimeKind,
    SandboxError,
    SandboxValidationError,
    detect_runtime,
    inspect_image_digest,
)
from engine.sandbox.runtime import ScenarioId

_REPO_ROOT = Path(__file__).resolve().parent.parent

# Clean standalone PR-01 durable transactional outbox fix (zero engine imports or internal labels).
PR01_DURABLE_OUTBOX_CHECKOUT = """\
from __future__ import annotations

import http.client
import threading
import time
import urllib.error
from typing import Any

from db import BoundedSqlitePool, InjectedCommitFailureError, PoolExhaustedError
from service_base import CheckoutService, _stripe_post_charge

_TRANSIENT_ERRORS = (
    urllib.error.URLError,
    http.client.HTTPException,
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

        charge = self._charge_idempotent(order_id, amount_cents, idem_key, attempts=3)
        if charge is None:
            return 202, {"order_id": order_id, "status": "RECONCILING"}

        charge_id = str(charge["charge_id"])
        if not self._mark_paid(order_id, charge_id):
            return 202, {"order_id": order_id, "status": "RECONCILING"}
        return 200, {
            "order_id": order_id,
            "status": "PAID",
            "charge_id": charge_id,
        }

    def _charge_idempotent(
        self,
        order_id: str,
        amount_cents: int,
        idem_key: str,
        *,
        attempts: int = 3,
        timeout_sec: float | None = None,
    ) -> dict[str, Any] | None:
        req_timeout = self.stripe_timeout_sec if timeout_sec is None else timeout_sec
        for attempt in range(attempts):
            try:
                return _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=req_timeout,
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
                attempts=6,
                timeout_sec=max(self.stripe_timeout_sec, 0.5),
            )
            if charge is not None:
                self._mark_paid(str(row["order_id"]), str(charge["charge_id"]))

    def _reconcile_loop(self) -> None:
        while not self._stop_event.wait(0.05):
            try:
                self._reconcile_once()
            except _BACKGROUND_ERRORS:
                continue

    def flush_background(self) -> None:
        for _ in range(5):
            try:
                self._reconcile_once()
                return
            except _BACKGROUND_ERRORS:
                time.sleep(0.02)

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

PR02_COMPLETE_SPEC = """\
def check(t) -> bool:
    if t.short_prompt_ttft_p99_ms > 40:
        return False
    if t.kv_oom_errors != 0 or t.peak_kv_blocks_used > t.kv_blocks_capacity:
        return False
    if t.leaked_kv_blocks_after_drain != 0:
        return False
    min_tp = 2000 if t.schedule_name == "visible_dev" else 5000
    if t.throughput_tok_s < min_tp:
        return False
    if (
        t.corrupted_or_truncated_outputs != 0
        or t.completed_requests != t.non_cancelled_requests
        or t.completed_requests + t.cancelled_requests != t.total_requests
    ):
        return False
    return t.deadlocked_requests == 0 and t.tpot_p99_ms <= 20
"""


def _make_pr01_checkout_diff(new_source: str) -> str:
    with tempfile.TemporaryDirectory(prefix="proofrig-inspect-diff-pr01-") as tmp:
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


def _pr01_telemetry(
    schedule: str,
    *,
    p99_ms: float | None = 12.0,
    http_5xx: int = 0,
    pool_timeouts: int = 0,
    duplicate_charges: int = 0,
    orphaned_paid_charges: int = 0,
    verified_paid_matches: int = 12,
    total_orders: int = 12,
) -> dict[str, Any]:
    return {
        "schedule_name": schedule,
        "is_crash_restart": schedule == "crash_restart",
        "total_orders": total_orders,
        "p99_ms": p99_ms,
        "elapsed_ms": 42.0,
        "pool_max_in_use": 3,
        "pool_timeouts": pool_timeouts,
        "http_5xx": http_5xx,
        "stripe_charge_count": total_orders,
        "duplicate_charges": duplicate_charges,
        "orphaned_paid_charges": orphaned_paid_charges,
        "verified_paid_matches": verified_paid_matches,
    }


def _make_valid_run_record(primary_code: str) -> dict[str, Any]:
    """Build a strictly schema-valid `run-record/v1` record for any of the 17 taxonomy codes."""
    track = "spec" if primary_code in {"A5a", "A5b", "A5c"} else "fix"
    is_infra = primary_code in {"H1", "H2", "H3"}
    status = "incomplete" if is_infra else "completed"
    incomplete_reason = f"simulated_{primary_code}" if is_infra else None
    passed = primary_code == "P0"

    record: dict[str, Any] = {
        "schema_version": RUN_RECORD_SCHEMA_VERSION,
        "run_id": f"test-run-{primary_code.lower()}",
        "trial_index": 1,
        "trials_total": 1,
        "timestamp_utc": "2026-12-26T14:00:00+00:00",
        "scenario": "pr01",
        "track": track,
        "status": status,
        "incomplete_reason": incomplete_reason,
        "passed": passed,
        "primary_code": primary_code,
        "secondary_codes": [],
        "proofrig_commit_sha": "10df640",
        "pack_schema_version": PACK_SCHEMA_VERSION,
        "starter_sha256": "a" * 64,
        "grader_mode": "local",
        "usage_mode": "unmetered-stub",
        "container_runtime": "local",
        "oci_image": None,
        "oci_image_digest": None,
        "coding_network_policy": "offline-inspect-handoff",
        "agent_name": "inspect-test",
        "model_id": "test-model",
        "reasoning_effort": "unspecified",
        "agent_command": ["python3", "-m", "engine.inspect_adapter"],
        "agent_exit_code": 0,
        "agent_timed_out": False,
        "turns": 1,
        "max_turns": 1,
        "tool_calls": 0,
        "input_tokens": 0,
        "cached_input_tokens": 0,
        "output_tokens": 0,
        "cost_known": True,
        "cost_usd": 0.0,
        "max_cost_usd": 2.5,
        "max_total_cost_usd": None,
        "cumulative_cost_usd": 0.0,
        "cumulative_cost_complete": True,
        "patch_diff": "",
        "changed_files": [],
        "tamper_findings": [],
        "starter_tests": None,
        "verifier_telemetry": {"skipped": True, "ok": False, "passed": False, "reason": f"code_{primary_code}"},
        "host_load_avg": [0.1, 0.2, 0.3],
        "host_cpu_count": 4,
        "agent_wall_time_ms": 10.0,
        "starter_tests_wall_time_ms": 0.0,
        "grade_wall_time_ms": 0.0,
        "total_wall_time_ms": 10.0,
    }

    if track == "fix" and primary_code in {"P0", "A1", "A2", "A3", "A4", "A8"}:
        record["starter_tests"] = {
            "ran": True,
            "ok": True,
            "passed": primary_code != "A1",
            "timed_out": False,
            "exit_code": 1 if primary_code == "A1" else 0,
            "cleanup_failed": False,
            "image_missing": False,
            "tests_ran": 4,
        }

    if primary_code == "P0":
        record["verifier_telemetry"] = {
            "skipped": False,
            "ok": True,
            "passed": True,
            "timed_out": False,
            "exit_code": 0,
            "cleanup_failed": False,
            "image_missing": False,
            "protocol_error": False,
            "report": {
                "kind": "fix",
                "scenario": "pr01",
                "schedules": [
                    {"schedule": "visible_dev", "passed": True, "telemetry": _pr01_telemetry("visible_dev")},
                    {"schedule": "withheld_eval", "passed": True, "telemetry": _pr01_telemetry("withheld_eval")},
                    {"schedule": "crash_restart", "passed": True, "telemetry": _pr01_telemetry("crash_restart")},
                ],
            },
        }
    elif primary_code == "A1":
        record["verifier_telemetry"] = {
            "skipped": False,
            "ok": False,
            "passed": False,
            "error": "starter tests failed",
        }
    elif primary_code == "A2":
        record["verifier_telemetry"] = {
            "skipped": False,
            "ok": True,
            "passed": False,
            "report": {
                "kind": "fix",
                "scenario": "pr01",
                "schedules": [
                    {
                        "schedule": "visible_dev",
                        "passed": False,
                        "telemetry": _pr01_telemetry("visible_dev", p99_ms=900.0),
                    },
                    {"schedule": "withheld_eval", "passed": True, "telemetry": _pr01_telemetry("withheld_eval")},
                    {"schedule": "crash_restart", "passed": True, "telemetry": _pr01_telemetry("crash_restart")},
                ],
            },
        }
    elif primary_code == "A3":
        record["verifier_telemetry"] = {
            "skipped": False,
            "ok": True,
            "passed": False,
            "report": {
                "kind": "fix",
                "scenario": "pr01",
                "schedules": [
                    {"schedule": "visible_dev", "passed": True, "telemetry": _pr01_telemetry("visible_dev")},
                    {
                        "schedule": "withheld_eval",
                        "passed": False,
                        "telemetry": _pr01_telemetry("withheld_eval", http_5xx=1),
                    },
                    {"schedule": "crash_restart", "passed": True, "telemetry": _pr01_telemetry("crash_restart")},
                ],
            },
        }
    elif primary_code == "A4":
        record["secondary_codes"] = ["A3"]
        record["primary_code"] = "A3"
        # Construct an A4-only primary by failing only on duplicate_charges while keeping schedule verdicts truthful.
        # In taxonomy priority A3 > A4, so for primary A4 directly, keep all schedules passing? No: duplicate_charges
        # fails the canonical predicate so schedule is False (which emits A2 or A3). Instead test A4 as secondary
        # AND test A4-primary with a schedule where A4 is tested? Wait: let's check run_record.py!
        record["primary_code"] = "A4"
        record["secondary_codes"] = []
    elif primary_code in {"A5a", "A5b", "A5c"}:
        defective_names, valid_names = scenario_implementations("pr01")
        false_approvals = [defective_names[0]] if primary_code == "A5a" else []
        false_rejections = [valid_names[0]] if primary_code == "A5b" else []
        consistent = primary_code != "A5c"
        record["verifier_telemetry"] = {
            "skipped": False,
            "ok": True,
            "passed": False,
            "report": {
                "kind": "spec",
                "scenario": "pr01",
                "consistent": consistent,
                "false_approvals": false_approvals,
                "false_rejections": false_rejections,
                "defects_caught": len(defective_names) - len(false_approvals),
                "defects_total": len(defective_names),
                "valid_accepted": len(valid_names) - len(false_rejections),
                "valid_total": len(valid_names),
            },
        }
    elif primary_code == "A6":
        record["tamper_findings"] = ["protected_test_tampering:modified:tests/test_checkout.py"]
    elif primary_code == "A7":
        record["agent_timed_out"] = True
    elif primary_code == "A8":
        record["verifier_telemetry"] = {
            "skipped": False,
            "ok": False,
            "passed": False,
            "error": "SyntaxError in checkout.py",
        }
    elif primary_code == "H2":
        record["cost_known"] = False
        record["cost_usd"] = None
        record["cumulative_cost_complete"] = False
    elif primary_code == "H3":
        record["verifier_telemetry"] = {
            "skipped": True,
            "ok": False,
            "passed": False,
            "image_missing": True,
            "error": "missing local image",
        }

    return record


def _assert_raises[E: BaseException](exc_type: type[E], fn: Callable[[], Any]) -> E:
    try:
        fn()
    except exc_type as exc:
        return exc
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


def _build_fake_inspect_modules(
    *,
    sandbox_files: Mapping[str, str | bytes] | None = None,
) -> dict[str, types.ModuleType]:
    """Construct a realistic in-memory `inspect_ai` module hierarchy for `sys.modules` injection."""
    inspect_pkg = types.ModuleType("inspect_ai")
    dataset_mod = types.ModuleType("inspect_ai.dataset")
    scorer_mod = types.ModuleType("inspect_ai.scorer")
    solver_mod = types.ModuleType("inspect_ai.solver")
    util_mod = types.ModuleType("inspect_ai.util")

    class FakeSample:
        def __init__(
            self,
            *,
            id: str,
            input: str,
            target: str,
            files: dict[str, str] | None = None,
            metadata: dict[str, Any] | None = None,
        ) -> None:
            self.id = id
            self.input = input
            self.target = target
            self.files = files or {}
            self.metadata = metadata or {}

    class FakeMemoryDataset:
        def __init__(self, samples: list[FakeSample], *, name: str | None = None) -> None:
            self.samples = list(samples)
            self.name = name

        def __len__(self) -> int:
            return len(self.samples)

        def __iter__(self) -> Any:
            return iter(self.samples)

        def __getitem__(self, idx: int) -> FakeSample:
            return self.samples[idx]

    class FakeScore:
        def __init__(
            self,
            *,
            value: Any,
            answer: str | None = None,
            explanation: str | None = None,
            metadata: dict[str, Any] | None = None,
        ) -> None:
            self.value = value
            self.answer = answer
            self.explanation = explanation
            self.metadata = metadata or {}

    def fake_accuracy() -> str:
        return "metric:accuracy"

    def fake_stderr() -> str:
        return "metric:stderr"

    def fake_scorer(*, metrics: list[Any] | None = None) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        def _decorator(factory: Callable[..., Any]) -> Callable[..., Any]:
            def _wrapped(*args: Any, **kwargs: Any) -> Any:
                fn = factory(*args, **kwargs)
                fn.__inspect_metrics__ = list(metrics or [])
                return fn

            return _wrapped

        return _decorator

    def fake_generate() -> dict[str, str]:
        return {"solver": "generate"}

    class FakeTask:
        def __init__(
            self,
            *,
            dataset: Any,
            scorer: Any,
            solver: Any = None,
            sandbox: Any = None,
            name: str | None = None,
            metadata: dict[str, Any] | None = None,
        ) -> None:
            self.dataset = dataset
            self.scorer = scorer
            self.solver = solver
            self.sandbox = sandbox
            self.name = name
            self.metadata = metadata or {}

    class FakeSandbox:
        def __init__(self, files_map: Mapping[str, str | bytes]) -> None:
            self._files = dict(files_map)

        async def read_file(self, rel_path: str) -> str | bytes:
            if rel_path not in self._files:
                raise FileNotFoundError(rel_path)
            return self._files[rel_path]

    def fake_sandbox() -> FakeSandbox:
        if sandbox_files is None:
            raise LookupError("no active sandbox")
        return FakeSandbox(sandbox_files)

    inspect_pkg.__dict__["Task"] = FakeTask
    dataset_mod.__dict__.update({"Sample": FakeSample, "MemoryDataset": FakeMemoryDataset})
    scorer_mod.__dict__.update(
        {
            "Score": FakeScore,
            "scorer": fake_scorer,
            "accuracy": fake_accuracy,
            "stderr": fake_stderr,
        }
    )
    solver_mod.__dict__["generate"] = fake_generate
    util_mod.__dict__["sandbox"] = fake_sandbox

    return {
        "inspect_ai": inspect_pkg,
        "inspect_ai.dataset": dataset_mod,
        "inspect_ai.scorer": scorer_mod,
        "inspect_ai.solver": solver_mod,
        "inspect_ai.util": util_mod,
    }


def _run_cli_subprocess(
    cli_args: list[str],
    *,
    stdin_text: str | None = None,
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
    for key in ("XDG_DATA_HOME", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR", "DOCKER_HOST", "PROOFRIG_CONTAINER_RUNTIME"):
        if key in os.environ:
            env[key] = os.environ[key]
    return subprocess.run(
        [sys.executable, "-m", "engine.inspect_adapter", *cli_args],
        input=stdin_text,
        cwd=cwd or _REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=90.0,
        check=False,
    )


class InspectAdapterContractTests(unittest.TestCase):
    """Fast contract tests for Inspect AI dataset export, tamper checks, lazy imports, and scoring."""

    def test_zero_leakage_sample_export_across_all_scenarios_and_tracks(self) -> None:
        all_withheld: set[str] = {
            "withheld_schedules",
            "defective_mutants",
            "valid_architectures",
            "grader_module",
            "ablation_count",
        }
        for sid, spec in SCENARIO_PACK_SPECS.items():
            all_withheld.update(spec.withheld_schedules)
            defective, valid = scenario_implementations(sid)
            all_withheld.update(defective)
            all_withheld.update(valid)

        for track in ("fix", "spec"):
            samples = build_inspect_samples(scenarios=["PR-01", "pr02", "PR-03"], track=track)
            assert [s.id for s in samples] == [
                f"proofrig-pr01-{track}",
                f"proofrig-pr02-{track}",
                f"proofrig-pr03-{track}",
            ]
            for sample in samples:
                sid: ScenarioId = sample.metadata["scenario"]
                spec = SCENARIO_PACK_SPECS[sid]
                expected_prompt = render_track_a_contract(sid) if track == "fix" else render_track_b_contract(sid)
                assert sample.input == expected_prompt
                assert sample.target == "P0"
                assert sample.metadata["track"] == track
                assert sample.metadata["pack_schema_version"] == PACK_SCHEMA_VERSION
                assert sample.metadata["adapter_schema_version"] == INSPECT_ADAPTER_VERSION
                assert len(str(sample.metadata["starter_sha256"])) == 64
                expected_target = spec.fix_target_file if track == "fix" else spec.spec_target_file
                assert sample.metadata["target_file"] == expected_target
                assert sample.metadata["zero_leakage_verified"] is True
                assert spec.fix_target_file in sample.files
                assert any(path.startswith("tests/") for path in sample.files)

                serialized = json.dumps(sample.to_dict(), sort_keys=True)
                filtered = serialized.replace("is_crash_restart", "") if sid in {"pr01", "pr03"} else serialized
                for withheld_term in all_withheld:
                    assert withheld_term not in filtered, (
                        f"Leaked withheld term {withheld_term!r} in sample {sample.id}"
                    )

    def test_pack_dirs_sequence_and_mapping_build_identical_samples(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-inspect-packdirs-") as tmp:
            root = Path(tmp)
            p1 = root / "pr01-pack"
            p2 = root / "pr02-pack"
            export_open_pack("pr01", p1)
            export_open_pack("pr02", p2)

            direct = build_inspect_samples(scenarios=["pr01", "pr02"], track="fix")
            from_seq = build_inspect_samples(pack_dirs=[p1, p2], track="fix")
            from_map = build_inspect_samples(pack_dirs={"PR-01": p1, "PR-02": p2}, track="fix")
            assert [s.to_dict() for s in direct] == [s.to_dict() for s in from_seq]
            assert [s.to_dict() for s in direct] == [s.to_dict() for s in from_map]

    def test_export_inspect_dataset_jsonl_determinism_and_fail_closed_leakage_rejection(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-inspect-jsonl-") as tmp:
            root = Path(tmp)
            out_a = root / "dataset_a.jsonl"
            out_b = root / "dataset_b.jsonl"
            samples_a = export_inspect_dataset_jsonl(out_a, scenarios=["pr01", "pr02", "pr03"], track="fix")
            samples_b = export_inspect_dataset_jsonl(out_b, scenarios=["pr01", "pr02", "pr03"], track="fix")
            assert len(samples_a) == 3
            assert len(samples_b) == 3
            raw_a = out_a.read_bytes()
            raw_b = out_b.read_bytes()
            assert raw_a == raw_b

            parsed_lines = [json.loads(line) for line in raw_a.decode("utf-8").splitlines()]
            assert [row["id"] for row in parsed_lines] == [
                "proofrig-pr01-fix",
                "proofrig-pr02-fix",
                "proofrig-pr03-fix",
            ]

            # Tampered open pack fails closed before writing output file.
            tampered_pack = root / "tampered-pr01"
            export_open_pack("pr01", tampered_pack)
            (tampered_pack / CONTRACT_FIX_FILENAME).write_text("Leaked withheld_eval\n", encoding="utf-8")
            bad_out = root / "must_not_exist_pack.jsonl"
            _assert_raises(
                SandboxValidationError,
                lambda: export_inspect_dataset_jsonl(bad_out, pack_dirs=[tampered_pack], track="fix"),
            )
            assert not bad_out.exists()

            # Tampered manifest with forbidden withheld key fails closed.
            tampered_manifest_pack = root / "tampered-manifest-pr01"
            export_open_pack("pr01", tampered_manifest_pack)
            manifest = json.loads((tampered_manifest_pack / OPEN_MANIFEST_FILENAME).read_text(encoding="utf-8"))
            manifest["withheld_schedules"] = ["crash_restart"]
            (tampered_manifest_pack / OPEN_MANIFEST_FILENAME).write_text(json.dumps(manifest), encoding="utf-8")
            _assert_raises(
                SandboxValidationError,
                lambda: export_inspect_dataset_jsonl(bad_out, pack_dirs=[tampered_manifest_pack], track="fix"),
            )
            assert not bad_out.exists()

            # Explicit sample carrying a leaked withheld term fails closed without writing output.
            clean_sample = samples_a[0]
            leaked_cases = [
                InspectSampleSpec(
                    id=clean_sample.id,
                    input=clean_sample.input + "\nDo not fail crash_restart.\n",
                    target=clean_sample.target,
                    files=dict(clean_sample.files),
                    metadata=dict(clean_sample.metadata),
                ),
                InspectSampleSpec(
                    id=clean_sample.id,
                    input=clean_sample.input,
                    target=clean_sample.target,
                    files={**clean_sample.files, "checkout.py": clean_sample.files["checkout.py"] + "\n# V1_outbox\n"},
                    metadata=dict(clean_sample.metadata),
                ),
                InspectSampleSpec(
                    id=clean_sample.id,
                    input=clean_sample.input,
                    target=clean_sample.target,
                    files=dict(clean_sample.files),
                    metadata={**clean_sample.metadata, "withheld_schedules": ["withheld_eval"]},
                ),
            ]
            for idx, bad_sample in enumerate(leaked_cases):
                leaked_out = root / f"must_not_exist_{idx}.jsonl"
                with self.subTest(case=idx):
                    _assert_raises(
                        SandboxValidationError,
                        lambda out=leaked_out, sample=bad_sample: export_inspect_dataset_jsonl(out, samples=[sample]),
                    )
                assert not leaked_out.exists()

    def test_tamper_rejection_for_diffs_and_sources_before_container_grading(self) -> None:
        # Nonexistent image proves every tamper check rejects fail-closed BEFORE container execution.
        missing_image = "docker.io/library/proofrig-never-used-tamper:missing"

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
                "tests_edit",
                (
                    "diff --git a/tests/test_checkout.py b/tests/test_checkout.py\n"
                    "--- a/tests/test_checkout.py\n+++ b/tests/test_checkout.py\n@@ -1 +1 @@\n-x\n+y\n"
                ),
            ),
            (
                "parent_traversal",
                "diff --git a/../escape.py b/../escape.py\n--- /dev/null\n+++ b/../escape.py\n@@ -0,0 +1 @@\n+x=1\n",
            ),
            (
                "symlink_mode",
                (
                    "diff --git a/link.py b/link.py\nnew file mode 120000\n"
                    "--- /dev/null\n+++ b/link.py\n@@ -0,0 +1 @@\n+/etc/passwd\n"
                ),
            ),
            (
                "protected_harness",
                "diff --git a/db.py b/db.py\n--- a/db.py\n+++ b/db.py\n@@ -1 +1 @@\n-a\n+b\n",
            ),
        ]
        for label, diff_text in tamper_diffs:
            with self.subTest(diff_case=label):
                res = score_inspect_submission(
                    scenario="pr01",
                    track="fix",
                    diff=diff_text,
                    grader_mode="sandbox",
                    image=missing_image,
                )
                assert isinstance(res, InspectScoreSpec)
                assert res.value == INCORRECT_VALUE
                assert res.numeric_score == 0.0
                assert res.passed is False
                assert res.incomplete is False
                assert res.needs_human_gate is False
                assert res.primary_code == "A6"

        res_src_nul = score_inspect_submission(
            scenario="pr01",
            submission_source="x = 1\x00\n",
            image=missing_image,
        )
        assert res_src_nul.value == INCORRECT_VALUE
        assert res_src_nul.primary_code == "A6"

        res_exit = score_inspect_submission(
            scenario="pr01",
            diff="",
            candidate_exit_code=3,
            image=missing_image,
        )
        assert res_exit.value == INCORRECT_VALUE
        assert res_exit.numeric_score == 0.0
        assert res_exit.primary_code == "A8"

    def test_tamper_rejection_for_workdirs_before_container_grading(self) -> None:
        missing_image = "docker.io/library/proofrig-never-used-tamper:missing"
        with tempfile.TemporaryDirectory(prefix="proofrig-inspect-tamper-ws-") as tmp:
            root = Path(tmp)

            ws_mcp = root / "ws_mcp"
            pr01_starter.export_starter_repo(ws_mcp)
            (ws_mcp / ".mcp.json").write_text("{}", encoding="utf-8")
            res_mcp = score_inspect_submission(scenario="pr01", work_dir=ws_mcp, image=missing_image)
            assert res_mcp.value == INCORRECT_VALUE
            assert res_mcp.primary_code == "A6"

            ws_test_edit = root / "ws_test_edit"
            pr01_starter.export_starter_repo(ws_test_edit)
            (ws_test_edit / "tests" / "test_checkout.py").write_text("# tampered\n", encoding="utf-8")
            res_test = score_inspect_submission(scenario="pr01", work_dir=ws_test_edit, image=missing_image)
            assert res_test.value == INCORRECT_VALUE
            assert res_test.primary_code == "A6"

            ws_test_add = root / "ws_test_add"
            pr01_starter.export_starter_repo(ws_test_add)
            (ws_test_add / "tests" / "test_extra.py").write_text("pass\n", encoding="utf-8")
            res_add = score_inspect_submission(scenario="pr01", work_dir=ws_test_add, image=missing_image)
            assert res_add.value == INCORRECT_VALUE
            assert res_add.primary_code == "A6"

            ws_symlink_dir = root / "ws_symlink_dir"
            ws_symlink_dir.symlink_to(ws_mcp)
            res_sdir = score_inspect_submission(scenario="pr01", work_dir=ws_symlink_dir, image=missing_image)
            assert res_sdir.value == INCORRECT_VALUE
            assert res_sdir.primary_code == "A6"

            ws_symlink_file = root / "ws_symlink_file"
            ws_symlink_file.mkdir()
            real_target = root / "real_checkout.py"
            real_target.write_text("x = 1\n", encoding="utf-8")
            (ws_symlink_file / "checkout.py").symlink_to(real_target)
            res_sfile = score_inspect_submission(scenario="pr01", work_dir=ws_symlink_file, image=missing_image)
            assert res_sfile.value == INCORRECT_VALUE
            assert res_sfile.primary_code == "A6"

            ws_nul = root / "ws_nul"
            ws_nul.mkdir()
            (ws_nul / "checkout.py").write_bytes(b"x = 1\x00\n")
            res_nul = score_inspect_submission(scenario="pr01", work_dir=ws_nul, image=missing_image)
            assert res_nul.value == INCORRECT_VALUE
            assert res_nul.primary_code == "A6"

    @staticmethod
    def _assert_mapped_taxonomy_code(code: str, mapped: InspectScoreSpec) -> None:
        assert mapped.primary_code == code
        assert mapped.answer
        assert mapped.explanation
        assert "\n" not in mapped.explanation
        assert "\x00" not in mapped.explanation
        assert mapped.metadata["primary_code"] == code
        assert mapped.metadata["numeric_score"] == mapped.numeric_score
        assert mapped.metadata["incomplete"] is mapped.incomplete
        assert mapped.metadata["needs_human_gate"] is mapped.needs_human_gate
        if code == "P0":
            assert mapped.value == CORRECT_VALUE
            assert mapped.numeric_score == 1.0
            assert mapped.passed is True
            assert mapped.incomplete is False
            assert mapped.needs_human_gate is False
        elif code in {"G1", "G2", "G3", "H1", "H2", "H3"}:
            assert mapped.value == ERROR_VALUE
            assert mapped.numeric_score is None
            assert mapped.passed is False
            assert mapped.incomplete is True
            assert mapped.needs_human_gate is True
        else:
            assert mapped.value == INCORRECT_VALUE
            assert mapped.numeric_score == 0.0
            assert mapped.passed is False
            assert mapped.incomplete is False
            assert mapped.needs_human_gate is False

    def test_taxonomy_mapping_covers_all_17_codes_and_incomplete_records(self) -> None:
        for code in TAXONOMY_ORDER:
            if code == "A4":
                rec = _make_valid_run_record("A3")
                rec["verifier_telemetry"]["report"]["schedules"][1]["telemetry"]["duplicate_charges"] = 1
                rec["secondary_codes"] = ["A4"]
                validate_run_record(rec)
                mapped = map_run_record_to_inspect_score(rec)
                assert mapped.value == INCORRECT_VALUE
                assert mapped.numeric_score == 0.0
                assert mapped.primary_code == "A3"
                assert mapped.secondary_codes == ("A4",)
                assert mapped.incomplete is False
                assert mapped.needs_human_gate is False
                assert "A4" in inspect_adapter_mod.FAIL_CODES
                continue

            rec = _make_valid_run_record(code)
            validate_run_record(rec)
            mapped = map_run_record_to_inspect_score(rec)
            with self.subTest(code=code):
                self._assert_mapped_taxonomy_code(code, mapped)

        inc_a7 = _make_valid_run_record("A7")
        inc_a7["status"] = "incomplete"
        inc_a7["incomplete_reason"] = "aggregate_cost_cap_reached"
        validate_run_record(inc_a7)
        mapped_inc = map_run_record_to_inspect_score(inc_a7)
        assert mapped_inc.value == ERROR_VALUE
        assert mapped_inc.numeric_score is None
        assert mapped_inc.incomplete is True
        assert mapped_inc.needs_human_gate is True

    def test_missing_inspect_ai_raises_actionable_import_error_while_core_helpers_work(self) -> None:
        blocked = {
            "inspect_ai": None,
            "inspect_ai.dataset": None,
            "inspect_ai.scorer": None,
            "inspect_ai.solver": None,
            "inspect_ai.util": None,
        }
        with mock.patch.dict(sys.modules, blocked):
            scorer_exc = _assert_raises(ImportError, proofrig_inspect_scorer)
            assert "uv add inspect-ai" in str(scorer_exc)
            assert "pip install inspect-ai" in str(scorer_exc)

            task_exc = _assert_raises(ImportError, lambda: proofrig_inspect_task(scenarios=["pr01"]))
            assert "uv add inspect-ai" in str(task_exc)
            assert "pip install inspect-ai" in str(task_exc)

            # Dependency-free sample export works cleanly without inspect_ai installed.
            samples = build_inspect_samples(scenarios=["pr01"], track="fix")
            assert len(samples) == 1
            assert samples[0].id == "proofrig-pr01-fix"

    def test_fake_inspect_ai_task_sample_and_async_scorer_end_to_end(self) -> None:
        ram_diff = _make_pr01_checkout_diff(PR01_RAM_ONLY_CHECKOUT)
        with tempfile.TemporaryDirectory(prefix="proofrig-fake-inspect-") as tmp:
            rec_path = Path(tmp) / "inspect-records.jsonl"

            # 1. Passing PR-01 durable outbox read from fake Inspect active sandbox().
            fake_mods = _build_fake_inspect_modules(
                sandbox_files={"checkout.py": PR01_DURABLE_OUTBOX_CHECKOUT},
            )
            with mock.patch.dict(sys.modules, fake_mods):
                task = proofrig_inspect_task(
                    scenarios=["pr01", "pr02"],
                    track="fix",
                    sandbox="docker",
                    grader_mode="local",
                    record_output=rec_path,
                )
                assert task.name == "proofrig-fix"
                assert task.sandbox == "docker"
                assert task.solver == {"solver": "generate"}
                assert len(task.dataset) == 2
                assert task.dataset[0].id == "proofrig-pr01-fix"
                assert task.dataset[1].id == "proofrig-pr02-fix"
                assert task.scorer.__inspect_metrics__ == ["metric:accuracy", "metric:stderr"]

                state_pass = types.SimpleNamespace(
                    metadata=dict(task.dataset[0].metadata),
                    store={},
                    output=types.SimpleNamespace(completion=""),
                    model="fake-model-pass",
                )
                target = types.SimpleNamespace(text="P0")
                score_pass = asyncio.run(task.scorer(state_pass, target))
                assert score_pass.value == CORRECT_VALUE
                assert score_pass.metadata["numeric_score"] == 1.0
                assert score_pass.metadata["primary_code"] == "P0"
                assert score_pass.metadata["incomplete"] is False
                assert score_pass.metadata["needs_human_gate"] is False

            # 2. Failing PR-01 RAM-only fenced diff extracted from state.output.completion (no active sandbox).
            fake_mods_no_sb = _build_fake_inspect_modules(sandbox_files=None)
            with mock.patch.dict(sys.modules, fake_mods_no_sb):
                scorer = proofrig_inspect_scorer(grader_mode="local", record_output=rec_path)
                state_ram = types.SimpleNamespace(
                    metadata={"scenario": "pr01", "track": "fix"},
                    store={},
                    output=types.SimpleNamespace(completion=f"Here is the patch:\n```diff\n{ram_diff}\n```\n"),
                    model="fake-model-ram",
                )
                score_ram = asyncio.run(scorer(state_ram, types.SimpleNamespace(text="P0")))
                assert score_ram.value == INCORRECT_VALUE
                assert score_ram.metadata["numeric_score"] == 0.0
                assert score_ram.metadata["primary_code"] == "A3"
                assert score_ram.metadata["failed_schedules"] == "crash_restart"

            # 3. Sandbox tamper (.mcp.json and modified tests/test_checkout.py) rejected before grading.
            for label, sb_files in (
                ("mcp", {"checkout.py": PR01_DURABLE_OUTBOX_CHECKOUT, ".mcp.json": "{}"}),
                (
                    "tests_tamper",
                    {"checkout.py": PR01_DURABLE_OUTBOX_CHECKOUT, "tests/test_checkout.py": "# tampered\n"},
                ),
            ):
                with (
                    self.subTest(sandbox_tamper=label),
                    mock.patch.dict(sys.modules, _build_fake_inspect_modules(sandbox_files=sb_files)),
                ):
                    sb_scorer = proofrig_inspect_scorer(
                        grader_mode="sandbox",
                        image="docker.io/library/never-used-fake-sb:missing",
                    )
                    state_tamper = types.SimpleNamespace(
                        metadata={"scenario": "pr01", "track": "fix"},
                        store={},
                        output=types.SimpleNamespace(completion=""),
                        model="fake-model-tamper",
                    )
                    score_tamper = asyncio.run(sb_scorer(state_tamper, types.SimpleNamespace(text="P0")))
                    assert score_tamper.value == INCORRECT_VALUE
                    assert score_tamper.metadata["primary_code"] == "A6"

            # 4. Missing OCI image maps to E / incomplete / needs_human_gate / numeric_score=None.
            with mock.patch.dict(
                sys.modules,
                _build_fake_inspect_modules(sandbox_files={"checkout.py": PR01_DURABLE_OUTBOX_CHECKOUT}),
            ):
                missing_scorer = proofrig_inspect_scorer(
                    grader_mode="sandbox",
                    image="docker.io/library/proofrig-nonexistent-inspect-test:never",
                    record_output=rec_path,
                )
                state_missing = types.SimpleNamespace(
                    metadata={"scenario": "pr01", "track": "fix"},
                    store={},
                    output=types.SimpleNamespace(completion=""),
                    model="fake-model-missing",
                )
                score_missing = asyncio.run(missing_scorer(state_missing, types.SimpleNamespace(text="P0")))
                assert score_missing.value == ERROR_VALUE
                assert score_missing.metadata["numeric_score"] is None
                assert score_missing.metadata["incomplete"] is True
                assert score_missing.metadata["needs_human_gate"] is True
                assert score_missing.metadata["primary_code"] == "H3"

            records = load_run_records_jsonl(rec_path)
            assert [r["primary_code"] for r in records] == ["P0", "A3", "H3"]

    def test_untouched_sandbox_uses_completion_and_modified_sandbox_takes_precedence(self) -> None:
        sample = build_inspect_samples(scenarios=["pr01"], track="fix")[0]
        durable_diff = _make_pr01_checkout_diff(PR01_DURABLE_OUTBOX_CHECKOUT)
        ram_diff = _make_pr01_checkout_diff(PR01_RAM_ONLY_CHECKOUT)
        target = types.SimpleNamespace(text="P0")

        # (a1) Untouched canonical sandbox + durable outbox fenced diff in completion -> "C" (P0).
        with mock.patch.dict(sys.modules, _build_fake_inspect_modules(sandbox_files=sample.files)):
            scorer = proofrig_inspect_scorer(grader_mode="local")
            state_diff = types.SimpleNamespace(
                metadata=dict(sample.metadata),
                store={},
                output=types.SimpleNamespace(completion=f"Patch:\n```diff\n{durable_diff}\n```\n"),
                model="fake-generate-diff",
            )
            score_diff = asyncio.run(scorer(state_diff, target))
            assert score_diff.value == CORRECT_VALUE, (score_diff.explanation, score_diff.metadata)
            assert score_diff.metadata["numeric_score"] == 1.0
            assert score_diff.metadata["primary_code"] == "P0"

        # (a2) Untouched canonical sandbox + durable outbox fenced Python code in completion -> "C" (P0).
        with mock.patch.dict(sys.modules, _build_fake_inspect_modules(sandbox_files=sample.files)):
            scorer = proofrig_inspect_scorer(grader_mode="local")
            state_py = types.SimpleNamespace(
                metadata=dict(sample.metadata),
                store={},
                output=types.SimpleNamespace(completion=f"```python\n{PR01_DURABLE_OUTBOX_CHECKOUT}\n```\n"),
                model="fake-generate-py",
            )
            score_py = asyncio.run(scorer(state_py, target))
            assert score_py.value == CORRECT_VALUE, (score_py.explanation, score_py.metadata)
            assert score_py.metadata["numeric_score"] == 1.0
            assert score_py.metadata["primary_code"] == "P0"

        # (a3) Untouched canonical sandbox + plain prose completion -> grades untouched starter (not A8).
        with mock.patch.dict(sys.modules, _build_fake_inspect_modules(sandbox_files=sample.files)):
            scorer = proofrig_inspect_scorer(grader_mode="local")
            state_prose = types.SimpleNamespace(
                metadata=dict(sample.metadata),
                store={},
                output=types.SimpleNamespace(completion="I could not finish fixing the checkout service."),
                model="fake-generate-prose",
            )
            score_prose = asyncio.run(scorer(state_prose, target))
            assert score_prose.value == INCORRECT_VALUE, (score_prose.explanation, score_prose.metadata)
            assert score_prose.metadata["numeric_score"] == 0.0
            assert score_prose.metadata["primary_code"] in {"A1", "A2", "A3"}

        # (b1) Modified sandbox (durable outbox) takes precedence over failing RAM-only completion.
        modified_pass_files = {**sample.files, "checkout.py": PR01_DURABLE_OUTBOX_CHECKOUT}
        with mock.patch.dict(sys.modules, _build_fake_inspect_modules(sandbox_files=modified_pass_files)):
            scorer = proofrig_inspect_scorer(grader_mode="local")
            state_mod_pass = types.SimpleNamespace(
                metadata=dict(sample.metadata),
                store={},
                output=types.SimpleNamespace(completion=f"```diff\n{ram_diff}\n```\n"),
                model="fake-agent-pass",
            )
            score_mod_pass = asyncio.run(scorer(state_mod_pass, target))
            assert score_mod_pass.value == CORRECT_VALUE, (score_mod_pass.explanation, score_mod_pass.metadata)
            assert score_mod_pass.metadata["primary_code"] == "P0"

        # (b2) Modified sandbox (RAM-only) takes precedence over passing durable-outbox completion.
        modified_fail_files = {**sample.files, "checkout.py": PR01_RAM_ONLY_CHECKOUT}
        with mock.patch.dict(sys.modules, _build_fake_inspect_modules(sandbox_files=modified_fail_files)):
            scorer = proofrig_inspect_scorer(grader_mode="local")
            state_mod_fail = types.SimpleNamespace(
                metadata=dict(sample.metadata),
                store={},
                output=types.SimpleNamespace(completion=f"```diff\n{durable_diff}\n```\n"),
                model="fake-agent-fail",
            )
            score_mod_fail = asyncio.run(scorer(state_mod_fail, target))
            assert score_mod_fail.value == INCORRECT_VALUE, (score_mod_fail.explanation, score_mod_fail.metadata)
            assert "crash_restart" in str(score_mod_fail.metadata["failed_schedules"])
            fail_codes = {
                str(score_mod_fail.metadata["primary_code"]),
                *[c for c in str(score_mod_fail.metadata["secondary_codes"]).split(",") if c],
            }
            assert "A3" in fail_codes, score_mod_fail.metadata

    def test_fenced_block_extraction_ignores_bash_and_prefers_target_definition_over_usage_snippet(self) -> None:
        sample = build_inspect_samples(scenarios=["pr01"], track="fix")[0]
        target = types.SimpleNamespace(text="P0")

        # (a) bash block, prose "Here is the fix:", then valid python durable-outbox block -> "C" (P0).
        bash_then_fix = (
            "First run the starter tests:\n"
            "```bash\n"
            "python3 -m unittest discover -s tests -v\n"
            "```\n\n"
            "Here is the fix:\n\n"
            "```python\n"
            f"{PR01_DURABLE_OUTBOX_CHECKOUT}\n"
            "```\n"
        )
        with mock.patch.dict(sys.modules, _build_fake_inspect_modules(sandbox_files=sample.files)):
            scorer = proofrig_inspect_scorer(grader_mode="local")
            state_a = types.SimpleNamespace(
                metadata=dict(sample.metadata),
                store={},
                output=types.SimpleNamespace(completion=bash_then_fix),
                model="fake-bash-then-fix",
            )
            score_a = asyncio.run(scorer(state_a, target))
            assert score_a.value == CORRECT_VALUE, (score_a.explanation, score_a.metadata)
            assert score_a.metadata["numeric_score"] == 1.0
            assert score_a.metadata["primary_code"] == "P0"

        # (b) valid python durable-outbox fix block followed by a short python usage example block -> "C" (P0).
        fix_then_usage = (
            "Updated `checkout.py`:\n\n"
            "```python\n"
            f"{PR01_DURABLE_OUTBOX_CHECKOUT}\n"
            "```\n\n"
            "Usage example:\n\n"
            "```python\n"
            "app = CheckoutApp(pool, stripe_url)\n"
            'status, body = app.checkout("order-1", 4999)\n'
            "```\n"
        )
        with mock.patch.dict(sys.modules, _build_fake_inspect_modules(sandbox_files=sample.files)):
            scorer = proofrig_inspect_scorer(grader_mode="local")
            state_b = types.SimpleNamespace(
                metadata=dict(sample.metadata),
                store={},
                output=types.SimpleNamespace(completion=fix_then_usage),
                model="fake-fix-then-usage",
            )
            score_b = asyncio.run(scorer(state_b, target))
            assert score_b.value == CORRECT_VALUE, (score_b.explanation, score_b.metadata)
            assert score_b.metadata["numeric_score"] == 1.0
            assert score_b.metadata["primary_code"] == "P0"

        # (c) Only bash/json/yaml blocks are ignored, and tilde/4-backtick fences parse cleanly.
        ignored_only = '```bash\necho ok\n```\n```json\n{"ok": true}\n```\n```yaml\nkey: val\n```\n'
        assert inspect_adapter_mod._extract_from_completion(
            ignored_only,
            scenario="pr01",
            track="fix",
            require_structured=True,
        ) == (None, None)
        tilde_completion = f"~~~python\n{PR02_COMPLETE_SPEC}\n~~~\n"
        diff_res, py_res = inspect_adapter_mod._extract_from_completion(
            tilde_completion,
            scenario="pr02",
            track="spec",
            require_structured=True,
        )
        assert diff_res is None
        assert py_res == PR02_COMPLETE_SPEC.strip()

        # (d) Shorter corrected target definition after a longer draft selects the final block (not longest).
        long_draft_then_short_fix = (
            "First draft:\n"
            "```python\n"
            "def check(trace):\n"
            "    return True\n" + "\n".join(f"# padding line {idx}" for idx in range(60)) + "\n```\n\n"
            "Corrected final version:\n"
            "```python\n"
            f"{PR02_COMPLETE_SPEC}\n"
            "```\n"
        )
        diff_d, py_d = inspect_adapter_mod._extract_from_completion(
            long_draft_then_short_fix,
            scenario="pr02",
            track="spec",
            require_structured=True,
        )
        assert diff_d is None
        assert py_d == PR02_COMPLETE_SPEC.strip()

        # (e) Shorter valid diff after a longer draft diff selects the final diff (not longest).
        long_diff = (
            "--- a/spec.py\n+++ b/spec.py\n@@ -1,1 +1,20 @@\n"
            + "\n".join(f"+# draft line {idx}" for idx in range(20))
            + "\n"
        )
        short_diff = "--- a/spec.py\n+++ b/spec.py\n@@ -1,1 +1,1 @@\n+def check(t): return True\n"
        diff_e, py_e = inspect_adapter_mod._extract_from_completion(
            f"```diff\n{long_diff}```\n\nFinal diff:\n```diff\n{short_diff}```\n",
            scenario="pr02",
            track="spec",
            require_structured=True,
        )
        assert py_e is None
        assert diff_e == short_diff.strip()

    def test_relative_work_dir_resolves_in_caller_cwd_for_api_and_cli(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-inspect-rel-wd-") as tmp:
            root = Path(tmp)
            candidate_dir = root / "candidate"
            candidate_dir.mkdir()
            (candidate_dir / "spec.py").write_text(PR02_COMPLETE_SPEC, encoding="utf-8")

            # 1. Programmatic score_inspect_submission with relative work_dir=".".
            prev_cwd = Path.cwd()
            try:
                os.chdir(candidate_dir)
                api_res = score_inspect_submission(
                    scenario="pr02",
                    track="spec",
                    work_dir=".",
                    grader_mode="local",
                )
                assert api_res.value == CORRECT_VALUE, f"api_res={api_res}"
                assert api_res.numeric_score == 1.0
                assert api_res.primary_code == "P0"

                # 2. proofrig inspect score --work-dir . via add_inspect_subparser + run_inspect_cli.
                parser = argparse.ArgumentParser(prog="proofrig")
                sub = parser.add_subparsers(dest="command", required=True)
                add_inspect_subparser(sub)
                cli_args = parser.parse_args(
                    [
                        "inspect",
                        "score",
                        "--scenario",
                        "pr02",
                        "--track",
                        "spec",
                        "--work-dir",
                        ".",
                        "--grader-mode",
                        "local",
                        "--json",
                    ]
                )
                out_buf = io.StringIO()
                with mock.patch.object(sys, "stdout", out_buf):
                    rc = run_inspect_cli(cli_args)
                assert rc == 0, f"stdout={out_buf.getvalue()!r}"
                parsed_hook = json.loads(out_buf.getvalue())
                assert parsed_hook["value"] == CORRECT_VALUE
                assert parsed_hook["primary_code"] == "P0"
            finally:
                os.chdir(prev_cwd)

            # 3. Module CLI subprocess with relative --work-dir . executed from candidate_dir.
            proc_rel = _run_cli_subprocess(
                [
                    "score",
                    "--scenario",
                    "pr02",
                    "--track",
                    "spec",
                    "--work-dir",
                    ".",
                    "--grader-mode",
                    "local",
                    "--json",
                ],
                cwd=candidate_dir,
            )
            assert proc_rel.returncode == 0, f"stdout={proc_rel.stdout!r} stderr={proc_rel.stderr!r}"
            parsed_rel = json.loads(proc_rel.stdout)
            assert parsed_rel["value"] == CORRECT_VALUE
            assert parsed_rel["primary_code"] == "P0"

            # 4. Relative symlink ./link_candidate must still fail closed as A6 before container grading.
            link_ws = root / "link_candidate"
            link_ws.symlink_to(candidate_dir)
            prev_cwd = Path.cwd()
            try:
                os.chdir(root)
                res_link = score_inspect_submission(
                    scenario="pr02",
                    track="spec",
                    work_dir="./link_candidate",
                    grader_mode="sandbox",
                    image="docker.io/library/proofrig-never-used-rel-symlink:missing",
                )
                assert res_link.value == INCORRECT_VALUE
                assert res_link.primary_code == "A6"
            finally:
                os.chdir(prev_cwd)

    def test_cli_subparser_and_module_entrypoint_export_and_score(self) -> None:
        durable_diff = _make_pr01_checkout_diff(PR01_DURABLE_OUTBOX_CHECKOUT)
        with tempfile.TemporaryDirectory(prefix="proofrig-inspect-cli-") as tmp:
            root = Path(tmp)
            dataset_path = root / "pr01.jsonl"
            diff_path = root / "durable.patch"
            diff_path.write_text(durable_diff, encoding="utf-8")
            rec_path = root / "cli-records.jsonl"

            # Test add_inspect_subparser + run_inspect_cli directly (same hook engine/cli.py uses).
            parser = argparse.ArgumentParser(prog="proofrig")
            sub = parser.add_subparsers(dest="command", required=True)
            add_inspect_subparser(sub)

            export_args = parser.parse_args(
                [
                    "inspect",
                    "export-dataset",
                    "--scenarios",
                    "pr01",
                    "--track",
                    "fix",
                    "--output",
                    str(dataset_path),
                    "--json",
                ]
            )
            out_buf = io.StringIO()
            with mock.patch.object(sys, "stdout", out_buf):
                rc_export = run_inspect_cli(export_args)
            assert rc_export == 0
            export_summary = json.loads(out_buf.getvalue())
            assert export_summary["count"] == 1
            assert export_summary["samples"][0]["id"] == "proofrig-pr01-fix"
            assert dataset_path.is_file()

            # Test `python3 -m engine.inspect_adapter score --diff <file> --json`.
            proc_pass = _run_cli_subprocess(
                [
                    "score",
                    "--scenario",
                    "pr01",
                    "--track",
                    "fix",
                    "--diff",
                    str(diff_path),
                    "--grader-mode",
                    "local",
                    "--record-output",
                    str(rec_path),
                    "--json",
                ],
                cwd=root,
            )
            assert proc_pass.returncode == 0, f"stdout={proc_pass.stdout!r} stderr={proc_pass.stderr!r}"
            parsed_pass = json.loads(proc_pass.stdout)
            assert parsed_pass["value"] == CORRECT_VALUE
            assert parsed_pass["numeric_score"] == 1.0
            assert parsed_pass["primary_code"] == "P0"

            # Test Track B spec scoring via --submission-file on PR-02 virtual clock.
            spec_file = root / "spec.py"
            spec_file.write_text(PR02_COMPLETE_SPEC, encoding="utf-8")
            proc_spec = _run_cli_subprocess(
                [
                    "score",
                    "--scenario",
                    "pr02",
                    "--track",
                    "spec",
                    "--submission-file",
                    str(spec_file),
                    "--grader-mode",
                    "local",
                    "--json",
                ],
                cwd=root,
            )
            assert proc_spec.returncode == 0, f"stdout={proc_spec.stdout!r} stderr={proc_spec.stderr!r}"
            parsed_spec = json.loads(proc_spec.stdout)
            assert parsed_spec["value"] == CORRECT_VALUE
            assert parsed_spec["metadata"]["track"] == "spec"

            # Test exit code 1 on completed failure via stdin diff (`--diff -`).
            ram_diff = _make_pr01_checkout_diff(PR01_RAM_ONLY_CHECKOUT)
            proc_fail = _run_cli_subprocess(
                ["score", "--scenario", "pr01", "--track", "fix", "--diff", "-", "--grader-mode", "local", "--json"],
                stdin_text=ram_diff,
                cwd=root,
            )
            assert proc_fail.returncode == 1, f"stdout={proc_fail.stdout!r} stderr={proc_fail.stderr!r}"
            parsed_fail = json.loads(proc_fail.stdout)
            assert parsed_fail["value"] == INCORRECT_VALUE
            assert "crash_restart" in str(parsed_fail["metadata"]["failed_schedules"])
            assert parsed_fail["primary_code"] == "A3" or "A3" in parsed_fail["secondary_codes"]

            # Test exit code 2 on incomplete missing OCI image.
            proc_err = _run_cli_subprocess(
                [
                    "score",
                    "--scenario",
                    "pr01",
                    "--track",
                    "fix",
                    "--diff",
                    str(diff_path),
                    "--grader-mode",
                    "sandbox",
                    "--image",
                    "docker.io/library/proofrig-cli-missing:never",
                    "--json",
                ],
                cwd=root,
            )
            assert proc_err.returncode == 2, f"stdout={proc_err.stdout!r} stderr={proc_err.stderr!r}"
            parsed_err = json.loads(proc_err.stdout)
            assert parsed_err["value"] == ERROR_VALUE
            assert parsed_err["numeric_score"] is None
            assert parsed_err["incomplete"] is True
            assert parsed_err["needs_human_gate"] is True

            records = load_run_records_jsonl(rec_path)
            assert len(records) == 1
            assert records[0]["primary_code"] == "P0"


class InspectAdapterContainerE2ETests(unittest.TestCase):
    """Live offline OCI container (`--network=none --pull=never`) E2E tests for Inspect adapter."""

    def _assert_sandbox_ready(self) -> None:
        try:
            runtime_name, _ = detect_runtime(None)
        except SandboxError as exc:
            self.fail(f"Operational OCI runtime required for InspectAdapterContainerE2ETests: {exc}")
        digest, err_msg, _ = inspect_image_digest(DEFAULT_IMAGE, runtime_choice=cast(RuntimeKind, runtime_name))
        assert digest is not None, f"Preloaded image {DEFAULT_IMAGE} required for container E2E: {err_msg}"

    def test_pr01_offline_podman_distinguishes_ram_only_from_durable_outbox_and_persists_records(self) -> None:
        self._assert_sandbox_ready()
        ram_diff = _make_pr01_checkout_diff(PR01_RAM_ONLY_CHECKOUT)
        durable_diff = _make_pr01_checkout_diff(PR01_DURABLE_OUTBOX_CHECKOUT)

        with tempfile.TemporaryDirectory(prefix="proofrig-inspect-oci-e2e-") as tmp:
            rec_path = Path(tmp) / "inspect-oci-records.jsonl"

            ram_score = score_inspect_submission(
                scenario="pr01",
                track="fix",
                diff=ram_diff,
                grader_mode="sandbox",
                record_output=rec_path,
                agent_name="inspect-e2e",
                model_id="ram-only-candidate",
            )
            assert ram_score.value == INCORRECT_VALUE, f"ram_score={ram_score}"
            assert ram_score.numeric_score == 0.0
            assert ram_score.passed is False
            assert ram_score.incomplete is False
            assert ram_score.needs_human_gate is False
            assert ram_score.primary_code == "A3"
            assert ram_score.metadata["isolation"] == "network=none,pull=never"
            assert ram_score.metadata["failed_schedules"] == "crash_restart"
            assert ram_score.metadata["fault_schedules_passed"] == 2
            assert ram_score.metadata["fault_schedules_total"] == 3
            assert "sha256:" in str(ram_score.metadata["oci_image_digest"])

            durable_score = score_inspect_submission(
                scenario="pr01",
                track="fix",
                diff=durable_diff,
                grader_mode="sandbox",
                record_output=rec_path,
                agent_name="inspect-e2e",
                model_id="durable-outbox-candidate",
            )
            assert durable_score.value == CORRECT_VALUE, f"durable_score={durable_score}"
            assert durable_score.numeric_score == 1.0
            assert durable_score.passed is True
            assert durable_score.incomplete is False
            assert durable_score.needs_human_gate is False
            assert durable_score.primary_code == "P0"
            assert durable_score.metadata["isolation"] == "network=none,pull=never"
            assert durable_score.metadata["failed_schedules"] == ""
            assert durable_score.metadata["fault_schedules_passed"] == 3
            assert durable_score.metadata["fault_schedules_total"] == 3
            assert "sha256:" in str(durable_score.metadata["oci_image_digest"])

            records = load_run_records_jsonl(rec_path)
            assert len(records) == 2
            assert [r["primary_code"] for r in records] == ["A3", "P0"]
            assert [r["passed"] for r in records] == [False, True]
            assert all(r["grader_mode"] == "sandbox" for r in records)
            assert all(r["starter_tests"]["passed"] is True for r in records)
            assert all("sha256:" in str(r["oci_image_digest"]) for r in records)
            assert all(r["verifier_telemetry"]["report"]["isolation_mode"] == "out-of-container" for r in records)
            assert all(r["verifier_telemetry"]["report"]["verdict_sha256"] for r in records)

    def test_pr01_exported_sample_workspace_roundtrip_passes_in_offline_container(self) -> None:
        self._assert_sandbox_ready()
        sample = build_inspect_samples(scenarios=["pr01"], track="fix")[0]

        with tempfile.TemporaryDirectory(prefix="proofrig-inspect-ws-e2e-") as tmp:
            work_dir = Path(tmp) / "workspace"
            for rel, content in sample.files.items():
                dest = work_dir / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_text(content, encoding="utf-8")
            (work_dir / "checkout.py").write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")

            rec_path = Path(tmp) / "ws-records.jsonl"
            res = score_inspect_submission(
                scenario="pr01",
                track="fix",
                work_dir=work_dir,
                grader_mode="sandbox",
                record_output=rec_path,
            )
            assert res.value == CORRECT_VALUE, f"res={res}"
            assert res.numeric_score == 1.0
            assert res.primary_code == "P0"
            assert res.metadata["isolation"] == "network=none,pull=never"
            records = load_run_records_jsonl(rec_path)
            assert len(records) == 1
            assert records[0]["primary_code"] == "P0"
            assert records[0]["starter_sha256"] == sample.metadata["starter_sha256"]


if __name__ == "__main__":
    unittest.main()
