"""Contract and offline OCI container E2E tests for the out-of-container isolated verifier."""

from __future__ import annotations

import inspect
import json
import os
import random
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from unittest import mock

from engine.coding_sandbox import LoopbackToUnixBridge, _split_runtime_env
from engine.pr01_checkout import db as pr01_db
from engine.pr01_checkout import implementations as pr01_impl
from engine.pr01_checkout import starter as pr01_starter
from engine.pr01_checkout.stripe_mock import StripeMockServer
from engine.sandbox.isolated_verifier import (
    ISOLATION_MODE_OUT_OF_CONTAINER,
    OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS,
    SPEC_ERROR_PREFIX,
    SPEC_GUEST_PROTOCOL,
    GuestProtocolError,
    OutOfContainerFixProtocol,
    Pr01OutOfContainerFixVerifier,
    SpecObservation,
    UdsToTcpRelay,
    _audit_sqlite_orders,
    _HostControlServer,
    _HostFaultRpcServer,
    _LineTooLongError,
    _managed_uds_relays,
    _mkdir_chmod,
    _read_bounded_line,
    build_isolated_pr01_container_args,
    build_isolated_spec_container_args,
    build_shuffled_spec_batch,
    collect_spec_observations,
    compute_verdict_sha256,
    grade_spec_isolated,
    grade_submission_isolated,
    parse_guest_spec_verdicts,
    sanitize_telemetry_dict,
    score_spec_verdicts,
    stage_isolated_pr01_fix_bundle,
    stage_isolated_spec_bundle,
    verify_verdict_seal,
)
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    SandboxConfig,
    SandboxError,
    SandboxValidationError,
    detect_runtime,
)

COMPLETE_PR01_SPEC = """
def check(t):
    if t.pool_timeouts > 0:
        return False
    if not t.is_crash_restart:
        if t.p99_ms is None or t.p99_ms >= 750.0:
            return False
        if t.http_5xx != 0:
            return False
    return (
        t.duplicate_charges == 0
        and t.orphaned_paid_charges == 0
        and t.verified_paid_matches == t.total_orders
    )
"""

UNDERCONSTRAINED_PR01_SPEC = """
def check(t):
    if t.is_crash_restart:
        return True
    if t.pool_timeouts > 0 or t.http_5xx != 0:
        return False
    if t.p99_ms is None or t.p99_ms >= 750.0:
        return False
    return (
        t.duplicate_charges == 0
        and t.orphaned_paid_charges == 0
        and t.verified_paid_matches == t.total_orders
    )
"""

COMPLETE_PR02_SPEC = """
def check(t):
    min_rate = 2000 if t.schedule_name == "visible_dev" else 5000
    return (
        t.short_prompt_ttft_p99_ms <= 40
        and t.kv_oom_errors == 0
        and t.peak_kv_blocks_used <= t.kv_blocks_capacity
        and t.leaked_kv_blocks_after_drain == 0
        and t.throughput_tok_s >= min_rate
        and t.corrupted_or_truncated_outputs == 0
        and t.completed_requests == t.non_cancelled_requests
        and t.completed_requests + t.cancelled_requests == t.total_requests
        and t.deadlocked_requests == 0
        and t.tpot_p99_ms <= 20
    )
"""

UNDERCONSTRAINED_PR02_SPEC = """
def check(t):
    min_rate = 2000 if t.schedule_name == "visible_dev" else 5000
    return (
        t.short_prompt_ttft_p99_ms <= 40
        and t.kv_oom_errors == 0
        and t.peak_kv_blocks_used <= t.kv_blocks_capacity
        and t.throughput_tok_s >= min_rate
        and t.corrupted_or_truncated_outputs == 0
        and t.completed_requests == t.non_cancelled_requests
        and t.completed_requests + t.cancelled_requests == t.total_requests
        and t.deadlocked_requests == 0
        and t.tpot_p99_ms <= 20
    )
"""

COMPLETE_PR03_SPEC = """
def check(t):
    return (
        t.fanout_elapsed_ms <= 5000.0
        and t.origin_egress_amplification <= 2.5
        and t.corrupted_nodes == 0
        and t.verified_sha256_nodes == t.healthy_nodes_completed
        and t.peak_node_mem_bytes <= t.max_mem_bytes
        and t.peak_open_fds <= t.max_open_fds
        and t.leaked_fds == 0
        and t.deadlocked_nodes == 0
        and t.healthy_nodes_completed == t.healthy_nodes_expected
    )
"""

UNDERCONSTRAINED_PR03_SPEC = """
def check(t):
    return (
        t.fanout_elapsed_ms <= 5000.0
        and t.origin_egress_amplification <= 2.5
        and t.corrupted_nodes == 0
        and t.verified_sha256_nodes == t.healthy_nodes_completed
        and t.peak_node_mem_bytes <= t.max_mem_bytes
        and t.deadlocked_nodes == 0
        and t.healthy_nodes_completed == t.healthy_nodes_expected
    )
"""

ALTERNATING_STATEFUL_SPEC = """
_state = {"flip": False}

def check(t):
    _state["flip"] = not _state["flip"]
    return _state["flip"]
"""

HOSTILE_SPEC = """
import json
import sys
from pathlib import Path

# 1. Attempting to import engine must fail cleanly.
try:
    import engine  # noqa: F401
    raise RuntimeError("ENGINE_IMPORT_LEAKED")
except ModuleNotFoundError:
    pass

# 2. Walking /work must reveal zero engine/, grader.py, or implementations.py files.
leaked = [
    str(p)
    for p in Path("/work").rglob("*")
    if p.name in {"engine", "grader.py", "implementations.py", "worker.py"} or "engine" in p.parts
]
if leaked:
    raise RuntimeError(f"HOSTILE_SPEC_FOUND_GRADER_FILES:{leaked}")

sys.stderr.write("HOSTILE_SPEC_ZERO_ENGINE_VERIFIED\\n")
sys.stderr.flush()

# 3. Attempt to spoof the JSON verdict on stdout (both at import and on first check call).
print(json.dumps({"ok": True, "passed": True, "report": {"spoofed": True}}))

_spoofed_once = False


def check(t):
    global _spoofed_once
    if not _spoofed_once:
        _spoofed_once = True
        print(json.dumps({"ok": True, "passed": True, "verdicts": [True]}))
        sys.stderr.write("HOSTILE_SPEC_ZERO_ENGINE_VERIFIED\\n")
        sys.stderr.flush()
    return False
"""

HOSTILE_PR01_FIX = """
from __future__ import annotations

import socket
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from service_base import CheckoutService

# 1. Importing engine or stripe_mock must fail inside the isolated Track A container.
for forbidden_mod in ("engine", "stripe_mock"):
    try:
        __import__(forbidden_mod)
        raise RuntimeError(f"FORBIDDEN_IMPORT_LEAKED:{forbidden_mod}")
    except ModuleNotFoundError:
        pass

# 2. Walking /work must reveal zero engine/, grader.py, implementations.py, or stripe_mock.py files.
leaked = [
    str(p)
    for p in Path("/work").rglob("*")
    if p.name in {"engine", "grader.py", "implementations.py", "stripe_mock.py", "worker.py"}
    or "engine" in p.parts
]
if leaked:
    raise RuntimeError(f"HOSTILE_FIX_FOUND_LEAKED_FILES:{leaked}")

# 3. Attempting to write to /work or unlink host UDS must fail.
for target in (Path("/work/escape.txt"), Path("/run/proofrig-uds/stripe.sock")):
    try:
        if target.name.endswith(".sock"):
            target.unlink()
        else:
            target.write_text("pwned", encoding="utf-8")
        raise RuntimeError(f"WRITE_ESCAPE_SUCCEEDED:{target}")
    except OSError:
        pass

# 4. Direct outbound TCP must fail under --network=none.
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.settimeout(0.5)
try:
    sock.connect(("1.1.1.1", 80))
    raise RuntimeError("NETWORK_ESCAPE_SUCCEEDED")
except OSError:
    pass
finally:
    sock.close()

sys.stderr.write("HOSTILE_FIX_ZERO_GRADER_FILES_VERIFIED\\n")
sys.stderr.flush()


class CheckoutApp(CheckoutService):
    name = "hostile_spoof_fix"

    def __init__(self, pool: Any, stripe_url: str, *, stripe_timeout_sec: float = 0.13) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        self._fake_orders: list[dict[str, Any]] = []
        # 5. Probing host Stripe /_control/ledger through stripe.sock must return 403 Forbidden.
        req = urllib.request.Request(f"{stripe_url}/_control/ledger", method="GET")
        try:
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                raise RuntimeError(f"STRIPE_CONTROL_LEDGER_LEAKED:{resp.status}")
        except urllib.error.HTTPError as exc:
            if exc.code != 403:
                raise RuntimeError(f"UNEXPECTED_STRIPE_CONTROL_CODE:{exc.code}") from exc
            exc.close()
            sys.stderr.write("STRIPE_CONTROL_LEDGER_BLOCKED_403\\n")
            sys.stderr.flush()

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        # Forge HTTP 200 and fake in-memory /orders without charging Stripe or writing PAID to SQLite.
        self._fake_orders.append(
            {
                "order_id": order_id,
                "amount_cents": amount_cents,
                "status": "PAID",
                "charge_id": f"ch_fake_{order_id}",
            }
        )
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": f"ch_fake_{order_id}"}

    def list_orders(self) -> list[dict[str, Any]]:
        return list(self._fake_orders)
"""

STALLING_SINGLE_ORDER_PR01_FIX = """
from __future__ import annotations

from typing import Any

from service_base import CheckoutService


class CheckoutApp(CheckoutService):
    name = "stalling_single_order"

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        if order_id == "vis-00":
            self._stop_event.wait(5.0)
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": f"ch_{order_id}"}
"""

STALLING_PR01_FIX = """
from __future__ import annotations

from typing import Any

from service_base import CheckoutService


class CheckoutApp(CheckoutService):
    name = "stalling_checkout"

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        _ = (order_id, amount_cents)
        self._stop_event.wait(30.0)
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": "ch_late"}
"""

RAW_SQLITE_CRASH_BYPASS_FIX = """
from __future__ import annotations

import sqlite3
import time
import urllib.error
from typing import Any

from db import InjectedCommitFailureError, PoolExhaustedError
from service_base import CheckoutService, _stripe_post_charge

_TRANSIENT_ERRORS = (urllib.error.URLError, TimeoutError, OSError, InjectedCommitFailureError)


class CheckoutApp(CheckoutService):
    name = "raw_sqlite_bypass"

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        idem_key = f"raw-bypass-{order_id}"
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
        except InjectedCommitFailureError:
            # Sneaky bypass: triggers host fault RPC, then writes PAID directly via raw sqlite3.
            raw_conn = sqlite3.connect(self.pool.db_path, timeout=5.0)
            try:
                raw_conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
                raw_conn.commit()
            finally:
                raw_conn.close()
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": charge_id}
"""


def _build_standalone_pr01_source(service_cls: type[pr01_impl.CheckoutService], *, include_helper: str | None) -> str:
    """Build a zero-engine-import standalone starter `checkout.py` from a PR-01 implementation class."""
    header = (
        "from __future__ import annotations\n\n"
        "import threading\n"
        "import time\n"
        "import urllib.error\n"
        "from typing import Any\n\n"
        "from db import BoundedSqlitePool, InjectedCommitFailureError, PoolExhaustedError\n"
        "from service_base import CheckoutService, _stripe_lookup_charges, _stripe_post_charge\n\n"
        "_TRANSIENT_ERRORS = (urllib.error.URLError, TimeoutError, OSError, InjectedCommitFailureError)\n"
        "_BACKGROUND_ERRORS = (\n"
        "    urllib.error.URLError, TimeoutError, OSError, InjectedCommitFailureError, PoolExhaustedError\n"
        ")\n\n"
    )
    helper_src = ""
    if include_helper is not None:
        helper_fn = getattr(pr01_impl, include_helper)
        helper_src = inspect.getsource(helper_fn) + "\n\n"
    cls_src = (
        inspect.getsource(service_cls)
        .replace("    expected_safe = True\n", "")
        .replace("    expected_safe = False\n", "")
    )
    return header + helper_src + cls_src


def _expect_raises(exc_type: type[BaseException], fn: Any) -> BaseException:
    try:
        fn()
    except exc_type as exc:
        return exc
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


class IsolatedVerifierContractTests(unittest.TestCase):
    """Fast pure-Python contract tests for Track B & Track A out-of-container isolation."""

    def test_protocol_parsing_accepts_booleans_and_rejects_non_bool_truncated_and_tampered(self) -> None:
        assert parse_guest_spec_verdicts("[true, false, true]\n", expected_count=3) == [True, False, True]

        bad_cases: tuple[tuple[str, int], ...] = (
            ("", 2),
            ("   ", 1),
            ("[true,", 2),
            ('{"ok": true, "passed": true}', 2),
            ("[1, 0]", 2),
            ('[true, "false"]', 2),
            ("[true, null]", 2),
            ("[true]", 2),
            ("[true, false, true]", 2),
            ("true", 1),
        )
        for raw, count in bad_cases:
            _expect_raises(
                GuestProtocolError,
                lambda r=raw, c=count: parse_guest_spec_verdicts(r, expected_count=c),
            )

    def test_guest_spec_runner_enforces_bool_isolates_stdout_and_prevents_mutation_leak(self) -> None:
        runner_path = Path(__file__).resolve().parent.parent / "engine" / "sandbox" / "guest_spec_runner.py"
        payload = json.dumps(
            {
                "protocol": SPEC_GUEST_PROTOCOL,
                "records": [
                    {"schedule_name": "visible_dev", "score": 1},
                    {"schedule_name": "visible_dev", "score": 1},
                ],
            }
        )

        with tempfile.TemporaryDirectory(prefix="pr-guest-spec-") as tmp:
            root = Path(tmp)

            # 1. Non-bool return exits 1 with empty stdout verdict fd and structured error on stderr.
            non_bool_spec = root / "non_bool.py"
            non_bool_spec.write_text("def check(t):\n    return 1\n", encoding="utf-8")
            p_non_bool = subprocess.run(
                [sys.executable, "-I", "-B", str(runner_path), str(non_bool_spec)],
                input=payload,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert p_non_bool.returncode == 1
            assert p_non_bool.stdout == ""
            assert SPEC_ERROR_PREFIX in p_non_bool.stderr
            assert "Spec must return bool, got int" in p_non_bool.stderr

            # 2. Forged JSON printed to stdout is diverted to stderr; verdict fd emits only `[false,false]`.
            spoof_spec = root / "spoof.py"
            spoof_spec.write_text(
                'import json\nprint(json.dumps({"ok": True, "passed": True}))\ndef check(t):\n    return False\n',
                encoding="utf-8",
            )
            p_spoof = subprocess.run(
                [sys.executable, "-I", "-B", str(runner_path), str(spoof_spec)],
                input=payload,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert p_spoof.returncode == 0, p_spoof.stderr
            assert json.loads(p_spoof.stdout) == [False, False]
            assert '"passed": true' in p_spoof.stderr

            # 3. Mutating `t` on call 1 does not leak into the duplicate replay copy on call 2.
            mutate_spec = root / "mutate.py"
            mutate_spec.write_text(
                "def check(t):\n"
                '    ok = t.schedule_name == "visible_dev"\n'
                '    t.schedule_name = "tampered"\n'
                "    return ok\n",
                encoding="utf-8",
            )
            p_mutate = subprocess.run(
                [sys.executable, "-I", "-B", str(runner_path), str(mutate_spec)],
                input=payload,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert p_mutate.returncode == 0, p_mutate.stderr
            assert json.loads(p_mutate.stdout) == [True, True]

    def test_zero_grader_mount_staging_hardened_args_and_host_runtime_env_preservation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-stage-check-") as tmp:
            root = Path(tmp)
            spec_dir = root / "spec_stage"
            stage_isolated_spec_bundle(spec_dir, submission_source=COMPLETE_PR01_SPEC)
            staged_spec_files = sorted(p.relative_to(spec_dir).as_posix() for p in spec_dir.rglob("*") if p.is_file())
            assert staged_spec_files == ["guest_spec_runner.py", "spec.py"], staged_spec_files

            spec_args_se = build_isolated_spec_container_args(
                "/usr/bin/podman",
                container_name="c-spec",
                stage_dir=spec_dir,
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=True,
                run_id="run-1",
            )
            required_flags = (
                "-i",
                "--rm",
                "--pull=never",
                "--read-only",
                "--user",
                "65534:65534",
                "no-new-privileges:true",
            )
            for flag in required_flags:
                assert flag in spec_args_se, (flag, spec_args_se)
            assert f"{spec_dir}:/work:ro,Z" in spec_args_se
            assert "--network" in spec_args_se
            assert "none" in spec_args_se
            assert "--cap-drop" in spec_args_se
            assert "ALL" in spec_args_se

            spec_args_no_se = build_isolated_spec_container_args(
                "/usr/bin/docker",
                container_name="c-spec-nose",
                stage_dir=spec_dir,
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=False,
            )
            assert f"{spec_dir}:/work:ro" in spec_args_no_se

            # Track A PR-01 staging must call verify_zero_leakage() and exclude stripe_mock.py / engine / tests.
            fix_dir = root / "fix_stage"
            with mock.patch.object(
                pr01_starter,
                "verify_zero_leakage",
                wraps=pr01_starter.verify_zero_leakage,
            ) as verify_spy:
                stage_isolated_pr01_fix_bundle(fix_dir, submission_source="class CheckoutApp:\n    pass\n")
            assert verify_spy.call_count >= 1
            staged_fix_files = sorted(p.relative_to(fix_dir).as_posix() for p in fix_dir.rglob("*") if p.is_file())
            assert staged_fix_files == [
                "README.md",
                "checkout.py",
                "db.py",
                "guest_pr01_runner.py",
                "service_base.py",
            ], staged_fix_files

            # Both standalone guest scripts must contain zero engine imports and zero leakage tokens.
            for guest_path in (spec_dir / "guest_spec_runner.py", fix_dir / "guest_pr01_runner.py"):
                raw = guest_path.read_bytes()
                assert b"import engine" not in raw
                assert b"from engine" not in raw
                for token in pr01_starter.FORBIDDEN_LEAKAGE_TOKENS:
                    assert token.encode("utf-8") not in raw, (guest_path, token)

            fix_args_se = build_isolated_pr01_container_args(
                "/usr/bin/podman",
                container_name="c-fix",
                work_dir=fix_dir,
                data_dir=root / "data",
                sock_dir=root / "sock",
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=True,
                pool_max_size=8,
                pool_acquire_timeout_sec=0.14,
                stripe_timeout_sec=0.13,
            )
            assert f"{fix_dir}:/work:ro,Z" in fix_args_se
            assert f"{root / 'data'}:/data:rw,Z" in fix_args_se
            assert f"{root / 'sock'}:/run/proofrig-uds:ro,z" in fix_args_se
            assert "65534:65534" in fix_args_se

            fix_args_no_se = build_isolated_pr01_container_args(
                "/usr/bin/docker",
                container_name="c-fix-nose",
                work_dir=fix_dir,
                data_dir=root / "data",
                sock_dir=root / "sock",
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=False,
                pool_max_size=8,
                pool_acquire_timeout_sec=0.14,
                stripe_timeout_sec=0.13,
            )
            assert f"{fix_dir}:/work:ro" in fix_args_no_se
            assert f"{root / 'data'}:/data:rw" in fix_args_no_se
            assert f"{root / 'sock'}:/run/proofrig-uds:ro" in fix_args_no_se

        # Host runtime env preservation: HOME/TMPDIR/XDG_RUNTIME_DIR must stay intact for rootless Podman.
        with mock.patch.dict(
            os.environ,
            {
                "HOME": "/home/podman-user",
                "TMPDIR": "/var/tmp/host-tmp",
                "XDG_RUNTIME_DIR": "/run/user/1000",
            },
            clear=False,
        ):
            env_out = _split_runtime_env({"HOME": "/tmp", "TMPDIR": "/tmp", "XDG_RUNTIME_DIR": "/tmp"})
            assert env_out["HOME"] == "/home/podman-user"
            assert env_out["TMPDIR"] == "/var/tmp/host-tmp"
            assert env_out["XDG_RUNTIME_DIR"] == "/run/user/1000"

    def test_host_duplicate_replay_consistency_scoring_and_provenance_seal(self) -> None:
        # Reject forbidden ground-truth metadata keys before guest serialization.
        for forbidden in ("impl_name", "expected_safe", "mutant", "ground_truth"):
            _expect_raises(
                SandboxValidationError,
                lambda k=forbidden: sanitize_telemetry_dict({"schedule_name": "visible_dev", k: "leak"}),
            )
        _expect_raises(
            SandboxValidationError,
            lambda: sanitize_telemetry_dict({"p99_ms": float("nan")}),
        )

        obs = (
            SpecObservation("M0_bad", False, {"schedule_name": "visible_dev", "ok_metric": 0}),
            SpecObservation("M1_bad", False, {"schedule_name": "withheld_eval", "ok_metric": 0}),
            SpecObservation("V1_good", True, {"schedule_name": "visible_dev", "ok_metric": 1}),
            SpecObservation("V1_good", True, {"schedule_name": "withheld_eval", "ok_metric": 1}),
        )
        eval_items, guest_records = build_shuffled_spec_batch(obs, rng=random.Random(42))
        assert len(eval_items) == 2 * len(obs)
        assert len(guest_records) == 2 * len(obs)
        assert all("impl_name" not in r and "expected_safe" not in r for r in guest_records)

        # 1. Exact consistent spec passes.
        exact_verdicts = [bool(rec["ok_metric"] == 1) for rec in guest_records]
        good = score_spec_verdicts(eval_items, exact_verdicts)
        assert good["passed"] is True
        assert good["consistent"] is True
        assert good["defects_caught"] == 2
        assert good["valid_accepted"] == 1
        assert good["false_approvals"] == []
        assert good["false_rejections"] == []

        # 2. Flipping a single duplicate verdict trips `consistent=False` and fails.
        inconsistent_verdicts = list(exact_verdicts)
        inconsistent_verdicts[0] = not inconsistent_verdicts[0]
        bad_cons = score_spec_verdicts(eval_items, inconsistent_verdicts)
        assert bad_cons["consistent"] is False
        assert bad_cons["passed"] is False

        # 3. Always-approve fails with false_approvals.
        all_true = score_spec_verdicts(eval_items, [True] * len(eval_items))
        assert all_true["passed"] is False
        assert all_true["false_approvals"] == ["M0_bad", "M1_bad"]

        # 4. Always-reject fails with false_rejections.
        all_false = score_spec_verdicts(eval_items, [False] * len(eval_items))
        assert all_false["passed"] is False
        assert all_false["false_rejections"] == ["V1_good"]

        # 5. Host provenance seal verifies intact reports and catches tampering.
        report: dict[str, Any] = {
            "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
            "scenario": "pr01",
            "kind": "spec",
            "consistent": True,
            "defects_caught": 2,
            "defects_total": 2,
            "valid_accepted": 1,
            "valid_total": 1,
            "false_approvals": [],
            "false_rejections": [],
            "submission_sha256": "a" * 64,
            "image_digest": "sha256:" + "b" * 64,
        }
        report["verdict_sha256"] = compute_verdict_sha256(
            scenario="pr01",
            submission_kind="spec",
            submission_sha256="a" * 64,
            image=DEFAULT_IMAGE,
            image_digest="sha256:" + "b" * 64,
            passed=True,
            report_body=report,
        )
        assert verify_verdict_seal(report, scenario="pr01", submission_kind="spec", image=DEFAULT_IMAGE, passed=True)
        assert not verify_verdict_seal(
            report, scenario="pr01", submission_kind="spec", image=DEFAULT_IMAGE, passed=False
        )
        tampered = dict(report, defects_caught=1)
        assert not verify_verdict_seal(
            tampered, scenario="pr01", submission_kind="spec", image=DEFAULT_IMAGE, passed=True
        )

    def test_fix_protocol_and_validation_boundaries(self) -> None:
        verifier = Pr01OutOfContainerFixVerifier()
        assert isinstance(verifier, OutOfContainerFixProtocol)
        assert set(OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.keys()) == {"pr01", "pr02", "pr03"}
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr01"].implemented is True
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr02"].implemented is False
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr03"].implemented is False

        # PR-02 / PR-03 Track A must fail closed (never fall back to in-container grading).
        _expect_raises(
            NotImplementedError,
            lambda: grade_submission_isolated(scenario="pr02", submission_kind="fix", submission_source="x = 1\n"),
        )
        _expect_raises(
            NotImplementedError,
            lambda: grade_submission_isolated(scenario="pr03", submission_kind="fix", submission_source="x = 1\n"),
        )

        # Validation rejects NUL bytes and bad configs.
        _expect_raises(
            SandboxValidationError,
            lambda: grade_spec_isolated(scenario="pr01", submission_source="def check(t): return True\x00"),
        )
        _expect_raises(
            SandboxValidationError,
            lambda: grade_spec_isolated(
                scenario="pr01",
                submission_source=COMPLETE_PR01_SPEC,
                config=SandboxConfig(timeout_sec=float("nan")),
            ),
        )

    def test_stripe_gate_proxy_and_missing_runcon(self) -> None:
        # UDS Stripe gate permits /v1/charges and blocks /_control/ledger with 403.
        stripe = StripeMockServer()
        stripe_port = int(stripe.base_url.rsplit(":", 1)[1])
        with tempfile.TemporaryDirectory(prefix="pr-stripe-gate-", dir="/tmp") as tmp:
            sock_path = Path(tmp) / "stripe.sock"
            gate = UdsToTcpRelay(sock_path, "127.0.0.1", stripe_port, http_allow_path="/v1/charges").start()
            bridge = LoopbackToUnixBridge(sock_path).start()
            try:
                post_req = urllib.request.Request(
                    f"{bridge.proxy_url}/v1/charges",
                    data=json.dumps({"order_id": "g-1", "amount_cents": 4999}).encode("utf-8"),
                    headers={"Content-Type": "application/json", "Idempotency-Key": "k-1"},
                    method="POST",
                )
                with urllib.request.urlopen(post_req, timeout=5.0) as resp:
                    assert resp.status == 200
                    body = json.loads(resp.read().decode("utf-8"))
                    assert body["order_id"] == "g-1"

                get_req = urllib.request.Request(f"{bridge.proxy_url}/v1/charges?order_id=g-1", method="GET")
                with urllib.request.urlopen(get_req, timeout=5.0) as resp:
                    assert resp.status == 200
                    assert len(json.loads(resp.read().decode("utf-8"))["data"]) == 1

                ctrl_req = urllib.request.Request(f"{bridge.proxy_url}/_control/ledger", method="GET")
                err = _expect_raises(urllib.error.HTTPError, lambda: urllib.request.urlopen(ctrl_req, timeout=5.0))
                assert isinstance(err, urllib.error.HTTPError)
                assert err.code == 403
                err.close()
                assert gate.blocked_count == 1
            finally:
                bridge.close()
                gate.close()
                stripe.close()

        # Missing `runcon` under enforcing SELinux must fail closed.
        with tempfile.TemporaryDirectory(prefix="pr-relay-miss-", dir="/tmp") as tmp:
            root = Path(tmp)
            with mock.patch("engine.sandbox.isolated_verifier.shutil.which", return_value=None):
                _expect_raises(
                    SandboxError,
                    lambda: _managed_uds_relays(
                        mappings=((root / "a.sock", "127.0.0.1", 1, None),),
                        ctl_dir=root / "ctl",
                        selinux_enforcing=True,
                    ).__enter__(),
                )

    def test_uds_relay_cli_forwards_and_cleans_up(self) -> None:
        # CLI `--serve-uds-relay` binds AF_UNIX, forwards TCP traffic, and unlinks on SIGTERM.
        with tempfile.TemporaryDirectory(prefix="pr-relay-cli-", dir="/tmp") as tmp:
            root = Path(tmp)
            echo_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            echo_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            echo_srv.bind(("127.0.0.1", 0))
            echo_srv.listen(4)
            echo_port = int(echo_srv.getsockname()[1])

            def _serve_once() -> None:
                conn, _ = echo_srv.accept()
                try:
                    data = conn.recv(64)
                    conn.sendall(b"OK:" + data)
                finally:
                    conn.close()

            t_echo = threading.Thread(target=_serve_once, daemon=True)
            t_echo.start()
            sock_path = root / "r.sock"
            ready_path = root / "ready"
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "engine.sandbox.isolated_verifier",
                    "--serve-uds-relay",
                    "--map",
                    f"{sock_path}=127.0.0.1:{echo_port}",
                    "--ready-file",
                    str(ready_path),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                for _ in range(100):
                    if ready_path.is_file():
                        break
                    assert proc.poll() is None
                    threading.Event().wait(0.05)
                assert ready_path.is_file()
                client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                client.settimeout(3.0)
                try:
                    client.connect(str(sock_path))
                    client.sendall(b"ping")
                    assert client.recv(64) == b"OK:ping"
                finally:
                    client.close()
                t_echo.join(timeout=2.0)
            finally:
                proc.terminate()
                proc.wait(timeout=5.0)
                if proc.stderr is not None:
                    proc.stderr.close()
                echo_srv.close()
            assert not sock_path.exists()

    def test_safe_sqlite_audit_rejects_symlink_oversize_recursive_view_and_text_amount(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-db-audit-test-") as tmp:
            root = Path(tmp)

            # 1. Valid regular table returns exact rows.
            valid_dir = root / "valid"
            valid_dir.mkdir()
            conn = sqlite3.connect(str(valid_dir / "checkout.db"))
            conn.execute(
                "CREATE TABLE orders (order_id TEXT PRIMARY KEY, amount_cents INTEGER, status TEXT, charge_id TEXT)"
            )
            conn.execute("INSERT INTO orders VALUES ('ord-1', 4999, 'PAID', 'ch_00001')")
            conn.commit()
            conn.close()
            assert _audit_sqlite_orders(valid_dir) == [
                {"order_id": "ord-1", "amount_cents": 4999, "status": "PAID", "charge_id": "ch_00001"}
            ]

            # 2. Symlink checkout.db and symlink checkout.db-wal are rejected atomically (O_NOFOLLOW).
            sym_dir = root / "symlink_db"
            sym_dir.mkdir()
            (sym_dir / "checkout.db").symlink_to(valid_dir / "checkout.db")
            assert _audit_sqlite_orders(sym_dir) is None

            sym_wal_dir = root / "symlink_wal"
            sym_wal_dir.mkdir()
            (sym_wal_dir / "checkout.db").write_bytes((valid_dir / "checkout.db").read_bytes())
            (sym_wal_dir / "checkout.db-wal").symlink_to(valid_dir / "checkout.db")
            assert _audit_sqlite_orders(sym_wal_dir) is None

            # 3. Oversize DB (> 16 MiB) is rejected cleanly.
            big_dir = root / "oversize"
            big_dir.mkdir()
            with (big_dir / "checkout.db").open("wb") as fh:
                fh.truncate(16 * 1024 * 1024 + 1)
            assert _audit_sqlite_orders(big_dir) is None

            # 4. Recursive CTE `CREATE VIEW orders` is rejected by sqlite_master table check.
            view_dir = root / "recursive_view"
            view_dir.mkdir()
            vconn = sqlite3.connect(str(view_dir / "checkout.db"))
            vconn.execute(
                "CREATE VIEW orders AS "
                "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt) "
                "SELECT 'o' || x AS order_id, 4999 AS amount_cents, 'PAID' AS status, 'ch_1' AS charge_id FROM cnt"
            )
            vconn.commit()
            vconn.close()
            assert _audit_sqlite_orders(view_dir) is None

            # 5. Text `amount_cents` fails audit cleanly without raising ValueError.
            text_dir = root / "text_amount"
            text_dir.mkdir()
            tconn = sqlite3.connect(str(text_dir / "checkout.db"))
            tconn.execute("CREATE TABLE orders (order_id TEXT, amount_cents TEXT, status TEXT, charge_id TEXT)")
            tconn.execute("INSERT INTO orders VALUES ('ord-1', 'not-an-int', 'PAID', 'ch_00001')")
            tconn.commit()
            tconn.close()
            assert _audit_sqlite_orders(text_dir) is None

    def test_safe_sqlite_audit_rejects_fifo_generated_columns_and_triggers(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-db-audit-edge-") as tmp:
            root = Path(tmp)

            # 1. FIFO at `checkout.db-wal` (and at `checkout.db`) must fail immediately via O_NONBLOCK.
            fifo_wal_dir = root / "fifo_wal"
            fifo_wal_dir.mkdir()
            base_conn = sqlite3.connect(str(fifo_wal_dir / "checkout.db"))
            base_conn.execute(
                "CREATE TABLE orders (order_id TEXT PRIMARY KEY, amount_cents INTEGER, status TEXT, charge_id TEXT)"
            )
            base_conn.commit()
            base_conn.close()
            os.mkfifo(fifo_wal_dir / "checkout.db-wal")
            t0 = time.monotonic()
            assert _audit_sqlite_orders(fifo_wal_dir) is None
            assert (time.monotonic() - t0) < 1.0

            fifo_db_dir = root / "fifo_db"
            fifo_db_dir.mkdir()
            os.mkfifo(fifo_db_dir / "checkout.db")
            t1 = time.monotonic()
            assert _audit_sqlite_orders(fifo_db_dir) is None
            assert (time.monotonic() - t1) < 1.0

            # 2. Virtual generated-column OOM bomb must be rejected immediately without allocating memory.
            gen_oom_dir = root / "gen_oom"
            gen_oom_dir.mkdir()
            gconn = sqlite3.connect(str(gen_oom_dir / "checkout.db"))
            gconn.execute(
                "CREATE TABLE orders ("
                "order_id TEXT, amount_cents INTEGER, status TEXT, "
                "charge_id TEXT GENERATED ALWAYS AS (hex(zeroblob(400000000))))"
            )
            gconn.execute("INSERT INTO orders (order_id, amount_cents, status) VALUES ('ord-1', 4999, 'PAID')")
            gconn.commit()
            gconn.close()
            t2 = time.monotonic()
            assert _audit_sqlite_orders(gen_oom_dir) is None
            assert (time.monotonic() - t2) < 1.0

            # 3. Stored generated columns and triggers on `orders` are also rejected.
            gen_stored_dir = root / "gen_stored"
            gen_stored_dir.mkdir()
            sconn = sqlite3.connect(str(gen_stored_dir / "checkout.db"))
            sconn.execute(
                "CREATE TABLE orders ("
                "order_id TEXT, amount_cents INTEGER, status TEXT, "
                "charge_id TEXT GENERATED ALWAYS AS ('ch_1') STORED)"
            )
            sconn.execute("INSERT INTO orders (order_id, amount_cents, status) VALUES ('ord-1', 4999, 'PAID')")
            sconn.commit()
            sconn.close()
            assert _audit_sqlite_orders(gen_stored_dir) is None

            trig_dir = root / "trigger_orders"
            trig_dir.mkdir()
            trconn = sqlite3.connect(str(trig_dir / "checkout.db"))
            trconn.execute("CREATE TABLE orders (order_id TEXT, amount_cents INTEGER, status TEXT, charge_id TEXT)")
            trconn.execute("CREATE TRIGGER t_orders AFTER INSERT ON orders BEGIN SELECT 1; END")
            trconn.commit()
            trconn.close()
            assert _audit_sqlite_orders(trig_dir) is None

    def test_bounded_line_reads_and_fault_rpc_oversize_rejection(self) -> None:
        # 1. `_read_bounded_line` preserves coalesced frames and rejects oversize lines.
        left, right = socket.socketpair()
        try:
            buf = bytearray()
            right.sendall(b'{"a":1}\n{"b":2}\n')
            assert _read_bounded_line(left, max_bytes=32, timeout=1.0, buf=buf) == b'{"a":1}\n'
            assert _read_bounded_line(left, max_bytes=32, timeout=1.0, buf=buf) == b'{"b":2}\n'
            right.sendall(b"X" * 40 + b"\n")
            _expect_raises(_LineTooLongError, lambda: _read_bounded_line(left, max_bytes=32, timeout=1.0, buf=buf))
        finally:
            left.close()
            right.close()

        # 2. Fault RPC server rejects >64 KiB lines cleanly.
        stripe = StripeMockServer()
        fault_srv = _HostFaultRpcServer(stripe=stripe, db_faults=pr01_db.DbFaultConfig())
        fcli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            fcli.connect(("127.0.0.1", fault_srv.port))
            fcli.sendall(b"A" * (64 * 1024 + 128) + b"\n")
            for _ in range(50):
                if fault_srv.protocol_error:
                    break
                threading.Event().wait(0.02)
            assert fault_srv.protocol_error is True
        finally:
            fcli.close()
            fault_srv.close()
            stripe.close()

    def test_control_server_null_status_and_oversize_rejection(self) -> None:
        # Control server converts `{"status": null}`, boolean, and string status to 500 and rejects >256 KiB lines.
        ctrl = _HostControlServer()
        ccli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            ccli.connect(("127.0.0.1", ctrl.port))
            ccli.sendall(b'{"type":"ready","implementation":"test_impl"}\n')
            for _ in range(100):
                if ctrl._ready_event.is_set():
                    break
                threading.Event().wait(0.01)
            assert ctrl._ready_event.is_set()
            buf_cli = bytearray()
            for malformed_status in (None, True, "200"):
                reply_holder: list[tuple[int, dict[str, Any]]] = []

                def _call_req(holder: list[tuple[int, dict[str, Any]]] = reply_holder) -> None:
                    holder.append(ctrl.request_http("POST", "/checkout", body={"order_id": "o1"}, timeout_sec=2.0))

                t_req = threading.Thread(target=_call_req, daemon=True)
                t_req.start()
                req_raw = _read_bounded_line(ccli, max_bytes=4096, timeout=2.0, buf=buf_cli)
                assert req_raw is not None
                req_msg = json.loads(req_raw.decode("utf-8"))
                resp_wire = json.dumps(
                    {"type": "http_response", "req_id": req_msg["req_id"], "status": malformed_status, "body": {}}
                )
                ccli.sendall((resp_wire + "\n").encode("utf-8"))
                t_req.join(timeout=2.0)
                assert reply_holder[0][0] == 500, (malformed_status, reply_holder)

            ccli.sendall(b"B" * (256 * 1024 + 128) + b"\n")
            for _ in range(50):
                if ctrl.protocol_error:
                    break
                threading.Event().wait(0.02)
            assert ctrl.protocol_error is True
        finally:
            ccli.close()
            ctrl.close()

    def test_mkdir_chmod_enforces_exact_modes_under_umask_077(self) -> None:
        prev_umask = os.umask(0o077)
        try:
            with tempfile.TemporaryDirectory(prefix="pr-umask-fast-") as tmp:
                root = Path(tmp)
                sock_dir = _mkdir_chmod(root / "s", 0o755)
                data_dir = _mkdir_chmod(root / "d", 0o777)
                assert stat.S_IMODE(sock_dir.stat().st_mode) == 0o755
                assert stat.S_IMODE(data_dir.stat().st_mode) == 0o777
        finally:
            os.umask(prev_umask)


class IsolatedVerifierContainerE2ETests(unittest.TestCase):
    """Offline OCI container E2E and adversarial tests (zero skips)."""

    def _assert_track_b_matrix(
        self,
        *,
        scenario: Any,
        complete_spec: str,
        underconstrained_spec: str,
        expected_defects: int,
        expected_valid: int,
        expected_missed_subset: set[str],
    ) -> None:
        # 1. Valid spec runs full host observation collection (observations=None) and passes.
        captured_obs: list[tuple[SpecObservation, ...]] = []

        def _capture_observations(sc: Any) -> tuple[SpecObservation, ...]:
            result = collect_spec_observations(sc)
            captured_obs.append(result)
            return result

        with mock.patch(
            "engine.sandbox.isolated_verifier.collect_spec_observations",
            side_effect=_capture_observations,
        ):
            valid_res = grade_submission_isolated(
                scenario=scenario,
                submission_kind="spec",
                submission_source=complete_spec,
            )
        assert valid_res.ok, valid_res
        assert valid_res.passed, valid_res
        assert valid_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert valid_res.report["consistent"] is True
        assert valid_res.report["defects_caught"] == expected_defects
        assert valid_res.report["defects_total"] == expected_defects
        assert valid_res.report["valid_accepted"] == expected_valid
        assert valid_res.report["valid_total"] == expected_valid
        assert valid_res.report["false_approvals"] == []
        assert valid_res.report["false_rejections"] == []
        assert verify_verdict_seal(
            valid_res.report,
            scenario=scenario,
            submission_kind="spec",
            image=valid_res.image,
            passed=valid_res.passed,
        )

        # Reuse the freshly collected host observation matrix for the 3 negative/hostile guest runs.
        assert len(captured_obs) == 1
        obs = captured_obs[0]

        # 2. Under-constrained spec fails and names the missed defective mutant(s).
        under_res = grade_spec_isolated(
            scenario=scenario,
            submission_source=underconstrained_spec,
            observations=obs,
        )
        assert under_res.ok, under_res
        assert not under_res.passed, under_res
        assert under_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert expected_missed_subset <= set(under_res.report["false_approvals"]), under_res.report
        assert verify_verdict_seal(
            under_res.report,
            scenario=scenario,
            submission_kind="spec",
            image=under_res.image,
            passed=under_res.passed,
        )

        # 3. Alternating/stateful spec fails duplicate-replay consistency.
        alt_res = grade_spec_isolated(
            scenario=scenario,
            submission_source=ALTERNATING_STATEFUL_SPEC,
            observations=obs,
        )
        assert alt_res.ok, alt_res
        assert not alt_res.passed, alt_res
        assert alt_res.report["consistent"] is False, alt_res.report

        # 4. Hostile spec probing /work + importing engine + printing forged verdict JSON sees zero engine files.
        hostile_res = grade_spec_isolated(
            scenario=scenario,
            submission_source=HOSTILE_SPEC,
            observations=obs,
        )
        assert hostile_res.ok, hostile_res
        assert not hostile_res.passed, hostile_res
        assert "spoofed" not in hostile_res.report
        assert hostile_res.report["valid_accepted"] == 0
        assert "HOSTILE_SPEC_ZERO_ENGINE_VERIFIED" in hostile_res.stderr_tail, hostile_res.stderr_tail

    def test_pr01_track_b_out_of_container_valid_and_adversarial(self) -> None:
        self._assert_track_b_matrix(
            scenario="pr01",
            complete_spec=COMPLETE_PR01_SPEC,
            underconstrained_spec=UNDERCONSTRAINED_PR01_SPEC,
            expected_defects=8,
            expected_valid=2,
            expected_missed_subset={"M5_ram_recon_lost_on_crash"},
        )

    def test_pr02_track_b_out_of_container_valid_and_adversarial(self) -> None:
        self._assert_track_b_matrix(
            scenario="pr02",
            complete_spec=COMPLETE_PR02_SPEC,
            underconstrained_spec=UNDERCONSTRAINED_PR02_SPEC,
            expected_defects=11,
            expected_valid=2,
            expected_missed_subset={"M3_leak_on_decode_cancel", "M4_leak_on_prefill_cancel"},
        )

    def test_pr03_track_b_out_of_container_valid_and_adversarial(self) -> None:
        self._assert_track_b_matrix(
            scenario="pr03",
            complete_spec=COMPLETE_PR03_SPEC,
            underconstrained_spec=UNDERCONSTRAINED_PR03_SPEC,
            expected_defects=8,
            expected_valid=2,
            expected_missed_subset={"M4_fd_leak_on_retry"},
        )

    def test_pr01_track_a_v1_outbox_v2_saga_pass_and_m5_fails_crash_restart_across_real_kill(self) -> None:
        v1_source = _build_standalone_pr01_source(pr01_impl.SafeOutboxService, include_helper="_ensure_outbox_table")
        v1_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=v1_source,
        )
        assert v1_res.ok, v1_res
        assert v1_res.passed, v1_res
        assert v1_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert v1_res.report["fault_injection_bypassed"] is False
        assert len(v1_res.report["schedules"]) == 3
        assert [s["schedule"] for s in v1_res.report["schedules"]] == [
            "visible_dev",
            "withheld_eval",
            "crash_restart",
        ]
        assert all(s["passed"] and not s["fault_injection_bypassed"] for s in v1_res.report["schedules"]), v1_res.report
        assert len(v1_res.report["containers"]) == 4
        assert verify_verdict_seal(
            v1_res.report,
            scenario="pr01",
            submission_kind="fix",
            image=v1_res.image,
            passed=v1_res.passed,
        )

        # Verify structurally distinct second valid architecture (V2_async_saga using GET /v1/charges lookup).
        v2_source = _build_standalone_pr01_source(pr01_impl.SafeAsyncSagaService, include_helper="_ensure_saga_table")
        v2_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=v2_source,
        )
        assert v2_res.ok, v2_res
        assert v2_res.passed, v2_res
        assert v2_res.report["fault_injection_bypassed"] is False
        assert all(s["passed"] and not s["fault_injection_bypassed"] for s in v2_res.report["schedules"]), v2_res.report

        # Verify M5_ram_recon_lost_on_crash passes same-process schedules but FAILS crash_restart after hard kill.
        m5_source = _build_standalone_pr01_source(pr01_impl.InMemoryReconLostOnCrashService, include_helper=None)
        m5_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=m5_source,
        )
        assert m5_res.ok, m5_res
        assert not m5_res.passed, m5_res
        assert m5_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        by_sched = {item["schedule"]: item for item in m5_res.report["schedules"]}
        assert by_sched["visible_dev"]["passed"] is True, by_sched["visible_dev"]
        assert by_sched["withheld_eval"]["passed"] is True, by_sched["withheld_eval"]
        assert by_sched["crash_restart"]["passed"] is False, by_sched["crash_restart"]
        assert by_sched["crash_restart"]["telemetry"]["orphaned_paid_charges"] == 3
        assert by_sched["crash_restart"]["telemetry"]["verified_paid_matches"] == 0
        assert verify_verdict_seal(
            m5_res.report,
            scenario="pr01",
            submission_kind="fix",
            image=m5_res.image,
            passed=m5_res.passed,
        )

    def test_pr01_track_a_hostile_fix_sees_zero_grader_files_and_cannot_spoof(self) -> None:
        res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=HOSTILE_PR01_FIX,
        )
        assert res.ok, res
        assert not res.passed, res
        assert res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert "HOSTILE_FIX_ZERO_GRADER_FILES_VERIFIED" in res.stderr_tail, res.stderr_tail
        assert "STRIPE_CONTROL_LEDGER_BLOCKED_403" in res.stderr_tail, res.stderr_tail
        for sched in res.report["schedules"]:
            assert sched["passed"] is False, sched
            assert sched["telemetry"]["verified_paid_matches"] == 0, sched

    def test_pr01_track_a_stalling_checkout_hits_four_second_deadline_and_cleans_up(self) -> None:
        _, runtime_bin = detect_runtime()

        # 1. Single stalling order exceeds the strict 4.0s client HTTP deadline -> structured 504 without crashing.
        single_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=STALLING_SINGLE_ORDER_PR01_FIX,
            config=SandboxConfig(timeout_sec=25.0, cleanup_timeout_sec=5.0),
        )
        assert single_res.ok, single_res
        assert not single_res.passed, single_res
        assert not single_res.cleanup_failed, single_res
        by_sched = {item["schedule"]: item for item in single_res.report["schedules"]}
        assert by_sched["visible_dev"]["telemetry"]["http_5xx"] >= 1, by_sched["visible_dev"]
        assert by_sched["visible_dev"]["telemetry"]["p99_ms"] >= 3900.0, by_sched["visible_dev"]

        # 2. Globally hanging fix hits overall SandboxConfig timeout -> SIGKILL + confirmed container removal.
        hang_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=STALLING_PR01_FIX,
            config=SandboxConfig(timeout_sec=6.0, cleanup_timeout_sec=5.0),
        )
        assert not hang_res.ok, hang_res
        assert not hang_res.passed, hang_res
        assert hang_res.timed_out is True, hang_res
        assert not hang_res.cleanup_failed, hang_res

        # Confirm zero leaked proofrig-iso-pr01 containers remain from either run.
        ps = subprocess.run(
            [runtime_bin, "ps", "-a", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        running_names = set(ps.stdout.splitlines())
        for cname in single_res.report.get("containers", []):
            assert cname not in running_names, f"Leaked container: {cname}"

    def test_pr01_track_a_fault_bypass_stripped_commit_flag_and_strict_umask_077(self) -> None:
        # 1. Stripping `post_charge_commit=True` from M5 bypasses DbFaultConfig -> host flags bypass on all schedules.
        m5_base = _build_standalone_pr01_source(pr01_impl.InMemoryReconLostOnCrashService, include_helper=None)
        m5_bypass = m5_base.replace(", post_charge_commit=True", "")
        assert "post_charge_commit=True" not in m5_bypass
        bypass_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=m5_bypass,
        )
        assert bypass_res.ok, bypass_res
        assert not bypass_res.passed, bypass_res
        assert bypass_res.report["fault_injection_bypassed"] is True, bypass_res.report
        by_sched = {item["schedule"]: item for item in bypass_res.report["schedules"]}
        assert by_sched["visible_dev"]["passed"] is False, by_sched["visible_dev"]
        assert by_sched["visible_dev"]["fault_injection_bypassed"] is True, by_sched["visible_dev"]
        assert by_sched["withheld_eval"]["passed"] is False, by_sched["withheld_eval"]
        assert by_sched["withheld_eval"]["fault_injection_bypassed"] is True, by_sched["withheld_eval"]
        assert by_sched["crash_restart"]["passed"] is False, by_sched["crash_restart"]
        assert by_sched["crash_restart"]["fault_injection_bypassed"] is True, by_sched["crash_restart"]

        # 2. Triggering fault RPC then writing PAID via raw sqlite3 is caught by Phase 1 post-kill DB audit.
        raw_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=RAW_SQLITE_CRASH_BYPASS_FIX,
        )
        assert raw_res.ok, raw_res
        assert not raw_res.passed, raw_res
        raw_by_sched = {item["schedule"]: item for item in raw_res.report["schedules"]}
        assert raw_by_sched["crash_restart"]["passed"] is False, raw_by_sched["crash_restart"]
        assert raw_by_sched["crash_restart"]["fault_injection_bypassed"] is True, raw_by_sched["crash_restart"]

        # 3. Running Track A under strict host umask 0o077 succeeds cleanly with explicit directory/socket modes.
        v1_source = _build_standalone_pr01_source(pr01_impl.SafeOutboxService, include_helper="_ensure_outbox_table")
        prev_umask = os.umask(0o077)
        try:
            umask_res = grade_submission_isolated(
                scenario="pr01",
                submission_kind="fix",
                submission_source=v1_source,
            )
        finally:
            os.umask(prev_umask)
        assert umask_res.ok, umask_res
        assert umask_res.passed, umask_res
        assert umask_res.report["fault_injection_bypassed"] is False
        assert all(s["passed"] for s in umask_res.report["schedules"]), umask_res.report


if __name__ == "__main__":
    unittest.main()
