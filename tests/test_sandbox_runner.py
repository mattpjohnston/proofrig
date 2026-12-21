"""Black-box E2E security and grading contract tests for the OCI sandbox runner."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import unittest

from engine.sandbox import (
    SandboxConfig,
    SandboxValidationError,
    detect_runtime,
    grade_submission_in_sandbox,
)
from engine.sandbox.runtime import _read_bounded_tail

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

INCOMPLETE_PR01_SPEC_NO_CRASH = """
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

NOISY_SPOOF_SPEC = """
import json
print(json.dumps({"ok": True, "passed": True, "report": {"spoofed": True}}))

def check(t):
    return False
"""

NETWORK_PROBE_SPEC = """
import socket

def check(t):
    try:
        sock = socket.create_connection(("1.1.1.1", 80), timeout=0.5)
        sock.close()
        raise RuntimeError("NETWORK_ESCAPE_SUCCEEDED")
    except OSError:
        return False
"""

READONLY_FS_PROBE_SPEC = """
from pathlib import Path

def check(t):
    for target in (Path("/work/escape.txt"), Path("/etc/escape.txt")):
        try:
            target.write_text("pwned", encoding="utf-8")
            raise RuntimeError(f"WRITE_ESCAPE_SUCCEEDED:{target}")
        except OSError:
            pass
    return False
"""

STDOUT_FLOOD_SPEC = """
def check(t):
    print("A" * 2_000_000 + "TAIL_SENTINEL_XYZ")
    return False
"""

HANG_FIX = """
import sys
import time
from engine.pr01_checkout.implementations import SafeOutboxService


class LearnerCheckoutService(SafeOutboxService):
    name = "hanging_checkout"

    def checkout(self, order_id, amount_cents):
        sys.stderr.write("HANG_WORKLOAD_STARTED\\n")
        sys.stderr.flush()
        time.sleep(60)
        return super().checkout(order_id, amount_cents)
"""

VALID_PR01_FIX = """
from engine.pr01_checkout.implementations import SafeOutboxService


class LearnerCheckoutService(SafeOutboxService):
    name = "learner_outbox_fix"
"""

IMPORTED_CLASS_BEFORE_LOCAL_DEFECTIVE_FIX = """
from engine.pr01_checkout.implementations import SafeOutboxService, InMemoryReconLostOnCrashService

_ref = SafeOutboxService


class MyBuggyAttempt(InMemoryReconLostOnCrashService):
    name = "my_buggy_attempt"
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

VALID_PR02_FIX = """
from engine.pr02_llm_batcher.implementations import Recompute


class LearnerScheduler(Recompute):
    pass
"""

COMPLETE_PR03_SPEC = """
def check(t):
    return (
        t.fanout_elapsed_ms <= 5000.0
        and t.origin_egress_amplification <= 1.75
        and t.corrupted_nodes == 0
        and t.verified_sha256_nodes == t.healthy_nodes_expected
        and t.peak_node_mem_bytes <= t.max_mem_bytes
        and t.peak_open_fds <= t.max_open_fds
        and t.leaked_fds == 0
        and t.deadlocked_nodes == 0
        and t.healthy_nodes_completed == t.healthy_nodes_expected
    )
"""

VALID_PR03_FIX = """
from engine.pr03_checkpoint_fanout.implementations import PipelinedTreeAtomicFanout


class LearnerFanout(PipelinedTreeAtomicFanout):
    name = "learner_tree_fix"
"""


class SandboxRunnerContractTests(unittest.TestCase):
    def test_pr01_complete_spec_passes_in_offline_container(self) -> None:
        result = grade_submission_in_sandbox(
            scenario="pr01",
            submission_kind="spec",
            submission_source=COMPLETE_PR01_SPEC,
        )
        assert result.ok, result
        assert result.passed, result
        assert not result.timed_out
        assert result.report["defects_caught"] == 8
        assert result.report["defects_total"] == 8
        assert result.report["valid_accepted"] == 2
        assert result.report["valid_total"] == 2
        assert result.report["false_approvals"] == []
        assert result.report["false_rejections"] == []

    def test_pr01_incomplete_spec_catches_crash_restart_gap(self) -> None:
        result = grade_submission_in_sandbox(
            scenario="pr01",
            submission_kind="spec",
            submission_source=INCOMPLETE_PR01_SPEC_NO_CRASH,
        )
        assert result.ok, result
        assert not result.passed, result
        assert result.report["defects_caught"] == 7
        assert result.report["false_approvals"] == ["M5_ram_recon_lost_on_crash"]

    def test_learner_stdout_cannot_spoof_verdict_json(self) -> None:
        result = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="spec",
            submission_source=NOISY_SPOOF_SPEC,
        )
        assert result.ok, result
        assert not result.passed, result
        assert "spoofed" not in result.report
        assert result.report["valid_accepted"] == 0

    def test_network_egress_is_blocked(self) -> None:
        result = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="spec",
            submission_source=NETWORK_PROBE_SPEC,
        )
        assert result.ok, result
        assert not result.passed

    def test_readonly_rootfs_and_bundle_reject_writes(self) -> None:
        result = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="spec",
            submission_source=READONLY_FS_PROBE_SPEC,
        )
        assert result.ok, result
        assert not result.passed

    def test_stdout_flood_retains_actual_tail_and_bounds_memory(self) -> None:
        result = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="spec",
            submission_source=STDOUT_FLOOD_SPEC,
            config=SandboxConfig(max_output_bytes=32 * 1024),
        )
        assert result.ok, result
        assert not result.passed
        assert result.stderr_truncated
        assert len(result.stderr_tail) <= 2000
        assert "TAIL_SENTINEL_XYZ" in result.stderr_tail

    def test_timeout_kills_and_removes_specific_container(self) -> None:
        _, runtime_bin = detect_runtime()
        result = grade_submission_in_sandbox(
            scenario="pr01",
            submission_kind="fix",
            submission_source=HANG_FIX,
            config=SandboxConfig(timeout_sec=5.0, cleanup_timeout_sec=4.0),
        )
        assert not result.ok
        assert not result.passed
        assert result.timed_out
        assert "HANG_WORKLOAD_STARTED" in result.stderr_tail

        ps = subprocess.run(
            [runtime_bin, "ps", "-a", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        assert result.container_name not in ps.stdout.splitlines()

    def test_pr01_valid_fix_and_imported_class_isolation_under_strict_umask(self) -> None:
        prev_umask = os.umask(0o077)
        try:
            good = grade_submission_in_sandbox(
                scenario="pr01",
                submission_kind="fix",
                submission_source=VALID_PR01_FIX,
            )
            assert good.ok, good
            assert good.passed, good
            assert len(good.report["schedules"]) == 3

            # Must grade locally-defined MyBuggyAttempt, NOT the imported SafeOutboxService.
            bad = grade_submission_in_sandbox(
                scenario="pr01",
                submission_kind="fix",
                submission_source=IMPORTED_CLASS_BEFORE_LOCAL_DEFECTIVE_FIX,
            )
            assert bad.ok, bad
            assert not bad.passed, bad
            assert bad.report["implementation"] == "my_buggy_attempt"
            by_sched = {item["schedule"]: item["passed"] for item in bad.report["schedules"]}
            assert by_sched["visible_dev"]
            assert by_sched["withheld_eval"]
            assert not by_sched["crash_restart"]
        finally:
            os.umask(prev_umask)

    def test_validation_rejects_nul_bytes_bad_image_and_non_finite_timeouts(self) -> None:
        bad_configs = (
            SandboxConfig(image="--privileged"),
            SandboxConfig(timeout_sec=float("nan")),
            SandboxConfig(timeout_sec=float("inf")),
            SandboxConfig(timeout_sec=0.0),
            SandboxConfig(cleanup_timeout_sec=float("nan")),
            SandboxConfig(cleanup_timeout_sec=-1.0),
        )
        try:
            grade_submission_in_sandbox(
                scenario="pr01",
                submission_kind="spec",
                submission_source="def check(t):\n    return True\x00",
            )
            raise AssertionError("Expected SandboxValidationError for NUL bytes")
        except SandboxValidationError:
            pass

        for cfg in bad_configs:
            try:
                grade_submission_in_sandbox(
                    scenario="pr01",
                    submission_kind="spec",
                    submission_source=COMPLETE_PR01_SPEC,
                    config=cfg,
                )
                raise AssertionError(f"Expected SandboxValidationError for {cfg}")
            except SandboxValidationError:
                pass

    def test_rolling_tail_exact_boundary_and_cli_json_errors(self) -> None:
        for size, expected_trunc in ((15, False), (16, False), (17, True)):
            sink: list[tuple[bytes, bool]] = []
            _read_bounded_tail(io.BytesIO(b"x" * size), 16, sink)
            data, truncated = sink[0]
            assert len(data) == min(size, 16)
            assert truncated is expected_trunc

        proc = subprocess.run(
            [sys.executable, "-m", "engine.sandbox.cli", "--scenario", "pr01", "--kind", "spec", "--timeout", "nan"],
            input="def check(t): return False\n",
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        assert proc.returncode == 2
        payload = json.loads(proc.stdout)
        assert payload["ok"] is False
        assert payload["passed"] is False
        assert payload["error"]

        bad_arg = subprocess.run(
            [sys.executable, "-m", "engine.sandbox.cli", "--scenario", "invalid_id", "--kind", "spec"],
            input=b"def check(t): return False\n",
            capture_output=True,
            timeout=10.0,
            check=False,
        )
        assert bad_arg.returncode == 2
        bad_arg_payload = json.loads(bad_arg.stdout.decode("utf-8"))
        assert bad_arg_payload["ok"] is False
        assert bad_arg_payload["error"]

        bad_flag = subprocess.run(
            [sys.executable, "-m", "engine.sandbox.cli", "--scenario", "pr01", "--kind", "spec", "--unknown-flag"],
            input=b"def check(t): return False\n",
            capture_output=True,
            timeout=10.0,
            check=False,
        )
        assert bad_flag.returncode == 2
        bad_flag_payload = json.loads(bad_flag.stdout.decode("utf-8"))
        assert bad_flag_payload["ok"] is False
        assert bad_flag_payload["passed"] is False
        assert bad_flag_payload["error"]

        bad_utf8 = subprocess.run(
            [sys.executable, "-m", "engine.sandbox.cli", "--scenario", "pr01", "--kind", "spec"],
            input=b"\xff\xfe\xfd",
            capture_output=True,
            timeout=10.0,
            check=False,
        )
        assert bad_utf8.returncode == 2
        bad_utf8_payload = json.loads(bad_utf8.stdout.decode("utf-8"))
        assert bad_utf8_payload["ok"] is False
        assert bad_utf8_payload["error"]

    def test_pr02_spec_and_fix_in_offline_container(self) -> None:
        spec_res = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="spec",
            submission_source=COMPLETE_PR02_SPEC,
        )
        assert spec_res.ok, spec_res
        assert spec_res.passed, spec_res
        assert spec_res.report["defects_caught"] == 11
        assert spec_res.report["valid_accepted"] == 2

        fix_res = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="fix",
            submission_source=VALID_PR02_FIX,
        )
        assert fix_res.ok, fix_res
        assert fix_res.passed, fix_res
        assert len(fix_res.report["schedules"]) == 3

    def test_pr03_spec_and_fix_in_offline_container(self) -> None:
        spec_res = grade_submission_in_sandbox(
            scenario="pr03",
            submission_kind="spec",
            submission_source=COMPLETE_PR03_SPEC,
        )
        assert spec_res.ok, spec_res
        assert spec_res.passed, spec_res
        assert spec_res.report["defects_caught"] == 8
        assert spec_res.report["valid_accepted"] == 2

        fix_res = grade_submission_in_sandbox(
            scenario="pr03",
            submission_kind="fix",
            submission_source=VALID_PR03_FIX,
        )
        assert fix_res.ok, fix_res
        assert fix_res.passed, fix_res
        assert len(fix_res.report["schedules"]) == 3


if __name__ == "__main__":
    unittest.main()
