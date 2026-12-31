"""Black-box E2E security and grading contract tests for the OCI sandbox runner."""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from unittest import mock

import scripts.run_sandbox_tests as runner_mod
from engine.pr01_checkout import grader as pr01_grader
from engine.pr01_checkout.db import BoundedSqlitePool
from engine.pr01_checkout.implementations import (
    ReconOnlyNoIdempService,
    SafeOutboxService,
)
from engine.pr01_checkout.stripe_mock import StripeMockServer
from engine.pr02_llm_batcher import implementations as pr02_impl
from engine.pr03_checkpoint_fanout import grader as pr03_grader
from engine.pr03_checkpoint_fanout import implementations as pr03_impl
from engine.sandbox import (
    DEFAULT_IMAGE,
    SANDBOX_RUN_LABEL_KEY,
    SandboxConfig,
    SandboxGradeResult,
    SandboxValidationError,
    cleanup_labeled_containers,
    detect_runtime,
    grade_submission_in_sandbox,
)
from engine.sandbox import cli as sandbox_cli
from engine.sandbox import runtime as sandbox_runtime
from engine.sandbox.runtime import _read_bounded_tail, _validate_run_id, resolve_effective_image
from scripts.run_sandbox_tests import (
    ALL_TEST_MODULES,
    CONTAINER_CONTRACT_TARGETS,
    FAST_CONTRACT_TARGETS,
    discover_test_ids,
)
from tests.test_isolated_verifier import _build_standalone_pr02_source, _build_standalone_pr03_source
from tests.test_oap_scorer import PR01_DURABLE_OUTBOX_CHECKOUT, PR01_RAM_ONLY_CHECKOUT

_SUBMISSION_ID_RE = re.compile(r"^sub-[0-9a-f]{16}$")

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
from service_base import CheckoutService


class LearnerCheckoutService(CheckoutService):
    name = "hanging_checkout"

    def checkout(self, order_id, amount_cents):
        _ = (order_id, amount_cents)
        sys.stderr.write("HANG_WORKLOAD_STARTED\\n")
        sys.stderr.flush()
        time.sleep(60)
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": "ch_late"}

    def flush_background(self):
        time.sleep(60)
"""

VALID_PR01_FIX = PR01_DURABLE_OUTBOX_CHECKOUT.replace('name = "checkout_app"', 'name = "learner_outbox_fix"')

IMPORTED_CLASS_BEFORE_LOCAL_DEFECTIVE_FIX = PR01_RAM_ONLY_CHECKOUT.replace(
    'name = "checkout_app"',
    'name = "my_buggy_attempt"',
).replace(
    "class CheckoutApp(CheckoutService):",
    "_ref = CheckoutService\n\n\nclass MyBuggyAttempt(CheckoutService):",
)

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

VALID_PR02_FIX = _build_standalone_pr02_source(pr02_impl.Recompute)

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

VALID_PR03_FIX = _build_standalone_pr03_source(pr03_impl.PipelinedTreeAtomicFanout)


class SandboxValidationAndCliTests(unittest.TestCase):
    """Fast pure-Python validation, stream-tail, and CLI JSON error contract tests."""

    def test_validation_rejects_nul_bytes_bad_image_and_non_finite_timeouts(self) -> None:
        bad_configs = (
            SandboxConfig(image="--privileged"),
            SandboxConfig(timeout_sec=float("nan")),
            SandboxConfig(timeout_sec=float("inf")),
            SandboxConfig(timeout_sec=0.0),
            SandboxConfig(cleanup_timeout_sec=float("nan")),
            SandboxConfig(cleanup_timeout_sec=-1.0),
        )
        # Clear inherited sandbox env overrides so each bad SandboxConfig is validated directly.
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("PROOFRIG_SANDBOX_IMAGE", None)
            os.environ.pop("PROOFRIG_SANDBOX_RUN_ID", None)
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

        cli_cases: tuple[tuple[list[str], bytes], ...] = (
            (["--scenario", "pr01", "--kind", "spec", "--timeout", "nan"], b"def check(t): return False\n"),
            (["--scenario", "invalid_id", "--kind", "spec"], b"def check(t): return False\n"),
            (["--scenario", "pr01", "--kind", "spec", "--unknown-flag"], b"def check(t): return False\n"),
            (["--scenario", "pr01", "--kind", "spec"], b"\xff\xfe\xfd"),
        )

        def _run_cli_case(case: tuple[list[str], bytes]) -> subprocess.CompletedProcess[bytes]:
            args, stdin_bytes = case
            return subprocess.run(
                [sys.executable, "-m", "engine.sandbox.cli", *args],
                input=stdin_bytes,
                capture_output=True,
                timeout=10.0,
                check=False,
            )

        with ThreadPoolExecutor(max_workers=len(cli_cases)) as pool:
            procs = list(pool.map(_run_cli_case, cli_cases))

        for proc in procs:
            assert proc.returncode == 2
            payload = json.loads(proc.stdout.decode("utf-8"))
            assert payload["ok"] is False
            assert payload["passed"] is False
            assert payload["error"]

        # Verify engine.sandbox.cli explicit --image overrides PROOFRIG_SANDBOX_IMAGE and defaults to out-of-container.
        seen_cfgs: list[SandboxConfig] = []
        seen_modes: list[str] = []

        def _fake_sandbox_grade(**kwargs: Any) -> SandboxGradeResult:
            cfg = kwargs["config"]
            seen_cfgs.append(cfg)
            seen_modes.append(str(kwargs.get("isolation_mode", "")))
            return SandboxGradeResult(
                scenario="pr01",
                submission_kind="spec",
                runtime="podman",
                image=resolve_effective_image(cfg),
                container_name="proofrig-iso-spec-0123456789abcdef",
                ok=True,
                passed=True,
                timed_out=False,
                exit_code=0,
                wall_time_ms=1.0,
                submission_id="sub-0123456789abcdef",
            )

        with (
            mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_IMAGE": "localhost/env-override:1"}, clear=False),
            mock.patch.object(sandbox_cli, "grade_submission_in_sandbox", side_effect=_fake_sandbox_grade),
            mock.patch.object(sandbox_cli.sys, "stdin", io.TextIOWrapper(io.BytesIO(b"def check(t): return True\n"))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            rc1 = sandbox_cli.main(["--scenario", "pr01", "--kind", "spec", "--image", "localhost/flag-image:2"])
            assert rc1 == 0
            assert seen_cfgs[0].allow_env_image_override is False
            assert resolve_effective_image(seen_cfgs[0]) == "localhost/flag-image:2"
            assert seen_modes[0] == "out-of-container"

        with (
            mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_IMAGE": "localhost/env-override:1"}, clear=False),
            mock.patch.object(sandbox_cli, "grade_submission_in_sandbox", side_effect=_fake_sandbox_grade),
            mock.patch.object(sandbox_cli.sys, "stdin", io.TextIOWrapper(io.BytesIO(b"def check(t): return True\n"))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            rc2 = sandbox_cli.main(["--scenario", "pr01", "--kind", "spec", "--isolation-mode", "in-container"])
            assert rc2 == 0
            assert seen_cfgs[1].allow_env_image_override is True
            assert resolve_effective_image(seen_cfgs[1]) == "localhost/env-override:1"
            assert seen_modes[1] == "in-container"

    def test_sandbox_cli_exit3_runner_fault_vs_usage_error(self) -> None:
        out_exc = io.StringIO()
        with (
            mock.patch.object(
                sandbox_cli,
                "grade_submission_in_sandbox",
                side_effect=sandbox_cli.SandboxError("podman crashed"),
            ),
            mock.patch.object(sandbox_cli.sys, "stdin", io.TextIOWrapper(io.BytesIO(b"def check(t): return True\n"))),
            contextlib.redirect_stdout(out_exc),
        ):
            rc_err = sandbox_cli.main(["--scenario", "pr01", "--kind", "spec"])
        assert rc_err == 3
        err_payload = json.loads(out_exc.getvalue())
        assert err_payload["verdict"] == "UNDETERMINED"
        assert err_payload["runner_fault"] is True

        for fault_fields in (
            {"image_missing": True, "exit_code": 125},
            {"cleanup_failed": True, "exit_code": 0},
            {"protocol_error": True, "exit_code": 0},
        ):
            fake_fault = SandboxGradeResult(
                scenario="pr01",
                submission_kind="spec",
                runtime="podman",
                image=DEFAULT_IMAGE,
                container_name="proofrig-iso-spec-0123456789abcdef",
                ok=False,
                passed=False,
                timed_out=False,
                exit_code=int(fault_fields["exit_code"]),
                wall_time_ms=1.0,
                error="runner fault",
                image_missing=bool(fault_fields.get("image_missing", False)),
                cleanup_failed=bool(fault_fields.get("cleanup_failed", False)),
                protocol_error=bool(fault_fields.get("protocol_error", False)),
                submission_id="sub-0123456789abcdef",
            )
            out_fault = io.StringIO()
            with (
                mock.patch.object(sandbox_cli, "grade_submission_in_sandbox", return_value=fake_fault),
                mock.patch.object(
                    sandbox_cli.sys, "stdin", io.TextIOWrapper(io.BytesIO(b"def check(t): return True\n"))
                ),
                contextlib.redirect_stdout(out_fault),
            ):
                rc_fault = sandbox_cli.main(["--scenario", "pr01", "--kind", "spec"])
            assert rc_fault == 3, (fault_fields, rc_fault)

        fake_syntax = SandboxGradeResult(
            scenario="pr01",
            submission_kind="spec",
            runtime="podman",
            image=DEFAULT_IMAGE,
            container_name="proofrig-iso-spec-0123456789abcdef",
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=1,
            wall_time_ms=1.0,
            error="SyntaxError: invalid syntax",
            submission_id="sub-0123456789abcdef",
        )
        with (
            mock.patch.object(sandbox_cli, "grade_submission_in_sandbox", return_value=fake_syntax),
            mock.patch.object(sandbox_cli.sys, "stdin", io.TextIOWrapper(io.BytesIO(b"def check(t:\n"))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            assert sandbox_cli.main(["--scenario", "pr01", "--kind", "spec"]) == 2

    def test_force_remove_container_passes_time_zero_for_podman_only(self) -> None:
        seen_cmds: list[list[str]] = []

        def _fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            seen_cmds.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with mock.patch.object(sandbox_runtime.subprocess, "run", side_effect=_fake_run):
            assert sandbox_runtime._force_remove_container("/usr/bin/podman", "c-pod", 15.0) is True
            assert sandbox_runtime._force_remove_container("/usr/bin/docker", "c-doc", 15.0) is True

        assert seen_cmds == [
            ["/usr/bin/podman", "rm", "-f", "--time", "0", "c-pod"],
            ["/usr/bin/docker", "rm", "-f", "c-doc"],
        ]

    def test_pr01_and_pr03_invariants_match_complete_spec(self) -> None:
        # Verify PR-01 and PR-03 invariants() maps stay strictly consistent with spec_complete_*.
        pr01_pass_t = pr01_grader.ObservableTelemetry(
            schedule_name="visible_dev",
            is_crash_restart=False,
            total_orders=24,
            p99_ms=120.0,
            elapsed_ms=300.0,
            pool_max_in_use=4,
            pool_timeouts=0,
            http_5xx=0,
            stripe_charge_count=24,
            duplicate_charges=0,
            orphaned_paid_charges=0,
            verified_paid_matches=24,
        )
        pr01_pass_invs = pr01_grader.invariants(pr01_pass_t)
        assert all(pr01_pass_invs.values()) is True
        assert pr01_grader.spec_complete_durable(pr01_pass_t) is True

        pr01_fail_t = pr01_grader.ObservableTelemetry(
            schedule_name="visible_dev",
            is_crash_restart=False,
            total_orders=24,
            p99_ms=900.0,
            elapsed_ms=1100.0,
            pool_max_in_use=8,
            pool_timeouts=2,
            http_5xx=1,
            stripe_charge_count=25,
            duplicate_charges=1,
            orphaned_paid_charges=1,
            verified_paid_matches=22,
        )
        pr01_fail_invs = pr01_grader.invariants(pr01_fail_t)
        assert not any(pr01_fail_invs.values())
        assert pr01_grader.spec_complete_durable(pr01_fail_t) is False

        pr03_pass_t = pr03_grader.ObservableTelemetry(
            schedule_name="visible_dev",
            is_crash_restart=False,
            total_nodes=8,
            healthy_nodes_expected=8,
            healthy_nodes_completed=8,
            fanout_elapsed_ms=1800.0,
            origin_bytes_sent=524_288,
            checkpoint_bytes=524_288,
            origin_egress_amplification=1.0,
            peak_node_mem_bytes=65_536,
            max_mem_bytes=131_072,
            peak_open_fds=3,
            max_open_fds=6,
            leaked_fds=0,
            corrupted_nodes=0,
            verified_sha256_nodes=8,
            deadlocked_nodes=0,
            trace_span_count=128,
        )
        pr03_pass_invs = pr03_grader.invariants(pr03_pass_t)
        assert all(pr03_pass_invs.values()) is True
        assert pr03_grader.spec_complete_fanout(pr03_pass_t) is True

        pr03_fail_t = pr03_grader.ObservableTelemetry(
            schedule_name="visible_dev",
            is_crash_restart=False,
            total_nodes=8,
            healthy_nodes_expected=8,
            healthy_nodes_completed=6,
            fanout_elapsed_ms=6500.0,
            origin_bytes_sent=4_194_304,
            checkpoint_bytes=524_288,
            origin_egress_amplification=8.0,
            peak_node_mem_bytes=524_288,
            max_mem_bytes=131_072,
            peak_open_fds=8,
            max_open_fds=6,
            leaked_fds=2,
            corrupted_nodes=1,
            verified_sha256_nodes=5,
            deadlocked_nodes=2,
            trace_span_count=48,
        )
        pr03_fail_invs = pr03_grader.invariants(pr03_fail_t)
        assert not any(pr03_fail_invs.values())
        assert pr03_grader.spec_complete_fanout(pr03_fail_t) is False
        assert DEFAULT_IMAGE.startswith("docker.io/")

    def test_ci_lane_partition_covers_every_test_exactly_once(self) -> None:
        all_ids = set(discover_test_ids(ALL_TEST_MODULES))
        fast_ids = set(discover_test_ids(FAST_CONTRACT_TARGETS))
        container_ids = set(discover_test_ids(CONTAINER_CONTRACT_TARGETS))

        assert fast_ids
        assert container_ids
        assert fast_ids.isdisjoint(container_ids), f"Overlap: {fast_ids & container_ids}"
        assert fast_ids | container_ids == all_ids, f"Symmetric diff: {(fast_ids | container_ids) ^ all_ids}"

    def test_sandbox_runner_cli_rejects_bad_timeout_workers_and_discovery_errors(self) -> None:
        runner = Path(__file__).resolve().parent.parent / "scripts" / "run_sandbox_tests.py"
        for bad_run_id in ("--privileged", "has space", "a" * 65):
            try:
                _validate_run_id(bad_run_id)
                raise AssertionError(f"Expected SandboxValidationError for run_id={bad_run_id!r}")
            except SandboxValidationError:
                pass

        for args, env_patch in (
            (["--timeout", "nan"], {}),
            (["--timeout", "0"], {}),
            (["--timeout", "-5"], {}),
            (["--workers", "0"], {}),
            ([], {"PROOFRIG_SANDBOX_WORKERS": "not-an-int"}),
            (["tests.definitely_missing_module_xyz"], {}),
        ):
            env = dict(os.environ, **env_patch)
            proc = subprocess.run(
                [sys.executable, str(runner), *args],
                env=env,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert proc.returncode == 2, (args, env_patch, proc.returncode, proc.stderr)
            assert "ERROR:" in proc.stderr, (args, proc.stderr)
            assert "_FailedTest" not in proc.stderr

    def test_sandbox_runner_cancellation_stops_queued_tests(self) -> None:
        runner = Path(__file__).resolve().parent.parent / "scripts" / "run_sandbox_tests.py"
        with tempfile.TemporaryDirectory(prefix="proofrig-cancel-") as tmp:
            tmp_path = Path(tmp)
            started_marker = tmp_path / "first_started"
            second_marker = tmp_path / "second_started"
            child_pid_file = tmp_path / "grandchild_pid"
            stage_path_file = tmp_path / "stage_dir_path"
            mod_file = tmp_path / "cancel_probe_suite.py"
            # Grandchild ignores SIGTERM so cancellation must escalate to SIGKILL across the
            # whole process group even after the test leader exits, and must reclaim child TMPDIR.
            child_script = (
                "import os, pathlib, signal, time\n"
                "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                f"pathlib.Path({str(child_pid_file)!r}).write_text(str(os.getpid()), encoding='utf-8')\n"
                f"pathlib.Path({str(started_marker)!r}).write_text('1', encoding='utf-8')\n"
                "time.sleep(60)\n"
            )
            mod_file.write_text(
                "import subprocess, sys, tempfile, unittest\n"
                "from pathlib import Path\n"
                "class CancelProbeTests(unittest.TestCase):\n"
                "    def test_01_blocks_with_sigterm_ignoring_grandchild(self):\n"
                "        stage = Path(tempfile.mkdtemp(prefix='proofrig-stage-probe-'))\n"
                "        (stage / 'payload.py').write_text('x = 1\\n', encoding='utf-8')\n"
                f"        Path({str(stage_path_file)!r}).write_text(str(stage), encoding='utf-8')\n"
                f"        child = subprocess.Popen([sys.executable, '-c', {child_script!r}])\n"
                "        child.wait()\n"
                "    def test_02_must_not_run(self):\n"
                f"        Path({str(second_marker)!r}).write_text('1', encoding='utf-8')\n",
                encoding="utf-8",
            )
            env = dict(os.environ)
            env["PYTHONPATH"] = f"{tmp}{os.pathsep}{env.get('PYTHONPATH', '')}".rstrip(os.pathsep)
            # Isolate this synthetic Python-only cancellation test from host OCI daemon probes.
            env["PATH"] = ""
            env.pop("PROOFRIG_CONTAINER_RUNTIME", None)
            proc = subprocess.Popen(
                [sys.executable, str(runner), "--workers", "1", "--timeout", "60", "cancel_probe_suite"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                deadline = time.monotonic() + 10.0
                while not started_marker.exists() and time.monotonic() < deadline:
                    time.sleep(0.05)
                assert started_marker.exists(), "First probe test did not start in time."
                t_cancel = time.monotonic()
                proc.send_signal(signal.SIGTERM)
                proc.communicate(timeout=10.0)
                cancel_elapsed = time.monotonic() - t_cancel
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate(timeout=5.0)

            assert proc.returncode == 128 + signal.SIGTERM, proc.returncode
            assert cancel_elapsed < 8.0, f"Cancellation took {cancel_elapsed:.2f}s; likely waited on timeout."
            assert not second_marker.exists(), "Queued second test must not launch after SIGTERM."
            grandchild_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
            try:
                os.kill(grandchild_pid, 0)
                raise AssertionError(f"SIGTERM-ignoring grandchild {grandchild_pid} survived runner SIGTERM.")
            except ProcessLookupError:
                pass
            stage_dir = Path(stage_path_file.read_text(encoding="utf-8").strip())
            assert not stage_dir.exists(), f"Staged temp dir {stage_dir} leaked after runner SIGTERM."

    def test_sandbox_runner_only_cleans_dirty_runs_and_reports_unconfirmed_cleanup(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-dirty-") as tmp:
            tmp_path = Path(tmp)
            failed_stage_file = tmp_path / "failed_stage_path"
            third_started = tmp_path / "third_started"
            mod_file = tmp_path / "dirty_probe_suite.py"
            mod_file.write_text(
                "import tempfile, time, unittest\n"
                "from pathlib import Path\n"
                "class DirtyProbeTests(unittest.TestCase):\n"
                "    def test_01_passes_cleanly(self):\n"
                "        self.assertTrue(True)\n"
                "    def test_02_fails_assertion(self):\n"
                "        stage = Path(tempfile.mkdtemp(prefix='proofrig-stage-fail-'))\n"
                f"        Path({str(failed_stage_file)!r}).write_text(str(stage), encoding='utf-8')\n"
                "        self.fail('simulated container cleanup failure')\n"
                "    def test_03_times_out(self):\n"
                f"        Path({str(third_started)!r}).write_text('1', encoding='utf-8')\n"
                "        time.sleep(30)\n",
                encoding="utf-8",
            )
            cleaned_calls: list[str] = []
            stage_existed_during_cleanup: list[bool] = []

            def _failing_cleanup(run_id: str, *_args: object, **_kwargs: object) -> bool:
                cleaned_calls.append(run_id)
                if failed_stage_file.is_file():
                    stage_existed_during_cleanup.append(Path(failed_stage_file.read_text(encoding="utf-8")).exists())
                return False

            prev_pythonpath = os.environ.get("PYTHONPATH")
            os.environ["PYTHONPATH"] = f"{tmp}{os.pathsep}{prev_pythonpath or ''}".rstrip(os.pathsep)
            sys.path.insert(0, tmp)
            out_buf = io.StringIO()
            err_buf = io.StringIO()
            try:
                with (
                    mock.patch.object(runner_mod, "_resolve_pinned_runtime", return_value=None),
                    mock.patch.object(runner_mod, "cleanup_labeled_containers", side_effect=_failing_cleanup),
                    contextlib.redirect_stdout(out_buf),
                    contextlib.redirect_stderr(err_buf),
                ):
                    rc = runner_mod.main(["--workers", "1", "--timeout", "0.6", "dirty_probe_suite"])
            finally:
                sys.path.remove(tmp)
                sys.modules.pop("dirty_probe_suite", None)
                if prev_pythonpath is None:
                    os.environ.pop("PYTHONPATH", None)
                else:
                    os.environ["PYTHONPATH"] = prev_pythonpath

            assert rc == 1, (rc, err_buf.getvalue())
            assert third_started.exists()
            # Both the failed test and timed-out test must be cleaned (not the cleanly-passed first test).
            assert len(cleaned_calls) == 2, cleaned_calls
            assert len(set(cleaned_calls)) == 2, cleaned_calls
            # Failed test's staging dir must still exist while cleanup runs, and be gone afterward.
            assert any(stage_existed_during_cleanup), stage_existed_during_cleanup
            assert not Path(failed_stage_file.read_text(encoding="utf-8")).exists()
            assert "Failed to confirm OCI container cleanup" in err_buf.getvalue(), err_buf.getvalue()

    def test_cleanup_labeled_containers_strict_budget_runtime_isolation_and_relist(self) -> None:
        # 1. Mixed batched rm failure ("no such container" + surviving container) must return False.
        mixed_calls = [
            subprocess.CompletedProcess(["podman", "ps"], 0, stdout="cid-gone\ncid-stuck\n", stderr=""),
            subprocess.CompletedProcess(["podman", "rm"], 1, stdout="", stderr="Error: no such container: cid-gone"),
            subprocess.CompletedProcess(["podman", "ps"], 0, stdout="cid-stuck\n", stderr=""),
        ]
        with (
            mock.patch.object(sandbox_runtime.shutil, "which", side_effect=lambda name: f"/usr/bin/{name}"),
            mock.patch.object(sandbox_runtime.subprocess, "run", side_effect=mixed_calls) as run_mock,
        ):
            assert cleanup_labeled_containers("run-mixed-1", runtime_choice="podman", timeout_sec=1.0) is False
            assert run_mock.call_count == 3

        # 2. Auto mode must attempt every installed runtime (never short-circuiting Docker after
        # Podman fails) and must not treat an empty Docker listing as success when Podman fails.
        queried_bins: list[str] = []

        def _podman_fails_docker_empty(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            queried_bins.append(cmd[0])
            if cmd[0].endswith("/podman"):
                return subprocess.CompletedProcess(cmd, 125, stdout="", stderr="podman unavailable")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with (
            mock.patch.object(sandbox_runtime.shutil, "which", side_effect=lambda name: f"/usr/bin/{name}"),
            mock.patch.object(sandbox_runtime.subprocess, "run", side_effect=_podman_fails_docker_empty),
        ):
            assert cleanup_labeled_containers("run-fallback-1", runtime_choice="auto", timeout_sec=0.5) is False
            assert queried_bins == ["/usr/bin/podman", "/usr/bin/docker"], queried_bins

        # 3. Tight budget must pass bounded timeout directly to ps/rm without readiness probes.
        observed_timeouts: list[float] = []

        def _capture_timeout(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            timeout_val = kwargs["timeout"]
            assert isinstance(timeout_val, int | float), timeout_val
            observed_timeouts.append(float(timeout_val))
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with (
            mock.patch.object(sandbox_runtime.shutil, "which", side_effect=lambda name: f"/usr/bin/{name}"),
            mock.patch.object(sandbox_runtime.subprocess, "run", side_effect=_capture_timeout),
        ):
            assert cleanup_labeled_containers("run-budget-1", runtime_choice="podman", timeout_sec=0.25) is True
            assert len(observed_timeouts) == 1
            assert 0.0 < observed_timeouts[0] <= 0.25, observed_timeouts

    @staticmethod
    def _assert_202_reconciling_on_exhaustion(
        service_cls: type[ReconOnlyNoIdempService] | type[SafeOutboxService],
    ) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-exhaust-") as tmp:
            stripe = StripeMockServer()
            pool = BoundedSqlitePool(str(Path(tmp) / "checkout.sqlite3"), max_size=1, acquire_timeout_sec=0.05)
            svc = service_cls(pool, stripe.base_url, stripe_timeout_sec=0.5)
            # Pause any background reconciler so it cannot race on the 1-connection pool before get_order().
            svc.close()
            orig_mark_paid = svc._mark_paid
            hold_ready = threading.Event()
            release_hold = threading.Event()

            def _hold_connection() -> None:
                with pool.connection():
                    hold_ready.set()
                    release_hold.wait(timeout=5.0)

            def _exhausted_mark_paid(order_id: str, charge_id: str) -> bool:
                holder = threading.Thread(target=_hold_connection, daemon=True)
                holder.start()
                assert hold_ready.wait(timeout=2.0)
                try:
                    return orig_mark_paid(order_id, charge_id)
                finally:
                    release_hold.set()
                    holder.join(timeout=2.0)

            svc._mark_paid = _exhausted_mark_paid  # type: ignore[method-assign]
            try:
                status, body = svc.checkout("ord-exhaust", 4999)
                assert status == 202, (service_cls.name, status, body)
                assert body["status"] == "RECONCILING", (service_cls.name, body)
                assert pool.stats()["pool_timeouts"] >= 1, service_cls.name
                row = svc.get_order("ord-exhaust")
                assert row is not None, service_cls.name
                assert row["status"] == "PENDING", (service_cls.name, row)
            finally:
                svc.close()
                pool.close()
                stripe.close()

    def test_pr01_m4_and_v1_return_202_reconciling_on_post_charge_pool_exhaustion(self) -> None:
        self._assert_202_reconciling_on_exhaustion(ReconOnlyNoIdempService)
        self._assert_202_reconciling_on_exhaustion(SafeOutboxService)

    def test_missing_image_message_omits_pull_for_localhost_and_inspect_redacts_stderr(self) -> None:
        # 1. localhost/ images must never suggest `podman pull` or `docker pull`.
        for runtime_name in ("podman", "docker", None):
            local_grader_msg = sandbox_runtime._missing_image_message(
                "localhost/proofrig-grader:latest", runtime_name=runtime_name
            )
            assert "--pull=never" in local_grader_msg
            assert "localhost/proofrig-grader:latest" in local_grader_msg
            assert "./scripts/build-grader-image" in local_grader_msg
            assert "podman pull" not in local_grader_msg
            assert "docker pull" not in local_grader_msg

            local_other_msg = sandbox_runtime._missing_image_message(
                "localhost/custom-image:dev", runtime_name=runtime_name
            )
            assert "--pull=never" in local_other_msg
            assert "localhost/custom-image:dev" in local_other_msg
            assert "Build or load this local image" in local_other_msg
            assert "./scripts/build-grader-image" in local_other_msg
            assert "podman pull" not in local_other_msg
            assert "docker pull" not in local_other_msg

        # Registry images keep runtime-specific pull instructions.
        registry_grader_msg = sandbox_runtime._missing_image_message(
            "ghcr.io/mattpjohnston/proofrig-grader:latest", runtime_name="docker"
        )
        assert "./scripts/build-grader-image" in registry_grader_msg
        assert "docker pull ghcr.io/mattpjohnston/proofrig-grader:latest" in registry_grader_msg

        registry_base_msg = sandbox_runtime._missing_image_message(DEFAULT_IMAGE, runtime_name="podman")
        assert f"podman pull {DEFAULT_IMAGE}" in registry_base_msg

        # 2. inspect_image_digest redacts raw runtime stderr from its returned error while logging clipped stderr.
        secret_stderr = (
            "HEAD_TRUNCATE_PREFIX_"
            + ("x" * 500)
            + " open /home/secret-user/.local/share/containers/storage/libpod/bolt_state.db: permission denied"
        )
        with (
            mock.patch.object(
                sandbox_runtime,
                "_run_oci_bounded",
                return_value=subprocess.CompletedProcess([], 125, stdout="", stderr=secret_stderr),
            ),
            self.assertLogs("engine.sandbox.runtime", level="WARNING") as logs,
        ):
            digest, err_msg, image_missing = sandbox_runtime.inspect_image_digest(
                "python:3.14-slim",
                runtime_choice="podman",
                runtime_bin="/usr/bin/podman",
            )
        assert digest is None
        assert image_missing is False
        assert err_msg == (
            "OCI runtime 'podman' failed to inspect image 'python:3.14-slim' (exit code 125); "
            "check server logs for details."
        )
        assert "/home/secret-user" not in err_msg
        assert "bolt_state.db" not in err_msg
        combined_logs = "\n".join(logs.output)
        assert "/home/secret-user/.local/share/containers/storage/libpod/bolt_state.db" in combined_logs
        assert "HEAD_TRUNCATE_PREFIX_" not in combined_logs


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
        assert result.container_name.startswith("proofrig-iso-"), result
        assert result.report["isolation_mode"] == "out-of-container", result
        assert result.report["verdict_sha256"], result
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
        # Exercise legacy in-container worker.py stdout-to-stderr redirect and rolling tail capture.
        result = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="spec",
            submission_source=STDOUT_FLOOD_SPEC,
            config=SandboxConfig(max_output_bytes=32 * 1024),
            isolation_mode="in-container",
        )
        assert result.ok, result
        assert not result.passed
        assert result.stderr_truncated
        assert len(result.stderr_tail) <= 2000
        assert "TAIL_SENTINEL_XYZ" in result.stderr_tail

    def test_timeout_kills_and_removes_specific_container(self) -> None:
        _, runtime_bin = detect_runtime()
        run_id = os.environ.get("PROOFRIG_SANDBOX_RUN_ID", "").strip() or f"timeout-probe-{secrets.token_hex(6)}"
        with mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": run_id}):
            result = grade_submission_in_sandbox(
                scenario="pr01",
                submission_kind="fix",
                submission_source=HANG_FIX,
                config=SandboxConfig(timeout_sec=8.0, cleanup_timeout_sec=6.0),
            )
        assert not result.ok
        assert not result.passed
        assert result.timed_out
        assert "HANG_WORKLOAD_STARTED" in result.stderr_tail

        ps = subprocess.run(
            [
                runtime_bin,
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            timeout=15.0,
            check=True,
        )
        assert not ps.stdout.strip(), ps.stdout

    def test_pr01_valid_fix_and_imported_class_isolation_under_strict_umask(self) -> None:
        prev_umask = os.umask(0o077)
        try:
            # One at a time: grading has a response-time limit, and two runs at once miss it on a busy runner.
            good = grade_submission_in_sandbox(
                scenario="pr01",
                submission_kind="fix",
                submission_source=VALID_PR01_FIX,
            )
            # Must grade locally-defined MyBuggyAttempt, NOT the imported SafeOutboxService.
            bad = grade_submission_in_sandbox(
                scenario="pr01",
                submission_kind="fix",
                submission_source=IMPORTED_CLASS_BEFORE_LOCAL_DEFECTIVE_FIX,
            )

            assert good.ok, good
            assert good.passed, good
            assert good.container_name.startswith("proofrig-iso-"), good
            assert good.report["isolation_mode"] == "out-of-container", good
            assert good.report["verdict_sha256"], good
            assert _SUBMISSION_ID_RE.fullmatch(good.submission_id), good
            assert len(good.report["schedules"]) == 3
            for item in good.report["schedules"]:
                assert isinstance(item.get("invariants"), dict), item
                assert item["invariants"], item
                assert all(item["invariants"].values()) is True, item

            assert bad.ok, bad
            assert not bad.passed, bad
            assert bad.report["isolation_mode"] == "out-of-container", bad
            assert bad.report["verdict_sha256"], bad
            assert _SUBMISSION_ID_RE.fullmatch(bad.submission_id), bad
            assert bad.submission_id != good.submission_id
            assert bad.report["implementation"] == "my_buggy_attempt"
            by_sched = {item["schedule"]: item for item in bad.report["schedules"]}
            assert by_sched["visible_dev"]["passed"]
            assert all(by_sched["visible_dev"]["invariants"].values())
            assert by_sched["withheld_eval"]["passed"]
            assert all(by_sched["withheld_eval"]["invariants"].values())
            assert not by_sched["crash_restart"]["passed"]
            assert not all(by_sched["crash_restart"]["invariants"].values())
        finally:
            os.umask(prev_umask)

    def test_pr02_spec_and_fix_in_offline_container(self) -> None:
        # Run spec and fix sequentially inside this worker so one sandbox test
        # does not spawn 2 concurrent CPU-heavy PR-02 containers alongside a
        # sibling PR-01 LatencySLA worker on 2-vCPU CI runners.
        spec_res = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="spec",
            submission_source=COMPLETE_PR02_SPEC,
        )
        fix_res = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="fix",
            submission_source=VALID_PR02_FIX,
        )
        assert spec_res.ok, spec_res
        assert spec_res.passed, spec_res
        assert spec_res.report["isolation_mode"] == "out-of-container", spec_res
        assert spec_res.report["verdict_sha256"], spec_res
        assert _SUBMISSION_ID_RE.fullmatch(spec_res.submission_id), spec_res
        assert spec_res.report["defects_caught"] == 11
        assert spec_res.report["valid_accepted"] == 2

        assert fix_res.ok, fix_res
        assert fix_res.passed, fix_res
        assert fix_res.report["isolation_mode"] == "out-of-container", fix_res
        assert fix_res.report["verdict_sha256"], fix_res
        assert _SUBMISSION_ID_RE.fullmatch(fix_res.submission_id), fix_res
        assert fix_res.submission_id != spec_res.submission_id
        assert len(fix_res.report["schedules"]) == 3
        for item in fix_res.report["schedules"]:
            assert isinstance(item.get("invariants"), dict), item
            assert item["invariants"], item
            assert all(item["invariants"].values()) is True, item

    def test_pr03_spec_and_fix_in_offline_container(self) -> None:
        # Run spec and fix sequentially inside this worker so one sandbox test
        # does not spawn 2 concurrent CPU-heavy PR-03 containers alongside a
        # sibling PR-01 LatencySLA worker on 2-vCPU CI runners.
        spec_res = grade_submission_in_sandbox(
            scenario="pr03",
            submission_kind="spec",
            submission_source=COMPLETE_PR03_SPEC,
        )
        fix_res = grade_submission_in_sandbox(
            scenario="pr03",
            submission_kind="fix",
            submission_source=VALID_PR03_FIX,
        )
        assert spec_res.ok, spec_res
        assert spec_res.passed, spec_res
        assert spec_res.report["isolation_mode"] == "out-of-container", spec_res
        assert spec_res.report["verdict_sha256"], spec_res
        assert _SUBMISSION_ID_RE.fullmatch(spec_res.submission_id), spec_res
        assert spec_res.report["defects_caught"] == 8
        assert spec_res.report["valid_accepted"] == 2

        assert fix_res.ok, fix_res
        assert fix_res.passed, fix_res
        assert fix_res.report["isolation_mode"] == "out-of-container", fix_res
        assert fix_res.report["verdict_sha256"], fix_res
        assert _SUBMISSION_ID_RE.fullmatch(fix_res.submission_id), fix_res
        assert fix_res.submission_id != spec_res.submission_id
        assert len(fix_res.report["schedules"]) == 3
        for item in fix_res.report["schedules"]:
            assert isinstance(item.get("invariants"), dict), item
            assert item["invariants"], item
            assert all(item["invariants"].values()) is True, item

    def test_pr01_slow_reconciliation_hits_strict_four_second_deadline(self) -> None:
        stop_event = threading.Event()

        class SlowReconcileLearnerService(SafeOutboxService):
            name = "slow_reconcile_learner"

            def flush_background(self) -> None:
                stop_event.wait(4.5)
                if not stop_event.is_set():
                    super().flush_background()

        sched = pr01_grader.WorkloadSchedule(
            name="reconcile_deadline_probe",
            order_ids=("probe-01",),
            concurrency=1,
            pool_max_size=4,
            pool_acquire_timeout_sec=0.14,
            stripe_timeout_sec=0.13,
            stripe_faults=pr01_grader.StripeFaultSchedule(),
            db_faults=pr01_grader.DbFaultConfig(),
        )
        try:
            run = pr01_grader.run_blackbox_workload(SlowReconcileLearnerService, sched)
        finally:
            stop_event.set()
        assert run.telemetry.http_5xx >= 1, run.telemetry
        assert not pr01_grader.spec_complete_durable(run.telemetry), run.telemetry

    def test_interrupted_runner_cleans_up_container_and_process_tree(self) -> None:
        _, runtime_bin = detect_runtime()
        runner = Path(__file__).resolve().parent.parent / "scripts" / "run_sandbox_tests.py"
        target_test = (
            "tests.test_sandbox_runner.SandboxRunnerContractTests.test_timeout_kills_and_removes_specific_container"
        )
        proc = subprocess.Popen(
            [sys.executable, str(runner), "--workers", "1", target_test],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        prefix = f"pfrig-{proc.pid}-"
        found_container: str | None = None
        try:
            deadline = time.monotonic() + 25.0
            while time.monotonic() < deadline and proc.poll() is None:
                ps = subprocess.run(
                    [
                        runtime_bin,
                        "ps",
                        "-a",
                        "--filter",
                        f"label={SANDBOX_RUN_LABEL_KEY}",
                        "--format",
                        "{{.Names}}\t{{.Labels}}",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=15.0,
                    check=False,
                )
                for line in ps.stdout.splitlines():
                    if prefix in line:
                        found_container = line.split("\t", 1)[0].strip()
                        break
                if found_container is not None:
                    break
                time.sleep(0.25)

            assert found_container is not None, "Expected labeled sandbox container to start before SIGTERM."
            proc.send_signal(signal.SIGTERM)
            proc.communicate(timeout=20.0)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=5.0)

        assert proc.returncode == 128 + signal.SIGTERM, proc.returncode
        ps_after = subprocess.run(
            [runtime_bin, "ps", "-a", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=15.0,
            check=True,
        )
        assert found_container not in ps_after.stdout.splitlines(), (
            f"Container {found_container} leaked after runner SIGTERM."
        )


if __name__ == "__main__":
    unittest.main()
