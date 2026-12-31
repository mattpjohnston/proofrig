#!/usr/bin/env python3
"""Process-isolated parallel runner for ProofRig's OCI sandbox and Grader API test suites."""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Iterable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from pathlib import Path
from types import FrameType
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from engine.sandbox import (  # noqa: E402
    RuntimeKind,
    SandboxError,
    SandboxValidationError,
    cleanup_labeled_containers,
    detect_runtime,
)
from engine.sandbox.proc_utils import pgroup_alive  # noqa: E402

ALL_TEST_MODULES: tuple[str, ...] = (
    "tests.test_adapter_common",
    "tests.test_stage_b_adapters",
    "tests.test_sandbox_runner",
    "tests.test_api_and_starters",
    "tests.test_eval_and_packs",
    "tests.test_private_pack_eval",
    "tests.test_seed_salt",
    "tests.test_pr08_dag_orchestrator",
    "tests.test_pr01_hardening",
    "tests.test_oap_scorer",
    "tests.test_release1_preflight",
    "tests.test_distribution",
    "tests.test_isolated_verifier",
    "tests.test_pr05_isolated_verifier",
    "tests.test_harbor_adapter",
    "tests.test_inspect_adapter",
    "tests.test_multilingual_sandbox",
    "tests.test_grader_audit",
    "tests.test_factory_scoring",
    "tests.test_release1_analysis",
    "tests.test_verify_proofrig",
    "tests.test_pr04_isolated_verifier",
    "tests.test_pr06_isolated_verifier",
    "tests.test_pr08_isolated_verifier",
)
FAST_CONTRACT_TARGETS: tuple[str, ...] = (
    "tests.test_adapter_common.AdapterCommonTests",
    "tests.test_stage_b_adapters",
    "tests.test_sandbox_runner.SandboxValidationAndCliTests",
    "tests.test_api_and_starters.StarterArchiveContractTests",
    "tests.test_api_and_starters.CliServerTransportFaultTests",
    "tests.test_eval_and_packs.PackAndEvalFastContractTests",
    "tests.test_private_pack_eval",
    "tests.test_seed_salt",
    "tests.test_pr08_dag_orchestrator",
    "tests.test_pr01_hardening",
    "tests.test_oap_scorer.OapScorerContractTests",
    "tests.test_release1_preflight.Release1PreflightFastTests",
    "tests.test_distribution.DistributionContractTests",
    "tests.test_isolated_verifier.IsolatedVerifierContractTests",
    "tests.test_pr05_isolated_verifier.Pr05IsolatedVerifierContractTests",
    "tests.test_harbor_adapter.HarborAdapterContractTests",
    "tests.test_inspect_adapter.InspectAdapterContractTests",
    "tests.test_multilingual_sandbox.MultilingualSandboxContractTests",
    "tests.test_grader_audit.GraderAuditContractTests",
    "tests.test_factory_scoring.FactoryScoringContractTests",
    "tests.test_release1_analysis.Release1AnalysisContractTests",
    "tests.test_verify_proofrig.VerifyProofrigContractTests",
    "tests.test_pr04_isolated_verifier.Pr04IsolatedVerifierContractTests",
    "tests.test_pr06_isolated_verifier.Pr06IsolatedVerifierContractTests",
    "tests.test_pr08_isolated_verifier.Pr08IsolatedVerifierContractTests",
)
CONTAINER_CONTRACT_TARGETS: tuple[str, ...] = (
    "tests.test_sandbox_runner.SandboxRunnerContractTests",
    "tests.test_api_and_starters.GraderApiAndStartersTests",
    "tests.test_eval_and_packs.EvalSandboxContractTests",
    "tests.test_oap_scorer.OapScorerContainerE2ETests",
    "tests.test_release1_preflight.CodingSandboxContainerE2ETests",
    "tests.test_isolated_verifier.IsolatedVerifierContainerE2ETests",
    "tests.test_pr05_isolated_verifier.Pr05IsolatedVerifierContainerE2ETests",
    "tests.test_harbor_adapter.HarborAdapterContainerE2ETests",
    "tests.test_inspect_adapter.InspectAdapterContainerE2ETests",
    "tests.test_multilingual_sandbox.MultilingualSandboxContainerE2ETests",
    "tests.test_pr04_isolated_verifier.Pr04IsolatedVerifierContainerE2ETests",
    "tests.test_pr06_isolated_verifier.Pr06IsolatedVerifierContainerE2ETests",
    "tests.test_pr08_isolated_verifier.Pr08IsolatedVerifierContainerE2ETests",
)
# OapBenchLiveE2ETests lives in tests/test_oap_live_cli.py (outside ALL_TEST_MODULES)
# because CI runners lack the optional `oap` CLI. Run explicitly when `oap` is installed:
#   python3 -m unittest tests.test_oap_live_cli.OapBenchLiveE2ETests

# Schedule longest tests first (LPT) so slow timeout/PR-01 runs overlap with fast tests.
_LPT_PRIORITY: dict[str, int] = {
    "test_timeout_kills_and_removes_specific_container": 0,
    "test_interrupted_runner_cleans_up_container_and_process_tree": 0,
    "test_pr01_complete_spec_passes_in_offline_container": 1,
    "test_pr01_incomplete_spec_catches_crash_restart_gap": 1,
    "test_fixtures_serve_all_scenarios": 1,
    "test_pr01_slow_reconciliation_hits_strict_four_second_deadline": 1,
    "test_pr01_track_b_out_of_container_valid_and_adversarial": 1,
    "test_pr01_track_a_v1_outbox_v2_saga_pass_and_m5_fails_crash_restart_across_real_kill": 1,
    "test_pr01_track_a_stalling_checkout_hits_four_second_deadline_and_cleans_up": 2,
    "test_pr01_harbor_export_validate_and_score_ram_only_vs_durable_outbox_in_podman": 2,
    "test_generated_test_sh_scores_durable_outbox_inside_offline_podman": 2,
    "test_generated_test_sh_remote_grader_url_without_proofrig_or_pythonpath": 2,
    "test_pr01_offline_podman_distinguishes_ram_only_from_durable_outbox_and_persists_records": 2,
    "test_pr01_exported_sample_workspace_roundtrip_passes_in_offline_container": 2,
    "test_grade_starter_buggy_fixes_fail_in_real_offline_container": 2,
    "test_pr01_valid_fix_and_imported_class_isolation_under_strict_umask": 2,
    "test_pr01_custom_outbox_schema_does_not_collide_with_reference_tables": 2,
    "test_pr02_spec_and_fix_in_offline_container": 3,
    "test_pr03_spec_and_fix_in_offline_container": 3,
    "test_pr08_track_b_complete_spec_uncached": 2,
    "test_pr08_track_b_ablation_and_adversarial_specs": 2,
    "test_pr08_track_a_v1_and_v2_pass_all_schedules_across_real_kills": 1,
    "test_pr08_track_a_m0_fails_all_invariant_groups": 2,
    "test_pr08_track_a_m2_fails_expected_invariants": 2,
    "test_pr08_track_a_m3_fails_expected_invariants": 2,
    "test_pr08_track_a_m5_m6_fail_expected_invariants": 1,
    "test_pr08_track_a_m7_m8_fail_expected_invariants": 1,
    "test_pr08_track_a_m1_m4_fail_expected_invariants": 1,
    "test_pr08_track_a_p2_constructor_and_transient_overwrite_regressions": 1,
    "test_pr08_track_a_walker_safe_and_identical_rewrite_pass": 1,
    "test_pr08_track_a_suppressed_audit_trigger_fails_closed": 2,
    "test_pr08_track_a_seed_salt_rotation_in_real_containers": 1,
    "test_pr08_track_a_hostile_tamper_fails_closed_in_real_containers": 1,
    "test_worker_propagates_consistent_and_catches_alternating_spec_in_real_containers": 1,
    "test_proofrig_eval_live_podman_sandbox_p0_a3_a6_and_spec_a5c": 2,
    "test_pull_never_fails_with_clear_missing_image_error_in_real_container_runtime": 4,
}


@dataclass(frozen=True)
class TestOutcome:
    test_id: str
    executed_ids: tuple[str, ...]
    ok: bool
    skipped: bool
    cancelled: bool
    elapsed_sec: float
    output: str


class _StructuredResult(unittest.TextTestResult):
    """Unittest result recording every actually executed test ID, skip, failure, and error."""

    def __init__(self, stream: Any, descriptions: bool, verbosity: int) -> None:
        super().__init__(stream, descriptions, verbosity)
        self.executed_ids: list[str] = []

    def startTest(self, test: unittest.TestCase) -> None:  # noqa: N802
        super().startTest(test)
        self.executed_ids.append(test.id())


def _run_single_test_child(test_id: str, result_file: Path) -> int:
    """Child entrypoint executing one test ID and writing structured JSON execution evidence."""
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromName(test_id)
    if loader.errors:
        errors_text = [str(err) for err in loader.errors]
        payload = {
            "requested_id": test_id,
            "executed_ids": [],
            "tests_run": 0,
            "failures": 0,
            "errors": len(errors_text),
            "skipped": 0,
            "loader_errors": errors_text,
        }
        result_file.write_text(json.dumps(payload), encoding="utf-8")
        sys.stderr.write("\n".join(errors_text) + "\n")
        return 1

    runner = unittest.TextTestRunner(stream=sys.stderr, verbosity=1, resultclass=_StructuredResult)
    res = runner.run(suite)
    assert isinstance(res, _StructuredResult)
    payload = {
        "requested_id": test_id,
        "executed_ids": res.executed_ids,
        "tests_run": res.testsRun,
        "failures": len(res.failures),
        "errors": len(res.errors),
        "skipped": len(res.skipped),
        "loader_errors": [],
    }
    result_file.write_text(json.dumps(payload), encoding="utf-8")
    ok = res.wasSuccessful() and res.testsRun == 1 and res.executed_ids == [test_id] and len(res.skipped) == 0
    return 0 if ok else 1


def _iter_test_ids(suite: unittest.TestSuite | unittest.TestCase) -> Iterable[str]:
    if isinstance(suite, unittest.TestSuite):
        for item in suite:
            yield from _iter_test_ids(item)
    else:
        yield suite.id()


def discover_test_ids(targets: tuple[str, ...]) -> list[str]:
    """Discover every unittest test ID across the target modules/classes; fail loudly on loader errors."""
    loader = unittest.TestLoader()
    discovered: list[str] = []
    seen: set[str] = set()
    for target in targets:
        suite = loader.loadTestsFromName(target)
        if loader.errors:
            details = "\n".join(str(err) for err in loader.errors)
            raise RuntimeError(f"Test discovery failed for {target!r}:\n{details}")
        for test_id in _iter_test_ids(suite):
            if test_id in seen:
                raise RuntimeError(f"Duplicate test ID discovered: {test_id}")
            seen.add(test_id)
            discovered.append(test_id)
    return discovered


_STATE_LOCK = threading.Lock()
# Plain int flag so signal handlers never acquire locks or perform syscalls.
_CANCEL_SIGNUM = 0
_ACTIVE_PROCS: dict[subprocess.Popen[bytes], str] = {}
_DIRTY_RUN_IDS: set[str] = set()


def _is_cancelled() -> bool:
    return _CANCEL_SIGNUM != 0


def _kill_process_group(proc: subprocess.Popen[bytes], *, grace_sec: float = 2.0) -> None:
    """Terminate and force-kill an entire owned process group, including surviving grandchildren."""
    pgid = proc.pid
    # Reap leader first so a zombie leader does not keep os.killpg(pgid, 0) reporting alive.
    with contextlib.suppress(OSError):
        proc.poll()

    if pgroup_alive(pgid) or proc.poll() is None:
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pgid, signal.SIGTERM)
        deadline = time.monotonic() + grace_sec
        while time.monotonic() < deadline:
            with contextlib.suppress(OSError):
                proc.poll()
            if proc.poll() is not None and not pgroup_alive(pgid):
                return
            time.sleep(0.02)

    if pgroup_alive(pgid) or proc.poll() is None:
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pgid, signal.SIGKILL)
        if proc.poll() is None:
            with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
                proc.kill()
        kill_deadline = time.monotonic() + grace_sec
        while time.monotonic() < kill_deadline:
            with contextlib.suppress(OSError):
                proc.poll()
            if proc.poll() is not None and not pgroup_alive(pgid):
                return
            time.sleep(0.02)

    if proc.poll() is None:
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=0.5)


def _terminate_all_active() -> None:
    with _STATE_LOCK:
        active = list(_ACTIVE_PROCS)
    for proc in active:
        _kill_process_group(proc)


def _resolve_pinned_runtime() -> RuntimeKind | None:
    """Pin one concrete OCI runtime across child workers and cleanup when a runtime is available."""
    try:
        runtime_name, _ = detect_runtime()
    except SandboxError:
        return None
    if runtime_name == "podman":
        return "podman"
    if runtime_name == "docker":
        return "docker"
    return None


def _cleanup_dirty_runs(
    *,
    runtime_choice: RuntimeKind | None = None,
    total_budget_sec: float = 15.0,
) -> list[str]:
    """Clean up OCI containers only for dirty/outstanding runs within a bounded total wall budget."""
    with _STATE_LOCK:
        dirty = sorted(_DIRTY_RUN_IDS)
    if not dirty:
        return []
    deadline = time.monotonic() + total_budget_sec
    unconfirmed: list[str] = []
    for idx, run_id in enumerate(dirty):
        remaining = deadline - time.monotonic()
        if remaining <= 0.05:
            unconfirmed.extend(dirty[idx:])
            break
        ok = cleanup_labeled_containers(
            run_id,
            runtime_choice=runtime_choice,
            timeout_sec=min(5.0, remaining),
        )
        if ok:
            with _STATE_LOCK:
                _DIRTY_RUN_IDS.discard(run_id)
        else:
            unconfirmed.append(run_id)
    return unconfirmed


def _parse_positive_int(raw: str, *, name: str) -> int:
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer, got {raw!r}.") from exc
    if value < 1:
        raise ValueError(f"{name} must be >= 1, got {value}.")
    return value


def _parse_positive_finite_float(raw: str, *, name: str) -> float:
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive finite number, got {raw!r}.") from exc
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{name} must be finite and > 0, got {raw!r}.")
    return value


def _wait_for_child(proc: subprocess.Popen[bytes], *, timeout_sec: float) -> tuple[bool, bool]:
    """Wait for `proc` while polling cancellation every 100ms. Returns `(timed_out, cancelled)`."""
    deadline = time.monotonic() + timeout_sec
    while True:
        if _is_cancelled():
            return False, True
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return True, False
        try:
            proc.wait(timeout=min(0.1, remaining))
            return False, False
        except subprocess.TimeoutExpired:
            continue


def _build_child_outcome(
    *,
    test_id: str,
    returncode: int | None,
    result_file: Path,
    combined: str,
    elapsed: float,
    timed_out: bool,
    cancelled: bool,
    timeout_sec: float,
) -> TestOutcome:
    if timed_out:
        return TestOutcome(
            test_id=test_id,
            executed_ids=(),
            ok=False,
            skipped=False,
            cancelled=False,
            elapsed_sec=elapsed,
            output=f"TIMED OUT after {timeout_sec:.1f}s\n{combined}".strip(),
        )
    if cancelled or _is_cancelled():
        return TestOutcome(
            test_id=test_id,
            executed_ids=(),
            ok=False,
            skipped=False,
            cancelled=True,
            elapsed_sec=elapsed,
            output=combined or "Cancelled.",
        )
    if not result_file.is_file():
        return TestOutcome(
            test_id=test_id,
            executed_ids=(),
            ok=False,
            skipped=False,
            cancelled=False,
            elapsed_sec=elapsed,
            output=f"Child exited (rc={returncode}) without structured result file.\n{combined}".strip(),
        )

    try:
        data = json.loads(result_file.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Structured result payload is not a JSON object.")
    except (OSError, ValueError) as exc:
        return TestOutcome(
            test_id=test_id,
            executed_ids=(),
            ok=False,
            skipped=False,
            cancelled=False,
            elapsed_sec=elapsed,
            output=f"Malformed structured result file ({exc}).\n{combined}".strip(),
        )
    executed_ids = tuple(str(item) for item in data.get("executed_ids", []))
    tests_run = int(data.get("tests_run", 0))
    skipped_cnt = int(data.get("skipped", 0))
    failures_cnt = int(data.get("failures", 0))
    errors_cnt = int(data.get("errors", 0))
    ok = (
        returncode == 0
        and tests_run == 1
        and executed_ids == (test_id,)
        and skipped_cnt == 0
        and failures_cnt == 0
        and errors_cnt == 0
    )
    if not ok and skipped_cnt > 0:
        combined = f"Test was skipped (skips are not allowed as passing runs).\n{combined}".strip()
    return TestOutcome(
        test_id=test_id,
        executed_ids=executed_ids,
        ok=ok,
        skipped=skipped_cnt > 0,
        cancelled=False,
        elapsed_sec=elapsed,
        output=combined,
    )


def _run_isolated_test(
    test_id: str,
    timeout_sec: float,
    result_dir: Path,
    *,
    pinned_runtime: RuntimeKind | None = None,
) -> TestOutcome:
    """Execute one unittest test ID in its own session/process group with structured result evidence."""
    t0 = time.perf_counter()
    run_id = f"pfrig-{os.getpid()}-{secrets.token_hex(6)}"
    result_file = result_dir / f"{run_id}.json"
    log_file = result_dir / f"{run_id}.log"
    child_tmp = result_dir / f"tmp-{run_id}"

    with _STATE_LOCK:
        if _is_cancelled():
            return TestOutcome(
                test_id=test_id,
                executed_ids=(),
                ok=False,
                skipped=False,
                cancelled=True,
                elapsed_sec=0.0,
                output="Cancelled before start.",
            )
        child_tmp.mkdir(mode=0o755)
        env = dict(os.environ)
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        env["PROOFRIG_SANDBOX_RUN_ID"] = run_id
        if pinned_runtime is not None:
            env["PROOFRIG_CONTAINER_RUNTIME"] = pinned_runtime
        # Route child temp dirs (including proofrig-stage-*) into a parent-owned directory
        # so forced teardown still reclaims staged files after containers exit.
        env["TMPDIR"] = str(child_tmp)
        env["TEMP"] = str(child_tmp)
        env["TMP"] = str(child_tmp)
        with log_file.open("wb") as log_fh:
            proc = subprocess.Popen(
                [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--run-single",
                    test_id,
                    "--result-file",
                    str(result_file),
                ],
                cwd=_REPO_ROOT,
                env=env,
                stdout=log_fh,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        _ACTIVE_PROCS[proc] = run_id
        _DIRTY_RUN_IDS.add(run_id)

    timed_out = False
    cancelled = False
    try:
        timed_out, cancelled = _wait_for_child(proc, timeout_sec=timeout_sec)
    finally:
        if timed_out or cancelled or proc.poll() is None or pgroup_alive(proc.pid):
            _kill_process_group(proc)
        with _STATE_LOCK:
            _ACTIVE_PROCS.pop(proc, None)

    elapsed = time.perf_counter() - t0
    combined = log_file.read_text(encoding="utf-8", errors="replace").strip() if log_file.is_file() else ""
    outcome = _build_child_outcome(
        test_id=test_id,
        returncode=proc.returncode,
        result_file=result_file,
        combined=combined,
        elapsed=elapsed,
        timed_out=timed_out,
        cancelled=cancelled,
        timeout_sec=timeout_sec,
    )
    # Only discard dirty-run tracking on a verified passing run; failed, timed-out,
    # cancelled, or crashed runs retain dirty status until parent container cleanup confirms absence.
    if outcome.ok and not timed_out and not cancelled and not _is_cancelled():
        with _STATE_LOCK:
            _DIRTY_RUN_IDS.discard(run_id)
        shutil.rmtree(child_tmp, ignore_errors=True)
    return outcome


def _priority_key(test_id: str) -> tuple[int, str]:
    method_name = test_id.rsplit(".", 1)[-1]
    return (_LPT_PRIORITY.get(method_name, 5), test_id)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run ProofRig sandbox & API suites in parallel isolated processes.")
    parser.add_argument(
        "--workers",
        default=None,
        help="Maximum concurrent test worker processes (default: PROOFRIG_SANDBOX_WORKERS or 3).",
    )
    parser.add_argument(
        "--timeout",
        default="120.0",
        help="Per-test subprocess timeout in seconds (positive finite float, default: 120).",
    )
    parser.add_argument(
        "--container-only",
        action="store_true",
        help="Run only the container/API contract test classes disjoint from ./scripts/check.",
    )
    parser.add_argument("--run-single", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--result-file", type=Path, default=None, help=argparse.SUPPRESS)
    parser.add_argument(
        "modules",
        nargs="*",
        help="Unittest module or class names to discover and execute.",
    )
    return parser


def _resolve_targets(args: argparse.Namespace) -> tuple[int, float, tuple[str, ...]]:
    raw_workers = args.workers if args.workers is not None else os.environ.get("PROOFRIG_SANDBOX_WORKERS", "3")
    workers = _parse_positive_int(raw_workers, name="--workers / PROOFRIG_SANDBOX_WORKERS")
    timeout_sec = _parse_positive_finite_float(args.timeout, name="--timeout")
    if args.container_only and args.modules:
        raise ValueError("Cannot combine --container-only with explicit module arguments.")
    if args.container_only:
        return workers, timeout_sec, CONTAINER_CONTRACT_TARGETS
    return workers, timeout_sec, tuple(args.modules) if args.modules else ALL_TEST_MODULES


def _execute_suite(
    discovered: list[str],
    *,
    workers: int,
    timeout_sec: float,
    pinned_runtime: RuntimeKind | None,
) -> tuple[list[TestOutcome], float, list[str]]:
    def _handle_signal(signum: int, _frame: FrameType | None) -> None:
        global _CANCEL_SIGNUM  # noqa: PLW0603
        if _CANCEL_SIGNUM == 0:
            _CANCEL_SIGNUM = signum

    prev_term = signal.signal(signal.SIGTERM, _handle_signal)
    prev_int = signal.signal(signal.SIGINT, _handle_signal)

    ordered = sorted(discovered, key=_priority_key)
    t_start = time.perf_counter()
    outcomes: list[TestOutcome] = []
    unconfirmed_cleanups: list[str] = []
    result_dir = Path(tempfile.mkdtemp(prefix="proofrig-test-results-"))
    pool = ThreadPoolExecutor(max_workers=workers)
    try:
        futures = [
            pool.submit(_run_isolated_test, tid, timeout_sec, result_dir, pinned_runtime=pinned_runtime)
            for tid in ordered
        ]
        pending: set[Future[TestOutcome]] = set(futures)
        while pending:
            if _is_cancelled():
                break
            done, pending = wait(pending, timeout=0.1, return_when=FIRST_COMPLETED)
            for fut in done:
                outcome = fut.result()
                outcomes.append(outcome)
                if outcome.cancelled:
                    continue
                tag = "PASS" if outcome.ok else ("SKIP" if outcome.skipped else "FAIL")
                print(f"  {tag} {outcome.elapsed_sec:6.2f}s  {outcome.test_id}", flush=True)
    finally:
        if _is_cancelled():
            pool.shutdown(wait=False, cancel_futures=True)
        # Workers detect cancellation within <=100ms and kill their own process groups in parallel.
        pool.shutdown(wait=True, cancel_futures=_is_cancelled())
        _terminate_all_active()
        # Clean containers for dirty runs BEFORE removing result_dir (which holds child TMPDIRs).
        unconfirmed_cleanups = _cleanup_dirty_runs(runtime_choice=pinned_runtime)
        if unconfirmed_cleanups:
            print(
                f"ERROR: Failed to confirm OCI container cleanup for run(s): {', '.join(unconfirmed_cleanups)}",
                file=sys.stderr,
            )
        shutil.rmtree(result_dir, ignore_errors=True)
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)

    return outcomes, time.perf_counter() - t_start, unconfirmed_cleanups


def _report_outcomes(
    discovered: list[str],
    outcomes: list[TestOutcome],
    *,
    workers: int,
    total_wall: float,
    unconfirmed_cleanups: list[str],
) -> int:
    actual_executed: list[str] = [eid for o in outcomes for eid in o.executed_ids]
    failures = [o for o in outcomes if not o.ok]
    print(
        f"\nRan {len(outcomes)} isolated tests across {workers} workers in {total_wall:.2f}s "
        f"({len(outcomes) - len(failures)} passed, {len(failures)} failed).",
        flush=True,
    )
    if failures:
        for fail in failures:
            print(f"\n=== FAILURE: {fail.test_id} ===\n{fail.output}", file=sys.stderr)
        return 1
    if unconfirmed_cleanups:
        return 1
    if len(actual_executed) != len(discovered) or set(actual_executed) != set(discovered):
        print(
            f"ERROR: Actual executed test set ({len(actual_executed)}) does not match "
            f"discovered test set ({len(discovered)})!",
            file=sys.stderr,
        )
        return 2
    return 0


def main(argv: list[str] | None = None) -> int:
    global _CANCEL_SIGNUM  # noqa: PLW0603
    _CANCEL_SIGNUM = 0
    with _STATE_LOCK:
        _ACTIVE_PROCS.clear()
        _DIRTY_RUN_IDS.clear()

    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.run_single is not None:
        if args.result_file is None:
            parser.error("--run-single requires --result-file")
        return _run_single_test_child(args.run_single, args.result_file)

    try:
        workers, timeout_sec, targets = _resolve_targets(args)
        discovered = discover_test_ids(targets)
        if not discovered:
            raise ValueError("No tests discovered.")
        pinned_runtime = _resolve_pinned_runtime()
    except (ValueError, RuntimeError, SandboxValidationError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    outcomes, total_wall, unconfirmed_cleanups = _execute_suite(
        discovered,
        workers=workers,
        timeout_sec=timeout_sec,
        pinned_runtime=pinned_runtime,
    )
    if _is_cancelled():
        return 128 + (_CANCEL_SIGNUM or signal.SIGTERM)
    return _report_outcomes(
        discovered,
        outcomes,
        workers=workers,
        total_wall=total_wall,
        unconfirmed_cleanups=unconfirmed_cleanups,
    )


if __name__ == "__main__":
    raise SystemExit(main())
