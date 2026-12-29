"""Contract and calibration tests for the PR-08 durable DAG workflow orchestrator."""

from __future__ import annotations

import sqlite3
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path

from engine.pr08_durable_dag_orchestrator.activity_client import (
    ActivityExecutor,
    ActivityOutcome,
    ActivityRequest,
)
from engine.pr08_durable_dag_orchestrator.grader import (
    ABLATION_TARGETS,
    grade,
    invariants,
    run_matrix,
    spec_complete_dag_orchestrator,
)
from engine.pr08_durable_dag_orchestrator.implementations import DEFECTIVE, VALID
from engine.pr08_durable_dag_orchestrator.starter import (
    EXPECTED_STARTER_FILES,
    FORBIDDEN_LEAKAGE_TOKENS,
    export_starter_repo,
    verify_zero_leakage,
)
from engine.pr08_durable_dag_orchestrator.workflow_store import (
    StepDefinition,
    WorkflowDefinition,
    WorkflowStore,
)
from engine.pr08_durable_dag_orchestrator.workload import (
    DEFAULT_SEED_CONFIG,
    ObservableTelemetry,
    ScheduleSeedConfig,
    derive_seed_config,
    schedules,
)


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], object]) -> None:
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


class Pr08DagOrchestratorTests(unittest.TestCase):
    def test_calibration_matrix_and_exact_single_invariant_ablations(self) -> None:
        matrix = run_matrix()
        reports = grade(matrix)

        for name in VALID:
            for sched_name, run in matrix[name].items():
                assert spec_complete_dag_orchestrator(run.telemetry), (name, sched_name, run.telemetry)

        for name in DEFECTIVE:
            assert spec_complete_dag_orchestrator(matrix[name]["visible_dev"].telemetry), name

        m0_failed = {
            inv for run in matrix["M0_buggy_ai_pr"].values() for inv, ok in invariants(run.telemetry).items() if not ok
        }
        assert m0_failed == set(ABLATION_TARGETS), sorted(m0_failed)

        for inv_name, expected_mutants in ABLATION_TARGETS.items():
            for mutant in expected_mutants:
                failed = {
                    inv for run in matrix[mutant].values() for inv, ok in invariants(run.telemetry).items() if not ok
                }
                assert failed == {inv_name}, (mutant, sorted(failed), inv_name)
            ablation_report = reports["Ablation_No" + inv_name]
            assert ablation_report["passed"] is False
            assert ablation_report["consistent"] is True
            assert ablation_report["false_approvals"] == expected_mutants
            assert ablation_report["false_rejections"] == []

        complete = reports["Complete_Dag_Orchestrator_Spec"]
        assert complete["passed"] is True
        assert complete["consistent"] is True
        assert complete["defects_caught"] == len(DEFECTIVE)
        assert complete["valid_accepted"] == len(VALID)

        # Verify zero label fields on ObservableTelemetry.
        field_names = set(ObservableTelemetry.__dataclass_fields__)
        assert not {"impl_name", "expected_safe", "mutant", "implementation"} & field_names

    def test_schedule_seed_rotation_preserves_calibration_and_envelope(self) -> None:
        salts = (
            "cycle-alpha-2026",
            "cycle-beta-2026",
            "cycle-gamma-2026",
            "cycle-delta-2026",
            "cycle-epsilon-2026",
        )
        default_ids = {wf.workflow_id for s in schedules() for wf in s.workflows}
        seen_id_sets: set[frozenset[str]] = {frozenset(default_ids)}

        for salt in salts:
            cfg = derive_seed_config(salt)
            assert cfg != DEFAULT_SEED_CONFIG
            traffic = schedules(seed_config=cfg)
            ids = frozenset(wf.workflow_id for s in traffic for wf in s.workflows)
            assert ids not in seen_id_sets, f"Salt {salt!r} reused workflow IDs"
            seen_id_sets.add(ids)

            matrix = run_matrix(seed_config=cfg)
            reports = grade(matrix)
            assert reports["Complete_Dag_Orchestrator_Spec"]["passed"] is True
            for inv_name, expected_mutants in ABLATION_TARGETS.items():
                assert reports["Ablation_No" + inv_name]["false_approvals"] == expected_mutants

        _expect_raises(ValueError, lambda: derive_seed_config(""))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(cycle_salt=""))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(visible_latency_ms=5.0))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(payload_chain_steps=10))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(pause_lease_ttl_ms=500.0))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(crash_resume_gap_ms=100.0))

    def test_workflow_store_crc_tamper_detection_and_fence_audit(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr08_store_") as tmp:
            db_path = Path(tmp) / "workflow.db"
            with WorkflowStore(db_path) as store:
                store.create_workflow(
                    WorkflowDefinition(
                        "wf-1",
                        (StepDefinition("s1", "work", input_payload="hello", lease_ttl_ms=100.0),),
                        submitted_ms=0.0,
                    ),
                    record_event=True,
                )
                assert store.count_corrupted_rows() == 0
                c1 = store.claim_step_lease("wf-1", "s1", now_ms=0.0, record_event=True)
                assert c1 is not None
                reclaimed = store.reclaim_expired_step("wf-1", "s1", now_ms=100.0)
                assert reclaimed is not None
                assert reclaimed.status == "READY"
                c2 = store.claim_step_lease("wf-1", "s1", now_ms=100.0, record_event=True)
                assert c2 is not None
                assert c2.attempt_token > c1.attempt_token
                # Fenced stale commit is rejected.
                assert not store.commit_step_result(
                    "wf-1",
                    "s1",
                    status="SUCCEEDED",
                    attempt_token=c1.attempt_token,
                    updated_ms=120.0,
                    enforce_fence=True,
                )
                assert store.commit_audit_records() == []
                # Unfenced stale commit is logged for audit.
                assert store.commit_step_result(
                    "wf-1",
                    "s1",
                    status="SUCCEEDED",
                    attempt_token=c1.attempt_token,
                    updated_ms=121.0,
                    enforce_fence=False,
                )
                audits = store.commit_audit_records()
                assert len(audits) == 1
                assert audits[0].presented_token == c1.attempt_token
                assert audits[0].active_token_before == c2.attempt_token
                assert store.count_corrupted_rows() == 0

            # Tamper a persisted payload row directly and confirm corruption count > 0.
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("UPDATE step_payloads SET payload_text = 'tampered' WHERE workflow_id = 'wf-1'")
                conn.commit()
            finally:
                conn.close()
            with WorkflowStore(db_path) as store:
                assert store.count_corrupted_rows() >= 1

    def test_activity_executor_tracks_slots_idempotency_and_overlap(self) -> None:
        executor = ActivityExecutor(
            max_workers=4,
            handlers={
                "slow": lambda _req, _n: ActivityOutcome(succeeded=True, latency_ms=200.0),
            },
        )
        s1 = executor.acquire_worker()
        executor.submit_activity(
            s1,
            ActivityRequest("wf", "s1", "slow", "", "key-1", 1),
            lease_expires_ms=100.0,
        )
        # Overlap before lease expiry is flagged.
        s2 = executor.acquire_worker()
        executor.advance_to(50.0)
        executor.submit_activity(
            s2,
            ActivityRequest("wf", "s1", "slow", "", "key-1", 2),
            lease_expires_ms=150.0,
        )
        # After lease expiry, a replacement using a fresh key is duplicate_unkeyed, not lease_overlapped.
        s3 = executor.acquire_worker()
        executor.advance_to(160.0)
        executor.submit_activity(
            s3,
            ActivityRequest("wf", "s1", "slow", "", "key-2", 3),
            lease_expires_ms=300.0,
        )
        logs = executor.attempt_logs()
        assert logs[0].lease_overlapped is False
        assert logs[1].lease_overlapped is True
        assert logs[1].duplicate_unkeyed is False
        assert logs[2].lease_overlapped is False
        assert logs[2].duplicate_unkeyed is True
        executor.advance_to(400.0)
        for comp in executor.poll_completed():
            executor.release_worker(comp.slot_id)
        assert executor.leaked_worker_slots() == 0

    def test_starter_export_zero_leakage_and_standalone_run(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr08_starter_") as tmp:
            dest = Path(tmp) / "starter"
            export_starter_repo(dest)
            actual = {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()}
            assert actual == EXPECTED_STARTER_FILES

            test_run = subprocess.run(
                [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
                cwd=dest,
                capture_output=True,
                text=True,
                check=False,
            )
            assert test_run.returncode == 0, test_run.stdout + test_run.stderr

            bench_run = subprocess.run(
                [sys.executable, "run_bench.py"],
                cwd=dest,
                capture_output=True,
                text=True,
                check=False,
            )
            assert bench_run.returncode == 0, bench_run.stdout + bench_run.stderr
            assert "completed=2/2" in bench_run.stdout
            assert "leaked_slots=0" in bench_run.stdout

            # Leakage guard must reject planted forbidden tokens, extra files, bytecode, and symlinks.
            readme = dest / "README.md"
            orig_readme = readme.read_text(encoding="utf-8")
            readme.write_text(f"{orig_readme}\n{FORBIDDEN_LEAKAGE_TOKENS[0]}\n", encoding="utf-8")
            _expect_raises(AssertionError, lambda: verify_zero_leakage(dest))
            readme.write_text(orig_readme, encoding="utf-8")

            extra = dest / "extra.txt"
            extra.write_text("oops\n", encoding="utf-8")
            _expect_raises(AssertionError, lambda: verify_zero_leakage(dest))
            extra.unlink()

            pyc = dest / "orchestrator.pyc"
            pyc.write_bytes(b"bad")
            _expect_raises(AssertionError, lambda: verify_zero_leakage(dest))
            pyc.unlink()

            link = dest / "bad_link"
            link.symlink_to(readme)
            _expect_raises(AssertionError, lambda: verify_zero_leakage(dest))
            link.unlink()

            verify_zero_leakage(dest)
