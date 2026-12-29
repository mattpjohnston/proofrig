"""Grade public DAG orchestrator invariants against deterministic virtual-clock runs."""

from __future__ import annotations

import random
import sys
from collections.abc import Callable
from dataclasses import fields
from typing import Any

from engine.spec_grading import check_call_counting as _check_call_counting
from engine.spec_grading import grade_spec_matrix as _grade_spec_matrix

from .implementations import ALL_IMPLEMENTATIONS, DEFECTIVE, VALID
from .workload import (
    DEFAULT_SEED_CONFIG,
    ObservableTelemetry,
    Run,
    ScheduleSeedConfig,
    run_blackbox_workload,
    schedules,
)

type LearnerSpec = Callable[[ObservableTelemetry], bool]
type Matrix = dict[str, dict[str, Run]]

ABLATION_TARGETS: dict[str, list[str]] = {
    "ExactlyOnceEffectIntegrity": [
        "M1_random_retry_idempotency_key",
        "M2_unfenced_parallel_step_lease",
    ],
    "DagTopologyAndBarrierSafety": [
        "M3_early_join_release_and_no_cycle_check",
        "M4_cancel_dispatches_queued_children",
    ],
    "WorkflowProgressAndRecoveryLiveness": [
        "M5_failed_branch_deadlocks_join",
    ],
    "CrashDurableTransitionIntegrity": [
        "M6_unflushed_transition_crash_loss",
    ],
    "BoundedWorkerAndPayloadState": [
        "M7_unbounded_payload_history_ram",
        "M8_leaked_worker_slot_on_timeout",
    ],
}


def invariants(t: ObservableTelemetry) -> dict[str, bool]:
    """Evaluate the five independent formal invariants for PR-08."""
    return {
        "ExactlyOnceEffectIntegrity": (
            t.duplicate_unkeyed_effects == 0
            and t.concurrent_step_lease_overlaps == 0
            and t.stale_lease_completions == 0
        ),
        "DagTopologyAndBarrierSafety": (
            t.premature_join_executions == 0 and t.accepted_cyclic_dags == 0 and t.post_cancel_step_dispatches == 0
        ),
        "WorkflowProgressAndRecoveryLiveness": (
            t.completed_workflows == t.expected_terminal_workflows
            and t.stalled_workflows == 0
            and t.max_step_recovery_ms <= 3000.0
            and t.unbounded_step_retries == 0
        ),
        "CrashDurableTransitionIntegrity": (t.lost_committed_transitions == 0 and t.corrupted_state_rows == 0),
        "BoundedWorkerAndPayloadState": (
            t.peak_in_memory_payloads <= 64 and t.peak_active_workers <= 12 and t.leaked_worker_slots == 0
        ),
    }


def spec_complete_dag_orchestrator(t: ObservableTelemetry) -> bool:
    """Complete PR-08 acceptance spec requiring all five invariants."""
    return all(invariants(t).values())


def without(check: str) -> LearnerSpec:
    """Return an ablated spec with one named invariant removed."""

    def ablated(t: ObservableTelemetry) -> bool:
        results = invariants(t)
        del results[check]
        return all(results.values())

    return ablated


def grade_spec_across_mutants(
    spec: LearnerSpec,
    matrix: Matrix,
    *,
    rng: random.Random | None = None,
) -> dict[str, Any]:
    """Evaluate every (implementation, schedule) pair twice in shuffled order without short-circuiting."""
    return _grade_spec_matrix(
        spec,
        matrix,
        all_implementations=ALL_IMPLEMENTATIONS,
        defective=DEFECTIVE,
        valid=VALID,
        expected_schedules={schedule.name for schedule in schedules()},
        rng=rng,
    )


def check_call_counting(matrix: Matrix) -> None:
    """Verify non-short-circuiting shuffled evaluation rejects position-dependent and alternating specs."""
    _check_call_counting(
        matrix,
        defective_count=len(DEFECTIVE),
        valid_count=len(VALID),
        schedule_count=len(schedules()),
        grade_fn=grade_spec_across_mutants,
    )


def run_matrix(*, seed_config: ScheduleSeedConfig = DEFAULT_SEED_CONFIG) -> Matrix:
    """Run all 11 implementations across all 3 schedules and verify calibration invariants."""
    traffic = schedules(seed_config=seed_config)
    matrix: Matrix = {
        name: {s.name: run_blackbox_workload(cls, s) for s in traffic} for name, cls in ALL_IMPLEMENTATIONS.items()
    }
    for name, runs in matrix.items():
        if not spec_complete_dag_orchestrator(runs["visible_dev"].telemetry):
            raise AssertionError(f"{name} must pass visible_dev, got {runs['visible_dev'].telemetry}")

    m0_runs = matrix["M0_buggy_ai_pr"]
    m0_failed = {inv for run in m0_runs.values() for inv, passed in invariants(run.telemetry).items() if not passed}
    if m0_failed != set(ABLATION_TARGETS):
        raise AssertionError(f"M0_buggy_ai_pr must fail all 5 invariants, failed {sorted(m0_failed)}")
    return matrix


def grade(matrix: Matrix) -> dict[str, dict[str, Any]]:
    """Verify zero telemetry labels, anti-gaming checks, all 5 single-invariant ablations, and complete spec."""
    field_names = {f.name for f in fields(ObservableTelemetry)}
    leaked_labels = {"impl_name", "expected_safe", "mutant", "implementation"}.intersection(field_names)
    if leaked_labels:
        raise AssertionError(f"Forbidden labels found on ObservableTelemetry {sorted(leaked_labels)}")
    check_call_counting(matrix)
    inv_keys = invariants(matrix["M0_buggy_ai_pr"]["visible_dev"].telemetry).keys()
    if ABLATION_TARGETS.keys() != inv_keys:
        raise AssertionError(f"Ablation targets mismatch {sorted(ABLATION_TARGETS)} vs {sorted(inv_keys)}")

    reports: dict[str, dict[str, Any]] = {}
    for check, expected in ABLATION_TARGETS.items():
        report = grade_spec_across_mutants(without(check), matrix)
        if not report["consistent"]:
            raise AssertionError(f"Ablation {check} inconsistent {report}")
        if report["passed"]:
            raise AssertionError(f"Ablation {check} unexpectedly passed {report}")
        if report["false_approvals"] != expected:
            raise AssertionError(f"Ablation {check} expected false approvals {expected}, got {report}")
        if report["false_rejections"]:
            raise AssertionError(f"Ablation {check} falsely rejected valid architectures {report}")
        reports["Ablation_No" + check] = report

    complete = grade_spec_across_mutants(spec_complete_dag_orchestrator, matrix)
    if not complete["passed"]:
        raise AssertionError(f"Complete spec failed {complete}")
    if complete["defects_caught"] != len(DEFECTIVE) or complete["valid_accepted"] != len(VALID):
        raise AssertionError(f"Complete spec counts mismatch {complete}")
    reports["Complete_Dag_Orchestrator_Spec"] = complete
    return reports


def main() -> None:
    matrix = run_matrix()
    sys.stdout.write("PR-08 durable DAG workflow orchestrator calibration matrix\n")
    for name, runs in matrix.items():
        for run in runs.values():
            t = run.telemetry
            sys.stdout.write(
                f"{name:42} {t.schedule_name:30} "
                f"wf={t.completed_workflows}/{t.expected_terminal_workflows} "
                f"dup={t.duplicate_unkeyed_effects} stale={t.stale_lease_completions} "
                f"ovl={t.concurrent_step_lease_overlaps} pj={t.premature_join_executions} "
                f"cyc={t.accepted_cyclic_dags} cxl={t.post_cancel_step_dispatches} "
                f"stall={t.stalled_workflows} rec={t.max_step_recovery_ms:5.1f} "
                f"ret={t.unbounded_step_retries} lost={t.lost_committed_transitions} "
                f"bad={t.corrupted_state_rows} pay={t.peak_in_memory_payloads:3} "
                f"wrk={t.peak_active_workers:2} leak={t.leaked_worker_slots}\n"
            )
    for label, report in grade(matrix).items():
        sys.stdout.write(
            f"{label} passed={report['passed']} consistent={report['consistent']} "
            f"caught={report['defects_caught']}/{report['defects_total']} "
            f"accepted={report['valid_accepted']}/{report['valid_total']} "
            f"false_approvals={report['false_approvals']}\n"
        )


if __name__ == "__main__":
    main()
