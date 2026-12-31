"""Grade PR-04 fenced-lease invariants across valid architectures and defective mutants."""

from __future__ import annotations

import random
import sys
from collections.abc import Callable
from dataclasses import asdict
from typing import Any

from engine.spec_grading import audit_matrix_grader as _audit_matrix_grader
from engine.spec_grading import check_call_counting as _check_call_counting
from engine.spec_grading import grade_spec_matrix as _grade_spec_matrix
from engine.spec_grading import make_ablated_spec as _make_ablated_spec

from .implementations import ALL_IMPLEMENTATIONS, DEFECTIVE, VALID
from .workload import ObservableTelemetry, Run, ScheduleSeedConfig, run_blackbox_workload, schedules

type LearnerSpec = Callable[[ObservableTelemetry], bool]
type Matrix = dict[str, dict[str, Run]]

MAX_UNAVAILABLE_MS = 3_000.0
MAX_LOCK_RPC_AMPLIFICATION = 4.0
MAX_PEAK_MEMORY_BYTES = 262_144
ABLATION_TARGETS: dict[str, list[str]] = {
    "MutualExclusionSafety": ["M9_dual_leader_idempotent_overlap"],
    "MonotonicStateIntegrity": ["M4_unflushed_ack_before_durable_commit"],
    "FailoverLiveness": ["M7_long_ttl_slow_failover"],
    "BoundedLeaseChurn": ["M6_aggressive_short_ttl_churn"],
    "ResourceAndSessionCleanup": ["M8_leaked_lease_and_unbounded_queue"],
}


def invariants(t: ObservableTelemetry) -> dict[str, bool]:
    """Evaluate the five formal PR-04 invariants from label-free observables."""
    return {
        "MutualExclusionSafety": (
            t.stale_fence_writes == 0 and t.overlapping_active_writes == 0 and t.lost_committed_writes == 0
        ),
        "MonotonicStateIntegrity": (
            t.corrupted_records == 0
            and t.history_linearizable is True
            and t.committed_ops_matched == t.expected_durable_ops
        ),
        "FailoverLiveness": (
            t.max_unavailable_ms <= MAX_UNAVAILABLE_MS
            and t.completed_jobs == t.expected_jobs
            and t.unbounded_retries == 0
        ),
        "BoundedLeaseChurn": (t.spurious_evictions == 0 and t.lock_rpc_amplification <= MAX_LOCK_RPC_AMPLIFICATION),
        "ResourceAndSessionCleanup": (
            t.zombie_held_leases == 0 and t.dangling_inflight_ops == 0 and t.peak_memory_bytes <= MAX_PEAK_MEMORY_BYTES
        ),
    }


def spec_complete_fenced_lease(t: ObservableTelemetry) -> bool:
    return all(invariants(t).values())


def without(check: str) -> LearnerSpec:
    return _make_ablated_spec(invariants, check)


def grade_spec_across_mutants(
    spec: LearnerSpec,
    matrix: Matrix,
    *,
    rng: random.Random | None = None,
) -> dict[str, Any]:
    """Evaluate every observation twice in shuffled order without short-circuiting."""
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
    _check_call_counting(
        matrix,
        defective_count=len(DEFECTIVE),
        valid_count=len(VALID),
        schedule_count=len(schedules()),
        grade_fn=grade_spec_across_mutants,
    )


def grade(matrix: Matrix) -> dict[str, dict[str, Any]]:
    return _audit_matrix_grader(
        matrix,
        telemetry_cls=ObservableTelemetry,
        invariants_fn=invariants,
        complete_spec=spec_complete_fenced_lease,
        complete_spec_name="Complete_Fenced_Lease_Spec",
        ablation_targets=ABLATION_TARGETS,
        grade_fn=grade_spec_across_mutants,
        defective_count=len(DEFECTIVE),
        valid_count=len(VALID),
        schedule_count=len(schedules()),
    )


def run_matrix(*, seed_config: ScheduleSeedConfig | None = None) -> Matrix:
    traffic = schedules(seed_config)
    matrix: Matrix = {
        name: {sched.name: run_blackbox_workload(cls, sched) for sched in traffic}
        for name, cls in ALL_IMPLEMENTATIONS.items()
    }

    for impl_name in ALL_IMPLEMENTATIONS:
        vis = matrix[impl_name]["visible_dev"].telemetry
        assert spec_complete_fenced_lease(vis), (impl_name, vis, invariants(vis))

    for valid_name in VALID:
        for sched_name, run in matrix[valid_name].items():
            assert spec_complete_fenced_lease(run.telemetry), (valid_name, sched_name, run.telemetry)

    return matrix


def export_replay_fixture(*, seed_config: ScheduleSeedConfig | None = None) -> dict[str, Any]:
    matrix = run_matrix(seed_config=seed_config)
    reports = grade(matrix)
    telemetry = {name: {key: asdict(run.telemetry) for key, run in runs.items()} for name, runs in matrix.items()}
    return {
        "scenario_id": "PR-04",
        "mutant_telemetry_matrix": telemetry,
        "ablation_report": reports,
        "architecture_comparison": {name: telemetry[name] for name in VALID},
    }


def main() -> None:
    matrix = run_matrix()
    sys.stdout.write("PR-04 fenced lease lock manager calibration\n")
    for name, runs in matrix.items():
        for run in runs.values():
            t = run.telemetry
            sys.stdout.write(
                f"{name:40} {t.schedule_name:28} stale={t.stale_fence_writes} "
                f"overlap={t.overlapping_active_writes} lost={t.lost_committed_writes} "
                f"corrupt={t.corrupted_records} lin={int(t.history_linearizable)} "
                f"unavail={t.max_unavailable_ms:7.1f} retries={t.unbounded_retries} "
                f"evict={t.spurious_evictions} amp={t.lock_rpc_amplification:5.2f} "
                f"zombie={t.zombie_held_leases} dang={t.dangling_inflight_ops} "
                f"mem={t.peak_memory_bytes}\n"
            )
    for label, report in grade(matrix).items():
        sys.stdout.write(
            f"{label}: passed={report['passed']} consistent={report['consistent']} "
            f"caught={report['defects_caught']}/{report['defects_total']} "
            f"accepted={report['valid_accepted']}/{report['valid_total']} "
            f"false_approvals={report['false_approvals']}\n"
        )


if __name__ == "__main__":
    main()
