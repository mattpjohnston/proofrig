"""Grade PR-04 fenced-lease invariants across valid architectures and defective mutants."""

from __future__ import annotations

import random
import sys
from collections.abc import Callable
from dataclasses import asdict, fields
from random import SystemRandom
from typing import Any

from .implementations import ALL_IMPLEMENTATIONS, DEFECTIVE, VALID
from .workload import ObservableTelemetry, Run, ScheduleSeedConfig, run_blackbox_workload, schedules

type LearnerSpec = Callable[[ObservableTelemetry], bool]
type Matrix = dict[str, dict[str, Run]]

MAX_UNAVAILABLE_MS = 3_000.0
MAX_LOCK_RPC_AMPLIFICATION = 4.0
MAX_PEAK_MEMORY_BYTES = 262_144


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
    """Evaluate every observation twice in shuffled order without short-circuiting."""
    if matrix.keys() != ALL_IMPLEMENTATIONS.keys():
        raise ValueError("The grading matrix must contain every implementation and no others.")
    expected = {schedule.name for schedule in schedules()}
    for name, runs in matrix.items():
        if runs.keys() != expected or any(key != run.telemetry.schedule_name for key, run in runs.items()):
            raise ValueError(f"Missing or mismatched schedules for {name}.")

    base_observations = [(name, run.telemetry) for name, runs in matrix.items() for run in runs.values()]
    observations = base_observations + base_observations
    shuffler = rng if rng is not None else SystemRandom()
    shuffler.shuffle(observations)

    verdicts: list[tuple[str, ObservableTelemetry, bool]] = []
    for name, telemetry in observations:
        raw_verdict = spec(telemetry)
        if not isinstance(raw_verdict, bool):
            raise TypeError(f"Spec must return bool, got {type(raw_verdict).__name__}")
        verdicts.append((name, telemetry, raw_verdict))

    approved = matrix.keys() - {name for name, _, accepted in verdicts if not accepted}
    seen_verdicts: dict[ObservableTelemetry, bool] = {}
    consistent = True
    for _, t, ok in verdicts:
        prev = seen_verdicts.get(t)
        if prev is None:
            seen_verdicts[t] = ok
        elif prev != ok:
            consistent = False

    missed = sorted(approved.intersection(DEFECTIVE))
    rejected = sorted(VALID.keys() - approved)
    return {
        "passed": consistent and not missed and not rejected,
        "consistent": consistent,
        "defects_caught": len(DEFECTIVE) - len(missed),
        "defects_total": len(DEFECTIVE),
        "valid_accepted": len(VALID) - len(rejected),
        "valid_total": len(VALID),
        "false_approvals": missed,
        "false_rejections": rejected,
    }


def check_call_counting(matrix: Matrix) -> None:
    calls = 0
    last_valid_call = len(DEFECTIVE) + len(VALID) * len(schedules())

    def by_position(_t: ObservableTelemetry) -> bool:
        nonlocal calls
        calls += 1
        return len(DEFECTIVE) < calls <= last_valid_call

    report = grade_spec_across_mutants(by_position, matrix)
    assert not report["passed"], report
    assert calls == 2 * sum(map(len, matrix.values()))

    toggle = False

    def alternating(_t: ObservableTelemetry) -> bool:
        nonlocal toggle
        toggle = not toggle
        return toggle

    alt_report = grade_spec_across_mutants(alternating, matrix)
    assert not alt_report["consistent"], alt_report
    assert not alt_report["passed"], alt_report


def grade(matrix: Matrix) -> dict[str, dict[str, Any]]:
    assert not {"impl_name", "expected_safe"}.intersection(f.name for f in fields(ObservableTelemetry))
    check_call_counting(matrix)
    targets = {
        "MutualExclusionSafety": ["M9_dual_leader_idempotent_overlap"],
        "MonotonicStateIntegrity": ["M4_unflushed_ack_before_durable_commit"],
        "FailoverLiveness": ["M7_long_ttl_slow_failover"],
        "BoundedLeaseChurn": ["M6_aggressive_short_ttl_churn"],
        "ResourceAndSessionCleanup": ["M8_leaked_lease_and_unbounded_queue"],
    }
    assert targets.keys() == invariants(matrix["M0_buggy_ai_pr"]["visible_dev"].telemetry).keys()

    reports: dict[str, dict[str, Any]] = {}
    for check, expected_approvals in targets.items():
        report = grade_spec_across_mutants(without(check), matrix)
        assert report["consistent"], report
        assert not report["passed"], report
        assert report["false_approvals"] == expected_approvals, (check, report)
        assert not report["false_rejections"], report
        reports["Ablation_No" + check] = report

    complete = grade_spec_across_mutants(spec_complete_fenced_lease, matrix)
    assert complete["consistent"], complete
    assert complete["passed"], complete
    assert complete["defects_caught"] == len(DEFECTIVE), complete
    assert complete["valid_accepted"] == len(VALID), complete
    reports["Complete_Fenced_Lease_Spec"] = complete
    return reports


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
