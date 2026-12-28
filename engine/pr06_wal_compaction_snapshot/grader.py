"""Grade public storage compaction invariants against real on-disk engine runs."""

from __future__ import annotations

import random
import sys
from collections.abc import Callable
from dataclasses import fields
from random import SystemRandom
from typing import Any

from .implementations import ALL_IMPLEMENTATIONS, DEFECTIVE, VALID
from .workload import (
    ObservableTelemetry,
    ScheduleSeedConfig,
    WorkloadRun,
    run_blackbox_workload,
    schedules,
)

type LearnerSpec = Callable[[ObservableTelemetry], bool]
type Matrix = dict[str, dict[str, WorkloadRun]]

EXPECTED_ABLATION_FALSE_APPROVALS: dict[str, list[str]] = {
    "SnapshotAndTombstoneCorrectness": [
        "M1_premature_tombstone_drop",
        "M2_compaction_drops_pinned_snapshot_versions",
    ],
    "CrashDurabilityAndRecovery": [
        "M3_inplace_manifest_unchecksummed_wal",
    ],
    "SpaceAndWriteAmplificationBound": [
        "M4_eager_full_rewrite_write_amp",
    ],
    "ReadLatencyAndOpenFileBound": [
        "M5_lazy_no_l0_compaction_read_amp",
        "M6_leaked_sst_fd_on_snapshot_close",
    ],
    "CompactionLivenessAndNoStall": [
        "M7_global_lock_compaction_stall",
    ],
}


def invariants(t: ObservableTelemetry) -> dict[str, bool]:
    """Evaluate the five independent formal invariants on one label-free telemetry record."""
    return {
        "SnapshotAndTombstoneCorrectness": (
            t.resurrected_keys == 0 and t.snapshot_read_mismatches == 0 and t.latest_read_mismatches == 0
        ),
        "CrashDurabilityAndRecovery": (
            t.lost_committed_writes == 0 and t.corrupted_reads == 0 and t.recovery_succeeded is True
        ),
        "SpaceAndWriteAmplificationBound": (t.final_live_disk_ratio <= 1.6 and t.write_amplification <= 6.0),
        "ReadLatencyAndOpenFileBound": (
            t.max_tables_probed_per_get <= 5 and t.peak_open_fds <= 12 and t.leaked_fds == 0
        ),
        "CompactionLivenessAndNoStall": (
            t.stalled_ops == 0 and t.orphan_sst_files_after_gc == 0 and t.elapsed_virtual_ms <= 4000.0
        ),
    }


def spec_complete_storage_compaction(t: ObservableTelemetry) -> bool:
    """Complete reference acceptance specification requiring all five invariants."""
    return all(invariants(t).values())


def without(check: str) -> LearnerSpec:
    """Return an ablated specification omitting one named invariant."""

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
    """Evaluate every implementation and schedule twice in shuffled order without short-circuiting."""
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
    for _, telemetry, accepted in verdicts:
        prev = seen_verdicts.get(telemetry)
        if prev is None:
            seen_verdicts[telemetry] = accepted
        elif prev != accepted:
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
    """Verify duplicated shuffled evaluation catches position-dependent and alternating specs."""
    calls = 0
    last_valid_call = len(DEFECTIVE) + len(VALID) * len(schedules())

    def by_position(_t: ObservableTelemetry) -> bool:
        nonlocal calls
        calls += 1
        return len(DEFECTIVE) < calls <= last_valid_call

    pos_report = grade_spec_across_mutants(by_position, matrix)
    if pos_report["passed"]:
        raise AssertionError(f"Position-dependent spec unexpectedly passed {pos_report}.")
    expected_calls = 2 * sum(map(len, matrix.values()))
    if calls != expected_calls:
        raise AssertionError(f"Expected {expected_calls} spec calls, observed {calls}.")

    toggle = False

    def alternating(_t: ObservableTelemetry) -> bool:
        nonlocal toggle
        toggle = not toggle
        return toggle

    alt_report = grade_spec_across_mutants(alternating, matrix)
    if alt_report["consistent"] or alt_report["passed"]:
        raise AssertionError(f"Alternating spec was not rejected as inconsistent {alt_report}.")


def run_matrix(*, seed_config: ScheduleSeedConfig | None = None) -> Matrix:
    """Execute all 11 implementations across all 3 schedules and return the full matrix."""
    cfg = seed_config if seed_config is not None else ScheduleSeedConfig()
    active_schedules = schedules()
    matrix: Matrix = {
        name: {sched.name: run_blackbox_workload(cls, sched, seed_config=cfg) for sched in active_schedules}
        for name, cls in ALL_IMPLEMENTATIONS.items()
    }
    return matrix


def grade(matrix: Matrix) -> dict[str, dict[str, Any]]:
    """Verify label-free telemetry, anti-gaming checks, all five ablations, and complete spec."""
    telemetry_fields = {f.name for f in fields(ObservableTelemetry)}
    forbidden = {"impl_name", "expected_safe", "mutant", "ground_truth"}
    if forbidden.intersection(telemetry_fields):
        raise AssertionError("ObservableTelemetry must remain strictly label-free.")

    check_call_counting(matrix)
    sample_inv = invariants(matrix["M0_buggy_ai_pr"]["visible_dev"].telemetry)
    if EXPECTED_ABLATION_FALSE_APPROVALS.keys() != sample_inv.keys():
        raise AssertionError("Ablation targets do not match invariant names.")

    reports: dict[str, dict[str, Any]] = {}
    for check_name, expected_missed in EXPECTED_ABLATION_FALSE_APPROVALS.items():
        report = grade_spec_across_mutants(without(check_name), matrix)
        if not report["consistent"] or report["passed"] or report["false_rejections"]:
            raise AssertionError(f"Ablation_No{check_name} calibration failed {report}.")
        if report["false_approvals"] != expected_missed:
            raise AssertionError(
                f"Ablation_No{check_name} expected false approvals {expected_missed}, got {report['false_approvals']}."
            )
        reports["Ablation_No" + check_name] = report

    complete = grade_spec_across_mutants(spec_complete_storage_compaction, matrix)
    if not complete["passed"]:
        raise AssertionError(f"Complete_Storage_Compaction_Spec failed {complete}.")
    if complete["defects_caught"] != len(DEFECTIVE) or complete["valid_accepted"] != len(VALID):
        raise AssertionError(f"Complete spec counts mismatched {complete}.")
    reports["Complete_Storage_Compaction_Spec"] = complete
    return reports


def main() -> None:
    matrix = run_matrix()
    sys.stdout.write("PR-06 storage compaction telemetry matrix\n")
    for name, runs in matrix.items():
        for run in runs.values():
            t = run.telemetry
            sys.stdout.write(
                f"{name:44} {t.schedule_name:34} "
                f"res={t.resurrected_keys:3d} snap={t.snapshot_read_mismatches:3d} "
                f"lat={t.latest_read_mismatches:3d} lost={t.lost_committed_writes:3d} "
                f"cor={t.corrupted_reads:2d} rec={int(t.recovery_succeeded)} "
                f"disk={t.final_live_disk_ratio:5.2f} wa={t.write_amplification:5.2f} "
                f"prb={t.max_tables_probed_per_get:2d} fd={t.peak_open_fds:2d}/{t.leaked_fds:2d} "
                f"stl={t.stalled_ops:2d} orp={t.orphan_sst_files_after_gc:2d} "
                f"ms={t.elapsed_virtual_ms:7.1f}\n"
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
