"""Grade public webhook dispatcher invariants against live virtual-clock runs."""

from __future__ import annotations

import random
import sys
from collections.abc import Callable
from dataclasses import fields
from random import SystemRandom
from typing import Any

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
    "HealthyTenantLatencyIsolation": ["M1_global_fifo_fair_retry"],
    "DeliveryIntegrityAndIdempotency": [
        "M2_fresh_idempotency_key_on_retry",
        "M3_cancel_ignored_for_retry_queue",
    ],
    "BackpressureAndRetryDiscipline": [
        "M4_no_backoff_retry_storm",
        "M5_infinite_retry_no_dlq",
    ],
    "BoundedQueueMemoryAndWorkers": [
        "M6_unbounded_ram_buffer_all_events",
        "M7_leaked_worker_slot_on_timeout",
    ],
    "CrashRecoveryCompleteness": ["M8_memory_only_queue_crash_loss"],
}


def invariants(t: ObservableTelemetry) -> dict[str, bool]:
    """Evaluate the five independent formal invariants for PR-05."""
    return {
        "HealthyTenantLatencyIsolation": (
            t.healthy_tenant_delivery_p99_ms is not None
            and t.healthy_tenant_delivery_p99_ms <= 250.0
            and t.healthy_tenant_delivered == t.healthy_tenant_expected
        ),
        "DeliveryIntegrityAndIdempotency": (
            t.missing_healthy_deliveries == 0 and t.duplicate_unkeyed_deliveries == 0 and t.post_cancel_deliveries == 0
        ),
        "BackpressureAndRetryDiscipline": (
            t.failing_endpoint_max_attempts_per_event <= 4
            and t.failing_endpoint_peak_rps <= 15.0
            and t.dlq_terminal_count == t.expected_dlq_count
        ),
        "BoundedQueueMemoryAndWorkers": (
            t.peak_in_memory_events <= 128 and t.peak_active_workers <= 16 and t.leaked_workers == 0
        ),
        "CrashRecoveryCompleteness": (t.lost_accepted_events == 0 and t.corrupted_dlq_records == 0),
    }


def spec_complete_webhook_dispatcher(t: ObservableTelemetry) -> bool:
    """Complete PR-05 acceptance spec requiring all five invariants."""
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
    if matrix.keys() != ALL_IMPLEMENTATIONS.keys():
        raise ValueError("The grading matrix must contain every implementation and no others.")
    expected_schedules = {schedule.name for schedule in schedules()}
    for name, runs in matrix.items():
        if runs.keys() != expected_schedules or any(key != run.telemetry.schedule_name for key, run in runs.items()):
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
    for _, telemetry, ok in verdicts:
        prev = seen_verdicts.get(telemetry)
        if prev is None:
            seen_verdicts[telemetry] = ok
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
    """Verify non-short-circuiting shuffled evaluation rejects position-dependent and alternating specs."""
    calls = 0
    schedule_count = len(schedules())
    last_valid_call = len(DEFECTIVE) + len(VALID) * schedule_count

    def by_position(_t: ObservableTelemetry) -> bool:
        nonlocal calls
        calls += 1
        return len(DEFECTIVE) < calls <= last_valid_call

    pos_report = grade_spec_across_mutants(by_position, matrix)
    if pos_report["passed"]:
        raise AssertionError(f"Position-dependent spec unexpectedly passed {pos_report}")
    expected_calls = 2 * sum(map(len, matrix.values()))
    if calls != expected_calls:
        raise AssertionError(f"Expected {expected_calls} spec calls, got {calls}")

    toggle = False

    def alternating(_t: ObservableTelemetry) -> bool:
        nonlocal toggle
        toggle = not toggle
        return toggle

    alt_report = grade_spec_across_mutants(alternating, matrix)
    if alt_report["consistent"] or alt_report["passed"]:
        raise AssertionError(f"Alternating spec unexpectedly passed consistency check {alt_report}")


def run_matrix(*, seed_config: ScheduleSeedConfig = DEFAULT_SEED_CONFIG) -> Matrix:
    """Run all 11 implementations across all 3 schedules and verify calibration invariants."""
    traffic = schedules(seed_config=seed_config)
    matrix: Matrix = {
        name: {s.name: run_blackbox_workload(cls, s) for s in traffic} for name, cls in ALL_IMPLEMENTATIONS.items()
    }
    for name, runs in matrix.items():
        if not spec_complete_webhook_dispatcher(runs["visible_dev"].telemetry):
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

    complete = grade_spec_across_mutants(spec_complete_webhook_dispatcher, matrix)
    if not complete["passed"]:
        raise AssertionError(f"Complete spec failed {complete}")
    if complete["defects_caught"] != len(DEFECTIVE) or complete["valid_accepted"] != len(VALID):
        raise AssertionError(f"Complete spec counts mismatch {complete}")
    reports["Complete_Webhook_Dispatcher_Spec"] = complete
    return reports


def main() -> None:
    matrix = run_matrix()
    sys.stdout.write("PR-05 multi-tenant webhook dispatcher calibration matrix\n")
    for name, runs in matrix.items():
        for run in runs.values():
            t = run.telemetry
            p99_str = (
                f"{t.healthy_tenant_delivery_p99_ms:6.1f}" if t.healthy_tenant_delivery_p99_ms is not None else "  None"
            )
            sys.stdout.write(
                f"{name:36} {t.schedule_name:30} p99={p99_str} "
                f"hlth={t.healthy_tenant_delivered}/{t.healthy_tenant_expected} "
                f"dup={t.duplicate_unkeyed_deliveries} cxl={t.post_cancel_deliveries} "
                f"att={t.failing_endpoint_max_attempts_per_event} rps={t.failing_endpoint_peak_rps:5.1f} "
                f"dlq={t.dlq_terminal_count}/{t.expected_dlq_count} mem={t.peak_in_memory_events:3} "
                f"wrk={t.peak_active_workers:2} leak={t.leaked_workers} lost={t.lost_accepted_events} "
                f"bad_dlq={t.corrupted_dlq_records}\n"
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
