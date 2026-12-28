"""Shared duplicate-telemetry replay (PR-01..PR-06) and call-counting checks (PR-02, PR-04, PR-05, PR-06)."""

from __future__ import annotations

import random
import secrets
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol


class _HasTelemetry[T](Protocol):
    @property
    def telemetry(self) -> T: ...


class _HasScheduleName(Protocol):
    @property
    def schedule_name(self) -> str: ...


class _HasExpectedSafeAndTelemetry[T](_HasTelemetry[T], Protocol):
    @property
    def expected_safe(self) -> bool: ...


@dataclass(frozen=True)
class MutationGradeReport:
    """Result of grading one learner invariant spec against all mutants and valid architectures."""

    spec_name: str
    passed: bool
    defects_caught: int
    defects_total: int
    valid_accepted: int
    valid_total: int
    false_approvals: tuple[str, ...]
    false_rejections: tuple[str, ...]
    consistent: bool = True


def _evaluate_duplicated_shuffled[T](
    base_observations: list[tuple[str, T]],
    spec_fn: Callable[[T], bool],
    *,
    rng: random.Random | None = None,
) -> tuple[list[tuple[str, T, bool]], bool]:
    """Evaluate every observation twice in shuffled order without short-circuiting."""
    eval_items = base_observations + base_observations
    shuffler = rng if rng is not None else secrets.SystemRandom()
    shuffler.shuffle(eval_items)

    verdicts: list[tuple[str, T, bool]] = []
    for impl_name, telemetry in eval_items:
        # Pass strictly leak-free telemetry (zero impl_name / expected_safe).
        raw_verdict = spec_fn(telemetry)
        if not isinstance(raw_verdict, bool):
            raise TypeError(f"Spec must return bool, got {type(raw_verdict).__name__}")
        verdicts.append((impl_name, telemetry, raw_verdict))

    # Check consistency after all calls finish so in-place mutation via object.__setattr__
    # between calls cannot evade duplicate-replay detection by changing the dict hash mid-loop.
    seen_verdicts: dict[T, bool] = {}
    consistent = True
    for _, telemetry, accepted in verdicts:
        prev = seen_verdicts.get(telemetry)
        if prev is None:
            seen_verdicts[telemetry] = accepted
        elif prev != accepted:
            consistent = False

    return verdicts, consistent


def grade_spec_across_mutants[T](
    spec_name: str,
    spec_fn: Callable[[T], bool],
    runs_by_impl: Mapping[str, Sequence[_HasExpectedSafeAndTelemetry[T]]],
    *,
    rng: random.Random | None = None,
) -> MutationGradeReport:
    """Evaluate every `(impl, schedule)` run twice in shuffled order and return a `MutationGradeReport`."""
    base_observations = [(impl_name, run.telemetry) for impl_name, runs in runs_by_impl.items() for run in runs]
    verdicts, consistent = _evaluate_duplicated_shuffled(base_observations, spec_fn, rng=rng)

    verdicts_by_impl: dict[str, list[bool]] = {impl_name: [] for impl_name in runs_by_impl}
    for impl_name, _, accepted in verdicts:
        verdicts_by_impl[impl_name].append(accepted)

    false_approvals: list[str] = []
    false_rejections: list[str] = []
    defects_caught = 0
    defects_total = 0
    valid_accepted = 0
    valid_total = 0

    for impl_name, runs in runs_by_impl.items():
        expected_safe = runs[0].expected_safe
        spec_approves = all(verdicts_by_impl[impl_name])
        if expected_safe:
            valid_total += 1
            if spec_approves:
                valid_accepted += 1
            else:
                false_rejections.append(impl_name)
        else:
            defects_total += 1
            if not spec_approves:
                defects_caught += 1
            else:
                false_approvals.append(impl_name)

    return MutationGradeReport(
        spec_name=spec_name,
        passed=consistent and (not false_approvals) and (not false_rejections),
        defects_caught=defects_caught,
        defects_total=defects_total,
        valid_accepted=valid_accepted,
        valid_total=valid_total,
        false_approvals=tuple(false_approvals),
        false_rejections=tuple(false_rejections),
        consistent=consistent,
    )


def grade_spec_matrix[T: _HasScheduleName](
    spec: Callable[[T], bool],
    matrix: Mapping[str, Mapping[str, _HasTelemetry[T]]],
    *,
    all_implementations: Mapping[str, Any],
    defective: Mapping[str, Any],
    valid: Mapping[str, Any],
    expected_schedules: set[str],
    rng: random.Random | None = None,
) -> dict[str, Any]:
    """Validate and grade a scenario `(impl -> schedule -> Run)` matrix twice in shuffled order."""
    if matrix.keys() != all_implementations.keys():
        raise ValueError("The grading matrix must contain every implementation and no others.")
    for name, runs in matrix.items():
        if runs.keys() != expected_schedules or any(key != run.telemetry.schedule_name for key, run in runs.items()):
            raise ValueError(f"Missing or mismatched schedules for {name}.")

    base_observations = [(name, run.telemetry) for name, runs in matrix.items() for run in runs.values()]
    verdicts, consistent = _evaluate_duplicated_shuffled(base_observations, spec, rng=rng)

    approved = matrix.keys() - {name for name, _, accepted in verdicts if not accepted}
    missed = sorted(approved.intersection(defective))
    rejected = sorted(valid.keys() - approved)
    return {
        "passed": consistent and not missed and not rejected,
        "consistent": consistent,
        "defects_caught": len(defective) - len(missed),
        "defects_total": len(defective),
        "valid_accepted": len(valid) - len(rejected),
        "valid_total": len(valid),
        "false_approvals": missed,
        "false_rejections": rejected,
    }


def check_call_counting[T](
    matrix: Mapping[str, Mapping[str, Any]],
    *,
    defective_count: int,
    valid_count: int,
    schedule_count: int,
    grade_fn: Callable[[Callable[[T], bool], Any], dict[str, Any]],
) -> None:
    """Verify duplicated shuffled evaluation catches position-dependent and alternating specs."""
    calls = 0
    last_valid_call = defective_count + valid_count * schedule_count

    def by_position(_t: T) -> bool:
        nonlocal calls
        calls += 1
        return defective_count < calls <= last_valid_call

    pos_report = grade_fn(by_position, matrix)
    if pos_report["passed"]:
        raise AssertionError(f"Position-dependent spec unexpectedly passed {pos_report}.")
    expected_calls = 2 * sum(map(len, matrix.values()))
    if calls != expected_calls:
        raise AssertionError(f"Expected {expected_calls} spec calls, got {calls}.")

    toggle = False

    def alternating(_t: T) -> bool:
        nonlocal toggle
        toggle = not toggle
        return toggle

    alt_report = grade_fn(alternating, matrix)
    if alt_report["consistent"] or alt_report["passed"]:
        raise AssertionError(f"Alternating spec was not rejected as inconsistent {alt_report}.")
