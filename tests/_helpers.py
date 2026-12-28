"""Shared assertion helpers for ProofRig test suites."""

from __future__ import annotations

from typing import Any


def assert_schedule_invariants_consistent(schedules: list[dict[str, Any]]) -> None:
    """Assert each schedule report has a non-empty bool invariant map matching its `passed` flag."""
    assert schedules
    for sched in schedules:
        invs = sched.get("invariants")
        assert isinstance(invs, dict), sched
        assert invs, sched
        assert all(isinstance(k, str) and isinstance(v, bool) for k, v in invs.items()), invs
        assert all(invs.values()) is bool(sched["passed"]), (sched["schedule"], sched["passed"], invs)
