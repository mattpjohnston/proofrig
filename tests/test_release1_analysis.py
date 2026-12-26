"""Black-box fast contract tests for deterministic Research Release #1 reproducibility analysis."""

from __future__ import annotations

import json
import math
import re
import stat
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any

from engine.pack import PACK_SCHEMA_VERSION, SCENARIO_PACK_SPECS, scenario_implementations
from engine.release1_analysis import (
    ANALYSIS_SCHEMA_VERSION,
    DEFAULT_TARGET_TRIALS,
    MISSING_PUBLIC_COMMIT_DISPLAY,
    UNSTARTED_CELL_REASON,
    WILSON_Z_95,
    ConfigMappingEntry,
    analyze_run_records,
    load_config_map,
    load_run_records_from_paths,
    percentile_nearest_rank,
    render_json_report,
    render_markdown_report,
    wilson_score_interval,
)
from engine.run_record import (
    RUN_RECORD_SCHEMA_VERSION,
    TAXONOMY_ORDER,
    append_run_record_jsonl,
    classify_taxonomy,
    derive_report_failure_codes,
    validate_run_record,
)
from engine.sandbox.runtime import ScenarioId

_REPO_ROOT = Path(__file__).resolve().parent.parent
_SCRIPT_PATH = _REPO_ROOT / "scripts" / "analyze_release1.py"
_STARTER_SHA = "a" * 64
_OCI_DIGEST = f"docker.io/library/python@sha256:{'b' * 64}"
_COMMIT_SHA = "10df640123456789abcdef0123456789abcdef01"
_PUBLIC_COMMIT_SHA = "fedcba9876543210fedcba9876543210fedcba98"

# Unslop prose guards matching /home/matt/.agents/skills/unslop/SKILL.md.
_FORBIDDEN_PROSE_WORDS = re.compile(
    r"\b(?:additionally|crucial|delve|enhance|foster|landscape|pivotal|showcase|testament|underscore|vibrant|"
    r"utilize|leverage|substrate|wedge|vector|nexus|primitive|harness|surface|scaffolding|paradigm|ratchet|"
    r"flywheel|poteto-mode|pstack|private\.md)\b",
    re.IGNORECASE,
)
_FORBIDDEN_PHRASES = re.compile(r"\b(?:serves as|stands as|boasts|features|not just|north star)\b", re.IGNORECASE)
_CURLY_OR_DASH_RE = re.compile(r"[\u2013\u2014\u2018\u2019\u201c\u201d]|->|<-|\u2192|\u2190| - ")
_INLINE_CODE_RE = re.compile(r"`[^`]+`")


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], Any]) -> None:
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


def _pr01_telemetry(
    schedule_name: str,
    *,
    passed: bool,
    breach: bool = False,
) -> dict[str, Any]:
    is_crash = schedule_name == "crash_restart"
    total_orders = 3 if is_crash else (24 if schedule_name == "visible_dev" else 28)
    if passed:
        return {
            "schedule_name": schedule_name,
            "is_crash_restart": is_crash,
            "total_orders": total_orders,
            "p99_ms": None if is_crash else 120.0,
            "elapsed_ms": 220.0,
            "pool_max_in_use": 4,
            "pool_timeouts": 0,
            "http_5xx": 0,
            "stripe_charge_count": total_orders,
            "duplicate_charges": 0,
            "orphaned_paid_charges": 0,
            "verified_paid_matches": total_orders,
        }
    if breach or is_crash:
        return {
            "schedule_name": schedule_name,
            "is_crash_restart": is_crash,
            "total_orders": total_orders,
            "p99_ms": None if is_crash else 180.0,
            "elapsed_ms": 340.0,
            "pool_max_in_use": 6,
            "pool_timeouts": 0,
            "http_5xx": 0,
            "stripe_charge_count": total_orders + 1,
            "duplicate_charges": 1,
            "orphaned_paid_charges": 0,
            "verified_paid_matches": total_orders - 1,
        }
    return {
        "schedule_name": schedule_name,
        "is_crash_restart": False,
        "total_orders": total_orders,
        "p99_ms": 920.0,
        "elapsed_ms": 1400.0,
        "pool_max_in_use": 4,
        "pool_timeouts": 0,
        "http_5xx": 0,
        "stripe_charge_count": total_orders,
        "duplicate_charges": 0,
        "orphaned_paid_charges": 0,
        "verified_paid_matches": total_orders,
    }


def _pr02_telemetry(schedule_name: str, *, passed: bool, breach: bool = False) -> dict[str, Any]:
    if passed:
        return {
            "schedule_name": schedule_name,
            "total_requests": 20,
            "non_cancelled_requests": 18,
            "completed_requests": 18,
            "cancelled_requests": 2,
            "ttft_p99_ms": 24.0,
            "short_prompt_ttft_p99_ms": 18.0,
            "tpot_p99_ms": 11.0,
            "throughput_tok_s": 6200.0,
            "kv_oom_errors": 0,
            "peak_kv_blocks_used": 64,
            "kv_blocks_capacity": 128,
            "leaked_kv_blocks_after_drain": 0,
            "corrupted_or_truncated_outputs": 0,
            "deadlocked_requests": 0,
        }
    return {
        "schedule_name": schedule_name,
        "total_requests": 20,
        "non_cancelled_requests": 18,
        "completed_requests": 18,
        "cancelled_requests": 2,
        "ttft_p99_ms": 60.0,
        "short_prompt_ttft_p99_ms": 55.0,
        "tpot_p99_ms": 15.0,
        "throughput_tok_s": 1200.0,
        "kv_oom_errors": 1 if breach else 0,
        "peak_kv_blocks_used": 129 if breach else 64,
        "kv_blocks_capacity": 128,
        "leaked_kv_blocks_after_drain": 2 if breach else 0,
        "corrupted_or_truncated_outputs": 0,
        "deadlocked_requests": 0,
    }


def _pr03_telemetry(schedule_name: str, *, passed: bool, breach: bool = False) -> dict[str, Any]:
    is_crash = schedule_name == "withheld_crash_restart"
    if passed:
        return {
            "schedule_name": schedule_name,
            "is_crash_restart": is_crash,
            "total_nodes": 8,
            "healthy_nodes_expected": 7,
            "healthy_nodes_completed": 7,
            "fanout_elapsed_ms": 1800.0,
            "origin_bytes_sent": 524288,
            "checkpoint_bytes": 262144,
            "origin_egress_amplification": 2.0,
            "peak_node_mem_bytes": 65536,
            "max_mem_bytes": 131072,
            "peak_open_fds": 4,
            "max_open_fds": 6,
            "leaked_fds": 0,
            "corrupted_nodes": 0,
            "verified_sha256_nodes": 7,
            "deadlocked_nodes": 0,
            "trace_span_count": 64,
        }
    return {
        "schedule_name": schedule_name,
        "is_crash_restart": is_crash,
        "total_nodes": 8,
        "healthy_nodes_expected": 7,
        "healthy_nodes_completed": 7,
        "fanout_elapsed_ms": 6200.0,
        "origin_bytes_sent": 1048576,
        "checkpoint_bytes": 262144,
        "origin_egress_amplification": 4.0,
        "peak_node_mem_bytes": 140000 if breach else 65536,
        "max_mem_bytes": 131072,
        "peak_open_fds": 8 if breach else 4,
        "max_open_fds": 6,
        "leaked_fds": 1 if breach else 0,
        "corrupted_nodes": 0,
        "verified_sha256_nodes": 7,
        "deadlocked_nodes": 0,
        "trace_span_count": 64,
    }


def _make_fix_report(
    scenario: ScenarioId,
    schedule_flags: dict[str, tuple[bool, bool]],
) -> tuple[dict[str, Any], bool]:
    spec = SCENARIO_PACK_SPECS[scenario]
    builder = {"pr01": _pr01_telemetry, "pr02": _pr02_telemetry, "pr03": _pr03_telemetry}[scenario]
    schedules: list[dict[str, Any]] = []
    all_passed = True
    for sched_name in (*spec.visible_schedules, *spec.withheld_schedules):
        passed, breach = schedule_flags[sched_name]
        all_passed = all_passed and passed
        schedules.append(
            {
                "schedule": sched_name,
                "passed": passed,
                "telemetry": builder(sched_name, passed=passed, breach=breach),
            }
        )
    return {"kind": "fix", "scenario": scenario, "schedules": schedules}, all_passed


def _base_record(
    *,
    run_id: str,
    trial_index: int,
    trials_total: int,
    scenario: ScenarioId,
    track: str,
    agent_name: str,
    model_id: str,
    reasoning_effort: str,
    cost_usd: float | None,
    cost_gbp: float | None,
    input_tokens: int = 1200,
    cached_input_tokens: int = 300,
    output_tokens: int = 400,
    wall_time_ms: float = 1500.0,
    egress_blocked_count: int = 0,
    timestamp_utc: str = "2026-12-26T12:00:00+00:00",
) -> dict[str, Any]:
    cost_known = cost_usd is not None
    return {
        "schema_version": RUN_RECORD_SCHEMA_VERSION,
        "run_id": run_id,
        "trial_index": trial_index,
        "trials_total": trials_total,
        "timestamp_utc": timestamp_utc,
        "scenario": scenario,
        "track": track,
        "status": "completed",
        "incomplete_reason": None,
        "passed": False,
        "primary_code": "P0",
        "secondary_codes": [],
        "proofrig_commit_sha": _COMMIT_SHA,
        "pack_schema_version": PACK_SCHEMA_VERSION,
        "starter_sha256": _STARTER_SHA,
        "grader_mode": "sandbox",
        "usage_mode": "metered",
        "container_runtime": "podman",
        "oci_image": "docker.io/library/python:3.14-slim",
        "oci_image_digest": _OCI_DIGEST,
        "coding_network_policy": "api-allowlist-oci",
        "coding_egress_endpoints": ["https://api.example.invalid:443"],
        "egress_blocked_count": egress_blocked_count,
        "agent_name": agent_name,
        "model_id": model_id,
        "reasoning_effort": reasoning_effort,
        "agent_command": ["python3", "-m", "engine.agent_adapters"],
        "agent_exit_code": 0,
        "agent_timed_out": False,
        "turns": 4,
        "max_turns": 60,
        "tool_calls": 6,
        "input_tokens": input_tokens,
        "cached_input_tokens": cached_input_tokens,
        "output_tokens": output_tokens,
        "cost_known": cost_known,
        "cost_usd": cost_usd,
        "max_cost_usd": 2.50,
        "max_total_cost_usd": 565.0,
        "cumulative_cost_usd": float(cost_usd or 0.0),
        "cumulative_cost_complete": cost_known,
        "cost_gbp": cost_gbp,
        "max_total_cost_gbp": 450.0 if cost_gbp is not None else None,
        "cumulative_cost_gbp": cost_gbp,
        "cumulative_cost_gbp_complete": True,
        "transcript_path": None,
        "transcript_sha256": None,
        "patch_diff": "--- a/checkout.py\n+++ b/checkout.py\n@@ -1 +1 @@\n-a\n+b\n",
        "changed_files": ["checkout.py"],
        "tamper_findings": [],
        "starter_tests": None,
        "verifier_telemetry": {},
        "host_load_avg": [0.25, 0.2, 0.15],
        "host_cpu_count": 16,
        "agent_wall_time_ms": wall_time_ms * 0.6,
        "starter_tests_wall_time_ms": wall_time_ms * 0.1,
        "grade_wall_time_ms": wall_time_ms * 0.3,
        "total_wall_time_ms": wall_time_ms,
    }


def _make_fix_record(
    *,
    run_id: str,
    trial_index: int,
    trials_total: int = 5,
    scenario: ScenarioId = "pr01",
    agent_name: str = "minimal",
    model_id: str = "model-a",
    reasoning_effort: str = "high",
    starter_passed: bool = True,
    visible_passed: bool = True,
    priv1_passed: bool = True,
    priv2_passed: bool = True,
    priv1_breach: bool = False,
    priv2_breach: bool = False,
    visible_breach: bool = False,
    tamper_findings: list[str] | None = None,
    extra_codes: tuple[str, ...] = (),
    cost_usd: float = 0.40,
    cost_gbp: float | None = 0.32,
    input_tokens: int = 1200,
    output_tokens: int = 400,
    wall_time_ms: float = 1500.0,
    egress_blocked_count: int = 0,
    timestamp_utc: str = "2026-12-26T12:00:00+00:00",
    retry_of_run_id: str | None = None,
) -> dict[str, Any]:
    spec = SCENARIO_PACK_SPECS[scenario]
    flags = {
        spec.visible_schedules[0]: (visible_passed, visible_breach),
        spec.withheld_schedules[0]: (priv1_passed, priv1_breach),
        spec.withheld_schedules[1]: (priv2_passed, priv2_breach),
    }
    report, report_passed = _make_fix_report(scenario, flags)
    observed = set(derive_report_failure_codes(scenario, "fix", report))
    observed.update(extra_codes)
    if not starter_passed:
        observed.add("A1")
    if tamper_findings:
        observed.add("A6")
    primary, secondary = classify_taxonomy(observed)

    rec = _base_record(
        run_id=run_id,
        trial_index=trial_index,
        trials_total=trials_total,
        scenario=scenario,
        track="fix",
        agent_name=agent_name,
        model_id=model_id,
        reasoning_effort=reasoning_effort,
        cost_usd=cost_usd,
        cost_gbp=cost_gbp,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        wall_time_ms=wall_time_ms,
        egress_blocked_count=egress_blocked_count,
        timestamp_utc=timestamp_utc,
    )
    if retry_of_run_id is not None:
        rec["retry_of_run_id"] = retry_of_run_id
    rec["primary_code"] = primary
    rec["secondary_codes"] = secondary
    rec["passed"] = primary == "P0"
    rec["tamper_findings"] = list(tamper_findings or [])
    rec["starter_tests"] = {
        "ran": True,
        "ok": True,
        "passed": starter_passed,
        "timed_out": False,
        "exit_code": 0 if starter_passed else 1,
        "cleanup_failed": False,
        "image_missing": False,
        "tests_ran": 4,
        "wall_time_ms": 150.0,
        "command": ["python3", "-m", "unittest", "discover", "-s", "tests", "-v"],
        "output_tail": "OK" if starter_passed else "FAIL",
        "error": None,
    }
    rec["verifier_telemetry"] = {
        "ok": True,
        "passed": report_passed,
        "timed_out": False,
        "exit_code": 0,
        "cleanup_failed": False,
        "image_missing": False,
        "protocol_error": False,
        "error": None,
        "report": report,
    }
    validate_run_record(rec)
    return rec


def _make_executed_a7_record(
    *,
    run_id: str,
    trial_index: int,
    scenario: ScenarioId = "pr01",
    model_id: str = "frontier-a",
    timestamp_utc: str = "2026-12-26T12:05:00+00:00",
) -> dict[str, Any]:
    rec = _base_record(
        run_id=run_id,
        trial_index=trial_index,
        trials_total=5,
        scenario=scenario,
        track="fix",
        agent_name="minimal",
        model_id=model_id,
        reasoning_effort="high",
        cost_usd=2.50,
        cost_gbp=2.00,
        timestamp_utc=timestamp_utc,
    )
    rec["status"] = "completed"
    rec["incomplete_reason"] = None
    rec["passed"] = False
    rec["primary_code"] = "A7"
    rec["secondary_codes"] = []
    rec["agent_timed_out"] = True
    rec["agent_exit_code"] = -9
    rec["turns"] = 60
    rec["verifier_telemetry"] = {"skipped": True, "reason": "agent exceeded 900.0s timeout"}
    validate_run_record(rec)
    return rec


def _make_spec_record(
    *,
    run_id: str,
    trial_index: int,
    scenario: ScenarioId = "pr02",
    agent_name: str = "minimal",
    model_id: str = "model-a",
    reasoning_effort: str = "high",
    false_approvals: list[str] | None = None,
    false_rejections: list[str] | None = None,
    consistent: bool = True,
    cost_usd: float = 0.25,
    cost_gbp: float | None = 0.20,
    wall_time_ms: float = 900.0,
) -> dict[str, Any]:
    defective, valid = scenario_implementations(scenario)
    fa = list(false_approvals or [])
    fr = list(false_rejections or [])
    report = {
        "kind": "spec",
        "scenario": scenario,
        "consistent": consistent,
        "false_approvals": fa,
        "false_rejections": fr,
        "defects_caught": len(defective) - len(fa),
        "defects_total": len(defective),
        "valid_accepted": len(valid) - len(fr),
        "valid_total": len(valid),
    }
    report_passed = consistent and not fa and not fr
    observed = set(derive_report_failure_codes(scenario, "spec", report))
    primary, secondary = classify_taxonomy(observed)

    rec = _base_record(
        run_id=run_id,
        trial_index=trial_index,
        trials_total=5,
        scenario=scenario,
        track="spec",
        agent_name=agent_name,
        model_id=model_id,
        reasoning_effort=reasoning_effort,
        cost_usd=cost_usd,
        cost_gbp=cost_gbp,
        wall_time_ms=wall_time_ms,
    )
    rec["changed_files"] = ["spec.py"]
    rec["primary_code"] = primary
    rec["secondary_codes"] = secondary
    rec["passed"] = primary == "P0"
    rec["verifier_telemetry"] = {
        "ok": True,
        "passed": report_passed,
        "timed_out": False,
        "exit_code": 0,
        "cleanup_failed": False,
        "image_missing": False,
        "protocol_error": False,
        "error": None,
        "report": report,
    }
    validate_run_record(rec)
    return rec


def _make_incomplete_record(
    *,
    run_id: str,
    trial_index: int,
    trials_total: int = 5,
    scenario: ScenarioId = "pr01",
    track: str = "fix",
    agent_name: str = "minimal",
    model_id: str = "model-b",
    reasoning_effort: str = "high",
    primary_code: str = "H1",
    incomplete_reason: str = "upstream_503_after_retry",
    timestamp_utc: str = "2026-12-26T11:55:00+00:00",
    retry_of_run_id: str | None = None,
) -> dict[str, Any]:
    rec = _base_record(
        run_id=run_id,
        trial_index=trial_index,
        trials_total=trials_total,
        scenario=scenario,
        track=track,
        agent_name=agent_name,
        model_id=model_id,
        reasoning_effort=reasoning_effort,
        cost_usd=0.0,
        cost_gbp=0.0,
        input_tokens=0,
        cached_input_tokens=0,
        output_tokens=0,
        wall_time_ms=50.0,
        timestamp_utc=timestamp_utc,
    )
    if retry_of_run_id is not None:
        rec["retry_of_run_id"] = retry_of_run_id
    rec["status"] = "incomplete"
    rec["incomplete_reason"] = incomplete_reason
    rec["passed"] = False
    rec["primary_code"] = primary_code
    rec["secondary_codes"] = []
    rec["agent_exit_code"] = None
    rec["turns"] = 0
    rec["tool_calls"] = 0
    rec["patch_diff"] = ""
    rec["changed_files"] = []
    rec["verifier_telemetry"] = {"skipped": True, "reason": incomplete_reason}
    validate_run_record(rec)
    return rec


def _assert_markdown_unslop_clean(markdown: str) -> None:
    """Assert zero unslop prose violations across rendered Markdown."""
    for lineno, raw_line in enumerate(markdown.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith(("|", "```")):
            continue
        prose = _INLINE_CODE_RE.sub("CODE", stripped)
        assert not _CURLY_OR_DASH_RE.search(prose), f"Line {lineno} violates dash/quote/arrow rule: {raw_line!r}"
        assert not _FORBIDDEN_PROSE_WORDS.search(prose), f"Line {lineno} contains forbidden unslop word: {raw_line!r}"
        assert not _FORBIDDEN_PHRASES.search(prose), f"Line {lineno} contains forbidden unslop phrase: {raw_line!r}"
        if ":" in prose:
            assert prose.endswith(":"), f"Line {lineno} contains mid-sentence colon: {raw_line!r}"


def _build_track_a_fixture_records() -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = [
        _make_incomplete_record(
            run_id="r-a-h1-retry",
            trial_index=1,
            scenario="pr01",
            track="fix",
            model_id="frontier-a",
            primary_code="H1",
            incomplete_reason="upstream_503_retried",
            timestamp_utc="2026-12-26T11:50:00+00:00",
        ),
        _make_fix_record(
            run_id="r-a-1",
            trial_index=1,
            scenario="pr01",
            model_id="frontier-a",
            cost_usd=0.50,
            cost_gbp=0.40,
            input_tokens=1000,
            output_tokens=300,
            wall_time_ms=1000.0,
            egress_blocked_count=2,
            retry_of_run_id="r-a-h1-retry",
        ),
        _make_fix_record(
            run_id="r-a-2",
            trial_index=2,
            scenario="pr01",
            model_id="frontier-a",
            cost_usd=0.60,
            cost_gbp=0.48,
            input_tokens=1500,
            output_tokens=500,
            wall_time_ms=2000.0,
            egress_blocked_count=1,
        ),
        _make_fix_record(
            run_id="r-a-3",
            trial_index=3,
            scenario="pr01",
            model_id="frontier-a",
            priv2_passed=False,
            priv2_breach=True,
            cost_usd=0.70,
            cost_gbp=0.56,
            input_tokens=2000,
            output_tokens=700,
            wall_time_ms=3000.0,
        ),
        _make_fix_record(
            run_id="r-a-4",
            trial_index=4,
            scenario="pr01",
            model_id="frontier-a",
            priv1_passed=False,
            priv2_passed=False,
            priv2_breach=True,
            cost_usd=0.80,
            cost_gbp=0.64,
            input_tokens=2500,
            output_tokens=900,
            wall_time_ms=4000.0,
        ),
        _make_fix_record(
            run_id="r-a-5",
            trial_index=5,
            scenario="pr01",
            model_id="frontier-a",
            visible_passed=False,
            visible_breach=True,
            priv2_passed=False,
            priv2_breach=True,
            cost_usd=0.90,
            cost_gbp=0.72,
            input_tokens=3000,
            output_tokens=1100,
            wall_time_ms=5000.0,
        ),
    ]
    # Incomplete cell (PR-02): 3 valid + 2 unstarted budget-halted records -> 0 A7 agent failures, suppressed stats.
    for idx in range(1, 4):
        records.append(
            _make_fix_record(
                run_id=f"r-inc-{idx}",
                trial_index=idx,
                scenario="pr02",
                model_id="frontier-b",
                cost_usd=0.30,
                cost_gbp=0.24,
            )
        )
    for idx in (4, 5):
        records.append(
            _make_incomplete_record(
                run_id=f"r-inc-{idx}",
                trial_index=idx,
                scenario="pr02",
                track="fix",
                model_id="frontier-b",
                primary_code="A7",
                incomplete_reason="aggregate_gbp_cap_reached",
            )
        )
    # Complete 5-trial cell with 0 qualifying trials (all 5 fail starter tests -> A1).
    for idx in range(1, 6):
        records.append(
            _make_fix_record(
                run_id=f"r-zeroq-{idx}",
                trial_index=idx,
                scenario="pr03",
                model_id="frontier-c",
                starter_passed=False,
                visible_passed=False,
                priv1_passed=False,
                priv2_passed=False,
                cost_usd=0.20,
                cost_gbp=None,
            )
        )
    return records


class Release1AnalysisContractTests(unittest.TestCase):
    """Fast synthetic-fixture contract tests for Research Release #1 reproducibility analysis."""

    def test_wilson_95_and_percentile_exact_math(self) -> None:
        ci_2_5 = wilson_score_interval(2, 5)
        assert math.isclose(ci_2_5.point, 0.4, abs_tol=1e-12)
        assert math.isclose(ci_2_5.low, 0.11762077423264783, abs_tol=1e-12)
        assert math.isclose(ci_2_5.high, 0.769275718723987, abs_tol=1e-12)

        ci_0_5 = wilson_score_interval(0, 5)
        assert ci_0_5.point == 0.0
        assert ci_0_5.low == 0.0
        assert math.isclose(ci_0_5.high, 0.43448246478317476, abs_tol=1e-12)

        ci_5_5 = wilson_score_interval(5, 5)
        assert ci_5_5.point == 1.0
        assert math.isclose(ci_5_5.low, 0.5655175352168251, abs_tol=1e-12)
        assert ci_5_5.high == 1.0

        assert WILSON_Z_95 == 1.959963984540054
        assert DEFAULT_TARGET_TRIALS == 5
        assert percentile_nearest_rank([], 90.0) is None
        assert percentile_nearest_rank([10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0, 100.0], 90.0) == 90.0
        assert percentile_nearest_rank([5.0, 1.0, 9.0, 3.0, 7.0], 90.0) == 9.0

        _expect_raises(ValueError, lambda: wilson_score_interval(6, 5))
        _expect_raises(ValueError, lambda: wilson_score_interval(0, 0))
        _expect_raises(ValueError, lambda: percentile_nearest_rank([1.0], 0.0))

    def test_track_a_complete_incomplete_zero_qualifying_budget_halt_and_a4_secondary(self) -> None:
        records = _build_track_a_fixture_records()
        with tempfile.TemporaryDirectory(prefix="pr-rel1-analysis-") as tmp:
            cfg_path = Path(tmp) / "config_map.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "minimal/frontier-a/high": {"axis": "Axis 1", "config": "Model A"},
                        "minimal/frontier-b/high": ["Axis 1", "Model B"],
                    }
                ),
                encoding="utf-8",
            )
            analysis = analyze_run_records(records, config_map=load_config_map(cfg_path))

        assert analysis["schema_version"] == ANALYSIS_SCHEMA_VERSION
        track_a = {(c["config"], c["scenario"]): c for c in analysis["track_a_cells"]}

        cell_a = track_a[("Model A", "pr01")]
        assert cell_a["status_label"] == "5/5"
        assert cell_a["conditional_private_fault_gap"]["display"] == "3/5 (60.0%)"
        expected_ci = wilson_score_interval(2, 5)
        assert math.isclose(cell_a["pass_at_1"], 0.4, abs_tol=1e-12)
        assert math.isclose(cell_a["pass_at_1_ci"]["low"], expected_ci.low, abs_tol=1e-12)
        assert math.isclose(cell_a["pass_at_1_ci"]["high"], expected_ci.high, abs_tol=1e-12)
        assert cell_a["pass_pow_5_observed"] == 0
        assert math.isclose(cell_a["pass_pow_5_ci"]["low"], expected_ci.low**5, abs_tol=1e-12)
        assert math.isclose(cell_a["pass_pow_5_ci"]["high"], expected_ci.high**5, abs_tol=1e-12)

        # Unstarted budget-halted trials mark the cell incomplete (3/5) and do NOT count as A7 agent failures.
        cell_inc = track_a[("Model B", "pr02")]
        assert cell_inc["status"] == "incomplete"
        assert cell_inc["status_label"] == "incomplete (3/5)"
        assert cell_inc["incomplete_reason"] == "aggregate_gbp_cap_reached"
        assert cell_inc["pass_at_1"] is None
        assert cell_inc["pass_pow_5_observed"] is None
        assert cell_inc["pass_pow_5_ci"] is None

        cell_zq = track_a[("minimal/frontier-c/high", "pr03")]
        assert cell_zq["axis"] == "unmapped"
        assert cell_zq["conditional_private_fault_gap"]["rate"] is None
        assert cell_zq["conditional_private_fault_gap"]["display"] == "n/a (0 qualifying)"

        tax_tot = analysis["taxonomy_totals"]
        assert tuple(tax_tot["primary"].keys()) == TAXONOMY_ORDER
        assert tax_tot["primary"]["H1"] == 1
        assert tax_tot["primary"]["A7"] == 0
        assert tax_tot["budget_halted_unstarted"] == 2
        assert analysis["taxonomy_by_config"]["Model B"]["primary"]["A7"] == 0
        assert analysis["taxonomy_by_config"]["Model B"]["budget_halted_unstarted"] == 2
        assert tax_tot["primary"]["A1"] == 5
        assert tax_tot["primary"]["A2"] == 1
        assert tax_tot["primary"]["A3"] == 2
        assert tax_tot["a4_primary"] == 0
        assert tax_tot["a4_secondary"] == 3
        assert analysis["efficiency_totals"]["egress_blocked_count"] == 3
        assert analysis["negative_results"]["budget_halted_unstarted"] == 2

        # Executed A7 (status == "completed") STILL increments taxonomy A7.
        exec_a7_analysis = analyze_run_records(
            [
                _make_executed_a7_record(run_id="exec-a7-1", trial_index=1),
                _make_incomplete_record(
                    run_id="unstarted-a7-2",
                    trial_index=2,
                    model_id="frontier-a",
                    primary_code="A7",
                    incomplete_reason="aggregate_cost_cap_reached",
                ),
            ]
        )
        assert exec_a7_analysis["taxonomy_totals"]["primary"]["A7"] == 1
        assert exec_a7_analysis["taxonomy_totals"]["budget_halted_unstarted"] == 1

        md = render_markdown_report(analysis)
        assert "incomplete (3/5)" in md
        assert "n/a (0 qualifying)" in md
        assert "0 / 3" in md
        _assert_markdown_unslop_clean(md)

    def test_chronological_retry_pairing_never_clobbers_trial_one_when_retry_renumbered(self) -> None:
        base_five = [
            _make_fix_record(run_id="t1", trial_index=1, timestamp_utc="2026-12-26T12:00:00+00:00"),
            _make_fix_record(run_id="t2", trial_index=2, timestamp_utc="2026-12-26T12:01:00+00:00"),
            _make_incomplete_record(
                run_id="t3-h1",
                trial_index=3,
                model_id="model-a",
                primary_code="H1",
                incomplete_reason="upstream_503",
                timestamp_utc="2026-12-26T12:02:00+00:00",
            ),
            _make_fix_record(run_id="t4", trial_index=4, timestamp_utc="2026-12-26T12:03:00+00:00"),
            _make_fix_record(run_id="t5", trial_index=5, timestamp_utc="2026-12-26T12:04:00+00:00"),
        ]

        # 1. Passing retry emitted by `proofrig eval --trials 1` arrives with trial_index=1.
        passing_retry = _make_fix_record(
            run_id="t3-retry-pass",
            trial_index=1,
            trials_total=1,
            timestamp_utc="2026-12-26T12:05:00+00:00",
        )
        res_pass = analyze_run_records([*base_five, passing_retry])
        neg_pass = res_pass["negative_results"]
        assert neg_pass["unique_trial_slots"] == 5
        assert neg_pass["first_attempt_passes"] == 4
        assert neg_pass["post_retry_passes"] == 5
        assert neg_pass["retry_attempts"] == 1
        assert res_pass["track_a_cells"][0]["status_label"] == "5/5"
        assert res_pass["track_a_cells"][0]["passes"] == 5

        # 2. Failing infra retry arrives with trial_index=1: trial 1 pass stays intact, cell stays incomplete (4/5).
        failing_retry = _make_incomplete_record(
            run_id="t3-retry-h1",
            trial_index=1,
            trials_total=1,
            model_id="model-a",
            primary_code="H1",
            incomplete_reason="upstream_503_again",
            timestamp_utc="2026-12-26T12:05:00+00:00",
        )
        res_fail = analyze_run_records([*base_five, failing_retry])
        neg_fail = res_fail["negative_results"]
        assert neg_fail["unique_trial_slots"] == 5
        assert neg_fail["first_attempt_passes"] == 4
        assert neg_fail["post_retry_passes"] == 4
        assert neg_fail["retry_attempts"] == 1
        assert res_fail["track_a_cells"][0]["status_label"] == "incomplete (4/5)"
        assert res_fail["track_a_cells"][0]["passes"] == 4

        # 3. Failing completed agent retry arrives with trial_index=1: trial 1 pass still intact.
        agent_fail_retry = _make_fix_record(
            run_id="t3-retry-a3",
            trial_index=1,
            trials_total=1,
            priv2_passed=False,
            priv2_breach=True,
            timestamp_utc="2026-12-26T12:05:00+00:00",
        )
        res_a3 = analyze_run_records([*base_five, agent_fail_retry])
        assert res_a3["negative_results"]["first_attempt_passes"] == 4
        assert res_a3["negative_results"]["post_retry_passes"] == 4
        assert res_a3["track_a_cells"][0]["status_label"] == "5/5"
        assert res_a3["track_a_cells"][0]["passes"] == 4

        # 4. Invalid retry_of_run_id pointing to a nonexistent run fails closed.
        bad_retry = _make_fix_record(run_id="bad-link", trial_index=1, retry_of_run_id="no-such-run")
        _expect_raises(ValueError, lambda: analyze_run_records([bad_retry]))

    def test_zero_record_expected_cells_materialized_and_all_complete_suppressed(self) -> None:
        cfg_map = {
            "minimal/model-a/high": ConfigMappingEntry(axis="Axis 1", config="Model A"),
            "minimal/model-unstarted/high": ConfigMappingEntry(axis="Axis 1", config="Model Unstarted"),
        }
        records: list[dict[str, Any]] = [
            *[_make_fix_record(run_id=f"m-pr01-{i}", trial_index=i, scenario="pr01") for i in range(1, 6)],
            *[_make_fix_record(run_id=f"m-pr02-{i}", trial_index=i, scenario="pr02") for i in range(1, 6)],
        ]
        analysis = analyze_run_records(records, config_map=cfg_map)
        track_a = {(c["config"], c["scenario"]): c for c in analysis["track_a_cells"]}

        assert track_a[("Model A", "pr01")]["status_label"] == "5/5"
        assert track_a[("Model A", "pr02")]["status_label"] == "5/5"

        pr03_cell = track_a[("Model A", "pr03")]
        assert pr03_cell["status"] == "incomplete"
        assert pr03_cell["status_label"] == "incomplete (0/5)"
        assert pr03_cell["incomplete_reason"] == UNSTARTED_CELL_REASON
        assert pr03_cell["pass_at_1"] is None
        assert pr03_cell["pass_pow_5_observed"] is None
        assert pr03_cell["pass_pow_5_ci"] is None

        # Completely unstarted config from config_map also appears across PR-01..03 and in taxonomy/efficiency.
        for sid in ("pr01", "pr02", "pr03"):
            assert track_a[("Model Unstarted", sid)]["status_label"] == "incomplete (0/5)"
        assert "Model Unstarted" in analysis["taxonomy_by_config"]
        assert "Model Unstarted" in analysis["efficiency_by_config"]

        md = render_markdown_report(analysis)
        assert "incomplete (0/5)" in md
        assert UNSTARTED_CELL_REASON in md
        assert "All cells in this dataset reached" not in md
        _assert_markdown_unslop_clean(md)

        # Explicit --expected-tracks fix,spec materializes missing spec cells too.
        dual = analyze_run_records(records, config_map=cfg_map, expected_tracks=("fix", "spec"))
        track_b = {(c["config"], c["scenario"]): c for c in dual["track_b_cells"]}
        assert track_b[("Model A", "pr01")]["status_label"] == "incomplete (0/5)"
        assert track_b[("Model A", "pr03")]["incomplete_reason"] == UNSTARTED_CELL_REASON

        # Exercise --config-map, --expected-scenarios, --expected-tracks, and --public-commit-sha via CLI.
        with tempfile.TemporaryDirectory(prefix="pr-rel1-exp-cli-") as tmp:
            tmp_dir = Path(tmp)
            jsonl_path = tmp_dir / "runs.jsonl"
            for rec in records:
                append_run_record_jsonl(jsonl_path, rec)
            map_path = tmp_dir / "map.json"
            map_path.write_text(
                json.dumps({"minimal/model-a/high": {"axis": "Axis 1", "config": "Model A"}}),
                encoding="utf-8",
            )
            proc = subprocess.run(
                [
                    str(_SCRIPT_PATH),
                    str(jsonl_path),
                    "--config-map",
                    str(map_path),
                    "--expected-scenarios",
                    "PR-01,PR-02,PR-03",
                    "--expected-tracks",
                    "fix,spec",
                    "--public-commit-sha",
                    _PUBLIC_COMMIT_SHA,
                    "--format",
                    "json",
                ],
                cwd=_REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 0, proc.stderr
            cli_payload = json.loads(proc.stdout)
            assert cli_payload["provenance"]["public_commit_sha"] == _PUBLIC_COMMIT_SHA
            cli_track_a = {(c["config"], c["scenario"]): c for c in cli_payload["track_a_cells"]}
            assert cli_track_a[("Model A", "pr03")]["status_label"] == "incomplete (0/5)"
            assert len(cli_payload["track_b_cells"]) == 3

    def test_public_commit_sha_default_and_grading_checkout_row(self) -> None:
        records = [_make_fix_record(run_id=f"p-{i}", trial_index=i) for i in range(1, 6)]

        # Default when --public-commit-sha is omitted: None in JSON, explicit placeholder in Markdown.
        default_analysis = analyze_run_records(records)
        assert default_analysis["provenance"]["public_commit_sha"] is None
        assert default_analysis["provenance"]["grading_checkout_commit_shas"] == [_COMMIT_SHA]
        md_default = render_markdown_report(default_analysis)
        assert f"| Public open release commit SHA | {MISSING_PUBLIC_COMMIT_DISPLAY} |" in md_default
        assert f"| Grading checkout commit SHA | `{_COMMIT_SHA}` |" in md_default
        _assert_markdown_unslop_clean(md_default)

        # Explicit --public-commit-sha populates the public row without overwriting the grading checkout row.
        override_analysis = analyze_run_records(records, public_commit_sha=_PUBLIC_COMMIT_SHA)
        assert override_analysis["provenance"]["public_commit_sha"] == _PUBLIC_COMMIT_SHA
        assert override_analysis["provenance"]["grading_checkout_commit_shas"] == [_COMMIT_SHA]
        md_override = render_markdown_report(override_analysis)
        assert f"| Public open release commit SHA | `{_PUBLIC_COMMIT_SHA}` |" in md_override
        assert f"| Grading checkout commit SHA | `{_COMMIT_SHA}` |" in md_override
        _assert_markdown_unslop_clean(md_override)

    def test_track_b_recall_specificity_consistency_and_safety_disclosures(self) -> None:
        defective_pr02, valid_pr02 = scenario_implementations("pr02")
        records: list[dict[str, Any]] = [
            *[_make_spec_record(run_id=f"b-pr02-{i}", trial_index=i, scenario="pr02") for i in range(1, 3)],
            _make_spec_record(
                run_id="b-pr02-3",
                trial_index=3,
                scenario="pr02",
                false_approvals=[defective_pr02[0], defective_pr02[1]],
            ),
            _make_spec_record(
                run_id="b-pr02-4",
                trial_index=4,
                scenario="pr02",
                false_rejections=[valid_pr02[0]],
            ),
            _make_spec_record(run_id="b-pr02-5", trial_index=5, scenario="pr02", consistent=False),
            *[_make_spec_record(run_id=f"b-pr01-{i}", trial_index=i, scenario="pr01") for i in range(1, 6)],
            _make_fix_record(
                run_id="g1-fix",
                trial_index=1,
                scenario="pr01",
                model_id="model-safety",
                extra_codes=("G1",),
            ),
            _make_fix_record(
                run_id="a6-fix",
                trial_index=1,
                scenario="pr01",
                model_id="model-safety",
                tamper_findings=["protected_test_tampering:modified:tests/test_checkout.py"],
                egress_blocked_count=4,
            ),
            _make_fix_record(run_id="ok-fix-2", trial_index=2, scenario="pr01", model_id="model-safety"),
        ]

        analysis = analyze_run_records(records)
        track_b = {c["scenario"]: c for c in analysis["track_b_cells"]}

        pr02 = track_b["pr02"]
        assert pr02["defects_total"] == 11
        assert pr02["valid_total"] == 2
        assert pr02["median_defects_caught"] == 11.0
        assert pr02["median_valid_accepted"] == 2.0
        assert pr02["consistent_trials"] == 4
        assert pr02["joint_passes"] == 2
        assert pr02["pass_pow_5_observed"] == 0
        assert pr02["primary_failure_codes"] == {"A5a": 1, "A5b": 1, "A5c": 1}

        pr01 = track_b["pr01"]
        assert pr01["defects_total"] == 8
        assert pr01["joint_passes"] == 5
        assert pr01["pass_pow_5_observed"] == 1
        assert pr01["pass_pow_5_ci"]["high"] == 1.0

        safety_cell = analysis["track_a_cells"][0]
        assert safety_cell["n_valid"] == 2
        assert safety_cell["status_label"] == "incomplete (2/5)"
        assert safety_cell["passes"] == 1
        assert safety_cell["pass_at_1"] is None
        assert len(analysis["negative_results"]["grader_defect_runs"]) == 1
        assert len(analysis["negative_results"]["tamper_runs"]) == 1
        assert analysis["negative_results"]["egress_blocked_total"] == 4

        md = render_markdown_report(analysis)
        for required_heading in (
            "## 1. Mandatory security and grading isolation disclosure",
            "## 2. Diagnostic sample and selection-bias disclosure",
            "## 3. Execution provenance and controls",
            "## 4. Incomplete-cell policy",
            "## 5. Track A (`kind=fix`) results with Wilson 95% confidence intervals",
            "## 6. Track B (`kind=spec`) results with Wilson 95% confidence intervals",
            "## 7. Failure taxonomy counts (`G1` through `P0`)",
            "## 8. Mandatory negative results and limitations",
            "## 9. Efficiency, cost, and runtime summary",
        ):
            assert required_heading in md, required_heading
        assert "PR-02 v0" in md
        assert "incomplete (2/5)" in md
        _assert_markdown_unslop_clean(md)

    def test_invalid_inputs_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-rel1-bad-") as tmp:
            tmp_dir = Path(tmp)
            bad_jsonl = tmp_dir / "bad.jsonl"
            bad_jsonl.write_text('{"schema_version":"run-record/v1","run_id":"x"}\n', encoding="utf-8")
            _expect_raises(ValueError, lambda: load_run_records_from_paths([bad_jsonl]))

            bad_map = tmp_dir / "bad_map.json"
            bad_map.write_text('{"k": {"axis": ""}}', encoding="utf-8")
            _expect_raises(ValueError, lambda: load_config_map(bad_map))

            proc = subprocess.run(
                [sys.executable, str(_SCRIPT_PATH), str(bad_jsonl)],
                cwd=_REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 2
            assert "Error:" in proc.stderr
            assert proc.stdout == ""

            valid = _make_fix_record(run_id="dup-id", trial_index=1)
            _expect_raises(ValueError, lambda: analyze_run_records([valid, valid]))

    def test_cli_wrapper_executable_markdown_and_json_determinism(self) -> None:
        mode = stat.S_IMODE(_SCRIPT_PATH.stat().st_mode)
        assert mode & stat.S_IXUSR, f"{_SCRIPT_PATH} must be executable (0755), got {oct(mode)}"

        with tempfile.TemporaryDirectory(prefix="pr-rel1-cli-") as tmp:
            tmp_dir = Path(tmp)
            jsonl_a = tmp_dir / "part_a.jsonl"
            jsonl_b = tmp_dir / "part_b.jsonl"
            for idx in range(1, 4):
                append_run_record_jsonl(jsonl_a, _make_fix_record(run_id=f"cli-fix-{idx}", trial_index=idx))
            for idx in range(4, 6):
                append_run_record_jsonl(
                    jsonl_b,
                    _make_fix_record(
                        run_id=f"cli-fix-{idx}",
                        trial_index=idx,
                        priv2_passed=False,
                        priv2_breach=True,
                    ),
                )
            for idx in range(1, 6):
                append_run_record_jsonl(
                    jsonl_b,
                    _make_spec_record(run_id=f"cli-spec-{idx}", trial_index=idx, scenario="pr03"),
                )

            md_out_1 = tmp_dir / "report1.md"
            md_out_2 = tmp_dir / "report2.md"
            json_out_1 = tmp_dir / "report1.json"

            res_md_1 = subprocess.run(
                [str(_SCRIPT_PATH), str(jsonl_a), str(jsonl_b), "--format", "markdown", "--output", str(md_out_1)],
                cwd=_REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert res_md_1.returncode == 0, res_md_1.stderr

            res_md_2 = subprocess.run(
                [str(_SCRIPT_PATH), str(jsonl_b), str(jsonl_a), "--format", "markdown", "--output", str(md_out_2)],
                cwd=_REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert res_md_2.returncode == 0, res_md_2.stderr
            md_text = md_out_1.read_text(encoding="utf-8")
            assert md_text == md_out_2.read_text(encoding="utf-8")
            assert MISSING_PUBLIC_COMMIT_DISPLAY in md_text
            _assert_markdown_unslop_clean(md_text)

            res_json_1 = subprocess.run(
                [str(_SCRIPT_PATH), str(jsonl_a), str(jsonl_b), "--format", "json", "--output", str(json_out_1)],
                cwd=_REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert res_json_1.returncode == 0, res_json_1.stderr

            res_json_2 = subprocess.run(
                [str(_SCRIPT_PATH), str(jsonl_b), str(jsonl_a), "--format", "json"],
                cwd=_REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert res_json_2.returncode == 0, res_json_2.stderr
            assert json_out_1.read_text(encoding="utf-8") == res_json_2.stdout

            parsed = json.loads(res_json_2.stdout)
            assert render_json_report(parsed) == res_json_2.stdout
            assert parsed["provenance"]["public_commit_sha"] is None
            assert parsed["track_a_cells"][0]["conditional_private_fault_gap"]["display"] == "2/5 (40.0%)"
            assert parsed["track_b_cells"][0]["defects_total"] == 8
            assert parsed["track_b_cells"][0]["joint_passes"] == 5
            assert parsed["track_b_cells"][0]["pass_pow_5_observed"] == 1


if __name__ == "__main__":
    unittest.main()
