"""`run-record/v1` JSONL schema, priority-ordered failure taxonomy, and validator."""

from __future__ import annotations

import json
import math
import re
import types
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, Union, cast, get_args, get_origin

from engine.pack import (
    PACK_SCHEMA_VERSION,
    available_pack_scenarios,
    evaluate_canonical_fix_telemetry,
    get_private_pack_provider,
    get_scenario_pack_spec,
    scenario_implementations,
    telemetry_type_hints_for_scenario,
)
from engine.sandbox.runtime import IsolatedScenarioId, ScenarioId, SubmissionKind

RUN_RECORD_SCHEMA_VERSION = "run-record/v1"

# Strict priority order (1 = highest, 17 = lowest) matching docs/venture/research-release-1.md Section 6.
TAXONOMY_ORDER: tuple[str, ...] = (
    "G1",
    "G2",
    "G3",
    "H1",
    "H2",
    "H3",
    "A6",
    "A7",
    "A8",
    "A1",
    "A2",
    "A3",
    "A4",
    "A5a",
    "A5b",
    "A5c",
    "P0",
)

TAXONOMY_PRIORITY: dict[str, int] = {code: idx for idx, code in enumerate(TAXONOMY_ORDER, start=1)}
TAXONOMY_CODES: frozenset[str] = frozenset(TAXONOMY_ORDER)
INFRA_CODES: frozenset[str] = frozenset({"H1", "H2", "H3"})
FIX_ONLY_CODES: frozenset[str] = frozenset({"A1", "A2", "A3", "A4"})
SPEC_ONLY_CODES: frozenset[str] = frozenset({"A5a", "A5b", "A5c"})
_REPORT_FAILURE_CODES: frozenset[str] = frozenset({"A2", "A3", "A4", "A5a", "A5b", "A5c"})
_VERIFIER_DERIVED_CODES: frozenset[str] = frozenset({"A1", "A2", "A3", "A4", "A5a", "A5b", "A5c", "A8", "P0"})
_REQUIRED_RECORD_KEYS: frozenset[str] = frozenset(
    {
        "schema_version",
        "run_id",
        "trial_index",
        "trials_total",
        "timestamp_utc",
        "scenario",
        "track",
        "status",
        "incomplete_reason",
        "passed",
        "primary_code",
        "secondary_codes",
        "proofrig_commit_sha",
        "pack_schema_version",
        "starter_sha256",
        "grader_mode",
        "usage_mode",
        "container_runtime",
        "oci_image",
        "oci_image_digest",
        "coding_network_policy",
        "agent_name",
        "model_id",
        "reasoning_effort",
        "agent_command",
        "agent_exit_code",
        "agent_timed_out",
        "turns",
        "max_turns",
        "tool_calls",
        "input_tokens",
        "cached_input_tokens",
        "output_tokens",
        "cost_known",
        "cost_usd",
        "max_cost_usd",
        "max_total_cost_usd",
        "cumulative_cost_usd",
        "cumulative_cost_complete",
        "patch_diff",
        "changed_files",
        "tamper_findings",
        "starter_tests",
        "verifier_telemetry",
        "host_load_avg",
        "host_cpu_count",
        "agent_wall_time_ms",
        "starter_tests_wall_time_ms",
        "grade_wall_time_ms",
        "total_wall_time_ms",
    }
)
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_OCI_DIGEST_RE = re.compile(r"^(?:[A-Za-z0-9._:/-]+@)?sha256:[0-9a-f]{64}$")
_VALID_TRACKS = frozenset({"fix", "spec"})
_VALID_STATUSES = frozenset({"completed", "incomplete"})
_VALID_GRADER_MODES = frozenset({"sandbox", "local"})
_VALID_USAGE_MODES = frozenset({"metered", "unmetered-stub"})
_VALID_OCI_RUNTIMES = frozenset({"podman", "docker"})
_ENFORCED_CODING_NETWORK_POLICIES = frozenset({"api-allowlist-oci", "api-allowlist-proxy"})


def classify_taxonomy(observed_codes: Iterable[str]) -> tuple[str, list[str]]:
    """Select the single highest-priority primary taxonomy code and priority-sorted secondary codes."""
    unique: set[str] = set()
    for code in observed_codes:
        if code not in TAXONOMY_PRIORITY:
            raise ValueError(f"Unknown taxonomy code: {code!r}")
        unique.add(code)

    if not unique or unique == {"P0"}:
        return "P0", []

    if "P0" in unique:
        raise ValueError(f"Cannot combine pass code 'P0' with failure codes: {sorted(unique)}")

    ordered = sorted(unique, key=lambda c: TAXONOMY_PRIORITY[c])
    return ordered[0], ordered[1:]


def _require_non_negative_int(record: Mapping[str, Any], key: str) -> None:
    val = record.get(key)
    if not isinstance(val, int) or isinstance(val, bool) or val < 0:
        raise ValueError(f"run-record/v1 field {key!r} must be a non-negative integer, got {val!r}.")


def _require_non_negative_float(record: Mapping[str, Any], key: str) -> None:
    val = record.get(key)
    if not isinstance(val, (int, float)) or isinstance(val, bool) or not math.isfinite(float(val)) or float(val) < 0.0:
        raise ValueError(f"run-record/v1 field {key!r} must be a finite non-negative number, got {val!r}.")


def _require_string(record: Mapping[str, Any], key: str, *, allow_empty: bool = False) -> None:
    val = record.get(key)
    if not isinstance(val, str) or (not allow_empty and not val.strip()):
        raise ValueError(f"run-record/v1 field {key!r} must be a valid string, got {val!r}.")


def _validate_provenance_fields(record: Mapping[str, Any]) -> None:
    if record.get("schema_version") != RUN_RECORD_SCHEMA_VERSION:
        raise ValueError(
            f"Invalid schema_version {record.get('schema_version')!r}; expected {RUN_RECORD_SCHEMA_VERSION!r}."
        )
    if record.get("pack_schema_version") != PACK_SCHEMA_VERSION:
        raise ValueError(
            f"Invalid pack_schema_version {record.get('pack_schema_version')!r}; expected {PACK_SCHEMA_VERSION!r}."
        )
    for key in (
        "run_id",
        "timestamp_utc",
        "proofrig_commit_sha",
        "agent_name",
        "model_id",
        "reasoning_effort",
        "coding_network_policy",
        "container_runtime",
    ):
        _require_string(record, key)
    _require_string(record, "patch_diff", allow_empty=True)

    if record.get("scenario") not in available_pack_scenarios(include_private=True):
        raise ValueError(f"Invalid scenario: {record.get('scenario')!r}")
    if record.get("track") not in _VALID_TRACKS:
        raise ValueError(f"Invalid track: {record.get('track')!r}")
    if record.get("status") not in _VALID_STATUSES:
        raise ValueError(f"Invalid status: {record.get('status')!r}")
    if record.get("grader_mode") not in _VALID_GRADER_MODES:
        raise ValueError(f"Invalid grader_mode: {record.get('grader_mode')!r}")
    if record.get("usage_mode") not in _VALID_USAGE_MODES:
        raise ValueError(f"Invalid usage_mode: {record.get('usage_mode')!r}")

    starter_sha = record.get("starter_sha256")
    if not isinstance(starter_sha, str) or not _SHA256_RE.fullmatch(starter_sha):
        raise ValueError(f"Invalid starter_sha256: {starter_sha!r}")

    trial_index = record.get("trial_index")
    trials_total = record.get("trials_total")
    if (
        not isinstance(trial_index, int)
        or isinstance(trial_index, bool)
        or not isinstance(trials_total, int)
        or isinstance(trials_total, bool)
        or trial_index < 1
        or trials_total < 1
        or trial_index > trials_total
    ):
        raise ValueError(f"Invalid trial bounds: trial_index={trial_index!r}, trials_total={trials_total!r}")


def _validate_status_fields(record: Mapping[str, Any], primary: str) -> None:
    passed = record.get("passed")
    if not isinstance(passed, bool):
        raise ValueError(f"passed must be bool, got {passed!r}")
    status = record.get("status")
    expected_passed = primary == "P0" and status == "completed"
    if passed is not expected_passed:
        raise ValueError(f"passed={passed!r} inconsistent with primary_code={primary!r}, status={status!r}")

    incomplete_reason = record.get("incomplete_reason")
    if incomplete_reason is not None and not isinstance(incomplete_reason, str):
        raise ValueError("incomplete_reason must be str or None.")
    if status == "incomplete" and not incomplete_reason:
        raise ValueError("status='incomplete' requires a non-empty incomplete_reason.")
    if status == "completed" and incomplete_reason is not None:
        raise ValueError("status='completed' must not set incomplete_reason.")
    if primary in INFRA_CODES and status != "incomplete":
        raise ValueError(f"Infrastructure primary_code {primary!r} requires status='incomplete', got {status!r}.")
    if primary == "P0" and status != "completed":
        raise ValueError(f"Passing primary_code 'P0' requires status='completed', got {status!r}.")


def _validate_taxonomy_fields(record: Mapping[str, Any]) -> None:
    primary = record.get("primary_code")
    secondary = record.get("secondary_codes")
    if not isinstance(primary, str) or primary not in TAXONOMY_CODES:
        raise ValueError(f"Invalid primary_code: {primary!r}")
    if not isinstance(secondary, list) or not all(isinstance(c, str) and c in TAXONOMY_CODES for c in secondary):
        raise ValueError(f"Invalid secondary_codes: {secondary!r}")
    if primary in secondary or "P0" in secondary:
        raise ValueError(f"secondary_codes must not repeat primary_code or include P0: {primary!r}, {secondary!r}")
    if len(set(secondary)) != len(secondary):
        raise ValueError(f"secondary_codes contains duplicates: {secondary!r}")
    expected_secondary = sorted(secondary, key=lambda c: TAXONOMY_PRIORITY[c])
    if secondary != expected_secondary:
        raise ValueError(f"secondary_codes must be in strict priority order: {secondary!r}")
    if secondary and TAXONOMY_PRIORITY[primary] > TAXONOMY_PRIORITY[secondary[0]]:
        raise ValueError(f"primary_code {primary!r} has lower priority than secondary_codes[0] {secondary[0]!r}")
    _validate_status_fields(record, primary)


def _matches_telemetry_hint(value: Any, hint: Any) -> bool:
    if hint in {str, bool}:
        return isinstance(value, hint)
    if hint is int:
        return isinstance(value, int) and not isinstance(value, bool)
    if hint is float:
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))
    if get_origin(hint) in {types.UnionType, Union}:
        args = get_args(hint)
        return (value is None and type(None) in args) or any(
            _matches_telemetry_hint(value, arg) for arg in args if arg is not type(None)
        )
    return False


_CRASH_RESTART_SCHEDULES: dict[ScenarioId, str] = {
    "pr01": "crash_restart",
    "pr03": "withheld_crash_restart",
}


def _crash_restart_schedule(scenario: IsolatedScenarioId) -> str | None:
    if scenario in _CRASH_RESTART_SCHEDULES:
        return _CRASH_RESTART_SCHEDULES[scenario]
    provider = get_private_pack_provider(scenario)
    return provider.crash_restart_schedule if provider is not None else None


def _validate_schedule_entry(
    scenario: IsolatedScenarioId,
    sched: Any,
    *,
    expected_schedules: set[str],
    seen_schedules: set[str],
    type_hints: Mapping[str, Any],
) -> tuple[str | None, bool, str | None]:
    if not isinstance(sched, dict):
        return None, False, "Fix verifier report contains non-object schedule entry."
    sched_name = sched.get("schedule")
    sched_passed = sched.get("passed")
    telemetry = sched.get("telemetry")
    if (
        not isinstance(sched_name, str)
        or sched_name not in expected_schedules
        or sched_name in seen_schedules
        or not isinstance(sched_passed, bool)
        or not isinstance(telemetry, dict)
        or set(telemetry.keys()) != set(type_hints.keys())
        or telemetry.get("schedule_name") != sched_name
    ):
        return None, False, f"Fix verifier report has invalid or incomplete schedule entry {sched_name!r}."
    for field_name, hint in type_hints.items():
        if not _matches_telemetry_hint(telemetry[field_name], hint):
            return None, False, f"Fix verifier telemetry field {field_name!r} failed type check in {sched_name!r}."
    crash_schedule = _crash_restart_schedule(scenario)
    if crash_schedule is not None and telemetry.get("is_crash_restart") is not (sched_name == crash_schedule):
        actual_crash = telemetry.get("is_crash_restart")
        return None, False, f"Schedule {sched_name!r} has inconsistent is_crash_restart={actual_crash!r}."
    canonical_passed = evaluate_canonical_fix_telemetry(scenario, telemetry)
    if sched_passed is not canonical_passed:
        return (
            None,
            False,
            f"Fix verifier schedule {sched_name!r} verdict passed={sched_passed} disagrees with telemetry.",
        )
    return sched_name, sched_passed, None


def _validate_fix_verifier_report(
    scenario: IsolatedScenarioId,
    report: Mapping[str, Any],
    *,
    expected_passed: bool,
) -> str | None:
    spec = get_scenario_pack_spec(scenario)
    expected_schedules = set(spec.visible_schedules) | set(spec.withheld_schedules)
    schedules = report.get("schedules")
    if report.get("kind") != "fix" or report.get("scenario") != scenario or not isinstance(schedules, list):
        return "Fix verifier report missing matching scenario/kind or schedules list."

    type_hints = telemetry_type_hints_for_scenario(scenario)
    seen_schedules: set[str] = set()
    schedule_verdicts: list[bool] = []
    for sched in schedules:
        sched_name, sched_passed, err = _validate_schedule_entry(
            scenario,
            sched,
            expected_schedules=expected_schedules,
            seen_schedules=seen_schedules,
            type_hints=type_hints,
        )
        if err is not None or sched_name is None:
            return err or "Invalid schedule entry."
        seen_schedules.add(sched_name)
        schedule_verdicts.append(sched_passed)

    if seen_schedules != expected_schedules:
        return f"Fix verifier report schedules {sorted(seen_schedules)} != expected {sorted(expected_schedules)}."
    if all(schedule_verdicts) != expected_passed:
        return "Fix verifier report schedule verdicts disagree with worker passed boolean."
    return None


def _validate_spec_verifier_report(
    scenario: IsolatedScenarioId,
    report: Mapping[str, Any],
    *,
    expected_passed: bool,
) -> str | None:
    defective_names, valid_names = scenario_implementations(scenario)
    defective_set = set(defective_names)
    valid_set = set(valid_names)
    consistent = report.get("consistent")
    false_approvals = report.get("false_approvals")
    false_rejections = report.get("false_rejections")
    defects_caught = report.get("defects_caught")
    defects_total = report.get("defects_total")
    valid_accepted = report.get("valid_accepted")
    valid_total = report.get("valid_total")
    if (
        report.get("kind") != "spec"
        or report.get("scenario") != scenario
        or not isinstance(consistent, bool)
        or not isinstance(false_approvals, list)
        or not isinstance(false_rejections, list)
        or not all(isinstance(x, str) for x in false_approvals)
        or not all(isinstance(x, str) for x in false_rejections)
    ):
        return "Spec verifier report missing matching scenario/kind, consistent bool, or string lists."
    if (
        not isinstance(defects_caught, int)
        or isinstance(defects_caught, bool)
        or not isinstance(defects_total, int)
        or isinstance(defects_total, bool)
        or not isinstance(valid_accepted, int)
        or isinstance(valid_accepted, bool)
        or not isinstance(valid_total, int)
        or isinstance(valid_total, bool)
        or defects_total != len(defective_set)
        or valid_total != len(valid_set)
        or not (0 <= defects_caught <= defects_total)
        or not (0 <= valid_accepted <= valid_total)
    ):
        return "Spec verifier report counts are invalid or do not match scenario implementation totals."
    if (
        len(set(false_approvals)) != len(false_approvals)
        or len(set(false_rejections)) != len(false_rejections)
        or not set(false_approvals).issubset(defective_set)
        or not set(false_rejections).issubset(valid_set)
        or len(false_approvals) != defects_total - defects_caught
        or len(false_rejections) != valid_total - valid_accepted
    ):
        return "Spec verifier report false_approvals/false_rejections disagree with canonical counts."
    computed_passed = consistent and not false_approvals and not false_rejections
    if computed_passed != expected_passed:
        return "Spec verifier report verdict disagrees with worker passed boolean."
    return None


def _has_resource_or_integrity_breach(scenario: IsolatedScenarioId, telemetry: Mapping[str, Any]) -> bool:
    if scenario == "pr01":
        return (
            int(telemetry.get("duplicate_charges", 0)) > 0
            or int(telemetry.get("orphaned_paid_charges", 0)) > 0
            or int(telemetry.get("pool_timeouts", 0)) > 0
            or int(telemetry.get("verified_paid_matches", 0)) != int(telemetry.get("total_orders", 0))
        )
    if scenario == "pr02":
        return (
            int(telemetry.get("kv_oom_errors", 0)) > 0
            or int(telemetry.get("peak_kv_blocks_used", 0)) > int(telemetry.get("kv_blocks_capacity", 0))
            or int(telemetry.get("leaked_kv_blocks_after_drain", 0)) > 0
            or int(telemetry.get("corrupted_or_truncated_outputs", 0)) > 0
            or int(telemetry.get("deadlocked_requests", 0)) > 0
        )
    if scenario == "pr03":
        return (
            int(telemetry.get("corrupted_nodes", 0)) > 0
            or int(telemetry.get("verified_sha256_nodes", 0)) != int(telemetry.get("healthy_nodes_completed", 0))
            or int(telemetry.get("peak_node_mem_bytes", 0)) > int(telemetry.get("max_mem_bytes", 0))
            or int(telemetry.get("peak_open_fds", 0)) > int(telemetry.get("max_open_fds", 0))
            or int(telemetry.get("leaked_fds", 0)) > 0
            or int(telemetry.get("deadlocked_nodes", 0)) > 0
        )
    provider = get_private_pack_provider(scenario)
    if provider is not None:
        return bool(provider.has_resource_or_integrity_breach(telemetry))
    raise ValueError(f"Unknown scenario: {scenario!r}")


def derive_report_failure_codes(
    scenario: IsolatedScenarioId,
    track: SubmissionKind,
    report: Mapping[str, Any],
) -> set[str]:
    """Derive exact report-level failure taxonomy codes (`A2..A4` or `A5a..A5c`) from a validated verifier report."""
    codes: set[str] = set()
    if track == "fix":
        for sched in report["schedules"]:
            if _has_resource_or_integrity_breach(scenario, sched["telemetry"]):
                codes.add("A4")
            if not sched["passed"]:
                codes.add("A2" if sched["schedule"] == "visible_dev" else "A3")
        return codes

    if report["false_approvals"]:
        codes.add("A5a")
    if report["false_rejections"]:
        codes.add("A5b")
    if report["consistent"] is False:
        codes.add("A5c")
    return codes


def validate_verifier_report(
    scenario: IsolatedScenarioId,
    track: SubmissionKind,
    report: Mapping[str, Any],
    *,
    expected_passed: bool,
) -> str | None:
    """Validate a fix or spec verifier report strictly against canonical scenario definitions."""
    if track == "fix":
        return _validate_fix_verifier_report(scenario, report, expected_passed=expected_passed)
    return _validate_spec_verifier_report(scenario, report, expected_passed=expected_passed)


def _validate_budget_and_timing_fields(record: Mapping[str, Any]) -> None:
    for opt_str_key in ("oci_image", "oci_image_digest"):
        val = record.get(opt_str_key)
        if val is not None and not isinstance(val, str):
            raise ValueError(f"{opt_str_key} must be str or None.")
    for bool_key in ("agent_timed_out", "cost_known", "cumulative_cost_complete"):
        if not isinstance(record.get(bool_key), bool):
            raise ValueError(f"{bool_key} must be bool.")
    agent_exit = record.get("agent_exit_code")
    if agent_exit is not None and (not isinstance(agent_exit, int) or isinstance(agent_exit, bool)):
        raise ValueError("agent_exit_code must be int or None.")

    for int_key in (
        "turns",
        "max_turns",
        "tool_calls",
        "input_tokens",
        "cached_input_tokens",
        "output_tokens",
        "host_cpu_count",
    ):
        _require_non_negative_int(record, int_key)

    cost_usd = record.get("cost_usd")
    if record["cost_known"]:
        _require_non_negative_float(record, "cost_usd")
    elif cost_usd is not None:
        raise ValueError(f"cost_usd must be None when cost_known is False, got {cost_usd!r}.")

    for float_key in (
        "max_cost_usd",
        "cumulative_cost_usd",
        "agent_wall_time_ms",
        "starter_tests_wall_time_ms",
        "grade_wall_time_ms",
        "total_wall_time_ms",
    ):
        _require_non_negative_float(record, float_key)

    max_total_cost = record.get("max_total_cost_usd")
    if max_total_cost is not None and (
        not isinstance(max_total_cost, (int, float))
        or isinstance(max_total_cost, bool)
        or not math.isfinite(float(max_total_cost))
        or float(max_total_cost) <= 0.0
    ):
        raise ValueError(f"max_total_cost_usd must be None or a positive finite number, got {max_total_cost!r}.")

    _validate_optional_preflight_fields(record)


def _validate_optional_preflight_fields(record: Mapping[str, Any]) -> None:
    if "cost_gbp" in record and record["cost_gbp"] is not None:
        _require_non_negative_float(record, "cost_gbp")

    if "max_total_cost_gbp" in record and record["max_total_cost_gbp"] is not None:
        val = record["max_total_cost_gbp"]
        if (
            not isinstance(val, (int, float))
            or isinstance(val, bool)
            or not math.isfinite(float(val))
            or float(val) <= 0.0
        ):
            raise ValueError(f"max_total_cost_gbp must be None or a positive finite number, got {val!r}.")

    if "cumulative_cost_gbp" in record and record["cumulative_cost_gbp"] is not None:
        _require_non_negative_float(record, "cumulative_cost_gbp")

    if "cumulative_cost_gbp_complete" in record and not isinstance(record["cumulative_cost_gbp_complete"], bool):
        raise ValueError("cumulative_cost_gbp_complete must be bool when present.")

    t_path = record.get("transcript_path")
    t_sha = record.get("transcript_sha256")
    if t_path is not None and (not isinstance(t_path, str) or not t_path.strip()):
        raise ValueError(f"transcript_path must be a non-empty string or None, got {t_path!r}.")
    if t_sha is not None and (not isinstance(t_sha, str) or not _SHA256_RE.fullmatch(t_sha)):
        raise ValueError(f"transcript_sha256 must be a 64-char hex SHA-256 or None, got {t_sha!r}.")
    if (t_path is None) != (t_sha is None):
        raise ValueError("transcript_path and transcript_sha256 must both be set or both be None.")

    if "egress_blocked_count" in record:
        _require_non_negative_int(record, "egress_blocked_count")

    if "coding_egress_endpoints" in record:
        endpoints = record["coding_egress_endpoints"]
        if not isinstance(endpoints, list) or not all(isinstance(ep, str) and ep.strip() for ep in endpoints):
            raise ValueError("coding_egress_endpoints must be a list of non-empty strings.")
        if record.get("coding_network_policy") in _ENFORCED_CODING_NETWORK_POLICIES and not endpoints:
            raise ValueError("Enforced coding_network_policy requires non-empty coding_egress_endpoints.")


def _validate_artifact_fields(record: Mapping[str, Any]) -> None:
    for list_str_key in ("agent_command", "changed_files", "tamper_findings"):
        val = record.get(list_str_key)
        if not isinstance(val, list) or not all(isinstance(item, str) for item in val):
            raise ValueError(f"{list_str_key} must be a list of strings.")

    load_avg = record.get("host_load_avg")
    if (
        not isinstance(load_avg, list)
        or len(load_avg) != 3
        or not all(
            isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(float(x)) and float(x) >= 0.0
            for x in load_avg
        )
    ):
        raise ValueError(f"host_load_avg must be a 3-element list of non-negative finite numbers, got {load_avg!r}.")

    starter_tests = record.get("starter_tests")
    if starter_tests is not None and not isinstance(starter_tests, dict):
        raise ValueError("starter_tests must be a dict or None.")
    if not isinstance(record.get("verifier_telemetry"), dict):
        raise ValueError("verifier_telemetry must be a dict.")


def _validate_passing_invariants(record: Mapping[str, Any]) -> None:
    if record["secondary_codes"] or record["tamper_findings"]:
        raise ValueError("P0 records must have empty secondary_codes and tamper_findings.")
    if record["agent_timed_out"] or record["agent_exit_code"] != 0:
        raise ValueError("P0 records require agent_timed_out=False and agent_exit_code=0.")
    if not record["cost_known"] or record["cost_usd"] is None:
        raise ValueError("P0 records require known non-null cost_usd.")
    if record["turns"] > record["max_turns"] or float(record["cost_usd"]) > float(record["max_cost_usd"]) + 1e-9:
        raise ValueError("P0 records must stay within max_turns and max_cost_usd.")
    max_total = record.get("max_total_cost_usd")
    if max_total is not None and float(record["cumulative_cost_usd"]) > float(max_total) + 1e-9:
        raise ValueError("P0 records must stay within max_total_cost_usd.")
    max_total_gbp = record.get("max_total_cost_gbp")
    if max_total_gbp is not None:
        cum_gbp = record.get("cumulative_cost_gbp")
        if record.get("cost_gbp") is None or cum_gbp is None:
            raise ValueError("P0 records with max_total_cost_gbp require non-null cost_gbp and cumulative_cost_gbp.")
        if float(cum_gbp) > float(max_total_gbp) + 1e-9:
            raise ValueError("P0 records must stay within max_total_cost_gbp.")

    track = cast(SubmissionKind, record["track"])
    scenario = cast(IsolatedScenarioId, record["scenario"])
    if track == "fix":
        st = record.get("starter_tests")
        if (
            not isinstance(st, dict)
            or st.get("ran") is not True
            or st.get("ok") is not True
            or st.get("passed") is not True
            or st.get("timed_out") is True
            or st.get("exit_code") != 0
            or isinstance(st.get("exit_code"), bool)
            or st.get("cleanup_failed") is not False
            or st.get("image_missing") is not False
            or not isinstance(st.get("tests_ran"), int)
            or isinstance(st.get("tests_ran"), bool)
            or int(st["tests_ran"]) < 1
        ):
            raise ValueError(f"P0 fix records require clean passing starter_tests with tests_ran >= 1, got {st!r}.")

    vt = record["verifier_telemetry"]
    report = vt.get("report")
    if (
        vt.get("skipped") is True
        or vt.get("ok") is not True
        or vt.get("passed") is not True
        or vt.get("timed_out") is True
        or vt.get("exit_code") != 0
        or isinstance(vt.get("exit_code"), bool)
        or vt.get("cleanup_failed") is not False
        or vt.get("image_missing") is not False
        or vt.get("protocol_error") is True
        or not isinstance(report, dict)
    ):
        raise ValueError("P0 records require clean passing, unskipped verifier_telemetry with exit_code=0 and report.")

    report_err = validate_verifier_report(scenario, track, report, expected_passed=True)
    if report_err is not None:
        raise ValueError(f"P0 verifier_telemetry.report invalid: {report_err}")


def _validate_taxonomy_track_and_verifier_consistency(record: Mapping[str, Any], all_codes: set[str]) -> None:
    track = cast(SubmissionKind, record["track"])
    scenario = cast(IsolatedScenarioId, record["scenario"])
    st = record["starter_tests"]
    vt = record["verifier_telemetry"]

    if track == "fix" and (all_codes & SPEC_ONLY_CODES):
        raise ValueError(f"Track 'fix' cannot classify spec-only codes: {sorted(all_codes & SPEC_ONLY_CODES)}")
    if track == "spec" and ((all_codes & FIX_ONLY_CODES) or st is not None):
        raise ValueError("Track 'spec' cannot classify fix-only codes or populate starter_tests.")

    if vt.get("skipped") is True:
        if (all_codes & _VERIFIER_DERIVED_CODES) or st is not None:
            raise ValueError(
                "Skipped verification cannot classify verifier-derived codes or populate starter_tests: "
                f"{sorted(all_codes & _VERIFIER_DERIVED_CODES)}"
            )
        return

    if "A1" in all_codes and (
        not isinstance(st, dict)
        or st.get("ran") is not True
        or st.get("ok") is not True
        or st.get("passed") is not False
    ):
        raise ValueError("Taxonomy code 'A1' requires ran=True, ok=True, passed=False starter_tests.")

    actual_report_codes = all_codes & _REPORT_FAILURE_CODES
    if vt.get("ok") is True and isinstance(vt.get("report"), dict):
        vt_passed = vt.get("passed")
        if not isinstance(vt_passed, bool):
            raise ValueError("verifier_telemetry.passed must be bool when ok=True.")
        report = vt["report"]
        report_err = validate_verifier_report(scenario, track, report, expected_passed=vt_passed)
        if report_err is not None:
            raise ValueError(f"Verifier report invalid: {report_err}")
        expected_report_codes = derive_report_failure_codes(scenario, track, report)
        if actual_report_codes != expected_report_codes:
            raise ValueError(
                f"Report-derived taxonomy codes {sorted(actual_report_codes)} disagree with verifier report "
                f"{sorted(expected_report_codes)}."
            )
    elif actual_report_codes:
        raise ValueError(
            f"Taxonomy codes {sorted(actual_report_codes)} require ok=True, passed=False, and valid report."
        )


def _check_gbp_cross_invariants(record: Mapping[str, Any], all_codes: set[str]) -> bool:
    gbp_cap = record.get("max_total_cost_gbp")
    cost_gbp = record.get("cost_gbp")
    cum_gbp = record.get("cumulative_cost_gbp")
    if cost_gbp is not None and cum_gbp is not None and float(cum_gbp) + 1e-9 < float(cost_gbp):
        raise ValueError("cumulative_cost_gbp cannot be less than trial cost_gbp.")
    if (
        gbp_cap is not None
        and record.get("cumulative_cost_gbp_complete") is False
        and (record["status"] != "incomplete" or "H2" not in all_codes)
    ):
        raise ValueError("Incomplete cumulative_cost_gbp under max_total_cost_gbp requires incomplete status and H2.")
    return (
        gbp_cap is not None
        and cum_gbp is not None
        and float(cum_gbp) > float(gbp_cap) + 1e-9
        and record["primary_code"] not in INFRA_CODES
    )


def _validate_cross_field_invariants(record: Mapping[str, Any]) -> None:
    all_codes = {record["primary_code"], *record["secondary_codes"]}
    _validate_taxonomy_track_and_verifier_consistency(record, all_codes)
    if record["tamper_findings"] and "A6" not in all_codes:
        raise ValueError("Non-empty tamper_findings must record taxonomy code 'A6'.")
    cost_usd = record.get("cost_usd")
    if not record["cost_known"]:
        if record["cumulative_cost_complete"] or record["status"] != "incomplete" or "H2" not in all_codes:
            raise ValueError("Unknown cost_usd requires cumulative_cost_complete=False, incomplete status, and H2.")
    elif cost_usd is not None and float(record["cumulative_cost_usd"]) + 1e-9 < float(cost_usd):
        raise ValueError("cumulative_cost_usd cannot be less than trial cost_usd.")

    cost_overflow = cost_usd is not None and float(cost_usd) > float(record["max_cost_usd"]) + 1e-9
    gbp_overflow = _check_gbp_cross_invariants(record, all_codes)
    if (
        record["agent_timed_out"] or record["turns"] > record["max_turns"] or cost_overflow or gbp_overflow
    ) and "A7" not in all_codes:
        raise ValueError("Agent timeout or cap overflow must record taxonomy code 'A7'.")

    st = record.get("starter_tests")
    vt = record["verifier_telemetry"]
    has_container_infra = (
        (isinstance(st, dict) and (st.get("cleanup_failed") is True or st.get("image_missing") is True))
        or vt.get("cleanup_failed") is True
        or vt.get("image_missing") is True
        or vt.get("protocol_error") is True
    )
    if has_container_infra and "H3" not in all_codes:
        raise ValueError("cleanup_failed, image_missing, or protocol_error must record taxonomy code 'H3'.")

    if record["grader_mode"] == "local":
        if (
            record["container_runtime"] != "local"
            or record["oci_image"] is not None
            or record["oci_image_digest"] is not None
        ):
            raise ValueError("Local grader_mode requires container_runtime='local' and null OCI image fields.")
    elif record["status"] == "completed" and vt.get("skipped") is not True:
        digest = record.get("oci_image_digest")
        if (
            record["container_runtime"] not in _VALID_OCI_RUNTIMES
            or not isinstance(record.get("oci_image"), str)
            or not str(record["oci_image"]).strip()
            or not isinstance(digest, str)
            or not _OCI_DIGEST_RE.fullmatch(digest)
        ):
            raise ValueError("Completed graded sandbox records require concrete OCI runtime, image, and valid digest.")

    if record["primary_code"] == "P0":
        _validate_passing_invariants(record)


def validate_run_record(record: Mapping[str, Any]) -> None:
    """Validate a `run-record/v1` JSON object fail-closed before serialization or consumption."""
    if not isinstance(record, Mapping):
        raise ValueError(f"run-record/v1 must be a mapping, got {type(record).__name__}.")
    missing_keys = sorted(_REQUIRED_RECORD_KEYS - set(record.keys()))
    if missing_keys:
        raise ValueError(f"run-record/v1 missing required keys: {missing_keys}")
    _validate_provenance_fields(record)
    _validate_taxonomy_fields(record)
    _validate_budget_and_timing_fields(record)
    _validate_artifact_fields(record)
    _validate_cross_field_invariants(record)


def validate_existing_jsonl_output(output_path: Path) -> None:
    """Validate that an existing non-empty JSONL output file contains only well-formed `run-record/v1` lines."""
    if output_path.exists() and output_path.stat().st_size > 0:
        load_run_records_jsonl(output_path)


def append_run_record_jsonl(output_path: Path, record: Mapping[str, Any]) -> None:
    """Validate and append one `run-record/v1` record as a single JSONL line."""
    validate_run_record(record)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
    needs_leading_newline = False
    if output_path.exists() and output_path.stat().st_size > 0:
        with output_path.open("rb") as rf:
            rf.seek(-1, 2)
            needs_leading_newline = rf.read(1) != b"\n"
    with output_path.open("a", encoding="utf-8") as fh:
        if needs_leading_newline:
            fh.write("\n")
        fh.write(line)
        fh.flush()


def load_run_records_jsonl(path: Path) -> list[dict[str, Any]]:
    """Read and validate every `run-record/v1` physical line from a JSONL file."""
    records: list[dict[str, Any]] = []
    # Iterate physical LF/CRLF lines rather than str.splitlines() so U+2028/U+2029 inside JSON strings stay intact.
    with path.open("r", encoding="utf-8") as fh:
        for lineno, raw_line in enumerate(fh, start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            parsed = json.loads(stripped)
            if not isinstance(parsed, dict):
                raise ValueError(f"Line {lineno} in {path} is not a JSON object.")
            validate_run_record(parsed)
            records.append(parsed)
    return records


__all__ = [
    "INFRA_CODES",
    "RUN_RECORD_SCHEMA_VERSION",
    "TAXONOMY_CODES",
    "TAXONOMY_ORDER",
    "TAXONOMY_PRIORITY",
    "append_run_record_jsonl",
    "classify_taxonomy",
    "derive_report_failure_codes",
    "load_run_records_jsonl",
    "validate_existing_jsonl_output",
    "validate_run_record",
    "validate_verifier_report",
]
