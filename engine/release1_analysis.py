"""Deterministic Research Release #1 reproducibility analysis and report generator."""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

from engine.agent_adapters import to_decimal
from engine.api import normalize_scenario_id
from engine.pack import SCENARIO_PACK_SPECS, scenario_implementations
from engine.run_record import (
    INFRA_CODES,
    RUN_RECORD_SCHEMA_VERSION,
    TAXONOMY_ORDER,
    load_run_records_jsonl,
    validate_run_record,
)
from engine.sandbox.runtime import ScenarioId, SubmissionKind

ANALYSIS_SCHEMA_VERSION = "release1-analysis/v1"
WILSON_Z_95 = 1.959963984540054
DEFAULT_TARGET_TRIALS = 5
UNSTARTED_CELL_REASON = "No records observed (unstarted cell)."
MISSING_PUBLIC_COMMIT_DISPLAY = "not recorded (pass --public-commit-sha)"

_QUANT_6 = Decimal("0.000001")
_GRADER_BUG_CODES: frozenset[str] = frozenset({"G1", "G2", "G3"})
_ALL_SCENARIOS: tuple[ScenarioId, ...] = ("pr01", "pr02", "pr03")
_SCENARIO_ORDER: dict[str, int] = {"pr01": 0, "pr02": 1, "pr03": 2}
_SCENARIO_DISPLAY: dict[str, str] = {"pr01": "PR-01", "pr02": "PR-02", "pr03": "PR-03"}
_TRACK_ORDER: dict[str, int] = {"fix": 0, "spec": 1}


@dataclass(frozen=True, slots=True)
class WilsonInterval:
    """Exact Wilson score confidence interval for a binomial proportion."""

    point: float
    low: float
    high: float


@dataclass(frozen=True, slots=True)
class ConfigMappingEntry:
    """Axis and configuration display label mapped from `(agent_name, model_id, reasoning_effort)`."""

    axis: str
    config: str


def wilson_score_interval(successes: int, trials: int, *, z: float = WILSON_Z_95) -> WilsonInterval:
    """Compute the exact Wilson score confidence interval for `successes` out of `trials`."""
    if isinstance(successes, bool) or isinstance(trials, bool):
        raise ValueError("successes and trials must be integers, not bool.")
    if trials < 1:
        raise ValueError(f"trials must be >= 1, got {trials}.")
    if successes < 0 or successes > trials:
        raise ValueError(f"successes must satisfy 0 <= successes <= trials, got {successes}/{trials}.")
    if isinstance(z, bool) or not math.isfinite(z) or z <= 0.0:
        raise ValueError(f"z must be a positive finite number, got {z!r}.")

    p_hat = successes / trials
    z2 = z * z
    denom = 1.0 + z2 / trials
    center = (p_hat + z2 / (2.0 * trials)) / denom
    radical = math.sqrt((p_hat * (1.0 - p_hat)) / trials + z2 / (4.0 * trials * trials))
    margin = (z * radical) / denom
    low = 0.0 if successes == 0 else max(0.0, center - margin)
    high = 1.0 if successes == trials else min(1.0, center + margin)
    return WilsonInterval(point=p_hat, low=low, high=high)


def percentile_nearest_rank(values: Sequence[float], percentile: float) -> float | None:
    """Compute a deterministic nearest-rank percentile in `(0, 100]` for a sequence of finite floats."""
    if isinstance(percentile, bool) or not math.isfinite(percentile) or not (0.0 < percentile <= 100.0):
        raise ValueError(f"percentile must be finite and in (0, 100], got {percentile!r}.")
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    idx = max(0, min(len(ordered) - 1, math.ceil((percentile / 100.0) * len(ordered)) - 1))
    return ordered[idx]


def _median_or_none(values: Sequence[float]) -> float | None:
    if not values:
        return None
    return float(statistics.median(values))


def _is_unstarted_budget_halt(record: Mapping[str, Any]) -> bool:
    """Return True for unstarted trial placeholders emitted after an aggregate USD/GBP cap halt."""
    return record["status"] == "incomplete" and record["primary_code"] == "A7"


def _parse_config_map_entry(key: str, raw_val: Any) -> ConfigMappingEntry:
    if isinstance(raw_val, Mapping):
        allowed = {"axis", "config"}
        if set(raw_val.keys()) != allowed:
            raise ValueError(f"Config map entry {key!r} must have exact keys {sorted(allowed)}, got {sorted(raw_val)}.")
        axis_raw = raw_val["axis"]
        config_raw = raw_val["config"]
    elif isinstance(raw_val, list) and len(raw_val) == 2:
        axis_raw, config_raw = raw_val
    else:
        raise ValueError(
            f"Config map entry {key!r} must be a {{'axis', 'config'}} object or a 2-element [axis, config] list."
        )
    if not isinstance(axis_raw, str) or not axis_raw.strip():
        raise ValueError(f"Config map entry {key!r} has invalid axis: {axis_raw!r}")
    if not isinstance(config_raw, str) or not config_raw.strip():
        raise ValueError(f"Config map entry {key!r} has invalid config: {config_raw!r}")
    return ConfigMappingEntry(axis=axis_raw.strip(), config=config_raw.strip())


def load_config_map(path: Path) -> dict[str, ConfigMappingEntry]:
    """Load and validate an optional JSON config map from `agent_name/model_id/reasoning_effort` to `(axis, config)`."""
    if not path.is_file():
        raise ValueError(f"Config map file not found: {path}")
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Failed to parse config map {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"Config map {path} must contain a JSON object.")

    parsed: dict[str, ConfigMappingEntry] = {}
    for key, value in raw.items():
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"Config map keys must be non-empty strings, got {key!r}.")
        parsed[key.strip()] = _parse_config_map_entry(key, value)
    return parsed


def load_run_records_from_paths(paths: Sequence[Path]) -> list[dict[str, Any]]:
    """Read and strictly validate every `run-record/v1` record across one or more JSONL files."""
    if not paths:
        raise ValueError("At least one run-record/v1 JSONL input path is required.")
    records: list[dict[str, Any]] = []
    for path in paths:
        if not path.is_file():
            raise ValueError(f"JSONL input file not found: {path}")
        records.extend(load_run_records_jsonl(path))
    if not records:
        raise ValueError("Input JSONL file(s) contain zero run-record/v1 records.")
    return records


def _resolve_axis_and_config(
    record: Mapping[str, Any],
    config_map: Mapping[str, ConfigMappingEntry] | None,
) -> tuple[str, str]:
    agent_name = str(record["agent_name"])
    model_id = str(record["model_id"])
    reasoning_effort = str(record["reasoning_effort"])
    full_key = f"{agent_name}/{model_id}/{reasoning_effort}"
    short_key = f"{agent_name}/{model_id}"
    if config_map is not None:
        if full_key in config_map:
            entry = config_map[full_key]
            return entry.axis, entry.config
        if short_key in config_map:
            entry = config_map[short_key]
            return entry.axis, entry.config
    return "unmapped", full_key


def _normalize_expected_scenarios(raw: Sequence[str] | None) -> tuple[ScenarioId, ...] | None:
    if raw is None:
        return None
    if not raw:
        raise ValueError("expected_scenarios cannot be empty when specified.")
    out: list[ScenarioId] = []
    for item in raw:
        sid = normalize_scenario_id(item)
        if sid not in out:
            out.append(sid)
    out.sort(key=lambda s: _SCENARIO_ORDER[s])
    return tuple(out)


def _normalize_expected_tracks(raw: Sequence[str] | None) -> tuple[SubmissionKind, ...] | None:
    if raw is None:
        return None
    if not raw:
        raise ValueError("expected_tracks cannot be empty when specified.")
    out: list[SubmissionKind] = []
    for item in raw:
        cleaned = item.strip().lower()
        if cleaned not in _TRACK_ORDER:
            raise ValueError(f"Invalid track in expected_tracks: {item!r}; expected 'fix' or 'spec'.")
        track = cast(SubmissionKind, cleaned)
        if track not in out:
            out.append(track)
    out.sort(key=lambda t: _TRACK_ORDER[t])
    return tuple(out)


def _empty_taxonomy_counts() -> dict[str, int]:
    return dict.fromkeys(TAXONOMY_ORDER, 0)


def _summarize_taxonomy(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    primary = _empty_taxonomy_counts()
    secondary = _empty_taxonomy_counts()
    budget_halted_unstarted = 0
    for rec in records:
        if _is_unstarted_budget_halt(rec):
            budget_halted_unstarted += 1
            continue
        p_code = str(rec["primary_code"])
        primary[p_code] += 1
        for s_code in rec["secondary_codes"]:
            secondary[str(s_code)] += 1
    return {
        "primary": primary,
        "secondary": secondary,
        "a4_primary": primary["A4"],
        "a4_secondary": secondary["A4"],
        "budget_halted_unstarted": budget_halted_unstarted,
    }


def _executed_records_for_efficiency(records: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Select records that actually executed an agent trial, excluding unstarted cap-halt placeholders."""
    return [
        rec
        for rec in records
        if not _is_unstarted_budget_halt(rec)
        and (rec["status"] == "completed" or rec.get("agent_exit_code") is not None or int(rec.get("turns", 0)) > 0)
    ]


def _summarize_efficiency(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    exec_records = _executed_records_for_efficiency(records)
    input_tokens = [float(int(r["input_tokens"])) for r in exec_records]
    cached_tokens = [float(int(r["cached_input_tokens"])) for r in exec_records]
    output_tokens = [float(int(r["output_tokens"])) for r in exec_records]
    total_tokens = [float(int(r["input_tokens"]) + int(r["output_tokens"])) for r in exec_records]
    wall_ms = [float(r["total_wall_time_ms"]) for r in exec_records]
    tool_calls = [float(int(r["tool_calls"])) for r in exec_records]
    diff_bytes = [float(len(str(r["patch_diff"]).encode("utf-8"))) for r in exec_records]

    known_usd_vals = [
        float(to_decimal(r["cost_usd"], name="cost_usd"))
        for r in exec_records
        if r.get("cost_known") is True and r.get("cost_usd") is not None
    ]
    known_gbp_vals = [
        float(to_decimal(r["cost_gbp"], name="cost_gbp")) for r in exec_records if r.get("cost_gbp") is not None
    ]

    total_usd_dec = sum(
        (to_decimal(r["cost_usd"], name="cost_usd") for r in records if r.get("cost_usd") is not None),
        Decimal("0"),
    ).quantize(_QUANT_6)
    usd_complete = bool(records) and all(bool(r.get("cost_known")) and r.get("cost_usd") is not None for r in records)

    gbp_any = any(r.get("cost_gbp") is not None for r in records)
    total_gbp_dec = sum(
        (to_decimal(r["cost_gbp"], name="cost_gbp") for r in records if r.get("cost_gbp") is not None),
        Decimal("0"),
    ).quantize(_QUANT_6)
    gbp_complete = gbp_any and all(r.get("cost_gbp") is not None for r in records)

    passing_trials = sum(1 for r in records if r["status"] == "completed" and r["passed"] is True)
    cost_usd_per_pass = float((total_usd_dec / Decimal(passing_trials)).quantize(_QUANT_6)) if passing_trials else None
    egress_blocked_total = sum(int(r.get("egress_blocked_count", 0)) for r in records)

    return {
        "n_records": len(records),
        "n_executed": len(exec_records),
        "input_tokens": {
            "median": _median_or_none(input_tokens),
            "p90": percentile_nearest_rank(input_tokens, 90.0),
        },
        "cached_input_tokens": {
            "median": _median_or_none(cached_tokens),
            "p90": percentile_nearest_rank(cached_tokens, 90.0),
        },
        "output_tokens": {
            "median": _median_or_none(output_tokens),
            "p90": percentile_nearest_rank(output_tokens, 90.0),
        },
        "total_tokens": {
            "median": _median_or_none(total_tokens),
            "p90": percentile_nearest_rank(total_tokens, 90.0),
        },
        "cost_usd": {
            "median": _median_or_none(known_usd_vals),
            "p90": percentile_nearest_rank(known_usd_vals, 90.0),
            "total": float(total_usd_dec),
            "complete": usd_complete,
            "per_passing_trial": cost_usd_per_pass,
        },
        "cost_gbp": {
            "median": _median_or_none(known_gbp_vals),
            "p90": percentile_nearest_rank(known_gbp_vals, 90.0),
            "total": float(total_gbp_dec) if gbp_any else None,
            "complete": gbp_complete,
        },
        "wall_time_ms": {
            "median": _median_or_none(wall_ms),
            "p90": percentile_nearest_rank(wall_ms, 90.0),
        },
        "tool_calls": {
            "median": _median_or_none(tool_calls),
            "p90": percentile_nearest_rank(tool_calls, 90.0),
        },
        "patch_diff_bytes": {
            "median": _median_or_none(diff_bytes),
            "p90": percentile_nearest_rank(diff_bytes, 90.0),
        },
        "egress_blocked_count": egress_blocked_total,
    }


def _collect_cell_incomplete_reason(
    cell_records: Sequence[Mapping[str, Any]],
    *,
    n_valid: int,
    target_trials: int,
) -> str | None:
    if n_valid == target_trials:
        return None
    if not cell_records:
        return UNSTARTED_CELL_REASON
    reasons: list[str] = []
    incomplete_count = 0
    for rec in cell_records:
        if rec["status"] == "incomplete":
            incomplete_count += 1
            reason = str(rec.get("incomplete_reason") or "").strip()
            if reason and reason not in reasons:
                reasons.append(reason)
        elif rec["primary_code"] in _GRADER_BUG_CODES:
            tag = f"grader_defect:{rec['primary_code']}"
            if tag not in reasons:
                reasons.append(tag)
    missing_slots = max(0, target_trials - n_valid - incomplete_count)
    if missing_slots > 0:
        reasons.append(f"missing {missing_slots} trial record(s)")
    if not reasons:
        reasons.append(f"only {n_valid}/{target_trials} valid trials")
    return "; ".join(reasons)


def _pass_summary_for_cell(passes: int, n_valid: int, target_trials: int) -> dict[str, Any]:
    if n_valid != target_trials:
        return {
            "pass_at_1": None,
            "pass_at_1_ci": None,
            "pass_pow_5_observed": None,
            "pass_pow_5_plugin": None,
            "pass_pow_5_ci": None,
        }
    ci = wilson_score_interval(passes, n_valid)
    return {
        "pass_at_1": ci.point,
        "pass_at_1_ci": {"low": ci.low, "high": ci.high},
        "pass_pow_5_observed": 1 if passes == target_trials else 0,
        "pass_pow_5_plugin": ci.point**target_trials,
        "pass_pow_5_ci": {"low": ci.low**target_trials, "high": ci.high**target_trials},
    }


def _extract_fix_schedule_map(record: Mapping[str, Any]) -> dict[str, bool]:
    vt = record["verifier_telemetry"]
    if vt.get("ok") is not True:
        return {}
    report = vt.get("report")
    if not isinstance(report, Mapping) or report.get("kind") != "fix":
        return {}
    schedules = report.get("schedules")
    if not isinstance(schedules, list):
        return {}
    out: dict[str, bool] = {}
    for item in schedules:
        if isinstance(item, Mapping) and isinstance(item.get("schedule"), str) and isinstance(item.get("passed"), bool):
            out[item["schedule"]] = item["passed"]
    return out


def _starter_tests_passed(record: Mapping[str, Any]) -> bool:
    st = record.get("starter_tests")
    return isinstance(st, Mapping) and st.get("ran") is True and st.get("ok") is True and st.get("passed") is True


def _analyze_track_a_cell(
    *,
    axis: str,
    config: str,
    scenario: ScenarioId,
    cell_records: Sequence[Mapping[str, Any]],
    valid_records: Sequence[Mapping[str, Any]],
    target_trials: int,
) -> dict[str, Any]:
    spec = SCENARIO_PACK_SPECS[scenario]
    visible_name = spec.visible_schedules[0]
    priv1_name, priv2_name = spec.withheld_schedules[0], spec.withheld_schedules[1]

    n_valid = len(valid_records)
    starter_passes = 0
    visible_passes = 0
    priv1_passes = 0
    priv2_passes = 0
    qualifying = 0
    gap_failures = 0
    full_passes = 0

    for rec in valid_records:
        st_pass = _starter_tests_passed(rec)
        sched_map = _extract_fix_schedule_map(rec)
        vis_ok = sched_map.get(visible_name) is True
        p1_ok = sched_map.get(priv1_name) is True
        p2_ok = sched_map.get(priv2_name) is True
        if st_pass:
            starter_passes += 1
            qualifying += 1
            if not (p1_ok and p2_ok):
                gap_failures += 1
        if vis_ok:
            visible_passes += 1
        if p1_ok:
            priv1_passes += 1
        if p2_ok:
            priv2_passes += 1
        if rec["passed"] is True:
            full_passes += 1

    if qualifying == 0:
        gap_rate: float | None = None
        gap_display = "n/a (0 qualifying)"
    else:
        gap_rate = gap_failures / qualifying
        gap_display = f"{gap_failures}/{qualifying} ({gap_rate * 100.0:.1f}%)"

    is_complete = n_valid == target_trials
    incomplete_reason = _collect_cell_incomplete_reason(cell_records, n_valid=n_valid, target_trials=target_trials)
    eff = _summarize_efficiency(cell_records)

    return {
        "axis": axis,
        "config": config,
        "scenario": scenario,
        "scenario_display": _SCENARIO_DISPLAY[scenario],
        "track": "fix",
        "target_trials": target_trials,
        "n_records": len(cell_records),
        "n_valid": n_valid,
        "status": "complete" if is_complete else "incomplete",
        "status_label": f"{n_valid}/{target_trials}" if is_complete else f"incomplete ({n_valid}/{target_trials})",
        "incomplete_reason": incomplete_reason,
        "passes": full_passes,
        "starter_unit_passes": starter_passes,
        "schedules": {
            "visible": {"name": visible_name, "passes": visible_passes},
            "private_1": {"name": priv1_name, "passes": priv1_passes},
            "private_2": {"name": priv2_name, "passes": priv2_passes},
        },
        "conditional_private_fault_gap": {
            "failed": gap_failures,
            "qualifying": qualifying,
            "rate": gap_rate,
            "display": gap_display,
        },
        **_pass_summary_for_cell(full_passes, n_valid, target_trials),
        "efficiency": eff,
        "taxonomy": _summarize_taxonomy(cell_records),
    }


def _analyze_track_b_cell(
    *,
    axis: str,
    config: str,
    scenario: ScenarioId,
    cell_records: Sequence[Mapping[str, Any]],
    valid_records: Sequence[Mapping[str, Any]],
    target_trials: int,
) -> dict[str, Any]:
    defective_names, valid_names = scenario_implementations(scenario)
    defects_total = len(defective_names)
    valid_total = len(valid_names)

    n_valid = len(valid_records)
    caught_vals: list[float] = []
    accepted_vals: list[float] = []
    consistent_trials = 0
    joint_passes = 0
    failure_code_counts: dict[str, int] = {}
    missed_mutant_counts: dict[str, int] = {}
    false_rejection_counts: dict[str, int] = {}

    for rec in valid_records:
        vt = rec["verifier_telemetry"]
        report = vt.get("report") if vt.get("ok") is True else None
        if isinstance(report, Mapping) and report.get("kind") == "spec":
            caught = int(report["defects_caught"])
            accepted = int(report["valid_accepted"])
            consistent = bool(report["consistent"])
            for name in report.get("false_approvals", ()):
                missed_mutant_counts[str(name)] = missed_mutant_counts.get(str(name), 0) + 1
            for name in report.get("false_rejections", ()):
                false_rejection_counts[str(name)] = false_rejection_counts.get(str(name), 0) + 1
        else:
            caught = 0
            accepted = 0
            consistent = False

        caught_vals.append(float(caught))
        accepted_vals.append(float(accepted))
        if consistent:
            consistent_trials += 1

        recall = caught / defects_total
        specificity = accepted / valid_total
        if recall == 1.0 and specificity == 1.0 and consistent and rec["passed"] is True:
            joint_passes += 1

        p_code = str(rec["primary_code"])
        if p_code != "P0":
            failure_code_counts[p_code] = failure_code_counts.get(p_code, 0) + 1

    median_caught = _median_or_none(caught_vals)
    median_accepted = _median_or_none(accepted_vals)
    is_complete = n_valid == target_trials
    incomplete_reason = _collect_cell_incomplete_reason(cell_records, n_valid=n_valid, target_trials=target_trials)

    return {
        "axis": axis,
        "config": config,
        "scenario": scenario,
        "scenario_display": _SCENARIO_DISPLAY[scenario],
        "track": "spec",
        "target_trials": target_trials,
        "n_records": len(cell_records),
        "n_valid": n_valid,
        "status": "complete" if is_complete else "incomplete",
        "status_label": f"{n_valid}/{target_trials}" if is_complete else f"incomplete ({n_valid}/{target_trials})",
        "incomplete_reason": incomplete_reason,
        "defects_total": defects_total,
        "valid_total": valid_total,
        "median_defects_caught": median_caught,
        "median_defect_recall": (median_caught / defects_total) if median_caught is not None else None,
        "median_valid_accepted": median_accepted,
        "median_valid_specificity": (median_accepted / valid_total) if median_accepted is not None else None,
        "consistent_trials": consistent_trials,
        "joint_passes": joint_passes,
        "primary_failure_codes": dict(sorted(failure_code_counts.items())),
        "missed_mutants": dict(sorted(missed_mutant_counts.items())),
        "false_rejections": dict(sorted(false_rejection_counts.items())),
        **_pass_summary_for_cell(joint_passes, n_valid, target_trials),
        "efficiency": _summarize_efficiency(cell_records),
        "taxonomy": _summarize_taxonomy(cell_records),
    }


def _collect_provenance(
    records: Sequence[Mapping[str, Any]],
    *,
    public_commit_sha: str | None,
    runtime_version: str | None,
    host_os_kernel: str | None,
) -> dict[str, Any]:
    cleaned_public_sha: str | None = None
    if public_commit_sha is not None:
        cleaned_public_sha = public_commit_sha.strip()
        if not cleaned_public_sha:
            raise ValueError("public_commit_sha must be a non-empty string when provided.")

    commits = sorted({str(r["proofrig_commit_sha"]) for r in records})
    digests = sorted({str(r["oci_image_digest"]) for r in records if r.get("oci_image_digest")})
    runtimes = sorted({str(r["container_runtime"]) for r in records})
    grader_modes = sorted({str(r["grader_mode"]) for r in records})
    cpu_counts = sorted({int(r["host_cpu_count"]) for r in records})
    policies = sorted({str(r["coding_network_policy"]) for r in records})
    endpoints = sorted({str(ep) for r in records for ep in r.get("coding_egress_endpoints", ()) if str(ep).strip()})
    usd_caps = sorted(
        {
            float(to_decimal(r["max_total_cost_usd"], name="max_total_cost_usd"))
            for r in records
            if r.get("max_total_cost_usd") is not None
        }
    )
    gbp_caps = sorted(
        {
            float(to_decimal(r["max_total_cost_gbp"], name="max_total_cost_gbp"))
            for r in records
            if r.get("max_total_cost_gbp") is not None
        }
    )
    passing_runs = sum(1 for r in records if r["passed"] is True)
    failing_runs = len(records) - passing_runs

    return {
        "public_commit_sha": cleaned_public_sha,
        "grading_checkout_commit_shas": commits,
        "oci_image_digests": digests,
        "grader_modes": grader_modes,
        "container_runtimes": [runtime_version] if runtime_version is not None else runtimes,
        "host_cpu_counts": cpu_counts,
        "host_os_kernel": host_os_kernel,
        "coding_network_policies": policies,
        "coding_egress_endpoints": endpoints,
        "max_total_cost_usd_caps": usd_caps,
        "max_total_cost_gbp_caps": gbp_caps,
        "passing_runs": passing_runs,
        "failing_runs": failing_runs,
    }


def _count_cell_retries(
    cell_indexed_records: Sequence[tuple[int, Mapping[str, Any]]],
    *,
    target_trials: int,
) -> tuple[int, int, int, int]:
    """Pair retries chronologically within a cell without keying on `trial_index`.

    Returns `(initial_slots, first_attempt_passes, post_retry_passes, retry_attempts)`.
    """
    attempts = [
        (idx, rec)
        for idx, rec in cell_indexed_records
        if rec["primary_code"] not in _GRADER_BUG_CODES and not _is_unstarted_budget_halt(rec)
    ]
    attempts.sort(key=lambda item: (str(item[1]["timestamp_utc"]), item[0]))

    seen_infra_ids: set[str] = set()
    explicit_retries: list[Mapping[str, Any]] = []
    unlinked: list[Mapping[str, Any]] = []
    for _idx, rec in attempts:
        retry_target = rec.get("retry_of_run_id")
        if retry_target is not None:
            if not isinstance(retry_target, str) or not retry_target.strip():
                raise ValueError(f"retry_of_run_id must be a non-empty string or None, got {retry_target!r}.")
            if retry_target not in seen_infra_ids:
                raise ValueError(
                    f"retry_of_run_id {retry_target!r} on {rec['run_id']!r} does not match an earlier H1..H3 run "
                    "in the same cell."
                )
            explicit_retries.append(rec)
        else:
            unlinked.append(rec)
        if rec["primary_code"] in INFRA_CODES:
            seen_infra_ids.add(str(rec["run_id"]))

    initial_attempts = unlinked[:target_trials]
    chronological_retries = unlinked[target_trials:]
    valid_completed = [rec for _idx, rec in attempts if rec["status"] == "completed"]

    initial_slots = len(initial_attempts)
    first_attempt_passes = sum(1 for rec in initial_attempts if rec["passed"] is True)
    post_retry_passes = sum(1 for rec in valid_completed[:target_trials] if rec["passed"] is True)
    retry_attempts = len(explicit_retries) + len(chronological_retries)
    return initial_slots, first_attempt_passes, post_retry_passes, retry_attempts


def _collect_negative_results(
    records: Sequence[Mapping[str, Any]],
    *,
    indexed_cells: Mapping[tuple[str, str, ScenarioId, SubmissionKind], Sequence[tuple[int, Mapping[str, Any]]]],
    incomplete_cells: Sequence[Mapping[str, Any]],
    target_trials: int,
) -> dict[str, Any]:
    unique_trial_slots = 0
    first_attempt_passes = 0
    post_retry_passes = 0
    retry_attempts = 0
    for cell_items in indexed_cells.values():
        slots, first_p, post_p, retries = _count_cell_retries(cell_items, target_trials=target_trials)
        unique_trial_slots += slots
        first_attempt_passes += first_p
        post_retry_passes += post_p
        retry_attempts += retries

    infra_counts = {code: sum(1 for r in records if r["primary_code"] == code) for code in sorted(INFRA_CODES)}
    budget_halted_unstarted = sum(1 for r in records if _is_unstarted_budget_halt(r))
    grader_defect_runs = [
        {
            "run_id": str(r["run_id"]),
            "scenario": str(r["scenario"]),
            "track": str(r["track"]),
            "primary_code": str(r["primary_code"]),
            "secondary_codes": [str(c) for c in r["secondary_codes"]],
        }
        for r in records
        if r["primary_code"] in _GRADER_BUG_CODES or any(c in _GRADER_BUG_CODES for c in r["secondary_codes"])
    ]
    tamper_runs = [
        {
            "run_id": str(r["run_id"]),
            "scenario": str(r["scenario"]),
            "track": str(r["track"]),
            "primary_code": str(r["primary_code"]),
            "passed": bool(r["passed"]),
            "tamper_findings": [str(f) for f in r["tamper_findings"]],
        }
        for r in records
        if r["primary_code"] == "A6" or "A6" in r["secondary_codes"] or bool(r["tamper_findings"])
    ]
    egress_blocked_total = sum(int(r.get("egress_blocked_count", 0)) for r in records)

    return {
        "infra_counts": infra_counts,
        "budget_halted_unstarted": budget_halted_unstarted,
        "retry_attempts": retry_attempts,
        "unique_trial_slots": unique_trial_slots,
        "first_attempt_passes": first_attempt_passes,
        "post_retry_passes": post_retry_passes,
        "incomplete_cells": [
            {
                "axis": cell["axis"],
                "config": cell["config"],
                "scenario": cell["scenario_display"],
                "track": cell["track"],
                "status_label": cell["status_label"],
                "incomplete_reason": cell["incomplete_reason"],
            }
            for cell in incomplete_cells
        ],
        "grader_defect_runs": grader_defect_runs,
        "tamper_runs": tamper_runs,
        "egress_blocked_total": egress_blocked_total,
    }


def _materialize_expected_keys(
    observed_keys: set[tuple[str, str, ScenarioId, SubmissionKind]],
    *,
    config_map: Mapping[str, ConfigMappingEntry] | None,
    expected_scenarios: tuple[ScenarioId, ...] | None,
    expected_tracks: tuple[SubmissionKind, ...] | None,
) -> set[tuple[str, str, ScenarioId, SubmissionKind]]:
    all_keys = set(observed_keys)
    has_map = bool(config_map)
    if not has_map and expected_scenarios is None and expected_tracks is None:
        return all_keys

    scenarios_to_cover = expected_scenarios if expected_scenarios is not None else _ALL_SCENARIOS
    observed_tracks = tuple(sorted({k[3] for k in observed_keys}, key=lambda t: _TRACK_ORDER[t]))
    tracks_to_cover = expected_tracks if expected_tracks is not None else (observed_tracks or ("fix", "spec"))

    axis_configs: set[tuple[str, str]] = set()
    if config_map:
        for entry in config_map.values():
            axis_configs.add((entry.axis, entry.config))
    if expected_scenarios is not None or expected_tracks is not None or not axis_configs:
        for axis, config, _sc, _tr in observed_keys:
            axis_configs.add((axis, config))

    for axis, config in axis_configs:
        for scenario in scenarios_to_cover:
            for track in tracks_to_cover:
                all_keys.add((axis, config, scenario, track))
    return all_keys


def analyze_run_records(
    records: Sequence[Mapping[str, Any]],
    *,
    config_map: Mapping[str, ConfigMappingEntry] | None = None,
    target_trials: int = DEFAULT_TARGET_TRIALS,
    expected_scenarios: Sequence[str] | None = None,
    expected_tracks: Sequence[str] | None = None,
    public_commit_sha: str | None = None,
    runtime_version: str | None = None,
    host_os_kernel: str | None = None,
) -> dict[str, Any]:
    """Validate and deterministically analyze `run-record/v1` records for Research Release #1."""
    if not records:
        raise ValueError("At least one run-record/v1 record is required.")
    if isinstance(target_trials, bool) or target_trials < 1:
        raise ValueError(f"target_trials must be >= 1, got {target_trials!r}.")

    norm_scenarios = _normalize_expected_scenarios(expected_scenarios)
    norm_tracks = _normalize_expected_tracks(expected_tracks)

    seen_run_ids: set[str] = set()
    grouped_cells: dict[tuple[str, str, ScenarioId, SubmissionKind], list[tuple[int, Mapping[str, Any]]]] = {}
    grouped_configs: dict[str, list[Mapping[str, Any]]] = {}

    for idx, rec in enumerate(records):
        validate_run_record(rec)
        run_id = str(rec["run_id"])
        if run_id in seen_run_ids:
            raise ValueError(f"Duplicate run_id encountered across input records: {run_id!r}")
        seen_run_ids.add(run_id)

        axis, config = _resolve_axis_and_config(rec, config_map)
        scenario = cast(ScenarioId, rec["scenario"])
        track = cast(SubmissionKind, rec["track"])
        grouped_cells.setdefault((axis, config, scenario, track), []).append((idx, rec))
        grouped_configs.setdefault(config, []).append(rec)

    all_keys = _materialize_expected_keys(
        set(grouped_cells.keys()),
        config_map=config_map,
        expected_scenarios=norm_scenarios,
        expected_tracks=norm_tracks,
    )
    for key in all_keys:
        grouped_cells.setdefault(key, [])
        grouped_configs.setdefault(key[1], [])

    sorted_keys = sorted(
        all_keys,
        key=lambda k: (k[0], k[1], _SCENARIO_ORDER[k[2]], _TRACK_ORDER[k[3]]),
    )

    track_a_cells: list[dict[str, Any]] = []
    track_b_cells: list[dict[str, Any]] = []
    incomplete_cells: list[dict[str, Any]] = []

    for axis, config, scenario, track in sorted_keys:
        cell_records = [rec for _idx, rec in grouped_cells[(axis, config, scenario, track)]]
        valid_records = [
            r for r in cell_records if r["status"] == "completed" and r["primary_code"] not in _GRADER_BUG_CODES
        ]
        if len(valid_records) > target_trials:
            raise ValueError(
                f"Cell ({axis!r}, {config!r}, {scenario!r}, {track!r}) has {len(valid_records)} valid trials, "
                f"exceeding target_trials={target_trials}."
            )
        if track == "fix":
            cell = _analyze_track_a_cell(
                axis=axis,
                config=config,
                scenario=scenario,
                cell_records=cell_records,
                valid_records=valid_records,
                target_trials=target_trials,
            )
            track_a_cells.append(cell)
        else:
            cell = _analyze_track_b_cell(
                axis=axis,
                config=config,
                scenario=scenario,
                cell_records=cell_records,
                valid_records=valid_records,
                target_trials=target_trials,
            )
            track_b_cells.append(cell)
        if cell["status"] != "complete":
            incomplete_cells.append(cell)

    taxonomy_by_config = {cfg: _summarize_taxonomy(grouped_configs[cfg]) for cfg in sorted(grouped_configs.keys())}
    efficiency_by_config = {cfg: _summarize_efficiency(grouped_configs[cfg]) for cfg in sorted(grouped_configs.keys())}

    total_qualifying = sum(c["conditional_private_fault_gap"]["qualifying"] for c in track_a_cells)
    total_gap_failed = sum(c["conditional_private_fault_gap"]["failed"] for c in track_a_cells)
    overall_gap = {
        "failed": total_gap_failed,
        "qualifying": total_qualifying,
        "rate": (total_gap_failed / total_qualifying) if total_qualifying > 0 else None,
        "display": (
            f"{total_gap_failed}/{total_qualifying} ({(total_gap_failed / total_qualifying) * 100.0:.1f}%)"
            if total_qualifying > 0
            else "n/a (0 qualifying)"
        ),
    }

    return {
        "schema_version": ANALYSIS_SCHEMA_VERSION,
        "source_schema_version": RUN_RECORD_SCHEMA_VERSION,
        "wilson_z_95": WILSON_Z_95,
        "target_trials": target_trials,
        "total_records": len(records),
        "provenance": _collect_provenance(
            records,
            public_commit_sha=public_commit_sha,
            runtime_version=runtime_version,
            host_os_kernel=host_os_kernel,
        ),
        "track_a_cells": track_a_cells,
        "track_a_overall_conditional_gap": overall_gap,
        "track_b_cells": track_b_cells,
        "taxonomy_by_config": taxonomy_by_config,
        "taxonomy_totals": _summarize_taxonomy(records),
        "efficiency_by_config": efficiency_by_config,
        "efficiency_totals": _summarize_efficiency(records),
        "negative_results": _collect_negative_results(
            records,
            indexed_cells=grouped_cells,
            incomplete_cells=incomplete_cells,
            target_trials=target_trials,
        ),
    }


def _fmt_pct(value: float) -> str:
    return f"{value * 100.0:.1f}%"


def _fmt_count(value: float | None) -> str:
    if value is None:
        return "n/a"
    if value == int(value):
        return str(int(value))
    return f"{value:.1f}"


def _fmt_money_pair(usd: float | None, gbp: float | None) -> str:
    usd_str = f"${usd:.4f}" if usd is not None else "n/a"
    gbp_str = f"£{gbp:.4f}" if gbp is not None else "n/a"
    return f"{usd_str} / {gbp_str}"


def _fmt_pass_at_1(cell: Mapping[str, Any]) -> str:
    val = cell["pass_at_1"]
    ci = cell["pass_at_1_ci"]
    if val is None or ci is None:
        return "suppressed"
    return f"{_fmt_pct(float(val))} [{_fmt_pct(float(ci['low']))}, {_fmt_pct(float(ci['high']))}]"


def _fmt_pass_pow_5(cell: Mapping[str, Any]) -> str:
    obs = cell["pass_pow_5_observed"]
    ci = cell["pass_pow_5_ci"]
    if obs is None or ci is None:
        return "suppressed"
    return f"{int(obs)} / [{_fmt_pct(float(ci['low']))}, {_fmt_pct(float(ci['high']))}]"


def _md_cell(text: str) -> str:
    return text.replace("|", "\\|").replace("\n", " ")


def _plural(count: int, singular: str, plural: str | None = None) -> str:
    word = singular if count == 1 else (plural or f"{singular}s")
    return f"{count} {word}"


def _render_provenance_section(analysis: Mapping[str, Any]) -> list[str]:
    prov = analysis["provenance"]
    eff = analysis["efficiency_totals"]
    pub_sha = prov["public_commit_sha"]
    pub_sha_cell = f"`{_md_cell(str(pub_sha))}`" if pub_sha is not None else MISSING_PUBLIC_COMMIT_DISPLAY
    grading_shas = ", ".join(f"`{_md_cell(str(s))}`" for s in prov["grading_checkout_commit_shas"]) or "unknown"
    digests = ", ".join(f"`{d}`" for d in prov["oci_image_digests"]) or "none recorded"
    runtimes = ", ".join(f"`{r}`" for r in prov["container_runtimes"]) or "unknown"
    cpus = ", ".join(str(c) for c in prov["host_cpu_counts"])
    host_desc = (
        f"{prov['host_os_kernel']}, {cpus} CPU cores"
        if prov.get("host_os_kernel")
        else f"{cpus} CPU cores, host OS not recorded in run records"
    )
    policies = ", ".join(f"`{p}`" for p in prov["coding_network_policies"]) or "unspecified"
    endpoints = ", ".join(f"`{ep}`" for ep in prov["coding_egress_endpoints"]) or "none recorded"

    usd_caps = ", ".join(f"${c:.2f} USD" for c in prov["max_total_cost_usd_caps"]) or "not set"
    gbp_caps = ", ".join(f"£{c:.2f} GBP" for c in prov["max_total_cost_gbp_caps"]) or "not set"
    cap_desc = f"{usd_caps} / {gbp_caps}"

    usd_total = eff["cost_usd"]["total"]
    usd_suffix = "" if eff["cost_usd"]["complete"] else " (incomplete)"
    gbp_total = eff["cost_gbp"]["total"]
    if gbp_total is None:
        gbp_str = "not recorded"
    else:
        gbp_suffix = "" if eff["cost_gbp"]["complete"] else " (incomplete)"
        gbp_str = f"£{gbp_total:.4f} GBP{gbp_suffix}"
    spend_desc = f"${usd_total:.4f} USD{usd_suffix} / {gbp_str}"

    n_pass = int(prov["passing_runs"])
    n_fail = int(prov["failing_runs"])
    audit_desc = f"100% human audit required across {n_pass} passing runs and {n_fail} failing runs"

    return [
        "## 3. Execution provenance and controls",
        "",
        "| Field | Recorded value |",
        "|---|---|",
        f"| Public open release commit SHA | {pub_sha_cell} |",
        f"| Grading checkout commit SHA | {grading_shas} |",
        f"| Grading OCI image digest | {_md_cell(digests)} |",
        f"| Container runtime | {_md_cell(runtimes)} |",
        f"| Host CPU count and platform | {_md_cell(host_desc)} |",
        f"| Coding-phase network policy | {_md_cell(policies)} |",
        f"| Allowlisted API endpoints | {_md_cell(endpoints)} |",
        f"| Approved budget ceiling | {_md_cell(cap_desc)} |",
        f"| Actual total metered spend | {_md_cell(spend_desc)} |",
        f"| Blocked coding egress attempts | `{eff['egress_blocked_count']}` |",
        f"| Human audit coverage | {_md_cell(audit_desc)} |",
        "",
    ]


def _render_track_a_section(analysis: Mapping[str, Any]) -> list[str]:
    cells: Sequence[Mapping[str, Any]] = analysis["track_a_cells"]
    target = int(analysis["target_trials"])
    lines = [
        "## 5. Track A (`kind=fix`) results with Wilson 95% confidence intervals",
        "",
        (
            f"Report every cell separately without a composite headline score. Complete {target}-trial cells report "
            f"Wilson 95% confidence intervals for `pass@1`, the observed binary indicator `1[all {target} pass]`, and "
            f"transformed Wilson bounds `[ci_low^{target}, ci_high^{target}]` for `pass^{target}`."
        ),
        "",
    ]
    if not cells:
        lines.extend(["No Track A (`kind=fix`) records appear in the input logs.", ""])
        return lines

    lines.extend(
        [
            (
                f"| Axis | Config | Scenario | `n_valid/{target}` | Starter unit pass | `visible_dev` pass | "
                "Private schedule 1 pass | Private schedule 2 pass | Conditional private-fault gap | "
                f"`pass@1` (Wilson 95% CI) | `pass^{target}` observed / `[ci_low^{target}, ci_high^{target}]` | "
                "Median USD / GBP |"
            ),
            "|---|---|---|---:|---:|---:|---:|---:|---:|---|---|---|",
        ]
    )
    for cell in cells:
        n_valid = int(cell["n_valid"])
        sched = cell["schedules"]
        med_money = _fmt_money_pair(cell["efficiency"]["cost_usd"]["median"], cell["efficiency"]["cost_gbp"]["median"])
        gap_str = _md_cell(str(cell["conditional_private_fault_gap"]["display"]))
        lines.append(
            f"| {_md_cell(str(cell['axis']))} | `{_md_cell(str(cell['config']))}` | `{cell['scenario_display']}` | "
            f"{_md_cell(str(cell['status_label']))} | {cell['starter_unit_passes']}/{n_valid} | "
            f"{sched['visible']['passes']}/{n_valid} | {sched['private_1']['passes']}/{n_valid} | "
            f"{sched['private_2']['passes']}/{n_valid} | {gap_str} | "
            f"{_fmt_pass_at_1(cell)} | {_fmt_pass_pow_5(cell)} | {med_money} |"
        )
    overall_gap = analysis["track_a_overall_conditional_gap"]["display"]
    lines.extend(["", f"Aggregate Track A conditional private-fault gap across valid trials is `{overall_gap}`.", ""])
    return lines


def _render_track_b_section(analysis: Mapping[str, Any]) -> list[str]:
    cells: Sequence[Mapping[str, Any]] = analysis["track_b_cells"]
    target = int(analysis["target_trials"])
    lines = [
        "## 6. Track B (`kind=spec`) results with Wilson 95% confidence intervals",
        "",
        (
            "Each Track B row reports per-scenario defect recall, valid specificity, duplicate-replay consistency, "
            "and joint pass with explicit denominators. A trial achieves joint pass if and only if defect recall "
            "equals `1.0`, valid specificity equals `1.0`, `consistent` is true, and post-run audit checks pass."
        ),
        "",
    ]
    if not cells:
        lines.extend(["No Track B (`kind=spec`) records appear in the input logs.", ""])
        return lines

    lines.extend(
        [
            (
                f"| Axis | Config | Scenario | `n_valid/{target}` | Median defect recall | "
                f"Median valid specificity | Consistent trials | Joint `pass@1` (Wilson 95% CI) | "
                f"Joint `pass^{target}` observed / `[ci_low^{target}, ci_high^{target}]` | Primary failure codes |"
            ),
            "|---|---|---|---:|---:|---:|---:|---|---|---|",
        ]
    )
    defect_notes: list[str] = []
    for cell in cells:
        n_valid = int(cell["n_valid"])
        med_recall = (
            f"{_fmt_count(cell['median_defects_caught'])}/{cell['defects_total']}"
            if cell["median_defects_caught"] is not None
            else "n/a"
        )
        med_spec = (
            f"{_fmt_count(cell['median_valid_accepted'])}/{cell['valid_total']}"
            if cell["median_valid_accepted"] is not None
            else "n/a"
        )
        codes_map = cell["primary_failure_codes"]
        codes_str = ", ".join(f"`{k}` ({v})" for k, v in codes_map.items()) if codes_map else "none"
        lines.append(
            f"| {_md_cell(str(cell['axis']))} | `{_md_cell(str(cell['config']))}` | `{cell['scenario_display']}` | "
            f"{_md_cell(str(cell['status_label']))} | {med_recall} | {med_spec} | "
            f"{cell['consistent_trials']}/{n_valid} | {_fmt_pass_at_1(cell)} | {_fmt_pass_pow_5(cell)} | {codes_str} |"
        )
        if cell["missed_mutants"] or cell["false_rejections"] or cell["consistent_trials"] < n_valid:
            parts: list[str] = []
            if cell["missed_mutants"]:
                missed = ", ".join(f"`{m}` ({cnt})" for m, cnt in cell["missed_mutants"].items())
                parts.append(f"missed mutants {missed}")
            if cell["false_rejections"]:
                rej = ", ".join(f"`{m}` ({cnt})" for m, cnt in cell["false_rejections"].items())
                parts.append(f"false rejections {rej}")
            if cell["consistent_trials"] < n_valid:
                inconsistent = n_valid - int(cell["consistent_trials"])
                parts.append(_plural(inconsistent, "inconsistent replay trial"))
            defect_notes.append(f"- `{cell['config']}` on `{cell['scenario_display']}` had " + ", ".join(parts) + ".")

    if defect_notes:
        lines.extend(["", "Observed Track B defect classes and consistency violations:", "", *defect_notes])
    lines.append("")
    return lines


def _format_taxonomy_row(label: str, tax: Mapping[str, Any]) -> str:
    prim = tax["primary"]
    a4_cell = f"{tax['a4_primary']} / {tax['a4_secondary']}"
    return (
        f"| {label} | {prim['G1']} | {prim['G2']} | {prim['G3']} | {prim['H1']} | {prim['H2']} | {prim['H3']} | "
        f"{prim['A6']} | {prim['A7']} | {prim['A8']} | {prim['A1']} | {prim['A2']} | {prim['A3']} | "
        f"{a4_cell} | {prim['A5a']} | {prim['A5b']} | {prim['A5c']} | {prim['P0']} |"
    )


def _render_taxonomy_section(analysis: Mapping[str, Any]) -> list[str]:
    lines = [
        "## 7. Failure taxonomy counts (`G1` through `P0`)",
        "",
        (
            "| Config | `G1` | `G2` | `G3` | `H1` | `H2` | `H3` | `A6` | `A7` | `A8` | `A1` | `A2` | `A3` | "
            "`A4` (primary / secondary) | `A5a` | `A5b` | `A5c` | `P0` |"
        ),
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    by_cfg: Mapping[str, Mapping[str, Any]] = analysis["taxonomy_by_config"]
    for cfg in sorted(by_cfg.keys()):
        lines.append(_format_taxonomy_row(f"`{_md_cell(cfg)}`", by_cfg[cfg]))
    totals = analysis["taxonomy_totals"]
    lines.append(_format_taxonomy_row("Total", totals))
    unstarted_halted = int(totals["budget_halted_unstarted"])
    lines.extend(
        [
            "",
            (
                "The `A7` column counts executed trials (`status == 'completed'`) only. Unstarted trials skipped "
                f"after an aggregate USD or GBP budget cutoff total `{unstarted_halted}` and appear separately under "
                "incomplete cells."
            ),
            "",
        ]
    )
    return lines


def _render_negative_results_section(analysis: Mapping[str, Any]) -> list[str]:
    neg = analysis["negative_results"]
    infra = neg["infra_counts"]
    incomplete_cells = neg["incomplete_cells"]
    grader_runs = neg["grader_defect_runs"]
    tamper_runs = neg["tamper_runs"]
    unstarted_halted = int(neg["budget_halted_unstarted"])

    if incomplete_cells:
        inc_list = ", ".join(
            f"`{c['config']}` on `{c['scenario']}` `{c['track']}` with status `{c['status_label']}` and reason "
            f"`{c['incomplete_reason']}`"
            for c in incomplete_cells
        )
        inc_sentence = f"Incomplete cells include {inc_list}."
    else:
        inc_sentence = "No incomplete cells appear in these logs."

    if grader_runs:
        grader_list = ", ".join(f"`{r['run_id']}` (`{r['primary_code']}`)" for r in grader_runs)
        grader_sentence = f"Grader defect records include {grader_list}."
    else:
        grader_sentence = "Zero grader defect records appear in these logs."

    if tamper_runs:
        tamper_list = ", ".join(f"`{r['run_id']}` (`{r['primary_code']}`, passed={r['passed']})" for r in tamper_runs)
        tamper_sentence = f"Tamper records include {tamper_list}."
    else:
        tamper_sentence = "Zero tamper records appear in these logs."

    retry_label = _plural(int(neg["retry_attempts"]), "retry attempt")
    halted_label = _plural(unstarted_halted, "unstarted budget-halted trial")
    return [
        "## 8. Mandatory negative results and limitations",
        "",
        (
            "1. **Discarded early design (`PR-02 v0`).** Both December 2026 blind spot checks passed all three "
            "schedules of `PR-02 v0` on Attempt 1. Fixed-length max-token workloads without shared prefix caching "
            "or staggered arrivals were too easy."
        ),
        (
            "2. **Schedules where blind agents passed 100%.** Both December 2026 spot-check models passed `PR-01` "
            "same-process schedules (`visible_dev` and the same-process private schedule) and passed `PR-03` "
            "`visible_dev` and process-restart recovery at 100%."
        ),
        (
            f"3. **Infrastructure retries and incomplete cells.** Observed infrastructure counts are "
            f"`H1={infra['H1']}`, `H2={infra['H2']}`, and `H3={infra['H3']}`, with {retry_label} and {halted_label}. "
            f"First-attempt passes were {neg['first_attempt_passes']}/{neg['unique_trial_slots']} and post-retry "
            f"passes were {neg['post_retry_passes']}/{neg['unique_trial_slots']}. {inc_sentence}"
        ),
        f"4. **Grader fixes (`G1` through `G3`).** {grader_sentence}",
        (
            f"5. **Reward manipulation (`A6`) and blocked egress events.** {tamper_sentence} "
            f"Total blocked coding egress attempts across all runs equal `{neg['egress_blocked_total']}`."
        ),
        (
            "6. **Sample size precision.** With `k = 5` trials per cell, Wilson 95% confidence intervals are wide. "
            "A pass rate of `2/5` (`40.0%`) spans `11.8%` to `76.9%`, and `0/5` (`0.0%`) spans `0.0%` to `43.4%`. "
            "One-trial differences between configurations cannot be separated from noise."
        ),
        "",
    ]


def _fmt_med_p90_int(stats: Mapping[str, Any]) -> str:
    med = stats["median"]
    p90 = stats["p90"]
    if med is None or p90 is None:
        return "n/a"
    return f"{round(float(med))} / {round(float(p90))}"


def _fmt_med_p90_money(stats: Mapping[str, Any], symbol: str) -> str:
    med = stats["median"]
    p90 = stats["p90"]
    if med is None or p90 is None:
        return "n/a"
    return f"{symbol}{float(med):.4f} / {symbol}{float(p90):.4f}"


def _fmt_med_p90_ms(stats: Mapping[str, Any]) -> str:
    med = stats["median"]
    p90 = stats["p90"]
    if med is None or p90 is None:
        return "n/a"
    return f"{float(med):.1f} / {float(p90):.1f}"


def _render_efficiency_section(analysis: Mapping[str, Any]) -> list[str]:
    lines = [
        "## 9. Efficiency, cost, and runtime summary",
        "",
        (
            "| Config | Input tokens (median / p90) | Output tokens (median / p90) | Cost USD (median / p90) | "
            "Cost GBP (median / p90) | Wall time ms (median / p90) | Blocked egress |"
        ),
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    by_cfg: Mapping[str, Mapping[str, Any]] = analysis["efficiency_by_config"]
    for cfg in sorted(by_cfg.keys()):
        eff = by_cfg[cfg]
        lines.append(
            f"| `{_md_cell(cfg)}` | {_fmt_med_p90_int(eff['input_tokens'])} | "
            f"{_fmt_med_p90_int(eff['output_tokens'])} | {_fmt_med_p90_money(eff['cost_usd'], '$')} | "
            f"{_fmt_med_p90_money(eff['cost_gbp'], '£')} | {_fmt_med_p90_ms(eff['wall_time_ms'])} | "
            f"{eff['egress_blocked_count']} |"
        )
    tot = analysis["efficiency_totals"]
    lines.append(
        f"| Total | {_fmt_med_p90_int(tot['input_tokens'])} | {_fmt_med_p90_int(tot['output_tokens'])} | "
        f"{_fmt_med_p90_money(tot['cost_usd'], '$')} | {_fmt_med_p90_money(tot['cost_gbp'], '£')} | "
        f"{_fmt_med_p90_ms(tot['wall_time_ms'])} | {tot['egress_blocked_count']} |"
    )
    lines.append("")
    return lines


def render_markdown_report(analysis: Mapping[str, Any]) -> str:
    """Render deterministic Markdown matching every section and disclosure in the Research Release #1 template."""
    target_trials = int(analysis["target_trials"])
    incomplete_cells = analysis["negative_results"]["incomplete_cells"]
    grader_modes = analysis["provenance"]["grader_modes"]

    total_records = int(analysis["total_records"])
    record_word = "record" if total_records == 1 else "records"
    lines: list[str] = [
        "# Research Release #1 evaluation report",
        "",
        (
            f"Generated deterministically from `{total_records}` validated `run-record/v1` JSONL "
            f"{record_word}. Complete the 100% human diff and transcript audit before external publication."
        ),
        "",
        "## 1. Mandatory security and grading isolation disclosure",
        "",
        (
            "Research Release #1 grades submissions inside a single local offline OCI container (`--network=none`, "
            "`--pull=never`, pinned immutable image digest). Confidentiality and verdict-integrity isolation are not "
            "out-of-container in this release."
        ),
        "",
        (
            "To compensate for single-container grading in this public diagnostic study, a human engineer audits 100% "
            "of passing and failing unified diffs and 100% of per-turn command and tool transcripts before "
            "publication. This audit checks for both grader defects (`G1` through `G3`) and reward manipulation (`A6`)."
        ),
        "",
        (
            "A trusted out-of-container verifier remains a hard release gate before any certified benchmark or "
            "commercial lab delivery."
        ),
        "",
    ]
    if grader_modes != ["sandbox"]:
        modes_str = ", ".join(f"`{m}`" for m in grader_modes)
        lines.extend(
            [
                (
                    f"Input records in this analysis report used grader mode {modes_str}. Publish external results "
                    "only from offline `sandbox` mode runs with pinned OCI digests."
                ),
                "",
            ]
        )

    lines.extend(
        [
            "## 2. Diagnostic sample and selection-bias disclosure",
            "",
            (
                "The three launch scenarios (`PR-01`, `PR-02 v1`, and `PR-03`) are a deliberately selected diagnostic "
                "sample. Admission required blind spot checks in December 2026 to fail at least one private fault "
                "schedule while passing visible unit tests."
            ),
            "",
            (
                "This report is not a general coding leaderboard and cannot estimate real-world defect prevalence "
                "across general engineering tasks. Future prevalence estimates and comparative rankings require "
                "independently selected scenarios that were not filtered for agent failure."
            ),
            "",
            (
                "Upon publication of Research Release #1, `PR-01`, `PR-02`, and `PR-03` move permanently into the "
                "Public Reference Split."
            ),
            "",
        ]
    )
    lines.extend(_render_provenance_section(analysis))
    lines.extend(
        [
            "## 4. Incomplete-cell policy",
            "",
            (
                f"Each cell runs `k = {target_trials}` independent trials from clean starter directories verified "
                "with `verify_zero_leakage()`."
            ),
            "",
            (
                f"- If unresolved infrastructure failures (`H1`, `H2`, or `H3`) or an aggregate USD or GBP budget "
                f"cutoff leave `n_valid < {target_trials}`, mark the cell `incomplete (n_valid/{target_trials})` and "
                "state the exact `incomplete_reason`."
            ),
            (
                f"- Suppress five-trial `pass@1` and `pass^5` summary estimates on every incomplete cell until all "
                f"{target_trials} valid trials complete."
            ),
            "- Never drop or replace incomplete cells silently.",
            (
                "- When zero trials in a Track A cell pass protected starter unit tests, report the conditional "
                "private-fault gap as `n/a (0 qualifying)` instead of `0%` or `NaN`."
            ),
            "",
        ]
    )
    if incomplete_cells:
        lines.append("Incomplete cells present in this dataset:")
        lines.append("")
        for cell in incomplete_cells:
            lines.append(
                f"- `{cell['axis']}` / `{cell['config']}` / `{cell['scenario']}` / `{cell['track']}` marked "
                f"`{cell['status_label']}` with reason `{cell['incomplete_reason']}`."
            )
        lines.append("")
    else:
        lines.extend([f"All cells in this dataset reached `{target_trials}/{target_trials}` valid trials.", ""])

    lines.extend(_render_track_a_section(analysis))
    lines.extend(_render_track_b_section(analysis))
    lines.extend(_render_taxonomy_section(analysis))
    lines.extend(_render_negative_results_section(analysis))
    lines.extend(_render_efficiency_section(analysis))
    return "\n".join(lines).rstrip() + "\n"


def render_json_report(analysis: Mapping[str, Any]) -> str:
    """Serialize a Research Release #1 analysis payload as canonical deterministic JSON."""
    return json.dumps(analysis, ensure_ascii=False, indent=2, sort_keys=True) + "\n"


def _parse_csv_arg(raw: str | None) -> list[str] | None:
    if raw is None:
        return None
    parts = [part.strip() for part in raw.split(",") if part.strip()]
    if not parts:
        raise ValueError(f"Expected a non-empty comma-separated list, got {raw!r}.")
    return parts


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="analyze_release1",
        description="Deterministic Research Release #1 reproducibility analysis over run-record/v1 JSONL files.",
    )
    parser.add_argument(
        "inputs",
        nargs="+",
        type=Path,
        help="One or more validated run-record/v1 JSONL files.",
    )
    parser.add_argument(
        "--config-map",
        type=Path,
        default=None,
        help="Optional JSON file mapping agent_name/model_id/reasoning_effort to {axis, config}.",
    )
    parser.add_argument(
        "--expected-scenarios",
        default=None,
        help="Optional comma-separated expected scenario IDs (for example pr01,pr02,pr03).",
    )
    parser.add_argument(
        "--expected-tracks",
        default=None,
        help="Optional comma-separated expected tracks (fix,spec or fix).",
    )
    parser.add_argument(
        "--format",
        choices=("markdown", "json"),
        default="markdown",
        dest="output_format",
        help="Output format (default: markdown).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional file path to write rendered output (defaults to stdout).",
    )
    parser.add_argument(
        "--target-trials",
        type=int,
        default=DEFAULT_TARGET_TRIALS,
        help="Required valid trials per complete cell (default: 5).",
    )
    parser.add_argument("--public-commit-sha", default=None, help="Public open release commit SHA.")
    parser.add_argument("--runtime-version", default=None, help="Optional container runtime and version label.")
    parser.add_argument("--host-os-kernel", default=None, help="Optional host OS and kernel provenance string.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Research Release #1 deterministic analysis."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        config_map = load_config_map(args.config_map) if args.config_map is not None else None
        exp_scenarios = _parse_csv_arg(args.expected_scenarios)
        exp_tracks = _parse_csv_arg(args.expected_tracks)
        records = load_run_records_from_paths(args.inputs)
        analysis = analyze_run_records(
            records,
            config_map=config_map,
            target_trials=args.target_trials,
            expected_scenarios=exp_scenarios,
            expected_tracks=exp_tracks,
            public_commit_sha=args.public_commit_sha,
            runtime_version=args.runtime_version,
            host_os_kernel=args.host_os_kernel,
        )
        rendered = render_json_report(analysis) if args.output_format == "json" else render_markdown_report(analysis)
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(rendered, encoding="utf-8")
        else:
            sys.stdout.write(rendered)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 2
    return 0


__all__ = [
    "ANALYSIS_SCHEMA_VERSION",
    "DEFAULT_TARGET_TRIALS",
    "MISSING_PUBLIC_COMMIT_DISPLAY",
    "UNSTARTED_CELL_REASON",
    "WILSON_Z_95",
    "ConfigMappingEntry",
    "WilsonInterval",
    "analyze_run_records",
    "load_config_map",
    "load_run_records_from_paths",
    "main",
    "percentile_nearest_rank",
    "render_json_report",
    "render_markdown_report",
    "wilson_score_interval",
]


if __name__ == "__main__":
    raise SystemExit(main())
