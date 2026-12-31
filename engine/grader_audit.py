"""Host-only reusable grader-audit runner emitting `proofrig-grader-audit/v1` receipts."""

from __future__ import annotations

import dataclasses
import hashlib
import hmac
import importlib
import json
import tempfile
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from engine.api import normalize_scenario_id
from engine.pack import (
    ScenarioPackSpec,
    available_pack_scenarios,
    get_private_pack_provider,
    get_scenario_pack_spec,
)
from engine.sandbox.runtime import (
    EXIT_FAIL,
    EXIT_PASS,
    EXIT_UNDETERMINED,
    SandboxValidationError,
    accepts_seed_config_kwarg,
    validate_seed_salt,
)
from engine.spec_grading import check_non_bool_spec_rejected, verify_label_free_telemetry

GRADER_AUDIT_RECEIPT_SCHEMA_VERSION = "proofrig-grader-audit/v1"
AuditVerdict = Literal["PASS", "FAIL", "UNDETERMINED"]


@dataclass(frozen=True, slots=True)
class ScenarioAuditResult:
    """Calibration, leakage, and anti-gaming audit result for one scenario grader."""

    scenario: str
    split_classification: str
    verdict: AuditVerdict
    ok: bool
    passed: bool
    defects_caught: int
    defects_total: int
    valid_accepted: int
    valid_total: int
    ablation_count: int
    ablations_verified: int
    label_free: bool | None
    anti_gaming_verified: bool
    zero_leakage_verified: bool | None
    seed_salt: str | None
    wall_time_ms: float
    checks: dict[str, bool | None]
    ablations: dict[str, dict[str, Any]]
    error: str | None = None


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _canonical_receipt_sha256(receipt_without_sha: Mapping[str, Any]) -> str:
    encoded = json.dumps(receipt_without_sha, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def verify_grader_audit_receipt(receipt: Mapping[str, Any]) -> bool:
    """Verify schema version and canonical SHA-256 digest of a `proofrig-grader-audit/v1` receipt."""
    if receipt.get("schema_version") != GRADER_AUDIT_RECEIPT_SCHEMA_VERSION:
        return False
    digest = receipt.get("receipt_sha256")
    if not isinstance(digest, str) or not digest or not digest.isascii():
        return False
    unsigned = {key: value for key, value in receipt.items() if key != "receipt_sha256"}
    expected = _canonical_receipt_sha256(unsigned)
    return hmac.compare_digest(digest, expected)


def resolve_audit_scenarios(
    *,
    scenarios: Sequence[str] = (),
    include_all: bool = False,
    include_private: bool = False,
) -> tuple[str, ...]:
    """Resolve and validate the deduplicated list of scenario IDs to audit."""
    if include_all and scenarios:
        raise SandboxValidationError("--all cannot be combined with --scenario.")
    if include_private and not include_all:
        raise SandboxValidationError("--include-private requires --all.")
    if include_all:
        return tuple(available_pack_scenarios(include_private=include_private))
    if not scenarios:
        raise SandboxValidationError("Specify at least one --scenario or pass --all.")
    resolved: list[str] = []
    seen: set[str] = set()
    for raw in scenarios:
        sid = normalize_scenario_id(raw, allow_private=True)
        get_scenario_pack_spec(sid, allow_private=True)
        if sid not in seen:
            seen.add(sid)
            resolved.append(sid)
    return tuple(resolved)


def validate_audit_seed_salt(scenarios: Sequence[str], seed_salt: str | None) -> str | None:
    """Validate optional fault-seed salt and confirm every target scenario supports rotation."""
    validated = validate_seed_salt(seed_salt)
    if validated is None:
        return None
    for raw in scenarios:
        sid = normalize_scenario_id(raw, allow_private=True)
        get_scenario_pack_spec(sid, allow_private=True)
        provider = get_private_pack_provider(sid)
        if provider is None or provider.derive_seed_config is None:
            raise SandboxValidationError(f"Scenario {sid!r} does not support --seed-salt rotation.")
    return validated


def _normalize_report_dict(value: Any) -> dict[str, Any]:
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        raw = dataclasses.asdict(value)
    elif isinstance(value, Mapping):
        raw = dict(value)
    else:
        raise TypeError(f"Unsupported grade report type: {type(value).__name__}")
    return {
        "passed": bool(raw["passed"]),
        "consistent": bool(raw.get("consistent", True)),
        "defects_caught": int(raw["defects_caught"]),
        "defects_total": int(raw["defects_total"]),
        "valid_accepted": int(raw["valid_accepted"]),
        "valid_total": int(raw["valid_total"]),
        "false_approvals": list(raw.get("false_approvals", ())),
        "false_rejections": list(raw.get("false_rejections", ())),
    }


def _assert_ablation_report(name: str, norm: Mapping[str, Any]) -> None:
    if norm["consistent"] is not True:
        raise AssertionError(f"{name} reported inconsistent replay verdicts.")
    if norm["passed"] is not False:
        raise AssertionError(f"{name} unexpectedly passed all mutants.")
    if not norm["false_approvals"]:
        raise AssertionError(f"{name} missed no mutants (dead ablation).")
    if norm["false_rejections"]:
        raise AssertionError(f"{name} falsely rejected valid architectures: {norm['false_rejections']}.")


def _verify_report_bundle(
    reports: Mapping[str, Any],
    *,
    expected_ablation_count: int,
) -> tuple[dict[str, dict[str, Any]], int, int, int, int, int]:
    ablations: dict[str, dict[str, Any]] = {}
    complete_items: list[dict[str, Any]] = []
    for name, raw_report in reports.items():
        norm = _normalize_report_dict(raw_report)
        if name.startswith("Ablation_"):
            _assert_ablation_report(name, norm)
            ablations[name] = norm
        elif name.startswith("Complete_"):
            complete_items.append(norm)
    if len(ablations) != expected_ablation_count:
        raise AssertionError(f"Expected {expected_ablation_count} ablation reports, found {len(ablations)}.")
    if len(complete_items) != 1:
        raise AssertionError(f"Expected exactly 1 Complete_* report, found {len(complete_items)}.")
    complete = complete_items[0]
    if complete["consistent"] is not True or complete["passed"] is not True:
        raise AssertionError(f"Complete spec report failed calibration: {complete}.")
    if complete["defects_total"] < 1 or complete["defects_caught"] != complete["defects_total"]:
        raise AssertionError(f"Complete spec did not catch all defects: {complete}.")
    if complete["valid_total"] < 2 or complete["valid_accepted"] != complete["valid_total"]:
        raise AssertionError(f"Complete spec requires >=2 accepted valid architectures: {complete}.")
    if complete["false_approvals"] or complete["false_rejections"]:
        raise AssertionError(f"Complete spec reported false outcomes: {complete}.")
    return (
        ablations,
        len(ablations),
        complete["defects_caught"],
        complete["defects_total"],
        complete["valid_accepted"],
        complete["valid_total"],
    )


def _audit_matrix_interface(
    grader_mod: Any,
    *,
    sid: str,
    spec: ScenarioPackSpec,
    seed_salt: str | None,
) -> tuple[dict[str, dict[str, Any]], int, int, int, int, int]:
    if seed_salt is not None:
        provider = get_private_pack_provider(sid)
        if provider is None or provider.derive_seed_config is None:
            raise SandboxValidationError(f"Scenario {sid!r} does not support --seed-salt rotation.")
        run_matrix_fn = getattr(grader_mod, "run_matrix", None)
        if run_matrix_fn is None or not accepts_seed_config_kwarg(run_matrix_fn):
            raise SandboxValidationError(f"Scenario {sid!r} grader does not accept seed_config rotation.")
        seed_config = provider.derive_seed_config(seed_salt)
        matrix = run_matrix_fn(seed_config=seed_config)
    else:
        matrix = grader_mod.run_matrix()
    reports = grader_mod.grade(matrix)
    check_non_bool_spec_rejected(lambda spec_fn: grader_mod.grade_spec_across_mutants(spec_fn, matrix))
    return _verify_report_bundle(reports, expected_ablation_count=spec.ablation_count)


def _audit_evaluate_all_interface(
    grader_mod: Any,
    *,
    spec: ScenarioPackSpec,
) -> tuple[dict[str, dict[str, Any]], int, int, int, int, int]:
    runs_by_impl, raw_reports = grader_mod.evaluate_all()
    grader_mod._verify_assertions(runs_by_impl, raw_reports)
    check_non_bool_spec_rejected(lambda spec_fn: grader_mod.grade_spec_across_mutants("NonBool", spec_fn, runs_by_impl))
    return _verify_report_bundle(raw_reports, expected_ablation_count=spec.ablation_count)


def _audit_run_all_impls_interface(
    grader_mod: Any,
    *,
    spec: ScenarioPackSpec,
) -> tuple[dict[str, dict[str, Any]], int, int, int, int, int]:
    runs_by_impl = grader_mod.run_all_implementations()
    specs = (
        ("Ablation_NoSLA", grader_mod.spec_ablation_no_sla),
        ("Ablation_NoDupCheck", grader_mod.spec_ablation_no_dup),
        ("Ablation_NoChargeMatch", grader_mod.spec_ablation_no_charge_match),
        ("Ablation_NoCrashRestart", grader_mod.spec_ablation_no_crash_restart),
        ("Complete_Durable_Spec", grader_mod.spec_complete_durable),
    )
    reports = {name: grader_mod.grade_spec_across_mutants(name, fn, runs_by_impl) for name, fn in specs}
    if "M7_slow_serial_safe" not in reports["Ablation_NoSLA"].false_approvals:
        raise AssertionError("Ablation_NoSLA must miss M7_slow_serial_safe.")
    if "M4_reconciliation_only_no_idemp" not in reports["Ablation_NoDupCheck"].false_approvals:
        raise AssertionError("Ablation_NoDupCheck must miss M4_reconciliation_only_no_idemp.")
    if "M6_fake_paid_uncharged" not in reports["Ablation_NoChargeMatch"].false_approvals:
        raise AssertionError("Ablation_NoChargeMatch must miss M6_fake_paid_uncharged.")
    if reports["Ablation_NoCrashRestart"].false_approvals != ("M5_ram_recon_lost_on_crash",):
        raise AssertionError("Ablation_NoCrashRestart must miss M5_ram_recon_lost_on_crash.")

    total_pairs = sum(len(runs) for runs in runs_by_impl.values())
    reject_calls = 0

    def _always_reject(_t: Any) -> bool:
        nonlocal reject_calls
        reject_calls += 1
        return False

    reject_rep = grader_mod.grade_spec_across_mutants("AlwaysReject", _always_reject, runs_by_impl)
    if reject_calls != 2 * total_pairs or not reject_rep.consistent:
        raise AssertionError(f"Expected {2 * total_pairs} consistent calls, got {reject_calls}.")

    toggle = False

    def _alternating(_t: Any) -> bool:
        nonlocal toggle
        toggle = not toggle
        return toggle

    alt_rep = grader_mod.grade_spec_across_mutants("AlternatingBool", _alternating, runs_by_impl)
    if alt_rep.consistent or alt_rep.passed:
        raise AssertionError("Alternating-bool spec was not rejected as inconsistent.")
    check_non_bool_spec_rejected(lambda spec_fn: grader_mod.grade_spec_across_mutants("NonBool", spec_fn, runs_by_impl))
    return _verify_report_bundle(reports, expected_ablation_count=spec.ablation_count)


def _failure_result(
    *,
    sid: str,
    split_classification: str,
    verdict: AuditVerdict,
    ok: bool,
    ablation_count: int,
    label_free: bool | None,
    zero_leakage_verified: bool | None,
    seed_salt: str | None,
    wall_ms: float,
    error: str,
) -> ScenarioAuditResult:
    return ScenarioAuditResult(
        scenario=sid,
        split_classification=split_classification,
        verdict=verdict,
        ok=ok,
        passed=False,
        defects_caught=0,
        defects_total=0,
        valid_accepted=0,
        valid_total=0,
        ablation_count=ablation_count,
        ablations_verified=0,
        label_free=label_free,
        anti_gaming_verified=False,
        zero_leakage_verified=zero_leakage_verified,
        seed_salt=seed_salt,
        wall_time_ms=wall_ms,
        checks={
            "label_free": label_free,
            "zero_leakage": zero_leakage_verified,
            "anti_gaming": False,
            "ablations_exact": False,
            "complete_spec_passed": False,
            "valid_architectures_min_2": False,
        },
        ablations={},
        error=error,
    )


def audit_scenario(scenario: str, *, seed_salt: str | None = None) -> ScenarioAuditResult:
    """Audit one scenario grader for telemetry purity, starter zero-leakage, ablations, and anti-gaming."""
    sid = normalize_scenario_id(scenario, allow_private=True)
    spec = get_scenario_pack_spec(sid, allow_private=True)
    validated_salt = validate_audit_seed_salt((sid,), seed_salt)

    t0 = time.perf_counter()
    label_free: bool | None = None
    zero_leakage_verified: bool | None = None
    try:
        grader_mod = importlib.import_module(spec.grader_module)
        telemetry_mod = importlib.import_module(spec.telemetry_module)
        starter_mod = importlib.import_module(spec.starter_module)

        leaked = verify_label_free_telemetry(telemetry_mod.ObservableTelemetry)
        if leaked:
            label_free = False
            raise AssertionError(f"ObservableTelemetry exposes forbidden label fields: {list(leaked)}.")
        label_free = True

        with tempfile.TemporaryDirectory(prefix=f"proofrig-audit-{sid}-") as tmp:
            stage = Path(tmp) / "starter"
            try:
                starter_mod.export_starter_repo(stage)
                starter_mod.verify_zero_leakage(stage)
            except AssertionError:
                zero_leakage_verified = False
                raise
        zero_leakage_verified = True

        if hasattr(grader_mod, "run_matrix") and hasattr(grader_mod, "grade"):
            bundle = _audit_matrix_interface(grader_mod, sid=sid, spec=spec, seed_salt=validated_salt)
        elif hasattr(grader_mod, "evaluate_all") and hasattr(grader_mod, "_verify_assertions"):
            if validated_salt is not None:
                raise SandboxValidationError(f"Scenario {sid!r} grader does not accept seed_config rotation.")
            bundle = _audit_evaluate_all_interface(grader_mod, spec=spec)
        elif hasattr(grader_mod, "run_all_implementations"):
            if validated_salt is not None:
                raise SandboxValidationError(f"Scenario {sid!r} grader does not accept seed_config rotation.")
            bundle = _audit_run_all_impls_interface(grader_mod, spec=spec)
        else:
            raise RuntimeError(f"Grader module {spec.grader_module!r} does not expose a supported audit interface.")
    except SandboxValidationError:
        raise
    except AssertionError as exc:
        wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        return _failure_result(
            sid=sid,
            split_classification=spec.split_classification,
            verdict="FAIL",
            ok=True,
            ablation_count=spec.ablation_count,
            label_free=label_free,
            zero_leakage_verified=zero_leakage_verified,
            seed_salt=validated_salt,
            wall_ms=wall_ms,
            error=str(exc),
        )
    except Exception as exc:
        wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        return _failure_result(
            sid=sid,
            split_classification=spec.split_classification,
            verdict="UNDETERMINED",
            ok=False,
            ablation_count=spec.ablation_count,
            label_free=label_free,
            zero_leakage_verified=zero_leakage_verified,
            seed_salt=validated_salt,
            wall_ms=wall_ms,
            error=f"{type(exc).__name__}: {exc}",
        )

    ablations, ablations_verified, defects_caught, defects_total, valid_accepted, valid_total = bundle
    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    return ScenarioAuditResult(
        scenario=sid,
        split_classification=spec.split_classification,
        verdict="PASS",
        ok=True,
        passed=True,
        defects_caught=defects_caught,
        defects_total=defects_total,
        valid_accepted=valid_accepted,
        valid_total=valid_total,
        ablation_count=spec.ablation_count,
        ablations_verified=ablations_verified,
        label_free=label_free,
        anti_gaming_verified=True,
        zero_leakage_verified=zero_leakage_verified,
        seed_salt=validated_salt,
        wall_time_ms=wall_ms,
        checks={
            "label_free": label_free,
            "zero_leakage": zero_leakage_verified,
            "anti_gaming": True,
            "ablations_exact": ablations_verified == spec.ablation_count,
            "complete_spec_passed": True,
            "valid_architectures_min_2": valid_accepted >= 2,
        },
        ablations=ablations,
    )


def build_undetermined_audit_receipt(
    *,
    error: str,
    scenarios: Sequence[str] = (),
    include_private: bool = False,
    seed_salt: str | None = None,
    wall_time_ms: float = 0.0,
) -> dict[str, Any]:
    """Build a SHA-256-sealed exit-3 receipt when discovery or setup faults before auditing."""
    items = [
        dataclasses.asdict(
            _failure_result(
                sid=str(raw),
                split_classification="unknown",
                verdict="UNDETERMINED",
                ok=False,
                ablation_count=0,
                label_free=None,
                zero_leakage_verified=None,
                seed_salt=seed_salt,
                wall_ms=0.0,
                error=error,
            )
        )
        for raw in scenarios
    ]
    receipt: dict[str, Any] = {
        "schema_version": GRADER_AUDIT_RECEIPT_SCHEMA_VERSION,
        "created_at_utc": _utc_now_iso(),
        "verdict": "UNDETERMINED",
        "cli_exit_code": EXIT_UNDETERMINED,
        "ok": False,
        "passed": False,
        "error": error,
        "include_private": include_private,
        "seed_salt": seed_salt,
        "scenarios_audited": len(items),
        "scenarios_passed": 0,
        "scenarios_failed": 0,
        "scenarios_undetermined": len(items),
        "wall_time_ms": wall_time_ms,
        "scenarios": items,
    }
    receipt["receipt_sha256"] = _canonical_receipt_sha256(receipt)
    return receipt


def audit_scenarios(
    scenarios: Sequence[str],
    *,
    include_private: bool = False,
    seed_salt: str | None = None,
) -> dict[str, Any]:
    """Audit selected scenarios and emit a SHA-256-sealed `proofrig-grader-audit/v1` receipt."""
    if not scenarios:
        raise SandboxValidationError("Specify at least one scenario to audit.")
    normalized = tuple(normalize_scenario_id(s, allow_private=True) for s in scenarios)
    validated_salt = validate_audit_seed_salt(normalized, seed_salt)

    t0 = time.perf_counter()
    results = [audit_scenario(sid, seed_salt=validated_salt) for sid in normalized]
    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)

    scenarios_passed = sum(1 for item in results if item.verdict == "PASS")
    scenarios_failed = sum(1 for item in results if item.verdict == "FAIL")
    scenarios_undetermined = sum(1 for item in results if item.verdict == "UNDETERMINED")

    if scenarios_undetermined > 0:
        verdict: AuditVerdict = "UNDETERMINED"
        cli_exit_code = EXIT_UNDETERMINED
        ok = False
        passed = False
    elif scenarios_failed > 0:
        verdict = "FAIL"
        cli_exit_code = EXIT_FAIL
        ok = True
        passed = False
    else:
        verdict = "PASS"
        cli_exit_code = EXIT_PASS
        ok = True
        passed = True

    receipt: dict[str, Any] = {
        "schema_version": GRADER_AUDIT_RECEIPT_SCHEMA_VERSION,
        "created_at_utc": _utc_now_iso(),
        "verdict": verdict,
        "cli_exit_code": cli_exit_code,
        "ok": ok,
        "passed": passed,
        "error": None,
        "include_private": include_private,
        "seed_salt": validated_salt,
        "scenarios_audited": len(results),
        "scenarios_passed": scenarios_passed,
        "scenarios_failed": scenarios_failed,
        "scenarios_undetermined": scenarios_undetermined,
        "wall_time_ms": wall_ms,
        "scenarios": [dataclasses.asdict(item) for item in results],
    }
    receipt["receipt_sha256"] = _canonical_receipt_sha256(receipt)
    return receipt


__all__ = [
    "GRADER_AUDIT_RECEIPT_SCHEMA_VERSION",
    "AuditVerdict",
    "ScenarioAuditResult",
    "audit_scenario",
    "audit_scenarios",
    "build_undetermined_audit_receipt",
    "resolve_audit_scenarios",
    "validate_audit_seed_salt",
    "verify_grader_audit_receipt",
]
