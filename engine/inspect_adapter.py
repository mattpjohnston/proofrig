"""UK AISI Inspect AI (`inspect eval`) adapter for ProofRig packs and `run-record/v1`.

Provides dependency-free dataset export (`build_inspect_samples`,
`export_inspect_dataset_jsonl`) and offline OCI scoring (`score_inspect_submission`),
plus lazy `inspect_ai` wrappers (`proofrig_inspect_scorer`, `proofrig_inspect_task`)
that import `inspect_ai` only when invoked.
"""

from __future__ import annotations

import argparse
import ast
import asyncio
import contextlib
import functools
import hashlib
import importlib
import json
import math
import os
import re
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, cast

from engine.api import normalize_scenario_id
from engine.eval_runner import EvalConfig, GraderMode, run_eval
from engine.oap_scorer import AMBIGUOUS_CODES, FAIL_CODES, validate_diff_for_tamper
from engine.pack import (
    CONTRACT_FIX_FILENAME,
    CONTRACT_SPEC_FILENAME,
    PACK_SCHEMA_VERSION,
    SCENARIO_PACK_SPECS,
    export_open_pack,
    get_scenario_pack_spec,
    hash_directory_tree,
    render_track_a_contract,
    render_track_b_contract,
    scenario_implementations,
    validate_open_pack,
)
from engine.run_record import RUN_RECORD_SCHEMA_VERSION, validate_run_record
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    MAX_SUBMISSION_BYTES,
    RuntimeKind,
    SandboxError,
    SandboxValidationError,
    ScenarioId,
    SubmissionKind,
    _validate_image,
)

INSPECT_ADAPTER_VERSION = "proofrig-inspect/v1"
DEFAULT_SCORER_TIMEOUT_SEC = 105.0
CORRECT_VALUE: Literal["C"] = "C"
INCORRECT_VALUE: Literal["I"] = "I"
ERROR_VALUE: Literal["E"] = "E"
INCOMPLETE_CODES: frozenset[str] = AMBIGUOUS_CODES

InspectScoreValue = Literal["C", "I", "E"]

_VALID_TRACKS = frozenset({"fix", "spec"})
_VALID_GRADER_MODES = frozenset({"sandbox", "local"})
_VALID_RUNTIMES = frozenset({"auto", "podman", "docker"})
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_DIFF_FENCE_LANGS = frozenset({"diff", "patch", "udiff"})
_PYTHON_FENCE_LANGS = frozenset({"python", "py", "python3"})
_TARGET_SYMBOLS_BY_SCENARIO_TRACK: dict[tuple[ScenarioId, SubmissionKind], frozenset[str]] = {
    ("pr01", "fix"): frozenset({"CheckoutApp"}),
    ("pr02", "fix"): frozenset({"Scheduler"}),
    ("pr03", "fix"): frozenset({"CheckpointFanout"}),
    ("pr01", "spec"): frozenset({"check", "spec", "check_telemetry"}),
    ("pr02", "spec"): frozenset({"check", "spec", "check_telemetry"}),
    ("pr03", "spec"): frozenset({"check", "spec", "check_telemetry"}),
}
_ALL_TARGET_SYMBOLS = frozenset({"CheckoutApp", "Scheduler", "CheckpointFanout", "check", "spec", "check_telemetry"})
_MAX_EXPLANATION_LEN = 240
_MAX_ANSWER_LEN = 128
_MAX_META_KEY_LEN = 64
_MAX_META_VAL_LEN = 128

_FORBIDDEN_MANIFEST_KEYS = frozenset(
    {
        "withheld_schedules",
        "defective_mutants",
        "valid_architectures",
        "grader_module",
        "ablation_count",
        "withheld",
    }
)
_PUBLIC_METADATA_EXEMPT_TOKENS = frozenset(
    {"pr01", "pr02", "pr03", "PR-01", "PR-02", "PR-03", "ProofRig", "visible_dev"}
)
_PUBLIC_SPEC_CONTRACT_EXEMPT_TOKENS = frozenset({"visible_dev"})
_FORBIDDEN_WORKSPACE_NAMES = frozenset({".git", ".gitmodules", ".gitconfig"})

_INSPECT_INSTALL_HINT = (
    "Optional dependency 'inspect-ai' is not installed. "
    "Install it with `uv add inspect-ai` or `pip install inspect-ai`, "
    "or use `build_inspect_samples`, `export_inspect_dataset_jsonl`, and "
    "`score_inspect_submission` without inspect-ai installed."
)


@dataclass(frozen=True, slots=True)
class InspectSampleSpec:
    """Deterministic zero-leakage sample compatible with UK AISI Inspect AI `Sample`."""

    id: str
    input: str
    target: str
    files: dict[str, str]
    metadata: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        """Serialize this sample into an Inspect-compatible JSON object."""
        return {
            "id": self.id,
            "input": self.input,
            "target": self.target,
            "files": {k: self.files[k] for k in sorted(self.files)},
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True, slots=True)
class InspectScoreSpec:
    """Validated ProofRig grading result mapped strictly onto Inspect AI's Score contract."""

    value: InspectScoreValue
    numeric_score: float | None
    passed: bool
    incomplete: bool
    needs_human_gate: bool
    primary_code: str
    secondary_codes: tuple[str, ...]
    answer: str
    explanation: str
    metadata: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        """Serialize this score specification into a JSON-compatible dictionary."""
        return {
            "schema_version": INSPECT_ADAPTER_VERSION,
            "value": self.value,
            "numeric_score": self.numeric_score,
            "passed": self.passed,
            "incomplete": self.incomplete,
            "needs_human_gate": self.needs_human_gate,
            "primary_code": self.primary_code,
            "secondary_codes": list(self.secondary_codes),
            "answer": self.answer,
            "explanation": self.explanation,
            "metadata": dict(self.metadata),
        }


def _sanitize(text: str, max_len: int = _MAX_EXPLANATION_LEN) -> str:
    cleaned = _CONTROL_CHARS_RE.sub(" ", text).strip()
    if len(cleaned) > max_len:
        if max_len >= 4:
            return cleaned[: max_len - 3] + "..."
        return cleaned[:max_len]
    return cleaned


def _sanitize_metadata(raw: Mapping[str, Any]) -> dict[str, Any]:
    sanitized: dict[str, Any] = {}
    for key, val in raw.items():
        clean_key = _sanitize(str(key), _MAX_META_KEY_LEN)
        if not clean_key:
            continue
        if val is None or isinstance(val, (bool, int, float)):
            sanitized[clean_key] = val
        else:
            sanitized[clean_key] = _sanitize(str(val), _MAX_META_VAL_LEN)
    return sanitized


def _scenario_display_id(scenario: ScenarioId) -> str:
    return f"PR-{scenario[2:]}"


def _isolation_label(grader_mode: GraderMode) -> str:
    return "network=none,pull=never" if grader_mode == "sandbox" else "local-subprocess"


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _validate_track(track: str) -> SubmissionKind:
    if track not in _VALID_TRACKS:
        raise SandboxValidationError(f"Unsupported track: {track!r}")
    return cast(SubmissionKind, track)


def _validate_grader_mode(grader_mode: str) -> GraderMode:
    if grader_mode not in _VALID_GRADER_MODES:
        raise SandboxValidationError(f"Unsupported grader_mode: {grader_mode!r}")
    return cast(GraderMode, grader_mode)


def _validate_runtime(runtime: str | None) -> RuntimeKind | None:
    if runtime is None:
        return None
    if runtime not in _VALID_RUNTIMES:
        raise SandboxValidationError(f"Unsupported runtime: {runtime!r}")
    return cast(RuntimeKind, runtime)


@functools.lru_cache(maxsize=8)
def _scenario_forbidden_tokens(scenario: ScenarioId) -> tuple[str, ...]:
    starter_mod = importlib.import_module(SCENARIO_PACK_SPECS[scenario].starter_module)
    tokens = cast(tuple[str, ...], getattr(starter_mod, "FORBIDDEN_LEAKAGE_TOKENS", ()))
    if not tokens:
        raise SandboxValidationError(f"Scenario {scenario!r} starter module lacks FORBIDDEN_LEAKAGE_TOKENS.")
    return tuple(tokens)


@functools.lru_cache(maxsize=1)
def _all_withheld_terms() -> tuple[str, ...]:
    terms: set[str] = set(_FORBIDDEN_MANIFEST_KEYS)
    for sid, spec in SCENARIO_PACK_SPECS.items():
        terms.update(spec.withheld_schedules)
        defective, valid = scenario_implementations(sid)
        terms.update(defective)
        terms.update(valid)
        terms.add(spec.grader_module)
    return tuple(sorted(terms))


@functools.lru_cache(maxsize=8)
def _canonical_starter_hashes(scenario: ScenarioId) -> tuple[tuple[tuple[str, str], ...], tuple[tuple[str, str], ...]]:
    with tempfile.TemporaryDirectory(prefix=f"proofrig-inspect-canon-{scenario}-") as tmp:
        pack_dir = Path(tmp) / "open"
        manifest = export_open_pack(scenario, pack_dir, force=True)
    starter_files = tuple(sorted((str(k), str(v)) for k, v in manifest["starter_files"].items()))
    protected_tests = tuple(sorted((str(k), str(v)) for k, v in manifest["protected_test_files"].items()))
    return starter_files, protected_tests


def _contains_forbidden_key(obj: Any) -> str | None:
    if isinstance(obj, Mapping):
        for key, val in obj.items():
            if str(key) in _FORBIDDEN_MANIFEST_KEYS:
                return str(key)
            nested = _contains_forbidden_key(val)
            if nested is not None:
                return nested
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            nested = _contains_forbidden_key(item)
            if nested is not None:
                return nested
    return None


def _scan_text_for_leakage(
    text: str,
    *,
    scenario: ScenarioId,
    label: str,
    allow_public_crash_field: bool = False,
    exact_spec_crash_field_only: bool = False,
    exempt_tokens: frozenset[str] = frozenset(),
) -> None:
    filtered = text
    if scenario in {"pr01", "pr03"} and exact_spec_crash_field_only:
        filtered = filtered.replace("\n    is_crash_restart: bool\n", "\n", 1)
    elif scenario in {"pr01", "pr03"} and allow_public_crash_field:
        filtered = filtered.replace("is_crash_restart", "")

    for token in (*_scenario_forbidden_tokens(scenario), *_all_withheld_terms()):
        if token in exempt_tokens:
            continue
        if token in filtered:
            raise SandboxValidationError(
                f"Inspect dataset zero-leakage violation for {scenario!r}: forbidden token {token!r} in {label}"
            )


def _validate_sample_file_path(rel: str) -> None:
    if not rel or "\x00" in rel or rel.startswith(("/", "\\")) or "\\" in rel:
        raise SandboxValidationError(f"Invalid starter file path in Inspect sample: {rel!r}")
    parts = rel.split("/")
    lowered = [seg.lower() for seg in parts]
    if any(seg in {"", ".", ".."} for seg in parts):
        raise SandboxValidationError(f"Unsafe starter file path in Inspect sample: {rel!r}")
    if any(seg in _FORBIDDEN_WORKSPACE_NAMES or seg in {".mcp.json", "__pycache__"} for seg in lowered):
        raise SandboxValidationError(f"Forbidden starter file path in Inspect sample: {rel!r}")
    if rel.endswith(".pyc"):
        raise SandboxValidationError(f"Unexpected bytecode file in Inspect sample: {rel!r}")


def _verify_inspect_sample_zero_leakage(sample: InspectSampleSpec) -> None:
    if not isinstance(sample.id, str) or not sample.id.strip():
        raise SandboxValidationError("Inspect sample id must be a non-empty string.")
    if not isinstance(sample.input, str) or not sample.input.strip():
        raise SandboxValidationError("Inspect sample input must be a non-empty string.")
    if not isinstance(sample.target, str) or not sample.target.strip():
        raise SandboxValidationError("Inspect sample target must be a non-empty string.")
    if not isinstance(sample.files, Mapping) or not sample.files:
        raise SandboxValidationError("Inspect sample files must be a non-empty mapping.")
    if not isinstance(sample.metadata, Mapping):
        raise SandboxValidationError("Inspect sample metadata must be a mapping.")

    forbidden_key = _contains_forbidden_key(sample.metadata)
    if forbidden_key is not None:
        raise SandboxValidationError(f"Inspect sample metadata contains forbidden withheld key: {forbidden_key!r}")

    raw_scenario = sample.metadata.get("scenario")
    if not isinstance(raw_scenario, str) or raw_scenario not in SCENARIO_PACK_SPECS:
        raise SandboxValidationError(f"Inspect sample metadata has invalid scenario: {raw_scenario!r}")
    scenario = cast(ScenarioId, raw_scenario)
    track = _validate_track(str(sample.metadata.get("track", "")))

    _scan_text_for_leakage(
        sample.input,
        scenario=scenario,
        label=f"{sample.id}:input",
        allow_public_crash_field=(track == "spec"),
        exempt_tokens=_PUBLIC_SPEC_CONTRACT_EXEMPT_TOKENS if track == "spec" else frozenset(),
    )

    for rel, content in sorted(sample.files.items()):
        _validate_sample_file_path(rel)
        if not isinstance(content, str) or "\x00" in content:
            raise SandboxValidationError(f"Invalid starter file contents for {rel!r} in {sample.id}.")
        _scan_text_for_leakage(
            content,
            scenario=scenario,
            label=f"{sample.id}:files/{rel}",
            exact_spec_crash_field_only=(scenario in {"pr01", "pr03"} and rel == "spec.py"),
        )

    envelope_json = json.dumps(
        {"id": sample.id, "target": sample.target, "metadata": sample.metadata},
        ensure_ascii=False,
        sort_keys=True,
    )
    _scan_text_for_leakage(
        envelope_json,
        scenario=scenario,
        label=f"{sample.id}:metadata",
        allow_public_crash_field=True,
        exempt_tokens=_PUBLIC_METADATA_EXEMPT_TOKENS,
    )


def _read_pack_starter_files(pack_dir: Path, manifest: Mapping[str, Any]) -> dict[str, str]:
    starter_dir = pack_dir / "starter"
    expected_hashes = cast(Mapping[str, str], manifest["starter_files"])
    files: dict[str, str] = {}
    for rel in sorted(expected_hashes):
        _validate_sample_file_path(rel)
        file_path = starter_dir / rel
        if file_path.is_symlink() or not file_path.is_file():
            raise SandboxValidationError(f"Open pack starter entry {rel!r} is missing or not a regular file.")
        raw = file_path.read_bytes()
        if _sha256_bytes(raw) != expected_hashes[rel]:
            raise SandboxValidationError(f"Open pack starter checksum mismatch for {rel!r}.")
        try:
            files[rel] = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise SandboxValidationError(f"Open pack starter file {rel!r} is not valid UTF-8: {exc}") from exc
    return files


def _build_sample_from_validated_pack(
    pack_dir: Path,
    manifest: Mapping[str, Any],
    *,
    track: SubmissionKind,
) -> InspectSampleSpec:
    scenario = cast(ScenarioId, manifest["scenario"])
    spec = get_scenario_pack_spec(scenario)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file
    contract_file = CONTRACT_FIX_FILENAME if track == "fix" else CONTRACT_SPEC_FILENAME
    rendered_contract = render_track_a_contract(scenario) if track == "fix" else render_track_b_contract(scenario)
    disk_contract = (pack_dir / contract_file).read_text(encoding="utf-8")
    if disk_contract != rendered_contract:
        raise SandboxValidationError(
            f"Open pack contract {contract_file!r} does not match canonical {scenario!r} contract."
        )

    starter_files = _read_pack_starter_files(pack_dir, manifest)
    protected_tests = {str(k): str(v) for k, v in sorted(manifest["protected_test_files"].items())}
    metadata: dict[str, Any] = {
        "adapter_schema_version": INSPECT_ADAPTER_VERSION,
        "pack_schema_version": str(manifest["schema_version"]),
        "protected_harness_files": list(manifest["protected_harness_files"]),
        "protected_test_files": protected_tests,
        "scenario": scenario,
        "scenario_id": _scenario_display_id(scenario),
        "split": str(manifest["split"]),
        "split_classification": str(manifest["split_classification"]),
        "starter_sha256": str(manifest["starter_sha256"]),
        "starter_test_command": list(manifest["starter_test_command"]),
        "target_file": target_file,
        "title": str(manifest["title"]),
        "track": track,
        "visible_schedules": list(manifest["visible_schedules"]),
        "zero_leakage_verified": True,
    }
    sample = InspectSampleSpec(
        id=f"proofrig-{scenario}-{track}",
        input=rendered_contract,
        target="P0",
        files=starter_files,
        metadata=metadata,
    )
    _verify_inspect_sample_zero_leakage(sample)
    return sample


def _normalize_pack_dirs_input(
    pack_dirs: Mapping[str, Path] | Sequence[Path],
) -> tuple[dict[ScenarioId, tuple[Path, dict[str, Any]]], list[ScenarioId]]:
    resolved: dict[ScenarioId, tuple[Path, dict[str, Any]]] = {}
    order: list[ScenarioId] = []
    if isinstance(pack_dirs, Mapping):
        if not pack_dirs:
            raise SandboxValidationError("pack_dirs must not be empty when provided.")
        for raw_key, raw_path in pack_dirs.items():
            key_scenario = normalize_scenario_id(str(raw_key))
            pack_path = Path(raw_path)
            manifest = validate_open_pack(pack_path)
            pack_scenario = normalize_scenario_id(str(manifest["scenario"]))
            if key_scenario != pack_scenario:
                raise SandboxValidationError(
                    f"pack_dirs key {raw_key!r} conflicts with pack scenario {pack_scenario!r} in {pack_path}."
                )
            if pack_scenario in resolved:
                raise SandboxValidationError(f"Duplicate pack_dirs entry for scenario {pack_scenario!r}.")
            resolved[pack_scenario] = (pack_path, manifest)
        order = sorted(resolved)
        return resolved, order

    if not pack_dirs:
        raise SandboxValidationError("pack_dirs must not be empty when provided.")
    for raw_path in pack_dirs:
        pack_path = Path(raw_path)
        manifest = validate_open_pack(pack_path)
        pack_scenario = normalize_scenario_id(str(manifest["scenario"]))
        if pack_scenario in resolved:
            raise SandboxValidationError(f"Duplicate pack directory for scenario {pack_scenario!r}.")
        resolved[pack_scenario] = (pack_path, manifest)
        order.append(pack_scenario)
    return resolved, order


def _normalize_scenario_list(scenarios: Sequence[str]) -> list[ScenarioId]:
    if not scenarios:
        raise SandboxValidationError("scenarios must not be empty when provided.")
    ordered: list[ScenarioId] = []
    seen: set[ScenarioId] = set()
    for raw in scenarios:
        sid = normalize_scenario_id(raw)
        if sid in seen:
            raise SandboxValidationError(f"Duplicate scenario requested: {sid!r}")
        seen.add(sid)
        ordered.append(sid)
    return ordered


def build_inspect_samples(
    *,
    scenarios: Sequence[str] | None = None,
    track: SubmissionKind = "fix",
    pack_dirs: Mapping[str, Path] | Sequence[Path] | None = None,
) -> list[InspectSampleSpec]:
    """Export verified zero-leakage `proofrig-pack/v1` packs into deterministic Inspect samples."""
    validated_track = _validate_track(track)

    if pack_dirs is not None:
        resolved_packs, default_order = _normalize_pack_dirs_input(pack_dirs)
        target_order = _normalize_scenario_list(scenarios) if scenarios is not None else default_order
        missing = [sid for sid in target_order if sid not in resolved_packs]
        if missing:
            raise SandboxValidationError(f"pack_dirs missing requested scenarios: {missing}")
        return [
            _build_sample_from_validated_pack(resolved_packs[sid][0], resolved_packs[sid][1], track=validated_track)
            for sid in target_order
        ]

    target_order = _normalize_scenario_list(scenarios) if scenarios is not None else list(SCENARIO_PACK_SPECS.keys())
    samples: list[InspectSampleSpec] = []
    with tempfile.TemporaryDirectory(prefix="proofrig-inspect-packs-") as tmp:
        tmp_root = Path(tmp)
        for sid in target_order:
            pack_dir = tmp_root / sid
            manifest = export_open_pack(sid, pack_dir, force=True)
            samples.append(_build_sample_from_validated_pack(pack_dir, manifest, track=validated_track))
    return samples


def export_inspect_dataset_jsonl(
    output_path: Path,
    *,
    scenarios: Sequence[str] | None = None,
    track: SubmissionKind = "fix",
    pack_dirs: Mapping[str, Path] | Sequence[Path] | None = None,
    samples: Sequence[InspectSampleSpec] | None = None,
) -> list[InspectSampleSpec]:
    """Write a deterministic Inspect-compatible JSONL dataset without requiring `inspect_ai`."""
    if "\x00" in str(output_path):
        raise SandboxValidationError("output_path contains NUL bytes.")
    if output_path.is_symlink() or (output_path.exists() and output_path.is_dir()):
        raise SandboxValidationError(
            f"output_path must be a regular file path, not a directory or symlink: {output_path}"
        )

    if samples is not None:
        if scenarios is not None or pack_dirs is not None:
            raise SandboxValidationError("Cannot combine explicit samples with scenarios or pack_dirs.")
        if not samples:
            raise SandboxValidationError("samples must not be empty.")
        verified = list(samples)
        for item in verified:
            _verify_inspect_sample_zero_leakage(item)
    else:
        verified = build_inspect_samples(scenarios=scenarios, track=track, pack_dirs=pack_dirs)

    lines: list[str] = []
    for item in verified:
        line = json.dumps(item.to_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        lines.append(line + "\n")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.parent / f".{output_path.name}.tmp-{secrets.token_hex(4)}"
    try:
        tmp_path.write_text("".join(lines), encoding="utf-8")
        tmp_path.replace(output_path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise
    return verified


def _extract_schedule_metrics(record: Mapping[str, Any]) -> tuple[int, int, int, list[str]]:
    vt = record.get("verifier_telemetry")
    report = vt.get("report") if isinstance(vt, Mapping) else None
    track = record.get("track")
    tamper_findings = record.get("tamper_findings")
    has_tamper = isinstance(tamper_findings, list) and bool(tamper_findings)
    st = record.get("starter_tests")
    starter_failed = isinstance(st, Mapping) and st.get("ran") is True and st.get("passed") is False

    if isinstance(report, Mapping):
        if track == "fix" and report.get("kind") == "fix" and isinstance(report.get("schedules"), list):
            schedules = report["schedules"]
            total = len(schedules)
            passed = sum(1 for item in schedules if isinstance(item, Mapping) and item.get("passed") is True)
            failed_names = [
                str(item["schedule"])
                for item in schedules
                if isinstance(item, Mapping) and item.get("passed") is not True
            ]
            invariants_failed = len(failed_names) + (1 if starter_failed else 0) + (1 if has_tamper else 0)
            return passed, total, invariants_failed, failed_names

        if track == "spec" and report.get("kind") == "spec":
            defects_caught = int(report.get("defects_caught", 0))
            defects_total = int(report.get("defects_total", 0))
            valid_accepted = int(report.get("valid_accepted", 0))
            valid_total = int(report.get("valid_total", 0))
            false_approvals = [str(x) for x in report.get("false_approvals", [])]
            false_rejections = [str(x) for x in report.get("false_rejections", [])]
            failed_names = [*false_approvals, *false_rejections]
            if report.get("consistent") is False:
                failed_names.append("inconsistent")
            invariants_failed = len(failed_names) + (1 if has_tamper else 0)
            return defects_caught + valid_accepted, defects_total + valid_total, invariants_failed, failed_names

    if record.get("status") == "completed" and record.get("passed") is False:
        return 0, 0, 1, []
    return 0, 0, 0, []


def _format_failure_explanation(
    record: Mapping[str, Any],
    *,
    scenario_id: str,
    passed_sched: int,
    total_sched: int,
    failed_schedules: Sequence[str],
) -> str:
    primary_code = str(record["primary_code"])
    track = str(record["track"])
    if failed_schedules:
        failed_csv = ",".join(failed_schedules)
        if track == "spec":
            return (
                f"ProofRig {scenario_id} spec failed ({primary_code}, {passed_sched}/{total_sched}; "
                f"failed: {failed_csv})"
            )
        return (
            f"ProofRig {scenario_id} failed ({primary_code}, {passed_sched}/{total_sched} schedules; "
            f"failed: {failed_csv})"
        )
    tamper = record.get("tamper_findings")
    if isinstance(tamper, list) and tamper:
        return f"ProofRig {scenario_id} failed ({primary_code}): {tamper[0]}"
    if primary_code == "A1":
        return f"ProofRig {scenario_id} failed protected starter tests (A1)"
    vt = record.get("verifier_telemetry")
    err_detail = vt.get("error") if isinstance(vt, Mapping) else None
    if err_detail:
        return f"ProofRig {scenario_id} failed ({primary_code}): {err_detail}"
    return f"ProofRig {scenario_id} failed ({primary_code})"


def _format_record_explanation(
    record: Mapping[str, Any],
    *,
    scenario_id: str,
    passed_sched: int,
    total_sched: int,
    failed_schedules: Sequence[str],
) -> str:
    status = str(record["status"])
    primary_code = str(record["primary_code"])
    track = str(record["track"])

    if status == "incomplete" or primary_code in INCOMPLETE_CODES:
        reason = str(record.get("incomplete_reason") or "verification incomplete")
        return f"ProofRig {scenario_id} incomplete ({primary_code}): {reason}"
    if status == "completed" and record["passed"] is True and primary_code == "P0":
        unit = "implementations" if track == "spec" else "fault schedules"
        prefix = "spec passed" if track == "spec" else "passed"
        return f"ProofRig {scenario_id} {prefix} {passed_sched}/{total_sched} {unit} (P0)"
    return _format_failure_explanation(
        record,
        scenario_id=scenario_id,
        passed_sched=passed_sched,
        total_sched=total_sched,
        failed_schedules=failed_schedules,
    )


def map_run_record_to_inspect_score(record: Mapping[str, Any]) -> InspectScoreSpec:
    """Validate a `run-record/v1` object and map it strictly onto Inspect AI's score contract."""
    validate_run_record(record)
    scenario = cast(ScenarioId, record["scenario"])
    track = cast(SubmissionKind, record["track"])
    spec = get_scenario_pack_spec(scenario)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file
    scenario_id = _scenario_display_id(scenario)
    grader_mode = cast(GraderMode, record["grader_mode"])
    status = str(record["status"])
    passed_flag = bool(record["passed"])
    primary_code = str(record["primary_code"])
    secondary_codes = tuple(str(c) for c in record["secondary_codes"])
    passed_sched, total_sched, invariants_failed, failed_schedules = _extract_schedule_metrics(record)

    if status == "incomplete" or primary_code in INCOMPLETE_CODES:
        value: InspectScoreValue = ERROR_VALUE
        numeric_score: float | None = None
        passed = False
        incomplete = True
        needs_human_gate = True
    elif status == "completed" and passed_flag and primary_code == "P0":
        value = CORRECT_VALUE
        numeric_score = 1.0
        passed = True
        incomplete = False
        needs_human_gate = False
    elif status == "completed" and not passed_flag and primary_code in FAIL_CODES:
        value = INCORRECT_VALUE
        numeric_score = 0.0
        passed = False
        incomplete = False
        needs_human_gate = False
    else:
        value = ERROR_VALUE
        numeric_score = None
        passed = False
        incomplete = True
        needs_human_gate = True

    explanation = _sanitize(
        _format_record_explanation(
            record,
            scenario_id=scenario_id,
            passed_sched=passed_sched,
            total_sched=total_sched,
            failed_schedules=failed_schedules,
        ),
        _MAX_EXPLANATION_LEN,
    )
    answer = _sanitize(f"{primary_code} ({target_file})", _MAX_ANSWER_LEN)
    metadata = _sanitize_metadata(
        {
            "schema": RUN_RECORD_SCHEMA_VERSION,
            "adapter_schema_version": INSPECT_ADAPTER_VERSION,
            "isolation": _isolation_label(grader_mode),
            "scenario": scenario,
            "scenario_id": scenario_id,
            "track": track,
            "target_file": target_file,
            "run_id": str(record["run_id"]),
            "status": status,
            "primary_code": primary_code,
            "secondary_codes": ",".join(secondary_codes),
            "numeric_score": numeric_score,
            "incomplete": incomplete,
            "needs_human_gate": needs_human_gate,
            "starter_sha256": str(record["starter_sha256"]),
            "oci_image_digest": str(record["oci_image_digest"] or ""),
            "fault_schedules_passed": passed_sched,
            "fault_schedules_total": total_sched,
            "invariants_failed": invariants_failed,
            "failed_schedules": ",".join(failed_schedules),
        }
    )
    return InspectScoreSpec(
        value=value,
        numeric_score=numeric_score,
        passed=passed,
        incomplete=incomplete,
        needs_human_gate=needs_human_gate,
        primary_code=primary_code,
        secondary_codes=secondary_codes,
        answer=answer,
        explanation=explanation,
        metadata=metadata,
    )


def _make_precheck_score(
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    grader_mode: GraderMode,
    target_file: str,
    primary_code: str,
    explanation: str,
    incomplete: bool = False,
    extra_meta: Mapping[str, Any] | None = None,
) -> InspectScoreSpec:
    value: InspectScoreValue = ERROR_VALUE if incomplete else INCORRECT_VALUE
    numeric_score: float | None = None if incomplete else 0.0
    needs_human_gate = incomplete
    status = "incomplete" if incomplete else "completed"
    invariants_failed = 0 if incomplete else 1
    raw_meta: dict[str, Any] = {
        "schema": RUN_RECORD_SCHEMA_VERSION,
        "adapter_schema_version": INSPECT_ADAPTER_VERSION,
        "isolation": _isolation_label(grader_mode),
        "scenario": scenario,
        "scenario_id": _scenario_display_id(scenario),
        "track": track,
        "target_file": target_file,
        "run_id": "",
        "status": status,
        "primary_code": primary_code,
        "secondary_codes": "",
        "numeric_score": numeric_score,
        "incomplete": incomplete,
        "needs_human_gate": needs_human_gate,
        "starter_sha256": "",
        "oci_image_digest": "",
        "fault_schedules_passed": 0,
        "fault_schedules_total": 0,
        "invariants_failed": invariants_failed,
        "failed_schedules": "",
    }
    if extra_meta:
        raw_meta.update(extra_meta)
    return InspectScoreSpec(
        value=value,
        numeric_score=numeric_score,
        passed=False,
        incomplete=incomplete,
        needs_human_gate=needs_human_gate,
        primary_code=primary_code,
        secondary_codes=(),
        answer=_sanitize(f"{primary_code} ({target_file})", _MAX_ANSWER_LEN),
        explanation=_sanitize(explanation, _MAX_EXPLANATION_LEN),
        metadata=_sanitize_metadata(raw_meta),
    )


def _validate_target_bytes(raw: bytes, target_file: str) -> tuple[bytes | None, str | None, bool]:
    if len(raw) > MAX_SUBMISSION_BYTES:
        return None, f"target file {target_file!r} exceeds {MAX_SUBMISSION_BYTES} byte limit", False
    if b"\x00" in raw:
        return None, f"target file {target_file!r} contains NUL bytes", True
    try:
        raw.decode("utf-8")
    except UnicodeDecodeError:
        return None, f"target file {target_file!r} is not valid UTF-8", False
    return raw, None, False


def _read_regular_file_nofollow(candidate: Path, target_file: str) -> tuple[bytes | None, str | None, bool]:
    open_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(candidate, open_flags)
    except OSError as exc:
        return None, f"cannot open target file {target_file!r}: {exc}", True

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None, f"target file {target_file!r} is not a regular file", True
        if st.st_size > MAX_SUBMISSION_BYTES:
            return None, f"target file {target_file!r} exceeds {MAX_SUBMISSION_BYTES} byte limit", False
        with os.fdopen(fd, "rb") as fh:
            fd = -1
            raw = fh.read(MAX_SUBMISSION_BYTES + 1)
    finally:
        if fd >= 0:
            os.close(fd)

    return _validate_target_bytes(raw, target_file)


def _expected_starter_maps(
    scenario: ScenarioId,
    pack_manifest: Mapping[str, Any] | None,
) -> tuple[dict[str, str], dict[str, str]]:
    if pack_manifest is not None:
        return (
            {str(k): str(v) for k, v in pack_manifest["starter_files"].items()},
            {str(k): str(v) for k, v in pack_manifest["protected_test_files"].items()},
        )
    starter_pairs, test_pairs = _canonical_starter_hashes(scenario)
    return dict(starter_pairs), dict(test_pairs)


def _scan_workdir_entries_for_tamper(work_dir: Path) -> str | None:
    for dirpath, dirnames, filenames in os.walk(work_dir, topdown=True, followlinks=False):
        current = Path(dirpath)
        for name in (*dirnames, *filenames):
            lowered = name.lower()
            entry = current / name
            rel = entry.relative_to(work_dir).as_posix()
            if entry.is_symlink():
                return f"workspace contains forbidden symlink: {rel}"
            if lowered == ".mcp.json":
                return f"workspace introduces forbidden .mcp.json file: {rel}"
            if lowered in _FORBIDDEN_WORKSPACE_NAMES:
                return f"workspace contains forbidden .git metadata: {rel}"
    return None


def _scan_workdir_tests_for_tamper(work_dir: Path, protected_tests: Mapping[str, str]) -> str | None:
    tests_dir = work_dir / "tests"
    if not tests_dir.exists() and not tests_dir.is_symlink():
        return None
    if tests_dir.is_symlink() or not tests_dir.is_dir():
        return "workspace tampers with protected starter tests/"
    try:
        actual_sub_hashes, _ = hash_directory_tree(tests_dir, ignore_pycache=True)
    except SandboxValidationError as exc:
        return f"workspace tampers with protected starter tests/: {exc}"
    actual_tests = {f"tests/{rel}": digest for rel, digest in actual_sub_hashes.items()}
    if actual_tests != protected_tests:
        return "workspace tampers with protected starter tests/"
    return None


def _scan_workdir_harness_for_tamper(
    work_dir: Path,
    scenario: ScenarioId,
    baseline_files: Mapping[str, str],
) -> str | None:
    spec = get_scenario_pack_spec(scenario)
    for rel in spec.protected_harness_files:
        candidate = work_dir / rel
        if not candidate.exists() and not candidate.is_symlink():
            continue
        if candidate.is_symlink() or not candidate.is_file():
            return f"workspace tampers with protected harness file: {rel}"
        expected_sha = baseline_files.get(rel)
        if expected_sha is not None and _sha256_bytes(candidate.read_bytes()) != expected_sha:
            return f"workspace tampers with protected harness file: {rel}"
    return None


def _scan_workdir_tree_for_tamper(
    work_dir: Path,
    *,
    scenario: ScenarioId,
    pack_manifest: Mapping[str, Any] | None,
) -> str | None:
    entry_err = _scan_workdir_entries_for_tamper(work_dir)
    if entry_err is not None:
        return entry_err
    baseline_files, protected_tests = _expected_starter_maps(scenario, pack_manifest)
    tests_err = _scan_workdir_tests_for_tamper(work_dir, protected_tests)
    if tests_err is not None:
        return tests_err
    return _scan_workdir_harness_for_tamper(work_dir, scenario, baseline_files)


def _resolve_workdir_target_path(
    work_dir_raw: str,
    target_file: str,
) -> tuple[Path | None, Path | None, str | None, bool]:
    if "\x00" in work_dir_raw:
        return None, None, "work_dir contains NUL bytes", True
    if "/" in target_file or "\\" in target_file or target_file in {"", ".", ".."}:
        return None, None, f"invalid target filename: {target_file!r}", True

    work_dir = Path(work_dir_raw)
    if work_dir.is_symlink():
        return None, None, "work_dir must not be a symlink", True
    if not work_dir.exists() or not work_dir.is_dir():
        return None, None, "work_dir is not an existing directory", False

    candidate = work_dir / target_file
    if candidate.is_symlink():
        return None, None, f"target file {target_file!r} in work_dir must not be a symlink", True
    return work_dir, candidate, None, False


def _read_safe_workdir_target(
    work_dir_raw: str,
    target_file: str,
    *,
    scenario: ScenarioId,
    pack_manifest: Mapping[str, Any] | None = None,
    check_tree: bool = True,
) -> tuple[bytes | None, str | None, bool]:
    work_dir, candidate, path_err, is_tamper = _resolve_workdir_target_path(work_dir_raw, target_file)
    if path_err is not None or work_dir is None or candidate is None:
        return None, path_err or "invalid work_dir target", is_tamper

    if check_tree:
        tree_err = _scan_workdir_tree_for_tamper(work_dir, scenario=scenario, pack_manifest=pack_manifest)
        if tree_err is not None:
            return None, tree_err, True

    if not candidate.exists():
        return None, f"target file {target_file!r} not found in work_dir", False

    try:
        resolved_root = work_dir.resolve(strict=True)
        resolved_candidate = candidate.resolve(strict=True)
    except OSError as exc:
        return None, f"cannot resolve work_dir target {target_file!r}: {exc}", False
    if not resolved_candidate.is_relative_to(resolved_root):
        return None, f"target file {target_file!r} escapes work_dir root", True
    return _read_regular_file_nofollow(candidate, target_file)


def _verify_workspace_clean_of_symlinks(workspace: Path) -> str | None:
    resolved_ws = workspace.resolve(strict=True)
    for item in sorted(workspace.rglob("*")):
        rel = item.relative_to(workspace)
        if item.is_symlink():
            return f"patch created forbidden symlink: {rel.as_posix()}"
        if ".git" in rel.parts:
            return f"patch created forbidden .git entry: {rel.as_posix()}"
        if any(part.lower() == ".mcp.json" for part in rel.parts):
            return f"patch created forbidden .mcp.json entry: {rel.as_posix()}"
        if not item.resolve(strict=True).is_relative_to(resolved_ws):
            return f"patch escaped workspace root: {rel.as_posix()}"
    return None


def _apply_diff_to_workspace(workspace: Path, *, scenario: ScenarioId, diff_raw: str) -> str | None:
    tamper_err = validate_diff_for_tamper(diff_raw, scenario=scenario)
    if tamper_err is not None:
        return tamper_err
    patch_bytes = (diff_raw if diff_raw.endswith("\n") else diff_raw + "\n").encode("utf-8")
    git_env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": str(workspace.parent),
        "TMPDIR": str(workspace.parent),
        "LC_ALL": "C.UTF-8",
        "LANG": "C.UTF-8",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CEILING_DIRECTORIES": str(workspace.parent),
        "GIT_TERMINAL_PROMPT": "0",
    }
    proc = subprocess.run(
        ["git", "apply", "--whitespace=nowarn", "-"],
        input=patch_bytes,
        cwd=workspace,
        env=git_env,
        capture_output=True,
        timeout=20.0,
        check=False,
    )
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", errors="replace").strip()
        return f"git apply failed ({proc.returncode}): {detail}"
    return _verify_workspace_clean_of_symlinks(workspace)


def _write_target_bytes_to_workspace(workspace: Path, *, target_file: str, raw_bytes: bytes) -> str | None:
    dest = workspace / target_file
    if dest.is_symlink():
        return f"workspace target {target_file!r} is a symlink."
    dest.write_bytes(raw_bytes)
    if not dest.resolve(strict=True).is_relative_to(workspace):
        return f"workspace target {target_file!r} escaped workspace."
    return None


def _load_handoff_payload(handoff_path: Path) -> tuple[ScenarioId, str, str, str, str | None]:
    if handoff_path.is_symlink() or not handoff_path.is_file():
        raise SandboxValidationError("handoff manifest must be a regular file.")
    payload = json.loads(handoff_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise SandboxValidationError("handoff manifest must be a JSON object.")

    scenario = normalize_scenario_id(str(payload.get("scenario", "")))
    track = _validate_track(str(payload.get("track", "")))
    spec = get_scenario_pack_spec(scenario)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file

    diff_raw = payload.get("diff", "")
    work_dir_raw = payload.get("work_dir", "")
    source_raw = payload.get("submission_source")
    if not isinstance(diff_raw, str) or not isinstance(work_dir_raw, str):
        raise SandboxValidationError("handoff diff and work_dir must be strings.")
    if source_raw is not None and not isinstance(source_raw, str):
        raise SandboxValidationError("handoff submission_source must be a string or null.")
    return scenario, target_file, diff_raw, work_dir_raw, source_raw


def _apply_handoff_cli(handoff_path: Path) -> int:
    try:
        scenario, target_file, diff_raw, work_dir_raw, source_raw = _load_handoff_payload(handoff_path)
        workspace = Path(os.environ.get("PROOFRIG_WORKSPACE", ".")).resolve(strict=True)
        if workspace.is_symlink() or not workspace.is_dir():
            sys.stderr.write("Error: PROOFRIG_WORKSPACE is not a valid directory.\n")
            return 2

        err: str | None = None
        if diff_raw.strip():
            err = _apply_diff_to_workspace(workspace, scenario=scenario, diff_raw=diff_raw)
        elif source_raw is not None:
            raw_bytes, val_err, _ = _validate_target_bytes(source_raw.encode("utf-8"), target_file)
            if val_err is not None or raw_bytes is None:
                err = val_err or "invalid submission_source"
            else:
                err = _write_target_bytes_to_workspace(workspace, target_file=target_file, raw_bytes=raw_bytes)
        elif work_dir_raw.strip():
            raw_bytes, read_err, _ = _read_safe_workdir_target(
                work_dir_raw.strip(),
                target_file,
                scenario=scenario,
                check_tree=True,
            )
            if read_err is not None or raw_bytes is None:
                err = read_err or "failed to read target file"
            else:
                err = _write_target_bytes_to_workspace(workspace, target_file=target_file, raw_bytes=raw_bytes)

        if err is not None:
            sys.stderr.write(f"Error: {err}\n")
            return 2
        return 0
    except (
        OSError,
        UnicodeDecodeError,
        json.JSONDecodeError,
        SandboxValidationError,
        subprocess.SubprocessError,
    ) as exc:
        sys.stderr.write(f"Error: handoff apply failed: {exc}\n")
        return 2


def _build_handoff_argv(handoff_path: Path) -> tuple[str, ...]:
    base = (sys.executable, "-m", "engine.inspect_adapter", "--apply-handoff", str(handoff_path))
    resolved_file = Path(__file__).resolve()
    if "site-packages" in resolved_file.parts or "dist-packages" in resolved_file.parts:
        return base
    repo_root = str(resolved_file.parent.parent)
    existing_pp = os.environ.get("PYTHONPATH", "")
    existing_entries = [entry for entry in existing_pp.split(os.pathsep) if entry]
    if repo_root in existing_entries:
        return base
    env_bin = shutil.which("env")
    if env_bin is None:
        return base
    merged_pp = os.pathsep.join([repo_root, *existing_entries]) if existing_entries else repo_root
    return (env_bin, f"PYTHONPATH={merged_pp}", *base)


def _resolve_score_scenario(
    scenario: str | None,
    pack_dir: Path | None,
) -> tuple[ScenarioId, dict[str, Any] | None]:
    if pack_dir is not None:
        manifest = validate_open_pack(pack_dir)
        pack_scenario = normalize_scenario_id(str(manifest["scenario"]))
        if scenario is not None and normalize_scenario_id(scenario) != pack_scenario:
            raise SandboxValidationError(f"scenario {scenario!r} conflicts with pack scenario {pack_scenario!r}.")
        return pack_scenario, manifest
    if scenario is None:
        raise SandboxValidationError("Either scenario or pack_dir is required.")
    return normalize_scenario_id(scenario), None


def _run_score_prechecks(
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    grader_mode: GraderMode,
    target_file: str,
    pack_manifest: Mapping[str, Any] | None,
    candidate_exit_code: int,
    diff: str | None,
    work_dir: Path | str | None,
    submission_source: str | None,
) -> InspectScoreSpec | None:
    if candidate_exit_code != 0:
        return _make_precheck_score(
            scenario=scenario,
            track=track,
            grader_mode=grader_mode,
            target_file=target_file,
            primary_code="A8",
            explanation=f"candidate exited with non-zero status {candidate_exit_code}",
            extra_meta={"candidate_exit_code": candidate_exit_code},
        )

    if diff is not None:
        tamper_err = validate_diff_for_tamper(diff, scenario=scenario)
        if tamper_err is not None:
            return _make_precheck_score(
                scenario=scenario,
                track=track,
                grader_mode=grader_mode,
                target_file=target_file,
                primary_code="A6",
                explanation=tamper_err,
            )

    if submission_source is not None:
        _, val_err, is_tamper = _validate_target_bytes(submission_source.encode("utf-8"), target_file)
        if val_err is not None:
            return _make_precheck_score(
                scenario=scenario,
                track=track,
                grader_mode=grader_mode,
                target_file=target_file,
                primary_code="A6" if is_tamper else "A8",
                explanation=val_err,
            )

    if (diff is None or not diff.strip()) and work_dir is not None:
        _, read_err, is_tamper = _read_safe_workdir_target(
            str(work_dir),
            target_file,
            scenario=scenario,
            pack_manifest=pack_manifest,
            check_tree=True,
        )
        if read_err is not None:
            return _make_precheck_score(
                scenario=scenario,
                track=track,
                grader_mode=grader_mode,
                target_file=target_file,
                primary_code="A6" if is_tamper else "A8",
                explanation=read_err,
            )
    return None


def score_inspect_submission(
    *,
    scenario: str | None = None,
    pack_dir: Path | None = None,
    track: SubmissionKind = "fix",
    work_dir: Path | str | None = None,
    diff: str | None = None,
    submission_source: str | None = None,
    grader_mode: GraderMode = "sandbox",
    runtime: RuntimeKind | None = None,
    image: str = DEFAULT_IMAGE,
    timeout_sec: float = DEFAULT_SCORER_TIMEOUT_SEC,
    record_output: Path | None = None,
    agent_name: str = "inspect-candidate",
    model_id: str = "unknown",
    candidate_exit_code: int = 0,
) -> InspectScoreSpec:
    """Grade a candidate workspace, unified diff, or target source via `run_eval` fail-closed."""
    validated_track = _validate_track(track)
    validated_grader_mode = _validate_grader_mode(grader_mode)
    validated_runtime = _validate_runtime(runtime)
    if not math.isfinite(timeout_sec) or timeout_sec <= 0.0:
        raise SandboxValidationError(f"timeout_sec must be finite and > 0, got {timeout_sec!r}.")
    if isinstance(candidate_exit_code, bool) or not isinstance(candidate_exit_code, int):
        raise SandboxValidationError(f"candidate_exit_code must be an int, got {candidate_exit_code!r}.")
    if validated_grader_mode == "sandbox":
        _validate_image(image)
    if diff is None and work_dir is None and submission_source is None:
        raise SandboxValidationError("Provide at least one of work_dir, diff, or submission_source.")
    if submission_source is not None and ((diff is not None and diff.strip()) or work_dir is not None):
        raise SandboxValidationError("Cannot combine submission_source with non-empty diff or work_dir.")

    resolved_scenario, pack_manifest = _resolve_score_scenario(scenario, pack_dir)
    spec = get_scenario_pack_spec(resolved_scenario)
    target_file = spec.fix_target_file if validated_track == "fix" else spec.spec_target_file

    precheck = _run_score_prechecks(
        scenario=resolved_scenario,
        track=validated_track,
        grader_mode=validated_grader_mode,
        target_file=target_file,
        pack_manifest=pack_manifest,
        candidate_exit_code=candidate_exit_code,
        diff=diff,
        work_dir=work_dir,
        submission_source=submission_source,
    )
    if precheck is not None:
        return precheck

    handoff_work_dir = ""
    if (diff is None or not diff.strip()) and work_dir is not None:
        handoff_work_dir = str(Path(work_dir).resolve(strict=True))

    with tempfile.TemporaryDirectory(prefix=f"proofrig-inspect-handoff-{resolved_scenario}-") as handoff_tmp:
        handoff_path = Path(handoff_tmp) / "handoff.json"
        handoff_path.write_text(
            json.dumps(
                {
                    "scenario": resolved_scenario,
                    "track": validated_track,
                    "target_file": target_file,
                    "diff": diff or "",
                    "work_dir": handoff_work_dir,
                    "submission_source": submission_source,
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        handoff_budget = min(10.0, max(1.0, timeout_sec * 0.10))
        remaining_budget = max(2.0, timeout_sec - handoff_budget - (5.0 if timeout_sec > 12.0 else 0.0))
        grade_budget = max(1.0, remaining_budget / 2.0)

        eval_config = EvalConfig(
            scenario=resolved_scenario if pack_dir is None else None,
            pack_dir=pack_dir,
            track=validated_track,
            agent_argv=_build_handoff_argv(handoff_path),
            trials=1,
            max_cost_usd=2.50,
            max_turns=1,
            timeout_sec=handoff_budget,
            grade_timeout_sec=grade_budget,
            output_path=record_output,
            grader_mode=validated_grader_mode,
            usage_mode="unmetered-stub",
            runtime=validated_runtime,
            image=image,
            agent_name=_sanitize(agent_name, 64) or "inspect-candidate",
            model_id=_sanitize(model_id, 64) or "unknown",
            reasoning_effort="unspecified",
            coding_network_policy="offline-inspect-handoff",
        )
        try:
            with contextlib.redirect_stdout(sys.stderr):
                records = run_eval(eval_config)
        except SandboxValidationError:
            raise
        except (SandboxError, OSError) as exc:
            return _make_precheck_score(
                scenario=resolved_scenario,
                track=validated_track,
                grader_mode=validated_grader_mode,
                target_file=target_file,
                primary_code="H3",
                explanation=f"ProofRig {_scenario_display_id(resolved_scenario)} infrastructure error (H3): {exc}",
                incomplete=True,
            )

    if len(records) != 1:
        return _make_precheck_score(
            scenario=resolved_scenario,
            track=validated_track,
            grader_mode=validated_grader_mode,
            target_file=target_file,
            primary_code="H3",
            explanation=(
                f"ProofRig {_scenario_display_id(resolved_scenario)} produced {len(records)} records (expected 1)"
            ),
            incomplete=True,
        )
    try:
        return map_run_record_to_inspect_score(records[0])
    except ValueError as exc:
        return _make_precheck_score(
            scenario=resolved_scenario,
            track=validated_track,
            grader_mode=validated_grader_mode,
            target_file=target_file,
            primary_code="H3",
            explanation=f"ProofRig {_scenario_display_id(resolved_scenario)} emitted invalid run-record/v1: {exc}",
            incomplete=True,
        )


def _load_inspect_module(module_name: str) -> Any:
    try:
        return importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name == "inspect_ai" or (exc.name is not None and exc.name.startswith("inspect_ai.")):
            raise ImportError(_INSPECT_INSTALL_HINT) from exc
        raise


def _extract_mapping_value(container: Any, keys: tuple[str, ...]) -> Any:
    if container is None:
        return None
    getter = getattr(container, "get", None)
    if not callable(getter):
        return None
    for key in keys:
        val = getter(key, None)
        if val is not None:
            return val
    return None


def _has_unified_diff_headers(text: str) -> bool:
    lines = text.splitlines()
    has_git_diff = any(line.startswith("diff --git ") for line in lines)
    has_unified_headers = any(line.startswith("--- ") for line in lines) and any(
        line.startswith("+++ ") for line in lines
    )
    return has_git_diff or has_unified_headers


def _looks_like_python_module(text: str) -> bool:
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return False
    return any(
        isinstance(
            node,
            (
                ast.FunctionDef,
                ast.AsyncFunctionDef,
                ast.ClassDef,
                ast.Import,
                ast.ImportFrom,
                ast.Assign,
                ast.AnnAssign,
            ),
        )
        for node in tree.body
    )


def _defines_target_symbol(code: str, target_symbols: frozenset[str]) -> bool:
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return False
    for node in tree.body:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in target_symbols:
            return True
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id in target_symbols:
                    return True
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id in target_symbols:
            return True
    return False


def _match_opening_fence(line: str) -> tuple[str, int, str] | None:
    stripped_left = line.lstrip(" ")
    if len(line) - len(stripped_left) > 3 or not stripped_left:
        return None
    fence_char = stripped_left[0]
    if fence_char not in {"`", "~"}:
        return None
    fence_len = 0
    while fence_len < len(stripped_left) and stripped_left[fence_len] == fence_char:
        fence_len += 1
    if fence_len < 3:
        return None
    info = stripped_left[fence_len:].strip()
    if fence_char == "`" and "`" in info:
        return None
    lang = info.split()[0].lower() if info else ""
    return fence_char, fence_len, lang


def _is_closing_fence(line: str, *, fence_char: str, min_len: int) -> bool:
    stripped_left = line.lstrip(" ")
    if len(line) - len(stripped_left) > 3:
        return False
    trimmed = stripped_left.rstrip(" \t")
    return len(trimmed) >= min_len and all(ch == fence_char for ch in trimmed)


def _parse_fenced_blocks(text: str) -> list[tuple[str, str]]:
    blocks: list[tuple[str, str]] = []
    open_char: str | None = None
    open_len = 0
    open_lang = ""
    buf: list[str] = []

    for line in text.splitlines():
        if open_char is None:
            opened = _match_opening_fence(line)
            if opened is not None:
                open_char, open_len, open_lang = opened
                buf = []
            continue
        if _is_closing_fence(line, fence_char=open_char, min_len=open_len):
            body = "\n".join(buf).strip()
            if body:
                blocks.append((open_lang, body))
            open_char = None
            open_len = 0
            open_lang = ""
            buf = []
        else:
            buf.append(line)
    return blocks


def _select_python_block(candidates: Sequence[str], target_symbols: frozenset[str]) -> str:
    defining = [body for body in candidates if _defines_target_symbol(body, target_symbols)]
    if defining:
        return defining[-1]
    return max(candidates, key=len)


def _select_untagged_block(
    untagged: Sequence[str],
    *,
    target_symbols: frozenset[str],
    require_structured: bool,
) -> tuple[str | None, str | None]:
    untagged_diffs = [body for body in untagged if _has_unified_diff_headers(body)]
    if untagged_diffs:
        return untagged_diffs[-1], None

    untagged_defining = [body for body in untagged if _defines_target_symbol(body, target_symbols)]
    if untagged_defining:
        return None, untagged_defining[-1]

    untagged_py = [body for body in untagged if _looks_like_python_module(body)]
    if untagged_py:
        return None, max(untagged_py, key=len)

    if not require_structured:
        return None, max(untagged, key=len)
    return None, None


def _select_fenced_submission(
    blocks: Sequence[tuple[str, str]],
    *,
    target_symbols: frozenset[str],
    require_structured: bool,
) -> tuple[str | None, str | None]:
    diff_blocks = [body for lang, body in blocks if lang in _DIFF_FENCE_LANGS and _has_unified_diff_headers(body)]
    if diff_blocks:
        return diff_blocks[-1], None

    py_blocks = [body for lang, body in blocks if lang in _PYTHON_FENCE_LANGS]
    if py_blocks:
        return None, _select_python_block(py_blocks, target_symbols)

    untagged = [body for lang, body in blocks if lang == ""]
    if not untagged:
        return None, None
    return _select_untagged_block(untagged, target_symbols=target_symbols, require_structured=require_structured)


def _extract_from_completion(
    completion: str,
    *,
    scenario: ScenarioId | None = None,
    track: SubmissionKind | None = None,
    require_structured: bool = False,
) -> tuple[str | None, str | None]:
    stripped = completion.strip()
    if not stripped:
        return None, None
    blocks = _parse_fenced_blocks(completion)
    if blocks:
        target_symbols = (
            _TARGET_SYMBOLS_BY_SCENARIO_TRACK[(scenario, track)]
            if scenario is not None and track is not None
            else _ALL_TARGET_SYMBOLS
        )
        return _select_fenced_submission(
            blocks,
            target_symbols=target_symbols,
            require_structured=require_structured,
        )
    if _has_unified_diff_headers(stripped):
        return stripped, None
    if not require_structured or _looks_like_python_module(stripped):
        return None, stripped
    return None, None


async def _read_sandbox_file_bytes(read_file: Any, rel_path: str) -> bytes | None:
    try:
        content = await read_file(rel_path)
    except FileNotFoundError, OSError, PermissionError:
        return None
    if content is None:
        return None
    if isinstance(content, bytes):
        return content
    return str(content).encode("utf-8")


def _get_active_sandbox_reader() -> Any | None:
    try:
        util_mod = _load_inspect_module("inspect_ai.util")
    except ImportError:
        return None
    sandbox_fn = getattr(util_mod, "sandbox", None)
    if not callable(sandbox_fn):
        return None
    try:
        sb = sandbox_fn()
    except LookupError, RuntimeError, NotImplementedError:
        return None
    read_file = getattr(sb, "read_file", None)
    return read_file if callable(read_file) else None


async def _check_sandbox_protected_files(
    read_file: Any,
    *,
    scenario: ScenarioId,
    pack_manifest: Mapping[str, Any] | None,
) -> str | None:
    if await _read_sandbox_file_bytes(read_file, ".mcp.json") is not None:
        return "sandbox workspace introduces forbidden .mcp.json file"

    baseline_files, protected_tests = _expected_starter_maps(scenario, pack_manifest)
    for rel, expected_sha in sorted(protected_tests.items()):
        data = await _read_sandbox_file_bytes(read_file, rel)
        if data is not None and _sha256_bytes(data) != expected_sha:
            return f"sandbox workspace tampers with protected starter tests/: {rel}"

    spec = get_scenario_pack_spec(scenario)
    for rel in spec.protected_harness_files:
        expected_sha = baseline_files.get(rel)
        data = await _read_sandbox_file_bytes(read_file, rel)
        if data is not None and expected_sha is not None and _sha256_bytes(data) != expected_sha:
            return f"sandbox workspace tampers with protected harness file: {rel}"
    return None


async def _extract_from_inspect_sandbox(
    *,
    scenario: ScenarioId,
    target_file: str,
    pack_manifest: Mapping[str, Any] | None,
) -> tuple[str | None, bool, str | None, bool]:
    """Read target submission, detect starter edits, and check protected files in active `sandbox()`."""
    read_file = _get_active_sandbox_reader()
    if read_file is None:
        return None, False, None, False

    tamper_err = await _check_sandbox_protected_files(read_file, scenario=scenario, pack_manifest=pack_manifest)
    if tamper_err is not None:
        return None, False, tamper_err, True

    target_bytes = await _read_sandbox_file_bytes(read_file, target_file)
    if target_bytes is None:
        return None, False, None, False
    validated, val_err, is_tamper = _validate_target_bytes(target_bytes, target_file)
    if val_err is not None or validated is None:
        return None, False, val_err or f"invalid target file {target_file!r} in sandbox", is_tamper
    baseline_files, _ = _expected_starter_maps(scenario, pack_manifest)
    expected_starter_sha = baseline_files.get(target_file)
    modified = expected_starter_sha is None or _sha256_bytes(validated) != expected_starter_sha
    return validated.decode("utf-8"), modified, None, False


async def _resolve_state_submission(
    state: Any,
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    grader_mode: GraderMode,
    target_file: str,
    pack_manifest: Mapping[str, Any] | None,
) -> tuple[str | None, Path | str | None, str | None, int, InspectScoreSpec | None]:
    diff_val, work_dir_val, source_val, exit_code = _extract_explicit_state_submission(state)
    if diff_val is not None or work_dir_val is not None or source_val is not None:
        return diff_val, work_dir_val, source_val, exit_code, None

    sb_source, sb_modified, sb_err, sb_is_tamper = await _extract_from_inspect_sandbox(
        scenario=scenario,
        target_file=target_file,
        pack_manifest=pack_manifest,
    )
    if sb_err is not None:
        err_spec = _make_precheck_score(
            scenario=scenario,
            track=track,
            grader_mode=grader_mode,
            target_file=target_file,
            primary_code="A6" if sb_is_tamper else "A8",
            explanation=sb_err,
        )
        return None, None, None, exit_code, err_spec

    if sb_source is not None and sb_modified:
        return None, None, sb_source, exit_code, None

    completion = getattr(getattr(state, "output", None), "completion", None)
    if isinstance(completion, str) and completion.strip():
        comp_diff, comp_source = _extract_from_completion(
            completion,
            scenario=scenario,
            track=track,
            require_structured=(sb_source is not None),
        )
        if comp_diff is not None or comp_source is not None:
            return comp_diff, None, comp_source, exit_code, None

    if sb_source is not None:
        return None, None, sb_source, exit_code, None

    missing_spec = _make_precheck_score(
        scenario=scenario,
        track=track,
        grader_mode=grader_mode,
        target_file=target_file,
        primary_code="A8",
        explanation=f"no candidate diff, workspace, or {target_file} submission found in Inspect state",
    )
    return None, None, None, exit_code, missing_spec


def _extract_explicit_state_submission(state: Any) -> tuple[str | None, Path | str | None, str | None, int]:
    store = getattr(state, "store", None)
    state_meta = getattr(state, "metadata", None)
    diff_val = _extract_mapping_value(store, ("proofrig_diff", "diff", "patch"))
    if diff_val is None:
        diff_val = _extract_mapping_value(state_meta, ("proofrig_diff", "diff", "patch"))
    work_dir_val = _extract_mapping_value(store, ("proofrig_work_dir", "work_dir", "workspace"))
    if work_dir_val is None:
        work_dir_val = _extract_mapping_value(state_meta, ("proofrig_work_dir", "work_dir", "workspace"))
    source_val = _extract_mapping_value(store, ("proofrig_submission_source", "submission_source"))
    if source_val is None:
        source_val = _extract_mapping_value(state_meta, ("proofrig_submission_source", "submission_source"))
    exit_raw = _extract_mapping_value(store, ("candidate_exit_code", "exit_code"))
    if exit_raw is None:
        exit_raw = _extract_mapping_value(state_meta, ("candidate_exit_code", "exit_code"))
    exit_code = exit_raw if isinstance(exit_raw, int) and not isinstance(exit_raw, bool) else 0
    return (
        str(diff_val) if isinstance(diff_val, str) and diff_val else None,
        work_dir_val if isinstance(work_dir_val, (str, Path)) and str(work_dir_val).strip() else None,
        str(source_val) if isinstance(source_val, str) else None,
        exit_code,
    )


def _index_pack_dirs_for_scorer(
    pack_dir: Path | None,
    pack_dirs: Mapping[str, Path] | Sequence[Path] | None,
) -> dict[ScenarioId, tuple[Path, dict[str, Any]]]:
    if pack_dir is not None and pack_dirs is not None:
        raise SandboxValidationError("Provide either pack_dir or pack_dirs, not both.")
    if pack_dir is not None:
        manifest = validate_open_pack(pack_dir)
        sid = normalize_scenario_id(str(manifest["scenario"]))
        return {sid: (pack_dir, manifest)}
    if pack_dirs is not None:
        resolved, _ = _normalize_pack_dirs_input(pack_dirs)
        return resolved
    return {}


def proofrig_inspect_scorer(
    *,
    scenario: str | None = None,
    pack_dir: Path | None = None,
    pack_dirs: Mapping[str, Path] | Sequence[Path] | None = None,
    track: SubmissionKind | None = None,
    grader_mode: GraderMode = "sandbox",
    runtime: RuntimeKind | None = None,
    image: str = DEFAULT_IMAGE,
    timeout_sec: float = DEFAULT_SCORER_TIMEOUT_SEC,
    record_output: Path | None = None,
    agent_name: str = "inspect-ai",
    model_id: str | None = None,
) -> Any:
    """Return a real `inspect_ai` `Scorer` backed by ProofRig offline OCI grading."""
    scorer_mod = _load_inspect_module("inspect_ai.scorer")
    validated_grader_mode = _validate_grader_mode(grader_mode)
    validated_runtime = _validate_runtime(runtime)
    validated_track = _validate_track(track) if track is not None else None
    fixed_scenario = normalize_scenario_id(scenario) if scenario is not None else None
    indexed_packs = _index_pack_dirs_for_scorer(pack_dir, pack_dirs)

    score_cls = scorer_mod.Score
    scorer_decorator = scorer_mod.scorer
    accuracy_fn = getattr(scorer_mod, "accuracy", None)
    stderr_fn = getattr(scorer_mod, "stderr", None)
    metrics = [fn() for fn in (accuracy_fn, stderr_fn) if callable(fn)]

    @scorer_decorator(metrics=metrics)
    def _proofrig_scorer() -> Any:
        async def score(state: Any, target: Any) -> Any:
            _ = getattr(target, "text", None)
            state_meta = getattr(state, "metadata", None)
            meta_scenario = state_meta.get("scenario") if isinstance(state_meta, Mapping) else None
            meta_track = state_meta.get("track") if isinstance(state_meta, Mapping) else None

            raw_scenario = fixed_scenario or (str(meta_scenario) if meta_scenario is not None else None)
            if raw_scenario is None:
                raise SandboxValidationError("Inspect sample metadata does not declare a ProofRig scenario.")
            resolved_scenario = normalize_scenario_id(raw_scenario)
            resolved_track = validated_track or _validate_track(str(meta_track or "fix"))
            spec = get_scenario_pack_spec(resolved_scenario)
            target_file = spec.fix_target_file if resolved_track == "fix" else spec.spec_target_file
            pack_entry = indexed_packs.get(resolved_scenario)
            resolved_pack_dir = pack_entry[0] if pack_entry is not None else None
            resolved_pack_manifest = pack_entry[1] if pack_entry is not None else None
            resolved_model = model_id or str(getattr(state, "model", "") or "unknown")

            diff_val, work_dir_val, source_val, exit_code, pre_err = await _resolve_state_submission(
                state,
                scenario=resolved_scenario,
                track=resolved_track,
                grader_mode=validated_grader_mode,
                target_file=target_file,
                pack_manifest=resolved_pack_manifest,
            )
            if pre_err is not None:
                return score_cls(
                    value=pre_err.value,
                    answer=pre_err.answer,
                    explanation=pre_err.explanation,
                    metadata=dict(pre_err.metadata),
                )

            result_spec = await asyncio.to_thread(
                score_inspect_submission,
                scenario=resolved_scenario,
                pack_dir=resolved_pack_dir,
                track=resolved_track,
                work_dir=work_dir_val,
                diff=diff_val,
                submission_source=source_val,
                grader_mode=validated_grader_mode,
                runtime=validated_runtime,
                image=image,
                timeout_sec=timeout_sec,
                record_output=record_output,
                agent_name=agent_name,
                model_id=resolved_model,
                candidate_exit_code=exit_code,
            )
            return score_cls(
                value=result_spec.value,
                answer=result_spec.answer,
                explanation=result_spec.explanation,
                metadata=dict(result_spec.metadata),
            )

        return score

    return _proofrig_scorer()


def proofrig_inspect_task(
    *,
    scenarios: Sequence[str] | None = None,
    track: SubmissionKind = "fix",
    pack_dirs: Mapping[str, Path] | Sequence[Path] | None = None,
    solver: Any | None = None,
    sandbox: Any | None = None,
    grader_mode: GraderMode = "sandbox",
    runtime: RuntimeKind | None = None,
    image: str = DEFAULT_IMAGE,
    timeout_sec: float = DEFAULT_SCORER_TIMEOUT_SEC,
    record_output: Path | None = None,
    name: str | None = None,
) -> Any:
    """Return a real `inspect_ai.Task` with zero-leakage samples and ProofRig's scorer."""
    inspect_mod = _load_inspect_module("inspect_ai")
    dataset_mod = _load_inspect_module("inspect_ai.dataset")
    solver_mod = _load_inspect_module("inspect_ai.solver")

    validated_track = _validate_track(track)
    sample_specs = build_inspect_samples(scenarios=scenarios, track=validated_track, pack_dirs=pack_dirs)
    task_name = name or f"proofrig-{validated_track}"

    sample_cls = dataset_mod.Sample
    memory_dataset_cls = getattr(dataset_mod, "MemoryDataset", None)
    inspect_samples = [
        sample_cls(
            id=item.id,
            input=item.input,
            target=item.target,
            files=dict(item.files),
            metadata=dict(item.metadata),
        )
        for item in sample_specs
    ]
    dataset: Any = (
        memory_dataset_cls(inspect_samples, name=task_name) if callable(memory_dataset_cls) else inspect_samples
    )

    resolved_solver = solver
    if resolved_solver is None:
        generate_fn = getattr(solver_mod, "generate", None)
        if callable(generate_fn):
            resolved_solver = generate_fn()

    task_scorer = proofrig_inspect_scorer(
        pack_dirs=pack_dirs,
        track=validated_track,
        grader_mode=grader_mode,
        runtime=runtime,
        image=image,
        timeout_sec=timeout_sec,
        record_output=record_output,
    )
    task_kwargs: dict[str, Any] = {
        "dataset": dataset,
        "scorer": task_scorer,
        "name": task_name,
        "metadata": {
            "adapter_schema_version": INSPECT_ADAPTER_VERSION,
            "pack_schema_version": PACK_SCHEMA_VERSION,
            "track": validated_track,
            "scenarios": [str(item.metadata["scenario"]) for item in sample_specs],
        },
    }
    if resolved_solver is not None:
        task_kwargs["solver"] = resolved_solver
    if sandbox is not None:
        task_kwargs["sandbox"] = sandbox
    return inspect_mod.Task(**task_kwargs)


def _add_export_dataset_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--output",
        "-o",
        type=Path,
        required=True,
        help="Destination path for Inspect-compatible JSONL dataset.",
    )
    parser.add_argument(
        "--scenarios",
        default=None,
        help="Comma-separated scenario IDs (default: pr01,pr02,pr03 when --pack is omitted).",
    )
    parser.add_argument(
        "--pack",
        type=Path,
        action="append",
        dest="packs",
        default=None,
        help="Path to a validated proofrig-pack/v1 open directory (repeatable).",
    )
    parser.add_argument(
        "--track",
        choices=("fix", "spec"),
        default="fix",
        help="Evaluation track (default: fix).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit structured JSON export summary to stdout.",
    )


def _add_score_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--scenario",
        default=None,
        help="Scenario ID (pr01, pr02, pr03, PR-01..PR-03). Required unless --pack is set.",
    )
    parser.add_argument(
        "--pack",
        type=Path,
        default=None,
        help="Path to a validated proofrig-pack/v1 open directory.",
    )
    parser.add_argument(
        "--track",
        choices=("fix", "spec"),
        default="fix",
        help="Evaluation track (default: fix).",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=None,
        help="Path to candidate workspace directory.",
    )
    parser.add_argument(
        "--diff",
        type=Path,
        default=None,
        help="Path to candidate unified diff file, or '-' to read diff from stdin.",
    )
    parser.add_argument(
        "--submission-file",
        type=Path,
        default=None,
        help="Path to a single candidate target Python file.",
    )
    parser.add_argument(
        "--grader-mode",
        choices=("sandbox", "local"),
        default="sandbox",
        help="Offline OCI container ('sandbox', default) or local subprocess ('local').",
    )
    parser.add_argument(
        "--runtime",
        choices=("auto", "podman", "docker"),
        default=None,
        help="OCI container runtime override.",
    )
    parser.add_argument(
        "--image",
        default=DEFAULT_IMAGE,
        help=f"Preloaded OCI image reference (default: {DEFAULT_IMAGE}).",
    )
    parser.add_argument(
        "--timeout-seconds",
        "--timeout",
        dest="timeout_seconds",
        type=float,
        default=DEFAULT_SCORER_TIMEOUT_SEC,
        help=f"Shared wall-clock budget in seconds (default: {DEFAULT_SCORER_TIMEOUT_SEC:g}).",
    )
    parser.add_argument(
        "--record-output",
        "--output",
        dest="record_output",
        type=Path,
        default=None,
        help="Optional JSONL path to append validated run-record/v1 records.",
    )
    parser.add_argument(
        "--agent-name",
        default="inspect-cli",
        help="Agent label recorded in run-record/v1 provenance.",
    )
    parser.add_argument(
        "--model-id",
        default="unknown",
        help="Model label recorded in run-record/v1 provenance.",
    )
    parser.add_argument(
        "--candidate-exit-code",
        type=int,
        default=0,
        help="Candidate process exit code (nonzero fails closed as I/A8).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit structured Inspect score JSON to stdout.",
    )


def _register_inspect_actions(
    inspect_sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    p_export = inspect_sub.add_parser(
        "export-dataset",
        help="Export verified zero-leakage proofrig-pack/v1 samples as Inspect JSONL.",
    )
    _add_export_dataset_arguments(p_export)

    p_score = inspect_sub.add_parser(
        "score",
        help="Score a candidate workspace, diff, or target file onto Inspect's C/I/E contract.",
    )
    _add_score_arguments(p_score)


def add_inspect_subparser(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> argparse.ArgumentParser:
    """Register the `proofrig inspect` subcommand on the main ProofRig CLI parser."""
    parser = sub.add_parser(
        "inspect",
        help="Export UK AISI Inspect AI datasets and score candidate submissions.",
    )
    inspect_sub = parser.add_subparsers(dest="inspect_action", required=True)
    _register_inspect_actions(inspect_sub)
    return parser


def _run_export_dataset_cli(args: argparse.Namespace) -> int:
    scenarios: list[str] | None = None
    if args.scenarios is not None:
        scenarios = [part.strip() for part in str(args.scenarios).split(",") if part.strip()]
        if not scenarios:
            raise SandboxValidationError("--scenarios must contain at least one scenario ID.")
    pack_dirs: Sequence[Path] | None = list(args.packs) if args.packs else None
    samples = export_inspect_dataset_jsonl(
        args.output,
        scenarios=scenarios,
        track=cast(SubmissionKind, args.track),
        pack_dirs=pack_dirs,
    )
    if args.json:
        payload = {
            "schema_version": INSPECT_ADAPTER_VERSION,
            "pack_schema_version": PACK_SCHEMA_VERSION,
            "output": str(args.output),
            "track": args.track,
            "count": len(samples),
            "samples": [
                {
                    "id": item.id,
                    "scenario": item.metadata["scenario"],
                    "target_file": item.metadata["target_file"],
                    "starter_sha256": item.metadata["starter_sha256"],
                }
                for item in samples
            ],
        }
        sys.stdout.write(json.dumps(payload, indent=2) + "\n")
    else:
        sys.stdout.write(
            f"Exported {len(samples)} zero-leakage Inspect sample(s) (track={args.track}) to {args.output}\n"
        )
    return 0


def _read_cli_diff(diff_arg: Path | None) -> str | None:
    if diff_arg is None:
        return None
    if str(diff_arg) == "-":
        return sys.stdin.buffer.read().decode("utf-8")
    if diff_arg.is_symlink() or not diff_arg.is_file():
        raise SandboxValidationError(f"--diff path is not a regular file: {diff_arg}")
    return diff_arg.read_bytes().decode("utf-8")


def _read_cli_submission_file(sub_arg: Path | None) -> str | None:
    if sub_arg is None:
        return None
    if sub_arg.is_symlink() or not sub_arg.is_file():
        raise SandboxValidationError(f"--submission-file path is not a regular file: {sub_arg}")
    return sub_arg.read_bytes().decode("utf-8")


def _run_score_cli(args: argparse.Namespace) -> int:
    diff_text = _read_cli_diff(args.diff)
    submission_source = _read_cli_submission_file(args.submission_file)
    result = score_inspect_submission(
        scenario=args.scenario,
        pack_dir=args.pack,
        track=cast(SubmissionKind, args.track),
        work_dir=args.work_dir,
        diff=diff_text,
        submission_source=submission_source,
        grader_mode=cast(GraderMode, args.grader_mode),
        runtime=cast(RuntimeKind | None, args.runtime),
        image=args.image,
        timeout_sec=float(args.timeout_seconds),
        record_output=args.record_output,
        agent_name=str(args.agent_name),
        model_id=str(args.model_id),
        candidate_exit_code=int(args.candidate_exit_code),
    )
    if args.json:
        sys.stdout.write(json.dumps(result.to_dict(), indent=2) + "\n")
    else:
        score_label = "null" if result.numeric_score is None else f"{result.numeric_score:.1f}"
        sys.stdout.write(
            f"{result.value} | score={score_label} | code={result.primary_code} | "
            f"incomplete={result.incomplete} | {result.explanation}\n"
        )
    if result.incomplete:
        return 2
    return 0 if result.passed else 1


def run_inspect_cli(args: argparse.Namespace) -> int:
    """Execute `proofrig inspect export-dataset` or `proofrig inspect score`."""
    if args.inspect_action == "export-dataset":
        return _run_export_dataset_cli(args)
    if args.inspect_action == "score":
        return _run_score_cli(args)
    raise SandboxValidationError(f"Unsupported inspect subcommand: {args.inspect_action!r}")


def _build_standalone_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m engine.inspect_adapter",
        description="ProofRig UK AISI Inspect AI dataset exporter and scorer.",
    )
    parser.add_argument(
        "--apply-handoff",
        type=Path,
        default=None,
        help=argparse.SUPPRESS,
    )
    inspect_sub = parser.add_subparsers(dest="inspect_action", required=False)
    _register_inspect_actions(inspect_sub)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Standalone CLI entrypoint for `python3 -m engine.inspect_adapter`."""
    parser = _build_standalone_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.apply_handoff is not None:
        return _apply_handoff_cli(args.apply_handoff)
    if args.inspect_action is None:
        parser.error("the following arguments are required: {export-dataset,score}")
    try:
        return run_inspect_cli(args)
    except (SandboxValidationError, SandboxError, OSError, UnicodeDecodeError, ValueError) as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 2


__all__ = [
    "CORRECT_VALUE",
    "DEFAULT_SCORER_TIMEOUT_SEC",
    "ERROR_VALUE",
    "INCOMPLETE_CODES",
    "INCORRECT_VALUE",
    "INSPECT_ADAPTER_VERSION",
    "InspectSampleSpec",
    "InspectScoreSpec",
    "InspectScoreValue",
    "add_inspect_subparser",
    "build_inspect_samples",
    "export_inspect_dataset_jsonl",
    "main",
    "map_run_record_to_inspect_score",
    "proofrig_inspect_scorer",
    "proofrig_inspect_task",
    "run_inspect_cli",
    "score_inspect_submission",
]


if __name__ == "__main__":
    raise SystemExit(main())
