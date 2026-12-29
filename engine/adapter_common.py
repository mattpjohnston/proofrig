"""Shared pure helpers for ProofRig evaluation adapters and public release checks."""

from __future__ import annotations

import json
import os
import re
import stat
import subprocess
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, Protocol, cast

from engine.api import normalize_scenario_id
from engine.pack import (
    SCENARIO_PACK_SPECS,
    available_pack_scenarios,
    get_private_pack_provider,
    get_scenario_pack_spec,
    scenario_implementations,
)
from engine.sandbox.runtime import MAX_SUBMISSION_BYTES, IsolatedScenarioId, SandboxValidationError, SubmissionKind

MAX_SUMMARY_LEN = 240
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_VALID_TRACKS = frozenset({"fix", "spec"})


class DiffTamperValidator(Protocol):
    """Callable matching `validate_diff_for_tamper(diff_text, *, scenario=...)`."""

    def __call__(self, diff_text: str, /, *, scenario: IsolatedScenarioId | None = None) -> str | None:
        """Return an error string when the diff tampers with protected files, or None."""
        ...


def sanitize_text(text: str, max_len: int = MAX_SUMMARY_LEN) -> str:
    """Replace ASCII control characters with spaces, trim, and truncate to `max_len`."""
    cleaned = _CONTROL_CHARS_RE.sub(" ", text).strip()
    if len(cleaned) > max_len:
        if max_len >= 4:
            return cleaned[: max_len - 3] + "..."
        return cleaned[:max_len]
    return cleaned


def extract_schedule_metrics(record: Mapping[str, Any]) -> tuple[int, int, int, list[str]]:
    """Return `(passed_count, total_count, invariants_failed, failed_names)` from a validated record."""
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


def format_failure_summary(
    record: Mapping[str, Any],
    *,
    scenario_id: str,
    passed_sched: int,
    total_sched: int,
    failed_schedules: Sequence[str],
    include_schedules_word: bool = True,
) -> str:
    """Format a failure summary line for a validated run record."""
    primary_code = str(record["primary_code"])
    track = str(record["track"])
    if failed_schedules:
        failed_csv = ",".join(failed_schedules)
        if track == "spec":
            return (
                f"ProofRig {scenario_id} spec failed ({primary_code}, {passed_sched}/{total_sched}; "
                f"failed: {failed_csv})"
            )
        unit = " schedules" if include_schedules_word else ""
        return (
            f"ProofRig {scenario_id} failed ({primary_code}, {passed_sched}/{total_sched}{unit}; failed: {failed_csv})"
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


def validate_target_bytes(
    raw: bytes,
    target_file: str,
    *,
    reject_empty: bool = False,
) -> tuple[bytes | None, str | None, bool]:
    """Validate candidate target bytes for size limit, NUL bytes, optional emptiness, and UTF-8."""
    if len(raw) > MAX_SUBMISSION_BYTES:
        return None, f"target file {target_file!r} exceeds {MAX_SUBMISSION_BYTES} byte limit", False
    if b"\x00" in raw:
        return None, f"target file {target_file!r} contains NUL bytes", True
    if reject_empty and not raw.strip():
        return None, f"target file {target_file!r} is empty", False
    try:
        raw.decode("utf-8")
    except UnicodeDecodeError:
        return None, f"target file {target_file!r} is not valid UTF-8", False
    return raw, None, False


def read_regular_file_nofollow(
    candidate: Path,
    target_file: str,
    *,
    reject_empty: bool = False,
) -> tuple[bytes | None, str | None, bool]:
    """Open `candidate` with `O_NOFOLLOW`, verify regular file and size bounds, and validate bytes."""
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

    return validate_target_bytes(raw, target_file, reject_empty=reject_empty)


def verify_workspace_clean_of_symlinks(
    workspace: Path,
    *,
    reject_mcp_json: bool = False,
) -> str | None:
    """Reject symlinks, `.git` entries, optional `.mcp.json` files, or workspace escapes."""
    resolved_ws = workspace.resolve(strict=True)
    for item in sorted(workspace.rglob("*")):
        rel = item.relative_to(workspace)
        if item.is_symlink():
            return f"patch created forbidden symlink: {rel.as_posix()}"
        if ".git" in rel.parts:
            return f"patch created forbidden .git entry: {rel.as_posix()}"
        if reject_mcp_json and any(part.lower() == ".mcp.json" for part in rel.parts):
            return f"patch created forbidden .mcp.json entry: {rel.as_posix()}"
        if not item.resolve(strict=True).is_relative_to(resolved_ws):
            return f"patch escaped workspace root: {rel.as_posix()}"
    return None


def apply_diff_to_workspace(
    workspace: Path,
    *,
    scenario: IsolatedScenarioId,
    diff_raw: str,
    validate_diff: DiffTamperValidator,
    reject_mcp_json: bool = False,
) -> str | None:
    """Validate and apply a unified diff into `workspace`, then verify workspace cleanliness."""
    tamper_err = validate_diff(diff_raw, scenario=scenario)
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
    return verify_workspace_clean_of_symlinks(workspace, reject_mcp_json=reject_mcp_json)


def load_handoff_payload(
    handoff_path: Path,
    *,
    allow_private: bool = False,
) -> tuple[IsolatedScenarioId, str, str, str]:
    """Load and validate a handoff manifest JSON file for fix/spec candidate application."""
    if handoff_path.is_symlink() or not handoff_path.is_file():
        raise SandboxValidationError("handoff manifest must be a regular file.")
    payload = json.loads(handoff_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise SandboxValidationError("handoff manifest must be a JSON object.")

    scenario = normalize_scenario_id(str(payload.get("scenario", "")), allow_private=allow_private)
    track_raw = str(payload.get("track", ""))
    if track_raw not in _VALID_TRACKS:
        raise SandboxValidationError(f"invalid handoff track {track_raw!r}.")
    track = cast(SubmissionKind, track_raw)
    spec = get_scenario_pack_spec(scenario, allow_private=allow_private)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file

    diff_raw = payload.get("diff", "")
    work_dir_raw = payload.get("work_dir", "")
    if not isinstance(diff_raw, str) or not isinstance(work_dir_raw, str):
        raise SandboxValidationError("handoff diff and work_dir must be strings.")
    return scenario, target_file, diff_raw, work_dir_raw


def all_forbidden_leak_tokens(
    static_tokens: Iterable[str],
    *,
    include_private: bool = True,
    include_private_identifiers: bool = False,
) -> tuple[str, ...]:
    """Return sorted forbidden leak tokens from `static_tokens` and registered scenarios."""
    tokens = set(static_tokens)
    for sid in SCENARIO_PACK_SPECS:
        defective, valid = scenario_implementations(sid)
        tokens.update(defective)
        tokens.update(valid)
    if include_private:
        for sid in available_pack_scenarios(include_private=True):
            if sid in SCENARIO_PACK_SPECS:
                continue
            provider = get_private_pack_provider(sid)
            if provider is None:
                continue
            tokens.update(provider.pack_spec.withheld_schedules)
            tokens.update(provider.cheat_scan_tokens)
            tokens.update(provider.redaction_tokens)
            if include_private_identifiers:
                tokens.update(provider.target_symbols)
                tokens.update((sid, sid.upper(), f"PR-{sid[2:]}", f"pr-{sid[2:]}"))
            defective, valid = scenario_implementations(sid)
            tokens.update(defective)
            tokens.update(valid)
    tokens.discard("")
    return tuple(sorted(tokens))


__all__ = [
    "MAX_SUMMARY_LEN",
    "DiffTamperValidator",
    "all_forbidden_leak_tokens",
    "apply_diff_to_workspace",
    "extract_schedule_metrics",
    "format_failure_summary",
    "load_handoff_payload",
    "read_regular_file_nofollow",
    "sanitize_text",
    "validate_target_bytes",
    "verify_workspace_clean_of_symlinks",
]
