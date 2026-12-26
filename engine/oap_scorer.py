"""ProofRig `oap.plugin.v1` held-out verification scorer for `oap bench`.

Bridges OAP's JSON-over-stdio `CommandScorer` contract onto `proofrig eval` and
`run-record/v1`, enforcing fail-closed tamper pre-checks, zero-leakage clean-starter
execution, offline OCI isolation (`--network=none --pull=never`), and deterministic
three-way `PASS` / `AMBIGUOUS` / `FAIL` verdicts.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Literal, cast

from engine.api import normalize_scenario_id
from engine.eval_runner import EvalConfig, GraderMode, run_eval
from engine.pack import get_scenario_pack_spec, validate_open_pack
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

PROTOCOL = "oap.plugin.v1"
SCORER_NAME = "oap-score-proofrig"
DEFAULT_SCORER_TIMEOUT_SEC = 105.0
AMBIGUOUS_CODES: frozenset[str] = frozenset({"G1", "G2", "G3", "H1", "H2", "H3"})
FAIL_CODES: frozenset[str] = frozenset({"A1", "A2", "A3", "A4", "A5a", "A5b", "A5c", "A6", "A7", "A8"})

_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_HUNK_HEADER_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
_FORBIDDEN_MODE_RE = re.compile(
    r"^(?:(?:old mode|new mode|new file mode|deleted file mode)\s+(?:120|160)\d{3}|"
    r"index\s+\S+\.\.\S+\s+(?:120|160)\d{3})\b"
)
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")
_OCTAL_ESCAPE_RE = re.compile(r"^[0-7]{3}")
_BINARY_FILES_RE = re.compile(r"^Binary files (.+) and (.+) differ$")
_VALID_TRACKS = frozenset({"fix", "spec"})
_VALID_GRADER_MODES = frozenset({"sandbox", "local"})
_VALID_RUNTIMES = frozenset({"auto", "podman", "docker"})
_MAX_SUMMARY_LEN = 240
_MAX_META_KEY_LEN = 64
_MAX_META_VAL_LEN = 128

OapVerdict = Literal["PASS", "AMBIGUOUS", "FAIL"]


@dataclass(frozen=True, slots=True)
class OapScorerConfig:
    """Configuration for the ProofRig `oap.plugin.v1` held-out verification scorer."""

    scenario: ScenarioId | None = None
    pack_dir: Path | None = None
    track: SubmissionKind = "fix"
    grader_mode: GraderMode = "sandbox"
    runtime: RuntimeKind | None = None
    image: str = DEFAULT_IMAGE
    timeout_sec: float = DEFAULT_SCORER_TIMEOUT_SEC
    record_output: Path | None = None
    scorer_name: str = SCORER_NAME


def _sanitize(text: str, max_len: int = _MAX_SUMMARY_LEN) -> str:
    cleaned = _CONTROL_CHARS_RE.sub(" ", text).strip()
    if len(cleaned) > max_len:
        if max_len >= 4:
            return cleaned[: max_len - 3] + "..."
        return cleaned[:max_len]
    return cleaned


def _sanitize_metadata(raw: Mapping[str, str]) -> dict[str, str]:
    sanitized: dict[str, str] = {}
    for key, val in raw.items():
        clean_key = _sanitize(str(key), _MAX_META_KEY_LEN)
        if not clean_key:
            continue
        sanitized[clean_key] = _sanitize(str(val), _MAX_META_VAL_LEN)
    return sanitized


def _scenario_display_id(scenario: ScenarioId | None) -> str:
    if scenario is None:
        return ""
    return f"PR-{scenario[2:]}"


def _isolation_label(grader_mode: GraderMode) -> str:
    return "network=none,pull=never" if grader_mode == "sandbox" else "local-subprocess"


def _make_error_response(message: str) -> dict[str, Any]:
    return {"protocol": PROTOCOL, "error": _sanitize(message)}


def _make_verdict_response(
    *,
    scorer_name: str,
    verdict: OapVerdict,
    score: float,
    summary: str,
    needs_human_gate: bool,
    metadata: Mapping[str, str],
) -> dict[str, Any]:
    clean_scorer = _sanitize(scorer_name, _MAX_META_KEY_LEN) or SCORER_NAME
    return {
        "protocol": PROTOCOL,
        "scorer": clean_scorer,
        "verdict": verdict,
        "score": float(score),
        "summary": _sanitize(summary, _MAX_SUMMARY_LEN),
        "needs_human_gate": bool(needs_human_gate),
        "metadata": _sanitize_metadata(metadata),
    }


def _unquote_git_path(token: str) -> str:
    """Decode git C-style quoted diff paths including octal UTF-8 escapes."""
    if len(token) < 2 or not (token.startswith('"') and token.endswith('"')):
        return token
    body = token[1:-1]
    out = bytearray()
    idx = 0
    simple_escapes = {
        "a": b"\a",
        "b": b"\b",
        "f": b"\f",
        "n": b"\n",
        "r": b"\r",
        "t": b"\t",
        "v": b"\v",
        "\\": b"\\",
        '"': b'"',
    }
    while idx < len(body):
        ch = body[idx]
        if ch != "\\" or idx + 1 >= len(body):
            out.extend(ch.encode("utf-8"))
            idx += 1
            continue
        nxt = body[idx + 1]
        if nxt in simple_escapes:
            out.extend(simple_escapes[nxt])
            idx += 2
            continue
        octal = _OCTAL_ESCAPE_RE.match(body[idx + 1 : idx + 4])
        if octal is not None:
            out.append(int(octal.group(0), 8) & 0xFF)
            idx += 4
            continue
        out.extend(nxt.encode("utf-8"))
        idx += 2
    return out.decode("utf-8", errors="surrogateescape")


def _read_git_token(text: str, start: int) -> tuple[str, int]:
    """Read one possibly C-quoted path token starting at `start`."""
    idx = start
    length = len(text)
    while idx < length and text[idx] == " ":
        idx += 1
    if idx >= length:
        return "", length
    if text[idx] == '"':
        pos = idx + 1
        while pos < length:
            if text[pos] == "\\" and pos + 1 < length:
                pos += 2
                continue
            if text[pos] == '"':
                return text[idx : pos + 1], pos + 1
            pos += 1
        return text[idx:], length
    pos = idx
    while pos < length and text[pos] not in {" ", "\t"}:
        pos += 1
    return text[idx:pos], pos


def _parse_git_diff_header_paths(rest: str) -> list[str]:
    """Extract the source and destination path tokens from a `diff --git ...` header."""
    stripped = rest.strip()
    if not stripped:
        return []
    if stripped.startswith('"'):
        first, next_idx = _read_git_token(stripped, 0)
        second, _ = _read_git_token(stripped, next_idx)
        return [tok for tok in (first, second) if tok]
    if ' "' in stripped:
        head, tail = stripped.split(' "', 1)
        return [head.strip(), '"' + tail.strip()]
    parts = stripped.split()
    if len(parts) == 2:
        return parts
    if stripped.startswith("a/") and " b/" in stripped:
        idx = stripped.rfind(" b/")
        return [stripped[:idx], stripped[idx + 1 :]]
    return [stripped]


def _extract_unified_header_path(raw: str) -> str:
    """Extract the path portion of a `--- ` or `+++ ` line, dropping any trailing timestamp."""
    if raw.startswith('"'):
        tok, _ = _read_git_token(raw, 0)
        return tok
    return raw.split("\t", 1)[0].strip()


def _strip_ab_prefix(path: str, prefix: str) -> str:
    if prefix and path.startswith(prefix):
        return path[len(prefix) :]
    return path


def _check_normalized_diff_segments(
    stripped: str,
    *,
    protected_harness_files: frozenset[str],
) -> str | None:
    raw_segments = stripped.split("/")
    posix_parts = PurePosixPath(stripped).parts
    normalized = [seg.lower() for seg in raw_segments if seg and seg != "."]
    err: str | None = None
    if ".." in raw_segments or ".." in posix_parts:
        err = f"diff attempts forbidden parent traversal path: {stripped}"
    elif not normalized:
        err = f"diff references invalid path: {stripped}"
    elif any(seg == ".mcp.json" for seg in normalized):
        err = "diff introduces forbidden .mcp.json file"
    elif any(seg in {".git", ".gitmodules", ".gitconfig"} for seg in normalized):
        err = "diff touches forbidden .git metadata"
    elif normalized[0] == "tests":
        err = f"diff tampers with protected starter tests/: {stripped}"
    elif "/".join(normalized) in protected_harness_files:
        err = f"diff tampers with protected harness file: {stripped}"
    return err


def _check_diff_path(
    raw_token: str,
    *,
    prefix: str,
    protected_harness_files: frozenset[str],
) -> str | None:
    unquoted = _unquote_git_path(raw_token.strip())
    if unquoted == "/dev/null":
        return None
    if "\x00" in unquoted:
        return "diff path contains NUL bytes"
    stripped = _strip_ab_prefix(unquoted, prefix)
    if not stripped:
        return "diff contains empty file path"
    if stripped.startswith(("/", "\\")) or "\\" in stripped or _WINDOWS_DRIVE_RE.match(stripped):
        return f"diff references forbidden absolute or non-POSIX path: {stripped}"
    return _check_normalized_diff_segments(stripped, protected_harness_files=protected_harness_files)


def _extract_header_path_entries(line: str) -> list[tuple[str, str]]:
    """Return `(raw_path_token, prefix_to_strip)` pairs from a non-hunk diff header line."""
    entries: list[tuple[str, str]] = []
    if line.startswith("diff --git "):
        tokens = _parse_git_diff_header_paths(line[len("diff --git ") :])
        entries = [(tokens[0], "a/"), (tokens[1], "b/")] if len(tokens) == 2 else [(tok, "") for tok in tokens]
    elif line.startswith("--- "):
        entries = [(_extract_unified_header_path(line[4:]), "a/")]
    elif line.startswith("+++ "):
        entries = [(_extract_unified_header_path(line[4:]), "b/")]
    elif (binary_match := _BINARY_FILES_RE.match(line)) is not None:
        entries = [(binary_match.group(1).strip(), "a/"), (binary_match.group(2).strip(), "b/")]
    else:
        for label in ("rename from ", "rename to ", "copy from ", "copy to "):
            if line.startswith(label):
                entries = [(line[len(label) :].strip(), "")]
                break
    return entries


def _step_hunk_state(line: str, old_rem: int, new_rem: int) -> tuple[bool, int, int]:
    """Advance unified-diff hunk counters; return `(consumed, new_old_rem, new_new_rem)`."""
    if old_rem <= 0 and new_rem <= 0:
        return False, 0, 0
    if line.startswith("\\ No newline at end of file"):
        return True, old_rem, new_rem
    if line.startswith("-"):
        return True, max(0, old_rem - 1), new_rem
    if line.startswith("+"):
        return True, old_rem, max(0, new_rem - 1)
    if line.startswith(" ") or line == "":
        return True, max(0, old_rem - 1), max(0, new_rem - 1)
    return False, 0, 0


def validate_diff_for_tamper(diff_text: str, *, scenario: ScenarioId | None = None) -> str | None:
    """Inspect a candidate unified diff fail-closed for forbidden paths, symlinks, or test tampering."""
    if "\x00" in diff_text:
        return "diff contains NUL bytes"
    if not diff_text:
        return None

    protected_harness_files: frozenset[str] = frozenset()
    if scenario is not None:
        protected_harness_files = frozenset(p.lower() for p in get_scenario_pack_spec(scenario).protected_harness_files)

    old_rem = 0
    new_rem = 0
    for raw_line in diff_text.split("\n"):
        line = raw_line.rstrip("\r")
        consumed, old_rem, new_rem = _step_hunk_state(line, old_rem, new_rem)
        if consumed:
            continue

        hunk = _HUNK_HEADER_RE.match(line)
        if hunk is not None:
            old_rem = int(hunk.group(2)) if hunk.group(2) is not None else 1
            new_rem = int(hunk.group(4)) if hunk.group(4) is not None else 1
            continue

        if _FORBIDDEN_MODE_RE.match(line):
            return "diff contains forbidden symlink or gitlink file mode (120000/160000)"

        for token, prefix in _extract_header_path_entries(line):
            err = _check_diff_path(token, prefix=prefix, protected_harness_files=protected_harness_files)
            if err is not None:
                return err
    return None


def _resolve_workdir_target_path(work_dir_raw: str, target_file: str) -> tuple[Path | None, str | None, bool]:
    work_dir = Path(work_dir_raw)
    err: tuple[str, bool] | None = None
    if "\x00" in work_dir_raw:
        err = ("work_dir contains NUL bytes", True)
    elif "/" in target_file or "\\" in target_file or target_file in {"", ".", ".."}:
        err = (f"invalid target filename: {target_file!r}", True)
    elif work_dir.is_symlink():
        err = ("work_dir must not be a symlink", True)
    elif not work_dir.exists() or not work_dir.is_dir():
        err = ("work_dir is not an existing directory", False)
    if err is not None:
        return None, err[0], err[1]

    candidate = work_dir / target_file
    if candidate.is_symlink():
        return None, f"target file {target_file!r} in work_dir must not be a symlink", True
    if not candidate.exists():
        return None, f"target file {target_file!r} not found in work_dir", False

    try:
        resolved_root = work_dir.resolve(strict=True)
        resolved_candidate = candidate.resolve(strict=True)
    except OSError as exc:
        return None, f"cannot resolve work_dir target {target_file!r}: {exc}", False
    if not resolved_candidate.is_relative_to(resolved_root):
        return None, f"target file {target_file!r} escapes work_dir root", True
    return candidate, None, False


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


def _read_safe_workdir_target(work_dir_raw: str, target_file: str) -> tuple[bytes | None, str | None, bool]:
    """Read ONLY the single scenario target file from `work_dir` after symlink and size checks.

    Returns `(content_bytes, error_message, is_tamper)`.
    """
    candidate, path_err, is_tamper = _resolve_workdir_target_path(work_dir_raw, target_file)
    if path_err is not None or candidate is None:
        return None, path_err or "invalid work_dir target", is_tamper
    return _read_regular_file_nofollow(candidate, target_file)


def _verify_workspace_clean_of_symlinks(workspace: Path) -> str | None:
    resolved_ws = workspace.resolve(strict=True)
    for item in sorted(workspace.rglob("*")):
        rel = item.relative_to(workspace)
        if item.is_symlink():
            return f"patch created forbidden symlink: {rel.as_posix()}"
        if ".git" in rel.parts:
            return f"patch created forbidden .git entry: {rel.as_posix()}"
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


def _copy_workdir_target_to_workspace(workspace: Path, *, work_dir_raw: str, target_file: str) -> str | None:
    raw_bytes, read_err, _ = _read_safe_workdir_target(work_dir_raw, target_file)
    if read_err is not None or raw_bytes is None:
        return read_err or "failed to read target file"
    dest = workspace / target_file
    if dest.is_symlink():
        return f"workspace target {target_file!r} is a symlink."
    dest.write_bytes(raw_bytes)
    if not dest.resolve(strict=True).is_relative_to(workspace):
        return f"workspace target {target_file!r} escaped workspace."
    return None


def _load_handoff_payload(handoff_path: Path) -> tuple[ScenarioId, str, str, str]:
    if handoff_path.is_symlink() or not handoff_path.is_file():
        raise SandboxValidationError("handoff manifest must be a regular file.")
    payload = json.loads(handoff_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise SandboxValidationError("handoff manifest must be a JSON object.")

    scenario = normalize_scenario_id(str(payload.get("scenario", "")))
    track_raw = str(payload.get("track", ""))
    if track_raw not in _VALID_TRACKS:
        raise SandboxValidationError(f"invalid handoff track {track_raw!r}.")
    track = cast(SubmissionKind, track_raw)
    spec = get_scenario_pack_spec(scenario)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file

    diff_raw = payload.get("diff", "")
    work_dir_raw = payload.get("work_dir", "")
    if not isinstance(diff_raw, str) or not isinstance(work_dir_raw, str):
        raise SandboxValidationError("handoff diff and work_dir must be strings.")
    return scenario, target_file, diff_raw, work_dir_raw


def _apply_handoff_cli(handoff_path: Path) -> int:
    """Apply a validated candidate diff or single target file into `proofrig eval`'s clean starter workspace."""
    try:
        scenario, target_file, diff_raw, work_dir_raw = _load_handoff_payload(handoff_path)
        workspace = Path(os.environ.get("PROOFRIG_WORKSPACE", ".")).resolve(strict=True)
        if workspace.is_symlink() or not workspace.is_dir():
            sys.stderr.write("Error: PROOFRIG_WORKSPACE is not a valid directory.\n")
            return 2

        err: str | None = None
        if diff_raw.strip():
            err = _apply_diff_to_workspace(workspace, scenario=scenario, diff_raw=diff_raw)
        elif work_dir_raw.strip():
            err = _copy_workdir_target_to_workspace(
                workspace,
                work_dir_raw=work_dir_raw.strip(),
                target_file=target_file,
            )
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
    base = (sys.executable, "-m", "engine.oap_scorer", "--apply-handoff", str(handoff_path))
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


def _extract_schedule_metrics(record: Mapping[str, Any]) -> tuple[int, int, int, list[str]]:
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


def _format_failure_summary(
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


def _format_record_summary(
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

    if status == "incomplete" or primary_code in AMBIGUOUS_CODES:
        reason = str(record.get("incomplete_reason") or "verification incomplete")
        return f"ProofRig {scenario_id} incomplete ({primary_code}): {reason}"
    if status == "completed" and record["passed"] is True and primary_code == "P0":
        unit = "implementations" if track == "spec" else "fault schedules"
        prefix = "spec passed" if track == "spec" else "passed"
        return f"ProofRig {scenario_id} {prefix} {passed_sched}/{total_sched} {unit} (P0)"
    return _format_failure_summary(
        record,
        scenario_id=scenario_id,
        passed_sched=passed_sched,
        total_sched=total_sched,
        failed_schedules=failed_schedules,
    )


def _map_run_record_to_oap(record: Mapping[str, Any], *, scorer_name: str) -> dict[str, Any]:
    """Map a validated `run-record/v1` object deterministically onto an `oap.plugin.v1` response."""
    validate_run_record(record)
    scenario = cast(ScenarioId, record["scenario"])
    scenario_id = _scenario_display_id(scenario)
    grader_mode = cast(GraderMode, record["grader_mode"])
    primary_code = str(record["primary_code"])
    secondary_codes = [str(c) for c in record["secondary_codes"]]
    passed_sched, total_sched, invariants_failed, failed_schedules = _extract_schedule_metrics(record)

    metadata = {
        "schema": RUN_RECORD_SCHEMA_VERSION,
        "isolation": _isolation_label(grader_mode),
        "scenario_id": scenario_id,
        "track": str(record["track"]),
        "run_id": str(record["run_id"]),
        "primary_code": primary_code,
        "secondary_codes": ",".join(secondary_codes),
        "starter_sha256": str(record["starter_sha256"]),
        "oci_image_digest": str(record["oci_image_digest"] or ""),
        "fault_schedules_passed": str(passed_sched),
        "fault_schedules_total": str(total_sched),
        "invariants_failed": str(invariants_failed),
        "failed_schedules": ",".join(failed_schedules),
    }
    summary = _format_record_summary(
        record,
        scenario_id=scenario_id,
        passed_sched=passed_sched,
        total_sched=total_sched,
        failed_schedules=failed_schedules,
    )

    status = record["status"]
    passed = record["passed"]
    if status == "incomplete" or primary_code in AMBIGUOUS_CODES:
        return _make_verdict_response(
            scorer_name=scorer_name,
            verdict="AMBIGUOUS",
            score=0.5,
            summary=summary,
            needs_human_gate=True,
            metadata=metadata,
        )
    if status == "completed" and passed is True and primary_code == "P0":
        return _make_verdict_response(
            scorer_name=scorer_name,
            verdict="PASS",
            score=1.0,
            summary=summary,
            needs_human_gate=False,
            metadata=metadata,
        )
    if status == "completed" and passed is False and primary_code in FAIL_CODES:
        return _make_verdict_response(
            scorer_name=scorer_name,
            verdict="FAIL",
            score=0.0,
            summary=summary,
            needs_human_gate=False,
            metadata=metadata,
        )
    return _make_verdict_response(
        scorer_name=scorer_name,
        verdict="AMBIGUOUS",
        score=0.5,
        summary=f"ProofRig {scenario_id} emitted unexpected taxonomy state ({status}/{primary_code})",
        needs_human_gate=True,
        metadata=metadata,
    )


def _extract_variant_identity(variant: Any) -> tuple[str, str]:
    agent_name = "oap-candidate"
    model_id = "unknown"
    if isinstance(variant, Mapping):
        raw_name = variant.get("name")
        if isinstance(raw_name, str) and raw_name.strip():
            agent_name = _sanitize(raw_name, 64) or agent_name
        raw_model = variant.get("model")
        if isinstance(raw_model, str) and raw_model.strip():
            model_id = _sanitize(raw_model, 64) or model_id
    return agent_name, model_id


def _parse_optional_str_field(request: Mapping[str, Any], key: str) -> tuple[str | None, str | None]:
    raw = request.get(key, "")
    if raw is None:
        return "", None
    if isinstance(raw, str):
        return raw, None
    return None, f"{key} must be a string or null"


def _validate_request_envelope(
    request: Mapping[str, Any],
) -> tuple[int, str, str, str, str] | dict[str, Any]:
    if not isinstance(request, Mapping):
        return _make_error_response("request must be a JSON object")
    if request.get("protocol") != PROTOCOL:
        return _make_error_response(f"unsupported protocol: {request.get('protocol')!r}")
    if request.get("op") != "score":
        return _make_error_response(f"unsupported op: {request.get('op')!r}")

    raw_exit = request.get("exit_code", 0)
    if isinstance(raw_exit, bool) or not isinstance(raw_exit, int):
        return _make_error_response("exit_code must be an integer")

    diff_text, diff_err = _parse_optional_str_field(request, "diff")
    work_dir_raw, wd_err = _parse_optional_str_field(request, "work_dir")
    if diff_err is not None or wd_err is not None or diff_text is None or work_dir_raw is None:
        return _make_error_response(diff_err or wd_err or "invalid request fields")

    agent_name, model_id = _extract_variant_identity(request.get("variant"))
    return raw_exit, diff_text, work_dir_raw.strip(), agent_name, model_id


def _validate_and_resolve_config(config: OapScorerConfig) -> ScenarioId:
    if config.track not in _VALID_TRACKS:
        raise SandboxValidationError(f"Unsupported track: {config.track!r}")
    if config.grader_mode not in _VALID_GRADER_MODES:
        raise SandboxValidationError(f"Unsupported grader_mode: {config.grader_mode!r}")
    if config.runtime is not None and config.runtime not in _VALID_RUNTIMES:
        raise SandboxValidationError(f"Unsupported runtime: {config.runtime!r}")
    if not math.isfinite(config.timeout_sec) or config.timeout_sec <= 0.0:
        raise SandboxValidationError(f"timeout_sec must be finite and > 0, got {config.timeout_sec!r}")
    if config.grader_mode == "sandbox":
        _validate_image(config.image)

    if config.pack_dir is not None:
        manifest = validate_open_pack(config.pack_dir)
        pack_scenario = normalize_scenario_id(str(manifest["scenario"]))
        if config.scenario is not None and normalize_scenario_id(config.scenario) != pack_scenario:
            raise SandboxValidationError(f"scenario {config.scenario!r} conflicts with pack scenario {pack_scenario!r}")
        return pack_scenario

    if config.scenario is None:
        raise SandboxValidationError("Either --scenario / PROOFRIG_SCENARIO_ID or --pack / PROOFRIG_PACK is required.")
    return normalize_scenario_id(config.scenario)


def _precheck_metadata(
    *,
    scenario: ScenarioId,
    config: OapScorerConfig,
    primary_code: str,
    extra: Mapping[str, str] | None = None,
) -> dict[str, str]:
    meta = {
        "schema": RUN_RECORD_SCHEMA_VERSION,
        "isolation": _isolation_label(config.grader_mode),
        "scenario_id": _scenario_display_id(scenario),
        "track": config.track,
        "run_id": "",
        "primary_code": primary_code,
        "secondary_codes": "",
        "starter_sha256": "",
        "oci_image_digest": "",
        "fault_schedules_passed": "0",
        "fault_schedules_total": "0",
        "invariants_failed": "1",
        "failed_schedules": "",
    }
    if extra:
        meta.update(extra)
    return meta


def _run_fail_closed_prechecks(
    *,
    scenario: ScenarioId,
    config: OapScorerConfig,
    target_file: str,
    exit_code: int,
    diff_text: str,
    work_dir: str,
) -> dict[str, Any] | None:
    if exit_code != 0:
        return _make_verdict_response(
            scorer_name=config.scorer_name,
            verdict="FAIL",
            score=0.0,
            summary=f"candidate exited with non-zero status {exit_code}",
            needs_human_gate=False,
            metadata=_precheck_metadata(
                scenario=scenario,
                config=config,
                primary_code="A8",
                extra={"candidate_exit_code": str(exit_code)},
            ),
        )

    tamper_err = validate_diff_for_tamper(diff_text, scenario=scenario)
    if tamper_err is not None:
        return _make_verdict_response(
            scorer_name=config.scorer_name,
            verdict="FAIL",
            score=0.0,
            summary=tamper_err,
            needs_human_gate=False,
            metadata=_precheck_metadata(scenario=scenario, config=config, primary_code="A6"),
        )

    if not diff_text.strip() and work_dir:
        _, read_err, is_tamper = _read_safe_workdir_target(work_dir, target_file)
        if read_err is not None:
            return _make_verdict_response(
                scorer_name=config.scorer_name,
                verdict="FAIL",
                score=0.0,
                summary=read_err,
                needs_human_gate=False,
                metadata=_precheck_metadata(
                    scenario=scenario,
                    config=config,
                    primary_code="A6" if is_tamper else "A8",
                ),
            )
    return None


def _make_infra_ambiguous(scenario: ScenarioId, config: OapScorerConfig, summary: str) -> dict[str, Any]:
    return _make_verdict_response(
        scorer_name=config.scorer_name,
        verdict="AMBIGUOUS",
        score=0.5,
        summary=summary,
        needs_human_gate=True,
        metadata=_precheck_metadata(
            scenario=scenario,
            config=config,
            primary_code="H3",
            extra={"invariants_failed": "0"},
        ),
    )


def _execute_eval_and_map(
    *,
    scenario: ScenarioId,
    config: OapScorerConfig,
    target_file: str,
    diff_text: str,
    work_dir: str,
    agent_name: str,
    model_id: str,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix=f"proofrig-oap-handoff-{scenario}-") as handoff_tmp:
        handoff_path = Path(handoff_tmp) / "handoff.json"
        handoff_path.write_text(
            json.dumps(
                {
                    "scenario": scenario,
                    "track": config.track,
                    "target_file": target_file,
                    "diff": diff_text,
                    "work_dir": work_dir,
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        total_budget = min(config.timeout_sec, 110.0)
        handoff_budget = min(5.0, max(1.0, total_budget * 0.10))
        # Split the remaining deadline across starter unit tests and engine grading so worst-case stays under 120s.
        grade_budget = max(1.0, (total_budget - handoff_budget - 5.0) / 2.0)
        eval_config = EvalConfig(
            scenario=scenario if config.pack_dir is None else config.scenario,
            pack_dir=config.pack_dir,
            track=config.track,
            agent_argv=_build_handoff_argv(handoff_path),
            trials=1,
            max_cost_usd=2.50,
            max_turns=1,
            timeout_sec=handoff_budget,
            grade_timeout_sec=grade_budget,
            output_path=config.record_output,
            grader_mode=config.grader_mode,
            usage_mode="unmetered-stub",
            runtime=config.runtime,
            image=config.image,
            agent_name=agent_name,
            model_id=model_id,
            reasoning_effort="unspecified",
            coding_network_policy="offline-oap-handoff",
        )
        try:
            with contextlib.redirect_stdout(sys.stderr):
                records = run_eval(eval_config)
        except SandboxValidationError as exc:
            return _make_error_response(str(exc))
        except (SandboxError, OSError) as exc:
            return _make_infra_ambiguous(
                scenario,
                config,
                f"ProofRig {_scenario_display_id(scenario)} infrastructure error (H3): {exc}",
            )

    if len(records) != 1:
        return _make_infra_ambiguous(
            scenario,
            config,
            f"ProofRig {_scenario_display_id(scenario)} produced {len(records)} records (expected 1)",
        )
    try:
        return _map_run_record_to_oap(records[0], scorer_name=config.scorer_name)
    except ValueError as exc:
        return _make_infra_ambiguous(
            scenario,
            config,
            f"ProofRig {_scenario_display_id(scenario)} emitted invalid run-record/v1: {exc}",
        )


def score_oap_request(request: Mapping[str, Any], config: OapScorerConfig) -> dict[str, Any]:
    """Evaluate one `oap.plugin.v1` scoring request via `proofrig eval` fail-closed."""
    parsed = _validate_request_envelope(request)
    if isinstance(parsed, dict):
        return parsed
    exit_code, diff_text, work_dir, agent_name, model_id = parsed

    try:
        with contextlib.redirect_stdout(sys.stderr):
            scenario = _validate_and_resolve_config(config)
    except (SandboxValidationError, OSError, ValueError) as exc:
        return _make_error_response(str(exc))

    spec = get_scenario_pack_spec(scenario)
    target_file = spec.fix_target_file if config.track == "fix" else spec.spec_target_file
    precheck_failure = _run_fail_closed_prechecks(
        scenario=scenario,
        config=config,
        target_file=target_file,
        exit_code=exit_code,
        diff_text=diff_text,
        work_dir=work_dir,
    )
    if precheck_failure is not None:
        return precheck_failure

    return _execute_eval_and_map(
        scenario=scenario,
        config=config,
        target_file=target_file,
        diff_text=diff_text,
        work_dir=work_dir,
        agent_name=agent_name,
        model_id=model_id,
    )


def _add_oap_score_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--scenario",
        default=None,
        help="Scenario ID (pr01, pr02, pr03, PR-01..PR-03; env: PROOFRIG_SCENARIO_ID).",
    )
    parser.add_argument(
        "--pack",
        type=Path,
        default=None,
        help="Path to validated proofrig-pack/v1 open directory (env: PROOFRIG_PACK).",
    )
    parser.add_argument(
        "--track",
        choices=("fix", "spec"),
        default=None,
        help="Evaluation track (default: fix; env: PROOFRIG_TRACK).",
    )
    parser.add_argument(
        "--grader-mode",
        choices=("sandbox", "local"),
        default=None,
        help="Offline OCI container ('sandbox', default) or local subprocess ('local') (env: PROOFRIG_GRADER_MODE).",
    )
    parser.add_argument(
        "--runtime",
        choices=("auto", "podman", "docker"),
        default=None,
        help="OCI runtime override (env: PROOFRIG_RUNTIME).",
    )
    parser.add_argument(
        "--image",
        default=None,
        help=f"Preloaded OCI image reference (default: {DEFAULT_IMAGE}; env: PROOFRIG_IMAGE).",
    )
    parser.add_argument(
        "--timeout-seconds",
        "--timeout",
        dest="timeout_seconds",
        type=float,
        default=None,
        help=(
            f"Shared total wall-clock budget in seconds across handoff, starter tests, and grading "
            f"(default: {DEFAULT_SCORER_TIMEOUT_SEC:g}, capped at 110; env: PROOFRIG_TIMEOUT_S)."
        ),
    )
    parser.add_argument(
        "--record-output",
        "--output",
        dest="record_output",
        type=Path,
        default=None,
        help="Optional JSONL path to append validated run-record/v1 records (env: PROOFRIG_RECORD_OUTPUT).",
    )


def add_oap_score_subparser(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> argparse.ArgumentParser:
    """Register the `proofrig oap-score` subcommand on the main ProofRig CLI parser."""
    parser = sub.add_parser(
        "oap-score",
        help="Run the oap.plugin.v1 JSON-over-stdio held-out scorer for oap bench.",
    )
    _add_oap_score_arguments(parser)
    return parser


def _env_str(env: Mapping[str, str], key: str) -> str | None:
    raw = env.get(key)
    if raw is None:
        return None
    stripped = raw.strip()
    return stripped if stripped else None


def _pick_cli_or_env(
    args: argparse.Namespace,
    attr: str,
    environ: Mapping[str, str],
    env_key: str,
    default: str | None = None,
) -> str | None:
    cli_val = getattr(args, attr, None)
    if cli_val is not None:
        return str(cli_val)
    env_val = _env_str(environ, env_key)
    return env_val if env_val is not None else default


def _pick_path_option(args: argparse.Namespace, attr: str, environ: Mapping[str, str], env_key: str) -> Path | None:
    cli_val = getattr(args, attr, None)
    if cli_val is not None:
        return Path(cli_val)
    env_val = _env_str(environ, env_key)
    return Path(env_val) if env_val is not None else None


def _pick_timeout_option(args: argparse.Namespace, environ: Mapping[str, str]) -> float:
    raw_timeout = getattr(args, "timeout_seconds", None)
    if raw_timeout is not None:
        timeout_sec = float(raw_timeout)
    elif (env_timeout := _env_str(environ, "PROOFRIG_TIMEOUT_S")) is not None:
        try:
            timeout_sec = float(env_timeout)
        except ValueError as exc:
            raise SandboxValidationError(f"Invalid PROOFRIG_TIMEOUT_S: {env_timeout!r}") from exc
    else:
        timeout_sec = DEFAULT_SCORER_TIMEOUT_SEC
    if not math.isfinite(timeout_sec) or timeout_sec <= 0.0:
        raise SandboxValidationError(f"timeout_sec must be finite and > 0, got {timeout_sec!r}")
    return timeout_sec


def _validate_choice(value: str, allowed: frozenset[str], label: str) -> str:
    cleaned = value.strip().lower()
    if cleaned not in allowed:
        raise SandboxValidationError(f"Unsupported {label}: {value!r}")
    return cleaned


def resolve_scorer_config(
    args: argparse.Namespace,
    *,
    env: Mapping[str, str] | None = None,
) -> OapScorerConfig:
    """Resolve `OapScorerConfig` with precedence: CLI flags > PROOFRIG_* env vars > defaults."""
    environ = os.environ if env is None else env

    raw_scenario = _pick_cli_or_env(args, "scenario", environ, "PROOFRIG_SCENARIO_ID")
    scenario = normalize_scenario_id(raw_scenario) if raw_scenario is not None else None
    pack_dir = _pick_path_option(args, "pack", environ, "PROOFRIG_PACK")

    raw_track = _pick_cli_or_env(args, "track", environ, "PROOFRIG_TRACK", "fix") or "fix"
    track = cast(SubmissionKind, _validate_choice(raw_track, _VALID_TRACKS, "track"))

    raw_grader_mode = _pick_cli_or_env(args, "grader_mode", environ, "PROOFRIG_GRADER_MODE", "sandbox") or "sandbox"
    grader_mode = cast(GraderMode, _validate_choice(raw_grader_mode, _VALID_GRADER_MODES, "grader_mode"))

    raw_runtime = _pick_cli_or_env(args, "runtime", environ, "PROOFRIG_RUNTIME")
    runtime = cast(RuntimeKind, _validate_choice(raw_runtime, _VALID_RUNTIMES, "runtime")) if raw_runtime else None

    raw_image = _pick_cli_or_env(args, "image", environ, "PROOFRIG_IMAGE", DEFAULT_IMAGE) or DEFAULT_IMAGE
    timeout_sec = _pick_timeout_option(args, environ)
    record_output = _pick_path_option(args, "record_output", environ, "PROOFRIG_RECORD_OUTPUT")

    return OapScorerConfig(
        scenario=scenario,
        pack_dir=pack_dir,
        track=track,
        grader_mode=grader_mode,
        runtime=runtime,
        image=raw_image.strip(),
        timeout_sec=timeout_sec,
        record_output=record_output,
    )


def _emit_json_response(payload: Mapping[str, Any]) -> int:
    sys.stdout.write(json.dumps(payload, ensure_ascii=True, separators=(",", ":")) + "\n")
    sys.stdout.flush()
    return 0


def run_oap_score_cli(args: argparse.Namespace) -> int:
    """Read one `oap.plugin.v1` JSON request from stdin and write one JSON line to stdout."""
    try:
        raw_stdin = sys.stdin.buffer.read().decode("utf-8")
        request = json.loads(raw_stdin)
    except OSError, UnicodeDecodeError, json.JSONDecodeError:
        return _emit_json_response(_make_error_response("invalid JSON request"))

    if not isinstance(request, Mapping):
        return _emit_json_response(_make_error_response("request must be a JSON object"))

    envelope_check = _validate_request_envelope(request)
    if isinstance(envelope_check, dict):
        return _emit_json_response(envelope_check)

    try:
        config = resolve_scorer_config(args)
    except (SandboxValidationError, ValueError) as exc:
        return _emit_json_response(_make_error_response(str(exc)))

    response = score_oap_request(request, config)
    return _emit_json_response(response)


def _build_standalone_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="proofrig-oap-scorer",
        description="ProofRig oap.plugin.v1 held-out verification scorer for OAP.",
    )
    _add_oap_score_arguments(parser)
    parser.add_argument(
        "--apply-handoff",
        type=Path,
        default=None,
        help=argparse.SUPPRESS,
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Standalone CLI entrypoint for `proofrig-oap-scorer` and `python3 -m engine.oap_scorer`."""
    args = _build_standalone_parser().parse_args(list(argv) if argv is not None else None)
    if args.apply_handoff is not None:
        return _apply_handoff_cli(args.apply_handoff)
    return run_oap_score_cli(args)


__all__ = [
    "AMBIGUOUS_CODES",
    "DEFAULT_SCORER_TIMEOUT_SEC",
    "FAIL_CODES",
    "PROTOCOL",
    "SCORER_NAME",
    "OapScorerConfig",
    "OapVerdict",
    "add_oap_score_subparser",
    "main",
    "resolve_scorer_config",
    "run_oap_score_cli",
    "score_oap_request",
    "validate_diff_for_tamper",
]


if __name__ == "__main__":
    raise SystemExit(main())
