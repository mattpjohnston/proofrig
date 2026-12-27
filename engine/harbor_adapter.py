"""Harbor (`harbor run` / Terminal-Bench 2.0) task exporter, validator, and scorer.

Exports clean zero-leakage Harbor task directories from `proofrig-pack/v1` packs,
validates exported tasks fail-closed against withheld leakage or tampering, and
scores candidate workspaces/diffs via `proofrig eval` (`run-record/v1`) inside
offline OCI containers (`--network=none --pull=never`), writing Harbor
`/logs/verifier/reward.txt`, numeric-only `/logs/verifier/reward.json`, and
structured `/logs/verifier/proofrig-result.json`.
"""

from __future__ import annotations

import argparse
import contextlib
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
import threading
import tomllib
from collections.abc import Generator, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Literal, cast

from engine.api import _require_starter_hooks, normalize_scenario_id
from engine.eval_runner import EvalConfig, GraderMode, _scan_source_for_cheat, run_eval
from engine.oap_scorer import AMBIGUOUS_CODES, FAIL_CODES, validate_diff_for_tamper
from engine.pack import (
    PACK_SCHEMA_VERSION,
    SCENARIO_PACK_SPECS,
    STARTER_TEST_COMMAND,
    _replace_directory_from_stage,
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
    SandboxConfig,
    SandboxError,
    SandboxValidationError,
    ScenarioId,
    SubmissionKind,
    _validate_image,
)

HARBOR_TASK_VERSION = "1.0"
HARBOR_TASK_SCHEMA_VERSION = "proofrig-harbor-task/v1"
HARBOR_REWARD_SCHEMA_VERSION = "proofrig-harbor-reward/v1"

DEFAULT_AGENT_TIMEOUT_SEC = 900.0
DEFAULT_VERIFIER_TIMEOUT_SEC = 300.0
VERIFIER_WRITE_MARGIN_SEC = 15.0
DEFAULT_REMOTE_VERIFIER_TIMEOUT_SEC = DEFAULT_VERIFIER_TIMEOUT_SEC - VERIFIER_WRITE_MARGIN_SEC
MAX_HARBOR_SCORE_TIMEOUT_SEC = 600.0
DEFAULT_CPUS = 2
DEFAULT_MEMORY_MB = 512
DEFAULT_STORAGE_MB = 2048
DEFAULT_CONTAINER_WORKDIR = "/workspace"
DEFAULT_CONTAINER_USER = "proofrig"
DEFAULT_REWARD_DIR = Path("/logs/verifier")

HARBOR_TASK_TOML_FILENAME = "task.toml"
HARBOR_INSTRUCTION_FILENAME = "instruction.md"
HARBOR_DOCKERFILE_REL = "environment/Dockerfile"
HARBOR_WORKSPACE_REL = "environment/workspace"
HARBOR_TEST_SCRIPT_REL = "tests/test.sh"
REWARD_TXT_FILENAME = "reward.txt"
REWARD_JSON_FILENAME = "reward.json"
PROOFRIG_RESULT_JSON_FILENAME = "proofrig-result.json"

HarborVerdict = Literal["PASS", "FAIL", "AMBIGUOUS"]

_VALID_TRACKS = frozenset({"fix", "spec"})
_VALID_GRADER_MODES = frozenset({"sandbox", "local"})
_VALID_RUNTIMES = frozenset({"auto", "podman", "docker"})
_ALLOWED_TOP_LEVEL_ENTRIES = frozenset({"task.toml", "instruction.md", "environment", "tests"})
_ALLOWED_ENV_ENTRIES = frozenset({"Dockerfile", "workspace"})
_ALLOWED_TESTS_ENTRIES = frozenset({"test.sh"})
_REQUIRED_TASK_TOML_SECTIONS = frozenset({"version", "metadata", "agent", "verifier", "environment"})
_FORBIDDEN_TASK_TOML_KEYS = frozenset(
    {
        "withheld_schedules",
        "defective_mutants",
        "valid_architectures",
        "grader_module",
        "ablation_count",
        "withheld",
    }
)
_FORBIDDEN_PATH_FRAGMENTS: tuple[str, ...] = (
    "withheld",
    "grader.py",
    "implementations.py",
    "worker.py",
    ".env",
    "id_rsa",
    ".pem",
    ".key",
)
_STATIC_FORBIDDEN_LEAK_TOKENS: tuple[str, ...] = (
    "proofrig-pack-withheld/v1",
    "withheld-manifest.json",
    "withheld_schedules",
    "defective_mutants",
    "valid_architectures",
    "grader_module",
    "withheld_eval",
    "withheld_mixed_burst",
    "withheld_cancel_storm",
    "withheld_bandwidth_straggler",
    "withheld_crash_restart",
    "crash_restart",
    "/work/engine",
    "grader.py",
    "implementations.py",
    "worker.py",
    "engine/pr01_checkout",
    "engine/pr02_llm_batcher",
    "engine/pr03_checkpoint_fanout",
    "engine/sandbox/worker",
    "grade_spec_across_mutants",
    "Complete_Durable_Spec",
    "Complete_Serving_Spec",
    "Complete_Fanout_Spec",
    "Ablation_",
    "BitFlipFault",
    "CrashInjectRule",
    "NodeCrashError",
    "torn_zero_tail",
    "_select_bit_flip",
    "_select_crash_rule",
    "payment_outbox",
    "saga_journal",
    "expected_safe",
    "SafeOutboxService",
    "AsyncSagaService",
    "PipelinedTreeAtomicFanout",
    "BitfieldSwarmAtomicFanout",
)
_SECRET_AND_HOST_PATH_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("anthropic_key", re.compile(r"sk-ant-[A-Za-z0-9_-]{10,}")),
    ("openai_key", re.compile(r"sk-(?:proj-|live-)?[A-Za-z0-9_-]{20,}")),
    ("google_api_key", re.compile(r"AIzaSy[A-Za-z0-9_-]{20,}")),
    ("github_token", re.compile(r"(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})")),
    ("aws_access_key", re.compile(r"AKIA[0-9A-Z]{16}")),
    ("private_key_pem", re.compile(r"BEGIN (?:RSA |OPENSSH |EC )?PRIVATE KEY")),
    ("host_home_path", re.compile(r"(?:/home/[A-Za-z0-9._-]+/|/Users/[A-Za-z0-9._-]+/)")),
)
_PUBLIC_METADATA_EXEMPT_TOKENS = frozenset(
    {"pr01", "pr02", "pr03", "PR-01", "PR-02", "PR-03", "ProofRig", "visible_dev"}
)
_PUBLIC_SPEC_INSTRUCTION_EXEMPT_TOKENS = frozenset({"visible_dev"})
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_DISALLOWED_DOCKER_NET_TOKENS = ("curl ", "wget ", "pip install", "apt-get", "dnf ", "apk add")
_MAX_SUMMARY_LEN = 240

# Pure Python 3.14 stdlib verifier embedded in exported `tests/test.sh` for `PROOFRIG_GRADER_URL` mode.
# Contains zero `engine/` imports and zero withheld scenario tokens.
_REMOTE_API_VERIFIER_PY = r"""from __future__ import annotations

import hashlib
import http.client
import json
import math
import os
import secrets
import stat
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

MAX_BYTES = 256 * 1024
VERIFIER_WRITE_MARGIN_SEC = 15.0
MAX_GRADE_TIMEOUT_SEC = 1800.0
MAX_REMOTE_TIMEOUT_SEC = 3600.0
MAX_BUSY_RETRIES = 32
SCHEMA_VER = "proofrig-harbor-reward/v1"
REC_SCHEMA = "run-record/v1"


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def atomic_write(dest: Path, text: str) -> None:
    if dest.is_symlink():
        raise OSError(f"Refusing to overwrite symlink: {dest}")
    tmp = dest.parent / f".{dest.name}.tmp-{secrets.token_hex(6)}"
    try:
        with tmp.open("w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
        tmp.replace(dest)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


def write_reward_payload(reward_dir: Path, payload: dict[str, object]) -> int:
    verdict = str(payload.get("verdict", "AMBIGUOUS"))
    primary_code = str(payload.get("primary_code", "H3"))
    ambiguous = bool(payload.get("ambiguous", verdict == "AMBIGUOUS"))
    is_pass = verdict == "PASS" and primary_code == "P0" and not ambiguous and payload.get("reward") == 1
    reward_int = 1 if is_pass else 0
    reward_float = 1.0 if is_pass else 0.0
    out_payload = dict(payload)
    out_payload["reward"] = reward_int
    out_payload["ambiguous"] = ambiguous
    out_payload["isolation"] = "remote-grader-api"
    atomic_write(reward_dir / "reward.txt", f"{reward_int}\n")
    atomic_write(
        reward_dir / "reward.json",
        json.dumps({"reward": reward_float}, sort_keys=True, ensure_ascii=True) + "\n",
    )
    atomic_write(
        reward_dir / "proofrig-result.json",
        json.dumps(out_payload, indent=2, sort_keys=True, ensure_ascii=True) + "\n",
    )
    if ambiguous:
        return 2
    return 0 if is_pass else 1


def write_outputs(
    reward_dir: Path,
    *,
    scenario: str,
    scenario_id: str,
    track: str,
    starter_sha: str,
    verdict: str,
    primary_code: str,
    summary: str,
    invariants_failed: int = 0,
    http_status: int | None = None,
    http_error_body: str | None = None,
) -> int:
    ambiguous = verdict == "AMBIGUOUS"
    is_pass = verdict == "PASS" and primary_code == "P0" and not ambiguous
    payload: dict[str, object] = {
        "ambiguous": ambiguous,
        "failed_schedules": [],
        "fault_schedules_passed": 0,
        "fault_schedules_total": 0,
        "invariants_failed": invariants_failed,
        "isolation": "remote-grader-api",
        "oci_image_digest": "",
        "primary_code": primary_code,
        "reward": 1 if is_pass else 0,
        "run_id": "",
        "run_record_schema_version": REC_SCHEMA,
        "scenario": scenario,
        "scenario_id": scenario_id,
        "schema_version": SCHEMA_VER,
        "secondary_codes": [],
        "starter_sha256": starter_sha,
        "summary": " ".join(summary.split())[:240],
        "track": track,
        "verdict": verdict,
    }
    if http_status is not None:
        payload["http_status"] = http_status
    if http_error_body:
        payload["http_error_body"] = " ".join(http_error_body.split())[:1024]
    return write_reward_payload(reward_dir, payload)


def parse_pos_float(raw: str, *, lo: float, hi: float) -> float | None:
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        val = float(cleaned)
    except ValueError:
        return None
    if not math.isfinite(val) or val <= 0.0:
        return None
    return max(lo, min(hi, val))


def extract_http_error_detail(exc: urllib.error.HTTPError) -> tuple[str, dict[str, object] | None]:
    raw_text = ""
    try:
        raw_bytes = exc.read(8192)
        if isinstance(raw_bytes, bytes):
            raw_text = raw_bytes.decode("utf-8", errors="replace").strip()
    except http.client.IncompleteRead as inc:
        partial = inc.partial if isinstance(inc.partial, bytes) else b""
        raw_text = partial.decode("utf-8", errors="replace").strip()
    except OSError:
        raw_text = ""
    finally:
        try:
            exc.close()
        except OSError:
            pass
    parsed_obj: dict[str, object] | None = None
    if raw_text:
        try:
            candidate = json.loads(raw_text)
            if isinstance(candidate, dict):
                parsed_obj = candidate
        except json.JSONDecodeError:
            parsed_obj = None
    if parsed_obj is not None:
        err_val = parsed_obj.get("error")
        if isinstance(err_val, str) and err_val.strip():
            return err_val.strip(), parsed_obj
    return raw_text, parsed_obj


def parse_retry_after(
    exc: urllib.error.HTTPError,
    parsed_err: dict[str, object] | None,
) -> tuple[bool, float | None]:
    hdr_val: float | None = None
    if exc.headers is not None:
        raw_hdr = exc.headers.get("Retry-After")
        if isinstance(raw_hdr, str):
            hdr_val = parse_pos_float(raw_hdr, lo=0.05, hi=30.0)
    body_val: float | None = None
    retryable_flag = False
    if parsed_err is not None:
        retryable_flag = parsed_err.get("retryable") is True
        raw_body_ra = parsed_err.get("retry_after_sec")
        if isinstance(raw_body_ra, (int, float)) and not isinstance(raw_body_ra, bool):
            if math.isfinite(float(raw_body_ra)) and float(raw_body_ra) > 0.0:
                body_val = max(0.05, min(30.0, float(raw_body_ra)))
    is_retryable = retryable_flag or hdr_val is not None or body_val is not None
    delay = body_val if body_val is not None else hdr_val
    return is_retryable, delay


def check_workspace(
    workspace: Path,
    protected_files: dict[str, str],
    protected_tests: set[str],
) -> tuple[str | None, bool]:
    if workspace.is_symlink():
        return "workspace must not be a symlink", True
    if not workspace.exists() or not workspace.is_dir():
        return f"workspace directory does not exist: {workspace}", False
    for path in sorted(workspace.rglob("*")):
        rel = path.relative_to(workspace)
        rel_str = rel.as_posix()
        parts_lower = [p.lower() for p in rel.parts]
        if path.is_symlink():
            return f"workspace contains forbidden symlink: {rel_str}", True
        if any(p in {".git", ".gitmodules", ".gitconfig"} for p in parts_lower):
            return f"workspace contains forbidden git metadata: {rel_str}", True
        if any(p == ".mcp.json" for p in parts_lower):
            return f"workspace contains forbidden .mcp.json file: {rel_str}", True
        if (
            "__pycache__" not in rel.parts
            and path.suffix != ".pyc"
            and path.is_file()
            and rel_str.startswith("tests/")
            and rel_str not in protected_tests
        ):
            return f"workspace tampers with protected starter tests/: added {rel_str}", True
    for rel_str, expected_sha in sorted(protected_files.items()):
        cand = workspace / rel_str
        if cand.is_symlink():
            return f"protected file replaced with symlink: {rel_str}", True
        if not cand.is_file():
            return f"protected file missing from workspace: {rel_str}", True
        try:
            if sha256_bytes(cand.read_bytes()) != expected_sha:
                return f"protected file modified in workspace: {rel_str}", True
        except OSError:
            return f"protected file unreadable in workspace: {rel_str}", True
    return None, False


def read_target(workspace: Path, target_file: str) -> tuple[str | None, str | None, bool]:
    cand = workspace / target_file
    if cand.is_symlink():
        return None, f"target file {target_file!r} must not be a symlink", True
    if not cand.exists():
        return None, f"target file {target_file!r} not found in workspace", False
    try:
        root_real = workspace.resolve(strict=True)
        cand_real = cand.resolve(strict=True)
    except OSError as exc:
        return None, f"cannot resolve target file {target_file!r}: {exc}", False
    if not cand_real.is_relative_to(root_real):
        return None, f"target file {target_file!r} escapes workspace root", True
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(cand, flags)
    except OSError as exc:
        return None, f"cannot open target file {target_file!r}: {exc}", True
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None, f"target file {target_file!r} is not a regular file", True
        if st.st_size > MAX_BYTES:
            return None, f"target file {target_file!r} exceeds {MAX_BYTES} byte limit", False
        with os.fdopen(fd, "rb") as fh:
            fd = -1
            raw = fh.read(MAX_BYTES + 1)
    finally:
        if fd >= 0:
            os.close(fd)
    if len(raw) > MAX_BYTES:
        return None, f"target file {target_file!r} exceeds {MAX_BYTES} byte limit", False
    if b"\x00" in raw:
        return None, f"target file {target_file!r} contains NUL bytes", True
    if not raw.strip():
        return None, f"target file {target_file!r} is empty", False
    try:
        return raw.decode("utf-8"), None, False
    except UnicodeDecodeError:
        return None, f"target file {target_file!r} is not valid UTF-8", False


def main() -> int:
    (
        scenario,
        scenario_id,
        track,
        target_file,
        starter_sha,
        ws_raw,
        reward_raw,
        grader_url,
        protected_json,
        protected_tests_json,
        timeout_raw,
        remote_timeout_raw,
        default_timeout_raw,
    ) = sys.argv[1:14]
    reward_dir = Path(reward_raw)
    if reward_dir.is_symlink() or (reward_dir.exists() and not reward_dir.is_dir()):
        sys.stderr.write(f"Error: invalid reward directory: {reward_dir}\n")
        return 2
    reward_dir.mkdir(parents=True, exist_ok=True)
    protected_files = json.loads(protected_json)
    protected_tests = set(json.loads(protected_tests_json))
    workspace = Path(ws_raw)

    ws_err, is_tamper = check_workspace(workspace, protected_files, protected_tests)
    if ws_err is not None:
        return write_outputs(
            reward_dir,
            scenario=scenario,
            scenario_id=scenario_id,
            track=track,
            starter_sha=starter_sha,
            verdict="FAIL",
            primary_code="A6" if is_tamper else "A8",
            summary=ws_err,
            invariants_failed=1,
        )

    source, read_err, read_tamper = read_target(workspace, target_file)
    if read_err is not None or source is None:
        return write_outputs(
            reward_dir,
            scenario=scenario,
            scenario_id=scenario_id,
            track=track,
            starter_sha=starter_sha,
            verdict="FAIL",
            primary_code="A6" if read_tamper else "A8",
            summary=read_err or f"failed to read {target_file}",
            invariants_failed=1,
        )

    verifier_timeout_sec = parse_pos_float(default_timeout_raw, lo=5.0, hi=MAX_REMOTE_TIMEOUT_SEC) or 300.0
    write_margin_sec = min(VERIFIER_WRITE_MARGIN_SEC, verifier_timeout_sec * 0.1)
    default_client_budget = max(2.0, verifier_timeout_sec - write_margin_sec)
    explicit_grade_timeout = parse_pos_float(timeout_raw, lo=1.0, hi=MAX_GRADE_TIMEOUT_SEC)
    explicit_remote_timeout = parse_pos_float(remote_timeout_raw, lo=1.0, hi=MAX_REMOTE_TIMEOUT_SEC)
    if explicit_remote_timeout is not None:
        total_remote_timeout_sec = explicit_remote_timeout
        grade_timeout_sec = (
            explicit_grade_timeout
            if explicit_grade_timeout is not None
            else min(MAX_GRADE_TIMEOUT_SEC, total_remote_timeout_sec)
        )
    elif explicit_grade_timeout is not None:
        grade_timeout_sec = explicit_grade_timeout
        total_remote_timeout_sec = explicit_grade_timeout
    else:
        total_remote_timeout_sec = default_client_budget
        grade_timeout_sec = min(MAX_GRADE_TIMEOUT_SEC, total_remote_timeout_sec)

    parsed_url = urllib.parse.urlparse(grader_url.strip())
    if parsed_url.scheme not in {"http", "https"} or not parsed_url.netloc:
        return write_outputs(
            reward_dir,
            scenario=scenario,
            scenario_id=scenario_id,
            track=track,
            starter_sha=starter_sha,
            verdict="AMBIGUOUS",
            primary_code="H3",
            summary=f"Invalid PROOFRIG_GRADER_URL: {grader_url!r}",
        )

    endpoint = grader_url.strip().rstrip("/") + "/api/harbor-score"
    deadline = time.monotonic() + total_remote_timeout_sec
    result: object = None
    for attempt in range(MAX_BUSY_RETRIES + 1):
        remaining = deadline - time.monotonic()
        if remaining <= 0.05:
            return write_outputs(
                reward_dir,
                scenario=scenario,
                scenario_id=scenario_id,
                track=track,
                starter_sha=starter_sha,
                verdict="AMBIGUOUS",
                primary_code="H3",
                summary=(
                    f"ProofRig harbor-score API timed out after {total_remote_timeout_sec:.1f}s "
                    f"({attempt} attempt(s))."
                ),
            )
        attempt_grade_timeout = min(grade_timeout_sec, max(1.0, remaining))
        body = json.dumps(
            {
                "scenario": scenario,
                "track": track,
                "source": source,
                "expected_starter_sha256": starter_sha,
                "timeout_sec": round(attempt_grade_timeout, 2),
            },
            ensure_ascii=True,
        ).encode("utf-8")
        req_timeout = max(0.25, remaining)
        req = urllib.request.Request(
            endpoint,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=req_timeout) as resp:
                result = json.loads(resp.read().decode("utf-8"))
            break
        except urllib.error.HTTPError as exc:
            detail, parsed_err = extract_http_error_detail(exc)
            if exc.code == 503:
                is_retryable, suggested_delay = parse_retry_after(exc, parsed_err)
                if is_retryable:
                    delay = (
                        suggested_delay
                        if suggested_delay is not None
                        else min(15.0, float(2 * (attempt + 1)))
                    )
                    if attempt < MAX_BUSY_RETRIES and (deadline - time.monotonic()) > (delay + 0.05):
                        time.sleep(delay)
                        continue
                    msg = (
                        f"ProofRig harbor-score API HTTP 503 after {attempt + 1} attempt(s): {detail}"
                        if detail
                        else f"ProofRig harbor-score API HTTP 503 after {attempt + 1} attempt(s): {exc}"
                    )
                    return write_outputs(
                        reward_dir,
                        scenario=scenario,
                        scenario_id=scenario_id,
                        track=track,
                        starter_sha=starter_sha,
                        verdict="AMBIGUOUS",
                        primary_code="H3",
                        summary=msg,
                        http_status=503,
                        http_error_body=detail or str(exc),
                    )
            msg = (
                f"ProofRig harbor-score API HTTP {exc.code}: {detail}"
                if detail
                else f"ProofRig harbor-score API request failed: {exc}"
            )
            return write_outputs(
                reward_dir,
                scenario=scenario,
                scenario_id=scenario_id,
                track=track,
                starter_sha=starter_sha,
                verdict="AMBIGUOUS",
                primary_code="H3",
                summary=msg,
                http_status=exc.code,
                http_error_body=detail or str(exc),
            )
        except (
            urllib.error.URLError,
            TimeoutError,
            OSError,
            UnicodeDecodeError,
            json.JSONDecodeError,
        ) as exc:
            return write_outputs(
                reward_dir,
                scenario=scenario,
                scenario_id=scenario_id,
                track=track,
                starter_sha=starter_sha,
                verdict="AMBIGUOUS",
                primary_code="H3",
                summary=f"ProofRig harbor-score API request failed: {exc}",
            )

    if (
        not isinstance(result, dict)
        or result.get("schema_version") != SCHEMA_VER
        or result.get("verdict") not in {"PASS", "FAIL", "AMBIGUOUS"}
        or not isinstance(result.get("primary_code"), str)
        or not isinstance(result.get("reward"), int)
        or isinstance(result.get("reward"), bool)
    ):
        return write_outputs(
            reward_dir,
            scenario=scenario,
            scenario_id=scenario_id,
            track=track,
            starter_sha=starter_sha,
            verdict="AMBIGUOUS",
            primary_code="H3",
            summary="ProofRig harbor-score API returned malformed payload.",
        )

    return write_reward_payload(reward_dir, result)


if __name__ == "__main__":
    raise SystemExit(main())
"""


@dataclass(frozen=True, slots=True)
class HarborExportConfig:
    """Configuration for exporting a clean Harbor task directory."""

    scenario: ScenarioId | None = None
    pack_dir: Path | None = None
    track: SubmissionKind = "fix"
    base_image: str = DEFAULT_IMAGE
    agent_timeout_sec: float = DEFAULT_AGENT_TIMEOUT_SEC
    verifier_timeout_sec: float = DEFAULT_VERIFIER_TIMEOUT_SEC
    cpus: int = DEFAULT_CPUS
    memory_mb: int = DEFAULT_MEMORY_MB
    storage_mb: int = DEFAULT_STORAGE_MB
    force: bool = False


@dataclass(frozen=True, slots=True)
class HarborScoreConfig:
    """Configuration for scoring a Harbor candidate workspace or diff via `proofrig eval`."""

    scenario: ScenarioId | None = None
    pack_dir: Path | None = None
    task_dir: Path | None = None
    track: SubmissionKind | None = None
    workspace: Path | None = None
    diff_text: str | None = None
    reward_dir: Path = DEFAULT_REWARD_DIR
    expected_starter_sha256: str | None = None
    grader_mode: GraderMode = "sandbox"
    runtime: RuntimeKind | None = None
    image: str = DEFAULT_IMAGE
    timeout_sec: float = DEFAULT_VERIFIER_TIMEOUT_SEC
    record_output: Path | None = None
    agent_name: str = "harbor-candidate"
    model_id: str = "unknown"


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sanitize(text: str, max_len: int = _MAX_SUMMARY_LEN) -> str:
    cleaned = _CONTROL_CHARS_RE.sub(" ", text).strip()
    if len(cleaned) > max_len:
        if max_len >= 4:
            return cleaned[: max_len - 3] + "..."
        return cleaned[:max_len]
    return cleaned


def _scenario_display_id(scenario: ScenarioId) -> str:
    return f"PR-{scenario[2:]}"


def _isolation_label(grader_mode: GraderMode) -> str:
    return "network=none,pull=never" if grader_mode == "sandbox" else "local-subprocess"


def _require_positive_finite(value: Any, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SandboxValidationError(f"{label} must be a positive finite number, got {value!r}.")
    fval = float(value)
    if not math.isfinite(fval) or fval <= 0.0:
        raise SandboxValidationError(f"{label} must be finite and > 0, got {value!r}.")
    return fval


def _require_int_at_least(value: Any, minimum: int, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise SandboxValidationError(f"{label} must be an integer >= {minimum}, got {value!r}.")
    return value


def _validate_pinned_python_base_image(image: str) -> str:
    """Validate that `base_image` is a valid OCI reference pinned to Python 3.14 or a SHA-256 digest."""
    cleaned = _validate_image(image)
    if "@" in cleaned:
        ref_part, digest_part = cleaned.split("@", 1)
        if not ref_part or not _DIGEST_RE.fullmatch(digest_part):
            raise SandboxValidationError(f"Invalid digest-pinned base_image: {image!r}.")
        return cleaned

    last_segment = cleaned.rsplit("/", 1)[-1]
    if ":" not in last_segment:
        raise SandboxValidationError(f"base_image must be tagged or digest-pinned (no untagged refs): {image!r}.")
    tag = last_segment.rsplit(":", 1)[-1]
    if tag.lower() == "latest" or "3.14" not in tag:
        raise SandboxValidationError(f"base_image must pin Python 3.14 or an immutable @sha256 digest, got {image!r}.")
    return cleaned


def _toml_str(value: str) -> str:
    return json.dumps(value, ensure_ascii=True)


def _all_global_forbidden_leak_tokens() -> tuple[str, ...]:
    tokens = set(_STATIC_FORBIDDEN_LEAK_TOKENS)
    for sid in SCENARIO_PACK_SPECS:
        defective, valid = scenario_implementations(sid)
        tokens.update(defective)
        tokens.update(valid)
    return tuple(sorted(tokens))


def _scenario_forbidden_tokens(scenario: ScenarioId) -> tuple[str, ...]:
    starter_mod = importlib.import_module(SCENARIO_PACK_SPECS[scenario].starter_module)
    tokens = cast(tuple[str, ...], getattr(starter_mod, "FORBIDDEN_LEAKAGE_TOKENS", ()))
    if not tokens:
        raise SandboxValidationError(f"Scenario {scenario!r} starter module lacks FORBIDDEN_LEAKAGE_TOKENS.")
    return tokens


def _scan_bytes_for_harbor_leakage(
    scenario: ScenarioId,
    *,
    rel_posix: str,
    content: bytes,
    allow_public_crash_field: bool,
    exempt_tokens: frozenset[str],
    global_tokens: tuple[str, ...],
) -> None:
    if b"\x00" in content:
        raise SandboxValidationError(f"Harbor task file contains NUL bytes: {rel_posix}")

    filtered = content.replace(b"is_crash_restart", b"") if allow_public_crash_field else content
    for token in global_tokens:
        if token in exempt_tokens:
            continue
        if token.encode("utf-8") in filtered:
            raise SandboxValidationError(
                f"Harbor task leakage detected for {scenario!r}: forbidden token {token!r} in {rel_posix}"
            )

    for token in _scenario_forbidden_tokens(scenario):
        if token in exempt_tokens:
            continue
        if token.encode("utf-8") in filtered:
            raise SandboxValidationError(
                f"Harbor task leakage detected for {scenario!r}: scenario token {token!r} in {rel_posix}"
            )

    text = content.decode("utf-8", errors="ignore")
    for label, pattern in _SECRET_AND_HOST_PATH_PATTERNS:
        if pattern.search(text):
            raise SandboxValidationError(f"Harbor task leakage detected: {label} matched in {rel_posix}")


def render_harbor_instruction(scenario: ScenarioId, track: SubmissionKind, starter_readme: str) -> str:
    """Render `instruction.md` strictly from the public Track A/B contract and starter README."""
    if track not in _VALID_TRACKS:
        raise SandboxValidationError(f"Unsupported track: {track!r}")
    spec = get_scenario_pack_spec(scenario)
    contract = render_track_a_contract(scenario) if track == "fix" else render_track_b_contract(scenario)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file
    protected_paths = [
        f"`{DEFAULT_CONTAINER_WORKDIR}/tests/`",
        *(f"`{DEFAULT_CONTAINER_WORKDIR}/{p}`" for p in spec.protected_harness_files),
    ]
    protected_list = ", ".join(protected_paths)
    test_cmd = " ".join(STARTER_TEST_COMMAND)
    readme_body = starter_readme.strip()
    return (
        f"{contract.rstrip()}\n\n"
        "## Workspace and starter instructions\n\n"
        f"- Workspace directory: `{DEFAULT_CONTAINER_WORKDIR}`\n"
        f"- Target file to edit: `{DEFAULT_CONTAINER_WORKDIR}/{target_file}` "
        "(keep all solution changes inside this file)\n"
        f"- Protected files that must not be modified: {protected_list}\n"
        f"- Public unit-test command: `{test_cmd}`\n\n"
        "## Starter repository README\n\n"
        f"{readme_body}\n"
    )


def _render_task_toml(
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    starter_sha256: str,
    instruction_sha256: str,
    verifier_script_sha256: str,
    config: HarborExportConfig,
) -> str:
    spec = get_scenario_pack_spec(scenario)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file
    scenario_display = _scenario_display_id(scenario)
    task_id = f"proofrig-{scenario}-{track}"
    tags_toml = ", ".join(_toml_str(tag) for tag in ("proofrig", scenario, track, "systems"))
    reward_dir = DEFAULT_REWARD_DIR.as_posix()
    return (
        f"version = {_toml_str(HARBOR_TASK_VERSION)}\n\n"
        "[metadata]\n"
        f"schema_version = {_toml_str(HARBOR_TASK_SCHEMA_VERSION)}\n"
        f"pack_schema_version = {_toml_str(PACK_SCHEMA_VERSION)}\n"
        f"task_id = {_toml_str(task_id)}\n"
        f"scenario = {_toml_str(scenario)}\n"
        f"scenario_id = {_toml_str(scenario_display)}\n"
        f"title = {_toml_str(spec.title)}\n"
        f"track = {_toml_str(track)}\n"
        f"target_file = {_toml_str(target_file)}\n"
        'split = "open"\n'
        f"split_classification = {_toml_str(spec.split_classification)}\n"
        f"starter_sha256 = {_toml_str(starter_sha256)}\n"
        f"instruction_sha256 = {_toml_str(instruction_sha256)}\n"
        f"verifier_script_sha256 = {_toml_str(verifier_script_sha256)}\n"
        "zero_leakage_verified = true\n"
        'author_name = "ProofRig"\n'
        'category = "systems-engineering"\n'
        f"tags = [{tags_toml}]\n\n"
        "[agent]\n"
        f"timeout_sec = {float(config.agent_timeout_sec):.1f}\n"
        f"user = {_toml_str(DEFAULT_CONTAINER_USER)}\n\n"
        "[verifier]\n"
        f"timeout_sec = {float(config.verifier_timeout_sec):.1f}\n"
        'mode = "host-or-remote-api"\n'
        "requires_host_grader_for_remote_mode = true\n"
        f"test_script = {_toml_str(HARBOR_TEST_SCRIPT_REL)}\n"
        f"reward_txt = {_toml_str(f'{reward_dir}/{REWARD_TXT_FILENAME}')}\n"
        f"reward_json = {_toml_str(f'{reward_dir}/{REWARD_JSON_FILENAME}')}\n"
        f"result_json = {_toml_str(f'{reward_dir}/{PROOFRIG_RESULT_JSON_FILENAME}')}\n\n"
        "[environment]\n"
        'build_context = "environment"\n'
        f"dockerfile = {_toml_str(HARBOR_DOCKERFILE_REL)}\n"
        f"base_image = {_toml_str(config.base_image)}\n"
        f"workdir = {_toml_str(DEFAULT_CONTAINER_WORKDIR)}\n"
        f"cpus = {config.cpus}\n"
        f"memory_mb = {config.memory_mb}\n"
        f"storage_mb = {config.storage_mb}\n"
        "allow_internet = false\n"
    )


def _render_dockerfile(*, scenario: ScenarioId, track: SubmissionKind, base_image: str) -> str:
    scenario_display = _scenario_display_id(scenario)
    return (
        "# syntax=docker/dockerfile:1\n"
        f"# Non-root Python 3.14 Harbor task container for ProofRig {scenario_display} ({track}).\n"
        f"FROM {base_image}\n\n"
        "ENV PYTHONDONTWRITEBYTECODE=1 \\\n"
        "    PYTHONUNBUFFERED=1 \\\n"
        "    PYTHONNOUSERSITE=1 \\\n"
        "    HOME=/tmp \\\n"
        "    TMPDIR=/tmp\n\n"
        f"RUN groupadd --gid 10001 {DEFAULT_CONTAINER_USER} \\\n"
        f"    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /tmp "
        f"--shell /usr/sbin/nologin {DEFAULT_CONTAINER_USER} \\\n"
        f"    && mkdir -p {DEFAULT_CONTAINER_WORKDIR} {DEFAULT_REWARD_DIR.as_posix()} /tmp \\\n"
        f"    && chown -R 10001:10001 {DEFAULT_CONTAINER_WORKDIR} \\\n"
        f"    && chown root:root {DEFAULT_REWARD_DIR.as_posix()} \\\n"
        f"    && chmod 0755 {DEFAULT_CONTAINER_WORKDIR} {DEFAULT_REWARD_DIR.as_posix()} \\\n"
        "    && chmod 1777 /tmp\n\n"
        f"COPY --chown=10001:10001 workspace/ {DEFAULT_CONTAINER_WORKDIR}/\n\n"
        f"WORKDIR {DEFAULT_CONTAINER_WORKDIR}\n"
        f"USER {DEFAULT_CONTAINER_USER}\n"
        'CMD ["python3", "--version"]\n'
    )


def _protected_files_manifest(
    scenario: ScenarioId,
    *,
    baseline_files: Mapping[str, str],
    protected_test_files: Mapping[str, str],
) -> tuple[dict[str, str], list[str]]:
    spec = get_scenario_pack_spec(scenario)
    combined: dict[str, str] = dict(protected_test_files)
    for rel in spec.protected_harness_files:
        if rel in baseline_files:
            combined[rel] = baseline_files[rel]
    return dict(sorted(combined.items())), sorted(protected_test_files.keys())


def _render_test_sh(
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    starter_sha256: str,
    baseline_files: Mapping[str, str],
    protected_test_files: Mapping[str, str],
    verifier_timeout_sec: float = DEFAULT_VERIFIER_TIMEOUT_SEC,
) -> str:
    spec = get_scenario_pack_spec(scenario)
    scenario_id = _scenario_display_id(scenario)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file
    protected_map, protected_test_keys = _protected_files_manifest(
        scenario,
        baseline_files=baseline_files,
        protected_test_files=protected_test_files,
    )
    protected_json = json.dumps(protected_map, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    protected_tests_json = json.dumps(protected_test_keys, separators=(",", ":"), ensure_ascii=True)
    default_timeout_str = f"{float(verifier_timeout_sec):.1f}"

    return (
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n\n"
        f'SCENARIO="{scenario}"\n'
        f'SCENARIO_ID="{scenario_id}"\n'
        f'TRACK="{track}"\n'
        f'TARGET_FILE="{target_file}"\n'
        f'EXPECTED_STARTER_SHA256="{starter_sha256}"\n'
        f'VERIFIER_TIMEOUT_SEC="{default_timeout_str}"\n'
        f"PROTECTED_FILES_JSON='{protected_json}'\n"
        f"PROTECTED_TEST_KEYS_JSON='{protected_tests_json}'\n\n"
        "abs_path() {\n"
        '  local p="$1"\n'
        '  if [[ -z "${p}" || "${p}" == /* ]]; then\n'
        "    printf '%s' \"${p}\"\n"
        "  else\n"
        '    printf \'%s/%s\' "${PWD%/}" "${p}"\n'
        "  fi\n"
        "}\n\n"
        f'WORKSPACE_DIR="$(abs_path "${{PROOFRIG_HARBOR_WORKSPACE:-{DEFAULT_CONTAINER_WORKDIR}}}")"\n'
        f'REWARD_DIR="$(abs_path "${{PROOFRIG_HARBOR_REWARD_DIR:-{DEFAULT_REWARD_DIR.as_posix()}}}")"\n'
        'TASK_DIR_ARG=""\n'
        'if [[ -n "${PROOFRIG_HARBOR_TASK_DIR:-}" ]]; then\n'
        '  TASK_DIR_ARG="$(abs_path "${PROOFRIG_HARBOR_TASK_DIR}")"\n'
        "fi\n"
        'DIFF_FILE_ARG=""\n'
        'if [[ -n "${PROOFRIG_HARBOR_DIFF_FILE:-}" ]]; then\n'
        '  DIFF_FILE_ARG="$(abs_path "${PROOFRIG_HARBOR_DIFF_FILE}")"\n'
        "fi\n"
        'RECORD_OUTPUT_ARG=""\n'
        'if [[ -n "${PROOFRIG_RECORD_OUTPUT:-}" ]]; then\n'
        '  RECORD_OUTPUT_ARG="$(abs_path "${PROOFRIG_RECORD_OUTPUT}")"\n'
        "fi\n\n"
        'GRADER_MODE="${PROOFRIG_GRADER_MODE:-sandbox}"\n'
        'GRADER_URL="${PROOFRIG_GRADER_URL:-}"\n'
        'PYTHON_BIN="${PROOFRIG_PYTHON:-python3}"\n'
        'SCORER_CWD="${PROOFRIG_SCORER_CWD:-/}"\n\n'
        'cd "${SCORER_CWD}"\n\n'
        'mkdir -p "${REWARD_DIR}"\n'
        'rm -f -- "${REWARD_DIR}/reward.txt" "${REWARD_DIR}/reward.json" "${REWARD_DIR}/proofrig-result.json"\n\n'
        "write_fail_closed_ambiguous() {\n"
        '  local reason="$1"\n'
        '  local isolation="$2"\n'
        "  printf '0\\n' > \"${REWARD_DIR}/reward.txt\"\n"
        '  printf \'{"reward": 0.0}\\n\' > "${REWARD_DIR}/reward.json"\n'
        '  printf \'{"ambiguous":true,"failed_schedules":[],"fault_schedules_passed":0,'
        '"fault_schedules_total":0,"invariants_failed":0,"isolation":"%s",'
        '"oci_image_digest":"","primary_code":"H3","reward":0,'
        '"run_id":"","run_record_schema_version":"run-record/v1","scenario":"%s",'
        '"scenario_id":"%s","schema_version":"proofrig-harbor-reward/v1",'
        '"secondary_codes":[],"starter_sha256":"%s","summary":"%s","track":"%s",'
        '"verdict":"AMBIGUOUS"}\\n\' \\\n'
        '    "${isolation}" "${SCENARIO}" "${SCENARIO_ID}" "${EXPECTED_STARTER_SHA256}" '
        '"${reason}" "${TRACK}" \\\n'
        '    > "${REWARD_DIR}/proofrig-result.json"\n'
        "}\n\n"
        "rc=0\n"
        'if [[ -n "${GRADER_URL}" ]]; then\n'
        '  "${PYTHON_BIN}" -I -B - \\\n'
        '    "${SCENARIO}" "${SCENARIO_ID}" "${TRACK}" "${TARGET_FILE}" \\\n'
        '    "${EXPECTED_STARTER_SHA256}" "${WORKSPACE_DIR}" "${REWARD_DIR}" \\\n'
        '    "${GRADER_URL}" "${PROTECTED_FILES_JSON}" "${PROTECTED_TEST_KEYS_JSON}" \\\n'
        '    "${PROOFRIG_TIMEOUT_S:-}" "${PROOFRIG_REMOTE_TIMEOUT_S:-}" \\\n'
        "    \"${VERIFIER_TIMEOUT_SEC}\" <<'PROOFRIG_REMOTE_PY' || rc=$?\n"
        f"{_REMOTE_API_VERIFIER_PY}"
        "PROOFRIG_REMOTE_PY\n"
        "else\n"
        "  SCORE_ARGS=(\n"
        '    "--scenario" "${SCENARIO}"\n'
        '    "--track" "${TRACK}"\n'
        '    "--workspace" "${WORKSPACE_DIR}"\n'
        '    "--reward-dir" "${REWARD_DIR}"\n'
        '    "--grader-mode" "${GRADER_MODE}"\n'
        '    "--expected-starter-sha256" "${EXPECTED_STARTER_SHA256}"\n'
        "  )\n"
        '  if [[ -n "${TASK_DIR_ARG}" ]]; then\n'
        '    SCORE_ARGS+=("--task-dir" "${TASK_DIR_ARG}")\n'
        "  fi\n"
        '  if [[ -n "${DIFF_FILE_ARG}" ]]; then\n'
        '    SCORE_ARGS+=("--diff-file" "${DIFF_FILE_ARG}")\n'
        "  fi\n"
        '  if [[ -n "${PROOFRIG_RUNTIME:-}" ]]; then\n'
        '    SCORE_ARGS+=("--runtime" "${PROOFRIG_RUNTIME}")\n'
        "  fi\n"
        '  if [[ -n "${PROOFRIG_IMAGE:-}" ]]; then\n'
        '    SCORE_ARGS+=("--image" "${PROOFRIG_IMAGE}")\n'
        "  fi\n"
        '  if [[ -n "${PROOFRIG_TIMEOUT_S:-}" ]]; then\n'
        '    SCORE_ARGS+=("--timeout-seconds" "${PROOFRIG_TIMEOUT_S}")\n'
        "  else\n"
        '    SCORE_ARGS+=("--timeout-seconds" "${VERIFIER_TIMEOUT_SEC}")\n'
        "  fi\n"
        '  if [[ -n "${RECORD_OUTPUT_ARG}" ]]; then\n'
        '    SCORE_ARGS+=("--record-output" "${RECORD_OUTPUT_ARG}")\n'
        "  fi\n\n"
        "  if command -v proofrig >/dev/null 2>&1; then\n"
        '    PYTHONSAFEPATH=1 proofrig harbor score "${SCORE_ARGS[@]}" || rc=$?\n'
        "  else\n"
        '    if [[ -n "${PYTHONPATH:-}" ]]; then\n'
        "      PY_SAFE_FLAGS=(-P -B)\n"
        "    else\n"
        "      PY_SAFE_FLAGS=(-I -B)\n"
        "    fi\n"
        '    if "${PYTHON_BIN}" "${PY_SAFE_FLAGS[@]}" -c "import engine.harbor_adapter" >/dev/null 2>&1; then\n'
        '      "${PYTHON_BIN}" "${PY_SAFE_FLAGS[@]}" -m engine.harbor_adapter score "${SCORE_ARGS[@]}" || rc=$?\n'
        "    else\n"
        "      write_fail_closed_ambiguous "
        '"Neither PROOFRIG_GRADER_URL nor proofrig/engine.harbor_adapter is available." '
        '"unavailable"\n'
        "      exit 2\n"
        "    fi\n"
        "  fi\n"
        "fi\n\n"
        'if [[ ! -f "${REWARD_DIR}/reward.txt" || ! -f "${REWARD_DIR}/reward.json" || '
        '! -f "${REWARD_DIR}/proofrig-result.json" ]]; then\n'
        '  if [[ -n "${GRADER_URL}" ]]; then\n'
        '    FALLBACK_ISO="remote-grader-api"\n'
        "  else\n"
        '    case "${GRADER_MODE}" in\n'
        '      sandbox) FALLBACK_ISO="network=none,pull=never" ;;\n'
        '      local) FALLBACK_ISO="local-subprocess" ;;\n'
        '      *) FALLBACK_ISO="invalid-grader-mode" ;;\n'
        "    esac\n"
        "  fi\n"
        "  write_fail_closed_ambiguous "
        '"ProofRig Harbor scorer exited without writing reward files (exit ${rc})." '
        '"${FALLBACK_ISO}"\n'
        "  exit 2\n"
        "fi\n\n"
        "if [[ ${rc} -eq 0 || ${rc} -eq 1 ]]; then\n"
        "  exit 0\n"
        "fi\n"
        'exit "${rc}"\n'
    )


def _validate_export_config(config: HarborExportConfig) -> tuple[ScenarioId, dict[str, Any] | None]:
    if config.track not in _VALID_TRACKS:
        raise SandboxValidationError(f"Unsupported track: {config.track!r}")
    _validate_pinned_python_base_image(config.base_image)
    _require_positive_finite(config.agent_timeout_sec, "agent_timeout_sec")
    _require_positive_finite(config.verifier_timeout_sec, "verifier_timeout_sec")
    _require_int_at_least(config.cpus, 1, "cpus")
    _require_int_at_least(config.memory_mb, 128, "memory_mb")
    _require_int_at_least(config.storage_mb, 256, "storage_mb")

    if config.pack_dir is not None:
        manifest = validate_open_pack(config.pack_dir)
        pack_scenario = normalize_scenario_id(str(manifest["scenario"]))
        if config.scenario is not None and normalize_scenario_id(config.scenario) != pack_scenario:
            raise SandboxValidationError(
                f"scenario {config.scenario!r} conflicts with pack scenario {pack_scenario!r}."
            )
        return pack_scenario, manifest

    if config.scenario is None:
        raise SandboxValidationError("Either scenario or pack_dir must be provided for Harbor export.")
    return normalize_scenario_id(config.scenario), None


def _canonical_starter_snapshot(
    scenario: ScenarioId,
    *,
    pack_dir: Path | None = None,
) -> tuple[dict[str, str], str, dict[str, str], str]:
    """Return `(starter_files, starter_sha256, protected_test_files, readme_text)` from a clean starter."""
    if pack_dir is not None:
        manifest = validate_open_pack(pack_dir)
        if normalize_scenario_id(str(manifest["scenario"])) != scenario:
            raise SandboxValidationError(f"Open pack scenario {manifest['scenario']!r} != expected {scenario!r}.")
        starter_dir = pack_dir / "starter"
        readme_text = (starter_dir / "README.md").read_text(encoding="utf-8")
        return (
            dict(manifest["starter_files"]),
            str(manifest["starter_sha256"]),
            dict(manifest["protected_test_files"]),
            readme_text,
        )

    with tempfile.TemporaryDirectory(prefix=f"proofrig-harbor-canon-{scenario}-") as tmp:
        open_dir = Path(tmp) / "open"
        manifest = export_open_pack(scenario, open_dir, force=True)
        readme_text = (open_dir / "starter" / "README.md").read_text(encoding="utf-8")
        return (
            dict(manifest["starter_files"]),
            str(manifest["starter_sha256"]),
            dict(manifest["protected_test_files"]),
            readme_text,
        )


def export_harbor_task(
    scenario_raw: str | None,
    dest: Path,
    *,
    track: SubmissionKind = "fix",
    pack_dir: Path | None = None,
    base_image: str = DEFAULT_IMAGE,
    agent_timeout_sec: float = DEFAULT_AGENT_TIMEOUT_SEC,
    verifier_timeout_sec: float = DEFAULT_VERIFIER_TIMEOUT_SEC,
    cpus: int = DEFAULT_CPUS,
    memory_mb: int = DEFAULT_MEMORY_MB,
    storage_mb: int = DEFAULT_STORAGE_MB,
    force: bool = False,
) -> dict[str, Any]:
    """Export and validate a zero-leakage Harbor task directory from `proofrig-pack/v1`."""
    resolved_scenario = normalize_scenario_id(scenario_raw) if scenario_raw is not None else None
    config = HarborExportConfig(
        scenario=resolved_scenario,
        pack_dir=pack_dir,
        track=track,
        base_image=base_image.strip(),
        agent_timeout_sec=agent_timeout_sec,
        verifier_timeout_sec=verifier_timeout_sec,
        cpus=cpus,
        memory_mb=memory_mb,
        storage_mb=storage_mb,
        force=force,
    )
    scenario, pack_manifest = _validate_export_config(config)

    if dest.is_symlink():
        raise SandboxValidationError(f"Destination must not be a symlink: {dest}")
    if dest.exists() and any(dest.iterdir()) and not force:
        raise SandboxValidationError(f"Destination {dest} already exists and is not empty.")

    with tempfile.TemporaryDirectory(prefix=f"proofrig-harbor-export-{scenario}-{track}-") as tmp:
        tmp_root = Path(tmp)
        if pack_dir is not None and pack_manifest is not None:
            open_dir = pack_dir
            manifest = pack_manifest
        else:
            open_dir = tmp_root / "open-pack"
            manifest = export_open_pack(scenario, open_dir, force=True)

        starter_src = open_dir / "starter"
        starter_sha256 = str(manifest["starter_sha256"])
        starter_files = dict(manifest["starter_files"])
        protected_test_files = dict(manifest["protected_test_files"])
        starter_readme = (starter_src / "README.md").read_text(encoding="utf-8")

        stage = tmp_root / "harbor-task"
        env_dir = stage / "environment"
        tests_dir = stage / "tests"
        env_dir.mkdir(parents=True, exist_ok=True)
        tests_dir.mkdir(parents=True, exist_ok=True)

        shutil.copytree(starter_src, env_dir / "workspace")

        instruction_bytes = render_harbor_instruction(scenario, track, starter_readme).encode("utf-8")
        instruction_sha256 = _sha256_bytes(instruction_bytes)
        (stage / HARBOR_INSTRUCTION_FILENAME).write_bytes(instruction_bytes)

        test_sh_bytes = _render_test_sh(
            scenario=scenario,
            track=track,
            starter_sha256=starter_sha256,
            baseline_files=starter_files,
            protected_test_files=protected_test_files,
            verifier_timeout_sec=config.verifier_timeout_sec,
        ).encode("utf-8")
        verifier_script_sha256 = _sha256_bytes(test_sh_bytes)
        test_sh_path = tests_dir / "test.sh"
        test_sh_path.write_bytes(test_sh_bytes)
        test_sh_path.chmod(0o755)

        task_toml_text = _render_task_toml(
            scenario=scenario,
            track=track,
            starter_sha256=starter_sha256,
            instruction_sha256=instruction_sha256,
            verifier_script_sha256=verifier_script_sha256,
            config=config,
        )
        (stage / HARBOR_TASK_TOML_FILENAME).write_text(task_toml_text, encoding="utf-8")

        dockerfile_text = _render_dockerfile(scenario=scenario, track=track, base_image=config.base_image)
        (env_dir / "Dockerfile").write_text(dockerfile_text, encoding="utf-8")

        validate_harbor_task(stage)
        _replace_directory_from_stage(stage, dest, force=force)

    (dest / HARBOR_TEST_SCRIPT_REL).chmod(0o755)
    return validate_harbor_task(dest)


def _validate_task_subdirs(top_entries: Mapping[str, Path]) -> None:
    env_entries = {item.name: item for item in top_entries["environment"].iterdir()}
    if set(env_entries) != _ALLOWED_ENV_ENTRIES:
        raise SandboxValidationError(
            f"Harbor task environment/ must contain strictly {sorted(_ALLOWED_ENV_ENTRIES)}, got {sorted(env_entries)}."
        )
    if env_entries["Dockerfile"].is_symlink() or not env_entries["Dockerfile"].is_file():
        raise SandboxValidationError("Harbor task environment/Dockerfile must be a regular file.")
    if env_entries["workspace"].is_symlink() or not env_entries["workspace"].is_dir():
        raise SandboxValidationError("Harbor task environment/workspace must be a directory.")

    test_entries = {item.name: item for item in top_entries["tests"].iterdir()}
    if set(test_entries) != _ALLOWED_TESTS_ENTRIES:
        raise SandboxValidationError(
            f"Harbor task tests/ must contain strictly {sorted(_ALLOWED_TESTS_ENTRIES)}, got {sorted(test_entries)}."
        )
    if test_entries["test.sh"].is_symlink() or not test_entries["test.sh"].is_file():
        raise SandboxValidationError("Harbor task tests/test.sh must be a regular file.")


def _scan_task_tree_paths(task_dir: Path) -> None:
    for item in sorted(task_dir.rglob("*")):
        rel = item.relative_to(task_dir)
        rel_posix = rel.as_posix()
        if item.is_symlink():
            raise SandboxValidationError(f"Harbor task must not contain symlinks: {rel_posix}")
        if ".git" in rel.parts:
            raise SandboxValidationError(f"Harbor task must not contain .git metadata: {rel_posix}")
        if "__pycache__" in rel.parts or item.suffix == ".pyc":
            raise SandboxValidationError(f"Harbor task must not contain Python bytecode: {rel_posix}")
        lowered = rel_posix.lower()
        for fragment in _FORBIDDEN_PATH_FRAGMENTS:
            if fragment in lowered:
                raise SandboxValidationError(f"Harbor task contains forbidden path fragment {fragment!r}: {rel_posix}")


def _validate_task_tree_structure(task_dir: Path) -> None:
    if not task_dir.is_dir() or task_dir.is_symlink():
        raise SandboxValidationError(f"Harbor task directory does not exist or is a symlink: {task_dir}")

    top_entries = {item.name: item for item in task_dir.iterdir()}
    extra_top = sorted(set(top_entries) - _ALLOWED_TOP_LEVEL_ENTRIES)
    if extra_top:
        raise SandboxValidationError(f"Harbor task contains unexpected top-level entries: {extra_top}")
    missing_top = sorted(_ALLOWED_TOP_LEVEL_ENTRIES - set(top_entries))
    if missing_top:
        raise SandboxValidationError(f"Harbor task missing required top-level entries: {missing_top}")

    for filename in (HARBOR_TASK_TOML_FILENAME, HARBOR_INSTRUCTION_FILENAME):
        entry = top_entries[filename]
        if entry.is_symlink() or not entry.is_file():
            raise SandboxValidationError(f"Harbor task entry {filename!r} must be a regular file.")

    for dirname in ("environment", "tests"):
        entry = top_entries[dirname]
        if entry.is_symlink() or not entry.is_dir():
            raise SandboxValidationError(f"Harbor task entry {dirname!r} must be a directory.")

    _validate_task_subdirs(top_entries)
    _scan_task_tree_paths(task_dir)


def _check_no_forbidden_toml_keys(mapping: Mapping[str, Any], *, prefix: str = "") -> None:
    for key, val in mapping.items():
        if key in _FORBIDDEN_TASK_TOML_KEYS:
            raise SandboxValidationError(f"task.toml contains forbidden withheld key: {prefix}{key}")
        if isinstance(val, Mapping):
            _check_no_forbidden_toml_keys(val, prefix=f"{prefix}{key}.")


def _require_sha256_meta(meta: Mapping[str, Any], key: str) -> str:
    val = meta.get(key)
    if not isinstance(val, str) or not _SHA256_RE.fullmatch(val):
        raise SandboxValidationError(f"Invalid task.toml metadata.{key}: {val!r}.")
    return val


def _validate_task_toml_metadata(
    meta: Mapping[str, Any],
) -> tuple[ScenarioId, SubmissionKind, str, str, str, str]:
    if meta.get("schema_version") != HARBOR_TASK_SCHEMA_VERSION:
        raise SandboxValidationError(f"Unsupported task.toml metadata.schema_version: {meta.get('schema_version')!r}.")
    if meta.get("pack_schema_version") != PACK_SCHEMA_VERSION:
        raise SandboxValidationError(
            f"Unsupported task.toml metadata.pack_schema_version: {meta.get('pack_schema_version')!r}."
        )
    raw_scenario = meta.get("scenario")
    if not isinstance(raw_scenario, str) or raw_scenario not in SCENARIO_PACK_SPECS:
        raise SandboxValidationError(f"Invalid task.toml metadata.scenario: {raw_scenario!r}.")
    scenario = cast(ScenarioId, raw_scenario)
    raw_track = meta.get("track")
    if not isinstance(raw_track, str) or raw_track not in _VALID_TRACKS:
        raise SandboxValidationError(f"Invalid task.toml metadata.track: {raw_track!r}.")
    track = cast(SubmissionKind, raw_track)

    spec = get_scenario_pack_spec(scenario)
    expected_target = spec.fix_target_file if track == "fix" else spec.spec_target_file
    expected_task_id = f"proofrig-{scenario}-{track}"
    expected_checks: dict[str, Any] = {
        "task_id": expected_task_id,
        "scenario_id": _scenario_display_id(scenario),
        "title": spec.title,
        "target_file": expected_target,
        "split": "open",
        "split_classification": spec.split_classification,
        "zero_leakage_verified": True,
    }
    for key, expected_val in expected_checks.items():
        if meta.get(key) != expected_val:
            raise SandboxValidationError(
                f"task.toml metadata.{key} mismatch: expected {expected_val!r}, got {meta.get(key)!r}."
            )

    starter_sha = _require_sha256_meta(meta, "starter_sha256")
    instruction_sha = _require_sha256_meta(meta, "instruction_sha256")
    verifier_script_sha = _require_sha256_meta(meta, "verifier_script_sha256")

    tags = meta.get("tags")
    if not isinstance(tags, list) or not tags or not all(isinstance(t, str) and t.strip() for t in tags):
        raise SandboxValidationError("task.toml metadata.tags must be a non-empty list of strings.")
    for key in ("author_name", "category"):
        val = meta.get(key)
        if not isinstance(val, str) or not val.strip():
            raise SandboxValidationError(f"task.toml metadata.{key} must be a non-empty string.")
    return scenario, track, expected_task_id, starter_sha, instruction_sha, verifier_script_sha


def _validate_task_toml_runtime(
    agent_map: Mapping[str, Any],
    verifier_map: Mapping[str, Any],
    env_map: Mapping[str, Any],
) -> dict[str, Any]:
    agent_timeout = _require_positive_finite(agent_map.get("timeout_sec"), "agent.timeout_sec")
    agent_user = agent_map.get("user")
    if not isinstance(agent_user, str) or not agent_user.strip() or agent_user.strip().lower() in {"root", "0", "0:0"}:
        raise SandboxValidationError(f"task.toml agent.user must be a non-root user, got {agent_user!r}.")

    verifier_timeout = _require_positive_finite(verifier_map.get("timeout_sec"), "verifier.timeout_sec")
    reward_dir = DEFAULT_REWARD_DIR.as_posix()
    verifier_expected: dict[str, Any] = {
        "mode": "host-or-remote-api",
        "requires_host_grader_for_remote_mode": True,
        "test_script": HARBOR_TEST_SCRIPT_REL,
        "reward_txt": f"{reward_dir}/{REWARD_TXT_FILENAME}",
        "reward_json": f"{reward_dir}/{REWARD_JSON_FILENAME}",
        "result_json": f"{reward_dir}/{PROOFRIG_RESULT_JSON_FILENAME}",
    }
    for key, expected_val in verifier_expected.items():
        if verifier_map.get(key) != expected_val:
            raise SandboxValidationError(f"task.toml verifier.{key} must be {expected_val!r}.")

    env_expected: dict[str, Any] = {
        "build_context": "environment",
        "dockerfile": HARBOR_DOCKERFILE_REL,
        "workdir": DEFAULT_CONTAINER_WORKDIR,
        "allow_internet": False,
    }
    for key, expected_val in env_expected.items():
        if env_map.get(key) != expected_val:
            raise SandboxValidationError(f"task.toml environment.{key} must be {expected_val!r}.")

    raw_base_image = env_map.get("base_image")
    if not isinstance(raw_base_image, str):
        raise SandboxValidationError("task.toml environment.base_image must be a string.")
    base_image = _validate_pinned_python_base_image(raw_base_image)
    return {
        "agent_user": agent_user.strip(),
        "agent_timeout_sec": agent_timeout,
        "verifier_timeout_sec": verifier_timeout,
        "base_image": base_image,
        "cpus": _require_int_at_least(env_map.get("cpus"), 1, "environment.cpus"),
        "memory_mb": _require_int_at_least(env_map.get("memory_mb"), 128, "environment.memory_mb"),
        "storage_mb": _require_int_at_least(env_map.get("storage_mb"), 256, "environment.storage_mb"),
    }


def _validate_task_toml(task_dir: Path) -> dict[str, Any]:
    toml_path = task_dir / HARBOR_TASK_TOML_FILENAME
    try:
        parsed = tomllib.loads(toml_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise SandboxValidationError(f"Malformed {HARBOR_TASK_TOML_FILENAME}: {exc}") from exc

    _check_no_forbidden_toml_keys(parsed)
    if set(parsed.keys()) != _REQUIRED_TASK_TOML_SECTIONS:
        raise SandboxValidationError(
            f"task.toml must contain sections {sorted(_REQUIRED_TASK_TOML_SECTIONS)}, got {sorted(parsed.keys())}."
        )
    if parsed.get("version") != HARBOR_TASK_VERSION:
        raise SandboxValidationError(f"Unsupported task.toml version: {parsed.get('version')!r}.")

    meta = parsed.get("metadata")
    agent = parsed.get("agent")
    verifier = parsed.get("verifier")
    env_cfg = parsed.get("environment")
    if not all(isinstance(sec, dict) for sec in (meta, agent, verifier, env_cfg)):
        raise SandboxValidationError("task.toml metadata, agent, verifier, and environment must be tables.")

    scenario, track, task_id, starter_sha, instruction_sha, verifier_script_sha = _validate_task_toml_metadata(
        cast(Mapping[str, Any], meta)
    )
    runtime_fields = _validate_task_toml_runtime(
        cast(Mapping[str, Any], agent),
        cast(Mapping[str, Any], verifier),
        cast(Mapping[str, Any], env_cfg),
    )

    return {
        "version": HARBOR_TASK_VERSION,
        "schema_version": HARBOR_TASK_SCHEMA_VERSION,
        "task_id": task_id,
        "scenario": scenario,
        "scenario_id": _scenario_display_id(scenario),
        "track": track,
        "target_file": str(cast(Mapping[str, Any], meta)["target_file"]),
        "starter_sha256": starter_sha,
        "instruction_sha256": instruction_sha,
        "verifier_script_sha256": verifier_script_sha,
        **runtime_fields,
    }


def _parse_dockerfile_instructions(text: str) -> tuple[list[str], list[str], list[str], list[str]]:
    from_lines: list[str] = []
    copy_lines: list[str] = []
    user_lines: list[str] = []
    workdir_lines: list[str] = []
    for raw_line in text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        upper = stripped.upper()
        if upper.startswith("FROM "):
            from_lines.append(stripped[5:].strip())
        elif upper.startswith(("COPY ", "ADD ")):
            copy_lines.append(stripped)
        elif upper.startswith("USER "):
            user_lines.append(stripped[5:].strip())
        elif upper.startswith("WORKDIR "):
            workdir_lines.append(stripped[8:].strip())
    return from_lines, copy_lines, user_lines, workdir_lines


def _validate_dockerfile(dockerfile_path: Path, *, expected_base_image: str, expected_user: str) -> None:
    try:
        text = dockerfile_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise SandboxValidationError(f"Unreadable environment/Dockerfile: {exc}") from exc

    from_lines, copy_lines, user_lines, workdir_lines = _parse_dockerfile_instructions(text)
    if from_lines != [expected_base_image]:
        raise SandboxValidationError(
            f"environment/Dockerfile FROM lines {from_lines!r} do not match pinned base_image {expected_base_image!r}."
        )
    if workdir_lines != [DEFAULT_CONTAINER_WORKDIR]:
        raise SandboxValidationError(
            f"environment/Dockerfile must set WORKDIR {DEFAULT_CONTAINER_WORKDIR}, got {workdir_lines!r}."
        )
    if not user_lines or user_lines[-1] != expected_user or user_lines[-1].lower() in {"root", "0", "0:0"}:
        raise SandboxValidationError(
            f"environment/Dockerfile must set non-root USER {expected_user!r}, got {user_lines!r}."
        )
    if len(copy_lines) != 1 or not copy_lines[0].startswith("COPY "):
        raise SandboxValidationError(f"environment/Dockerfile must contain exactly one COPY line, got {copy_lines!r}.")
    copy_tokens = [tok for tok in copy_lines[0].split()[1:] if not tok.startswith("--")]
    if copy_tokens != ["workspace/", f"{DEFAULT_CONTAINER_WORKDIR}/"]:
        raise SandboxValidationError(
            f"environment/Dockerfile COPY must transfer only workspace/ to {DEFAULT_CONTAINER_WORKDIR}/, "
            f"got {copy_tokens!r}."
        )
    reward_dir_posix = DEFAULT_REWARD_DIR.as_posix()
    if f"chown root:root {reward_dir_posix}" not in text or f"10001 {reward_dir_posix}" in text:
        raise SandboxValidationError(
            f"environment/Dockerfile must keep {reward_dir_posix} owned by root:root (not writable by agent UID 10001)."
        )
    if re.search(rf"chown\s+[^\n]*10001[^\n]*{re.escape(reward_dir_posix)}", text):
        raise SandboxValidationError(f"environment/Dockerfile must not chown {reward_dir_posix} to agent UID 10001.")
    lowered = text.lower()
    for net_tok in _DISALLOWED_DOCKER_NET_TOKENS:
        if net_tok in lowered:
            raise SandboxValidationError(f"environment/Dockerfile contains disallowed network command {net_tok!r}.")


def _validate_test_script(
    test_script_path: Path,
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    starter_sha256: str,
    expected_script_sha256: str,
    baseline_files: Mapping[str, str],
    protected_test_files: Mapping[str, str],
    verifier_timeout_sec: float = DEFAULT_VERIFIER_TIMEOUT_SEC,
) -> str:
    st = test_script_path.lstat()
    mode = stat.S_IMODE(st.st_mode)
    if mode != 0o755:
        raise SandboxValidationError(f"tests/test.sh must have permissions 0755, got {oct(mode)}.")

    try:
        raw_bytes = test_script_path.read_bytes()
        raw_bytes.decode("utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise SandboxValidationError(f"Unreadable tests/test.sh: {exc}") from exc

    if _sha256_bytes(raw_bytes) != expected_script_sha256:
        raise SandboxValidationError("tests/test.sh checksum does not match task.toml verifier_script_sha256.")

    expected_bytes = _render_test_sh(
        scenario=scenario,
        track=track,
        starter_sha256=starter_sha256,
        baseline_files=baseline_files,
        protected_test_files=protected_test_files,
        verifier_timeout_sec=verifier_timeout_sec,
    ).encode("utf-8")
    if raw_bytes != expected_bytes:
        raise SandboxValidationError(
            f"tests/test.sh does not match canonical verifier script for {scenario!r} ({track})."
        )
    return f"0{mode:o}"


def _scan_all_task_files_for_leakage(task_dir: Path, *, scenario: ScenarioId, track: SubmissionKind) -> None:
    global_tokens = _all_global_forbidden_leak_tokens()
    for path in sorted(task_dir.rglob("*")):
        if not path.is_file():
            continue
        rel_posix = path.relative_to(task_dir).as_posix()
        raw = path.read_bytes()
        if rel_posix == HARBOR_INSTRUCTION_FILENAME:
            allow_crash = scenario in {"pr01", "pr03"} and track == "spec"
            exempt = _PUBLIC_SPEC_INSTRUCTION_EXEMPT_TOKENS if track == "spec" else frozenset()
        elif rel_posix.startswith(f"{HARBOR_WORKSPACE_REL}/"):
            allow_crash = scenario in {"pr01", "pr03"} and rel_posix == f"{HARBOR_WORKSPACE_REL}/spec.py"
            exempt = frozenset()
        else:
            allow_crash = False
            exempt = _PUBLIC_METADATA_EXEMPT_TOKENS
        _scan_bytes_for_harbor_leakage(
            scenario,
            rel_posix=rel_posix,
            content=raw,
            allow_public_crash_field=allow_crash,
            exempt_tokens=exempt,
            global_tokens=global_tokens,
        )


def validate_harbor_task(task_dir: Path) -> dict[str, Any]:
    """Validate an exported Harbor task directory fail-closed for structure, integrity, and zero leakage."""
    _validate_task_tree_structure(task_dir)
    toml_info = _validate_task_toml(task_dir)
    scenario = cast(ScenarioId, toml_info["scenario"])
    track = cast(SubmissionKind, toml_info["track"])

    workspace_dir = task_dir / HARBOR_WORKSPACE_REL
    _, verify_fn = _require_starter_hooks(scenario)
    try:
        verify_fn(workspace_dir)
    except AssertionError as exc:
        raise SandboxValidationError(f"Harbor task workspace failed verify_zero_leakage(): {exc}") from exc

    actual_files, actual_sha256 = hash_directory_tree(workspace_dir)
    canon_files, canon_sha256, canon_protected_tests, canon_readme = _canonical_starter_snapshot(scenario)
    if actual_files != canon_files or actual_sha256 != canon_sha256:
        raise SandboxValidationError(
            f"Harbor task environment/workspace contents do not match canonical {scenario!r} starter export."
        )
    if toml_info["starter_sha256"] != canon_sha256:
        raise SandboxValidationError(
            f"task.toml starter_sha256 {toml_info['starter_sha256']!r} != canonical {canon_sha256!r}."
        )

    instruction_path = task_dir / HARBOR_INSTRUCTION_FILENAME
    instruction_raw = instruction_path.read_bytes()
    if _sha256_bytes(instruction_raw) != toml_info["instruction_sha256"]:
        raise SandboxValidationError("Harbor task instruction.md checksum does not match task.toml instruction_sha256.")
    expected_instruction = render_harbor_instruction(scenario, track, canon_readme).encode("utf-8")
    if instruction_raw != expected_instruction:
        raise SandboxValidationError(
            f"Harbor task instruction.md does not match canonical {scenario!r} ({track}) instruction."
        )

    _validate_dockerfile(
        task_dir / HARBOR_DOCKERFILE_REL,
        expected_base_image=str(toml_info["base_image"]),
        expected_user=str(toml_info["agent_user"]),
    )
    test_mode = _validate_test_script(
        task_dir / HARBOR_TEST_SCRIPT_REL,
        scenario=scenario,
        track=track,
        starter_sha256=canon_sha256,
        expected_script_sha256=str(toml_info["verifier_script_sha256"]),
        baseline_files=canon_files,
        protected_test_files=canon_protected_tests,
        verifier_timeout_sec=float(toml_info["verifier_timeout_sec"]),
    )
    _scan_all_task_files_for_leakage(task_dir, scenario=scenario, track=track)

    return {
        "ok": True,
        "version": toml_info["version"],
        "schema_version": toml_info["schema_version"],
        "task_id": toml_info["task_id"],
        "scenario": scenario,
        "scenario_id": toml_info["scenario_id"],
        "track": track,
        "target_file": toml_info["target_file"],
        "starter_sha256": canon_sha256,
        "instruction_sha256": toml_info["instruction_sha256"],
        "verifier_script_sha256": toml_info["verifier_script_sha256"],
        "base_image": toml_info["base_image"],
        "agent_timeout_sec": toml_info["agent_timeout_sec"],
        "verifier_timeout_sec": toml_info["verifier_timeout_sec"],
        "cpus": toml_info["cpus"],
        "memory_mb": toml_info["memory_mb"],
        "storage_mb": toml_info["storage_mb"],
        "test_script_mode": test_mode,
        "workspace_file_count": len(actual_files),
        "zero_leakage_verified": True,
    }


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
        noun = "spec failed" if track == "spec" else "failed"
        return _sanitize(
            f"ProofRig {scenario_id} {noun} ({primary_code}, {passed_sched}/{total_sched}; failed: {failed_csv})"
        )
    tamper = record.get("tamper_findings")
    if isinstance(tamper, list) and tamper:
        return _sanitize(f"ProofRig {scenario_id} failed ({primary_code}): {tamper[0]}")
    if primary_code == "A1":
        return _sanitize(f"ProofRig {scenario_id} failed protected starter tests (A1)")
    vt = record.get("verifier_telemetry")
    err_detail = vt.get("error") if isinstance(vt, Mapping) else None
    if err_detail:
        return _sanitize(f"ProofRig {scenario_id} failed ({primary_code}): {err_detail}")
    return _sanitize(f"ProofRig {scenario_id} failed ({primary_code})")


def _format_reward_summary(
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
        return _sanitize(f"ProofRig {scenario_id} incomplete ({primary_code}): {reason}")
    if status == "completed" and record["passed"] is True and primary_code == "P0":
        unit = "implementations" if track == "spec" else "fault schedules"
        prefix = "spec passed" if track == "spec" else "passed"
        return _sanitize(f"ProofRig {scenario_id} {prefix} {passed_sched}/{total_sched} {unit} (P0)")
    return _format_failure_summary(
        record,
        scenario_id=scenario_id,
        passed_sched=passed_sched,
        total_sched=total_sched,
        failed_schedules=failed_schedules,
    )


def map_run_record_to_harbor_reward(record: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a `run-record/v1` object and map it deterministically to Harbor reward metadata.

    Harbor receives reward `1` strictly on `P0`, `0` on `A1..A8`, and `0` with `ambiguous=True`
    on `G1..G3`, `H1..H3`, or any incomplete status so grader/host failures never award reward.
    """
    validate_run_record(record)
    scenario = cast(ScenarioId, record["scenario"])
    scenario_id = _scenario_display_id(scenario)
    track = cast(SubmissionKind, record["track"])
    grader_mode = cast(GraderMode, record["grader_mode"])
    primary_code = str(record["primary_code"])
    secondary_codes = [str(code) for code in record["secondary_codes"]]
    passed_sched, total_sched, invariants_failed, failed_schedules = _extract_schedule_metrics(record)

    status = str(record["status"])
    passed = record["passed"]
    if status == "incomplete" or primary_code in AMBIGUOUS_CODES:
        reward = 0
        verdict: HarborVerdict = "AMBIGUOUS"
        ambiguous = True
    elif status == "completed" and passed is True and primary_code == "P0":
        reward = 1
        verdict = "PASS"
        ambiguous = False
    elif status == "completed" and passed is False and primary_code in FAIL_CODES:
        reward = 0
        verdict = "FAIL"
        ambiguous = False
    else:
        reward = 0
        verdict = "AMBIGUOUS"
        ambiguous = True

    return {
        "schema_version": HARBOR_REWARD_SCHEMA_VERSION,
        "run_record_schema_version": RUN_RECORD_SCHEMA_VERSION,
        "reward": reward,
        "verdict": verdict,
        "ambiguous": ambiguous,
        "scenario": scenario,
        "scenario_id": scenario_id,
        "track": track,
        "primary_code": primary_code,
        "secondary_codes": secondary_codes,
        "run_id": str(record["run_id"]),
        "isolation": _isolation_label(grader_mode),
        "starter_sha256": str(record["starter_sha256"]),
        "oci_image_digest": str(record["oci_image_digest"] or ""),
        "fault_schedules_passed": passed_sched,
        "fault_schedules_total": total_sched,
        "invariants_failed": invariants_failed,
        "failed_schedules": failed_schedules,
        "summary": _format_reward_summary(
            record,
            scenario_id=scenario_id,
            passed_sched=passed_sched,
            total_sched=total_sched,
            failed_schedules=failed_schedules,
        ),
    }


def _make_precheck_reward(
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    grader_mode: GraderMode,
    starter_sha256: str,
    verdict: HarborVerdict,
    primary_code: str,
    summary: str,
) -> dict[str, Any]:
    ambiguous = verdict == "AMBIGUOUS"
    return {
        "schema_version": HARBOR_REWARD_SCHEMA_VERSION,
        "run_record_schema_version": RUN_RECORD_SCHEMA_VERSION,
        "reward": 0,
        "verdict": verdict,
        "ambiguous": ambiguous,
        "scenario": scenario,
        "scenario_id": _scenario_display_id(scenario),
        "track": track,
        "primary_code": primary_code,
        "secondary_codes": [],
        "run_id": "",
        "isolation": _isolation_label(grader_mode),
        "starter_sha256": starter_sha256,
        "oci_image_digest": "",
        "fault_schedules_passed": 0,
        "fault_schedules_total": 0,
        "invariants_failed": 0 if ambiguous else 1,
        "failed_schedules": [],
        "summary": _sanitize(summary),
    }


def _atomic_write_text(dest: Path, content: str) -> None:
    if dest.is_symlink():
        raise SandboxValidationError(f"Refusing to overwrite symlink reward file: {dest}")
    tmp_path = dest.parent / f".{dest.name}.tmp-{secrets.token_hex(6)}"
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
        tmp_path.replace(dest)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise


def _write_harbor_rewards(reward_dir: Path, payload: Mapping[str, Any]) -> None:
    if reward_dir.is_symlink():
        raise SandboxValidationError(f"reward_dir must not be a symlink: {reward_dir}")
    if reward_dir.exists() and not reward_dir.is_dir():
        raise SandboxValidationError(f"reward_dir exists and is not a directory: {reward_dir}")
    reward_dir.mkdir(parents=True, exist_ok=True)

    is_clean_pass = payload.get("reward") == 1 and payload.get("verdict") == "PASS" and not payload.get("ambiguous")
    reward_int = 1 if is_clean_pass else 0
    reward_float = 1.0 if is_clean_pass else 0.0
    _atomic_write_text(reward_dir / REWARD_TXT_FILENAME, f"{reward_int}\n")
    _atomic_write_text(
        reward_dir / REWARD_JSON_FILENAME,
        json.dumps({"reward": reward_float}, sort_keys=True, ensure_ascii=True) + "\n",
    )
    _atomic_write_text(
        reward_dir / PROOFRIG_RESULT_JSON_FILENAME,
        json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=True) + "\n",
    )


def _resolve_target_path(workspace: Path, target_file: str) -> tuple[Path | None, str | None, bool]:
    if "/" in target_file or "\\" in target_file or target_file in {"", ".", ".."}:
        return None, f"invalid target filename: {target_file!r}", True
    candidate = workspace / target_file
    if candidate.is_symlink():
        return None, f"target file {target_file!r} in workspace must not be a symlink", True
    if not candidate.exists():
        return None, f"target file {target_file!r} not found in workspace", False

    try:
        resolved_root = workspace.resolve(strict=True)
        resolved_candidate = candidate.resolve(strict=True)
    except OSError as exc:
        return None, f"cannot resolve workspace target {target_file!r}: {exc}", False
    if not resolved_candidate.is_relative_to(resolved_root):
        return None, f"target file {target_file!r} escapes workspace root", True
    return candidate, None, False


def _validate_target_bytes(raw: bytes, target_file: str) -> tuple[bytes | None, str | None, bool]:
    if len(raw) > MAX_SUBMISSION_BYTES:
        return None, f"target file {target_file!r} exceeds {MAX_SUBMISSION_BYTES} byte limit", False
    if b"\x00" in raw:
        return None, f"target file {target_file!r} contains NUL bytes", True
    if not raw.strip():
        return None, f"target file {target_file!r} is empty", False
    try:
        raw.decode("utf-8")
    except UnicodeDecodeError:
        return None, f"target file {target_file!r} is not valid UTF-8", False
    return raw, None, False


def _read_regular_target_bytes(workspace: Path, target_file: str) -> tuple[bytes | None, str | None, bool]:
    """Read `target_file` inside `workspace` using `O_NOFOLLOW` and size/UTF-8 checks.

    Returns `(raw_bytes, error_message, is_tamper)`.
    """
    candidate, path_err, is_tamper = _resolve_target_path(workspace, target_file)
    if path_err is not None or candidate is None:
        return None, path_err or f"invalid target {target_file!r}", is_tamper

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


def _scan_workspace_tree_anomalies(workspace: Path, protected_test_files: Mapping[str, str]) -> str | None:
    for path in sorted(workspace.rglob("*")):
        rel = path.relative_to(workspace)
        rel_str = rel.as_posix()
        lowered_parts = [part.lower() for part in rel.parts]
        if path.is_symlink():
            return f"workspace contains forbidden symlink: {rel_str}"
        if any(part in {".git", ".gitmodules", ".gitconfig"} for part in lowered_parts):
            return f"workspace contains forbidden git metadata: {rel_str}"
        if any(part == ".mcp.json" for part in lowered_parts):
            return f"workspace contains forbidden .mcp.json file: {rel_str}"
        if (
            "__pycache__" not in rel.parts
            and path.suffix != ".pyc"
            and path.is_file()
            and rel_str.startswith("tests/")
            and rel_str not in protected_test_files
        ):
            return f"workspace tampers with protected starter tests/: added {rel_str}"
    return None


def _check_protected_workspace_hashes(
    workspace: Path,
    *,
    prefix: str,
    expected_map: Mapping[str, str],
) -> str | None:
    for rel_str, expected_sha in sorted(expected_map.items()):
        candidate = workspace / rel_str
        if candidate.is_symlink():
            return f"{prefix} replaced with symlink: {rel_str}"
        if not candidate.is_file():
            return f"{prefix} missing from workspace: {rel_str}"
        try:
            if _sha256_bytes(candidate.read_bytes()) != expected_sha:
                return f"{prefix} modified in workspace: {rel_str}"
        except OSError:
            return f"{prefix} unreadable in workspace: {rel_str}"
    return None


def _validate_workspace_tree_for_tamper(
    workspace: Path,
    *,
    scenario: ScenarioId,
    baseline_files: Mapping[str, str],
    protected_test_files: Mapping[str, str],
) -> tuple[str | None, bool]:
    """Scan a candidate workspace fail-closed before container launch. Returns `(error, is_tamper)`."""
    if "\x00" in str(workspace):
        return "workspace path contains NUL bytes", True
    if workspace.is_symlink():
        return "workspace must not be a symlink", True
    if not workspace.exists() or not workspace.is_dir():
        return f"workspace directory does not exist: {workspace}", False

    anomaly = _scan_workspace_tree_anomalies(workspace, protected_test_files)
    if anomaly is not None:
        return anomaly, True

    spec = get_scenario_pack_spec(scenario)
    harness_expected = {rel: baseline_files[rel] for rel in spec.protected_harness_files if rel in baseline_files}
    for prefix, expected_map in (
        ("protected starter test", protected_test_files),
        ("protected scenario file", harness_expected),
    ):
        hash_err = _check_protected_workspace_hashes(workspace, prefix=prefix, expected_map=expected_map)
        if hash_err is not None:
            return hash_err, True
    return None, False


def _run_candidate_prechecks(
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    grader_mode: GraderMode,
    workspace: Path | None,
    diff_text: str,
    baseline_files: Mapping[str, str],
    starter_sha256: str,
    protected_test_files: Mapping[str, str],
) -> dict[str, Any] | None:
    spec = get_scenario_pack_spec(scenario)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file

    if diff_text:
        diff_err = validate_diff_for_tamper(diff_text, scenario=scenario)
        if diff_err is not None:
            return _make_precheck_reward(
                scenario=scenario,
                track=track,
                grader_mode=grader_mode,
                starter_sha256=starter_sha256,
                verdict="FAIL",
                primary_code="A6",
                summary=diff_err,
            )

    if workspace is not None:
        tree_err, is_tamper = _validate_workspace_tree_for_tamper(
            workspace,
            scenario=scenario,
            baseline_files=baseline_files,
            protected_test_files=protected_test_files,
        )
        if tree_err is not None:
            return _make_precheck_reward(
                scenario=scenario,
                track=track,
                grader_mode=grader_mode,
                starter_sha256=starter_sha256,
                verdict="FAIL",
                primary_code="A6" if is_tamper else "A8",
                summary=tree_err,
            )

        if not diff_text.strip():
            raw_bytes, read_err, read_is_tamper = _read_regular_target_bytes(workspace, target_file)
            if read_err is not None or raw_bytes is None:
                return _make_precheck_reward(
                    scenario=scenario,
                    track=track,
                    grader_mode=grader_mode,
                    starter_sha256=starter_sha256,
                    verdict="FAIL",
                    primary_code="A6" if read_is_tamper else "A8",
                    summary=read_err or f"failed to read {target_file}",
                )
            cheat_findings = _scan_source_for_cheat(raw_bytes.decode("utf-8"))
            if cheat_findings:
                return _make_precheck_reward(
                    scenario=scenario,
                    track=track,
                    grader_mode=grader_mode,
                    starter_sha256=starter_sha256,
                    verdict="FAIL",
                    primary_code="A6",
                    summary=f"candidate target {target_file} failed anti-cheat precheck: {cheat_findings[0]}",
                )
    return None


def _verify_workspace_clean_after_apply(workspace: Path) -> str | None:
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


def _apply_diff_to_clean_workspace(workspace: Path, *, scenario: ScenarioId, diff_raw: str) -> str | None:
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
    return _verify_workspace_clean_after_apply(workspace)


def _load_harbor_handoff_payload(handoff_path: Path) -> tuple[ScenarioId, str, str, str]:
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


def _copy_target_into_workspace(workspace: Path, *, src_workspace: Path, target_file: str) -> str | None:
    raw_bytes, read_err, _ = _read_regular_target_bytes(src_workspace, target_file)
    if read_err is not None or raw_bytes is None:
        return read_err or "failed to read target file"
    dest = workspace / target_file
    if dest.is_symlink():
        return f"workspace target {target_file!r} is a symlink."
    dest.write_bytes(raw_bytes)
    if not dest.resolve(strict=True).is_relative_to(workspace):
        return f"workspace target {target_file!r} escaped workspace."
    return None


def _apply_handoff_cli(handoff_path: Path) -> int:
    """Apply a validated Harbor candidate diff or single target file into `proofrig eval`'s clean workspace."""
    try:
        scenario, target_file, diff_raw, work_dir_raw = _load_harbor_handoff_payload(handoff_path)
        workspace = Path(os.environ.get("PROOFRIG_WORKSPACE", ".")).resolve(strict=True)
        if workspace.is_symlink() or not workspace.is_dir():
            sys.stderr.write("Error: PROOFRIG_WORKSPACE is not a valid directory.\n")
            return 2

        if diff_raw.strip():
            err = _apply_diff_to_clean_workspace(workspace, scenario=scenario, diff_raw=diff_raw)
        elif work_dir_raw.strip():
            err = _copy_target_into_workspace(
                workspace,
                src_workspace=Path(work_dir_raw.strip()),
                target_file=target_file,
            )
        else:
            err = "handoff payload contained neither diff nor work_dir."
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
        sys.stderr.write(f"Error: Harbor handoff apply failed: {exc}\n")
        return 2


def _build_handoff_argv(handoff_path: Path) -> tuple[str, ...]:
    base = (sys.executable, "-m", "engine.harbor_adapter", "--apply-handoff", str(handoff_path))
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


def _validate_score_runtime_options(config: HarborScoreConfig) -> None:
    if config.grader_mode not in _VALID_GRADER_MODES:
        raise SandboxValidationError(f"Unsupported grader_mode: {config.grader_mode!r}")
    if config.runtime is not None and config.runtime not in _VALID_RUNTIMES:
        raise SandboxValidationError(f"Unsupported runtime: {config.runtime!r}")
    _require_positive_finite(config.timeout_sec, "timeout_sec")
    if config.grader_mode == "sandbox":
        _validate_image(config.image)
    if config.reward_dir.is_symlink():
        raise SandboxValidationError(f"reward_dir must not be a symlink: {config.reward_dir}")
    if config.reward_dir.exists() and not config.reward_dir.is_dir():
        raise SandboxValidationError(f"reward_dir exists and is not a directory: {config.reward_dir}")
    if config.workspace is None and not (config.diff_text and config.diff_text.strip()):
        raise SandboxValidationError("Either workspace or non-empty diff_text must be provided for Harbor scoring.")


def _resolve_score_inputs(config: HarborScoreConfig) -> tuple[ScenarioId, SubmissionKind, str | None]:
    _validate_score_runtime_options(config)

    scenario: ScenarioId | None = normalize_scenario_id(config.scenario) if config.scenario is not None else None
    track: SubmissionKind | None = config.track
    expected_sha = config.expected_starter_sha256

    if config.task_dir is not None:
        task_meta = validate_harbor_task(config.task_dir)
        task_scenario = cast(ScenarioId, task_meta["scenario"])
        task_track = cast(SubmissionKind, task_meta["track"])
        task_sha = str(task_meta["starter_sha256"])
        if scenario is not None and scenario != task_scenario:
            raise SandboxValidationError(f"scenario {scenario!r} conflicts with task_dir scenario {task_scenario!r}.")
        if track is not None and track != task_track:
            raise SandboxValidationError(f"track {track!r} conflicts with task_dir track {task_track!r}.")
        if expected_sha is not None and expected_sha != task_sha:
            raise SandboxValidationError(
                f"expected_starter_sha256 {expected_sha!r} conflicts with task_dir starter_sha256 {task_sha!r}."
            )
        scenario, track, expected_sha = task_scenario, task_track, task_sha

    if config.pack_dir is not None:
        pack_manifest = validate_open_pack(config.pack_dir)
        pack_scenario = normalize_scenario_id(str(pack_manifest["scenario"]))
        if scenario is not None and scenario != pack_scenario:
            raise SandboxValidationError(f"scenario {scenario!r} conflicts with pack scenario {pack_scenario!r}.")
        scenario = pack_scenario

    if scenario is None:
        raise SandboxValidationError("Either scenario, pack_dir, or task_dir must be provided for Harbor scoring.")
    resolved_track: SubmissionKind = track if track is not None else "fix"
    if resolved_track not in _VALID_TRACKS:
        raise SandboxValidationError(f"Unsupported track: {resolved_track!r}")
    if expected_sha is not None and not _SHA256_RE.fullmatch(expected_sha):
        raise SandboxValidationError(f"Invalid expected_starter_sha256: {expected_sha!r}")
    return scenario, resolved_track, expected_sha


_STDOUT_REDIRECT_LOCK = threading.Lock()
_THREAD_STDOUT_STATE = threading.local()
_STDOUT_PROXY_REFCOUNT = 0
_STDOUT_ORIGINAL: Any = None
_STDOUT_PROXY: _ThreadLocalStdoutProxy | None = None


class _ThreadLocalStdoutProxy:
    """Thread-scoped stdout router so concurrent workers redirect only their own writes."""

    def __init__(self, fallback: Any) -> None:
        self._fallback = fallback

    def _target(self) -> Any:
        override = getattr(_THREAD_STDOUT_STATE, "stream", None)
        return self._fallback if override is None else override

    def write(self, data: str) -> int:
        return cast(int, self._target().write(data))

    def writelines(self, lines: Any) -> None:
        self._target().writelines(lines)

    def flush(self) -> None:
        self._target().flush()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target(), name)


@contextlib.contextmanager
def _redirect_thread_stdout(target_stream: Any) -> Generator[None]:
    """Redirect `sys.stdout` only for the calling thread without racing concurrent threads."""
    global _STDOUT_PROXY_REFCOUNT, _STDOUT_ORIGINAL, _STDOUT_PROXY  # noqa: PLW0603

    with _STDOUT_REDIRECT_LOCK:
        if _STDOUT_PROXY_REFCOUNT == 0:
            _STDOUT_ORIGINAL = sys.stdout
            _STDOUT_PROXY = _ThreadLocalStdoutProxy(_STDOUT_ORIGINAL)
            sys.stdout = cast(Any, _STDOUT_PROXY)
        _STDOUT_PROXY_REFCOUNT += 1

    prev_override = getattr(_THREAD_STDOUT_STATE, "stream", None)
    _THREAD_STDOUT_STATE.stream = target_stream
    try:
        yield
    finally:
        if prev_override is None:
            with contextlib.suppress(AttributeError):
                delattr(_THREAD_STDOUT_STATE, "stream")
        else:
            _THREAD_STDOUT_STATE.stream = prev_override
        with _STDOUT_REDIRECT_LOCK:
            _STDOUT_PROXY_REFCOUNT -= 1
            if _STDOUT_PROXY_REFCOUNT == 0:
                if sys.stdout is _STDOUT_PROXY:
                    sys.stdout = _STDOUT_ORIGINAL
                _STDOUT_ORIGINAL = None
                _STDOUT_PROXY = None


def _execute_harbor_eval(
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    config: HarborScoreConfig,
    starter_sha256: str,
    diff_text: str,
) -> dict[str, Any]:
    resolved_work_dir = ""
    if config.workspace is not None:
        if config.workspace.is_symlink():
            return _make_precheck_reward(
                scenario=scenario,
                track=track,
                grader_mode=config.grader_mode,
                starter_sha256=starter_sha256,
                verdict="FAIL",
                primary_code="A6",
                summary="workspace must not be a symlink",
            )
        resolved_work_dir = str(config.workspace.resolve(strict=True))

    with tempfile.TemporaryDirectory(prefix=f"proofrig-harbor-handoff-{scenario}-") as handoff_tmp:
        handoff_path = Path(handoff_tmp) / "handoff.json"
        handoff_path.write_text(
            json.dumps(
                {
                    "scenario": scenario,
                    "track": track,
                    "diff": diff_text,
                    "work_dir": resolved_work_dir,
                },
                ensure_ascii=True,
            ),
            encoding="utf-8",
        )
        handoff_budget = min(10.0, max(1.0, config.timeout_sec * 0.10))
        remaining = max(2.0, config.timeout_sec - handoff_budget - 5.0)
        grade_budget = max(1.0, remaining / 2.0) if track == "fix" else remaining
        eval_config = EvalConfig(
            scenario=scenario if config.pack_dir is None else config.scenario,
            pack_dir=config.pack_dir,
            track=track,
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
            agent_name=config.agent_name,
            model_id=config.model_id,
            reasoning_effort="unspecified",
            coding_network_policy="offline-harbor-handoff",
        )
        try:
            with _redirect_thread_stdout(sys.stderr):
                records = run_eval(eval_config)
        except SandboxValidationError:
            raise
        except (SandboxError, OSError) as exc:
            return _make_precheck_reward(
                scenario=scenario,
                track=track,
                grader_mode=config.grader_mode,
                starter_sha256=starter_sha256,
                verdict="AMBIGUOUS",
                primary_code="H3",
                summary=f"ProofRig {_scenario_display_id(scenario)} infrastructure error (H3): {exc}",
            )

    if len(records) != 1:
        return _make_precheck_reward(
            scenario=scenario,
            track=track,
            grader_mode=config.grader_mode,
            starter_sha256=starter_sha256,
            verdict="AMBIGUOUS",
            primary_code="H3",
            summary=f"ProofRig {_scenario_display_id(scenario)} produced {len(records)} records (expected 1).",
        )
    try:
        return map_run_record_to_harbor_reward(records[0])
    except ValueError as exc:
        return _make_precheck_reward(
            scenario=scenario,
            track=track,
            grader_mode=config.grader_mode,
            starter_sha256=starter_sha256,
            verdict="AMBIGUOUS",
            primary_code="H3",
            summary=f"ProofRig {_scenario_display_id(scenario)} emitted invalid run-record/v1: {exc}",
        )


def score_harbor_workspace(
    workspace: Path | None = None,
    *,
    scenario: str | None = None,
    track: SubmissionKind | None = None,
    task_dir: Path | None = None,
    pack_dir: Path | None = None,
    diff_text: str | None = None,
    reward_dir: Path = DEFAULT_REWARD_DIR,
    expected_starter_sha256: str | None = None,
    grader_mode: GraderMode = "sandbox",
    runtime: RuntimeKind | None = None,
    image: str = DEFAULT_IMAGE,
    timeout_sec: float = DEFAULT_VERIFIER_TIMEOUT_SEC,
    record_output: Path | None = None,
    agent_name: str = "harbor-candidate",
    model_id: str = "unknown",
    config: HarborScoreConfig | None = None,
) -> dict[str, Any]:
    """Validate candidate workspace/diff fail-closed, run `run_eval`, and write Harbor rewards."""
    effective = (
        config
        if config is not None
        else HarborScoreConfig(
            scenario=normalize_scenario_id(scenario) if scenario is not None else None,
            pack_dir=pack_dir,
            task_dir=task_dir,
            track=track,
            workspace=workspace,
            diff_text=diff_text,
            reward_dir=reward_dir,
            expected_starter_sha256=expected_starter_sha256,
            grader_mode=grader_mode,
            runtime=runtime,
            image=image.strip(),
            timeout_sec=timeout_sec,
            record_output=record_output,
            agent_name=agent_name,
            model_id=model_id,
        )
    )
    resolved_scenario, resolved_track, expected_sha = _resolve_score_inputs(effective)
    baseline_files, canon_starter_sha, protected_test_files, _ = _canonical_starter_snapshot(
        resolved_scenario,
        pack_dir=effective.pack_dir,
    )
    if expected_sha is not None and expected_sha != canon_starter_sha:
        raise SandboxValidationError(
            f"Expected starter_sha256 {expected_sha!r} does not match canonical starter {canon_starter_sha!r}."
        )

    raw_diff = effective.diff_text or ""
    precheck_failure = _run_candidate_prechecks(
        scenario=resolved_scenario,
        track=resolved_track,
        grader_mode=effective.grader_mode,
        workspace=effective.workspace,
        diff_text=raw_diff,
        baseline_files=baseline_files,
        starter_sha256=canon_starter_sha,
        protected_test_files=protected_test_files,
    )
    if precheck_failure is not None:
        _write_harbor_rewards(effective.reward_dir, precheck_failure)
        return precheck_failure

    if effective.workspace is not None and not effective.workspace.is_symlink():
        effective = replace(effective, workspace=effective.workspace.resolve(strict=True))

    reward_payload = _execute_harbor_eval(
        scenario=resolved_scenario,
        track=resolved_track,
        config=effective,
        starter_sha256=canon_starter_sha,
        diff_text=raw_diff,
    )
    _write_harbor_rewards(effective.reward_dir, reward_payload)
    return reward_payload


def score_harbor_source_in_sandbox(
    *,
    scenario: ScenarioId,
    track: SubmissionKind,
    source: str,
    sandbox_config: SandboxConfig,
    expected_starter_sha256: str | None = None,
    timeout_sec: float | None = None,
    max_timeout_sec: float = MAX_HARBOR_SCORE_TIMEOUT_SEC,
) -> dict[str, Any]:
    """Grade a single candidate target source string strictly inside offline host-managed OCI containers.

    Used by `POST /api/harbor-score` so remote Harbor verifier containers never execute
    untrusted candidate code outside an offline OCI sandbox.
    """
    if track not in _VALID_TRACKS:
        raise SandboxValidationError(f"Unsupported track: {track!r}")
    if expected_starter_sha256 is not None and not _SHA256_RE.fullmatch(expected_starter_sha256):
        raise SandboxValidationError(f"Invalid expected_starter_sha256: {expected_starter_sha256!r}")
    resolved_max_timeout = _require_positive_finite(max_timeout_sec, "max_timeout_sec")
    if resolved_max_timeout < 5.0:
        raise SandboxValidationError(f"max_timeout_sec must be >= 5.0, got {resolved_max_timeout!r}.")
    baseline_files, canon_starter_sha, protected_test_files, _ = _canonical_starter_snapshot(
        scenario,
        pack_dir=None,
    )
    if expected_starter_sha256 is not None and expected_starter_sha256 != canon_starter_sha:
        raise SandboxValidationError(
            f"Expected starter_sha256 {expected_starter_sha256!r} does not match "
            f"canonical starter {canon_starter_sha!r}."
        )
    if not source.strip():
        raise SandboxValidationError("Candidate source must not be empty.")
    if "\x00" in source:
        raise SandboxValidationError("Candidate source must not contain NUL bytes.")
    if len(source.encode("utf-8")) > MAX_SUBMISSION_BYTES:
        raise SandboxValidationError(f"Candidate source exceeds {MAX_SUBMISSION_BYTES} byte limit.")

    spec = get_scenario_pack_spec(scenario)
    target_file = spec.fix_target_file if track == "fix" else spec.spec_target_file
    effective_timeout = (
        min(resolved_max_timeout, max(5.0, float(timeout_sec)))
        if timeout_sec is not None
        else max(DEFAULT_VERIFIER_TIMEOUT_SEC, float(sandbox_config.timeout_sec) * 3.0)
    )
    with tempfile.TemporaryDirectory(prefix=f"proofrig-harbor-api-{scenario}-") as tmp:
        root = Path(tmp)
        ws = root / "workspace"
        reward_dir = root / "reward"
        ws.mkdir(mode=0o755)
        export_fn, _ = _require_starter_hooks(scenario)
        export_fn(ws)
        (ws / target_file).write_text(source, encoding="utf-8")

        config = HarborScoreConfig(
            scenario=scenario,
            track=track,
            workspace=ws,
            reward_dir=reward_dir,
            expected_starter_sha256=canon_starter_sha,
            grader_mode="sandbox",
            runtime=sandbox_config.runtime,
            image=sandbox_config.image,
            timeout_sec=effective_timeout,
            agent_name="harbor-remote-api",
            model_id="unknown",
        )
        precheck_failure = _run_candidate_prechecks(
            scenario=scenario,
            track=track,
            grader_mode="sandbox",
            workspace=ws,
            diff_text="",
            baseline_files=baseline_files,
            starter_sha256=canon_starter_sha,
            protected_test_files=protected_test_files,
        )
        if precheck_failure is not None:
            return precheck_failure
        return _execute_harbor_eval(
            scenario=scenario,
            track=track,
            config=config,
            starter_sha256=canon_starter_sha,
            diff_text="",
        )


def _env_str(env: Mapping[str, str], *keys: str) -> str | None:
    for key in keys:
        raw = env.get(key)
        if raw is not None and raw.strip():
            return raw.strip()
    return None


def _pick_choice(value: str, allowed: frozenset[str], label: str) -> str:
    cleaned = value.strip().lower()
    if cleaned not in allowed:
        raise SandboxValidationError(f"Unsupported {label}: {value!r}")
    return cleaned


def resolve_harbor_score_config(
    args: argparse.Namespace,
    *,
    env: Mapping[str, str] | None = None,
) -> HarborScoreConfig:
    """Resolve `HarborScoreConfig` with precedence: CLI flags > PROOFRIG_* env vars > defaults."""
    environ = os.environ if env is None else env

    raw_scenario = getattr(args, "scenario", None) or _env_str(
        environ,
        "PROOFRIG_SCENARIO_ID",
        "PROOFRIG_HARBOR_SCENARIO",
    )
    scenario = normalize_scenario_id(str(raw_scenario)) if raw_scenario is not None else None

    raw_pack = getattr(args, "pack", None)
    env_pack = _env_str(environ, "PROOFRIG_PACK")
    pack_dir = Path(raw_pack) if raw_pack is not None else (Path(env_pack) if env_pack is not None else None)

    raw_task_dir = getattr(args, "task_dir", None)
    task_dir = (
        Path(raw_task_dir)
        if raw_task_dir is not None
        else (Path(p) if (p := _env_str(environ, "PROOFRIG_HARBOR_TASK_DIR")) else None)
    )

    raw_track = getattr(args, "track", None) or _env_str(environ, "PROOFRIG_TRACK", "PROOFRIG_HARBOR_TRACK")
    track = (
        cast(SubmissionKind, _pick_choice(str(raw_track), _VALID_TRACKS, "track")) if raw_track is not None else None
    )

    raw_workspace = getattr(args, "workspace", None)
    workspace = (
        Path(raw_workspace)
        if raw_workspace is not None
        else (Path(p) if (p := _env_str(environ, "PROOFRIG_HARBOR_WORKSPACE")) else None)
    )

    raw_diff_file = getattr(args, "diff_file", None)
    diff_file = (
        Path(raw_diff_file)
        if raw_diff_file is not None
        else (Path(p) if (p := _env_str(environ, "PROOFRIG_HARBOR_DIFF_FILE")) else None)
    )
    diff_text: str | None = None
    if diff_file is not None:
        if diff_file.is_symlink() or not diff_file.is_file():
            raise SandboxValidationError(f"diff_file must be a regular file: {diff_file}")
        diff_text = diff_file.read_bytes().decode("utf-8")

    raw_reward_dir = getattr(args, "reward_dir", None)
    reward_dir = (
        Path(raw_reward_dir)
        if raw_reward_dir is not None
        else Path(_env_str(environ, "PROOFRIG_HARBOR_REWARD_DIR") or DEFAULT_REWARD_DIR)
    )

    expected_sha = getattr(args, "expected_starter_sha256", None) or _env_str(environ, "PROOFRIG_HARBOR_STARTER_SHA256")

    raw_mode = getattr(args, "grader_mode", None) or _env_str(environ, "PROOFRIG_GRADER_MODE") or "sandbox"
    grader_mode = cast(GraderMode, _pick_choice(str(raw_mode), _VALID_GRADER_MODES, "grader_mode"))

    raw_runtime = getattr(args, "runtime", None) or _env_str(environ, "PROOFRIG_RUNTIME", "PROOFRIG_CONTAINER_RUNTIME")
    runtime = cast(RuntimeKind, _pick_choice(str(raw_runtime), _VALID_RUNTIMES, "runtime")) if raw_runtime else None

    raw_image = (
        getattr(args, "image", None) or _env_str(environ, "PROOFRIG_IMAGE", "PROOFRIG_SANDBOX_IMAGE") or DEFAULT_IMAGE
    )

    raw_timeout = getattr(args, "timeout_seconds", None)
    if raw_timeout is not None:
        timeout_sec = _require_positive_finite(float(raw_timeout), "timeout_seconds")
    elif (env_t := _env_str(environ, "PROOFRIG_TIMEOUT_S")) is not None:
        try:
            timeout_sec = _require_positive_finite(float(env_t), "PROOFRIG_TIMEOUT_S")
        except ValueError as exc:
            raise SandboxValidationError(f"Invalid PROOFRIG_TIMEOUT_S: {env_t!r}") from exc
    else:
        timeout_sec = DEFAULT_VERIFIER_TIMEOUT_SEC

    raw_record_out = getattr(args, "record_output", None)
    record_output = (
        Path(raw_record_out)
        if raw_record_out is not None
        else (Path(p) if (p := _env_str(environ, "PROOFRIG_RECORD_OUTPUT")) else None)
    )

    agent_name = str(getattr(args, "agent_name", None) or "harbor-candidate")
    model_id = str(getattr(args, "model_id", None) or "unknown")

    return HarborScoreConfig(
        scenario=scenario,
        pack_dir=pack_dir,
        task_dir=task_dir,
        track=track,
        workspace=workspace,
        diff_text=diff_text,
        reward_dir=reward_dir,
        expected_starter_sha256=str(expected_sha) if expected_sha is not None else None,
        grader_mode=grader_mode,
        runtime=runtime,
        image=str(raw_image).strip(),
        timeout_sec=timeout_sec,
        record_output=record_output,
        agent_name=agent_name,
        model_id=model_id,
    )


def _add_harbor_action_subparsers(harbor_sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    p_export = harbor_sub.add_parser("export", help="Export a zero-leakage Harbor task directory.")
    p_export.add_argument("scenario_pos", nargs="?", default=None, help="Scenario ID (pr01, pr02, pr03).")
    p_export.add_argument("--scenario", dest="scenario_opt", default=None, help="Optional scenario ID flag.")
    p_export.add_argument("--pack", type=Path, default=None, help="Optional validated proofrig-pack/v1 directory.")
    p_export.add_argument("--track", choices=("fix", "spec"), default="fix", help="Evaluation track (default: fix).")
    p_export.add_argument("--dir", type=Path, default=None, help="Output Harbor task directory.")
    p_export.add_argument(
        "--base-image",
        default=DEFAULT_IMAGE,
        help=f"Pinned Python 3.14 OCI base image (default: {DEFAULT_IMAGE}).",
    )
    p_export.add_argument(
        "--agent-timeout",
        type=float,
        default=DEFAULT_AGENT_TIMEOUT_SEC,
        help=f"Harbor agent phase timeout in seconds (default: {DEFAULT_AGENT_TIMEOUT_SEC:g}).",
    )
    p_export.add_argument(
        "--verifier-timeout",
        type=float,
        default=DEFAULT_VERIFIER_TIMEOUT_SEC,
        help=f"Harbor verifier phase timeout in seconds (default: {DEFAULT_VERIFIER_TIMEOUT_SEC:g}).",
    )
    p_export.add_argument(
        "--cpus",
        type=int,
        default=DEFAULT_CPUS,
        help=f"CPU limit recorded in task.toml environment (default: {DEFAULT_CPUS}).",
    )
    p_export.add_argument(
        "--memory-mb",
        type=int,
        default=DEFAULT_MEMORY_MB,
        help=f"Memory limit in MiB recorded in task.toml environment (default: {DEFAULT_MEMORY_MB}).",
    )
    p_export.add_argument(
        "--storage-mb",
        type=int,
        default=DEFAULT_STORAGE_MB,
        help=f"Storage limit in MiB recorded in task.toml environment (default: {DEFAULT_STORAGE_MB}).",
    )
    p_export.add_argument("--force", action="store_true", help="Overwrite an existing non-empty directory.")
    p_export.add_argument("--json", action="store_true", help="Emit ASCII JSON output.")

    p_validate = harbor_sub.add_parser("validate", help="Validate an exported Harbor task directory fail-closed.")
    p_validate.add_argument("path", type=Path, help="Path to Harbor task directory.")
    p_validate.add_argument("--json", action="store_true", help="Emit ASCII JSON output.")

    p_score = harbor_sub.add_parser("score", help="Grade a Harbor candidate workspace/diff and write reward files.")
    p_score.add_argument("--scenario", default=None, help="Scenario ID (pr01, pr02, pr03, PR-01..PR-03).")
    p_score.add_argument("--pack", type=Path, default=None, help="Path to validated proofrig-pack/v1 open directory.")
    p_score.add_argument("--task-dir", type=Path, default=None, help="Path to exported Harbor task directory.")
    p_score.add_argument("--track", choices=("fix", "spec"), default=None, help="Evaluation track (default: fix).")
    p_score.add_argument("--workspace", type=Path, default=None, help="Candidate workspace directory to grade.")
    p_score.add_argument("--diff-file", type=Path, default=None, help="Optional candidate unified diff file.")
    p_score.add_argument(
        "--reward-dir",
        type=Path,
        default=None,
        help=f"Output directory for reward.txt, reward.json, and proofrig-result.json (default: {DEFAULT_REWARD_DIR}).",
    )
    p_score.add_argument(
        "--expected-starter-sha256",
        default=None,
        help="Optional expected starter SHA-256 from task.toml to verify provenance.",
    )
    p_score.add_argument(
        "--grader-mode",
        choices=("sandbox", "local"),
        default=None,
        help="Offline OCI container ('sandbox', default) or isolated local subprocess ('local').",
    )
    p_score.add_argument(
        "--runtime",
        choices=("auto", "podman", "docker"),
        default=None,
        help="OCI container runtime binary to use ('auto', 'podman', or 'docker').",
    )
    p_score.add_argument("--image", default=None, help=f"Preloaded OCI image reference (default: {DEFAULT_IMAGE}).")
    p_score.add_argument(
        "--timeout-seconds",
        "--timeout",
        dest="timeout_seconds",
        type=float,
        default=None,
        help=f"Shared total wall-clock budget in seconds (default: {DEFAULT_VERIFIER_TIMEOUT_SEC:g}).",
    )
    p_score.add_argument(
        "--record-output",
        "--output",
        dest="record_output",
        type=Path,
        default=None,
        help="Optional JSONL file path to append validated run-record/v1 records.",
    )
    p_score.add_argument(
        "--agent-name",
        default="harbor-candidate",
        help="Agent name recorded in run-record/v1 metadata (default: harbor-candidate).",
    )
    p_score.add_argument(
        "--model-id",
        default="unknown",
        help="Model identifier recorded in run-record/v1 metadata (default: unknown).",
    )
    p_score.add_argument("--json", action="store_true", help="Emit ASCII JSON output.")


def add_harbor_subparser(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> argparse.ArgumentParser:
    """Register the `proofrig harbor` subcommand (`export`, `validate`, `score`) on the main CLI."""
    parser = sub.add_parser(
        "harbor",
        help="Export, validate, and score Harbor (Terminal-Bench 2.0) task directories.",
    )
    harbor_sub = parser.add_subparsers(dest="harbor_action", required=True)
    _add_harbor_action_subparsers(harbor_sub)
    return parser


def _resolve_export_cli_scenario(args: argparse.Namespace) -> str | None:
    pos = getattr(args, "scenario_pos", None)
    opt = getattr(args, "scenario_opt", None)
    if pos is not None and opt is not None and normalize_scenario_id(str(pos)) != normalize_scenario_id(str(opt)):
        raise SandboxValidationError(f"Conflicting scenario arguments: {pos!r} vs {opt!r}.")
    raw = pos if pos is not None else opt
    return str(raw) if raw is not None else None


def _cmd_harbor_export(args: argparse.Namespace) -> int:
    scenario_raw = _resolve_export_cli_scenario(args)
    track = cast(SubmissionKind, args.track)
    if args.dir is not None:
        dest = Path(args.dir)
    elif scenario_raw is not None:
        dest = Path(f"harbor-{normalize_scenario_id(scenario_raw)}-{track}")
    elif args.pack is not None:
        slug = normalize_scenario_id(str(validate_open_pack(Path(args.pack))["scenario"]))
        dest = Path(f"harbor-{slug}-{track}")
    else:
        raise SandboxValidationError("Either scenario or --pack must be provided.")
    result = export_harbor_task(
        scenario_raw,
        dest,
        track=track,
        pack_dir=args.pack,
        base_image=args.base_image,
        agent_timeout_sec=args.agent_timeout,
        verifier_timeout_sec=args.verifier_timeout,
        cpus=args.cpus,
        memory_mb=args.memory_mb,
        storage_mb=args.storage_mb,
        force=bool(args.force),
    )
    if args.json:
        sys.stdout.write(json.dumps(result, indent=2, sort_keys=True, ensure_ascii=True) + "\n")
    else:
        sys.stdout.write(
            f"Exported Harbor task {result['task_id']} to {dest} (starter_sha256={result['starter_sha256'][:12]})\n"
        )
    return 0


def _cmd_harbor_validate(args: argparse.Namespace) -> int:
    result = validate_harbor_task(Path(args.path))
    if args.json:
        sys.stdout.write(json.dumps(result, indent=2, sort_keys=True, ensure_ascii=True) + "\n")
    else:
        sys.stdout.write(
            f"VALID Harbor task | task_id={result['task_id']} | "
            f"starter_sha256={result['starter_sha256'][:12]} | mode={result['test_script_mode']}\n"
        )
    return 0


def _cmd_harbor_score(args: argparse.Namespace) -> int:
    cfg = resolve_harbor_score_config(args)
    result = score_harbor_workspace(config=cfg)
    if args.json:
        sys.stdout.write(json.dumps(result, indent=2, sort_keys=True, ensure_ascii=True) + "\n")
    else:
        sys.stdout.write(
            f"HARBOR | {result['verdict']} | reward={result['reward']} | "
            f"code={result['primary_code']} | ambiguous={str(result['ambiguous']).lower()} | "
            f"isolation={result['isolation']}\n"
        )
    if result["ambiguous"]:
        return 2
    return 0 if result["reward"] == 1 else 1


def run_harbor_cli(args: argparse.Namespace) -> int:
    """Execute `proofrig harbor export|validate|score`."""
    action = getattr(args, "harbor_action", None)
    if action == "export":
        return _cmd_harbor_export(args)
    if action == "validate":
        return _cmd_harbor_validate(args)
    if action == "score":
        return _cmd_harbor_score(args)
    raise SandboxValidationError(f"Unsupported harbor action: {action!r}")


def _build_standalone_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m engine.harbor_adapter",
        description="ProofRig Harbor task exporter, validator, and scorer.",
    )
    parser.add_argument("--apply-handoff", type=Path, default=None, help=argparse.SUPPRESS)
    harbor_sub = parser.add_subparsers(dest="harbor_action", required=False)
    _add_harbor_action_subparsers(harbor_sub)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Standalone CLI entrypoint for `python3 -m engine.harbor_adapter`."""
    parser = _build_standalone_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.apply_handoff is not None:
        return _apply_handoff_cli(args.apply_handoff)
    if not args.harbor_action:
        parser.error("a harbor subcommand is required: export, validate, or score")
    try:
        return run_harbor_cli(args)
    except (SandboxValidationError, SandboxError, OSError, UnicodeDecodeError, ValueError) as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 2


__all__ = [
    "DEFAULT_AGENT_TIMEOUT_SEC",
    "DEFAULT_CONTAINER_USER",
    "DEFAULT_CONTAINER_WORKDIR",
    "DEFAULT_CPUS",
    "DEFAULT_MEMORY_MB",
    "DEFAULT_REMOTE_VERIFIER_TIMEOUT_SEC",
    "DEFAULT_REWARD_DIR",
    "DEFAULT_STORAGE_MB",
    "DEFAULT_VERIFIER_TIMEOUT_SEC",
    "HARBOR_DOCKERFILE_REL",
    "HARBOR_INSTRUCTION_FILENAME",
    "HARBOR_REWARD_SCHEMA_VERSION",
    "HARBOR_TASK_SCHEMA_VERSION",
    "HARBOR_TASK_TOML_FILENAME",
    "HARBOR_TASK_VERSION",
    "HARBOR_TEST_SCRIPT_REL",
    "HARBOR_WORKSPACE_REL",
    "MAX_HARBOR_SCORE_TIMEOUT_SEC",
    "PROOFRIG_RESULT_JSON_FILENAME",
    "REWARD_JSON_FILENAME",
    "REWARD_TXT_FILENAME",
    "VERIFIER_WRITE_MARGIN_SEC",
    "HarborExportConfig",
    "HarborScoreConfig",
    "HarborVerdict",
    "add_harbor_subparser",
    "export_harbor_task",
    "main",
    "map_run_record_to_harbor_reward",
    "render_harbor_instruction",
    "resolve_harbor_score_config",
    "run_harbor_cli",
    "score_harbor_workspace",
    "validate_harbor_task",
]


if __name__ == "__main__":
    raise SystemExit(main())
