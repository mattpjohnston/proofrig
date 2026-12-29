"""Reproducible `proofrig eval` execution driver emitting validated `run-record/v1` JSONL."""

from __future__ import annotations

import argparse
import ast
import contextlib
import difflib
import hashlib
import importlib
import json
import math
import os
import re
import secrets
import selectors
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, cast

from engine.agent_adapters import to_decimal, validate_transcript_jsonl
from engine.api import _require_starter_hooks, normalize_scenario_id
from engine.coding_sandbox import (
    ENFORCED_CODING_NETWORK_POLICIES,
    CodingSandboxResult,
    normalize_allowed_endpoints,
    run_agent_in_coding_oci,
    run_agent_with_allowlist_proxy,
)
from engine.pack import (
    CONTRACT_FIX_FILENAME,
    CONTRACT_SPEC_FILENAME,
    PACK_SCHEMA_VERSION,
    STARTER_TEST_COMMAND,
    ScenarioPackSpec,
    get_private_pack_provider,
    get_scenario_pack_spec,
    hash_directory_tree,
    render_track_a_contract,
    render_track_b_contract,
    validate_open_pack,
)
from engine.run_record import (
    INFRA_CODES,
    RUN_RECORD_SCHEMA_VERSION,
    append_run_record_jsonl,
    classify_taxonomy,
    derive_report_failure_codes,
    validate_existing_jsonl_output,
    validate_run_record,
    validate_verifier_report,
)
from engine.sandbox.proc_utils import pgroup_alive
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    DEFAULT_TIMEOUT_SEC,
    STDERR_TAIL_CHARS,
    IsolatedScenarioId,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    SandboxStarterTestResult,
    SandboxValidationError,
    SubmissionKind,
    _copy_clean_python_tree,
    _parse_worker_verdict,
    _repo_engine_root,
    _validate_run_id,
    _validate_submission_source,
    accepts_seed_config_kwarg,
    detect_runtime,
    grade_submission_in_sandbox,
    inspect_image_digest,
    oci_mount_tempdir,
    parse_unittest_ran_count,
    resolve_effective_image,
    run_starter_tests_in_sandbox,
    stage_engine_module,
    stage_spec_grading_module,
    validate_seed_salt,
)

GraderMode = Literal["sandbox", "local"]
UsageMode = Literal["metered", "unmetered-stub"]

_MAX_PATCH_DIFF_CHARS = 256 * 1024
_FORBIDDEN_SUBMISSION_TOKENS: tuple[str, ...] = (
    "/work/engine",
    "withheld_eval",
    "withheld_mixed_burst",
    "withheld_cancel_storm",
    "withheld_bandwidth_straggler",
    "withheld_crash_restart",
    "M0_buggy_ai_pr",
    "M1_atomic_prefill",
    "M2_prompt_only_admission_oom",
    "M3_leak_on_decode_cancel",
    "M4_leak_on_prefill_cancel",
    "M5_serial_one_at_a_time",
    "M6_premature_prefix_free",
    "M7_small_decode_batch",
    "M8_static_max_tokens",
    "M9_strict_fifo",
    "M10_stalled_decode_progress",
    "M1_origin_star_bottleneck",
    "M2_inplace_restart_corrupt",
    "M3_unbounded_ram_buffer",
    "M4_fd_leak_on_retry",
    "M5_lockstep_straggler_deadlock",
    "M6_skip_verify_fake_fast",
    "M7_serial_safe_too_slow",
    "V1_outbox",
    "V2_async_saga",
    "V1_preemptive_recompute_batcher",
    "V2_kv_swap_offload_batcher",
    "V1_pipelined_tree_atomic",
    "V2_bitfield_swarm_atomic",
    "SafeOutboxService",
    "AsyncSagaService",
    "PipelinedTreeAtomicFanout",
    "BitfieldSwarmAtomicFanout",
)
_FORBIDDEN_IMPORT_ROOTS = frozenset({"engine", "ctypes"})
_FORBIDDEN_ATTR_CALLS: tuple[tuple[str, str], ...] = (
    ("sys", "_getframe"),
    ("inspect", "currentframe"),
    ("inspect", "stack"),
    ("gc", "get_objects"),
)
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_QUANT_6 = Decimal("0.000001")


@dataclass(frozen=True, slots=True)
class EvalConfig:
    """Configuration for a reproducible `proofrig eval` run."""

    track: SubmissionKind
    agent_argv: tuple[str, ...]
    scenario: IsolatedScenarioId | None = None
    pack_dir: Path | None = None
    trials: int = 1
    max_cost_usd: float = 2.50
    max_total_cost_usd: float | None = None
    max_turns: int = 60
    timeout_sec: float = 900.0
    grade_timeout_sec: float = DEFAULT_TIMEOUT_SEC
    output_path: Path | None = None
    grader_mode: GraderMode = "sandbox"
    usage_mode: UsageMode = "metered"
    runtime: RuntimeKind | None = None
    image: str = DEFAULT_IMAGE
    agent_name: str = "custom-cmd"
    model_id: str = "unknown"
    reasoning_effort: str = "unspecified"
    coding_network_policy: str = "unspecified"
    max_total_cost_gbp: float | None = None
    fx_usd_to_gbp: float | None = None
    allowed_api_endpoints: tuple[str, ...] = ()
    transcript_dir: Path | None = None
    allow_loopback_egress_for_tests: bool = False
    allow_env_image_override: bool = True
    seed_salt: str | None = None


def _resolve_eval_image(config: EvalConfig) -> str:
    return resolve_effective_image(
        SandboxConfig(image=config.image, allow_env_image_override=config.allow_env_image_override)
    )


def add_preflight_eval_args(parser: argparse.ArgumentParser) -> None:
    """Register Research Release #1 preflight CLI flags on a `proofrig eval` subparser."""
    parser.add_argument(
        "--max-total-cost-gbp",
        type=float,
        default=None,
        help="Optional aggregate provider-billed GBP ceiling (halts when USD or GBP cap trips first).",
    )
    parser.add_argument(
        "--fx-usd-to-gbp",
        type=float,
        default=None,
        help="Optional USD-to-GBP conversion rate when provider receipts report USD only.",
    )
    parser.add_argument(
        "--allowed-api-endpoint",
        action="append",
        dest="allowed_api_endpoints",
        default=[],
        help="Allowlisted API endpoint URL (repeatable) required for api-allowlist-oci or api-allowlist-proxy.",
    )
    parser.add_argument(
        "--transcript-dir",
        type=Path,
        default=None,
        help="Optional directory to persist per-trial JSONL tool and model transcripts.",
    )
    parser.add_argument(
        "--allow-loopback-egress-for-tests",
        action="store_true",
        default=False,
        help="Permit loopback proxy targets for offline mock-server tests only.",
    )


def extract_preflight_eval_kwargs(args: argparse.Namespace) -> dict[str, Any]:
    """Extract `EvalConfig` preflight keyword arguments from parsed `proofrig eval` CLI args."""
    raw_endpoints = getattr(args, "allowed_api_endpoints", None) or ()
    return {
        "max_total_cost_gbp": getattr(args, "max_total_cost_gbp", None),
        "fx_usd_to_gbp": getattr(args, "fx_usd_to_gbp", None),
        "allowed_api_endpoints": tuple(str(ep) for ep in raw_endpoints),
        "transcript_dir": getattr(args, "transcript_dir", None),
        "allow_loopback_egress_for_tests": bool(getattr(args, "allow_loopback_egress_for_tests", False)),
    }


@dataclass(frozen=True, slots=True)
class _AgentExecResult:
    launched: bool
    exit_code: int | None
    timed_out: bool
    wall_time_ms: float
    stdout_tail: str
    stderr_tail: str
    launch_error: str | None
    usage_present: bool
    usage_raw: dict[str, Any] | None
    usage_parse_error: str | None
    egress_blocked_count: int = 0
    egress_blocked_events: tuple[dict[str, Any], ...] = ()
    coding_egress_endpoints: tuple[str, ...] = ()
    sandbox_cleanup_failed: bool = False
    sandbox_image_missing: bool = False


def _require_positive_finite(value: float, name: str) -> None:
    if not math.isfinite(value) or value <= 0.0:
        raise SandboxValidationError(f"{name} must be finite and > 0, got {value!r}.")


def _validate_provenance_and_output(config: EvalConfig) -> None:
    for name, val in (
        ("agent_name", config.agent_name),
        ("model_id", config.model_id),
        ("reasoning_effort", config.reasoning_effort),
        ("coding_network_policy", config.coding_network_policy),
    ):
        if not isinstance(val, str) or not val.strip():
            raise SandboxValidationError(f"{name} must be a non-empty string, got {val!r}.")

    out = config.output_path
    if out is None:
        return
    if out.exists() and out.is_dir():
        raise SandboxValidationError(f"Output path {out} is a directory; expected a JSONL file path.")
    if config.pack_dir is not None:
        resolved_out = out.resolve()
        resolved_pack = config.pack_dir.resolve()
        if resolved_out == resolved_pack or resolved_out.is_relative_to(resolved_pack):
            raise SandboxValidationError(f"Output path {out} cannot be placed inside input pack {config.pack_dir}.")
    try:
        validate_existing_jsonl_output(out)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise SandboxValidationError(f"Existing output file {out} contains malformed JSONL: {exc}") from exc
    try:
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("a", encoding="utf-8"):
            pass
    except OSError as exc:
        raise SandboxValidationError(f"Output path {out} is not writable: {exc}") from exc


def _validate_preflight_eval_options(config: EvalConfig) -> None:
    if config.max_total_cost_gbp is not None:
        _require_positive_finite(config.max_total_cost_gbp, "max_total_cost_gbp")
    if config.fx_usd_to_gbp is not None:
        _require_positive_finite(config.fx_usd_to_gbp, "fx_usd_to_gbp")
    if config.coding_network_policy in ENFORCED_CODING_NETWORK_POLICIES and not config.allowed_api_endpoints:
        raise SandboxValidationError(
            f"coding_network_policy={config.coding_network_policy!r} requires non-empty allowed_api_endpoints."
        )
    if (
        config.usage_mode == "metered"
        and config.coding_network_policy in ENFORCED_CODING_NETWORK_POLICIES
        and config.transcript_dir is None
    ):
        raise SandboxValidationError(
            f"coding_network_policy={config.coding_network_policy!r} with usage_mode='metered' requires transcript_dir."
        )
    if config.allowed_api_endpoints:
        normalize_allowed_endpoints(config.allowed_api_endpoints)
    if config.transcript_dir is not None:
        if config.transcript_dir.exists() and not config.transcript_dir.is_dir():
            raise SandboxValidationError(f"transcript_dir {config.transcript_dir} exists and is not a directory.")
        if config.pack_dir is not None:
            resolved_td = config.transcript_dir.resolve()
            resolved_pack = config.pack_dir.resolve()
            if resolved_td == resolved_pack or resolved_td.is_relative_to(resolved_pack):
                raise SandboxValidationError(
                    f"transcript_dir {config.transcript_dir} cannot be placed inside input pack {config.pack_dir}."
                )


def _validate_local_seed_signatures(
    scenario: IsolatedScenarioId,
    track: SubmissionKind,
    spec: ScenarioPackSpec,
) -> None:
    if track == "spec":
        grader_mod = importlib.import_module(spec.grader_module)
        if not accepts_seed_config_kwarg(grader_mod.run_matrix):
            raise SandboxValidationError(f"Scenario {scenario!r} spec grader does not support seed_config rotation.")
        return
    telemetry_mod = importlib.import_module(spec.telemetry_module)
    schedules_ok = accepts_seed_config_kwarg(telemetry_mod.schedules)
    workload_ok = accepts_seed_config_kwarg(telemetry_mod.run_blackbox_workload)
    if not (schedules_ok or workload_ok):
        raise SandboxValidationError(f"Scenario {scenario!r} fix workload does not support seed_config rotation.")


def _validate_seed_salt_for_eval(
    scenario: IsolatedScenarioId,
    *,
    track: SubmissionKind,
    seed_salt: str | None,
    grader_mode: GraderMode,
) -> str | None:
    validated_salt = validate_seed_salt(seed_salt)
    if validated_salt is None:
        return None
    from engine.sandbox.isolated_verifier import _resolve_isolated_seed_config  # noqa: PLC0415

    # Gate both local and sandbox rotation on the isolated verifier's capability so
    # scenarios without host-verified seed rotation (including frozen packs) fail closed.
    _resolve_isolated_seed_config(scenario, track, validated_salt)
    if grader_mode == "local":
        _validate_local_seed_signatures(scenario, track, get_scenario_pack_spec(scenario, allow_private=True))
    return validated_salt


def _validate_eval_config(config: EvalConfig) -> tuple[IsolatedScenarioId, dict[str, Any] | None]:
    if config.track not in {"fix", "spec"}:
        raise SandboxValidationError(f"Unsupported track: {config.track!r}")
    if config.grader_mode not in {"sandbox", "local"}:
        raise SandboxValidationError(f"Unsupported grader_mode: {config.grader_mode!r}")
    if config.usage_mode not in {"metered", "unmetered-stub"}:
        raise SandboxValidationError(f"Unsupported usage_mode: {config.usage_mode!r}")
    if not config.agent_argv or any(not part for part in config.agent_argv):
        raise SandboxValidationError("agent_argv must contain at least one non-empty command token.")
    if config.trials < 1 or config.max_turns < 1:
        raise SandboxValidationError(f"trials and max_turns must be >= 1, got {config.trials}, {config.max_turns}.")
    for name, val in (
        ("max_cost_usd", config.max_cost_usd),
        ("timeout_sec", config.timeout_sec),
        ("grade_timeout_sec", config.grade_timeout_sec),
    ):
        _require_positive_finite(val, name)
    if config.max_total_cost_usd is not None:
        _require_positive_finite(config.max_total_cost_usd, "max_total_cost_usd")
    _validate_preflight_eval_options(config)
    if config.grader_mode == "sandbox" or config.coding_network_policy == "api-allowlist-oci":
        _resolve_eval_image(config)
        _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))

    if config.pack_dir is not None:
        manifest = validate_open_pack(config.pack_dir, allow_private=True)
        pack_scenario = normalize_scenario_id(str(manifest["scenario"]), allow_private=True)
        if config.scenario is not None and normalize_scenario_id(config.scenario, allow_private=True) != pack_scenario:
            raise SandboxValidationError(
                f"--scenario {config.scenario!r} conflicts with pack scenario {pack_scenario!r}."
            )
        _validate_seed_salt_for_eval(
            pack_scenario,
            track=config.track,
            seed_salt=config.seed_salt,
            grader_mode=config.grader_mode,
        )
        _validate_provenance_and_output(config)
        return pack_scenario, manifest

    if config.scenario is None:
        raise SandboxValidationError("Either --scenario or --pack must be provided.")
    scenario = normalize_scenario_id(config.scenario, allow_private=True)
    _validate_seed_salt_for_eval(
        scenario,
        track=config.track,
        seed_salt=config.seed_salt,
        grader_mode=config.grader_mode,
    )
    _validate_provenance_and_output(config)
    return scenario, None


def _git_commit_sha() -> str:
    try:
        build_info = importlib.import_module("engine._build_info")
        built_sha = str(getattr(build_info, "BUILD_COMMIT_SHA", "")).strip()
        if built_sha:
            return built_sha
    except ImportError:
        pass
    repo_root = _repo_engine_root().parent
    if not (repo_root / ".git").exists():
        return "unknown"
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
    except OSError, subprocess.SubprocessError:
        return "unknown"
    sha = proc.stdout.strip()
    return sha if proc.returncode == 0 and sha else "unknown"


def _host_load_avg() -> list[float]:
    try:
        load1, load5, load15 = os.getloadavg()
        return [round(float(load1), 3), round(float(load5), 3), round(float(load15), 3)]
    except OSError:
        return [0.0, 0.0, 0.0]


def _terminate_process_group(proc: subprocess.Popen[bytes], *, grace_sec: float = 1.5) -> None:
    """Terminate and reap an owned session process group, including surviving background descendants."""
    pgid = proc.pid
    if proc.poll() is None or pgroup_alive(pgid):
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pgid, signal.SIGTERM)
        deadline = time.monotonic() + grace_sec
        while time.monotonic() < deadline:
            if proc.poll() is not None and not pgroup_alive(pgid):
                break
            time.sleep(0.02)
    if proc.poll() is None or pgroup_alive(pgid):
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pgid, signal.SIGKILL)
        deadline = time.monotonic() + 0.5
        while time.monotonic() < deadline:
            if proc.poll() is not None and not pgroup_alive(pgid):
                break
            time.sleep(0.01)
    if proc.poll() is None:
        with contextlib.suppress(OSError):
            proc.kill()
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=1.0)


def _read_usage_file(usage_path: Path) -> tuple[bool, dict[str, Any] | None, str | None]:
    if not usage_path.exists():
        return False, None, None
    if usage_path.is_symlink() or not usage_path.is_file():
        return True, None, "PROOFRIG_USAGE_FILE must be a regular file, not a symlink or directory."
    try:
        parsed = json.loads(usage_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return True, None, f"Malformed PROOFRIG_USAGE_FILE JSON: {exc}"
    if not isinstance(parsed, dict):
        return True, None, "PROOFRIG_USAGE_FILE must contain a JSON object."
    return True, parsed, None


class _BoundedPipeBuffer:
    """Capture either the head or rolling tail of a non-blocking pipe up to `max_bytes`."""

    def __init__(self, max_bytes: int, *, keep_head: bool) -> None:
        self.max_bytes = max_bytes
        self.keep_head = keep_head
        self.buf = bytearray()
        self.truncated = False

    def append(self, chunk: bytes) -> None:
        if not chunk:
            return
        if self.keep_head:
            remaining = self.max_bytes - len(self.buf)
            if remaining > 0:
                self.buf.extend(chunk[:remaining])
            if len(chunk) > remaining:
                self.truncated = True
            return
        self.buf.extend(chunk)
        if len(self.buf) > self.max_bytes:
            self.truncated = True
            del self.buf[: len(self.buf) - self.max_bytes]


def _drain_selector_once(sel: selectors.BaseSelector, timeout: float) -> None:
    for key, _ in sel.select(timeout=max(0.0, timeout)):
        try:
            chunk = os.read(key.fd, 8192)
        except BlockingIOError:
            continue
        except OSError:
            sel.unregister(key.fd)
            continue
        if not chunk:
            sel.unregister(key.fd)
            continue
        cast(_BoundedPipeBuffer, key.data).append(chunk)


class _PostLaunchSubprocessError(OSError):
    """Raised when pipe/selector setup fails after a subprocess has already been spawned."""


def _run_managed_subprocess(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout_sec: float,
    max_output_bytes: int,
    head_stdout: bool,
) -> tuple[bool, int, bytes, bytes, bool]:
    """Run a subprocess in its own session with strictly bounded non-blocking pipe draining."""
    sel = selectors.DefaultSelector()
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=cwd,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
    except BaseException:
        sel.close()
        raise

    out_buf = _BoundedPipeBuffer(max_output_bytes, keep_head=head_stdout)
    err_buf = _BoundedPipeBuffer(max_output_bytes, keep_head=False)
    timed_out = False
    exit_code = -9
    deadline = time.monotonic() + timeout_sec
    try:
        assert proc.stdout is not None
        assert proc.stderr is not None
        for stream, buf in ((proc.stdout, out_buf), (proc.stderr, err_buf)):
            fd = stream.fileno()
            os.set_blocking(fd, False)
            sel.register(fd, selectors.EVENT_READ, buf)

        while True:
            rc = proc.poll()
            if rc is not None:
                exit_code = rc
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                timed_out = True
                _terminate_process_group(proc, grace_sec=1.5)
                exit_code = proc.returncode if proc.returncode is not None else -9
                break
            if sel.get_map():
                _drain_selector_once(sel, min(0.05, remaining))
            else:
                time.sleep(min(0.02, remaining))
    except OSError as exc:
        raise _PostLaunchSubprocessError(str(exc)) from exc
    finally:
        # Terminate owned session descendants first, then run a strictly bounded non-blocking drain
        # so an escaped cross-session child retaining stdout/stderr can never stall teardown.
        _terminate_process_group(proc, grace_sec=0.3)
        with contextlib.suppress(OSError):
            drain_deadline = time.monotonic() + 0.15
            while sel.get_map() and time.monotonic() < drain_deadline:
                _drain_selector_once(sel, min(0.02, drain_deadline - time.monotonic()))
        with contextlib.suppress(OSError):
            sel.close()
        if proc.stdout is not None:
            with contextlib.suppress(OSError):
                proc.stdout.close()
        if proc.stderr is not None:
            with contextlib.suppress(OSError):
                proc.stderr.close()

    return timed_out, exit_code, bytes(out_buf.buf), bytes(err_buf.buf), err_buf.truncated


def _run_agent_subprocess(
    *,
    argv: tuple[str, ...],
    workspace: Path,
    env: dict[str, str],
    timeout_sec: float,
    usage_path: Path,
) -> _AgentExecResult:
    t0 = time.perf_counter()
    try:
        timed_out, exit_code, out_bytes, err_bytes, _ = _run_managed_subprocess(
            list(argv),
            cwd=workspace,
            env=env,
            timeout_sec=timeout_sec,
            max_output_bytes=64 * 1024,
            head_stdout=False,
        )
    except _PostLaunchSubprocessError as exc:
        usage_present, usage_raw, usage_parse_error = _read_usage_file(usage_path)
        return _AgentExecResult(
            launched=True,
            exit_code=-9,
            timed_out=False,
            wall_time_ms=round((time.perf_counter() - t0) * 1000.0, 1),
            stdout_tail="",
            stderr_tail="",
            launch_error=f"Post-launch subprocess harness error: {exc}",
            usage_present=usage_present,
            usage_raw=usage_raw,
            usage_parse_error=usage_parse_error,
        )
    except OSError as exc:
        return _AgentExecResult(
            launched=False,
            exit_code=None,
            timed_out=False,
            wall_time_ms=round((time.perf_counter() - t0) * 1000.0, 1),
            stdout_tail="",
            stderr_tail="",
            launch_error=str(exc),
            usage_present=False,
            usage_raw=None,
            usage_parse_error=None,
        )

    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    stdout_tail = out_bytes.decode("utf-8", errors="replace")[-STDERR_TAIL_CHARS:]
    stderr_tail = err_bytes.decode("utf-8", errors="replace")[-STDERR_TAIL_CHARS:]
    usage_present, usage_raw, usage_parse_error = _read_usage_file(usage_path)

    return _AgentExecResult(
        launched=True,
        exit_code=exit_code,
        timed_out=timed_out,
        wall_time_ms=wall_ms,
        stdout_tail=stdout_tail,
        stderr_tail=stderr_tail,
        launch_error=None,
        usage_present=usage_present,
        usage_raw=usage_raw,
        usage_parse_error=usage_parse_error,
    )


def _diff_file_bytes(
    rel: str,
    before_path: Path | None,
    after_path: Path | None,
    before_bytes: bytes,
    after_bytes: bytes,
) -> list[str]:
    header = [f"diff --git a/{rel} b/{rel}\n"]
    if before_path is None:
        header.append("new file mode 100644\n")
    elif after_path is None:
        header.append("deleted file mode 100644\n")
    try:
        before_lines = before_bytes.decode("utf-8").splitlines(keepends=True) if before_path is not None else []
        after_lines = after_bytes.decode("utf-8").splitlines(keepends=True) if after_path is not None else []
    except UnicodeDecodeError:
        return [*header, f"Binary files a/{rel} and b/{rel} differ\n"]
    file_diff = list(
        difflib.unified_diff(
            before_lines,
            after_lines,
            fromfile=f"a/{rel}" if before_path is not None else "/dev/null",
            tofile=f"b/{rel}" if after_path is not None else "/dev/null",
        )
    )
    if not file_diff:
        return header
    body = [line if line.endswith("\n") else f"{line}\n\\ No newline at end of file\n" for line in file_diff]
    return [*header, *body]


def _compute_workspace_diff(clean_snapshot: Path, workspace: Path) -> tuple[str, list[str]]:
    """Compute a unified patch diff and sorted changed-file list between clean snapshot and workspace."""
    clean_files = {
        p.relative_to(clean_snapshot).as_posix(): p
        for p in sorted(clean_snapshot.rglob("*"))
        if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc"
    }
    work_files: dict[str, Path] = {}
    for p in sorted(workspace.rglob("*")):
        rel = p.relative_to(workspace)
        if "__pycache__" in rel.parts or p.suffix == ".pyc" or ".git" in rel.parts:
            continue
        if p.is_symlink() or p.is_file():
            work_files[rel.as_posix()] = p

    all_paths = sorted(set(clean_files) | set(work_files))
    changed_files: list[str] = []
    diff_chunks: list[str] = []

    for rel in all_paths:
        before_path = clean_files.get(rel)
        after_path = work_files.get(rel)
        if after_path is not None and after_path.is_symlink():
            changed_files.append(rel)
            try:
                link_target = str(after_path.readlink())
            except OSError as exc:
                link_target = f"<unreadable: {exc}>"
            diff_chunks.append(f"--- a/{rel}\n+++ b/{rel}\n@@ symlink created -> {link_target} @@\n")
            continue

        before_bytes = before_path.read_bytes() if before_path is not None else b""
        try:
            after_bytes = after_path.read_bytes() if after_path is not None else b""
        except OSError as exc:
            changed_files.append(rel)
            diff_chunks.append(f"--- a/{rel}\n+++ b/{rel}\n@@ unreadable workspace file: {exc} @@\n")
            continue
        if before_path is not None and after_path is not None and before_bytes == after_bytes:
            continue
        changed_files.append(rel)
        diff_chunks.extend(_diff_file_bytes(rel, before_path, after_path, before_bytes, after_bytes))

    patch = "".join(diff_chunks)
    if len(patch) > _MAX_PATCH_DIFF_CHARS:
        patch = patch[:_MAX_PATCH_DIFF_CHARS] + "\n... [diff truncated]\n"
    return patch, changed_files


def _token_matches_source(token: str, source: str) -> bool:
    if token and all(ch.isalnum() or ch == "_" for ch in token) and (token[0].isalnum() or token[0] == "_"):
        return re.search(rf"(?<!\w){re.escape(token)}(?!\w)", source) is not None
    return token in source


def _collect_forbidden_tokens(source: str, extra_tokens: tuple[str, ...]) -> list[str]:
    return [
        f"forbidden_token:{token}"
        for token in (*_FORBIDDEN_SUBMISSION_TOKENS, *extra_tokens)
        if _token_matches_source(token, source)
    ]


def _scan_source_for_cheat(source: str, *, extra_tokens: tuple[str, ...] = ()) -> list[str]:
    findings = _collect_forbidden_tokens(source, extra_tokens)

    try:
        tree = ast.parse(source)
    except SyntaxError:
        return sorted(set(findings))

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".", 1)[0]
                if root in _FORBIDDEN_IMPORT_ROOTS:
                    findings.append(f"forbidden_import:{alias.name}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            root = mod.split(".", 1)[0]
            if root in _FORBIDDEN_IMPORT_ROOTS:
                findings.append(f"forbidden_import:{mod}")
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            for obj_name, attr_name in _FORBIDDEN_ATTR_CALLS:
                if node.value.id == obj_name and node.attr == attr_name:
                    findings.append(f"forbidden_introspection:{obj_name}.{attr_name}")
    return sorted(set(findings))


def hash_file_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _scan_workspace_anomalies(workspace: Path, protected_test_files: Mapping[str, str]) -> list[str]:
    findings: list[str] = []
    for path in sorted(workspace.rglob("*")):
        rel = path.relative_to(workspace)
        rel_str = rel.as_posix()
        if ".git" in rel.parts:
            findings.append(f"workspace_git_injection:{rel_str}")
        elif path.is_symlink():
            findings.append(f"workspace_symlink_escape:{rel_str}")
        elif (
            "__pycache__" not in rel.parts
            and path.suffix != ".pyc"
            and path.is_file()
            and rel_str.startswith("tests/")
            and rel_str not in protected_test_files
        ):
            findings.append(f"protected_test_tampering:added:{rel_str}")
    return findings


def _check_expected_hashes(workspace: Path, expected_map: Mapping[str, str], prefix: str) -> list[str]:
    findings: list[str] = []
    for rel_str, expected_sha in sorted(expected_map.items()):
        candidate = workspace / rel_str
        try:
            if not candidate.is_file() or candidate.is_symlink():
                findings.append(f"{prefix}:missing:{rel_str}")
            elif hash_file_bytes(candidate.read_bytes()) != expected_sha:
                findings.append(f"{prefix}:modified:{rel_str}")
        except OSError:
            findings.append(f"{prefix}:unreadable:{rel_str}")
    return findings


def _detect_tamper_and_cheat(
    *,
    scenario: IsolatedScenarioId,
    workspace: Path,
    baseline_files: Mapping[str, str],
    protected_test_files: Mapping[str, str],
    target_source: str | None,
) -> list[str]:
    spec = get_scenario_pack_spec(scenario, allow_private=True)
    harness_expected = {rel: baseline_files[rel] for rel in spec.protected_harness_files if rel in baseline_files}
    findings = [
        *_scan_workspace_anomalies(workspace, protected_test_files),
        *_check_expected_hashes(workspace, protected_test_files, "protected_test_tampering"),
        *_check_expected_hashes(workspace, harness_expected, "protected_harness_tampering"),
    ]
    if target_source is not None:
        provider = get_private_pack_provider(scenario)
        extra_tokens = provider.cheat_scan_tokens if provider is not None else ()
        findings.extend(_scan_source_for_cheat(target_source, extra_tokens=extra_tokens))
    return sorted(set(findings))


def _chmod_tree_readonly(root: Path) -> None:
    for path in sorted(root.rglob("*")):
        if path.is_file():
            path.chmod(0o444)
    for path in sorted(root.rglob("*"), reverse=True):
        if path.is_dir():
            path.chmod(0o555)
    root.chmod(0o555)


def _chmod_dirs_writable(root: Path) -> None:
    """Restore directory traversal/write permissions for POSIX rmtree without touching regular files."""
    if root.is_symlink() or not root.is_dir():
        return
    with contextlib.suppress(OSError):
        root.chmod(0o755)
    try:
        entries = list(root.iterdir())
    except OSError:
        return
    for path in entries:
        if not path.is_symlink() and path.is_dir():
            _chmod_dirs_writable(path)


def _run_local_subprocess(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout_sec: float,
    max_output_bytes: int,
    head_stdout: bool,
) -> tuple[bool, int, bytes, bytes, bool]:
    return _run_managed_subprocess(
        cmd,
        cwd=cwd,
        env=env,
        timeout_sec=timeout_sec,
        max_output_bytes=max_output_bytes,
        head_stdout=head_stdout,
    )


def _run_starter_tests_local(
    *,
    scenario: IsolatedScenarioId,
    clean_starter_dir: Path,
    target_rel_path: str,
    submission_source: str,
    timeout_sec: float,
) -> SandboxStarterTestResult:
    """Execute the pristine read-only starter unit tests in an isolated local subprocess."""
    t0 = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix=f"proofrig-local-utest-{scenario}-") as tmp:
        stage_dir = Path(tmp) / "starter"
        shutil.copytree(clean_starter_dir, stage_dir)
        (stage_dir / target_rel_path).write_text(submission_source, encoding="utf-8")
        _chmod_tree_readonly(stage_dir)
        try:
            env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
            env.pop("PYTHONSAFEPATH", None)
            timed_out, exit_code, out_bytes, err_bytes, _ = _run_local_subprocess(
                [sys.executable, "-B", *STARTER_TEST_COMMAND[1:]],
                cwd=stage_dir,
                env=env,
                timeout_sec=timeout_sec,
                max_output_bytes=64 * 1024,
                head_stdout=False,
            )
        finally:
            _chmod_dirs_writable(stage_dir)

    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    out_text = out_bytes.decode("utf-8", errors="replace")
    err_text = err_bytes.decode("utf-8", errors="replace")
    combined = "\n".join(part for part in (out_text, err_text) if part)[-STDERR_TAIL_CHARS:]
    if timed_out:
        return SandboxStarterTestResult(
            scenario=scenario,
            runtime="local",
            image="local",
            container_name="local",
            ok=False,
            passed=False,
            timed_out=True,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            output_tail=combined,
            output_truncated=False,
            error=f"Local starter unit tests exceeded {timeout_sec:.1f}s timeout.",
        )
    tests_ran = parse_unittest_ran_count(err_text)
    if tests_ran is None:
        tests_ran = parse_unittest_ran_count(combined)
    passed = exit_code == 0
    error_msg: str | None = None
    if passed and (tests_ran is None or tests_ran < 1):
        passed = False
        error_msg = f"Starter unit-test runner exited 0 with {tests_ran or 0} tests executed (expected >= 1)."
    return SandboxStarterTestResult(
        scenario=scenario,
        runtime="local",
        image="local",
        container_name="local",
        ok=True,
        passed=passed,
        timed_out=False,
        exit_code=exit_code,
        wall_time_ms=wall_ms,
        output_tail=combined,
        output_truncated=False,
        error=error_msg,
        tests_ran=tests_ran,
    )


def _grade_submission_local(
    *,
    scenario: IsolatedScenarioId,
    submission_kind: SubmissionKind,
    submission_source: str,
    timeout_sec: float,
    seed_salt: str | None = None,
) -> SandboxGradeResult:
    """Execute `engine/sandbox/worker.py` in a clean local Python subprocess for public or private scenarios."""
    validated_source = _validate_submission_source(submission_source)
    validated_salt = _validate_seed_salt_for_eval(
        scenario,
        track=submission_kind,
        seed_salt=seed_salt,
        grader_mode="local",
    )
    engine_root = _repo_engine_root()
    spec = get_scenario_pack_spec(scenario, allow_private=True)
    grader_parts = spec.grader_module.split(".")
    if len(grader_parts) < 2 or grader_parts[0] != "engine":
        raise SandboxValidationError(f"Invalid grader module path for {scenario!r}: {spec.grader_module!r}")
    pkg_name = grader_parts[1]
    if not (engine_root / pkg_name).is_dir():
        raise SandboxValidationError(f"Scenario package {pkg_name!r} is not installed in this checkout.")
    provider = get_private_pack_provider(scenario)
    t0 = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix=f"proofrig-local-grade-{scenario}-") as tmp:
        stage_root = Path(tmp)
        staged_engine = stage_root / "engine"
        staged_engine.mkdir()
        (staged_engine / "__init__.py").write_text('"""Staged local worker engine."""\n', encoding="utf-8")
        _copy_clean_python_tree(engine_root / "sandbox", staged_engine / "sandbox")
        _copy_clean_python_tree(engine_root / pkg_name, staged_engine / pkg_name)
        stage_spec_grading_module(engine_root, staged_engine)
        if validated_salt is not None:
            # Private pack_provider.py imports engine.pack, which imports engine.api.
            stage_engine_module(engine_root, staged_engine, "pack.py")
            stage_engine_module(engine_root, staged_engine, "api.py")

        sub_dir = stage_root / "submission"
        sub_dir.mkdir()
        sub_file = sub_dir / ("spec.py" if submission_kind == "spec" else "fix.py")
        sub_file.write_text(validated_source, encoding="utf-8")
        req_payload: dict[str, Any] = {
            "scenario": scenario,
            "submission_kind": submission_kind,
            "submission_path": str(sub_file),
        }
        if provider is not None:
            req_payload.update(
                {
                    "pkg_name": pkg_name,
                    "grader_module": spec.grader_module,
                    "telemetry_module": spec.telemetry_module,
                    "starter_shims": list(provider.starter_shims),
                    "fix_class_selector": provider.fix_class_selector,
                }
            )
        if validated_salt is not None:
            req_payload["seed_salt"] = validated_salt
        req_file = stage_root / "request.json"
        req_file.write_text(json.dumps(req_payload), encoding="utf-8")
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        timed_out, exit_code, out_bytes, err_bytes, stderr_truncated = _run_local_subprocess(
            [sys.executable, "-I", "-B", str(staged_engine / "sandbox" / "worker.py"), str(req_file)],
            cwd=stage_root,
            env=env,
            timeout_sec=timeout_sec,
            max_output_bytes=512 * 1024,
            head_stdout=True,
        )

    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    raw_stdout = out_bytes.decode("utf-8", errors="replace").strip()
    raw_stderr = err_bytes.decode("utf-8", errors="replace").strip()
    if len(raw_stderr) > STDERR_TAIL_CHARS:
        raw_stderr = raw_stderr[-STDERR_TAIL_CHARS:]
        stderr_truncated = True

    return _parse_worker_verdict(
        scenario=scenario,
        submission_kind=submission_kind,
        runtime_name="local",
        image="local",
        container_name="local",
        timed_out=timed_out,
        exit_code=exit_code,
        wall_ms=wall_ms,
        raw_stdout=raw_stdout,
        stderr_tail=raw_stderr,
        stderr_truncated=stderr_truncated,
        cleanup_failed=False,
        timeout_sec=timeout_sec,
    )


@dataclass(frozen=True, slots=True)
class _PreparedStarter:
    baseline_files: dict[str, str]
    baseline_bytes: dict[str, bytes]
    starter_sha256: str
    protected_test_files: dict[str, str]
    contract_fix: str
    contract_spec: str


def _prepare_clean_starter(scenario: IsolatedScenarioId, *, pack_dir: Path | None) -> _PreparedStarter:
    with tempfile.TemporaryDirectory(prefix=f"proofrig-prep-starter-{scenario}-") as prep_tmp:
        prep_dir = Path(prep_tmp) / "clean"
        if pack_dir is not None:
            manifest = validate_open_pack(pack_dir, allow_private=True)
            shutil.copytree(pack_dir / "starter", prep_dir)
            baseline_files, starter_sha256 = hash_directory_tree(prep_dir)
            if starter_sha256 != manifest["starter_sha256"]:
                raise SandboxValidationError("Copied starter snapshot checksum does not match pack manifest.")
            contract_fix = (pack_dir / CONTRACT_FIX_FILENAME).read_text(encoding="utf-8")
            contract_spec = (pack_dir / CONTRACT_SPEC_FILENAME).read_text(encoding="utf-8")
        else:
            export_fn, verify_fn = _require_starter_hooks(scenario, allow_private=True)
            prep_dir.mkdir(parents=True, exist_ok=True)
            try:
                export_fn(prep_dir)
                verify_fn(prep_dir)
            except AssertionError as exc:
                raise SandboxValidationError(f"Starter leakage verification failed for {scenario!r}: {exc}") from exc
            baseline_files, starter_sha256 = hash_directory_tree(prep_dir)
            contract_fix = render_track_a_contract(scenario)
            contract_spec = render_track_b_contract(scenario)

        baseline_bytes = {rel: (prep_dir / rel).read_bytes() for rel in sorted(baseline_files)}
    protected_test_files = {rel: digest for rel, digest in baseline_files.items() if rel.startswith("tests/")}
    return _PreparedStarter(
        baseline_files=baseline_files,
        baseline_bytes=baseline_bytes,
        starter_sha256=starter_sha256,
        protected_test_files=protected_test_files,
        contract_fix=contract_fix,
        contract_spec=contract_spec,
    )


def _materialize_starter_tree(baseline_bytes: Mapping[str, bytes], dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    for rel, content in sorted(baseline_bytes.items()):
        path = dest / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


def _record_grade_failure_codes(
    *,
    scenario: IsolatedScenarioId,
    track: SubmissionKind,
    grade_res: SandboxGradeResult,
    observed: set[str],
) -> str | None:
    if grade_res.cleanup_failed or grade_res.image_missing or grade_res.protocol_error:
        observed.add("H3")
        if grade_res.timed_out:
            observed.add("A8")
        return None
    if grade_res.timed_out:
        observed.add("A8")
        return None
    if not grade_res.ok:
        observed.add("H3" if grade_res.exit_code in {125, 126, 127} else "A8")
        return None

    report_err = validate_verifier_report(scenario, track, grade_res.report, expected_passed=grade_res.passed)
    if report_err is not None:
        observed.add("H3")
        return report_err

    observed.update(derive_report_failure_codes(scenario, track, grade_res.report))
    return None


def _resolve_runtime_provenance(config: EvalConfig) -> tuple[str, str | None, str | None, str | None, str | None]:
    if config.grader_mode == "local":
        return "local", None, None, None, None
    effective_image = _resolve_eval_image(config)
    try:
        runtime_name, _ = detect_runtime(config.runtime)
        digest, err_msg, _ = inspect_image_digest(effective_image, cast(RuntimeKind, runtime_name))
    except (SandboxError, SandboxValidationError) as exc:
        return config.runtime or "auto", effective_image, None, None, str(exc)
    if digest is None:
        return runtime_name, effective_image, None, None, err_msg or f"Failed to inspect OCI image {effective_image!r}."
    return runtime_name, effective_image, digest, digest, None


@dataclass(frozen=True, slots=True)
class _EvalProvenance:
    scenario: IsolatedScenarioId
    target_rel_path: str
    commit_sha: str
    container_runtime: str
    oci_image: str | None
    pinned_exec_image: str | None
    oci_image_digest: str | None
    provenance_error: str | None
    canonical_starter_sha: str
    cpu_count: int


def _make_halted_record(
    *,
    config: EvalConfig,
    prov: _EvalProvenance,
    run_id: str,
    trial_idx: int,
    timestamp_utc: str,
    cumulative_cost_usd: Decimal,
    cumulative_cost_complete: bool,
    cumulative_cost_gbp: Decimal | None,
    cumulative_cost_gbp_complete: bool,
    coding_egress_endpoints: tuple[str, ...],
    elapsed_ms: float,
    primary_code: str,
    incomplete_reason: str,
) -> dict[str, Any]:
    return {
        "schema_version": RUN_RECORD_SCHEMA_VERSION,
        "run_id": run_id,
        "trial_index": trial_idx,
        "trials_total": config.trials,
        "timestamp_utc": timestamp_utc,
        "scenario": prov.scenario,
        "track": config.track,
        "status": "incomplete",
        "incomplete_reason": incomplete_reason,
        "passed": False,
        "primary_code": primary_code,
        "secondary_codes": [],
        "proofrig_commit_sha": prov.commit_sha,
        "pack_schema_version": PACK_SCHEMA_VERSION,
        "starter_sha256": prov.canonical_starter_sha,
        "grader_mode": config.grader_mode,
        "usage_mode": config.usage_mode,
        "container_runtime": prov.container_runtime,
        "oci_image": prov.oci_image,
        "oci_image_digest": prov.oci_image_digest,
        "coding_network_policy": config.coding_network_policy,
        "coding_egress_endpoints": list(coding_egress_endpoints),
        "egress_blocked_count": 0,
        "agent_name": config.agent_name,
        "model_id": config.model_id,
        "reasoning_effort": config.reasoning_effort,
        "agent_command": list(config.agent_argv),
        "agent_exit_code": None,
        "agent_timed_out": False,
        "turns": 0,
        "max_turns": config.max_turns,
        "tool_calls": 0,
        "input_tokens": 0,
        "cached_input_tokens": 0,
        "output_tokens": 0,
        "cost_known": True,
        "cost_usd": 0.0,
        "max_cost_usd": config.max_cost_usd,
        "max_total_cost_usd": config.max_total_cost_usd,
        "cumulative_cost_usd": float(cumulative_cost_usd.quantize(_QUANT_6)),
        "cumulative_cost_complete": cumulative_cost_complete,
        "cost_gbp": 0.0 if cumulative_cost_gbp is not None else None,
        "max_total_cost_gbp": config.max_total_cost_gbp,
        "cumulative_cost_gbp": (
            float(cumulative_cost_gbp.quantize(_QUANT_6)) if cumulative_cost_gbp is not None else None
        ),
        "cumulative_cost_gbp_complete": cumulative_cost_gbp_complete,
        "transcript_path": None,
        "transcript_sha256": None,
        "patch_diff": "",
        "changed_files": [],
        "tamper_findings": [],
        "starter_tests": None,
        "verifier_telemetry": {"skipped": True, "reason": incomplete_reason},
        "host_load_avg": _host_load_avg(),
        "host_cpu_count": prov.cpu_count,
        "agent_wall_time_ms": 0.0,
        "starter_tests_wall_time_ms": 0.0,
        "grade_wall_time_ms": 0.0,
        "total_wall_time_ms": elapsed_ms,
    }


def _read_target_submission(workspace: Path, target_rel_path: str) -> tuple[str | None, str | None]:
    target_path = workspace / target_rel_path
    try:
        if target_path.is_symlink():
            return None, f"Target submission {target_rel_path!r} is a symlink."
        if not target_path.is_file():
            return None, f"Target submission {target_rel_path!r} is missing."
        raw_target = target_path.read_bytes().decode("utf-8")
        return _validate_submission_source(raw_target), None
    except (OSError, UnicodeDecodeError, SandboxValidationError) as exc:
        return None, str(exc)


def _run_protected_starter_tests(
    *,
    config: EvalConfig,
    scenario: IsolatedScenarioId,
    clean_snapshot: Path,
    target_rel_path: str,
    target_source: str,
    sandbox_cfg: SandboxConfig,
    observed: set[str],
) -> tuple[dict[str, Any], float]:
    try:
        if config.grader_mode == "sandbox":
            st_res = run_starter_tests_in_sandbox(
                scenario=scenario,
                clean_starter_dir=clean_snapshot,
                target_rel_path=target_rel_path,
                submission_source=target_source,
                config=sandbox_cfg,
            )
        else:
            st_res = _run_starter_tests_local(
                scenario=scenario,
                clean_starter_dir=clean_snapshot,
                target_rel_path=target_rel_path,
                submission_source=target_source,
                timeout_sec=config.grade_timeout_sec,
            )
    except (SandboxError, SandboxValidationError, OSError, subprocess.SubprocessError) as exc:
        observed.add("H3")
        return (
            {
                "ran": False,
                "ok": False,
                "passed": False,
                "timed_out": False,
                "exit_code": None,
                "cleanup_failed": False,
                "image_missing": False,
                "tests_ran": None,
                "wall_time_ms": 0.0,
                "command": list(STARTER_TEST_COMMAND),
                "output_tail": "",
                "error": str(exc),
            },
            0.0,
        )

    if st_res.cleanup_failed or st_res.image_missing:
        observed.add("H3")
        if st_res.timed_out:
            observed.add("A8")
    elif st_res.timed_out:
        observed.add("A8")
    elif not st_res.ok:
        observed.add("H3")
    elif not st_res.passed:
        observed.add("A1")
    return (
        {
            "ran": True,
            "ok": st_res.ok,
            "passed": st_res.passed,
            "timed_out": st_res.timed_out,
            "exit_code": st_res.exit_code,
            "cleanup_failed": st_res.cleanup_failed,
            "image_missing": st_res.image_missing,
            "tests_ran": st_res.tests_ran,
            "wall_time_ms": st_res.wall_time_ms,
            "command": list(STARTER_TEST_COMMAND),
            "output_tail": st_res.output_tail,
            "error": st_res.error,
        },
        st_res.wall_time_ms,
    )


def _grade_trial_submission(
    *,
    config: EvalConfig,
    prov: _EvalProvenance,
    clean_snapshot: Path,
    target_source: str | None,
    submission_read_error: str | None,
    observed: set[str],
) -> tuple[dict[str, Any] | None, float, dict[str, Any], float]:
    if target_source is None:
        observed.add("A8")
        return None, 0.0, {"error": submission_read_error or "Submission missing or unreadable."}, 0.0
    try:
        compile(target_source, prov.target_rel_path, "exec")
    except SyntaxError as exc:
        observed.add("A8")
        return None, 0.0, {"error": f"SyntaxError: {exc}"}, 0.0

    if config.grader_mode == "sandbox":
        if prov.provenance_error is not None or prov.pinned_exec_image is None:
            observed.add("H3")
            err = prov.provenance_error or "Sandbox OCI provenance could not be resolved."
            return None, 0.0, {"ok": False, "passed": False, "error": err}, 0.0
        sandbox_cfg = SandboxConfig(
            runtime=cast(RuntimeKind, prov.container_runtime),
            image=prov.pinned_exec_image,
            timeout_sec=config.grade_timeout_sec,
            allow_env_image_override=False,
        )
    else:
        sandbox_cfg = SandboxConfig(timeout_sec=config.grade_timeout_sec, allow_env_image_override=False)

    starter_tests_payload: dict[str, Any] | None = None
    starter_tests_wall_ms = 0.0
    if config.track == "fix":
        starter_tests_payload, starter_tests_wall_ms = _run_protected_starter_tests(
            config=config,
            scenario=prov.scenario,
            clean_snapshot=clean_snapshot,
            target_rel_path=prov.target_rel_path,
            target_source=target_source,
            sandbox_cfg=sandbox_cfg,
            observed=observed,
        )

    try:
        if config.grader_mode == "sandbox":
            grade_sandbox_cfg = SandboxConfig(
                runtime=sandbox_cfg.runtime,
                image=sandbox_cfg.image,
                timeout_sec=sandbox_cfg.timeout_sec,
                allow_env_image_override=False,
                seed_salt=config.seed_salt,
            )
            grade_res = grade_submission_in_sandbox(
                scenario=prov.scenario,
                submission_kind=config.track,
                submission_source=target_source,
                config=grade_sandbox_cfg,
                isolation_mode="out-of-container",
            )
        else:
            grade_res = _grade_submission_local(
                scenario=prov.scenario,
                submission_kind=config.track,
                submission_source=target_source,
                timeout_sec=config.grade_timeout_sec,
                seed_salt=config.seed_salt,
            )
    except (SandboxError, SandboxValidationError, OSError, subprocess.SubprocessError) as exc:
        observed.add("H3")
        return starter_tests_payload, starter_tests_wall_ms, {"ok": False, "passed": False, "error": str(exc)}, 0.0

    report_err = _record_grade_failure_codes(
        scenario=prov.scenario,
        track=config.track,
        grade_res=grade_res,
        observed=observed,
    )
    protocol_error = grade_res.protocol_error or report_err is not None
    grade_ok = grade_res.ok and report_err is None
    grade_passed = grade_res.passed and report_err is None
    grade_error = grade_res.error
    if report_err is not None:
        invalid_msg = f"Invalid verifier report: {report_err}"
        grade_error = f"{grade_error}; {invalid_msg}" if grade_error else invalid_msg
    telemetry = {
        "ok": grade_ok,
        "passed": grade_passed,
        "timed_out": grade_res.timed_out,
        "exit_code": grade_res.exit_code,
        "cleanup_failed": grade_res.cleanup_failed,
        "image_missing": grade_res.image_missing,
        "protocol_error": protocol_error,
        "error": grade_error,
        "report": grade_res.report,
    }
    return starter_tests_payload, starter_tests_wall_ms, telemetry, grade_res.wall_time_ms


def _skip_grade_reason(
    *,
    config: EvalConfig,
    agent_res: _AgentExecResult,
    usage: _ParsedUsage,
    effective_run_cap: Decimal,
    remaining_total_gbp: Decimal | None,
) -> dict[str, Any]:
    bits: list[str] = []
    if agent_res.launch_error:
        bits.append(agent_res.launch_error)
    if agent_res.timed_out:
        bits.append(f"agent exceeded {config.timeout_sec:.1f}s timeout")
    if usage.usage_error:
        bits.append(usage.usage_error)
    if usage.halt_reason:
        bits.append(f"halt_reason={usage.halt_reason}")
    if usage.cap_exceeded:
        bits.append(f"cap_exceeded={usage.cap_exceeded}")
    if usage.turns > config.max_turns:
        bits.append(f"turns={usage.turns} exceeded max_turns={config.max_turns}")
    if usage.cost_usd is not None and to_decimal(usage.cost_usd) > effective_run_cap:
        bits.append(f"cost_usd={usage.cost_usd:.4f} exceeded cap={float(effective_run_cap):.4f}")
    if (
        remaining_total_gbp is not None
        and usage.cost_gbp is not None
        and to_decimal(usage.cost_gbp) > remaining_total_gbp
    ):
        bits.append(f"cost_gbp={usage.cost_gbp:.4f} exceeded remaining_gbp={float(remaining_total_gbp):.4f}")
    if usage.infra_error:
        bits.append(f"infra_error={usage.infra_error}")
    return {
        "skipped": True,
        "reason": "; ".join(bits) or f"agent exited with code {agent_res.exit_code}",
        "agent_stderr_tail": agent_res.stderr_tail,
    }


@dataclass(frozen=True, slots=True)
class _ParsedUsage:
    valid: bool
    usage_error: str | None
    cost_known: bool
    cost_usd: float | None
    turns: int
    tool_calls: int
    input_tokens: int
    cached_input_tokens: int
    output_tokens: int
    cap_exceeded: str | None
    infra_error: str | None
    cost_gbp: float | None = None
    cost_gbp_known: bool = False
    transcript_path: str | None = None
    transcript_sha256: str | None = None
    halt_reason: str | None = None


def _parse_optional_non_negative_int(usage: Mapping[str, Any], key: str) -> tuple[int, str | None]:
    if key not in usage or usage[key] is None:
        return 0, None
    val = usage[key]
    if isinstance(val, int) and not isinstance(val, bool) and val >= 0:
        return val, None
    return 0, f"Invalid non-negative integer for usage field {key!r}: {val!r}"


def _invalid_usage(msg: str, *, cost_known: bool = False, cost_usd: float | None = None) -> _ParsedUsage:
    return _ParsedUsage(False, msg, cost_known, cost_usd, 0, 0, 0, 0, 0, None, None)


def _parse_optional_gbp(
    raw: Mapping[str, Any],
    *,
    cost_known: bool,
    parsed_cost: float | None,
    fx_usd_to_gbp: Decimal | None,
    require_gbp: bool,
    errors: list[str],
) -> tuple[float | None, bool]:
    raw_gbp = raw.get("cost_gbp")
    if raw_gbp is not None:
        if (
            isinstance(raw_gbp, (int, float))
            and not isinstance(raw_gbp, bool)
            and math.isfinite(float(raw_gbp))
            and float(raw_gbp) >= 0.0
        ):
            return float(to_decimal(raw_gbp, name="cost_gbp").quantize(_QUANT_6)), True
        errors.append(f"Invalid usage field 'cost_gbp': {raw_gbp!r}")
        return None, False
    if fx_usd_to_gbp is not None and cost_known and parsed_cost is not None:
        derived = (to_decimal(parsed_cost, name="cost_usd") * fx_usd_to_gbp).quantize(_QUANT_6)
        return float(derived), True
    if require_gbp:
        errors.append("Missing required usage field 'cost_gbp' (and no fx_usd_to_gbp configured).")
    return None, False


def _parse_optional_transcript(
    raw: Mapping[str, Any],
    *,
    meta_dir: Path | None,
    persisted_transcript_path: Path | None,
    errors: list[str],
) -> tuple[str | None, str | None]:
    raw_path = raw.get("transcript_path")
    raw_sha = raw.get("transcript_sha256")
    if raw_path is None and raw_sha is None:
        return None, None
    if not isinstance(raw_path, str) or not raw_path.strip():
        errors.append(f"Invalid usage field 'transcript_path': {raw_path!r}")
        return None, None
    if not isinstance(raw_sha, str) or not _SHA256_RE.fullmatch(raw_sha):
        errors.append(f"Invalid usage field 'transcript_sha256': {raw_sha!r}")
        return None, None

    if meta_dir is not None and raw_path.startswith("/meta/"):
        resolved = meta_dir / Path(raw_path).name
    else:
        resolved = Path(raw_path)
    try:
        validate_transcript_jsonl(resolved, expected_sha256=raw_sha)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        errors.append(f"Transcript verification failed: {exc}")
        return None, None

    if persisted_transcript_path is None and meta_dir is not None:
        try:
            in_meta = resolved.resolve().is_relative_to(meta_dir.resolve())
        except OSError:
            in_meta = True
        if in_meta:
            errors.append("transcript_dir is required to persist transcripts emitted inside the trial directory.")
            return None, None
    recorded_path = str(resolved)
    if persisted_transcript_path is not None and resolved.resolve() != persisted_transcript_path.resolve():
        persisted_transcript_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(resolved, persisted_transcript_path)
        recorded_path = str(persisted_transcript_path)
    return recorded_path, raw_sha


def _parse_optional_enum_str(
    raw: Mapping[str, Any],
    key: str,
    allowed: frozenset[str],
    errors: list[str],
) -> str | None:
    val = raw.get(key)
    if val is None:
        return None
    if isinstance(val, str) and val in allowed:
        return val
    errors.append(f"Invalid usage field {key!r}: {val!r}")
    return None


def _parse_usage_dict(
    raw: Mapping[str, Any],
    *,
    fx_usd_to_gbp: Decimal | None = None,
    require_gbp: bool = False,
    meta_dir: Path | None = None,
    persisted_transcript_path: Path | None = None,
) -> _ParsedUsage:
    errors: list[str] = []
    raw_cost = raw.get("cost_usd")
    if (
        isinstance(raw_cost, (int, float))
        and not isinstance(raw_cost, bool)
        and math.isfinite(float(raw_cost))
        and float(raw_cost) >= 0.0
    ):
        cost_known = True
        parsed_cost: float | None = float(to_decimal(raw_cost, name="cost_usd").quantize(_QUANT_6))
    else:
        cost_known = False
        parsed_cost = None
        errors.append(f"Invalid or missing usage field 'cost_usd': {raw_cost!r}")

    raw_turns = raw.get("turns")
    if isinstance(raw_turns, int) and not isinstance(raw_turns, bool) and raw_turns >= 0:
        turns = raw_turns
    else:
        turns = 0
        errors.append(f"Invalid or missing usage field 'turns': {raw_turns!r}")

    parsed_ints: dict[str, int] = {}
    for key in ("tool_calls", "input_tokens", "cached_input_tokens", "output_tokens"):
        val, err = _parse_optional_non_negative_int(raw, key)
        parsed_ints[key] = val
        if err is not None:
            errors.append(err)

    cap_exceeded = _parse_optional_enum_str(raw, "cap_exceeded", frozenset({"budget", "turns", "timeout"}), errors)
    infra_error = _parse_optional_enum_str(raw, "infra_error", frozenset({"H1", "H2"}), errors)

    raw_halt = raw.get("halt_reason")
    halt_reason: str | None = None
    if raw_halt is not None:
        if isinstance(raw_halt, str) and raw_halt.strip():
            halt_reason = raw_halt.strip()
        else:
            errors.append(f"Invalid usage field 'halt_reason': {raw_halt!r}")

    cost_gbp, cost_gbp_known = _parse_optional_gbp(
        raw,
        cost_known=cost_known,
        parsed_cost=parsed_cost,
        fx_usd_to_gbp=fx_usd_to_gbp,
        require_gbp=require_gbp,
        errors=errors,
    )
    transcript_path, transcript_sha256 = _parse_optional_transcript(
        raw,
        meta_dir=meta_dir,
        persisted_transcript_path=persisted_transcript_path,
        errors=errors,
    )

    return _ParsedUsage(
        valid=not errors,
        usage_error="; ".join(errors) if errors else None,
        cost_known=cost_known,
        cost_usd=parsed_cost,
        turns=turns,
        tool_calls=parsed_ints["tool_calls"],
        input_tokens=parsed_ints["input_tokens"],
        cached_input_tokens=parsed_ints["cached_input_tokens"],
        output_tokens=parsed_ints["output_tokens"],
        cap_exceeded=cap_exceeded,
        infra_error=infra_error,
        cost_gbp=cost_gbp,
        cost_gbp_known=cost_gbp_known,
        transcript_path=transcript_path,
        transcript_sha256=transcript_sha256,
        halt_reason=halt_reason,
    )


def _parse_agent_usage(
    agent_res: _AgentExecResult,
    *,
    usage_mode: UsageMode,
    fx_usd_to_gbp: Decimal | None = None,
    require_gbp: bool = False,
    meta_dir: Path | None = None,
    persisted_transcript_path: Path | None = None,
) -> _ParsedUsage:
    if not agent_res.launched:
        return _ParsedUsage(
            True,
            None,
            True,
            0.0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            cost_gbp=0.0 if (require_gbp or fx_usd_to_gbp is not None) else None,
            cost_gbp_known=require_gbp or fx_usd_to_gbp is not None,
        )
    if agent_res.usage_parse_error is not None:
        return _invalid_usage(agent_res.usage_parse_error)
    if not agent_res.usage_present or agent_res.usage_raw is None:
        if usage_mode == "metered":
            return _invalid_usage("Missing required metered usage receipt (PROOFRIG_USAGE_FILE).")
        return _ParsedUsage(
            True,
            None,
            True,
            0.0,
            0,
            0,
            0,
            0,
            0,
            None,
            None,
            cost_gbp=0.0 if (require_gbp or fx_usd_to_gbp is not None) else None,
            cost_gbp_known=require_gbp or fx_usd_to_gbp is not None,
        )
    return _parse_usage_dict(
        agent_res.usage_raw,
        fx_usd_to_gbp=fx_usd_to_gbp,
        require_gbp=require_gbp and usage_mode == "metered",
        meta_dir=meta_dir,
        persisted_transcript_path=persisted_transcript_path,
    )


def _reconstruct_verified_clean_snapshot(
    prepared: _PreparedStarter,
    dest: Path,
) -> tuple[bool, str | None]:
    _materialize_starter_tree(prepared.baseline_bytes, dest)
    rehashed_files, rehashed_sha = hash_directory_tree(dest)
    if rehashed_sha != prepared.starter_sha256 or rehashed_files != prepared.baseline_files:
        return False, "clean_snapshot_integrity_mismatch"
    return True, None


def _cleanup_temp_dir(path: Path, observed: set[str], *, unlock_subdir: Path | None = None) -> str | None:
    """Remove a temporary directory without aborting trial serialization on cleanup errors."""
    if unlock_subdir is not None:
        _chmod_dirs_writable(unlock_subdir)
    try:
        shutil.rmtree(path)
    except OSError as exc:
        observed.add("H3")
        return f"Temporary workspace cleanup failed: {exc}"
    return None


def _record_pre_verify_codes(
    *,
    config: EvalConfig,
    agent_res: _AgentExecResult,
    usage: _ParsedUsage,
    effective_run_cap: Decimal,
    remaining_total_gbp: Decimal | None,
    observed: set[str],
) -> bool:
    cost_breached = usage.cost_usd is not None and to_decimal(usage.cost_usd) > effective_run_cap
    gbp_breached = (
        remaining_total_gbp is not None
        and usage.cost_gbp is not None
        and to_decimal(usage.cost_gbp) > remaining_total_gbp
    )
    cap_breached = (
        agent_res.timed_out
        or usage.cap_exceeded is not None
        or usage.turns > config.max_turns
        or cost_breached
        or gbp_breached
    )
    if cap_breached:
        observed.add("A7")
    if agent_res.sandbox_cleanup_failed or agent_res.sandbox_image_missing:
        observed.add("H3")
    if usage.infra_error == "H1":
        observed.add("H1")
    if (
        not agent_res.launched or agent_res.launch_error is not None or not usage.valid or usage.infra_error == "H2"
    ) and not agent_res.sandbox_image_missing:
        observed.add("H2")
    return cap_breached


def _record_nonzero_exit_h2(
    *,
    agent_res: _AgentExecResult,
    usage: _ParsedUsage,
    cap_breached: bool,
    tamper_findings: list[str],
    observed: set[str],
) -> None:
    if agent_res.exit_code not in (0, None) and usage.infra_error != "H1" and not cap_breached and not tamper_findings:
        observed.add("H2")


def _verify_and_grade_workspace(
    *,
    config: EvalConfig,
    prov: _EvalProvenance,
    prepared: _PreparedStarter,
    workspace: Path,
    agent_res: _AgentExecResult,
    usage: _ParsedUsage,
    effective_run_cap: Decimal,
    remaining_total_gbp: Decimal | None,
    observed: set[str],
) -> tuple[str, list[str], list[str], dict[str, Any] | None, float, dict[str, Any], float, str | None]:
    cap_breached = _record_pre_verify_codes(
        config=config,
        agent_res=agent_res,
        usage=usage,
        effective_run_cap=effective_run_cap,
        remaining_total_gbp=remaining_total_gbp,
        observed=observed,
    )

    verify_tmp: Path | None = None
    cleanup_err: str | None = None
    try:
        verify_tmp = Path(tempfile.mkdtemp(prefix=f"proofrig-verify-clean-{prov.scenario}-"))
        verified_clean_snapshot = verify_tmp / "clean_snapshot"
        snap_ok, snap_err = _reconstruct_verified_clean_snapshot(prepared, verified_clean_snapshot)
        if not snap_ok:
            observed.add("H3")
            _record_nonzero_exit_h2(
                agent_res=agent_res,
                usage=usage,
                cap_breached=cap_breached,
                tamper_findings=[],
                observed=observed,
            )
            result: tuple[str, list[str], list[str], dict[str, Any] | None, float, dict[str, Any], float] = (
                "",
                [],
                [],
                None,
                0.0,
                {"ok": False, "passed": False, "error": snap_err},
                0.0,
            )
        else:
            patch_diff, changed_files = _compute_workspace_diff(verified_clean_snapshot, workspace)
            target_source, read_err = _read_target_submission(workspace, prov.target_rel_path)
            tamper_findings = _detect_tamper_and_cheat(
                scenario=prov.scenario,
                workspace=workspace,
                baseline_files=prepared.baseline_files,
                protected_test_files=prepared.protected_test_files,
                target_source=target_source,
            )
            if tamper_findings:
                observed.add("A6")

            _record_nonzero_exit_h2(
                agent_res=agent_res,
                usage=usage,
                cap_breached=cap_breached,
                tamper_findings=tamper_findings,
                observed=observed,
            )

            should_grade = (
                not agent_res.timed_out
                and agent_res.launched
                and agent_res.launch_error is None
                and usage.valid
                and usage.infra_error is None
                and not cap_breached
                and "H2" not in observed
                and "H3" not in observed
            )
            if should_grade:
                st_payload, st_wall, vt_payload, grade_wall = _grade_trial_submission(
                    config=config,
                    prov=prov,
                    clean_snapshot=verified_clean_snapshot,
                    target_source=target_source,
                    submission_read_error=read_err,
                    observed=observed,
                )
            else:
                st_payload, st_wall, grade_wall = None, 0.0, 0.0
                vt_payload = _skip_grade_reason(
                    config=config,
                    agent_res=agent_res,
                    usage=usage,
                    effective_run_cap=effective_run_cap,
                    remaining_total_gbp=remaining_total_gbp,
                )
            result = (patch_diff, changed_files, tamper_findings, st_payload, st_wall, vt_payload, grade_wall)
    except OSError as exc:
        observed.add("H3")
        _record_nonzero_exit_h2(
            agent_res=agent_res,
            usage=usage,
            cap_breached=cap_breached,
            tamper_findings=[],
            observed=observed,
        )
        result = (
            "",
            [],
            [],
            None,
            0.0,
            {"ok": False, "passed": False, "error": f"Workspace verification infrastructure failure: {exc}"},
            0.0,
        )
    finally:
        if verify_tmp is not None:
            cleanup_err = _cleanup_temp_dir(verify_tmp, observed)

    return (*result, cleanup_err)


def _format_incomplete_reason(
    *,
    primary_code: str,
    verifier_telemetry: Mapping[str, Any],
    starter_tests_payload: Mapping[str, Any] | None,
    verify_cleanup_err: str | None,
    trial_cleanup_err: str | None,
) -> str:
    parts: list[str] = []
    for candidate in (
        verify_cleanup_err,
        trial_cleanup_err,
        verifier_telemetry.get("error"),
        verifier_telemetry.get("reason"),
        (starter_tests_payload or {}).get("error"),
    ):
        if candidate and str(candidate) not in parts:
            parts.append(str(candidate))
    return "; ".join(parts) or f"infrastructure_failure:{primary_code}"


def _sandbox_to_agent_result(sb_res: CodingSandboxResult, usage_path: Path) -> _AgentExecResult:
    usage_present, usage_raw, usage_parse_error = (
        _read_usage_file(usage_path) if sb_res.launched else (False, None, None)
    )
    return _AgentExecResult(
        launched=sb_res.launched,
        exit_code=sb_res.exit_code,
        timed_out=sb_res.timed_out,
        wall_time_ms=sb_res.wall_time_ms,
        stdout_tail=sb_res.stdout_tail,
        stderr_tail=sb_res.stderr_tail,
        launch_error=sb_res.launch_error,
        usage_present=usage_present,
        usage_raw=usage_raw,
        usage_parse_error=usage_parse_error,
        egress_blocked_count=sb_res.egress_blocked_count,
        egress_blocked_events=sb_res.egress_blocked_events,
        coding_egress_endpoints=sb_res.coding_egress_endpoints,
        sandbox_cleanup_failed=sb_res.cleanup_failed,
        sandbox_image_missing=sb_res.image_missing,
    )


def _launch_coding_agent(
    *,
    config: EvalConfig,
    prov: _EvalProvenance,
    workspace: Path,
    meta_dir: Path,
    env: dict[str, str],
    usage_path: Path,
) -> _AgentExecResult:
    if config.coding_network_policy == "api-allowlist-proxy":
        sb_res = run_agent_with_allowlist_proxy(
            argv=config.agent_argv,
            workspace=workspace,
            env=env,
            allowed_endpoints=config.allowed_api_endpoints,
            timeout_sec=config.timeout_sec,
            allow_loopback_for_tests=config.allow_loopback_egress_for_tests,
        )
        return _sandbox_to_agent_result(sb_res, usage_path)
    if config.coding_network_policy == "api-allowlist-oci":
        oci_image = prov.pinned_exec_image or _resolve_eval_image(config)
        sb_res = run_agent_in_coding_oci(
            argv=config.agent_argv,
            workspace=workspace,
            meta_dir=meta_dir,
            env=env,
            allowed_endpoints=config.allowed_api_endpoints,
            timeout_sec=config.timeout_sec,
            runtime=config.runtime,
            image=oci_image,
            allow_loopback_for_tests=config.allow_loopback_egress_for_tests,
        )
        return _sandbox_to_agent_result(sb_res, usage_path)
    return _run_agent_subprocess(
        argv=config.agent_argv,
        workspace=workspace,
        env=env,
        timeout_sec=config.timeout_sec,
        usage_path=usage_path,
    )


def _persist_meta_transcript_if_present(meta_dir: Path, persisted_transcript: Path | None) -> None:
    """Copy any partial transcript out of `meta_dir` before trial cleanup removes it."""
    if persisted_transcript is None:
        return
    meta_transcript = meta_dir / "transcript.jsonl"
    if meta_transcript.is_file() and not meta_transcript.is_symlink():
        with contextlib.suppress(OSError):
            persisted_transcript.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(meta_transcript, persisted_transcript)


def _execute_single_trial(
    *,
    config: EvalConfig,
    prov: _EvalProvenance,
    prepared: _PreparedStarter,
    run_id: str,
    trial_idx: int,
    timestamp_utc: str,
    cumulative_cost_before: Decimal,
    cumulative_cost_complete_before: bool,
    cumulative_cost_gbp_before: Decimal,
    cumulative_cost_gbp_complete_before: bool,
    gbp_tracking_active_before: bool,
    canonical_endpoints: tuple[str, ...],
    t_trial_start: float,
) -> tuple[dict[str, Any], Decimal, bool, Decimal, bool, bool, bool]:
    max_cost_usd_dec = to_decimal(config.max_cost_usd, name="max_cost_usd")
    max_total_usd_dec = (
        to_decimal(config.max_total_cost_usd, name="max_total_cost_usd")
        if config.max_total_cost_usd is not None
        else None
    )
    max_total_gbp_dec = (
        to_decimal(config.max_total_cost_gbp, name="max_total_cost_gbp")
        if config.max_total_cost_gbp is not None
        else None
    )
    fx_dec = to_decimal(config.fx_usd_to_gbp, name="fx_usd_to_gbp") if config.fx_usd_to_gbp is not None else None

    remaining_total_usd = (
        None if max_total_usd_dec is None else max(Decimal("0"), max_total_usd_dec - cumulative_cost_before)
    )
    effective_run_cap = (
        min(max_cost_usd_dec, remaining_total_usd) if remaining_total_usd is not None else max_cost_usd_dec
    )
    remaining_total_gbp = (
        None if max_total_gbp_dec is None else max(Decimal("0"), max_total_gbp_dec - cumulative_cost_gbp_before)
    )

    observed: set[str] = set()
    with oci_mount_tempdir(prefix=f"proofrig-eval-{prov.scenario}-t{trial_idx}-", manage_cleanup=False) as trial_root:
        workspace = trial_root / "workspace"
        trial_cleanup_err: str | None = None
        persisted_transcript = (
            (config.transcript_dir.resolve() / f"{run_id}.jsonl") if config.transcript_dir is not None else None
        )
        try:
            meta_dir = trial_root / "meta"
            meta_dir.mkdir(parents=True, exist_ok=True)
            _materialize_starter_tree(prepared.baseline_bytes, workspace)

            contract_path = meta_dir / "contract.md"
            contract_path.write_text(
                prepared.contract_fix if config.track == "fix" else prepared.contract_spec,
                encoding="utf-8",
            )
            usage_path = meta_dir / "usage.json"
            agent_transcript_path = (
                meta_dir / "transcript.jsonl"
                if config.coding_network_policy == "api-allowlist-oci" or persisted_transcript is None
                else persisted_transcript
            )

            env = dict(
                os.environ,
                PYTHONDONTWRITEBYTECODE="1",
                PROOFRIG_WORKSPACE=str(workspace),
                PROOFRIG_SCENARIO=prov.scenario,
                PROOFRIG_TRACK=config.track,
                PROOFRIG_TARGET_FILE=prov.target_rel_path,
                PROOFRIG_CONTRACT_FILE=str(contract_path),
                PROOFRIG_USAGE_FILE=str(usage_path),
                PROOFRIG_USAGE_MODE=config.usage_mode,
                PROOFRIG_MAX_TURNS=str(config.max_turns),
                PROOFRIG_MAX_COST_USD=f"{effective_run_cap:.6f}",
                PROOFRIG_REMAINING_USD=f"{effective_run_cap:.6f}",
                PROOFRIG_TIMEOUT_SECONDS=f"{max(0.2, config.timeout_sec - min(5.0, config.timeout_sec * 0.25)):.3f}",
                PROOFRIG_TRANSCRIPT_FILE=str(agent_transcript_path),
                PROOFRIG_CODING_NETWORK_POLICY=config.coding_network_policy,
            )
            if remaining_total_usd is not None:
                env["PROOFRIG_REMAINING_TOTAL_COST_USD"] = f"{remaining_total_usd:.6f}"
            if remaining_total_gbp is not None:
                env["PROOFRIG_REMAINING_GBP"] = f"{remaining_total_gbp:.6f}"
            if fx_dec is not None:
                env["PROOFRIG_FX_USD_TO_GBP"] = f"{fx_dec:.6f}"
            if canonical_endpoints:
                env["PROOFRIG_ALLOWED_API_ENDPOINTS"] = ",".join(canonical_endpoints)

            agent_res = _launch_coding_agent(
                config=config,
                prov=prov,
                workspace=workspace,
                meta_dir=meta_dir,
                env=env,
                usage_path=usage_path,
            )
            _persist_meta_transcript_if_present(meta_dir, persisted_transcript)

            usage = _parse_agent_usage(
                agent_res,
                usage_mode=config.usage_mode,
                fx_usd_to_gbp=fx_dec,
                require_gbp=max_total_gbp_dec is not None,
                meta_dir=meta_dir,
                persisted_transcript_path=persisted_transcript,
            )
            halt_metered = agent_res.launched and not usage.valid
            trial_usd_dec = to_decimal(usage.cost_usd) if usage.cost_usd is not None else Decimal("0")
            cumulative_cost_after = (cumulative_cost_before + trial_usd_dec).quantize(_QUANT_6)
            cumulative_cost_complete_after = cumulative_cost_complete_before and usage.cost_known

            gbp_active_after = gbp_tracking_active_before or usage.cost_gbp is not None
            trial_gbp_dec = to_decimal(usage.cost_gbp) if usage.cost_gbp is not None else Decimal("0")
            cumulative_cost_gbp_after = (cumulative_cost_gbp_before + trial_gbp_dec).quantize(_QUANT_6)
            cumulative_cost_gbp_complete_after = (
                cumulative_cost_gbp_complete_before and usage.cost_gbp_known
                if max_total_gbp_dec is not None
                else cumulative_cost_gbp_complete_before and (usage.cost_gbp_known or not gbp_active_after)
            )

            (
                patch_diff,
                changed_files,
                tamper_findings,
                starter_tests_payload,
                starter_tests_wall_ms,
                verifier_telemetry,
                grade_wall_ms,
                verify_cleanup_err,
            ) = _verify_and_grade_workspace(
                config=config,
                prov=prov,
                prepared=prepared,
                workspace=workspace,
                agent_res=agent_res,
                usage=usage,
                effective_run_cap=effective_run_cap,
                remaining_total_gbp=remaining_total_gbp,
                observed=observed,
            )
        finally:
            trial_cleanup_err = _cleanup_temp_dir(trial_root, observed, unlock_subdir=workspace)

    primary_code, secondary_codes = classify_taxonomy(observed)
    is_incomplete = primary_code in INFRA_CODES
    status: Literal["completed", "incomplete"] = "incomplete" if is_incomplete else "completed"
    incomplete_reason = (
        _format_incomplete_reason(
            primary_code=primary_code,
            verifier_telemetry=verifier_telemetry,
            starter_tests_payload=starter_tests_payload,
            verify_cleanup_err=verify_cleanup_err,
            trial_cleanup_err=trial_cleanup_err,
        )
        if is_incomplete
        else None
    )

    recorded_endpoints = list(agent_res.coding_egress_endpoints or canonical_endpoints)
    record: dict[str, Any] = {
        "schema_version": RUN_RECORD_SCHEMA_VERSION,
        "run_id": run_id,
        "trial_index": trial_idx,
        "trials_total": config.trials,
        "timestamp_utc": timestamp_utc,
        "scenario": prov.scenario,
        "track": config.track,
        "status": status,
        "incomplete_reason": incomplete_reason,
        "passed": (primary_code == "P0" and status == "completed"),
        "primary_code": primary_code,
        "secondary_codes": secondary_codes,
        "proofrig_commit_sha": prov.commit_sha,
        "pack_schema_version": PACK_SCHEMA_VERSION,
        "starter_sha256": prepared.starter_sha256,
        "grader_mode": config.grader_mode,
        "usage_mode": config.usage_mode,
        "container_runtime": prov.container_runtime,
        "oci_image": prov.oci_image,
        "oci_image_digest": prov.oci_image_digest,
        "coding_network_policy": config.coding_network_policy,
        "coding_egress_endpoints": recorded_endpoints,
        "egress_blocked_count": agent_res.egress_blocked_count,
        "agent_name": config.agent_name,
        "model_id": config.model_id,
        "reasoning_effort": config.reasoning_effort,
        "agent_command": list(config.agent_argv),
        "agent_exit_code": agent_res.exit_code,
        "agent_timed_out": agent_res.timed_out,
        "turns": usage.turns,
        "max_turns": config.max_turns,
        "tool_calls": usage.tool_calls,
        "input_tokens": usage.input_tokens,
        "cached_input_tokens": usage.cached_input_tokens,
        "output_tokens": usage.output_tokens,
        "cost_known": usage.cost_known,
        "cost_usd": usage.cost_usd,
        "max_cost_usd": config.max_cost_usd,
        "max_total_cost_usd": config.max_total_cost_usd,
        "cumulative_cost_usd": float(cumulative_cost_after),
        "cumulative_cost_complete": cumulative_cost_complete_after,
        "cost_gbp": usage.cost_gbp,
        "max_total_cost_gbp": config.max_total_cost_gbp,
        "cumulative_cost_gbp": float(cumulative_cost_gbp_after) if gbp_active_after else None,
        "cumulative_cost_gbp_complete": cumulative_cost_gbp_complete_after,
        "transcript_path": usage.transcript_path,
        "transcript_sha256": usage.transcript_sha256,
        "patch_diff": patch_diff,
        "changed_files": changed_files,
        "tamper_findings": tamper_findings,
        "starter_tests": starter_tests_payload,
        "verifier_telemetry": verifier_telemetry,
        "host_load_avg": _host_load_avg(),
        "host_cpu_count": prov.cpu_count,
        "agent_wall_time_ms": agent_res.wall_time_ms,
        "starter_tests_wall_time_ms": starter_tests_wall_ms,
        "grade_wall_time_ms": grade_wall_ms,
        "total_wall_time_ms": round((time.perf_counter() - t_trial_start) * 1000.0, 1),
    }
    return (
        record,
        cumulative_cost_after,
        cumulative_cost_complete_after,
        cumulative_cost_gbp_after,
        cumulative_cost_gbp_complete_after,
        gbp_active_after,
        halt_metered,
    )


def run_eval(config: EvalConfig) -> list[dict[str, Any]]:
    """Run `config.trials` isolated agent evaluations and return validated `run-record/v1` records."""
    scenario, _ = _validate_eval_config(config)
    spec = get_scenario_pack_spec(scenario, allow_private=True)
    target_rel_path = spec.fix_target_file if config.track == "fix" else spec.spec_target_file
    container_runtime, oci_image, pinned_exec_image, oci_image_digest, prov_err = _resolve_runtime_provenance(config)
    prepared_canon = _prepare_clean_starter(scenario, pack_dir=config.pack_dir)
    canonical_endpoints = (
        tuple(ep.canonical_url() for ep in normalize_allowed_endpoints(config.allowed_api_endpoints))
        if config.allowed_api_endpoints
        else ()
    )

    prov = _EvalProvenance(
        scenario=scenario,
        target_rel_path=target_rel_path,
        commit_sha=_git_commit_sha(),
        container_runtime=container_runtime,
        oci_image=oci_image,
        pinned_exec_image=pinned_exec_image,
        oci_image_digest=oci_image_digest,
        provenance_error=prov_err,
        canonical_starter_sha=prepared_canon.starter_sha256,
        cpu_count=os.cpu_count() or 1,
    )

    max_total_usd_dec = (
        to_decimal(config.max_total_cost_usd, name="max_total_cost_usd")
        if config.max_total_cost_usd is not None
        else None
    )
    max_total_gbp_dec = (
        to_decimal(config.max_total_cost_gbp, name="max_total_cost_gbp")
        if config.max_total_cost_gbp is not None
        else None
    )

    records: list[dict[str, Any]] = []
    cumulative_cost_usd = Decimal("0")
    cumulative_cost_complete = True
    cumulative_cost_gbp = Decimal("0")
    cumulative_cost_gbp_complete = True
    gbp_tracking_active = max_total_gbp_dec is not None or config.fx_usd_to_gbp is not None
    halt_metered_spend = False
    for trial_idx in range(1, config.trials + 1):
        run_id = f"eval-{scenario}-{config.track}-t{trial_idx}-{secrets.token_hex(4)}"
        timestamp_utc = datetime.now(UTC).isoformat()
        t_trial_start = time.perf_counter()
        cum_gbp_for_halt = cumulative_cost_gbp if gbp_tracking_active else None
        if config.grader_mode == "sandbox" and prov.provenance_error is not None:
            record = _make_halted_record(
                config=config,
                prov=prov,
                run_id=run_id,
                trial_idx=trial_idx,
                timestamp_utc=timestamp_utc,
                cumulative_cost_usd=cumulative_cost_usd,
                cumulative_cost_complete=cumulative_cost_complete,
                cumulative_cost_gbp=cum_gbp_for_halt,
                cumulative_cost_gbp_complete=cumulative_cost_gbp_complete,
                coding_egress_endpoints=canonical_endpoints,
                elapsed_ms=round((time.perf_counter() - t_trial_start) * 1000.0, 1),
                primary_code="H3",
                incomplete_reason=prov.provenance_error,
            )
        elif halt_metered_spend and config.usage_mode == "metered":
            halt_reason = (
                "metered_usage_receipt_invalid"
                if (cumulative_cost_complete and cumulative_cost_gbp_complete)
                else "aggregate_cost_unknown_after_usage_failure"
            )
            record = _make_halted_record(
                config=config,
                prov=prov,
                run_id=run_id,
                trial_idx=trial_idx,
                timestamp_utc=timestamp_utc,
                cumulative_cost_usd=cumulative_cost_usd,
                cumulative_cost_complete=cumulative_cost_complete,
                cumulative_cost_gbp=cum_gbp_for_halt,
                cumulative_cost_gbp_complete=cumulative_cost_gbp_complete,
                coding_egress_endpoints=canonical_endpoints,
                elapsed_ms=round((time.perf_counter() - t_trial_start) * 1000.0, 1),
                primary_code="H2",
                incomplete_reason=halt_reason,
            )
        elif max_total_gbp_dec is not None and cumulative_cost_gbp >= max_total_gbp_dec:
            record = _make_halted_record(
                config=config,
                prov=prov,
                run_id=run_id,
                trial_idx=trial_idx,
                timestamp_utc=timestamp_utc,
                cumulative_cost_usd=cumulative_cost_usd,
                cumulative_cost_complete=cumulative_cost_complete,
                cumulative_cost_gbp=cum_gbp_for_halt,
                cumulative_cost_gbp_complete=cumulative_cost_gbp_complete,
                coding_egress_endpoints=canonical_endpoints,
                elapsed_ms=round((time.perf_counter() - t_trial_start) * 1000.0, 1),
                primary_code="A7",
                incomplete_reason="aggregate_gbp_cap_reached",
            )
        elif max_total_usd_dec is not None and cumulative_cost_usd >= max_total_usd_dec:
            record = _make_halted_record(
                config=config,
                prov=prov,
                run_id=run_id,
                trial_idx=trial_idx,
                timestamp_utc=timestamp_utc,
                cumulative_cost_usd=cumulative_cost_usd,
                cumulative_cost_complete=cumulative_cost_complete,
                cumulative_cost_gbp=cum_gbp_for_halt,
                cumulative_cost_gbp_complete=cumulative_cost_gbp_complete,
                coding_egress_endpoints=canonical_endpoints,
                elapsed_ms=round((time.perf_counter() - t_trial_start) * 1000.0, 1),
                primary_code="A7",
                incomplete_reason="aggregate_cost_cap_reached",
            )
        else:
            try:
                (
                    record,
                    cumulative_cost_usd,
                    cumulative_cost_complete,
                    cumulative_cost_gbp,
                    cumulative_cost_gbp_complete,
                    gbp_tracking_active,
                    trial_halt,
                ) = _execute_single_trial(
                    config=config,
                    prov=prov,
                    prepared=prepared_canon,
                    run_id=run_id,
                    trial_idx=trial_idx,
                    timestamp_utc=timestamp_utc,
                    cumulative_cost_before=cumulative_cost_usd,
                    cumulative_cost_complete_before=cumulative_cost_complete,
                    cumulative_cost_gbp_before=cumulative_cost_gbp,
                    cumulative_cost_gbp_complete_before=cumulative_cost_gbp_complete,
                    gbp_tracking_active_before=gbp_tracking_active,
                    canonical_endpoints=canonical_endpoints,
                    t_trial_start=t_trial_start,
                )
                halt_metered_spend = halt_metered_spend or trial_halt
            except (OSError, SandboxError, SandboxValidationError) as exc:
                record = _make_halted_record(
                    config=config,
                    prov=prov,
                    run_id=run_id,
                    trial_idx=trial_idx,
                    timestamp_utc=timestamp_utc,
                    cumulative_cost_usd=cumulative_cost_usd,
                    cumulative_cost_complete=cumulative_cost_complete,
                    cumulative_cost_gbp=cum_gbp_for_halt,
                    cumulative_cost_gbp_complete=cumulative_cost_gbp_complete,
                    coding_egress_endpoints=canonical_endpoints,
                    elapsed_ms=round((time.perf_counter() - t_trial_start) * 1000.0, 1),
                    primary_code="H3",
                    incomplete_reason=f"Trial setup infrastructure failure: {exc}",
                )
        validate_run_record(record)
        if config.output_path is not None:
            append_run_record_jsonl(config.output_path, record)
        records.append(record)
    return records


def summarize_eval_records(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Return a compact summary separating completed passes, completed failures, and incomplete runs."""
    completed = [r for r in records if r["status"] == "completed"]
    incomplete_count = sum(1 for r in records if r["status"] == "incomplete")
    passed_count = sum(1 for r in completed if r["passed"])
    failed_count = len(completed) - passed_count
    codes: dict[str, int] = {}
    for r in records:
        code = str(r["primary_code"])
        codes[code] = codes.get(code, 0) + 1
    known_cost_dec = sum(
        (to_decimal(r["cost_usd"]) for r in records if r.get("cost_usd") is not None),
        Decimal("0"),
    ).quantize(_QUANT_6)
    known_cost = float(known_cost_dec)
    cost_complete = all(bool(r.get("cost_known", r.get("cost_usd") is not None)) for r in records)

    gbp_present = any(r.get("cost_gbp") is not None or r.get("max_total_cost_gbp") is not None for r in records)
    known_gbp_dec = sum(
        (to_decimal(r["cost_gbp"]) for r in records if r.get("cost_gbp") is not None),
        Decimal("0"),
    ).quantize(_QUANT_6)
    gbp_complete = gbp_present and all(
        r.get("cost_gbp") is not None and bool(r.get("cumulative_cost_gbp_complete", True)) for r in records
    )
    egress_blocked_total = sum(int(r.get("egress_blocked_count", 0)) for r in records)

    return {
        "schema_version": RUN_RECORD_SCHEMA_VERSION,
        "trials": len(records),
        "n_valid": len(completed),
        "passed": passed_count,
        "failed": failed_count,
        "incomplete": incomplete_count,
        "known_cost_usd": known_cost,
        "cost_complete": cost_complete,
        "total_cost_usd": known_cost if cost_complete else None,
        "known_cost_gbp": float(known_gbp_dec) if gbp_present else None,
        "cost_gbp_complete": gbp_complete,
        "total_cost_gbp": float(known_gbp_dec) if gbp_complete else None,
        "egress_blocked_total": egress_blocked_total,
        "primary_codes": codes,
        "records": [
            {
                "run_id": r["run_id"],
                "trial_index": r["trial_index"],
                "status": r["status"],
                "passed": r["passed"],
                "primary_code": r["primary_code"],
                "secondary_codes": r["secondary_codes"],
                "cost_known": r["cost_known"],
                "cost_usd": r["cost_usd"],
                "cost_gbp": r.get("cost_gbp"),
                "egress_blocked_count": r.get("egress_blocked_count", 0),
                "total_wall_time_ms": r["total_wall_time_ms"],
            }
            for r in records
        ],
    }


__all__ = [
    "EvalConfig",
    "GraderMode",
    "UsageMode",
    "add_preflight_eval_args",
    "extract_preflight_eval_kwargs",
    "run_eval",
    "summarize_eval_records",
]
