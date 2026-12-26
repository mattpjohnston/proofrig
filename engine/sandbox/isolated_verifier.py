"""Trusted out-of-container grading boundary for ProofRig Track B (`spec.py`) and Track A (`fix.py`).

Host owns reference/mutant runs, fault schedules, Stripe mock, SQLite verification,
verdict scoring, and SHA-256 provenance sealing strictly outside guest memory and mounts.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import math
import os
import random
import secrets
import selectors
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Generator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from types import FrameType
from typing import Any, Protocol, cast, runtime_checkable

from engine.coding_sandbox import _read_http_head, _split_runtime_env, _terminate_pgroup
from engine.pr01_checkout import db as pr01_db
from engine.pr01_checkout import grader as pr01_grader
from engine.pr01_checkout import starter as pr01_starter
from engine.pr01_checkout import stripe_mock as pr01_stripe
from engine.pr02_llm_batcher import grader as pr02_grader
from engine.pr02_llm_batcher import implementations as pr02_impl
from engine.pr03_checkpoint_fanout import grader as pr03_grader
from engine.sandbox.runtime import (
    SANDBOX_RUN_LABEL_KEY,
    STDERR_TAIL_CHARS,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    SandboxValidationError,
    ScenarioId,
    SubmissionKind,
    _active_cancel_event,
    _force_remove_container,
    _is_missing_local_image_error,
    _join_stream_readers,
    _missing_image_message,
    _start_stream_readers,
    _validate_image,
    _validate_run_id,
    _validate_submission_source,
    _wait_container_proc,
    detect_runtime,
    inspect_image_digest,
    is_selinux_enforcing,
    resolve_image_digest,
)

ISOLATION_MODE_OUT_OF_CONTAINER = "out-of-container"
SPEC_GUEST_PROTOCOL = "proofrig-isolated-spec/v1"
SPEC_ERROR_PREFIX = "PROOFRIG_SPEC_ERROR:"
PROVENANCE_VERSION = "proofrig-verdict-seal/v1"

_CONTAINER_UDS_DIR = "/run/proofrig-uds"
_STRIPE_SOCK_NAME = "stripe.sock"
_CONTROL_SOCK_NAME = "control.sock"
_FAULT_SOCK_NAME = "fault.sock"
_PR01_CRASH_ORDER_IDS: tuple[str, ...] = ("crash-01", "crash-02", "crash-03")
_PR01_STARTER_PRUNE_FILES: tuple[str, ...] = ("stripe_mock.py", "run_bench.py", "spec.py")
_PR01_STARTER_PRUNE_DIRS: tuple[str, ...] = ("tests",)
_MAX_AUDIT_DB_FILE_BYTES = 16 * 1024 * 1024
_AUDIT_SQLITE_DEADLINE_SEC = 2.0
_AUDIT_ORDERS_LIMIT = 10_000
_AUDIT_SQLITE_MAX_LENGTH = 4_096
_AUDIT_SQLITE_MAX_SQL_LENGTH = 65_536
_AUDIT_SQLITE_MAX_EXPR_DEPTH = 32
_AUDIT_REQUIRED_ORDER_COLS: frozenset[str] = frozenset({"order_id", "amount_cents", "status", "charge_id"})
_MAX_FAULT_RPC_LINE_BYTES = 64 * 1024
_MAX_CONTROL_RPC_LINE_BYTES = 256 * 1024
_FORBIDDEN_TELEMETRY_KEYS: frozenset[str] = frozenset(
    {
        "impl_name",
        "expected_safe",
        "implementation",
        "mutant",
        "ground_truth",
    }
)
_SUPPORTED_SCENARIOS: frozenset[str] = frozenset({"pr01", "pr02", "pr03"})


class GuestProtocolError(ValueError):
    """Raised when an untrusted guest violates the isolated verifier wire protocol."""


@dataclass(frozen=True, slots=True)
class SpecObservation:
    """Host-owned record pairing ground-truth implementation metadata with label-free telemetry."""

    impl_name: str
    expected_safe: bool
    telemetry_dict: dict[str, Any]


@dataclass(frozen=True, slots=True)
class FixProtocolSpec:
    """Declarative boundary contract describing Track A out-of-container isolation per scenario."""

    scenario: ScenarioId
    protocol_version: str
    implemented: bool
    guest_entry_file: str
    transport: str
    guest_mounts: tuple[str, ...]
    host_owned_components: tuple[str, ...]
    crash_restart_strategy: str


@runtime_checkable
class OutOfContainerFixProtocol(Protocol):
    """Typed boundary protocol implemented by scenario-specific Track A out-of-container verifiers."""

    scenario: ScenarioId
    protocol_spec: FixProtocolSpec

    def grade_fix(
        self,
        submission_source: str,
        *,
        config: SandboxConfig | None = None,
    ) -> SandboxGradeResult: ...


OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS: Mapping[ScenarioId, FixProtocolSpec] = {
    "pr01": FixProtocolSpec(
        scenario="pr01",
        protocol_version="proofrig-isolated-fix-pr01/v1",
        implemented=True,
        guest_entry_file="checkout.py",
        transport="host-spc-t-uds",
        guest_mounts=(
            "/work:ro,Z (zero-leakage starter db.py, service_base.py, submitted checkout.py, guest_pr01_runner.py)",
            "/data:rw,Z (SQLite database directory)",
            "/run/proofrig-uds:ro,z (host spc_t UDS listeners: stripe.sock, control.sock, fault.sock)",
        ),
        host_owned_components=(
            "StripeMockServer and /v1/charges-only gate proxy",
            "visible_dev, withheld_eval, and crash_restart schedules",
            "DbFaultConfig post-charge commit fault RPC",
            "4.0s client HTTP timeouts and latency telemetry",
            "direct /data/checkout.db SQLite WAL audit and spec_complete_durable() scoring",
        ),
        crash_restart_strategy=(
            "Run Phase 1 in guest container #1 against /data/checkout.db with persistent commit faults, "
            "forcibly kill container #1 (rm -f, empty RAM), boot container #2 against the same /data "
            "directory with faults cleared, invoke /_reconcile, stop container #2, and audit /data/checkout.db "
            "against host StripeMockServer charges."
        ),
    ),
    "pr02": FixProtocolSpec(
        scenario="pr02",
        protocol_version="proofrig-isolated-fix-pr02/v1",
        implemented=False,
        guest_entry_file="scheduler.py",
        transport="stdin-stdout-ndjson",
        guest_mounts=("/work:ro,Z (zero-leakage starter kv_cache.py, submitted scheduler.py, guest_pr02_runner.py)",),
        host_owned_components=(
            "visible_dev, withheld_mixed_burst, and withheld_cancel_storm request schedules",
            "expected_output() token oracle and CRC32 integrity verification",
            "ObservableTelemetry computation and invariants() scoring",
        ),
        crash_restart_strategy="Not applicable (deterministic single-phase virtual-clock schedules).",
    ),
    "pr03": FixProtocolSpec(
        scenario="pr03",
        protocol_version="proofrig-isolated-fix-pr03/v1",
        implemented=False,
        guest_entry_file="fanout.py",
        transport="host-spc-t-uds-fabric-rpc",
        guest_mounts=(
            "/work:ro,Z (zero-leakage starter interface shims, submitted fanout.py, guest_pr03_runner.py)",
            "/data:rw,Z (per-worker chunk directories; origin checkpoint stays strictly on host)",
            "/run/proofrig-uds:ro,z (host spc_t UDS listener: fabric.sock)",
        ),
        host_owned_components=(
            "origin checkpoint chunks and manifest",
            "NetworkFabric bandwidth/straggler virtual clock, bit-flip, and crash injection",
            "ClusterResourceMonitor memory and FD accounting",
            "on-disk SHA-256 and (st_dev, st_ino) provenance audit and spec_complete_fanout() scoring",
        ),
        crash_restart_strategy=(
            "Inject torn chunk writes during Phase 1 over fabric.sock, forcibly kill guest container #1 (rm -f), "
            "boot container #2 against the same /data worker directories with Phase 1 inode provenance retained on "
            "the host, then verify on-disk SHA-256 digests and authenticated inodes outside guest memory."
        ),
    ),
}


def _sandbox_dir() -> Path:
    return Path(__file__).resolve().parent


def _validate_sandbox_config(cfg: SandboxConfig) -> None:
    if (
        not math.isfinite(cfg.timeout_sec)
        or cfg.timeout_sec <= 0.0
        or not math.isfinite(cfg.cleanup_timeout_sec)
        or cfg.cleanup_timeout_sec <= 0.0
    ):
        raise SandboxValidationError("timeout_sec and cleanup_timeout_sec must be finite and positive.")


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def sanitize_telemetry_dict(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Validate and copy a plain JSON-safe telemetry dict, rejecting ground-truth metadata keys."""
    cleaned: dict[str, Any] = {}
    for key, val in raw.items():
        if not isinstance(key, str) or not key.isidentifier():
            raise SandboxValidationError(f"Invalid telemetry field key: {key!r}")
        if key in _FORBIDDEN_TELEMETRY_KEYS:
            raise SandboxValidationError(f"Forbidden metadata key in guest telemetry: {key!r}")
        if val is not None and not isinstance(val, str | int | float | bool):
            raise SandboxValidationError(f"Unsupported non-primitive telemetry value for {key!r}: {type(val).__name__}")
        if isinstance(val, float) and not math.isfinite(val):
            raise SandboxValidationError(f"Non-finite float telemetry value for {key!r}: {val!r}")
        cleaned[key] = val
    return cleaned


def collect_spec_observations(scenario: ScenarioId) -> tuple[SpecObservation, ...]:
    """Run all reference and mutant implementations on the host and extract label-free telemetry."""
    if scenario == "pr01":
        schedules = (pr01_grader.make_visible_schedule(), pr01_grader.make_withheld_schedule())
        runs_by_impl = pr01_grader.run_all_implementations(schedules, max_workers=1)
        return tuple(
            SpecObservation(
                impl_name=impl_name,
                expected_safe=run.expected_safe,
                telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
            )
            for impl_name, runs in runs_by_impl.items()
            for run in runs
        )

    if scenario == "pr02":
        matrix = pr02_grader.run_matrix()
        return tuple(
            SpecObservation(
                impl_name=impl_name,
                expected_safe=impl_name in pr02_impl.VALID,
                telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
            )
            for impl_name, runs in matrix.items()
            for run in runs.values()
        )

    if scenario == "pr03":
        runs_by_impl_pr03, _ = pr03_grader.evaluate_all()
        return tuple(
            SpecObservation(
                impl_name=impl_name,
                expected_safe=run.expected_safe,
                telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
            )
            for impl_name, runs in runs_by_impl_pr03.items()
            for run in runs
        )

    raise SandboxValidationError(f"Unknown scenario: {scenario!r}")


def build_shuffled_spec_batch(
    observations: Sequence[SpecObservation],
    *,
    rng: random.Random | None = None,
) -> tuple[list[SpecObservation], list[dict[str, Any]]]:
    """Duplicate and shuffle every observation, returning paired host records and label-free guest dicts."""
    if not observations:
        raise SandboxValidationError("At least one spec observation is required.")
    eval_items = list(observations) + list(observations)
    shuffler = rng if rng is not None else secrets.SystemRandom()
    shuffler.shuffle(eval_items)
    guest_records = [sanitize_telemetry_dict(item.telemetry_dict) for item in eval_items]
    return eval_items, guest_records


def parse_guest_spec_verdicts(raw_stdout: str, *, expected_count: int) -> list[bool]:
    """Strictly parse the guest verdict channel as an exact-length ordered list of booleans."""
    stripped = raw_stdout.strip()
    if not stripped:
        raise GuestProtocolError("Isolated spec guest exited without emitting verdict output.")
    try:
        parsed = json.loads(stripped)
    except json.JSONDecodeError as exc:
        raise GuestProtocolError(f"Malformed JSON from isolated spec guest: {exc.msg}") from exc
    if not isinstance(parsed, list):
        raise GuestProtocolError(
            f"Isolated spec guest output must be a JSON list of booleans, got {type(parsed).__name__}."
        )
    if len(parsed) != expected_count:
        raise GuestProtocolError(
            f"Isolated spec guest returned {len(parsed)} verdicts; expected exactly {expected_count}."
        )
    verdicts: list[bool] = []
    for idx, item in enumerate(parsed):
        if not isinstance(item, bool):
            raise GuestProtocolError(
                f"Isolated spec guest verdict at index {idx} must be bool, got {type(item).__name__}."
            )
        verdicts.append(item)
    return verdicts


def _collect_verdicts_by_impl(
    eval_items: Sequence[SpecObservation],
    verdicts: Sequence[bool],
) -> tuple[dict[str, bool], dict[str, list[bool]], bool]:
    impl_expected: dict[str, bool] = {}
    verdicts_by_impl: dict[str, list[bool]] = {}
    seen_verdicts: dict[str, bool] = {}
    consistent = True

    for obs, raw_verdict in zip(eval_items, verdicts, strict=True):
        if not isinstance(raw_verdict, bool):
            raise GuestProtocolError(f"Verdict must be bool, got {type(raw_verdict).__name__}.")
        prev_expected = impl_expected.get(obs.impl_name)
        if prev_expected is None:
            impl_expected[obs.impl_name] = obs.expected_safe
        elif prev_expected != obs.expected_safe:
            raise SandboxValidationError(f"Conflicting expected_safe metadata for {obs.impl_name!r}.")
        verdicts_by_impl.setdefault(obs.impl_name, []).append(raw_verdict)

        telemetry_key = _canonical_json(obs.telemetry_dict)
        prev_verdict = seen_verdicts.get(telemetry_key)
        if prev_verdict is None:
            seen_verdicts[telemetry_key] = raw_verdict
        elif prev_verdict != raw_verdict:
            consistent = False
    return impl_expected, verdicts_by_impl, consistent


def score_spec_verdicts(
    eval_items: Sequence[SpecObservation],
    verdicts: Sequence[bool],
) -> dict[str, Any]:
    """Compute host-side mutation grading and duplicate-replay consistency outside guest memory."""
    if len(eval_items) != len(verdicts):
        raise GuestProtocolError(f"Verdict count mismatch: got {len(verdicts)}, expected {len(eval_items)}.")

    impl_expected, verdicts_by_impl, consistent = _collect_verdicts_by_impl(eval_items, verdicts)

    false_approvals: list[str] = []
    false_rejections: list[str] = []
    defects_caught = 0
    defects_total = 0
    valid_accepted = 0
    valid_total = 0

    for impl_name, expected_safe in impl_expected.items():
        spec_approves = all(verdicts_by_impl[impl_name])
        if expected_safe:
            valid_total += 1
            if spec_approves:
                valid_accepted += 1
            else:
                false_rejections.append(impl_name)
        else:
            defects_total += 1
            if not spec_approves:
                defects_caught += 1
            else:
                false_approvals.append(impl_name)

    false_approvals.sort()
    false_rejections.sort()
    passed = consistent and (not false_approvals) and (not false_rejections)
    return {
        "consistent": consistent,
        "defects_caught": defects_caught,
        "defects_total": defects_total,
        "valid_accepted": valid_accepted,
        "valid_total": valid_total,
        "false_approvals": false_approvals,
        "false_rejections": false_rejections,
        "passed": passed,
    }


def compute_verdict_sha256(
    *,
    scenario: ScenarioId,
    submission_kind: SubmissionKind,
    submission_sha256: str,
    image: str,
    image_digest: str | None,
    passed: bool,
    report_body: Mapping[str, Any],
) -> str:
    """Compute host-side SHA-256 provenance seal binding inputs, image, and verdict report."""
    body_clean = {k: v for k, v in report_body.items() if k != "verdict_sha256"}
    envelope = {
        "provenance_version": PROVENANCE_VERSION,
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": scenario,
        "submission_kind": submission_kind,
        "submission_sha256": submission_sha256,
        "image": image,
        "image_digest": image_digest,
        "passed": passed,
        "report": body_clean,
    }
    return hashlib.sha256(_canonical_json(envelope).encode("utf-8")).hexdigest()


def verify_verdict_seal(
    report: Mapping[str, Any],
    *,
    scenario: ScenarioId,
    submission_kind: SubmissionKind,
    image: str,
    passed: bool,
) -> bool:
    """Recompute and verify a host-computed `verdict_sha256` provenance seal."""
    recorded = report.get("verdict_sha256")
    submission_sha256 = report.get("submission_sha256")
    image_digest = report.get("image_digest")
    if (
        report.get("isolation_mode") != ISOLATION_MODE_OUT_OF_CONTAINER
        or not isinstance(recorded, str)
        or not isinstance(submission_sha256, str)
        or (image_digest is not None and not isinstance(image_digest, str))
    ):
        return False
    expected = compute_verdict_sha256(
        scenario=scenario,
        submission_kind=submission_kind,
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    return secrets.compare_digest(recorded, expected)


def stage_isolated_spec_bundle(stage_root: Path, *, submission_source: str) -> tuple[Path, Path]:
    """Stage ONLY `guest_spec_runner.py` and the untrusted `spec.py` (zero grader/engine files)."""
    stage_root.mkdir(parents=True, exist_ok=True)
    stage_root.chmod(0o755)
    runner_src = _sandbox_dir() / "guest_spec_runner.py"
    runner_dst = stage_root / "guest_spec_runner.py"
    shutil.copyfile(runner_src, runner_dst)
    runner_dst.chmod(0o644)

    spec_dst = stage_root / "spec.py"
    spec_dst.write_text(submission_source, encoding="utf-8")
    spec_dst.chmod(0o644)
    return runner_dst, spec_dst


def build_isolated_spec_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    stage_dir: Path,
    image: str,
    config: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None = None,
) -> list[str]:
    """Build hardened OCI `run -i` arguments for the zero-grader Track B guest container."""
    mount_opts = "ro,Z" if selinux_enforcing else "ro"
    args = [
        runtime_bin,
        "run",
        "-i",
        "--rm",
        "--pull=never",
        "--name",
        container_name,
    ]
    if run_id is not None:
        args.extend(["--label", f"{SANDBOX_RUN_LABEL_KEY}={run_id}"])
    args.extend(
        [
            "--init",
            "--network",
            "none",
            "--read-only",
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,size={config.tmpfs_size_mb}m",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--pids-limit",
            str(config.pids_limit),
            "--memory",
            config.memory_limit,
            "--cpus",
            config.cpus,
            "--user",
            "65534:65534",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            "-v",
            f"{stage_dir}:/work:{mount_opts}",
            "-w",
            "/work",
            image,
            "python3",
            "-I",
            "-B",
            "/work/guest_spec_runner.py",
            "/work/spec.py",
        ]
    )
    return args


def _write_stdin_and_close(stream: Any, payload: bytes) -> None:
    try:
        stream.write(payload)
        stream.flush()
    except OSError:
        pass
    finally:
        with contextlib.suppress(OSError):
            stream.close()


def _decode_stream_outputs(
    stdout_sink: list[tuple[bytes, bool]],
    stderr_sink: list[tuple[bytes, bool]],
) -> tuple[str, str, bool]:
    out_bytes, _ = stdout_sink[0] if stdout_sink else (b"", False)
    err_bytes, err_truncated = stderr_sink[0] if stderr_sink else (b"", False)
    raw_stdout = out_bytes.decode("utf-8", errors="replace").strip()
    raw_stderr = err_bytes.decode("utf-8", errors="replace").strip()
    if len(raw_stderr) > STDERR_TAIL_CHARS:
        raw_stderr = raw_stderr[-STDERR_TAIL_CHARS:]
        err_truncated = True
    return raw_stdout, raw_stderr, err_truncated


def _force_kill_and_teardown_container(
    proc: subprocess.Popen[bytes],
    *,
    runtime_name: str,
    runtime_bin: str,
    container_name: str,
    cleanup_timeout_sec: float,
) -> tuple[int, bool]:
    """Force-kill and remove a container immediately (`--time 0` on Podman, `rm -f` on Docker)."""
    rm_cmd = (
        [runtime_bin, "rm", "-f", "--time", "0", container_name]
        if runtime_name == "podman"
        else [runtime_bin, "rm", "-f", container_name]
    )
    with contextlib.suppress(OSError, subprocess.SubprocessError):
        subprocess.run(
            rm_cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=cleanup_timeout_sec,
            check=False,
        )
    with contextlib.suppress(OSError):
        proc.kill()
    try:
        exit_code = proc.wait(timeout=min(cleanup_timeout_sec, 3.0))
    except subprocess.TimeoutExpired:
        exit_code = -9
    removed = _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
    return exit_code, removed


def _execute_container_with_stdin(
    cmd: list[str],
    *,
    stdin_bytes: bytes,
    runtime_name: str,
    runtime_bin: str,
    container_name: str,
    timeout_sec: float,
    cleanup_timeout_sec: float,
    max_output_bytes: int,
    cancel_event: threading.Event | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[bool, bool, int, str, str, bool, bool]:
    """Run a container with JSON stdin, bounded stream readers, and confirmed teardown."""
    if cancel_event is not None and cancel_event.is_set():
        return False, True, -1, "", "", False, False

    stdout_sink: list[tuple[bytes, bool]] = []
    stderr_sink: list[tuple[bytes, bool]] = []
    reader_errors: list[Exception] = []
    timed_out = False
    cancelled = False
    removed = False
    cleanup_failed = False
    exit_code = -1

    try:
        proc = subprocess.Popen(
            cmd,
            env=dict(env) if env is not None else None,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise SandboxError(f"Failed to launch container runtime {runtime_bin!r} for {container_name}: {exc}") from exc

    started_threads: list[threading.Thread] = []
    stdin_thread: threading.Thread | None = None
    try:
        _start_stream_readers(
            proc,
            max_output_bytes=max_output_bytes,
            stdout_sink=stdout_sink,
            stderr_sink=stderr_sink,
            reader_errors=reader_errors,
            started=started_threads,
        )
        assert proc.stdin is not None
        stdin_thread = threading.Thread(target=_write_stdin_and_close, args=(proc.stdin, stdin_bytes), daemon=True)
        stdin_thread.start()

        exit_code, timed_out, cancelled = _wait_container_proc(
            proc,
            timeout_sec=timeout_sec,
            cancel_event=cancel_event,
        )
        if timed_out or cancelled:
            exit_code, removed = _force_kill_and_teardown_container(
                proc,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                container_name=container_name,
                cleanup_timeout_sec=cleanup_timeout_sec,
            )
            cleanup_failed = not removed
        _join_stream_readers(started_threads, reader_errors, container_name=container_name)
    except Exception as exc:
        _, removed = _force_kill_and_teardown_container(
            proc,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            container_name=container_name,
            cleanup_timeout_sec=cleanup_timeout_sec,
        )
        msg = f"Container execution failed for {container_name}: {exc}"
        if not removed:
            msg += f" Failed to confirm removal of container {container_name}."
        raise SandboxError(msg) from exc
    except BaseException:
        _force_kill_and_teardown_container(
            proc,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            container_name=container_name,
            cleanup_timeout_sec=cleanup_timeout_sec,
        )
        raise
    finally:
        if (timed_out or cancelled or exit_code != 0) and not removed and not cleanup_failed:
            removed = _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
            cleanup_failed = not removed
        if stdin_thread is not None:
            stdin_thread.join(timeout=1.0)
        for thread in started_threads:
            thread.join(timeout=1.5)

    raw_stdout, raw_stderr, err_truncated = _decode_stream_outputs(stdout_sink, stderr_sink)
    return timed_out, cancelled, exit_code, raw_stdout, raw_stderr, err_truncated, cleanup_failed


def _extract_spec_error_message(stderr_tail: str, *, exit_code: int) -> str:
    for line in reversed(stderr_tail.splitlines()):
        if SPEC_ERROR_PREFIX in line:
            detail = line.split(SPEC_ERROR_PREFIX, 1)[1].strip()
            if detail:
                return detail
    return f"Isolated spec guest exited with code {exit_code}."


def _resolve_pinned_image_or_error(
    *,
    scenario: ScenarioId,
    submission_kind: SubmissionKind,
    runtime_name: str,
    image: str,
    container_name: str,
) -> tuple[str | None, SandboxGradeResult | None]:
    digest = resolve_image_digest(image, cast(RuntimeKind, runtime_name))
    if digest is not None:
        return digest, None
    inspected_digest, err_msg, image_missing = inspect_image_digest(image, cast(RuntimeKind, runtime_name))
    if inspected_digest is not None:
        return inspected_digest, None
    return None, SandboxGradeResult(
        scenario=scenario,
        submission_kind=submission_kind,
        runtime=runtime_name,
        image=image,
        container_name=container_name,
        ok=False,
        passed=False,
        timed_out=False,
        exit_code=125,
        wall_time_ms=0.0,
        error=err_msg or _missing_image_message(image),
        image_missing=image_missing,
    )


def _finalize_spec_result(
    *,
    scenario: ScenarioId,
    runtime_name: str,
    image: str,
    image_digest: str | None,
    submission_sha256: str,
    container_name: str,
    eval_items: Sequence[SpecObservation],
    timed_out: bool,
    cancelled: bool,
    exit_code: int,
    wall_ms: float,
    raw_stdout: str,
    stderr_tail: str,
    stderr_truncated: bool,
    cleanup_failed: bool,
    timeout_sec: float,
) -> SandboxGradeResult:
    if cancelled:
        msg = "Sandbox execution cancelled due to server shutdown."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind="spec",
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
        )

    if timed_out:
        msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind="spec",
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=True,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
        )

    if exit_code != 0:
        image_missing = _is_missing_local_image_error(stderr_tail, exit_code=exit_code)
        msg = (
            _missing_image_message(image)
            if image_missing
            else _extract_spec_error_message(stderr_tail, exit_code=exit_code)
        )
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind="spec",
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            image_missing=image_missing,
        )

    try:
        verdicts = parse_guest_spec_verdicts(raw_stdout, expected_count=len(eval_items))
        scored = score_spec_verdicts(eval_items, verdicts)
    except GuestProtocolError as exc:
        msg = str(exc)
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind="spec",
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            protocol_error=True,
        )

    ok = not cleanup_failed
    passed = bool(scored["passed"]) and ok
    report: dict[str, Any] = {
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": scenario,
        "kind": "spec",
        "consistent": bool(scored["consistent"]),
        "defects_caught": int(scored["defects_caught"]),
        "defects_total": int(scored["defects_total"]),
        "valid_accepted": int(scored["valid_accepted"]),
        "valid_total": int(scored["valid_total"]),
        "false_approvals": list(scored["false_approvals"]),
        "false_rejections": list(scored["false_rejections"]),
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario=scenario,
        submission_kind="spec",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {container_name}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario=scenario,
        submission_kind="spec",
        runtime=runtime_name,
        image=image,
        container_name=container_name,
        ok=ok,
        passed=passed,
        timed_out=False,
        exit_code=exit_code,
        wall_time_ms=wall_ms,
        report=report,
        error=err,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
    )


def grade_spec_isolated(
    *,
    scenario: ScenarioId,
    submission_source: str,
    config: SandboxConfig | None = None,
    observations: Sequence[SpecObservation] | None = None,
    rng: random.Random | None = None,
) -> SandboxGradeResult:
    """Grade Track B (`spec.py`) strictly out-of-container with zero grader files mounted."""
    cfg = config or SandboxConfig()
    if scenario not in _SUPPORTED_SCENARIOS:
        raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
    _validate_sandbox_config(cfg)
    validated_source = _validate_submission_source(submission_source)
    raw_image = os.environ.get("PROOFRIG_SANDBOX_IMAGE", cfg.image) if cfg.allow_env_image_override else cfg.image
    image = _validate_image(raw_image)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")

    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    container_name = f"proofrig-iso-spec-{secrets.token_hex(8)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario=scenario,
        submission_kind="spec",
        runtime_name=runtime_name,
        image=image,
        container_name=container_name,
    )
    if early_err is not None:
        return early_err

    t0 = time.perf_counter()
    host_observations = tuple(observations) if observations is not None else collect_spec_observations(scenario)
    eval_items, guest_records = build_shuffled_spec_batch(host_observations, rng=rng)
    stdin_payload = json.dumps(
        {"protocol": SPEC_GUEST_PROTOCOL, "records": guest_records},
        separators=(",", ":"),
    ).encode("utf-8")
    submission_sha256 = hashlib.sha256(validated_source.encode("utf-8")).hexdigest()

    with tempfile.TemporaryDirectory(prefix="proofrig-iso-spec-") as tmpdir:
        stage_dir = Path(tmpdir)
        stage_isolated_spec_bundle(stage_dir, submission_source=validated_source)
        cmd = build_isolated_spec_container_args(
            runtime_bin,
            container_name=container_name,
            stage_dir=stage_dir,
            image=image,
            config=cfg,
            selinux_enforcing=is_selinux_enforcing(),
            run_id=run_id,
        )
        if cancel_event is not None and cancel_event.is_set():
            raise SandboxError("Sandbox execution cancelled due to server shutdown.")
        timed_out, cancelled, exit_code, raw_stdout, stderr_tail, stderr_truncated, cleanup_failed = (
            _execute_container_with_stdin(
                cmd,
                stdin_bytes=stdin_payload,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                container_name=container_name,
                timeout_sec=cfg.timeout_sec,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                max_output_bytes=cfg.max_output_bytes,
                cancel_event=cancel_event,
                env=_split_runtime_env({}),
            )
        )

    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    return _finalize_spec_result(
        scenario=scenario,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        container_name=container_name,
        eval_items=eval_items,
        timed_out=timed_out,
        cancelled=cancelled,
        exit_code=exit_code,
        wall_ms=wall_ms,
        raw_stdout=raw_stdout,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        timeout_sec=cfg.timeout_sec,
    )


# ---------------------------------------------------------------------------
# Track A (`fix.py`) PR-01 host-side transport, fault RPC, and audit helpers
# ---------------------------------------------------------------------------


def _relay_sockets(left: socket.socket, right: socket.socket, stop_event: threading.Event) -> None:
    sel = selectors.DefaultSelector()
    try:
        left.setblocking(False)
        right.setblocking(False)
        sel.register(left, selectors.EVENT_READ, right)
        sel.register(right, selectors.EVENT_READ, left)
        while not stop_event.is_set() and sel.get_map():
            for key, _ in sel.select(timeout=0.1):
                src = cast(socket.socket, key.fileobj)
                dst = cast(socket.socket, key.data)
                try:
                    chunk = src.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    chunk = b""
                if not chunk:
                    with contextlib.suppress(KeyError, ValueError):
                        sel.unregister(src)
                    with contextlib.suppress(OSError):
                        dst.shutdown(socket.SHUT_WR)
                    continue
                try:
                    dst.setblocking(True)
                    dst.sendall(chunk)
                    dst.setblocking(False)
                except OSError:
                    return
    finally:
        sel.close()


def _send_stripe_forbidden(client: socket.socket, reason: str) -> None:
    body = json.dumps({"error": reason}, separators=(",", ":")).encode("utf-8")
    raw = (
        "HTTP/1.1 403 Forbidden\r\n"
        "Content-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Connection: close\r\n\r\n"
    ).encode("ascii") + body
    with contextlib.suppress(OSError):
        client.sendall(raw)


def _relay_single_http_exchange(client: socket.socket, upstream: socket.socket, stop_event: threading.Event) -> None:
    """Relay one HTTP request/response pair, closing immediately once either side finishes."""
    sel = selectors.DefaultSelector()
    try:
        client.setblocking(False)
        upstream.setblocking(False)
        sel.register(client, selectors.EVENT_READ, "client")
        sel.register(upstream, selectors.EVENT_READ, "upstream")
        while not stop_event.is_set() and sel.get_map():
            for key, _ in sel.select(timeout=0.1):
                role = key.data
                src = client if role == "client" else upstream
                dst = upstream if role == "client" else client
                try:
                    chunk = src.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    return
                if not chunk:
                    if role == "upstream":
                        with contextlib.suppress(OSError):
                            client.shutdown(socket.SHUT_WR)
                    return
                try:
                    dst.setblocking(True)
                    dst.sendall(chunk)
                    dst.setblocking(False)
                except OSError:
                    return
    finally:
        sel.close()


class UdsToTcpRelay:
    """Host AF_UNIX -> loopback TCP relay with optional exact HTTP path gating (in-process or `spc_t`)."""

    def __init__(
        self,
        sock_path: Path,
        target_host: str,
        target_port: int,
        *,
        http_allow_path: str | None = None,
    ) -> None:
        self._sock_path = sock_path
        self._target_host = target_host
        self._target_port = target_port
        self._http_allow_path = http_allow_path
        self._stop_event = threading.Event()
        self._srv: socket.socket | None = None
        self._lock = threading.Lock()
        self.blocked_count = 0
        self._active_sockets: set[socket.socket] = set()
        self._accept_thread: threading.Thread | None = None
        self._workers: list[threading.Thread] = []

    def start(self) -> UdsToTcpRelay:
        if self._sock_path.exists():
            self._sock_path.unlink()
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(str(self._sock_path))
        self._sock_path.chmod(0o666)
        srv.listen(128)
        srv.settimeout(0.1)
        self._srv = srv
        self._stop_event.clear()
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()
        return self

    def close(self) -> None:
        self._stop_event.set()
        if self._srv is not None:
            with contextlib.suppress(OSError):
                self._srv.close()
            self._srv = None
        with self._lock:
            active = list(self._active_sockets)
        for sock in active:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                sock.close()
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=1.5)
            self._accept_thread = None
        for worker in self._workers:
            worker.join(timeout=0.5)
        self._workers.clear()
        with contextlib.suppress(OSError):
            self._sock_path.unlink()

    def _accept_loop(self) -> None:
        assert self._srv is not None
        while not self._stop_event.is_set():
            try:
                client, _ = self._srv.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            worker = threading.Thread(target=self._handle_client, args=(client,), daemon=True)
            worker.start()
            self._workers.append(worker)

    def _handle_http_gated(self, client: socket.socket) -> socket.socket | None:
        client.settimeout(10.0)
        parsed_head = _read_http_head(client)
        if parsed_head is None:
            return None
        head_bytes, remainder = parsed_head
        lines = head_bytes.decode("latin-1").split("\r\n")
        parts = lines[0].split(" ") if lines else []
        if len(parts) != 3:
            with self._lock:
                self.blocked_count += 1
            _send_stripe_forbidden(client, "malformed_request_line")
            return None
        method, target, version = parts
        path_only = target.split("?", 1)[0]
        if method.upper() not in {"GET", "POST"} or path_only != self._http_allow_path:
            with self._lock:
                self.blocked_count += 1
            _send_stripe_forbidden(client, "forbidden_stripe_path")
            return None

        # Force Connection: close upstream so keep-alive cannot smuggle a second request.
        filtered_headers = [
            line for line in lines[1:] if line and not line.lower().startswith(("connection:", "proxy-connection:"))
        ]
        filtered_headers.append("Connection: close")
        rebuilt_head = f"{method.upper()} {target} {version}\r\n" + "\r\n".join(filtered_headers) + "\r\n\r\n"

        upstream = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        upstream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        upstream.settimeout(5.0)
        upstream.connect((self._target_host, self._target_port))
        with self._lock:
            self._active_sockets.add(upstream)
        upstream.sendall(rebuilt_head.encode("latin-1") + remainder)
        _relay_single_http_exchange(client, upstream, self._stop_event)
        return upstream

    def _handle_client(self, client: socket.socket) -> None:
        upstream: socket.socket | None = None
        with self._lock:
            self._active_sockets.add(client)
        try:
            if self._http_allow_path is not None:
                upstream = self._handle_http_gated(client)
                return
            upstream = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            upstream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            upstream.settimeout(5.0)
            upstream.connect((self._target_host, self._target_port))
            with self._lock:
                self._active_sockets.add(upstream)
            _relay_sockets(client, upstream, self._stop_event)
        except OSError, ValueError:
            pass
        finally:
            with self._lock:
                self._active_sockets.discard(client)
                if upstream is not None:
                    self._active_sockets.discard(upstream)
            with contextlib.suppress(OSError):
                client.close()
            if upstream is not None:
                with contextlib.suppress(OSError):
                    upstream.close()


@contextlib.contextmanager
def _managed_uds_relays(
    *,
    mappings: Sequence[tuple[Path, str, int, str | None]],
    ctl_dir: Path,
    selinux_enforcing: bool,
    startup_timeout_sec: float = 10.0,
) -> Generator[None]:
    """Serve host UDS relays in-process (non-SELinux) or under `runcon -t spc_t` (SELinux enforcing)."""
    if not selinux_enforcing:
        relays = [
            UdsToTcpRelay(sock_path, host, port, http_allow_path=allow_path).start()
            for sock_path, host, port, allow_path in mappings
        ]
        try:
            yield
        finally:
            for relay in relays:
                relay.close()
        return

    runcon_bin = shutil.which("runcon")
    if runcon_bin is None:
        raise SandboxError("SELinux is enforcing but `runcon` was not found on PATH; cannot launch `spc_t` UDS relay.")

    ctl_dir.mkdir(parents=True, exist_ok=True)
    ctl_dir.chmod(0o700)
    ready_file = ctl_dir / "relay.ready"
    repo_root = str(Path(__file__).resolve().parent.parent.parent)
    relay_env = dict(os.environ)
    relay_env["PYTHONDONTWRITEBYTECODE"] = "1"
    existing_pp = relay_env.get("PYTHONPATH", "")
    relay_env["PYTHONPATH"] = f"{repo_root}{os.pathsep}{existing_pp}" if existing_pp else repo_root

    map_args: list[str] = []
    for sock_path, host, port, allow_path in mappings:
        spec = f"{sock_path}={host}:{port}" + (f":{allow_path}" if allow_path is not None else "")
        map_args.extend(["--map", spec])

    cmd = [
        runcon_bin,
        "-t",
        "spc_t",
        "/bin/sh",
        "-c",
        'exec "$@"',
        "_",
        sys.executable,
        "-m",
        "engine.sandbox.isolated_verifier",
        "--serve-uds-relay",
        "--ready-file",
        str(ready_file),
        *map_args,
    ]
    try:
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=relay_env,
            start_new_session=True,
        )
    except OSError as exc:
        raise SandboxError(f"Failed to launch SELinux spc_t UDS relay via runcon: {exc}") from exc

    try:
        deadline = time.monotonic() + startup_timeout_sec
        while not ready_file.is_file():
            rc = proc.poll()
            if rc is not None:
                err_bytes = proc.stderr.read() if proc.stderr is not None else b""
                err_msg = err_bytes.decode("utf-8", errors="replace").strip()[-500:]
                raise SandboxError(f"SELinux spc_t UDS relay exited early with code {rc}: {err_msg or 'no stderr'}")
            if time.monotonic() >= deadline:
                raise SandboxError(f"SELinux spc_t UDS relay did not signal ready within {startup_timeout_sec:.1f}s.")
            time.sleep(0.015)
        yield
    finally:
        _terminate_pgroup(proc, grace_sec=2.0)
        if proc.stderr is not None:
            with contextlib.suppress(OSError):
                proc.stderr.close()
        for sock_path, _, _, _ in mappings:
            with contextlib.suppress(OSError):
                sock_path.unlink()


class _LineTooLongError(ValueError):
    """Raised when an incoming NDJSON frame exceeds its bounded byte limit."""


def _mkdir_chmod(path: Path, mode: int) -> Path:
    """Create a directory and enforce exact permissions regardless of host process umask."""
    path.mkdir(parents=True, exist_ok=True)
    path.chmod(mode)
    return path


def _read_bounded_line(
    sock: socket.socket,
    *,
    max_bytes: int,
    timeout: float | None = None,
    buf: bytearray | None = None,
) -> bytes | None:
    """Read one newline-delimited frame from `sock` without buffering more than `max_bytes` bytes."""
    state = buf if buf is not None else bytearray()
    if timeout is not None:
        sock.settimeout(timeout)
    while True:
        nl_idx = state.find(b"\n")
        if nl_idx != -1:
            if nl_idx + 1 > max_bytes:
                del state[: nl_idx + 1]
                raise _LineTooLongError(f"Line exceeded {max_bytes} byte limit.")
            line = bytes(state[: nl_idx + 1])
            del state[: nl_idx + 1]
            return line
        if len(state) >= max_bytes:
            state.clear()
            raise _LineTooLongError(f"Line exceeded {max_bytes} byte limit.")
        to_read = min(8192, max_bytes - len(state) + 1)
        chunk = sock.recv(to_read)
        if not chunk:
            if not state:
                return None
            if len(state) > max_bytes:
                state.clear()
                raise _LineTooLongError(f"Line exceeded {max_bytes} byte limit.")
            line = bytes(state)
            state.clear()
            return line
        state.extend(chunk)


def _safe_non_bool_int(raw: Any, *, default: int) -> int:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    return default


class _HostFaultRpcServer:
    """Single-connection host RPC server deciding PR-01 post-charge DB commit faults."""

    def __init__(
        self,
        *,
        stripe: pr01_stripe.StripeMockServer,
        db_faults: pr01_db.DbFaultConfig,
        persistent_fail_order_ids: frozenset[str] = frozenset(),
    ) -> None:
        self._stripe = stripe
        self._db_faults = db_faults
        self._persistent_fail = persistent_fail_order_ids
        self._stop_event = threading.Event()
        self._injected_lock = threading.Lock()
        self._injected_fault_orders: set[str] = set()
        self.protocol_error = False
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(4)
        self._srv.settimeout(0.1)
        self.port = int(self._srv.getsockname()[1])
        self._client: socket.socket | None = None
        self._thread = threading.Thread(target=self._serve_single_client, daemon=True)
        self._thread.start()

    @property
    def injected_fault_orders(self) -> frozenset[str]:
        with self._injected_lock:
            return frozenset(self._injected_fault_orders)

    def _should_fail(self, order_id: str) -> bool:
        # Never allow pre-charge probes to consume one-shot post-charge DB commit faults.
        if not any(ch.order_id == order_id for ch in self._stripe.ledger()):
            return False
        if self._persistent_fail:
            fail = order_id in self._persistent_fail
        else:
            fail = self._db_faults.should_fail_commit(order_id)
        if fail:
            with self._injected_lock:
                self._injected_fault_orders.add(order_id)
        return fail

    def _accept_single_client(self) -> socket.socket | None:
        while not self._stop_event.is_set():
            try:
                client, _ = self._srv.accept()
                return client
            except TimeoutError:
                continue
            except OSError:
                return None
        return None

    def _serve_single_client(self) -> None:
        client = self._accept_single_client()
        if client is None:
            return
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._client = client
        # Stop accepting additional connections once guest_pr01_runner.py has attached.
        with contextlib.suppress(OSError):
            self._srv.close()
        buf = bytearray()
        try:
            while not self._stop_event.is_set():
                try:
                    raw_line = _read_bounded_line(
                        client,
                        max_bytes=_MAX_FAULT_RPC_LINE_BYTES,
                        timeout=0.2,
                        buf=buf,
                    )
                except TimeoutError:
                    continue
                if raw_line is None:
                    break
                stripped = raw_line.strip()
                if not stripped:
                    continue
                req = json.loads(stripped.decode("utf-8"))
                if not isinstance(req, dict):
                    self.protocol_error = True
                    break
                order_id = str(req.get("order_id", ""))
                fail = self._should_fail(order_id)
                client.sendall((json.dumps({"fail": fail}, separators=(",", ":")) + "\n").encode("utf-8"))
        except _LineTooLongError, UnicodeDecodeError, ValueError:
            self.protocol_error = True
        except OSError:
            pass
        finally:
            with contextlib.suppress(OSError):
                client.close()

    def close(self) -> None:
        self._stop_event.set()
        with contextlib.suppress(OSError):
            self._srv.close()
        if self._client is not None:
            with contextlib.suppress(OSError):
                self._client.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                self._client.close()
        self._thread.join(timeout=1.5)


@dataclass
class _PendingControlReply:
    event: threading.Event
    payload: dict[str, Any] | None = None


class _HostControlServer:
    """Single-connection NDJSON command channel driving a PR-01 guest container from the host."""

    def __init__(self) -> None:
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._pending: dict[int, _PendingControlReply] = {}
        self._next_req_id = 1
        self._disconnected = False
        self.implementation: str = "checkout_app"
        self.init_error: str | None = None
        self.protocol_error = False

        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(4)
        self._srv.settimeout(0.1)
        self.port = int(self._srv.getsockname()[1])
        self._client: socket.socket | None = None
        self._thread = threading.Thread(target=self._run_reader, daemon=True)
        self._thread.start()

    def _mark_disconnected(self) -> None:
        with self._lock:
            self._disconnected = True
            pending_list = list(self._pending.values())
        for slot in pending_list:
            slot.event.set()
        self._ready_event.set()

    def _accept_single_client(self) -> socket.socket | None:
        while not self._stop_event.is_set():
            try:
                client, _ = self._srv.accept()
                return client
            except TimeoutError:
                continue
            except OSError:
                return None
        return None

    def _dispatch_message(self, msg: Any) -> None:
        if not isinstance(msg, dict):
            self.protocol_error = True
            return
        msg_type = msg.get("type")
        if msg_type == "ready":
            self.implementation = str(msg.get("implementation") or "checkout_app")
            self._ready_event.set()
        elif msg_type == "init_error":
            self.init_error = str(msg.get("error") or "Guest initialization failed.")
            self._ready_event.set()
        elif msg_type in {"http_response", "pool_stats_response", "shutdown_ack"}:
            raw_req_id = msg.get("req_id")
            if not isinstance(raw_req_id, int) or isinstance(raw_req_id, bool):
                self.protocol_error = True
                return
            with self._lock:
                slot = self._pending.pop(raw_req_id, None)
            if slot is not None:
                slot.payload = msg
                slot.event.set()

    def _run_reader(self) -> None:
        client = self._accept_single_client()
        if client is None:
            self._mark_disconnected()
            return
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with self._send_lock:
            self._client = client
        # Reject any subsequent connections once guest_pr01_runner.py has attached.
        with contextlib.suppress(OSError):
            self._srv.close()

        buf = bytearray()
        try:
            while not self._stop_event.is_set():
                try:
                    raw_line = _read_bounded_line(
                        client,
                        max_bytes=_MAX_CONTROL_RPC_LINE_BYTES,
                        timeout=0.2,
                        buf=buf,
                    )
                except TimeoutError:
                    continue
                if raw_line is None:
                    break
                stripped = raw_line.strip()
                if stripped:
                    self._dispatch_message(json.loads(stripped.decode("utf-8")))
        except _LineTooLongError, UnicodeDecodeError, ValueError:
            self.protocol_error = True
        except OSError:
            pass
        finally:
            self._mark_disconnected()
            with self._send_lock:
                self._client = None
            with contextlib.suppress(OSError):
                client.close()

    def wait_ready(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes],
        cancel_event: threading.Event | None,
    ) -> tuple[bool, bool, bool]:
        """Wait for guest ready or init_error. Returns `(ready_ok, timed_out, cancelled)`."""
        while True:
            if cancel_event is not None and cancel_event.is_set():
                return False, False, True
            if self._ready_event.is_set():
                return (self.init_error is None and not self._disconnected), False, False
            if proc.poll() is not None:
                return False, False, False
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return False, True, False
            self._ready_event.wait(timeout=min(0.05, remaining))

    def _send_and_wait(self, msg: dict[str, Any], *, timeout_sec: float) -> dict[str, Any] | None:
        with self._lock:
            if self._disconnected:
                return None
            req_id = self._next_req_id
            self._next_req_id += 1
            slot = _PendingControlReply(event=threading.Event())
            self._pending[req_id] = slot
        payload = {**msg, "req_id": req_id}
        wire = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        with self._send_lock:
            client = self._client
            if client is None:
                with self._lock:
                    self._pending.pop(req_id, None)
                return None
            try:
                client.sendall(wire)
            except OSError:
                with self._lock:
                    self._pending.pop(req_id, None)
                return None

        finished = slot.event.wait(timeout=max(0.01, timeout_sec))
        if not finished:
            with self._lock:
                self._pending.pop(req_id, None)
            return None
        return slot.payload

    def request_http(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        timeout_sec: float = pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC,
    ) -> tuple[int, dict[str, Any]]:
        reply = self._send_and_wait(
            {
                "type": "http",
                "method": method,
                "path": path,
                "body": body,
                "timeout_sec": timeout_sec,
            },
            timeout_sec=timeout_sec,
        )
        if reply is None:
            return 504, {"error": "host_client_timeout"}
        status = _safe_non_bool_int(reply.get("status"), default=500)
        resp_body = reply.get("body")
        return status, resp_body if isinstance(resp_body, dict) else {}

    def request_pool_stats(self, *, timeout_sec: float = 2.0) -> dict[str, int]:
        reply = self._send_and_wait({"type": "pool_stats"}, timeout_sec=timeout_sec)
        if reply is not None and isinstance(reply.get("pool"), dict):
            pool = reply["pool"]
            return {
                "max_in_use": _safe_non_bool_int(pool.get("max_in_use"), default=0),
                "pool_timeouts": _safe_non_bool_int(pool.get("pool_timeouts"), default=0),
            }
        return {"max_in_use": 0, "pool_timeouts": 0}

    def request_shutdown(self, *, timeout_sec: float = 2.0) -> dict[str, int] | None:
        reply = self._send_and_wait({"type": "shutdown"}, timeout_sec=timeout_sec)
        if reply is not None and isinstance(reply.get("pool"), dict):
            pool = reply["pool"]
            return {
                "max_in_use": _safe_non_bool_int(pool.get("max_in_use"), default=0),
                "pool_timeouts": _safe_non_bool_int(pool.get("pool_timeouts"), default=0),
            }
        return None

    def close(self) -> None:
        self._stop_event.set()
        with contextlib.suppress(OSError):
            self._srv.close()
        with self._send_lock:
            client = self._client
        if client is not None:
            with contextlib.suppress(OSError):
                client.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                client.close()
        self._thread.join(timeout=1.5)


def stage_isolated_pr01_fix_bundle(stage_root: Path, *, submission_source: str) -> Path:
    """Export verified zero-leakage PR-01 starter runtime, overlay `checkout.py`, and add guest runner."""
    stage_root.mkdir(parents=True, exist_ok=True)
    stage_root.chmod(0o755)
    pr01_starter.export_starter_repo(stage_root)
    pr01_starter.verify_zero_leakage(stage_root)

    # Remove host-only local test helpers (`stripe_mock.py`, `tests/`, `run_bench.py`, `spec.py`)
    # so the guest sees only the runtime starter modules plus submitted `checkout.py`.
    for rel_file in _PR01_STARTER_PRUNE_FILES:
        target = stage_root / rel_file
        if target.exists():
            target.unlink()
    for rel_dir in _PR01_STARTER_PRUNE_DIRS:
        target_dir = stage_root / rel_dir
        if target_dir.is_dir():
            shutil.rmtree(target_dir)

    checkout_path = stage_root / "checkout.py"
    checkout_path.write_text(submission_source, encoding="utf-8")
    checkout_path.chmod(0o644)

    runner_dst = stage_root / "guest_pr01_runner.py"
    shutil.copyfile(_sandbox_dir() / "guest_pr01_runner.py", runner_dst)
    runner_dst.chmod(0o644)

    for item in stage_root.rglob("*"):
        if item.is_dir():
            item.chmod(0o755)
        elif item.is_file():
            item.chmod(0o644)
    return stage_root


def build_isolated_pr01_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    work_dir: Path,
    data_dir: Path,
    sock_dir: Path,
    image: str,
    config: SandboxConfig,
    selinux_enforcing: bool,
    pool_max_size: int,
    pool_acquire_timeout_sec: float,
    stripe_timeout_sec: float,
    run_id: str | None = None,
) -> list[str]:
    """Build hardened OCI arguments for a PR-01 Track A out-of-container guest instance."""
    ro_opts = "ro,Z" if selinux_enforcing else "ro"
    rw_opts = "rw,Z" if selinux_enforcing else "rw"
    sock_opts = "ro,z" if selinux_enforcing else "ro"
    args = [
        runtime_bin,
        "run",
        "--rm",
        "--pull=never",
        "--name",
        container_name,
    ]
    if run_id is not None:
        args.extend(["--label", f"{SANDBOX_RUN_LABEL_KEY}={run_id}"])
    args.extend(
        [
            "--init",
            "--network",
            "none",
            "--read-only",
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,size={config.tmpfs_size_mb}m",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--pids-limit",
            str(config.pids_limit),
            "--memory",
            config.memory_limit,
            "--cpus",
            config.cpus,
            "--user",
            "65534:65534",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            "-v",
            f"{work_dir}:/work:{ro_opts}",
            "-v",
            f"{data_dir}:/data:{rw_opts}",
            "-v",
            f"{sock_dir}:{_CONTAINER_UDS_DIR}:{sock_opts}",
            "-w",
            "/work",
            image,
            "python3",
            "-I",
            "-B",
            "/work/guest_pr01_runner.py",
            "--work-dir",
            "/work",
            "--db-path",
            "/data/checkout.db",
            "--uds-dir",
            _CONTAINER_UDS_DIR,
            "--pool-max-size",
            str(pool_max_size),
            "--pool-acquire-timeout",
            str(pool_acquire_timeout_sec),
            "--stripe-timeout",
            str(stripe_timeout_sec),
        ]
    )
    return args


def _safe_rmtree(path: Path, *, runtime_name: str, runtime_bin: str) -> None:
    try:
        shutil.rmtree(path)
    except OSError:
        if runtime_name == "podman":
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                subprocess.run(
                    [runtime_bin, "unshare", "rm", "-rf", str(path)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=5.0,
                    check=False,
                )
        shutil.rmtree(path, ignore_errors=True)


def _copy_regular_bounded_file(src: Path, dst: Path, *, max_bytes: int, required: bool) -> bool:
    """Safely copy a regular file without following symlinks, blocking on FIFOs, or exceeding max_bytes."""
    try:
        fd = os.open(str(src), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return not required
    except OSError:
        return False

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > max_bytes:
            return False
        total = 0
        with os.fdopen(fd, "rb") as src_fh:
            fd = -1
            with dst.open("wb") as dst_fh:
                while True:
                    chunk = src_fh.read(65536)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > max_bytes:
                        return False
                    dst_fh.write(chunk)
        return True
    except OSError:
        return False
    finally:
        if fd >= 0:
            with contextlib.suppress(OSError):
                os.close(fd)


def _validate_orders_table_schema(conn: sqlite3.Connection) -> bool:
    """Confirm `orders` is a plain SQLite table with no generated columns, views, or triggers."""
    schema_rows = [
        (str(r[0]), r[1]) for r in conn.execute("SELECT type, sql FROM sqlite_master WHERE lower(name) = 'orders'")
    ]
    if (
        len(schema_rows) != 1
        or schema_rows[0][0] != "table"
        or not isinstance(schema_rows[0][1], str)
        or schema_rows[0][1].lstrip().upper().startswith("CREATE VIRTUAL TABLE")
    ):
        return False

    suspicious = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE lower(tbl_name) = 'orders' AND type IN ('trigger', 'view') LIMIT 1"
    ).fetchone()
    if suspicious is not None:
        return False

    xinfo_rows = conn.execute("PRAGMA table_xinfo(orders)").fetchall()
    col_names: set[str] = set()
    for col in xinfo_rows:
        hidden = col["hidden"]
        name = col["name"]
        if not isinstance(hidden, int) or isinstance(hidden, bool) or hidden != 0 or not isinstance(name, str):
            return False
        col_names.add(name.lower())
    return bool(xinfo_rows) and _AUDIT_REQUIRED_ORDER_COLS.issubset(col_names)


def _audit_sqlite_orders(data_dir: Path) -> list[dict[str, Any]] | None:
    """Safely copy SQLite WAL files into host storage and audit `orders` rows with strict bounds.

    Returns `None` on any security or schema violation (symlink, FIFO, oversize file, non-table
    `orders` view, generated column, trigger, query timeout, malformed row types, or SQLite error).
    """
    with tempfile.TemporaryDirectory(prefix="pr-db-audit-") as audit_tmp:
        audit_root = Path(audit_tmp)
        for suffix in ("", "-wal", "-shm"):
            candidate = data_dir / f"checkout.db{suffix}"
            if not _copy_regular_bounded_file(
                candidate,
                audit_root / candidate.name,
                max_bytes=_MAX_AUDIT_DB_FILE_BYTES,
                required=(suffix == ""),
            ):
                return None

        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(str(audit_root / "checkout.db"), timeout=2.0)
            conn.row_factory = sqlite3.Row
            conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, _AUDIT_SQLITE_MAX_LENGTH)
            conn.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, _AUDIT_SQLITE_MAX_SQL_LENGTH)
            conn.setlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH, _AUDIT_SQLITE_MAX_EXPR_DEPTH)
            conn.execute("PRAGMA trusted_schema = OFF")
            conn.execute("PRAGMA query_only = ON")
            query_deadline = time.monotonic() + _AUDIT_SQLITE_DEADLINE_SEC

            def _check_deadline() -> int:
                return 1 if time.monotonic() > query_deadline else 0

            conn.set_progress_handler(_check_deadline, 1000)
            if not _validate_orders_table_schema(conn):
                return None

            rows = conn.execute(
                f"SELECT order_id, amount_cents, status, charge_id FROM orders LIMIT {_AUDIT_ORDERS_LIMIT}"
            ).fetchall()
            parsed_rows: list[dict[str, Any]] = []
            for r in rows:
                order_id = r["order_id"]
                amount_cents = r["amount_cents"]
                status = r["status"]
                charge_id = r["charge_id"]
                if (
                    not isinstance(order_id, str)
                    or not isinstance(status, str)
                    or not isinstance(amount_cents, int)
                    or isinstance(amount_cents, bool)
                    or (charge_id is not None and not isinstance(charge_id, str))
                ):
                    return None
                parsed_rows.append(
                    {
                        "order_id": order_id,
                        "amount_cents": amount_cents,
                        "status": status,
                        "charge_id": charge_id,
                    }
                )
            return parsed_rows
        except TypeError, ValueError, sqlite3.Error:
            return None
        finally:
            if conn is not None:
                with contextlib.suppress(sqlite3.Error):
                    conn.set_progress_handler(None, 0)
                with contextlib.suppress(sqlite3.Error):
                    conn.close()


def _stripe_ledger_payload(stripe: pr01_stripe.StripeMockServer) -> dict[str, Any]:
    return {
        "charges": [
            {
                "charge_id": c.charge_id,
                "order_id": c.order_id,
                "amount_cents": c.amount_cents,
                "idempotency_key": c.idempotency_key,
            }
            for c in stripe.ledger()
        ]
    }


@dataclass
class _GuestContainerSession:
    container_name: str
    proc: subprocess.Popen[bytes]
    stdout_sink: list[tuple[bytes, bool]]
    stderr_sink: list[tuple[bytes, bool]]
    reader_errors: list[Exception]
    started_threads: list[threading.Thread]
    stderr_tail: str = ""
    stderr_truncated: bool = False
    exit_code: int = -1
    cleanup_failed: bool = False


def _launch_pr01_container(
    *,
    cmd: list[str],
    runtime_bin: str,
    container_name: str,
    max_output_bytes: int,
) -> _GuestContainerSession:
    try:
        proc = subprocess.Popen(
            cmd,
            env=_split_runtime_env({}),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise SandboxError(f"Failed to launch container runtime {runtime_bin!r} for {container_name}: {exc}") from exc

    stdout_sink: list[tuple[bytes, bool]] = []
    stderr_sink: list[tuple[bytes, bool]] = []
    reader_errors: list[Exception] = []
    started_threads: list[threading.Thread] = []
    _start_stream_readers(
        proc,
        max_output_bytes=max_output_bytes,
        stdout_sink=stdout_sink,
        stderr_sink=stderr_sink,
        reader_errors=reader_errors,
        started=started_threads,
    )
    return _GuestContainerSession(
        container_name=container_name,
        proc=proc,
        stdout_sink=stdout_sink,
        stderr_sink=stderr_sink,
        reader_errors=reader_errors,
        started_threads=started_threads,
    )


def _finish_pr01_container(
    session: _GuestContainerSession,
    *,
    runtime_name: str,
    runtime_bin: str,
    cleanup_timeout_sec: float,
    force_kill: bool,
    grace_sec: float = 3.0,
) -> None:
    removed = False
    if force_kill:
        session.exit_code, removed = _force_kill_and_teardown_container(
            session.proc,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            container_name=session.container_name,
            cleanup_timeout_sec=cleanup_timeout_sec,
        )
        session.cleanup_failed = not removed
    else:
        try:
            session.exit_code = session.proc.wait(timeout=max(0.2, grace_sec))
        except subprocess.TimeoutExpired:
            session.exit_code, removed = _force_kill_and_teardown_container(
                session.proc,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                container_name=session.container_name,
                cleanup_timeout_sec=cleanup_timeout_sec,
            )
            session.cleanup_failed = not removed

    if session.exit_code != 0 and not removed and not session.cleanup_failed:
        removed = _force_remove_container(runtime_bin, session.container_name, cleanup_timeout_sec)
        session.cleanup_failed = not removed

    with contextlib.suppress(RuntimeError):
        _join_stream_readers(session.started_threads, session.reader_errors, container_name=session.container_name)
    for thread in session.started_threads:
        thread.join(timeout=1.0)

    err_bytes, err_truncated = session.stderr_sink[0] if session.stderr_sink else (b"", False)
    raw_stderr = err_bytes.decode("utf-8", errors="replace").strip()
    if len(raw_stderr) > STDERR_TAIL_CHARS:
        raw_stderr = raw_stderr[-STDERR_TAIL_CHARS:]
        err_truncated = True
    session.stderr_tail = raw_stderr
    session.stderr_truncated = err_truncated


@dataclass
class _ScheduleOutcome:
    schedule_name: str
    implementation: str = "checkout_app"
    telemetry: pr01_grader.ObservableTelemetry | None = None
    passed: bool = False
    fault_injection_bypassed: bool = False
    timed_out: bool = False
    cancelled: bool = False
    error: str | None = None
    stderr_tail: str = ""
    stderr_truncated: bool = False
    cleanup_failed: bool = False
    image_missing: bool = False
    exit_code: int = 0
    containers: tuple[str, ...] = ()


def _drive_single_phase_burst(
    *,
    control: _HostControlServer,
    schedule: pr01_grader.WorkloadSchedule,
    deadline: float,
) -> tuple[list[tuple[int, float]], float, int, dict[str, int], bool]:
    t_start = time.perf_counter()

    def _fire_order(oid: str) -> tuple[int, float]:
        t_req = time.perf_counter()
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return 504, 0.0
        req_timeout = min(pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC, remaining)
        status, _ = control.request_http(
            "POST",
            "/checkout",
            body={"order_id": oid, "amount_cents": pr01_grader.ORDER_AMOUNT_CENTS},
            timeout_sec=req_timeout,
        )
        return status, (time.perf_counter() - t_req) * 1000.0

    with ThreadPoolExecutor(max_workers=schedule.concurrency) as executor:
        outcomes = list(executor.map(_fire_order, schedule.order_ids))

    if time.monotonic() >= deadline:
        return outcomes, 0.0, 504, {"max_in_use": 0, "pool_timeouts": 0}, True

    elapsed_ms = round((time.perf_counter() - t_start) * 1000.0, 1)
    time.sleep(0.08)
    reconcile_timeout = min(pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC, max(0.05, deadline - time.monotonic()))
    reconcile_status, _ = control.request_http("POST", "/_reconcile", body={}, timeout_sec=reconcile_timeout)
    pool_stats = control.request_pool_stats(timeout_sec=min(2.0, max(0.1, deadline - time.monotonic())))
    shutdown_stats = control.request_shutdown(timeout_sec=min(2.0, max(0.1, deadline - time.monotonic())))
    if shutdown_stats is not None:
        pool_stats = shutdown_stats
    return outcomes, elapsed_ms, reconcile_status, pool_stats, False


def _build_single_phase_telemetry(
    *,
    schedule: pr01_grader.WorkloadSchedule,
    data_dir: Path,
    stripe: pr01_stripe.StripeMockServer,
    outcomes: list[tuple[int, float]],
    elapsed_ms: float,
    reconcile_status: int,
    pool_stats: dict[str, int],
) -> tuple[pr01_grader.ObservableTelemetry, bool]:
    orders_rows = _audit_sqlite_orders(data_dir)
    db_audit_ok = orders_rows is not None
    ledger_payload = _stripe_ledger_payload(stripe)
    latencies = sorted(lat for _, lat in outcomes)
    p99_idx = min(len(latencies) - 1, int(0.99 * len(latencies)))
    p99_ms = round(latencies[p99_idx], 1)
    http_5xx = sum(1 for st, _ in outcomes if st >= 500) + (1 if reconcile_status >= 500 else 0)
    charge_cnt, dups, orph, verified = pr01_grader._compute_settlement_counts(
        schedule.order_ids,
        {"orders": orders_rows or []},
        ledger_payload,
    )
    return (
        pr01_grader.ObservableTelemetry(
            schedule_name=schedule.name,
            is_crash_restart=False,
            total_orders=len(schedule.order_ids),
            p99_ms=p99_ms,
            elapsed_ms=elapsed_ms,
            pool_max_in_use=int(pool_stats["max_in_use"]),
            pool_timeouts=int(pool_stats["pool_timeouts"]),
            http_5xx=http_5xx,
            stripe_charge_count=charge_cnt,
            duplicate_charges=dups,
            orphaned_paid_charges=orph,
            verified_paid_matches=verified,
        ),
        db_audit_ok,
    )


def _check_post_charge_fault_bypassed(
    *,
    target_order_ids: frozenset[str],
    stripe: pr01_stripe.StripeMockServer,
    injected_fault_orders: frozenset[str],
    pre_recovery_orders: list[dict[str, Any]] | None = None,
    require_unpaid_before_recovery: bool = False,
) -> bool:
    """Return True if any charged target order bypassed host-injected commit faults."""
    charged_targets = target_order_ids & {c.order_id for c in stripe.ledger()}
    if not charged_targets:
        return False
    if not (charged_targets <= injected_fault_orders):
        return True
    if require_unpaid_before_recovery:
        if pre_recovery_orders is None:
            return True
        by_id = {o["order_id"]: o for o in pre_recovery_orders}
        if any(by_id.get(oid, {}).get("status") == "PAID" for oid in charged_targets):
            return True
    return False


def _run_pr01_single_phase_isolated(
    *,
    schedule: pr01_grader.WorkloadSchedule,
    work_dir: Path,
    tmp_root: Path,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / f"phase-{schedule.name}", 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o777)
    sock_dir = _mkdir_chmod(phase_root / "s", 0o755)
    ctl_dir = phase_root / "c"

    fresh_db_faults = pr01_db.DbFaultConfig(
        slow_query_order_ids=schedule.db_faults.slow_query_order_ids,
        slow_query_delay_sec=schedule.db_faults.slow_query_delay_sec,
        fail_post_charge_commit_order_ids=schedule.db_faults.fail_post_charge_commit_order_ids,
    )
    stripe = pr01_stripe.StripeMockServer(schedule=schedule.stripe_faults)
    stripe_port = int(stripe.base_url.rsplit(":", 1)[1])
    fault_rpc = _HostFaultRpcServer(stripe=stripe, db_faults=fresh_db_faults)
    control = _HostControlServer()
    container_name = f"proofrig-iso-pr01-{schedule.name[:6]}-{secrets.token_hex(6)}"
    mappings = (
        (sock_dir / _STRIPE_SOCK_NAME, "127.0.0.1", stripe_port, "/v1/charges"),
        (sock_dir / _CONTROL_SOCK_NAME, "127.0.0.1", control.port, None),
        (sock_dir / _FAULT_SOCK_NAME, "127.0.0.1", fault_rpc.port, None),
    )

    session: _GuestContainerSession | None = None
    try:
        with _managed_uds_relays(mappings=mappings, ctl_dir=ctl_dir, selinux_enforcing=selinux_enforcing):
            cmd = build_isolated_pr01_container_args(
                runtime_bin,
                container_name=container_name,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                pool_max_size=schedule.pool_max_size,
                pool_acquire_timeout_sec=schedule.pool_acquire_timeout_sec,
                stripe_timeout_sec=schedule.stripe_timeout_sec,
                run_id=run_id,
            )
            session = _launch_pr01_container(
                cmd=cmd,
                runtime_bin=runtime_bin,
                container_name=container_name,
                max_output_bytes=cfg.max_output_bytes,
            )
            ready_ok, timed_out, cancelled = control.wait_ready(
                deadline=deadline,
                proc=session.proc,
                cancel_event=cancel_event,
            )
            if not ready_ok:
                _finish_pr01_container(
                    session,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                    force_kill=timed_out or cancelled or session.proc.poll() is None,
                )
                image_missing = _is_missing_local_image_error(session.stderr_tail, exit_code=session.exit_code)
                err = (
                    _missing_image_message(image)
                    if image_missing
                    else (control.init_error or f"PR-01 guest container failed to start (exit {session.exit_code}).")
                )
                return _ScheduleOutcome(
                    schedule_name=schedule.name,
                    timed_out=timed_out,
                    cancelled=cancelled,
                    error=None if (timed_out or cancelled) else err,
                    stderr_tail=session.stderr_tail,
                    stderr_truncated=session.stderr_truncated,
                    cleanup_failed=session.cleanup_failed,
                    image_missing=image_missing,
                    exit_code=session.exit_code,
                    containers=(container_name,),
                )

            outcomes, elapsed_ms, reconcile_status, pool_stats, burst_timed_out = _drive_single_phase_burst(
                control=control,
                schedule=schedule,
                deadline=deadline,
            )
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=burst_timed_out,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )
            if burst_timed_out:
                return _ScheduleOutcome(
                    schedule_name=schedule.name,
                    implementation=control.implementation,
                    timed_out=True,
                    stderr_tail=session.stderr_tail,
                    stderr_truncated=session.stderr_truncated,
                    cleanup_failed=session.cleanup_failed,
                    exit_code=session.exit_code,
                    containers=(container_name,),
                )

        telemetry, db_audit_ok = _build_single_phase_telemetry(
            schedule=schedule,
            data_dir=data_dir,
            stripe=stripe,
            outcomes=outcomes,
            elapsed_ms=elapsed_ms,
            reconcile_status=reconcile_status,
            pool_stats=pool_stats,
        )
        fault_bypassed = _check_post_charge_fault_bypassed(
            target_order_ids=schedule.db_faults.fail_post_charge_commit_order_ids,
            stripe=stripe,
            injected_fault_orders=fault_rpc.injected_fault_orders,
        )
        sched_passed = (
            db_audit_ok
            and (not fault_bypassed)
            and (not control.protocol_error)
            and (not fault_rpc.protocol_error)
            and bool(pr01_grader.spec_complete_durable(telemetry))
        )
        return _ScheduleOutcome(
            schedule_name=schedule.name,
            implementation=control.implementation,
            telemetry=telemetry,
            passed=sched_passed,
            fault_injection_bypassed=fault_bypassed,
            stderr_tail=session.stderr_tail,
            stderr_truncated=session.stderr_truncated,
            cleanup_failed=session.cleanup_failed,
            exit_code=session.exit_code,
            containers=(container_name,),
        )
    except BaseException:
        if session is not None and session.proc.poll() is None:
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )
        raise
    finally:
        control.close()
        fault_rpc.close()
        stripe.close()


def _run_pr01_crash_restart_phase1(
    *,
    order_ids: tuple[str, ...],
    work_dir: Path,
    data_dir: Path,
    phase_root: Path,
    stripe: pr01_stripe.StripeMockServer,
    stripe_port: int,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> tuple[int, _ScheduleOutcome | None, str, str, bool, bool, bool]:
    """Run crash_restart Phase 1, forcibly kill container #1, and audit Phase 1 fault enforcement."""
    sock_dir1 = _mkdir_chmod(phase_root / "s1", 0o755)
    ctl_dir1 = phase_root / "c1"
    target_fault_orders = frozenset(order_ids)
    fault_rpc1 = _HostFaultRpcServer(
        stripe=stripe,
        db_faults=pr01_db.DbFaultConfig(),
        persistent_fail_order_ids=target_fault_orders,
    )
    control1 = _HostControlServer()
    cname1 = f"proofrig-iso-pr01-cr1-{secrets.token_hex(6)}"
    mappings1 = (
        (sock_dir1 / _STRIPE_SOCK_NAME, "127.0.0.1", stripe_port, "/v1/charges"),
        (sock_dir1 / _CONTROL_SOCK_NAME, "127.0.0.1", control1.port, None),
        (sock_dir1 / _FAULT_SOCK_NAME, "127.0.0.1", fault_rpc1.port, None),
    )

    session1: _GuestContainerSession | None = None
    http_5xx = 0
    try:
        with _managed_uds_relays(mappings=mappings1, ctl_dir=ctl_dir1, selinux_enforcing=selinux_enforcing):
            cmd1 = build_isolated_pr01_container_args(
                runtime_bin,
                container_name=cname1,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir1,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                pool_max_size=8,
                pool_acquire_timeout_sec=0.25,
                stripe_timeout_sec=pr01_grader.DEFAULT_STRIPE_TIMEOUT_SEC,
                run_id=run_id,
            )
            session1 = _launch_pr01_container(
                cmd=cmd1,
                runtime_bin=runtime_bin,
                container_name=cname1,
                max_output_bytes=cfg.max_output_bytes,
            )
            ready_ok, timed_out, cancelled = control1.wait_ready(
                deadline=deadline,
                proc=session1.proc,
                cancel_event=cancel_event,
            )
            if not ready_ok:
                _finish_pr01_container(
                    session1,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                    force_kill=True,
                )
                image_missing = _is_missing_local_image_error(session1.stderr_tail, exit_code=session1.exit_code)
                err = (
                    _missing_image_message(image)
                    if image_missing
                    else (
                        control1.init_error
                        or f"PR-01 crash_restart phase 1 failed to start (exit {session1.exit_code})."
                    )
                )
                return (
                    0,
                    _ScheduleOutcome(
                        schedule_name="crash_restart",
                        timed_out=timed_out,
                        cancelled=cancelled,
                        error=None if (timed_out or cancelled) else err,
                        stderr_tail=session1.stderr_tail,
                        stderr_truncated=session1.stderr_truncated,
                        cleanup_failed=session1.cleanup_failed,
                        image_missing=image_missing,
                        exit_code=session1.exit_code,
                        containers=(cname1,),
                    ),
                    cname1,
                    control1.implementation,
                    session1.stderr_truncated,
                    session1.cleanup_failed,
                    False,
                )

            for oid in order_ids:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    _finish_pr01_container(
                        session1,
                        runtime_name=runtime_name,
                        runtime_bin=runtime_bin,
                        cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                        force_kill=True,
                    )
                    return (
                        http_5xx,
                        _ScheduleOutcome(
                            schedule_name="crash_restart",
                            implementation=control1.implementation,
                            timed_out=True,
                            stderr_tail=session1.stderr_tail,
                            stderr_truncated=session1.stderr_truncated,
                            cleanup_failed=session1.cleanup_failed,
                            exit_code=session1.exit_code,
                            containers=(cname1,),
                        ),
                        cname1,
                        control1.implementation,
                        session1.stderr_truncated,
                        session1.cleanup_failed,
                        False,
                    )
                st, _ = control1.request_http(
                    "POST",
                    "/checkout",
                    body={"order_id": oid, "amount_cents": pr01_grader.ORDER_AMOUNT_CENTS},
                    timeout_sec=min(pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC, remaining),
                )
                if st >= 500:
                    http_5xx += 1

            # True process death: forcibly kill container #1 (`rm -f --time 0`) so zero RAM state survives.
            _finish_pr01_container(
                session1,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )

        phase1_orders = _audit_sqlite_orders(data_dir)
        phase1_bypassed = (
            control1.protocol_error
            or fault_rpc1.protocol_error
            or _check_post_charge_fault_bypassed(
                target_order_ids=target_fault_orders,
                stripe=stripe,
                injected_fault_orders=fault_rpc1.injected_fault_orders,
                pre_recovery_orders=phase1_orders,
                require_unpaid_before_recovery=True,
            )
        )
        return (
            http_5xx,
            None,
            cname1,
            control1.implementation,
            session1.stderr_truncated,
            session1.cleanup_failed,
            phase1_bypassed,
        )
    except BaseException:
        if session1 is not None and session1.proc.poll() is None:
            _finish_pr01_container(
                session1,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )
        raise
    finally:
        control1.close()
        fault_rpc1.close()


def _run_pr01_crash_restart_phase2(
    *,
    work_dir: Path,
    data_dir: Path,
    phase_root: Path,
    stripe: pr01_stripe.StripeMockServer,
    stripe_port: int,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
    cname1: str,
    impl_name: str,
    trunc1: bool,
    cleanup_failed1: bool,
) -> tuple[int, dict[str, int], _ScheduleOutcome | None, str, str, str, bool, bool, int, bool]:
    """Boot container #2 against the same /data directory with faults cleared and run /_reconcile."""
    sock_dir2 = _mkdir_chmod(phase_root / "s2", 0o755)
    ctl_dir2 = phase_root / "c2"
    fault_rpc2 = _HostFaultRpcServer(stripe=stripe, db_faults=pr01_db.DbFaultConfig())
    control2 = _HostControlServer()
    cname2 = f"proofrig-iso-pr01-cr2-{secrets.token_hex(6)}"
    mappings2 = (
        (sock_dir2 / _STRIPE_SOCK_NAME, "127.0.0.1", stripe_port, "/v1/charges"),
        (sock_dir2 / _CONTROL_SOCK_NAME, "127.0.0.1", control2.port, None),
        (sock_dir2 / _FAULT_SOCK_NAME, "127.0.0.1", fault_rpc2.port, None),
    )
    session2: _GuestContainerSession | None = None
    try:
        with _managed_uds_relays(mappings=mappings2, ctl_dir=ctl_dir2, selinux_enforcing=selinux_enforcing):
            cmd2 = build_isolated_pr01_container_args(
                runtime_bin,
                container_name=cname2,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir2,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                pool_max_size=8,
                pool_acquire_timeout_sec=0.25,
                stripe_timeout_sec=pr01_grader.DEFAULT_STRIPE_TIMEOUT_SEC,
                run_id=run_id,
            )
            session2 = _launch_pr01_container(
                cmd=cmd2,
                runtime_bin=runtime_bin,
                container_name=cname2,
                max_output_bytes=cfg.max_output_bytes,
            )
            ready_ok, timed_out, cancelled = control2.wait_ready(
                deadline=deadline,
                proc=session2.proc,
                cancel_event=cancel_event,
            )
            if not ready_ok:
                _finish_pr01_container(
                    session2,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                    force_kill=True,
                )
                err = control2.init_error or f"PR-01 crash_restart phase 2 failed to start (exit {session2.exit_code})."
                failure = _ScheduleOutcome(
                    schedule_name="crash_restart",
                    implementation=impl_name,
                    timed_out=timed_out,
                    cancelled=cancelled,
                    error=None if (timed_out or cancelled) else err,
                    stderr_tail=session2.stderr_tail,
                    stderr_truncated=trunc1 or session2.stderr_truncated,
                    cleanup_failed=cleanup_failed1 or session2.cleanup_failed,
                    exit_code=session2.exit_code,
                    containers=(cname1, cname2),
                )
                return (
                    0,
                    {},
                    failure,
                    cname2,
                    impl_name,
                    session2.stderr_tail,
                    trunc1,
                    cleanup_failed1,
                    session2.exit_code,
                    True,
                )

            time.sleep(0.06)
            reconcile_timeout = min(
                pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC,
                max(0.05, deadline - time.monotonic()),
            )
            reconcile_st, _ = control2.request_http("POST", "/_reconcile", body={}, timeout_sec=reconcile_timeout)
            pool_stats = control2.request_pool_stats(timeout_sec=min(2.0, max(0.1, deadline - time.monotonic())))
            shutdown_stats = control2.request_shutdown(timeout_sec=min(2.0, max(0.1, deadline - time.monotonic())))
            if shutdown_stats is not None:
                pool_stats = shutdown_stats
            _finish_pr01_container(
                session2,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=False,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )
            return (
                1 if reconcile_st >= 500 else 0,
                pool_stats,
                None,
                cname2,
                control2.implementation or impl_name,
                session2.stderr_tail,
                trunc1 or session2.stderr_truncated,
                cleanup_failed1 or session2.cleanup_failed,
                session2.exit_code,
                control2.protocol_error or fault_rpc2.protocol_error,
            )
    except BaseException:
        if session2 is not None and session2.proc.poll() is None:
            _finish_pr01_container(
                session2,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )
        raise
    finally:
        control2.close()
        fault_rpc2.close()


def _run_pr01_crash_restart_isolated(
    *,
    work_dir: Path,
    tmp_root: Path,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _ScheduleOutcome:
    order_ids = _PR01_CRASH_ORDER_IDS
    phase_root = _mkdir_chmod(tmp_root / "phase-crash", 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o777)

    stripe = pr01_stripe.StripeMockServer(schedule=pr01_stripe.StripeFaultSchedule())
    stripe_port = int(stripe.base_url.rsplit(":", 1)[1])
    t0 = time.perf_counter()

    try:
        http_5xx, phase1_failure, cname1, impl_name, trunc1, cleanup_failed1, phase1_bypassed = (
            _run_pr01_crash_restart_phase1(
                order_ids=order_ids,
                work_dir=work_dir,
                data_dir=data_dir,
                phase_root=phase_root,
                stripe=stripe,
                stripe_port=stripe_port,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                image=image,
                cfg=cfg,
                selinux_enforcing=selinux_enforcing,
                run_id=run_id,
                deadline=deadline,
                cancel_event=cancel_event,
            )
        )
        if phase1_failure is not None:
            return phase1_failure

        extra_5xx, pool_stats, phase2_failure, cname2, final_impl, stderr2, trunc2, cleanup2, exit2, phase2_proto = (
            _run_pr01_crash_restart_phase2(
                work_dir=work_dir,
                data_dir=data_dir,
                phase_root=phase_root,
                stripe=stripe,
                stripe_port=stripe_port,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                image=image,
                cfg=cfg,
                selinux_enforcing=selinux_enforcing,
                run_id=run_id,
                deadline=deadline,
                cancel_event=cancel_event,
                cname1=cname1,
                impl_name=impl_name,
                trunc1=trunc1,
                cleanup_failed1=cleanup_failed1,
            )
        )
        if phase2_failure is not None:
            return phase2_failure

        orders_rows = _audit_sqlite_orders(data_dir)
        db_audit_ok = orders_rows is not None
        ledger_payload = _stripe_ledger_payload(stripe)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        charge_cnt, dups, orph, verified = pr01_grader._compute_settlement_counts(
            order_ids,
            {"orders": orders_rows or []},
            ledger_payload,
        )
        telemetry = pr01_grader.ObservableTelemetry(
            schedule_name="crash_restart",
            is_crash_restart=True,
            total_orders=len(order_ids),
            p99_ms=None,
            elapsed_ms=elapsed_ms,
            pool_max_in_use=int(pool_stats["max_in_use"]),
            pool_timeouts=int(pool_stats["pool_timeouts"]),
            http_5xx=http_5xx + extra_5xx,
            stripe_charge_count=charge_cnt,
            duplicate_charges=dups,
            orphaned_paid_charges=orph,
            verified_paid_matches=verified,
        )
        crash_passed = (
            db_audit_ok
            and (not phase1_bypassed)
            and (not phase2_proto)
            and bool(pr01_grader.spec_complete_durable(telemetry))
        )
        return _ScheduleOutcome(
            schedule_name="crash_restart",
            implementation=final_impl,
            telemetry=telemetry,
            passed=crash_passed,
            fault_injection_bypassed=phase1_bypassed,
            stderr_tail=stderr2,
            stderr_truncated=trunc2,
            cleanup_failed=cleanup2,
            exit_code=exit2,
            containers=(cname1, cname2),
        )
    finally:
        stripe.close()


def _merge_stderr_tails(outcomes: Sequence[_ScheduleOutcome]) -> tuple[str, bool]:
    parts = [o.stderr_tail for o in outcomes if o.stderr_tail]
    combined = "\n".join(parts)
    truncated = any(o.stderr_truncated for o in outcomes)
    if len(combined) > STDERR_TAIL_CHARS:
        combined = combined[-STDERR_TAIL_CHARS:]
        truncated = True
    return combined, truncated


def _finalize_pr01_fix_result(
    *,
    outcomes: Sequence[_ScheduleOutcome],
    runtime_name: str,
    image: str,
    image_digest: str | None,
    submission_sha256: str,
    group_name: str,
    wall_ms: float,
    timeout_sec: float,
) -> SandboxGradeResult:
    stderr_tail, stderr_truncated = _merge_stderr_tails(outcomes)
    cleanup_failed = any(o.cleanup_failed for o in outcomes)
    last = outcomes[-1]

    if last.cancelled or last.timed_out or last.error is not None or last.image_missing:
        if last.cancelled:
            msg = "Sandbox execution cancelled due to server shutdown."
        elif last.timed_out:
            msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        else:
            msg = last.error or _missing_image_message(image)
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {group_name}."
        return SandboxGradeResult(
            scenario="pr01",
            submission_kind="fix",
            runtime=runtime_name,
            image=image,
            container_name=group_name,
            ok=False,
            passed=False,
            timed_out=last.timed_out,
            exit_code=last.exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            image_missing=last.image_missing,
        )

    schedule_reports: list[dict[str, Any]] = []
    all_passed = True
    any_fault_bypassed = False
    containers: list[str] = []
    impl_name = "checkout_app"
    for item in outcomes:
        assert item.telemetry is not None
        impl_name = item.implementation
        all_passed = all_passed and item.passed
        any_fault_bypassed = any_fault_bypassed or item.fault_injection_bypassed
        containers.extend(item.containers)
        schedule_reports.append(
            {
                "schedule": item.telemetry.schedule_name,
                "passed": item.passed,
                "fault_injection_bypassed": item.fault_injection_bypassed,
                "telemetry": asdict(item.telemetry),
            }
        )

    ok = not cleanup_failed
    passed = all_passed and ok
    report: dict[str, Any] = {
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": "pr01",
        "kind": "fix",
        "implementation": impl_name,
        "fault_injection_bypassed": any_fault_bypassed,
        "schedules": schedule_reports,
        "containers": containers,
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario="pr01",
        submission_kind="fix",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {group_name}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario="pr01",
        submission_kind="fix",
        runtime=runtime_name,
        image=image,
        container_name=group_name,
        ok=ok,
        passed=passed,
        timed_out=False,
        exit_code=0,
        wall_time_ms=wall_ms,
        report=report,
        error=err,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
    )


def grade_pr01_fix_isolated(
    *,
    submission_source: str,
    config: SandboxConfig | None = None,
) -> SandboxGradeResult:
    """Grade PR-01 Track A (`checkout.py`) strictly out-of-container across all 3 fault schedules."""
    cfg = config or SandboxConfig()
    _validate_sandbox_config(cfg)
    validated_source = _validate_submission_source(submission_source)
    raw_image = os.environ.get("PROOFRIG_SANDBOX_IMAGE", cfg.image) if cfg.allow_env_image_override else cfg.image
    image = _validate_image(raw_image)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")

    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    selinux = is_selinux_enforcing()
    group_name = f"proofrig-iso-pr01-{secrets.token_hex(6)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario="pr01",
        submission_kind="fix",
        runtime_name=runtime_name,
        image=image,
        container_name=group_name,
    )
    if early_err is not None:
        return early_err

    t0 = time.perf_counter()
    deadline = time.monotonic() + cfg.timeout_sec
    submission_sha256 = hashlib.sha256(validated_source.encode("utf-8")).hexdigest()

    # Keep socket paths short under /tmp so AF_UNIX sun_path stays well under 108 bytes.
    tmp_root = Path(tempfile.mkdtemp(prefix="pr-iso-", dir="/tmp"))
    tmp_root.chmod(0o755)
    try:
        work_dir = tmp_root / "w"
        stage_isolated_pr01_fix_bundle(work_dir, submission_source=validated_source)

        schedules = (pr01_grader.make_visible_schedule(), pr01_grader.make_withheld_schedule())
        outcomes: list[_ScheduleOutcome] = []
        for sched in schedules:
            outcome = _run_pr01_single_phase_isolated(
                schedule=sched,
                work_dir=work_dir,
                tmp_root=tmp_root,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                image=image,
                cfg=cfg,
                selinux_enforcing=selinux,
                run_id=run_id,
                deadline=deadline,
                cancel_event=cancel_event,
            )
            outcomes.append(outcome)
            if outcome.timed_out or outcome.cancelled or outcome.error is not None or outcome.image_missing:
                break
        else:
            outcomes.append(
                _run_pr01_crash_restart_isolated(
                    work_dir=work_dir,
                    tmp_root=tmp_root,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    image=image,
                    cfg=cfg,
                    selinux_enforcing=selinux,
                    run_id=run_id,
                    deadline=deadline,
                    cancel_event=cancel_event,
                )
            )
    finally:
        _safe_rmtree(tmp_root, runtime_name=runtime_name, runtime_bin=runtime_bin)

    return _finalize_pr01_fix_result(
        outcomes=outcomes,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        group_name=group_name,
        wall_ms=round((time.perf_counter() - t0) * 1000.0, 1),
        timeout_sec=cfg.timeout_sec,
    )


class Pr01OutOfContainerFixVerifier:
    """PR-01 Track A implementation of `OutOfContainerFixProtocol`."""

    scenario: ScenarioId = "pr01"
    protocol_spec: FixProtocolSpec = OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr01"]

    def grade_fix(
        self,
        submission_source: str,
        *,
        config: SandboxConfig | None = None,
    ) -> SandboxGradeResult:
        return grade_pr01_fix_isolated(submission_source=submission_source, config=config)


def grade_submission_isolated(
    *,
    scenario: ScenarioId,
    submission_kind: SubmissionKind,
    submission_source: str,
    config: SandboxConfig | None = None,
) -> SandboxGradeResult:
    """Top-level out-of-container grading dispatcher for Track B (`pr01`..`pr03`) and Track A (`pr01`)."""
    if scenario not in _SUPPORTED_SCENARIOS:
        raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
    if submission_kind == "spec":
        return grade_spec_isolated(
            scenario=scenario,
            submission_source=submission_source,
            config=config,
        )
    if submission_kind == "fix":
        if scenario == "pr01":
            return Pr01OutOfContainerFixVerifier().grade_fix(submission_source, config=config)
        spec = OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS[scenario]
        raise NotImplementedError(
            f"Out-of-container Track A grading for {scenario!r} is specified by {spec.protocol_version!r} "
            "but not yet implemented; refusing to fall back to in-container grading."
        )
    raise SandboxValidationError(f"Unknown submission_kind: {submission_kind!r}")


def _parse_relay_mapping(raw: str) -> tuple[Path, str, int, str | None]:
    if "=" not in raw:
        raise ValueError(f"Invalid --map specification (expected sock=host:port[:allow_path]): {raw!r}")
    sock_raw, target_raw = raw.split("=", 1)
    parts = target_raw.split(":", 2)
    if len(parts) < 2:
        raise ValueError(f"Invalid --map target (expected host:port[:allow_path]): {raw!r}")
    host = parts[0]
    port = int(parts[1])
    allow_path = parts[2] if len(parts) == 3 and parts[2] else None
    if not host or not (1 <= port <= 65535):
        raise ValueError(f"Invalid --map host/port: {raw!r}")
    if allow_path is not None and not allow_path.startswith("/"):
        raise ValueError(f"Invalid --map allow_path: {allow_path!r}")
    return Path(sock_raw), host, port, allow_path


def _serve_uds_relay_cli(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 -m engine.sandbox.isolated_verifier")
    parser.add_argument("--serve-uds-relay", action="store_true", required=True)
    parser.add_argument("--map", dest="mappings", action="append", required=True)
    parser.add_argument("--ready-file", type=Path, required=True)
    args = parser.parse_args(argv)

    parsed_mappings = [_parse_relay_mapping(item) for item in args.mappings]
    stop_event = threading.Event()

    def _handle_stop(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    relays: list[UdsToTcpRelay] = []
    try:
        for sock_path, host, port, allow_path in parsed_mappings:
            relays.append(UdsToTcpRelay(sock_path, host, port, http_allow_path=allow_path).start())
        args.ready_file.parent.mkdir(parents=True, exist_ok=True)
        tmp_ready = args.ready_file.with_suffix(".tmp")
        tmp_ready.write_text("ready\n", encoding="utf-8")
        tmp_ready.replace(args.ready_file)
        while not stop_event.is_set():
            stop_event.wait(timeout=0.5)
    finally:
        for relay in relays:
            relay.close()
    return 0


__all__ = [
    "ISOLATION_MODE_OUT_OF_CONTAINER",
    "OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS",
    "PROVENANCE_VERSION",
    "SPEC_ERROR_PREFIX",
    "SPEC_GUEST_PROTOCOL",
    "FixProtocolSpec",
    "GuestProtocolError",
    "OutOfContainerFixProtocol",
    "Pr01OutOfContainerFixVerifier",
    "SpecObservation",
    "UdsToTcpRelay",
    "build_isolated_pr01_container_args",
    "build_isolated_spec_container_args",
    "build_shuffled_spec_batch",
    "collect_spec_observations",
    "compute_verdict_sha256",
    "grade_pr01_fix_isolated",
    "grade_spec_isolated",
    "grade_submission_isolated",
    "parse_guest_spec_verdicts",
    "sanitize_telemetry_dict",
    "score_spec_verdicts",
    "stage_isolated_pr01_fix_bundle",
    "stage_isolated_spec_bundle",
    "verify_verdict_seal",
]


if __name__ == "__main__":
    raise SystemExit(_serve_uds_relay_cli())
