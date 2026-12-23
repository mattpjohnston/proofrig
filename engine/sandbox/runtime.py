"""OCI-neutral offline container runner (Podman / Docker) for ProofRig grading."""

from __future__ import annotations

import contextlib
import json
import math
import os
import re
import secrets
import shutil
import subprocess
import tempfile
import threading
import time
from collections.abc import Generator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

RuntimeKind = Literal["auto", "podman", "docker"]
SubmissionKind = Literal["spec", "fix"]
ScenarioId = Literal["pr01", "pr02", "pr03"]

DEFAULT_IMAGE = "docker.io/library/python:3.14-slim"
MAX_SUBMISSION_BYTES = 256 * 1024
MAX_OUTPUT_BYTES = 512 * 1024
DEFAULT_TIMEOUT_SEC = 45.0
DEFAULT_CLEANUP_TIMEOUT_SEC = 5.0
RUNTIME_PROBE_TIMEOUT_SEC = 10.0
STDERR_TAIL_CHARS = 2000

_IMAGE_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,255}$")
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
SANDBOX_RUN_LABEL_KEY = "proofrig.run"
_SCENARIO_PACKAGES: dict[ScenarioId, str] = {
    "pr01": "pr01_checkout",
    "pr02": "pr02_llm_batcher",
    "pr03": "pr03_checkpoint_fanout",
}


class SandboxError(RuntimeError):
    """Raised when container execution or runtime resolution fails."""


class SandboxValidationError(ValueError):
    """Raised when submission inputs fail fail-closed boundary validation."""


@dataclass(frozen=True)
class SandboxConfig:
    """Hardened OCI execution configuration shared by Podman and Docker."""

    runtime: RuntimeKind | None = None
    image: str = DEFAULT_IMAGE
    timeout_sec: float = DEFAULT_TIMEOUT_SEC
    cleanup_timeout_sec: float = DEFAULT_CLEANUP_TIMEOUT_SEC
    memory_limit: str = "512m"
    cpus: str = "2"
    pids_limit: int = 256
    tmpfs_size_mb: int = 128
    max_output_bytes: int = MAX_OUTPUT_BYTES


@dataclass(frozen=True)
class SandboxGradeResult:
    """Structured result returned by the offline sandboxed grader."""

    scenario: ScenarioId
    submission_kind: SubmissionKind
    runtime: str
    image: str
    container_name: str
    ok: bool
    passed: bool
    timed_out: bool
    exit_code: int
    wall_time_ms: float
    report: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    stderr_tail: str = ""
    stderr_truncated: bool = False


def _repo_engine_root() -> Path:
    return Path(__file__).resolve().parent.parent


def available_scenarios() -> tuple[ScenarioId, ...]:
    """Return scenarios whose engine packages are installed in this checkout."""
    engine_root = _repo_engine_root()
    return tuple(sid for sid, pkg in _SCENARIO_PACKAGES.items() if (engine_root / pkg).is_dir())


def is_selinux_enforcing() -> bool:
    """Return True only on Linux hosts where SELinux is actively enforcing."""
    enforce_path = Path("/sys/fs/selinux/enforce")
    try:
        return enforce_path.is_file() and enforce_path.read_text(encoding="utf-8").strip() == "1"
    except OSError:
        return False


def _runtime_is_ready(runtime_bin: str, *, timeout_sec: float = RUNTIME_PROBE_TIMEOUT_SEC) -> bool:
    """Bounded readiness check used only during automatic runtime discovery.

    Uses `ps -n 1 -q` rather than `info` so rootless Podman and Docker verify
    live runtime connectivity in ~25 ms without enumerating full host storage.
    """
    if timeout_sec <= 0.0:
        return False
    try:
        proc = subprocess.run(
            [runtime_bin, "ps", "-n", "1", "-q"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=timeout_sec,
            check=False,
        )
    except OSError, subprocess.SubprocessError:
        return False
    return proc.returncode == 0


def detect_runtime(
    choice: RuntimeKind | None = None,
    *,
    timeout_sec: float | None = None,
) -> tuple[str, str]:
    """Resolve an OCI CLI runtime binary (`podman` or `docker`).

    Precedence: explicit `choice` -> `PROOFRIG_CONTAINER_RUNTIME` env -> `"auto"`.
    """
    if timeout_sec is not None and (not math.isfinite(timeout_sec) or timeout_sec <= 0.0):
        raise SandboxValidationError("timeout_sec must be finite and positive.")
    raw = choice if choice is not None else os.environ.get("PROOFRIG_CONTAINER_RUNTIME", "auto").strip().lower()
    if raw not in {"auto", "podman", "docker"}:
        raise SandboxValidationError(f"Unsupported container runtime: {raw!r}")

    if raw != "auto":
        resolved = shutil.which(raw)
        if resolved is None:
            raise SandboxError(f"Requested container runtime {raw!r} was not found on PATH.")
        return raw, resolved

    deadline = None if timeout_sec is None else time.monotonic() + timeout_sec
    installed: list[tuple[str, str]] = []
    for name in ("podman", "docker"):
        resolved = shutil.which(name)
        if resolved is not None:
            installed.append((name, resolved))
            probe_timeout = (
                RUNTIME_PROBE_TIMEOUT_SEC
                if deadline is None
                else min(RUNTIME_PROBE_TIMEOUT_SEC, deadline - time.monotonic())
            )
            if _runtime_is_ready(resolved, timeout_sec=probe_timeout):
                return name, resolved

    if installed:
        names = ", ".join(name for name, _ in installed)
        raise SandboxError(f"Installed container runtime(s) ({names}) are not operational.")
    raise SandboxError("No supported container runtime found on PATH (checked: podman, docker).")


def _validate_image(image: str) -> str:
    cleaned = image.strip()
    if not cleaned or cleaned.startswith("-") or not _IMAGE_REF_RE.fullmatch(cleaned):
        raise SandboxValidationError(f"Invalid OCI image reference: {image!r}")
    return cleaned


def _validate_run_id(raw: str | None) -> str | None:
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    if not _RUN_ID_RE.fullmatch(cleaned):
        raise SandboxValidationError(f"Invalid sandbox run ID: {raw!r}")
    return cleaned


def _run_oci_bounded(
    cmd: list[str],
    *,
    deadline: float,
    capture_stdout: bool,
) -> subprocess.CompletedProcess[str] | None:
    remaining = deadline - time.monotonic()
    if remaining <= 0.0:
        return None
    try:
        return subprocess.run(
            cmd,
            stdout=subprocess.PIPE if capture_stdout else subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            timeout=remaining,
            check=False,
        )
    except OSError, subprocess.SubprocessError:
        return None


def _resolve_cleanup_bins(runtime_choice: RuntimeKind | None) -> list[str]:
    """Resolve OCI binaries to verify during cleanup without running unbounded readiness probes."""
    raw = (
        runtime_choice
        if runtime_choice is not None
        else os.environ.get("PROOFRIG_CONTAINER_RUNTIME", "auto").strip().lower()
    )
    if raw not in {"auto", "podman", "docker"}:
        raise SandboxValidationError(f"Unsupported container runtime: {raw!r}")
    if raw != "auto":
        resolved = shutil.which(raw)
        return [resolved] if resolved is not None else []
    bins: list[str] = []
    for name in ("podman", "docker"):
        resolved = shutil.which(name)
        if resolved is not None:
            bins.append(resolved)
    return bins


def _cleanup_labeled_in_runtime(runtime_bin: str, label_filter: str, *, deadline: float) -> bool:
    listed = _run_oci_bounded(
        [runtime_bin, "ps", "-a", "-q", "--filter", label_filter],
        deadline=deadline,
        capture_stdout=True,
    )
    if listed is None or listed.returncode != 0:
        return False
    ids = [line.strip() for line in listed.stdout.splitlines() if line.strip()]
    if not ids:
        return True
    removed = _run_oci_bounded([runtime_bin, "rm", "-f", *ids], deadline=deadline, capture_stdout=False)
    if removed is None:
        return False
    # Re-list unconditionally to confirm absence even on mixed batched-removal failures.
    relisted = _run_oci_bounded(
        [runtime_bin, "ps", "-a", "-q", "--filter", label_filter],
        deadline=deadline,
        capture_stdout=True,
    )
    if relisted is None or relisted.returncode != 0:
        return False
    return not any(line.strip() for line in relisted.stdout.splitlines())


def cleanup_labeled_containers(
    run_id: str,
    runtime_choice: RuntimeKind | None = None,
    *,
    timeout_sec: float = DEFAULT_CLEANUP_TIMEOUT_SEC,
) -> bool:
    """Force-remove any OCI containers carrying `proofrig.run=<run_id>` within a single total timeout.

    When `runtime_choice` is explicit, verifies only that runtime. Under `"auto"`, checks every
    installed runtime (`podman`, `docker`) so a broken primary runtime cannot be masked by an
    empty secondary runtime.
    """
    validated = _validate_run_id(run_id)
    if validated is None:
        raise SandboxValidationError("run_id must not be empty.")
    if not math.isfinite(timeout_sec) or timeout_sec <= 0.0:
        raise SandboxValidationError("timeout_sec must be finite and positive.")
    deadline = time.monotonic() + timeout_sec
    bins = _resolve_cleanup_bins(runtime_choice)
    if not bins:
        return False
    label_filter = f"label={SANDBOX_RUN_LABEL_KEY}={validated}"
    # Attempt every installed runtime within the shared deadline; never short-circuit on the first failure.
    results = [_cleanup_labeled_in_runtime(runtime_bin, label_filter, deadline=deadline) for runtime_bin in bins]
    return all(results)


def _validate_submission_source(source: str) -> str:
    if "\x00" in source:
        raise SandboxValidationError("Submission contains NUL bytes.")
    encoded = source.encode("utf-8")
    if not encoded.strip():
        raise SandboxValidationError("Submission source must not be empty.")
    if len(encoded) > MAX_SUBMISSION_BYTES:
        raise SandboxValidationError(f"Submission exceeds {MAX_SUBMISSION_BYTES} byte limit.")
    return source


def _copy_clean_python_tree(src: Path, dst: Path) -> None:
    """Copy a trusted Python package tree into a disposable staging dir without symlinks or bytecode."""
    if src.is_symlink() or not src.is_dir():
        raise SandboxValidationError(f"Source package directory is invalid: {src}")
    dst.mkdir(parents=True, exist_ok=True)
    dst.chmod(0o755)
    for item in sorted(src.iterdir()):
        if item.name in {"__pycache__", ".git", ".venv", ".mypy_cache", ".ruff_cache"}:
            continue
        if item.is_symlink():
            raise SandboxValidationError(f"Refusing to stage symlink: {item}")
        target = dst / item.name
        if item.is_dir():
            _copy_clean_python_tree(item, target)
        elif item.is_file() and item.suffix == ".py":
            shutil.copyfile(item, target)
            target.chmod(0o644)


def _stage_bundle(
    stage_root: Path,
    *,
    scenario: ScenarioId,
    submission_kind: SubmissionKind,
    submission_source: str,
) -> None:
    """Create a disposable read-only bundle with explicit umask-independent permissions."""
    engine_root = _repo_engine_root()
    pkg_name = _SCENARIO_PACKAGES[scenario]
    scenario_src = engine_root / pkg_name
    if not scenario_src.is_dir():
        raise SandboxValidationError(f"Scenario package {pkg_name!r} is not installed in this checkout.")

    stage_root.chmod(0o755)
    staged_engine = stage_root / "engine"
    staged_engine.mkdir()
    staged_engine.chmod(0o755)
    init_file = staged_engine / "__init__.py"
    init_file.write_text('"""Staged ProofRig sandbox engine."""\n', encoding="utf-8")
    init_file.chmod(0o644)

    _copy_clean_python_tree(engine_root / "sandbox", staged_engine / "sandbox")
    _copy_clean_python_tree(scenario_src, staged_engine / pkg_name)

    submission_dir = stage_root / "submission"
    submission_dir.mkdir()
    submission_dir.chmod(0o755)
    sub_file = submission_dir / ("spec.py" if submission_kind == "spec" else "fix.py")
    sub_file.write_text(submission_source, encoding="utf-8")
    sub_file.chmod(0o644)

    meta = {
        "scenario": scenario,
        "submission_kind": submission_kind,
        "submission_path": f"/work/submission/{sub_file.name}",
    }
    meta_file = stage_root / "request.json"
    meta_file.write_text(json.dumps(meta), encoding="utf-8")
    meta_file.chmod(0o644)


def _build_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    stage_dir: Path,
    image: str,
    config: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None = None,
) -> list[str]:
    mount_opts = "ro,Z" if selinux_enforcing else "ro"
    args = [
        runtime_bin,
        "run",
        "--rm",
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
            "/work/engine/sandbox/worker.py",
            "/work/request.json",
        ]
    )
    return args


def _read_bounded_head(stream: Any, max_bytes: int, sink: list[tuple[bytes, bool]]) -> None:
    """Drain stdout while retaining only the first `max_bytes` bytes."""
    kept = bytearray()
    truncated = False
    try:
        while True:
            chunk = stream.read(16384)
            if not chunk:
                break
            remaining = max_bytes - len(kept)
            if remaining > 0:
                kept.extend(chunk[:remaining])
            if len(chunk) > remaining:
                truncated = True
    finally:
        stream.close()
    sink.append((bytes(kept), truncated))


def _read_bounded_tail(stream: Any, max_bytes: int, sink: list[tuple[bytes, bool]]) -> None:
    """Drain stderr while retaining a rolling tail of the final `max_bytes` bytes."""
    kept = bytearray()
    truncated = False
    try:
        while True:
            chunk = stream.read(16384)
            if not chunk:
                break
            if len(chunk) > max_bytes:
                kept = bytearray(chunk[-max_bytes:])
                truncated = True
            elif len(kept) + len(chunk) > max_bytes:
                kept.extend(chunk)
                del kept[: len(kept) - max_bytes]
                truncated = True
            else:
                kept.extend(chunk)
    finally:
        stream.close()
    sink.append((bytes(kept), truncated))


def _force_remove_container(runtime_bin: str, container_name: str, timeout_sec: float) -> bool:
    """Force-remove a named container after a timeout or abnormal exit.

    Returns True when the container is confirmed removed or already absent.
    """
    try:
        proc = subprocess.run(
            [runtime_bin, "rm", "-f", container_name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except OSError, subprocess.SubprocessError:
        return False
    if proc.returncode == 0:
        return True
    err_lower = proc.stderr.lower()
    return "no such container" in err_lower or "no container with name" in err_lower


_CANCEL_EVENT_LOCAL = threading.local()


@contextlib.contextmanager
def sandbox_cancellation_scope(cancel_event: threading.Event | None) -> Generator[None]:
    """Bind an optional cooperative cancellation event to the current worker thread."""
    prev = getattr(_CANCEL_EVENT_LOCAL, "event", None)
    _CANCEL_EVENT_LOCAL.event = cancel_event
    try:
        yield
    finally:
        _CANCEL_EVENT_LOCAL.event = prev


def _active_cancel_event() -> threading.Event | None:
    ev = getattr(_CANCEL_EVENT_LOCAL, "event", None)
    return ev if isinstance(ev, threading.Event) else None


def _wait_container_proc(
    proc: subprocess.Popen[bytes],
    *,
    timeout_sec: float,
    cancel_event: threading.Event | None,
) -> tuple[int, bool, bool]:
    """Wait for a container subprocess while respecting an optional cooperative cancel event."""
    if cancel_event is None:
        try:
            return proc.wait(timeout=timeout_sec), False, False
        except subprocess.TimeoutExpired:
            return -1, True, False

    deadline = time.monotonic() + timeout_sec
    while True:
        if cancel_event.is_set():
            return -1, False, True
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return -1, True, False
        try:
            return proc.wait(timeout=min(0.1, remaining)), False, False
        except subprocess.TimeoutExpired:
            continue


def _execute_container(
    cmd: list[str],
    *,
    runtime_bin: str,
    container_name: str,
    timeout_sec: float,
    cleanup_timeout_sec: float,
    max_output_bytes: int,
    cancel_event: threading.Event | None = None,
) -> tuple[bool, bool, int, str, str, bool, bool]:
    """Run the container command with bounded stream readers and bounded teardown."""
    if cancel_event is not None and cancel_event.is_set():
        return False, True, -1, "", "", False, False

    stdout_sink: list[tuple[bytes, bool]] = []
    stderr_sink: list[tuple[bytes, bool]] = []
    timed_out = False
    cancelled = False
    removed = False
    cleanup_failed = False
    exit_code = -1

    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert proc.stdout is not None
    assert proc.stderr is not None

    t_out = threading.Thread(
        target=_read_bounded_head,
        args=(proc.stdout, max_output_bytes, stdout_sink),
        daemon=True,
    )
    t_err = threading.Thread(
        target=_read_bounded_tail,
        args=(proc.stderr, max_output_bytes, stderr_sink),
        daemon=True,
    )
    t_out.start()
    t_err.start()
    try:
        exit_code, timed_out, cancelled = _wait_container_proc(
            proc,
            timeout_sec=timeout_sec,
            cancel_event=cancel_event,
        )
        if timed_out or cancelled:
            _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
            proc.kill()
            try:
                exit_code = proc.wait(timeout=min(cleanup_timeout_sec, 3.0))
            except subprocess.TimeoutExpired:
                exit_code = -9
            # Re-confirm removal AFTER killing and reaping the CLI process so a
            # startup race cannot leave an orphaned container behind.
            removed = _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
            if not removed:
                cleanup_failed = True
    finally:
        if (timed_out or cancelled or exit_code != 0) and not removed and not cleanup_failed:
            removed = _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
            if not removed:
                cleanup_failed = True
        t_out.join(timeout=1.5)
        t_err.join(timeout=1.5)

    out_bytes, _ = stdout_sink[0] if stdout_sink else (b"", False)
    err_bytes, err_truncated = stderr_sink[0] if stderr_sink else (b"", False)
    raw_stdout = out_bytes.decode("utf-8", errors="replace").strip()
    raw_stderr = err_bytes.decode("utf-8", errors="replace").strip()
    if len(raw_stderr) > STDERR_TAIL_CHARS:
        raw_stderr = raw_stderr[-STDERR_TAIL_CHARS:]
        err_truncated = True
    return timed_out, cancelled, exit_code, raw_stdout, raw_stderr, err_truncated, cleanup_failed


def _parse_worker_verdict(
    *,
    scenario: ScenarioId,
    submission_kind: SubmissionKind,
    runtime_name: str,
    image: str,
    container_name: str,
    timed_out: bool,
    exit_code: int,
    wall_ms: float,
    raw_stdout: str,
    stderr_tail: str,
    stderr_truncated: bool,
    cleanup_failed: bool,
    timeout_sec: float,
) -> SandboxGradeResult:
    if timed_out:
        msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind=submission_kind,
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
        )

    if not raw_stdout:
        msg = f"Sandbox worker exited with code {exit_code} without JSON verdict."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind=submission_kind,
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
        )

    try:
        payload = json.loads(raw_stdout)
    except json.JSONDecodeError as exc:
        msg = f"Malformed JSON from sandbox worker: {exc.msg}"
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind=submission_kind,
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
        )

    if not isinstance(payload, dict) or not isinstance(payload.get("ok"), bool):
        msg = "Sandbox worker JSON missing required 'ok' boolean."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind=submission_kind,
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
        )

    worker_ok = bool(payload["ok"]) and exit_code == 0 and not cleanup_failed
    passed = bool(payload.get("passed", False)) and worker_ok
    error_val = payload.get("error")
    error_str = str(error_val) if error_val is not None else None
    if not worker_ok and error_str is None:
        error_str = f"Sandbox worker exited abnormally with code {exit_code}."
    if cleanup_failed:
        suffix = f"Failed to confirm removal of container {container_name}."
        error_str = f"{error_str} {suffix}".strip() if error_str else suffix
    report_val = payload.get("report")
    report = dict(report_val) if isinstance(report_val, dict) else {}

    return SandboxGradeResult(
        scenario=scenario,
        submission_kind=submission_kind,
        runtime=runtime_name,
        image=image,
        container_name=container_name,
        ok=worker_ok,
        passed=passed,
        timed_out=False,
        exit_code=exit_code,
        wall_time_ms=wall_ms,
        report=report,
        error=error_str,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
    )


def grade_submission_in_sandbox(
    *,
    scenario: ScenarioId,
    submission_kind: SubmissionKind,
    submission_source: str,
    config: SandboxConfig | None = None,
) -> SandboxGradeResult:
    """Execute an untrusted learner spec or fix inside an offline hardened OCI container."""
    cfg = config or SandboxConfig()
    if scenario not in _SCENARIO_PACKAGES:
        raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
    if submission_kind not in {"spec", "fix"}:
        raise SandboxValidationError(f"Unknown submission_kind: {submission_kind!r}")
    if (
        not math.isfinite(cfg.timeout_sec)
        or cfg.timeout_sec <= 0
        or not math.isfinite(cfg.cleanup_timeout_sec)
        or cfg.cleanup_timeout_sec <= 0
    ):
        raise SandboxValidationError("timeout_sec and cleanup_timeout_sec must be finite and positive.")

    validated_source = _validate_submission_source(submission_source)
    image = _validate_image(os.environ.get("PROOFRIG_SANDBOX_IMAGE", cfg.image))
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")
    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    container_name = f"proofrig-grade-{secrets.token_hex(8)}"

    t0 = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix="proofrig-stage-") as tmpdir:
        stage_dir = Path(tmpdir)
        _stage_bundle(
            stage_dir,
            scenario=scenario,
            submission_kind=submission_kind,
            submission_source=validated_source,
        )
        cmd = _build_container_args(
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
        timed_out, cancelled, exit_code, raw_stdout, stderr_tail, stderr_truncated, cleanup_failed = _execute_container(
            cmd,
            runtime_bin=runtime_bin,
            container_name=container_name,
            timeout_sec=cfg.timeout_sec,
            cleanup_timeout_sec=cfg.cleanup_timeout_sec,
            max_output_bytes=cfg.max_output_bytes,
            cancel_event=cancel_event,
        )

    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    if cancelled:
        msg = "Sandbox execution cancelled due to server shutdown."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind=submission_kind,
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
        )
    return _parse_worker_verdict(
        scenario=scenario,
        submission_kind=submission_kind,
        runtime_name=runtime_name,
        image=image,
        container_name=container_name,
        timed_out=timed_out,
        exit_code=exit_code,
        wall_ms=wall_ms,
        raw_stdout=raw_stdout,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        timeout_sec=cfg.timeout_sec,
    )
