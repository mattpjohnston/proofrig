"""Generic offline OCI test-suite runner and structured parsers for multilingual repos."""

from __future__ import annotations

import contextlib
import json
import math
import os
import posixpath
import re
import secrets
import shutil
import stat
import subprocess
import tempfile
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Protocol, cast

from engine.sandbox.runtime import (
    _OCI_LAUNCH_FAILURE_EXIT_CODES,
    CANDIDATE_CRASH_SIGNALS,
    DEFAULT_CLEANUP_TIMEOUT_SEC,
    DEFAULT_IMAGE,
    DEFAULT_TIMEOUT_SEC,
    EXIT_FAIL,
    EXIT_PASS,
    EXIT_UNDETERMINED,
    MAX_OUTPUT_BYTES,
    RUNNER_ABORT_SIGNAL_EXIT_CODES,
    STDERR_TAIL_CHARS,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxValidationError,
    _active_cancel_event,
    _build_base_container_args,
    _force_remove_container,
    _is_missing_local_image_error,
    _join_stream_readers,
    _missing_image_message,
    _teardown_container_and_proc,
    _validate_image,
    _validate_run_id,
    _wait_container_proc,
    detect_runtime,
    is_selinux_enforcing,
    oci_mount_tempdir,
    resolve_image_digest,
)

EcosystemKind = Literal["python", "rust", "go", "node", "posix"]
ParserKind = Literal["pytest", "unittest", "cargo", "go", "node", "tap"]
SuiteVerdict = Literal["PASS", "FAIL", "UNDETERMINED"]
RunnerFaultKind = Literal[
    "image_missing",
    "launch_failed",
    "transport_fault",
    "cleanup_failed",
    "container_oom",
    "runner_abort",
    "unparseable_output",
    "cancelled",
]
CanaryCrashMode = Literal["sigkill", "oom"]

SUITE_RECEIPT_SCHEMA_VERSION = "proofrig-suite-receipt/v1"
CANARY_RECEIPT_SCHEMA_VERSION = "proofrig-canary-crash-receipt/v1"

_VALID_ECOSYSTEMS: frozenset[str] = frozenset({"python", "rust", "go", "node", "posix"})
_VALID_PARSERS: frozenset[str] = frozenset({"pytest", "unittest", "cargo", "go", "node", "tap"})
_VALID_CANARY_MODES: frozenset[str] = frozenset({"sigkill", "oom"})
_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_MEMORY_LIMIT_RE = re.compile(r"^([1-9][0-9]*)([kKmMgG]?)$")
_MEMORY_UNIT_MULTIPLIERS: dict[str, int] = {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3}
_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
_SKIPPED_STAGE_NAMES: frozenset[str] = frozenset({"__pycache__", ".git", ".venv", ".mypy_cache", ".ruff_cache"})
_RESERVED_MOUNT_TARGETS: frozenset[str] = frozenset({"/", "/work", "/tmp", "/etc", "/proc", "/sys", "/dev"})
_MAX_TAP_LINE_BYTES = 65_536
_MIN_SIGNAL_EXIT_CODE = 129
_MAX_SIGNAL_EXIT_CODE = 192

# Never clobber host Podman/Docker session environment variables when running the OCI CLI.
_HOST_RUNTIME_ENV_KEYS: frozenset[str] = frozenset(
    {
        "HOME",
        "TMPDIR",
        "TEMP",
        "TMP",
        "PATH",
        "USER",
        "LOGNAME",
        "XDG_DATA_HOME",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "XDG_RUNTIME_DIR",
        "SHELL",
        "IFS",
        "ENV",
        "BASH_ENV",
        "CDPATH",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
        "all_proxy",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "GCONV_PATH",
        "LOCPATH",
        "HOSTALIASES",
        "RES_OPTIONS",
    }
)
_HOST_RUNTIME_ENV_PREFIXES: tuple[str, ...] = (
    "PODMAN_",
    "DOCKER_",
    "CONTAINER_",
    "CONTAINERS_",
    "LD_",
    "DYLD_",
    "PYTHON",
    "XDG_",
    "GO",
)
_INIT_EXEC_FAILURE_RE = re.compile(r"(?:^|\n)\s*ERROR\s*\(catatonit(?::\d+)?\):\s*failed to exec pid1:", re.IGNORECASE)


def _is_host_runtime_env_key(key: str) -> bool:
    return key in _HOST_RUNTIME_ENV_KEYS or key.startswith(_HOST_RUNTIME_ENV_PREFIXES)


@dataclass(frozen=True, slots=True)
class CacheMount:
    """Read-only dependency cache bind mount (`:ro,z` under enforcing SELinux)."""

    host_path: Path
    container_path: str

    def __post_init__(self) -> None:
        _validate_cache_container_path(self.container_path)


@dataclass(frozen=True, slots=True)
class MultilingualSuiteConfig:
    """Hardened offline OCI configuration for running a repository test suite."""

    ecosystem: EcosystemKind
    command: tuple[str, ...]
    image: str = DEFAULT_IMAGE
    runtime: RuntimeKind | None = None
    timeout_sec: float = DEFAULT_TIMEOUT_SEC
    cleanup_timeout_sec: float = DEFAULT_CLEANUP_TIMEOUT_SEC
    memory_limit: str = "512m"
    memory_swap: str | None = None
    cpus: str = "2"
    pids_limit: int = 256
    tmpfs_size_mb: int = 128
    max_output_bytes: int = MAX_OUTPUT_BYTES
    writable_workspace: bool = False
    workdir: str = "/work"
    env: Mapping[str, str] = field(default_factory=dict)
    cache_mounts: tuple[CacheMount, ...] = ()
    parser_hint: ParserKind | None = None
    allow_env_image_override: bool = False
    inspect_exit_state: bool = False


@dataclass(frozen=True, slots=True)
class ParsedTestSummary:
    """Structured test verdict counts parsed from a language test runner."""

    passed: int
    failed: int
    skipped: int
    total: int
    parser: ParserKind
    truncated: bool = False


@dataclass(frozen=True, slots=True)
class MultilingualSuiteResult:
    """Structured result from an offline OCI multilingual suite execution."""

    ecosystem: EcosystemKind
    runtime: str
    image: str
    oci_image_digest: str | None
    container_name: str
    ok: bool
    passed: bool
    exit_code: int
    timed_out: bool
    wall_time_ms: float
    stdout_tail: str
    stderr_tail: str
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    cleanup_failed: bool = False
    image_missing: bool = False
    summary: ParsedTestSummary | None = None
    error: str | None = None
    verdict: SuiteVerdict = "FAIL"
    cli_exit_code: int = EXIT_FAIL
    runner_fault_kind: RunnerFaultKind | None = None
    oom_killed: bool = False
    container_error: str = ""
    candidate_signal: str | None = None


@dataclass(frozen=True, slots=True)
class CanaryCrashCheckResult:
    """Result from running a deliberate runner-abort canary against a local OCI image."""

    mode: CanaryCrashMode
    expected_fault_kind: RunnerFaultKind
    expected_cli_exit_code: int
    canary_verified: bool
    suite_result: MultilingualSuiteResult
    error: str | None = None


def _strip_ansi(text: str) -> str:
    return _ANSI_ESCAPE_RE.sub("", text)


def _validate_cache_container_path(container_path: str) -> str:
    if not container_path or "\x00" in container_path or ":" in container_path:
        raise SandboxValidationError(f"Invalid cache container_path: {container_path!r}")
    if any(ch.isspace() for ch in container_path):
        raise SandboxValidationError(f"Whitespace is not allowed in cache container_path: {container_path!r}")
    if not container_path.startswith("/"):
        raise SandboxValidationError(f"Cache container_path must be absolute: {container_path!r}")
    raw_parts = container_path.split("/")
    if ".." in raw_parts:
        raise SandboxValidationError(f"Path traversal is not allowed in cache container_path: {container_path!r}")
    normalized = posixpath.normpath(container_path)
    if normalized in _RESERVED_MOUNT_TARGETS or normalized.startswith("/work/"):
        raise SandboxValidationError(f"Cache container_path collides with reserved path: {container_path!r}")
    return normalized


def _validate_workdir(workdir: str) -> str:
    if not workdir or "\x00" in workdir or any(ch.isspace() for ch in workdir):
        raise SandboxValidationError(f"Invalid container workdir: {workdir!r}")
    if not workdir.startswith("/work") or ".." in workdir.split("/"):
        raise SandboxValidationError(f"Container workdir must stay inside /work: {workdir!r}")
    normalized = posixpath.normpath(workdir)
    if normalized != "/work" and not normalized.startswith("/work/"):
        raise SandboxValidationError(f"Container workdir must stay inside /work: {workdir!r}")
    return normalized


def _validate_env_map(env: Mapping[str, str]) -> dict[str, str]:
    validated: dict[str, str] = {}
    for key, value in env.items():
        if not isinstance(key, str) or not _ENV_KEY_RE.fullmatch(key):
            raise SandboxValidationError(f"Invalid container environment variable name: {key!r}")
        if not isinstance(value, str) or "\x00" in value:
            raise SandboxValidationError(f"Invalid container environment value for {key!r}.")
        validated[key] = value
    return validated


def _parse_memory_limit_bytes(raw: str, *, field_name: str) -> int:
    match = _MEMORY_LIMIT_RE.fullmatch(raw)
    if match is None:
        raise SandboxValidationError(f"Invalid {field_name}: {raw!r}")
    return int(match.group(1)) * _MEMORY_UNIT_MULTIPLIERS[match.group(2).lower()]


def _validate_memory_swap_limit(memory_limit: str, memory_swap: str | None) -> None:
    mem_bytes = _parse_memory_limit_bytes(memory_limit, field_name="memory_limit")
    if memory_swap is not None:
        swap_bytes = _parse_memory_limit_bytes(memory_swap, field_name="memory_swap")
        if swap_bytes < mem_bytes:
            raise SandboxValidationError(
                f"memory_swap ({memory_swap!r}) must be greater than or equal to memory_limit ({memory_limit!r})."
            )


def _apply_memory_swap_flag(prefix: list[str], config: MultilingualSuiteConfig) -> None:
    if config.memory_swap is None:
        return
    _validate_memory_swap_limit(config.memory_limit, config.memory_swap)
    for idx, token in enumerate(prefix):
        if token == "--memory" and idx + 1 < len(prefix):
            prefix[idx + 2 : idx + 2] = ["--memory-swap", config.memory_swap]
            return


def _validate_resource_limits(config: MultilingualSuiteConfig) -> None:
    if (
        not math.isfinite(config.timeout_sec)
        or config.timeout_sec <= 0.0
        or not math.isfinite(config.cleanup_timeout_sec)
        or config.cleanup_timeout_sec <= 0.0
    ):
        raise SandboxValidationError("timeout_sec and cleanup_timeout_sec must be finite and positive.")
    _validate_memory_swap_limit(config.memory_limit, config.memory_swap)
    try:
        cpus_val = float(config.cpus)
    except ValueError as exc:
        raise SandboxValidationError(f"Invalid cpus value: {config.cpus!r}") from exc
    if not math.isfinite(cpus_val) or cpus_val <= 0.0:
        raise SandboxValidationError(f"Invalid cpus value: {config.cpus!r}")
    if config.pids_limit < 1 or config.tmpfs_size_mb < 1 or config.max_output_bytes < 1024:
        raise SandboxValidationError("pids_limit, tmpfs_size_mb, and max_output_bytes must be positive.")


def _validate_cache_mounts(cache_mounts: tuple[CacheMount, ...]) -> None:
    seen_targets: set[str] = set()
    for mount in cache_mounts:
        target = _validate_cache_container_path(mount.container_path)
        if target in seen_targets:
            raise SandboxValidationError(f"Duplicate cache mount target: {target!r}")
        seen_targets.add(target)
        if mount.host_path.is_symlink() or not mount.host_path.is_dir():
            raise SandboxValidationError(f"Cache mount host_path must be an existing directory: {mount.host_path}")


def _validate_config(config: MultilingualSuiteConfig) -> tuple[str, str, dict[str, str]]:
    if config.ecosystem not in _VALID_ECOSYSTEMS:
        raise SandboxValidationError(f"Unsupported ecosystem: {config.ecosystem!r}")
    if config.parser_hint is not None and config.parser_hint not in _VALID_PARSERS:
        raise SandboxValidationError(f"Unsupported parser_hint: {config.parser_hint!r}")
    if not config.command:
        raise SandboxValidationError("Suite command must not be empty.")
    for arg in config.command:
        if not isinstance(arg, str) or not arg or "\x00" in arg:
            raise SandboxValidationError(f"Invalid command argument: {arg!r}")
    _validate_resource_limits(config)

    raw_image = (
        os.environ.get("PROOFRIG_SANDBOX_IMAGE", config.image) if config.allow_env_image_override else config.image
    )
    image = _validate_image(raw_image)
    workdir = _validate_workdir(config.workdir)
    validated_env = _validate_env_map(config.env)
    _validate_cache_mounts(config.cache_mounts)
    return image, workdir, validated_env


def _copy_workspace_tree(src: Path, dst: Path, *, writable: bool) -> None:
    """Copy caller's workspace into an isolated staging directory without mutating the source."""
    if src.is_symlink() or not src.is_dir():
        raise SandboxValidationError(f"Workspace directory is invalid or a symlink: {src}")
    dir_mode = 0o777 if writable else 0o755
    dst.mkdir(parents=True, exist_ok=True)
    dst.chmod(dir_mode)
    for item in sorted(src.iterdir()):
        if item.name in _SKIPPED_STAGE_NAMES:
            continue
        if item.is_symlink():
            raise SandboxValidationError(f"Refusing to stage symlink in workspace: {item}")
        target = dst / item.name
        if item.is_dir():
            _copy_workspace_tree(item, target, writable=writable)
        elif item.is_file():
            shutil.copyfile(item, target)
            is_exec = bool(item.stat().st_mode & stat.S_IXUSR)
            if writable:
                target.chmod(0o777 if is_exec else 0o666)
            else:
                target.chmod(0o755 if is_exec else 0o644)


def build_runtime_process_env(container_env: Mapping[str, str]) -> dict[str, str]:
    """Build host OCI CLI env while preserving host Podman/Docker HOME, TMPDIR, and XDG_*."""
    runtime_env = dict(os.environ)
    for key, val in container_env.items():
        if not _is_host_runtime_env_key(key):
            runtime_env[key] = val
    return runtime_env


def build_multilingual_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    stage_dir: Path,
    image: str,
    config: MultilingualSuiteConfig,
    selinux_enforcing: bool,
    run_id: str | None = None,
    workdir: str | None = None,
    validated_env: Mapping[str, str] | None = None,
) -> list[str]:
    """Build hardened OCI `run` arguments by extending `runtime._build_base_container_args`."""
    resolved_workdir = _validate_workdir(workdir if workdir is not None else config.workdir)
    env_map = _validate_env_map(config.env) if validated_env is None else dict(validated_env)
    base_cfg = SandboxConfig(
        runtime=config.runtime,
        image=image,
        timeout_sec=config.timeout_sec,
        cleanup_timeout_sec=config.cleanup_timeout_sec,
        memory_limit=config.memory_limit,
        cpus=config.cpus,
        pids_limit=config.pids_limit,
        tmpfs_size_mb=config.tmpfs_size_mb,
        max_output_bytes=config.max_output_bytes,
        allow_env_image_override=False,
    )
    base_args = _build_base_container_args(
        runtime_bin,
        container_name=container_name,
        stage_dir=stage_dir,
        image=image,
        config=base_cfg,
        selinux_enforcing=selinux_enforcing,
        run_id=run_id,
    )
    if not base_args or base_args[-1] != image:
        raise SandboxError("Unexpected container argument layout from _build_base_container_args.")

    prefix = list(base_args[:-1])
    # Drop --rm only when callers opt in to inspecting .State.OOMKilled/.State.Error before removal.
    if config.inspect_exit_state and "--rm" in prefix:
        prefix.remove("--rm")
    _apply_memory_swap_flag(prefix, config)
    ro_opts = "ro,Z" if selinux_enforcing else "ro"
    rw_opts = "rw,Z" if selinux_enforcing else "rw"
    # Shared dependency caches must use `:ro,z` under SELinux Enforcing so concurrent containers can read them.
    cache_ro_opts = "ro,z" if selinux_enforcing else "ro"

    if config.writable_workspace:
        ro_spec = f"{stage_dir}:/work:{ro_opts}"
        rw_spec = f"{stage_dir}:/work:{rw_opts}"
        for idx, token in enumerate(prefix):
            if token == ro_spec:
                prefix[idx] = rw_spec
                break

    if resolved_workdir != "/work":
        for idx, token in enumerate(prefix):
            if token == "-w" and idx + 1 < len(prefix) and prefix[idx + 1] == "/work":
                prefix[idx + 1] = resolved_workdir
                break

    for mount in config.cache_mounts:
        target = _validate_cache_container_path(mount.container_path)
        prefix.extend(["-v", f"{mount.host_path.resolve()}:{target}:{cache_ro_opts}"])

    for key, val in sorted(env_map.items()):
        if _is_host_runtime_env_key(key):
            prefix.extend(["-e", f"{key}={val}"])
        else:
            prefix.extend(["-e", key])

    return [*prefix, image, *config.command]


@dataclass(frozen=True, slots=True)
class _StreamCapture:
    raw_bytes: bytes
    truncated: bool
    tap_summary: ParsedTestSummary | None = None


@dataclass(frozen=True, slots=True)
class _ContainerRunCapture:
    timed_out: bool
    cancelled: bool
    exit_code: int
    raw_stdout: str
    out_truncated: bool
    stdout_tap_summary: ParsedTestSummary | None
    raw_stderr: str
    err_truncated: bool
    stderr_tap_summary: ParsedTestSummary | None
    cleanup_failed: bool
    oom_killed: bool = False
    container_error: str = ""
    inspect_failed: bool = False


class _StreamingTapCounter:
    """Incrementally count TAP markers across an arbitrarily large byte stream in bounded memory."""

    def __init__(self) -> None:
        self._buf = bytearray()
        self._line_overflowed = False
        self._any_line_overflowed = False
        self._pending_cr = False
        self._planned: int | None = None
        self._passed = 0
        self._failed = 0
        self._skipped = 0
        self._saw_tap_marker = False
        self._bailed_out = False

    def feed(self, chunk: bytes) -> None:
        if not chunk:
            return
        start = 0
        if self._pending_cr:
            self._pending_cr = False
            if chunk[0] == 10:
                start = 1
        length = len(chunk)
        while start < length:
            nl = chunk.find(b"\n", start)
            cr = chunk.find(b"\r", start)
            if nl == -1 and cr == -1:
                self._append_fragment(chunk[start:])
                return
            if cr == -1 or (nl != -1 and nl < cr):
                self._append_fragment(chunk[start:nl])
                self._consume_line()
                start = nl + 1
            else:
                self._append_fragment(chunk[start:cr])
                self._consume_line()
                if cr + 1 < length:
                    start = cr + 2 if chunk[cr + 1] == 10 else cr + 1
                else:
                    self._pending_cr = True
                    return

    def _append_fragment(self, fragment: bytes) -> None:
        if not fragment:
            return
        remaining = _MAX_TAP_LINE_BYTES - len(self._buf)
        if remaining > 0:
            self._buf.extend(fragment[:remaining])
        if len(fragment) > remaining:
            self._line_overflowed = True
            self._any_line_overflowed = True

    def _consume_line(self) -> None:
        if not self._buf and not self._line_overflowed:
            return
        line = _strip_ansi(bytes(self._buf).decode("utf-8", errors="replace")).rstrip()
        overflowed = self._line_overflowed
        self._buf.clear()
        self._line_overflowed = False

        if overflowed:
            if _TAP_BAIL_RE.match(line):
                self._saw_tap_marker = True
                self._bailed_out = True
                return
            overflow_match = _TAP_OVERFLOW_POINT_RE.match(line)
            if overflow_match:
                self._saw_tap_marker = True
                if overflow_match.group(1) == "not ok":
                    self._failed += 1
                else:
                    self._passed += 1
            return

        if _TAP_VERSION_RE.match(line):
            self._saw_tap_marker = True
            return
        plan_match = _TAP_PLAN_RE.match(line)
        if plan_match:
            self._saw_tap_marker = True
            self._planned = int(plan_match.group(1))
            return
        if _TAP_BAIL_RE.match(line):
            self._saw_tap_marker = True
            self._bailed_out = True
            return
        point_match = _TAP_POINT_RE.match(line)
        if point_match:
            self._saw_tap_marker = True
            dp, df, ds = _classify_tap_point(point_match.group(1), point_match.group(2))
            self._passed += dp
            self._failed += df
            self._skipped += ds

    def finish(self, *, stream_truncated: bool) -> ParsedTestSummary | None:
        self._consume_line()
        if not self._saw_tap_marker:
            return None
        observed = self._passed + self._failed + self._skipped
        failed = self._failed
        if self._planned is not None and self._planned > observed:
            failed += self._planned - observed
        if self._bailed_out and failed == 0:
            failed += 1
        total = self._passed + failed + self._skipped
        return ParsedTestSummary(
            passed=self._passed,
            failed=failed,
            skipped=self._skipped,
            total=total,
            parser="tap",
            truncated=(stream_truncated or self._any_line_overflowed),
        )


class _ByteStream(Protocol):
    def read(self, size: int = -1, /) -> bytes: ...
    def close(self) -> None: ...


def _read_bounded_tail_and_tap(
    stream: _ByteStream,
    max_bytes: int,
    sink: list[_StreamCapture],
    errors: list[Exception] | None = None,
) -> None:
    """Drain a byte stream, retaining the final `max_bytes` while counting TAP lines live."""
    kept = bytearray()
    truncated = False
    tap_counter = _StreamingTapCounter()
    try:
        while True:
            chunk = stream.read(16384)
            if not chunk:
                break
            tap_counter.feed(chunk)
            if len(chunk) > max_bytes:
                kept = bytearray(chunk[-max_bytes:])
                truncated = True
                continue
            kept.extend(chunk)
            if len(kept) > max_bytes:
                del kept[: len(kept) - max_bytes]
                truncated = True
    except Exception as exc:
        if errors is None:
            raise
        errors.append(exc)
    finally:
        with contextlib.suppress(OSError):
            stream.close()
    sink.append(
        _StreamCapture(
            raw_bytes=bytes(kept),
            truncated=truncated,
            tap_summary=tap_counter.finish(stream_truncated=truncated),
        )
    )


def _decode_stream_sink(sink: list[_StreamCapture]) -> tuple[str, bool, ParsedTestSummary | None]:
    if not sink:
        return "", False, None
    capture = sink[0]
    raw_bytes = capture.raw_bytes
    if capture.truncated and b"\n" in raw_bytes:
        # Drop the potentially mid-line/mid-codepoint leading fragment after head truncation.
        raw_bytes = raw_bytes.split(b"\n", 1)[1]
    return raw_bytes.decode("utf-8", errors="replace"), capture.truncated, capture.tap_summary


def _inspect_container_state(
    runtime_bin: str,
    container_name: str,
    *,
    timeout_sec: float,
) -> tuple[bool, str, bool]:
    """Read `.State.OOMKilled` and `.State.Error` before removing a stopped container."""
    try:
        proc = subprocess.run(
            [runtime_bin, "inspect", "--format", "{{json .State}}", container_name],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=min(timeout_sec, 10.0),
            check=False,
        )
    except OSError, subprocess.SubprocessError:
        return False, "", False
    if proc.returncode != 0:
        return False, "", False
    try:
        state = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return False, "", False
    if not isinstance(state, dict):
        return False, "", False
    oom_killed = bool(state.get("OOMKilled", False))
    container_error = str(state.get("Error") or "").strip()
    return oom_killed, container_error, True


def _execute_multilingual_container(
    cmd: list[str],
    *,
    runtime_bin: str,
    container_name: str,
    timeout_sec: float,
    cleanup_timeout_sec: float,
    max_output_bytes: int,
    cancel_event: threading.Event | None,
    env: Mapping[str, str],
    inspect_exit_state: bool = False,
) -> _ContainerRunCapture:
    """Run container with bounded rolling-tail capture and live TAP counting on stdout and stderr."""
    if cancel_event is not None and cancel_event.is_set():
        return _ContainerRunCapture(False, True, -1, "", False, None, "", False, None, False)

    stdout_sink: list[_StreamCapture] = []
    stderr_sink: list[_StreamCapture] = []
    reader_errors: list[Exception] = []
    timed_out, cancelled, removed, cleanup_failed, exit_code = False, False, False, False, -1
    inspected = (False, "", True)

    try:
        proc = subprocess.Popen(
            cmd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise SandboxError(f"Failed to launch container runtime {runtime_bin!r} for {container_name}: {exc}") from exc

    started_threads: list[threading.Thread] = []
    try:
        if proc.stdout is None or proc.stderr is None:
            raise SandboxError(f"Container runtime pipes unavailable for {container_name}.")
        for stream, sink in ((proc.stdout, stdout_sink), (proc.stderr, stderr_sink)):
            thread = threading.Thread(
                target=_read_bounded_tail_and_tap,
                args=(stream, max_output_bytes, sink, reader_errors),
                daemon=True,
            )
            thread.start()
            started_threads.append(thread)

        exit_code, timed_out, cancelled = _wait_container_proc(
            proc,
            timeout_sec=timeout_sec,
            cancel_event=cancel_event,
        )
        if timed_out or cancelled:
            exit_code, removed = _teardown_container_and_proc(
                proc,
                runtime_bin=runtime_bin,
                container_name=container_name,
                cleanup_timeout_sec=cleanup_timeout_sec,
            )
            cleanup_failed = not removed
        _join_stream_readers(started_threads, reader_errors, container_name=container_name)
        if inspect_exit_state and not timed_out and not cancelled:
            inspected = _inspect_container_state(runtime_bin, container_name, timeout_sec=cleanup_timeout_sec)
    except Exception as exc:
        _, removed = _teardown_container_and_proc(
            proc,
            runtime_bin=runtime_bin,
            container_name=container_name,
            cleanup_timeout_sec=cleanup_timeout_sec,
        )
        cleanup_failed = not removed
        msg = f"Container execution failed for {container_name}: {exc}"
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        raise SandboxError(msg) from exc
    except BaseException:
        _, removed = _teardown_container_and_proc(
            proc,
            runtime_bin=runtime_bin,
            container_name=container_name,
            cleanup_timeout_sec=cleanup_timeout_sec,
        )
        cleanup_failed = not removed
        raise
    finally:
        # Remove unconditionally when --rm was omitted for post-exit state inspection.
        if (inspect_exit_state or timed_out or cancelled or exit_code != 0) and not removed and not cleanup_failed:
            removed = _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
            cleanup_failed = not removed
        for thread in started_threads:
            thread.join(timeout=1.5)

    raw_stdout, out_truncated, stdout_tap_summary = _decode_stream_sink(stdout_sink)
    raw_stderr, err_truncated, stderr_tap_summary = _decode_stream_sink(stderr_sink)
    return _ContainerRunCapture(
        timed_out=timed_out,
        cancelled=cancelled,
        exit_code=exit_code,
        raw_stdout=raw_stdout,
        out_truncated=out_truncated,
        stdout_tap_summary=stdout_tap_summary,
        raw_stderr=raw_stderr,
        err_truncated=err_truncated,
        stderr_tap_summary=stderr_tap_summary,
        cleanup_failed=cleanup_failed,
        oom_killed=inspected[0],
        container_error=inspected[1],
        inspect_failed=not inspected[2],
    )


def _try_host_rmtree(target: Path) -> bool:
    if not target.exists():
        return True
    try:
        shutil.rmtree(target)
    except OSError:
        return False
    return not target.exists()


def _cleanup_stage_dir(
    outer_dir: Path,
    stage_dir: Path,
    *,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    selinux_enforcing: bool,
    timeout_sec: float,
) -> bool:
    """Remove isolated staging directory, handling subuid-owned files created by UID 65534."""
    if _try_host_rmtree(outer_dir):
        return True

    if stage_dir.exists() and runtime_name == "podman":
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            subprocess.run(
                [runtime_bin, "unshare", "rm", "-rf", str(stage_dir)],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=timeout_sec,
                check=False,
            )
        if _try_host_rmtree(outer_dir):
            return True

    if stage_dir.exists():
        mount_opts = "rw,Z" if selinux_enforcing else "rw"
        cleanup_cmd = [
            runtime_bin,
            "run",
            "--rm",
            "--network",
            "none",
            "--pull=never",
            "--user",
            "0:0",
            "-v",
            f"{stage_dir}:/cleanup:{mount_opts}",
            image,
            "sh",
            "-c",
            "rm -rf /cleanup/* /cleanup/.[!.]* /cleanup/..?*",
        ]
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            subprocess.run(
                cleanup_cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=timeout_sec,
                check=False,
            )

    return _try_host_rmtree(outer_dir)


# ---------------------------------------------------------------------------
# Structured per-ecosystem test parsers
# ---------------------------------------------------------------------------

_PYTEST_SUMMARY_LINE_RE = re.compile(
    r"^\s*=*\s*(?P<body>.+?)\s+in\s+[0-9]+(?:\.[0-9]+)?s(?:\s+\([^)]+\))?\s*=*\s*$",
    re.MULTILINE,
)
_PYTEST_COUNT_TOKEN_RE = re.compile(
    r"(?P<count>\d+)\s+(?P<kind>passed|failed|errors?|skipped|xfailed|xpassed|deselected|warnings?)\b"
)
_PYTEST_VERDICT_KINDS: frozenset[str] = frozenset(
    {"passed", "failed", "error", "errors", "skipped", "xfailed", "xpassed"}
)


def parse_pytest_output(stdout: str, stderr: str = "") -> ParsedTestSummary | None:
    """Parse pytest's final summary line into a `ParsedTestSummary`."""
    combined = _strip_ansi(f"{stdout}\n{stderr}")
    matched_summary: ParsedTestSummary | None = None
    for match in _PYTEST_SUMMARY_LINE_RE.finditer(combined):
        body = match.group("body").strip()
        if body.lower() == "no tests ran":
            matched_summary = ParsedTestSummary(passed=0, failed=0, skipped=0, total=0, parser="pytest")
            continue
        tokens = list(_PYTEST_COUNT_TOKEN_RE.finditer(body))
        if not tokens:
            continue
        kinds = {tok.group("kind") for tok in tokens}
        if not (kinds & _PYTEST_VERDICT_KINDS):
            continue
        passed = 0
        failed = 0
        skipped = 0
        for tok in tokens:
            count = int(tok.group("count"))
            kind = tok.group("kind")
            if kind in {"passed", "xpassed"}:
                passed += count
            elif kind in {"failed", "error", "errors"}:
                failed += count
            elif kind in {"skipped", "xfailed"}:
                skipped += count
        matched_summary = ParsedTestSummary(
            passed=passed,
            failed=failed,
            skipped=skipped,
            total=passed + failed + skipped,
            parser="pytest",
        )
    return matched_summary


_UNITTEST_BLOCK_RE = re.compile(
    r"^Ran\s+(?P<ran>\d+)\s+tests?\s+in\s+[0-9]+(?:\.[0-9]+)?s\s*$\n+"
    r"(?P<status>OK|FAILED|NO TESTS RAN)(?:\s*\((?P<details>[^)]*)\))?\s*$",
    re.MULTILINE,
)
_UNITTEST_DETAIL_RE = re.compile(
    r"(?P<key>failures|errors|skipped|expected failures|unexpected successes)=(?P<val>\d+)"
)


def parse_unittest_output(stdout: str, stderr: str = "") -> ParsedTestSummary | None:
    """Parse Python `unittest` summary output (typically emitted on stderr)."""
    combined = _strip_ansi(f"{stdout}\n{stderr}")
    matches = list(_UNITTEST_BLOCK_RE.finditer(combined))
    if not matches:
        return None
    last = matches[-1]
    ran = int(last.group("ran"))
    status = last.group("status")
    details = last.group("details") or ""
    counts: dict[str, int] = {}
    for tok in _UNITTEST_DETAIL_RE.finditer(details):
        counts[tok.group("key")] = int(tok.group("val"))

    failed = counts.get("failures", 0) + counts.get("errors", 0) + counts.get("unexpected successes", 0)
    skipped = counts.get("skipped", 0) + counts.get("expected failures", 0)
    if status == "FAILED" and failed == 0:
        failed = max(1, ran - skipped)
    passed = max(0, ran - failed - skipped)
    total = passed + failed + skipped
    return ParsedTestSummary(passed=passed, failed=failed, skipped=skipped, total=total, parser="unittest")


_CARGO_RESULT_RE = re.compile(
    r"^test result:\s+(?:ok|FAILED)\.\s+"
    r"(?P<passed>\d+)\s+passed;\s+"
    r"(?P<failed>\d+)\s+failed;\s+"
    r"(?P<ignored>\d+)\s+ignored;\s+"
    r"\d+\s+measured;\s+"
    r"\d+\s+filtered out\b",
    re.MULTILINE,
)


def parse_cargo_test_output(stdout: str, stderr: str = "") -> ParsedTestSummary | None:
    """Parse `cargo test` output, summing across all lib/bin/integration/doc test suites."""
    combined = _strip_ansi(f"{stdout}\n{stderr}")
    matches = list(_CARGO_RESULT_RE.finditer(combined))
    if not matches:
        return None
    passed = sum(int(m.group("passed")) for m in matches)
    failed = sum(int(m.group("failed")) for m in matches)
    skipped = sum(int(m.group("ignored")) for m in matches)
    return ParsedTestSummary(
        passed=passed,
        failed=failed,
        skipped=skipped,
        total=passed + failed + skipped,
        parser="cargo",
    )


_GO_RUN_RE = re.compile(r"^=== RUN\s+(\S+)\s*$")
_GO_VERDICT_RE = re.compile(r"^\s*--- (PASS|FAIL|SKIP):\s+(\S+)\s+\([^)]*\)\s*$")
_GO_PKG_FOOTER_RE = re.compile(r"^(?:PASS|FAIL|ok\s+\S+.*|FAIL\s+\S+.*|\?\s+\S+\s+\[no test files\])$")


def _tally_go_block(
    started: list[str],
    verdicts: list[tuple[str, str]],
    *,
    block_failed: bool,
) -> tuple[int, int, int]:
    """Resolve leaf test verdicts within one Go package block without double-counting parents."""
    verdict_by_name: dict[str, str] = {}
    for status, name in verdicts:
        verdict_by_name[name] = status

    if block_failed:
        for name in started:
            if name not in verdict_by_name:
                verdict_by_name[name] = "FAIL"

    names = list(verdict_by_name)
    passed = 0
    failed = 0
    skipped = 0
    for name in names:
        prefix = f"{name}/"
        children = [other for other in names if other.startswith(prefix)]
        status = verdict_by_name[name]
        if children:
            # Count parent only if it failed while none of its subtests failed.
            if status == "FAIL" and not any(verdict_by_name[child] == "FAIL" for child in children):
                failed += 1
            continue
        if status == "PASS":
            passed += 1
        elif status == "FAIL":
            failed += 1
        else:
            skipped += 1
    return passed, failed, skipped


def _update_go_footer_flags(
    stripped: str,
    *,
    has_block_events: bool,
    saw_no_tests_in_block: bool,
    prev_footer_was_pass: bool,
) -> tuple[bool, bool]:
    if stripped == "PASS":
        if has_block_events or saw_no_tests_in_block:
            return True, False
        return False, True
    if stripped.startswith(("ok\t", "ok ")):
        uncounted = not (has_block_events or saw_no_tests_in_block or prev_footer_was_pass)
        return False, uncounted
    return False, False


def parse_go_test_output(stdout: str, stderr: str = "") -> ParsedTestSummary | None:
    """Parse `go test -v` or compiled `*.test -test.v` output with subtest deduplication."""
    combined = _strip_ansi(f"{stdout}\n{stderr}")
    started: list[str] = []
    verdicts: list[tuple[str, str]] = []
    passed = 0
    failed = 0
    skipped = 0
    saw_go_marker = False
    saw_no_tests_in_block = False
    prev_footer_was_pass = False
    saw_uncounted_ok_footer = False

    for line in combined.splitlines():
        stripped = line.rstrip()
        run_match = _GO_RUN_RE.match(stripped)
        if run_match:
            saw_go_marker = True
            prev_footer_was_pass = False
            started.append(run_match.group(1))
            continue
        verdict_match = _GO_VERDICT_RE.match(stripped)
        if verdict_match:
            saw_go_marker = True
            prev_footer_was_pass = False
            verdicts.append((verdict_match.group(1), verdict_match.group(2)))
            continue
        if "testing: warning: no tests to run" in stripped or "[no test files]" in stripped:
            saw_go_marker = True
            saw_no_tests_in_block = True
            prev_footer_was_pass = False
        if _GO_PKG_FOOTER_RE.match(stripped):
            saw_go_marker = True
            has_block_events = bool(started or verdicts)
            block_failed = stripped == "FAIL" or stripped.startswith(("FAIL\t", "FAIL "))
            bp, bf, bs = _tally_go_block(started, verdicts, block_failed=block_failed)
            passed += bp
            failed += bf
            skipped += bs
            prev_footer_was_pass, uncounted = _update_go_footer_flags(
                stripped,
                has_block_events=has_block_events,
                saw_no_tests_in_block=saw_no_tests_in_block,
                prev_footer_was_pass=prev_footer_was_pass,
            )
            saw_uncounted_ok_footer = saw_uncounted_ok_footer or uncounted
            started = []
            verdicts = []
            saw_no_tests_in_block = False

    if started or verdicts:
        bp, bf, bs = _tally_go_block(started, verdicts, block_failed=False)
        passed += bp
        failed += bf
        skipped += bs

    if not saw_go_marker or (saw_uncounted_ok_footer and failed == 0):
        return None
    return ParsedTestSummary(
        passed=passed,
        failed=failed,
        skipped=skipped,
        total=passed + failed + skipped,
        parser="go",
    )


_NODE_SUMMARY_LINE_RE = re.compile(
    r"^\s*(?:\u2139|#)\s+(tests|suites|pass|fail|cancelled|skipped|todo)\s+(\d+)\s*$",
    re.MULTILINE,
)


def parse_node_test_output(stdout: str, stderr: str = "") -> ParsedTestSummary | None:
    """Parse `node --test` summary output (both spec U+2139 and TAP `#` reporters)."""
    combined = _strip_ansi(f"{stdout}\n{stderr}")
    counts: dict[str, int] = {}
    for match in _NODE_SUMMARY_LINE_RE.finditer(combined):
        counts[match.group(1)] = int(match.group(2))
    if "tests" not in counts or "pass" not in counts or "fail" not in counts:
        return None
    passed = counts["pass"]
    failed = counts["fail"] + counts.get("cancelled", 0)
    skipped = counts.get("skipped", 0) + counts.get("todo", 0)
    total = max(counts["tests"], passed + failed + skipped)
    return ParsedTestSummary(passed=passed, failed=failed, skipped=skipped, total=total, parser="node")


_TAP_VERSION_RE = re.compile(r"^TAP version \d+\s*$", re.IGNORECASE)
_TAP_PLAN_RE = re.compile(r"^1\.\.(\d+)(?:\s+#.*)?$")
_TAP_POINT_RE = re.compile(r"^(not ok|ok)(?:\s+\d+)?(?:\s+[^#]*)?(?:#\s*(.*))?$")
_TAP_OVERFLOW_POINT_RE = re.compile(r"^(not ok|ok)(?:\s|$)")
_TAP_BAIL_RE = re.compile(r"^Bail out!", re.IGNORECASE)


def _classify_tap_point(verdict: str, directive_raw: str | None) -> tuple[int, int, int]:
    directive = (directive_raw or "").strip().lower()
    if verdict == "ok":
        return (0, 0, 1) if directive.startswith("skip") else (1, 0, 0)
    return (0, 0, 1) if directive.startswith("todo") else (0, 1, 0)


def _parse_tap_stream(text: str, *, truncated: bool) -> ParsedTestSummary | None:
    """Parse TAP v13 (and TAP v12/v14) output from a single stream with its own truncation flag."""
    cleaned = _strip_ansi(text)
    planned: int | None = None
    passed = 0
    failed = 0
    skipped = 0
    saw_tap_marker = False
    bailed_out = False

    for raw_line in cleaned.splitlines():
        line = raw_line.rstrip()
        if _TAP_VERSION_RE.match(line):
            saw_tap_marker = True
            continue
        plan_match = _TAP_PLAN_RE.match(line)
        if plan_match:
            saw_tap_marker = True
            planned = int(plan_match.group(1))
            continue
        if _TAP_BAIL_RE.match(line):
            saw_tap_marker = True
            bailed_out = True
            continue
        point_match = _TAP_POINT_RE.match(line)
        if point_match:
            saw_tap_marker = True
            dp, df, ds = _classify_tap_point(point_match.group(1), point_match.group(2))
            passed += dp
            failed += df
            skipped += ds

    if not saw_tap_marker:
        return None
    observed = passed + failed + skipped
    if not truncated and planned is not None and planned > observed:
        failed += planned - observed
    if bailed_out and failed == 0:
        failed += 1
    total = passed + failed + skipped
    return ParsedTestSummary(
        passed=passed,
        failed=failed,
        skipped=skipped,
        total=total,
        parser="tap",
        truncated=truncated,
    )


def parse_tap_output(
    stdout: str,
    stderr: str = "",
    *,
    truncated: bool = False,
    stderr_truncated: bool | None = None,
) -> ParsedTestSummary | None:
    """Parse TAP v13 output, binding each stream strictly to its own truncation flag."""
    parsed_stdout = _parse_tap_stream(stdout, truncated=truncated)
    if parsed_stdout is not None:
        return parsed_stdout
    err_trunc = truncated if stderr_truncated is None else stderr_truncated
    return _parse_tap_stream(stderr, truncated=err_trunc)


def _resolve_tap_summary(
    stdout: str,
    stderr: str,
    *,
    stdout_truncated: bool,
    stderr_truncated: bool,
    tap_streamed: bool,
    stdout_tap_summary: ParsedTestSummary | None,
    stderr_tap_summary: ParsedTestSummary | None,
) -> ParsedTestSummary | None:
    # Prefer incremental streaming summaries when present so truncated tails never hide early failures.
    if tap_streamed:
        return stdout_tap_summary if stdout_tap_summary is not None else stderr_tap_summary
    return parse_tap_output(stdout, stderr, truncated=stdout_truncated, stderr_truncated=stderr_truncated)


def parse_test_output(
    ecosystem: EcosystemKind,
    stdout: str,
    stderr: str = "",
    *,
    parser_hint: ParserKind | None = None,
    stdout_truncated: bool = False,
    stderr_truncated: bool = False,
    tap_streamed: bool = False,
    stdout_tap_summary: ParsedTestSummary | None = None,
    stderr_tap_summary: ParsedTestSummary | None = None,
) -> ParsedTestSummary | None:
    """Dispatch structured test-output parsing by explicit `parser_hint` or `ecosystem`."""
    parsers = {
        "pytest": lambda: parse_pytest_output(stdout, stderr),
        "unittest": lambda: parse_unittest_output(stdout, stderr),
        "cargo": lambda: parse_cargo_test_output(stdout, stderr),
        "go": lambda: parse_go_test_output(stdout, stderr),
        "node": lambda: parse_node_test_output(stdout, stderr),
        "tap": lambda: _resolve_tap_summary(
            stdout,
            stderr,
            stdout_truncated=stdout_truncated,
            stderr_truncated=stderr_truncated,
            tap_streamed=tap_streamed,
            stdout_tap_summary=stdout_tap_summary,
            stderr_tap_summary=stderr_tap_summary,
        ),
    }
    if parser_hint is not None:
        return parsers[parser_hint]()

    ecosystem_order: dict[EcosystemKind, tuple[ParserKind, ...]] = {
        "python": ("pytest", "unittest"),
        "rust": ("cargo",),
        "go": ("go",),
        "node": ("node", "tap"),
        "posix": ("tap",),
    }
    for kind in ecosystem_order[ecosystem]:
        summary = parsers[kind]()
        if summary is not None:
            return summary
    return None


def _clip_tail(raw: str, already_truncated: bool) -> tuple[str, bool]:
    trimmed = raw.strip()
    if len(trimmed) > STDERR_TAIL_CHARS:
        return trimmed[-STDERR_TAIL_CHARS:], True
    return trimmed, already_truncated


def _with_cleanup_note(msg: str, *, cleanup_failed: bool, container_name: str) -> str:
    if not cleanup_failed:
        return msg
    suffix = f"Failed to confirm removal of container {container_name}."
    return f"{msg} {suffix}".strip() if msg else suffix


@dataclass(frozen=True, slots=True)
class _SuiteClassification:
    ok: bool
    passed: bool
    verdict: SuiteVerdict
    cli_exit_code: int
    timed_out: bool = False
    digest: str | None = None
    image_missing: bool = False
    summary: ParsedTestSummary | None = None
    error: str | None = None
    runner_fault_kind: RunnerFaultKind | None = None
    candidate_signal: str | None = None


def _classify_exit_signal(
    *,
    exit_code: int,
    oom_killed: bool,
    container_error: str,
    inspect_failed: bool,
    summary: ParsedTestSummary | None,
) -> _SuiteClassification | None:
    if oom_killed:
        return _SuiteClassification(
            ok=False,
            passed=False,
            verdict="UNDETERMINED",
            cli_exit_code=EXIT_UNDETERMINED,
            runner_fault_kind="container_oom",
            error=f"Container aborted due to out-of-memory kill (exit code {exit_code}).",
        )
    abort_error: str | None = None
    abort_summary: ParsedTestSummary | None = None
    if container_error:
        abort_error = f"Container runtime reported error (exit code {exit_code}): {container_error}"
    elif inspect_failed:
        abort_error = (
            f"Container exited with code {exit_code} and runtime state inspection failed, "
            "so runner abort or OOM kill could not be ruled out."
        )
    elif exit_code < 0 or exit_code in RUNNER_ABORT_SIGNAL_EXIT_CODES:
        abort_error = f"Container runner aborted with exit code {exit_code}."
    elif exit_code in CANDIDATE_CRASH_SIGNALS:
        sig_name = CANDIDATE_CRASH_SIGNALS[exit_code]
        return _SuiteClassification(
            ok=True,
            passed=False,
            verdict="FAIL",
            cli_exit_code=EXIT_FAIL,
            summary=summary,
            candidate_signal=sig_name,
            error=f"Candidate test process terminated by signal {sig_name} (exit code {exit_code}).",
        )
    elif _MIN_SIGNAL_EXIT_CODE <= exit_code <= _MAX_SIGNAL_EXIT_CODE:
        abort_error = f"Container exited with unclassified signal code {exit_code}."
        abort_summary = summary
    if abort_error is None:
        return None
    return _SuiteClassification(
        ok=False,
        passed=False,
        verdict="UNDETERMINED",
        cli_exit_code=EXIT_UNDETERMINED,
        runner_fault_kind="runner_abort",
        summary=abort_summary,
        error=abort_error,
    )


def _classify_normal_exit(
    *,
    exit_code: int,
    summary: ParsedTestSummary | None,
    out_truncated: bool,
    err_truncated: bool,
    ecosystem: EcosystemKind | None = None,
) -> _SuiteClassification:
    if exit_code != 0:
        return _SuiteClassification(ok=True, passed=False, verdict="FAIL", cli_exit_code=EXIT_FAIL, summary=summary)
    if summary is None:
        trunc_note = " after output truncation" if (out_truncated or err_truncated) else ""
        go_hint = (
            " (for Go suites, pass -v or -test.v so individual test verdicts are emitted)"
            if ecosystem == "go" and not (out_truncated or err_truncated)
            else ""
        )
        return _SuiteClassification(
            ok=False,
            passed=False,
            verdict="UNDETERMINED",
            cli_exit_code=EXIT_UNDETERMINED,
            runner_fault_kind="unparseable_output",
            error=f"Suite exited 0 without a parseable test summary{trunc_note}{go_hint}.",
        )
    if summary.parser in {"cargo", "go"} and out_truncated:
        return _SuiteClassification(
            ok=False,
            passed=False,
            verdict="UNDETERMINED",
            cli_exit_code=EXIT_UNDETERMINED,
            runner_fault_kind="unparseable_output",
            summary=summary,
            error=f"Suite stdout truncation prevented verifying a complete {summary.parser!r} test summary.",
        )
    if summary.failed > 0:
        return _SuiteClassification(
            ok=True,
            passed=False,
            verdict="FAIL",
            cli_exit_code=EXIT_FAIL,
            summary=summary,
            error=f"Suite exited 0 but parser {summary.parser!r} reported {summary.failed} failing test(s).",
        )
    if summary.passed + summary.failed == 0:
        detail = (
            f"0 executed tests ({summary.skipped} skipped, expected >= 1 executed)"
            if summary.skipped > 0
            else "0 tests executed (expected >= 1)"
        )
        return _SuiteClassification(
            ok=True,
            passed=False,
            verdict="FAIL",
            cli_exit_code=EXIT_FAIL,
            summary=summary,
            error=f"Suite exited 0 but parser {summary.parser!r} reported {detail}.",
        )
    return _SuiteClassification(ok=True, passed=True, verdict="PASS", cli_exit_code=EXIT_PASS, summary=summary)


def _classify_preflight_or_infra(
    *,
    config: MultilingualSuiteConfig,
    runtime_name: str,
    image: str,
    oci_image_digest: str | None,
    container_name: str,
    stderr_tail: str,
    exit_code: int,
    cancelled: bool,
    timed_out: bool,
    cleanup_failed: bool,
) -> _SuiteClassification | None:
    if cancelled:
        return _SuiteClassification(
            ok=False,
            passed=False,
            verdict="UNDETERMINED",
            cli_exit_code=EXIT_UNDETERMINED,
            runner_fault_kind="cancelled",
            error=_with_cleanup_note(
                "Multilingual sandbox suite cancelled.",
                cleanup_failed=cleanup_failed,
                container_name=container_name,
            ),
        )
    if oci_image_digest is None and _is_missing_local_image_error(stderr_tail, exit_code=exit_code):
        return _SuiteClassification(
            ok=False,
            passed=False,
            verdict="UNDETERMINED",
            cli_exit_code=EXIT_UNDETERMINED,
            image_missing=True,
            runner_fault_kind="image_missing",
            error=_with_cleanup_note(
                _missing_image_message(image, runtime_name=runtime_name),
                cleanup_failed=cleanup_failed,
                container_name=container_name,
            ),
        )
    if timed_out:
        timeout_msg = _with_cleanup_note(
            f"Multilingual sandbox suite exceeded {config.timeout_sec:.1f}s timeout.",
            cleanup_failed=cleanup_failed,
            container_name=container_name,
        )
        return _SuiteClassification(
            ok=False,
            passed=False,
            verdict="UNDETERMINED" if cleanup_failed else "FAIL",
            cli_exit_code=EXIT_UNDETERMINED if cleanup_failed else EXIT_FAIL,
            timed_out=True,
            runner_fault_kind="cleanup_failed" if cleanup_failed else None,
            error=timeout_msg,
        )
    if cleanup_failed:
        return _SuiteClassification(
            ok=False,
            passed=False,
            verdict="UNDETERMINED",
            cli_exit_code=EXIT_UNDETERMINED,
            runner_fault_kind="cleanup_failed",
            error=f"Failed to confirm removal of container {container_name}.",
        )
    return None


def _build_suite_result(
    *,
    config: MultilingualSuiteConfig,
    runtime_name: str,
    image: str,
    oci_image_digest: str | None,
    container_name: str,
    timed_out: bool,
    cancelled: bool,
    exit_code: int,
    wall_ms: float,
    raw_stdout: str,
    out_truncated: bool,
    raw_stderr: str,
    err_truncated: bool,
    cleanup_failed: bool,
    tap_streamed: bool = False,
    stdout_tap_summary: ParsedTestSummary | None = None,
    stderr_tap_summary: ParsedTestSummary | None = None,
    oom_killed: bool = False,
    container_error: str = "",
    inspect_failed: bool = False,
) -> MultilingualSuiteResult:
    stdout_tail, stdout_trunc = _clip_tail(raw_stdout, out_truncated)
    stderr_tail, stderr_trunc = _clip_tail(raw_stderr, err_truncated)

    cls = _classify_preflight_or_infra(
        config=config,
        runtime_name=runtime_name,
        image=image,
        oci_image_digest=oci_image_digest,
        container_name=container_name,
        stderr_tail=stderr_tail,
        exit_code=exit_code,
        cancelled=cancelled,
        timed_out=timed_out,
        cleanup_failed=cleanup_failed,
    )
    if cls is None:
        summary = parse_test_output(
            config.ecosystem,
            raw_stdout,
            raw_stderr,
            parser_hint=config.parser_hint,
            stdout_truncated=out_truncated,
            stderr_truncated=err_truncated,
            tap_streamed=tap_streamed,
            stdout_tap_summary=stdout_tap_summary,
            stderr_tap_summary=stderr_tap_summary,
        )
        cls = _classify_exit_signal(
            exit_code=exit_code,
            oom_killed=oom_killed,
            container_error=container_error,
            inspect_failed=inspect_failed,
            summary=summary,
        )
        is_launch_failure = summary is None and (
            exit_code in _OCI_LAUNCH_FAILURE_EXIT_CODES
            or (exit_code != 0 and not raw_stdout.strip() and _INIT_EXEC_FAILURE_RE.search(stderr_tail) is not None)
        )
        if cls is None and is_launch_failure:
            cls = _SuiteClassification(
                ok=False,
                passed=False,
                verdict="UNDETERMINED",
                cli_exit_code=EXIT_UNDETERMINED,
                runner_fault_kind="launch_failed",
                error=f"Container runtime or suite launch failed with exit code {exit_code}.",
            )
        elif cls is None:
            cls = _classify_normal_exit(
                exit_code=exit_code,
                summary=summary,
                out_truncated=out_truncated,
                err_truncated=err_truncated,
                ecosystem=config.ecosystem,
            )

    return MultilingualSuiteResult(
        ecosystem=config.ecosystem,
        runtime=runtime_name,
        image=image,
        oci_image_digest=None if cls.image_missing else oci_image_digest,
        container_name=container_name,
        ok=cls.ok,
        passed=cls.passed,
        exit_code=exit_code,
        timed_out=cls.timed_out,
        wall_time_ms=wall_ms,
        stdout_tail=stdout_tail,
        stderr_tail=stderr_tail,
        stdout_truncated=stdout_trunc,
        stderr_truncated=stderr_trunc,
        cleanup_failed=cleanup_failed,
        image_missing=cls.image_missing,
        summary=cls.summary,
        error=cls.error,
        verdict=cls.verdict,
        cli_exit_code=cls.cli_exit_code,
        runner_fault_kind=cls.runner_fault_kind,
        oom_killed=oom_killed,
        container_error=container_error,
        candidate_signal=cls.candidate_signal,
    )


def run_suite_in_offline_oci(
    config: MultilingualSuiteConfig,
    workspace_dir: Path,
) -> MultilingualSuiteResult:
    """Execute any language test suite inside a hardened `--network=none --pull=never` OCI container.

    Copies `workspace_dir` into an isolated disposable staging directory so the caller's
    workspace (including files, permissions, and SELinux labels) is never mutated.
    """
    image, workdir, validated_env = _validate_config(config)
    ws_path = Path(workspace_dir)
    if ws_path.is_symlink() or not ws_path.is_dir():
        raise SandboxValidationError(f"workspace_dir must be an existing non-symlink directory: {workspace_dir}")

    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Multilingual sandbox execution cancelled before launch.")

    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    runtime_name, runtime_bin = detect_runtime(config.runtime)
    oci_image_digest = resolve_image_digest(image, cast(RuntimeKind, runtime_name))
    exec_image = oci_image_digest if oci_image_digest is not None else image
    container_name = f"proofrig-ml-{config.ecosystem}-{secrets.token_hex(6)}"

    selinux = is_selinux_enforcing()
    t0 = time.perf_counter()
    with oci_mount_tempdir(prefix="proofrig-ml-stage-", manage_cleanup=False) as outer_dir:
        stage_dir = outer_dir / "work"
        stage_cleanup_failed = False
        try:
            outer_dir.chmod(0o700)
            _copy_workspace_tree(ws_path, stage_dir, writable=config.writable_workspace)

            cmd = build_multilingual_container_args(
                runtime_bin,
                container_name=container_name,
                stage_dir=stage_dir,
                image=exec_image,
                config=config,
                selinux_enforcing=selinux,
                run_id=run_id,
                workdir=workdir,
                validated_env=validated_env,
            )
            if cancel_event is not None and cancel_event.is_set():
                raise SandboxError("Multilingual sandbox execution cancelled before launch.")

            capture = _execute_multilingual_container(
                cmd,
                runtime_bin=runtime_bin,
                container_name=container_name,
                timeout_sec=config.timeout_sec,
                cleanup_timeout_sec=config.cleanup_timeout_sec,
                max_output_bytes=config.max_output_bytes,
                cancel_event=cancel_event,
                env=build_runtime_process_env(validated_env),
                inspect_exit_state=config.inspect_exit_state,
            )
        finally:
            stage_cleaned = _cleanup_stage_dir(
                outer_dir,
                stage_dir,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                image=exec_image,
                selinux_enforcing=selinux,
                timeout_sec=config.cleanup_timeout_sec,
            )
            stage_cleanup_failed = not stage_cleaned

    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    return _build_suite_result(
        config=config,
        runtime_name=runtime_name,
        image=image,
        oci_image_digest=oci_image_digest,
        container_name=container_name,
        timed_out=capture.timed_out,
        cancelled=capture.cancelled,
        exit_code=capture.exit_code,
        wall_ms=wall_ms,
        raw_stdout=capture.raw_stdout,
        out_truncated=capture.out_truncated,
        raw_stderr=capture.raw_stderr,
        err_truncated=capture.err_truncated,
        cleanup_failed=(capture.cleanup_failed or stage_cleanup_failed),
        tap_streamed=True,
        stdout_tap_summary=capture.stdout_tap_summary,
        stderr_tap_summary=capture.stderr_tap_summary,
        oom_killed=capture.oom_killed,
        container_error=capture.container_error,
        inspect_failed=capture.inspect_failed,
    )


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def suite_result_to_receipt(
    result: MultilingualSuiteResult,
    *,
    command: Sequence[str] = (),
    workspace_dir: Path | None = None,
    created_at_utc: str | None = None,
) -> dict[str, Any]:
    """Serialize a `MultilingualSuiteResult` as a plain inspectable `proofrig-suite-receipt/v1` dict."""
    summary_dict: dict[str, Any] | None = None
    if result.summary is not None:
        summary_dict = {
            "parser": result.summary.parser,
            "passed": result.summary.passed,
            "failed": result.summary.failed,
            "skipped": result.summary.skipped,
            "total": result.summary.total,
            "truncated": result.summary.truncated,
        }
    return {
        "schema_version": SUITE_RECEIPT_SCHEMA_VERSION,
        "created_at_utc": created_at_utc or _utc_now_iso(),
        "verdict": result.verdict,
        "cli_exit_code": result.cli_exit_code,
        "ok": result.ok,
        "passed": result.passed,
        "runner_fault_kind": result.runner_fault_kind,
        "candidate_signal": result.candidate_signal,
        "oom_killed": result.oom_killed,
        "container_error": result.container_error,
        "ecosystem": result.ecosystem,
        "runtime": result.runtime,
        "image": result.image,
        "oci_image_digest": result.oci_image_digest,
        "container_name": result.container_name,
        "exit_code": result.exit_code,
        "timed_out": result.timed_out,
        "cleanup_failed": result.cleanup_failed,
        "image_missing": result.image_missing,
        "wall_time_ms": result.wall_time_ms,
        "command": list(command),
        "workspace_dir": str(workspace_dir) if workspace_dir is not None else None,
        "summary": summary_dict,
        "stdout_truncated": result.stdout_truncated,
        "stderr_truncated": result.stderr_truncated,
        "stdout_tail": result.stdout_tail,
        "stderr_tail": result.stderr_tail,
        "error": result.error,
    }


def canary_result_to_receipt(
    result: CanaryCrashCheckResult,
    *,
    created_at_utc: str | None = None,
) -> dict[str, Any]:
    """Serialize a `CanaryCrashCheckResult` as a plain inspectable canary receipt."""
    sr = result.suite_result
    return {
        "schema_version": CANARY_RECEIPT_SCHEMA_VERSION,
        "created_at_utc": created_at_utc or _utc_now_iso(),
        "mode": result.mode,
        "canary_verified": result.canary_verified,
        "expected_cli_exit_code": result.expected_cli_exit_code,
        "expected_fault_kind": result.expected_fault_kind,
        "observed_cli_exit_code": sr.cli_exit_code,
        "observed_verdict": sr.verdict,
        "observed_fault_kind": sr.runner_fault_kind,
        "oom_killed": sr.oom_killed,
        "container_error": sr.container_error,
        "image": sr.image,
        "oci_image_digest": sr.oci_image_digest,
        "runtime": sr.runtime,
        "container_name": sr.container_name,
        "exit_code": sr.exit_code,
        "image_missing": sr.image_missing,
        "cleanup_failed": sr.cleanup_failed,
        "timed_out": sr.timed_out,
        "wall_time_ms": sr.wall_time_ms,
        "stdout_tail": sr.stdout_tail,
        "stderr_tail": sr.stderr_tail,
        "error": result.error,
    }


def run_canary_crash_check(
    *,
    image: str = DEFAULT_IMAGE,
    runtime: RuntimeKind | None = None,
    mode: CanaryCrashMode = "sigkill",
    timeout_sec: float = DEFAULT_TIMEOUT_SEC,
    cleanup_timeout_sec: float = DEFAULT_CLEANUP_TIMEOUT_SEC,
    allow_env_image_override: bool = False,
) -> CanaryCrashCheckResult:
    """Trigger a deliberate runner abort on a local OCI image and verify exit 3 (`UNDETERMINED`)."""
    if mode not in _VALID_CANARY_MODES:
        raise SandboxValidationError(f"Unsupported canary crash mode: {mode!r}")
    if mode == "sigkill":
        cmd: tuple[str, ...] = ("/bin/sh", "-c", "printf 'PROOFRIG_CANARY_ABORT\\n' >&2; kill -KILL $$")
        expected_fault_kind: RunnerFaultKind = "runner_abort"
        memory_limit = "512m"
        memory_swap: str | None = None
        inspect_exit_state = False
        effective_cleanup_timeout = cleanup_timeout_sec
    else:
        cmd = (
            "/bin/sh",
            "-c",
            "printf 'PROOFRIG_CANARY_OOM\\n' >&2; x=0123456789abcdef; while :; do x=\"$x$x\"; done",
        )
        expected_fault_kind = "container_oom"
        memory_limit = "16m"
        memory_swap = "16m"
        inspect_exit_state = True
        effective_cleanup_timeout = max(cleanup_timeout_sec, 30.0)

    cfg = MultilingualSuiteConfig(
        ecosystem="posix",
        command=cmd,
        image=image,
        runtime=runtime,
        timeout_sec=timeout_sec,
        cleanup_timeout_sec=effective_cleanup_timeout,
        memory_limit=memory_limit,
        memory_swap=memory_swap,
        allow_env_image_override=allow_env_image_override,
        inspect_exit_state=inspect_exit_state,
    )
    with tempfile.TemporaryDirectory(prefix="proofrig-canary-ws-") as tmp_ws:
        res = run_suite_in_offline_oci(cfg, Path(tmp_ws))

    digest_ok = bool(res.oci_image_digest and "sha256:" in res.oci_image_digest)
    canary_verified = (
        not res.image_missing
        and not res.cleanup_failed
        and not res.timed_out
        and res.verdict == "UNDETERMINED"
        and res.cli_exit_code == EXIT_UNDETERMINED
        and res.runner_fault_kind == expected_fault_kind
        and digest_ok
    )
    error: str | None = None
    if not canary_verified:
        reasons: list[str] = []
        if res.image_missing:
            reasons.append("local image is missing")
        if res.cleanup_failed:
            reasons.append("container cleanup failed")
        if res.timed_out:
            reasons.append("canary timed out")
        if not digest_ok:
            reasons.append("missing resolved sha256 image digest")
        if res.verdict != "UNDETERMINED" or res.cli_exit_code != EXIT_UNDETERMINED:
            reasons.append(f"got verdict={res.verdict} cli_exit_code={res.cli_exit_code} (expected UNDETERMINED / 3)")
        if res.runner_fault_kind != expected_fault_kind:
            reasons.append(f"got runner_fault_kind={res.runner_fault_kind!r} (expected {expected_fault_kind!r})")
        if res.error:
            reasons.append(res.error)
        error = f"Canary crash check ({mode}) failed: " + "; ".join(reasons)

    return CanaryCrashCheckResult(
        mode=mode,
        expected_fault_kind=expected_fault_kind,
        expected_cli_exit_code=EXIT_UNDETERMINED,
        canary_verified=canary_verified,
        suite_result=res,
        error=error,
    )


__all__ = [
    "CANARY_RECEIPT_SCHEMA_VERSION",
    "SUITE_RECEIPT_SCHEMA_VERSION",
    "CacheMount",
    "CanaryCrashCheckResult",
    "CanaryCrashMode",
    "EcosystemKind",
    "MultilingualSuiteConfig",
    "MultilingualSuiteResult",
    "ParsedTestSummary",
    "ParserKind",
    "RunnerFaultKind",
    "SuiteVerdict",
    "build_multilingual_container_args",
    "build_runtime_process_env",
    "canary_result_to_receipt",
    "parse_cargo_test_output",
    "parse_go_test_output",
    "parse_node_test_output",
    "parse_pytest_output",
    "parse_tap_output",
    "parse_test_output",
    "parse_unittest_output",
    "run_canary_crash_check",
    "run_suite_in_offline_oci",
    "suite_result_to_receipt",
]
