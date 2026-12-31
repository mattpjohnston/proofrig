"""OCI-neutral offline container runner (Podman / Docker) for ProofRig grading."""

from __future__ import annotations

import contextlib
import inspect
import json
import logging
import math
import os
import re
import secrets
import shutil
import subprocess
import tempfile
import threading
import time
from collections.abc import Generator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

RuntimeKind = Literal["auto", "podman", "docker"]
SubmissionKind = Literal["spec", "fix"]
ScenarioId = Literal["pr01", "pr02", "pr03"]
PrivateScenarioId = str
IsolatedScenarioId = ScenarioId | PrivateScenarioId
IsolationMode = Literal["in-container", "out-of-container"]

DEFAULT_IMAGE = "docker.io/library/python:3.14-slim"
MAX_SUBMISSION_BYTES = 256 * 1024
MAX_OUTPUT_BYTES = 512 * 1024
MAX_SEED_SALT_BYTES = 256
DEFAULT_TIMEOUT_SEC = 45.0
DEFAULT_CLEANUP_TIMEOUT_SEC = 15.0
RUNTIME_PROBE_TIMEOUT_SEC = 10.0
STDERR_TAIL_CHARS = 2000

_IMAGE_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,255}$")
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_PRIVATE_VERIFIER_DIR_RE = re.compile(r"^(pr[0-9][0-9])_[a-z0-9_]+$")
_PRIVATE_SCENARIO_ID_RE = re.compile(r"^pr(?:0[4-9]|[1-9][0-9])$")
_PRIVATE_SCENARIO_ALIAS_RE = re.compile(r"^pr-?([0-9]{2})$")
# Linux sun_path is 108 bytes and macOS/BSD is 104 bytes; reserve NUL within 104.
MAX_UDS_PATH_BYTES = 103
_TEMPFILE_RAND_NAME_LEN = 8
_UDS_FALLBACK_DIR = "/tmp"
SANDBOX_RUN_LABEL_KEY = "proofrig.run"


def is_private_scenario_id(scenario: str) -> bool:
    """Return True when `scenario` matches the canonical range for private scenario IDs."""
    return _PRIVATE_SCENARIO_ID_RE.fullmatch(scenario) is not None


def validate_seed_salt(seed_salt: str | None) -> str | None:
    """Validate an optional fault-seed rotation salt, failing closed on malformed input."""
    if seed_salt is None:
        return None
    if not isinstance(seed_salt, str):
        raise SandboxValidationError(f"seed_salt must be a string, got {type(seed_salt).__name__}.")
    if not seed_salt or not seed_salt.strip():
        raise SandboxValidationError("seed_salt must not be empty or whitespace-only.")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in seed_salt):
        raise SandboxValidationError("seed_salt must not contain control characters.")
    try:
        encoded = seed_salt.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise SandboxValidationError("seed_salt must be valid UTF-8.") from exc
    if len(encoded) > MAX_SEED_SALT_BYTES:
        raise SandboxValidationError(f"seed_salt must not exceed {MAX_SEED_SALT_BYTES} UTF-8 bytes.")
    return seed_salt


def accepts_seed_config_kwarg(fn: Any) -> bool:
    """Return True when `fn` accepts `seed_config=...` as a keyword argument."""
    params = inspect.signature(fn).parameters
    param = params.get("seed_config")
    if param is not None:
        return param.kind in {
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        }
    return any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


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
    allow_env_image_override: bool = True
    seed_salt: str | None = None


@dataclass(frozen=True)
class SandboxGradeResult:
    """Structured result returned by the offline sandboxed grader."""

    scenario: IsolatedScenarioId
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
    cleanup_failed: bool = False
    image_missing: bool = False
    protocol_error: bool = False
    submission_id: str = ""


def new_submission_id() -> str:
    """Generate a unique per-grade submission identifier (`sub-<16 hex chars>`)."""
    return f"sub-{secrets.token_hex(8)}"


def resolve_effective_image(config: SandboxConfig) -> str:
    """Resolve and validate the OCI image reference honoring `allow_env_image_override`."""
    raw_image = (
        os.environ.get("PROOFRIG_SANDBOX_IMAGE", config.image) if config.allow_env_image_override else config.image
    )
    return _validate_image(raw_image)


@dataclass(frozen=True)
class SandboxStarterTestResult:
    """Structured result from executing a read-only starter unit-test suite inside the offline OCI sandbox."""

    scenario: IsolatedScenarioId
    runtime: str
    image: str
    container_name: str
    ok: bool
    passed: bool
    timed_out: bool
    exit_code: int
    wall_time_ms: float
    output_tail: str = ""
    output_truncated: bool = False
    error: str | None = None
    cleanup_failed: bool = False
    image_missing: bool = False
    tests_ran: int | None = None


EXIT_PASS = 0
EXIT_FAIL = 1
EXIT_USAGE_ERROR = 2
EXIT_UNDETERMINED = 3
_OCI_LAUNCH_FAILURE_EXIT_CODES: frozenset[int] = frozenset({125, 126, 127})
RUNNER_ABORT_SIGNAL_EXIT_CODES: frozenset[int] = frozenset({129, 130, 131, 137, 143})
CANDIDATE_CRASH_SIGNALS: Mapping[int, str] = {
    132: "SIGILL",
    133: "SIGTRAP",
    134: "SIGABRT",
    135: "SIGBUS",
    136: "SIGFPE",
    139: "SIGSEGV",
    141: "SIGPIPE",
    142: "SIGALRM",
    159: "SIGSYS",
}
_UNITTEST_RAN_RE = re.compile(r"^Ran (\d+) tests? in ", re.MULTILINE)


def is_sandbox_runner_fault(payload: Mapping[str, Any]) -> bool:
    """Return True when a non-ok sandbox payload represents a runner fault (exit 3)."""
    if payload.get("ok"):
        return False
    if any(
        bool(payload.get(key))
        for key in (
            "image_missing",
            "cleanup_failed",
            "protocol_error",
            "runner_fault",
            "runner_fault_kind",
            "oom_killed",
        )
    ):
        return True
    if not bool(payload.get("timed_out")):
        exit_code = payload.get("exit_code")
        if (
            isinstance(exit_code, int)
            and not isinstance(exit_code, bool)
            and (
                exit_code in _OCI_LAUNCH_FAILURE_EXIT_CODES
                or exit_code < 0
                or exit_code in RUNNER_ABORT_SIGNAL_EXIT_CODES
            )
        ):
            return True
    return False


def validate_receipt_output_path(path: Path) -> None:
    """Reject non-regular receipt targets, symlinks, and non-directory existing ancestors."""
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise SandboxValidationError(
            f"Receipt output path must be a regular file path, not a directory or symlink: {path}"
        )
    for parent in path.parents:
        if parent.exists() or parent.is_symlink():
            if not parent.is_dir():
                raise SandboxValidationError(f"Receipt output parent path is not a directory: {parent}")
            break


def write_json_receipt_atomic(path: Path, payload: Mapping[str, Any]) -> Path:
    """Write a pretty UTF-8 JSON receipt atomically without following target symlinks."""
    validate_receipt_output_path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = (json.dumps(payload, indent=2) + "\n").encode("utf-8")
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            prefix=f".{path.name}.",
            suffix=".tmp",
            dir=path.parent,
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        tmp_path.replace(path)
        tmp_path = None
    finally:
        if tmp_path is not None:
            with contextlib.suppress(OSError):
                tmp_path.unlink()
    return path


_MISSING_IMAGE_MARKERS: tuple[str, ...] = (
    "image not known",
    "unable to find image",
    "no such image",
    'pull policy "never"',
    'pull policy is "never"',
    "pull=never",
    "manifest unknown",
)


def parse_unittest_ran_count(output: str) -> int | None:
    """Parse the final `Ran N tests in ...` count emitted by `python3 -m unittest`."""
    matches = _UNITTEST_RAN_RE.findall(output)
    if not matches:
        return None
    return int(matches[-1])


def _is_missing_local_image_error(stderr_tail: str, *, exit_code: int) -> bool:
    if exit_code not in _OCI_LAUNCH_FAILURE_EXIT_CODES:
        return False
    lowered = stderr_tail.lower()
    return any(marker in lowered for marker in _MISSING_IMAGE_MARKERS)


def _missing_image_message(image: str, *, runtime_name: str | None = None) -> str:
    if image.startswith("localhost/"):
        if "proofrig-grader" in image:
            action = (
                "Run `./scripts/build-grader-image` to build the local grader image before running offline grading."
            )
        else:
            action = (
                "Build or load this local image (or run `./scripts/build-grader-image` for the local grader image) "
                "before running offline grading."
            )
    else:
        pull_cmd = f"{runtime_name} pull {image}" if runtime_name in {"podman", "docker"} else f"podman pull {image}"
        if "proofrig-grader" in image:
            action = f"Run `./scripts/build-grader-image` or `{pull_cmd}` before running offline grading."
        else:
            action = (
                f"Run `{pull_cmd}` (or `./scripts/build-grader-image` for the local grader image) "
                "before running offline grading."
            )
    return f"Preloaded OCI image {image!r} is not available locally (--pull=never). {action}"


_INSPECT_MISSING_IMAGE_MARKERS: tuple[str, ...] = (
    "no such image",
    "image not known",
    "object not found",
    "unable to find image",
    "manifest unknown",
    "no such object",
)


def inspect_image_digest(
    image: str,
    runtime_choice: RuntimeKind | None = None,
    *,
    timeout_sec: float = RUNTIME_PROBE_TIMEOUT_SEC,
    runtime_bin: str | None = None,
) -> tuple[str | None, str | None, bool]:
    """Inspect a local OCI image digest without pulling, distinguishing missing images from runtime errors."""
    validated_image = _validate_image(image)
    if not math.isfinite(timeout_sec) or timeout_sec <= 0.0:
        raise SandboxValidationError("timeout_sec must be finite and positive.")
    if runtime_bin is not None:
        runtime_name = runtime_choice if runtime_choice in {"podman", "docker"} else Path(runtime_bin).name
    else:
        runtime_name, runtime_bin = detect_runtime(runtime_choice, timeout_sec=timeout_sec)
    proc = _run_oci_bounded(
        [runtime_bin, "image", "inspect", "--format", "{{json .RepoDigests}}\n{{.Id}}", validated_image],
        deadline=time.monotonic() + timeout_sec,
        capture_stdout=True,
    )
    if proc is None:
        return None, f"OCI runtime {runtime_name!r} timed out inspecting image {validated_image!r}.", False
    if proc.returncode != 0:
        stderr_clean = (proc.stderr or "").strip()
        lowered = stderr_clean.lower()
        if any(marker in lowered for marker in _INSPECT_MISSING_IMAGE_MARKERS):
            return None, _missing_image_message(validated_image, runtime_name=runtime_name), True
        clipped_stderr = stderr_clean[-400:] if stderr_clean else "(no stderr)"
        logging.getLogger(__name__).warning(
            "OCI runtime %r failed to inspect image %r (exit code %d): %s",
            runtime_name,
            validated_image,
            proc.returncode,
            clipped_stderr,
        )
        safe_error = (
            f"OCI runtime {runtime_name!r} failed to inspect image {validated_image!r} "
            f"(exit code {proc.returncode}); check server logs for details."
        )
        return None, safe_error, False

    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if lines:
        with contextlib.suppress(json.JSONDecodeError):
            repo_digests = json.loads(lines[0])
            if isinstance(repo_digests, list):
                for item in repo_digests:
                    if isinstance(item, str) and "@sha256:" in item:
                        return item, None, False
    if len(lines) >= 2 and lines[1]:
        img_id = lines[1]
        digest = img_id if img_id.startswith("sha256:") else f"sha256:{img_id}"
        return digest, None, False
    return None, f"OCI runtime {runtime_name!r} returned empty digest metadata for image {validated_image!r}.", False


def resolve_image_digest(
    image: str,
    runtime_choice: RuntimeKind | None = None,
    *,
    timeout_sec: float = RUNTIME_PROBE_TIMEOUT_SEC,
) -> str | None:
    """Resolve the pinned local OCI image digest (`repo@sha256:...` or `sha256:...`) without pulling."""
    digest, _, _ = inspect_image_digest(image, runtime_choice, timeout_sec=timeout_sec)
    return digest


def _repo_engine_root() -> Path:
    return Path(__file__).resolve().parent.parent


def available_scenarios() -> tuple[ScenarioId, ...]:
    """Return scenarios whose engine packages are installed in this checkout."""
    engine_root = _repo_engine_root()
    return tuple(sid for sid, pkg in _SCENARIO_PACKAGES.items() if (engine_root / pkg).is_dir())


def available_isolated_scenarios() -> tuple[IsolatedScenarioId, ...]:
    """Return public scenarios plus private scenarios exposing an isolated_verifier module."""
    engine_root = _repo_engine_root()
    found: list[str] = list(available_scenarios())
    seen = set(found)
    for path in sorted(engine_root.glob("pr[0-9][0-9]_*/isolated_verifier.py")):
        match = _PRIVATE_VERIFIER_DIR_RE.match(path.parent.name)
        if match is None:
            continue
        sid = match.group(1)
        if sid in _SCENARIO_PACKAGES or sid in seen or not is_private_scenario_id(sid):
            continue
        found.append(sid)
        seen.add(sid)
    return tuple(found)


def validate_uds_path(sock_path: Path | str) -> Path:
    """Fail closed before `bind()` if an AF_UNIX socket path exceeds the conservative `sun_path` budget."""
    raw = os.fspath(sock_path)
    if not raw or "\x00" in raw:
        raise SandboxValidationError(f"Invalid AF_UNIX socket path: {raw!r}")
    encoded_len = len(os.fsencode(raw))
    if encoded_len > MAX_UDS_PATH_BYTES:
        raise SandboxValidationError(
            f"AF_UNIX socket path length ({encoded_len} bytes) exceeds conservative limit "
            f"of {MAX_UDS_PATH_BYTES} bytes (104-byte sun_path budget including NUL): {raw!r}"
        )
    return Path(raw)


def _uds_tempdir_fits(base_dir: str, prefix: str, max_sock_bytes: int) -> bool:
    # tempfile appends an 8-char random suffix to prefix inside base_dir.
    sample_dir = Path(base_dir) / f"{prefix}{'x' * _TEMPFILE_RAND_NAME_LEN}"
    worst_case_bytes = len(os.fsencode(sample_dir)) + 1 + max_sock_bytes
    return worst_case_bytes <= MAX_UDS_PATH_BYTES


@contextlib.contextmanager
def short_uds_tempdir(
    prefix: str = "pf-u-",
    *,
    sock_names: Sequence[str] = ("control.sock",),
) -> Generator[Path]:
    """Create a temporary directory strictly for 0-byte AF_UNIX sockets within the `sun_path` budget.

    Uses `tempfile.gettempdir()` (respecting `TMPDIR`) when the worst-case socket path fits within
    `MAX_UDS_PATH_BYTES`; otherwise falls back to `/tmp` strictly for socket files. Raises
    `SandboxValidationError` before yielding if even the `/tmp` socket path exceeds the budget.
    """
    if not sock_names:
        raise SandboxValidationError("sock_names must be non-empty.")
    if "\x00" in prefix or "/" in prefix or "\\" in prefix or ":" in prefix:
        raise SandboxValidationError(f"Invalid UDS tempdir prefix: {prefix!r}")
    max_sock_bytes = 0
    for name in sock_names:
        if not name or name in {".", ".."} or "\x00" in name or "/" in name or "\\" in name or ":" in name:
            raise SandboxValidationError(f"Invalid AF_UNIX socket name: {name!r}")
        max_sock_bytes = max(max_sock_bytes, len(os.fsencode(name)))

    default_dir = tempfile.gettempdir()
    # Reject ':' in the chosen dir because OCI `-v host:container` splits on ':'.
    if ":" not in default_dir and _uds_tempdir_fits(default_dir, prefix, max_sock_bytes):
        chosen_dir: str | None = None
    elif ":" not in _UDS_FALLBACK_DIR and _uds_tempdir_fits(_UDS_FALLBACK_DIR, prefix, max_sock_bytes):
        chosen_dir = _UDS_FALLBACK_DIR
    else:
        raise SandboxValidationError(
            f"Cannot allocate AF_UNIX socket directory for prefix={prefix!r} and "
            f"max socket name ({max_sock_bytes} bytes) within the {MAX_UDS_PATH_BYTES}-byte "
            f"sun_path budget (checked TMPDIR={default_dir!r} and {_UDS_FALLBACK_DIR!r})."
        )

    with tempfile.TemporaryDirectory(prefix=prefix, dir=chosen_dir) as tmp_raw:
        tmp_path = Path(tmp_raw)
        if ":" in str(tmp_path):
            raise SandboxValidationError(f"AF_UNIX socket directory must not contain ':': {str(tmp_path)!r}")
        for name in sock_names:
            validate_uds_path(tmp_path / name)
        yield tmp_path


@contextlib.contextmanager
def oci_mount_tempdir(prefix: str, *, manage_cleanup: bool = True) -> Generator[Path]:
    """Create a colon-safe temporary directory for OCI `-v host:container` bind mounts.

    Set `manage_cleanup=False` when the caller owns teardown (for example via `_safe_rmtree`).
    """
    if "\x00" in prefix or "/" in prefix or "\\" in prefix or ":" in prefix:
        raise SandboxValidationError(f"Invalid OCI mount tempdir prefix: {prefix!r}")
    default_dir = tempfile.gettempdir()
    # Reject ':' in the chosen dir because OCI `-v host:container` splits on ':'.
    if ":" not in default_dir:
        chosen_dir: str | None = None
    elif ":" not in _UDS_FALLBACK_DIR:
        chosen_dir = _UDS_FALLBACK_DIR
    else:
        raise SandboxValidationError(
            f"Cannot allocate colon-safe OCI mount directory (checked TMPDIR={default_dir!r} "
            f"and {_UDS_FALLBACK_DIR!r})."
        )
    tmp_path = Path(tempfile.mkdtemp(prefix=prefix, dir=chosen_dir))
    bad_colon = ":" in str(tmp_path)
    try:
        if bad_colon:
            raise SandboxValidationError(f"OCI mount directory must not contain ':': {str(tmp_path)!r}")
        yield tmp_path
    finally:
        if (manage_cleanup or bad_colon) and tmp_path.exists():
            shutil.rmtree(tmp_path)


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


def stage_engine_module(src_dir: Path, dst_dir: Path, filename: str) -> None:
    """Copy a trusted top-level engine module from `src_dir` to `dst_dir`, rejecting missing or symlinked files."""
    src = src_dir / filename
    if src.is_symlink() or not src.is_file():
        raise SandboxValidationError(f"Refusing to stage missing or symlinked helper: {src}")
    dst = dst_dir / filename
    shutil.copyfile(src, dst)
    dst.chmod(0o644)


def stage_spec_grading_module(src_dir: Path, dst_dir: Path) -> None:
    """Copy `spec_grading.py` from `src_dir` to `dst_dir`, rejecting missing or symlinked files."""
    stage_engine_module(src_dir, dst_dir, "spec_grading.py")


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
    stage_spec_grading_module(engine_root, staged_engine)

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


def _build_base_container_args(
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
        ]
    )
    return args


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
    return [
        *_build_base_container_args(
            runtime_bin,
            container_name=container_name,
            stage_dir=stage_dir,
            image=image,
            config=config,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
        ),
        "python3",
        "-I",
        "-B",
        "/work/engine/sandbox/worker.py",
        "/work/request.json",
    ]


def _copy_clean_starter_tree(src: Path, dst: Path) -> None:
    """Copy a pristine starter repository tree with strict umask-independent read-only permissions."""
    if src.is_symlink() or not src.is_dir():
        raise SandboxValidationError(f"Starter snapshot directory is invalid: {src}")
    dst.mkdir(parents=True, exist_ok=True)
    dst.chmod(0o755)
    for item in sorted(src.iterdir()):
        if item.name in {"__pycache__", ".git", ".venv", ".mypy_cache", ".ruff_cache"}:
            continue
        if item.is_symlink():
            raise SandboxValidationError(f"Refusing to stage symlink in starter snapshot: {item}")
        target = dst / item.name
        if item.is_dir():
            _copy_clean_starter_tree(item, target)
        elif item.is_file():
            shutil.copyfile(item, target)
            target.chmod(0o644)


def _read_bounded_head(
    stream: Any,
    max_bytes: int,
    sink: list[tuple[bytes, bool]],
    errors: list[Exception] | None = None,
) -> None:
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
    except Exception as exc:
        if errors is None:
            raise
        errors.append(exc)
    finally:
        with contextlib.suppress(OSError):
            stream.close()
    sink.append((bytes(kept), truncated))


def _read_bounded_tail(
    stream: Any,
    max_bytes: int,
    sink: list[tuple[bytes, bool]],
    errors: list[Exception] | None = None,
) -> None:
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
    except Exception as exc:
        if errors is None:
            raise
        errors.append(exc)
    finally:
        with contextlib.suppress(OSError):
            stream.close()
    sink.append((bytes(kept), truncated))


def _force_remove_container(runtime_bin: str, container_name: str, timeout_sec: float) -> bool:
    """Force-remove a named container after a timeout or abnormal exit.

    Returns True when the container is confirmed removed or already absent.
    """
    rm_cmd = (
        [runtime_bin, "rm", "-f", "--time", "0", container_name]
        if Path(runtime_bin).name == "podman"
        else [runtime_bin, "rm", "-f", container_name]
    )
    try:
        proc = subprocess.run(
            rm_cmd,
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


def _teardown_container_and_proc(
    proc: subprocess.Popen[bytes],
    *,
    runtime_bin: str,
    container_name: str,
    cleanup_timeout_sec: float,
) -> tuple[int, bool]:
    """Kill and reap the OCI CLI process and re-confirm container removal after startup races."""
    _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
    with contextlib.suppress(OSError):
        proc.kill()
    try:
        exit_code = proc.wait(timeout=min(cleanup_timeout_sec, 3.0))
    except subprocess.TimeoutExpired:
        exit_code = -9
    removed = _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
    return exit_code, removed


def _start_stream_readers(
    proc: subprocess.Popen[bytes],
    *,
    max_output_bytes: int,
    stdout_sink: list[tuple[bytes, bool]],
    stderr_sink: list[tuple[bytes, bool]],
    reader_errors: list[Exception],
    started: list[threading.Thread],
) -> None:
    assert proc.stdout is not None
    assert proc.stderr is not None
    for target, stream, sink in (
        (_read_bounded_head, proc.stdout, stdout_sink),
        (_read_bounded_tail, proc.stderr, stderr_sink),
    ):
        thread = threading.Thread(target=target, args=(stream, max_output_bytes, sink, reader_errors), daemon=True)
        thread.start()
        started.append(thread)


def _join_stream_readers(
    started: list[threading.Thread],
    reader_errors: list[Exception],
    *,
    container_name: str,
) -> None:
    for thread in started:
        thread.join(timeout=1.5)
    still_alive = any(thread.is_alive() for thread in started)
    if reader_errors:
        raise reader_errors[0]
    if still_alive:
        raise RuntimeError(f"Container stream reader did not finish after process exit for {container_name}.")


def _execute_container(
    cmd: list[str],
    *,
    runtime_bin: str,
    container_name: str,
    timeout_sec: float,
    cleanup_timeout_sec: float,
    max_output_bytes: int,
    cancel_event: threading.Event | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[bool, bool, int, str, str, bool, bool]:
    """Run the container command with bounded stream readers and bounded teardown."""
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
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise SandboxError(f"Failed to launch container runtime {runtime_bin!r} for {container_name}: {exc}") from exc

    started_threads: list[threading.Thread] = []
    try:
        _start_stream_readers(
            proc,
            max_output_bytes=max_output_bytes,
            stdout_sink=stdout_sink,
            stderr_sink=stderr_sink,
            reader_errors=reader_errors,
            started=started_threads,
        )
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
        if (timed_out or cancelled or exit_code != 0) and not removed and not cleanup_failed:
            removed = _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
            cleanup_failed = not removed
        for thread in started_threads:
            thread.join(timeout=1.5)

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
    scenario: IsolatedScenarioId,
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
    submission_id: str | None = None,
) -> SandboxGradeResult:
    resolved_submission_id = submission_id or new_submission_id()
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
            cleanup_failed=cleanup_failed,
            submission_id=resolved_submission_id,
        )

    if not raw_stdout:
        image_missing = _is_missing_local_image_error(stderr_tail, exit_code=exit_code)
        if image_missing:
            msg = _missing_image_message(image, runtime_name=runtime_name)
        else:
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
            cleanup_failed=cleanup_failed,
            image_missing=image_missing,
            submission_id=resolved_submission_id,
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
            cleanup_failed=cleanup_failed,
            protocol_error=True,
            submission_id=resolved_submission_id,
        )

    if (
        not isinstance(payload, dict)
        or not isinstance(payload.get("ok"), bool)
        or not isinstance(payload.get("passed"), bool)
    ):
        msg = "Sandbox worker JSON missing required boolean 'ok' or 'passed' field."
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
            cleanup_failed=cleanup_failed,
            protocol_error=True,
            submission_id=resolved_submission_id,
        )

    worker_ok = payload["ok"] and exit_code == 0 and not cleanup_failed
    passed = payload["passed"] and worker_ok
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
        cleanup_failed=cleanup_failed,
        submission_id=resolved_submission_id,
    )


def grade_submission_in_sandbox(
    *,
    scenario: IsolatedScenarioId,
    submission_kind: SubmissionKind,
    submission_source: str,
    config: SandboxConfig | None = None,
    isolation_mode: IsolationMode = "out-of-container",
) -> SandboxGradeResult:
    """Execute an untrusted learner spec or fix inside an offline hardened OCI container."""
    if isolation_mode not in {"in-container", "out-of-container"}:
        raise SandboxValidationError(f"Unknown isolation_mode: {isolation_mode!r}")
    if isolation_mode == "out-of-container":
        from engine.sandbox.isolated_verifier import grade_submission_isolated  # noqa: PLC0415

        return grade_submission_isolated(
            scenario=scenario,
            submission_kind=submission_kind,
            submission_source=submission_source,
            config=config,
        )
    cfg = config or SandboxConfig()
    if scenario not in _SCENARIO_PACKAGES:
        if is_private_scenario_id(scenario):
            raise SandboxValidationError(
                f"Private scenario {scenario!r} is not supported with isolation_mode='in-container'. "
                "Use isolation_mode='out-of-container'."
            )
        raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
    if submission_kind not in {"spec", "fix"}:
        raise SandboxValidationError(f"Unknown submission_kind: {submission_kind!r}")
    if validate_seed_salt(cfg.seed_salt) is not None:
        raise SandboxValidationError(f"Seed salt rotation is not supported for scenario {scenario!r} in sandbox mode.")
    if (
        not math.isfinite(cfg.timeout_sec)
        or cfg.timeout_sec <= 0
        or not math.isfinite(cfg.cleanup_timeout_sec)
        or cfg.cleanup_timeout_sec <= 0
    ):
        raise SandboxValidationError("timeout_sec and cleanup_timeout_sec must be finite and positive.")

    validated_source = _validate_submission_source(submission_source)
    image = resolve_effective_image(cfg)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")
    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    submission_id = new_submission_id()
    container_name = f"proofrig-grade-{secrets.token_hex(8)}"

    t0 = time.perf_counter()
    with oci_mount_tempdir(prefix="proofrig-stage-") as stage_dir:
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
            cleanup_failed=cleanup_failed,
            submission_id=submission_id,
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
        submission_id=submission_id,
    )


def _build_starter_test_result(
    *,
    scenario: IsolatedScenarioId,
    runtime_name: str,
    image: str,
    container_name: str,
    timed_out: bool,
    cancelled: bool,
    exit_code: int,
    wall_ms: float,
    raw_stdout: str,
    stderr_tail: str,
    stderr_truncated: bool,
    cleanup_failed: bool,
    timeout_sec: float,
) -> SandboxStarterTestResult:
    combined_tail = "\n".join(part for part in (raw_stdout, stderr_tail) if part)[-STDERR_TAIL_CHARS:]
    if cancelled:
        msg = "Sandbox starter unit tests cancelled due to server shutdown."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxStarterTestResult(
            scenario=scenario,
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            output_tail=combined_tail,
            output_truncated=stderr_truncated,
            error=msg,
            cleanup_failed=cleanup_failed,
        )
    if timed_out:
        msg = f"Sandbox starter unit tests exceeded {timeout_sec:.1f}s timeout."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxStarterTestResult(
            scenario=scenario,
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=True,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            output_tail=combined_tail,
            output_truncated=stderr_truncated,
            error=msg,
            cleanup_failed=cleanup_failed,
        )
    if _is_missing_local_image_error(stderr_tail, exit_code=exit_code):
        msg = _missing_image_message(image, runtime_name=runtime_name)
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxStarterTestResult(
            scenario=scenario,
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            output_tail=combined_tail,
            output_truncated=stderr_truncated,
            error=msg,
            cleanup_failed=cleanup_failed,
            image_missing=True,
        )
    tests_ran = parse_unittest_ran_count(stderr_tail)
    if tests_ran is None:
        tests_ran = parse_unittest_ran_count(combined_tail)
    infra_error = exit_code in _OCI_LAUNCH_FAILURE_EXIT_CODES or cleanup_failed
    error_msg: str | None = None
    if exit_code in _OCI_LAUNCH_FAILURE_EXIT_CODES:
        error_msg = f"Container runtime launch failed with exit code {exit_code}."
    if cleanup_failed:
        suffix = f"Failed to confirm removal of container {container_name}."
        error_msg = f"{error_msg} {suffix}".strip() if error_msg else suffix
    passed = exit_code == 0 and not infra_error
    if passed and (tests_ran is None or tests_ran < 1):
        passed = False
        error_msg = f"Starter unit-test runner exited 0 with {tests_ran or 0} tests executed (expected >= 1)."
    return SandboxStarterTestResult(
        scenario=scenario,
        runtime=runtime_name,
        image=image,
        container_name=container_name,
        ok=not infra_error,
        passed=passed,
        timed_out=False,
        exit_code=exit_code,
        wall_time_ms=wall_ms,
        output_tail=combined_tail,
        output_truncated=stderr_truncated,
        error=error_msg,
        cleanup_failed=cleanup_failed,
        tests_ran=tests_ran,
    )


def _is_valid_starter_test_scenario(scenario: str) -> bool:
    if scenario in _SCENARIO_PACKAGES:
        return True
    if not is_private_scenario_id(scenario):
        return False
    from engine.pack import get_scenario_pack_spec  # noqa: PLC0415

    try:
        get_scenario_pack_spec(scenario, allow_private=True)
    except SandboxValidationError:
        return False
    return True


def run_starter_tests_in_sandbox(
    *,
    scenario: IsolatedScenarioId,
    clean_starter_dir: Path,
    target_rel_path: str,
    submission_source: str,
    config: SandboxConfig | None = None,
) -> SandboxStarterTestResult:
    """Run the pristine read-only starter unit tests with only the candidate fix overlaid inside OCI."""
    cfg = config or SandboxConfig()
    if not _is_valid_starter_test_scenario(scenario):
        raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
    if (
        not math.isfinite(cfg.timeout_sec)
        or cfg.timeout_sec <= 0
        or not math.isfinite(cfg.cleanup_timeout_sec)
        or cfg.cleanup_timeout_sec <= 0
    ):
        raise SandboxValidationError("timeout_sec and cleanup_timeout_sec must be finite and positive.")
    rel = Path(target_rel_path)
    if rel.is_absolute() or ".." in rel.parts or len(rel.parts) != 1 or rel.suffix != ".py":
        raise SandboxValidationError(f"Invalid starter target path: {target_rel_path!r}")

    validated_source = _validate_submission_source(submission_source)
    image = resolve_effective_image(cfg)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")
    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    container_name = f"proofrig-utest-{secrets.token_hex(8)}"

    t0 = time.perf_counter()
    with oci_mount_tempdir(prefix="proofrig-utest-stage-") as stage_dir:
        _copy_clean_starter_tree(clean_starter_dir, stage_dir)
        target_path = stage_dir / rel.name
        target_path.write_text(validated_source, encoding="utf-8")
        target_path.chmod(0o644)
        cmd = [
            *_build_base_container_args(
                runtime_bin,
                container_name=container_name,
                stage_dir=stage_dir,
                image=image,
                config=cfg,
                selinux_enforcing=is_selinux_enforcing(),
                run_id=run_id,
            ),
            "python3",
            "-B",
            "-m",
            "unittest",
            "discover",
            "-s",
            "tests",
            "-v",
        ]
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
    return _build_starter_test_result(
        scenario=scenario,
        runtime_name=runtime_name,
        image=image,
        container_name=container_name,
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
