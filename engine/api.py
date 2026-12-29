"""Local ProofRig Grader HTTP API serving real starter repos and offline OCI grading."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import gzip
import importlib
import io
import json
import math
import os
import re
import socket
import sys
import tarfile
import tempfile
import threading
from collections.abc import AsyncGenerator, Callable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from typing import Any, Literal, cast, overload
from urllib.parse import urlparse
from weakref import WeakKeyDictionary

import uvicorn
from litestar import Litestar, Request, Response, get, post
from litestar.datastructures import MutableScopeHeaders, State
from litestar.enums import ScopeType
from litestar.exceptions import ClientException, HTTPException, MethodNotAllowedException, NotFoundException
from litestar.middleware import ASGIMiddleware
from litestar.params import FromPath
from litestar.types import ASGIApp, Message, Receive, Scope, Send

from engine.sandbox.runtime import (
    _PRIVATE_SCENARIO_ALIAS_RE,
    DEFAULT_IMAGE,
    DEFAULT_TIMEOUT_SEC,
    MAX_SUBMISSION_BYTES,
    IsolatedScenarioId,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    SandboxValidationError,
    ScenarioId,
    SubmissionKind,
    _missing_image_message,
    available_scenarios,
    detect_runtime,
    grade_submission_in_sandbox,
    inspect_image_digest,
    is_private_scenario_id,
    resolve_effective_image,
    sandbox_cancellation_scope,
)

MAX_HTTP_BODY_BYTES = 512 * 1024
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8787
MAX_CONCURRENT_CONTAINERS = 2
DEFAULT_SLOT_ACQUIRE_TIMEOUT_SEC = 15.0
DEFAULT_MAX_HARBOR_TIMEOUT_SEC = 600.0
DEFAULT_BUSY_RETRY_AFTER_SEC = 5
_SERVER_BACKLOG = 64
_CONTENT_LENGTH_RE = re.compile(r"^-?[0-9]+$")
_ALLOWED_CORS_HOSTS = frozenset({"127.0.0.1", "localhost"})
_API_STATE_KEY = "proofrig_api_state"

_SCENARIO_ALIASES: dict[str, ScenarioId] = {
    "pr01": "pr01",
    "pr-01": "pr01",
    "pr02": "pr02",
    "pr-02": "pr02",
    "pr03": "pr03",
    "pr-03": "pr03",
}

_STARTER_MODULES: dict[ScenarioId, str] = {
    "pr01": "engine.pr01_checkout.starter",
    "pr02": "engine.pr02_llm_batcher.starter",
    "pr03": "engine.pr03_checkpoint_fanout.starter",
}

_GRADER_MODULES: dict[ScenarioId, str] = {
    "pr01": "engine.pr01_checkout.grader",
    "pr02": "engine.pr02_llm_batcher.grader",
    "pr03": "engine.pr03_checkpoint_fanout.grader",
}


class _HttpBodyError(Exception):
    """Internal error carrying an HTTP status code and message for body framing violations."""

    def __init__(self, status_code: int, message: str, *, raw_body: bytes = b"") -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message
        self.raw_body = raw_body


@overload
def normalize_scenario_id(raw: str, *, allow_private: Literal[False] = False) -> ScenarioId: ...


@overload
def normalize_scenario_id(raw: str, *, allow_private: Literal[True]) -> IsolatedScenarioId: ...


@overload
def normalize_scenario_id(raw: str, *, allow_private: bool) -> IsolatedScenarioId: ...


def normalize_scenario_id(raw: str, *, allow_private: bool = False) -> IsolatedScenarioId:
    """Normalize `PR-01`/`pr-01`/`pr01` (and installed private scenarios when requested) to canonical ID."""
    key = raw.strip().lower()
    if key in _SCENARIO_ALIASES:
        return _SCENARIO_ALIASES[key]
    if allow_private:
        match = _PRIVATE_SCENARIO_ALIAS_RE.fullmatch(key)
        if match is not None:
            candidate = f"pr{match.group(1)}"
            if is_private_scenario_id(candidate):
                from engine.pack import get_private_pack_provider  # noqa: PLC0415

                if get_private_pack_provider(candidate) is not None:
                    return candidate
    raise SandboxValidationError(f"Unknown scenario: {raw!r}")


def _require_starter_hooks(
    scenario: IsolatedScenarioId,
    *,
    allow_private: bool = False,
) -> tuple[Callable[[Path], None], Callable[[Path], None]]:
    """Load a scenario starter module and fail closed if export or leakage verification is missing."""
    if scenario in _STARTER_MODULES:
        module_name = _STARTER_MODULES[scenario]
    elif allow_private:
        from engine.pack import get_scenario_pack_spec  # noqa: PLC0415

        module_name = get_scenario_pack_spec(scenario, allow_private=True).starter_module
    else:
        raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
    starter_mod = importlib.import_module(module_name)
    export_fn = getattr(starter_mod, "export_starter_repo", None)
    if not callable(export_fn):
        raise SandboxError(f"Scenario {scenario!r} starter module lacks required export_starter_repo().")
    verify_fn = getattr(starter_mod, "verify_zero_leakage", None)
    if not callable(verify_fn):
        raise SandboxError(f"Scenario {scenario!r} starter module lacks required verify_zero_leakage().")
    return cast(Callable[[Path], None], export_fn), cast(Callable[[Path], None], verify_fn)


def validate_scenario_registry() -> None:
    """Verify every registered scenario exposes both export_starter_repo() and verify_zero_leakage()."""
    for scenario in _STARTER_MODULES:
        _require_starter_hooks(scenario)


def build_starter_tar_gz(scenario: ScenarioId) -> bytes:
    """Export a real runnable starter repository and pack it as a deterministic `.tar.gz`."""
    export_fn, verify_fn = _require_starter_hooks(scenario)

    with tempfile.TemporaryDirectory(prefix=f"proofrig-pack-{scenario}-") as tmpdir:
        repo_dir = Path(tmpdir) / f"proofrig-{scenario}-starter"
        try:
            export_fn(repo_dir)
            verify_fn(repo_dir)
        except AssertionError as exc:
            raise SandboxError(f"Starter leakage verification failed for {scenario!r}: {exc}") from exc

        buf = io.BytesIO()
        with (
            gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz,
            tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tf,
        ):
            for path in sorted(repo_dir.rglob("*")):
                if path.name == "__pycache__" or "__pycache__" in path.parts:
                    continue
                if path.is_symlink():
                    raise SandboxValidationError(f"Starter exporter created unexpected symlink: {path}")
                rel = path.relative_to(repo_dir.parent)
                info = tf.gettarinfo(str(path), arcname=rel.as_posix())
                info.uid = 0
                info.gid = 0
                info.uname = "root"
                info.gname = "root"
                info.mtime = 0
                if path.is_dir():
                    info.mode = 0o755
                    tf.addfile(info)
                elif path.is_file():
                    info.mode = 0o644
                    with path.open("rb") as fh:
                        tf.addfile(info, fh)
        return buf.getvalue()


def _parse_grade_payload(raw_bytes: bytes) -> tuple[IsolatedScenarioId, SubmissionKind, str, str]:
    try:
        body = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as exc:
        raise SandboxValidationError(f"Invalid UTF-8 JSON body: {exc}") from exc

    if not isinstance(body, dict):
        raise SandboxValidationError("JSON body must be an object.")

    raw_scenario = body.get("scenario")
    raw_kind = body.get("kind")
    raw_source = body.get("source")
    raw_label = body.get("label", "")

    if not isinstance(raw_scenario, str) or not isinstance(raw_kind, str) or not isinstance(raw_source, str):
        raise SandboxValidationError("Fields 'scenario', 'kind', and 'source' must be strings.")
    if raw_kind not in {"spec", "fix"}:
        raise SandboxValidationError("Field 'kind' must be 'spec' or 'fix'.")
    try:
        raw_source.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise SandboxValidationError(f"Field 'source' must be valid UTF-8: {exc}") from exc
    full_label = str(raw_label)
    try:
        full_label.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise SandboxValidationError(f"Field 'label' must be valid UTF-8: {exc}") from exc
    label = full_label[:120]

    scenario = normalize_scenario_id(raw_scenario, allow_private=True)
    return scenario, cast(SubmissionKind, raw_kind), raw_source, label


def _allowed_cors_origin(raw_origin: str | None) -> str | None:
    if not raw_origin:
        return None
    parsed = urlparse(raw_origin)
    if parsed.scheme != "http" or parsed.hostname not in _ALLOWED_CORS_HOSTS:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    if port is None or port <= 0:
        return None
    canonical = f"http://{parsed.hostname}:{port}"
    return raw_origin if raw_origin == canonical else None


def _cors_headers_for_origin(raw_origin: str | None) -> dict[str, str]:
    cors_origin = _allowed_cors_origin(raw_origin)
    if cors_origin is None:
        return {}
    return {
        "Access-Control-Allow-Origin": cors_origin,
        "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type",
        "Vary": "Origin",
    }


def _response_headers(request: Request[Any, Any, Any], extra: Mapping[str, str] | None = None) -> dict[str, str]:
    headers: dict[str, str] = {"Cache-Control": "no-store"}
    headers.update(_cors_headers_for_origin(request.headers.get("origin")))
    if extra:
        headers.update(extra)
    return headers


class _LocalhostCorsMiddleware(ASGIMiddleware):
    """Ensure Cache-Control: no-store, OPTIONS text/plain parity, and localhost-only CORS on matched routes."""

    scopes = (ScopeType.HTTP,)

    async def handle(self, scope: Scope, receive: Receive, send: Send, next_app: ASGIApp) -> None:
        raw_origin: str | None = None
        for key, value in scope.get("headers", ()):
            if key.lower() == b"origin":
                raw_origin = value.decode("latin-1")
                break
        cors_headers = _cors_headers_for_origin(raw_origin)
        is_options = scope.get("method") == "OPTIONS"

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableScopeHeaders.from_message(message=message)
                headers["cache-control"] = "no-store"
                if is_options and "content-type" not in headers:
                    headers["content-type"] = "text/plain"
                for key, value in cors_headers.items():
                    headers[key] = value
            await send(message)

        await next_app(scope, receive, send_with_headers)


def _json_response(
    request: Request[Any, Any, Any],
    status_code: int,
    payload: Mapping[str, Any],
    *,
    extra_headers: Mapping[str, str] | None = None,
) -> Response[bytes]:
    return Response(
        content=json.dumps(payload).encode("utf-8"),
        status_code=status_code,
        media_type="application/json; charset=utf-8",
        headers=_response_headers(request, extra_headers),
    )


def _body_size_error_message() -> str:
    return f"Request body must be between 1 and {MAX_HTTP_BODY_BYTES} bytes."


def _has_chunked_transfer_encoding(request: Request[Any, Any, Any]) -> bool:
    for raw_val in request.headers.getall("transfer-encoding", []):
        tokens = [token.strip().lower() for token in raw_val.split(",") if token.strip()]
        if "chunked" in tokens:
            return True
    return False


def _validate_body_framing(request: Request[Any, Any, Any]) -> int | None:
    """Validate Content-Length / Transfer-Encoding headers; return declared length or None for chunked."""
    content_lengths = request.headers.getall("content-length", [])
    if len(content_lengths) > 1:
        raise _HttpBodyError(400, "Invalid Content-Length header.")
    raw_len = content_lengths[0] if content_lengths else None
    is_chunked = _has_chunked_transfer_encoding(request)

    if raw_len is not None and is_chunked:
        raise _HttpBodyError(400, "Cannot send both Content-Length and Transfer-Encoding headers.")

    if raw_len is None:
        if not is_chunked:
            raise _HttpBodyError(411, _body_size_error_message())
        return None

    stripped = raw_len.strip()
    if not _CONTENT_LENGTH_RE.fullmatch(stripped):
        raise _HttpBodyError(400, "Invalid Content-Length header.")
    declared_len = int(stripped)
    if declared_len <= 0 or declared_len > MAX_HTTP_BODY_BYTES:
        raise _HttpBodyError(413, _body_size_error_message())
    return declared_len


async def _read_bounded_body(request: Request[Any, Any, Any]) -> bytes:
    declared_len = _validate_body_framing(request)
    chunks = bytearray()
    try:
        async for chunk in request.stream():
            if len(chunks) + len(chunk) > MAX_HTTP_BODY_BYTES:
                raise _HttpBodyError(413, _body_size_error_message())
            chunks.extend(chunk)
    except ClientException as exc:
        if exc.status_code == 413:
            raise _HttpBodyError(413, _body_size_error_message()) from exc
        raise

    if declared_len is not None and len(chunks) != declared_len:
        raise _HttpBodyError(
            400,
            "Request body length does not match Content-Length header.",
            raw_body=bytes(chunks),
        )
    if not chunks:
        raise _HttpBodyError(413 if declared_len is not None else 411, _body_size_error_message())
    return bytes(chunks)


def _resolve_max_harbor_timeout_sec(explicit: float | None) -> float:
    if explicit is not None:
        if isinstance(explicit, bool) or not isinstance(explicit, (int, float)):
            raise SandboxValidationError(f"max_harbor_timeout_sec must be a finite number >= 5.0, got {explicit!r}.")
        value = float(explicit)
    else:
        raw = os.environ.get("PROOFRIG_HARBOR_MAX_TIMEOUT_SEC")
        if raw is None or not raw.strip():
            return DEFAULT_MAX_HARBOR_TIMEOUT_SEC
        try:
            value = float(raw.strip())
        except ValueError as exc:
            raise SandboxValidationError(f"Invalid PROOFRIG_HARBOR_MAX_TIMEOUT_SEC: {raw!r}") from exc
    if not math.isfinite(value) or value < 5.0:
        raise SandboxValidationError(f"max_harbor_timeout_sec must be a finite number >= 5.0, got {value!r}.")
    return value


def _validate_busy_retry_after_sec(value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)) or value <= 0:
        raise SandboxValidationError(f"busy_retry_after_sec must be a positive finite number, got {value!r}.")
    return float(value)


class _ApiState:
    """Mutable per-application runtime state (fixture cache, bounded grader executor, and concurrency gate)."""

    def __init__(
        self,
        *,
        sandbox_config: SandboxConfig,
        max_concurrency: int,
        slot_acquire_timeout_sec: float = DEFAULT_SLOT_ACQUIRE_TIMEOUT_SEC,
        max_harbor_timeout_sec: float = DEFAULT_MAX_HARBOR_TIMEOUT_SEC,
        busy_retry_after_sec: float = DEFAULT_BUSY_RETRY_AFTER_SEC,
    ) -> None:
        self.sandbox_config = sandbox_config
        self.max_concurrency = max(1, max_concurrency)
        self.slot_acquire_timeout_sec = slot_acquire_timeout_sec
        self.max_harbor_timeout_sec = _resolve_max_harbor_timeout_sec(max_harbor_timeout_sec)
        self.busy_retry_after_sec = _validate_busy_retry_after_sec(busy_retry_after_sec)
        self.shutdown_event = threading.Event()
        self._fixture_cache: dict[ScenarioId, dict[str, Any]] = {}
        self._cache_lock = threading.Lock()
        self._semaphores: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = WeakKeyDictionary()
        self._sem_lock = threading.Lock()
        self._executor_lock = threading.Lock()
        self._executor: ThreadPoolExecutor | None = None
        self._shutdown_started = False

    def get_semaphore(self, loop: asyncio.AbstractEventLoop) -> asyncio.Semaphore:
        with self._sem_lock:
            sem = self._semaphores.get(loop)
            if sem is None:
                sem = asyncio.Semaphore(self.max_concurrency)
                self._semaphores[loop] = sem
            return sem

    def reset_for_startup(self) -> None:
        with self._executor_lock:
            self._shutdown_started = False
            self.shutdown_event.clear()

    def submit_task[T](self, fn: Callable[[], T]) -> Future[T]:
        with self._executor_lock:
            if self._shutdown_started or self.shutdown_event.is_set():
                raise SandboxError("Grader server is shutting down.")
            if self._executor is None:
                self._executor = ThreadPoolExecutor(
                    max_workers=self.max_concurrency,
                    thread_name_prefix="proofrig-grader",
                )
            return self._executor.submit(fn)

    def submit_grade(self, fn: Callable[[], SandboxGradeResult]) -> Future[SandboxGradeResult]:
        return self.submit_task(fn)

    def request_shutdown(self) -> None:
        """Signal active sandboxes to abort cleanly and reject new grading submissions."""
        with self._executor_lock:
            self._shutdown_started = True
            self.shutdown_event.set()

    def shutdown(self) -> None:
        """Abort active sandboxes and wait for every running grading worker to finish cleanup."""
        with self._executor_lock:
            self._shutdown_started = True
            self.shutdown_event.set()
            executor = self._executor
        if executor is not None:
            executor.shutdown(wait=True, cancel_futures=True)
            with self._executor_lock:
                if self._executor is executor:
                    self._executor = None

    def get_replay_fixture(self, scenario: ScenarioId) -> dict[str, Any]:
        with self._cache_lock:
            cached = self._fixture_cache.get(scenario)
            if cached is not None:
                return cached
        grader_mod = importlib.import_module(_GRADER_MODULES[scenario])
        export_fn = getattr(grader_mod, "export_replay_fixture", None)
        if not callable(export_fn):
            raise SandboxValidationError(f"Scenario {scenario!r} does not expose export_replay_fixture().")
        fixture = cast(dict[str, Any], export_fn())
        with self._cache_lock:
            self._fixture_cache[scenario] = fixture
        return fixture


def _get_api_state(request: Request[Any, Any, Any]) -> _ApiState:
    return cast(_ApiState, request.app.state[_API_STATE_KEY])


@get("/api/health")
async def _get_health(request: Request[Any, Any, Any]) -> Response[bytes]:
    api_state = _get_api_state(request)
    scenarios = list(available_scenarios())
    try:
        runtime_name, runtime_bin = await asyncio.to_thread(detect_runtime, api_state.sandbox_config.runtime)
        image = resolve_effective_image(api_state.sandbox_config)
        digest, err_msg, image_missing = await asyncio.to_thread(
            inspect_image_digest,
            image,
            cast(RuntimeKind, runtime_name),
            runtime_bin=runtime_bin,
        )
    except (SandboxError, SandboxValidationError) as exc:
        return _json_response(
            request,
            503,
            {
                "ok": False,
                "executionMode": "container-sandbox",
                "error": str(exc),
                "scenarios": scenarios,
            },
        )
    if image_missing:
        return _json_response(
            request,
            503,
            {
                "ok": False,
                "executionMode": "container-sandbox",
                "runtime": runtime_name,
                "image": image,
                "image_missing": True,
                "error": err_msg or _missing_image_message(image, runtime_name=runtime_name),
                "scenarios": scenarios,
            },
        )
    if digest is None:
        return _json_response(
            request,
            503,
            {
                "ok": False,
                "executionMode": "container-sandbox",
                "runtime": runtime_name,
                "image": image,
                "error": err_msg or f"OCI runtime {runtime_name!r} failed to inspect image {image!r}.",
                "scenarios": scenarios,
            },
        )
    return _json_response(
        request,
        200,
        {
            "ok": True,
            "executionMode": "container-sandbox",
            "runtime": runtime_name,
            "image": image,
            "image_digest": digest,
            "scenarios": scenarios,
        },
    )


@get("/api/starters/{archive_name:str}")
async def _get_starter_archive(request: Request[Any, Any, Any], archive_name: FromPath[str]) -> Response[bytes]:
    if not archive_name.endswith(".tar.gz"):
        return _json_response(request, 404, {"ok": False, "error": "Not found."})
    raw_id = archive_name.removesuffix(".tar.gz")
    try:
        scenario = normalize_scenario_id(raw_id)
        archive = await asyncio.to_thread(build_starter_tar_gz, scenario)
    except (SandboxValidationError, ModuleNotFoundError, AttributeError) as exc:
        return _json_response(request, 404, {"ok": False, "error": str(exc)})
    return Response(
        content=archive,
        status_code=200,
        media_type="application/gzip",
        headers=_response_headers(
            request,
            {"Content-Disposition": f'attachment; filename="proofrig-{scenario}-starter.tar.gz"'},
        ),
    )


@get("/api/scenarios/{raw_id:str}/fixture")
async def _get_scenario_fixture(request: Request[Any, Any, Any], raw_id: FromPath[str]) -> Response[bytes]:
    api_state = _get_api_state(request)
    try:
        scenario = normalize_scenario_id(raw_id)
        fixture = await asyncio.to_thread(api_state.get_replay_fixture, scenario)
    except (SandboxValidationError, ModuleNotFoundError, AttributeError) as exc:
        return _json_response(request, 404, {"ok": False, "error": str(exc)})
    return _json_response(request, 200, {"ok": True, "scenario": scenario, "fixture": fixture})


async def _execute_bounded_grade(
    api_state: _ApiState,
    *,
    scenario: IsolatedScenarioId,
    kind: SubmissionKind,
    source: str,
) -> SandboxGradeResult:
    """Submit a grading job while binding container-slot ownership to the underlying worker future."""
    loop = asyncio.get_running_loop()
    sem = api_state.get_semaphore(loop)
    async with asyncio.timeout(api_state.slot_acquire_timeout_sec):
        await sem.acquire()

    released = False
    release_lock = threading.Lock()

    def _release_slot_once() -> None:
        nonlocal released
        with release_lock:
            if released:
                return
            released = True
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(sem.release)

    def _run_grade() -> SandboxGradeResult:
        with sandbox_cancellation_scope(api_state.shutdown_event):
            return grade_submission_in_sandbox(
                scenario=scenario,
                submission_kind=kind,
                submission_source=source,
                config=api_state.sandbox_config,
            )

    try:
        cf_future = api_state.submit_grade(_run_grade)
    except BaseException:
        _release_slot_once()
        raise

    # Binding release to the underlying concurrent.futures.Future handles both cancellation cases:
    # queued futures cancelled before starting release immediately, while already-running futures
    # keep the slot until container execution and cleanup finish.
    cf_future.add_done_callback(lambda _fut: _release_slot_once())
    return await asyncio.wrap_future(cf_future, loop=loop)


def _private_redaction_patterns(scenario: IsolatedScenarioId) -> list[tuple[re.Pattern[str], str]]:
    from engine.pack import get_private_pack_provider, scenario_implementations  # noqa: PLC0415

    provider = get_private_pack_provider(scenario)
    if provider is None:
        return []
    replacements: dict[str, str] = {}
    for idx, sched_name in enumerate(provider.pack_spec.withheld_schedules, start=1):
        replacements[sched_name] = f"withheld-schedule-{idx}"
    defective, valid = scenario_implementations(scenario)
    for token in (*provider.redaction_tokens, *provider.cheat_scan_tokens, *defective, *valid):
        if token and token not in replacements:
            replacements[token] = "redacted-token"
    # Plain substring replacement (not identifier boundaries) so embedded withheld names
    # inside labels, errors, or stderr traces cannot slip through private HTTP responses.
    return [
        (re.compile(re.escape(token)), replacements[token]) for token in sorted(replacements, key=len, reverse=True)
    ]


def _redact_private_text(text: str, patterns: list[tuple[re.Pattern[str], str]]) -> str:
    redacted = text
    for pat, replacement in patterns:
        redacted = pat.sub(replacement, redacted)
    return redacted


def _redact_private_value(value: Any, patterns: list[tuple[re.Pattern[str], str]]) -> Any:
    if isinstance(value, str):
        return _redact_private_text(value, patterns)
    if isinstance(value, (list, tuple)):
        return [_redact_private_value(item, patterns) for item in value]
    if isinstance(value, dict):
        out: dict[Any, Any] = {}
        for k, v in value.items():
            if k in {"verdict_sha256", "verdict_seal_version"}:
                continue
            redacted_key = _redact_private_text(k, patterns) if isinstance(k, str) else k
            if k == "false_approvals" and isinstance(v, (list, tuple)):
                out[redacted_key] = [f"redacted-defect-{idx}" for idx in range(1, len(v) + 1)]
            elif k == "false_rejections" and isinstance(v, (list, tuple)):
                out[redacted_key] = [f"redacted-valid-{idx}" for idx in range(1, len(v) + 1)]
            elif k == "implementation":
                out[redacted_key] = "redacted-implementation"
            else:
                redacted_val = _redact_private_value(v, patterns)
                if k == "report" and isinstance(redacted_val, dict):
                    redacted_val["report_redacted"] = True
                out[redacted_key] = redacted_val
        return out
    return value


def _redact_private_grade_payload(payload: dict[str, Any], scenario: IsolatedScenarioId) -> dict[str, Any]:
    """Redact all held-out names and strip verdict seals on private grade and Harbor API responses."""
    if not is_private_scenario_id(scenario):
        return payload
    patterns = _private_redaction_patterns(scenario)
    redacted = cast(dict[str, Any], _redact_private_value(payload, patterns))
    redacted["report_redacted"] = True
    return redacted


def _rebuild_private_harbor_summary(
    redacted: dict[str, Any],
    *,
    raw_summary: object,
    scenario: IsolatedScenarioId,
) -> str:
    from engine.adapter_common import extract_schedule_metrics, format_failure_summary, sanitize_text  # noqa: PLC0415

    scenario_id = f"PR-{scenario[2:]}"
    verdict = str(redacted.get("verdict", ""))
    primary_code = str(redacted.get("primary_code", ""))
    track = str(redacted.get("track", "fix"))
    run_record = redacted.get("run_record")
    passed_sched = int(redacted.get("fault_schedules_passed", 0))
    total_sched = int(redacted.get("fault_schedules_total", 0))
    summary_rec: dict[str, Any] = {"primary_code": primary_code, "track": track}

    if isinstance(run_record, Mapping):
        passed_sched, total_sched, _invs, failed_names = extract_schedule_metrics(run_record)
        redacted["failed_schedules"] = failed_names
        summary_rec["tamper_findings"] = run_record.get("tamper_findings")
        summary_rec["verifier_telemetry"] = run_record.get("verifier_telemetry")
        if run_record.get("status") == "incomplete" or primary_code in {"G1", "G2", "G3", "H1", "H2", "H3"}:
            reason = str(run_record.get("incomplete_reason") or "verification incomplete")
            return sanitize_text(f"ProofRig {scenario_id} incomplete ({primary_code}): {reason}")
        if run_record.get("passed") is True and primary_code == "P0":
            unit = "implementations" if track == "spec" else "fault schedules"
            prefix = "spec passed" if track == "spec" else "passed"
            return sanitize_text(f"ProofRig {scenario_id} {prefix} {passed_sched}/{total_sched} {unit} (P0)")
        return sanitize_text(
            format_failure_summary(
                summary_rec,
                scenario_id=scenario_id,
                passed_sched=passed_sched,
                total_sched=total_sched,
                failed_schedules=failed_names,
                include_schedules_word=False,
            )
        )

    failed_list = redacted.get("failed_schedules")
    if isinstance(failed_list, list) and failed_list and primary_code:
        failed_names = (
            [item if item == "inconsistent" else f"redacted-item-{i}" for i, item in enumerate(failed_list, 1)]
            if track == "spec"
            else [str(item) for item in failed_list]
        )
        redacted["failed_schedules"] = failed_names
        raw = format_failure_summary(
            summary_rec,
            scenario_id=scenario_id,
            passed_sched=passed_sched,
            total_sched=total_sched,
            failed_schedules=failed_names,
            include_schedules_word=False,
        )
    elif verdict == "PASS" and primary_code == "P0":
        unit = "implementations" if track == "spec" else "fault schedules"
        prefix = "spec passed" if track == "spec" else "passed"
        raw = f"ProofRig {scenario_id} {prefix} {passed_sched}/{total_sched} {unit} (P0)"
    elif primary_code == "A1":
        raw = f"ProofRig {scenario_id} failed protected starter tests (A1)"
    elif isinstance(raw_summary, str) and raw_summary.endswith("..."):
        state = "incomplete" if verdict == "AMBIGUOUS" else "failed"
        raw = f"ProofRig {scenario_id} {state} ({primary_code}) [redacted]"
    else:
        raw = str(redacted.get("summary", ""))
    return sanitize_text(raw)


def _redact_private_harbor_payload(payload: dict[str, Any], scenario: IsolatedScenarioId) -> dict[str, Any]:
    """Redact held-out names, strip seals, and rebuild summary after redaction on private Harbor responses."""
    if not is_private_scenario_id(scenario):
        return payload
    raw_summary = payload.get("summary")
    redacted = _redact_private_grade_payload(payload, scenario)
    if "summary" in redacted or isinstance(redacted.get("run_record"), Mapping):
        redacted["summary"] = _rebuild_private_harbor_summary(redacted, raw_summary=raw_summary, scenario=scenario)
    return redacted


def _redact_private_error_message(message: str, scenario: IsolatedScenarioId | None) -> str:
    if scenario is None or not is_private_scenario_id(scenario):
        return message
    return _redact_private_text(message, _private_redaction_patterns(scenario))


def _extract_private_scenario_from_body(raw_bytes: bytes) -> IsolatedScenarioId | None:
    try:
        body = json.loads(raw_bytes.decode("utf-8"))
    except UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError:
        return None
    if not isinstance(body, dict):
        return None
    raw_scenario = body.get("scenario")
    if not isinstance(raw_scenario, str):
        return None
    try:
        sid = normalize_scenario_id(raw_scenario, allow_private=True)
    except SandboxValidationError:
        return None
    return sid if is_private_scenario_id(sid) else None


def _grade_error_response(
    request: Request[Any, Any, Any],
    status_code: int,
    message: str,
    scenario: IsolatedScenarioId | None,
    *,
    extra_payload: Mapping[str, Any] | None = None,
    extra_headers: Mapping[str, str] | None = None,
) -> Response[bytes]:
    err_payload: dict[str, Any] = dict(extra_payload) if extra_payload else {}
    err_payload["ok"] = False
    err_payload["error"] = _redact_private_error_message(message, scenario)
    if scenario is not None and is_private_scenario_id(scenario):
        patterns = _private_redaction_patterns(scenario)
        err_payload = cast(dict[str, Any], _redact_private_value(err_payload, patterns))
        err_payload["report_redacted"] = True
    return _json_response(request, status_code, err_payload, extra_headers=extra_headers)


@post("/api/grade")
async def _post_grade(request: Request[Any, Any, Any]) -> Response[bytes]:
    api_state = _get_api_state(request)
    try:
        raw_body = await _read_bounded_body(request)
    except _HttpBodyError as exc:
        private_sid = _extract_private_scenario_from_body(exc.raw_body) if exc.raw_body else None
        return _grade_error_response(request, exc.status_code, exc.message, private_sid)

    try:
        scenario, kind, source, label = _parse_grade_payload(raw_body)
    except SandboxValidationError as exc:
        return _grade_error_response(request, 400, str(exc), _extract_private_scenario_from_body(raw_body))

    try:
        result = await _execute_bounded_grade(api_state, scenario=scenario, kind=kind, source=source)
    except TimeoutError:
        return _grade_error_response(
            request,
            503,
            "Grader container slots are busy. Retry in a few seconds.",
            scenario,
        )
    except (SandboxValidationError, SandboxError) as exc:
        code = 400 if isinstance(exc, SandboxValidationError) else 503
        return _grade_error_response(request, code, str(exc), scenario)

    payload = _redact_private_grade_payload(asdict(result), scenario)
    payload["executionMode"] = "container-sandbox"
    payload["label"] = _redact_private_error_message(label, scenario)
    return _json_response(request, 200, payload)


def _parse_harbor_timeout_sec(raw_timeout: Any, *, max_timeout_sec: float) -> float | None:
    if raw_timeout is None:
        return None
    if not isinstance(raw_timeout, (int, float)) or isinstance(raw_timeout, bool):
        raise SandboxValidationError("Field 'timeout_sec' must be a positive finite number or null.")
    try:
        timeout_float = float(raw_timeout)
    except (OverflowError, ValueError) as exc:
        raise SandboxValidationError("Field 'timeout_sec' must be a positive finite number or null.") from exc
    if not math.isfinite(timeout_float) or timeout_float <= 0.0:
        raise SandboxValidationError("Field 'timeout_sec' must be a positive finite number or null.")
    return min(max_timeout_sec, timeout_float)


def _parse_harbor_score_payload(
    raw_bytes: bytes,
    *,
    max_timeout_sec: float = DEFAULT_MAX_HARBOR_TIMEOUT_SEC,
    allow_private: bool = True,
) -> tuple[IsolatedScenarioId, SubmissionKind, str, str | None, float | None]:
    try:
        body = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError) as exc:
        raise SandboxValidationError(f"Invalid UTF-8 JSON body: {exc}") from exc
    if not isinstance(body, dict):
        raise SandboxValidationError("Request body must be a JSON object.")

    raw_scenario = body.get("scenario")
    if not isinstance(raw_scenario, str) or not raw_scenario.strip():
        raise SandboxValidationError("Field 'scenario' must be a non-empty string.")
    scenario = normalize_scenario_id(raw_scenario, allow_private=allow_private)

    raw_track = body.get("track")
    if not isinstance(raw_track, str) or raw_track.strip().lower() not in {"fix", "spec"}:
        raise SandboxValidationError("Field 'track' must be 'fix' or 'spec'.")
    track = cast(SubmissionKind, raw_track.strip().lower())

    raw_source = body.get("source")
    if not isinstance(raw_source, str) or not raw_source.strip():
        raise SandboxValidationError("Field 'source' must be a non-empty string.")
    try:
        source_bytes = raw_source.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise SandboxValidationError(f"Field 'source' must be valid UTF-8: {exc}") from exc
    if len(source_bytes) > MAX_SUBMISSION_BYTES:
        raise SandboxValidationError(f"Field 'source' exceeds {MAX_SUBMISSION_BYTES} byte limit.")
    if "\x00" in raw_source:
        raise SandboxValidationError("Field 'source' must not contain NUL bytes.")

    raw_sha = body.get("expected_starter_sha256")
    expected_sha: str | None = None
    if raw_sha is not None:
        if not isinstance(raw_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", raw_sha):
            raise SandboxValidationError("Field 'expected_starter_sha256' must be a 64-char hex SHA-256 or null.")
        expected_sha = raw_sha

    timeout_sec = _parse_harbor_timeout_sec(body.get("timeout_sec"), max_timeout_sec=max_timeout_sec)
    return scenario, track, raw_source, expected_sha, timeout_sec


@post("/api/harbor-score")
async def _post_harbor_score(request: Request[Any, Any, Any]) -> Response[bytes]:
    api_state = _get_api_state(request)
    try:
        raw_body = await _read_bounded_body(request)
    except _HttpBodyError as exc:
        private_sid = _extract_private_scenario_from_body(exc.raw_body) if exc.raw_body else None
        return _grade_error_response(request, exc.status_code, exc.message, private_sid)

    try:
        scenario, track, source, expected_sha, timeout_sec = _parse_harbor_score_payload(
            raw_body,
            max_timeout_sec=api_state.max_harbor_timeout_sec,
            allow_private=True,
        )
    except SandboxValidationError as exc:
        return _grade_error_response(request, 400, str(exc), _extract_private_scenario_from_body(raw_body))

    harbor_mod = importlib.import_module("engine.harbor_adapter")
    score_fn = harbor_mod.score_harbor_source_in_sandbox

    loop = asyncio.get_running_loop()
    sem = api_state.get_semaphore(loop)
    try:
        await asyncio.wait_for(sem.acquire(), timeout=api_state.slot_acquire_timeout_sec)
    except TimeoutError:
        retry_after_val: int | float = (
            int(api_state.busy_retry_after_sec)
            if api_state.busy_retry_after_sec.is_integer()
            else api_state.busy_retry_after_sec
        )
        retry_after_header = str(max(1, math.ceil(api_state.busy_retry_after_sec)))
        return _grade_error_response(
            request,
            503,
            (
                f"Grader container slots are busy (max {api_state.max_concurrency} concurrent). "
                f"Retry after {retry_after_val}s."
            ),
            scenario,
            extra_payload={
                "retryable": True,
                "retry_after_sec": retry_after_val,
                "max_concurrency": api_state.max_concurrency,
            },
            extra_headers={"Retry-After": retry_after_header},
        )

    released = False
    release_lock = threading.Lock()

    def _release_slot_once() -> None:
        nonlocal released
        with release_lock:
            if released:
                return
            released = True
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(sem.release)

    def _run_harbor_score() -> dict[str, Any]:
        with sandbox_cancellation_scope(api_state.shutdown_event):
            return score_fn(
                scenario=scenario,
                track=track,
                source=source,
                sandbox_config=api_state.sandbox_config,
                expected_starter_sha256=expected_sha,
                timeout_sec=timeout_sec,
                max_timeout_sec=api_state.max_harbor_timeout_sec,
            )

    try:
        cf_future = api_state.submit_task(_run_harbor_score)
    except BaseException:
        _release_slot_once()
        raise

    cf_future.add_done_callback(lambda _fut: _release_slot_once())
    try:
        result = await asyncio.wrap_future(cf_future, loop=loop)
    except (SandboxValidationError, SandboxError) as exc:
        code = 400 if isinstance(exc, SandboxValidationError) else 503
        return _grade_error_response(request, code, str(exc), scenario)

    return _json_response(request, 200, _redact_private_harbor_payload(result, scenario))


def _handle_http_exception(request: Request[Any, Any, Any], exc: HTTPException) -> Response[bytes] | Response[None]:
    if request.method == "OPTIONS" and isinstance(exc, (NotFoundException, MethodNotAllowedException)):
        return Response(
            content=None,
            status_code=204,
            headers=_response_headers(request, {"Content-Type": "text/plain"}),
        )
    if isinstance(exc, NotFoundException):
        return _json_response(request, 404, {"ok": False, "error": "Not found."})
    if isinstance(exc, MethodNotAllowedException):
        if request.method in {"GET", "POST"}:
            return _json_response(request, 404, {"ok": False, "error": "Not found."})
        return _json_response(request, 405, {"ok": False, "error": "Method not allowed."})
    if exc.status_code == 413:
        return _json_response(request, 413, {"ok": False, "error": _body_size_error_message()})
    return _json_response(request, exc.status_code, {"ok": False, "error": exc.detail or "Request error."})


def _handle_unexpected_exception(request: Request[Any, Any, Any], _exc: Exception) -> Response[bytes]:
    return _json_response(request, 500, {"ok": False, "error": "Internal server error."})


def create_app(
    *,
    sandbox_config: SandboxConfig | None = None,
    max_concurrency: int = MAX_CONCURRENT_CONTAINERS,
    slot_acquire_timeout_sec: float = DEFAULT_SLOT_ACQUIRE_TIMEOUT_SEC,
    max_harbor_timeout_sec: float | None = None,
    busy_retry_after_sec: float = DEFAULT_BUSY_RETRY_AFTER_SEC,
) -> Litestar:
    """Build the Litestar ASGI application for ProofRig's local Grader API."""
    validate_scenario_registry()
    resolved_harbor_timeout = _resolve_max_harbor_timeout_sec(max_harbor_timeout_sec)
    api_state = _ApiState(
        sandbox_config=sandbox_config or SandboxConfig(),
        max_concurrency=max_concurrency,
        slot_acquire_timeout_sec=slot_acquire_timeout_sec,
        max_harbor_timeout_sec=resolved_harbor_timeout,
        busy_retry_after_sec=busy_retry_after_sec,
    )

    @contextlib.asynccontextmanager
    async def _lifespan(_app: Litestar) -> AsyncGenerator[None]:
        api_state.reset_for_startup()
        try:
            yield
        finally:
            await asyncio.to_thread(api_state.shutdown)

    return Litestar(
        route_handlers=[
            _get_health,
            _get_starter_archive,
            _get_scenario_fixture,
            _post_grade,
            _post_harbor_score,
        ],
        middleware=[_LocalhostCorsMiddleware()],
        state=State({_API_STATE_KEY: api_state}),
        lifespan=[_lifespan],
        exception_handlers={
            HTTPException: _handle_http_exception,
            Exception: _handle_unexpected_exception,
        },
        request_max_body_size=MAX_HTTP_BODY_BYTES,
        openapi_config=None,
        logging_config=None,
    )


def _bind_tcp_socket(host: str, port: int) -> tuple[socket.socket, str, int]:
    if not isinstance(port, int) or isinstance(port, bool) or not (0 <= port <= 65535):
        raise SandboxValidationError(f"Port must be an integer between 0 and 65535, got {port!r}.")
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP)
    last_exc: OSError | None = None
    for family, socktype, proto, _canonname, sockaddr in infos:
        sock = socket.socket(family=family, type=socktype, proto=proto)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(sockaddr)
            sock.listen(_SERVER_BACKLOG)
            bound_host, bound_port = sock.getsockname()[:2]
            return sock, str(bound_host), int(bound_port)
        except OSError as exc:
            sock.close()
            last_exc = exc
    if last_exc is not None:
        raise last_exc
    raise OSError(f"Could not bind TCP socket for {host!r}:{port}")


class _ReadyNotifyingUvicornServer(uvicorn.Server):
    """Uvicorn server subclass that announces readiness after startup and aborts active sandboxes on shutdown."""

    def __init__(self, config: uvicorn.Config, *, on_shutdown: Callable[[], None] | None = None) -> None:
        super().__init__(config)
        self._on_ready: Callable[[], None] | None = None
        self._on_shutdown = on_shutdown

    def set_on_ready(self, callback: Callable[[], None] | None) -> None:
        self._on_ready = callback

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        await super().startup(sockets=sockets)
        if self._on_ready is not None:
            self._on_ready()

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        if self._on_shutdown is not None:
            self._on_shutdown()
        await super().shutdown(sockets=sockets)


class GraderApiServer:
    """Local HTTP server bridging ProofRig's web UI and CLI to real starter repos and OCI grading."""

    def __init__(
        self,
        *,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        sandbox_config: SandboxConfig | None = None,
        max_concurrency: int = MAX_CONCURRENT_CONTAINERS,
        slot_acquire_timeout_sec: float = DEFAULT_SLOT_ACQUIRE_TIMEOUT_SEC,
        max_harbor_timeout_sec: float | None = None,
        busy_retry_after_sec: float = DEFAULT_BUSY_RETRY_AFTER_SEC,
    ) -> None:
        self.host = host
        self.sandbox_config = sandbox_config or SandboxConfig()
        self.app = create_app(
            sandbox_config=self.sandbox_config,
            max_concurrency=max_concurrency,
            slot_acquire_timeout_sec=slot_acquire_timeout_sec,
            max_harbor_timeout_sec=max_harbor_timeout_sec,
            busy_retry_after_sec=busy_retry_after_sec,
        )
        self._api_state = cast(_ApiState, self.app.state[_API_STATE_KEY])
        self._socket, bound_host, bound_port = _bind_tcp_socket(host, port)
        self.port = bound_port
        formatted_host = f"[{bound_host}]" if ":" in bound_host else bound_host
        self.base_url = f"http://{formatted_host}:{self.port}"
        config = uvicorn.Config(
            app=self.app,
            host=bound_host,
            port=self.port,
            backlog=_SERVER_BACKLOG,
            log_level="warning",
            access_log=False,
            timeout_graceful_shutdown=3,
        )
        self._uvicorn = _ReadyNotifyingUvicornServer(config, on_shutdown=self._api_state.request_shutdown)
        self._thread: threading.Thread | None = None
        self._start_error: BaseException | None = None
        self._ready_event = threading.Event()
        self._exited_event = threading.Event()
        self._closed = False

    def _run_background(self) -> None:
        try:
            self._uvicorn.run(sockets=[self._socket])
        except BaseException as exc:
            self._start_error = exc
        finally:
            self._exited_event.set()
            self._ready_event.set()

    def start_background(self) -> None:
        if self._closed:
            raise RuntimeError("Cannot start a closed GraderApiServer.")
        if self._thread is not None:
            return
        self._uvicorn.set_on_ready(self._ready_event.set)
        self._thread = threading.Thread(target=self._run_background, daemon=True)
        self._thread.start()
        if not self._ready_event.wait(timeout=10.0):
            self.close()
            raise RuntimeError("Timed out waiting for ProofRig grader API server to start.")
        if self._start_error is not None:
            self.close()
            raise RuntimeError("Failed to start ProofRig grader API server.") from self._start_error
        if not self._uvicorn.started:
            self.close()
            raise RuntimeError("ProofRig grader API server exited before becoming ready.")

    def serve_forever(self, *, on_ready: Callable[[], None] | None = None) -> None:
        if self._closed:
            raise RuntimeError("Cannot serve on a closed GraderApiServer.")
        self._uvicorn.set_on_ready(on_ready)
        self._uvicorn.run(sockets=[self._socket])

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._api_state.request_shutdown()
        self._uvicorn.should_exit = True
        if self._thread is not None:
            self._thread.join(timeout=10.0)
            if self._thread.is_alive():
                self._uvicorn.force_exit = True
                self._thread.join(timeout=5.0)
        self._api_state.shutdown()
        with contextlib.suppress(OSError):
            self._socket.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the local ProofRig offline container grader HTTP API.")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Host interface to bind (default: {DEFAULT_HOST}).")
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help=f"TCP port to listen on; use 0 for an ephemeral port (default: {DEFAULT_PORT}).",
    )
    parser.add_argument(
        "--runtime",
        choices=("auto", "podman", "docker"),
        default=None,
        help="OCI container runtime binary to use ('auto', 'podman', or 'docker').",
    )
    parser.add_argument(
        "--image",
        default=None,
        help=f"Preloaded OCI image reference (overrides PROOFRIG_SANDBOX_IMAGE; default: {DEFAULT_IMAGE}).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SEC,
        help=f"Per-submission container timeout in seconds (default: {DEFAULT_TIMEOUT_SEC:g}).",
    )
    args = parser.parse_args(argv)

    config = SandboxConfig(
        runtime=args.runtime,
        image=args.image if args.image is not None else DEFAULT_IMAGE,
        timeout_sec=args.timeout,
        allow_env_image_override=args.image is None,
    )
    try:
        server = GraderApiServer(host=args.host, port=args.port, sandbox_config=config)
    except (SandboxValidationError, OSError) as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 2

    def _announce_ready() -> None:
        sys.stdout.write(f"ProofRig grader API listening on {server.base_url} (Ctrl-C to stop)\n")
        sys.stdout.flush()

    try:
        server.serve_forever(on_ready=_announce_ready)
    except KeyboardInterrupt:
        pass
    finally:
        server.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
