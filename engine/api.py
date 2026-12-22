"""Local ProofRig Grader HTTP API serving real starter repos and offline OCI grading."""

from __future__ import annotations

import argparse
import contextlib
import gzip
import importlib
import io
import json
import sys
import tarfile
import tempfile
import threading
from dataclasses import asdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlparse

from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    DEFAULT_TIMEOUT_SEC,
    SandboxConfig,
    SandboxError,
    SandboxValidationError,
    ScenarioId,
    SubmissionKind,
    available_scenarios,
    detect_runtime,
    grade_submission_in_sandbox,
)

MAX_HTTP_BODY_BYTES = 512 * 1024
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8787
MAX_CONCURRENT_CONTAINERS = 2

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


def normalize_scenario_id(raw: str) -> ScenarioId:
    """Normalize `PR-01`/`pr-01`/`pr01` to canonical scenario ID."""
    key = raw.strip().lower()
    if key not in _SCENARIO_ALIASES:
        raise SandboxValidationError(f"Unknown scenario: {raw!r}")
    return _SCENARIO_ALIASES[key]


def build_starter_tar_gz(scenario: ScenarioId) -> bytes:
    """Export a real runnable starter repository and pack it as a deterministic `.tar.gz`."""
    starter_mod = importlib.import_module(_STARTER_MODULES[scenario])
    export_fn = starter_mod.export_starter_repo

    with tempfile.TemporaryDirectory(prefix=f"proofrig-pack-{scenario}-") as tmpdir:
        repo_dir = Path(tmpdir) / f"proofrig-{scenario}-starter"
        export_fn(repo_dir)

        verify_fn = getattr(starter_mod, "verify_zero_leakage", None)
        if callable(verify_fn):
            verify_fn(repo_dir)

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


def _parse_grade_payload(raw_bytes: bytes) -> tuple[ScenarioId, SubmissionKind, str, str]:
    try:
        body = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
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

    scenario = normalize_scenario_id(raw_scenario)
    return scenario, cast(SubmissionKind, raw_kind), raw_source, str(raw_label)[:120]


class _BacklogApiServer(ThreadingHTTPServer):
    request_queue_size = 64


class GraderApiServer:
    """Local HTTP server bridging ProofRig's web UI and CLI to real starter repos and OCI grading."""

    def __init__(
        self,
        *,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        sandbox_config: SandboxConfig | None = None,
        max_concurrency: int = MAX_CONCURRENT_CONTAINERS,
    ) -> None:
        self.host = host
        self.sandbox_config = sandbox_config or SandboxConfig()
        self._sem = threading.Semaphore(max(1, max_concurrency))
        self._fixture_cache: dict[ScenarioId, dict[str, Any]] = {}
        self._cache_lock = threading.Lock()
        api = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                _ = (format, args)

            def _cors_origin(self) -> str | None:
                origin = self.headers.get("Origin", "")
                if origin.startswith(("http://127.0.0.1:", "http://localhost:")):
                    return origin
                return None

            def _send_bytes(
                self,
                status: int,
                body: bytes,
                *,
                content_type: str,
                extra_headers: dict[str, str] | None = None,
            ) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("Connection", "close")
                cors = self._cors_origin()
                if cors is not None:
                    self.send_header("Access-Control-Allow-Origin", cors)
                    self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
                    self.send_header("Access-Control-Allow-Headers", "Content-Type")
                if extra_headers:
                    for key, value in extra_headers.items():
                        self.send_header(key, value)
                self.end_headers()
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    self.wfile.write(body)

            def _send_json(self, status: int, payload: dict[str, Any]) -> None:
                raw = json.dumps(payload).encode("utf-8")
                self._send_bytes(status, raw, content_type="application/json; charset=utf-8")

            def do_OPTIONS(self) -> None:
                self._send_bytes(204, b"", content_type="text/plain")

            def do_GET(self) -> None:
                path = urlparse(self.path).path
                if path == "/api/health":
                    try:
                        runtime_name, _ = detect_runtime(api.sandbox_config.runtime)
                        self._send_json(
                            200,
                            {
                                "ok": True,
                                "executionMode": "container-sandbox",
                                "runtime": runtime_name,
                                "image": api.sandbox_config.image,
                                "scenarios": list(available_scenarios()),
                            },
                        )
                    except (SandboxError, SandboxValidationError) as exc:
                        self._send_json(
                            503,
                            {
                                "ok": False,
                                "executionMode": "container-sandbox",
                                "error": str(exc),
                                "scenarios": list(available_scenarios()),
                            },
                        )
                    return

                if path.startswith("/api/starters/") and path.endswith(".tar.gz"):
                    raw_id = path.removeprefix("/api/starters/").removesuffix(".tar.gz")
                    try:
                        scenario = normalize_scenario_id(raw_id)
                        archive = build_starter_tar_gz(scenario)
                    except (SandboxValidationError, ModuleNotFoundError, AttributeError) as exc:
                        self._send_json(404, {"ok": False, "error": str(exc)})
                        return
                    self._send_bytes(
                        200,
                        archive,
                        content_type="application/gzip",
                        extra_headers={
                            "Content-Disposition": f'attachment; filename="proofrig-{scenario}-starter.tar.gz"'
                        },
                    )
                    return

                if path.startswith("/api/scenarios/") and path.endswith("/fixture"):
                    raw_id = path.removeprefix("/api/scenarios/").removesuffix("/fixture")
                    try:
                        scenario = normalize_scenario_id(raw_id)
                        fixture = api._get_replay_fixture(scenario)
                    except (SandboxValidationError, ModuleNotFoundError, AttributeError) as exc:
                        self._send_json(404, {"ok": False, "error": str(exc)})
                        return
                    self._send_json(200, {"ok": True, "scenario": scenario, "fixture": fixture})
                    return

                self._send_json(404, {"ok": False, "error": "Not found."})

            def _read_bounded_body(self) -> tuple[bytes | None, tuple[int, dict[str, Any]] | None]:
                raw_len = self.headers.get("Content-Length")
                try:
                    length = int(raw_len) if raw_len is not None else -1
                except ValueError:
                    return None, (400, {"ok": False, "error": "Invalid Content-Length header."})
                if length <= 0 or length > MAX_HTTP_BODY_BYTES:
                    status = 411 if raw_len is None else 413
                    return None, (
                        status,
                        {"ok": False, "error": f"Request body must be between 1 and {MAX_HTTP_BODY_BYTES} bytes."},
                    )
                return self.rfile.read(length), None

            def _handle_grade_post(self) -> tuple[int, dict[str, Any]]:
                raw_body, err_resp = self._read_bounded_body()
                if err_resp is not None or raw_body is None:
                    return err_resp or (400, {"ok": False, "error": "Empty request body."})

                try:
                    scenario, kind, source, label = _parse_grade_payload(raw_body)
                except SandboxValidationError as exc:
                    return 400, {"ok": False, "error": str(exc)}

                if not api._sem.acquire(timeout=15.0):
                    return 503, {"ok": False, "error": "Grader container slots are busy. Retry in a few seconds."}
                try:
                    result = grade_submission_in_sandbox(
                        scenario=scenario,
                        submission_kind=kind,
                        submission_source=source,
                        config=api.sandbox_config,
                    )
                except (SandboxValidationError, SandboxError) as exc:
                    code = 400 if isinstance(exc, SandboxValidationError) else 503
                    return code, {"ok": False, "error": str(exc)}
                finally:
                    api._sem.release()

                payload = asdict(result)
                payload["executionMode"] = "container-sandbox"
                payload["label"] = label
                return 200, payload

            def do_POST(self) -> None:
                if urlparse(self.path).path != "/api/grade":
                    self._send_json(404, {"ok": False, "error": "Not found."})
                    return
                status, payload = self._handle_grade_post()
                self._send_json(status, payload)

        self._server = _BacklogApiServer((host, port), Handler)
        self._server.daemon_threads = True
        bound_host, bound_port = self._server.server_address[:2]
        self.port = int(bound_port)
        self.base_url = f"http://{bound_host}:{self.port}"
        self._thread: threading.Thread | None = None

    def _get_replay_fixture(self, scenario: ScenarioId) -> dict[str, Any]:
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

    def start_background(self) -> None:
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self._thread.start()

    def serve_forever(self) -> None:
        self._server.serve_forever()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=3.0)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the local ProofRig offline container grader HTTP API.")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--runtime", choices=("auto", "podman", "docker"), default=None)
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SEC)
    args = parser.parse_args(argv)

    config = SandboxConfig(
        runtime=args.runtime,
        image=args.image,
        timeout_sec=args.timeout,
    )
    server = GraderApiServer(host=args.host, port=args.port, sandbox_config=config)
    sys.stdout.write(f"ProofRig grader API listening on {server.base_url} (Ctrl-C to stop)\n")
    sys.stdout.flush()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
