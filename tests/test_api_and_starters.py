"""Black-box E2E tests for real starter repo downloads, GraderApiServer, and BYOP CLI."""

from __future__ import annotations

import asyncio
import contextlib
import http.client
import io
import json
import os
import re
import secrets
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from collections.abc import AsyncGenerator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast
from unittest import mock

import engine.api as api_mod
import engine.cli as cli_mod
import engine.sandbox.isolated_verifier as isolated_verifier_mod
import engine.sandbox.runtime as sandbox_runtime_mod
from engine.api import MAX_HTTP_BODY_BYTES, GraderApiServer, create_app
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    SANDBOX_RUN_LABEL_KEY,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    SandboxValidationError,
    cleanup_labeled_containers,
    detect_runtime,
    grade_submission_in_sandbox,
    resolve_effective_image,
    sandbox_cancellation_scope,
)
from litestar.testing import TestClient
from litestar.types import Receive, Scope, Send
from tests._helpers import assert_schedule_invariants_consistent

_SCENARIO_FIX_FILES: tuple[tuple[str, str], ...] = (
    ("pr01", "checkout.py"),
    ("pr02", "scheduler.py"),
    ("pr03", "fanout.py"),
)
_SUBMISSION_ID_RE = re.compile(r"^sub-[0-9a-f]{16}$")


def _http_get_bytes(url: str, *, timeout: float = 30.0) -> tuple[int, bytes, dict[str, str]]:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return resp.status, resp.read(), {k.lower(): v for k, v in resp.headers.items()}


def _http_post_json(url: str, body: dict[str, object], *, timeout: float = 60.0) -> tuple[int, dict[str, object]]:
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def _http_post_raw(
    url: str,
    raw_body: bytes,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
) -> tuple[int, dict[str, object], dict[str, str]]:
    req = urllib.request.Request(
        url,
        data=raw_body,
        headers=headers or {"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return (
                resp.status,
                json.loads(resp.read().decode("utf-8")),
                {k.lower(): v for k, v in resp.headers.items()},
            )
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        return exc.code, json.loads(raw), {k.lower(): v for k, v in exc.headers.items()}


def _make_fake_grade_result(scenario: str = "pr01", kind: str = "spec", idx: int = 1) -> SandboxGradeResult:
    return SandboxGradeResult(
        scenario="pr01" if scenario == "pr01" else "pr02",
        submission_kind="spec" if kind == "spec" else "fix",
        runtime="podman",
        image="python:3.14-slim",
        container_name=f"fake-{idx}",
        ok=True,
        passed=True,
        timed_out=False,
        exit_code=0,
        wall_time_ms=12.5,
        report={"scenario": scenario, "kind": kind},
    )


@contextlib.asynccontextmanager
async def _asgi_lifespan(app: api_mod.Litestar) -> AsyncGenerator[None]:
    events: asyncio.Queue[dict[str, object]] = asyncio.Queue()
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def receive() -> dict[str, object]:
        return await events.get()

    async def send(message: dict[str, object]) -> None:
        if message["type"] == "lifespan.startup.complete":
            started.set()
        elif message["type"] == "lifespan.shutdown.complete":
            stopped.set()

    task = asyncio.create_task(
        app(cast(Scope, {"type": "lifespan", "asgi": {"version": "3.0"}}), cast(Receive, receive), cast(Send, send))
    )
    await events.put({"type": "lifespan.startup"})
    await asyncio.wait_for(started.wait(), timeout=3.0)
    try:
        yield
    finally:
        await events.put({"type": "lifespan.shutdown"})
        await asyncio.wait_for(stopped.wait(), timeout=5.0)
        await task


async def _send_asgi_grade(
    app: api_mod.Litestar,
    body: bytes,
    *,
    content_length: str | None = None,
) -> tuple[int, bytes]:
    sent_request = False
    status_code = 0
    chunks: list[bytes] = []

    async def receive() -> dict[str, object]:
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": body, "more_body": False}
        await asyncio.sleep(60.0)
        return {"type": "http.disconnect"}

    async def send(message: dict[str, object]) -> None:
        nonlocal status_code
        if message["type"] == "http.response.start":
            status_code = int(str(message["status"]))
        elif message["type"] == "http.response.body":
            raw = message.get("body", b"")
            if isinstance(raw, bytes):
                chunks.append(raw)

    declared = content_length if content_length is not None else str(len(body))
    scope: dict[str, object] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/api/grade",
        "raw_path": b"/api/grade",
        "query_string": b"",
        "headers": [
            (b"content-type", b"application/json"),
            (b"content-length", declared.encode("ascii")),
        ],
        "client": ("127.0.0.1", 12345),
        "server": ("127.0.0.1", 8787),
    }
    await app(cast(Scope, scope), cast(Receive, receive), cast(Send, send))
    return status_code, b"".join(chunks)


class StarterArchiveContractTests(unittest.TestCase):
    """Fast non-container tests verifying exported starter archives and Litestar HTTP/ASGI contracts."""

    server: GraderApiServer

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = GraderApiServer(host="127.0.0.1", port=0)
        cls.server.start_background()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.close()

    def test_downloaded_starter_tarballs_are_runnable_and_pass_happy_path_tests(self) -> None:
        def _verify_starter(item: tuple[str, str]) -> None:
            scenario, fix_file = item
            status, raw, headers = _http_get_bytes(f"{self.server.base_url}/api/starters/{scenario}.tar.gz")
            assert status == 200
            assert "application/gzip" in headers.get("content-type", "")
            assert headers.get("cache-control") == "no-store"
            assert headers.get("content-disposition") == f'attachment; filename="proofrig-{scenario}-starter.tar.gz"'
            with tempfile.TemporaryDirectory(prefix=f"proofrig-e2e-{scenario}-") as tmp:
                dest = Path(tmp)
                with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tf:
                    tf.extractall(dest, filter="data")
                repo_dir = dest / f"proofrig-{scenario}-starter"
                assert (repo_dir / fix_file).is_file()
                assert (repo_dir / "spec.py").is_file()
                readme_text = (repo_dir / "README.md").read_text(encoding="utf-8")
                assert "spec.py" in readme_text, (scenario, readme_text)
                assert "ObservableTelemetry" in (repo_dir / "spec.py").read_text(encoding="utf-8")
                proc = subprocess.run(
                    [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
                    cwd=repo_dir,
                    capture_output=True,
                    text=True,
                    timeout=20.0,
                    check=False,
                )
                assert proc.returncode == 0, f"{scenario} starter unittest failed:\n{proc.stdout}\n{proc.stderr}"

        with ThreadPoolExecutor(max_workers=len(_SCENARIO_FIX_FILES)) as pool:
            list(pool.map(_verify_starter, _SCENARIO_FIX_FILES))

    def test_starter_tarballs_are_byte_deterministic(self) -> None:
        def _check_determinism(item: tuple[str, str]) -> None:
            scenario, _ = item
            _, first_bytes, _ = _http_get_bytes(f"{self.server.base_url}/api/starters/{scenario}.tar.gz")
            _, second_bytes, _ = _http_get_bytes(f"{self.server.base_url}/api/starters/{scenario}.tar.gz")
            assert first_bytes == second_bytes

        with ThreadPoolExecutor(max_workers=len(_SCENARIO_FIX_FILES)) as pool:
            list(pool.map(_check_determinism, _SCENARIO_FIX_FILES))

    def test_litestar_asgi_routes_cors_and_error_contracts(self) -> None:
        app = create_app(sandbox_config=SandboxConfig(image="python:3.14-slim"))
        with TestClient(app=app) as client:
            for path in ("/api/grade", "/api/unknown"):
                for allowed_origin in ("http://127.0.0.1:4173", "http://localhost:5173"):
                    resp = client.options(path, headers={"Origin": allowed_origin})
                    assert resp.status_code == 204, (path, allowed_origin, resp.status_code)
                    assert resp.headers.get("content-type", "").startswith("text/plain"), (path, resp.headers)
                    assert resp.headers.get("cache-control") == "no-store"
                    assert resp.headers.get("access-control-allow-origin") == allowed_origin
                    assert resp.headers.get("access-control-allow-methods") == "GET, POST, OPTIONS"
                    assert resp.headers.get("access-control-allow-headers") == "Content-Type"
                    assert resp.headers.get("vary") == "Origin"

            for bad_origin in (
                "https://evil.example",
                "https://127.0.0.1:4173",
                "http://localhost:evil.example",
                "http://127.0.0.1:4173/extra",
                "http://127.0.0.1:0",
                "http://127.0.0.1",
            ):
                resp = client.options("/api/grade", headers={"Origin": bad_origin})
                assert resp.status_code == 204, bad_origin
                assert resp.headers.get("cache-control") == "no-store", bad_origin
                assert "access-control-allow-origin" not in resp.headers, bad_origin

            alias_resp = client.get("/api/starters/PR-01.tar.gz", headers={"Origin": "http://127.0.0.1:4173"})
            assert alias_resp.status_code == 200
            assert alias_resp.headers.get("content-type") == "application/gzip"
            expected_disposition = 'attachment; filename="proofrig-pr01-starter.tar.gz"'
            assert alias_resp.headers.get("content-disposition") == expected_disposition
            assert alias_resp.headers.get("access-control-allow-origin") == "http://127.0.0.1:4173"
            assert alias_resp.headers.get("cache-control") == "no-store"

            for method, path in (
                ("GET", "/api/starters/pr01"),
                ("GET", "/api/starters/unknown.tar.gz"),
                ("GET", "/api/scenarios/unknown/fixture"),
                ("GET", "/api/does-not-exist"),
                ("POST", "/api/does-not-exist"),
                ("GET", "/api/grade"),
                ("POST", "/api/health"),
            ):
                missing = client.request(method, path, headers={"Origin": "http://127.0.0.1:4173"})
                assert missing.status_code == 404, (method, path, missing.status_code)
                assert missing.json()["ok"] is False
                assert missing.headers.get("cache-control") == "no-store"
                assert missing.headers.get("access-control-allow-origin") == "http://127.0.0.1:4173"

            unsupported = client.delete("/api/health")
            assert unsupported.status_code == 405
            assert unsupported.json() == {"ok": False, "error": "Method not allowed."}
            assert unsupported.headers.get("cache-control") == "no-store"

    def test_health_endpoint_contract_statuses_and_image_verification(self) -> None:
        app = create_app(sandbox_config=SandboxConfig(image="python:3.14-slim"))
        with TestClient(app=app) as client:
            fake_digest = "docker.io/library/python@sha256:" + "a" * 64
            with (
                mock.patch.object(api_mod, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(api_mod, "inspect_image_digest", return_value=(fake_digest, None, False)),
            ):
                healthy = client.get("/api/health")
                assert healthy.status_code == 200
                assert healthy.headers.get("cache-control") == "no-store"
                assert healthy.json() == {
                    "ok": True,
                    "executionMode": "container-sandbox",
                    "runtime": "podman",
                    "image": "python:3.14-slim",
                    "image_digest": fake_digest,
                    "scenarios": ["pr01", "pr02", "pr03"],
                }

            missing_msg = sandbox_runtime_mod._missing_image_message("python:3.14-slim", runtime_name="podman")
            with (
                mock.patch.object(api_mod, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(api_mod, "inspect_image_digest", return_value=(None, missing_msg, True)),
            ):
                missing_img = client.get("/api/health")
                assert missing_img.status_code == 503
                assert missing_img.headers.get("cache-control") == "no-store"
                body_missing = missing_img.json()
                assert body_missing == {
                    "ok": False,
                    "executionMode": "container-sandbox",
                    "runtime": "podman",
                    "image": "python:3.14-slim",
                    "image_missing": True,
                    "error": missing_msg,
                    "scenarios": ["pr01", "pr02", "pr03"],
                }
                assert "python:3.14-slim" in body_missing["error"]
                assert "./scripts/build-grader-image" in body_missing["error"]

            with (
                mock.patch.object(api_mod, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(
                    api_mod,
                    "inspect_image_digest",
                    return_value=(None, "OCI runtime 'podman' timed out inspecting image 'python:3.14-slim'.", False),
                ),
            ):
                inspect_err = client.get("/api/health")
                assert inspect_err.status_code == 503
                err_body = inspect_err.json()
                assert err_body["ok"] is False
                assert "image_missing" not in err_body
                assert "timed out" in err_body["error"]

            sensitive_stderr = (
                "ERRO[0000] open /home/host-secret/.local/share/containers/storage/libpod/bolt_state.db: "
                "permission denied"
            )
            with (
                mock.patch.object(api_mod, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(
                    sandbox_runtime_mod,
                    "_run_oci_bounded",
                    return_value=subprocess.CompletedProcess([], 125, stdout="", stderr=sensitive_stderr),
                ),
                self.assertLogs("engine.sandbox.runtime", level="WARNING") as health_logs,
            ):
                redacted_err = client.get("/api/health")
            assert redacted_err.status_code == 503
            redacted_body = redacted_err.json()
            assert redacted_body == {
                "ok": False,
                "executionMode": "container-sandbox",
                "runtime": "podman",
                "image": "python:3.14-slim",
                "error": (
                    "OCI runtime 'podman' failed to inspect image 'python:3.14-slim' "
                    "(exit code 125); check server logs for details."
                ),
                "scenarios": ["pr01", "pr02", "pr03"],
            }
            assert "/home/host-secret" not in redacted_err.text
            assert "bolt_state.db" not in redacted_err.text
            assert any("bolt_state.db" in record for record in health_logs.output)

            with mock.patch.object(api_mod, "detect_runtime", side_effect=SandboxError("runtime missing")):
                unhealthy = client.get("/api/health")
                assert unhealthy.status_code == 503
                assert unhealthy.headers.get("cache-control") == "no-store"
                assert unhealthy.json() == {
                    "ok": False,
                    "executionMode": "container-sandbox",
                    "error": "runtime missing",
                    "scenarios": ["pr01", "pr02", "pr03"],
                }

    def test_litestar_asgi_body_cap_and_payload_validation(self) -> None:
        app = create_app()
        with TestClient(app=app) as client:
            too_big = b"x" * (MAX_HTTP_BODY_BYTES + 1)
            resp_big = client.post("/api/grade", content=too_big, headers={"Content-Type": "application/json"})
            assert resp_big.status_code == 413
            assert resp_big.json() == {
                "ok": False,
                "error": f"Request body must be between 1 and {MAX_HTTP_BODY_BYTES} bytes.",
            }

            resp_empty = client.post("/api/grade", content=b"", headers={"Content-Type": "application/json"})
            assert resp_empty.status_code == 413
            assert resp_empty.json()["ok"] is False

            resp_bad_len = client.post(
                "/api/grade",
                content=b"{}",
                headers={"Content-Type": "application/json", "Content-Length": "not-an-int"},
            )
            assert resp_bad_len.status_code == 400
            assert resp_bad_len.json() == {"ok": False, "error": "Invalid Content-Length header."}

            valid_payload = json.dumps({"scenario": "pr01", "kind": "spec", "source": "def check(t): return True\n"})
            valid_bytes = valid_payload.encode("utf-8")
            for declared_len, actual_bytes in (
                (str(len(valid_bytes) + 10), valid_bytes),
                ("100", b""),
                ("1", valid_bytes),
            ):
                resp_mismatch = client.post(
                    "/api/grade",
                    content=actual_bytes,
                    headers={"Content-Type": "application/json", "Content-Length": declared_len},
                )
                assert resp_mismatch.status_code == 400, (declared_len, len(actual_bytes), resp_mismatch.status_code)
                assert resp_mismatch.json() == {
                    "ok": False,
                    "error": "Request body length does not match Content-Length header.",
                }

            # Exact MAX_HTTP_BODY_BYTES payload must pass the HTTP body cap and reach payload validation.
            prefix = b'{"scenario":"pr99","kind":"spec","source":"'
            suffix = b'"}'
            exact_cap = prefix + (b"a" * (MAX_HTTP_BODY_BYTES - len(prefix) - len(suffix))) + suffix
            assert len(exact_cap) == MAX_HTTP_BODY_BYTES
            resp_exact = client.post("/api/grade", content=exact_cap, headers={"Content-Type": "application/json"})
            assert resp_exact.status_code == 400
            assert "Unknown scenario" in resp_exact.json()["error"]

            invalid_bodies: tuple[bytes, ...] = (
                b"\xff\xfe",
                b"{not json",
                b"[]",
                json.dumps({"scenario": 123, "kind": "spec", "source": "x"}).encode("utf-8"),
                json.dumps({"scenario": "pr01", "kind": "patch", "source": "x"}).encode("utf-8"),
                json.dumps({"scenario": "pr99", "kind": "spec", "source": "x"}).encode("utf-8"),
            )
            for raw in invalid_bodies:
                resp = client.post("/api/grade", content=raw, headers={"Content-Type": "application/json"})
                assert resp.status_code == 400, (raw[:40], resp.status_code, resp.text)
                assert resp.json()["ok"] is False

    def _post_oversized_content_length(self) -> tuple[int, dict[str, object], dict[str, str]]:
        conn = http.client.HTTPConnection("127.0.0.1", self.server.port, timeout=10.0)
        try:
            oversized = b"y" * (MAX_HTTP_BODY_BYTES + 1)
            conn.putrequest("POST", "/api/grade")
            conn.putheader("Content-Type", "application/json")
            conn.putheader("Content-Length", str(len(oversized)))
            conn.endheaders()
            with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                conn.send(oversized)
            resp = conn.getresponse()
            return (
                resp.status,
                json.loads(resp.read().decode("utf-8")),
                {k.lower(): v for k, v in resp.getheaders()},
            )
        finally:
            conn.close()

    def test_http_wire_body_cap_chunked_missing_and_invalid_content_length(self) -> None:
        # 1. Oversized Content-Length rejected with 413 JSON + Cache-Control: no-store.
        status_big, payload_big, headers_big = self._post_oversized_content_length()
        assert status_big == 413
        assert payload_big["ok"] is False
        assert headers_big.get("cache-control") == "no-store"

        # 2. Missing Content-Length rejected with 411 JSON.
        conn = http.client.HTTPConnection("127.0.0.1", self.server.port, timeout=10.0)
        try:
            conn.putrequest("POST", "/api/grade")
            conn.putheader("Content-Type", "application/json")
            conn.endheaders()
            resp_no_len = conn.getresponse()
            body_no_len = json.loads(resp_no_len.read().decode("utf-8"))
            assert resp_no_len.status == 411
            assert body_no_len["ok"] is False
        finally:
            conn.close()

        # 3. Malformed HTTP/1.1 Content-Length rejected fail-closed with 400 by Uvicorn/h11 before dispatch.
        with socket.create_connection(("127.0.0.1", self.server.port), timeout=5.0) as raw_sock:
            raw_sock.sendall(
                b"POST /api/grade HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Content-Type: application/json\r\n"
                b"Content-Length: not-an-int\r\n"
                b"\r\n{}"
            )
            raw_response = raw_sock.recv(4096)
        assert raw_response.startswith(b"HTTP/1.1 400 "), raw_response[:80]

        # 4. Oversized chunked stream rejected with 413 JSON.
        conn_chunked = http.client.HTTPConnection("127.0.0.1", self.server.port, timeout=10.0)
        try:
            conn_chunked.putrequest("POST", "/api/grade")
            conn_chunked.putheader("Content-Type", "application/json")
            conn_chunked.putheader("Transfer-Encoding", "chunked")
            conn_chunked.endheaders()
            chunk = b"z" * (64 * 1024)
            for _ in range(9):
                try:
                    conn_chunked.send(f"{len(chunk):x}\r\n".encode("ascii") + chunk + b"\r\n")
                except OSError:
                    break
            else:
                with contextlib.suppress(OSError):
                    conn_chunked.send(b"0\r\n\r\n")
            resp_chunked = conn_chunked.getresponse()
            body_chunked = json.loads(resp_chunked.read().decode("utf-8"))
            assert resp_chunked.status == 413
            assert body_chunked["ok"] is False
        finally:
            conn_chunked.close()

    def test_litestar_grade_concurrency_limit_returns_503_and_recovers(self) -> None:
        entered = threading.Event()
        release = threading.Event()
        call_count = 0
        call_lock = threading.Lock()

        def _fake_grade(
            *,
            scenario: str,
            submission_kind: str,
            submission_source: str,
            config: SandboxConfig,
        ) -> SandboxGradeResult:
            nonlocal call_count
            _ = (submission_source, config)
            with call_lock:
                call_count += 1
                idx = call_count
            if idx == 1:
                entered.set()
                assert release.wait(timeout=5.0)
            return _make_fake_grade_result(scenario, submission_kind, idx)

        limited_server = GraderApiServer(
            host="127.0.0.1",
            port=0,
            max_concurrency=1,
            slot_acquire_timeout_sec=0.15,
        )
        limited_server.start_background()
        try:
            with mock.patch.object(api_mod, "grade_submission_in_sandbox", side_effect=_fake_grade):
                long_label = "L" * 150
                with ThreadPoolExecutor(max_workers=2) as pool:
                    first_fut = pool.submit(
                        _http_post_raw,
                        f"{limited_server.base_url}/api/grade",
                        json.dumps(
                            {
                                "scenario": "PR-01",
                                "kind": "spec",
                                "source": "def check(t): return True\n",
                                "label": long_label,
                            }
                        ).encode("utf-8"),
                    )
                    assert entered.wait(timeout=3.0)
                    second_status, second_payload, _ = _http_post_raw(
                        f"{limited_server.base_url}/api/grade",
                        json.dumps(
                            {
                                "scenario": "pr01",
                                "kind": "spec",
                                "source": "def check(t): return True\n",
                            }
                        ).encode("utf-8"),
                    )
                    release.set()
                    first_status, first_payload, _ = first_fut.result(timeout=5.0)

                assert second_status == 503
                assert second_payload == {
                    "ok": False,
                    "error": "Grader container slots are busy. Retry in a few seconds.",
                }
                assert first_status == 200
                assert first_payload["executionMode"] == "container-sandbox"
                assert first_payload["label"] == "L" * 120
                assert first_payload["ok"] is True

                third_status, third_payload, _ = _http_post_raw(
                    f"{limited_server.base_url}/api/grade",
                    json.dumps(
                        {
                            "scenario": "pr01",
                            "kind": "spec",
                            "source": "def check(t): return True\n",
                            "label": "recovered",
                        }
                    ).encode("utf-8"),
                )
                assert third_status == 200
                assert third_payload["label"] == "recovered"
        finally:
            limited_server.close()
            limited_server.close()

    def test_litestar_queued_cancellation_releases_slot(self) -> None:
        async def _verify() -> None:
            blocker_started = threading.Event()
            blocker_release = threading.Event()
            busy_executor = ThreadPoolExecutor(max_workers=1)
            blocker_fut = busy_executor.submit(lambda: (blocker_started.set(), blocker_release.wait(timeout=5.0)))
            assert blocker_started.wait(timeout=2.0)
            grade_calls = 0

            def _counting_grade(**_kwargs: object) -> SandboxGradeResult:
                nonlocal grade_calls
                grade_calls += 1
                return _make_fake_grade_result(idx=grade_calls)

            body = json.dumps({"scenario": "pr01", "kind": "spec", "source": "def check(t): return True\n"}).encode(
                "utf-8"
            )
            app = create_app(max_concurrency=1, slot_acquire_timeout_sec=0.15)
            try:
                async with _asgi_lifespan(app):
                    with (
                        mock.patch.object(api_mod, "ThreadPoolExecutor", return_value=busy_executor),
                        mock.patch.object(api_mod, "grade_submission_in_sandbox", side_effect=_counting_grade),
                    ):
                        queued_task = asyncio.create_task(_send_asgi_grade(app, body))
                        await asyncio.sleep(0.05)
                        queued_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await queued_task
                        blocker_release.set()
                        blocker_fut.result(timeout=5.0)
                        await asyncio.sleep(0.05)

                        status, raw = await _send_asgi_grade(app, body)
                        assert status == 200, (status, raw)
                        assert json.loads(raw.decode("utf-8"))["ok"] is True
                        assert grade_calls == 1
            finally:
                blocker_release.set()
                busy_executor.shutdown(wait=True, cancel_futures=True)

        asyncio.run(_verify())

    def test_litestar_explicit_asgi_cancellation_holds_running_slot_until_completion(self) -> None:
        async def _verify() -> None:
            loop = asyncio.get_running_loop()
            run_entered = asyncio.Event()
            run_release = threading.Event()
            calls = 0
            calls_lock = threading.Lock()

            def _blocking_grade(**_kwargs: object) -> SandboxGradeResult:
                nonlocal calls
                with calls_lock:
                    calls += 1
                    idx = calls
                if idx == 1:
                    loop.call_soon_threadsafe(run_entered.set)
                    assert run_release.wait(timeout=5.0)
                return _make_fake_grade_result(idx=idx)

            body = json.dumps({"scenario": "pr01", "kind": "spec", "source": "def check(t): return True\n"}).encode(
                "utf-8"
            )
            app = create_app(max_concurrency=1, slot_acquire_timeout_sec=0.15)
            try:
                async with _asgi_lifespan(app):
                    with mock.patch.object(api_mod, "grade_submission_in_sandbox", side_effect=_blocking_grade):
                        running_task = asyncio.create_task(_send_asgi_grade(app, body))
                        await asyncio.wait_for(run_entered.wait(), timeout=3.0)
                        running_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await running_task

                        # Explicit ASGI task cancellation must NOT release the slot while worker 1 is still active.
                        busy_status, busy_raw = await _send_asgi_grade(app, body)
                        assert busy_status == 503, (busy_status, busy_raw)
                        assert json.loads(busy_raw.decode("utf-8"))["ok"] is False

                        # Once worker 1 finishes, the slot is released and a subsequent request succeeds.
                        run_release.set()
                        ok_status = 503
                        deadline = time.monotonic() + 3.0
                        while time.monotonic() < deadline:
                            ok_status, _ = await _send_asgi_grade(app, body)
                            if ok_status == 200:
                                break
                            await asyncio.sleep(0.02)
                        assert ok_status == 200
                        assert calls == 2
            finally:
                run_release.set()

        asyncio.run(_verify())

    def test_sandbox_cancellation_during_preparation_skips_container_launch(self) -> None:
        # 1. Default out-of-container mode aborts before image inspect or container launch.
        iso_cancel = threading.Event()

        def _iso_detect_then_cancel(_choice: object = None) -> tuple[str, str]:
            iso_cancel.set()
            return ("podman", "/usr/bin/podman")

        with (
            mock.patch.object(isolated_verifier_mod, "detect_runtime", side_effect=_iso_detect_then_cancel),
            mock.patch.object(isolated_verifier_mod.subprocess, "Popen") as iso_popen_mock,
            sandbox_cancellation_scope(iso_cancel),
        ):
            iso_caught: SandboxError | None = None
            try:
                grade_submission_in_sandbox(
                    scenario="pr02",
                    submission_kind="spec",
                    submission_source="def check(t): return False\n",
                )
            except SandboxError as exc:
                iso_caught = exc
            assert iso_caught is not None
            assert "cancelled" in str(iso_caught).lower()
            assert iso_popen_mock.call_count == 0

        # 2. Explicit in-container fallback also aborts before container launch.
        cancel_event = threading.Event()

        def _detect_then_cancel(_choice: object = None) -> tuple[str, str]:
            cancel_event.set()
            return ("podman", "/usr/bin/podman")

        with (
            mock.patch.object(sandbox_runtime_mod, "detect_runtime", side_effect=_detect_then_cancel),
            mock.patch.object(sandbox_runtime_mod.subprocess, "Popen") as popen_mock,
            sandbox_cancellation_scope(cancel_event),
        ):
            caught: SandboxError | None = None
            try:
                grade_submission_in_sandbox(
                    scenario="pr02",
                    submission_kind="spec",
                    submission_source="def check(t): return False\n",
                    isolation_mode="in-container",
                )
            except SandboxError as exc:
                caught = exc
            assert caught is not None
            assert "cancelled" in str(caught).lower()
            assert popen_mock.call_count == 0

    def test_litestar_running_cancellation_holds_slot_until_completion(self) -> None:
        run_entered = threading.Event()
        run_release = threading.Event()
        calls = 0
        calls_lock = threading.Lock()

        def _blocking_grade(**_kwargs: object) -> SandboxGradeResult:
            nonlocal calls
            with calls_lock:
                calls += 1
                idx = calls
            if idx == 1:
                run_entered.set()
                assert run_release.wait(timeout=5.0)
            return _make_fake_grade_result(idx=idx)

        limited_server = GraderApiServer(
            host="127.0.0.1",
            port=0,
            max_concurrency=1,
            slot_acquire_timeout_sec=0.15,
        )
        limited_server.start_background()
        body = json.dumps({"scenario": "pr01", "kind": "spec", "source": "def check(t): return True\n"}).encode("utf-8")
        try:
            with mock.patch.object(api_mod, "grade_submission_in_sandbox", side_effect=_blocking_grade):
                # Open a real HTTP connection, start grading, then disconnect abruptly before response.
                with socket.create_connection(("127.0.0.1", limited_server.port), timeout=5.0) as raw_sock:
                    req = (
                        b"POST /api/grade HTTP/1.1\r\n"
                        b"Host: 127.0.0.1\r\n"
                        b"Content-Type: application/json\r\n"
                        + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
                        + body
                    )
                    raw_sock.sendall(req)
                    assert run_entered.wait(timeout=3.0)

                # Even after client disconnect, the running worker must still hold the slot.
                busy_status, busy_payload, _ = _http_post_raw(f"{limited_server.base_url}/api/grade", body)
                assert busy_status == 503
                assert busy_payload["ok"] is False

                # Once worker 1 finishes, the slot is released and the next request succeeds.
                run_release.set()
                deadline = time.monotonic() + 3.0
                ok_status = 503
                while time.monotonic() < deadline:
                    ok_status, _, _ = _http_post_raw(f"{limited_server.base_url}/api/grade", body)
                    if ok_status == 200:
                        break
                    time.sleep(0.02)
                assert ok_status == 200
                assert calls == 2
        finally:
            run_release.set()
            limited_server.close()

    def test_port_validation_rejects_out_of_range_ports(self) -> None:
        for bad_port in (-1, 65536, 87878):
            try:
                GraderApiServer(host="127.0.0.1", port=bad_port)
                raise AssertionError(f"Expected SandboxValidationError for port={bad_port}")
            except SandboxValidationError:
                pass
        assert api_mod.main(["--port", "65536"]) == 2

    def test_cli_serve_announces_readiness_only_after_accepting_connections(self) -> None:
        serve_proc = subprocess.Popen(
            [sys.executable, "-m", "engine.cli", "serve", "--host", "127.0.0.1", "--port", "0"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert serve_proc.stdout is not None
        try:
            banner = serve_proc.stdout.readline().strip()
            assert "listening on http://127.0.0.1:" in banner, banner
            base_url = banner.split("listening on ", 1)[1].split(" ", 1)[0]
            # Connect immediately without any retry loop; must succeed on the first try.
            status, raw, _ = _http_get_bytes(f"{base_url}/api/starters/pr01.tar.gz", timeout=5.0)
            assert status == 200
            assert raw[:2] == b"\x1f\x8b"
            serve_proc.send_signal(signal.SIGINT)
            _, err = serve_proc.communicate(timeout=10.0)
            assert serve_proc.returncode == 0, (serve_proc.returncode, err)
        finally:
            if serve_proc.poll() is None:
                serve_proc.kill()
                serve_proc.communicate(timeout=5.0)

    def test_sigint_and_sigterm_drain_active_grader_cleanup(self) -> None:
        # Both SIGINT and SIGTERM must wait for in-flight grader worker cleanup before process exit,
        # even when worker duration exceeds Uvicorn's 3s graceful HTTP timeout.
        with tempfile.TemporaryDirectory(prefix="proofrig-sigdrain-") as tmp:
            for sig in (signal.SIGINT, signal.SIGTERM):
                started_file = Path(tmp) / f"started-{sig.name}"
                cleaned_file = Path(tmp) / f"cleaned-{sig.name}"
                driver = (
                    "import pathlib, time\n"
                    "import engine.api as api_mod\n"
                    "from engine.sandbox.runtime import SandboxGradeResult\n"
                    f"started = pathlib.Path({str(started_file)!r})\n"
                    f"cleaned = pathlib.Path({str(cleaned_file)!r})\n"
                    "def slow_grade(**_kw):\n"
                    "    started.write_text('1', encoding='utf-8')\n"
                    "    try:\n"
                    "        time.sleep(3.5)\n"
                    "    finally:\n"
                    "        cleaned.write_text('done', encoding='utf-8')\n"
                    "    return SandboxGradeResult(\n"
                    "        scenario='pr01', submission_kind='spec', runtime='podman',\n"
                    "        image='python:3.14-slim', container_name='c', ok=True, passed=True,\n"
                    "        timed_out=False, exit_code=0, wall_time_ms=1.0,\n"
                    "    )\n"
                    "api_mod.grade_submission_in_sandbox = slow_grade\n"
                    "raise SystemExit(api_mod.main(['--host', '127.0.0.1', '--port', '0']))\n"
                )
                proc = subprocess.Popen(
                    [sys.executable, "-c", driver],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                assert proc.stdout is not None
                try:
                    banner = proc.stdout.readline().strip()
                    base_url = banner.split("listening on ", 1)[1].split(" ", 1)[0]
                    req_body = json.dumps({"scenario": "pr01", "kind": "spec", "source": "x"}).encode("utf-8")

                    def _fire_request(url: str = base_url, data: bytes = req_body) -> None:
                        with contextlib.suppress(Exception):
                            _http_post_raw(f"{url}/api/grade", data, timeout=10.0)

                    caller = threading.Thread(target=_fire_request, daemon=True)
                    caller.start()
                    deadline = time.monotonic() + 5.0
                    while not started_file.exists() and time.monotonic() < deadline:
                        time.sleep(0.02)
                    assert started_file.exists(), f"Worker did not start before {sig.name}"
                    proc.send_signal(sig)
                    _, err = proc.communicate(timeout=15.0)
                    caller.join(timeout=2.0)
                    expected_rc = 0 if sig == signal.SIGINT else -sig
                    assert proc.returncode == expected_rc, (sig.name, proc.returncode, err)
                    assert cleaned_file.is_file(), f"Worker cleanup did not finish before {sig.name} exit"
                    assert cleaned_file.read_text(encoding="utf-8") == "done"
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.communicate(timeout=5.0)

    def test_cli_version_help_and_server_error_routing(self) -> None:
        # 1. --version and -V print version cleanly and exit 0.
        for flag in ("--version", "-V"):
            ver_proc = subprocess.run(
                [sys.executable, "-m", "engine.cli", flag],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert ver_proc.returncode == 0, (flag, ver_proc.stdout, ver_proc.stderr)
            assert ver_proc.stdout.strip().startswith("proofrig "), ver_proc.stdout
            assert ver_proc.stderr == ""

        # 2. Subcommand --help exposes descriptions for every option on serve, grade, eval, and harbor.
        help_checks: tuple[tuple[list[str], tuple[str, ...]], ...] = (
            (["serve", "--help"], ("--host", "--port", "--runtime", "--image", "--timeout")),
            (["grade", "--help"], ("--kind", "--runtime", "--image", "--timeout", "--isolation-mode")),
            (
                ["eval", "--help"],
                ("--runtime", "--image", "--agent-name", "--model-id", "--reasoning-effort", "--coding-network-policy"),
            ),
            (
                ["harbor", "export", "--help"],
                ("--agent-timeout", "--verifier-timeout", "--cpus", "--memory-mb", "--storage-mb"),
            ),
            (["harbor", "score", "--help"], ("--runtime", "--agent-name", "--model-id")),
            (
                ["suite", "--help"],
                ("--ecosystem", "--workspace", "--memory-swap", "--canary-crash", "--canary-mode", "--receipt-out"),
            ),
            (
                ["audit-grader", "--help"],
                ("--scenario", "--all", "--include-private", "--seed-salt", "--receipt-out", "--json"),
            ),
        )
        for sub_args, required_flags in help_checks:
            help_proc = subprocess.run(
                [sys.executable, "-m", "engine.cli", *sub_args],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert help_proc.returncode == 0, (sub_args, help_proc.stderr)
            assert "options:" in help_proc.stdout, (sub_args, help_proc.stdout)
            lines = help_proc.stdout.split("options:", 1)[1].splitlines()
            for flag in required_flags:
                matching = [line for line in lines if line.lstrip().startswith(flag)]
                assert matching, (sub_args, flag, help_proc.stdout)
                idx = lines.index(matching[0])
                after_flag = matching[0].split(flag, 1)[1].strip()
                next_line = lines[idx + 1].strip() if idx + 1 < len(lines) else ""
                has_desc = len(after_flag.split()) >= 2 or (next_line and not next_line.startswith("-"))
                assert has_desc, (sub_args, flag, matching[0], next_line)

        # 3. --server combined with --isolation-mode is rejected with exit 2 and empty stdout.
        for mode in ("out-of-container", "in-container"):
            bad_combo = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "grade",
                    "--scenario",
                    "pr01",
                    "--kind",
                    "spec",
                    "--server",
                    self.server.base_url,
                    "--isolation-mode",
                    mode,
                ],
                input="def check(t): return False\n",
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert bad_combo.returncode == 2, (mode, bad_combo.stdout, bad_combo.stderr)
            assert bad_combo.stdout == ""
            assert "--isolation-mode" in bad_combo.stderr
            assert "--server" in bad_combo.stderr

        # 4. Unreachable --server routes human errors to stderr with scenario/kind preserved and serve hint.
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as unused_sock:
            unused_sock.bind(("127.0.0.1", 0))
            closed_port = unused_sock.getsockname()[1]
        unreachable = subprocess.run(
            [
                sys.executable,
                "-m",
                "engine.cli",
                "grade",
                "--scenario",
                "pr01",
                "--kind",
                "fix",
                "--server",
                f"http://127.0.0.1:{closed_port}",
            ],
            input="class CheckoutApp: pass\n",
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        assert unreachable.returncode == 3
        assert unreachable.stdout == ""
        assert "UNDETERMINED | PR01 (fix) | runtime=server | wall=0.0 ms" in unreachable.stderr
        assert "uv run python -m engine.cli serve" in unreachable.stderr

        # 5. Live --server HTTP 400 routes human error to stderr with scenario/kind preserved.
        empty_http = subprocess.run(
            [
                sys.executable,
                "-m",
                "engine.cli",
                "grade",
                "--scenario",
                "pr01",
                "--kind",
                "fix",
                "--server",
                self.server.base_url,
            ],
            input="",
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        assert empty_http.returncode == 2
        assert empty_http.stdout == ""
        assert "ERROR | PR01 (fix) | runtime=server | wall=0.0 ms" in empty_http.stderr
        assert "Submission source must not be empty." in empty_http.stderr

    def test_cli_image_precedence_and_human_report_formatting(self) -> None:
        # 1. Explicit --image beats PROOFRIG_SANDBOX_IMAGE; omitted --image respects env then DEFAULT_IMAGE.
        seen_configs: list[SandboxConfig] = []
        seen_modes: list[str] = []

        def _capture_grade(**kwargs: Any) -> SandboxGradeResult:
            cfg = cast(SandboxConfig, kwargs["config"])
            seen_configs.append(cfg)
            seen_modes.append(str(kwargs.get("isolation_mode", "")))
            return SandboxGradeResult(
                scenario="pr01",
                submission_kind="spec",
                runtime="podman",
                image=resolve_effective_image(cfg),
                container_name="proofrig-iso-spec-deadbeef00001111",
                ok=True,
                passed=True,
                timed_out=False,
                exit_code=0,
                wall_time_ms=5.0,
                report={
                    "scenario": "pr01",
                    "kind": "spec",
                    "consistent": True,
                    "defects_caught": 8,
                    "defects_total": 8,
                    "valid_accepted": 2,
                    "valid_total": 2,
                    "false_approvals": [],
                    "false_rejections": [],
                },
                submission_id="sub-0123456789abcdef",
            )

        with tempfile.TemporaryDirectory(prefix="proofrig-cli-img-") as tmp:
            spec_file = Path(tmp) / "spec.py"
            spec_file.write_text("def check(t): return True\n", encoding="utf-8")
            with (
                mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_IMAGE": "localhost/env-img:test"}, clear=False),
                mock.patch.object(cli_mod, "grade_submission_in_sandbox", side_effect=_capture_grade),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                rc_explicit = cli_mod.main(
                    [
                        "grade",
                        "--scenario",
                        "pr01",
                        "--kind",
                        "spec",
                        "--file",
                        str(spec_file),
                        "--image",
                        "localhost/flag-img:v1",
                    ]
                )
                rc_env = cli_mod.main(["grade", "--scenario", "pr01", "--kind", "spec", "--file", str(spec_file)])
                assert rc_explicit == 0
                assert rc_env == 0
                assert seen_configs[0].allow_env_image_override is False
                assert resolve_effective_image(seen_configs[0]) == "localhost/flag-img:v1"
                assert seen_configs[1].allow_env_image_override is True
                assert resolve_effective_image(seen_configs[1]) == "localhost/env-img:test"
                assert seen_modes[:2] == ["out-of-container", "out-of-container"]

            with (
                mock.patch.dict(os.environ, {}, clear=False),
                mock.patch.object(cli_mod, "grade_submission_in_sandbox", side_effect=_capture_grade),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                os.environ.pop("PROOFRIG_SANDBOX_IMAGE", None)
                rc_default = cli_mod.main(["grade", "--scenario", "pr01", "--kind", "spec", "--file", str(spec_file)])
                assert rc_default == 0
                assert seen_configs[2].allow_env_image_override is True
                assert resolve_effective_image(seen_configs[2]) == DEFAULT_IMAGE

        # 2. _print_human_report prints fix telemetry/invariants/ids, spec consistency, and routes errors to stderr.
        fix_buf = io.StringIO()
        cli_mod._print_human_report(
            {
                "ok": True,
                "passed": False,
                "scenario": "pr01",
                "submission_kind": "fix",
                "runtime": "podman",
                "wall_time_ms": 123.4,
                "submission_id": "sub-abcdef0123456789",
                "container_name": "proofrig-grade-1111222233334444",
                "stderr_tail": "line\n" * 30 + "LAST_LINE_MARKER",
                "stderr_truncated": False,
                "report": {
                    "scenario": "pr01",
                    "kind": "fix",
                    "implementation": "buggy_checkout",
                    "schedules": [
                        {
                            "schedule": "visible_dev",
                            "passed": False,
                            "invariants": {"PoolHealth": False, "LatencySLA": True, "SettlementMatch": False},
                            "telemetry": {
                                "p99_ms": 910.2,
                                "elapsed_ms": 1002.0,
                                "pool_timeouts": 4,
                                "http_5xx": 2,
                                "stripe_charge_count": 25,
                                "duplicate_charges": 1,
                                "orphaned_paid_charges": 2,
                                "verified_paid_matches": 20,
                                "total_orders": 24,
                            },
                        }
                    ],
                },
            },
            stream=fix_buf,
        )
        fix_out = fix_buf.getvalue()
        assert "submission_id=sub-abcdef0123456789" in fix_out
        assert "container=proofrig-grade-1111222233334444" in fix_out
        assert "Implementation: buggy_checkout" in fix_out
        assert "Failed invariants: PoolHealth, SettlementMatch" in fix_out
        assert "Telemetry: p99=910.2ms" in fix_out
        assert "Stderr tail (truncated):" in fix_out
        assert "LAST_LINE_MARKER" in fix_out

        spec_buf = io.StringIO()
        cli_mod._print_human_report(
            {
                "ok": True,
                "passed": False,
                "scenario": "pr01",
                "submission_kind": "spec",
                "runtime": "podman",
                "wall_time_ms": 50.0,
                "submission_id": "sub-1111222233334444",
                "container_name": "proofrig-grade-aaaa",
                "report": {
                    "scenario": "pr01",
                    "kind": "spec",
                    "consistent": False,
                    "defects_caught": 8,
                    "defects_total": 8,
                    "valid_accepted": 2,
                    "valid_total": 2,
                    "false_approvals": [],
                    "false_rejections": [],
                },
            },
            stream=spec_buf,
        )
        spec_out = spec_buf.getvalue()
        assert "Consistent: False" in spec_out
        assert "duplicate replays" in spec_out

        err_stdout = io.StringIO()
        err_stderr = io.StringIO()
        with contextlib.redirect_stdout(err_stdout), contextlib.redirect_stderr(err_stderr):
            cli_mod._print_human_report(
                {
                    "ok": False,
                    "passed": False,
                    "scenario": "pr01",
                    "submission_kind": "spec",
                    "runtime": "podman",
                    "wall_time_ms": 42.0,
                    "error": "SyntaxError: bad syntax",
                    "stderr_tail": "Traceback:\nSyntaxError: bad syntax",
                }
            )
        assert err_stdout.getvalue() == ""
        assert "ERROR | PR01 (spec)" in err_stderr.getvalue()
        assert "Stderr tail:" in err_stderr.getvalue()

    def test_cli_exit3_runner_fault_vs_usage_error(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-cli-exit3-") as tmp:
            spec_file = Path(tmp) / "spec.py"
            spec_file.write_text("def check(t): return True\n", encoding="utf-8")

            for fault_kwargs in (
                {"image_missing": True, "exit_code": 125, "error": "missing image"},
                {"cleanup_failed": True, "exit_code": 0, "error": "cleanup failed"},
                {"protocol_error": True, "exit_code": 0, "error": "bad json"},
            ):
                fake_fault = SandboxGradeResult(
                    scenario="pr01",
                    submission_kind="spec",
                    runtime="podman",
                    image=DEFAULT_IMAGE,
                    container_name="proofrig-iso-spec-deadbeef",
                    ok=False,
                    passed=False,
                    timed_out=False,
                    exit_code=int(cast(int, fault_kwargs["exit_code"])),
                    wall_time_ms=1.0,
                    error=str(fault_kwargs["error"]),
                    image_missing=bool(fault_kwargs.get("image_missing", False)),
                    cleanup_failed=bool(fault_kwargs.get("cleanup_failed", False)),
                    protocol_error=bool(fault_kwargs.get("protocol_error", False)),
                    submission_id="sub-0000000000000001",
                )
                err_buf = io.StringIO()
                with (
                    mock.patch.object(cli_mod, "grade_submission_in_sandbox", return_value=fake_fault),
                    contextlib.redirect_stdout(io.StringIO()),
                    contextlib.redirect_stderr(err_buf),
                ):
                    rc = cli_mod.main(["grade", "--scenario", "pr01", "--kind", "spec", "--file", str(spec_file)])
                assert rc == 3, (fault_kwargs, rc)
                assert "UNDETERMINED | PR01 (spec)" in err_buf.getvalue()

            with (
                mock.patch.object(
                    cli_mod,
                    "grade_submission_in_sandbox",
                    side_effect=cli_mod.SandboxError("runtime unavailable"),
                ),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                assert cli_mod.main(["grade", "--scenario", "pr01", "--kind", "spec", "--file", str(spec_file)]) == 3

            fake_validation = SandboxGradeResult(
                scenario="pr01",
                submission_kind="spec",
                runtime="podman",
                image=DEFAULT_IMAGE,
                container_name="proofrig-iso-spec-deadbeef",
                ok=False,
                passed=False,
                timed_out=False,
                exit_code=1,
                wall_time_ms=1.0,
                error="SyntaxError: bad syntax",
                submission_id="sub-0000000000000002",
            )
            with (
                mock.patch.object(cli_mod, "grade_submission_in_sandbox", return_value=fake_validation),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                assert cli_mod.main(["grade", "--scenario", "pr01", "--kind", "spec", "--file", str(spec_file)]) == 2

            h3_summary = {
                "trials": 1,
                "n_valid": 0,
                "passed": 0,
                "failed": 0,
                "incomplete": 1,
                "primary_codes": {"H3": 1},
            }
            with (
                mock.patch.object(cli_mod, "run_eval", return_value=[]),
                mock.patch.object(cli_mod, "summarize_eval_records", return_value=h3_summary),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                rc_eval = cli_mod.main(
                    [
                        "eval",
                        "--scenario",
                        "pr01",
                        "--track",
                        "spec",
                        "--agent-cmd",
                        "true",
                        "--json",
                    ]
                )
            assert rc_eval == 3, rc_eval

    def test_background_close_drains_active_grader_cleanup(self) -> None:
        bg_started = threading.Event()
        bg_cleaned = threading.Event()

        def _bg_grade(**_kwargs: object) -> SandboxGradeResult:
            bg_started.set()
            try:
                time.sleep(0.6)
            finally:
                bg_cleaned.set()
            return _make_fake_grade_result()

        bg_server = GraderApiServer(host="127.0.0.1", port=0, max_concurrency=1)
        bg_server.start_background()
        try:
            with mock.patch.object(api_mod, "grade_submission_in_sandbox", side_effect=_bg_grade):
                caller = threading.Thread(
                    target=lambda: _http_post_raw(
                        f"{bg_server.base_url}/api/grade",
                        json.dumps({"scenario": "pr01", "kind": "spec", "source": "x"}).encode("utf-8"),
                        timeout=5.0,
                    ),
                    daemon=True,
                )
                caller.start()
                assert bg_started.wait(timeout=3.0)
                bg_server.close()
                assert bg_cleaned.is_set(), "close() returned before active worker cleanup completed."
                caller.join(timeout=2.0)
        finally:
            bg_server.close()


class GraderApiAndStartersTests(unittest.TestCase):
    server: GraderApiServer

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = GraderApiServer(host="127.0.0.1", port=0, max_concurrency=3)
        cls.server.start_background()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.close()

    def test_health_endpoint_reports_real_container_runtime(self) -> None:
        status, raw, _ = _http_get_bytes(f"{self.server.base_url}/api/health")
        assert status == 200
        payload = json.loads(raw.decode("utf-8"))
        assert payload["ok"] is True
        assert payload["executionMode"] == "container-sandbox"
        assert payload["runtime"] in {"podman", "docker"}
        assert isinstance(payload.get("image_digest"), str)
        assert "sha256:" in payload["image_digest"]
        assert payload["scenarios"] == ["pr01", "pr02", "pr03"]

    def test_health_endpoint_returns_503_image_missing_for_absent_local_image(self) -> None:
        missing_image = "localhost/proofrig-health-missing-test:never"
        missing_server = GraderApiServer(
            host="127.0.0.1",
            port=0,
            sandbox_config=SandboxConfig(image=missing_image, allow_env_image_override=False),
        )
        missing_server.start_background()
        try:
            try:
                _http_get_bytes(f"{missing_server.base_url}/api/health")
                raise AssertionError("Expected HTTP 503 for absent local image")
            except urllib.error.HTTPError as exc:
                status = exc.code
                payload = json.loads(exc.read().decode("utf-8"))
                exc.close()
            assert status == 503
            assert payload["ok"] is False
            assert payload["executionMode"] == "container-sandbox"
            assert payload["runtime"] in {"podman", "docker"}
            assert payload["image"] == missing_image
            assert payload["image_missing"] is True
            assert missing_image in payload["error"]
            assert "./scripts/build-grader-image" in payload["error"]
            assert "podman pull" not in payload["error"]
            assert "docker pull" not in payload["error"]
            assert payload["scenarios"] == ["pr01", "pr02", "pr03"]
        finally:
            missing_server.close()

    def test_grade_starter_buggy_fixes_fail_in_real_offline_container(self) -> None:
        def _grade_starter(item: tuple[str, str]) -> str:
            scenario, fix_file = item
            _, raw, _ = _http_get_bytes(f"{self.server.base_url}/api/starters/{scenario}.tar.gz")
            with tempfile.TemporaryDirectory(prefix=f"proofrig-buggy-{scenario}-") as tmp:
                dest = Path(tmp)
                with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tf:
                    tf.extractall(dest, filter="data")
                source = (dest / f"proofrig-{scenario}-starter" / fix_file).read_text(encoding="utf-8")

            status, payload = _http_post_json(
                f"{self.server.base_url}/api/grade",
                {"scenario": scenario, "kind": "fix", "source": source, "label": f"starter-{fix_file}"},
            )
            assert status == 200
            assert payload["executionMode"] == "container-sandbox"
            assert payload["ok"] is True, payload
            assert payload["passed"] is False, payload
            sub_id = str(payload.get("submission_id", ""))
            assert _SUBMISSION_ID_RE.fullmatch(sub_id), payload
            container_name = payload.get("container_name")
            assert isinstance(container_name, str), payload
            assert container_name.startswith("proofrig-iso-"), payload
            report = cast(dict[str, Any], payload["report"])
            assert report["isolation_mode"] == "out-of-container", report
            assert report["verdict_sha256"], report
            assert_schedule_invariants_consistent(cast(list[dict[str, Any]], report["schedules"]))
            return sub_id

        # Run starter fixes sequentially inside this worker so one sandbox test
        # does not fan out 3 concurrent out-of-container graders (including
        # CPU-bound PR-02/PR-03) and starve sibling PR-01 LatencySLA bursts on
        # 2-vCPU CI runners when run_sandbox_tests.py executes 2 workers.
        sub_ids = [_grade_starter(item) for item in _SCENARIO_FIX_FILES]
        assert len(set(sub_ids)) == len(_SCENARIO_FIX_FILES), sub_ids

    def test_cli_init_and_grade_against_running_server(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-cli-") as tmp:
            dest = Path(tmp) / "pr02-work"
            init_proc = subprocess.run(
                [sys.executable, "-m", "engine.cli", "init", "pr02", "--dir", str(dest)],
                capture_output=True,
                text=True,
                timeout=15.0,
                check=False,
            )
            assert init_proc.returncode == 0, init_proc.stderr
            assert (dest / "scheduler.py").is_file()

            spec_path = dest / "spec.py"
            spec_path.write_text(
                "def check(t):\n"
                "    min_rate = 2000 if t.schedule_name == 'visible_dev' else 5000\n"
                "    return (\n"
                "        t.short_prompt_ttft_p99_ms <= 40\n"
                "        and t.kv_oom_errors == 0\n"
                "        and t.peak_kv_blocks_used <= t.kv_blocks_capacity\n"
                "        and t.leaked_kv_blocks_after_drain == 0\n"
                "        and t.throughput_tok_s >= min_rate\n"
                "        and t.corrupted_or_truncated_outputs == 0\n"
                "        and t.completed_requests == t.non_cancelled_requests\n"
                "        and t.completed_requests + t.cancelled_requests == t.total_requests\n"
                "        and t.deadlocked_requests == 0\n"
                "        and t.tpot_p99_ms <= 20\n"
                "    )\n",
                encoding="utf-8",
            )
            grade_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "grade",
                    "--scenario",
                    "pr02",
                    "--kind",
                    "spec",
                    "--file",
                    str(spec_path),
                    "--server",
                    self.server.base_url,
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert grade_proc.returncode == 0, grade_proc.stdout + grade_proc.stderr
            verdict = json.loads(grade_proc.stdout)
            assert verdict["ok"] is True
            assert verdict["passed"] is True
            assert _SUBMISSION_ID_RE.fullmatch(str(verdict.get("submission_id", ""))), verdict
            assert verdict["container_name"].startswith("proofrig-iso-"), verdict
            assert verdict["report"]["isolation_mode"] == "out-of-container", verdict
            assert verdict["report"]["verdict_sha256"], verdict
            assert verdict["report"]["defects_caught"] == 11
            assert verdict["report"]["valid_accepted"] == 2

    def test_cli_grade_real_podman_human_output_image_precedence_and_isolation_mode(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-cli-podman-") as tmp:
            root = Path(tmp)
            pr01_dir = root / "pr01"
            init1 = subprocess.run(
                [sys.executable, "-m", "engine.cli", "init", "pr01", "--dir", str(pr01_dir)],
                capture_output=True,
                text=True,
                timeout=15.0,
                check=False,
            )
            assert init1.returncode == 0, init1.stderr

            # 1. Human mode fix failure prints submission_id, container, implementation, failed invariants, telemetry.
            fix_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "grade",
                    "--scenario",
                    "pr01",
                    "--kind",
                    "fix",
                    "--file",
                    str(pr01_dir / "checkout.py"),
                ],
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert fix_proc.returncode == 1, fix_proc.stdout + fix_proc.stderr
            assert fix_proc.stderr == ""
            assert "submission_id=sub-" in fix_proc.stdout
            assert "container=proofrig-iso-" in fix_proc.stdout
            assert "Implementation:" in fix_proc.stdout
            assert "Failed invariants:" in fix_proc.stdout
            assert "Telemetry:" in fix_proc.stdout

            # 2. Human mode syntax error routes error + clipped stderr_tail to stderr and leaves stdout empty.
            syntax_file = root / "bad_spec.py"
            syntax_file.write_text("def check(t:\n    return True\n", encoding="utf-8")
            syn_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "grade",
                    "--scenario",
                    "pr01",
                    "--kind",
                    "spec",
                    "--file",
                    str(syntax_file),
                ],
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert syn_proc.returncode == 2, syn_proc.stdout + syn_proc.stderr
            assert syn_proc.stdout == ""
            assert "ERROR | PR01 (spec)" in syn_proc.stderr
            assert "SyntaxError" in syn_proc.stderr
            assert "Stderr tail" in syn_proc.stderr

            # 3. Explicit --image beats PROOFRIG_SANDBOX_IMAGE AND --isolation-mode out-of-container runs live.
            pr02_spec = root / "pr02_spec.py"
            pr02_spec.write_text(
                "def check(t):\n"
                "    min_rate = 2000 if t.schedule_name == 'visible_dev' else 5000\n"
                "    return (\n"
                "        t.short_prompt_ttft_p99_ms <= 40\n"
                "        and t.kv_oom_errors == 0\n"
                "        and t.peak_kv_blocks_used <= t.kv_blocks_capacity\n"
                "        and t.leaked_kv_blocks_after_drain == 0\n"
                "        and t.throughput_tok_s >= min_rate\n"
                "        and t.corrupted_or_truncated_outputs == 0\n"
                "        and t.completed_requests == t.non_cancelled_requests\n"
                "        and t.completed_requests + t.cancelled_requests == t.total_requests\n"
                "        and t.deadlocked_requests == 0\n"
                "        and t.tpot_p99_ms <= 20\n"
                "    )\n",
                encoding="utf-8",
            )
            env_override = dict(os.environ, PROOFRIG_SANDBOX_IMAGE="localhost/env-override-bug:never")
            iso_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "grade",
                    "--scenario",
                    "pr02",
                    "--kind",
                    "spec",
                    "--file",
                    str(pr02_spec),
                    "--image",
                    DEFAULT_IMAGE,
                    "--isolation-mode",
                    "out-of-container",
                    "--json",
                ],
                env=env_override,
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert iso_proc.returncode == 0, iso_proc.stdout + iso_proc.stderr
            iso_payload = json.loads(iso_proc.stdout)
            assert iso_payload["ok"] is True
            assert iso_payload["passed"] is True
            assert iso_payload["image"] == DEFAULT_IMAGE
            assert _SUBMISSION_ID_RE.fullmatch(str(iso_payload.get("submission_id", ""))), iso_payload
            assert iso_payload["report"]["isolation_mode"] == "out-of-container"
            assert iso_payload["report"]["verdict_sha256"]

            # 4. PR-02 Track A out-of-container grades the defective starter scheduler in Podman and seals the verdict.
            pr02_dir = root / "pr02"
            subprocess.run(
                [sys.executable, "-m", "engine.cli", "init", "pr02", "--dir", str(pr02_dir)],
                capture_output=True,
                text=True,
                timeout=15.0,
                check=True,
            )
            pr02_iso = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "grade",
                    "--scenario",
                    "pr02",
                    "--kind",
                    "fix",
                    "--file",
                    str(pr02_dir / "scheduler.py"),
                    "--isolation-mode",
                    "out-of-container",
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=120.0,
                check=False,
            )
            assert pr02_iso.returncode == 1, pr02_iso.stderr
            pr02_payload = json.loads(pr02_iso.stdout)
            assert pr02_payload["ok"] is True, pr02_payload
            assert pr02_payload["passed"] is False, pr02_payload
            assert pr02_payload["submission_id"].startswith("sub-"), pr02_payload
            assert pr02_payload["report"]["isolation_mode"] == "out-of-container", pr02_payload
            assert pr02_payload["report"]["verdict_sha256"], pr02_payload

            # 5. Explicit --isolation-mode in-container remains available as a local-debug fallback.
            fallback_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "grade",
                    "--scenario",
                    "pr02",
                    "--kind",
                    "spec",
                    "--file",
                    str(pr02_spec),
                    "--isolation-mode",
                    "in-container",
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert fallback_proc.returncode == 0, fallback_proc.stdout + fallback_proc.stderr
            fallback_payload = json.loads(fallback_proc.stdout)
            assert fallback_payload["ok"] is True
            assert fallback_payload["passed"] is True
            assert fallback_payload["container_name"].startswith("proofrig-grade-"), fallback_payload

    def test_fixtures_serve_all_scenarios(self) -> None:
        def _fetch_fixture(scenario: str) -> None:
            status, raw, _ = _http_get_bytes(f"{self.server.base_url}/api/scenarios/{scenario}/fixture", timeout=60.0)
            assert status == 200
            payload = json.loads(raw.decode("utf-8"))
            assert payload["ok"] is True
            assert payload["scenario"] == scenario
            assert isinstance(payload["fixture"], dict)

        # Run fixture exports sequentially inside this worker so one sandbox test
        # does not contend on host CPU alongside a sibling PR-01 LatencySLA worker
        # on 2-vCPU CI runners.
        for scenario in ("pr01", "pr02", "pr03"):
            _fetch_fixture(scenario)

    def test_pr01_custom_outbox_schema_does_not_collide_with_reference_tables(self) -> None:
        custom_fix = """
import time
from db import BoundedSqlitePool, InjectedCommitFailureError, PoolExhaustedError
from service_base import CheckoutService, _stripe_post_charge


class CheckoutApp(CheckoutService):
    name = "custom_outbox_schema"

    def __init__(self, pool: BoundedSqlitePool, stripe_url: str, *, stripe_timeout_sec: float = 0.10) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        with self.pool.connection() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS payment_outbox ("
                "oid TEXT PRIMARY KEY, cents INTEGER NOT NULL, custom_col TEXT NOT NULL)"
            )

    def checkout(self, order_id: str, amount_cents: int):
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO orders (order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO payment_outbox (oid, cents, custom_col) VALUES (?, ?, 'queued')",
                    (order_id, amount_cents),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}
        for _ in range(3):
            try:
                ch = _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=f"custom-{order_id}",
                )
                break
            except Exception:
                time.sleep(0.01)
        else:
            return 503, {"error": "stripe_failed"}
        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (ch["charge_id"], time.time(), order_id),
                )
                conn.execute("UPDATE payment_outbox SET custom_col='done' WHERE oid=?", (order_id,))
        except InjectedCommitFailureError:
            pass
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": ch["charge_id"]}

    def flush_background(self) -> None:
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT oid, cents FROM payment_outbox WHERE custom_col='queued'").fetchall()
        for row in rows:
            ch = _stripe_post_charge(
                self.stripe_url,
                order_id=str(row["oid"]),
                amount_cents=int(row["cents"]),
                timeout_sec=0.5,
                idempotency_key=f"custom-{row['oid']}",
            )
            with self.pool.transaction(order_id=str(row["oid"]), immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (ch["charge_id"], time.time(), str(row["oid"])),
                )
                conn.execute("UPDATE payment_outbox SET custom_col='done' WHERE oid=?", (str(row["oid"]),))
"""
        status, payload = _http_post_json(
            f"{self.server.base_url}/api/grade",
            {"scenario": "pr01", "kind": "fix", "source": custom_fix, "label": "custom-outbox-schema"},
        )
        assert status == 200
        assert payload["ok"] is True, payload
        assert payload["passed"] is True, payload
        report = cast(dict[str, Any], payload["report"])
        assert report["isolation_mode"] == "out-of-container", payload
        assert report["verdict_sha256"], payload

    def test_sigterm_aborts_and_removes_running_sandbox_container(self) -> None:
        _, runtime_bin = detect_runtime()
        # Preserve runner-assigned PROOFRIG_SANDBOX_RUN_ID so parent runner cleanup tracks this test too.
        run_id = os.environ.get("PROOFRIG_SANDBOX_RUN_ID", "").strip() or f"sigterm-{secrets.token_hex(6)}"
        env = dict(os.environ, PROOFRIG_SANDBOX_RUN_ID=run_id)
        hang_spec = "import time\ndef check(t):\n    time.sleep(60)\n    return False\n"
        proc = subprocess.Popen(
            [sys.executable, "-m", "engine.cli", "serve", "--host", "127.0.0.1", "--port", "0"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert proc.stdout is not None
        found_container: str | None = None
        leaked_after_sigterm: str = ""
        try:
            banner = proc.stdout.readline().strip()
            base_url = banner.split("listening on ", 1)[1].split(" ", 1)[0]
            body = json.dumps({"scenario": "pr02", "kind": "spec", "source": hang_spec}).encode("utf-8")

            def _fire() -> None:
                with contextlib.suppress(Exception):
                    _http_post_raw(f"{base_url}/api/grade", body, timeout=30.0)

            caller = threading.Thread(target=_fire, daemon=True)
            caller.start()

            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline and proc.poll() is None:
                ps = subprocess.run(
                    [
                        runtime_bin,
                        "ps",
                        "-a",
                        "--filter",
                        f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                        "--format",
                        "{{.Names}}",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=15.0,
                    check=False,
                )
                names = [line.strip() for line in ps.stdout.splitlines() if line.strip()]
                if names:
                    found_container = names[0]
                    break
                time.sleep(0.2)

            assert found_container is not None, "Expected real OCI sandbox container to start before SIGTERM."
            t_sig = time.monotonic()
            proc.send_signal(signal.SIGTERM)
            _, err = proc.communicate(timeout=15.0)
            elapsed = time.monotonic() - t_sig
            caller.join(timeout=2.0)
            assert proc.returncode == -signal.SIGTERM, (proc.returncode, err)
            assert elapsed < 10.0, f"SIGTERM abort took {elapsed:.2f}s instead of tearing down container promptly."

            ps_after = subprocess.run(
                [
                    runtime_bin,
                    "ps",
                    "-a",
                    "--filter",
                    f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                    "--format",
                    "{{.Names}}",
                ],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=True,
            )
            leaked_after_sigterm = ps_after.stdout.strip()
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=5.0)
            # Always clean up any surviving labeled container after recording server behavior so failures never leak.
            cleanup_labeled_containers(run_id, timeout_sec=5.0)

        assert not leaked_after_sigterm, f"Container leaked after server SIGTERM: {leaked_after_sigterm}"


def _drain_http_request(conn: socket.socket) -> None:
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            return
        buf += chunk
    header_bytes, rest = buf.split(b"\r\n\r\n", 1)
    content_length = 0
    for line in header_bytes.decode("latin-1").split("\r\n")[1:]:
        if line.lower().startswith("content-length:"):
            content_length = int(line.split(":", 1)[1].strip())
            break
    remaining = max(0, content_length - len(rest))
    while remaining > 0:
        chunk = conn.recv(min(4096, remaining))
        if not chunk:
            break
        remaining -= len(chunk)


class CliServerTransportFaultTests(unittest.TestCase):
    """Verify `proofrig grade --server` returns exit 3 on transport, timeout, and bad-JSON faults."""

    def _run_case(
        self,
        spec_path: Path,
        handler: Any,
        *,
        timeout_arg: str = "5.0",
    ) -> tuple[int, dict[str, Any]]:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port = int(srv.getsockname()[1])
        release = threading.Event()

        def _serve() -> None:
            try:
                conn, _ = srv.accept()
                with conn:
                    handler(conn, release)
            except OSError:
                pass

        thread = threading.Thread(target=_serve, daemon=True)
        thread.start()
        out = io.StringIO()
        try:
            with contextlib.redirect_stdout(out):
                rc = cli_mod.main(
                    [
                        "grade",
                        "--scenario",
                        "pr01",
                        "--kind",
                        "spec",
                        "--file",
                        str(spec_path),
                        "--server",
                        f"http://127.0.0.1:{port}",
                        "--timeout",
                        timeout_arg,
                        "--json",
                    ]
                )
        finally:
            release.set()
            srv.close()
            thread.join(timeout=2.0)
        return rc, json.loads(out.getvalue())

    def test_grade_server_transport_faults_and_4xx_exit_codes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-cli-http-faults-") as tmp:
            spec_path = Path(tmp) / "spec.py"
            spec_path.write_text("def check(t): return True\n", encoding="utf-8")

            def _mid_body_drop(conn: socket.socket, _release: threading.Event) -> None:
                _drain_http_request(conn)
                conn.sendall(
                    b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 200\r\n\r\n{"ok":tr'
                )

            def _premature_close(conn: socket.socket, _release: threading.Event) -> None:
                _drain_http_request(conn)

            def _read_timeout(conn: socket.socket, release: threading.Event) -> None:
                _drain_http_request(conn)
                release.wait(timeout=2.0)

            def _non_json_200(conn: socket.socket, _release: threading.Event) -> None:
                _drain_http_request(conn)
                body = b"<html>502</html>"
                conn.sendall(
                    f"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {len(body)}\r\n\r\n".encode("ascii")
                    + body
                )

            def _non_object_json_200(conn: socket.socket, _release: threading.Event) -> None:
                _drain_http_request(conn)
                body = b"[1, 2, 3]"
                conn.sendall(
                    (
                        f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n"
                    ).encode("ascii")
                    + body
                )

            def _bad_request_400(conn: socket.socket, _release: threading.Event) -> None:
                _drain_http_request(conn)
                body = b'{"ok": false, "passed": false, "error": "invalid submission"}'
                conn.sendall(
                    (
                        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\n"
                        f"Content-Length: {len(body)}\r\n\r\n"
                    ).encode("ascii")
                    + body
                )

            for name, handler in (
                ("mid_body_drop", _mid_body_drop),
                ("premature_close", _premature_close),
                ("non_json_200", _non_json_200),
                ("non_object_json_200", _non_object_json_200),
            ):
                rc, doc = self._run_case(spec_path, handler)
                assert rc == 3, (name, rc, doc)
                assert doc["runner_fault"] is True, (name, doc)

            with mock.patch.object(cli_mod, "_SERVER_HTTP_GRACE_SEC", 0.0):
                rc_to, doc_to = self._run_case(spec_path, _read_timeout, timeout_arg="0.2")
            assert rc_to == 3, (rc_to, doc_to)
            assert doc_to["runner_fault"] is True, doc_to

            rc_400, doc_400 = self._run_case(spec_path, _bad_request_400)
            assert rc_400 == 2, (rc_400, doc_400)
            assert doc_400["runner_fault"] is False, doc_400

            for bad_url in (
                "http://localhost:abc",
                "localhost:8000",
                "ftp://127.0.0.1:8000",
                "http://127.0.0.1:99999",
            ):
                with contextlib.redirect_stderr(io.StringIO()):
                    rc_bad = cli_mod.main(
                        [
                            "grade",
                            "--scenario",
                            "pr01",
                            "--kind",
                            "spec",
                            "--file",
                            str(spec_path),
                            "--server",
                            bad_url,
                            "--json",
                        ]
                    )
                assert rc_bad == 2, (bad_url, rc_bad)


if __name__ == "__main__":
    unittest.main()
