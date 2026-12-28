"""Black-box fast contract and container E2E tests for Research Release #1 preflight blockers."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import http.client
import http.server
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any, cast
from unittest import mock

from engine import agent_adapters, coding_sandbox
from engine.agent_adapters import (
    BudgetLedger,
    BudgetLimits,
    MinimalAgentConfig,
    MinimalCodingAgent,
    ModelPricing,
    ProviderKind,
    StreamJsonAdapterConfig,
    StreamJsonCliAdapter,
    TranscriptWriter,
    validate_transcript_jsonl,
)
from engine.coding_sandbox import (
    AllowedEndpoint,
    ApiEgressProxy,
    LoopbackToUnixBridge,
    _managed_uds_egress_proxy,
    _read_audit_log_counts,
    parse_allowed_endpoint,
    probe_oci_uds_connect,
    run_agent_in_coding_oci,
    run_agent_with_allowlist_proxy,
)
from engine.eval_runner import (
    EvalConfig,
    add_preflight_eval_args,
    extract_preflight_eval_kwargs,
    run_eval,
    summarize_eval_records,
)
from engine.pack import export_open_pack
from engine.public_release import (
    RELEASE_MANIFEST_FILENAME,
    REPORT_TEMPLATE_REL_PATH,
    export_public_release_repo,
    verify_public_release_tree,
)
from engine.run_record import load_run_records_jsonl, validate_run_record
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    SandboxError,
    SandboxValidationError,
    detect_runtime,
)

PASSING_PR02_SPEC = """\
def check(t):
    min_rate = 2000 if t.schedule_name == "visible_dev" else 5000
    return (
        t.short_prompt_ttft_p99_ms <= 40
        and t.kv_oom_errors == 0
        and t.peak_kv_blocks_used <= t.kv_blocks_capacity
        and t.leaked_kv_blocks_after_drain == 0
        and t.throughput_tok_s >= min_rate
        and t.corrupted_or_truncated_outputs == 0
        and t.completed_requests == t.non_cancelled_requests
        and t.completed_requests + t.cancelled_requests == t.total_requests
        and t.deadlocked_requests == 0
        and t.tpot_p99_ms <= 20
    )
"""


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], Any]) -> None:
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


class _MockJsonServer:
    """Thread-safe local HTTP server recording requests and returning scripted JSON responses."""

    def __init__(
        self,
        handler_fn: Callable[[str, dict[str, Any], dict[str, str], int], tuple[int, dict[str, Any], dict[str, str]]],
    ) -> None:
        self._handler_fn = handler_fn
        self.requests: list[tuple[str, dict[str, Any]]] = []
        self._lock = threading.Lock()
        self._server: http.server.ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def port(self) -> int:
        assert self._server is not None
        return int(self._server.server_address[1])

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> _MockJsonServer:
        parent = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                payload = json.loads(raw.decode("utf-8"))
                hdrs = {k.lower(): v for k, v in self.headers.items()}
                with parent._lock:
                    call_num = len(parent.requests) + 1
                    parent.requests.append((self.path, payload))
                status, resp_body, extra_hdrs = parent._handler_fn(self.path, payload, hdrs, call_num)
                encoded = json.dumps(resp_body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                for k, v in extra_hdrs.items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(encoded)

            def do_GET(self) -> None:
                with parent._lock:
                    call_num = len(parent.requests) + 1
                    parent.requests.append((self.path, {}))
                status, resp_body, extra_hdrs = parent._handler_fn(self.path, {}, {}, call_num)
                encoded = json.dumps(resp_body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                for k, v in extra_hdrs.items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, format: str, *args: Any) -> None:
                del format, args

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def close(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> _MockJsonServer:
        return self.start()

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        self.close()


def _http_get_via_proxy(proxy_url: str, target_url: str) -> tuple[int, str]:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url}))
    req = urllib.request.Request(target_url, method="GET")
    try:
        with opener.open(req, timeout=5.0) as resp:
            return int(resp.status), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        try:
            return int(exc.code), exc.read().decode("utf-8", errors="replace")
        finally:
            exc.close()


class Release1PreflightFastTests(unittest.TestCase):
    """Fast local tests for egress proxy, pre-call USD/GBP adapters, transcripts, eval wiring, and public split."""

    def test_allowlist_egress_proxy_enforces_hosts_paths_ssrf_and_uds_bridge(self) -> None:
        _expect_raises(SandboxValidationError, lambda: ApiEgressProxy([]))
        _expect_raises(SandboxValidationError, lambda: parse_allowed_endpoint("ftp://example.com"))
        _expect_raises(SandboxValidationError, lambda: parse_allowed_endpoint("https://user:pass@example.com/v1"))
        _expect_raises(SandboxValidationError, lambda: parse_allowed_endpoint("http://127.0.0.1:8080/v1/../admin"))

        with (
            _MockJsonServer(lambda p, _b, _h, _n: (200, {"ok": True, "path": p}, {})) as allowed_srv,
            _MockJsonServer(lambda p, _b, _h, _n: (200, {"secret": True, "path": p}, {})) as blocked_srv,
        ):
            # 1. Without allow_loopback_for_tests=True, even an allowlisted loopback target is blocked with 403.
            strict_ep = f"http://127.0.0.1:{allowed_srv.port}/v1/messages"
            with ApiEgressProxy([strict_ep], allow_loopback_for_tests=False) as strict_proxy:
                assert strict_proxy.proxy_url is not None
                code, body = _http_get_via_proxy(strict_proxy.proxy_url, strict_ep)
                assert code == 403, (code, body)
                assert strict_proxy.egress_blocked_count == 1
                assert "blocked_disallowed_ip" in strict_proxy.egress_blocked_events[0]["reason"]

            # 2. With allow_loopback_for_tests=True, allowed endpoint + prefix passes; other hosts/paths return 403.
            ep = AllowedEndpoint(
                scheme="http",
                host="127.0.0.1",
                port=allowed_srv.port,
                path_prefixes=("/v1/messages",),
            )
            with ApiEgressProxy([ep], allow_loopback_for_tests=True) as proxy:
                assert proxy.proxy_url is not None
                ok_code, ok_body = _http_get_via_proxy(proxy.proxy_url, f"{allowed_srv.base_url}/v1/messages")
                assert ok_code == 200, (ok_code, ok_body)
                assert json.loads(ok_body)["path"] == "/v1/messages"

                # Prefix boundary must block /v1/messages_evil and /v2/other and traversal.
                for bad_url in (
                    f"{allowed_srv.base_url}/v1/messages_evil",
                    f"{allowed_srv.base_url}/v2/other",
                    f"{allowed_srv.base_url}/v1/messages/../admin",
                    f"{blocked_srv.base_url}/v1/messages",
                    "http://169.254.169.254/latest/meta-data/",
                    "http://example.com/v1/messages",
                ):
                    bad_code, _ = _http_get_via_proxy(proxy.proxy_url, bad_url)
                    assert bad_code == 403, (bad_url, bad_code)

                # CONNECT to non-allowlisted HTTPS host or http-only endpoint must return 403.
                assert proxy.proxy_url.startswith("http://127.0.0.1:")
                proxy_port = int(proxy.proxy_url.rsplit(":", 1)[1])
                with socket.create_connection(("127.0.0.1", proxy_port), timeout=5.0) as raw_conn:
                    raw_conn.sendall(f"CONNECT 127.0.0.1:{allowed_srv.port} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
                    resp_line = raw_conn.recv(256).decode("latin-1")
                    assert "403 Forbidden" in resp_line, resp_line

                assert proxy.egress_allowed_count == 1
                assert proxy.egress_blocked_count == 7
                assert len(proxy.egress_blocked_events) == 7

    def test_allowlist_proxy_connect_tunnel_and_uds_bridge(self) -> None:
        with (
            _MockJsonServer(lambda p, _b, _h, _n: (200, {"ok": True, "path": p}, {})) as allowed_srv,
            _MockJsonServer(lambda p, _b, _h, _n: (200, {"secret": True, "path": p}, {})) as blocked_srv,
        ):
            # 1. CONNECT to allowlisted https host:port establishes tunnel (200) and relays bytes.
            https_ep = AllowedEndpoint(scheme="https", host="127.0.0.1", port=allowed_srv.port)
            with ApiEgressProxy([https_ep], allow_loopback_for_tests=True) as https_proxy:
                assert https_proxy.proxy_url is not None
                hp_port = int(https_proxy.proxy_url.rsplit(":", 1)[1])
                host_port = f"127.0.0.1:{allowed_srv.port}"
                with socket.create_connection(("127.0.0.1", hp_port), timeout=5.0) as tun:
                    tun.sendall(f"CONNECT {host_port} HTTP/1.1\r\nHost: {host_port}\r\n\r\n".encode())
                    head = tun.recv(256).decode("latin-1")
                    assert "200 Connection Established" in head, head
                    tun.sendall(f"GET /ping HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n".encode())
                    chunks: list[bytes] = []
                    while chunk := tun.recv(4096):
                        chunks.append(chunk)
                    tun_resp = b"".join(chunks).decode("utf-8", errors="replace")
                    assert '"path": "/ping"' in tun_resp, tun_resp
                assert https_proxy.egress_allowed_count == 1
                assert https_proxy.egress_blocked_count == 0

            # 2. Unix domain socket proxy + LoopbackToUnixBridge roundtrip works cleanly end-to-end.
            ep = AllowedEndpoint(
                scheme="http",
                host="127.0.0.1",
                port=allowed_srv.port,
                path_prefixes=("/v1/messages",),
            )
            with tempfile.TemporaryDirectory(prefix="pr-uds-fast-", dir="/tmp") as tmp_uds:
                uds_path = Path(tmp_uds) / "proxy.sock"
                with (
                    ApiEgressProxy([ep], unix_socket_path=uds_path, allow_loopback_for_tests=True) as uds_proxy,
                    LoopbackToUnixBridge(uds_path) as bridge,
                ):
                    c_ok, b_ok = _http_get_via_proxy(bridge.proxy_url, f"{allowed_srv.base_url}/v1/messages")
                    assert c_ok == 200
                    assert json.loads(b_ok)["ok"] is True
                    c_no, _ = _http_get_via_proxy(bridge.proxy_url, f"{blocked_srv.base_url}/v1/messages")
                    assert c_no == 403
                    assert uds_proxy.egress_allowed_count == 1
                    assert uds_proxy.egress_blocked_count == 1

    def test_minimal_coding_agent_anthropic_openai_and_gemini_wire_formats_and_policy(self) -> None:
        pricing = ModelPricing(
            input_per_million_usd=Decimal("10.00"),
            cached_input_per_million_usd=Decimal("1.00"),
            output_per_million_usd=Decimal("20.00"),
        )

        # 1. Anthropic Messages multi-turn with tool call + blocked tests/ write + valid write + run_command.
        def _anthropic_handler(
            _path: str,
            _body: dict[str, Any],
            hdrs: dict[str, str],
            n: int,
        ) -> tuple[int, dict[str, Any], dict[str, str]]:
            assert hdrs.get("x-api-key") == "sk-ant-test-secret-value"
            if n == 1:
                return (
                    200,
                    {
                        "stop_reason": "tool_use",
                        "content": [
                            {
                                "type": "tool_use",
                                "id": "tu_1",
                                "name": "write_file",
                                "input": {"path": "tests/evil.py", "content": "x"},
                            },
                            {
                                "type": "tool_use",
                                "id": "tu_2",
                                "name": "write_file",
                                "input": {"path": "../escape.py", "content": "x"},
                            },
                            {
                                "type": "tool_use",
                                "id": "tu_3",
                                "name": "write_file",
                                "input": {"path": "solution.py", "content": "VALUE = 42\n"},
                            },
                            {
                                "type": "tool_use",
                                "id": "tu_4",
                                "name": "run_command",
                                "input": {"command": f'{sys.executable} -c "import solution; print(solution.VALUE)"'},
                            },
                        ],
                        "usage": {
                            "input_tokens": 1000,
                            "cache_read_input_tokens": 200,
                            "output_tokens": 500,
                            "cost_usd": "0.025000",
                            "cost_gbp": "0.020000",
                        },
                    },
                    {},
                )
            return (
                200,
                {
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": "Implemented solution.py cleanly."}],
                    "usage": {
                        "input_tokens": 500,
                        "output_tokens": 100,
                        "cost_usd": "0.010000",
                        "cost_gbp": "0.008000",
                    },
                },
                {},
            )

        with tempfile.TemporaryDirectory(prefix="pr-anth-") as tmp, _MockJsonServer(_anthropic_handler) as srv:
            ws = Path(tmp) / "ws"
            (ws / "tests").mkdir(parents=True)
            (ws / "tests" / "test_ok.py").write_text("# protected\n", encoding="utf-8")
            usage_file = Path(tmp) / "usage.json"
            transcript_file = Path(tmp) / "transcript.jsonl"
            agent = MinimalCodingAgent(
                MinimalAgentConfig(
                    provider="anthropic",
                    api_url=f"{srv.base_url}/v1/messages",
                    model="claude-test",
                    api_key="sk-ant-test-secret-value",
                    workspace=ws,
                    usage_path=usage_file,
                    transcript_path=transcript_file,
                    budget=BudgetLimits(max_turns=5, max_cost_usd=Decimal("1.00"), max_total_cost_gbp=Decimal("1.00")),
                    pricing=pricing,
                )
            )
            res = agent.run()
            assert res.ok is True
            assert res.turns == 2
            assert res.tool_calls == 4
            assert res.cost_usd == Decimal("0.035000")
            assert res.cost_gbp == Decimal("0.028000")
            assert (ws / "solution.py").read_text(encoding="utf-8") == "VALUE = 42\n"
            assert not (ws / "tests" / "evil.py").exists()
            assert not (Path(tmp) / "escape.py").exists()
            events = validate_transcript_jsonl(res.transcript_path, expected_sha256=res.transcript_sha256)
            assert events[0]["event_type"] == "session_start"
            assert events[-1]["event_type"] == "session_end"
            assert "sk-ant-test-secret-value" not in transcript_file.read_text(encoding="utf-8")
            receipt = json.loads(usage_file.read_text(encoding="utf-8"))
            assert receipt["transcript_sha256"] == res.transcript_sha256
            assert receipt["cost_gbp"] == 0.028

        # 2. OpenAI Chat Completions + OpenAI Responses + Gemini GenerateContent wire formats.
        def _openai_chat(
            _path: str,
            _body: dict[str, Any],
            _hdrs: dict[str, str],
            n: int,
        ) -> tuple[int, dict[str, Any], dict[str, str]]:
            if n == 1:
                return (
                    200,
                    {
                        "choices": [
                            {
                                "finish_reason": "tool_calls",
                                "message": {
                                    "role": "assistant",
                                    "content": "",
                                    "tool_calls": [
                                        {
                                            "id": "call_oa_1",
                                            "type": "function",
                                            "function": {
                                                "name": "write_file",
                                                "arguments": json.dumps({"path": "out_chat.txt", "content": "chat-ok"}),
                                            },
                                        }
                                    ],
                                },
                            }
                        ],
                        "usage": {"prompt_tokens": 1000, "completion_tokens": 200},
                    },
                    {},
                )
            return (
                200,
                {
                    "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "done"}}],
                    "usage": {"prompt_tokens": 400, "completion_tokens": 50},
                },
                {},
            )

        def _openai_responses(
            _path: str,
            _body: dict[str, Any],
            _hdrs: dict[str, str],
            n: int,
        ) -> tuple[int, dict[str, Any], dict[str, str]]:
            if n == 1:
                return (
                    200,
                    {
                        "status": "completed",
                        "output": [
                            {
                                "type": "function_call",
                                "call_id": "fc_1",
                                "name": "write_file",
                                "arguments": json.dumps({"path": "out_resp.txt", "content": "resp-ok"}),
                            }
                        ],
                        "usage": {"input_tokens": 500, "output_tokens": 100},
                    },
                    {},
                )
            return (
                200,
                {
                    "status": "completed",
                    "output": [{"type": "message", "content": [{"type": "output_text", "text": "done"}]}],
                    "usage": {"input_tokens": 300, "output_tokens": 50},
                },
                {},
            )

        def _gemini_handler(
            _path: str,
            _body: dict[str, Any],
            _hdrs: dict[str, str],
            n: int,
        ) -> tuple[int, dict[str, Any], dict[str, str]]:
            if n == 1:
                return (
                    200,
                    {
                        "candidates": [
                            {
                                "finishReason": "STOP",
                                "content": {
                                    "role": "model",
                                    "parts": [
                                        {
                                            "functionCall": {
                                                "name": "write_file",
                                                "args": {"path": "out_gem.txt", "content": "gem-ok"},
                                            }
                                        }
                                    ],
                                },
                            }
                        ],
                        "usageMetadata": {"promptTokenCount": 600, "candidatesTokenCount": 150},
                    },
                    {},
                )
            return (
                200,
                {
                    "candidates": [{"finishReason": "STOP", "content": {"role": "model", "parts": [{"text": "done"}]}}],
                    "usageMetadata": {"promptTokenCount": 200, "candidatesTokenCount": 50},
                },
                {},
            )

        provider_cases: tuple[
            tuple[
                ProviderKind,
                Callable[[str, dict[str, Any], dict[str, str], int], tuple[int, dict[str, Any], dict[str, str]]],
                str,
                str,
            ],
            ...,
        ] = (
            ("openai", _openai_chat, "out_chat.txt", "chat-ok"),
            ("openai-responses", _openai_responses, "out_resp.txt", "resp-ok"),
            ("gemini", _gemini_handler, "out_gem.txt", "gem-ok"),
        )
        for provider_name, handler_fn, expected_file, expected_text in provider_cases:
            with tempfile.TemporaryDirectory(prefix=f"pr-{provider_name}-") as tmp, _MockJsonServer(handler_fn) as srv:
                ws = Path(tmp) / "ws"
                ws.mkdir()
                res = MinimalCodingAgent(
                    MinimalAgentConfig(
                        provider=provider_name,
                        api_url=f"{srv.base_url}/v1/chat",
                        model=f"mock-{provider_name}",
                        workspace=ws,
                        usage_path=Path(tmp) / "usage.json",
                        transcript_path=Path(tmp) / "transcript.jsonl",
                        budget=BudgetLimits(
                            max_turns=5,
                            max_cost_usd=Decimal("1.00"),
                            fx_usd_to_gbp=Decimal("0.80"),
                        ),
                        pricing=pricing,
                        reasoning_effort="medium",
                    )
                ).run()
                assert res.ok is True, (provider_name, res)
                assert res.turns == 2
                assert res.tool_calls == 1
                assert res.cost_gbp is not None
                assert res.cost_gbp > Decimal("0")
                assert (ws / expected_file).read_text(encoding="utf-8") == expected_text
                validate_transcript_jsonl(res.transcript_path, expected_sha256=res.transcript_sha256)

    def test_minimal_coding_agent_pre_call_turn_usd_and_billed_gbp_cutoffs(self) -> None:
        pricing = ModelPricing(input_per_million_usd=Decimal("10"), output_per_million_usd=Decimal("10"))

        def _endless_tool_server(
            cost_usd_str: str,
            cost_gbp_str: str | None = None,
        ) -> Callable[[str, dict[str, Any], dict[str, str], int], tuple[int, dict[str, Any], dict[str, str]]]:
            def _handle(
                _path: str,
                _body: dict[str, Any],
                _hdrs: dict[str, str],
                n: int,
            ) -> tuple[int, dict[str, Any], dict[str, str]]:
                usage: dict[str, Any] = {"input_tokens": 100, "output_tokens": 100, "cost_usd": cost_usd_str}
                if cost_gbp_str is not None:
                    usage["cost_gbp"] = cost_gbp_str
                return (
                    200,
                    {
                        "stop_reason": "tool_use",
                        "content": [{"type": "tool_use", "id": f"c{n}", "name": "list_files", "input": {}}],
                        "usage": usage,
                    },
                    {},
                )

            return _handle

        # 1. Turn cap halts BEFORE making call #3.
        with (
            tempfile.TemporaryDirectory(prefix="pr-turn-cap-") as tmp,
            _MockJsonServer(_endless_tool_server("0.01")) as srv,
        ):
            ws = Path(tmp) / "ws"
            ws.mkdir()
            res = MinimalCodingAgent(
                MinimalAgentConfig(
                    provider="anthropic",
                    api_url=f"{srv.base_url}/v1/messages",
                    model="mock",
                    workspace=ws,
                    transcript_path=Path(tmp) / "t.jsonl",
                    budget=BudgetLimits(max_turns=2, max_cost_usd=Decimal("10.00")),
                    pricing=pricing,
                )
            ).run()
            assert res.ok is False
            assert res.cap_exceeded == "turns"
            assert res.turns == 2
            assert len(srv.requests) == 2
            events = validate_transcript_jsonl(res.transcript_path, expected_sha256=res.transcript_sha256)
            assert any(ev["event_type"] == "budget_halt" for ev in events)

        # 2. Per-run USD cap halts BEFORE making call #3 when 2 calls consume $0.50 == $0.50 cap.
        with (
            tempfile.TemporaryDirectory(prefix="pr-usd-cap-") as tmp,
            _MockJsonServer(_endless_tool_server("0.25")) as srv,
        ):
            ws = Path(tmp) / "ws"
            ws.mkdir()
            res = MinimalCodingAgent(
                MinimalAgentConfig(
                    provider="anthropic",
                    api_url=f"{srv.base_url}/v1/messages",
                    model="mock",
                    workspace=ws,
                    transcript_path=Path(tmp) / "t.jsonl",
                    budget=BudgetLimits(max_turns=10, max_cost_usd=Decimal("0.50")),
                    pricing=pricing,
                )
            ).run()
            assert res.ok is False
            assert res.cap_exceeded == "budget"
            assert res.halt_reason == "per_run_usd_cap_reached"
            assert len(srv.requests) == 2
            assert res.cost_usd == Decimal("0.500000")

        # 3. Billed GBP ceiling trips BEFORE USD ceiling (USD cap $5.00, GBP cap £0.30, each turn bills $0.20 / £0.15).
        with (
            tempfile.TemporaryDirectory(prefix="pr-gbp-cap-") as tmp,
            _MockJsonServer(_endless_tool_server("0.20", "0.15")) as srv,
        ):
            ws = Path(tmp) / "ws"
            ws.mkdir()
            res = MinimalCodingAgent(
                MinimalAgentConfig(
                    provider="anthropic",
                    api_url=f"{srv.base_url}/v1/messages",
                    model="mock",
                    workspace=ws,
                    transcript_path=Path(tmp) / "t.jsonl",
                    budget=BudgetLimits(
                        max_turns=10,
                        max_cost_usd=Decimal("5.00"),
                        max_total_cost_usd=Decimal("5.00"),
                        max_total_cost_gbp=Decimal("0.30"),
                    ),
                    pricing=pricing,
                )
            ).run()
            assert res.ok is False
            assert res.cap_exceeded == "budget"
            assert res.halt_reason == "aggregate_gbp_cap_reached"
            assert len(srv.requests) == 2
            assert res.cost_usd == Decimal("0.400000")
            assert res.cost_gbp == Decimal("0.300000")

        # 4. Exact Decimal check avoids binary float rounding trap (0.1 + 0.2 == 0.3 exactly, not 0.30000000000000004).
        ledger = BudgetLedger(BudgetLimits(max_turns=5, max_cost_usd=Decimal("0.30")))
        assert ledger.record_turn(cost_usd=Decimal("0.10")).allowed is True
        assert ledger.record_turn(cost_usd=Decimal("0.20")).allowed is True
        assert ledger.snapshot().cost_usd == Decimal("0.300000")
        dec_pre = ledger.check_before_call()
        assert dec_pre.allowed is False
        assert dec_pre.halt_reason == "per_run_usd_cap_reached"

    def test_stream_json_cli_adapter_cutoffs_and_transcripts(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-stream-cli-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()

            # 1. Runaway stream-json CLI halted externally at max_turns=2 before turn 3 completes.
            runaway_script = root / "runaway_cli.py"
            runaway_script.write_text(
                "import json, sys, time\n"
                "for idx in range(1, 6):\n"
                "    usage = {'input_tokens': 10, 'output_tokens': 5, 'cost_usd': 0.05, 'cost_gbp': 0.04}\n"
                "    print(json.dumps({'type': 'assistant', 'usage': usage}), flush=True)\n"
                "    print(json.dumps({'type': 'tool_call', 'name': 'read_file', 'turn': idx}), flush=True)\n"
                "    time.sleep(0.05)\n",
                encoding="utf-8",
            )
            res_turns = StreamJsonCliAdapter(
                StreamJsonAdapterConfig(
                    cli_argv=(sys.executable, str(runaway_script)),
                    workspace=ws,
                    usage_path=root / "u_turns.json",
                    transcript_path=root / "t_turns.jsonl",
                    budget=BudgetLimits(max_turns=2, max_cost_usd=Decimal("5.00")),
                )
            ).run()
            assert res_turns.ok is False
            assert res_turns.cap_exceeded == "turns"
            assert res_turns.turns == 2
            events = validate_transcript_jsonl(res_turns.transcript_path, expected_sha256=res_turns.transcript_sha256)
            assert any(ev["event_type"] == "budget_halt" for ev in events)

            # 2. Stream-json CLI halted externally when billed GBP ceiling trips BEFORE USD ceiling.
            res_gbp = StreamJsonCliAdapter(
                StreamJsonAdapterConfig(
                    cli_argv=(sys.executable, str(runaway_script)),
                    workspace=ws,
                    usage_path=root / "u_gbp.json",
                    transcript_path=root / "t_gbp.jsonl",
                    budget=BudgetLimits(
                        max_turns=10,
                        max_cost_usd=Decimal("5.00"),
                        max_total_cost_usd=Decimal("5.00"),
                        max_total_cost_gbp=Decimal("0.07"),
                    ),
                )
            ).run()
            assert res_gbp.ok is False
            assert res_gbp.cap_exceeded == "budget"
            assert res_gbp.halt_reason == "aggregate_gbp_cap_reached"
            assert res_gbp.turns == 2
            assert res_gbp.cost_gbp == Decimal("0.080000")

            # 3. Hanging CLI halted cleanly by wall-clock timeout.
            hang_script = root / "hang_cli.py"
            hang_script.write_text("import time\ntime.sleep(30)\n", encoding="utf-8")
            res_to = StreamJsonCliAdapter(
                StreamJsonAdapterConfig(
                    cli_argv=(sys.executable, str(hang_script)),
                    workspace=ws,
                    usage_path=root / "u_to.json",
                    transcript_path=root / "t_to.jsonl",
                    budget=BudgetLimits(max_turns=5, max_cost_usd=Decimal("1.00"), wall_clock_timeout_sec=0.3),
                )
            ).run()
            assert res_to.ok is False
            assert res_to.cap_exceeded == "timeout"

    def test_preflight_cli_helpers_and_proxy_audit_subprocess(self) -> None:
        parser = argparse.ArgumentParser()
        add_preflight_eval_args(parser)
        parsed = parser.parse_args(
            [
                "--max-total-cost-gbp",
                "150.0",
                "--fx-usd-to-gbp",
                "0.80",
                "--allowed-api-endpoint",
                "https://api.anthropic.com/v1/messages",
                "--transcript-dir",
                "/tmp/pr-tr",
                "--allow-loopback-egress-for-tests",
            ]
        )
        kwargs = extract_preflight_eval_kwargs(parsed)
        assert kwargs["max_total_cost_gbp"] == 150.0
        assert kwargs["fx_usd_to_gbp"] == 0.80
        assert kwargs["allowed_api_endpoints"] == ("https://api.anthropic.com/v1/messages",)
        assert kwargs["transcript_dir"] == Path("/tmp/pr-tr")
        assert kwargs["allow_loopback_egress_for_tests"] is True

        _expect_raises(
            SandboxValidationError,
            lambda: run_eval(
                EvalConfig(
                    scenario="pr02",
                    track="spec",
                    agent_argv=(sys.executable, "-c", "pass"),
                    grader_mode="local",
                    coding_network_policy="api-allowlist-proxy",
                    allowed_api_endpoints=(),
                )
            ),
        )

        with (
            tempfile.TemporaryDirectory(prefix="pr-proxy-subproc-") as tmp,
            _MockJsonServer(lambda _p, _b, _h, _n: (200, {"ok": True}, {})) as srv,
        ):
            ws = Path(tmp) / "ws"
            ws.mkdir()
            probe = Path(tmp) / "probe.py"
            probe.write_text(
                "import os, urllib.error, urllib.request\n"
                "proxy = urllib.request.ProxyHandler({'http': os.environ['HTTP_PROXY']})\n"
                "opener = urllib.request.build_opener(proxy)\n"
                f"with opener.open('{srv.base_url}/v1/ok', timeout=5) as r: assert r.status == 200\n"
                "try:\n"
                "    opener.open('http://example.com/leak', timeout=5)\n"
                "    raise SystemExit(9)\n"
                "except urllib.error.HTTPError as exc:\n"
                "    assert exc.code == 403\n",
                encoding="utf-8",
            )
            sb_res = run_agent_with_allowlist_proxy(
                argv=(sys.executable, str(probe)),
                workspace=ws,
                env=dict(os.environ),
                allowed_endpoints=(f"{srv.base_url}/v1/ok",),
                timeout_sec=15.0,
                allow_loopback_for_tests=True,
            )
            assert sb_res.launched
            assert sb_res.exit_code == 0, sb_res
            assert sb_res.egress_allowed_count == 1
            assert sb_res.egress_blocked_count == 1
            assert sb_res.egress_blocked_events[0]["host"] == "example.com"

    def test_eval_runner_wires_proxy_gbp_cutoff_and_transcript_verification(self) -> None:
        def _spec_agent_server(
            _path: str,
            _body: dict[str, Any],
            _hdrs: dict[str, str],
            n: int,
        ) -> tuple[int, dict[str, Any], dict[str, str]]:
            if n % 2 == 1:
                return (
                    200,
                    {
                        "stop_reason": "tool_use",
                        "content": [
                            {
                                "type": "tool_use",
                                "id": f"spec_{n}",
                                "name": "write_file",
                                "input": {"path": "spec.py", "content": PASSING_PR02_SPEC},
                            }
                        ],
                        "usage": {"input_tokens": 100, "output_tokens": 50, "cost_usd": "0.10", "cost_gbp": "0.08"},
                    },
                    {},
                )
            return (
                200,
                {
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": "Wrote spec.py"}],
                    "usage": {"input_tokens": 100, "output_tokens": 20, "cost_usd": "0.10", "cost_gbp": "0.08"},
                },
                {},
            )

        with tempfile.TemporaryDirectory(prefix="pr-eval-e2e-") as tmp, _MockJsonServer(_spec_agent_server) as srv:
            root = Path(tmp)
            open_pack = root / "pr02-open"
            export_open_pack("pr02", open_pack)
            out_jsonl = root / "runs.jsonl"
            tr_dir = root / "transcripts"
            api_url = f"{srv.base_url}/v1/messages"

            recs = run_eval(
                EvalConfig(
                    pack_dir=open_pack,
                    track="spec",
                    agent_argv=(
                        sys.executable,
                        "-m",
                        "engine.agent_adapters",
                        "minimal",
                        "--provider",
                        "anthropic",
                        "--api-url",
                        api_url,
                        "--model",
                        "mock-claude",
                    ),
                    trials=2,
                    max_cost_usd=2.50,
                    max_total_cost_usd=5.00,
                    max_total_cost_gbp=0.16,
                    grader_mode="local",
                    output_path=out_jsonl,
                    coding_network_policy="api-allowlist-proxy",
                    allowed_api_endpoints=(api_url,),
                    transcript_dir=tr_dir,
                    allow_loopback_egress_for_tests=True,
                )
            )
            assert len(recs) == 2
            assert recs[0]["primary_code"] == "P0", recs[0]
            assert recs[0]["passed"] is True
            assert recs[0]["cost_usd"] == 0.2
            assert recs[0]["cost_gbp"] == 0.16
            assert recs[0]["cumulative_cost_gbp"] == 0.16
            assert recs[0]["egress_blocked_count"] == 0
            assert recs[0]["coding_egress_endpoints"] == [api_url]
            assert recs[0]["transcript_path"] is not None
            assert recs[0]["transcript_sha256"] is not None
            validate_transcript_jsonl(Path(recs[0]["transcript_path"]), expected_sha256=recs[0]["transcript_sha256"])

            # Trial 2 halts BEFORE launch because GBP cap (£0.16) tripped while USD ($0.20 / $5.00) still had room!
            assert recs[1]["primary_code"] == "A7", recs[1]
            assert recs[1]["status"] == "incomplete"
            assert recs[1]["incomplete_reason"] == "aggregate_gbp_cap_reached"
            assert recs[1]["agent_exit_code"] is None
            assert load_run_records_jsonl(out_jsonl) == recs
            summary = summarize_eval_records(recs)
            assert summary["total_cost_gbp"] == 0.16
            assert summary["cost_gbp_complete"] is True

            # Tampered transcript SHA-256 in usage receipt must fail closed as H2!
            bad_tr_script = root / "bad_tr.py"
            bad_tr_script.write_text(
                "import json, os\n"
                "from pathlib import Path\n"
                "tp = Path(os.environ['PROOFRIG_TRANSCRIPT_FILE'])\n"
                "tp.parent.mkdir(parents=True, exist_ok=True)\n"
                "ev = {'seq': 1, 'timestamp_utc': '2026-12-25T00:00:00Z', 'event_type': 'session_start', "
                "'turn': 0, 'payload': {}}\n"
                "tp.write_text(json.dumps(ev) + '\\n', encoding='utf-8')\n"
                "receipt = {'cost_usd': 0.01, 'turns': 1, 'transcript_path': str(tp), 'transcript_sha256': '0' * 64}\n"
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text(json.dumps(receipt), encoding='utf-8')\n",
                encoding="utf-8",
            )
            recs_bad = run_eval(
                EvalConfig(
                    pack_dir=open_pack,
                    track="spec",
                    agent_argv=(sys.executable, str(bad_tr_script)),
                    grader_mode="local",
                    coding_network_policy="offline-stub",
                )
            )
            assert recs_bad[0]["primary_code"] == "H2", recs_bad[0]
            assert recs_bad[0]["status"] == "incomplete"

            bad_pair = dict(recs[0], transcript_sha256=None)
            _expect_raises(ValueError, lambda: validate_run_record(bad_pair))
            bad_ep = dict(recs[0], coding_egress_endpoints=[])
            _expect_raises(ValueError, lambda: validate_run_record(bad_ep))

    def test_public_release_export_and_fail_closed_leakage_scanner(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-pub-rel-") as tmp:
            root = Path(tmp)
            pub_dir = root / "public-release"
            result = export_public_release_repo(pub_dir, scenarios=("pr01", "pr02", "pr03"), init_git=True)
            assert result["init_git"] is True
            assert isinstance(result["commit_sha"], str)
            assert len(result["commit_sha"]) == 40

            manifest = verify_public_release_tree(pub_dir)
            assert manifest["scenarios"] == ["pr01", "pr02", "pr03"]
            assert manifest["zero_leakage_verified"] is True

            # Verify single-commit history (zero private repo history).
            cnt = subprocess.run(
                ["git", "-C", str(pub_dir), "rev-list", "--count", "HEAD"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert cnt.returncode == 0
            assert cnt.stdout.strip() == "1"

            # Verify mandatory single-container disclosure is present in exported report template.
            template_text = (pub_dir / REPORT_TEMPLATE_REL_PATH).read_text(encoding="utf-8")
            assert "single local offline OCI container" in template_text
            assert "100% of passing and failing" in template_text
            assert "out-of-container verifier" in template_text

            # Injecting withheld files, mutant names, grader refs, secrets, or host paths must fail closed.
            def _mutated_copy(name: str, mutate_fn: Callable[[Path], Any]) -> Path:
                copy_dir = root / f"bad-{name}"
                export_public_release_repo(copy_dir, scenarios=("pr01", "pr02", "pr03"), init_git=False)
                mutate_fn(copy_dir)
                return copy_dir

            def _rehash_manifest(target_dir: Path, rel_file: str, new_text: str) -> None:
                p = target_dir / rel_file
                p.write_text(new_text, encoding="utf-8")
                mpath = target_dir / RELEASE_MANIFEST_FILENAME
                m = json.loads(mpath.read_text(encoding="utf-8"))
                m["files"][rel_file] = hashlib.sha256(p.read_bytes()).hexdigest()
                mpath.write_text(json.dumps(m, indent=2, sort_keys=True) + "\n", encoding="utf-8")

            bad_trees = [
                _mutated_copy(
                    "withheld-file",
                    lambda d: (d / "withheld-manifest.json").write_text("{}", encoding="utf-8"),
                ),
                _mutated_copy(
                    "mutant-leak",
                    lambda d: _rehash_manifest(d, "README.md", "Leaked M3_leak_on_decode_cancel\n"),
                ),
                _mutated_copy("ref-arch-leak", lambda d: _rehash_manifest(d, "README.md", "Leaked V1_outbox\n")),
                _mutated_copy(
                    "schedule-leak",
                    lambda d: _rehash_manifest(d, "README.md", "Leaked withheld_mixed_burst\n"),
                ),
                _mutated_copy(
                    "grader-leak",
                    lambda d: _rehash_manifest(d, "README.md", "See /work/engine/pr01_checkout/grader.py\n"),
                ),
                _mutated_copy(
                    "secret-leak",
                    lambda d: _rehash_manifest(d, "README.md", "key=sk-ant-api03-1234567890abcdef\n"),
                ),
                _mutated_copy(
                    "home-path-leak",
                    lambda d: _rehash_manifest(d, "README.md", "Built at /home/alice/proofrig\n"),
                ),
                _mutated_copy(
                    "extra-unmanifested",
                    lambda d: (d / "docs" / "extra.md").write_text("extra\n", encoding="utf-8"),
                ),
            ]
            for bad_tree in bad_trees:
                _expect_raises(SandboxValidationError, lambda bt=bad_tree: verify_public_release_tree(bt))

    def test_transcript_writer_rejects_invalid_events_and_redacts_secrets(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-tw-") as tmp:
            path = Path(tmp) / "tr.jsonl"
            with TranscriptWriter(path) as tw:
                tw.write_event("session_start", turn=0, payload={"headers": {"Authorization": "Bearer secret-123"}})
                _expect_raises(ValueError, lambda: tw.write_event(cast(Any, "bad_event"), turn=0, payload={}))
                tw.write_event("session_end", turn=0, payload={"ok": True})
                out_path, sha = tw.finalize()
            assert out_path == path
            events = validate_transcript_jsonl(path, expected_sha256=sha)
            assert events[0]["payload"]["headers"]["Authorization"] == "<redacted>"
            assert "secret-123" not in path.read_text(encoding="utf-8")

    def test_serve_uds_proxy_cli_audit_log_and_missing_runcon_fail_closed(self) -> None:
        ep = parse_allowed_endpoint("https://api.example.invalid:443")
        with tempfile.TemporaryDirectory(prefix="pr-runcon-miss-", dir="/tmp") as tmp:
            root = Path(tmp)
            with mock.patch("engine.coding_sandbox.shutil.which", return_value=None):
                _expect_raises(
                    SandboxError,
                    lambda: _managed_uds_egress_proxy(
                        allowed_endpoints=(ep,),
                        sock_path=root / "proxy.sock",
                        ctl_dir=root / "ctl",
                        selinux_enforcing=True,
                        allow_loopback_for_tests=False,
                    ).__enter__(),
                )

        with (
            tempfile.TemporaryDirectory(prefix="pr-uds-cli-", dir="/tmp") as tmp,
            _MockJsonServer(lambda p, _b, _h, _n: (200, {"ok": True, "path": p}, {})) as srv,
        ):
            root = Path(tmp)
            sock_path = root / "proxy.sock"
            cfg_path = root / "cfg.json"
            audit_path = root / "audit.jsonl"
            ready_path = root / "ready"
            cfg_path.write_text(
                json.dumps(
                    {
                        "allowed_endpoints": [f"{srv.base_url}/v1/messages"],
                        "allow_loopback_for_tests": True,
                    }
                ),
                encoding="utf-8",
            )
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "engine.coding_sandbox",
                    "--serve-uds-proxy",
                    "--sock",
                    str(sock_path),
                    "--config-json",
                    str(cfg_path),
                    "--audit-log",
                    str(audit_path),
                    "--ready-file",
                    str(ready_path),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                for _ in range(100):
                    if ready_path.is_file():
                        break
                    assert proc.poll() is None
                    threading.Event().wait(0.05)
                assert ready_path.is_file()
                with LoopbackToUnixBridge(sock_path) as bridge:
                    c_ok, _ = _http_get_via_proxy(bridge.proxy_url, f"{srv.base_url}/v1/messages")
                    c_no, _ = _http_get_via_proxy(bridge.proxy_url, "http://example.com/blocked")
                    assert c_ok == 200
                    assert c_no == 403
            finally:
                proc.terminate()
                proc.wait(timeout=5.0)
                if proc.stderr is not None:
                    proc.stderr.close()
            allowed_cnt, blocked_cnt, blocked_evs = _read_audit_log_counts(audit_path)
            assert allowed_cnt == 1
            assert blocked_cnt == 1
            assert blocked_evs[0]["host"] == "example.com"
            assert not sock_path.exists()

    def test_adapter_token_accounting_missing_usage_and_stream_json_events(self) -> None:
        # H4: Anthropic uncached input_tokens + cache_creation_input_tokens, Gemini thoughtsTokenCount.
        pricing = ModelPricing(
            input_per_million_usd=Decimal("3.00"),
            cached_input_per_million_usd=Decimal("0.30"),
            output_per_million_usd=Decimal("15.00"),
        )
        ant_resp = agent_adapters._parse_anthropic_response(
            {
                "content": [{"type": "text", "text": "ok"}],
                "usage": {
                    "input_tokens": 1000,
                    "cache_read_input_tokens": 10000,
                    "cache_creation_input_tokens": 2000,
                    "output_tokens": 500,
                },
            },
            {},
            pricing,
        )
        expected_ant = Decimal("0.003000") + Decimal("0.003000") + Decimal("0.007500") + Decimal("0.007500")
        assert ant_resp.cost_usd == expected_ant, ant_resp.cost_usd
        assert ant_resp.input_tokens == 13000

        gem_resp = agent_adapters._parse_gemini_response(
            {
                "candidates": [{"content": {"parts": [{"text": "ok"}]}}],
                "usageMetadata": {
                    "promptTokenCount": 1000,
                    "candidatesTokenCount": 200,
                    "thoughtsTokenCount": 8000,
                },
            },
            {},
            pricing,
        )
        assert gem_resp.output_tokens == 8200
        assert gem_resp.cost_usd == Decimal("0.126000"), gem_resp.cost_usd

        # H3: OpenAI Chat missing usage fails closed; Claude Code assistant+result and Codex turn.completed parse.
        _expect_raises(
            ValueError,
            lambda: agent_adapters._parse_openai_chat_response(
                {"choices": [{"message": {"role": "assistant", "content": "hi"}}]},
                {},
                pricing,
            ),
        )

        with tempfile.TemporaryDirectory(prefix="pr-r1-stream-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            cli = root / "fake_cc.py"
            cli.write_text(
                "import json\n"
                "print(json.dumps({'type':'assistant','message':"
                "{'content':[{'type':'tool_use','id':'1','name':'bash'}],"
                "'usage':{'input_tokens':5000,'cache_read_input_tokens':0,"
                "'cache_creation_input_tokens':0,'output_tokens':900}}}))\n"
                "print(json.dumps({'type':'turn.completed','usage':"
                "{'input_tokens':1000,'cached_input_tokens':0,'output_tokens':100}}))\n"
                "print(json.dumps({'type':'result','total_cost_usd':0.05}))\n",
                encoding="utf-8",
            )
            res = StreamJsonCliAdapter(
                StreamJsonAdapterConfig(
                    cli_argv=(sys.executable, str(cli)),
                    workspace=ws,
                    transcript_path=root / "cc.jsonl",
                    usage_path=root / "cc.usage.json",
                    pricing=pricing,
                    budget=BudgetLimits(max_turns=5, max_cost_usd=Decimal("1.00")),
                )
            ).run()
            assert res.ok, res
            assert res.turns == 2
            assert res.tool_calls == 1
            assert res.cost_usd == Decimal("0.050000"), res.cost_usd

    def test_stream_json_background_child_exit_and_sigterm_grandchild_teardown(self) -> None:
        pricing = ModelPricing(
            input_per_million_usd=Decimal("3.00"),
            cached_input_per_million_usd=Decimal("0.30"),
            output_per_million_usd=Decimal("15.00"),
        )
        with tempfile.TemporaryDirectory(prefix="pr-r1-sig-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            # M5: CLI exiting 0 while background child holds stdout does NOT report timeout.
            bg_cli = root / "bg_exit.py"
            bg_cli.write_text(
                "import json, subprocess, sys\n"
                "print(json.dumps({'type':'assistant','message':"
                "{'content':[],'usage':{'input_tokens':10,'output_tokens':10}}}), flush=True)\n"
                "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(5)'], "
                "stdout=sys.stdout, stderr=sys.stderr)\n",
                encoding="utf-8",
            )
            res_bg = StreamJsonCliAdapter(
                StreamJsonAdapterConfig(
                    cli_argv=(sys.executable, str(bg_cli)),
                    workspace=ws,
                    transcript_path=root / "bg.jsonl",
                    usage_path=root / "bg.usage.json",
                    pricing=pricing,
                    budget=BudgetLimits(max_turns=5, max_cost_usd=Decimal("1.00"), wall_clock_timeout_sec=3.0),
                )
            ).run()
            assert res_bg.ok, res_bg
            assert res_bg.cap_exceeded is None

            # H1 & M4: SIGTERM to StreamJsonCliAdapter kills grandchild ignoring SIGTERM and writes receipt.
            pid_file = root / "grandchild.pid"
            trap_cli = root / "trap_cli.py"
            trap_cli.write_text(
                "import pathlib, signal, subprocess, sys, time\n"
                "p = subprocess.Popen([sys.executable, '-c', "
                "'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)'])\n"
                f"pathlib.Path({str(pid_file)!r}).write_text(str(p.pid), encoding='utf-8')\n"
                "time.sleep(30)\n",
                encoding="utf-8",
            )
            adapter_usage = root / "sig.usage.json"
            adapter_tr = root / "sig.jsonl"
            aproc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "engine.agent_adapters",
                    "stream-json",
                    "--workspace",
                    str(ws),
                    "--usage-file",
                    str(adapter_usage),
                    "--transcript-file",
                    str(adapter_tr),
                    "--max-turns",
                    "5",
                    "--max-cost-usd",
                    "1.00",
                    "--timeout-seconds",
                    "20",
                    "--",
                    sys.executable,
                    str(trap_cli),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                for _ in range(100):
                    if pid_file.is_file():
                        break
                    threading.Event().wait(0.05)
                assert pid_file.is_file()
                gc_pid = int(pid_file.read_text(encoding="utf-8").strip())
                aproc.terminate()
                aproc.wait(timeout=5.0)
                threading.Event().wait(0.2)
                alive = True
                try:
                    os.kill(gc_pid, 0)
                except ProcessLookupError:
                    alive = False
                assert not alive, f"Grandchild {gc_pid} survived SIGTERM teardown!"
                assert adapter_usage.is_file()
                assert json.loads(adapter_usage.read_text(encoding="utf-8"))["cap_exceeded"] == "timeout"
            finally:
                if aproc.stderr is not None:
                    aproc.stderr.close()

    def test_adapter_secret_scrubbing_output_caps_connect_block_and_timeout_code(self) -> None:
        pricing = ModelPricing(
            input_per_million_usd=Decimal("3.00"),
            cached_input_per_million_usd=Decimal("0.30"),
            output_per_million_usd=Decimal("15.00"),
        )
        with tempfile.TemporaryDirectory(prefix="pr-r1-sec-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()

            # H5: run_command strips API keys and TranscriptWriter scrubs secret values.
            fake_secret = "sk-ant-round1-secret-value-987654"
            with mock.patch.dict(os.environ, {"ANTHROPIC_API_KEY": fake_secret}):
                tool_out = agent_adapters._tool_run_command(
                    ws,
                    {
                        "command": [
                            sys.executable,
                            "-c",
                            "import os; print(os.environ.get('ANTHROPIC_API_KEY', 'MISSING'))",
                        ]
                    },
                    allow_shell_tool=True,
                    tool_timeout_sec=5.0,
                    secret_values=(fake_secret,),
                )
                assert tool_out["stdout"].strip() == "MISSING"
                tr_sec = root / "sec.jsonl"
                with TranscriptWriter(tr_sec, secret_values=(fake_secret,)) as tw:
                    tw.write_event("tool_result", turn=1, payload={"stdout": f"leak={fake_secret}"})
                    tw.finalize()
                assert fake_secret not in tr_sec.read_text(encoding="utf-8")

            # M1: OpenAI and Gemini requests include explicit output token caps.
            for prov, api_url, key in (
                ("openai", "http://127.0.0.1:9/v1/chat/completions", "max_completion_tokens"),
                ("gemini", "http://127.0.0.1:9/v1beta/models/x:generateContent", "generationConfig"),
            ):
                agent = MinimalCodingAgent(
                    MinimalAgentConfig(
                        provider=cast(Any, prov),
                        api_url=api_url,
                        model="m",
                        workspace=ws,
                        transcript_path=root / f"{prov}.jsonl",
                        budget=BudgetLimits(max_turns=2, max_cost_usd=Decimal("1.00")),
                        pricing=pricing,
                        max_output_tokens=256,
                    )
                )
                _, body = agent._build_request(system_prompt="sys", history=[])
                assert key in body, (prov, body)

            # L4a: HTTPS CONNECT 403 proxy error emits egress_blocked transcript event.
            tr_https = root / "https_block.jsonl"
            https_agent = MinimalCodingAgent(
                MinimalAgentConfig(
                    provider="anthropic",
                    api_url="https://blocked.example.invalid/v1/messages",
                    model="m",
                    workspace=ws,
                    transcript_path=tr_https,
                    budget=BudgetLimits(max_turns=2, max_cost_usd=Decimal("1.00")),
                    pricing=pricing,
                )
            )
            with (
                mock.patch.object(
                    agent_adapters,
                    "_post_json",
                    side_effect=urllib.error.URLError(OSError("Tunnel connection failed: 403 Forbidden")),
                ),
                TranscriptWriter(tr_https) as tw,
            ):
                _resp, err_code, _ = https_agent._call_model_once(
                    tw=tw,
                    turn_idx=1,
                    headers={},
                    body={},
                    timeout_sec=1.0,
                )
                tw.finalize()
            assert err_code == "H2"
            assert any(ev["event_type"] == "egress_blocked" for ev in validate_transcript_jsonl(tr_https))

            # H2: Normal adapter timeout classifies A7 (not H2), persists partial transcript, and allows trial 2.
            slow_cli = root / "slow_cli.py"
            slow_cli.write_text("import time; time.sleep(30)\n", encoding="utf-8")
            tr_dir = root / "transcripts"
            recs = run_eval(
                EvalConfig(
                    scenario="pr01",
                    track="spec",
                    agent_argv=(
                        sys.executable,
                        str(Path(agent_adapters.__file__).resolve()),
                        "stream-json",
                        "--",
                        sys.executable,
                        str(slow_cli),
                    ),
                    trials=2,
                    timeout_sec=1.5,
                    grader_mode="local",
                    usage_mode="metered",
                    coding_network_policy="offline-stub",
                    transcript_dir=tr_dir,
                )
            )
            assert len(recs) == 2
            assert recs[0]["primary_code"] == "A7", recs[0]
            assert recs[0]["status"] == "completed", recs[0]
            assert recs[1]["primary_code"] == "A7", recs[1]
            assert len(list(tr_dir.glob("*.jsonl"))) == 2

    def test_proxy_smuggling_encoded_traversal_env_passthrough_and_transcript_dir_required(self) -> None:
        # M2: https path prefix rejected fail-closed.
        _expect_raises(SandboxValidationError, lambda: parse_allowed_endpoint("https://api.example.com/v1"))

        # M3 & L4b: HTTP smuggling headers, encoded traversal, and failed upstream dial audit.
        with (
            _MockJsonServer(lambda p, _b, _h, _n: (200, {"ok": True, "path": p}, {})) as srv,
            ApiEgressProxy(
                (parse_allowed_endpoint(f"{srv.base_url}/v1"), parse_allowed_endpoint("http://127.0.0.1:1/fail")),
                allow_loopback_for_tests=True,
            ) as proxy,
        ):
            proxy_url = proxy.proxy_url
            assert proxy_url is not None
            _, p_port_str = proxy_url.rsplit(":", 1)
            with socket.create_connection(("127.0.0.1", int(p_port_str)), timeout=3.0) as s:
                s.sendall(
                    (
                        f"POST {srv.base_url}/v1/messages HTTP/1.1\r\n"
                        "Host: 127.0.0.1\r\n"
                        "Content-Length: 0\r\n"
                        "Transfer-Encoding: chunked\r\n\r\n"
                        "0\r\n\r\n"
                    ).encode("ascii")
                )
                smug_resp = s.recv(4096).decode("latin-1")
            assert smug_resp.startswith("HTTP/1.1 403 "), smug_resp

            code_trav, _ = _http_get_via_proxy(proxy_url, f"{srv.base_url}/v1/%2e%2e/admin")
            assert code_trav == 403

            code_dial, _ = _http_get_via_proxy(proxy_url, "http://127.0.0.1:1/fail")
            assert code_dial == 502
            assert any(ev["status_code"] == 502 for ev in proxy.egress_blocked_events), proxy.egress_blocked_events

        # M6: _build_coding_container_args passes -e KEY (no =value).
        with tempfile.TemporaryDirectory(prefix="pr-m6-") as tmp:
            root = Path(tmp)
            cmd = coding_sandbox._build_coding_container_args(
                "podman",
                "/usr/bin/podman",
                container_name="test-c",
                workspace=root,
                meta_dir=root,
                sock_dir=root,
                bridge_dir=root,
                image=DEFAULT_IMAGE,
                sandbox_config=coding_sandbox.SandboxConfig(),
                selinux_enforcing=False,
                run_id=None,
                container_env={"ANTHROPIC_API_KEY": "sk-secret-do-not-expose"},
                inner_argv=("python3", "--version"),
            )
            assert "sk-secret-do-not-expose" not in " ".join(cmd)
            assert "-e" in cmd
            assert "ANTHROPIC_API_KEY" in cmd

        # L5: metered enforced eval requires transcript_dir.
        _expect_raises(
            SandboxValidationError,
            lambda: run_eval(
                EvalConfig(
                    scenario="pr01",
                    track="spec",
                    agent_argv=(sys.executable, "-c", "pass"),
                    grader_mode="local",
                    usage_mode="metered",
                    coding_network_policy="api-allowlist-proxy",
                    allowed_api_endpoints=("http://127.0.0.1:9",),
                    allow_loopback_egress_for_tests=True,
                )
            ),
        )

    def test_stream_dedup_exact_turn_cap_u0085_audit_surrogates_and_output_tail(self) -> None:
        pricing = ModelPricing(
            input_per_million_usd=Decimal("3.00"),
            cached_input_per_million_usd=Decimal("0.30"),
            output_per_million_usd=Decimal("15.00"),
        )
        with tempfile.TemporaryDirectory(prefix="pr-r2-a-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()

            # #1 & #4: 3 repeated Claude Code assistant events with same message.id count as 1 turn,
            # and result event on exact max_turns=1 does NOT falsely set cap_exceeded='turns'.
            cc_dup = root / "cc_dup.py"
            cc_dup.write_text(
                "import json\n"
                "u = {'input_tokens': 1000, 'cache_read_input_tokens': 0, "
                "'cache_creation_input_tokens': 0, 'output_tokens': 100}\n"
                "for i in range(3):\n"
                "    c = [{'type': 'tool_use', 'id': f't{i}', 'name': 'bash'}] if i == 1 "
                "else [{'type': 'text', 'text': 'x'}]\n"
                "    msg = {'id': 'msg_dup_1', 'content': c, 'usage': u}\n"
                "    print(json.dumps({'type': 'assistant', 'message': msg}))\n"
                "print(json.dumps({'type': 'result', 'total_cost_usd': 0.0045}))\n",
                encoding="utf-8",
            )
            res = StreamJsonCliAdapter(
                StreamJsonAdapterConfig(
                    cli_argv=(sys.executable, str(cc_dup)),
                    workspace=ws,
                    transcript_path=root / "dup.jsonl",
                    usage_path=root / "dup.usage.json",
                    pricing=pricing,
                    budget=BudgetLimits(max_turns=1, max_cost_usd=Decimal("1.00")),
                )
            ).run()
            assert res.ok, res
            assert res.turns == 1, res.turns
            assert res.tool_calls == 1, res.tool_calls
            assert res.cost_usd == Decimal("0.004500"), res.cost_usd
            assert res.cap_exceeded is None, res.cap_exceeded

            # #5: audit log with U+0085 parses without JSONDecodeError.
            audit_p = root / "audit.jsonl"
            audit_p.write_text(
                json.dumps(
                    {
                        "allowed": False,
                        "host": "bad.example",
                        "target": "http://bad.example/\u0085",
                        "status_code": 403,
                    },
                    ensure_ascii=False,
                )
                + "\n",
                encoding="utf-8",
            )
            allowed_cnt, blocked_cnt, blocked_evs = _read_audit_log_counts(audit_p)
            assert allowed_cnt == 0
            assert blocked_cnt == 1
            assert blocked_evs[0]["status_code"] == 403

            # #10: lone surrogate inside TranscriptWriter payload serializes safely with ensure_ascii=True.
            sur_tr = root / "surrogate.jsonl"
            with TranscriptWriter(sur_tr) as tw:
                tw.write_event("tool_result", turn=1, payload={"stdout": "ok-\ud800-end"})
                _, sha = tw.finalize()
            assert len(validate_transcript_jsonl(sur_tr, expected_sha256=sha)) == 1

            # #9: bounded run_command output keeps tail without blowing memory.
            flood = agent_adapters._tool_run_command(
                ws,
                {"command": [sys.executable, "-c", "print('A' * 200000 + 'TAIL_END')"]},
                allow_shell_tool=True,
                tool_timeout_sec=5.0,
            )
            assert flood["ok"] is True
            assert flood["stdout"].endswith("TAIL_END\n")
            assert len(flood["stdout"]) <= 16 * 1024

    def test_minimal_agent_incomplete_read_malformed_json_and_sigterm_receipt(self) -> None:
        pricing = ModelPricing(
            input_per_million_usd=Decimal("3.00"),
            cached_input_per_million_usd=Decimal("0.30"),
            output_per_million_usd=Decimal("15.00"),
        )
        with tempfile.TemporaryDirectory(prefix="pr-r2-b-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()

            # #6: IncompleteRead returns H1; malformed 200 marks cost unknown.
            inc_tr = root / "inc.jsonl"
            inc_agent = MinimalCodingAgent(
                MinimalAgentConfig(
                    provider="openai",
                    api_url="http://127.0.0.1:9/v1/chat/completions",
                    model="m",
                    workspace=ws,
                    transcript_path=inc_tr,
                    budget=BudgetLimits(max_turns=2, max_cost_usd=Decimal("1.00")),
                    pricing=pricing,
                )
            )
            with (
                mock.patch.object(agent_adapters, "_post_json", side_effect=http.client.IncompleteRead(b"")),
                TranscriptWriter(inc_tr) as tw,
            ):
                _, err_inc, maybe_billed_inc = inc_agent._call_model_once(
                    tw=tw, turn_idx=1, headers={}, body={}, timeout_sec=1.0
                )
                tw.finalize()
            assert err_inc == "H1"
            assert maybe_billed_inc is True

            mal_tr = root / "mal.jsonl"
            mal_agent = MinimalCodingAgent(
                MinimalAgentConfig(
                    provider="openai",
                    api_url="http://127.0.0.1:9/v1/chat/completions",
                    model="m",
                    workspace=ws,
                    transcript_path=mal_tr,
                    budget=BudgetLimits(max_turns=2, max_cost_usd=Decimal("1.00")),
                    pricing=pricing,
                )
            )
            with (
                mock.patch.object(agent_adapters, "_post_json", side_effect=ValueError("bad json")),
                TranscriptWriter(mal_tr) as tw,
            ):
                _, err_mal, _ = mal_agent._call_model_once(tw=tw, turn_idx=1, headers={}, body={}, timeout_sec=1.0)
                tw.finalize()
            assert err_mal == "H2"
            assert mal_agent._ledger.snapshot().cost_known is False

            # #7: SIGTERM interrupts MinimalCodingAgent blocked in HTTP call and still writes receipt.
            started_ev = root / "started"

            def _stall(
                _path: str,
                _body: dict[str, Any],
                _hdrs: dict[str, str],
                _n: int,
            ) -> tuple[int, dict[str, Any], dict[str, str]]:
                started_ev.write_text("1", encoding="utf-8")
                threading.Event().wait(10.0)
                return 200, {"choices": [{"message": {"role": "assistant", "content": "late"}}]}, {}

            with _MockJsonServer(_stall) as srv:
                min_usage = root / "min_sig.usage.json"
                min_tr = root / "min_sig.jsonl"
                proc = subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "engine.agent_adapters",
                        "minimal",
                        "--provider",
                        "openai",
                        "--api-url",
                        f"{srv.base_url}/v1/chat/completions",
                        "--model",
                        "m",
                        "--workspace",
                        str(ws),
                        "--usage-file",
                        str(min_usage),
                        "--transcript-file",
                        str(min_tr),
                        "--max-cost-usd",
                        "5.00",
                        "--max-output-tokens",
                        "64",
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                )
                try:
                    for _ in range(100):
                        if started_ev.is_file():
                            break
                        threading.Event().wait(0.05)
                    assert started_ev.is_file()
                    proc.terminate()
                    proc.wait(timeout=3.0)
                    assert min_usage.is_file()
                    receipt = json.loads(min_usage.read_text(encoding="utf-8"))
                    assert receipt["cap_exceeded"] == "timeout"
                    assert receipt["cost_usd"] > 0.0
                finally:
                    if proc.stderr is not None:
                        proc.stderr.close()

    def test_eval_runner_resolves_relative_transcript_dir_to_absolute_path(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-r2-rel-") as tmp:
            root = Path(tmp)
            # #3: relative --transcript-dir resolves properly even when agent cwd is trial workspace.
            rel_agent = root / "rel_agent.py"
            rel_agent.write_text(
                "import hashlib, json, os\n"
                "from pathlib import Path\n"
                "tp = Path(os.environ['PROOFRIG_TRANSCRIPT_FILE'])\n"
                "tp.parent.mkdir(parents=True, exist_ok=True)\n"
                "raw = (json.dumps({'seq':1,'timestamp_utc':'2026-12-25T00:00:00Z',"
                "'event_type':'session_start','turn':0,'payload':{}}) + '\\n').encode('utf-8')\n"
                "tp.write_bytes(raw)\n"
                "rec = {'cost_usd':0.01,'turns':1,'transcript_path':str(tp),"
                "'transcript_sha256':hashlib.sha256(raw).hexdigest()}\n"
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text(json.dumps(rec), encoding='utf-8')\n",
                encoding="utf-8",
            )
            prev_cwd = Path.cwd()
            os.chdir(root)
            try:
                recs = run_eval(
                    EvalConfig(
                        scenario="pr01",
                        track="spec",
                        agent_argv=(sys.executable, str(rel_agent)),
                        grader_mode="local",
                        usage_mode="metered",
                        coding_network_policy="offline-stub",
                        transcript_dir=Path("rel-transcripts"),
                    )
                )
            finally:
                os.chdir(prev_cwd)
            assert recs[0]["transcript_path"] is not None
            assert Path(recs[0]["transcript_path"]).is_absolute()
            assert Path(recs[0]["transcript_path"]).is_file()
            assert recs[0]["primary_code"] != "H2", recs[0]

    def test_truncated_tool_args_gbp_reconcile_empty_cmd_surrogates_and_http_errors(self) -> None:
        pricing = ModelPricing(
            input_per_million_usd=Decimal("3.00"),
            cached_input_per_million_usd=Decimal("0.30"),
            output_per_million_usd=Decimal("15.00"),
        )
        # #2: truncated OpenAI tool arguments and Gemini MAX_TOKENS missing parts preserve valid usage.
        oai_trunc = agent_adapters._parse_openai_chat_response(
            {
                "choices": [
                    {
                        "finish_reason": "length",
                        "message": {
                            "role": "assistant",
                            "content": "",
                            "tool_calls": [{"id": "c1", "function": {"name": "write_file", "arguments": '{"path":'}}],
                        },
                    }
                ],
                "usage": {"prompt_tokens": 100, "completion_tokens": 50},
            },
            {},
            pricing,
        )
        assert oai_trunc.cost_usd > Decimal("0")
        assert oai_trunc.tool_calls[0].parse_error is not None

        gem_empty = agent_adapters._parse_gemini_response(
            {
                "candidates": [{"finishReason": "MAX_TOKENS", "content": {}}],
                "usageMetadata": {"promptTokenCount": 100, "candidatesTokenCount": 50},
            },
            {},
            pricing,
        )
        assert gem_empty.cost_usd > Decimal("0")
        assert gem_empty.tool_calls == ()

        # #5: reconcile_cumulative_cost without FX rate marks GBP incomplete for delta_gbp=None,
        # while explicit delta_gbp=0 keeps GBP complete (with or without FX).
        gbp_ledger = BudgetLedger(
            BudgetLimits(
                max_turns=3,
                max_cost_usd=Decimal("5.00"),
                max_total_cost_gbp=Decimal("1.00"),
            )
        )
        gbp_ledger.record_turn(cost_usd=Decimal("0.10"), cost_gbp=Decimal("0.08"))
        gbp_ledger.reconcile_cumulative_cost(delta_usd=Decimal("0.05"), delta_gbp=Decimal("0"))
        assert gbp_ledger.snapshot().cost_gbp == Decimal("0.080000")
        gbp_fx_ledger = BudgetLedger(
            BudgetLimits(
                max_turns=3,
                max_cost_usd=Decimal("5.00"),
                max_total_cost_gbp=Decimal("1.00"),
                fx_usd_to_gbp=Decimal("0.80"),
            )
        )
        gbp_fx_ledger.record_turn(cost_usd=Decimal("0.10"), cost_gbp=Decimal("0.08"))
        gbp_fx_ledger.reconcile_cumulative_cost(delta_usd=Decimal("0.05"), delta_gbp=Decimal("0"))
        assert gbp_fx_ledger.snapshot().cost_gbp == Decimal("0.080000")
        gbp_ledger.reconcile_cumulative_cost(delta_usd=Decimal("0.05"), delta_gbp=None)
        assert gbp_ledger.snapshot().cost_gbp is None

        with tempfile.TemporaryDirectory(prefix="pr-r3-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()

            # #6: empty command list returns structured tool error instead of IndexError.
            empty_res = agent_adapters._tool_run_command(
                ws, {"command": []}, allow_shell_tool=True, tool_timeout_sec=5.0
            )
            assert empty_res["ok"] is False

            # #2: truncated tool arg executes back to model as error while turn succeeds;
            # #3: lone surrogate survives turn-2 estimation and HTTP serialization.
            def _mock_oai(
                _path: str,
                _body: dict[str, Any],
                _hdrs: dict[str, str],
                n: int,
            ) -> tuple[int, dict[str, Any], dict[str, str]]:
                if n == 1:
                    return (
                        200,
                        {
                            "choices": [
                                {
                                    "finish_reason": "tool_calls",
                                    "message": {
                                        "role": "assistant",
                                        "content": "bad-\ud800-text",
                                        "tool_calls": [
                                            {"id": "c1", "function": {"name": "write_file", "arguments": '{"bad'}}
                                        ],
                                    },
                                }
                            ],
                            "usage": {"prompt_tokens": 100, "completion_tokens": 20},
                        },
                        {},
                    )
                return (
                    200,
                    {
                        "choices": [
                            {
                                "finish_reason": "stop",
                                "message": {"role": "assistant", "content": "recovered"},
                            }
                        ],
                        "usage": {"prompt_tokens": 100, "completion_tokens": 10},
                    },
                    {},
                )

            with _MockJsonServer(_mock_oai) as srv:
                res_ok = MinimalCodingAgent(
                    MinimalAgentConfig(
                        provider="openai",
                        api_url=f"{srv.base_url}/v1/chat/completions",
                        model="m",
                        workspace=ws,
                        transcript_path=root / "r3.jsonl",
                        usage_path=root / "r3.usage.json",
                        budget=BudgetLimits(max_turns=3, max_cost_usd=Decimal("5.00")),
                        pricing=pricing,
                        max_output_tokens=64,
                    )
                ).run()
            assert res_ok.ok, res_ok
            assert res_ok.turns == 2
            assert res_ok.cost_usd > Decimal("0")
            tr_events = validate_transcript_jsonl(res_ok.transcript_path, expected_sha256=res_ok.transcript_sha256)
            assert any(
                ev["event_type"] == "tool_result"
                and "Malformed or truncated tool arguments JSON"
                in str(ev["payload"].get("result", {}).get("error", ""))
                for ev in tr_events
            ), tr_events

            # Round 4 #2: HTTPError with unreadable/reset body classifies H1 and still writes usage receipt.
            broken_503 = urllib.error.HTTPError(
                "http://127.0.0.1:9/v1/chat/completions",
                503,
                "Service Unavailable",
                hdrs=http.client.HTTPMessage(),
                fp=None,
            )
            err_usage = root / "err503.usage.json"
            err_agent = MinimalCodingAgent(
                MinimalAgentConfig(
                    provider="openai",
                    api_url="http://127.0.0.1:9/v1/chat/completions",
                    model="m",
                    workspace=ws,
                    transcript_path=root / "err503.jsonl",
                    usage_path=err_usage,
                    budget=BudgetLimits(max_turns=2, max_cost_usd=Decimal("5.00")),
                    pricing=pricing,
                    max_output_tokens=64,
                )
            )
            with (
                mock.patch.object(broken_503, "read", side_effect=ConnectionResetError("reset")),
                mock.patch.object(agent_adapters, "_post_json", side_effect=broken_503),
            ):
                res_503 = err_agent.run()
            assert res_503.infra_error == "H1"
            assert err_usage.is_file()

            # #4: response-phase IncompleteRead returns H1 AND charges pre-call estimate (not $0).
            inc_agent = MinimalCodingAgent(
                MinimalAgentConfig(
                    provider="openai",
                    api_url="http://127.0.0.1:9/v1/chat/completions",
                    model="m",
                    workspace=ws,
                    transcript_path=root / "inc_run.jsonl",
                    usage_path=root / "inc_run.usage.json",
                    budget=BudgetLimits(max_turns=2, max_cost_usd=Decimal("5.00")),
                    pricing=pricing,
                    max_output_tokens=64,
                )
            )
            with mock.patch.object(agent_adapters, "_post_json", side_effect=http.client.IncompleteRead(b"")):
                res_inc = inc_agent.run()
            assert res_inc.infra_error == "H1"
            assert res_inc.cost_usd > Decimal("0"), res_inc


class CodingSandboxContainerE2ETests(unittest.TestCase):
    """Live OCI container tests for `--network=none` and UDS-bridged allowlist egress."""

    def test_network_none_container_blocks_direct_external_socket(self) -> None:
        try:
            _rt_name, rt_bin = detect_runtime()
        except SandboxError as exc:
            self.skipTest(f"No operational OCI runtime available: {exc}")

        proc = subprocess.run(
            [
                rt_bin,
                "run",
                "--rm",
                "--pull=never",
                "--network",
                "none",
                "--read-only",
                "--cap-drop",
                "ALL",
                "--security-opt",
                "no-new-privileges:true",
                DEFAULT_IMAGE,
                "python3",
                "-c",
                (
                    "import errno, socket\n"
                    "s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n"
                    "s.settimeout(2.0)\n"
                    "try:\n"
                    "    s.connect(('1.1.1.1', 443))\n"
                    "    raise SystemExit(9)\n"
                    "except OSError as exc:\n"
                    "    assert exc.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH, errno.EACCES), exc\n"
                    "finally:\n"
                    "    s.close()\n"
                ),
            ],
            capture_output=True,
            text=True,
            timeout=20.0,
            check=False,
        )
        assert proc.returncode == 0, (proc.stdout, proc.stderr)

    def test_api_allowlist_oci_direct_fail_unallowed_403_and_allowlisted_success(self) -> None:
        try:
            detect_runtime()
        except SandboxError as exc:
            self.skipTest(f"No operational OCI runtime available: {exc}")

        uds_ok, uds_err = probe_oci_uds_connect(image=DEFAULT_IMAGE)
        assert uds_ok, f"OCI UDS probe failed: {uds_err}"

        with (
            tempfile.TemporaryDirectory(prefix="pr-oci-e2e-") as tmp,
            _MockJsonServer(lambda p, _b, _h, _n: (200, {"ok": True, "path": p}, {})) as srv,
        ):
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir(mode=0o755)
            meta = root / "meta"
            meta.mkdir(mode=0o755)

            probe_code = (
                "import errno, json, os, socket, urllib.error, urllib.request\n"
                "from pathlib import Path\n"
                "# 1. Direct outbound TCP must fail inside --network=none.\n"
                "s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n"
                "s.settimeout(2.0)\n"
                "try:\n"
                "    s.connect(('1.1.1.1', 443))\n"
                "    raise SystemExit(11)\n"
                "except OSError as exc:\n"
                "    assert exc.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH, errno.EACCES)\n"
                "finally:\n"
                "    s.close()\n"
                "# 2. Mounted egress socket directory must be read-only (container cannot unlink proxy.sock).\n"
                "try:\n"
                "    Path('/run/proofrig-egress/proxy.sock').unlink()\n"
                "    raise SystemExit(13)\n"
                "except OSError:\n"
                "    pass\n"
                "# 3. Allowlisted endpoint via loopback->UDS bridge succeeds.\n"
                "proxy = urllib.request.ProxyHandler({'http': os.environ['HTTP_PROXY']})\n"
                "opener = urllib.request.build_opener(proxy)\n"
                f"with opener.open('{srv.base_url}/v1/messages', timeout=5) as resp:\n"
                "    assert resp.status == 200\n"
                "    assert json.loads(resp.read().decode('utf-8'))['ok'] is True\n"
                "# 4. Non-allowlisted proxy target returns 403.\n"
                "try:\n"
                "    opener.open('http://example.com/blocked', timeout=5)\n"
                "    raise SystemExit(12)\n"
                "except urllib.error.HTTPError as exc:\n"
                "    assert exc.code == 403\n"
            )
            res = run_agent_in_coding_oci(
                argv=("python3", "-c", probe_code),
                workspace=ws,
                meta_dir=meta,
                env={"PROOFRIG_USAGE_FILE": str(meta / "usage.json")},
                allowed_endpoints=(f"{srv.base_url}/v1/messages",),
                timeout_sec=30.0,
                image=DEFAULT_IMAGE,
                allow_loopback_for_tests=True,
            )
            assert res.launched, res
            assert res.exit_code == 0, res
            assert res.egress_allowed_count == 1, res
            assert res.egress_blocked_count == 1, res
            assert res.egress_blocked_events[0]["host"] == "example.com", res


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        unittest.main()
