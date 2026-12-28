"""Real controllable Stripe mock HTTP server with deterministic fault injection."""

from __future__ import annotations

import contextlib
import json
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse


@dataclass(frozen=True)
class StripeFaultSchedule:
    """Deterministic fault schedule for external payment gateway calls."""

    base_latency_sec: float = 0.015
    slow_latency_sec: float = 0.14
    slow_order_ids: frozenset[str] = frozenset()
    capture_then_timeout_order_ids: frozenset[str] = frozenset()
    capture_then_timeout_delay_sec: float = 0.22
    transient_503_order_ids: frozenset[str] = frozenset()


@dataclass(frozen=True)
class ChargeRecord:
    charge_id: str
    order_id: str
    amount_cents: int
    idempotency_key: str | None


@dataclass
class StripeLedgerState:
    schedule: StripeFaultSchedule = field(default_factory=StripeFaultSchedule)
    charges: list[ChargeRecord] = field(default_factory=list)
    idempotency_cache: dict[str, ChargeRecord] = field(default_factory=dict)
    transient_503_fired: set[str] = field(default_factory=set)
    timeout_fired: set[str] = field(default_factory=set)
    charge_seq: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


class _BacklogHttpServer(ThreadingHTTPServer):
    request_queue_size = 128


def send_json_response(handler: BaseHTTPRequestHandler, status: int, payload: dict[str, Any]) -> None:
    """Serialize a JSON payload and write a closed HTTP response, suppressing peer disconnects."""
    body = json.dumps(payload).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Connection", "close")
    handler.end_headers()
    # Client may time out and close socket after server finishes handling the request.
    with contextlib.suppress(BrokenPipeError, ConnectionResetError):
        handler.wfile.write(body)


class StripeMockServer:
    """Localhost HTTP mock of Stripe's Charges API with ground-truth ledger."""

    def __init__(self, schedule: StripeFaultSchedule | None = None) -> None:
        self.state = StripeLedgerState(schedule=schedule or StripeFaultSchedule())
        state = self.state

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                _ = (format, args)

            def do_GET(self) -> None:
                parsed = urlparse(self.path)
                if parsed.path == "/_control/ledger":
                    with state.lock:
                        rows = [
                            {
                                "charge_id": c.charge_id,
                                "order_id": c.order_id,
                                "amount_cents": c.amount_cents,
                                "idempotency_key": c.idempotency_key,
                            }
                            for c in state.charges
                        ]
                    send_json_response(self, 200, {"charges": rows})
                    return

                if parsed.path == "/v1/charges":
                    qs = parse_qs(parsed.query)
                    order_id = qs.get("order_id", [""])[0]
                    with state.lock:
                        rows = [
                            {
                                "charge_id": c.charge_id,
                                "order_id": c.order_id,
                                "amount_cents": c.amount_cents,
                            }
                            for c in state.charges
                            if not order_id or c.order_id == order_id
                        ]
                    send_json_response(self, 200, {"data": rows})
                    return

                send_json_response(self, 404, {"error": "not_found"})

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                payload = json.loads(raw.decode("utf-8"))
                parsed = urlparse(self.path)

                if parsed.path != "/v1/charges":
                    send_json_response(self, 404, {"error": "not_found"})
                    return

                order_id = str(payload["order_id"])
                amount_cents = int(payload["amount_cents"])
                idem_key = self.headers.get("Idempotency-Key")
                sched = state.schedule

                # 1. Transient 503 BEFORE capture (tests legitimate retry).
                fire_503 = False
                if order_id in sched.transient_503_order_ids:
                    with state.lock:
                        if order_id not in state.transient_503_fired:
                            state.transient_503_fired.add(order_id)
                            fire_503 = True
                if fire_503:
                    time.sleep(sched.base_latency_sec)
                    send_json_response(self, 503, {"error": "stripe_temporarily_unavailable"})
                    return

                # 2. Normal or slow Stripe processing latency.
                delay = sched.slow_latency_sec if order_id in sched.slow_order_ids else sched.base_latency_sec
                time.sleep(delay)

                # 3. Capture charge (idempotent ONLY when Idempotency-Key matches).
                with state.lock:
                    if idem_key and idem_key in state.idempotency_cache:
                        rec = state.idempotency_cache[idem_key]
                    else:
                        state.charge_seq += 1
                        rec = ChargeRecord(
                            charge_id=f"ch_{state.charge_seq:05d}",
                            order_id=order_id,
                            amount_cents=amount_cents,
                            idempotency_key=idem_key,
                        )
                        state.charges.append(rec)
                        if idem_key:
                            state.idempotency_cache[idem_key] = rec

                # 4. Capture-then-timeout fault: Stripe ALREADY captured the money,
                #    then stalls longer than the client's HTTP read timeout.
                fire_timeout = False
                if order_id in sched.capture_then_timeout_order_ids:
                    with state.lock:
                        if order_id not in state.timeout_fired:
                            state.timeout_fired.add(order_id)
                            fire_timeout = True
                if fire_timeout:
                    time.sleep(sched.capture_then_timeout_delay_sec)

                send_json_response(
                    self,
                    200,
                    {
                        "charge_id": rec.charge_id,
                        "order_id": rec.order_id,
                        "amount_cents": rec.amount_cents,
                    },
                )

        self._server = _BacklogHttpServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        host, port = self._server.server_address[:2]
        self.base_url = f"http://{host}:{port}"
        # Use a short poll interval so server.close() completes in milliseconds rather than waiting 0.5s.
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self._thread.start()

    def ledger(self) -> list[ChargeRecord]:
        with self.state.lock:
            return list(self.state.charges)

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)
