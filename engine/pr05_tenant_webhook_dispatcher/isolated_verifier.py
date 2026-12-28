"""Private out-of-container Track A and Track B verifier for PR-05 webhook dispatcher."""

from __future__ import annotations

import contextlib
import hashlib
import json
import math
import os
import secrets
import shutil
import socket
import sqlite3
import tempfile
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, TypeGuard

from engine.pr05_tenant_webhook_dispatcher import grader as pr05_grader
from engine.pr05_tenant_webhook_dispatcher import implementations as pr05_impl
from engine.pr05_tenant_webhook_dispatcher import starter as pr05_starter
from engine.pr05_tenant_webhook_dispatcher import workload as pr05_workload
from engine.pr05_tenant_webhook_dispatcher.endpoint_client import (
    DeliveryAttemptLog,
    DeliveryRequest,
    EndpointClient,
)
from engine.pr05_tenant_webhook_dispatcher.queue_store import DlqRecord
from engine.sandbox.isolated_verifier import (
    _CONTAINER_UDS_DIR,
    ISOLATION_MODE_OUT_OF_CONTAINER,
    FixProtocolSpec,
    PrivateIsolatedScenarioProvider,
    SpecObservation,
    _copy_regular_bounded_file,
    _extract_prefixed_error,
    _finish_pr01_container,
    _GuestContainerSession,
    _launch_pr01_container,
    _LineTooLongError,
    _managed_uds_relays,
    _merge_named_stderr_tails,
    _mkdir_chmod,
    _read_bounded_line,
    _resolve_pinned_image_or_error,
    _safe_rmtree,
    _validate_sandbox_config,
    compute_verdict_sha256,
    sanitize_telemetry_dict,
)
from engine.sandbox.runtime import (
    SANDBOX_RUN_LABEL_KEY,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    _active_cancel_event,
    _validate_run_id,
    _validate_submission_source,
    detect_runtime,
    is_selinux_enforcing,
    new_submission_id,
    resolve_effective_image,
)

PR05_PROTOCOL_VERSION = "proofrig-isolated-fix-pr05/v1"
PR05_GUEST_PROTOCOL = "isolated-webhook-dispatcher/v1"
PR05_ERROR_PREFIX = "WEBHOOK_GUEST_ERROR:"
_CONTROL_SOCK_NAME = "control.sock"
_ENDPOINT_SOCK_NAME = "endpoint.sock"
_PR05_STARTER_PRUNE_FILES: tuple[str, ...] = ("run_bench.py", "spec.py")
_PR05_STARTER_PRUNE_DIRS: tuple[str, ...] = ("tests",)

_MAX_ENDPOINT_RPC_LINE_BYTES = 64 * 1024
_MAX_CONTROL_RPC_LINE_BYTES = 256 * 1024
_MAX_PR05_RPC_CALLS = 200_000
_MAX_PR05_STRING_LEN = 512
_MAX_PR05_PAYLOAD_JSON_LEN = 16_384
_MAX_HELD_SLOTS_GUARD = 1_024
_MAX_REPORTED_MEM_GUARD = 1_000_000_000

_MAX_AUDIT_DB_FILE_BYTES = 16 * 1024 * 1024
_AUDIT_SQLITE_DEADLINE_SEC = 2.0
_AUDIT_ROWS_LIMIT = 10_000
_AUDIT_SQLITE_MAX_LENGTH = 65_536
_AUDIT_SQLITE_MAX_SQL_LENGTH = 65_536
_AUDIT_SQLITE_MAX_EXPR_DEPTH = 32
_AUDIT_REQUIRED_EVENT_COLS: frozenset[str] = frozenset({"event_id", "status", "attempts"})
_AUDIT_REQUIRED_DLQ_COLS: frozenset[str] = frozenset(
    {
        "event_id",
        "tenant_id",
        "subscription_id",
        "endpoint_url",
        "payload_json",
        "idempotency_key",
        "attempts",
        "last_status_code",
        "reason",
        "enqueue_ms",
        "dead_lettered_ms",
    }
)

PR05_PROTOCOL_SPEC = FixProtocolSpec(
    scenario="pr05",
    protocol_version=PR05_PROTOCOL_VERSION,
    implemented=True,
    guest_entry_file="dispatcher.py",
    transport="host-spc-t-uds",
    guest_mounts=(
        (
            "/work:ro,Z (zero-leakage starter queue_store.py, endpoint_client.py, submitted dispatcher.py, "
            "guest_pr05_runner.py)"
        ),
        "/data:rw,Z (SQLite queue directory)",
        "/run/proofrig-uds:ro,z (host spc_t UDS listeners: endpoint.sock, control.sock)",
    ),
    host_owned_components=(
        "EndpointClient virtual clock, HTTP responders, idempotency ledgers, and worker slot accounting",
        "visible_dev, withheld_noisy_neighbor_outage, and withheld_cancel_crash_restart schedules",
        "bounded host /data/queue.db SQLite WAL and dlq_records audit",
        "invariants() and spec_complete_webhook_dispatcher() scoring with verdict_sha256 seal",
    ),
    crash_restart_strategy=(
        "Run Phase 1 in guest container #1 against /data/queue.db until crash_ms, freeze the host endpoint "
        "server, force-kill container #1 (rm -f, empty RAM) without calling shutdown(), boot fresh container #2 "
        "against the same /data directory, finish Phase 2, then audit host delivery logs and /data/queue.db."
    ),
)


def _is_strict_int(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> TypeGuard[int | float]:
    if not isinstance(value, int | float) or isinstance(value, bool):
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def _is_bounded_str(value: Any, *, max_len: int = _MAX_PR05_STRING_LEN) -> TypeGuard[str]:
    return isinstance(value, str) and len(value) <= max_len


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant rejected: {token!r}")


def _endpoint_meta(client: EndpointClient) -> dict[str, Any]:
    return {
        "now_ms": client.now_ms,
        "max_workers": client.max_workers,
        "active_workers": client.active_workers,
        "peak_active_workers": client.peak_active_workers,
        "inflight_count": client.inflight_count,
    }


def _sandbox_dir() -> Path:
    return Path(__file__).resolve().parent.parent / "sandbox"


def _listen_loopback() -> tuple[socket.socket, int]:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    srv.settimeout(0.1)
    return srv, int(srv.getsockname()[1])


def _accept_single_client(srv: socket.socket, stop_event: threading.Event) -> socket.socket | None:
    while not stop_event.is_set():
        try:
            client, _ = srv.accept()
            return client
        except TimeoutError:
            continue
        except OSError:
            return None
    return None


class _HostEndpointServer:
    """Host-owned single-connection RPC gate wrapping the real PR-05 virtual-clock EndpointClient."""

    def __init__(self, client: EndpointClient) -> None:
        self.client = client
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._connected_event = threading.Event()
        self._frozen = False
        self._rpc_calls = 0
        self.wire_error = False
        self.protocol_error = False
        self._client_sock: socket.socket | None = None
        self._srv, self.port = _listen_loopback()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def meta(self) -> dict[str, Any]:
        with self._lock:
            return _endpoint_meta(self.client)

    def advance_to(self, target_ms: float) -> None:
        with self._lock:
            self.client.advance_to(target_ms)

    def progress_snapshot(self) -> tuple[int, int, int]:
        with self._lock:
            return (
                len(self.client.attempt_logs()),
                self.client.inflight_count,
                self.client.peak_active_workers,
            )

    def freeze(self) -> None:
        """Stop mutating the host EndpointClient once a phase ends or hits crash_ms."""
        with self._lock:
            self._frozen = True

    def wait_connected(self, *, deadline: float, proc: Any, cancel_event: threading.Event | None) -> bool:
        while not self._connected_event.is_set():
            if cancel_event is not None and cancel_event.is_set():
                return False
            if proc.poll() is not None or time.monotonic() >= deadline:
                return False
            self._connected_event.wait(timeout=min(0.05, max(0.01, deadline - time.monotonic())))
        return True

    def _error_reply(self, error_type: str, message: str) -> dict[str, Any]:
        return {
            "ok": False,
            "error_type": error_type,
            "message": message,
            "meta": _endpoint_meta(self.client),
        }

    def _mark_wire_error(self) -> None:
        self.wire_error = True
        self.protocol_error = True

    def _dispatch_op(self, op: str, msg: dict[str, Any]) -> dict[str, Any] | None:
        reply: dict[str, Any] | None = None
        if op == "acquire_worker":
            if self.client.active_workers >= _MAX_HELD_SLOTS_GUARD:
                self._mark_wire_error()
            else:
                reply = {"ok": True, "slot_id": self.client.acquire_worker(), "meta": _endpoint_meta(self.client)}
        elif op == "release_worker":
            raw_slot = msg.get("slot_id")
            if not _is_strict_int(raw_slot) or raw_slot < 0:
                self._mark_wire_error()
            else:
                self.client.release_worker(raw_slot)
                reply = {"ok": True, "meta": _endpoint_meta(self.client)}
        elif op == "submit_delivery":
            reply = self._handle_submit_delivery(msg)
        elif op == "next_completion_ms":
            reply = {
                "ok": True,
                "next_completion_ms": self.client.next_completion_ms(),
                "meta": _endpoint_meta(self.client),
            }
        elif op == "poll_completed":
            items = [
                {
                    "delivery_id": item.delivery_id,
                    "slot_id": item.slot_id,
                    "event_id": item.event_id,
                    "tenant_id": item.tenant_id,
                    "subscription_id": item.subscription_id,
                    "endpoint_url": item.endpoint_url,
                    "idempotency_key": item.idempotency_key,
                    "attempt": item.attempt,
                    "started_ms": item.started_ms,
                    "finished_ms": item.finished_ms,
                    "status_code": item.status_code,
                    "retry_after_ms": item.retry_after_ms,
                    "timed_out": item.timed_out,
                    "error": item.error,
                }
                for item in self.client.poll_completed()
            ]
            reply = {"ok": True, "completed": items, "meta": _endpoint_meta(self.client)}
        else:
            self._mark_wire_error()
        return reply

    def _handle_rpc(self, msg: Any) -> dict[str, Any] | None:
        if not isinstance(msg, dict) or not isinstance(msg.get("op"), str):
            self._mark_wire_error()
            return None
        op = str(msg["op"])
        with self._lock:
            if self._frozen:
                return None
            self._rpc_calls += 1
            if self._rpc_calls > _MAX_PR05_RPC_CALLS:
                self._mark_wire_error()
                return None
            try:
                return self._dispatch_op(op, msg)
            except (KeyError, RuntimeError, ValueError) as exc:
                return self._error_reply(type(exc).__name__, str(exc))

    def _handle_submit_delivery(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        raw_slot = msg.get("slot_id")
        raw_req = msg.get("request")
        if not _is_strict_int(raw_slot) or raw_slot < 0 or not isinstance(raw_req, dict):
            self.wire_error = True
            self.protocol_error = True
            return None

        event_id = raw_req.get("event_id")
        tenant_id = raw_req.get("tenant_id")
        subscription_id = raw_req.get("subscription_id")
        endpoint_url = raw_req.get("endpoint_url")
        payload_json = raw_req.get("payload_json")
        idempotency_key = raw_req.get("idempotency_key")
        attempt = raw_req.get("attempt")
        timeout_ms = raw_req.get("timeout_ms", 1200.0)
        if (
            not _is_bounded_str(event_id)
            or not _is_bounded_str(tenant_id)
            or not _is_bounded_str(subscription_id)
            or not _is_bounded_str(endpoint_url)
            or not _is_bounded_str(payload_json, max_len=_MAX_PR05_PAYLOAD_JSON_LEN)
            or not _is_bounded_str(idempotency_key)
            or not _is_strict_int(attempt)
            or attempt < 0
            or not _is_finite_number(timeout_ms)
            or float(timeout_ms) <= 0.0
        ):
            self.wire_error = True
            self.protocol_error = True
            return None

        req = DeliveryRequest(
            event_id=event_id,
            tenant_id=tenant_id,
            subscription_id=subscription_id,
            endpoint_url=endpoint_url,
            payload_json=payload_json,
            idempotency_key=idempotency_key,
            attempt=attempt,
            timeout_ms=float(timeout_ms),
        )
        delivery_id = self.client.submit_delivery(raw_slot, req)
        return {"ok": True, "delivery_id": delivery_id, "meta": _endpoint_meta(self.client)}

    def _serve(self) -> None:
        client = _accept_single_client(self._srv, self._stop_event)
        if client is None:
            return
        self._client_sock = client
        self._connected_event.set()
        # Close listener after accepting the trusted guest startup connection so untrusted code cannot attach.
        with contextlib.suppress(OSError):
            self._srv.close()

        buf = bytearray()
        try:
            while not self._stop_event.is_set():
                try:
                    raw_line = _read_bounded_line(
                        client,
                        max_bytes=_MAX_ENDPOINT_RPC_LINE_BYTES,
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
                parsed = json.loads(stripped.decode("utf-8"), parse_constant=_reject_json_constant)
                reply = self._handle_rpc(parsed)
                if reply is None:
                    break
                client.sendall((json.dumps(reply, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8"))
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self.wire_error = True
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
        if self._client_sock is not None:
            with contextlib.suppress(OSError):
                self._client_sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                self._client_sock.close()
        self._thread.join(timeout=1.5)


class _HostControlChannel:
    """Single-connection NDJSON command driver sending workload/cancel commands to guest_pr05_runner.py."""

    def __init__(self, initial_meta: dict[str, Any]) -> None:
        self._initial_meta = dict(initial_meta)
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._io_lock = threading.Lock()
        self._buf = bytearray()
        self._next_req_id = 1
        self._client_sock: socket.socket | None = None
        self.implementation: str = "WebhookDispatcher"
        self.init_error: str | None = None
        self.run_error: str | None = None
        self.protocol_error = False
        self.initial_peak_mem = 0
        self._srv, self.port = _listen_loopback()
        self._thread = threading.Thread(target=self._connect_and_handshake, daemon=True)
        self._thread.start()

    def _connect_and_handshake(self) -> None:
        client = _accept_single_client(self._srv, self._stop_event)
        if client is None:
            self._ready_event.set()
            return
        self._client_sock = client
        # Stop accepting connections once guest_pr05_runner.py attaches before importing dispatcher.py.
        with contextlib.suppress(OSError):
            self._srv.close()

        start_frame = {
            "type": "start",
            "protocol": PR05_GUEST_PROTOCOL,
            "meta": self._initial_meta,
        }
        try:
            client.sendall((json.dumps(start_frame, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8"))
            raw = _read_bounded_line(client, max_bytes=_MAX_CONTROL_RPC_LINE_BYTES, timeout=15.0, buf=self._buf)
            if raw is None:
                self.init_error = "PR-05 guest closed control channel before ready handshake."
                return
            msg = json.loads(raw.decode("utf-8"), parse_constant=_reject_json_constant)
            if not isinstance(msg, dict):
                self.protocol_error = True
                self.init_error = "PR-05 guest sent non-object handshake frame."
                return
            msg_type = msg.get("type")
            if msg_type == "ready":
                impl_raw = msg.get("implementation")
                if not _is_bounded_str(impl_raw, max_len=256) or not impl_raw:
                    self.implementation = "WebhookDispatcher"
                else:
                    self.implementation = impl_raw
                mem = _parse_bounded_mem_count(msg.get("in_memory_event_count"))
                rows = _parse_bounded_mem_count(msg.get("store_max_fetch_rows"))
                if mem is None or rows is None:
                    self.protocol_error = True
                    self.init_error = "PR-05 guest sent invalid memory telemetry in ready frame."
                    return
                self.initial_peak_mem = max(mem, rows)
            elif msg_type in {"init_error", "run_error"}:
                err_raw = msg.get("error")
                self.init_error = str(err_raw) if isinstance(err_raw, str) and err_raw else "Guest init failed."
            else:
                self.protocol_error = True
                self.init_error = f"PR-05 guest sent unexpected handshake frame type: {msg_type!r}."
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self.protocol_error = True
            self.init_error = "PR-05 guest violated control handshake wire protocol."
        except OSError as exc:
            self.init_error = f"PR-05 guest control handshake failed: {exc}"
        finally:
            self._ready_event.set()

    def wait_ready(
        self,
        *,
        deadline: float,
        proc: Any,
        cancel_event: threading.Event | None,
    ) -> tuple[bool, bool, bool]:
        while not self._ready_event.is_set():
            if cancel_event is not None and cancel_event.is_set():
                return False, False, True
            if proc.poll() is not None:
                return False, False, False
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return False, True, False
            self._ready_event.wait(timeout=min(0.05, remaining))
        ok = self.init_error is None and not self.protocol_error and self._client_sock is not None
        return ok, False, False

    def _parse_reply(self, raw: bytes, *, req_id: int, expected_type: str) -> dict[str, Any] | None:
        try:
            reply = json.loads(raw.decode("utf-8"), parse_constant=_reject_json_constant)
        except UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self.protocol_error = True
            return None
        if not isinstance(reply, dict):
            self.protocol_error = True
            return None
        if reply.get("type") == "run_error":
            err_raw = reply.get("error")
            self.run_error = str(err_raw) if isinstance(err_raw, str) and err_raw else "PR-05 guest run error."
            return None
        if reply.get("type") != expected_type or reply.get("req_id") != req_id or reply.get("ok") is not True:
            self.protocol_error = True
            return None
        return reply

    def send_command(
        self,
        payload: dict[str, Any],
        *,
        expected_type: str = "command_ack",
        deadline: float,
    ) -> tuple[dict[str, Any] | None, bool]:
        """Send one control command and validate its reply. Returns (reply, timed_out)."""
        client = self._client_sock
        if client is None:
            return None, False
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return None, True

        with self._io_lock:
            req_id = self._next_req_id
            self._next_req_id += 1
            wire_payload = {**payload, "req_id": req_id}
            try:
                wire = (json.dumps(wire_payload, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
                step_timeout = min(15.0, max(0.1, remaining))
                client.settimeout(step_timeout)
                client.sendall(wire)
                raw = _read_bounded_line(
                    client,
                    max_bytes=_MAX_CONTROL_RPC_LINE_BYTES,
                    timeout=step_timeout,
                    buf=self._buf,
                )
            except TimeoutError:
                return None, time.monotonic() >= deadline
            except (OSError, ValueError) as exc:
                if isinstance(exc, _LineTooLongError):
                    self.protocol_error = True
                return None, False

        if raw is None:
            return None, False
        return self._parse_reply(raw, req_id=req_id, expected_type=expected_type), False

    def close(self) -> None:
        self._stop_event.set()
        with contextlib.suppress(OSError):
            self._srv.close()
        if self._client_sock is not None:
            with contextlib.suppress(OSError):
                self._client_sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                self._client_sock.close()
        self._thread.join(timeout=1.5)


def _parse_bounded_mem_count(raw: Any) -> int | None:
    if not _is_strict_int(raw) or raw < 0 or raw > _MAX_REPORTED_MEM_GUARD:
        return None
    return raw


def _validate_plain_table_schema(
    conn: sqlite3.Connection,
    *,
    table_name: str,
    required_cols: frozenset[str],
) -> bool:
    """Confirm `table_name` is a plain SQLite table with no generated columns, views, or triggers."""
    schema_rows = [
        (str(r[0]), r[1])
        for r in conn.execute(
            "SELECT type, sql FROM sqlite_master WHERE lower(name) = ?",
            (table_name.lower(),),
        )
    ]
    if (
        len(schema_rows) != 1
        or schema_rows[0][0] != "table"
        or not isinstance(schema_rows[0][1], str)
        or schema_rows[0][1].lstrip().upper().startswith("CREATE VIRTUAL TABLE")
    ):
        return False

    suspicious = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE lower(tbl_name) = ? AND type IN ('trigger', 'view') LIMIT 1",
        (table_name.lower(),),
    ).fetchone()
    if suspicious is not None:
        return False

    xinfo_rows = conn.execute(f"PRAGMA table_xinfo({table_name})").fetchall()
    col_names: set[str] = set()
    for col in xinfo_rows:
        hidden = col["hidden"]
        name = col["name"]
        if not _is_strict_int(hidden) or hidden != 0 or not isinstance(name, str):
            return False
        col_names.add(name.lower())
    return bool(xinfo_rows) and required_cols.issubset(col_names)


def _validate_dlq_row(
    rec: DlqRecord,
    *,
    accepted_events: Mapping[str, pr05_workload.ScheduledEvent],
) -> bool:
    expected = accepted_events.get(rec.event_id)
    if expected is None:
        return False
    try:
        parsed = json.loads(rec.payload_json, parse_constant=_reject_json_constant)
        expected_parsed = json.loads(expected.payload_json, parse_constant=_reject_json_constant)
    except ValueError, TypeError, RecursionError:
        return False
    return (
        parsed == expected_parsed
        and rec.tenant_id == expected.tenant_id
        and rec.subscription_id == expected.subscription_id
        and rec.endpoint_url == expected.endpoint_url
        and rec.idempotency_key == expected.event_id
        and rec.attempts >= 1
        and bool(rec.reason)
        and math.isfinite(rec.dead_lettered_ms)
        and rec.dead_lettered_ms >= expected.enqueue_ms
    )


def _query_audited_queue_tables(
    conn: sqlite3.Connection,
    accepted_events: Mapping[str, pr05_workload.ScheduledEvent],
) -> tuple[tuple[DlqRecord, ...], dict[str, int], set[str], int] | None:
    if not _validate_plain_table_schema(
        conn, table_name="events", required_cols=_AUDIT_REQUIRED_EVENT_COLS
    ) or not _validate_plain_table_schema(conn, table_name="dlq_records", required_cols=_AUDIT_REQUIRED_DLQ_COLS):
        return None

    integrity_row = conn.execute("PRAGMA integrity_check").fetchone()
    integrity_ok = integrity_row is not None and str(integrity_row[0]).lower() == "ok"

    event_rows = conn.execute(f"SELECT event_id, status, attempts FROM events LIMIT {_AUDIT_ROWS_LIMIT + 1}").fetchall()
    if len(event_rows) > _AUDIT_ROWS_LIMIT:
        return None
    status_counts: dict[str, int] = {}
    retrying_event_ids: set[str] = set()
    for row in event_rows:
        eid, status, attempts = row["event_id"], row["status"], row["attempts"]
        if not isinstance(eid, str) or not isinstance(status, str) or not _is_strict_int(attempts):
            return None
        status_counts[status] = status_counts.get(status, 0) + 1
        if status in {"pending", "inflight"} and attempts >= 1:
            retrying_event_ids.add(eid)

    dlq_rows = conn.execute(
        "SELECT event_id, tenant_id, subscription_id, endpoint_url, payload_json, "
        "idempotency_key, attempts, last_status_code, reason, enqueue_ms, dead_lettered_ms "
        f"FROM dlq_records ORDER BY dead_lettered_ms ASC, event_id ASC LIMIT {_AUDIT_ROWS_LIMIT + 1}"
    ).fetchall()
    if len(dlq_rows) > _AUDIT_ROWS_LIMIT:
        return None

    dlq_records: list[DlqRecord] = []
    corrupted = 0 if integrity_ok else max(1, len(dlq_rows))
    for row in dlq_rows:
        parsed_rec = _parse_dlq_row(row)
        if parsed_rec is None:
            return None
        dlq_records.append(parsed_rec)
        if integrity_ok and not _validate_dlq_row(parsed_rec, accepted_events=accepted_events):
            corrupted += 1
    return tuple(dlq_records), status_counts, retrying_event_ids, corrupted


def audit_pr05_sqlite_queue_db(
    data_dir: Path,
    accepted_events: Mapping[str, pr05_workload.ScheduledEvent],
) -> tuple[tuple[DlqRecord, ...], dict[str, int], set[str], int] | None:
    """Safely copy `/data/queue.db*` to host temp storage and audit WAL integrity and DLQ records.

    Returns `None` on symlink, FIFO, oversize file, missing `queue.db`, schema tampering (views,
    triggers, virtual tables, generated columns), row-count overflow, query timeout, or malformed types.
    """
    if data_dir.is_symlink() or not data_dir.is_dir():
        return None
    with tempfile.TemporaryDirectory(prefix="pr5-db-audit-") as audit_tmp:
        audit_root = Path(audit_tmp)
        for suffix in ("", "-wal", "-shm"):
            candidate = data_dir / f"queue.db{suffix}"
            if not _copy_regular_bounded_file(
                candidate,
                audit_root / candidate.name,
                max_bytes=_MAX_AUDIT_DB_FILE_BYTES,
                required=(suffix == ""),
            ):
                return None

        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(str(audit_root / "queue.db"), timeout=2.0)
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
            return _query_audited_queue_tables(conn, accepted_events)
        except TypeError, ValueError, sqlite3.Error:
            return None
        finally:
            if conn is not None:
                with contextlib.suppress(sqlite3.Error):
                    conn.set_progress_handler(None, 0)
                with contextlib.suppress(sqlite3.Error):
                    conn.close()


def _parse_dlq_row(row: sqlite3.Row) -> DlqRecord | None:
    event_id = row["event_id"]
    tenant_id = row["tenant_id"]
    subscription_id = row["subscription_id"]
    endpoint_url = row["endpoint_url"]
    payload_json = row["payload_json"]
    idempotency_key = row["idempotency_key"]
    attempts = row["attempts"]
    last_status_code = row["last_status_code"]
    reason = row["reason"]
    enqueue_ms = row["enqueue_ms"]
    dead_lettered_ms = row["dead_lettered_ms"]
    if (
        not isinstance(event_id, str)
        or not isinstance(tenant_id, str)
        or not isinstance(subscription_id, str)
        or not isinstance(endpoint_url, str)
        or not isinstance(payload_json, str)
        or not isinstance(idempotency_key, str)
        or not _is_strict_int(attempts)
        or (last_status_code is not None and not _is_strict_int(last_status_code))
        or not isinstance(reason, str)
        or not _is_finite_number(enqueue_ms)
        or not _is_finite_number(dead_lettered_ms)
    ):
        return None
    return DlqRecord(
        event_id=event_id,
        tenant_id=tenant_id,
        subscription_id=subscription_id,
        endpoint_url=endpoint_url,
        payload_json=payload_json,
        idempotency_key=idempotency_key,
        attempts=attempts,
        last_status_code=last_status_code,
        reason=reason,
        enqueue_ms=float(enqueue_ms),
        dead_lettered_ms=float(dead_lettered_ms),
    )


def stage_isolated_pr05_fix_bundle(stage_root: Path, *, submission_source: str) -> Path:
    """Export zero-leakage PR-05 starter files (pruned of bench, spec, tests), submission, and guest runner."""
    _mkdir_chmod(stage_root, 0o755)
    pr05_starter.export_starter_repo(stage_root)
    pr05_starter.verify_zero_leakage(stage_root)

    for rel_file in _PR05_STARTER_PRUNE_FILES:
        target = stage_root / rel_file
        if target.exists():
            target.unlink()
    for rel_dir in _PR05_STARTER_PRUNE_DIRS:
        target_dir = stage_root / rel_dir
        if target_dir.is_dir():
            shutil.rmtree(target_dir)

    dispatcher_path = stage_root / "dispatcher.py"
    dispatcher_path.write_text(submission_source, encoding="utf-8")
    dispatcher_path.chmod(0o644)

    runner_dst = stage_root / "guest_pr05_runner.py"
    shutil.copyfile(_sandbox_dir() / "guest_pr05_runner.py", runner_dst)
    runner_dst.chmod(0o644)

    for item in stage_root.rglob("*"):
        if item.is_dir():
            item.chmod(0o755)
        elif item.is_file():
            item.chmod(0o644)
    return stage_root


def build_isolated_pr05_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    work_dir: Path,
    data_dir: Path,
    sock_dir: Path,
    image: str,
    config: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None = None,
) -> list[str]:
    """Build hardened OCI arguments for a PR-05 Track A out-of-container guest instance."""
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
            "/work/guest_pr05_runner.py",
            "--work-dir",
            "/work",
            "--data-dir",
            "/data",
            "--uds-dir",
            _CONTAINER_UDS_DIR,
        ]
    )
    return args


@dataclass
class _Pr05PhaseResult:
    implementation: str = "WebhookDispatcher"
    attempts: tuple[DeliveryAttemptLog, ...] = ()
    completed_flags: tuple[bool, ...] = ()
    prior_keys: dict[str, frozenset[str]] | None = None
    prior_events: dict[str, frozenset[str]] | None = None
    peak_mem: int = 0
    peak_workers: int = 0
    leaked_workers: int = 0
    ok: bool = False
    timed_out: bool = False
    cancelled: bool = False
    protocol_error: bool = False
    error: str | None = None
    stderr_tail: str = ""
    stderr_truncated: bool = False
    cleanup_failed: bool = False
    image_missing: bool = False
    exit_code: int = 0
    container_name: str = ""


@dataclass
class _Pr05ScheduleOutcome:
    schedule_name: str
    implementation: str = "WebhookDispatcher"
    telemetry: pr05_workload.ObservableTelemetry | None = None
    invariants: dict[str, bool] | None = None
    passed: bool = False
    timed_out: bool = False
    cancelled: bool = False
    protocol_error: bool = False
    error: str | None = None
    stderr_tail: str = ""
    stderr_truncated: bool = False
    cleanup_failed: bool = False
    image_missing: bool = False
    exit_code: int = 0
    containers: tuple[str, ...] = ()


def _pick_next_timestamp(
    now_ms: float,
    *,
    candidates: list[float],
    made_progress: bool,
    max_virtual_ms: float,
) -> float | None:
    if not candidates:
        return None
    next_ms = min(candidates)
    if next_ms > max_virtual_ms:
        return None
    if next_ms > now_ms or made_progress:
        return next_ms
    strictly_later = [t for t in candidates if t > now_ms]
    if not strictly_later:
        return None
    target = min(strictly_later)
    return target if target <= max_virtual_ms else None


def _phase_failure_from_session(
    *,
    cname: str,
    session: _GuestContainerSession,
    control: _HostControlChannel,
    endpoint: _HostEndpointServer,
    timed_out: bool,
    cancelled: bool,
    default_error: str | None = None,
) -> _Pr05PhaseResult:
    protocol_error = (control.protocol_error or endpoint.protocol_error) and not timed_out and not cancelled
    if timed_out or cancelled:
        err: str | None = None
    elif endpoint.wire_error:
        err = "PR-05 guest violated endpoint RPC wire protocol."
    elif control.protocol_error:
        err = control.init_error or "PR-05 guest violated control channel wire protocol."
    elif control.run_error:
        err = control.run_error
    elif control.init_error:
        err = control.init_error
    else:
        err = default_error or _extract_prefixed_error(
            session.stderr_tail,
            prefix=PR05_ERROR_PREFIX,
            default_msg=f"PR-05 guest container failed (exit {session.exit_code}).",
        )
    return _Pr05PhaseResult(
        implementation=control.implementation,
        ok=False,
        timed_out=timed_out,
        cancelled=cancelled,
        protocol_error=protocol_error,
        error=err,
        stderr_tail=session.stderr_tail,
        stderr_truncated=session.stderr_truncated,
        cleanup_failed=session.cleanup_failed,
        exit_code=session.exit_code,
        container_name=cname,
    )


def _ingest_due_remote_actions(
    *,
    control: _HostControlChannel,
    endpoint: _HostEndpointServer,
    now_ms: float,
    events: tuple[pr05_workload.ScheduledEvent, ...],
    ev_idx: int,
    cancellations: tuple[pr05_workload.ScheduledCancel, ...],
    cxl_idx: int,
    registered_subs: set[str],
    canceled_subs: set[str],
    accepted_out: dict[str, pr05_workload.ScheduledEvent],
    deadline: float,
) -> tuple[int, int, int, bool, bool]:
    """Send all due cancellations and enqueues at `now_ms`.

    Returns `(ev_idx, cxl_idx, peak_mem, ok, timed_out)`.
    """
    peak_mem = 0
    while cxl_idx < len(cancellations) and cancellations[cxl_idx].cancel_ms <= now_ms:
        cxl = cancellations[cxl_idx]
        cxl_idx += 1
        canceled_subs.add(cxl.subscription_id)
        reply, timed_out = control.send_command(
            {
                "type": "cancel_subscription",
                "subscription_id": cxl.subscription_id,
                "meta": endpoint.meta(),
            },
            deadline=deadline,
        )
        if reply is None:
            return ev_idx, cxl_idx, peak_mem, False, timed_out
        mem = _parse_bounded_mem_count(reply.get("in_memory_event_count"))
        rows = _parse_bounded_mem_count(reply.get("store_max_fetch_rows"))
        if not isinstance(reply.get("updated"), bool) or mem is None or rows is None:
            control.protocol_error = True
            return ev_idx, cxl_idx, peak_mem, False, False
        peak_mem = max(peak_mem, mem, rows)

    while ev_idx < len(events) and events[ev_idx].enqueue_ms <= now_ms:
        ev = events[ev_idx]
        ev_idx += 1
        reply, timed_out = control.send_command(
            {
                "type": "enqueue",
                "meta": endpoint.meta(),
                "event": {
                    "event_id": ev.event_id,
                    "tenant_id": ev.tenant_id,
                    "subscription_id": ev.subscription_id,
                    "endpoint_url": ev.endpoint_url,
                    "payload_json": ev.payload_json,
                    "enqueue_ms": ev.enqueue_ms,
                    "idempotency_key": ev.event_id,
                    "next_attempt_ms": ev.enqueue_ms,
                },
            },
            deadline=deadline,
        )
        if reply is None:
            return ev_idx, cxl_idx, peak_mem, False, timed_out
        accepted = reply.get("accepted")
        mem = _parse_bounded_mem_count(reply.get("in_memory_event_count"))
        rows = _parse_bounded_mem_count(reply.get("store_max_fetch_rows"))
        if not isinstance(accepted, bool) or mem is None or rows is None:
            control.protocol_error = True
            return ev_idx, cxl_idx, peak_mem, False, False
        peak_mem = max(peak_mem, mem, rows)
        # Host still counts valid registered uncanceled events as accepted if a hostile guest returns False.
        if accepted or (ev.subscription_id in registered_subs and ev.subscription_id not in canceled_subs):
            accepted_out[ev.event_id] = ev

    return ev_idx, cxl_idx, peak_mem, True, False


def _step_remote_phase_once(
    *,
    control: _HostControlChannel,
    endpoint: _HostEndpointServer,
    deadline: float,
) -> tuple[float | None, int, int, bool, bool, bool]:
    """Execute one guest `step` command. Returns (wakeup_ms, peak_mem, peak_workers, made_progress, ok, timed_out)."""
    before_logs, before_inflight, _ = endpoint.progress_snapshot()
    step_reply, timed_out = control.send_command({"type": "step", "meta": endpoint.meta()}, deadline=deadline)
    if step_reply is None:
        return None, 0, 0, False, False, timed_out
    mem = _parse_bounded_mem_count(step_reply.get("in_memory_event_count"))
    rows = _parse_bounded_mem_count(step_reply.get("store_max_fetch_rows"))
    raw_wakeup = step_reply.get("wakeup_ms")
    wakeup_ok = raw_wakeup is None or (_is_finite_number(raw_wakeup) and float(raw_wakeup) >= 0.0)
    if mem is None or rows is None or not wakeup_ok:
        control.protocol_error = True
        return None, 0, 0, False, False, False
    after_logs, after_inflight, after_peak_workers = endpoint.progress_snapshot()
    made_progress = after_logs != before_logs or after_inflight != before_inflight
    wakeup = None if raw_wakeup is None else float(raw_wakeup)
    return wakeup, max(mem, rows), after_peak_workers, made_progress, True, False


def _drive_remote_phase_loop(
    *,
    control: _HostControlChannel,
    endpoint: _HostEndpointServer,
    events: tuple[pr05_workload.ScheduledEvent, ...],
    cancellations: tuple[pr05_workload.ScheduledCancel, ...],
    stop_at_ms: float | None,
    max_virtual_ms: float,
    max_steps: int,
    registered_subs: set[str],
    canceled_subs: set[str],
    accepted_out: dict[str, pr05_workload.ScheduledEvent],
    deadline: float,
    cancel_event: threading.Event | None,
) -> tuple[int, int, bool, bool, bool]:
    """Run one host-driven virtual-clock phase over `control.sock` and `endpoint.sock`."""
    ev_idx = 0
    cxl_idx = 0
    peak_mem = control.initial_peak_mem
    peak_workers = 0
    ok = True
    timed_out = False
    cancelled = False

    for _ in range(max_steps):
        if cancel_event is not None and cancel_event.is_set():
            ok, cancelled = False, True
            break
        if time.monotonic() >= deadline:
            ok, timed_out = False, True
            break
        if endpoint.wire_error:
            ok = False
            break

        now_ms = endpoint.client.now_ms
        ev_idx, cxl_idx, ingest_mem, ok, timed_out = _ingest_due_remote_actions(
            control=control,
            endpoint=endpoint,
            now_ms=now_ms,
            events=events,
            ev_idx=ev_idx,
            cancellations=cancellations,
            cxl_idx=cxl_idx,
            registered_subs=registered_subs,
            canceled_subs=canceled_subs,
            accepted_out=accepted_out,
            deadline=deadline,
        )
        peak_mem = max(peak_mem, ingest_mem)
        peak_workers = max(peak_workers, endpoint.progress_snapshot()[2])
        if not ok or (stop_at_ms is not None and now_ms >= stop_at_ms):
            break

        wakeup, step_mem, step_workers, made_progress, ok, timed_out = _step_remote_phase_once(
            control=control,
            endpoint=endpoint,
            deadline=deadline,
        )
        peak_mem = max(peak_mem, step_mem)
        peak_workers = max(peak_workers, step_workers)
        if not ok:
            break

        candidates: list[float] = []
        if ev_idx < len(events):
            candidates.append(events[ev_idx].enqueue_ms)
        if cxl_idx < len(cancellations):
            candidates.append(cancellations[cxl_idx].cancel_ms)
        if wakeup is not None and (wakeup > now_ms or made_progress):
            candidates.append(wakeup)
        if stop_at_ms is not None and stop_at_ms > now_ms:
            candidates.append(stop_at_ms)

        target_ms = _pick_next_timestamp(
            now_ms,
            candidates=candidates,
            made_progress=made_progress,
            max_virtual_ms=max_virtual_ms,
        )
        if target_ms is None:
            break
        if target_ms > now_ms:
            endpoint.advance_to(target_ms)

    return peak_mem, peak_workers, ok, timed_out, cancelled


def _wait_ready_and_register(
    *,
    control: _HostControlChannel,
    endpoint: _HostEndpointServer,
    proc: Any,
    subscriptions: tuple[pr05_workload.SubscriptionSpec, ...],
    register_subscriptions: bool,
    registered_subs: set[str],
    deadline: float,
    cancel_event: threading.Event | None,
) -> tuple[bool, bool, bool]:
    ready_ok, timed_out, cancelled = control.wait_ready(deadline=deadline, proc=proc, cancel_event=cancel_event)
    if not ready_ok:
        return False, timed_out, cancelled
    if not endpoint.wait_connected(deadline=deadline, proc=proc, cancel_event=cancel_event):
        cancelled = cancel_event is not None and cancel_event.is_set()
        timed_out = not cancelled and time.monotonic() >= deadline
        if not cancelled and not timed_out and control.init_error is None:
            control.init_error = "PR-05 guest failed to connect to endpoint socket."
        return False, timed_out, cancelled
    if not register_subscriptions:
        return True, False, False
    for sub in subscriptions:
        reply, sub_to = control.send_command(
            {
                "type": "register_subscription",
                "subscription_id": sub.subscription_id,
                "tenant_id": sub.tenant_id,
                "endpoint_url": sub.endpoint_url,
                "meta": endpoint.meta(),
            },
            deadline=deadline,
        )
        if reply is None:
            return False, sub_to, False
        registered_subs.add(sub.subscription_id)
    return True, False, False


def _run_pr05_phase_container(
    *,
    schedule: pr05_workload.Schedule,
    phase_tag: str,
    start_ms: float,
    register_subscriptions: bool,
    events: tuple[pr05_workload.ScheduledEvent, ...],
    cancellations: tuple[pr05_workload.ScheduledCancel, ...],
    stop_at_ms: float | None,
    max_virtual_ms: float,
    abrupt_kill: bool,
    prior_keys: Mapping[str, frozenset[str]] | None,
    prior_events: Mapping[str, frozenset[str]] | None,
    registered_subs: set[str],
    canceled_subs: set[str],
    accepted_out: dict[str, pr05_workload.ScheduledEvent],
    work_dir: Path,
    data_dir: Path,
    phase_root: Path,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _Pr05PhaseResult:
    sock_dir = _mkdir_chmod(phase_root / f"s-{phase_tag}", 0o755)
    ctl_dir = phase_root / f"c-{phase_tag}"
    client = EndpointClient(
        max_workers=16,
        start_ms=start_ms,
        responders=schedule.responders,
        prior_accepted_keys=prior_keys,
        prior_accepted_events=prior_events,
    )
    endpoint = _HostEndpointServer(client)
    control = _HostControlChannel(endpoint.meta())
    cname = f"proofrig-iso-pr05-{phase_tag}-{secrets.token_hex(6)}"
    mappings = (
        (sock_dir / _CONTROL_SOCK_NAME, "127.0.0.1", control.port, None),
        (sock_dir / _ENDPOINT_SOCK_NAME, "127.0.0.1", endpoint.port, None),
    )
    session: _GuestContainerSession | None = None
    try:
        with _managed_uds_relays(mappings=mappings, ctl_dir=ctl_dir, selinux_enforcing=selinux_enforcing):
            cmd = build_isolated_pr05_container_args(
                runtime_bin,
                container_name=cname,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                run_id=run_id,
            )
            session = _launch_pr01_container(
                cmd=cmd,
                runtime_bin=runtime_bin,
                container_name=cname,
                max_output_bytes=cfg.max_output_bytes,
            )
            ready_ok, timed_out, cancelled = _wait_ready_and_register(
                control=control,
                endpoint=endpoint,
                proc=session.proc,
                subscriptions=schedule.subscriptions,
                register_subscriptions=register_subscriptions,
                registered_subs=registered_subs,
                deadline=deadline,
                cancel_event=cancel_event,
            )

            if not ready_ok:
                endpoint.freeze()
                _finish_pr01_container(
                    session,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                    force_kill=True,
                )
                return _phase_failure_from_session(
                    cname=cname,
                    session=session,
                    control=control,
                    endpoint=endpoint,
                    timed_out=timed_out,
                    cancelled=cancelled,
                )

            peak_mem, peak_workers, loop_ok, loop_to, loop_cxl = _drive_remote_phase_loop(
                control=control,
                endpoint=endpoint,
                events=events,
                cancellations=cancellations,
                stop_at_ms=stop_at_ms,
                max_virtual_ms=max_virtual_ms,
                max_steps=schedule.max_steps,
                registered_subs=registered_subs,
                canceled_subs=canceled_subs,
                accepted_out=accepted_out,
                deadline=deadline,
                cancel_event=cancel_event,
            )

            shutdown_ok = True
            if loop_ok and not abrupt_kill:
                shut_reply, shut_to = control.send_command(
                    {"type": "shutdown", "meta": endpoint.meta()},
                    expected_type="shutdown_ack",
                    deadline=deadline,
                )
                if shut_reply is None:
                    shutdown_ok = False
                    loop_to = shut_to

            endpoint.freeze()
            force_kill = abrupt_kill or not loop_ok or not shutdown_ok or loop_to or loop_cxl
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=force_kill,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )

        if (
            not loop_ok
            or not shutdown_ok
            or endpoint.protocol_error
            or control.protocol_error
            or (not abrupt_kill and session.exit_code != 0)
        ):
            return _phase_failure_from_session(
                cname=cname,
                session=session,
                control=control,
                endpoint=endpoint,
                timed_out=loop_to,
                cancelled=loop_cxl,
            )

        attempts = client.attempt_logs()
        done_ids = client.completed_delivery_ids()
        return _Pr05PhaseResult(
            implementation=control.implementation,
            attempts=attempts,
            completed_flags=tuple(log.delivery_id in done_ids for log in attempts),
            prior_keys=client.accepted_keys_snapshot(),
            prior_events=client.accepted_events_snapshot(),
            peak_mem=peak_mem,
            peak_workers=peak_workers,
            leaked_workers=client.leaked_workers(include_inflight=False),
            ok=True,
            stderr_tail=session.stderr_tail,
            stderr_truncated=session.stderr_truncated,
            cleanup_failed=session.cleanup_failed,
            exit_code=0 if abrupt_kill else session.exit_code,
            container_name=cname,
        )
    except BaseException:
        endpoint.freeze()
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
        endpoint.close()


def _schedule_failure_from_phase(schedule_name: str, phase: _Pr05PhaseResult, containers: tuple[str, ...]) -> Any:
    return _Pr05ScheduleOutcome(
        schedule_name=schedule_name,
        implementation=phase.implementation,
        timed_out=phase.timed_out,
        cancelled=phase.cancelled,
        protocol_error=phase.protocol_error,
        error=phase.error,
        stderr_tail=phase.stderr_tail,
        stderr_truncated=phase.stderr_truncated,
        cleanup_failed=phase.cleanup_failed,
        image_missing=phase.image_missing,
        exit_code=phase.exit_code,
        containers=containers,
    )


def _run_pr05_schedule_isolated(
    *,
    schedule: pr05_workload.Schedule,
    work_dir: Path,
    tmp_root: Path,
    phase_tag: str,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _Pr05ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / phase_tag, 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o777)
    registered_subs: set[str] = set()
    canceled_subs: set[str] = set()
    accepted_events: dict[str, pr05_workload.ScheduledEvent] = {}

    if not schedule.is_crash_restart or schedule.crash_ms is None:
        phase = _run_pr05_phase_container(
            schedule=schedule,
            phase_tag=phase_tag,
            start_ms=0.0,
            register_subscriptions=True,
            events=schedule.events,
            cancellations=schedule.cancellations,
            stop_at_ms=None,
            max_virtual_ms=schedule.max_virtual_ms,
            abrupt_kill=False,
            prior_keys=None,
            prior_events=None,
            registered_subs=registered_subs,
            canceled_subs=canceled_subs,
            accepted_out=accepted_events,
            work_dir=work_dir,
            data_dir=data_dir,
            phase_root=phase_root,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
        )
        containers = (phase.container_name,)
        if not phase.ok:
            return _schedule_failure_from_phase(schedule.name, phase, containers)
        attempts = phase.attempts
        completed_flags = phase.completed_flags
        final_phase_ids = {log.event_id for log in phase.attempts}
        peak_mem = phase.peak_mem
        peak_workers = phase.peak_workers
        leaked_workers = phase.leaked_workers
        impl_name = phase.implementation
        stderr_tail = phase.stderr_tail
        stderr_truncated = phase.stderr_truncated
        cleanup_failed = phase.cleanup_failed
    else:
        crash_ms = schedule.crash_ms
        phase1 = _run_pr05_phase_container(
            schedule=schedule,
            phase_tag=f"{phase_tag}a",
            start_ms=0.0,
            register_subscriptions=True,
            events=tuple(e for e in schedule.events if e.enqueue_ms <= crash_ms),
            cancellations=tuple(c for c in schedule.cancellations if c.cancel_ms <= crash_ms),
            stop_at_ms=crash_ms,
            max_virtual_ms=crash_ms,
            abrupt_kill=True,
            prior_keys=None,
            prior_events=None,
            registered_subs=registered_subs,
            canceled_subs=canceled_subs,
            accepted_out=accepted_events,
            work_dir=work_dir,
            data_dir=data_dir,
            phase_root=phase_root,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
        )
        if not phase1.ok:
            return _schedule_failure_from_phase(schedule.name, phase1, (phase1.container_name,))

        phase2 = _run_pr05_phase_container(
            schedule=schedule,
            phase_tag=f"{phase_tag}b",
            start_ms=crash_ms + schedule.reboot_gap_ms,
            register_subscriptions=False,
            events=tuple(e for e in schedule.events if e.enqueue_ms > crash_ms),
            cancellations=tuple(c for c in schedule.cancellations if c.cancel_ms > crash_ms),
            stop_at_ms=None,
            max_virtual_ms=schedule.max_virtual_ms,
            abrupt_kill=False,
            prior_keys=phase1.prior_keys,
            prior_events=phase1.prior_events,
            registered_subs=registered_subs,
            canceled_subs=canceled_subs,
            accepted_out=accepted_events,
            work_dir=work_dir,
            data_dir=data_dir,
            phase_root=phase_root,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
        )
        containers = (phase1.container_name, phase2.container_name)
        stderr_tail, stderr_truncated = _merge_named_stderr_tails(
            [(phase1.stderr_tail, phase1.stderr_truncated), (phase2.stderr_tail, phase2.stderr_truncated)]
        )
        cleanup_failed = phase1.cleanup_failed or phase2.cleanup_failed
        if not phase2.ok:
            return _Pr05ScheduleOutcome(
                schedule_name=schedule.name,
                implementation=phase2.implementation,
                timed_out=phase2.timed_out,
                cancelled=phase2.cancelled,
                protocol_error=phase2.protocol_error,
                error=phase2.error,
                stderr_tail=stderr_tail,
                stderr_truncated=stderr_truncated,
                cleanup_failed=cleanup_failed,
                exit_code=phase2.exit_code,
                containers=containers,
            )

        attempts = phase1.attempts + phase2.attempts
        completed_flags = phase1.completed_flags + phase2.completed_flags
        final_phase_ids = {log.event_id for log in phase2.attempts}
        peak_mem = max(phase1.peak_mem, phase2.peak_mem)
        peak_workers = max(phase1.peak_workers, phase2.peak_workers)
        leaked_workers = phase1.leaked_workers + phase2.leaked_workers
        impl_name = phase2.implementation

    audit = audit_pr05_sqlite_queue_db(data_dir, accepted_events)
    if audit is None:
        return _Pr05ScheduleOutcome(
            schedule_name=schedule.name,
            implementation=impl_name,
            protocol_error=True,
            error="PR-05 SQLite queue audit failed (unsafe file, schema violation, or corrupt database).",
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            exit_code=0,
            containers=containers,
        )

    dlq_records, _status_counts, retrying_event_ids, corrupted_dlq = audit
    telemetry = pr05_workload._compute_telemetry(
        schedule,
        accepted_events=accepted_events,
        attempts=attempts,
        completed_flags=completed_flags,
        final_phase_attempted_ids=final_phase_ids,
        dlq_records=dlq_records,
        retrying_event_ids=retrying_event_ids,
        corrupted_dlq_records=corrupted_dlq,
        peak_mem=peak_mem,
        peak_workers=peak_workers,
        leaked_workers=leaked_workers,
    )
    checks = pr05_grader.invariants(telemetry)
    passed = all(checks.values()) and pr05_grader.spec_complete_webhook_dispatcher(telemetry)
    return _Pr05ScheduleOutcome(
        schedule_name=schedule.name,
        implementation=impl_name,
        telemetry=telemetry,
        invariants=checks,
        passed=passed,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        exit_code=0,
        containers=containers,
    )


def _finalize_pr05_fix_result(
    *,
    outcomes: Sequence[_Pr05ScheduleOutcome],
    runtime_name: str,
    image: str,
    image_digest: str | None,
    submission_sha256: str,
    group_name: str,
    submission_id: str,
    wall_ms: float,
    timeout_sec: float,
) -> SandboxGradeResult:
    stderr_tail, stderr_truncated = _merge_named_stderr_tails([(o.stderr_tail, o.stderr_truncated) for o in outcomes])
    cleanup_failed = any(o.cleanup_failed for o in outcomes)
    last = outcomes[-1]

    if last.cancelled or last.timed_out or last.error is not None or last.image_missing or last.telemetry is None:
        if last.cancelled:
            msg = "Sandbox execution cancelled due to server shutdown."
        elif last.timed_out:
            msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        else:
            msg = last.error or f"PR-05 guest failed on image {image}."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {group_name}."
        return SandboxGradeResult(
            scenario="pr05",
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
            protocol_error=last.protocol_error,
            submission_id=submission_id,
        )

    schedule_reports: list[dict[str, Any]] = []
    all_passed = True
    containers: list[str] = []
    impl_name = "WebhookDispatcher"
    for item in outcomes:
        assert item.telemetry is not None
        impl_name = item.implementation
        all_passed = all_passed and item.passed
        containers.extend(item.containers)
        checks = dict(item.invariants) if item.invariants is not None else pr05_grader.invariants(item.telemetry)
        if not item.passed and all(checks.values()):
            checks["ExecutionIntegrity"] = False
        schedule_reports.append(
            {
                "schedule": item.telemetry.schedule_name,
                "passed": item.passed,
                "invariants": checks,
                "telemetry": asdict(item.telemetry),
            }
        )

    ok = not cleanup_failed
    passed = all_passed and ok
    report: dict[str, Any] = {
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": "pr05",
        "kind": "fix",
        "implementation": impl_name,
        "schedules": schedule_reports,
        "containers": containers,
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario="pr05",
        submission_kind="fix",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {group_name}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario="pr05",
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
        submission_id=submission_id,
    )


def collect_pr05_spec_observations() -> tuple[SpecObservation, ...]:
    """Run all PR-05 reference and mutant implementations on the host and extract label-free telemetry."""
    matrix = pr05_grader.run_matrix()
    return tuple(
        SpecObservation(
            impl_name=impl_name,
            expected_safe=impl_name in pr05_impl.VALID,
            telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
        )
        for impl_name, runs in matrix.items()
        for run in runs.values()
    )


def grade_pr05_fix_isolated(
    submission_source: str,
    config: SandboxConfig | None = None,
) -> SandboxGradeResult:
    """Grade PR-05 Track A (`dispatcher.py`) strictly out-of-container across all 3 schedules."""
    cfg = config or SandboxConfig()
    _validate_sandbox_config(cfg)
    validated_source = _validate_submission_source(submission_source)
    image = resolve_effective_image(cfg)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")

    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")
    selinux = is_selinux_enforcing()
    submission_id = new_submission_id()
    group_name = f"proofrig-iso-pr05-{secrets.token_hex(6)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario="pr05",
        submission_kind="fix",
        runtime_name=runtime_name,
        image=image,
        container_name=group_name,
        submission_id=submission_id,
    )
    if early_err is not None:
        return early_err

    t0 = time.perf_counter()
    deadline = time.monotonic() + cfg.timeout_sec
    submission_sha256 = hashlib.sha256(validated_source.encode("utf-8")).hexdigest()

    tmp_root = Path(tempfile.mkdtemp(prefix="p5i-", dir="/tmp"))
    tmp_root.chmod(0o755)
    try:
        work_dir = tmp_root / "w"
        stage_isolated_pr05_fix_bundle(work_dir, submission_source=validated_source)

        outcomes: list[_Pr05ScheduleOutcome] = []
        for idx, sched in enumerate(pr05_workload.schedules()):
            outcome = _run_pr05_schedule_isolated(
                schedule=sched,
                work_dir=work_dir,
                tmp_root=tmp_root,
                phase_tag=f"p{idx}",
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
            if (
                outcome.timed_out
                or outcome.cancelled
                or outcome.error is not None
                or outcome.image_missing
                or outcome.telemetry is None
            ):
                break
    finally:
        _safe_rmtree(tmp_root, runtime_name=runtime_name, runtime_bin=runtime_bin)

    return _finalize_pr05_fix_result(
        outcomes=outcomes,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        group_name=group_name,
        submission_id=submission_id,
        wall_ms=round((time.perf_counter() - t0) * 1000.0, 1),
        timeout_sec=cfg.timeout_sec,
    )


PRIVATE_ISOLATED_SCENARIO = PrivateIsolatedScenarioProvider(
    scenario="pr05",
    protocol_spec=PR05_PROTOCOL_SPEC,
    collect_spec_observations=collect_pr05_spec_observations,
    grade_fix=grade_pr05_fix_isolated,
)
