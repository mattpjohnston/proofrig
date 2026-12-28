"""Standalone stdlib-only Track A guest runner for isolated webhook dispatcher grading.

Mounts only the zero-leakage starter interface modules (`queue_store.py`, `endpoint_client.py`),
the submitted `dispatcher.py`, a writable `/data` directory for `/data/queue.db`, and a read-only
host UDS directory containing `control.sock` and `endpoint.sock`. Contains zero engine imports.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib
import importlib.util
import json
import math
import os
import signal
import socket
import sys
import threading
import traceback
from pathlib import Path
from types import FrameType, ModuleType
from typing import Any, TypeGuard

CONTROL_SOCK_NAME = "control.sock"
ENDPOINT_SOCK_NAME = "endpoint.sock"
GUEST_PROTOCOL = "isolated-webhook-dispatcher/v1"
ERROR_PREFIX = "WEBHOOK_GUEST_ERROR:"
_MAX_CONTROL_LINE_BYTES = 256 * 1024
_MAX_ENDPOINT_LINE_BYTES = 64 * 1024


def _read_bounded_line(
    sock: socket.socket,
    *,
    max_bytes: int,
    timeout: float | None = None,
    buf: bytearray | None = None,
) -> bytes | None:
    state = buf if buf is not None else bytearray()
    if timeout is not None:
        sock.settimeout(timeout)
    while True:
        nl_idx = state.find(b"\n")
        if nl_idx != -1:
            if nl_idx + 1 > max_bytes:
                del state[: nl_idx + 1]
                raise ValueError(f"Line exceeded {max_bytes} byte limit.")
            line = bytes(state[: nl_idx + 1])
            del state[: nl_idx + 1]
            return line
        if len(state) >= max_bytes:
            state.clear()
            raise ValueError(f"Line exceeded {max_bytes} byte limit.")
        chunk = sock.recv(min(8192, max_bytes - len(state) + 1))
        if not chunk:
            if not state:
                return None
            line = bytes(state)
            state.clear()
            return line
        state.extend(chunk)


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant rejected: {token!r}")


class _NdjsonChannel:
    """Thread-safe single-connection UDS NDJSON channel."""

    def __init__(self, sock: socket.socket, *, max_line_bytes: int) -> None:
        self._sock = sock
        self._max_line_bytes = max_line_bytes
        self._buf = bytearray()
        self._lock = threading.Lock()

    def send(self, payload: dict[str, Any]) -> None:
        wire = (json.dumps(payload, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
        with self._lock:
            self._sock.sendall(wire)

    def recv(self, *, timeout: float = 15.0) -> dict[str, Any] | None:
        with self._lock:
            raw = _read_bounded_line(
                self._sock,
                max_bytes=self._max_line_bytes,
                timeout=timeout,
                buf=self._buf,
            )
        if raw is None:
            return None
        stripped = raw.strip()
        if not stripped:
            return None
        parsed = json.loads(stripped.decode("utf-8"), parse_constant=_reject_json_constant)
        if not isinstance(parsed, dict):
            raise ValueError("Host channel returned non-object frame.")
        return parsed

    def call(self, payload: dict[str, Any], *, timeout: float = 15.0) -> dict[str, Any]:
        wire = (json.dumps(payload, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
        with self._lock:
            self._sock.sendall(wire)
            raw = _read_bounded_line(
                self._sock,
                max_bytes=self._max_line_bytes,
                timeout=timeout,
                buf=self._buf,
            )
        if raw is None:
            raise OSError("Host RPC channel closed unexpectedly.")
        parsed = json.loads(raw.decode("utf-8"), parse_constant=_reject_json_constant)
        if not isinstance(parsed, dict):
            raise ValueError("Host RPC channel returned non-object reply.")
        return parsed

    def close(self) -> None:
        with contextlib.suppress(OSError):
            self._sock.close()


def _build_remote_endpoint_client_class(endpoint_mod: ModuleType) -> type[Any]:
    """Build a starter-subclass `RemoteEndpointClient` proxying all transport ops to the host."""
    base_client = endpoint_mod.EndpointClient
    completed_cls = endpoint_mod.CompletedDelivery

    class RemoteEndpointClient(base_client):
        def __init__(self, rpc: _NdjsonChannel, initial_meta: dict[str, Any]) -> None:
            self._rpc = rpc
            self._max_workers = 16
            self._now_ms = 0.0
            self._active_workers = 0
            self._peak_active_workers = 0
            self._inflight_count = 0
            self._sync_meta(initial_meta)

        def _sync_meta(self, meta: dict[str, Any]) -> None:
            if "now_ms" in meta:
                self._now_ms = float(meta["now_ms"])
            if "max_workers" in meta:
                self._max_workers = int(meta["max_workers"])
            if "active_workers" in meta:
                self._active_workers = int(meta["active_workers"])
            if "peak_active_workers" in meta:
                self._peak_active_workers = int(meta["peak_active_workers"])
            if "inflight_count" in meta:
                self._inflight_count = int(meta["inflight_count"])

        def _call(self, payload: dict[str, Any]) -> dict[str, Any]:
            resp = self._rpc.call(payload)
            meta = resp.get("meta")
            if isinstance(meta, dict):
                self._sync_meta(meta)
            if not resp.get("ok"):
                err_type = resp.get("error_type")
                msg = str(resp.get("message", "Endpoint RPC failed."))
                if err_type == "KeyError":
                    raise KeyError(msg)
                if err_type == "ValueError":
                    raise ValueError(msg)
                raise RuntimeError(msg)
            return resp

        @property
        def now_ms(self) -> float:
            return self._now_ms

        @property
        def max_workers(self) -> int:
            return self._max_workers

        @property
        def active_workers(self) -> int:
            return self._active_workers

        @property
        def peak_active_workers(self) -> int:
            return self._peak_active_workers

        @property
        def inflight_count(self) -> int:
            return self._inflight_count

        def set_responder(self, _endpoint_url: str, _responder: Any) -> None:
            raise PermissionError("Responders are owned by the host verifier.")

        def advance_to(self, _target_ms: float) -> None:
            raise PermissionError("The virtual clock is owned by the host verifier.")

        def acquire_worker(self) -> int:
            resp = self._call({"op": "acquire_worker"})
            return int(resp["slot_id"])

        def release_worker(self, slot_id: int) -> None:
            self._call({"op": "release_worker", "slot_id": slot_id})

        def submit_delivery(self, slot_id: int, request: Any) -> int:
            timeout_raw = getattr(request, "timeout_ms", 1200.0)
            if isinstance(timeout_raw, bool) or not isinstance(timeout_raw, int | float):
                raise ValueError(f"timeout_ms must be numeric, got {timeout_raw!r}")
            timeout_val = float(timeout_raw)
            if not math.isfinite(timeout_val) or timeout_val <= 0.0:
                raise ValueError(f"timeout_ms must be positive and finite, got {timeout_raw!r}")
            resp = self._call(
                {
                    "op": "submit_delivery",
                    "slot_id": slot_id,
                    "request": {
                        "event_id": request.event_id,
                        "tenant_id": request.tenant_id,
                        "subscription_id": request.subscription_id,
                        "endpoint_url": request.endpoint_url,
                        "payload_json": request.payload_json,
                        "idempotency_key": request.idempotency_key,
                        "attempt": request.attempt,
                        "timeout_ms": timeout_val,
                    },
                }
            )
            return int(resp["delivery_id"])

        def next_completion_ms(self) -> float | None:
            resp = self._call({"op": "next_completion_ms"})
            val = resp.get("next_completion_ms")
            return None if val is None else float(val)

        def poll_completed(self) -> list[Any]:
            resp = self._call({"op": "poll_completed"})
            items = resp.get("completed", [])
            return [
                completed_cls(
                    delivery_id=int(item["delivery_id"]),
                    slot_id=int(item["slot_id"]),
                    event_id=str(item["event_id"]),
                    tenant_id=str(item["tenant_id"]),
                    subscription_id=str(item["subscription_id"]),
                    endpoint_url=str(item["endpoint_url"]),
                    idempotency_key=str(item["idempotency_key"]),
                    attempt=int(item["attempt"]),
                    started_ms=float(item["started_ms"]),
                    finished_ms=float(item["finished_ms"]),
                    status_code=None if item["status_code"] is None else int(item["status_code"]),
                    retry_after_ms=None if item["retry_after_ms"] is None else float(item["retry_after_ms"]),
                    timed_out=bool(item["timed_out"]),
                    error=str(item["error"]),
                )
                for item in items
            ]

        def completed_delivery_ids(self) -> frozenset[int]:
            raise PermissionError("Host delivery ledgers are not accessible from the guest.")

        def leaked_workers(self, *, include_inflight: bool = True) -> int:
            _ = include_inflight
            raise PermissionError("Host worker audit state is not accessible from the guest.")

        def attempt_logs(self) -> tuple[Any, ...]:
            raise PermissionError("Host attempt logs are not accessible from the guest.")

        def accepted_keys_snapshot(self) -> dict[str, frozenset[str]]:
            raise PermissionError("Host idempotency ledgers are not accessible from the guest.")

        def accepted_events_snapshot(self) -> dict[str, frozenset[str]]:
            raise PermissionError("Host delivery ledgers are not accessible from the guest.")

    return RemoteEndpointClient


def _load_module_from_path(path: Path, module_name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module {module_name!r} from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _has_dispatcher_interface(obj: Any) -> TypeGuard[type[Any]]:
    return isinstance(obj, type) and callable(getattr(obj, "enqueue", None)) and callable(getattr(obj, "step", None))


def _select_dispatcher_cls(module: ModuleType) -> type[Any]:
    """Select an explicitly named or unique locally-defined dispatcher class."""
    for name in ("LearnerDispatcher", "WebhookDispatcher"):
        candidate = getattr(module, name, None)
        if _has_dispatcher_interface(candidate) and candidate.__module__ == module.__name__:
            return candidate
    local_candidates = list(
        dict.fromkeys(
            obj for obj in vars(module).values() if _has_dispatcher_interface(obj) and obj.__module__ == module.__name__
        )
    )
    if len(local_candidates) == 1:
        return local_candidates[0]
    if len(local_candidates) > 1:
        names = ", ".join(sorted(c.__name__ for c in local_candidates))
        raise ValueError(
            f"Ambiguous submission defines multiple dispatcher classes ({names}); "
            "name the target class 'LearnerDispatcher' or 'WebhookDispatcher'."
        )
    raise ValueError("Submission must define 'LearnerDispatcher' or 'WebhookDispatcher' with enqueue() and step().")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Isolated webhook dispatcher guest runner.")
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--uds-dir", type=Path, required=True)
    return parser


def _connect_uds(path: Path, *, label: str) -> socket.socket:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(15.0)
    try:
        sock.connect(str(path))
    except PermissionError as exc:
        sock.close()
        raise PermissionError(f"WEBHOOK_UDS_SELINUX_EACCES: cannot connect to {label}: {exc}") from exc
    except OSError as exc:
        sock.close()
        raise OSError(f"WEBHOOK_UDS_CONNECT_ERROR: cannot connect to {label}: {exc}") from exc
    return sock


def _dispatch_control_command(
    cmd: dict[str, Any],
    *,
    dispatcher: Any,
    store: Any,
    remote_client: Any,
    event_cls: type[Any],
) -> tuple[dict[str, Any], bool]:
    """Execute one host control command and return `(reply_payload, should_exit)`."""
    cmd_type = cmd.get("type")
    req_id = cmd.get("req_id")
    meta = cmd.get("meta")
    if isinstance(meta, dict):
        remote_client._sync_meta(meta)

    if cmd_type == "register_subscription":
        dispatcher.register_subscription(
            str(cmd["subscription_id"]),
            str(cmd["tenant_id"]),
            str(cmd["endpoint_url"]),
        )
        return {"type": "command_ack", "req_id": req_id, "ok": True}, False
    if cmd_type == "cancel_subscription":
        updated = bool(dispatcher.cancel_subscription(str(cmd["subscription_id"])))
        return (
            {
                "type": "command_ack",
                "req_id": req_id,
                "ok": True,
                "updated": updated,
                "in_memory_event_count": int(dispatcher.in_memory_event_count()),
                "store_max_fetch_rows": int(store.max_fetch_rows),
            },
            False,
        )
    if cmd_type == "enqueue":
        ev_raw = cmd["event"]
        event = event_cls(
            event_id=str(ev_raw["event_id"]),
            tenant_id=str(ev_raw["tenant_id"]),
            subscription_id=str(ev_raw["subscription_id"]),
            endpoint_url=str(ev_raw["endpoint_url"]),
            payload_json=str(ev_raw["payload_json"]),
            enqueue_ms=float(ev_raw["enqueue_ms"]),
            idempotency_key=str(ev_raw["idempotency_key"]),
            next_attempt_ms=float(ev_raw["next_attempt_ms"]),
        )
        accepted = bool(dispatcher.enqueue(event))
        return (
            {
                "type": "command_ack",
                "req_id": req_id,
                "ok": True,
                "accepted": accepted,
                "in_memory_event_count": int(dispatcher.in_memory_event_count()),
                "store_max_fetch_rows": int(store.max_fetch_rows),
            },
            False,
        )
    if cmd_type == "step":
        dispatcher.step()
        wakeup = dispatcher.next_wakeup_ms()
        return (
            {
                "type": "command_ack",
                "req_id": req_id,
                "ok": True,
                "wakeup_ms": None if wakeup is None else float(wakeup),
                "in_memory_event_count": int(dispatcher.in_memory_event_count()),
                "store_max_fetch_rows": int(store.max_fetch_rows),
            },
            False,
        )
    if cmd_type == "shutdown":
        dispatcher.shutdown()
        store.close()
        return {"type": "shutdown_ack", "req_id": req_id, "ok": True}, True
    raise ValueError(f"Unsupported control command type: {cmd_type!r}")


def _run_dispatcher_session(
    args: argparse.Namespace,
    control: _NdjsonChannel,
    endpoint_rpc: _NdjsonChannel,
    stop_event: threading.Event,
) -> int:
    start_msg = control.recv(timeout=15.0)
    if not isinstance(start_msg, dict) or start_msg.get("type") != "start":
        raise ValueError("Expected host start frame on control channel.")
    if start_msg.get("protocol") != GUEST_PROTOCOL:
        raise ValueError(f"Unsupported host start protocol: {start_msg.get('protocol')!r}")
    initial_meta = start_msg.get("meta")
    if not isinstance(initial_meta, dict):
        raise ValueError("Start frame missing endpoint metadata.")

    work_dir_str = str(args.work_dir)
    if work_dir_str not in sys.path:
        sys.path.insert(0, work_dir_str)

    queue_store_mod = importlib.import_module("queue_store")
    endpoint_mod = importlib.import_module("endpoint_client")
    remote_client_cls = _build_remote_endpoint_client_class(endpoint_mod)
    event_cls = queue_store_mod.WebhookEvent

    dispatcher_mod = _load_module_from_path(args.work_dir / "dispatcher.py", "dispatcher")
    dispatcher_cls = _select_dispatcher_cls(dispatcher_mod)
    impl_name = str(getattr(dispatcher_cls, "name", dispatcher_cls.__name__))

    remote_client = remote_client_cls(endpoint_rpc, initial_meta)
    store = queue_store_mod.QueueStore(args.data_dir / "queue.db")
    try:
        dispatcher = dispatcher_cls(store, remote_client)
        control.send(
            {
                "type": "ready",
                "implementation": impl_name,
                "in_memory_event_count": int(dispatcher.in_memory_event_count()),
                "store_max_fetch_rows": int(store.max_fetch_rows),
            }
        )
        while not stop_event.is_set():
            cmd = control.recv(timeout=30.0)
            if cmd is None:
                break
            reply, should_exit = _dispatch_control_command(
                cmd,
                dispatcher=dispatcher,
                store=store,
                remote_client=remote_client,
                event_cls=event_cls,
            )
            control.send(reply)
            if should_exit:
                return 0
        return 0
    finally:
        with contextlib.suppress(Exception):
            store.close()


def main(argv: list[str] | None = None) -> int:
    # Route all guest stdout writes to stderr; control/data travel exclusively over host UDS channels.
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    os.umask(0o022)
    args = _build_parser().parse_args(argv)

    stop_event = threading.Event()

    def _on_signal(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    # Connect to both host UDS listeners BEFORE importing untrusted dispatcher.py so host
    # single-connection listeners bind exclusively to the trusted runner startup.
    try:
        control_sock = _connect_uds(args.uds_dir / CONTROL_SOCK_NAME, label="control socket")
    except (PermissionError, OSError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 126

    try:
        endpoint_sock = _connect_uds(args.uds_dir / ENDPOINT_SOCK_NAME, label="endpoint socket")
    except (PermissionError, OSError) as exc:
        sys.stderr.write(f"{exc}\n")
        with contextlib.suppress(OSError):
            control_sock.close()
        return 126

    control = _NdjsonChannel(control_sock, max_line_bytes=_MAX_CONTROL_LINE_BYTES)
    endpoint_rpc = _NdjsonChannel(endpoint_sock, max_line_bytes=_MAX_ENDPOINT_LINE_BYTES)
    try:
        return _run_dispatcher_session(args, control, endpoint_rpc, stop_event)
    except Exception as exc:
        sys.stderr.write(traceback.format_exc(limit=8) + "\n")
        sys.stderr.write(f"{ERROR_PREFIX} {type(exc).__name__}: {exc}\n")
        sys.stderr.flush()
        with contextlib.suppress(Exception):
            control.send({"type": "run_error", "error": f"{type(exc).__name__}: {exc}"})
        return 1
    finally:
        endpoint_rpc.close()
        control.close()


if __name__ == "__main__":
    raise SystemExit(main())
