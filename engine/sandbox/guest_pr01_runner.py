"""Standalone stdlib-only Track A guest runner for PR-01 out-of-container grading.

Mounts ONLY the zero-leakage PR-01 starter runtime (`db.py`, `service_base.py`),
the submitted `checkout.py`, a writable `/data` directory for SQLite, and a
read-only host UDS directory (`stripe.sock`, `control.sock`, `fault.sock`).
Contains zero `engine/`, grader, or `stripe_mock` imports.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib
import importlib.util
import json
import os
import selectors
import signal
import socket
import sys
import threading
import traceback
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import FrameType, ModuleType
from typing import Any, cast

STRIPE_SOCK_NAME = "stripe.sock"
CONTROL_SOCK_NAME = "control.sock"
FAULT_SOCK_NAME = "fault.sock"
_MAX_FAULT_LINE_BYTES = 64 * 1024
_MAX_CONTROL_LINE_BYTES = 256 * 1024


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


def _relay_pair(left: socket.socket, right: socket.socket, stop_event: threading.Event) -> None:
    sel = selectors.DefaultSelector()
    try:
        left.setblocking(False)
        right.setblocking(False)
        sel.register(left, selectors.EVENT_READ, right)
        sel.register(right, selectors.EVENT_READ, left)
        while not stop_event.is_set() and sel.get_map():
            for key, _ in sel.select(timeout=0.1):
                src = cast(socket.socket, key.fileobj)
                dst = cast(socket.socket, key.data)
                try:
                    chunk = src.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    chunk = b""
                if not chunk:
                    with contextlib.suppress(KeyError, ValueError):
                        sel.unregister(src)
                    with contextlib.suppress(OSError):
                        dst.shutdown(socket.SHUT_WR)
                    continue
                try:
                    dst.setblocking(True)
                    dst.sendall(chunk)
                    dst.setblocking(False)
                except OSError:
                    return
    finally:
        sel.close()
        for sock in (left, right):
            with contextlib.suppress(OSError):
                sock.close()


class _LocalStripeBridge:
    """Loopback TCP listener inside the container forwarding connections to host `stripe.sock`."""

    def __init__(self, stripe_sock_path: Path) -> None:
        self._stripe_sock_path = stripe_sock_path
        self._stop_event = threading.Event()
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(128)
        self._srv.settimeout(0.1)
        port = int(self._srv.getsockname()[1])
        self.base_url = f"http://127.0.0.1:{port}"
        self._workers: list[threading.Thread] = []
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()

    def _accept_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                client, _ = self._srv.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            worker = threading.Thread(target=self._handle_client, args=(client,), daemon=True)
            worker.start()
            self._workers.append(worker)

    def _handle_client(self, client: socket.socket) -> None:
        with contextlib.suppress(OSError):
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            upstream.settimeout(10.0)
            upstream.connect(str(self._stripe_sock_path))
        except OSError:
            with contextlib.suppress(OSError):
                client.close()
            with contextlib.suppress(OSError):
                upstream.close()
            return
        _relay_pair(client, upstream, self._stop_event)

    def close(self) -> None:
        self._stop_event.set()
        with contextlib.suppress(OSError):
            self._srv.close()
        self._accept_thread.join(timeout=1.0)
        for worker in self._workers:
            worker.join(timeout=0.3)
        self._workers.clear()


class _HostFaultRpcClient:
    """Persistent single-connection UDS RPC client querying the host for DB commit faults."""

    def __init__(self, fault_sock_path: Path) -> None:
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._sock.settimeout(5.0)
        self._sock.connect(str(fault_sock_path))
        self._buf = bytearray()
        self._lock = threading.Lock()

    def should_fail_commit(self, order_id: str) -> bool:
        with self._lock:
            payload = json.dumps({"op": "should_fail_commit", "order_id": order_id}, separators=(",", ":"))
            self._sock.sendall((payload + "\n").encode("utf-8"))
            raw = _read_bounded_line(self._sock, max_bytes=_MAX_FAULT_LINE_BYTES, timeout=5.0, buf=self._buf)
            if not raw:
                return False
            resp = json.loads(raw.decode("utf-8"))
            return bool(resp.get("fail", False))

    def close(self) -> None:
        with contextlib.suppress(OSError):
            self._sock.close()


def _make_host_rpc_db_faults(db_mod: ModuleType, rpc: _HostFaultRpcClient) -> Any:
    """Create a starter `DbFaultConfig` subclass delegating commit-fault decisions to the host."""
    base_fault_cls = db_mod.DbFaultConfig

    class _HostRpcDbFaultConfig(base_fault_cls):
        def should_fail_commit(self, order_id: str) -> bool:
            return rpc.should_fail_commit(order_id)

    return _HostRpcDbFaultConfig()


def _load_module_from_path(path: Path, module_name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module {module_name!r} from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _select_checkout_cls(module: ModuleType, base_cls: type[Any]) -> type[Any]:
    """Select an explicitly named or unique locally-defined CheckoutService subclass."""
    explicit_names = ("CheckoutApp", "LearnerCheckoutService")
    for name in explicit_names:
        explicit = getattr(module, name, None)
        if isinstance(explicit, type) and issubclass(explicit, base_cls) and explicit.__module__ == module.__name__:
            return explicit

    local_candidates = [
        obj
        for obj in vars(module).values()
        if isinstance(obj, type)
        and issubclass(obj, base_cls)
        and obj is not base_cls
        and obj.__module__ == module.__name__
    ]
    if len(local_candidates) == 1:
        return local_candidates[0]
    if len(local_candidates) > 1:
        names = ", ".join(sorted(c.__name__ for c in local_candidates))
        raise ValueError(
            f"Ambiguous pr01 submission defines multiple CheckoutService subclasses ({names}); "
            "name the target class 'CheckoutApp'."
        )
    raise ValueError("Fix submission for pr01 must define a CheckoutService subclass in checkout.py.")


def _local_http_json(
    base_url: str,
    *,
    method: str,
    path: str,
    body: dict[str, Any] | None,
    timeout_sec: float,
) -> tuple[int, dict[str, Any]]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(f"{base_url}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw) if raw else {}
            except json.JSONDecodeError:
                parsed = {"raw": raw}
            return int(resp.status), parsed if isinstance(parsed, dict) else {"value": parsed}
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read().decode("utf-8", errors="replace")
        finally:
            exc.close()
        try:
            parsed = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw}
        return int(exc.code), parsed if isinstance(parsed, dict) else {"value": parsed}
    except TimeoutError:
        return 504, {"error": "guest_http_timeout"}
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            return 504, {"error": "guest_http_timeout"}
        return 502, {"error": f"guest_http_error: {exc.reason}"}
    except OSError as exc:
        return 502, {"error": f"guest_socket_error: {exc}"}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Isolated PR-01 guest runner.")
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--db-path", type=Path, required=True)
    parser.add_argument("--uds-dir", type=Path, required=True)
    parser.add_argument("--pool-max-size", type=int, required=True)
    parser.add_argument("--pool-acquire-timeout", type=float, required=True)
    parser.add_argument("--stripe-timeout", type=float, required=True)
    return parser


def _send_control_line(sock: socket.socket, lock: threading.Lock, payload: dict[str, Any]) -> None:
    wire = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
    with lock:
        sock.sendall(wire)


def _serve_control_loop(
    *,
    control_sock: socket.socket,
    send_lock: threading.Lock,
    server_base_url: str,
    real_pool: Any,
    stop_event: threading.Event,
) -> None:
    def _dispatch_http(msg: dict[str, Any]) -> None:
        req_id = int(msg["req_id"])
        method = str(msg["method"])
        path = str(msg["path"])
        body_raw = msg.get("body")
        body = body_raw if isinstance(body_raw, dict) else None
        timeout_sec = float(msg.get("timeout_sec", 4.0))
        status, resp_body = _local_http_json(
            server_base_url,
            method=method,
            path=path,
            body=body,
            timeout_sec=timeout_sec,
        )
        with contextlib.suppress(OSError):
            _send_control_line(
                control_sock,
                send_lock,
                {
                    "type": "http_response",
                    "req_id": req_id,
                    "status": status,
                    "body": resp_body,
                },
            )

    executor = ThreadPoolExecutor(max_workers=32)
    buf = bytearray()
    try:
        while not stop_event.is_set():
            try:
                raw_line = _read_bounded_line(control_sock, max_bytes=_MAX_CONTROL_LINE_BYTES, timeout=0.2, buf=buf)
            except TimeoutError:
                continue
            if raw_line is None:
                break
            stripped = raw_line.strip()
            if not stripped:
                continue
            msg = json.loads(stripped.decode("utf-8"))
            msg_type = msg.get("type")
            if msg_type == "http":
                executor.submit(_dispatch_http, msg)
            elif msg_type == "pool_stats":
                _send_control_line(
                    control_sock,
                    send_lock,
                    {
                        "type": "pool_stats_response",
                        "req_id": int(msg["req_id"]),
                        "pool": real_pool.stats(),
                    },
                )
            elif msg_type == "shutdown":
                _send_control_line(
                    control_sock,
                    send_lock,
                    {
                        "type": "shutdown_ack",
                        "req_id": int(msg["req_id"]),
                        "pool": real_pool.stats(),
                    },
                )
                break
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def _run_guest_session(
    *,
    args: argparse.Namespace,
    control_sock: socket.socket,
    send_lock: threading.Lock,
    fault_rpc: _HostFaultRpcClient,
    stripe_bridge: _LocalStripeBridge,
    stop_event: threading.Event,
) -> int:
    work_dir_str = str(args.work_dir)
    if work_dir_str not in sys.path:
        sys.path.insert(0, work_dir_str)

    server: Any = None
    real_pool: Any = None
    try:
        db_mod = importlib.import_module("db")
        service_base = importlib.import_module("service_base")
        rpc_faults = _make_host_rpc_db_faults(db_mod, fault_rpc)
        real_pool = db_mod.BoundedSqlitePool(
            str(args.db_path),
            max_size=args.pool_max_size,
            acquire_timeout_sec=args.pool_acquire_timeout,
            faults=rpc_faults,
        )
        checkout_mod = _load_module_from_path(args.work_dir / "checkout.py", "checkout")
        checkout_cls = _select_checkout_cls(checkout_mod, service_base.CheckoutService)
        svc = checkout_cls(
            real_pool,
            stripe_bridge.base_url,
            stripe_timeout_sec=args.stripe_timeout,
        )
        server = service_base.CheckoutHttpServer(svc)
        impl_name = str(getattr(checkout_cls, "name", checkout_cls.__name__))
        _send_control_line(control_sock, send_lock, {"type": "ready", "implementation": impl_name})
    except Exception as exc:
        sys.stderr.write(traceback.format_exc(limit=8) + "\n")
        sys.stderr.flush()
        with contextlib.suppress(OSError):
            _send_control_line(
                control_sock,
                send_lock,
                {"type": "init_error", "error": f"{type(exc).__name__}: {exc}"},
            )
        if server is not None:
            with contextlib.suppress(Exception):
                server.close()
        if real_pool is not None:
            with contextlib.suppress(Exception):
                real_pool.close()
        return 1

    try:
        _serve_control_loop(
            control_sock=control_sock,
            send_lock=send_lock,
            server_base_url=server.base_url,
            real_pool=real_pool,
            stop_event=stop_event,
        )
        return 0
    finally:
        with contextlib.suppress(Exception):
            server.close()
        with contextlib.suppress(Exception):
            real_pool.close()


def main(argv: list[str] | None = None) -> int:
    # Route guest stdout (including fd 1) to stderr so stray writes never clutter stdout.
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    args = _build_parser().parse_args(argv)

    stop_event = threading.Event()

    def _on_signal(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    # Connect to host UDS endpoints BEFORE importing untrusted checkout.py so host
    # single-connection listeners bind exclusively to the trusted runner startup.
    control_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    control_sock.settimeout(10.0)
    try:
        control_sock.connect(str(args.uds_dir / CONTROL_SOCK_NAME))
    except PermissionError as exc:
        sys.stderr.write(f"PROOFRIG_UDS_SELINUX_EACCES: cannot connect to control socket: {exc}\n")
        return 126
    except OSError as exc:
        sys.stderr.write(f"PROOFRIG_UDS_CONNECT_ERROR: cannot connect to control socket: {exc}\n")
        return 126

    send_lock = threading.Lock()
    try:
        fault_rpc = _HostFaultRpcClient(args.uds_dir / FAULT_SOCK_NAME)
    except OSError as exc:
        sys.stderr.write(f"PROOFRIG_UDS_CONNECT_ERROR: cannot connect to fault socket: {exc}\n")
        with contextlib.suppress(OSError):
            _send_control_line(control_sock, send_lock, {"type": "init_error", "error": f"fault_uds_error: {exc}"})
        with contextlib.suppress(OSError):
            control_sock.close()
        return 126

    stripe_bridge = _LocalStripeBridge(args.uds_dir / STRIPE_SOCK_NAME)
    try:
        return _run_guest_session(
            args=args,
            control_sock=control_sock,
            send_lock=send_lock,
            fault_rpc=fault_rpc,
            stripe_bridge=stripe_bridge,
            stop_event=stop_event,
        )
    finally:
        stripe_bridge.close()
        fault_rpc.close()
        with contextlib.suppress(OSError):
            control_sock.close()


if __name__ == "__main__":
    raise SystemExit(main())
