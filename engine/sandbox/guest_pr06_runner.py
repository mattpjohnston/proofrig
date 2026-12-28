"""Standalone stdlib-only Track A guest runner for isolated KV storage engine grading.

Mounts ONLY the zero-leakage starter runtime (`device.py`), the submitted
`storage_engine.py`, a `/data` directory, and a read-only host UDS directory
containing `device.sock` and `workload.sock`. Contains zero engine imports.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import importlib
import importlib.util
import json
import os
import signal
import socket
import sys
import threading
import traceback
from collections.abc import Generator
from pathlib import Path
from types import FrameType, ModuleType
from typing import Any, Literal, TypeGuard

DEVICE_SOCK_NAME = "device.sock"
WORKLOAD_SOCK_NAME = "workload.sock"
GUEST_PROTOCOL = "proofrig-isolated-fix-pr06/v1"
ERROR_PREFIX = "STORAGE_GUEST_ERROR:"
_MAX_LINE_BYTES = 256 * 1024
_IO_CHUNK_BYTES = 64 * 1024
_VALID_MODES: frozenset[str] = frozenset({"rb", "wb", "ab", "r+b"})
_REQUIRED_ENGINE_METHODS: tuple[str, ...] = (
    "open",
    "close",
    "put",
    "get",
    "delete",
    "open_snapshot",
    "close_snapshot",
    "flush",
    "start_compaction",
    "step_compaction",
    "compact",
)


class _DeviceInterruptedError(RuntimeError):
    """Raised when the host storage device interrupts an in-flight operation."""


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


def _send_json_line(sock: socket.socket, payload: dict[str, Any]) -> None:
    wire = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
    sock.sendall(wire)


class _HostDeviceRpcClient:
    """Thread-safe single-connection UDS NDJSON RPC client to host storage device."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buf = bytearray()
        self._lock = threading.Lock()

    def call(self, payload: dict[str, Any], *, timeout: float = 15.0) -> dict[str, Any]:
        with self._lock:
            _send_json_line(self._sock, payload)
            raw = _read_bounded_line(self._sock, max_bytes=_MAX_LINE_BYTES, timeout=timeout, buf=self._buf)
        if not raw:
            raise _DeviceInterruptedError("Host device RPC channel closed.")
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("Host device RPC returned non-object reply.")
        return parsed

    def close(self) -> None:
        with contextlib.suppress(OSError):
            self._sock.close()


def _raise_device_error(resp: dict[str, Any]) -> None:
    err_type = resp.get("error_type")
    msg = str(resp.get("message", "Device RPC failed."))
    if err_type == "device_interrupted":
        raise _DeviceInterruptedError(msg)
    if err_type == "ValueError":
        raise ValueError(msg)
    if err_type == "FileNotFoundError":
        raise FileNotFoundError(msg)
    if err_type == "PermissionError":
        raise PermissionError(msg)
    if err_type == "OSError":
        raise OSError(msg)
    raise RuntimeError(msg)


def _build_remote_device_classes(device_mod: ModuleType) -> tuple[type[Any], type[Any]]:
    """Build starter-subclass RPC proxies for StorageDevice and TrackedFile."""
    base_tracked = device_mod.TrackedFile
    base_device = device_mod.StorageDevice

    class _RemoteTrackedFile(base_tracked):
        def __init__(
            self,
            device: _RemoteStorageDevice,
            name: str,
            mode: str,
            *,
            fd_id: int,
        ) -> None:
            self._remote_device = device
            self._name = name
            self._mode = mode
            self._fd_id = fd_id
            self._closed = False

        @property
        def name(self) -> str:
            return self._name

        @property
        def closed(self) -> bool:
            return self._closed

        def _ensure_open(self) -> None:
            if self._closed:
                raise ValueError(f"File handle for {self._name} is already closed.")

        def read(self, size: int = -1) -> bytes:
            self._ensure_open()
            if not isinstance(size, int) or isinstance(size, bool):
                raise ValueError(f"read size must be int, got {size!r}")
            if size == 0:
                return b""
            out = bytearray()
            remaining = size
            while True:
                req_size = _IO_CHUNK_BYTES if remaining < 0 else min(_IO_CHUNK_BYTES, remaining)
                resp = self._remote_device._call({"op": "file_read", "fd_id": self._fd_id, "size": req_size})
                chunk = base64.b64decode(str(resp["data_b64"]).encode("ascii"), validate=True)
                if not chunk:
                    break
                out.extend(chunk)
                if remaining > 0:
                    remaining -= len(chunk)
                    if remaining <= 0:
                        break
                elif len(chunk) < req_size:
                    break
            return bytes(out)

        def readline(self) -> bytes:
            self._ensure_open()
            resp = self._remote_device._call({"op": "file_readline", "fd_id": self._fd_id})
            return base64.b64decode(str(resp["data_b64"]).encode("ascii"), validate=True)

        def write(self, data: bytes | bytearray) -> int:
            self._ensure_open()
            raw = bytes(data)
            if not raw:
                return 0
            total = 0
            for offset in range(0, len(raw), _IO_CHUNK_BYTES):
                chunk = raw[offset : offset + _IO_CHUNK_BYTES]
                encoded = base64.b64encode(chunk).decode("ascii")
                resp = self._remote_device._call({"op": "file_write", "fd_id": self._fd_id, "data_b64": encoded})
                total += int(resp["written"])
            return total

        def seek(self, offset: int, whence: int = 0) -> int:
            self._ensure_open()
            resp = self._remote_device._call(
                {"op": "file_seek", "fd_id": self._fd_id, "offset": offset, "whence": whence}
            )
            return int(resp["pos"])

        def tell(self) -> int:
            self._ensure_open()
            resp = self._remote_device._call({"op": "file_tell", "fd_id": self._fd_id})
            return int(resp["pos"])

        def truncate(self, size: int | None = None) -> int:
            self._ensure_open()
            resp = self._remote_device._call({"op": "file_truncate", "fd_id": self._fd_id, "size": size})
            return int(resp["pos"])

        def flush(self) -> None:
            self._ensure_open()
            self._remote_device._call({"op": "file_flush", "fd_id": self._fd_id})

        def sync(self, *, wal: bool = False) -> None:
            self._ensure_open()
            self._remote_device._call({"op": "file_sync", "fd_id": self._fd_id, "wal": bool(wal)})

        def close(self) -> None:
            if self._closed:
                return
            self._closed = True
            with contextlib.suppress(_DeviceInterruptedError, OSError):
                self._remote_device._call({"op": "file_close", "fd_id": self._fd_id})

        def __enter__(self) -> _RemoteTrackedFile:
            return self

        def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
            self.close()

    class _RemoteStorageDevice(base_device):
        def __init__(self, data_dir: Path, *, rpc: _HostDeviceRpcClient) -> None:
            self._data_dir = data_dir
            self._rpc = rpc
            self._fg_ms = 0.0
            self._bg_ms = 0.0
            self._now_ms = 0.0
            self._total_bytes_written = 0
            self._total_bytes_read = 0
            self._open_fds = 0
            self._peak_open_fds = 0
            self._leaked_fds = 0
            self._max_tables_probed_per_get = 0

        def _sync_meta(self, resp: dict[str, Any]) -> None:
            meta = resp.get("meta")
            if not isinstance(meta, dict):
                return
            self._fg_ms = float(meta["fg_ms"])
            self._bg_ms = float(meta["bg_ms"])
            self._now_ms = float(meta["now_ms"])
            self._total_bytes_written = int(meta["total_bytes_written"])
            self._total_bytes_read = int(meta["total_bytes_read"])
            self._open_fds = int(meta["open_fds"])
            self._peak_open_fds = int(meta["peak_open_fds"])
            self._leaked_fds = int(meta["leaked_fds"])
            self._max_tables_probed_per_get = int(meta["max_tables_probed_per_get"])

        def _call(self, payload: dict[str, Any]) -> dict[str, Any]:
            resp = self._rpc.call(payload)
            self._sync_meta(resp)
            if not resp.get("ok"):
                _raise_device_error(resp)
            return resp

        @property
        def data_dir(self) -> Path:
            return self._data_dir

        @property
        def fg_ms(self) -> float:
            return self._fg_ms

        @property
        def bg_ms(self) -> float:
            return self._bg_ms

        @property
        def now_ms(self) -> float:
            return self._now_ms

        @property
        def total_bytes_written(self) -> int:
            return self._total_bytes_written

        @property
        def total_bytes_read(self) -> int:
            return self._total_bytes_read

        @property
        def open_fds(self) -> int:
            return self._open_fds

        @property
        def peak_open_fds(self) -> int:
            return self._peak_open_fds

        @property
        def leaked_fds(self) -> int:
            return self._leaked_fds

        @property
        def max_tables_probed_per_get(self) -> int:
            return self._max_tables_probed_per_get

        @contextlib.contextmanager
        def background_io(self) -> Generator[None]:
            self._call({"op": "enter_background_io"})
            try:
                yield
            finally:
                with contextlib.suppress(_DeviceInterruptedError, OSError):
                    self._call({"op": "exit_background_io"})

        @contextlib.contextmanager
        def exclusive_io_lock(self) -> Generator[None]:
            self._call({"op": "enter_exclusive_io_lock"})
            try:
                yield
            finally:
                with contextlib.suppress(_DeviceInterruptedError, OSError):
                    self._call({"op": "exit_exclusive_io_lock"})

        @contextlib.contextmanager
        def measure_get(self) -> Generator[None]:
            self._call({"op": "enter_measure_get"})
            try:
                yield
            finally:
                with contextlib.suppress(_DeviceInterruptedError, OSError):
                    self._call({"op": "exit_measure_get"})

        def open_file(self, name: str, mode: Literal["rb", "wb", "ab", "r+b"]) -> _RemoteTrackedFile:
            if mode not in _VALID_MODES:
                raise ValueError(f"Unsupported file mode: {mode!r}")
            resp = self._call({"op": "open_file", "name": name, "mode": mode})
            return _RemoteTrackedFile(self, name, mode, fd_id=int(resp["fd_id"]))

        def atomic_rename(self, src_name: str, dst_name: str) -> None:
            self._call({"op": "atomic_rename", "src_name": src_name, "dst_name": dst_name})

        def unlink(self, name: str) -> None:
            self._call({"op": "unlink", "name": name})

        def sync_dir(self) -> None:
            self._call({"op": "sync_dir"})

        def exists(self, name: str) -> bool:
            resp = self._call({"op": "exists", "name": name})
            return bool(resp["exists"])

        def file_size(self, name: str) -> int:
            resp = self._call({"op": "file_size", "name": name})
            return int(resp["size"])

        def list_files(self) -> tuple[str, ...]:
            resp = self._call({"op": "list_files"})
            return tuple(str(name) for name in resp["files"])

        def force_close_all(self) -> None:
            raise PermissionError("force_close_all is reserved for the host verifier.")

    return _RemoteStorageDevice, _RemoteTrackedFile


def _load_module_from_path(path: Path, module_name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module {module_name!r} from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _has_engine_interface(candidate: Any) -> TypeGuard[type[Any]]:
    return isinstance(candidate, type) and all(
        callable(getattr(candidate, meth, None)) for meth in _REQUIRED_ENGINE_METHODS
    )


def _select_engine_cls(module: ModuleType) -> type[Any]:
    for name in ("LearnerStorageEngine", "StorageEngine"):
        candidate = getattr(module, name, None)
        if _has_engine_interface(candidate) and candidate.__module__ == module.__name__:
            return candidate
    raise ValueError("Submission must define 'StorageEngine' in storage_engine.py.")


class _WorkloadDispatcher:
    """Executes host-driven storage engine commands and keeps snapshot handles opaque."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine
        self._next_snap_handle = 1
        self._snapshots: dict[int, Any] = {}

    def dispatch(self, cmd: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        op = cmd.get("op")
        if op == "finish":
            return {"ok": True}, True
        try:
            reply = self._dispatch_engine_op(str(op), cmd)
            return reply, False
        except _DeviceInterruptedError:
            return {"ok": False, "error_type": "device_interrupted", "message": "Device interrupted."}, True
        except Exception as exc:
            return {
                "ok": False,
                "error_type": type(exc).__name__,
                "message": str(exc)[:512],
            }, False

    def _op_open(self, _cmd: dict[str, Any]) -> dict[str, Any]:
        self._engine.open()
        return {
            "ok": True,
            "is_open": bool(self._engine.is_open),
            "recovery_clean": bool(self._engine.recovery_clean),
            "seq_no": int(self._engine.seq_no),
            "has_pending_compaction": bool(self._engine.has_pending_compaction),
        }

    def _op_close(self, _cmd: dict[str, Any]) -> dict[str, Any]:
        self._engine.close()
        return {"ok": True, "is_open": bool(self._engine.is_open)}

    def _op_put(self, cmd: dict[str, Any]) -> dict[str, Any]:
        val = base64.b64decode(str(cmd["value_b64"]).encode("ascii"), validate=True)
        seq = self._engine.put(str(cmd["key"]), val)
        return {"ok": True, "seq_no": int(seq), "has_pending_compaction": bool(self._engine.has_pending_compaction)}

    def _op_delete(self, cmd: dict[str, Any]) -> dict[str, Any]:
        seq = self._engine.delete(str(cmd["key"]))
        return {"ok": True, "seq_no": int(seq), "has_pending_compaction": bool(self._engine.has_pending_compaction)}

    def _op_get(self, cmd: dict[str, Any]) -> dict[str, Any]:
        raw_handle = cmd.get("snapshot_handle")
        if raw_handle is None:
            val = self._engine.get(str(cmd["key"]))
        else:
            val = self._engine.get(str(cmd["key"]), snapshot=self._snapshots[int(raw_handle)])
        if val is None:
            return {"ok": True, "found": False, "value_b64": None}
        return {"ok": True, "found": True, "value_b64": base64.b64encode(bytes(val)).decode("ascii")}

    def _op_open_snapshot(self, _cmd: dict[str, Any]) -> dict[str, Any]:
        snap = self._engine.open_snapshot()
        handle = self._next_snap_handle
        self._next_snap_handle += 1
        self._snapshots[handle] = snap
        return {"ok": True, "snapshot_handle": handle, "seq_no": int(snap.seq_no)}

    def _op_close_snapshot(self, cmd: dict[str, Any]) -> dict[str, Any]:
        self._engine.close_snapshot(self._snapshots.pop(int(cmd["snapshot_handle"])))
        return {"ok": True}

    def _op_flush(self, _cmd: dict[str, Any]) -> dict[str, Any]:
        self._engine.flush()
        return {"ok": True, "has_pending_compaction": bool(self._engine.has_pending_compaction)}

    def _op_start_compaction(self, cmd: dict[str, Any]) -> dict[str, Any]:
        started = self._engine.start_compaction(full=bool(cmd["full"]), flush_memtable=bool(cmd["flush_memtable"]))
        return {
            "ok": True,
            "started": bool(started),
            "has_pending_compaction": bool(self._engine.has_pending_compaction),
        }

    def _op_step_compaction(self, cmd: dict[str, Any]) -> dict[str, Any]:
        more = self._engine.step_compaction(max_runs=int(cmd["max_runs"]))
        return {"ok": True, "more": bool(more), "has_pending_compaction": bool(self._engine.has_pending_compaction)}

    def _op_compact(self, cmd: dict[str, Any]) -> dict[str, Any]:
        self._engine.compact(full=bool(cmd["full"]))
        return {"ok": True, "has_pending_compaction": bool(self._engine.has_pending_compaction)}

    def _dispatch_engine_op(self, op: str, cmd: dict[str, Any]) -> dict[str, Any]:
        handlers = {
            "open": self._op_open,
            "close": self._op_close,
            "put": self._op_put,
            "delete": self._op_delete,
            "get": self._op_get,
            "open_snapshot": self._op_open_snapshot,
            "close_snapshot": self._op_close_snapshot,
            "flush": self._op_flush,
            "start_compaction": self._op_start_compaction,
            "step_compaction": self._op_step_compaction,
            "compact": self._op_compact,
        }
        handler = handlers.get(op)
        if handler is None:
            raise ValueError(f"Unsupported workload command: {op!r}")
        return handler(cmd)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Isolated KV storage engine guest runner.")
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
        raise PermissionError(f"{label}_UDS_SELINUX_EACCES: cannot connect to {path.name}: {exc}") from exc
    except OSError as exc:
        sock.close()
        raise OSError(f"{label}_UDS_CONNECT_ERROR: cannot connect to {path.name}: {exc}") from exc
    return sock


def _run_storage_session(args: argparse.Namespace, device_rpc: _HostDeviceRpcClient, wl_sock: socket.socket) -> int:
    work_dir_str = str(args.work_dir)
    if work_dir_str not in sys.path:
        sys.path.insert(0, work_dir_str)

    device_mod = importlib.import_module("device")
    remote_device_cls, _ = _build_remote_device_classes(device_mod)
    remote_device = remote_device_cls(args.data_dir, rpc=device_rpc)

    engine_mod = _load_module_from_path(args.work_dir / "storage_engine.py", "storage_engine")
    engine_cls = _select_engine_cls(engine_mod)
    impl_name = str(getattr(engine_cls, "name", engine_cls.__name__))[:128]
    engine = engine_cls(args.data_dir, remote_device)
    dispatcher = _WorkloadDispatcher(engine)

    _send_json_line(wl_sock, {"op": "hello", "protocol": GUEST_PROTOCOL, "implementation": impl_name})

    wl_buf = bytearray()
    while True:
        raw = _read_bounded_line(wl_sock, max_bytes=_MAX_LINE_BYTES, timeout=30.0, buf=wl_buf)
        if not raw:
            break
        stripped = raw.strip()
        if not stripped:
            continue
        cmd = json.loads(stripped.decode("utf-8"))
        if not isinstance(cmd, dict):
            raise ValueError("Host workload command must be a JSON object.")
        reply, should_stop = dispatcher.dispatch(cmd)
        with contextlib.suppress(OSError):
            _send_json_line(wl_sock, reply)
        if should_stop:
            break
    return 0


def main(argv: list[str] | None = None) -> int:
    # Route guest stdout writes to stderr; control and I/O travel strictly over UDS sockets.
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    os.umask(0o022)
    args = _build_parser().parse_args(argv)

    stop_event = threading.Event()

    def _on_signal(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    try:
        dev_sock = _connect_uds(args.uds_dir / DEVICE_SOCK_NAME, label="DEVICE")
    except (PermissionError, OSError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 126

    try:
        wl_sock = _connect_uds(args.uds_dir / WORKLOAD_SOCK_NAME, label="WORKLOAD")
    except (PermissionError, OSError) as exc:
        with contextlib.suppress(OSError):
            dev_sock.close()
        sys.stderr.write(f"{exc}\n")
        return 126

    device_rpc = _HostDeviceRpcClient(dev_sock)
    try:
        return _run_storage_session(args, device_rpc, wl_sock)
    except Exception as exc:
        sys.stderr.write(traceback.format_exc(limit=8) + "\n")
        sys.stderr.write(f"{ERROR_PREFIX} {type(exc).__name__}: {exc}\n")
        sys.stderr.flush()
        with contextlib.suppress(Exception):
            _send_json_line(wl_sock, {"op": "run_error", "error": f"{type(exc).__name__}: {exc}"[:512]})
        return 1
    finally:
        with contextlib.suppress(OSError):
            wl_sock.close()
        device_rpc.close()


if __name__ == "__main__":
    raise SystemExit(main())
