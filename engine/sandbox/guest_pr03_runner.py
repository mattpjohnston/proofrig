"""Standalone stdlib-only Track A guest runner for isolated checkpoint fan-out grading.

Mounts ONLY the zero-leakage starter interface modules (`fabric.py`, `resources.py`),
the submitted `fanout.py`, a writable `/data` directory containing per-worker
directories (origin checkpoint stays strictly on the host), and a read-only
host UDS directory containing `fabric.sock`. Contains zero engine imports.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import importlib
import importlib.util
import json
import math
import os
import signal
import socket
import stat
import sys
import threading
import traceback
from pathlib import Path
from types import FrameType, ModuleType
from typing import Any, BinaryIO, cast

FABRIC_SOCK_NAME = "fabric.sock"
GUEST_PROTOCOL = "isolated-fanout/v1"
ERROR_PREFIX = "FANOUT_GUEST_ERROR:"
_MAX_RPC_LINE_BYTES = 256 * 1024
_VALID_MODES: frozenset[str] = frozenset({"rb", "wb", "ab", "r+b", "w+b"})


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


class _HostFabricRpcClient:
    """Thread-safe persistent single-connection UDS NDJSON RPC client to host fabric server."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buf = bytearray()
        self._lock = threading.Lock()

    def call(self, payload: dict[str, Any], *, timeout: float = 15.0) -> dict[str, Any]:
        wire = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        with self._lock:
            self._sock.sendall(wire)
            raw = _read_bounded_line(self._sock, max_bytes=_MAX_RPC_LINE_BYTES, timeout=timeout, buf=self._buf)
        if not raw:
            raise OSError("Host fabric RPC channel closed unexpectedly.")
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("Host fabric RPC returned non-object reply.")
        return parsed

    def receive_start(self, *, timeout: float = 15.0) -> dict[str, Any]:
        with self._lock:
            raw = _read_bounded_line(self._sock, max_bytes=_MAX_RPC_LINE_BYTES, timeout=timeout, buf=self._buf)
        if not raw:
            raise OSError("Host fabric RPC channel closed before start frame.")
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict) or parsed.get("op") != "start":
            raise ValueError("Expected host start frame on fabric RPC channel.")
        return parsed

    def close(self) -> None:
        with contextlib.suppress(OSError):
            self._sock.close()


def _validate_worker_file_path(worker_root: Path, raw_path: Path) -> str:
    """Ensure `raw_path` is a single regular filename directly inside `worker_root` without symlinks."""
    path = Path(raw_path)
    if path.is_symlink():
        raise OSError(f"Refusing symlink path: {path}")
    resolved_root = worker_root.resolve()
    resolved_parent = path.parent.resolve()
    if resolved_parent != resolved_root:
        raise OSError(f"File path {path} escapes worker directory {resolved_root}")
    name = path.name
    if not name or name in {".", ".."} or "/" in name or "\x00" in name:
        raise OSError(f"Invalid filename in worker directory: {name!r}")
    return name


def _open_regular_nofollow(path: Path, mode: str) -> BinaryIO:
    flags = (
        os.O_NOFOLLOW
        | {
            "rb": os.O_RDONLY | os.O_NONBLOCK,
            "wb": os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
            "ab": os.O_WRONLY | os.O_CREAT | os.O_APPEND,
            "r+b": os.O_RDWR | os.O_NONBLOCK,
            "w+b": os.O_RDWR | os.O_CREAT | os.O_TRUNC,
        }[mode]
    )
    fd = os.open(str(path), flags, 0o644)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(f"Target path {path} is not a regular file.")
        return cast(BinaryIO, os.fdopen(fd, mode))
    except BaseException:
        with contextlib.suppress(OSError):
            os.close(fd)
        raise


def _build_remote_classes(
    fabric_mod: ModuleType,
    resources_mod: ModuleType,
) -> tuple[type[Any], type[Any], type[Any], type[Any], type[Any]]:
    """Build starter-subclass RPC proxies for resources and network fabric."""
    base_fabric_error = fabric_mod.FabricError
    base_timeout_error = fabric_mod.TransferTimeoutError
    base_not_avail_error = fabric_mod.ChunkNotAvailableError
    base_mem_error = resources_mod.MemoryLimitExceededError
    base_fd_error = resources_mod.FdLimitExceededError
    base_tracked_file = resources_mod.TrackedFile
    base_node_tracker = resources_mod.NodeResourceTracker
    base_cluster_monitor = resources_mod.ClusterResourceMonitor
    base_network_fabric = fabric_mod.NetworkFabric

    class _TransferInterruptedError(base_fabric_error):
        def __init__(self, node_id: str, chunk_id: int, *, crash_ms: float) -> None:
            super().__init__(f"Node {node_id} interrupted mid-write of chunk {chunk_id}")
            self.node_id = node_id
            self.chunk_id = chunk_id
            self.crash_ms = crash_ms
            self.end_ms = crash_ms

    class _RemoteTrackedFile(base_tracked_file):
        def __init__(
            self,
            tracker: _RemoteNodeResourceTracker,
            handle: BinaryIO,
            path: Path,
            *,
            fd_id: int,
            rel_path: str,
        ) -> None:
            super().__init__(tracker, handle, path)
            self._remote_tracker = tracker
            self._fd_id = fd_id
            self._rel_path = rel_path

        def _write_direct_bytes(self, data: bytes, *, frame_bytes: int, hasher: Any | None) -> None:
            view = memoryview(data)
            for offset in range(0, len(view), frame_bytes):
                chunk = view[offset : offset + frame_bytes]
                self._handle.write(chunk)
                if hasher is not None:
                    hasher.update(chunk)
            self._handle.flush()

        def close(self) -> None:
            if self._closed:
                return
            self._closed = True
            try:
                self._handle.close()
            finally:
                self._remote_tracker._release_remote_fd(self)

    class _RemoteNodeResourceTracker(base_node_tracker):
        def __init__(
            self,
            node_id: str,
            *,
            worker_root: Path,
            max_mem_bytes: int,
            max_open_fds: int,
            rpc: _HostFabricRpcClient,
        ) -> None:
            super().__init__(node_id, max_mem_bytes=max_mem_bytes, max_open_fds=max_open_fds, enforce=False)
            self._worker_root = worker_root
            self._rpc = rpc
            self._live_files: dict[int, _RemoteTrackedFile] = {}

        def alloc_buffer(self, nbytes: int) -> None:
            if not isinstance(nbytes, int) or isinstance(nbytes, bool) or nbytes < 0:
                raise ValueError(f"Buffer allocation must be non-negative int, got {nbytes!r}")
            resp = self._rpc.call({"op": "alloc_buffer", "node_id": self.node_id, "nbytes": nbytes})
            if not resp.get("ok"):
                err_type = resp.get("error_type")
                msg = str(resp.get("message", "alloc_buffer failed"))
                if err_type == "MemoryLimitExceededError":
                    raise base_mem_error(msg)
                raise ValueError(msg)

        def release_buffer(self, nbytes: int) -> None:
            if not isinstance(nbytes, int) or isinstance(nbytes, bool) or nbytes < 0:
                raise ValueError(f"Buffer release must be non-negative int, got {nbytes!r}")
            resp = self._rpc.call({"op": "release_buffer", "node_id": self.node_id, "nbytes": nbytes})
            if not resp.get("ok"):
                raise ValueError(str(resp.get("message", "release_buffer failed")))

        def open_file(self, path: Path, mode: str = "rb") -> _RemoteTrackedFile:
            if mode not in _VALID_MODES:
                raise ValueError(f"Unsupported file mode: {mode!r}")
            rel_path = _validate_worker_file_path(self._worker_root, Path(path))
            raw_handle = _open_regular_nofollow(self._worker_root / rel_path, mode)
            try:
                resp = self._rpc.call({"op": "open_file", "node_id": self.node_id, "rel_path": rel_path, "mode": mode})
            except BaseException:
                with contextlib.suppress(OSError):
                    raw_handle.close()
                raise
            if not resp.get("ok"):
                with contextlib.suppress(OSError):
                    raw_handle.close()
                err_type = resp.get("error_type")
                msg = str(resp.get("message", "open_file failed"))
                if err_type == "FdLimitExceededError":
                    raise base_fd_error(msg)
                raise base_fabric_error(msg)
            fd_id = int(resp["fd_id"])
            tracked = _RemoteTrackedFile(self, raw_handle, Path(path), fd_id=fd_id, rel_path=rel_path)
            with self._lock:
                self._live_files[fd_id] = tracked
            return tracked

        def _release_remote_fd(self, tracked: _RemoteTrackedFile) -> None:
            with self._lock:
                self._live_files.pop(tracked._fd_id, None)
            with contextlib.suppress(Exception):
                self._rpc.call({"op": "close_file", "node_id": self.node_id, "fd_id": tracked._fd_id})

        def simulate_process_crash(self) -> None:
            resp = self._rpc.call({"op": "simulate_process_crash", "node_id": self.node_id})
            if not resp.get("accepted"):
                return
            with self._lock:
                handles = list(self._live_files.values())
                self._live_files.clear()
            for tracked in handles:
                if not tracked.closed:
                    tracked._closed = True
                    with contextlib.suppress(OSError):
                        tracked._handle.close()

        def snapshot(self) -> Any:
            resp = self._rpc.call({"op": "snapshot", "node_id": self.node_id})
            snap = resp["snapshot"]
            return resources_mod.NodeResourceSnapshot(
                node_id=str(snap["node_id"]),
                active_mem_bytes=int(snap["active_mem_bytes"]),
                peak_mem_bytes=int(snap["peak_mem_bytes"]),
                max_mem_bytes=int(snap["max_mem_bytes"]),
                mem_breaches=int(snap["mem_breaches"]),
                active_open_fds=int(snap["active_open_fds"]),
                peak_open_fds=int(snap["peak_open_fds"]),
                max_open_fds=int(snap["max_open_fds"]),
                fd_breaches=int(snap["fd_breaches"]),
                leaked_fds=int(snap["leaked_fds"]),
            )

        def force_cleanup(self) -> int:
            raise PermissionError("force_cleanup is reserved for the host verifier.")

    class _RemoteClusterResourceMonitor(base_cluster_monitor):
        def __init__(
            self,
            worker_ids: tuple[str, ...],
            *,
            data_root: Path,
            max_mem_bytes: int,
            max_open_fds: int,
            rpc: _HostFabricRpcClient,
        ) -> None:
            self.worker_ids = worker_ids
            self.max_mem_bytes = max_mem_bytes
            self.max_open_fds = max_open_fds
            self._rpc = rpc
            self._remote_trackers: dict[str, _RemoteNodeResourceTracker] = {
                nid: _RemoteNodeResourceTracker(
                    nid,
                    worker_root=data_root / nid,
                    max_mem_bytes=max_mem_bytes,
                    max_open_fds=max_open_fds,
                    rpc=rpc,
                )
                for nid in worker_ids
            }

        def tracker_for(self, host_id: str) -> _RemoteNodeResourceTracker:
            if host_id not in self._remote_trackers:
                raise KeyError(f"Unknown worker tracker: {host_id}")
            return self._remote_trackers[host_id]

        def worker_summary(self) -> Any:
            resp = self._rpc.call({"op": "worker_summary"})
            raw = resp["summary"]
            per_node = {
                nid: resources_mod.NodeResourceSnapshot(
                    node_id=str(snap["node_id"]),
                    active_mem_bytes=int(snap["active_mem_bytes"]),
                    peak_mem_bytes=int(snap["peak_mem_bytes"]),
                    max_mem_bytes=int(snap["max_mem_bytes"]),
                    mem_breaches=int(snap["mem_breaches"]),
                    active_open_fds=int(snap["active_open_fds"]),
                    peak_open_fds=int(snap["peak_open_fds"]),
                    max_open_fds=int(snap["max_open_fds"]),
                    fd_breaches=int(snap["fd_breaches"]),
                    leaked_fds=int(snap["leaked_fds"]),
                )
                for nid, snap in raw["per_node"].items()
            }
            return resources_mod.ClusterResourceSummary(
                peak_node_mem_bytes=int(raw["peak_node_mem_bytes"]),
                max_mem_bytes=int(raw["max_mem_bytes"]),
                peak_open_fds=int(raw["peak_open_fds"]),
                max_open_fds=int(raw["max_open_fds"]),
                leaked_fds=int(raw["leaked_fds"]),
                mem_breaches=int(raw["mem_breaches"]),
                fd_breaches=int(raw["fd_breaches"]),
                per_node=per_node,
            )

        def force_cleanup_all(self) -> int:
            raise PermissionError("force_cleanup_all is reserved for the host verifier.")

    class _RemoteNetworkFabric(base_network_fabric):
        def __init__(
            self,
            *,
            manifest: Any,
            worker_ids: tuple[str, ...],
            data_root: Path,
            frame_bytes: int,
            rpc: _HostFabricRpcClient,
        ) -> None:
            self.manifest = manifest
            self.frame_bytes = frame_bytes
            self._worker_dirs: dict[str, Path] = {nid: data_root / nid for nid in worker_ids}
            self._rpc = rpc

        def worker_dir(self, node_id: str) -> Path:
            if node_id == "origin" or node_id not in self._worker_dirs:
                raise KeyError(f"Unknown worker node: {node_id}")
            return self._worker_dirs[node_id]

        def chunk_ready_ms(self, host_id: str, chunk_id: int) -> float | None:
            resp = self._rpc.call({"op": "chunk_ready_ms", "host_id": host_id, "chunk_id": chunk_id})
            val = resp.get("ready_ms")
            return None if val is None else float(val)

        def egress_free_ms(self, host_id: str) -> float:
            resp = self._rpc.call({"op": "egress_free_ms", "host_id": host_id})
            if not resp.get("ok"):
                raise KeyError(str(resp.get("message", host_id)))
            return float(resp["ms"])

        def ingress_free_ms(self, host_id: str) -> float:
            resp = self._rpc.call({"op": "ingress_free_ms", "host_id": host_id})
            if not resp.get("ok"):
                raise KeyError(str(resp.get("message", host_id)))
            return float(resp["ms"])

        def origin_bytes_sent(self) -> int:
            resp = self._rpc.call({"op": "origin_bytes_sent"})
            return int(resp["bytes"])

        def host_bytes_sent(self) -> dict[str, int]:
            resp = self._rpc.call({"op": "host_bytes_sent"})
            return {str(k): int(v) for k, v in resp["host_bytes"].items()}

        def record_span(self, span: Any) -> None:
            self._rpc.call(
                {
                    "op": "record_span",
                    "span": {
                        "node_id": str(span.node_id),
                        "op": str(span.op),
                        "chunk_id": int(span.chunk_id),
                        "start_ms": float(span.start_ms),
                        "end_ms": float(span.end_ms),
                        "bytes": int(span.bytes),
                        "peer_id": str(span.peer_id),
                    },
                }
            )

        def spans(self) -> tuple[Any, ...]:
            resp = self._rpc.call({"op": "spans"})
            return tuple(
                fabric_mod.TraceSpan(
                    node_id=str(s["node_id"]),
                    op=str(s["op"]),
                    chunk_id=int(s["chunk_id"]),
                    start_ms=float(s["start_ms"]),
                    end_ms=float(s["end_ms"]),
                    bytes=int(s["bytes"]),
                    peer_id=str(s["peer_id"]),
                )
                for s in resp["spans"]
            )

        def transfer_chunk(
            self,
            src_host: str,
            dst_host: str,
            chunk_id: int,
            dst_file: Any,
            *,
            start_after_ms: float = 0.0,
            timeout_ms: float | None = None,
            hasher: Any | None = None,
            capture_bytes: bool = False,
        ) -> tuple[Any, bytes | None]:
            if (
                not isinstance(start_after_ms, int | float)
                or isinstance(start_after_ms, bool)
                or not math.isfinite(float(start_after_ms))
            ):
                raise ValueError(f"start_after_ms must be finite, got {start_after_ms!r}")
            if timeout_ms is not None and (
                not isinstance(timeout_ms, int | float)
                or isinstance(timeout_ms, bool)
                or not math.isfinite(float(timeout_ms))
                or float(timeout_ms) <= 0.0
            ):
                raise ValueError(f"timeout_ms must be None or a positive finite float, got {timeout_ms!r}")
            if not isinstance(dst_file, _RemoteTrackedFile) or dst_file.closed:
                raise base_fabric_error("dst_file must be an open TrackedFile opened via resources.tracker_for().")
            if dst_file._remote_tracker.node_id != dst_host:
                raise base_fabric_error(f"dst_file belongs to {dst_file._remote_tracker.node_id}, not {dst_host}.")

            dst_file.flush()
            resp = self._rpc.call(
                {
                    "op": "transfer_chunk",
                    "src_host": src_host,
                    "dst_host": dst_host,
                    "chunk_id": chunk_id,
                    "fd_id": dst_file._fd_id,
                    "dst_rel_path": dst_file._rel_path,
                    "start_after_ms": float(start_after_ms),
                    "timeout_ms": None if timeout_ms is None else float(timeout_ms),
                    "capture_bytes": bool(capture_bytes),
                }
            )
            if not resp.get("ok"):
                err_type = resp.get("error_type")
                msg = str(resp.get("message", "transfer_chunk failed"))
                if err_type == "TransferTimeoutError":
                    raise base_timeout_error(msg, end_ms=float(resp["end_ms"]))
                if err_type == "ChunkNotAvailableError":
                    raise base_not_avail_error(msg)
                if err_type == "TransferInterruptedError":
                    partial_b64 = resp.get("partial_b64")
                    if isinstance(partial_b64, str) and partial_b64:
                        partial_bytes = base64.b64decode(partial_b64.encode("ascii"))
                        dst_file._write_direct_bytes(partial_bytes, frame_bytes=self.frame_bytes, hasher=None)
                    raise _TransferInterruptedError(
                        str(resp["node_id"]),
                        int(resp["chunk_id"]),
                        crash_ms=float(resp["crash_ms"]),
                    )
                if err_type == "KeyError":
                    raise KeyError(msg)
                if err_type == "ValueError":
                    raise ValueError(msg)
                raise base_fabric_error(msg)

            payload_bytes = base64.b64decode(str(resp["data_b64"]).encode("ascii"))
            dst_file._write_direct_bytes(payload_bytes, frame_bytes=self.frame_bytes, hasher=hasher)
            rec = resp["receipt"]
            receipt = fabric_mod.TransferReceipt(
                chunk_id=int(rec["chunk_id"]),
                src_host=str(rec["src_host"]),
                dst_host=str(rec["dst_host"]),
                start_ms=float(rec["start_ms"]),
                end_ms=float(rec["end_ms"]),
                bytes_transferred=int(rec["bytes_transferred"]),
            )
            return receipt, (payload_bytes if capture_bytes else None)

    return (
        _TransferInterruptedError,
        _RemoteTrackedFile,
        _RemoteNodeResourceTracker,
        _RemoteClusterResourceMonitor,
        _RemoteNetworkFabric,
    )


def _load_module_from_path(path: Path, module_name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module {module_name!r} from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _select_fanout_cls(module: ModuleType) -> type[Any]:
    """Select an explicitly named or unique locally-defined fan-out class."""
    for name in ("LearnerFanout", "CheckpointFanout"):
        candidate = getattr(module, name, None)
        if (
            isinstance(candidate, type)
            and candidate.__module__ == module.__name__
            and callable(getattr(candidate, "run", None))
        ):
            return candidate
    local_candidates = [
        obj
        for obj in vars(module).values()
        if isinstance(obj, type) and obj.__module__ == module.__name__ and callable(getattr(obj, "run", None))
    ]
    if len(local_candidates) == 1:
        return local_candidates[0]
    raise ValueError("Submission must define 'LearnerFanout' or 'CheckpointFanout' with a run() method.")


def _reconstruct_manifest(fabric_mod: ModuleType, raw: dict[str, Any]) -> Any:
    chunks = tuple(
        fabric_mod.ChunkMeta(
            chunk_id=int(c["chunk_id"]),
            filename=str(c["filename"]),
            size_bytes=int(c["size_bytes"]),
            sha256=str(c["sha256"]),
        )
        for c in raw["chunks"]
    )
    return fabric_mod.CheckpointManifest(
        checkpoint_id=str(raw["checkpoint_id"]),
        chunk_size_bytes=int(raw["chunk_size_bytes"]),
        total_bytes=int(raw["total_bytes"]),
        whole_sha256=str(raw["whole_sha256"]),
        chunks=chunks,
    )


def _serialize_outcome(outcome: Any) -> dict[str, Any]:
    completed = sorted(str(n) for n in getattr(outcome, "completed_nodes", ()))
    deadlocked = sorted(str(n) for n in getattr(outcome, "deadlocked_nodes", ()))
    crashed = sorted(str(n) for n in getattr(outcome, "crashed_nodes", ()))
    elapsed_raw = getattr(outcome, "elapsed_ms", 0.0)
    elapsed_ok = (
        isinstance(elapsed_raw, int | float) and not isinstance(elapsed_raw, bool) and math.isfinite(float(elapsed_raw))
    )
    elapsed_ms = float(elapsed_raw) if elapsed_ok else 0.0
    return {
        "completed_nodes": completed,
        "deadlocked_nodes": deadlocked,
        "crashed_nodes": crashed,
        "elapsed_ms": elapsed_ms,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Isolated checkpoint fan-out guest runner.")
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--uds-dir", type=Path, required=True)
    return parser


def _run_fanout_session(args: argparse.Namespace, rpc: _HostFabricRpcClient) -> int:
    work_dir_str = str(args.work_dir)
    if work_dir_str not in sys.path:
        sys.path.insert(0, work_dir_str)

    resources_mod = importlib.import_module("resources")
    fabric_mod = importlib.import_module("fabric")
    interrupted_cls, _, _, monitor_cls, fabric_cls = _build_remote_classes(fabric_mod, resources_mod)

    start_msg = rpc.receive_start(timeout=15.0)
    if start_msg.get("protocol") != GUEST_PROTOCOL:
        raise ValueError(f"Unsupported host start protocol: {start_msg.get('protocol')!r}")
    manifest = _reconstruct_manifest(fabric_mod, start_msg["manifest"])
    worker_ids = tuple(str(nid) for nid in start_msg["worker_ids"])
    frame_bytes = int(start_msg["frame_bytes"])
    max_mem_bytes = int(start_msg["max_mem_bytes"])
    max_open_fds = int(start_msg["max_open_fds"])

    remote_resources = monitor_cls(
        worker_ids,
        data_root=args.data_dir,
        max_mem_bytes=max_mem_bytes,
        max_open_fds=max_open_fds,
        rpc=rpc,
    )
    remote_fabric = fabric_cls(
        manifest=manifest,
        worker_ids=worker_ids,
        data_root=args.data_dir,
        frame_bytes=frame_bytes,
        rpc=rpc,
    )

    fanout_mod = _load_module_from_path(args.work_dir / "fanout.py", "fanout")
    fanout_cls = _select_fanout_cls(fanout_mod)
    impl_name = str(getattr(fanout_cls, "name", fanout_cls.__name__))

    try:
        outcome = fanout_cls().run(manifest, worker_ids, remote_fabric, remote_resources)
        outcome_payload = _serialize_outcome(outcome)
    except interrupted_cls as exc:
        outcome_payload = {
            "completed_nodes": [],
            "deadlocked_nodes": [],
            "crashed_nodes": sorted(worker_ids),
            "elapsed_ms": float(exc.crash_ms),
        }

    rpc.call({"op": "finish", "implementation": impl_name, "outcome": outcome_payload})
    return 0


def main(argv: list[str] | None = None) -> int:
    # Route all guest stdout writes to stderr; control/data travel exclusively over fabric.sock.
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    os.umask(0o022)
    args = _build_parser().parse_args(argv)

    stop_event = threading.Event()

    def _on_signal(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(15.0)
    try:
        sock.connect(str(args.uds_dir / FABRIC_SOCK_NAME))
    except PermissionError as exc:
        sys.stderr.write(f"FABRIC_UDS_SELINUX_EACCES: cannot connect to fabric socket: {exc}\n")
        return 126
    except OSError as exc:
        sys.stderr.write(f"FABRIC_UDS_CONNECT_ERROR: cannot connect to fabric socket: {exc}\n")
        return 126

    rpc = _HostFabricRpcClient(sock)
    try:
        return _run_fanout_session(args, rpc)
    except Exception as exc:
        sys.stderr.write(traceback.format_exc(limit=8) + "\n")
        sys.stderr.write(f"{ERROR_PREFIX} {type(exc).__name__}: {exc}\n")
        sys.stderr.flush()
        with contextlib.suppress(Exception):
            rpc.call({"op": "run_error", "error": f"{type(exc).__name__}: {exc}"})
        return 1
    finally:
        rpc.close()


if __name__ == "__main__":
    raise SystemExit(main())
