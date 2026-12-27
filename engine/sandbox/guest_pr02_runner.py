"""Standalone stdlib-only Track A guest runner for isolated KV scheduler grading.

Mounts ONLY the zero-leakage starter modules (`kv_cache.py`, `scheduler.py`),
the submitted candidate module (`submitted_scheduler.py`), and a read-only
host UDS directory containing `device.sock`. Contains zero engine imports.
"""

from __future__ import annotations

import argparse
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
from collections.abc import Sequence
from pathlib import Path
from types import FrameType, ModuleType
from typing import Any

DEVICE_SOCK_NAME = "device.sock"
GUEST_PROTOCOL = "isolated-scheduler/v1"
ERROR_PREFIX = "SCHEDULER_GUEST_ERROR:"
_MAX_HOST_LINE_BYTES = 1024 * 1024
_MAX_TOKENS_PER_CALL = 2048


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


class _HostDeviceRpcClient:
    """Thread-safe single-connection UDS NDJSON RPC client to host KV device server."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buf = bytearray()
        self._lock = threading.Lock()

    def call(self, payload: dict[str, Any], *, timeout: float = 15.0) -> dict[str, Any]:
        wire = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        with self._lock:
            self._sock.sendall(wire)
            raw = _read_bounded_line(self._sock, max_bytes=_MAX_HOST_LINE_BYTES, timeout=timeout, buf=self._buf)
        if not raw:
            raise OSError("Host device RPC channel closed unexpectedly.")
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("Host device RPC returned non-object reply.")
        return parsed

    def receive_start(self, *, timeout: float = 15.0) -> dict[str, Any]:
        with self._lock:
            raw = _read_bounded_line(self._sock, max_bytes=_MAX_HOST_LINE_BYTES, timeout=timeout, buf=self._buf)
        if not raw:
            raise OSError("Host device RPC channel closed before start frame.")
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict) or parsed.get("op") != "start":
            raise ValueError("Expected host start frame on device RPC channel.")
        return parsed

    def close(self) -> None:
        with contextlib.suppress(OSError):
            self._sock.close()


def _encode_owner(owner: Any) -> Any:
    if isinstance(owner, tuple):
        return list(owner)
    return owner


def _build_remote_pool_class(kv_mod: ModuleType) -> type[Any]:
    """Build a starter-subclass `RemoteKvBlockPool` delegating all device ops to the host."""
    base_pool = kv_mod.KvBlockPool
    base_oom_error = kv_mod.KvCacheOomError
    base_block = kv_mod.Block

    class RemoteKvBlockPool(base_pool):
        def __init__(
            self,
            total_blocks: int,
            block_size: int,
            *,
            rpc: _HostDeviceRpcClient,
        ) -> None:
            self.total_blocks = total_blocks
            self.block_size = block_size
            self.peak_blocks_used = 0
            self.oom_errors = 0
            self._now = 0.0
            self._free_blocks = total_blocks
            self._allocated: dict[Any, int] = {}
            self._cancelled_strict: set[int] = set()
            self._cancelled_polling: set[int] = set()
            self._rpc = rpc

        @property
        def now(self) -> float:
            return self._now

        @property
        def free_blocks(self) -> int:
            return self._free_blocks

        def _sync_meta(self, resp: dict[str, Any]) -> None:
            if "now" in resp:
                self._now = float(resp["now"])
            if "free_blocks" in resp:
                self._free_blocks = int(resp["free_blocks"])
            if "peak_blocks_used" in resp:
                self.peak_blocks_used = int(resp["peak_blocks_used"])
            if "oom_errors" in resp:
                self.oom_errors = int(resp["oom_errors"])
            if "cancelled_strict" in resp:
                self._cancelled_strict = {int(seq) for seq in resp["cancelled_strict"]}
            if "cancelled_polling" in resp:
                self._cancelled_polling = {int(seq) for seq in resp["cancelled_polling"]}

        def _call(self, payload: dict[str, Any]) -> dict[str, Any]:
            resp = self._rpc.call(payload)
            self._sync_meta(resp)
            if not resp.get("ok"):
                err_type = resp.get("error_type")
                msg = str(resp.get("message", "Device RPC failed."))
                if err_type == "KvCacheOomError":
                    raise base_oom_error(msg)
                if err_type == "KeyError":
                    raise KeyError(msg)
                if err_type == "IndexError":
                    raise IndexError(msg)
                if err_type == "ValueError":
                    raise ValueError(msg)
                raise RuntimeError(msg)
            return resp

        def blocks_for(self, tokens: int) -> int:
            return (tokens + self.block_size - 1) // self.block_size

        def blocks(self, owner: Any) -> tuple[Any, ...]:
            _ = owner
            raise PermissionError("Direct block table access is not available on the remote device.")

        def allocated(self, owner: Any) -> int:
            try:
                return self._allocated.get(owner, 0)
            except TypeError:
                return 0

        def match(self, prompt: tuple[int, ...]) -> list[Any]:
            resp = self._call({"op": "match", "prompt": list(prompt)})
            count = int(resp["matched_blocks"])
            return [base_block([], refs=0, ready=True) for _ in range(count)]

        def reserve(self, owner: Any, blocks: int) -> None:
            if isinstance(blocks, int) and not isinstance(blocks, bool):
                try:
                    if blocks <= self._allocated.get(owner, 0):
                        return
                except TypeError:
                    pass
            resp = self._call({"op": "reserve", "owner": _encode_owner(owner), "blocks": blocks})
            self._allocated[owner] = int(resp["allocated"])

        def bind(self, owner: Any, prompt: tuple[int, ...], blocks: int) -> None:
            resp = self._call(
                {
                    "op": "bind",
                    "owner": _encode_owner(owner),
                    "prompt": list(prompt),
                    "blocks": blocks,
                }
            )
            self._allocated[owner] = int(resp["allocated"])

        def promote(self, owner: Any, seq: int) -> None:
            resp = self._call({"op": "promote", "owner": _encode_owner(owner), "seq": seq})
            prior = self._allocated.pop(owner, 0)
            self._allocated[seq] = int(resp.get("allocated", prior))

        def release(self, owner: Any) -> None:
            self._call({"op": "release", "owner": _encode_owner(owner)})
            with contextlib.suppress(TypeError):
                self._allocated.pop(owner, None)

        def leaked_blocks(self) -> int:
            resp = self._call({"op": "leaked_blocks"})
            return int(resp["leaked_blocks"])

        def cached_tokens(self, owner: Any, position: int) -> int:
            resp = self._call({"op": "cached_tokens", "owner": _encode_owner(owner), "position": position})
            return int(resp["position"])

        def state(self, owner: Any, position: int) -> int:
            resp = self._call({"op": "state", "owner": _encode_owner(owner), "position": position})
            return int(resp["state"])

        def append(self, owner: Any, position: int, token: int) -> None:
            self._call(
                {
                    "op": "append",
                    "owner": _encode_owner(owner),
                    "position": position,
                    "token": token,
                }
            )

        def append_tokens(self, owner: Any, start_position: int, tokens: Sequence[int]) -> int:
            token_list = list(tokens)
            if not token_list:
                return 0
            total = 0
            pos = start_position
            for idx in range(0, len(token_list), _MAX_TOKENS_PER_CALL):
                chunk = token_list[idx : idx + _MAX_TOKENS_PER_CALL]
                resp = self._call(
                    {
                        "op": "append_tokens",
                        "owner": _encode_owner(owner),
                        "start_position": pos,
                        "tokens": chunk,
                    }
                )
                total += int(resp["count"])
                pos += len(chunk)
            return total

        def finish_prefill_step(self) -> float:
            resp = self._call({"op": "finish_prefill_step"})
            return float(resp["now"])

        def advance_idle(self, target_ms: float) -> float:
            resp = self._call({"op": "advance_idle", "target_ms": target_ms})
            return float(resp["now"])

        def advance_batch(self) -> float:
            resp = self._call({"op": "advance_batch"})
            return float(resp["now"])

        def is_cancelled(self, seq: int, *, polling: bool = False, cancel_ms: float | None = None) -> bool:
            _ = cancel_ms
            return seq in (self._cancelled_polling if polling else self._cancelled_strict)

        def decode_token(self, seq: int, position: int, prompt_len: int, step_idx: int) -> tuple[int, float]:
            resp = self._call(
                {
                    "op": "decode_token",
                    "seq": seq,
                    "position": position,
                    "prompt_len": prompt_len,
                    "step_idx": step_idx,
                }
            )
            return int(resp["token"]), float(resp["emitted_ms"])

        def copy_out_pages(self, owner: Any, count: int) -> int:
            resp = self._call({"op": "copy_out_pages", "owner": _encode_owner(owner), "count": count})
            return int(resp["handle"])

        def copy_in_pages(self, owner: Any, handle: int, filled_tokens: int) -> int:
            resp = self._call(
                {
                    "op": "copy_in_pages",
                    "owner": _encode_owner(owner),
                    "handle": handle,
                    "filled_tokens": filled_tokens,
                }
            )
            return int(resp["transferred"])

        def discard_copied_pages(self, handle: int) -> None:
            self._call({"op": "discard_copied_pages", "handle": handle})

    return RemoteKvBlockPool


def _load_module_from_path(path: Path, module_name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module {module_name!r} from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _select_scheduler_cls(module: ModuleType, base_scheduler_cls: type[Any]) -> type[Any]:
    """Select an explicitly named or unique locally-defined scheduler class."""
    for name in ("LearnerScheduler", "Scheduler"):
        candidate = getattr(module, name, None)
        if (
            isinstance(candidate, type)
            and candidate.__module__ == module.__name__
            and callable(getattr(candidate, "run", None))
        ):
            return candidate

    subclass_candidates = list(
        dict.fromkeys(
            obj
            for obj in vars(module).values()
            if isinstance(obj, type)
            and issubclass(obj, base_scheduler_cls)
            and obj is not base_scheduler_cls
            and obj.__module__ == module.__name__
            and callable(getattr(obj, "run", None))
        )
    )
    if len(subclass_candidates) == 1:
        return subclass_candidates[0]

    local_candidates = list(
        dict.fromkeys(
            obj
            for obj in vars(module).values()
            if isinstance(obj, type) and obj.__module__ == module.__name__ and callable(getattr(obj, "run", None))
        )
    )
    if len(local_candidates) == 1:
        return local_candidates[0]
    if len(local_candidates) > 1:
        names = ", ".join(sorted(c.__name__ for c in local_candidates))
        raise ValueError(
            f"Ambiguous submission defines multiple scheduler classes ({names}); "
            "name the target class 'LearnerScheduler' or 'Scheduler'."
        )
    raise ValueError("Submission must define 'LearnerScheduler' or 'Scheduler' with a run() method.")


def _reconstruct_requests(request_cls: type[Any], raw_requests: list[dict[str, Any]]) -> tuple[Any, ...]:
    return tuple(
        request_cls(
            seq=int(item["seq"]),
            prompt=tuple(int(tok) for tok in item["prompt"]),
            max_tokens=int(item["max_tokens"]),
            arrival_ms=float(item["arrival_ms"]),
            cancel_ms=None if item["cancel_ms"] is None else float(item["cancel_ms"]),
        )
        for item in raw_requests
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Isolated KV scheduler guest runner.")
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--uds-dir", type=Path, required=True)
    return parser


def _run_scheduler_session(args: argparse.Namespace, rpc: _HostDeviceRpcClient) -> int:
    work_dir_str = str(args.work_dir)
    if work_dir_str not in sys.path:
        sys.path.insert(0, work_dir_str)

    kv_mod = importlib.import_module("kv_cache")
    starter_sched_mod = importlib.import_module("scheduler")
    remote_pool_cls = _build_remote_pool_class(kv_mod)

    start_msg = rpc.receive_start(timeout=15.0)
    if start_msg.get("protocol") != GUEST_PROTOCOL:
        raise ValueError(f"Unsupported host start protocol: {start_msg.get('protocol')!r}")
    capacity = int(start_msg["capacity"])
    block_size = int(start_msg["block_size"])
    raw_requests = start_msg["requests"]
    if not isinstance(raw_requests, list):
        raise ValueError("Start frame missing request list.")

    remote_pool = remote_pool_cls(capacity, block_size, rpc=rpc)
    remote_pool._sync_meta(start_msg)

    candidate_mod = _load_module_from_path(args.work_dir / "submitted_scheduler.py", "candidate_scheduler")
    scheduler_cls = _select_scheduler_cls(candidate_mod, starter_sched_mod.Scheduler)
    impl_name = str(getattr(scheduler_cls, "name", scheduler_cls.__name__))

    request_cls = getattr(candidate_mod, "Request", starter_sched_mod.Request)
    if not isinstance(request_cls, type):
        request_cls = starter_sched_mod.Request
    requests = _reconstruct_requests(request_cls, raw_requests)

    # Host scores strictly from host-owned device and token ledgers, ignoring returned Stream objects.
    scheduler_cls(remote_pool).run(requests)
    rpc.call({"op": "finish", "implementation": impl_name})
    return 0


def main(argv: list[str] | None = None) -> int:
    # Route all guest stdout writes to stderr; control/data travel exclusively over device.sock.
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
        sock.connect(str(args.uds_dir / DEVICE_SOCK_NAME))
    except PermissionError as exc:
        sys.stderr.write(f"DEVICE_UDS_SELINUX_EACCES: cannot connect to device socket: {exc}\n")
        return 126
    except OSError as exc:
        sys.stderr.write(f"DEVICE_UDS_CONNECT_ERROR: cannot connect to device socket: {exc}\n")
        return 126

    rpc = _HostDeviceRpcClient(sock)
    try:
        return _run_scheduler_session(args, rpc)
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
