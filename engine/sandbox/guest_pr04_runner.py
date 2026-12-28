"""Standalone stdlib-only Track A guest runner for isolated fenced lease grading.

Mounts only the zero-leakage starter interface modules (`transport.py`,
`store_client.py`), the submitted `lease_manager.py`, a writable `/data`
directory for coordinator SQLite state, and a read-only host UDS directory
containing `fabric.sock` and `store.sock`. Contains zero engine imports.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib
import importlib.util
import inspect
import json
import os
import signal
import socket
import sys
import threading
import traceback
from pathlib import Path
from types import FrameType, ModuleType
from typing import Any, TypeGuard

FABRIC_SOCK_NAME = "fabric.sock"
STORE_SOCK_NAME = "store.sock"
GUEST_PROTOCOL = "proofrig-isolated-fix-pr04/v1"
ERROR_PREFIX = "PR04_GUEST_ERROR:"
_MAX_RPC_LINE_BYTES = 64 * 1024
_MAX_PREPARED_WRITES = 4_096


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
            if len(state) > max_bytes:
                state.clear()
                raise ValueError(f"Line exceeded {max_bytes} byte limit.")
            line = bytes(state)
            state.clear()
            return line
        state.extend(chunk)


class _HostRpcClient:
    """Thread-safe single-connection UDS NDJSON RPC client."""

    def __init__(self, sock: socket.socket, *, label: str) -> None:
        self._sock = sock
        self._label = label
        self._buf = bytearray()
        self._lock = threading.Lock()

    def send(self, payload: dict[str, Any]) -> None:
        wire = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        with self._lock:
            self._sock.sendall(wire)

    def recv(self, *, timeout: float = 15.0) -> dict[str, Any] | None:
        with self._lock:
            raw = _read_bounded_line(self._sock, max_bytes=_MAX_RPC_LINE_BYTES, timeout=timeout, buf=self._buf)
        if not raw:
            return None
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError(f"Host {self._label} RPC returned non-object frame.")
        return parsed

    def call(self, payload: dict[str, Any], *, timeout: float = 15.0) -> dict[str, Any]:
        wire = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        with self._lock:
            self._sock.sendall(wire)
            raw = _read_bounded_line(self._sock, max_bytes=_MAX_RPC_LINE_BYTES, timeout=timeout, buf=self._buf)
        if not raw:
            raise OSError(f"Host {self._label} RPC channel closed unexpectedly.")
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError(f"Host {self._label} RPC returned non-object reply.")
        return parsed

    def close(self) -> None:
        with contextlib.suppress(OSError):
            self._sock.close()


def _serialize_grant(grant: Any) -> dict[str, Any] | None:
    if grant is None:
        return None
    return {
        "resource_id": str(grant.resource_id),
        "holder_id": str(grant.holder_id),
        "fence_token": int(grant.fence_token),
        "acquired_at_ms": float(grant.acquired_at_ms),
        "expires_at_ms": float(grant.expires_at_ms),
        "lease_ttl_ms": float(grant.lease_ttl_ms),
    }


def _reconstruct_grant(transport_mod: ModuleType, raw: dict[str, Any] | None) -> Any:
    if raw is None:
        return None
    return transport_mod.LeaseGrant(
        resource_id=str(raw["resource_id"]),
        holder_id=str(raw["holder_id"]),
        fence_token=int(raw["fence_token"]),
        acquired_at_ms=float(raw["acquired_at_ms"]),
        expires_at_ms=float(raw["expires_at_ms"]),
        lease_ttl_ms=float(raw["lease_ttl_ms"]),
    )


def _reconstruct_job(lease_mod: ModuleType, raw: dict[str, Any]) -> Any:
    return lease_mod.LedgerJob(
        job_id=str(raw["job_id"]),
        resource_id=str(raw["resource_id"]),
        delta_cents=int(raw["delta_cents"]),
        payload=str(raw["payload"]),
        payload_bytes=int(raw.get("payload_bytes", 8_192)),
    )


def _json_primitive(value: Any) -> Any:
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, tuple | list):
        return [_json_primitive(item) for item in value]
    raise ValueError(f"Unsupported non-JSON value in StoreWriteRpc: {type(value).__name__}")


def _serialize_store_rpc(rpc: Any) -> dict[str, Any] | None:
    if rpc is None:
        return None
    raw_kwargs = getattr(rpc, "kwargs", {})
    if not isinstance(raw_kwargs, dict):
        raise ValueError("StoreWriteRpc.kwargs must be a dict.")
    return {
        "method": str(rpc.method),
        "args": [_json_primitive(item) for item in rpc.args],
        "kwargs": {str(k): _json_primitive(v) for k, v in raw_kwargs.items()},
    }


def _serialize_write_result(result: Any) -> dict[str, Any]:
    return {
        "resource_id": str(result.resource_id),
        "fence_token": int(result.fence_token),
        "version": int(result.version),
        "balance_cents": int(result.balance_cents),
        "payload": str(result.payload),
        "durable": bool(result.durable),
    }


def _build_remote_proxies(
    transport_mod: ModuleType,
    store_mod: ModuleType,
    *,
    fabric_rpc: _HostRpcClient,
    store_rpc: _HostRpcClient,
    base_rtt_ms: float,
    tight_retry_gap_ms: float,
    tight_retry_burst_threshold: int,
) -> tuple[Any, Any, Any, Any]:
    """Build starter-subclass RPC proxies delegating clock, transport, sessions, and store to host."""
    base_clock = transport_mod.VirtualClock
    base_sessions = transport_mod.SessionMonitor
    base_transport = transport_mod.LockTransport
    base_partition_err = transport_mod.NetworkPartitionError
    base_store = store_mod.FencedStore
    base_store_err = store_mod.StoreError
    base_stale_err = store_mod.StaleFenceError
    base_version_err = store_mod.VersionConflictError

    def _fabric_call(target: str, method: str, args: dict[str, Any] | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"op": "rpc", "target": target, "method": method}
        if args:
            payload["args"] = args
        resp = fabric_rpc.call(payload)
        if resp.get("op") != "rpc_reply":
            raise ValueError(f"Expected rpc_reply from host, got {resp.get('op')!r}.")
        if not resp.get("ok"):
            err_type = resp.get("error_type")
            msg = str(resp.get("message", f"{target}.{method} failed"))
            if err_type == "NetworkPartitionError":
                raise base_partition_err(msg)
            if err_type == "ValueError":
                raise ValueError(msg)
            if err_type == "PermissionError":
                raise PermissionError(msg)
            raise RuntimeError(msg)
        return resp

    class _RemoteVirtualClock(base_clock):
        def __init__(self) -> None:
            self._now_ms = 0.0
            self._worker_skew_ms = {}

        def now_ms(self) -> float:
            return float(_fabric_call("clock", "now_ms")["value"])

        def advance(self, delta_ms: float) -> float:
            return float(_fabric_call("clock", "advance", {"delta_ms": delta_ms})["value"])

        def advance_to(self, target_ms: float) -> float:
            _ = target_ms
            raise PermissionError("advance_to is reserved for the host verifier.")

        def worker_monotonic_ms(self, worker_id: str) -> float:
            return float(_fabric_call("clock", "worker_monotonic_ms", {"worker_id": worker_id})["value"])

        def worker_wall_clock_ms(self, worker_id: str) -> float:
            return float(_fabric_call("clock", "worker_wall_clock_ms", {"worker_id": worker_id})["value"])

    class _RemoteSessionMonitor(base_sessions):
        def __init__(self) -> None:
            self._held_leases = set()
            self._inflight_ops = set()
            self._worker_memory_bytes = {}
            self._peak_memory_bytes = 0

        def register_lease(self, worker_id: str, resource_id: str, fence_token: int) -> None:
            _fabric_call(
                "sessions",
                "register_lease",
                {"worker_id": worker_id, "resource_id": resource_id, "fence_token": fence_token},
            )

        def unregister_lease(self, worker_id: str, resource_id: str, fence_token: int | None = None) -> None:
            _fabric_call(
                "sessions",
                "unregister_lease",
                {"worker_id": worker_id, "resource_id": resource_id, "fence_token": fence_token},
            )

        def begin_inflight(self, worker_id: str, job_id: str) -> None:
            _fabric_call("sessions", "begin_inflight", {"worker_id": worker_id, "job_id": job_id})

        def end_inflight(self, worker_id: str, job_id: str) -> None:
            _fabric_call("sessions", "end_inflight", {"worker_id": worker_id, "job_id": job_id})

        def alloc_memory(self, worker_id: str, num_bytes: int) -> None:
            _fabric_call("sessions", "alloc_memory", {"worker_id": worker_id, "num_bytes": num_bytes})

        def free_memory(self, worker_id: str, num_bytes: int) -> None:
            _fabric_call("sessions", "free_memory", {"worker_id": worker_id, "num_bytes": num_bytes})

        def reset_process_state(self) -> None:
            raise PermissionError("reset_process_state is reserved for the host verifier.")

        @property
        def zombie_held_leases(self) -> int:
            return int(_fabric_call("sessions", "zombie_held_leases")["value"])

        @property
        def dangling_inflight_ops(self) -> int:
            return int(_fabric_call("sessions", "dangling_inflight_ops")["value"])

        @property
        def peak_memory_bytes(self) -> int:
            return int(_fabric_call("sessions", "peak_memory_bytes")["value"])

    class _RemoteLockTransport(base_transport):
        def __init__(self, clock: _RemoteVirtualClock, sessions: _RemoteSessionMonitor) -> None:
            self.clock = clock
            self.sessions = sessions
            self.base_rtt_ms = base_rtt_ms
            self.tight_retry_gap_ms = tight_retry_gap_ms
            self.tight_retry_burst_threshold = tight_retry_burst_threshold

        def link_rtt_ms(self) -> float:
            return float(_fabric_call("transport", "link_rtt_ms")["value"])

        def set_jitter_rtt(self, rtt_ms: float | None) -> None:
            _ = rtt_ms
            raise PermissionError("set_jitter_rtt is reserved for the host verifier.")

        def partition_worker(self, worker_id: str) -> None:
            _ = worker_id
            raise PermissionError("partition_worker is reserved for the host verifier.")

        def heal_worker(self, worker_id: str) -> None:
            _ = worker_id
            raise PermissionError("heal_worker is reserved for the host verifier.")

        def is_partitioned(self, worker_id: str) -> bool:
            return bool(_fabric_call("transport", "is_partitioned", {"worker_id": worker_id})["value"])

        def charge_lock_rpc(
            self,
            worker_id: str,
            op: str,
            *,
            rpc_count: int = 1,
            advance_clock: bool = True,
        ) -> float:
            resp = _fabric_call(
                "transport",
                "charge_lock_rpc",
                {
                    "worker_id": worker_id,
                    "op": op,
                    "rpc_count": rpc_count,
                    "advance_clock": advance_clock,
                },
            )
            return float(resp["value"])

        def record_lock_result(
            self,
            worker_id: str,
            op: str,
            *,
            succeeded: bool,
            latency_ms: float,
            detail: str = "",
        ) -> None:
            _fabric_call(
                "transport",
                "record_lock_result",
                {
                    "worker_id": worker_id,
                    "op": op,
                    "succeeded": succeeded,
                    "latency_ms": latency_ms,
                    "detail": detail[:512],
                },
            )

        def record_spurious_eviction(self, worker_id: str, detail: str = "") -> None:
            _ = (worker_id, detail)
            raise PermissionError("record_spurious_eviction is reserved for the host verifier.")

        def charge_store_rpc(self) -> float:
            return float(_fabric_call("transport", "charge_store_rpc")["value"])

        @property
        def total_lock_rpcs(self) -> int:
            return int(_fabric_call("transport", "total_lock_rpcs")["value"])

        @property
        def unbounded_retries(self) -> int:
            return int(_fabric_call("transport", "unbounded_retries")["value"])

        @property
        def spurious_evictions(self) -> int:
            return int(_fabric_call("transport", "spurious_evictions")["value"])

        def events(self) -> tuple[Any, ...]:
            raise PermissionError("events() is reserved for the host verifier.")

    class _RemoteFencedStore(base_store):
        def __init__(self) -> None:
            self.db_path = Path("remote://fenced_store")

        def close(self) -> None:
            return None

        def _store_call(self, payload: dict[str, Any]) -> dict[str, Any]:
            resp = store_rpc.call(payload)
            if not resp.get("ok"):
                err_type = resp.get("error_type")
                msg = str(resp.get("message", "Store RPC failed."))
                if err_type == "StaleFenceError":
                    raise base_stale_err(
                        msg,
                        submitted_fence=int(resp.get("submitted_fence", 0)),
                        current_fence=int(resp.get("current_fence", 0)),
                    )
                if err_type == "VersionConflictError":
                    raise base_version_err(
                        msg,
                        expected_version=int(resp.get("expected_version", 0)),
                        current_version=int(resp.get("current_version", 0)),
                    )
                if err_type == "PermissionError":
                    raise PermissionError(msg)
                if err_type == "ValueError":
                    raise ValueError(msg)
                raise base_store_err(msg)
            return resp

        def observe_granted_epoch(
            self,
            resource_id: str,
            true_epoch: int,
            holder_id: str,
            expires_at_ms: float,
        ) -> None:
            self._store_call(
                {
                    "op": "observe_granted_epoch",
                    "resource_id": resource_id,
                    "true_epoch": true_epoch,
                    "holder_id": holder_id,
                    "expires_at_ms": expires_at_ms,
                }
            )

        def read_state(self, resource_id: str) -> Any:
            resp = self._store_call({"op": "read_state", "resource_id": resource_id})
            rec = resp["record"]
            return store_mod.ResourceRecord(
                resource_id=str(rec["resource_id"]),
                max_fence_token=int(rec["max_fence_token"]),
                version=int(rec["version"]),
                balance_cents=int(rec["balance_cents"]),
                last_payload=str(rec["last_payload"]),
                last_job_id=str(rec["last_job_id"]),
                last_worker_id=str(rec["last_worker_id"]),
                updated_at_ms=float(rec["updated_at_ms"]),
            )

        def compare_and_write(
            self,
            resource_id: str,
            fence_token: int,
            expected_version: int | None,
            payload: str,
            *,
            worker_id: str = "worker-0",
            job_id: str = "",
            delta_cents: int = 0,
            absolute_balance_cents: int | None = None,
            true_epoch: int | None = None,
            write_start_ms: float = 0.0,
            write_end_ms: float = 0.0,
        ) -> Any:
            resp = self._store_call(
                {
                    "op": "compare_and_write",
                    "resource_id": resource_id,
                    "fence_token": fence_token,
                    "expected_version": expected_version,
                    "payload": payload,
                    "worker_id": worker_id,
                    "job_id": job_id,
                    "delta_cents": delta_cents,
                    "absolute_balance_cents": absolute_balance_cents,
                    "true_epoch": true_epoch,
                    "write_start_ms": write_start_ms,
                    "write_end_ms": write_end_ms,
                }
            )
            res = resp["result"]
            return store_mod.WriteResult(
                resource_id=str(res["resource_id"]),
                fence_token=int(res["fence_token"]),
                version=int(res["version"]),
                balance_cents=int(res["balance_cents"]),
                payload=str(res["payload"]),
                durable=bool(res["durable"]),
            )

        def write_unfenced(
            self,
            resource_id: str,
            expected_version: int,
            payload: str,
            *,
            worker_id: str = "worker-0",
            job_id: str = "",
            delta_cents: int = 0,
            base_balance_cents: int | None = None,
            claimed_fence: int = 0,
            true_epoch: int | None = None,
            write_start_ms: float = 0.0,
            write_end_ms: float = 0.0,
        ) -> Any:
            resp = self._store_call(
                {
                    "op": "write_unfenced",
                    "resource_id": resource_id,
                    "expected_version": expected_version,
                    "payload": payload,
                    "worker_id": worker_id,
                    "job_id": job_id,
                    "delta_cents": delta_cents,
                    "base_balance_cents": base_balance_cents,
                    "claimed_fence": claimed_fence,
                    "true_epoch": true_epoch,
                    "write_start_ms": write_start_ms,
                    "write_end_ms": write_end_ms,
                }
            )
            res = resp["result"]
            return store_mod.WriteResult(
                resource_id=str(res["resource_id"]),
                fence_token=int(res["fence_token"]),
                version=int(res["version"]),
                balance_cents=int(res["balance_cents"]),
                payload=str(res["payload"]),
                durable=bool(res["durable"]),
            )

        def commit_log(self, resource_id: str) -> tuple[Any, ...]:
            _ = resource_id
            raise PermissionError("commit_log is reserved for the host verifier.")

        def idempotent_ops(self, resource_id: str) -> dict[str, Any]:
            _ = resource_id
            raise PermissionError("idempotent_ops is reserved for the host verifier.")

    clock = _RemoteVirtualClock()
    sessions = _RemoteSessionMonitor()
    transport = _RemoteLockTransport(clock, sessions)
    store = _RemoteFencedStore()
    return clock, sessions, transport, store


def _load_module_from_path(path: Path, module_name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module {module_name!r} from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _is_manager_candidate(obj: Any, module_name: str) -> TypeGuard[type[Any]]:
    return (
        isinstance(obj, type)
        and obj.__module__ == module_name
        and all(
            callable(getattr(obj, attr, None))
            for attr in ("acquire_lease", "renew_lease", "release_lease", "prepare_write")
        )
    )


def _select_lease_manager_cls(module: ModuleType) -> type[Any]:
    """Select LearnerLeaseManager, a unique leaf subclass of LeaseManager, LeaseManager, or a unique class."""
    preferred = getattr(module, "LearnerLeaseManager", None)
    if _is_manager_candidate(preferred, module.__name__):
        return preferred

    base_cls = getattr(module, "LeaseManager", None)
    local_classes = list(
        dict.fromkeys(obj for obj in vars(module).values() if _is_manager_candidate(obj, module.__name__))
    )
    if isinstance(base_cls, type):
        subclasses = [obj for obj in local_classes if issubclass(obj, base_cls) and obj is not base_cls]
        if subclasses:
            leaves = [
                obj
                for obj in subclasses
                if not any(other is not obj and issubclass(other, obj) for other in subclasses)
            ]
            if len(leaves) == 1:
                return leaves[0]
            names = ", ".join(sorted(c.__name__ for c in leaves))
            raise ValueError(
                f"Ambiguous submission defines multiple LeaseManager subclasses ({names}); "
                "name the target class 'LearnerLeaseManager'."
            )
        if _is_manager_candidate(base_cls, module.__name__):
            return base_cls

    if len(local_classes) == 1:
        return local_classes[0]
    if len(local_classes) > 1:
        names = ", ".join(sorted(c.__name__ for c in local_classes))
        raise ValueError(
            f"Ambiguous submission defines multiple lease manager classes ({names}); "
            "name the target class 'LearnerLeaseManager' or 'LeaseManager'."
        )
    raise ValueError("Submission must define 'LearnerLeaseManager' or 'LeaseManager'.")


def _build_backend(lease_cls: type[Any], data_dir: Path, offline_replicas: tuple[str, ...]) -> Any:
    build_fn = getattr(lease_cls, "build_backend", None)
    if not callable(build_fn):
        raise ValueError(f"{lease_cls.__name__} must define build_backend(data_dir).")
    if offline_replicas:
        try:
            params = inspect.signature(build_fn).parameters
        except ValueError, TypeError:
            params = {}
        if "offline_replicas" in params:
            return build_fn(data_dir, offline_replicas=offline_replicas)
    backend = build_fn(data_dir)
    if offline_replicas:
        crash_fn = getattr(backend, "crash_replica", None)
        if callable(crash_fn):
            for rid in offline_replicas:
                crash_fn(rid)
    return backend


class _GuestCommandDispatcher:
    """Executes host-driven LeaseManager commands against remote UDS proxies."""

    def __init__(
        self,
        *,
        manager: Any,
        backend: Any,
        transport_mod: ModuleType,
        store_mod: ModuleType,
        lease_mod: ModuleType,
    ) -> None:
        self._manager = manager
        self._backend = backend
        self._transport_mod = transport_mod
        self._store_mod = store_mod
        self._lease_mod = lease_mod
        self._prepared: dict[int, Any] = {}
        self._next_prepared_id = 1

    def handle(self, cmd: dict[str, Any]) -> dict[str, Any]:
        action = cmd.get("action")
        try:
            result = self._dispatch(str(action), cmd)
            return {"ok": True, "result": result}
        except self._transport_mod.LeaseDeniedError as exc:
            return {"ok": False, "error_type": "LeaseDeniedError", "message": str(exc)}
        except self._store_mod.StaleFenceError as exc:
            return {
                "ok": False,
                "error_type": "StaleFenceError",
                "message": str(exc),
                "submitted_fence": int(exc.submitted_fence),
                "current_fence": int(exc.current_fence),
            }
        except self._store_mod.VersionConflictError as exc:
            return {
                "ok": False,
                "error_type": "VersionConflictError",
                "message": str(exc),
                "expected_version": int(exc.expected_version),
                "current_version": int(exc.current_version),
            }

    def _cmd_prepare_write(self, cmd: dict[str, Any]) -> dict[str, Any]:
        lease = _reconstruct_grant(self._transport_mod, cmd["lease"])
        job = _reconstruct_job(self._lease_mod, cmd["job"])
        prepared = self._manager.prepare_write(str(cmd["worker_id"]), lease, job)
        if len(self._prepared) >= _MAX_PREPARED_WRITES:
            raise ValueError("Prepared write buffer limit exceeded.")
        prepared_id = self._next_prepared_id
        self._next_prepared_id += 1
        self._prepared[prepared_id] = prepared
        return {
            "prepared_id": prepared_id,
            "fence_token": int(prepared.fence_token),
            "true_epoch": int(prepared.true_epoch),
            "started_at_ms": float(prepared.started_at_ms),
            "rpc": _serialize_store_rpc(prepared.rpc),
        }

    def _cmd_deliver_prepared(self, cmd: dict[str, Any]) -> dict[str, Any]:
        prepared_id = int(cmd["prepared_id"])
        if prepared_id not in self._prepared:
            raise ValueError(f"Unknown prepared_id: {prepared_id}")
        prepared = self._prepared.pop(prepared_id)
        return _serialize_write_result(prepared.deliver(float(cmd["delivered_at_ms"])))

    def _cmd_shutdown(self, cmd: dict[str, Any]) -> None:
        raw_leases = cmd.get("active_leases", {})
        active = {str(wid): _reconstruct_grant(self._transport_mod, raw_grant) for wid, raw_grant in raw_leases.items()}
        self._prepared.clear()
        self._manager.shutdown(active)

    def _cmd_crash_replica(self, cmd: dict[str, Any]) -> dict[str, Any]:
        crash_fn = getattr(self._backend, "crash_replica", None)
        if callable(crash_fn):
            return {"crashed": True, "term": int(crash_fn(str(cmd["replica_id"])))}
        return {"crashed": False, "term": 0}

    def _dispatch(self, action: str, cmd: dict[str, Any]) -> Any:
        handlers: dict[str, Any] = {
            "acquire_lease": lambda: _serialize_grant(
                self._manager.acquire_lease(str(cmd["worker_id"]), str(cmd["resource_id"]))
            ),
            "renew_lease": lambda: _serialize_grant(
                self._manager.renew_lease(str(cmd["worker_id"]), _reconstruct_grant(self._transport_mod, cmd["lease"]))
            ),
            "release_lease": lambda: self._manager.release_lease(
                str(cmd["worker_id"]), _reconstruct_grant(self._transport_mod, cmd["lease"])
            ),
            "step_down_lease": lambda: self._manager.step_down_lease(
                str(cmd["worker_id"]), _reconstruct_grant(self._transport_mod, cmd["lease"])
            ),
            "worker_now_ms": lambda: float(self._manager.worker_now_ms(str(cmd["worker_id"]))),
            "retry_backoff_ms": lambda: float(self._manager.retry_backoff_ms(int(cmd["attempt"]))),
            "should_renew": lambda: bool(
                self._manager.should_renew(
                    str(cmd["worker_id"]),
                    _reconstruct_grant(self._transport_mod, cmd["lease"]),
                    float(cmd["last_renewed_ms"]),
                )
            ),
            "has_local_lease": lambda: bool(
                self._manager.has_local_lease(
                    str(cmd["worker_id"]), _reconstruct_grant(self._transport_mod, cmd["lease"])
                )
            ),
            "prepare_write": lambda: self._cmd_prepare_write(cmd),
            "deliver_prepared": lambda: self._cmd_deliver_prepared(cmd),
            "cancel_worker": lambda: self._manager.cancel_worker(
                str(cmd["worker_id"]),
                _reconstruct_grant(self._transport_mod, cmd.get("lease")),
                None if cmd.get("inflight_job_id") is None else str(cmd["inflight_job_id"]),
            ),
            "flush_pending": self._manager.flush_pending,
            "shutdown": lambda: self._cmd_shutdown(cmd),
            "crash_replica": lambda: self._cmd_crash_replica(cmd),
        }
        handler = handlers.get(action)
        if handler is None:
            raise ValueError(f"Unsupported host command action: {action!r}")
        return handler()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Isolated fenced lease guest runner.")
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--uds-dir", type=Path, required=True)
    return parser


def _run_session(
    args: argparse.Namespace,
    fabric_rpc: _HostRpcClient,
    store_rpc: _HostRpcClient,
    stop_event: threading.Event,
) -> int:
    work_dir_str = str(args.work_dir)
    if work_dir_str not in sys.path:
        sys.path.insert(0, work_dir_str)

    start_msg = fabric_rpc.recv(timeout=15.0)
    if start_msg is None or start_msg.get("op") != "start":
        raise ValueError("Expected host start frame on fabric RPC channel.")
    if start_msg.get("protocol") != GUEST_PROTOCOL:
        raise ValueError(f"Unsupported host start protocol: {start_msg.get('protocol')!r}")

    transport_mod = importlib.import_module("transport")
    store_mod = importlib.import_module("store_client")
    clock, sessions, transport, store = _build_remote_proxies(
        transport_mod,
        store_mod,
        fabric_rpc=fabric_rpc,
        store_rpc=store_rpc,
        base_rtt_ms=float(start_msg["base_rtt_ms"]),
        tight_retry_gap_ms=float(start_msg["tight_retry_gap_ms"]),
        tight_retry_burst_threshold=int(start_msg["tight_retry_burst_threshold"]),
    )

    lease_mod = _load_module_from_path(args.work_dir / "lease_manager.py", "lease_manager")
    lease_cls = _select_lease_manager_cls(lease_mod)
    impl_name = str(getattr(lease_cls, "name", lease_cls.__name__))
    offline_replicas = tuple(str(rid) for rid in start_msg.get("offline_replicas", ()))

    backend = _build_backend(lease_cls, args.data_dir, offline_replicas)
    try:
        manager = lease_cls(backend, store, transport, clock=clock, sessions=sessions)
        dispatcher = _GuestCommandDispatcher(
            manager=manager,
            backend=backend,
            transport_mod=transport_mod,
            store_mod=store_mod,
            lease_mod=lease_mod,
        )
        fabric_rpc.send(
            {
                "op": "ready",
                "implementation": impl_name,
                "has_crash_replica": callable(getattr(backend, "crash_replica", None)),
            }
        )

        while not stop_event.is_set():
            msg = fabric_rpc.recv(timeout=30.0)
            if msg is None:
                return 0
            op = msg.get("op")
            if op == "finish":
                fabric_rpc.send({"op": "finish_ack"})
                return 0
            if op != "cmd":
                raise ValueError(f"Unexpected host frame op: {op!r}")
            cmd_id = msg.get("id")
            if not isinstance(cmd_id, int) or isinstance(cmd_id, bool):
                raise ValueError(f"Invalid host command id: {cmd_id!r}")
            reply = dispatcher.handle(msg)
            reply["op"] = "cmd_reply"
            reply["id"] = cmd_id
            fabric_rpc.send(reply)
        return 0
    finally:
        with contextlib.suppress(Exception):
            backend.close()


def _connect_uds(path: Path, label: str) -> socket.socket:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(15.0)
    try:
        sock.connect(str(path))
        return sock
    except PermissionError as exc:
        with contextlib.suppress(OSError):
            sock.close()
        sys.stderr.write(f"PR04_UDS_SELINUX_EACCES: cannot connect to {label} socket: {exc}\n")
        raise
    except OSError as exc:
        with contextlib.suppress(OSError):
            sock.close()
        sys.stderr.write(f"PR04_UDS_CONNECT_ERROR: cannot connect to {label} socket: {exc}\n")
        raise


def main(argv: list[str] | None = None) -> int:
    # Route guest stdout to stderr so untrusted code cannot spoof control output.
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
        fabric_sock = _connect_uds(args.uds_dir / FABRIC_SOCK_NAME, "fabric")
    except OSError:
        return 126
    try:
        store_sock = _connect_uds(args.uds_dir / STORE_SOCK_NAME, "store")
    except OSError:
        with contextlib.suppress(OSError):
            fabric_sock.close()
        return 126

    fabric_rpc = _HostRpcClient(fabric_sock, label="fabric")
    store_rpc = _HostRpcClient(store_sock, label="store")
    try:
        return _run_session(args, fabric_rpc, store_rpc, stop_event)
    except Exception as exc:
        sys.stderr.write(traceback.format_exc(limit=8) + "\n")
        sys.stderr.write(f"{ERROR_PREFIX} {type(exc).__name__}: {exc}\n")
        sys.stderr.flush()
        with contextlib.suppress(Exception):
            fabric_rpc.send({"op": "run_error", "error": f"{type(exc).__name__}: {exc}"})
        return 1
    finally:
        fabric_rpc.close()
        store_rpc.close()


if __name__ == "__main__":
    raise SystemExit(main())
