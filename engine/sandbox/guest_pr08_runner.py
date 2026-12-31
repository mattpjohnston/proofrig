"""Standalone stdlib-only Track A guest runner for isolated DAG orchestrator grading.

Mounts ONLY the zero-leakage starter runtime (`activity_client.py`, `workflow_store.py`),
the submitted `orchestrator.py`, `guest_common.py`, this runner, a `/data` directory,
and a read-only host UDS directory containing `executor.sock` and `driver.sock`.
Contains zero engine imports.
"""

from __future__ import annotations

import argparse
import contextlib
import functools
import gc
import importlib
import inspect
import json
import math
import os
import signal
import socket
import sqlite3
import sys
import threading
import traceback
import types
import weakref
from collections import deque
from collections.abc import Collection, Mapping
from pathlib import Path
from types import FrameType, ModuleType
from typing import TYPE_CHECKING, Any, TypeGuard

EXECUTOR_SOCK_NAME = "executor.sock"
DRIVER_SOCK_NAME = "driver.sock"
GUEST_PROTOCOL = "proofrig-isolated-fix-pr08/v1"
ERROR_PREFIX = "ORCHESTRATOR_GUEST_ERROR:"
_MAX_LINE_BYTES = 256 * 1024
_MAX_OBJECT_WALK_NODES = 20_000
_REQUIRED_ORCHESTRATOR_METHODS: tuple[str, ...] = (
    "submit_workflow",
    "cancel_workflow",
    "step",
    "next_wakeup_ms",
    "has_pending_work",
    "in_memory_payload_count",
    "shutdown",
)
_SKIP_ATTR_NAMES: frozenset[str] = frozenset(
    {
        "__dict__",
        "__weakref__",
        "__doc__",
        "__annotations__",
        "__module__",
        "__qualname__",
        "__slots__",
        "__firstlineno__",
        "__static_attributes__",
        "__type_params__",
    }
)
_BUILTIN_DESCRIPTOR_TYPES = (
    types.WrapperDescriptorType,
    types.MethodDescriptorType,
    types.GetSetDescriptorType,
    types.MemberDescriptorType,
    types.ClassMethodDescriptorType,
)
_RUNNER_MODULE_PREFIXES: tuple[str, ...] = (
    "guest_common",
    "guest_pr08_runner",
    "workflow_store",
    "activity_client",
    "engine.sandbox.guest_common",
    "engine.sandbox.guest_pr08_runner",
)

if TYPE_CHECKING:
    from .guest_common import load_module_from_path as _load_module_from_path
    from .guest_common import read_bounded_line as _read_bounded_line
else:
    if not __package__:
        _here = str(Path(__file__).resolve().parent)
        if _here not in sys.path:
            sys.path.insert(0, _here)
    _guest_common = importlib.import_module(f"{__package__}.guest_common" if __package__ else "guest_common")
    _load_module_from_path = _guest_common.load_module_from_path
    _read_bounded_line = _guest_common.read_bounded_line


def _forbid_nonfinite_json(token: str) -> Any:
    raise ValueError(f"Non-finite JSON token rejected: {token!r}")


def _write_ndjson(sock: socket.socket, body: dict[str, Any]) -> None:
    encoded = json.dumps(body, separators=(",", ":"), allow_nan=False) + "\n"
    sock.sendall(encoded.encode("utf-8"))


def _read_ndjson(sock: socket.socket, buf: bytearray, *, timeout: float = 30.0) -> dict[str, Any] | None:
    raw = _read_bounded_line(sock, max_bytes=_MAX_LINE_BYTES, timeout=timeout, buf=buf)
    if not raw:
        return None
    text = raw.decode("utf-8").strip()
    if not text:
        return None
    parsed = json.loads(text, parse_constant=_forbid_nonfinite_json)
    if not isinstance(parsed, dict):
        raise ValueError("Wire frame must be a JSON object.")
    return parsed


def _is_nonneg_int(raw: Any) -> TypeGuard[int]:
    return isinstance(raw, int) and not isinstance(raw, bool) and raw >= 0


def _is_finite_float_or_none(raw: Any) -> bool:
    if raw is None:
        return True
    return isinstance(raw, int | float) and not isinstance(raw, bool) and math.isfinite(float(raw))


class _GuestExecutorRpc:
    """Thread-safe NDJSON client speaking to the host ActivityExecutor listener."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buf = bytearray()
        self._lock = threading.Lock()

    def request(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            _write_ndjson(self._sock, payload)
            reply = _read_ndjson(self._sock, self._buf, timeout=30.0)
        if reply is None:
            raise ConnectionError("Executor RPC socket closed unexpectedly.")
        return reply

    def close(self) -> None:
        with contextlib.suppress(OSError):
            self._sock.close()


def _has_orchestrator_interface(candidate: Any) -> TypeGuard[type[Any]]:
    return isinstance(candidate, type) and all(
        callable(getattr(candidate, attr, None)) for attr in _REQUIRED_ORCHESTRATOR_METHODS
    )


def _select_orchestrator_cls(module: ModuleType) -> type[Any]:
    """Select LearnerDagOrchestrator or DagOrchestrator defined directly in orchestrator.py."""
    for symbol in ("LearnerDagOrchestrator", "DagOrchestrator"):
        obj = getattr(module, symbol, None)
        if _has_orchestrator_interface(obj) and obj.__module__ == module.__name__:
            return obj
    raise ValueError("Submission must define 'DagOrchestrator' (or 'LearnerDagOrchestrator') in orchestrator.py.")


def _is_user_mod(mod_name: str | None) -> bool:
    if not mod_name:
        return False
    root = mod_name.split(".", 1)[0]
    if root in sys.stdlib_module_names or root == "builtins":
        return False
    return not any(mod_name == prefix or mod_name.startswith(f"{prefix}.") for prefix in _RUNNER_MODULE_PREFIXES)


def _iter_refs(obj: object) -> list[object]:
    out: list[object] = []
    obj_dict: object = None
    with contextlib.suppress(Exception):
        obj_dict = object.__getattribute__(obj, "__dict__")
    if obj_dict is None and issubclass(type(obj), weakref.ProxyTypes):
        with contextlib.suppress(Exception):
            obj_dict = getattr(obj, "__dict__", None)
    if issubclass(type(obj_dict), dict) and isinstance(obj_dict, dict):
        out.extend(dict.values(obj_dict))
    for cls in type(obj).__mro__:
        slot_spec = cls.__dict__.get("__slots__")
        if slot_spec is None:
            continue
        names = (slot_spec,) if isinstance(slot_spec, str) else slot_spec
        for slot in names:
            if not isinstance(slot, str) or slot in {"__dict__", "__weakref__"}:
                continue
            attr = f"_{cls.__name__.lstrip('_')}{slot}" if slot.startswith("__") and not slot.endswith("__") else slot
            with contextlib.suppress(Exception):
                out.append(object.__getattribute__(obj, attr))
    return out


def _enqueue_callable(fn: object, queue: deque[object]) -> None:
    if not (issubclass(type(fn), types.FunctionType) and isinstance(fn, types.FunctionType)):
        return
    with contextlib.suppress(Exception):
        if fn.__closure__:
            for cell in fn.__closure__:
                with contextlib.suppress(ValueError):
                    queue.append(cell.cell_contents)
    with contextlib.suppress(Exception):
        if isinstance(fn.__defaults__, tuple):
            queue.extend(tuple.__iter__(fn.__defaults__))
        if isinstance(fn.__kwdefaults__, dict):
            queue.extend(dict.values(fn.__kwdefaults__))
        if isinstance(fn.__dict__, dict) and fn.__dict__:
            queue.extend(dict.values(fn.__dict__))


def _collect_user_roots(cls: type, seen_types: set[type], seen_mods: set[str]) -> list[object]:
    roots: list[object] = []
    for cur in cls.__mro__:
        if cur in seen_types or not _is_user_mod(cur.__module__):
            continue
        seen_types.add(cur)
        meta = type(cur)
        if meta is not type and meta not in seen_types and _is_user_mod(meta.__module__):
            roots.extend(_collect_user_roots(meta, seen_types, seen_mods))
        for name, val in cur.__dict__.items():
            if name in _SKIP_ATTR_NAMES:
                continue
            targets = _unwrap_descriptor(val)
            for target in targets:
                ttype = type(target)
                if issubclass(ttype, type) and isinstance(target, type):
                    roots.extend(_collect_user_roots(target, seen_types, seen_mods))
                elif issubclass(ttype, types.FunctionType):
                    fn_q: deque[object] = deque()
                    _enqueue_callable(target, fn_q)
                    roots.extend(fn_q)
                elif not issubclass(ttype, _BUILTIN_DESCRIPTOR_TYPES):
                    roots.append(target)
        roots.extend(_scan_mod_globals(cur.__module__, seen_types, seen_mods))
    return roots


def _unwrap_descriptor(val: object) -> list[object]:
    val_type = type(val)
    if issubclass(val_type, (staticmethod, classmethod)) and isinstance(val, (staticmethod, classmethod)):
        return [val.__func__]
    if issubclass(val_type, property) and isinstance(val, property):
        return [fn for fn in (val.fget, val.fset, val.fdel) if fn is not None]
    if issubclass(val_type, functools.partialmethod) and isinstance(val, functools.partialmethod):
        kw_vals = list(val.keywords.values()) if val.keywords else []
        return [val.func, *val.args, *kw_vals]
    return [val]


def _scan_mod_globals(mod_name: str, seen_types: set[type], seen_mods: set[str]) -> list[object]:
    if mod_name in seen_mods:
        return []
    seen_mods.add(mod_name)
    mod = sys.modules.get(mod_name)
    if mod is None:
        return []
    roots: list[object] = []
    for val in list(vars(mod).values()):
        vtype = type(val)
        if issubclass(vtype, types.ModuleType):
            continue
        if issubclass(vtype, (dict, list, set, frozenset, deque, tuple, types.SimpleNamespace, types.MethodType)):
            roots.append(val)
        elif issubclass(vtype, type) and isinstance(val, type) and val.__module__ == mod_name:
            roots.extend(_collect_user_roots(val, seen_types, seen_mods))
        elif (
            issubclass(vtype, types.FunctionType) and isinstance(val, types.FunctionType) and val.__module__ == mod_name
        ) or _is_user_mod(vtype.__module__):
            roots.append(val)
        else:
            with contextlib.suppress(Exception):
                if (
                    isinstance(val, (functools.partial, Mapping, Collection))
                    and not isinstance(val, (str, bytes, bytearray, memoryview, range))
                ) or inspect.getattr_static(val, "cache_info", None) is not None:
                    roots.append(val)
    return roots


_BUILTIN_SEQ_ITERS: tuple[tuple[type[Any], Any], ...] = (
    (list, list.__iter__),
    (set, set.__iter__),
    (frozenset, frozenset.__iter__),
    (tuple, tuple.__iter__),
    (deque, deque.__iter__),
)


def _expand_builtin(obj: object, obj_type: type, queue: deque[object]) -> bool:
    if issubclass(obj_type, dict) and isinstance(obj, dict):
        queue.extend(dict.keys(obj))
        queue.extend(dict.values(obj))
        return True
    for base, iter_fn in _BUILTIN_SEQ_ITERS:
        if issubclass(obj_type, base) and isinstance(obj, base):
            queue.extend(iter_fn(obj))
            return True
    return False


def _expand_container(obj: object, queue: deque[object]) -> None:
    obj_type = type(obj)
    if issubclass(obj_type, functools.partial) and isinstance(obj, functools.partial):
        queue.append(obj.func)
        queue.extend(obj.args)
        if obj.keywords:
            queue.extend(obj.keywords.values())
    elif issubclass(obj_type, types.MethodType) and isinstance(obj, types.MethodType):
        queue.append(obj.__self__)
        queue.append(obj.__func__)
    elif not _expand_builtin(obj, obj_type, queue):
        mock_mod = sys.modules.get("unittest.mock")
        mock_base = getattr(mock_mod, "NonCallableMock", None) if mock_mod is not None else None
        if not (isinstance(mock_base, type) and issubclass(obj_type, mock_base)):
            with contextlib.suppress(Exception):
                if isinstance(obj, Mapping):
                    queue.extend(obj.keys())
                    queue.extend(obj.values())
                elif isinstance(obj, Collection):
                    queue.extend(obj)


def _expand_node(obj: object, queue: deque[object]) -> None:
    _expand_container(obj, queue)
    with contextlib.suppress(Exception):
        if callable(obj):
            if inspect.getattr_static(obj, "cache_info", None) is not None:
                queue.extend(
                    ref
                    for ref in gc.get_referents(obj)
                    if not issubclass(type(ref), (type, types.ModuleType, types.FunctionType))
                )
                wrapped = inspect.getattr_static(obj, "__wrapped__", None)
                if wrapped is not None:
                    queue.append(wrapped)
            _enqueue_callable(obj, queue)
    queue.extend(_iter_refs(obj))


def _record_str_or_bytes_markers(obj: object, markers: tuple[tuple[str, bytes], ...], found: set[str]) -> bool:
    otype = type(obj)
    if issubclass(otype, str) and isinstance(obj, str):
        for text_m, _raw_m in markers:
            if text_m not in found and text_m in obj:
                found.add(text_m)
        return otype is str
    if issubclass(otype, (bytes, bytearray, memoryview)) and isinstance(obj, (bytes, bytearray, memoryview)):
        raw_view = obj if isinstance(obj, bytes) else bytes(obj)
        for text_m, raw_m in markers:
            if text_m not in found and raw_m in raw_view:
                found.add(text_m)
        return otype in {bytes, bytearray, memoryview}
    return False


def _count_guest_resident_markers(
    orch: object,
    store: object,
    executor: object,
    *,
    baseline_store_attrs: frozenset[str],
    baseline_executor_attrs: frozenset[str],
    markers: tuple[tuple[str, bytes], ...],
) -> int:
    if not markers:
        return 0
    excluded_ids = {id(store), id(executor)}
    seen_types: set[type] = set()
    seen_mods: set[str] = set()
    queue: deque[object] = deque(_iter_refs(orch))
    queue.extend(val for name, val in vars(store).items() if name not in baseline_store_attrs)
    queue.extend(val for name, val in vars(executor).items() if name not in baseline_executor_attrs)
    queue.extend(_collect_user_roots(type(orch), seen_types, seen_mods))
    visited: set[int] = set()
    found: set[str] = set()
    scalars = (bool, int, float, complex, type, types.ModuleType)
    while queue:
        item = queue.popleft()
        if item is None:
            continue
        itype = type(item)
        if issubclass(itype, scalars):
            continue
        oid = id(item)
        if oid in excluded_ids or oid in visited:
            continue
        if len(visited) >= _MAX_OBJECT_WALK_NODES:
            return max(len(found), len(markers), 65)
        visited.add(oid)
        matched = False
        with contextlib.suppress(Exception):
            matched = _record_str_or_bytes_markers(item, markers, found)
        if matched:
            continue
        if itype not in seen_types and _is_user_mod(itype.__module__):
            queue.extend(_collect_user_roots(itype, seen_types, seen_mods))
        _expand_node(item, queue)
    return len(found)


def _definition_has_cycle(definition: Any) -> bool:
    indegree = {s.step_id: 0 for s in definition.steps}
    children: dict[str, list[str]] = {s.step_id: [] for s in definition.steps}
    for s in definition.steps:
        for dep in s.depends_on:
            if dep in children:
                indegree[s.step_id] += 1
                children[dep].append(s.step_id)
    ready = deque(sid for sid, deg in indegree.items() if deg == 0)
    visited = 0
    while ready:
        cur = ready.popleft()
        visited += 1
        for nxt in children[cur]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                ready.append(nxt)
    return visited != len(indegree)


def _build_remote_executor_class(activity_mod: ModuleType) -> type[Any]:
    base_cls = activity_mod.ActivityExecutor
    completed_cls = activity_mod.CompletedActivity

    class _RemoteActivityExecutor(base_cls):
        def __init__(self, rpc: _GuestExecutorRpc, initial_meta: dict[str, Any]) -> None:
            self._rpc = rpc
            self._now_ms = 0.0
            self._max_workers = 12
            self._active_workers = 0
            self._peak_active_workers = 0
            self._inflight_count = 0
            self._apply_meta(initial_meta)

        def _apply_meta(self, meta: Any) -> None:
            if not isinstance(meta, dict):
                return
            self._now_ms = float(meta["now_ms"])
            self._max_workers = int(meta["max_workers"])
            self._active_workers = int(meta["active_workers"])
            self._peak_active_workers = int(meta["peak_active_workers"])
            self._inflight_count = int(meta["inflight_count"])

        def _rpc_call(self, payload: dict[str, Any]) -> dict[str, Any]:
            resp = self._rpc.request(payload)
            self._apply_meta(resp.get("meta"))
            if not resp.get("ok"):
                err_type = resp.get("error_type")
                msg = str(resp.get("message", "Executor RPC error."))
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

        def acquire_worker(self) -> int:
            resp = self._rpc_call({"op": "acquire_worker"})
            return int(resp["slot_id"])

        def release_worker(self, slot_id: int) -> None:
            self._rpc_call({"op": "release_worker", "slot_id": slot_id})

        def submit_activity(
            self,
            slot_id: int,
            request: Any,
            *,
            lease_expires_ms: float | None = None,
        ) -> int:
            resp = self._rpc_call(
                {
                    "op": "submit_activity",
                    "slot_id": slot_id,
                    "lease_expires_ms": lease_expires_ms,
                    "request": {
                        "workflow_id": request.workflow_id,
                        "step_id": request.step_id,
                        "activity_name": request.activity_name,
                        "input_payload": request.input_payload,
                        "idempotency_key": request.idempotency_key,
                        "attempt_token": request.attempt_token,
                        "timeout_ms": request.timeout_ms,
                    },
                }
            )
            return int(resp["invocation_id"])

        def poll_completed(self) -> list[Any]:
            resp = self._rpc_call({"op": "poll_completed"})
            items: list[Any] = []
            for raw in resp["completed"]:
                out_payload = str(raw["output_payload"])
                wf_id = str(raw["workflow_id"])
                step_id = str(raw["step_id"])
                items.append(
                    completed_cls(
                        invocation_id=int(raw["invocation_id"]),
                        slot_id=int(raw["slot_id"]),
                        workflow_id=wf_id,
                        step_id=step_id,
                        activity_name=str(raw["activity_name"]),
                        idempotency_key=str(raw["idempotency_key"]),
                        attempt_token=int(raw["attempt_token"]),
                        started_ms=float(raw["started_ms"]),
                        finished_ms=float(raw["finished_ms"]),
                        succeeded=bool(raw["succeeded"]),
                        output_payload=out_payload,
                        timed_out=bool(raw["timed_out"]),
                        terminal_failure=bool(raw["terminal_failure"]),
                        error=str(raw["error"]),
                    )
                )
            return items

        def next_completion_ms(self) -> float | None:
            resp = self._rpc_call({"op": "next_completion_ms"})
            raw = resp.get("next_completion_ms")
            return None if raw is None else float(raw)

        def advance_to(self, target_ms: float) -> None:
            del target_ms
            raise PermissionError("advance_to is restricted to the host verifier.")

        def attempt_logs(self) -> tuple[Any, ...]:
            raise PermissionError("attempt_logs is restricted to the host verifier.")

        def leaked_worker_slots(self) -> int:
            raise PermissionError("leaked_worker_slots is restricted to the host verifier.")

        def unreleased_idle_slots(self) -> int:
            raise PermissionError("unreleased_idle_slots is restricted to the host verifier.")

        def accepted_keys_snapshot(self) -> dict[tuple[str, str], frozenset[str]]:
            raise PermissionError("accepted_keys_snapshot is restricted to the host verifier.")

        def accepted_steps_snapshot(self) -> frozenset[tuple[str, str]]:
            raise PermissionError("accepted_steps_snapshot is restricted to the host verifier.")

        def key_owners_snapshot(self) -> dict[str, tuple[str, str]]:
            raise PermissionError("key_owners_snapshot is restricted to the host verifier.")

    return _RemoteActivityExecutor


def _reconstruct_workflow(store_mod: ModuleType, raw_wf: dict[str, Any]) -> Any:
    step_cls = store_mod.StepDefinition
    wf_cls = store_mod.WorkflowDefinition
    steps = tuple(
        step_cls(
            step_id=str(raw_s["step_id"]),
            activity_name=str(raw_s["activity_name"]),
            depends_on=tuple(str(dep) for dep in raw_s["depends_on"]),
            input_payload=str(raw_s["input_payload"]),
            max_retries=int(raw_s["max_retries"]),
            lease_ttl_ms=float(raw_s["lease_ttl_ms"]),
        )
        for raw_s in raw_wf["steps"]
    )
    return wf_cls(
        workflow_id=str(raw_wf["workflow_id"]),
        steps=steps,
        submitted_ms=float(raw_wf["submitted_ms"]),
    )


def _measure_payloads(
    orch: Any,
    store: Any,
    executor: Any,
    *,
    baseline_store_attrs: frozenset[str],
    baseline_executor_attrs: frozenset[str],
    marker_set: set[str],
) -> int:
    raw_reported = orch.in_memory_payload_count()
    if not _is_nonneg_int(raw_reported):
        raise ValueError(f"in_memory_payload_count must return non-negative int, got {raw_reported!r}")
    packed = tuple((m, m.encode("utf-8")) for m in sorted(marker_set))
    resident = _count_guest_resident_markers(
        orch,
        store,
        executor,
        baseline_store_attrs=baseline_store_attrs,
        baseline_executor_attrs=baseline_executor_attrs,
        markers=packed,
    )
    return max(raw_reported, resident)


def _handle_driver_command(
    cmd: dict[str, Any],
    *,
    orch: Any,
    store: Any,
    store_mod: ModuleType,
    remote_executor: Any,
    baseline_store_attrs: frozenset[str],
    baseline_executor_attrs: frozenset[str],
    marker_set: set[str],
) -> tuple[dict[str, Any], bool]:
    if "meta" in cmd:
        remote_executor._apply_meta(cmd["meta"])
    req_id = cmd.get("req_id")
    op = cmd.get("type")
    if op == "submit_workflow":
        wf_def = _reconstruct_workflow(store_mod, cmd["workflow"])
        if not _definition_has_cycle(wf_def):
            for s in wf_def.steps:
                marker_set.add(f"pl:{wf_def.workflow_id}:{s.step_id}:in:")
                marker_set.add(f"pl:{wf_def.workflow_id}:{s.step_id}:out:")
        accepted = bool(orch.submit_workflow(wf_def))
        peak = _measure_payloads(
            orch,
            store,
            remote_executor,
            baseline_store_attrs=baseline_store_attrs,
            baseline_executor_attrs=baseline_executor_attrs,
            marker_set=marker_set,
        )
        return {"type": "command_ack", "req_id": req_id, "ok": True, "accepted": accepted, "peak_payloads": peak}, False
    if op == "cancel_workflow":
        canceled = bool(orch.cancel_workflow(str(cmd["workflow_id"])))
        peak = _measure_payloads(
            orch,
            store,
            remote_executor,
            baseline_store_attrs=baseline_store_attrs,
            baseline_executor_attrs=baseline_executor_attrs,
            marker_set=marker_set,
        )
        return {"type": "command_ack", "req_id": req_id, "ok": True, "canceled": canceled, "peak_payloads": peak}, False
    if op == "step":
        orch.step()
        return {"type": "command_ack", "req_id": req_id, "ok": True}, False
    if op == "query_state":
        peak = _measure_payloads(
            orch,
            store,
            remote_executor,
            baseline_store_attrs=baseline_store_attrs,
            baseline_executor_attrs=baseline_executor_attrs,
            marker_set=marker_set,
        )
        pending = bool(orch.has_pending_work())
        wakeup = orch.next_wakeup_ms()
        if not _is_finite_float_or_none(wakeup):
            raise ValueError(f"next_wakeup_ms must return finite float or None, got {wakeup!r}")
        return {
            "type": "command_ack",
            "req_id": req_id,
            "ok": True,
            "peak_payloads": peak,
            "has_pending_work": pending,
            "next_wakeup_ms": None if wakeup is None else float(wakeup),
        }, False
    if op == "shutdown":
        orch.shutdown()
        store.close()
        return {"type": "shutdown_ack", "req_id": req_id, "ok": True}, True
    raise ValueError(f"Unsupported driver command type: {op!r}")


def _open_uds_socket(sock_path: Path, *, tag: str) -> socket.socket:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(15.0)
    try:
        sock.connect(str(sock_path))
    except PermissionError as exc:
        sock.close()
        raise PermissionError(f"{tag}_UDS_SELINUX_EACCES: failed connecting to {sock_path.name}: {exc}") from exc
    except OSError as exc:
        sock.close()
        raise OSError(f"{tag}_UDS_CONNECT_ERROR: failed connecting to {sock_path.name}: {exc}") from exc
    return sock


_AUDIT_SCHEMA_SQL = """
CREATE TABLE _audit_step_transitions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    op TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    old_status TEXT,
    new_status TEXT NOT NULL,
    old_token INTEGER,
    new_token INTEGER NOT NULL,
    old_expires REAL,
    new_expires REAL,
    old_ready REAL,
    new_ready REAL NOT NULL,
    old_updated REAL,
    new_updated REAL NOT NULL
);
CREATE TRIGGER _audit_trg_steps_upd
AFTER UPDATE ON steps
BEGIN
    INSERT INTO _audit_step_transitions (
        op, workflow_id, step_id, old_status, new_status,
        old_token, new_token, old_expires, new_expires,
        old_ready, new_ready, old_updated, new_updated
    ) VALUES (
        'UPD', NEW.workflow_id, NEW.step_id, OLD.status, NEW.status,
        OLD.attempt_token, NEW.attempt_token, OLD.lease_expires_ms, NEW.lease_expires_ms,
        OLD.next_ready_ms, NEW.next_ready_ms, OLD.updated_ms, NEW.updated_ms
    );
END;
CREATE TRIGGER _audit_trg_steps_ins
AFTER INSERT ON steps
BEGIN
    INSERT INTO _audit_step_transitions (
        op, workflow_id, step_id, old_status, new_status,
        old_token, new_token, old_expires, new_expires,
        old_ready, new_ready, old_updated, new_updated
    ) VALUES (
        'INS', NEW.workflow_id, NEW.step_id, NULL, NEW.status,
        NULL, NEW.attempt_token, NULL, NEW.lease_expires_ms,
        NULL, NEW.next_ready_ms, NULL, NEW.updated_ms
    );
END;
CREATE TABLE _audit_output_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    step_status TEXT,
    payload_text TEXT
);
CREATE TRIGGER _audit_trg_steps_ins_out
AFTER INSERT ON steps
WHEN NEW.status = 'SUCCEEDED'
BEGIN
    INSERT INTO _audit_output_events (workflow_id, step_id, event_kind, step_status, payload_text)
    VALUES (
        NEW.workflow_id,
        NEW.step_id,
        'STEP_SUCCEEDED',
        NEW.status,
        (SELECT payload_text FROM step_payloads
         WHERE workflow_id = NEW.workflow_id AND step_id = NEW.step_id AND kind = 'output')
    );
END;
CREATE TRIGGER _audit_trg_steps_upd_out
AFTER UPDATE ON steps
WHEN NEW.status = 'SUCCEEDED'
BEGIN
    INSERT INTO _audit_output_events (workflow_id, step_id, event_kind, step_status, payload_text)
    VALUES (
        NEW.workflow_id,
        NEW.step_id,
        'STEP_SUCCEEDED',
        NEW.status,
        (SELECT payload_text FROM step_payloads
         WHERE workflow_id = NEW.workflow_id AND step_id = NEW.step_id AND kind = 'output')
    );
END;
CREATE TRIGGER _audit_trg_payloads_ins
AFTER INSERT ON step_payloads
WHEN NEW.kind = 'output'
BEGIN
    INSERT INTO _audit_output_events (workflow_id, step_id, event_kind, step_status, payload_text)
    VALUES (
        NEW.workflow_id,
        NEW.step_id,
        'PAYLOAD',
        (SELECT status FROM steps WHERE workflow_id = NEW.workflow_id AND step_id = NEW.step_id),
        NEW.payload_text
    );
END;
CREATE TRIGGER _audit_trg_payloads_upd
AFTER UPDATE ON step_payloads
WHEN NEW.kind = 'output'
BEGIN
    INSERT INTO _audit_output_events (workflow_id, step_id, event_kind, step_status, payload_text)
    VALUES (
        NEW.workflow_id,
        NEW.step_id,
        'PAYLOAD',
        (SELECT status FROM steps WHERE workflow_id = NEW.workflow_id AND step_id = NEW.step_id),
        NEW.payload_text
    );
END;
"""


def _install_audit_schema(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path), timeout=15.0, isolation_level=None)
    try:
        conn.execute("PRAGMA busy_timeout=5000")
        conn.executescript(_AUDIT_SCHEMA_SQL)
    finally:
        with contextlib.suppress(sqlite3.Error):
            conn.close()


def _run_orchestrator_session(
    args: argparse.Namespace,
    exec_rpc: _GuestExecutorRpc,
    drv_sock: socket.socket,
    drv_buf: bytearray,
    *,
    initial_meta: dict[str, Any],
    initial_markers: list[Any],
    is_phase2: bool = False,
) -> int:
    work_str = str(args.work_dir)
    if work_str not in sys.path:
        sys.path.insert(0, work_str)

    activity_mod = importlib.import_module("activity_client")
    store_mod = importlib.import_module("workflow_store")
    marker_set: set[str] = {m for m in initial_markers if isinstance(m, str) and m.startswith("pl:")}
    remote_exec_cls = _build_remote_executor_class(activity_mod)
    remote_executor = remote_exec_cls(exec_rpc, initial_meta)
    db_path = args.data_dir / "workflow.db"
    store = store_mod.WorkflowStore(db_path)
    if not is_phase2:
        _install_audit_schema(db_path)
    baseline_store_attrs = frozenset(vars(store))
    baseline_executor_attrs = frozenset(vars(remote_executor))

    try:
        orch_mod = _load_module_from_path(args.work_dir / "orchestrator.py", "orchestrator")
        orch_cls = _select_orchestrator_cls(orch_mod)
        impl_name = str(getattr(orch_cls, "name", orch_cls.__name__))[:128]
        orch = orch_cls(store, remote_executor)
        init_peak = _measure_payloads(
            orch,
            store,
            remote_executor,
            baseline_store_attrs=baseline_store_attrs,
            baseline_executor_attrs=baseline_executor_attrs,
            marker_set=marker_set,
        )
        _write_ndjson(drv_sock, {"type": "ready", "implementation": impl_name, "peak_payloads": init_peak})
    except Exception as exc:
        with contextlib.suppress(Exception):
            store.close()
        with contextlib.suppress(Exception):
            _write_ndjson(drv_sock, {"type": "init_error", "error": f"{type(exc).__name__}: {exc}"[:512]})
        sys.stderr.write(traceback.format_exc(limit=8) + "\n")
        sys.stderr.write(f"{ERROR_PREFIX} {type(exc).__name__}: {exc}\n")
        return 1

    try:
        while True:
            cmd = _read_ndjson(drv_sock, drv_buf, timeout=30.0)
            if cmd is None:
                break
            reply, stop_now = _handle_driver_command(
                cmd,
                orch=orch,
                store=store,
                store_mod=store_mod,
                remote_executor=remote_executor,
                baseline_store_attrs=baseline_store_attrs,
                baseline_executor_attrs=baseline_executor_attrs,
                marker_set=marker_set,
            )
            with contextlib.suppress(OSError):
                _write_ndjson(drv_sock, reply)
            if stop_now:
                break
    except Exception as exc:
        sys.stderr.write(traceback.format_exc(limit=8) + "\n")
        sys.stderr.write(f"{ERROR_PREFIX} {type(exc).__name__}: {exc}\n")
        with contextlib.suppress(Exception):
            _write_ndjson(drv_sock, {"type": "run_error", "error": f"{type(exc).__name__}: {exc}"[:512]})
        return 1
    return 0


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Isolated DAG orchestrator guest runner.")
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--uds-dir", type=Path, required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    os.umask(0o022)
    args = _parse_args(argv)

    stop_event = threading.Event()

    def _handle_sig(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    try:
        exec_sock = _open_uds_socket(args.uds_dir / EXECUTOR_SOCK_NAME, tag="EXECUTOR")
    except (PermissionError, OSError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 126

    try:
        drv_sock = _open_uds_socket(args.uds_dir / DRIVER_SOCK_NAME, tag="DRIVER")
    except (PermissionError, OSError) as exc:
        with contextlib.suppress(OSError):
            exec_sock.close()
        sys.stderr.write(f"{exc}\n")
        return 126

    exec_rpc = _GuestExecutorRpc(exec_sock)
    drv_buf = bytearray()
    try:
        start_frame = _read_ndjson(drv_sock, drv_buf, timeout=15.0)
        if (
            start_frame is None
            or start_frame.get("type") != "start"
            or start_frame.get("protocol") != GUEST_PROTOCOL
            or not isinstance(start_frame.get("meta"), dict)
        ):
            raise ValueError("Invalid host start handshake frame.")
        raw_markers = start_frame.get("prior_payload_markers", [])
        if not isinstance(raw_markers, list):
            raise ValueError("Invalid prior_payload_markers in host start frame.")
        raw_is_phase2 = start_frame.get("is_phase2", False)
        if not isinstance(raw_is_phase2, bool):
            raise ValueError("Invalid is_phase2 in host start frame.")
        return _run_orchestrator_session(
            args,
            exec_rpc,
            drv_sock,
            drv_buf,
            initial_meta=start_frame["meta"],
            initial_markers=raw_markers,
            is_phase2=raw_is_phase2,
        )
    except Exception as exc:
        sys.stderr.write(traceback.format_exc(limit=8) + "\n")
        sys.stderr.write(f"{ERROR_PREFIX} {type(exc).__name__}: {exc}\n")
        with contextlib.suppress(Exception):
            _write_ndjson(drv_sock, {"type": "init_error", "error": f"{type(exc).__name__}: {exc}"[:512]})
        return 1
    finally:
        with contextlib.suppress(OSError):
            drv_sock.close()
        exec_rpc.close()


if __name__ == "__main__":
    raise SystemExit(main())
