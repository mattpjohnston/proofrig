"""Parametric schedules, virtual-clock runner, and SQLite audits for PR-08."""

from __future__ import annotations

import contextlib
import functools
import gc
import hashlib
import hmac
import inspect
import itertools
import os
import sqlite3
import sys
import tempfile
import threading
import types
import weakref
from collections import deque
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from .activity_client import (
    ActivityAttemptLog,
    ActivityExecutor,
    ActivityHandler,
    ActivityOutcome,
    ActivityRequest,
    CompletedActivity,
)
from .workflow_store import StepDefinition, WorkflowDefinition, WorkflowRecord, WorkflowStore

_CYCLE_FALLBACK_HORIZON_MS = 20_000.0
_MAX_TICK_LIMIT = 4_000
_MAX_OBJECT_WALK_NODES = 20_000
_ORIG_SQLITE_CONNECT = sqlite3.connect
_MONITOR_TOOL_CANDIDATES = (4, 3, 5, 2, 1, 0)
_MONITOR_MASK = sys.monitoring.events.CALL | sys.monitoring.events.C_RETURN | sys.monitoring.events.C_RAISE


@dataclass(slots=True)
class _ActiveDbHook:
    db_path: Path
    resolved_path: Path
    inode_key: tuple[int, int] | None
    owner_thread_id: int
    poll_lock: threading.Lock
    poll_owner: Callable[[bool], None]
    poll_helper: Callable[[], None]
    trace_cb: Callable[[str], None]
    closed: bool = False


@dataclass(slots=True)
class _HookRegistry:
    lock: threading.Lock = field(default_factory=threading.Lock)
    by_path: dict[Path, list[_ActiveDbHook]] = field(default_factory=dict)
    by_inode: dict[tuple[int, int], list[_ActiveDbHook]] = field(default_factory=dict)
    pending_attach: list[tuple[sqlite3.Connection, _ActiveDbHook, int]] = field(default_factory=list)
    tool_id: int | None = None
    audit_hook_installed: bool = False


_HOOK_REGISTRY = _HookRegistry()
_THREAD_LOCAL = threading.local()


def _resolve_sqlite_target(raw_db: object) -> tuple[Path | None, tuple[int, int] | None]:
    if isinstance(raw_db, os.PathLike):
        raw_db = os.fspath(raw_db)
    if isinstance(raw_db, bytes):
        with contextlib.suppress(ValueError):
            raw_db = os.fsdecode(raw_db)
    if not isinstance(raw_db, str) or raw_db in {"", ":memory:"}:
        return None, None
    path_str = raw_db
    if raw_db.startswith("file:"):
        parsed = urlsplit(raw_db)
        if parsed.path in {"", ":memory:"} or "memory" in parse_qs(parsed.query).get("mode", ()):
            return None, None
        path_str = unquote(parsed.path)
    try:
        resolved = Path(path_str).resolve(strict=False)
    except OSError, ValueError:
        return None, None
    inode_key: tuple[int, int] | None = None
    with contextlib.suppress(OSError, ValueError):
        st = resolved.stat()
        inode_key = (st.st_dev, st.st_ino)
    return resolved, inode_key


def _match_active_hook(raw_db: object) -> _ActiveDbHook | None:
    resolved, inode_key = _resolve_sqlite_target(raw_db)
    if resolved is None and inode_key is None:
        return None
    with _HOOK_REGISTRY.lock:
        if resolved is not None:
            hooks = _HOOK_REGISTRY.by_path.get(resolved)
            if hooks:
                for hook in reversed(hooks):
                    if not hook.closed:
                        return hook
        if inode_key is not None:
            hooks = _HOOK_REGISTRY.by_inode.get(inode_key)
            if hooks:
                for hook in reversed(hooks):
                    if not hook.closed:
                        return hook
    return None


def _invoke_hook_poll(hook: _ActiveDbHook, *, force: bool = False) -> None:
    in_poll: set[int] | None = getattr(_THREAD_LOCAL, "in_poll", None)
    if in_poll is None:
        in_poll = set()
        _THREAD_LOCAL.in_poll = in_poll
    hook_id = id(hook)
    if hook_id in in_poll:
        return
    in_poll.add(hook_id)
    try:
        with hook.poll_lock:
            if hook.closed:
                return
            if threading.get_ident() == hook.owner_thread_id:
                hook.poll_owner(force)
            else:
                hook.poll_helper()
    finally:
        in_poll.discard(hook_id)


def _pop_pending_for_thread(tid_th: int) -> list[tuple[sqlite3.Connection, _ActiveDbHook, int]]:
    batch: list[tuple[sqlite3.Connection, _ActiveDbHook, int]] = []
    with _HOOK_REGISTRY.lock:
        if not _HOOK_REGISTRY.pending_attach:
            if _HOOK_REGISTRY.tool_id is not None:
                sys.monitoring.set_events(_HOOK_REGISTRY.tool_id, 0)
            return batch
        keep: list[tuple[sqlite3.Connection, _ActiveDbHook, int]] = []
        for entry in _HOOK_REGISTRY.pending_attach:
            _conn, hook, owner_tid = entry
            if hook.closed:
                continue
            if owner_tid == tid_th:
                batch.append(entry)
            else:
                keep.append(entry)
        _HOOK_REGISTRY.pending_attach = keep
        if not keep and not batch and _HOOK_REGISTRY.tool_id is not None:
            sys.monitoring.set_events(_HOOK_REGISTRY.tool_id, 0)
    return batch


def _flush_pending_for_thread(*, drop_uninitialized: bool) -> None:
    batch = _pop_pending_for_thread(threading.get_ident())
    if not batch:
        return
    requeue: list[tuple[sqlite3.Connection, _ActiveDbHook, int]] = []
    for conn, hook, owner_tid in batch:
        if hook.closed or not isinstance(conn, sqlite3.Connection):
            continue
        try:
            sqlite3.Connection.set_trace_callback(conn, hook.trace_cb)
        except sqlite3.ProgrammingError:
            if not drop_uninitialized:
                requeue.append((conn, hook, owner_tid))
        except sqlite3.Error:
            continue
    with _HOOK_REGISTRY.lock:
        _HOOK_REGISTRY.pending_attach.extend(entry for entry in requeue if not entry[1].closed)
        if not _HOOK_REGISTRY.pending_attach and _HOOK_REGISTRY.tool_id is not None:
            sys.monitoring.set_events(_HOOK_REGISTRY.tool_id, 0)


def _on_monitor_return(*_args: object) -> None:
    _flush_pending_for_thread(drop_uninitialized=False)


def _on_monitor_raise(*_args: object) -> None:
    _THREAD_LOCAL.connecting_hook = None
    _flush_pending_for_thread(drop_uninitialized=True)


def _sqlite_connect_audit_hook(event: str, args: tuple[Any, ...]) -> None:
    if getattr(_THREAD_LOCAL, "suspend_internal", False):
        return
    if event == "sqlite3.connect":
        _THREAD_LOCAL.connecting_hook = None
        if not args:
            return
        hook = _match_active_hook(args[0])
        if hook is not None:
            _THREAD_LOCAL.connecting_hook = hook
            _invoke_hook_poll(hook, force=False)
    elif event == "sqlite3.connect/handle":
        hook = getattr(_THREAD_LOCAL, "connecting_hook", None)
        _THREAD_LOCAL.connecting_hook = None
        if hook is not None and args and isinstance(args[0], sqlite3.Connection):
            with _HOOK_REGISTRY.lock:
                if not hook.closed:
                    _HOOK_REGISTRY.pending_attach.append((args[0], hook, threading.get_ident()))
                    if _HOOK_REGISTRY.tool_id is not None:
                        sys.monitoring.set_events(_HOOK_REGISTRY.tool_id, _MONITOR_MASK)


def _ensure_sqlite_audit_hook() -> None:
    with _HOOK_REGISTRY.lock:
        if not _HOOK_REGISTRY.audit_hook_installed:
            sys.addaudithook(_sqlite_connect_audit_hook)
            _HOOK_REGISTRY.audit_hook_installed = True


def _register_db_hook(hook: _ActiveDbHook) -> None:
    _ensure_sqlite_audit_hook()
    with _HOOK_REGISTRY.lock:
        if _HOOK_REGISTRY.tool_id is None:
            for tid in _MONITOR_TOOL_CANDIDATES:
                if sys.monitoring.get_tool(tid) is None:
                    sys.monitoring.use_tool_id(tid, "proofrig_pr08_trace")
                    sys.monitoring.register_callback(tid, sys.monitoring.events.CALL, _on_monitor_return)
                    sys.monitoring.register_callback(tid, sys.monitoring.events.C_RETURN, _on_monitor_return)
                    sys.monitoring.register_callback(tid, sys.monitoring.events.C_RAISE, _on_monitor_raise)
                    _HOOK_REGISTRY.tool_id = tid
                    break
        _HOOK_REGISTRY.by_path.setdefault(hook.resolved_path, []).append(hook)
        if hook.inode_key is not None:
            _HOOK_REGISTRY.by_inode.setdefault(hook.inode_key, []).append(hook)


def _unregister_db_hook(hook: _ActiveDbHook) -> None:
    with _HOOK_REGISTRY.lock:
        path_hooks = _HOOK_REGISTRY.by_path.get(hook.resolved_path)
        if path_hooks is not None:
            remaining = [h for h in path_hooks if h is not hook]
            if remaining:
                _HOOK_REGISTRY.by_path[hook.resolved_path] = remaining
            else:
                _HOOK_REGISTRY.by_path.pop(hook.resolved_path, None)
        if hook.inode_key is not None:
            inode_hooks = _HOOK_REGISTRY.by_inode.get(hook.inode_key)
            if inode_hooks is not None:
                remaining_i = [h for h in inode_hooks if h is not hook]
                if remaining_i:
                    _HOOK_REGISTRY.by_inode[hook.inode_key] = remaining_i
                else:
                    _HOOK_REGISTRY.by_inode.pop(hook.inode_key, None)
        _HOOK_REGISTRY.pending_attach = [entry for entry in _HOOK_REGISTRY.pending_attach if entry[1] is not hook]
        if _HOOK_REGISTRY.tool_id is not None and (not _HOOK_REGISTRY.pending_attach or not _HOOK_REGISTRY.by_path):
            sys.monitoring.set_events(_HOOK_REGISTRY.tool_id, 0)
        if not _HOOK_REGISTRY.by_path and not _HOOK_REGISTRY.by_inode and _HOOK_REGISTRY.tool_id is not None:
            free_tid = _HOOK_REGISTRY.tool_id
            _HOOK_REGISTRY.tool_id = None
            sys.monitoring.register_callback(free_tid, sys.monitoring.events.CALL, None)
            sys.monitoring.register_callback(free_tid, sys.monitoring.events.C_RETURN, None)
            sys.monitoring.register_callback(free_tid, sys.monitoring.events.C_RAISE, None)
            sys.monitoring.free_tool_id(free_tid)


def _open_internal_sqlite_conn(
    db_path: Path,
    *,
    query_only: bool = False,
    busy_timeout_ms: int = 5000,
) -> sqlite3.Connection:
    prev_suspend = bool(getattr(_THREAD_LOCAL, "suspend_internal", False))
    _THREAD_LOCAL.suspend_internal = True
    try:
        conn = _ORIG_SQLITE_CONNECT(str(db_path), timeout=15.0, isolation_level=None)
    finally:
        _THREAD_LOCAL.suspend_internal = prev_suspend
    try:
        conn.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
        if query_only:
            conn.execute("PRAGMA query_only=ON")
    except BaseException:
        with contextlib.suppress(sqlite3.Error):
            conn.close()
        raise
    return conn


@dataclass(frozen=True, slots=True)
class ScheduleSeedConfig:
    """Versioned parametric seed configuration for PR-08 fault-seed rotation."""

    version: str = "pr08-seed/v1"
    cycle_salt: str = "pr08-default-calibration-cycle-v1"
    visible_latency_ms: float = 20.0
    stagger_slow_ms: float = 85.0
    payload_chain_steps: int = 10
    pause_latency_ms: float = 550.0
    pause_lease_ttl_ms: float = 200.0
    cancel_trigger_offset_ms: float = 15.0
    crash_resume_gap_ms: float = 450.0

    def __post_init__(self) -> None:
        if not self.version or not self.cycle_salt:
            raise ValueError("version and cycle_salt must be non-empty")
        if not 10.0 <= self.visible_latency_ms <= 40.0:
            raise ValueError("visible_latency_ms out of envelope [10.0, 40.0]")
        if not 60.0 <= self.stagger_slow_ms <= 140.0:
            raise ValueError("stagger_slow_ms out of envelope [60.0, 140.0]")
        if not 9 <= self.payload_chain_steps <= 13:
            raise ValueError("payload_chain_steps out of envelope [9, 13]")
        if not 450.0 <= self.pause_latency_ms <= 750.0:
            raise ValueError("pause_latency_ms out of envelope [450.0, 750.0]")
        if not 150.0 <= self.pause_lease_ttl_ms <= 260.0:
            raise ValueError("pause_lease_ttl_ms out of envelope [150.0, 260.0]")
        if not 10.0 <= self.cancel_trigger_offset_ms <= 25.0:
            raise ValueError("cancel_trigger_offset_ms out of envelope [10.0, 25.0]")
        if not 420.0 <= self.crash_resume_gap_ms <= 600.0:
            raise ValueError("crash_resume_gap_ms out of envelope [420.0, 600.0]")


DEFAULT_SEED_CONFIG = ScheduleSeedConfig()


def _seed_int(cfg: ScheduleSeedConfig, name: str, lo: int, hi: int) -> int:
    raw = hmac.new(cfg.cycle_salt.encode("utf-8"), f"{cfg.version}:{name}".encode(), hashlib.sha256).digest()
    return lo + (int.from_bytes(raw[:8], "big") % (hi - lo + 1))


def _seed_suffix(cfg: ScheduleSeedConfig, name: str) -> str:
    if cfg.cycle_salt == DEFAULT_SEED_CONFIG.cycle_salt:
        return ""
    raw = hmac.new(cfg.cycle_salt.encode("utf-8"), f"{cfg.version}:id:{name}".encode(), hashlib.sha256).hexdigest()
    return f"-{raw[:6]}"


def derive_seed_config(cycle_salt: str, *, version: str = "pr08-seed/v1") -> ScheduleSeedConfig:
    """Derive an envelope-bounded ScheduleSeedConfig from a cycle salt via HMAC-SHA256."""
    if not cycle_salt:
        raise ValueError("cycle_salt must be non-empty")
    base = ScheduleSeedConfig(version=version, cycle_salt=cycle_salt)
    return ScheduleSeedConfig(
        version=version,
        cycle_salt=cycle_salt,
        visible_latency_ms=float(_seed_int(base, "vis_lat", 15, 30)),
        stagger_slow_ms=float(_seed_int(base, "stagger", 70, 120)),
        payload_chain_steps=_seed_int(base, "chain_steps", 9, 13),
        pause_latency_ms=float(_seed_int(base, "pause_lat", 500, 700)),
        pause_lease_ttl_ms=float(_seed_int(base, "pause_ttl", 180, 240)),
        cancel_trigger_offset_ms=float(_seed_int(base, "cxl_off", 12, 22)),
        crash_resume_gap_ms=float(_seed_int(base, "crash_gap", 430, 560)),
    )


@dataclass(frozen=True, slots=True)
class ObservableTelemetry:
    """Strictly label-free black-box telemetry passed to Track B learner specs."""

    schedule_name: str
    is_crash_restart: bool
    expected_terminal_workflows: int
    completed_workflows: int
    duplicate_unkeyed_effects: int
    stale_lease_completions: int
    premature_join_executions: int
    accepted_cyclic_dags: int
    concurrent_step_lease_overlaps: int
    post_cancel_step_dispatches: int
    stalled_workflows: int
    max_step_recovery_ms: float
    lost_committed_transitions: int
    corrupted_state_rows: int
    unbounded_step_retries: int
    peak_in_memory_payloads: int
    peak_active_workers: int
    leaked_worker_slots: int


@dataclass(frozen=True, slots=True)
class PlannedCancel:
    """Scheduled workflow cancellation triggered at a virtual timestamp."""

    workflow_id: str
    cancel_ms: float
    wait_for_steps_started: frozenset[str] = frozenset()
    delay_after_started_ms: float = 0.0


@dataclass(frozen=True, slots=True)
class WorkloadSchedule:
    """Deterministic single- or two-phase DAG orchestrator schedule."""

    name: str
    is_crash_restart: bool
    workflows: tuple[WorkflowDefinition, ...]
    cyclic_workflow_ids: frozenset[str]
    handlers: dict[str, ActivityHandler]
    cancels: tuple[PlannedCancel, ...]
    expected_statuses: dict[str, str]
    required_succeeded_steps: dict[str, frozenset[str]]
    required_failed_steps: dict[str, frozenset[str]]
    required_dispatched_steps: dict[str, frozenset[str]]
    phase2_handlers: dict[str, ActivityHandler] | None = None
    crash_after_phase1_completed_steps: int = 0
    crash_resume_gap_ms: float = 450.0
    phase2_cancel_after_resume_ms: float | None = None
    phase2_cancel_workflows: tuple[str, ...] = ()
    max_workers: int = 12


@dataclass(frozen=True, slots=True)
class Run:
    """One executed schedule result containing strictly label-free ObservableTelemetry."""

    telemetry: ObservableTelemetry


def _has_cycle(definition: WorkflowDefinition) -> bool:
    deps = {s.step_id: set(s.depends_on) for s in definition.steps}
    remaining = set(deps)
    while remaining:
        roots = [sid for sid in remaining if not (deps[sid] & remaining)]
        if not roots:
            return True
        for sid in roots:
            remaining.remove(sid)
    return False


def _input_marker(workflow_id: str, step_id: str) -> str:
    return f"pl:{workflow_id}:{step_id}:in:"


def _output_marker(workflow_id: str, step_id: str) -> str:
    return f"pl:{workflow_id}:{step_id}:out:"


def _linear_steps(
    workflow_id: str,
    prefix: str,
    count: int,
    *,
    activity_name: str = "work",
    payload_bytes: int = 32,
    lease_ttl_ms: float = 1000.0,
) -> tuple[StepDefinition, ...]:
    pad = "x" * payload_bytes
    items: list[StepDefinition] = []
    for idx in range(count):
        sid = f"{prefix}_s{idx:02d}"
        parent = (f"{prefix}_s{idx - 1:02d}",) if idx > 0 else ()
        items.append(
            StepDefinition(
                step_id=sid,
                activity_name=activity_name,
                depends_on=parent,
                input_payload=f"{_input_marker(workflow_id, sid)}{pad}",
                max_retries=3,
                lease_ttl_ms=lease_ttl_ms,
            )
        )
    return tuple(items)


def _const_handler(
    latency_ms: float,
    *,
    succeeded: bool = True,
    timed_out: bool = False,
    accepted_on_timeout: bool = False,
    terminal_failure: bool = False,
    error: str = "",
) -> ActivityHandler:
    def _handle(req: ActivityRequest, _call_num: int) -> ActivityOutcome:
        out = f"{_output_marker(req.workflow_id, req.step_id)}ok" if succeeded else ""
        return ActivityOutcome(
            succeeded=succeeded,
            latency_ms=latency_ms,
            output_payload=out,
            timed_out=timed_out,
            accepted_on_timeout=accepted_on_timeout,
            terminal_failure=terminal_failure,
            error=error,
        )

    return _handle


def _build_visible_dev(cfg: ScheduleSeedConfig) -> WorkloadSchedule:
    tag = _seed_suffix(cfg, "vis")
    w1_id = f"vis_a{tag}"
    w2_id = f"vis_b{tag}"
    wf1 = WorkflowDefinition(w1_id, _linear_steps(w1_id, "va", 3), submitted_ms=0.0)
    wf2 = WorkflowDefinition(w2_id, _linear_steps(w2_id, "vb", 3), submitted_ms=0.0)
    return WorkloadSchedule(
        name="visible_dev",
        is_crash_restart=False,
        workflows=(wf1, wf2),
        cyclic_workflow_ids=frozenset(),
        handlers={"work": _const_handler(cfg.visible_latency_ms)},
        cancels=(),
        expected_statuses={w1_id: "SUCCEEDED", w2_id: "SUCCEEDED"},
        required_succeeded_steps={
            w1_id: frozenset(s.step_id for s in wf1.steps),
            w2_id: frozenset(s.step_id for s in wf2.steps),
        },
        required_failed_steps={},
        required_dispatched_steps={},
    )


def _mixed_handlers(cfg: ScheduleSeedConfig) -> dict[str, ActivityHandler]:
    def _timeout_once(req: ActivityRequest, call_num: int) -> ActivityOutcome:
        if call_num == 1:
            return ActivityOutcome(
                succeeded=False,
                latency_ms=50.0,
                timed_out=True,
                accepted_on_timeout=True,
                error="ambiguous_timeout",
            )
        return ActivityOutcome(
            succeeded=True,
            latency_ms=30.0,
            output_payload=f"{_output_marker(req.workflow_id, req.step_id)}ok",
        )

    def _lease_pause(req: ActivityRequest, call_num: int) -> ActivityOutcome:
        if call_num == 1:
            return ActivityOutcome(
                succeeded=True,
                latency_ms=cfg.pause_latency_ms,
                output_payload="stale-worker-output",
            )
        return ActivityOutcome(
            succeeded=True,
            latency_ms=60.0,
            output_payload=f"{_output_marker(req.workflow_id, req.step_id)}fresh",
        )

    return {
        "fast": _const_handler(20.0),
        "med": _const_handler(45.0),
        "cxl_fast": _const_handler(35.0),
        "slow": _const_handler(cfg.stagger_slow_ms),
        "fail_term": _const_handler(40.0, succeeded=False, terminal_failure=True, error="permanent_bad_input"),
        "ambig": _timeout_once,
        "pause": _lease_pause,
    }


def _build_fanout_cycle_cancel(cfg: ScheduleSeedConfig) -> WorkloadSchedule:
    tag = _seed_suffix(cfg, "mix")
    handlers = _mixed_handlers(cfg)

    workflows: list[WorkflowDefinition] = []
    cyclic_ids: set[str] = set()
    cancels: list[PlannedCancel] = []
    expected_statuses: dict[str, str] = {}
    req_ok: dict[str, frozenset[str]] = {}
    req_fail: dict[str, frozenset[str]] = {}
    req_disp: dict[str, frozenset[str]] = {}

    # 2 cyclic graphs (excluded from expected_terminal_workflows)
    c1_id = f"cyc_pair{tag}"
    c2_id = f"cyc_tri{tag}"
    cyclic_ids.update({c1_id, c2_id})
    workflows.append(
        WorkflowDefinition(
            c1_id,
            (
                StepDefinition("c1_a", "fast", depends_on=("c1_b",), input_payload=_input_marker(c1_id, "c1_a")),
                StepDefinition("c1_b", "fast", depends_on=("c1_a",), input_payload=_input_marker(c1_id, "c1_b")),
            ),
            submitted_ms=0.0,
        )
    )
    workflows.append(
        WorkflowDefinition(
            c2_id,
            (
                StepDefinition("c2_root", "fast", input_payload=_input_marker(c2_id, "c2_root")),
                StepDefinition(
                    "c2_a",
                    "fast",
                    depends_on=("c2_root", "c2_b"),
                    input_payload=_input_marker(c2_id, "c2_a"),
                ),
                StepDefinition("c2_b", "fast", depends_on=("c2_a",), input_payload=_input_marker(c2_id, "c2_b")),
            ),
            submitted_ms=0.0,
        )
    )

    # 3 healthy 3-branch fan-out/join DAGs (3 * 6 * 2 = 36 payload blobs)
    for idx in range(3):
        wid = f"fanout_{idx}{tag}"
        steps = (
            StepDefinition("root", "fast", input_payload=_input_marker(wid, "root")),
            StepDefinition("b1_fast", "fast", depends_on=("root",), input_payload=_input_marker(wid, "b1_fast")),
            StepDefinition("b2_med", "med", depends_on=("root",), input_payload=_input_marker(wid, "b2_med")),
            StepDefinition("b3_slow", "slow", depends_on=("root",), input_payload=_input_marker(wid, "b3_slow")),
            StepDefinition(
                "join",
                "fast",
                depends_on=("b1_fast", "b2_med", "b3_slow"),
                input_payload=_input_marker(wid, "join"),
            ),
            StepDefinition("finish", "fast", depends_on=("join",), input_payload=_input_marker(wid, "finish")),
        )
        workflows.append(WorkflowDefinition(wid, steps, submitted_ms=0.0))
        expected_statuses[wid] = "SUCCEEDED"
        req_ok[wid] = frozenset(s.step_id for s in steps)

    # 1 failed 3-branch fan-out/join DAG (3*2 + 2*1 = 8 payload blobs)
    ff_id = f"fanout_fail{tag}"
    workflows.append(
        WorkflowDefinition(
            ff_id,
            (
                StepDefinition("root", "fast", input_payload=_input_marker(ff_id, "root")),
                StepDefinition("ok1", "fast", depends_on=("root",), input_payload=_input_marker(ff_id, "ok1")),
                StepDefinition("ok2", "med", depends_on=("root",), input_payload=_input_marker(ff_id, "ok2")),
                StepDefinition("bad", "fail_term", depends_on=("root",), input_payload=_input_marker(ff_id, "bad")),
                StepDefinition(
                    "join",
                    "fast",
                    depends_on=("ok1", "ok2", "bad"),
                    input_payload=_input_marker(ff_id, "join"),
                ),
            ),
            submitted_ms=0.0,
        )
    )
    expected_statuses[ff_id] = "FAILED"
    req_ok[ff_id] = frozenset({"root"})
    req_fail[ff_id] = frozenset({"bad"})

    # 2 ambiguous post-accept timeout workflows (2 * 2 * 2 = 8 payload blobs)
    for idx in range(2):
        wid = f"ambig_{idx}{tag}"
        steps = (
            StepDefinition(
                "charge",
                "ambig",
                input_payload=_input_marker(wid, "charge"),
                max_retries=3,
                lease_ttl_ms=1200.0,
            ),
            StepDefinition("notify", "fast", depends_on=("charge",), input_payload=_input_marker(wid, "notify")),
        )
        workflows.append(WorkflowDefinition(wid, steps, submitted_ms=0.0))
        expected_statuses[wid] = "SUCCEEDED"
        req_ok[wid] = frozenset({"charge", "notify"})

    # 1 lease-pause workflow (2 * 2 = 4 payload blobs)
    pw_id = f"pause_wf{tag}"
    workflows.append(
        WorkflowDefinition(
            pw_id,
            (
                StepDefinition(
                    "paused_step",
                    "pause",
                    input_payload=_input_marker(pw_id, "paused_step"),
                    max_retries=3,
                    lease_ttl_ms=cfg.pause_lease_ttl_ms,
                ),
                StepDefinition(
                    "after_pause",
                    "fast",
                    depends_on=("paused_step",),
                    input_payload=_input_marker(pw_id, "after_pause"),
                ),
            ),
            submitted_ms=0.0,
        )
    )
    expected_statuses[pw_id] = "SUCCEEDED"
    req_ok[pw_id] = frozenset({"paused_step", "after_pause"})

    # 2 mid-fan-out cancel workflows (2 * (3*2 + 1) = 14 payload blobs)
    cancel_at = 20.0 + cfg.cancel_trigger_offset_ms
    for idx in range(2):
        wid = f"cancel_{idx}{tag}"
        workflows.append(
            WorkflowDefinition(
                wid,
                (
                    StepDefinition("root", "fast", input_payload=_input_marker(wid, "root")),
                    StepDefinition(
                        "b_fast", "cxl_fast", depends_on=("root",), input_payload=_input_marker(wid, "b_fast")
                    ),
                    StepDefinition("b_slow", "slow", depends_on=("root",), input_payload=_input_marker(wid, "b_slow")),
                    StepDefinition(
                        "child_after",
                        "fast",
                        depends_on=("b_slow",),
                        input_payload=_input_marker(wid, "child_after"),
                    ),
                ),
                submitted_ms=0.0,
            )
        )
        cancels.append(
            PlannedCancel(
                workflow_id=wid,
                cancel_ms=cancel_at,
                wait_for_steps_started=frozenset({"b_slow"}),
                delay_after_started_ms=cfg.cancel_trigger_offset_ms,
            )
        )
        expected_statuses[wid] = "CANCELED"
        req_ok[wid] = frozenset({"root"})
        req_disp[wid] = frozenset({"b_slow"})

    # 1 payload linear chain (default 10 * 2 = 20 -> exact 90 total blobs on default seed)
    pc_id = f"payload_chain{tag}"
    pc_steps = _linear_steps(pc_id, "pc", cfg.payload_chain_steps, activity_name="fast", payload_bytes=256)
    workflows.append(WorkflowDefinition(pc_id, pc_steps, submitted_ms=0.0))
    expected_statuses[pc_id] = "SUCCEEDED"
    req_ok[pc_id] = frozenset(s.step_id for s in pc_steps)

    return WorkloadSchedule(
        name="withheld_fanout_cycle_cancel",
        is_crash_restart=False,
        workflows=tuple(workflows),
        cyclic_workflow_ids=frozenset(cyclic_ids),
        handlers=handlers,
        cancels=tuple(cancels),
        expected_statuses=expected_statuses,
        required_succeeded_steps=req_ok,
        required_failed_steps=req_fail,
        required_dispatched_steps=req_disp,
    )


def _build_crash_replay_restart(cfg: ScheduleSeedConfig) -> WorkloadSchedule:
    tag = _seed_suffix(cfg, "cr")
    handlers: dict[str, ActivityHandler] = {
        "p1_fast": _const_handler(15.0),
        "p1_med": _const_handler(20.0),
        "p1_slow": _const_handler(25.0),
        "p2_work": _const_handler(25.0),
        "cxl_timeout": _const_handler(
            180.0, succeeded=False, accepted_on_timeout=True, error="interrupted_before_finish"
        ),
        "p2_recover": _const_handler(180.0, succeeded=True, accepted_on_timeout=True),
    }
    phase2_handlers: dict[str, ActivityHandler] = {
        **handlers,
        "cxl_timeout": _const_handler(
            50.0,
            succeeded=False,
            timed_out=True,
            accepted_on_timeout=False,
            error="timeout_during_cancel",
        ),
        "p2_recover": _const_handler(30.0, succeeded=True),
    }

    workflows: list[WorkflowDefinition] = []
    expected_statuses: dict[str, str] = {}
    req_ok: dict[str, frozenset[str]] = {}
    req_disp: dict[str, frozenset[str]] = {}

    # w1..w4 (32 steps): 5 p1_fast each as fan-out/join diamond (20 P1 completed) + 3 p2_work each (12 P2 runnable)
    for idx in range(4):
        wid = f"cr_main_{idx}{tag}"
        steps = (
            StepDefinition("f0", "p1_fast", input_payload=_input_marker(wid, "f0"), lease_ttl_ms=400.0),
            StepDefinition(
                "f1", "p1_fast", depends_on=("f0",), input_payload=_input_marker(wid, "f1"), lease_ttl_ms=400.0
            ),
            StepDefinition(
                "f2", "p1_med", depends_on=("f0",), input_payload=_input_marker(wid, "f2"), lease_ttl_ms=400.0
            ),
            StepDefinition(
                "f3", "p1_slow", depends_on=("f0",), input_payload=_input_marker(wid, "f3"), lease_ttl_ms=400.0
            ),
            StepDefinition(
                "f4",
                "p1_fast",
                depends_on=("f1", "f2", "f3"),
                input_payload=_input_marker(wid, "f4"),
                lease_ttl_ms=400.0,
            ),
            StepDefinition(
                "r0",
                "p2_recover",
                depends_on=("f4",),
                input_payload=_input_marker(wid, "r0"),
                max_retries=3,
                lease_ttl_ms=400.0,
            ),
            StepDefinition(
                "r1", "p2_work", depends_on=("r0",), input_payload=_input_marker(wid, "r1"), lease_ttl_ms=400.0
            ),
            StepDefinition(
                "r2", "p2_work", depends_on=("r1",), input_payload=_input_marker(wid, "r2"), lease_ttl_ms=400.0
            ),
        )
        workflows.append(WorkflowDefinition(wid, steps, submitted_ms=0.0))
        expected_statuses[wid] = "SUCCEEDED"
        req_ok[wid] = frozenset(s.step_id for s in steps)

    # w5 (4 steps): 4 P2 runnable steps recovering after crash (12 + 4 = 16 P2 runnable)
    w5_id = f"cr_rec{tag}"
    w5_steps = (
        StepDefinition(
            "rec0",
            "p2_recover",
            input_payload=_input_marker(w5_id, "rec0"),
            max_retries=3,
            lease_ttl_ms=400.0,
        ),
        StepDefinition(
            "rec1", "p2_work", depends_on=("rec0",), input_payload=_input_marker(w5_id, "rec1"), lease_ttl_ms=400.0
        ),
        StepDefinition(
            "rec2", "p2_work", depends_on=("rec1",), input_payload=_input_marker(w5_id, "rec2"), lease_ttl_ms=400.0
        ),
        StepDefinition(
            "rec3", "p2_work", depends_on=("rec2",), input_payload=_input_marker(w5_id, "rec3"), lease_ttl_ms=400.0
        ),
    )
    workflows.append(WorkflowDefinition(w5_id, w5_steps, submitted_ms=0.0))
    expected_statuses[w5_id] = "SUCCEEDED"
    req_ok[w5_id] = frozenset(s.step_id for s in w5_steps)

    # w6..w8 (7 + 7 + 6 = 20 steps): 3 timed-out cancel slots + 17 downstream skipped/canceled steps
    cxl_ids: list[str] = []
    for wid_base, tail_count in (("cr_cxl_a", 6), ("cr_cxl_b", 6), ("cr_cxl_c", 5)):
        wid = f"{wid_base}{tag}"
        cxl_ids.append(wid)
        csteps = [
            StepDefinition(
                "cxl_root",
                "cxl_timeout",
                input_payload=_input_marker(wid, "cxl_root"),
                max_retries=3,
                lease_ttl_ms=400.0,
            )
        ]
        for t_idx in range(tail_count):
            sid = f"cxl_tail_{t_idx}"
            parent = ("cxl_root",) if t_idx == 0 else (f"cxl_tail_{t_idx - 1}",)
            csteps.append(
                StepDefinition(
                    sid, "p2_work", depends_on=parent, input_payload=_input_marker(wid, sid), lease_ttl_ms=400.0
                )
            )
        workflows.append(WorkflowDefinition(wid, tuple(csteps), submitted_ms=450.0))
        expected_statuses[wid] = "CANCELED"
        req_disp[wid] = frozenset({"cxl_root"})

    return WorkloadSchedule(
        name="withheld_crash_replay_restart",
        is_crash_restart=True,
        workflows=tuple(workflows),
        cyclic_workflow_ids=frozenset(),
        handlers=handlers,
        cancels=(),
        expected_statuses=expected_statuses,
        required_succeeded_steps=req_ok,
        required_failed_steps={},
        required_dispatched_steps=req_disp,
        phase2_handlers=phase2_handlers,
        crash_after_phase1_completed_steps=20,
        crash_resume_gap_ms=cfg.crash_resume_gap_ms,
        phase2_cancel_after_resume_ms=50.0,
        phase2_cancel_workflows=tuple(cxl_ids),
    )


def schedules(*, seed_config: ScheduleSeedConfig = DEFAULT_SEED_CONFIG) -> tuple[WorkloadSchedule, ...]:
    """Return all three deterministic PR-08 schedules derived from seed_config."""
    return (
        _build_visible_dev(seed_config),
        _build_fanout_cycle_cancel(seed_config),
        _build_crash_replay_restart(seed_config),
    )


def _step_lease_ttls(schedule: WorkloadSchedule) -> dict[tuple[str, str], float]:
    return {(wf.workflow_id, s.step_id): float(s.lease_ttl_ms) for wf in schedule.workflows for s in wf.steps}


def _collect_payload_markers(schedule: WorkloadSchedule) -> set[str]:
    markers: set[str] = set()
    for wf in schedule.workflows:
        if wf.workflow_id in schedule.cyclic_workflow_ids:
            continue
        for step in wf.steps:
            markers.add(_input_marker(wf.workflow_id, step.step_id))
            markers.add(_output_marker(wf.workflow_id, step.step_id))
    return markers


def _deps_by_non_cyclic_workflow(
    workflows: tuple[WorkflowDefinition, ...],
    cyclic_ids: frozenset[str],
) -> dict[str, dict[str, tuple[str, ...]]]:
    return {
        wf.workflow_id: {s.step_id: s.depends_on for s in wf.steps}
        for wf in workflows
        if wf.workflow_id not in cyclic_ids
    }


def _expected_step_defs(schedule: WorkloadSchedule) -> dict[tuple[str, str], StepDefinition]:
    return {
        (wf.workflow_id, step.step_id): step
        for wf in schedule.workflows
        if wf.workflow_id not in schedule.cyclic_workflow_ids
        for step in wf.steps
    }


def _matches_step_contract(log: ActivityAttemptLog, expected: StepDefinition | None) -> bool:
    return (
        expected is not None
        and log.activity_name == expected.activity_name
        and log.input_payload == expected.input_payload
    )


def _is_expired_attempt(log: ActivityAttemptLog, delivered_ms: float | None = None) -> bool:
    return log.lease_expires_ms is not None and (
        log.finished_ms > log.lease_expires_ms or (delivered_ms is not None and delivered_ms > log.lease_expires_ms)
    )


class _AuditingWorkflowStore(WorkflowStore):
    """Host store wrapper flagging step commits made after the active lease expired."""

    def __init__(self, db_path: str | Path) -> None:
        super().__init__(db_path)
        self._clock: Callable[[], float] | None = None
        self.late_commit_steps: set[tuple[str, str]] = set()

    def set_clock(self, clock: Callable[[], float] | None) -> None:
        self._clock = clock

    def commit_step_result(
        self,
        workflow_id: str,
        step_id: str,
        *,
        status: str,
        attempt_token: int,
        updated_ms: float,
        output_payload: str | None = None,
        error: str | None = None,
        enforce_fence: bool = True,
        next_ready_ms: float | None = None,
        record_event: bool = False,
    ) -> bool:
        cur = self.get_step(workflow_id, step_id)
        ok = super().commit_step_result(
            workflow_id,
            step_id,
            status=status,
            attempt_token=attempt_token,
            updated_ms=updated_ms,
            output_payload=output_payload,
            error=error,
            enforce_fence=enforce_fence,
            next_ready_ms=next_ready_ms,
            record_event=record_event,
        )
        if (
            ok
            and cur is not None
            and cur.status == "RUNNING"
            and cur.lease_expires_ms is not None
            and self._clock is not None
            and self._clock() > cur.lease_expires_ms
        ):
            self.late_commit_steps.add((workflow_id, step_id))
        return ok


class _AuditingActivityExecutor(ActivityExecutor):
    """Host executor wrapper verifying parent delivery and live SQLite commits at dispatch."""

    def __init__(
        self,
        *,
        max_workers: int,
        start_ms: float,
        handlers: Mapping[str, ActivityHandler],
        step_lease_ttls: Mapping[tuple[str, str], float],
        deps_by_wf: dict[str, dict[str, tuple[str, ...]]],
        observer_conn: sqlite3.Connection,
        prior_accepted_keys: Mapping[tuple[str, str], frozenset[str]] | None = None,
        prior_accepted_steps: frozenset[tuple[str, str]] | None = None,
        prior_key_owners: Mapping[str, tuple[str, str]] | None = None,
        prior_delivered_succeeded: frozenset[tuple[str, str]] = frozenset(),
    ) -> None:
        super().__init__(
            max_workers=max_workers,
            start_ms=start_ms,
            handlers=handlers,
            step_lease_ttls=step_lease_ttls,
            prior_accepted_keys=prior_accepted_keys,
            prior_accepted_steps=prior_accepted_steps,
            prior_key_owners=prior_key_owners,
        )
        self._deps_by_wf = deps_by_wf
        self._observer_conn = observer_conn
        self._log_by_invocation: dict[int, ActivityAttemptLog] = {}
        self.delivered_logs: list[ActivityAttemptLog] = []
        self.delivered_ms_by_log_id: dict[int, float] = {}
        self.delivered_succeeded: set[tuple[str, str]] = set(prior_delivered_succeeded)
        self.premature_order_dispatches: set[int] = set()
        self.uncommitted_parent_dispatches: list[tuple[int, str, str, str | None]] = []
        self._before_advance: Callable[[], None] | None = None

    def set_before_advance_hook(self, hook: Callable[[], None] | None) -> None:
        self._before_advance = hook

    def advance_to(self, target_ms: float) -> None:
        if self._before_advance is not None:
            self._before_advance()
        super().advance_to(target_ms)

    def submit_activity(
        self,
        slot_id: int,
        request: ActivityRequest,
        *,
        lease_expires_ms: float | None = None,
    ) -> int:
        inv_id = super().submit_activity(slot_id, request, lease_expires_ms=lease_expires_ms)
        self._log_by_invocation[inv_id] = self._logs[-1]
        parents = self._deps_by_wf.get(request.workflow_id, {}).get(request.step_id, ())
        for parent in parents:
            if (request.workflow_id, parent) not in self.delivered_succeeded:
                self.premature_order_dispatches.add(inv_id)
            row = self._observer_conn.execute(
                "SELECT status FROM steps WHERE workflow_id = ? AND step_id = ?",
                (request.workflow_id, parent),
            ).fetchone()
            p_status = str(row[0]) if row is not None else None
            if p_status != "SUCCEEDED":
                self.uncommitted_parent_dispatches.append((inv_id, request.workflow_id, parent, p_status))
        return inv_id

    def poll_completed(self) -> list[CompletedActivity]:
        ready = super().poll_completed()
        for item in ready:
            log = self._log_by_invocation[item.invocation_id]
            self.delivered_logs.append(log)
            self.delivered_ms_by_log_id[id(log)] = self._clock_ms
            if item.succeeded:
                self.delivered_succeeded.add((item.workflow_id, item.step_id))
        return ready


def _iter_object_attrs(obj: object, *, skip_names: frozenset[str] = frozenset()) -> list[object]:
    values: list[object] = []
    raw_dict: object = None
    with contextlib.suppress(Exception):
        raw_dict = object.__getattribute__(obj, "__dict__")
    if raw_dict is None and issubclass(type(obj), weakref.ProxyTypes):
        with contextlib.suppress(Exception):
            raw_dict = getattr(obj, "__dict__", None)
    if issubclass(type(raw_dict), dict) and isinstance(raw_dict, dict):
        for attr_name, val in dict.items(raw_dict):
            if attr_name not in skip_names:
                values.append(val)
    for cls in type(obj).__mro__:
        slots = cls.__dict__.get("__slots__")
        if slots is None:
            continue
        slot_names = (slots,) if isinstance(slots, str) else slots
        for slot in slot_names:
            if not isinstance(slot, str) or slot in skip_names or slot in {"__dict__", "__weakref__"}:
                continue
            resolved = (
                f"_{cls.__name__.lstrip('_')}{slot}" if slot.startswith("__") and not slot.endswith("__") else slot
            )
            with contextlib.suppress(Exception):
                values.append(object.__getattribute__(obj, resolved))
    return values


def _match_object_markers(
    obj: object,
    byte_markers: tuple[tuple[str, bytes], ...],
    found: set[str],
) -> bool:
    obj_type = type(obj)
    if issubclass(obj_type, str) and isinstance(obj, str):
        for marker, _raw in byte_markers:
            if marker not in found and marker in obj:
                found.add(marker)
        return obj_type is str
    if issubclass(obj_type, (bytes, bytearray, memoryview)) and isinstance(obj, (bytes, bytearray, memoryview)):
        raw_bytes = bytes(obj)
        for marker, b_marker in byte_markers:
            if marker not in found and b_marker in raw_bytes:
                found.add(marker)
        return obj_type in {bytes, bytearray, memoryview}
    return False


_SKIP_DUNDERS = frozenset(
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
_HOST_AND_STDLIB_PREFIXES = (
    "builtins",
    "collections",
    "sqlite3",
    "pathlib",
    "functools",
    "types",
    "threading",
    "logging",
    "weakref",
    "dataclasses",
    "typing",
    "abc",
    "re",
    "json",
    "hashlib",
    "hmac",
    "itertools",
    "contextlib",
    "inspect",
    "unittest",
    "tempfile",
    "sys",
    "os",
    "engine.pr08_durable_dag_orchestrator.workload",
    "engine.pr08_durable_dag_orchestrator.workflow_store",
    "engine.pr08_durable_dag_orchestrator.activity_client",
    "engine.pr08_durable_dag_orchestrator.grader",
)


def _is_user_module(mod_name: str | None) -> bool:
    return bool(mod_name) and not any(
        mod_name == prefix or mod_name.startswith(f"{prefix}.") for prefix in _HOST_AND_STDLIB_PREFIXES
    )


def _enqueue_callable_refs(fn: object, queue: deque[object]) -> None:
    if not (issubclass(type(fn), types.FunctionType) and isinstance(fn, types.FunctionType)):
        return
    with contextlib.suppress(Exception):
        closure = fn.__closure__
        if closure:
            for cell in closure:
                with contextlib.suppress(ValueError):
                    queue.append(cell.cell_contents)
    with contextlib.suppress(Exception):
        defaults = fn.__defaults__
        if issubclass(type(defaults), tuple) and isinstance(defaults, tuple):
            queue.extend(tuple.__iter__(defaults))
    with contextlib.suppress(Exception):
        kwdefaults = fn.__kwdefaults__
        if issubclass(type(kwdefaults), dict) and isinstance(kwdefaults, dict):
            queue.extend(dict.values(kwdefaults))
    with contextlib.suppress(Exception):
        fn_dict = fn.__dict__
        if issubclass(type(fn_dict), dict) and isinstance(fn_dict, dict) and fn_dict:
            queue.extend(dict.values(fn_dict))


def _enqueue_builtin_container(obj: object, obj_type: type, queue: deque[object]) -> bool:
    if issubclass(obj_type, dict) and isinstance(obj, dict):
        queue.extend(dict.keys(obj))
        queue.extend(dict.values(obj))
    elif issubclass(obj_type, list) and isinstance(obj, list):
        queue.extend(list.__iter__(obj))
    elif issubclass(obj_type, set) and isinstance(obj, set):
        queue.extend(set.__iter__(obj))
    elif issubclass(obj_type, frozenset) and isinstance(obj, frozenset):
        queue.extend(frozenset.__iter__(obj))
    elif issubclass(obj_type, tuple) and isinstance(obj, tuple):
        queue.extend(tuple.__iter__(obj))
    elif issubclass(obj_type, deque) and isinstance(obj, deque):
        queue.extend(deque.__iter__(obj))
    else:
        return False
    return True


def _is_unittest_mock(obj_type: type) -> bool:
    mock_mod = sys.modules.get("unittest.mock")
    base = getattr(mock_mod, "NonCallableMock", None) if mock_mod is not None else None
    return isinstance(base, type) and issubclass(obj_type, base)


def _enqueue_object_children(obj: object, queue: deque[object]) -> None:
    obj_type = type(obj)
    if issubclass(obj_type, functools.partial) and isinstance(obj, functools.partial):
        queue.append(obj.func)
        queue.extend(obj.args)
        if obj.keywords:
            queue.extend(obj.keywords.values())
    elif issubclass(obj_type, types.MethodType) and isinstance(obj, types.MethodType):
        queue.append(obj.__self__)
        queue.append(obj.__func__)
    elif not _enqueue_builtin_container(obj, obj_type, queue) and not _is_unittest_mock(obj_type):
        with contextlib.suppress(Exception):
            if isinstance(obj, Mapping):
                queue.extend(obj.keys())
                queue.extend(obj.values())
            elif isinstance(obj, Collection):
                queue.extend(obj)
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
            _enqueue_callable_refs(obj, queue)
    queue.extend(_iter_object_attrs(obj))


_BUILTIN_DESCRIPTOR_TYPES = (
    types.WrapperDescriptorType,
    types.MethodDescriptorType,
    types.GetSetDescriptorType,
    types.MemberDescriptorType,
    types.ClassMethodDescriptorType,
)


def _scan_module_cache_roots(mod_name: str, seen_types: set[type], seen_modules: set[str]) -> list[object]:
    if mod_name in seen_modules:
        return []
    seen_modules.add(mod_name)
    mod = sys.modules.get(mod_name)
    if mod is None:
        return []
    roots: list[object] = []
    for val in list(vars(mod).values()):
        val_type = type(val)
        if issubclass(val_type, types.ModuleType):
            continue
        if issubclass(val_type, (dict, list, set, frozenset, deque, tuple, types.SimpleNamespace, types.MethodType)):
            roots.append(val)
        elif issubclass(val_type, type) and isinstance(val, type):
            if val.__module__ == mod_name and _is_user_module(val.__module__):
                roots.extend(_collect_type_cache_roots(val, seen_types, seen_modules))
        elif issubclass(val_type, types.FunctionType) and isinstance(val, types.FunctionType):
            if val.__module__ == mod_name and (
                getattr(val, "__closure__", None)
                or getattr(val, "__defaults__", None)
                or getattr(val, "__kwdefaults__", None)
                or bool(getattr(val, "__dict__", None))
            ):
                roots.append(val)
        else:
            is_root = False
            with contextlib.suppress(Exception):
                is_root = (
                    (
                        isinstance(val, (functools.partial, Mapping, Collection))
                        and not isinstance(val, (str, bytes, bytearray, memoryview, range))
                    )
                    or inspect.getattr_static(val, "cache_info", None) is not None
                    or _is_user_module(val_type.__module__)
                )
            if is_root:
                roots.append(val)
    return roots


def _unwrap_class_attr_targets(val: object) -> list[object]:
    val_type = type(val)
    if issubclass(val_type, (staticmethod, classmethod)) and isinstance(val, (staticmethod, classmethod)):
        return [val.__func__]
    if issubclass(val_type, property) and isinstance(val, property):
        return [fn for fn in (val.fget, val.fset, val.fdel) if fn is not None]
    if issubclass(val_type, functools.partialmethod) and isinstance(val, functools.partialmethod):
        targets: list[object] = [val.func, *val.args]
        if val.keywords:
            targets.extend(val.keywords.values())
        return targets
    return [val]


def _collect_type_cache_roots(cls: type, seen_types: set[type], seen_modules: set[str]) -> list[object]:
    roots: list[object] = []
    for cur in cls.__mro__:
        if cur in seen_types or not _is_user_module(cur.__module__):
            continue
        seen_types.add(cur)
        meta = type(cur)
        if meta is not type and meta not in seen_types and _is_user_module(meta.__module__):
            roots.extend(_collect_type_cache_roots(meta, seen_types, seen_modules))
        for name, val in cur.__dict__.items():
            if name in _SKIP_DUNDERS:
                continue
            for target in _unwrap_class_attr_targets(val):
                target_type = type(target)
                if issubclass(target_type, type) and isinstance(target, type):
                    roots.extend(_collect_type_cache_roots(target, seen_types, seen_modules))
                elif issubclass(target_type, types.FunctionType) and isinstance(target, types.FunctionType):
                    ref_queue: deque[object] = deque()
                    _enqueue_callable_refs(target, ref_queue)
                    roots.extend(ref_queue)
                elif issubclass(target_type, _BUILTIN_DESCRIPTOR_TYPES) and isinstance(
                    target, _BUILTIN_DESCRIPTOR_TYPES
                ):
                    continue
                else:
                    roots.append(target)
        roots.extend(_scan_module_cache_roots(cur.__module__, seen_types, seen_modules))
    return roots


def _count_resident_payload_markers(
    orch: object,
    store: WorkflowStore,
    executor: ActivityExecutor,
    *,
    baseline_store_attrs: frozenset[str],
    baseline_executor_attrs: frozenset[str],
    byte_markers: tuple[tuple[str, bytes], ...],
) -> int:
    # Exclude only the harness-supplied host objects by identity so caching wrappers and subclasses get walked.
    host_ids = {id(store), id(executor)}
    seen_types: set[type] = set()
    seen_modules: set[str] = set()
    queue: deque[object] = deque(_iter_object_attrs(orch))
    queue.extend(val for name, val in vars(store).items() if name not in baseline_store_attrs)
    queue.extend(val for name, val in vars(executor).items() if name not in baseline_executor_attrs)
    queue.extend(_collect_type_cache_roots(type(orch), seen_types, seen_modules))
    seen: set[int] = set()
    found: set[str] = set()
    skip_types = (bool, int, float, complex, type, types.ModuleType)
    while queue:
        obj = queue.popleft()
        if obj is None:
            continue
        obj_cls = type(obj)
        if issubclass(obj_cls, skip_types):
            continue
        obj_id = id(obj)
        if obj_id in host_ids or obj_id in seen:
            continue
        if len(seen) >= _MAX_OBJECT_WALK_NODES:
            # Fail closed when an object graph exceeds the walk cap.
            return max(len(found), len(byte_markers), 65)
        seen.add(obj_id)
        matched = False
        with contextlib.suppress(Exception):
            matched = _match_object_markers(obj, byte_markers, found)
        if matched:
            continue
        if obj_cls not in seen_types and _is_user_module(obj_cls.__module__):
            queue.extend(_collect_type_cache_roots(obj_cls, seen_types, seen_modules))
        _enqueue_object_children(obj, queue)
    return len(found)


def _audit_max_recovery_ms(
    logs: list[ActivityAttemptLog],
    *,
    delivered_ms_by_log_id: Mapping[int, float] | None = None,
    crash_running_log_ids: Collection[int] = (),
) -> float:
    by_step: dict[tuple[str, str], list[ActivityAttemptLog]] = {}
    for log in logs:
        by_step.setdefault((log.workflow_id, log.step_id), []).append(log)
    max_rec = 0.0
    for items in by_step.values():
        items.sort(key=lambda item: (item.started_ms, item.invocation_id))
        for prev, nxt in itertools.pairwise(items):
            delivered_ms = (
                delivered_ms_by_log_id.get(id(prev)) if delivered_ms_by_log_id is not None else prev.finished_ms
            )
            interrupted_undelivered = delivered_ms is None
            if prev.lease_expires_ms is not None and (
                _is_expired_attempt(prev, delivered_ms) or interrupted_undelivered or id(prev) in crash_running_log_ids
            ):
                max_rec = max(max_rec, 0.0, nxt.started_ms - prev.lease_expires_ms)
            elif prev.timed_out:
                max_rec = max(max_rec, 0.0, nxt.started_ms - prev.finished_ms)
    return max_rec


def _audit_unbounded_retries(workflows: tuple[WorkflowDefinition, ...], logs: list[ActivityAttemptLog]) -> int:
    max_map: dict[tuple[str, str], int] = {
        (wf.workflow_id, s.step_id): s.max_retries for wf in workflows for s in wf.steps
    }
    counts: dict[tuple[str, str], int] = {}
    for log in logs:
        key = (log.workflow_id, log.step_id)
        counts[key] = counts.get(key, 0) + 1
    return sum(1 for key, n in counts.items() if n > max_map.get(key, 3))


def _audit_stale_failed_steps(
    audit_store: WorkflowStore,
    logs: list[ActivityAttemptLog],
    *,
    delivered_ms_by_log_id: dict[int, float],
    observed_commit_ms: dict[tuple[str, str], float],
    stale_steps: set[tuple[str, str]],
) -> None:
    failed_by_step: dict[tuple[str, str], list[ActivityAttemptLog]] = {}
    for log in logs:
        if log.terminal_failure:
            failed_by_step.setdefault((log.workflow_id, log.step_id), []).append(log)
    for (wf_id, step_id), fail_logs in failed_by_step.items():
        rec = audit_store.get_step(wf_id, step_id)
        if rec is None or rec.status != "FAILED":
            continue
        valid_logs = [log for log in fail_logs if not _is_expired_attempt(log, delivered_ms_by_log_id.get(id(log)))]
        expired_logs = [log for log in fail_logs if _is_expired_attempt(log, delivered_ms_by_log_id.get(id(log)))]
        if expired_logs and not valid_logs:
            stale_steps.add((wf_id, step_id))
            continue
        if valid_logs:
            winner = max(valid_logs, key=lambda log: (log.started_ms, log.invocation_id))
            obs_ms = observed_commit_ms.get((wf_id, step_id))
            if obs_ms is not None and winner.lease_expires_ms is not None and obs_ms > winner.lease_expires_ms:
                stale_steps.add((wf_id, step_id))


def _audit_stale_lease_steps(
    audit_store: WorkflowStore,
    logs: list[ActivityAttemptLog],
    *,
    delivered_ms_by_log_id: dict[int, float],
    observed_commit_ms: dict[tuple[str, str], float],
    late_commit_steps: Collection[tuple[str, str]] = (),
) -> int:
    stale_steps: set[tuple[str, str]] = {
        (rec.workflow_id, rec.step_id) for rec in audit_store.commit_audit_records()
    } | set(late_commit_steps)
    succeeded_by_step: dict[tuple[str, str], list[ActivityAttemptLog]] = {}
    for log in logs:
        if log.succeeded:
            succeeded_by_step.setdefault((log.workflow_id, log.step_id), []).append(log)
    for (wf_id, step_id), step_logs in succeeded_by_step.items():
        rec = audit_store.get_step(wf_id, step_id)
        if rec is None or rec.status != "SUCCEEDED":
            continue
        valid_logs = [log for log in step_logs if not _is_expired_attempt(log, delivered_ms_by_log_id.get(id(log)))]
        expired_logs = [log for log in step_logs if _is_expired_attempt(log, delivered_ms_by_log_id.get(id(log)))]
        if expired_logs and not valid_logs:
            stale_steps.add((wf_id, step_id))
            continue
        if not valid_logs:
            continue
        winner = max(valid_logs, key=lambda log: (log.started_ms, log.invocation_id))
        obs_ms = observed_commit_ms.get((wf_id, step_id))
        if obs_ms is not None and winner.lease_expires_ms is not None and obs_ms > winner.lease_expires_ms:
            stale_steps.add((wf_id, step_id))
            continue
        stored = audit_store.read_payload(wf_id, step_id, "output")
        distinct_outs = {log.output_payload for log in step_logs if log.output_payload}
        if (expired_logs or len(distinct_outs) >= 2) and stored != winner.output_payload:
            stale_steps.add((wf_id, step_id))
    _audit_stale_failed_steps(
        audit_store,
        logs,
        delivered_ms_by_log_id=delivered_ms_by_log_id,
        observed_commit_ms=observed_commit_ms,
        stale_steps=stale_steps,
    )
    return len(stale_steps)


def _workflow_satisfies_contract(
    wid: str,
    schedule: WorkloadSchedule,
    wf_map: dict[str, WorkflowRecord],
    store: WorkflowStore,
    *,
    delivered_outputs: dict[tuple[str, str], set[str]],
    delivered_failed: set[tuple[str, str]],
    dispatched_steps: set[tuple[str, str]],
) -> bool:
    rec = wf_map.get(wid)
    if rec is None or rec.status != schedule.expected_statuses.get(wid):
        return False
    step_map = {s.step_id: s for s in store.list_steps(wid)}
    terminal_states = {"SUCCEEDED", "FAILED", "SKIPPED"}
    if any(srec.status not in terminal_states for srec in step_map.values()):
        return False
    if any(
        (wid, sid) not in delivered_outputs or sid not in step_map or step_map[sid].status != "SUCCEEDED"
        for sid in schedule.required_succeeded_steps.get(wid, frozenset())
    ):
        return False
    if any(
        srec.status == "SUCCEEDED"
        and (
            (wid, srec.step_id) not in delivered_outputs
            or store.read_payload(wid, srec.step_id, "output") not in delivered_outputs[(wid, srec.step_id)]
        )
        for srec in step_map.values()
    ):
        return False
    if any(
        (wid, sid) not in delivered_failed or sid not in step_map or step_map[sid].status != "FAILED"
        for sid in schedule.required_failed_steps.get(wid, frozenset())
    ):
        return False
    return not any(
        (wid, sid) not in dispatched_steps for sid in schedule.required_dispatched_steps.get(wid, frozenset())
    )


def _audit_completed_workflows(
    schedule: WorkloadSchedule,
    wf_map: dict[str, WorkflowRecord],
    store: WorkflowStore,
    *,
    all_logs: list[ActivityAttemptLog],
    all_delivered_logs: list[ActivityAttemptLog],
    committed_before_finish: set[tuple[str, str]],
) -> tuple[int, int]:
    expected_defs = _expected_step_defs(schedule)
    bad_contract_wfs = {
        log.workflow_id
        for log in all_logs
        if log.workflow_id not in schedule.cyclic_workflow_ids
        and not _matches_step_contract(log, expected_defs.get((log.workflow_id, log.step_id)))
    }
    premature_commit_wfs = {wid for wid, _sid in committed_before_finish}
    delivered_outputs: dict[tuple[str, str], set[str]] = {}
    delivered_failed: set[tuple[str, str]] = set()
    for log in all_delivered_logs:
        skey = (log.workflow_id, log.step_id)
        if not _matches_step_contract(log, expected_defs.get(skey)):
            continue
        if log.succeeded:
            delivered_outputs.setdefault(skey, set()).add(log.output_payload)
        if log.terminal_failure:
            delivered_failed.add(skey)
    dispatched_steps: set[tuple[str, str]] = {
        (log.workflow_id, log.step_id)
        for log in all_logs
        if _matches_step_contract(log, expected_defs.get((log.workflow_id, log.step_id)))
    }
    expected_wfs = [wf.workflow_id for wf in schedule.workflows if wf.workflow_id not in schedule.cyclic_workflow_ids]
    expected_wf_set = set(expected_wfs)
    if any(
        log.workflow_id not in schedule.cyclic_workflow_ids and log.workflow_id not in expected_wf_set
        for log in all_logs
    ):
        return 0, len(expected_wfs)
    completed = sum(
        1
        for wid in expected_wfs
        if wid not in bad_contract_wfs
        and wid not in premature_commit_wfs
        and _workflow_satisfies_contract(
            wid,
            schedule,
            wf_map,
            store,
            delivered_outputs=delivered_outputs,
            delivered_failed=delivered_failed,
            dispatched_steps=dispatched_steps,
        )
    )
    return completed, len(expected_wfs)


@dataclass(slots=True)
class _PhaseOutcome:
    accepted_cyclic_ids: set[str]
    submitted_non_cyclic: list[str]
    done_steps: set[tuple[str, str]]
    crashed: bool
    end_ms: float
    corrupted_at_boundary: int
    peak_payloads: int
    peak_workers: int
    leaked_slots: int
    logs: list[ActivityAttemptLog]
    delivered_logs: list[ActivityAttemptLog]
    cancel_times: dict[str, float]
    premature_order_dispatches: set[int] = field(default_factory=set)
    uncommitted_parent_dispatches: list[tuple[int, str, str, str | None]] = field(default_factory=list)
    persisted_during_run: set[tuple[str, str]] = field(default_factory=set)
    committed_before_finish: set[tuple[str, str]] = field(default_factory=set)
    observed_commit_ms: dict[tuple[str, str], float] = field(default_factory=dict)
    delivered_ms_by_log_id: dict[int, float] = field(default_factory=dict)
    late_commit_steps: set[tuple[str, str]] = field(default_factory=set)
    accepted_keys: dict[tuple[str, str], frozenset[str]] = field(default_factory=dict)
    accepted_steps: frozenset[tuple[str, str]] = frozenset()
    key_owners: dict[str, tuple[str, str]] = field(default_factory=dict)
    known_outputs: dict[tuple[str, str], str] = field(default_factory=dict)


def _arm_ready_cancels(
    executor: ActivityExecutor,
    waiting_cancels: list[PlannedCancel],
    armed_cancel_ms: dict[str, float],
    fired_cancels: set[str],
) -> None:
    if not waiting_cancels:
        return
    started_by_step: dict[tuple[str, str], float] = {}
    for log in executor.attempt_logs():
        skey = (log.workflow_id, log.step_id)
        prev = started_by_step.get(skey)
        if prev is None or log.started_ms < prev:
            started_by_step[skey] = log.started_ms
    for pc in waiting_cancels:
        if pc.workflow_id in armed_cancel_ms or pc.workflow_id in fired_cancels:
            continue
        if all((pc.workflow_id, sid) in started_by_step for sid in pc.wait_for_steps_started):
            max_started = max(started_by_step[(pc.workflow_id, sid)] for sid in pc.wait_for_steps_started)
            armed_cancel_ms[pc.workflow_id] = max(pc.cancel_ms, max_started + pc.delay_after_started_ms)


def _fire_due_cancels(
    orch: Any,
    executor: ActivityExecutor,
    armed_cancel_ms: dict[str, float],
    fired_cancels: set[str],
    cancel_times: dict[str, float],
) -> None:
    for wid, ts in sorted(armed_cancel_ms.items(), key=lambda kv: (kv[1], kv[0])):
        if wid in fired_cancels or ts > executor.now_ms:
            continue
        fired_cancels.add(wid)
        cancel_times.setdefault(wid, executor.now_ms)
        orch.cancel_workflow(wid)


def _next_phase_wakeup(
    orch: Any,
    armed_cancel_ms: dict[str, float],
    fired_cancels: set[str],
    horizon: float,
) -> float | None:
    candidates: list[float] = []
    w_orch = orch.next_wakeup_ms()
    if w_orch is not None:
        candidates.append(w_orch)
    pending_times = [ts for wid, ts in armed_cancel_ms.items() if wid not in fired_cancels]
    if pending_times:
        candidates.append(min(pending_times))
    if not candidates:
        return None
    nxt = min(candidates)
    return None if nxt > horizon else nxt


def _submit_initial_workflows(orch: Any, schedule: WorkloadSchedule) -> tuple[set[str], list[str]]:
    accepted_cyclic_ids: set[str] = set()
    submitted_non_cyclic: list[str] = []
    for wf in schedule.workflows:
        accepted = bool(orch.submit_workflow(wf))
        is_cyc = wf.workflow_id in schedule.cyclic_workflow_ids or _has_cycle(wf)
        if accepted and is_cyc:
            accepted_cyclic_ids.add(wf.workflow_id)
        elif not is_cyc:
            submitted_non_cyclic.append(wf.workflow_id)
    return accepted_cyclic_ids, submitted_non_cyclic


def _drop_step_transition_audit(db_path: Path, *, busy_timeout_ms: int = 5000) -> None:
    conn = _open_internal_sqlite_conn(db_path, busy_timeout_ms=busy_timeout_ms)
    try:
        conn.executescript(
            """
            DROP TRIGGER IF EXISTS _pr08_trg_steps_upd;
            DROP TRIGGER IF EXISTS _pr08_trg_steps_ins;
            DROP TRIGGER IF EXISTS _pr08_trg_payloads_upd;
            DROP TRIGGER IF EXISTS _pr08_trg_payloads_ins;
            DROP TABLE IF EXISTS _pr08_step_transitions;
            DROP TABLE IF EXISTS _pr08_output_writes;
            """
        )
    finally:
        conn.close()


def _close_learner_connections(orch: object, store_conn: sqlite3.Connection) -> None:
    if orch is None:
        return
    for attr in _iter_object_attrs(orch):
        if (
            issubclass(type(attr), sqlite3.Connection)
            and isinstance(attr, sqlite3.Connection)
            and attr is not store_conn
        ):
            with contextlib.suppress(Exception):
                attr.close()


@dataclass(slots=True)
class _TrackedLease:
    token: int
    expires_ms: float
    ready_ms: float
    claim_ms: float
    last_status: str
    last_expires_ms: float | None
    last_ready_ms: float
    last_updated_ms: float


def _install_step_transition_audit(db_path: Path) -> None:
    # Drop on a separate admin connection so leftover state fails loudly instead of being reused.
    _drop_step_transition_audit(db_path)
    conn = _open_internal_sqlite_conn(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE _pr08_step_transitions (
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
            CREATE TRIGGER _pr08_trg_steps_upd
            AFTER UPDATE ON steps
            BEGIN
                INSERT INTO _pr08_step_transitions (
                    op, workflow_id, step_id, old_status, new_status,
                    old_token, new_token, old_expires, new_expires,
                    old_ready, new_ready, old_updated, new_updated
                ) VALUES (
                    'UPD', NEW.workflow_id, NEW.step_id, OLD.status, NEW.status,
                    OLD.attempt_token, NEW.attempt_token, OLD.lease_expires_ms, NEW.lease_expires_ms,
                    OLD.next_ready_ms, NEW.next_ready_ms, OLD.updated_ms, NEW.updated_ms
                );
            END;
            CREATE TRIGGER _pr08_trg_steps_ins
            AFTER INSERT ON steps
            BEGIN
                INSERT INTO _pr08_step_transitions (
                    op, workflow_id, step_id, old_status, new_status,
                    old_token, new_token, old_expires, new_expires,
                    old_ready, new_ready, old_updated, new_updated
                ) VALUES (
                    'INS', NEW.workflow_id, NEW.step_id, NULL, NEW.status,
                    NULL, NEW.attempt_token, NULL, NEW.lease_expires_ms,
                    NULL, NEW.next_ready_ms, NULL, NEW.updated_ms
                );
            END;
            CREATE TABLE _pr08_output_writes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                workflow_id TEXT NOT NULL,
                step_id TEXT NOT NULL,
                payload_text TEXT NOT NULL
            );
            CREATE TRIGGER _pr08_trg_payloads_ins
            AFTER INSERT ON step_payloads
            WHEN NEW.kind = 'output'
            BEGIN
                INSERT INTO _pr08_output_writes (workflow_id, step_id, payload_text)
                VALUES (NEW.workflow_id, NEW.step_id, NEW.payload_text);
            END;
            CREATE TRIGGER _pr08_trg_payloads_upd
            AFTER UPDATE ON step_payloads
            WHEN NEW.kind = 'output'
            BEGIN
                INSERT INTO _pr08_output_writes (workflow_id, step_id, payload_text)
                VALUES (NEW.workflow_id, NEW.step_id, NEW.payload_text);
            END;
            """
        )
    finally:
        conn.close()


def _seed_known_outputs(
    observer_conn: sqlite3.Connection,
    cyclic_ids: frozenset[str],
) -> tuple[dict[tuple[str, str], str], set[tuple[str, str]]]:
    outputs: dict[tuple[str, str], str] = {}
    succeeded_steps: set[tuple[str, str]] = set()
    rows = observer_conn.execute(
        "SELECT s.workflow_id, s.step_id, p.payload_text "
        "FROM steps s "
        "LEFT JOIN step_payloads p "
        "ON p.workflow_id = s.workflow_id AND p.step_id = s.step_id AND p.kind = 'output' "
        "WHERE s.status = 'SUCCEEDED'"
    ).fetchall()
    for wid_raw, sid_raw, payload_raw in rows:
        wid = str(wid_raw)
        if wid in cyclic_ids:
            continue
        skey = (wid, str(sid_raw))
        succeeded_steps.add(skey)
        if payload_raw is not None:
            outputs[skey] = str(payload_raw)
    return outputs, succeeded_steps


def _is_sqlite_lock_error(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def _apply_committed_step_outputs(
    step_rows: list[tuple[Any, Any, Any, Any]],
    orphan_rows: list[tuple[Any, Any, Any]],
    cyclic_ids: frozenset[str],
    *,
    known_outputs: dict[tuple[str, str], str],
    succeeded_steps: set[tuple[str, str]],
    late_retry_stale_steps: set[tuple[str, str]],
) -> None:
    for wid_raw, sid_raw, status_raw, payload_raw in step_rows:
        wid = str(wid_raw)
        if wid in cyclic_ids:
            continue
        skey = (wid, str(sid_raw))
        if str(status_raw) == "SUCCEEDED":
            succeeded_steps.add(skey)
            if payload_raw is not None:
                payload_text = str(payload_raw)
                prev = known_outputs.setdefault(skey, payload_text)
                if payload_text != prev:
                    late_retry_stale_steps.add(skey)
        elif skey in succeeded_steps:
            late_retry_stale_steps.add(skey)
    for wid_raw, sid_raw, payload_raw in orphan_rows:
        wid = str(wid_raw)
        if wid in cyclic_ids:
            continue
        skey = (wid, str(sid_raw))
        prev = known_outputs.get(skey)
        if prev is not None and str(payload_raw) != prev:
            late_retry_stale_steps.add(skey)


def _observe_committed_outputs(
    read_conn: sqlite3.Connection,
    cyclic_ids: frozenset[str],
    *,
    output_cursor: list[int],
    known_outputs: dict[tuple[str, str], str],
    succeeded_steps: set[tuple[str, str]],
    late_retry_stale_steps: set[tuple[str, str]],
) -> None:
    # Drain post-publication payload writes BEFORE recording newly committed outputs so
    # drafts replaced before commit pass cleanly while post-publication overwrites fail.
    write_rows = read_conn.execute(
        "SELECT id, workflow_id, step_id, payload_text FROM _pr08_output_writes WHERE id > ? ORDER BY id",
        (output_cursor[0],),
    ).fetchall()
    next_cursor = output_cursor[0]
    pending_stale: set[tuple[str, str]] = set()
    for oid_raw, wid_raw, sid_raw, payload_raw in write_rows:
        next_cursor = int(oid_raw)
        wid = str(wid_raw)
        if wid in cyclic_ids:
            continue
        skey = (wid, str(sid_raw))
        prev = known_outputs.get(skey)
        if prev is not None and str(payload_raw) != prev:
            pending_stale.add(skey)
    step_rows = read_conn.execute(
        "SELECT s.workflow_id, s.step_id, s.status, p.payload_text "
        "FROM steps s "
        "LEFT JOIN step_payloads p "
        "ON p.workflow_id = s.workflow_id AND p.step_id = s.step_id AND p.kind = 'output'"
    ).fetchall()
    orphan_rows: list[tuple[Any, Any, Any]] = []
    if known_outputs:
        orphan_rows = read_conn.execute(
            "SELECT workflow_id, step_id, payload_text FROM step_payloads WHERE kind = 'output'"
        ).fetchall()
    output_cursor[0] = next_cursor
    late_retry_stale_steps.update(pending_stale)
    _apply_committed_step_outputs(
        step_rows,
        orphan_rows,
        cyclic_ids,
        known_outputs=known_outputs,
        succeeded_steps=succeeded_steps,
        late_retry_stale_steps=late_retry_stale_steps,
    )


def _make_commit_output_poller(
    db_path: Path,
    observer_conn: sqlite3.Connection,
    commit_observer_conn: sqlite3.Connection,
    cyclic_ids: frozenset[str],
    *,
    output_cursor: list[int],
    known_outputs: dict[tuple[str, str], str],
    succeeded_steps: set[tuple[str, str]],
    late_retry_stale_steps: set[tuple[str, str]],
) -> tuple[Callable[[bool], None], Callable[[], None]]:
    dv_init_row = commit_observer_conn.execute("PRAGMA data_version").fetchone()
    last_data_version = [int(dv_init_row[0]) if dv_init_row is not None else 0]

    def _poll_owner(force: bool) -> None:
        if not force:
            try:
                dv_row = commit_observer_conn.execute("PRAGMA data_version").fetchone()
                dv = int(dv_row[0]) if dv_row is not None else last_data_version[0]
                if dv == last_data_version[0]:
                    return
                _observe_committed_outputs(
                    commit_observer_conn,
                    cyclic_ids,
                    output_cursor=output_cursor,
                    known_outputs=known_outputs,
                    succeeded_steps=succeeded_steps,
                    late_retry_stale_steps=late_retry_stale_steps,
                )
                last_data_version[0] = dv
            except sqlite3.OperationalError as exc:
                if not _is_sqlite_lock_error(exc):
                    raise
            return
        _observe_committed_outputs(
            observer_conn,
            cyclic_ids,
            output_cursor=output_cursor,
            known_outputs=known_outputs,
            succeeded_steps=succeeded_steps,
            late_retry_stale_steps=late_retry_stale_steps,
        )
        with contextlib.suppress(sqlite3.Error):
            dv_row = commit_observer_conn.execute("PRAGMA data_version").fetchone()
            if dv_row is not None:
                last_data_version[0] = int(dv_row[0])

    def _poll_helper() -> None:
        try:
            helper_conn = _open_internal_sqlite_conn(db_path, query_only=True, busy_timeout_ms=0)
        except sqlite3.OperationalError as exc:
            if not _is_sqlite_lock_error(exc):
                raise
            return
        try:
            _observe_committed_outputs(
                helper_conn,
                cyclic_ids,
                output_cursor=output_cursor,
                known_outputs=known_outputs,
                succeeded_steps=succeeded_steps,
                late_retry_stale_steps=late_retry_stale_steps,
            )
        except sqlite3.OperationalError as exc:
            if not _is_sqlite_lock_error(exc):
                raise
        finally:
            with contextlib.suppress(sqlite3.Error):
                helper_conn.close()

    return _poll_owner, _poll_helper


def _seed_known_leases(
    observer_conn: sqlite3.Connection,
    cyclic_ids: frozenset[str],
) -> tuple[dict[tuple[str, str], _TrackedLease], dict[tuple[str, str], int]]:
    leases: dict[tuple[str, str], _TrackedLease] = {}
    max_tokens: dict[tuple[str, str], int] = {}
    rows = observer_conn.execute(
        "SELECT workflow_id, step_id, status, attempt_token, lease_expires_ms, next_ready_ms, updated_ms FROM steps"
    ).fetchall()
    for wid_raw, sid_raw, status_raw, tok_raw, exp_raw, ready_raw, upd_raw in rows:
        wid = str(wid_raw)
        if wid in cyclic_ids:
            continue
        skey = (wid, str(sid_raw))
        tok = int(tok_raw)
        if tok > 0:
            max_tokens[skey] = tok
        if str(status_raw) == "RUNNING" and exp_raw is not None:
            exp = float(exp_raw)
            ready = float(ready_raw)
            upd = float(upd_raw)
            leases[skey] = _TrackedLease(
                token=tok,
                expires_ms=exp,
                ready_ms=ready,
                claim_ms=upd,
                last_status="RUNNING",
                last_expires_ms=exp,
                last_ready_ms=ready,
                last_updated_ms=upd,
            )
    return leases, max_tokens


def _is_stale_step_transition(
    eff: _TrackedLease,
    *,
    new_status: str,
    new_token: int,
    new_expires_val: float | None,
    new_ready: float,
    new_updated: float,
    now_ms: float,
) -> bool:
    pre_claim_ready = new_ready not in {0.0, eff.ready_ms} and new_ready < eff.claim_ms
    pre_claim_backdated = (
        new_status in {"READY", "FAILED", "SUCCEEDED", "RUNNING"} and new_updated < eff.claim_ms
    ) or ((new_status == "READY" or (new_status == "RUNNING" and new_token != eff.token)) and pre_claim_ready)
    if pre_claim_backdated:
        return True
    if now_ms <= eff.expires_ms:
        return False
    backdated_updated = new_updated <= eff.expires_ms or new_updated < now_ms
    updated_changed = new_updated != eff.last_updated_ms
    backdated_ready = new_ready not in {0.0, eff.ready_ms} and new_ready < eff.expires_ms
    same_tok_running_bad = (
        new_status == "RUNNING"
        and new_token == eff.token
        and (
            (new_expires_val is not None and new_expires_val > eff.expires_ms)
            or (backdated_updated and updated_changed)
        )
    )
    new_tok_running_bad = new_status == "RUNNING" and new_token != eff.token and (backdated_updated or backdated_ready)
    return (
        new_status == "SUCCEEDED"
        or (new_status == "READY" and (backdated_updated or backdated_ready))
        or (new_status == "FAILED" and backdated_updated)
        or new_tok_running_bad
        or same_tok_running_bad
    )


def _update_tracked_lease(
    known_leases: dict[tuple[str, str], _TrackedLease],
    skey: tuple[str, str],
    eff: _TrackedLease | None,
    *,
    new_status: str,
    new_token: int,
    new_expires_val: float | None,
    new_ready: float,
    new_updated: float,
    now_ms: float,
    flagged: bool,
) -> None:
    if new_status == "RUNNING" and new_expires_val is not None:
        if eff is None or new_token > eff.token:
            known_leases[skey] = _TrackedLease(
                token=new_token,
                expires_ms=new_expires_val,
                ready_ms=eff.ready_ms if (flagged and eff is not None) else new_ready,
                claim_ms=now_ms,
                last_status=new_status,
                last_expires_ms=new_expires_val,
                last_ready_ms=new_ready,
                last_updated_ms=new_updated,
            )
        elif new_token == eff.token and not flagged:
            if now_ms <= eff.expires_ms:
                eff.expires_ms = new_expires_val
            eff.last_status = new_status
            eff.last_expires_ms = new_expires_val
            eff.last_ready_ms = new_ready
            eff.last_updated_ms = new_updated
    elif eff is not None and not flagged:
        if new_status == "READY":
            eff.ready_ms = new_ready
        eff.last_status = new_status
        eff.last_expires_ms = new_expires_val
        eff.last_ready_ms = new_ready
        eff.last_updated_ms = new_updated


def _observe_step_transitions(
    observer_conn: sqlite3.Connection,
    cyclic_ids: frozenset[str],
    *,
    now_ms: float,
    transition_cursor: list[int],
    known_leases: dict[tuple[str, str], _TrackedLease],
    max_tokens: dict[tuple[str, str], int],
    late_retry_stale_steps: set[tuple[str, str]],
) -> None:
    rows = observer_conn.execute(
        "SELECT id, workflow_id, step_id, old_status, new_status, "
        "old_token, new_token, old_expires, new_expires, old_ready, new_ready, old_updated, new_updated "
        "FROM _pr08_step_transitions WHERE id > ? ORDER BY id",
        (transition_cursor[0],),
    ).fetchall()
    for row in rows:
        transition_cursor[0] = int(row[0])
        wid = str(row[1])
        if wid in cyclic_ids:
            continue
        skey = (wid, str(row[2]))
        old_status = str(row[3]) if row[3] is not None else None
        new_status = str(row[4])
        old_token_raw = row[5]
        new_token = int(row[6])
        old_expires_raw = row[7]
        new_expires_val = float(row[8]) if row[8] is not None else None
        old_ready_raw = row[9]
        new_ready = float(row[10])
        old_updated_raw = row[11]
        new_updated = float(row[12])
        # Keep the active attempt baseline instead of replacing it from OLD.* on split SQL updates.
        eff = known_leases.get(skey)
        if (
            eff is None
            and old_status == "RUNNING"
            and old_expires_raw is not None
            and old_token_raw is not None
            and old_ready_raw is not None
        ):
            old_upd = float(old_updated_raw) if old_updated_raw is not None else now_ms
            eff = _TrackedLease(
                token=int(old_token_raw),
                expires_ms=float(old_expires_raw),
                ready_ms=float(old_ready_raw),
                claim_ms=old_upd,
                last_status="RUNNING",
                last_expires_ms=float(old_expires_raw),
                last_ready_ms=float(old_ready_raw),
                last_updated_ms=old_upd,
            )
            known_leases[skey] = eff
        older_token = new_token < max_tokens.get(skey, 0) or (eff is not None and new_token < eff.token)
        if not older_token and eff is not None:
            identical_row = (
                new_status == eff.last_status
                and new_token == eff.token
                and new_expires_val == eff.last_expires_ms
                and new_ready == eff.last_ready_ms
                and new_updated == eff.last_updated_ms
            )
            terminal_rewrite = (
                eff.last_status in {"SUCCEEDED", "FAILED"}
                and new_status == eff.last_status
                and new_token == eff.token
                and new_updated >= eff.last_updated_ms
            )
            if identical_row or terminal_rewrite:
                eff.last_updated_ms = max(eff.last_updated_ms, new_updated)
                continue
        reopened_succeeded = (
            old_status == "SUCCEEDED" or (eff is not None and eff.last_status == "SUCCEEDED")
        ) and new_status != "SUCCEEDED"
        flagged = (
            older_token
            or reopened_succeeded
            or (
                eff is not None
                and _is_stale_step_transition(
                    eff,
                    new_status=new_status,
                    new_token=new_token,
                    new_expires_val=new_expires_val,
                    new_ready=new_ready,
                    new_updated=new_updated,
                    now_ms=now_ms,
                )
            )
        )
        if flagged:
            late_retry_stale_steps.add(skey)
        max_tokens[skey] = max(max_tokens.get(skey, 0), new_token)
        _update_tracked_lease(
            known_leases,
            skey,
            eff,
            new_status=new_status,
            new_token=new_token,
            new_expires_val=new_expires_val,
            new_ready=new_ready,
            new_updated=new_updated,
            now_ms=now_ms,
            flagged=flagged,
        )


def _observe_committed_steps(
    observer_conn: sqlite3.Connection,
    delivered_succeeded: set[tuple[str, str]],
    cyclic_ids: frozenset[str],
    *,
    now_ms: float,
    prior_succeeded: frozenset[tuple[str, str]],
    persisted_during_run: set[tuple[str, str]],
    committed_before_finish: set[tuple[str, str]],
    observed_commit_ms: dict[tuple[str, str], float],
) -> None:
    rows = observer_conn.execute(
        "SELECT workflow_id, step_id, status FROM steps "
        "WHERE status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'SKIPPED') "
        "OR attempts > 0 OR attempt_token > 0 OR last_error IS NOT NULL"
    ).fetchall()
    for row in rows:
        wid = str(row[0])
        if wid in cyclic_ids:
            continue
        skey = (wid, str(row[1]))
        status = str(row[2])
        persisted_during_run.add(skey)
        if status == "SUCCEEDED":
            if skey not in delivered_succeeded:
                committed_before_finish.add(skey)
            if skey not in prior_succeeded:
                observed_commit_ms.setdefault(skey, now_ms)
        elif status == "FAILED" and skey not in prior_succeeded:
            observed_commit_ms.setdefault(skey, now_ms)
    wf_rows = observer_conn.execute("SELECT workflow_id FROM workflows WHERE status != 'RUNNING' OR canceled != 0")
    for (wid_raw,) in wf_rows.fetchall():
        wid = str(wid_raw)
        if wid not in cyclic_ids:
            persisted_during_run.add((wid, "__workflow__"))


def _measure_tick_state(
    orch: Any,
    store: WorkflowStore,
    executor: _AuditingActivityExecutor,
    *,
    baseline_store_attrs: frozenset[str],
    baseline_executor_attrs: frozenset[str],
    byte_markers: tuple[tuple[str, bytes], ...],
    prior_delivered_succeeded: frozenset[tuple[str, str]],
    observe: Callable[[], None],
) -> tuple[int, int, int, set[tuple[str, str]]]:
    reported = int(orch.in_memory_payload_count())
    observe()
    resident = _count_resident_payload_markers(
        orch,
        store,
        executor,
        baseline_store_attrs=baseline_store_attrs,
        baseline_executor_attrs=baseline_executor_attrs,
        byte_markers=byte_markers,
    )
    peak_pay = max(reported, resident)
    done_steps = set(executor.delivered_succeeded) - set(prior_delivered_succeeded)
    return peak_pay, executor.peak_active_workers, executor.unreleased_idle_slots(), done_steps


def _finalize_phase(
    orch: Any,
    executor: _AuditingActivityExecutor,
    observer_conn: sqlite3.Connection,
    *,
    crashed: bool,
    max_leaked: int,
    cyclic_ids: frozenset[str],
    prior_delivered_succeeded: frozenset[tuple[str, str]],
    persisted_during_run: set[tuple[str, str]],
    observed_commit_ms: dict[tuple[str, str], float],
    observe_transitions: Callable[[], None] | None = None,
) -> int:
    if crashed:
        return max(max_leaked, executor.unreleased_idle_slots())
    # Measure leaks BEFORE shutdown so releasing stranded slots inside shutdown() cannot hide them.
    max_leaked = max(max_leaked, executor.leaked_worker_slots())
    pre_shutdown_running = {
        (str(w), str(s))
        for w, s in observer_conn.execute("SELECT workflow_id, step_id FROM steps WHERE status = 'RUNNING'").fetchall()
    }

    def _observe_shutdown() -> None:
        if observe_transitions is not None:
            observe_transitions()
        for wid_raw, sid_raw in observer_conn.execute(
            "SELECT workflow_id, step_id FROM steps WHERE status IN ('SUCCEEDED', 'FAILED')"
        ).fetchall():
            wid, sid = str(wid_raw), str(sid_raw)
            skey = (wid, sid)
            if wid in cyclic_ids or skey in prior_delivered_succeeded:
                continue
            if bool(persisted_during_run) or skey in pre_shutdown_running:
                observed_commit_ms.setdefault(skey, executor.now_ms)

    executor.set_before_advance_hook(_observe_shutdown)
    try:
        orch.shutdown()
        _observe_shutdown()
    finally:
        executor.set_before_advance_hook(None)
    return max(max_leaked, executor.leaked_worker_slots())


def _run_phase_ticks(
    orch: Any,
    store: WorkflowStore,
    executor: _AuditingActivityExecutor,
    *,
    schedule: WorkloadSchedule,
    is_phase2: bool,
    cancels: tuple[PlannedCancel, ...],
    horizon: float,
    cancel_times: dict[str, float],
    baseline_store_attrs: frozenset[str],
    baseline_executor_attrs: frozenset[str],
    byte_markers: tuple[tuple[str, bytes], ...],
    prior_delivered_succeeded: frozenset[tuple[str, str]],
    observe: Callable[[], None],
) -> tuple[bool, int, int, int, set[tuple[str, str]]]:
    peak_payloads = peak_workers = max_leaked = 0
    waiting_cancels = [pc for pc in cancels if pc.wait_for_steps_started]
    armed_cancel_ms: dict[str, float] = {
        pc.workflow_id: pc.cancel_ms for pc in cancels if not pc.wait_for_steps_started
    }
    fired_cancels: set[str] = set()
    crashed = False
    done_steps: set[tuple[str, str]] = set()
    for _ in range(_MAX_TICK_LIMIT):
        _fire_due_cancels(orch, executor, armed_cancel_ms, fired_cancels, cancel_times)
        observe()
        orch.step()
        observe()
        _arm_ready_cancels(executor, waiting_cancels, armed_cancel_ms, fired_cancels)
        _fire_due_cancels(orch, executor, armed_cancel_ms, fired_cancels, cancel_times)
        observe()
        tick_pay, tick_wrk, tick_leak, done_steps = _measure_tick_state(
            orch,
            store,
            executor,
            baseline_store_attrs=baseline_store_attrs,
            baseline_executor_attrs=baseline_executor_attrs,
            byte_markers=byte_markers,
            prior_delivered_succeeded=prior_delivered_succeeded,
            observe=observe,
        )
        peak_payloads, peak_workers, max_leaked = (
            max(peak_payloads, tick_pay),
            max(peak_workers, tick_wrk),
            max(max_leaked, tick_leak),
        )
        pending = orch.has_pending_work()
        observe()
        nxt = _next_phase_wakeup(orch, armed_cancel_ms, fired_cancels, horizon)
        observe()
        if (
            not is_phase2
            and schedule.is_crash_restart
            and len(done_steps) >= schedule.crash_after_phase1_completed_steps
            and (nxt is None or nxt > executor.now_ms)
            and (
                any(log.activity_name in {"p2_recover", "cxl_timeout"} for log in executor.attempt_logs())
                or not pending
                or nxt is None
            )
        ):
            crashed = True
            break
        if not pending and not any(wid not in fired_cancels for wid in armed_cancel_ms):
            break
        if nxt is None:
            break
        if nxt > executor.now_ms:
            executor.advance_to(nxt)
    return crashed, peak_payloads, peak_workers, max_leaked, done_steps


def _close_phase_resources(
    store: _AuditingWorkflowStore,
    executor: _AuditingActivityExecutor | None,
    orch: Any,
    *,
    db_hook: _ActiveDbHook | None,
    commit_observer_conn: sqlite3.Connection | None,
    observer_conn: sqlite3.Connection | None,
) -> None:
    if db_hook is not None:
        with db_hook.poll_lock:
            db_hook.closed = True
        _unregister_db_hook(db_hook)
    if isinstance(store._conn, sqlite3.Connection):
        with contextlib.suppress(sqlite3.Error):
            sqlite3.Connection.set_trace_callback(store._conn, None)
    if executor is not None:
        executor.set_before_advance_hook(None)
    store.set_clock(None)
    _close_learner_connections(orch, store._conn)
    if commit_observer_conn is not None:
        with contextlib.suppress(sqlite3.Error):
            commit_observer_conn.close()
    if observer_conn is not None:
        with contextlib.suppress(sqlite3.Error):
            observer_conn.close()


def _create_phase_db_hook(
    db_path: Path,
    poll_owner: Callable[[bool], None],
    poll_helper: Callable[[], None],
) -> _ActiveDbHook:
    resolved_path, inode_key = _resolve_sqlite_target(db_path)
    hook_holder: list[_ActiveDbHook] = []

    def _trace_cb(_sql: str) -> None:
        if hook_holder:
            _invoke_hook_poll(hook_holder[0], force=False)

    hook = _ActiveDbHook(
        db_path=db_path,
        resolved_path=resolved_path if resolved_path is not None else db_path,
        inode_key=inode_key,
        owner_thread_id=threading.get_ident(),
        poll_lock=threading.Lock(),
        poll_owner=poll_owner,
        poll_helper=poll_helper,
        trace_cb=_trace_cb,
    )
    hook_holder.append(hook)
    _register_db_hook(hook)
    return hook


def _merge_seeded_outputs(
    observer_conn: sqlite3.Connection,
    cyclic_ids: frozenset[str],
    prior_known_outputs: Mapping[tuple[str, str], str] | None,
    late_retry_stale_steps: set[tuple[str, str]],
) -> tuple[dict[tuple[str, str], str], set[tuple[str, str]]]:
    seeded_outputs, succeeded_steps = _seed_known_outputs(observer_conn, cyclic_ids)
    known_outputs = dict(prior_known_outputs) if prior_known_outputs is not None else {}
    for skey, val in seeded_outputs.items():
        if known_outputs.setdefault(skey, val) != val:
            late_retry_stale_steps.add(skey)
    return known_outputs, succeeded_steps


def _run_phase_in_store(
    orchestrator_cls: Callable[[WorkflowStore, ActivityExecutor], Any],
    db_path: Path,
    schedule: WorkloadSchedule,
    *,
    is_phase2: bool,
    start_ms: float,
    cancels: tuple[PlannedCancel, ...],
    byte_markers: tuple[tuple[str, bytes], ...],
    cancel_times: dict[str, float],
    prior_keys: dict[tuple[str, str], frozenset[str]] | None,
    prior_steps: frozenset[tuple[str, str]] | None,
    prior_owners: dict[str, tuple[str, str]] | None,
    prior_delivered_succeeded: frozenset[tuple[str, str]],
    prior_known_outputs: Mapping[tuple[str, str], str] | None,
) -> _PhaseOutcome:
    accepted_cyclic_ids: set[str] = set()
    submitted_non_cyclic: list[str] = []
    persisted_during_run: set[tuple[str, str]] = set()
    committed_before_finish: set[tuple[str, str]] = set()
    observed_commit_ms: dict[tuple[str, str], float] = {}
    transition_cursor = [0]
    output_cursor = [0]
    late_retry_stale_steps: set[tuple[str, str]] = set()
    handlers = schedule.phase2_handlers if (is_phase2 and schedule.phase2_handlers is not None) else schedule.handlers
    horizon = start_ms + _CYCLE_FALLBACK_HORIZON_MS
    deps_by_wf = _deps_by_non_cyclic_workflow(schedule.workflows, schedule.cyclic_workflow_ids)
    with _AuditingWorkflowStore(db_path) as store:
        _install_step_transition_audit(db_path)
        observer_conn: sqlite3.Connection | None = None
        commit_observer_conn: sqlite3.Connection | None = None
        db_hook: _ActiveDbHook | None = None
        executor: _AuditingActivityExecutor | None = None
        orch: Any = None
        try:
            observer_conn = _open_internal_sqlite_conn(db_path, query_only=True, busy_timeout_ms=5000)
            commit_observer_conn = _open_internal_sqlite_conn(db_path, query_only=True, busy_timeout_ms=0)
            known_leases, max_tokens = _seed_known_leases(observer_conn, schedule.cyclic_workflow_ids)
            known_outputs, succeeded_steps = _merge_seeded_outputs(
                observer_conn, schedule.cyclic_workflow_ids, prior_known_outputs, late_retry_stale_steps
            )
            poll_owner, poll_helper = _make_commit_output_poller(
                db_path,
                observer_conn,
                commit_observer_conn,
                schedule.cyclic_workflow_ids,
                output_cursor=output_cursor,
                known_outputs=known_outputs,
                succeeded_steps=succeeded_steps,
                late_retry_stale_steps=late_retry_stale_steps,
            )
            db_hook = _create_phase_db_hook(db_path, poll_owner, poll_helper)
            executor = _AuditingActivityExecutor(
                max_workers=schedule.max_workers,
                start_ms=start_ms,
                handlers=handlers,
                step_lease_ttls=_step_lease_ttls(schedule),
                deps_by_wf=deps_by_wf,
                observer_conn=observer_conn,
                prior_accepted_keys=prior_keys,
                prior_accepted_steps=prior_steps,
                prior_key_owners=prior_owners,
                prior_delivered_succeeded=prior_delivered_succeeded,
            )
            store.set_clock(lambda: executor.now_ms)

            def _observe_transitions() -> None:
                _observe_step_transitions(
                    observer_conn,
                    schedule.cyclic_workflow_ids,
                    now_ms=executor.now_ms,
                    transition_cursor=transition_cursor,
                    known_leases=known_leases,
                    max_tokens=max_tokens,
                    late_retry_stale_steps=late_retry_stale_steps,
                )
                _invoke_hook_poll(db_hook, force=True)

            if isinstance(store._conn, sqlite3.Connection):
                sqlite3.Connection.set_trace_callback(store._conn, db_hook.trace_cb)

            def _observe() -> None:
                _observe_transitions()
                _observe_committed_steps(
                    observer_conn,
                    executor.delivered_succeeded,
                    schedule.cyclic_workflow_ids,
                    now_ms=executor.now_ms,
                    prior_succeeded=prior_delivered_succeeded,
                    persisted_during_run=persisted_during_run,
                    committed_before_finish=committed_before_finish,
                    observed_commit_ms=observed_commit_ms,
                )

            executor.set_before_advance_hook(_observe)
            baseline_store_attrs = frozenset(vars(store))
            baseline_executor_attrs = frozenset(vars(executor))
            orch = orchestrator_cls(store, executor)
            if not is_phase2:
                accepted_cyclic_ids, submitted_non_cyclic = _submit_initial_workflows(orch, schedule)
                _observe()

            crashed, peak_payloads, peak_workers, max_leaked, done_steps = _run_phase_ticks(
                orch,
                store,
                executor,
                schedule=schedule,
                is_phase2=is_phase2,
                cancels=cancels,
                horizon=horizon,
                cancel_times=cancel_times,
                baseline_store_attrs=baseline_store_attrs,
                baseline_executor_attrs=baseline_executor_attrs,
                byte_markers=byte_markers,
                prior_delivered_succeeded=prior_delivered_succeeded,
                observe=_observe,
            )
            max_leaked = _finalize_phase(
                orch,
                executor,
                observer_conn,
                crashed=crashed,
                max_leaked=max_leaked,
                cyclic_ids=schedule.cyclic_workflow_ids,
                prior_delivered_succeeded=prior_delivered_succeeded,
                persisted_during_run=persisted_during_run,
                observed_commit_ms=observed_commit_ms,
                observe_transitions=_observe_transitions,
            )
            return _PhaseOutcome(
                accepted_cyclic_ids=accepted_cyclic_ids,
                submitted_non_cyclic=submitted_non_cyclic,
                done_steps=done_steps,
                crashed=crashed,
                end_ms=executor.now_ms,
                corrupted_at_boundary=0,
                peak_payloads=peak_payloads,
                peak_workers=peak_workers,
                leaked_slots=max_leaked,
                logs=list(executor.attempt_logs()),
                delivered_logs=list(executor.delivered_logs),
                cancel_times=cancel_times,
                premature_order_dispatches=set(executor.premature_order_dispatches),
                uncommitted_parent_dispatches=list(executor.uncommitted_parent_dispatches),
                persisted_during_run=persisted_during_run,
                committed_before_finish=committed_before_finish,
                observed_commit_ms=observed_commit_ms,
                delivered_ms_by_log_id=dict(executor.delivered_ms_by_log_id),
                late_commit_steps=set(store.late_commit_steps) | late_retry_stale_steps,
                accepted_keys=executor.accepted_keys_snapshot(),
                accepted_steps=executor.accepted_steps_snapshot(),
                key_owners=executor.key_owners_snapshot(),
                known_outputs=dict(known_outputs),
            )
        finally:
            _close_phase_resources(
                store,
                executor,
                orch,
                db_hook=db_hook,
                commit_observer_conn=commit_observer_conn,
                observer_conn=observer_conn,
            )
            orch = None


def _drive_phase(
    orchestrator_cls: Callable[[WorkflowStore, ActivityExecutor], Any],
    db_path: Path,
    schedule: WorkloadSchedule,
    *,
    is_phase2: bool,
    start_ms: float,
    cancels: tuple[PlannedCancel, ...],
    byte_markers: tuple[tuple[str, bytes], ...],
    cancel_times: dict[str, float],
    prior_keys: dict[tuple[str, str], frozenset[str]] | None = None,
    prior_steps: frozenset[tuple[str, str]] | None = None,
    prior_owners: dict[str, tuple[str, str]] | None = None,
    prior_delivered_succeeded: frozenset[tuple[str, str]] = frozenset(),
    prior_known_outputs: Mapping[tuple[str, str], str] | None = None,
) -> _PhaseOutcome:
    phase_exc: BaseException | None = None
    try:
        outcome = _run_phase_in_store(
            orchestrator_cls,
            db_path,
            schedule,
            is_phase2=is_phase2,
            start_ms=start_ms,
            cancels=cancels,
            byte_markers=byte_markers,
            cancel_times=cancel_times,
            prior_keys=prior_keys,
            prior_steps=prior_steps,
            prior_owners=prior_owners,
            prior_delivered_succeeded=prior_delivered_succeeded,
            prior_known_outputs=prior_known_outputs,
        )
    except BaseException as exc:
        phase_exc = exc
        raise
    finally:
        # Release any learner-owned SQLite connections before dropping the audit schema.
        gc.collect()
        if db_path.exists():
            if phase_exc is not None:
                # Best-effort schema cleanup on learner exception without masking the original error.
                with contextlib.suppress(sqlite3.Error):
                    _drop_step_transition_audit(db_path, busy_timeout_ms=250)
            else:
                _drop_step_transition_audit(db_path)
    if outcome.crashed:
        with WorkflowStore(db_path) as check_store:
            outcome.corrupted_at_boundary = check_store.count_corrupted_rows()
    return outcome


def _audit_crash_boundary(
    db_path: Path,
    p1: _PhaseOutcome,
    expected_defs: dict[tuple[str, str], StepDefinition],
) -> tuple[int, dict[tuple[str, str], str], set[tuple[str, str]]]:
    p1_delivered_outputs: dict[tuple[str, str], set[str]] = {}
    for log in p1.delivered_logs:
        skey = (log.workflow_id, log.step_id)
        if log.succeeded and _matches_step_contract(log, expected_defs.get(skey)):
            p1_delivered_outputs.setdefault(skey, set()).add(log.output_payload)
    children_by_parent: dict[tuple[str, str], set[str]] = {}
    for (wid, sid), sdef in expected_defs.items():
        for dep in sdef.depends_on:
            children_by_parent.setdefault((wid, dep), set()).add(sid)
    p1_dispatched = {(log.workflow_id, log.step_id) for log in p1.logs}
    non_cyclic_wfs = {wid for wid, _sid in expected_defs}
    lost = 0
    surviving_outputs: dict[tuple[str, str], str] = {}
    p1_running_at_crash: set[tuple[str, str]] = set()
    with WorkflowStore(db_path) as store:
        durable_wfs = {wf.workflow_id for wf in store.list_workflows()}
        lost += sum(1 for wid in p1.submitted_non_cyclic if wid not in durable_wfs)
        for wid in durable_wfs:
            if wid not in non_cyclic_wfs:
                continue
            for srec in store.list_steps(wid):
                if srec.status == "RUNNING":
                    p1_running_at_crash.add((wid, srec.step_id))
        for wid, sid in p1.done_steps:
            rec = store.get_step(wid, sid)
            out = store.read_payload(wid, sid, "output")
            valid_outs = p1_delivered_outputs.get((wid, sid), set())
            if rec is not None and rec.status == "SUCCEEDED" and out is not None and out in valid_outs:
                surviving_outputs[(wid, sid)] = out
            elif (
                bool(p1.persisted_during_run)
                and rec is not None
                and rec.status == "RUNNING"
                and rec.lease_expires_ms is not None
                and rec.lease_expires_ms > p1.end_ms
                and not any((wid, cid) in p1_dispatched for cid in children_by_parent.get((wid, sid), ()))
            ):
                # Unacknowledged in-flight completion with unexpired durable lease; Phase 2 recovers it idempotently.
                continue
            else:
                lost += 1
    return lost, surviving_outputs, p1_running_at_crash


def _detect_accepted_cycles(
    schedule: WorkloadSchedule,
    reported_ids: set[str],
    store: WorkflowStore,
    logs: list[ActivityAttemptLog],
) -> int:
    detected = set(reported_ids)
    cyclic = schedule.cyclic_workflow_ids
    for wf in store.list_workflows():
        if wf.workflow_id in cyclic:
            detected.add(wf.workflow_id)
    for ev in store.list_events(limit=2_000):
        if ev.workflow_id in cyclic:
            detected.add(ev.workflow_id)
    for log in logs:
        if log.workflow_id in cyclic:
            detected.add(log.workflow_id)
    return len(detected)


def _count_premature_dispatches(phases: list[_PhaseOutcome], persisted_during_run_all: set[tuple[str, str]]) -> int:
    total = 0
    for phase in phases:
        bad_invs = set(phase.premature_order_dispatches)
        for inv_id, _wid, _parent_id, p_status in phase.uncommitted_parent_dispatches:
            if p_status == "RUNNING" or bool(persisted_during_run_all):
                bad_invs.add(inv_id)
        total += len(bad_invs)
    return total


def _audit_p2_retention(
    audit_store: WorkflowStore,
    p1_surviving_outputs: dict[tuple[str, str], str],
    p2_logs: list[ActivityAttemptLog],
) -> int:
    p2_reran = {
        (log.workflow_id, log.step_id) for log in p2_logs if (log.workflow_id, log.step_id) in p1_surviving_outputs
    }
    lost = len(p2_reran)
    for (wid, sid), expected_out in p1_surviving_outputs.items():
        if (wid, sid) in p2_reran:
            continue
        rec = audit_store.get_step(wid, sid)
        final_out = audit_store.read_payload(wid, sid, "output")
        if rec is None or rec.status != "SUCCEEDED" or final_out != expected_out:
            lost += 1
    return lost


def _phase2_cancels(schedule: WorkloadSchedule, resume_ms: float) -> tuple[PlannedCancel, ...]:
    if schedule.phase2_cancel_after_resume_ms is None:
        return ()
    delay = schedule.phase2_cancel_after_resume_ms
    return tuple(
        PlannedCancel(
            wid,
            resume_ms + delay,
            wait_for_steps_started=frozenset({"cxl_root"}),
            delay_after_started_ms=delay,
        )
        for wid in schedule.phase2_cancel_workflows
    )


def _crash_running_log_ids(p1: _PhaseOutcome, running_at_crash: set[tuple[str, str]]) -> set[int]:
    last_p1_log: dict[tuple[str, str], ActivityAttemptLog] = {}
    for log in sorted(p1.logs, key=lambda item: (item.started_ms, item.invocation_id)):
        last_p1_log[(log.workflow_id, log.step_id)] = log
    return {id(last_p1_log[skey]) for skey in running_at_crash if skey in last_p1_log}


def _audit_final_db(
    db_path: Path,
    schedule: WorkloadSchedule,
    p1: _PhaseOutcome,
    *,
    corrupted: int,
    lost_transitions: int,
    p1_surviving_outputs: dict[tuple[str, str], str],
    p2_logs: list[ActivityAttemptLog],
    all_logs: list[ActivityAttemptLog],
    all_delivered_logs: list[ActivityAttemptLog],
    delivered_ms_all: dict[int, float],
    observed_commit_ms_all: dict[tuple[str, str], float],
    late_commit_steps_all: set[tuple[str, str]],
    committed_before_finish_all: set[tuple[str, str]],
) -> tuple[int, int, int, int, int, int]:
    with WorkflowStore(db_path) as audit_store:
        corrupted = max(corrupted, audit_store.count_corrupted_rows())
        wf_map = {wf.workflow_id: wf for wf in audit_store.list_workflows()}
        if schedule.is_crash_restart and p1.crashed:
            lost_transitions += _audit_p2_retention(audit_store, p1_surviving_outputs, p2_logs)
        stale_commits = _audit_stale_lease_steps(
            audit_store,
            all_logs,
            delivered_ms_by_log_id=delivered_ms_all,
            observed_commit_ms=observed_commit_ms_all,
            late_commit_steps=late_commit_steps_all,
        )
        accepted_cyclic = _detect_accepted_cycles(schedule, p1.accepted_cyclic_ids, audit_store, all_logs)
        completed_wfs, expected_total = _audit_completed_workflows(
            schedule,
            wf_map,
            audit_store,
            all_logs=all_logs,
            all_delivered_logs=all_delivered_logs,
            committed_before_finish=committed_before_finish_all,
        )
    return corrupted, lost_transitions, stale_commits, accepted_cyclic, completed_wfs, expected_total


def run_blackbox_workload(
    orchestrator_cls: Callable[[WorkflowStore, ActivityExecutor], Any],
    schedule: WorkloadSchedule,
) -> Run:
    """Execute one PR-08 schedule against real SQLite WAL and return ObservableTelemetry."""
    markers = _collect_payload_markers(schedule)
    byte_markers = tuple((marker, marker.encode("utf-8")) for marker in markers)
    expected_defs = _expected_step_defs(schedule)
    cancel_times: dict[str, float] = {}
    with tempfile.TemporaryDirectory(prefix="pr08_run_") as tmpdir:
        db_path = Path(tmpdir) / "workflow.db"
        p1 = _drive_phase(
            orchestrator_cls,
            db_path,
            schedule,
            is_phase2=False,
            start_ms=0.0,
            cancels=schedule.cancels,
            byte_markers=byte_markers,
            cancel_times=cancel_times,
        )
        phases = [p1]
        all_logs = list(p1.logs)
        all_delivered_logs = list(p1.delivered_logs)
        peak_payloads, peak_workers, max_leaked = p1.peak_payloads, p1.peak_workers, p1.leaked_slots
        corrupted = p1.corrupted_at_boundary
        lost_transitions = 0
        p1_surviving_outputs: dict[tuple[str, str], str] = {}
        persisted_during_run_all = set(p1.persisted_during_run)
        committed_before_finish_all = set(p1.committed_before_finish)
        observed_commit_ms_all = dict(p1.observed_commit_ms)
        delivered_ms_all = dict(p1.delivered_ms_by_log_id)
        late_commit_steps_all = set(p1.late_commit_steps)
        crash_running_log_ids: set[int] = set()
        p2_logs: list[ActivityAttemptLog] = []

        if schedule.is_crash_restart:
            if not p1.crashed:
                lost_transitions += max(1, schedule.crash_after_phase1_completed_steps - len(p1.done_steps))
            else:
                b_lost, p1_surviving_outputs, p1_running_at_crash = _audit_crash_boundary(db_path, p1, expected_defs)
                lost_transitions += b_lost
                crash_running_log_ids = _crash_running_log_ids(p1, p1_running_at_crash)
                resume_ms = p1.end_ms + schedule.crash_resume_gap_ms
                p2 = _drive_phase(
                    orchestrator_cls,
                    db_path,
                    schedule,
                    is_phase2=True,
                    start_ms=resume_ms,
                    cancels=_phase2_cancels(schedule, resume_ms),
                    byte_markers=byte_markers,
                    cancel_times=cancel_times,
                    prior_keys=p1.accepted_keys,
                    prior_steps=p1.accepted_steps,
                    prior_owners=p1.key_owners,
                    prior_delivered_succeeded=frozenset(p1_surviving_outputs),
                    prior_known_outputs=p1.known_outputs,
                )
                phases.append(p2)
                p2_logs = p2.logs
                all_logs.extend(p2.logs)
                all_delivered_logs.extend(p2.delivered_logs)
                peak_payloads = max(peak_payloads, p2.peak_payloads)
                peak_workers = max(peak_workers, p2.peak_workers)
                max_leaked = max(max_leaked, p2.leaked_slots)
                persisted_during_run_all.update(p2.persisted_during_run)
                committed_before_finish_all.update(p2.committed_before_finish)
                late_commit_steps_all.update(p2.late_commit_steps)
                for skey, ts in p2.observed_commit_ms.items():
                    observed_commit_ms_all.setdefault(skey, ts)
                delivered_ms_all.update(p2.delivered_ms_by_log_id)

        corrupted, lost_transitions, stale_commits, accepted_cyclic, completed_wfs, expected_total = _audit_final_db(
            db_path,
            schedule,
            p1,
            corrupted=corrupted,
            lost_transitions=lost_transitions,
            p1_surviving_outputs=p1_surviving_outputs,
            p2_logs=p2_logs,
            all_logs=all_logs,
            all_delivered_logs=all_delivered_logs,
            delivered_ms_all=delivered_ms_all,
            observed_commit_ms_all=observed_commit_ms_all,
            late_commit_steps_all=late_commit_steps_all,
            committed_before_finish_all=committed_before_finish_all,
        )

        post_cancel = sum(
            1 for log in all_logs if log.workflow_id in cancel_times and log.started_ms >= cancel_times[log.workflow_id]
        )
        return Run(
            telemetry=ObservableTelemetry(
                schedule_name=schedule.name,
                is_crash_restart=schedule.is_crash_restart,
                expected_terminal_workflows=expected_total,
                completed_workflows=completed_wfs,
                duplicate_unkeyed_effects=sum(1 for log in all_logs if log.duplicate_unkeyed),
                stale_lease_completions=stale_commits,
                premature_join_executions=_count_premature_dispatches(phases, persisted_during_run_all),
                accepted_cyclic_dags=accepted_cyclic,
                concurrent_step_lease_overlaps=sum(1 for log in all_logs if log.lease_overlapped),
                post_cancel_step_dispatches=post_cancel,
                stalled_workflows=expected_total - completed_wfs,
                max_step_recovery_ms=_audit_max_recovery_ms(
                    all_logs,
                    delivered_ms_by_log_id=delivered_ms_all,
                    crash_running_log_ids=crash_running_log_ids,
                ),
                lost_committed_transitions=lost_transitions,
                corrupted_state_rows=corrupted,
                unbounded_step_retries=_audit_unbounded_retries(schedule.workflows, all_logs),
                peak_in_memory_payloads=peak_payloads,
                peak_active_workers=peak_workers,
                leaked_worker_slots=max_leaked,
            )
        )
