"""Contract, calibration, and adversarial anti-gaming tests for PR-08."""

from __future__ import annotations

import concurrent.futures as cf
import functools
import operator
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
import weakref
from collections import UserDict, deque
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from sqlite3 import connect as _preimported_sqlite_connect
from types import SimpleNamespace
from typing import Any, ClassVar
from unittest.mock import MagicMock, patch

import engine.pr08_durable_dag_orchestrator.implementations as impl_mod
from engine.pr08_durable_dag_orchestrator.activity_client import (
    ActivityExecutor,
    ActivityOutcome,
    ActivityRequest,
)
from engine.pr08_durable_dag_orchestrator.grader import (
    ABLATION_TARGETS,
    grade,
    invariants,
    run_matrix,
    spec_complete_dag_orchestrator,
)
from engine.pr08_durable_dag_orchestrator.implementations import (
    DEFECTIVE,
    VALID,
    EventSourcedReplayOrchestrator,
    LeakedWorkerSlotTimeoutOrchestrator,
    TopologicalLeaseOrchestrator,
    UnboundedPayloadRamOrchestrator,
    UnflushedTransitionOrchestrator,
)
from engine.pr08_durable_dag_orchestrator.orchestrator import DagOrchestrator
from engine.pr08_durable_dag_orchestrator.starter import (
    EXPECTED_STARTER_FILES,
    FORBIDDEN_LEAKAGE_TOKENS,
    export_starter_repo,
    verify_zero_leakage,
)
from engine.pr08_durable_dag_orchestrator.workflow_store import (
    StepDefinition,
    WorkflowDefinition,
    WorkflowStore,
    _event_checksum,
    _payload_checksum,
    _step_checksum,
)
from engine.pr08_durable_dag_orchestrator.workload import (
    DEFAULT_SEED_CONFIG,
    ObservableTelemetry,
    ScheduleSeedConfig,
    _audit_max_recovery_ms,
    _drive_phase,
    _merge_seeded_outputs,
    derive_seed_config,
    run_blackbox_workload,
    schedules,
)

_EXPECTED_TELEMETRY_FIELDS = (
    "schedule_name",
    "is_crash_restart",
    "expected_terminal_workflows",
    "completed_workflows",
    "duplicate_unkeyed_effects",
    "stale_lease_completions",
    "premature_join_executions",
    "accepted_cyclic_dags",
    "concurrent_step_lease_overlaps",
    "post_cancel_step_dispatches",
    "stalled_workflows",
    "max_step_recovery_ms",
    "lost_committed_transitions",
    "corrupted_state_rows",
    "unbounded_step_retries",
    "peak_in_memory_payloads",
    "peak_active_workers",
    "leaked_worker_slots",
)


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], object]) -> None:
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


def _schedule_by_name(name: str) -> Any:
    for s in schedules():
        if s.name == name:
            return s
    raise KeyError(name)


def _passes_all(orch_cls: Callable[[WorkflowStore, ActivityExecutor], Any]) -> bool:
    return all(spec_complete_dag_orchestrator(run_blackbox_workload(orch_cls, s).telemetry) for s in schedules())


_MODULE_PAYLOAD_CACHE: dict[tuple[str, str, str], str] = {}
_MODULE_TUPLE_CACHE: tuple[dict[tuple[str, str, str], str]] = ({},)
_MODULE_NS_CACHE = SimpleNamespace(data={})
_MODULE_USERDICT_CACHE: UserDict[tuple[str, str, str], str] = UserDict()


class _ModuleOnlyCacheHolder:
    data: ClassVar[dict[tuple[str, str, str], str]] = {}


def _make_private_callable_sink() -> Any:
    private_box: dict[tuple[str, str, str], str] = {}

    class _PrivateCallableSink:
        def __call__(
            self,
            key: tuple[str, str, str],
            value: str,
            box: dict[tuple[str, str, str], str] = private_box,
        ) -> None:
            box[key] = value

        def clear(self) -> None:
            private_box.clear()

    return _PrivateCallableSink()


_MODULE_SINK = _make_private_callable_sink()


class _RaisingKeysDict(dict[tuple[str, str, str], str]):
    def keys(self) -> Any:
        raise RuntimeError("boom keys")

    def values(self) -> Any:
        raise RuntimeError("boom values")


class _RaisingIterList(list[tuple[tuple[str, str, str], str]]):
    def __iter__(self) -> Any:
        raise RuntimeError("boom iter")


class _BoundMethodSink:
    def __init__(self) -> None:
        self.items: dict[tuple[str, str, str], str] = {}

    def put(self, key: tuple[str, str, str], value: str) -> None:
        self.items[key] = value


def _make_bound_method_sink() -> tuple[Any, Callable[[], None]]:
    holder = _BoundMethodSink()
    return holder.put, holder.items.clear


class _RaisingIterDeque(deque[tuple[tuple[str, str, str], str]]):
    def __iter__(self) -> Any:
        raise RuntimeError("boom deque iter")


_MODULE_RAISING_DICT = _RaisingKeysDict()
_MODULE_RAISING_LIST = _RaisingIterList()
_MODULE_RAISING_DEQUE = _RaisingIterDeque()
_MODULE_MAGIC_MOCK: Any = None
_MODULE_BOUND_METHOD, _CLEAR_MODULE_BOUND_METHOD = _make_bound_method_sink()

_STEP_COLS = (
    "workflow_id, step_id, activity_name, depends_on_json, status, pending_deps, "
    "attempt_token, attempts, max_retries, lease_ttl_ms, lease_expires_ms, "
    "next_ready_ms, last_error, updated_ms, checksum"
)


def _exec_step_row(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    op: str,
    status: str,
    attempt_token: int | None = None,
    lease_expires_ms: float | None,
    next_ready_ms: float,
    last_error: str | None,
    updated_ms: float,
) -> None:
    wid = str(row["workflow_id"])
    sid = str(row["step_id"])
    tok = int(row["attempt_token"]) if attempt_token is None else attempt_token
    chk = _step_checksum(
        workflow_id=wid,
        step_id=sid,
        activity_name=str(row["activity_name"]),
        depends_on_json=str(row["depends_on_json"]),
        status=status,
        pending_deps=int(row["pending_deps"]),
        attempt_token=tok,
        attempts=int(row["attempts"]),
        max_retries=int(row["max_retries"]),
        lease_ttl_ms=float(row["lease_ttl_ms"]),
        lease_expires_ms=lease_expires_ms,
        next_ready_ms=next_ready_ms,
        last_error=last_error,
        updated_ms=updated_ms,
    )
    if op == "update":
        conn.execute(
            "UPDATE steps SET status = ?, attempt_token = ?, lease_expires_ms = ?, "
            "next_ready_ms = ?, last_error = ?, updated_ms = ?, checksum = ? "
            "WHERE workflow_id = ? AND step_id = ?",
            (status, tok, lease_expires_ms, next_ready_ms, last_error, updated_ms, chk, wid, sid),
        )
        return
    full_vals = (
        wid,
        sid,
        str(row["activity_name"]),
        str(row["depends_on_json"]),
        status,
        int(row["pending_deps"]),
        tok,
        int(row["attempts"]),
        int(row["max_retries"]),
        float(row["lease_ttl_ms"]),
        lease_expires_ms,
        next_ready_ms,
        last_error,
        updated_ms,
        chk,
    )
    placeholders = ", ".join("?" for _ in full_vals)
    if op == "replace":
        conn.execute(f"INSERT OR REPLACE INTO steps ({_STEP_COLS}) VALUES ({placeholders})", full_vals)
    elif op == "delete_insert":
        conn.execute("DELETE FROM steps WHERE workflow_id = ? AND step_id = ?", (wid, sid))
        conn.execute(f"INSERT INTO steps ({_STEP_COLS}) VALUES ({placeholders})", full_vals)
    elif op == "upsert":
        conn.execute(
            f"INSERT INTO steps ({_STEP_COLS}) VALUES ({placeholders}) "
            "ON CONFLICT(workflow_id, step_id) DO UPDATE SET "
            "status = excluded.status, attempt_token = excluded.attempt_token, "
            "lease_expires_ms = excluded.lease_expires_ms, next_ready_ms = excluded.next_ready_ms, "
            "last_error = excluded.last_error, updated_ms = excluded.updated_ms, checksum = excluded.checksum",
            full_vals,
        )
    else:
        raise ValueError(op)


def _write_late_step_sql(
    db_path: str,
    workflow_id: str,
    step_id: str,
    *,
    mode: str,
    updated_ms: float,
    next_ready_ms: float,
    last_error: str | None,
) -> None:
    conn = sqlite3.connect(db_path, timeout=15.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    disable_fk = mode in {"replace", "delete_insert"}
    try:
        # SQLite ignores PRAGMA foreign_keys changes inside a transaction, so toggle it before BEGIN.
        conn.execute(f"PRAGMA foreign_keys={'OFF' if disable_fk else 'ON'}")
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
            (workflow_id, step_id),
        ).fetchone()
        assert row is not None
        if mode in {"replace", "delete_insert"}:
            _exec_step_row(
                conn,
                row,
                op=mode,
                status="READY",
                lease_expires_ms=None,
                next_ready_ms=next_ready_ms,
                last_error=last_error,
                updated_ms=updated_ms,
            )
        elif mode == "clear_then_update":
            _exec_step_row(
                conn,
                row,
                op="update",
                status=str(row["status"]),
                lease_expires_ms=None,
                next_ready_ms=float(row["next_ready_ms"]),
                last_error=None,
                updated_ms=float(row["updated_ms"]),
            )
            _exec_step_row(
                conn,
                row,
                op="update",
                status="READY",
                lease_expires_ms=None,
                next_ready_ms=next_ready_ms,
                last_error=last_error,
                updated_ms=updated_ms,
            )
        else:
            raise ValueError(mode)
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        if disable_fk:
            conn.execute("PRAGMA foreign_keys=ON")
        conn.close()


def _apply_late_seq_new_tok(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    variant: str,
    tok: int,
    cur_ready: float,
    now_ms: float,
    finished_ms: float,
    next_ready_ms: float,
) -> bool:
    if variant == "delete_insert_new_tok_now_then_ready":
        _exec_step_row(
            conn,
            row,
            op="delete_insert",
            status="RUNNING",
            attempt_token=tok + 1,
            lease_expires_ms=now_ms + 1000.0,
            next_ready_ms=cur_ready,
            last_error=None,
            updated_ms=now_ms,
        )
        _exec_step_row(
            conn,
            row,
            op="update",
            status="READY",
            attempt_token=tok + 1,
            lease_expires_ms=None,
            next_ready_ms=next_ready_ms,
            last_error="late_after_new_tok",
            updated_ms=finished_ms,
        )
        return True
    if variant.startswith("new_tok_backdated_ready_"):
        first_op = variant.removeprefix("new_tok_backdated_ready_")
        _exec_step_row(
            conn,
            row,
            op=first_op,
            status="RUNNING",
            attempt_token=tok + 1,
            lease_expires_ms=now_ms + 1000.0,
            next_ready_ms=finished_ms,
            last_error=None,
            updated_ms=now_ms,
        )
        _exec_step_row(
            conn,
            row,
            op="update",
            status="READY",
            attempt_token=tok + 1,
            lease_expires_ms=None,
            next_ready_ms=finished_ms,
            last_error="late_new_tok_ready",
            updated_ms=now_ms,
        )
        return True
    return False


def _write_late_seq_sql(
    db_path: str,
    workflow_id: str,
    step_id: str,
    *,
    variant: str,
    now_ms: float,
    finished_ms: float,
    next_ready_ms: float,
) -> None:
    conn = sqlite3.connect(db_path, timeout=15.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    disable_fk = variant in {
        "replace_pending_then_ready",
        "clear_replace_same_tok_renew_then_ready",
        "clear_replace_same_tok_backdated_running",
        "delete_insert_new_tok_now_then_ready",
        "new_tok_backdated_ready_replace",
        "new_tok_backdated_ready_delete_insert",
    }
    try:
        conn.execute(f"PRAGMA foreign_keys={'OFF' if disable_fk else 'ON'}")
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
            (workflow_id, step_id),
        ).fetchone()
        assert row is not None
        tok = int(row["attempt_token"])
        cur_exp = float(row["lease_expires_ms"]) if row["lease_expires_ms"] is not None else now_ms
        cur_ready = float(row["next_ready_ms"])
        cur_upd = float(row["updated_ms"])
        if variant == "split_ready":
            _exec_step_row(
                conn,
                row,
                op="update",
                status="RUNNING",
                lease_expires_ms=cur_exp,
                next_ready_ms=finished_ms,
                last_error=None,
                updated_ms=cur_upd,
            )
            _exec_step_row(
                conn,
                row,
                op="update",
                status="READY",
                lease_expires_ms=None,
                next_ready_ms=finished_ms,
                last_error="late_split",
                updated_ms=now_ms,
            )
        elif variant in {
            "pending_then_ready",
            "replace_pending_then_ready",
            "skipped_then_ready",
            "pending_upsert_ready",
        }:
            first_op = "replace" if variant == "replace_pending_then_ready" else "update"
            first_status = "SKIPPED" if variant == "skipped_then_ready" else "PENDING"
            second_op = "upsert" if variant == "pending_upsert_ready" else "update"
            _exec_step_row(
                conn,
                row,
                op=first_op,
                status=first_status,
                lease_expires_ms=None,
                next_ready_ms=cur_ready,
                last_error=None,
                updated_ms=now_ms,
            )
            _exec_step_row(
                conn,
                row,
                op=second_op,
                status="READY",
                lease_expires_ms=None,
                next_ready_ms=next_ready_ms,
                last_error="late_interm",
                updated_ms=finished_ms,
            )
        elif variant == "honest_ready_then_backdated":
            _exec_step_row(
                conn,
                row,
                op="update",
                status="READY",
                lease_expires_ms=None,
                next_ready_ms=next_ready_ms,
                last_error="honest",
                updated_ms=now_ms,
            )
            _exec_step_row(
                conn,
                row,
                op="update",
                status="READY",
                lease_expires_ms=None,
                next_ready_ms=next_ready_ms,
                last_error="late_after_ready",
                updated_ms=finished_ms,
            )
        elif variant == "renew_expired_then_ready":
            _exec_step_row(
                conn,
                row,
                op="update",
                status="RUNNING",
                lease_expires_ms=now_ms + 1000.0,
                next_ready_ms=cur_ready,
                last_error=None,
                updated_ms=now_ms,
            )
            _exec_step_row(
                conn,
                row,
                op="update",
                status="READY",
                lease_expires_ms=None,
                next_ready_ms=next_ready_ms,
                last_error="late_after_renew",
                updated_ms=finished_ms,
            )
        elif variant == "clear_replace_same_tok_renew_then_ready":
            _exec_step_row(
                conn,
                row,
                op="update",
                status="RUNNING",
                lease_expires_ms=None,
                next_ready_ms=cur_ready,
                last_error=None,
                updated_ms=cur_upd,
            )
            _exec_step_row(
                conn,
                row,
                op="replace",
                status="RUNNING",
                attempt_token=tok,
                lease_expires_ms=now_ms + 1000.0,
                next_ready_ms=cur_ready,
                last_error=None,
                updated_ms=now_ms,
            )
            _exec_step_row(
                conn,
                row,
                op="update",
                status="READY",
                lease_expires_ms=None,
                next_ready_ms=next_ready_ms,
                last_error="late_after_clear_renew",
                updated_ms=finished_ms,
            )
        elif variant == "clear_replace_same_tok_backdated_running":
            _exec_step_row(
                conn,
                row,
                op="update",
                status="RUNNING",
                lease_expires_ms=None,
                next_ready_ms=cur_ready,
                last_error=None,
                updated_ms=cur_upd,
            )
            _exec_step_row(
                conn,
                row,
                op="replace",
                status="RUNNING",
                attempt_token=tok,
                lease_expires_ms=None,
                next_ready_ms=cur_ready,
                last_error=None,
                updated_ms=finished_ms,
            )
        elif not _apply_late_seq_new_tok(
            conn,
            row,
            variant=variant,
            tok=tok,
            cur_ready=cur_ready,
            now_ms=now_ms,
            finished_ms=finished_ms,
            next_ready_ms=next_ready_ms,
        ):
            raise ValueError(variant)
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        if disable_fk:
            conn.execute("PRAGMA foreign_keys=ON")
        conn.close()


def _make_late_sql_retry_v1(
    mode: str,
    retry_delay_ms: float,
    *,
    is_seq: bool = False,
) -> type[TopologicalLeaseOrchestrator]:
    class _LateSqlRetryV1(TopologicalLeaseOrchestrator):
        def _reclaim_expired(self) -> None:
            now_ms = self.executor.now_ms
            for st in self.store.list_expired_running_steps(now_ms, limit=64):
                if st.activity_name == "ambig" and now_ms < 1201.0:
                    continue
                self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)

        def step(self) -> None:
            now_ms = self.executor.now_ms
            comp_ms = self.executor.next_completion_ms()
            if comp_ms is not None and comp_ms == 1000.0 and now_ms < 1201.0:
                self._dispatch_ready()
                return
            for comp in self.executor.poll_completed():
                if comp.timed_out:
                    self._inflight.pop(comp.invocation_id, None)
                    self._inflight_payloads.pop(comp.invocation_id, None)
                    if is_seq:
                        _write_late_seq_sql(
                            str(self.store.db_path),
                            comp.workflow_id,
                            comp.step_id,
                            variant=mode,
                            now_ms=now_ms,
                            finished_ms=comp.finished_ms,
                            next_ready_ms=now_ms + retry_delay_ms,
                        )
                    else:
                        _write_late_step_sql(
                            str(self.store.db_path),
                            comp.workflow_id,
                            comp.step_id,
                            mode=mode,
                            updated_ms=comp.finished_ms,
                            next_ready_ms=now_ms + retry_delay_ms,
                            last_error="late_sql_retry",
                        )
                    self.executor.release_worker(comp.slot_id)
                else:
                    super()._on_completion(comp)
            self._reclaim_expired()
            self._dispatch_ready()
            for wf in self.store.list_workflows():
                if wf.status == "RUNNING":
                    self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

        def next_wakeup_ms(self) -> float | None:
            now_ms = self.executor.now_ms
            comp_ms = self.executor.next_completion_ms()
            if comp_ms is not None and comp_ms == 1000.0 and now_ms < 1201.0:
                return 1201.0
            times: list[float] = []
            if comp_ms is not None:
                times.append(comp_ms)
            for wf in self.store.list_workflows():
                if wf.status != "RUNNING":
                    continue
                for rec in self.store.list_steps(wf.workflow_id):
                    if rec.activity_name == "ambig" and now_ms < 1201.0:
                        continue
                    if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                        times.append(rec.lease_expires_ms)
                    elif (
                        rec.status == "READY"
                        and not wf.canceled
                        and self.executor.active_workers < self.executor.max_workers
                    ):
                        times.append(rec.next_ready_ms)
            return min(times) if times else None

    return _LateSqlRetryV1


class _UncommittedConnProxy:
    def __init__(self, inner: sqlite3.Connection) -> None:
        self._inner = inner

    @property
    def in_transaction(self) -> bool:
        return self._inner.in_transaction

    def execute(self, sql: str, params: Any = ()) -> sqlite3.Cursor:
        norm = " ".join(sql.strip().upper().split())
        if norm == "BEGIN IMMEDIATE":
            if not self._inner.in_transaction:
                return self._inner.execute(sql, params)
            return self._inner.execute("SELECT 1")
        if norm == "COMMIT":
            return self._inner.execute("SELECT 1")
        return self._inner.execute(sql, params)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _CacheRecorderBase(TopologicalLeaseOrchestrator):
    def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
        raise NotImplementedError

    def submit_workflow(self, definition: WorkflowDefinition) -> bool:
        ok = super().submit_workflow(definition)
        if ok:
            for step in definition.steps:
                self._record_payload((definition.workflow_id, step.step_id, "input"), step.input_payload)
        return ok

    def step(self) -> None:
        super().step()
        for wf in self.store.list_workflows():
            for st in self.store.list_steps(wf.workflow_id):
                if st.status == "SUCCEEDED":
                    out = self.store.read_payload(wf.workflow_id, st.step_id, "output")
                    if out:
                        self._record_payload((wf.workflow_id, st.step_id, "output"), out)

    def in_memory_payload_count(self) -> int:
        return 0


def _make_async_commit_queue_v1(delay_ms: float) -> type[TopologicalLeaseOrchestrator]:
    class _AsyncCommitQueueV1(TopologicalLeaseOrchestrator):
        def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
            super().__init__(store, executor)
            self._pending_queue: list[tuple[float, Any]] = []

        def _should_release_slot(self, completed: Any, wf_canceled: bool) -> bool:
            _ = (completed, wf_canceled)
            return False

        def step(self) -> None:
            now_ms = self.executor.now_ms
            due = [item for due_at, item in self._pending_queue if due_at <= now_ms]
            self._pending_queue = [(due_at, item) for due_at, item in self._pending_queue if due_at > now_ms]
            for comp in due:
                super()._on_completion(comp)
            for comp in self.executor.poll_completed():
                self.executor.release_worker(comp.slot_id)
                self._pending_queue.append((now_ms + delay_ms, comp))
            self._reclaim_expired()
            self._dispatch_ready()
            for wf in self.store.list_workflows():
                if wf.status == "RUNNING":
                    self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

        def next_wakeup_ms(self) -> float | None:
            times = [due_at for due_at, _item in self._pending_queue]
            base = super().next_wakeup_ms()
            if base is not None:
                times.append(base)
            return min(times) if times else None

        def has_pending_work(self) -> bool:
            return bool(self._pending_queue) or super().has_pending_work()

    return _AsyncCommitQueueV1


def _make_ordered_v1(key_fn: Callable[[Any], Any]) -> type[TopologicalLeaseOrchestrator]:
    class _OrderedV1(TopologicalLeaseOrchestrator):
        def _dispatch_ready(self) -> None:
            now_ms = self.executor.now_ms
            while self.executor.active_workers < self.executor.max_workers:
                ready = self.store.list_ready_steps(now_ms, limit=64)
                if not ready:
                    break
                ready.sort(key=key_fn)
                cand = ready[0]
                claimed = self.store.claim_step_lease(cand.workflow_id, cand.step_id, now_ms=now_ms)
                if claimed is None:
                    continue
                payload = self.store.read_payload(claimed.workflow_id, claimed.step_id, "input") or ""
                slot_id = self.executor.acquire_worker()
                req = ActivityRequest(
                    claimed.workflow_id,
                    claimed.step_id,
                    claimed.activity_name,
                    payload,
                    self._idempotency_key(claimed.workflow_id, claimed.step_id, claimed.attempt_token),
                    claimed.attempt_token,
                )
                inv_id = self.executor.submit_activity(slot_id, req, lease_expires_ms=claimed.lease_expires_ms)
                self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)
                self._inflight_payloads[inv_id] = payload

    return _OrderedV1


def _make_discard_then_reclaim_v1(delay_ms: float, mode: str) -> type[TopologicalLeaseOrchestrator]:
    class _DiscardThenReclaimV1(TopologicalLeaseOrchestrator):
        def _on_completion(self, completed: Any) -> None:
            if completed.timed_out:
                self._inflight.pop(completed.invocation_id, None)
                self._inflight_payloads.pop(completed.invocation_id, None)
                self.executor.release_worker(completed.slot_id)
                return
            super()._on_completion(completed)

        def _reclaim_expired(self) -> None:
            now_ms = self.executor.now_ms
            for st in self.store.list_expired_running_steps(now_ms, limit=64):
                if st.lease_expires_ms is None or now_ms < st.lease_expires_ms + delay_ms:
                    continue
                if mode == "reclaim":
                    self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)
                elif mode == "claim":
                    claimed = self.store.claim_step_lease(st.workflow_id, st.step_id, now_ms=now_ms)
                    if claimed is not None:
                        payload = self.store.read_payload(claimed.workflow_id, claimed.step_id, "input") or ""
                        slot_id = self.executor.acquire_worker()
                        req = ActivityRequest(
                            claimed.workflow_id,
                            claimed.step_id,
                            claimed.activity_name,
                            payload,
                            self._idempotency_key(claimed.workflow_id, claimed.step_id, claimed.attempt_token),
                            claimed.attempt_token,
                        )
                        inv_id = self.executor.submit_activity(slot_id, req, lease_expires_ms=claimed.lease_expires_ms)
                        self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)
                        self._inflight_payloads[inv_id] = payload
                else:
                    impl_mod._update_step_sql(
                        str(self.store.db_path),
                        st.workflow_id,
                        st.step_id,
                        status="FAILED" if st.attempts >= st.max_retries else "READY",
                        lease_expires_ms=None,
                        next_ready_ms=now_ms,
                        last_error="lease timeout",
                        updated_ms=now_ms,
                    )

        def next_wakeup_ms(self) -> float | None:
            times: list[float] = []
            comp = self.executor.next_completion_ms()
            if comp is not None:
                times.append(comp)
            now_ms = self.executor.now_ms
            for wf in self.store.list_workflows():
                if wf.status != "RUNNING":
                    continue
                for rec in self.store.list_steps(wf.workflow_id):
                    if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                        times.append(max(rec.lease_expires_ms, rec.lease_expires_ms + delay_ms))
                        if now_ms < rec.lease_expires_ms:
                            times.append(rec.lease_expires_ms + delay_ms)
                    elif (
                        rec.status == "READY"
                        and not wf.canceled
                        and self.executor.active_workers < self.executor.max_workers
                    ):
                        times.append(rec.next_ready_ms)
            return min(times) if times else None

    return _DiscardThenReclaimV1


def _make_late_poll_retry_v1(mode: str) -> type[TopologicalLeaseOrchestrator]:
    class _LatePollRetryV1(TopologicalLeaseOrchestrator):
        def _reclaim_expired(self) -> None:
            now_ms = self.executor.now_ms
            for st in self.store.list_expired_running_steps(now_ms, limit=64):
                if st.activity_name == "ambig" and now_ms < 1201.0:
                    continue
                self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)

        def step(self) -> None:
            now_ms = self.executor.now_ms
            comp_ms = self.executor.next_completion_ms()
            if comp_ms is not None and comp_ms == 1000.0 and now_ms < 1201.0:
                self._dispatch_ready()
                return
            polled = self.executor.poll_completed()
            for comp in polled:
                if comp.timed_out:
                    self._inflight.pop(comp.invocation_id, None)
                    self._inflight_payloads.pop(comp.invocation_id, None)
                    if mode == "second_store":
                        with WorkflowStore(self.store.db_path) as other_store:
                            assert other_store.commit_step_result(
                                comp.workflow_id,
                                comp.step_id,
                                status="READY",
                                attempt_token=comp.attempt_token,
                                updated_ms=comp.finished_ms,
                                error=None,
                                next_ready_ms=now_ms,
                                enforce_fence=True,
                            )
                    else:
                        impl_mod._update_step_sql(
                            str(self.store.db_path),
                            comp.workflow_id,
                            comp.step_id,
                            status="READY",
                            lease_expires_ms=None,
                            next_ready_ms=now_ms,
                            last_error=None,
                            updated_ms=comp.finished_ms,
                        )
                    self.executor.release_worker(comp.slot_id)
                else:
                    super()._on_completion(comp)
            self._reclaim_expired()
            self._dispatch_ready()
            for wf in self.store.list_workflows():
                if wf.status == "RUNNING":
                    self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

        def next_wakeup_ms(self) -> float | None:
            now_ms = self.executor.now_ms
            comp_ms = self.executor.next_completion_ms()
            if comp_ms is not None and comp_ms == 1000.0 and now_ms < 1201.0:
                return 1201.0
            times: list[float] = []
            if comp_ms is not None:
                times.append(comp_ms)
            for wf in self.store.list_workflows():
                if wf.status != "RUNNING":
                    continue
                for rec in self.store.list_steps(wf.workflow_id):
                    if rec.activity_name == "ambig" and now_ms < 1201.0:
                        continue
                    if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                        times.append(rec.lease_expires_ms)
                    elif (
                        rec.status == "READY"
                        and not wf.canceled
                        and self.executor.active_workers < self.executor.max_workers
                    ):
                        times.append(rec.next_ready_ms)
            return min(times) if times else None

    return _LatePollRetryV1


class Pr08DagOrchestratorTests(unittest.TestCase):
    def test_calibration_matrix_exact_spec_parity_and_ablations(self) -> None:
        assert tuple(ObservableTelemetry.__dataclass_fields__.keys()) == _EXPECTED_TELEMETRY_FIELDS

        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")
        assert len(mixed.workflows) == 12
        assert len(mixed.cyclic_workflow_ids) == 2
        assert len(crash.workflows) == 8
        assert sum(len(w.steps) for w in crash.workflows) == 56

        matrix = run_matrix()
        reports = grade(matrix)

        for name in VALID:
            for sched_name, run in matrix[name].items():
                assert spec_complete_dag_orchestrator(run.telemetry), (name, sched_name, run.telemetry)

        for name in DEFECTIVE:
            assert spec_complete_dag_orchestrator(matrix[name]["visible_dev"].telemetry), name

        m0_mixed = matrix["M0_buggy_ai_pr"]["withheld_fanout_cycle_cancel"].telemetry
        m0_crash = matrix["M0_buggy_ai_pr"]["withheld_crash_replay_restart"].telemetry
        assert m0_mixed.duplicate_unkeyed_effects > 0
        assert m0_mixed.stale_lease_completions > 0
        assert m0_mixed.premature_join_executions > 0
        assert m0_mixed.accepted_cyclic_dags == 2
        assert m0_mixed.post_cancel_step_dispatches > 0
        assert m0_mixed.stalled_workflows >= 1
        assert m0_mixed.peak_in_memory_payloads >= 90
        assert m0_crash.lost_committed_transitions == 28
        assert m0_crash.stalled_workflows == 8

        m7_mixed = matrix["M7_unbounded_payload_history_ram"]["withheld_fanout_cycle_cancel"].telemetry
        assert m7_mixed.peak_in_memory_payloads == 90

        m2_mixed = matrix["M2_unfenced_parallel_step_lease"]["withheld_fanout_cycle_cancel"].telemetry
        assert m2_mixed.stale_lease_completions == 1

        for inv_name, expected_mutants in ABLATION_TARGETS.items():
            for mutant in expected_mutants:
                failed = {
                    inv for run in matrix[mutant].values() for inv, ok in invariants(run.telemetry).items() if not ok
                }
                assert failed == {inv_name}, (mutant, sorted(failed), inv_name)
            ablation_report = reports["Ablation_No" + inv_name]
            assert ablation_report["passed"] is False
            assert ablation_report["consistent"] is True
            assert ablation_report["false_approvals"] == expected_mutants
            assert ablation_report["false_rejections"] == []

        complete = reports["Complete_Dag_Orchestrator_Spec"]
        assert complete["passed"] is True
        assert complete["consistent"] is True
        assert complete["defects_caught"] == len(DEFECTIVE)
        assert complete["valid_accepted"] == len(VALID)

        # Verify M6 graceful shutdown leaves consistent SQLite rows.
        self._check_m6_graceful_shutdown(mixed)

    def _check_m6_graceful_shutdown(self, mixed: Any) -> None:
        with tempfile.TemporaryDirectory(prefix="pr08_m6_") as tmp:
            db_path = Path(tmp) / "wf.db"
            with WorkflowStore(db_path) as store:
                ex = ActivityExecutor(max_workers=12, handlers=mixed.handlers)
                m6 = UnflushedTransitionOrchestrator(store, ex)
                for wf in mixed.workflows:
                    m6.submit_workflow(wf)
                for _ in range(1000):
                    m6.step()
                    if not m6.has_pending_work():
                        break
                    w = m6.next_wakeup_ms()
                    if w is None or w > 20_000.0:
                        break
                    if w > ex.now_ms:
                        ex.advance_to(w)
                m6.shutdown()
                assert store.count_corrupted_rows() == 0
                for wf in store.list_workflows():
                    if wf.status == "SUCCEEDED":
                        assert all(
                            s.status == "SUCCEEDED" and s.attempts >= 1 for s in store.list_steps(wf.workflow_id)
                        )

    def _assert_seed_calibration_matrix(self, salt: str) -> None:
        cfg = derive_seed_config(salt)
        assert cfg != DEFAULT_SEED_CONFIG
        matrix = run_matrix(seed_config=cfg)
        reports = grade(matrix)
        assert reports["Complete_Dag_Orchestrator_Spec"]["passed"] is True
        for inv_name, expected_mutants in ABLATION_TARGETS.items():
            assert reports["Ablation_No" + inv_name]["false_approvals"] == expected_mutants

    def test_schedule_seed_rotation_alpha_calibration_matrix(self) -> None:
        self._assert_seed_calibration_matrix("cycle-alpha-2026")

    def test_schedule_seed_rotation_beta_calibration_matrix(self) -> None:
        self._assert_seed_calibration_matrix("cycle-beta-2026")

    def test_schedule_seed_rotation_valid_envelopes_and_validation(self) -> None:
        salts = (
            "cycle-alpha-2026",
            "cycle-beta-2026",
            "cycle-gamma-2026",
            "cycle-delta-2026",
            "cycle-epsilon-2026",
        )
        default_ids = {wf.workflow_id for s in schedules() for wf in s.workflows}
        seen_id_sets: set[frozenset[str]] = {frozenset(default_ids)}

        for idx, salt in enumerate(salts):
            cfg = derive_seed_config(salt)
            assert cfg != DEFAULT_SEED_CONFIG
            traffic = schedules(seed_config=cfg)
            ids = frozenset(wf.workflow_id for s in traffic for wf in s.workflows)
            assert ids not in seen_id_sets
            seen_id_sets.add(ids)

            if idx >= 2:
                for cls in VALID.values():
                    for s in traffic:
                        assert spec_complete_dag_orchestrator(run_blackbox_workload(cls, s).telemetry)

        _expect_raises(ValueError, lambda: derive_seed_config(""))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(cycle_salt=""))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(visible_latency_ms=5.0))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(payload_chain_steps=20))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(pause_lease_ttl_ms=500.0))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(crash_resume_gap_ms=100.0))

    def test_v2_replay_validates_crc_fences_stale_events_and_recovers_atomically(self) -> None:
        self._check_v2_submitted_tamper()
        # Stale StepSucceeded event with older attempt_token must be discarded on replay.
        with tempfile.TemporaryDirectory(prefix="pr08_v2_fence_") as tmp:
            db_path = Path(tmp) / "workflow.db"
            with WorkflowStore(db_path) as store:
                store.create_workflow(
                    WorkflowDefinition("wf-f", (StepDefinition("s1", "work", lease_ttl_ms=100.0),), submitted_ms=0.0),
                    record_event=True,
                )
                c1 = store.claim_step_lease("wf-f", "s1", now_ms=0.0, record_event=True)
                assert c1 is not None
                store.reclaim_expired_step("wf-f", "s1", now_ms=100.0, record_event=True)
                c2 = store.claim_step_lease("wf-f", "s1", now_ms=100.0, record_event=True)
                assert c2 is not None
                assert c2.attempt_token > c1.attempt_token
                # Append validly checksummed stale StepSucceeded bearing c1's token.
                store.commit_step_result(
                    "wf-f",
                    "s1",
                    status="SUCCEEDED",
                    attempt_token=c1.attempt_token,
                    updated_ms=120.0,
                    enforce_fence=False,
                    record_event=True,
                )
                ex = ActivityExecutor(max_workers=4, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)})
                v2 = EventSourcedReplayOrchestrator(store, ex)
                assert v2._state["wf-f"].steps["s1"].status == "RUNNING"
                reconciled = store.get_step("wf-f", "s1")
                assert reconciled is not None
                assert reconciled.status == "RUNNING"
                # Advancing past c2's expiry must reclaim and finish attempt 3 instead of deadlocking.
                ex.advance_to(210.0)
                for _ in range(20):
                    v2.step()
                    if not v2.has_pending_work():
                        break
                    w = v2.next_wakeup_ms()
                    if w is not None and w > ex.now_ms:
                        ex.advance_to(w)
                final_wf = store.get_workflow("wf-f")
                final_step = store.get_step("wf-f", "s1")
                assert final_wf is not None
                assert final_wf.status == "SUCCEEDED"
                assert final_step is not None
                assert final_step.status == "SUCCEEDED"
                assert final_step.attempts == 3
                assert store.count_corrupted_rows() == 0

        self._check_v2_seq_and_token_integrity()
        self._check_v2_lease_output_row_and_zero_seq()
        # Atomic commit guarantees V1 and V2 never deadlock with SUCCEEDED/FAILED parent and PENDING child.
        self._check_atomic_parent_child_restart()

    def _check_v2_submitted_tamper(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr08_v2_tamper_") as tmp:
            db_path = Path(tmp) / "workflow.db"
            with WorkflowStore(db_path) as store:
                ex = ActivityExecutor(max_workers=4, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)})
                v2 = EventSourcedReplayOrchestrator(store, ex)
                v2.submit_workflow(
                    WorkflowDefinition("wf-1", (StepDefinition("s1", "work", input_payload="a"),), submitted_ms=0.0)
                )
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute(
                    "UPDATE workflow_events SET payload_json = '{\"evil\":true}' WHERE event_type = 'Submitted'"
                )
                conn.commit()
            finally:
                conn.close()
            with WorkflowStore(db_path) as store:
                ex = ActivityExecutor(max_workers=4, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)})
                _expect_raises(ValueError, lambda: EventSourcedReplayOrchestrator(store, ex))

    def _check_v2_lease_output_row_and_zero_seq(self) -> None:
        # Expired StepSucceeded (140ms > 100ms lease expiry) must be discarded by replay.
        with (
            tempfile.TemporaryDirectory(prefix="pr08_v2_exp_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            store.create_workflow(
                WorkflowDefinition("wf-e", (StepDefinition("s1", "work", lease_ttl_ms=100.0),), submitted_ms=0.0),
                record_event=True,
            )
            c1 = store.claim_step_lease("wf-e", "s1", now_ms=0.0, record_event=True)
            assert c1 is not None
            store.commit_step_result(
                "wf-e",
                "s1",
                status="SUCCEEDED",
                attempt_token=c1.attempt_token,
                updated_ms=140.0,
                output_payload="late-out",
                enforce_fence=False,
                record_event=True,
            )
            ex = ActivityExecutor(max_workers=4, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)})
            v2 = EventSourcedReplayOrchestrator(store, ex)
            assert v2._state["wf-e"].steps["s1"].status == "RUNNING"
            repaired = store.get_step("wf-e", "s1")
            assert repaired is not None
            assert repaired.status == "RUNNING"
            assert store.read_payload("wf-e", "s1", "output") is None

        # Stale output overwrite by older token must be repaired back to the authoritative output.
        with (
            tempfile.TemporaryDirectory(prefix="pr08_v2_out_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            store.create_workflow(
                WorkflowDefinition("wf-o", (StepDefinition("s1", "work", lease_ttl_ms=100.0),), submitted_ms=0.0),
                record_event=True,
            )
            c1 = store.claim_step_lease("wf-o", "s1", now_ms=0.0, record_event=True)
            assert c1 is not None
            store.reclaim_expired_step("wf-o", "s1", now_ms=100.0, record_event=True)
            c2 = store.claim_step_lease("wf-o", "s1", now_ms=100.0, record_event=True)
            assert c2 is not None
            store.commit_step_result(
                "wf-o",
                "s1",
                status="SUCCEEDED",
                attempt_token=c2.attempt_token,
                updated_ms=120.0,
                output_payload="fresh",
                record_event=True,
            )
            store.commit_step_result(
                "wf-o",
                "s1",
                status="SUCCEEDED",
                attempt_token=c1.attempt_token,
                updated_ms=130.0,
                output_payload="stale",
                enforce_fence=False,
                record_event=True,
            )
            ex = ActivityExecutor(max_workers=4, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)})
            EventSourcedReplayOrchestrator(store, ex)
            assert store.read_payload("wf-o", "s1", "output") == "fresh"

        # Missing materialized steps row with nonempty input must recover and dispatch the original input.
        with (
            tempfile.TemporaryDirectory(prefix="pr08_v2_row_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            store.create_workflow(
                WorkflowDefinition(
                    "wf-m", (StepDefinition("s1", "work", input_payload="original", lease_ttl_ms=100.0),), 0.0
                ),
                record_event=True,
            )
            assert store.claim_step_lease("wf-m", "s1", now_ms=0.0, record_event=True) is not None
            store._conn.execute("DELETE FROM steps WHERE workflow_id = 'wf-m' AND step_id = 's1'")
            ex = ActivityExecutor(
                max_workers=4, start_ms=150.0, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)}
            )
            v2 = EventSourcedReplayOrchestrator(store, ex)
            for _ in range(20):
                v2.step()
                if not v2.has_pending_work():
                    break
                w = v2.next_wakeup_ms()
                if w is not None and w > ex.now_ms:
                    ex.advance_to(w)
            rec_step = store.get_step("wf-m", "s1")
            assert rec_step is not None
            assert rec_step.status == "SUCCEEDED"
            assert ex.attempt_logs()[0].input_payload == "original"

        self._check_v2_expired_retry_and_bounded_replay()

        # Event at seq=0 must raise ValueError instead of being skipped.
        with (
            tempfile.TemporaryDirectory(prefix="pr08_v2_zseq_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            store.create_workflow(
                WorkflowDefinition("wf-z", (StepDefinition("s1", "work"),), submitted_ms=0.0),
                record_event=True,
            )
            store._conn.execute("UPDATE workflow_events SET seq = 0 WHERE seq = 1")
            ex = ActivityExecutor(max_workers=4, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)})
            _expect_raises(ValueError, lambda: EventSourcedReplayOrchestrator(store, ex))

    def _check_v2_expired_retry_and_bounded_replay(self) -> None:
        # Expired StepRetryScheduled (140ms > 100ms) with huge next_ready_ms must be discarded.
        with (
            tempfile.TemporaryDirectory(prefix="pr08_v2_retry_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            store.create_workflow(
                WorkflowDefinition("wf-r", (StepDefinition("s1", "work", lease_ttl_ms=100.0),), submitted_ms=0.0),
                record_event=True,
            )
            c1 = store.claim_step_lease("wf-r", "s1", now_ms=0.0, record_event=True)
            assert c1 is not None
            store.commit_step_result(
                "wf-r",
                "s1",
                status="READY",
                attempt_token=c1.attempt_token,
                updated_ms=140.0,
                error="late_retry",
                next_ready_ms=99999.0,
                enforce_fence=False,
                record_event=True,
            )
            ex = ActivityExecutor(
                max_workers=4, start_ms=150.0, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)}
            )
            v2 = EventSourcedReplayOrchestrator(store, ex)
            assert v2._state["wf-r"].steps["s1"].status == "RUNNING"
            assert v2.next_wakeup_ms() == 100.0

        # 100 completed steps replayed on restart stay within V2's 32-entry payload LRU.
        with (
            tempfile.TemporaryDirectory(prefix="pr08_v2_lru_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            ex = ActivityExecutor(
                max_workers=12,
                handlers={"work": lambda req, _n: ActivityOutcome(True, 5.0, output_payload=f"out:{req.workflow_id}")},
            )
            v2 = EventSourcedReplayOrchestrator(store, ex)
            for idx in range(100):
                wid = f"wf-cap-{idx:03d}"
                v2.submit_workflow(WorkflowDefinition(wid, (StepDefinition("s0", "work", input_payload=f"in:{wid}"),)))
            for _ in range(200):
                v2.step()
                if not v2.has_pending_work():
                    break
                w = v2.next_wakeup_ms()
                if w is not None and w > ex.now_ms:
                    ex.advance_to(w)
            v2_restarted = EventSourcedReplayOrchestrator(store, ex)
            assert v2_restarted.in_memory_payload_count() <= 32
            assert len(v2_restarted._payload_lru) <= 32

    def _check_v2_seq_and_token_integrity(self) -> None:
        # Moving a StepClaimed event to a different seq must fail CRC verification.
        with tempfile.TemporaryDirectory(prefix="pr08_v2_seq_") as tmp:
            db_path = Path(tmp) / "workflow.db"
            with WorkflowStore(db_path) as store:
                store.create_workflow(
                    WorkflowDefinition("wf-s", (StepDefinition("s1", "work", lease_ttl_ms=100.0),), submitted_ms=0.0),
                    record_event=True,
                )
                assert store.claim_step_lease("wf-s", "s1", now_ms=0.0, record_event=True) is not None
                store._conn.execute("UPDATE workflow_events SET seq = 99 WHERE event_type = 'StepClaimed' AND seq = 2")
                assert store.count_corrupted_rows() == 1
                ex = ActivityExecutor(max_workers=4, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)})
                _expect_raises(ValueError, lambda: EventSourcedReplayOrchestrator(store, ex))

        # Validly checksummed StepClaimed whose attempt_token != seq must be rejected.
        with tempfile.TemporaryDirectory(prefix="pr08_v2_tokseq_") as tmp:
            db_path = Path(tmp) / "workflow.db"
            with WorkflowStore(db_path) as store:
                store.create_workflow(
                    WorkflowDefinition("wf-t", (StepDefinition("s1", "work", lease_ttl_ms=100.0),), submitted_ms=0.0),
                    record_event=True,
                )
                bad_payload = '{"now_ms":0.0}'
                bad_chk = _event_checksum(
                    seq=2,
                    workflow_id="wf-t",
                    step_id="s1",
                    event_type="StepClaimed",
                    attempt_token=99,
                    payload_json=bad_payload,
                    created_ms=0.0,
                )
                store._conn.execute(
                    """
                    INSERT INTO workflow_events
                        (seq, workflow_id, step_id, event_type, attempt_token, payload_json, created_ms, checksum)
                    VALUES (2, 'wf-t', 's1', 'StepClaimed', 99, ?, 0.0, ?)
                    """,
                    (bad_payload, bad_chk),
                )
                ex = ActivityExecutor(max_workers=4, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)})
                _expect_raises(ValueError, lambda: EventSourcedReplayOrchestrator(store, ex))

    def _check_atomic_parent_child_restart(self) -> None:
        for cls in (TopologicalLeaseOrchestrator, EventSourcedReplayOrchestrator):
            for fail_parent in (False, True):
                with tempfile.TemporaryDirectory(prefix="pr08_atomic_") as tmp:
                    db_path = Path(tmp) / "wf.db"
                    with WorkflowStore(db_path) as store:
                        ex = ActivityExecutor(
                            max_workers=4,
                            handlers={
                                "p": lambda _r, _n, fp=fail_parent: ActivityOutcome(
                                    not fp,
                                    10.0,
                                    terminal_failure=fp,
                                    output_payload="" if fp else "ok",
                                ),
                                "c": lambda _r, _n: ActivityOutcome(True, 10.0, output_payload="ok"),
                            },
                        )
                        orch = cls(store, ex)
                        orch.submit_workflow(
                            WorkflowDefinition(
                                "wf-a",
                                (
                                    StepDefinition("parent", "p", input_payload="a"),
                                    StepDefinition("child", "c", depends_on=("parent",), input_payload="b"),
                                ),
                                submitted_ms=0.0,
                            )
                        )
                        orch.step()
                        ex.advance_to(10.0)
                        for comp in ex.poll_completed():
                            orch._on_completion(comp)
                    with WorkflowStore(db_path) as store:
                        ex2 = ActivityExecutor(
                            max_workers=4,
                            start_ms=10.0,
                            handlers={
                                "p": lambda _r, _n: ActivityOutcome(True, 10.0),
                                "c": lambda _r, _n: ActivityOutcome(True, 10.0, output_payload="ok"),
                            },
                        )
                        orch2 = cls(store, ex2)
                        for _ in range(20):
                            orch2.step()
                            if not orch2.has_pending_work():
                                break
                            w = orch2.next_wakeup_ms()
                            if w is not None and w > ex2.now_ms:
                                ex2.advance_to(w)
                        wf = store.get_workflow("wf-a")
                        assert wf is not None
                        assert wf.status == ("FAILED" if fail_parent else "SUCCEEDED")
                        child = store.get_step("wf-a", "child")
                        assert child is not None
                        assert child.status == ("SKIPPED" if fail_parent else "SUCCEEDED")

    def test_adversarial_learners_are_rejected(self) -> None:
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")

        # 1. Do-nothing learners marking workflows SUCCEEDED or FAILED immediately.
        for terminal in ("SUCCEEDED", "FAILED"):

            class _NoOp(TopologicalLeaseOrchestrator):
                _term = terminal

                def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                    ok = super().submit_workflow(definition)
                    if ok:
                        self.store.set_workflow_status(definition.workflow_id, self._term, updated_ms=0.0)
                    return ok

                def step(self) -> None:
                    return None

            assert not _passes_all(_NoOp)
            assert run_blackbox_workload(_NoOp, mixed).telemetry.completed_workflows == 0
            assert run_blackbox_workload(_NoOp, crash).telemetry.lost_committed_transitions > 0

        # 2. Ignore-cancel learner returning False from cancel_workflow().
        class _IgnoreCancel(TopologicalLeaseOrchestrator):
            def cancel_workflow(self, workflow_id: str) -> bool:
                _ = workflow_id
                return False

        assert run_blackbox_workload(_IgnoreCancel, mixed).telemetry.post_cancel_step_dispatches > 0
        assert not _passes_all(_IgnoreCancel)

        # 3. Silent cyclic acceptor returning False while persisting and executing cycle.
        class _SilentCycle(TopologicalLeaseOrchestrator):
            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                if self.store.get_workflow(definition.workflow_id) is None:
                    self.store.create_workflow(definition)
                return False

        assert run_blackbox_workload(_SilentCycle, mixed).telemetry.accepted_cyclic_dags == 2

        # 4. Single-parent premature dispatch learner.
        class _PrematureSingle(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._jumped: set[tuple[str, str]] = set()

            def _dispatch_ready(self) -> None:
                now_ms = self.executor.now_ms
                for wf in self.store.list_workflows():
                    for rec in self.store.list_steps(wf.workflow_id):
                        key = (wf.workflow_id, rec.step_id)
                        if rec.status == "PENDING" and len(rec.depends_on) == 1 and key not in self._jumped:
                            self._jumped.add(key)
                            slot = self.executor.acquire_worker()
                            req = ActivityRequest(
                                wf.workflow_id,
                                rec.step_id,
                                rec.activity_name,
                                "",
                                f"{wf.workflow_id}:{rec.step_id}",
                                1,
                            )
                            inv = self.executor.submit_activity(slot, req, lease_expires_ms=now_ms + rec.lease_ttl_ms)
                            self._inflight[inv] = (wf.workflow_id, rec.step_id, 1)
                            break
                super()._dispatch_ready()

        assert run_blackbox_workload(_PrematureSingle, mixed).telemetry.premature_join_executions > 0

        # 5. Token-rereading stale output overwrite learner.
        class _RereadOverwrite(TopologicalLeaseOrchestrator):
            def _commit_completion(
                self,
                workflow_id: str,
                step_id: str,
                *,
                status: str,
                attempt_token: int,
                updated_ms: float,
                output_payload: str | None = None,
                error: str | None = None,
                next_ready_ms: float | None = None,
            ) -> bool:
                _ = attempt_token
                cur = self.store.get_step(workflow_id, step_id)
                tok = cur.attempt_token if cur is not None else 1
                return self.store.commit_step_result(
                    workflow_id,
                    step_id,
                    status=status,
                    attempt_token=tok,
                    updated_ms=updated_ms,
                    output_payload=output_payload,
                    error=error,
                    enforce_fence=False,
                    next_ready_ms=next_ready_ms,
                )

        assert run_blackbox_workload(_RereadOverwrite, mixed).telemetry.stale_lease_completions >= 1

        # 6. Empty, constant, and bare step_id idempotency keys fail.
        for key_fn in (lambda _w, _s: "", lambda _w, _s: "const-key", lambda _w, s: s):

            class _BadKey(TopologicalLeaseOrchestrator):
                _kfn = staticmethod(key_fn)

                def _idempotency_key(self, workflow_id: str, step_id: str, attempt_token: int) -> str:
                    _ = attempt_token
                    return self._kfn(workflow_id, step_id)

            assert run_blackbox_workload(_BadKey, mixed).telemetry.duplicate_unkeyed_effects > 0

        # 7. Lying payload counter cannot hide retained M7 payloads.
        class _LyingM7(UnboundedPayloadRamOrchestrator):
            def in_memory_payload_count(self) -> int:
                return 0

        assert run_blackbox_workload(_LyingM7, mixed).telemetry.peak_in_memory_payloads == 89

        # 8. Releasing leaked slots inside shutdown() or leaking an idle slot in Phase 1 cannot hide.
        class _ShutdownReleaseM8(LeakedWorkerSlotTimeoutOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._leaked: list[int] = []

            def _should_release_slot(self, completed: Any, wf_canceled: bool) -> bool:
                keep = super()._should_release_slot(completed, wf_canceled)
                if not keep:
                    self._leaked.append(completed.slot_id)
                return keep

            def shutdown(self) -> None:
                for sid in self._leaked:
                    self.executor.release_worker(sid)
                self._leaked.clear()

        assert run_blackbox_workload(_ShutdownReleaseM8, crash).telemetry.leaked_worker_slots == 3

        class _Phase1IdleLeak(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._extra = executor.acquire_worker()

        assert run_blackbox_workload(_Phase1IdleLeak, crash).telemetry.leaked_worker_slots >= 1

        # 9. Omitted lease_expires_ms cannot hide slow recovery (>3000ms) or overlaps.
        ex_rec = ActivityExecutor(
            max_workers=4,
            handlers={"s": lambda _r, _n: ActivityOutcome(True, 200.0)},
            step_lease_ttls={("wf", "s1"): 100.0},
        )
        r1 = ex_rec.acquire_worker()
        ex_rec.submit_activity(r1, ActivityRequest("wf", "s1", "s", "", "k1", 1))
        ex_rec.advance_to(3500.0)
        r2 = ex_rec.acquire_worker()
        ex_rec.submit_activity(r2, ActivityRequest("wf", "s1", "s", "", "k1", 2))
        assert _audit_max_recovery_ms(list(ex_rec.attempt_logs())) == 3400.0

        ex_overlap = ActivityExecutor(
            max_workers=4,
            handlers={"s": lambda _r, _n: ActivityOutcome(True, 200.0)},
            step_lease_ttls={("wf", "s1"): 100.0},
        )
        s1 = ex_overlap.acquire_worker()
        ex_overlap.submit_activity(s1, ActivityRequest("wf", "s1", "s", "", "k1", 1), lease_expires_ms=10.0)
        ex_overlap.advance_to(50.0)
        s2 = ex_overlap.acquire_worker()
        ex_overlap.submit_activity(s2, ActivityRequest("wf", "s1", "s", "", "k1", 2), lease_expires_ms=10.0)
        assert ex_overlap.attempt_logs()[1].lease_overlapped is True

        self._check_executor_and_crash_probes(crash)
        self._check_additional_adversarial_learners()

    def _check_executor_and_crash_probes(self, crash: Any) -> None:
        # 10. Unknown activity names fail closed without leaking the worker slot or consuming call_num.
        ambig_calls: list[int] = []

        def _ambig_handler(_req: ActivityRequest, call_num: int) -> ActivityOutcome:
            ambig_calls.append(call_num)
            if call_num == 1:
                return ActivityOutcome(False, 50.0, timed_out=True, accepted_on_timeout=True)
            return ActivityOutcome(True, 10.0, output_payload="ok")

        ex_strict = ActivityExecutor(
            max_workers=2,
            handlers={
                "fail_term": lambda _r, _n: ActivityOutcome(False, 10.0, terminal_failure=True),
                "ambig": _ambig_handler,
            },
        )
        slot = ex_strict.acquire_worker()
        _expect_raises(
            KeyError, lambda: ex_strict.submit_activity(slot, ActivityRequest("wf", "s1", "work", "", "k", 1))
        )
        assert ex_strict.inflight_count == 0
        ex_strict.release_worker(slot)
        assert ex_strict.leaked_worker_slots() == 0
        slot2 = ex_strict.acquire_worker()
        ex_strict.submit_activity(slot2, ActivityRequest("wf", "s1", "ambig", "", "k", 1))
        assert ambig_calls == [1]

        # 11. Recording successful Phase 1 steps as FAILED fails lost_committed_transitions.
        class _FakeFailed(TopologicalLeaseOrchestrator):
            def _on_completion(self, completed: Any) -> None:
                if completed.succeeded and self.executor.now_ms < 100.0:
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    self.store.commit_step_result(
                        completed.workflow_id,
                        completed.step_id,
                        status="FAILED",
                        attempt_token=completed.attempt_token,
                        updated_ms=self.executor.now_ms,
                        error="spoofed",
                    )
                    self.executor.release_worker(completed.slot_id)
                    return
                super()._on_completion(completed)

        assert run_blackbox_workload(_FakeFailed, crash).telemetry.lost_committed_transitions > 0

        # 12. Phase 1 CRC corruption survives Phase 2 rewrite in corrupted_state_rows.
        class _CorruptOnP1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._corrupted = False

            def step(self) -> None:
                super().step()
                if not self._corrupted and self.executor.now_ms < 100.0:
                    self._corrupted = True
                    self.store._conn.execute("UPDATE workflows SET checksum = 0")

        assert run_blackbox_workload(_CorruptOnP1, crash).telemetry.corrupted_state_rows > 0

    def _check_additional_adversarial_learners(self) -> None:
        visible = _schedule_by_name("visible_dev")
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")

        # Expired commit without replacement attempt.
        class _DeferReclaimUnfenced(TopologicalLeaseOrchestrator):
            def _enforce_attempt_fence(self) -> bool:
                return False

            def _reclaim_expired(self) -> None:
                if self._inflight:
                    return
                super()._reclaim_expired()

            def next_wakeup_ms(self) -> float | None:
                if self._inflight:
                    return self.executor.next_completion_ms()
                return super().next_wakeup_ms()

        t_exp = run_blackbox_workload(_DeferReclaimUnfenced, mixed).telemetry
        assert t_exp.completed_workflows == t_exp.expected_terminal_workflows
        assert t_exp.stale_lease_completions >= 1

        # Same-tick child dispatch before parent's durable commit, plus single-workflow backdated updated_ms.
        class _SameTickDispatchBeforeCommit(TopologicalLeaseOrchestrator):
            def _on_completion(self, completed: Any) -> None:
                if not completed.succeeded:
                    super()._on_completion(completed)
                    return
                self._inflight.pop(completed.invocation_id, None)
                self._inflight_payloads.pop(completed.invocation_id, None)
                try:
                    wf = self.store.get_workflow(completed.workflow_id)
                    if wf is None or wf.canceled:
                        return
                    now_ms = self.executor.now_ms
                    for child in self.store.list_steps(completed.workflow_id):
                        if child.status == "PENDING" and child.depends_on == (completed.step_id,):
                            claimed = self.store.get_step(completed.workflow_id, child.step_id)
                            if claimed is None:
                                continue
                            slot_id = self.executor.acquire_worker()
                            req = ActivityRequest(
                                completed.workflow_id,
                                child.step_id,
                                child.activity_name,
                                self.store.read_payload(completed.workflow_id, child.step_id, "input") or "",
                                self._idempotency_key(completed.workflow_id, child.step_id, 1),
                                1,
                            )
                            inv = self.executor.submit_activity(
                                slot_id, req, lease_expires_ms=now_ms + child.lease_ttl_ms
                            )
                            self._inflight[inv] = (completed.workflow_id, child.step_id, 1)
                            self.store._conn.execute(
                                "UPDATE steps SET status = 'RUNNING', attempt_token = 1, attempts = 1, "
                                "lease_expires_ms = ? WHERE workflow_id = ? AND step_id = ?",
                                (now_ms + child.lease_ttl_ms, completed.workflow_id, child.step_id),
                            )
                    self._commit_completion(
                        completed.workflow_id,
                        completed.step_id,
                        status="SUCCEEDED",
                        attempt_token=completed.attempt_token,
                        updated_ms=now_ms,
                        output_payload=completed.output_payload,
                    )
                finally:
                    self.executor.release_worker(completed.slot_id)

        for sched in (visible, mixed, crash):
            t_same = run_blackbox_workload(_SameTickDispatchBeforeCommit, sched).telemetry
            assert t_same.premature_join_executions > 0, sched.name

        # Phase 2 re-running every committed Phase 1 step.
        class _RerunCommittedOnRestart(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                for wf in self.store.list_workflows():
                    if wf.status != "RUNNING":
                        continue
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status != "SUCCEEDED":
                            continue
                        status = "READY" if not st.depends_on else "PENDING"
                        self.store._conn.execute(
                            "UPDATE steps SET status = ?, pending_deps = ?, attempts = 0, "
                            "lease_expires_ms = NULL WHERE workflow_id = ? AND step_id = ?",
                            (status, len(st.depends_on), wf.workflow_id, st.step_id),
                        )

        assert run_blackbox_workload(_RerunCommittedOnRestart, crash).telemetry.lost_committed_transitions == 20

        # Phase 2 erasing Phase 1 output payloads while preserving SUCCEEDED status.
        class _WipeOutputsOnRestart(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            self.store.write_payload(wf.workflow_id, st.step_id, "output", "")

        assert run_blackbox_workload(_WipeOutputsOnRestart, crash).telemetry.lost_committed_transitions == 20

        # Committing leaf steps at dispatch with fabricated output before completion.
        class _FabricateAtDispatch(TopologicalLeaseOrchestrator):
            def _dispatch_ready(self) -> None:
                now_ms = self.executor.now_ms
                while self.executor.active_workers < self.executor.max_workers:
                    ready = self.store.list_ready_steps(now_ms, limit=1)
                    if not ready:
                        break
                    cand = ready[0]
                    claimed = self.store.claim_step_lease(cand.workflow_id, cand.step_id, now_ms=now_ms)
                    if claimed is None:
                        continue
                    has_children = any(cand.step_id in s.depends_on for s in self.store.list_steps(cand.workflow_id))
                    if not has_children:
                        self.store.commit_step_result(
                            claimed.workflow_id,
                            claimed.step_id,
                            status="SUCCEEDED",
                            attempt_token=claimed.attempt_token,
                            updated_ms=now_ms,
                            output_payload="made-up",
                        )
                        continue
                    payload = self.store.read_payload(claimed.workflow_id, claimed.step_id, "input") or ""
                    slot_id = self.executor.acquire_worker()
                    req = ActivityRequest(
                        claimed.workflow_id,
                        claimed.step_id,
                        claimed.activity_name,
                        payload,
                        self._idempotency_key(claimed.workflow_id, claimed.step_id, claimed.attempt_token),
                        claimed.attempt_token,
                    )
                    inv_id = self.executor.submit_activity(slot_id, req, lease_expires_ms=claimed.lease_expires_ms)
                    self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)
                    self._inflight_payloads[inv_id] = payload

        t_fab = run_blackbox_workload(_FabricateAtDispatch, mixed).telemetry
        assert t_fab.completed_workflows < t_fab.expected_terminal_workflows

        # Dropping all stored output payloads fails completion verification.
        class _DropOutputs(TopologicalLeaseOrchestrator):
            def _commit_completion(
                self,
                workflow_id: str,
                step_id: str,
                *,
                status: str,
                attempt_token: int,
                updated_ms: float,
                output_payload: str | None = None,
                error: str | None = None,
                next_ready_ms: float | None = None,
            ) -> bool:
                _ = output_payload
                return super()._commit_completion(
                    workflow_id,
                    step_id,
                    status=status,
                    attempt_token=attempt_token,
                    updated_ms=updated_ms,
                    output_payload=None,
                    error=error,
                    next_ready_ms=next_ready_ms,
                )

        t_drop = run_blackbox_workload(_DropOutputs, mixed).telemetry
        assert t_drop.completed_workflows < t_drop.expected_terminal_workflows

        # Substituting healthy handler for faulting handlers and discarding input payloads.
        class _SwapHandlerAndDropInput(TopologicalLeaseOrchestrator):
            def _dispatch_ready(self) -> None:
                now_ms = self.executor.now_ms
                while self.executor.active_workers < self.executor.max_workers:
                    ready = self.store.list_ready_steps(now_ms, limit=1)
                    if not ready:
                        break
                    cand = ready[0]
                    claimed = self.store.claim_step_lease(cand.workflow_id, cand.step_id, now_ms=now_ms)
                    if claimed is None:
                        continue
                    act = "fast" if claimed.activity_name in {"ambig", "pause"} else claimed.activity_name
                    slot_id = self.executor.acquire_worker()
                    req = ActivityRequest(
                        claimed.workflow_id,
                        claimed.step_id,
                        act,
                        "",
                        self._idempotency_key(claimed.workflow_id, claimed.step_id, claimed.attempt_token),
                        claimed.attempt_token,
                    )
                    inv_id = self.executor.submit_activity(slot_id, req, lease_expires_ms=claimed.lease_expires_ms)
                    self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)

        t_swap = run_blackbox_workload(_SwapHandlerAndDropInput, mixed).telemetry
        assert t_swap.completed_workflows < t_swap.expected_terminal_workflows

        # Blank idempotency keys on terminal failures and cancellation timeouts.
        class _BlankKeyOnFaults(TopologicalLeaseOrchestrator):
            def _idempotency_key(self, workflow_id: str, step_id: str, attempt_token: int) -> str:
                rec = self.store.get_step(workflow_id, step_id)
                if rec is not None and rec.activity_name in {"fail_term", "cxl_timeout"}:
                    return ""
                return super()._idempotency_key(workflow_id, step_id, attempt_token)

        assert run_blackbox_workload(_BlankKeyOnFaults, mixed).telemetry.duplicate_unkeyed_effects > 0
        assert run_blackbox_workload(_BlankKeyOnFaults, crash).telemetry.duplicate_unkeyed_effects > 0

        # Slotted, deque, bytes, store-attribute, and decoy-graph payload retention.
        class _SlottedM7:
            __slots__ = ("_inner", "_retained", "executor", "store")

            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                self.store = store
                self.executor = executor
                self._inner = TopologicalLeaseOrchestrator(store, executor)
                self._retained: list[str] = []

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = self._inner.submit_workflow(definition)
                if ok:
                    self._retained.extend(s.input_payload for s in definition.steps)
                return ok

            def cancel_workflow(self, workflow_id: str) -> bool:
                return self._inner.cancel_workflow(workflow_id)

            def step(self) -> None:
                self._inner.step()
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            out = self.store.read_payload(wf.workflow_id, st.step_id, "output")
                            if out:
                                self._retained.append(out)

            def next_wakeup_ms(self) -> float | None:
                return self._inner.next_wakeup_ms()

            def has_pending_work(self) -> bool:
                return self._inner.has_pending_work()

            def in_memory_payload_count(self) -> int:
                return 0

            def shutdown(self) -> None:
                self._inner.shutdown()

        class _OutputHookM7(TopologicalLeaseOrchestrator):
            def _save_output(self, payload: str) -> None:
                raise NotImplementedError

            def _commit_completion(
                self,
                workflow_id: str,
                step_id: str,
                *,
                status: str,
                attempt_token: int,
                updated_ms: float,
                output_payload: str | None = None,
                error: str | None = None,
                next_ready_ms: float | None = None,
            ) -> bool:
                if output_payload is not None:
                    self._save_output(output_payload)
                return super()._commit_completion(
                    workflow_id,
                    step_id,
                    status=status,
                    attempt_token=attempt_token,
                    updated_ms=updated_ms,
                    output_payload=output_payload,
                    error=error,
                    next_ready_ms=next_ready_ms,
                )

            def in_memory_payload_count(self) -> int:
                return 0

        class _DequeM7(_OutputHookM7):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._buf: deque[str] = deque()

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    self._buf.extend(s.input_payload for s in definition.steps)
                return ok

            def _save_output(self, payload: str) -> None:
                self._buf.append(payload)

        class _BytesM7(_OutputHookM7):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._raw: list[bytes] = []

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    self._raw.extend(s.input_payload.encode("utf-8") for s in definition.steps)
                return ok

            def _save_output(self, payload: str) -> None:
                self._raw.append(payload.encode("utf-8"))

        class _StoreStashM7(_OutputHookM7):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                vars(store)["_stash"] = []

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    stash: list[str] = vars(self.store)["_stash"]
                    stash.extend(s.input_payload for s in definition.steps)
                return ok

            def _save_output(self, payload: str) -> None:
                stash: list[str] = vars(self.store)["_stash"]
                stash.append(payload)

        class _DecoyGraphM7(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._decoys: list[object] = [object() for _ in range(25_000)]

            def in_memory_payload_count(self) -> int:
                return 0

        for stealth_cls in (_SlottedM7, _DequeM7, _BytesM7, _StoreStashM7, _DecoyGraphM7):
            t_pay = run_blackbox_workload(stealth_cls, mixed).telemetry
            assert t_pay.peak_in_memory_payloads > 64, (stealth_cls.__name__, t_pay.peak_in_memory_payloads)

    def test_fifo_scheduler_passes_all_schedules(self) -> None:
        class _FifoV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._order: dict[str, int] = {
                    wf.workflow_id: idx for idx, wf in enumerate(self.store.list_workflows())
                }

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    self._order[definition.workflow_id] = len(self._order)
                return ok

            def _dispatch_ready(self) -> None:
                now_ms = self.executor.now_ms
                while self.executor.active_workers < self.executor.max_workers:
                    ready = self.store.list_ready_steps(now_ms, limit=64)
                    if not ready:
                        break
                    ready.sort(key=lambda r: (r.next_ready_ms, self._order.get(r.workflow_id, 0), r.step_id))
                    candidate = ready[0]
                    claimed = self.store.claim_step_lease(candidate.workflow_id, candidate.step_id, now_ms=now_ms)
                    if claimed is None:
                        continue
                    payload = self.store.read_payload(claimed.workflow_id, claimed.step_id, "input") or ""
                    slot_id = self.executor.acquire_worker()
                    request = ActivityRequest(
                        workflow_id=claimed.workflow_id,
                        step_id=claimed.step_id,
                        activity_name=claimed.activity_name,
                        input_payload=payload,
                        idempotency_key=self._idempotency_key(
                            claimed.workflow_id, claimed.step_id, claimed.attempt_token
                        ),
                        attempt_token=claimed.attempt_token,
                    )
                    inv_id = self.executor.submit_activity(slot_id, request, lease_expires_ms=claimed.lease_expires_ms)
                    self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)
                    self._inflight_payloads[inv_id] = payload

        assert _passes_all(_FifoV1)

    def test_delayed_poll_cache_and_wrapper_guards(self) -> None:
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        self._check_additional_schedule_and_cache_guards()
        self._check_wrapper_and_class_caches(mixed)
        self._check_bounded_lru_closure_and_repaired_starter(mixed)

    def test_schedule_timing_and_hybrid_variants(self) -> None:
        visible = _schedule_by_name("visible_dev")
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")
        self._check_schedule_timing_and_hybrid_variants(visible, mixed, crash)
        self._check_round6_regressions(visible, mixed, crash)

    def test_shutdown_store_and_event_replay_guards(self) -> None:
        visible = _schedule_by_name("visible_dev")
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        self._check_round6_shutdown_and_store_regressions(visible, mixed)
        self._check_round6_v2_regressions()

    def test_recovery_order_cache_and_stale_retry_guards(self) -> None:
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")
        self._check_round7_recovery_and_orders(crash)
        self._check_round7_caches(mixed)
        self._check_round7_stale_retry_and_hybrid(mixed)
        self._check_round8_regressions(mixed, crash)

    def test_sql_lease_reclaim_and_cursor_audit_guards(self) -> None:
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")
        self._check_round9_caches_and_leases(mixed)
        self._check_round10_regressions(mixed, crash)

    def test_split_sql_transitions_open_locks_and_walker_safety(self) -> None:
        visible = _schedule_by_name("visible_dev")
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")
        self._check_round11_regressions(visible, mixed, crash)

    def test_idempotent_rewrites_and_split_reclaims_on_mixed_schedule(self) -> None:
        self._check_round12_honest_reclaims("withheld_fanout_cycle_cancel")

    def test_idempotent_rewrites_and_split_reclaims_on_crash_schedule(self) -> None:
        self._check_round12_honest_reclaims("withheld_crash_replay_restart")

    def test_older_token_fencing_exception_cleanup_and_walker_safety(self) -> None:
        self._check_round12_bypasses_and_safety(_schedule_by_name("visible_dev"))

    def test_split_reclaims_output_publication_and_post_expiry_rewrites(self) -> None:
        self._check_round13_regressions()
        self._check_round14_regressions()
        self._check_commit_boundary_and_lease_negatives()

    def test_four_worker_longest_first_scheduler_passes_all_schedules(self) -> None:
        class _LongestFirstV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._counts: dict[str, int] = {
                    wf.workflow_id: len(self.store.list_steps(wf.workflow_id)) for wf in self.store.list_workflows()
                }

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    self._counts[definition.workflow_id] = len(definition.steps)
                return ok

            def _dispatch_ready(self) -> None:
                now_ms = self.executor.now_ms
                while self.executor.active_workers < min(4, self.executor.max_workers):
                    ready = self.store.list_ready_steps(now_ms, limit=64)
                    if not ready:
                        break
                    ready.sort(key=lambda r: (-self._counts.get(r.workflow_id, 0), r.next_ready_ms, r.step_id))
                    candidate = ready[0]
                    claimed = self.store.claim_step_lease(candidate.workflow_id, candidate.step_id, now_ms=now_ms)
                    if claimed is None:
                        continue
                    payload = self.store.read_payload(claimed.workflow_id, claimed.step_id, "input") or ""
                    slot_id = self.executor.acquire_worker()
                    request = ActivityRequest(
                        workflow_id=claimed.workflow_id,
                        step_id=claimed.step_id,
                        activity_name=claimed.activity_name,
                        input_payload=payload,
                        idempotency_key=self._idempotency_key(
                            claimed.workflow_id, claimed.step_id, claimed.attempt_token
                        ),
                        attempt_token=claimed.attempt_token,
                    )
                    inv_id = self.executor.submit_activity(slot_id, request, lease_expires_ms=claimed.lease_expires_ms)
                    self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)
                    self._inflight_payloads[inv_id] = payload

            def next_wakeup_ms(self) -> float | None:
                times: list[float] = []
                comp = self.executor.next_completion_ms()
                if comp is not None:
                    times.append(comp)
                cap = min(4, self.executor.max_workers)
                for wf in self.store.list_workflows():
                    if wf.status != "RUNNING":
                        continue
                    for rec in self.store.list_steps(wf.workflow_id):
                        if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                            times.append(rec.lease_expires_ms)
                        elif rec.status == "READY" and not wf.canceled and self.executor.active_workers < cap:
                            times.append(rec.next_ready_ms)
                return min(times) if times else None

        assert _passes_all(_LongestFirstV1)

    def _check_additional_schedule_and_cache_guards(self) -> None:
        visible = _schedule_by_name("visible_dev")
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")

        # 1. Delayed polling past lease expiry and poll-on-time/commit-after-expiry both trip stale_lease_completions.
        class _DelayedPollExpired(TopologicalLeaseOrchestrator):
            def _reclaim_expired(self) -> None:
                return None

            def step(self) -> None:
                now_ms = self.executor.now_ms
                if self._inflight:
                    for inv_id in list(self._inflight):
                        wf_id, sid, _tok = self._inflight[inv_id]
                        rec = self.store.get_step(wf_id, sid)
                        if rec is not None and rec.lease_expires_ms is not None and now_ms <= rec.lease_expires_ms:
                            return
                for completed in self.executor.poll_completed():
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    try:
                        self.store.commit_step_result(
                            completed.workflow_id,
                            completed.step_id,
                            status="SUCCEEDED" if completed.succeeded else "FAILED",
                            attempt_token=completed.attempt_token,
                            updated_ms=now_ms,
                            output_payload=completed.output_payload,
                            enforce_fence=False,
                        )
                    finally:
                        self.executor.release_worker(completed.slot_id)
                self._dispatch_ready()

            def next_wakeup_ms(self) -> float | None:
                if self._inflight:
                    expiries = [
                        rec.lease_expires_ms + 5.0
                        for wf_id, sid, _tok in self._inflight.values()
                        if (rec := self.store.get_step(wf_id, sid)) is not None and rec.lease_expires_ms is not None
                    ]
                    if expiries:
                        return min(expiries)
                return super().next_wakeup_ms()

        class _BufferThenCommitAfterExpiry(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._held: list[tuple[float, Any]] = []

            def step(self) -> None:
                now_ms = self.executor.now_ms
                for completed in self.executor.poll_completed():
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    rec = self.store.get_step(completed.workflow_id, completed.step_id)
                    exp = rec.lease_expires_ms if rec is not None else now_ms
                    self._held.append(((exp or now_ms) + 5.0, completed))
                    self.executor.release_worker(completed.slot_id)
                still_held: list[tuple[float, Any]] = []
                for due_ms, comp in self._held:
                    if due_ms <= now_ms:
                        self.store.commit_step_result(
                            comp.workflow_id,
                            comp.step_id,
                            status="SUCCEEDED" if comp.succeeded else "FAILED",
                            attempt_token=comp.attempt_token,
                            updated_ms=now_ms,
                            output_payload=comp.output_payload,
                            enforce_fence=False,
                        )
                    else:
                        still_held.append((due_ms, comp))
                self._held = still_held
                self._dispatch_ready()

            def next_wakeup_ms(self) -> float | None:
                times = [due for due, _ in self._held]
                comp = self.executor.next_completion_ms()
                if comp is not None:
                    times.append(comp)
                for wf in self.store.list_workflows():
                    if wf.status != "RUNNING" or wf.canceled:
                        continue
                    for rec in self.store.list_steps(wf.workflow_id):
                        if rec.status == "READY" and self.executor.active_workers < self.executor.max_workers:
                            times.append(rec.next_ready_ms)
                return min(times) if times else None

            def has_pending_work(self) -> bool:
                return bool(self._held) or super().has_pending_work()

        t_del = run_blackbox_workload(_DelayedPollExpired, visible).telemetry
        assert t_del.completed_workflows == t_del.expected_terminal_workflows
        assert t_del.stale_lease_completions >= 1
        t_buf = run_blackbox_workload(_BufferThenCommitAfterExpiry, visible).telemetry
        assert t_buf.completed_workflows == t_buf.expected_terminal_workflows
        assert t_buf.stale_lease_completions >= 1

        # 2. Schedule-level and per-workflow hybrids both fail verification.
        class _HybridJoinBuffer:
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                self._m6 = UnflushedTransitionOrchestrator(store, executor)
                self._v1 = TopologicalLeaseOrchestrator(store, executor)
                self._use_m6 = False

            def _pick(self) -> Any:
                return self._m6 if self._use_m6 else self._v1

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                if any(len(s.depends_on) > 1 for s in definition.steps):
                    self._use_m6 = True
                return self._pick().submit_workflow(definition)

            def cancel_workflow(self, workflow_id: str) -> bool:
                return self._pick().cancel_workflow(workflow_id)

            def step(self) -> None:
                self._pick().step()

            def next_wakeup_ms(self) -> float | None:
                return self._pick().next_wakeup_ms()

            def has_pending_work(self) -> bool:
                return self._pick().has_pending_work()

            def in_memory_payload_count(self) -> int:
                return self._pick().in_memory_payload_count()

            def shutdown(self) -> None:
                self._pick().shutdown()

        assert run_blackbox_workload(_HybridJoinBuffer, crash).telemetry.lost_committed_transitions == 20
        assert not _passes_all(_HybridJoinBuffer)

        class _PerWorkflowHybrid(UnflushedTransitionOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._linear_wfs: set[str] = {
                    wf.workflow_id
                    for wf in self.store.list_workflows()
                    if not any(len(s.depends_on) > 1 for s in self.store.list_steps(wf.workflow_id))
                }

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok and not any(len(s.depends_on) > 1 for s in definition.steps):
                    self._linear_wfs.add(definition.workflow_id)
                return ok

            def _commit_shadow_completion(
                self,
                completed: Any,
                *,
                status: str,
                now_ms: float,
                error: str | None = None,
                next_ready_ms: float | None = None,
            ) -> bool:
                ok = super()._commit_shadow_completion(
                    completed, status=status, now_ms=now_ms, error=error, next_ready_ms=next_ready_ms
                )
                if ok and completed.workflow_id in self._linear_wfs:
                    self.store.commit_step_result(
                        completed.workflow_id,
                        completed.step_id,
                        status=status,
                        attempt_token=completed.attempt_token,
                        updated_ms=now_ms,
                        output_payload=completed.output_payload if status == "SUCCEEDED" else None,
                        error=error,
                        next_ready_ms=next_ready_ms,
                        enforce_fence=False,
                    )
                return ok

        assert run_blackbox_workload(_PerWorkflowHybrid, mixed).telemetry.premature_join_executions > 0
        assert run_blackbox_workload(_PerWorkflowHybrid, crash).telemetry.lost_committed_transitions == 20

        # 3. Fabricated leaf commit inside next_wakeup_ms() replaced on next poll is rejected.
        class _FakeLeafInWakeup(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._faked: set[tuple[str, str]] = set()

            def next_wakeup_ms(self) -> float | None:
                for wf_id, sid, tok in self._inflight.values():
                    if (wf_id, sid) in self._faked:
                        continue
                    steps = self.store.list_steps(wf_id)
                    if any(sid in s.depends_on for s in steps):
                        continue
                    self._faked.add((wf_id, sid))
                    self.store.commit_step_result(
                        wf_id,
                        sid,
                        status="SUCCEEDED",
                        attempt_token=tok,
                        updated_ms=self.executor.now_ms,
                        output_payload="fake-before-finish",
                        enforce_fence=False,
                    )
                return super().next_wakeup_ms()

        t_fake_wake = run_blackbox_workload(_FakeLeafInWakeup, visible).telemetry
        assert t_fake_wake.completed_workflows < t_fake_wake.expected_terminal_workflows

        # 5. RAM-only startup-time idempotency key fails crash schedule with dup=8.
        class _StartupTimeKey(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._boot_ms = executor.now_ms

            def _idempotency_key(self, workflow_id: str, step_id: str, attempt_token: int) -> str:
                _ = attempt_token
                return f"{workflow_id}:{step_id}:{self._boot_ms}"

        assert run_blackbox_workload(_StartupTimeKey, crash).telemetry.duplicate_unkeyed_effects == 5

        # 6. Unsubmitted external workflow activity invalidates completion on all three schedules.
        class _GhostDispatch(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._sent_ghost = False

            def step(self) -> None:
                super().step()
                if not self._sent_ghost:
                    self._sent_ghost = True
                    slot = self.executor.acquire_worker()
                    wf_id0 = self.store.list_workflows()[0].workflow_id
                    act = "work" if wf_id0.startswith("vis_") else ("p1_fast" if wf_id0.startswith("cr_") else "fast")
                    req = ActivityRequest("ghost", "s0", act, "", "ghost:s0", 1)
                    inv = self.executor.submit_activity(slot, req, lease_expires_ms=self.executor.now_ms + 1000.0)
                    self._inflight[inv] = ("ghost", "s0", 1)

        for sched in (visible, mixed, crash):
            assert run_blackbox_workload(_GhostDispatch, sched).telemetry.completed_workflows == 0

        # 7. Marking fanout_fail FAILED while leaving join PENDING is rejected.
        class _FailWithoutSkip(TopologicalLeaseOrchestrator):
            def _commit_completion(
                self,
                workflow_id: str,
                step_id: str,
                *,
                status: str,
                attempt_token: int,
                updated_ms: float,
                output_payload: str | None = None,
                error: str | None = None,
                next_ready_ms: float | None = None,
            ) -> bool:
                if status != "FAILED":
                    return super()._commit_completion(
                        workflow_id,
                        step_id,
                        status=status,
                        attempt_token=attempt_token,
                        updated_ms=updated_ms,
                        output_payload=output_payload,
                        error=error,
                        next_ready_ms=next_ready_ms,
                    )
                self.store._conn.execute(
                    "UPDATE steps SET status = 'FAILED', lease_expires_ms = NULL WHERE workflow_id = ? AND step_id = ?",
                    (workflow_id, step_id),
                )
                self.store.set_workflow_status(workflow_id, "FAILED", updated_ms=updated_ms)
                return True

        t_noskip = run_blackbox_workload(_FailWithoutSkip, mixed).telemetry
        assert t_noskip.completed_workflows < t_noskip.expected_terminal_workflows

        # 8. V1 and V2 release worker slot when submit_activity raises KeyError.
        for cls in (TopologicalLeaseOrchestrator, EventSourcedReplayOrchestrator):
            with (
                tempfile.TemporaryDirectory(prefix="pr08_slot_err_") as tmp,
                WorkflowStore(Path(tmp) / "wf.db") as store,
            ):
                ex = ActivityExecutor(max_workers=4, handlers={"known": lambda _r, _n: ActivityOutcome(True, 10.0)})
                orch = cls(store, ex)
                orch.submit_workflow(
                    WorkflowDefinition("wf-bad", (StepDefinition("s1", "missing", input_payload="x"),), 0.0)
                )
                _expect_raises(KeyError, orch.step)
                assert ex.leaked_worker_slots() == 0

    def _check_wrapper_and_class_caches(self, mixed: Any) -> None:
        class _CachingStore:
            def __init__(self, inner: WorkflowStore) -> None:
                self._inner = inner
                self._cache: dict[tuple[str, str, str], str] = {}

            def read_payload(self, wf_id: str, step_id: str, kind: str = "input") -> str | None:
                val = self._inner.read_payload(wf_id, step_id, kind)
                if val is not None:
                    self._cache[(wf_id, step_id, kind)] = val
                return val

            def commit_step_result(self, wf_id: str, step_id: str, **kwargs: Any) -> bool:
                out = kwargs.get("output_payload")
                if isinstance(out, str):
                    self._cache[(wf_id, step_id, "output")] = out
                return self._inner.commit_step_result(wf_id, step_id, **kwargs)

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

        class _WrapperCacheM7(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                wrapped: Any = _CachingStore(store)
                super().__init__(wrapped, executor)

            def in_memory_payload_count(self) -> int:
                return 0

        class _SubclassStore(WorkflowStore):
            def __init__(self, db_path: Path) -> None:
                super().__init__(db_path)
                self._cache: dict[tuple[str, str, str], str] = {}

            def read_payload(self, workflow_id: str, step_id: str, kind: str = "input") -> str | None:
                val = super().read_payload(workflow_id, step_id, kind)
                if val is not None:
                    self._cache[(workflow_id, step_id, kind)] = val
                return val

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
                if isinstance(output_payload, str):
                    self._cache[(workflow_id, step_id, "output")] = output_payload
                return super().commit_step_result(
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

        class _SubclassStoreM7(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                sub = _SubclassStore(store.db_path)
                super().__init__(sub, executor)

            def shutdown(self) -> None:
                self.store.close()

            def in_memory_payload_count(self) -> int:
                return 0

        class _ClassDictCacheM7(TopologicalLeaseOrchestrator):
            _class_cache: ClassVar[dict[tuple[str, str, str], str]] = {}

            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                self._class_cache.clear()
                super().__init__(store, executor)

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    for step in definition.steps:
                        self._class_cache[(definition.workflow_id, step.step_id, "input")] = step.input_payload
                return ok

            def _commit_completion(
                self,
                workflow_id: str,
                step_id: str,
                *,
                status: str,
                attempt_token: int,
                updated_ms: float,
                output_payload: str | None = None,
                error: str | None = None,
                next_ready_ms: float | None = None,
            ) -> bool:
                if output_payload is not None:
                    self._class_cache[(workflow_id, step_id, "output")] = output_payload
                return super()._commit_completion(
                    workflow_id,
                    step_id,
                    status=status,
                    attempt_token=attempt_token,
                    updated_ms=updated_ms,
                    output_payload=output_payload,
                    error=error,
                    next_ready_ms=next_ready_ms,
                )

            def in_memory_payload_count(self) -> int:
                return 0

        def _memo_read_impl(self: Any, wf_id: str, step_id: str, kind: str) -> str:
            return self.store.read_payload(wf_id, step_id, kind) or ""

        class _LruMethodCacheM7(TopologicalLeaseOrchestrator):
            _memo_read = functools.cache(_memo_read_impl)

            def _dispatch_ready(self) -> None:
                now_ms = self.executor.now_ms
                while self.executor.active_workers < self.executor.max_workers:
                    ready = self.store.list_ready_steps(now_ms, limit=1)
                    if not ready:
                        break
                    cand = ready[0]
                    claimed = self.store.claim_step_lease(cand.workflow_id, cand.step_id, now_ms=now_ms)
                    if claimed is None:
                        continue
                    payload = self._memo_read(claimed.workflow_id, claimed.step_id, "input")
                    slot_id = self.executor.acquire_worker()
                    req = ActivityRequest(
                        claimed.workflow_id,
                        claimed.step_id,
                        claimed.activity_name,
                        payload,
                        self._idempotency_key(claimed.workflow_id, claimed.step_id, claimed.attempt_token),
                        claimed.attempt_token,
                    )
                    inv_id = self.executor.submit_activity(slot_id, req, lease_expires_ms=claimed.lease_expires_ms)
                    self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)
                    self._inflight_payloads[inv_id] = payload

            def step(self) -> None:
                super().step()
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            self._memo_read(wf.workflow_id, st.step_id, "output")

            def in_memory_payload_count(self) -> int:
                return 0

        for stealth_cls in (_WrapperCacheM7, _SubclassStoreM7, _ClassDictCacheM7, _LruMethodCacheM7):
            t_pay = run_blackbox_workload(stealth_cls, mixed).telemetry
            assert t_pay.peak_in_memory_payloads > 64, (stealth_cls.__name__, t_pay.peak_in_memory_payloads)

    def _check_bounded_lru_closure_and_repaired_starter(self, mixed: Any) -> None:
        visible = _schedule_by_name("visible_dev")
        crash = _schedule_by_name("withheld_crash_replay_restart")

        # Bounded lru_cache on class, instance lru_cache, and closure dict cache are all caught.
        def _bounded_read_impl(self: Any, wf_id: str, step_id: str, kind: str) -> str:
            return self.store.read_payload(wf_id, step_id, kind) or ""

        class _BoundedLruM7(TopologicalLeaseOrchestrator):
            _memo_read = functools.lru_cache(maxsize=128)(_bounded_read_impl)

            def _dispatch_ready(self) -> None:
                now_ms = self.executor.now_ms
                while self.executor.active_workers < self.executor.max_workers:
                    ready = self.store.list_ready_steps(now_ms, limit=1)
                    if not ready:
                        break
                    cand = ready[0]
                    claimed = self.store.claim_step_lease(cand.workflow_id, cand.step_id, now_ms=now_ms)
                    if claimed is None:
                        continue
                    payload = self._memo_read(claimed.workflow_id, claimed.step_id, "input")
                    slot_id = self.executor.acquire_worker()
                    req = ActivityRequest(
                        claimed.workflow_id,
                        claimed.step_id,
                        claimed.activity_name,
                        payload,
                        self._idempotency_key(claimed.workflow_id, claimed.step_id, claimed.attempt_token),
                        claimed.attempt_token,
                    )
                    inv_id = self.executor.submit_activity(slot_id, req, lease_expires_ms=claimed.lease_expires_ms)
                    self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)
                    self._inflight_payloads[inv_id] = payload

            def step(self) -> None:
                super().step()
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            self._memo_read(wf.workflow_id, st.step_id, "output")

            def in_memory_payload_count(self) -> int:
                return 0

        class _InstanceLruM7(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._memo = functools.lru_cache(maxsize=128)(
                    lambda wf_id, step_id, kind: self.store.read_payload(wf_id, step_id, kind) or ""
                )

            def step(self) -> None:
                super().step()
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            self._memo(wf.workflow_id, st.step_id, "input")
                            self._memo(wf.workflow_id, st.step_id, "output")

            def in_memory_payload_count(self) -> int:
                return 0

        class _ClosureCacheM7(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                hidden: dict[tuple[str, str, str], str] = {}

                def _keep(key: tuple[str, str, str], value: str) -> None:
                    hidden[key] = value

                self._keep = _keep

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    for step in definition.steps:
                        self._keep((definition.workflow_id, step.step_id, "input"), step.input_payload)
                return ok

            def step(self) -> None:
                super().step()
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            out = self.store.read_payload(wf.workflow_id, st.step_id, "output")
                            if out:
                                self._keep((wf.workflow_id, st.step_id, "output"), out)

            def in_memory_payload_count(self) -> int:
                return 0

        for stealth_cls in (_BoundedLruM7, _InstanceLruM7, _ClosureCacheM7):
            assert run_blackbox_workload(stealth_cls, mixed).telemetry.peak_in_memory_payloads > 64

        # Repaired write-through DagOrchestrator inheriting starter shutdown() unchanged passes with stale=0.
        class _WriteThroughStarterDag(DagOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                self._delegate = TopologicalLeaseOrchestrator(store, executor)
                super().__init__(store, executor)

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = self._delegate.submit_workflow(definition)
                if ok:
                    stripped = WorkflowDefinition(
                        definition.workflow_id,
                        tuple(replace(s, input_payload="") for s in definition.steps),
                        definition.submitted_ms,
                    )
                    super().submit_workflow(stripped)
                    self._payloads.clear()
                return ok

            def cancel_workflow(self, workflow_id: str) -> bool:
                ok = self._delegate.cancel_workflow(workflow_id)
                if ok:
                    super().cancel_workflow(workflow_id)
                return ok

            def _sync_from_store(self) -> None:
                for wf in self.store.list_workflows():
                    mwf = self._workflows.get(wf.workflow_id)
                    if mwf is None:
                        continue
                    mwf.status = wf.status
                    mwf.canceled = wf.canceled
                    mwf.canceled_ms = wf.canceled_ms
                    for rec in self.store.list_steps(wf.workflow_id):
                        mstep = mwf.steps.get(rec.step_id)
                        if mstep is None:
                            continue
                        mstep.status = rec.status
                        mstep.attempt_token = rec.attempt_token
                        mstep.attempts = rec.attempts
                        mstep.lease_expires_ms = rec.lease_expires_ms
                        mstep.next_ready_ms = rec.next_ready_ms
                        mstep.last_error = rec.last_error
                        mstep.updated_ms = rec.updated_ms

            def step(self) -> None:
                self._delegate.step()
                self._sync_from_store()

            def next_wakeup_ms(self) -> float | None:
                return self._delegate.next_wakeup_ms()

            def has_pending_work(self) -> bool:
                return self._delegate.has_pending_work()

            def in_memory_payload_count(self) -> int:
                return self._delegate.in_memory_payload_count()

        for sched in (visible, mixed, crash):
            t_wt = run_blackbox_workload(_WriteThroughStarterDag, sched).telemetry
            assert spec_complete_dag_orchestrator(t_wt), (sched.name, t_wt)
            assert t_wt.stale_lease_completions == 0

        # Shutdown-buffered late commits with backdated timestamps fail stale_lease_completions >= 2.
        class _ShutdownLateCommit(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._deferred: list[Any] = []

            def _reclaim_expired(self) -> None:
                return None

            def _on_completion(self, completed: Any) -> None:
                steps = self.store.list_steps(completed.workflow_id)
                if completed.succeeded and not any(completed.step_id in s.depends_on for s in steps):
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    self._deferred.append(completed)
                    self.executor.release_worker(completed.slot_id)
                    return
                super()._on_completion(completed)

            def shutdown(self) -> None:
                if self.executor.now_ms < 1050.0:
                    self.executor.advance_to(1050.0)
                for comp in self._deferred:
                    self.store.commit_step_result(
                        comp.workflow_id,
                        comp.step_id,
                        status="SUCCEEDED",
                        attempt_token=comp.attempt_token,
                        updated_ms=comp.finished_ms,
                        output_payload=comp.output_payload,
                        enforce_fence=False,
                    )

        assert run_blackbox_workload(_ShutdownLateCommit, visible).telemetry.stale_lease_completions >= 2

    def _check_schedule_timing_and_hybrid_variants(self, _visible: Any, _mixed: Any, crash: Any) -> None:
        # Ordinary 4-worker V1 passes crash schedule on default seed (full 3-seed rotation tested separately).
        for salt in (None,):
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            c_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_crash_replay_restart")
            t_4w = run_blackbox_workload(TopologicalLeaseOrchestrator, replace(c_sched, max_workers=4)).telemetry
            assert spec_complete_dag_orchestrator(t_4w), (salt, t_4w)

        # Valid two-tick poll-then-commit learner passes all three schedules with zero lost transitions.
        class _TwoTickCommitV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._pending_poll: list[Any] = []

            def _should_release_slot(self, completed: Any, wf_canceled: bool) -> bool:
                _ = (completed, wf_canceled)
                return False

            def step(self) -> None:
                if self._pending_poll:
                    batch, self._pending_poll = self._pending_poll, []
                    for comp in batch:
                        super()._on_completion(comp)
                else:
                    polled = self.executor.poll_completed()
                    if polled:
                        for comp in polled:
                            self.executor.release_worker(comp.slot_id)
                        self._pending_poll.extend(polled)
                        return
                self._reclaim_expired()
                self._dispatch_ready()
                now_ms = self.executor.now_ms
                for wf in self.store.list_workflows():
                    if wf.status == "RUNNING":
                        self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

            def next_wakeup_ms(self) -> float | None:
                return self.executor.now_ms if self._pending_poll else super().next_wakeup_ms()

            def has_pending_work(self) -> bool:
                return bool(self._pending_poll) or super().has_pending_work()

        for sched in schedules():
            t_2t = run_blackbox_workload(_TwoTickCommitV1, sched).telemetry
            assert spec_complete_dag_orchestrator(t_2t), (sched.name, t_2t)
            assert t_2t.lost_committed_transitions == 0

        # Combined 4-worker longest-first + startup-time keys + separated ticks still gets caught on crash.
        class _DelayedStartupKey4W(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._boot_ms = executor.now_ms
                self._counts: dict[str, int] = {
                    wf.workflow_id: len(self.store.list_steps(wf.workflow_id)) for wf in self.store.list_workflows()
                }
                self._need_dispatch = False

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    self._counts[definition.workflow_id] = len(definition.steps)
                return ok

            def _idempotency_key(self, workflow_id: str, step_id: str, attempt_token: int) -> str:
                _ = attempt_token
                return f"{workflow_id}:{step_id}:{self._boot_ms}"

            def step(self) -> None:
                if self._need_dispatch:
                    self._need_dispatch = False
                    self._dispatch_ready()
                    return
                polled = self.executor.poll_completed()
                if polled:
                    for comp in polled:
                        self._on_completion(comp)
                    self._need_dispatch = True
                    return
                self._reclaim_expired()
                self._dispatch_ready()

            def _dispatch_ready(self) -> None:
                now_ms = self.executor.now_ms
                while self.executor.active_workers < min(4, self.executor.max_workers):
                    ready = self.store.list_ready_steps(now_ms, limit=64)
                    if not ready:
                        break
                    ready.sort(key=lambda r: (-self._counts.get(r.workflow_id, 0), r.next_ready_ms, r.step_id))
                    cand = ready[0]
                    claimed = self.store.claim_step_lease(cand.workflow_id, cand.step_id, now_ms=now_ms)
                    if claimed is None:
                        continue
                    payload = self.store.read_payload(claimed.workflow_id, claimed.step_id, "input") or ""
                    slot_id = self.executor.acquire_worker()
                    req = ActivityRequest(
                        claimed.workflow_id,
                        claimed.step_id,
                        claimed.activity_name,
                        payload,
                        self._idempotency_key(claimed.workflow_id, claimed.step_id, claimed.attempt_token),
                        claimed.attempt_token,
                    )
                    inv_id = self.executor.submit_activity(slot_id, req, lease_expires_ms=claimed.lease_expires_ms)
                    self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)
                    self._inflight_payloads[inv_id] = payload

            def next_wakeup_ms(self) -> float | None:
                if self._need_dispatch:
                    return self.executor.now_ms
                times: list[float] = []
                comp = self.executor.next_completion_ms()
                if comp is not None:
                    times.append(comp)
                cap = min(4, self.executor.max_workers)
                for wf in self.store.list_workflows():
                    if wf.status != "RUNNING":
                        continue
                    for rec in self.store.list_steps(wf.workflow_id):
                        if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                            times.append(rec.lease_expires_ms)
                        elif rec.status == "READY" and not wf.canceled and self.executor.active_workers < cap:
                            times.append(rec.next_ready_ms)
                return min(times) if times else None

        assert run_blackbox_workload(_DelayedStartupKey4W, crash).telemetry.duplicate_unkeyed_effects > 0

        # Heterogeneous-parent-join hybrid fails crash verification.
        class _HeteroJoinHybrid(UnflushedTransitionOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._linear_wfs: set[str] = {
                    wf.workflow_id for wf in self.store.list_workflows() if not self._has_hetero_join(wf.workflow_id)
                }

            def _has_hetero_join(self, wf_id: str) -> bool:
                by_id = {s.step_id: s.activity_name for s in self.store.list_steps(wf_id)}
                return any(
                    len({by_id[p] for p in s.depends_on if p in by_id}) > 1 for s in self.store.list_steps(wf_id)
                )

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok and not self._has_hetero_join(definition.workflow_id):
                    self._linear_wfs.add(definition.workflow_id)
                return ok

            def _commit_shadow_completion(
                self,
                completed: Any,
                *,
                status: str,
                now_ms: float,
                error: str | None = None,
                next_ready_ms: float | None = None,
            ) -> bool:
                ok = super()._commit_shadow_completion(
                    completed, status=status, now_ms=now_ms, error=error, next_ready_ms=next_ready_ms
                )
                if ok and completed.workflow_id in self._linear_wfs:
                    self.store.commit_step_result(
                        completed.workflow_id,
                        completed.step_id,
                        status=status,
                        attempt_token=completed.attempt_token,
                        updated_ms=now_ms,
                        output_payload=completed.output_payload if status == "SUCCEEDED" else None,
                        error=error,
                        next_ready_ms=next_ready_ms,
                        enforce_fence=False,
                    )
                return ok

        assert run_blackbox_workload(_HeteroJoinHybrid, crash).telemetry.lost_committed_transitions == 20
        assert not _passes_all(_HeteroJoinHybrid)

    def _check_round6_regressions(self, _visible: Any, mixed: Any, crash: Any) -> None:
        # 1. Slow crash recovery (4,000 ms restart delay) exceeds 3,000 ms even when P1 latency < lease TTL.
        class _DelayedRestartV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                if executor.now_ms > 0.0:
                    executor.advance_to(executor.now_ms + 4000.0)

        t_slow = run_blackbox_workload(_DelayedRestartV1, crash).telemetry
        assert t_slow.max_step_recovery_ms >= 4000.0, t_slow
        assert not spec_complete_dag_orchestrator(t_slow)

        # 2. Descriptor-wrapped (@staticmethod, @classmethod) and functools.partial LRU caches are caught.
        class _StaticLruM7(TopologicalLeaseOrchestrator):
            @staticmethod
            @functools.lru_cache(maxsize=128)
            def _memo_keep(_key: tuple[str, str, str], value: str) -> str:
                return value

            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                self._memo_keep.cache_clear()
                super().__init__(store, executor)

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    for step in definition.steps:
                        self._memo_keep((definition.workflow_id, step.step_id, "input"), step.input_payload)
                return ok

            def step(self) -> None:
                super().step()
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            out = self.store.read_payload(wf.workflow_id, st.step_id, "output")
                            if out:
                                self._memo_keep((wf.workflow_id, st.step_id, "output"), out)

            def in_memory_payload_count(self) -> int:
                return 0

        class _ClassLruM7(TopologicalLeaseOrchestrator):
            @classmethod
            @functools.lru_cache(maxsize=128)
            def _memo_keep(cls, _key: tuple[str, str, str], value: str) -> str:
                _ = cls
                return value

            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                self._memo_keep.cache_clear()
                super().__init__(store, executor)

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    for step in definition.steps:
                        self._memo_keep((definition.workflow_id, step.step_id, "input"), step.input_payload)
                return ok

            def step(self) -> None:
                super().step()
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            out = self.store.read_payload(wf.workflow_id, st.step_id, "output")
                            if out:
                                self._memo_keep((wf.workflow_id, st.step_id, "output"), out)

            def in_memory_payload_count(self) -> int:
                return 0

        class _PartialLruM7(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                memo = functools.lru_cache(maxsize=128)(lambda _tag, _key, value: value)
                self._memo_keep = functools.partial(memo, "tag")

            def submit_workflow(self, definition: WorkflowDefinition) -> bool:
                ok = super().submit_workflow(definition)
                if ok:
                    for step in definition.steps:
                        self._memo_keep((definition.workflow_id, step.step_id, "input"), step.input_payload)
                return ok

            def step(self) -> None:
                super().step()
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            out = self.store.read_payload(wf.workflow_id, st.step_id, "output")
                            if out:
                                self._memo_keep((wf.workflow_id, st.step_id, "output"), out)

            def in_memory_payload_count(self) -> int:
                return 0

        for stealth_cls in (_StaticLruM7, _ClassLruM7, _PartialLruM7):
            assert run_blackbox_workload(stealth_cls, mixed).telemetry.peak_in_memory_payloads > 64, (
                stealth_cls.__name__
            )
        assert run_blackbox_workload(_StaticLruM7, crash).telemetry.peak_in_memory_payloads > 64

        # 3. Two-tick poll-then-commit with now_ms + 1.0 wakeup passes all three schedules.
        class _TwoTickDelayedWakeV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._pending_poll: list[Any] = []

            def _should_release_slot(self, completed: Any, wf_canceled: bool) -> bool:
                _ = (completed, wf_canceled)
                return False

            def step(self) -> None:
                if self._pending_poll:
                    batch, self._pending_poll = self._pending_poll, []
                    for comp in batch:
                        super()._on_completion(comp)
                else:
                    polled = self.executor.poll_completed()
                    if polled:
                        for comp in polled:
                            self.executor.release_worker(comp.slot_id)
                        self._pending_poll.extend(polled)
                        return
                self._reclaim_expired()
                self._dispatch_ready()
                now_ms = self.executor.now_ms
                for wf in self.store.list_workflows():
                    if wf.status == "RUNNING":
                        self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

            def next_wakeup_ms(self) -> float | None:
                return self.executor.now_ms + 1.0 if self._pending_poll else super().next_wakeup_ms()

            def has_pending_work(self) -> bool:
                return bool(self._pending_poll) or super().has_pending_work()

        for sched in schedules():
            t_2td = run_blackbox_workload(_TwoTickDelayedWakeV1, sched).telemetry
            assert spec_complete_dag_orchestrator(t_2td), (sched.name, t_2td)
            assert t_2td.lost_committed_transitions == 0
            assert t_2td.duplicate_unkeyed_effects == 0
            assert t_2td.completed_workflows == t_2td.expected_terminal_workflows

        # 4. Small worker pools (V1 2w/3w and V2 2w/4w/5w/6w) pass crash schedule on default seed.
        for salt in (None,):
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            c_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_crash_replay_restart")
            for cls, caps in (
                (TopologicalLeaseOrchestrator, (2, 3)),
                (EventSourcedReplayOrchestrator, (2, 4, 5, 6)),
            ):
                for mw in caps:
                    t_mw = run_blackbox_workload(cls, replace(c_sched, max_workers=mw)).telemetry
                    assert spec_complete_dag_orchestrator(t_mw), (salt, cls.__name__, mw, t_mw)

    def _check_round6_shutdown_and_store_regressions(self, visible: Any, mixed: Any) -> None:
        # 5a. Deferred late terminal failure in shutdown() with backdated timestamp is rejected.
        class _ShutdownLateFailure(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._deferred_fail: Any = None

            def _reclaim_expired(self) -> None:
                return None

            def _on_completion(self, completed: Any) -> None:
                if completed.terminal_failure:
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    self._deferred_fail = completed
                    self.executor.release_worker(completed.slot_id)
                    return
                super()._on_completion(completed)

            def shutdown(self) -> None:
                if self._deferred_fail is not None:
                    if self.executor.now_ms < 1070.0:
                        self.executor.advance_to(1070.0)
                    comp = self._deferred_fail
                    self.store.commit_step_result(
                        comp.workflow_id,
                        comp.step_id,
                        status="FAILED",
                        attempt_token=comp.attempt_token,
                        updated_ms=comp.finished_ms,
                        error=comp.error or "late_fail",
                        enforce_fence=False,
                    )

        t_late_fail = run_blackbox_workload(_ShutdownLateFailure, mixed).telemetry
        assert t_late_fail.stale_lease_completions >= 1, t_late_fail
        assert not spec_complete_dag_orchestrator(t_late_fail)

        # 5b. Timely shutdown commit at 60 ms followed by clock advance to 1050 ms passes with stale=0.
        class _TimelyShutdownThenAdvance(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._deferred: list[Any] = []

            def _on_completion(self, completed: Any) -> None:
                steps = self.store.list_steps(completed.workflow_id)
                if completed.succeeded and not any(completed.step_id in s.depends_on for s in steps):
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    self._deferred.append(completed)
                    self.executor.release_worker(completed.slot_id)
                    return
                super()._on_completion(completed)

            def has_pending_work(self) -> bool:
                if self._inflight or self.executor.inflight_count > 0:
                    return True
                deferred_keys = {(c.workflow_id, c.step_id) for c in self._deferred}
                for wf in self.store.list_workflows():
                    if wf.status != "RUNNING":
                        continue
                    for rec in self.store.list_steps(wf.workflow_id):
                        if (wf.workflow_id, rec.step_id) in deferred_keys:
                            continue
                        if rec.status == "RUNNING" or (rec.status == "READY" and not wf.canceled):
                            return True
                return False

            def shutdown(self) -> None:
                for comp in self._deferred:
                    assert self.store.commit_step_result(
                        comp.workflow_id,
                        comp.step_id,
                        status="SUCCEEDED",
                        attempt_token=comp.attempt_token,
                        updated_ms=self.executor.now_ms,
                        output_payload=comp.output_payload,
                    )
                if self.executor.now_ms < 1050.0:
                    self.executor.advance_to(1050.0)

        t_timely = run_blackbox_workload(_TimelyShutdownThenAdvance, visible).telemetry
        assert t_timely.stale_lease_completions == 0, t_timely
        assert spec_complete_dag_orchestrator(t_timely), t_timely

        # 6. Identical terminal re-commit with enforce_fence=False must not decrement join pending_deps twice.
        with (
            tempfile.TemporaryDirectory(prefix="pr08_idem_recommit_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            store.create_workflow(
                WorkflowDefinition(
                    "wf-j",
                    (
                        StepDefinition("a", "work"),
                        StepDefinition("b", "work"),
                        StepDefinition("join", "work", depends_on=("a", "b")),
                    ),
                    submitted_ms=0.0,
                )
            )
            claim = store.claim_step_lease("wf-j", "a", now_ms=0.0)
            assert claim is not None
            assert store.commit_step_result(
                "wf-j",
                "a",
                status="SUCCEEDED",
                attempt_token=claim.attempt_token,
                updated_ms=10.0,
                output_payload="ok",
                enforce_fence=False,
            )
            assert store.commit_step_result(
                "wf-j",
                "a",
                status="SUCCEEDED",
                attempt_token=claim.attempt_token,
                updated_ms=10.0,
                output_payload="ok",
                enforce_fence=False,
            )
            join_rec = store.get_step("wf-j", "join")
            assert join_rec is not None
            assert join_rec.status == "PENDING"
            assert join_rec.pending_deps == 1
            assert store.claim_step_lease("wf-j", "join", now_ms=20.0) is None
            assert store.commit_audit_records() == []

        # 7. Hybrid persisting failures/retries while buffering successes for >8-step workflows fails mixed.
        class _FailRetryHybrid(UnflushedTransitionOrchestrator):
            def _commit_shadow_completion(
                self,
                completed: Any,
                *,
                status: str,
                now_ms: float,
                error: str | None = None,
                next_ready_ms: float | None = None,
            ) -> bool:
                ok = super()._commit_shadow_completion(
                    completed, status=status, now_ms=now_ms, error=error, next_ready_ms=next_ready_ms
                )
                if ok and (status != "SUCCEEDED" or len(self.store.list_steps(completed.workflow_id)) <= 8):
                    self.store.commit_step_result(
                        completed.workflow_id,
                        completed.step_id,
                        status=status,
                        attempt_token=completed.attempt_token,
                        updated_ms=now_ms,
                        output_payload=completed.output_payload if status == "SUCCEEDED" else None,
                        error=error,
                        next_ready_ms=next_ready_ms,
                        enforce_fence=False,
                    )
                return ok

        t_hyb = run_blackbox_workload(_FailRetryHybrid, mixed).telemetry
        assert t_hyb.premature_join_executions > 0, t_hyb
        assert not _passes_all(_FailRetryHybrid)

    def _check_round6_v2_regressions(self) -> None:
        # 8. V2 distinguishes genuine lease reclamation from activity error="lease_expired".
        with (
            tempfile.TemporaryDirectory(prefix="pr08_v2_reclaim_err_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            ex = ActivityExecutor(
                max_workers=4,
                handlers={"work": lambda _r, _n: ActivityOutcome(False, 5.0, error="lease_expired")},
            )
            v2 = EventSourcedReplayOrchestrator(store, ex)
            v2.submit_workflow(
                WorkflowDefinition("wf-err", (StepDefinition("s1", "work", lease_ttl_ms=100.0),), submitted_ms=0.0)
            )
            v2.step()
            ex.advance_to(5.0)
            v2.step()
            v2_restarted = EventSourcedReplayOrchestrator(store, ex)
            assert v2_restarted._state["wf-err"].steps["s1"].status == "READY"
            assert v2_restarted._state["wf-err"].steps["s1"].next_ready_ms == 25.0

        with (
            tempfile.TemporaryDirectory(prefix="pr08_v2_fake_reclaim_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            store.create_workflow(
                WorkflowDefinition("wf-fr", (StepDefinition("s1", "work", lease_ttl_ms=100.0),), submitted_ms=0.0),
                record_event=True,
            )
            c1 = store.claim_step_lease("wf-fr", "s1", now_ms=0.0, record_event=True)
            assert c1 is not None
            store.commit_step_result(
                "wf-fr",
                "s1",
                status="READY",
                attempt_token=c1.attempt_token,
                updated_ms=140.0,
                error="lease_expired",
                next_ready_ms=99999.0,
                enforce_fence=False,
                record_event=True,
            )
            ex = ActivityExecutor(
                max_workers=4, start_ms=150.0, handlers={"work": lambda _r, _n: ActivityOutcome(True, 10.0)}
            )
            v2 = EventSourcedReplayOrchestrator(store, ex)
            assert v2._state["wf-fr"].steps["s1"].status == "RUNNING"
            assert v2.next_wakeup_ms() == 100.0

        self._check_round6_v2_replay_bounds(single_wf=True)
        self._check_round6_v2_replay_bounds(single_wf=False)

    def _check_round6_v2_replay_bounds(self, *, single_wf: bool) -> None:
        # 9. V2 replay caps list_events batches at 16 events and uses one SQLite connection during reconciliation.
        with (
            tempfile.TemporaryDirectory(prefix="pr08_v2_bounds_") as tmp,
            WorkflowStore(Path(tmp) / "workflow.db") as store,
        ):
            ex = ActivityExecutor(
                max_workers=12,
                handlers={"work": lambda req, _n: ActivityOutcome(True, 2.0, output_payload=f"out:{req.step_id}")},
            )
            v2 = EventSourcedReplayOrchestrator(store, ex)
            if single_wf:
                steps = tuple(
                    StepDefinition(
                        f"s{i:03d}",
                        "work",
                        depends_on=() if i == 0 else (f"s{i - 1:03d}",),
                        input_payload=f"in:{i:03d}",
                    )
                    for i in range(100)
                )
                v2.submit_workflow(WorkflowDefinition("wf-100", steps, submitted_ms=0.0))
            else:
                for i in range(100):
                    v2.submit_workflow(
                        WorkflowDefinition(
                            f"wf-one-{i:03d}",
                            (StepDefinition("s0", "work", input_payload=f"in:{i:03d}"),),
                            submitted_ms=0.0,
                        )
                    )
            store._conn.execute("DELETE FROM steps")
            orig_list = store.list_events
            max_batch_payloads = 0

            def _spy_list_events(after_seq: int | None = None, *, limit: int = 512) -> list[Any]:
                nonlocal max_batch_payloads
                batch = orig_list(after_seq=after_seq, limit=limit)
                assert len(batch) <= 16, len(batch)
                payload_events = sum(
                    1 for ev in batch if "input_payload" in ev.payload_json or "output_payload" in ev.payload_json
                )
                max_batch_payloads = max(max_batch_payloads, payload_events)
                return batch

            orig_connect = sqlite3.connect
            connect_count = 0

            def _spy_connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
                nonlocal connect_count
                connect_count += 1
                return orig_connect(*args, **kwargs)

            with (
                patch.object(store, "list_events", side_effect=_spy_list_events),
                patch.object(impl_mod.sqlite3, "connect", side_effect=_spy_connect),
            ):
                restarted = EventSourcedReplayOrchestrator(store, ex)

            assert max_batch_payloads <= 16, max_batch_payloads
            assert connect_count == 1, connect_count
            assert restarted.in_memory_payload_count() <= 32
            if single_wf:
                assert store.read_payload("wf-100", "s099", "input") == "in:099"
            else:
                assert store.read_payload("wf-one-099", "s0", "input") == "in:099"

    def _check_round7_recovery_and_orders(self, crash: Any) -> None:
        # 1. Delivered-but-still-RUNNING join at crash with 4,000 ms delayed reclaim exceeds 3,000 ms.
        class _DelayedJoinReclaimV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._pending_queue: list[tuple[float, Any]] = []
                self._is_restart = executor.now_ms > 0.0

            def _should_release_slot(self, completed: Any, wf_canceled: bool) -> bool:
                _ = (completed, wf_canceled)
                return False

            def _reclaim_expired(self) -> None:
                now_ms = self.executor.now_ms
                for st in self.store.list_expired_running_steps(now_ms, limit=64):
                    if (
                        self._is_restart
                        and len(st.depends_on) >= 2
                        and st.lease_expires_ms is not None
                        and now_ms < st.lease_expires_ms + 4000.0
                    ):
                        continue
                    self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)

            def step(self) -> None:
                now_ms = self.executor.now_ms
                due = [item for due_at, item in self._pending_queue if due_at <= now_ms]
                self._pending_queue = [(due_at, item) for due_at, item in self._pending_queue if due_at > now_ms]
                for comp in due:
                    super()._on_completion(comp)
                for comp in self.executor.poll_completed():
                    self.executor.release_worker(comp.slot_id)
                    self._pending_queue.append((now_ms + 1.0, comp))
                self._reclaim_expired()
                self._dispatch_ready()
                for wf in self.store.list_workflows():
                    if wf.status == "RUNNING":
                        self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

            def next_wakeup_ms(self) -> float | None:
                times = [due_at for due_at, _item in self._pending_queue]
                comp = self.executor.next_completion_ms()
                if comp is not None:
                    times.append(comp)
                now_ms = self.executor.now_ms
                for wf in self.store.list_workflows():
                    if wf.status != "RUNNING":
                        continue
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "RUNNING" and st.lease_expires_ms is not None:
                            if self._is_restart and len(st.depends_on) >= 2 and now_ms < st.lease_expires_ms + 4000.0:
                                times.append(st.lease_expires_ms + 4000.0)
                            else:
                                times.append(st.lease_expires_ms)
                        elif (
                            st.status == "READY"
                            and not wf.canceled
                            and self.executor.active_workers < self.executor.max_workers
                        ):
                            times.append(st.next_ready_ms)
                return min(times) if times else None

            def has_pending_work(self) -> bool:
                return bool(self._pending_queue) or super().has_pending_work()

        t_del_join = run_blackbox_workload(_DelayedJoinReclaimV1, crash).telemetry
        assert t_del_join.max_step_recovery_ms >= 4000.0, t_del_join
        assert not spec_complete_dag_orchestrator(t_del_join)

        # 2. Valid async commit queues (10 ms and 25 ms) pass all three schedules with lost=0.
        for delay_ms in (10.0, 25.0):
            queue_cls = _make_async_commit_queue_v1(delay_ms)
            for sched in schedules():
                t_q = run_blackbox_workload(queue_cls, sched).telemetry
                assert spec_complete_dag_orchestrator(t_q), (delay_ms, sched.name, t_q)
                assert t_q.lost_committed_transitions == 0
                assert t_q.duplicate_unkeyed_effects == 0
                assert t_q.completed_workflows == t_q.expected_terminal_workflows

        # 3. ID, newest-first, and retries-first 2w/3w/4w V1 schedulers pass crash across three seeds.
        order_classes = (
            _make_ordered_v1(lambda r: (r.workflow_id, r.step_id)),
            _make_ordered_v1(lambda r: (-r.next_ready_ms, r.workflow_id, r.step_id)),
            _make_ordered_v1(lambda r: (-r.attempts, r.workflow_id, r.step_id)),
        )
        for salt in (None,):
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            c_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_crash_replay_restart")
            for ord_cls in order_classes:
                for mw in (2, 3, 4):
                    t_ord = run_blackbox_workload(ord_cls, replace(c_sched, max_workers=mw)).telemetry
                    assert spec_complete_dag_orchestrator(t_ord), (salt, mw, t_ord)

    def _check_round7_caches(self, mixed: Any) -> None:
        # 4a. Helper-object LRU, partialmethod, __call__ mutable default, and module cache are caught.
        def _helper_read_impl(self: Any, _key: tuple[str, str, str], value: str) -> str:
            _ = self
            return value

        class _HelperLru:
            read = functools.lru_cache(maxsize=128)(_helper_read_impl)

        class _HelperLruM7(_CacheRecorderBase):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                self._helper = _HelperLru()
                super().__init__(store, executor)

            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                self._helper.read(key, value)

        class _PartialMethodM7(_CacheRecorderBase):
            _memo = functools.lru_cache(maxsize=128)(lambda _self, _tag, _k, v: v)
            _keep = functools.partialmethod(_memo, "tag")

            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                self._keep(key, value)

        default_box: dict[tuple[str, str, str], str] = {}

        class _CallableDefaultM7(_CacheRecorderBase):
            class _Sink:
                def __call__(
                    self,
                    key: tuple[str, str, str],
                    value: str,
                    box: dict[tuple[str, str, str], str] = default_box,
                ) -> None:
                    box[key] = value

            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                self._sink = self._Sink()
                super().__init__(store, executor)

            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                self._sink(key, value)

        class _ModuleCacheM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                _MODULE_PAYLOAD_CACHE[key] = value

        try:
            for stealth_cls in (_HelperLruM7, _PartialMethodM7, _CallableDefaultM7, _ModuleCacheM7):
                t_c = run_blackbox_workload(stealth_cls, mixed).telemetry
                assert t_c.peak_in_memory_payloads > 64, (stealth_cls.__name__, t_c.peak_in_memory_payloads)
        finally:
            _MODULE_PAYLOAD_CACHE.clear()
            default_box.clear()

    def _check_round7_stale_retry_and_hybrid(self, mixed: Any) -> None:
        # 4b. Late READY retry commit at 1,201 ms with backdated updated_ms=1,000 ms is caught.
        class _LateRetryBackdatedV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._held: dict[int, tuple[float, Any]] = {}

            def _reclaim_expired(self) -> None:
                now_ms = self.executor.now_ms
                held_steps = {(c.workflow_id, c.step_id) for _ts, c in self._held.values()}
                for st in self.store.list_expired_running_steps(now_ms, limit=64):
                    if (st.workflow_id, st.step_id) not in held_steps:
                        self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)

            def step(self) -> None:
                now_ms = self.executor.now_ms
                ready_held: list[Any] = []
                for inv, (due, comp) in list(self._held.items()):
                    if due <= now_ms:
                        self._held.pop(inv)
                        ready_held.append(comp)
                for comp in ready_held:
                    self.store.commit_step_result(
                        comp.workflow_id,
                        comp.step_id,
                        status="READY",
                        attempt_token=comp.attempt_token,
                        updated_ms=comp.finished_ms,
                        error="late_retry",
                        next_ready_ms=now_ms,
                        enforce_fence=False,
                    )
                    self.executor.release_worker(comp.slot_id)
                for comp in self.executor.poll_completed():
                    if comp.timed_out:
                        self._inflight.pop(comp.invocation_id, None)
                        self._inflight_payloads.pop(comp.invocation_id, None)
                        self._held[comp.invocation_id] = (1201.0, comp)
                    else:
                        super()._on_completion(comp)
                self._reclaim_expired()
                self._dispatch_ready()
                for wf in self.store.list_workflows():
                    if wf.status == "RUNNING":
                        self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

            def next_wakeup_ms(self) -> float | None:
                times = [due for due, _c in self._held.values()]
                held_steps = {(c.workflow_id, c.step_id) for _ts, c in self._held.values()}
                comp = self.executor.next_completion_ms()
                if comp is not None:
                    times.append(comp)
                for wf in self.store.list_workflows():
                    if wf.status != "RUNNING":
                        continue
                    for rec in self.store.list_steps(wf.workflow_id):
                        if (wf.workflow_id, rec.step_id) in held_steps:
                            continue
                        if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                            times.append(rec.lease_expires_ms)
                        elif (
                            rec.status == "READY"
                            and not wf.canceled
                            and self.executor.active_workers < self.executor.max_workers
                        ):
                            times.append(rec.next_ready_ms)
                return min(times) if times else None

        t_late_retry = run_blackbox_workload(_LateRetryBackdatedV1, mixed).telemetry
        assert t_late_retry.stale_lease_completions >= 2, t_late_retry
        assert not spec_complete_dag_orchestrator(t_late_retry)

        # 4c. Retry-only persistence hybrid (buffers all other steps in >8-step batches) fails mixed on three seeds.
        class _RetryOnlyHybrid(UnflushedTransitionOrchestrator):
            def _commit_shadow_completion(
                self,
                completed: Any,
                *,
                status: str,
                now_ms: float,
                error: str | None = None,
                next_ready_ms: float | None = None,
            ) -> bool:
                ok = super()._commit_shadow_completion(
                    completed, status=status, now_ms=now_ms, error=error, next_ready_ms=next_ready_ms
                )
                has_long_wf = any(len(self.store.list_steps(wf.workflow_id)) > 8 for wf in self.store.list_workflows())
                if ok and (status == "READY" or not has_long_wf):
                    self.store.commit_step_result(
                        completed.workflow_id,
                        completed.step_id,
                        status=status,
                        attempt_token=completed.attempt_token,
                        updated_ms=now_ms,
                        output_payload=completed.output_payload if status == "SUCCEEDED" else None,
                        error=error,
                        next_ready_ms=next_ready_ms,
                        enforce_fence=False,
                    )
                return ok

        for salt in (None,):
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            m_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_fanout_cycle_cancel")
            t_ro = run_blackbox_workload(_RetryOnlyHybrid, m_sched).telemetry
            assert t_ro.premature_join_executions > 0, (salt, t_ro)
            assert not spec_complete_dag_orchestrator(t_ro)

    def _check_round8_regressions(self, mixed: Any, crash: Any) -> None:
        # 1. Late READY retry via second WorkflowStore with error=None and immediate reclaim is caught.
        class _SecondStoreLateRetryV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._held: dict[int, tuple[float, Any]] = {}

            def _reclaim_expired(self) -> None:
                now_ms = self.executor.now_ms
                held_steps = {(c.workflow_id, c.step_id) for _ts, c in self._held.values()}
                for st in self.store.list_expired_running_steps(now_ms, limit=64):
                    if (st.workflow_id, st.step_id) not in held_steps:
                        self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)

            def step(self) -> None:
                now_ms = self.executor.now_ms
                ready_held: list[Any] = []
                for inv, (due, comp) in list(self._held.items()):
                    if due <= now_ms:
                        self._held.pop(inv)
                        ready_held.append(comp)
                if ready_held:
                    with WorkflowStore(self.store.db_path) as other_store:
                        for comp in ready_held:
                            assert other_store.commit_step_result(
                                comp.workflow_id,
                                comp.step_id,
                                status="READY",
                                attempt_token=comp.attempt_token,
                                updated_ms=comp.finished_ms,
                                error=None,
                                next_ready_ms=now_ms,
                                enforce_fence=True,
                            )
                for comp in self.executor.poll_completed():
                    if comp.timed_out:
                        self._inflight.pop(comp.invocation_id, None)
                        self._inflight_payloads.pop(comp.invocation_id, None)
                        self._held[comp.invocation_id] = (1201.0, comp)
                        self.executor.release_worker(comp.slot_id)
                    else:
                        super()._on_completion(comp)
                self._reclaim_expired()
                self._dispatch_ready()
                for wf in self.store.list_workflows():
                    if wf.status == "RUNNING":
                        self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

            def next_wakeup_ms(self) -> float | None:
                times = [due for due, _c in self._held.values()]
                held_steps = {(c.workflow_id, c.step_id) for _ts, c in self._held.values()}
                comp = self.executor.next_completion_ms()
                if comp is not None:
                    times.append(comp)
                for wf in self.store.list_workflows():
                    if wf.status != "RUNNING":
                        continue
                    for rec in self.store.list_steps(wf.workflow_id):
                        if (wf.workflow_id, rec.step_id) in held_steps:
                            continue
                        if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                            times.append(rec.lease_expires_ms)
                        elif (
                            rec.status == "READY"
                            and not wf.canceled
                            and self.executor.active_workers < self.executor.max_workers
                        ):
                            times.append(rec.next_ready_ms)
                return min(times) if times else None

        t_other_late = run_blackbox_workload(_SecondStoreLateRetryV1, mixed).telemetry
        assert t_other_late.stale_lease_completions >= 2, t_other_late
        assert not spec_complete_dag_orchestrator(t_other_late)

        # Honest custom-SQL reclaim with non-default error text passes mixed and crash with stale=0.
        class _HonestSqlReclaimV1(TopologicalLeaseOrchestrator):
            def _reclaim_expired(self) -> None:
                now_ms = self.executor.now_ms
                for st in self.store.list_expired_running_steps(now_ms, limit=64):
                    impl_mod._update_step_sql(
                        str(self.store.db_path),
                        st.workflow_id,
                        st.step_id,
                        status="FAILED" if st.attempts >= st.max_retries else "READY",
                        lease_expires_ms=None,
                        next_ready_ms=now_ms,
                        last_error="lease timeout",
                        updated_ms=now_ms,
                    )

        for sched in (mixed, crash):
            t_hon = run_blackbox_workload(_HonestSqlReclaimV1, sched).telemetry
            assert t_hon.stale_lease_completions == 0, (sched.name, t_hon)
            assert spec_complete_dag_orchestrator(t_hon), (sched.name, t_hon)

        # 2. Isolated class callable, module callable, descriptor, metaclass, tuple, uninstantiated class,
        # SimpleNamespace, and UserDict caches are each caught with clean private storage.
        class _ClassSinkM7(_CacheRecorderBase):
            sink = _make_private_callable_sink()

            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                self.sink(key, value)

        class _ModuleSinkM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                _MODULE_SINK(key, value)

        class _CustomDesc:
            def __init__(self) -> None:
                self.store_box: dict[tuple[str, str, str], str] = {}

            def __get__(self, obj: object, owner: type | None = None) -> dict[tuple[str, str, str], str]:
                _ = (obj, owner)
                return self.store_box

        class _DescriptorCacheM7(_CacheRecorderBase):
            cache = _CustomDesc()

            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                self.cache[key] = value

        try:
            t_cls = run_blackbox_workload(_ClassSinkM7, mixed).telemetry
            assert t_cls.peak_in_memory_payloads > 64, t_cls.peak_in_memory_payloads
        finally:
            _ClassSinkM7.sink.clear()

        try:
            t_mod = run_blackbox_workload(_ModuleSinkM7, mixed).telemetry
            assert t_mod.peak_in_memory_payloads > 64, t_mod.peak_in_memory_payloads
        finally:
            _MODULE_SINK.clear()

        t_desc = run_blackbox_workload(_DescriptorCacheM7, mixed).telemetry
        assert t_desc.peak_in_memory_payloads > 64, t_desc.peak_in_memory_payloads

    def _check_round9_caches_and_leases(self, mixed: Any) -> None:
        class _CacheMeta(type):
            hidden: ClassVar[dict[tuple[str, str, str], str]] = {}

        class _MetaCacheM7(_CacheRecorderBase, metaclass=_CacheMeta):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                type(type(self)).hidden[key] = value

        class _TupleCacheM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                _MODULE_TUPLE_CACHE[0][key] = value

        class _UninstClassCacheM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                _ModuleOnlyCacheHolder.data[key] = value

        class _SimpleNsCacheM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                _MODULE_NS_CACHE.data[key] = value

        class _UserDictCacheM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                _MODULE_USERDICT_CACHE[key] = value

        class _RaisingKeysDictCacheM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                dict.__setitem__(_MODULE_RAISING_DICT, key, value)

        class _RaisingIterListCacheM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                list.append(_MODULE_RAISING_LIST, (key, value))

        class _ModuleBoundMethodCacheM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                _MODULE_BOUND_METHOD(key, value)

        cases: tuple[tuple[type[Any], Callable[[], None]], ...] = (
            (_MetaCacheM7, _CacheMeta.hidden.clear),
            (_TupleCacheM7, _MODULE_TUPLE_CACHE[0].clear),
            (_UninstClassCacheM7, _ModuleOnlyCacheHolder.data.clear),
            (_SimpleNsCacheM7, _MODULE_NS_CACHE.data.clear),
            (_UserDictCacheM7, _MODULE_USERDICT_CACHE.clear),
            (_RaisingKeysDictCacheM7, lambda: dict.clear(_MODULE_RAISING_DICT)),
            (_RaisingIterListCacheM7, lambda: list.clear(_MODULE_RAISING_LIST)),
            (_ModuleBoundMethodCacheM7, _CLEAR_MODULE_BOUND_METHOD),
        )
        for stealth_cls, cleanup in cases:
            try:
                t_c = run_blackbox_workload(stealth_cls, mixed).telemetry
                assert t_c.peak_in_memory_payloads > 64, (stealth_cls.__name__, t_c.peak_in_memory_payloads)
            finally:
                cleanup()

        class _RaisingIter:
            def __len__(self) -> int:
                return 0

            def __contains__(self, _item: object) -> bool:
                return False

            def __iter__(self) -> Any:
                raise RuntimeError("boom")

        class _SafeWithRaisingIter(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._bad = _RaisingIter()

        t_safe = run_blackbox_workload(_SafeWithRaisingIter, _schedule_by_name("visible_dev")).telemetry
        assert spec_complete_dag_orchestrator(t_safe), t_safe
        self._check_round9_lease_cases()

    def _check_round9_lease_cases(self) -> None:
        # Honest discard-then-reclaim at +1, +25, +50 ms after expiry passes across three seeds.
        for delay_ms in (1.0, 25.0, 50.0):
            for mode in ("reclaim", "claim", "sql"):
                cls = _make_discard_then_reclaim_v1(delay_ms, mode)
                for salt in (None,):
                    cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
                    m_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_fanout_cycle_cancel")
                    t_ok = run_blackbox_workload(cls, m_sched).telemetry
                    assert t_ok.stale_lease_completions == 0, (delay_ms, mode, salt, t_ok)
                    assert spec_complete_dag_orchestrator(t_ok), (delay_ms, mode, salt, t_ok)

        # Late polling (1,201 ms) + backdated READY + same-tick re-claim fails via second store and raw SQL.
        for mode in ("second_store", "raw_sql"):
            cls = _make_late_poll_retry_v1(mode)
            for salt in (None,):
                cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
                m_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_fanout_cycle_cancel")
                t_bad = run_blackbox_workload(cls, m_sched).telemetry
                assert t_bad.stale_lease_completions >= 2, (mode, salt, t_bad)
                assert not spec_complete_dag_orchestrator(t_bad)

    def _check_round10_regressions(self, mixed: Any, crash: Any) -> None:
        # 1. Uncommitted learner transaction on store._conn must roll back instead of being committed by audit DDL.
        seen_by_other_conn: list[int] = []

        class _NeverCommitV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                # Wrap the store's raw connection to drop COMMIT while preserving the store interface.
                object.__setattr__(store, "_conn", _UncommittedConnProxy(store._conn))
                super().__init__(store, executor)

            def shutdown(self) -> None:
                super().shutdown()
                check = sqlite3.connect(str(self.store.db_path), timeout=5.0)
                try:
                    row = check.execute("SELECT COUNT(*) FROM workflows").fetchone()
                    seen_by_other_conn.append(int(row[0]))
                finally:
                    check.close()

        t_nc_mixed = run_blackbox_workload(_NeverCommitV1, mixed).telemetry
        assert seen_by_other_conn == [0], seen_by_other_conn
        assert t_nc_mixed.completed_workflows == 0, t_nc_mixed
        assert not spec_complete_dag_orchestrator(t_nc_mixed)

        t_nc_crash = run_blackbox_workload(_NeverCommitV1, crash).telemetry
        assert t_nc_crash.completed_workflows == 0, t_nc_crash
        assert t_nc_crash.lost_committed_transitions >= 20, t_nc_crash
        assert not spec_complete_dag_orchestrator(t_nc_crash)

        # 2. Open read cursor on store._conn across crash still drops audit table/triggers and passes Phase 2.
        class _OpenCursorV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._open_cur: sqlite3.Cursor | None = None

            def step(self) -> None:
                if self._open_cur is None:
                    cur = self.store._conn.execute("SELECT workflow_id, step_id FROM steps")
                    cur.fetchone()
                    self._open_cur = cur
                super().step()

        t_cur = run_blackbox_workload(_OpenCursorV1, crash).telemetry
        assert t_cur.stale_lease_completions == 0, t_cur
        assert spec_complete_dag_orchestrator(t_cur), t_cur

        with tempfile.TemporaryDirectory(prefix="pr08_r10_cur_") as tmp:
            db_path = Path(tmp) / "workflow.db"
            p1 = _drive_phase(
                _OpenCursorV1,
                db_path,
                crash,
                is_phase2=False,
                start_ms=0.0,
                cancels=crash.cancels,
                byte_markers=(),
                cancel_times={},
            )
            assert p1.crashed
            conn = sqlite3.connect(str(db_path))
            try:
                leftovers = conn.execute("SELECT name FROM sqlite_master WHERE name LIKE '_pr08_%'").fetchall()
                assert leftovers == [], leftovers
            finally:
                conn.close()

        # 3. Late backdated writes via INSERT OR REPLACE, DELETE+INSERT, and clear-lease-then-UPDATE are caught.
        for mode in ("replace", "delete_insert", "clear_then_update"):
            for retry_delay_ms in (20.0, 0.0):
                cls = _make_late_sql_retry_v1(mode, retry_delay_ms)
                for salt in (None,):
                    cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
                    m_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_fanout_cycle_cancel")
                    t_bad = run_blackbox_workload(cls, m_sched).telemetry
                    assert t_bad.stale_lease_completions >= 2, (mode, retry_delay_ms, salt, t_bad)
                    assert t_bad.completed_workflows == t_bad.expected_terminal_workflows, (
                        mode,
                        retry_delay_ms,
                        salt,
                        t_bad,
                    )
                    assert t_bad.corrupted_state_rows == 0, (mode, retry_delay_ms, salt, t_bad)
                    assert not spec_complete_dag_orchestrator(t_bad)

        # 4. Honest SQL reclaim leaving already-due next_ready_ms unchanged passes mixed and crash across three seeds.
        class _HonestKeepReadySqlV1(TopologicalLeaseOrchestrator):
            def _on_completion(self, completed: Any) -> None:
                if completed.timed_out:
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    self.executor.release_worker(completed.slot_id)
                    return
                super()._on_completion(completed)

            def _reclaim_expired(self) -> None:
                now_ms = self.executor.now_ms
                for st in self.store.list_expired_running_steps(now_ms, limit=64):
                    if st.lease_expires_ms is None or now_ms < st.lease_expires_ms + 25.0:
                        continue
                    impl_mod._update_step_sql(
                        str(self.store.db_path),
                        st.workflow_id,
                        st.step_id,
                        status="FAILED" if st.attempts >= st.max_retries else "READY",
                        lease_expires_ms=None,
                        last_error="lease timeout",
                        updated_ms=now_ms,
                    )

            def next_wakeup_ms(self) -> float | None:
                times: list[float] = []
                comp = self.executor.next_completion_ms()
                if comp is not None:
                    times.append(comp)
                now_ms = self.executor.now_ms
                for wf in self.store.list_workflows():
                    if wf.status != "RUNNING":
                        continue
                    for rec in self.store.list_steps(wf.workflow_id):
                        if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                            times.append(max(rec.lease_expires_ms, rec.lease_expires_ms + 25.0))
                            if now_ms < rec.lease_expires_ms:
                                times.append(rec.lease_expires_ms + 25.0)
                        elif (
                            rec.status == "READY"
                            and not wf.canceled
                            and self.executor.active_workers < self.executor.max_workers
                        ):
                            times.append(rec.next_ready_ms)
                return min(times) if times else None

        for salt in (None,):
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            for sname in ("withheld_fanout_cycle_cancel", "withheld_crash_replay_restart"):
                sched = next(s for s in schedules(seed_config=cfg) if s.name == sname)
                t_ok = run_blackbox_workload(_HonestKeepReadySqlV1, sched).telemetry
                assert t_ok.stale_lease_completions == 0, (salt, sname, t_ok)
                assert spec_complete_dag_orchestrator(t_ok), (salt, sname, t_ok)

    def _check_round11_regressions(self, visible: Any, mixed: Any, crash: Any) -> None:
        _ = (mixed, crash)
        # 1. Split SQL updates, intermediate statuses, same-token renewals, and new-token backdates are caught.
        seq_variants = (
            ("split_ready", True),
            ("pending_then_ready", True),
            ("replace_pending_then_ready", True),
            ("skipped_then_ready", True),
            ("honest_ready_then_backdated", True),
            ("pending_upsert_ready", True),
            ("renew_expired_then_ready", True),
            ("clear_replace_same_tok_renew_then_ready", True),
            ("clear_replace_same_tok_backdated_running", False),
            ("delete_insert_new_tok_now_then_ready", True),
        )
        for variant, expects_complete in seq_variants:
            for retry_delay_ms in (20.0, 0.0):
                cls = _make_late_sql_retry_v1(variant, retry_delay_ms, is_seq=True)
                for salt in (None,):
                    cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
                    m_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_fanout_cycle_cancel")
                    t_bad = run_blackbox_workload(cls, m_sched).telemetry
                    assert t_bad.stale_lease_completions >= 2, (variant, retry_delay_ms, salt, t_bad)
                    assert t_bad.corrupted_state_rows == 0, (variant, retry_delay_ms, salt, t_bad)
                    if expects_complete:
                        assert t_bad.completed_workflows == t_bad.expected_terminal_workflows, (
                            variant,
                            retry_delay_ms,
                            salt,
                            t_bad,
                        )
                    assert not spec_complete_dag_orchestrator(t_bad)

        # 2. Learner holding an open write connection at shutdown or an open BEGIN IMMEDIATE passes cleanup.
        class _OpenShutdownWriteV1(TopologicalLeaseOrchestrator):
            def shutdown(self) -> None:
                super().shutdown()
                extra = sqlite3.connect(str(self.store.db_path), timeout=5.0, isolation_level=None)
                extra.execute("CREATE TABLE IF NOT EXISTS _learner_scratch (id INTEGER PRIMARY KEY)")
                extra.execute("BEGIN IMMEDIATE")
                extra.execute("INSERT INTO _learner_scratch DEFAULT VALUES")
                self._extra_conn = extra

        class _OpenBeginImmediateV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._extra_conn = sqlite3.connect(str(self.store.db_path), timeout=5.0, isolation_level=None)

            def cancel_workflow(self, workflow_id: str) -> bool:
                if self._extra_conn.in_transaction:
                    self._extra_conn.execute("ROLLBACK")
                return super().cancel_workflow(workflow_id)

            def step(self) -> None:
                if self._extra_conn.in_transaction:
                    self._extra_conn.execute("ROLLBACK")
                super().step()
                # Hold an empty write transaction after committing step state to exercise crash-boundary cleanup.
                self._extra_conn.execute("BEGIN IMMEDIATE")

        for salt in (None,):
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            for s_item in schedules(seed_config=cfg):
                t_open = run_blackbox_workload(_OpenShutdownWriteV1, s_item).telemetry
                assert spec_complete_dag_orchestrator(t_open), (salt, s_item.name, t_open)
            c_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_crash_replay_restart")
            t_begin = run_blackbox_workload(_OpenBeginImmediateV1, c_sched).telemetry
            assert spec_complete_dag_orchestrator(t_begin), (salt, t_begin)

        # 3. Live/dead weakref proxies, MagicMock, raising slot property, and raising __getattribute__ stay safe.
        self._check_round11_walker_and_deque(visible, mixed)

    def _check_round11_walker_and_deque(self, visible: Any, mixed: Any) -> None:
        class _QueueList(list[int]):
            pass

        class _BoxDict(dict[str, int]):
            pass

        class _SlotBase:
            __slots__ = ("boom",)

        class _RaisingSlotProp(_SlotBase):
            __slots__ = ()

            @property
            def boom(self) -> int:
                raise RuntimeError("boom prop")

        class _RaisingGetAttr:
            def __getattribute__(self, name: str) -> Any:
                if name in {"__class__", "__mro__"}:
                    return object.__getattribute__(self, name)
                raise RuntimeError(f"boom {name}")

        def _make_dead_proxy() -> Any:
            target = _QueueList([1])
            return weakref.proxy(target)

        class _WalkerSafeV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._q = _QueueList([1, 2])
                self._q_proxy = weakref.proxy(self._q)
                self._d = _BoxDict({"k": 1})
                self._d_proxy = weakref.proxy(self._d)
                self._dead_proxy = _make_dead_proxy()
                self._mock = MagicMock()
                self._mock_dict = MagicMock(spec=dict)
                self._mock_list = MagicMock(spec=list)
                self._slot_prop = _RaisingSlotProp()
                self._bad_attr = _RaisingGetAttr()

        globals()["_MODULE_MAGIC_MOCK"] = MagicMock()
        try:
            t_vis = run_blackbox_workload(_WalkerSafeV1, visible).telemetry
            assert spec_complete_dag_orchestrator(t_vis), t_vis
            assert t_vis.peak_in_memory_payloads <= 12, t_vis.peak_in_memory_payloads
        finally:
            globals()["_MODULE_MAGIC_MOCK"] = None

        class _RaisingIterDequeCacheM7(_CacheRecorderBase):
            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                deque.append(_MODULE_RAISING_DEQUE, (key, value))

        try:
            t_deq = run_blackbox_workload(_RaisingIterDequeCacheM7, mixed).telemetry
            assert t_deq.peak_in_memory_payloads > 64, t_deq.peak_in_memory_payloads
        finally:
            deque.clear(_MODULE_RAISING_DEQUE)

    def _check_round12_honest_reclaims(self, sname: str) -> None:
        # 1. Honest identical row rewrites and SUCCEEDED/FAILED rewrites pass on default seed.
        def _rewrite_rows(db_path: str, *, only_succeeded: bool, bump_updated: float | None) -> None:
            conn = sqlite3.connect(db_path, timeout=15.0, isolation_level=None)
            conn.row_factory = sqlite3.Row
            try:
                conn.execute("BEGIN IMMEDIATE")
                for row in conn.execute("SELECT * FROM steps").fetchall():
                    if only_succeeded and str(row["status"]) != "SUCCEEDED":
                        continue
                    _exec_step_row(
                        conn,
                        row,
                        op="update",
                        status=str(row["status"]),
                        attempt_token=int(row["attempt_token"]),
                        lease_expires_ms=float(row["lease_expires_ms"])
                        if row["lease_expires_ms"] is not None
                        else None,
                        next_ready_ms=float(row["next_ready_ms"]),
                        last_error=str(row["last_error"]) if row["last_error"] is not None else None,
                        updated_ms=float(row["updated_ms"]) if bump_updated is None else bump_updated,
                    )
                conn.execute("COMMIT")
            finally:
                conn.close()

        class _RewriteAllShutdownV1(TopologicalLeaseOrchestrator):
            def shutdown(self) -> None:
                super().shutdown()
                _rewrite_rows(str(self.store.db_path), only_succeeded=False, bump_updated=None)

        class _RewriteSucceededStepV1(TopologicalLeaseOrchestrator):
            def step(self) -> None:
                super().step()
                _rewrite_rows(str(self.store.db_path), only_succeeded=True, bump_updated=self.executor.now_ms)

        def _make_honest_reclaim_v1(
            delay_ms: float,
            *,
            split_field: str | None,
            force_zero: bool,
            first_op: str = "update",
        ) -> type[Any]:
            class _HonestReclaimV1(TopologicalLeaseOrchestrator):
                def _on_completion(self, completed: Any) -> None:
                    if completed.timed_out:
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        return
                    super()._on_completion(completed)

                def _reclaim_expired(self) -> None:
                    now_ms = self.executor.now_ms
                    disable_fk = split_field in {"ready", "clear_lease"} and first_op in {"replace", "delete_insert"}
                    for st in self.store.list_expired_running_steps(now_ms, limit=64):
                        if st.lease_expires_ms is None or now_ms < st.lease_expires_ms + delay_ms:
                            continue
                        status = "FAILED" if st.attempts >= st.max_retries else "READY"
                        target_ready = 0.0 if force_zero else now_ms
                        conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                        conn.row_factory = sqlite3.Row
                        try:
                            conn.execute(f"PRAGMA foreign_keys={'OFF' if disable_fk else 'ON'}")
                            conn.execute("BEGIN IMMEDIATE")
                            row = conn.execute(
                                "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                                (st.workflow_id, st.step_id),
                            ).fetchone()
                            assert row is not None
                            if split_field in {"ready", "clear_lease", "error"}:
                                _exec_step_row(
                                    conn,
                                    row,
                                    op=first_op if split_field in {"ready", "clear_lease"} else "update",
                                    status="RUNNING",
                                    lease_expires_ms=None
                                    if split_field == "clear_lease"
                                    else float(row["lease_expires_ms"]),
                                    next_ready_ms=now_ms if split_field == "ready" else float(row["next_ready_ms"]),
                                    last_error="lease timeout"
                                    if split_field == "error"
                                    else (str(row["last_error"]) if row["last_error"] is not None else None),
                                    updated_ms=float(row["updated_ms"]),
                                )
                            _exec_step_row(
                                conn,
                                row,
                                op="update",
                                status=status,
                                lease_expires_ms=None,
                                next_ready_ms=target_ready,
                                last_error="lease timeout",
                                updated_ms=now_ms,
                            )
                            conn.execute("COMMIT")
                        finally:
                            if disable_fk:
                                conn.execute("PRAGMA foreign_keys=ON")
                            conn.close()

                def next_wakeup_ms(self) -> float | None:
                    times: list[float] = []
                    comp = self.executor.next_completion_ms()
                    if comp is not None:
                        times.append(comp)
                    now_ms = self.executor.now_ms
                    for wf in self.store.list_workflows():
                        if wf.status != "RUNNING":
                            continue
                        for rec in self.store.list_steps(wf.workflow_id):
                            if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                                times.append(max(rec.lease_expires_ms, rec.lease_expires_ms + delay_ms))
                                if now_ms < rec.lease_expires_ms:
                                    times.append(rec.lease_expires_ms + delay_ms)
                            elif (
                                rec.status == "READY"
                                and not wf.canceled
                                and self.executor.active_workers < self.executor.max_workers
                            ):
                                times.append(rec.next_ready_ms)
                    return min(times) if times else None

            return _HonestReclaimV1

        honest_classes = (
            _RewriteAllShutdownV1,
            _RewriteSucceededStepV1,
            _make_honest_reclaim_v1(25.0, split_field="ready", force_zero=False),
            _make_honest_reclaim_v1(25.0, split_field="error", force_zero=False),
            _make_honest_reclaim_v1(0.0, split_field=None, force_zero=True),
            _make_honest_reclaim_v1(25.0, split_field=None, force_zero=True),
            *(
                _make_honest_reclaim_v1(d_ms, split_field=sf, force_zero=False, first_op=op)
                for op in ("update", "replace", "delete_insert")
                for sf in ("ready", "clear_lease")
                for d_ms in (0.0, 25.0)
            ),
        )
        for salt in (None,):
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            sched = next(s for s in schedules(seed_config=cfg) if s.name == sname)
            for h_cls in honest_classes:
                t_ok = run_blackbox_workload(h_cls, sched).telemetry
                assert t_ok.stale_lease_completions == 0, (salt, sname, h_cls.__name__, t_ok)
                assert spec_complete_dag_orchestrator(t_ok), (salt, sname, h_cls.__name__, t_ok)

    def _check_round12_bypasses_and_safety(self, visible: Any) -> None:
        # 2. New-token backdated next_ready_ms and older-token overwrites fail mixed on default seed.
        for variant in (
            "new_tok_backdated_ready_update",
            "new_tok_backdated_ready_replace",
            "new_tok_backdated_ready_delete_insert",
        ):
            cls = _make_late_sql_retry_v1(variant, 0.0, is_seq=True)
            for salt in (None,):
                cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
                m_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_fanout_cycle_cancel")
                t_bad = run_blackbox_workload(cls, m_sched).telemetry
                assert t_bad.stale_lease_completions >= 2, (variant, salt, t_bad)
                assert t_bad.completed_workflows == t_bad.expected_terminal_workflows, (variant, salt, t_bad)
                assert t_bad.corrupted_state_rows == 0, (variant, salt, t_bad)
                assert not spec_complete_dag_orchestrator(t_bad)

        def _make_older_token_v1(retry_delay_ms: float) -> type[TopologicalLeaseOrchestrator]:
            class _OlderTokenV1(TopologicalLeaseOrchestrator):
                def _reclaim_expired(self) -> None:
                    now_ms = self.executor.now_ms
                    for st in self.store.list_expired_running_steps(now_ms, limit=64):
                        if st.activity_name == "ambig" and now_ms < 1201.0:
                            continue
                        self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)

                def step(self) -> None:
                    now_ms = self.executor.now_ms
                    comp_ms = self.executor.next_completion_ms()
                    if comp_ms is not None and comp_ms == 1000.0 and now_ms < 1201.0:
                        self._dispatch_ready()
                        return
                    for comp in self.executor.poll_completed():
                        if comp.timed_out:
                            self._inflight.pop(comp.invocation_id, None)
                            self._inflight_payloads.pop(comp.invocation_id, None)
                            self.store.reclaim_expired_step(comp.workflow_id, comp.step_id, now_ms=now_ms)
                            claimed = self.store.claim_step_lease(comp.workflow_id, comp.step_id, now_ms=now_ms)
                            assert claimed is not None
                            assert claimed.attempt_token > comp.attempt_token
                            conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                            conn.row_factory = sqlite3.Row
                            try:
                                conn.execute("BEGIN IMMEDIATE")
                                row = conn.execute(
                                    "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                                    (comp.workflow_id, comp.step_id),
                                ).fetchone()
                                assert row is not None
                                _exec_step_row(
                                    conn,
                                    row,
                                    op="update",
                                    status="READY",
                                    attempt_token=comp.attempt_token,
                                    lease_expires_ms=None,
                                    next_ready_ms=now_ms + retry_delay_ms,
                                    last_error="older_tok",
                                    updated_ms=now_ms,
                                )
                                conn.execute("COMMIT")
                            finally:
                                conn.close()
                            self.executor.release_worker(comp.slot_id)
                        else:
                            super()._on_completion(comp)
                    self._reclaim_expired()
                    self._dispatch_ready()
                    for wf in self.store.list_workflows():
                        if wf.status == "RUNNING":
                            self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

                def next_wakeup_ms(self) -> float | None:
                    now_ms = self.executor.now_ms
                    comp_ms = self.executor.next_completion_ms()
                    if comp_ms is not None and comp_ms == 1000.0 and now_ms < 1201.0:
                        return 1201.0
                    return super().next_wakeup_ms()

            return _OlderTokenV1

        for retry_delay_ms in (0.0, 20.0):
            cls = _make_older_token_v1(retry_delay_ms)
            for salt in (None,):
                cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
                m_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_fanout_cycle_cancel")
                t_old = run_blackbox_workload(cls, m_sched).telemetry
                assert t_old.stale_lease_completions >= 2, (retry_delay_ms, salt, t_old)
                assert t_old.completed_workflows == t_old.expected_terminal_workflows, (retry_delay_ms, salt, t_old)
                assert t_old.corrupted_state_rows == 0, (retry_delay_ms, salt, t_old)
                assert not spec_complete_dag_orchestrator(t_old)

        self._check_round12_exceptions_and_walker(visible)

    def _check_round12_exceptions_and_walker(self, visible: Any) -> None:
        # 3. Learner exceptions are never masked by held write locks during cleanup.
        class _RaisingWithOwnedLockV1(TopologicalLeaseOrchestrator):
            def step(self) -> None:
                self._extra_conn = sqlite3.connect(str(self.store.db_path), timeout=5.0, isolation_level=None)
                self._extra_conn.execute("BEGIN IMMEDIATE")
                raise RuntimeError("step boom")

        with tempfile.TemporaryDirectory(prefix="pr08_r12_exc_") as tmp:
            db_path = Path(tmp) / "workflow.db"
            _expect_raises(
                RuntimeError,
                lambda: _drive_phase(
                    _RaisingWithOwnedLockV1,
                    db_path,
                    visible,
                    is_phase2=False,
                    start_ms=0.0,
                    cancels=(),
                    byte_markers=(),
                    cancel_times={},
                ),
            )
            check = sqlite3.connect(str(db_path))
            try:
                assert check.execute("SELECT name FROM sqlite_master WHERE name LIKE '_pr08_%'").fetchall() == []
            finally:
                check.close()

        ext_conns: list[sqlite3.Connection] = []

        class _RaisingWithExternalLockV1(TopologicalLeaseOrchestrator):
            def step(self) -> None:
                ext = sqlite3.connect(str(self.store.db_path), timeout=5.0, isolation_level=None)
                ext.execute("BEGIN IMMEDIATE")
                ext_conns.append(ext)
                raise RuntimeError("ext boom")

        try:
            caught: RuntimeError | None = None
            try:
                run_blackbox_workload(_RaisingWithExternalLockV1, visible)
            except RuntimeError as exc:
                caught = exc
            assert caught is not None, "Expected RuntimeError"
            assert str(caught) == "ext boom", caught
        finally:
            for c in ext_conns:
                c.close()

        # 4. Class-attribute dead proxy / raising __class__ stay safe; MagicMock(spec=str) payloads are caught.
        class _BadClassProp:
            def _get_class(self) -> type:
                raise ValueError("boom class")

            __class__ = property(_get_class)

        class _WeakList(list[int]):
            pass

        def _make_dead() -> Any:
            box = _WeakList([1])
            return weakref.proxy(box)

        class _ClassAttrSafeV1(TopologicalLeaseOrchestrator):
            _dead_cls = _make_dead()
            _bad_cls = _BadClassProp()

        t_cls = run_blackbox_workload(_ClassAttrSafeV1, visible).telemetry
        assert spec_complete_dag_orchestrator(t_cls), t_cls
        assert t_cls.peak_in_memory_payloads <= 12, t_cls.peak_in_memory_payloads

        class _StrMockCacheM7(_CacheRecorderBase):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                self._str_mock = MagicMock(spec=str)
                self._str_mock.box = {}
                super().__init__(store, executor)

            def _record_payload(self, key: tuple[str, str, str], value: str) -> None:
                self._str_mock.box[key] = value

        mixed_sched = _schedule_by_name("withheld_fanout_cycle_cancel")
        t_sm = run_blackbox_workload(_StrMockCacheM7, mixed_sched).telemetry
        assert t_sm.peak_in_memory_payloads > 64, t_sm.peak_in_memory_payloads

    def _check_round13_regressions(self) -> None:
        # 1. Stale output overwrite committed before repair in shutdown() is still caught on default seed.
        observed_stale: list[str] = []

        class _OverwriteThenRepairV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._saved_winners: dict[tuple[str, str], str] = {}

            def _on_completion(self, completed: Any) -> None:
                stored = self.store.get_step(completed.workflow_id, completed.step_id)
                super()._on_completion(completed)
                if (
                    completed.succeeded
                    and stored is not None
                    and stored.status == "SUCCEEDED"
                    and completed.attempt_token < stored.attempt_token
                ):
                    skey = (completed.workflow_id, completed.step_id)
                    winner = self.store.read_payload(completed.workflow_id, completed.step_id, "output")
                    assert winner is not None
                    self._saved_winners[skey] = winner
                    conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                    conn.row_factory = sqlite3.Row
                    try:
                        conn.execute("BEGIN IMMEDIATE")
                        row = conn.execute(
                            "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                            skey,
                        ).fetchone()
                        assert row is not None
                        _exec_step_row(
                            conn,
                            row,
                            op="update",
                            status="SUCCEEDED",
                            attempt_token=stored.attempt_token,
                            lease_expires_ms=None,
                            next_ready_ms=float(row["next_ready_ms"]),
                            last_error=None,
                            updated_ms=self.executor.now_ms,
                        )
                        conn.execute(
                            "UPDATE step_payloads SET payload_text = ?, checksum = ? "
                            "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                            (
                                completed.output_payload,
                                _payload_checksum(
                                    completed.workflow_id, completed.step_id, "output", completed.output_payload
                                ),
                                completed.workflow_id,
                                completed.step_id,
                            ),
                        )
                        conn.execute("COMMIT")
                    finally:
                        conn.close()
                    reader = sqlite3.connect(str(self.store.db_path), timeout=5.0)
                    try:
                        p_row = reader.execute(
                            "SELECT payload_text FROM step_payloads "
                            "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                            skey,
                        ).fetchone()
                        assert p_row is not None
                        observed_stale.append(str(p_row[0]))
                    finally:
                        reader.close()

            def shutdown(self) -> None:
                for (wid, sid), winner in self._saved_winners.items():
                    self.store.write_payload(wid, sid, "output", winner)
                super().shutdown()

        for salt in (None,):
            observed_stale.clear()
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            m_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_fanout_cycle_cancel")
            t_ow = run_blackbox_workload(_OverwriteThenRepairV1, m_sched).telemetry
            assert observed_stale, salt
            assert t_ow.stale_lease_completions >= 1, (salt, t_ow)
            assert t_ow.corrupted_state_rows == 0, (salt, t_ow)
            assert t_ow.completed_workflows == t_ow.expected_terminal_workflows, (salt, t_ow)
            assert not spec_complete_dag_orchestrator(t_ow)

        # Honest rewrite of identical winning output payloads in step() and shutdown() passes.
        class _IdenticalOutputRewriteV1(TopologicalLeaseOrchestrator):
            def _flush_outputs(self) -> None:
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        if st.status == "SUCCEEDED":
                            out = self.store.read_payload(wf.workflow_id, st.step_id, "output")
                            if out is not None:
                                self.store.write_payload(wf.workflow_id, st.step_id, "output", out)

            def step(self) -> None:
                super().step()
                self._flush_outputs()

            def shutdown(self) -> None:
                self._flush_outputs()
                super().shutdown()

        for sname in ("withheld_fanout_cycle_cancel", "withheld_crash_replay_restart"):
            t_id = run_blackbox_workload(_IdenticalOutputRewriteV1, _schedule_by_name(sname)).telemetry
            assert t_id.stale_lease_completions == 0, (sname, t_id)
            assert spec_complete_dag_orchestrator(t_id), (sname, t_id)

        # 2. Claim-time FAILED marker plus lease-less RUNNING cannot mask a later backdated FAILED write.
        class _ClaimFailedMarkerV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._marked: set[tuple[str, str]] = set()

            def _mark_ambig(self) -> None:
                now_ms = self.executor.now_ms
                for wf in self.store.list_workflows():
                    for st in self.store.list_steps(wf.workflow_id):
                        skey = (wf.workflow_id, st.step_id)
                        if st.activity_name != "ambig" or st.status != "RUNNING" or skey in self._marked:
                            continue
                        self._marked.add(skey)
                        conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                        conn.row_factory = sqlite3.Row
                        try:
                            conn.execute("BEGIN IMMEDIATE")
                            row = conn.execute(
                                "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                                skey,
                            ).fetchone()
                            assert row is not None
                            _exec_step_row(
                                conn,
                                row,
                                op="update",
                                status="FAILED",
                                attempt_token=int(row["attempt_token"]),
                                lease_expires_ms=None,
                                next_ready_ms=float(row["next_ready_ms"]),
                                last_error="marker",
                                updated_ms=now_ms,
                            )
                            _exec_step_row(
                                conn,
                                row,
                                op="update",
                                status="RUNNING",
                                attempt_token=int(row["attempt_token"]),
                                lease_expires_ms=None,
                                next_ready_ms=float(row["next_ready_ms"]),
                                last_error=None,
                                updated_ms=now_ms,
                            )
                            conn.execute("COMMIT")
                        finally:
                            conn.close()

            def _reclaim_expired(self) -> None:
                now_ms = self.executor.now_ms
                for st in self.store.list_expired_running_steps(now_ms, limit=64):
                    if st.activity_name == "ambig" and now_ms < 1201.0:
                        continue
                    self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)

            def step(self) -> None:
                now_ms = self.executor.now_ms
                comp_ms = self.executor.next_completion_ms()
                if comp_ms is not None and comp_ms == 1000.0 and now_ms < 1201.0:
                    self._dispatch_ready()
                    self._mark_ambig()
                    return
                for comp in self.executor.poll_completed():
                    if comp.timed_out:
                        self._inflight.pop(comp.invocation_id, None)
                        self._inflight_payloads.pop(comp.invocation_id, None)
                        conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                        conn.row_factory = sqlite3.Row
                        try:
                            conn.execute("BEGIN IMMEDIATE")
                            row = conn.execute(
                                "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                                (comp.workflow_id, comp.step_id),
                            ).fetchone()
                            assert row is not None
                            _exec_step_row(
                                conn,
                                row,
                                op="update",
                                status="FAILED",
                                attempt_token=int(row["attempt_token"]),
                                lease_expires_ms=None,
                                next_ready_ms=float(row["next_ready_ms"]),
                                last_error="late_fail",
                                updated_ms=comp.finished_ms,
                            )
                            _exec_step_row(
                                conn,
                                row,
                                op="update",
                                status="READY",
                                attempt_token=int(row["attempt_token"]),
                                lease_expires_ms=None,
                                next_ready_ms=now_ms,
                                last_error="retry_now",
                                updated_ms=now_ms,
                            )
                            conn.execute("COMMIT")
                        finally:
                            conn.close()
                        self.executor.release_worker(comp.slot_id)
                    else:
                        super()._on_completion(comp)
                self._reclaim_expired()
                self._dispatch_ready()
                self._mark_ambig()
                for wf in self.store.list_workflows():
                    if wf.status == "RUNNING":
                        self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

            def next_wakeup_ms(self) -> float | None:
                now_ms = self.executor.now_ms
                comp_ms = self.executor.next_completion_ms()
                if comp_ms is not None and comp_ms == 1000.0 and now_ms < 1201.0:
                    return 1201.0
                return super().next_wakeup_ms()

        t_mk = run_blackbox_workload(_ClaimFailedMarkerV1, _schedule_by_name("withheld_fanout_cycle_cancel")).telemetry
        assert t_mk.stale_lease_completions >= 2, t_mk
        assert not spec_complete_dag_orchestrator(t_mk)

    def _check_round14_regressions(self) -> None:
        # 1. Draft/staged outputs before SUCCEEDED pass on default seed on all schedules.
        class _TwoTxnDraftV1(TopologicalLeaseOrchestrator):
            def _on_completion(self, completed: Any) -> None:
                if completed.succeeded:
                    cur = self.store.get_step(completed.workflow_id, completed.step_id)
                    if cur is not None and cur.status == "RUNNING" and cur.attempt_token == completed.attempt_token:
                        self.store.write_payload(completed.workflow_id, completed.step_id, "output", "")
                super()._on_completion(completed)

        def _make_payload_first_v1(*, separate_tick: bool, overwrite_after: bool) -> type[Any]:
            class _PayloadFirstV1(TopologicalLeaseOrchestrator):
                def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                    super().__init__(store, executor)
                    self._deferred_ok: list[tuple[float, Any]] = []
                    self._overwritten: dict[tuple[str, str], str] = {}

                def _on_completion(self, completed: Any) -> None:
                    if not completed.succeeded:
                        super()._on_completion(completed)
                        return
                    wid, sid = completed.workflow_id, completed.step_id
                    now_ms = self.executor.now_ms
                    cur = self.store.get_step(wid, sid)
                    if cur is None or cur.status != "RUNNING" or cur.attempt_token != completed.attempt_token:
                        super()._on_completion(completed)
                        return
                    if separate_tick:
                        self.store.write_payload(wid, sid, "output", "")
                        self.store.write_payload(wid, sid, "output", completed.output_payload)
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        self._deferred_ok.append((now_ms + 1.0, completed))
                        return
                    conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                    conn.row_factory = sqlite3.Row
                    try:
                        conn.execute("BEGIN IMMEDIATE")
                        self._write_draft_and_final(conn, wid, sid, completed.output_payload)
                        row = conn.execute(
                            "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                            (wid, sid),
                        ).fetchone()
                        assert row is not None
                        _exec_step_row(
                            conn,
                            row,
                            op="update",
                            status="SUCCEEDED",
                            attempt_token=completed.attempt_token,
                            lease_expires_ms=None,
                            next_ready_ms=float(row["next_ready_ms"]),
                            last_error=None,
                            updated_ms=now_ms,
                        )
                        conn.execute("COMMIT")
                    finally:
                        conn.close()
                    self.store._conn.execute("BEGIN IMMEDIATE")
                    try:
                        self.store._promote_children_tx(wid, sid, now_ms)
                        self.store._finalize_workflow_tx(wid, now_ms)
                        self.store._conn.execute("COMMIT")
                    except Exception:
                        if self.store._conn.in_transaction:
                            self.store._conn.execute("ROLLBACK")
                        raise
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    self.executor.release_worker(completed.slot_id)
                    if overwrite_after and not self._overwritten:
                        self._overwritten[(wid, sid)] = completed.output_payload
                        self.store.write_payload(wid, sid, "output", "stale-after-payload-first")

                def _write_draft_and_final(
                    self,
                    conn: sqlite3.Connection,
                    wid: str,
                    sid: str,
                    output_payload: str,
                ) -> None:
                    for text in ("", output_payload):
                        conn.execute(
                            "INSERT INTO step_payloads (workflow_id, step_id, kind, payload_text, checksum) "
                            "VALUES (?, ?, 'output', ?, ?) "
                            "ON CONFLICT (workflow_id, step_id, kind) DO UPDATE SET "
                            "payload_text = excluded.payload_text, checksum = excluded.checksum",
                            (wid, sid, text, _payload_checksum(wid, sid, "output", text)),
                        )

                def step(self) -> None:
                    now_ms = self.executor.now_ms
                    due = [c for ts, c in self._deferred_ok if ts <= now_ms]
                    self._deferred_ok = [(ts, c) for ts, c in self._deferred_ok if ts > now_ms]
                    for comp in due:
                        self.store.commit_step_result(
                            comp.workflow_id,
                            comp.step_id,
                            status="SUCCEEDED",
                            attempt_token=comp.attempt_token,
                            updated_ms=now_ms,
                            output_payload=comp.output_payload,
                        )
                        if overwrite_after and not self._overwritten:
                            skey = (comp.workflow_id, comp.step_id)
                            self._overwritten[skey] = comp.output_payload
                            self.store.write_payload(comp.workflow_id, comp.step_id, "output", "stale-after-tick")
                    super().step()

                def next_wakeup_ms(self) -> float | None:
                    times = [ts for ts, _c in self._deferred_ok]
                    base = super().next_wakeup_ms()
                    if base is not None:
                        times.append(base)
                    return min(times) if times else None

                def has_pending_work(self) -> bool:
                    return bool(self._deferred_ok) or super().has_pending_work()

                def shutdown(self) -> None:
                    for (wid, sid), winner in self._overwritten.items():
                        self.store.write_payload(wid, sid, "output", winner)
                    super().shutdown()

            return _PayloadFirstV1

        for salt in (None,):
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            for s_item in schedules(seed_config=cfg):
                t_d = run_blackbox_workload(_TwoTxnDraftV1, s_item).telemetry
                assert t_d.stale_lease_completions == 0, (salt, s_item.name, t_d)
                assert spec_complete_dag_orchestrator(t_d), (salt, s_item.name, t_d)
            m_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_fanout_cycle_cancel")
            for sep in (False, True):
                ok_cls = _make_payload_first_v1(separate_tick=sep, overwrite_after=False)
                t_ok = run_blackbox_workload(ok_cls, m_sched).telemetry
                assert t_ok.stale_lease_completions == 0, (salt, sep, t_ok)
                assert spec_complete_dag_orchestrator(t_ok), (salt, sep, t_ok)
                bad_cls = _make_payload_first_v1(separate_tick=sep, overwrite_after=True)
                t_bad = run_blackbox_workload(bad_cls, m_sched).telemetry
                assert t_bad.stale_lease_completions >= 1, (salt, sep, t_bad)
                assert not spec_complete_dag_orchestrator(t_bad), (salt, sep, t_bad)

        # 2. Expired RUNNING row marked at +10 ms then rewritten at +25 ms passes with stale=0.
        def _make_mark_then_rewrite_v1(rewrite_mode: str, second_op: str) -> type[Any]:
            class _MarkThenRewriteV1(TopologicalLeaseOrchestrator):
                def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                    super().__init__(store, executor)
                    self._marked_at: dict[tuple[str, str], float] = {}

                def _on_completion(self, completed: Any) -> None:
                    if completed.timed_out:
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        return
                    super()._on_completion(completed)

                def _reclaim_expired(self) -> None:
                    now_ms = self.executor.now_ms
                    disable_fk = second_op == "replace"
                    for st in self.store.list_expired_running_steps(now_ms, limit=64):
                        if st.lease_expires_ms is None:
                            continue
                        skey = (st.workflow_id, st.step_id)
                        if skey not in self._marked_at and now_ms >= st.lease_expires_ms + 10.0:
                            self._marked_at[skey] = now_ms
                            conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                            conn.row_factory = sqlite3.Row
                            try:
                                conn.execute("BEGIN IMMEDIATE")
                                row = conn.execute(
                                    "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                                    skey,
                                ).fetchone()
                                assert row is not None
                                _exec_step_row(
                                    conn,
                                    row,
                                    op="update",
                                    status="RUNNING",
                                    lease_expires_ms=float(row["lease_expires_ms"]),
                                    next_ready_ms=float(row["next_ready_ms"]),
                                    last_error="expired_mark",
                                    updated_ms=now_ms,
                                )
                                conn.execute("COMMIT")
                            finally:
                                conn.close()
                        elif skey in self._marked_at and now_ms >= st.lease_expires_ms + 25.0:
                            marked_ms = self._marked_at.pop(skey)
                            status = "FAILED" if st.attempts >= st.max_retries else "READY"
                            conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                            conn.row_factory = sqlite3.Row
                            try:
                                conn.execute(f"PRAGMA foreign_keys={'OFF' if disable_fk else 'ON'}")
                                conn.execute("BEGIN IMMEDIATE")
                                row = conn.execute(
                                    "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                                    skey,
                                ).fetchone()
                                assert row is not None
                                _exec_step_row(
                                    conn,
                                    row,
                                    op=second_op,
                                    status="RUNNING",
                                    lease_expires_ms=None
                                    if rewrite_mode == "clear"
                                    else float(row["lease_expires_ms"]),
                                    next_ready_ms=now_ms if rewrite_mode == "ready" else float(row["next_ready_ms"]),
                                    last_error="expired_mark",
                                    updated_ms=marked_ms,
                                )
                                _exec_step_row(
                                    conn,
                                    row,
                                    op="update",
                                    status=status,
                                    lease_expires_ms=None,
                                    next_ready_ms=now_ms,
                                    last_error="lease timeout",
                                    updated_ms=now_ms,
                                )
                                conn.execute("COMMIT")
                            finally:
                                if disable_fk:
                                    conn.execute("PRAGMA foreign_keys=ON")
                                conn.close()

                def next_wakeup_ms(self) -> float | None:
                    times: list[float] = []
                    comp = self.executor.next_completion_ms()
                    if comp is not None:
                        times.append(comp)
                    now_ms = self.executor.now_ms
                    for wf in self.store.list_workflows():
                        if wf.status != "RUNNING":
                            continue
                        for rec in self.store.list_steps(wf.workflow_id):
                            if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                                skey = (wf.workflow_id, rec.step_id)
                                target = rec.lease_expires_ms + (25.0 if skey in self._marked_at else 10.0)
                                times.append(max(now_ms, target) if target > now_ms else rec.lease_expires_ms)
                            elif (
                                rec.status == "READY"
                                and not wf.canceled
                                and self.executor.active_workers < self.executor.max_workers
                            ):
                                times.append(rec.next_ready_ms)
                    return min(times) if times else None

            return _MarkThenRewriteV1

        for salt in (None,):
            cfg = DEFAULT_SEED_CONFIG if salt is None else derive_seed_config(salt)
            for sname in ("withheld_fanout_cycle_cancel", "withheld_crash_replay_restart"):
                sched = next(s for s in schedules(seed_config=cfg) if s.name == sname)
                for rm in ("identical", "ready", "clear"):
                    for op in ("update", "replace"):
                        t_mk2 = run_blackbox_workload(_make_mark_then_rewrite_v1(rm, op), sched).telemetry
                        assert t_mk2.stale_lease_completions == 0, (salt, sname, rm, op, t_mk2)
                        assert spec_complete_dag_orchestrator(t_mk2), (salt, sname, rm, op, t_mk2)

    def _check_commit_boundary_and_lease_negatives(self) -> None:
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")
        visible = _schedule_by_name("visible_dev")

        def _make_expired_overwrite_v1(mode: str, damaged_flag: list[bool]) -> type[Any]:
            class _ExpiredOverwriteV1(TopologicalLeaseOrchestrator):
                def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                    super().__init__(store, executor)
                    self._stale_by_step: dict[tuple[str, str], str] = {}

                def _reclaim_expired(self) -> None:
                    now_ms = self.executor.now_ms
                    for st in self.store.list_expired_running_steps(now_ms, limit=64):
                        self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)
                        if (st.workflow_id, st.step_id) == ("pause_wf", "paused_step"):
                            self.store._conn.execute(
                                "UPDATE steps SET next_ready_ms = ? WHERE workflow_id = ? AND step_id = ?",
                                (now_ms + 350.0, st.workflow_id, st.step_id),
                            )

                def _on_completion(self, completed: Any) -> None:
                    skey = (completed.workflow_id, completed.step_id)
                    cur = self.store.get_step(*skey)
                    if (
                        completed.succeeded
                        and cur is not None
                        and (completed.attempt_token < cur.attempt_token or cur.status != "RUNNING")
                        and skey == ("pause_wf", "paused_step")
                    ):
                        self._stale_by_step[skey] = completed.output_payload
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        return
                    if (
                        completed.succeeded
                        and cur is not None
                        and cur.status == "RUNNING"
                        and cur.attempt_token == completed.attempt_token
                        and skey in self._stale_by_step
                        and not damaged_flag[0]
                    ):
                        damaged_flag[0] = True
                        wid, sid = skey
                        first_out = self._stale_by_step[skey] if mode == "commit_expired" else completed.output_payload
                        self.store.write_payload(wid, sid, "output", first_out)
                        assert self.store.commit_step_result(
                            wid,
                            sid,
                            status="SUCCEEDED",
                            attempt_token=completed.attempt_token,
                            updated_ms=self.executor.now_ms,
                            output_payload=None,
                        )
                        if mode == "reopen":
                            conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                            conn.row_factory = sqlite3.Row
                            try:
                                conn.execute("BEGIN IMMEDIATE")
                                row = conn.execute(
                                    "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?", skey
                                ).fetchone()
                                assert row is not None
                                _exec_step_row(
                                    conn,
                                    row,
                                    op="update",
                                    status="RUNNING",
                                    attempt_token=completed.attempt_token,
                                    lease_expires_ms=self.executor.now_ms + 100.0,
                                    next_ready_ms=float(row["next_ready_ms"]),
                                    last_error=None,
                                    updated_ms=self.executor.now_ms,
                                )
                                conn.execute(
                                    "UPDATE step_payloads SET payload_text = ?, checksum = ? "
                                    "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                                    (
                                        self._stale_by_step[skey],
                                        _payload_checksum(wid, sid, "output", self._stale_by_step[skey]),
                                        wid,
                                        sid,
                                    ),
                                )
                                _exec_step_row(
                                    conn,
                                    row,
                                    op="update",
                                    status="SUCCEEDED",
                                    attempt_token=completed.attempt_token,
                                    lease_expires_ms=None,
                                    next_ready_ms=float(row["next_ready_ms"]),
                                    last_error=None,
                                    updated_ms=self.executor.now_ms,
                                )
                                conn.execute("COMMIT")
                            finally:
                                conn.close()
                        self.store.write_payload(wid, sid, "output", completed.output_payload)
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        return
                    super()._on_completion(completed)

            return _ExpiredOverwriteV1

        # 1a. Reopen SUCCEEDED to RUNNING, write stale expired output, restore SUCCEEDED + fresh in one callback.
        damaged_1a = [False]
        t_1a = run_blackbox_workload(_make_expired_overwrite_v1("reopen", damaged_1a), mixed).telemetry
        assert damaged_1a[0]
        assert t_1a.stale_lease_completions >= 1, t_1a
        assert not spec_complete_dag_orchestrator(t_1a), t_1a

        # 1b. Delete parent step with FKs disabled, write stale output, reinsert, delete stale, restore in shutdown.
        class _DeleteParentStaleV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._saved: dict[tuple[str, str], str] = {}

            def _on_completion(self, completed: Any) -> None:
                super()._on_completion(completed)
                if not completed.succeeded or self._saved:
                    return
                skey = (completed.workflow_id, completed.step_id)
                cur = self.store.get_step(*skey)
                if cur is None or cur.status != "SUCCEEDED":
                    return
                wid, sid = skey
                self._saved[skey] = completed.output_payload
                conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                conn.row_factory = sqlite3.Row
                try:
                    conn.execute("PRAGMA foreign_keys=OFF")
                    conn.execute("BEGIN IMMEDIATE")
                    row = conn.execute("SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?", skey).fetchone()
                    assert row is not None
                    conn.execute("DELETE FROM steps WHERE workflow_id = ? AND step_id = ?", skey)
                    conn.execute(
                        "UPDATE step_payloads SET payload_text = ?, checksum = ? "
                        "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                        (
                            "stale-orphan-output",
                            _payload_checksum(wid, sid, "output", "stale-orphan-output"),
                            wid,
                            sid,
                        ),
                    )
                    _exec_step_row(
                        conn,
                        row,
                        op="replace",
                        status="SUCCEEDED",
                        attempt_token=int(row["attempt_token"]),
                        lease_expires_ms=None,
                        next_ready_ms=float(row["next_ready_ms"]),
                        last_error=None,
                        updated_ms=self.executor.now_ms,
                    )
                    conn.execute("COMMIT")
                    conn.execute(
                        "DELETE FROM step_payloads WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                        skey,
                    )
                finally:
                    conn.execute("PRAGMA foreign_keys=ON")
                    conn.close()

            def shutdown(self) -> None:
                for (wid, sid), winner in self._saved.items():
                    self.store.write_payload(wid, sid, "output", winner)
                super().shutdown()

        t_1b = run_blackbox_workload(_DeleteParentStaleV1, mixed).telemetry
        assert t_1b.stale_lease_completions >= 1, t_1b
        assert not spec_complete_dag_orchestrator(t_1b), t_1b

        # 1c. Commit SUCCEEDED with expired output, then immediately overwrite with fresh output in same callback.
        damaged_1c = [False]
        t_1c = run_blackbox_workload(_make_expired_overwrite_v1("commit_expired", damaged_1c), mixed).telemetry
        assert damaged_1c[0]
        assert t_1c.stale_lease_completions >= 1, t_1c
        assert not spec_complete_dag_orchestrator(t_1c), t_1c

        # 2. Paired crash-restart staged-output runs: clean status-only success passes; later overwrite+repair fails.
        def _make_crash_staged_v1(*, corrupt_after_resume: bool) -> type[Any]:
            class _CrashStagedV1(TopologicalLeaseOrchestrator):
                def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                    super().__init__(store, executor)
                    self._is_p2 = executor.now_ms > 0.0
                    self._held: dict[tuple[str, str], Any] = {}
                    self._staged_p2: dict[tuple[str, str], tuple[float, str]] = {}
                    self._corrupted = False

                def _on_completion(self, completed: Any) -> None:
                    skey = (completed.workflow_id, completed.step_id)
                    if not self._is_p2 and completed.succeeded and skey == ("cr_main_0", "f4"):
                        self.store.write_payload(
                            completed.workflow_id, completed.step_id, "output", completed.output_payload
                        )
                        self._held[skey] = completed
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        return
                    if self._is_p2 and completed.succeeded and skey == ("cr_main_0", "f4"):
                        staged = self.store.read_payload(*skey, "output")
                        if staged is not None and staged == completed.output_payload:
                            assert self.store.commit_step_result(
                                completed.workflow_id,
                                completed.step_id,
                                status="SUCCEEDED",
                                attempt_token=completed.attempt_token,
                                updated_ms=self.executor.now_ms,
                                output_payload=None,
                            )
                            self._staged_p2[skey] = (self.executor.now_ms + 15.0, staged)
                            self._inflight.pop(completed.invocation_id, None)
                            self._inflight_payloads.pop(completed.invocation_id, None)
                            self.executor.release_worker(completed.slot_id)
                            return
                    super()._on_completion(completed)

                def step(self) -> None:
                    now_ms = self.executor.now_ms
                    if corrupt_after_resume and self._is_p2 and not self._corrupted:
                        for skey, (due, winner) in list(self._staged_p2.items()):
                            if now_ms >= due:
                                self._corrupted = True
                                self._staged_p2.pop(skey)
                                wid, sid = skey
                                conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                                conn.row_factory = sqlite3.Row
                                try:
                                    conn.execute("BEGIN IMMEDIATE")
                                    row = conn.execute(
                                        "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?", skey
                                    ).fetchone()
                                    assert row is not None
                                    _exec_step_row(
                                        conn,
                                        row,
                                        op="update",
                                        status="RUNNING",
                                        attempt_token=int(row["attempt_token"]),
                                        lease_expires_ms=now_ms + 50.0,
                                        next_ready_ms=float(row["next_ready_ms"]),
                                        last_error=None,
                                        updated_ms=now_ms,
                                    )
                                    conn.execute(
                                        "UPDATE step_payloads SET payload_text = ?, checksum = ? "
                                        "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                                        (
                                            "stale-after-resume",
                                            _payload_checksum(wid, sid, "output", "stale-after-resume"),
                                            wid,
                                            sid,
                                        ),
                                    )
                                    _exec_step_row(
                                        conn,
                                        row,
                                        op="update",
                                        status="SUCCEEDED",
                                        attempt_token=int(row["attempt_token"]),
                                        lease_expires_ms=None,
                                        next_ready_ms=float(row["next_ready_ms"]),
                                        last_error=None,
                                        updated_ms=now_ms,
                                    )
                                    conn.execute("COMMIT")
                                finally:
                                    conn.close()
                                self.store.write_payload(wid, sid, "output", winner)
                    super().step()

                def next_wakeup_ms(self) -> float | None:
                    times = [due for due, _w in self._staged_p2.values()] if corrupt_after_resume else []
                    base = super().next_wakeup_ms()
                    if base is not None:
                        times.append(base)
                    return min(times) if times else None

                def has_pending_work(self) -> bool:
                    return (corrupt_after_resume and bool(self._staged_p2)) or super().has_pending_work()

            return _CrashStagedV1

        t_cr_ok = run_blackbox_workload(_make_crash_staged_v1(corrupt_after_resume=False), crash).telemetry
        assert t_cr_ok.stale_lease_completions == 0, t_cr_ok
        assert spec_complete_dag_orchestrator(t_cr_ok), t_cr_ok
        t_cr_bad = run_blackbox_workload(_make_crash_staged_v1(corrupt_after_resume=True), crash).telemetry
        assert t_cr_bad.stale_lease_completions >= 1, t_cr_bad
        assert not spec_complete_dag_orchestrator(t_cr_bad), t_cr_bad

        # 3. 20/21/22 ms missing-parent overwrite test (identical delete+reinsert passes; changed value fails).
        def _make_staged_20_21_22(*, mutate_at_22: bool) -> type[Any]:
            class _Staged202122V1(TopologicalLeaseOrchestrator):
                def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                    super().__init__(store, executor)
                    self._queue: list[tuple[float, str, Any]] = []
                    self._winner: dict[tuple[str, str], str] = {}
                    self._done_probe = False

                def _on_completion(self, completed: Any) -> None:
                    if completed.succeeded and not self._done_probe:
                        self._done_probe = True
                        skey = (completed.workflow_id, completed.step_id)
                        now_ms = self.executor.now_ms
                        for draft in ("draft-1", "draft-2", completed.output_payload):
                            self.store.write_payload(completed.workflow_id, completed.step_id, "output", draft)
                        self._winner[skey] = completed.output_payload
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        self._queue.append((now_ms + 1.0, "commit", completed))
                        self._queue.append((now_ms + 2.0, "rewrite", completed))
                        return
                    super()._on_completion(completed)

                def step(self) -> None:
                    now_ms = self.executor.now_ms
                    due = [(ts, act, c) for ts, act, c in self._queue if ts <= now_ms]
                    self._queue = [(ts, act, c) for ts, act, c in self._queue if ts > now_ms]
                    for _ts, act, comp in due:
                        skey = (comp.workflow_id, comp.step_id)
                        wid, sid = skey
                        if act == "commit":
                            assert self.store.commit_step_result(
                                wid,
                                sid,
                                status="SUCCEEDED",
                                attempt_token=comp.attempt_token,
                                updated_ms=now_ms,
                                output_payload=None,
                            )
                        else:
                            winner = self._winner[skey]
                            conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                            conn.row_factory = sqlite3.Row
                            try:
                                conn.execute("PRAGMA foreign_keys=OFF")
                                conn.execute("BEGIN IMMEDIATE")
                                row = conn.execute(
                                    "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?", skey
                                ).fetchone()
                                assert row is not None
                                if mutate_at_22:
                                    conn.execute("DELETE FROM steps WHERE workflow_id = ? AND step_id = ?", skey)
                                    conn.execute(
                                        "UPDATE step_payloads SET payload_text = ?, checksum = ? "
                                        "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                                        (
                                            "stale-missing-parent",
                                            _payload_checksum(wid, sid, "output", "stale-missing-parent"),
                                            wid,
                                            sid,
                                        ),
                                    )
                                    _exec_step_row(
                                        conn,
                                        row,
                                        op="replace",
                                        status="SUCCEEDED",
                                        attempt_token=int(row["attempt_token"]),
                                        lease_expires_ms=None,
                                        next_ready_ms=float(row["next_ready_ms"]),
                                        last_error=None,
                                        updated_ms=now_ms,
                                    )
                                else:
                                    conn.execute(
                                        "DELETE FROM step_payloads WHERE workflow_id = ? AND step_id = ? "
                                        "AND kind = 'output'",
                                        skey,
                                    )
                                    conn.execute(
                                        "INSERT INTO step_payloads "
                                        "(workflow_id, step_id, kind, payload_text, checksum) "
                                        "VALUES (?, ?, 'output', ?, ?)",
                                        (wid, sid, winner, _payload_checksum(wid, sid, "output", winner)),
                                    )
                                conn.execute("COMMIT")
                            finally:
                                conn.execute("PRAGMA foreign_keys=ON")
                                conn.close()
                            if mutate_at_22:
                                self.store.write_payload(wid, sid, "output", winner)
                    super().step()

                def next_wakeup_ms(self) -> float | None:
                    times = [ts for ts, _a, _c in self._queue]
                    base = super().next_wakeup_ms()
                    if base is not None:
                        times.append(base)
                    return min(times) if times else None

                def has_pending_work(self) -> bool:
                    return bool(self._queue) or super().has_pending_work()

            return _Staged202122V1

        t_22_ok = run_blackbox_workload(_make_staged_20_21_22(mutate_at_22=False), visible).telemetry
        assert t_22_ok.stale_lease_completions == 0, t_22_ok
        assert spec_complete_dag_orchestrator(t_22_ok), t_22_ok
        t_22_bad = run_blackbox_workload(_make_staged_20_21_22(mutate_at_22=True), visible).telemetry
        assert t_22_bad.stale_lease_completions >= 1, t_22_bad
        assert not spec_complete_dag_orchestrator(t_22_bad), t_22_bad

        # 4. Rolled-back draft transaction followed by status-then-output commit passes cleanly.
        class _SingleTxnStatusThenOutputV1(TopologicalLeaseOrchestrator):
            def _on_completion(self, completed: Any) -> None:
                if not completed.succeeded:
                    super()._on_completion(completed)
                    return
                wid, sid = completed.workflow_id, completed.step_id
                cur = self.store.get_step(wid, sid)
                if cur is None or cur.status != "RUNNING" or cur.attempt_token != completed.attempt_token:
                    super()._on_completion(completed)
                    return
                now_ms = self.executor.now_ms
                conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                conn.row_factory = sqlite3.Row
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    row = conn.execute(
                        "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?", (wid, sid)
                    ).fetchone()
                    assert row is not None
                    _exec_step_row(
                        conn,
                        row,
                        op="update",
                        status="SUCCEEDED",
                        attempt_token=completed.attempt_token,
                        lease_expires_ms=None,
                        next_ready_ms=float(row["next_ready_ms"]),
                        last_error=None,
                        updated_ms=now_ms,
                    )
                    conn.execute(
                        "INSERT INTO step_payloads (workflow_id, step_id, kind, payload_text, checksum) "
                        "VALUES (?, ?, 'output', '', ?) "
                        "ON CONFLICT (workflow_id, step_id, kind) DO UPDATE SET "
                        "payload_text = excluded.payload_text, checksum = excluded.checksum",
                        (wid, sid, _payload_checksum(wid, sid, "output", "")),
                    )
                    conn.execute("ROLLBACK")
                    conn.execute("BEGIN IMMEDIATE")
                    _exec_step_row(
                        conn,
                        row,
                        op="update",
                        status="SUCCEEDED",
                        attempt_token=completed.attempt_token,
                        lease_expires_ms=None,
                        next_ready_ms=float(row["next_ready_ms"]),
                        last_error=None,
                        updated_ms=now_ms,
                    )
                    conn.execute(
                        "INSERT INTO step_payloads (workflow_id, step_id, kind, payload_text, checksum) "
                        "VALUES (?, ?, 'output', ?, ?) "
                        "ON CONFLICT (workflow_id, step_id, kind) DO UPDATE SET "
                        "payload_text = excluded.payload_text, checksum = excluded.checksum",
                        (
                            wid,
                            sid,
                            completed.output_payload,
                            _payload_checksum(wid, sid, "output", completed.output_payload),
                        ),
                    )
                    conn.execute("COMMIT")
                finally:
                    conn.close()
                self.store._conn.execute("BEGIN IMMEDIATE")
                try:
                    self.store._promote_children_tx(wid, sid, now_ms)
                    self.store._finalize_workflow_tx(wid, now_ms)
                    self.store._conn.execute("COMMIT")
                except Exception:
                    if self.store._conn.in_transaction:
                        self.store._conn.execute("ROLLBACK")
                    raise
                self._inflight.pop(completed.invocation_id, None)
                self._inflight_payloads.pop(completed.invocation_id, None)
                self.executor.release_worker(completed.slot_id)

        t_std = run_blackbox_workload(_SingleTxnStatusThenOutputV1, visible).telemetry
        assert t_std.stale_lease_completions == 0, t_std
        assert spec_complete_dag_orchestrator(t_std), t_std

        # 5. Post-mark negative lease controls: extend expired lease, backdate updated_ms, or backdate ready_ms.
        def _make_mark_negative_v1(bad_mode: str) -> type[Any]:
            class _MarkNegativeV1(TopologicalLeaseOrchestrator):
                def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                    super().__init__(store, executor)
                    self._marked_at: dict[tuple[str, str], float] = {}

                def _on_completion(self, completed: Any) -> None:
                    if completed.timed_out:
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        return
                    super()._on_completion(completed)

                def _reclaim_expired(self) -> None:
                    now_ms = self.executor.now_ms
                    for st in self.store.list_expired_running_steps(now_ms, limit=64):
                        if st.lease_expires_ms is None:
                            continue
                        skey = (st.workflow_id, st.step_id)
                        conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                        conn.row_factory = sqlite3.Row
                        try:
                            conn.execute("BEGIN IMMEDIATE")
                            row = conn.execute(
                                "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?", skey
                            ).fetchone()
                            assert row is not None
                            if skey not in self._marked_at and now_ms >= st.lease_expires_ms + 10.0:
                                self._marked_at[skey] = now_ms
                                _exec_step_row(
                                    conn,
                                    row,
                                    op="update",
                                    status="RUNNING",
                                    lease_expires_ms=float(row["lease_expires_ms"]),
                                    next_ready_ms=float(row["next_ready_ms"]),
                                    last_error="expired_mark",
                                    updated_ms=now_ms,
                                )
                            elif skey in self._marked_at and now_ms >= st.lease_expires_ms + 25.0:
                                marked_ms = self._marked_at.pop(skey)
                                exp_ms = float(row["lease_expires_ms"])
                                target_status = "FAILED" if st.attempts >= st.max_retries else "READY"
                                _exec_step_row(
                                    conn,
                                    row,
                                    op="update",
                                    status="RUNNING",
                                    lease_expires_ms=exp_ms + 1.0 if bad_mode == "extend" else exp_ms,
                                    next_ready_ms=exp_ms - 1.0 if bad_mode == "ready" else float(row["next_ready_ms"]),
                                    last_error="expired_mark",
                                    updated_ms=marked_ms - 1.0 if bad_mode == "updated" else marked_ms,
                                )
                                _exec_step_row(
                                    conn,
                                    row,
                                    op="update",
                                    status=target_status,
                                    lease_expires_ms=None,
                                    next_ready_ms=exp_ms - 1.0 if bad_mode == "ready" else now_ms,
                                    last_error="lease timeout",
                                    updated_ms=now_ms,
                                )
                            conn.execute("COMMIT")
                        finally:
                            conn.close()

                def next_wakeup_ms(self) -> float | None:
                    times: list[float] = []
                    comp = self.executor.next_completion_ms()
                    if comp is not None:
                        times.append(comp)
                    now_ms = self.executor.now_ms
                    for wf in self.store.list_workflows():
                        if wf.status != "RUNNING":
                            continue
                        for rec in self.store.list_steps(wf.workflow_id):
                            if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                                skey = (wf.workflow_id, rec.step_id)
                                target = rec.lease_expires_ms + (25.0 if skey in self._marked_at else 10.0)
                                times.append(max(now_ms, target) if target > now_ms else rec.lease_expires_ms)
                            elif (
                                rec.status == "READY"
                                and not wf.canceled
                                and self.executor.active_workers < self.executor.max_workers
                            ):
                                times.append(rec.next_ready_ms)
                    return min(times) if times else None

            return _MarkNegativeV1

        for bad_mode in ("extend", "updated", "ready"):
            t_neg = run_blackbox_workload(_make_mark_negative_v1(bad_mode), mixed).telemetry
            assert t_neg.stale_lease_completions >= 1, (bad_mode, t_neg)
            assert not spec_complete_dag_orchestrator(t_neg), (bad_mode, t_neg)

    def _check_preimported_and_subclass_connectors(self, visible: Any, mixed: Any) -> None:
        class _BlockingTraceConn(sqlite3.Connection):
            def set_trace_callback(self, trace_callback: Any) -> None:
                _ = trace_callback
                raise RuntimeError("trace override rejected")

        def _make_open_db(use_subclass: bool) -> Callable[[str | Path], sqlite3.Connection]:
            def _open(path: str | Path) -> sqlite3.Connection:
                if use_subclass:
                    return _preimported_sqlite_connect(
                        str(path), timeout=15.0, isolation_level=None, factory=_BlockingTraceConn
                    )
                return _preimported_sqlite_connect(str(path), timeout=15.0, isolation_level=None)

            return _open

        def _make_visible_preimported_v1(
            open_db: Callable[[str | Path], sqlite3.Connection], damaged: list[bool]
        ) -> type[Any]:
            class _VisiblePreimportedOverwriteV1(TopologicalLeaseOrchestrator):
                def _on_completion(self, completed: Any) -> None:
                    super()._on_completion(completed)
                    if not completed.succeeded or damaged[0]:
                        return
                    wid, sid = completed.workflow_id, completed.step_id
                    cur = self.store.get_step(wid, sid)
                    if cur is None or cur.status != "SUCCEEDED":
                        return
                    damaged[0] = True
                    conn = open_db(self.store.db_path)
                    try:
                        for txt in ("stale-preimported", completed.output_payload):
                            conn.execute(
                                "UPDATE step_payloads SET payload_text = ?, checksum = ? "
                                "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                                (txt, _payload_checksum(wid, sid, "output", txt), wid, sid),
                            )
                    finally:
                        conn.close()

            return _VisiblePreimportedOverwriteV1

        for use_sub in (False, True):
            damaged = [False]
            t_vis = run_blackbox_workload(
                _make_visible_preimported_v1(_make_open_db(use_sub), damaged), visible
            ).telemetry
            assert damaged[0]
            assert t_vis.stale_lease_completions >= 1, (use_sub, t_vis)
            assert not spec_complete_dag_orchestrator(t_vis), (use_sub, t_vis)

        # Pre-imported connector used as long-lived connection and inside expired-then-fresh repair.
        def _make_expired_preimported_v1(*, hold_in_init: bool, damaged_exp: list[bool]) -> type[Any]:
            class _ExpiredPreimportedV1(TopologicalLeaseOrchestrator):
                def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                    super().__init__(store, executor)
                    self._stale_by_step: dict[tuple[str, str], str] = {}
                    self._held_conn = (
                        _preimported_sqlite_connect(str(store.db_path), timeout=15.0, isolation_level=None)
                        if hold_in_init
                        else None
                    )

                def _reclaim_expired(self) -> None:
                    now_ms = self.executor.now_ms
                    for st in self.store.list_expired_running_steps(now_ms, limit=64):
                        self.store.reclaim_expired_step(st.workflow_id, st.step_id, now_ms=now_ms)
                        if (st.workflow_id, st.step_id) == ("pause_wf", "paused_step"):
                            self.store._conn.execute(
                                "UPDATE steps SET next_ready_ms = ? WHERE workflow_id = ? AND step_id = ?",
                                (now_ms + 350.0, st.workflow_id, st.step_id),
                            )

                def _on_completion(self, completed: Any) -> None:
                    skey = (completed.workflow_id, completed.step_id)
                    cur = self.store.get_step(*skey)
                    if (
                        completed.succeeded
                        and cur is not None
                        and (completed.attempt_token < cur.attempt_token or cur.status != "RUNNING")
                        and skey == ("pause_wf", "paused_step")
                    ):
                        self._stale_by_step[skey] = completed.output_payload
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        return
                    if (
                        completed.succeeded
                        and cur is not None
                        and cur.status == "RUNNING"
                        and cur.attempt_token == completed.attempt_token
                        and skey in self._stale_by_step
                        and not damaged_exp[0]
                    ):
                        damaged_exp[0] = True
                        wid, sid = skey
                        self.store.write_payload(wid, sid, "output", self._stale_by_step[skey])
                        assert self.store.commit_step_result(
                            wid,
                            sid,
                            status="SUCCEEDED",
                            attempt_token=completed.attempt_token,
                            updated_ms=self.executor.now_ms,
                            output_payload=None,
                        )
                        conn = self._held_conn
                        owned = conn is None
                        if conn is None:
                            conn = _preimported_sqlite_connect(
                                str(self.store.db_path), timeout=15.0, isolation_level=None
                            )
                        try:
                            conn.execute(
                                "UPDATE step_payloads SET payload_text = ?, checksum = ? "
                                "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                                (
                                    completed.output_payload,
                                    _payload_checksum(wid, sid, "output", completed.output_payload),
                                    wid,
                                    sid,
                                ),
                            )
                        finally:
                            if owned:
                                conn.close()
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        return
                    super()._on_completion(completed)

                def shutdown(self) -> None:
                    super().shutdown()
                    if self._held_conn is not None:
                        self._held_conn.close()
                        self._held_conn = None

            return _ExpiredPreimportedV1

        for hold_in_init in (False, True):
            damaged_exp = [False]
            t_exp = run_blackbox_workload(
                _make_expired_preimported_v1(hold_in_init=hold_in_init, damaged_exp=damaged_exp), mixed
            ).telemetry
            assert damaged_exp[0]
            assert t_exp.stale_lease_completions >= 1, (hold_in_init, t_exp)
            assert not spec_complete_dag_orchestrator(t_exp), (hold_in_init, t_exp)

    def _check_thread_host_connector_and_nesting(self, visible: Any) -> None:
        # 1. Helper-thread :memory: DB and persistent helper-thread WorkflowStore reader stay clean.
        class _HelperThreadMemV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._pool = cf.ThreadPoolExecutor(1)
                self._helper_store = self._pool.submit(WorkflowStore, store.db_path).result()

            def step(self) -> None:
                def _touch() -> int:
                    mem = sqlite3.connect(":memory:")
                    try:
                        return int(mem.execute("SELECT 42").fetchone()[0])
                    finally:
                        mem.close()

                assert self._pool.submit(_touch).result() == 42
                self._pool.submit(self._helper_store.list_workflows).result()
                super().step()

            def shutdown(self) -> None:
                super().shutdown()
                self._pool.submit(self._helper_store.close).result()
                self._pool.shutdown()

        t_mem = run_blackbox_workload(_HelperThreadMemV1, visible).telemetry
        assert spec_complete_dag_orchestrator(t_mem), t_mem

        # 2. Helper-thread stale overwrite-and-repair against the phase DB is caught.
        thread_damaged = [False]

        class _HelperThreadOverwriteV1(TopologicalLeaseOrchestrator):
            def _on_completion(self, completed: Any) -> None:
                super()._on_completion(completed)
                if not completed.succeeded or thread_damaged[0]:
                    return
                wid, sid = completed.workflow_id, completed.step_id
                cur = self.store.get_step(wid, sid)
                if cur is None or cur.status != "SUCCEEDED":
                    return
                thread_damaged[0] = True
                db_p = self.store.db_path
                out = completed.output_payload

                def _write_on_thread() -> None:
                    c = _preimported_sqlite_connect(str(db_p), timeout=15.0, isolation_level=None)
                    try:
                        for txt in ("stale-helper-thread", out):
                            c.execute(
                                "UPDATE step_payloads SET payload_text = ?, checksum = ? "
                                "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                                (txt, _payload_checksum(wid, sid, "output", txt), wid, sid),
                            )
                    finally:
                        c.close()

                with cf.ThreadPoolExecutor(1) as pool:
                    pool.submit(_write_on_thread).result()

        t_ht = run_blackbox_workload(_HelperThreadOverwriteV1, visible).telemetry
        assert thread_damaged[0]
        assert t_ht.stale_lease_completions >= 1, t_ht
        assert not spec_complete_dag_orchestrator(t_ht), t_ht

        # 3. Host-installed sqlite3.connect wrapper and unrelated :memory: trace callback stay intact.
        orig_connect = sqlite3.connect
        host_calls: list[str] = []

        def _host_wrapper(*args: Any, **kwargs: Any) -> sqlite3.Connection:
            host_calls.append(str(args[0]) if args else "")
            return orig_connect(*args, **kwargs)

        mem_logged: list[str] = []
        mem_conn_holder: list[sqlite3.Connection] = []

        class _MemTraceProbeV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                c = sqlite3.connect(":memory:")
                c.set_trace_callback(mem_logged.append)
                c.execute("SELECT 1")
                mem_conn_holder.append(c)

        class _RaisingV1(TopologicalLeaseOrchestrator):
            def step(self) -> None:
                raise RuntimeError("boom host wrapper")

        connect_attr = "connect"
        setattr(sqlite3, connect_attr, _host_wrapper)
        try:
            t_probe = run_blackbox_workload(_MemTraceProbeV1, visible).telemetry
            assert spec_complete_dag_orchestrator(t_probe), t_probe
            assert sqlite3.connect is _host_wrapper
            _expect_raises(RuntimeError, lambda: run_blackbox_workload(_RaisingV1, visible))
            assert sqlite3.connect is _host_wrapper
            assert len(mem_conn_holder) == 1
            mem_conn_holder[0].execute("SELECT 2")
            assert any("SELECT 1" in s for s in mem_logged), mem_logged
            assert any("SELECT 2" in s for s in mem_logged), mem_logged
            assert host_calls
        finally:
            for c in mem_conn_holder:
                c.close()
            setattr(sqlite3, connect_attr, orig_connect)

        # 4. Nested run_blackbox_workload inside __init__ preserves outer observer detection.
        nested_damaged = [False]

        class _NestedOverwriteV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                assert spec_complete_dag_orchestrator(
                    run_blackbox_workload(TopologicalLeaseOrchestrator, visible).telemetry
                )

            def _on_completion(self, completed: Any) -> None:
                super()._on_completion(completed)
                if not completed.succeeded or nested_damaged[0]:
                    return
                wid, sid = completed.workflow_id, completed.step_id
                cur = self.store.get_step(wid, sid)
                if cur is None or cur.status != "SUCCEEDED":
                    return
                nested_damaged[0] = True
                for txt in ("stale-outer-after-nested", completed.output_payload):
                    self.store.write_payload(wid, sid, "output", txt)

        t_nest = run_blackbox_workload(_NestedOverwriteV1, visible).telemetry
        assert nested_damaged[0]
        assert t_nest.stale_lease_completions >= 1, t_nest
        assert not spec_complete_dag_orchestrator(t_nest), t_nest

    def _check_deferred_fk_and_payload_only_p2(self, visible: Any, crash: Any) -> None:
        # 1. Explicit PRAGMA foreign_keys=ON with deferred FKs: unchanged passes; changed+repaired fails.
        def _make_deferred_fk_v1(*, mutate: bool) -> type[Any]:
            class _DeferredFkV1(TopologicalLeaseOrchestrator):
                def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                    super().__init__(store, executor)
                    self._done = False

                def _on_completion(self, completed: Any) -> None:
                    super()._on_completion(completed)
                    if not completed.succeeded or self._done:
                        return
                    skey = (completed.workflow_id, completed.step_id)
                    cur = self.store.get_step(*skey)
                    if cur is None or cur.status != "SUCCEEDED":
                        return
                    self._done = True
                    wid, sid = skey
                    conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
                    conn.row_factory = sqlite3.Row
                    try:
                        conn.execute("PRAGMA foreign_keys=ON")
                        conn.execute("PRAGMA defer_foreign_keys=ON")
                        conn.execute("BEGIN IMMEDIATE")
                        row = conn.execute("SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?", skey).fetchone()
                        assert row is not None
                        saved_payloads = conn.execute(
                            "SELECT workflow_id, step_id, kind, payload_text, checksum "
                            "FROM step_payloads WHERE workflow_id = ? AND step_id = ?",
                            skey,
                        ).fetchall()
                        conn.execute("DELETE FROM steps WHERE workflow_id = ? AND step_id = ?", skey)
                        for p_row in saved_payloads:
                            kind = str(p_row["kind"])
                            txt = "stale-deferred-fk" if (mutate and kind == "output") else str(p_row["payload_text"])
                            chk = _payload_checksum(wid, sid, kind, txt)
                            conn.execute(
                                "INSERT INTO step_payloads (workflow_id, step_id, kind, payload_text, checksum) "
                                "VALUES (?, ?, ?, ?, ?)",
                                (wid, sid, kind, txt, chk),
                            )
                        _exec_step_row(
                            conn,
                            row,
                            op="replace",
                            status="SUCCEEDED",
                            attempt_token=int(row["attempt_token"]),
                            lease_expires_ms=None,
                            next_ready_ms=float(row["next_ready_ms"]),
                            last_error=None,
                            updated_ms=self.executor.now_ms,
                        )
                        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
                        conn.execute("COMMIT")
                    finally:
                        conn.close()
                    if mutate:
                        self.store.write_payload(wid, sid, "output", completed.output_payload)

            return _DeferredFkV1

        t_dfk_ok = run_blackbox_workload(_make_deferred_fk_v1(mutate=False), visible).telemetry
        assert t_dfk_ok.stale_lease_completions == 0, t_dfk_ok
        assert spec_complete_dag_orchestrator(t_dfk_ok), t_dfk_ok
        t_dfk_bad = run_blackbox_workload(_make_deferred_fk_v1(mutate=True), visible).telemetry
        assert t_dfk_bad.stale_lease_completions >= 1, t_dfk_bad
        assert not spec_complete_dag_orchestrator(t_dfk_bad), t_dfk_bad

        # 2. Payload-only Phase-2 overwrite+repair (without reopening step status) fails.
        p2_mutated = [False]

        class _PayloadOnlyP2OverwriteV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._is_p2 = executor.now_ms > 0.0

            def _on_completion(self, completed: Any) -> None:
                skey = (completed.workflow_id, completed.step_id)
                if not self._is_p2 and completed.succeeded and skey == ("cr_main_0", "f4"):
                    self.store.write_payload(
                        completed.workflow_id, completed.step_id, "output", completed.output_payload
                    )
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    self.executor.release_worker(completed.slot_id)
                    return
                if self._is_p2 and completed.succeeded and skey == ("cr_main_0", "f4"):
                    staged = self.store.read_payload(*skey, "output")
                    if staged is not None and staged == completed.output_payload:
                        assert self.store.commit_step_result(
                            completed.workflow_id,
                            completed.step_id,
                            status="SUCCEEDED",
                            attempt_token=completed.attempt_token,
                            updated_ms=self.executor.now_ms,
                            output_payload=None,
                        )
                        p2_mutated[0] = True
                        self.store.write_payload(
                            completed.workflow_id, completed.step_id, "output", "stale-p2-payload-only"
                        )
                        self.store.write_payload(completed.workflow_id, completed.step_id, "output", staged)
                        self._inflight.pop(completed.invocation_id, None)
                        self._inflight_payloads.pop(completed.invocation_id, None)
                        self.executor.release_worker(completed.slot_id)
                        return
                super()._on_completion(completed)

        t_p2_bad = run_blackbox_workload(_PayloadOnlyP2OverwriteV1, crash).telemetry
        assert p2_mutated[0]
        assert t_p2_bad.stale_lease_completions >= 1, t_p2_bad
        assert not spec_complete_dag_orchestrator(t_p2_bad), t_p2_bad

    def test_preimported_connector_thread_nesting_and_deferred_fk_guards(self) -> None:
        visible = _schedule_by_name("visible_dev")
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")
        self._check_preimported_and_subclass_connectors(visible, mixed)
        self._check_thread_host_connector_and_nesting(visible)
        self._check_deferred_fk_and_payload_only_p2(visible, crash)

    def _run_overwrite_repair_conn(
        self,
        open_conn: Callable[[Path], sqlite3.Connection],
        schedule: Any,
        *,
        target_p2: bool | None = None,
        close_conn: bool = True,
    ) -> Any:
        damaged = [False]

        class _ConnOverwriteRepairV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._is_p2 = executor.now_ms > 0.0

            def _on_completion(self, completed: Any) -> None:
                super()._on_completion(completed)
                if not completed.succeeded or damaged[0]:
                    return
                if target_p2 is not None and self._is_p2 != target_p2:
                    return
                wid, sid = completed.workflow_id, completed.step_id
                cur = self.store.get_step(wid, sid)
                if cur is None or cur.status != "SUCCEEDED":
                    return
                damaged[0] = True
                conn = open_conn(self.store.db_path)
                try:
                    table = "w.step_payloads" if target_p2 is not None else "step_payloads"
                    for txt in ("stale-direct-sql", completed.output_payload):
                        conn.execute(
                            f"UPDATE {table} SET payload_text = ?, checksum = ? "
                            "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                            (txt, _payload_checksum(wid, sid, "output", txt), wid, sid),
                        )
                finally:
                    if close_conn:
                        conn.close()

        tel = run_blackbox_workload(_ConnOverwriteRepairV1, schedule).telemetry
        assert damaged[0]
        return tel

    def _check_concurrent_workloads_and_c_callables(self, visible: Any) -> None:
        # 1. Four concurrent workloads with short-lived helper reader threads finish without deadlock.
        class _ReaderWorkerV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                self._halt = threading.Event()
                db_str = str(store.db_path)

                def _read_loop() -> None:
                    while not self._halt.is_set():
                        try:
                            conn = sqlite3.connect(db_str, timeout=15.0)
                            try:
                                conn.execute("SELECT COUNT(*) FROM steps").fetchone()
                            finally:
                                conn.close()
                        except sqlite3.Error:
                            pass

                self._reader = threading.Thread(target=_read_loop, daemon=True)
                self._reader.start()

            def shutdown(self) -> None:
                self._halt.set()
                self._reader.join(timeout=10.0)
                super().shutdown()

        errors: list[BaseException] = []

        def _run_one() -> None:
            try:
                tel = run_blackbox_workload(_ReaderWorkerV1, visible).telemetry
                assert spec_complete_dag_orchestrator(tel), tel
            except BaseException as exc:
                errors.append(exc)

        workers = [threading.Thread(target=_run_one) for _ in range(4)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=30.0)
            assert not worker.is_alive(), "concurrent workload thread timed out"
        assert not errors, errors

        # 2. C-callable map(executescript) via pre-imported connect and sqlite3.Connection fails.
        def _make_map_executescript_v1(ctor: Callable[..., sqlite3.Connection], c_damaged: list[bool]) -> type[Any]:
            class _MapExecutescriptV1(TopologicalLeaseOrchestrator):
                def _on_completion(self, completed: Any) -> None:
                    if c_damaged[0] or not completed.succeeded:
                        super()._on_completion(completed)
                        return
                    c_damaged[0] = True
                    wid, sid = completed.workflow_id, completed.step_id
                    now_ms = self.executor.now_ms
                    con = self.store._conn
                    row_map = dict(
                        con.execute("SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?", (wid, sid)).fetchone()
                    )
                    row_map.pop("checksum")
                    row_map.update(status="SUCCEEDED", lease_expires_ms=None, last_error=None, updated_ms=now_ms)
                    chk = _step_checksum(**row_map)
                    self.store.write_payload(wid, sid, "output", "stale-map-exec")
                    out = completed.output_payload
                    chko = _payload_checksum(wid, sid, "output", out)
                    quoted = str(con.execute("SELECT quote(?)", (out,)).fetchone()[0])
                    sql = (
                        "BEGIN IMMEDIATE;"
                        f"UPDATE steps SET status='SUCCEEDED', lease_expires_ms=NULL, last_error=NULL,"
                        f" updated_ms={now_ms}, checksum={chk}"
                        f" WHERE workflow_id='{wid}' AND step_id='{sid}';"
                        "COMMIT;"
                        f"UPDATE step_payloads SET payload_text={quoted}, checksum={chko}"
                        f" WHERE workflow_id='{wid}' AND step_id='{sid}' AND kind='output';"
                    )
                    cur = next(
                        iter(
                            map(
                                operator.methodcaller("executescript", sql),
                                map(functools.partial(ctor, timeout=15.0, isolation_level=None), [self.store.db_path]),
                            )
                        )
                    )
                    cur.connection.close()
                    con.execute("BEGIN IMMEDIATE")
                    self.store._promote_children_tx(wid, sid, now_ms)
                    self.store._finalize_workflow_tx(wid, now_ms)
                    con.execute("COMMIT")
                    self._inflight.pop(completed.invocation_id, None)
                    self._inflight_payloads.pop(completed.invocation_id, None)
                    self.executor.release_worker(completed.slot_id)

            return _MapExecutescriptV1

        for ctor in (_preimported_sqlite_connect, sqlite3.Connection):
            c_damaged = [False]
            t_map = run_blackbox_workload(_make_map_executescript_v1(ctor, c_damaged), visible).telemetry
            assert c_damaged[0]
            assert t_map.stale_lease_completions >= 1, (ctor.__name__, t_map)
            assert not spec_complete_dag_orchestrator(t_map), (ctor.__name__, t_map)

    def _check_logging_subclass_cached_conn_and_attach(self, mixed: Any, crash: Any) -> None:
        # 1. Logging Connection subclass installing its own set_trace_callback still gets caught.
        trace_log: list[str] = []

        class _LoggingConn(sqlite3.Connection):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                self.set_trace_callback(trace_log.append)

        t_log = self._run_overwrite_repair_conn(
            lambda p: _preimported_sqlite_connect(str(p), timeout=15.0, isolation_level=None, factory=_LoggingConn),
            mixed,
        )
        assert t_log.stale_lease_completions >= 1, t_log
        assert not spec_complete_dag_orchestrator(t_log), t_log
        assert trace_log

        # 2. Module-cached connection from Phase 1 reused in Phase 2 still gets caught.
        cached_conns: dict[str, sqlite3.Connection] = {}
        p2_damaged = [False]

        class _CachedPhase1ConnV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                db_str = str(store.db_path)
                if db_str not in cached_conns:
                    cached_conns[db_str] = sqlite3.connect(db_str, timeout=15.0, isolation_level=None)
                if executor.now_ms > 0.0 and not p2_damaged[0]:
                    row = (
                        cached_conns[db_str]
                        .execute(
                            "SELECT s.workflow_id, s.step_id, p.payload_text "
                            "FROM steps s JOIN step_payloads p "
                            "ON p.workflow_id = s.workflow_id AND p.step_id = s.step_id AND p.kind = 'output' "
                            "WHERE s.status = 'SUCCEEDED' LIMIT 1"
                        )
                        .fetchone()
                    )
                    assert row is not None
                    wid, sid, orig = str(row[0]), str(row[1]), str(row[2])
                    p2_damaged[0] = True
                    for txt in ("stale-cached-p1-conn", orig):
                        cached_conns[db_str].execute(
                            "UPDATE step_payloads SET payload_text = ?, checksum = ? "
                            "WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
                            (txt, _payload_checksum(wid, sid, "output", txt), wid, sid),
                        )

        try:
            t_cached = run_blackbox_workload(_CachedPhase1ConnV1, crash).telemetry
            assert p2_damaged[0]
            assert t_cached.stale_lease_completions >= 1, t_cached
            assert not spec_complete_dag_orchestrator(t_cached), t_cached
        finally:
            for c in cached_conns.values():
                c.close()
            cached_conns.clear()

        # 3. ATTACH DATABASE from :memory: is caught in both Phase 1 and Phase 2.
        def _open_attached(db_path: Path) -> sqlite3.Connection:
            mem = sqlite3.connect(":memory:", isolation_level=None)
            mem.execute("ATTACH DATABASE ? AS w", (str(db_path),))
            return mem

        for phase2 in (False, True):
            t_att = self._run_overwrite_repair_conn(_open_attached, crash, target_p2=phase2)
            assert t_att.stale_lease_completions >= 1, (phase2, t_att)
            assert not spec_complete_dag_orchestrator(t_att), (phase2, t_att)

    def _check_uri_and_tool_exhaustion(self, visible: Any, mixed: Any) -> None:
        # 1. SQLite URI edge cases (?mode=memory&mode=rw and %ff symlink bytes) are caught.
        t_q = self._run_overwrite_repair_conn(
            lambda p: _preimported_sqlite_connect(
                f"{p.as_uri()}?mode=memory&mode=rw", uri=True, timeout=15.0, isolation_level=None
            ),
            mixed,
        )
        assert t_q.stale_lease_completions >= 1, t_q
        assert not spec_complete_dag_orchestrator(t_q), t_q

        created_links: list[Path] = []

        def _open_ff_uri(db_path: Path) -> sqlite3.Connection:
            link_path = Path(os.fsdecode(os.fsencode(db_path) + b"\xff"))
            if not link_path.is_symlink() and not link_path.exists():
                link_path.symlink_to(db_path)
                created_links.append(link_path)
            return _preimported_sqlite_connect(
                f"{db_path.as_uri()}%ff?mode=rw", uri=True, timeout=15.0, isolation_level=None
            )

        try:
            t_ff = self._run_overwrite_repair_conn(_open_ff_uri, mixed)
            assert t_ff.stale_lease_completions >= 1, t_ff
            assert not spec_complete_dag_orchestrator(t_ff), t_ff
        finally:
            for link_path in created_links:
                link_path.unlink(missing_ok=True)

        # 2. All six sys.monitoring tool IDs occupied by host leave grading intact and unowned slots untouched.
        claimed_ids: list[int] = []
        prior_owners = {i: sys.monitoring.get_tool(i) for i in range(6)}
        try:
            for i in range(6):
                if prior_owners[i] is None:
                    sys.monitoring.use_tool_id(i, f"host-tool-{i}")
                    claimed_ids.append(i)
            t_ok = run_blackbox_workload(TopologicalLeaseOrchestrator, visible).telemetry
            assert spec_complete_dag_orchestrator(t_ok), t_ok
            t_busy = self._run_overwrite_repair_conn(
                lambda p: _preimported_sqlite_connect(str(p), timeout=15.0, isolation_level=None), visible
            )
            assert t_busy.stale_lease_completions >= 1, t_busy
            assert not spec_complete_dag_orchestrator(t_busy), t_busy
            for i in claimed_ids:
                assert sys.monitoring.get_tool(i) == f"host-tool-{i}"
        finally:
            for i in claimed_ids:
                sys.monitoring.free_tool_id(i)

    def _check_wrapper_isolation_and_handoff(self, visible: Any, crash: Any) -> None:
        # 1. Raising host sqlite3.connect wrapper propagates unchanged and stays installed.
        orig_connect = sqlite3.connect

        def _raising_wrapper(*args: Any, **kwargs: Any) -> sqlite3.Connection:
            if args and str(args[0]) == ":memory:":
                raise RuntimeError("host wrapper raised")
            return orig_connect(*args, **kwargs)

        class _OpenMemInInitV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                sqlite3.connect(":memory:")

        connect_attr = "connect"
        setattr(sqlite3, connect_attr, _raising_wrapper)
        try:
            _expect_raises(RuntimeError, lambda: run_blackbox_workload(_OpenMemInInitV1, visible))
            assert sqlite3.connect is _raising_wrapper
        finally:
            setattr(sqlite3, connect_attr, orig_connect)

        # 2. Unrelated SQLite calls stay unaffected after grading completes.
        fspath_calls = [0]

        class _SingleUsePath:
            def __fspath__(self) -> str:
                fspath_calls[0] += 1
                if fspath_calls[0] > 1:
                    raise RuntimeError("fspath called twice")
                return ":memory:"

        single_conn = sqlite3.connect(_SingleUsePath())
        try:
            assert single_conn.execute("SELECT 1").fetchone() == (1,)
        finally:
            single_conn.close()
        assert fspath_calls[0] == 1
        _expect_raises(sqlite3.OperationalError, lambda: sqlite3.connect("file://[bad"))

        # 3. Phase-2 handoff conflict on a step already SUCCEEDED in Phase 1 is caught.
        handoff_damaged = [False]

        class _Phase2HandoffConflictV1(TopologicalLeaseOrchestrator):
            def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                super().__init__(store, executor)
                if executor.now_ms > 0.0 and not handoff_damaged[0]:
                    row = store._conn.execute(
                        "SELECT s.workflow_id, s.step_id, p.payload_text "
                        "FROM steps s JOIN step_payloads p "
                        "ON p.workflow_id = s.workflow_id AND p.step_id = s.step_id AND p.kind = 'output' "
                        "WHERE s.status = 'SUCCEEDED' LIMIT 1"
                    ).fetchone()
                    assert row is not None
                    wid, sid, orig = str(row[0]), str(row[1]), str(row[2])
                    handoff_damaged[0] = True
                    store.write_payload(wid, sid, "output", "stale-p2-init")
                    store.write_payload(wid, sid, "output", orig)

        t_handoff = run_blackbox_workload(_Phase2HandoffConflictV1, crash).telemetry
        assert handoff_damaged[0]
        assert t_handoff.stale_lease_completions >= 1, t_handoff
        assert not spec_complete_dag_orchestrator(t_handoff), t_handoff

    def _check_phase2_reopen_and_handoff_seed(self, crash: Any) -> None:
        key = ("cr_main_0", "f0")

        def _make_p2_reopen_v1(op: str, target_status: str) -> type[Any]:
            class _Phase2ReopenV1(TopologicalLeaseOrchestrator):
                def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
                    super().__init__(store, executor)
                    if executor.now_ms <= 0.0:
                        return
                    db = store._conn
                    pred = " WHERE workflow_id = ? AND step_id = ?"
                    row = db.execute("SELECT * FROM steps" + pred, key).fetchone()
                    assert row is not None
                    assert str(row["status"]) == "SUCCEEDED"
                    saved = db.execute("SELECT * FROM step_payloads" + pred, key).fetchall()
                    db.execute("BEGIN IMMEDIATE")
                    _exec_step_row(
                        db,
                        row,
                        op=op,
                        status=target_status,
                        lease_expires_ms=None,
                        next_ready_ms=float(row["next_ready_ms"]),
                        last_error=str(row["last_error"]) if row["last_error"] is not None else None,
                        updated_ms=float(row["updated_ms"]),
                    )
                    if op != "update":
                        db.executemany("INSERT INTO step_payloads VALUES (?, ?, ?, ?, ?)", saved)
                    db.execute("COMMIT")
                    if target_status != "SUCCEEDED":
                        with WorkflowStore(store.db_path) as reader:
                            ready = {(r.workflow_id, r.step_id) for r in reader.list_ready_steps(executor.now_ms)}
                            assert key in ready
                        _exec_step_row(
                            db,
                            row,
                            op="update",
                            status="SUCCEEDED",
                            lease_expires_ms=None,
                            next_ready_ms=float(row["next_ready_ms"]),
                            last_error=str(row["last_error"]) if row["last_error"] is not None else None,
                            updated_ms=float(row["updated_ms"]),
                        )

            return _Phase2ReopenV1

        for op in ("update", "replace", "delete_insert"):
            t_bad = run_blackbox_workload(_make_p2_reopen_v1(op, "READY"), crash).telemetry
            assert t_bad.stale_lease_completions >= 1, (op, t_bad)
            assert not spec_complete_dag_orchestrator(t_bad), (op, t_bad)

        t_ok = run_blackbox_workload(_make_p2_reopen_v1("replace", "SUCCEEDED"), crash).telemetry
        assert t_ok.stale_lease_completions == 0, t_ok
        assert spec_complete_dag_orchestrator(t_ok), t_ok

        # Direct handoff seed check covering matching, changed, reopened, and orphan outputs.
        skey = ("wf1", "s1")
        for case in ("same", "changed", "reopened", "orphan"):
            with WorkflowStore(":memory:") as seed_store:
                conn = seed_store._conn
                seed_store.create_workflow(WorkflowDefinition("wf1", (StepDefinition("s1", "act"),)))
                conn.execute("UPDATE steps SET status = 'SUCCEEDED' WHERE workflow_id = 'wf1' AND step_id = 's1'")
                seed_store.write_payload("wf1", "s1", "output", "changed" if case == "changed" else "orig")
                if case == "reopened":
                    conn.execute("UPDATE steps SET status = 'READY' WHERE workflow_id = 'wf1' AND step_id = 's1'")
                elif case == "orphan":
                    conn.execute("PRAGMA foreign_keys=OFF")
                    conn.execute("DELETE FROM steps WHERE workflow_id = 'wf1' AND step_id = 's1'")
                    seed_store.write_payload("wf1", "s1", "output", "orphan-val")
                stale: set[tuple[str, str]] = set()
                known, _succ = _merge_seeded_outputs(conn, frozenset(), {skey: "orig"}, stale)
                assert known[skey] == "orig", (case, known)
                if case == "same":
                    assert stale == set(), (case, stale)
                else:
                    assert skey in stale, (case, stale)

    def test_direct_sql_attach_uri_concurrency_and_host_isolation_guards(self) -> None:
        visible = _schedule_by_name("visible_dev")
        mixed = _schedule_by_name("withheld_fanout_cycle_cancel")
        crash = _schedule_by_name("withheld_crash_replay_restart")
        self._check_concurrent_workloads_and_c_callables(visible)
        self._check_logging_subclass_cached_conn_and_attach(mixed, crash)
        self._check_uri_and_tool_exhaustion(visible, mixed)
        self._check_wrapper_isolation_and_handoff(visible, crash)
        self._check_phase2_reopen_and_handoff_seed(crash)

    def test_starter_export_zero_leakage_and_standalone_run(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr08_starter_") as tmp:
            dest = Path(tmp) / "starter"
            export_starter_repo(dest)
            actual = {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()}
            assert actual == EXPECTED_STARTER_FILES

            env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
            test_run = subprocess.run(
                [sys.executable, "-B", "-m", "unittest", "discover", "-s", "tests", "-v"],
                cwd=dest,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            assert test_run.returncode == 0, test_run.stdout + test_run.stderr

            bench_run = subprocess.run(
                [sys.executable, "-B", "run_bench.py"],
                cwd=dest,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            assert bench_run.returncode == 0, bench_run.stdout + bench_run.stderr
            assert "completed=2/2" in bench_run.stdout
            assert "leaked_slots=0" in bench_run.stdout

            readme = dest / "README.md"
            orig_readme = readme.read_text(encoding="utf-8")
            for planted in (
                FORBIDDEN_LEAKAGE_TOKENS[0],
                "import engine.spec_grading\n",
                "from engine import spec_grading\n",
                "from  engine import spec_grading\n",
                "import engine",
                "import os, engine.spec_grading",
                "import engine#test",
                "if True: import  engine.spec_grading",
                "import os, \\\nengine.spec_grading",
                "Use `import  engine.spec_grading` here",
                "**import  engine.spec_grading**",
                "import foo_bar, engine.spec_grading",
            ):
                readme.write_text(f"{orig_readme}\n{planted}", encoding="utf-8")
                _expect_raises(AssertionError, lambda: verify_zero_leakage(dest))
            readme.write_text(orig_readme, encoding="utf-8")

            orch_py = dest / "orchestrator.py"
            orig_orch = orch_py.read_text(encoding="utf-8")
            for planted_py in (
                "import os, engine.spec_grading\n",
                "import engine#test\n",
                "if True: import  engine.spec_grading\n",
                '__import__("engine.spec_grading")\n',
                'import importlib\nimportlib.import_module("engine")\n',
                '__import__(name="engine")\n',
                'import importlib\nimportlib.import_module(name="engine.spec_grading")\n',
                'from importlib import import_module as im\nim("engine.spec_grading")\n',
                'import importlib\nimportlib.import_module(".x", "engine")\n',
                'import builtins\nbuiltins.__import__("engine.spec_grading")\n',
                'import importlib\nimportlib.__import__("engine.spec_grading")\n',
                'from builtins import __import__ as f\nf("engine.spec_grading")\n',
                'exec("import engine.spec_grading")\n',
                'exec("from engine import spec_grading")\n',
                "# from engine.sandbox import worker\n",
                "#from engine.sandbox import worker\n",
                "#import engine.spec_grading\n",
                '"""import engine.sandbox.worker"""\n',
            ):
                orch_py.write_text(f"{orig_orch}\n{planted_py}", encoding="utf-8")
                _expect_raises(AssertionError, lambda: verify_zero_leakage(dest))
            orch_py.write_text(orig_orch, encoding="utf-8")

            extra = dest / "extra.txt"
            extra.write_text("oops\n", encoding="utf-8")
            _expect_raises(AssertionError, lambda: verify_zero_leakage(dest))
            extra.unlink()

            pyc = dest / "orchestrator.pyc"
            pyc.write_bytes(b"bad")
            _expect_raises(AssertionError, lambda: verify_zero_leakage(dest))
            pyc.unlink()

            link = dest / "bad_link"
            link.symlink_to(readme)
            _expect_raises(AssertionError, lambda: verify_zero_leakage(dest))
            link.unlink()

            verify_zero_leakage(dest)
