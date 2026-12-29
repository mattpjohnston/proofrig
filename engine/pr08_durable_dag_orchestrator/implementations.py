"""Reference architectures and calibrated defective mutants for PR-08."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections import OrderedDict, deque
from dataclasses import dataclass

from .activity_client import ActivityExecutor, ActivityRequest, CompletedActivity
from .orchestrator import DagOrchestrator
from .workflow_store import (
    StepDefinition,
    StepRecord,
    WorkflowDefinition,
    WorkflowStore,
    _step_checksum,
    _workflow_checksum,
    verify_event_checksum,
)

_RETRY_BACKOFF_MS = 20.0
_LRU_PAYLOAD_CAP = 32


def _deterministic_idempotency_key(workflow_id: str, step_id: str) -> str:
    encoded = json.dumps([workflow_id, step_id], separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _validate_dag_kahn(definition: WorkflowDefinition) -> None:
    if not definition.workflow_id or not definition.steps:
        raise ValueError("Workflow must define a non-empty workflow_id and at least one step.")
    seen_ids: set[str] = set()
    indegree: dict[str, int] = {}
    dependents: dict[str, list[str]] = {}
    for step in definition.steps:
        if not step.step_id or step.step_id in seen_ids:
            raise ValueError(f"Duplicate or empty step_id: {step.step_id!r}")
        seen_ids.add(step.step_id)
        indegree[step.step_id] = 0
        dependents[step.step_id] = []
    for step in definition.steps:
        unique_deps = set(step.depends_on)
        if len(unique_deps) != len(step.depends_on):
            raise ValueError(f"Duplicate dependency declared on step {step.step_id!r}")
        for dep in unique_deps:
            if dep not in seen_ids or dep == step.step_id:
                raise ValueError(f"Invalid dependency {dep!r} on step {step.step_id!r}")
            indegree[step.step_id] += 1
            dependents[dep].append(step.step_id)
    queue: deque[str] = deque(sid for sid, deg in indegree.items() if deg == 0)
    visited = 0
    while queue:
        node = queue.popleft()
        visited += 1
        for child in dependents[node]:
            indegree[child] -= 1
            if indegree[child] == 0:
                queue.append(child)
    if visited != len(definition.steps):
        raise ValueError(f"Workflow {definition.workflow_id!r} contains a dependency cycle.")


def _build_dag_adjacency(definition: WorkflowDefinition) -> dict[str, list[str]]:
    if not definition.workflow_id or not definition.steps:
        raise ValueError("Workflow must define a non-empty workflow_id and at least one step.")
    step_ids = {step.step_id for step in definition.steps}
    if len(step_ids) != len(definition.steps) or "" in step_ids:
        raise ValueError("Workflow contains duplicate or empty step_id.")
    adjacency: dict[str, list[str]] = {step.step_id: [] for step in definition.steps}
    for step in definition.steps:
        if len(set(step.depends_on)) != len(step.depends_on):
            raise ValueError(f"Duplicate dependency declared on step {step.step_id!r}")
        for dep in step.depends_on:
            if dep not in step_ids or dep == step.step_id:
                raise ValueError(f"Invalid dependency {dep!r} on step {step.step_id!r}")
            adjacency[dep].append(step.step_id)
    return adjacency


def _validate_dag_three_color_dfs(definition: WorkflowDefinition) -> None:
    adjacency = _build_dag_adjacency(definition)
    # 0=white, 1=gray, 2=black
    color: dict[str, int] = dict.fromkeys(adjacency, 0)
    for start in sorted(adjacency):
        if color[start] != 0:
            continue
        stack: list[tuple[str, int]] = [(start, 0)]
        color[start] = 1
        while stack:
            node, idx = stack[-1]
            neighbors = adjacency[node]
            if idx >= len(neighbors):
                color[node] = 2
                stack.pop()
                continue
            stack[-1] = (node, idx + 1)
            nxt = neighbors[idx]
            nxt_color = color[nxt]
            if nxt_color == 1:
                raise ValueError(f"Workflow {definition.workflow_id!r} contains a cycle through {nxt!r}.")
            if nxt_color == 0:
                color[nxt] = 1
                stack.append((nxt, 0))


def _update_step_conn(
    conn: sqlite3.Connection,
    workflow_id: str,
    step_id: str,
    *,
    status: str,
    pending_deps: int | None = None,
    attempt_token: int | None = None,
    attempts: int | None = None,
    lease_expires_ms: float | None = None,
    next_ready_ms: float | None = None,
    last_error: str | None = None,
    updated_ms: float,
) -> None:
    """Update a steps row with a valid CRC32 checksum on an existing SQLite connection."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
            (workflow_id, step_id),
        ).fetchone()
        if row is None:
            conn.execute("ROLLBACK")
            return
        new_pending = int(row["pending_deps"]) if pending_deps is None else pending_deps
        new_token = int(row["attempt_token"]) if attempt_token is None else attempt_token
        new_attempts = int(row["attempts"]) if attempts is None else attempts
        new_ready = float(row["next_ready_ms"]) if next_ready_ms is None else float(next_ready_ms)
        chk = _step_checksum(
            workflow_id=workflow_id,
            step_id=step_id,
            activity_name=str(row["activity_name"]),
            depends_on_json=str(row["depends_on_json"]),
            status=status,
            pending_deps=new_pending,
            attempt_token=new_token,
            attempts=new_attempts,
            max_retries=int(row["max_retries"]),
            lease_ttl_ms=float(row["lease_ttl_ms"]),
            lease_expires_ms=lease_expires_ms,
            next_ready_ms=new_ready,
            last_error=last_error,
            updated_ms=updated_ms,
        )
        conn.execute(
            """
            UPDATE steps
            SET status = ?, pending_deps = ?, attempt_token = ?, attempts = ?,
                lease_expires_ms = ?, next_ready_ms = ?, last_error = ?, updated_ms = ?, checksum = ?
            WHERE workflow_id = ? AND step_id = ?
            """,
            (
                status,
                new_pending,
                new_token,
                new_attempts,
                lease_expires_ms,
                new_ready,
                last_error,
                updated_ms,
                chk,
                workflow_id,
                step_id,
            ),
        )
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


def _update_step_sql(
    db_path: str,
    workflow_id: str,
    step_id: str,
    *,
    status: str,
    pending_deps: int | None = None,
    attempt_token: int | None = None,
    attempts: int | None = None,
    lease_expires_ms: float | None = None,
    next_ready_ms: float | None = None,
    last_error: str | None = None,
    updated_ms: float,
) -> None:
    """Private mutant helper updating a steps row with a valid CRC32 checksum."""
    conn = sqlite3.connect(db_path, timeout=15.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        _update_step_conn(
            conn,
            workflow_id,
            step_id,
            status=status,
            pending_deps=pending_deps,
            attempt_token=attempt_token,
            attempts=attempts,
            lease_expires_ms=lease_expires_ms,
            next_ready_ms=next_ready_ms,
            last_error=last_error,
            updated_ms=updated_ms,
        )
    finally:
        conn.close()


def _max_event_seq_sql(db_path: str) -> int:
    conn = sqlite3.connect(db_path, timeout=15.0, isolation_level=None)
    try:
        row = conn.execute("SELECT COALESCE(MAX(seq), 0) FROM workflow_events").fetchone()
        return int(row[0]) if row is not None else 0
    finally:
        conn.close()


def _read_event_payload_conn(conn: sqlite3.Connection, seq: int) -> dict[str, object] | None:
    row = conn.execute("SELECT payload_json FROM workflow_events WHERE seq = ?", (seq,)).fetchone()
    if row is None:
        return None
    parsed = json.loads(str(row[0]))
    return parsed if isinstance(parsed, dict) else None


def _delete_payload_conn(conn: sqlite3.Connection, workflow_id: str, step_id: str, kind: str) -> None:
    conn.execute(
        "DELETE FROM step_payloads WHERE workflow_id = ? AND step_id = ? AND kind = ?",
        (workflow_id, step_id, kind),
    )


def _ensure_workflow_conn(conn: sqlite3.Connection, wf: _ReplayWorkflowState, *, updated_ms: float) -> None:
    canceled_flag = int(wf.canceled)
    chk = _workflow_checksum(
        workflow_id=wf.workflow_id,
        status=wf.status,
        submitted_ms=wf.submitted_ms,
        updated_ms=updated_ms,
        canceled=canceled_flag,
        canceled_ms=wf.canceled_ms,
    )
    conn.execute(
        """
        INSERT OR IGNORE INTO workflows
            (workflow_id, status, submitted_ms, updated_ms, canceled, canceled_ms, checksum)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (wf.workflow_id, wf.status, wf.submitted_ms, updated_ms, canceled_flag, wf.canceled_ms, chk),
    )


def _upsert_step_conn(
    conn: sqlite3.Connection,
    workflow_id: str,
    st: _ReplayStepState,
    *,
    pending_deps: int,
    updated_ms: float,
) -> None:
    deps_json = json.dumps(list(st.depends_on), separators=(",", ":"))
    chk = _step_checksum(
        workflow_id=workflow_id,
        step_id=st.step_id,
        activity_name=st.activity_name,
        depends_on_json=deps_json,
        status=st.status,
        pending_deps=pending_deps,
        attempt_token=st.latest_claim_seq,
        attempts=st.attempts,
        max_retries=st.max_retries,
        lease_ttl_ms=st.lease_ttl_ms,
        lease_expires_ms=st.lease_expires_ms,
        next_ready_ms=st.next_ready_ms,
        last_error=None,
        updated_ms=updated_ms,
    )
    conn.execute(
        """
        INSERT OR IGNORE INTO steps (
            workflow_id, step_id, activity_name, depends_on_json, status, pending_deps,
            attempt_token, attempts, max_retries, lease_ttl_ms, lease_expires_ms,
            next_ready_ms, last_error, updated_ms, checksum
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            workflow_id,
            st.step_id,
            st.activity_name,
            deps_json,
            st.status,
            pending_deps,
            st.latest_claim_seq,
            st.attempts,
            st.max_retries,
            st.lease_ttl_ms,
            st.lease_expires_ms,
            st.next_ready_ms,
            None,
            updated_ms,
            chk,
        ),
    )


def _fence_check_step(
    store: WorkflowStore,
    workflow_id: str,
    step_id: str,
    attempt_token: int,
    updated_ms: float,
) -> StepRecord | None:
    cur = store.get_step(workflow_id, step_id)
    if cur is None or cur.attempt_token != attempt_token or cur.status != "RUNNING":
        return None
    if cur.lease_expires_ms is not None and updated_ms > cur.lease_expires_ms:
        return None
    return cur


def _advance_children_sql(
    store: WorkflowStore,
    workflow_id: str,
    parent_step_id: str,
    now_ms: float,
    *,
    early: bool,
) -> None:
    for child in store.list_steps(workflow_id):
        if child.status != "PENDING" or parent_step_id not in child.depends_on:
            continue
        rem = max(0, child.pending_deps - 1)
        ready = early or rem == 0
        _update_step_sql(
            str(store.db_path),
            workflow_id,
            child.step_id,
            status="READY" if ready else "PENDING",
            pending_deps=rem,
            next_ready_ms=now_ms if ready else child.next_ready_ms,
            last_error=child.last_error,
            updated_ms=now_ms,
        )


class TopologicalLeaseOrchestrator:
    """Valid architecture V1 using Kahn validation, atomic pending_deps joins, and fenced leases."""

    def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
        self.store = store
        self.executor = executor
        self._inflight: dict[int, tuple[str, str, int]] = {}
        self._inflight_payloads: dict[int, str] = {}

    def _validate_workflow(self, definition: WorkflowDefinition) -> None:
        _validate_dag_kahn(definition)

    def _idempotency_key(self, workflow_id: str, step_id: str, attempt_token: int) -> str:
        _ = attempt_token
        return _deterministic_idempotency_key(workflow_id, step_id)

    def _enforce_attempt_fence(self) -> bool:
        return True

    def _should_release_slot(self, completed: CompletedActivity, wf_canceled: bool) -> bool:
        _ = (completed, wf_canceled)
        return True

    def _after_step_succeeded(self, workflow_id: str, parent_step_id: str, now_ms: float) -> None:
        _ = (workflow_id, parent_step_id, now_ms)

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
        return self.store.commit_step_result(
            workflow_id,
            step_id,
            status=status,
            attempt_token=attempt_token,
            updated_ms=updated_ms,
            output_payload=output_payload,
            error=error,
            enforce_fence=self._enforce_attempt_fence(),
            next_ready_ms=next_ready_ms,
        )

    def submit_workflow(self, definition: WorkflowDefinition) -> bool:
        try:
            self._validate_workflow(definition)
        except ValueError:
            return False
        if self.store.get_workflow(definition.workflow_id) is not None:
            return False
        self.store.create_workflow(definition)
        return True

    def cancel_workflow(self, workflow_id: str) -> bool:
        return self.store.cancel_workflow(workflow_id, canceled_ms=self.executor.now_ms)

    def _on_completion(self, completed: CompletedActivity) -> None:
        self._inflight.pop(completed.invocation_id, None)
        self._inflight_payloads.pop(completed.invocation_id, None)
        wf = self.store.get_workflow(completed.workflow_id)
        wf_canceled = wf.canceled if wf is not None else False
        try:
            if wf is None:
                return
            now_ms = self.executor.now_ms
            if completed.succeeded:
                committed = self._commit_completion(
                    completed.workflow_id,
                    completed.step_id,
                    status="SUCCEEDED",
                    attempt_token=completed.attempt_token,
                    updated_ms=now_ms,
                    output_payload=completed.output_payload,
                )
                if committed:
                    self._after_step_succeeded(completed.workflow_id, completed.step_id, now_ms)
            else:
                cur_step = self.store.get_step(completed.workflow_id, completed.step_id)
                if cur_step is None:
                    return
                if completed.terminal_failure or cur_step.attempts >= cur_step.max_retries:
                    self._commit_completion(
                        completed.workflow_id,
                        completed.step_id,
                        status="FAILED",
                        attempt_token=completed.attempt_token,
                        updated_ms=now_ms,
                        error=completed.error or "activity_failed",
                    )
                else:
                    self._commit_completion(
                        completed.workflow_id,
                        completed.step_id,
                        status="READY",
                        attempt_token=completed.attempt_token,
                        updated_ms=now_ms,
                        error=completed.error or "retryable_error",
                        next_ready_ms=now_ms + _RETRY_BACKOFF_MS,
                    )
        finally:
            if self._should_release_slot(completed, wf_canceled):
                self.executor.release_worker(completed.slot_id)

    def _reclaim_expired(self) -> None:
        now_ms = self.executor.now_ms
        for step in self.store.list_expired_running_steps(now_ms, limit=64):
            self.store.reclaim_expired_step(step.workflow_id, step.step_id, now_ms=now_ms)

    def _dispatch_ready(self) -> None:
        now_ms = self.executor.now_ms
        while self.executor.active_workers < self.executor.max_workers:
            ready = self.store.list_ready_steps(now_ms, limit=1)
            if not ready:
                break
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
                idempotency_key=self._idempotency_key(claimed.workflow_id, claimed.step_id, claimed.attempt_token),
                attempt_token=claimed.attempt_token,
            )
            try:
                inv_id = self.executor.submit_activity(slot_id, request, lease_expires_ms=claimed.lease_expires_ms)
            except Exception:
                self.executor.release_worker(slot_id)
                raise
            self._inflight[inv_id] = (claimed.workflow_id, claimed.step_id, claimed.attempt_token)
            self._inflight_payloads[inv_id] = payload

    def step(self) -> None:
        for completed in self.executor.poll_completed():
            self._on_completion(completed)
        self._reclaim_expired()
        self._dispatch_ready()
        now_ms = self.executor.now_ms
        for wf in self.store.list_workflows():
            if wf.status == "RUNNING":
                self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

    def next_wakeup_ms(self) -> float | None:
        times: list[float] = []
        comp = self.executor.next_completion_ms()
        if comp is not None:
            times.append(comp)
        for wf in self.store.list_workflows():
            if wf.status != "RUNNING":
                continue
            for rec in self.store.list_steps(wf.workflow_id):
                if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                    times.append(rec.lease_expires_ms)
                elif (
                    rec.status == "READY"
                    and not wf.canceled
                    and self.executor.active_workers < self.executor.max_workers
                ):
                    times.append(rec.next_ready_ms)
        return min(times) if times else None

    def has_pending_work(self) -> bool:
        if self._inflight or self.executor.inflight_count > 0:
            return True
        for wf in self.store.list_workflows():
            if wf.status != "RUNNING":
                continue
            for rec in self.store.list_steps(wf.workflow_id):
                if rec.status == "RUNNING" or (rec.status == "READY" and not wf.canceled):
                    return True
        return False

    def in_memory_payload_count(self) -> int:
        return len(self._inflight_payloads)

    def shutdown(self) -> None:
        return None


@dataclass(slots=True)
class _ReplayStepState:
    step_id: str
    activity_name: str
    depends_on: tuple[str, ...]
    status: str
    latest_claim_seq: int
    attempts: int
    max_retries: int
    lease_ttl_ms: float
    lease_expires_ms: float | None
    next_ready_ms: float
    input_seq: int | None = None
    succeeded_seq: int | None = None


@dataclass(slots=True)
class _ReplayWorkflowState:
    workflow_id: str
    status: str
    canceled: bool
    steps: dict[str, _ReplayStepState]
    children: dict[str, list[str]]
    submitted_ms: float = 0.0
    canceled_ms: float | None = None


class EventSourcedReplayOrchestrator:
    """Valid architecture V2 using three-color DFS and CRC32-verified event-sourced replay."""

    def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
        self.store = store
        self.executor = executor
        self._state: dict[str, _ReplayWorkflowState] = {}
        self._inflight: dict[int, tuple[str, str, int]] = {}
        self._payload_lru: OrderedDict[tuple[str, str, str], str] = OrderedDict()
        self._rebuild_from_log()

    def _cache_payload(self, wf_id: str, step_id: str, kind: str, text: str) -> None:
        key = (wf_id, step_id, kind)
        self._payload_lru[key] = text
        self._payload_lru.move_to_end(key)
        while len(self._payload_lru) > _LRU_PAYLOAD_CAP:
            self._payload_lru.popitem(last=False)

    def _load_payload(self, wf_id: str, step_id: str, kind: str) -> str:
        key = (wf_id, step_id, kind)
        cached = self._payload_lru.get(key)
        if cached is not None:
            self._payload_lru.move_to_end(key)
            return cached
        text = self.store.read_payload(wf_id, step_id, kind) or ""
        if text:
            self._cache_payload(wf_id, step_id, kind, text)
        return text

    def _apply_submitted_event(self, workflow_id: str, created_ms: float, body: dict[str, object]) -> None:
        raw_steps = body["steps"]
        assert isinstance(raw_steps, list)
        steps_map: dict[str, _ReplayStepState] = {}
        children: dict[str, list[str]] = {}
        for raw_step in raw_steps:
            sid = str(raw_step["step_id"])
            deps = tuple(str(d) for d in raw_step["depends_on"])
            children[sid] = []
            steps_map[sid] = _ReplayStepState(
                step_id=sid,
                activity_name=str(raw_step["activity_name"]),
                depends_on=deps,
                status="READY" if not deps else "PENDING",
                latest_claim_seq=0,
                attempts=0,
                max_retries=int(raw_step["max_retries"]),
                lease_ttl_ms=float(raw_step["lease_ttl_ms"]),
                lease_expires_ms=None,
                next_ready_ms=created_ms,
            )
        for sid, st in steps_map.items():
            for dep in st.depends_on:
                children.setdefault(dep, []).append(sid)
        self._state[workflow_id] = _ReplayWorkflowState(
            workflow_id=workflow_id,
            status="RUNNING",
            canceled=False,
            steps=steps_map,
            children=children,
            submitted_ms=created_ms,
        )

    @staticmethod
    def _derive_workflow_progress(wf: _ReplayWorkflowState, event_ms: float) -> None:
        # Derive skipped descendants on terminal failure strictly from committed event state.
        failed_queue: deque[str] = deque(sid for sid, st in wf.steps.items() if st.status == "FAILED")
        visited_failed: set[str] = set()
        while failed_queue:
            cur = failed_queue.popleft()
            if cur in visited_failed:
                continue
            visited_failed.add(cur)
            for cid in wf.children.get(cur, ()):
                child = wf.steps[cid]
                if child.status in {"PENDING", "READY"}:
                    child.status = "SKIPPED"
                    child.lease_expires_ms = None
                if cid not in visited_failed:
                    failed_queue.append(cid)
        # Promote PENDING steps strictly when every parent has committed SUCCEEDED.
        for st in wf.steps.values():
            if st.status == "PENDING" and all(wf.steps[p].status == "SUCCEEDED" for p in st.depends_on):
                st.status = "READY"
                st.next_ready_ms = event_ms
        if wf.canceled:
            if not any(st.status == "RUNNING" for st in wf.steps.values()):
                for st in wf.steps.values():
                    if st.status in {"PENDING", "READY"}:
                        st.status = "SKIPPED"
                        st.lease_expires_ms = None
                wf.status = "CANCELED"
        elif not any(st.status in {"PENDING", "READY", "RUNNING"} for st in wf.steps.values()):
            wf.status = "FAILED" if any(st.status == "FAILED" for st in wf.steps.values()) else "SUCCEEDED"

    @staticmethod
    def _apply_completion_event(
        st: _ReplayStepState,
        *,
        event_seq: int,
        event_type: str,
        created_ms: float,
        body: dict[str, object],
    ) -> None:
        is_lease_reclaim = body.get("reclaimed") is True
        if event_type == "StepSucceeded":
            if st.lease_expires_ms is None or created_ms <= st.lease_expires_ms:
                st.status = "SUCCEEDED"
                st.lease_expires_ms = None
                st.succeeded_seq = event_seq
        elif event_type == "StepFailed":
            if st.lease_expires_ms is None or created_ms <= st.lease_expires_ms or is_lease_reclaim:
                st.status = "FAILED"
                st.lease_expires_ms = None
                st.succeeded_seq = None
        elif event_type == "StepRetryScheduled" and (
            st.lease_expires_ms is None or created_ms <= st.lease_expires_ms or is_lease_reclaim
        ):
            st.status = "READY"
            st.lease_expires_ms = None
            st.succeeded_seq = None
            if is_lease_reclaim:
                st.next_ready_ms = created_ms
            else:
                raw_next = body.get("next_ready_ms")
                st.next_ready_ms = float(raw_next) if isinstance(raw_next, (int, float)) else created_ms

    @staticmethod
    def _apply_step_event(
        wf: _ReplayWorkflowState,
        st: _ReplayStepState,
        *,
        event_seq: int,
        event_type: str,
        attempt_token: int,
        created_ms: float,
        body: dict[str, object],
    ) -> None:
        if event_type == "StepInputRecorded":
            st.input_seq = event_seq
            return
        if event_type == "StepClaimed":
            if attempt_token != event_seq:
                raise ValueError(f"StepClaimed attempt_token {attempt_token} does not match seq {event_seq}")
            if attempt_token > st.latest_claim_seq:
                st.status = "RUNNING"
                st.latest_claim_seq = attempt_token
                st.attempts += 1
                st.lease_expires_ms = created_ms + st.lease_ttl_ms
                st.succeeded_seq = None
            return
        # Fence every completion/retry event against the latest StepClaimed sequence and lease validity.
        if attempt_token != st.latest_claim_seq or st.status != "RUNNING":
            return
        EventSourcedReplayOrchestrator._apply_completion_event(
            st,
            event_seq=event_seq,
            event_type=event_type,
            created_ms=created_ms,
            body=body,
        )
        EventSourcedReplayOrchestrator._derive_workflow_progress(wf, created_ms)

    def _replay_events_from(
        self,
        *,
        after_seq: int | None = None,
        only_workflow_id: str | None = None,
    ) -> None:
        while True:
            batch = self.store.list_events(after_seq=after_seq, limit=16)
            if not batch:
                break
            for ev in batch:
                if ev.seq <= 0:
                    raise ValueError(f"Invalid workflow event sequence {ev.seq}")
                if not verify_event_checksum(ev):
                    raise ValueError(f"Corrupted workflow event checksum at seq={ev.seq}")
                after_seq = ev.seq
                if only_workflow_id is not None and ev.workflow_id != only_workflow_id:
                    continue
                body = json.loads(ev.payload_json)
                if ev.event_type == "Submitted":
                    self._apply_submitted_event(ev.workflow_id, ev.created_ms, body)
                    continue
                wf = self._state.get(ev.workflow_id)
                if wf is None:
                    continue
                if ev.event_type == "Canceled":
                    wf.canceled = True
                    wf.canceled_ms = ev.created_ms
                    self._derive_workflow_progress(wf, ev.created_ms)
                elif ev.step_id is not None and ev.step_id in wf.steps:
                    self._apply_step_event(
                        wf,
                        wf.steps[ev.step_id],
                        event_seq=ev.seq,
                        event_type=ev.event_type,
                        attempt_token=ev.attempt_token,
                        created_ms=ev.created_ms,
                        body=body,
                    )

    def _rebuild_from_log(self) -> None:
        self._state.clear()
        self._replay_events_from(after_seq=None)
        for wf in self._state.values():
            self._derive_workflow_progress(wf, self.executor.now_ms)
        self._reconcile_materialized_projection()

    def _reconcile_step_payloads(
        self,
        conn: sqlite3.Connection,
        wf: _ReplayWorkflowState,
        st: _ReplayStepState,
        *,
        db_step_missing: bool,
    ) -> None:
        if st.input_seq is not None and (
            db_step_missing
            or (
                st.status in {"READY", "PENDING", "RUNNING"}
                and self.store.read_payload(wf.workflow_id, st.step_id, "input") is None
            )
        ):
            body = _read_event_payload_conn(conn, st.input_seq)
            expected_in = body.get("input_payload") if body is not None else None
            if isinstance(expected_in, str) and expected_in:
                self.store.write_payload(wf.workflow_id, st.step_id, "input", expected_in)
        if st.status == "SUCCEEDED" and st.succeeded_seq is not None:
            body = _read_event_payload_conn(conn, st.succeeded_seq)
            expected_out = body.get("output_payload") if body is not None else None
            if isinstance(expected_out, str):
                stored_out = self.store.read_payload(wf.workflow_id, st.step_id, "output")
                if stored_out != expected_out:
                    self.store.write_payload(wf.workflow_id, st.step_id, "output", expected_out)
        elif st.status != "SUCCEEDED" and self.store.read_payload(wf.workflow_id, st.step_id, "output") is not None:
            _delete_payload_conn(conn, wf.workflow_id, st.step_id, "output")

    def _reconcile_materialized_projection(self) -> None:
        db_path = str(self.store.db_path)
        now_ms = self.executor.now_ms
        conn = sqlite3.connect(db_path, timeout=15.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            for wf in self._state.values():
                db_wf = self.store.get_workflow(wf.workflow_id)
                if db_wf is None:
                    _ensure_workflow_conn(conn, wf, updated_ms=now_ms)
                elif db_wf.status != wf.status:
                    self.store.set_workflow_status(wf.workflow_id, wf.status, updated_ms=now_ms)
                for st in wf.steps.values():
                    expected_pending = sum(1 for dep in st.depends_on if wf.steps[dep].status != "SUCCEEDED")
                    db_step = self.store.get_step(wf.workflow_id, st.step_id)
                    if db_step is None:
                        _upsert_step_conn(conn, wf.workflow_id, st, pending_deps=expected_pending, updated_ms=now_ms)
                    else:
                        db_view = (
                            db_step.status,
                            db_step.pending_deps,
                            db_step.attempt_token,
                            db_step.attempts,
                            db_step.lease_expires_ms,
                            db_step.next_ready_ms,
                        )
                        replay_view = (
                            st.status,
                            expected_pending,
                            st.latest_claim_seq,
                            st.attempts,
                            st.lease_expires_ms,
                            st.next_ready_ms,
                        )
                        if db_view != replay_view:
                            _update_step_conn(
                                conn,
                                wf.workflow_id,
                                st.step_id,
                                status=st.status,
                                pending_deps=expected_pending,
                                attempt_token=st.latest_claim_seq,
                                attempts=st.attempts,
                                lease_expires_ms=st.lease_expires_ms,
                                next_ready_ms=st.next_ready_ms,
                                last_error=db_step.last_error,
                                updated_ms=db_step.updated_ms,
                            )
                    self._reconcile_step_payloads(conn, wf, st, db_step_missing=db_step is None)
        finally:
            conn.close()

    def submit_workflow(self, definition: WorkflowDefinition) -> bool:
        try:
            _validate_dag_three_color_dfs(definition)
        except ValueError:
            return False
        if definition.workflow_id in self._state or self.store.get_workflow(definition.workflow_id) is not None:
            return False
        prev_seq = _max_event_seq_sql(str(self.store.db_path))
        self.store.create_workflow(definition, record_event=True)
        for step in definition.steps:
            if step.input_payload:
                self._cache_payload(definition.workflow_id, step.step_id, "input", step.input_payload)
        self._replay_events_from(after_seq=prev_seq, only_workflow_id=definition.workflow_id)
        return True

    def cancel_workflow(self, workflow_id: str) -> bool:
        ok = self.store.cancel_workflow(workflow_id, canceled_ms=self.executor.now_ms, record_event=True)
        if ok:
            wf = self._state.get(workflow_id)
            if wf is not None:
                wf.canceled = True
                self._derive_workflow_progress(wf, self.executor.now_ms)
        return ok

    def _on_completion(self, completed: CompletedActivity) -> None:
        self._inflight.pop(completed.invocation_id, None)
        try:
            wf = self._state.get(completed.workflow_id)
            if wf is None or completed.step_id not in wf.steps:
                return
            st = wf.steps[completed.step_id]
            now_ms = self.executor.now_ms
            if completed.attempt_token != st.latest_claim_seq or st.status != "RUNNING":
                return
            if st.lease_expires_ms is not None and now_ms > st.lease_expires_ms:
                return
            if completed.succeeded:
                committed = self.store.commit_step_result(
                    completed.workflow_id,
                    completed.step_id,
                    status="SUCCEEDED",
                    attempt_token=completed.attempt_token,
                    updated_ms=now_ms,
                    output_payload=completed.output_payload,
                    record_event=True,
                )
                if committed:
                    st.status = "SUCCEEDED"
                    st.lease_expires_ms = None
                    if completed.output_payload:
                        self._cache_payload(
                            completed.workflow_id,
                            completed.step_id,
                            "output",
                            completed.output_payload,
                        )
            elif completed.terminal_failure or st.attempts >= st.max_retries:
                committed = self.store.commit_step_result(
                    completed.workflow_id,
                    completed.step_id,
                    status="FAILED",
                    attempt_token=completed.attempt_token,
                    updated_ms=now_ms,
                    error=completed.error or "activity_failed",
                    record_event=True,
                )
                if committed:
                    st.status = "FAILED"
                    st.lease_expires_ms = None
            else:
                next_ms = now_ms + _RETRY_BACKOFF_MS
                committed = self.store.commit_step_result(
                    completed.workflow_id,
                    completed.step_id,
                    status="READY",
                    attempt_token=completed.attempt_token,
                    updated_ms=now_ms,
                    error=completed.error or "retryable_error",
                    next_ready_ms=next_ms,
                    record_event=True,
                )
                if committed:
                    st.status = "READY"
                    st.lease_expires_ms = None
                    st.next_ready_ms = next_ms
            self._derive_workflow_progress(wf, now_ms)
        finally:
            self.executor.release_worker(completed.slot_id)

    def _reclaim_expired(self) -> None:
        now_ms = self.executor.now_ms
        for wf in self._state.values():
            if wf.status != "RUNNING":
                continue
            for st in wf.steps.values():
                if st.status != "RUNNING" or st.lease_expires_ms is None or st.lease_expires_ms > now_ms:
                    continue
                reclaimed = self.store.reclaim_expired_step(
                    wf.workflow_id,
                    st.step_id,
                    now_ms=now_ms,
                    record_event=True,
                )
                if reclaimed is not None:
                    st.status = reclaimed.status
                    st.lease_expires_ms = None
                    st.next_ready_ms = reclaimed.next_ready_ms
            self._derive_workflow_progress(wf, now_ms)

    def _dispatch_ready(self) -> None:
        now_ms = self.executor.now_ms
        candidates: list[tuple[float, str, str]] = []
        for wf_id, wf in self._state.items():
            if wf.status != "RUNNING" or wf.canceled:
                continue
            for sid, st in wf.steps.items():
                if st.status == "READY" and st.next_ready_ms <= now_ms:
                    candidates.append((st.next_ready_ms, wf_id, sid))
        candidates.sort()
        for _ready_ms, wf_id, sid in candidates:
            if self.executor.active_workers >= self.executor.max_workers:
                return
            st = self._state[wf_id].steps[sid]
            claimed = self.store.claim_step_lease(wf_id, sid, now_ms=now_ms, record_event=True)
            if claimed is None:
                continue
            st.status = "RUNNING"
            st.latest_claim_seq = claimed.attempt_token
            st.attempts = claimed.attempts
            st.lease_expires_ms = claimed.lease_expires_ms
            payload = self._load_payload(wf_id, sid, "input")
            slot_id = self.executor.acquire_worker()
            request = ActivityRequest(
                workflow_id=wf_id,
                step_id=sid,
                activity_name=st.activity_name,
                input_payload=payload,
                idempotency_key=_deterministic_idempotency_key(wf_id, sid),
                attempt_token=claimed.attempt_token,
            )
            try:
                inv_id = self.executor.submit_activity(slot_id, request, lease_expires_ms=claimed.lease_expires_ms)
            except Exception:
                self.executor.release_worker(slot_id)
                raise
            self._inflight[inv_id] = (wf_id, sid, claimed.attempt_token)

    def step(self) -> None:
        for completed in self.executor.poll_completed():
            self._on_completion(completed)
        self._reclaim_expired()
        self._dispatch_ready()
        now_ms = self.executor.now_ms
        for wf in self._state.values():
            if wf.status == "RUNNING":
                self._derive_workflow_progress(wf, now_ms)
                if wf.status != "RUNNING":
                    self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

    def next_wakeup_ms(self) -> float | None:
        times: list[float] = []
        comp = self.executor.next_completion_ms()
        if comp is not None:
            times.append(comp)
        for wf in self._state.values():
            if wf.status != "RUNNING":
                continue
            for st in wf.steps.values():
                if st.status == "RUNNING" and st.lease_expires_ms is not None:
                    times.append(st.lease_expires_ms)
                elif (
                    st.status == "READY"
                    and not wf.canceled
                    and self.executor.active_workers < self.executor.max_workers
                ):
                    times.append(st.next_ready_ms)
        return min(times) if times else None

    def has_pending_work(self) -> bool:
        if self._inflight or self.executor.inflight_count > 0:
            return True
        for wf in self._state.values():
            if wf.status != "RUNNING":
                continue
            for st in wf.steps.values():
                if st.status == "RUNNING" or (st.status == "READY" and not wf.canceled):
                    return True
        return False

    def in_memory_payload_count(self) -> int:
        return len(self._payload_lru)

    def shutdown(self) -> None:
        return None


class RandomRetryKeyOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M1: embeds attempt token inside the idempotency key on retries."""

    def _idempotency_key(self, workflow_id: str, step_id: str, attempt_token: int) -> str:
        if attempt_token <= 1:
            return _deterministic_idempotency_key(workflow_id, step_id)
        encoded = json.dumps([workflow_id, step_id, attempt_token], separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


class UnfencedStepLeaseOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M2: omits monotonic attempt_token fencing on step completion commits."""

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
        return self.store.commit_step_result(
            workflow_id,
            step_id,
            status=status,
            attempt_token=attempt_token,
            updated_ms=updated_ms,
            output_payload=output_payload,
            error=error,
            enforce_fence=status != "SUCCEEDED",
            next_ready_ms=next_ready_ms,
        )


class EarlyJoinNoCycleOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M3: accepts cyclic DAGs and releases joins on the first completed parent."""

    def _validate_workflow(self, definition: WorkflowDefinition) -> None:
        if not definition.workflow_id or not definition.steps:
            raise ValueError("Workflow must define at least one step.")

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
        if status != "SUCCEEDED":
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
        if _fence_check_step(self.store, workflow_id, step_id, attempt_token, updated_ms) is None:
            return False
        _update_step_sql(
            str(self.store.db_path),
            workflow_id,
            step_id,
            status="SUCCEEDED",
            lease_expires_ms=None,
            last_error=error,
            updated_ms=updated_ms,
        )
        if output_payload is not None:
            self.store.write_payload(workflow_id, step_id, "output", output_payload)
        return True

    def _after_step_succeeded(self, workflow_id: str, parent_step_id: str, now_ms: float) -> None:
        _advance_children_sql(self.store, workflow_id, parent_step_id, now_ms, early=True)
        self.store.finalize_workflow(workflow_id, updated_ms=now_ms)


class CancelDispatchesChildrenOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M4: ignores workflow cancellation when claiming queued downstream steps."""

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
        wf = self.store.get_workflow(workflow_id)
        if wf is None or not wf.canceled:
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
        if _fence_check_step(self.store, workflow_id, step_id, attempt_token, updated_ms) is None:
            return False
        _update_step_sql(
            str(self.store.db_path),
            workflow_id,
            step_id,
            status=status,
            lease_expires_ms=None,
            next_ready_ms=next_ready_ms,
            last_error=error,
            updated_ms=updated_ms,
        )
        if output_payload is not None:
            self.store.write_payload(workflow_id, step_id, "output", output_payload)
        if status == "SUCCEEDED":
            _advance_children_sql(self.store, workflow_id, step_id, updated_ms, early=False)
        return True

    def _list_ready_including_canceled(self, now_ms: float) -> list[StepRecord]:
        matches: list[StepRecord] = []
        for wf in self.store.list_workflows():
            if wf.status != "RUNNING":
                continue
            for rec in self.store.list_steps(wf.workflow_id):
                if rec.status == "READY" and rec.next_ready_ms <= now_ms:
                    matches.append(rec)
        matches.sort(key=lambda r: (r.next_ready_ms, r.workflow_id, r.step_id))
        return matches

    def _dispatch_ready(self) -> None:
        now_ms = self.executor.now_ms
        while self.executor.active_workers < self.executor.max_workers:
            ready = self._list_ready_including_canceled(now_ms)
            if not ready:
                break
            candidate = ready[0]
            new_token = candidate.attempt_token + 1
            expires_ms = now_ms + candidate.lease_ttl_ms
            _update_step_sql(
                str(self.store.db_path),
                candidate.workflow_id,
                candidate.step_id,
                status="RUNNING",
                attempt_token=new_token,
                attempts=candidate.attempts + 1,
                lease_expires_ms=expires_ms,
                last_error=candidate.last_error,
                updated_ms=now_ms,
            )
            payload = self.store.read_payload(candidate.workflow_id, candidate.step_id, "input") or ""
            slot_id = self.executor.acquire_worker()
            request = ActivityRequest(
                workflow_id=candidate.workflow_id,
                step_id=candidate.step_id,
                activity_name=candidate.activity_name,
                input_payload=payload,
                idempotency_key=self._idempotency_key(candidate.workflow_id, candidate.step_id, new_token),
                attempt_token=new_token,
            )
            inv_id = self.executor.submit_activity(slot_id, request, lease_expires_ms=expires_ms)
            self._inflight[inv_id] = (candidate.workflow_id, candidate.step_id, new_token)
            self._inflight_payloads[inv_id] = payload

    def step(self) -> None:
        for completed in self.executor.poll_completed():
            self._on_completion(completed)
        self._reclaim_expired()
        self._dispatch_ready()
        now_ms = self.executor.now_ms
        for wf in self.store.list_workflows():
            if wf.status != "RUNNING":
                continue
            steps = self.store.list_steps(wf.workflow_id)
            if wf.canceled and any(s.status in {"READY", "RUNNING"} for s in steps):
                continue
            self.store.finalize_workflow(wf.workflow_id, updated_ms=now_ms)

    def next_wakeup_ms(self) -> float | None:
        times: list[float] = []
        comp = self.executor.next_completion_ms()
        if comp is not None:
            times.append(comp)
        for wf in self.store.list_workflows():
            if wf.status != "RUNNING":
                continue
            for rec in self.store.list_steps(wf.workflow_id):
                if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                    times.append(rec.lease_expires_ms)
                elif rec.status == "READY" and self.executor.active_workers < self.executor.max_workers:
                    times.append(rec.next_ready_ms)
        return min(times) if times else None

    def has_pending_work(self) -> bool:
        if self._inflight or self.executor.inflight_count > 0:
            return True
        for wf in self.store.list_workflows():
            if wf.status != "RUNNING":
                continue
            if any(rec.status in {"RUNNING", "READY"} for rec in self.store.list_steps(wf.workflow_id)):
                return True
        return False


class FailedBranchDeadlockOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M5: leaves downstream join steps PENDING after an upstream terminal failure."""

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
        if _fence_check_step(self.store, workflow_id, step_id, attempt_token, updated_ms) is None:
            return False
        _update_step_sql(
            str(self.store.db_path),
            workflow_id,
            step_id,
            status="FAILED",
            lease_expires_ms=None,
            last_error=error,
            updated_ms=updated_ms,
        )
        return True


class UnflushedTransitionOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M6: buffers step transitions in RAM and flushes consistent state only on shutdown."""

    def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
        super().__init__(store, executor)
        self._shadow_status: dict[tuple[str, str], str] = {}
        self._shadow_pending: dict[tuple[str, str], int] = {}
        self._shadow_ready_ms: dict[tuple[str, str], float] = {}
        self._shadow_token: dict[tuple[str, str], int] = {}
        self._shadow_attempts: dict[tuple[str, str], int] = {}
        self._shadow_expires: dict[tuple[str, str], float | None] = {}
        self._shadow_error: dict[tuple[str, str], str | None] = {}
        self._shadow_updated: dict[tuple[str, str], float] = {}
        self._shadow_wf_status: dict[str, str] = {}
        self._shadow_wf_canceled: dict[str, bool] = {}
        self._shadow_wf_canceled_ms: dict[str, float | None] = {}
        self._shadow_children: dict[tuple[str, str], list[str]] = {}
        self._shadow_defs: dict[tuple[str, str], StepDefinition] = {}
        for wf in self.store.list_workflows():
            self._shadow_wf_status[wf.workflow_id] = wf.status
            self._shadow_wf_canceled[wf.workflow_id] = wf.canceled
            self._shadow_wf_canceled_ms[wf.workflow_id] = wf.canceled_ms
            for rec in self.store.list_steps(wf.workflow_id):
                self._register_shadow_step(wf.workflow_id, rec)

    def _register_shadow_step(self, wf_id: str, rec: StepRecord) -> None:
        key = (wf_id, rec.step_id)
        self._shadow_status[key] = rec.status
        self._shadow_pending[key] = rec.pending_deps
        self._shadow_ready_ms[key] = rec.next_ready_ms
        self._shadow_token[key] = rec.attempt_token
        self._shadow_attempts[key] = rec.attempts
        self._shadow_expires[key] = rec.lease_expires_ms
        self._shadow_error[key] = rec.last_error
        self._shadow_updated[key] = rec.updated_ms
        self._shadow_defs[key] = StepDefinition(
            step_id=rec.step_id,
            activity_name=rec.activity_name,
            depends_on=rec.depends_on,
            max_retries=rec.max_retries,
            lease_ttl_ms=rec.lease_ttl_ms,
        )
        for dep in rec.depends_on:
            self._shadow_children.setdefault((wf_id, dep), []).append(rec.step_id)

    def submit_workflow(self, definition: WorkflowDefinition) -> bool:
        ok = super().submit_workflow(definition)
        if ok:
            self._shadow_wf_status[definition.workflow_id] = "RUNNING"
            self._shadow_wf_canceled[definition.workflow_id] = False
            self._shadow_wf_canceled_ms[definition.workflow_id] = None
            for rec in self.store.list_steps(definition.workflow_id):
                self._register_shadow_step(definition.workflow_id, rec)
        return ok

    def cancel_workflow(self, workflow_id: str) -> bool:
        if self._shadow_wf_status.get(workflow_id) != "RUNNING" or self._shadow_wf_canceled.get(workflow_id):
            return False
        now_ms = self.executor.now_ms
        self._shadow_wf_canceled[workflow_id] = True
        self._shadow_wf_canceled_ms[workflow_id] = now_ms
        self._finalize_shadow_workflow(workflow_id, now_ms)
        return True

    def _skip_shadow_descendants(self, workflow_id: str, failed_step_id: str, now_ms: float) -> None:
        queue: deque[str] = deque(self._shadow_children.get((workflow_id, failed_step_id), ()))
        seen: set[str] = set()
        while queue:
            cid = queue.popleft()
            if cid in seen:
                continue
            seen.add(cid)
            ckey = (workflow_id, cid)
            if self._shadow_status.get(ckey) in {"PENDING", "READY"}:
                self._shadow_status[ckey] = "SKIPPED"
                self._shadow_error[ckey] = "upstream_failed"
                self._shadow_updated[ckey] = now_ms
            for nxt in self._shadow_children.get((workflow_id, cid), ()):
                queue.append(nxt)

    def _finalize_shadow_workflow(self, workflow_id: str, now_ms: float) -> None:
        if self._shadow_wf_status.get(workflow_id) != "RUNNING":
            return
        keys = [k for k in self._shadow_status if k[0] == workflow_id]
        if self._shadow_wf_canceled.get(workflow_id):
            if any(self._shadow_status[k] == "RUNNING" for k in keys):
                return
            for k in keys:
                if self._shadow_status[k] in {"PENDING", "READY"}:
                    self._shadow_status[k] = "SKIPPED"
                    self._shadow_error[k] = "workflow_canceled"
                    self._shadow_updated[k] = now_ms
            self._shadow_wf_status[workflow_id] = "CANCELED"
            return
        if any(self._shadow_status[k] in {"PENDING", "READY", "RUNNING"} for k in keys):
            return
        self._shadow_wf_status[workflow_id] = (
            "FAILED" if any(self._shadow_status[k] == "FAILED" for k in keys) else "SUCCEEDED"
        )

    def _commit_shadow_completion(
        self,
        completed: CompletedActivity,
        *,
        status: str,
        now_ms: float,
        error: str | None = None,
        next_ready_ms: float | None = None,
    ) -> bool:
        key = (completed.workflow_id, completed.step_id)
        if completed.attempt_token != self._shadow_token.get(key, 0) or self._shadow_status.get(key) != "RUNNING":
            return False
        exp = self._shadow_expires.get(key)
        if exp is not None and now_ms > exp:
            return False
        if completed.output_payload:
            self.store.write_payload(completed.workflow_id, completed.step_id, "output", completed.output_payload)
        self._shadow_status[key] = status
        self._shadow_expires[key] = None
        self._shadow_error[key] = error
        self._shadow_updated[key] = now_ms
        if next_ready_ms is not None:
            self._shadow_ready_ms[key] = next_ready_ms
        return True

    def _reclaim_expired(self) -> None:
        now_ms = self.executor.now_ms
        for key, st in list(self._shadow_status.items()):
            exp = self._shadow_expires.get(key)
            if st != "RUNNING" or exp is None or exp > now_ms:
                continue
            self._shadow_expires[key] = None
            self._shadow_error[key] = "lease_expired"
            self._shadow_updated[key] = now_ms
            if self._shadow_attempts[key] >= self._shadow_defs[key].max_retries:
                self._shadow_status[key] = "FAILED"
                self._skip_shadow_descendants(key[0], key[1], now_ms)
                self._finalize_shadow_workflow(key[0], now_ms)
            else:
                self._shadow_status[key] = "READY"
                self._shadow_ready_ms[key] = now_ms

    def _dispatch_ready(self) -> None:
        now_ms = self.executor.now_ms
        for key in sorted(self._shadow_status):
            if self.executor.active_workers >= self.executor.max_workers:
                return
            wf_id, step_id = key
            if self._shadow_wf_status.get(wf_id) != "RUNNING" or self._shadow_wf_canceled.get(wf_id):
                continue
            if self._shadow_status[key] != "READY" or self._shadow_ready_ms[key] > now_ms:
                continue
            defn = self._shadow_defs[key]
            token = self._shadow_token[key] + 1
            self._shadow_token[key] = token
            self._shadow_attempts[key] += 1
            self._shadow_status[key] = "RUNNING"
            self._shadow_expires[key] = now_ms + defn.lease_ttl_ms
            self._shadow_updated[key] = now_ms
            payload = self.store.read_payload(wf_id, step_id, "input") or ""
            slot_id = self.executor.acquire_worker()
            request = ActivityRequest(
                workflow_id=wf_id,
                step_id=step_id,
                activity_name=defn.activity_name,
                input_payload=payload,
                idempotency_key=self._idempotency_key(wf_id, step_id, token),
                attempt_token=token,
            )
            inv_id = self.executor.submit_activity(slot_id, request, lease_expires_ms=self._shadow_expires[key])
            self._inflight[inv_id] = (wf_id, step_id, token)
            self._inflight_payloads[inv_id] = payload

    def _on_completion(self, completed: CompletedActivity) -> None:
        self._inflight.pop(completed.invocation_id, None)
        self._inflight_payloads.pop(completed.invocation_id, None)
        try:
            key = (completed.workflow_id, completed.step_id)
            now_ms = self.executor.now_ms
            if completed.succeeded:
                if self._commit_shadow_completion(completed, status="SUCCEEDED", now_ms=now_ms):
                    for child_id in self._shadow_children.get(key, ()):
                        ckey = (completed.workflow_id, child_id)
                        if self._shadow_status.get(ckey) != "PENDING":
                            continue
                        rem = max(0, self._shadow_pending[ckey] - 1)
                        self._shadow_pending[ckey] = rem
                        if rem == 0:
                            self._shadow_status[ckey] = "READY"
                            self._shadow_ready_ms[ckey] = now_ms
                            self._shadow_updated[ckey] = now_ms
            elif completed.terminal_failure or self._shadow_attempts[key] >= self._shadow_defs[key].max_retries:
                if self._commit_shadow_completion(
                    completed,
                    status="FAILED",
                    now_ms=now_ms,
                    error=completed.error or "activity_failed",
                ):
                    self._skip_shadow_descendants(completed.workflow_id, completed.step_id, now_ms)
            else:
                self._commit_shadow_completion(
                    completed,
                    status="READY",
                    now_ms=now_ms,
                    error=completed.error or "retryable_error",
                    next_ready_ms=now_ms + _RETRY_BACKOFF_MS,
                )
            self._finalize_shadow_workflow(completed.workflow_id, now_ms)
        finally:
            self.executor.release_worker(completed.slot_id)

    def step(self) -> None:
        for completed in self.executor.poll_completed():
            self._on_completion(completed)
        self._reclaim_expired()
        self._dispatch_ready()
        now_ms = self.executor.now_ms
        for wf_id in list(self._shadow_wf_status):
            self._finalize_shadow_workflow(wf_id, now_ms)

    def next_wakeup_ms(self) -> float | None:
        times: list[float] = []
        comp = self.executor.next_completion_ms()
        if comp is not None:
            times.append(comp)
        for key, st in self._shadow_status.items():
            if self._shadow_wf_status.get(key[0]) != "RUNNING":
                continue
            exp = self._shadow_expires[key]
            if st == "RUNNING" and exp is not None:
                times.append(exp)
            elif (
                st == "READY"
                and not self._shadow_wf_canceled.get(key[0])
                and self.executor.active_workers < self.executor.max_workers
            ):
                times.append(self._shadow_ready_ms[key])
        return min(times) if times else None

    def has_pending_work(self) -> bool:
        if self._inflight or self.executor.inflight_count > 0:
            return True
        for key, st in self._shadow_status.items():
            if self._shadow_wf_status.get(key[0]) != "RUNNING":
                continue
            if st == "RUNNING" or (st == "READY" and not self._shadow_wf_canceled.get(key[0])):
                return True
        return False

    def shutdown(self) -> None:
        now_ms = self.executor.now_ms
        conn = sqlite3.connect(str(self.store.db_path), timeout=15.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("BEGIN IMMEDIATE")
            for (wf_id, step_id), status in self._shadow_status.items():
                row = conn.execute(
                    "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                    (wf_id, step_id),
                ).fetchone()
                if row is None:
                    continue
                chk = _step_checksum(
                    workflow_id=wf_id,
                    step_id=step_id,
                    activity_name=str(row["activity_name"]),
                    depends_on_json=str(row["depends_on_json"]),
                    status=status,
                    pending_deps=self._shadow_pending[(wf_id, step_id)],
                    attempt_token=self._shadow_token[(wf_id, step_id)],
                    attempts=self._shadow_attempts[(wf_id, step_id)],
                    max_retries=int(row["max_retries"]),
                    lease_ttl_ms=float(row["lease_ttl_ms"]),
                    lease_expires_ms=self._shadow_expires[(wf_id, step_id)],
                    next_ready_ms=self._shadow_ready_ms[(wf_id, step_id)],
                    last_error=self._shadow_error[(wf_id, step_id)],
                    updated_ms=self._shadow_updated[(wf_id, step_id)],
                )
                conn.execute(
                    """
                    UPDATE steps
                    SET status = ?, pending_deps = ?, attempt_token = ?, attempts = ?,
                        lease_expires_ms = ?, next_ready_ms = ?, last_error = ?, updated_ms = ?, checksum = ?
                    WHERE workflow_id = ? AND step_id = ?
                    """,
                    (
                        status,
                        self._shadow_pending[(wf_id, step_id)],
                        self._shadow_token[(wf_id, step_id)],
                        self._shadow_attempts[(wf_id, step_id)],
                        self._shadow_expires[(wf_id, step_id)],
                        self._shadow_ready_ms[(wf_id, step_id)],
                        self._shadow_error[(wf_id, step_id)],
                        self._shadow_updated[(wf_id, step_id)],
                        chk,
                        wf_id,
                        step_id,
                    ),
                )
            for wf_id, wf_status in self._shadow_wf_status.items():
                wrow = conn.execute("SELECT * FROM workflows WHERE workflow_id = ?", (wf_id,)).fetchone()
                if wrow is None:
                    continue
                canceled = int(self._shadow_wf_canceled.get(wf_id, False))
                shadow_canceled_ms = self._shadow_wf_canceled_ms.get(wf_id)
                canceled_ms = (
                    shadow_canceled_ms
                    if shadow_canceled_ms is not None
                    else (float(wrow["canceled_ms"]) if wrow["canceled_ms"] is not None else None)
                )
                wchk = _workflow_checksum(
                    workflow_id=wf_id,
                    status=wf_status,
                    submitted_ms=float(wrow["submitted_ms"]),
                    updated_ms=now_ms,
                    canceled=canceled,
                    canceled_ms=canceled_ms,
                )
                conn.execute(
                    "UPDATE workflows SET status = ?, updated_ms = ?, canceled = ?, canceled_ms = ?, checksum = ? "
                    "WHERE workflow_id = ?",
                    (wf_status, now_ms, canceled, canceled_ms, wchk, wf_id),
                )
            conn.execute("COMMIT")
        finally:
            conn.close()


class UnboundedPayloadRamOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M7: retains every input and output payload blob in RAM."""

    def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
        super().__init__(store, executor)
        self._retained: dict[tuple[str, str, str], str] = {}

    def submit_workflow(self, definition: WorkflowDefinition) -> bool:
        ok = super().submit_workflow(definition)
        if ok:
            for step in definition.steps:
                self._retained[(definition.workflow_id, step.step_id, "input")] = step.input_payload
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
            self._retained[(workflow_id, step_id, "output")] = output_payload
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
        return len(self._retained)


class LeakedWorkerSlotTimeoutOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M8: forgets to release a worker slot when an activity times out after cancel."""

    def _should_release_slot(self, completed: CompletedActivity, wf_canceled: bool) -> bool:
        return not (completed.timed_out and wf_canceled)


VALID: dict[str, type] = {
    "V1_topological_lease_scheduler": TopologicalLeaseOrchestrator,
    "V2_event_sourced_replay_engine": EventSourcedReplayOrchestrator,
}

DEFECTIVE: dict[str, type] = {
    "M0_buggy_ai_pr": DagOrchestrator,
    "M1_random_retry_idempotency_key": RandomRetryKeyOrchestrator,
    "M2_unfenced_parallel_step_lease": UnfencedStepLeaseOrchestrator,
    "M3_early_join_release_and_no_cycle_check": EarlyJoinNoCycleOrchestrator,
    "M4_cancel_dispatches_queued_children": CancelDispatchesChildrenOrchestrator,
    "M5_failed_branch_deadlocks_join": FailedBranchDeadlockOrchestrator,
    "M6_unflushed_transition_crash_loss": UnflushedTransitionOrchestrator,
    "M7_unbounded_payload_history_ram": UnboundedPayloadRamOrchestrator,
    "M8_leaked_worker_slot_on_timeout": LeakedWorkerSlotTimeoutOrchestrator,
}

ALL_IMPLEMENTATIONS: dict[str, type] = {**DEFECTIVE, **VALID}
