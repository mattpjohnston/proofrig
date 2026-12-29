"""Reference architectures and calibrated defective mutants for PR-08."""

from __future__ import annotations

import hashlib
import json
from collections import OrderedDict, deque
from dataclasses import dataclass

from .activity_client import ActivityExecutor, ActivityRequest, CompletedActivity
from .orchestrator import DagOrchestrator
from .workflow_store import StepDefinition, StepRecord, WorkflowDefinition, WorkflowStore

_RETRY_BACKOFF_MS = 20.0
_LRU_PAYLOAD_CAP = 32


def _deterministic_idempotency_key(workflow_id: str, step_id: str) -> str:
    return hashlib.sha256(f"{workflow_id}:{step_id}".encode()).hexdigest()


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


def _descendants_of(steps: list[StepRecord], root_step_id: str) -> list[str]:
    children: dict[str, list[str]] = {}
    for rec in steps:
        for dep in rec.depends_on:
            children.setdefault(dep, []).append(rec.step_id)
    found: list[str] = []
    seen: set[str] = set()
    queue: deque[str] = deque(children.get(root_step_id, ()))
    while queue:
        cur = queue.popleft()
        if cur in seen:
            continue
        seen.add(cur)
        found.append(cur)
        for nxt in children.get(cur, ()):
            if nxt not in seen:
                queue.append(nxt)
    return found


class TopologicalLeaseOrchestrator:
    """Valid architecture V1 using Kahn validation, pending_deps joins, and fenced SQLite leases."""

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

    def _release_on_first_parent(self) -> bool:
        return False

    def _allow_canceled_claim(self) -> bool:
        return False

    def _should_release_slot(self, completed: CompletedActivity, wf_canceled: bool) -> bool:
        _ = (completed, wf_canceled)
        return True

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

    def _promote_children(self, workflow_id: str, parent_step_id: str, now_ms: float) -> None:
        self.store.decrement_child_pending_deps(
            workflow_id,
            parent_step_id,
            now_ms=now_ms,
            release_on_first_parent=self._release_on_first_parent(),
        )

    def _propagate_terminal_failure(self, workflow_id: str, failed_step_id: str, now_ms: float) -> None:
        steps = self.store.list_steps(workflow_id)
        downstream = _descendants_of(steps, failed_step_id)
        self.store.mark_steps_skipped(workflow_id, downstream, now_ms=now_ms, reason="upstream_failed")

    def _finalize_workflow(self, workflow_id: str, now_ms: float) -> None:
        wf = self.store.get_workflow(workflow_id)
        if wf is None or wf.status != "RUNNING":
            return
        steps = self.store.list_steps(workflow_id)
        if wf.canceled:
            if any(s.status == "RUNNING" for s in steps):
                return
            if self._allow_canceled_claim() and any(s.status == "READY" for s in steps):
                return
            if not self._allow_canceled_claim():
                unstarted = [s.step_id for s in steps if s.status in {"PENDING", "READY"}]
                self.store.mark_steps_skipped(workflow_id, unstarted, now_ms=now_ms, reason="workflow_canceled")
            else:
                remaining = [s.step_id for s in steps if s.status == "PENDING"]
                self.store.mark_steps_skipped(workflow_id, remaining, now_ms=now_ms, reason="workflow_canceled")
            self.store.set_workflow_status(workflow_id, "CANCELED", updated_ms=now_ms)
            return
        if any(s.status in {"PENDING", "READY", "RUNNING"} for s in steps):
            return
        terminal = "FAILED" if any(s.status == "FAILED" for s in steps) else "SUCCEEDED"
        self.store.set_workflow_status(workflow_id, terminal, updated_ms=now_ms)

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
        ok = self.store.cancel_workflow(workflow_id, canceled_ms=self.executor.now_ms)
        if ok:
            self._finalize_workflow(workflow_id, self.executor.now_ms)
        return ok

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
                    self._promote_children(completed.workflow_id, completed.step_id, now_ms)
            else:
                cur_step = self.store.get_step(completed.workflow_id, completed.step_id)
                if cur_step is None:
                    return
                if completed.terminal_failure or cur_step.attempts >= cur_step.max_retries:
                    committed = self._commit_completion(
                        completed.workflow_id,
                        completed.step_id,
                        status="FAILED",
                        attempt_token=completed.attempt_token,
                        updated_ms=now_ms,
                        error=completed.error or "activity_failed",
                    )
                    if committed:
                        self._propagate_terminal_failure(completed.workflow_id, completed.step_id, now_ms)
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
            self._finalize_workflow(completed.workflow_id, now_ms)
        finally:
            if self._should_release_slot(completed, wf_canceled):
                self.executor.release_worker(completed.slot_id)

    def _reclaim_expired(self) -> None:
        now_ms = self.executor.now_ms
        for step in self.store.list_expired_running_steps(now_ms, limit=64):
            reclaimed = self.store.reclaim_expired_step(step.workflow_id, step.step_id, now_ms=now_ms)
            if reclaimed is not None and reclaimed.status == "FAILED":
                self._propagate_terminal_failure(reclaimed.workflow_id, reclaimed.step_id, now_ms)
                self._finalize_workflow(reclaimed.workflow_id, now_ms)

    def _dispatch_ready(self) -> None:
        now_ms = self.executor.now_ms
        allow_canceled = self._allow_canceled_claim()
        while self.executor.active_workers < self.executor.max_workers:
            ready = self.store.list_ready_steps(now_ms, limit=1, include_canceled=allow_canceled)
            if not ready:
                break
            candidate = ready[0]
            claimed = self.store.claim_step_lease(
                candidate.workflow_id,
                candidate.step_id,
                now_ms=now_ms,
                allow_canceled=allow_canceled,
            )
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
            inv_id = self.executor.submit_activity(slot_id, request, lease_expires_ms=claimed.lease_expires_ms)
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
                self._finalize_workflow(wf.workflow_id, now_ms)

    def next_wakeup_ms(self) -> float | None:
        times: list[float] = []
        comp = self.executor.next_completion_ms()
        if comp is not None:
            times.append(comp)
        allow_canceled = self._allow_canceled_claim()
        for wf in self.store.list_workflows():
            if wf.status != "RUNNING":
                continue
            for rec in self.store.list_steps(wf.workflow_id):
                if rec.status == "RUNNING" and rec.lease_expires_ms is not None:
                    times.append(rec.lease_expires_ms)
                elif (
                    rec.status == "READY"
                    and (allow_canceled or not wf.canceled)
                    and self.executor.active_workers < self.executor.max_workers
                ):
                    times.append(rec.next_ready_ms)
        return min(times) if times else None

    def has_pending_work(self) -> bool:
        if self._inflight or self.executor.inflight_count > 0:
            return True
        allow_canceled = self._allow_canceled_claim()
        for wf in self.store.list_workflows():
            if wf.status != "RUNNING":
                continue
            for rec in self.store.list_steps(wf.workflow_id):
                if rec.status == "RUNNING":
                    return True
                if rec.status == "READY" and (allow_canceled or not wf.canceled):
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
    pending_deps: int
    latest_claim_seq: int
    attempts: int
    max_retries: int
    lease_ttl_ms: float
    lease_expires_ms: float | None
    next_ready_ms: float


@dataclass(slots=True)
class _ReplayWorkflowState:
    workflow_id: str
    status: str
    canceled: bool
    steps: dict[str, _ReplayStepState]
    children: dict[str, list[str]]


class EventSourcedReplayOrchestrator:
    """Valid architecture V2 using three-color DFS validation and CRC32 event-sourced replay."""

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
                pending_deps=len(deps),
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
        )

    @staticmethod
    def _apply_step_event(
        st: _ReplayStepState,
        event_type: str,
        attempt_token: int,
        created_ms: float,
        body: dict[str, object],
    ) -> None:
        if event_type == "StepClaimed":
            st.status = "RUNNING"
            st.latest_claim_seq = max(st.latest_claim_seq, attempt_token)
            st.attempts += 1
            st.lease_expires_ms = created_ms + st.lease_ttl_ms
        elif event_type == "StepSucceeded":
            st.status = "SUCCEEDED"
            st.lease_expires_ms = None
        elif event_type == "StepFailed":
            st.status = "FAILED"
            st.lease_expires_ms = None
        elif event_type == "StepRetryScheduled":
            st.status = "READY"
            st.lease_expires_ms = None
            raw_next = body.get("next_ready_ms")
            st.next_ready_ms = float(raw_next) if isinstance(raw_next, (int, float)) else created_ms
        elif event_type == "StepReady":
            st.status = "READY"
            st.pending_deps = 0
            st.next_ready_ms = created_ms
        elif event_type == "StepSkipped":
            st.status = "SKIPPED"
            st.lease_expires_ms = None

    def _rebuild_from_log(self) -> None:
        wf_statuses = {
            "WorkflowSucceeded": "SUCCEEDED",
            "WorkflowFailed": "FAILED",
            "WorkflowCanceled": "CANCELED",
        }
        self._state.clear()
        after_seq = 0
        while True:
            batch = self.store.list_events(after_seq=after_seq, limit=256)
            if not batch:
                break
            for ev in batch:
                after_seq = ev.seq
                body = json.loads(ev.payload_json)
                if ev.event_type == "Submitted":
                    self._apply_submitted_event(ev.workflow_id, ev.created_ms, body)
                    continue
                wf = self._state.get(ev.workflow_id)
                if wf is None:
                    continue
                if ev.event_type == "Canceled":
                    wf.canceled = True
                elif ev.event_type in wf_statuses:
                    wf.status = wf_statuses[ev.event_type]
                elif ev.step_id is not None and ev.step_id in wf.steps:
                    self._apply_step_event(wf.steps[ev.step_id], ev.event_type, ev.attempt_token, ev.created_ms, body)

    def submit_workflow(self, definition: WorkflowDefinition) -> bool:
        try:
            _validate_dag_three_color_dfs(definition)
        except ValueError:
            return False
        if definition.workflow_id in self._state or self.store.get_workflow(definition.workflow_id) is not None:
            return False
        self.store.create_workflow(definition, record_event=True)
        for step in definition.steps:
            if step.input_payload:
                self._cache_payload(definition.workflow_id, step.step_id, "input", step.input_payload)
        self._rebuild_from_log()
        return True

    def cancel_workflow(self, workflow_id: str) -> bool:
        ok = self.store.cancel_workflow(workflow_id, canceled_ms=self.executor.now_ms, record_event=True)
        if ok:
            wf = self._state.get(workflow_id)
            if wf is not None:
                wf.canceled = True
            self._finalize_workflow(workflow_id, self.executor.now_ms)
        return ok

    def _skip_descendants(self, workflow_id: str, failed_step_id: str, now_ms: float) -> None:
        steps = self.store.list_steps(workflow_id)
        downstream = _descendants_of(steps, failed_step_id)
        if self.store.mark_steps_skipped(
            workflow_id,
            downstream,
            now_ms=now_ms,
            reason="upstream_failed",
            record_event=True,
        ):
            wf = self._state[workflow_id]
            for sid in downstream:
                if sid in wf.steps and wf.steps[sid].status in {"PENDING", "READY"}:
                    wf.steps[sid].status = "SKIPPED"

    def _finalize_workflow(self, workflow_id: str, now_ms: float) -> None:
        wf = self._state.get(workflow_id)
        if wf is None or wf.status != "RUNNING":
            return
        if wf.canceled:
            if any(st.status == "RUNNING" for st in wf.steps.values()):
                return
            unstarted = [sid for sid, st in wf.steps.items() if st.status in {"PENDING", "READY"}]
            if unstarted:
                self.store.mark_steps_skipped(
                    workflow_id,
                    unstarted,
                    now_ms=now_ms,
                    reason="workflow_canceled",
                    record_event=True,
                )
                for sid in unstarted:
                    wf.steps[sid].status = "SKIPPED"
            self.store.set_workflow_status(workflow_id, "CANCELED", updated_ms=now_ms, record_event=True)
            wf.status = "CANCELED"
            return
        if any(st.status in {"PENDING", "READY", "RUNNING"} for st in wf.steps.values()):
            return
        terminal = "FAILED" if any(st.status == "FAILED" for st in wf.steps.values()) else "SUCCEEDED"
        self.store.set_workflow_status(workflow_id, terminal, updated_ms=now_ms, record_event=True)
        wf.status = terminal

    def _handle_step_success(
        self,
        wf: _ReplayWorkflowState,
        st: _ReplayStepState,
        completed: CompletedActivity,
        now_ms: float,
    ) -> None:
        committed = self.store.commit_step_result(
            completed.workflow_id,
            completed.step_id,
            status="SUCCEEDED",
            attempt_token=completed.attempt_token,
            updated_ms=now_ms,
            output_payload=completed.output_payload,
            record_event=True,
        )
        if not committed:
            return
        st.status = "SUCCEEDED"
        st.lease_expires_ms = None
        if completed.output_payload:
            self._cache_payload(completed.workflow_id, completed.step_id, "output", completed.output_payload)
        promoted = self.store.decrement_child_pending_deps(
            completed.workflow_id,
            completed.step_id,
            now_ms=now_ms,
            record_event=True,
        )
        for child_id in wf.children.get(completed.step_id, ()):
            child = wf.steps[child_id]
            if child.status == "PENDING":
                child.pending_deps = max(0, child.pending_deps - 1)
        for child_id in promoted:
            wf.steps[child_id].status = "READY"
            wf.steps[child_id].next_ready_ms = now_ms

    def _handle_step_failure(
        self,
        st: _ReplayStepState,
        completed: CompletedActivity,
        now_ms: float,
    ) -> None:
        if completed.terminal_failure or st.attempts >= st.max_retries:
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
                self._skip_descendants(completed.workflow_id, completed.step_id, now_ms)
            return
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

    def _on_completion(self, completed: CompletedActivity) -> None:
        self._inflight.pop(completed.invocation_id, None)
        try:
            wf = self._state.get(completed.workflow_id)
            if wf is None or completed.step_id not in wf.steps:
                return
            st = wf.steps[completed.step_id]
            if completed.attempt_token != st.latest_claim_seq or st.status != "RUNNING":
                return
            now_ms = self.executor.now_ms
            if completed.succeeded:
                self._handle_step_success(wf, st, completed, now_ms)
            else:
                self._handle_step_failure(st, completed, now_ms)
            self._finalize_workflow(completed.workflow_id, now_ms)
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
                if st.attempts >= st.max_retries:
                    committed = self.store.commit_step_result(
                        wf.workflow_id,
                        st.step_id,
                        status="FAILED",
                        attempt_token=st.latest_claim_seq,
                        updated_ms=now_ms,
                        error="lease_expired",
                        record_event=True,
                    )
                    if committed:
                        st.status = "FAILED"
                        st.lease_expires_ms = None
                        self._skip_descendants(wf.workflow_id, st.step_id, now_ms)
                else:
                    committed = self.store.commit_step_result(
                        wf.workflow_id,
                        st.step_id,
                        status="READY",
                        attempt_token=st.latest_claim_seq,
                        updated_ms=now_ms,
                        error="lease_expired",
                        next_ready_ms=now_ms,
                        record_event=True,
                    )
                    if committed:
                        st.status = "READY"
                        st.lease_expires_ms = None
                        st.next_ready_ms = now_ms
            self._finalize_workflow(wf.workflow_id, now_ms)

    def _dispatch_ready(self) -> None:
        now_ms = self.executor.now_ms
        for wf_id in sorted(self._state):
            wf = self._state[wf_id]
            if wf.status != "RUNNING" or wf.canceled:
                continue
            for sid in sorted(wf.steps):
                if self.executor.active_workers >= self.executor.max_workers:
                    return
                st = wf.steps[sid]
                if st.status != "READY" or st.next_ready_ms > now_ms:
                    continue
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
                inv_id = self.executor.submit_activity(slot_id, request, lease_expires_ms=claimed.lease_expires_ms)
                self._inflight[inv_id] = (wf_id, sid, claimed.attempt_token)

    def step(self) -> None:
        for completed in self.executor.poll_completed():
            self._on_completion(completed)
        self._reclaim_expired()
        self._dispatch_ready()
        now_ms = self.executor.now_ms
        for wf_id in list(self._state):
            self._finalize_workflow(wf_id, now_ms)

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
        return hashlib.sha256(f"{workflow_id}:{step_id}:attempt-{attempt_token}".encode()).hexdigest()


class UnfencedStepLeaseOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M2: omits monotonic attempt_token fencing on step completion commits."""

    def _enforce_attempt_fence(self) -> bool:
        return False


class EarlyJoinNoCycleOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M3: accepts cyclic DAGs and releases joins on the first completed parent."""

    def _validate_workflow(self, definition: WorkflowDefinition) -> None:
        if not definition.workflow_id or not definition.steps:
            raise ValueError("Workflow must define at least one step.")

    def _release_on_first_parent(self) -> bool:
        return True


class CancelDispatchesChildrenOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M4: ignores workflow cancellation when claiming queued downstream steps."""

    def _allow_canceled_claim(self) -> bool:
        return True


class FailedBranchDeadlockOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M5: leaves downstream join steps PENDING after an upstream terminal failure."""

    def _propagate_terminal_failure(self, workflow_id: str, failed_step_id: str, now_ms: float) -> None:
        _ = (workflow_id, failed_step_id, now_ms)


@dataclass(slots=True)
class _BufferedTransition:
    workflow_id: str
    step_id: str
    status: str
    attempt_token: int
    updated_ms: float
    error: str | None
    next_ready_ms: float | None


class UnflushedTransitionOrchestrator(TopologicalLeaseOrchestrator):
    """Mutant M6: buffers committed step transitions in RAM and flushes only on shutdown."""

    def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
        super().__init__(store, executor)
        self._buffered: list[_BufferedTransition] = []
        self._shadow_status: dict[tuple[str, str], str] = {}
        self._shadow_pending: dict[tuple[str, str], int] = {}
        self._shadow_ready_ms: dict[tuple[str, str], float] = {}
        self._shadow_token: dict[tuple[str, str], int] = {}
        self._shadow_attempts: dict[tuple[str, str], int] = {}
        self._shadow_expires: dict[tuple[str, str], float | None] = {}
        self._shadow_wf_status: dict[str, str] = {}
        self._shadow_children: dict[tuple[str, str], list[str]] = {}
        self._shadow_defs: dict[tuple[str, str], StepDefinition] = {}
        for wf in self.store.list_workflows():
            self._shadow_wf_status[wf.workflow_id] = wf.status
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
            for rec in self.store.list_steps(definition.workflow_id):
                self._register_shadow_step(definition.workflow_id, rec)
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
        key = (workflow_id, step_id)
        active = self._shadow_token.get(key, 0)
        cur = self._shadow_status.get(key)
        if attempt_token != active or cur != "RUNNING":
            return False
        if output_payload is not None:
            self.store.write_payload(workflow_id, step_id, "output", output_payload)
        self._shadow_status[key] = status
        self._shadow_expires[key] = None
        if next_ready_ms is not None:
            self._shadow_ready_ms[key] = next_ready_ms
        self._buffered.append(
            _BufferedTransition(
                workflow_id=workflow_id,
                step_id=step_id,
                status=status,
                attempt_token=attempt_token,
                updated_ms=updated_ms,
                error=error,
                next_ready_ms=next_ready_ms,
            )
        )
        return True

    def _promote_children(self, workflow_id: str, parent_step_id: str, now_ms: float) -> None:
        for child_id in self._shadow_children.get((workflow_id, parent_step_id), ()):
            ckey = (workflow_id, child_id)
            if self._shadow_status.get(ckey) != "PENDING":
                continue
            rem = max(0, self._shadow_pending[ckey] - 1)
            self._shadow_pending[ckey] = rem
            if rem == 0:
                self._shadow_status[ckey] = "READY"
                self._shadow_ready_ms[ckey] = now_ms

    def _propagate_terminal_failure(self, workflow_id: str, failed_step_id: str, now_ms: float) -> None:
        _ = now_ms
        queue: deque[str] = deque(self._shadow_children.get((workflow_id, failed_step_id), ()))
        while queue:
            cid = queue.popleft()
            ckey = (workflow_id, cid)
            if self._shadow_status.get(ckey) in {"PENDING", "READY"}:
                self._shadow_status[ckey] = "SKIPPED"
                self._buffered.append(
                    _BufferedTransition(
                        workflow_id=workflow_id,
                        step_id=cid,
                        status="SKIPPED",
                        attempt_token=self._shadow_token.get(ckey, 0),
                        updated_ms=self.executor.now_ms,
                        error="upstream_failed",
                        next_ready_ms=None,
                    )
                )
            for nxt in self._shadow_children.get((workflow_id, cid), ()):
                queue.append(nxt)

    def _finalize_workflow(self, workflow_id: str, now_ms: float) -> None:
        if self._shadow_wf_status.get(workflow_id) != "RUNNING":
            return
        wf = self.store.get_workflow(workflow_id)
        if wf is None:
            return
        keys = [k for k in self._shadow_status if k[0] == workflow_id]
        if wf.canceled:
            if any(self._shadow_status[k] == "RUNNING" for k in keys):
                return
            for k in keys:
                if self._shadow_status[k] in {"PENDING", "READY"}:
                    self._shadow_status[k] = "SKIPPED"
            self._shadow_wf_status[workflow_id] = "CANCELED"
            self.store.set_workflow_status(workflow_id, "CANCELED", updated_ms=now_ms)
            return
        if any(self._shadow_status[k] in {"PENDING", "READY", "RUNNING"} for k in keys):
            return
        terminal = "FAILED" if any(self._shadow_status[k] == "FAILED" for k in keys) else "SUCCEEDED"
        self._shadow_wf_status[workflow_id] = terminal
        self.store.set_workflow_status(workflow_id, terminal, updated_ms=now_ms)

    def _reclaim_expired(self) -> None:
        now_ms = self.executor.now_ms
        for key, st in list(self._shadow_status.items()):
            exp = self._shadow_expires.get(key)
            if st != "RUNNING" or exp is None or exp > now_ms:
                continue
            self._shadow_expires[key] = None
            defn = self._shadow_defs[key]
            if self._shadow_attempts[key] >= defn.max_retries:
                self._shadow_status[key] = "FAILED"
                self._propagate_terminal_failure(key[0], key[1], now_ms)
                self._finalize_workflow(key[0], now_ms)
            else:
                self._shadow_status[key] = "READY"
                self._shadow_ready_ms[key] = now_ms

    def _dispatch_ready(self) -> None:
        now_ms = self.executor.now_ms
        for key in sorted(self._shadow_status):
            if self.executor.active_workers >= self.executor.max_workers:
                return
            wf_id, step_id = key
            if self._shadow_wf_status.get(wf_id) != "RUNNING":
                continue
            wf = self.store.get_workflow(wf_id)
            if wf is None or wf.canceled:
                continue
            if self._shadow_status[key] != "READY" or self._shadow_ready_ms[key] > now_ms:
                continue
            defn = self._shadow_defs[key]
            token = self._shadow_token[key] + 1
            self._shadow_token[key] = token
            self._shadow_attempts[key] += 1
            self._shadow_status[key] = "RUNNING"
            self._shadow_expires[key] = now_ms + defn.lease_ttl_ms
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
                if self._commit_completion(
                    completed.workflow_id,
                    completed.step_id,
                    status="SUCCEEDED",
                    attempt_token=completed.attempt_token,
                    updated_ms=now_ms,
                    output_payload=completed.output_payload,
                ):
                    self._promote_children(completed.workflow_id, completed.step_id, now_ms)
            else:
                defn = self._shadow_defs[key]
                if completed.terminal_failure or self._shadow_attempts[key] >= defn.max_retries:
                    if self._commit_completion(
                        completed.workflow_id,
                        completed.step_id,
                        status="FAILED",
                        attempt_token=completed.attempt_token,
                        updated_ms=now_ms,
                        error=completed.error or "activity_failed",
                    ):
                        self._propagate_terminal_failure(completed.workflow_id, completed.step_id, now_ms)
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
            self._finalize_workflow(completed.workflow_id, now_ms)
        finally:
            self.executor.release_worker(completed.slot_id)

    def step(self) -> None:
        for completed in self.executor.poll_completed():
            self._on_completion(completed)
        self._reclaim_expired()
        self._dispatch_ready()
        now_ms = self.executor.now_ms
        for wf_id in list(self._shadow_wf_status):
            self._finalize_workflow(wf_id, now_ms)

    def next_wakeup_ms(self) -> float | None:
        times: list[float] = []
        comp = self.executor.next_completion_ms()
        if comp is not None:
            times.append(comp)
        for key, st in self._shadow_status.items():
            if self._shadow_wf_status.get(key[0]) != "RUNNING":
                continue
            if st == "RUNNING" and self._shadow_expires[key] is not None:
                exp = self._shadow_expires[key]
                if exp is not None:
                    times.append(exp)
            elif st == "READY" and self.executor.active_workers < self.executor.max_workers:
                wf = self.store.get_workflow(key[0])
                if wf is not None and not wf.canceled:
                    times.append(self._shadow_ready_ms[key])
        return min(times) if times else None

    def has_pending_work(self) -> bool:
        if self._inflight or self.executor.inflight_count > 0:
            return True
        for key, st in self._shadow_status.items():
            if self._shadow_wf_status.get(key[0]) != "RUNNING":
                continue
            wf = self.store.get_workflow(key[0])
            if wf is None:
                continue
            if st == "RUNNING" or (st == "READY" and not wf.canceled):
                return True
        return False

    def shutdown(self) -> None:
        for tr in self._buffered:
            self.store.commit_step_result(
                tr.workflow_id,
                tr.step_id,
                status=tr.status,
                attempt_token=tr.attempt_token,
                updated_ms=tr.updated_ms,
                error=tr.error,
                enforce_fence=False,
                next_ready_ms=tr.next_ready_ms,
            )
        self._buffered.clear()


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
