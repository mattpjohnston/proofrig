"""Durable DAG workflow orchestrator service."""

from __future__ import annotations

import uuid
from collections import deque
from dataclasses import dataclass, field

from .activity_client import ActivityExecutor, ActivityRequest, CompletedActivity
from .workflow_store import StepDefinition, WorkflowDefinition, WorkflowStore

__all__ = ["DagOrchestrator"]


@dataclass(slots=True)
class _InMemoryStep:
    defn: StepDefinition
    status: str
    attempt_token: int = 0
    attempts: int = 0
    lease_expires_ms: float | None = None
    next_ready_ms: float = 0.0
    last_error: str | None = None
    output_payload: str | None = None
    updated_ms: float | None = None


@dataclass(slots=True)
class _InMemoryWorkflow:
    defn: WorkflowDefinition
    status: str = "RUNNING"
    canceled: bool = False
    canceled_ms: float | None = None
    steps: dict[str, _InMemoryStep] = field(default_factory=dict)
    children: dict[str, list[str]] = field(default_factory=dict)


class DagOrchestrator:
    """Baseline DAG workflow orchestrator with parallel fan-out and retry support."""

    retry_backoff_ms: float = 20.0

    def __init__(self, store: WorkflowStore, executor: ActivityExecutor) -> None:
        self.store = store
        self.executor = executor
        self._workflows: dict[str, _InMemoryWorkflow] = {}
        self._ready: deque[tuple[str, str]] = deque()
        self._inflight: dict[int, tuple[str, str, int]] = {}
        self._payloads: dict[tuple[str, str, str], str] = {}
        self._load_existing()

    def _load_existing(self) -> None:
        for wf in self.store.list_workflows():
            steps = self.store.list_steps(wf.workflow_id)
            children: dict[str, list[str]] = {s.step_id: [] for s in steps}
            step_map: dict[str, _InMemoryStep] = {}
            step_defs: list[StepDefinition] = []
            for rec in steps:
                sdef = StepDefinition(
                    step_id=rec.step_id,
                    activity_name=rec.activity_name,
                    depends_on=rec.depends_on,
                    input_payload=self.store.read_payload(wf.workflow_id, rec.step_id, "input") or "",
                    max_retries=rec.max_retries,
                    lease_ttl_ms=rec.lease_ttl_ms,
                )
                step_defs.append(sdef)
                for dep in rec.depends_on:
                    children.setdefault(dep, []).append(rec.step_id)
                step_map[rec.step_id] = _InMemoryStep(
                    defn=sdef,
                    status=rec.status,
                    attempt_token=rec.attempt_token,
                    attempts=rec.attempts,
                    lease_expires_ms=rec.lease_expires_ms,
                    next_ready_ms=rec.next_ready_ms,
                    last_error=rec.last_error,
                )
                if rec.status == "READY":
                    self._ready.append((wf.workflow_id, rec.step_id))
            self._workflows[wf.workflow_id] = _InMemoryWorkflow(
                defn=WorkflowDefinition(wf.workflow_id, tuple(step_defs), wf.submitted_ms),
                status=wf.status,
                canceled=wf.canceled,
                canceled_ms=wf.canceled_ms,
                steps=step_map,
                children=children,
            )

    def submit_workflow(self, definition: WorkflowDefinition) -> bool:
        if definition.workflow_id in self._workflows or not definition.steps:
            return False
        step_map: dict[str, _InMemoryStep] = {}
        children: dict[str, list[str]] = {s.step_id: [] for s in definition.steps}
        for step in definition.steps:
            status = "READY" if not step.depends_on else "PENDING"
            step_map[step.step_id] = _InMemoryStep(
                defn=step,
                status=status,
                next_ready_ms=definition.submitted_ms,
            )
            self._payloads[(definition.workflow_id, step.step_id, "input")] = step.input_payload
            for dep in step.depends_on:
                children.setdefault(dep, []).append(step.step_id)
            if status == "READY":
                self._ready.append((definition.workflow_id, step.step_id))
        self._workflows[definition.workflow_id] = _InMemoryWorkflow(
            defn=definition,
            steps=step_map,
            children=children,
        )
        return True

    def cancel_workflow(self, workflow_id: str) -> bool:
        wf = self._workflows.get(workflow_id)
        if wf is None or wf.status != "RUNNING" or wf.canceled:
            return False
        wf.canceled = True
        wf.canceled_ms = self.executor.now_ms
        return True

    def _finish_workflow_if_idle(self, wf: _InMemoryWorkflow) -> None:
        if wf.status != "RUNNING":
            return
        if any(s.status in {"READY", "RUNNING", "PENDING"} for s in wf.steps.values()):
            return
        if wf.canceled:
            wf.status = "CANCELED"
        elif all(s.status == "SUCCEEDED" for s in wf.steps.values()):
            wf.status = "SUCCEEDED"

    def _on_completion(self, completed: CompletedActivity) -> None:
        entry = self._inflight.pop(completed.invocation_id, None)
        wf = self._workflows.get(completed.workflow_id)
        if not (completed.timed_out and wf is not None and wf.canceled):
            self.executor.release_worker(completed.slot_id)
        if entry is None or wf is None:
            return
        step = wf.steps[completed.step_id]
        step.lease_expires_ms = None
        if completed.succeeded:
            step.status = "SUCCEEDED"
            step.updated_ms = self.executor.now_ms
            step.output_payload = completed.output_payload
            self._payloads[(wf.defn.workflow_id, step.defn.step_id, "output")] = completed.output_payload
            for child_id in wf.children.get(step.defn.step_id, ()):
                child = wf.steps[child_id]
                if child.status == "PENDING":
                    child.status = "READY"
                    child.next_ready_ms = self.executor.now_ms
                    self._ready.append((wf.defn.workflow_id, child_id))
        elif completed.terminal_failure or step.attempts >= step.defn.max_retries:
            step.status = "FAILED"
            step.last_error = completed.error or "activity_failed"
        else:
            step.status = "READY"
            step.last_error = completed.error or "retryable_error"
            step.next_ready_ms = self.executor.now_ms + self.retry_backoff_ms
            self._ready.append((wf.defn.workflow_id, step.defn.step_id))
        self._finish_workflow_if_idle(wf)

    def _reclaim_expired(self) -> None:
        now_ms = self.executor.now_ms
        for wf in self._workflows.values():
            if wf.status != "RUNNING":
                continue
            for step in wf.steps.values():
                if step.status == "RUNNING" and step.lease_expires_ms is not None and step.lease_expires_ms <= now_ms:
                    step.lease_expires_ms = None
                    if step.attempts >= step.defn.max_retries:
                        step.status = "FAILED"
                        step.last_error = "lease_expired"
                    else:
                        step.status = "READY"
                        step.next_ready_ms = now_ms
                        self._ready.append((wf.defn.workflow_id, step.defn.step_id))

    def step(self) -> None:
        for completed in self.executor.poll_completed():
            self._on_completion(completed)
        self._reclaim_expired()

        now_ms = self.executor.now_ms
        deferred: list[tuple[str, str]] = []
        while self._ready and self.executor.active_workers < self.executor.max_workers:
            wf_id, step_id = self._ready.popleft()
            wf = self._workflows.get(wf_id)
            if wf is None or wf.status != "RUNNING":
                continue
            step = wf.steps[step_id]
            if step.status != "READY":
                continue
            if step.next_ready_ms > now_ms:
                deferred.append((wf_id, step_id))
                continue
            step.attempt_token += 1
            step.attempts += 1
            step.status = "RUNNING"
            step.lease_expires_ms = now_ms + step.defn.lease_ttl_ms
            slot_id = self.executor.acquire_worker()
            idem_key = f"{wf_id}:{step_id}" if step.attempts == 1 else uuid.uuid4().hex
            request = ActivityRequest(
                workflow_id=wf_id,
                step_id=step_id,
                activity_name=step.defn.activity_name,
                input_payload=step.defn.input_payload,
                idempotency_key=idem_key,
                attempt_token=step.attempt_token,
            )
            inv_id = self.executor.submit_activity(slot_id, request, lease_expires_ms=step.lease_expires_ms)
            self._inflight[inv_id] = (wf_id, step_id, step.attempt_token)
        for item in reversed(deferred):
            self._ready.appendleft(item)

        for wf in self._workflows.values():
            self._finish_workflow_if_idle(wf)

    def next_wakeup_ms(self) -> float | None:
        times: list[float] = []
        comp = self.executor.next_completion_ms()
        if comp is not None:
            times.append(comp)
        for wf in self._workflows.values():
            if wf.status != "RUNNING":
                continue
            for step in wf.steps.values():
                if step.status == "RUNNING" and step.lease_expires_ms is not None:
                    times.append(step.lease_expires_ms)
                elif step.status == "READY" and self.executor.active_workers < self.executor.max_workers:
                    times.append(step.next_ready_ms)
        return min(times) if times else None

    def has_pending_work(self) -> bool:
        if self._inflight or self.executor.inflight_count > 0:
            return True
        for wf in self._workflows.values():
            if wf.status == "RUNNING" and any(s.status in {"READY", "RUNNING"} for s in wf.steps.values()):
                return True
        return False

    def in_memory_payload_count(self) -> int:
        return len(self._payloads)

    def shutdown(self) -> None:
        now_ms = self.executor.now_ms
        for wf in self._workflows.values():
            if self.store.get_workflow(wf.defn.workflow_id) is None:
                self.store.create_workflow(wf.defn)
            if wf.canceled:
                self.store.cancel_workflow(wf.defn.workflow_id, canceled_ms=wf.canceled_ms or now_ms)
            for step in wf.steps.values():
                if step.status in {"SUCCEEDED", "FAILED", "SKIPPED"}:
                    self.store.commit_step_result(
                        wf.defn.workflow_id,
                        step.defn.step_id,
                        status=step.status,
                        attempt_token=max(1, step.attempt_token),
                        updated_ms=step.updated_ms if step.updated_ms is not None else now_ms,
                        output_payload=step.output_payload,
                        error=step.last_error,
                        enforce_fence=False,
                        promote_children=False,
                        skip_descendants_on_failure=False,
                        finalize_workflow=False,
                    )
            if wf.status != "RUNNING":
                self.store.set_workflow_status(wf.defn.workflow_id, wf.status, updated_ms=now_ms)
