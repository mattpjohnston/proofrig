"""Deterministic virtual-clock external activity executor with worker slot accounting."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ActivityRequest:
    """Outbound activity execution request dispatched by an orchestrator."""

    workflow_id: str
    step_id: str
    activity_name: str
    input_payload: str
    idempotency_key: str
    attempt_token: int
    timeout_ms: float = 1000.0


@dataclass(frozen=True, slots=True)
class ActivityOutcome:
    """Simulated external executor outcome for one activity invocation."""

    succeeded: bool
    latency_ms: float
    output_payload: str = ""
    timed_out: bool = False
    accepted_on_timeout: bool = False
    terminal_failure: bool = False
    error: str = ""


@dataclass(frozen=True, slots=True)
class CompletedActivity:
    """Completion record returned by poll_completed() once virtual time reaches finished_ms."""

    invocation_id: int
    slot_id: int
    workflow_id: str
    step_id: str
    activity_name: str
    idempotency_key: str
    attempt_token: int
    started_ms: float
    finished_ms: float
    succeeded: bool
    output_payload: str
    timed_out: bool
    terminal_failure: bool
    error: str


@dataclass(frozen=True, slots=True)
class ActivityAttemptLog:
    """Immutable audit entry for every external activity invocation."""

    invocation_id: int
    workflow_id: str
    step_id: str
    activity_name: str
    input_payload: str
    idempotency_key: str
    attempt_token: int
    started_ms: float
    finished_ms: float
    lease_expires_ms: float | None
    succeeded: bool
    output_payload: str
    timed_out: bool
    terminal_failure: bool
    duplicate_unkeyed: bool
    lease_overlapped: bool


type ActivityHandler = Callable[[ActivityRequest, int], ActivityOutcome]


def _default_handler(request: ActivityRequest, _call_num: int) -> ActivityOutcome:
    return ActivityOutcome(succeeded=True, latency_ms=20.0, output_payload=f"ok:{request.step_id}")


class ActivityExecutor:
    """Virtual-clock side-effect executor tracking idempotency, overlaps, and worker slots."""

    def __init__(
        self,
        *,
        max_workers: int = 12,
        start_ms: float = 0.0,
        handlers: Mapping[str, ActivityHandler] | None = None,
        step_lease_ttls: Mapping[tuple[str, str], float] | None = None,
        prior_accepted_keys: Mapping[tuple[str, str], frozenset[str]] | None = None,
        prior_accepted_steps: frozenset[tuple[str, str]] | None = None,
        prior_key_owners: Mapping[str, tuple[str, str]] | None = None,
    ) -> None:
        if max_workers < 1:
            raise ValueError(f"max_workers must be positive, got {max_workers}")
        if not math.isfinite(start_ms) or start_ms < 0.0:
            raise ValueError(f"start_ms must be non-negative and finite, got {start_ms!r}")
        self._max_workers = max_workers
        self._clock_ms = float(start_ms)
        self._handlers: dict[str, ActivityHandler] | None = dict(handlers) if handlers is not None else None
        self._step_lease_ttls: dict[tuple[str, str], float] = (
            dict(step_lease_ttls) if step_lease_ttls is not None else {}
        )
        self._step_calls: dict[tuple[str, str], int] = {}
        self._accepted_keys: dict[tuple[str, str], set[str]] = (
            {step: set(keys) for step, keys in prior_accepted_keys.items()} if prior_accepted_keys is not None else {}
        )
        self._accepted_steps: set[tuple[str, str]] = (
            set(prior_accepted_steps) if prior_accepted_steps is not None else set()
        )
        self._key_owners: dict[str, tuple[str, str]] = dict(prior_key_owners) if prior_key_owners is not None else {}
        self._next_slot = 1
        self._next_invocation = 1
        self._held_slots: set[int] = set()
        self._busy_slots: set[int] = set()
        self._peak_workers = 0
        self._inflight: list[CompletedActivity] = []
        self._active_leases: dict[tuple[str, str], list[tuple[float, float | None]]] = {}
        self._logs: list[ActivityAttemptLog] = []

    @property
    def now_ms(self) -> float:
        return self._clock_ms

    @property
    def max_workers(self) -> int:
        return self._max_workers

    @property
    def active_workers(self) -> int:
        return len(self._held_slots)

    @property
    def peak_active_workers(self) -> int:
        return self._peak_workers

    @property
    def inflight_count(self) -> int:
        return len(self._inflight)

    def advance_to(self, target_ms: float) -> None:
        if not math.isfinite(target_ms):
            raise ValueError(f"target_ms must be finite, got {target_ms!r}")
        if target_ms < self._clock_ms:
            raise ValueError(f"Virtual clock cannot move backward from {self._clock_ms} to {target_ms}")
        self._clock_ms = float(target_ms)

    def acquire_worker(self) -> int:
        slot_id = self._next_slot
        self._next_slot += 1
        self._held_slots.add(slot_id)
        self._peak_workers = max(self._peak_workers, len(self._held_slots))
        return slot_id

    def release_worker(self, slot_id: int) -> None:
        if slot_id not in self._held_slots:
            raise KeyError(f"Worker slot {slot_id} is not held")
        if slot_id in self._busy_slots:
            raise RuntimeError(f"Worker slot {slot_id} still owns an in-flight activity")
        self._held_slots.remove(slot_id)

    def leaked_worker_slots(self) -> int:
        return len(self._held_slots)

    def unreleased_idle_slots(self) -> int:
        return len(self._held_slots - self._busy_slots)

    def _resolve_handler(self, request: ActivityRequest) -> ActivityHandler:
        if self._handlers is None:
            return _default_handler
        step_key = f"{request.workflow_id}:{request.step_id}"
        if step_key in self._handlers:
            return self._handlers[step_key]
        if request.activity_name in self._handlers:
            return self._handlers[request.activity_name]
        raise KeyError(f"Unknown activity handler: {request.activity_name!r}")

    def _validate_and_record_key(self, step_identity: tuple[str, str], key_text: str, *, accepted: bool) -> bool:
        stripped = bool(key_text.strip())
        owner_conflict = stripped and key_text in self._key_owners and self._key_owners[key_text] != step_identity
        missing_retry_key = step_identity in self._accepted_steps and key_text not in self._accepted_keys.get(
            step_identity, set()
        )
        duplicate_unkeyed = (not stripped) or owner_conflict or missing_retry_key
        if stripped:
            self._key_owners.setdefault(key_text, step_identity)
        if accepted:
            if stripped:
                self._accepted_keys.setdefault(step_identity, set()).add(key_text)
            self._accepted_steps.add(step_identity)
        return duplicate_unkeyed

    def submit_activity(
        self,
        slot_id: int,
        request: ActivityRequest,
        *,
        lease_expires_ms: float | None = None,
    ) -> int:
        if slot_id not in self._held_slots:
            raise KeyError(f"Worker slot {slot_id} must be acquired before submit_activity")
        if slot_id in self._busy_slots:
            raise RuntimeError(f"Worker slot {slot_id} already has an in-flight activity")
        if not math.isfinite(request.timeout_ms) or request.timeout_ms <= 0.0:
            raise ValueError(f"timeout_ms must be positive and finite, got {request.timeout_ms!r}")

        step_identity = (request.workflow_id, request.step_id)
        call_num = self._step_calls.get(step_identity, 0) + 1
        handler = self._resolve_handler(request)
        outcome = handler(request, call_num)

        invocation_id = self._next_invocation
        self._next_invocation += 1
        self._busy_slots.add(slot_id)
        self._step_calls[step_identity] = call_num

        now_val = self._clock_ms
        if step_identity in self._step_lease_ttls:
            auth_expiry: float | None = now_val + self._step_lease_ttls[step_identity]
        else:
            auth_expiry = float(lease_expires_ms) if lease_expires_ms is not None else None

        prior_windows = self._active_leases.get(step_identity, [])
        kept_windows: list[tuple[float, float | None]] = []
        lease_overlapped = False
        for existing_end, existing_expiry in prior_windows:
            if existing_end > now_val:
                kept_windows.append((existing_end, existing_expiry))
                if existing_expiry is None or now_val < existing_expiry:
                    lease_overlapped = True

        duration_ms = request.timeout_ms if outcome.timed_out else max(0.0, float(outcome.latency_ms))
        finished_ms = now_val + duration_ms

        accepted = bool(outcome.succeeded or outcome.accepted_on_timeout)
        duplicate_unkeyed = self._validate_and_record_key(step_identity, request.idempotency_key, accepted=accepted)

        kept_windows.append((finished_ms, auth_expiry))
        self._active_leases[step_identity] = kept_windows

        succeeded = bool(outcome.succeeded and not outcome.timed_out)
        self._inflight.append(
            CompletedActivity(
                invocation_id=invocation_id,
                slot_id=slot_id,
                workflow_id=request.workflow_id,
                step_id=request.step_id,
                activity_name=request.activity_name,
                idempotency_key=request.idempotency_key,
                attempt_token=request.attempt_token,
                started_ms=now_val,
                finished_ms=finished_ms,
                succeeded=succeeded,
                output_payload=outcome.output_payload,
                timed_out=bool(outcome.timed_out),
                terminal_failure=bool(outcome.terminal_failure),
                error=outcome.error,
            )
        )
        self._logs.append(
            ActivityAttemptLog(
                invocation_id=invocation_id,
                workflow_id=request.workflow_id,
                step_id=request.step_id,
                activity_name=request.activity_name,
                input_payload=request.input_payload,
                idempotency_key=request.idempotency_key,
                attempt_token=request.attempt_token,
                started_ms=now_val,
                finished_ms=finished_ms,
                lease_expires_ms=auth_expiry,
                succeeded=succeeded,
                output_payload=outcome.output_payload,
                timed_out=bool(outcome.timed_out),
                terminal_failure=bool(outcome.terminal_failure),
                duplicate_unkeyed=duplicate_unkeyed,
                lease_overlapped=lease_overlapped,
            )
        )
        return invocation_id

    def poll_completed(self) -> list[CompletedActivity]:
        now_val = self._clock_ms
        ready: list[CompletedActivity] = []
        still_running: list[CompletedActivity] = []
        for item in self._inflight:
            if item.finished_ms <= now_val:
                self._busy_slots.discard(item.slot_id)
                ready.append(item)
            else:
                still_running.append(item)
        self._inflight = still_running
        ready.sort(key=lambda item: (item.finished_ms, item.invocation_id))
        return ready

    def next_completion_ms(self) -> float | None:
        if not self._inflight:
            return None
        return min(item.finished_ms for item in self._inflight)

    def attempt_logs(self) -> tuple[ActivityAttemptLog, ...]:
        return tuple(self._logs)

    def accepted_keys_snapshot(self) -> dict[tuple[str, str], frozenset[str]]:
        return {step: frozenset(keys) for step, keys in self._accepted_keys.items()}

    def accepted_steps_snapshot(self) -> frozenset[tuple[str, str]]:
        return frozenset(self._accepted_steps)

    def key_owners_snapshot(self) -> dict[str, tuple[str, str]]:
        return dict(self._key_owners)
