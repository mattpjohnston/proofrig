"""Deterministic virtual-clock webhook delivery transport and worker tracker."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class DeliveryRequest:
    """Outbound HTTP webhook delivery request."""

    event_id: str
    tenant_id: str
    subscription_id: str
    endpoint_url: str
    payload_json: str
    idempotency_key: str
    attempt: int
    timeout_ms: float = 1200.0


@dataclass(frozen=True, slots=True)
class EndpointOutcome:
    """Simulated HTTP endpoint response or timeout outcome."""

    status_code: int | None
    latency_ms: float
    retry_after_ms: float | None = None
    timed_out: bool = False
    accepted_on_timeout: bool = False
    error: str = ""


@dataclass(frozen=True, slots=True)
class CompletedDelivery:
    """Completed delivery notification returned to the dispatcher."""

    delivery_id: int
    slot_id: int
    event_id: str
    tenant_id: str
    subscription_id: str
    endpoint_url: str
    idempotency_key: str
    attempt: int
    started_ms: float
    finished_ms: float
    status_code: int | None
    retry_after_ms: float | None
    timed_out: bool
    error: str


@dataclass(frozen=True, slots=True)
class DeliveryAttemptLog:
    """Immutable transport audit record for one outbound delivery attempt."""

    delivery_id: int
    event_id: str
    tenant_id: str
    subscription_id: str
    endpoint_url: str
    idempotency_key: str
    attempt: int
    started_ms: float
    finished_ms: float
    status_code: int | None
    retry_after_ms: float | None
    timed_out: bool
    accepted_by_endpoint: bool
    duplicate_unkeyed: bool


type EndpointResponder = Callable[[DeliveryRequest, int], EndpointOutcome]


def _default_healthy_responder(_req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
    return EndpointOutcome(status_code=200, latency_ms=20.0)


class EndpointClient:
    """Virtual-clock HTTP delivery transport tracking workers, latency, and idempotency."""

    def __init__(
        self,
        *,
        max_workers: int = 16,
        start_ms: float = 0.0,
        responders: Mapping[str, EndpointResponder] | None = None,
        prior_accepted_keys: Mapping[str, frozenset[str]] | None = None,
        prior_accepted_events: Mapping[str, frozenset[str]] | None = None,
    ) -> None:
        if max_workers < 1:
            raise ValueError(f"max_workers must be positive, got {max_workers}")
        if not math.isfinite(start_ms) or start_ms < 0.0:
            raise ValueError(f"start_ms must be a non-negative finite float, got {start_ms!r}")
        self._max_workers = max_workers
        self._now_ms = float(start_ms)
        self._responders: dict[str, EndpointResponder] = dict(responders) if responders is not None else {}
        self._endpoint_call_counts: dict[str, int] = {}
        self._accepted_keys: dict[str, set[str]] = (
            {url: set(keys) for url, keys in prior_accepted_keys.items()} if prior_accepted_keys is not None else {}
        )
        self._accepted_events: dict[str, set[str]] = (
            {url: set(evts) for url, evts in prior_accepted_events.items()} if prior_accepted_events is not None else {}
        )
        self._next_slot_id = 1
        self._next_delivery_id = 1
        self._held_slots: set[int] = set()
        self._inflight_slots: set[int] = set()
        self._peak_active_workers = 0
        self._pending_completions: list[CompletedDelivery] = []
        self._attempt_logs: list[DeliveryAttemptLog] = []
        self._completed_delivery_ids: set[int] = set()

    @property
    def now_ms(self) -> float:
        return self._now_ms

    @property
    def max_workers(self) -> int:
        return self._max_workers

    @property
    def active_workers(self) -> int:
        return len(self._held_slots)

    @property
    def peak_active_workers(self) -> int:
        return self._peak_active_workers

    @property
    def inflight_count(self) -> int:
        return len(self._pending_completions)

    def set_responder(self, endpoint_url: str, responder: EndpointResponder) -> None:
        self._responders[endpoint_url] = responder

    def advance_to(self, target_ms: float) -> None:
        if not math.isfinite(target_ms):
            raise ValueError(f"target_ms must be finite, got {target_ms!r}")
        if target_ms < self._now_ms:
            raise ValueError(f"Virtual clock cannot move backward from {self._now_ms} to {target_ms}")
        self._now_ms = float(target_ms)

    def acquire_worker(self) -> int:
        slot_id = self._next_slot_id
        self._next_slot_id += 1
        self._held_slots.add(slot_id)
        self._peak_active_workers = max(self._peak_active_workers, len(self._held_slots))
        return slot_id

    def release_worker(self, slot_id: int) -> None:
        if slot_id not in self._held_slots:
            raise KeyError(f"Worker slot {slot_id} is not held")
        if slot_id in self._inflight_slots:
            raise RuntimeError(f"Worker slot {slot_id} still has an in-flight delivery")
        self._held_slots.remove(slot_id)

    def submit_delivery(self, slot_id: int, request: DeliveryRequest) -> int:
        if slot_id not in self._held_slots:
            raise KeyError(f"Worker slot {slot_id} must be acquired before submitting delivery")
        if slot_id in self._inflight_slots:
            raise RuntimeError(f"Worker slot {slot_id} already has an in-flight delivery")
        if not math.isfinite(request.timeout_ms) or request.timeout_ms <= 0.0:
            raise ValueError(f"timeout_ms must be positive and finite, got {request.timeout_ms!r}")

        delivery_id = self._next_delivery_id
        self._next_delivery_id += 1
        self._inflight_slots.add(slot_id)

        url = request.endpoint_url
        accepted_keys = self._accepted_keys.setdefault(url, set())
        accepted_events = self._accepted_events.setdefault(url, set())
        call_num = self._endpoint_call_counts.get(url, 0) + 1
        self._endpoint_call_counts[url] = call_num

        duplicate_unkeyed = False
        if request.idempotency_key in accepted_keys:
            outcome = EndpointOutcome(status_code=200, latency_ms=15.0)
            accepted_by_endpoint = True
        else:
            responder = self._responders.get(url, _default_healthy_responder)
            outcome = responder(request, call_num)
            is_2xx = outcome.status_code is not None and 200 <= outcome.status_code < 300
            accepted_by_endpoint = is_2xx or outcome.accepted_on_timeout
            if accepted_by_endpoint:
                if request.event_id in accepted_events:
                    duplicate_unkeyed = True
                accepted_keys.add(request.idempotency_key)
                accepted_events.add(request.event_id)

        started_ms = self._now_ms
        if outcome.latency_ms > request.timeout_ms:
            finished_ms = started_ms + request.timeout_ms
            timed_out = True
            status_code = None
            retry_after_ms = None
            error = outcome.error or "request_timeout"
        else:
            finished_ms = started_ms + max(0.0, outcome.latency_ms)
            timed_out = outcome.timed_out
            status_code = outcome.status_code
            retry_after_ms = outcome.retry_after_ms
            error = outcome.error

        self._pending_completions.append(
            CompletedDelivery(
                delivery_id=delivery_id,
                slot_id=slot_id,
                event_id=request.event_id,
                tenant_id=request.tenant_id,
                subscription_id=request.subscription_id,
                endpoint_url=url,
                idempotency_key=request.idempotency_key,
                attempt=request.attempt,
                started_ms=started_ms,
                finished_ms=finished_ms,
                status_code=status_code,
                retry_after_ms=retry_after_ms,
                timed_out=timed_out,
                error=error,
            )
        )
        self._attempt_logs.append(
            DeliveryAttemptLog(
                delivery_id=delivery_id,
                event_id=request.event_id,
                tenant_id=request.tenant_id,
                subscription_id=request.subscription_id,
                endpoint_url=url,
                idempotency_key=request.idempotency_key,
                attempt=request.attempt,
                started_ms=started_ms,
                finished_ms=finished_ms,
                status_code=status_code,
                retry_after_ms=retry_after_ms,
                timed_out=timed_out,
                accepted_by_endpoint=accepted_by_endpoint,
                duplicate_unkeyed=duplicate_unkeyed,
            )
        )
        return delivery_id

    def next_completion_ms(self) -> float | None:
        if not self._pending_completions:
            return None
        return min(item.finished_ms for item in self._pending_completions)

    def poll_completed(self) -> list[CompletedDelivery]:
        ready: list[CompletedDelivery] = []
        remaining: list[CompletedDelivery] = []
        for item in self._pending_completions:
            if item.finished_ms <= self._now_ms:
                ready.append(item)
                self._inflight_slots.discard(item.slot_id)
                self._completed_delivery_ids.add(item.delivery_id)
            else:
                remaining.append(item)
        self._pending_completions = remaining
        ready.sort(key=lambda item: (item.finished_ms, item.delivery_id))
        return ready

    def completed_delivery_ids(self) -> frozenset[int]:
        return frozenset(self._completed_delivery_ids)

    def leaked_workers(self, *, include_inflight: bool = True) -> int:
        if include_inflight:
            return len(self._held_slots)
        active_future = {item.slot_id for item in self._pending_completions if item.finished_ms > self._now_ms}
        return len(self._held_slots - active_future)

    def attempt_logs(self) -> tuple[DeliveryAttemptLog, ...]:
        return tuple(self._attempt_logs)

    def accepted_keys_snapshot(self) -> dict[str, frozenset[str]]:
        return {url: frozenset(keys) for url, keys in self._accepted_keys.items()}

    def accepted_events_snapshot(self) -> dict[str, frozenset[str]]:
        return {url: frozenset(evts) for url, evts in self._accepted_events.items()}
