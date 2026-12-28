"""Valid reference architectures and calibrated defective mutants for PR-05."""

from __future__ import annotations

import hashlib
from collections import deque
from dataclasses import dataclass, field

from .dispatcher import WebhookDispatcher
from .endpoint_client import CompletedDelivery, DeliveryRequest, EndpointClient
from .queue_store import QueueStore, WebhookEvent


def _deterministic_jitter_ms(event_id: str, attempt: int, *, span_ms: float = 10.0) -> float:
    digest = hashlib.blake2b(f"{event_id}:{attempt}".encode(), digest_size=4).digest()
    fraction = int.from_bytes(digest, "big") / 0xFFFFFFFF
    return round((fraction - 0.5) * span_ms, 2)


@dataclass(slots=True)
class _EndpointBreaker:
    """Sliding-window failure tracker, rate cap, and closed/open/half-open circuit breaker."""

    max_inflight: int = 3
    max_rps: int = 10
    failure_window_ms: float = 2000.0
    min_samples_to_trip: int = 6
    open_cooldown_ms: float = 150.0
    state: str = "closed"
    open_until_ms: float = 0.0
    retry_after_until_ms: float = 0.0
    inflight: int = 0
    half_open_probe_inflight: bool = False
    consecutive_outage_errors: int = 0
    seen_outage: bool = False
    last_status_code: int | None = None
    dispatch_times: deque[float] = field(default_factory=deque)
    outcomes: deque[tuple[float, bool]] = field(default_factory=deque)

    def _prune(self, now_ms: float) -> None:
        while self.dispatch_times and now_ms - self.dispatch_times[0] >= 1000.0:
            self.dispatch_times.popleft()
        while self.outcomes and now_ms - self.outcomes[0][0] > self.failure_window_ms:
            self.outcomes.popleft()

    def refresh_state(self, now_ms: float) -> None:
        self._prune(now_ms)
        if self.state == "open" and now_ms >= self.open_until_ms and now_ms >= self.retry_after_until_ms:
            self.state = "half_open"

    def is_open(self, now_ms: float) -> bool:
        self.refresh_state(now_ms)
        return self.state == "open"

    def can_dispatch(self, now_ms: float) -> bool:
        self.refresh_state(now_ms)
        if now_ms < self.retry_after_until_ms:
            return False
        if self.seen_outage and len(self.dispatch_times) >= self.max_rps:
            return False
        if self.state == "open":
            return False
        if self.state == "half_open":
            return not self.half_open_probe_inflight and self.inflight == 0
        return self.inflight < self.max_inflight

    def next_ready_ms(self, now_ms: float) -> float | None:
        self._prune(now_ms)
        waits: list[float] = []
        if self.retry_after_until_ms > now_ms:
            waits.append(self.retry_after_until_ms)
        if self.state == "open" and self.open_until_ms > now_ms:
            waits.append(self.open_until_ms)
        if self.seen_outage and len(self.dispatch_times) >= self.max_rps:
            candidate = self.dispatch_times[0] + 1000.0
            if candidate > now_ms:
                waits.append(candidate)
        return min(waits) if waits else None

    def record_dispatch(self, now_ms: float) -> None:
        self._prune(now_ms)
        self.dispatch_times.append(now_ms)
        self.inflight += 1
        if self.state == "half_open":
            self.half_open_probe_inflight = True

    def record_outcome(
        self,
        now_ms: float,
        *,
        succeeded: bool,
        status_code: int | None,
        retry_after_ms: float | None,
        timed_out: bool,
    ) -> None:
        self._prune(now_ms)
        self.inflight = max(0, self.inflight - 1)
        if self.state == "half_open":
            self.half_open_probe_inflight = False
        self.outcomes.append((now_ms, not succeeded))
        if retry_after_ms is not None and retry_after_ms > 0.0:
            self.retry_after_until_ms = max(self.retry_after_until_ms, now_ms + retry_after_ms)
        if succeeded:
            self.consecutive_outage_errors = 0
            self.state = "closed"
            return
        self.last_status_code = status_code
        is_outage_signal = status_code in {429, 503} or (timed_out and status_code is None)
        if is_outage_signal:
            self.seen_outage = True
            self.consecutive_outage_errors += 1
        else:
            self.consecutive_outage_errors = 0
        failures = sum(1 for _, failed in self.outcomes if failed)
        fail_rate = failures / len(self.outcomes) if self.outcomes else 0.0
        should_open = (
            self.state == "half_open"
            or self.consecutive_outage_errors >= 3
            or (len(self.outcomes) >= self.min_samples_to_trip and fail_rate >= 0.6)
        )
        if should_open:
            self.state = "open"
            cooldown = max(self.open_cooldown_ms, retry_after_ms or 0.0)
            self.open_until_ms = max(self.open_until_ms, now_ms + cooldown)


class DrrCircuitBreakerDispatcher(WebhookDispatcher):
    """V1 reference architecture using Deficit Round-Robin and per-endpoint circuit breakers."""

    max_attempts: int = 4
    per_tenant_buffer_limit: int = 16
    max_total_buffered: int = 96
    drr_quantum: int = 2
    use_circuit_breaker: bool = True
    honor_retry_after: bool = True
    check_cancel_on_dispatch: bool = True
    cancel_pending_on_unsubscribe: bool = True

    def __init__(self, store: QueueStore, client: EndpointClient) -> None:
        super().__init__(store, client)
        self.store.recover_inflight(self.client.now_ms)
        self._tenant_buffers: dict[str, deque[WebhookEvent]] = {}
        self._buffered_ids: set[str] = set()
        self._deficits: dict[str, int] = {}
        self._tenant_order: deque[str] = deque()
        self._breakers: dict[str, _EndpointBreaker] = {}
        self._active_events: dict[int, tuple[WebhookEvent, int]] = {}

    def _breaker_for(self, endpoint_url: str) -> _EndpointBreaker:
        breaker = self._breakers.get(endpoint_url)
        if breaker is None:
            breaker = _EndpointBreaker()
            self._breakers[endpoint_url] = breaker
        return breaker

    def _backoff_ms(self, attempt: int, retry_after_ms: float | None, /) -> float:
        if attempt <= 1:
            base = 120.0
        elif attempt == 2:
            base = 400.0
        else:
            base = 1200.0
        if self.honor_retry_after and retry_after_ms is not None:
            return max(base, retry_after_ms)
        return base

    def _idempotency_key_for(self, event: WebhookEvent, _attempt: int, /) -> str:
        return event.idempotency_key or event.event_id

    def _should_release_worker(self, _completed: CompletedDelivery, /) -> bool:
        return True

    def _buffered_count(self) -> int:
        return len(self._buffered_ids)

    def _ensure_tenant_tracked(self, tenant_id: str) -> None:
        if tenant_id not in self._tenant_buffers:
            self._tenant_buffers[tenant_id] = deque()
            self._deficits[tenant_id] = 0
            self._tenant_order.append(tenant_id)

    def _pop_from_tenant_buffer(self, tenant_id: str) -> WebhookEvent:
        event = self._tenant_buffers[tenant_id].popleft()
        self._buffered_ids.discard(event.event_id)
        return event

    def _drop_subscription_from_buffers(self, subscription_id: str) -> None:
        for buf in self._tenant_buffers.values():
            kept: deque[WebhookEvent] = deque()
            for ev in buf:
                if ev.subscription_id == subscription_id:
                    self._buffered_ids.discard(ev.event_id)
                else:
                    kept.append(ev)
            buf.clear()
            buf.extend(kept)

    def cancel_subscription(self, subscription_id: str) -> bool:
        now_ms = self.client.now_ms
        updated = self.store.cancel_subscription(subscription_id, canceled_at_ms=now_ms)
        if self.cancel_pending_on_unsubscribe:
            self.store.cancel_pending_for_subscription(subscription_id, now_ms=now_ms)
            self._drop_subscription_from_buffers(subscription_id)
        return updated

    def enqueue(self, event: WebhookEvent) -> bool:
        sub = self.store.get_subscription(event.subscription_id)
        if sub is None or sub.canceled:
            return False
        self.store.enqueue_event(event)
        self._ensure_tenant_tracked(event.tenant_id)
        return True

    def _refill_tenant_buffers(self, now_ms: float) -> None:
        active_tenants = self.store.active_tenants()
        for tenant_id in active_tenants:
            self._ensure_tenant_tracked(tenant_id)
        if not active_tenants:
            return
        per_tenant_cap = min(self.per_tenant_buffer_limit, max(1, self.max_total_buffered // len(active_tenants)))
        for tenant_id in active_tenants:
            buf = self._tenant_buffers[tenant_id]
            room = min(per_tenant_cap - len(buf), self.max_total_buffered - self._buffered_count())
            if room <= 0:
                continue
            fetched = self.store.fetch_ready_for_tenant(tenant_id, now_ms, limit=room + len(buf))
            added = 0
            for ev in fetched:
                if ev.event_id in self._buffered_ids:
                    continue
                if added >= room or self._buffered_count() >= self.max_total_buffered:
                    break
                buf.append(ev)
                self._buffered_ids.add(ev.event_id)
                added += 1

    def _is_canceled(self, subscription_id: str) -> bool:
        if not self.check_cancel_on_dispatch:
            return False
        return self.store.is_subscription_canceled(subscription_id)

    def _persist_retry_or_dlq(
        self,
        event: WebhookEvent,
        *,
        attempts: int,
        status_code: int | None,
        retry_after_ms: float | None,
        reason: str,
        now_ms: float,
    ) -> None:
        if attempts >= self.max_attempts:
            self.store.mark_dlq(
                event,
                attempts=attempts,
                last_status_code=status_code,
                reason=reason,
                now_ms=now_ms,
            )
            return
        delay = self._backoff_ms(attempts, retry_after_ms)
        self.store.schedule_retry(
            event.event_id,
            attempts=attempts,
            next_attempt_ms=now_ms + delay,
            last_status_code=status_code,
            last_error=reason,
            now_ms=now_ms,
        )

    def _handle_completion(self, completed: CompletedDelivery) -> None:
        event, attempt = self._active_events.pop(completed.delivery_id)
        now_ms = self.client.now_ms
        succeeded = completed.status_code is not None and 200 <= completed.status_code < 300
        breaker = self._breaker_for(completed.endpoint_url)
        if self.use_circuit_breaker:
            breaker.record_outcome(
                now_ms,
                succeeded=succeeded,
                status_code=completed.status_code,
                retry_after_ms=completed.retry_after_ms if self.honor_retry_after else None,
                timed_out=completed.timed_out,
            )
        else:
            breaker.inflight = max(0, breaker.inflight - 1)

        if self._should_release_worker(completed):
            self.client.release_worker(completed.slot_id)

        if succeeded:
            self.store.mark_delivered(
                event.event_id,
                attempts=attempt,
                status_code=int(completed.status_code or 200),
                now_ms=now_ms,
            )
            return
        if self._is_canceled(event.subscription_id):
            self.store.mark_canceled(event.event_id, now_ms=now_ms)
            return
        reason = completed.error or (
            f"http_{completed.status_code}" if completed.status_code is not None else "timeout"
        )
        self._persist_retry_or_dlq(
            event,
            attempts=attempt,
            status_code=completed.status_code,
            retry_after_ms=completed.retry_after_ms,
            reason=reason,
            now_ms=now_ms,
        )

    def _can_send_now(self, breaker: _EndpointBreaker, now_ms: float) -> bool:
        if self.client.active_workers >= self.client.max_workers:
            return False
        if self.use_circuit_breaker:
            return breaker.can_dispatch(now_ms)
        return breaker.inflight < breaker.max_inflight

    def _resolve_local_terminal(self, event: WebhookEvent, now_ms: float) -> bool:
        if self._is_canceled(event.subscription_id):
            self.store.mark_canceled(event.event_id, now_ms=now_ms)
            return True
        if event.attempts >= self.max_attempts:
            self.store.mark_dlq(
                event,
                attempts=event.attempts,
                last_status_code=None,
                reason="attempt_exhausted_across_restart",
                now_ms=now_ms,
            )
            return True
        return False

    def _dispatch_event(self, event: WebhookEvent, now_ms: float) -> bool:
        if self._resolve_local_terminal(event, now_ms):
            return True
        breaker = self._breaker_for(event.endpoint_url)
        if self.use_circuit_breaker and breaker.is_open(now_ms):
            return False
        if not self._can_send_now(breaker, now_ms):
            return False
        if not self.store.mark_inflight(event.event_id, now_ms=now_ms):
            return True

        attempt = event.attempts + 1
        slot_id = self.client.acquire_worker()
        if self.use_circuit_breaker:
            breaker.record_dispatch(now_ms)
        else:
            breaker.inflight += 1
        request = DeliveryRequest(
            event_id=event.event_id,
            tenant_id=event.tenant_id,
            subscription_id=event.subscription_id,
            endpoint_url=event.endpoint_url,
            payload_json=event.payload_json,
            idempotency_key=self._idempotency_key_for(event, attempt),
            attempt=attempt,
        )
        delivery_id = self.client.submit_delivery(slot_id, request)
        self._active_events[delivery_id] = (event, attempt)
        return True

    def _drain_tenant_drr(self, tenant_id: str, now_ms: float) -> None:
        buf = self._tenant_buffers[tenant_id]
        for _ in range(64):
            drained_terminal = False
            idx = 0
            while (
                idx < len(buf)
                and self._deficits[tenant_id] > 0
                and self.client.active_workers < self.client.max_workers
            ):
                event = buf[idx]
                if event.next_attempt_ms > now_ms:
                    break
                if self._resolve_local_terminal(event, now_ms):
                    del buf[idx]
                    self._buffered_ids.discard(event.event_id)
                    drained_terminal = True
                    continue
                breaker = self._breaker_for(event.endpoint_url)
                if self.use_circuit_breaker and breaker.is_open(now_ms):
                    idx += 1
                    continue
                if not self._dispatch_event(event, now_ms):
                    idx += 1
                    continue
                del buf[idx]
                self._buffered_ids.discard(event.event_id)
                self._deficits[tenant_id] -= 1
            if not drained_terminal:
                break
            self._refill_tenant_buffers(now_ms)
            if not buf:
                break

    def _schedule_drr(self, now_ms: float) -> None:
        self._refill_tenant_buffers(now_ms)
        rounds = len(self._tenant_order)
        for _ in range(rounds):
            if self.client.active_workers >= self.client.max_workers:
                break
            tenant_id = self._tenant_order.popleft()
            self._tenant_order.append(tenant_id)
            buf = self._tenant_buffers[tenant_id]
            if not buf:
                self._deficits[tenant_id] = 0
                continue
            self._deficits[tenant_id] = min(self._deficits[tenant_id] + self.drr_quantum, self.drr_quantum * 2)
            self._drain_tenant_drr(tenant_id, now_ms)

    def step(self) -> None:
        for completed in self.client.poll_completed():
            self._handle_completion(completed)
        self._schedule_drr(self.client.now_ms)

    def next_wakeup_ms(self) -> float | None:
        now_ms = self.client.now_ms
        candidates: list[float] = []
        completion_ms = self.client.next_completion_ms()
        if completion_ms is not None:
            candidates.append(completion_ms)
        future_pending = self.store.next_pending_attempt_ms(after_ms=now_ms)
        if future_pending is not None:
            candidates.append(future_pending)
        pending_ms = self.store.next_pending_attempt_ms()
        if pending_ms is not None and pending_ms <= now_ms and self.use_circuit_breaker:
            for breaker in self._breakers.values():
                ready = breaker.next_ready_ms(now_ms)
                if ready is not None and ready > now_ms:
                    candidates.append(ready)
        return min(candidates) if candidates else None

    def has_pending_work(self) -> bool:
        return bool(self._active_events or self.client.inflight_count > 0 or self.store.has_pending_events())

    def in_memory_event_count(self) -> int:
        return self._buffered_count() + len(self._active_events)


@dataclass(slots=True)
class _TenantTokenBucket:
    capacity: float = 4.0
    tokens: float = 4.0
    refill_per_ms: float = 0.04
    last_refill_ms: float = 0.0

    def refill(self, now_ms: float) -> None:
        if now_ms > self.last_refill_ms:
            self.tokens = min(self.capacity, self.tokens + (now_ms - self.last_refill_ms) * self.refill_per_ms)
            self.last_refill_ms = now_ms

    def consume(self, now_ms: float) -> bool:
        self.refill(now_ms)
        if self.tokens + 1e-9 < 1.0:
            return False
        self.tokens = max(0.0, self.tokens - 1.0)
        return True

    def next_token_ms(self, now_ms: float) -> float | None:
        self.refill(now_ms)
        if self.tokens + 1e-9 >= 1.0:
            return None
        return now_ms + (1.0 - self.tokens) / self.refill_per_ms


@dataclass(slots=True)
class _AimdEndpoint:
    """Adaptive AIMD concurrency and pacing controller without binary circuit breaking."""

    cwnd: float = 2.0
    min_cwnd: float = 1.0
    max_cwnd: float = 4.0
    inflight: int = 0
    pacing_ms: float = 0.0
    next_allowed_ms: float = 0.0
    seen_outage: bool = False
    max_rps_under_outage: int = 10
    dispatch_times: deque[float] = field(default_factory=deque)

    def _prune(self, now_ms: float) -> None:
        while self.dispatch_times and now_ms - self.dispatch_times[0] >= 1000.0:
            self.dispatch_times.popleft()

    def can_send(self, now_ms: float) -> bool:
        self._prune(now_ms)
        if self.inflight >= int(self.cwnd):
            return False
        if now_ms < self.next_allowed_ms:
            return False
        return not (self.seen_outage and len(self.dispatch_times) >= self.max_rps_under_outage)

    def record_send(self, now_ms: float) -> None:
        self._prune(now_ms)
        self.dispatch_times.append(now_ms)
        self.inflight += 1
        if self.pacing_ms > 0.0:
            self.next_allowed_ms = max(self.next_allowed_ms, now_ms + self.pacing_ms)

    def record_result(
        self,
        now_ms: float,
        *,
        succeeded: bool,
        status_code: int | None,
        retry_after_ms: float | None,
        timed_out: bool,
    ) -> None:
        self._prune(now_ms)
        self.inflight = max(0, self.inflight - 1)
        if retry_after_ms is not None and retry_after_ms > 0.0:
            self.next_allowed_ms = max(self.next_allowed_ms, now_ms + retry_after_ms)
        if succeeded:
            self.cwnd = min(self.max_cwnd, self.cwnd + 0.5)
            self.pacing_ms = max(0.0, self.pacing_ms * 0.5)
            return
        self.cwnd = max(self.min_cwnd, self.cwnd * 0.5)
        is_outage = status_code in {429, 503} or (timed_out and status_code is None)
        if is_outage:
            self.seen_outage = True
            self.pacing_ms = min(140.0, max(100.0, self.pacing_ms * 1.4))
            self.next_allowed_ms = max(self.next_allowed_ms, now_ms + self.pacing_ms)

    def next_ready_ms(self, now_ms: float) -> float | None:
        self._prune(now_ms)
        waits: list[float] = []
        if self.next_allowed_ms > now_ms:
            waits.append(self.next_allowed_ms)
        if self.seen_outage and len(self.dispatch_times) >= self.max_rps_under_outage:
            candidate = self.dispatch_times[0] + 1000.0
            if candidate > now_ms:
                waits.append(candidate)
        return min(waits) if waits else None


class TokenBucketAimdDispatcher(WebhookDispatcher):
    """V2 reference architecture using indexed SQLite WAL, token buckets, and AIMD pacing."""

    max_attempts: int = 4
    move_to_dlq_on_exhaustion: bool = True
    scan_batch_limit: int = 4

    def __init__(self, store: QueueStore, client: EndpointClient) -> None:
        super().__init__(store, client)
        self.store.recover_inflight(self.client.now_ms)
        self._buckets: dict[str, _TenantTokenBucket] = {}
        self._aimd: dict[str, _AimdEndpoint] = {}
        self._active_events: dict[int, tuple[WebhookEvent, int]] = {}
        self._cursor: int = 0
        self._last_scan_count: int = 0

    def _bucket_for(self, tenant_id: str) -> _TenantTokenBucket:
        bucket = self._buckets.get(tenant_id)
        if bucket is None:
            bucket = _TenantTokenBucket(last_refill_ms=self.client.now_ms)
            self._buckets[tenant_id] = bucket
        return bucket

    def _aimd_for(self, endpoint_url: str) -> _AimdEndpoint:
        ctrl = self._aimd.get(endpoint_url)
        if ctrl is None:
            ctrl = _AimdEndpoint()
            self._aimd[endpoint_url] = ctrl
        return ctrl

    def cancel_subscription(self, subscription_id: str) -> bool:
        now_ms = self.client.now_ms
        updated = self.store.cancel_subscription(subscription_id, canceled_at_ms=now_ms)
        self.store.cancel_pending_for_subscription(subscription_id, now_ms=now_ms)
        return updated

    def enqueue(self, event: WebhookEvent) -> bool:
        sub = self.store.get_subscription(event.subscription_id)
        if sub is None or sub.canceled:
            return False
        self.store.enqueue_event(event)
        self._bucket_for(event.tenant_id)
        return True

    def _jittered_backoff_ms(self, event_id: str, attempt: int, retry_after_ms: float | None) -> float:
        if attempt <= 1:
            base = 120.0
        elif attempt == 2:
            base = 400.0
        else:
            base = 1200.0
        jitter = _deterministic_jitter_ms(event_id, attempt, span_ms=12.0)
        delay = max(110.0, base + jitter) if attempt <= 1 else max(50.0, base + jitter)
        if retry_after_ms is not None:
            return max(delay, retry_after_ms)
        return delay

    def _handle_completion(self, completed: CompletedDelivery) -> None:
        event, attempt = self._active_events.pop(completed.delivery_id)
        now_ms = self.client.now_ms
        succeeded = completed.status_code is not None and 200 <= completed.status_code < 300
        ctrl = self._aimd_for(completed.endpoint_url)
        ctrl.record_result(
            now_ms,
            succeeded=succeeded,
            status_code=completed.status_code,
            retry_after_ms=completed.retry_after_ms,
            timed_out=completed.timed_out,
        )
        self.client.release_worker(completed.slot_id)

        if succeeded:
            self.store.mark_delivered(
                event.event_id,
                attempts=attempt,
                status_code=int(completed.status_code or 200),
                now_ms=now_ms,
            )
            return
        if self.store.is_subscription_canceled(event.subscription_id):
            self.store.mark_canceled(event.event_id, now_ms=now_ms)
            return
        reason = completed.error or (
            f"http_{completed.status_code}" if completed.status_code is not None else "timeout"
        )
        if self.move_to_dlq_on_exhaustion and attempt >= self.max_attempts:
            self.store.mark_dlq(
                event,
                attempts=attempt,
                last_status_code=completed.status_code,
                reason=reason,
                now_ms=now_ms,
            )
            return
        delay = self._jittered_backoff_ms(event.event_id, attempt, completed.retry_after_ms)
        self.store.schedule_retry(
            event.event_id,
            attempts=attempt,
            next_attempt_ms=now_ms + delay,
            last_status_code=completed.status_code,
            last_error=reason,
            now_ms=now_ms,
        )

    def _dispatch_for_tenant(self, tenant_id: str, now_ms: float) -> bool:
        bucket = self._bucket_for(tenant_id)
        bucket.refill(now_ms)
        if bucket.tokens + 1e-9 < 1.0:
            return False
        for _ in range(64):
            ready = self.store.fetch_ready_for_tenant(tenant_id, now_ms, limit=self.scan_batch_limit)
            self._last_scan_count = len(ready)
            resolved_terminal = False
            for event in ready:
                if self.store.is_subscription_canceled(event.subscription_id):
                    self.store.mark_canceled(event.event_id, now_ms=now_ms)
                    resolved_terminal = True
                    continue
                if self.move_to_dlq_on_exhaustion and event.attempts >= self.max_attempts:
                    self.store.mark_dlq(
                        event,
                        attempts=event.attempts,
                        last_status_code=None,
                        reason="attempt_exhausted_across_restart",
                        now_ms=now_ms,
                    )
                    resolved_terminal = True
                    continue
                ctrl = self._aimd_for(event.endpoint_url)
                if not ctrl.can_send(now_ms):
                    continue
                if not bucket.consume(now_ms):
                    return False
                if not self.store.mark_inflight(event.event_id, now_ms=now_ms):
                    continue
                attempt = event.attempts + 1
                slot_id = self.client.acquire_worker()
                ctrl.record_send(now_ms)
                request = DeliveryRequest(
                    event_id=event.event_id,
                    tenant_id=event.tenant_id,
                    subscription_id=event.subscription_id,
                    endpoint_url=event.endpoint_url,
                    payload_json=event.payload_json,
                    idempotency_key=event.idempotency_key or event.event_id,
                    attempt=attempt,
                )
                delivery_id = self.client.submit_delivery(slot_id, request)
                self._active_events[delivery_id] = (event, attempt)
                return True
            if not resolved_terminal or len(ready) < self.scan_batch_limit:
                return False
        return False

    def step(self) -> None:
        for completed in self.client.poll_completed():
            self._handle_completion(completed)
        now_ms = self.client.now_ms
        tenants = self.store.active_tenants()
        if not tenants:
            self._last_scan_count = 0
            return
        dispatched_any = True
        while dispatched_any and self.client.active_workers < self.client.max_workers:
            dispatched_any = False
            n = len(tenants)
            for offset in range(n):
                if self.client.active_workers >= self.client.max_workers:
                    break
                idx = (self._cursor + offset) % n
                if self._dispatch_for_tenant(tenants[idx], now_ms):
                    self._cursor = (idx + 1) % n
                    dispatched_any = True
                    break

    def next_wakeup_ms(self) -> float | None:
        now_ms = self.client.now_ms
        candidates: list[float] = []
        completion_ms = self.client.next_completion_ms()
        if completion_ms is not None:
            candidates.append(completion_ms)
        future_pending = self.store.next_pending_attempt_ms(after_ms=now_ms)
        if future_pending is not None:
            candidates.append(future_pending)
        pending_ms = self.store.next_pending_attempt_ms()
        if pending_ms is not None and pending_ms <= now_ms:
            for ctrl in self._aimd.values():
                ready = ctrl.next_ready_ms(now_ms)
                if ready is not None and ready > now_ms:
                    candidates.append(ready)
            for bucket in self._buckets.values():
                tok_ms = bucket.next_token_ms(now_ms)
                if tok_ms is not None and tok_ms > now_ms:
                    candidates.append(tok_ms)
        return min(candidates) if candidates else None

    def has_pending_work(self) -> bool:
        return bool(self._active_events or self.client.inflight_count > 0 or self.store.has_pending_events())

    def in_memory_event_count(self) -> int:
        return self._last_scan_count + len(self._active_events)


class GlobalFifoFairRetryDispatcher(DrrCircuitBreakerDispatcher):
    """M1 mutant using a single global FIFO queue instead of per-tenant fair scheduling."""

    fifo_window_limit: int = 64

    def __init__(self, store: QueueStore, client: EndpointClient) -> None:
        super().__init__(store, client)
        self._fifo_buffer: deque[WebhookEvent] = deque()

    def _drop_subscription_from_buffers(self, subscription_id: str) -> None:
        kept: deque[WebhookEvent] = deque()
        for ev in self._fifo_buffer:
            if ev.subscription_id == subscription_id:
                self._buffered_ids.discard(ev.event_id)
            else:
                kept.append(ev)
        self._fifo_buffer = kept

    def _refill_fifo(self, now_ms: float) -> None:
        room = self.fifo_window_limit - len(self._fifo_buffer)
        if room <= 0:
            return
        fetched = self.store.fetch_ready_fifo(now_ms, limit=self.fifo_window_limit)
        for ev in fetched:
            if ev.event_id in self._buffered_ids:
                continue
            if len(self._fifo_buffer) >= self.fifo_window_limit:
                break
            self._fifo_buffer.append(ev)
            self._buffered_ids.add(ev.event_id)

    def _schedule_drr(self, now_ms: float) -> None:
        self._refill_fifo(now_ms)
        while self._fifo_buffer and self.client.active_workers < self.client.max_workers:
            event = self._fifo_buffer[0]
            if event.next_attempt_ms > now_ms:
                break
            if self._is_canceled(event.subscription_id):
                self._fifo_buffer.popleft()
                self._buffered_ids.discard(event.event_id)
                self.store.mark_canceled(event.event_id, now_ms=now_ms)
                continue
            breaker = self._breaker_for(event.endpoint_url)
            if breaker.is_open(now_ms):
                break
            if not breaker.can_dispatch(now_ms):
                break
            if not self._dispatch_event(event, now_ms):
                break
            self._fifo_buffer.popleft()
            self._buffered_ids.discard(event.event_id)


class FreshIdempotencyKeyRetryDispatcher(DrrCircuitBreakerDispatcher):
    """M2 mutant generating a new idempotency key on every retry attempt."""

    def _idempotency_key_for(self, event: WebhookEvent, attempt: int, /) -> str:
        base_key = event.idempotency_key or event.event_id
        if attempt <= 1:
            return base_key
        return f"{base_key}-retry-{attempt}"


class CancelIgnoredForRetryDispatcher(DrrCircuitBreakerDispatcher):
    """M3 mutant checking subscription cancellation only on new enqueues."""

    check_cancel_on_dispatch: bool = False
    cancel_pending_on_unsubscribe: bool = False


class NoBackoffRetryStormDispatcher(DrrCircuitBreakerDispatcher):
    """M4 mutant retrying 503 and 429 every 5 ms up to 8 attempts while ignoring Retry-After."""

    max_attempts: int = 8
    use_circuit_breaker: bool = False
    honor_retry_after: bool = False

    def _breaker_for(self, endpoint_url: str) -> _EndpointBreaker:
        breaker = self._breakers.get(endpoint_url)
        if breaker is None:
            breaker = _EndpointBreaker(max_inflight=6)
            self._breakers[endpoint_url] = breaker
        return breaker

    def _backoff_ms(self, _attempt: int, _retry_after_ms: float | None, /) -> float:
        return 5.0


class InfiniteRetryNoDlqDispatcher(TokenBucketAimdDispatcher):
    """M5 mutant using polite exponential backoff while never moving permanent failures to DLQ."""

    max_attempts: int = 1_000_000
    move_to_dlq_on_exhaustion: bool = False


class UnboundedRamBufferDispatcher(DrrCircuitBreakerDispatcher):
    """M6 mutant persisting to SQLite while also caching every pending event payload in RAM."""

    def __init__(self, store: QueueStore, client: EndpointClient) -> None:
        super().__init__(store, client)
        self._payload_cache: dict[str, WebhookEvent] = {}

    def enqueue(self, event: WebhookEvent) -> bool:
        accepted = super().enqueue(event)
        if accepted:
            self._payload_cache[event.event_id] = event
        return accepted

    def cancel_subscription(self, subscription_id: str) -> bool:
        updated = super().cancel_subscription(subscription_id)
        for eid in [k for k, ev in self._payload_cache.items() if ev.subscription_id == subscription_id]:
            del self._payload_cache[eid]
        return updated

    def _handle_completion(self, completed: CompletedDelivery) -> None:
        event, attempt = self._active_events[completed.delivery_id]
        succeeded = completed.status_code is not None and 200 <= completed.status_code < 300
        super()._handle_completion(completed)
        if succeeded or self._is_canceled(event.subscription_id) or attempt >= self.max_attempts:
            self._payload_cache.pop(event.event_id, None)

    def in_memory_event_count(self) -> int:
        return max(super().in_memory_event_count(), len(self._payload_cache) + len(self._active_events))


class LeakedWorkerOnTimeoutDispatcher(DrrCircuitBreakerDispatcher):
    """M7 mutant forgetting to release the worker slot when an in-flight delivery times out after cancel."""

    def _should_release_worker(self, completed: CompletedDelivery, /) -> bool:
        return not (completed.timed_out and self.store.is_subscription_canceled(completed.subscription_id))


class MemoryOnlyQueueCrashLossDispatcher(DrrCircuitBreakerDispatcher):
    """M8 mutant staging newly accepted events in RAM and persisting only on retry, overflow, or graceful shutdown."""

    ram_spill_threshold: int = 48
    ram_spill_batch: int = 32
    per_tenant_buffer_limit: int = 8
    max_total_buffered: int = 48

    def __init__(self, store: QueueStore, client: EndpointClient) -> None:
        super().__init__(store, client)
        self._ram_staging: dict[str, deque[WebhookEvent]] = {}
        self._ram_inflight_ids: set[str] = set()

    def _ram_staging_count(self) -> int:
        return sum(len(q) for q in self._ram_staging.values())

    def _spill_overflow_to_disk(self) -> None:
        if self._ram_staging_count() < self.ram_spill_threshold:
            return
        spilled = 0
        while spilled < self.ram_spill_batch and self._ram_staging_count() > 0:
            largest_tenant = max(self._ram_staging, key=lambda tid: len(self._ram_staging[tid]))
            queue = self._ram_staging[largest_tenant]
            if not queue:
                break
            ev = queue.popleft()
            self.store.enqueue_event(ev)
            spilled += 1

    def enqueue(self, event: WebhookEvent) -> bool:
        sub = self.store.get_subscription(event.subscription_id)
        if sub is None or sub.canceled:
            return False
        key = event.idempotency_key or event.event_id
        normalized = WebhookEvent(
            event_id=event.event_id,
            tenant_id=event.tenant_id,
            subscription_id=event.subscription_id,
            endpoint_url=event.endpoint_url,
            payload_json=event.payload_json,
            enqueue_ms=event.enqueue_ms,
            idempotency_key=key,
            attempts=event.attempts,
            next_attempt_ms=event.enqueue_ms,
            status="pending",
            seq=event.seq,
        )
        self._ensure_tenant_tracked(event.tenant_id)
        self._ram_staging.setdefault(event.tenant_id, deque()).append(normalized)
        self._spill_overflow_to_disk()
        return True

    def cancel_subscription(self, subscription_id: str) -> bool:
        updated = super().cancel_subscription(subscription_id)
        for queue in self._ram_staging.values():
            kept = deque(ev for ev in queue if ev.subscription_id != subscription_id)
            queue.clear()
            queue.extend(kept)
        return updated

    def _pop_ready_ram_event(self, tenant_id: str, now_ms: float) -> WebhookEvent | None:
        queue = self._ram_staging.get(tenant_id)
        if not queue:
            return None
        for idx, ev in enumerate(queue):
            if ev.next_attempt_ms <= now_ms:
                del queue[idx]
                return ev
        return None

    def _dispatch_ram_event(self, event: WebhookEvent, now_ms: float) -> bool:
        if self._is_canceled(event.subscription_id):
            return True
        breaker = self._breaker_for(event.endpoint_url)
        if breaker.is_open(now_ms):
            self._ram_staging.setdefault(event.tenant_id, deque()).appendleft(event)
            return False
        if not breaker.can_dispatch(now_ms) or self.client.active_workers >= self.client.max_workers:
            return False

        attempt = event.attempts + 1
        slot_id = self.client.acquire_worker()
        breaker.record_dispatch(now_ms)
        request = DeliveryRequest(
            event_id=event.event_id,
            tenant_id=event.tenant_id,
            subscription_id=event.subscription_id,
            endpoint_url=event.endpoint_url,
            payload_json=event.payload_json,
            idempotency_key=self._idempotency_key_for(event, attempt),
            attempt=attempt,
        )
        delivery_id = self.client.submit_delivery(slot_id, request)
        self._active_events[delivery_id] = (event, attempt)
        self._ram_inflight_ids.add(event.event_id)
        return True

    def _handle_completion(self, completed: CompletedDelivery) -> None:
        event, attempt = self._active_events[completed.delivery_id]
        if event.event_id not in self._ram_inflight_ids:
            super()._handle_completion(completed)
            return
        self._active_events.pop(completed.delivery_id)
        self._ram_inflight_ids.discard(event.event_id)
        now_ms = self.client.now_ms
        succeeded = completed.status_code is not None and 200 <= completed.status_code < 300
        breaker = self._breaker_for(completed.endpoint_url)
        breaker.record_outcome(
            now_ms,
            succeeded=succeeded,
            status_code=completed.status_code,
            retry_after_ms=completed.retry_after_ms,
            timed_out=completed.timed_out,
        )
        self.client.release_worker(completed.slot_id)
        if succeeded or self._is_canceled(event.subscription_id):
            return
        reason = completed.error or (
            f"http_{completed.status_code}" if completed.status_code is not None else "timeout"
        )
        if attempt >= self.max_attempts:
            self.store.mark_dlq(
                event,
                attempts=attempt,
                last_status_code=completed.status_code,
                reason=reason,
                now_ms=now_ms,
            )
            return
        delay = self._backoff_ms(attempt, completed.retry_after_ms)
        self.store.enqueue_event(
            WebhookEvent(
                event_id=event.event_id,
                tenant_id=event.tenant_id,
                subscription_id=event.subscription_id,
                endpoint_url=event.endpoint_url,
                payload_json=event.payload_json,
                enqueue_ms=event.enqueue_ms,
                idempotency_key=event.idempotency_key,
                attempts=attempt,
                next_attempt_ms=now_ms + delay,
                status="pending",
                seq=event.seq,
            )
        )
        self._ensure_tenant_tracked(event.tenant_id)

    def _schedule_drr(self, now_ms: float) -> None:
        for tenant_id, queue in self._ram_staging.items():
            if queue:
                self._ensure_tenant_tracked(tenant_id)
        rounds = len(self._tenant_order)
        for _ in range(rounds):
            if self.client.active_workers >= self.client.max_workers:
                break
            tenant_id = self._tenant_order.popleft()
            self._tenant_order.append(tenant_id)
            dispatched = 0
            while dispatched < self.drr_quantum and self.client.active_workers < self.client.max_workers:
                ram_ev = self._pop_ready_ram_event(tenant_id, now_ms)
                if ram_ev is None:
                    break
                if not self._dispatch_ram_event(ram_ev, now_ms):
                    queue = self._ram_staging[tenant_id]
                    if not queue or queue[0] is not ram_ev:
                        queue.appendleft(ram_ev)
                    break
                dispatched += 1
        super()._schedule_drr(now_ms)

    def next_wakeup_ms(self) -> float | None:
        now_ms = self.client.now_ms
        candidates: list[float] = []
        base = super().next_wakeup_ms()
        if base is not None:
            candidates.append(base)
        ram_times = [ev.next_attempt_ms for queue in self._ram_staging.values() for ev in queue]
        if ram_times:
            future_ram = [t for t in ram_times if t > now_ms]
            if future_ram:
                candidates.append(min(future_ram))
            if min(ram_times) <= now_ms:
                for breaker in self._breakers.values():
                    ready = breaker.next_ready_ms(now_ms)
                    if ready is not None and ready > now_ms:
                        candidates.append(ready)
        return min(candidates) if candidates else None

    def has_pending_work(self) -> bool:
        return bool(self._ram_staging_count() > 0 or super().has_pending_work())

    def in_memory_event_count(self) -> int:
        return self._ram_staging_count() + super().in_memory_event_count()

    def shutdown(self) -> None:
        for queue in self._ram_staging.values():
            while queue:
                self.store.enqueue_event(queue.popleft())


DEFECTIVE: dict[str, type[WebhookDispatcher]] = {
    "M0_buggy_ai_pr": WebhookDispatcher,
    "M1_global_fifo_fair_retry": GlobalFifoFairRetryDispatcher,
    "M2_fresh_idempotency_key_on_retry": FreshIdempotencyKeyRetryDispatcher,
    "M3_cancel_ignored_for_retry_queue": CancelIgnoredForRetryDispatcher,
    "M4_no_backoff_retry_storm": NoBackoffRetryStormDispatcher,
    "M5_infinite_retry_no_dlq": InfiniteRetryNoDlqDispatcher,
    "M6_unbounded_ram_buffer_all_events": UnboundedRamBufferDispatcher,
    "M7_leaked_worker_slot_on_timeout": LeakedWorkerOnTimeoutDispatcher,
    "M8_memory_only_queue_crash_loss": MemoryOnlyQueueCrashLossDispatcher,
}

VALID: dict[str, type[WebhookDispatcher]] = {
    "V1_drr_circuit_breaker": DrrCircuitBreakerDispatcher,
    "V2_token_bucket_aimd_queues": TokenBucketAimdDispatcher,
}

ALL_IMPLEMENTATIONS: dict[str, type[WebhookDispatcher]] = DEFECTIVE | VALID
