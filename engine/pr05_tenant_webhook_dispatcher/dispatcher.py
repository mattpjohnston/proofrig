"""Multi-tenant webhook dispatcher service."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass

from .endpoint_client import CompletedDelivery, DeliveryRequest, EndpointClient
from .queue_store import QueueStore, Subscription, WebhookEvent

__all__ = ["WebhookDispatcher"]


@dataclass(slots=True)
class _QueuedItem:
    event: WebhookEvent
    attempts: int
    ready_ms: float


class WebhookDispatcher:
    """Baseline webhook dispatcher with fixed-delay retries and subscription cancellation."""

    max_attempts: int = 10
    retry_delay_ms: float = 10.0

    def __init__(self, store: QueueStore, client: EndpointClient) -> None:
        self.store = store
        self.client = client
        self._queue: deque[_QueuedItem] = deque()
        self._inflight: dict[int, _QueuedItem] = {}

    def register_subscription(self, subscription_id: str, tenant_id: str, endpoint_url: str) -> Subscription:
        return self.store.register_subscription(subscription_id, tenant_id, endpoint_url)

    def cancel_subscription(self, subscription_id: str) -> bool:
        return self.store.cancel_subscription(subscription_id, canceled_at_ms=self.client.now_ms)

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
        self._queue.append(_QueuedItem(event=normalized, attempts=event.attempts, ready_ms=event.enqueue_ms))
        return True

    def _handle_completion(self, completed: CompletedDelivery) -> None:
        item = self._inflight.pop(completed.delivery_id)
        self.client.release_worker(completed.slot_id)
        if completed.status_code is not None and 200 <= completed.status_code < 300:
            return
        if item.attempts < self.max_attempts:
            item.ready_ms = self.client.now_ms + self.retry_delay_ms
            self._queue.append(item)

    def step(self) -> None:
        for completed in self.client.poll_completed():
            self._handle_completion(completed)

        now_ms = self.client.now_ms
        deferred: list[_QueuedItem] = []
        while self._queue and self.client.active_workers < self.client.max_workers:
            item = self._queue.popleft()
            if item.ready_ms > now_ms:
                deferred.append(item)
                continue
            item.attempts += 1
            slot_id = self.client.acquire_worker()
            key = item.event.idempotency_key if item.attempts == 1 else f"{item.event.event_id}-r{item.attempts}"
            request = DeliveryRequest(
                event_id=item.event.event_id,
                tenant_id=item.event.tenant_id,
                subscription_id=item.event.subscription_id,
                endpoint_url=item.event.endpoint_url,
                payload_json=item.event.payload_json,
                idempotency_key=key,
                attempt=item.attempts,
            )
            delivery_id = self.client.submit_delivery(slot_id, request)
            self._inflight[delivery_id] = item
        for item in reversed(deferred):
            self._queue.appendleft(item)

    def next_wakeup_ms(self) -> float | None:
        now_ms = self.client.now_ms
        candidates: list[float] = []
        completion_ms = self.client.next_completion_ms()
        if completion_ms is not None:
            candidates.append(completion_ms)
        if self._queue:
            if self.client.active_workers < self.client.max_workers:
                candidates.append(min(item.ready_ms for item in self._queue))
            else:
                future = [item.ready_ms for item in self._queue if item.ready_ms > now_ms]
                if future:
                    candidates.append(min(future))
        return min(candidates) if candidates else None

    def has_pending_work(self) -> bool:
        return bool(self._queue or self._inflight or self.client.inflight_count > 0)

    def in_memory_event_count(self) -> int:
        return len(self._queue) + len(self._inflight)

    def shutdown(self) -> None:
        return None
