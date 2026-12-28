"""Virtual clock, RPC transport, and worker session accounting for lease coordination."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass


class TransportError(RuntimeError):
    """Base error raised by lock transport operations."""


class NetworkPartitionError(TransportError):
    """Raised when a worker cannot reach the lock service across a partition."""


class LeaseDeniedError(TransportError):
    """Raised when a lease acquisition or renewal request is rejected."""


@dataclass(frozen=True, slots=True)
class LeaseGrant:
    """Active lease metadata issued by a lease backend."""

    resource_id: str
    holder_id: str
    fence_token: int
    acquired_at_ms: float
    expires_at_ms: float
    lease_ttl_ms: float


@dataclass(frozen=True, slots=True)
class RpcEvent:
    """Structured virtual-time record of one lock or session event."""

    timestamp_ms: float
    worker_id: str
    op: str
    succeeded: bool
    latency_ms: float
    detail: str = ""


class VirtualClock:
    """Deterministic virtual clock supporting monotonic time and per-worker wall-clock skew."""

    def __init__(self, *, worker_skew_ms: Mapping[str, float] | None = None) -> None:
        self._now_ms: float = 0.0
        self._worker_skew_ms: dict[str, float] = dict(worker_skew_ms or {})

    def now_ms(self) -> float:
        return self._now_ms

    def advance(self, delta_ms: float) -> float:
        if delta_ms < 0.0:
            raise ValueError(f"Virtual clock delta must be non-negative, got {delta_ms}")
        self._now_ms += delta_ms
        return self._now_ms

    def advance_to(self, target_ms: float) -> float:
        self._now_ms = max(self._now_ms, target_ms)
        return self._now_ms

    def worker_monotonic_ms(self, _worker_id: str) -> float:
        return self._now_ms

    def worker_wall_clock_ms(self, worker_id: str) -> float:
        return self._now_ms + self._worker_skew_ms.get(worker_id, 0.0)


class SessionMonitor:
    """Tracks held lease handles, in-flight operations, and worker memory usage."""

    def __init__(self) -> None:
        self._held_leases: set[tuple[str, str, int]] = set()
        self._inflight_ops: set[tuple[str, str]] = set()
        self._worker_memory_bytes: dict[str, int] = {}
        self._peak_memory_bytes: int = 0

    def register_lease(self, worker_id: str, resource_id: str, fence_token: int) -> None:
        self._held_leases.add((worker_id, resource_id, fence_token))

    def unregister_lease(self, worker_id: str, resource_id: str, fence_token: int | None = None) -> None:
        if fence_token is not None:
            self._held_leases.discard((worker_id, resource_id, fence_token))
            return
        self._held_leases = {
            entry for entry in self._held_leases if not (entry[0] == worker_id and entry[1] == resource_id)
        }

    def begin_inflight(self, worker_id: str, job_id: str) -> None:
        self._inflight_ops.add((worker_id, job_id))

    def end_inflight(self, worker_id: str, job_id: str) -> None:
        self._inflight_ops.discard((worker_id, job_id))

    def alloc_memory(self, worker_id: str, num_bytes: int) -> None:
        if num_bytes < 0:
            raise ValueError(f"Memory allocation must be non-negative, got {num_bytes}")
        updated = self._worker_memory_bytes.get(worker_id, 0) + num_bytes
        self._worker_memory_bytes[worker_id] = updated
        total = sum(self._worker_memory_bytes.values())
        self._peak_memory_bytes = max(self._peak_memory_bytes, total)

    def free_memory(self, worker_id: str, num_bytes: int) -> None:
        if num_bytes < 0:
            raise ValueError(f"Memory free must be non-negative, got {num_bytes}")
        current = self._worker_memory_bytes.get(worker_id, 0)
        self._worker_memory_bytes[worker_id] = max(0, current - num_bytes)

    def reset_process_state(self) -> None:
        """Clear volatile RAM and live process handles on abrupt restart while keeping peak metrics."""
        self._held_leases.clear()
        self._inflight_ops.clear()
        self._worker_memory_bytes.clear()

    @property
    def zombie_held_leases(self) -> int:
        return len(self._held_leases)

    @property
    def dangling_inflight_ops(self) -> int:
        return len(self._inflight_ops)

    @property
    def peak_memory_bytes(self) -> int:
        return self._peak_memory_bytes


class LockTransport:
    """Virtual-clock RPC transport tracking latency, partitions, churn, and tight retry loops."""

    tight_retry_gap_ms: float = 60.0
    tight_retry_burst_threshold: int = 6

    def __init__(
        self,
        clock: VirtualClock,
        *,
        base_rtt_ms: float = 20.0,
        sessions: SessionMonitor | None = None,
    ) -> None:
        self.clock = clock
        self.base_rtt_ms = base_rtt_ms
        self.sessions = sessions if sessions is not None else SessionMonitor()
        self._jitter_rtt_ms: float | None = None
        self._partitioned_workers: set[str] = set()
        self._total_lock_rpcs: int = 0
        self._unbounded_retries: int = 0
        self._spurious_evictions: int = 0
        self._events: list[RpcEvent] = []
        self._last_failed_rpc_ms: dict[str, float] = {}
        self._tight_retry_streak: dict[str, int] = {}

    def link_rtt_ms(self) -> float:
        return self._jitter_rtt_ms if self._jitter_rtt_ms is not None else self.base_rtt_ms

    def set_jitter_rtt(self, rtt_ms: float | None) -> None:
        self._jitter_rtt_ms = rtt_ms

    def partition_worker(self, worker_id: str) -> None:
        self._partitioned_workers.add(worker_id)

    def heal_worker(self, worker_id: str) -> None:
        self._partitioned_workers.discard(worker_id)

    def is_partitioned(self, worker_id: str) -> bool:
        return worker_id in self._partitioned_workers

    def charge_lock_rpc(
        self,
        worker_id: str,
        op: str,
        *,
        rpc_count: int = 1,
        advance_clock: bool = True,
    ) -> float:
        latency_ms = self.link_rtt_ms()
        self._total_lock_rpcs += max(1, rpc_count)
        if advance_clock:
            self.clock.advance(latency_ms)
        if worker_id in self._partitioned_workers:
            self.record_lock_result(worker_id, op, succeeded=False, latency_ms=latency_ms, detail="partitioned")
            raise NetworkPartitionError(f"Worker {worker_id} is partitioned from the lock service during {op}")
        return latency_ms

    def record_lock_result(
        self,
        worker_id: str,
        op: str,
        *,
        succeeded: bool,
        latency_ms: float,
        detail: str = "",
    ) -> None:
        now_ms = self.clock.now_ms()
        if succeeded:
            self._tight_retry_streak[worker_id] = 0
            self._last_failed_rpc_ms.pop(worker_id, None)
        else:
            prev_ms = self._last_failed_rpc_ms.get(worker_id)
            if prev_ms is not None and (now_ms - prev_ms) <= (self.tight_retry_gap_ms + latency_ms):
                streak = self._tight_retry_streak.get(worker_id, 1) + 1
                self._tight_retry_streak[worker_id] = streak
                if streak == self.tight_retry_burst_threshold:
                    self._unbounded_retries += 1
            else:
                self._tight_retry_streak[worker_id] = 1
            self._last_failed_rpc_ms[worker_id] = now_ms
        self._events.append(
            RpcEvent(
                timestamp_ms=round(now_ms, 2),
                worker_id=worker_id,
                op=op,
                succeeded=succeeded,
                latency_ms=round(latency_ms, 2),
                detail=detail,
            )
        )

    def record_spurious_eviction(self, worker_id: str, detail: str = "") -> None:
        self._spurious_evictions += 1
        self._events.append(
            RpcEvent(
                timestamp_ms=round(self.clock.now_ms(), 2),
                worker_id=worker_id,
                op="spurious_eviction",
                succeeded=False,
                latency_ms=round(self.link_rtt_ms(), 2),
                detail=detail,
            )
        )

    def charge_store_rpc(self) -> float:
        return self.link_rtt_ms()

    @property
    def total_lock_rpcs(self) -> int:
        return self._total_lock_rpcs

    @property
    def unbounded_retries(self) -> int:
        return self._unbounded_retries

    @property
    def spurious_evictions(self) -> int:
        return self._spurious_evictions

    def events(self) -> tuple[RpcEvent, ...]:
        return tuple(self._events)
