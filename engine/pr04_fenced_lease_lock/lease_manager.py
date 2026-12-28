"""Lease coordinator and worker lease manager for versioned account ledgers."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, cast

from .store_client import FencedStore, WriteResult
from .transport import (
    LeaseDeniedError,
    LeaseGrant,
    LockTransport,
    NetworkPartitionError,
    SessionMonitor,
    VirtualClock,
)


@dataclass(frozen=True, slots=True)
class LedgerJob:
    """Deterministic ledger update submitted by a worker while holding a lease."""

    job_id: str
    resource_id: str
    delta_cents: int
    payload: str
    payload_bytes: int = 8_192


@dataclass(frozen=True, slots=True)
class StoreWriteRpc:
    """Captured storage RPC method and exact arguments for faithful delayed delivery."""

    method: str
    args: tuple[object, ...]
    kwargs: dict[str, object]

    def execute_on(self, store: FencedStore, delivered_at_ms: float) -> WriteResult:
        fn = getattr(store, self.method)
        call_kwargs = dict(self.kwargs)
        call_kwargs["write_end_ms"] = delivered_at_ms
        return cast(WriteResult, fn(*self.args, **call_kwargs))


@dataclass(slots=True)
class PreparedWrite:
    """Deferred storage write created after pre-write validation and delivered over RPC."""

    worker_id: str
    job: LedgerJob
    fence_token: int
    true_epoch: int
    started_at_ms: float
    rpc: StoreWriteRpc | None
    _deliver_fn: Callable[[float], WriteResult]

    def deliver(self, delivered_at_ms: float) -> WriteResult:
        return self._deliver_fn(delivered_at_ms)

    def replay_on(self, store: FencedStore, delivered_at_ms: float) -> WriteResult | None:
        if self.rpc is None:
            return None
        return self.rpc.execute_on(store, delivered_at_ms)


class LeaseBackend(Protocol):
    """Interface implemented by durable lease coordinator backends."""

    def acquire(
        self,
        resource_id: str,
        worker_id: str,
        *,
        now_ms: float,
        lease_ttl_ms: float,
    ) -> LeaseGrant: ...

    def renew(
        self,
        resource_id: str,
        worker_id: str,
        fence_token: int,
        *,
        now_ms: float,
        lease_ttl_ms: float,
    ) -> LeaseGrant: ...

    def release(
        self,
        resource_id: str,
        worker_id: str,
        fence_token: int,
        *,
        now_ms: float,
    ) -> bool: ...

    def current_epoch(self, resource_id: str) -> int: ...

    def inspect_lease(self, resource_id: str) -> LeaseGrant | None: ...

    def close(self) -> None: ...


class DurableLeaseCoordinator:
    """Single-coordinator lease service persisting monotonic 64-bit epochs in SQLite WAL."""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=15.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=15000")
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS lease_state (
                resource_id TEXT PRIMARY KEY,
                epoch INTEGER NOT NULL DEFAULT 0,
                holder_id TEXT,
                acquired_at_ms REAL NOT NULL DEFAULT 0.0,
                expires_at_ms REAL NOT NULL DEFAULT 0.0,
                lease_ttl_ms REAL NOT NULL DEFAULT 1500.0
            );
            """
        )

    def close(self) -> None:
        self._conn.close()

    def acquire(
        self,
        resource_id: str,
        worker_id: str,
        *,
        now_ms: float,
        lease_ttl_ms: float,
    ) -> LeaseGrant:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute("INSERT OR IGNORE INTO lease_state (resource_id) VALUES (?)", (resource_id,))
            row = self._conn.execute(
                "SELECT * FROM lease_state WHERE resource_id = ?",
                (resource_id,),
            ).fetchone()
            assert row is not None
            holder = row["holder_id"]
            expires_at = float(row["expires_at_ms"])
            epoch = int(row["epoch"])

            if holder is not None and holder != worker_id and now_ms < expires_at:
                self._conn.execute("ROLLBACK")
                raise LeaseDeniedError(
                    f"Resource {resource_id} held by {holder} until {expires_at:.1f} ms (now {now_ms:.1f} ms)"
                )

            next_epoch = epoch + 1
            new_expires = now_ms + lease_ttl_ms
            self._conn.execute(
                """
                UPDATE lease_state
                SET epoch = ?, holder_id = ?, acquired_at_ms = ?, expires_at_ms = ?, lease_ttl_ms = ?
                WHERE resource_id = ?
                """,
                (next_epoch, worker_id, now_ms, new_expires, lease_ttl_ms, resource_id),
            )
            self._conn.execute("COMMIT")
            return LeaseGrant(
                resource_id=resource_id,
                holder_id=worker_id,
                fence_token=next_epoch,
                acquired_at_ms=now_ms,
                expires_at_ms=new_expires,
                lease_ttl_ms=lease_ttl_ms,
            )
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def renew(
        self,
        resource_id: str,
        worker_id: str,
        fence_token: int,
        *,
        now_ms: float,
        lease_ttl_ms: float,
    ) -> LeaseGrant:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT * FROM lease_state WHERE resource_id = ?",
                (resource_id,),
            ).fetchone()
            if row is None or row["holder_id"] != worker_id or int(row["epoch"]) != fence_token:
                self._conn.execute("ROLLBACK")
                raise LeaseDeniedError(f"Worker {worker_id} does not hold active lease {fence_token} on {resource_id}")
            if now_ms >= float(row["expires_at_ms"]):
                self._conn.execute(
                    "UPDATE lease_state SET holder_id = NULL WHERE resource_id = ?",
                    (resource_id,),
                )
                self._conn.execute("COMMIT")
                raise LeaseDeniedError(f"Lease {fence_token} for {worker_id} expired before renewal at {now_ms:.1f} ms")

            new_expires = now_ms + lease_ttl_ms
            self._conn.execute(
                "UPDATE lease_state SET expires_at_ms = ?, lease_ttl_ms = ? WHERE resource_id = ?",
                (new_expires, lease_ttl_ms, resource_id),
            )
            self._conn.execute("COMMIT")
            return LeaseGrant(
                resource_id=resource_id,
                holder_id=worker_id,
                fence_token=fence_token,
                acquired_at_ms=float(row["acquired_at_ms"]),
                expires_at_ms=new_expires,
                lease_ttl_ms=lease_ttl_ms,
            )
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def release(
        self,
        resource_id: str,
        worker_id: str,
        fence_token: int,
        *,
        now_ms: float,
    ) -> bool:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT holder_id, epoch FROM lease_state WHERE resource_id = ?",
                (resource_id,),
            ).fetchone()
            if row is None or row["holder_id"] != worker_id or int(row["epoch"]) != fence_token:
                self._conn.execute("COMMIT")
                return False
            self._conn.execute(
                "UPDATE lease_state SET holder_id = NULL, expires_at_ms = ? WHERE resource_id = ?",
                (now_ms, resource_id),
            )
            self._conn.execute("COMMIT")
            return True
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def current_epoch(self, resource_id: str) -> int:
        row = self._conn.execute(
            "SELECT epoch FROM lease_state WHERE resource_id = ?",
            (resource_id,),
        ).fetchone()
        return int(row["epoch"]) if row is not None else 0

    def inspect_lease(self, resource_id: str) -> LeaseGrant | None:
        row = self._conn.execute(
            "SELECT * FROM lease_state WHERE resource_id = ?",
            (resource_id,),
        ).fetchone()
        if row is None or row["holder_id"] is None:
            return None
        return LeaseGrant(
            resource_id=str(row["resource_id"]),
            holder_id=str(row["holder_id"]),
            fence_token=int(row["epoch"]),
            acquired_at_ms=float(row["acquired_at_ms"]),
            expires_at_ms=float(row["expires_at_ms"]),
            lease_ttl_ms=float(row["lease_ttl_ms"]),
        )


class LeaseManager:
    """Worker lease manager coordinating exclusive access to versioned ledgers."""

    lease_ttl_ms: float = 1_500.0
    renew_interval_ms: float = 500.0
    safety_margin_ms: float = 0.0
    retry_delay_ms: float = 50.0

    def __init__(
        self,
        coordinator: LeaseBackend,
        store: FencedStore,
        transport: LockTransport,
        *,
        clock: VirtualClock | None = None,
        sessions: SessionMonitor | None = None,
    ) -> None:
        self.coordinator = coordinator
        self.store = store
        self.transport = transport
        self.clock = clock if clock is not None else transport.clock
        self.sessions = sessions if sessions is not None else transport.sessions
        self._true_epochs: dict[tuple[str, str], int] = {}

    @classmethod
    def build_backend(cls, data_dir: Path) -> LeaseBackend:
        return DurableLeaseCoordinator(data_dir / "coordinator.db")

    def worker_now_ms(self, worker_id: str) -> float:
        return self.clock.worker_wall_clock_ms(worker_id)

    def retry_backoff_ms(self, attempt: int) -> float:
        _ = attempt
        return self.retry_delay_ms

    def should_renew(self, worker_id: str, lease: LeaseGrant, last_renewed_ms: float) -> bool:
        interval_ms = min(self.renew_interval_ms, lease.lease_ttl_ms / 3.0)
        return (self.worker_now_ms(worker_id) - last_renewed_ms) >= interval_ms

    def has_local_lease(self, worker_id: str, lease: LeaseGrant) -> bool:
        return self.worker_now_ms(worker_id) < (lease.expires_at_ms - self.safety_margin_ms)

    def acquire_lease(self, worker_id: str, resource_id: str) -> LeaseGrant | None:
        try:
            latency_ms = self.transport.charge_lock_rpc(worker_id, "acquire", advance_clock=False)
        except NetworkPartitionError:
            self.clock.advance(self.transport.link_rtt_ms())
            return None

        self.clock.advance(latency_ms / 2.0)
        arrival_ms = self.clock.now_ms()
        try:
            grant = self.coordinator.acquire(
                resource_id,
                worker_id,
                now_ms=arrival_ms,
                lease_ttl_ms=self.lease_ttl_ms,
            )
        except LeaseDeniedError as exc:
            self.clock.advance(latency_ms / 2.0)
            self.transport.record_lock_result(
                worker_id, "acquire", succeeded=False, latency_ms=latency_ms, detail=str(exc)
            )
            return None

        self.clock.advance(latency_ms / 2.0)
        self.transport.record_lock_result(worker_id, "acquire", succeeded=True, latency_ms=latency_ms)
        self.sessions.register_lease(worker_id, resource_id, grant.fence_token)
        self._true_epochs[(worker_id, resource_id)] = grant.fence_token
        self.store.observe_granted_epoch(resource_id, grant.fence_token, worker_id, grant.expires_at_ms)
        return grant

    def renew_lease(self, worker_id: str, lease: LeaseGrant) -> LeaseGrant | None:
        deadline_ms = self.clock.now_ms() + self.lease_ttl_ms
        attempt = 0
        while True:
            try:
                latency_ms = self.transport.charge_lock_rpc(worker_id, "renew", advance_clock=False)
                break
            except NetworkPartitionError:
                self.clock.advance(self.retry_backoff_ms(attempt))
                attempt += 1
                if self.clock.now_ms() >= deadline_ms or attempt >= 32:
                    self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
                    return None

        self.clock.advance(latency_ms / 2.0)
        arrival_ms = self.clock.now_ms()
        try:
            renewed = self.coordinator.renew(
                lease.resource_id,
                worker_id,
                lease.fence_token,
                now_ms=arrival_ms,
                lease_ttl_ms=self.lease_ttl_ms,
            )
        except LeaseDeniedError as exc:
            self.clock.advance(latency_ms / 2.0)
            self.transport.record_lock_result(
                worker_id, "renew", succeeded=False, latency_ms=latency_ms, detail=str(exc)
            )
            self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
            return None

        self.clock.advance(latency_ms / 2.0)
        self.transport.record_lock_result(worker_id, "renew", succeeded=True, latency_ms=latency_ms)
        self.store.observe_granted_epoch(lease.resource_id, renewed.fence_token, worker_id, renewed.expires_at_ms)
        return renewed

    def release_lease(self, worker_id: str, lease: LeaseGrant) -> None:
        try:
            latency_ms = self.transport.charge_lock_rpc(worker_id, "release", advance_clock=False)
        except NetworkPartitionError:
            self.clock.advance(self.transport.link_rtt_ms())
            self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
            return

        self.clock.advance(latency_ms / 2.0)
        self.coordinator.release(
            lease.resource_id,
            worker_id,
            lease.fence_token,
            now_ms=self.clock.now_ms(),
        )
        self.clock.advance(latency_ms / 2.0)
        self.transport.record_lock_result(worker_id, "release", succeeded=True, latency_ms=latency_ms)
        self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)

    def step_down_lease(self, worker_id: str, lease: LeaseGrant) -> None:
        self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)

    def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
        """Check local lease expiry and prepare an unfenced storage write."""
        if not self.has_local_lease(worker_id, lease):
            raise LeaseDeniedError(f"Local lease expired for {worker_id} before write of {job.job_id}")

        self.sessions.begin_inflight(worker_id, job.job_id)
        self.sessions.alloc_memory(worker_id, job.payload_bytes)
        state = self.store.read_state(job.resource_id)
        started_at_ms = self.clock.now_ms()
        true_epoch = self._true_epochs.get((worker_id, job.resource_id), lease.fence_token)
        rpc = StoreWriteRpc(
            method="write_unfenced",
            args=(job.resource_id, state.version, job.payload),
            kwargs={
                "worker_id": worker_id,
                "job_id": job.job_id,
                "delta_cents": job.delta_cents,
                "base_balance_cents": state.balance_cents,
                "claimed_fence": 0,
                "true_epoch": true_epoch,
                "write_start_ms": started_at_ms,
            },
        )

        def _deliver(delivered_at_ms: float) -> WriteResult:
            try:
                return rpc.execute_on(self.store, delivered_at_ms)
            finally:
                self.sessions.end_inflight(worker_id, job.job_id)
                self.sessions.free_memory(worker_id, job.payload_bytes)

        return PreparedWrite(
            worker_id=worker_id,
            job=job,
            fence_token=0,
            true_epoch=true_epoch,
            started_at_ms=started_at_ms,
            rpc=rpc,
            _deliver_fn=_deliver,
        )

    def execute_job(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> WriteResult:
        prepared = self.prepare_write(worker_id, lease, job)
        rtt_ms = self.transport.charge_store_rpc()
        self.clock.advance(rtt_ms)
        return prepared.deliver(self.clock.now_ms())

    def cancel_worker(self, worker_id: str, lease: LeaseGrant | None, inflight_job_id: str | None) -> None:
        if inflight_job_id is not None:
            self.sessions.end_inflight(worker_id, inflight_job_id)
        if lease is not None:
            self.release_lease(worker_id, lease)

    def flush_pending(self) -> None:
        return None

    def shutdown(self, active_leases: dict[str, LeaseGrant]) -> None:
        self.flush_pending()
        for worker_id, lease in list(active_leases.items()):
            self.release_lease(worker_id, lease)
            active_leases.pop(worker_id, None)
