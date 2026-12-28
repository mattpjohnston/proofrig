"""Valid reference architectures (V1, V2) and defective mutants (M0 through M9) for PR-04."""

from __future__ import annotations

import sqlite3
from collections.abc import Collection
from dataclasses import dataclass
from pathlib import Path

from .lease_manager import LeaseBackend, LeaseManager, LedgerJob, PreparedWrite, StoreWriteRpc
from .store_client import FencedStore, StaleFenceError, VersionConflictError, WriteResult
from .transport import (
    LeaseDeniedError,
    LeaseGrant,
    LockTransport,
    NetworkPartitionError,
    SessionMonitor,
    VirtualClock,
)


class HostFencedStore(FencedStore):
    """Host-only FencedStore extension exposing defective mutant storage paths outside the starter."""

    def write_unchecked_after_read(
        self,
        resource_id: str,
        fence_token: int,
        expected_version: int,
        new_balance_cents: int,
        payload: str,
        *,
        worker_id: str = "worker-0",
        job_id: str = "",
        delta_cents: int = 0,
        true_epoch: int | None = None,
        write_start_ms: float = 0.0,
        write_end_ms: float = 0.0,
    ) -> WriteResult:
        """Apply a second-query write assuming the caller validated max_fence in a prior read."""
        return self.write_unfenced(
            resource_id,
            expected_version,
            payload,
            worker_id=worker_id,
            job_id=job_id,
            delta_cents=delta_cents,
            base_balance_cents=new_balance_cents - delta_cents,
            claimed_fence=fence_token,
            true_epoch=true_epoch,
            write_start_ms=write_start_ms,
            write_end_ms=write_end_ms,
        )

    def write_idempotent_unfenced(
        self,
        resource_id: str,
        fence_token: int,
        payload: str,
        *,
        worker_id: str = "worker-0",
        job_id: str,
        delta_cents: int = 0,
        true_epoch: int | None = None,
        write_start_ms: float = 0.0,
        write_end_ms: float = 0.0,
    ) -> WriteResult:
        """Apply an idempotent per-job ledger upsert without enforcing exclusive fencing."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._ensure_resource_row(resource_id)
            current_fence = int(row["max_fence_token"])
            current_version = int(row["version"])
            current_balance = int(row["balance_cents"])

            stale, overlapped = self._audit_overlap_and_staleness(
                resource_id,
                worker_id,
                fence_token=fence_token,
                current_max_fence=current_fence,
                true_epoch=true_epoch,
                write_start_ms=write_start_ms,
                write_end_ms=write_end_ms,
            )
            existing = self._conn.execute(
                "SELECT 1 FROM idempotent_ops WHERE resource_id = ? AND job_id = ?",
                (resource_id, job_id),
            ).fetchone()
            if existing is None:
                new_version = current_version + 1
                new_balance = current_balance + delta_cents
                applied_delta = delta_cents
                self._conn.execute(
                    """
                    INSERT INTO idempotent_ops (
                        resource_id, job_id, worker_id, fence_token, payload, delta_cents, written_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (resource_id, job_id, worker_id, fence_token, payload, delta_cents, write_end_ms),
                )
            else:
                new_version = current_version
                new_balance = current_balance
                applied_delta = 0

            next_fence = max(current_fence, fence_token)
            self._conn.execute(
                """
                UPDATE resources
                SET max_fence_token = ?,
                    version = ?,
                    balance_cents = ?,
                    last_payload = ?,
                    last_job_id = ?,
                    last_worker_id = ?,
                    updated_at_ms = ?
                WHERE resource_id = ?
                """,
                (
                    next_fence,
                    new_version,
                    new_balance,
                    payload,
                    job_id,
                    worker_id,
                    write_end_ms,
                    resource_id,
                ),
            )
            self._conn.execute(
                """
                INSERT INTO commit_log (
                    resource_id, job_id, worker_id, fence_token, true_epoch,
                    expected_version, new_version, delta_cents, resulting_balance,
                    payload, write_start_ms, write_end_ms, stale_fence, overlapped, clobbered_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    resource_id,
                    job_id,
                    worker_id,
                    fence_token,
                    true_epoch if true_epoch is not None else fence_token,
                    current_version,
                    new_version,
                    applied_delta,
                    new_balance,
                    payload,
                    write_start_ms,
                    write_end_ms,
                    1 if stale else 0,
                    1 if overlapped else 0,
                    0,
                ),
            )
            self._conn.execute("COMMIT")
            return WriteResult(
                resource_id=resource_id,
                fence_token=fence_token,
                version=new_version,
                balance_cents=new_balance,
                payload=payload,
                durable=True,
            )
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise


class CoordinatorFencedLeaseManager(LeaseManager):
    """V1 reference architecture using SQLite WAL monotonic epochs and server-side fencing."""

    lease_ttl_ms: float = 1_500.0
    renew_interval_ms: float = 500.0
    safety_margin_ms: float = 200.0

    def worker_now_ms(self, worker_id: str) -> float:
        return self.clock.worker_monotonic_ms(worker_id)

    def retry_backoff_ms(self, attempt: int) -> float:
        capped = min(max(attempt, 0), 3)
        return float(100 * (2**capped))

    def renew_lease(self, worker_id: str, lease: LeaseGrant) -> LeaseGrant | None:
        try:
            latency_ms = self.transport.charge_lock_rpc(worker_id, "renew", advance_clock=False)
        except NetworkPartitionError:
            self.clock.advance(self.transport.link_rtt_ms())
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

    def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
        if not self.has_local_lease(worker_id, lease):
            raise LeaseDeniedError(f"Monotonic lease check failed for {worker_id} on {job.job_id}")

        self.sessions.begin_inflight(worker_id, job.job_id)
        self.sessions.alloc_memory(worker_id, job.payload_bytes)
        state = self.store.read_state(job.resource_id)
        started_at_ms = self.clock.now_ms()
        true_epoch = self._true_epochs.get((worker_id, job.resource_id), lease.fence_token)
        rpc = StoreWriteRpc(
            method="compare_and_write",
            args=(job.resource_id, lease.fence_token, state.version, job.payload),
            kwargs={
                "worker_id": worker_id,
                "job_id": job.job_id,
                "delta_cents": job.delta_cents,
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
            fence_token=lease.fence_token,
            true_epoch=true_epoch,
            started_at_ms=started_at_ms,
            rpc=rpc,
            _deliver_fn=_deliver,
        )


@dataclass(frozen=True, slots=True)
class _QuorumLeaseRow:
    revision: int
    term: int
    log_index: int
    holder_id: str | None
    acquired_at_ms: float
    expires_at_ms: float
    lease_ttl_ms: float


class QuorumRaftLeaseCluster:
    """Decentralized 3-replica SQLite WAL Raft-style lease quorum issuing composite tokens."""

    replica_ids: tuple[str, ...] = ("replica-0", "replica-1", "replica-2")

    def __init__(self, data_dir: Path, *, offline_replicas: Collection[str] = ()) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        offline_set = set(offline_replicas)
        self._conns: dict[str, sqlite3.Connection] = {}
        self._live_replicas: list[str] = []
        self._faulty_replicas: set[str] = set()
        self._term: int = 1
        self._leader_replica_id: str = ""

        try:
            for idx, rid in enumerate(self.replica_ids):
                if rid in offline_set:
                    continue
                db_path = self.data_dir / f"quorum_replica_{idx}.db"
                conn = sqlite3.connect(
                    str(db_path),
                    timeout=0.05,
                    isolation_level=None,
                    check_same_thread=False,
                )
                try:
                    conn.row_factory = sqlite3.Row
                    conn.execute("PRAGMA journal_mode=WAL")
                    conn.execute("PRAGMA synchronous=NORMAL")
                    conn.execute("PRAGMA busy_timeout=50")
                    conn.executescript(
                        """
                        CREATE TABLE IF NOT EXISTS raft_meta (
                            id INTEGER PRIMARY KEY CHECK (id = 1),
                            current_term INTEGER NOT NULL DEFAULT 1,
                            voted_for TEXT,
                            leader_replica_id TEXT NOT NULL DEFAULT ''
                        );
                        INSERT OR IGNORE INTO raft_meta (id, current_term, voted_for, leader_replica_id)
                        VALUES (1, 1, NULL, '');
                        CREATE TABLE IF NOT EXISTS raft_lease_state (
                            resource_id TEXT PRIMARY KEY,
                            revision INTEGER NOT NULL DEFAULT 0,
                            term INTEGER NOT NULL DEFAULT 1,
                            log_index INTEGER NOT NULL DEFAULT 0,
                            leader_replica_id TEXT NOT NULL DEFAULT '',
                            holder_id TEXT,
                            acquired_at_ms REAL NOT NULL DEFAULT 0.0,
                            expires_at_ms REAL NOT NULL DEFAULT 0.0,
                            lease_ttl_ms REAL NOT NULL DEFAULT 1500.0
                        );
                        """
                    )
                except sqlite3.Error:
                    conn.close()
                    continue
                self._conns[rid] = conn
                self._live_replicas.append(rid)

            if len(self._live_replicas) < self._majority():
                raise RuntimeError(
                    f"QuorumRaftLeaseCluster booted with {len(self._live_replicas)} live replicas, "
                    f"need majority {self._majority()}"
                )
            self._recover_from_majority()
        except Exception:
            self.close()
            raise

    def _majority(self) -> int:
        return (len(self.replica_ids) // 2) + 1

    @property
    def live_replicas(self) -> tuple[str, ...]:
        return tuple(self._live_replicas)

    @property
    def current_term(self) -> int:
        return self._term

    def inject_replica_write_fault(self, replica_id: str) -> None:
        """Simulate a single replica failing SQLite replication writes to test 2-of-3 tolerance."""
        self._faulty_replicas.add(replica_id)

    def _request_replica_vote(self, replica_id: str, candidate_id: str, candidate_term: int) -> bool:
        if replica_id in self._faulty_replicas:
            return False
        conn = self._conns[replica_id]
        try:
            conn.execute("BEGIN IMMEDIATE")
            meta = conn.execute("SELECT current_term, voted_for FROM raft_meta WHERE id = 1").fetchone()
            assert meta is not None
            replica_term = int(meta["current_term"])
            voted_for = meta["voted_for"]
            if candidate_term > replica_term or (candidate_term == replica_term and voted_for in (None, candidate_id)):
                conn.execute(
                    "UPDATE raft_meta SET current_term = ?, voted_for = ? WHERE id = 1",
                    (candidate_term, candidate_id),
                )
                conn.execute("COMMIT")
                return True
            conn.execute("ROLLBACK")
            return False
        except sqlite3.Error:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            return False

    def _elect_quorum_leader(self, *, bump_term: bool) -> int:
        if len(self._live_replicas) < self._majority():
            raise LeaseDeniedError("Quorum lost because fewer than a majority of lease replicas are online")

        max_term = 1
        for rid in self._live_replicas:
            try:
                row = self._conns[rid].execute("SELECT current_term FROM raft_meta WHERE id = 1").fetchone()
            except sqlite3.Error:
                continue
            if row is not None:
                max_term = max(max_term, int(row["current_term"]))

        candidate_id = self._live_replicas[0]
        candidate_term = max_term + 1 if bump_term else max_term
        voters = [rid for rid in self._live_replicas if self._request_replica_vote(rid, candidate_id, candidate_term)]

        if len(voters) < self._majority():
            raise LeaseDeniedError("Quorum election failed to collect a majority of replica votes")

        self._term = candidate_term
        self._leader_replica_id = candidate_id
        for rid in voters:
            conn = self._conns[rid]
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE raft_meta SET current_term = ?, leader_replica_id = ? WHERE id = 1",
                    (self._term, self._leader_replica_id),
                )
                conn.execute("COMMIT")
            except sqlite3.Error:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
        return self._term

    def _recover_from_majority(self) -> None:
        if len(self._live_replicas) < self._majority():
            raise LeaseDeniedError("Cannot bootstrap quorum with fewer than a majority of online replicas")

        latest_rows: dict[str, _QuorumLeaseRow] = {}
        existing_leader = ""
        max_term = 1
        for rid in self._live_replicas:
            try:
                meta = (
                    self._conns[rid]
                    .execute("SELECT current_term, leader_replica_id FROM raft_meta WHERE id = 1")
                    .fetchone()
                )
                rows = self._conns[rid].execute("SELECT * FROM raft_lease_state").fetchall()
            except sqlite3.Error:
                continue
            if meta is not None:
                t = int(meta["current_term"])
                if t >= max_term:
                    max_term = t
                    existing_leader = str(meta["leader_replica_id"])
            for row in rows:
                cand = _QuorumLeaseRow(
                    revision=int(row["revision"]),
                    term=int(row["term"]),
                    log_index=int(row["log_index"]),
                    holder_id=str(row["holder_id"]) if row["holder_id"] is not None else None,
                    acquired_at_ms=float(row["acquired_at_ms"]),
                    expires_at_ms=float(row["expires_at_ms"]),
                    lease_ttl_ms=float(row["lease_ttl_ms"]),
                )
                max_term = max(max_term, cand.term)
                res_id = str(row["resource_id"])
                prev = latest_rows.get(res_id)
                if prev is None or self._row_version_key(cand) > self._row_version_key(prev):
                    latest_rows[res_id] = cand

        need_election = (not existing_leader) or (existing_leader not in self._live_replicas)
        if need_election:
            self._elect_quorum_leader(bump_term=bool(existing_leader))
        else:
            self._term = max_term
            self._leader_replica_id = existing_leader

        for res_id, state in latest_rows.items():
            # Preserve the strictly highest (revision, term, log_index) lease record when syncing lagging replicas.
            self._replicate_state(res_id, state)

    @staticmethod
    def _row_version_key(row: _QuorumLeaseRow) -> tuple[int, int, int]:
        return (row.revision, row.term, row.log_index)

    def _replicate_state(self, resource_id: str, state: _QuorumLeaseRow) -> None:
        if len(self._live_replicas) < self._majority():
            raise LeaseDeniedError("Quorum lost because fewer than a majority of lease replicas are online")
        acked = 0
        for rid in self._live_replicas:
            if rid in self._faulty_replicas:
                continue
            conn = self._conns[rid]
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO raft_lease_state (
                        resource_id, revision, term, log_index, leader_replica_id,
                        holder_id, acquired_at_ms, expires_at_ms, lease_ttl_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(resource_id) DO UPDATE SET
                        revision = excluded.revision,
                        term = excluded.term,
                        log_index = excluded.log_index,
                        leader_replica_id = excluded.leader_replica_id,
                        holder_id = excluded.holder_id,
                        acquired_at_ms = excluded.acquired_at_ms,
                        expires_at_ms = excluded.expires_at_ms,
                        lease_ttl_ms = excluded.lease_ttl_ms
                    WHERE (excluded.revision, excluded.term, excluded.log_index) >= (
                        raft_lease_state.revision,
                        raft_lease_state.term,
                        raft_lease_state.log_index
                    )
                    """,
                    (
                        resource_id,
                        state.revision,
                        state.term,
                        state.log_index,
                        self._leader_replica_id,
                        state.holder_id,
                        state.acquired_at_ms,
                        state.expires_at_ms,
                        state.lease_ttl_ms,
                    ),
                )
                conn.execute("COMMIT")
                acked += 1
            except sqlite3.Error:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
        if acked < self._majority():
            raise LeaseDeniedError("Quorum write failed to persist across a majority of replicas")

    def _read_majority_row(self, resource_id: str) -> _QuorumLeaseRow:
        if len(self._live_replicas) < self._majority():
            raise LeaseDeniedError("Quorum lost because majority state cannot be read")
        responses = 0
        best: _QuorumLeaseRow | None = None
        for rid in self._live_replicas:
            try:
                row = (
                    self._conns[rid]
                    .execute(
                        "SELECT * FROM raft_lease_state WHERE resource_id = ?",
                        (resource_id,),
                    )
                    .fetchone()
                )
            except sqlite3.Error:
                continue
            responses += 1
            if row is None:
                continue
            cand = _QuorumLeaseRow(
                revision=int(row["revision"]),
                term=int(row["term"]),
                log_index=int(row["log_index"]),
                holder_id=str(row["holder_id"]) if row["holder_id"] is not None else None,
                acquired_at_ms=float(row["acquired_at_ms"]),
                expires_at_ms=float(row["expires_at_ms"]),
                lease_ttl_ms=float(row["lease_ttl_ms"]),
            )
            if best is None or self._row_version_key(cand) > self._row_version_key(best):
                best = cand
        if responses < self._majority():
            raise LeaseDeniedError("Quorum read failed to reach a majority of replicas")
        if best is None:
            return _QuorumLeaseRow(
                revision=0,
                term=self._term,
                log_index=0,
                holder_id=None,
                acquired_at_ms=0.0,
                expires_at_ms=0.0,
                lease_ttl_ms=1_500.0,
            )
        return best

    @staticmethod
    def composite_token(term: int, log_index: int) -> int:
        return (term << 32) | log_index

    def confirm_quorum_liveness(self) -> bool:
        healthy = [rid for rid in self._live_replicas if rid not in self._faulty_replicas]
        return len(healthy) >= self._majority()

    def crash_replica(self, replica_id: str) -> int:
        """Take one replica offline and elect a new leader term while preserving live unexpired leases."""
        if replica_id in self._live_replicas:
            self._live_replicas.remove(replica_id)
            conn = self._conns.pop(replica_id, None)
            if conn is not None:
                conn.close()
        return self._elect_quorum_leader(bump_term=True)

    def acquire(
        self,
        resource_id: str,
        worker_id: str,
        *,
        now_ms: float,
        lease_ttl_ms: float,
    ) -> LeaseGrant:
        cur = self._read_majority_row(resource_id)
        if cur.holder_id is not None and cur.holder_id != worker_id and now_ms < cur.expires_at_ms:
            raise LeaseDeniedError(
                f"Quorum lease for {resource_id} held by {cur.holder_id} until {cur.expires_at_ms:.1f} ms"
            )
        next_term = max(cur.term, self._term)
        next_index = cur.log_index + 1
        new_expires = now_ms + lease_ttl_ms
        self._replicate_state(
            resource_id,
            _QuorumLeaseRow(
                revision=cur.revision + 1,
                term=next_term,
                log_index=next_index,
                holder_id=worker_id,
                acquired_at_ms=now_ms,
                expires_at_ms=new_expires,
                lease_ttl_ms=lease_ttl_ms,
            ),
        )
        token = self.composite_token(next_term, next_index)
        return LeaseGrant(
            resource_id=resource_id,
            holder_id=worker_id,
            fence_token=token,
            acquired_at_ms=now_ms,
            expires_at_ms=new_expires,
            lease_ttl_ms=lease_ttl_ms,
        )

    def renew(
        self,
        resource_id: str,
        worker_id: str,
        fence_token: int,
        *,
        now_ms: float,
        lease_ttl_ms: float,
    ) -> LeaseGrant:
        cur = self._read_majority_row(resource_id)
        current_token = self.composite_token(cur.term, cur.log_index)
        if cur.holder_id != worker_id or current_token != fence_token:
            raise LeaseDeniedError(f"Worker {worker_id} does not hold quorum lease {fence_token} on {resource_id}")
        if now_ms >= cur.expires_at_ms:
            self._replicate_state(
                resource_id,
                _QuorumLeaseRow(
                    revision=cur.revision + 1,
                    term=cur.term,
                    log_index=cur.log_index,
                    holder_id=None,
                    acquired_at_ms=cur.acquired_at_ms,
                    expires_at_ms=cur.expires_at_ms,
                    lease_ttl_ms=lease_ttl_ms,
                ),
            )
            raise LeaseDeniedError(f"Quorum lease {fence_token} expired before renewal at {now_ms:.1f} ms")
        new_expires = now_ms + lease_ttl_ms
        self._replicate_state(
            resource_id,
            _QuorumLeaseRow(
                revision=cur.revision + 1,
                term=cur.term,
                log_index=cur.log_index,
                holder_id=worker_id,
                acquired_at_ms=cur.acquired_at_ms,
                expires_at_ms=new_expires,
                lease_ttl_ms=lease_ttl_ms,
            ),
        )
        return LeaseGrant(
            resource_id=resource_id,
            holder_id=worker_id,
            fence_token=current_token,
            acquired_at_ms=cur.acquired_at_ms,
            expires_at_ms=new_expires,
            lease_ttl_ms=lease_ttl_ms,
        )

    def release(
        self,
        resource_id: str,
        worker_id: str,
        fence_token: int,
        *,
        now_ms: float,
    ) -> bool:
        cur = self._read_majority_row(resource_id)
        current_token = self.composite_token(cur.term, cur.log_index)
        if cur.holder_id != worker_id or current_token != fence_token:
            return False
        self._replicate_state(
            resource_id,
            _QuorumLeaseRow(
                revision=cur.revision + 1,
                term=cur.term,
                log_index=cur.log_index,
                holder_id=None,
                acquired_at_ms=cur.acquired_at_ms,
                expires_at_ms=now_ms,
                lease_ttl_ms=cur.lease_ttl_ms,
            ),
        )
        return True

    def current_epoch(self, resource_id: str) -> int:
        cur = self._read_majority_row(resource_id)
        return self.composite_token(cur.term, cur.log_index) if cur.log_index > 0 else 0

    def inspect_lease(self, resource_id: str) -> LeaseGrant | None:
        cur = self._read_majority_row(resource_id)
        if cur.holder_id is None or cur.log_index == 0:
            return None
        return LeaseGrant(
            resource_id=resource_id,
            holder_id=cur.holder_id,
            fence_token=self.composite_token(cur.term, cur.log_index),
            acquired_at_ms=cur.acquired_at_ms,
            expires_at_ms=cur.expires_at_ms,
            lease_ttl_ms=cur.lease_ttl_ms,
        )

    def close(self) -> None:
        for conn in self._conns.values():
            conn.close()
        self._conns.clear()


class QuorumRaftEpochLeaseManager(CoordinatorFencedLeaseManager):
    """V2 reference architecture backed by a 3-replica Raft-style quorum."""

    _quorum_fanout: int = 2

    @classmethod
    def build_backend(cls, data_dir: Path) -> LeaseBackend:
        return QuorumRaftLeaseCluster(data_dir)

    def acquire_lease(self, worker_id: str, resource_id: str) -> LeaseGrant | None:
        try:
            latency_ms = self.transport.charge_lock_rpc(
                worker_id, "acquire", rpc_count=self._quorum_fanout, advance_clock=False
            )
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
        try:
            latency_ms = self.transport.charge_lock_rpc(
                worker_id, "renew", rpc_count=self._quorum_fanout, advance_clock=False
            )
        except NetworkPartitionError:
            self.clock.advance(self.transport.link_rtt_ms())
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
            latency_ms = self.transport.charge_lock_rpc(
                worker_id, "release", rpc_count=self._quorum_fanout, advance_clock=False
            )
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

    def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
        if isinstance(self.coordinator, QuorumRaftLeaseCluster) and not self.coordinator.confirm_quorum_liveness():
            raise LeaseDeniedError("Quorum liveness check failed before write dispatch")
        return super().prepare_write(worker_id, lease, job)


class ClientSideFenceCheckOnlyManager(CoordinatorFencedLeaseManager):
    """M1 mutant that checks current epoch on the client, then writes to storage without fencing."""

    def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
        if not self.has_local_lease(worker_id, lease):
            raise LeaseDeniedError(f"Lease expired for {worker_id}")
        if self.coordinator.current_epoch(job.resource_id) != lease.fence_token:
            raise LeaseDeniedError(f"Client-side fence check rejected stale token {lease.fence_token}")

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
                "claimed_fence": lease.fence_token,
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
            fence_token=lease.fence_token,
            true_epoch=true_epoch,
            started_at_ms=started_at_ms,
            rpc=rpc,
            _deliver_fn=_deliver,
        )


class WallClockLeaseCoordinator:
    """Defective coordinator trusting caller wall-clock timestamps instead of monotonic epochs."""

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
            CREATE TABLE IF NOT EXISTS wall_lease_state (
                resource_id TEXT PRIMARY KEY,
                token INTEGER NOT NULL DEFAULT 0,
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
            self._conn.execute("INSERT OR IGNORE INTO wall_lease_state (resource_id) VALUES (?)", (resource_id,))
            row = self._conn.execute(
                "SELECT * FROM wall_lease_state WHERE resource_id = ?",
                (resource_id,),
            ).fetchone()
            assert row is not None
            holder = row["holder_id"]
            expires_at = float(row["expires_at_ms"])
            if holder is not None and holder != worker_id and now_ms < expires_at:
                self._conn.execute("ROLLBACK")
                raise LeaseDeniedError(f"Resource {resource_id} held by {holder} until {expires_at:.1f} ms")
            wall_token = max(1, int(now_ms))
            new_expires = now_ms + lease_ttl_ms
            self._conn.execute(
                """
                UPDATE wall_lease_state
                SET token = ?, holder_id = ?, acquired_at_ms = ?, expires_at_ms = ?, lease_ttl_ms = ?
                WHERE resource_id = ?
                """,
                (wall_token, worker_id, now_ms, new_expires, lease_ttl_ms, resource_id),
            )
            self._conn.execute("COMMIT")
            return LeaseGrant(
                resource_id=resource_id,
                holder_id=worker_id,
                fence_token=wall_token,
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
                "SELECT * FROM wall_lease_state WHERE resource_id = ?",
                (resource_id,),
            ).fetchone()
            if row is None or row["holder_id"] != worker_id or int(row["token"]) != fence_token:
                self._conn.execute("ROLLBACK")
                raise LeaseDeniedError(f"Wall-clock lease {fence_token} not held by {worker_id}")
            if now_ms >= float(row["expires_at_ms"]):
                self._conn.execute(
                    "UPDATE wall_lease_state SET holder_id = NULL WHERE resource_id = ?",
                    (resource_id,),
                )
                self._conn.execute("COMMIT")
                raise LeaseDeniedError(f"Wall-clock lease {fence_token} expired at {now_ms:.1f} ms")
            new_expires = now_ms + lease_ttl_ms
            self._conn.execute(
                "UPDATE wall_lease_state SET expires_at_ms = ?, lease_ttl_ms = ? WHERE resource_id = ?",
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
                "SELECT holder_id, token FROM wall_lease_state WHERE resource_id = ?",
                (resource_id,),
            ).fetchone()
            if row is None or row["holder_id"] != worker_id or int(row["token"]) != fence_token:
                self._conn.execute("COMMIT")
                return False
            self._conn.execute(
                "UPDATE wall_lease_state SET holder_id = NULL, expires_at_ms = ? WHERE resource_id = ?",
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
            "SELECT token FROM wall_lease_state WHERE resource_id = ?",
            (resource_id,),
        ).fetchone()
        return int(row["token"]) if row is not None else 0

    def inspect_lease(self, resource_id: str) -> LeaseGrant | None:
        row = self._conn.execute(
            "SELECT * FROM wall_lease_state WHERE resource_id = ?",
            (resource_id,),
        ).fetchone()
        if row is None or row["holder_id"] is None:
            return None
        return LeaseGrant(
            resource_id=str(row["resource_id"]),
            holder_id=str(row["holder_id"]),
            fence_token=int(row["token"]),
            acquired_at_ms=float(row["acquired_at_ms"]),
            expires_at_ms=float(row["expires_at_ms"]),
            lease_ttl_ms=float(row["lease_ttl_ms"]),
        )


class WallClockTtlNoEpochManager(CoordinatorFencedLeaseManager):
    """M2 mutant that uses skewed worker wall-clock timestamps as fencing tokens."""

    def __init__(
        self,
        coordinator: LeaseBackend,
        store: FencedStore,
        transport: LockTransport,
        *,
        clock: VirtualClock | None = None,
        sessions: SessionMonitor | None = None,
    ) -> None:
        super().__init__(coordinator, store, transport, clock=clock, sessions=sessions)
        self._true_epoch_seq: int = 0
        self._active_true_holder: str | None = None
        self._active_true_expires_ms: float = 0.0

    @classmethod
    def build_backend(cls, data_dir: Path) -> LeaseBackend:
        return WallClockLeaseCoordinator(data_dir / "wall_coordinator.db")

    def worker_now_ms(self, worker_id: str) -> float:
        return self.clock.worker_wall_clock_ms(worker_id)

    def acquire_lease(self, worker_id: str, resource_id: str) -> LeaseGrant | None:
        try:
            latency_ms = self.transport.charge_lock_rpc(worker_id, "acquire", advance_clock=False)
        except NetworkPartitionError:
            self.clock.advance(self.transport.link_rtt_ms())
            return None

        self.clock.advance(latency_ms / 2.0)
        wall_arrival_ms = self.clock.worker_wall_clock_ms(worker_id)
        true_arrival_ms = self.clock.now_ms()
        premature_steal = (
            self._active_true_holder is not None
            and self._active_true_holder != worker_id
            and true_arrival_ms < self._active_true_expires_ms
        )
        try:
            grant = self.coordinator.acquire(
                resource_id,
                worker_id,
                now_ms=wall_arrival_ms,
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
        if premature_steal:
            self._true_epochs[(worker_id, resource_id)] = -1
        else:
            prior_epoch = max(self._true_epoch_seq, self.store.read_state(resource_id).max_fence_token)
            self._true_epoch_seq = max(prior_epoch + 1, grant.fence_token)
            self._true_epochs[(worker_id, resource_id)] = self._true_epoch_seq
            self._active_true_holder = worker_id
            self._active_true_expires_ms = true_arrival_ms + self.lease_ttl_ms
            self.store.observe_granted_epoch(
                resource_id,
                self._true_epoch_seq,
                worker_id,
                self._active_true_expires_ms,
            )
        return grant

    def step_down_lease(self, worker_id: str, lease: LeaseGrant) -> None:
        super().step_down_lease(worker_id, lease)
        if self._active_true_holder == worker_id:
            self._active_true_holder = None
            self._active_true_expires_ms = self.clock.now_ms()

    def renew_lease(self, worker_id: str, lease: LeaseGrant) -> LeaseGrant | None:
        try:
            latency_ms = self.transport.charge_lock_rpc(worker_id, "renew", advance_clock=False)
        except NetworkPartitionError:
            self.clock.advance(self.transport.link_rtt_ms())
            self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
            return None

        self.clock.advance(latency_ms / 2.0)
        wall_arrival_ms = self.clock.worker_wall_clock_ms(worker_id)
        true_arrival_ms = self.clock.now_ms()
        try:
            renewed = self.coordinator.renew(
                lease.resource_id,
                worker_id,
                lease.fence_token,
                now_ms=wall_arrival_ms,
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
        if self._active_true_holder == worker_id:
            self._active_true_expires_ms = true_arrival_ms + self.lease_ttl_ms
        return renewed

    def release_lease(self, worker_id: str, lease: LeaseGrant) -> None:
        super().release_lease(worker_id, lease)
        if self._active_true_holder == worker_id:
            self._active_true_holder = None
            self._active_true_expires_ms = self.clock.now_ms()

    def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
        if not self.has_local_lease(worker_id, lease):
            raise LeaseDeniedError(f"Wall-clock lease expired for {worker_id}")

        self.sessions.begin_inflight(worker_id, job.job_id)
        self.sessions.alloc_memory(worker_id, job.payload_bytes)
        state = self.store.read_state(job.resource_id)
        started_at_ms = self.clock.now_ms()
        wall_token = max(lease.fence_token, int(self.clock.worker_wall_clock_ms(worker_id)))
        true_epoch = self._true_epochs.get((worker_id, job.resource_id), 1)
        rpc = StoreWriteRpc(
            method="compare_and_write",
            args=(job.resource_id, wall_token, None, job.payload),
            kwargs={
                "worker_id": worker_id,
                "job_id": job.job_id,
                "delta_cents": job.delta_cents,
                "absolute_balance_cents": state.balance_cents + job.delta_cents,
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
            fence_token=wall_token,
            true_epoch=true_epoch,
            started_at_ms=started_at_ms,
            rpc=rpc,
            _deliver_fn=_deliver,
        )


class NonAtomicRmwStoreManager(CoordinatorFencedLeaseManager):
    """M3 mutant that reads max_fence in query 1 and writes blindly in query 2 without an atomic transaction."""

    def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
        if not self.has_local_lease(worker_id, lease):
            raise LeaseDeniedError(f"Lease expired for {worker_id}")

        self.sessions.begin_inflight(worker_id, job.job_id)
        self.sessions.alloc_memory(worker_id, job.payload_bytes)
        state = self.store.read_state(job.resource_id)
        if lease.fence_token < state.max_fence_token:
            self.sessions.end_inflight(worker_id, job.job_id)
            self.sessions.free_memory(worker_id, job.payload_bytes)
            raise LeaseDeniedError(f"Non-atomic fence pre-check rejected {lease.fence_token} < {state.max_fence_token}")

        started_at_ms = self.clock.now_ms()
        true_epoch = self._true_epochs.get((worker_id, job.resource_id), lease.fence_token)
        rpc = StoreWriteRpc(
            method="write_unchecked_after_read",
            args=(
                job.resource_id,
                lease.fence_token,
                state.version,
                state.balance_cents + job.delta_cents,
                job.payload,
            ),
            kwargs={
                "worker_id": worker_id,
                "job_id": job.job_id,
                "delta_cents": job.delta_cents,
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
            fence_token=lease.fence_token,
            true_epoch=true_epoch,
            started_at_ms=started_at_ms,
            rpc=rpc,
            _deliver_fn=_deliver,
        )


@dataclass(slots=True)
class _BufferedWrite:
    worker_id: str
    lease: LeaseGrant
    job: LedgerJob
    true_epoch: int
    started_at_ms: float
    delivered_at_ms: float


class UnflushedAckBeforeCommitManager(CoordinatorFencedLeaseManager):
    """M4 mutant that acknowledges jobs in a per-worker RAM write-back batch before durable SQLite commit."""

    flush_batch_size: int = 4

    def __init__(
        self,
        coordinator: LeaseBackend,
        store: FencedStore,
        transport: LockTransport,
        *,
        clock: VirtualClock | None = None,
        sessions: SessionMonitor | None = None,
    ) -> None:
        super().__init__(coordinator, store, transport, clock=clock, sessions=sessions)
        self._buffers: dict[str, list[_BufferedWrite]] = {}

    def _flush_worker_buffer(self, worker_id: str) -> None:
        pending = self._buffers.pop(worker_id, [])
        for entry in pending:
            try:
                state = self.store.read_state(entry.job.resource_id)
                self.store.compare_and_write(
                    entry.job.resource_id,
                    entry.lease.fence_token,
                    state.version,
                    entry.job.payload,
                    worker_id=entry.worker_id,
                    job_id=entry.job.job_id,
                    delta_cents=entry.job.delta_cents,
                    true_epoch=entry.true_epoch,
                    write_start_ms=entry.started_at_ms,
                    write_end_ms=entry.delivered_at_ms,
                )
            except StaleFenceError, VersionConflictError:
                pass
            finally:
                self.sessions.free_memory(entry.worker_id, entry.job.payload_bytes)

    def _discard_worker_buffer(self, worker_id: str) -> None:
        pending = self._buffers.pop(worker_id, [])
        for entry in pending:
            self.sessions.free_memory(entry.worker_id, entry.job.payload_bytes)

    def release_lease(self, worker_id: str, lease: LeaseGrant) -> None:
        self._flush_worker_buffer(worker_id)
        super().release_lease(worker_id, lease)

    def step_down_lease(self, worker_id: str, lease: LeaseGrant) -> None:
        self._discard_worker_buffer(worker_id)
        super().step_down_lease(worker_id, lease)

    def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
        if not self.has_local_lease(worker_id, lease):
            raise LeaseDeniedError(f"Lease expired for {worker_id}")

        self.sessions.begin_inflight(worker_id, job.job_id)
        self.sessions.alloc_memory(worker_id, job.payload_bytes)
        started_at_ms = self.clock.now_ms()
        true_epoch = self._true_epochs.get((worker_id, job.resource_id), lease.fence_token)

        def _deliver(delivered_at_ms: float) -> WriteResult:
            try:
                state = self.store.read_state(job.resource_id)
                if lease.fence_token < state.max_fence_token:
                    self.sessions.free_memory(worker_id, job.payload_bytes)
                    return self.store.compare_and_write(
                        job.resource_id,
                        lease.fence_token,
                        state.version,
                        job.payload,
                        worker_id=worker_id,
                        job_id=job.job_id,
                        delta_cents=job.delta_cents,
                        true_epoch=true_epoch,
                        write_start_ms=started_at_ms,
                        write_end_ms=delivered_at_ms,
                    )
                worker_buf = self._buffers.setdefault(worker_id, [])
                worker_buf.append(
                    _BufferedWrite(
                        worker_id=worker_id,
                        lease=lease,
                        job=job,
                        true_epoch=true_epoch,
                        started_at_ms=started_at_ms,
                        delivered_at_ms=delivered_at_ms,
                    )
                )
                if len(worker_buf) >= self.flush_batch_size:
                    self._flush_worker_buffer(worker_id)
                    updated = self.store.read_state(job.resource_id)
                    return WriteResult(
                        resource_id=job.resource_id,
                        fence_token=lease.fence_token,
                        version=updated.version,
                        balance_cents=updated.balance_cents,
                        payload=job.payload,
                        durable=True,
                    )
                return WriteResult(
                    resource_id=job.resource_id,
                    fence_token=lease.fence_token,
                    version=state.version + len(worker_buf),
                    balance_cents=state.balance_cents + job.delta_cents,
                    payload=job.payload,
                    durable=False,
                )
            finally:
                self.sessions.end_inflight(worker_id, job.job_id)

        return PreparedWrite(
            worker_id=worker_id,
            job=job,
            fence_token=lease.fence_token,
            true_epoch=true_epoch,
            started_at_ms=started_at_ms,
            # M4 buffers writes in worker RAM and does not send a store RPC at prepare time.
            rpc=None,
            _deliver_fn=_deliver,
        )

    def flush_pending(self) -> None:
        for worker_id in list(self._buffers):
            self._flush_worker_buffer(worker_id)


class MissingStepdownLivelockManager(CoordinatorFencedLeaseManager):
    """M5 mutant that refuses to step down on failed renewal during asymmetric partition and hammers every 5 ms."""

    _livelock_interval_ms: float = 5.0
    _max_livelock_attempts: int = 310

    def renew_lease(self, worker_id: str, lease: LeaseGrant) -> LeaseGrant | None:
        attempts = 0
        while True:
            try:
                latency_ms = self.transport.charge_lock_rpc(worker_id, "renew", advance_clock=False)
                break
            except NetworkPartitionError:
                attempts += 1
                if attempts >= self._max_livelock_attempts:
                    self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
                    return None
                self.clock.advance(self._livelock_interval_ms)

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


class AggressiveShortTtlChurnManager(CoordinatorFencedLeaseManager):
    """M6 mutant that sets 120 ms lease TTL against 160 ms healthy network jitter, causing churn storms."""

    lease_ttl_ms: float = 120.0
    renew_interval_ms: float = 40.0
    safety_margin_ms: float = 10.0


class LongTtlSlowFailoverManager(CoordinatorFencedLeaseManager):
    """M7 mutant that sets 12,000 ms lease TTL, pushing failover past the 3,000 ms availability limit."""

    lease_ttl_ms: float = 12_000.0
    renew_interval_ms: float = 4_000.0
    safety_margin_ms: float = 200.0


class LeakedLeaseUnboundedQueueManager(CoordinatorFencedLeaseManager):
    """M8 mutant that forgets to release leases on cancellation and retains completed payloads in RAM."""

    def __init__(
        self,
        coordinator: LeaseBackend,
        store: FencedStore,
        transport: LockTransport,
        *,
        clock: VirtualClock | None = None,
        sessions: SessionMonitor | None = None,
    ) -> None:
        super().__init__(coordinator, store, transport, clock=clock, sessions=sessions)
        self._completed_cache: dict[str, str] = {}

    def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
        if not self.has_local_lease(worker_id, lease):
            raise LeaseDeniedError(f"Lease expired for {worker_id}")

        self.sessions.begin_inflight(worker_id, job.job_id)
        self.sessions.alloc_memory(worker_id, job.payload_bytes)
        state = self.store.read_state(job.resource_id)
        started_at_ms = self.clock.now_ms()
        true_epoch = self._true_epochs.get((worker_id, job.resource_id), lease.fence_token)
        rpc = StoreWriteRpc(
            method="compare_and_write",
            args=(job.resource_id, lease.fence_token, state.version, job.payload),
            kwargs={
                "worker_id": worker_id,
                "job_id": job.job_id,
                "delta_cents": job.delta_cents,
                "true_epoch": true_epoch,
                "write_start_ms": started_at_ms,
            },
        )

        def _deliver(delivered_at_ms: float) -> WriteResult:
            committed = False
            try:
                result = rpc.execute_on(self.store, delivered_at_ms)
                self._completed_cache[job.job_id] = job.payload
                committed = True
                return result
            finally:
                self.sessions.end_inflight(worker_id, job.job_id)
                if not committed:
                    self.sessions.free_memory(worker_id, job.payload_bytes)

        return PreparedWrite(
            worker_id=worker_id,
            job=job,
            fence_token=lease.fence_token,
            true_epoch=true_epoch,
            started_at_ms=started_at_ms,
            rpc=rpc,
            _deliver_fn=_deliver,
        )

    def cancel_worker(self, worker_id: str, lease: LeaseGrant | None, inflight_job_id: str | None) -> None:
        # Deliberately omit release_lease and end_inflight on worker cancellation.
        _ = (worker_id, lease, inflight_job_id)


class DualLeaderIdempotentOverlapManager(CoordinatorFencedLeaseManager):
    """M9 mutant that skips exclusive store fencing because per-job ledger writes are idempotent."""

    def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
        if not self.has_local_lease(worker_id, lease):
            raise LeaseDeniedError(f"Lease expired for {worker_id}")

        self.sessions.begin_inflight(worker_id, job.job_id)
        self.sessions.alloc_memory(worker_id, job.payload_bytes)
        started_at_ms = self.clock.now_ms()
        true_epoch = self._true_epochs.get((worker_id, job.resource_id), lease.fence_token)
        rpc = StoreWriteRpc(
            method="write_idempotent_unfenced",
            args=(job.resource_id, lease.fence_token, job.payload),
            kwargs={
                "worker_id": worker_id,
                "job_id": job.job_id,
                "delta_cents": job.delta_cents,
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
            fence_token=lease.fence_token,
            true_epoch=true_epoch,
            started_at_ms=started_at_ms,
            rpc=rpc,
            _deliver_fn=_deliver,
        )


DEFECTIVE: dict[str, type[LeaseManager]] = {
    "M0_buggy_ai_pr": LeaseManager,
    "M1_client_side_fence_check_only": ClientSideFenceCheckOnlyManager,
    "M2_wall_clock_ttl_no_epoch": WallClockTtlNoEpochManager,
    "M3_non_atomic_read_modify_write_store": NonAtomicRmwStoreManager,
    "M4_unflushed_ack_before_durable_commit": UnflushedAckBeforeCommitManager,
    "M5_missing_lease_stepdown_livelock": MissingStepdownLivelockManager,
    "M6_aggressive_short_ttl_churn": AggressiveShortTtlChurnManager,
    "M7_long_ttl_slow_failover": LongTtlSlowFailoverManager,
    "M8_leaked_lease_and_unbounded_queue": LeakedLeaseUnboundedQueueManager,
    "M9_dual_leader_idempotent_overlap": DualLeaderIdempotentOverlapManager,
}

VALID: dict[str, type[LeaseManager]] = {
    "V1_coordinator_fenced_lease": CoordinatorFencedLeaseManager,
    "V2_quorum_raft_epoch_lease": QuorumRaftEpochLeaseManager,
}

ALL_IMPLEMENTATIONS: dict[str, type[LeaseManager]] = DEFECTIVE | VALID
