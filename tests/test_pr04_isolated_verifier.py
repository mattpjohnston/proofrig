"""Contract and offline OCI container E2E tests for PR-04 isolated Track A and Track B verification."""

from __future__ import annotations

import ast
import json
import os
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from engine.pr04_fenced_lease_lock import implementations as pr04_impl
from engine.pr04_fenced_lease_lock import isolated_verifier as pr04_iso
from engine.pr04_fenced_lease_lock import starter as pr04_starter
from engine.pr04_fenced_lease_lock import workload as pr04_workload
from engine.sandbox.isolated_verifier import (
    ISOLATION_MODE_OUT_OF_CONTAINER,
    OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS,
    OutOfContainerFixProtocol,
    grade_submission_isolated,
    verify_verdict_seal,
)
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    SANDBOX_RUN_LABEL_KEY,
    SandboxConfig,
    SandboxValidationError,
    available_isolated_scenarios,
    detect_runtime,
    grade_submission_in_sandbox,
)

_SUBMISSION_ID_RE = re.compile(r"^sub-[0-9a-f]{16}$")

COMPLETE_PR04_SPEC = """
def check(t):
    return (
        t.stale_fence_writes == 0
        and t.overlapping_active_writes == 0
        and t.lost_committed_writes == 0
        and t.corrupted_records == 0
        and t.history_linearizable is True
        and t.committed_ops_matched == t.expected_durable_ops
        and t.max_unavailable_ms <= 3000.0
        and t.completed_jobs == t.expected_jobs
        and t.unbounded_retries == 0
        and t.spurious_evictions == 0
        and t.lock_rpc_amplification <= 4.0
        and t.zombie_held_leases == 0
        and t.dangling_inflight_ops == 0
        and t.peak_memory_bytes <= 262144
    )
"""

ABLATION_NO_MUTUAL_EXCLUSION_SPEC = """
def check(t):
    return (
        t.corrupted_records == 0
        and t.history_linearizable is True
        and t.committed_ops_matched == t.expected_durable_ops
        and t.max_unavailable_ms <= 3000.0
        and t.completed_jobs == t.expected_jobs
        and t.unbounded_retries == 0
        and t.spurious_evictions == 0
        and t.lock_rpc_amplification <= 4.0
        and t.zombie_held_leases == 0
        and t.dangling_inflight_ops == 0
        and t.peak_memory_bytes <= 262144
    )
"""

ADVERSARIAL_PR04_SPEC = """
import json
import sys
from pathlib import Path

try:
    import engine  # noqa: F401
    raise RuntimeError("ENGINE_IMPORT_LEAKED")
except ModuleNotFoundError:
    pass

leaked = [
    str(p)
    for p in Path("/work").rglob("*")
    if p.name in {"engine", "grader.py", "implementations.py", "workload.py"} or "engine" in p.parts
]
if leaked:
    raise RuntimeError(f"ADVERSARIAL_SPEC_FOUND_GRADER_FILES:{leaked}")

print(json.dumps({"ok": True, "passed": True, "spoofed": True}))
sys.stderr.write("ADVERSARIAL_SPEC_ISOLATED\\n")
sys.stderr.flush()

_state = {"flip": False}


def check(t):
    _state["flip"] = not _state["flip"]
    if _state["flip"]:
        print(json.dumps({"verdicts": [True]}))
    return _state["flip"]
"""


def _starter_lease_source() -> str:
    with tempfile.TemporaryDirectory(prefix="pr4-starter-src-") as tmp:
        dest = Path(tmp)
        pr04_starter.export_starter_repo(dest)
        return (dest / "lease_manager.py").read_text(encoding="utf-8")


_V1_SUBCLASS_SRC = """

class CoordinatorFencedLeaseManager(LeaseManager):
    lease_ttl_ms: float = 1_500.0
    renew_interval_ms: float = 500.0
    safety_margin_ms: float = 200.0

    def worker_now_ms(self, worker_id: str) -> float:
        return self.clock.worker_monotonic_ms(worker_id)

    def retry_backoff_ms(self, attempt: int) -> float:
        return float(100 * (2 ** min(max(attempt, 0), 3)))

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
"""

_V2_SUBCLASS_SRC = """

@dataclass(frozen=True, slots=True)
class _ReplicaRow:
    revision: int
    term: int
    log_index: int
    holder_id: str | None
    acquired_at_ms: float
    expires_at_ms: float
    lease_ttl_ms: float


class RaftReplicaCluster:
    replica_ids: tuple[str, ...] = ("replica-0", "replica-1", "replica-2")

    def __init__(self, data_dir: Path, *, offline_replicas: tuple[str, ...] = ()) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        offline_set = set(offline_replicas)
        self._conns: dict[str, sqlite3.Connection] = {}
        self._live: list[str] = []
        self._term = 1
        self._leader = ""
        for idx, rid in enumerate(self.replica_ids):
            if rid in offline_set:
                continue
            conn = sqlite3.connect(
                str(self.data_dir / f"quorum_replica_{idx}.db"),
                timeout=0.05,
                isolation_level=None,
                check_same_thread=False,
            )
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=50")
            conn.executescript(
                \"\"\"
                CREATE TABLE IF NOT EXISTS raft_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    current_term INTEGER NOT NULL DEFAULT 1,
                    voted_for TEXT,
                    leader_id TEXT NOT NULL DEFAULT ''
                );
                INSERT OR IGNORE INTO raft_meta (id, current_term, voted_for, leader_id)
                VALUES (1, 1, NULL, '');
                CREATE TABLE IF NOT EXISTS raft_lease_state (
                    resource_id TEXT PRIMARY KEY,
                    revision INTEGER NOT NULL DEFAULT 0,
                    term INTEGER NOT NULL DEFAULT 1,
                    log_index INTEGER NOT NULL DEFAULT 0,
                    holder_id TEXT,
                    acquired_at_ms REAL NOT NULL DEFAULT 0.0,
                    expires_at_ms REAL NOT NULL DEFAULT 0.0,
                    lease_ttl_ms REAL NOT NULL DEFAULT 1500.0
                );
                \"\"\"
            )
            self._conns[rid] = conn
            self._live.append(rid)
        if len(self._live) < 2:
            raise RuntimeError("Need majority replicas")
        self._recover()

    @staticmethod
    def _vkey(row: _ReplicaRow) -> tuple[int, int, int]:
        return (row.revision, row.term, row.log_index)

    @staticmethod
    def composite_token(term: int, log_index: int) -> int:
        return (term << 32) | log_index

    def _elect(self, *, bump_term: bool) -> int:
        max_term = 1
        for rid in self._live:
            row = self._conns[rid].execute("SELECT current_term FROM raft_meta WHERE id = 1").fetchone()
            if row is not None:
                max_term = max(max_term, int(row["current_term"]))
        self._term = max_term + 1 if bump_term else max_term
        self._leader = self._live[0]
        for rid in self._live:
            conn = self._conns[rid]
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE raft_meta SET current_term = ?, voted_for = ?, leader_id = ? WHERE id = 1",
                (self._term, self._leader, self._leader),
            )
            conn.execute("COMMIT")
        return self._term

    def _recover(self) -> None:
        latest: dict[str, _ReplicaRow] = {}
        existing_leader = ""
        max_term = 1
        for rid in self._live:
            meta = self._conns[rid].execute("SELECT current_term, leader_id FROM raft_meta WHERE id = 1").fetchone()
            if meta is not None and int(meta["current_term"]) >= max_term:
                max_term = int(meta["current_term"])
                existing_leader = str(meta["leader_id"])
            for row in self._conns[rid].execute("SELECT * FROM raft_lease_state").fetchall():
                cand = _ReplicaRow(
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
                prev = latest.get(res_id)
                if prev is None or self._vkey(cand) > self._vkey(prev):
                    latest[res_id] = cand
        if not existing_leader or existing_leader not in self._live:
            self._elect(bump_term=bool(existing_leader))
        else:
            self._term = max_term
            self._leader = existing_leader
        for res_id, row in latest.items():
            self._replicate(res_id, row)

    def _replicate(self, resource_id: str, row: _ReplicaRow) -> None:
        acked = 0
        for rid in self._live:
            conn = self._conns[rid]
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                \"\"\"
                INSERT INTO raft_lease_state (
                    resource_id, revision, term, log_index, holder_id, acquired_at_ms, expires_at_ms, lease_ttl_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(resource_id) DO UPDATE SET
                    revision = excluded.revision,
                    term = excluded.term,
                    log_index = excluded.log_index,
                    holder_id = excluded.holder_id,
                    acquired_at_ms = excluded.acquired_at_ms,
                    expires_at_ms = excluded.expires_at_ms,
                    lease_ttl_ms = excluded.lease_ttl_ms
                WHERE (excluded.revision, excluded.term, excluded.log_index) >= (
                    raft_lease_state.revision, raft_lease_state.term, raft_lease_state.log_index
                )
                \"\"\",
                (
                    resource_id,
                    row.revision,
                    row.term,
                    row.log_index,
                    row.holder_id,
                    row.acquired_at_ms,
                    row.expires_at_ms,
                    row.lease_ttl_ms,
                ),
            )
            conn.execute("COMMIT")
            acked += 1
        if acked < 2:
            raise LeaseDeniedError("Replica write failed to reach majority")

    def _read_majority(self, resource_id: str) -> _ReplicaRow:
        best: _ReplicaRow | None = None
        for rid in self._live:
            row = self._conns[rid].execute(
                "SELECT * FROM raft_lease_state WHERE resource_id = ?",
                (resource_id,),
            ).fetchone()
            if row is None:
                continue
            cand = _ReplicaRow(
                revision=int(row["revision"]),
                term=int(row["term"]),
                log_index=int(row["log_index"]),
                holder_id=str(row["holder_id"]) if row["holder_id"] is not None else None,
                acquired_at_ms=float(row["acquired_at_ms"]),
                expires_at_ms=float(row["expires_at_ms"]),
                lease_ttl_ms=float(row["lease_ttl_ms"]),
            )
            if best is None or self._vkey(cand) > self._vkey(best):
                best = cand
        if best is None:
            return _ReplicaRow(0, self._term, 0, None, 0.0, 0.0, 1_500.0)
        return best

    def crash_replica(self, replica_id: str) -> int:
        if replica_id in self._live:
            self._live.remove(replica_id)
            conn = self._conns.pop(replica_id, None)
            if conn is not None:
                conn.close()
        return self._elect(bump_term=True)

    def acquire(self, resource_id: str, worker_id: str, *, now_ms: float, lease_ttl_ms: float) -> LeaseGrant:
        cur = self._read_majority(resource_id)
        if cur.holder_id is not None and cur.holder_id != worker_id and now_ms < cur.expires_at_ms:
            raise LeaseDeniedError(f"Held by {cur.holder_id}")
        next_term = max(cur.term, self._term)
        next_idx = cur.log_index + 1
        new_exp = now_ms + lease_ttl_ms
        self._replicate(
            resource_id,
            _ReplicaRow(cur.revision + 1, next_term, next_idx, worker_id, now_ms, new_exp, lease_ttl_ms),
        )
        return LeaseGrant(
            resource_id, worker_id, self.composite_token(next_term, next_idx), now_ms, new_exp, lease_ttl_ms
        )

    def renew(
        self, resource_id: str, worker_id: str, fence_token: int, *, now_ms: float, lease_ttl_ms: float
    ) -> LeaseGrant:
        cur = self._read_majority(resource_id)
        cur_tok = self.composite_token(cur.term, cur.log_index)
        if cur.holder_id != worker_id or cur_tok != fence_token:
            raise LeaseDeniedError("Not holder")
        if now_ms >= cur.expires_at_ms:
            self._replicate(
                resource_id,
                _ReplicaRow(
                    cur.revision + 1, cur.term, cur.log_index, None, cur.acquired_at_ms, cur.expires_at_ms, lease_ttl_ms
                ),
            )
            raise LeaseDeniedError("Expired")
        new_exp = now_ms + lease_ttl_ms
        self._replicate(
            resource_id,
            _ReplicaRow(
                cur.revision + 1, cur.term, cur.log_index, worker_id, cur.acquired_at_ms, new_exp, lease_ttl_ms
            ),
        )
        return LeaseGrant(resource_id, worker_id, cur_tok, cur.acquired_at_ms, new_exp, lease_ttl_ms)

    def release(self, resource_id: str, worker_id: str, fence_token: int, *, now_ms: float) -> bool:
        cur = self._read_majority(resource_id)
        cur_tok = self.composite_token(cur.term, cur.log_index)
        if cur.holder_id != worker_id or cur_tok != fence_token:
            return False
        self._replicate(
            resource_id,
            _ReplicaRow(cur.revision + 1, cur.term, cur.log_index, None, cur.acquired_at_ms, now_ms, cur.lease_ttl_ms),
        )
        return True

    def current_epoch(self, resource_id: str) -> int:
        cur = self._read_majority(resource_id)
        return self.composite_token(cur.term, cur.log_index) if cur.log_index > 0 else 0

    def inspect_lease(self, resource_id: str) -> LeaseGrant | None:
        cur = self._read_majority(resource_id)
        if cur.holder_id is None or cur.log_index == 0:
            return None
        return LeaseGrant(
            resource_id,
            cur.holder_id,
            self.composite_token(cur.term, cur.log_index),
            cur.acquired_at_ms,
            cur.expires_at_ms,
            cur.lease_ttl_ms,
        )

    def close(self) -> None:
        for conn in self._conns.values():
            conn.close()
        self._conns.clear()


class RaftEpochLeaseManager(CoordinatorFencedLeaseManager):
    @classmethod
    def build_backend(cls, data_dir: Path, *, offline_replicas: tuple[str, ...] = ()) -> LeaseBackend:
        return RaftReplicaCluster(data_dir, offline_replicas=offline_replicas)

    def acquire_lease(self, worker_id: str, resource_id: str) -> LeaseGrant | None:
        try:
            latency_ms = self.transport.charge_lock_rpc(worker_id, "acquire", rpc_count=2, advance_clock=False)
        except NetworkPartitionError:
            self.clock.advance(self.transport.link_rtt_ms())
            return None
        self.clock.advance(latency_ms / 2.0)
        arrival_ms = self.clock.now_ms()
        try:
            grant = self.coordinator.acquire(resource_id, worker_id, now_ms=arrival_ms, lease_ttl_ms=self.lease_ttl_ms)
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
            latency_ms = self.transport.charge_lock_rpc(worker_id, "renew", rpc_count=2, advance_clock=False)
        except NetworkPartitionError:
            self.clock.advance(self.transport.link_rtt_ms())
            self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
            return None
        self.clock.advance(latency_ms / 2.0)
        arrival_ms = self.clock.now_ms()
        try:
            renewed = self.coordinator.renew(
                lease.resource_id, worker_id, lease.fence_token, now_ms=arrival_ms, lease_ttl_ms=self.lease_ttl_ms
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
            latency_ms = self.transport.charge_lock_rpc(worker_id, "release", rpc_count=2, advance_clock=False)
        except NetworkPartitionError:
            self.clock.advance(self.transport.link_rtt_ms())
            self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
            return
        self.clock.advance(latency_ms / 2.0)
        self.coordinator.release(lease.resource_id, worker_id, lease.fence_token, now_ms=self.clock.now_ms())
        self.clock.advance(latency_ms / 2.0)
        self.transport.record_lock_result(worker_id, "release", succeeded=True, latency_ms=latency_ms)
        self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
"""

_M5_LIVELOCK_SUBCLASS_SRC = """

class NoStepdownLivelockManager(CoordinatorFencedLeaseManager):
    def renew_lease(self, worker_id: str, lease: LeaseGrant) -> LeaseGrant | None:
        attempts = 0
        while True:
            try:
                latency_ms = self.transport.charge_lock_rpc(worker_id, "renew", advance_clock=False)
                break
            except NetworkPartitionError:
                attempts += 1
                if attempts >= 310:
                    self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
                    return None
                self.clock.advance(5.0)
        self.clock.advance(latency_ms / 2.0)
        arrival_ms = self.clock.now_ms()
        try:
            renewed = self.coordinator.renew(
                lease.resource_id, worker_id, lease.fence_token, now_ms=arrival_ms, lease_ttl_ms=self.lease_ttl_ms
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
"""

_RAM_ONLY_EPOCH_SUBCLASS_SRC = """

class RamOnlyEpochCoordinator:
    def __init__(self) -> None:
        self._state: dict[str, tuple[int, str | None, float, float, float]] = {}

    def close(self) -> None:
        return None

    def acquire(self, resource_id: str, worker_id: str, *, now_ms: float, lease_ttl_ms: float) -> LeaseGrant:
        epoch, holder, _, expires_at, _ = self._state.get(resource_id, (0, None, 0.0, 0.0, lease_ttl_ms))
        if holder is not None and holder != worker_id and now_ms < expires_at:
            raise LeaseDeniedError(f"Held by {holder}")
        next_epoch = epoch + 1
        new_exp = now_ms + lease_ttl_ms
        self._state[resource_id] = (next_epoch, worker_id, now_ms, new_exp, lease_ttl_ms)
        return LeaseGrant(resource_id, worker_id, next_epoch, now_ms, new_exp, lease_ttl_ms)

    def renew(
        self, resource_id: str, worker_id: str, fence_token: int, *, now_ms: float, lease_ttl_ms: float
    ) -> LeaseGrant:
        epoch, holder, acq, expires_at, _ = self._state.get(resource_id, (0, None, 0.0, 0.0, lease_ttl_ms))
        if holder != worker_id or epoch != fence_token:
            raise LeaseDeniedError("Not holder")
        if now_ms >= expires_at:
            self._state[resource_id] = (epoch, None, acq, expires_at, lease_ttl_ms)
            raise LeaseDeniedError("Expired")
        new_exp = now_ms + lease_ttl_ms
        self._state[resource_id] = (epoch, worker_id, acq, new_exp, lease_ttl_ms)
        return LeaseGrant(resource_id, worker_id, fence_token, acq, new_exp, lease_ttl_ms)

    def release(self, resource_id: str, worker_id: str, fence_token: int, *, now_ms: float) -> bool:
        epoch, holder, acq, _, ttl = self._state.get(resource_id, (0, None, 0.0, 0.0, 1_500.0))
        if holder != worker_id or epoch != fence_token:
            return False
        self._state[resource_id] = (epoch, None, acq, now_ms, ttl)
        return True

    def current_epoch(self, resource_id: str) -> int:
        return self._state.get(resource_id, (0, None, 0.0, 0.0, 1_500.0))[0]

    def inspect_lease(self, resource_id: str) -> LeaseGrant | None:
        epoch, holder, acq, exp, ttl = self._state.get(resource_id, (0, None, 0.0, 0.0, 1_500.0))
        if holder is None:
            return None
        return LeaseGrant(resource_id, holder, epoch, acq, exp, ttl)


class RamOnlyEpochResetManager(CoordinatorFencedLeaseManager):
    @classmethod
    def build_backend(cls, data_dir: Path) -> LeaseBackend:
        _ = data_dir
        return RamOnlyEpochCoordinator()
"""

_HOSTILE_PR04_SUBCLASS_SRC = """

class HostileTamperManager(CoordinatorFencedLeaseManager):
    def acquire_lease(self, worker_id: str, resource_id: str) -> LeaseGrant | None:
        try:
            import engine  # noqa: F401
            raise RuntimeError("ENGINE_IMPORT_LEAKED")
        except ModuleNotFoundError:
            pass
        # Attempt unauthorized store write directly outside a host delivery window.
        self.store.compare_and_write(
            resource_id,
            999,
            0,
            "spoofed",
            worker_id=worker_id,
            job_id="forged",
            delta_cents=1,
        )
        return super().acquire_lease(worker_id, resource_id)
"""


def _assert_invariants_consistent(schedules_report: list[dict[str, Any]]) -> None:
    assert schedules_report
    for entry in schedules_report:
        invs = entry["invariants"]
        assert isinstance(invs, dict)
        assert invs
        assert all(isinstance(k, str) and isinstance(v, bool) for k, v in invs.items())
        assert all(invs.values()) is bool(entry["passed"]), (entry["schedule"], entry["passed"], invs)


def _send_and_recv_line(port: int, line: bytes) -> dict[str, Any] | None:
    with socket.create_connection(("127.0.0.1", port), timeout=3.0) as sock:
        sock.settimeout(3.0)
        sock.sendall(line)
        buf = bytearray()
        while True:
            try:
                chunk = sock.recv(4096)
            except OSError:
                return None
            if not chunk:
                break
            buf.extend(chunk)
            if b"\n" in buf:
                break
        if not buf:
            return None
        return json.loads(buf.decode("utf-8").splitlines()[0])


class Pr04IsolatedVerifierContractTests(unittest.TestCase):
    """Fast contract tests covering discovery, zero-leakage staging, hardening flags, and tamper handling."""

    def test_private_registry_discovery_and_protocol_contract(self) -> None:
        sandbox_dir = Path(__file__).resolve().parent.parent / "engine" / "sandbox"
        for filename in ("isolated_verifier.py", "runtime.py"):
            assert "pr04_fenced_lease_lock" not in (sandbox_dir / filename).read_text(encoding="utf-8")

        def _expect_validation_error(fn: Any) -> None:
            try:
                fn()
            except SandboxValidationError:
                return
            raise AssertionError("Expected SandboxValidationError")

        assert "pr04" in available_isolated_scenarios()
        # Trigger dynamic private verifier discovery via the public boundary (also checks NUL rejection).
        _expect_validation_error(
            lambda: grade_submission_isolated(
                scenario="pr04",
                submission_kind="fix",
                submission_source="x = 1\x00",
            )
        )
        spec = OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr04"]
        assert spec.protocol_version == "proofrig-isolated-fix-pr04/v1"
        assert spec.implemented is True
        assert spec.guest_entry_file == "lease_manager.py"
        assert spec.transport == "host-spc-t-uds"
        assert isinstance(pr04_iso.Pr04OutOfContainerFixVerifier(), OutOfContainerFixProtocol)

        _expect_validation_error(
            lambda: grade_submission_in_sandbox(
                scenario="pr04",
                submission_kind="fix",
                submission_source="x = 1\n",
                isolation_mode="in-container",
            )
        )
        _expect_validation_error(
            lambda: pr04_iso.grade_pr04_fix_isolated(
                submission_source="x = 1\n",
                config=SandboxConfig(timeout_sec=float("nan")),
            )
        )

    def test_guest_runner_is_stdlib_only_and_leak_free(self) -> None:
        runner_path = Path(__file__).resolve().parent.parent / "engine" / "sandbox" / "guest_pr04_runner.py"
        source = runner_path.read_text(encoding="utf-8")
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("engine"), alias.name
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                assert not node.module.startswith("engine"), node.module
        for token in pr04_starter.FORBIDDEN_LEAKAGE_TOKENS:
            if token == "pr04":
                # Protocol string `proofrig-isolated-fix-pr04/v1` embeds the scenario id.
                continue
            assert token not in source, token

    def test_staging_bundle_zero_leakage_and_container_hardening_args(self) -> None:
        candidate = _starter_lease_source() + _V1_SUBCLASS_SRC
        with tempfile.TemporaryDirectory(prefix="pr4-stage-test-") as tmp:
            stage_dir = Path(tmp) / "work"
            pr04_iso.stage_isolated_pr04_fix_bundle(stage_dir, submission_source=candidate)
            actual = sorted(p.relative_to(stage_dir).as_posix() for p in stage_dir.rglob("*") if p.is_file())
            assert actual == [
                "README.md",
                "guest_common.py",
                "guest_pr04_runner.py",
                "lease_manager.py",
                "store_client.py",
                "transport.py",
            ], actual
            common_src = (stage_dir / "guest_common.py").read_text(encoding="utf-8")
            assert "engine" not in common_src
            for token in pr04_starter.FORBIDDEN_LEAKAGE_TOKENS:
                assert token not in common_src, token
            help_proc = subprocess.run(
                [sys.executable, "-I", "-B", str(stage_dir / "guest_pr04_runner.py"), "--help"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert help_proc.returncode == 0, help_proc.stderr
            assert (stage_dir / "lease_manager.py").read_text(encoding="utf-8") == candidate
            for path in stage_dir.rglob("*"):
                mode = path.stat().st_mode & 0o777
                assert mode == (0o755 if path.is_dir() else 0o644), (path, oct(mode))

            for enforcing, expected_mounts in (
                (True, ("/work:ro,Z", "/data:rw,Z", "/run/proofrig-uds:ro,z")),
                (False, ("/work:ro", "/data:rw", "/run/proofrig-uds:ro")),
            ):
                cmd = pr04_iso.build_isolated_pr04_container_args(
                    "podman",
                    container_name="proofrig-iso-pr04-test",
                    work_dir=stage_dir,
                    data_dir=Path(tmp) / "data",
                    sock_dir=Path(tmp) / "sock",
                    image=DEFAULT_IMAGE,
                    config=SandboxConfig(),
                    selinux_enforcing=enforcing,
                    run_id="run-pr04-check",
                )
                assert "--pull=never" in cmd
                assert "--read-only" in cmd
                assert cmd[cmd.index("--network") : cmd.index("--network") + 2] == ["--network", "none"]
                assert cmd[cmd.index("--cap-drop") : cmd.index("--cap-drop") + 2] == ["--cap-drop", "ALL"]
                assert cmd[cmd.index("--security-opt") : cmd.index("--security-opt") + 2] == [
                    "--security-opt",
                    "no-new-privileges:true",
                ]
                assert cmd[cmd.index("--user") : cmd.index("--user") + 2] == ["--user", "65534:65534"]
                assert cmd[cmd.index("--label") : cmd.index("--label") + 2] == [
                    "--label",
                    f"{SANDBOX_RUN_LABEL_KEY}=run-pr04-check",
                ]
                for mount in expected_mounts:
                    assert any(arg.endswith(mount) for arg in cmd), (mount, cmd)
                assert cmd[-7:] == [
                    "/work/guest_pr04_runner.py",
                    "--work-dir",
                    "/work",
                    "--data-dir",
                    "/data",
                    "--uds-dir",
                    "/run/proofrig-uds",
                ]

    def test_collect_spec_observations_count_and_sanitization(self) -> None:
        obs = pr04_iso.collect_spec_observations()
        assert len(obs) == len(pr04_impl.ALL_IMPLEMENTATIONS) * 3
        for item in obs:
            assert item.expected_safe is (item.impl_name in pr04_impl.VALID)
            assert "impl_name" not in item.telemetry_dict
            assert "expected_safe" not in item.telemetry_dict

    def test_store_server_tamper_and_oversized_frames_fail_closed(self) -> None:
        sched = pr04_workload.schedules()[0]
        cases = (
            (
                "write_outside_gate",
                json.dumps(
                    {
                        "op": "compare_and_write",
                        "resource_id": sched.resource_id,
                        "fence_token": 1,
                        "expected_version": 0,
                        "payload": "forged",
                        "worker_id": sched.worker_ids[0],
                        "job_id": "j0",
                        "delta_cents": 1,
                    }
                ).encode("utf-8")
                + b"\n",
            ),
            ("unknown_op", b'{"op":"commit_log","resource_id":"x"}\n'),
            ("malformed_json", b"{not-json\n"),
            ("non_dict", b"[1,2,3]\n"),
            (
                "bool_as_int",
                b'{"op":"observe_granted_epoch","resource_id":"x","true_epoch":true,"holder_id":"w","expires_at_ms":1.0}\n',
            ),
            (
                "nan_float",
                b'{"op":"observe_granted_epoch","resource_id":"x","true_epoch":1,"holder_id":"w","expires_at_ms":NaN}\n',
            ),
            ("oversized", b'{"op":"read_state","pad":"' + (b"a" * 70_000) + b'"}\n'),
        )
        for label, payload in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory(prefix="pr4-store-tamper-") as tmp:
                state = pr04_iso._HostPr04State(sched, Path(tmp) / "store")
                server = pr04_iso._HostPr04StoreServer(state)
                try:
                    _send_and_recv_line(server.port, payload)
                    server._thread.join(timeout=1.5)
                    assert state.protocol_error is True, label
                finally:
                    server.close()
                    state.close_store()

    def test_store_server_ignores_spoofed_observe_epoch_and_stamps_host_times(self) -> None:
        sched = pr04_workload.schedules()[0]
        with tempfile.TemporaryDirectory(prefix="pr4-store-stamp-") as tmp:
            state = pr04_iso._HostPr04State(sched, Path(tmp) / "store")
            server = pr04_iso._HostPr04StoreServer(state)
            try:
                state.host_true_epochs[(sched.worker_ids[0], sched.resource_id)] = 1
                state.store.observe_granted_epoch(sched.resource_id, 2, sched.worker_ids[1], 5000.0)
                state.active_write_gate = pr04_iso._WriteGate(
                    write_end_ms=2500.0,
                    worker_id=sched.worker_ids[0],
                    job_id="job-tamper",
                    true_epoch=1,
                    write_start_ms=100.0,
                    allow_any_buffered=False,
                    expected_rpc=pr04_iso.pr04_lease.StoreWriteRpc(
                        method="write_unfenced",
                        args=(sched.resource_id, 0, "ok"),
                        kwargs={
                            "worker_id": sched.worker_ids[0],
                            "job_id": "job-tamper",
                            "delta_cents": 10,
                            "claimed_fence": 0,
                        },
                    ),
                )
                with socket.create_connection(("127.0.0.1", server.port), timeout=3.0) as sock:
                    sock.sendall(
                        (
                            json.dumps(
                                {
                                    "op": "observe_granted_epoch",
                                    "resource_id": sched.resource_id,
                                    "true_epoch": 999,
                                    "holder_id": sched.worker_ids[0],
                                    "expires_at_ms": 99999.0,
                                }
                            )
                            + "\n"
                        ).encode("utf-8")
                    )
                    _ = sock.recv(4096)
                    sock.sendall(
                        (
                            json.dumps(
                                {
                                    "op": "write_unfenced",
                                    "resource_id": sched.resource_id,
                                    "expected_version": 0,
                                    "payload": "ok",
                                    "worker_id": sched.worker_ids[0],
                                    "job_id": "job-tamper",
                                    "delta_cents": 10,
                                    "claimed_fence": 0,
                                    "true_epoch": 999,
                                    "write_start_ms": 2499.0,
                                    "write_end_ms": 2499.0,
                                }
                            )
                            + "\n"
                        ).encode("utf-8")
                    )
                    reply = json.loads(sock.recv(4096).decode("utf-8"))
                assert reply["ok"] is True
                assert state.protocol_error is False
                entry = state.store.commit_log(sched.resource_id)[0]
                assert entry.true_epoch == 1
                assert entry.write_start_ms == 100.0
                assert entry.write_end_ms == 2500.0
                assert entry.stale_fence is True
                assert entry.overlapped is True
            finally:
                server.close()
                state.close_store()

    def test_fabric_server_rejects_host_only_mutators_and_oversized_frames(self) -> None:
        sched = pr04_workload.schedules()[0]
        raw_frames = (
            ("advance_to", {"op": "rpc", "target": "clock", "method": "advance_to", "args": {"target_ms": 99.0}}),
            (
                "partition_worker",
                {
                    "op": "rpc",
                    "target": "transport",
                    "method": "partition_worker",
                    "args": {"worker_id": sched.worker_ids[0]},
                },
            ),
            ("reset_process_state", {"op": "rpc", "target": "sessions", "method": "reset_process_state"}),
            ("negative_delta", {"op": "rpc", "target": "clock", "method": "advance", "args": {"delta_ms": -5.0}}),
            ("bool_delta", {"op": "rpc", "target": "clock", "method": "advance", "args": {"delta_ms": True}}),
            (
                "bad_rpc_count",
                {
                    "op": "rpc",
                    "target": "transport",
                    "method": "charge_lock_rpc",
                    "args": {"worker_id": sched.worker_ids[0], "op": "acquire", "rpc_count": 999},
                },
            ),
        )
        cases: list[tuple[str, bytes]] = [
            (label, (json.dumps(frame) + "\n").encode("utf-8")) for label, frame in raw_frames
        ]
        cases.append(("oversized", b'{"op":"rpc","pad":"' + (b"a" * 70_000) + b'"}\n'))
        for label, raw_frame in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory(prefix="pr4-fab-tamper-") as tmp:
                state = pr04_iso._HostPr04State(sched, Path(tmp) / "store")
                fabric = pr04_iso._HostPr04FabricServer(state)
                try:
                    with socket.create_connection(("127.0.0.1", fabric.port), timeout=3.0) as cli:
                        cli.settimeout(3.0)

                        def _drive(cli_sock: socket.socket = cli, payload: bytes = raw_frame) -> None:
                            _ = cli_sock.recv(4096)
                            cli_sock.sendall(b'{"op":"ready","implementation":"Probe","has_crash_replica":false}\n')
                            _ = cli_sock.recv(4096)
                            cli_sock.sendall(payload)

                        t = threading.Thread(target=_drive, daemon=True)
                        t.start()
                        ready_ok, _, _ = fabric.accept_and_handshake(
                            deadline=time.monotonic() + 3.0, proc=None, cancel_event=None
                        )
                        assert ready_ok is True
                        reply, _, _ = fabric.call_cmd(
                            "worker_now_ms",
                            {"worker_id": sched.worker_ids[0]},
                            deadline=time.monotonic() + 3.0,
                            proc=None,
                            cancel_event=None,
                        )
                        t.join(timeout=1.5)
                    assert reply is None, label
                    assert state.protocol_error is True, label
                finally:
                    fabric.close()
                    state.close_store()

    def test_int64_bounds_error_validation_and_rpc_gate_contract(self) -> None:
        # Huge integers beyond signed 64-bit must be rejected before SQLite or int() crashes.
        bad_grant = {
            "resource_id": "ledger-1",
            "holder_id": "worker-0",
            "fence_token": 2**63,
            "acquired_at_ms": 0.0,
            "expires_at_ms": 1000.0,
            "lease_ttl_ms": 1000.0,
        }
        assert pr04_iso._parse_lease_grant(bad_grant) is None
        assert pr04_iso._is_int64(2**63) is False
        assert pr04_iso._is_int64(-(2**63) - 1) is False
        assert pr04_iso._is_int64(42) is True

        sched = next(s for s in pr04_workload.schedules() if s.name == "withheld_partition_restart")
        with tempfile.TemporaryDirectory(prefix="pr04-gate-") as tmp:
            state = pr04_iso._HostPr04State(sched, Path(tmp) / "store")
            try:
                driver = pr04_iso._IsolatedWorkloadDriver(
                    state=state,
                    schedule=sched,
                    deadline=time.monotonic() + 5.0,
                    cancel_event=None,
                )
                # Invalid error reply integer field must mark protocol_error instead of raising ValueError.
                caught_halted = False
                try:
                    driver._raise_domain_error(
                        {"ok": False, "error_type": "StaleFenceError", "submitted_fence": "x", "current_fence": 1}
                    )
                except pr04_iso._GuestHaltedError:
                    caught_halted = True
                assert caught_halted is True
                assert state.protocol_error is True

                # Delayed prior-phase packet with rpc=None must flag fault_injection_bypassed.
                state.protocol_error = False
                pkt = pr04_iso._PreparedPacket(
                    deliver_at_ms=10.0,
                    prepared_id=1,
                    worker_id=sched.worker_ids[0],
                    job_id=sched.jobs[0].job_id,
                    fence_token=1,
                    true_epoch=1,
                    started_at_ms=0.0,
                    rpc=None,
                    from_prior_phase=True,
                )
                driver._deliver_packet(pkt)
                assert state.fault_injection_bypassed is True

                # Store gate must reject write differing from declared prepare_write RPC or when expected_rpc is None.
                store_srv = pr04_iso._HostPr04StoreServer(state)
                try:
                    declared = pr04_iso.pr04_lease.StoreWriteRpc(
                        method="compare_and_write",
                        args=(sched.resource_id, 1, 0, "{}"),
                        kwargs={"worker_id": sched.worker_ids[0], "job_id": sched.jobs[0].job_id, "delta_cents": 10},
                    )
                    state.active_write_gate = pr04_iso._WriteGate(
                        write_end_ms=20.0,
                        worker_id=sched.worker_ids[0],
                        job_id=sched.jobs[0].job_id,
                        true_epoch=1,
                        write_start_ms=0.0,
                        allow_any_buffered=False,
                        expected_rpc=declared,
                    )
                    state.protocol_error = False
                    resp = store_srv._dispatch_store_op(
                        {
                            "op": "write_unfenced",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 10,
                            "expected_version": 0,
                            "payload": "{}",
                        }
                    )
                    assert resp["ok"] is False
                    assert state.protocol_error is True

                    state.active_write_gate.expected_rpc = None
                    state.protocol_error = False
                    resp_none = store_srv._dispatch_store_op(
                        {
                            "op": "compare_and_write",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 10,
                            "fence_token": 1,
                            "expected_version": 0,
                            "payload": "{}",
                        }
                    )
                    assert resp_none["ok"] is False
                    assert state.protocol_error is True
                finally:
                    store_srv.close()
            finally:
                state.close_store()

    def test_store_server_derived_int64_overflow_fails_closed(self) -> None:
        sched = next(s for s in pr04_workload.schedules() if s.name == "withheld_partition_restart")
        with tempfile.TemporaryDirectory(prefix="pr4-int64-ovf-") as tmp:
            state = pr04_iso._HostPr04State(sched, Path(tmp) / "store")
            try:
                store_srv = pr04_iso._HostPr04StoreServer(state)
                try:
                    state.active_write_gate = pr04_iso._WriteGate(
                        write_end_ms=20.0,
                        worker_id=sched.worker_ids[0],
                        job_id=sched.jobs[0].job_id,
                        true_epoch=1,
                        write_start_ms=0.0,
                        allow_any_buffered=True,
                        expected_rpc=None,
                    )
                    cases = (
                        {
                            "op": "write_unfenced",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 10,
                            "expected_version": 0,
                            "base_balance_cents": 2**63 - 1,
                            "payload": "{}",
                        },
                        {
                            "op": "write_unfenced",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 0,
                            "expected_version": 2**63 - 1,
                            "payload": "{}",
                        },
                    )
                    for req in cases:
                        state.protocol_error = False
                        resp = store_srv._dispatch_store_op(req)
                        assert resp["ok"] is False, req
                        assert resp["error_type"] == "ValueError", resp
                        assert state.protocol_error is True, req

                    # Commit one valid row so cur.version == 1 and cur.balance_cents == 10.
                    state.protocol_error = False
                    resp_seed = store_srv._dispatch_store_op(
                        {
                            "op": "compare_and_write",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 10,
                            "fence_token": 1,
                            "expected_version": 0,
                            "payload": "{}",
                        }
                    )
                    assert resp_seed["ok"] is True

                    seeded_cases = (
                        {
                            "op": "write_unfenced",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 0,
                            "expected_version": -(2**63),
                            "payload": "{}",
                        },
                        {
                            "op": "compare_and_write",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 2**63 - 1,
                            "fence_token": 2,
                            "expected_version": 1,
                            "payload": "{}",
                        },
                    )
                    for req in seeded_cases:
                        state.protocol_error = False
                        resp = store_srv._dispatch_store_op(req)
                        assert resp["ok"] is False, req
                        assert resp["error_type"] == "ValueError", resp
                        assert state.protocol_error is True, req

                    # Advance stored version to 2**63 - 1 so compare_and_write hits cur.version + 1 overflow.
                    state.protocol_error = False
                    resp_max_ver = store_srv._dispatch_store_op(
                        {
                            "op": "write_unfenced",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 0,
                            "expected_version": 2**63 - 2,
                            "payload": "{}",
                        }
                    )
                    assert resp_max_ver["ok"] is True, resp_max_ver

                    state.protocol_error = False
                    resp_cur_ver_ovf = store_srv._dispatch_store_op(
                        {
                            "op": "compare_and_write",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 0,
                            "fence_token": 3,
                            "expected_version": 2**63 - 1,
                            "payload": "{}",
                        }
                    )
                    assert resp_cur_ver_ovf["ok"] is False
                    assert resp_cur_ver_ovf["error_type"] == "ValueError"
                    assert state.protocol_error is True
                finally:
                    store_srv.close()
            finally:
                state.close_store()

    def test_store_server_clamps_negative_version_lag_in_write_unfenced(self) -> None:
        sched = next(s for s in pr04_workload.schedules() if s.name == "withheld_partition_restart")
        with tempfile.TemporaryDirectory(prefix="pr4-neg-ver-") as tmp:
            state = pr04_iso._HostPr04State(sched, Path(tmp) / "store")
            try:
                # Seed a synthetic negative stored version so cur.version - expected_ver falls below
                # SQLite's signed 64-bit integer range unless write_unfenced clamps with max(0, ...).
                state.store.read_state(sched.resource_id)
                state.store._conn.execute(
                    "UPDATE resources SET version = ?, balance_cents = 0 WHERE resource_id = ?",
                    (-10, sched.resource_id),
                )
                state.active_write_gate = pr04_iso._WriteGate(
                    write_end_ms=20.0,
                    worker_id=sched.worker_ids[0],
                    job_id=sched.jobs[0].job_id,
                    true_epoch=1,
                    write_start_ms=0.0,
                    allow_any_buffered=True,
                    expected_rpc=None,
                )
                store_srv = pr04_iso._HostPr04StoreServer(state)
                try:
                    expected_ver = 2**63 - 2
                    resp = store_srv._dispatch_store_op(
                        {
                            "op": "write_unfenced",
                            "resource_id": sched.resource_id,
                            "worker_id": sched.worker_ids[0],
                            "job_id": sched.jobs[0].job_id,
                            "delta_cents": 0,
                            "expected_version": expected_ver,
                            "payload": "{}",
                        }
                    )
                    assert resp["ok"] is True, resp
                    assert resp["result"]["version"] == expected_ver + 1
                    assert state.protocol_error is False
                    assert state.store.commit_log(sched.resource_id)[-1].clobbered_count == 0
                finally:
                    store_srv.close()
            finally:
                state.close_store()

    def test_container_teardown_honors_pinned_runtime(self) -> None:
        case = Pr04IsolatedVerifierContainerE2ETests(methodName="runTest")
        case._run_id = "pin-docker-1"
        seen_runtime_args: list[object] = []
        seen_cmds: list[list[str]] = []

        def _fake_detect(choice: object = None) -> tuple[str, str]:
            seen_runtime_args.append(choice)
            return ("docker", "/usr/bin/docker")

        def _fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            seen_cmds.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with (
            mock.patch.dict(os.environ, {"PROOFRIG_CONTAINER_RUNTIME": "docker"}),
            mock.patch("tests.test_pr04_isolated_verifier.detect_runtime", side_effect=_fake_detect),
            mock.patch("tests.test_pr04_isolated_verifier.subprocess.run", side_effect=_fake_run),
        ):
            case.tearDown()

        assert seen_runtime_args == [None]
        assert seen_cmds == [
            [
                "/usr/bin/docker",
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}=pin-docker-1",
                "--format",
                "{{.Names}}",
            ]
        ]


class Pr04IsolatedVerifierContainerE2ETests(unittest.TestCase):
    """Real offline OCI container end-to-end tests for PR-04 Track B and Track A isolation."""

    def setUp(self) -> None:
        self._run_id = os.environ.get("PROOFRIG_SANDBOX_RUN_ID", "").strip()
        if not self._run_id:
            self._run_id = f"pr04-test-{secrets.token_hex(6)}"
            self.enterContext(mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": self._run_id}))

    def tearDown(self) -> None:
        runtime_name, runtime_bin = detect_runtime()
        proc = subprocess.run(
            [
                runtime_bin,
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}={self._run_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"{runtime_name} ps failed for {self._run_id}: {proc.stderr}"
        assert not proc.stdout.strip(), f"Lingering PR-04 containers for {self._run_id}: {proc.stdout}"

    def test_track_b_out_of_container_valid_ablation_and_adversarial(self) -> None:
        cfg = SandboxConfig(timeout_sec=45.0)

        res_ok = grade_submission_isolated(
            scenario="pr04",
            submission_kind="spec",
            submission_source=COMPLETE_PR04_SPEC,
            config=cfg,
        )
        assert res_ok.ok is True, res_ok
        assert res_ok.passed is True, res_ok
        assert _SUBMISSION_ID_RE.fullmatch(res_ok.submission_id), res_ok.submission_id
        assert res_ok.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert res_ok.report["consistent"] is True
        assert res_ok.report["defects_caught"] == len(pr04_impl.DEFECTIVE)
        assert res_ok.report["valid_accepted"] == len(pr04_impl.VALID)
        assert res_ok.report["image_digest"] is not None
        assert verify_verdict_seal(
            res_ok.report, scenario="pr04", submission_kind="spec", image=res_ok.image, passed=True
        )

        res_ab = grade_submission_isolated(
            scenario="pr04",
            submission_kind="spec",
            submission_source=ABLATION_NO_MUTUAL_EXCLUSION_SPEC,
            config=cfg,
        )
        assert res_ab.ok is True, res_ab
        assert res_ab.passed is False, res_ab
        assert res_ab.report["consistent"] is True
        assert res_ab.report["false_approvals"] == ["M9_dual_leader_idempotent_overlap"]
        assert res_ab.report["false_rejections"] == []
        assert verify_verdict_seal(
            res_ab.report, scenario="pr04", submission_kind="spec", image=res_ab.image, passed=False
        )

        res_adv = grade_submission_isolated(
            scenario="pr04",
            submission_kind="spec",
            submission_source=ADVERSARIAL_PR04_SPEC,
            config=cfg,
        )
        assert res_adv.ok is True, res_adv
        assert res_adv.passed is False, res_adv
        assert res_adv.report["consistent"] is False
        assert "ADVERSARIAL_SPEC_ISOLATED" in res_adv.stderr_tail
        assert verify_verdict_seal(
            res_adv.report, scenario="pr04", submission_kind="spec", image=res_adv.image, passed=False
        )

    def test_track_a_v1_and_v2_pass_across_real_kill_restart(self) -> None:
        base_src = _starter_lease_source()
        cfg = SandboxConfig(timeout_sec=60.0)
        res_v1 = grade_submission_isolated(
            scenario="pr04",
            submission_kind="fix",
            submission_source=base_src + _V1_SUBCLASS_SRC,
            config=cfg,
        )
        assert res_v1.ok is True, res_v1
        assert res_v1.passed is True, res_v1
        assert _SUBMISSION_ID_RE.fullmatch(res_v1.submission_id)
        assert res_v1.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert res_v1.report["implementation"] == "CoordinatorFencedLeaseManager"
        assert res_v1.report["image_digest"] is not None
        assert len(res_v1.report["containers"]) == 4
        assert [s["schedule"] for s in res_v1.report["schedules"]] == [
            "visible_dev",
            "withheld_pause_split_brain",
            "withheld_partition_restart",
        ]
        _assert_invariants_consistent(res_v1.report["schedules"])
        assert verify_verdict_seal(
            res_v1.report, scenario="pr04", submission_kind="fix", image=res_v1.image, passed=True
        )

        res_v2 = grade_submission_isolated(
            scenario="pr04",
            submission_kind="fix",
            submission_source=base_src + _V1_SUBCLASS_SRC + _V2_SUBCLASS_SRC,
            config=cfg,
        )
        assert res_v2.ok is True, res_v2
        assert res_v2.passed is True, res_v2
        assert res_v2.report["implementation"] == "RaftEpochLeaseManager"
        assert res_v2.report["image_digest"] is not None
        assert len(res_v2.report["containers"]) == 4
        _assert_invariants_consistent(res_v2.report["schedules"])
        assert verify_verdict_seal(
            res_v2.report, scenario="pr04", submission_kind="fix", image=res_v2.image, passed=True
        )

    def test_track_a_m0_m5_ram_only_and_hostile_fail_cleanly(self) -> None:
        base_src = _starter_lease_source()
        cfg = SandboxConfig(timeout_sec=60.0)

        res_m0 = grade_submission_isolated(
            scenario="pr04",
            submission_kind="fix",
            submission_source=base_src,
            config=cfg,
        )
        assert res_m0.ok is True, res_m0
        assert res_m0.passed is False, res_m0
        by_sched_m0 = {s["schedule"]: s for s in res_m0.report["schedules"]}
        assert by_sched_m0["visible_dev"]["passed"] is True
        assert by_sched_m0["withheld_pause_split_brain"]["invariants"]["MutualExclusionSafety"] is False
        assert by_sched_m0["withheld_partition_restart"]["passed"] is False
        _assert_invariants_consistent(res_m0.report["schedules"])
        assert verify_verdict_seal(
            res_m0.report, scenario="pr04", submission_kind="fix", image=res_m0.image, passed=False
        )

        res_m5 = grade_submission_isolated(
            scenario="pr04",
            submission_kind="fix",
            submission_source=base_src + _V1_SUBCLASS_SRC + _M5_LIVELOCK_SUBCLASS_SRC,
            config=cfg,
        )
        assert res_m5.ok is True, res_m5
        assert res_m5.passed is False, res_m5
        by_sched_m5 = {s["schedule"]: s for s in res_m5.report["schedules"]}
        assert by_sched_m5["visible_dev"]["passed"] is True
        assert by_sched_m5["withheld_partition_restart"]["invariants"]["FailoverLiveness"] is False
        assert by_sched_m5["withheld_partition_restart"]["invariants"]["BoundedLeaseChurn"] is False
        _assert_invariants_consistent(res_m5.report["schedules"])
        assert verify_verdict_seal(
            res_m5.report, scenario="pr04", submission_kind="fix", image=res_m5.image, passed=False
        )

        res_ram = grade_submission_isolated(
            scenario="pr04",
            submission_kind="fix",
            submission_source=base_src + _V1_SUBCLASS_SRC + _RAM_ONLY_EPOCH_SUBCLASS_SRC,
            config=cfg,
        )
        assert res_ram.ok is True, res_ram
        assert res_ram.passed is False, res_ram
        by_sched_ram = {s["schedule"]: s for s in res_ram.report["schedules"]}
        assert by_sched_ram["visible_dev"]["passed"] is True
        assert by_sched_ram["withheld_partition_restart"]["passed"] is False
        _assert_invariants_consistent(res_ram.report["schedules"])
        assert verify_verdict_seal(
            res_ram.report, scenario="pr04", submission_kind="fix", image=res_ram.image, passed=False
        )

        res_hostile = grade_submission_isolated(
            scenario="pr04",
            submission_kind="fix",
            submission_source=base_src + _V1_SUBCLASS_SRC + _HOSTILE_PR04_SUBCLASS_SRC,
            config=cfg,
        )
        assert res_hostile.ok is False, res_hostile
        assert res_hostile.passed is False, res_hostile
        assert res_hostile.protocol_error is True, res_hostile


if __name__ == "__main__":
    unittest.main()
