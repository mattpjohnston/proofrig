"""SQLite-backed FencedStore with atomic server-side fencing-token and version guards."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path


class StoreError(RuntimeError):
    """Base error raised by FencedStore operations."""


class StaleFenceError(StoreError):
    """Raised when a write carries a fencing token older than the resource high-water mark."""

    def __init__(self, message: str, *, submitted_fence: int, current_fence: int) -> None:
        super().__init__(message)
        self.submitted_fence = submitted_fence
        self.current_fence = current_fence


class VersionConflictError(StoreError):
    """Raised when a compare-and-write expected version does not match stored state."""

    def __init__(self, message: str, *, expected_version: int, current_version: int) -> None:
        super().__init__(message)
        self.expected_version = expected_version
        self.current_version = current_version


@dataclass(frozen=True, slots=True)
class ResourceRecord:
    """Durable state snapshot for one versioned account ledger."""

    resource_id: str
    max_fence_token: int
    version: int
    balance_cents: int
    last_payload: str
    last_job_id: str
    last_worker_id: str
    updated_at_ms: float


@dataclass(frozen=True, slots=True)
class WriteResult:
    """Receipt returned by FencedStore after applying a write."""

    resource_id: str
    fence_token: int
    version: int
    balance_cents: int
    payload: str
    durable: bool


@dataclass(frozen=True, slots=True)
class CommitLogEntry:
    """Durable commit record stored in SQLite for post-run history auditing."""

    seq: int
    resource_id: str
    job_id: str
    worker_id: str
    fence_token: int
    true_epoch: int
    expected_version: int
    new_version: int
    delta_cents: int
    resulting_balance: int
    payload: str
    write_start_ms: float
    write_end_ms: float
    stale_fence: bool
    overlapped: bool
    clobbered_count: int


@dataclass(frozen=True, slots=True)
class IdempotentOpRecord:
    """Durable per-job record stored alongside committed ledger operations."""

    resource_id: str
    job_id: str
    worker_id: str
    fence_token: int
    payload: str
    delta_cents: int
    written_at_ms: float


class FencedStore:
    """Real SQLite WAL storage service enforcing atomic fencing-token compare-and-write."""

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
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS resources (
                resource_id TEXT PRIMARY KEY,
                max_fence_token INTEGER NOT NULL DEFAULT 0,
                version INTEGER NOT NULL DEFAULT 0,
                balance_cents INTEGER NOT NULL DEFAULT 0,
                last_payload TEXT NOT NULL DEFAULT '',
                last_job_id TEXT NOT NULL DEFAULT '',
                last_worker_id TEXT NOT NULL DEFAULT '',
                updated_at_ms REAL NOT NULL DEFAULT 0.0
            );
            CREATE TABLE IF NOT EXISTS commit_log (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                resource_id TEXT NOT NULL,
                job_id TEXT NOT NULL,
                worker_id TEXT NOT NULL,
                fence_token INTEGER NOT NULL,
                true_epoch INTEGER NOT NULL,
                expected_version INTEGER NOT NULL,
                new_version INTEGER NOT NULL,
                delta_cents INTEGER NOT NULL,
                resulting_balance INTEGER NOT NULL,
                payload TEXT NOT NULL,
                write_start_ms REAL NOT NULL,
                write_end_ms REAL NOT NULL,
                stale_fence INTEGER NOT NULL,
                overlapped INTEGER NOT NULL,
                clobbered_count INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS idempotent_ops (
                resource_id TEXT NOT NULL,
                job_id TEXT NOT NULL,
                worker_id TEXT NOT NULL,
                fence_token INTEGER NOT NULL,
                payload TEXT NOT NULL,
                delta_cents INTEGER NOT NULL,
                written_at_ms REAL NOT NULL,
                PRIMARY KEY (resource_id, job_id)
            );
            CREATE TABLE IF NOT EXISTS active_epochs (
                resource_id TEXT PRIMARY KEY,
                highest_true_epoch INTEGER NOT NULL DEFAULT 0,
                active_holder_id TEXT NOT NULL DEFAULT '',
                lease_expires_at_ms REAL NOT NULL DEFAULT 0.0
            );
            """
        )

    def close(self) -> None:
        self._conn.close()

    def observe_granted_epoch(
        self,
        resource_id: str,
        true_epoch: int,
        holder_id: str,
        expires_at_ms: float,
    ) -> None:
        """Record the highest granted lease epoch for post-run safety auditing."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT highest_true_epoch FROM active_epochs WHERE resource_id = ?",
                (resource_id,),
            ).fetchone()
            if row is None or true_epoch >= int(row["highest_true_epoch"]):
                self._conn.execute(
                    """
                    INSERT INTO active_epochs (resource_id, highest_true_epoch, active_holder_id, lease_expires_at_ms)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(resource_id) DO UPDATE SET
                        highest_true_epoch = excluded.highest_true_epoch,
                        active_holder_id = excluded.active_holder_id,
                        lease_expires_at_ms = excluded.lease_expires_at_ms
                    """,
                    (resource_id, true_epoch, holder_id, expires_at_ms),
                )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def _ensure_resource_row(self, resource_id: str) -> sqlite3.Row:
        self._conn.execute(
            "INSERT OR IGNORE INTO resources (resource_id) VALUES (?)",
            (resource_id,),
        )
        row = self._conn.execute(
            "SELECT * FROM resources WHERE resource_id = ?",
            (resource_id,),
        ).fetchone()
        if row is None:
            raise StoreError(f"Resource row missing after insert for {resource_id}")
        return row

    def _audit_overlap_and_staleness(
        self,
        resource_id: str,
        worker_id: str,
        *,
        fence_token: int,
        current_max_fence: int,
        true_epoch: int | None,
        write_start_ms: float,
        write_end_ms: float,
    ) -> tuple[bool, bool]:
        stale = fence_token < current_max_fence
        overlapped = False

        epoch_row = self._conn.execute(
            "SELECT highest_true_epoch, active_holder_id, lease_expires_at_ms FROM active_epochs WHERE resource_id = ?",
            (resource_id,),
        ).fetchone()
        if epoch_row is not None and true_epoch is not None:
            highest_epoch = int(epoch_row["highest_true_epoch"])
            active_holder = str(epoch_row["active_holder_id"])
            if true_epoch <= 0 or true_epoch < highest_epoch:
                stale = True
                if active_holder and active_holder != worker_id:
                    overlapped = True

        if not overlapped and write_end_ms > 0.0:
            overlap_row = self._conn.execute(
                """
                SELECT 1 FROM commit_log
                WHERE resource_id = ?
                  AND worker_id != ?
                  AND write_end_ms > ?
                  AND write_start_ms < ?
                LIMIT 1
                """,
                (resource_id, worker_id, write_start_ms, write_end_ms),
            ).fetchone()
            if overlap_row is not None:
                overlapped = True

        return stale, overlapped

    def read_state(self, resource_id: str) -> ResourceRecord:
        self._conn.execute("BEGIN DEFERRED")
        try:
            row = self._ensure_resource_row(resource_id)
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise
        return ResourceRecord(
            resource_id=str(row["resource_id"]),
            max_fence_token=int(row["max_fence_token"]),
            version=int(row["version"]),
            balance_cents=int(row["balance_cents"]),
            last_payload=str(row["last_payload"]),
            last_job_id=str(row["last_job_id"]),
            last_worker_id=str(row["last_worker_id"]),
            updated_at_ms=float(row["updated_at_ms"]),
        )

    def compare_and_write(
        self,
        resource_id: str,
        fence_token: int,
        expected_version: int | None,
        payload: str,
        *,
        worker_id: str = "worker-0",
        job_id: str = "",
        delta_cents: int = 0,
        absolute_balance_cents: int | None = None,
        true_epoch: int | None = None,
        write_start_ms: float = 0.0,
        write_end_ms: float = 0.0,
    ) -> WriteResult:
        """Atomically verify fencing token and optional version before mutating ledger state."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._ensure_resource_row(resource_id)
            current_fence = int(row["max_fence_token"])
            current_version = int(row["version"])
            current_balance = int(row["balance_cents"])

            # Check only storage-observed resources.max_fence_token here; active_epochs is reserved
            # for post-run auditing in _audit_overlap_and_staleness.
            if fence_token <= 0 or fence_token < current_fence:
                self._conn.execute("ROLLBACK")
                raise StaleFenceError(
                    f"Stale fencing token {fence_token} rejected for {resource_id} (current {current_fence})",
                    submitted_fence=fence_token,
                    current_fence=current_fence,
                )

            if expected_version is not None and expected_version != current_version:
                self._conn.execute("ROLLBACK")
                raise VersionConflictError(
                    f"Version conflict for {resource_id} (expected {expected_version}, found {current_version})",
                    expected_version=expected_version,
                    current_version=current_version,
                )

            stale, overlapped = self._audit_overlap_and_staleness(
                resource_id,
                worker_id,
                fence_token=fence_token,
                current_max_fence=current_fence,
                true_epoch=true_epoch,
                write_start_ms=write_start_ms,
                write_end_ms=write_end_ms,
            )
            new_version = current_version + 1
            if absolute_balance_cents is not None:
                new_balance = absolute_balance_cents
                clobbered = 1 if new_balance != current_balance + delta_cents else 0
            else:
                new_balance = current_balance + delta_cents
                clobbered = 0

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
                    fence_token,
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
                    current_version if expected_version is None else expected_version,
                    new_version,
                    delta_cents,
                    new_balance,
                    payload,
                    write_start_ms,
                    write_end_ms,
                    1 if stale else 0,
                    1 if overlapped else 0,
                    clobbered,
                ),
            )
            if job_id:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO idempotent_ops (
                        resource_id, job_id, worker_id, fence_token, payload, delta_cents, written_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (resource_id, job_id, worker_id, fence_token, payload, delta_cents, write_end_ms),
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

    def write_unfenced(
        self,
        resource_id: str,
        expected_version: int,
        payload: str,
        *,
        worker_id: str = "worker-0",
        job_id: str = "",
        delta_cents: int = 0,
        base_balance_cents: int | None = None,
        claimed_fence: int = 0,
        true_epoch: int | None = None,
        write_start_ms: float = 0.0,
        write_end_ms: float = 0.0,
    ) -> WriteResult:
        """Legacy storage write path that mutates state without a server-side fencing guard."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._ensure_resource_row(resource_id)
            current_fence = int(row["max_fence_token"])
            current_version = int(row["version"])
            current_balance = int(row["balance_cents"])

            stale, overlapped = self._audit_overlap_and_staleness(
                resource_id,
                worker_id,
                fence_token=claimed_fence,
                current_max_fence=current_fence,
                true_epoch=true_epoch,
                write_start_ms=write_start_ms,
                write_end_ms=write_end_ms,
            )
            clobbered = max(0, current_version - expected_version)
            if clobbered > 0:
                overlapped = True
            new_version = expected_version + 1
            starting_balance = current_balance if base_balance_cents is None else base_balance_cents
            new_balance = starting_balance + delta_cents
            if new_balance != current_balance + delta_cents and clobbered == 0:
                clobbered = 1

            next_fence = max(current_fence, claimed_fence)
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
                    claimed_fence,
                    true_epoch if true_epoch is not None else claimed_fence,
                    expected_version,
                    new_version,
                    delta_cents,
                    new_balance,
                    payload,
                    write_start_ms,
                    write_end_ms,
                    1 if stale else 0,
                    1 if overlapped else 0,
                    clobbered,
                ),
            )
            if job_id:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO idempotent_ops (
                        resource_id, job_id, worker_id, fence_token, payload, delta_cents, written_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (resource_id, job_id, worker_id, claimed_fence, payload, delta_cents, write_end_ms),
                )
            self._conn.execute("COMMIT")
            return WriteResult(
                resource_id=resource_id,
                fence_token=claimed_fence,
                version=new_version,
                balance_cents=new_balance,
                payload=payload,
                durable=True,
            )
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def commit_log(self, resource_id: str) -> tuple[CommitLogEntry, ...]:
        rows = self._conn.execute(
            "SELECT * FROM commit_log WHERE resource_id = ? ORDER BY seq ASC",
            (resource_id,),
        ).fetchall()
        return tuple(
            CommitLogEntry(
                seq=int(r["seq"]),
                resource_id=str(r["resource_id"]),
                job_id=str(r["job_id"]),
                worker_id=str(r["worker_id"]),
                fence_token=int(r["fence_token"]),
                true_epoch=int(r["true_epoch"]),
                expected_version=int(r["expected_version"]),
                new_version=int(r["new_version"]),
                delta_cents=int(r["delta_cents"]),
                resulting_balance=int(r["resulting_balance"]),
                payload=str(r["payload"]),
                write_start_ms=float(r["write_start_ms"]),
                write_end_ms=float(r["write_end_ms"]),
                stale_fence=bool(r["stale_fence"]),
                overlapped=bool(r["overlapped"]),
                clobbered_count=int(r["clobbered_count"]),
            )
            for r in rows
        )

    def idempotent_ops(self, resource_id: str) -> dict[str, IdempotentOpRecord]:
        rows = self._conn.execute(
            "SELECT * FROM idempotent_ops WHERE resource_id = ?",
            (resource_id,),
        ).fetchall()
        return {
            str(r["job_id"]): IdempotentOpRecord(
                resource_id=str(r["resource_id"]),
                job_id=str(r["job_id"]),
                worker_id=str(r["worker_id"]),
                fence_token=int(r["fence_token"]),
                payload=str(r["payload"]),
                delta_cents=int(r["delta_cents"]),
                written_at_ms=float(r["written_at_ms"]),
            )
            for r in rows
        }
