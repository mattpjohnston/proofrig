"""Real bounded SQLite connection pool with fault injection for PR-01."""

from __future__ import annotations

import queue
import sqlite3
import threading
import time
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass, field


class PoolExhaustedError(RuntimeError):
    """Raised when no database connection becomes free before acquire_timeout."""


class InjectedCommitFailureError(sqlite3.OperationalError):
    """Simulated DB commit failure right after external Stripe capture."""


@dataclass
class DbFaultConfig:
    """Controlled database fault schedule for deterministic chaos testing."""

    slow_query_order_ids: frozenset[str] = frozenset()
    slow_query_delay_sec: float = 0.0
    fail_post_charge_commit_order_ids: frozenset[str] = frozenset()
    _failed_once: set[str] = field(default_factory=set)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def should_fail_commit(self, order_id: str) -> bool:
        if order_id not in self.fail_post_charge_commit_order_ids:
            return False
        with self._lock:
            if order_id in self._failed_once:
                return False
            self._failed_once.add(order_id)
            return True


class BoundedSqlitePool:
    """Real fixed-size SQLite connection pool exposing pool-exhaustion telemetry."""

    def __init__(
        self,
        db_path: str,
        *,
        max_size: int = 8,
        acquire_timeout_sec: float = 0.25,
        faults: DbFaultConfig | None = None,
    ) -> None:
        self.db_path = db_path
        self.max_size = max_size
        self.acquire_timeout_sec = acquire_timeout_sec
        self.faults = faults or DbFaultConfig()
        self._pool: queue.LifoQueue[sqlite3.Connection] = queue.LifoQueue(maxsize=max_size)
        self._stats_lock = threading.Lock()
        self._in_use = 0
        self._max_in_use = 0
        self._pool_timeouts = 0

        self._init_schema()
        for _ in range(max_size):
            conn = self._make_conn()
            self._pool.put(conn)

    def _make_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=5.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _init_schema(self) -> None:
        conn = self._make_conn()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    amount_cents INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    charge_id TEXT,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS payment_outbox (
                    order_id TEXT PRIMARY KEY,
                    amount_cents INTEGER NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    status TEXT NOT NULL,
                    charge_id TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS saga_journal (
                    order_id TEXT PRIMARY KEY,
                    amount_cents INTEGER NOT NULL,
                    state TEXT NOT NULL,
                    charge_id TEXT,
                    updated_at REAL NOT NULL
                );
                """
            )
        finally:
            conn.close()

    @contextmanager
    def connection(self) -> Generator[sqlite3.Connection]:
        """Borrow a real SQLite connection from the bounded pool."""
        try:
            conn = self._pool.get(timeout=self.acquire_timeout_sec)
        except queue.Empty as exc:
            with self._stats_lock:
                self._pool_timeouts += 1
            raise PoolExhaustedError(f"DB connection pool exhausted (max={self.max_size})") from exc

        with self._stats_lock:
            self._in_use += 1
            self._max_in_use = max(self._max_in_use, self._in_use)
        try:
            yield conn
        finally:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            self._pool.put(conn)
            with self._stats_lock:
                self._in_use -= 1

    @contextmanager
    def transaction(
        self,
        *,
        order_id: str | None = None,
        post_charge_commit: bool = False,
        immediate: bool = False,
    ) -> Generator[sqlite3.Connection]:
        """Open a real SQL transaction on a pooled connection."""
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN DEFERRED")
            try:
                if (
                    order_id is not None
                    and order_id in self.faults.slow_query_order_ids
                    and self.faults.slow_query_delay_sec > 0.0
                ):
                    time.sleep(self.faults.slow_query_delay_sec)
                yield conn
                if post_charge_commit and order_id is not None and self.faults.should_fail_commit(order_id):
                    conn.execute("ROLLBACK")
                    raise InjectedCommitFailureError(f"Simulated DB commit failure after Stripe capture for {order_id}")
                conn.execute("COMMIT")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise

    def stats(self) -> dict[str, int]:
        with self._stats_lock:
            return {
                "max_size": self.max_size,
                "in_use": self._in_use,
                "max_in_use": self._max_in_use,
                "pool_timeouts": self._pool_timeouts,
            }

    def close(self) -> None:
        while not self._pool.empty():
            try:
                conn = self._pool.get_nowait()
                conn.close()
            except queue.Empty:
                break
