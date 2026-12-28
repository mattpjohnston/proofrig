"""Durable SQLite WAL queue and subscription store for multi-tenant webhook dispatch."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Self


@dataclass(frozen=True, slots=True)
class Subscription:
    """Registered webhook endpoint subscription owned by a tenant."""

    subscription_id: str
    tenant_id: str
    endpoint_url: str
    canceled: bool = False
    canceled_at_ms: float | None = None


@dataclass(frozen=True, slots=True)
class WebhookEvent:
    """Queued webhook delivery event."""

    event_id: str
    tenant_id: str
    subscription_id: str
    endpoint_url: str
    payload_json: str
    enqueue_ms: float
    idempotency_key: str = ""
    attempts: int = 0
    next_attempt_ms: float = 0.0
    status: str = "pending"
    seq: int = 0


@dataclass(frozen=True, slots=True)
class DlqRecord:
    """Terminal dead-letter queue record persisted after retry exhaustion."""

    event_id: str
    tenant_id: str
    subscription_id: str
    endpoint_url: str
    payload_json: str
    idempotency_key: str
    attempts: int
    last_status_code: int | None
    reason: str
    enqueue_ms: float
    dead_lettered_ms: float


def _row_to_subscription(row: sqlite3.Row) -> Subscription:
    return Subscription(
        subscription_id=str(row["subscription_id"]),
        tenant_id=str(row["tenant_id"]),
        endpoint_url=str(row["endpoint_url"]),
        canceled=bool(row["canceled"]),
        canceled_at_ms=float(row["canceled_at_ms"]) if row["canceled_at_ms"] is not None else None,
    )


def _row_to_event(row: sqlite3.Row) -> WebhookEvent:
    return WebhookEvent(
        event_id=str(row["event_id"]),
        tenant_id=str(row["tenant_id"]),
        subscription_id=str(row["subscription_id"]),
        endpoint_url=str(row["endpoint_url"]),
        payload_json=str(row["payload_json"]),
        enqueue_ms=float(row["enqueue_ms"]),
        idempotency_key=str(row["idempotency_key"]),
        attempts=int(row["attempts"]),
        next_attempt_ms=float(row["next_attempt_ms"]),
        status=str(row["status"]),
        seq=int(row["seq"]),
    )


def _row_to_dlq(row: sqlite3.Row) -> DlqRecord:
    return DlqRecord(
        event_id=str(row["event_id"]),
        tenant_id=str(row["tenant_id"]),
        subscription_id=str(row["subscription_id"]),
        endpoint_url=str(row["endpoint_url"]),
        payload_json=str(row["payload_json"]),
        idempotency_key=str(row["idempotency_key"]),
        attempts=int(row["attempts"]),
        last_status_code=int(row["last_status_code"]) if row["last_status_code"] is not None else None,
        reason=str(row["reason"]),
        enqueue_ms=float(row["enqueue_ms"]),
        dead_lettered_ms=float(row["dead_lettered_ms"]),
    )


class QueueStore:
    """SQLite WAL backing store for webhook subscriptions, pending events, and DLQ records."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), timeout=15.0, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._max_fetch_rows = 0
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS subscriptions (
                subscription_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                endpoint_url TEXT NOT NULL,
                canceled INTEGER NOT NULL DEFAULT 0,
                canceled_at_ms REAL
            );

            CREATE TABLE IF NOT EXISTS events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                tenant_id TEXT NOT NULL,
                subscription_id TEXT NOT NULL,
                endpoint_url TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                enqueue_ms REAL NOT NULL,
                next_attempt_ms REAL NOT NULL,
                updated_ms REAL NOT NULL,
                last_status_code INTEGER,
                last_error TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_events_tenant_ready
                ON events (status, tenant_id, next_attempt_ms, seq);

            CREATE INDEX IF NOT EXISTS idx_events_fifo_ready
                ON events (status, next_attempt_ms, seq);

            CREATE INDEX IF NOT EXISTS idx_events_sub_status
                ON events (subscription_id, status);

            CREATE TABLE IF NOT EXISTS dlq_records (
                event_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                subscription_id TEXT NOT NULL,
                endpoint_url TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                attempts INTEGER NOT NULL,
                last_status_code INTEGER,
                reason TEXT NOT NULL,
                enqueue_ms REAL NOT NULL,
                dead_lettered_ms REAL NOT NULL
            );
            """
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._conn.close()

    @property
    def max_fetch_rows(self) -> int:
        return self._max_fetch_rows

    def register_subscription(self, subscription_id: str, tenant_id: str, endpoint_url: str) -> Subscription:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                """
                INSERT INTO subscriptions (subscription_id, tenant_id, endpoint_url, canceled, canceled_at_ms)
                VALUES (?, ?, ?, 0, NULL)
                ON CONFLICT(subscription_id) DO UPDATE SET
                    tenant_id = excluded.tenant_id,
                    endpoint_url = excluded.endpoint_url
                """,
                (subscription_id, tenant_id, endpoint_url),
            )
            row = self._conn.execute(
                "SELECT * FROM subscriptions WHERE subscription_id = ?",
                (subscription_id,),
            ).fetchone()
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise
        if row is None:
            raise RuntimeError(f"Failed to register subscription {subscription_id}")
        return _row_to_subscription(row)

    def get_subscription(self, subscription_id: str) -> Subscription | None:
        row = self._conn.execute(
            "SELECT * FROM subscriptions WHERE subscription_id = ?",
            (subscription_id,),
        ).fetchone()
        return _row_to_subscription(row) if row is not None else None

    def is_subscription_canceled(self, subscription_id: str) -> bool:
        row = self._conn.execute(
            "SELECT canceled FROM subscriptions WHERE subscription_id = ?",
            (subscription_id,),
        ).fetchone()
        if row is None:
            return True
        return bool(row["canceled"])

    def cancel_subscription(self, subscription_id: str, *, canceled_at_ms: float) -> bool:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self._conn.execute(
                """
                UPDATE subscriptions
                SET canceled = 1,
                    canceled_at_ms = COALESCE(canceled_at_ms, ?)
                WHERE subscription_id = ?
                """,
                (canceled_at_ms, subscription_id),
            )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise
        return cur.rowcount > 0

    def enqueue_event(self, event: WebhookEvent) -> WebhookEvent:
        key = event.idempotency_key or event.event_id
        next_ms = event.next_attempt_ms if event.next_attempt_ms > 0.0 else event.enqueue_ms
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self._conn.execute(
                """
                INSERT INTO events (
                    event_id,
                    tenant_id,
                    subscription_id,
                    endpoint_url,
                    payload_json,
                    idempotency_key,
                    status,
                    attempts,
                    enqueue_ms,
                    next_attempt_ms,
                    updated_ms
                )
                VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.tenant_id,
                    event.subscription_id,
                    event.endpoint_url,
                    event.payload_json,
                    key,
                    event.attempts,
                    event.enqueue_ms,
                    next_ms,
                    event.enqueue_ms,
                ),
            )
            seq = int(cur.lastrowid or 0)
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise
        return WebhookEvent(
            event_id=event.event_id,
            tenant_id=event.tenant_id,
            subscription_id=event.subscription_id,
            endpoint_url=event.endpoint_url,
            payload_json=event.payload_json,
            enqueue_ms=event.enqueue_ms,
            idempotency_key=key,
            attempts=event.attempts,
            next_attempt_ms=next_ms,
            status="pending",
            seq=seq,
        )

    def recover_inflight(self, now_ms: float) -> int:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self._conn.execute(
                """
                UPDATE events
                SET status = 'pending',
                    next_attempt_ms = ?,
                    updated_ms = ?
                WHERE status = 'inflight'
                """,
                (now_ms, now_ms),
            )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise
        return cur.rowcount

    def active_tenants(self) -> list[str]:
        rows = self._conn.execute(
            """
            SELECT DISTINCT tenant_id
            FROM events
            WHERE status = 'pending'
            ORDER BY tenant_id ASC
            """
        ).fetchall()
        return [str(row["tenant_id"]) for row in rows]

    def fetch_ready_for_tenant(self, tenant_id: str, now_ms: float, *, limit: int) -> list[WebhookEvent]:
        if limit <= 0:
            return []
        rows = self._conn.execute(
            """
            SELECT *
            FROM events
            WHERE status = 'pending'
              AND tenant_id = ?
              AND next_attempt_ms <= ?
            ORDER BY next_attempt_ms ASC, seq ASC
            LIMIT ?
            """,
            (tenant_id, now_ms, limit),
        ).fetchall()
        self._max_fetch_rows = max(self._max_fetch_rows, len(rows))
        return [_row_to_event(row) for row in rows]

    def fetch_ready_fifo(self, now_ms: float, *, limit: int) -> list[WebhookEvent]:
        if limit <= 0:
            return []
        rows = self._conn.execute(
            """
            SELECT *
            FROM events
            WHERE status = 'pending'
              AND next_attempt_ms <= ?
            ORDER BY next_attempt_ms ASC, seq ASC
            LIMIT ?
            """,
            (now_ms, limit),
        ).fetchall()
        self._max_fetch_rows = max(self._max_fetch_rows, len(rows))
        return [_row_to_event(row) for row in rows]

    def next_pending_attempt_ms(self, *, after_ms: float | None = None) -> float | None:
        if after_ms is None:
            row = self._conn.execute(
                "SELECT MIN(next_attempt_ms) AS next_ms FROM events WHERE status = 'pending'"
            ).fetchone()
        else:
            row = self._conn.execute(
                "SELECT MIN(next_attempt_ms) AS next_ms FROM events WHERE status = 'pending' AND next_attempt_ms > ?",
                (after_ms,),
            ).fetchone()
        if row is None or row["next_ms"] is None:
            return None
        return float(row["next_ms"])

    def has_pending_events(self) -> bool:
        row = self._conn.execute("SELECT 1 FROM events WHERE status IN ('pending', 'inflight') LIMIT 1").fetchone()
        return row is not None

    def mark_inflight(self, event_id: str, *, now_ms: float) -> bool:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self._conn.execute(
                """
                UPDATE events
                SET status = 'inflight',
                    attempts = attempts + 1,
                    updated_ms = ?
                WHERE event_id = ?
                  AND status = 'pending'
                """,
                (now_ms, event_id),
            )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise
        return cur.rowcount > 0

    def mark_delivered(self, event_id: str, *, attempts: int, status_code: int, now_ms: float) -> None:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                """
                UPDATE events
                SET status = 'delivered',
                    attempts = ?,
                    last_status_code = ?,
                    last_error = '',
                    updated_ms = ?
                WHERE event_id = ?
                """,
                (attempts, status_code, now_ms, event_id),
            )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def schedule_retry(
        self,
        event_id: str,
        *,
        attempts: int,
        next_attempt_ms: float,
        last_status_code: int | None,
        last_error: str,
        now_ms: float,
    ) -> None:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                """
                UPDATE events
                SET status = 'pending',
                    attempts = ?,
                    next_attempt_ms = ?,
                    last_status_code = ?,
                    last_error = ?,
                    updated_ms = ?
                WHERE event_id = ?
                """,
                (attempts, next_attempt_ms, last_status_code, last_error, now_ms, event_id),
            )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def mark_dlq(
        self,
        event: WebhookEvent,
        *,
        attempts: int,
        last_status_code: int | None,
        reason: str,
        now_ms: float,
    ) -> None:
        key = event.idempotency_key or event.event_id
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                """
                UPDATE events
                SET status = 'dlq',
                    attempts = ?,
                    last_status_code = ?,
                    last_error = ?,
                    updated_ms = ?
                WHERE event_id = ?
                """,
                (attempts, last_status_code, reason, now_ms, event.event_id),
            )
            self._conn.execute(
                """
                INSERT INTO dlq_records (
                    event_id,
                    tenant_id,
                    subscription_id,
                    endpoint_url,
                    payload_json,
                    idempotency_key,
                    attempts,
                    last_status_code,
                    reason,
                    enqueue_ms,
                    dead_lettered_ms
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET
                    attempts = excluded.attempts,
                    last_status_code = excluded.last_status_code,
                    reason = excluded.reason,
                    dead_lettered_ms = excluded.dead_lettered_ms
                """,
                (
                    event.event_id,
                    event.tenant_id,
                    event.subscription_id,
                    event.endpoint_url,
                    event.payload_json,
                    key,
                    attempts,
                    last_status_code,
                    reason,
                    event.enqueue_ms,
                    now_ms,
                ),
            )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def mark_canceled(self, event_id: str, *, now_ms: float) -> None:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                """
                UPDATE events
                SET status = 'canceled',
                    updated_ms = ?
                WHERE event_id = ?
                """,
                (now_ms, event_id),
            )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def cancel_pending_for_subscription(self, subscription_id: str, *, now_ms: float) -> int:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self._conn.execute(
                """
                UPDATE events
                SET status = 'canceled',
                    updated_ms = ?
                WHERE subscription_id = ?
                  AND status = 'pending'
                """,
                (now_ms, subscription_id),
            )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise
        return cur.rowcount

    def list_dlq(self) -> list[DlqRecord]:
        rows = self._conn.execute("SELECT * FROM dlq_records ORDER BY dead_lettered_ms ASC, event_id ASC").fetchall()
        return [_row_to_dlq(row) for row in rows]

    def count_by_status(self) -> dict[str, int]:
        rows = self._conn.execute("SELECT status, COUNT(*) AS cnt FROM events GROUP BY status").fetchall()
        return {str(row["status"]): int(row["cnt"]) for row in rows}
