"""Seven real executable checkout implementations behind one black-box HTTP API.

Five independently varied defective mutants (M0..M4) and two structurally
distinct valid architectures (V1_outbox, V2_async_saga):
- M0_buggy_ai_pr: holds DB tx across Stripe HTTP + 3x immediate retries, no idemp, no recon.
- M1_backoff_only: jittered backoff, still holds DB tx across Stripe HTTP.
- M2_tx_outside_no_idemp_no_recon: tx outside HTTP, misses both idempotency and recon.
- M3_idempotency_only_no_recon: tx outside HTTP + deterministic Idempotency-Key, no recon.
- M4_reconciliation_only_no_idemp: tx outside HTTP + outbox recon, fresh UUID per attempt.
- V1_outbox: tx outside HTTP + deterministic Idempotency-Key + transactional outbox worker.
- V2_async_saga: tx outside HTTP + deterministic Idempotency-Key + Stripe-querying async saga.
"""

from __future__ import annotations

import contextlib
import json
import random
import threading
import time
import urllib.error
import urllib.request
import uuid
from abc import ABC, abstractmethod
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

from .db import BoundedSqlitePool, InjectedCommitFailureError, PoolExhaustedError

_TRANSIENT_ERRORS = (
    urllib.error.URLError,
    TimeoutError,
    OSError,
    InjectedCommitFailureError,
)
_BACKGROUND_ERRORS = (
    urllib.error.URLError,
    TimeoutError,
    OSError,
    InjectedCommitFailureError,
    PoolExhaustedError,
)


def _stripe_post_charge(
    stripe_url: str,
    *,
    order_id: str,
    amount_cents: int,
    timeout_sec: float,
    idempotency_key: str | None,
) -> dict[str, Any]:
    headers = {"Content-Type": "application/json"}
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key
    req = urllib.request.Request(
        f"{stripe_url}/v1/charges",
        data=json.dumps({"order_id": order_id, "amount_cents": amount_cents}).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _stripe_lookup_charges(stripe_url: str, *, order_id: str, timeout_sec: float = 0.5) -> list[dict[str, Any]]:
    req = urllib.request.Request(f"{stripe_url}/v1/charges?order_id={order_id}", method="GET")
    with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
        return list(payload.get("data", []))


class CheckoutService(ABC):
    """Common interface for all checkout service implementations."""

    name: str
    expected_safe: bool

    def __init__(
        self,
        pool: BoundedSqlitePool,
        stripe_url: str,
        *,
        stripe_timeout_sec: float = 0.10,
    ) -> None:
        self.pool = pool
        self.stripe_url = stripe_url
        self.stripe_timeout_sec = stripe_timeout_sec
        self._stop_event = threading.Event()

    @abstractmethod
    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        """Process a checkout request and return (http_status, json_body)."""

    def get_order(self, order_id: str) -> dict[str, Any] | None:
        with self.pool.connection() as conn:
            row = conn.execute(
                "SELECT order_id, amount_cents, status, charge_id FROM orders WHERE order_id = ?",
                (order_id,),
            ).fetchone()
            if row is None:
                return None
            return {
                "order_id": row["order_id"],
                "amount_cents": row["amount_cents"],
                "status": row["status"],
                "charge_id": row["charge_id"],
            }

    def list_orders(self) -> list[dict[str, Any]]:
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT order_id, amount_cents, status, charge_id FROM orders").fetchall()
            return [
                {
                    "order_id": r["order_id"],
                    "amount_cents": r["amount_cents"],
                    "status": r["status"],
                    "charge_id": r["charge_id"],
                }
                for r in rows
            ]

    def flush_background(self) -> None:
        """Optional hook for background reconciliation workers to drain cleanly."""
        _ = self._stop_event

    def close(self) -> None:
        self._stop_event.set()


class BuggyAiPrService(CheckoutService):
    """M0: Holds DB tx across Stripe HTTP + 3x immediate unjittered retries."""

    name = "M0_buggy_ai_pr"
    expected_safe = False

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        last_err: Exception | None = None
        for _ in range(3):
            try:
                with self.pool.transaction(order_id=order_id, post_charge_commit=True) as conn:
                    conn.execute(
                        "INSERT OR IGNORE INTO orders "
                        "(order_id, amount_cents, status, charge_id, updated_at) "
                        "VALUES (?, ?, 'PENDING', NULL, ?)",
                        (order_id, amount_cents, time.time()),
                    )
                    charge = _stripe_post_charge(
                        self.stripe_url,
                        order_id=order_id,
                        amount_cents=amount_cents,
                        timeout_sec=self.stripe_timeout_sec,
                        idempotency_key=None,
                    )
                    conn.execute(
                        "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                        (charge["charge_id"], time.time(), order_id),
                    )
                return 200, {
                    "order_id": order_id,
                    "status": "PAID",
                    "charge_id": charge["charge_id"],
                }
            except PoolExhaustedError as exc:
                return 503, {"error": str(exc)}
            except _TRANSIENT_ERRORS as exc:
                last_err = exc
        return 503, {"error": f"checkout_failed: {last_err}"}


class BackoffOnlyService(CheckoutService):
    """M1: Jittered backoff only — STILL holds open DB tx across Stripe HTTP."""

    name = "M1_backoff_only"
    expected_safe = False

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        rng = random.Random(hash(order_id) & 0xFFFF)
        last_err: Exception | None = None
        for attempt in range(3):
            try:
                with self.pool.transaction(order_id=order_id, post_charge_commit=True) as conn:
                    conn.execute(
                        "INSERT OR IGNORE INTO orders "
                        "(order_id, amount_cents, status, charge_id, updated_at) "
                        "VALUES (?, ?, 'PENDING', NULL, ?)",
                        (order_id, amount_cents, time.time()),
                    )
                    charge = _stripe_post_charge(
                        self.stripe_url,
                        order_id=order_id,
                        amount_cents=amount_cents,
                        timeout_sec=self.stripe_timeout_sec,
                        idempotency_key=None,
                    )
                    conn.execute(
                        "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                        (charge["charge_id"], time.time(), order_id),
                    )
                return 200, {
                    "order_id": order_id,
                    "status": "PAID",
                    "charge_id": charge["charge_id"],
                }
            except PoolExhaustedError as exc:
                return 503, {"error": str(exc)}
            except _TRANSIENT_ERRORS as exc:
                last_err = exc
                time.sleep(0.015 * (attempt + 1) + rng.uniform(0.0, 0.01))
        return 503, {"error": f"checkout_failed: {last_err}"}


class TxOutsideNoIdempNoReconService(CheckoutService):
    """M2: Moves Stripe outside DB tx (passes SLA), misses BOTH idemp & recon."""

    name = "M2_tx_outside_no_idemp_no_recon"
    expected_safe = False

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        try:
            with self.pool.transaction(order_id=order_id) as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        charge: dict[str, Any] | None = None
        last_err: Exception | None = None
        for attempt in range(3):
            try:
                charge = _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=None,
                )
                break
            except _TRANSIENT_ERRORS as exc:
                last_err = exc
                time.sleep(0.01 * (attempt + 1))

        if charge is None:
            return 503, {"error": f"stripe_failed: {last_err}"}

        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge["charge_id"], time.time(), order_id),
                )
            return 200, {
                "order_id": order_id,
                "status": "PAID",
                "charge_id": charge["charge_id"],
            }
        except (PoolExhaustedError, InjectedCommitFailureError) as exc:
            # Post-charge DB commit failed and there is no outbox/saga reconciliation!
            return 500, {"error": f"commit_failed_orphaned: {exc}"}


class IdempotencyOnlyNoReconService(CheckoutService):
    """M3: Tx outside HTTP + deterministic Idempotency-Key (0 dups), NO recon (orphans!)."""

    name = "M3_idempotency_only_no_recon"
    expected_safe = False

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        try:
            with self.pool.transaction(order_id=order_id) as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        idem_key = f"checkout-{order_id}"
        charge: dict[str, Any] | None = None
        last_err: Exception | None = None
        for attempt in range(3):
            try:
                charge = _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=idem_key,
                )
                break
            except _TRANSIENT_ERRORS as exc:
                last_err = exc
                time.sleep(0.01 * (attempt + 1))

        if charge is None:
            return 503, {"error": f"stripe_failed: {last_err}"}

        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge["charge_id"], time.time(), order_id),
                )
            return 200, {
                "order_id": order_id,
                "status": "PAID",
                "charge_id": charge["charge_id"],
            }
        except (PoolExhaustedError, InjectedCommitFailureError) as exc:
            return 500, {"error": f"commit_failed_orphaned: {exc}"}


def _ensure_outbox_table(pool: BoundedSqlitePool) -> None:
    with pool.connection() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS payment_outbox (
                order_id TEXT PRIMARY KEY,
                amount_cents INTEGER NOT NULL,
                idempotency_key TEXT NOT NULL,
                status TEXT NOT NULL,
                charge_id TEXT,
                attempts INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            )
            """
        )


def _ensure_saga_table(pool: BoundedSqlitePool) -> None:
    with pool.connection() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS saga_journal (
                order_id TEXT PRIMARY KEY,
                amount_cents INTEGER NOT NULL,
                state TEXT NOT NULL,
                charge_id TEXT,
                updated_at REAL NOT NULL
            )
            """
        )


class ReconOnlyNoIdempService(CheckoutService):
    """M4: Tx outside HTTP + durable outbox recon (0 orphans even on crash), fresh UUID per retry (dups!)."""

    name = "M4_reconciliation_only_no_idemp"
    expected_safe = False

    def __init__(
        self,
        pool: BoundedSqlitePool,
        stripe_url: str,
        *,
        stripe_timeout_sec: float = 0.10,
    ) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        _ensure_outbox_table(pool)

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO payment_outbox "
                    "(order_id, amount_cents, idempotency_key, status, charge_id, "
                    "attempts, updated_at) VALUES (?, ?, ?, 'PENDING', NULL, 0, ?)",
                    (order_id, amount_cents, str(uuid.uuid4()), time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        charge = self._charge_non_idempotent(order_id, amount_cents)
        if charge is None:
            return 503, {"error": "stripe_failed"}

        if not self._mark_paid(order_id, str(charge["charge_id"])):
            return 202, {"order_id": order_id, "status": "RECONCILING"}
        return 200, {
            "order_id": order_id,
            "status": "PAID",
            "charge_id": charge["charge_id"],
        }

    def _charge_non_idempotent(self, order_id: str, amount_cents: int) -> dict[str, Any] | None:
        for attempt in range(3):
            try:
                # Subtle AI bug: fresh UUID per retry defeats Stripe idempotency!
                return _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=f"attempt-{uuid.uuid4()}",
                )
            except _TRANSIENT_ERRORS:
                time.sleep(0.01 * (attempt + 1))
        return None

    def _mark_paid(self, order_id: str, charge_id: str) -> bool:
        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
                conn.execute(
                    "UPDATE payment_outbox SET status='DONE', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
            return True
        except (InjectedCommitFailureError, PoolExhaustedError):
            # Remains PENDING in payment_outbox; reconciled durably across restarts.
            return False

    def flush_background(self) -> None:
        with self.pool.connection() as conn:
            pending = conn.execute(
                "SELECT order_id, amount_cents FROM payment_outbox WHERE status='PENDING'"
            ).fetchall()
        for row in pending:
            charge = self._charge_non_idempotent(str(row["order_id"]), int(row["amount_cents"]))
            if charge is not None:
                self._mark_paid(str(row["order_id"]), str(charge["charge_id"]))


class SafeOutboxService(CheckoutService):
    """V1: Valid architecture #1 — deterministic Idempotency-Key + Transactional Outbox."""

    name = "V1_outbox"
    expected_safe = True

    def __init__(
        self,
        pool: BoundedSqlitePool,
        stripe_url: str,
        *,
        stripe_timeout_sec: float = 0.10,
    ) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        _ensure_outbox_table(pool)
        self._worker = threading.Thread(target=self._reconcile_loop, daemon=True)
        self._worker.start()

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        idem_key = f"outbox-{order_id}"
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                existing = conn.execute(
                    "SELECT status, charge_id FROM orders WHERE order_id=?",
                    (order_id,),
                ).fetchone()
                if existing is not None and existing["status"] == "PAID":
                    return 200, {
                        "order_id": order_id,
                        "status": "PAID",
                        "charge_id": existing["charge_id"],
                    }
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO payment_outbox "
                    "(order_id, amount_cents, idempotency_key, status, charge_id, "
                    "attempts, updated_at) VALUES (?, ?, ?, 'PENDING', NULL, 0, ?)",
                    (order_id, amount_cents, idem_key, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        charge = self._charge_with_idempotent_retry(order_id, amount_cents, idem_key)
        if charge is None:
            return 503, {"error": "stripe_unavailable_queued_in_outbox"}

        if not self._mark_paid(order_id, charge["charge_id"]):
            return 202, {"order_id": order_id, "status": "RECONCILING"}
        return 200, {
            "order_id": order_id,
            "status": "PAID",
            "charge_id": charge["charge_id"],
        }

    def _charge_with_idempotent_retry(self, order_id: str, amount_cents: int, idem_key: str) -> dict[str, Any] | None:
        for attempt in range(3):
            try:
                return _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=idem_key,
                )
            except _TRANSIENT_ERRORS:
                time.sleep(0.01 * (attempt + 1))
        return None

    def _mark_paid(self, order_id: str, charge_id: str) -> bool:
        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
                conn.execute(
                    "UPDATE payment_outbox SET status='DONE', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
            return True
        except (InjectedCommitFailureError, PoolExhaustedError):
            # Leave PENDING in payment_outbox; background worker drains cleanly.
            return False

    def _reconcile_once(self) -> None:
        with self.pool.connection() as conn:
            pending = conn.execute(
                "SELECT order_id, amount_cents, idempotency_key FROM payment_outbox WHERE status='PENDING'"
            ).fetchall()
        for row in pending:
            charge = self._charge_with_idempotent_retry(row["order_id"], row["amount_cents"], row["idempotency_key"])
            if charge is not None:
                self._mark_paid(row["order_id"], charge["charge_id"])

    def _reconcile_loop(self) -> None:
        while not self._stop_event.wait(0.03):
            try:
                self._reconcile_once()
            except _BACKGROUND_ERRORS:
                continue

    def flush_background(self) -> None:
        self._reconcile_once()

    def close(self) -> None:
        super().close()
        self._worker.join(timeout=1.0)


class SafeAsyncSagaService(CheckoutService):
    """V2: Structurally distinct valid architecture #2 — Saga journal + Stripe lookup."""

    name = "V2_async_saga"
    expected_safe = True

    def __init__(
        self,
        pool: BoundedSqlitePool,
        stripe_url: str,
        *,
        stripe_timeout_sec: float = 0.10,
    ) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        _ensure_saga_table(pool)
        self._sweeper = threading.Thread(target=self._saga_sweep_loop, daemon=True)
        self._sweeper.start()

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                existing = conn.execute(
                    "SELECT status, charge_id FROM orders WHERE order_id=?",
                    (order_id,),
                ).fetchone()
                if existing is not None and existing["status"] == "PAID":
                    return 200, {
                        "order_id": order_id,
                        "status": "PAID",
                        "charge_id": existing["charge_id"],
                    }
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO saga_journal "
                    "(order_id, amount_cents, state, charge_id, updated_at) "
                    "VALUES (?, ?, 'CHARGING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        # Saga uses a distinct deterministic key format and queries Stripe on ambiguity.
        idem_key = f"saga-v2:{order_id}"
        charge_id: str | None = None
        for attempt in range(3):
            try:
                res = _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=idem_key,
                )
                charge_id = str(res["charge_id"])
                break
            except _TRANSIENT_ERRORS:
                # Query Stripe directly to see if charge already captured before retrying.
                try:
                    found = _stripe_lookup_charges(self.stripe_url, order_id=order_id)
                    if found:
                        charge_id = str(found[0]["charge_id"])
                        break
                except _TRANSIENT_ERRORS:
                    found = []
                time.sleep(0.015 * (attempt + 1))

        if charge_id is None:
            return 503, {"error": "saga_stripe_pending_reconciliation"}

        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
                conn.execute(
                    "UPDATE saga_journal SET state='COMPLETED', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
            return 200, {
                "order_id": order_id,
                "status": "PAID",
                "charge_id": charge_id,
            }
        except (InjectedCommitFailureError, PoolExhaustedError):
            # Saga sweeper queries Stripe ledger and heals uncommitted CHARGING sagas.
            return 202, {"order_id": order_id, "status": "RECONCILING"}

    def _sweep_once(self) -> None:
        with self.pool.connection() as conn:
            inflight = conn.execute("SELECT order_id, amount_cents FROM saga_journal WHERE state='CHARGING'").fetchall()
        for row in inflight:
            order_id = str(row["order_id"])
            found = _stripe_lookup_charges(self.stripe_url, order_id=order_id)
            if not found:
                continue
            charge_id = str(found[0]["charge_id"])
            try:
                with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                    conn.execute(
                        "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                        (charge_id, time.time(), order_id),
                    )
                    conn.execute(
                        "UPDATE saga_journal SET state='COMPLETED', charge_id=?, updated_at=? WHERE order_id=?",
                        (charge_id, time.time(), order_id),
                    )
            except InjectedCommitFailureError:
                pass

    def _saga_sweep_loop(self) -> None:
        while not self._stop_event.wait(0.03):
            try:
                self._sweep_once()
            except _BACKGROUND_ERRORS:
                continue

    def flush_background(self) -> None:
        self._sweep_once()

    def close(self) -> None:
        super().close()
        self._sweeper.join(timeout=1.0)


class InMemoryReconLostOnCrashService(CheckoutService):
    """M5: Passes same-process faults (tx outside + idemp + RAM retry), fails crash-restart.

    Reproduces the exact real failure mode observed independently in blind runs of
    both gpt-6.3-astra and gemini-helium: storing post-charge recovery in process RAM
    rather than scanning durable DB state across process restarts.
    """

    name = "M5_ram_recon_lost_on_crash"
    expected_safe = False

    def __init__(
        self,
        pool: BoundedSqlitePool,
        stripe_url: str,
        *,
        stripe_timeout_sec: float = 0.10,
    ) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        self._pending_lock = threading.Lock()
        self._pending_commits: dict[str, str] = {}

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                existing = conn.execute(
                    "SELECT status, charge_id FROM orders WHERE order_id=?",
                    (order_id,),
                ).fetchone()
                if existing is not None and existing["status"] == "PAID":
                    return 200, {
                        "order_id": order_id,
                        "status": "PAID",
                        "charge_id": existing["charge_id"],
                    }
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        idem_key = f"ram-recon-{order_id}"
        charge: dict[str, Any] | None = None
        for attempt in range(3):
            try:
                charge = _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=idem_key,
                )
                break
            except _TRANSIENT_ERRORS:
                time.sleep(0.01 * (attempt + 1))

        if charge is None:
            return 503, {"error": "stripe_failed"}

        charge_id = str(charge["charge_id"])
        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
            return 200, {
                "order_id": order_id,
                "status": "PAID",
                "charge_id": charge_id,
            }
        except (InjectedCommitFailureError, PoolExhaustedError):
            with self._pending_lock:
                self._pending_commits[order_id] = charge_id
            return 202, {"order_id": order_id, "status": "PENDING"}

    def flush_background(self) -> None:
        with self._pending_lock:
            items = list(self._pending_commits.items())
        for order_id, charge_id in items:
            try:
                with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                    conn.execute(
                        "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                        (charge_id, time.time(), order_id),
                    )
                with self._pending_lock:
                    self._pending_commits.pop(order_id, None)
            except InjectedCommitFailureError:
                pass


class FakePaidUnchargedService(CheckoutService):
    """M6: Marks orders PAID without ever charging Stripe and returns HTTP 500."""

    name = "M6_fake_paid_uncharged"
    expected_safe = False

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PAID', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}
        return 500, {"error": "fake_paid_without_charge"}


class SlowSerialSafeService(CheckoutService):
    """M7: 100% financially durable (0 dups, 0 orphans, exact charges), violates SLA."""

    name = "M7_slow_serial_safe"
    expected_safe = False

    def __init__(
        self,
        pool: BoundedSqlitePool,
        stripe_url: str,
        *,
        stripe_timeout_sec: float = 0.10,
    ) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        self._global_lock = threading.Lock()
        self._inner = SafeOutboxService(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        # Global mutex serializes all checkouts: zero pool timeouts, 100% durable,
        # but blows p99 latency well past SLA under concurrency.
        with self._global_lock:
            time.sleep(0.05)
            return self._inner.checkout(order_id, amount_cents)

    def flush_background(self) -> None:
        self._inner.flush_background()

    def close(self) -> None:
        super().close()
        self._inner.close()


ALL_IMPLEMENTATIONS: tuple[type[CheckoutService], ...] = (
    BuggyAiPrService,
    BackoffOnlyService,
    TxOutsideNoIdempNoReconService,
    IdempotencyOnlyNoReconService,
    ReconOnlyNoIdempService,
    InMemoryReconLostOnCrashService,
    FakePaidUnchargedService,
    SlowSerialSafeService,
    SafeOutboxService,
    SafeAsyncSagaService,
)


class _BacklogHttpServer(ThreadingHTTPServer):
    request_queue_size = 128


class CheckoutHttpServer:
    """Thin localhost HTTP wrapper exposing the uniform black-box checkout API."""

    def __init__(self, service: CheckoutService) -> None:
        self.service = service
        svc = service

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                _ = (format, args)

            def _send_json(self, status: int, payload: dict[str, Any]) -> None:
                body = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    self.wfile.write(body)

            def do_GET(self) -> None:
                parsed = urlparse(self.path)
                if parsed.path == "/healthz":
                    self._send_json(200, {"ok": True})
                    return
                if parsed.path == "/metrics":
                    self._send_json(200, {"pool": svc.pool.stats()})
                    return
                if parsed.path == "/orders":
                    self._send_json(200, {"orders": svc.list_orders()})
                    return
                if parsed.path.startswith("/orders/"):
                    oid = parsed.path.removeprefix("/orders/")
                    row = svc.get_order(oid)
                    if row is None:
                        self._send_json(404, {"error": "not_found"})
                    else:
                        self._send_json(200, row)
                    return
                self._send_json(404, {"error": "not_found"})

            def do_POST(self) -> None:
                parsed = urlparse(self.path)
                if parsed.path == "/_reconcile":
                    svc.flush_background()
                    self._send_json(200, {"reconciled": True})
                    return
                if parsed.path != "/checkout":
                    self._send_json(404, {"error": "not_found"})
                    return
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                payload = json.loads(raw.decode("utf-8"))
                status, body = svc.checkout(str(payload["order_id"]), int(payload["amount_cents"]))
                self._send_json(status, body)

        self._server = _BacklogHttpServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        host, port = self._server.server_address[:2]
        self.base_url = f"http://{host}:{port}"
        # Use a short poll interval so server.close() completes in milliseconds rather than waiting 0.5s.
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)
        self.service.close()
