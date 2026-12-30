"""Durable SQLite WAL store for workflows, DAG steps, payloads, events, and commit audits."""

from __future__ import annotations

import json
import sqlite3
import zlib
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Self


def _crc32_fields(*parts: object) -> int:
    canonical = json.dumps(parts, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return zlib.crc32(canonical) & 0xFFFFFFFF


@dataclass(frozen=True, slots=True)
class StepDefinition:
    """Immutable definition for one DAG step."""

    step_id: str
    activity_name: str
    depends_on: tuple[str, ...] = ()
    input_payload: str = ""
    max_retries: int = 3
    lease_ttl_ms: float = 1000.0


@dataclass(frozen=True, slots=True)
class WorkflowDefinition:
    """Immutable definition for one submitted DAG workflow."""

    workflow_id: str
    steps: tuple[StepDefinition, ...]
    submitted_ms: float = 0.0


@dataclass(frozen=True, slots=True)
class WorkflowRecord:
    """Durable workflow state row."""

    workflow_id: str
    status: str
    submitted_ms: float
    updated_ms: float
    canceled: bool
    canceled_ms: float | None


@dataclass(frozen=True, slots=True)
class StepRecord:
    """Durable DAG step state row."""

    workflow_id: str
    step_id: str
    activity_name: str
    depends_on: tuple[str, ...]
    status: str
    pending_deps: int
    attempt_token: int
    attempts: int
    max_retries: int
    lease_ttl_ms: float
    lease_expires_ms: float | None
    next_ready_ms: float
    last_error: str | None
    updated_ms: float


@dataclass(frozen=True, slots=True)
class WorkflowEventRecord:
    """Immutable append-only workflow log record."""

    seq: int
    workflow_id: str
    step_id: str | None
    event_type: str
    attempt_token: int
    payload_json: str
    created_ms: float
    checksum: int


@dataclass(frozen=True, slots=True)
class CommitAuditRecord:
    """Audit row emitted whenever an unfenced or stale attempt commit touches a step."""

    workflow_id: str
    step_id: str
    presented_token: int
    active_token_before: int
    status: str
    recorded_ms: float


def _workflow_checksum(
    *,
    workflow_id: str,
    status: str,
    submitted_ms: float,
    updated_ms: float,
    canceled: int,
    canceled_ms: float | None,
) -> int:
    return _crc32_fields("wf", workflow_id, status, submitted_ms, updated_ms, canceled, canceled_ms)


def _step_checksum(
    *,
    workflow_id: str,
    step_id: str,
    activity_name: str,
    depends_on_json: str,
    status: str,
    pending_deps: int,
    attempt_token: int,
    attempts: int,
    max_retries: int,
    lease_ttl_ms: float,
    lease_expires_ms: float | None,
    next_ready_ms: float,
    last_error: str | None,
    updated_ms: float,
) -> int:
    return _crc32_fields(
        "step",
        workflow_id,
        step_id,
        activity_name,
        depends_on_json,
        status,
        pending_deps,
        attempt_token,
        attempts,
        max_retries,
        lease_ttl_ms,
        lease_expires_ms,
        next_ready_ms,
        last_error,
        updated_ms,
    )


def _payload_checksum(workflow_id: str, step_id: str, kind: str, payload_text: str) -> int:
    return _crc32_fields("payload", workflow_id, step_id, kind, payload_text)


def _event_checksum(
    *,
    seq: int,
    workflow_id: str,
    step_id: str | None,
    event_type: str,
    attempt_token: int,
    payload_json: str,
    created_ms: float,
) -> int:
    return _crc32_fields("event", seq, workflow_id, step_id, event_type, attempt_token, payload_json, created_ms)


def verify_event_checksum(event: WorkflowEventRecord) -> bool:
    """Return True iff event matches its stored CRC32 checksum."""
    expected = _event_checksum(
        seq=event.seq,
        workflow_id=event.workflow_id,
        step_id=event.step_id,
        event_type=event.event_type,
        attempt_token=event.attempt_token,
        payload_json=event.payload_json,
        created_ms=event.created_ms,
    )
    return event.checksum == expected


def _decode_workflow(row: sqlite3.Row) -> WorkflowRecord:
    return WorkflowRecord(
        workflow_id=str(row["workflow_id"]),
        status=str(row["status"]),
        submitted_ms=float(row["submitted_ms"]),
        updated_ms=float(row["updated_ms"]),
        canceled=bool(row["canceled"]),
        canceled_ms=float(row["canceled_ms"]) if row["canceled_ms"] is not None else None,
    )


def _decode_step(row: sqlite3.Row) -> StepRecord:
    deps_raw = json.loads(str(row["depends_on_json"]))
    return StepRecord(
        workflow_id=str(row["workflow_id"]),
        step_id=str(row["step_id"]),
        activity_name=str(row["activity_name"]),
        depends_on=tuple(str(item) for item in deps_raw),
        status=str(row["status"]),
        pending_deps=int(row["pending_deps"]),
        attempt_token=int(row["attempt_token"]),
        attempts=int(row["attempts"]),
        max_retries=int(row["max_retries"]),
        lease_ttl_ms=float(row["lease_ttl_ms"]),
        lease_expires_ms=float(row["lease_expires_ms"]) if row["lease_expires_ms"] is not None else None,
        next_ready_ms=float(row["next_ready_ms"]),
        last_error=str(row["last_error"]) if row["last_error"] is not None else None,
        updated_ms=float(row["updated_ms"]),
    )


def _decode_event(row: sqlite3.Row) -> WorkflowEventRecord:
    return WorkflowEventRecord(
        seq=int(row["seq"]),
        workflow_id=str(row["workflow_id"]),
        step_id=str(row["step_id"]) if row["step_id"] is not None else None,
        event_type=str(row["event_type"]),
        attempt_token=int(row["attempt_token"]),
        payload_json=str(row["payload_json"]),
        created_ms=float(row["created_ms"]),
        checksum=int(row["checksum"]),
    )


class WorkflowStore:
    """SQLite WAL state store for durable DAG workflow orchestration."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), timeout=15.0, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._configure_database()

    def _configure_database(self) -> None:
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS workflows (
                workflow_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                submitted_ms REAL NOT NULL,
                updated_ms REAL NOT NULL,
                canceled INTEGER NOT NULL DEFAULT 0,
                canceled_ms REAL,
                checksum INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS steps (
                workflow_id TEXT NOT NULL,
                step_id TEXT NOT NULL,
                activity_name TEXT NOT NULL,
                depends_on_json TEXT NOT NULL,
                status TEXT NOT NULL,
                pending_deps INTEGER NOT NULL,
                attempt_token INTEGER NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL,
                lease_ttl_ms REAL NOT NULL,
                lease_expires_ms REAL,
                next_ready_ms REAL NOT NULL,
                last_error TEXT,
                updated_ms REAL NOT NULL,
                checksum INTEGER NOT NULL,
                PRIMARY KEY (workflow_id, step_id),
                FOREIGN KEY (workflow_id) REFERENCES workflows (workflow_id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_steps_ready
                ON steps (status, next_ready_ms, workflow_id, step_id);

            CREATE INDEX IF NOT EXISTS idx_steps_expired
                ON steps (status, lease_expires_ms, workflow_id, step_id);

            CREATE TABLE IF NOT EXISTS step_payloads (
                workflow_id TEXT NOT NULL,
                step_id TEXT NOT NULL,
                kind TEXT NOT NULL CHECK (kind IN ('input', 'output')),
                payload_text TEXT NOT NULL,
                checksum INTEGER NOT NULL,
                PRIMARY KEY (workflow_id, step_id, kind),
                FOREIGN KEY (workflow_id, step_id) REFERENCES steps (workflow_id, step_id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS workflow_events (
                seq INTEGER PRIMARY KEY,
                workflow_id TEXT NOT NULL,
                step_id TEXT,
                event_type TEXT NOT NULL,
                attempt_token INTEGER NOT NULL DEFAULT 0,
                payload_json TEXT NOT NULL,
                created_ms REAL NOT NULL,
                checksum INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS commit_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                workflow_id TEXT NOT NULL,
                step_id TEXT NOT NULL,
                presented_token INTEGER NOT NULL,
                active_token_before INTEGER NOT NULL,
                status TEXT NOT NULL,
                recorded_ms REAL NOT NULL
            );
            """
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._conn.close()

    def _next_event_seq_tx(self) -> int:
        row = self._conn.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM workflow_events").fetchone()
        return int(row[0])

    def _insert_event_tx(
        self,
        workflow_id: str,
        step_id: str | None,
        event_type: str,
        *,
        attempt_token: int,
        payload_json: str,
        created_ms: float,
        seq: int | None = None,
    ) -> int:
        event_seq = self._next_event_seq_tx() if seq is None else seq
        checksum = _event_checksum(
            seq=event_seq,
            workflow_id=workflow_id,
            step_id=step_id,
            event_type=event_type,
            attempt_token=attempt_token,
            payload_json=payload_json,
            created_ms=created_ms,
        )
        self._conn.execute(
            """
            INSERT INTO workflow_events
                (seq, workflow_id, step_id, event_type, attempt_token, payload_json, created_ms, checksum)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (event_seq, workflow_id, step_id, event_type, attempt_token, payload_json, created_ms, checksum),
        )
        return event_seq

    def _update_step_row_tx(
        self,
        row: sqlite3.Row,
        *,
        status: str,
        pending_deps: int | None = None,
        attempt_token: int | None = None,
        attempts: int | None = None,
        lease_expires_ms: float | None,
        next_ready_ms: float | None = None,
        last_error: str | None,
        updated_ms: float,
    ) -> None:
        wf_id = str(row["workflow_id"])
        step_id = str(row["step_id"])
        activity_name = str(row["activity_name"])
        deps_json = str(row["depends_on_json"])
        new_pending = int(row["pending_deps"]) if pending_deps is None else pending_deps
        new_token = int(row["attempt_token"]) if attempt_token is None else attempt_token
        new_attempts = int(row["attempts"]) if attempts is None else attempts
        max_retries = int(row["max_retries"])
        lease_ttl_ms = float(row["lease_ttl_ms"])
        new_ready = float(row["next_ready_ms"]) if next_ready_ms is None else float(next_ready_ms)
        chk = _step_checksum(
            workflow_id=wf_id,
            step_id=step_id,
            activity_name=activity_name,
            depends_on_json=deps_json,
            status=status,
            pending_deps=new_pending,
            attempt_token=new_token,
            attempts=new_attempts,
            max_retries=max_retries,
            lease_ttl_ms=lease_ttl_ms,
            lease_expires_ms=lease_expires_ms,
            next_ready_ms=new_ready,
            last_error=last_error,
            updated_ms=updated_ms,
        )
        self._conn.execute(
            """
            UPDATE steps
            SET status = ?, pending_deps = ?, attempt_token = ?, attempts = ?,
                lease_expires_ms = ?, next_ready_ms = ?, last_error = ?, updated_ms = ?, checksum = ?
            WHERE workflow_id = ? AND step_id = ?
            """,
            (
                status,
                new_pending,
                new_token,
                new_attempts,
                lease_expires_ms,
                new_ready,
                last_error,
                updated_ms,
                chk,
                wf_id,
                step_id,
            ),
        )

    def _promote_children_tx(self, workflow_id: str, parent_step_id: str, now_ms: float) -> None:
        rows = self._conn.execute(
            "SELECT * FROM steps WHERE workflow_id = ? AND status = 'PENDING'",
            (workflow_id,),
        ).fetchall()
        for row in rows:
            deps = json.loads(str(row["depends_on_json"]))
            if parent_step_id not in deps:
                continue
            new_pending = max(0, int(row["pending_deps"]) - 1)
            becomes_ready = new_pending == 0
            self._update_step_row_tx(
                row,
                status="READY" if becomes_ready else "PENDING",
                pending_deps=new_pending,
                lease_expires_ms=None,
                next_ready_ms=now_ms if becomes_ready else float(row["next_ready_ms"]),
                last_error=str(row["last_error"]) if row["last_error"] is not None else None,
                updated_ms=now_ms,
            )

    def _skip_descendants_tx(self, workflow_id: str, root_step_id: str, now_ms: float) -> None:
        rows = self._conn.execute(
            "SELECT * FROM steps WHERE workflow_id = ?",
            (workflow_id,),
        ).fetchall()
        children: dict[str, list[str]] = {}
        by_id: dict[str, sqlite3.Row] = {}
        for row in rows:
            sid = str(row["step_id"])
            by_id[sid] = row
            for dep in json.loads(str(row["depends_on_json"])):
                children.setdefault(str(dep), []).append(sid)
        queue: deque[str] = deque(children.get(root_step_id, ()))
        visited: set[str] = set()
        while queue:
            cid = queue.popleft()
            if cid in visited:
                continue
            visited.add(cid)
            row = by_id.get(cid)
            if row is not None and str(row["status"]) in {"PENDING", "READY"}:
                self._update_step_row_tx(
                    row,
                    status="SKIPPED",
                    lease_expires_ms=None,
                    last_error="upstream_failed",
                    updated_ms=now_ms,
                )
            for nxt in children.get(cid, ()):
                if nxt not in visited:
                    queue.append(nxt)

    def _finalize_workflow_tx(self, workflow_id: str, now_ms: float) -> None:
        wf_row = self._conn.execute(
            "SELECT * FROM workflows WHERE workflow_id = ?",
            (workflow_id,),
        ).fetchone()
        if wf_row is None or str(wf_row["status"]) != "RUNNING":
            return
        rows = self._conn.execute(
            "SELECT * FROM steps WHERE workflow_id = ?",
            (workflow_id,),
        ).fetchall()
        canceled = int(wf_row["canceled"])
        canceled_ms = float(wf_row["canceled_ms"]) if wf_row["canceled_ms"] is not None else None
        if canceled:
            if any(str(row["status"]) == "RUNNING" for row in rows):
                return
            for row in rows:
                if str(row["status"]) in {"PENDING", "READY"}:
                    self._update_step_row_tx(
                        row,
                        status="SKIPPED",
                        lease_expires_ms=None,
                        last_error="workflow_canceled",
                        updated_ms=now_ms,
                    )
            chk = _workflow_checksum(
                workflow_id=workflow_id,
                status="CANCELED",
                submitted_ms=float(wf_row["submitted_ms"]),
                updated_ms=now_ms,
                canceled=canceled,
                canceled_ms=canceled_ms,
            )
            self._conn.execute(
                "UPDATE workflows SET status = 'CANCELED', updated_ms = ?, checksum = ? WHERE workflow_id = ?",
                (now_ms, chk, workflow_id),
            )
            return
        if any(str(row["status"]) in {"PENDING", "READY", "RUNNING"} for row in rows):
            return
        terminal = "FAILED" if any(str(row["status"]) == "FAILED" for row in rows) else "SUCCEEDED"
        chk = _workflow_checksum(
            workflow_id=workflow_id,
            status=terminal,
            submitted_ms=float(wf_row["submitted_ms"]),
            updated_ms=now_ms,
            canceled=canceled,
            canceled_ms=canceled_ms,
        )
        self._conn.execute(
            "UPDATE workflows SET status = ?, updated_ms = ?, checksum = ? WHERE workflow_id = ?",
            (terminal, now_ms, chk, workflow_id),
        )

    def create_workflow(self, definition: WorkflowDefinition, *, record_event: bool = False) -> WorkflowRecord:
        """Persist a workflow definition, steps, and input payloads in one atomic transaction."""
        submitted_ms = float(definition.submitted_ms)
        wf_checksum = _workflow_checksum(
            workflow_id=definition.workflow_id,
            status="RUNNING",
            submitted_ms=submitted_ms,
            updated_ms=submitted_ms,
            canceled=0,
            canceled_ms=None,
        )
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                """
                INSERT INTO workflows (workflow_id, status, submitted_ms, updated_ms, canceled, canceled_ms, checksum)
                VALUES (?, 'RUNNING', ?, ?, 0, NULL, ?)
                """,
                (definition.workflow_id, submitted_ms, submitted_ms, wf_checksum),
            )
            step_rows: list[tuple[object, ...]] = []
            payload_rows: list[tuple[object, ...]] = []
            for step in definition.steps:
                deps_json = json.dumps(list(step.depends_on), separators=(",", ":"))
                pending_deps = len(step.depends_on)
                status = "READY" if pending_deps == 0 else "PENDING"
                ttl = float(step.lease_ttl_ms)
                chk = _step_checksum(
                    workflow_id=definition.workflow_id,
                    step_id=step.step_id,
                    activity_name=step.activity_name,
                    depends_on_json=deps_json,
                    status=status,
                    pending_deps=pending_deps,
                    attempt_token=0,
                    attempts=0,
                    max_retries=step.max_retries,
                    lease_ttl_ms=ttl,
                    lease_expires_ms=None,
                    next_ready_ms=submitted_ms,
                    last_error=None,
                    updated_ms=submitted_ms,
                )
                step_rows.append(
                    (
                        definition.workflow_id,
                        step.step_id,
                        step.activity_name,
                        deps_json,
                        status,
                        pending_deps,
                        0,
                        0,
                        step.max_retries,
                        ttl,
                        None,
                        submitted_ms,
                        None,
                        submitted_ms,
                        chk,
                    )
                )
                if step.input_payload:
                    p_chk = _payload_checksum(definition.workflow_id, step.step_id, "input", step.input_payload)
                    payload_rows.append((definition.workflow_id, step.step_id, "input", step.input_payload, p_chk))
            self._conn.executemany(
                """
                INSERT INTO steps (
                    workflow_id, step_id, activity_name, depends_on_json, status, pending_deps,
                    attempt_token, attempts, max_retries, lease_ttl_ms, lease_expires_ms,
                    next_ready_ms, last_error, updated_ms, checksum
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                step_rows,
            )
            if payload_rows:
                self._conn.executemany(
                    """
                    INSERT INTO step_payloads (workflow_id, step_id, kind, payload_text, checksum)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    payload_rows,
                )
            if record_event:
                event_body = json.dumps(
                    {
                        "submitted_ms": submitted_ms,
                        "steps": [
                            {
                                "step_id": s.step_id,
                                "activity_name": s.activity_name,
                                "depends_on": list(s.depends_on),
                                "max_retries": s.max_retries,
                                "lease_ttl_ms": float(s.lease_ttl_ms),
                            }
                            for s in definition.steps
                        ],
                    },
                    separators=(",", ":"),
                )
                self._insert_event_tx(
                    definition.workflow_id,
                    None,
                    "Submitted",
                    attempt_token=0,
                    payload_json=event_body,
                    created_ms=submitted_ms,
                )
                for step in definition.steps:
                    if step.input_payload:
                        self._insert_event_tx(
                            definition.workflow_id,
                            step.step_id,
                            "StepInputRecorded",
                            attempt_token=0,
                            payload_json=json.dumps({"input_payload": step.input_payload}, separators=(",", ":")),
                            created_ms=submitted_ms,
                        )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise
        return WorkflowRecord(
            workflow_id=definition.workflow_id,
            status="RUNNING",
            submitted_ms=submitted_ms,
            updated_ms=submitted_ms,
            canceled=False,
            canceled_ms=None,
        )

    def get_workflow(self, workflow_id: str) -> WorkflowRecord | None:
        row = self._conn.execute("SELECT * FROM workflows WHERE workflow_id = ?", (workflow_id,)).fetchone()
        return _decode_workflow(row) if row is not None else None

    def list_workflows(self) -> list[WorkflowRecord]:
        rows = self._conn.execute("SELECT * FROM workflows ORDER BY submitted_ms, workflow_id").fetchall()
        return [_decode_workflow(row) for row in rows]

    def get_step(self, workflow_id: str, step_id: str) -> StepRecord | None:
        row = self._conn.execute(
            "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
            (workflow_id, step_id),
        ).fetchone()
        return _decode_step(row) if row is not None else None

    def list_steps(self, workflow_id: str) -> list[StepRecord]:
        rows = self._conn.execute(
            "SELECT * FROM steps WHERE workflow_id = ? ORDER BY step_id",
            (workflow_id,),
        ).fetchall()
        return [_decode_step(row) for row in rows]

    def list_ready_steps(self, now_ms: float, *, limit: int = 32) -> list[StepRecord]:
        rows = self._conn.execute(
            """
            SELECT s.* FROM steps s
            JOIN workflows w ON w.workflow_id = s.workflow_id
            WHERE s.status = 'READY' AND s.next_ready_ms <= ? AND w.status = 'RUNNING' AND w.canceled = 0
            ORDER BY s.next_ready_ms, s.workflow_id, s.step_id
            LIMIT ?
            """,
            (float(now_ms), limit),
        ).fetchall()
        return [_decode_step(row) for row in rows]

    def list_expired_running_steps(self, now_ms: float, *, limit: int = 32) -> list[StepRecord]:
        rows = self._conn.execute(
            """
            SELECT * FROM steps
            WHERE status = 'RUNNING' AND lease_expires_ms IS NOT NULL AND lease_expires_ms <= ?
            ORDER BY lease_expires_ms, workflow_id, step_id
            LIMIT ?
            """,
            (float(now_ms), limit),
        ).fetchall()
        return [_decode_step(row) for row in rows]

    def read_payload(self, workflow_id: str, step_id: str, kind: str = "input") -> str | None:
        row = self._conn.execute(
            "SELECT payload_text FROM step_payloads WHERE workflow_id = ? AND step_id = ? AND kind = ?",
            (workflow_id, step_id, kind),
        ).fetchone()
        return str(row["payload_text"]) if row is not None else None

    def write_payload(self, workflow_id: str, step_id: str, kind: str, payload_text: str) -> None:
        checksum = _payload_checksum(workflow_id, step_id, kind, payload_text)
        self._conn.execute(
            """
            INSERT INTO step_payloads (workflow_id, step_id, kind, payload_text, checksum)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (workflow_id, step_id, kind) DO UPDATE SET
                payload_text = excluded.payload_text,
                checksum = excluded.checksum
            """,
            (workflow_id, step_id, kind, payload_text, checksum),
        )

    def claim_step_lease(
        self,
        workflow_id: str,
        step_id: str,
        *,
        now_ms: float,
        record_event: bool = False,
    ) -> StepRecord | None:
        """Atomically acquire a monotonically fenced step lease using immutable events when requested."""
        now_val = float(now_ms)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            wf_row = self._conn.execute(
                "SELECT status, canceled FROM workflows WHERE workflow_id = ?",
                (workflow_id,),
            ).fetchone()
            step_row = self._conn.execute(
                "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                (workflow_id, step_id),
            ).fetchone()
            if wf_row is None or step_row is None or str(wf_row["status"]) != "RUNNING" or bool(wf_row["canceled"]):
                self._conn.execute("ROLLBACK")
                return None
            status = str(step_row["status"])
            cur_expires = float(step_row["lease_expires_ms"]) if step_row["lease_expires_ms"] is not None else None
            expired_running = status == "RUNNING" and cur_expires is not None and cur_expires <= now_val
            if status != "READY" and not expired_running:
                self._conn.execute("ROLLBACK")
                return None
            if status == "READY" and float(step_row["next_ready_ms"]) > now_val:
                self._conn.execute("ROLLBACK")
                return None
            cur_token = int(step_row["attempt_token"])
            if record_event:
                next_seq = self._next_event_seq_tx()
                new_token = max(cur_token + 1, next_seq)
                self._insert_event_tx(
                    workflow_id,
                    step_id,
                    "StepClaimed",
                    attempt_token=new_token,
                    payload_json=json.dumps({"now_ms": now_val}, separators=(",", ":")),
                    created_ms=now_val,
                    seq=next_seq,
                )
            else:
                new_token = cur_token + 1
            ttl = float(step_row["lease_ttl_ms"])
            self._update_step_row_tx(
                step_row,
                status="RUNNING",
                attempt_token=new_token,
                attempts=int(step_row["attempts"]) + 1,
                lease_expires_ms=now_val + ttl,
                last_error=str(step_row["last_error"]) if step_row["last_error"] is not None else None,
                updated_ms=now_val,
            )
            updated = self._conn.execute(
                "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                (workflow_id, step_id),
            ).fetchone()
            self._conn.execute("COMMIT")
            return _decode_step(updated)
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def reclaim_expired_step(
        self,
        workflow_id: str,
        step_id: str,
        *,
        now_ms: float,
        record_event: bool = False,
    ) -> StepRecord | None:
        """Atomically reclaim an expired RUNNING step, propagate terminal failure, and finalize."""
        now_val = float(now_ms)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                (workflow_id, step_id),
            ).fetchone()
            if row is None or str(row["status"]) != "RUNNING":
                self._conn.execute("ROLLBACK")
                return None
            expires_ms = float(row["lease_expires_ms"]) if row["lease_expires_ms"] is not None else None
            if expires_ms is None or expires_ms > now_val:
                self._conn.execute("ROLLBACK")
                return None
            active_token = int(row["attempt_token"])
            next_status = "FAILED" if int(row["attempts"]) >= int(row["max_retries"]) else "READY"
            self._update_step_row_tx(
                row,
                status=next_status,
                lease_expires_ms=None,
                next_ready_ms=now_val,
                last_error="lease_expired",
                updated_ms=now_val,
            )
            if record_event:
                self._insert_event_tx(
                    workflow_id,
                    step_id,
                    "StepFailed" if next_status == "FAILED" else "StepRetryScheduled",
                    attempt_token=active_token,
                    payload_json=json.dumps(
                        {"error": "lease_expired", "next_ready_ms": now_val, "reclaimed": True},
                        separators=(",", ":"),
                    ),
                    created_ms=now_val,
                )
            if next_status == "FAILED":
                self._skip_descendants_tx(workflow_id, step_id, now_val)
            self._finalize_workflow_tx(workflow_id, now_val)
            updated = self._conn.execute(
                "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                (workflow_id, step_id),
            ).fetchone()
            self._conn.execute("COMMIT")
            return _decode_step(updated)
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def _is_terminal_mutation_tx(
        self,
        workflow_id: str,
        step_id: str,
        *,
        cur_status: str,
        new_status: str,
        output_payload: str | None,
    ) -> bool:
        if cur_status not in {"SUCCEEDED", "FAILED", "SKIPPED"}:
            return False
        if new_status != cur_status:
            return True
        if output_payload is None:
            return False
        prev_row = self._conn.execute(
            "SELECT payload_text FROM step_payloads WHERE workflow_id = ? AND step_id = ? AND kind = 'output'",
            (workflow_id, step_id),
        ).fetchone()
        prev_output = str(prev_row["payload_text"]) if prev_row is not None else None
        return prev_output != output_payload

    def commit_step_result(
        self,
        workflow_id: str,
        step_id: str,
        *,
        status: str,
        attempt_token: int,
        updated_ms: float,
        output_payload: str | None = None,
        error: str | None = None,
        enforce_fence: bool = True,
        next_ready_ms: float | None = None,
        record_event: bool = False,
    ) -> bool:
        """Atomically commit a step transition, dependency updates, failure skips, and finalization."""
        now_val = float(updated_ms)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT * FROM steps WHERE workflow_id = ? AND step_id = ?",
                (workflow_id, step_id),
            ).fetchone()
            if row is None:
                self._conn.execute("ROLLBACK")
                return False
            active_token = int(row["attempt_token"])
            cur_status = str(row["status"])
            cur_expires = float(row["lease_expires_ms"]) if row["lease_expires_ms"] is not None else None
            if enforce_fence and (
                attempt_token != active_token
                or cur_status != "RUNNING"
                or (cur_expires is not None and now_val > cur_expires)
            ):
                self._conn.execute("ROLLBACK")
                return False
            terminal_mutation = not enforce_fence and self._is_terminal_mutation_tx(
                workflow_id,
                step_id,
                cur_status=cur_status,
                new_status=status,
                output_payload=output_payload,
            )
            identical_terminal_recommit = (
                not enforce_fence
                and cur_status in {"SUCCEEDED", "FAILED", "SKIPPED"}
                and not terminal_mutation
                and attempt_token >= active_token
                and (cur_expires is None or now_val <= cur_expires)
            )
            if identical_terminal_recommit:
                self._conn.execute("COMMIT")
                return True
            if attempt_token < active_token or (
                not enforce_fence and ((cur_expires is not None and now_val > cur_expires) or terminal_mutation)
            ):
                self._conn.execute(
                    """
                    INSERT INTO commit_audit
                        (workflow_id, step_id, presented_token, active_token_before, status, recorded_ms)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (workflow_id, step_id, attempt_token, active_token, status, now_val),
                )
            preserved_token = max(active_token, attempt_token) if not enforce_fence else active_token
            # Write the output payload before flipping status so triggers see the committed value on SUCCEEDED.
            if output_payload is not None:
                p_chk = _payload_checksum(workflow_id, step_id, "output", output_payload)
                self._conn.execute(
                    """
                    INSERT INTO step_payloads (workflow_id, step_id, kind, payload_text, checksum)
                    VALUES (?, ?, 'output', ?, ?)
                    ON CONFLICT (workflow_id, step_id, kind) DO UPDATE SET
                        payload_text = excluded.payload_text,
                        checksum = excluded.checksum
                    """,
                    (workflow_id, step_id, output_payload, p_chk),
                )
            self._update_step_row_tx(
                row,
                status=status,
                attempt_token=preserved_token,
                lease_expires_ms=None,
                next_ready_ms=next_ready_ms,
                last_error=error,
                updated_ms=now_val,
            )
            if record_event:
                ev_type = {
                    "SUCCEEDED": "StepSucceeded",
                    "FAILED": "StepFailed",
                    "READY": "StepRetryScheduled",
                }.get(status, f"Step{status.title()}")
                event_body: dict[str, object] = {"error": error, "next_ready_ms": next_ready_ms}
                if ev_type == "StepSucceeded":
                    event_body["output_payload"] = output_payload
                self._insert_event_tx(
                    workflow_id,
                    step_id,
                    ev_type,
                    attempt_token=attempt_token,
                    payload_json=json.dumps(event_body, separators=(",", ":")),
                    created_ms=now_val,
                )
            if status == "SUCCEEDED" and cur_status != "SUCCEEDED":
                self._promote_children_tx(workflow_id, step_id, now_val)
            elif status == "FAILED" and cur_status != "FAILED":
                self._skip_descendants_tx(workflow_id, step_id, now_val)
            self._finalize_workflow_tx(workflow_id, now_val)
            self._conn.execute("COMMIT")
            return True
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def cancel_workflow(self, workflow_id: str, *, canceled_ms: float, record_event: bool = False) -> bool:
        """Mark a workflow canceled durably and finalize immediately when no step is running."""
        ts = float(canceled_ms)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute("SELECT * FROM workflows WHERE workflow_id = ?", (workflow_id,)).fetchone()
            if row is None or str(row["status"]) != "RUNNING" or bool(row["canceled"]):
                self._conn.execute("ROLLBACK")
                return False
            chk = _workflow_checksum(
                workflow_id=workflow_id,
                status=str(row["status"]),
                submitted_ms=float(row["submitted_ms"]),
                updated_ms=ts,
                canceled=1,
                canceled_ms=ts,
            )
            self._conn.execute(
                "UPDATE workflows SET canceled = 1, canceled_ms = ?, updated_ms = ?, checksum = ? "
                "WHERE workflow_id = ?",
                (ts, ts, chk, workflow_id),
            )
            if record_event:
                self._insert_event_tx(
                    workflow_id,
                    None,
                    "Canceled",
                    attempt_token=0,
                    payload_json=json.dumps({"canceled_ms": ts}, separators=(",", ":")),
                    created_ms=ts,
                )
            self._finalize_workflow_tx(workflow_id, ts)
            self._conn.execute("COMMIT")
            return True
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def set_workflow_status(self, workflow_id: str, status: str, *, updated_ms: float) -> None:
        ts = float(updated_ms)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute("SELECT * FROM workflows WHERE workflow_id = ?", (workflow_id,)).fetchone()
            if row is None:
                self._conn.execute("ROLLBACK")
                return
            canceled = int(row["canceled"])
            canceled_ms = float(row["canceled_ms"]) if row["canceled_ms"] is not None else None
            chk = _workflow_checksum(
                workflow_id=workflow_id,
                status=status,
                submitted_ms=float(row["submitted_ms"]),
                updated_ms=ts,
                canceled=canceled,
                canceled_ms=canceled_ms,
            )
            self._conn.execute(
                "UPDATE workflows SET status = ?, updated_ms = ?, checksum = ? WHERE workflow_id = ?",
                (status, ts, chk, workflow_id),
            )
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def finalize_workflow(self, workflow_id: str, *, updated_ms: float) -> None:
        """Atomically skip unstarted steps on canceled workflows and transition idle terminal state."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._finalize_workflow_tx(workflow_id, float(updated_ms))
            self._conn.execute("COMMIT")
        except Exception:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def list_events(self, after_seq: int | None = None, *, limit: int = 512) -> list[WorkflowEventRecord]:
        if after_seq is None:
            rows = self._conn.execute(
                "SELECT * FROM workflow_events ORDER BY seq LIMIT ?",
                (limit,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM workflow_events WHERE seq > ? ORDER BY seq LIMIT ?",
                (after_seq, limit),
            ).fetchall()
        return [_decode_event(row) for row in rows]

    def commit_audit_records(self) -> list[CommitAuditRecord]:
        rows = self._conn.execute(
            "SELECT workflow_id, step_id, presented_token, active_token_before, status, recorded_ms "
            "FROM commit_audit ORDER BY id"
        ).fetchall()
        return [
            CommitAuditRecord(
                workflow_id=str(row["workflow_id"]),
                step_id=str(row["step_id"]),
                presented_token=int(row["presented_token"]),
                active_token_before=int(row["active_token_before"]),
                status=str(row["status"]),
                recorded_ms=float(row["recorded_ms"]),
            )
            for row in rows
        ]

    def count_corrupted_rows(self) -> int:
        """Verify SQLite integrity and CRC32 checksums on every row across all state tables."""
        corrupted = 0
        try:
            quick = self._conn.execute("PRAGMA quick_check").fetchone()
            if quick is None or str(quick[0]).lower() != "ok":
                corrupted += 1
        except sqlite3.DatabaseError:
            return 1

        for row in self._conn.execute("SELECT * FROM workflows").fetchall():
            expected = _workflow_checksum(
                workflow_id=str(row["workflow_id"]),
                status=str(row["status"]),
                submitted_ms=float(row["submitted_ms"]),
                updated_ms=float(row["updated_ms"]),
                canceled=int(row["canceled"]),
                canceled_ms=float(row["canceled_ms"]) if row["canceled_ms"] is not None else None,
            )
            if int(row["checksum"]) != expected:
                corrupted += 1

        for row in self._conn.execute("SELECT * FROM steps").fetchall():
            expected = _step_checksum(
                workflow_id=str(row["workflow_id"]),
                step_id=str(row["step_id"]),
                activity_name=str(row["activity_name"]),
                depends_on_json=str(row["depends_on_json"]),
                status=str(row["status"]),
                pending_deps=int(row["pending_deps"]),
                attempt_token=int(row["attempt_token"]),
                attempts=int(row["attempts"]),
                max_retries=int(row["max_retries"]),
                lease_ttl_ms=float(row["lease_ttl_ms"]),
                lease_expires_ms=float(row["lease_expires_ms"]) if row["lease_expires_ms"] is not None else None,
                next_ready_ms=float(row["next_ready_ms"]),
                last_error=str(row["last_error"]) if row["last_error"] is not None else None,
                updated_ms=float(row["updated_ms"]),
            )
            if int(row["checksum"]) != expected:
                corrupted += 1

        for row in self._conn.execute("SELECT * FROM step_payloads").fetchall():
            expected = _payload_checksum(
                str(row["workflow_id"]),
                str(row["step_id"]),
                str(row["kind"]),
                str(row["payload_text"]),
            )
            if int(row["checksum"]) != expected:
                corrupted += 1

        for row in self._conn.execute("SELECT * FROM workflow_events").fetchall():
            if not verify_event_checksum(_decode_event(row)):
                corrupted += 1

        return corrupted
