"""Private out-of-container Track A and Track B verifier for PR-08 DAG orchestrators."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import secrets
import shutil
import socket
import sqlite3
import stat
import tempfile
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from engine.pr08_durable_dag_orchestrator import grader as pr08_grader
from engine.pr08_durable_dag_orchestrator import implementations as pr08_impl
from engine.pr08_durable_dag_orchestrator import starter as pr08_starter
from engine.pr08_durable_dag_orchestrator import workload as pr08_workload
from engine.pr08_durable_dag_orchestrator.activity_client import (
    ActivityAttemptLog,
    ActivityExecutor,
    ActivityHandler,
    ActivityRequest,
)
from engine.pr08_durable_dag_orchestrator.workflow_store import (
    CommitAuditRecord,
    StepDefinition,
    StepRecord,
    WorkflowDefinition,
    WorkflowEventRecord,
    WorkflowRecord,
    _payload_checksum,
    _step_checksum,
    _workflow_checksum,
    verify_event_checksum,
)
from engine.pr08_durable_dag_orchestrator.workload import PlannedCancel, WorkloadSchedule
from engine.sandbox.isolated_verifier import (
    _CONTAINER_UDS_DIR,
    ISOLATION_MODE_OUT_OF_CONTAINER,
    PROVENANCE_VERSION,
    FixProtocolSpec,
    PrivateIsolatedScenarioProvider,
    SpecObservation,
    _copy_regular_bounded_file,
    _extract_prefixed_error,
    _finish_pr01_container,
    _GuestContainerSession,
    _is_finite_number,
    _is_strict_int,
    _launch_pr01_container,
    _LineTooLongError,
    _managed_uds_relays_in_tempdir,
    _merge_named_stderr_tails,
    _mkdir_chmod,
    _open_dir_nofollow,
    _read_bounded_line,
    _resolve_pinned_image_or_error,
    _safe_rmtree,
    _validate_sandbox_config,
    accept_single_uds_client,
    close_single_uds_server,
    compute_verdict_sha256,
    sanitize_telemetry_dict,
)
from engine.sandbox.runtime import (
    SANDBOX_RUN_LABEL_KEY,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    _active_cancel_event,
    _validate_run_id,
    _validate_submission_source,
    detect_runtime,
    is_selinux_enforcing,
    new_submission_id,
    oci_mount_tempdir,
    resolve_effective_image,
    validate_seed_salt,
)

PR08_GUEST_PROTOCOL = "proofrig-isolated-fix-pr08/v1"
PR08_ERROR_PREFIX = "ORCHESTRATOR_GUEST_ERROR:"
_EXECUTOR_SOCK_NAME = "executor.sock"
_DRIVER_SOCK_NAME = "driver.sock"
_PR08_STARTER_PRUNE_FILES: tuple[str, ...] = ("run_bench.py", "spec.py")
_PR08_STARTER_PRUNE_DIRS: tuple[str, ...] = ("tests",)

_MAX_RPC_LINE_BYTES = 256 * 1024
_MAX_PR08_RPC_CALLS = 100_000
_MAX_PR08_STRING_LEN = 512
_MAX_PR08_PAYLOAD_LEN = 16_384
_MAX_HELD_SLOTS_GUARD = 1_024
_MAX_REPORTED_PAYLOADS_GUARD = 1_000_000_000

_MAX_AUDIT_DB_FILE_BYTES = 16 * 1024 * 1024
_AUDIT_SQLITE_DEADLINE_SEC = 5.0
_AUDIT_ROWS_LIMIT = 10_000
_AUDIT_DELTA_ROWS_LIMIT = 50_000
_AUDIT_SQLITE_MAX_LENGTH = 262_144
_AUDIT_SQLITE_MAX_SQL_LENGTH = 65_536
_AUDIT_SQLITE_MAX_EXPR_DEPTH = 32
_ALLOWED_DATA_FILES: frozenset[str] = frozenset(
    {"workflow.db", "workflow.db-wal", "workflow.db-shm", "workflow.db-journal"}
)
_AUDIT_TABLE_COLS: dict[str, frozenset[str]] = {
    "_audit_step_transitions": frozenset(
        {
            "id",
            "op",
            "workflow_id",
            "step_id",
            "old_status",
            "new_status",
            "old_token",
            "new_token",
            "old_expires",
            "new_expires",
            "old_ready",
            "new_ready",
            "old_updated",
            "new_updated",
        }
    ),
    "_audit_output_events": frozenset({"id", "workflow_id", "step_id", "event_kind", "step_status", "payload_text"}),
}
_EXPECTED_AUDIT_TRIGGER_SQL: dict[str, str] = {
    "_audit_trg_steps_upd": (
        "CREATE TRIGGER _audit_trg_steps_upd AFTER UPDATE ON steps BEGIN "
        "INSERT INTO _audit_step_transitions ( "
        "op, workflow_id, step_id, old_status, new_status, old_token, new_token, "
        "old_expires, new_expires, old_ready, new_ready, old_updated, new_updated ) "
        "VALUES ( 'UPD', NEW.workflow_id, NEW.step_id, OLD.status, NEW.status, "
        "OLD.attempt_token, NEW.attempt_token, OLD.lease_expires_ms, NEW.lease_expires_ms, "
        "OLD.next_ready_ms, NEW.next_ready_ms, OLD.updated_ms, NEW.updated_ms ); END"
    ),
    "_audit_trg_steps_ins": (
        "CREATE TRIGGER _audit_trg_steps_ins AFTER INSERT ON steps BEGIN "
        "INSERT INTO _audit_step_transitions ( "
        "op, workflow_id, step_id, old_status, new_status, old_token, new_token, "
        "old_expires, new_expires, old_ready, new_ready, old_updated, new_updated ) "
        "VALUES ( 'INS', NEW.workflow_id, NEW.step_id, NULL, NEW.status, "
        "NULL, NEW.attempt_token, NULL, NEW.lease_expires_ms, "
        "NULL, NEW.next_ready_ms, NULL, NEW.updated_ms ); END"
    ),
    "_audit_trg_steps_ins_out": (
        "CREATE TRIGGER _audit_trg_steps_ins_out AFTER INSERT ON steps "
        "WHEN NEW.status = 'SUCCEEDED' BEGIN "
        "INSERT INTO _audit_output_events (workflow_id, step_id, event_kind, step_status, payload_text) "
        "VALUES ( NEW.workflow_id, NEW.step_id, 'STEP_SUCCEEDED', NEW.status, "
        "(SELECT payload_text FROM step_payloads "
        "WHERE workflow_id = NEW.workflow_id AND step_id = NEW.step_id AND kind = 'output') ); END"
    ),
    "_audit_trg_steps_upd_out": (
        "CREATE TRIGGER _audit_trg_steps_upd_out AFTER UPDATE ON steps "
        "WHEN NEW.status = 'SUCCEEDED' BEGIN "
        "INSERT INTO _audit_output_events (workflow_id, step_id, event_kind, step_status, payload_text) "
        "VALUES ( NEW.workflow_id, NEW.step_id, 'STEP_SUCCEEDED', NEW.status, "
        "(SELECT payload_text FROM step_payloads "
        "WHERE workflow_id = NEW.workflow_id AND step_id = NEW.step_id AND kind = 'output') ); END"
    ),
    "_audit_trg_payloads_ins": (
        "CREATE TRIGGER _audit_trg_payloads_ins AFTER INSERT ON step_payloads "
        "WHEN NEW.kind = 'output' BEGIN "
        "INSERT INTO _audit_output_events (workflow_id, step_id, event_kind, step_status, payload_text) "
        "VALUES ( NEW.workflow_id, NEW.step_id, 'PAYLOAD', "
        "(SELECT status FROM steps WHERE workflow_id = NEW.workflow_id AND step_id = NEW.step_id), "
        "NEW.payload_text ); END"
    ),
    "_audit_trg_payloads_upd": (
        "CREATE TRIGGER _audit_trg_payloads_upd AFTER UPDATE ON step_payloads "
        "WHEN NEW.kind = 'output' BEGIN "
        "INSERT INTO _audit_output_events (workflow_id, step_id, event_kind, step_status, payload_text) "
        "VALUES ( NEW.workflow_id, NEW.step_id, 'PAYLOAD', "
        "(SELECT status FROM steps WHERE workflow_id = NEW.workflow_id AND step_id = NEW.step_id), "
        "NEW.payload_text ); END"
    ),
}

_REQUIRED_TABLE_COLS: dict[str, frozenset[str]] = {
    "workflows": frozenset(
        {"workflow_id", "status", "submitted_ms", "updated_ms", "canceled", "canceled_ms", "checksum"}
    ),
    "steps": frozenset(
        {
            "workflow_id",
            "step_id",
            "activity_name",
            "depends_on_json",
            "status",
            "pending_deps",
            "attempt_token",
            "attempts",
            "max_retries",
            "lease_ttl_ms",
            "lease_expires_ms",
            "next_ready_ms",
            "last_error",
            "updated_ms",
            "checksum",
        }
    ),
    "step_payloads": frozenset({"workflow_id", "step_id", "kind", "payload_text", "checksum"}),
    "workflow_events": frozenset(
        {"seq", "workflow_id", "step_id", "event_type", "attempt_token", "payload_json", "created_ms", "checksum"}
    ),
    "commit_audit": frozenset(
        {"id", "workflow_id", "step_id", "presented_token", "active_token_before", "status", "recorded_ms"}
    ),
}

PR08_PROTOCOL_SPEC = FixProtocolSpec(
    scenario="pr08",
    protocol_version=PR08_GUEST_PROTOCOL,
    implemented=True,
    guest_entry_file="orchestrator.py",
    transport="host-spc-t-uds",
    guest_mounts=(
        (
            "/work:ro,Z (zero-leakage starter activity_client.py, workflow_store.py, README.md, "
            "submitted orchestrator.py, guest_common.py, guest_pr08_runner.py)"
        ),
        "/data:rw,Z (SQLite WAL workflow database directory)",
        "/run/proofrig-uds:ro,z (host spc_t UDS listeners: executor.sock, driver.sock)",
    ),
    host_owned_components=(
        "ActivityExecutor virtual clock, handlers, idempotency ledgers, overlap tracking, and slot accounting",
        "visible_dev, withheld_fanout_cycle_cancel, and withheld_crash_replay_restart schedules",
        "bounded host /data/workflow.db SQLite WAL integrity, schema, CRC32 checksum, and transition audits",
        "invariants(), spec_complete_dag_orchestrator(), and proofrig-verdict-seal/v1 signing",
    ),
    crash_restart_strategy=(
        "Run Phase 1 in guest container #1 against /data/workflow.db until the crash-boundary threshold, "
        "freeze executor.sock, force-kill container #1 (rm -f, empty RAM) without calling shutdown(), boot fresh "
        "container #2 against the same /data directory, finish Phase 2, audit host logs and SQLite, and seal."
    ),
)


def _reject_nonfinite_token(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant rejected: {token!r}")


def _is_str_within(value: Any, limit: int = _MAX_PR08_STRING_LEN) -> bool:
    return isinstance(value, str) and len(value) <= limit


def _executor_meta(executor: ActivityExecutor) -> dict[str, Any]:
    return {
        "now_ms": executor.now_ms,
        "max_workers": executor.max_workers,
        "active_workers": executor.active_workers,
        "peak_active_workers": executor.peak_active_workers,
        "inflight_count": executor.inflight_count,
    }


def _sandbox_dir() -> Path:
    return Path(__file__).resolve().parent.parent / "sandbox"


def _bind_ephemeral_tcp() -> tuple[socket.socket, int]:
    sock = socket.create_server(("127.0.0.1", 0), backlog=4)
    sock.settimeout(0.1)
    return sock, int(sock.getsockname()[1])


def _wait_for_event(
    event: threading.Event,
    *,
    deadline: float,
    proc: Any,
    cancel_event: threading.Event | None,
) -> tuple[bool, bool, bool]:
    while not event.is_set():
        if cancel_event is not None and cancel_event.is_set():
            return False, False, True
        if proc.poll() is not None:
            return False, False, False
        rem = deadline - time.monotonic()
        if rem <= 0.0:
            return False, True, False
        event.wait(timeout=min(0.05, rem))
    return True, False, False


def _encode_workflow(wf: WorkflowDefinition) -> dict[str, Any]:
    return {
        "workflow_id": wf.workflow_id,
        "submitted_ms": wf.submitted_ms,
        "steps": [
            {
                "step_id": s.step_id,
                "activity_name": s.activity_name,
                "depends_on": list(s.depends_on),
                "input_payload": s.input_payload,
                "max_retries": s.max_retries,
                "lease_ttl_ms": s.lease_ttl_ms,
            }
            for s in wf.steps
        ],
    }


@dataclass(frozen=True, slots=True)
class Pr08DbSnapshot:
    """Host-audited, bounded snapshot of `/data/workflow.db`."""

    workflows: dict[str, WorkflowRecord]
    steps: dict[tuple[str, str], StepRecord]
    payloads: dict[tuple[str, str, str], str]
    events: tuple[WorkflowEventRecord, ...]
    commit_audits: tuple[CommitAuditRecord, ...]
    corrupted_rows: int
    transition_events: tuple[tuple[Any, ...], ...] = ()
    output_events: tuple[tuple[Any, ...], ...] = ()
    max_transition_id: int = 0
    max_output_event_id: int = 0


def _verify_data_dir_entries(data_dir: Path) -> bool:
    dir_fd = _open_dir_nofollow(data_dir)
    if dir_fd is None:
        return False
    try:
        for name in os.listdir(dir_fd):  # noqa: PTH208 -- dir_fd pins listing against symlink swaps
            if name not in _ALLOWED_DATA_FILES:
                return False
            try:
                st = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
            except OSError:
                return False
            if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_size > _MAX_AUDIT_DB_FILE_BYTES:
                return False
        return True
    finally:
        with contextlib.suppress(OSError):
            os.close(dir_fd)


def _normalize_trigger_sql(sql: str) -> str:
    return " ".join(sql.split()).rstrip(";").strip()


def _check_table_cols(conn: sqlite3.Connection, table_specs: Mapping[str, frozenset[str]]) -> bool:
    for table_name, req_cols in table_specs.items():
        xinfo = conn.execute(f"PRAGMA table_xinfo({table_name})").fetchall()
        cols: set[str] = set()
        for col in xinfo:
            hidden = col["hidden"]
            cname = col["name"]
            if not _is_strict_int(hidden) or hidden != 0 or not isinstance(cname, str):
                return False
            cols.add(cname.lower())
        if not req_cols.issubset(cols):
            return False
    return True


def _check_pr08_schema_clean(conn: sqlite3.Connection, *, require_audit_schema: bool = False) -> bool:
    expected_tables = {**_REQUIRED_TABLE_COLS, **_AUDIT_TABLE_COLS} if require_audit_schema else _REQUIRED_TABLE_COLS
    schema_rows = conn.execute(
        "SELECT type, name, sql FROM sqlite_master WHERE type IN ('table', 'trigger', 'view')"
    ).fetchall()
    tables: dict[str, str] = {}
    triggers: dict[str, str] = {}
    for row_type, row_name, row_sql in schema_rows:
        rtype = str(row_type)
        if rtype == "view":
            return False
        if not isinstance(row_name, str) or not isinstance(row_sql, str):
            return False
        if rtype == "trigger":
            if not require_audit_schema:
                return False
            triggers[row_name] = _normalize_trigger_sql(row_sql)
            continue
        key = row_name.lower()
        if key in expected_tables:
            if key in tables or row_sql.lstrip().upper().startswith("CREATE VIRTUAL TABLE"):
                return False
            tables[key] = row_sql
    if len(tables) != len(expected_tables) or (require_audit_schema and triggers != _EXPECTED_AUDIT_TRIGGER_SQL):
        return False
    return _check_table_cols(conn, expected_tables)


def _read_audit_deltas(
    conn: sqlite3.Connection,
    *,
    since_transition_id: int,
    since_output_id: int,
) -> tuple[tuple[tuple[Any, ...], ...], tuple[tuple[Any, ...], ...], int, int] | None:
    max_t_row = conn.execute("SELECT COALESCE(MAX(id), 0) FROM _audit_step_transitions").fetchone()
    max_o_row = conn.execute("SELECT COALESCE(MAX(id), 0) FROM _audit_output_events").fetchone()
    if max_t_row is None or max_o_row is None:
        return None
    max_t, max_o = max_t_row[0], max_o_row[0]
    if not _is_strict_int(max_t) or not _is_strict_int(max_o) or max_t < since_transition_id or max_o < since_output_id:
        return None
    t_rows = conn.execute(
        "SELECT id, workflow_id, step_id, old_status, new_status, old_token, new_token, "
        "old_expires, new_expires, old_ready, new_ready, old_updated, new_updated "
        f"FROM _audit_step_transitions WHERE id > ? ORDER BY id LIMIT {_AUDIT_DELTA_ROWS_LIMIT + 1}",
        (since_transition_id,),
    ).fetchall()
    o_rows = conn.execute(
        "SELECT id, workflow_id, step_id, event_kind, step_status, payload_text "
        f"FROM _audit_output_events WHERE id > ? ORDER BY id LIMIT {_AUDIT_DELTA_ROWS_LIMIT + 1}",
        (since_output_id,),
    ).fetchall()
    if len(t_rows) > _AUDIT_DELTA_ROWS_LIMIT or len(o_rows) > _AUDIT_DELTA_ROWS_LIMIT:
        return None
    clean_t: list[tuple[Any, ...]] = []
    for row in t_rows:
        rid, wid, sid, old_st, new_st, old_tok, new_tok, old_exp, new_exp, old_rdy, new_rdy, old_upd, new_upd = tuple(
            row
        )
        if (
            not _is_strict_int(rid)
            or not isinstance(wid, str)
            or not isinstance(sid, str)
            or (old_st is not None and not isinstance(old_st, str))
            or not isinstance(new_st, str)
            or (old_tok is not None and not _is_strict_int(old_tok))
            or not _is_strict_int(new_tok)
            or (old_exp is not None and not _is_finite_number(old_exp))
            or (new_exp is not None and not _is_finite_number(new_exp))
            or (old_rdy is not None and not _is_finite_number(old_rdy))
            or not _is_finite_number(new_rdy)
            or (old_upd is not None and not _is_finite_number(old_upd))
            or not _is_finite_number(new_upd)
        ):
            return None
        clean_t.append(tuple(row))
    clean_o: list[tuple[Any, ...]] = []
    for row in o_rows:
        oid, wid, sid, kind, st, payload = tuple(row)
        if (
            not _is_strict_int(oid)
            or not isinstance(wid, str)
            or not isinstance(sid, str)
            or kind not in {"STEP_SUCCEEDED", "PAYLOAD"}
            or (st is not None and not isinstance(st, str))
            or (payload is not None and not isinstance(payload, str))
        ):
            return None
        clean_o.append(tuple(row))
    return tuple(clean_t), tuple(clean_o), max_t, max_o


def _decode_audit_workflows(conn: sqlite3.Connection) -> tuple[dict[str, WorkflowRecord], int] | None:
    rows = conn.execute(
        "SELECT workflow_id, status, submitted_ms, updated_ms, canceled, canceled_ms, checksum "
        f"FROM workflows LIMIT {_AUDIT_ROWS_LIMIT + 1}"
    ).fetchall()
    if len(rows) > _AUDIT_ROWS_LIMIT:
        return None
    out: dict[str, WorkflowRecord] = {}
    corrupt = 0
    for row in rows:
        wid, status = row["workflow_id"], row["status"]
        sub_ms, upd_ms = row["submitted_ms"], row["updated_ms"]
        cxl, cxl_ms, chk = row["canceled"], row["canceled_ms"], row["checksum"]
        if (
            not isinstance(wid, str)
            or not isinstance(status, str)
            or not _is_finite_number(sub_ms)
            or not _is_finite_number(upd_ms)
            or not _is_strict_int(cxl)
            or (cxl_ms is not None and not _is_finite_number(cxl_ms))
            or not _is_strict_int(chk)
        ):
            return None
        cxl_f = float(cxl_ms) if cxl_ms is not None else None
        if chk != _workflow_checksum(
            workflow_id=wid,
            status=status,
            submitted_ms=float(sub_ms),
            updated_ms=float(upd_ms),
            canceled=cxl,
            canceled_ms=cxl_f,
        ):
            corrupt += 1
        out[wid] = WorkflowRecord(wid, status, float(sub_ms), float(upd_ms), bool(cxl), cxl_f)
    return out, corrupt


def _decode_audit_steps(
    conn: sqlite3.Connection,
    *,
    check_checksums: bool = True,
) -> tuple[dict[tuple[str, str], StepRecord], int] | None:
    rows = conn.execute(
        "SELECT workflow_id, step_id, activity_name, depends_on_json, status, pending_deps, "
        "attempt_token, attempts, max_retries, lease_ttl_ms, lease_expires_ms, next_ready_ms, "
        f"last_error, updated_ms, checksum FROM steps LIMIT {_AUDIT_ROWS_LIMIT + 1}"
    ).fetchall()
    if len(rows) > _AUDIT_ROWS_LIMIT:
        return None
    out: dict[tuple[str, str], StepRecord] = {}
    corrupt = 0
    for row in rows:
        wid, sid, act_name, deps_json, status = (
            row["workflow_id"],
            row["step_id"],
            row["activity_name"],
            row["depends_on_json"],
            row["status"],
        )
        pend, tok, atts, max_r = row["pending_deps"], row["attempt_token"], row["attempts"], row["max_retries"]
        ttl, exp, rdy, err, upd, chk = (
            row["lease_ttl_ms"],
            row["lease_expires_ms"],
            row["next_ready_ms"],
            row["last_error"],
            row["updated_ms"],
            row["checksum"],
        )
        if (
            not isinstance(wid, str)
            or not isinstance(sid, str)
            or not isinstance(act_name, str)
            or not isinstance(deps_json, str)
            or not isinstance(status, str)
            or not _is_strict_int(pend)
            or not _is_strict_int(tok)
            or not _is_strict_int(atts)
            or not _is_strict_int(max_r)
            or not _is_finite_number(ttl)
            or (exp is not None and not _is_finite_number(exp))
            or not _is_finite_number(rdy)
            or (err is not None and not isinstance(err, str))
            or not _is_finite_number(upd)
            or not _is_strict_int(chk)
        ):
            return None
        exp_f = float(exp) if exp is not None else None
        if check_checksums:
            try:
                deps_parsed = json.loads(deps_json, parse_constant=_reject_nonfinite_token)
            except ValueError, RecursionError:
                return None
            if not isinstance(deps_parsed, list) or not all(isinstance(d, str) for d in deps_parsed):
                return None
            deps_tuple = tuple(deps_parsed)
            if chk != _step_checksum(
                workflow_id=wid,
                step_id=sid,
                activity_name=act_name,
                depends_on_json=deps_json,
                status=status,
                pending_deps=pend,
                attempt_token=tok,
                attempts=atts,
                max_retries=max_r,
                lease_ttl_ms=float(ttl),
                lease_expires_ms=exp_f,
                next_ready_ms=float(rdy),
                last_error=err,
                updated_ms=float(upd),
            ):
                corrupt += 1
        else:
            deps_tuple = ()
        out[(wid, sid)] = StepRecord(
            workflow_id=wid,
            step_id=sid,
            activity_name=act_name,
            depends_on=deps_tuple,
            status=status,
            pending_deps=pend,
            attempt_token=tok,
            attempts=atts,
            max_retries=max_r,
            lease_ttl_ms=float(ttl),
            lease_expires_ms=exp_f,
            next_ready_ms=float(rdy),
            last_error=err,
            updated_ms=float(upd),
        )
    return out, corrupt


def _decode_audit_payloads(
    conn: sqlite3.Connection,
    *,
    output_only: bool = False,
    check_checksums: bool = True,
) -> tuple[dict[tuple[str, str, str], str], int] | None:
    where = "WHERE kind = 'output' " if output_only else ""
    rows = conn.execute(
        f"SELECT workflow_id, step_id, kind, payload_text, checksum FROM step_payloads {where}"
        f"LIMIT {_AUDIT_ROWS_LIMIT + 1}"
    ).fetchall()
    if len(rows) > _AUDIT_ROWS_LIMIT:
        return None
    out: dict[tuple[str, str, str], str] = {}
    corrupt = 0
    for row in rows:
        wid, sid, kind, text, chk = (
            row["workflow_id"],
            row["step_id"],
            row["kind"],
            row["payload_text"],
            row["checksum"],
        )
        if (
            not isinstance(wid, str)
            or not isinstance(sid, str)
            or kind not in {"input", "output"}
            or not isinstance(text, str)
            or not _is_strict_int(chk)
        ):
            return None
        if check_checksums and chk != _payload_checksum(wid, sid, kind, text):
            corrupt += 1
        out[(wid, sid, kind)] = text
    return out, corrupt


def _decode_audit_events(conn: sqlite3.Connection) -> tuple[tuple[WorkflowEventRecord, ...], int] | None:
    rows = conn.execute(
        "SELECT seq, workflow_id, step_id, event_type, attempt_token, payload_json, created_ms, checksum "
        f"FROM workflow_events ORDER BY seq LIMIT {_AUDIT_ROWS_LIMIT + 1}"
    ).fetchall()
    if len(rows) > _AUDIT_ROWS_LIMIT:
        return None
    out: list[WorkflowEventRecord] = []
    corrupt = 0
    for row in rows:
        seq, wid, sid = row["seq"], row["workflow_id"], row["step_id"]
        etype, tok, pjson, cms, chk = (
            row["event_type"],
            row["attempt_token"],
            row["payload_json"],
            row["created_ms"],
            row["checksum"],
        )
        if (
            not _is_strict_int(seq)
            or not isinstance(wid, str)
            or (sid is not None and not isinstance(sid, str))
            or not isinstance(etype, str)
            or not _is_strict_int(tok)
            or not isinstance(pjson, str)
            or not _is_finite_number(cms)
            or not _is_strict_int(chk)
        ):
            return None
        rec = WorkflowEventRecord(seq, wid, sid, etype, tok, pjson, float(cms), chk)
        if not verify_event_checksum(rec):
            corrupt += 1
        out.append(rec)
    return tuple(out), corrupt


def _decode_audit_commits(conn: sqlite3.Connection) -> tuple[CommitAuditRecord, ...] | None:
    rows = conn.execute(
        "SELECT workflow_id, step_id, presented_token, active_token_before, status, recorded_ms "
        f"FROM commit_audit ORDER BY id LIMIT {_AUDIT_ROWS_LIMIT + 1}"
    ).fetchall()
    if len(rows) > _AUDIT_ROWS_LIMIT:
        return None
    out: list[CommitAuditRecord] = []
    for row in rows:
        wid, sid, ptok, atok, status, rms = (
            row["workflow_id"],
            row["step_id"],
            row["presented_token"],
            row["active_token_before"],
            row["status"],
            row["recorded_ms"],
        )
        if (
            not isinstance(wid, str)
            or not isinstance(sid, str)
            or not _is_strict_int(ptok)
            or not _is_strict_int(atok)
            or not isinstance(status, str)
            or not _is_finite_number(rms)
        ):
            return None
        out.append(CommitAuditRecord(wid, sid, ptok, atok, status, float(rms)))
    return tuple(out)


def _read_full_snapshot(
    conn: sqlite3.Connection,
    *,
    require_audit_schema: bool = False,
    since_transition_id: int = 0,
    since_output_id: int = 0,
) -> Pr08DbSnapshot | None:
    if not _check_pr08_schema_clean(conn, require_audit_schema=require_audit_schema):
        return None
    quick = conn.execute("PRAGMA quick_check").fetchone()
    corrupt = 0 if (quick is not None and str(quick[0]).lower() == "ok") else 1
    wf_res = _decode_audit_workflows(conn)
    step_res = _decode_audit_steps(conn)
    pay_res = _decode_audit_payloads(conn)
    ev_res = _decode_audit_events(conn)
    audits = _decode_audit_commits(conn)
    if wf_res is None or step_res is None or pay_res is None or ev_res is None or audits is None:
        return None
    t_events: tuple[tuple[Any, ...], ...] = ()
    o_events: tuple[tuple[Any, ...], ...] = ()
    max_t = 0
    max_o = 0
    if require_audit_schema:
        deltas = _read_audit_deltas(conn, since_transition_id=since_transition_id, since_output_id=since_output_id)
        if deltas is None:
            return None
        t_events, o_events, max_t, max_o = deltas
    wfs, wf_c = wf_res
    steps, step_c = step_res
    pays, pay_c = pay_res
    evs, ev_c = ev_res
    return Pr08DbSnapshot(
        workflows=wfs,
        steps=steps,
        payloads=pays,
        events=evs,
        commit_audits=audits,
        corrupted_rows=corrupt + wf_c + step_c + pay_c + ev_c,
        transition_events=t_events,
        output_events=o_events,
        max_transition_id=max_t,
        max_output_event_id=max_o,
    )


def _read_light_snapshot(
    conn: sqlite3.Connection,
    *,
    require_audit_schema: bool = False,
    since_transition_id: int = 0,
    since_output_id: int = 0,
) -> Pr08DbSnapshot | None:
    if not _check_pr08_schema_clean(conn, require_audit_schema=require_audit_schema):
        return None
    wf_rows = conn.execute(
        f"SELECT workflow_id, status, canceled FROM workflows LIMIT {_AUDIT_ROWS_LIMIT + 1}"
    ).fetchall()
    if len(wf_rows) > _AUDIT_ROWS_LIMIT:
        return None
    light_wfs: dict[str, WorkflowRecord] = {}
    for row in wf_rows:
        wid, status, cxl = row["workflow_id"], row["status"], row["canceled"]
        if not isinstance(wid, str) or not isinstance(status, str) or not _is_strict_int(cxl):
            return None
        light_wfs[wid] = WorkflowRecord(wid, status, 0.0, 0.0, bool(cxl), None)
    step_res = _decode_audit_steps(conn, check_checksums=False)
    pay_res = _decode_audit_payloads(conn, output_only=True, check_checksums=False)
    if step_res is None or pay_res is None:
        return None
    t_events: tuple[tuple[Any, ...], ...] = ()
    o_events: tuple[tuple[Any, ...], ...] = ()
    max_t = 0
    max_o = 0
    if require_audit_schema:
        deltas = _read_audit_deltas(conn, since_transition_id=since_transition_id, since_output_id=since_output_id)
        if deltas is None:
            return None
        t_events, o_events, max_t, max_o = deltas
    return Pr08DbSnapshot(
        workflows=light_wfs,
        steps=step_res[0],
        payloads=pay_res[0],
        events=(),
        commit_audits=(),
        corrupted_rows=0,
        transition_events=t_events,
        output_events=o_events,
        max_transition_id=max_t,
        max_output_event_id=max_o,
    )


def _read_parent_statuses(
    conn: sqlite3.Connection,
    workflow_id: str,
    parent_ids: Sequence[str],
    *,
    require_audit_schema: bool = False,
) -> dict[str, str | None] | None:
    if not _check_pr08_schema_clean(conn, require_audit_schema=require_audit_schema):
        return None
    if not parent_ids:
        return {}
    placeholders = ",".join("?" for _ in parent_ids)
    rows = conn.execute(
        f"SELECT step_id, status FROM steps WHERE workflow_id = ? AND step_id IN ({placeholders})",
        (workflow_id, *parent_ids),
    ).fetchall()
    found: dict[str, str | None] = dict.fromkeys(parent_ids)
    for row in rows:
        sid, status = row["step_id"], row["status"]
        if not isinstance(sid, str) or not isinstance(status, str):
            return None
        found[sid] = status
    return found


def _open_and_query_pr08_db[T](
    data_dir: Path,
    work_root: Path,
    reader: Callable[[sqlite3.Connection], T | None],
) -> T | None:
    # Unlink all sidecars in reused scratch storage, but never copy guest -shm across directories.
    for suffix in ("", "-wal", "-shm", "-journal"):
        dst = work_root / f"workflow.db{suffix}"
        with contextlib.suppress(FileNotFoundError):
            dst.unlink()
        if suffix == "-shm":
            continue
        src = data_dir / dst.name
        if not _copy_regular_bounded_file(src, dst, max_bytes=_MAX_AUDIT_DB_FILE_BYTES, required=(suffix == "")):
            return None
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(str(work_root / "workflow.db"), timeout=2.0)
        conn.row_factory = sqlite3.Row
        conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, _AUDIT_SQLITE_MAX_LENGTH)
        conn.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, _AUDIT_SQLITE_MAX_SQL_LENGTH)
        conn.setlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH, _AUDIT_SQLITE_MAX_EXPR_DEPTH)
        conn.execute("PRAGMA trusted_schema = OFF")
        conn.execute("PRAGMA query_only = ON")
        deadline = time.monotonic() + _AUDIT_SQLITE_DEADLINE_SEC
        conn.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 1000)
        return reader(conn)
    except TypeError, ValueError, sqlite3.Error:
        return None
    finally:
        if conn is not None:
            with contextlib.suppress(sqlite3.Error):
                conn.set_progress_handler(None, 0)
            with contextlib.suppress(sqlite3.Error):
                conn.close()


def _copy_and_read_pr08_db(
    data_dir: Path,
    work_root: Path,
    *,
    full_integrity: bool,
    require_audit_schema: bool = False,
    since_transition_id: int = 0,
    since_output_id: int = 0,
) -> Pr08DbSnapshot | None:
    fn = _read_full_snapshot if full_integrity else _read_light_snapshot
    return _open_and_query_pr08_db(
        data_dir,
        work_root,
        lambda conn: fn(
            conn,
            require_audit_schema=require_audit_schema,
            since_transition_id=since_transition_id,
            since_output_id=since_output_id,
        ),
    )


def audit_pr08_sqlite_db(
    data_dir: Path,
    *,
    full_integrity: bool = True,
    scratch_dir: Path | None = None,
    require_audit_schema: bool = False,
    since_transition_id: int = 0,
    since_output_id: int = 0,
) -> Pr08DbSnapshot | None:
    """Safely copy `/data/workflow.db*` and audit schema, integrity, bounds, and CRC32 row checksums."""
    if not _verify_data_dir_entries(data_dir):
        return None
    if scratch_dir is not None and not full_integrity:
        return _copy_and_read_pr08_db(
            data_dir,
            scratch_dir,
            full_integrity=False,
            require_audit_schema=require_audit_schema,
            since_transition_id=since_transition_id,
            since_output_id=since_output_id,
        )
    with tempfile.TemporaryDirectory(prefix="pr8-db-audit-") as tmp_dir:
        return _copy_and_read_pr08_db(
            data_dir,
            Path(tmp_dir),
            full_integrity=full_integrity,
            require_audit_schema=require_audit_schema,
            since_transition_id=since_transition_id,
            since_output_id=since_output_id,
        )


class _HostPr08DbObserver:
    """Out-of-container SQLite observer mirroring PR-08 transition, lease, and output audits."""

    def __init__(
        self,
        data_dir: Path,
        cyclic_ids: frozenset[str],
        *,
        prior_known_outputs: Mapping[tuple[str, str], str] | None = None,
        scratch_dir: Path | None = None,
    ) -> None:
        self._data_dir = data_dir
        self._cyclic_ids = cyclic_ids
        self._scratch_dir = scratch_dir
        self._prior_known_outputs = dict(prior_known_outputs) if prior_known_outputs is not None else None
        self.known_leases: dict[tuple[str, str], pr08_workload._TrackedLease] = {}
        self.max_tokens: dict[tuple[str, str], int] = {}
        self.known_outputs: dict[tuple[str, str], str] = {}
        self.succeeded_steps: set[tuple[str, str]] = set()
        self.transition_succeeded_steps: set[tuple[str, str]] = set()
        self._last_step_rows: dict[tuple[str, str], tuple[str, int, float | None, float, float]] = {}
        self._last_output_rows: dict[tuple[str, str], str] = {}
        self.persisted_during_run: set[tuple[str, str]] = set()
        self.committed_before_finish: set[tuple[str, str]] = set()
        self.observed_commit_ms: dict[tuple[str, str], float] = {}
        self.late_retry_stale_steps: set[tuple[str, str]] = set()
        self.tampered = False
        self._seeded = False
        self._transition_cursor = 0
        self._output_cursor = 0
        self._lock = threading.Lock()

    def _seed_prior_outputs(self, snap: Pr08DbSnapshot) -> None:
        if self._prior_known_outputs is None:
            return
        merged = dict(self._prior_known_outputs)
        for skey in merged:
            if skey not in self.succeeded_steps:
                self.late_retry_stale_steps.add(skey)
        self.succeeded_steps.update(merged)
        for skey, val in self.known_outputs.items():
            if merged.setdefault(skey, val) != val:
                self.late_retry_stale_steps.add(skey)
        self.known_outputs = merged
        for (wid, sid, kind), val in snap.payloads.items():
            if kind == "output" and wid not in self._cyclic_ids:
                prev = self.known_outputs.get((wid, sid))
                if prev is not None and val != prev:
                    self.late_retry_stale_steps.add((wid, sid))

    def _seed_step_row(
        self,
        skey: tuple[str, str],
        srec: StepRecord,
        payloads: Mapping[tuple[str, str, str], str],
    ) -> None:
        self._last_step_rows[skey] = (
            srec.status,
            srec.attempt_token,
            srec.lease_expires_ms,
            srec.next_ready_ms,
            srec.updated_ms,
        )
        if srec.attempt_token > 0:
            self.max_tokens[skey] = srec.attempt_token
        if srec.status == "RUNNING" and srec.lease_expires_ms is not None:
            self.known_leases[skey] = pr08_workload._TrackedLease(
                token=srec.attempt_token,
                expires_ms=srec.lease_expires_ms,
                ready_ms=srec.next_ready_ms,
                claim_ms=srec.updated_ms,
                last_status="RUNNING",
                last_expires_ms=srec.lease_expires_ms,
                last_ready_ms=srec.next_ready_ms,
                last_updated_ms=srec.updated_ms,
            )
        if srec.status == "SUCCEEDED":
            self.succeeded_steps.add(skey)
            out = payloads.get((skey[0], skey[1], "output"))
            if out is not None:
                self.known_outputs[skey] = out

    def seed_from_snapshot(self, snap: Pr08DbSnapshot) -> None:
        with self._lock:
            self._seeded = True
            self._transition_cursor = snap.max_transition_id
            self._output_cursor = snap.max_output_event_id
            for skey, srec in snap.steps.items():
                if skey[0] not in self._cyclic_ids:
                    self._seed_step_row(skey, srec, snap.payloads)
            self._last_output_rows = {
                (wid, sid): text
                for (wid, sid, kind), text in snap.payloads.items()
                if kind == "output" and wid not in self._cyclic_ids
            }
            self._seed_prior_outputs(snap)
            self.transition_succeeded_steps = set(self.succeeded_steps)

    def _apply_transition_row(self, row: tuple[Any, ...], now_ms: float) -> None:
        (
            rid,
            wid,
            sid,
            old_status,
            new_status,
            old_token_raw,
            new_token,
            old_expires_raw,
            new_expires_raw,
            old_ready_raw,
            new_ready_raw,
            old_updated_raw,
            new_updated_raw,
        ) = row
        self._transition_cursor = max(self._transition_cursor, int(rid))
        if wid in self._cyclic_ids:
            return
        skey = (wid, sid)
        new_expires_val = float(new_expires_raw) if new_expires_raw is not None else None
        new_ready = float(new_ready_raw)
        new_updated = float(new_updated_raw)
        self._last_step_rows[skey] = (new_status, new_token, new_expires_val, new_ready, new_updated)
        eff = self.known_leases.get(skey)
        if (
            eff is None
            and old_status == "RUNNING"
            and old_expires_raw is not None
            and old_token_raw is not None
            and old_ready_raw is not None
        ):
            old_upd = float(old_updated_raw) if old_updated_raw is not None else now_ms
            eff = pr08_workload._TrackedLease(
                token=int(old_token_raw),
                expires_ms=float(old_expires_raw),
                ready_ms=float(old_ready_raw),
                claim_ms=old_upd,
                last_status="RUNNING",
                last_expires_ms=float(old_expires_raw),
                last_ready_ms=float(old_ready_raw),
                last_updated_ms=old_upd,
            )
            self.known_leases[skey] = eff
        older_token = new_token < self.max_tokens.get(skey, 0) or (eff is not None and new_token < eff.token)
        if not older_token and eff is not None:
            unchanged = (
                new_status == eff.last_status
                and new_token == eff.token
                and new_expires_val == eff.last_expires_ms
                and new_ready == eff.last_ready_ms
                and new_updated == eff.last_updated_ms
            )
            terminal_mono = (
                eff.last_status in {"SUCCEEDED", "FAILED"}
                and new_status == eff.last_status
                and new_token == eff.token
                and new_updated >= eff.last_updated_ms
            )
            if unchanged or terminal_mono:
                eff.last_updated_ms = max(eff.last_updated_ms, new_updated)
                if new_status == "SUCCEEDED":
                    self.transition_succeeded_steps.add(skey)
                return
        reopened = (
            old_status == "SUCCEEDED"
            or skey in self.transition_succeeded_steps
            or (eff is not None and eff.last_status == "SUCCEEDED")
        ) and new_status != "SUCCEEDED"
        flagged = (
            older_token
            or reopened
            or (
                eff is not None
                and pr08_workload._is_stale_step_transition(
                    eff,
                    new_status=new_status,
                    new_token=new_token,
                    new_expires_val=new_expires_val,
                    new_ready=new_ready,
                    new_updated=new_updated,
                    now_ms=now_ms,
                )
            )
        )
        if flagged:
            self.late_retry_stale_steps.add(skey)
        self.max_tokens[skey] = max(self.max_tokens.get(skey, 0), new_token)
        if new_status == "SUCCEEDED":
            self.transition_succeeded_steps.add(skey)
        pr08_workload._update_tracked_lease(
            self.known_leases,
            skey,
            eff,
            new_status=new_status,
            new_token=new_token,
            new_expires_val=new_expires_val,
            new_ready=new_ready,
            new_updated=new_updated,
            now_ms=now_ms,
            flagged=flagged,
        )

    def _replay_transition_events(self, snap: Pr08DbSnapshot, now_ms: float) -> None:
        for row in snap.transition_events:
            self._apply_transition_row(row, now_ms)
        self._transition_cursor = max(self._transition_cursor, snap.max_transition_id)
        current_non_cyclic = {k: v for k, v in snap.steps.items() if k[0] not in self._cyclic_ids}
        for gone in set(self._last_step_rows) - set(current_non_cyclic):
            if gone in self.transition_succeeded_steps or gone in self.known_outputs:
                self.late_retry_stale_steps.add(gone)
            self._last_step_rows.pop(gone, None)
        for skey, srec in current_non_cyclic.items():
            actual = (srec.status, srec.attempt_token, srec.lease_expires_ms, srec.next_ready_ms, srec.updated_ms)
            if self._last_step_rows.get(skey) != actual:
                self.tampered = True
            self._last_step_rows[skey] = actual

    def _reconcile_live_outputs(self, snap: Pr08DbSnapshot) -> None:
        actual_outputs = {
            (wid, sid): text
            for (wid, sid, kind), text in snap.payloads.items()
            if kind == "output" and wid not in self._cyclic_ids
        }
        for skey, text in actual_outputs.items():
            if self._last_output_rows.get(skey) != text:
                self.tampered = True
        for gone in set(self._last_output_rows) - set(actual_outputs):
            if gone in self.succeeded_steps or gone in self.known_outputs:
                self.late_retry_stale_steps.add(gone)
            self._last_output_rows.pop(gone, None)

    def _replay_output_events(self, snap: Pr08DbSnapshot) -> None:
        for oid, wid, sid, kind, status_raw, payload_raw in snap.output_events:
            self._output_cursor = max(self._output_cursor, int(oid))
            if wid in self._cyclic_ids:
                continue
            skey = (wid, sid)
            if kind == "STEP_SUCCEEDED":
                self.succeeded_steps.add(skey)
                if payload_raw is not None:
                    prev = self.known_outputs.setdefault(skey, payload_raw)
                    if payload_raw != prev:
                        self.late_retry_stale_steps.add(skey)
            elif kind == "PAYLOAD" and payload_raw is not None:
                self._last_output_rows[skey] = payload_raw
                prev = self.known_outputs.get(skey)
                if prev is not None:
                    if payload_raw != prev:
                        self.late_retry_stale_steps.add(skey)
                elif skey in self.succeeded_steps or status_raw == "SUCCEEDED":
                    self.known_outputs[skey] = payload_raw
        self._output_cursor = max(self._output_cursor, snap.max_output_event_id)
        self._reconcile_live_outputs(snap)

    def observe(
        self,
        *,
        now_ms: float,
        delivered_succeeded: set[tuple[str, str]],
        prior_succeeded: frozenset[tuple[str, str]],
        record_commits: bool = True,
    ) -> Pr08DbSnapshot | None:
        with self._lock:
            snap = audit_pr08_sqlite_db(
                self._data_dir,
                full_integrity=False,
                scratch_dir=self._scratch_dir,
                require_audit_schema=True,
                since_transition_id=self._transition_cursor,
                since_output_id=self._output_cursor,
            )
            if snap is None:
                self.tampered = True
                return None
            if not self._seeded:
                self._seeded = True
            self._replay_transition_events(snap, now_ms)
            self._replay_output_events(snap)
            if record_commits:
                for skey, srec in snap.steps.items():
                    if skey[0] in self._cyclic_ids:
                        continue
                    if (
                        srec.status in {"RUNNING", "SUCCEEDED", "FAILED", "SKIPPED"}
                        or srec.attempts > 0
                        or srec.attempt_token > 0
                        or srec.last_error is not None
                    ):
                        self.persisted_during_run.add(skey)
                        if srec.status == "SUCCEEDED":
                            if skey not in delivered_succeeded:
                                self.committed_before_finish.add(skey)
                            if skey not in prior_succeeded:
                                self.observed_commit_ms.setdefault(skey, now_ms)
                        elif srec.status == "FAILED" and skey not in prior_succeeded:
                            self.observed_commit_ms.setdefault(skey, now_ms)
                for wid, wrec in snap.workflows.items():
                    if wid not in self._cyclic_ids and (wrec.status != "RUNNING" or wrec.canceled):
                        self.persisted_during_run.add((wid, "__workflow__"))
            return snap

    def parent_statuses(self, workflow_id: str, parent_ids: Sequence[str]) -> dict[str, str | None]:
        with self._lock:
            if not _verify_data_dir_entries(self._data_dir):
                self.tampered = True
                return dict.fromkeys(parent_ids)
            if self._scratch_dir is not None:
                statuses = _open_and_query_pr08_db(
                    self._data_dir,
                    self._scratch_dir,
                    lambda conn: _read_parent_statuses(conn, workflow_id, parent_ids, require_audit_schema=True),
                )
            else:
                with tempfile.TemporaryDirectory(prefix="pr8-db-parent-") as tmp_dir:
                    statuses = _open_and_query_pr08_db(
                        self._data_dir,
                        Path(tmp_dir),
                        lambda conn: _read_parent_statuses(conn, workflow_id, parent_ids, require_audit_schema=True),
                    )
            if statuses is None:
                self.tampered = True
                return dict.fromkeys(parent_ids)
            return statuses


class _HostActivityExecutorServer:
    """Host-owned single-connection RPC gate wrapping the real PR-08 ActivityExecutor."""

    def __init__(
        self,
        executor: ActivityExecutor,
        *,
        deps_by_wf: dict[str, dict[str, tuple[str, ...]]],
        observer: _HostPr08DbObserver,
        prior_delivered_succeeded: frozenset[tuple[str, str]] = frozenset(),
    ) -> None:
        self.executor = executor
        self._deps_by_wf = deps_by_wf
        self._observer = observer
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._connected_event = threading.Event()
        self._frozen = False
        self._rpc_calls = 0
        self.wire_error = False
        self.protocol_error = False
        self._log_by_invocation: dict[int, ActivityAttemptLog] = {}
        self.delivered_logs: list[ActivityAttemptLog] = []
        self.delivered_ms_by_log_id: dict[int, float] = {}
        self.delivered_succeeded: set[tuple[str, str]] = set(prior_delivered_succeeded)
        self.premature_order_dispatches: set[int] = set()
        self.uncommitted_parent_dispatches: list[tuple[int, str, str, str | None]] = []
        self._client_sock: socket.socket | None = None
        self._srv, self.port = _bind_ephemeral_tcp()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def meta(self) -> dict[str, Any]:
        with self._lock:
            return _executor_meta(self.executor)

    def advance_to(self, target_ms: float) -> None:
        with self._lock:
            self.executor.advance_to(target_ms)

    def now_ms(self) -> float:
        with self._lock:
            return self.executor.now_ms

    def attempt_logs(self) -> list[ActivityAttemptLog]:
        with self._lock:
            return list(self.executor.attempt_logs())

    def peak_active_workers(self) -> int:
        with self._lock:
            return self.executor.peak_active_workers

    def leaked_worker_slots(self) -> int:
        with self._lock:
            return self.executor.leaked_worker_slots()

    def unreleased_idle_slots(self) -> int:
        with self._lock:
            return self.executor.unreleased_idle_slots()

    def snapshot_ledgers(
        self,
    ) -> tuple[dict[tuple[str, str], frozenset[str]], frozenset[tuple[str, str]], dict[str, tuple[str, str]]]:
        with self._lock:
            return (
                self.executor.accepted_keys_snapshot(),
                self.executor.accepted_steps_snapshot(),
                self.executor.key_owners_snapshot(),
            )

    def delivered_snapshot(self) -> set[tuple[str, str]]:
        with self._lock:
            return set(self.delivered_succeeded)

    def audit_snapshot(
        self,
    ) -> tuple[
        list[ActivityAttemptLog],
        list[ActivityAttemptLog],
        dict[int, float],
        set[int],
        list[tuple[int, str, str, str | None]],
    ]:
        with self._lock:
            return (
                list(self.executor.attempt_logs()),
                list(self.delivered_logs),
                dict(self.delivered_ms_by_log_id),
                set(self.premature_order_dispatches),
                list(self.uncommitted_parent_dispatches),
            )

    def arm_ready_cancels(
        self,
        waiting_cancels: list[PlannedCancel],
        armed_cancel_ms: dict[str, float],
        fired_cancels: set[str],
    ) -> None:
        with self._lock:
            pr08_workload._arm_ready_cancels(self.executor, waiting_cancels, armed_cancel_ms, fired_cancels)

    def freeze(self) -> None:
        with self._lock:
            self._frozen = True

    def wait_connected(self, *, deadline: float, proc: Any, cancel_event: threading.Event | None) -> bool:
        ok, _to, _cxl = _wait_for_event(self._connected_event, deadline=deadline, proc=proc, cancel_event=cancel_event)
        return ok

    def _fail_wire(self) -> None:
        self.wire_error = True
        self.protocol_error = True

    def _handle_submit_activity(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        slot_id = msg.get("slot_id")
        lease_exp = msg.get("lease_expires_ms")
        raw_req = msg.get("request")
        if (
            not _is_strict_int(slot_id)
            or slot_id < 0
            or (lease_exp is not None and not _is_finite_number(lease_exp))
            or not isinstance(raw_req, dict)
        ):
            self._fail_wire()
            return None
        wf_id = raw_req.get("workflow_id")
        step_id = raw_req.get("step_id")
        act_name = raw_req.get("activity_name")
        in_pay = raw_req.get("input_payload")
        idem = raw_req.get("idempotency_key")
        tok = raw_req.get("attempt_token")
        timeout_ms = raw_req.get("timeout_ms", 1000.0)
        if (
            not _is_str_within(wf_id)
            or not _is_str_within(step_id)
            or not _is_str_within(act_name)
            or not _is_str_within(in_pay, _MAX_PR08_PAYLOAD_LEN)
            or not _is_str_within(idem)
            or not _is_strict_int(tok)
            or not _is_finite_number(timeout_ms)
            or float(timeout_ms) <= 0.0
        ):
            self._fail_wire()
            return None
        req = ActivityRequest(
            workflow_id=wf_id,
            step_id=step_id,
            activity_name=act_name,
            input_payload=in_pay,
            idempotency_key=idem,
            attempt_token=tok,
            timeout_ms=float(timeout_ms),
        )
        inv_id = self.executor.submit_activity(
            slot_id,
            req,
            lease_expires_ms=float(lease_exp) if lease_exp is not None else None,
        )
        if not self.executor._logs or self.executor._logs[-1].invocation_id != inv_id:
            raise RuntimeError("Executor attempt log tail does not match returned invocation_id.")
        self._log_by_invocation[inv_id] = self.executor._logs[-1]
        parents = self._deps_by_wf.get(req.workflow_id, {}).get(req.step_id, ())
        if parents:
            statuses = self._observer.parent_statuses(req.workflow_id, parents)
            for parent in parents:
                if (req.workflow_id, parent) not in self.delivered_succeeded:
                    self.premature_order_dispatches.add(inv_id)
                p_status = statuses.get(parent)
                if p_status != "SUCCEEDED":
                    self.uncommitted_parent_dispatches.append((inv_id, req.workflow_id, parent, p_status))
        return {"ok": True, "invocation_id": inv_id, "meta": _executor_meta(self.executor)}

    def _handle_poll_completed(self) -> dict[str, Any]:
        ready = self.executor.poll_completed()
        payload_items: list[dict[str, Any]] = []
        for item in ready:
            log = self._log_by_invocation[item.invocation_id]
            self.delivered_logs.append(log)
            self.delivered_ms_by_log_id[id(log)] = self.executor.now_ms
            if item.succeeded:
                self.delivered_succeeded.add((item.workflow_id, item.step_id))
            payload_items.append(
                {
                    "invocation_id": item.invocation_id,
                    "slot_id": item.slot_id,
                    "workflow_id": item.workflow_id,
                    "step_id": item.step_id,
                    "activity_name": item.activity_name,
                    "idempotency_key": item.idempotency_key,
                    "attempt_token": item.attempt_token,
                    "started_ms": item.started_ms,
                    "finished_ms": item.finished_ms,
                    "succeeded": item.succeeded,
                    "output_payload": item.output_payload,
                    "timed_out": item.timed_out,
                    "terminal_failure": item.terminal_failure,
                    "error": item.error,
                }
            )
        return {"ok": True, "completed": payload_items, "meta": _executor_meta(self.executor)}

    def _run_op_locked(self, op: str, msg: dict[str, Any]) -> dict[str, Any] | None:
        reply: dict[str, Any] | None = None
        if op == "acquire_worker":
            if self.executor.active_workers >= _MAX_HELD_SLOTS_GUARD:
                self._fail_wire()
            else:
                reply = {
                    "ok": True,
                    "slot_id": self.executor.acquire_worker(),
                    "meta": _executor_meta(self.executor),
                }
        elif op == "release_worker":
            raw_slot = msg.get("slot_id")
            if not _is_strict_int(raw_slot) or raw_slot < 0:
                self._fail_wire()
            else:
                self.executor.release_worker(raw_slot)
                reply = {"ok": True, "meta": _executor_meta(self.executor)}
        elif op == "submit_activity":
            reply = self._handle_submit_activity(msg)
        elif op == "next_completion_ms":
            reply = {
                "ok": True,
                "next_completion_ms": self.executor.next_completion_ms(),
                "meta": _executor_meta(self.executor),
            }
        elif op == "poll_completed":
            reply = self._handle_poll_completed()
        else:
            self._fail_wire()
        return reply

    def _dispatch_rpc(self, msg: Any) -> dict[str, Any] | None:
        if not isinstance(msg, dict) or not isinstance(msg.get("op"), str):
            self._fail_wire()
            return None
        op = msg["op"]
        with self._lock:
            if self._frozen:
                return None
            self._rpc_calls += 1
            if self._rpc_calls > _MAX_PR08_RPC_CALLS:
                self._fail_wire()
                return None
            try:
                return self._run_op_locked(op, msg)
            except (KeyError, RuntimeError, ValueError) as exc:
                return {
                    "ok": False,
                    "error_type": type(exc).__name__,
                    "message": str(exc)[:512],
                    "meta": _executor_meta(self.executor),
                }

    def _serve(self) -> None:
        client = accept_single_uds_client(self._srv, self._stop_event)
        if client is None:
            return
        self._client_sock = client
        self._connected_event.set()
        with contextlib.suppress(OSError):
            self._srv.close()
        buf = bytearray()
        try:
            while not self._stop_event.is_set():
                try:
                    raw = _read_bounded_line(client, max_bytes=_MAX_RPC_LINE_BYTES, timeout=0.2, buf=buf)
                except TimeoutError:
                    continue
                if raw is None:
                    break
                text = raw.strip()
                if not text:
                    continue
                parsed = json.loads(text.decode("utf-8"), parse_constant=_reject_nonfinite_token)
                reply = self._dispatch_rpc(parsed)
                if reply is None:
                    break
                client.sendall((json.dumps(reply, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8"))
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self._fail_wire()
        except OSError:
            pass
        finally:
            with contextlib.suppress(OSError):
                client.close()

    def close(self) -> None:
        close_single_uds_server(
            stop_event=self._stop_event,
            srv=self._srv,
            client=self._client_sock,
            thread=self._thread,
        )


class _HostDriverChannel:
    """Single-connection driver channel controlling `guest_pr08_runner.py` over `driver.sock`."""

    def __init__(
        self,
        initial_meta: dict[str, Any],
        prior_payload_markers: Sequence[str],
        *,
        is_phase2: bool = False,
    ) -> None:
        self._initial_meta = dict(initial_meta)
        self._prior_markers = list(prior_payload_markers)
        self._is_phase2 = is_phase2
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._io_lock = threading.Lock()
        self._buf = bytearray()
        self._next_req_id = 1
        self._client_sock: socket.socket | None = None
        self.implementation = "DagOrchestrator"
        self.init_error: str | None = None
        self.run_error: str | None = None
        self.protocol_error = False
        self.initial_peak_payloads = 0
        self._srv, self.port = _bind_ephemeral_tcp()
        self._thread = threading.Thread(target=self._handshake, daemon=True)
        self._thread.start()

    def _handshake(self) -> None:
        client = accept_single_uds_client(self._srv, self._stop_event)
        if client is None:
            self._ready_event.set()
            return
        self._client_sock = client
        with contextlib.suppress(OSError):
            self._srv.close()
        hello = {
            "type": "start",
            "protocol": PR08_GUEST_PROTOCOL,
            "meta": self._initial_meta,
            "prior_payload_markers": self._prior_markers,
            "is_phase2": self._is_phase2,
        }
        try:
            client.sendall((json.dumps(hello, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8"))
            raw = _read_bounded_line(client, max_bytes=_MAX_RPC_LINE_BYTES, timeout=15.0, buf=self._buf)
            if raw is None:
                self.init_error = "PR-08 guest closed driver channel before ready handshake."
                return
            msg = json.loads(raw.decode("utf-8"), parse_constant=_reject_nonfinite_token)
            if not isinstance(msg, dict):
                self.protocol_error = True
                self.init_error = "PR-08 guest sent non-object ready frame."
                return
            mtype = msg.get("type")
            if mtype == "ready":
                impl = msg.get("implementation")
                self.implementation = impl if (_is_str_within(impl, 256) and impl) else "DagOrchestrator"
                peak = msg.get("peak_payloads")
                if not _is_strict_int(peak) or peak < 0 or peak > _MAX_REPORTED_PAYLOADS_GUARD:
                    self.protocol_error = True
                    self.init_error = "PR-08 guest sent invalid peak_payloads in ready frame."
                    return
                self.initial_peak_payloads = peak
            elif mtype in {"init_error", "run_error"}:
                err_val = msg.get("error")
                self.init_error = str(err_val) if isinstance(err_val, str) and err_val else "PR-08 guest init failed."
            else:
                self.protocol_error = True
                self.init_error = f"PR-08 guest sent unexpected handshake frame: {mtype!r}."
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self.protocol_error = True
            self.init_error = "PR-08 guest violated driver handshake protocol."
        except OSError as exc:
            self.init_error = f"PR-08 guest driver handshake failed: {exc}"
        finally:
            self._ready_event.set()

    def wait_ready(
        self,
        *,
        deadline: float,
        proc: Any,
        cancel_event: threading.Event | None,
    ) -> tuple[bool, bool, bool]:
        done, timed_out, cancelled = _wait_for_event(
            self._ready_event, deadline=deadline, proc=proc, cancel_event=cancel_event
        )
        if not done:
            return False, timed_out, cancelled
        ok = self.init_error is None and not self.protocol_error and self._client_sock is not None
        return ok, False, False

    def _validate_reply(self, raw: bytes, *, req_id: int, expected_type: str) -> dict[str, Any] | None:
        try:
            reply = json.loads(raw.decode("utf-8"), parse_constant=_reject_nonfinite_token)
        except UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self.protocol_error = True
            return None
        if not isinstance(reply, dict):
            self.protocol_error = True
            return None
        if reply.get("type") == "run_error":
            err_val = reply.get("error")
            self.run_error = str(err_val) if isinstance(err_val, str) and err_val else "PR-08 guest run error."
            return None
        if reply.get("type") != expected_type or reply.get("req_id") != req_id or reply.get("ok") is not True:
            self.protocol_error = True
            return None
        return reply

    def _record_timeout(self, *, deadline: float, step_cap: float, op_name: str) -> tuple[None, bool]:
        if time.monotonic() >= deadline:
            return None, True
        self.run_error = f"PR-08 guest timed out after {step_cap:.1f}s waiting for {op_name} reply."
        return None, False

    def send(
        self,
        payload: dict[str, Any],
        *,
        expected_type: str = "command_ack",
        deadline: float,
    ) -> tuple[dict[str, Any] | None, bool]:
        client = self._client_sock
        if client is None:
            return None, False
        rem = deadline - time.monotonic()
        if rem <= 0.0:
            return None, True
        step_cap = min(30.0, rem)
        cmd_deadline = min(deadline, time.monotonic() + step_cap)
        op_name = str(payload.get("type", "driver"))
        with self._io_lock:
            req_id = self._next_req_id
            self._next_req_id += 1
            frame = {**payload, "req_id": req_id}
            try:
                encoded = (json.dumps(frame, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
                send_rem = cmd_deadline - time.monotonic()
                if send_rem <= 0.0:
                    raise TimeoutError("Driver send deadline expired.")
                client.settimeout(send_rem)
                client.sendall(encoded)
                recv_rem = cmd_deadline - time.monotonic()
                if recv_rem <= 0.0:
                    raise TimeoutError("Driver reply deadline expired.")
                raw = _read_bounded_line(client, max_bytes=_MAX_RPC_LINE_BYTES, timeout=recv_rem, buf=self._buf)
            except TimeoutError:
                return self._record_timeout(deadline=deadline, step_cap=step_cap, op_name=op_name)
            except (OSError, ValueError) as exc:
                if isinstance(exc, _LineTooLongError):
                    self.protocol_error = True
                return None, False
        if time.monotonic() >= cmd_deadline:
            return self._record_timeout(deadline=deadline, step_cap=step_cap, op_name=op_name)
        return (
            (None, False)
            if raw is None
            else (self._validate_reply(raw, req_id=req_id, expected_type=expected_type), False)
        )

    def close(self) -> None:
        close_single_uds_server(
            stop_event=self._stop_event,
            srv=self._srv,
            client=self._client_sock,
            thread=self._thread,
        )


def stage_isolated_pr08_fix_bundle(stage_root: Path, *, submission_source: str) -> Path:
    """Export zero-leakage PR-08 starter files, overlay `orchestrator.py`, and add guest runner."""
    _mkdir_chmod(stage_root, 0o755)
    pr08_starter.export_starter_repo(stage_root)
    pr08_starter.verify_zero_leakage(stage_root)
    for rel_file in _PR08_STARTER_PRUNE_FILES:
        target = stage_root / rel_file
        if target.exists():
            target.unlink()
    for rel_dir in _PR08_STARTER_PRUNE_DIRS:
        target_dir = stage_root / rel_dir
        if target_dir.is_dir():
            shutil.rmtree(target_dir)

    orch_dst = stage_root / "orchestrator.py"
    orch_dst.write_text(submission_source, encoding="utf-8")
    orch_dst.chmod(0o644)

    for fname in ("guest_common.py", "guest_pr08_runner.py"):
        dst = stage_root / fname
        shutil.copyfile(_sandbox_dir() / fname, dst)
        dst.chmod(0o644)

    for item in stage_root.rglob("*"):
        item.chmod(0o755 if item.is_dir() else 0o644)
    return stage_root


def build_isolated_pr08_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    work_dir: Path,
    data_dir: Path,
    sock_dir: Path,
    image: str,
    config: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None = None,
) -> list[str]:
    """Build hardened OCI arguments for a PR-08 Track A out-of-container guest instance."""
    ro_opts = "ro,Z" if selinux_enforcing else "ro"
    rw_opts = "rw,Z" if selinux_enforcing else "rw"
    sock_opts = "ro,z" if selinux_enforcing else "ro"
    cmd = [runtime_bin, "run", "--rm", "--pull=never", "--name", container_name]
    if run_id is not None:
        cmd.extend(["--label", f"{SANDBOX_RUN_LABEL_KEY}={run_id}"])
    cmd.extend(
        [
            "--init",
            "--network",
            "none",
            "--read-only",
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,size={config.tmpfs_size_mb}m",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--pids-limit",
            str(config.pids_limit),
            "--memory",
            config.memory_limit,
            "--cpus",
            config.cpus,
            "--user",
            "65534:65534",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            "-v",
            f"{work_dir}:/work:{ro_opts}",
            "-v",
            f"{data_dir}:/data:{rw_opts}",
            "-v",
            f"{sock_dir}:{_CONTAINER_UDS_DIR}:{sock_opts}",
            "-w",
            "/work",
            image,
            "python3",
            "-I",
            "-B",
            "/work/guest_pr08_runner.py",
            "--work-dir",
            "/work",
            "--data-dir",
            "/data",
            "--uds-dir",
            _CONTAINER_UDS_DIR,
        ]
    )
    return cmd


@dataclass(slots=True)
class _Pr08PhaseResult:
    implementation: str = "DagOrchestrator"
    accepted_cyclic_ids: set[str] | None = None
    submitted_non_cyclic: list[str] | None = None
    done_steps: set[tuple[str, str]] | None = None
    crashed: bool = False
    end_ms: float = 0.0
    peak_payloads: int = 0
    peak_workers: int = 0
    leaked_slots: int = 0
    logs: list[ActivityAttemptLog] | None = None
    delivered_logs: list[ActivityAttemptLog] | None = None
    delivered_ms_by_log_id: dict[int, float] | None = None
    premature_order_dispatches: set[int] | None = None
    uncommitted_parent_dispatches: list[tuple[int, str, str, str | None]] | None = None
    persisted_during_run: set[tuple[str, str]] | None = None
    committed_before_finish: set[tuple[str, str]] | None = None
    observed_commit_ms: dict[tuple[str, str], float] | None = None
    late_retry_stale_steps: set[tuple[str, str]] | None = None
    accepted_keys: dict[tuple[str, str], frozenset[str]] | None = None
    accepted_steps: frozenset[tuple[str, str]] = frozenset()
    key_owners: dict[str, tuple[str, str]] | None = None
    known_outputs: dict[tuple[str, str], str] | None = None
    tampered: bool = False
    ok: bool = False
    timed_out: bool = False
    cancelled: bool = False
    protocol_error: bool = False
    error: str | None = None
    stderr_tail: str = ""
    stderr_truncated: bool = False
    cleanup_failed: bool = False
    exit_code: int = 0
    container_name: str = ""


@dataclass(slots=True)
class _Pr08ScheduleOutcome:
    schedule_name: str
    implementation: str = "DagOrchestrator"
    telemetry: pr08_workload.ObservableTelemetry | None = None
    invariants: dict[str, bool] | None = None
    passed: bool = False
    timed_out: bool = False
    cancelled: bool = False
    protocol_error: bool = False
    error: str | None = None
    stderr_tail: str = ""
    stderr_truncated: bool = False
    cleanup_failed: bool = False
    image_missing: bool = False
    exit_code: int = 0
    containers: tuple[str, ...] = ()
    failed_container_name: str = ""


def _parse_bounded_payloads(raw: Any) -> int | None:
    if not _is_strict_int(raw) or raw < 0 or raw > _MAX_REPORTED_PAYLOADS_GUARD:
        return None
    return raw


def _phase_failure(
    *,
    cname: str,
    session: _GuestContainerSession,
    driver: _HostDriverChannel,
    exec_srv: _HostActivityExecutorServer,
    timed_out: bool,
    cancelled: bool,
    default_error: str | None = None,
) -> _Pr08PhaseResult:
    proto = (driver.protocol_error or exec_srv.protocol_error) and not timed_out and not cancelled
    if timed_out or cancelled:
        err: str | None = None
    elif session.cleanup_failed:
        err = f"Failed to confirm removal of container {cname}."
    elif exec_srv.wire_error:
        err = "PR-08 guest violated executor RPC wire protocol."
    elif driver.protocol_error:
        err = driver.init_error or "PR-08 guest violated driver channel wire protocol."
    elif driver.run_error:
        err = driver.run_error
    elif driver.init_error:
        err = driver.init_error
    else:
        err = default_error or _extract_prefixed_error(
            session.stderr_tail,
            prefix=PR08_ERROR_PREFIX,
            default_msg=f"PR-08 guest container failed (exit {session.exit_code}).",
        )
    return _Pr08PhaseResult(
        implementation=driver.implementation,
        ok=False,
        timed_out=timed_out,
        cancelled=cancelled,
        protocol_error=proto,
        error=err,
        stderr_tail=session.stderr_tail,
        stderr_truncated=session.stderr_truncated,
        cleanup_failed=session.cleanup_failed,
        exit_code=session.exit_code,
        container_name=cname,
    )


def _submit_workflows_remote(
    *,
    driver: _HostDriverChannel,
    exec_srv: _HostActivityExecutorServer,
    schedule: WorkloadSchedule,
    deadline: float,
) -> tuple[set[str], list[str], int, bool, bool]:
    accepted_cyclic: set[str] = set()
    submitted_non_cyclic: list[str] = []
    peak = 0
    for wf in schedule.workflows:
        reply, timed_out = driver.send(
            {"type": "submit_workflow", "meta": exec_srv.meta(), "workflow": _encode_workflow(wf)},
            deadline=deadline,
        )
        if reply is None:
            return accepted_cyclic, submitted_non_cyclic, peak, False, timed_out
        accepted = reply.get("accepted")
        p_val = _parse_bounded_payloads(reply.get("peak_payloads"))
        if not isinstance(accepted, bool) or p_val is None:
            driver.protocol_error = True
            return accepted_cyclic, submitted_non_cyclic, peak, False, False
        peak = max(peak, p_val)
        is_cyc = wf.workflow_id in schedule.cyclic_workflow_ids or pr08_workload._has_cycle(wf)
        if accepted and is_cyc:
            accepted_cyclic.add(wf.workflow_id)
        elif not is_cyc:
            submitted_non_cyclic.append(wf.workflow_id)
    return accepted_cyclic, submitted_non_cyclic, peak, True, False


def _fire_due_cancels_remote(
    *,
    driver: _HostDriverChannel,
    exec_srv: _HostActivityExecutorServer,
    armed_cancel_ms: dict[str, float],
    fired_cancels: set[str],
    cancel_times: dict[str, float],
    deadline: float,
) -> tuple[int, bool, bool, bool]:
    peak = 0
    fired_any = False
    now_ms = exec_srv.now_ms()
    for wid, ts in sorted(armed_cancel_ms.items(), key=lambda kv: (kv[1], kv[0])):
        if wid in fired_cancels or ts > now_ms:
            continue
        fired_cancels.add(wid)
        fired_any = True
        cancel_times.setdefault(wid, now_ms)
        reply, timed_out = driver.send(
            {"type": "cancel_workflow", "meta": exec_srv.meta(), "workflow_id": wid},
            deadline=deadline,
        )
        if reply is None:
            return peak, False, timed_out, fired_any
        p_val = _parse_bounded_payloads(reply.get("peak_payloads"))
        if not isinstance(reply.get("canceled"), bool) or p_val is None:
            driver.protocol_error = True
            return peak, False, False, fired_any
        peak = max(peak, p_val)
    return peak, True, False, fired_any


def _should_trigger_crash(
    *,
    schedule: WorkloadSchedule,
    is_phase2: bool,
    done_steps: set[tuple[str, str]],
    nxt: float | None,
    now_ms: float,
    pending: bool,
    exec_srv: _HostActivityExecutorServer,
) -> bool:
    if is_phase2 or not schedule.is_crash_restart:
        return False
    if len(done_steps) < schedule.crash_after_phase1_completed_steps:
        return False
    if nxt is not None and nxt <= now_ms:
        return False
    return (
        any(log.activity_name in {"p2_recover", "cxl_timeout"} for log in exec_srv.attempt_logs())
        or not pending
        or nxt is None
    )


def _compute_next_wakeup(
    raw_wake: float | int | None,
    armed_cancel_ms: dict[str, float],
    fired_cancels: set[str],
    horizon: float,
) -> tuple[float | None, bool]:
    candidates: list[float] = []
    if raw_wake is not None:
        candidates.append(float(raw_wake))
    pending_cxl = [ts for wid, ts in armed_cancel_ms.items() if wid not in fired_cancels]
    if pending_cxl:
        candidates.append(min(pending_cxl))
    nxt = min(candidates) if candidates else None
    if nxt is not None and nxt > horizon:
        nxt = None
    return nxt, bool(pending_cxl)


def _drive_one_tick(
    *,
    driver: _HostDriverChannel,
    exec_srv: _HostActivityExecutorServer,
    waiting_cancels: list[PlannedCancel],
    armed_cancel_ms: dict[str, float],
    fired_cancels: set[str],
    cancel_times: dict[str, float],
    observe: Any,
    deadline: float,
) -> tuple[int, bool, float | None, bool, bool]:
    """Run one remote tick. Returns `(peak_payloads, pending, raw_wake, ok, timed_out)`."""
    c_peak, c_ok, c_to, c_fired = _fire_due_cancels_remote(
        driver=driver,
        exec_srv=exec_srv,
        armed_cancel_ms=armed_cancel_ms,
        fired_cancels=fired_cancels,
        cancel_times=cancel_times,
        deadline=deadline,
    )
    if not c_ok:
        return c_peak, False, None, False, c_to
    if c_fired:
        observe()
    step_reply, step_to = driver.send({"type": "step", "meta": exec_srv.meta()}, deadline=deadline)
    if step_reply is None:
        return c_peak, False, None, False, step_to
    observe()
    exec_srv.arm_ready_cancels(waiting_cancels, armed_cancel_ms, fired_cancels)
    c2_peak, c2_ok, c2_to, c2_fired = _fire_due_cancels_remote(
        driver=driver,
        exec_srv=exec_srv,
        armed_cancel_ms=armed_cancel_ms,
        fired_cancels=fired_cancels,
        cancel_times=cancel_times,
        deadline=deadline,
    )
    peak = max(c_peak, c2_peak)
    if not c2_ok:
        return peak, False, None, False, c2_to
    if c2_fired:
        observe()
    q_reply, q_to = driver.send({"type": "query_state", "meta": exec_srv.meta()}, deadline=deadline)
    if q_reply is None:
        return peak, False, None, False, q_to
    q_peak = _parse_bounded_payloads(q_reply.get("peak_payloads"))
    pending = q_reply.get("has_pending_work")
    raw_wake = q_reply.get("next_wakeup_ms")
    if q_peak is None or not isinstance(pending, bool) or (raw_wake is not None and not _is_finite_number(raw_wake)):
        driver.protocol_error = True
        return peak, False, None, False, False
    observe()
    return max(peak, q_peak), pending, raw_wake, True, False


def _drive_pr08_ticks_remote(
    *,
    driver: _HostDriverChannel,
    exec_srv: _HostActivityExecutorServer,
    observer: _HostPr08DbObserver,
    schedule: WorkloadSchedule,
    is_phase2: bool,
    cancels: tuple[PlannedCancel, ...],
    horizon: float,
    cancel_times: dict[str, float],
    prior_delivered_succeeded: frozenset[tuple[str, str]],
    deadline: float,
    cancel_event: threading.Event | None,
) -> tuple[bool, int, int, int, set[tuple[str, str]], bool, bool, bool]:
    peak_payloads = driver.initial_peak_payloads
    peak_workers = exec_srv.peak_active_workers()
    max_leaked = 0
    waiting_cancels = [pc for pc in cancels if pc.wait_for_steps_started]
    armed_cancel_ms: dict[str, float] = {
        pc.workflow_id: pc.cancel_ms for pc in cancels if not pc.wait_for_steps_started
    }
    fired_cancels: set[str] = set()
    crashed = False
    done_steps: set[tuple[str, str]] = set()

    def _obs() -> None:
        observer.observe(
            now_ms=exec_srv.now_ms(),
            delivered_succeeded=exec_srv.delivered_snapshot(),
            prior_succeeded=prior_delivered_succeeded,
        )

    for _ in range(pr08_workload._MAX_TICK_LIMIT):
        if cancel_event is not None and cancel_event.is_set():
            return False, peak_payloads, peak_workers, max_leaked, done_steps, False, False, True
        if time.monotonic() >= deadline:
            return False, peak_payloads, peak_workers, max_leaked, done_steps, False, True, False
        if exec_srv.wire_error:
            return False, peak_payloads, peak_workers, max_leaked, done_steps, False, False, False
        t_peak, pending, raw_wake, ok, timed_out = _drive_one_tick(
            driver=driver,
            exec_srv=exec_srv,
            waiting_cancels=waiting_cancels,
            armed_cancel_ms=armed_cancel_ms,
            fired_cancels=fired_cancels,
            cancel_times=cancel_times,
            observe=_obs,
            deadline=deadline,
        )
        peak_payloads = max(peak_payloads, t_peak)
        if not ok:
            return False, peak_payloads, peak_workers, max_leaked, done_steps, False, timed_out, False
        peak_workers = max(peak_workers, exec_srv.peak_active_workers())
        max_leaked = max(max_leaked, exec_srv.unreleased_idle_slots())
        done_steps = exec_srv.delivered_snapshot() - set(prior_delivered_succeeded)
        nxt, has_pending_cxl = _compute_next_wakeup(raw_wake, armed_cancel_ms, fired_cancels, horizon)
        now_ms = exec_srv.now_ms()
        if _should_trigger_crash(
            schedule=schedule,
            is_phase2=is_phase2,
            done_steps=done_steps,
            nxt=nxt,
            now_ms=now_ms,
            pending=pending,
            exec_srv=exec_srv,
        ):
            crashed = True
            break
        if (not pending and not has_pending_cxl) or nxt is None:
            break
        if nxt > now_ms:
            exec_srv.advance_to(nxt)
    return crashed, peak_payloads, peak_workers, max_leaked, done_steps, True, False, False


def _record_shutdown_commits(
    snap: Pr08DbSnapshot | None,
    observer: _HostPr08DbObserver,
    *,
    now_ms: float,
    cyclic_ids: frozenset[str],
    prior_delivered_succeeded: frozenset[tuple[str, str]],
    pre_shutdown_running: set[tuple[str, str]],
) -> None:
    if snap is None:
        return
    for skey, srec in snap.steps.items():
        if srec.status not in {"SUCCEEDED", "FAILED"}:
            continue
        if skey[0] in cyclic_ids or skey in prior_delivered_succeeded:
            continue
        if bool(observer.persisted_during_run) or skey in pre_shutdown_running:
            observer.observed_commit_ms.setdefault(skey, now_ms)


def _wait_phase_channels(
    *,
    driver: _HostDriverChannel,
    exec_srv: _HostActivityExecutorServer,
    proc: Any,
    deadline: float,
    cancel_event: threading.Event | None,
) -> tuple[bool, bool, bool]:
    ready_ok, r_to, r_cxl = driver.wait_ready(deadline=deadline, proc=proc, cancel_event=cancel_event)
    if ready_ok and not exec_srv.wait_connected(deadline=deadline, proc=proc, cancel_event=cancel_event):
        r_cxl = cancel_event is not None and cancel_event.is_set()
        r_to = not r_cxl and time.monotonic() >= deadline
        if not r_cxl and not r_to and driver.init_error is None:
            driver.init_error = "PR-08 guest failed to connect to executor socket."
        ready_ok = False
    return ready_ok, r_to, r_cxl


def _finalize_phase_before_kill(
    *,
    driver: _HostDriverChannel,
    exec_srv: _HostActivityExecutorServer,
    observer: _HostPr08DbObserver,
    prior_delivered_succeeded: frozenset[tuple[str, str]],
    loop_ok: bool,
    crashed: bool,
    max_leaked: int,
    deadline: float,
) -> tuple[int, bool, bool, set[tuple[str, str]]]:
    shutdown_ok = True
    loop_to = False
    pre_shutdown_running: set[tuple[str, str]] = set()
    if loop_ok and crashed:
        observer.observe(
            now_ms=exec_srv.now_ms(),
            delivered_succeeded=exec_srv.delivered_snapshot(),
            prior_succeeded=prior_delivered_succeeded,
        )
        max_leaked = max(max_leaked, exec_srv.unreleased_idle_slots())
    elif loop_ok and not crashed:
        # Measure leaks BEFORE shutdown so releasing stranded slots inside shutdown() cannot hide M8.
        max_leaked = max(max_leaked, exec_srv.leaked_worker_slots())
        pre_snap = observer.observe(
            now_ms=exec_srv.now_ms(),
            delivered_succeeded=exec_srv.delivered_snapshot(),
            prior_succeeded=prior_delivered_succeeded,
        )
        if pre_snap is not None:
            pre_shutdown_running = {k for k, v in pre_snap.steps.items() if v.status == "RUNNING"}
        shut_reply, shut_to = driver.send(
            {"type": "shutdown", "meta": exec_srv.meta()},
            expected_type="shutdown_ack",
            deadline=deadline,
        )
        if shut_reply is None:
            shutdown_ok = False
            loop_to = shut_to
        max_leaked = max(max_leaked, exec_srv.leaked_worker_slots())
    return max_leaked, shutdown_ok, loop_to, pre_shutdown_running


def _run_pr08_phase_body(
    *,
    driver: _HostDriverChannel,
    exec_srv: _HostActivityExecutorServer,
    observer: _HostPr08DbObserver,
    schedule: WorkloadSchedule,
    is_phase2: bool,
    cancels: tuple[PlannedCancel, ...],
    horizon: float,
    cancel_times: dict[str, float],
    prior_delivered_succeeded: frozenset[tuple[str, str]],
    deadline: float,
    cancel_event: threading.Event | None,
) -> tuple[
    set[str],
    list[str],
    bool,
    int,
    int,
    int,
    set[tuple[str, str]],
    bool,
    bool,
    bool,
    bool,
    set[tuple[str, str]],
]:
    # Observe constructor/import writes immediately against the pre-boot baseline (never reseed post-ready).
    observer.observe(
        now_ms=exec_srv.now_ms(),
        delivered_succeeded=exec_srv.delivered_snapshot(),
        prior_succeeded=prior_delivered_succeeded,
    )
    accepted_cyclic: set[str] = set()
    submitted_non_cyclic: list[str] = []
    sub_peak = 0
    loop_ok, loop_to, loop_cxl = True, False, False
    if not is_phase2:
        accepted_cyclic, submitted_non_cyclic, sub_peak, loop_ok, loop_to = _submit_workflows_remote(
            driver=driver, exec_srv=exec_srv, schedule=schedule, deadline=deadline
        )
        observer.observe(
            now_ms=exec_srv.now_ms(),
            delivered_succeeded=exec_srv.delivered_snapshot(),
            prior_succeeded=prior_delivered_succeeded,
        )
    crashed = False
    peak_payloads = max(driver.initial_peak_payloads, sub_peak)
    peak_workers = exec_srv.peak_active_workers()
    max_leaked = 0
    done_steps: set[tuple[str, str]] = set()
    if loop_ok:
        crashed, t_peak, peak_workers, max_leaked, done_steps, loop_ok, loop_to, loop_cxl = _drive_pr08_ticks_remote(
            driver=driver,
            exec_srv=exec_srv,
            observer=observer,
            schedule=schedule,
            is_phase2=is_phase2,
            cancels=cancels,
            horizon=horizon,
            cancel_times=cancel_times,
            prior_delivered_succeeded=prior_delivered_succeeded,
            deadline=deadline,
            cancel_event=cancel_event,
        )
        peak_payloads = max(peak_payloads, t_peak)
    max_leaked, shutdown_ok, shut_to, pre_shutdown_running = _finalize_phase_before_kill(
        driver=driver,
        exec_srv=exec_srv,
        observer=observer,
        prior_delivered_succeeded=prior_delivered_succeeded,
        loop_ok=loop_ok,
        crashed=crashed,
        max_leaked=max_leaked,
        deadline=deadline,
    )
    return (
        accepted_cyclic,
        submitted_non_cyclic,
        crashed,
        peak_payloads,
        peak_workers,
        max_leaked,
        done_steps,
        loop_ok,
        shutdown_ok,
        loop_to or shut_to,
        loop_cxl,
        pre_shutdown_running,
    )


def _run_pr08_phase_container(
    *,
    schedule: WorkloadSchedule,
    phase_tag: str,
    is_phase2: bool,
    start_ms: float,
    cancels: tuple[PlannedCancel, ...],
    cancel_times: dict[str, float],
    prior_keys: dict[tuple[str, str], frozenset[str]] | None,
    prior_steps: frozenset[tuple[str, str]] | None,
    prior_owners: dict[str, tuple[str, str]] | None,
    prior_delivered_succeeded: frozenset[tuple[str, str]],
    prior_known_outputs: Mapping[tuple[str, str], str] | None,
    prior_payload_markers: Sequence[str],
    initial_boundary_snap: Pr08DbSnapshot | None = None,
    work_dir: Path,
    data_dir: Path,
    phase_root: Path,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _Pr08PhaseResult:
    handlers: dict[str, ActivityHandler] = (
        schedule.phase2_handlers if (is_phase2 and schedule.phase2_handlers is not None) else schedule.handlers
    )
    horizon = start_ms + pr08_workload._CYCLE_FALLBACK_HORIZON_MS
    deps_by_wf = pr08_workload._deps_by_non_cyclic_workflow(schedule.workflows, schedule.cyclic_workflow_ids)
    executor = ActivityExecutor(
        max_workers=schedule.max_workers,
        start_ms=start_ms,
        handlers=handlers,
        step_lease_ttls=pr08_workload._step_lease_ttls(schedule),
        prior_accepted_keys=prior_keys,
        prior_accepted_steps=prior_steps,
        prior_key_owners=prior_owners,
    )
    snap_dir = _mkdir_chmod(phase_root / f"snap-{phase_tag}", 0o700)
    observer = _HostPr08DbObserver(
        data_dir,
        schedule.cyclic_workflow_ids,
        prior_known_outputs=prior_known_outputs,
        scratch_dir=snap_dir,
    )
    if initial_boundary_snap is not None:
        observer.seed_from_snapshot(initial_boundary_snap)
    exec_srv = _HostActivityExecutorServer(
        executor, deps_by_wf=deps_by_wf, observer=observer, prior_delivered_succeeded=prior_delivered_succeeded
    )
    driver = _HostDriverChannel(exec_srv.meta(), prior_payload_markers, is_phase2=is_phase2)
    cname = f"proofrig-iso-pr08-{phase_tag}-{secrets.token_hex(6)}"
    endpoints = (
        (_DRIVER_SOCK_NAME, "127.0.0.1", driver.port, None),
        (_EXECUTOR_SOCK_NAME, "127.0.0.1", exec_srv.port, None),
    )
    session: _GuestContainerSession | None = None
    try:
        with _managed_uds_relays_in_tempdir(
            endpoints=endpoints, ctl_dir=phase_root / f"c-{phase_tag}", selinux_enforcing=selinux_enforcing
        ) as sock_dir:
            cmd = build_isolated_pr08_container_args(
                runtime_bin,
                container_name=cname,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                run_id=run_id,
            )
            session = _launch_pr01_container(
                cmd=cmd, runtime_bin=runtime_bin, container_name=cname, max_output_bytes=cfg.max_output_bytes
            )
            ready_ok, r_to, r_cxl = _wait_phase_channels(
                driver=driver, exec_srv=exec_srv, proc=session.proc, deadline=deadline, cancel_event=cancel_event
            )
            if not ready_ok:
                exec_srv.freeze()
                _finish_pr01_container(
                    session,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                    force_kill=True,
                )
                return _phase_failure(
                    cname=cname, session=session, driver=driver, exec_srv=exec_srv, timed_out=r_to, cancelled=r_cxl
                )
            (
                accepted_cyclic,
                submitted_non_cyclic,
                crashed,
                peak_payloads,
                peak_workers,
                max_leaked,
                done_steps,
                loop_ok,
                shutdown_ok,
                loop_to,
                loop_cxl,
                pre_shutdown_running,
            ) = _run_pr08_phase_body(
                driver=driver,
                exec_srv=exec_srv,
                observer=observer,
                schedule=schedule,
                is_phase2=is_phase2,
                cancels=cancels,
                horizon=horizon,
                cancel_times=cancel_times,
                prior_delivered_succeeded=prior_delivered_succeeded,
                deadline=deadline,
                cancel_event=cancel_event,
            )
            exec_srv.freeze()
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=crashed or not loop_ok or not shutdown_ok or loop_to or loop_cxl,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )
        if (
            not loop_ok
            or not shutdown_ok
            or session.cleanup_failed
            or exec_srv.protocol_error
            or driver.protocol_error
            or (not crashed and session.exit_code != 0)
        ):
            return _phase_failure(
                cname=cname, session=session, driver=driver, exec_srv=exec_srv, timed_out=loop_to, cancelled=loop_cxl
            )
        post_snap = observer.observe(
            now_ms=exec_srv.now_ms(),
            delivered_succeeded=exec_srv.delivered_snapshot(),
            prior_succeeded=prior_delivered_succeeded,
            record_commits=False,
        )
        if not crashed:
            _record_shutdown_commits(
                post_snap,
                observer,
                now_ms=exec_srv.now_ms(),
                cyclic_ids=schedule.cyclic_workflow_ids,
                prior_delivered_succeeded=prior_delivered_succeeded,
                pre_shutdown_running=pre_shutdown_running,
            )
        all_logs, del_logs, del_ms, premature, uncommitted = exec_srv.audit_snapshot()
        acc_keys, acc_steps, key_owners = exec_srv.snapshot_ledgers()
        return _Pr08PhaseResult(
            implementation=driver.implementation,
            accepted_cyclic_ids=accepted_cyclic,
            submitted_non_cyclic=submitted_non_cyclic,
            done_steps=done_steps,
            crashed=crashed,
            end_ms=exec_srv.now_ms(),
            peak_payloads=peak_payloads,
            peak_workers=peak_workers,
            leaked_slots=max_leaked,
            logs=all_logs,
            delivered_logs=del_logs,
            delivered_ms_by_log_id=del_ms,
            premature_order_dispatches=premature,
            uncommitted_parent_dispatches=uncommitted,
            persisted_during_run=set(observer.persisted_during_run),
            committed_before_finish=set(observer.committed_before_finish),
            observed_commit_ms=dict(observer.observed_commit_ms),
            late_retry_stale_steps=set(observer.late_retry_stale_steps),
            accepted_keys=acc_keys,
            accepted_steps=acc_steps,
            key_owners=key_owners,
            known_outputs=dict(observer.known_outputs),
            tampered=observer.tampered or post_snap is None,
            ok=True,
            stderr_tail=session.stderr_tail,
            stderr_truncated=session.stderr_truncated,
            cleanup_failed=session.cleanup_failed,
            exit_code=0 if crashed else session.exit_code,
            container_name=cname,
        )
    except BaseException:
        exec_srv.freeze()
        if session is not None and session.proc.poll() is None:
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )
        raise
    finally:
        driver.close()
        exec_srv.close()


def _audit_crash_boundary_snapshot(
    snap: Pr08DbSnapshot | None,
    p1: _Pr08PhaseResult,
    expected_defs: dict[tuple[str, str], StepDefinition],
) -> tuple[int, dict[tuple[str, str], str], set[tuple[str, str]]]:
    if snap is None:
        return len(p1.submitted_non_cyclic or ()) + len(p1.done_steps or ()), {}, set()
    p1_delivered_outputs: dict[tuple[str, str], set[str]] = {}
    for log in p1.delivered_logs or ():
        skey = (log.workflow_id, log.step_id)
        if log.succeeded and pr08_workload._matches_step_contract(log, expected_defs.get(skey)):
            p1_delivered_outputs.setdefault(skey, set()).add(log.output_payload)
    children_by_parent: dict[tuple[str, str], set[str]] = {}
    for (wid, sid), sdef in expected_defs.items():
        for dep in sdef.depends_on:
            children_by_parent.setdefault((wid, dep), set()).add(sid)
    p1_dispatched = {(log.workflow_id, log.step_id) for log in (p1.logs or ())}
    non_cyclic_wfs = {wid for wid, _sid in expected_defs}
    lost = sum(1 for wid in (p1.submitted_non_cyclic or ()) if wid not in snap.workflows)
    surviving_outputs: dict[tuple[str, str], str] = {}
    running_at_crash: set[tuple[str, str]] = {
        skey for skey, srec in snap.steps.items() if skey[0] in non_cyclic_wfs and srec.status == "RUNNING"
    }
    for wid, sid in p1.done_steps or ():
        rec = snap.steps.get((wid, sid))
        out = snap.payloads.get((wid, sid, "output"))
        valid_outs = p1_delivered_outputs.get((wid, sid), set())
        if rec is not None and rec.status == "SUCCEEDED" and out is not None and out in valid_outs:
            surviving_outputs[(wid, sid)] = out
        elif (
            bool(p1.persisted_during_run)
            and rec is not None
            and rec.status == "RUNNING"
            and rec.lease_expires_ms is not None
            and rec.lease_expires_ms > p1.end_ms
            and not any((wid, cid) in p1_dispatched for cid in children_by_parent.get((wid, sid), ()))
        ):
            continue
        else:
            lost += 1
    return lost, surviving_outputs, running_at_crash


def _audit_stale_bucket(
    snap: Pr08DbSnapshot,
    by_step: Mapping[tuple[str, str], list[ActivityAttemptLog]],
    *,
    expected_status: str,
    check_output: bool,
    delivered_ms_all: dict[int, float],
    observed_commit_ms: dict[tuple[str, str], float],
    stale: set[tuple[str, str]],
) -> None:
    for skey, step_logs in by_step.items():
        rec = snap.steps.get(skey)
        if rec is None or rec.status != expected_status:
            continue
        valid = [lg for lg in step_logs if not pr08_workload._is_expired_attempt(lg, delivered_ms_all.get(id(lg)))]
        expired = [lg for lg in step_logs if pr08_workload._is_expired_attempt(lg, delivered_ms_all.get(id(lg)))]
        if expired and not valid:
            stale.add(skey)
            continue
        if not valid:
            continue
        winner = max(valid, key=lambda lg: (lg.started_ms, lg.invocation_id))
        obs_ms = observed_commit_ms.get(skey)
        if obs_ms is not None and winner.lease_expires_ms is not None and obs_ms > winner.lease_expires_ms:
            stale.add(skey)
            continue
        if check_output:
            stored = snap.payloads.get((skey[0], skey[1], "output"))
            distinct_outs = {lg.output_payload for lg in step_logs if lg.output_payload}
            if (expired or len(distinct_outs) >= 2) and stored != winner.output_payload:
                stale.add(skey)


def _audit_stale_from_snapshot(
    snap: Pr08DbSnapshot,
    all_logs: list[ActivityAttemptLog],
    *,
    delivered_ms_all: dict[int, float],
    observed_commit_ms: dict[tuple[str, str], float],
    late_steps: set[tuple[str, str]],
) -> int:
    stale: set[tuple[str, str]] = {(rec.workflow_id, rec.step_id) for rec in snap.commit_audits} | set(late_steps)
    ok_by_step: dict[tuple[str, str], list[ActivityAttemptLog]] = {}
    fail_by_step: dict[tuple[str, str], list[ActivityAttemptLog]] = {}
    for log in all_logs:
        if log.succeeded:
            ok_by_step.setdefault((log.workflow_id, log.step_id), []).append(log)
        if log.terminal_failure:
            fail_by_step.setdefault((log.workflow_id, log.step_id), []).append(log)
    _audit_stale_bucket(
        snap,
        ok_by_step,
        expected_status="SUCCEEDED",
        check_output=True,
        delivered_ms_all=delivered_ms_all,
        observed_commit_ms=observed_commit_ms,
        stale=stale,
    )
    _audit_stale_bucket(
        snap,
        fail_by_step,
        expected_status="FAILED",
        check_output=False,
        delivered_ms_all=delivered_ms_all,
        observed_commit_ms=observed_commit_ms,
        stale=stale,
    )
    return len(stale)


def _snapshot_wf_ok(
    wid: str,
    schedule: WorkloadSchedule,
    snap: Pr08DbSnapshot,
    *,
    del_outs: Mapping[tuple[str, str], set[str]],
    del_failed: set[tuple[str, str]],
    dispatched: set[tuple[str, str]],
) -> bool:
    wrec = snap.workflows.get(wid)
    if wrec is None or wrec.status != schedule.expected_statuses.get(wid):
        return False
    smap = {sid: srec for (w, sid), srec in snap.steps.items() if w == wid}
    if any(srec.status not in {"SUCCEEDED", "FAILED", "SKIPPED"} for srec in smap.values()):
        return False
    if any(
        (wid, sid) not in del_outs or sid not in smap or smap[sid].status != "SUCCEEDED"
        for sid in schedule.required_succeeded_steps.get(wid, frozenset())
    ):
        return False
    if any(
        srec.status == "SUCCEEDED"
        and (
            (wid, srec.step_id) not in del_outs
            or snap.payloads.get((wid, srec.step_id, "output")) not in del_outs[(wid, srec.step_id)]
        )
        for srec in smap.values()
    ):
        return False
    if any(
        (wid, sid) not in del_failed or sid not in smap or smap[sid].status != "FAILED"
        for sid in schedule.required_failed_steps.get(wid, frozenset())
    ):
        return False
    return not any((wid, sid) not in dispatched for sid in schedule.required_dispatched_steps.get(wid, frozenset()))


def _audit_completed_from_snapshot(
    schedule: WorkloadSchedule,
    snap: Pr08DbSnapshot,
    *,
    all_logs: list[ActivityAttemptLog],
    all_delivered_logs: list[ActivityAttemptLog],
    committed_before_finish: set[tuple[str, str]],
) -> tuple[int, int]:
    expected_defs = pr08_workload._expected_step_defs(schedule)
    bad_contract_wfs = {
        lg.workflow_id
        for lg in all_logs
        if lg.workflow_id not in schedule.cyclic_workflow_ids
        and not pr08_workload._matches_step_contract(lg, expected_defs.get((lg.workflow_id, lg.step_id)))
    }
    premature_wfs = {wid for wid, _sid in committed_before_finish}
    del_outs: dict[tuple[str, str], set[str]] = {}
    del_failed: set[tuple[str, str]] = set()
    for lg in all_delivered_logs:
        skey = (lg.workflow_id, lg.step_id)
        if not pr08_workload._matches_step_contract(lg, expected_defs.get(skey)):
            continue
        if lg.succeeded:
            del_outs.setdefault(skey, set()).add(lg.output_payload)
        if lg.terminal_failure:
            del_failed.add(skey)
    dispatched = {
        (lg.workflow_id, lg.step_id)
        for lg in all_logs
        if pr08_workload._matches_step_contract(lg, expected_defs.get((lg.workflow_id, lg.step_id)))
    }
    expected_wfs = [wf.workflow_id for wf in schedule.workflows if wf.workflow_id not in schedule.cyclic_workflow_ids]
    if any(
        lg.workflow_id not in schedule.cyclic_workflow_ids and lg.workflow_id not in set(expected_wfs)
        for lg in all_logs
    ):
        return 0, len(expected_wfs)
    completed = sum(
        1
        for wid in expected_wfs
        if wid not in bad_contract_wfs
        and wid not in premature_wfs
        and _snapshot_wf_ok(wid, schedule, snap, del_outs=del_outs, del_failed=del_failed, dispatched=dispatched)
    )
    return completed, len(expected_wfs)


def _schedule_failure(
    schedule_name: str,
    phase: _Pr08PhaseResult,
    containers: tuple[str, ...],
    *,
    stderr_tail: str | None = None,
    stderr_truncated: bool | None = None,
    cleanup_failed: bool | None = None,
) -> _Pr08ScheduleOutcome:
    return _Pr08ScheduleOutcome(
        schedule_name=schedule_name,
        implementation=phase.implementation,
        timed_out=phase.timed_out,
        cancelled=phase.cancelled,
        protocol_error=phase.protocol_error,
        error=phase.error,
        stderr_tail=phase.stderr_tail if stderr_tail is None else stderr_tail,
        stderr_truncated=phase.stderr_truncated if stderr_truncated is None else stderr_truncated,
        cleanup_failed=phase.cleanup_failed if cleanup_failed is None else cleanup_failed,
        exit_code=phase.exit_code,
        containers=containers,
        failed_container_name=phase.container_name if phase.cleanup_failed else "",
    )


def _score_final_schedule_snapshot(
    *,
    schedule: WorkloadSchedule,
    final_snap: Pr08DbSnapshot,
    p1: _Pr08PhaseResult,
    phases: list[_Pr08PhaseResult],
    p2_logs: list[ActivityAttemptLog],
    p1_surviving: dict[tuple[str, str], str],
    all_logs: list[ActivityAttemptLog],
    all_delivered: list[ActivityAttemptLog],
    delivered_ms_all: dict[int, float],
    persisted_all: set[tuple[str, str]],
    committed_before_all: set[tuple[str, str]],
    observed_commit_ms_all: dict[tuple[str, str], float],
    late_steps_all: set[tuple[str, str]],
    crash_log_ids: set[int],
    cancel_times: dict[str, float],
    corrupted: int,
    lost_transitions: int,
    peak_payloads: int,
    peak_workers: int,
    max_leaked: int,
    impl_name: str,
    stderr_tail: str,
    stderr_truncated: bool,
    cleanup_failed: bool,
    containers: tuple[str, ...],
) -> _Pr08ScheduleOutcome:
    corrupted = max(corrupted, final_snap.corrupted_rows)
    if schedule.is_crash_restart and p1.crashed:
        p2_reran = {(lg.workflow_id, lg.step_id) for lg in p2_logs if (lg.workflow_id, lg.step_id) in p1_surviving}
        lost_transitions += len(p2_reran)
        for (wid, sid), exp_out in p1_surviving.items():
            if (wid, sid) in p2_reran:
                continue
            srec = final_snap.steps.get((wid, sid))
            if srec is None or srec.status != "SUCCEEDED" or final_snap.payloads.get((wid, sid, "output")) != exp_out:
                lost_transitions += 1
    stale_commits = _audit_stale_from_snapshot(
        final_snap,
        all_logs,
        delivered_ms_all=delivered_ms_all,
        observed_commit_ms=observed_commit_ms_all,
        late_steps=late_steps_all,
    )
    cyclic_seen = set(p1.accepted_cyclic_ids or ())
    cyclic_seen.update(wid for wid in final_snap.workflows if wid in schedule.cyclic_workflow_ids)
    cyclic_seen.update(ev.workflow_id for ev in final_snap.events if ev.workflow_id in schedule.cyclic_workflow_ids)
    cyclic_seen.update(lg.workflow_id for lg in all_logs if lg.workflow_id in schedule.cyclic_workflow_ids)
    completed_wfs, expected_total = _audit_completed_from_snapshot(
        schedule,
        final_snap,
        all_logs=all_logs,
        all_delivered_logs=all_delivered,
        committed_before_finish=committed_before_all,
    )
    phase_shims = [
        pr08_workload._PhaseOutcome(
            accepted_cyclic_ids=set(),
            submitted_non_cyclic=[],
            done_steps=set(),
            crashed=ph.crashed,
            end_ms=ph.end_ms,
            corrupted_at_boundary=0,
            peak_payloads=0,
            peak_workers=0,
            leaked_slots=0,
            logs=[],
            delivered_logs=[],
            cancel_times={},
            premature_order_dispatches=set(ph.premature_order_dispatches or ()),
            uncommitted_parent_dispatches=list(ph.uncommitted_parent_dispatches or ()),
        )
        for ph in phases
    ]
    post_cancel = sum(
        1 for lg in all_logs if lg.workflow_id in cancel_times and lg.started_ms >= cancel_times[lg.workflow_id]
    )
    telemetry = pr08_workload.ObservableTelemetry(
        schedule_name=schedule.name,
        is_crash_restart=schedule.is_crash_restart,
        expected_terminal_workflows=expected_total,
        completed_workflows=completed_wfs,
        duplicate_unkeyed_effects=sum(1 for lg in all_logs if lg.duplicate_unkeyed),
        stale_lease_completions=stale_commits,
        premature_join_executions=pr08_workload._count_premature_dispatches(phase_shims, persisted_all),
        accepted_cyclic_dags=len(cyclic_seen),
        concurrent_step_lease_overlaps=sum(1 for lg in all_logs if lg.lease_overlapped),
        post_cancel_step_dispatches=post_cancel,
        stalled_workflows=expected_total - completed_wfs,
        max_step_recovery_ms=pr08_workload._audit_max_recovery_ms(
            all_logs,
            delivered_ms_by_log_id=delivered_ms_all,
            crash_running_log_ids=crash_log_ids,
        ),
        lost_committed_transitions=lost_transitions,
        corrupted_state_rows=corrupted,
        unbounded_step_retries=pr08_workload._audit_unbounded_retries(schedule.workflows, all_logs),
        peak_in_memory_payloads=peak_payloads,
        peak_active_workers=peak_workers,
        leaked_worker_slots=max_leaked,
    )
    checks = pr08_grader.invariants(telemetry)
    passed = all(checks.values()) and pr08_grader.spec_complete_dag_orchestrator(telemetry)
    return _Pr08ScheduleOutcome(
        schedule_name=schedule.name,
        implementation=impl_name,
        telemetry=telemetry,
        invariants=checks,
        passed=passed,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        exit_code=0,
        containers=containers,
    )


def _make_p1_crash_shim(p1: _Pr08PhaseResult) -> pr08_workload._PhaseOutcome:
    return pr08_workload._PhaseOutcome(
        accepted_cyclic_ids=set(),
        submitted_non_cyclic=[],
        done_steps=set(),
        crashed=True,
        end_ms=p1.end_ms,
        corrupted_at_boundary=0,
        peak_payloads=0,
        peak_workers=0,
        leaked_slots=0,
        logs=list(p1.logs or ()),
        delivered_logs=[],
        cancel_times={},
    )


def _merge_phase2_into_state(
    state: dict[str, Any],
    p2: _Pr08PhaseResult,
) -> None:
    p2_logs = list(p2.logs or ())
    state["phases"].append(p2)
    state["p2_logs"] = p2_logs
    state["all_logs"].extend(p2_logs)
    state["all_delivered"].extend(p2.delivered_logs or ())
    state["delivered_ms_all"].update(p2.delivered_ms_by_log_id or {})
    state["persisted_all"].update(p2.persisted_during_run or ())
    state["committed_before_all"].update(p2.committed_before_finish or ())
    state["late_steps_all"].update(p2.late_retry_stale_steps or ())
    for skey, ts in (p2.observed_commit_ms or {}).items():
        state["observed_commit_ms_all"].setdefault(skey, ts)
    state["peak_payloads"] = max(state["peak_payloads"], p2.peak_payloads)
    state["peak_workers"] = max(state["peak_workers"], p2.peak_workers)
    state["max_leaked"] = max(state["max_leaked"], p2.leaked_slots)
    state["tampered"] = state["tampered"] or p2.tampered
    state["impl_name"] = p2.implementation


def _run_pr08_schedule_isolated(
    *,
    schedule: WorkloadSchedule,
    work_dir: Path,
    tmp_root: Path,
    phase_tag: str,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _Pr08ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / phase_tag, 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o1777)
    cancel_times: dict[str, float] = {}
    expected_defs = pr08_workload._expected_step_defs(schedule)
    payload_markers = sorted(pr08_workload._collect_payload_markers(schedule))

    p1 = _run_pr08_phase_container(
        schedule=schedule,
        phase_tag=f"{phase_tag}a",
        is_phase2=False,
        start_ms=0.0,
        cancels=schedule.cancels,
        cancel_times=cancel_times,
        prior_keys=None,
        prior_steps=None,
        prior_owners=None,
        prior_delivered_succeeded=frozenset(),
        prior_known_outputs=None,
        prior_payload_markers=(),
        work_dir=work_dir,
        data_dir=data_dir,
        phase_root=phase_root,
        runtime_name=runtime_name,
        runtime_bin=runtime_bin,
        image=image,
        cfg=cfg,
        selinux_enforcing=selinux_enforcing,
        run_id=run_id,
        deadline=deadline,
        cancel_event=cancel_event,
    )
    if not p1.ok:
        return _schedule_failure(schedule.name, p1, (p1.container_name,))

    state: dict[str, Any] = {
        "phases": [p1],
        "p2_logs": [],
        "all_logs": list(p1.logs or ()),
        "all_delivered": list(p1.delivered_logs or ()),
        "delivered_ms_all": dict(p1.delivered_ms_by_log_id or {}),
        "persisted_all": set(p1.persisted_during_run or ()),
        "committed_before_all": set(p1.committed_before_finish or ()),
        "observed_commit_ms_all": dict(p1.observed_commit_ms or {}),
        "late_steps_all": set(p1.late_retry_stale_steps or ()),
        "peak_payloads": p1.peak_payloads,
        "peak_workers": p1.peak_workers,
        "max_leaked": p1.leaked_slots,
        "tampered": p1.tampered,
        "impl_name": p1.implementation,
    }
    corrupted, lost_transitions = 0, 0
    p1_surviving: dict[tuple[str, str], str] = {}
    crash_log_ids: set[int] = set()
    containers: tuple[str, ...] = (p1.container_name,)
    stderr_tail, stderr_truncated, cleanup_failed = p1.stderr_tail, p1.stderr_truncated, p1.cleanup_failed

    if schedule.is_crash_restart and not p1.crashed:
        lost_transitions += max(1, schedule.crash_after_phase1_completed_steps - len(p1.done_steps or ()))
    elif schedule.is_crash_restart and not state["tampered"]:
        b_snap = audit_pr08_sqlite_db(data_dir, require_audit_schema=True)
        if b_snap is None:
            return _Pr08ScheduleOutcome(
                schedule_name=schedule.name,
                implementation=state["impl_name"],
                telemetry=None,
                invariants=None,
                passed=False,
                protocol_error=True,
                error="PR-08 SQLite audit failed (unsafe file, schema violation, or corrupt database).",
                stderr_tail=stderr_tail,
                stderr_truncated=stderr_truncated,
                cleanup_failed=cleanup_failed,
                exit_code=0,
                containers=containers,
            )
        corrupted = max(corrupted, b_snap.corrupted_rows)
        b_lost, p1_surviving, p1_running = _audit_crash_boundary_snapshot(b_snap, p1, expected_defs)
        lost_transitions += b_lost
        crash_log_ids = pr08_workload._crash_running_log_ids(_make_p1_crash_shim(p1), p1_running)
        resume_ms = p1.end_ms + schedule.crash_resume_gap_ms
        p2 = _run_pr08_phase_container(
            schedule=schedule,
            phase_tag=f"{phase_tag}b",
            is_phase2=True,
            start_ms=resume_ms,
            cancels=pr08_workload._phase2_cancels(schedule, resume_ms),
            cancel_times=cancel_times,
            prior_keys=p1.accepted_keys,
            prior_steps=p1.accepted_steps,
            prior_owners=p1.key_owners,
            prior_delivered_succeeded=frozenset(p1_surviving),
            prior_known_outputs=p1.known_outputs,
            prior_payload_markers=payload_markers,
            initial_boundary_snap=b_snap,
            work_dir=work_dir,
            data_dir=data_dir,
            phase_root=phase_root,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
        )
        containers = (p1.container_name, p2.container_name)
        stderr_tail, stderr_truncated = _merge_named_stderr_tails(
            [(p1.stderr_tail, p1.stderr_truncated), (p2.stderr_tail, p2.stderr_truncated)]
        )
        cleanup_failed = p1.cleanup_failed or p2.cleanup_failed
        if not p2.ok:
            return _schedule_failure(
                schedule.name,
                p2,
                containers,
                stderr_tail=stderr_tail,
                stderr_truncated=stderr_truncated,
                cleanup_failed=cleanup_failed,
            )
        _merge_phase2_into_state(state, p2)

    final_snap = audit_pr08_sqlite_db(data_dir, require_audit_schema=True)
    if final_snap is None or state["tampered"]:
        return _Pr08ScheduleOutcome(
            schedule_name=schedule.name,
            implementation=state["impl_name"],
            telemetry=None,
            invariants=None,
            passed=False,
            protocol_error=True,
            error="PR-08 SQLite audit failed (unsafe file, schema violation, or corrupt database).",
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            exit_code=0,
            containers=containers,
        )
    return _score_final_schedule_snapshot(
        schedule=schedule,
        final_snap=final_snap,
        p1=p1,
        phases=state["phases"],
        p2_logs=state["p2_logs"],
        p1_surviving=p1_surviving,
        all_logs=state["all_logs"],
        all_delivered=state["all_delivered"],
        delivered_ms_all=state["delivered_ms_all"],
        persisted_all=state["persisted_all"],
        committed_before_all=state["committed_before_all"],
        observed_commit_ms_all=state["observed_commit_ms_all"],
        late_steps_all=state["late_steps_all"],
        crash_log_ids=crash_log_ids,
        cancel_times=cancel_times,
        corrupted=corrupted,
        lost_transitions=lost_transitions,
        peak_payloads=state["peak_payloads"],
        peak_workers=state["peak_workers"],
        max_leaked=state["max_leaked"],
        impl_name=state["impl_name"],
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        containers=containers,
    )


def _finalize_pr08_fix_result(
    *,
    outcomes: Sequence[_Pr08ScheduleOutcome],
    runtime_name: str,
    image: str,
    image_digest: str | None,
    submission_sha256: str,
    group_name: str,
    submission_id: str,
    wall_ms: float,
    timeout_sec: float,
) -> SandboxGradeResult:
    stderr_tail, stderr_truncated = _merge_named_stderr_tails([(o.stderr_tail, o.stderr_truncated) for o in outcomes])
    cleanup_failed = any(o.cleanup_failed for o in outcomes)
    failed_containers = [
        o.failed_container_name or o.containers[-1]
        for o in outcomes
        if o.cleanup_failed and (o.failed_container_name or o.containers)
    ]
    cleanup_target = ", ".join(failed_containers) if failed_containers else group_name
    last = outcomes[-1]

    if last.cancelled or last.timed_out or last.error is not None or last.image_missing or last.telemetry is None:
        if last.cancelled:
            msg = "Sandbox execution cancelled due to server shutdown."
        elif last.timed_out:
            msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        else:
            msg = last.error or f"PR-08 guest failed on image {image}."
        if cleanup_failed and cleanup_target not in msg:
            msg += f" Failed to confirm removal of container {cleanup_target}."
        return SandboxGradeResult(
            scenario="pr08",
            submission_kind="fix",
            runtime=runtime_name,
            image=image,
            container_name=cleanup_target if cleanup_failed else group_name,
            ok=False,
            passed=False,
            timed_out=last.timed_out,
            exit_code=last.exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            image_missing=last.image_missing,
            protocol_error=last.protocol_error,
            submission_id=submission_id,
        )

    schedule_reports: list[dict[str, Any]] = []
    all_passed = True
    containers: list[str] = []
    impl_name = "DagOrchestrator"
    for item in outcomes:
        assert item.telemetry is not None
        impl_name = item.implementation
        all_passed = all_passed and item.passed
        containers.extend(item.containers)
        checks = dict(item.invariants) if item.invariants is not None else pr08_grader.invariants(item.telemetry)
        if not item.passed and all(checks.values()):
            checks["ExecutionIntegrity"] = False
        schedule_reports.append(
            {
                "schedule": item.telemetry.schedule_name,
                "passed": item.passed,
                "invariants": checks,
                "telemetry": asdict(item.telemetry),
            }
        )

    ok = not cleanup_failed
    passed = all_passed and ok
    report: dict[str, Any] = {
        "provenance_version": PROVENANCE_VERSION,
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": "pr08",
        "kind": "fix",
        "implementation": impl_name,
        "schedules": schedule_reports,
        "containers": containers,
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario="pr08",
        submission_kind="fix",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {cleanup_target}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario="pr08",
        submission_kind="fix",
        runtime=runtime_name,
        image=image,
        container_name=cleanup_target if cleanup_failed else group_name,
        ok=ok,
        passed=passed,
        timed_out=False,
        exit_code=0,
        wall_time_ms=wall_ms,
        report=report,
        error=err,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        submission_id=submission_id,
    )


def collect_spec_observations(
    *,
    seed_config: pr08_workload.ScheduleSeedConfig | None = None,
) -> tuple[SpecObservation, ...]:
    """Run all reference and mutant PR-08 implementations on the host and return label-free telemetry."""
    matrix = pr08_grader.run_matrix(seed_config=seed_config) if seed_config is not None else pr08_grader.run_matrix()
    return tuple(
        SpecObservation(
            impl_name=impl_name,
            expected_safe=impl_name in pr08_impl.VALID,
            telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
        )
        for impl_name, runs in matrix.items()
        for run in runs.values()
    )


def _resolve_pr08_seed_config(
    cfg: SandboxConfig,
    seed_config: pr08_workload.ScheduleSeedConfig | None,
) -> pr08_workload.ScheduleSeedConfig:
    validated_salt = validate_seed_salt(cfg.seed_salt)
    if seed_config is not None:
        return seed_config
    if validated_salt is not None:
        return pr08_workload.derive_seed_config(validated_salt)
    return pr08_workload.DEFAULT_SEED_CONFIG


def grade_pr08_fix_isolated(
    submission_source: str,
    *,
    config: SandboxConfig | None = None,
    seed_config: pr08_workload.ScheduleSeedConfig | None = None,
) -> SandboxGradeResult:
    """Grade PR-08 Track A (`orchestrator.py`) strictly out-of-container across all 3 schedules."""
    cfg = config or SandboxConfig()
    _validate_sandbox_config(cfg, allow_seed_salt=True)
    seed = _resolve_pr08_seed_config(cfg, seed_config)
    validated_source = _validate_submission_source(submission_source)
    image = resolve_effective_image(cfg)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")

    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")
    selinux = is_selinux_enforcing()
    submission_id = new_submission_id()
    group_name = f"proofrig-iso-pr08-{secrets.token_hex(6)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario="pr08",
        submission_kind="fix",
        runtime_name=runtime_name,
        image=image,
        container_name=group_name,
        submission_id=submission_id,
    )
    if early_err is not None:
        return early_err

    t0 = time.perf_counter()
    deadline = time.monotonic() + cfg.timeout_sec
    submission_sha256 = hashlib.sha256(validated_source.encode("utf-8")).hexdigest()

    with oci_mount_tempdir(prefix="pr8-iso-", manage_cleanup=False) as tmp_root:
        tmp_root.chmod(0o755)
        try:
            work_dir = tmp_root / "w"
            stage_isolated_pr08_fix_bundle(work_dir, submission_source=validated_source)
            outcomes: list[_Pr08ScheduleOutcome] = []
            for idx, sched in enumerate(pr08_workload.schedules(seed_config=seed)):
                outcome = _run_pr08_schedule_isolated(
                    schedule=sched,
                    work_dir=work_dir,
                    tmp_root=tmp_root,
                    phase_tag=f"p{idx}",
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    image=image,
                    cfg=cfg,
                    selinux_enforcing=selinux,
                    run_id=run_id,
                    deadline=deadline,
                    cancel_event=cancel_event,
                )
                outcomes.append(outcome)
                if (
                    outcome.timed_out
                    or outcome.cancelled
                    or outcome.error is not None
                    or outcome.image_missing
                    or outcome.telemetry is None
                ):
                    break
        finally:
            _safe_rmtree(tmp_root, runtime_name=runtime_name, runtime_bin=runtime_bin)

    return _finalize_pr08_fix_result(
        outcomes=outcomes,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        group_name=group_name,
        submission_id=submission_id,
        wall_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        timeout_sec=cfg.timeout_sec,
    )


def _grade_pr08_provider_fix(
    submission_source: str,
    config: SandboxConfig | None,
    *,
    seed_config: pr08_workload.ScheduleSeedConfig | None = None,
) -> SandboxGradeResult:
    return grade_pr08_fix_isolated(submission_source=submission_source, config=config, seed_config=seed_config)


PRIVATE_ISOLATED_SCENARIO = PrivateIsolatedScenarioProvider(
    scenario="pr08",
    protocol_spec=PR08_PROTOCOL_SPEC,
    collect_spec_observations=collect_spec_observations,
    grade_fix=_grade_pr08_provider_fix,
)
