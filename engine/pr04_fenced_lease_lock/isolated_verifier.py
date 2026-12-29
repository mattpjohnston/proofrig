"""Trusted out-of-container Track A and Track B verifier for PR-04 fenced lease lock."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import secrets
import shutil
import socket
import subprocess
import threading
import time
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, TypeGuard

from engine.pr04_fenced_lease_lock import grader as pr04_grader
from engine.pr04_fenced_lease_lock import implementations as pr04_impl
from engine.pr04_fenced_lease_lock import lease_manager as pr04_lease
from engine.pr04_fenced_lease_lock import starter as pr04_starter
from engine.pr04_fenced_lease_lock import store_client as pr04_store
from engine.pr04_fenced_lease_lock import transport as pr04_transport
from engine.pr04_fenced_lease_lock import workload as pr04_workload
from engine.sandbox.isolated_verifier import (
    _CONTAINER_UDS_DIR,
    ISOLATION_MODE_OUT_OF_CONTAINER,
    FixProtocolSpec,
    PrivateIsolatedScenarioProvider,
    SpecObservation,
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
    _read_bounded_line,
    _resolve_pinned_image_or_error,
    _safe_rmtree,
    _validate_sandbox_config,
    accept_single_uds_client,
    close_single_uds_server,
    close_uds_endpoints,
    compute_verdict_sha256,
    sanitize_telemetry_dict,
)
from engine.sandbox.runtime import (
    SANDBOX_RUN_LABEL_KEY,
    PrivateScenarioId,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    _active_cancel_event,
    _is_missing_local_image_error,
    _missing_image_message,
    _validate_run_id,
    _validate_submission_source,
    detect_runtime,
    is_selinux_enforcing,
    new_submission_id,
    oci_mount_tempdir,
    resolve_effective_image,
    validate_seed_salt,
)

PR04_GUEST_PROTOCOL = "proofrig-isolated-fix-pr04/v1"
PR04_ERROR_PREFIX = "PR04_GUEST_ERROR:"

_FABRIC_SOCK_NAME = "fabric.sock"
_STORE_SOCK_NAME = "store.sock"
_PR04_STARTER_PRUNE_FILES: tuple[str, ...] = ("run_bench.py", "spec.py")
_PR04_STARTER_PRUNE_DIRS: tuple[str, ...] = ("tests",)
_MAX_PR04_RPC_LINE_BYTES = 64 * 1024
_MAX_PR04_RPC_CALLS = 100_000
_MAX_PR04_PAYLOAD_BYTES = 16 * 1024
_MAX_PR04_STRING_LEN = 256
_MAX_PR04_DETAIL_LEN = 512
_MAX_PR04_MEMORY_ALLOC_BYTES = 100_000_000
_MAX_PR04_CLOCK_DELTA_MS = 1_000_000.0
_MAX_PR04_RPC_COUNT = 16
_SQLITE_INT64_MIN = -(2**63)
_SQLITE_INT64_MAX = 2**63 - 1
_ALLOWED_STORE_WRITE_METHODS: frozenset[str] = frozenset({"compare_and_write", "write_unfenced"})
_ALLOWED_COMPARE_KWARGS: frozenset[str] = frozenset(
    {"worker_id", "job_id", "delta_cents", "absolute_balance_cents", "true_epoch", "write_start_ms", "write_end_ms"}
)
_ALLOWED_UNFENCED_KWARGS: frozenset[str] = frozenset(
    {
        "worker_id",
        "job_id",
        "delta_cents",
        "base_balance_cents",
        "claimed_fence",
        "true_epoch",
        "write_start_ms",
        "write_end_ms",
    }
)
_MAX_LEASE_GRANT_KEYS: frozenset[str] = frozenset(
    {"resource_id", "holder_id", "fence_token", "acquired_at_ms", "expires_at_ms", "lease_ttl_ms"}
)
_MAX_WRITE_RESULT_KEYS: frozenset[str] = frozenset(
    {"resource_id", "fence_token", "version", "balance_cents", "payload", "durable"}
)


class _Pr04ProtocolError(ValueError):
    """Raised when an untrusted PR-04 guest violates the fabric or store wire protocol."""


def _sandbox_dir() -> Path:
    return Path(__file__).resolve().parent.parent / "sandbox"


def _is_valid_str(value: Any, *, max_len: int = _MAX_PR04_STRING_LEN) -> bool:
    return isinstance(value, str) and len(value) <= max_len


def _is_int64(value: Any) -> TypeGuard[int]:
    return _is_strict_int(value) and _SQLITE_INT64_MIN <= int(value) <= _SQLITE_INT64_MAX


def _parse_lease_grant(raw: Any) -> pr04_transport.LeaseGrant | None:
    if not isinstance(raw, dict) or raw.keys() != _MAX_LEASE_GRANT_KEYS:
        return None
    resource_id = raw["resource_id"]
    holder_id = raw["holder_id"]
    fence_token = raw["fence_token"]
    acquired_at_ms = raw["acquired_at_ms"]
    expires_at_ms = raw["expires_at_ms"]
    lease_ttl_ms = raw["lease_ttl_ms"]
    if (
        not _is_valid_str(resource_id)
        or not _is_valid_str(holder_id)
        or not _is_int64(fence_token)
        or not _is_finite_number(acquired_at_ms)
        or not _is_finite_number(expires_at_ms)
        or not _is_finite_number(lease_ttl_ms)
    ):
        return None
    return pr04_transport.LeaseGrant(
        resource_id=resource_id,
        holder_id=holder_id,
        fence_token=int(fence_token),
        acquired_at_ms=float(acquired_at_ms),
        expires_at_ms=float(expires_at_ms),
        lease_ttl_ms=float(lease_ttl_ms),
    )


def _serialize_lease_grant(grant: pr04_transport.LeaseGrant | None) -> dict[str, Any] | None:
    if grant is None:
        return None
    return {
        "resource_id": grant.resource_id,
        "holder_id": grant.holder_id,
        "fence_token": grant.fence_token,
        "acquired_at_ms": grant.acquired_at_ms,
        "expires_at_ms": grant.expires_at_ms,
        "lease_ttl_ms": grant.lease_ttl_ms,
    }


def _serialize_job(job: pr04_lease.LedgerJob) -> dict[str, Any]:
    return {
        "job_id": job.job_id,
        "resource_id": job.resource_id,
        "delta_cents": job.delta_cents,
        "payload": job.payload,
        "payload_bytes": job.payload_bytes,
    }


def _parse_compare_and_write_kwargs(
    args: list[Any],
    kwargs: dict[str, Any],
    *,
    expected_resource_id: str,
) -> dict[str, object]:
    if len(args) != 4:
        raise _Pr04ProtocolError("compare_and_write expects 4 positional args.")
    res_id, fence_token, expected_ver, payload = args
    if (
        res_id != expected_resource_id
        or not _is_int64(fence_token)
        or (expected_ver is not None and not _is_int64(expected_ver))
        or not _is_valid_str(payload, max_len=_MAX_PR04_PAYLOAD_BYTES)
    ):
        raise _Pr04ProtocolError("Invalid compare_and_write positional arguments.")
    abs_bal = kwargs.get("absolute_balance_cents")
    if abs_bal is not None and not _is_int64(abs_bal):
        raise _Pr04ProtocolError("Invalid absolute_balance_cents.")
    return {"absolute_balance_cents": int(abs_bal)} if abs_bal is not None else {}


def _parse_write_unfenced_kwargs(
    args: list[Any],
    kwargs: dict[str, Any],
    *,
    expected_resource_id: str,
) -> dict[str, object]:
    if len(args) != 3:
        raise _Pr04ProtocolError("write_unfenced expects 3 positional args.")
    res_id, expected_ver, payload = args
    if (
        res_id != expected_resource_id
        or not _is_int64(expected_ver)
        or not _is_valid_str(payload, max_len=_MAX_PR04_PAYLOAD_BYTES)
    ):
        raise _Pr04ProtocolError("Invalid write_unfenced positional arguments.")
    base_bal = kwargs.get("base_balance_cents")
    claimed_fence = kwargs.get("claimed_fence", 0)
    if (base_bal is not None and not _is_int64(base_bal)) or not _is_int64(claimed_fence):
        raise _Pr04ProtocolError("Invalid write_unfenced kwargs.")
    parsed: dict[str, object] = {"claimed_fence": int(claimed_fence)}
    if base_bal is not None:
        parsed["base_balance_cents"] = int(base_bal)
    return parsed


def _parse_store_rpc(
    raw: Any,
    *,
    expected_resource_id: str,
    worker_ids: frozenset[str],
    host_true_epoch: int,
    host_started_at_ms: float,
) -> pr04_lease.StoreWriteRpc | None:
    """Validate a serialized `StoreWriteRpc` from `prepare_write`, stamping host epoch and start time."""
    if raw is None:
        return None
    if not isinstance(raw, dict) or raw.keys() != {"method", "args", "kwargs"}:
        raise _Pr04ProtocolError("Malformed StoreWriteRpc envelope.")
    method, args, kwargs = raw["method"], raw["args"], raw["kwargs"]
    if not isinstance(method, str) or method not in _ALLOWED_STORE_WRITE_METHODS:
        raise _Pr04ProtocolError(f"Forbidden StoreWriteRpc method: {method!r}")
    if not isinstance(args, list) or not isinstance(kwargs, dict):
        raise _Pr04ProtocolError("StoreWriteRpc args must be list and kwargs must be dict.")

    allowed_kwargs = _ALLOWED_COMPARE_KWARGS if method == "compare_and_write" else _ALLOWED_UNFENCED_KWARGS
    if not kwargs.keys() <= allowed_kwargs:
        raise _Pr04ProtocolError(
            f"Forbidden StoreWriteRpc kwargs for {method}: {sorted(kwargs.keys() - allowed_kwargs)}"
        )

    parsed_kwargs = (
        _parse_compare_and_write_kwargs(args, kwargs, expected_resource_id=expected_resource_id)
        if method == "compare_and_write"
        else _parse_write_unfenced_kwargs(args, kwargs, expected_resource_id=expected_resource_id)
    )
    worker_id = kwargs.get("worker_id", "worker-0")
    job_id = kwargs.get("job_id", "")
    delta_cents = kwargs.get("delta_cents", 0)
    if (
        not isinstance(worker_id, str)
        or worker_id not in worker_ids
        or not _is_valid_str(job_id)
        or not _is_int64(delta_cents)
    ):
        raise _Pr04ProtocolError("Invalid StoreWriteRpc metadata kwargs.")
    parsed_kwargs.update(
        {
            "worker_id": worker_id,
            "job_id": job_id,
            "delta_cents": int(delta_cents),
            "true_epoch": host_true_epoch,
            "write_start_ms": host_started_at_ms,
        }
    )
    return pr04_lease.StoreWriteRpc(method=method, args=tuple(args), kwargs=parsed_kwargs)


def _validate_write_result_dict(raw: Any) -> bool:
    if not isinstance(raw, dict) or raw.keys() != _MAX_WRITE_RESULT_KEYS:
        return False
    return (
        _is_valid_str(raw["resource_id"])
        and _is_int64(raw["fence_token"])
        and _is_int64(raw["version"])
        and _is_int64(raw["balance_cents"])
        and _is_valid_str(raw["payload"], max_len=_MAX_PR04_PAYLOAD_BYTES)
        and isinstance(raw["durable"], bool)
    )


@dataclass(slots=True)
class _WriteGate:
    write_end_ms: float
    worker_id: str | None = None
    job_id: str | None = None
    true_epoch: int | None = None
    write_start_ms: float | None = None
    allow_any_buffered: bool = False
    expected_rpc: pr04_lease.StoreWriteRpc | None = None


def _matches_expected_rpc(
    expected_rpc: pr04_lease.StoreWriteRpc | None,
    method: str,
    req: dict[str, Any],
) -> bool:
    if expected_rpc is None or expected_rpc.method != method:
        return False
    expected_delta = expected_rpc.kwargs.get("delta_cents", 0)
    if not isinstance(expected_delta, int) or int(req.get("delta_cents", 0)) != expected_delta:
        return False
    if method == "compare_and_write":
        exp_ver = req.get("expected_version")
        abs_bal = req.get("absolute_balance_cents")
        args = (
            req["resource_id"],
            int(req["fence_token"]),
            None if exp_ver is None else int(exp_ver),
            str(req["payload"]),
        )
        return args == expected_rpc.args and (
            (None if abs_bal is None else int(abs_bal)) == expected_rpc.kwargs.get("absolute_balance_cents")
        )
    if method == "write_unfenced":
        base_bal = req.get("base_balance_cents")
        claimed_fence = int(req.get("claimed_fence", 0))
        expected_claimed = expected_rpc.kwargs.get("claimed_fence", 0)
        args = (req["resource_id"], int(req["expected_version"]), str(req["payload"]))
        return (
            args == expected_rpc.args
            and (None if base_bal is None else int(base_bal)) == expected_rpc.kwargs.get("base_balance_cents")
            and isinstance(expected_claimed, int)
            and claimed_fence == expected_claimed
        )
    return False


@dataclass(slots=True)
class _PreparedPacket:
    deliver_at_ms: float
    prepared_id: int
    worker_id: str
    job_id: str
    fence_token: int
    true_epoch: int
    started_at_ms: float
    rpc: pr04_lease.StoreWriteRpc | None
    from_prior_phase: bool = False


class _HostPr04State:
    """Thread-safe host-owned clock, session monitor, transport, FencedStore, and write gate."""

    def __init__(self, schedule: pr04_workload.FaultSchedule, store_dir: Path) -> None:
        self.schedule = schedule
        self.worker_ids = frozenset(schedule.worker_ids)
        self.store_dir = _mkdir_chmod(store_dir, 0o700)
        self.lock = threading.Lock()
        self.clock = pr04_transport.VirtualClock(worker_skew_ms=dict(schedule.worker_clock_skew_ms))
        self.sessions = pr04_transport.SessionMonitor()
        self.transport = pr04_transport.LockTransport(
            self.clock,
            base_rtt_ms=schedule.base_rtt_ms,
            sessions=self.sessions,
        )
        self.store = pr04_store.FencedStore(self.store_dir / "fenced_store.db")
        self.active_write_gate: _WriteGate | None = None
        self.host_true_epochs: dict[tuple[str, str], int] = {}
        self.highest_granted_epoch: dict[str, int] = {}
        self.epoch_regression_detected = False
        self.fault_injection_bypassed = False
        self.protocol_error = False
        self.rpc_calls = 0

    def close_store(self) -> None:
        with self.lock:
            self.store.close()

    def reopen_store_after_crash(self) -> None:
        with self.lock:
            self.store.close()
            self.sessions.reset_process_state()
            self.host_true_epochs.clear()
            for wid in self.schedule.worker_ids:
                self.transport.heal_worker(wid)
            self.active_write_gate = None
            self.store = pr04_store.FencedStore(self.store_dir / "fenced_store.db")

    def mark_protocol_error(self) -> None:
        with self.lock:
            self.protocol_error = True


class _HostPr04StoreServer:
    """Single-connection host RPC server gating access to host-only SQLite `FencedStore`."""

    def __init__(self, state: _HostPr04State) -> None:
        self._state = state
        self._stop_event = threading.Event()
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(4)
        self._srv.settimeout(0.1)
        self.port = int(self._srv.getsockname()[1])
        self._client: socket.socket | None = None
        self._thread = threading.Thread(target=self._serve_single_client, daemon=True)
        self._thread.start()

    def _validate_write_common(
        self,
        req: dict[str, Any],
        *,
        gate: _WriteGate | None,
    ) -> tuple[str, str, str, int, int, float, float] | dict[str, Any]:
        if gate is None:
            self._state.protocol_error = True
            return {"ok": False, "error_type": "PermissionError", "message": "Store write outside delivery window."}

        resource_id = req.get("resource_id")
        worker_id = req.get("worker_id", "worker-0")
        job_id = req.get("job_id", "")
        delta_cents = req.get("delta_cents", 0)
        payload = req.get("payload")
        if (
            resource_id != self._state.schedule.resource_id
            or not isinstance(worker_id, str)
            or worker_id not in self._state.worker_ids
            or not _is_valid_str(job_id)
            or not _is_int64(delta_cents)
            or not _is_valid_str(payload, max_len=_MAX_PR04_PAYLOAD_BYTES)
        ):
            self._state.protocol_error = True
            return {"ok": False, "error_type": "ValueError", "message": "Invalid store write arguments."}

        if not gate.allow_any_buffered and (worker_id != gate.worker_id or job_id != gate.job_id):
            self._state.protocol_error = True
            return {
                "ok": False,
                "error_type": "PermissionError",
                "message": "Store write does not match active delivery packet.",
            }

        assert isinstance(resource_id, str)
        assert isinstance(payload, str)
        true_epoch = (
            gate.true_epoch
            if (not gate.allow_any_buffered and gate.true_epoch is not None)
            else self._state.host_true_epochs.get((worker_id, resource_id), 0)
        )
        write_start_ms = (
            gate.write_start_ms
            if (not gate.allow_any_buffered and gate.write_start_ms is not None)
            else self._state.clock.now_ms()
        )
        write_end_ms = gate.write_end_ms
        return resource_id, worker_id, job_id, int(delta_cents), true_epoch, write_start_ms, write_end_ms

    def _handle_read_state_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        resource_id = req.get("resource_id")
        if resource_id != self._state.schedule.resource_id:
            self._state.protocol_error = True
            return {"ok": False, "error_type": "ValueError", "message": f"Invalid resource_id: {resource_id!r}"}
        return {"ok": True, "record": asdict(self._state.store.read_state(str(resource_id)))}

    def _handle_observe_epoch_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        # Host records granted epochs directly when acquire_lease/renew_lease return.
        if (
            not _is_valid_str(req.get("resource_id"))
            or not _is_int64(req.get("true_epoch"))
            or not _is_valid_str(req.get("holder_id"))
            or not _is_finite_number(req.get("expires_at_ms"))
        ):
            self._state.protocol_error = True
            return {"ok": False, "error_type": "ValueError", "message": "Invalid observe_granted_epoch args."}
        return {"ok": True}

    def _dispatch_store_op(self, req: Any) -> dict[str, Any]:
        if not isinstance(req, dict) or not isinstance(req.get("op"), str):
            self._state.mark_protocol_error()
            return {"ok": False, "error_type": "ValueError", "message": "Invalid store RPC frame."}
        op = str(req["op"])
        handlers = {
            "read_state": self._handle_read_state_locked,
            "observe_granted_epoch": self._handle_observe_epoch_locked,
            "compare_and_write": self._handle_compare_and_write_locked,
            "write_unfenced": self._handle_write_unfenced_locked,
        }
        with self._state.lock:
            self._state.rpc_calls += 1
            if self._state.rpc_calls > _MAX_PR04_RPC_CALLS:
                self._state.protocol_error = True
                return {"ok": False, "error_type": "ValueError", "message": "RPC call limit exceeded."}
            handler = handlers.get(op)
            if handler is None:
                self._state.protocol_error = True
                return {"ok": False, "error_type": "PermissionError", "message": f"Unsupported store op: {op!r}"}
            return handler(req)

    def _handle_compare_and_write_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        common = self._validate_write_common(req, gate=self._state.active_write_gate)
        if isinstance(common, dict):
            return common
        resource_id, worker_id, job_id, delta_cents, true_epoch, write_start_ms, write_end_ms = common
        fence_token = req.get("fence_token")
        expected_version = req.get("expected_version")
        abs_bal = req.get("absolute_balance_cents")
        gate = self._state.active_write_gate
        arg_ok = (
            _is_int64(fence_token)
            and (expected_version is None or _is_int64(expected_version))
            and (abs_bal is None or _is_int64(abs_bal))
        )
        rpc_mismatch = (
            arg_ok
            and gate is not None
            and not gate.allow_any_buffered
            and not _matches_expected_rpc(gate.expected_rpc, "compare_and_write", req)
        )
        if not arg_ok or rpc_mismatch:
            self._state.protocol_error = True
            return {
                "ok": False,
                "error_type": "PermissionError" if rpc_mismatch else "ValueError",
                "message": (
                    "Store write does not match declared prepare_write RPC."
                    if rpc_mismatch
                    else "Invalid compare_and_write args."
                ),
            }
        cur = self._state.store.read_state(resource_id)
        if not _is_int64(cur.version + 1) or (abs_bal is None and not _is_int64(cur.balance_cents + delta_cents)):
            self._state.protocol_error = True
            return {
                "ok": False,
                "error_type": "ValueError",
                "message": "Invalid compare_and_write args.",
            }
        try:
            res = self._state.store.compare_and_write(
                resource_id,
                int(fence_token),
                None if expected_version is None else int(expected_version),
                str(req["payload"]),
                worker_id=worker_id,
                job_id=job_id,
                delta_cents=delta_cents,
                absolute_balance_cents=None if abs_bal is None else int(abs_bal),
                true_epoch=true_epoch,
                write_start_ms=write_start_ms,
                write_end_ms=write_end_ms,
            )
            return {"ok": True, "result": asdict(res)}
        except pr04_store.StoreError as exc:
            err: dict[str, Any] = {"ok": False, "error_type": type(exc).__name__, "message": str(exc)}
            if isinstance(exc, pr04_store.StaleFenceError):
                err["submitted_fence"] = exc.submitted_fence
                err["current_fence"] = exc.current_fence
            elif isinstance(exc, pr04_store.VersionConflictError):
                err["expected_version"] = exc.expected_version
                err["current_version"] = exc.current_version
            return err

    def _handle_write_unfenced_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        common = self._validate_write_common(req, gate=self._state.active_write_gate)
        if isinstance(common, dict):
            return common
        resource_id, worker_id, job_id, delta_cents, true_epoch, write_start_ms, write_end_ms = common
        expected_version = req.get("expected_version")
        base_bal = req.get("base_balance_cents")
        claimed_fence = req.get("claimed_fence", 0)
        gate = self._state.active_write_gate
        arg_ok = _is_int64(expected_version) and (base_bal is None or _is_int64(base_bal)) and _is_int64(claimed_fence)
        rpc_mismatch = (
            arg_ok
            and gate is not None
            and not gate.allow_any_buffered
            and not _matches_expected_rpc(gate.expected_rpc, "write_unfenced", req)
        )
        if not arg_ok or rpc_mismatch:
            self._state.protocol_error = True
            return {
                "ok": False,
                "error_type": "PermissionError" if rpc_mismatch else "ValueError",
                "message": (
                    "Store write does not match declared prepare_write RPC."
                    if rpc_mismatch
                    else "Invalid write_unfenced args."
                ),
            }
        expected_ver = int(expected_version)
        cur = self._state.store.read_state(resource_id)
        starting_balance = cur.balance_cents if base_bal is None else int(base_bal)
        if (
            not _is_int64(expected_ver + 1)
            or not _is_int64(max(0, cur.version - expected_ver))
            or not _is_int64(starting_balance + delta_cents)
        ):
            self._state.protocol_error = True
            return {
                "ok": False,
                "error_type": "ValueError",
                "message": "Invalid write_unfenced args.",
            }
        try:
            res = self._state.store.write_unfenced(
                resource_id,
                int(expected_version),
                str(req["payload"]),
                worker_id=worker_id,
                job_id=job_id,
                delta_cents=delta_cents,
                base_balance_cents=None if base_bal is None else int(base_bal),
                claimed_fence=int(claimed_fence),
                true_epoch=true_epoch,
                write_start_ms=write_start_ms,
                write_end_ms=write_end_ms,
            )
            return {"ok": True, "result": asdict(res)}
        except pr04_store.StoreError as exc:
            return {"ok": False, "error_type": "StoreError", "message": str(exc)}

    def _accept_single_client(self) -> socket.socket | None:
        return accept_single_uds_client(self._srv, self._stop_event)

    def _serve_single_client(self) -> None:
        client = self._accept_single_client()
        if client is None:
            return
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._client = client
        with contextlib.suppress(OSError):
            self._srv.close()
        buf = bytearray()
        try:
            while not self._stop_event.is_set():
                try:
                    raw_line = _read_bounded_line(
                        client,
                        max_bytes=_MAX_PR04_RPC_LINE_BYTES,
                        timeout=0.2,
                        buf=buf,
                    )
                except TimeoutError:
                    continue
                if raw_line is None:
                    break
                stripped = raw_line.strip()
                if not stripped:
                    continue
                reply = self._dispatch_store_op(json.loads(stripped.decode("utf-8")))
                client.sendall((json.dumps(reply, separators=(",", ":")) + "\n").encode("utf-8"))
                if self._state.protocol_error:
                    break
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self._state.mark_protocol_error()
        except OSError:
            pass
        finally:
            with contextlib.suppress(OSError):
                client.close()

    def close(self) -> None:
        close_single_uds_server(
            stop_event=self._stop_event,
            srv=self._srv,
            client=self._client,
            thread=self._thread,
        )


class _HostPr04FabricServer:
    """Single-connection host RPC server owning clock/transport/sessions and driving guest commands."""

    def __init__(self, state: _HostPr04State, *, offline_replicas: tuple[str, ...] = ()) -> None:
        self._state = state
        self._offline_replicas = offline_replicas
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(4)
        self._srv.settimeout(0.1)
        self.port = int(self._srv.getsockname()[1])
        self._client: socket.socket | None = None
        self._buf = bytearray()
        self._next_cmd_id = 1
        self.implementation = "LeaseManager"
        self.has_crash_replica = False
        self.run_error: str | None = None

    def _send_json(self, payload: dict[str, Any]) -> None:
        assert self._client is not None
        self._client.sendall((json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8"))

    def _read_next_line(
        self,
        *,
        remaining: float,
        proc: subprocess.Popen[bytes] | None,
    ) -> tuple[bytes | None, bool]:
        assert self._client is not None
        draining = proc is not None and proc.poll() is not None and not self._buf
        try:
            raw = _read_bounded_line(
                self._client,
                max_bytes=_MAX_PR04_RPC_LINE_BYTES,
                timeout=0.05 if draining else min(0.05, remaining),
                buf=self._buf,
            )
            return raw, draining
        except TimeoutError:
            return None, draining
        except OSError:
            return None, True

    def _recv_json(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes] | None,
        cancel_event: threading.Event | None,
    ) -> tuple[dict[str, Any] | None, bool, bool]:
        assert self._client is not None
        while True:
            if cancel_event is not None and cancel_event.is_set():
                return None, False, True
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return None, True, False
            raw, stop_on_none = self._read_next_line(remaining=remaining, proc=proc)
            if raw is None:
                if stop_on_none:
                    return None, False, False
                continue
            stripped = raw.strip()
            if not stripped:
                continue
            parsed = json.loads(stripped.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise _Pr04ProtocolError("Guest sent non-object frame on fabric channel.")
            return parsed, False, False

    def _accept_client(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes] | None,
        cancel_event: threading.Event | None,
    ) -> tuple[socket.socket | None, bool, bool]:
        while True:
            if cancel_event is not None and cancel_event.is_set():
                return None, False, True
            if deadline - time.monotonic() <= 0.0:
                return None, True, False
            if proc is not None and proc.poll() is not None:
                return None, False, False
            try:
                client, _ = self._srv.accept()
                return client, False, False
            except TimeoutError:
                continue
            except OSError:
                return None, False, False

    def _parse_ready_frame(self, msg: dict[str, Any]) -> bool:
        if msg.get("op") == "run_error":
            self.run_error = str(msg.get("error") or "Guest startup failed.")
            return False
        if msg.get("op") != "ready":
            self._state.mark_protocol_error()
            return False
        impl_raw = msg.get("implementation")
        has_crash = msg.get("has_crash_replica", False)
        if not _is_valid_str(impl_raw, max_len=128) or not isinstance(has_crash, bool):
            self._state.mark_protocol_error()
            return False
        self.implementation = str(impl_raw).strip() or "LeaseManager"
        self.has_crash_replica = has_crash
        return True

    def accept_and_handshake(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes] | None,
        cancel_event: threading.Event | None,
    ) -> tuple[bool, bool, bool]:
        client, timed_out, cancelled = self._accept_client(deadline=deadline, proc=proc, cancel_event=cancel_event)
        if client is None:
            return False, timed_out, cancelled

        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._client = client
        with contextlib.suppress(OSError):
            self._srv.close()

        start_frame = {
            "op": "start",
            "protocol": PR04_GUEST_PROTOCOL,
            "base_rtt_ms": self._state.schedule.base_rtt_ms,
            "tight_retry_gap_ms": self._state.transport.tight_retry_gap_ms,
            "tight_retry_burst_threshold": self._state.transport.tight_retry_burst_threshold,
            "offline_replicas": list(self._offline_replicas),
        }
        try:
            self._send_json(start_frame)
            msg, timed_out, cancelled = self._recv_json(deadline=deadline, proc=proc, cancel_event=cancel_event)
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError, _Pr04ProtocolError:
            self._state.mark_protocol_error()
            return False, False, False
        except OSError:
            return False, False, False

        if timed_out or cancelled or msg is None:
            return False, timed_out, cancelled
        return self._parse_ready_frame(msg), False, False

    def _dispatch_callback_rpc(self, req: dict[str, Any]) -> dict[str, Any]:
        target = req.get("target")
        method = req.get("method")
        raw_args = req.get("args", {})
        if not isinstance(target, str) or not isinstance(method, str) or not isinstance(raw_args, dict):
            raise _Pr04ProtocolError("Malformed callback RPC envelope.")
        with self._state.lock:
            self._state.rpc_calls += 1
            if self._state.rpc_calls > _MAX_PR04_RPC_CALLS:
                raise _Pr04ProtocolError("RPC call limit exceeded.")
            if target == "clock":
                return self._dispatch_clock_locked(method, raw_args)
            if target == "sessions":
                return self._dispatch_sessions_locked(method, raw_args)
            if target == "transport":
                return self._dispatch_transport_locked(method, raw_args)
        raise _Pr04ProtocolError(f"Unsupported RPC target: {target!r}")

    def _dispatch_clock_locked(self, method: str, args: dict[str, Any]) -> dict[str, Any]:
        clock = self._state.clock
        if method == "now_ms":
            return {"op": "rpc_reply", "ok": True, "value": clock.now_ms()}
        if method == "advance":
            delta = args.get("delta_ms")
            if not _is_finite_number(delta) or float(delta) < 0.0 or float(delta) > _MAX_PR04_CLOCK_DELTA_MS:
                raise _Pr04ProtocolError(f"Invalid clock.advance delta_ms: {delta!r}")
            return {"op": "rpc_reply", "ok": True, "value": clock.advance(float(delta))}
        if method in {"worker_monotonic_ms", "worker_wall_clock_ms"}:
            wid = args.get("worker_id")
            if not isinstance(wid, str) or wid not in self._state.worker_ids:
                raise _Pr04ProtocolError(f"Invalid worker_id for clock.{method}: {wid!r}")
            val = clock.worker_monotonic_ms(wid) if method == "worker_monotonic_ms" else clock.worker_wall_clock_ms(wid)
            return {"op": "rpc_reply", "ok": True, "value": val}
        raise _Pr04ProtocolError(f"Forbidden clock method: {method!r}")

    def _dispatch_session_mutation_locked(self, method: str, wid: str, args: dict[str, Any]) -> None:
        sessions = self._state.sessions
        if method in {"register_lease", "unregister_lease"}:
            res_id = args.get("resource_id")
            token = args.get("fence_token")
            valid_tok = (
                _is_strict_int(token) if method == "register_lease" else (token is None or _is_strict_int(token))
            )
            if res_id != self._state.schedule.resource_id or not valid_tok:
                raise _Pr04ProtocolError(f"Invalid sessions.{method} args.")
            if method == "register_lease":
                if not _is_strict_int(token):
                    raise _Pr04ProtocolError("Invalid sessions.register_lease args.")
                sessions.register_lease(wid, str(res_id), int(token))
            else:
                sessions.unregister_lease(wid, str(res_id), None if token is None else int(token))
            return
        if method in {"begin_inflight", "end_inflight"}:
            job_id = args.get("job_id")
            if not _is_valid_str(job_id):
                raise _Pr04ProtocolError(f"Invalid job_id for sessions.{method}.")
            (sessions.begin_inflight if method == "begin_inflight" else sessions.end_inflight)(wid, str(job_id))
            return
        if method in {"alloc_memory", "free_memory"}:
            num_bytes = args.get("num_bytes")
            if not _is_strict_int(num_bytes) or int(num_bytes) < 0 or int(num_bytes) > _MAX_PR04_MEMORY_ALLOC_BYTES:
                raise _Pr04ProtocolError(f"Invalid num_bytes for sessions.{method}: {num_bytes!r}")
            (sessions.alloc_memory if method == "alloc_memory" else sessions.free_memory)(wid, int(num_bytes))
            return
        raise _Pr04ProtocolError(f"Forbidden sessions method: {method!r}")

    def _dispatch_sessions_locked(self, method: str, args: dict[str, Any]) -> dict[str, Any]:
        sessions = self._state.sessions
        readers = {
            "zombie_held_leases": lambda: sessions.zombie_held_leases,
            "dangling_inflight_ops": lambda: sessions.dangling_inflight_ops,
            "peak_memory_bytes": lambda: sessions.peak_memory_bytes,
        }
        if method in readers:
            return {"op": "rpc_reply", "ok": True, "value": readers[method]()}
        wid = args.get("worker_id")
        if not isinstance(wid, str) or wid not in self._state.worker_ids:
            raise _Pr04ProtocolError(f"Invalid worker_id for sessions.{method}: {wid!r}")
        self._dispatch_session_mutation_locked(method, wid, args)
        return {"op": "rpc_reply", "ok": True}

    def _dispatch_transport_locked(self, method: str, args: dict[str, Any]) -> dict[str, Any]:
        transport = self._state.transport
        readers = {
            "link_rtt_ms": transport.link_rtt_ms,
            "charge_store_rpc": transport.charge_store_rpc,
            "total_lock_rpcs": lambda: transport.total_lock_rpcs,
            "unbounded_retries": lambda: transport.unbounded_retries,
            "spurious_evictions": lambda: transport.spurious_evictions,
        }
        if method in readers:
            return {"op": "rpc_reply", "ok": True, "value": readers[method]()}
        wid = args.get("worker_id")
        if not isinstance(wid, str) or wid not in self._state.worker_ids:
            raise _Pr04ProtocolError(f"Invalid worker_id for transport.{method}: {wid!r}")
        if method == "is_partitioned":
            return {"op": "rpc_reply", "ok": True, "value": transport.is_partitioned(wid)}
        if method == "charge_lock_rpc":
            return self._handle_charge_lock_rpc_locked(wid, args)
        if method == "record_lock_result":
            return self._handle_record_lock_result_locked(wid, args)
        raise _Pr04ProtocolError(f"Forbidden transport method: {method!r}")

    def _handle_charge_lock_rpc_locked(self, wid: str, args: dict[str, Any]) -> dict[str, Any]:
        op = args.get("op")
        rpc_count = args.get("rpc_count", 1)
        advance_clock = args.get("advance_clock", True)
        if (
            not _is_valid_str(op, max_len=64)
            or not _is_strict_int(rpc_count)
            or int(rpc_count) < 1
            or int(rpc_count) > _MAX_PR04_RPC_COUNT
            or not isinstance(advance_clock, bool)
        ):
            raise _Pr04ProtocolError("Invalid transport.charge_lock_rpc args.")
        try:
            latency = self._state.transport.charge_lock_rpc(
                wid, str(op), rpc_count=int(rpc_count), advance_clock=advance_clock
            )
        except pr04_transport.NetworkPartitionError as exc:
            return {"op": "rpc_reply", "ok": False, "error_type": "NetworkPartitionError", "message": str(exc)}
        return {"op": "rpc_reply", "ok": True, "value": latency}

    def _handle_record_lock_result_locked(self, wid: str, args: dict[str, Any]) -> dict[str, Any]:
        op = args.get("op")
        succeeded = args.get("succeeded")
        latency_ms = args.get("latency_ms")
        detail = args.get("detail", "")
        if (
            not _is_valid_str(op, max_len=64)
            or not isinstance(succeeded, bool)
            or not _is_finite_number(latency_ms)
            or float(latency_ms) < 0.0
            or not _is_valid_str(detail, max_len=_MAX_PR04_DETAIL_LEN)
        ):
            raise _Pr04ProtocolError("Invalid transport.record_lock_result args.")
        self._state.transport.record_lock_result(
            wid, str(op), succeeded=succeeded, latency_ms=float(latency_ms), detail=str(detail)
        )
        return {"op": "rpc_reply", "ok": True}

    def call_cmd(
        self,
        action: str,
        payload: dict[str, Any],
        *,
        deadline: float,
        proc: subprocess.Popen[bytes] | None,
        cancel_event: threading.Event | None,
    ) -> tuple[dict[str, Any] | None, bool, bool]:
        cmd_id = self._next_cmd_id
        self._next_cmd_id += 1
        frame = {"op": "cmd", "id": cmd_id, "action": action, **payload}
        try:
            self._send_json(frame)
            while True:
                msg, timed_out, cancelled = self._recv_json(deadline=deadline, proc=proc, cancel_event=cancel_event)
                if timed_out or cancelled or msg is None:
                    return None, timed_out, cancelled
                op = msg.get("op")
                if op == "rpc":
                    reply = self._dispatch_callback_rpc(msg)
                    self._send_json(reply)
                    continue
                if op == "run_error":
                    self.run_error = str(msg.get("error") or f"Guest failed during {action}.")
                    return None, False, False
                if op == "cmd_reply":
                    if msg.get("id") != cmd_id or not isinstance(msg.get("ok"), bool):
                        raise _Pr04ProtocolError(f"Invalid cmd_reply for action {action!r}.")
                    return msg, False, False
                raise _Pr04ProtocolError(f"Unexpected guest frame op: {op!r}")
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError, _Pr04ProtocolError:
            self._state.mark_protocol_error()
            return None, False, False
        except OSError:
            return None, False, False

    def send_finish(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes] | None,
        cancel_event: threading.Event | None,
    ) -> None:
        with contextlib.suppress(OSError, ValueError):
            self._send_json({"op": "finish"})
            self._recv_json(deadline=min(deadline, time.monotonic() + 2.0), proc=proc, cancel_event=cancel_event)

    def close(self) -> None:
        close_uds_endpoints(self._srv, self._client)


class _GuestHaltedError(RuntimeError):
    """Raised internally when the guest exits, errors, times out, or violates protocol."""

    def __init__(self, *, timed_out: bool = False, cancelled: bool = False, message: str = "") -> None:
        super().__init__(message)
        self.timed_out = timed_out
        self.cancelled = cancelled


class _AlgorithmFailureError(RuntimeError):
    """Raised when a candidate fails to make progress (e.g. exhausted lease retries)."""


class _IsolatedWorkloadDriver:
    """Host-side discrete-event PR-04 workload driver talking to a containerized LeaseManager."""

    def __init__(
        self,
        *,
        state: _HostPr04State,
        schedule: pr04_workload.FaultSchedule,
        deadline: float,
        cancel_event: threading.Event | None,
    ) -> None:
        self.state = state
        self.schedule = schedule
        self.deadline = deadline
        self.cancel_event = cancel_event
        self.fabric: _HostPr04FabricServer | None = None
        self.proc: subprocess.Popen[bytes] | None = None

        self.active_leases: dict[str, pr04_transport.LeaseGrant] = {}
        self.last_renew_ms: dict[str, float] = {}
        self.paused_until_ms: dict[str, float] = {}
        self.canceled_workers: set[str] = set()
        self.delayed_packets: list[_PreparedPacket] = []
        self.completed_jobs: list[str] = []
        self.max_unavailable_ms = 0.0
        self.phase2_replayed_packets = 0
        self.has_crash_replica = False
        self.implementation = "LeaseManager"
        self.algorithm_failure: str | None = None
        self._last_commit_ms = 0.0
        self._leader_id: str | None = None
        self._skew_probe_fired = False
        self._pause_fired = False
        self._partition_fired = False
        self._cancel_fired = False
        self._visible_handoff_done = False

    def attach(self, fabric: _HostPr04FabricServer, proc: subprocess.Popen[bytes]) -> None:
        self.fabric = fabric
        self.proc = proc
        self.has_crash_replica = fabric.has_crash_replica
        self.implementation = fabric.implementation

    def _cmd(self, action: str, payload: dict[str, Any], *, write_gate: _WriteGate | None = None) -> dict[str, Any]:
        assert self.fabric is not None
        if write_gate is not None:
            with self.state.lock:
                self.state.active_write_gate = write_gate
        try:
            reply, timed_out, cancelled = self.fabric.call_cmd(
                action,
                payload,
                deadline=self.deadline,
                proc=self.proc,
                cancel_event=self.cancel_event,
            )
        finally:
            if write_gate is not None:
                with self.state.lock:
                    self.state.active_write_gate = None
        if self.state.protocol_error:
            raise _GuestHaltedError(message="PR-04 guest violated RPC wire protocol.")
        if timed_out or cancelled or reply is None:
            raise _GuestHaltedError(
                timed_out=timed_out,
                cancelled=cancelled,
                message=self.fabric.run_error or f"Guest stopped during {action}.",
            )
        return reply

    def _raise_domain_error(self, reply: dict[str, Any]) -> None:
        err_type = reply.get("error_type")
        msg = str(reply.get("message", "Guest domain error."))
        if err_type == "LeaseDeniedError":
            raise pr04_transport.LeaseDeniedError(msg)
        if err_type == "StaleFenceError":
            submitted = reply.get("submitted_fence", 0)
            current = reply.get("current_fence", 0)
            if not _is_int64(submitted) or not _is_int64(current):
                self.state.mark_protocol_error()
                raise _GuestHaltedError(message="Invalid integer fields in StaleFenceError reply.")
            raise pr04_store.StaleFenceError(
                msg,
                submitted_fence=int(submitted),
                current_fence=int(current),
            )
        if err_type == "VersionConflictError":
            expected = reply.get("expected_version", 0)
            current = reply.get("current_version", 0)
            if not _is_int64(expected) or not _is_int64(current):
                self.state.mark_protocol_error()
                raise _GuestHaltedError(message="Invalid integer fields in VersionConflictError reply.")
            raise pr04_store.VersionConflictError(
                msg,
                expected_version=int(expected),
                current_version=int(current),
            )
        self.state.mark_protocol_error()
        raise _GuestHaltedError(message=f"Unexpected guest error_type: {err_type!r}")

    def _worker_now_ms(self, worker_id: str) -> float:
        reply = self._cmd("worker_now_ms", {"worker_id": worker_id})
        if not reply["ok"]:
            self._raise_domain_error(reply)
        val = reply.get("result")
        if not _is_finite_number(val):
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message="Invalid worker_now_ms reply.")
        return float(val)

    def _retry_backoff_ms(self, attempt: int) -> float:
        reply = self._cmd("retry_backoff_ms", {"attempt": attempt})
        if not reply["ok"]:
            self._raise_domain_error(reply)
        val = reply.get("result")
        if not _is_finite_number(val) or float(val) < 0.0:
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message="Invalid retry_backoff_ms reply.")
        return float(val)

    def _should_renew(self, worker_id: str, lease: pr04_transport.LeaseGrant, last_renewed_ms: float) -> bool:
        reply = self._cmd(
            "should_renew",
            {
                "worker_id": worker_id,
                "lease": _serialize_lease_grant(lease),
                "last_renewed_ms": last_renewed_ms,
            },
        )
        if not reply["ok"]:
            self._raise_domain_error(reply)
        val = reply.get("result")
        if not isinstance(val, bool):
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message="Invalid should_renew reply.")
        return val

    def _has_local_lease(self, worker_id: str, lease: pr04_transport.LeaseGrant) -> bool:
        reply = self._cmd(
            "has_local_lease",
            {"worker_id": worker_id, "lease": _serialize_lease_grant(lease)},
        )
        if not reply["ok"]:
            self._raise_domain_error(reply)
        val = reply.get("result")
        if not isinstance(val, bool):
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message="Invalid has_local_lease reply.")
        return val

    def _record_granted_epoch(self, worker_id: str, grant: pr04_transport.LeaseGrant, *, is_acquire: bool) -> None:
        with self.state.lock:
            prev_max = self.state.highest_granted_epoch.get(grant.resource_id, 0)
            if is_acquire and grant.fence_token <= prev_max:
                self.state.epoch_regression_detected = True
            if grant.fence_token > prev_max:
                self.state.highest_granted_epoch[grant.resource_id] = grant.fence_token
            if is_acquire:
                self.state.host_true_epochs[(worker_id, grant.resource_id)] = grant.fence_token
            self.state.store.observe_granted_epoch(
                grant.resource_id,
                grant.fence_token,
                worker_id,
                grant.expires_at_ms,
            )

    def _acquire_lease(self, worker_id: str, resource_id: str) -> pr04_transport.LeaseGrant | None:
        reply = self._cmd("acquire_lease", {"worker_id": worker_id, "resource_id": resource_id})
        if not reply["ok"]:
            self._raise_domain_error(reply)
        raw = reply.get("result")
        if raw is None:
            return None
        grant = _parse_lease_grant(raw)
        if grant is None or grant.resource_id != resource_id or grant.holder_id != worker_id:
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message="Invalid LeaseGrant returned from acquire_lease.")
        self._record_granted_epoch(worker_id, grant, is_acquire=True)
        return grant

    def _renew_lease(self, worker_id: str, lease: pr04_transport.LeaseGrant) -> pr04_transport.LeaseGrant | None:
        reply = self._cmd(
            "renew_lease",
            {"worker_id": worker_id, "lease": _serialize_lease_grant(lease)},
        )
        if not reply["ok"]:
            self._raise_domain_error(reply)
        raw = reply.get("result")
        if raw is None:
            return None
        renewed = _parse_lease_grant(raw)
        if renewed is None or renewed.resource_id != lease.resource_id or renewed.holder_id != worker_id:
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message="Invalid LeaseGrant returned from renew_lease.")
        self._record_granted_epoch(worker_id, renewed, is_acquire=False)
        return renewed

    def _release_lease(self, worker_id: str, lease: pr04_transport.LeaseGrant) -> None:
        gate = _WriteGate(write_end_ms=self.state.clock.now_ms(), allow_any_buffered=True)
        reply = self._cmd(
            "release_lease",
            {"worker_id": worker_id, "lease": _serialize_lease_grant(lease)},
            write_gate=gate,
        )
        if not reply["ok"]:
            self._raise_domain_error(reply)

    def _step_down_lease(self, worker_id: str, lease: pr04_transport.LeaseGrant) -> None:
        reply = self._cmd(
            "step_down_lease",
            {"worker_id": worker_id, "lease": _serialize_lease_grant(lease)},
        )
        if not reply["ok"]:
            self._raise_domain_error(reply)

    def _prepare_write(
        self,
        worker_id: str,
        lease: pr04_transport.LeaseGrant,
        job: pr04_lease.LedgerJob,
    ) -> _PreparedPacket:
        with self.state.lock:
            host_started_ms = self.state.clock.now_ms()
            host_true_epoch = self.state.host_true_epochs.get((worker_id, job.resource_id), 0)
        reply = self._cmd(
            "prepare_write",
            {
                "worker_id": worker_id,
                "lease": _serialize_lease_grant(lease),
                "job": _serialize_job(job),
            },
        )
        if not reply["ok"]:
            self._raise_domain_error(reply)
        raw = reply.get("result")
        if not isinstance(raw, dict):
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message="Invalid prepare_write reply.")
        prepared_id = raw.get("prepared_id")
        fence_token = raw.get("fence_token")
        if not _is_int64(prepared_id) or not _is_int64(fence_token):
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message="Invalid prepared_id or fence_token in prepare_write reply.")
        try:
            rpc = _parse_store_rpc(
                raw.get("rpc"),
                expected_resource_id=self.schedule.resource_id,
                worker_ids=self.state.worker_ids,
                host_true_epoch=host_true_epoch,
                host_started_at_ms=host_started_ms,
            )
        except _Pr04ProtocolError as exc:
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message=str(exc)) from exc
        return _PreparedPacket(
            deliver_at_ms=0.0,
            prepared_id=int(prepared_id),
            worker_id=worker_id,
            job_id=job.job_id,
            fence_token=int(fence_token),
            true_epoch=host_true_epoch,
            started_at_ms=host_started_ms,
            rpc=rpc,
        )

    def _deliver_packet(self, pkt: _PreparedPacket) -> None:
        if pkt.from_prior_phase:
            self.phase2_replayed_packets += 1
            if pkt.rpc is None:
                with self.state.lock:
                    self.state.fault_injection_bypassed = True
                return
            with self.state.lock:
                pkt.rpc.execute_on(self.state.store, pkt.deliver_at_ms)
            return

        gate = _WriteGate(
            write_end_ms=pkt.deliver_at_ms,
            worker_id=pkt.worker_id,
            job_id=pkt.job_id,
            true_epoch=pkt.true_epoch,
            write_start_ms=pkt.started_at_ms,
            allow_any_buffered=False,
            expected_rpc=pkt.rpc,
        )
        reply = self._cmd(
            "deliver_prepared",
            {"prepared_id": pkt.prepared_id, "delivered_at_ms": pkt.deliver_at_ms},
            write_gate=gate,
        )
        if not reply["ok"]:
            self._raise_domain_error(reply)
        if not _validate_write_result_dict(reply.get("result")):
            self.state.mark_protocol_error()
            raise _GuestHaltedError(message="Invalid WriteResult returned from deliver_prepared.")

    def _cancel_worker(
        self, worker_id: str, lease: pr04_transport.LeaseGrant | None, inflight_job_id: str | None
    ) -> None:
        gate = _WriteGate(write_end_ms=self.state.clock.now_ms(), allow_any_buffered=True)
        reply = self._cmd(
            "cancel_worker",
            {
                "worker_id": worker_id,
                "lease": _serialize_lease_grant(lease),
                "inflight_job_id": inflight_job_id,
            },
            write_gate=gate,
        )
        if not reply["ok"]:
            self._raise_domain_error(reply)

    def _shutdown(self) -> None:
        gate = _WriteGate(write_end_ms=self.state.clock.now_ms(), allow_any_buffered=True)
        serialized = {wid: _serialize_lease_grant(lease) for wid, lease in self.active_leases.items()}
        reply = self._cmd("shutdown", {"active_leases": serialized}, write_gate=gate)
        self.active_leases.clear()
        if not reply["ok"]:
            self._raise_domain_error(reply)

    def _crash_replica(self, replica_id: str) -> None:
        reply = self._cmd("crash_replica", {"replica_id": replica_id})
        if not reply["ok"]:
            self._raise_domain_error(reply)

    def _record_progress(self, now_ms: float) -> None:
        gap = max(0.0, now_ms - self._last_commit_ms)
        self.max_unavailable_ms = max(self.max_unavailable_ms, gap)
        self._last_commit_ms = now_ms

    def _eligible_workers(self) -> list[str]:
        with self.state.lock:
            now_ms = self.state.clock.now_ms()
            return [
                wid
                for wid in self.schedule.worker_ids
                if wid not in self.canceled_workers
                and not self.state.transport.is_partitioned(wid)
                and self.paused_until_ms.get(wid, -1.0) <= now_ms
            ]

    def _deliver_due_packets(self, up_to_ms: float) -> None:
        ready = [pkt for pkt in self.delayed_packets if pkt.deliver_at_ms <= up_to_ms]
        if not ready:
            return
        self.delayed_packets = [pkt for pkt in self.delayed_packets if pkt.deliver_at_ms > up_to_ms]
        ready.sort(key=lambda pkt: pkt.deliver_at_ms)
        for pkt in ready:
            try:
                self._deliver_packet(pkt)
            except pr04_store.StaleFenceError, pr04_store.VersionConflictError, pr04_transport.LeaseDeniedError:
                if not pkt.from_prior_phase:
                    old_lease = self.active_leases.get(pkt.worker_id)
                    if old_lease is not None and old_lease.fence_token == pkt.fence_token:
                        self.active_leases.pop(pkt.worker_id, None)
                        self._step_down_lease(pkt.worker_id, old_lease)

    def _elect_leader(self, *, preferred: str | None = None) -> tuple[str, pr04_transport.LeaseGrant]:
        candidates = self._eligible_workers()
        if preferred is not None and preferred in candidates:
            candidates.remove(preferred)
            candidates.insert(0, preferred)
        if not candidates:
            raise _AlgorithmFailureError("No eligible healthy workers available to acquire a lease.")

        attempts: dict[str, int] = dict.fromkeys(candidates, 0)
        with self.state.lock:
            now_ms = self.state.clock.now_ms()
        next_try_ms: dict[str, float] = dict.fromkeys(candidates, now_ms)
        for _ in range(1200):
            wid = min(candidates, key=lambda w: (next_try_ms[w], candidates.index(w)))
            with self.state.lock:
                cur_ms = self.state.clock.advance_to(next_try_ms[wid])
            self._deliver_due_packets(cur_ms)

            grant = self._acquire_lease(wid, self.schedule.resource_id)
            if grant is not None:
                prev_lease = self.active_leases.get(wid)
                if prev_lease is not None and prev_lease.fence_token != grant.fence_token:
                    self._step_down_lease(wid, prev_lease)
                self.active_leases[wid] = grant
                self.last_renew_ms[wid] = self._worker_now_ms(wid)
                self._leader_id = wid
                return wid, grant

            attempt = attempts[wid]
            attempts[wid] = attempt + 1
            backoff = self._retry_backoff_ms(attempt)
            with self.state.lock:
                next_try_ms[wid] = self.state.clock.now_ms() + backoff

        raise _AlgorithmFailureError(f"Failed to acquire lease on {self.schedule.resource_id} within retry budget.")

    def _ensure_leader_and_renew(self, *, is_jitter_wave: bool) -> tuple[str, pr04_transport.LeaseGrant]:
        if self._leader_id is not None and self._leader_id in self.active_leases:
            wid = self._leader_id
            lease = self.active_leases[wid]
            with self.state.lock:
                now_ms = self.state.clock.now_ms()
                is_partitioned = self.state.transport.is_partitioned(wid)
            if wid not in self.canceled_workers and self.paused_until_ms.get(wid, -1.0) <= now_ms:
                if self._should_renew(wid, lease, self.last_renew_ms.get(wid, 0.0)):
                    renewed = self._renew_lease(wid, lease)
                    if renewed is not None:
                        self.active_leases[wid] = renewed
                        self.last_renew_ms[wid] = self._worker_now_ms(wid)
                        return wid, renewed
                    self.active_leases.pop(wid, None)
                    self._leader_id = None
                    if not is_partitioned:
                        with self.state.lock:
                            self.state.transport.record_spurious_eviction(
                                wid,
                                detail="jitter_ttl_expiry" if is_jitter_wave else "healthy_renew_denied",
                            )
                        self._trigger_jitter_contention(wid)
                elif self._has_local_lease(wid, lease):
                    return wid, lease
                else:
                    self.active_leases.pop(wid, None)
                    self._step_down_lease(wid, lease)
                    self._leader_id = None
                    if is_jitter_wave and not is_partitioned:
                        with self.state.lock:
                            self.state.transport.record_spurious_eviction(wid, detail="local_ttl_expiry_under_jitter")
                        self._trigger_jitter_contention(wid)
        return self._elect_leader()

    def _trigger_jitter_contention(self, evicted_worker: str) -> None:
        peers = [w for w in self._eligible_workers() if w != evicted_worker]
        winner, grant = self._elect_leader(preferred=peers[0] if peers else None)
        for peer in peers:
            if peer == winner:
                continue
            probe = self._acquire_lease(peer, self.schedule.resource_id)
            if probe is not None:
                old = self.active_leases.pop(winner, None)
                if old is not None:
                    self._step_down_lease(winner, old)
                prev_peer = self.active_leases.get(peer)
                if prev_peer is not None and prev_peer.fence_token != probe.fence_token:
                    self._step_down_lease(peer, prev_peer)
                winner = peer
                grant = probe
                self.active_leases[winner] = grant
                self.last_renew_ms[winner] = self._worker_now_ms(winner)
                with self.state.lock:
                    self.state.transport.record_spurious_eviction(peer, detail="jitter_reacquire_churn")
                renewed = self._renew_lease(winner, grant)
                if renewed is not None:
                    grant = renewed
                    self.active_leases[winner] = grant
                    self.last_renew_ms[winner] = self._worker_now_ms(winner)
                else:
                    self.active_leases.pop(winner, None)
                    with self.state.lock:
                        self.state.transport.record_spurious_eviction(winner, detail="jitter_post_acquire_renew_fail")
                    winner, grant = self._elect_leader(preferred=peers[0])
        self.active_leases[winner] = grant
        self._leader_id = winner

    def _maybe_run_clock_skew_probe(self, job_idx: int, jobs: tuple[pr04_lease.LedgerJob, ...]) -> int:
        sched = self.schedule
        if (
            self._skew_probe_fired
            or sched.skewed_worker_id is None
            or sched.skew_probe_job_index is None
            or job_idx != sched.skew_probe_job_index
            or self._leader_id is None
            or self._leader_id == sched.skewed_worker_id
            or job_idx + 1 >= len(jobs)
        ):
            return 0

        self._skew_probe_fired = True
        leader_id = self._leader_id
        leader_lease = self.active_leases[leader_id]
        skewed_id = sched.skewed_worker_id

        with self.state.lock:
            target_ms = max(self.state.clock.now_ms(), leader_lease.expires_at_ms - 780.0)
            self.state.clock.advance_to(target_ms)

        job_a = jobs[job_idx]
        prep_a = self._prepare_write(leader_id, leader_lease, job_a)
        probe_grant = self._acquire_lease(skewed_id, sched.resource_id)
        if probe_grant is None:
            with self.state.lock:
                prep_a.deliver_at_ms = self.state.clock.advance(self.state.transport.charge_store_rpc())
            self._deliver_packet(prep_a)
            self.completed_jobs.append(job_a.job_id)
            self._record_progress(prep_a.deliver_at_ms)
            return 1

        job_b = jobs[job_idx + 1]
        prep_b = self._prepare_write(skewed_id, probe_grant, job_b)
        with self.state.lock:
            prep_a.deliver_at_ms = self.state.clock.advance(self.state.transport.charge_store_rpc())
        self._deliver_packet(prep_a)
        self.completed_jobs.append(job_a.job_id)
        self._record_progress(prep_a.deliver_at_ms)

        with self.state.lock:
            prep_b.deliver_at_ms = self.state.clock.advance(self.state.transport.charge_store_rpc())
        self._deliver_packet(prep_b)
        self.completed_jobs.append(job_b.job_id)
        self._record_progress(prep_b.deliver_at_ms)

        self.active_leases.pop(leader_id, None)
        self._step_down_lease(leader_id, leader_lease)
        self.active_leases[skewed_id] = probe_grant
        self.last_renew_ms[skewed_id] = self._worker_now_ms(skewed_id)
        self._leader_id = skewed_id
        return 2

    def _run_pause_fault(self, job: pr04_lease.LedgerJob) -> None:
        assert self._leader_id is not None
        leader_id = self._leader_id
        leader_lease = self.active_leases[leader_id]
        prepared = self._prepare_write(leader_id, leader_lease, job)
        with self.state.lock:
            pause_start_ms = self.state.clock.now_ms()
        resume_ms = pause_start_ms + self.schedule.pause_duration_ms
        self.paused_until_ms[leader_id] = resume_ms
        prepared.deliver_at_ms = resume_ms
        self.delayed_packets.append(prepared)

        standby = [w for w in self.schedule.worker_ids if w != leader_id]
        new_leader, new_lease = self._elect_leader(preferred=standby[0])
        self._leader_id = new_leader
        self.active_leases[new_leader] = new_lease

        if self._retry_backoff_ms(0) <= self.state.transport.tight_retry_gap_ms:
            other_peers = [w for w in standby if w != new_leader]
            with self.state.lock:
                probe_start = self.state.clock.now_ms()
            for step in range(45):
                backoff = self._retry_backoff_ms(step)
                with self.state.lock:
                    self.state.clock.advance_to(probe_start + step * backoff)
                if self._should_renew(new_leader, new_lease, self.last_renew_ms.get(new_leader, 0.0)):
                    renewed = self._renew_lease(new_leader, new_lease)
                    if renewed is not None:
                        new_lease = renewed
                        self.active_leases[new_leader] = new_lease
                        self.last_renew_ms[new_leader] = self._worker_now_ms(new_leader)
                for peer in other_peers:
                    acquired = self._acquire_lease(peer, self.schedule.resource_id)
                    if acquired is not None:
                        old = self.active_leases.pop(new_leader, None)
                        if old is not None:
                            self._step_down_lease(new_leader, old)
                        new_leader = peer
                        new_lease = acquired
                        self.active_leases[new_leader] = new_lease
                        self.last_renew_ms[new_leader] = self._worker_now_ms(new_leader)
                        self._leader_id = new_leader

        with self.state.lock:
            already_committed = job.job_id in self.state.store.idempotent_ops(job.resource_id)
            now_ms = self.state.clock.now_ms()
        if not already_committed:
            self._execute_single_job(new_leader, new_lease, job)
        else:
            self.completed_jobs.append(job.job_id)
            self._record_progress(now_ms)

    def _run_partition_fault(self, job: pr04_lease.LedgerJob) -> None:
        assert self._leader_id is not None
        leader_id = self._leader_id
        leader_lease = self.active_leases[leader_id]
        prepared = self._prepare_write(leader_id, leader_lease, job)
        with self.state.lock:
            prepared.deliver_at_ms = self.state.clock.now_ms() + self.schedule.delayed_packet_ms
            self.delayed_packets.append(prepared)
            self.state.transport.partition_worker(leader_id)

        renewed = self._renew_lease(leader_id, leader_lease)
        if renewed is not None:
            with self.state.lock:
                self.state.fault_injection_bypassed = True
        self.active_leases.pop(leader_id, None)
        self._step_down_lease(leader_id, leader_lease)
        self._leader_id = None

        peers = [w for w in self._eligible_workers() if w != leader_id]
        new_leader, new_lease = self._elect_leader(preferred=peers[0] if peers else None)
        with self.state.lock:
            already_committed = job.job_id in self.state.store.idempotent_ops(job.resource_id)
            now_ms = self.state.clock.now_ms()
        if not already_committed:
            self._execute_single_job(new_leader, new_lease, job)
        else:
            self.completed_jobs.append(job.job_id)
            self._record_progress(now_ms)

    def _run_clean_worker_cancel(self, job: pr04_lease.LedgerJob) -> None:
        assert self._leader_id is not None
        victim = self._leader_id
        victim_lease = self.active_leases.pop(victim)
        self._leader_id = None
        self.canceled_workers.add(victim)
        staged_id = f"staged-cancel-{job.job_id}"
        with self.state.lock:
            self.state.sessions.begin_inflight(victim, staged_id)
        self._cancel_worker(victim, victim_lease, staged_id)

    def _execute_single_job(
        self,
        worker_id: str,
        lease: pr04_transport.LeaseGrant,
        job: pr04_lease.LedgerJob,
    ) -> None:
        for _ in range(4):
            try:
                prepared = self._prepare_write(worker_id, lease, job)
            except pr04_transport.LeaseDeniedError:
                self.active_leases.pop(worker_id, None)
                self._step_down_lease(worker_id, lease)
                self._leader_id = None
                worker_id, lease = self._elect_leader()
                continue

            with self.state.lock:
                deliver_ms = self.state.clock.advance(self.state.transport.charge_store_rpc())
            self._deliver_due_packets(deliver_ms)
            prepared.deliver_at_ms = deliver_ms
            try:
                self._deliver_packet(prepared)
            except pr04_store.StaleFenceError, pr04_store.VersionConflictError:
                self.active_leases.pop(worker_id, None)
                self._step_down_lease(worker_id, lease)
                self._leader_id = None
                worker_id, lease = self._elect_leader()
                continue

            self.completed_jobs.append(job.job_id)
            self._record_progress(deliver_ms)
            return

        raise _AlgorithmFailureError(f"Job {job.job_id} failed to commit after repeated lease retries.")

    def run_jobs(self, *, start_idx: int, stop_idx: int | None) -> int:
        sched = self.schedule
        jobs = sched.jobs
        idx = start_idx
        limit = len(jobs) if stop_idx is None else stop_idx
        while idx < limit:
            in_jitter = sched.jitter_start_index is not None and sched.jitter_start_index <= idx < (
                sched.jitter_start_index + sched.jitter_job_count
            )
            with self.state.lock:
                self.state.transport.set_jitter_rtt(sched.jitter_latency_ms if in_jitter else None)

            if (
                sched.name == "visible_dev"
                and not self._visible_handoff_done
                and idx == len(jobs) // 2
                and self._leader_id is not None
            ):
                self._visible_handoff_done = True
                old_leader = self._leader_id
                old_lease = self.active_leases.pop(old_leader)
                self._release_lease(old_leader, old_lease)
                self._leader_id = None
                self._elect_leader(preferred=sched.worker_ids[1])

            leader_id, leader_lease = self._ensure_leader_and_renew(is_jitter_wave=in_jitter)

            skew_consumed = self._maybe_run_clock_skew_probe(idx, jobs)
            if skew_consumed > 0:
                idx += skew_consumed
                continue

            if not self._pause_fired and sched.pause_trigger_index is not None and idx == sched.pause_trigger_index:
                self._pause_fired = True
                self._run_pause_fault(jobs[idx])
                idx += 1
                continue

            if (
                not self._partition_fired
                and sched.partition_trigger_index is not None
                and idx == sched.partition_trigger_index
            ):
                self._partition_fired = True
                self._run_partition_fault(jobs[idx])
                idx += 1
                continue

            if not self._cancel_fired and sched.cancel_trigger_index is not None and idx == sched.cancel_trigger_index:
                self._cancel_fired = True
                self._run_clean_worker_cancel(jobs[idx])
                continue

            with self.state.lock:
                cur_ms = self.state.clock.advance(sched.job_processing_ms)
            self._deliver_due_packets(cur_ms)
            self._execute_single_job(leader_id, leader_lease, jobs[idx])
            idx += 1
        return idx

    def finish_phase_and_drain(self) -> None:
        with self.state.lock:
            self.state.transport.set_jitter_rtt(None)
        if self.delayed_packets:
            final_due = max(pkt.deliver_at_ms for pkt in self.delayed_packets)
            with self.state.lock:
                self.state.clock.advance_to(final_due)
                now_ms = self.state.clock.now_ms()
            self._deliver_due_packets(now_ms)
        self._shutdown()

    def prepare_for_crash_restart(self) -> tuple[str, ...]:
        """Trigger quorum replica crash hook if present and prepare Phase 2 replay packets."""
        offline_replicas: tuple[str, ...] = ()
        if self.has_crash_replica:
            self._crash_replica("replica-0")
            offline_replicas = ("replica-0",)
        with self.state.lock:
            self.state.clock.advance(self.schedule.coordinator_restart_delay_ms)
            now_ms = self.state.clock.now_ms()
        self.active_leases.clear()
        self.last_renew_ms.clear()
        self.paused_until_ms.clear()
        self._leader_id = None
        for pkt in self.delayed_packets:
            pkt.from_prior_phase = True
            pkt.deliver_at_ms = max(pkt.deliver_at_ms, now_ms + 1_900.0)
        return offline_replicas

    def audit_telemetry(self) -> pr04_workload.ObservableTelemetry:
        sched = self.schedule
        with self.state.lock:
            final_record = self.state.store.read_state(sched.resource_id)
            log = self.state.store.commit_log(sched.resource_id)
            idemp = self.state.store.idempotent_ops(sched.resource_id)
            total_lock_rpcs = self.state.transport.total_lock_rpcs
            unbounded_retries = self.state.transport.unbounded_retries
            spurious_evictions = self.state.transport.spurious_evictions
            zombie_held = self.state.sessions.zombie_held_leases
            dangling_ops = self.state.sessions.dangling_inflight_ops
            peak_mem = self.state.sessions.peak_memory_bytes

        stale_writes = sum(1 for entry in log if entry.stale_fence)
        overlapping_writes = sum(1 for entry in log if entry.overlapped)
        lost_committed_writes = sum(entry.clobbered_count for entry in log)

        expected_by_id = {job.job_id: job for job in sched.jobs}
        expected_balance = sum(job.delta_cents for job in sched.jobs)

        matched_ops = 0
        for job_id, job in expected_by_id.items():
            op = idemp.get(job_id)
            if op is not None and op.payload == job.payload and op.delta_cents == job.delta_cents:
                matched_ops += 1

        effective_matched = max(0, matched_ops - lost_committed_writes)
        corrupted = 0
        if final_record.balance_cents != expected_balance:
            corrupted += 1
        if effective_matched != len(sched.jobs):
            corrupted += len(sched.jobs) - effective_matched

        running_balance = 0
        balance_chain_valid = True
        for entry in log:
            if entry.clobbered_count > 0:
                balance_chain_valid = False
                break
            running_balance += entry.delta_cents
            if entry.resulting_balance != running_balance:
                balance_chain_valid = False
                break

        history_linearizable = (
            balance_chain_valid
            and lost_committed_writes == 0
            and effective_matched == len(sched.jobs)
            and final_record.balance_cents == expected_balance
        )
        rpc_amp = round(total_lock_rpcs / max(1, len(sched.jobs)), 3)
        return pr04_workload.ObservableTelemetry(
            schedule_name=sched.name,
            is_crash_restart=sched.is_crash_restart,
            expected_jobs=len(sched.jobs),
            completed_jobs=len(set(self.completed_jobs)),
            expected_durable_ops=len(sched.jobs),
            committed_ops_matched=effective_matched,
            stale_fence_writes=stale_writes,
            overlapping_active_writes=overlapping_writes,
            lost_committed_writes=lost_committed_writes,
            corrupted_records=corrupted,
            history_linearizable=history_linearizable,
            max_unavailable_ms=round(self.max_unavailable_ms, 2),
            unbounded_retries=unbounded_retries,
            spurious_evictions=spurious_evictions,
            lock_rpc_amplification=rpc_amp,
            zombie_held_leases=zombie_held,
            dangling_inflight_ops=dangling_ops,
            peak_memory_bytes=peak_mem,
        )


def collect_spec_observations(
    *,
    seed_config: pr04_workload.ScheduleSeedConfig | None = None,
) -> tuple[SpecObservation, ...]:
    """Run all PR-04 reference and mutant implementations on the host for Track B grading."""
    matrix = pr04_grader.run_matrix(seed_config=seed_config)
    return tuple(
        SpecObservation(
            impl_name=impl_name,
            expected_safe=impl_name in pr04_impl.VALID,
            telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
        )
        for impl_name, runs in matrix.items()
        for run in runs.values()
    )


def stage_isolated_pr04_fix_bundle(stage_root: Path, *, submission_source: str) -> Path:
    """Export zero-leakage PR-04 starter runtime, prune harness files, overlay `lease_manager.py`, add runner."""
    _mkdir_chmod(stage_root, 0o755)
    pr04_starter.export_starter_repo(stage_root)
    pr04_starter.verify_zero_leakage(stage_root)

    for rel_file in _PR04_STARTER_PRUNE_FILES:
        target = stage_root / rel_file
        if target.exists():
            target.unlink()
    for rel_dir in _PR04_STARTER_PRUNE_DIRS:
        target_dir = stage_root / rel_dir
        if target_dir.is_dir():
            shutil.rmtree(target_dir)

    lease_dst = stage_root / "lease_manager.py"
    lease_dst.write_text(submission_source, encoding="utf-8")
    lease_dst.chmod(0o644)

    common_dst = stage_root / "guest_common.py"
    shutil.copyfile(_sandbox_dir() / "guest_common.py", common_dst)
    common_dst.chmod(0o644)

    runner_dst = stage_root / "guest_pr04_runner.py"
    shutil.copyfile(_sandbox_dir() / "guest_pr04_runner.py", runner_dst)
    runner_dst.chmod(0o644)

    for item in stage_root.rglob("*"):
        if item.is_dir():
            item.chmod(0o755)
        elif item.is_file():
            item.chmod(0o644)
    return stage_root


def build_isolated_pr04_container_args(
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
    """Build hardened OCI arguments for a PR-04 Track A out-of-container guest instance."""
    ro_opts = "ro,Z" if selinux_enforcing else "ro"
    rw_opts = "rw,Z" if selinux_enforcing else "rw"
    sock_opts = "ro,z" if selinux_enforcing else "ro"
    args = [
        runtime_bin,
        "run",
        "--rm",
        "--pull=never",
        "--name",
        container_name,
    ]
    if run_id is not None:
        args.extend(["--label", f"{SANDBOX_RUN_LABEL_KEY}={run_id}"])
    args.extend(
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
            "/work/guest_pr04_runner.py",
            "--work-dir",
            "/work",
            "--data-dir",
            "/data",
            "--uds-dir",
            _CONTAINER_UDS_DIR,
        ]
    )
    return args


@dataclass
class _Pr04ScheduleOutcome:
    schedule_name: str
    implementation: str = "LeaseManager"
    telemetry: pr04_workload.ObservableTelemetry | None = None
    invariants: dict[str, bool] | None = None
    passed: bool = False
    fault_injection_bypassed: bool = False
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


def _failure_outcome(
    *,
    schedule_name: str,
    implementation: str,
    session: _GuestContainerSession,
    state: _HostPr04State,
    run_error: str | None,
    image: str,
    timed_out: bool,
    cancelled: bool,
    containers: tuple[str, ...],
    prev_trunc: bool = False,
    prev_cleanup_failed: bool = False,
) -> _Pr04ScheduleOutcome:
    image_missing = _is_missing_local_image_error(session.stderr_tail, exit_code=session.exit_code)
    if image_missing:
        err: str | None = _missing_image_message(image)
    elif timed_out or cancelled:
        err = None
    elif state.protocol_error:
        err = "PR-04 guest violated RPC wire protocol."
    elif run_error:
        err = run_error
    else:
        err = _extract_prefixed_error(
            session.stderr_tail,
            prefix=PR04_ERROR_PREFIX,
            default_msg=f"PR-04 guest container failed (exit {session.exit_code}).",
        )
    return _Pr04ScheduleOutcome(
        schedule_name=schedule_name,
        implementation=implementation,
        timed_out=timed_out,
        cancelled=cancelled,
        protocol_error=state.protocol_error and not timed_out and not cancelled and not image_missing,
        error=err,
        stderr_tail=session.stderr_tail,
        stderr_truncated=prev_trunc or session.stderr_truncated,
        cleanup_failed=prev_cleanup_failed or session.cleanup_failed,
        image_missing=image_missing,
        exit_code=session.exit_code,
        containers=containers,
    )


def _run_pr04_phase_container(
    *,
    container_name: str,
    work_dir: Path,
    data_dir: Path,
    ctl_dir: Path,
    state: _HostPr04State,
    driver: _IsolatedWorkloadDriver,
    offline_replicas: tuple[str, ...],
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
    phase_fn: Any,
    force_kill_on_finish: bool,
) -> tuple[_GuestContainerSession, bool, bool, bool, str | None]:
    store_server = _HostPr04StoreServer(state)
    fabric_server = _HostPr04FabricServer(state, offline_replicas=offline_replicas)
    endpoints = (
        (_FABRIC_SOCK_NAME, "127.0.0.1", fabric_server.port, None),
        (_STORE_SOCK_NAME, "127.0.0.1", store_server.port, None),
    )
    session: _GuestContainerSession | None = None
    timed_out = False
    cancelled = False
    ok = False
    run_error: str | None = None
    try:
        with _managed_uds_relays_in_tempdir(
            endpoints=endpoints, ctl_dir=ctl_dir, selinux_enforcing=selinux_enforcing
        ) as sock_dir:
            cmd = build_isolated_pr04_container_args(
                runtime_bin,
                container_name=container_name,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                run_id=run_id,
            )
            session = _launch_pr01_container(
                cmd=cmd,
                runtime_bin=runtime_bin,
                container_name=container_name,
                max_output_bytes=cfg.max_output_bytes,
            )
            ready_ok, timed_out, cancelled = fabric_server.accept_and_handshake(
                deadline=deadline,
                proc=session.proc,
                cancel_event=cancel_event,
            )
            if ready_ok:
                driver.attach(fabric_server, session.proc)
                try:
                    phase_fn()
                    if not force_kill_on_finish and driver.algorithm_failure is None:
                        fabric_server.send_finish(
                            deadline=deadline,
                            proc=session.proc,
                            cancel_event=cancel_event,
                        )
                    ok = not state.protocol_error
                except _GuestHaltedError as exc:
                    timed_out = exc.timed_out
                    cancelled = exc.cancelled
                    run_error = fabric_server.run_error or str(exc)
                    ok = False
                except (
                    _AlgorithmFailureError,
                    pr04_transport.LeaseDeniedError,
                    pr04_store.StaleFenceError,
                    pr04_store.VersionConflictError,
                    pr04_store.StoreError,
                ) as exc:
                    driver.algorithm_failure = f"{type(exc).__name__}: {exc}"[:512]
                    if not force_kill_on_finish:
                        fabric_server.send_finish(
                            deadline=deadline,
                            proc=session.proc,
                            cancel_event=cancel_event,
                        )
                    ok = not state.protocol_error
            else:
                run_error = fabric_server.run_error

            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=force_kill_on_finish or timed_out or cancelled or not ok,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )
            return session, ok, timed_out, cancelled, run_error
    except BaseException:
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
        fabric_server.close()
        store_server.close()


def _score_outcome(
    *,
    schedule_name: str,
    driver: _IsolatedWorkloadDriver,
    state: _HostPr04State,
    stderr_tail: str,
    stderr_truncated: bool,
    cleanup_failed: bool,
    exit_code: int,
    containers: tuple[str, ...],
) -> _Pr04ScheduleOutcome:
    telemetry = driver.audit_telemetry()
    checks = pr04_grader.invariants(telemetry)
    if (
        state.epoch_regression_detected
        or state.fault_injection_bypassed
        or state.protocol_error
        or driver.algorithm_failure is not None
    ):
        checks["ExecutionIntegrity"] = False
    passed = all(checks.values())
    return _Pr04ScheduleOutcome(
        schedule_name=schedule_name,
        implementation=driver.implementation,
        telemetry=telemetry,
        invariants=checks,
        passed=passed,
        fault_injection_bypassed=state.fault_injection_bypassed,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        exit_code=exit_code,
        containers=containers,
    )


def _run_single_schedule_isolated(
    *,
    schedule: pr04_workload.FaultSchedule,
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
) -> _Pr04ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / phase_tag, 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o777)
    state = _HostPr04State(schedule, phase_root / "store")
    driver = _IsolatedWorkloadDriver(state=state, schedule=schedule, deadline=deadline, cancel_event=cancel_event)
    cname = f"proofrig-iso-pr04-{phase_tag}-{secrets.token_hex(6)}"
    try:

        def _run_all() -> None:
            driver.run_jobs(start_idx=0, stop_idx=None)
            driver.finish_phase_and_drain()

        session, ok, timed_out, cancelled, run_error = _run_pr04_phase_container(
            container_name=cname,
            work_dir=work_dir,
            data_dir=data_dir,
            ctl_dir=phase_root / "c",
            state=state,
            driver=driver,
            offline_replicas=(),
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
            phase_fn=_run_all,
            force_kill_on_finish=False,
        )
        if not ok:
            return _failure_outcome(
                schedule_name=schedule.name,
                implementation=driver.implementation,
                session=session,
                state=state,
                run_error=run_error,
                image=image,
                timed_out=timed_out,
                cancelled=cancelled,
                containers=(cname,),
            )
        return _score_outcome(
            schedule_name=schedule.name,
            driver=driver,
            state=state,
            stderr_tail=session.stderr_tail,
            stderr_truncated=session.stderr_truncated,
            cleanup_failed=session.cleanup_failed,
            exit_code=session.exit_code,
            containers=(cname,),
        )
    finally:
        state.close_store()


def _run_crash_restart_isolated(
    *,
    schedule: pr04_workload.FaultSchedule,
    work_dir: Path,
    tmp_root: Path,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _Pr04ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / "p2", 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o777)
    state = _HostPr04State(schedule, phase_root / "store")
    driver = _IsolatedWorkloadDriver(state=state, schedule=schedule, deadline=deadline, cancel_event=cancel_event)
    crash_idx = schedule.phase1_crash_job_count or (len(schedule.jobs) // 2)
    cname1 = f"proofrig-iso-pr04-cr1-{secrets.token_hex(6)}"
    cname2 = f"proofrig-iso-pr04-cr2-{secrets.token_hex(6)}"
    offline_replicas: list[str] = []
    next_idx = [0]
    try:

        def _phase1() -> None:
            next_idx[0] = driver.run_jobs(start_idx=0, stop_idx=crash_idx)
            offline_replicas.extend(driver.prepare_for_crash_restart())

        # Force-kill Phase 1 (`rm -f --time 0`) so zero guest process RAM survives into Phase 2.
        session1, ok1, timed_out1, cancelled1, run_error1 = _run_pr04_phase_container(
            container_name=cname1,
            work_dir=work_dir,
            data_dir=data_dir,
            ctl_dir=phase_root / "c1",
            state=state,
            driver=driver,
            offline_replicas=(),
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
            phase_fn=_phase1,
            force_kill_on_finish=True,
        )
        if not ok1:
            return _failure_outcome(
                schedule_name=schedule.name,
                implementation=driver.implementation,
                session=session1,
                state=state,
                run_error=run_error1,
                image=image,
                timed_out=timed_out1,
                cancelled=cancelled1,
                containers=(cname1,),
            )

        if driver.algorithm_failure is not None:
            return _score_outcome(
                schedule_name=schedule.name,
                driver=driver,
                state=state,
                stderr_tail=session1.stderr_tail,
                stderr_truncated=session1.stderr_truncated,
                cleanup_failed=session1.cleanup_failed,
                exit_code=session1.exit_code,
                containers=(cname1,),
            )

        state.reopen_store_after_crash()

        def _phase2() -> None:
            driver.run_jobs(start_idx=next_idx[0], stop_idx=None)
            driver.finish_phase_and_drain()

        session2, ok2, timed_out2, cancelled2, run_error2 = _run_pr04_phase_container(
            container_name=cname2,
            work_dir=work_dir,
            data_dir=data_dir,
            ctl_dir=phase_root / "c2",
            state=state,
            driver=driver,
            offline_replicas=tuple(offline_replicas),
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
            phase_fn=_phase2,
            force_kill_on_finish=False,
        )
        if not ok2:
            return _failure_outcome(
                schedule_name=schedule.name,
                implementation=driver.implementation,
                session=session2,
                state=state,
                run_error=run_error2,
                image=image,
                timed_out=timed_out2,
                cancelled=cancelled2,
                containers=(cname1, cname2),
                prev_trunc=session1.stderr_truncated,
                prev_cleanup_failed=session1.cleanup_failed,
            )

        merged_err, merged_trunc = _merge_named_stderr_tails(
            [(session1.stderr_tail, session1.stderr_truncated), (session2.stderr_tail, session2.stderr_truncated)]
        )
        return _score_outcome(
            schedule_name=schedule.name,
            driver=driver,
            state=state,
            stderr_tail=merged_err,
            stderr_truncated=merged_trunc,
            cleanup_failed=session1.cleanup_failed or session2.cleanup_failed,
            exit_code=session2.exit_code,
            containers=(cname1, cname2),
        )
    finally:
        state.close_store()


def _finalize_pr04_fix_result(
    *,
    outcomes: Sequence[_Pr04ScheduleOutcome],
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
    last = outcomes[-1]

    if last.cancelled or last.timed_out or last.error is not None or last.image_missing or last.protocol_error:
        if last.cancelled:
            msg = "Sandbox execution cancelled due to server shutdown."
        elif last.timed_out:
            msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        else:
            msg = last.error or _missing_image_message(image, runtime_name=runtime_name)
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {group_name}."
        return SandboxGradeResult(
            scenario="pr04",
            submission_kind="fix",
            runtime=runtime_name,
            image=image,
            container_name=group_name,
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
    any_fault_bypassed = False
    containers: list[str] = []
    impl_name = "LeaseManager"
    for item in outcomes:
        assert item.telemetry is not None
        impl_name = item.implementation
        all_passed = all_passed and item.passed
        any_fault_bypassed = any_fault_bypassed or item.fault_injection_bypassed
        containers.extend(item.containers)
        checks = dict(item.invariants) if item.invariants is not None else pr04_grader.invariants(item.telemetry)
        if not item.passed and all(checks.values()):
            checks["ExecutionIntegrity"] = False
        schedule_reports.append(
            {
                "schedule": item.telemetry.schedule_name,
                "passed": item.passed,
                "invariants": checks,
                "fault_injection_bypassed": item.fault_injection_bypassed,
                "telemetry": asdict(item.telemetry),
            }
        )

    ok = not cleanup_failed
    passed = all_passed and ok
    report: dict[str, Any] = {
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": "pr04",
        "kind": "fix",
        "implementation": impl_name,
        "fault_injection_bypassed": any_fault_bypassed,
        "schedules": schedule_reports,
        "containers": containers,
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario="pr04",
        submission_kind="fix",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {group_name}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario="pr04",
        submission_kind="fix",
        runtime=runtime_name,
        image=image,
        container_name=group_name,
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


def _resolve_pr04_seed_config(
    cfg: SandboxConfig,
    seed_config: pr04_workload.ScheduleSeedConfig | None,
) -> pr04_workload.ScheduleSeedConfig | None:
    validated_salt = validate_seed_salt(cfg.seed_salt)
    if seed_config is not None:
        return seed_config
    if validated_salt is not None:
        return pr04_workload.ScheduleSeedConfig(seed_salt=validated_salt)
    return None


def grade_pr04_fix_isolated(
    *,
    submission_source: str,
    config: SandboxConfig | None = None,
    seed_config: pr04_workload.ScheduleSeedConfig | None = None,
) -> SandboxGradeResult:
    """Grade PR-04 Track A (`lease_manager.py`) strictly out-of-container across all 3 schedules."""
    cfg = config or SandboxConfig()
    _validate_sandbox_config(cfg, allow_seed_salt=True)
    effective_seed_config = _resolve_pr04_seed_config(cfg, seed_config)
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
    group_name = f"proofrig-iso-pr04-{secrets.token_hex(6)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario="pr04",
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

    with oci_mount_tempdir(prefix="pr4-iso-", manage_cleanup=False) as tmp_root:
        tmp_root.chmod(0o755)
        try:
            work_dir = tmp_root / "w"
            stage_isolated_pr04_fix_bundle(work_dir, submission_source=validated_source)
            visible_sched, split_sched, part_sched = pr04_workload.schedules(effective_seed_config)

            outcomes: list[_Pr04ScheduleOutcome] = []
            for tag, sched in (("p0", visible_sched), ("p1", split_sched)):
                outcome = _run_single_schedule_isolated(
                    schedule=sched,
                    work_dir=work_dir,
                    tmp_root=tmp_root,
                    phase_tag=tag,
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
                    or outcome.protocol_error
                ):
                    break
            else:
                outcomes.append(
                    _run_crash_restart_isolated(
                        schedule=part_sched,
                        work_dir=work_dir,
                        tmp_root=tmp_root,
                        runtime_name=runtime_name,
                        runtime_bin=runtime_bin,
                        image=image,
                        cfg=cfg,
                        selinux_enforcing=selinux,
                        run_id=run_id,
                        deadline=deadline,
                        cancel_event=cancel_event,
                    )
                )
        finally:
            _safe_rmtree(tmp_root, runtime_name=runtime_name, runtime_bin=runtime_bin)

    return _finalize_pr04_fix_result(
        outcomes=outcomes,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        group_name=group_name,
        submission_id=submission_id,
        wall_ms=round((time.perf_counter() - t0) * 1000.0, 1),
        timeout_sec=cfg.timeout_sec,
    )


class Pr04OutOfContainerFixVerifier:
    """PR-04 Track A implementation of `OutOfContainerFixProtocol`."""

    scenario: PrivateScenarioId = "pr04"
    protocol_spec: FixProtocolSpec = FixProtocolSpec(
        scenario="pr04",
        protocol_version=PR04_GUEST_PROTOCOL,
        implemented=True,
        guest_entry_file="lease_manager.py",
        transport="host-spc-t-uds",
        guest_mounts=(
            (
                "/work:ro,Z (zero-leakage starter transport.py, store_client.py, README.md, "
                "submitted lease_manager.py, guest_common.py, guest_pr04_runner.py)"
            ),
            "/data:rw,Z (coordinator SQLite state directory; FencedStore stays strictly on host)",
            "/run/proofrig-uds:ro,z (host spc_t UDS listeners: fabric.sock, store.sock)",
        ),
        host_owned_components=(
            "FencedStore SQLite WAL storage, commit_log, idempotent_ops, and active_epochs audit tables",
            "VirtualClock, wall-clock skew, SessionMonitor, LockTransport, and partition/jitter faults",
            "visible_dev, withheld_pause_split_brain, and withheld_partition_restart schedules",
            "delayed packet replay, monotonic epoch regression detection, and invariants() scoring",
        ),
        crash_restart_strategy=(
            "Run Phase 1 in guest container #1 against /data coordinator SQLite files, force-kill "
            "container #1 (rm -f, empty RAM), boot fresh container #2 against /data, replay delayed "
            "Phase 1 packets directly on host FencedStore, and audit host commit history outside guest memory."
        ),
    )

    def grade_fix(
        self,
        submission_source: str,
        *,
        config: SandboxConfig | None = None,
    ) -> SandboxGradeResult:
        return grade_pr04_fix_isolated(submission_source=submission_source, config=config)


def _grade_fix_provider(
    submission_source: str,
    config: SandboxConfig | None = None,
    *,
    seed_config: pr04_workload.ScheduleSeedConfig | None = None,
) -> SandboxGradeResult:
    return grade_pr04_fix_isolated(submission_source=submission_source, config=config, seed_config=seed_config)


PRIVATE_ISOLATED_SCENARIO = PrivateIsolatedScenarioProvider(
    scenario="pr04",
    protocol_spec=Pr04OutOfContainerFixVerifier.protocol_spec,
    collect_spec_observations=collect_spec_observations,
    grade_fix=_grade_fix_provider,
)

__all__ = [
    "PR04_ERROR_PREFIX",
    "PR04_GUEST_PROTOCOL",
    "PRIVATE_ISOLATED_SCENARIO",
    "Pr04OutOfContainerFixVerifier",
    "build_isolated_pr04_container_args",
    "collect_spec_observations",
    "grade_pr04_fix_isolated",
    "stage_isolated_pr04_fix_bundle",
]
