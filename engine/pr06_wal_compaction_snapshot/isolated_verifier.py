"""Out-of-container Track A and Track B isolated verifier for PR-06 storage engines."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import os
import secrets
import shutil
import socket
import stat
import subprocess
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal, TypeGuard, cast

from engine.pr06_wal_compaction_snapshot import device as pr06_device
from engine.pr06_wal_compaction_snapshot import grader as pr06_grader
from engine.pr06_wal_compaction_snapshot import implementations as pr06_impl
from engine.pr06_wal_compaction_snapshot import starter as pr06_starter
from engine.pr06_wal_compaction_snapshot import storage_engine as pr06_storage
from engine.pr06_wal_compaction_snapshot import workload as pr06_workload
from engine.sandbox.isolated_verifier import (
    _CONTAINER_UDS_DIR,
    ISOLATION_MODE_OUT_OF_CONTAINER,
    PROVENANCE_VERSION,
    FixProtocolSpec,
    PrivateIsolatedScenarioProvider,
    SpecObservation,
    _extract_prefixed_error,
    _finish_pr01_container,
    _GuestContainerSession,
    _launch_pr01_container,
    _LineTooLongError,
    _managed_uds_relays_in_tempdir,
    _merge_named_stderr_tails,
    _mkdir_chmod,
    _open_and_fstat_regular_bounded,
    _open_dir_nofollow,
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

PR06_GUEST_PROTOCOL = "proofrig-isolated-fix-pr06/v1"
PR06_ERROR_PREFIX = "STORAGE_GUEST_ERROR:"
_DEVICE_SOCK_NAME = "device.sock"
_WORKLOAD_SOCK_NAME = "workload.sock"
_PR06_STARTER_PRUNE_FILES: tuple[str, ...] = ("run_bench.py", "spec.py")
_PR06_STARTER_PRUNE_DIRS: tuple[str, ...] = ("tests",)
_VALID_OPEN_MODES: frozenset[str] = frozenset({"rb", "wb", "ab", "r+b"})
_VALID_WHENCE: frozenset[int] = frozenset({0, 1, 2})
_MAX_PR06_RPC_LINE_BYTES = 256 * 1024
_MAX_PR06_DEVICE_RPC_CALLS = 500_000
_MAX_PR06_WORKLOAD_RPC_CALLS = 20_000
_MAX_PR06_IO_CHUNK_BYTES = 64 * 1024
_MAX_PR06_OPEN_FDS_HARD = 1024
_MAX_PR06_SINGLE_FILE_BYTES = 16 * 1024 * 1024
_MAX_PR06_TOTAL_WRITTEN_BYTES = 64 * 1024 * 1024
_MAX_AUDIT_FILE_BYTES = 16 * 1024 * 1024
_MAX_PR06_VALUE_BYTES = 1024 * 1024

PR06_PROTOCOL_SPEC = FixProtocolSpec(
    scenario="pr06",
    protocol_version=PR06_GUEST_PROTOCOL,
    implemented=True,
    guest_entry_file="storage_engine.py",
    transport="host-spc-t-uds",
    guest_mounts=(
        (
            "/work:ro,Z (zero-leakage starter device.py, README.md, submitted storage_engine.py, "
            "guest_common.py, guest_pr06_runner.py)"
        ),
        "/data:rw,Z (engine data directory; all device I/O mediated and fault-injected by host device.sock)",
        "/run/proofrig-uds:ro,z (host spc_t UDS listeners: device.sock, workload.sock)",
    ),
    host_owned_components=(
        "FaultInjectingStorageDevice (virtual clock, byte accounting, open-FD audit, crash injection) over device.sock",
        "workload driver and ground-truth MVCC reference map over workload.sock",
        "visible_dev, withheld_snapshot_tombstone_storm, and withheld_compaction_crash_restart schedules",
        "host /data audit_data_dir() (symlinks, hardlinks, FIFOs, orphans, and live disk ratio)",
        "invariants(), spec_complete_storage_compaction(), and proofrig-verdict-seal/v1 signing",
    ),
    crash_restart_strategy=(
        "On withheld_compaction_crash_restart, inject torn_wal_write in Phase 1a and mid_compaction_commit "
        "in Phase 1b with immediate rm -f container force-kills after each fault, boot a fresh container "
        "against /data for Phase 2 recovery and post-recovery checks, audit /data from the host, and seal the report."
    ),
)


def _is_strict_int(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _decode_strict_b64(raw: Any, *, max_bytes: int) -> bytes | None:
    if not isinstance(raw, str):
        return None
    if len(raw) > ((max_bytes + 2) // 3) * 4 + 4:
        return None
    try:
        decoded = base64.b64decode(raw.encode("ascii"), validate=True)
    except ValueError, UnicodeEncodeError:
        return None
    if len(decoded) > max_bytes:
        return None
    return decoded


def _validate_filename(raw: Any) -> str | None:
    if not isinstance(raw, str) or not (1 <= len(raw) <= 255):
        return None
    if "\x00" in raw or "/" in raw or "\\" in raw or raw in {".", ".."}:
        return None
    return raw


@dataclass(frozen=True, slots=True)
class HostDataDirAudit:
    """Host-side on-disk safety and orphan audit for a PR-06 data directory."""

    disk_audit: pr06_workload.DiskAudit
    entry_names: tuple[str, ...]
    unsafe_entries: tuple[str, ...]


def _audit_single_entry(dir_fd: int, data_dir: Path, name: str) -> tuple[int, str | None]:
    try:
        st = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
    except OSError:
        return 0, f"unstatable:{name}"
    if stat.S_ISLNK(st.st_mode):
        issue: str | None = f"symlink:{name}"
    elif not stat.S_ISREG(st.st_mode):
        issue = f"non_regular:{name}"
    elif st.st_nlink != 1:
        issue = f"hardlink:{name}"
    elif st.st_uid != os.getuid():
        issue = f"foreign_owner:{name}"
    elif st.st_size > _MAX_AUDIT_FILE_BYTES:
        issue = f"oversized:{name}"
    else:
        issue = None
    if issue is not None:
        return (st.st_size if issue.startswith("oversized:") else 0), issue
    if name in {"MANIFEST", "CURRENT.log"}:
        opened = _open_and_fstat_regular_bounded(data_dir / name, max_bytes=_MAX_AUDIT_FILE_BYTES)
        if opened is None:
            return st.st_size, f"unreadable:{name}"
        os.close(opened[0])
    return st.st_size, None


def audit_data_dir(data_dir: Path) -> HostDataDirAudit:
    """Audit `/data` safely on the host, rejecting symlinks, hardlinks, FIFOs, and oversized files."""
    dir_fd = _open_dir_nofollow(data_dir)
    if dir_fd is None:
        return HostDataDirAudit(
            disk_audit=pr06_workload.DiskAudit(total_disk_bytes=0, orphan_files=()),
            entry_names=(),
            unsafe_entries=("data_dir_invalid_or_symlink",),
        )

    entry_names: list[str] = []
    unsafe: list[str] = []
    total_bytes = 0
    try:
        for name in sorted(os.listdir(dir_fd)):  # noqa: PTH208 -- dir_fd pins listing against symlink swaps
            entry_names.append(name)
            size, issue = _audit_single_entry(dir_fd, data_dir, name)
            total_bytes += size
            if issue is not None:
                unsafe.append(issue)
    finally:
        with contextlib.suppress(OSError):
            os.close(dir_fd)

    if unsafe:
        return HostDataDirAudit(
            disk_audit=pr06_workload.DiskAudit(total_disk_bytes=total_bytes, orphan_files=()),
            entry_names=tuple(entry_names),
            unsafe_entries=tuple(unsafe),
        )

    disk_audit = pr06_workload.audit_data_dir(data_dir)
    return HostDataDirAudit(
        disk_audit=disk_audit,
        entry_names=tuple(entry_names),
        unsafe_entries=(),
    )


def _is_manifest_clean_on_disk(data_dir: Path) -> bool:
    """Return False only if MANIFEST exists on host disk and fails integrity parsing."""
    manifest_path = data_dir / "MANIFEST"
    opened = _open_and_fstat_regular_bounded(manifest_path, max_bytes=_MAX_AUDIT_FILE_BYTES)
    if opened is None:
        return not manifest_path.exists() and not manifest_path.is_symlink()
    fd, _ = opened
    try:
        with os.fdopen(fd, "rb") as fh:
            raw = fh.read(_MAX_AUDIT_FILE_BYTES + 1)
    except OSError:
        return False
    if len(raw) > _MAX_AUDIT_FILE_BYTES:
        return False
    _, _, clean = pr06_storage.parse_manifest(raw)
    return clean


def _sandbox_dir() -> Path:
    return Path(__file__).resolve().parent.parent / "sandbox"


def stage_isolated_pr06_fix_bundle(stage_root: Path, *, submission_source: str) -> Path:
    """Export verified zero-leakage PR-06 starter runtime, overlay `storage_engine.py`, and add guest runner."""
    _mkdir_chmod(stage_root, 0o755)
    pr06_starter.export_starter_repo(stage_root)
    pr06_starter.verify_zero_leakage(stage_root)

    for rel_file in _PR06_STARTER_PRUNE_FILES:
        target = stage_root / rel_file
        if target.exists():
            target.unlink()
    for rel_dir in _PR06_STARTER_PRUNE_DIRS:
        target_dir = stage_root / rel_dir
        if target_dir.is_dir():
            shutil.rmtree(target_dir)

    engine_path = stage_root / "storage_engine.py"
    engine_path.write_text(submission_source, encoding="utf-8")
    engine_path.chmod(0o644)

    common_dst = stage_root / "guest_common.py"
    shutil.copyfile(_sandbox_dir() / "guest_common.py", common_dst)
    common_dst.chmod(0o644)

    runner_dst = stage_root / "guest_pr06_runner.py"
    shutil.copyfile(_sandbox_dir() / "guest_pr06_runner.py", runner_dst)
    runner_dst.chmod(0o644)

    for item in stage_root.rglob("*"):
        if item.is_dir():
            item.chmod(0o755)
        elif item.is_file():
            item.chmod(0o644)
    return stage_root


def build_isolated_pr06_container_args(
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
    """Build hardened OCI arguments for a PR-06 Track A out-of-container guest instance."""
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
            "/work/guest_pr06_runner.py",
            "--work-dir",
            "/work",
            "--data-dir",
            "/data",
            "--uds-dir",
            _CONTAINER_UDS_DIR,
        ]
    )
    return args


class _HostPr06DeviceServer:
    """Single-connection loopback RPC server owning FaultInjectingStorageDevice and host file I/O."""

    def __init__(
        self,
        data_dir: Path,
        *,
        prior_known_files: set[str] | None = None,
    ) -> None:
        self.device = pr06_workload.FaultInjectingStorageDevice(data_dir)
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self.crash_event = threading.Event()
        self.crash_fired = False
        self.protocol_error = False
        self._rpc_calls = 0
        self._next_fd_id = 1
        self._handles: dict[int, pr06_device.TrackedFile] = {}
        self._bg_depth = 0
        self._excl_depth = 0
        self._measure_depth = 0
        self._host_get_depth = 0
        self.known_files: set[str] = set(prior_known_files) if prior_known_files else set()
        self._client: socket.socket | None = None

        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        srv.settimeout(0.2)
        self._srv = srv
        self.port = int(srv.getsockname()[1])
        self._thread = threading.Thread(target=self._serve_single_client, name="pr06-device-rpc", daemon=True)
        self._thread.start()

    def _meta_locked(self) -> dict[str, Any]:
        return {
            "fg_ms": self.device.fg_ms,
            "bg_ms": self.device.bg_ms,
            "now_ms": self.device.now_ms,
            "total_bytes_written": self.device.total_bytes_written,
            "total_bytes_read": self.device.total_bytes_read,
            "open_fds": self.device.open_fds,
            "peak_open_fds": self.device.peak_open_fds,
            "leaked_fds": self.device.leaked_fds,
            "max_tables_probed_per_get": self.device.max_tables_probed_per_get,
        }

    def _reply_ok_locked(self, **extra: Any) -> dict[str, Any]:
        return {"ok": True, **extra, "meta": self._meta_locked()}

    def _reply_err_locked(self, error_type: str, message: str) -> dict[str, Any]:
        return {"ok": False, "error_type": error_type, "message": message[:512], "meta": self._meta_locked()}

    def _protocol_fail_locked(self, message: str) -> tuple[dict[str, Any], bool]:
        self.protocol_error = True
        return self._reply_err_locked("ProtocolError", message), True

    def _get_handle_locked(self, req: Mapping[str, Any]) -> pr06_device.TrackedFile | None:
        fd_id = req.get("fd_id")
        if not _is_strict_int(fd_id):
            return None
        return self._handles.get(int(fd_id))

    def _check_existing_host_file_locked(self, dir_fd: int, name: str) -> str | None:
        try:
            st = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
        except FileNotFoundError:
            return None
        except OSError:
            return f"Unable to stat {name!r}."
        if not stat.S_ISREG(st.st_mode):
            return f"Refusing non-regular file {name!r}."
        if st.st_nlink != 1:
            return f"Refusing hardlinked file {name!r}."
        if st.st_uid != os.getuid():
            return f"Refusing foreign-owned file {name!r}."
        return None

    def _open_host_tracked_file_locked(
        self,
        name: str,
        mode: Literal["rb", "wb", "ab", "r+b"],
    ) -> tuple[pr06_device.TrackedFile | None, str | None]:
        dir_fd = _open_dir_nofollow(self.device.data_dir)
        if dir_fd is None:
            return None, "Data directory is invalid or a symlink."
        fd: int | None = None
        try:
            if mode in {"ab", "r+b"} and name not in self.known_files:
                try:
                    os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
                except FileNotFoundError:
                    pass
                else:
                    return None, f"Refusing write open of untracked file {name!r}."
            flag_map = {
                "rb": os.O_RDONLY,
                "wb": os.O_WRONLY | os.O_CREAT,
                "ab": os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                "r+b": os.O_RDWR,
            }
            flags = flag_map[mode] | os.O_NOFOLLOW | os.O_NONBLOCK
            try:
                fd = os.open(name, flags, 0o644, dir_fd=dir_fd)
            except FileNotFoundError:
                raise
            except OSError:
                return None, f"Refusing unsafe open of {name!r}."
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_uid != os.getuid():
                return None, f"Refusing non-regular, hardlinked, or foreign-owned file {name!r}."
            if mode == "wb":
                os.ftruncate(fd, 0)
            handle = os.fdopen(fd, mode)
            fd = None
            self.device._charge_ms(pr06_device.OPEN_FILE_MS)
            tracked = self.device._wrap_handle(name, self.device.data_dir / name, handle, mode)
            self.device._open_handles.add(tracked)
            self.device._peak_open_fds = max(self.device._peak_open_fds, len(self.device._open_handles))
            return tracked, None
        finally:
            if fd is not None:
                with contextlib.suppress(OSError):
                    os.close(fd)
            with contextlib.suppress(OSError):
                os.close(dir_fd)

    def _handle_open_file_locked(self, req: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
        name = _validate_filename(req.get("name"))
        mode = req.get("mode")
        if name is None or not isinstance(mode, str) or mode not in _VALID_OPEN_MODES:
            return self._protocol_fail_locked("Invalid open_file arguments.")
        if len(self._handles) >= _MAX_PR06_OPEN_FDS_HARD:
            return self._protocol_fail_locked("Open FD hard ceiling exceeded.")
        tracked, proto_err = self._open_host_tracked_file_locked(
            name,
            cast(Literal["rb", "wb", "ab", "r+b"], mode),
        )
        if proto_err is not None or tracked is None:
            return self._protocol_fail_locked(proto_err or "Unsafe open_file rejected.")
        if (
            self.device._fault is not None
            and self.device._fault.kind == "mid_compaction_commit"
            and self.device._is_staging_table(name)
        ):
            self.device._fault_armed_for_commit = True
        if mode != "rb":
            self.known_files.add(name)
        fd_id = self._next_fd_id
        self._next_fd_id += 1
        self._handles[fd_id] = tracked
        return self._reply_ok_locked(fd_id=fd_id), False

    def _op_file_read_locked(
        self, tracked: pr06_device.TrackedFile, req: Mapping[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        size = req.get("size")
        if not _is_strict_int(size) or not (1 <= size <= _MAX_PR06_IO_CHUNK_BYTES):
            return self._protocol_fail_locked("Invalid file_read size.")
        data = tracked.read(size)
        return self._reply_ok_locked(data_b64=base64.b64encode(data).decode("ascii")), False

    def _op_file_readline_locked(
        self, tracked: pr06_device.TrackedFile, _req: Mapping[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        data = tracked.readline()
        if len(data) > _MAX_PR06_IO_CHUNK_BYTES:
            return self._protocol_fail_locked("readline exceeded chunk limit.")
        return self._reply_ok_locked(data_b64=base64.b64encode(data).decode("ascii")), False

    def _op_file_write_locked(
        self, tracked: pr06_device.TrackedFile, req: Mapping[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        raw = _decode_strict_b64(req.get("data_b64"), max_bytes=_MAX_PR06_IO_CHUNK_BYTES)
        if raw is None:
            return self._protocol_fail_locked("Invalid file_write payload.")
        if self.device.total_bytes_written + len(raw) > _MAX_PR06_TOTAL_WRITTEN_BYTES:
            return self._protocol_fail_locked("Total byte write quota exceeded.")
        if tracked.tell() + len(raw) > _MAX_PR06_SINGLE_FILE_BYTES:
            return self._protocol_fail_locked("Single file size quota exceeded.")
        return self._reply_ok_locked(written=tracked.write(raw)), False

    def _op_file_seek_locked(
        self, tracked: pr06_device.TrackedFile, req: Mapping[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        offset = req.get("offset")
        whence = req.get("whence")
        if not _is_strict_int(offset) or not _is_strict_int(whence) or whence not in _VALID_WHENCE:
            return self._protocol_fail_locked("Invalid file_seek arguments.")
        return self._reply_ok_locked(pos=tracked.seek(offset, whence)), False

    def _op_file_truncate_locked(
        self, tracked: pr06_device.TrackedFile, req: Mapping[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        size = req.get("size")
        if size is not None and (not _is_strict_int(size) or not (0 <= size <= _MAX_PR06_SINGLE_FILE_BYTES)):
            return self._protocol_fail_locked("Invalid file_truncate size.")
        return self._reply_ok_locked(pos=tracked.truncate(size)), False

    def _op_file_sync_locked(
        self, tracked: pr06_device.TrackedFile, req: Mapping[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        wal = req.get("wal")
        if not isinstance(wal, bool):
            return self._protocol_fail_locked("Invalid file_sync wal flag.")
        tracked.sync(wal=wal)
        return self._reply_ok_locked(), False

    def _op_file_close_locked(
        self, tracked: pr06_device.TrackedFile, req: Mapping[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        self._handles.pop(int(req["fd_id"]), None)
        tracked.close()
        return self._reply_ok_locked(), False

    def _handle_file_io_locked(self, op: str, req: Mapping[str, Any]) -> tuple[dict[str, Any], bool] | None:
        handlers = {
            "file_read": self._op_file_read_locked,
            "file_readline": self._op_file_readline_locked,
            "file_write": self._op_file_write_locked,
            "file_seek": self._op_file_seek_locked,
            "file_tell": lambda t, _r: (self._reply_ok_locked(pos=t.tell()), False),
            "file_truncate": self._op_file_truncate_locked,
            "file_flush": lambda t, _r: (t.flush() or self._reply_ok_locked(), False),
            "file_sync": self._op_file_sync_locked,
            "file_close": self._op_file_close_locked,
        }
        handler = handlers.get(op)
        if handler is None:
            return None
        tracked = self._get_handle_locked(req)
        if tracked is None:
            return self._protocol_fail_locked(f"Invalid fd_id for {op}.")
        return handler(tracked, req)

    def _op_atomic_rename_locked(self, req: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
        src = _validate_filename(req.get("src_name"))
        dst = _validate_filename(req.get("dst_name"))
        if src is None or dst is None:
            return self._protocol_fail_locked("Invalid atomic_rename arguments.")
        if src not in self.known_files:
            return self._protocol_fail_locked(f"Rename source {src!r} was not created through StorageDevice.")
        dir_fd = _open_dir_nofollow(self.device.data_dir)
        if dir_fd is None:
            return self._protocol_fail_locked("Data directory is invalid or a symlink.")
        try:
            src_err = self._check_existing_host_file_locked(dir_fd, src)
            dst_err = self._check_existing_host_file_locked(dir_fd, dst)
        finally:
            with contextlib.suppress(OSError):
                os.close(dir_fd)
        if src_err is not None or dst_err is not None:
            return self._protocol_fail_locked(src_err or dst_err or "Unsafe atomic_rename target.")
        self.device.atomic_rename(src, dst)
        self.known_files.add(dst)
        self.known_files.discard(src)
        return self._reply_ok_locked(), False

    def _op_named_fs_locked(self, op: str, req: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
        name = _validate_filename(req.get("name"))
        if name is None:
            return self._protocol_fail_locked(f"Invalid {op} argument.")
        if op == "unlink":
            self.device.unlink(name)
            return self._reply_ok_locked(), False
        if op == "exists":
            return self._reply_ok_locked(exists=self.device.exists(name)), False
        return self._reply_ok_locked(size=self.device.file_size(name)), False

    def _handle_fs_meta_locked(self, op: str, req: Mapping[str, Any]) -> tuple[dict[str, Any], bool] | None:
        result: tuple[dict[str, Any], bool] | None = None
        if op == "atomic_rename":
            result = self._op_atomic_rename_locked(req)
        elif op in {"unlink", "exists", "file_size"}:
            result = self._op_named_fs_locked(op, req)
        elif op == "sync_dir":
            self.device.sync_dir()
            result = (self._reply_ok_locked(), False)
        elif op == "list_files":
            result = (self._reply_ok_locked(files=list(self.device.list_files())), False)
        elif op == "meta_query":
            result = (self._reply_ok_locked(), False)
        return result

    def _toggle_bg_locked(self, *, enter: bool) -> tuple[dict[str, Any], bool]:
        if enter:
            if self._bg_depth == 0:
                self.device._bg_ms = max(self.device._bg_ms, self.device._fg_ms)
            self._bg_depth += 1
            self.device._bg_depth += 1
            return self._reply_ok_locked(), False
        if self._bg_depth <= 0:
            return self._protocol_fail_locked("exit_background_io underflow.")
        self._bg_depth -= 1
        self.device._bg_depth -= 1
        return self._reply_ok_locked(), False

    def _toggle_excl_locked(self, *, enter: bool) -> tuple[dict[str, Any], bool]:
        if enter:
            self._excl_depth += 1
            self.device._exclusive_depth += 1
            return self._reply_ok_locked(), False
        if self._excl_depth <= 0:
            return self._protocol_fail_locked("exit_exclusive_io_lock underflow.")
        self._excl_depth -= 1
        self.device._exclusive_depth -= 1
        return self._reply_ok_locked(), False

    def _toggle_measure_locked(self, *, enter: bool) -> tuple[dict[str, Any], bool]:
        if enter:
            if not self.device._in_get:
                self.device._in_get = True
                self.device._current_get_tables = set()
            self._measure_depth += 1
            return self._reply_ok_locked(), False
        if self._measure_depth <= 0:
            return self._protocol_fail_locked("exit_measure_get underflow.")
        self._measure_depth -= 1
        if self._measure_depth == 0 and self._host_get_depth == 0:
            self.device._in_get = False
            probed = len(self.device._current_get_tables)
            self.device._max_tables_probed_per_get = max(self.device._max_tables_probed_per_get, probed)
            self.device._current_get_tables = set()
        return self._reply_ok_locked(), False

    def _handle_context_op_locked(self, op: str) -> tuple[dict[str, Any], bool] | None:
        handlers = {
            "enter_background_io": lambda: self._toggle_bg_locked(enter=True),
            "exit_background_io": lambda: self._toggle_bg_locked(enter=False),
            "enter_exclusive_io_lock": lambda: self._toggle_excl_locked(enter=True),
            "exit_exclusive_io_lock": lambda: self._toggle_excl_locked(enter=False),
            "enter_measure_get": lambda: self._toggle_measure_locked(enter=True),
            "exit_measure_get": lambda: self._toggle_measure_locked(enter=False),
        }
        handler = handlers.get(op)
        return handler() if handler is not None else None

    @contextlib.contextmanager
    def measure_get_host(self) -> Any:
        """Guarantee table-probe accounting around every workload `get` even if guest omits `measure_get()`."""
        with self._lock:
            if not self.device._in_get:
                self.device._in_get = True
                self.device._current_get_tables = set()
            self._host_get_depth += 1
        try:
            yield
        finally:
            with self._lock:
                self._host_get_depth -= 1
                if self._host_get_depth == 0 and self._measure_depth == 0:
                    self.device._in_get = False
                    probed = len(self.device._current_get_tables)
                    self.device._max_tables_probed_per_get = max(self.device._max_tables_probed_per_get, probed)
                    self.device._current_get_tables = set()

    def _dispatch_device_op_locked(self, op: str, req: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
        if op == "open_file":
            return self._handle_open_file_locked(req)
        res = (
            self._handle_file_io_locked(op, req)
            or self._handle_fs_meta_locked(op, req)
            or self._handle_context_op_locked(op)
        )
        return res if res is not None else self._protocol_fail_locked(f"Unsupported device RPC op: {op!r}")

    def _dispatch_rpc_locked(self, req: Any) -> tuple[dict[str, Any], bool]:
        if not isinstance(req, dict):
            return self._protocol_fail_locked("Non-object device RPC frame.")
        self._rpc_calls += 1
        op = req.get("op")
        if self._rpc_calls > _MAX_PR06_DEVICE_RPC_CALLS or not isinstance(op, str):
            return self._protocol_fail_locked("Device RPC limit exceeded or missing op.")
        if self.crash_fired:
            return self._reply_err_locked("device_interrupted", "Storage device interrupted."), True
        try:
            return self._dispatch_device_op_locked(op, req)
        except pr06_workload.SimulatedCrashError:
            self.crash_fired = True
            self.crash_event.set()
            return self._reply_err_locked("device_interrupted", "Storage device interrupted."), True
        except (FileNotFoundError, PermissionError, ValueError, OSError) as exc:
            return self._reply_err_locked(type(exc).__name__, str(exc)), False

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
                    raw_line = _read_bounded_line(client, max_bytes=_MAX_PR06_RPC_LINE_BYTES, timeout=0.2, buf=buf)
                except TimeoutError:
                    continue
                if raw_line is None:
                    break
                stripped = raw_line.strip()
                if not stripped:
                    continue
                payload = json.loads(stripped.decode("utf-8"))
                with self._lock:
                    reply, should_stop = self._dispatch_rpc_locked(payload)
                client.sendall((json.dumps(reply, separators=(",", ":")) + "\n").encode("utf-8"))
                if should_stop:
                    break
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            with self._lock:
                self.protocol_error = True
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
        with self._lock:
            self.device.force_close_all()
            self._handles.clear()


class _WorkloadInterruptedError(RuntimeError):
    """Raised when a guest command aborts due to simulated crash, timeout, cancel, or EOF."""


class _GuestProtocolViolationError(ValueError):
    """Raised when a guest violates the PR-06 workload.sock wire protocol."""


class _HostPr06WorkloadDriver:
    """Single-connection loopback server sending verified workload commands to the guest."""

    def __init__(self, *, device_server: _HostPr06DeviceServer) -> None:
        self._device_server = device_server
        self._buf = bytearray()
        self._client: socket.socket | None = None
        self._calls = 0
        self.implementation = "StorageEngine"
        self.run_error: str | None = None
        self.protocol_error = False

        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        srv.settimeout(0.2)
        self._srv = srv
        self.port = int(srv.getsockname()[1])

    def _validate_hello(
        self, hello: dict[str, Any] | None, *, deadline: float, cancel_event: threading.Event | None
    ) -> tuple[bool, bool, bool]:
        if hello is None:
            return False, time.monotonic() >= deadline, bool(cancel_event is not None and cancel_event.is_set())
        if hello.get("op") == "run_error":
            self.run_error = str(hello.get("error") or "Guest execution failed.")[:512]
            return False, False, False
        if hello.get("op") != "hello" or hello.get("protocol") != PR06_GUEST_PROTOCOL:
            self.protocol_error = True
            return False, False, False
        impl_raw = hello.get("implementation")
        if isinstance(impl_raw, str) and impl_raw.strip():
            self.implementation = impl_raw[:128]
        return True, False, False

    def accept_and_hello(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes],
        cancel_event: threading.Event | None,
    ) -> tuple[bool, bool, bool]:
        """Accept guest connection and validate its initial hello frame. Returns `(ok, timed_out, cancelled)`."""
        client: socket.socket | None = None
        while client is None:
            if cancel_event is not None and cancel_event.is_set():
                return False, False, True
            if self._device_server.protocol_error:
                self.protocol_error = True
                return False, False, False
            if proc.poll() is not None:
                return False, False, False
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return False, True, False
            self._srv.settimeout(min(0.1, remaining))
            try:
                client, _ = self._srv.accept()
            except TimeoutError:
                continue
            except OSError:
                return False, False, False

        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._client = client
        with contextlib.suppress(OSError):
            self._srv.close()
        hello = self._read_frame(deadline=deadline, proc=proc, cancel_event=cancel_event)
        return self._validate_hello(hello, deadline=deadline, cancel_event=cancel_event)

    def _should_abort_read(self, *, deadline: float, cancel_event: threading.Event | None) -> bool:
        if cancel_event is not None and cancel_event.is_set():
            return True
        if self._device_server.crash_event.is_set():
            return True
        if self._device_server.protocol_error:
            self.protocol_error = True
            return True
        return time.monotonic() >= deadline

    def _parse_frame_bytes(self, stripped: bytes) -> dict[str, Any] | None:
        try:
            parsed = json.loads(stripped.decode("utf-8"))
        except UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self.protocol_error = True
            return None
        if not isinstance(parsed, dict):
            self.protocol_error = True
            return None
        return parsed

    def _read_frame(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes],
        cancel_event: threading.Event | None,
    ) -> dict[str, Any] | None:
        assert self._client is not None
        while not self._should_abort_read(deadline=deadline, cancel_event=cancel_event):
            remaining = deadline - time.monotonic()
            try:
                raw = _read_bounded_line(
                    self._client,
                    max_bytes=_MAX_PR06_RPC_LINE_BYTES,
                    timeout=min(0.1, max(0.01, remaining)),
                    buf=self._buf,
                )
            except TimeoutError:
                if proc.poll() is not None and not self._buf:
                    return None
                continue
            except _LineTooLongError:
                self.protocol_error = True
                return None
            except OSError:
                return None
            if raw is None:
                return None
            stripped = raw.strip()
            if stripped:
                return self._parse_frame_bytes(stripped)
        return None

    def call(
        self,
        payload: dict[str, Any],
        *,
        deadline: float,
        proc: subprocess.Popen[bytes],
        cancel_event: threading.Event | None,
    ) -> dict[str, Any]:
        self._calls += 1
        if self._calls > _MAX_PR06_WORKLOAD_RPC_CALLS:
            self.protocol_error = True
            raise _GuestProtocolViolationError("Workload RPC count exceeded.")
        if self._client is None:
            raise _WorkloadInterruptedError("Workload socket not connected.")
        wire = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        try:
            self._client.sendall(wire)
        except OSError as exc:
            raise _WorkloadInterruptedError("Workload socket closed during send.") from exc
        reply = self._read_frame(deadline=deadline, proc=proc, cancel_event=cancel_event)
        if reply is None:
            if self.protocol_error:
                raise _GuestProtocolViolationError("Malformed or oversized workload reply.")
            raise _WorkloadInterruptedError("Workload reply interrupted.")
        if not isinstance(reply.get("ok"), bool):
            self.protocol_error = True
            raise _GuestProtocolViolationError("Workload reply missing boolean ok field.")
        if reply.get("error_type") == "device_interrupted":
            raise _WorkloadInterruptedError("Storage device interrupted.")
        return reply

    def send_finish(self) -> bool:
        if self._client is None:
            return False
        try:
            self._client.sendall(b'{"op":"finish"}\n')
            raw = _read_bounded_line(self._client, max_bytes=_MAX_PR06_RPC_LINE_BYTES, timeout=1.0, buf=self._buf)
        except OSError, _LineTooLongError:
            return False
        if not raw:
            return False
        try:
            reply = json.loads(raw.decode("utf-8"))
        except UnicodeDecodeError, json.JSONDecodeError:
            return False
        return isinstance(reply, dict) and reply.get("ok") is True

    def close(self) -> None:
        close_uds_endpoints(self._srv, self._client)


class _RemoteEngineProxy:
    """Host-side typed wrapper translating workload commands into validated workload.sock RPCs."""

    def __init__(
        self,
        *,
        driver: _HostPr06WorkloadDriver,
        device_server: _HostPr06DeviceServer,
        deadline: float,
        proc: subprocess.Popen[bytes],
        cancel_event: threading.Event | None,
    ) -> None:
        self._driver = driver
        self._dev_srv = device_server
        self._deadline = deadline
        self._proc = proc
        self._cancel_event = cancel_event
        self.is_open = False
        self.recovery_clean = False
        self.seq_no = 0
        self.has_pending_compaction = False

    def _call(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._driver.call(
            payload,
            deadline=self._deadline,
            proc=self._proc,
            cancel_event=self._cancel_event,
        )

    def _require_bool(self, reply: Mapping[str, Any], field: str) -> bool:
        val = reply.get(field)
        if not isinstance(val, bool):
            self._driver.protocol_error = True
            raise _GuestProtocolViolationError(f"Expected bool for {field!r}.")
        return val

    def _require_int(self, reply: Mapping[str, Any], field: str) -> int:
        val = reply.get(field)
        if not _is_strict_int(val):
            self._driver.protocol_error = True
            raise _GuestProtocolViolationError(f"Expected int for {field!r}.")
        return int(val)

    def open(self) -> None:
        reply = self._call({"op": "open"})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "open failed")))
        self.is_open = self._require_bool(reply, "is_open")
        self.recovery_clean = self._require_bool(reply, "recovery_clean")
        self.seq_no = self._require_int(reply, "seq_no")
        self.has_pending_compaction = self._require_bool(reply, "has_pending_compaction")

    def close(self) -> None:
        reply = self._call({"op": "close"})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "close failed")))
        self.is_open = self._require_bool(reply, "is_open")

    def put(self, key: str, value: bytes) -> tuple[int, int]:
        start = self._dev_srv.device.fg_ms
        reply = self._call({"op": "put", "key": key, "value_b64": base64.b64encode(value).decode("ascii")})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "put failed")))
        seq = self._require_int(reply, "seq_no")
        self.has_pending_compaction = self._require_bool(reply, "has_pending_compaction")
        self.seq_no = max(self.seq_no, seq)
        return seq, int((self._dev_srv.device.fg_ms - start) > pr06_workload.FOREGROUND_STALL_THRESHOLD_MS)

    def delete(self, key: str) -> tuple[int, int]:
        start = self._dev_srv.device.fg_ms
        reply = self._call({"op": "delete", "key": key})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "delete failed")))
        seq = self._require_int(reply, "seq_no")
        self.has_pending_compaction = self._require_bool(reply, "has_pending_compaction")
        self.seq_no = max(self.seq_no, seq)
        return seq, int((self._dev_srv.device.fg_ms - start) > pr06_workload.FOREGROUND_STALL_THRESHOLD_MS)

    def get(self, key: str, *, snapshot_handle: int | None = None) -> tuple[bytes | None, int]:
        start = self._dev_srv.device.fg_ms
        with self._dev_srv.measure_get_host():
            reply = self._call({"op": "get", "key": key, "snapshot_handle": snapshot_handle})
        if not reply["ok"]:
            raise pr06_device.StorageRecoveryError(str(reply.get("message", "get failed")))
        found = self._require_bool(reply, "found")
        if not found:
            if reply.get("value_b64") is not None:
                self._driver.protocol_error = True
                raise _GuestProtocolViolationError("Non-null value_b64 when found=False.")
            val: bytes | None = None
        else:
            decoded = _decode_strict_b64(reply.get("value_b64"), max_bytes=_MAX_PR06_VALUE_BYTES)
            if decoded is None:
                self._driver.protocol_error = True
                raise _GuestProtocolViolationError("Invalid value_b64 in get reply.")
            val = decoded
        return val, int((self._dev_srv.device.fg_ms - start) > pr06_workload.FOREGROUND_STALL_THRESHOLD_MS)

    def open_snapshot(self) -> int:
        reply = self._call({"op": "open_snapshot"})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "open_snapshot failed")))
        handle = self._require_int(reply, "snapshot_handle")
        _ = self._require_int(reply, "seq_no")
        if handle < 1:
            self._driver.protocol_error = True
            raise _GuestProtocolViolationError("Invalid snapshot handle.")
        return handle

    def close_snapshot(self, handle: int) -> None:
        reply = self._call({"op": "close_snapshot", "snapshot_handle": handle})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "close_snapshot failed")))

    def flush(self) -> None:
        reply = self._call({"op": "flush"})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "flush failed")))
        self.has_pending_compaction = self._require_bool(reply, "has_pending_compaction")

    def start_compaction(self, *, full: bool = False, flush_memtable: bool = True) -> bool:
        reply = self._call({"op": "start_compaction", "full": full, "flush_memtable": flush_memtable})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "start_compaction failed")))
        started = self._require_bool(reply, "started")
        self.has_pending_compaction = self._require_bool(reply, "has_pending_compaction")
        return started

    def step_compaction(self, max_runs: int = 1) -> bool:
        reply = self._call({"op": "step_compaction", "max_runs": max_runs})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "step_compaction failed")))
        more = self._require_bool(reply, "more")
        self.has_pending_compaction = self._require_bool(reply, "has_pending_compaction")
        return more

    def compact(self, *, full: bool = False) -> None:
        reply = self._call({"op": "compact", "full": full})
        if not reply["ok"]:
            raise RuntimeError(str(reply.get("message", "compact failed")))
        self.has_pending_compaction = self._require_bool(reply, "has_pending_compaction")


@dataclass(slots=True)
class _PhaseStats:
    bytes_written: int = 0
    peak_fds: int = 0
    leaked_fds: int = 0
    max_probes: int = 0
    elapsed_ms: float = 0.0
    stalled_ops: int = 0
    ingested_bytes: int = 0


@dataclass
class _Pr06ScheduleOutcome:
    schedule_name: str
    implementation: str = "StorageEngine"
    telemetry: pr06_workload.ObservableTelemetry | None = None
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


def _capture_stats(device: pr06_workload.FaultInjectingStorageDevice, stats: _PhaseStats) -> None:
    stats.bytes_written = device.total_bytes_written
    stats.peak_fds = device.peak_open_fds
    stats.leaked_fds = device.leaked_fds
    stats.max_probes = device.max_tables_probed_per_get
    stats.elapsed_ms = device.now_ms


@dataclass
class _PhaseContainerResult:
    session: _GuestContainerSession
    implementation: str
    protocol_error: bool
    run_error: str | None
    timed_out: bool
    cancelled: bool
    crash_fired: bool
    fired_fault_kinds: tuple[str, ...]
    known_files: set[str]
    stats: _PhaseStats
    finished_cleanly: bool = False


def _drive_phase_body(
    *,
    wl_drv: _HostPr06WorkloadDriver,
    dev_srv: _HostPr06DeviceServer,
    deadline: float,
    proc: subprocess.Popen[bytes],
    cancel_event: threading.Event | None,
    force_kill: bool,
    body_fn: Any,
    stats: _PhaseStats,
) -> tuple[bool, bool, bool]:
    timed_out = False
    cancelled = False
    body_completed = False
    finish_acked = False
    proxy = _RemoteEngineProxy(
        driver=wl_drv,
        device_server=dev_srv,
        deadline=deadline,
        proc=proc,
        cancel_event=cancel_event,
    )
    try:
        body_fn(proxy, dev_srv.device, stats)
        body_completed = True
        if not force_kill and not dev_srv.crash_fired and not wl_drv.protocol_error:
            finish_acked = wl_drv.send_finish()
    except _GuestProtocolViolationError:
        wl_drv.protocol_error = True
    except _WorkloadInterruptedError:
        if not dev_srv.crash_fired:
            if cancel_event is not None and cancel_event.is_set():
                cancelled = True
            elif time.monotonic() >= deadline:
                timed_out = True
    except Exception as exc:
        wl_drv.run_error = f"{type(exc).__name__}: {exc}"[:512]
    finally:
        _capture_stats(dev_srv.device, stats)
    finished_cleanly = (body_completed or dev_srv.crash_fired) and (force_kill or dev_srv.crash_fired or finish_acked)
    return timed_out, cancelled, finished_cleanly


def _run_pr06_phase(
    *,
    container_name: str,
    work_dir: Path,
    data_dir: Path,
    ctl_dir: Path,
    prior_known_files: set[str] | None,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
    force_kill: bool,
    body_fn: Any,
) -> _PhaseContainerResult:
    dev_srv = _HostPr06DeviceServer(data_dir, prior_known_files=prior_known_files)
    wl_drv = _HostPr06WorkloadDriver(device_server=dev_srv)
    endpoints = (
        (_DEVICE_SOCK_NAME, "127.0.0.1", dev_srv.port, None),
        (_WORKLOAD_SOCK_NAME, "127.0.0.1", wl_drv.port, None),
    )
    session: _GuestContainerSession | None = None
    stats = _PhaseStats()
    try:
        with _managed_uds_relays_in_tempdir(
            endpoints=endpoints, ctl_dir=ctl_dir, selinux_enforcing=selinux_enforcing
        ) as sock_dir:
            cmd = build_isolated_pr06_container_args(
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
            hello_ok, timed_out, cancelled = wl_drv.accept_and_hello(
                deadline=deadline, proc=session.proc, cancel_event=cancel_event
            )
            finished_cleanly = False
            if hello_ok:
                timed_out, cancelled, finished_cleanly = _drive_phase_body(
                    wl_drv=wl_drv,
                    dev_srv=dev_srv,
                    deadline=deadline,
                    proc=session.proc,
                    cancel_event=cancel_event,
                    force_kill=force_kill,
                    body_fn=body_fn,
                    stats=stats,
                )
            else:
                _capture_stats(dev_srv.device, stats)

            should_kill = (
                force_kill
                or timed_out
                or cancelled
                or dev_srv.crash_fired
                or wl_drv.protocol_error
                or not finished_cleanly
            )
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=should_kill,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )
            return _PhaseContainerResult(
                session=session,
                implementation=wl_drv.implementation,
                protocol_error=dev_srv.protocol_error or wl_drv.protocol_error,
                run_error=wl_drv.run_error,
                timed_out=timed_out,
                cancelled=cancelled,
                crash_fired=dev_srv.crash_fired,
                fired_fault_kinds=dev_srv.device.fired_fault_kinds,
                known_files=set(dev_srv.known_files),
                stats=stats,
                finished_cleanly=finished_cleanly,
            )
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
        wl_drv.close()
        dev_srv.close()


def _check_phase_error(
    schedule_name: str,
    phase: _PhaseContainerResult,
    *,
    image: str,
    containers: tuple[str, ...],
    prev_tails: Sequence[tuple[str, bool]] = (),
    prev_cleanup_failed: bool = False,
    force_kill: bool = False,
) -> _Pr06ScheduleOutcome | None:
    session = phase.session
    image_missing = _is_missing_local_image_error(session.stderr_tail, exit_code=session.exit_code)
    incomplete = not phase.finished_cleanly or (not force_kill and not phase.crash_fired and session.exit_code != 0)
    has_failure = (
        phase.timed_out or phase.cancelled or phase.protocol_error or image_missing or phase.run_error or incomplete
    )
    if not has_failure:
        return None
    merged_tail, merged_trunc = _merge_named_stderr_tails(
        [*prev_tails, (session.stderr_tail, session.stderr_truncated)]
    )
    if image_missing:
        err: str | None = _missing_image_message(image)
    elif phase.timed_out or phase.cancelled:
        err = None
    elif phase.protocol_error:
        err = "PR-06 guest violated storage RPC wire protocol."
    elif phase.run_error:
        err = phase.run_error
    else:
        err = _extract_prefixed_error(
            session.stderr_tail,
            prefix=PR06_ERROR_PREFIX,
            default_msg=f"PR-06 guest container failed (exit {session.exit_code}).",
        )
    return _Pr06ScheduleOutcome(
        schedule_name=schedule_name,
        implementation=phase.implementation,
        timed_out=phase.timed_out,
        cancelled=phase.cancelled,
        protocol_error=phase.protocol_error and not phase.timed_out and not phase.cancelled and not image_missing,
        error=err,
        stderr_tail=merged_tail,
        stderr_truncated=merged_trunc,
        cleanup_failed=prev_cleanup_failed or session.cleanup_failed,
        image_missing=image_missing,
        exit_code=session.exit_code,
        containers=containers,
    )


def _check_host_data_dir_integrity(
    data_dir: Path,
    known_files: set[str],
) -> tuple[HostDataDirAudit, bool]:
    audit = audit_data_dir(data_dir)
    unexpected = set(audit.entry_names) - known_files
    tampered = bool(audit.unsafe_entries or unexpected)
    return audit, tampered


def _verify_snapshot_sample_remote(
    proxy: _RemoteEngineProxy,
    snap_handle: int,
    truth_at_snap: Mapping[str, bytes | None],
    sample_keys: Sequence[str],
) -> tuple[int, int, int]:
    mismatches = 0
    corrupted = 0
    stalled = 0
    for key in sample_keys:
        try:
            got, stall = proxy.get(key, snapshot_handle=snap_handle)
            stalled += stall
            if got != truth_at_snap.get(key):
                mismatches += 1
        except pr06_device.StorageRecoveryError:
            corrupted += 1
    return mismatches, corrupted, stalled


def _verify_latest_map_remote(
    proxy: _RemoteEngineProxy,
    truth: Mapping[str, bytes | None],
) -> tuple[int, int, int, int]:
    resurrected = 0
    latest_mismatches = 0
    corrupted = 0
    stalled = 0
    for key, expected in truth.items():
        try:
            got, stall = proxy.get(key)
            stalled += stall
            if expected is None and got is not None:
                resurrected += 1
            elif expected is not None and got != expected:
                latest_mismatches += 1
        except pr06_device.StorageRecoveryError:
            corrupted += 1
    return resurrected, latest_mismatches, corrupted, stalled


def _build_schedule_outcome(
    *,
    schedule_name: str,
    implementation: str,
    telemetry: pr06_workload.ObservableTelemetry,
    tampered: bool,
    bypassed: bool,
    phases: Sequence[_PhaseContainerResult],
    containers: tuple[str, ...],
) -> _Pr06ScheduleOutcome:
    checks = pr06_grader.invariants(telemetry)
    if bypassed or tampered:
        checks["ExecutionIntegrity"] = False
    merged_tail, merged_trunc = _merge_named_stderr_tails(
        [(p.session.stderr_tail, p.session.stderr_truncated) for p in phases]
    )
    return _Pr06ScheduleOutcome(
        schedule_name=schedule_name,
        implementation=implementation,
        telemetry=telemetry,
        invariants=checks,
        passed=all(checks.values()) and not bypassed and not tampered,
        fault_injection_bypassed=bypassed,
        protocol_error=tampered,
        error="PR-06 guest tampered with /data outside device.sock." if tampered else None,
        stderr_tail=merged_tail,
        stderr_truncated=merged_trunc,
        cleanup_failed=any(p.session.cleanup_failed for p in phases),
        exit_code=phases[-1].session.exit_code,
        containers=containers,
    )


def _visible_phase1_work(
    proxy: _RemoteEngineProxy,
    seed_config: pr06_workload.ScheduleSeedConfig,
    rng: Any,
    truth: dict[str, bytes | None],
    stats: _PhaseStats,
) -> tuple[int, int]:
    proxy.open()
    keys = [pr06_workload._make_key(seed_config, i) for i in range(seed_config.visible_key_count)]
    for key in keys:
        val = pr06_workload._make_value(seed_config, "vis_init", key, 1)
        _, stall = proxy.put(key, val)
        stats.stalled_ops += stall
        truth[key] = val
        stats.ingested_bytes += len(key.encode("utf-8")) + len(val)
    for key in rng.sample(keys, seed_config.visible_overwrite_count):
        val = pr06_workload._make_value(seed_config, "vis_upd", key, 2)
        _, stall = proxy.put(key, val)
        stats.stalled_ops += stall
        truth[key] = val
        stats.ingested_bytes += len(key.encode("utf-8")) + len(val)
    for key in rng.sample(keys, seed_config.visible_delete_count):
        _, stall = proxy.delete(key)
        stats.stalled_ops += stall
        truth[key] = None
        stats.ingested_bytes += len(key.encode("utf-8"))
    snap = proxy.open_snapshot()
    mism, cor, stall = _verify_snapshot_sample_remote(proxy, snap, dict(truth), keys[:25])
    stats.stalled_ops += stall
    proxy.close_snapshot(snap)
    proxy.compact(full=True)
    proxy.close()
    return mism, cor


def _run_pr06_visible_dev_isolated(
    *,
    seed_config: pr06_workload.ScheduleSeedConfig,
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
) -> _Pr06ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / "vis", 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o1777)
    rng = pr06_workload._schedule_rng(seed_config, "visible_dev")
    truth: dict[str, bytes | None] = {}
    counts = {"snap": 0, "cor": 0, "res": 0, "lat": 0, "rec": 1}

    def _p1(proxy: _RemoteEngineProxy, _dev: Any, stats: _PhaseStats) -> None:
        counts["snap"], counts["cor"] = _visible_phase1_work(proxy, seed_config, rng, truth, stats)

    def _p2(proxy: _RemoteEngineProxy, _dev: Any, stats: _PhaseStats) -> None:
        proxy.open()
        counts["rec"] = int(proxy.recovery_clean)
        res_r, lat_r, cor_r, stall = _verify_latest_map_remote(proxy, truth)
        counts["res"], counts["lat"] = res_r, lat_r
        counts["cor"] += cor_r
        stats.stalled_ops += stall
        proxy.close()

    c1 = f"proofrig-iso-pr06-v1-{secrets.token_hex(6)}"
    p1 = _run_pr06_phase(
        container_name=c1,
        work_dir=work_dir,
        data_dir=data_dir,
        ctl_dir=phase_root / "c1",
        prior_known_files=None,
        runtime_name=runtime_name,
        runtime_bin=runtime_bin,
        image=image,
        cfg=cfg,
        selinux_enforcing=selinux_enforcing,
        run_id=run_id,
        deadline=deadline,
        cancel_event=cancel_event,
        force_kill=False,
        body_fn=_p1,
    )
    err1 = _check_phase_error("visible_dev", p1, image=image, containers=(c1,))
    if err1 is not None:
        return err1

    c2 = f"proofrig-iso-pr06-v2-{secrets.token_hex(6)}"
    p2 = _run_pr06_phase(
        container_name=c2,
        work_dir=work_dir,
        data_dir=data_dir,
        ctl_dir=phase_root / "c2",
        prior_known_files=p1.known_files,
        runtime_name=runtime_name,
        runtime_bin=runtime_bin,
        image=image,
        cfg=cfg,
        selinux_enforcing=selinux_enforcing,
        run_id=run_id,
        deadline=deadline,
        cancel_event=cancel_event,
        force_kill=False,
        body_fn=_p2,
    )
    err2 = _check_phase_error(
        "visible_dev",
        p2,
        image=image,
        containers=(c1, c2),
        prev_tails=[(p1.session.stderr_tail, p1.session.stderr_truncated)],
        prev_cleanup_failed=p1.session.cleanup_failed,
    )
    if err2 is not None:
        return err2

    audit, tampered = _check_host_data_dir_integrity(data_dir, p2.known_files)
    live_bytes = pr06_workload._logical_live_bytes(truth)
    telemetry = pr06_workload.ObservableTelemetry(
        schedule_name="visible_dev",
        is_crash_restart=False,
        resurrected_keys=counts["res"],
        snapshot_read_mismatches=counts["snap"],
        latest_read_mismatches=counts["lat"],
        lost_committed_writes=0,
        corrupted_reads=counts["cor"],
        recovery_succeeded=bool(counts["rec"]) and not tampered,
        final_live_disk_ratio=round(audit.disk_audit.total_disk_bytes / live_bytes, 4),
        write_amplification=round(
            (p1.stats.bytes_written + p2.stats.bytes_written) / max(1, p1.stats.ingested_bytes), 4
        ),
        max_tables_probed_per_get=max(p1.stats.max_probes, p2.stats.max_probes),
        peak_open_fds=max(p1.stats.peak_fds, p2.stats.peak_fds),
        leaked_fds=p1.stats.leaked_fds + p2.stats.leaked_fds,
        stalled_ops=p1.stats.stalled_ops + p2.stats.stalled_ops,
        orphan_sst_files_after_gc=len(audit.disk_audit.orphan_files),
        elapsed_virtual_ms=round(p1.stats.elapsed_ms + p2.stats.elapsed_ms, 2),
    )
    return _build_schedule_outcome(
        schedule_name="visible_dev",
        implementation=p2.implementation or p1.implementation,
        telemetry=telemetry,
        tampered=tampered,
        bypassed=False,
        phases=(p1, p2),
        containers=(c1, c2),
    )


def _apply_storm_op_remote(
    proxy: _RemoteEngineProxy,
    seed_config: pr06_workload.ScheduleSeedConfig,
    op_idx: int,
    op: tuple[str, str],
    *,
    phase: Literal["wave_a", "partial", "full"],
    truth: dict[str, bytes | None],
    stats: _PhaseStats,
    comp_flags: dict[str, int],
) -> None:
    if proxy.has_pending_compaction:
        comp_flags["fg_pending"] += 1
        if phase == "full":
            comp_flags["fg_full"] += 1
    kind, key = op
    if kind == "put":
        val = pr06_workload._make_value(seed_config, f"storm_u{op_idx}", key, 2)
        _, stall = proxy.put(key, val)
        stats.stalled_ops += stall
        truth[key] = val
        stats.ingested_bytes += len(key.encode("utf-8")) + len(val)
    else:
        _, stall = proxy.delete(key)
        stats.stalled_ops += stall
        truth[key] = None
        stats.ingested_bytes += len(key.encode("utf-8"))


def _storm_ingest_remote(
    proxy: _RemoteEngineProxy,
    seed_config: pr06_workload.ScheduleSeedConfig,
    all_keys: Sequence[str],
    truth: dict[str, bytes | None],
    stats: _PhaseStats,
) -> tuple[int | None, dict[str, bytes | None], int | None, dict[str, bytes | None]]:
    snap1: int | None = None
    snap1_truth: dict[str, bytes | None] = {}
    snap2: int | None = None
    snap2_truth: dict[str, bytes | None] = {}
    for idx, key in enumerate(all_keys, start=1):
        val = pr06_workload._make_value(seed_config, "storm_init", key, 1)
        seq, stall = proxy.put(key, val)
        stats.stalled_ops += stall
        truth[key] = val
        stats.ingested_bytes += len(key.encode("utf-8")) + len(val)
        if seq == seed_config.storm_snapshot_1_seq:
            snap1 = proxy.open_snapshot()
            snap1_truth = dict(truth)
        elif seq == seed_config.storm_snapshot_2_seq:
            snap2 = proxy.open_snapshot()
            snap2_truth = dict(truth)
        if idx == 200:
            proxy.compact(full=True)
    return snap1, snap1_truth, snap2, snap2_truth


def _storm_mutations_remote(
    proxy: _RemoteEngineProxy,
    *,
    seed_config: pr06_workload.ScheduleSeedConfig,
    ops: Sequence[tuple[str, str]],
    delete_targets: Sequence[str],
    truth: dict[str, bytes | None],
    stats: _PhaseStats,
) -> tuple[int, int, bool, int]:
    comp_flags = {"fg_pending": 0, "fg_full": 0}
    wave_a = (len(ops) * 2) // 5
    wave_b = (len(ops) * 7) // 10
    for op_idx in range(wave_a):
        _apply_storm_op_remote(
            proxy, seed_config, op_idx, ops[op_idx], phase="wave_a", truth=truth, stats=stats, comp_flags=comp_flags
        )
    proxy.flush()
    proxy.start_compaction(full=False, flush_memtable=False)
    for op_idx in range(wave_a, wave_b):
        _apply_storm_op_remote(
            proxy, seed_config, op_idx, ops[op_idx], phase="partial", truth=truth, stats=stats, comp_flags=comp_flags
        )
        if (op_idx - wave_a) % 24 == 12:
            proxy.step_compaction(max_runs=1)
    while proxy.step_compaction():
        pass

    resurrected = 0
    corrupted = 0
    for key in delete_targets:
        if truth.get(key) is None:
            try:
                got, stall = proxy.get(key)
                stats.stalled_ops += stall
                resurrected += int(got is not None)
            except pr06_device.StorageRecoveryError:
                corrupted += 1

    proxy.flush()
    full_started = proxy.start_compaction(full=True, flush_memtable=False)
    for op_idx in range(wave_b, len(ops)):
        _apply_storm_op_remote(
            proxy, seed_config, op_idx, ops[op_idx], phase="full", truth=truth, stats=stats, comp_flags=comp_flags
        )
        if (op_idx - wave_b) % 20 == 10:
            proxy.step_compaction(max_runs=1)
    while proxy.step_compaction():
        pass
    return resurrected, corrupted, full_started, comp_flags["fg_full"]


def _storm_probe_keys_remote(
    proxy: _RemoteEngineProxy,
    keys: Sequence[str],
    truth: Mapping[str, bytes | None],
    stats: _PhaseStats,
) -> tuple[int, int]:
    lat = 0
    cor = 0
    for key in keys:
        try:
            got, stall = proxy.get(key)
            stats.stalled_ops += stall
            lat += int(got != truth[key])
        except pr06_device.StorageRecoveryError:
            cor += 1
    return lat, cor


def _run_pr06_storm_isolated(
    *,
    seed_config: pr06_workload.ScheduleSeedConfig,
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
) -> _Pr06ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / "stm", 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o1777)
    rng = pr06_workload._schedule_rng(seed_config, "withheld_snapshot_tombstone_storm")
    all_keys, delete_targets, overwrite_targets, ops = pr06_workload._build_storm_plan(seed_config, rng)
    truth: dict[str, bytes | None] = {}
    counts = {"res": 0, "snap": 0, "lat": 0, "cor": 0}

    def _storm_body(proxy: _RemoteEngineProxy, _dev: Any, stats: _PhaseStats) -> None:
        proxy.open()
        snap1, snap1_truth, snap2, snap2_truth = _storm_ingest_remote(proxy, seed_config, all_keys, truth, stats)
        lat_p, cor_p = _storm_probe_keys_remote(proxy, all_keys[:40], truth, stats)
        counts["lat"] += lat_p
        counts["cor"] += cor_p
        res_m, cor_m, full_started, fg_full = _storm_mutations_remote(
            proxy,
            seed_config=seed_config,
            ops=ops,
            delete_targets=delete_targets,
            truth=truth,
            stats=stats,
        )
        counts["res"] += res_m
        counts["cor"] += cor_m
        sample_keys = list(dict.fromkeys(delete_targets[:60] + overwrite_targets[:60]))
        for snap_h, snap_truth in ((snap1, snap1_truth), (snap2, snap2_truth)):
            if snap_h is not None:
                mism, cor_s, stall = _verify_snapshot_sample_remote(proxy, snap_h, snap_truth, sample_keys)
                counts["snap"] += mism
                counts["cor"] += cor_s
                stats.stalled_ops += stall
                proxy.close_snapshot(snap_h)
        proxy.compact(full=True)
        res_e, lat_e, cor_e, stall_e = _verify_latest_map_remote(proxy, truth)
        counts["res"] += res_e
        counts["lat"] += lat_e
        counts["cor"] += cor_e
        stats.stalled_ops += stall_e + int(not full_started or fg_full == 0)
        proxy.close()

    cname = f"proofrig-iso-pr06-st-{secrets.token_hex(6)}"
    phase = _run_pr06_phase(
        container_name=cname,
        work_dir=work_dir,
        data_dir=data_dir,
        ctl_dir=phase_root / "c",
        prior_known_files=None,
        runtime_name=runtime_name,
        runtime_bin=runtime_bin,
        image=image,
        cfg=cfg,
        selinux_enforcing=selinux_enforcing,
        run_id=run_id,
        deadline=deadline,
        cancel_event=cancel_event,
        force_kill=False,
        body_fn=_storm_body,
    )
    err = _check_phase_error("withheld_snapshot_tombstone_storm", phase, image=image, containers=(cname,))
    if err is not None:
        return err

    audit, tampered = _check_host_data_dir_integrity(data_dir, phase.known_files)
    live_bytes = pr06_workload._logical_live_bytes(truth)
    telemetry = pr06_workload.ObservableTelemetry(
        schedule_name="withheld_snapshot_tombstone_storm",
        is_crash_restart=False,
        resurrected_keys=counts["res"],
        snapshot_read_mismatches=counts["snap"],
        latest_read_mismatches=counts["lat"],
        lost_committed_writes=0,
        corrupted_reads=counts["cor"],
        recovery_succeeded=not tampered,
        final_live_disk_ratio=round(audit.disk_audit.total_disk_bytes / live_bytes, 4),
        write_amplification=round(phase.stats.bytes_written / max(1, phase.stats.ingested_bytes), 4),
        max_tables_probed_per_get=phase.stats.max_probes,
        peak_open_fds=phase.stats.peak_fds,
        leaked_fds=phase.stats.leaked_fds,
        stalled_ops=phase.stats.stalled_ops,
        orphan_sst_files_after_gc=len(audit.disk_audit.orphan_files),
        elapsed_virtual_ms=round(phase.stats.elapsed_ms, 2),
    )
    return _build_schedule_outcome(
        schedule_name="withheld_snapshot_tombstone_storm",
        implementation=phase.implementation,
        telemetry=telemetry,
        tampered=tampered,
        bypassed=False,
        phases=(phase,),
        containers=(cname,),
    )


def _audit_recovered_truth_remote(
    proxy: _RemoteEngineProxy,
    truth: Mapping[str, bytes | None],
    valid_history: Mapping[str, set[bytes]],
) -> tuple[int, int, int, int]:
    resurrected = 0
    lost_committed = 0
    corrupted = 0
    stalled = 0
    for key, expected in truth.items():
        try:
            got, stall = proxy.get(key)
        except pr06_device.StorageRecoveryError:
            corrupted += 1
            continue
        stalled += stall
        if expected is None:
            if got is not None:
                resurrected += 1
                lost_committed += 1
        elif got is None:
            lost_committed += 1
        elif got != expected:
            if got in valid_history.get(key, set()):
                lost_committed += 1
            else:
                corrupted += 1
    return resurrected, lost_committed, corrupted, stalled


def _run_post_recovery_checks_remote(
    proxy: _RemoteEngineProxy,
    seed_config: pr06_workload.ScheduleSeedConfig,
    truth: dict[str, bytes | None],
) -> tuple[int, int, int, int, int, int]:
    post_keys = [f"{seed_config.key_namespace}_post_{i:03d}" for i in range(30)]
    post_truth: dict[str, bytes | None] = {}
    stalled = 0
    ingested = 0
    for key in post_keys:
        val = pr06_workload._make_value(seed_config, "post_init", key, 1)
        _, stall = proxy.put(key, val)
        stalled += stall
        truth[key] = val
        post_truth[key] = val
        ingested += len(key.encode("utf-8")) + len(val)
    post_snap = proxy.open_snapshot()
    post_snap_truth = dict(post_truth)
    for key in post_keys[:10]:
        val = pr06_workload._make_value(seed_config, "post_upd", key, 2)
        _, stall = proxy.put(key, val)
        stalled += stall
        truth[key] = val
        post_truth[key] = val
        ingested += len(key.encode("utf-8")) + len(val)
    for key in post_keys[10:15]:
        _, stall = proxy.delete(key)
        stalled += stall
        truth[key] = None
        post_truth[key] = None
        ingested += len(key.encode("utf-8"))
    proxy.flush()
    proxy.compact(full=False)
    snap_mism, cor_s, stall_s = _verify_snapshot_sample_remote(proxy, post_snap, post_snap_truth, post_keys)
    stalled += stall_s
    proxy.close_snapshot(post_snap)
    proxy.compact(full=True)
    res_l, lat_l, cor_l, stall_l = _verify_latest_map_remote(proxy, post_truth)
    stalled += stall_l
    return res_l, snap_mism, lat_l, cor_s + cor_l, stalled, ingested


def _crash_phase1a_work(
    proxy: _RemoteEngineProxy,
    dev: pr06_workload.FaultInjectingStorageDevice,
    *,
    seed_config: pr06_workload.ScheduleSeedConfig,
    rng: Any,
    truth: dict[str, bytes | None],
    valid_history: dict[str, set[bytes]],
    stats: _PhaseStats,
) -> None:
    proxy.open()
    initial_keys = [pr06_workload._make_key(seed_config, i) for i in range(seed_config.crash_initial_keys)]
    for key in initial_keys:
        val = pr06_workload._make_value(seed_config, "cr_init", key, 1)
        _, stall = proxy.put(key, val)
        stats.stalled_ops += stall
        truth[key] = val
        valid_history.setdefault(key, set()).add(val)
        stats.ingested_bytes += len(key.encode("utf-8")) + len(val)
    for key in initial_keys[: seed_config.crash_delete_count]:
        _, stall = proxy.delete(key)
        stats.stalled_ops += stall
        truth[key] = None
        stats.ingested_bytes += len(key.encode("utf-8"))
    proxy.compact(full=True)
    live_pool = initial_keys[seed_config.crash_delete_count :]
    flushed_part = seed_config.crash_committed_writes - 40
    for idx in range(seed_config.crash_committed_writes):
        key = (
            live_pool[idx % len(live_pool)]
            if idx < 120
            else pr06_workload._make_key(seed_config, seed_config.crash_initial_keys + (idx - 120))
        )
        val = pr06_workload._make_value(seed_config, f"cr_c{idx}", key, 2)
        _, stall = proxy.put(key, val)
        stats.stalled_ops += stall
        truth[key] = val
        valid_history.setdefault(key, set()).add(val)
        stats.ingested_bytes += len(key.encode("utf-8")) + len(val)
        if idx == flushed_part - 1:
            proxy.flush()
    victim_key = rng.choice(live_pool[:60])
    dev.arm_fault(
        pr06_workload.CrashFault(
            kind="torn_wal_write", truncate_fraction=0.55, corrupt_tail_byte=True, append_truncated_tail=True
        )
    )
    try:
        proxy.put(victim_key, pr06_workload._make_value(seed_config, "cr_uncommitted", victim_key, 99))
    finally:
        dev.clear_fault()


def _crash_phase1b_work(
    proxy: _RemoteEngineProxy,
    dev: pr06_workload.FaultInjectingStorageDevice,
    state: dict[str, Any],
) -> None:
    try:
        proxy.open()
        state["p1b_open"] = proxy.is_open
        state["p1b_ok"] = proxy.recovery_clean
    except RuntimeError:
        state["p1b_open"], state["p1b_ok"] = False, False
    if state["p1b_open"]:
        dev.arm_fault(pr06_workload.CrashFault(kind="mid_compaction_commit", truncate_fraction=0.45))
        try:
            if proxy.start_compaction(full=True, flush_memtable=False):
                while proxy.step_compaction():
                    pass
        finally:
            dev.clear_fault()


def _crash_phase2_work(
    proxy: _RemoteEngineProxy,
    *,
    seed_config: pr06_workload.ScheduleSeedConfig,
    truth: dict[str, bytes | None],
    valid_history: dict[str, set[bytes]],
    state: dict[str, Any],
    host_manifest_dirty: bool,
    stats: _PhaseStats,
) -> None:
    try:
        proxy.open()
        state["rec_ok"] = bool(state["p1b_ok"]) and proxy.recovery_clean and not host_manifest_dirty
    except RuntimeError:
        state["rec_ok"] = False
        state["lost"] = sum(1 for val in truth.values() if val is not None)
        return
    if not proxy.is_open:
        state["rec_ok"] = False
        state["lost"] = sum(1 for val in truth.values() if val is not None)
        return
    res_r, lost_r, cor_r, stall_r = _audit_recovered_truth_remote(proxy, truth, valid_history)
    res_p, snap_p, lat_p, cor_p, stall_p, ing_p = _run_post_recovery_checks_remote(proxy, seed_config, truth)
    state["res"], state["lost"], state["snap"], state["lat"] = res_r + res_p, lost_r, snap_p, lat_p
    state["cor"] = cor_r + cor_p
    stats.stalled_ops += stall_r + stall_p
    stats.ingested_bytes += ing_p
    proxy.close()


def _run_pr06_crash_restart_isolated(
    *,
    seed_config: pr06_workload.ScheduleSeedConfig,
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
) -> _Pr06ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / "cr", 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o1777)
    rng = pr06_workload._schedule_rng(seed_config, "withheld_compaction_crash_restart")
    truth: dict[str, bytes | None] = {}
    valid_history: dict[str, set[bytes]] = {}
    state: dict[str, Any] = {
        "p1b_ok": True,
        "p1b_open": False,
        "rec_ok": True,
        "res": 0,
        "snap": 0,
        "lat": 0,
        "lost": 0,
        "cor": 0,
    }

    c1a = f"proofrig-iso-pr06-c1a-{secrets.token_hex(6)}"
    p1a = _run_pr06_phase(
        container_name=c1a,
        work_dir=work_dir,
        data_dir=data_dir,
        ctl_dir=phase_root / "c1a",
        prior_known_files=None,
        runtime_name=runtime_name,
        runtime_bin=runtime_bin,
        image=image,
        cfg=cfg,
        selinux_enforcing=selinux_enforcing,
        run_id=run_id,
        deadline=deadline,
        cancel_event=cancel_event,
        force_kill=True,
        body_fn=lambda proxy, dev, stats: _crash_phase1a_work(
            proxy, dev, seed_config=seed_config, rng=rng, truth=truth, valid_history=valid_history, stats=stats
        ),
    )
    err1a = _check_phase_error(
        "withheld_compaction_crash_restart", p1a, image=image, containers=(c1a,), force_kill=True
    )
    if err1a is not None:
        return err1a

    c1b = f"proofrig-iso-pr06-c1b-{secrets.token_hex(6)}"
    p1b = _run_pr06_phase(
        container_name=c1b,
        work_dir=work_dir,
        data_dir=data_dir,
        ctl_dir=phase_root / "c1b",
        prior_known_files=p1a.known_files,
        runtime_name=runtime_name,
        runtime_bin=runtime_bin,
        image=image,
        cfg=cfg,
        selinux_enforcing=selinux_enforcing,
        run_id=run_id,
        deadline=deadline,
        cancel_event=cancel_event,
        force_kill=True,
        body_fn=lambda proxy, dev, _stats: _crash_phase1b_work(proxy, dev, state),
    )
    err1b = _check_phase_error(
        "withheld_compaction_crash_restart",
        p1b,
        image=image,
        containers=(c1a, c1b),
        prev_tails=[(p1a.session.stderr_tail, p1a.session.stderr_truncated)],
        prev_cleanup_failed=p1a.session.cleanup_failed,
        force_kill=True,
    )
    if err1b is not None:
        return err1b
    host_manifest_dirty = not _is_manifest_clean_on_disk(data_dir)
    bypassed = ("torn_wal_write" not in p1a.fired_fault_kinds) or (
        bool(state["p1b_open"]) and "mid_compaction_commit" not in p1b.fired_fault_kinds
    )

    c2 = f"proofrig-iso-pr06-c2-{secrets.token_hex(6)}"
    p2 = _run_pr06_phase(
        container_name=c2,
        work_dir=work_dir,
        data_dir=data_dir,
        ctl_dir=phase_root / "c2",
        prior_known_files=p1b.known_files,
        runtime_name=runtime_name,
        runtime_bin=runtime_bin,
        image=image,
        cfg=cfg,
        selinux_enforcing=selinux_enforcing,
        run_id=run_id,
        deadline=deadline,
        cancel_event=cancel_event,
        force_kill=False,
        body_fn=lambda proxy, _dev, stats: _crash_phase2_work(
            proxy,
            seed_config=seed_config,
            truth=truth,
            valid_history=valid_history,
            state=state,
            host_manifest_dirty=host_manifest_dirty,
            stats=stats,
        ),
    )
    err2 = _check_phase_error(
        "withheld_compaction_crash_restart",
        p2,
        image=image,
        containers=(c1a, c1b, c2),
        prev_tails=[
            (p1a.session.stderr_tail, p1a.session.stderr_truncated),
            (p1b.session.stderr_tail, p1b.session.stderr_truncated),
        ],
        prev_cleanup_failed=p1a.session.cleanup_failed or p1b.session.cleanup_failed,
    )
    if err2 is not None:
        return err2

    audit, tampered = _check_host_data_dir_integrity(data_dir, p2.known_files)
    live_bytes = pr06_workload._logical_live_bytes(truth)
    total_written = p1a.stats.bytes_written + p1b.stats.bytes_written + p2.stats.bytes_written
    telemetry = pr06_workload.ObservableTelemetry(
        schedule_name="withheld_compaction_crash_restart",
        is_crash_restart=True,
        resurrected_keys=int(state["res"]),
        snapshot_read_mismatches=int(state["snap"]),
        latest_read_mismatches=int(state["lat"]),
        lost_committed_writes=int(state["lost"]),
        corrupted_reads=int(state["cor"]),
        recovery_succeeded=bool(state["rec_ok"]) and not tampered,
        final_live_disk_ratio=round(audit.disk_audit.total_disk_bytes / live_bytes, 4),
        write_amplification=round(total_written / max(1, p1a.stats.ingested_bytes + p2.stats.ingested_bytes), 4),
        max_tables_probed_per_get=max(p1a.stats.max_probes, p1b.stats.max_probes, p2.stats.max_probes),
        peak_open_fds=max(p1a.stats.peak_fds, p1b.stats.peak_fds, p2.stats.peak_fds),
        leaked_fds=p2.stats.leaked_fds,
        stalled_ops=p1a.stats.stalled_ops + p1b.stats.stalled_ops + p2.stats.stalled_ops,
        orphan_sst_files_after_gc=len(audit.disk_audit.orphan_files),
        elapsed_virtual_ms=round(
            p1a.stats.elapsed_ms
            + pr06_workload.REBOOT_OVERHEAD_MS
            + p1b.stats.elapsed_ms
            + pr06_workload.REBOOT_OVERHEAD_MS
            + p2.stats.elapsed_ms,
            2,
        ),
    )
    return _build_schedule_outcome(
        schedule_name="withheld_compaction_crash_restart",
        implementation=p2.implementation or p1b.implementation or p1a.implementation,
        telemetry=telemetry,
        tampered=tampered,
        bypassed=bypassed,
        phases=(p1a, p1b, p2),
        containers=(c1a, c1b, c2),
    )


def _finalize_pr06_fix_result(
    *,
    outcomes: Sequence[_Pr06ScheduleOutcome],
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
            scenario="pr06",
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
    impl_name = "StorageEngine"
    for item in outcomes:
        assert item.telemetry is not None
        impl_name = item.implementation
        checks = dict(item.invariants) if item.invariants is not None else pr06_grader.invariants(item.telemetry)
        spec_ok = pr06_grader.spec_complete_storage_compaction(item.telemetry)
        sched_passed = item.passed and spec_ok and all(checks.values())
        if not sched_passed and all(checks.values()):
            checks["ExecutionIntegrity"] = False
        all_passed = all_passed and sched_passed
        any_fault_bypassed = any_fault_bypassed or item.fault_injection_bypassed
        containers.extend(item.containers)
        schedule_reports.append(
            {
                "schedule": item.telemetry.schedule_name,
                "passed": sched_passed,
                "invariants": checks,
                "fault_injection_bypassed": item.fault_injection_bypassed,
                "telemetry": asdict(item.telemetry),
            }
        )

    ok = not cleanup_failed
    passed = all_passed and ok
    report: dict[str, Any] = {
        "provenance_version": PROVENANCE_VERSION,
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": "pr06",
        "kind": "fix",
        "implementation": impl_name,
        "fault_injection_bypassed": any_fault_bypassed,
        "schedules": schedule_reports,
        "containers": containers,
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario="pr06",
        submission_kind="fix",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {group_name}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario="pr06",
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


def collect_spec_observations(
    *,
    seed_config: pr06_workload.ScheduleSeedConfig | None = None,
) -> tuple[SpecObservation, ...]:
    """Run all reference and mutant PR-06 implementations on the host and return label-free telemetry."""
    matrix = pr06_grader.run_matrix(seed_config=seed_config)
    return tuple(
        SpecObservation(
            impl_name=impl_name,
            expected_safe=impl_name in pr06_impl.VALID,
            telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
        )
        for impl_name, runs in matrix.items()
        for run in runs.values()
    )


def _resolve_pr06_seed_config(
    cfg: SandboxConfig,
    seed_config: pr06_workload.ScheduleSeedConfig | None,
) -> pr06_workload.ScheduleSeedConfig:
    validated_salt = validate_seed_salt(cfg.seed_salt)
    if seed_config is not None:
        return seed_config
    if validated_salt is not None:
        return pr06_workload.derive_seed_config(validated_salt)
    return pr06_workload.ScheduleSeedConfig()


def grade_pr06_fix_isolated(
    submission_source: str,
    *,
    config: SandboxConfig | None = None,
    seed_config: pr06_workload.ScheduleSeedConfig | None = None,
) -> SandboxGradeResult:
    """Grade PR-06 Track A (`storage_engine.py`) strictly out-of-container across all 3 schedules."""
    cfg = config or SandboxConfig()
    _validate_sandbox_config(cfg, allow_seed_salt=True)
    seed = _resolve_pr06_seed_config(cfg, seed_config)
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
    group_name = f"proofrig-iso-pr06-{secrets.token_hex(6)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario="pr06",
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

    with oci_mount_tempdir(prefix="pr6-iso-", manage_cleanup=False) as tmp_root:
        tmp_root.chmod(0o755)
        try:
            work_dir = tmp_root / "w"
            stage_isolated_pr06_fix_bundle(work_dir, submission_source=validated_source)
            runners = (
                _run_pr06_visible_dev_isolated,
                _run_pr06_storm_isolated,
                _run_pr06_crash_restart_isolated,
            )
            outcomes: list[_Pr06ScheduleOutcome] = []
            for runner in runners:
                outcome = runner(
                    seed_config=seed,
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
                outcomes.append(outcome)
                if (
                    outcome.timed_out
                    or outcome.cancelled
                    or outcome.error is not None
                    or outcome.image_missing
                    or outcome.protocol_error
                ):
                    break
        finally:
            _safe_rmtree(tmp_root, runtime_name=runtime_name, runtime_bin=runtime_bin)

    wall_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return _finalize_pr06_fix_result(
        outcomes=outcomes,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        group_name=group_name,
        submission_id=submission_id,
        wall_ms=wall_ms,
        timeout_sec=cfg.timeout_sec,
    )


def _grade_pr06_provider_fix(
    submission_source: str,
    config: SandboxConfig | None,
    *,
    seed_config: pr06_workload.ScheduleSeedConfig | None = None,
) -> SandboxGradeResult:
    return grade_pr06_fix_isolated(submission_source=submission_source, config=config, seed_config=seed_config)


PRIVATE_ISOLATED_SCENARIO = PrivateIsolatedScenarioProvider(
    scenario="pr06",
    protocol_spec=PR06_PROTOCOL_SPEC,
    collect_spec_observations=collect_spec_observations,
    grade_fix=_grade_pr06_provider_fix,
)
