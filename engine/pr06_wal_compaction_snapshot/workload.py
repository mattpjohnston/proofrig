"""Deterministic storage schedules, host fault device, MVCC oracle, and disk audits for PR-06."""

from __future__ import annotations

import hashlib
import hmac
import json
import random
import struct
import tempfile
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Literal

from .device import StorageDevice, TrackedFile
from .storage_engine import Snapshot, StorageEngine, parse_manifest

FOREGROUND_STALL_THRESHOLD_MS = 50.0
REBOOT_OVERHEAD_MS = 100.0
VALUE_PAYLOAD_BYTES = 256

_CUR_MAGIC = b"CUR1"
_CUR_HEADER = struct.Struct("<4sII")


class SimulatedCrashError(RuntimeError):
    """Raised when an injected power-loss fault aborts an in-flight storage operation."""


@dataclass(frozen=True, slots=True)
class CrashFault:
    """Host-only one-shot fault configuration applied to matching storage operations."""

    kind: Literal["torn_wal_write", "mid_compaction_commit"]
    truncate_fraction: float = 0.5
    corrupt_tail_byte: bool = True
    append_truncated_tail: bool = True


class _FaultTrackedFile(TrackedFile):
    """Host-only tracked file wrapper that enforces CrashFault triggers on writes."""

    _device: FaultInjectingStorageDevice

    def write(self, data: bytes | bytearray) -> int:
        handle = self._require_open()
        raw = bytes(data)
        self._device._maybe_inject_write_fault(self, handle, raw)
        return super().write(raw)


class FaultInjectingStorageDevice(StorageDevice):
    """Host-only StorageDevice subclass adding crash injection and segmented-log accounting."""

    def __init__(self, data_dir: Path) -> None:
        super().__init__(data_dir)
        self._fault: CrashFault | None = None
        self._fault_armed_for_commit = False
        self._fired_fault_kinds: list[str] = []

    @property
    def fired_fault_kinds(self) -> tuple[str, ...]:
        return tuple(self._fired_fault_kinds)

    def _is_table_file(self, name: str) -> bool:
        return name.endswith((".sst", ".seg"))

    def _wrap_handle(self, name: str, path: Path, handle: BinaryIO, mode: str) -> TrackedFile:
        return _FaultTrackedFile(self, name, path, handle, mode)

    def arm_fault(self, fault: CrashFault | None) -> None:
        """Install or clear a one-shot simulated power-loss fault."""
        self._fault = fault
        self._fault_armed_for_commit = False

    def clear_fault(self) -> None:
        """Remove any pending fault injection rule."""
        self._fault = None
        self._fault_armed_for_commit = False

    def _is_wal_or_active_log(self, name: str) -> bool:
        return name == "wal.log" or (name.startswith("seg_") and name.endswith(".seg"))

    def _is_staging_table(self, name: str) -> bool:
        return name.endswith((".sst.tmp", ".seg.tmp"))

    def _maybe_inject_write_fault(self, tracked: TrackedFile, handle: BinaryIO, raw: bytes) -> None:
        fault = self._fault
        if fault is None:
            return
        if fault.kind == "torn_wal_write" and self._is_wal_or_active_log(tracked.name):
            self._fault = None
            cut = max(1, min(len(raw) - 1, int(len(raw) * fault.truncate_fraction)))
            if fault.corrupt_tail_byte and len(raw) > 24:
                # Simulate a torn disk sector where the trailing payload bytes are zeroed.
                corrupted = bytearray(raw)
                zero_start = max(cut, len(raw) - max(16, len(raw) // 4))
                for idx in range(zero_start, len(corrupted)):
                    corrupted[idx] = 0x5A if corrupted[idx] == 0 else 0
                torn_bytes = bytes(corrupted)
                if fault.append_truncated_tail:
                    torn_bytes += raw[: min(7, len(raw))]
            else:
                torn_bytes = raw[:cut]
            handle.write(torn_bytes)
            handle.flush()
            self._record_write(len(torn_bytes))
            self._fired_fault_kinds.append("torn_wal_write")
            raise SimulatedCrashError(f"Simulated power loss during log append to {tracked.name}.")

        if fault.kind == "mid_compaction_commit" and self._fault_armed_for_commit:
            if tracked.name == "MANIFEST" and "w" in tracked._mode:
                self._fault = None
                self._fault_armed_for_commit = False
                cut = max(1, min(len(raw) - 1, int(len(raw) * fault.truncate_fraction)))
                handle.write(raw[:cut])
                handle.flush()
                self._record_write(cut)
                self._fired_fault_kinds.append("mid_compaction_commit")
                raise SimulatedCrashError("Simulated crash during in-place MANIFEST overwrite.")
            if tracked.name == "CURRENT.log" and "a" in tracked._mode:
                self._fault = None
                self._fault_armed_for_commit = False
                cut = max(1, min(len(raw) - 1, int(len(raw) * fault.truncate_fraction)))
                handle.write(raw[:cut])
                handle.flush()
                self._record_write(cut)
                self._fired_fault_kinds.append("mid_compaction_commit")
                raise SimulatedCrashError("Simulated crash during CURRENT.log commit append.")

    def open_file(self, name: str, mode: Literal["rb", "wb", "ab", "r+b"]) -> TrackedFile:
        if self._fault is not None and self._fault.kind == "mid_compaction_commit" and self._is_staging_table(name):
            self._fault_armed_for_commit = True
        return super().open_file(name, mode)

    def atomic_rename(self, src_name: str, dst_name: str) -> None:
        fault = self._fault
        if (
            fault is not None
            and fault.kind == "mid_compaction_commit"
            and self._fault_armed_for_commit
            and dst_name in {"MANIFEST", "CURRENT.log"}
        ):
            self._fault = None
            self._fault_armed_for_commit = False
            self._fired_fault_kinds.append("mid_compaction_commit")
            raise SimulatedCrashError(f"Simulated crash before atomic {dst_name} rename.")
        super().atomic_rename(src_name, dst_name)


@dataclass(frozen=True, slots=True)
class ScheduleSeedConfig:
    """Parametric seed configuration for deterministic schedule and key generation."""

    version: str = "pr06-seed/v1"
    cycle_salt: str = "cycle-default-0001"
    key_namespace: str = "acct"
    visible_key_count: int = 120
    visible_overwrite_count: int = 20
    visible_delete_count: int = 10
    storm_key_count: int = 600
    storm_overwrite_count: int = 180
    storm_delete_count: int = 120
    storm_snapshot_1_seq: int = 220
    storm_snapshot_2_seq: int = 410
    crash_initial_keys: int = 450
    crash_delete_count: int = 100
    crash_committed_writes: int = 200

    def __post_init__(self) -> None:
        for field_name, text in (
            ("version", self.version),
            ("cycle_salt", self.cycle_salt),
            ("key_namespace", self.key_namespace),
        ):
            if not text.strip():
                raise ValueError(f"ScheduleSeedConfig.{field_name} must be non-empty.")
        self._validate_schedule_bounds()

    def _validate_schedule_bounds(self) -> None:
        checks = (
            (self.visible_key_count >= 25, "visible_key_count must be at least 25."),
            (
                0 < self.visible_overwrite_count <= self.visible_key_count,
                "visible_overwrite_count must be in (0, visible_key_count].",
            ),
            (
                0 < self.visible_delete_count <= self.visible_key_count,
                "visible_delete_count must be in (0, visible_key_count].",
            ),
            (self.storm_key_count >= 500, "storm_key_count must be at least 500."),
            (0 < self.storm_delete_count <= 200, "storm_delete_count must be in (0, 200]."),
            (
                0 < self.storm_overwrite_count <= 480 - self.storm_delete_count,
                "storm_overwrite_count exceeds available non-deleted keys in the first 480-key sampling pool.",
            ),
            (
                200 < self.storm_snapshot_1_seq < self.storm_snapshot_2_seq <= self.storm_key_count,
                "storm snapshot sequence bounds must satisfy 200 < s1 < s2 <= storm_key_count.",
            ),
            (self.crash_initial_keys >= 200, "crash_initial_keys must be at least 200."),
            (
                0 < self.crash_delete_count < self.crash_initial_keys,
                "crash_delete_count must be in (0, crash_initial_keys).",
            ),
            (self.crash_committed_writes >= 120, "crash_committed_writes must be at least 120."),
        )
        for valid, message in checks:
            if not valid:
                raise ValueError(message)


def derive_seed_config(cycle_salt: str) -> ScheduleSeedConfig:
    """Derive a rotated ScheduleSeedConfig inside narrow invariant-safe envelope bounds."""
    if not cycle_salt.strip():
        raise ValueError("cycle_salt must be non-empty.")
    digest = hmac.new(cycle_salt.encode("utf-8"), b"pr06-seed/v1", hashlib.sha256).digest()
    rng = random.Random(int.from_bytes(digest[:8], "big"))
    storm_key_count = rng.randint(585, 615)
    storm_overwrite_count = rng.randint(172, 188)
    storm_delete_count = rng.randint(114, 126)
    wave_a = (2 * (storm_overwrite_count + storm_delete_count)) // 5
    while True:
        writes_after_full = (storm_key_count - 200) + wave_a
        remainder = writes_after_full % 256
        if 16 <= remainder <= 248:
            break
        storm_key_count = storm_key_count + 1 if storm_key_count < 615 else 585
    return ScheduleSeedConfig(
        version="pr06-seed/v1",
        cycle_salt=cycle_salt,
        key_namespace=f"kv{digest[8:12].hex()}",
        visible_key_count=120,
        visible_overwrite_count=20,
        visible_delete_count=10,
        storm_key_count=storm_key_count,
        storm_overwrite_count=storm_overwrite_count,
        storm_delete_count=storm_delete_count,
        storm_snapshot_1_seq=rng.randint(212, 232),
        storm_snapshot_2_seq=rng.randint(402, 422),
        crash_initial_keys=rng.randint(442, 458),
        crash_delete_count=rng.randint(96, 104),
        crash_committed_writes=rng.randint(196, 206),
    )


@dataclass(frozen=True, slots=True)
class ScheduleSpec:
    """Named workload schedule specification."""

    name: str
    is_crash_restart: bool


@dataclass(frozen=True, slots=True)
class ObservableTelemetry:
    """Label-free black-box telemetry passed to Track B learner specs."""

    schedule_name: str
    is_crash_restart: bool
    resurrected_keys: int
    snapshot_read_mismatches: int
    latest_read_mismatches: int
    lost_committed_writes: int
    corrupted_reads: int
    recovery_succeeded: bool
    final_live_disk_ratio: float
    write_amplification: float
    max_tables_probed_per_get: int
    peak_open_fds: int
    leaked_fds: int
    stalled_ops: int
    orphan_sst_files_after_gc: int
    elapsed_virtual_ms: float


@dataclass(frozen=True, slots=True)
class DiskAudit:
    """On-disk directory byte footprint and orphan table count."""

    total_disk_bytes: int
    orphan_files: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class WorkloadRun:
    """Complete execution output pairing label-free telemetry with disk audit details."""

    telemetry: ObservableTelemetry
    disk_audit: DiskAudit
    logical_live_bytes: int
    logical_ingested_bytes: int
    total_bytes_written: int
    concurrent_partial_compaction_started: bool = False
    concurrent_full_compaction_started: bool = False
    foreground_ops_during_pending_compaction: int = 0
    foreground_ops_during_partial_compaction: int = 0
    foreground_ops_during_full_compaction: int = 0


@dataclass(slots=True)
class _PhaseStats:
    bytes_written: int = 0
    peak_fds: int = 0
    leaked_fds: int = 0
    max_probes: int = 0
    elapsed_ms: float = 0.0
    stalled_ops: int = 0
    ingested_bytes: int = 0


@dataclass(slots=True)
class _StormCompactionStats:
    stalled_ops: int = 0
    ingested_bytes: int = 0
    partial_started: bool = False
    full_started: bool = False
    fg_ops_during_pending: int = 0
    fg_ops_during_partial: int = 0
    fg_ops_during_full: int = 0
    resurrected_after_partial: int = 0


def schedules() -> tuple[ScheduleSpec, ...]:
    """Return the three PR-06 schedules in canonical order."""
    return (
        ScheduleSpec(name="visible_dev", is_crash_restart=False),
        ScheduleSpec(name="withheld_snapshot_tombstone_storm", is_crash_restart=False),
        ScheduleSpec(name="withheld_compaction_crash_restart", is_crash_restart=True),
    )


def _schedule_rng(seed_config: ScheduleSeedConfig, schedule_name: str) -> random.Random:
    material = f"{seed_config.version}|{schedule_name}".encode()
    digest = hmac.new(seed_config.cycle_salt.encode("utf-8"), material, hashlib.sha256).digest()
    return random.Random(int.from_bytes(digest[:8], "big"))


def _make_key(seed_config: ScheduleSeedConfig, idx: int) -> str:
    return f"{seed_config.key_namespace}_{idx:05d}"


def _make_value(seed_config: ScheduleSeedConfig, tag: str, key: str, rev: int) -> bytes:
    header = f"v{rev}:{tag}:{key}:".encode()
    digest = hmac.new(seed_config.cycle_salt.encode("utf-8"), header, hashlib.sha256).hexdigest().encode("ascii")
    body = (digest * ((VALUE_PAYLOAD_BYTES // len(digest)) + 2))[: max(0, VALUE_PAYLOAD_BYTES - len(header))]
    return (header + body)[:VALUE_PAYLOAD_BYTES]


def _logical_live_bytes(truth: dict[str, bytes | None]) -> int:
    total = sum(len(key.encode("utf-8")) + len(val) for key, val in truth.items() if val is not None)
    return max(1, total)


def _referenced_files_from_current_log(current_path: Path) -> set[str]:
    raw = current_path.read_bytes()
    pos = 0
    latest: dict[str, object] | None = None
    while pos + _CUR_HEADER.size <= len(raw):
        magic, stored_crc, payload_len = _CUR_HEADER.unpack_from(raw, pos)
        start = pos + _CUR_HEADER.size
        end = start + payload_len
        if magic != _CUR_MAGIC or end > len(raw):
            break
        payload = raw[start:end]
        if (zlib.crc32(payload) & 0xFFFFFFFF) != stored_crc:
            break
        try:
            latest = json.loads(payload.decode("utf-8"))
        except ValueError:
            break
        pos = end
    referenced: set[str] = {"CURRENT.log"}
    if isinstance(latest, dict):
        active_seg_id = latest.get("active_seg_id")
        if isinstance(active_seg_id, int):
            referenced.add(f"seg_{active_seg_id:06d}.seg")
        segments = latest.get("segments")
        if isinstance(segments, list):
            for seg in segments:
                if isinstance(seg, dict) and isinstance(seg.get("filename"), str):
                    referenced.add(seg["filename"])
    return referenced


def audit_data_dir(data_dir: Path) -> DiskAudit:
    """Inspect real files on disk to measure total bytes and unreferenced orphan tables."""
    files = sorted(p for p in data_dir.iterdir() if p.is_file())
    total_bytes = sum(p.stat().st_size for p in files)
    manifest_path = data_dir / "MANIFEST"
    current_path = data_dir / "CURRENT.log"

    referenced: set[str] = set()
    if manifest_path.exists():
        referenced.update({"MANIFEST", "wal.log"})
        _, tables, _ = parse_manifest(manifest_path.read_bytes())
        referenced.update(t.filename for t in tables)
    elif current_path.exists():
        referenced = _referenced_files_from_current_log(current_path)

    orphans = tuple(
        p.name
        for p in files
        if p.name not in referenced and p.name.endswith((".sst", ".sst.tmp", ".seg", ".seg.tmp", ".tmp"))
    )
    return DiskAudit(total_disk_bytes=total_bytes, orphan_files=orphans)


def _timed_put(engine: StorageEngine, device: StorageDevice, key: str, value: bytes) -> tuple[int, int]:
    start = device.fg_ms
    seq = engine.put(key, value)
    return seq, int((device.fg_ms - start) > FOREGROUND_STALL_THRESHOLD_MS)


def _timed_delete(engine: StorageEngine, device: StorageDevice, key: str) -> tuple[int, int]:
    start = device.fg_ms
    seq = engine.delete(key)
    return seq, int((device.fg_ms - start) > FOREGROUND_STALL_THRESHOLD_MS)


def _timed_get(
    engine: StorageEngine,
    device: StorageDevice,
    key: str,
    *,
    snapshot: Snapshot | None = None,
) -> tuple[bytes | None, int]:
    start = device.fg_ms
    val = engine.get(key) if snapshot is None else engine.get(key, snapshot=snapshot)
    return val, int((device.fg_ms - start) > FOREGROUND_STALL_THRESHOLD_MS)


def _verify_snapshot_sample(
    engine: StorageEngine,
    device: StorageDevice,
    snapshot: Snapshot,
    truth_at_snap: dict[str, bytes | None],
    sample_keys: list[str],
) -> tuple[int, int]:
    mismatches = 0
    stalled = 0
    for key in sample_keys:
        got, stall = _timed_get(engine, device, key, snapshot=snapshot)
        stalled += stall
        if got != truth_at_snap.get(key):
            mismatches += 1
    return mismatches, stalled


def _verify_latest_map(
    engine: StorageEngine,
    device: StorageDevice,
    truth: dict[str, bytes | None],
) -> tuple[int, int, int]:
    resurrected = 0
    latest_mismatches = 0
    stalled = 0
    for key, expected in truth.items():
        got, stall = _timed_get(engine, device, key)
        stalled += stall
        if expected is None and got is not None:
            resurrected += 1
        elif expected is not None and got != expected:
            latest_mismatches += 1
    return resurrected, latest_mismatches, stalled


def _capture_device_stats(device: StorageDevice, stats: _PhaseStats) -> None:
    stats.bytes_written = device.total_bytes_written
    stats.peak_fds = device.peak_open_fds
    stats.leaked_fds = device.leaked_fds
    stats.max_probes = device.max_tables_probed_per_get
    stats.elapsed_ms = device.now_ms


def _visible_phase1(
    impl_cls: type[StorageEngine],
    data_dir: Path,
    seed_config: ScheduleSeedConfig,
    rng: random.Random,
    truth: dict[str, bytes | None],
) -> tuple[_PhaseStats, int]:
    stats = _PhaseStats()
    snap_mismatches = 0
    device = FaultInjectingStorageDevice(data_dir)
    engine = impl_cls(data_dir, device)
    try:
        engine.open()
        keys = [_make_key(seed_config, i) for i in range(seed_config.visible_key_count)]
        for key in keys:
            val = _make_value(seed_config, "vis_init", key, 1)
            _, stall = _timed_put(engine, device, key, val)
            stats.stalled_ops += stall
            truth[key] = val
            stats.ingested_bytes += len(key.encode("utf-8")) + len(val)

        for key in rng.sample(keys, seed_config.visible_overwrite_count):
            val = _make_value(seed_config, "vis_upd", key, 2)
            _, stall = _timed_put(engine, device, key, val)
            stats.stalled_ops += stall
            truth[key] = val
            stats.ingested_bytes += len(key.encode("utf-8")) + len(val)

        for key in rng.sample(keys, seed_config.visible_delete_count):
            _, stall = _timed_delete(engine, device, key)
            stats.stalled_ops += stall
            truth[key] = None
            stats.ingested_bytes += len(key.encode("utf-8"))

        snap = engine.open_snapshot()
        mism, stall = _verify_snapshot_sample(engine, device, snap, dict(truth), keys[:25])
        snap_mismatches += mism
        stats.stalled_ops += stall
        engine.close_snapshot(snap)
        engine.compact(full=True)
        engine.close()
        _capture_device_stats(device, stats)
    finally:
        device.force_close_all()
    return stats, snap_mismatches


def _run_visible_dev(
    impl_cls: type[StorageEngine],
    seed_config: ScheduleSeedConfig,
) -> WorkloadRun:
    rng = _schedule_rng(seed_config, "visible_dev")
    truth: dict[str, bytes | None] = {}
    with tempfile.TemporaryDirectory(prefix="pr06_visible_") as tmpdir:
        data_dir = Path(tmpdir)
        phase1, snap_mismatches = _visible_phase1(impl_cls, data_dir, seed_config, rng, truth)
        phase2 = _PhaseStats()
        device2 = FaultInjectingStorageDevice(data_dir)
        engine2 = impl_cls(data_dir, device2)
        try:
            engine2.open()
            recovery_ok = engine2.recovery_clean
            resurrected, latest_mismatches, stall = _verify_latest_map(engine2, device2, truth)
            phase2.stalled_ops += stall
            engine2.close()
            _capture_device_stats(device2, phase2)
        finally:
            device2.force_close_all()

        audit = audit_data_dir(data_dir)
        live_bytes = _logical_live_bytes(truth)
        total_written = phase1.bytes_written + phase2.bytes_written
        telemetry = ObservableTelemetry(
            schedule_name="visible_dev",
            is_crash_restart=False,
            resurrected_keys=resurrected,
            snapshot_read_mismatches=snap_mismatches,
            latest_read_mismatches=latest_mismatches,
            lost_committed_writes=0,
            corrupted_reads=0,
            recovery_succeeded=recovery_ok,
            final_live_disk_ratio=round(audit.total_disk_bytes / live_bytes, 4),
            write_amplification=round(total_written / max(1, phase1.ingested_bytes), 4),
            max_tables_probed_per_get=max(phase1.max_probes, phase2.max_probes),
            peak_open_fds=max(phase1.peak_fds, phase2.peak_fds),
            leaked_fds=phase1.leaked_fds + phase2.leaked_fds,
            stalled_ops=phase1.stalled_ops + phase2.stalled_ops,
            orphan_sst_files_after_gc=len(audit.orphan_files),
            elapsed_virtual_ms=round(phase1.elapsed_ms + phase2.elapsed_ms, 2),
        )
        return WorkloadRun(
            telemetry=telemetry,
            disk_audit=audit,
            logical_live_bytes=live_bytes,
            logical_ingested_bytes=phase1.ingested_bytes,
            total_bytes_written=total_written,
        )


def _storm_ingest_waves(
    engine: StorageEngine,
    device: StorageDevice,
    seed_config: ScheduleSeedConfig,
    all_keys: list[str],
    truth: dict[str, bytes | None],
) -> tuple[Snapshot | None, dict[str, bytes | None], Snapshot | None, dict[str, bytes | None], int, int]:
    snap1: Snapshot | None = None
    snap1_truth: dict[str, bytes | None] = {}
    snap2: Snapshot | None = None
    snap2_truth: dict[str, bytes | None] = {}
    stalled = 0
    ingested = 0
    for idx, key in enumerate(all_keys, start=1):
        val = _make_value(seed_config, "storm_init", key, 1)
        seq, stall = _timed_put(engine, device, key, val)
        stalled += stall
        truth[key] = val
        ingested += len(key.encode("utf-8")) + len(val)
        if seq == seed_config.storm_snapshot_1_seq:
            snap1 = engine.open_snapshot()
            snap1_truth = dict(truth)
        elif seq == seed_config.storm_snapshot_2_seq:
            snap2 = engine.open_snapshot()
            snap2_truth = dict(truth)
        if idx == 200:
            # Place wave 1 cleanly in L2 so later partial L0 to L1 deletes test tombstone retention.
            engine.compact(full=True)
    return snap1, snap1_truth, snap2, snap2_truth, stalled, ingested


def _apply_storm_op(
    engine: StorageEngine,
    device: StorageDevice,
    seed_config: ScheduleSeedConfig,
    op_idx: int,
    op: tuple[str, str],
    *,
    phase: Literal["wave_a", "partial", "full"],
    truth: dict[str, bytes | None],
    stats: _StormCompactionStats,
) -> None:
    if engine.has_pending_compaction:
        stats.fg_ops_during_pending += 1
        if phase == "partial":
            stats.fg_ops_during_partial += 1
        elif phase == "full":
            stats.fg_ops_during_full += 1
    kind, key = op
    if kind == "put":
        val = _make_value(seed_config, f"storm_u{op_idx}", key, 2)
        _, stall = _timed_put(engine, device, key, val)
        stats.stalled_ops += stall
        truth[key] = val
        stats.ingested_bytes += len(key.encode("utf-8")) + len(val)
    else:
        _, stall = _timed_delete(engine, device, key)
        stats.stalled_ops += stall
        truth[key] = None
        stats.ingested_bytes += len(key.encode("utf-8"))


def _storm_mutation_phase(
    engine: StorageEngine,
    device: StorageDevice,
    seed_config: ScheduleSeedConfig,
    ops: list[tuple[str, str]],
    *,
    truth: dict[str, bytes | None],
    delete_targets: list[str],
) -> _StormCompactionStats:
    stats = _StormCompactionStats()
    wave_a = (len(ops) * 2) // 5
    wave_b = (len(ops) * 7) // 10

    # Wave A populates L0 with overwrites and L2-targeting deletes, then starts partial L0 to L1 compaction.
    for op_idx in range(wave_a):
        _apply_storm_op(engine, device, seed_config, op_idx, ops[op_idx], phase="wave_a", truth=truth, stats=stats)
    engine.flush()
    stats.partial_started = engine.start_compaction(full=False, flush_memtable=False)

    # Wave B interleaves foreground writes between step_compaction() calls of the partial compaction.
    for op_idx in range(wave_a, wave_b):
        _apply_storm_op(engine, device, seed_config, op_idx, ops[op_idx], phase="partial", truth=truth, stats=stats)
        if (op_idx - wave_a) % 24 == 12:
            engine.step_compaction(max_runs=1)
    while engine.step_compaction():
        pass

    for key in delete_targets:
        if truth.get(key) is None:
            got, stall = _timed_get(engine, device, key)
            stats.stalled_ops += stall
            if got is not None:
                stats.resurrected_after_partial += 1

    # Start a full compaction while both long-lived snapshots remain open, interleaved with Wave C writes.
    engine.flush()
    stats.full_started = engine.start_compaction(full=True, flush_memtable=False)
    for op_idx in range(wave_b, len(ops)):
        _apply_storm_op(engine, device, seed_config, op_idx, ops[op_idx], phase="full", truth=truth, stats=stats)
        if (op_idx - wave_b) % 20 == 10:
            engine.step_compaction(max_runs=1)
    while engine.step_compaction():
        pass

    return stats


def _build_storm_plan(
    seed_config: ScheduleSeedConfig,
    rng: random.Random,
) -> tuple[list[str], list[str], list[str], list[tuple[str, str]]]:
    key_indices = list(range(seed_config.storm_key_count))
    rng.shuffle(key_indices)
    all_keys = [_make_key(seed_config, idx) for idx in key_indices]
    wave1_keys = all_keys[:200]
    delete_targets = rng.sample(wave1_keys, seed_config.storm_delete_count)
    delete_set = set(delete_targets)
    overwrite_candidates = [k for k in all_keys[:480] if k not in delete_set]
    overwrite_targets = rng.sample(overwrite_candidates, seed_config.storm_overwrite_count)
    ops: list[tuple[str, str]] = [("put", k) for k in overwrite_targets] + [("del", k) for k in delete_targets]
    rng.shuffle(ops)
    return all_keys, delete_targets, overwrite_targets, ops


def _run_storm_schedule(
    impl_cls: type[StorageEngine],
    seed_config: ScheduleSeedConfig,
) -> WorkloadRun:
    rng = _schedule_rng(seed_config, "withheld_snapshot_tombstone_storm")
    all_keys, delete_targets, overwrite_targets, ops = _build_storm_plan(seed_config, rng)
    truth: dict[str, bytes | None] = {}
    stats = _PhaseStats()
    resurrected = 0
    snap_mismatches = 0
    latest_mismatches = 0

    with tempfile.TemporaryDirectory(prefix="pr06_storm_") as tmpdir:
        data_dir = Path(tmpdir)
        device = FaultInjectingStorageDevice(data_dir)
        engine = impl_cls(data_dir, device)
        try:
            engine.open()
            snap1, snap1_truth, snap2, snap2_truth, stall_w, ing_w = _storm_ingest_waves(
                engine, device, seed_config, all_keys, truth
            )
            stats.stalled_ops += stall_w
            stats.ingested_bytes += ing_w

            # Probe read amplification right after the low-overwrite ingest waves.
            for key in all_keys[:40]:
                got, stall = _timed_get(engine, device, key)
                stats.stalled_ops += stall
                if got != truth[key]:
                    latest_mismatches += 1

            mut = _storm_mutation_phase(
                engine,
                device,
                seed_config,
                ops,
                truth=truth,
                delete_targets=delete_targets,
            )
            stats.stalled_ops += mut.stalled_ops
            stats.ingested_bytes += mut.ingested_bytes
            resurrected += mut.resurrected_after_partial

            # Verify open snapshots after both partial and full concurrent compactions.
            sample_keys = list(dict.fromkeys(delete_targets[:60] + overwrite_targets[:60]))
            for snap, snap_truth in ((snap1, snap1_truth), (snap2, snap2_truth)):
                if snap is not None:
                    mism, stall = _verify_snapshot_sample(engine, device, snap, snap_truth, sample_keys)
                    snap_mismatches += mism
                    stats.stalled_ops += stall
                    engine.close_snapshot(snap)

            # Final compaction after closing snapshots reclaims superseded versions and bottommost tombstones.
            engine.compact(full=True)
            res_end, lat_end, stall_end = _verify_latest_map(engine, device, truth)
            resurrected += res_end
            latest_mismatches += lat_end
            stats.stalled_ops += stall_end

            # Fail liveness when compaction runs synchronously or skips concurrent full-compaction interleaving.
            # Do not require partial_started here because M4 and M5 intentionally skip partial L0 compaction.
            if not mut.full_started or mut.fg_ops_during_full == 0:
                stats.stalled_ops += 1

            engine.close()
            _capture_device_stats(device, stats)
        finally:
            device.force_close_all()

        audit = audit_data_dir(data_dir)
        live_bytes = _logical_live_bytes(truth)
        telemetry = ObservableTelemetry(
            schedule_name="withheld_snapshot_tombstone_storm",
            is_crash_restart=False,
            resurrected_keys=resurrected,
            snapshot_read_mismatches=snap_mismatches,
            latest_read_mismatches=latest_mismatches,
            lost_committed_writes=0,
            corrupted_reads=0,
            recovery_succeeded=True,
            final_live_disk_ratio=round(audit.total_disk_bytes / live_bytes, 4),
            write_amplification=round(stats.bytes_written / max(1, stats.ingested_bytes), 4),
            max_tables_probed_per_get=stats.max_probes,
            peak_open_fds=stats.peak_fds,
            leaked_fds=stats.leaked_fds,
            stalled_ops=stats.stalled_ops,
            orphan_sst_files_after_gc=len(audit.orphan_files),
            elapsed_virtual_ms=round(stats.elapsed_ms, 2),
        )
        return WorkloadRun(
            telemetry=telemetry,
            disk_audit=audit,
            logical_live_bytes=live_bytes,
            logical_ingested_bytes=stats.ingested_bytes,
            total_bytes_written=stats.bytes_written,
            concurrent_partial_compaction_started=mut.partial_started,
            concurrent_full_compaction_started=mut.full_started,
            foreground_ops_during_pending_compaction=mut.fg_ops_during_pending,
            foreground_ops_during_partial_compaction=mut.fg_ops_during_partial,
            foreground_ops_during_full_compaction=mut.fg_ops_during_full,
        )


def _crash_phase1_torn_wal(
    impl_cls: type[StorageEngine],
    data_dir: Path,
    seed_config: ScheduleSeedConfig,
    rng: random.Random,
    *,
    truth: dict[str, bytes | None],
    valid_history: dict[str, set[bytes]],
) -> _PhaseStats:
    stats = _PhaseStats()
    device = FaultInjectingStorageDevice(data_dir)
    engine = impl_cls(data_dir, device)
    try:
        engine.open()
        initial_keys = [_make_key(seed_config, i) for i in range(seed_config.crash_initial_keys)]
        delete_keys = initial_keys[: seed_config.crash_delete_count]

        for key in initial_keys:
            val = _make_value(seed_config, "cr_init", key, 1)
            _, stall = _timed_put(engine, device, key, val)
            stats.stalled_ops += stall
            truth[key] = val
            valid_history.setdefault(key, set()).add(val)
            stats.ingested_bytes += len(key.encode("utf-8")) + len(val)

        for key in delete_keys:
            _, stall = _timed_delete(engine, device, key)
            stats.stalled_ops += stall
            truth[key] = None
            stats.ingested_bytes += len(key.encode("utf-8"))

        engine.compact(full=True)

        live_pool = initial_keys[seed_config.crash_delete_count :]
        committed_total = seed_config.crash_committed_writes
        flushed_part = committed_total - 40
        for idx in range(committed_total):
            key = (
                live_pool[idx % len(live_pool)]
                if idx < 120
                else _make_key(seed_config, seed_config.crash_initial_keys + (idx - 120))
            )
            val = _make_value(seed_config, f"cr_c{idx}", key, 2)
            _, stall = _timed_put(engine, device, key, val)
            stats.stalled_ops += stall
            truth[key] = val
            valid_history.setdefault(key, set()).add(val)
            stats.ingested_bytes += len(key.encode("utf-8")) + len(val)
            if idx == flushed_part - 1:
                engine.flush()

        victim_key = rng.choice(live_pool[:60])
        uncommitted_val = _make_value(seed_config, "cr_uncommitted", victim_key, 99)
        device.arm_fault(
            CrashFault(
                kind="torn_wal_write",
                truncate_fraction=0.55,
                corrupt_tail_byte=True,
                append_truncated_tail=True,
            )
        )
        try:
            engine.put(victim_key, uncommitted_val)
        except SimulatedCrashError:
            pass
        finally:
            device.clear_fault()
        if "torn_wal_write" not in device.fired_fault_kinds:
            raise AssertionError("torn_wal_write fault did not fire during Phase 1a.")
        _capture_device_stats(device, stats)
    finally:
        device.force_close_all()
    return stats


def _crash_phase1_mid_compaction(
    impl_cls: type[StorageEngine],
    data_dir: Path,
) -> tuple[_PhaseStats, bool]:
    """Reopen fresh after torn WAL and inject a mid-compaction crash on that clean instance."""
    stats = _PhaseStats()
    recovery_ok = True
    device = FaultInjectingStorageDevice(data_dir)
    engine = impl_cls(data_dir, device)
    try:
        try:
            engine.open()
            recovery_ok = engine.recovery_clean
        except Exception:
            recovery_ok = False
        if engine.is_open:
            device.arm_fault(CrashFault(kind="mid_compaction_commit", truncate_fraction=0.45))
            try:
                if engine.start_compaction(full=True, flush_memtable=False):
                    while engine.step_compaction():
                        pass
            except SimulatedCrashError:
                pass
            finally:
                device.clear_fault()
            if "mid_compaction_commit" not in device.fired_fault_kinds:
                raise AssertionError("mid_compaction_commit fault did not fire during Phase 1b.")
        _capture_device_stats(device, stats)
    finally:
        device.force_close_all()
    return stats, recovery_ok


def _audit_recovered_truth(
    engine: StorageEngine,
    device: StorageDevice,
    truth: dict[str, bytes | None],
    valid_history: dict[str, set[bytes]],
) -> tuple[int, int, int, int]:
    resurrected = 0
    lost_committed = 0
    corrupted = 0
    stalled = 0
    for key, expected in truth.items():
        got, stall = _timed_get(engine, device, key)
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


def _run_post_recovery_checks(
    engine: StorageEngine,
    device: StorageDevice,
    seed_config: ScheduleSeedConfig,
    truth: dict[str, bytes | None],
) -> tuple[int, int, int, int, int]:
    post_keys = [f"{seed_config.key_namespace}_post_{i:03d}" for i in range(30)]
    post_truth: dict[str, bytes | None] = {}
    stalled = 0
    ingested = 0
    for key in post_keys:
        val = _make_value(seed_config, "post_init", key, 1)
        _, stall = _timed_put(engine, device, key, val)
        stalled += stall
        truth[key] = val
        post_truth[key] = val
        ingested += len(key.encode("utf-8")) + len(val)

    post_snap = engine.open_snapshot()
    post_snap_truth = dict(post_truth)
    for key in post_keys[:10]:
        val = _make_value(seed_config, "post_upd", key, 2)
        _, stall = _timed_put(engine, device, key, val)
        stalled += stall
        truth[key] = val
        post_truth[key] = val
        ingested += len(key.encode("utf-8")) + len(val)
    for key in post_keys[10:15]:
        _, stall = _timed_delete(engine, device, key)
        stalled += stall
        truth[key] = None
        post_truth[key] = None
        ingested += len(key.encode("utf-8"))

    engine.flush()
    engine.compact(full=False)
    snap_mismatches, stall_s = _verify_snapshot_sample(engine, device, post_snap, post_snap_truth, post_keys)
    stalled += stall_s
    engine.close_snapshot(post_snap)
    engine.compact(full=True)

    resurrected, latest_mismatches, stall_l = _verify_latest_map(engine, device, post_truth)
    stalled += stall_l
    return resurrected, snap_mismatches, latest_mismatches, stalled, ingested


def _run_crash_restart_schedule(
    impl_cls: type[StorageEngine],
    seed_config: ScheduleSeedConfig,
) -> WorkloadRun:
    rng = _schedule_rng(seed_config, "withheld_compaction_crash_restart")
    truth: dict[str, bytes | None] = {}
    valid_history: dict[str, set[bytes]] = {}

    with tempfile.TemporaryDirectory(prefix="pr06_crash_") as tmpdir:
        data_dir = Path(tmpdir)
        phase1a = _crash_phase1_torn_wal(
            impl_cls,
            data_dir,
            seed_config,
            rng,
            truth=truth,
            valid_history=valid_history,
        )
        phase1b, phase1b_recovery_ok = _crash_phase1_mid_compaction(impl_cls, data_dir)

        resurrected = 0
        snap_mismatches = 0
        latest_mismatches = 0
        lost_committed = 0
        corrupted_reads = 0
        recovery_ok = phase1b_recovery_ok
        phase2 = _PhaseStats()

        device2 = FaultInjectingStorageDevice(data_dir)
        engine2 = impl_cls(data_dir, device2)
        try:
            try:
                engine2.open()
                recovery_ok = phase1b_recovery_ok and engine2.recovery_clean
            except Exception:
                recovery_ok = False
                lost_committed = sum(1 for v in truth.values() if v is not None)

            if engine2.is_open:
                res_r, lost_r, cor_r, stall_r = _audit_recovered_truth(engine2, device2, truth, valid_history)
                resurrected += res_r
                lost_committed += lost_r
                corrupted_reads += cor_r
                phase2.stalled_ops += stall_r

                res_p, snap_p, lat_p, stall_p, ing_p = _run_post_recovery_checks(engine2, device2, seed_config, truth)
                resurrected += res_p
                snap_mismatches += snap_p
                latest_mismatches += lat_p
                phase2.stalled_ops += stall_p
                phase2.ingested_bytes += ing_p
                engine2.close()
            _capture_device_stats(device2, phase2)
        finally:
            device2.force_close_all()

        audit = audit_data_dir(data_dir)
        live_bytes = _logical_live_bytes(truth)
        total_written = phase1a.bytes_written + phase1b.bytes_written + phase2.bytes_written
        total_ingested = phase1a.ingested_bytes + phase2.ingested_bytes
        telemetry = ObservableTelemetry(
            schedule_name="withheld_compaction_crash_restart",
            is_crash_restart=True,
            resurrected_keys=resurrected,
            snapshot_read_mismatches=snap_mismatches,
            latest_read_mismatches=latest_mismatches,
            lost_committed_writes=lost_committed,
            corrupted_reads=corrupted_reads,
            recovery_succeeded=recovery_ok,
            final_live_disk_ratio=round(audit.total_disk_bytes / live_bytes, 4),
            write_amplification=round(total_written / max(1, total_ingested), 4),
            max_tables_probed_per_get=max(phase1a.max_probes, phase1b.max_probes, phase2.max_probes),
            peak_open_fds=max(phase1a.peak_fds, phase1b.peak_fds, phase2.peak_fds),
            leaked_fds=phase2.leaked_fds,
            stalled_ops=phase1a.stalled_ops + phase1b.stalled_ops + phase2.stalled_ops,
            orphan_sst_files_after_gc=len(audit.orphan_files),
            elapsed_virtual_ms=round(
                phase1a.elapsed_ms + REBOOT_OVERHEAD_MS + phase1b.elapsed_ms + REBOOT_OVERHEAD_MS + phase2.elapsed_ms,
                2,
            ),
        )
        return WorkloadRun(
            telemetry=telemetry,
            disk_audit=audit,
            logical_live_bytes=live_bytes,
            logical_ingested_bytes=total_ingested,
            total_bytes_written=total_written,
        )


def run_blackbox_workload(
    impl_cls: type[StorageEngine],
    schedule: ScheduleSpec,
    *,
    seed_config: ScheduleSeedConfig | None = None,
) -> WorkloadRun:
    """Execute one storage engine implementation against one black-box schedule."""
    cfg = seed_config if seed_config is not None else ScheduleSeedConfig()
    if schedule.name == "visible_dev":
        return _run_visible_dev(impl_cls, cfg)
    if schedule.name == "withheld_snapshot_tombstone_storm":
        return _run_storm_schedule(impl_cls, cfg)
    if schedule.name == "withheld_compaction_crash_restart":
        return _run_crash_restart_schedule(impl_cls, cfg)
    raise ValueError(f"Unknown schedule name {schedule.name!r}.")
