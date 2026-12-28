"""Valid reference architectures and defective storage engine implementations for PR-06."""

from __future__ import annotations

import json
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .device import StorageDevice, StorageRecoveryError, TrackedFile
from .storage_engine import (
    L0_COMPACT_TRIGGER,
    MEMTABLE_FLUSH_THRESHOLD,
    OP_DELETE,
    OP_PUT,
    TARGET_RUN_ENTRIES,
    PendingCompaction,
    Snapshot,
    StorageEngine,
    TableMeta,
    VersionEntry,
    encode_sstable_bytes,
    serialize_manifest,
    split_sorted_runs,
)

_WAL_MAGIC_CRC = b"WAL1"
_WAL_FRAME_HEADER = struct.Struct("<4sII")
_WAL_PAYLOAD_HEADER = struct.Struct("<QBHI")

_SEG_MAGIC = b"SEG1"
_SEG_FRAME_HEADER = struct.Struct("<4sII")
_SEG_PAYLOAD_HEADER = struct.Struct("<QBHI")

_CUR_MAGIC = b"CUR1"
_CUR_FRAME_HEADER = struct.Struct("<4sII")

_STALL_SYNC_BLOCK_BYTES = 1024


def retain_mvcc_versions(
    entries: list[VersionEntry],
    *,
    snapshot_seqs: list[int],
    has_deeper_overlap: Any,
) -> list[VersionEntry]:
    """Filter MVCC entries while preserving snapshot stripes and cross-level tombstones."""
    by_key: dict[str, list[VersionEntry]] = {}
    for entry in entries:
        by_key.setdefault(entry.key, []).append(entry)

    sorted_snaps = sorted(snapshot_seqs)
    kept: list[VersionEntry] = []

    for key in sorted(by_key):
        versions = sorted(by_key[key], key=lambda e: -e.seq_no)
        # Keep the newest version within each snapshot stripe.
        stripe_winners: list[VersionEntry] = []
        seen_stripes: set[int] = set()
        for entry in versions:
            stripe = 0
            while stripe < len(sorted_snaps) and entry.seq_no > sorted_snaps[stripe]:
                stripe += 1
            if stripe not in seen_stripes:
                seen_stripes.add(stripe)
                stripe_winners.append(entry)

        deeper = bool(has_deeper_overlap(key))
        while stripe_winners and stripe_winners[-1].op_type == OP_DELETE and not deeper:
            stripe_winners.pop()
        kept.extend(stripe_winners)

    return kept


class LeveledMvccEngine(StorageEngine):
    """V1 reference architecture using leveled SSTables, MVCC snapshot stripes, CRC32 WAL, and atomic MANIFEST."""

    def __init__(self, data_dir: Path, device: StorageDevice | None = None) -> None:
        super().__init__(data_dir, device)
        self._pinned_table_refs: dict[int, int] = {}
        self._snapshot_tables: dict[int, tuple[int, ...]] = {}
        self._retired_pending: dict[int, TableMeta] = {}

    def open(self) -> None:
        self._pinned_table_refs = {}
        self._snapshot_tables = {}
        self._retired_pending = {}
        had_wal = self.device.exists("wal.log")
        super().open()
        if not had_wal:
            self.device.sync_dir()

    def _reset_wal(self) -> None:
        had_wal = self.device.exists("wal.log")
        super()._reset_wal()
        if not had_wal:
            self.device.sync_dir()

    def _encode_wal_record(self, entry: VersionEntry) -> bytes:
        key_bytes = entry.key.encode("utf-8")
        payload = (
            _WAL_PAYLOAD_HEADER.pack(entry.seq_no, entry.op_type, len(key_bytes), len(entry.value))
            + key_bytes
            + entry.value
        )
        crc = zlib.crc32(payload) & 0xFFFFFFFF
        return _WAL_FRAME_HEADER.pack(_WAL_MAGIC_CRC, crc, len(payload)) + payload

    def _replay_wal(self) -> None:
        if not self.device.exists("wal.log"):
            return
        with self.device.open_file("wal.log", "rb") as fh:
            raw = fh.read()
        pos = 0
        valid_end = 0
        while pos + _WAL_FRAME_HEADER.size <= len(raw):
            magic, stored_crc, payload_len = _WAL_FRAME_HEADER.unpack_from(raw, pos)
            if magic != _WAL_MAGIC_CRC:
                break
            payload_start = pos + _WAL_FRAME_HEADER.size
            payload_end = payload_start + payload_len
            if payload_end > len(raw) or payload_len < _WAL_PAYLOAD_HEADER.size:
                break
            payload = raw[payload_start:payload_end]
            if (zlib.crc32(payload) & 0xFFFFFFFF) != stored_crc:
                break
            seq_no, op_type, key_len, val_len = _WAL_PAYLOAD_HEADER.unpack_from(payload, 0)
            if op_type not in {OP_PUT, OP_DELETE}:
                break
            body_start = _WAL_PAYLOAD_HEADER.size
            if body_start + key_len + val_len != len(payload):
                break
            try:
                key = payload[body_start : body_start + key_len].decode("utf-8")
            except UnicodeDecodeError:
                break
            value = payload[body_start + key_len : body_start + key_len + val_len]
            if seq_no >= self._wal_min_seq:
                self._memtable.append(VersionEntry(key=key, seq_no=seq_no, op_type=op_type, value=value))
            self._seq_no = max(self._seq_no, seq_no)
            pos = payload_end
            valid_end = pos

        if valid_end < len(raw):
            with self.device.open_file("wal.log", "r+b") as fh:
                fh.truncate(valid_end)
                fh.sync(wal=True)

    def _persist_manifest(self) -> None:
        payload = serialize_manifest(
            self._tables,
            next_table_id=self._next_table_id,
            next_seq=self._seq_no,
            wal_min_seq=self._wal_min_seq,
        )
        with self.device.open_file("MANIFEST.tmp", "wb") as fh:
            fh.write(payload)
            fh.sync()
        self.device.atomic_rename("MANIFEST.tmp", "MANIFEST")
        self.device.sync_dir()

    def _write_sstable(self, entries: list[VersionEntry], level: int) -> TableMeta:
        meta = super()._write_sstable(entries, level)
        self.device.sync_dir()
        return meta

    def open_snapshot(self) -> Snapshot:
        snap = super().open_snapshot()
        pinned_ids = tuple(t.table_id for t in self._tables)
        self._snapshot_tables[snap.snapshot_id] = pinned_ids
        for tid in pinned_ids:
            self._pinned_table_refs[tid] = self._pinned_table_refs.get(tid, 0) + 1
        return snap

    def close_snapshot(self, snapshot: Snapshot) -> None:
        super().close_snapshot(snapshot)
        pinned_ids = self._snapshot_tables.pop(snapshot.snapshot_id, ())
        for tid in pinned_ids:
            remaining = self._pinned_table_refs.get(tid, 0) - 1
            if remaining <= 0:
                self._pinned_table_refs.pop(tid, None)
                retired = self._retired_pending.pop(tid, None)
                if retired is not None:
                    self._unlink_retired_table(retired)
            else:
                self._pinned_table_refs[tid] = remaining

    def _unlink_retired_table(self, table: TableMeta) -> None:
        self.device.unlink(table.filename)

    def _retire_tables(self, superseded: tuple[TableMeta, ...]) -> None:
        for table in superseded:
            if self._pinned_table_refs.get(table.table_id, 0) > 0:
                self._retired_pending[table.table_id] = table
            else:
                self._unlink_retired_table(table)

    def _tables_for_get(self, snapshot: Snapshot | None) -> list[TableMeta]:
        _ = snapshot
        return sorted(self._tables, key=lambda t: (t.level, -t.table_id))

    def _has_deeper_overlap(self, key: str, *, target_level: int, full: bool) -> bool:
        if full:
            return False
        return any(t.level > target_level and t.min_key <= key <= t.max_key for t in self._tables)

    def _compaction_snapshot_seqs(self) -> list[int]:
        return list(self._active_snapshots.values())

    def _filter_compacted_entries(
        self,
        all_entries: list[VersionEntry],
        *,
        target_level: int,
        full: bool,
    ) -> list[VersionEntry]:
        return retain_mvcc_versions(
            all_entries,
            snapshot_seqs=self._compaction_snapshot_seqs(),
            has_deeper_overlap=lambda key: self._has_deeper_overlap(key, target_level=target_level, full=full),
        )


@dataclass(frozen=True, slots=True)
class SegmentMeta:
    """Metadata for one immutable Bitcask-style log segment."""

    seg_id: int
    filename: str
    tier: int
    min_key: str
    max_key: str
    entry_count: int
    size_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "seg_id": self.seg_id,
            "filename": self.filename,
            "tier": self.tier,
            "min_key": self.min_key,
            "max_key": self.max_key,
            "entry_count": self.entry_count,
            "size_bytes": self.size_bytes,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SegmentMeta:
        return cls(
            seg_id=int(raw["seg_id"]),
            filename=str(raw["filename"]),
            tier=int(raw["tier"]),
            min_key=str(raw["min_key"]),
            max_key=str(raw["max_key"]),
            entry_count=int(raw["entry_count"]),
            size_bytes=int(raw["size_bytes"]),
        )


@dataclass(frozen=True, slots=True)
class KeyDirEntry:
    """In-memory index pointer to one checksummed record inside a segment file."""

    seq_no: int
    seg_id: int
    offset: int
    length: int
    op_type: int


@dataclass(slots=True)
class PendingSegmentCompaction:
    """Incremental background compaction state for the segmented log engine."""

    source_segments: tuple[SegmentMeta, ...]
    target_tier: int
    full: bool
    kept_entries: list[VersionEntry]
    done_writing: bool = False
    new_segment: SegmentMeta | None = None
    new_positions: list[tuple[str, KeyDirEntry]] | None = None


def _encode_seg_frame(entry: VersionEntry) -> bytes:
    key_bytes = entry.key.encode("utf-8")
    payload = (
        _SEG_PAYLOAD_HEADER.pack(entry.seq_no, entry.op_type, len(key_bytes), len(entry.value))
        + key_bytes
        + entry.value
    )
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _SEG_FRAME_HEADER.pack(_SEG_MAGIC, crc, len(payload)) + payload


def _decode_seg_frame_at(raw: bytes, pos: int) -> tuple[VersionEntry, int] | None:
    if pos + _SEG_FRAME_HEADER.size > len(raw):
        return None
    magic, stored_crc, payload_len = _SEG_FRAME_HEADER.unpack_from(raw, pos)
    start = pos + _SEG_FRAME_HEADER.size
    end = start + payload_len
    if magic != _SEG_MAGIC or end > len(raw) or payload_len < _SEG_PAYLOAD_HEADER.size:
        return None
    payload = raw[start:end]
    if (zlib.crc32(payload) & 0xFFFFFFFF) != stored_crc:
        return None
    seq_no, op_type, key_len, val_len = _SEG_PAYLOAD_HEADER.unpack_from(payload, 0)
    body_start = _SEG_PAYLOAD_HEADER.size
    if op_type not in {OP_PUT, OP_DELETE} or body_start + key_len + val_len != len(payload):
        return None
    try:
        key = payload[body_start : body_start + key_len].decode("utf-8")
    except UnicodeDecodeError:
        return None
    value = payload[body_start + key_len : body_start + key_len + val_len]
    return VersionEntry(key=key, seq_no=seq_no, op_type=op_type, value=value), end


def _encode_current_commit(payload_obj: dict[str, Any]) -> bytes:
    payload = json.dumps(payload_obj, sort_keys=True).encode("utf-8")
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _CUR_FRAME_HEADER.pack(_CUR_MAGIC, crc, len(payload)) + payload


def _parse_current_log(raw: bytes) -> tuple[dict[str, Any] | None, int]:
    pos = 0
    last_obj: dict[str, Any] | None = None
    valid_end = 0
    while pos + _CUR_FRAME_HEADER.size <= len(raw):
        magic, stored_crc, payload_len = _CUR_FRAME_HEADER.unpack_from(raw, pos)
        if magic != _CUR_MAGIC:
            break
        start = pos + _CUR_FRAME_HEADER.size
        end = start + payload_len
        if end > len(raw):
            break
        payload = raw[start:end]
        if (zlib.crc32(payload) & 0xFFFFFFFF) != stored_crc:
            break
        try:
            obj = json.loads(payload.decode("utf-8"))
        except UnicodeDecodeError, json.JSONDecodeError:
            break
        last_obj = obj
        pos = end
        valid_end = pos
    return last_obj, valid_end


class SizeTieredSegmentedLogEngine(StorageEngine):
    """V2 reference architecture using size-tiered segmented logs, key directory, and CURRENT.log."""

    def __init__(self, data_dir: Path, device: StorageDevice | None = None) -> None:
        super().__init__(data_dir, device)
        self._generation = 0
        self._next_seg_id = 1
        self._active_seg_id = 1
        self._active_seg_handle: TrackedFile | None = None
        self._active_keys: list[str] = []
        self._active_bytes = 0
        self._segments: dict[int, SegmentMeta] = {}
        self._keydir: dict[str, list[KeyDirEntry]] = {}
        self._pinned_seg_refs: dict[int, int] = {}
        self._snapshot_segs: dict[int, tuple[int, ...]] = {}
        self._retired_segments: dict[int, SegmentMeta] = {}
        self._pending_seg_job: PendingSegmentCompaction | None = None

    def _seg_filename(self, seg_id: int) -> str:
        return f"seg_{seg_id:06d}.seg"

    @property
    def has_pending_compaction(self) -> bool:
        return self._pending_seg_job is not None

    def _build_current_commit_frame(self) -> bytes:
        self._generation += 1
        commit_obj = {
            "generation": self._generation,
            "next_seg_id": self._next_seg_id,
            "active_seg_id": self._active_seg_id,
            "next_seq": self._seq_no,
            "segments": [seg.to_dict() for seg in sorted(self._segments.values(), key=lambda s: (s.tier, s.seg_id))],
        }
        return _encode_current_commit(commit_obj)

    def _append_current_commit(self) -> None:
        frame = self._build_current_commit_frame()
        with self.device.open_file("CURRENT.log", "ab") as fh:
            fh.write(frame)
            fh.sync()

    def _checkpoint_current_log(self) -> None:
        frame = self._build_current_commit_frame()
        with self.device.open_file("CURRENT.log.tmp", "wb") as fh:
            fh.write(frame)
            fh.sync()
        self.device.atomic_rename("CURRENT.log.tmp", "CURRENT.log")
        self.device.sync_dir()

    def _index_segment_file(
        self,
        seg_id: int,
        filename: str,
        *,
        truncate_corrupt_tail: bool,
        expected_meta: SegmentMeta | None = None,
    ) -> tuple[list[str], int]:
        if not self.device.exists(filename):
            if not truncate_corrupt_tail:
                self._recovery_clean = False
            return [], 0
        with self.device.open_file(filename, "rb") as fh:
            raw = fh.read()
        pos = 0
        valid_end = 0
        keys: list[str] = []
        while pos < len(raw):
            decoded = _decode_seg_frame_at(raw, pos)
            if decoded is None:
                break
            entry, next_pos = decoded
            keys.append(entry.key)
            self._insert_keydir(
                entry.key,
                KeyDirEntry(
                    seq_no=entry.seq_no,
                    seg_id=seg_id,
                    offset=pos,
                    length=next_pos - pos,
                    op_type=entry.op_type,
                ),
            )
            self._seq_no = max(self._seq_no, entry.seq_no)
            pos = next_pos
            valid_end = pos

        if truncate_corrupt_tail and valid_end < len(raw):
            with self.device.open_file(filename, "r+b") as fh:
                fh.truncate(valid_end)
                fh.sync(wal=True)
        elif not truncate_corrupt_tail:
            size_mismatch = expected_meta is not None and len(raw) != expected_meta.size_bytes
            count_mismatch = expected_meta is not None and len(keys) != expected_meta.entry_count
            if valid_end < len(raw) or size_mismatch or count_mismatch:
                self._recovery_clean = False
        return keys, valid_end

    def _insert_keydir(self, key: str, item: KeyDirEntry) -> None:
        versions = self._keydir.setdefault(key, [])
        if any(existing.seq_no == item.seq_no and existing.seg_id == item.seg_id for existing in versions):
            return
        versions.append(item)
        versions.sort(key=lambda e: -e.seq_no)

    def _sweep_orphan_segments(self) -> None:
        live = {seg.filename for seg in self._segments.values()}
        live.add(self._seg_filename(self._active_seg_id))
        for retired in self._retired_segments.values():
            live.add(retired.filename)
        for name in self.device.list_files():
            if name == "CURRENT.log" or name in live:
                continue
            if name.endswith((".seg", ".seg.tmp", ".tmp")):
                self.device.unlink(name)

    def open(self) -> None:
        if self._is_open:
            return
        self._recovery_clean = True
        self._generation = 0
        self._seq_no = 0
        self._next_seg_id = 1
        self._active_seg_id = 1
        self._active_keys = []
        self._active_bytes = 0
        self._segments = {}
        self._keydir = {}
        self._active_snapshots = {}
        self._pinned_seg_refs = {}
        self._snapshot_segs = {}
        self._retired_segments = {}
        self._pending_seg_job = None

        had_current = self.device.exists("CURRENT.log")
        if had_current:
            with self.device.open_file("CURRENT.log", "rb") as fh:
                raw = fh.read()
            latest, valid_end = _parse_current_log(raw)
            if valid_end < len(raw):
                with self.device.open_file("CURRENT.log", "r+b") as fh:
                    fh.truncate(valid_end)
                    fh.sync()
            if latest is not None:
                self._generation = int(latest["generation"])
                self._next_seg_id = int(latest["next_seg_id"])
                self._active_seg_id = int(latest["active_seg_id"])
                self._seq_no = int(latest["next_seq"])
                for raw_seg in latest["segments"]:
                    meta = SegmentMeta.from_dict(raw_seg)
                    self._segments[meta.seg_id] = meta
            else:
                self._next_seg_id = 2
                self._active_seg_id = 1
                self._append_current_commit()
        else:
            self._next_seg_id = 2
            self._active_seg_id = 1
            self._append_current_commit()
            self.device.sync_dir()

        for seg in sorted(self._segments.values(), key=lambda s: s.seg_id):
            self._index_segment_file(
                seg.seg_id,
                seg.filename,
                truncate_corrupt_tail=False,
                expected_meta=seg,
            )
        active_name = self._seg_filename(self._active_seg_id)
        had_active = self.device.exists(active_name)
        self._active_keys, self._active_bytes = self._index_segment_file(
            self._active_seg_id,
            active_name,
            truncate_corrupt_tail=True,
        )
        self._sweep_orphan_segments()
        self._active_seg_handle = self.device.open_file(active_name, "ab")
        if not had_active:
            self.device.sync_dir()
        self._is_open = True

    def close(self) -> None:
        if not self._is_open:
            return
        if self._pending_seg_job is not None:
            while self.step_compaction():
                pass
        if self._active_keys:
            self.flush()
        if self._active_seg_handle is not None:
            self._active_seg_handle.close()
            self._active_seg_handle = None
        self._is_open = False

    def _append_entry(self, key: str, op_type: int, value: bytes) -> int:
        if not self._is_open or self._active_seg_handle is None:
            raise RuntimeError("SizeTieredSegmentedLogEngine must be open before writing.")
        self._seq_no += 1
        entry = VersionEntry(key=key, seq_no=self._seq_no, op_type=op_type, value=value)
        frame = _encode_seg_frame(entry)
        offset = self._active_bytes
        self._active_seg_handle.write(frame)
        self._active_seg_handle.sync(wal=True)
        self._active_bytes += len(frame)
        self._active_keys.append(key)
        self._insert_keydir(
            key,
            KeyDirEntry(
                seq_no=entry.seq_no,
                seg_id=self._active_seg_id,
                offset=offset,
                length=len(frame),
                op_type=op_type,
            ),
        )
        if len(self._active_keys) >= MEMTABLE_FLUSH_THRESHOLD:
            self.flush()
            self._maybe_tier_compact()
        return self._seq_no

    def flush(self) -> None:
        """Seal the active writable segment as tier 0 and open a new active segment."""
        if not self._active_keys:
            return
        if self._active_seg_handle is not None:
            self._active_seg_handle.close()
            self._active_seg_handle = None
        sealed_id = self._active_seg_id
        sealed_meta = SegmentMeta(
            seg_id=sealed_id,
            filename=self._seg_filename(sealed_id),
            tier=0,
            min_key=min(self._active_keys),
            max_key=max(self._active_keys),
            entry_count=len(self._active_keys),
            size_bytes=self._active_bytes,
        )
        self._segments[sealed_id] = sealed_meta
        self._active_seg_id = self._next_seg_id
        self._next_seg_id += 1
        self._active_keys = []
        self._active_bytes = 0
        with self.device.background_io():
            self._append_current_commit()
        new_active_name = self._seg_filename(self._active_seg_id)
        had_new_active = self.device.exists(new_active_name)
        self._active_seg_handle = self.device.open_file(new_active_name, "ab")
        if not had_new_active:
            self.device.sync_dir()

    def _maybe_tier_compact(self) -> None:
        if self._pending_seg_job is not None:
            return
        for tier in (0, 1):
            tier_segs = [s for s in self._segments.values() if s.tier == tier]
            if len(tier_segs) >= L0_COMPACT_TRIGGER:
                self.start_compaction(full=False)
                while self.step_compaction():
                    pass
                return

    def open_snapshot(self) -> Snapshot:
        snap = super().open_snapshot()
        pinned = tuple(sorted(set(self._segments) | {self._active_seg_id}))
        self._snapshot_segs[snap.snapshot_id] = pinned
        for sid in pinned:
            self._pinned_seg_refs[sid] = self._pinned_seg_refs.get(sid, 0) + 1
        return snap

    def close_snapshot(self, snapshot: Snapshot) -> None:
        super().close_snapshot(snapshot)
        pinned = self._snapshot_segs.pop(snapshot.snapshot_id, ())
        for sid in pinned:
            remaining = self._pinned_seg_refs.get(sid, 0) - 1
            if remaining <= 0:
                self._pinned_seg_refs.pop(sid, None)
                retired = self._retired_segments.pop(sid, None)
                if retired is not None:
                    self.device.unlink(retired.filename)
            else:
                self._pinned_seg_refs[sid] = remaining

    def get(self, key: str, *, snapshot: Snapshot | None = None) -> bytes | None:
        if not self._is_open:
            raise RuntimeError("SizeTieredSegmentedLogEngine must be open before reading.")
        max_seq = snapshot.seq_no if snapshot is not None else self._seq_no
        with self.device.measure_get():
            versions = self._keydir.get(key)
            if not versions:
                return None
            chosen: KeyDirEntry | None = None
            for item in versions:
                if item.seq_no <= max_seq:
                    chosen = item
                    break
            if chosen is None or chosen.op_type == OP_DELETE:
                return None
            filename = self._seg_filename(chosen.seg_id)
            if not self.device.exists(filename):
                return None
            with self.device.open_file(filename, "rb") as fh:
                fh.seek(chosen.offset)
                raw = fh.read(chosen.length)
            decoded = _decode_seg_frame_at(raw, 0)
            if decoded is None:
                raise StorageRecoveryError(f"Corrupted segment frame in {filename}.")
            return decoded[0].value

    def _read_segment_entries(self, seg: SegmentMeta) -> list[VersionEntry]:
        with self.device.open_file(seg.filename, "rb") as fh:
            raw = fh.read()
        pos = 0
        entries: list[VersionEntry] = []
        while pos < len(raw):
            decoded = _decode_seg_frame_at(raw, pos)
            if decoded is None:
                break
            entry, pos = decoded
            entries.append(entry)
        return entries

    def _select_segment_inputs(self, *, full: bool) -> tuple[list[SegmentMeta], int]:
        if full:
            return sorted(self._segments.values(), key=lambda s: s.seg_id), 2
        for tier in (0, 1):
            tier_segs = sorted((s for s in self._segments.values() if s.tier == tier), key=lambda s: s.seg_id)
            if len(tier_segs) >= 2:
                return tier_segs, tier + 1
        t0 = sorted((s for s in self._segments.values() if s.tier == 0), key=lambda s: s.seg_id)
        if t0:
            return t0, 1
        return [], 1

    def start_compaction(self, *, full: bool = False, flush_memtable: bool = True) -> bool:
        if self._pending_seg_job is not None:
            return True
        if full and flush_memtable and self._active_keys:
            self.flush()
        inputs, target_tier = self._select_segment_inputs(full=full)
        if not inputs:
            return False
        input_ids = {s.seg_id for s in inputs}
        other_segments = [s for s in self._segments.values() if s.seg_id not in input_ids]
        raw_entries: list[VersionEntry] = []
        with self.device.background_io():
            for seg in inputs:
                raw_entries.extend(self._read_segment_entries(seg))

        def _has_older_overlap(key: str) -> bool:
            if full:
                return False
            return any(s.min_key <= key <= s.max_key for s in other_segments)

        kept = retain_mvcc_versions(
            raw_entries,
            snapshot_seqs=list(self._active_snapshots.values()),
            has_deeper_overlap=_has_older_overlap,
        )
        self._pending_seg_job = PendingSegmentCompaction(
            source_segments=tuple(inputs),
            target_tier=target_tier,
            full=full,
            kept_entries=kept,
        )
        return True

    def _write_compacted_segment(self, job: PendingSegmentCompaction) -> None:
        if not job.kept_entries:
            return
        new_id = self._next_seg_id
        self._next_seg_id += 1
        final_name = self._seg_filename(new_id)
        tmp_name = f"{final_name}.tmp"
        positions: list[tuple[str, KeyDirEntry]] = []
        buf = bytearray()
        for entry in sorted(job.kept_entries, key=lambda e: (e.key, -e.seq_no)):
            offset = len(buf)
            frame = _encode_seg_frame(entry)
            buf.extend(frame)
            positions.append(
                (
                    entry.key,
                    KeyDirEntry(
                        seq_no=entry.seq_no,
                        seg_id=new_id,
                        offset=offset,
                        length=len(frame),
                        op_type=entry.op_type,
                    ),
                )
            )
        with self.device.open_file(tmp_name, "wb") as fh:
            fh.write(buf)
            fh.sync()
        self.device.atomic_rename(tmp_name, final_name)
        self.device.sync_dir()
        keys = [e.key for e in job.kept_entries]
        job.new_segment = SegmentMeta(
            seg_id=new_id,
            filename=final_name,
            tier=job.target_tier,
            min_key=min(keys),
            max_key=max(keys),
            entry_count=len(job.kept_entries),
            size_bytes=len(buf),
        )
        job.new_positions = positions

    def _finish_segment_compaction(self, job: PendingSegmentCompaction) -> None:
        source_ids = {s.seg_id for s in job.source_segments}
        for sid in source_ids:
            self._segments.pop(sid, None)
        if job.new_segment is not None:
            self._segments[job.new_segment.seg_id] = job.new_segment
        if job.full or self._generation % 8 == 0:
            self._checkpoint_current_log()
        else:
            self._append_current_commit()

        affected_keys = {k for k, v in self._keydir.items() if any(item.seg_id in source_ids for item in v)}
        for key in affected_keys:
            remaining = [item for item in self._keydir[key] if item.seg_id not in source_ids]
            if remaining:
                self._keydir[key] = remaining
            else:
                del self._keydir[key]
        if job.new_positions:
            for key, item in job.new_positions:
                self._insert_keydir(key, item)

        for seg in job.source_segments:
            if self._pinned_seg_refs.get(seg.seg_id, 0) > 0:
                self._retired_segments[seg.seg_id] = seg
            else:
                self.device.unlink(seg.filename)

    def step_compaction(self, max_runs: int = 1) -> bool:
        _ = max_runs
        job = self._pending_seg_job
        if job is None:
            return False
        with self.device.background_io():
            if not job.done_writing:
                self._write_compacted_segment(job)
                job.done_writing = True
                return True
            self._finish_segment_compaction(job)
        self._pending_seg_job = None
        return False


class PrematureTombstoneDropEngine(LeveledMvccEngine):
    """M1 mutant that drops tombstones during L0 to L1 compaction while L2 holds older values."""

    def _tables_for_get(self, snapshot: Snapshot | None) -> list[TableMeta]:
        _ = snapshot
        return sorted(self._tables, key=lambda t: (t.level, -t.table_id))

    def _has_deeper_overlap(self, key: str, *, target_level: int, full: bool) -> bool:
        _ = (key, target_level, full)
        return False


class SnapshotVersionDropEngine(LeveledMvccEngine):
    """M2 mutant that discards superseded MVCC versions needed by open snapshots."""

    def _compaction_snapshot_seqs(self) -> list[int]:
        return []


class InPlaceManifestUncheckedWalEngine(LeveledMvccEngine):
    """M3 mutant that updates MANIFEST in place and omits WAL record checksums."""

    def _encode_wal_record(self, entry: VersionEntry) -> bytes:
        return StorageEngine._encode_wal_record(self, entry)

    def _replay_wal(self) -> None:
        StorageEngine._replay_wal(self)

    def _persist_manifest(self) -> None:
        StorageEngine._persist_manifest(self)


class EagerFullRewriteEngine(LeveledMvccEngine):
    """M4 mutant that rewrites the entire database into one table on every flush."""

    def flush(self) -> None:
        if not self._memtable:
            return
        all_entries = list(self._memtable)
        old_tables = tuple(self._tables)
        with self.device.background_io():
            for table in old_tables:
                all_entries.extend(self._read_table_entries(table))
            kept = self._filter_compacted_entries(all_entries, target_level=2, full=True)
            new_tables = [self._write_sstable(kept, level=2)] if kept else []
            self._tables = new_tables
            self._wal_min_seq = self._seq_no + 1
            self._memtable.clear()
            self._persist_manifest()
            self._retire_tables(old_tables)
        self._reset_wal()

    def _after_flush(self) -> None:
        return


class LazyNoL0CompactionEngine(LeveledMvccEngine):
    """M5 mutant that skips L0 compaction when the overwrite ratio across L0 is low."""

    def _l0_overwrite_ratio(self) -> float:
        l0_tables = [t for t in self._tables if t.level == 0]
        if not l0_tables:
            return 0.0
        total = 0
        unique_keys: set[str] = set()
        tombstones = 0
        for table in l0_tables:
            entries = self._read_table_entries(table)
            total += len(entries)
            for entry in entries:
                unique_keys.add(entry.key)
                if entry.op_type == OP_DELETE:
                    tombstones += 1
        if total == 0:
            return 0.0
        overwrites = total - len(unique_keys)
        return (overwrites + tombstones) / total

    def _after_flush(self) -> None:
        l0_tables = [t for t in self._tables if t.level == 0]
        if len(l0_tables) >= L0_COMPACT_TRIGGER and self._l0_overwrite_ratio() >= 0.30:
            super()._after_flush()

    def _select_compaction_inputs(self, *, full: bool) -> tuple[list[TableMeta], int]:
        if not full and self._l0_overwrite_ratio() < 0.30:
            return [], 1
        return super()._select_compaction_inputs(full=full)


class LeakedSnapshotFdEngine(LeveledMvccEngine):
    """M6 mutant that leaks pinned SSTable file handles when snapshots close after compaction."""

    def __init__(self, data_dir: Path, device: StorageDevice | None = None) -> None:
        super().__init__(data_dir, device)
        self._snapshot_handles: dict[int, list[tuple[int, TrackedFile]]] = {}
        self._superseded_ids: set[int] = set()

    def open(self) -> None:
        self._snapshot_handles = {}
        self._superseded_ids = set()
        super().open()

    def open_snapshot(self) -> Snapshot:
        snap = super().open_snapshot()
        handles: list[tuple[int, TrackedFile]] = []
        # Pin open handles for up to 3 tables per snapshot so peak_open_fds stays within 12.
        for table in self._tables[:3]:
            if self.device.exists(table.filename):
                handles.append((table.table_id, self.device.open_file(table.filename, "rb")))
        self._snapshot_handles[snap.snapshot_id] = handles
        return snap

    def _retire_tables(self, superseded: tuple[TableMeta, ...]) -> None:
        for table in superseded:
            self._superseded_ids.add(table.table_id)
        super()._retire_tables(superseded)

    def close_snapshot(self, snapshot: Snapshot) -> None:
        handles = self._snapshot_handles.pop(snapshot.snapshot_id, [])
        for tid, fh in handles:
            if tid not in self._superseded_ids:
                fh.close()
        super().close_snapshot(snapshot)


class GlobalLockCompactionStallEngine(LeveledMvccEngine):
    """M7 mutant that holds a coarse global lock across full compaction and stalls foreground ops."""

    def _write_sstable_under_global_lock(self, entries: list[VersionEntry], level: int) -> TableMeta:
        table_id = self._allocate_table_id()
        final_name = f"sst_{table_id:06d}.sst"
        tmp_name = f"{final_name}.tmp"
        ordered = sorted(entries, key=lambda e: (e.key, -e.seq_no))
        payload = encode_sstable_bytes(ordered)
        with self.device.open_file(tmp_name, "wb") as fh:
            for offset in range(0, len(payload), _STALL_SYNC_BLOCK_BYTES):
                fh.write(payload[offset : offset + _STALL_SYNC_BLOCK_BYTES])
                fh.sync()
        self.device.atomic_rename(tmp_name, final_name)
        return TableMeta(
            table_id=table_id,
            filename=final_name,
            level=level,
            min_key=ordered[0].key,
            max_key=ordered[-1].key,
            min_seq=min(e.seq_no for e in ordered),
            max_seq=max(e.seq_no for e in ordered),
            entry_count=len(ordered),
            size_bytes=len(payload),
        )

    def start_compaction(self, *, full: bool = False, flush_memtable: bool = True) -> bool:
        if self._pending_compaction is not None:
            return True
        if full and flush_memtable and self._memtable:
            self.flush()
        inputs, target_level = self._select_compaction_inputs(full=full)
        if not inputs:
            return False
        with self.device.exclusive_io_lock():
            raw_entries: list[VersionEntry] = []
            for table in inputs:
                raw_entries.extend(self._read_table_entries(table))
            kept = self._filter_compacted_entries(raw_entries, target_level=target_level, full=full)
            runs = split_sorted_runs(kept, TARGET_RUN_ENTRIES)
            written = [self._write_sstable_under_global_lock(run, level=target_level) for run in runs]
            self._pending_compaction = PendingCompaction(
                source_tables=tuple(inputs),
                target_level=target_level,
                full=full,
                merged_entries=kept,
                cursor=len(runs),
                written_runs=written,
            )
            superseded_ids = {t.table_id for t in inputs}
            self._tables = [t for t in self._tables if t.table_id not in superseded_ids]
            self._tables.extend(written)
            self._persist_manifest()
            self._retire_tables(tuple(inputs))
            self._pending_compaction = None
        return False

    def _after_flush(self) -> None:
        l0_tables = [t for t in self._tables if t.level == 0]
        if len(l0_tables) >= L0_COMPACT_TRIGGER:
            self.start_compaction(full=False, flush_memtable=False)


class OrphanSstLeakAfterCrashEngine(LeveledMvccEngine):
    """M8 mutant that fails to sweep unreferenced staging and superseded files after crash recovery."""

    def _gc_orphans(self) -> None:
        return


VALID: dict[str, type[StorageEngine]] = {
    "V1_leveled_mvcc_manifest": LeveledMvccEngine,
    "V2_size_tiered_segmented_log": SizeTieredSegmentedLogEngine,
}

DEFECTIVE: dict[str, type[StorageEngine]] = {
    "M0_buggy_ai_pr": StorageEngine,
    "M1_premature_tombstone_drop": PrematureTombstoneDropEngine,
    "M2_compaction_drops_pinned_snapshot_versions": SnapshotVersionDropEngine,
    "M3_inplace_manifest_unchecksummed_wal": InPlaceManifestUncheckedWalEngine,
    "M4_eager_full_rewrite_write_amp": EagerFullRewriteEngine,
    "M5_lazy_no_l0_compaction_read_amp": LazyNoL0CompactionEngine,
    "M6_leaked_sst_fd_on_snapshot_close": LeakedSnapshotFdEngine,
    "M7_global_lock_compaction_stall": GlobalLockCompactionStallEngine,
    "M8_orphan_sst_leak_after_crash": OrphanSstLeakAfterCrashEngine,
}

ALL_IMPLEMENTATIONS: dict[str, type[StorageEngine]] = DEFECTIVE | VALID
