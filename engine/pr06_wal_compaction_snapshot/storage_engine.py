"""Embedded log-structured KV engine with WAL, SSTables, compaction, and snapshots."""

from __future__ import annotations

import json
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .device import StorageDevice, StorageRecoveryError, TrackedFile

OP_PUT = 1
OP_DELETE = 2

_WAL_MAGIC_UNCHECKED = b"WAL0"
_WAL_UNCHECKED_HEADER = struct.Struct("<4sQBHI")

_SST_MAGIC = b"SST1"
_SST_HEADER = struct.Struct("<4sHI")
_SST_ENTRY_HEADER = struct.Struct("<QBHI")
_SST_FOOTER = struct.Struct("<I4s")
_SST_END_MAGIC = b"ENDS"

MEMTABLE_FLUSH_THRESHOLD = 64
L0_COMPACT_TRIGGER = 4
L1_LEVEL_ENTRY_LIMIT = 650
TARGET_RUN_ENTRIES = 140


@dataclass(frozen=True, slots=True)
class VersionEntry:
    """Single MVCC key version stored in memtable or SSTable."""

    key: str
    seq_no: int
    op_type: int
    value: bytes


@dataclass(frozen=True, slots=True)
class TableMeta:
    """Metadata describing one immutable sorted table file on disk."""

    table_id: int
    filename: str
    level: int
    min_key: str
    max_key: str
    min_seq: int
    max_seq: int
    entry_count: int
    size_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "table",
            "table_id": self.table_id,
            "filename": self.filename,
            "level": self.level,
            "min_key": self.min_key,
            "max_key": self.max_key,
            "min_seq": self.min_seq,
            "max_seq": self.max_seq,
            "entry_count": self.entry_count,
            "size_bytes": self.size_bytes,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> TableMeta:
        return cls(
            table_id=int(raw["table_id"]),
            filename=str(raw["filename"]),
            level=int(raw["level"]),
            min_key=str(raw["min_key"]),
            max_key=str(raw["max_key"]),
            min_seq=int(raw["min_seq"]),
            max_seq=int(raw["max_seq"]),
            entry_count=int(raw["entry_count"]),
            size_bytes=int(raw["size_bytes"]),
        )


@dataclass(frozen=True, slots=True)
class Snapshot:
    """Read-only point-in-time snapshot handle bound to a sequence number."""

    snapshot_id: int
    seq_no: int


@dataclass(slots=True)
class PendingCompaction:
    """Incremental background compaction job state."""

    source_tables: tuple[TableMeta, ...]
    target_level: int
    full: bool
    merged_entries: list[VersionEntry]
    cursor: int = 0
    written_runs: list[TableMeta] | None = None


def encode_sstable_bytes(entries: list[VersionEntry]) -> bytes:
    """Serialize sorted MVCC entries into a checksummed SSTable payload."""
    ordered = sorted(entries, key=lambda e: (e.key, -e.seq_no))
    buf = bytearray(_SST_HEADER.pack(_SST_MAGIC, 1, len(ordered)))
    for entry in ordered:
        key_bytes = entry.key.encode("utf-8")
        buf.extend(_SST_ENTRY_HEADER.pack(entry.seq_no, entry.op_type, len(key_bytes), len(entry.value)))
        buf.extend(key_bytes)
        buf.extend(entry.value)
    checksum = zlib.crc32(buf) & 0xFFFFFFFF
    buf.extend(_SST_FOOTER.pack(checksum, _SST_END_MAGIC))
    return bytes(buf)


def decode_sstable_bytes(raw: bytes) -> list[VersionEntry]:
    """Decode and verify a checksummed SSTable binary buffer."""
    min_size = _SST_HEADER.size + _SST_FOOTER.size
    if len(raw) < min_size:
        raise StorageRecoveryError("Truncated SSTable file.")
    body = raw[: -_SST_FOOTER.size]
    stored_crc, end_magic = _SST_FOOTER.unpack_from(raw, len(body))
    if end_magic != _SST_END_MAGIC:
        raise StorageRecoveryError("Invalid SSTable footer magic.")
    if (zlib.crc32(body) & 0xFFFFFFFF) != stored_crc:
        raise StorageRecoveryError("SSTable checksum mismatch.")
    magic, version, count = _SST_HEADER.unpack_from(body, 0)
    if magic != _SST_MAGIC or version != 1:
        raise StorageRecoveryError("Unsupported SSTable header.")
    pos = _SST_HEADER.size
    entries: list[VersionEntry] = []
    for _ in range(count):
        if pos + _SST_ENTRY_HEADER.size > len(body):
            raise StorageRecoveryError("Truncated SSTable entry header.")
        seq_no, op_type, key_len, val_len = _SST_ENTRY_HEADER.unpack_from(body, pos)
        pos += _SST_ENTRY_HEADER.size
        end = pos + key_len + val_len
        if end > len(body):
            raise StorageRecoveryError("Truncated SSTable entry payload.")
        key = body[pos : pos + key_len].decode("utf-8")
        value = body[pos + key_len : end]
        entries.append(VersionEntry(key=key, seq_no=seq_no, op_type=op_type, value=value))
        pos = end
    return entries


def split_sorted_runs(entries: list[VersionEntry], target_entries: int) -> list[list[VersionEntry]]:
    """Split sorted MVCC entries into non-overlapping key runs without splitting a key."""
    if not entries:
        return []
    ordered = sorted(entries, key=lambda e: (e.key, -e.seq_no))
    runs: list[list[VersionEntry]] = []
    current: list[VersionEntry] = []
    prev_key: str | None = None
    for entry in ordered:
        if current and entry.key != prev_key and len(current) >= target_entries:
            runs.append(current)
            current = []
        current.append(entry)
        prev_key = entry.key
    if current:
        runs.append(current)
    return runs


def serialize_manifest(
    tables: list[TableMeta],
    *,
    next_table_id: int,
    next_seq: int,
    wal_min_seq: int,
) -> bytes:
    """Serialize MANIFEST header, sorted table list, and commit checksum trailer."""
    lines: list[str] = [
        json.dumps(
            {
                "type": "header",
                "version": 1,
                "next_table_id": next_table_id,
                "next_seq": next_seq,
                "wal_min_seq": wal_min_seq,
            },
            sort_keys=True,
        )
    ]
    ordered = sorted(tables, key=lambda t: (t.level, t.min_key, t.table_id))
    for table in ordered:
        lines.append(json.dumps(table.to_dict(), sort_keys=True))
    body = ("\n".join(lines) + "\n").encode("utf-8")
    trailer = (
        json.dumps(
            {
                "type": "commit",
                "table_count": len(ordered),
                "crc32": f"{zlib.crc32(body) & 0xFFFFFFFF:08x}",
            },
            sort_keys=True,
        )
        + "\n"
    ).encode("utf-8")
    return body + trailer


def parse_manifest(raw: bytes) -> tuple[dict[str, int], list[TableMeta], bool]:
    """Parse MANIFEST lines and report whether the commit footer verified cleanly."""
    header: dict[str, int] = {"next_table_id": 1, "next_seq": 0, "wal_min_seq": 1}
    tables: list[TableMeta] = []
    clean = False
    verified_lines: list[str] = []
    for raw_line in raw.splitlines():
        if not raw_line:
            continue
        try:
            obj = json.loads(raw_line.decode("utf-8"))
        except ValueError:
            clean = False
            break
        kind = obj.get("type")
        if kind == "header":
            header = {
                "next_table_id": int(obj["next_table_id"]),
                "next_seq": int(obj["next_seq"]),
                "wal_min_seq": int(obj["wal_min_seq"]),
            }
            verified_lines.append(raw_line.decode("utf-8"))
        elif kind == "table":
            tables.append(TableMeta.from_dict(obj))
            verified_lines.append(raw_line.decode("utf-8"))
        elif kind == "commit":
            body = ("\n".join(verified_lines) + "\n").encode("utf-8") if verified_lines else b""
            expected_crc = f"{zlib.crc32(body) & 0xFFFFFFFF:08x}"
            clean = int(obj["table_count"]) == len(tables) and str(obj["crc32"]) == expected_crc
    return header, tables, clean


class StorageEngine:
    """Log-structured KV engine with background compaction and read snapshots."""

    def __init__(self, data_dir: Path, device: StorageDevice | None = None) -> None:
        self.data_dir = data_dir
        self.device = device if device is not None else StorageDevice(data_dir)
        self._is_open = False
        self._recovery_clean = True
        self._seq_no = 0
        self._next_table_id = 1
        self._next_snapshot_id = 1
        self._wal_min_seq = 1
        self._wal_handle: TrackedFile | None = None
        self._memtable: list[VersionEntry] = []
        self._tables: list[TableMeta] = []
        self._active_snapshots: dict[int, int] = {}
        self._snapshot_table_views: dict[int, tuple[TableMeta, ...]] = {}
        self._pending_compaction: PendingCompaction | None = None

    @property
    def seq_no(self) -> int:
        return self._seq_no

    @property
    def is_open(self) -> bool:
        return self._is_open

    @property
    def recovery_clean(self) -> bool:
        return self._recovery_clean

    @property
    def has_pending_compaction(self) -> bool:
        return self._pending_compaction is not None

    def open(self) -> None:
        """Open the storage directory, load MANIFEST, and replay WAL records."""
        if self._is_open:
            return
        self._recovery_clean = True
        self._memtable = []
        self._tables = []
        self._active_snapshots = {}
        self._snapshot_table_views = {}
        self._pending_compaction = None

        if self.device.exists("MANIFEST"):
            with self.device.open_file("MANIFEST", "rb") as fh:
                raw_manifest = fh.read()
            header, tables, clean = parse_manifest(raw_manifest)
            self._next_table_id = max(1, header["next_table_id"])
            self._seq_no = max(0, header["next_seq"])
            self._wal_min_seq = max(1, header["wal_min_seq"])
            self._tables = tables
            if not clean:
                self._recovery_clean = False
        else:
            self._persist_manifest()

        self._gc_orphans()
        self._replay_wal()
        self._wal_handle = self.device.open_file("wal.log", "ab")
        self._is_open = True

    def close(self) -> None:
        """Flush buffered memtable entries and release open handles cleanly."""
        if not self._is_open:
            return
        if self._pending_compaction is not None:
            while self.step_compaction():
                pass
        if self._memtable:
            self.flush()
        if self._wal_handle is not None:
            self._wal_handle.close()
            self._wal_handle = None
        self._is_open = False

    def _encode_wal_record(self, entry: VersionEntry) -> bytes:
        key_bytes = entry.key.encode("utf-8")
        return (
            _WAL_UNCHECKED_HEADER.pack(
                _WAL_MAGIC_UNCHECKED,
                entry.seq_no,
                entry.op_type,
                len(key_bytes),
                len(entry.value),
            )
            + key_bytes
            + entry.value
        )

    def _replay_wal(self) -> None:
        if not self.device.exists("wal.log"):
            return
        with self.device.open_file("wal.log", "rb") as fh:
            raw = fh.read()
        pos = 0
        while pos + _WAL_UNCHECKED_HEADER.size <= len(raw):
            magic, seq_no, op_type, key_len, val_len = _WAL_UNCHECKED_HEADER.unpack_from(raw, pos)
            if magic != _WAL_MAGIC_UNCHECKED or op_type not in {OP_PUT, OP_DELETE}:
                break
            pos += _WAL_UNCHECKED_HEADER.size
            key_end = pos + key_len
            if key_end > len(raw):
                break
            val_end = min(len(raw), key_end + val_len)
            key = raw[pos:key_end].decode("utf-8", errors="replace")
            value = raw[key_end:val_end]
            pos = val_end
            if seq_no >= self._wal_min_seq:
                self._memtable.append(VersionEntry(key=key, seq_no=seq_no, op_type=op_type, value=value))
            self._seq_no = max(self._seq_no, seq_no)

    def _persist_manifest(self) -> None:
        payload = serialize_manifest(
            self._tables,
            next_table_id=self._next_table_id,
            next_seq=self._seq_no,
            wal_min_seq=self._wal_min_seq,
        )
        with self.device.open_file("MANIFEST", "wb") as fh:
            fh.write(payload)
            fh.sync()

    def _gc_orphans(self) -> None:
        live_names = {t.filename for t in self._tables}
        for name in self.device.list_files():
            if name in {"MANIFEST", "wal.log"} or name in live_names:
                continue
            if name.endswith((".sst", ".sst.tmp", ".tmp")):
                self.device.unlink(name)

    def _append_entry(self, key: str, op_type: int, value: bytes) -> int:
        if not self._is_open or self._wal_handle is None:
            raise RuntimeError("StorageEngine must be open before writing.")
        self._seq_no += 1
        entry = VersionEntry(key=key, seq_no=self._seq_no, op_type=op_type, value=value)
        record = self._encode_wal_record(entry)
        self._wal_handle.write(record)
        self._wal_handle.sync(wal=True)
        self._memtable.append(entry)
        if len(self._memtable) >= MEMTABLE_FLUSH_THRESHOLD:
            self.flush()
            self._after_flush()
        return self._seq_no

    def _after_flush(self) -> None:
        l0_tables = [t for t in self._tables if t.level == 0]
        if len(l0_tables) >= L0_COMPACT_TRIGGER and self._pending_compaction is None:
            self.start_compaction(full=False)
            while self.step_compaction():
                pass

    def put(self, key: str, value: bytes) -> int:
        """Insert or update a key durably and return its sequence number."""
        return self._append_entry(key, OP_PUT, value)

    def delete(self, key: str) -> int:
        """Append a deletion tombstone durably and return its sequence number."""
        return self._append_entry(key, OP_DELETE, b"")

    def open_snapshot(self) -> Snapshot:
        """Create a read snapshot pinned to the current sequence number."""
        snap_id = self._next_snapshot_id
        self._next_snapshot_id += 1
        self._active_snapshots[snap_id] = self._seq_no
        self._snapshot_table_views[snap_id] = tuple(self._tables)
        return Snapshot(snapshot_id=snap_id, seq_no=self._seq_no)

    def close_snapshot(self, snapshot: Snapshot) -> None:
        """Release an active read snapshot."""
        self._active_snapshots.pop(snapshot.snapshot_id, None)
        self._snapshot_table_views.pop(snapshot.snapshot_id, None)

    def _read_table_entries(self, table: TableMeta) -> list[VersionEntry]:
        if not self.device.exists(table.filename):
            return []
        with self.device.open_file(table.filename, "rb") as fh:
            raw = fh.read()
        return decode_sstable_bytes(raw)

    def _lookup_in_table(self, table: TableMeta, key: str, max_seq: int) -> VersionEntry | None:
        if key < table.min_key or key > table.max_key:
            return None
        entries = self._read_table_entries(table)
        for entry in entries:
            if entry.key == key and entry.seq_no <= max_seq:
                return entry
            if entry.key > key:
                break
        return None

    def _tables_for_get(self, snapshot: Snapshot | None) -> list[TableMeta]:
        if snapshot is not None and snapshot.snapshot_id in self._snapshot_table_views:
            captured = list(self._snapshot_table_views[snapshot.snapshot_id])
            captured_ids = {t.table_id for t in captured}
            extras = [t for t in self._tables if t.table_id not in captured_ids and t.min_seq <= snapshot.seq_no]
            return sorted(captured + extras, key=lambda t: (t.level, -t.table_id))
        return sorted(self._tables, key=lambda t: (t.level, -t.table_id))

    def get(self, key: str, *, snapshot: Snapshot | None = None) -> bytes | None:
        """Return the newest visible value for key at snapshot or latest sequence."""
        if not self._is_open:
            raise RuntimeError("StorageEngine must be open before reading.")
        max_seq = snapshot.seq_no if snapshot is not None else self._seq_no
        with self.device.measure_get():
            for entry in reversed(self._memtable):
                if entry.key == key and entry.seq_no <= max_seq:
                    return entry.value if entry.op_type == OP_PUT else None
            for table in self._tables_for_get(snapshot):
                found = self._lookup_in_table(table, key, max_seq)
                if found is not None:
                    return found.value if found.op_type == OP_PUT else None
        return None

    def _allocate_table_id(self) -> int:
        while self.device.exists(f"sst_{self._next_table_id:06d}.sst") or self.device.exists(
            f"sst_{self._next_table_id:06d}.sst.tmp"
        ):
            self._next_table_id += 1
        table_id = self._next_table_id
        self._next_table_id += 1
        return table_id

    def _write_sstable(self, entries: list[VersionEntry], level: int) -> TableMeta:
        table_id = self._allocate_table_id()
        final_name = f"sst_{table_id:06d}.sst"
        tmp_name = f"{final_name}.tmp"
        ordered = sorted(entries, key=lambda e: (e.key, -e.seq_no))
        payload = encode_sstable_bytes(ordered)
        with self.device.open_file(tmp_name, "wb") as fh:
            fh.write(payload)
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

    def _reset_wal(self) -> None:
        if self._wal_handle is not None:
            self._wal_handle.close()
            self._wal_handle = None
        with self.device.open_file("wal.log", "wb") as fh:
            fh.sync(wal=True)
        self._wal_handle = self.device.open_file("wal.log", "ab")

    def flush(self) -> None:
        """Flush buffered memtable entries into a new immutable L0 SSTable."""
        if not self._memtable:
            return
        entries = list(self._memtable)
        with self.device.background_io():
            meta = self._write_sstable(entries, level=0)
        self._tables.append(meta)
        self._wal_min_seq = self._seq_no + 1
        self._memtable.clear()
        with self.device.background_io():
            self._persist_manifest()
        self._reset_wal()

    def _overlapping_tables(self, level: int, min_key: str, max_key: str) -> list[TableMeta]:
        return [t for t in self._tables if t.level == level and not (t.max_key < min_key or t.min_key > max_key)]

    def _select_compaction_inputs(self, *, full: bool) -> tuple[list[TableMeta], int]:
        if full:
            return list(self._tables), 2
        l0_tables = [t for t in self._tables if t.level == 0]
        if l0_tables:
            min_k = min(t.min_key for t in l0_tables)
            max_k = max(t.max_key for t in l0_tables)
            l1_overlap = self._overlapping_tables(1, min_k, max_k)
            return l0_tables + l1_overlap, 1
        l1_tables = sorted((t for t in self._tables if t.level == 1), key=lambda t: t.min_key)
        if sum(t.entry_count for t in l1_tables) >= L1_LEVEL_ENTRY_LIMIT:
            chosen = l1_tables[0]
            l2_overlap = self._overlapping_tables(2, chosen.min_key, chosen.max_key)
            return [chosen, *l2_overlap], 2
        return [], 1

    def _filter_compacted_entries(
        self,
        all_entries: list[VersionEntry],
        *,
        target_level: int,
        full: bool,
    ) -> list[VersionEntry]:
        _ = (target_level, full)
        latest: dict[str, VersionEntry] = {}
        for entry in sorted(all_entries, key=lambda e: (e.key, -e.seq_no)):
            if entry.key not in latest:
                latest[entry.key] = entry
        return [entry for entry in latest.values() if entry.op_type == OP_PUT]

    def _retire_tables(self, superseded: tuple[TableMeta, ...]) -> None:
        for table in superseded:
            self.device.unlink(table.filename)

    def start_compaction(self, *, full: bool = False, flush_memtable: bool = True) -> bool:
        """Begin a compaction job and return True if work was scheduled."""
        if self._pending_compaction is not None:
            return True
        if full and flush_memtable and self._memtable:
            self.flush()
        inputs, target_level = self._select_compaction_inputs(full=full)
        if not inputs:
            return False
        raw_entries: list[VersionEntry] = []
        with self.device.background_io():
            for table in inputs:
                raw_entries.extend(self._read_table_entries(table))
        kept = self._filter_compacted_entries(raw_entries, target_level=target_level, full=full)
        self._pending_compaction = PendingCompaction(
            source_tables=tuple(inputs),
            target_level=target_level,
            full=full,
            merged_entries=kept,
            cursor=0,
            written_runs=[],
        )
        return True

    def step_compaction(self, max_runs: int = 1) -> bool:
        """Advance an active compaction job and return True while more steps remain."""
        job = self._pending_compaction
        if job is None:
            return False
        runs = split_sorted_runs(job.merged_entries, TARGET_RUN_ENTRIES)
        written = job.written_runs if job.written_runs is not None else []
        job.written_runs = written
        steps_done = 0
        with self.device.background_io():
            while job.cursor < len(runs) and steps_done < max_runs:
                written.append(self._write_sstable(runs[job.cursor], level=job.target_level))
                job.cursor += 1
                steps_done += 1
            if job.cursor < len(runs):
                return True
            superseded_ids = {t.table_id for t in job.source_tables}
            self._tables = [t for t in self._tables if t.table_id not in superseded_ids]
            self._tables.extend(written)
            self._persist_manifest()
            self._retire_tables(job.source_tables)
        self._pending_compaction = None
        if not job.full:
            l1_entries = sum(t.entry_count for t in self._tables if t.level == 1)
            if l1_entries >= L1_LEVEL_ENTRY_LIMIT:
                self.start_compaction(full=False)
                return self._pending_compaction is not None
        return False

    def compact(self, *, full: bool = False) -> None:
        """Run a compaction synchronously to completion."""
        if self.start_compaction(full=full):
            while self.step_compaction():
                pass
