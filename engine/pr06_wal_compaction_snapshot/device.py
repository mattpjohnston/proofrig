"""Virtual storage device with real on-disk I/O, byte accounting, and FD tracking."""

from __future__ import annotations

import contextlib
import os
from collections.abc import Generator
from pathlib import Path
from typing import BinaryIO, Literal

WAL_SYNC_MS = 0.4
FILE_SYNC_MS = 12.0
DIR_SYNC_MS = 1.0
OPEN_FILE_MS = 0.15
RENAME_MS = 0.5
UNLINK_MS = 0.25
WRITE_MS_PER_KB = 0.05
READ_MS_PER_KB = 0.005
TABLE_PROBE_MS = 0.12


class StorageRecoveryError(RuntimeError):
    """Raised when on-disk metadata or log state cannot be recovered cleanly."""


class TrackedFile:
    """Real binary file handle tracked by StorageDevice for bytes, FDs, and virtual time."""

    def __init__(
        self,
        device: StorageDevice,
        name: str,
        path: Path,
        handle: BinaryIO,
        mode: str,
    ) -> None:
        self._device = device
        self._name = name
        self._path = path
        self._handle: BinaryIO | None = handle
        self._mode = mode
        self._closed = False

    @property
    def name(self) -> str:
        return self._name

    @property
    def closed(self) -> bool:
        return self._closed

    def _require_open(self) -> BinaryIO:
        if self._closed or self._handle is None:
            raise ValueError(f"File handle for {self._name} is already closed.")
        return self._handle

    def read(self, size: int = -1) -> bytes:
        handle = self._require_open()
        data = handle.read(size)
        self._device._record_read(self._name, len(data))
        return data

    def readline(self) -> bytes:
        handle = self._require_open()
        data = handle.readline()
        self._device._record_read(self._name, len(data))
        return data

    def write(self, data: bytes | bytearray) -> int:
        handle = self._require_open()
        raw = bytes(data)
        written = handle.write(raw)
        self._device._record_write(written)
        return written

    def seek(self, offset: int, whence: int = 0) -> int:
        handle = self._require_open()
        return handle.seek(offset, whence)

    def tell(self) -> int:
        handle = self._require_open()
        return handle.tell()

    def truncate(self, size: int | None = None) -> int:
        handle = self._require_open()
        return handle.truncate(size)

    def flush(self) -> None:
        handle = self._require_open()
        handle.flush()

    def sync(self, *, wal: bool = False) -> None:
        handle = self._require_open()
        handle.flush()
        os.fsync(handle.fileno())
        self._device._charge_ms(WAL_SYNC_MS if wal else FILE_SYNC_MS)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        handle = self._handle
        self._handle = None
        if handle is not None:
            handle.close()
        self._device._release_handle(self)

    def __enter__(self) -> TrackedFile:
        return self

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        self.close()


class StorageDevice:
    """Deterministic virtual storage clock and tracked filesystem over a local data directory."""

    def __init__(self, data_dir: Path) -> None:
        self._data_dir = data_dir.resolve()
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._fg_ms = 0.0
        self._bg_ms = 0.0
        self._bg_depth = 0
        self._exclusive_depth = 0
        self._total_bytes_written = 0
        self._total_bytes_read = 0
        self._open_handles: set[TrackedFile] = set()
        self._peak_open_fds = 0
        self._in_get = False
        self._current_get_tables: set[str] = set()
        self._max_tables_probed_per_get = 0

    @property
    def data_dir(self) -> Path:
        return self._data_dir

    @property
    def fg_ms(self) -> float:
        return self._fg_ms

    @property
    def bg_ms(self) -> float:
        return self._bg_ms

    @property
    def now_ms(self) -> float:
        return max(self._fg_ms, self._bg_ms)

    @property
    def total_bytes_written(self) -> int:
        return self._total_bytes_written

    @property
    def total_bytes_read(self) -> int:
        return self._total_bytes_read

    @property
    def open_fds(self) -> int:
        return len(self._open_handles)

    @property
    def peak_open_fds(self) -> int:
        return self._peak_open_fds

    @property
    def leaked_fds(self) -> int:
        return len(self._open_handles)

    @property
    def max_tables_probed_per_get(self) -> int:
        return self._max_tables_probed_per_get

    def _is_table_file(self, name: str) -> bool:
        return name.endswith(".sst")

    def _resolve_safe(self, name: str) -> Path:
        if not name or "/" in name or "\\" in name or name in {".", ".."}:
            raise ValueError(f"Invalid storage file name {name!r}.")
        target = (self._data_dir / name).resolve()
        if target.parent != self._data_dir:
            raise ValueError(f"Storage path escapes data directory {name!r}.")
        return target

    def _charge_ms(self, delta_ms: float) -> None:
        if self._bg_depth > 0 and self._exclusive_depth == 0:
            self._bg_ms = max(self._bg_ms, self._fg_ms) + delta_ms
        else:
            self._fg_ms += delta_ms

    def _record_write(self, byte_count: int) -> None:
        if byte_count <= 0:
            return
        self._total_bytes_written += byte_count
        self._charge_ms((byte_count / 1024.0) * WRITE_MS_PER_KB)

    def _record_read(self, name: str, byte_count: int) -> None:
        if self._in_get and self._is_table_file(name) and name not in self._current_get_tables:
            self._current_get_tables.add(name)
            self._charge_ms(TABLE_PROBE_MS)
        if byte_count <= 0:
            return
        self._total_bytes_read += byte_count
        self._charge_ms((byte_count / 1024.0) * READ_MS_PER_KB)

    def _release_handle(self, tracked: TrackedFile) -> None:
        self._open_handles.discard(tracked)

    @contextlib.contextmanager
    def background_io(self) -> Generator[None]:
        """Charge I/O inside this block to the asynchronous compaction lane."""
        if self._bg_depth == 0:
            self._bg_ms = max(self._bg_ms, self._fg_ms)
        self._bg_depth += 1
        try:
            yield
        finally:
            self._bg_depth -= 1

    @contextlib.contextmanager
    def exclusive_io_lock(self) -> Generator[None]:
        """Serialize all I/O inside this block onto the foreground lane."""
        self._exclusive_depth += 1
        try:
            yield
        finally:
            self._exclusive_depth -= 1

    @contextlib.contextmanager
    def measure_get(self) -> Generator[None]:
        """Track distinct table files probed during one point lookup."""
        already_in_get = self._in_get
        if not already_in_get:
            self._in_get = True
            self._current_get_tables = set()
        try:
            yield
        finally:
            if not already_in_get:
                self._in_get = False
                probed = len(self._current_get_tables)
                self._max_tables_probed_per_get = max(self._max_tables_probed_per_get, probed)
                self._current_get_tables = set()

    def _wrap_handle(self, name: str, path: Path, handle: BinaryIO, mode: str) -> TrackedFile:
        return TrackedFile(self, name, path, handle, mode)

    def open_file(self, name: str, mode: Literal["rb", "wb", "ab", "r+b"]) -> TrackedFile:
        """Open a file inside data_dir while accounting for open file descriptors."""
        path = self._resolve_safe(name)
        handle = path.open(mode)
        self._charge_ms(OPEN_FILE_MS)
        tracked = self._wrap_handle(name, path, handle, mode)
        self._open_handles.add(tracked)
        self._peak_open_fds = max(self._peak_open_fds, len(self._open_handles))
        return tracked

    def atomic_rename(self, src_name: str, dst_name: str) -> None:
        """Atomically replace dst_name with src_name inside data_dir."""
        src = self._resolve_safe(src_name)
        dst = self._resolve_safe(dst_name)
        src.replace(dst)
        self._charge_ms(RENAME_MS)

    def unlink(self, name: str) -> None:
        """Remove a file inside data_dir if it exists."""
        path = self._resolve_safe(name)
        if path.exists():
            path.unlink()
            self._charge_ms(UNLINK_MS)

    def sync_dir(self) -> None:
        """Flush directory metadata entries to disk."""
        dir_fd = os.open(self._data_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
        self._charge_ms(DIR_SYNC_MS)

    def exists(self, name: str) -> bool:
        return self._resolve_safe(name).exists()

    def file_size(self, name: str) -> int:
        return self._resolve_safe(name).stat().st_size

    def list_files(self) -> tuple[str, ...]:
        return tuple(sorted(p.name for p in self._data_dir.iterdir() if p.is_file()))

    def force_close_all(self) -> None:
        """Release all remaining OS file handles during teardown after metrics are recorded."""
        for tracked in list(self._open_handles):
            tracked.close()
