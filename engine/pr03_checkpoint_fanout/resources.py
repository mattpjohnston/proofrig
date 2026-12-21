"""Bounded per-node memory buffer and open file descriptor accounting for PR-03."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import BinaryIO, Literal


class ResourceLimitError(RuntimeError):
    """Base error raised when hard resource enforcement is enabled."""


class MemoryLimitExceededError(ResourceLimitError):
    """Raised when a node exceeds its bounded memory buffer budget."""


class FdLimitExceededError(ResourceLimitError):
    """Raised when a node exceeds its bounded open file descriptor limit."""


@dataclass(frozen=True)
class NodeResourceSnapshot:
    """Point-in-time resource utilization telemetry for a single host."""

    node_id: str
    active_mem_bytes: int
    peak_mem_bytes: int
    max_mem_bytes: int
    mem_breaches: int
    active_open_fds: int
    peak_open_fds: int
    max_open_fds: int
    fd_breaches: int
    leaked_fds: int


@dataclass(frozen=True)
class ClusterResourceSummary:
    """Aggregate worker resource bounds across all non-origin nodes."""

    peak_node_mem_bytes: int
    max_mem_bytes: int
    peak_open_fds: int
    max_open_fds: int
    leaked_fds: int
    mem_breaches: int
    fd_breaches: int
    per_node: dict[str, NodeResourceSnapshot]


BinaryFileMode = Literal["rb", "wb", "ab", "r+b", "w+b"]


class TrackedFile:
    """Real OS binary file wrapper tracked by a NodeResourceTracker."""

    def __init__(self, tracker: NodeResourceTracker, handle: BinaryIO, path: Path) -> None:
        self._tracker = tracker
        self._handle = handle
        self.path = path
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def read(self, size: int = -1) -> bytes:
        return self._handle.read(size)

    def write(self, data: bytes | bytearray | memoryview) -> int:
        return self._handle.write(data)

    def flush(self) -> None:
        self._handle.flush()

    def seek(self, offset: int, whence: int = 0) -> int:
        return self._handle.seek(offset, whence)

    def truncate(self, size: int | None = None) -> int:
        return self._handle.truncate(size)

    def fileno(self) -> int:
        return self._handle.fileno()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._handle.close()
        finally:
            self._tracker._release_fd(self)

    def __enter__(self) -> TrackedFile:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        _ = (exc_type, exc_val, exc_tb)
        self.close()


class MemoryReservation:
    """Context manager guaranteeing release of a bounded streaming RAM buffer."""

    def __init__(self, tracker: NodeResourceTracker, nbytes: int) -> None:
        self._tracker = tracker
        self._nbytes = nbytes
        self._active = False

    def __enter__(self) -> MemoryReservation:
        self._tracker.alloc_buffer(self._nbytes)
        self._active = True
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        _ = (exc_type, exc_val, exc_tb)
        if self._active:
            self._active = False
            self._tracker.release_buffer(self._nbytes)


class NodeResourceTracker:
    """Thread-safe per-node RAM buffer and open OS file descriptor tracker."""

    def __init__(
        self,
        node_id: str,
        *,
        max_mem_bytes: int,
        max_open_fds: int,
        enforce: bool = False,
    ) -> None:
        self.node_id = node_id
        self.max_mem_bytes = max_mem_bytes
        self.max_open_fds = max_open_fds
        self.enforce = enforce
        self._lock = threading.Lock()
        self._active_mem_bytes = 0
        self._peak_mem_bytes = 0
        self._mem_breaches = 0
        self._open_files: set[TrackedFile] = set()
        self._peak_open_fds = 0
        self._fd_breaches = 0

    def alloc_buffer(self, nbytes: int) -> None:
        if nbytes < 0:
            raise ValueError(f"Buffer allocation must be non-negative, got {nbytes}")
        with self._lock:
            new_active = self._active_mem_bytes + nbytes
            if new_active > self.max_mem_bytes:
                self._mem_breaches += 1
                if self.enforce:
                    raise MemoryLimitExceededError(
                        f"{self.node_id}: active buffer {new_active} B exceeds max {self.max_mem_bytes} B"
                    )
            self._active_mem_bytes = new_active
            self._peak_mem_bytes = max(self._peak_mem_bytes, self._active_mem_bytes)

    def release_buffer(self, nbytes: int) -> None:
        if nbytes < 0:
            raise ValueError(f"Buffer release must be non-negative, got {nbytes}")
        with self._lock:
            self._active_mem_bytes = max(0, self._active_mem_bytes - nbytes)

    def reserve_buffer(self, nbytes: int) -> MemoryReservation:
        return MemoryReservation(self, nbytes)

    def open_file(self, path: Path, mode: BinaryFileMode = "rb") -> TrackedFile:
        with self._lock:
            projected = len(self._open_files) + 1
            if projected > self.max_open_fds:
                self._fd_breaches += 1
                if self.enforce:
                    raise FdLimitExceededError(f"{self.node_id}: open FDs {projected} exceeds max {self.max_open_fds}")
            raw_handle = path.open(mode)
            tracked = TrackedFile(self, raw_handle, path)
            self._open_files.add(tracked)
            self._peak_open_fds = max(self._peak_open_fds, len(self._open_files))
            return tracked

    def _release_fd(self, tracked: TrackedFile) -> None:
        with self._lock:
            self._open_files.discard(tracked)

    def simulate_process_crash(self) -> None:
        """Simulate OS kernel reaping a crashed node's active RAM and open FDs."""
        with self._lock:
            handles = list(self._open_files)
            self._open_files.clear()
            self._active_mem_bytes = 0
        for tracked in handles:
            if not tracked.closed:
                tracked._closed = True
                tracked._handle.close()

    def snapshot(self) -> NodeResourceSnapshot:
        with self._lock:
            active_fds = len(self._open_files)
            return NodeResourceSnapshot(
                node_id=self.node_id,
                active_mem_bytes=self._active_mem_bytes,
                peak_mem_bytes=self._peak_mem_bytes,
                max_mem_bytes=self.max_mem_bytes,
                mem_breaches=self._mem_breaches,
                active_open_fds=active_fds,
                peak_open_fds=self._peak_open_fds,
                max_open_fds=self.max_open_fds,
                fd_breaches=self._fd_breaches,
                leaked_fds=active_fds,
            )

    def force_cleanup(self) -> int:
        """Close any leaked OS file handles after telemetry capture."""
        with self._lock:
            handles = list(self._open_files)
            self._open_files.clear()
            self._active_mem_bytes = 0
        for tracked in handles:
            if not tracked.closed:
                tracked._closed = True
                tracked._handle.close()
        return len(handles)


class ClusterResourceMonitor:
    """Manages per-host NodeResourceTrackers across origin and all worker nodes."""

    def __init__(
        self,
        worker_ids: tuple[str, ...],
        *,
        max_mem_bytes: int,
        max_open_fds: int,
        enforce: bool = False,
    ) -> None:
        self.worker_ids = worker_ids
        self.max_mem_bytes = max_mem_bytes
        self.max_open_fds = max_open_fds
        self._trackers: dict[str, NodeResourceTracker] = {
            "origin": NodeResourceTracker(
                "origin",
                max_mem_bytes=max_mem_bytes,
                max_open_fds=max(max_open_fds, 16),
                enforce=enforce,
            )
        }
        for nid in worker_ids:
            self._trackers[nid] = NodeResourceTracker(
                nid,
                max_mem_bytes=max_mem_bytes,
                max_open_fds=max_open_fds,
                enforce=enforce,
            )

    def tracker_for(self, host_id: str) -> NodeResourceTracker:
        return self._trackers[host_id]

    def worker_summary(self) -> ClusterResourceSummary:
        snaps = {nid: self._trackers[nid].snapshot() for nid in self.worker_ids}
        return ClusterResourceSummary(
            peak_node_mem_bytes=max((s.peak_mem_bytes for s in snaps.values()), default=0),
            max_mem_bytes=self.max_mem_bytes,
            peak_open_fds=max((s.peak_open_fds for s in snaps.values()), default=0),
            max_open_fds=self.max_open_fds,
            leaked_fds=sum(s.leaked_fds for s in snaps.values()),
            mem_breaches=sum(s.mem_breaches for s in snaps.values()),
            fd_breaches=sum(s.fd_breaches for s in snaps.values()),
            per_node=snaps,
        )

    def force_cleanup_all(self) -> int:
        return sum(tracker.force_cleanup() for tracker in self._trackers.values())
