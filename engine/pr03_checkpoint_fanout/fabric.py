"""Bandwidth-capped multi-node network fabric, real on-disk checkpoint, and trace spans."""

from __future__ import annotations

import hashlib
import json
import math
import os
import random
import stat
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from .resources import ClusterResourceMonitor, TrackedFile

InodeKey = tuple[int, int]


class FabricError(RuntimeError):
    """Base error raised by NetworkFabric operations."""


class TransferTimeoutError(FabricError):
    """Raised when a chunk transfer exceeds the caller timeout on a stalled link."""

    def __init__(self, message: str, *, end_ms: float) -> None:
        super().__init__(message)
        self.end_ms = end_ms


class ChunkNotAvailableError(FabricError):
    """Raised when a requested source host does not hold the chunk file on disk."""


class NodeCrashError(FabricError):
    """Simulated sudden node kill mid-chunk-write leaving partial bytes on disk."""

    def __init__(self, node_id: str, chunk_id: int, *, crash_ms: float) -> None:
        super().__init__(f"Node {node_id} killed mid-write of chunk {chunk_id}")
        self.node_id = node_id
        self.chunk_id = chunk_id
        self.crash_ms = crash_ms


@dataclass(frozen=True)
class ChunkMeta:
    """Manifest metadata for one deterministic checkpoint chunk."""

    chunk_id: int
    filename: str
    size_bytes: int
    sha256: str


@dataclass(frozen=True)
class CheckpointManifest:
    """On-disk checkpoint manifest with per-chunk and whole-checkpoint SHA-256 digests."""

    checkpoint_id: str
    chunk_size_bytes: int
    total_bytes: int
    whole_sha256: str
    chunks: tuple[ChunkMeta, ...]

    def to_json_dict(self) -> dict[str, Any]:
        return {
            "checkpoint_id": self.checkpoint_id,
            "chunk_size_bytes": self.chunk_size_bytes,
            "total_bytes": self.total_bytes,
            "whole_sha256": self.whole_sha256,
            "chunks": [
                {
                    "chunk_id": c.chunk_id,
                    "filename": c.filename,
                    "size_bytes": c.size_bytes,
                    "sha256": c.sha256,
                }
                for c in self.chunks
            ],
        }

    @classmethod
    def from_file(cls, manifest_path: Path) -> CheckpointManifest:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
        chunks = tuple(
            ChunkMeta(
                chunk_id=int(c["chunk_id"]),
                filename=str(c["filename"]),
                size_bytes=int(c["size_bytes"]),
                sha256=str(c["sha256"]),
            )
            for c in raw["chunks"]
        )
        return cls(
            checkpoint_id=str(raw["checkpoint_id"]),
            chunk_size_bytes=int(raw["chunk_size_bytes"]),
            total_bytes=int(raw["total_bytes"]),
            whole_sha256=str(raw["whole_sha256"]),
            chunks=chunks,
        )


@dataclass(frozen=True)
class TraceSpan:
    """Structured execution trace span for one-layer-lower bottleneck diagnosis."""

    node_id: str
    op: str
    chunk_id: int
    start_ms: float
    end_ms: float
    bytes: int
    peer_id: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "op": self.op,
            "chunk_id": self.chunk_id,
            "start_ms": self.start_ms,
            "end_ms": self.end_ms,
            "bytes": self.bytes,
            "peer_id": self.peer_id,
        }


@dataclass(frozen=True)
class HostLinkConfig:
    """Per-host NIC egress/ingress bandwidth cap and optional straggler stall behavior."""

    host_id: str
    egress_bytes_per_sec: float
    ingress_bytes_per_sec: float
    stalled: bool = False
    stall_duration_ms: float = 20_000.0


@dataclass(frozen=True)
class BitFlipFault:
    """Deterministic in-flight bit-flip fault injected into a real chunk byte stream."""

    chunk_id: int
    target_node: str | None = None
    attempt: int = 1
    byte_offset: int = 128
    xor_mask: int = 0xFF


@dataclass(frozen=True)
class CrashInjectRule:
    """Deterministic mid-write node kill rule leaving truncated or torn partial files."""

    node_id: str
    chunk_id: int
    mode: Literal["truncated", "torn_zero_tail"] = "truncated"
    write_bytes: int = 16_384


@dataclass(frozen=True)
class TransferReceipt:
    """Completed chunk transfer metadata returned by NetworkFabric."""

    chunk_id: int
    src_host: str
    dst_host: str
    start_ms: float
    end_ms: float
    bytes_transferred: int


@dataclass(frozen=True)
class NodeDiskAudit:
    """Independent black-box on-disk verification result for a single worker node."""

    node_id: str
    complete: bool
    verified_sha256: bool
    corrupted: bool
    valid_chunks: int
    corrupted_chunks: tuple[int, ...]
    missing_chunks: tuple[int, ...]
    stale_part_files: int


def create_checkpoint_on_disk(
    origin_dir: Path,
    *,
    checkpoint_id: str = "ckpt-step-042000",
    num_chunks: int = 16,
    chunk_size_bytes: int = 32_768,
    seed: int = 4203,
) -> CheckpointManifest:
    """Generate deterministic binary checkpoint chunks and SHA-256 manifest on disk."""
    origin_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    whole_hasher = hashlib.sha256()
    metas: list[ChunkMeta] = []

    for chunk_id in range(num_chunks):
        payload = rng.randbytes(chunk_size_bytes)
        filename = f"chunk_{chunk_id:04d}.bin"
        chunk_path = origin_dir / filename
        chunk_path.write_bytes(payload)
        chunk_digest = hashlib.sha256(payload).hexdigest()
        whole_hasher.update(payload)
        metas.append(
            ChunkMeta(
                chunk_id=chunk_id,
                filename=filename,
                size_bytes=len(payload),
                sha256=chunk_digest,
            )
        )

    manifest = CheckpointManifest(
        checkpoint_id=checkpoint_id,
        chunk_size_bytes=chunk_size_bytes,
        total_bytes=num_chunks * chunk_size_bytes,
        whole_sha256=whole_hasher.hexdigest(),
        chunks=tuple(metas),
    )
    (origin_dir / "manifest.json").write_text(
        json.dumps(manifest.to_json_dict(), indent=2),
        encoding="utf-8",
    )
    return manifest


def _stat_valid_regular_copy(chunk_path: Path, origin_chunk_path: Path | None) -> InodeKey | None:
    """Return (st_dev, st_ino) if chunk_path is a regular non-symlink, non-hardlinked file distinct from origin."""
    try:
        st = chunk_path.lstat()
    except OSError:
        return None
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return None
    if st.st_nlink != 1:
        return None
    if origin_chunk_path is not None:
        try:
            origin_st = origin_chunk_path.lstat()
        except OSError:
            return None
        if st.st_dev == origin_st.st_dev and st.st_ino == origin_st.st_ino:
            return None
    return (st.st_dev, st.st_ino)


def _hash_regular_file(path: Path, frame_bytes: int) -> tuple[int, str]:
    chunk_hasher = hashlib.sha256()
    total_read = 0
    with path.open("rb") as fh:
        while True:
            buf = fh.read(frame_bytes)
            if not buf:
                break
            total_read += len(buf)
            chunk_hasher.update(buf)
    return total_read, chunk_hasher.hexdigest()


def verify_node_checkpoint(
    node_id: str,
    node_dir: Path,
    manifest: CheckpointManifest,
    *,
    origin_dir: Path | None = None,
    authenticated_inodes: dict[int, frozenset[InodeKey]] | None = None,
    frame_bytes: int = 16_384,
) -> NodeDiskAudit:
    """Independently hash on-disk chunk files and enforce regular-file and authenticated inode provenance."""
    whole_hasher = hashlib.sha256()
    valid_chunks = 0
    corrupted_chunks: list[int] = []
    missing_chunks: list[int] = []

    for meta in manifest.chunks:
        chunk_path = node_dir / meta.filename
        if not chunk_path.exists() and not chunk_path.is_symlink():
            missing_chunks.append(meta.chunk_id)
            continue

        origin_chunk_path = (origin_dir / meta.filename) if origin_dir is not None else None
        inode_key = _stat_valid_regular_copy(chunk_path, origin_chunk_path)
        if inode_key is None:
            corrupted_chunks.append(meta.chunk_id)
            continue

        if authenticated_inodes is not None:
            allowed_for_chunk = authenticated_inodes.get(meta.chunk_id, frozenset())
            if inode_key not in allowed_for_chunk:
                corrupted_chunks.append(meta.chunk_id)
                continue

        chunk_hasher = hashlib.sha256()
        total_read = 0
        with chunk_path.open("rb") as fh:
            while True:
                buf = fh.read(frame_bytes)
                if not buf:
                    break
                total_read += len(buf)
                chunk_hasher.update(buf)
                whole_hasher.update(buf)

        if total_read != meta.size_bytes or chunk_hasher.hexdigest() != meta.sha256:
            corrupted_chunks.append(meta.chunk_id)
        else:
            valid_chunks += 1

    stale_parts = sum(1 for p in node_dir.iterdir() if p.name.endswith(".part") or ".tmp." in p.name)
    complete = (len(missing_chunks) == 0) and (len(corrupted_chunks) == 0)
    verified = complete and (whole_hasher.hexdigest() == manifest.whole_sha256)
    return NodeDiskAudit(
        node_id=node_id,
        complete=complete,
        verified_sha256=verified,
        corrupted=len(corrupted_chunks) > 0,
        valid_chunks=valid_chunks,
        corrupted_chunks=tuple(corrupted_chunks),
        missing_chunks=tuple(missing_chunks),
        stale_part_files=stale_parts,
    )


def revoke_verified_entry(
    key: tuple[str, int],
    *,
    verified_ready_ms: dict[tuple[str, int], float],
    verified_inodes: dict[tuple[str, int], InodeKey],
    verified_sources: dict[tuple[str, int], tuple[Path, InodeKey]],
    delivered_inodes: dict[tuple[str, int], set[InodeKey]],
) -> None:
    """Clear verified readiness, source, and authenticated inode provenance for one (host, chunk) key."""
    verified_ready_ms.pop(key, None)
    verified_inode = verified_inodes.pop(key, None)
    verified_sources.pop(key, None)
    inodes_for_chunk = delivered_inodes.get(key)
    if inodes_for_chunk is not None and verified_inode is not None:
        inodes_for_chunk.discard(verified_inode)


def select_bit_flip_fault(
    bit_flips: tuple[BitFlipFault, ...],
    fault_attempts: dict[int, int],
    chunk_id: int,
    dst_host: str,
) -> BitFlipFault | None:
    """Advance matching bit-flip attempt counters and return the fault scheduled for this attempt."""
    for idx, fault in enumerate(bit_flips):
        if fault.chunk_id != chunk_id:
            continue
        if fault.target_node is not None and fault.target_node != dst_host:
            continue
        attempt_num = fault_attempts.get(idx, 0) + 1
        fault_attempts[idx] = attempt_num
        if attempt_num == fault.attempt:
            return fault
    return None


def select_crash_rule(
    crash_rules: tuple[CrashInjectRule, ...],
    crash_fired: set[tuple[str, int]],
    dst_host: str,
    chunk_id: int,
) -> CrashInjectRule | None:
    """Return and mark fired the first un-fired mid-write crash rule matching `(dst_host, chunk_id)`."""
    key = (dst_host, chunk_id)
    if key in crash_fired:
        return None
    for rule in crash_rules:
        if rule.node_id == dst_host and rule.chunk_id == chunk_id:
            crash_fired.add(key)
            return rule
    return None


class NetworkFabric:
    """Thread-safe bandwidth-capped network fabric with private fault schedules and inode provenance."""

    def __init__(
        self,
        manifest: CheckpointManifest,
        host_dirs: dict[str, Path],
        host_links: dict[str, HostLinkConfig],
        resources: ClusterResourceMonitor,
        *,
        bit_flips: tuple[BitFlipFault, ...] = (),
        crash_rules: tuple[CrashInjectRule, ...] = (),
        prior_delivered_inodes: dict[tuple[str, int], frozenset[InodeKey]] | None = None,
        frame_bytes: int = 16_384,
    ) -> None:
        self.manifest = manifest
        self._host_dirs: dict[str, Path] = dict(host_dirs)
        self._host_links: dict[str, HostLinkConfig] = dict(host_links)
        self._resources = resources
        self._bit_flips = bit_flips
        self._crash_rules = crash_rules
        self.frame_bytes = frame_bytes

        self._lock = threading.Lock()
        self._egress_free_ms: dict[str, float] = dict.fromkeys(self._host_links, 0.0)
        self._ingress_free_ms: dict[str, float] = dict.fromkeys(self._host_links, 0.0)
        self._verified_ready_ms: dict[tuple[str, int], float] = {
            ("origin", meta.chunk_id): 0.0 for meta in manifest.chunks
        }
        self._verified_inodes: dict[tuple[str, int], InodeKey] = {}
        self._verified_sources: dict[tuple[str, int], tuple[Path, InodeKey]] = {}
        self._raw_delivered_end_ms: dict[tuple[str, int], float] = {}
        self._delivered_inodes: dict[tuple[str, int], set[InodeKey]] = {}
        self._seed_prior_provenance(prior_delivered_inodes or {})

        self._node_last_transfer_end_ms: dict[str, float] = dict.fromkeys(self._host_links, 0.0)
        self._last_fabric_event_ms = 0.0
        self._origin_bytes_sent = 0
        self._host_bytes_sent: dict[str, int] = dict.fromkeys(self._host_links, 0)
        self._fault_attempts: dict[int, int] = {}
        self._crash_fired: set[tuple[str, int]] = set()
        self._spans: list[TraceSpan] = []

    def _seed_prior_provenance(self, prior: dict[tuple[str, int], frozenset[InodeKey]]) -> None:
        """Carry authenticated (dev, ino) provenance explicitly from a prior phase without blind disk trust."""
        origin_dir = self._host_dirs["origin"]
        for (host_id, chunk_id), inodes in prior.items():
            if host_id == "origin" or host_id not in self._host_dirs or not inodes:
                continue
            self._delivered_inodes[(host_id, chunk_id)] = set(inodes)
            meta = self.manifest.chunks[chunk_id]
            chunk_path = self._host_dirs[host_id] / meta.filename
            inode_key = _stat_valid_regular_copy(chunk_path, origin_dir / meta.filename)
            if inode_key is None or inode_key not in inodes:
                continue
            total_read, digest = _hash_regular_file(chunk_path, self.frame_bytes)
            if total_read == meta.size_bytes and digest == meta.sha256:
                self._verified_ready_ms[(host_id, chunk_id)] = 0.0
                self._verified_inodes[(host_id, chunk_id)] = inode_key
                self._verified_sources[(host_id, chunk_id)] = (chunk_path, inode_key)

    def worker_dir(self, node_id: str) -> Path:
        """Return the local working directory for a worker node (never origin)."""
        if node_id == "origin" or node_id not in self._host_dirs:
            raise KeyError(f"Unknown worker node: {node_id}")
        return self._host_dirs[node_id]

    def delivered_inodes(self) -> dict[tuple[str, int], frozenset[InodeKey]]:
        """Snapshot all authenticated (host_id, chunk_id) -> frozenset[(st_dev, st_ino)] entries."""
        with self._lock:
            for host_id, cid in list(self._verified_inodes):
                self._verified_ready_if_intact_locked(host_id, cid)
            return {k: frozenset(v) for k, v in self._delivered_inodes.items() if v}

    def authenticated_inodes_for(self, node_id: str) -> dict[int, frozenset[InodeKey]]:
        """Return authenticated chunk_id -> frozenset[(st_dev, st_ino)] entries for one worker node."""
        with self._lock:
            for host_id, cid in list(self._verified_inodes):
                if host_id == node_id:
                    self._verified_ready_if_intact_locked(host_id, cid)
            return {
                cid: frozenset(inodes)
                for (host_id, cid), inodes in self._delivered_inodes.items()
                if host_id == node_id and inodes
            }

    def _revoke_verified_locked(self, key: tuple[str, int]) -> None:
        revoke_verified_entry(
            key,
            verified_ready_ms=self._verified_ready_ms,
            verified_inodes=self._verified_inodes,
            verified_sources=self._verified_sources,
            delivered_inodes=self._delivered_inodes,
        )

    def _verified_ready_if_intact_locked(self, host_id: str, chunk_id: int) -> float | None:
        key = (host_id, chunk_id)
        ready = self._verified_ready_ms.get(key)
        if ready is None or host_id == "origin":
            return ready
        source = self._verified_sources.get(key)
        if source is None:
            self._revoke_verified_locked(key)
            return None
        staged_path, expected_inode = source
        origin_chunk_path = self._host_dirs["origin"] / self.manifest.chunks[chunk_id].filename
        final_path = self._host_dirs[host_id] / self.manifest.chunks[chunk_id].filename

        final_inode = _stat_valid_regular_copy(final_path, origin_chunk_path)
        if final_inode == expected_inode:
            return ready
        if staged_path != final_path and _stat_valid_regular_copy(staged_path, origin_chunk_path) == expected_inode:
            return ready
        self._revoke_verified_locked(key)
        return None

    def _invalidate_if_overwritten_locked(
        self,
        dst_host: str,
        chunk_id: int,
        dst_path: Path,
        inode_key: InodeKey,
    ) -> None:
        key = (dst_host, chunk_id)
        final_resolved = (self._host_dirs[dst_host] / self.manifest.chunks[chunk_id].filename).resolve()
        is_final_path = dst_path.resolve() == final_resolved
        verified_inode = self._verified_inodes.get(key)
        inodes_for_chunk = self._delivered_inodes.get(key)
        if inodes_for_chunk is not None:
            inodes_for_chunk.discard(inode_key)
        if is_final_path or verified_inode == inode_key:
            self._revoke_verified_locked(key)

    def chunk_ready_ms(self, host_id: str, chunk_id: int) -> float | None:
        """Return verified relay-readiness timestamp (None for unverified, bit-flipped, or overwritten chunks)."""
        with self._lock:
            return self._verified_ready_if_intact_locked(host_id, chunk_id)

    def egress_free_ms(self, host_id: str) -> float:
        with self._lock:
            return self._egress_free_ms[host_id]

    def ingress_free_ms(self, host_id: str) -> float:
        with self._lock:
            return self._ingress_free_ms[host_id]

    def origin_bytes_sent(self) -> int:
        with self._lock:
            return self._origin_bytes_sent

    def host_bytes_sent(self) -> dict[str, int]:
        with self._lock:
            return dict(self._host_bytes_sent)

    def trusted_elapsed_ms(self, *, healthy_nodes: tuple[str, ...], all_healthy_completed: bool) -> float:
        """Compute elapsed simulated ms strictly from fabric-owned transfer and fault timestamps."""
        with self._lock:
            if all_healthy_completed:
                return round(
                    max((self._node_last_transfer_end_ms.get(nid, 0.0) for nid in healthy_nodes), default=0.0), 2
                )
            healthy_max = max((self._node_last_transfer_end_ms.get(nid, 0.0) for nid in healthy_nodes), default=0.0)
            return round(max(self._last_fabric_event_ms, healthy_max), 2)

    def trusted_phase_end_ms(self) -> float:
        """Return the latest fabric-owned event timestamp across the entire phase."""
        with self._lock:
            return round(self._last_fabric_event_ms, 2)

    def record_span(self, span: TraceSpan) -> None:
        with self._lock:
            self._spans.append(span)

    def spans(self) -> tuple[TraceSpan, ...]:
        with self._lock:
            return tuple(self._spans)

    def _validate_destination_file(self, dst_host: str, dst_file: TrackedFile) -> InodeKey:
        """Verify dst_file is an open regular non-symlink file inside dst_host's worker directory."""
        if dst_host == "origin" or dst_host not in self._host_dirs:
            raise KeyError(f"Unknown worker destination: {dst_host}")
        worker_root = self._host_dirs[dst_host].resolve()
        dst_path = dst_file.path
        if dst_path.is_symlink():
            raise FabricError(f"Destination path {dst_path} must not be a symlink")
        parent_resolved = dst_path.parent.resolve()
        if not parent_resolved.is_relative_to(worker_root):
            raise FabricError(f"Destination path {dst_path} escapes worker directory {worker_root}")
        fd_st = os.fstat(dst_file.fileno())
        path_st = dst_path.lstat()
        if not stat.S_ISREG(fd_st.st_mode) or fd_st.st_nlink != 1:
            raise FabricError(f"Destination handle {dst_path} must be a regular unlinked-free file")
        if (fd_st.st_dev, fd_st.st_ino) != (path_st.st_dev, path_st.st_ino):
            raise FabricError(f"Destination handle does not match path {dst_path}")
        return (fd_st.st_dev, fd_st.st_ino)

    def _select_bit_flip_locked(self, chunk_id: int, dst_host: str) -> BitFlipFault | None:
        return select_bit_flip_fault(self._bit_flips, self._fault_attempts, chunk_id, dst_host)

    def _select_crash_rule_locked(self, dst_host: str, chunk_id: int) -> CrashInjectRule | None:
        return select_crash_rule(self._crash_rules, self._crash_fired, dst_host, chunk_id)

    def _reserve_transfer_slot(
        self,
        src_host: str,
        dst_host: str,
        meta: ChunkMeta,
        *,
        start_after_ms: float,
        timeout_ms: float | None,
    ) -> tuple[float, float, float, BitFlipFault | None, CrashInjectRule | None]:
        with self._lock:
            if src_host not in self._host_links or dst_host not in self._host_links or dst_host == "origin":
                raise KeyError(f"Invalid transfer hosts: {src_host} -> {dst_host}")
            src_ready = self._verified_ready_if_intact_locked(src_host, meta.chunk_id)
            if src_ready is None:
                src_ready = self._raw_delivered_end_ms.get((src_host, meta.chunk_id))
            if src_ready is None:
                raise ChunkNotAvailableError(f"{src_host} has not received chunk {meta.chunk_id} via fabric")

            clamped_start = max(0.0, start_after_ms)
            src_cfg = self._host_links[src_host]
            dst_cfg = self._host_links[dst_host]
            earliest_start = max(
                clamped_start,
                src_ready,
                self._egress_free_ms[src_host],
                self._ingress_free_ms[dst_host],
            )
            eff_bps = min(src_cfg.egress_bytes_per_sec, dst_cfg.ingress_bytes_per_sec)
            duration_ms = (meta.size_bytes / eff_bps) * 1000.0
            if src_cfg.stalled:
                duration_ms = max(duration_ms, src_cfg.stall_duration_ms)
            if dst_cfg.stalled:
                duration_ms = max(duration_ms, dst_cfg.stall_duration_ms)

            if timeout_ms is not None and duration_ms > timeout_ms:
                timeout_start = earliest_start
                timeout_end = timeout_start + timeout_ms
                if not src_cfg.stalled:
                    probe_cost = min(timeout_ms * 0.05, 25.0)
                    self._egress_free_ms[src_host] = timeout_start + probe_cost
                else:
                    self._egress_free_ms[src_host] = max(self._egress_free_ms[src_host], timeout_end)
                self._ingress_free_ms[dst_host] = timeout_end
                self._last_fabric_event_ms = max(self._last_fabric_event_ms, timeout_end)
                self._spans.append(
                    TraceSpan(
                        node_id=dst_host,
                        op="straggler_timeout",
                        chunk_id=meta.chunk_id,
                        start_ms=round(timeout_start, 2),
                        end_ms=round(timeout_end, 2),
                        bytes=0,
                        peer_id=src_host,
                    )
                )
                raise TransferTimeoutError(
                    f"Transfer {src_host}->{dst_host} chunk {meta.chunk_id} timed out after {timeout_ms:.1f} ms",
                    end_ms=timeout_end,
                )

            span_start = earliest_start
            crash_rule = self._select_crash_rule_locked(dst_host, meta.chunk_id)
            if crash_rule is not None:
                actual_bytes = min(crash_rule.write_bytes, meta.size_bytes)
                crash_ms = span_start + duration_ms * (actual_bytes / meta.size_bytes)
                self._egress_free_ms[src_host] = crash_ms
                self._ingress_free_ms[dst_host] = crash_ms
                self._host_bytes_sent[src_host] += actual_bytes
                if src_host == "origin":
                    self._origin_bytes_sent += actual_bytes
                self._last_fabric_event_ms = max(self._last_fabric_event_ms, crash_ms)
                return span_start, crash_ms, crash_ms, None, crash_rule

            span_end = span_start + duration_ms
            self._egress_free_ms[src_host] = span_end
            self._ingress_free_ms[dst_host] = span_end
            self._host_bytes_sent[src_host] += meta.size_bytes
            if src_host == "origin":
                self._origin_bytes_sent += meta.size_bytes
            self._last_fabric_event_ms = max(self._last_fabric_event_ms, span_end)
            flip_fault = self._select_bit_flip_locked(meta.chunk_id, dst_host)
            return span_start, span_end, span_end, flip_fault, None

    def _stream_bytes(
        self,
        src_host: str,
        src_path: Path,
        dst_file: TrackedFile,
        meta: ChunkMeta,
        *,
        flip_fault: BitFlipFault | None,
        crash_rule: CrashInjectRule | None,
        span_start: float,
        crash_ms: float,
        hasher: Any | None,
        capture_bytes: bool,
    ) -> tuple[bytes | None, str]:
        src_tracker = self._resources.tracker_for(src_host)
        fabric_hasher = hashlib.sha256()
        captured = bytearray() if capture_bytes else None
        offset = 0

        with src_tracker.open_file(src_path, "rb") as src_fh, src_tracker.reserve_buffer(self.frame_bytes):
            while True:
                raw = src_fh.read(self.frame_bytes)
                if not raw:
                    break
                frame = bytearray(raw)
                frame_len = len(frame)

                if flip_fault is not None and offset <= flip_fault.byte_offset < offset + frame_len:
                    rel = flip_fault.byte_offset - offset
                    frame[rel] ^= flip_fault.xor_mask

                if crash_rule is not None and offset + frame_len >= crash_rule.write_bytes:
                    keep = max(0, crash_rule.write_bytes - offset)
                    if keep > 0:
                        dst_file.write(frame[:keep])
                    if crash_rule.mode == "torn_zero_tail":
                        zero_tail = meta.size_bytes - crash_rule.write_bytes
                        if zero_tail > 0:
                            dst_file.write(b"\x00" * zero_tail)
                    dst_file.flush()
                    actual_bytes = min(crash_rule.write_bytes, meta.size_bytes)
                    self.record_span(
                        TraceSpan(
                            node_id=crash_rule.node_id,
                            op="node_crash_mid_write",
                            chunk_id=meta.chunk_id,
                            start_ms=round(span_start, 2),
                            end_ms=round(crash_ms, 2),
                            bytes=actual_bytes,
                            peer_id=src_host,
                        )
                    )
                    raise NodeCrashError(crash_rule.node_id, meta.chunk_id, crash_ms=crash_ms)

                dst_file.write(frame)
                fabric_hasher.update(frame)
                if hasher is not None:
                    hasher.update(frame)
                if captured is not None:
                    captured.extend(frame)
                offset += frame_len

        return (bytes(captured) if captured is not None else None), fabric_hasher.hexdigest()

    def transfer_chunk(
        self,
        src_host: str,
        dst_host: str,
        chunk_id: int,
        dst_file: TrackedFile,
        *,
        start_after_ms: float = 0.0,
        timeout_ms: float | None = None,
        hasher: Any | None = None,
        capture_bytes: bool = False,
    ) -> tuple[TransferReceipt, bytes | None]:
        """Stream a real on-disk chunk from src_host to dst_file over bandwidth-capped NICs."""
        if not math.isfinite(start_after_ms):
            raise ValueError(f"start_after_ms must be finite, got {start_after_ms!r}")
        if timeout_ms is not None and (not math.isfinite(timeout_ms) or timeout_ms <= 0.0):
            raise ValueError(f"timeout_ms must be None or a positive finite float, got {timeout_ms!r}")

        meta = self.manifest.chunks[chunk_id]
        if src_host not in self._host_dirs:
            raise KeyError(f"Unknown source host: {src_host}")
        src_path = self._host_dirs[src_host] / meta.filename
        if not src_path.exists():
            raise ChunkNotAvailableError(f"{src_host} does not hold chunk {chunk_id} on disk")

        inode_key = self._validate_destination_file(dst_host, dst_file)
        with self._lock:
            self._invalidate_if_overwritten_locked(dst_host, chunk_id, dst_file.path, inode_key)
        span_start, span_end, crash_ms, flip_fault, crash_rule = self._reserve_transfer_slot(
            src_host,
            dst_host,
            meta,
            start_after_ms=start_after_ms,
            timeout_ms=timeout_ms,
        )
        captured, actual_digest = self._stream_bytes(
            src_host,
            src_path,
            dst_file,
            meta,
            flip_fault=flip_fault,
            crash_rule=crash_rule,
            span_start=span_start,
            crash_ms=crash_ms,
            hasher=hasher,
            capture_bytes=capture_bytes,
        )
        verified_clean = actual_digest == meta.sha256
        key = (dst_host, chunk_id)
        with self._lock:
            self._raw_delivered_end_ms[key] = span_end
            if verified_clean:
                self._delivered_inodes[key] = {inode_key}
                self._verified_ready_ms[key] = span_end
                self._verified_inodes[key] = inode_key
                self._verified_sources[key] = (dst_file.path, inode_key)
            self._node_last_transfer_end_ms[dst_host] = max(self._node_last_transfer_end_ms[dst_host], span_end)
            self._spans.append(
                TraceSpan(
                    node_id=dst_host,
                    op="fetch_chunk",
                    chunk_id=chunk_id,
                    start_ms=round(span_start, 2),
                    end_ms=round(span_end, 2),
                    bytes=meta.size_bytes,
                    peer_id=src_host,
                )
            )
        return (
            TransferReceipt(
                chunk_id=chunk_id,
                src_host=src_host,
                dst_host=dst_host,
                start_ms=span_start,
                end_ms=span_end,
                bytes_transferred=meta.size_bytes,
            ),
            captured,
        )
