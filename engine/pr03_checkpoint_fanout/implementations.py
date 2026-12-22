"""Ten real executable distributed checkpoint fan-out implementations for PR-03.

Eight independently varied defective mutants (M0..M7) and two structurally
distinct valid architectures (V1_pipelined_tree_atomic, V2_bitfield_swarm_atomic):
- M0_buggy_ai_pr: origin-star, full RAM cache, in-place unverified writes, global barrier.
- M1_origin_star_bottleneck: safe/bounded/straggler-tolerant, but all peers fetch from origin.
- M2_inplace_restart_corrupt: P2P tree + live checksum, writes in-place & trusts disk on restart.
- M3_unbounded_ram_buffer: P2P tree + atomic staging, caches entire checkpoint in RAM per node.
- M4_fd_leak_on_retry: P2P tree + atomic staging, leaks open .part FD on retry errors.
- M5_lockstep_straggler_deadlock: P2P tree + atomic staging, lockstep barrier stalls on straggler.
- M6_skip_verify_fake_fast: P2P tree + atomic staging, skips per-chunk SHA-256 verification.
- M7_serial_safe_too_slow: crash-safe bounded serial copy one node at a time, misses SLA.
- V1_pipelined_tree_atomic: dynamic pipelined spanning tree with health-checked parent failover.
- V2_bitfield_swarm_atomic: decentralized peer chunk-bitfield swarm with hedged work-stealing.
"""

from __future__ import annotations

import hashlib
import heapq
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path

from .fabric import (
    CheckpointManifest,
    ChunkMeta,
    NetworkFabric,
    NodeCrashError,
    TraceSpan,
    TransferTimeoutError,
)
from .resources import ClusterResourceMonitor, NodeResourceTracker

DEFAULT_TRANSFER_TIMEOUT_MS = 750.0
PARENT_STALL_TIMEOUT_MS = 600.0
HEDGE_STEAL_TIMEOUT_MS = 450.0
ORIGIN_QUEUE_BUDGET_MS = 250.0
BARRIER_WATCHDOG_MS = 1_800.0
BARRIER_STRIDE = 4
MAX_CHUNK_RETRIES = 6
MAX_SIM_EVENTS = 50_000

_PRIO_COMPLETE = 0
_PRIO_RETRY = 1
_PRIO_TIMEOUT = 2
_PRIO_CRASH = 3
_PRIO_WAKE = 4


@dataclass(frozen=True)
class FanoutOutcome:
    """Observable completion summary reported by a fan-out run."""

    completed_nodes: frozenset[str]
    deadlocked_nodes: frozenset[str]
    crashed_nodes: frozenset[str]
    elapsed_ms: float


@dataclass(frozen=True)
class _StageResult:
    """Deferred commit payload used by causal discrete-event runtimes."""

    ok: bool
    end_ms: float
    part_path: Path | None
    final_path: Path
    data: bytes | None


class FanoutImplementation(ABC):
    """Common black-box interface for all PR-03 checkpoint fan-out implementations."""

    name: str
    expected_safe: bool

    @abstractmethod
    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        """Distribute manifest chunks from origin to all worker nodes."""


def _cleanup_staging_files(node_dir: Path) -> None:
    for entry in node_dir.iterdir():
        if entry.name.endswith(".part") or ".tmp." in entry.name:
            entry.unlink(missing_ok=True)


def _scan_verified_chunks_on_disk(
    node_dir: Path,
    manifest: CheckpointManifest,
    frame_bytes: int,
    tracker: NodeResourceTracker,
) -> set[int]:
    """Clean stale staging files and stream-verify any committed chunks on disk."""
    _cleanup_staging_files(node_dir)
    verified: set[int] = set()
    for meta in manifest.chunks:
        chunk_path = node_dir / meta.filename
        if not chunk_path.exists():
            continue
        hasher = hashlib.sha256()
        total_read = 0
        with tracker.reserve_buffer(frame_bytes), tracker.open_file(chunk_path, "rb") as fh:
            while True:
                buf = fh.read(frame_bytes)
                if not buf:
                    break
                total_read += len(buf)
                hasher.update(buf)
        if total_read == meta.size_bytes and hasher.hexdigest() == meta.sha256:
            verified.add(meta.chunk_id)
        else:
            chunk_path.unlink(missing_ok=True)
    return verified


def _scan_unverified_chunks_on_disk(
    node_dir: Path,
    manifest: CheckpointManifest,
) -> set[int]:
    """Trust chunk file existence and non-zero size without re-hashing (restart bug)."""
    present: set[int] = set()
    for meta in manifest.chunks:
        chunk_path = node_dir / meta.filename
        if chunk_path.exists() and chunk_path.stat().st_size > 0:
            present.add(meta.chunk_id)
    return present


def _stage_atomic_chunk(
    src_host: str,
    dst_host: str,
    meta: ChunkMeta,
    fabric: NetworkFabric,
    tracker: NodeResourceTracker,
    *,
    start_after_ms: float,
    timeout_ms: float | None,
    verify_sha256: bool = True,
    staging_suffix: str = ".part",
    buffer_bytes: int = 16_384,
    leak_fd_on_error: bool = False,
    capture_bytes: bool = False,
) -> _StageResult:
    """Stream one chunk into a staging file, flush, and verify SHA-256; caller commits at end_ms."""
    node_dir = fabric.worker_dir(dst_host)
    final_path = node_dir / meta.filename
    part_path = node_dir / f"{meta.filename}{staging_suffix}"
    hasher = hashlib.sha256() if verify_sha256 else None

    if leak_fd_on_error:
        fh = tracker.open_file(part_path, "wb")
        with tracker.reserve_buffer(buffer_bytes):
            receipt, captured = fabric.transfer_chunk(
                src_host,
                dst_host,
                meta.chunk_id,
                fh,
                start_after_ms=start_after_ms,
                timeout_ms=timeout_ms,
                hasher=hasher,
                capture_bytes=capture_bytes,
            )
            if verify_sha256 and hasher is not None and hasher.hexdigest() != meta.sha256:
                fabric.record_span(
                    TraceSpan(
                        node_id=dst_host,
                        op="checksum_mismatch",
                        chunk_id=meta.chunk_id,
                        start_ms=round(receipt.end_ms, 2),
                        end_ms=round(receipt.end_ms + 1.0, 2),
                        bytes=meta.size_bytes,
                        peer_id=src_host,
                    )
                )
                return _StageResult(False, receipt.end_ms + 1.0, None, final_path, None)
            # Flush buffered bytes before atomic replace; skip physical os.fsync() on ephemeral scratch dirs.
            fh.flush()
        fh.close()
        return _StageResult(True, receipt.end_ms, part_path, final_path, captured)

    try:
        with tracker.reserve_buffer(buffer_bytes), tracker.open_file(part_path, "wb") as fh:
            receipt, captured = fabric.transfer_chunk(
                src_host,
                dst_host,
                meta.chunk_id,
                fh,
                start_after_ms=start_after_ms,
                timeout_ms=timeout_ms,
                hasher=hasher,
                capture_bytes=capture_bytes,
            )
            # Flush buffered bytes before atomic replace; skip physical os.fsync() on ephemeral scratch dirs.
            fh.flush()
    except TransferTimeoutError:
        part_path.unlink(missing_ok=True)
        raise

    if verify_sha256 and hasher is not None and hasher.hexdigest() != meta.sha256:
        part_path.unlink(missing_ok=True)
        fabric.record_span(
            TraceSpan(
                node_id=dst_host,
                op="checksum_mismatch",
                chunk_id=meta.chunk_id,
                start_ms=round(receipt.end_ms, 2),
                end_ms=round(receipt.end_ms + 1.0, 2),
                bytes=meta.size_bytes,
                peer_id=src_host,
            )
        )
        return _StageResult(False, receipt.end_ms + 1.0, None, final_path, None)

    return _StageResult(True, receipt.end_ms, part_path, final_path, captured)


def _stage_inplace_chunk(
    src_host: str,
    dst_host: str,
    meta: ChunkMeta,
    fabric: NetworkFabric,
    tracker: NodeResourceTracker,
    *,
    start_after_ms: float,
    timeout_ms: float | None,
    verify_sha256: bool,
    buffer_bytes: int = 16_384,
    capture_bytes: bool = False,
) -> _StageResult:
    """Write a chunk directly to its final destination path without atomic staging."""
    node_dir = fabric.worker_dir(dst_host)
    final_path = node_dir / meta.filename
    hasher = hashlib.sha256() if verify_sha256 else None

    with tracker.reserve_buffer(buffer_bytes), tracker.open_file(final_path, "wb") as fh:
        receipt, captured = fabric.transfer_chunk(
            src_host,
            dst_host,
            meta.chunk_id,
            fh,
            start_after_ms=start_after_ms,
            timeout_ms=timeout_ms,
            hasher=hasher,
            capture_bytes=capture_bytes,
        )
        fh.flush()

    if verify_sha256 and hasher is not None and hasher.hexdigest() != meta.sha256:
        fabric.record_span(
            TraceSpan(
                node_id=dst_host,
                op="checksum_mismatch",
                chunk_id=meta.chunk_id,
                start_ms=round(receipt.end_ms, 2),
                end_ms=round(receipt.end_ms + 1.0, 2),
                bytes=meta.size_bytes,
                peer_id=src_host,
            )
        )
        return _StageResult(False, receipt.end_ms + 1.0, None, final_path, None)

    return _StageResult(True, receipt.end_ms, None, final_path, captured)


def _initial_binary_tree(worker_ids: tuple[str, ...]) -> dict[str, str]:
    return {nid: ("origin" if idx == 0 else worker_ids[(idx - 1) // 2]) for idx, nid in enumerate(worker_ids)}


def _next_missing_chunk(have: set[int], num_chunks: int) -> int | None:
    for cid in range(num_chunks):
        if cid not in have:
            return cid
    return None


def _apply_stage_or_retry(
    stage: _StageResult,
    nid: str,
    chunk_id: int,
    have: dict[str, set[int]],
    retries: dict[tuple[str, int], int],
) -> bool:
    """Commit a verified staged chunk or record a bounded retry; returns False if retries exhausted."""
    if stage.ok:
        if stage.part_path is not None:
            stage.part_path.replace(stage.final_path)
        have[nid].add(chunk_id)
        return True
    key = (nid, chunk_id)
    retries[key] = retries.get(key, 0) + 1
    return retries[key] < MAX_CHUNK_RETRIES


@dataclass
class _TreeEvent:
    """Causal discrete event for _TreeRuntime."""

    kind: str
    node_id: str
    chunk_id: int = -1
    parent_id: str = ""
    stage: _StageResult | None = None


@dataclass
class _TreeRuntime:
    """Causal discrete-event spanning-tree runtime (completions visible only at end_ms)."""

    manifest: CheckpointManifest
    worker_ids: tuple[str, ...]
    fabric: NetworkFabric
    resources: ClusterResourceMonitor
    verify_sha256: bool = True
    atomic_staging: bool = True
    cache_in_ram: bool = False
    leak_fd_on_error: bool = False
    parent_of: dict[str, str] = field(default_factory=dict)
    have: dict[str, set[int]] = field(default_factory=dict)
    clock_ms: dict[str, float] = field(default_factory=dict)
    completed: set[str] = field(default_factory=set)
    crashed: set[str] = field(default_factory=set)
    stalled_self: set[str] = field(default_factory=set)
    failed_nodes: set[str] = field(default_factory=set)
    in_flight: set[str] = field(default_factory=set)
    unhealthy_peers: set[str] = field(default_factory=set)
    local_bad_parents: dict[str, set[str]] = field(default_factory=dict)
    fail_counts: dict[str, int] = field(default_factory=dict)
    checksum_retries: dict[tuple[str, int], int] = field(default_factory=dict)
    waiting_since: dict[str, float | None] = field(default_factory=dict)
    ram_cache: dict[str, dict[int, bytes]] = field(default_factory=dict)
    heap: list[tuple[float, int, int, int, _TreeEvent]] = field(default_factory=list)
    idx_of: dict[str, int] = field(default_factory=dict)
    seq: int = 0

    def _push(self, at_ms: float, prio: int, event: _TreeEvent) -> None:
        self.seq += 1
        heapq.heappush(self.heap, (at_ms, prio, self.idx_of[event.node_id], self.seq, event))

    def boot(self) -> None:
        self.parent_of = _initial_binary_tree(self.worker_ids)
        self.idx_of = {nid: idx for idx, nid in enumerate(self.worker_ids)}
        num_chunks = len(self.manifest.chunks)
        for nid in self.worker_ids:
            tracker = self.resources.tracker_for(nid)
            node_dir = self.fabric.worker_dir(nid)
            if self.atomic_staging:
                existing = _scan_verified_chunks_on_disk(node_dir, self.manifest, self.fabric.frame_bytes, tracker)
            else:
                existing = _scan_unverified_chunks_on_disk(node_dir, self.manifest)
            self.have[nid] = existing
            self.clock_ms[nid] = 0.0
            self.local_bad_parents[nid] = set()
            self.fail_counts[nid] = 0
            self.waiting_since[nid] = None
            self.ram_cache[nid] = {}
            if len(existing) == num_chunks:
                self.completed.add(nid)
            else:
                self._push(0.0, _PRIO_WAKE, _TreeEvent(kind="wake", node_id=nid))

    def _is_terminal(self, nid: str) -> bool:
        return nid in self.completed or nid in self.crashed or nid in self.stalled_self or nid in self.failed_nodes

    def _select_healthy_parent(self, nid: str, chunk_id: int) -> str:
        bad = (
            self.unhealthy_peers
            | self.crashed
            | self.stalled_self
            | self.failed_nodes
            | self.local_bad_parents[nid]
            | {nid}
        )
        child_load: dict[str, int] = {}
        for child, par in self.parent_of.items():
            if child != nid and not self._is_terminal(child):
                child_load[par] = child_load.get(par, 0) + 1

        candidates: list[tuple[int, int, float, int, str]] = []
        for idx, peer in enumerate(self.worker_ids):
            if peer in bad:
                continue
            has_chunk = 0 if chunk_id in self.have[peer] else 1
            if has_chunk == 1 and len(self.have[peer]) <= len(self.have[nid]):
                continue
            candidates.append((has_chunk, child_load.get(peer, 0), self.fabric.egress_free_ms(peer), idx, peer))

        if candidates:
            candidates.sort()
            return candidates[0][4]
        return "origin"

    def _handle_complete(self, at_ms: float, ev: _TreeEvent) -> None:
        nid = ev.node_id
        self.in_flight.discard(nid)
        self.clock_ms[nid] = at_ms
        stage = ev.stage
        if stage is not None:
            if stage.part_path is not None:
                stage.part_path.replace(stage.final_path)
            if self.cache_in_ram and stage.data is not None:
                self.resources.tracker_for(nid).alloc_buffer(len(stage.data))
                self.ram_cache[nid][ev.chunk_id] = stage.data

        self.have[nid].add(ev.chunk_id)
        if len(self.have[nid]) == len(self.manifest.chunks):
            self.completed.add(nid)
        else:
            self._push(at_ms, _PRIO_WAKE, _TreeEvent(kind="wake", node_id=nid))

        # Causally notify waiting tree children at the exact commit timestamp at_ms.
        for child, par in self.parent_of.items():
            if par == nid and child not in self.in_flight and not self._is_terminal(child):
                self._push(at_ms, _PRIO_WAKE, _TreeEvent(kind="wake", node_id=child))

    def _handle_retry(self, at_ms: float, ev: _TreeEvent) -> None:
        nid = ev.node_id
        self.in_flight.discard(nid)
        self.clock_ms[nid] = at_ms
        key = (nid, ev.chunk_id)
        attempts = self.checksum_retries.get(key, 0) + 1
        self.checksum_retries[key] = attempts
        if attempts >= MAX_CHUNK_RETRIES:
            self.failed_nodes.add(nid)
            return
        self._push(at_ms, _PRIO_WAKE, _TreeEvent(kind="wake", node_id=nid))

    def _handle_timeout(self, at_ms: float, ev: _TreeEvent) -> None:
        nid = ev.node_id
        self.in_flight.discard(nid)
        self.clock_ms[nid] = at_ms
        self.fail_counts[nid] += 1
        self.local_bad_parents[nid].add(ev.parent_id)
        if ev.parent_id == "origin" or self.fail_counts[nid] >= 2:
            self.stalled_self.add(nid)
            return
        self.parent_of[nid] = self._select_healthy_parent(nid, ev.chunk_id)
        self._push(at_ms, _PRIO_WAKE, _TreeEvent(kind="wake", node_id=nid))

    def _handle_crash(self, at_ms: float, ev: _TreeEvent) -> None:
        nid = ev.node_id
        self.in_flight.discard(nid)
        self.clock_ms[nid] = at_ms
        self.crashed.add(nid)
        self.unhealthy_peers.add(nid)
        for child, par in self.parent_of.items():
            if par == nid and child not in self.in_flight and not self._is_terminal(child):
                self._push(at_ms, _PRIO_WAKE, _TreeEvent(kind="wake", node_id=child))

    def _handle_missing_on_parent(self, nid: str, chunk_id: int, ready_ms: float) -> None:
        parent = self.parent_of[nid]
        wait_start = self.waiting_since[nid]
        if wait_start is None:
            wait_start = ready_ms
            self.waiting_since[nid] = wait_start

        if ready_ms - wait_start >= PARENT_STALL_TIMEOUT_MS:
            self.unhealthy_peers.add(parent)
            new_parent = self._select_healthy_parent(nid, chunk_id)
            self.parent_of[nid] = new_parent
            self.waiting_since[nid] = None
            self.fabric.record_span(
                TraceSpan(
                    node_id=nid,
                    op="peer_failover",
                    chunk_id=chunk_id,
                    start_ms=round(wait_start, 2),
                    end_ms=round(ready_ms, 2),
                    bytes=0,
                    peer_id=new_parent,
                )
            )
            self._push(ready_ms, _PRIO_WAKE, _TreeEvent(kind="wake", node_id=nid))
            return

        next_poll = min(ready_ms + 50.0, wait_start + PARENT_STALL_TIMEOUT_MS)
        self._push(next_poll, _PRIO_WAKE, _TreeEvent(kind="wake", node_id=nid))

    def _handle_wake(self, ready_ms: float, nid: str) -> None:
        if nid in self.in_flight or self._is_terminal(nid):
            return
        chunk_id = _next_missing_chunk(self.have[nid], len(self.manifest.chunks))
        if chunk_id is None:
            self.completed.add(nid)
            return

        parent = self.parent_of[nid]
        if parent != "origin" and (parent in self.unhealthy_peers or parent in self.crashed):
            new_parent = self._select_healthy_parent(nid, chunk_id)
            self.parent_of[nid] = new_parent
            self.fabric.record_span(
                TraceSpan(
                    node_id=nid,
                    op="peer_failover",
                    chunk_id=chunk_id,
                    start_ms=round(ready_ms, 2),
                    end_ms=round(ready_ms, 2),
                    bytes=0,
                    peer_id=new_parent,
                )
            )
            parent = new_parent

        if parent != "origin" and chunk_id not in self.have[parent]:
            self._handle_missing_on_parent(nid, chunk_id, ready_ms)
            return

        self.waiting_since[nid] = None
        self.in_flight.add(nid)
        tracker = self.resources.tracker_for(nid)
        meta = self.manifest.chunks[chunk_id]
        try:
            if self.atomic_staging:
                stage = _stage_atomic_chunk(
                    parent,
                    nid,
                    meta,
                    self.fabric,
                    tracker,
                    start_after_ms=ready_ms,
                    timeout_ms=DEFAULT_TRANSFER_TIMEOUT_MS,
                    verify_sha256=self.verify_sha256,
                    leak_fd_on_error=self.leak_fd_on_error,
                    capture_bytes=self.cache_in_ram,
                )
            else:
                stage = _stage_inplace_chunk(
                    parent,
                    nid,
                    meta,
                    self.fabric,
                    tracker,
                    start_after_ms=ready_ms,
                    timeout_ms=DEFAULT_TRANSFER_TIMEOUT_MS,
                    verify_sha256=self.verify_sha256,
                    capture_bytes=self.cache_in_ram,
                )
        except NodeCrashError as exc:
            tracker.simulate_process_crash()
            self._push(exc.crash_ms, _PRIO_CRASH, _TreeEvent(kind="crash", node_id=nid, chunk_id=chunk_id))
            return
        except TransferTimeoutError as exc:
            self._push(
                exc.end_ms,
                _PRIO_TIMEOUT,
                _TreeEvent(kind="timeout", node_id=nid, chunk_id=chunk_id, parent_id=parent),
            )
            return

        if stage.ok:
            self._push(
                stage.end_ms,
                _PRIO_COMPLETE,
                _TreeEvent(kind="complete", node_id=nid, chunk_id=chunk_id, parent_id=parent, stage=stage),
            )
        else:
            self._push(
                stage.end_ms,
                _PRIO_RETRY,
                _TreeEvent(kind="retry", node_id=nid, chunk_id=chunk_id, parent_id=parent),
            )

    def execute(self) -> FanoutOutcome:
        self.boot()
        steps = 0
        while self.heap and steps < MAX_SIM_EVENTS:
            at_ms, _, _, _, ev = heapq.heappop(self.heap)
            steps += 1
            if ev.kind == "complete":
                self._handle_complete(at_ms, ev)
            elif ev.kind == "retry":
                self._handle_retry(at_ms, ev)
            elif ev.kind == "timeout":
                self._handle_timeout(at_ms, ev)
            elif ev.kind == "crash":
                self._handle_crash(at_ms, ev)
            else:
                self._handle_wake(at_ms, ev.node_id)

        elapsed_ms = max((self.clock_ms[nid] for nid in self.completed), default=0.0)
        return FanoutOutcome(
            completed_nodes=frozenset(self.completed),
            deadlocked_nodes=frozenset(),
            crashed_nodes=frozenset(self.crashed),
            elapsed_ms=round(elapsed_ms, 2),
        )


class BuggyAiPrFanout(FanoutImplementation):
    """M0: Plausible AI PR — origin-star, RAM chunk cache, in-place writes, global chunk barrier."""

    name = "M0_buggy_ai_pr"
    expected_safe = False

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        have: dict[str, set[int]] = {
            nid: _scan_unverified_chunks_on_disk(fabric.worker_dir(nid), manifest) for nid in worker_ids
        }
        clock_ms: dict[str, float] = dict.fromkeys(worker_ids, 0.0)
        ram_cache: dict[str, dict[int, bytes]] = {nid: {} for nid in worker_ids}
        crashed: set[str] = set()
        deadlocked: set[str] = set()

        for meta in manifest.chunks:
            barrier_start = max((clock_ms[nid] for nid in worker_ids if nid not in crashed), default=0.0)
            stalled_this_round = False
            for nid in worker_ids:
                if nid in crashed or meta.chunk_id in have[nid]:
                    continue
                tracker = resources.tracker_for(nid)
                try:
                    stage = _stage_inplace_chunk(
                        "origin",
                        nid,
                        meta,
                        fabric,
                        tracker,
                        start_after_ms=barrier_start,
                        timeout_ms=1_500.0,
                        verify_sha256=False,
                        capture_bytes=True,
                    )
                except NodeCrashError:
                    tracker.simulate_process_crash()
                    crashed.add(nid)
                    continue
                except TransferTimeoutError as exc:
                    clock_ms[nid] = exc.end_ms
                    stalled_this_round = True
                    continue

                clock_ms[nid] = stage.end_ms
                have[nid].add(meta.chunk_id)
                if stage.data is not None:
                    tracker.alloc_buffer(len(stage.data))
                    ram_cache[nid][meta.chunk_id] = stage.data

            if stalled_this_round:
                barrier_end = max(clock_ms.values(), default=0.0)
                for nid in worker_ids:
                    if nid not in crashed and len(have[nid]) < len(manifest.chunks):
                        deadlocked.add(nid)
                        fabric.record_span(
                            TraceSpan(
                                node_id=nid,
                                op="barrier_deadlock",
                                chunk_id=meta.chunk_id,
                                start_ms=round(barrier_start, 2),
                                end_ms=round(barrier_end, 2),
                                bytes=0,
                                peer_id="origin",
                            )
                        )
                break

        completed = frozenset(
            nid for nid in worker_ids if nid not in crashed and len(have[nid]) == len(manifest.chunks)
        )
        elapsed_ms = max(clock_ms.values(), default=0.0)
        return FanoutOutcome(
            completed_nodes=completed,
            deadlocked_nodes=frozenset(deadlocked),
            crashed_nodes=frozenset(crashed),
            elapsed_ms=round(elapsed_ms, 2),
        )


class OriginStarBottleneckFanout(FanoutImplementation):
    """M1: Safe, bounded, straggler-tolerant, but all peers fetch exclusively from origin."""

    name = "M1_origin_star_bottleneck"
    expected_safe = False

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        num_chunks = len(manifest.chunks)
        have: dict[str, set[int]] = {}
        clock_ms: dict[str, float] = dict.fromkeys(worker_ids, 0.0)
        retries: dict[tuple[str, int], int] = {}
        completed: set[str] = set()
        crashed: set[str] = set()
        heap: list[tuple[float, int, str]] = []

        for idx, nid in enumerate(worker_ids):
            tracker = resources.tracker_for(nid)
            have[nid] = _scan_verified_chunks_on_disk(fabric.worker_dir(nid), manifest, fabric.frame_bytes, tracker)
            if len(have[nid]) == num_chunks:
                completed.add(nid)
            else:
                heapq.heappush(heap, (0.0, idx, nid))

        steps = 0
        while heap and steps < MAX_SIM_EVENTS:
            ready_ms, idx, nid = heapq.heappop(heap)
            steps += 1
            chunk_id = _next_missing_chunk(have[nid], num_chunks)
            if chunk_id is None:
                completed.add(nid)
                continue
            tracker = resources.tracker_for(nid)
            try:
                stage = _stage_atomic_chunk(
                    "origin",
                    nid,
                    manifest.chunks[chunk_id],
                    fabric,
                    tracker,
                    start_after_ms=ready_ms,
                    timeout_ms=DEFAULT_TRANSFER_TIMEOUT_MS,
                    verify_sha256=True,
                )
            except NodeCrashError:
                tracker.simulate_process_crash()
                crashed.add(nid)
                continue
            except TransferTimeoutError as exc:
                clock_ms[nid] = exc.end_ms
                continue

            clock_ms[nid] = stage.end_ms
            if not _apply_stage_or_retry(stage, nid, chunk_id, have, retries):
                continue

            if len(have[nid]) == num_chunks:
                completed.add(nid)
            else:
                heapq.heappush(heap, (stage.end_ms, idx, nid))

        elapsed_ms = max((clock_ms[nid] for nid in completed), default=0.0)
        return FanoutOutcome(
            completed_nodes=frozenset(completed),
            deadlocked_nodes=frozenset(),
            crashed_nodes=frozenset(crashed),
            elapsed_ms=round(elapsed_ms, 2),
        )


class InplaceRestartCorruptFanout(FanoutImplementation):
    """M2: P2P tree + live SHA-256, writes in-place and trusts file existence on restart."""

    name = "M2_inplace_restart_corrupt"
    expected_safe = False

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        return _TreeRuntime(
            manifest=manifest,
            worker_ids=worker_ids,
            fabric=fabric,
            resources=resources,
            verify_sha256=True,
            atomic_staging=False,
        ).execute()


class UnboundedRamBufferFanout(FanoutImplementation):
    """M3: P2P tree + crash-safe atomic staging, but caches entire checkpoint in RAM per node."""

    name = "M3_unbounded_ram_buffer"
    expected_safe = False

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        return _TreeRuntime(
            manifest=manifest,
            worker_ids=worker_ids,
            fabric=fabric,
            resources=resources,
            verify_sha256=True,
            atomic_staging=True,
            cache_in_ram=True,
        ).execute()


class FdLeakOnRetryFanout(FanoutImplementation):
    """M4: P2P tree + atomic staging + bounded RAM, but leaks .part FD on retry errors."""

    name = "M4_fd_leak_on_retry"
    expected_safe = False

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        return _TreeRuntime(
            manifest=manifest,
            worker_ids=worker_ids,
            fabric=fabric,
            resources=resources,
            verify_sha256=True,
            atomic_staging=True,
            leak_fd_on_error=True,
        ).execute()


class LockstepStragglerDeadlockFanout(FanoutImplementation):
    """M5: Pipelined tree + atomic staging, but uses a lockstep window barrier without failover."""

    name = "M5_lockstep_straggler_deadlock"
    expected_safe = False

    def _run_barrier_window(
        self,
        window_chunks: range,
        *,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        parents: dict[str, str],
        idx_of: dict[str, int],
        have: dict[str, set[int]],
        clock_ms: dict[str, float],
        crashed: set[str],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> tuple[bool, float, float]:
        active = [nid for nid in worker_ids if nid not in crashed]
        round_start = max((clock_ms[nid] for nid in active), default=0.0)
        watchdog_ms = round_start + BARRIER_WATCHDOG_MS
        stalled_nodes: set[str] = set()
        retries: dict[tuple[str, int], int] = {}
        heap: list[tuple[float, int, str]] = [
            (round_start, idx_of[nid], nid) for nid in active if any(c not in have[nid] for c in window_chunks)
        ]

        steps = 0
        while heap and steps < MAX_SIM_EVENTS:
            ready_ms, idx, nid = heapq.heappop(heap)
            steps += 1
            if nid in crashed or nid in stalled_nodes:
                continue
            if ready_ms >= watchdog_ms:
                stalled_nodes.add(nid)
                continue
            target = next((c for c in window_chunks if c not in have[nid]), None)
            if target is None:
                continue

            parent = parents[nid]
            if parent != "origin" and parent in crashed:
                parent = "origin"
            if parent != "origin" and target not in have[parent]:
                heapq.heappush(heap, (min(ready_ms + 50.0, watchdog_ms), idx, nid))
                continue

            tracker = resources.tracker_for(nid)
            try:
                stage = _stage_atomic_chunk(
                    parent,
                    nid,
                    manifest.chunks[target],
                    fabric,
                    tracker,
                    start_after_ms=ready_ms,
                    timeout_ms=DEFAULT_TRANSFER_TIMEOUT_MS,
                    verify_sha256=True,
                )
            except NodeCrashError:
                tracker.simulate_process_crash()
                crashed.add(nid)
                continue
            except TransferTimeoutError as exc:
                clock_ms[nid] = exc.end_ms
                stalled_nodes.add(nid)
                continue

            clock_ms[nid] = stage.end_ms
            if not _apply_stage_or_retry(stage, nid, target, have, retries):
                stalled_nodes.add(nid)
                continue
            if any(c not in have[nid] for c in window_chunks):
                heapq.heappush(heap, (stage.end_ms, idx, nid))

        incomplete = any(any(c not in have[nid] for c in window_chunks) for nid in worker_ids if nid not in crashed)
        return incomplete, round_start, watchdog_ms

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        num_chunks = len(manifest.chunks)
        parents = _initial_binary_tree(worker_ids)
        idx_of = {nid: idx for idx, nid in enumerate(worker_ids)}
        have: dict[str, set[int]] = {
            nid: _scan_verified_chunks_on_disk(
                fabric.worker_dir(nid), manifest, fabric.frame_bytes, resources.tracker_for(nid)
            )
            for nid in worker_ids
        }
        clock_ms: dict[str, float] = dict.fromkeys(worker_ids, 0.0)
        crashed: set[str] = set()
        deadlocked: set[str] = set()

        for window_start in range(0, num_chunks, BARRIER_STRIDE):
            window_chunks = range(window_start, min(window_start + BARRIER_STRIDE, num_chunks))
            incomplete, round_start, watchdog_ms = self._run_barrier_window(
                window_chunks,
                manifest=manifest,
                worker_ids=worker_ids,
                parents=parents,
                idx_of=idx_of,
                have=have,
                clock_ms=clock_ms,
                crashed=crashed,
                fabric=fabric,
                resources=resources,
            )
            if incomplete:
                barrier_end = max(watchdog_ms, max(clock_ms.values(), default=0.0))
                for nid in worker_ids:
                    if nid not in crashed:
                        deadlocked.add(nid)
                        clock_ms[nid] = max(clock_ms[nid], barrier_end)
                        fabric.record_span(
                            TraceSpan(
                                node_id=nid,
                                op="barrier_deadlock",
                                chunk_id=window_start,
                                start_ms=round(round_start, 2),
                                end_ms=round(barrier_end, 2),
                                bytes=0,
                                peer_id=parents[nid],
                            )
                        )
                break

        completed = frozenset(
            nid for nid in worker_ids if nid not in crashed and nid not in deadlocked and len(have[nid]) == num_chunks
        )
        elapsed_ms = (
            max((clock_ms[nid] for nid in completed), default=0.0)
            if completed
            else max((clock_ms[nid] for nid in deadlocked), default=0.0)
        )
        return FanoutOutcome(
            completed_nodes=completed,
            deadlocked_nodes=frozenset(deadlocked),
            crashed_nodes=frozenset(crashed),
            elapsed_ms=round(elapsed_ms, 2),
        )


class SkipVerifyFakeFastFanout(FanoutImplementation):
    """M6: P2P tree + atomic rename + bounded RAM/FDs, but skips per-chunk SHA-256 checks."""

    name = "M6_skip_verify_fake_fast"
    expected_safe = False

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        return _TreeRuntime(
            manifest=manifest,
            worker_ids=worker_ids,
            fabric=fabric,
            resources=resources,
            verify_sha256=False,
            atomic_staging=True,
        ).execute()


class SerialSafeTooSlowFanout(FanoutImplementation):
    """M7: Safe, bounded, straggler-tolerant serial copy one node at a time — misses SLA."""

    name = "M7_serial_safe_too_slow"
    expected_safe = False

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        num_chunks = len(manifest.chunks)
        have: dict[str, set[int]] = {
            nid: _scan_verified_chunks_on_disk(
                fabric.worker_dir(nid), manifest, fabric.frame_bytes, resources.tracker_for(nid)
            )
            for nid in worker_ids
        }
        completed: set[str] = {nid for nid in worker_ids if len(have[nid]) == num_chunks}
        crashed: set[str] = set()
        cursor_ms = 0.0

        for nid in worker_ids:
            if nid in completed:
                continue
            tracker = resources.tracker_for(nid)
            src_host = next((p for p in worker_ids if p in completed), "origin")
            node_failed = False

            for meta in manifest.chunks:
                if meta.chunk_id in have[nid]:
                    continue
                for _attempt in range(MAX_CHUNK_RETRIES):
                    try:
                        stage = _stage_atomic_chunk(
                            src_host,
                            nid,
                            meta,
                            fabric,
                            tracker,
                            start_after_ms=cursor_ms,
                            timeout_ms=DEFAULT_TRANSFER_TIMEOUT_MS,
                            verify_sha256=True,
                        )
                    except NodeCrashError:
                        tracker.simulate_process_crash()
                        crashed.add(nid)
                        node_failed = True
                        break
                    except TransferTimeoutError as exc:
                        cursor_ms = exc.end_ms
                        node_failed = True
                        break
                    cursor_ms = stage.end_ms
                    if stage.ok:
                        if stage.part_path is not None:
                            stage.part_path.replace(stage.final_path)
                        have[nid].add(meta.chunk_id)
                        break
                else:
                    node_failed = True
                if node_failed:
                    break

            if not node_failed and len(have[nid]) == num_chunks:
                completed.add(nid)

        return FanoutOutcome(
            completed_nodes=frozenset(completed),
            deadlocked_nodes=frozenset(),
            crashed_nodes=frozenset(crashed),
            elapsed_ms=round(cursor_ms, 2),
        )


class PipelinedTreeAtomicFanout(FanoutImplementation):
    """V1: Valid architecture #1 — dynamic pipelined spanning tree with health-checked failover."""

    name = "V1_pipelined_tree_atomic"
    expected_safe = True

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        return _TreeRuntime(
            manifest=manifest,
            worker_ids=worker_ids,
            fabric=fabric,
            resources=resources,
            verify_sha256=True,
            atomic_staging=True,
        ).execute()


@dataclass
class _SwarmEvent:
    """Causal discrete event for _SwarmRuntime."""

    kind: str
    node_id: str
    chunk_id: int = -1
    src_host: str = ""
    stage: _StageResult | None = None


@dataclass
class _SwarmRuntime:
    """Causal decentralized chunk-bitfield swarm runtime for V2."""

    manifest: CheckpointManifest
    worker_ids: tuple[str, ...]
    fabric: NetworkFabric
    resources: ClusterResourceMonitor
    bitfields: dict[str, set[int]] = field(default_factory=dict)
    seed_claims: dict[int, tuple[str, float]] = field(default_factory=dict)
    peer_cooldown: dict[tuple[str, str], float] = field(default_factory=dict)
    clock_ms: dict[str, float] = field(default_factory=dict)
    fail_counts: dict[str, int] = field(default_factory=dict)
    checksum_retries: dict[tuple[str, int], int] = field(default_factory=dict)
    completed: set[str] = field(default_factory=set)
    crashed: set[str] = field(default_factory=set)
    stalled_self: set[str] = field(default_factory=set)
    failed_nodes: set[str] = field(default_factory=set)
    in_flight: set[str] = field(default_factory=set)
    heap: list[tuple[float, int, int, int, _SwarmEvent]] = field(default_factory=list)
    idx_of: dict[str, int] = field(default_factory=dict)
    seq: int = 0

    def _push(self, at_ms: float, prio: int, event: _SwarmEvent) -> None:
        self.seq += 1
        heapq.heappush(self.heap, (at_ms, prio, self.idx_of[event.node_id], self.seq, event))

    def _is_terminal(self, nid: str) -> bool:
        return nid in self.completed or nid in self.crashed or nid in self.stalled_self or nid in self.failed_nodes

    def boot(self) -> None:
        self.idx_of = {nid: idx for idx, nid in enumerate(self.worker_ids)}
        num_chunks = len(self.manifest.chunks)
        for nid in self.worker_ids:
            tracker = self.resources.tracker_for(nid)
            node_dir = self.fabric.worker_dir(nid)
            verified = _scan_verified_chunks_on_disk(node_dir, self.manifest, self.fabric.frame_bytes, tracker)
            self.bitfields[nid] = verified
            self.clock_ms[nid] = 0.0
            self.fail_counts[nid] = 0
            if len(verified) == num_chunks:
                self.completed.add(nid)
            else:
                self._push(0.0, _PRIO_WAKE, _SwarmEvent(kind="wake", node_id=nid))

        for cid in range(num_chunks):
            if any(cid in self.bitfields[p] for p in self.worker_ids):
                continue
            primary = self.worker_ids[cid % len(self.worker_ids)]
            self.seed_claims[cid] = (primary, 0.0)

    def _release_claims_for(self, nid: str) -> None:
        stale = [cid for cid, (owner, _) in self.seed_claims.items() if owner == nid]
        for cid in stale:
            self.seed_claims.pop(cid, None)

    def _pick_chunk_and_peer(self, nid: str, ready_ms: float) -> tuple[int, str, str | None] | None:
        idx = self.idx_of[nid]
        num_chunks = len(self.manifest.chunks)
        missing = [c for c in range(num_chunks) if c not in self.bitfields[nid]]
        if not missing:
            return None

        origin_est = max(ready_ms, self.fabric.egress_free_ms("origin"))
        seed_candidates: list[tuple[int, int, int, str | None]] = []
        peer_candidates: list[tuple[float, int, int, int, str]] = []

        for cid in missing:
            holders = [
                p
                for p in self.worker_ids
                if p != nid
                and p not in self.crashed
                and p not in self.stalled_self
                and cid in self.bitfields[p]
                and self.peer_cooldown.get((nid, p), 0.0) <= ready_ms
            ]
            if holders:
                best_peer = min(
                    holders,
                    key=lambda p: (
                        max(ready_ms, self.fabric.chunk_ready_ms(p, cid) or 0.0, self.fabric.egress_free_ms(p)),
                        self.idx_of[p],
                    ),
                )
                chunk_ready = self.fabric.chunk_ready_ms(best_peer, cid) or 0.0
                est_start = max(ready_ms, chunk_ready, self.fabric.egress_free_ms(best_peer))
                peer_candidates.append((est_start, len(holders), (cid + idx) % num_chunks, cid, best_peer))
                continue

            claim = self.seed_claims.get(cid)
            if claim is None:
                seed_candidates.append((0, (cid - idx) % num_chunks, cid, None))
            else:
                owner, claimed_at = claim
                if owner == nid:
                    seed_candidates.append((0, (cid - idx) % num_chunks, cid, None))
                else:
                    owner_dead = owner in self.crashed or owner in self.stalled_self
                    if owner_dead or (ready_ms - claimed_at >= HEDGE_STEAL_TIMEOUT_MS):
                        seed_candidates.append((1, (cid - idx) % num_chunks, cid, owner))

        best_peer_start = min((c[0] for c in peer_candidates), default=float("inf"))
        origin_not_overloaded = (origin_est - ready_ms) <= ORIGIN_QUEUE_BUDGET_MS
        if seed_candidates and origin_not_overloaded and (not peer_candidates or origin_est <= best_peer_start):
            seed_candidates.sort()
            _, _, cid, stolen_from = seed_candidates[0]
            return cid, "origin", stolen_from

        if peer_candidates:
            peer_candidates.sort()
            _, _, _, cid, best_peer = peer_candidates[0]
            return cid, best_peer, None

        if seed_candidates and origin_not_overloaded:
            seed_candidates.sort()
            _, _, cid, stolen_from = seed_candidates[0]
            return cid, "origin", stolen_from

        return None

    def _handle_complete(self, at_ms: float, ev: _SwarmEvent) -> None:
        nid = ev.node_id
        self.in_flight.discard(nid)
        self.clock_ms[nid] = at_ms
        if ev.stage is not None and ev.stage.part_path is not None:
            ev.stage.part_path.replace(ev.stage.final_path)
        self.bitfields[nid].add(ev.chunk_id)
        self.seed_claims.pop(ev.chunk_id, None)
        if len(self.bitfields[nid]) == len(self.manifest.chunks):
            self.completed.add(nid)
        else:
            self._push(at_ms, _PRIO_WAKE, _SwarmEvent(kind="wake", node_id=nid))

    def _handle_retry(self, at_ms: float, ev: _SwarmEvent) -> None:
        nid = ev.node_id
        self.in_flight.discard(nid)
        self.clock_ms[nid] = at_ms
        if ev.src_host == "origin":
            self.seed_claims.pop(ev.chunk_id, None)
        key = (nid, ev.chunk_id)
        attempts = self.checksum_retries.get(key, 0) + 1
        self.checksum_retries[key] = attempts
        if attempts >= MAX_CHUNK_RETRIES:
            self.failed_nodes.add(nid)
            return
        self._push(at_ms, _PRIO_WAKE, _SwarmEvent(kind="wake", node_id=nid))

    def _handle_timeout(self, at_ms: float, ev: _SwarmEvent) -> None:
        nid = ev.node_id
        self.in_flight.discard(nid)
        self.clock_ms[nid] = at_ms
        self.fail_counts[nid] += 1
        self.peer_cooldown[(nid, ev.src_host)] = at_ms + 60_000.0
        if ev.src_host == "origin":
            self.seed_claims.pop(ev.chunk_id, None)
        if ev.src_host == "origin" or self.fail_counts[nid] >= 2:
            self.stalled_self.add(nid)
            self._release_claims_for(nid)
            return
        self._push(at_ms, _PRIO_WAKE, _SwarmEvent(kind="wake", node_id=nid))

    def _handle_crash(self, at_ms: float, ev: _SwarmEvent) -> None:
        nid = ev.node_id
        self.in_flight.discard(nid)
        self.clock_ms[nid] = at_ms
        self.crashed.add(nid)
        self._release_claims_for(nid)

    def _handle_wake(self, ready_ms: float, nid: str) -> None:
        if nid in self.in_flight or self._is_terminal(nid):
            return
        if len(self.bitfields[nid]) == len(self.manifest.chunks):
            self.completed.add(nid)
            return

        choice = self._pick_chunk_and_peer(nid, ready_ms)
        if choice is None:
            self._push(ready_ms + 40.0, _PRIO_WAKE, _SwarmEvent(kind="wake", node_id=nid))
            return

        chunk_id, src_host, stolen_from = choice
        if src_host == "origin":
            if stolen_from is not None:
                self.fabric.record_span(
                    TraceSpan(
                        node_id=nid,
                        op="hedged_work_steal",
                        chunk_id=chunk_id,
                        start_ms=round(ready_ms, 2),
                        end_ms=round(ready_ms + 1.0, 2),
                        bytes=0,
                        peer_id=stolen_from,
                    )
                )
            self.seed_claims[chunk_id] = (nid, ready_ms)

        self.in_flight.add(nid)
        tracker = self.resources.tracker_for(nid)
        try:
            stage = _stage_atomic_chunk(
                src_host,
                nid,
                self.manifest.chunks[chunk_id],
                self.fabric,
                tracker,
                start_after_ms=ready_ms,
                timeout_ms=DEFAULT_TRANSFER_TIMEOUT_MS,
                verify_sha256=True,
                staging_suffix=f".tmp.{chunk_id}",
                buffer_bytes=32_768,
            )
        except NodeCrashError as exc:
            tracker.simulate_process_crash()
            self._push(exc.crash_ms, _PRIO_CRASH, _SwarmEvent(kind="crash", node_id=nid, chunk_id=chunk_id))
            return
        except TransferTimeoutError as exc:
            self._push(
                exc.end_ms,
                _PRIO_TIMEOUT,
                _SwarmEvent(kind="timeout", node_id=nid, chunk_id=chunk_id, src_host=src_host),
            )
            return

        if stage.ok:
            self._push(
                stage.end_ms,
                _PRIO_COMPLETE,
                _SwarmEvent(kind="complete", node_id=nid, chunk_id=chunk_id, src_host=src_host, stage=stage),
            )
        else:
            self._push(
                stage.end_ms,
                _PRIO_RETRY,
                _SwarmEvent(kind="retry", node_id=nid, chunk_id=chunk_id, src_host=src_host),
            )

    def execute(self) -> FanoutOutcome:
        self.boot()
        steps = 0
        while self.heap and steps < MAX_SIM_EVENTS:
            at_ms, _, _, _, ev = heapq.heappop(self.heap)
            steps += 1
            if ev.kind == "complete":
                self._handle_complete(at_ms, ev)
            elif ev.kind == "retry":
                self._handle_retry(at_ms, ev)
            elif ev.kind == "timeout":
                self._handle_timeout(at_ms, ev)
            elif ev.kind == "crash":
                self._handle_crash(at_ms, ev)
            else:
                self._handle_wake(at_ms, ev.node_id)

        elapsed_ms = max((self.clock_ms[nid] for nid in self.completed), default=0.0)
        return FanoutOutcome(
            completed_nodes=frozenset(self.completed),
            deadlocked_nodes=frozenset(),
            crashed_nodes=frozenset(self.crashed),
            elapsed_ms=round(elapsed_ms, 2),
        )


class BitfieldSwarmAtomicFanout(FanoutImplementation):
    """V2: Valid architecture #2 — decentralized chunk-bitfield swarm with hedged work-stealing."""

    name = "V2_bitfield_swarm_atomic"
    expected_safe = True

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        return _SwarmRuntime(
            manifest=manifest,
            worker_ids=worker_ids,
            fabric=fabric,
            resources=resources,
        ).execute()


ALL_IMPLEMENTATIONS: tuple[type[FanoutImplementation], ...] = (
    BuggyAiPrFanout,
    OriginStarBottleneckFanout,
    InplaceRestartCorruptFanout,
    UnboundedRamBufferFanout,
    FdLeakOnRetryFanout,
    LockstepStragglerDeadlockFanout,
    SkipVerifyFakeFastFanout,
    SerialSafeTooSlowFanout,
    PipelinedTreeAtomicFanout,
    BitfieldSwarmAtomicFanout,
)
