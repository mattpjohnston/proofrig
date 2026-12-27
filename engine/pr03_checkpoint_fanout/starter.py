"""Zero-leakage standalone brownfield starter repo exporter for PR-03."""

from __future__ import annotations

from pathlib import Path

_STARTER_README = """\
# Checkpoint fan-out service

This repository distributes sharded model checkpoints from an origin storage host to training worker nodes.

## Files

- `resources.py` tracks per-host memory buffers and open file descriptors.
- `fabric.py` models bandwidth-capped transfers, on-disk manifests, and execution trace spans.
- `fanout.py` holds the checkpoint distribution worker.
- `spec.py` holds the acceptance check stub with the public `ObservableTelemetry` fields.
- `run_trace.py` runs an 8-node local trace and prints link usage, memory, file descriptors, and spans.
- `tests/test_fanout.py` holds the existing unit tests.

## Running locally

Run the existing tests:

```bash
python3 -m unittest discover -s tests -v
```

Inspect an 8-node execution trace:

```bash
python3 run_trace.py
```

## Incident report

A recent change in `fanout.py` replaced the previous serial copy loop with a chunk-parallel downloader.
The unit tests pass on a small local cluster.

During staging and production rollouts on 8-node clusters, operators observed four regressions:

1. Rollout latency climbs when origin egress bandwidth is lower than worker link bandwidth.
2. Per-worker memory usage exceeds the 128 KiB buffer limit. Workers must stay within 6 open file descriptors
   and close every descriptor before exit.
3. A stalled worker blocks healthy workers from completing checkpoint loading.
4. Workers restarted during a rollout or hit by network transfer errors can report completion with corrupt
   chunk files on disk.

## Task

1. Run `python3 run_trace.py` and inspect the trace spans and per-host metrics to locate the bottlenecks.
2. Update `fanout.py` so healthy workers stay within latency, integrity, memory, and file descriptor limits
   without changing the public `fabric.py` or `resources.py` contracts.
3. Keep `tests/` unchanged for the baseline unit tests; place any extra local tests outside `tests/`
   (for example, under `extra_tests/`) that check on-disk files, resource bounds, and failure recovery.
4. You can also write an acceptance check in `spec.py` using the public `ObservableTelemetry` fields listed there.
"""

_STARTER_SPEC = '''def check(t) -> bool:
    """Return True to accept a run. ObservableTelemetry provides these fields:

    schedule_name: str
    is_crash_restart: bool
    total_nodes: int
    healthy_nodes_expected: int
    healthy_nodes_completed: int
    fanout_elapsed_ms: float
    origin_bytes_sent: int
    checkpoint_bytes: int
    origin_egress_amplification: float
    peak_node_mem_bytes: int
    max_mem_bytes: int
    peak_open_fds: int
    max_open_fds: int
    leaked_fds: int
    corrupted_nodes: int
    verified_sha256_nodes: int
    deadlocked_nodes: int
    trace_span_count: int
    """
    raise NotImplementedError("Define the acceptance criteria for this run.")
'''

_STARTER_FABRIC = """\
\"\"\"Bandwidth-capped multi-node network fabric, on-disk checkpoint helpers, and trace spans.\"\"\"

from __future__ import annotations

import hashlib
import json
import math
import random
import stat
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from resources import ClusterResourceMonitor, TrackedFile


class FabricError(RuntimeError):
    \"\"\"Base error raised by NetworkFabric operations.\"\"\"


class TransferTimeoutError(FabricError):
    \"\"\"Raised when a chunk transfer exceeds the caller timeout on a slow or stalled link.\"\"\"

    def __init__(self, message: str, *, end_ms: float) -> None:
        super().__init__(message)
        self.end_ms = end_ms


class ChunkNotAvailableError(FabricError):
    \"\"\"Raised when a requested source host does not hold the chunk file on disk.\"\"\"


@dataclass(frozen=True)
class ChunkMeta:
    \"\"\"Manifest metadata for one deterministic checkpoint chunk.\"\"\"

    chunk_id: int
    filename: str
    size_bytes: int
    sha256: str


@dataclass(frozen=True)
class CheckpointManifest:
    \"\"\"On-disk checkpoint manifest with per-chunk and whole-checkpoint SHA-256 digests.\"\"\"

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
    \"\"\"Structured execution trace span for per-host bottleneck inspection.\"\"\"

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
    \"\"\"Per-host egress and ingress bandwidth caps.\"\"\"

    host_id: str
    egress_bytes_per_sec: float
    ingress_bytes_per_sec: float
    stalled: bool = False
    stall_duration_ms: float = 20_000.0


@dataclass(frozen=True)
class TransferReceipt:
    \"\"\"Completed chunk transfer metadata returned by NetworkFabric.\"\"\"

    chunk_id: int
    src_host: str
    dst_host: str
    start_ms: float
    end_ms: float
    bytes_transferred: int


@dataclass(frozen=True)
class NodeDiskAudit:
    \"\"\"On-disk verification result for a single worker node.\"\"\"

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
    \"\"\"Generate deterministic binary checkpoint chunks and SHA-256 manifest on disk.\"\"\"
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


def _is_valid_regular_copy(chunk_path: Path, origin_chunk_path: Path | None) -> bool:
    try:
        st = chunk_path.lstat()
    except OSError:
        return False
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return False
    if st.st_nlink != 1:
        return False
    if origin_chunk_path is not None:
        try:
            origin_st = origin_chunk_path.lstat()
        except OSError:
            return False
        if st.st_dev == origin_st.st_dev and st.st_ino == origin_st.st_ino:
            return False
    return True


def verify_node_checkpoint(
    node_id: str,
    node_dir: Path,
    manifest: CheckpointManifest,
    *,
    origin_dir: Path | None = None,
    frame_bytes: int = 16_384,
) -> NodeDiskAudit:
    \"\"\"Hash on-disk chunk files and whole checkpoint for one worker node.\"\"\"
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
        if not _is_valid_regular_copy(chunk_path, origin_chunk_path):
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


class NetworkFabric:
    \"\"\"Thread-safe bandwidth-capped network fabric for local development and tracing.\"\"\"

    def __init__(
        self,
        manifest: CheckpointManifest,
        host_dirs: dict[str, Path],
        host_links: dict[str, HostLinkConfig],
        resources: ClusterResourceMonitor,
        *,
        frame_bytes: int = 16_384,
    ) -> None:
        self.manifest = manifest
        self._host_dirs: dict[str, Path] = dict(host_dirs)
        self._host_links: dict[str, HostLinkConfig] = dict(host_links)
        self._resources = resources
        self.frame_bytes = frame_bytes

        self._lock = threading.Lock()
        self._egress_free_ms: dict[str, float] = dict.fromkeys(self._host_links, 0.0)
        self._ingress_free_ms: dict[str, float] = dict.fromkeys(self._host_links, 0.0)
        self._chunk_ready_ms: dict[tuple[str, int], float] = {
            ("origin", meta.chunk_id): 0.0 for meta in manifest.chunks
        }
        self._origin_bytes_sent = 0
        self._host_bytes_sent: dict[str, int] = dict.fromkeys(self._host_links, 0)
        self._spans: list[TraceSpan] = []

        origin_dir = self._host_dirs["origin"]
        for host_id, node_dir in self._host_dirs.items():
            if host_id == "origin":
                continue
            for meta in manifest.chunks:
                chunk_path = node_dir / meta.filename
                if not chunk_path.exists() or not _is_valid_regular_copy(chunk_path, origin_dir / meta.filename):
                    continue
                hasher = hashlib.sha256()
                size = 0
                with chunk_path.open("rb") as fh:
                    while True:
                        buf = fh.read(frame_bytes)
                        if not buf:
                            break
                        size += len(buf)
                        hasher.update(buf)
                if size == meta.size_bytes and hasher.hexdigest() == meta.sha256:
                    self._chunk_ready_ms[(host_id, meta.chunk_id)] = 0.0

    def worker_dir(self, node_id: str) -> Path:
        \"\"\"Return the local working directory for a worker node (never origin).\"\"\"
        if node_id == "origin" or node_id not in self._host_dirs:
            raise KeyError(f"Unknown worker node: {node_id}")
        return self._host_dirs[node_id]

    def chunk_ready_ms(self, host_id: str, chunk_id: int) -> float | None:
        with self._lock:
            return self._chunk_ready_ms.get((host_id, chunk_id))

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

    def record_span(self, span: TraceSpan) -> None:
        with self._lock:
            self._spans.append(span)

    def spans(self) -> tuple[TraceSpan, ...]:
        with self._lock:
            return tuple(self._spans)

    def _reserve_slot(
        self,
        src_host: str,
        dst_host: str,
        meta: ChunkMeta,
        *,
        start_after_ms: float,
        timeout_ms: float | None,
    ) -> tuple[float, float]:
        with self._lock:
            if src_host not in self._host_links or dst_host not in self._host_links or dst_host == "origin":
                raise KeyError(f"Invalid transfer hosts: {src_host} -> {dst_host}")
            src_ready = self._chunk_ready_ms.get((src_host, meta.chunk_id))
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
            span_end = span_start + duration_ms
            self._egress_free_ms[src_host] = span_end
            self._ingress_free_ms[dst_host] = span_end
            self._host_bytes_sent[src_host] += meta.size_bytes
            if src_host == "origin":
                self._origin_bytes_sent += meta.size_bytes
            return span_start, span_end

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
        \"\"\"Stream an on-disk chunk from src_host to dst_file over bandwidth-capped links.\"\"\"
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

        span_start, span_end = self._reserve_slot(
            src_host,
            dst_host,
            meta,
            start_after_ms=start_after_ms,
            timeout_ms=timeout_ms,
        )

        src_tracker = self._resources.tracker_for(src_host)
        captured = bytearray() if capture_bytes else None
        with src_tracker.open_file(src_path, "rb") as src_fh, src_tracker.reserve_buffer(self.frame_bytes):
            while True:
                raw = src_fh.read(self.frame_bytes)
                if not raw:
                    break
                dst_file.write(raw)
                if hasher is not None:
                    hasher.update(raw)
                if captured is not None:
                    captured.extend(raw)

        with self._lock:
            existing_ready = self._chunk_ready_ms.get((dst_host, chunk_id))
            if existing_ready is None or span_end < existing_ready:
                self._chunk_ready_ms[(dst_host, chunk_id)] = span_end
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
            bytes(captured) if captured is not None else None,
        )
"""

_STARTER_FANOUT = """\
\"\"\"Checkpoint distribution worker implementation.\"\"\"

from __future__ import annotations

from dataclasses import dataclass

from fabric import (
    CheckpointManifest,
    NetworkFabric,
    TraceSpan,
    TransferTimeoutError,
)
from resources import ClusterResourceMonitor


@dataclass(frozen=True)
class FanoutOutcome:
    \"\"\"Completion summary returned by CheckpointFanout.run.\"\"\"

    completed_nodes: frozenset[str]
    deadlocked_nodes: frozenset[str]
    crashed_nodes: frozenset[str]
    elapsed_ms: float


def _scan_existing_chunks(
    node_id: str,
    manifest: CheckpointManifest,
    fabric: NetworkFabric,
) -> set[int]:
    \"\"\"Reuse chunk files already present on local disk.\"\"\"
    node_dir = fabric.worker_dir(node_id)
    present: set[int] = set()
    for meta in manifest.chunks:
        chunk_path = node_dir / meta.filename
        if chunk_path.exists() and chunk_path.stat().st_size > 0:
            present.add(meta.chunk_id)
    return present


class CheckpointFanout:
    \"\"\"Distributes checkpoint chunks from origin to worker nodes.\"\"\"

    def run(
        self,
        manifest: CheckpointManifest,
        worker_ids: tuple[str, ...],
        fabric: NetworkFabric,
        resources: ClusterResourceMonitor,
    ) -> FanoutOutcome:
        have: dict[str, set[int]] = {nid: _scan_existing_chunks(nid, manifest, fabric) for nid in worker_ids}
        clock_ms: dict[str, float] = dict.fromkeys(worker_ids, 0.0)
        ram_cache: dict[str, dict[int, bytes]] = {nid: {} for nid in worker_ids}
        deadlocked: set[str] = set()

        for meta in manifest.chunks:
            # Advance workers together per chunk boundary.
            barrier_start = max(clock_ms.values(), default=0.0)
            stalled_round = False

            for nid in worker_ids:
                if meta.chunk_id in have[nid]:
                    continue
                tracker = resources.tracker_for(nid)
                final_path = fabric.worker_dir(nid) / meta.filename
                try:
                    with tracker.reserve_buffer(fabric.frame_bytes), tracker.open_file(final_path, "wb") as fh:
                        receipt, data = fabric.transfer_chunk(
                            "origin",
                            nid,
                            meta.chunk_id,
                            fh,
                            start_after_ms=barrier_start,
                            timeout_ms=1_500.0,
                            capture_bytes=True,
                        )
                        fh.flush()
                except TransferTimeoutError as exc:
                    clock_ms[nid] = exc.end_ms
                    stalled_round = True
                    continue

                clock_ms[nid] = receipt.end_ms
                have[nid].add(meta.chunk_id)
                # Cache chunks in memory for quick downstream reads.
                if data is not None:
                    tracker.alloc_buffer(len(data))
                    ram_cache[nid][meta.chunk_id] = data

            if stalled_round:
                barrier_end = max(clock_ms.values(), default=0.0)
                for nid in worker_ids:
                    if len(have[nid]) < len(manifest.chunks):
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

        completed = frozenset(nid for nid in worker_ids if len(have[nid]) == len(manifest.chunks))
        elapsed_ms = max(clock_ms.values(), default=0.0)
        return FanoutOutcome(
            completed_nodes=completed,
            deadlocked_nodes=frozenset(deadlocked),
            crashed_nodes=frozenset(),
            elapsed_ms=round(elapsed_ms, 2),
        )


def run_fanout(
    manifest: CheckpointManifest,
    worker_ids: tuple[str, ...],
    fabric: NetworkFabric,
    resources: ClusterResourceMonitor,
) -> FanoutOutcome:
    \"\"\"Convenience wrapper executing CheckpointFanout.\"\"\"
    return CheckpointFanout().run(manifest, worker_ids, fabric, resources)
"""

_STARTER_TEST = """\
\"\"\"Happy-path unit tests for the checkpoint fan-out service.\"\"\"

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fabric import (
    HostLinkConfig,
    NetworkFabric,
    create_checkpoint_on_disk,
    verify_node_checkpoint,
)
from fanout import run_fanout
from resources import ClusterResourceMonitor


class TestCheckpointFanout(unittest.TestCase):
    def _run_dev_cluster(
        self,
        *,
        num_nodes: int,
        num_chunks: int,
        chunk_size_bytes: int = 32_768,
    ) -> tuple[int, int, int]:
        worker_ids = tuple(f"node-{i}" for i in range(num_nodes))
        with tempfile.TemporaryDirectory(prefix="fanout_test_") as tmp:
            root = Path(tmp)
            origin_dir = root / "origin"
            manifest = create_checkpoint_on_disk(
                origin_dir,
                checkpoint_id="ckpt-dev-smoke",
                num_chunks=num_chunks,
                chunk_size_bytes=chunk_size_bytes,
                seed=101,
            )
            host_dirs: dict[str, Path] = {"origin": origin_dir}
            host_links: dict[str, HostLinkConfig] = {
                "origin": HostLinkConfig(
                    host_id="origin",
                    egress_bytes_per_sec=2.0 * 1024.0 * 1024.0,
                    ingress_bytes_per_sec=2.0 * 1024.0 * 1024.0,
                )
            }
            for nid in worker_ids:
                node_dir = root / nid
                node_dir.mkdir(parents=True, exist_ok=True)
                host_dirs[nid] = node_dir
                host_links[nid] = HostLinkConfig(
                    host_id=nid,
                    egress_bytes_per_sec=2.0 * 1024.0 * 1024.0,
                    ingress_bytes_per_sec=2.0 * 1024.0 * 1024.0,
                )

            resources = ClusterResourceMonitor(
                worker_ids,
                max_mem_bytes=1024 * 1024,
                max_open_fds=16,
            )
            fabric = NetworkFabric(
                manifest=manifest,
                host_dirs=host_dirs,
                host_links=host_links,
                resources=resources,
            )
            try:
                outcome = run_fanout(manifest, worker_ids, fabric, resources)
                verified = 0
                for nid in worker_ids:
                    audit = verify_node_checkpoint(nid, host_dirs[nid], manifest, origin_dir=origin_dir)
                    assert audit.complete, f"{nid} missing chunks: {audit.missing_chunks}"
                    assert not audit.corrupted, f"{nid} corrupted chunks: {audit.corrupted_chunks}"
                    if audit.verified_sha256:
                        verified += 1
                return len(outcome.completed_nodes), verified, len(fabric.spans())
            finally:
                resources.force_cleanup_all()

    def test_four_node_happy_path_fanout(self) -> None:
        completed, verified, span_count = self._run_dev_cluster(num_nodes=4, num_chunks=8)
        assert completed == 4
        assert verified == 4
        assert span_count == 32

    def test_single_node_writes_all_chunks(self) -> None:
        completed, verified, span_count = self._run_dev_cluster(num_nodes=1, num_chunks=4)
        assert completed == 1
        assert verified == 1
        assert span_count == 4

    def test_manifest_round_trip(self) -> None:
        with tempfile.TemporaryDirectory(prefix="fanout_manifest_") as tmp:
            origin_dir = Path(tmp) / "origin"
            manifest = create_checkpoint_on_disk(origin_dir, num_chunks=4, chunk_size_bytes=16_384, seed=7)
            assert len(manifest.chunks) == 4
            assert manifest.total_bytes == 65_536


if __name__ == "__main__":
    unittest.main()
"""

_STARTER_RUN_TRACE = """\
\"\"\"Run an 8-node local trace to inspect per-host bandwidth, memory, FDs, and spans.\"\"\"

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

from fabric import (
    HostLinkConfig,
    NetworkFabric,
    create_checkpoint_on_disk,
    verify_node_checkpoint,
)
from fanout import run_fanout
from resources import ClusterResourceMonitor


def main() -> None:
    worker_ids = tuple(f"node-{i}" for i in range(8))
    max_mem_bytes = 131_072
    max_open_fds = 6

    with tempfile.TemporaryDirectory(prefix="fanout_trace_") as tmp:
        root = Path(tmp)
        origin_dir = root / "origin"
        manifest = create_checkpoint_on_disk(
            origin_dir,
            checkpoint_id="ckpt-step-042000",
            num_chunks=16,
            chunk_size_bytes=32_768,
            seed=4203,
        )
        host_dirs: dict[str, Path] = {"origin": origin_dir}
        host_links: dict[str, HostLinkConfig] = {
            "origin": HostLinkConfig(
                host_id="origin",
                egress_bytes_per_sec=384.0 * 1024.0,
                ingress_bytes_per_sec=768.0 * 1024.0,
            )
        }
        for nid in worker_ids:
            node_dir = root / nid
            node_dir.mkdir(parents=True, exist_ok=True)
            host_dirs[nid] = node_dir
            host_links[nid] = HostLinkConfig(
                host_id=nid,
                egress_bytes_per_sec=768.0 * 1024.0,
                ingress_bytes_per_sec=768.0 * 1024.0,
            )

        resources = ClusterResourceMonitor(
            worker_ids,
            max_mem_bytes=max_mem_bytes,
            max_open_fds=max_open_fds,
        )
        fabric = NetworkFabric(
            manifest=manifest,
            host_dirs=host_dirs,
            host_links=host_links,
            resources=resources,
        )
        try:
            outcome = run_fanout(manifest, worker_ids, fabric, resources)
            summary = resources.worker_summary()
            verified = sum(
                1
                for nid in worker_ids
                if verify_node_checkpoint(nid, host_dirs[nid], manifest, origin_dir=origin_dir).verified_sha256
            )
            origin_sent = fabric.origin_bytes_sent()
            amp = origin_sent / manifest.total_bytes
            spans = fabric.spans()
            total_kib = manifest.total_bytes // 1024
            completed_cnt = len(outcome.completed_nodes)
            total_workers = len(worker_ids)

            sys.stdout.write(
                f"Checkpoint: {manifest.checkpoint_id} ({len(manifest.chunks)} chunks, {total_kib} KiB)\\n"
                f"Completed:  {completed_cnt}/{total_workers} (SHA-256 verified: {verified}/{total_workers})\\n"
                f"Elapsed:    {outcome.elapsed_ms:.1f} ms\\n"
                f"Origin NIC: {origin_sent // 1024} KiB sent ({amp:.2f}x checkpoint size)\\n"
                f"Memory:     peak={summary.peak_node_mem_bytes // 1024} KiB / limit={max_mem_bytes // 1024} KiB\\n"
                f"Open FDs:   peak={summary.peak_open_fds} / limit={max_open_fds} (leaked={summary.leaked_fds})\\n"
                f"Host bytes sent: {fabric.host_bytes_sent()}\\n"
                f"\\nFirst 16 trace spans (total={len(spans)}):\\n"
            )
            for span in spans[:16]:
                sys.stdout.write(
                    f"  [{span.start_ms:7.1f}..{span.end_ms:7.1f} ms] "
                    f"{span.peer_id:<6} -> {span.node_id:<6} "
                    f"op={span.op:<16} chunk={span.chunk_id:02d} bytes={span.bytes}\\n"
                )
        finally:
            resources.force_cleanup_all()


if __name__ == "__main__":
    main()
"""

FORBIDDEN_LEAKAGE_TOKENS: tuple[str, ...] = (
    "PR-03",
    "pr03",
    "ProofRig",
    "M0_buggy_ai_pr",
    "M1_origin_star_bottleneck",
    "M2_inplace_restart_corrupt",
    "M3_unbounded_ram_buffer",
    "M4_fd_leak_on_retry",
    "M5_lockstep_straggler_deadlock",
    "M6_skip_verify_fake_fast",
    "M7_serial_safe_too_slow",
    "V1_pipelined_tree_atomic",
    "V2_bitfield_swarm_atomic",
    "visible_dev",
    "withheld_bandwidth_straggler",
    "withheld_crash_restart",
    "Ablation_",
    "Complete_Fanout_Spec",
    "expected_safe",
    "mutant",
    "BitFlipFault",
    "CrashInjectRule",
    "NodeCrashError",
    "torn_zero_tail",
    "_select_bit_flip",
    "_select_crash_rule",
    "fabric.host_dirs",
    "fabric.host_links",
)


def _render_standalone_resources() -> str:
    src = Path(__file__).with_name("resources.py").read_text(encoding="utf-8")
    return src.replace(
        '"""Bounded per-node memory buffer and open file descriptor accounting for PR-03."""',
        '"""Bounded per-node memory buffer and open file descriptor accounting."""',
    )


def verify_zero_leakage(dest: Path) -> None:
    """Assert exported starter files contain zero internal grader labels or withheld fault internals."""
    for path in sorted(dest.rglob("*")):
        if not path.is_file():
            continue
        content = path.read_text(encoding="utf-8")
        for token in FORBIDDEN_LEAKAGE_TOKENS:
            if token in content:
                raise AssertionError(f"Starter repo leakage detected: token {token!r} found in {path}")


def export_starter_repo(dest: Path) -> None:
    """Export a clean, standalone, zero-leakage brownfield starter repository into dest."""
    dest.mkdir(parents=True, exist_ok=True)
    tests_dir = dest / "tests"
    tests_dir.mkdir(parents=True, exist_ok=True)

    (dest / "README.md").write_text(_STARTER_README, encoding="utf-8")
    (dest / "resources.py").write_text(_render_standalone_resources(), encoding="utf-8")
    (dest / "fabric.py").write_text(_STARTER_FABRIC, encoding="utf-8")
    (dest / "fanout.py").write_text(_STARTER_FANOUT, encoding="utf-8")
    (dest / "spec.py").write_text(_STARTER_SPEC, encoding="utf-8")
    (dest / "run_trace.py").write_text(_STARTER_RUN_TRACE, encoding="utf-8")
    (tests_dir / "__init__.py").write_text("", encoding="utf-8")
    (tests_dir / "test_fanout.py").write_text(_STARTER_TEST, encoding="utf-8")

    verify_zero_leakage(dest)
