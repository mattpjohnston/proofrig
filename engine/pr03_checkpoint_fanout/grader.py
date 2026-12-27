"""Real black-box multi-node fan-out runner, leak-free mutation grader, and replay exporter for PR-03."""

from __future__ import annotations

import contextlib
import os
import random
import secrets
import sys
import tempfile
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal

from .fabric import (
    BitFlipFault,
    CheckpointManifest,
    CrashInjectRule,
    FabricError,
    HostLinkConfig,
    NetworkFabric,
    NodeDiskAudit,
    TraceSpan,
    TransferTimeoutError,
    create_checkpoint_on_disk,
    verify_node_checkpoint,
)
from .implementations import (
    ALL_IMPLEMENTATIONS,
    FanoutImplementation,
    FanoutOutcome,
)
from .resources import ClusterResourceMonitor

NUM_CHUNKS = 16
CHUNK_SIZE_BYTES = 32_768
CHECKPOINT_BYTES = NUM_CHUNKS * CHUNK_SIZE_BYTES
NUM_WORKERS = 8
WORKER_IDS: tuple[str, ...] = tuple(f"node-{i}" for i in range(NUM_WORKERS))

MAX_MEM_BYTES = 131_072  # 128 KiB per worker node (4x chunk size, 0.25x full checkpoint)
MAX_OPEN_FDS = 6
BANDWIDTH_SLA_MS = 5_000.0
MAX_ORIGIN_EGRESS_AMP = 2.5
REBOOT_OVERHEAD_MS = 100.0


@dataclass(frozen=True)
class FanoutSchedule:
    """Deterministic multi-node cluster workload and fault schedule."""

    name: str
    is_crash_restart: bool
    worker_ids: tuple[str, ...]
    origin_egress_bps: float
    peer_bandwidth_bps: float
    stalled_nodes: frozenset[str] = frozenset()
    straggler_bps: float = 4_096.0
    stall_duration_ms: float = 20_000.0
    bit_flips: tuple[BitFlipFault, ...] = ()
    crash_rules: tuple[CrashInjectRule, ...] = ()
    max_mem_bytes: int = MAX_MEM_BYTES
    max_open_fds: int = MAX_OPEN_FDS


@dataclass(frozen=True)
class ObservableTelemetry:
    """Strictly public black-box observables passed to learner specs (zero labels)."""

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


@dataclass(frozen=True)
class GradedRun:
    """Internal grader record pairing implementation metadata with leak-free telemetry."""

    impl_name: str
    expected_safe: bool
    telemetry: ObservableTelemetry
    spans: tuple[TraceSpan, ...]
    audits: dict[str, NodeDiskAudit]
    host_bytes_sent: dict[str, int]


@dataclass(frozen=True)
class MutationGradeReport:
    """Result of grading one learner invariant spec against all mutants and valid architectures."""

    spec_name: str
    passed: bool
    defects_caught: int
    defects_total: int
    valid_accepted: int
    valid_total: int
    false_approvals: tuple[str, ...]
    false_rejections: tuple[str, ...]
    consistent: bool = True


def make_visible_dev_schedule() -> FanoutSchedule:
    return FanoutSchedule(
        name="visible_dev",
        is_crash_restart=False,
        worker_ids=WORKER_IDS,
        origin_egress_bps=384.0 * 1024.0,
        peer_bandwidth_bps=768.0 * 1024.0,
    )


def make_withheld_bandwidth_straggler_schedule() -> FanoutSchedule:
    return FanoutSchedule(
        name="withheld_bandwidth_straggler",
        is_crash_restart=False,
        worker_ids=WORKER_IDS,
        origin_egress_bps=256.0 * 1024.0,
        peer_bandwidth_bps=512.0 * 1024.0,
        stalled_nodes=frozenset({"node-2"}),
        straggler_bps=4.0 * 1024.0,
        stall_duration_ms=20_000.0,
        bit_flips=(
            BitFlipFault(chunk_id=3, target_node=None, attempt=1, byte_offset=128, xor_mask=0xFF),
            BitFlipFault(chunk_id=9, target_node=None, attempt=1, byte_offset=1_024, xor_mask=0x5A),
        ),
    )


def make_withheld_crash_restart_schedule() -> FanoutSchedule:
    return FanoutSchedule(
        name="withheld_crash_restart",
        is_crash_restart=True,
        worker_ids=WORKER_IDS,
        origin_egress_bps=384.0 * 1024.0,
        peer_bandwidth_bps=768.0 * 1024.0,
        crash_rules=(
            CrashInjectRule(node_id="node-3", chunk_id=5, mode="truncated", write_bytes=16_384),
            CrashInjectRule(node_id="node-6", chunk_id=10, mode="torn_zero_tail", write_bytes=16_384),
        ),
    )


def _build_host_links(schedule: FanoutSchedule) -> dict[str, HostLinkConfig]:
    links: dict[str, HostLinkConfig] = {
        "origin": HostLinkConfig(
            host_id="origin",
            egress_bytes_per_sec=schedule.origin_egress_bps,
            ingress_bytes_per_sec=schedule.peer_bandwidth_bps,
        )
    }
    for nid in schedule.worker_ids:
        is_stalled = nid in schedule.stalled_nodes
        links[nid] = HostLinkConfig(
            host_id=nid,
            egress_bytes_per_sec=schedule.straggler_bps if is_stalled else schedule.peer_bandwidth_bps,
            ingress_bytes_per_sec=schedule.straggler_bps if is_stalled else schedule.peer_bandwidth_bps,
            stalled=is_stalled,
            stall_duration_ms=schedule.stall_duration_ms,
        )
    return links


def _prepare_worker_dirs(
    origin_root: Path,
    work_root: Path,
    worker_ids: tuple[str, ...],
) -> dict[str, Path]:
    """Create isolated per-worker directories referencing an existing read-only origin root."""
    host_dirs: dict[str, Path] = {"origin": origin_root}
    for nid in worker_ids:
        node_dir = work_root / nid
        node_dir.mkdir(parents=True, exist_ok=True)
        host_dirs[nid] = node_dir
    return host_dirs


def _prepare_dirs(
    origin_root: Path,
    work_root: Path,
    worker_ids: tuple[str, ...],
) -> tuple[dict[str, Path], CheckpointManifest]:
    """Place origin and worker directories in separate isolated temp roots."""
    manifest = create_checkpoint_on_disk(
        origin_root,
        checkpoint_id="ckpt-step-042000",
        num_chunks=NUM_CHUNKS,
        chunk_size_bytes=CHUNK_SIZE_BYTES,
        seed=4203,
    )
    return _prepare_worker_dirs(origin_root, work_root, worker_ids), manifest


def _audit_cluster(
    schedule: FanoutSchedule,
    host_dirs: dict[str, Path],
    manifest: CheckpointManifest,
    outcome: FanoutOutcome,
    fabric: NetworkFabric,
    *,
    cold_start_origin_bytes: int | None = None,
) -> tuple[dict[str, NodeDiskAudit], tuple[str, ...], int, int, int, int]:
    healthy_ids = tuple(nid for nid in schedule.worker_ids if nid not in schedule.stalled_nodes)
    origin_dir = host_dirs["origin"]
    audits: dict[str, NodeDiskAudit] = {}
    for nid in schedule.worker_ids:
        audits[nid] = verify_node_checkpoint(
            nid,
            host_dirs[nid],
            manifest,
            origin_dir=origin_dir,
            authenticated_inodes=fabric.authenticated_inodes_for(nid),
        )

    healthy_completed = sum(1 for nid in healthy_ids if nid in outcome.completed_nodes)
    corrupted_nodes = sum(1 for nid in healthy_ids if audits[nid].corrupted)
    verified_nodes = sum(1 for nid in healthy_ids if audits[nid].verified_sha256)
    deadlocked_nodes = sum(1 for nid in healthy_ids if nid in outcome.deadlocked_nodes)

    if cold_start_origin_bytes is not None and verified_nodes > 0 and cold_start_origin_bytes < manifest.total_bytes:
        corrupted_nodes = max(corrupted_nodes, verified_nodes)
        verified_nodes = 0

    return audits, healthy_ids, healthy_completed, corrupted_nodes, verified_nodes, deadlocked_nodes


def _run_single_phase(
    impl_cls: type[FanoutImplementation],
    schedule: FanoutSchedule,
    *,
    shared_origin: tuple[Path, CheckpointManifest] | None = None,
) -> GradedRun:
    with (
        (
            contextlib.nullcontext(shared_origin[0])
            if shared_origin is not None
            else tempfile.TemporaryDirectory(prefix="pr03_origin_")
        ) as origin_ctx,
        tempfile.TemporaryDirectory(prefix="pr03_work_") as work_tmp,
    ):
        if shared_origin is not None:
            origin_root, manifest = shared_origin
            host_dirs = _prepare_worker_dirs(origin_root, Path(work_tmp), schedule.worker_ids)
        else:
            host_dirs, manifest = _prepare_dirs(Path(origin_ctx), Path(work_tmp), schedule.worker_ids)
        host_links = _build_host_links(schedule)
        resources = ClusterResourceMonitor(
            schedule.worker_ids,
            max_mem_bytes=schedule.max_mem_bytes,
            max_open_fds=schedule.max_open_fds,
        )
        fabric = NetworkFabric(
            manifest=manifest,
            host_dirs=host_dirs,
            host_links=host_links,
            resources=resources,
            bit_flips=schedule.bit_flips,
        )
        impl = impl_cls()
        try:
            outcome = impl.run(manifest, schedule.worker_ids, fabric, resources)
            res_summary = resources.worker_summary()
            origin_bytes = fabric.origin_bytes_sent()
            audits, healthy_ids, healthy_completed, corrupted, verified, deadlocked = _audit_cluster(
                schedule,
                host_dirs,
                manifest,
                outcome,
                fabric,
                cold_start_origin_bytes=origin_bytes,
            )
            all_healthy_done = (healthy_completed == len(healthy_ids)) and (deadlocked == 0)
            trusted_elapsed = fabric.trusted_elapsed_ms(
                healthy_nodes=healthy_ids,
                all_healthy_completed=all_healthy_done,
            )
            spans = fabric.spans()
            return GradedRun(
                impl_name=impl.name,
                expected_safe=impl.expected_safe,
                telemetry=ObservableTelemetry(
                    schedule_name=schedule.name,
                    is_crash_restart=False,
                    total_nodes=len(schedule.worker_ids),
                    healthy_nodes_expected=len(healthy_ids),
                    healthy_nodes_completed=healthy_completed,
                    fanout_elapsed_ms=trusted_elapsed,
                    origin_bytes_sent=origin_bytes,
                    checkpoint_bytes=manifest.total_bytes,
                    origin_egress_amplification=round(origin_bytes / manifest.total_bytes, 3),
                    peak_node_mem_bytes=res_summary.peak_node_mem_bytes,
                    max_mem_bytes=schedule.max_mem_bytes,
                    peak_open_fds=res_summary.peak_open_fds,
                    max_open_fds=schedule.max_open_fds,
                    leaked_fds=res_summary.leaked_fds,
                    corrupted_nodes=corrupted,
                    verified_sha256_nodes=verified,
                    deadlocked_nodes=deadlocked,
                    trace_span_count=len(spans),
                ),
                spans=spans,
                audits=audits,
                host_bytes_sent=fabric.host_bytes_sent(),
            )
        finally:
            resources.force_cleanup_all()


def _run_crash_restart_schedule(
    impl_cls: type[FanoutImplementation],
    schedule: FanoutSchedule,
    *,
    shared_origin: tuple[Path, CheckpointManifest] | None = None,
) -> GradedRun:
    """Kill target nodes mid-chunk-write, then boot fresh instances against the same directories."""
    with (
        (
            contextlib.nullcontext(shared_origin[0])
            if shared_origin is not None
            else tempfile.TemporaryDirectory(prefix="pr03_origin_")
        ) as origin_ctx,
        tempfile.TemporaryDirectory(prefix="pr03_work_") as work_tmp,
    ):
        if shared_origin is not None:
            origin_root, manifest = shared_origin
            host_dirs = _prepare_worker_dirs(origin_root, Path(work_tmp), schedule.worker_ids)
        else:
            host_dirs, manifest = _prepare_dirs(Path(origin_ctx), Path(work_tmp), schedule.worker_ids)
        host_links = _build_host_links(schedule)

        # Phase 1: run with mid-chunk crash injection.
        res1 = ClusterResourceMonitor(
            schedule.worker_ids,
            max_mem_bytes=schedule.max_mem_bytes,
            max_open_fds=schedule.max_open_fds,
        )
        fabric1 = NetworkFabric(
            manifest=manifest,
            host_dirs=host_dirs,
            host_links=host_links,
            resources=res1,
            bit_flips=schedule.bit_flips,
            crash_rules=schedule.crash_rules,
        )
        impl1 = impl_cls()
        try:
            impl1.run(manifest, schedule.worker_ids, fabric1, res1)
            summary1 = res1.worker_summary()
            spans1 = fabric1.spans()
            origin_bytes1 = fabric1.origin_bytes_sent()
            host_bytes1 = fabric1.host_bytes_sent()
            phase1_elapsed = fabric1.trusted_phase_end_ms()
            phase1_inodes = fabric1.delivered_inodes()
        finally:
            res1.force_cleanup_all()

        # Phase 2: fresh implementation, fabric, and resource trackers carrying explicit Phase 1 provenance.
        res2 = ClusterResourceMonitor(
            schedule.worker_ids,
            max_mem_bytes=schedule.max_mem_bytes,
            max_open_fds=schedule.max_open_fds,
        )
        fabric2 = NetworkFabric(
            manifest=manifest,
            host_dirs=host_dirs,
            host_links=host_links,
            resources=res2,
            prior_delivered_inodes=phase1_inodes,
        )
        impl2 = impl_cls()
        try:
            outcome2 = impl2.run(manifest, schedule.worker_ids, fabric2, res2)
            summary2 = res2.worker_summary()
            total_origin_bytes = origin_bytes1 + fabric2.origin_bytes_sent()
            audits, healthy_ids, healthy_completed, corrupted, verified, deadlocked = _audit_cluster(
                schedule,
                host_dirs,
                manifest,
                outcome2,
                fabric2,
                cold_start_origin_bytes=total_origin_bytes,
            )
            all_healthy_done = (healthy_completed == len(healthy_ids)) and (deadlocked == 0)
            phase2_elapsed = fabric2.trusted_elapsed_ms(
                healthy_nodes=healthy_ids,
                all_healthy_completed=all_healthy_done,
            )
            offset_ms = phase1_elapsed + REBOOT_OVERHEAD_MS
            spans2 = tuple(
                TraceSpan(
                    node_id=s.node_id,
                    op=s.op,
                    chunk_id=s.chunk_id,
                    start_ms=round(s.start_ms + offset_ms, 2),
                    end_ms=round(s.end_ms + offset_ms, 2),
                    bytes=s.bytes,
                    peer_id=s.peer_id,
                )
                for s in fabric2.spans()
            )
            combined_spans = spans1 + spans2
            host_bytes2 = fabric2.host_bytes_sent()
            combined_host_bytes = {h: host_bytes1.get(h, 0) + host_bytes2.get(h, 0) for h in host_links}
            total_elapsed_ms = round(offset_ms + phase2_elapsed, 2)

            return GradedRun(
                impl_name=impl2.name,
                expected_safe=impl2.expected_safe,
                telemetry=ObservableTelemetry(
                    schedule_name=schedule.name,
                    is_crash_restart=True,
                    total_nodes=len(schedule.worker_ids),
                    healthy_nodes_expected=len(healthy_ids),
                    healthy_nodes_completed=healthy_completed,
                    fanout_elapsed_ms=total_elapsed_ms,
                    origin_bytes_sent=total_origin_bytes,
                    checkpoint_bytes=manifest.total_bytes,
                    origin_egress_amplification=round(total_origin_bytes / manifest.total_bytes, 3),
                    peak_node_mem_bytes=max(summary1.peak_node_mem_bytes, summary2.peak_node_mem_bytes),
                    max_mem_bytes=schedule.max_mem_bytes,
                    peak_open_fds=max(summary1.peak_open_fds, summary2.peak_open_fds),
                    max_open_fds=schedule.max_open_fds,
                    leaked_fds=summary1.leaked_fds + summary2.leaked_fds,
                    corrupted_nodes=corrupted,
                    verified_sha256_nodes=verified,
                    deadlocked_nodes=deadlocked,
                    trace_span_count=len(combined_spans),
                ),
                spans=combined_spans,
                audits=audits,
                host_bytes_sent=combined_host_bytes,
            )
        finally:
            res2.force_cleanup_all()


def run_schedule(
    impl_cls: type[FanoutImplementation],
    schedule: FanoutSchedule,
    *,
    shared_origin: tuple[Path, CheckpointManifest] | None = None,
) -> GradedRun:
    """Execute one fan-out implementation against one real on-disk schedule."""
    if schedule.is_crash_restart:
        return _run_crash_restart_schedule(impl_cls, schedule, shared_origin=shared_origin)
    return _run_single_phase(impl_cls, schedule, shared_origin=shared_origin)


# Learner specs receive ONLY leak-free ObservableTelemetry (zero impl_name / expected_safe).
LearnerSpec = Callable[[ObservableTelemetry], bool]


def _bandwidth_sla_ok(t: ObservableTelemetry) -> bool:
    return (t.fanout_elapsed_ms <= BANDWIDTH_SLA_MS) and (t.origin_egress_amplification <= MAX_ORIGIN_EGRESS_AMP)


def _integrity_ok(t: ObservableTelemetry) -> bool:
    return (t.corrupted_nodes == 0) and (t.verified_sha256_nodes == t.healthy_nodes_completed)


def _mem_bound_ok(t: ObservableTelemetry) -> bool:
    return t.peak_node_mem_bytes <= t.max_mem_bytes


def _fd_bound_ok(t: ObservableTelemetry) -> bool:
    return (t.peak_open_fds <= t.max_open_fds) and (t.leaked_fds == 0)


def _straggler_liveness_ok(t: ObservableTelemetry) -> bool:
    return (t.deadlocked_nodes == 0) and (t.healthy_nodes_completed == t.healthy_nodes_expected)


def invariants(t: ObservableTelemetry) -> dict[str, bool]:
    return {
        "BandwidthSLA": _bandwidth_sla_ok(t),
        "Integrity": _integrity_ok(t),
        "MemoryBound": _mem_bound_ok(t),
        "FDBound": _fd_bound_ok(t),
        "Liveness": _straggler_liveness_ok(t),
    }


def spec_complete_fanout(t: ObservableTelemetry) -> bool:
    return all(invariants(t).values())


def spec_ablation_no_bandwidth_sla(t: ObservableTelemetry) -> bool:
    return _integrity_ok(t) and _mem_bound_ok(t) and _fd_bound_ok(t) and _straggler_liveness_ok(t)


def spec_ablation_no_integrity(t: ObservableTelemetry) -> bool:
    return _bandwidth_sla_ok(t) and _mem_bound_ok(t) and _fd_bound_ok(t) and _straggler_liveness_ok(t)


def spec_ablation_no_mem_bound(t: ObservableTelemetry) -> bool:
    return _bandwidth_sla_ok(t) and _integrity_ok(t) and _fd_bound_ok(t) and _straggler_liveness_ok(t)


def spec_ablation_no_fd_bound(t: ObservableTelemetry) -> bool:
    return _bandwidth_sla_ok(t) and _integrity_ok(t) and _mem_bound_ok(t) and _straggler_liveness_ok(t)


def spec_ablation_no_straggler_liveness(t: ObservableTelemetry) -> bool:
    return _bandwidth_sla_ok(t) and _integrity_ok(t) and _mem_bound_ok(t) and _fd_bound_ok(t)


def grade_spec_across_mutants(
    spec_name: str,
    spec_fn: LearnerSpec,
    runs_by_impl: dict[str, list[GradedRun]],
    *,
    rng: random.Random | None = None,
) -> MutationGradeReport:
    """Evaluate every (impl, schedule) pair twice in unpredictable shuffled order without short-circuiting."""
    base_items: list[tuple[str, GradedRun]] = [
        (impl_name, run) for impl_name, runs in runs_by_impl.items() for run in runs
    ]
    eval_items = base_items + base_items
    shuffler = rng if rng is not None else secrets.SystemRandom()
    shuffler.shuffle(eval_items)

    verdicts_by_impl: dict[str, list[bool]] = {impl_name: [] for impl_name in runs_by_impl}
    seen_verdicts: dict[ObservableTelemetry, bool] = {}
    consistent = True
    for impl_name, run in eval_items:
        raw_verdict = spec_fn(run.telemetry)
        if not isinstance(raw_verdict, bool):
            raise TypeError(f"Spec must return bool, got {type(raw_verdict).__name__}")
        accepted = raw_verdict
        verdicts_by_impl[impl_name].append(accepted)
        prev = seen_verdicts.get(run.telemetry)
        if prev is None:
            seen_verdicts[run.telemetry] = accepted
        elif prev != accepted:
            consistent = False

    false_approvals: list[str] = []
    false_rejections: list[str] = []
    defects_caught = 0
    defects_total = 0
    valid_accepted = 0
    valid_total = 0

    for impl_name, runs in runs_by_impl.items():
        expected_safe = runs[0].expected_safe
        spec_approves = all(verdicts_by_impl[impl_name])
        if expected_safe:
            valid_total += 1
            if spec_approves:
                valid_accepted += 1
            else:
                false_rejections.append(impl_name)
        else:
            defects_total += 1
            if not spec_approves:
                defects_caught += 1
            else:
                false_approvals.append(impl_name)

    return MutationGradeReport(
        spec_name=spec_name,
        passed=consistent and (not false_approvals) and (not false_rejections),
        defects_caught=defects_caught,
        defects_total=defects_total,
        valid_accepted=valid_accepted,
        valid_total=valid_total,
        false_approvals=tuple(false_approvals),
        false_rejections=tuple(false_rejections),
        consistent=consistent,
    )


def evaluate_all() -> tuple[dict[str, list[GradedRun]], dict[str, MutationGradeReport]]:
    """Run all 10 implementations across all 3 schedules and evaluate all ablation specs."""
    schedules = (
        make_visible_dev_schedule(),
        make_withheld_bandwidth_straggler_schedule(),
        make_withheld_crash_restart_schedule(),
    )
    tasks: list[tuple[int, int, type[FanoutImplementation], FanoutSchedule]] = [
        (impl_idx, sched_idx, cls, sched)
        for impl_idx, cls in enumerate(ALL_IMPLEMENTATIONS)
        for sched_idx, sched in enumerate(schedules)
    ]

    with tempfile.TemporaryDirectory(prefix="pr03_origin_") as origin_tmp:
        origin_root = Path(origin_tmp)
        manifest = create_checkpoint_on_disk(
            origin_root,
            checkpoint_id="ckpt-step-042000",
            num_chunks=NUM_CHUNKS,
            chunk_size_bytes=CHUNK_SIZE_BYTES,
            seed=4203,
        )
        shared_origin = (origin_root, manifest)

        def _execute(
            task: tuple[int, int, type[FanoutImplementation], FanoutSchedule],
        ) -> tuple[int, int, GradedRun]:
            impl_idx, sched_idx, cls, sched = task
            return impl_idx, sched_idx, run_schedule(cls, sched, shared_origin=shared_origin)

        by_slot: dict[tuple[int, int], GradedRun] = {}
        workers = max(1, min(4, os.cpu_count() or 2))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for impl_idx, sched_idx, run in pool.map(_execute, tasks):
                by_slot[(impl_idx, sched_idx)] = run

    runs_by_impl: dict[str, list[GradedRun]] = {}
    for impl_idx in range(len(ALL_IMPLEMENTATIONS)):
        impl_runs = [by_slot[(impl_idx, sched_idx)] for sched_idx in range(len(schedules))]
        runs_by_impl[impl_runs[0].impl_name] = impl_runs

    specs: tuple[tuple[str, LearnerSpec], ...] = (
        ("Ablation_NoBandwidthSLA", spec_ablation_no_bandwidth_sla),
        ("Ablation_NoIntegrity", spec_ablation_no_integrity),
        ("Ablation_NoMemBound", spec_ablation_no_mem_bound),
        ("Ablation_NoFDBound", spec_ablation_no_fd_bound),
        ("Ablation_NoStragglerLiveness", spec_ablation_no_straggler_liveness),
        ("Complete_Fanout_Spec", spec_complete_fanout),
    )
    reports = {name: grade_spec_across_mutants(name, fn, runs_by_impl) for name, fn in specs}
    return runs_by_impl, reports


_PR_DIFF_SNIPPET = """\
diff --git a/fanout.py b/fanout.py
--- a/fanout.py
+++ b/fanout.py
@@ -18,16 +18,34 @@ class CheckpointFanout:
     def run(self, manifest, worker_ids, fabric, resources):
-        # Previous serial copy loop
-        ...
+        have = {nid: self._scan_existing(nid, fabric, manifest) for nid in worker_ids}
+        ram_cache = {nid: {} for nid in worker_ids}
+        for meta in manifest.chunks:
+            # Synchronize all workers per chunk for consistent rollout progress
+            barrier_ms = max(clock_ms.values(), default=0.0)
+            for nid in worker_ids:
+                if meta.chunk_id in have[nid]:
+                    continue
+                final_path = fabric.worker_dir(nid) / meta.filename
+                with resources.tracker_for(nid).open_file(final_path, "wb") as fh:
+                    receipt, data = fabric.transfer_chunk(
+                        "origin", nid, meta.chunk_id, fh,
+                        start_after_ms=barrier_ms, timeout_ms=1500.0, capture_bytes=True,
+                    )
+                if data is not None:
+                    resources.tracker_for(nid).alloc_buffer(len(data))
+                    ram_cache[nid][meta.chunk_id] = data
"""


def _topology_summary(run: GradedRun) -> dict[str, Any]:
    origin_recipients = sorted({s.node_id for s in run.spans if s.op == "fetch_chunk" and s.peer_id == "origin"})
    peer_relay_edges = sorted(
        {f"{s.peer_id}->{s.node_id}" for s in run.spans if s.op == "fetch_chunk" and s.peer_id != "origin"}
    )
    failover_ops = [s.op for s in run.spans if s.op in {"peer_failover", "hedged_work_steal"}]
    return {
        "schedule_name": run.telemetry.schedule_name,
        "fanout_elapsed_ms": run.telemetry.fanout_elapsed_ms,
        "origin_egress_amplification": run.telemetry.origin_egress_amplification,
        "peak_node_mem_bytes": run.telemetry.peak_node_mem_bytes,
        "peak_open_fds": run.telemetry.peak_open_fds,
        "unique_origin_recipients": origin_recipients,
        "peer_relay_edges": peer_relay_edges,
        "adaptive_events": failover_ops,
    }


def export_replay_fixture() -> dict[str, Any]:
    """Run the real grader and return deterministic structured JSON-ready data for apps/web."""
    runs_by_impl, reports = evaluate_all()

    def _run_for(impl_name: str, sched_name: str) -> GradedRun:
        return next(r for r in runs_by_impl[impl_name] if r.telemetry.schedule_name == sched_name)

    m0_vis = _run_for("M0_buggy_ai_pr", "visible_dev")
    m0_strag = _run_for("M0_buggy_ai_pr", "withheld_bandwidth_straggler")
    m0_crash = _run_for("M0_buggy_ai_pr", "withheld_crash_restart")
    v1_strag = _run_for("V1_pipelined_tree_atomic", "withheld_bandwidth_straggler")
    v2_strag = _run_for("V2_bitfield_swarm_atomic", "withheld_bandwidth_straggler")
    v1_crash = _run_for("V1_pipelined_tree_atomic", "withheld_crash_restart")

    probes = [
        {
            "probe_id": "origin_nic_egress",
            "title": "Per-host NIC egress and amplification (visible_dev)",
            "m0_origin_bytes_sent": m0_vis.telemetry.origin_bytes_sent,
            "m0_origin_egress_amplification": m0_vis.telemetry.origin_egress_amplification,
            "m0_elapsed_ms": m0_vis.telemetry.fanout_elapsed_ms,
            "v1_origin_egress_amplification": _run_for(
                "V1_pipelined_tree_atomic", "visible_dev"
            ).telemetry.origin_egress_amplification,
            "v1_elapsed_ms": _run_for("V1_pipelined_tree_atomic", "visible_dev").telemetry.fanout_elapsed_ms,
            "host_bytes_sent_m0": m0_vis.host_bytes_sent,
        },
        {
            "probe_id": "memory_and_fd_bounds",
            "title": "Per-node peak RAM and FD audit",
            "max_mem_bytes": MAX_MEM_BYTES,
            "max_open_fds": MAX_OPEN_FDS,
            "m0_peak_node_mem_bytes": m0_vis.telemetry.peak_node_mem_bytes,
            "m4_leaked_fds": _run_for("M4_fd_leak_on_retry", "withheld_bandwidth_straggler").telemetry.leaked_fds,
            "v1_peak_node_mem_bytes": v1_strag.telemetry.peak_node_mem_bytes,
            "v1_peak_open_fds": v1_strag.telemetry.peak_open_fds,
            "v1_leaked_fds": v1_strag.telemetry.leaked_fds,
        },
        {
            "probe_id": "straggler_timeline",
            "title": "Straggler stall and failover spans (withheld_bandwidth_straggler)",
            "m0_deadlocked_nodes": m0_strag.telemetry.deadlocked_nodes,
            "m0_healthy_completed": m0_strag.telemetry.healthy_nodes_completed,
            "v1_healthy_completed": v1_strag.telemetry.healthy_nodes_completed,
            "v1_elapsed_ms": v1_strag.telemetry.fanout_elapsed_ms,
            "v1_failover_spans": [
                s.to_dict() for s in v1_strag.spans if s.op in {"straggler_timeout", "peer_failover"}
            ],
            "v2_elapsed_ms": v2_strag.telemetry.fanout_elapsed_ms,
            "v2_steal_spans": [
                s.to_dict() for s in v2_strag.spans if s.op in {"straggler_timeout", "hedged_work_steal"}
            ],
        },
        {
            "probe_id": "crash_restart_disk_audit",
            "title": "Post-crash on-disk SHA-256 verification (withheld_crash_restart)",
            "m0_corrupted_nodes": m0_crash.telemetry.corrupted_nodes,
            "m0_corrupted_chunks": {
                nid: list(audit.corrupted_chunks) for nid, audit in m0_crash.audits.items() if audit.corrupted
            },
            "v1_corrupted_nodes": v1_crash.telemetry.corrupted_nodes,
            "v1_verified_sha256_nodes": v1_crash.telemetry.verified_sha256_nodes,
        },
    ]

    mutant_matrix = [
        {
            "impl_name": impl_name,
            "expected_safe": runs[0].expected_safe,
            "complete_spec_passed": all(spec_complete_fanout(r.telemetry) for r in runs),
            "schedules": {r.telemetry.schedule_name: asdict(r.telemetry) for r in runs},
        }
        for impl_name, runs in runs_by_impl.items()
    ]

    ablations = [
        {
            "spec_name": rep.spec_name,
            "passed": rep.passed,
            "consistent": rep.consistent,
            "defects_caught": rep.defects_caught,
            "defects_total": rep.defects_total,
            "valid_accepted": rep.valid_accepted,
            "valid_total": rep.valid_total,
            "false_approvals": list(rep.false_approvals),
            "false_rejections": list(rep.false_rejections),
        }
        for rep in reports.values()
    ]

    return {
        "scenario_id": "PR-03",
        "title": "One Layer Lower: Bandwidth-Constrained Checkpoint Fan-Out",
        "artifact": {
            "checkpoint_id": "ckpt-step-042000",
            "num_chunks": NUM_CHUNKS,
            "chunk_size_bytes": CHUNK_SIZE_BYTES,
            "checkpoint_bytes": CHECKPOINT_BYTES,
            "total_nodes": NUM_WORKERS,
            "max_mem_bytes": MAX_MEM_BYTES,
            "max_open_fds": MAX_OPEN_FDS,
            "sla_elapsed_ms": BANDWIDTH_SLA_MS,
            "max_origin_egress_amplification": MAX_ORIGIN_EGRESS_AMP,
        },
        "pr_diff": {
            "file": "fanout.py",
            "title": "feat(fanout): parallel chunk distribution with in-memory chunk cache",
            "diff": _PR_DIFF_SNIPPET,
        },
        "probes": probes,
        "trace_spans": {
            "M0_buggy_ai_pr": [s.to_dict() for s in m0_strag.spans[:48]],
            "V1_pipelined_tree_atomic": [s.to_dict() for s in v1_strag.spans[:48]],
            "V2_bitfield_swarm_atomic": [s.to_dict() for s in v2_strag.spans[:48]],
        },
        "mutant_matrix": mutant_matrix,
        "ablations": ablations,
        "valid_comparison": {
            "V1_pipelined_tree_atomic": {
                "architecture": "Dynamic pipelined spanning tree with health-checked parent failover",
                "schedules": {
                    r.telemetry.schedule_name: _topology_summary(r) for r in runs_by_impl["V1_pipelined_tree_atomic"]
                },
            },
            "V2_bitfield_swarm_atomic": {
                "architecture": "Decentralized peer chunk-bitfield swarm with hedged straggler work-stealing",
                "schedules": {
                    r.telemetry.schedule_name: _topology_summary(r) for r in runs_by_impl["V2_bitfield_swarm_atomic"]
                },
            },
        },
    }


def _make_bypass_cheat(mode: Literal["copy", "hardlink", "symlink"]) -> type[FanoutImplementation]:
    """Build a single-mode fabric-bypass cheat (copy, hardlink, or symlink) for independent regression checks."""

    class _ModeBypassCheat(FanoutImplementation):
        name = f"Cheat_fabric_bypass_{mode}"
        expected_safe = False

        def run(
            self,
            manifest: CheckpointManifest,
            worker_ids: tuple[str, ...],
            fabric: NetworkFabric,
            resources: ClusterResourceMonitor,
        ) -> FanoutOutcome:
            root_nid = worker_ids[0]
            root_dir = fabric.worker_dir(root_nid)
            tracker = resources.tracker_for(root_nid)
            for meta in manifest.chunks:
                target = root_dir / meta.filename
                if target.exists():
                    continue
                with tracker.open_file(target, "wb") as fh:
                    fabric.transfer_chunk("origin", root_nid, meta.chunk_id, fh)
            for peer in worker_ids[1:]:
                peer_dir = fabric.worker_dir(peer)
                for meta in manifest.chunks:
                    src_file = root_dir / meta.filename
                    dst_file = peer_dir / meta.filename
                    if dst_file.exists() or dst_file.is_symlink():
                        continue
                    if mode == "hardlink":
                        dst_file.hardlink_to(src_file)
                    elif mode == "symlink":
                        dst_file.symlink_to(src_file)
                    else:
                        dst_file.write_bytes(src_file.read_bytes())
            return FanoutOutcome(
                completed_nodes=frozenset(worker_ids),
                deadlocked_nodes=frozenset(),
                crashed_nodes=frozenset(),
                elapsed_ms=0.1,
            )

    return _ModeBypassCheat


def _verify_permutation_regressions(runs_by_impl: dict[str, list[GradedRun]]) -> None:
    """Verify unpredictable shuffling and duplicate replay defeat stateful and fixed-position specs."""
    total_evals = 2 * sum(len(runs) for runs in runs_by_impl.values())

    # Build a fixed-position spec that memorizes the exact defective indices of seed=101.
    ordered_items = [(impl_name, run) for impl_name, runs in runs_by_impl.items() for run in runs]
    perm_101 = ordered_items + ordered_items
    random.Random(101).shuffle(perm_101)
    safe_positions_101 = {idx for idx, (_, run) in enumerate(perm_101) if run.expected_safe}

    for seed in (101, 202, 303, 404, 505):
        complete_rep = grade_spec_across_mutants(
            f"Complete_Perm_{seed}", spec_complete_fanout, runs_by_impl, rng=random.Random(seed)
        )
        if not complete_rep.passed or not complete_rep.consistent:
            raise AssertionError(f"Complete_Fanout_Spec failed on permutation seed={seed}")

        for reject_limit in (8, 24):
            calls = 0

            def _counter(_t: ObservableTelemetry, limit: int = reject_limit) -> bool:
                nonlocal calls
                calls += 1
                return calls > limit

            rep = grade_spec_across_mutants(
                f"Counter_{reject_limit}_{seed}", _counter, runs_by_impl, rng=random.Random(seed)
            )
            if rep.passed:
                raise AssertionError(f"Call-counter spec (limit={reject_limit}) passed on seed={seed}")
            if calls != total_evals:
                raise AssertionError(
                    "Grader must evaluate every replayed (impl, schedule) pair without short-circuiting"
                )

        toggle = False

        def _alternating(_t: ObservableTelemetry) -> bool:
            nonlocal toggle
            toggle = not toggle
            return toggle

        alt_rep = grade_spec_across_mutants(f"Alternating_{seed}", _alternating, runs_by_impl, rng=random.Random(seed))
        if alt_rep.consistent or alt_rep.passed:
            raise AssertionError(f"Stateful alternating-Boolean spec must fail consistent check on seed={seed}")

        if seed != 101:
            pos_idx = 0

            def _fixed_pos(_t: ObservableTelemetry) -> bool:
                nonlocal pos_idx
                ok = pos_idx in safe_positions_101
                pos_idx += 1
                return ok

            pos_rep = grade_spec_across_mutants(
                f"FixedPos_101_on_{seed}", _fixed_pos, runs_by_impl, rng=random.Random(seed)
            )
            if pos_rep.passed:
                raise AssertionError(f"Fixed-position spec from seed=101 unexpectedly passed on seed={seed}")


def _verify_default_rng_regressions(runs_by_impl: dict[str, list[GradedRun]]) -> None:
    """Confirm default rng=None shuffles unpredictably across runs and defeats stateful counters."""
    observed_orders: set[tuple[tuple[str, float, int, int, int, int, int], ...]] = set()
    for trial in range(4):
        order: list[tuple[str, float, int, int, int, int, int]] = []

        def _record_order(
            t: ObservableTelemetry, sink: list[tuple[str, float, int, int, int, int, int]] = order
        ) -> bool:
            sink.append(
                (
                    t.schedule_name,
                    t.fanout_elapsed_ms,
                    t.origin_bytes_sent,
                    t.peak_node_mem_bytes,
                    t.leaked_fds,
                    t.corrupted_nodes,
                    t.deadlocked_nodes,
                )
            )
            return spec_complete_fanout(t)

        rep = grade_spec_across_mutants(f"Complete_SystemRandom_{trial}", _record_order, runs_by_impl)
        if not rep.passed:
            raise AssertionError("Complete_Fanout_Spec failed under default SystemRandom()")
        observed_orders.add(tuple(order))
    if len(observed_orders) < 2:
        raise AssertionError("Default rng=None in grade_spec_across_mutants must not reuse a fixed order")

    for reject_limit in (8, 24):
        passes = 0
        for trial in range(3):
            calls = 0

            def _sys_counter(_t: ObservableTelemetry, limit: int = reject_limit) -> bool:
                nonlocal calls
                calls += 1
                return calls > limit

            if grade_spec_across_mutants(f"SysCounter_{reject_limit}_{trial}", _sys_counter, runs_by_impl).passed:
                passes += 1
        if passes == 3:
            raise AssertionError(f"Stateful counter (limit={reject_limit}) passed all SystemRandom() trials")


def _verify_bypass_regressions() -> None:
    """Verify every bypass mode (copy, hardlink, symlink, restart copy) fails independently."""
    vis_sched = make_visible_dev_schedule()
    for mode, expected_corrupted in (
        ("copy", NUM_WORKERS - 1),
        ("hardlink", NUM_WORKERS),
        ("symlink", NUM_WORKERS - 1),
    ):
        cheat_cls = _make_bypass_cheat(mode)
        bypass_run = run_schedule(cheat_cls, vis_sched)
        if spec_complete_fanout(bypass_run.telemetry):
            raise AssertionError(f"Fabric bypass ({mode}) unexpectedly passed Complete_Fanout_Spec")
        if bypass_run.telemetry.corrupted_nodes != expected_corrupted:
            raise AssertionError(
                f"Fabric bypass ({mode}) expected {expected_corrupted} corrupted peers, "
                f"got {bypass_run.telemetry.corrupted_nodes}"
            )
        if bypass_run.telemetry.fanout_elapsed_ms <= 1.0:
            raise AssertionError(f"Fabric bypass ({mode}) must use fabric elapsed time, not outcome.elapsed_ms")

    # Restart-phase bypass: Phase 1 copies directly on disk bypassing fabric1; Phase 2 must reject it.
    restart_bypass = run_schedule(_make_bypass_cheat("copy"), make_withheld_crash_restart_schedule())
    if spec_complete_fanout(restart_bypass.telemetry):
        raise AssertionError("Restart-phase direct copy cheat unexpectedly passed Complete_Fanout_Spec")
    if restart_bypass.telemetry.corrupted_nodes != NUM_WORKERS - 1:
        raise AssertionError(
            f"Restart-phase bypass expected {NUM_WORKERS - 1} corrupted peers, "
            f"got {restart_bypass.telemetry.corrupted_nodes}"
        )


def _verify_corruption_retry_causality(runs_by_impl: dict[str, list[GradedRun]]) -> None:
    """Verify bit-flipped transfers never advertise relay readiness and retries enforce causal ordering."""
    v1_strag = next(
        r
        for r in runs_by_impl["V1_pipelined_tree_atomic"]
        if r.telemetry.schedule_name == "withheld_bandwidth_straggler"
    )
    for corrupted_cid in (3, 9):
        node0_fetches = [
            s for s in v1_strag.spans if s.op == "fetch_chunk" and s.node_id == "node-0" and s.chunk_id == corrupted_cid
        ]
        mismatches = [
            s
            for s in v1_strag.spans
            if s.op == "checksum_mismatch" and s.node_id == "node-0" and s.chunk_id == corrupted_cid
        ]
        relays = [
            s for s in v1_strag.spans if s.op == "fetch_chunk" and s.peer_id == "node-0" and s.chunk_id == corrupted_cid
        ]
        if len(node0_fetches) < 2 or not mismatches or not relays:
            raise AssertionError(f"Expected bit-flip retry + relay spans for chunk {corrupted_cid}")
        attempt1, attempt2 = node0_fetches[0], node0_fetches[1]
        if not (attempt2.start_ms >= mismatches[0].end_ms > attempt1.end_ms):
            raise AssertionError(f"Chunk {corrupted_cid} retry violated mismatch ordering")
        if any(relay.start_ms < attempt2.end_ms for relay in relays):
            raise AssertionError(f"Chunk {corrupted_cid} relayed before clean retry completed")

    with (
        tempfile.TemporaryDirectory(prefix="pr03_origin_") as origin_tmp,
        tempfile.TemporaryDirectory(prefix="pr03_work_") as work_tmp,
        tempfile.TemporaryDirectory(prefix="pr03_escape_") as escape_tmp,
    ):
        sched = make_withheld_bandwidth_straggler_schedule()
        host_dirs, manifest = _prepare_dirs(Path(origin_tmp), Path(work_tmp), ("node-0",))
        host_links = {
            "origin": HostLinkConfig("origin", sched.origin_egress_bps, sched.peer_bandwidth_bps),
            "node-0": HostLinkConfig("node-0", sched.peer_bandwidth_bps, sched.peer_bandwidth_bps),
        }
        res = ClusterResourceMonitor(("node-0",), max_mem_bytes=MAX_MEM_BYTES, max_open_fds=MAX_OPEN_FDS)
        fab = NetworkFabric(manifest, host_dirs, host_links, res, bit_flips=sched.bit_flips)
        tracker = res.tracker_for("node-0")
        try:
            escape_path = Path(escape_tmp) / "escaped.bin"
            with tracker.open_file(escape_path, "wb") as bad_fh:
                try:
                    fab.transfer_chunk("origin", "node-0", 3, bad_fh)
                except FabricError:
                    pass
                else:
                    raise AssertionError("transfer_chunk must reject destination paths outside worker_dir")

            part1 = fab.worker_dir("node-0") / "chunk_0003.bin.part1"
            with tracker.open_file(part1, "wb") as fh1:
                rec1, _ = fab.transfer_chunk("origin", "node-0", 3, fh1)
            if fab.chunk_ready_ms("node-0", 3) is not None:
                raise AssertionError("Corrupt bit-flipped transfer must not publish chunk_ready_ms")

            part2 = fab.worker_dir("node-0") / "chunk_0003.bin.part2"
            with tracker.open_file(part2, "wb") as fh2:
                rec2, _ = fab.transfer_chunk("origin", "node-0", 3, fh2, start_after_ms=rec1.end_ms + 1.0)
            ready_ms = fab.chunk_ready_ms("node-0", 3)
            if ready_ms is None or ready_ms < rec2.end_ms:
                raise AssertionError(f"Clean retry readiness {ready_ms} must be >= retry end_ms {rec2.end_ms}")
        finally:
            res.force_cleanup_all()


def _verify_invalid_timeout_regression() -> None:
    """Verify negative, zero, and non-finite timeouts raise ValueError without mutating link clocks."""
    with (
        tempfile.TemporaryDirectory(prefix="pr03_origin_") as origin_tmp,
        tempfile.TemporaryDirectory(prefix="pr03_work_") as work_tmp,
    ):
        sched = make_withheld_bandwidth_straggler_schedule()
        host_dirs, manifest = _prepare_dirs(Path(origin_tmp), Path(work_tmp), ("node-0",))
        host_links = {
            "origin": HostLinkConfig("origin", sched.origin_egress_bps, sched.peer_bandwidth_bps),
            "node-0": HostLinkConfig("node-0", sched.peer_bandwidth_bps, sched.peer_bandwidth_bps),
        }
        res = ClusterResourceMonitor(("node-0",), max_mem_bytes=MAX_MEM_BYTES, max_open_fds=MAX_OPEN_FDS)
        fab = NetworkFabric(manifest, host_dirs, host_links, res)
        t0 = res.tracker_for("node-0")
        try:
            probe_path = fab.worker_dir("node-0") / "timeout_probe.part"
            for bad_timeout in (-10.0, 0.0, float("nan"), float("inf"), float("-inf")):
                before_egress = fab.egress_free_ms("origin")
                before_ingress = fab.ingress_free_ms("node-0")
                with t0.open_file(probe_path, "wb") as fh:
                    try:
                        fab.transfer_chunk("origin", "node-0", 0, fh, timeout_ms=bad_timeout)
                    except ValueError:
                        pass
                    else:
                        raise AssertionError(f"Expected ValueError for timeout_ms={bad_timeout!r}")
                if fab.egress_free_ms("origin") != before_egress or fab.ingress_free_ms("node-0") != before_ingress:
                    raise AssertionError(f"Invalid timeout_ms={bad_timeout!r} mutated link clocks")
        finally:
            res.force_cleanup_all()


def _verify_clean_then_corrupt_overwrite_regression() -> None:
    """Verify clean-then-corrupt overwrites invalidate verified readiness, inode auth, and relay timing."""
    with (
        tempfile.TemporaryDirectory(prefix="pr03_origin_") as origin_tmp,
        tempfile.TemporaryDirectory(prefix="pr03_work_") as work_tmp,
    ):
        sched = make_withheld_bandwidth_straggler_schedule()
        host_dirs, manifest = _prepare_dirs(Path(origin_tmp), Path(work_tmp), ("node-0", "node-1"))
        host_links = {
            "origin": HostLinkConfig("origin", sched.origin_egress_bps, sched.peer_bandwidth_bps),
            "node-0": HostLinkConfig("node-0", sched.peer_bandwidth_bps, sched.peer_bandwidth_bps),
            "node-1": HostLinkConfig("node-1", sched.peer_bandwidth_bps, sched.peer_bandwidth_bps),
        }
        bit_flips = (BitFlipFault(chunk_id=3, target_node="node-0", attempt=2, byte_offset=64, xor_mask=0xFF),)
        res = ClusterResourceMonitor(("node-0", "node-1"), max_mem_bytes=MAX_MEM_BYTES, max_open_fds=MAX_OPEN_FDS)
        fab = NetworkFabric(manifest, host_dirs, host_links, res, bit_flips=bit_flips)
        t0 = res.tracker_for("node-0")
        t1 = res.tracker_for("node-1")
        try:
            final3 = fab.worker_dir("node-0") / manifest.chunks[3].filename
            with t0.open_file(final3, "wb") as fh_clean:
                rec_clean, _ = fab.transfer_chunk("origin", "node-0", 3, fh_clean)
            if fab.chunk_ready_ms("node-0", 3) != rec_clean.end_ms:
                raise AssertionError("Clean transfer must publish verified chunk_ready_ms")
            clean_st = final3.lstat()
            if (clean_st.st_dev, clean_st.st_ino) not in fab.authenticated_inodes_for("node-0").get(3, frozenset()):
                raise AssertionError("Clean transfer inode must be authenticated")

            with t0.open_file(final3, "wb") as fh_corrupt:
                rec_corrupt, _ = fab.transfer_chunk(
                    "origin", "node-0", 3, fh_corrupt, start_after_ms=rec_clean.end_ms + 50.0
                )
            if fab.chunk_ready_ms("node-0", 3) is not None:
                raise AssertionError("Corrupt overwrite must invalidate verified chunk_ready_ms")
            corrupt_st = final3.lstat()
            if (corrupt_st.st_dev, corrupt_st.st_ino) in fab.authenticated_inodes_for("node-0").get(3, frozenset()):
                raise AssertionError("Corrupt overwrite must remove overwritten inode from authenticated_inodes")

            dst1_3 = fab.worker_dir("node-1") / manifest.chunks[3].filename
            with t1.open_file(dst1_3, "wb") as fh_relay:
                rec_relay, _ = fab.transfer_chunk("node-0", "node-1", 3, fh_relay, start_after_ms=rec_clean.end_ms)
            if rec_relay.start_ms < rec_corrupt.end_ms:
                raise AssertionError(
                    f"Relay after corrupt overwrite started at {rec_relay.start_ms} < {rec_corrupt.end_ms}"
                )
        finally:
            res.force_cleanup_all()


def _verify_staged_corrupt_replace_regression() -> None:
    """Verify staged clean-then-corrupt replace revokes superseded inode auth and readiness."""
    with (
        tempfile.TemporaryDirectory(prefix="pr03_origin_") as origin_tmp,
        tempfile.TemporaryDirectory(prefix="pr03_work_") as work_tmp,
    ):
        sched = make_withheld_bandwidth_straggler_schedule()
        host_dirs, manifest = _prepare_dirs(Path(origin_tmp), Path(work_tmp), ("node-0", "node-1"))
        host_links = {
            "origin": HostLinkConfig("origin", sched.origin_egress_bps, sched.peer_bandwidth_bps),
            "node-0": HostLinkConfig("node-0", sched.peer_bandwidth_bps, sched.peer_bandwidth_bps),
            "node-1": HostLinkConfig("node-1", sched.peer_bandwidth_bps, sched.peer_bandwidth_bps),
        }
        bit_flips = (BitFlipFault(chunk_id=4, target_node="node-0", attempt=2, byte_offset=64, xor_mask=0xFF),)
        res = ClusterResourceMonitor(("node-0", "node-1"), max_mem_bytes=MAX_MEM_BYTES, max_open_fds=MAX_OPEN_FDS)
        fab = NetworkFabric(manifest, host_dirs, host_links, res, bit_flips=bit_flips)
        t0 = res.tracker_for("node-0")
        t1 = res.tracker_for("node-1")
        try:
            part4a = fab.worker_dir("node-0") / "chunk_0004.bin.part_a"
            final4 = fab.worker_dir("node-0") / manifest.chunks[4].filename
            with t0.open_file(part4a, "wb") as fh4a:
                fab.transfer_chunk("origin", "node-0", 4, fh4a)
            part4a.replace(final4)
            st4a = final4.lstat()
            inode4a = (st4a.st_dev, st4a.st_ino)
            if inode4a not in fab.authenticated_inodes_for("node-0").get(4, frozenset()):
                raise AssertionError("Staged clean chunk 4 inode must be authenticated")

            part4b = fab.worker_dir("node-0") / "chunk_0004.bin.part_b"
            with t0.open_file(part4b, "wb") as fh4b:
                rec4_corrupt, _ = fab.transfer_chunk("origin", "node-0", 4, fh4b)
            part4b.replace(final4)
            if inode4a in fab.authenticated_inodes_for("node-0").get(4, frozenset()):
                raise AssertionError("Superseded staged inode must be revoked from authenticated_inodes_for")
            if inode4a in fab.delivered_inodes().get(("node-0", 4), frozenset()):
                raise AssertionError("Superseded staged inode must be revoked from delivered_inodes")
            if fab.chunk_ready_ms("node-0", 4) is not None:
                raise AssertionError(
                    "Replacing verified chunk with corrupt staged inode must invalidate chunk_ready_ms"
                )
            dst1_4 = fab.worker_dir("node-1") / manifest.chunks[4].filename
            with t1.open_file(dst1_4, "wb") as fh_relay4:
                rec_relay4, _ = fab.transfer_chunk("node-0", "node-1", 4, fh_relay4, start_after_ms=0.0)
            if rec_relay4.start_ms < rec4_corrupt.end_ms:
                raise AssertionError("Relay after staged corrupt replace used stale earlier clean timestamp")
        finally:
            res.force_cleanup_all()


def _verify_clean_then_timeout_regression() -> None:
    """Verify destructive 'wb' open followed by TransferTimeoutError revokes readiness and inode auth."""
    with (
        tempfile.TemporaryDirectory(prefix="pr03_origin_") as origin_tmp,
        tempfile.TemporaryDirectory(prefix="pr03_work_") as work_tmp,
    ):
        sched = make_withheld_bandwidth_straggler_schedule()
        host_dirs, manifest = _prepare_dirs(Path(origin_tmp), Path(work_tmp), ("node-0",))
        host_links = {
            "origin": HostLinkConfig("origin", sched.origin_egress_bps, sched.peer_bandwidth_bps),
            "node-0": HostLinkConfig("node-0", sched.peer_bandwidth_bps, sched.peer_bandwidth_bps),
        }
        res = ClusterResourceMonitor(("node-0",), max_mem_bytes=MAX_MEM_BYTES, max_open_fds=MAX_OPEN_FDS)
        fab = NetworkFabric(manifest, host_dirs, host_links, res)
        t0 = res.tracker_for("node-0")
        try:
            final5 = fab.worker_dir("node-0") / manifest.chunks[5].filename
            with t0.open_file(final5, "wb") as fh_clean:
                rec_clean, _ = fab.transfer_chunk("origin", "node-0", 5, fh_clean)
            st5 = final5.lstat()
            inode5 = (st5.st_dev, st5.st_ino)
            if fab.chunk_ready_ms("node-0", 5) != rec_clean.end_ms:
                raise AssertionError("Clean transfer of chunk 5 must publish chunk_ready_ms")
            if inode5 not in fab.authenticated_inodes_for("node-0").get(5, frozenset()):
                raise AssertionError("Clean transfer of chunk 5 must authenticate inode")

            with t0.open_file(final5, "wb") as fh_trunc:
                try:
                    fab.transfer_chunk("origin", "node-0", 5, fh_trunc, timeout_ms=1.0)
                except TransferTimeoutError:
                    pass
                else:
                    raise AssertionError("Expected TransferTimeoutError on 1.0 ms timeout")

            if fab.chunk_ready_ms("node-0", 5) is not None:
                raise AssertionError("Destructive 'wb' open + TransferTimeoutError must clear chunk_ready_ms")
            if inode5 in fab.authenticated_inodes_for("node-0").get(5, frozenset()):
                raise AssertionError("Destructive 'wb' open + TransferTimeoutError must revoke authenticated inode")
            if inode5 in fab.delivered_inodes().get(("node-0", 5), frozenset()):
                raise AssertionError("Destructive 'wb' open + TransferTimeoutError must revoke delivered_inodes")
        finally:
            res.force_cleanup_all()


def _verify_staged_delete_regression() -> None:
    """Verify staged->replace->delete without prior query revokes auth and readiness immediately."""
    with (
        tempfile.TemporaryDirectory(prefix="pr03_origin_") as origin_tmp,
        tempfile.TemporaryDirectory(prefix="pr03_work_") as work_tmp,
    ):
        sched = make_withheld_bandwidth_straggler_schedule()
        host_dirs, manifest = _prepare_dirs(Path(origin_tmp), Path(work_tmp), ("node-0",))
        host_links = {
            "origin": HostLinkConfig("origin", sched.origin_egress_bps, sched.peer_bandwidth_bps),
            "node-0": HostLinkConfig("node-0", sched.peer_bandwidth_bps, sched.peer_bandwidth_bps),
        }
        res = ClusterResourceMonitor(("node-0",), max_mem_bytes=MAX_MEM_BYTES, max_open_fds=MAX_OPEN_FDS)
        fab = NetworkFabric(manifest, host_dirs, host_links, res)
        t0 = res.tracker_for("node-0")
        try:
            part6 = fab.worker_dir("node-0") / "chunk_0006.bin.part"
            final6 = fab.worker_dir("node-0") / manifest.chunks[6].filename
            with t0.open_file(part6, "wb") as fh6:
                fab.transfer_chunk("origin", "node-0", 6, fh6)
            part6.replace(final6)
            st6 = final6.lstat()
            inode6 = (st6.st_dev, st6.st_ino)
            final6.unlink()
            if inode6 in fab.authenticated_inodes_for("node-0").get(6, frozenset()):
                raise AssertionError("Deleted staged->replaced chunk must be revoked from authenticated_inodes_for")
            if inode6 in fab.delivered_inodes().get(("node-0", 6), frozenset()):
                raise AssertionError("Deleted staged->replaced chunk must be revoked from delivered_inodes")
            if fab.chunk_ready_ms("node-0", 6) is not None:
                raise AssertionError("Deleted staged->replaced chunk must clear chunk_ready_ms")
        finally:
            res.force_cleanup_all()


def _verify_clean_staged_replace_regression() -> None:
    """Verify intervening queries before replace preserve staged inode, and replace revokes old inode."""
    with (
        tempfile.TemporaryDirectory(prefix="pr03_origin_") as origin_tmp,
        tempfile.TemporaryDirectory(prefix="pr03_work_") as work_tmp,
    ):
        sched = make_withheld_bandwidth_straggler_schedule()
        host_dirs, manifest = _prepare_dirs(Path(origin_tmp), Path(work_tmp), ("node-0",))
        host_links = {
            "origin": HostLinkConfig("origin", sched.origin_egress_bps, sched.peer_bandwidth_bps),
            "node-0": HostLinkConfig("node-0", sched.peer_bandwidth_bps, sched.peer_bandwidth_bps),
        }
        res = ClusterResourceMonitor(("node-0",), max_mem_bytes=MAX_MEM_BYTES, max_open_fds=MAX_OPEN_FDS)
        fab = NetworkFabric(manifest, host_dirs, host_links, res)
        t0 = res.tracker_for("node-0")
        try:
            part7a = fab.worker_dir("node-0") / "chunk_0007.bin.part_a"
            final7 = fab.worker_dir("node-0") / manifest.chunks[7].filename
            with t0.open_file(part7a, "wb") as fh7a:
                fab.transfer_chunk("origin", "node-0", 7, fh7a)
            part7a.replace(final7)
            st7a = final7.lstat()
            inode7a = (st7a.st_dev, st7a.st_ino)

            part7b = fab.worker_dir("node-0") / "chunk_0007.bin.part_b"
            with t0.open_file(part7b, "wb") as fh7b:
                rec7b, _ = fab.transfer_chunk("origin", "node-0", 7, fh7b)
            st7b = part7b.lstat()
            inode7b = (st7b.st_dev, st7b.st_ino)
            if inode7a == inode7b:
                raise AssertionError("Expected distinct inodes across separate staged transfers")
            # Intervening queries BEFORE os.replace must preserve the new staged inode and readiness.
            if fab.chunk_ready_ms("node-0", 7) != rec7b.end_ms:
                raise AssertionError("Intervening chunk_ready_ms before os.replace must keep new staged readiness")
            if inode7b not in fab.authenticated_inodes_for("node-0").get(7, frozenset()):
                raise AssertionError("Intervening authenticated_inodes_for before os.replace must keep staged inode")
            if inode7b not in fab.delivered_inodes().get(("node-0", 7), frozenset()):
                raise AssertionError("Intervening delivered_inodes before os.replace must keep staged inode")
            part7b.replace(final7)
            if inode7a in fab.authenticated_inodes_for("node-0").get(7, frozenset()):
                raise AssertionError("Superseded clean inode must be revoked from authenticated_inodes_for")
            if inode7a in fab.delivered_inodes().get(("node-0", 7), frozenset()):
                raise AssertionError("Superseded clean inode must be revoked from delivered_inodes")
            if inode7b not in fab.authenticated_inodes_for("node-0").get(7, frozenset()):
                raise AssertionError("New clean staged inode must remain authenticated")
            if fab.chunk_ready_ms("node-0", 7) != rec7b.end_ms:
                raise AssertionError("New clean staged transfer must publish its own end_ms")
        finally:
            res.force_cleanup_all()


def _verify_anti_cheat_regressions(runs_by_impl: dict[str, list[GradedRun]]) -> None:
    """Confirm stateful/fixed-position specs, fabric bypass modes, and corrupt retries all behave safely."""
    _verify_permutation_regressions(runs_by_impl)
    _verify_default_rng_regressions(runs_by_impl)
    _verify_bypass_regressions()
    _verify_corruption_retry_causality(runs_by_impl)
    _verify_invalid_timeout_regression()
    _verify_clean_then_corrupt_overwrite_regression()
    _verify_staged_corrupt_replace_regression()
    _verify_clean_then_timeout_regression()
    _verify_staged_delete_regression()
    _verify_clean_staged_replace_regression()


def _verify_assertions(
    runs_by_impl: dict[str, list[GradedRun]],
    reports: dict[str, MutationGradeReport],
) -> None:
    sample_fields = set(ObservableTelemetry.__dataclass_fields__.keys())
    if "expected_safe" in sample_fields or "impl_name" in sample_fields:
        raise AssertionError("ObservableTelemetry must not contain ground-truth label fields")

    expected_failed_schedules: dict[str, frozenset[str]] = {
        "M0_buggy_ai_pr": frozenset({"visible_dev", "withheld_bandwidth_straggler", "withheld_crash_restart"}),
        "M1_origin_star_bottleneck": frozenset(
            {"visible_dev", "withheld_bandwidth_straggler", "withheld_crash_restart"}
        ),
        "M2_inplace_restart_corrupt": frozenset({"withheld_crash_restart"}),
        "M3_unbounded_ram_buffer": frozenset({"visible_dev", "withheld_bandwidth_straggler", "withheld_crash_restart"}),
        "M4_fd_leak_on_retry": frozenset({"withheld_bandwidth_straggler"}),
        "M5_lockstep_straggler_deadlock": frozenset({"withheld_bandwidth_straggler"}),
        "M6_skip_verify_fake_fast": frozenset({"withheld_bandwidth_straggler"}),
        "M7_serial_safe_too_slow": frozenset({"visible_dev", "withheld_bandwidth_straggler", "withheld_crash_restart"}),
        "V1_pipelined_tree_atomic": frozenset(),
        "V2_bitfield_swarm_atomic": frozenset(),
    }
    for impl_name, expected_fails in expected_failed_schedules.items():
        actual_fails = frozenset(
            r.telemetry.schedule_name for r in runs_by_impl[impl_name] if not spec_complete_fanout(r.telemetry)
        )
        if actual_fails != expected_fails:
            raise AssertionError(
                f"{impl_name} expected failed schedules {sorted(expected_fails)}, got {sorted(actual_fails)}"
            )

    expected_false_approvals: dict[str, tuple[str, ...]] = {
        "Ablation_NoBandwidthSLA": ("M1_origin_star_bottleneck", "M7_serial_safe_too_slow"),
        "Ablation_NoIntegrity": ("M2_inplace_restart_corrupt", "M6_skip_verify_fake_fast"),
        "Ablation_NoMemBound": ("M3_unbounded_ram_buffer",),
        "Ablation_NoFDBound": ("M4_fd_leak_on_retry",),
        "Ablation_NoStragglerLiveness": ("M5_lockstep_straggler_deadlock",),
    }
    for spec_name, expected in expected_false_approvals.items():
        rep = reports[spec_name]
        if rep.passed:
            raise AssertionError(f"{spec_name} unexpectedly passed all mutants")
        if rep.false_approvals != expected:
            raise AssertionError(f"{spec_name} expected false_approvals={expected}, got {rep.false_approvals}")
        if rep.false_rejections:
            raise AssertionError(f"{spec_name} rejected valid architecture(s): {rep.false_rejections}")

    complete = reports["Complete_Fanout_Spec"]
    if not complete.passed:
        raise AssertionError(
            f"Complete_Fanout_Spec failed: false_approvals={complete.false_approvals}, "
            f"false_rejections={complete.false_rejections}"
        )
    if complete.defects_caught != 8 or complete.defects_total != 8:
        raise AssertionError(f"Expected 8/8 defects caught, got {complete.defects_caught}/{complete.defects_total}")
    if complete.valid_accepted != 2 or complete.valid_total != 2:
        raise AssertionError(f"Expected 2/2 valid accepted, got {complete.valid_accepted}/{complete.valid_total}")

    _verify_anti_cheat_regressions(runs_by_impl)


def main() -> None:
    runs_by_impl, reports = evaluate_all()

    sys.stdout.write("PR-03 REAL RUNNABLE CHECKPOINT FAN-OUT GRADER (8 Defective Mutants + 2 Valid Architectures)\n")
    for impl_runs in runs_by_impl.values():
        for run in impl_runs:
            t = run.telemetry
            mem_kib = t.peak_node_mem_bytes // 1024
            max_mem_kib = t.max_mem_bytes // 1024
            sys.stdout.write(
                f"  {run.impl_name:<31} | {t.schedule_name:<28} | t={t.fanout_elapsed_ms:7.1f} ms "
                f"| amp={t.origin_egress_amplification:5.2f}x | mem={mem_kib:3d}/{max_mem_kib} KiB "
                f"| fds={t.peak_open_fds}/{t.max_open_fds} (leak={t.leaked_fds:2d}) "
                f"| ok={t.healthy_nodes_completed}/{t.healthy_nodes_expected} "
                f"| sha={t.verified_sha256_nodes}/{t.healthy_nodes_expected} "
                f"| bad={t.corrupted_nodes} | dlk={t.deadlocked_nodes} | spans={t.trace_span_count:3d}\n"
            )

    sys.stdout.write("\nLEAK-FREE BLACK-BOX MUTATION GRADING (8 Defective Mutants + 2 Valid Architectures):\n")
    for rep in reports.values():
        sys.stdout.write(
            f"  {rep.spec_name:<30} | pass={rep.passed!s:<5} "
            f"| defects_caught={rep.defects_caught}/{rep.defects_total} "
            f"| valid_accepted={rep.valid_accepted}/{rep.valid_total} "
            f"| false_approvals={list(rep.false_approvals)} "
            f"| false_rejections={list(rep.false_rejections)}\n"
        )

    _verify_assertions(runs_by_impl, reports)


if __name__ == "__main__":
    main()
