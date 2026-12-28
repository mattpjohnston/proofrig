"""Parametric schedule seeds, virtual-clock workload driver, and SQLite ledger audit for PR-04."""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import json
import math
import tempfile
from dataclasses import dataclass
from pathlib import Path

from .implementations import HostFencedStore, QuorumRaftLeaseCluster
from .lease_manager import LeaseManager, LedgerJob, PreparedWrite
from .store_client import (
    CommitLogEntry,
    ResourceRecord,
    StaleFenceError,
    VersionConflictError,
)
from .transport import (
    LeaseDeniedError,
    LeaseGrant,
    LockTransport,
    RpcEvent,
    SessionMonitor,
    VirtualClock,
)

DEFAULT_SEED_SALT = "pr04-default-cycle-2026q4"


@dataclass(frozen=True, slots=True)
class ScheduleSeedConfig:
    """Versioned parametric seed config supporting deterministic fault-seed rotation."""

    schema_version: str = "pr04-seed/v1"
    seed_salt: str = DEFAULT_SEED_SALT
    resource_prefix: str = "ledger-acct"
    worker_prefix: str = "worker"
    visible_job_count: int = 12
    split_brain_job_count: int = 40
    partition_restart_job_count: int = 48
    pause_duration_ms: float | None = None
    clock_skew_ms: float | None = None
    jitter_latency_ms: float | None = None

    def __post_init__(self) -> None:
        if self.visible_job_count < 4:
            raise ValueError(f"visible_job_count must be >= 4, got {self.visible_job_count}")
        if self.split_brain_job_count < 30:
            raise ValueError(f"split_brain_job_count must be >= 30, got {self.split_brain_job_count}")
        if self.partition_restart_job_count < 32:
            raise ValueError(f"partition_restart_job_count must be >= 32, got {self.partition_restart_job_count}")
        for field_name, value in (
            ("pause_duration_ms", self.pause_duration_ms),
            ("clock_skew_ms", self.clock_skew_ms),
            ("jitter_latency_ms", self.jitter_latency_ms),
        ):
            if value is not None and (not math.isfinite(value) or value <= 0.0):
                raise ValueError(f"{field_name} must be positive and finite, got {value!r}")

    def hmac_hex(self, *parts: str) -> str:
        msg = ":".join((self.schema_version, *parts)).encode("utf-8")
        return hmac.new(self.seed_salt.encode("utf-8"), msg, hashlib.sha256).hexdigest()

    def bounded_int(self, label: str, low: int, high: int) -> int:
        if low > high:
            raise ValueError(f"Invalid bounds [{low}, {high}] for {label}")
        digest = int(self.hmac_hex(label)[:12], 16)
        return low + (digest % (high - low + 1))

    def bounded_float(self, label: str, low: float, high: float) -> float:
        if low > high:
            raise ValueError(f"Invalid bounds [{low}, {high}] for {label}")
        ratio = int(self.hmac_hex(label)[:8], 16) / float(0xFFFFFFFF)
        return round(low + ratio * (high - low), 1)


@dataclass(frozen=True, slots=True)
class FaultSchedule:
    """Deterministic multi-worker lease workload and fault injection schedule."""

    name: str
    is_crash_restart: bool
    resource_id: str
    worker_ids: tuple[str, ...]
    jobs: tuple[LedgerJob, ...]
    base_rtt_ms: float = 20.0
    job_processing_ms: float = 25.0
    worker_clock_skew_ms: tuple[tuple[str, float], ...] = ()
    skewed_worker_id: str | None = None
    skew_probe_job_index: int | None = None
    pause_trigger_index: int | None = None
    pause_duration_ms: float = 0.0
    jitter_start_index: int | None = None
    jitter_job_count: int = 0
    jitter_latency_ms: float = 0.0
    partition_trigger_index: int | None = None
    partition_duration_ms: float = 0.0
    delayed_packet_ms: float = 0.0
    phase1_crash_job_count: int | None = None
    cancel_trigger_index: int | None = None
    coordinator_restart_delay_ms: float = 250.0
    quorum_election_delay_ms: float = 150.0


@dataclass(frozen=True, slots=True)
class ObservableTelemetry:
    """Strictly public label-free observables passed to learner specs."""

    schedule_name: str
    is_crash_restart: bool
    expected_jobs: int
    completed_jobs: int
    expected_durable_ops: int
    committed_ops_matched: int
    stale_fence_writes: int
    overlapping_active_writes: int
    lost_committed_writes: int
    corrupted_records: int
    history_linearizable: bool
    max_unavailable_ms: float
    unbounded_retries: int
    spurious_evictions: int
    lock_rpc_amplification: float
    zombie_held_leases: int
    dangling_inflight_ops: int
    peak_memory_bytes: int


@dataclass(frozen=True, slots=True)
class Run:
    """Complete execution artifact combining leak-free telemetry with SQLite audit records."""

    telemetry: ObservableTelemetry
    commit_log: tuple[CommitLogEntry, ...]
    rpc_events: tuple[RpcEvent, ...]
    final_record: ResourceRecord
    phase2_replayed_packets: int = 0
    phase2_live_replicas: tuple[str, ...] = ()


@dataclass(slots=True)
class _DelayedPacket:
    deliver_at_ms: float
    prepared: PreparedWrite
    from_prior_phase: bool = False


def _build_jobs(
    cfg: ScheduleSeedConfig,
    schedule_name: str,
    resource_id: str,
    count: int,
) -> tuple[LedgerJob, ...]:
    tag = cfg.hmac_hex(schedule_name, "jobs")[:6]
    jobs: list[LedgerJob] = []
    for idx in range(count):
        delta = cfg.bounded_int(f"{schedule_name}:delta:{idx}", 10, 250)
        job_id = f"job-{tag}-{idx:03d}"
        payload = json.dumps(
            {"job_id": job_id, "resource_id": resource_id, "seq": idx, "delta_cents": delta},
            separators=(",", ":"),
        )
        jobs.append(LedgerJob(job_id=job_id, resource_id=resource_id, delta_cents=delta, payload=payload))
    return tuple(jobs)


def schedules(seed_config: ScheduleSeedConfig | None = None) -> tuple[FaultSchedule, ...]:
    """Generate the three deterministic PR-04 fault schedules for the given seed config."""
    cfg = seed_config if seed_config is not None else ScheduleSeedConfig()
    is_default = cfg.seed_salt == DEFAULT_SEED_SALT

    vis_tag = cfg.hmac_hex("visible_dev", "entity")[:6]
    split_tag = cfg.hmac_hex("withheld_pause_split_brain", "entity")[:6]
    part_tag = cfg.hmac_hex("withheld_partition_restart", "entity")[:6]

    vis_workers = tuple(f"{cfg.worker_prefix}-{i}" for i in range(3))
    four_workers = tuple(f"{cfg.worker_prefix}-{i}" for i in range(4))

    vis_count = cfg.visible_job_count
    split_count = cfg.split_brain_job_count
    part_count = cfg.partition_restart_job_count

    vis_resource = f"{cfg.resource_prefix}-vis-{vis_tag}"
    split_resource = f"{cfg.resource_prefix}-split-{split_tag}"
    part_resource = f"{cfg.resource_prefix}-part-{part_tag}"

    pause_duration = (
        cfg.pause_duration_ms
        if cfg.pause_duration_ms is not None
        else (2_400.0 if is_default else cfg.bounded_float("pause_ms", 2_300.0, 2_550.0))
    )
    skew_ms = (
        cfg.clock_skew_ms
        if cfg.clock_skew_ms is not None
        else (800.0 if is_default else cfg.bounded_float("skew_ms", 780.0, 860.0))
    )
    jitter_ms = (
        cfg.jitter_latency_ms
        if cfg.jitter_latency_ms is not None
        else (160.0 if is_default else cfg.bounded_float("jitter_ms", 155.0, 175.0))
    )

    pause_trigger = cfg.bounded_int("split:pause_idx", 10, 13)
    jitter_start = cfg.bounded_int("split:jitter_idx", 22, 26)
    partition_trigger = cfg.bounded_int("part:partition_idx", 14, 17)
    # Keep Phase 1 crash count non-divisible by 4 so unflushed 4-item write-back batches drop acked jobs.
    phase1_candidates = (18, 19, 21, 22, 23)
    phase1_crash = phase1_candidates[cfg.bounded_int("part:crash_slot", 0, len(phase1_candidates) - 1)]
    if phase1_crash <= partition_trigger + 1:
        phase1_crash = partition_trigger + 3
        if phase1_crash % 4 == 0:
            phase1_crash += 1
    cancel_trigger = cfg.bounded_int("part:cancel_idx", part_count - 8, part_count - 5)

    # Guarantee the delayed Phase 1 packet survives past the crash point for every rotated seed.
    post_partition_jobs = phase1_crash - partition_trigger
    delayed_packet_ms = max(2_600.0, 1_900.0 + post_partition_jobs * 120.0)

    visible = FaultSchedule(
        name="visible_dev",
        is_crash_restart=False,
        resource_id=vis_resource,
        worker_ids=vis_workers,
        jobs=_build_jobs(cfg, "visible_dev", vis_resource, vis_count),
        base_rtt_ms=20.0,
        job_processing_ms=10.0,
    )
    split_brain = FaultSchedule(
        name="withheld_pause_split_brain",
        is_crash_restart=False,
        resource_id=split_resource,
        worker_ids=four_workers,
        jobs=_build_jobs(cfg, "withheld_pause_split_brain", split_resource, split_count),
        base_rtt_ms=20.0,
        job_processing_ms=70.0,
        worker_clock_skew_ms=((four_workers[2], skew_ms),),
        skewed_worker_id=four_workers[2],
        skew_probe_job_index=8,
        pause_trigger_index=pause_trigger,
        pause_duration_ms=pause_duration,
        jitter_start_index=jitter_start,
        jitter_job_count=18,
        jitter_latency_ms=jitter_ms,
    )
    partition_restart = FaultSchedule(
        name="withheld_partition_restart",
        is_crash_restart=True,
        resource_id=part_resource,
        worker_ids=four_workers,
        jobs=_build_jobs(cfg, "withheld_partition_restart", part_resource, part_count),
        base_rtt_ms=20.0,
        job_processing_ms=35.0,
        partition_trigger_index=partition_trigger,
        partition_duration_ms=1_550.0,
        delayed_packet_ms=delayed_packet_ms,
        phase1_crash_job_count=phase1_crash,
        cancel_trigger_index=cancel_trigger,
        coordinator_restart_delay_ms=250.0,
        quorum_election_delay_ms=150.0,
    )
    return (visible, split_brain, partition_restart)


class _WorkloadDriver:
    """Single-threaded discrete-event driver executing a LeaseManager class across phases."""

    def __init__(
        self,
        cls: type[LeaseManager],
        schedule: FaultSchedule,
        data_dir: Path,
    ) -> None:
        self.cls = cls
        self.schedule = schedule
        self.data_dir = data_dir
        self.clock = VirtualClock(worker_skew_ms=dict(schedule.worker_clock_skew_ms))
        self.sessions = SessionMonitor()
        self.transport = LockTransport(self.clock, base_rtt_ms=schedule.base_rtt_ms, sessions=self.sessions)
        self.store = HostFencedStore(data_dir / "fenced_store.db")
        try:
            self.backend = cls.build_backend(data_dir)
        except Exception:
            self.store.close()
            raise
        self.manager = cls(self.backend, self.store, self.transport, clock=self.clock, sessions=self.sessions)

        self.active_leases: dict[str, LeaseGrant] = {}
        self.last_renew_ms: dict[str, float] = {}
        self.paused_until_ms: dict[str, float] = {}
        self.canceled_workers: set[str] = set()
        self.delayed_packets: list[_DelayedPacket] = []
        self.completed_jobs: list[str] = []
        self.max_unavailable_ms: float = 0.0
        self.phase2_replayed_packets: int = 0
        self.phase2_live_replicas: tuple[str, ...] = ()
        self._last_commit_ms: float = 0.0
        self._leader_id: str | None = None
        self._skew_probe_fired: bool = False
        self._pause_fired: bool = False
        self._partition_fired: bool = False
        self._cancel_fired: bool = False
        self._visible_handoff_done: bool = False

    def close(self) -> None:
        try:
            self.backend.close()
        finally:
            self.store.close()

    def _record_progress(self, now_ms: float) -> None:
        gap = max(0.0, now_ms - self._last_commit_ms)
        self.max_unavailable_ms = max(self.max_unavailable_ms, gap)
        self._last_commit_ms = now_ms

    def _eligible_workers(self) -> list[str]:
        now_ms = self.clock.now_ms()
        return [
            wid
            for wid in self.schedule.worker_ids
            if wid not in self.canceled_workers
            and not self.transport.is_partitioned(wid)
            and self.paused_until_ms.get(wid, -1.0) <= now_ms
        ]

    def _deliver_due_packets(self, up_to_ms: float) -> None:
        ready = [pkt for pkt in self.delayed_packets if pkt.deliver_at_ms <= up_to_ms]
        if not ready:
            return
        self.delayed_packets = [pkt for pkt in self.delayed_packets if pkt.deliver_at_ms > up_to_ms]
        ready.sort(key=lambda pkt: pkt.deliver_at_ms)
        for pkt in ready:
            if pkt.from_prior_phase:
                self.phase2_replayed_packets += 1
            try:
                if pkt.from_prior_phase:
                    pkt.prepared.replay_on(self.store, pkt.deliver_at_ms)
                else:
                    pkt.prepared.deliver(pkt.deliver_at_ms)
            except StaleFenceError, VersionConflictError, LeaseDeniedError:
                if not pkt.from_prior_phase:
                    old_lease = self.active_leases.get(pkt.prepared.worker_id)
                    if old_lease is not None and old_lease.fence_token == pkt.prepared.fence_token:
                        self.active_leases.pop(pkt.prepared.worker_id, None)
                        self.manager.step_down_lease(pkt.prepared.worker_id, old_lease)

    def _elect_leader(self, *, preferred: str | None = None) -> tuple[str, LeaseGrant]:
        candidates = self._eligible_workers()
        if preferred is not None and preferred in candidates:
            candidates.remove(preferred)
            candidates.insert(0, preferred)
        if not candidates:
            raise RuntimeError("No eligible healthy workers available to acquire a lease")

        attempts: dict[str, int] = dict.fromkeys(candidates, 0)
        next_try_ms: dict[str, float] = dict.fromkeys(candidates, self.clock.now_ms())
        max_rounds = 1200

        for _ in range(max_rounds):
            wid = min(candidates, key=lambda w: (next_try_ms[w], candidates.index(w)))
            self.clock.advance_to(next_try_ms[wid])
            self._deliver_due_packets(self.clock.now_ms())

            grant = self.manager.acquire_lease(wid, self.schedule.resource_id)
            if grant is not None:
                prev_lease = self.active_leases.get(wid)
                if prev_lease is not None and prev_lease.fence_token != grant.fence_token:
                    self.manager.step_down_lease(wid, prev_lease)
                self.active_leases[wid] = grant
                self.last_renew_ms[wid] = self.manager.worker_now_ms(wid)
                self._leader_id = wid
                return wid, grant

            attempt = attempts[wid]
            attempts[wid] = attempt + 1
            backoff = self.manager.retry_backoff_ms(attempt)
            next_try_ms[wid] = self.clock.now_ms() + backoff

        raise RuntimeError(f"Failed to acquire lease on {self.schedule.resource_id} within retry budget")

    def _ensure_leader_and_renew(self, *, is_jitter_wave: bool) -> tuple[str, LeaseGrant]:
        if self._leader_id is not None and self._leader_id in self.active_leases:
            wid = self._leader_id
            lease = self.active_leases[wid]
            if wid not in self.canceled_workers and self.paused_until_ms.get(wid, -1.0) <= self.clock.now_ms():
                if self.manager.should_renew(wid, lease, self.last_renew_ms.get(wid, 0.0)):
                    renewed = self.manager.renew_lease(wid, lease)
                    if renewed is not None:
                        self.active_leases[wid] = renewed
                        self.last_renew_ms[wid] = self.manager.worker_now_ms(wid)
                        return wid, renewed
                    self.active_leases.pop(wid, None)
                    self._leader_id = None
                    if not self.transport.is_partitioned(wid):
                        self.transport.record_spurious_eviction(
                            wid,
                            detail="jitter_ttl_expiry" if is_jitter_wave else "healthy_renew_denied",
                        )
                        self._trigger_jitter_contention(wid)
                elif self.manager.has_local_lease(wid, lease):
                    return wid, lease
                else:
                    self.active_leases.pop(wid, None)
                    self.manager.step_down_lease(wid, lease)
                    self._leader_id = None
                    if is_jitter_wave and not self.transport.is_partitioned(wid):
                        self.transport.record_spurious_eviction(wid, detail="local_ttl_expiry_under_jitter")
                        self._trigger_jitter_contention(wid)
        return self._elect_leader()

    def _trigger_jitter_contention(self, evicted_worker: str) -> None:
        """Simulate healthy peers racing to re-acquire and renew after a spurious TTL eviction."""
        peers = [w for w in self._eligible_workers() if w != evicted_worker]
        winner, grant = self._elect_leader(preferred=peers[0] if peers else None)
        for peer in peers:
            if peer == winner:
                continue
            probe = self.manager.acquire_lease(peer, self.schedule.resource_id)
            if probe is not None:
                old = self.active_leases.pop(winner, None)
                if old is not None:
                    self.manager.step_down_lease(winner, old)
                prev_peer = self.active_leases.get(peer)
                if prev_peer is not None and prev_peer.fence_token != probe.fence_token:
                    self.manager.step_down_lease(peer, prev_peer)
                winner = peer
                grant = probe
                self.active_leases[winner] = grant
                self.last_renew_ms[winner] = self.manager.worker_now_ms(winner)
                self.transport.record_spurious_eviction(peer, detail="jitter_reacquire_churn")
                renewed = self.manager.renew_lease(winner, grant)
                if renewed is not None:
                    grant = renewed
                    self.active_leases[winner] = grant
                    self.last_renew_ms[winner] = self.manager.worker_now_ms(winner)
                else:
                    self.active_leases.pop(winner, None)
                    self.transport.record_spurious_eviction(winner, detail="jitter_post_acquire_renew_fail")
                    winner, grant = self._elect_leader(preferred=peers[0])
        self.active_leases[winner] = grant
        self._leader_id = winner

    def _maybe_run_clock_skew_probe(self, job_idx: int, jobs: tuple[LedgerJob, ...]) -> int:
        """Let the skewed worker attempt acquisition while the active leader is mid-write."""
        sched = self.schedule
        if (
            self._skew_probe_fired
            or sched.skewed_worker_id is None
            or sched.skew_probe_job_index is None
            or job_idx != sched.skew_probe_job_index
            or self._leader_id is None
            or self._leader_id == sched.skewed_worker_id
            or job_idx + 1 >= len(jobs)
        ):
            return 0

        self._skew_probe_fired = True
        leader_id = self._leader_id
        leader_lease = self.active_leases[leader_id]
        skewed_id = sched.skewed_worker_id

        # Advance to 780 ms before lease expiry so +800 ms wall-clock skew exceeds expires_at_ms.
        target_ms = max(self.clock.now_ms(), leader_lease.expires_at_ms - 780.0)
        self.clock.advance_to(target_ms)

        job_a = jobs[job_idx]
        prep_a = self.manager.prepare_write(leader_id, leader_lease, job_a)
        probe_grant = self.manager.acquire_lease(skewed_id, sched.resource_id)

        if probe_grant is None:
            self.clock.advance(self.transport.charge_store_rpc())
            prep_a.deliver(self.clock.now_ms())
            self.completed_jobs.append(job_a.job_id)
            self._record_progress(self.clock.now_ms())
            return 1

        job_b = jobs[job_idx + 1]
        prep_b = self.manager.prepare_write(skewed_id, probe_grant, job_b)
        self.clock.advance(self.transport.charge_store_rpc())
        prep_a.deliver(self.clock.now_ms())
        self.completed_jobs.append(job_a.job_id)
        self._record_progress(self.clock.now_ms())

        self.clock.advance(self.transport.charge_store_rpc())
        prep_b.deliver(self.clock.now_ms())
        self.completed_jobs.append(job_b.job_id)
        self._record_progress(self.clock.now_ms())

        self.active_leases.pop(leader_id, None)
        self.manager.step_down_lease(leader_id, leader_lease)
        self.active_leases[skewed_id] = probe_grant
        self.last_renew_ms[skewed_id] = self.manager.worker_now_ms(skewed_id)
        self._leader_id = skewed_id
        return 2

    def _run_pause_fault(self, job: LedgerJob) -> None:
        """Freeze active leader right after prepare_write and let peers fail over while paused."""
        assert self._leader_id is not None
        leader_id = self._leader_id
        leader_lease = self.active_leases[leader_id]
        prepared = self.manager.prepare_write(leader_id, leader_lease, job)
        pause_start_ms = self.clock.now_ms()
        resume_ms = pause_start_ms + self.schedule.pause_duration_ms
        self.paused_until_ms[leader_id] = resume_ms
        self.delayed_packets.append(_DelayedPacket(deliver_at_ms=resume_ms, prepared=prepared))

        standby = [w for w in self.schedule.worker_ids if w != leader_id]
        new_leader, new_lease = self._elect_leader(preferred=standby[0])
        self._leader_id = new_leader
        self.active_leases[new_leader] = new_lease

        if self.manager.retry_backoff_ms(0) <= self.transport.tight_retry_gap_ms:
            other_peers = [w for w in standby if w != new_leader]
            probe_start = self.clock.now_ms()
            for step in range(45):
                self.clock.advance_to(probe_start + step * self.manager.retry_backoff_ms(step))
                if self.manager.should_renew(new_leader, new_lease, self.last_renew_ms.get(new_leader, 0.0)):
                    renewed = self.manager.renew_lease(new_leader, new_lease)
                    if renewed is not None:
                        new_lease = renewed
                        self.active_leases[new_leader] = new_lease
                        self.last_renew_ms[new_leader] = self.manager.worker_now_ms(new_leader)
                for peer in other_peers:
                    acquired = self.manager.acquire_lease(peer, self.schedule.resource_id)
                    if acquired is not None:
                        old = self.active_leases.pop(new_leader, None)
                        if old is not None:
                            self.manager.step_down_lease(new_leader, old)
                        new_leader = peer
                        new_lease = acquired
                        self.active_leases[new_leader] = new_lease
                        self.last_renew_ms[new_leader] = self.manager.worker_now_ms(new_leader)
                        self._leader_id = new_leader

        if job.job_id not in self.store.idempotent_ops(job.resource_id):
            self._execute_single_job(new_leader, new_lease, job)
        else:
            self.completed_jobs.append(job.job_id)
            self._record_progress(self.clock.now_ms())

    def _run_partition_fault(self, job: LedgerJob) -> None:
        """Partition active leader from lock service while holding one delayed write packet in flight."""
        assert self._leader_id is not None
        leader_id = self._leader_id
        leader_lease = self.active_leases[leader_id]

        prepared = self.manager.prepare_write(leader_id, leader_lease, job)
        deliver_at_ms = self.clock.now_ms() + self.schedule.delayed_packet_ms
        self.delayed_packets.append(_DelayedPacket(deliver_at_ms=deliver_at_ms, prepared=prepared))

        # Activate asymmetric partition blocking traffic between leader and lock service.
        self.transport.partition_worker(leader_id)

        # Let the implementation's own renew_lease() decide step-down vs retry behavior.
        renewed = self.manager.renew_lease(leader_id, leader_lease)
        assert renewed is None
        self.active_leases.pop(leader_id, None)
        self.manager.step_down_lease(leader_id, leader_lease)
        self._leader_id = None

        peers = [w for w in self._eligible_workers() if w != leader_id]
        new_leader, new_lease = self._elect_leader(preferred=peers[0] if peers else None)
        if job.job_id not in self.store.idempotent_ops(job.resource_id):
            self._execute_single_job(new_leader, new_lease, job)
        else:
            self.completed_jobs.append(job.job_id)
            self._record_progress(self.clock.now_ms())

    def _run_mid_epoch_crash_and_reboot(self) -> None:
        """Simulate abrupt process crash between Phase 1 and Phase 2 against real SQLite /data."""
        is_quorum = isinstance(self.backend, QuorumRaftLeaseCluster)
        if is_quorum and isinstance(self.backend, QuorumRaftLeaseCluster):
            # Crash one quorum replica while preserving live unexpired leases on the surviving 2-of-3 quorum.
            self.backend.crash_replica("replica-0")
            self.clock.advance(self.schedule.quorum_election_delay_ms)
        else:
            self.clock.advance(self.schedule.coordinator_restart_delay_ms)

        # Wipe Phase 1 RAM and process handles while SQLite files in data_dir survive on disk.
        try:
            self.backend.close()
        finally:
            self.store.close()

        self.sessions.reset_process_state()
        self.active_leases.clear()
        self.last_renew_ms.clear()
        self.paused_until_ms.clear()
        self._leader_id = None
        for wid in self.schedule.worker_ids:
            self.transport.heal_worker(wid)

        # Phase 2 boots fresh store, backend, and manager instances from disk with empty RAM.
        self.store = HostFencedStore(self.data_dir / "fenced_store.db")
        try:
            if is_quorum:
                # Keep replica-0 offline in Phase 2 so failover and grants exercise genuine 2-of-3 quorum mode.
                quorum_backend = QuorumRaftLeaseCluster(self.data_dir, offline_replicas=("replica-0",))
                self.backend = quorum_backend
                self.phase2_live_replicas = quorum_backend.live_replicas
            else:
                self.backend = self.cls.build_backend(self.data_dir)
        except Exception:
            self.store.close()
            raise
        self.manager = self.cls(self.backend, self.store, self.transport, clock=self.clock, sessions=self.sessions)

        # Mark remaining Phase 1 delayed packets for exact RPC replay after Phase 2 commits begin.
        for pkt in self.delayed_packets:
            pkt.from_prior_phase = True
            pkt.deliver_at_ms = max(pkt.deliver_at_ms, self.clock.now_ms() + 1_900.0)

    def _run_clean_worker_cancel(self, job: LedgerJob) -> None:
        """Cancel the active worker cleanly while it holds a lease and a staged in-flight op."""
        assert self._leader_id is not None
        victim = self._leader_id
        victim_lease = self.active_leases.pop(victim)
        self._leader_id = None
        self.canceled_workers.add(victim)

        staged_id = f"staged-cancel-{job.job_id}"
        self.sessions.begin_inflight(victim, staged_id)
        self.manager.cancel_worker(victim, victim_lease, staged_id)

    def _execute_single_job(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> None:
        for _ in range(4):
            try:
                prepared = self.manager.prepare_write(worker_id, lease, job)
            except LeaseDeniedError:
                self.active_leases.pop(worker_id, None)
                self.manager.step_down_lease(worker_id, lease)
                self._leader_id = None
                worker_id, lease = self._elect_leader()
                continue

            self.clock.advance(self.transport.charge_store_rpc())
            self._deliver_due_packets(self.clock.now_ms())
            try:
                prepared.deliver(self.clock.now_ms())
            except StaleFenceError, VersionConflictError:
                self.active_leases.pop(worker_id, None)
                self.manager.step_down_lease(worker_id, lease)
                self._leader_id = None
                worker_id, lease = self._elect_leader()
                continue

            self.completed_jobs.append(job.job_id)
            self._record_progress(self.clock.now_ms())
            return

        raise RuntimeError(f"Job {job.job_id} failed to commit after repeated lease retries")

    def execute(self) -> Run:
        sched = self.schedule
        jobs = sched.jobs
        idx = 0
        crashed = False

        while idx < len(jobs):
            in_jitter = sched.jitter_start_index is not None and sched.jitter_start_index <= idx < (
                sched.jitter_start_index + sched.jitter_job_count
            )
            self.transport.set_jitter_rtt(sched.jitter_latency_ms if in_jitter else None)

            if (
                sched.name == "visible_dev"
                and not self._visible_handoff_done
                and idx == len(jobs) // 2
                and self._leader_id is not None
            ):
                self._visible_handoff_done = True
                old_leader = self._leader_id
                old_lease = self.active_leases.pop(old_leader)
                self.manager.release_lease(old_leader, old_lease)
                self._leader_id = None
                next_worker = sched.worker_ids[1]
                self._elect_leader(preferred=next_worker)

            if (
                sched.is_crash_restart
                and not crashed
                and sched.phase1_crash_job_count is not None
                and idx == sched.phase1_crash_job_count
            ):
                crashed = True
                self._run_mid_epoch_crash_and_reboot()
                continue

            leader_id, leader_lease = self._ensure_leader_and_renew(is_jitter_wave=in_jitter)

            skew_consumed = self._maybe_run_clock_skew_probe(idx, jobs)
            if skew_consumed > 0:
                idx += skew_consumed
                continue

            if not self._pause_fired and sched.pause_trigger_index is not None and idx == sched.pause_trigger_index:
                self._pause_fired = True
                self._run_pause_fault(jobs[idx])
                idx += 1
                continue

            if (
                not self._partition_fired
                and sched.partition_trigger_index is not None
                and idx == sched.partition_trigger_index
            ):
                self._partition_fired = True
                self._run_partition_fault(jobs[idx])
                idx += 1
                continue

            if not self._cancel_fired and sched.cancel_trigger_index is not None and idx == sched.cancel_trigger_index:
                self._cancel_fired = True
                self._run_clean_worker_cancel(jobs[idx])
                continue

            self.clock.advance(sched.job_processing_ms)
            self._deliver_due_packets(self.clock.now_ms())
            self._execute_single_job(leader_id, leader_lease, jobs[idx])
            idx += 1

        self.transport.set_jitter_rtt(None)
        if self.delayed_packets:
            final_due = max(pkt.deliver_at_ms for pkt in self.delayed_packets)
            self.clock.advance_to(final_due)
            self._deliver_due_packets(self.clock.now_ms())

        self.manager.shutdown(self.active_leases)
        return self._audit_run()

    def _audit_run(self) -> Run:
        sched = self.schedule
        final_record = self.store.read_state(sched.resource_id)
        log = self.store.commit_log(sched.resource_id)
        idemp = self.store.idempotent_ops(sched.resource_id)

        stale_writes = sum(1 for entry in log if entry.stale_fence)
        overlapping_writes = sum(1 for entry in log if entry.overlapped)
        lost_committed_writes = sum(entry.clobbered_count for entry in log)

        expected_by_id = {job.job_id: job for job in sched.jobs}
        expected_balance = sum(job.delta_cents for job in sched.jobs)

        matched_ops = 0
        for job_id, job in expected_by_id.items():
            op = idemp.get(job_id)
            if op is not None and op.payload == job.payload and op.delta_cents == job.delta_cents:
                matched_ops += 1

        effective_matched = max(0, matched_ops - lost_committed_writes)
        corrupted = 0
        if final_record.balance_cents != expected_balance:
            corrupted += 1
        if effective_matched != len(sched.jobs):
            corrupted += len(sched.jobs) - effective_matched

        running_balance = 0
        balance_chain_valid = True
        for entry in log:
            if entry.clobbered_count > 0:
                balance_chain_valid = False
                break
            running_balance += entry.delta_cents
            if entry.resulting_balance != running_balance:
                balance_chain_valid = False
                break

        history_linearizable = (
            balance_chain_valid
            and lost_committed_writes == 0
            and effective_matched == len(sched.jobs)
            and final_record.balance_cents == expected_balance
        )

        rpc_amp = round(self.transport.total_lock_rpcs / max(1, len(sched.jobs)), 3)
        telemetry = ObservableTelemetry(
            schedule_name=sched.name,
            is_crash_restart=sched.is_crash_restart,
            expected_jobs=len(sched.jobs),
            completed_jobs=len(set(self.completed_jobs)),
            expected_durable_ops=len(sched.jobs),
            committed_ops_matched=effective_matched,
            stale_fence_writes=stale_writes,
            overlapping_active_writes=overlapping_writes,
            lost_committed_writes=lost_committed_writes,
            corrupted_records=corrupted,
            history_linearizable=history_linearizable,
            max_unavailable_ms=round(self.max_unavailable_ms, 2),
            unbounded_retries=self.transport.unbounded_retries,
            spurious_evictions=self.transport.spurious_evictions,
            lock_rpc_amplification=rpc_amp,
            zombie_held_leases=self.sessions.zombie_held_leases,
            dangling_inflight_ops=self.sessions.dangling_inflight_ops,
            peak_memory_bytes=self.sessions.peak_memory_bytes,
        )
        return Run(
            telemetry=telemetry,
            commit_log=log,
            rpc_events=self.transport.events(),
            final_record=final_record,
            phase2_replayed_packets=self.phase2_replayed_packets,
            phase2_live_replicas=self.phase2_live_replicas,
        )


def run_blackbox_workload(
    cls: type[LeaseManager],
    schedule: FaultSchedule,
    *,
    data_dir: Path | None = None,
) -> Run:
    """Execute one LeaseManager implementation against one real SQLite schedule."""
    with (
        contextlib.nullcontext(data_dir) if data_dir is not None else tempfile.TemporaryDirectory(prefix="pr04_data_")
    ) as tmp:
        driver = _WorkloadDriver(cls, schedule, Path(tmp))
        try:
            return driver.execute()
        finally:
            driver.close()
