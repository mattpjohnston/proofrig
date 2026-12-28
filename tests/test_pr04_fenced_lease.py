"""Comprehensive black-box tests for PR-04 distributed lease lock manager with fencing tokens."""

from __future__ import annotations

import contextlib
import io
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from dataclasses import fields
from pathlib import Path
from typing import cast

from engine.pr04_fenced_lease_lock import grader, starter
from engine.pr04_fenced_lease_lock.implementations import (
    ALL_IMPLEMENTATIONS,
    DEFECTIVE,
    VALID,
    CoordinatorFencedLeaseManager,
    QuorumRaftEpochLeaseManager,
    QuorumRaftLeaseCluster,
    WallClockLeaseCoordinator,
)
from engine.pr04_fenced_lease_lock.lease_manager import (
    DurableLeaseCoordinator,
    LeaseBackend,
    LeaseManager,
    LedgerJob,
    PreparedWrite,
    StoreWriteRpc,
)
from engine.pr04_fenced_lease_lock.store_client import (
    FencedStore,
    StaleFenceError,
    VersionConflictError,
    WriteResult,
)
from engine.pr04_fenced_lease_lock.transport import (
    LeaseDeniedError,
    LeaseGrant,
    LockTransport,
    NetworkPartitionError,
    SessionMonitor,
    VirtualClock,
)
from engine.pr04_fenced_lease_lock.workload import (
    ObservableTelemetry,
    ScheduleSeedConfig,
    run_blackbox_workload,
    schedules,
)

_EXPECTED_TELEMETRY_FIELDS: tuple[str, ...] = (
    "schedule_name",
    "is_crash_restart",
    "expected_jobs",
    "completed_jobs",
    "expected_durable_ops",
    "committed_ops_matched",
    "stale_fence_writes",
    "overlapping_active_writes",
    "lost_committed_writes",
    "corrupted_records",
    "history_linearizable",
    "max_unavailable_ms",
    "unbounded_retries",
    "spurious_evictions",
    "lock_rpc_amplification",
    "zombie_held_leases",
    "dangling_inflight_ops",
    "peak_memory_bytes",
)


def _make_fixed_candidate_named_lease_manager() -> type[LeaseManager]:
    """Build a standalone fixed candidate class literally named LeaseManager."""

    class CandidateFixedLeaseManager(LeaseManager):
        lease_ttl_ms: float = 1_500.0
        renew_interval_ms: float = 500.0
        safety_margin_ms: float = 200.0

        def worker_now_ms(self, worker_id: str) -> float:
            return self.clock.worker_monotonic_ms(worker_id)

        def retry_backoff_ms(self, attempt: int) -> float:
            return float(100 * (2 ** min(max(attempt, 0), 3)))

        def renew_lease(self, worker_id: str, lease: LeaseGrant) -> LeaseGrant | None:
            try:
                latency_ms = self.transport.charge_lock_rpc(worker_id, "renew", advance_clock=False)
            except NetworkPartitionError:
                self.clock.advance(self.transport.link_rtt_ms())
                self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
                return None

            self.clock.advance(latency_ms / 2.0)
            arrival_ms = self.clock.now_ms()
            try:
                renewed = self.coordinator.renew(
                    lease.resource_id,
                    worker_id,
                    lease.fence_token,
                    now_ms=arrival_ms,
                    lease_ttl_ms=self.lease_ttl_ms,
                )
            except LeaseDeniedError as exc:
                self.clock.advance(latency_ms / 2.0)
                self.transport.record_lock_result(
                    worker_id, "renew", succeeded=False, latency_ms=latency_ms, detail=str(exc)
                )
                self.sessions.unregister_lease(worker_id, lease.resource_id, lease.fence_token)
                return None

            self.clock.advance(latency_ms / 2.0)
            self.transport.record_lock_result(worker_id, "renew", succeeded=True, latency_ms=latency_ms)
            self.store.observe_granted_epoch(lease.resource_id, renewed.fence_token, worker_id, renewed.expires_at_ms)
            return renewed

        def prepare_write(self, worker_id: str, lease: LeaseGrant, job: LedgerJob) -> PreparedWrite:
            if not self.has_local_lease(worker_id, lease):
                raise LeaseDeniedError(f"Lease expired for {worker_id}")
            self.sessions.begin_inflight(worker_id, job.job_id)
            self.sessions.alloc_memory(worker_id, job.payload_bytes)
            state = self.store.read_state(job.resource_id)
            started_at_ms = self.clock.now_ms()
            true_epoch = self._true_epochs.get((worker_id, job.resource_id), lease.fence_token)
            rpc = StoreWriteRpc(
                method="compare_and_write",
                args=(job.resource_id, lease.fence_token, state.version, job.payload),
                kwargs={
                    "worker_id": worker_id,
                    "job_id": job.job_id,
                    "delta_cents": job.delta_cents,
                    "true_epoch": true_epoch,
                    "write_start_ms": started_at_ms,
                },
            )

            def _deliver(delivered_at_ms: float) -> WriteResult:
                try:
                    return rpc.execute_on(self.store, delivered_at_ms)
                finally:
                    self.sessions.end_inflight(worker_id, job.job_id)
                    self.sessions.free_memory(worker_id, job.payload_bytes)

            return PreparedWrite(
                worker_id=worker_id,
                job=job,
                fence_token=lease.fence_token,
                true_epoch=true_epoch,
                started_at_ms=started_at_ms,
                rpc=rpc,
                _deliver_fn=_deliver,
            )

    CandidateFixedLeaseManager.__name__ = "LeaseManager"
    return CandidateFixedLeaseManager


class Pr04FencedLeaseTests(unittest.TestCase):
    """Black-box verification of calibration, ablations, SQLite recovery, seed rotation, and starter export."""

    def test_telemetry_schema_is_exact_and_label_free(self) -> None:
        field_names = tuple(f.name for f in fields(ObservableTelemetry))
        assert field_names == _EXPECTED_TELEMETRY_FIELDS, field_names
        assert "impl_name" not in field_names
        assert "expected_safe" not in field_names

    def test_calibration_all_five_ablations_and_mutant_signatures(self) -> None:
        matrix = grader.run_matrix()
        assert matrix.keys() == ALL_IMPLEMENTATIONS.keys()
        assert len(DEFECTIVE) == 10
        assert len(VALID) == 2

        reports = grader.grade(matrix)
        complete = reports["Complete_Fenced_Lease_Spec"]
        assert complete["passed"] is True, complete
        assert complete["consistent"] is True, complete
        assert complete["defects_caught"] == 10, complete
        assert complete["defects_total"] == 10, complete
        assert complete["valid_accepted"] == 2, complete
        assert complete["valid_total"] == 2, complete
        assert complete["false_approvals"] == [], complete
        assert complete["false_rejections"] == [], complete

        expected_ablations = {
            "Ablation_NoMutualExclusionSafety": ["M9_dual_leader_idempotent_overlap"],
            "Ablation_NoMonotonicStateIntegrity": ["M4_unflushed_ack_before_durable_commit"],
            "Ablation_NoFailoverLiveness": ["M7_long_ttl_slow_failover"],
            "Ablation_NoBoundedLeaseChurn": ["M6_aggressive_short_ttl_churn"],
            "Ablation_NoResourceAndSessionCleanup": ["M8_leaked_lease_and_unbounded_queue"],
        }
        for label, expected_approvals in expected_ablations.items():
            rep = reports[label]
            assert rep["passed"] is False, (label, rep)
            assert rep["consistent"] is True, (label, rep)
            assert rep["false_approvals"] == expected_approvals, (label, rep)
            assert rep["false_rejections"] == [], (label, rep)

        for impl_name, runs in matrix.items():
            vis = runs["visible_dev"].telemetry
            assert grader.spec_complete_fenced_lease(vis), (impl_name, vis)

        def _failed_across_withheld(name: str) -> set[str]:
            failed: set[str] = set()
            for sched_name in ("withheld_pause_split_brain", "withheld_partition_restart"):
                invs = grader.invariants(matrix[name][sched_name].telemetry)
                failed.update(k for k, ok in invs.items() if not ok)
            return failed

        assert {"MutualExclusionSafety", "FailoverLiveness", "BoundedLeaseChurn"} <= _failed_across_withheld(
            "M0_buggy_ai_pr"
        )
        assert _failed_across_withheld("M1_client_side_fence_check_only") == {
            "MutualExclusionSafety",
            "MonotonicStateIntegrity",
        }
        assert _failed_across_withheld("M2_wall_clock_ttl_no_epoch") == {
            "MutualExclusionSafety",
            "MonotonicStateIntegrity",
        }
        assert _failed_across_withheld("M3_non_atomic_read_modify_write_store") == {
            "MutualExclusionSafety",
            "MonotonicStateIntegrity",
        }
        assert _failed_across_withheld("M4_unflushed_ack_before_durable_commit") == {"MonotonicStateIntegrity"}
        assert _failed_across_withheld("M5_missing_lease_stepdown_livelock") == {
            "FailoverLiveness",
            "BoundedLeaseChurn",
        }
        assert _failed_across_withheld("M6_aggressive_short_ttl_churn") == {"BoundedLeaseChurn"}
        assert _failed_across_withheld("M7_long_ttl_slow_failover") == {"FailoverLiveness"}
        assert _failed_across_withheld("M8_leaked_lease_and_unbounded_queue") == {"ResourceAndSessionCleanup"}
        assert _failed_across_withheld("M9_dual_leader_idempotent_overlap") == {"MutualExclusionSafety"}

        v2_part = matrix["V2_quorum_raft_epoch_lease"]["withheld_partition_restart"]
        assert v2_part.final_record.max_fence_token >= (2 << 32), v2_part.final_record
        assert v2_part.phase2_live_replicas == ("replica-1", "replica-2")
        assert v2_part.phase2_replayed_packets >= 1
        assert len(v2_part.commit_log) == v2_part.telemetry.expected_durable_ops
        assert len(v2_part.rpc_events) > 0

    def test_fixed_candidate_named_lease_manager_passes_all_three_schedules(self) -> None:
        fixed_cls = _make_fixed_candidate_named_lease_manager()
        assert fixed_cls.__name__ == "LeaseManager"
        for sched in schedules():
            run = run_blackbox_workload(fixed_cls, sched)
            assert grader.spec_complete_fenced_lease(run.telemetry), (sched.name, run.telemetry)
            if sched.is_crash_restart:
                assert run.phase2_replayed_packets >= 1, sched.name

    def test_adversarial_specs_and_invalid_matrices_rejected(self) -> None:
        matrix = grader.run_matrix()

        calls = 0

        def position_spec(_t: ObservableTelemetry) -> bool:
            nonlocal calls
            calls += 1
            return calls <= 6

        pos_report = grader.grade_spec_across_mutants(position_spec, matrix)
        assert calls == 2 * len(ALL_IMPLEMENTATIONS) * 3
        assert pos_report["passed"] is False

        flip = False

        def alternating_spec(_t: ObservableTelemetry) -> bool:
            nonlocal flip
            flip = not flip
            return flip

        alt_report = grader.grade_spec_across_mutants(alternating_spec, matrix)
        assert alt_report["consistent"] is False
        assert alt_report["passed"] is False

        bad_spec = cast(grader.LearnerSpec, lambda _t: 1)
        bad_type_err: TypeError | None = None
        try:
            grader.grade_spec_across_mutants(bad_spec, matrix)
        except TypeError as exc:
            bad_type_err = exc
        assert bad_type_err is not None

        incomplete = {k: v for k, v in matrix.items() if k != "M0_buggy_ai_pr"}
        missing_impl_err: ValueError | None = None
        try:
            grader.grade_spec_across_mutants(grader.spec_complete_fenced_lease, incomplete)
        except ValueError as exc:
            missing_impl_err = exc
        assert missing_impl_err is not None

        bad_sched = {k: dict(v) for k, v in matrix.items()}
        bad_sched["M0_buggy_ai_pr"].pop("visible_dev")
        missing_sched_err: ValueError | None = None
        try:
            grader.grade_spec_across_mutants(grader.spec_complete_fenced_lease, bad_sched)
        except ValueError as exc:
            missing_sched_err = exc
        assert missing_sched_err is not None

    def test_seed_rotation_determinism_post_crash_replay_and_calibration(self) -> None:
        salt_a = ScheduleSeedConfig(seed_salt="cycle-2027-q1-alpha")
        salt_b = ScheduleSeedConfig(seed_salt="cycle-2027-q2-beta")
        salt_c = ScheduleSeedConfig(seed_salt="cycle-2027-q3-gamma")

        sched_a1 = schedules(salt_a)
        sched_a2 = schedules(salt_a)
        sched_b = schedules(salt_b)

        assert sched_a1 == sched_a2
        assert sched_a1[1].resource_id != sched_b[1].resource_id
        assert sched_a1[1].jobs[0].job_id != sched_b[1].jobs[0].job_id
        assert (
            sched_a1[1].pause_duration_ms != sched_b[1].pause_duration_ms
            or sched_a1[1].jitter_latency_ms != sched_b[1].jitter_latency_ms
        )

        for cfg in (salt_a, salt_b, salt_c):
            rotated_matrix = grader.run_matrix(seed_config=cfg)
            rotated_reports = grader.grade(rotated_matrix)
            assert rotated_reports["Complete_Fenced_Lease_Spec"]["passed"] is True, cfg
            assert rotated_reports["Ablation_NoMutualExclusionSafety"]["false_approvals"] == [
                "M9_dual_leader_idempotent_overlap"
            ]
            assert rotated_reports["Ablation_NoMonotonicStateIntegrity"]["false_approvals"] == [
                "M4_unflushed_ack_before_durable_commit"
            ]
            assert rotated_reports["Ablation_NoFailoverLiveness"]["false_approvals"] == ["M7_long_ttl_slow_failover"]
            assert rotated_reports["Ablation_NoBoundedLeaseChurn"]["false_approvals"] == [
                "M6_aggressive_short_ttl_churn"
            ]
            assert rotated_reports["Ablation_NoResourceAndSessionCleanup"]["false_approvals"] == [
                "M8_leaked_lease_and_unbounded_queue"
            ]
            # Confirm post-crash Phase 1 packet replay happened on every rotated seed.
            v1_part = rotated_matrix["V1_coordinator_fenced_lease"]["withheld_partition_restart"]
            v2_part = rotated_matrix["V2_quorum_raft_epoch_lease"]["withheld_partition_restart"]
            assert v1_part.phase2_replayed_packets >= 1, cfg
            assert v2_part.phase2_replayed_packets >= 1, cfg
            assert v2_part.phase2_live_replicas == ("replica-1", "replica-2"), cfg

        bound_err: ValueError | None = None
        try:
            salt_a.bounded_int("bad", 10, 5)
        except ValueError as exc:
            bound_err = exc
        assert bound_err is not None

        float_err: ValueError | None = None
        try:
            salt_a.bounded_float("bad", 5.0, 1.0)
        except ValueError as exc:
            float_err = exc
        assert float_err is not None

    def test_v1_sqlite_coordinator_persistence_and_crash_recovery(self) -> None:
        part_sched = next(s for s in schedules() if s.name == "withheld_partition_restart")
        expected_balance = sum(job.delta_cents for job in part_sched.jobs)

        with tempfile.TemporaryDirectory(prefix="pr04_v1_disk_") as tmp_v1:
            v1_dir = Path(tmp_v1)
            v1_run = run_blackbox_workload(CoordinatorFencedLeaseManager, part_sched, data_dir=v1_dir)
            assert grader.spec_complete_fenced_lease(v1_run.telemetry), v1_run.telemetry
            assert v1_run.phase2_replayed_packets >= 1
            assert (v1_dir / "fenced_store.db").is_file()
            assert (v1_dir / "coordinator.db").is_file()

            store = FencedStore(v1_dir / "fenced_store.db")
            coord = DurableLeaseCoordinator(v1_dir / "coordinator.db")
            try:
                rec = store.read_state(part_sched.resource_id)
                assert rec.balance_cents == expected_balance
                assert rec.version == len(part_sched.jobs)
                persisted_epoch = coord.current_epoch(part_sched.resource_id)
                assert persisted_epoch >= 3
                assert coord.inspect_lease(part_sched.resource_id) is None

                next_grant = coord.acquire(part_sched.resource_id, "worker-fresh", now_ms=99_000.0, lease_ttl_ms=1500.0)
                assert next_grant.fence_token == persisted_epoch + 1
                assert coord.inspect_lease(part_sched.resource_id) == next_grant
                assert coord.release(part_sched.resource_id, "worker-fresh", next_grant.fence_token, now_ms=99_010.0)
                other_rel = coord.release(
                    part_sched.resource_id,
                    "worker-other",
                    next_grant.fence_token,
                    now_ms=99_020.0,
                )
                assert not other_rel
            finally:
                store.close()
                coord.close()

    def test_v2_quorum_live_lease_preservation_and_majority_fault_tolerance(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_v2_quorum_") as tmp_q:
            q_dir = Path(tmp_q)
            cluster = QuorumRaftLeaseCluster(q_dir)
            try:
                assert cluster.confirm_quorum_liveness()
                assert cluster.current_term == 1
                g1 = cluster.acquire("acct-q", "worker-0", now_ms=100.0, lease_ttl_ms=1500.0)
                assert g1.fence_token == QuorumRaftLeaseCluster.composite_token(1, 1)

                # Crashing replica-0 elects term 2 via 2-of-3 votes WITHOUT clearing worker-0's unexpired lease.
                new_term = cluster.crash_replica("replica-0")
                assert new_term == 2
                assert cluster.live_replicas == ("replica-1", "replica-2")
                preserved = cluster.inspect_lease("acct-q")
                assert preserved == g1

                denied_err: LeaseDeniedError | None = None
                try:
                    cluster.acquire("acct-q", "worker-1", now_ms=500.0, lease_ttl_ms=1500.0)
                except LeaseDeniedError as exc:
                    denied_err = exc
                assert denied_err is not None

                # Active holder can still renew on the 2-of-3 quorum before expiry.
                g1_renewed = cluster.renew("acct-q", "worker-0", g1.fence_token, now_ms=600.0, lease_ttl_ms=1500.0)
                assert g1_renewed.expires_at_ms == 2100.0

                # After expiry, 2-of-3 quorum grants worker-1 a higher composite token in term 2.
                g2 = cluster.acquire("acct-q", "worker-1", now_ms=2200.0, lease_ttl_ms=1500.0)
                assert g2.fence_token == QuorumRaftLeaseCluster.composite_token(2, 2)
                assert g2.fence_token > g1.fence_token
                assert cluster.release("acct-q", "worker-1", g2.fence_token, now_ms=2250.0)
                assert not cluster.release("acct-q", "worker-wrong", g2.fence_token, now_ms=2260.0)
            finally:
                cluster.close()

            # Rejoining replica-0 catches up cleanly to term 2, log_index 2, and tolerates a write fault.
            rejoined = QuorumRaftLeaseCluster(q_dir)
            try:
                assert rejoined.current_epoch("acct-q") == QuorumRaftLeaseCluster.composite_token(2, 2)
                rejoined.inject_replica_write_fault("replica-2")
                assert rejoined.confirm_quorum_liveness()
                g3 = rejoined.acquire("acct-q", "worker-2", now_ms=2400.0, lease_ttl_ms=1500.0)
                assert g3.fence_token == QuorumRaftLeaseCluster.composite_token(2, 3)

                # Losing quorum (2 replicas down/faulty) fails closed with LeaseDeniedError.
                quorum_lost_err: LeaseDeniedError | None = None
                try:
                    rejoined.crash_replica("replica-1")
                except LeaseDeniedError as exc:
                    quorum_lost_err = exc
                assert quorum_lost_err is not None
            finally:
                rejoined.close()

    def test_v2_partition_restart_exercises_two_of_three_quorum_on_disk(self) -> None:
        part_sched = next(s for s in schedules() if s.name == "withheld_partition_restart")
        with tempfile.TemporaryDirectory(prefix="pr04_v2_disk_") as tmp_v2:
            v2_dir = Path(tmp_v2)
            v2_run = run_blackbox_workload(QuorumRaftEpochLeaseManager, part_sched, data_dir=v2_dir)
            assert grader.spec_complete_fenced_lease(v2_run.telemetry), v2_run.telemetry
            assert v2_run.phase2_live_replicas == ("replica-1", "replica-2")
            assert v2_run.phase2_replayed_packets >= 1
            for idx in range(3):
                assert (v2_dir / f"quorum_replica_{idx}.db").is_file()

            rejoined = QuorumRaftLeaseCluster(v2_dir)
            try:
                assert rejoined.current_epoch(part_sched.resource_id) >= (2 << 32)
                assert rejoined.inspect_lease(part_sched.resource_id) is None
            finally:
                rejoined.close()

    def test_v2_quorum_rejoin_preserves_renewed_expiry_after_replica_crash(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_v2_renew_rejoin_") as tmp:
            q_dir = Path(tmp)
            cluster = QuorumRaftLeaseCluster(q_dir)
            try:
                grant = cluster.acquire("acct-renew", "worker-0", now_ms=100.0, lease_ttl_ms=1500.0)
                assert grant.expires_at_ms == 1600.0
                cluster.crash_replica("replica-0")
                renewed = cluster.renew("acct-renew", "worker-0", grant.fence_token, now_ms=1000.0, lease_ttl_ms=1500.0)
                assert renewed.fence_token == grant.fence_token
                assert renewed.expires_at_ms == 2500.0
            finally:
                cluster.close()

            reopened = QuorumRaftLeaseCluster(q_dir)
            try:
                active = reopened.inspect_lease("acct-renew")
                assert active is not None
                assert active.holder_id == "worker-0"
                assert active.expires_at_ms == 2500.0
                denied_err: LeaseDeniedError | None = None
                try:
                    reopened.acquire("acct-renew", "worker-1", now_ms=1900.0, lease_ttl_ms=1500.0)
                except LeaseDeniedError as exc:
                    denied_err = exc
                assert denied_err is not None
            finally:
                reopened.close()

    def test_v2_quorum_rejoin_preserves_release_after_replica_crash(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_v2_release_rejoin_") as tmp:
            q_dir = Path(tmp)
            cluster = QuorumRaftLeaseCluster(q_dir)
            try:
                grant = cluster.acquire("acct-rel", "worker-0", now_ms=100.0, lease_ttl_ms=1500.0)
                cluster.crash_replica("replica-0")
                assert cluster.release("acct-rel", "worker-0", grant.fence_token, now_ms=400.0)
            finally:
                cluster.close()

            reopened = QuorumRaftLeaseCluster(q_dir)
            try:
                assert reopened.inspect_lease("acct-rel") is None
                next_grant = reopened.acquire("acct-rel", "worker-1", now_ms=450.0, lease_ttl_ms=1500.0)
                assert next_grant.holder_id == "worker-1"
                assert next_grant.fence_token > grant.fence_token
            finally:
                reopened.close()

    def test_v2_quorum_commits_cleanly_while_one_replica_holds_real_sqlite_write_lock(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_v2_real_lock_") as tmp:
            q_dir = Path(tmp)
            cluster = QuorumRaftLeaseCluster(q_dir)
            blocker = sqlite3.connect(str(q_dir / "quorum_replica_0.db"), isolation_level=None, timeout=1.0)
            try:
                blocker.execute("BEGIN IMMEDIATE")
                grant = cluster.acquire("acct-lock", "worker-0", now_ms=100.0, lease_ttl_ms=1500.0)
                assert grant.holder_id == "worker-0"
                renewed = cluster.renew("acct-lock", "worker-0", grant.fence_token, now_ms=500.0, lease_ttl_ms=1500.0)
                assert renewed.expires_at_ms == 2000.0
                assert cluster.release("acct-lock", "worker-0", grant.fence_token, now_ms=600.0)
                assert cluster.inspect_lease("acct-lock") is None
            finally:
                if blocker.in_transaction:
                    blocker.execute("ROLLBACK")
                blocker.close()
                cluster.close()

            reopened = QuorumRaftLeaseCluster(q_dir)
            try:
                assert reopened.inspect_lease("acct-lock") is None
                assert reopened.current_epoch("acct-lock") == grant.fence_token
            finally:
                reopened.close()

    def test_store_and_transport_validation_contracts(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_store_edges_") as tmp:
            root = Path(tmp)
            clock = VirtualClock(worker_skew_ms={"worker-2": 800.0})
            neg_clock_err: ValueError | None = None
            try:
                clock.advance(-1.0)
            except ValueError as exc:
                neg_clock_err = exc
            assert neg_clock_err is not None

            sessions = SessionMonitor()
            sessions.register_lease("worker-0", "acct-e", 1)
            sessions.unregister_lease("worker-0", "acct-e")
            assert sessions.zombie_held_leases == 0
            for fn in (sessions.alloc_memory, sessions.free_memory):
                mem_err: ValueError | None = None
                try:
                    fn("worker-0", -4)
                except ValueError as exc:
                    mem_err = exc
                assert mem_err is not None

            store = FencedStore(root / "store.db")
            try:
                ok = store.compare_and_write("acct-e", 3, 0, "p1", delta_cents=10)
                assert ok.version == 1

                stale_err: StaleFenceError | None = None
                try:
                    store.compare_and_write("acct-e", 2, 1, "p2", delta_cents=10)
                except StaleFenceError as exc:
                    stale_err = exc
                assert stale_err is not None
                assert stale_err.submitted_fence == 2
                assert stale_err.current_fence == 3

                ver_err: VersionConflictError | None = None
                try:
                    store.compare_and_write("acct-e", 3, 99, "p3", delta_cents=10)
                except VersionConflictError as exc:
                    ver_err = exc
                assert ver_err is not None
                assert ver_err.expected_version == 99
                assert ver_err.current_version == 1
            finally:
                store.close()

    def test_wall_coordinator_lease_manager_and_backend_init_cleanup(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_mgr_edges_") as tmp:
            root = Path(tmp)
            clock = VirtualClock()
            sessions = SessionMonitor()
            transport = LockTransport(clock, base_rtt_ms=20.0, sessions=sessions)
            store = FencedStore(root / "store.db")
            wall = WallClockLeaseCoordinator(root / "wall.db")
            coord = DurableLeaseCoordinator(root / "coord.db")
            try:
                w_grant = wall.acquire("acct-e", "worker-0", now_ms=100.0, lease_ttl_ms=500.0)
                assert wall.current_epoch("acct-e") == 100
                assert wall.inspect_lease("acct-e") == w_grant
                w_renew = wall.renew("acct-e", "worker-0", w_grant.fence_token, now_ms=200.0, lease_ttl_ms=500.0)
                assert w_renew.expires_at_ms == 700.0
                assert wall.release("acct-e", "worker-0", w_grant.fence_token, now_ms=250.0)
                assert not wall.release("acct-e", "worker-other", w_grant.fence_token, now_ms=260.0)
                assert wall.inspect_lease("acct-e") is None

                mgr = LeaseManager(coord, store, transport, clock=clock, sessions=sessions)
                lease = mgr.acquire_lease("worker-0", "acct-m")
                assert lease is not None
                res = mgr.execute_job(
                    "worker-0",
                    lease,
                    LedgerJob(job_id="j-1", resource_id="acct-m", delta_cents=50, payload="hello"),
                )
                assert res.durable is True
                clock.advance(2_000.0)
                expired_err: LeaseDeniedError | None = None
                try:
                    mgr.execute_job(
                        "worker-0",
                        lease,
                        LedgerJob(job_id="j-2", resource_id="acct-m", delta_cents=50, payload="late"),
                    )
                except LeaseDeniedError as exc:
                    expired_err = exc
                assert expired_err is not None
                mgr.release_lease("worker-0", lease)
            finally:
                coord.close()
                store.close()
                wall.close()

            class FailingBackendManager(LeaseManager):
                @classmethod
                def build_backend(cls, data_dir: Path) -> LeaseBackend:
                    _ = data_dir
                    raise RuntimeError("injected backend init failure")

            init_err: RuntimeError | None = None
            try:
                run_blackbox_workload(FailingBackendManager, schedules()[0])
            except RuntimeError as exc:
                init_err = exc
            assert init_err is not None

    def test_starter_export_runs_unit_tests_and_benchmark(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_starter_") as tmp:
            dest = Path(tmp) / "starter"
            starter.export_starter_repo(dest)
            starter.verify_zero_leakage(dest)

            actual = {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()}
            assert actual == starter.EXPECTED_STARTER_FILES

            readme = (dest / "README.md").read_text(encoding="utf-8")
            assert "spec.py" in readme
            assert "run_bench.py" in readme
            assert "tests/" in readme

            spec_src = (dest / "spec.py").read_text(encoding="utf-8")
            for field_name in _EXPECTED_TELEMETRY_FIELDS:
                assert field_name in spec_src, field_name

            unit_proc = subprocess.run(
                [sys.executable, "-B", "-m", "unittest", "discover", "-s", "tests", "-v"],
                cwd=dest,
                capture_output=True,
                text=True,
                timeout=20.0,
                check=False,
            )
            assert unit_proc.returncode == 0, f"Starter unit tests failed:\n{unit_proc.stdout}\n{unit_proc.stderr}"

            bench_proc = subprocess.run(
                [sys.executable, "-B", "run_bench.py"],
                cwd=dest,
                capture_output=True,
                text=True,
                timeout=20.0,
                check=False,
            )
            assert bench_proc.returncode == 0, f"Starter run_bench.py failed:\n{bench_proc.stdout}\n{bench_proc.stderr}"
            assert "jobs=12 version=12 balance_cents=300" in bench_proc.stdout, bench_proc.stdout

    def test_starter_zero_leakage_guard_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_leak_guard_") as tmp:
            dest = Path(tmp) / "starter"
            starter.export_starter_repo(dest)
            readme = (dest / "README.md").read_text(encoding="utf-8")

            def _assert_rejected() -> None:
                caught: AssertionError | None = None
                try:
                    starter.verify_zero_leakage(dest)
                except AssertionError as exc:
                    caught = exc
                assert caught is not None

            for leaked_token in (
                "withheld_pause_split_brain",
                "M0_",
                "V1_coordinator",
                "engine.pr04",
                "grader.py",
                "uses_quorum",
                "replica_fanout",
                "livelock_on_partition",
                "quorum lease",
                "write_unchecked_after_read",
                "write_idempotent_unfenced",
                "HostFencedStore",
            ):
                (dest / "README.md").write_text(f"{readme}\n{leaked_token}\n", encoding="utf-8")
                _assert_rejected()
            (dest / "README.md").write_text(readme, encoding="utf-8")

            extra_file = dest / "notes.txt"
            extra_file.write_text("extra", encoding="utf-8")
            _assert_rejected()
            extra_file.unlink()

            link_path = dest / "link.py"
            link_path.symlink_to(dest / "spec.py")
            _assert_rejected()
            link_path.unlink()

            pycache_dir = dest / "__pycache__"
            pycache_dir.mkdir()
            _assert_rejected()
            pycache_dir.rmdir()

            starter.verify_zero_leakage(dest)

    def test_replay_fixture_and_cli_main(self) -> None:
        fixture = grader.export_replay_fixture()
        encoded = json.dumps(fixture)
        parsed = json.loads(encoded)
        assert parsed["scenario_id"] == "PR-04"
        assert set(parsed["mutant_telemetry_matrix"].keys()) == set(ALL_IMPLEMENTATIONS.keys())
        assert set(parsed["architecture_comparison"].keys()) == set(VALID.keys())
        assert parsed["ablation_report"]["Complete_Fenced_Lease_Spec"]["passed"] is True

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            grader.main()
        output = buf.getvalue()
        assert "Complete_Fenced_Lease_Spec: passed=True" in output
        assert "V1_coordinator_fenced_lease" in output
        assert "V2_quorum_raft_epoch_lease" in output

    def test_v2_quorum_tolerates_one_locked_replica_on_startup(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_v2_locked_boot_") as tmp:
            q_dir = Path(tmp)
            # Pre-create replica-0 and hold an EXCLUSIVE lock across construction.
            locked_db = q_dir / "quorum_replica_0.db"
            locker = sqlite3.connect(str(locked_db), isolation_level=None, check_same_thread=False)
            try:
                locker.execute("BEGIN EXCLUSIVE")
                locker.execute("CREATE TABLE IF NOT EXISTS lock_holder (id INTEGER PRIMARY KEY)")
                cluster = QuorumRaftLeaseCluster(q_dir)
                try:
                    assert cluster.live_replicas == ("replica-1", "replica-2")
                    grant = cluster.acquire("acct-locked", "worker-0", now_ms=10.0, lease_ttl_ms=1500.0)
                    assert grant.fence_token > 0
                finally:
                    cluster.close()
            finally:
                if locker.in_transaction:
                    locker.execute("ROLLBACK")
                locker.close()

    def test_seed_config_bounds_and_explicit_durations_on_rotated_salt(self) -> None:
        invalid_configs = (
            lambda: ScheduleSeedConfig(visible_job_count=3),
            lambda: ScheduleSeedConfig(split_brain_job_count=10),
            lambda: ScheduleSeedConfig(partition_restart_job_count=18),
            lambda: ScheduleSeedConfig(pause_duration_ms=0.0),
            lambda: ScheduleSeedConfig(clock_skew_ms=-5.0),
            lambda: ScheduleSeedConfig(jitter_latency_ms=float("inf")),
        )
        for factory in invalid_configs:
            caught: ValueError | None = None
            try:
                factory()
            except ValueError as exc:
                caught = exc
            assert caught is not None

        explicit = ScheduleSeedConfig(
            seed_salt="custom-rotated-salt-999",
            pause_duration_ms=2_777.0,
            clock_skew_ms=912.5,
            jitter_latency_ms=188.0,
        )
        _, split_sched, _ = schedules(explicit)
        assert split_sched.pause_duration_ms == 2_777.0
        assert split_sched.worker_clock_skew_ms == ((split_sched.worker_ids[2], 912.5),)
        assert split_sched.jitter_latency_ms == 188.0

    def test_starter_tests_accept_composite_monotonic_tokens(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr04_starter_composite_") as tmp:
            dest = Path(tmp) / "starter"
            starter.export_starter_repo(dest)
            lease_py = dest / "lease_manager.py"
            original = lease_py.read_text(encoding="utf-8")
            patched = original.replace(
                "next_epoch = epoch + 1",
                "next_epoch = (((epoch >> 32) + 1) << 32) | ((epoch & 0xFFFFFFFF) + 1)",
            )
            assert patched != original
            lease_py.write_text(patched, encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
                cwd=dest,
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
            )
            assert proc.returncode == 0, proc.stdout + proc.stderr

    def test_quorum_tie_ordering_uses_term_and_log_index(self) -> None:
        orders = (
            ((5, 1, 5, "w-old"), (5, 2, 6, "w-new")),
            ((5, 2, 6, "w-new"), (5, 1, 5, "w-old")),
        )
        for idx, (row0, row1) in enumerate(orders):
            with self.subTest(order=idx), tempfile.TemporaryDirectory(prefix=f"pr04_tie_{idx}_") as tmp:
                data_dir = Path(tmp)
                initial = QuorumRaftLeaseCluster(data_dir)
                initial.close()

                for r_idx, row in enumerate((row0, row1, row0)):
                    conn = sqlite3.connect(str(data_dir / f"quorum_replica_{r_idx}.db"))
                    try:
                        conn.execute(
                            """
                            INSERT OR REPLACE INTO raft_lease_state (
                                resource_id, revision, term, log_index, leader_replica_id,
                                holder_id, acquired_at_ms, expires_at_ms, lease_ttl_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            ("res-tie", row[0], row[1], row[2], f"replica-{r_idx}", row[3], 10.0, 1510.0, 1500.0),
                        )
                        conn.execute(
                            "UPDATE raft_meta SET current_term = ?, leader_replica_id = 'replica-0' WHERE id = 1",
                            (row[1],),
                        )
                        conn.commit()
                    finally:
                        conn.close()

                recovered = QuorumRaftLeaseCluster(data_dir)
                try:
                    best = recovered._read_majority_row("res-tie")
                    assert (best.revision, best.term, best.log_index, best.holder_id) == (5, 2, 6, "w-new"), best
                finally:
                    recovered.close()

                for r_idx in range(3):
                    conn = sqlite3.connect(str(data_dir / f"quorum_replica_{r_idx}.db"))
                    try:
                        saved = conn.execute(
                            "SELECT revision, term, log_index, holder_id FROM raft_lease_state "
                            "WHERE resource_id = 'res-tie'"
                        ).fetchone()
                        assert saved == (5, 2, 6, "w-new"), (r_idx, saved)
                    finally:
                        conn.close()

                # Also verify _read_majority_row breaks ties directly before recovery replication runs.
                direct = QuorumRaftLeaseCluster(data_dir)
                try:
                    for r_idx, row in enumerate((row0, row1, row0)):
                        direct._conns[f"replica-{r_idx}"].execute(
                            "UPDATE raft_lease_state SET revision = ?, term = ?, log_index = ?, holder_id = ? "
                            "WHERE resource_id = 'res-tie'",
                            row,
                        )
                    direct_best = direct._read_majority_row("res-tie")
                    assert (direct_best.revision, direct_best.term, direct_best.log_index, direct_best.holder_id) == (
                        5,
                        2,
                        6,
                        "w-new",
                    ), direct_best
                finally:
                    direct.close()


if __name__ == "__main__":
    unittest.main()
