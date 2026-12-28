"""Comprehensive tests for PR-05 multi-tenant webhook dispatcher."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import random
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Generator
from dataclasses import fields
from pathlib import Path
from typing import cast

from engine.pr05_tenant_webhook_dispatcher.dispatcher import WebhookDispatcher
from engine.pr05_tenant_webhook_dispatcher.endpoint_client import (
    DeliveryRequest,
    EndpointClient,
    EndpointOutcome,
)
from engine.pr05_tenant_webhook_dispatcher.grader import (
    ABLATION_TARGETS,
    LearnerSpec,
    check_call_counting,
    grade,
    grade_spec_across_mutants,
    invariants,
    main,
    run_matrix,
    spec_complete_webhook_dispatcher,
    without,
)
from engine.pr05_tenant_webhook_dispatcher.implementations import (
    ALL_IMPLEMENTATIONS,
    DEFECTIVE,
    VALID,
    DrrCircuitBreakerDispatcher,
    MemoryOnlyQueueCrashLossDispatcher,
    TokenBucketAimdDispatcher,
)
from engine.pr05_tenant_webhook_dispatcher.queue_store import QueueStore, WebhookEvent
from engine.pr05_tenant_webhook_dispatcher.starter import (
    EXPECTED_STARTER_FILES,
    FORBIDDEN_LEAKAGE_TOKENS,
    export_starter_repo,
    verify_zero_leakage,
)
from engine.pr05_tenant_webhook_dispatcher.workload import (
    DEFAULT_SEED_CONFIG,
    ObservableTelemetry,
    Schedule,
    ScheduledEvent,
    ScheduleSeedConfig,
    SubscriptionSpec,
    audit_sqlite_queue_db,
    derive_seed_config,
    run_blackbox_workload,
    schedules,
)

_EXPECTED_TELEMETRY_FIELDS: tuple[str, ...] = (
    "schedule_name",
    "is_crash_restart",
    "healthy_tenant_expected",
    "healthy_tenant_delivered",
    "healthy_tenant_delivery_p99_ms",
    "missing_healthy_deliveries",
    "duplicate_unkeyed_deliveries",
    "post_cancel_deliveries",
    "failing_endpoint_max_attempts_per_event",
    "failing_endpoint_peak_rps",
    "expected_dlq_count",
    "dlq_terminal_count",
    "peak_in_memory_events",
    "peak_active_workers",
    "leaked_workers",
    "lost_accepted_events",
    "corrupted_dlq_records",
)


@contextlib.contextmanager
def _expect_raises[E: BaseException](exc_type: type[E]) -> Generator[None]:
    try:
        yield
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised")


def _drain(dispatcher: WebhookDispatcher, client: EndpointClient, *, max_steps: int = 200) -> None:
    for _ in range(max_steps):
        dispatcher.step()
        if not dispatcher.has_pending_work():
            return
        wakeup = dispatcher.next_wakeup_ms()
        if wakeup is None:
            return
        if wakeup > client.now_ms:
            client.advance_to(wakeup)
    raise AssertionError("Dispatcher did not drain within step limit")


class Pr05WebhookDispatcherTests(unittest.TestCase):
    def test_observable_telemetry_schema_is_exact_and_label_free(self) -> None:
        actual = tuple(f.name for f in fields(ObservableTelemetry))
        assert actual == _EXPECTED_TELEMETRY_FIELDS
        assert len(actual) == 17
        for forbidden in ("impl_name", "expected_safe", "mutant", "implementation"):
            assert forbidden not in actual

    def test_full_calibration_and_all_five_ablations(self) -> None:
        matrix = run_matrix()
        assert set(matrix.keys()) == set(ALL_IMPLEMENTATIONS.keys())
        assert len(VALID) == 2
        assert len(DEFECTIVE) == 9

        for name, runs in matrix.items():
            assert spec_complete_webhook_dispatcher(runs["visible_dev"].telemetry), f"{name} failed visible_dev"

        for valid_name in ("V1_drr_circuit_breaker", "V2_token_bucket_aimd_queues"):
            for sched_name, run in matrix[valid_name].items():
                assert spec_complete_webhook_dispatcher(run.telemetry), f"{valid_name} failed {sched_name}"
                assert run.telemetry.corrupted_dlq_records == 0
                assert run.telemetry.lost_accepted_events == 0
                assert len(run.attempts) > 0
                assert len(run.dlq_records) == run.telemetry.expected_dlq_count
                assert isinstance(run.status_counts, dict)

        expected_mutant_failures: dict[str, set[str]] = {
            "M1_global_fifo_fair_retry": {"HealthyTenantLatencyIsolation"},
            "M2_fresh_idempotency_key_on_retry": {"DeliveryIntegrityAndIdempotency"},
            "M3_cancel_ignored_for_retry_queue": {"DeliveryIntegrityAndIdempotency"},
            "M4_no_backoff_retry_storm": {"BackpressureAndRetryDiscipline"},
            "M5_infinite_retry_no_dlq": {"BackpressureAndRetryDiscipline"},
            "M6_unbounded_ram_buffer_all_events": {"BoundedQueueMemoryAndWorkers"},
            "M7_leaked_worker_slot_on_timeout": {"BoundedQueueMemoryAndWorkers"},
            "M8_memory_only_queue_crash_loss": {"CrashRecoveryCompleteness"},
        }
        for mutant_name, expected_invs in expected_mutant_failures.items():
            failed_invs = {
                inv for run in matrix[mutant_name].values() for inv, ok in invariants(run.telemetry).items() if not ok
            }
            assert failed_invs == expected_invs, f"Unexpected failures for {mutant_name}"

        reports = grade(matrix)
        assert len(reports) == 6
        for check_name, expected_false in ABLATION_TARGETS.items():
            rep = reports["Ablation_No" + check_name]
            assert not rep["passed"]
            assert rep["consistent"]
            assert rep["false_approvals"] == expected_false
            assert rep["false_rejections"] == []
            assert rep["valid_accepted"] == 2
            assert rep["defects_total"] == 9

        complete = reports["Complete_Webhook_Dispatcher_Spec"]
        assert complete["passed"]
        assert complete["consistent"]
        assert complete["defects_caught"] == 9
        assert complete["valid_accepted"] == 2
        assert complete["false_approvals"] == []
        assert complete["false_rejections"] == []

    def test_anti_gaming_checks_and_input_validation(self) -> None:
        matrix = run_matrix()
        check_call_counting(matrix)

        seen_calls = 0

        def _position_spec(_t: ObservableTelemetry) -> bool:
            nonlocal seen_calls
            seen_calls += 1
            return seen_calls > 27

        pos_rep = grade_spec_across_mutants(_position_spec, matrix, rng=random.Random(17))
        assert not pos_rep["passed"]
        assert seen_calls == 66

        toggle = True

        def _alt_spec(_t: ObservableTelemetry) -> bool:
            nonlocal toggle
            toggle = not toggle
            return toggle

        alt_rep = grade_spec_across_mutants(_alt_spec, matrix, rng=random.Random(29))
        assert not alt_rep["consistent"]
        assert not alt_rep["passed"]

        non_bool_spec = cast(LearnerSpec, lambda _t: 1)
        with _expect_raises(TypeError):
            grade_spec_across_mutants(non_bool_spec, matrix, rng=random.Random(7))

        incomplete = {k: v for k, v in matrix.items() if k != "M8_memory_only_queue_crash_loss"}
        with _expect_raises(ValueError):
            grade_spec_across_mutants(spec_complete_webhook_dispatcher, incomplete)

        bad_sched = dict(matrix)
        bad_sched["V1_drr_circuit_breaker"] = {"visible_dev": matrix["V1_drr_circuit_breaker"]["visible_dev"]}
        with _expect_raises(ValueError):
            grade_spec_across_mutants(spec_complete_webhook_dispatcher, bad_sched)

        no_crash = without("CrashRecoveryCompleteness")
        m8_crash_t = matrix["M8_memory_only_queue_crash_loss"]["withheld_cancel_crash_restart"].telemetry
        assert no_crash(m8_crash_t)
        assert not spec_complete_webhook_dispatcher(m8_crash_t)

    def test_seed_rotation_determinism_and_envelope_validation(self) -> None:
        cfg_a1 = derive_seed_config("cycle-2027-q1")
        cfg_a2 = derive_seed_config("cycle-2027-q1")
        cfg_b = derive_seed_config("cycle-2027-q2")
        assert cfg_a1 == cfg_a2
        assert cfg_a1.cycle_salt != cfg_b.cycle_salt

        sched_default = schedules(seed_config=DEFAULT_SEED_CONFIG)
        sched_a1 = schedules(seed_config=cfg_a1)
        sched_a2 = schedules(seed_config=cfg_a2)
        sched_b = schedules(seed_config=cfg_b)

        assert len(sched_default[0].events) == 16
        assert len(sched_default[1].events) == 460
        assert len(sched_default[2].events) == 80
        assert {s.role for s in sched_default[2].subscriptions} == {"healthy", "failing", "backfill", "cancel"}

        assert [e.event_id for e in sched_a1[1].events] == [e.event_id for e in sched_a2[1].events]
        assert [e.event_id for e in sched_a1[1].events] != [e.event_id for e in sched_b[1].events]
        run1 = run_blackbox_workload(DrrCircuitBreakerDispatcher, sched_a1[1])
        run2 = run_blackbox_workload(DrrCircuitBreakerDispatcher, sched_a2[1])
        assert run1.telemetry == run2.telemetry

        rotated_matrix = run_matrix(seed_config=cfg_b)
        rotated_reports = grade(rotated_matrix)
        assert rotated_reports["Complete_Webhook_Dispatcher_Spec"]["passed"]

        with _expect_raises(ValueError):
            ScheduleSeedConfig(cycle_salt="")
        with _expect_raises(ValueError):
            ScheduleSeedConfig(noisy_burst_count=50)
        with _expect_raises(ValueError):
            ScheduleSeedConfig(healthy_events_per_wave=17)
        with _expect_raises(ValueError):
            derive_seed_config("")

    def test_real_sqlite_wal_crash_recovery(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05_wal_test_") as tmp:
            db_path = Path(tmp) / "data" / "queue.db"
            client1 = EndpointClient(max_workers=16)
            client1.set_responder(
                "https://wal.hooks.local/ok",
                lambda _req, _n: EndpointOutcome(status_code=200, latency_ms=15.0),
            )

            store1 = QueueStore(db_path)
            try:
                raw_conn = sqlite3.connect(str(db_path))
                try:
                    mode_row = raw_conn.execute("PRAGMA journal_mode").fetchone()
                    assert mode_row is not None
                    assert str(mode_row[0]).lower() == "wal"
                finally:
                    raw_conn.close()

                disp1 = DrrCircuitBreakerDispatcher(store1, client1)
                sub_ok = disp1.register_subscription("sub-ok", "tenant-ok", "https://wal.hooks.local/ok")
                assert not sub_ok.canceled
                assert sub_ok.canceled_at_ms is None

                ev_inflight = WebhookEvent(
                    event_id="wal-evt-inflight",
                    tenant_id="tenant-ok",
                    subscription_id="sub-ok",
                    endpoint_url="https://wal.hooks.local/ok",
                    payload_json=json.dumps({"n": 1}),
                    enqueue_ms=0.0,
                )
                stored = store1.enqueue_event(ev_inflight)
                assert stored.seq > 0
                assert stored.status == "pending"
                assert store1.mark_inflight(ev_inflight.event_id, now_ms=0.0)

                ev_queued = WebhookEvent(
                    event_id="wal-evt-queued",
                    tenant_id="tenant-ok",
                    subscription_id="sub-ok",
                    endpoint_url="https://wal.hooks.local/ok",
                    payload_json=json.dumps({"n": 2}),
                    enqueue_ms=5.0,
                )
                assert disp1.enqueue(ev_queued)
            finally:
                store1.close()

            client2 = EndpointClient(
                max_workers=16,
                start_ms=100.0,
                responders={
                    "https://wal.hooks.local/ok": lambda _req, _n: EndpointOutcome(status_code=200, latency_ms=15.0)
                },
            )
            with QueueStore(db_path) as store2:
                disp2 = TokenBucketAimdDispatcher(store2, client2)
                _drain(disp2, client2)
                disp2.shutdown()
                counts = store2.count_by_status()
                assert counts.get("delivered") == 2

            logs = client2.attempt_logs()
            assert {log.event_id for log in logs} == {"wal-evt-inflight", "wal-evt-queued"}
            for log in logs:
                assert log.delivery_id > 0
                assert log.tenant_id == "tenant-ok"
                assert log.idempotency_key == log.event_id
                expected_attempt = 2 if log.event_id == "wal-evt-inflight" else 1
                assert log.attempt == expected_attempt
                assert log.retry_after_ms is None
                assert log.accepted_by_endpoint
                assert not log.timed_out

    def test_persisted_but_undrained_after_restart_fails_crash_recovery(self) -> None:
        class _UndrainedAfterRestartDispatcher(DrrCircuitBreakerDispatcher):
            """Persists events on enqueue() but never loads pre-existing rows after restart."""

            def __init__(self, store: QueueStore, client: EndpointClient) -> None:
                super().__init__(store, client)
                self._created_after_restart = client.now_ms > 0.0
                self._own_event_ids: set[str] = set()

            def enqueue(self, event: WebhookEvent) -> bool:
                accepted = super().enqueue(event)
                if accepted:
                    self._own_event_ids.add(event.event_id)
                return accepted

            def _refill_tenant_buffers(self, now_ms: float) -> None:
                if not self._created_after_restart:
                    super()._refill_tenant_buffers(now_ms)
                    return
                for tenant_id in self.store.active_tenants():
                    self._ensure_tenant_tracked(tenant_id)
                    buf = self._tenant_buffers[tenant_id]
                    for ev in self.store.fetch_ready_for_tenant(tenant_id, now_ms, limit=16):
                        if ev.event_id in self._own_event_ids and ev.event_id not in self._buffered_ids:
                            buf.append(ev)
                            self._buffered_ids.add(ev.event_id)

        crash_schedule = next(s for s in schedules() if s.name == "withheld_cancel_crash_restart")
        run = run_blackbox_workload(_UndrainedAfterRestartDispatcher, crash_schedule)
        # Both the 32 queued backfill events and the 10 failing events (still at 3 real attempts
        # under the open circuit breaker when Phase 1 crashed) remain stranded in SQLite.
        assert (
            run.telemetry.lost_accepted_events
            == DEFAULT_SEED_CONFIG.crash_queued_backfill_count + DEFAULT_SEED_CONFIG.crash_failing_count
        )
        assert not invariants(run.telemetry)["CrashRecoveryCompleteness"]
        assert not spec_complete_webhook_dispatcher(run.telemetry)

    def test_corrupted_dlq_audit_detects_tampering(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05_dlq_audit_") as tmp:
            db_path = Path(tmp) / "data" / "queue.db"
            ev_dlq = WebhookEvent(
                event_id="wal-evt-dlq",
                tenant_id="tenant-down",
                subscription_id="sub-down",
                endpoint_url="https://wal.hooks.local/down",
                payload_json=json.dumps({"n": 3}),
                enqueue_ms=5.0,
            )
            with QueueStore(db_path) as store:
                store.register_subscription("sub-down", "tenant-down", "https://wal.hooks.local/down")
                store.enqueue_event(ev_dlq)
                store.mark_dlq(ev_dlq, attempts=4, last_status_code=503, reason="down", now_ms=50.0)
                dlq_list = store.list_dlq()
                assert len(dlq_list) == 1
                assert dlq_list[0].last_status_code == 503
                assert "dlq" in store.count_by_status()

            sched_map = {
                "wal-evt-dlq": ScheduledEvent(
                    event_id="wal-evt-dlq",
                    tenant_id="tenant-down",
                    subscription_id="sub-down",
                    endpoint_url="https://wal.hooks.local/down",
                    payload_json=json.dumps({"n": 3}),
                    enqueue_ms=5.0,
                    role="failing",
                )
            }
            _, _, _, clean_corrupted = audit_sqlite_queue_db(db_path, sched_map)
            assert clean_corrupted == 0

            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute("UPDATE dlq_records SET payload_json = '{broken' WHERE event_id = 'wal-evt-dlq'")
                conn.commit()
            finally:
                conn.close()
            _, _, _, broken_corrupted = audit_sqlite_queue_db(db_path, sched_map)
            assert broken_corrupted == 1

    def test_starter_export_zero_leakage_unit_tests_and_bench(self) -> None:
        assert len(FORBIDDEN_LEAKAGE_TOKENS) > 20
        with tempfile.TemporaryDirectory(prefix="pr05_starter_") as tmp:
            dest = Path(tmp) / "starter_repo"
            export_starter_repo(dest)
            verify_zero_leakage(dest)

            actual_files = {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()}
            assert actual_files == EXPECTED_STARTER_FILES

            spec_path = dest / "spec.py"
            spec_text = spec_path.read_text(encoding="utf-8")
            for field_name in _EXPECTED_TELEMETRY_FIELDS:
                assert field_name in spec_text
            mod_spec = importlib.util.spec_from_file_location("pr05_starter_spec_check", spec_path)
            assert mod_spec is not None
            assert mod_spec.loader is not None
            mod = importlib.util.module_from_spec(mod_spec)
            mod_spec.loader.exec_module(mod)
            with _expect_raises(NotImplementedError):
                mod.check(object())

            unit_proc = subprocess.run(
                [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
                cwd=dest,
                capture_output=True,
                text=True,
                check=False,
            )
            assert unit_proc.returncode == 0, unit_proc.stdout + unit_proc.stderr

            bench_proc = subprocess.run(
                [sys.executable, "run_bench.py"],
                cwd=dest,
                capture_output=True,
                text=True,
                check=False,
            )
            assert bench_proc.returncode == 0, bench_proc.stdout + bench_proc.stderr
            assert "delivered=16/16" in bench_proc.stdout
            assert "leaked_workers=0" in bench_proc.stdout

        with tempfile.TemporaryDirectory(prefix="pr05_leak_neg_") as tmp:
            dest = Path(tmp) / "starter_repo"
            export_starter_repo(dest)
            (dest / "README.md").write_text("Mentions withheld_noisy_neighbor_outage", encoding="utf-8")
            with _expect_raises(AssertionError):
                verify_zero_leakage(dest)

        with tempfile.TemporaryDirectory(prefix="pr05_extra_neg_") as tmp:
            dest = Path(tmp) / "starter_repo"
            export_starter_repo(dest)
            (dest / "extra.txt").write_text("unexpected", encoding="utf-8")
            with _expect_raises(AssertionError):
                verify_zero_leakage(dest)

        with tempfile.TemporaryDirectory(prefix="pr05_sym_neg_") as tmp:
            dest = Path(tmp) / "starter_repo"
            export_starter_repo(dest)
            (dest / "link.txt").symlink_to(dest / "README.md")
            with _expect_raises(AssertionError):
                verify_zero_leakage(dest)

    def test_endpoint_client_and_baseline_dispatcher_boundaries(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05_bounds_") as tmp:
            client = EndpointClient(max_workers=4)
            with _expect_raises(ValueError):
                client.advance_to(-1.0)
            client.advance_to(10.0)
            with _expect_raises(ValueError):
                client.advance_to(5.0)
            slot = client.acquire_worker()
            with _expect_raises(ValueError):
                client.submit_delivery(
                    slot,
                    DeliveryRequest(
                        event_id="e1",
                        tenant_id="t1",
                        subscription_id="s1",
                        endpoint_url="https://x.local/h",
                        payload_json="{}",
                        idempotency_key="e1",
                        attempt=1,
                        timeout_ms=0.0,
                    ),
                )
            client.release_worker(slot)
            with _expect_raises(KeyError):
                client.release_worker(slot)
            with QueueStore(Path(tmp) / "q.db") as store:
                disp = WebhookDispatcher(store, client)
                assert disp.max_attempts == 10
                assert disp.retry_delay_ms == 10.0
                sub = disp.register_subscription("s1", "t1", "https://x.local/h")
                assert sub.endpoint_url == "https://x.local/h"
                assert disp.cancel_subscription("s1")
                canceled_sub = store.get_subscription("s1")
                assert canceled_sub is not None
                assert canceled_sub.canceled
                assert canceled_sub.canceled_at_ms == 10.0

    def test_grader_cli_main_prints_calibration_summary(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            main()
        output = buf.getvalue()
        assert "PR-05 multi-tenant webhook dispatcher calibration matrix" in output
        assert "Complete_Webhook_Dispatcher_Spec passed=True" in output
        assert "Ablation_NoCrashRecoveryCompleteness passed=False" in output

    def test_open_breaker_preserves_retry_budget_on_transient_outage(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05_breaker_transient_") as tmp:
            db_path = Path(tmp) / "data" / "queue.db"
            url = "https://flaky.hooks.local/events"
            call_counts: dict[str, int] = {}

            def _responder(req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
                count = call_counts.get(req.event_id, 0) + 1
                call_counts[req.event_id] = count
                # Trip breaker with initial 503s, then recover so all events succeed with zero DLQ.
                if sum(call_counts.values()) <= 4:
                    return EndpointOutcome(status_code=503, latency_ms=10.0, error="brief_outage")
                return EndpointOutcome(status_code=200, latency_ms=10.0)

            client = EndpointClient(max_workers=16, responders={url: _responder})
            with QueueStore(db_path) as store:
                disp = DrrCircuitBreakerDispatcher(store, client)
                disp.register_subscription("sub-flaky", "tenant-flaky", url)
                for idx in range(25):
                    assert disp.enqueue(
                        WebhookEvent(
                            event_id=f"flaky-{idx:02d}",
                            tenant_id="tenant-flaky",
                            subscription_id="sub-flaky",
                            endpoint_url=url,
                            payload_json=json.dumps({"seq": idx}),
                            enqueue_ms=0.0,
                            idempotency_key=f"flaky-{idx:02d}",
                            next_attempt_ms=0.0,
                        )
                    )
                _drain(disp, client, max_steps=10_000)
                disp.shutdown()
                counts = store.count_by_status()
                assert counts.get("delivered") == 25, counts
                assert counts.get("dlq", 0) == 0, counts

        noisy = next(s for s in schedules() if s.name == "withheld_noisy_neighbor_outage")
        run = run_blackbox_workload(DrrCircuitBreakerDispatcher, noisy)
        assert len(run.dlq_records) == noisy.expected_dlq_count
        attempts_by_event: dict[str, int] = {}
        for log in run.attempts:
            attempts_by_event[log.event_id] = attempts_by_event.get(log.event_id, 0) + 1
        for rec in run.dlq_records:
            assert attempts_by_event.get(rec.event_id, 0) == 4, rec

    def test_uncompleted_inflight_2xx_at_crash_counts_as_lost_if_dropped(self) -> None:
        url = "https://slow-ack.hooks.local/events"
        sub = SubscriptionSpec(
            subscription_id="sub-slow",
            tenant_id="tenant-slow",
            endpoint_url=url,
            role="healthy",
        )
        slow_event = ScheduledEvent(
            event_id="evt-slow-2xx",
            tenant_id=sub.tenant_id,
            subscription_id=sub.subscription_id,
            endpoint_url=url,
            payload_json=json.dumps({"k": 1}),
            enqueue_ms=0.0,
            role="healthy",
        )

        class _DropAfterCrashDispatcher(DrrCircuitBreakerDispatcher):
            def __init__(self, store: QueueStore, client: EndpointClient) -> None:
                super().__init__(store, client)
                if client.now_ms > 0.0:
                    conn = sqlite3.connect(str(store.db_path))
                    try:
                        conn.execute("DELETE FROM events WHERE event_id = 'evt-slow-2xx'")
                        conn.commit()
                    finally:
                        conn.close()

        sched = Schedule(
            name="slow_ack_crash",
            is_crash_restart=True,
            subscriptions=(sub,),
            events=(slow_event,),
            cancellations=(),
            responders={url: lambda _req, _n: EndpointOutcome(status_code=200, latency_ms=200.0)},
            failing_endpoints=frozenset(),
            expected_dlq_count=0,
            crash_ms=50.0,
            reboot_gap_ms=25.0,
            max_virtual_ms=5_000.0,
        )
        run = run_blackbox_workload(_DropAfterCrashDispatcher, sched)
        assert run.telemetry.lost_accepted_events == 1, run.telemetry

    def test_seed_rotation_changes_cancel_and_crash_timestamps(self) -> None:
        base = next(s for s in schedules() if s.name == "withheld_cancel_crash_restart")
        alt_a = next(
            s
            for s in schedules(seed_config=derive_seed_config("cycle-alpha-9001"))
            if s.name == "withheld_cancel_crash_restart"
        )
        alt_b = next(
            s
            for s in schedules(seed_config=derive_seed_config("cycle-beta-9002"))
            if s.name == "withheld_cancel_crash_restart"
        )
        assert alt_a.cancellations[0].cancel_ms != base.cancellations[0].cancel_ms
        assert alt_a.crash_ms != base.crash_ms
        assert alt_a.cancellations[0].cancel_ms != alt_b.cancellations[0].cancel_ms or alt_a.crash_ms != alt_b.crash_ms
        assert 90.0 <= alt_a.cancellations[0].cancel_ms <= 140.0
        assert alt_a.crash_ms is not None
        assert 7600.0 <= alt_a.crash_ms <= 8400.0

        # Regression for crash_ms landing mid-send (cycle-11 crashed with a failing attempt in flight).
        for idx in range(50):
            cfg = derive_seed_config(f"cycle-{idx}")
            crash_sched = next(s for s in schedules(seed_config=cfg) if s.name == "withheld_cancel_crash_restart")
            for impl_name, impl_cls in VALID.items():
                run = run_blackbox_workload(impl_cls, crash_sched)
                assert spec_complete_webhook_dispatcher(run.telemetry), (idx, impl_name, run.telemetry)
                assert run.telemetry.failing_endpoint_max_attempts_per_event <= 4, (idx, impl_name, run.telemetry)
        cycle_11_report = grade(run_matrix(seed_config=derive_seed_config("cycle-11")))
        assert cycle_11_report["Complete_Webhook_Dispatcher_Spec"]["passed"] is True

    def test_m8_open_breaker_preserves_retry_budget(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05_m8_breaker_") as tmp:
            url = "https://open.hooks.local/events"
            client = EndpointClient(max_workers=4)
            with QueueStore(Path(tmp) / "q.db") as store:
                disp = MemoryOnlyQueueCrashLossDispatcher(store, client)
                disp.register_subscription("sub-1", "tenant-1", url)
                breaker = disp._breaker_for(url)
                breaker.state = "open"
                breaker.open_until_ms = 500.0
                ev = WebhookEvent(
                    event_id="evt-open-1",
                    tenant_id="tenant-1",
                    subscription_id="sub-1",
                    endpoint_url=url,
                    payload_json="{}",
                    enqueue_ms=0.0,
                    idempotency_key="evt-open-1",
                    attempts=0,
                    next_attempt_ms=0.0,
                )
                assert disp.enqueue(ev)
                popped = disp._pop_ready_ram_event("tenant-1", 10.0)
                assert popped is not None
                assert disp._dispatch_ram_event(popped, 10.0) is False
                assert len(disp._ram_staging["tenant-1"]) == 1
                assert disp._ram_staging["tenant-1"][0].event_id == "evt-open-1"
                assert disp._ram_staging["tenant-1"][0].attempts == 0
                assert store.list_dlq() == []

                # Ensure _schedule_drr does not duplicate the restored event in _ram_staging.
                disp._schedule_drr(10.0)
                assert len(disp._ram_staging["tenant-1"]) == 1
                assert disp._ram_staging["tenant-1"][0].attempts == 0
                assert store.list_dlq() == []

    def test_v1_same_tenant_mixed_endpoints_avoids_head_of_line_blocking(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05_v1_mixed_") as tmp:
            url_bad = "https://bad.hooks.local/events"
            url_good = "https://good.hooks.local/events"
            client = EndpointClient(
                max_workers=8,
                responders={
                    url_bad: lambda _req, _n: EndpointOutcome(status_code=503, latency_ms=10.0),
                    url_good: lambda _req, _n: EndpointOutcome(status_code=200, latency_ms=10.0),
                },
            )
            with QueueStore(Path(tmp) / "q.db") as store:
                disp = DrrCircuitBreakerDispatcher(store, client)
                disp.register_subscription("sub-bad", "tenant-1", url_bad)
                disp.register_subscription("sub-good", "tenant-1", url_good)
                breaker = disp._breaker_for(url_bad)
                breaker.state = "open"
                breaker.open_until_ms = 5_000.0
                for idx in range(3):
                    assert disp.enqueue(
                        WebhookEvent(
                            event_id=f"bad-{idx}",
                            tenant_id="tenant-1",
                            subscription_id="sub-bad",
                            endpoint_url=url_bad,
                            payload_json="{}",
                            enqueue_ms=float(idx),
                            idempotency_key=f"bad-{idx}",
                            next_attempt_ms=0.0,
                        )
                    )
                assert disp.enqueue(
                    WebhookEvent(
                        event_id="good-0",
                        tenant_id="tenant-1",
                        subscription_id="sub-good",
                        endpoint_url=url_good,
                        payload_json="{}",
                        enqueue_ms=10.0,
                        idempotency_key="good-0",
                        next_attempt_ms=0.0,
                    )
                )
                client.advance_to(20.0)
                disp.step()
                assert client.inflight_count == 1
                conn = sqlite3.connect(str(store.db_path))
                try:
                    statuses = dict(conn.execute("SELECT event_id, status FROM events").fetchall())
                finally:
                    conn.close()
                assert statuses["good-0"] == "inflight", statuses
                assert statuses["bad-0"] == "pending", statuses

    def test_v1_and_v2_drain_multiple_recovered_exhausted_events_in_single_step(self) -> None:
        for label, cls in (("v1", DrrCircuitBreakerDispatcher), ("v2", TokenBucketAimdDispatcher)):
            with self.subTest(dispatcher=label), tempfile.TemporaryDirectory(prefix=f"pr05_drain_{label}_") as tmp:
                url = "https://drain.hooks.local/events"
                client = EndpointClient(
                    max_workers=4,
                    responders={url: lambda _req, _n: EndpointOutcome(status_code=200, latency_ms=10.0)},
                )
                with QueueStore(Path(tmp) / "q.db") as store:
                    disp = cls(store, client)
                    if isinstance(disp, TokenBucketAimdDispatcher):
                        disp.scan_batch_limit = 4
                    disp.register_subscription("sub-1", "tenant-1", url)
                    for idx in range(10):
                        assert disp.enqueue(
                            WebhookEvent(
                                event_id=f"exhausted-{idx:02d}",
                                tenant_id="tenant-1",
                                subscription_id="sub-1",
                                endpoint_url=url,
                                payload_json="{}",
                                enqueue_ms=float(idx),
                                idempotency_key=f"exhausted-{idx:02d}",
                                attempts=disp.max_attempts,
                                next_attempt_ms=0.0,
                            )
                        )
                    assert disp.enqueue(
                        WebhookEvent(
                            event_id="healthy-after",
                            tenant_id="tenant-1",
                            subscription_id="sub-1",
                            endpoint_url=url,
                            payload_json="{}",
                            enqueue_ms=20.0,
                            idempotency_key="healthy-after",
                            attempts=0,
                            next_attempt_ms=0.0,
                        )
                    )
                    client.advance_to(30.0)
                    disp.step()
                    dlq_ids = {rec.event_id for rec in store.list_dlq()}
                    assert dlq_ids == {f"exhausted-{idx:02d}" for idx in range(10)}, dlq_ids
                    conn = sqlite3.connect(str(store.db_path))
                    try:
                        row = conn.execute("SELECT status FROM events WHERE event_id = 'healthy-after'").fetchone()
                    finally:
                        conn.close()
                    assert row is not None
                    assert row[0] == "inflight", row

    def test_uncheckpointed_wal_survives_crash_restart(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05_wal_crash_") as tmp:
            live_dir = Path(tmp) / "live"
            snap_dir = Path(tmp) / "snap"
            live_dir.mkdir()
            snap_dir.mkdir()
            live_db = live_dir / "queue.db"
            snap_db = snap_dir / "queue.db"

            # Keep committed writes strictly in the -wal file until after the crash snapshot.
            with QueueStore(live_db) as store:
                store.register_subscription("sub-wal", "tenant-wal", "https://wal.hooks.local/events")
                store.enqueue_event(
                    WebhookEvent(
                        event_id="evt-wal-1",
                        tenant_id="tenant-wal",
                        subscription_id="sub-wal",
                        endpoint_url="https://wal.hooks.local/events",
                        payload_json='{"ok":true}',
                        enqueue_ms=0.0,
                        idempotency_key="evt-wal-1",
                        next_attempt_ms=0.0,
                    )
                )
            conn = sqlite3.connect(str(live_db))
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA wal_autocheckpoint=0")
                conn.execute(
                    """
                    INSERT INTO events (
                        event_id, tenant_id, subscription_id, endpoint_url, payload_json,
                        idempotency_key, status, attempts, enqueue_ms, next_attempt_ms, updated_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, 1.0, 0.0, 1.0)
                    """,
                    ("evt-wal-2", "tenant-wal", "sub-wal", "https://wal.hooks.local/events", "{}", "evt-wal-2"),
                )
                conn.commit()
                wal_path = Path(f"{live_db}-wal")
                shm_path = Path(f"{live_db}-shm")
                assert wal_path.is_file()
                assert wal_path.stat().st_size > 0
                shutil.copy2(live_db, snap_db)
                shutil.copy2(wal_path, f"{snap_db}-wal")
                if shm_path.is_file():
                    shutil.copy2(shm_path, f"{snap_db}-shm")
            finally:
                conn.close()

            with QueueStore(snap_db) as recovered:
                rows = recovered.fetch_ready_fifo(10.0, limit=10)
                statuses = {ev.event_id: ev.status for ev in rows}
                assert statuses == {"evt-wal-1": "pending", "evt-wal-2": "pending"}, statuses


if __name__ == "__main__":
    unittest.main()
