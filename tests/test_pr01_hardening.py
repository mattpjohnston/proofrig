"""Black-box regression tests for PR-01 timeout headroom and client HTTP timeout hardening."""

from __future__ import annotations

import inspect
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from unittest import mock

from engine.pr01_checkout import grader as pr01_grader
from engine.pr01_checkout import starter as pr01_starter
from engine.pr01_checkout.db import DbFaultConfig
from engine.pr01_checkout.implementations import (
    CheckoutService,
    InMemoryReconLostOnCrashService,
    SafeOutboxService,
)
from engine.pr01_checkout.stripe_mock import StripeFaultSchedule


def _minimal_schedule(name: str, order_ids: tuple[str, ...], concurrency: int) -> pr01_grader.WorkloadSchedule:
    return pr01_grader.WorkloadSchedule(
        name=name,
        order_ids=order_ids,
        concurrency=concurrency,
        pool_max_size=4,
        pool_acquire_timeout_sec=0.14,
        stripe_timeout_sec=0.13,
        stripe_faults=StripeFaultSchedule(),
        db_faults=DbFaultConfig(),
    )


class Pr01HardeningTests(unittest.TestCase):
    """Black-box tests for PR-01 Stripe headroom, serial defaults, and 4s client deadlines."""

    def test_schedule_headroom_and_serial_runner_defaults(self) -> None:
        visible = pr01_grader.make_visible_schedule()
        withheld = pr01_grader.make_withheld_schedule()

        for schedule in (visible, withheld):
            assert schedule.stripe_timeout_sec == 0.13, schedule
            assert schedule.stripe_faults.slow_latency_sec == 0.085, schedule
            assert schedule.stripe_faults.capture_then_timeout_delay_sec == 0.16, schedule

        sig = inspect.signature(pr01_grader.run_all_implementations)
        assert sig.parameters["max_workers"].default == 1

    def test_stalling_checkout_records_504_and_realistic_latency(self) -> None:
        class StallingCheckoutService(CheckoutService):
            name = "stalling_checkout"
            expected_safe = False

            def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
                _ = amount_cents
                self._stop_event.wait(10.0)
                return 200, {"order_id": order_id, "status": "PAID", "charge_id": None}

        sched = _minimal_schedule("stall_checkout_probe", ("stall-01", "stall-02"), concurrency=2)
        run = pr01_grader.run_blackbox_workload(StallingCheckoutService, sched)

        assert isinstance(run, pr01_grader.GradedRun)
        assert run.impl_name == "stalling_checkout"
        assert run.telemetry.http_5xx == 2, run.telemetry
        assert run.telemetry.p99_ms is not None
        assert run.telemetry.p99_ms >= 3900.0, run.telemetry
        assert run.telemetry.elapsed_ms >= 3900.0, run.telemetry
        assert run.telemetry.verified_paid_matches == 0, run.telemetry
        assert not pr01_grader.spec_complete_durable(run.telemetry)

    def test_urlerror_timeout_records_504_and_non_timeout_fails_closed(self) -> None:
        sched = _minimal_schedule("urlerror_probe", ("err-01",), concurrency=1)
        real_urlopen = urllib.request.urlopen

        def timeout_urlerror_urlopen(req: Any, *args: Any, **kwargs: Any) -> Any:
            if isinstance(req, urllib.request.Request) and req.full_url.endswith("/checkout"):
                raise urllib.error.URLError(TimeoutError("connect timed out"))
            return real_urlopen(req, *args, **kwargs)

        with mock.patch.object(urllib.request, "urlopen", side_effect=timeout_urlerror_urlopen):
            timeout_run = pr01_grader.run_blackbox_workload(SafeOutboxService, sched)

        assert timeout_run.telemetry.http_5xx == 1, timeout_run.telemetry
        assert timeout_run.telemetry.verified_paid_matches == 0, timeout_run.telemetry
        assert not pr01_grader.spec_complete_durable(timeout_run.telemetry)

        def refused_urlerror_urlopen(req: Any, *args: Any, **kwargs: Any) -> Any:
            if isinstance(req, urllib.request.Request) and req.full_url.endswith("/checkout"):
                raise urllib.error.URLError(ConnectionRefusedError("connection refused"))
            return real_urlopen(req, *args, **kwargs)

        caught: urllib.error.URLError | None = None
        with mock.patch.object(urllib.request, "urlopen", side_effect=refused_urlerror_urlopen):
            try:
                pr01_grader.run_blackbox_workload(SafeOutboxService, sched)
            except urllib.error.URLError as exc:
                caught = exc
        assert caught is not None, "Expected non-timeout URLError to propagate fail-closed."
        assert isinstance(caught.reason, ConnectionRefusedError), caught

    def test_stalling_reconcile_returns_structured_failed_run(self) -> None:
        class StallingReconcileService(SafeOutboxService):
            name = "stalling_reconcile"

            def flush_background(self) -> None:
                self._stop_event.wait(10.0)

        sched = _minimal_schedule("stall_reconcile_probe", ("rec-01",), concurrency=1)
        run = pr01_grader.run_blackbox_workload(StallingReconcileService, sched)

        assert isinstance(run, pr01_grader.GradedRun)
        assert run.telemetry.http_5xx == 1, run.telemetry
        assert run.telemetry.pool_timeouts == 0, run.telemetry
        assert run.telemetry.stripe_charge_count == 1, run.telemetry
        assert run.telemetry.verified_paid_matches == 1, run.telemetry
        assert not pr01_grader.spec_complete_durable(run.telemetry)

    def test_crash_restart_stalling_reconcile_returns_structured_failed_run(self) -> None:
        class StallingCrashReconcileService(InMemoryReconLostOnCrashService):
            name = "stalling_crash_reconcile"

            def flush_background(self) -> None:
                self._stop_event.wait(10.0)

        run = pr01_grader.run_crash_restart_workload(StallingCrashReconcileService)

        assert isinstance(run, pr01_grader.GradedRun)
        assert run.telemetry.is_crash_restart is True
        assert run.telemetry.http_5xx >= 1, run.telemetry
        assert run.telemetry.stripe_charge_count == 3, run.telemetry
        assert run.telemetry.orphaned_paid_charges == 3, run.telemetry
        assert run.telemetry.verified_paid_matches == 0, run.telemetry
        assert not pr01_grader.spec_complete_durable(run.telemetry)

    def test_run_all_implementations_calibrates_cleanly(self) -> None:
        runs_by_impl = pr01_grader.run_all_implementations()

        complete = pr01_grader.grade_spec_across_mutants(
            "Complete_Durable_Spec",
            pr01_grader.spec_complete_durable,
            runs_by_impl,
        )
        assert complete.passed is True, complete
        assert complete.consistent is True, complete
        assert complete.defects_caught == 8, complete
        assert complete.defects_total == 8, complete
        assert complete.valid_accepted == 2, complete
        assert complete.valid_total == 2, complete
        assert complete.false_approvals == (), complete
        assert complete.false_rejections == (), complete

        no_sla = pr01_grader.grade_spec_across_mutants(
            "Ablation_NoSLA",
            pr01_grader.spec_ablation_no_sla,
            runs_by_impl,
        )
        no_dup = pr01_grader.grade_spec_across_mutants(
            "Ablation_NoDupCheck",
            pr01_grader.spec_ablation_no_dup,
            runs_by_impl,
        )
        no_match = pr01_grader.grade_spec_across_mutants(
            "Ablation_NoChargeMatch",
            pr01_grader.spec_ablation_no_charge_match,
            runs_by_impl,
        )
        no_crash = pr01_grader.grade_spec_across_mutants(
            "Ablation_NoCrashRestart",
            pr01_grader.spec_ablation_no_crash_restart,
            runs_by_impl,
        )

        assert not no_sla.passed, no_sla
        assert "M7_slow_serial_safe" in no_sla.false_approvals, no_sla
        assert not no_dup.passed, no_dup
        assert "M4_reconciliation_only_no_idemp" in no_dup.false_approvals, no_dup
        assert not no_match.passed, no_match
        assert "M6_fake_paid_uncharged" in no_match.false_approvals, no_match
        assert not no_crash.passed, no_crash
        assert no_crash.false_approvals == ("M5_ram_recon_lost_on_crash",), no_crash

        for valid_name in ("V1_outbox", "V2_async_saga"):
            for run in runs_by_impl[valid_name]:
                assert run.telemetry.pool_timeouts == 0, run
                if not run.telemetry.is_crash_restart:
                    assert run.telemetry.http_5xx == 0, run

    def test_exported_starter_passes_zero_leakage_and_documents_deadline(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr01_starter_hardening_") as tmpdir:
            dest = Path(tmpdir) / "starter"
            pr01_starter.export_starter_repo(dest)
            pr01_starter.verify_zero_leakage(dest)

            readme = " ".join((dest / "README.md").read_text(encoding="utf-8").split())
            assert "4.0-second HTTP timeout" in readme
            assert "POST /checkout" in readme
            assert "POST /_reconcile" in readme
            assert "flush_background()" in readme
            assert "http_5xx" in readme
            assert "Keep `tests/` unchanged" in readme
            assert "extra_tests/" in readme


if __name__ == "__main__":
    unittest.main()
