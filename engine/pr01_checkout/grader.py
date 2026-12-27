"""Real black-box chaos runner and leak-free mutation grader for PR-01."""

from __future__ import annotations

import json
import random
import secrets
import tempfile
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from .db import BoundedSqlitePool, DbFaultConfig
from .implementations import (
    ALL_IMPLEMENTATIONS,
    BackoffOnlyService,
    BuggyAiPrService,
    CheckoutHttpServer,
    CheckoutService,
    SlowSerialSafeService,
)
from .stripe_mock import StripeFaultSchedule, StripeMockServer

ORDER_AMOUNT_CENTS = 4999
DEFAULT_STRIPE_TIMEOUT_SEC = 0.13
DEFAULT_CLIENT_HTTP_TIMEOUT_SEC = 4.0


@dataclass(frozen=True)
class WorkloadSchedule:
    name: str
    order_ids: tuple[str, ...]
    concurrency: int
    pool_max_size: int
    pool_acquire_timeout_sec: float
    stripe_timeout_sec: float
    stripe_faults: StripeFaultSchedule
    db_faults: DbFaultConfig


@dataclass(frozen=True)
class ObservableTelemetry:
    """Strictly public black-box observables passed to learner specs (zero labels)."""

    schedule_name: str
    is_crash_restart: bool
    total_orders: int
    p99_ms: float | None
    elapsed_ms: float
    pool_max_in_use: int
    pool_timeouts: int
    http_5xx: int
    stripe_charge_count: int
    duplicate_charges: int
    orphaned_paid_charges: int
    verified_paid_matches: int


@dataclass(frozen=True)
class GradedRun:
    """Internal grader record pairing implementation metadata with leak-free telemetry."""

    impl_name: str
    expected_safe: bool
    telemetry: ObservableTelemetry


@dataclass(frozen=True)
class MutationGradeReport:
    spec_name: str
    passed: bool
    defects_caught: int
    defects_total: int
    valid_accepted: int
    valid_total: int
    false_approvals: tuple[str, ...]
    false_rejections: tuple[str, ...]
    consistent: bool = True


def make_visible_schedule() -> WorkloadSchedule:
    order_ids = tuple(f"vis-{i:02d}" for i in range(24))
    return WorkloadSchedule(
        name="visible_dev",
        order_ids=order_ids,
        concurrency=16,
        pool_max_size=8,
        pool_acquire_timeout_sec=0.14,
        stripe_timeout_sec=DEFAULT_STRIPE_TIMEOUT_SEC,
        stripe_faults=StripeFaultSchedule(
            base_latency_sec=0.015,
            slow_latency_sec=0.085,
            slow_order_ids=frozenset(f"vis-{i:02d}" for i in range(2, 14)),
            capture_then_timeout_order_ids=frozenset({"vis-03", "vis-07"}),
            capture_then_timeout_delay_sec=0.16,
            transient_503_order_ids=frozenset({"vis-05"}),
        ),
        db_faults=DbFaultConfig(
            fail_post_charge_commit_order_ids=frozenset({"vis-04", "vis-08"}),
        ),
    )


def make_withheld_schedule() -> WorkloadSchedule:
    order_ids = tuple(f"wh-{i:02d}" for i in range(28))
    return WorkloadSchedule(
        name="withheld_eval",
        order_ids=order_ids,
        concurrency=18,
        pool_max_size=8,
        pool_acquire_timeout_sec=0.14,
        stripe_timeout_sec=DEFAULT_STRIPE_TIMEOUT_SEC,
        stripe_faults=StripeFaultSchedule(
            base_latency_sec=0.015,
            slow_latency_sec=0.085,
            slow_order_ids=frozenset(f"wh-{i:02d}" for i in range(6, 20)),
            capture_then_timeout_order_ids=frozenset({"wh-11", "wh-15", "wh-21"}),
            capture_then_timeout_delay_sec=0.16,
            transient_503_order_ids=frozenset({"wh-12", "wh-20"}),
        ),
        db_faults=DbFaultConfig(
            fail_post_charge_commit_order_ids=frozenset({"wh-13", "wh-17", "wh-22"}),
        ),
    )


def _is_http_timeout(exc: BaseException) -> bool:
    """Return True for client timeout errors and False for other transport failures."""
    if isinstance(exc, TimeoutError):
        return True
    return isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, TimeoutError)


def _http_json(
    url: str,
    *,
    method: str = "GET",
    body: dict[str, Any] | None = None,
    timeout_sec: float = DEFAULT_CLIENT_HTTP_TIMEOUT_SEC,
) -> tuple[int, dict[str, Any]]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read().decode("utf-8")
        finally:
            exc.close()
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = {"raw": raw}
        return exc.code, parsed


def _http_json_record_timeout(
    url: str,
    *,
    method: str = "GET",
    body: dict[str, Any] | None = None,
    timeout_sec: float = DEFAULT_CLIENT_HTTP_TIMEOUT_SEC,
) -> tuple[int, dict[str, Any]]:
    """Issue a JSON HTTP request, recording client timeouts as synthetic HTTP 504."""
    try:
        return _http_json(url, method=method, body=body, timeout_sec=timeout_sec)
    except (TimeoutError, urllib.error.URLError) as exc:
        if _is_http_timeout(exc):
            return 504, {"error": "client_timeout"}
        raise


def _compute_settlement_counts(
    order_ids: tuple[str, ...],
    orders_payload: dict[str, Any],
    ledger_payload: dict[str, Any],
) -> tuple[int, int, int, int]:
    """Compute exact 1:1 Stripe-to-DB settlement counts strictly from HTTP outputs."""
    orders_by_id = {o["order_id"]: o for o in orders_payload["orders"]}
    charges = ledger_payload["charges"]
    charges_by_order: dict[str, list[dict[str, Any]]] = {}
    for ch in charges:
        charges_by_order.setdefault(str(ch["order_id"]), []).append(ch)

    charges_per_order = Counter(str(c["order_id"]) for c in charges)
    duplicate_charges = sum(cnt - 1 for cnt in charges_per_order.values() if cnt > 1)
    orphaned_paid_charges = sum(1 for oid in charges_per_order if orders_by_id.get(oid, {}).get("status") != "PAID")

    verified_paid_matches = 0
    for oid in order_ids:
        order = orders_by_id.get(oid)
        order_charges = charges_by_order.get(oid, [])
        if order is None or len(order_charges) != 1:
            continue
        ch = order_charges[0]
        if (
            order.get("status") == "PAID"
            and order.get("charge_id") == ch.get("charge_id")
            and order.get("amount_cents") == ORDER_AMOUNT_CENTS
            and ch.get("amount_cents") == ORDER_AMOUNT_CENTS
        ):
            verified_paid_matches += 1

    return (
        len(charges),
        duplicate_charges,
        orphaned_paid_charges,
        verified_paid_matches,
    )


def run_blackbox_workload(
    service_cls: type[CheckoutService],
    schedule: WorkloadSchedule,
) -> GradedRun:
    """Spin up real SQLite + Stripe mock + Checkout HTTP server and run load burst."""
    fresh_db_faults = DbFaultConfig(
        slow_query_order_ids=schedule.db_faults.slow_query_order_ids,
        slow_query_delay_sec=schedule.db_faults.slow_query_delay_sec,
        fail_post_charge_commit_order_ids=(schedule.db_faults.fail_post_charge_commit_order_ids),
    )

    with tempfile.TemporaryDirectory(prefix="pr01_checkout_") as tmpdir:
        db_path = str(Path(tmpdir) / "checkout.sqlite3")
        stripe = StripeMockServer(schedule=schedule.stripe_faults)
        pool = BoundedSqlitePool(
            db_path,
            max_size=schedule.pool_max_size,
            acquire_timeout_sec=schedule.pool_acquire_timeout_sec,
            faults=fresh_db_faults,
        )
        svc = service_cls(
            pool,
            stripe.base_url,
            stripe_timeout_sec=schedule.stripe_timeout_sec,
        )
        server = CheckoutHttpServer(svc)

        try:
            t_start = time.perf_counter()

            # Only M7_slow_serial_safe's intentionally serialized 28-order queue needs >4s HTTP headroom;
            # learner fixes, /_reconcile, /metrics, /orders, and crash-restart keep the strict 4s deadline.
            checkout_timeout_sec = 15.0 if service_cls is SlowSerialSafeService else DEFAULT_CLIENT_HTTP_TIMEOUT_SEC

            def fire_order(oid: str) -> tuple[int, float]:
                t0 = time.perf_counter()
                status, _ = _http_json_record_timeout(
                    f"{server.base_url}/checkout",
                    method="POST",
                    body={"order_id": oid, "amount_cents": ORDER_AMOUNT_CENTS},
                    timeout_sec=checkout_timeout_sec,
                )
                return status, (time.perf_counter() - t0) * 1000.0

            with ThreadPoolExecutor(max_workers=schedule.concurrency) as ex:
                outcomes = list(ex.map(fire_order, schedule.order_ids))

            elapsed_ms = round((time.perf_counter() - t_start) * 1000.0, 1)
            time.sleep(0.08)
            reconcile_status, _ = _http_json_record_timeout(
                f"{server.base_url}/_reconcile",
                method="POST",
                body={},
                timeout_sec=DEFAULT_CLIENT_HTTP_TIMEOUT_SEC,
            )

            _, metrics_payload = _http_json(f"{server.base_url}/metrics")
            _, orders_payload = _http_json(f"{server.base_url}/orders")
            _, ledger_payload = _http_json(f"{stripe.base_url}/_control/ledger")

            latencies = sorted(lat for _, lat in outcomes)
            p99_idx = min(len(latencies) - 1, int(0.99 * len(latencies)))
            p99_ms = round(latencies[p99_idx], 1)
            http_5xx = sum(1 for st, _ in outcomes if st >= 500) + (1 if reconcile_status >= 500 else 0)
            pool_stats = metrics_payload["pool"]

            charge_cnt, dups, orph, verified = _compute_settlement_counts(
                schedule.order_ids, orders_payload, ledger_payload
            )
            return GradedRun(
                impl_name=svc.name,
                expected_safe=svc.expected_safe,
                telemetry=ObservableTelemetry(
                    schedule_name=schedule.name,
                    is_crash_restart=False,
                    total_orders=len(schedule.order_ids),
                    p99_ms=p99_ms,
                    elapsed_ms=elapsed_ms,
                    pool_max_in_use=int(pool_stats["max_in_use"]),
                    pool_timeouts=int(pool_stats["pool_timeouts"]),
                    http_5xx=http_5xx,
                    stripe_charge_count=charge_cnt,
                    duplicate_charges=dups,
                    orphaned_paid_charges=orph,
                    verified_paid_matches=verified,
                ),
            )
        finally:
            server.close()
            pool.close()
            stripe.close()


class _PersistentCommitFault(DbFaultConfig):
    """Fails post-charge DB commits until cleared on restart."""

    def __init__(self, targets: frozenset[str]) -> None:
        super().__init__(fail_post_charge_commit_order_ids=targets)
        self.enabled = True

    def should_fail_commit(self, order_id: str) -> bool:
        return self.enabled and (order_id in self.fail_post_charge_commit_order_ids)


def run_crash_restart_workload(
    service_cls: type[CheckoutService],
) -> GradedRun:
    """Withheld crash-restart schedule with completely separate pool & server instances."""
    order_ids = ("crash-01", "crash-02", "crash-03")
    with tempfile.TemporaryDirectory(prefix="pr01_crash_") as tmpdir:
        db_path = str(Path(tmpdir) / "checkout.sqlite3")
        stripe = StripeMockServer(schedule=StripeFaultSchedule())
        t0 = time.perf_counter()
        http_5xx = 0

        # Instance 1: separate pool + server fails DB commits then shuts down cleanly.
        pool1 = BoundedSqlitePool(db_path, max_size=8, faults=_PersistentCommitFault(frozenset(order_ids)))
        svc1 = service_cls(pool1, stripe.base_url, stripe_timeout_sec=DEFAULT_STRIPE_TIMEOUT_SEC)
        server1 = CheckoutHttpServer(svc1)
        try:
            for oid in order_ids:
                st, _ = _http_json_record_timeout(
                    f"{server1.base_url}/checkout",
                    method="POST",
                    body={"order_id": oid, "amount_cents": ORDER_AMOUNT_CENTS},
                    timeout_sec=DEFAULT_CLIENT_HTTP_TIMEOUT_SEC,
                )
                if st >= 500:
                    http_5xx += 1
        finally:
            server1.close()
            pool1.close()

        # Instance 2: brand-new SQLite pool + service boots after DB recovers.
        pool2 = BoundedSqlitePool(db_path, max_size=8)
        svc2 = service_cls(pool2, stripe.base_url, stripe_timeout_sec=DEFAULT_STRIPE_TIMEOUT_SEC)
        server2 = CheckoutHttpServer(svc2)
        try:
            time.sleep(0.06)
            reconcile_st, _ = _http_json_record_timeout(
                f"{server2.base_url}/_reconcile",
                method="POST",
                body={},
                timeout_sec=DEFAULT_CLIENT_HTTP_TIMEOUT_SEC,
            )
            if reconcile_st >= 500:
                http_5xx += 1
            _, metrics_payload = _http_json(f"{server2.base_url}/metrics")
            _, orders_payload = _http_json(f"{server2.base_url}/orders")
            _, ledger_payload = _http_json(f"{stripe.base_url}/_control/ledger")

            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
            pool_stats = metrics_payload["pool"]
            charge_cnt, dups, orph, verified = _compute_settlement_counts(order_ids, orders_payload, ledger_payload)
            return GradedRun(
                impl_name=svc2.name,
                expected_safe=svc2.expected_safe,
                telemetry=ObservableTelemetry(
                    schedule_name="crash_restart",
                    is_crash_restart=True,
                    total_orders=len(order_ids),
                    p99_ms=None,
                    elapsed_ms=elapsed_ms,
                    pool_max_in_use=int(pool_stats["max_in_use"]),
                    pool_timeouts=int(pool_stats["pool_timeouts"]),
                    http_5xx=http_5xx,
                    stripe_charge_count=charge_cnt,
                    duplicate_charges=dups,
                    orphaned_paid_charges=orph,
                    verified_paid_matches=verified,
                ),
            )
        finally:
            server2.close()
            pool2.close()
            stripe.close()


# Learner specs receive ONLY leak-free ObservableTelemetry (zero expected_safe/impl_name).
LearnerSpec = Callable[[ObservableTelemetry], bool]


def _sla_ok(t: ObservableTelemetry) -> bool:
    if t.pool_timeouts > 0:
        return False
    return t.is_crash_restart or (t.p99_ms is not None and t.p99_ms < 750.0)


def _http_ok(t: ObservableTelemetry) -> bool:
    return True if t.is_crash_restart else (t.http_5xx == 0)


def _settlement_ok(t: ObservableTelemetry) -> bool:
    return (t.duplicate_charges == 0) and (t.orphaned_paid_charges == 0) and (t.verified_paid_matches == t.total_orders)


def invariants(t: ObservableTelemetry) -> dict[str, bool]:
    return {
        "PoolHealth": t.pool_timeouts == 0,
        "LatencySLA": t.is_crash_restart or (t.p99_ms is not None and t.p99_ms < 750.0),
        "HttpAvailability": True if t.is_crash_restart else (t.http_5xx == 0),
        "NoDuplicateCharges": t.duplicate_charges == 0,
        "NoOrphanedCharges": t.orphaned_paid_charges == 0,
        "SettlementMatch": t.verified_paid_matches == t.total_orders,
    }


def spec_complete_durable(t: ObservableTelemetry) -> bool:
    return all(invariants(t).values())


def spec_ablation_no_sla(t: ObservableTelemetry) -> bool:
    return _http_ok(t) and _settlement_ok(t)


def spec_ablation_no_dup(t: ObservableTelemetry) -> bool:
    return _sla_ok(t) and _http_ok(t) and (t.orphaned_paid_charges == 0) and (t.stripe_charge_count >= t.total_orders)


def spec_ablation_no_charge_match(t: ObservableTelemetry) -> bool:
    return _sla_ok(t) and (t.duplicate_charges == 0) and (t.orphaned_paid_charges == 0)


def spec_ablation_no_crash_restart(t: ObservableTelemetry) -> bool:
    if t.is_crash_restart:
        return True
    return spec_complete_durable(t)


def grade_spec_across_mutants(
    spec_name: str,
    spec_fn: LearnerSpec,
    runs_by_impl: dict[str, list[GradedRun]],
    *,
    rng: random.Random | None = None,
) -> MutationGradeReport:
    """Evaluate every (impl, schedule) pair twice in shuffled order without short-circuiting."""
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
        # Pass strictly leak-free telemetry (zero impl_name / expected_safe).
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


def _workload_priority(service_cls: type[CheckoutService], schedule: WorkloadSchedule | None) -> int:
    """Schedule longest-running workloads first (LPT) so slow serial runs overlap with fast ones."""
    if service_cls is SlowSerialSafeService:
        if schedule is None:
            return 3
        return 0 if schedule.name == "withheld_eval" else 1
    if service_cls in (BackoffOnlyService, BuggyAiPrService) and schedule is not None:
        return 2
    return 4


def run_all_implementations(
    schedules: tuple[WorkloadSchedule, ...] | None = None,
    *,
    max_workers: int = 1,
) -> dict[str, list[GradedRun]]:
    """Run all PR-01 implementations across all schedules with bounded LPT concurrency.

    Defaulting to 1 worker avoids GIL contention between concurrent 16-to-18-thread
    HTTP and SQLite servers that can starve 140 ms SQLite pool acquire deadlines on
    loaded runners.
    """
    active_schedules = schedules if schedules is not None else (make_visible_schedule(), make_withheld_schedule())
    tasks: list[tuple[int, int, type[CheckoutService], WorkloadSchedule | None]] = []
    for impl_idx, cls in enumerate(ALL_IMPLEMENTATIONS):
        for sched_idx, sched in enumerate(active_schedules):
            tasks.append((impl_idx, sched_idx, cls, sched))
        tasks.append((impl_idx, len(active_schedules), cls, None))

    tasks.sort(key=lambda item: (_workload_priority(item[2], item[3]), item[0], item[1]))

    def _execute(task: tuple[int, int, type[CheckoutService], WorkloadSchedule | None]) -> tuple[int, int, GradedRun]:
        impl_idx, sched_idx, cls, sched = task
        run = run_crash_restart_workload(cls) if sched is None else run_blackbox_workload(cls, sched)
        return impl_idx, sched_idx, run

    by_slot: dict[tuple[int, int], GradedRun] = {}
    with ThreadPoolExecutor(max_workers=max(1, max_workers)) as pool:
        for impl_idx, sched_idx, run in pool.map(_execute, tasks):
            by_slot[(impl_idx, sched_idx)] = run

    num_schedules = len(active_schedules) + 1
    runs_by_impl: dict[str, list[GradedRun]] = {}
    for impl_idx in range(len(ALL_IMPLEMENTATIONS)):
        impl_runs = [by_slot[(impl_idx, sched_idx)] for sched_idx in range(num_schedules)]
        runs_by_impl[impl_runs[0].impl_name] = impl_runs
    return runs_by_impl


def export_replay_fixture() -> dict[str, Any]:
    """Run all PR-01 implementations and return JSON-compatible telemetry and ablation data."""
    runs_by_impl = run_all_implementations()

    specs: tuple[tuple[str, LearnerSpec], ...] = (
        ("Ablation_NoSLA", spec_ablation_no_sla),
        ("Ablation_NoDupCheck", spec_ablation_no_dup),
        ("Ablation_NoChargeMatch", spec_ablation_no_charge_match),
        ("Ablation_NoCrashRestart", spec_ablation_no_crash_restart),
        ("Complete_Durable_Spec", spec_complete_durable),
    )
    reports = {name: asdict(grade_spec_across_mutants(name, fn, runs_by_impl)) for name, fn in specs}
    matrix = {
        impl_name: {run.telemetry.schedule_name: asdict(run.telemetry) for run in runs}
        for impl_name, runs in runs_by_impl.items()
    }
    return {
        "scenario": "pr01",
        "mutant_telemetry_matrix": matrix,
        "ablation_report": reports,
        "architecture_comparison": {
            "V1_outbox": matrix["V1_outbox"],
            "V2_async_saga": matrix["V2_async_saga"],
        },
    }


def main() -> None:
    runs_by_impl = run_all_implementations()

    print("PR-01 REAL RUNNABLE CHECKOUT SPIKE (8 Defective Mutants + 2 Valid Durable)")
    for impl_runs in runs_by_impl.values():
        for run in impl_runs:
            t = run.telemetry
            lat_str = f"p99={t.p99_ms:6.1f} ms" if t.p99_ms is not None else f"tot={t.elapsed_ms:6.1f} ms"
            print(
                f"  {run.impl_name:<32} | {t.schedule_name:<13} | {lat_str} "
                f"| pool={t.pool_max_in_use}/8 (to={t.pool_timeouts:2d}) "
                f"| 5xx={t.http_5xx:2d} | chg={t.stripe_charge_count:2d} "
                f"| dups={t.duplicate_charges:2d} | orph={t.orphaned_paid_charges:2d} "
                f"| match={t.verified_paid_matches}/{t.total_orders}"
            )

    # Confirm ObservableTelemetry carries zero ground-truth label fields.
    sample_fields = set(ObservableTelemetry.__dataclass_fields__.keys())
    assert "expected_safe" not in sample_fields
    assert "impl_name" not in sample_fields

    specs: tuple[tuple[str, LearnerSpec], ...] = (
        ("Ablation_NoSLA", spec_ablation_no_sla),
        ("Ablation_NoDupCheck", spec_ablation_no_dup),
        ("Ablation_NoChargeMatch", spec_ablation_no_charge_match),
        ("Ablation_NoCrashRestart", spec_ablation_no_crash_restart),
        ("Complete_Durable_Spec", spec_complete_durable),
    )
    print("\nLEAK-FREE BLACK-BOX MUTATION GRADING (8 Defective Mutants + 2 Valid Durable):")
    reports = {name: grade_spec_across_mutants(name, fn, runs_by_impl) for name, fn in specs}
    for rep in reports.values():
        print(
            f"  {rep.spec_name:<26} | pass={rep.passed!s:<5} "
            f"| defects_caught={rep.defects_caught}/{rep.defects_total} "
            f"| valid_accepted={rep.valid_accepted}/{rep.valid_total} "
            f"| false_approvals={list(rep.false_approvals)} "
            f"| false_rejections={list(rep.false_rejections)}"
        )

    assert not reports["Ablation_NoSLA"].passed
    assert "M7_slow_serial_safe" in reports["Ablation_NoSLA"].false_approvals
    assert not reports["Ablation_NoDupCheck"].passed
    assert "M4_reconciliation_only_no_idemp" in (reports["Ablation_NoDupCheck"].false_approvals)
    assert not reports["Ablation_NoChargeMatch"].passed
    assert "M6_fake_paid_uncharged" in (reports["Ablation_NoChargeMatch"].false_approvals)
    assert not reports["Ablation_NoCrashRestart"].passed
    assert reports["Ablation_NoCrashRestart"].false_approvals == ("M5_ram_recon_lost_on_crash",)
    assert reports["Complete_Durable_Spec"].passed
    assert reports["Complete_Durable_Spec"].consistent
    assert reports["Complete_Durable_Spec"].defects_caught == 8
    assert reports["Complete_Durable_Spec"].valid_accepted == 2

    # Confirm non-short-circuiting duplicate replay catches stateful alternating-Boolean specs.
    total_pairs = sum(len(runs) for runs in runs_by_impl.values())
    reject_calls = 0

    def _always_reject(_t: ObservableTelemetry) -> bool:
        nonlocal reject_calls
        reject_calls += 1
        return False

    reject_rep = grade_spec_across_mutants("AlwaysReject", _always_reject, runs_by_impl)
    assert reject_calls == 2 * total_pairs, (reject_calls, 2 * total_pairs)
    assert reject_rep.consistent

    toggle = False

    def _alternating(_t: ObservableTelemetry) -> bool:
        nonlocal toggle
        toggle = not toggle
        return toggle

    alt_rep = grade_spec_across_mutants("AlternatingBool", _alternating, runs_by_impl)
    assert not alt_rep.consistent
    assert not alt_rep.passed


if __name__ == "__main__":
    main()
