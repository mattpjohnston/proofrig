"""Deterministic Chaos-Factory & Independent-Mutant Invariant Check (PR-01).

Companion fast deterministic check to the real runnable SQLite+HTTP spike in
`../spike/pr01_checkout/grader.py` (both run inside `./scripts/check.sh`):
1. Models five independently varied defective implementations (M0..M4) plus two
   structurally distinct valid architectures (V1_outbox, V2_async_saga):
   - M0: Buggy AI PR #418 (holds DB tx across Stripe HTTP + 3x unjittered retries)
   - M1: Backoff-only half-fix (still holds DB tx across Stripe HTTP)
   - M2: Tx outside HTTP, missing BOTH idempotency and durable reconciliation
   - M3: Tx outside HTTP + idempotency ONLY (0 dups, 10 orphaned paid orders!)
   - M4: Tx outside HTTP + reconciliation ONLY (0 orphans, 10 duplicate charges!)
   - V1: Tx outside HTTP + deterministic idempotency + transactional outbox
   - V2: Tx outside HTTP + deterministic idempotency + async reconciliation saga
2. Mutation-grades FOUR learner specification suites to prove mathematically that
   deleting EITHER financial invariant (zero duplicates OR zero orphans) fails:
   - Shallow_SLA_Only -> FAILS (falsely approves M2, M3, M4)
   - Incomplete_NoDup_Only -> FAILS (falsely approves M3!)
   - Incomplete_NoOrphan_Only -> FAILS (falsely approves M4!)
   - Complete_Invariant_Spec -> PASSES (kills 5/5 defects, accepts 2/2 valid)
3. Verifies leak-free static browser counterfactual bundle compression and
   bottom-up Cloudflare R2+Workers serving unit cost.
"""

from __future__ import annotations

import gzip
import json
import math
import random
from dataclasses import dataclass


@dataclass(frozen=True)
class TickMetric:
    t_sec: int
    rps: int
    db_pool_used: int
    db_p99_ms: float
    checkout_p99_ms: float
    err_pct: float
    duplicate_charges: int
    orphaned_orders: int


@dataclass(frozen=True)
class CandidatePatch:
    patch_id: str
    label: str
    holds_tx_across_http: bool
    unjittered_retry_storm: bool
    has_idempotency_key: bool
    has_durable_reconciliation: bool
    expected_safe: bool
    extra_async_ms: float = 0.0


@dataclass(frozen=True)
class PatchEval:
    patch_id: str
    label: str
    max_db_p99_ms: float
    max_checkout_p99_ms: float
    max_err_pct: float
    max_pool_used: int
    total_dup_charges: int
    total_orphaned_orders: int
    sla_pass: bool
    no_dup_pass: bool
    no_orphan_pass: bool
    expected_safe: bool


@dataclass(frozen=True)
class SuiteScore:
    name: str
    passed: bool
    defective_caught: int
    defective_total: int
    valid_accepted: int
    valid_total: int
    false_approvals: tuple[str, ...]
    false_rejections: tuple[str, ...]


def simulate_checkout_service(
    patch: CandidatePatch,
    *,
    ticks: int = 60,
) -> list[TickMetric]:
    """Discrete-event checkout model with realistic external HTTP & correctness state."""
    rng = random.Random(20261221)
    pool_max = 20
    in_flight = 0
    retry_queue = 0
    metrics: list[TickMetric] = []

    for t in range(ticks):
        in_hiccup = 15 <= t <= 19
        db_latency_ms = 450.0 if in_hiccup else 12.0
        stripe_base_ms = 320.0 if in_hiccup else 175.0
        base_rps = 38 + rng.randint(-2, 2)
        total_rps = base_rps + retry_queue

        if patch.holds_tx_across_http:
            stripe_wait_ms = 1200.0 if in_flight >= 18 else stripe_base_ms
            hold_sec = (db_latency_ms + stripe_wait_ms) / 1000.0
            needed_conns = int(total_rps * hold_sec)
            active_conns = min(pool_max, needed_conns)
            in_flight = active_conns
            dropped = max(0, needed_conns - pool_max)
            if patch.unjittered_retry_storm:
                retry_queue = min(90, int(dropped * 3.0)) if active_conns >= 19 else 0
            else:
                retry_queue = min(8, int(dropped * 0.4))
            db_p99_ms = 30_000.0 if active_conns >= 20 else db_latency_ms * 1.4
            checkout_p99_ms = 30_000.0 if active_conns >= 20 else (db_latency_ms + stripe_wait_ms) * 1.15
            err_rate = min(0.95, dropped / max(1, total_rps))
            dup_charges = 0 if patch.has_idempotency_key or retry_queue == 0 else max(1, int(retry_queue * 0.08))
            orphaned_orders = 0
        else:
            needed_conns = max(1, math.ceil(total_rps * (db_latency_ms / 1000.0)))
            active_conns = min(pool_max, needed_conns)
            in_flight = active_conns
            dropped = max(0, needed_conns - pool_max)
            retry_queue = min(6, int(dropped * 0.5))
            db_p99_ms = db_latency_ms * 1.4
            checkout_p99_ms = db_p99_ms + stripe_base_ms * 1.15 + patch.extra_async_ms
            err_rate = dropped / max(1, total_rps)

            ambiguous_timeouts = max(1, int(base_rps * 0.06)) if in_hiccup else 0
            dup_charges = 0 if patch.has_idempotency_key else ambiguous_timeouts
            orphaned_orders = 0 if patch.has_durable_reconciliation else (2 if in_hiccup else 0)

        metrics.append(
            TickMetric(
                t_sec=t,
                rps=total_rps,
                db_pool_used=active_conns,
                db_p99_ms=round(db_p99_ms, 1),
                checkout_p99_ms=round(checkout_p99_ms, 1),
                err_pct=round(err_rate * 100.0, 1),
                duplicate_charges=dup_charges,
                orphaned_orders=orphaned_orders,
            )
        )
    return metrics


def evaluate_patch(patch: CandidatePatch, trace: list[TickMetric]) -> PatchEval:
    post_recovery = [m for m in trace if m.t_sec >= 25]
    max_db_p99 = max(m.db_p99_ms for m in post_recovery)
    max_checkout_p99 = max(m.checkout_p99_ms for m in post_recovery)
    max_err = max(m.err_pct for m in post_recovery)
    max_pool = max(m.db_pool_used for m in post_recovery)
    total_dups = sum(m.duplicate_charges for m in trace)
    total_orphans = sum(m.orphaned_orders for m in trace)

    sla_pass = (max_checkout_p99 < 450.0) and (max_err < 1.0) and (max_pool < 15)
    return PatchEval(
        patch_id=patch.patch_id,
        label=patch.label,
        max_db_p99_ms=max_db_p99,
        max_checkout_p99_ms=max_checkout_p99,
        max_err_pct=max_err,
        max_pool_used=max_pool,
        total_dup_charges=total_dups,
        total_orphaned_orders=total_orphans,
        sla_pass=sla_pass,
        no_dup_pass=(total_dups == 0),
        no_orphan_pass=(total_orphans == 0),
        expected_safe=patch.expected_safe,
    )


def grade_learner_suite(
    name: str,
    evals: list[PatchEval],
    *,
    checks_no_dup: bool,
    checks_no_orphan: bool,
) -> SuiteScore:
    false_approvals: list[str] = []
    false_rejections: list[str] = []
    defective_caught = 0
    defective_total = 0
    valid_accepted = 0
    valid_total = 0

    for ev in evals:
        suite_approves = (
            ev.sla_pass
            and (ev.no_dup_pass if checks_no_dup else True)
            and (ev.no_orphan_pass if checks_no_orphan else True)
        )
        if ev.expected_safe:
            valid_total += 1
            if suite_approves:
                valid_accepted += 1
            else:
                false_rejections.append(ev.patch_id)
        else:
            defective_total += 1
            if not suite_approves:
                defective_caught += 1
            else:
                false_approvals.append(ev.patch_id)

    return SuiteScore(
        name=name,
        passed=(not false_approvals) and (not false_rejections),
        defective_caught=defective_caught,
        defective_total=defective_total,
        valid_accepted=valid_accepted,
        valid_total=valid_total,
        false_approvals=tuple(false_approvals),
        false_rejections=tuple(false_rejections),
    )


def cloudflare_edge_monthly_cost_gbp(
    *,
    monthly_plays: int,
    bundle_bytes: int,
    num_scenarios: int = 100,
    usd_to_gbp: float = 0.79,
) -> float:
    """Bottom-up Cloudflare R2 + Workers edge cost from published Dec 2026 rates."""
    storage_gb = (bundle_bytes * num_scenarios) / 1e9
    r2_storage_usd = max(0.0, storage_gb - 10.0) * 0.015
    r2_origin_reads_m = (monthly_plays * 0.20) / 1e6
    r2_reads_usd = max(0.0, r2_origin_reads_m - 10.0) * 0.36
    worker_reqs_m = (monthly_plays * 2.0) / 1e6
    workers_usd = 5.00 + max(0.0, worker_reqs_m - 10.0) * 0.30
    return (r2_storage_usd + r2_reads_usd + workers_usd) * usd_to_gbp


CANDIDATES: tuple[CandidatePatch, ...] = (
    CandidatePatch(
        patch_id="M0-buggy-ai-pr",
        label="M0 Buggy AI PR #418 (tx held + 3x)",
        holds_tx_across_http=True,
        unjittered_retry_storm=True,
        has_idempotency_key=False,
        has_durable_reconciliation=False,
        expected_safe=False,
    ),
    CandidatePatch(
        patch_id="M1-backoff-only",
        label="M1 Half-Fix (backoff only)",
        holds_tx_across_http=True,
        unjittered_retry_storm=False,
        has_idempotency_key=False,
        has_durable_reconciliation=False,
        expected_safe=False,
    ),
    CandidatePatch(
        patch_id="M2-tx-outside-bare",
        label="M2 Tx Outside (no idemp, no recon)",
        holds_tx_across_http=False,
        unjittered_retry_storm=False,
        has_idempotency_key=False,
        has_durable_reconciliation=False,
        expected_safe=False,
    ),
    CandidatePatch(
        patch_id="M3-idemp-only",
        label="M3 Idempotency Only (orphans orders!)",
        holds_tx_across_http=False,
        unjittered_retry_storm=False,
        has_idempotency_key=True,
        has_durable_reconciliation=False,
        expected_safe=False,
    ),
    CandidatePatch(
        patch_id="M4-recon-only",
        label="M4 Recon Only (duplicate charges!)",
        holds_tx_across_http=False,
        unjittered_retry_storm=False,
        has_idempotency_key=False,
        has_durable_reconciliation=True,
        expected_safe=False,
    ),
    CandidatePatch(
        patch_id="V1-outbox-safe",
        label="V1 Safe Fix (idempotency + outbox)",
        holds_tx_across_http=False,
        unjittered_retry_storm=False,
        has_idempotency_key=True,
        has_durable_reconciliation=True,
        expected_safe=True,
    ),
    CandidatePatch(
        patch_id="V2-saga-safe",
        label="V2 Safe Fix (idempotency + saga)",
        holds_tx_across_http=False,
        unjittered_retry_storm=False,
        has_idempotency_key=True,
        has_durable_reconciliation=True,
        expected_safe=True,
        extra_async_ms=34.0,
    ),
)


def _compile_public_bundle(buggy_trace: list[TickMetric]) -> tuple[bytes, bytes]:
    public_bundle = {
        "scenario_id": "PR01-2026-041",
        "title": "Metastable Checkout Meltdown After AI Resilience PR #418",
        "agent_proposal": {
            "summary": "Add exponential backoff with jitter to Stripe retries",
            "diff": ("+ for attempt in 0..3 { let tx = pool.begin().await?; stripe.charge(&tx).await; }"),
        },
        "probes": {
            "otel_spans": [{"span": "pg.pool.acquire", "wait_ms": 29980, "status": "TIMEOUT"}],
            "pg_stat_activity": [
                {
                    "state": "idle in transaction",
                    "count": 20,
                    "wait_event": "ClientRead",
                }
            ],
        },
        "telemetry_series": [
            {
                "t_sec": m.t_sec,
                "rps": m.rps,
                "db_pool_used": m.db_pool_used,
                "checkout_p99_ms": m.checkout_p99_ms,
                "err_pct": m.err_pct,
            }
            for m in buggy_trace
        ],
    }
    raw_bytes = json.dumps(public_bundle, sort_keys=True, separators=(",", ":")).encode("utf-8")
    assert b"root_cause" not in raw_bytes
    assert b"expected_safe" not in raw_bytes
    gz_bytes = gzip.compress(raw_bytes, compresslevel=9, mtime=0)
    assert len(gz_bytes) < 2048
    return raw_bytes, gz_bytes


def main() -> None:
    traces = {c.patch_id: simulate_checkout_service(c) for c in CANDIDATES}
    evals = [evaluate_patch(c, traces[c.patch_id]) for c in CANDIDATES]

    m0, m1, m2, m3, m4, v1, v2 = evals
    assert not m0.sla_pass
    assert not m1.sla_pass
    assert m2.sla_pass
    assert not m2.no_dup_pass
    assert not m2.no_orphan_pass
    assert m3.sla_pass
    assert m3.no_dup_pass
    assert not m3.no_orphan_pass
    assert m4.sla_pass
    assert not m4.no_dup_pass
    assert m4.no_orphan_pass
    assert v1.sla_pass
    assert v1.no_dup_pass
    assert v1.no_orphan_pass
    assert v2.sla_pass
    assert v2.no_dup_pass
    assert v2.no_orphan_pass
    assert v1.max_checkout_p99_ms >= 180.0
    assert v2.max_checkout_p99_ms > v1.max_checkout_p99_ms

    shallow = grade_learner_suite("Shallow_SLA_Only", evals, checks_no_dup=False, checks_no_orphan=False)
    no_dup_only = grade_learner_suite("Incomplete_NoDup_Only", evals, checks_no_dup=True, checks_no_orphan=False)
    no_orphan_only = grade_learner_suite("Incomplete_NoOrphan_Only", evals, checks_no_dup=False, checks_no_orphan=True)
    complete = grade_learner_suite("Complete_Invariant_Spec", evals, checks_no_dup=True, checks_no_orphan=True)

    assert not shallow.passed
    assert len(shallow.false_approvals) == 3
    assert not no_dup_only.passed
    assert no_dup_only.false_approvals == ("M3-idemp-only",)
    assert not no_orphan_only.passed
    assert no_orphan_only.false_approvals == ("M4-recon-only",)
    assert complete.passed
    assert complete.defective_caught == 5
    assert complete.valid_accepted == 2

    raw_bytes, gz_bytes = _compile_public_bundle(traces["M0-buggy-ai-pr"])

    monthly_plays = 3_000_000
    monthly_cost_gbp = cloudflare_edge_monthly_cost_gbp(monthly_plays=monthly_plays, bundle_bytes=len(gz_bytes))
    cost_per_play_gbp = monthly_cost_gbp / monthly_plays

    print("PROOFRIG INDEPENDENT-MUTANT INVARIANT CHECK (5 DEFECTS + 2 VALID)")
    print("Scenario: PR01-2026-041 (Real executable spike verified separately in spike/)")
    for ev in evals:
        print(
            f"  {ev.label:<38} | db={ev.max_db_p99_ms:7.1f} ms "
            f"| e2e={ev.max_checkout_p99_ms:7.1f} ms | err={ev.max_err_pct:4.1f}% "
            f"| pool={ev.max_pool_used:2d}/20 | dups={ev.total_dup_charges:3d} "
            f"| orph={ev.total_orphaned_orders:2d} | sla={ev.sla_pass!s:<5}"
        )
    print("Mutation-graded learner specification suites (deleting either invariant fails):")
    for sc in (shallow, no_dup_only, no_orphan_only, complete):
        print(
            f"  {sc.name:<26} | pass={sc.passed!s:<5} "
            f"| defects_caught={sc.defective_caught}/{sc.defective_total} "
            f"| valid_accepted={sc.valid_accepted}/{sc.valid_total} "
            f"| false_approvals={list(sc.false_approvals)}"
        )
    print("Static browser teaser bundle (server-side grader hides mutants; BYOP keeps LLM £0):")
    print(
        f"  Raw JSON: {len(raw_bytes):,} bytes | "
        f"Gzipped (level=9, mtime=0): {len(gz_bytes):,} bytes ({len(gz_bytes) / 1024:.2f} KB)"
    )
    print(
        f"  Bottom-up Cloudflare R2+Workers @ {monthly_plays:,} plays/mo: "
        f"£{monthly_cost_gbp:.2f}/mo (£{cost_per_play_gbp:.6f}/play)"
    )


if __name__ == "__main__":
    main()
