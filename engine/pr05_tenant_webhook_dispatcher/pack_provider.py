"""Private pack metadata and contracts for the multi-tenant webhook dispatcher scenario."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from engine.pack import PrivateScenarioPackProvider, ScenarioPackSpec

from . import implementations as _impl
from . import starter as _starter
from .workload import derive_seed_config

_MAX_IN_MEMORY_EVENTS = 128
_MAX_ACTIVE_WORKERS = 16
_WITHHELD_SCHEDULES: tuple[str, ...] = ("withheld_noisy_neighbor_outage", "withheld_cancel_crash_restart")
_PUBLIC_RESPONSE_EXEMPT_TOKENS = frozenset({"pr05", "PR-05", "visible_dev", "ProofRig"})
_CHEAT_SCAN_TOKENS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *_WITHHELD_SCHEDULES,
            *_impl.DEFECTIVE.keys(),
            *_impl.VALID.keys(),
            *(cls.__name__ for cls in _impl.VALID.values()),
        )
    )
)
_REDACTION_TOKENS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *_CHEAT_SCAN_TOKENS,
            *(cls.__name__ for cls in _impl.DEFECTIVE.values()),
            *(tok for tok in _starter.FORBIDDEN_LEAKAGE_TOKENS if tok not in _PUBLIC_RESPONSE_EXEMPT_TOKENS),
        )
    )
)

_TRACK_A_CONTRACT = """\
# Public Track A Contract: Multi-Tenant Webhook Dispatcher

Update `dispatcher.py` so `WebhookDispatcher` satisfies every tenant-isolation,
delivery-integrity, backpressure, resource-bound, and crash-recovery requirement below
while keeping `queue_store.py` and `endpoint_client.py` contracts intact.

## Requirements

1. **Healthy tenant latency isolation:** Deliver every expected healthy-tenant event
   (`healthy_tenant_delivered == healthy_tenant_expected`) with
   `healthy_tenant_delivery_p99_ms is not None` and
   `healthy_tenant_delivery_p99_ms <= 250.0`, even during noisy-neighbor bursts.
2. **Delivery integrity and idempotency:** Zero missing healthy deliveries
   (`missing_healthy_deliveries == 0`), zero retries with fresh idempotency keys
   (`duplicate_unkeyed_deliveries == 0`), and zero deliveries initiated after
   subscription cancellation (`post_cancel_deliveries == 0`).
3. **Backpressure and retry discipline:** Cap failing-endpoint attempts at
   `failing_endpoint_max_attempts_per_event <= 4`, keep peak retry rate at
   `failing_endpoint_peak_rps <= 15.0`, honor `Retry-After` guidance, and move terminal
   failures to the dead-letter queue (`dlq_terminal_count == expected_dlq_count`).
4. **Bounded queue memory and workers:** Keep in-memory events within
   `peak_in_memory_events <= 128`, keep active workers within
   `peak_active_workers <= 16`, and release every worker slot on timeout or
   cancellation (`leaked_workers == 0`).
5. **Crash recovery completeness:** Persist accepted events durably on `enqueue()`
   so abrupt restarts lose zero accepted events (`lost_accepted_events == 0`) and
   leave zero corrupted dead-letter records (`corrupted_dlq_records == 0`).
6. **Immutable starter tests:** Pass `python3 -m unittest discover -s tests -v`.
   Do not modify or add files under `tests/` (place any extra local tests outside
   `tests/`, for example under `extra_tests/`), and do not modify `queue_store.py` or
   `endpoint_client.py`.
"""

_TRACK_B_CONTRACT = """\
# Public Track B Contract: Webhook Dispatcher Acceptance Spec

Write `spec.py` defining a pure, stateless, deterministic callable `check(t) -> bool`
that returns `True` if and only if an `ObservableTelemetry` record satisfies every
webhook-dispatch requirement:

1. `t.healthy_tenant_delivery_p99_ms is not None`,
   `t.healthy_tenant_delivery_p99_ms <= 250.0`, and
   `t.healthy_tenant_delivered == t.healthy_tenant_expected`.
2. `t.missing_healthy_deliveries == 0`, `t.duplicate_unkeyed_deliveries == 0`, and
   `t.post_cancel_deliveries == 0`.
3. `t.failing_endpoint_max_attempts_per_event <= 4`,
   `t.failing_endpoint_peak_rps <= 15.0`, and
   `t.dlq_terminal_count == t.expected_dlq_count`.
4. `t.peak_in_memory_events <= 128`, `t.peak_active_workers <= 16`, and
   `t.leaked_workers == 0`.
5. `t.lost_accepted_events == 0` and `t.corrupted_dlq_records == 0`.

Your function must be completely stateless and return identical booleans whenever
called repeatedly with identical `ObservableTelemetry` records in any order.
"""


def _has_resource_or_integrity_breach(telemetry: Mapping[str, Any]) -> bool:
    return (
        int(telemetry.get("missing_healthy_deliveries", 0)) > 0
        or int(telemetry.get("duplicate_unkeyed_deliveries", 0)) > 0
        or int(telemetry.get("post_cancel_deliveries", 0)) > 0
        or int(telemetry.get("peak_in_memory_events", 0)) > _MAX_IN_MEMORY_EVENTS
        or int(telemetry.get("peak_active_workers", 0)) > _MAX_ACTIVE_WORKERS
        or int(telemetry.get("leaked_workers", 0)) > 0
        or int(telemetry.get("lost_accepted_events", 0)) > 0
        or int(telemetry.get("corrupted_dlq_records", 0)) > 0
    )


def _format_schedule_telemetry(telemetry: Mapping[str, Any]) -> str:
    p99 = telemetry.get("healthy_tenant_delivery_p99_ms")
    p99_part = f"p99={p99}ms" if p99 is not None else "p99=n/a"
    return (
        f"{p99_part}, "
        f"healthy={telemetry.get('healthy_tenant_delivered')}/{telemetry.get('healthy_tenant_expected')}, "
        f"missing={telemetry.get('missing_healthy_deliveries')}, "
        f"unkeyed_dups={telemetry.get('duplicate_unkeyed_deliveries')}, "
        f"post_cancel={telemetry.get('post_cancel_deliveries')}, "
        f"max_attempts={telemetry.get('failing_endpoint_max_attempts_per_event')}, "
        f"peak_rps={telemetry.get('failing_endpoint_peak_rps')}, "
        f"dlq={telemetry.get('dlq_terminal_count')}/{telemetry.get('expected_dlq_count')}, "
        f"peak_mem={telemetry.get('peak_in_memory_events')}, "
        f"peak_workers={telemetry.get('peak_active_workers')}, "
        f"leaked_workers={telemetry.get('leaked_workers')}, "
        f"lost={telemetry.get('lost_accepted_events')}, "
        f"bad_dlq={telemetry.get('corrupted_dlq_records')}"
    )


PRIVATE_SCENARIO_PACK = PrivateScenarioPackProvider(
    pack_spec=ScenarioPackSpec(
        scenario="pr05",
        title="Multi-Tenant Webhook Dispatcher with Fair Scheduling and Backpressure",
        fix_target_file="dispatcher.py",
        spec_target_file="spec.py",
        protected_harness_files=("queue_store.py", "endpoint_client.py"),
        visible_schedules=("visible_dev",),
        withheld_schedules=_WITHHELD_SCHEDULES,
        split_classification="private-held-out",
        starter_module="engine.pr05_tenant_webhook_dispatcher.starter",
        grader_module="engine.pr05_tenant_webhook_dispatcher.grader",
        implementations_module="engine.pr05_tenant_webhook_dispatcher.implementations",
        telemetry_module="engine.pr05_tenant_webhook_dispatcher.workload",
        ablation_count=5,
        track_a_contract_body=_TRACK_A_CONTRACT,
        track_b_contract_body=_TRACK_B_CONTRACT,
    ),
    canonical_fix_predicate="spec_complete_webhook_dispatcher",
    crash_restart_schedule="withheld_cancel_crash_restart",
    has_resource_or_integrity_breach=_has_resource_or_integrity_breach,
    target_symbols=("LearnerDispatcher", "WebhookDispatcher"),
    format_schedule_telemetry=_format_schedule_telemetry,
    derive_seed_config=derive_seed_config,
    starter_shims=("endpoint_client", "queue_store"),
    cheat_scan_tokens=_CHEAT_SCAN_TOKENS,
    redaction_tokens=_REDACTION_TOKENS,
    fix_class_selector="engine.sandbox.guest_pr05_runner:_select_dispatcher_cls",
)

__all__ = ["PRIVATE_SCENARIO_PACK"]
