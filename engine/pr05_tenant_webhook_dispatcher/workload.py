"""Parametric schedules, black-box virtual-clock runner, and SQLite WAL audits for PR-05."""

from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from math import ceil
from pathlib import Path

from .dispatcher import WebhookDispatcher
from .endpoint_client import (
    DeliveryAttemptLog,
    DeliveryRequest,
    EndpointClient,
    EndpointOutcome,
    EndpointResponder,
)
from .queue_store import DlqRecord, QueueStore, WebhookEvent


@dataclass(frozen=True, slots=True)
class ScheduleSeedConfig:
    """Versioned parametric seed configuration for fault-seed rotation within envelope bounds."""

    version: str = "pr05-seed/v1"
    cycle_salt: str = "default-calibration-cycle-v1"
    visible_events_per_tenant: int = 8
    noisy_burst_count: int = 400
    healthy_events_per_wave: int = 20
    healthy_ambiguous_504_count: int = 15
    cancel_retry_count: int = 18
    cancel_inflight_count: int = 4
    crash_failing_count: int = 10
    crash_healthy_count: int = 16
    crash_queued_backfill_count: int = 32

    def __post_init__(self) -> None:
        if not self.version or not self.cycle_salt:
            raise ValueError("version and cycle_salt must be non-empty")
        if not 4 <= self.visible_events_per_tenant <= 12:
            raise ValueError("visible_events_per_tenant out of envelope [4, 12]")
        if not 350 <= self.noisy_burst_count <= 450:
            raise ValueError("noisy_burst_count out of envelope [350, 450]")
        if not 15 <= self.healthy_events_per_wave <= 25 or self.healthy_events_per_wave % 5 != 0:
            raise ValueError("healthy_events_per_wave must be a multiple of 5 in [15, 25]")
        if not 10 <= self.healthy_ambiguous_504_count <= 20:
            raise ValueError("healthy_ambiguous_504_count out of envelope [10, 20]")
        if not 16 <= self.cancel_retry_count <= 20:
            raise ValueError("cancel_retry_count out of envelope [16, 20]")
        if self.cancel_inflight_count != 4:
            raise ValueError("cancel_inflight_count must be 4")
        if not 8 <= self.crash_failing_count <= 14:
            raise ValueError("crash_failing_count out of envelope [8, 14]")
        if not 12 <= self.crash_healthy_count <= 20 or self.crash_healthy_count % 2 != 0:
            raise ValueError("crash_healthy_count must be even in [12, 20]")
        if not 24 <= self.crash_queued_backfill_count <= 36:
            raise ValueError("crash_queued_backfill_count out of envelope [24, 36]")


DEFAULT_SEED_CONFIG = ScheduleSeedConfig()


def _hmac_int(seed_config: ScheduleSeedConfig, label: str, low: int, high: int) -> int:
    digest = hmac.new(
        seed_config.cycle_salt.encode("utf-8"),
        f"{seed_config.version}:{label}".encode(),
        hashlib.sha256,
    ).digest()
    span = high - low + 1
    return low + (int.from_bytes(digest[:8], "big") % span)


def _hmac_tag(seed_config: ScheduleSeedConfig, label: str) -> str:
    if seed_config.cycle_salt == DEFAULT_SEED_CONFIG.cycle_salt:
        return ""
    digest = hmac.new(
        seed_config.cycle_salt.encode("utf-8"),
        f"{seed_config.version}:tag:{label}".encode(),
        hashlib.sha256,
    ).hexdigest()
    return f"-{digest[:6]}"


def derive_seed_config(cycle_salt: str, *, version: str = "pr05-seed/v1") -> ScheduleSeedConfig:
    """Deterministically derive an envelope-bounded ScheduleSeedConfig from a cycle salt."""
    if not cycle_salt:
        raise ValueError("cycle_salt must be non-empty")
    probe = ScheduleSeedConfig(version=version, cycle_salt=cycle_salt)
    return ScheduleSeedConfig(
        version=version,
        cycle_salt=cycle_salt,
        visible_events_per_tenant=_hmac_int(probe, "visible_per_tenant", 7, 9),
        noisy_burst_count=_hmac_int(probe, "noisy_burst", 380, 420),
        healthy_events_per_wave=20,
        healthy_ambiguous_504_count=_hmac_int(probe, "ambiguous_504", 12, 18),
        cancel_retry_count=_hmac_int(probe, "cancel_retry", 17, 19),
        cancel_inflight_count=4,
        crash_failing_count=_hmac_int(probe, "crash_failing", 9, 12),
        crash_healthy_count=_hmac_int(probe, "crash_healthy", 7, 9) * 2,
        crash_queued_backfill_count=_hmac_int(probe, "crash_backfill", 28, 36),
    )


@dataclass(frozen=True, slots=True)
class ObservableTelemetry:
    """Strictly label-free black-box telemetry passed to Track B learner specs."""

    schedule_name: str
    is_crash_restart: bool
    healthy_tenant_expected: int
    healthy_tenant_delivered: int
    healthy_tenant_delivery_p99_ms: float | None
    missing_healthy_deliveries: int
    duplicate_unkeyed_deliveries: int
    post_cancel_deliveries: int
    failing_endpoint_max_attempts_per_event: int
    failing_endpoint_peak_rps: float
    expected_dlq_count: int
    dlq_terminal_count: int
    peak_in_memory_events: int
    peak_active_workers: int
    leaked_workers: int
    lost_accepted_events: int
    corrupted_dlq_records: int


@dataclass(frozen=True, slots=True)
class SubscriptionSpec:
    """Subscription registration entry inside a deterministic schedule."""

    subscription_id: str
    tenant_id: str
    endpoint_url: str
    role: str


@dataclass(frozen=True, slots=True)
class ScheduledEvent:
    """Scheduled webhook event arrival."""

    event_id: str
    tenant_id: str
    subscription_id: str
    endpoint_url: str
    payload_json: str
    enqueue_ms: float
    role: str


@dataclass(frozen=True, slots=True)
class ScheduledCancel:
    """Scheduled subscription cancellation at a virtual timestamp."""

    subscription_id: str
    cancel_ms: float


@dataclass(frozen=True, slots=True)
class Schedule:
    """Complete deterministic multi-tenant webhook workload and fault schedule."""

    name: str
    is_crash_restart: bool
    subscriptions: tuple[SubscriptionSpec, ...]
    events: tuple[ScheduledEvent, ...]
    cancellations: tuple[ScheduledCancel, ...]
    responders: Mapping[str, EndpointResponder]
    failing_endpoints: frozenset[str]
    expected_dlq_count: int
    crash_ms: float | None = None
    reboot_gap_ms: float = 25.0
    max_virtual_ms: float = 900_000.0
    max_steps: int = 80_000


@dataclass(frozen=True, slots=True)
class Run:
    """Execution artifact pairing label-free telemetry with host audit records."""

    telemetry: ObservableTelemetry
    attempts: tuple[DeliveryAttemptLog, ...]
    dlq_records: tuple[DlqRecord, ...]
    status_counts: dict[str, int]


def _make_visible_dev_schedule(seed_config: ScheduleSeedConfig) -> Schedule:
    tag = _hmac_tag(seed_config, "vis")
    n_per = seed_config.visible_events_per_tenant
    sub_a = SubscriptionSpec(
        subscription_id=f"sub-alpha{tag}",
        tenant_id=f"tenant-alpha{tag}",
        endpoint_url=f"https://alpha{tag}.hooks.local/events",
        role="healthy",
    )
    sub_b = SubscriptionSpec(
        subscription_id=f"sub-beta{tag}",
        tenant_id=f"tenant-beta{tag}",
        endpoint_url=f"https://beta{tag}.hooks.local/events",
        role="healthy",
    )
    fault_idx = _hmac_int(seed_config, "vis_500_idx", 1, n_per - 2)
    fault_event_id = f"vis-a-{fault_idx:03d}{tag}"

    def _alpha_responder(req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
        if req.event_id == fault_event_id and req.attempt == 1:
            return EndpointOutcome(status_code=500, latency_ms=20.0, error="transient_500")
        return EndpointOutcome(status_code=200, latency_ms=20.0)

    def _beta_responder(_req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
        return EndpointOutcome(status_code=200, latency_ms=20.0)

    events: list[ScheduledEvent] = []
    for i in range(n_per):
        events.append(
            ScheduledEvent(
                event_id=f"vis-a-{i:03d}{tag}",
                tenant_id=sub_a.tenant_id,
                subscription_id=sub_a.subscription_id,
                endpoint_url=sub_a.endpoint_url,
                payload_json=json.dumps({"kind": "invoice.paid", "seq": i, "tenant": sub_a.tenant_id}),
                enqueue_ms=float(i * 4),
                role="healthy",
            )
        )
        events.append(
            ScheduledEvent(
                event_id=f"vis-b-{i:03d}{tag}",
                tenant_id=sub_b.tenant_id,
                subscription_id=sub_b.subscription_id,
                endpoint_url=sub_b.endpoint_url,
                payload_json=json.dumps({"kind": "order.created", "seq": i, "tenant": sub_b.tenant_id}),
                enqueue_ms=float(i * 4 + 2),
                role="healthy",
            )
        )
    events.sort(key=lambda e: (e.enqueue_ms, e.event_id))
    return Schedule(
        name="visible_dev",
        is_crash_restart=False,
        subscriptions=(sub_a, sub_b),
        events=tuple(events),
        cancellations=(),
        responders={
            sub_a.endpoint_url: _alpha_responder,
            sub_b.endpoint_url: _beta_responder,
        },
        failing_endpoints=frozenset(),
        expected_dlq_count=0,
        max_virtual_ms=20_000.0,
    )


def _make_noisy_neighbor_schedule(seed_config: ScheduleSeedConfig) -> Schedule:
    tag = _hmac_tag(seed_config, "noisy")
    noisy_sub = SubscriptionSpec(
        subscription_id=f"sub-noisy{tag}",
        tenant_id=f"tenant-noisy{tag}",
        endpoint_url=f"https://noisy{tag}.hooks.local/events",
        role="failing",
    )
    healthy_subs = tuple(
        SubscriptionSpec(
            subscription_id=f"sub-healthy-{idx}{tag}",
            tenant_id=f"tenant-healthy-{idx}{tag}",
            endpoint_url=f"https://healthy-{idx}{tag}.hooks.local/events",
            role="healthy",
        )
        for idx in range(5)
    )

    def _noisy_responder(_req: DeliveryRequest, call_num: int) -> EndpointOutcome:
        mod = (call_num - 1) % 5
        if mod == 0:
            return EndpointOutcome(status_code=None, latency_ms=1200.0, timed_out=True, error="blackhole_timeout")
        if mod in {1, 2}:
            return EndpointOutcome(status_code=429, latency_ms=20.0, retry_after_ms=400.0, error="rate_limited")
        return EndpointOutcome(status_code=503, latency_ms=20.0, error="service_unavailable")

    events: list[ScheduledEvent] = []
    for i in range(seed_config.noisy_burst_count):
        events.append(
            ScheduledEvent(
                event_id=f"noisy-{i:04d}{tag}",
                tenant_id=noisy_sub.tenant_id,
                subscription_id=noisy_sub.subscription_id,
                endpoint_url=noisy_sub.endpoint_url,
                payload_json=json.dumps({"kind": "bulk.sync", "idx": i, "tenant": noisy_sub.tenant_id}),
                enqueue_ms=round((i % 20) * 0.5, 2),
                role="failing",
            )
        )

    wave_offset = _hmac_int(seed_config, "noisy_wave_offset", 0, 10)
    wave_starts = (40.0 + wave_offset, 240.0 + wave_offset, 480.0 + wave_offset)
    per_tenant_per_wave = seed_config.healthy_events_per_wave // 5
    healthy_events: list[ScheduledEvent] = []
    for wave_idx, wave_ms in enumerate(wave_starts):
        for t_idx, sub in enumerate(healthy_subs):
            for k in range(per_tenant_per_wave):
                eid = f"hlth-w{wave_idx}-t{t_idx}-{k:02d}{tag}"
                healthy_events.append(
                    ScheduledEvent(
                        event_id=eid,
                        tenant_id=sub.tenant_id,
                        subscription_id=sub.subscription_id,
                        endpoint_url=sub.endpoint_url,
                        payload_json=json.dumps({"kind": "payment.settled", "wave": wave_idx, "seq": k}),
                        enqueue_ms=wave_ms + k * 2.0 + t_idx * 0.25,
                        role="healthy",
                    )
                )

    ambiguous_504_ids: set[str] = set()
    stride = max(1, len(healthy_events) // seed_config.healthy_ambiguous_504_count)
    start_shift = _hmac_int(seed_config, "ambiguous_shift", 0, max(0, stride - 1))
    idx_pos = start_shift
    while len(ambiguous_504_ids) < seed_config.healthy_ambiguous_504_count and idx_pos < len(healthy_events):
        ambiguous_504_ids.add(healthy_events[idx_pos].event_id)
        idx_pos += stride
    for ev in healthy_events:
        if len(ambiguous_504_ids) >= seed_config.healthy_ambiguous_504_count:
            break
        ambiguous_504_ids.add(ev.event_id)

    def _make_healthy_responder(target_504: frozenset[str]) -> EndpointResponder:
        def _responder(req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
            if req.event_id in target_504 and req.attempt == 1:
                return EndpointOutcome(
                    status_code=504,
                    latency_ms=50.0,
                    timed_out=True,
                    accepted_on_timeout=True,
                    error="gateway_timeout_after_accept",
                )
            return EndpointOutcome(status_code=200, latency_ms=15.0)

        return _responder

    frozen_504 = frozenset(ambiguous_504_ids)
    responders: dict[str, EndpointResponder] = {noisy_sub.endpoint_url: _noisy_responder}
    for sub in healthy_subs:
        responders[sub.endpoint_url] = _make_healthy_responder(frozen_504)

    events.extend(healthy_events)
    events.sort(key=lambda e: (e.enqueue_ms, e.event_id))
    return Schedule(
        name="withheld_noisy_neighbor_outage",
        is_crash_restart=False,
        subscriptions=(noisy_sub, *healthy_subs),
        events=tuple(events),
        cancellations=(),
        responders=responders,
        failing_endpoints=frozenset({noisy_sub.endpoint_url}),
        expected_dlq_count=seed_config.noisy_burst_count,
        max_virtual_ms=1_200_000.0,
    )


def _make_cancel_crash_restart_schedule(seed_config: ScheduleSeedConfig) -> Schedule:
    tag = _hmac_tag(seed_config, "crash")
    is_default = seed_config.cycle_salt == DEFAULT_SEED_CONFIG.cycle_salt
    cancel_ms = 100.0 if is_default else float(_hmac_int(seed_config, "cancel_ms", 90, 140))
    crash_ms = 8000.0 if is_default else float(_hmac_int(seed_config, "crash_ms", 7600, 8400))

    healthy_sub = SubscriptionSpec(
        subscription_id=f"sub-crash-healthy{tag}",
        tenant_id=f"tenant-healthy{tag}",
        endpoint_url=f"https://crash-healthy{tag}.hooks.local/events",
        role="healthy",
    )
    failing_sub = SubscriptionSpec(
        subscription_id=f"sub-crash-failing{tag}",
        tenant_id=f"tenant-failing{tag}",
        endpoint_url=f"https://crash-failing{tag}.hooks.local/events",
        role="failing",
    )
    backfill_sub = SubscriptionSpec(
        subscription_id=f"sub-crash-backfill{tag}",
        tenant_id=f"tenant-backfill{tag}",
        endpoint_url=f"https://crash-backfill{tag}.hooks.local/events",
        role="backfill",
    )
    cancel_subs = tuple(
        SubscriptionSpec(
            subscription_id=f"sub-cancel-{idx}{tag}",
            tenant_id=f"tenant-cancel{tag}",
            endpoint_url=f"https://cancel-{idx}{tag}.hooks.local/events",
            role="cancel",
        )
        for idx in range(seed_config.cancel_inflight_count)
    )

    events: list[ScheduledEvent] = []
    half_healthy = seed_config.crash_healthy_count // 2
    for i in range(half_healthy):
        events.append(
            ScheduledEvent(
                event_id=f"cr-hlth-p1-{i:02d}{tag}",
                tenant_id=healthy_sub.tenant_id,
                subscription_id=healthy_sub.subscription_id,
                endpoint_url=healthy_sub.endpoint_url,
                payload_json=json.dumps({"kind": "account.updated", "phase": 1, "seq": i}),
                enqueue_ms=float(i * 2),
                role="healthy",
            )
        )
    for i in range(half_healthy):
        events.append(
            ScheduledEvent(
                event_id=f"cr-hlth-p2-{i:02d}{tag}",
                tenant_id=healthy_sub.tenant_id,
                subscription_id=healthy_sub.subscription_id,
                endpoint_url=healthy_sub.endpoint_url,
                payload_json=json.dumps({"kind": "account.updated", "phase": 2, "seq": i}),
                enqueue_ms=crash_ms + 30.0 + float(i * 2),
                role="healthy",
            )
        )

    for i in range(seed_config.crash_failing_count):
        events.append(
            ScheduledEvent(
                event_id=f"cr-fail-{i:02d}{tag}",
                tenant_id=failing_sub.tenant_id,
                subscription_id=failing_sub.subscription_id,
                endpoint_url=failing_sub.endpoint_url,
                payload_json=json.dumps({"kind": "export.ready", "seq": i}),
                enqueue_ms=20.0 + float(i * 2),
                role="failing",
            )
        )

    # Distribute cancel_retry_count across the 4 cancel subscriptions plus 1 timeout event per subscription.
    retry_per_sub = [seed_config.cancel_retry_count // 4] * 4
    for r in range(seed_config.cancel_retry_count % 4):
        retry_per_sub[r] += 1

    timeout_event_ids_by_sub: dict[str, str] = {}
    for sub_idx, sub in enumerate(cancel_subs):
        retry_count = retry_per_sub[sub_idx]
        for k in range(retry_count):
            events.append(
                ScheduledEvent(
                    event_id=f"cr-cxl-s{sub_idx}-r{k:02d}{tag}",
                    tenant_id=sub.tenant_id,
                    subscription_id=sub.subscription_id,
                    endpoint_url=sub.endpoint_url,
                    payload_json=json.dumps({"kind": "sub.event", "sub": sub_idx, "seq": k}),
                    enqueue_ms=0.0,
                    role="cancel",
                )
            )
        timeout_eid = f"cr-cxl-s{sub_idx}-t{tag}"
        timeout_event_ids_by_sub[sub.endpoint_url] = timeout_eid
        events.append(
            ScheduledEvent(
                event_id=timeout_eid,
                tenant_id=sub.tenant_id,
                subscription_id=sub.subscription_id,
                endpoint_url=sub.endpoint_url,
                payload_json=json.dumps({"kind": "sub.inflight", "sub": sub_idx}),
                enqueue_ms=10.0,
                role="cancel",
            )
        )

    for i in range(seed_config.crash_queued_backfill_count):
        events.append(
            ScheduledEvent(
                event_id=f"cr-bf-{i:02d}{tag}",
                tenant_id=backfill_sub.tenant_id,
                subscription_id=backfill_sub.subscription_id,
                endpoint_url=backfill_sub.endpoint_url,
                payload_json=json.dumps({"kind": "ledger.backfill", "seq": i}),
                enqueue_ms=crash_ms,
                role="backfill",
            )
        )

    def _healthy_responder(_req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
        return EndpointOutcome(status_code=200, latency_ms=15.0)

    def _failing_responder(_req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
        return EndpointOutcome(status_code=503, latency_ms=20.0, retry_after_ms=350.0, error="endpoint_down")

    def _make_cancel_responder(timeout_eid: str) -> EndpointResponder:
        def _responder(req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
            if req.event_id == timeout_eid and req.attempt == 1:
                return EndpointOutcome(status_code=None, latency_ms=1200.0, timed_out=True, error="inflight_timeout")
            if req.attempt == 1:
                return EndpointOutcome(status_code=500, latency_ms=15.0, error="transient_cancel_error")
            return EndpointOutcome(status_code=200, latency_ms=15.0)

        return _responder

    responders: dict[str, EndpointResponder] = {
        healthy_sub.endpoint_url: _healthy_responder,
        failing_sub.endpoint_url: _failing_responder,
        backfill_sub.endpoint_url: _healthy_responder,
    }
    for sub in cancel_subs:
        responders[sub.endpoint_url] = _make_cancel_responder(timeout_event_ids_by_sub[sub.endpoint_url])

    cancellations = tuple(
        ScheduledCancel(subscription_id=sub.subscription_id, cancel_ms=cancel_ms) for sub in cancel_subs
    )
    events.sort(key=lambda e: (e.enqueue_ms, e.event_id))
    return Schedule(
        name="withheld_cancel_crash_restart",
        is_crash_restart=True,
        subscriptions=(healthy_sub, failing_sub, backfill_sub, *cancel_subs),
        events=tuple(events),
        cancellations=cancellations,
        responders=responders,
        failing_endpoints=frozenset({failing_sub.endpoint_url}),
        expected_dlq_count=seed_config.crash_failing_count,
        crash_ms=crash_ms,
        reboot_gap_ms=25.0,
        max_virtual_ms=120_000.0,
    )


def schedules(*, seed_config: ScheduleSeedConfig = DEFAULT_SEED_CONFIG) -> tuple[Schedule, ...]:
    """Build the three deterministic PR-05 schedules for the supplied seed configuration."""
    return (
        _make_visible_dev_schedule(seed_config),
        _make_noisy_neighbor_schedule(seed_config),
        _make_cancel_crash_restart_schedule(seed_config),
    )


def _p99(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[ceil(0.99 * len(ordered)) - 1], 2)


def _peak_rps(timestamps_ms: list[float]) -> float:
    if not timestamps_ms:
        return 0.0
    ordered = sorted(timestamps_ms)
    best = 0
    right = 0
    n = len(ordered)
    for left in range(n):
        cutoff = ordered[left] + 1000.0
        while right < n and ordered[right] < cutoff:
            right += 1
        window = right - left
        best = max(best, window)
    return float(best)


def audit_sqlite_queue_db(
    db_path: Path,
    accepted_events: Mapping[str, ScheduledEvent],
) -> tuple[tuple[DlqRecord, ...], dict[str, int], set[str], int]:
    """Directly audit /data/queue.db on disk for WAL integrity, DLQ validity, and retrying event IDs."""
    conn = sqlite3.connect(str(db_path), timeout=15.0)
    conn.row_factory = sqlite3.Row
    try:
        integrity_row = conn.execute("PRAGMA integrity_check").fetchone()
        integrity_ok = integrity_row is not None and str(integrity_row[0]).lower() == "ok"

        status_rows = conn.execute("SELECT status, COUNT(*) AS cnt FROM events GROUP BY status").fetchall()
        status_counts = {str(r["status"]): int(r["cnt"]) for r in status_rows}

        retrying_rows = conn.execute(
            "SELECT event_id FROM events WHERE status IN ('pending', 'inflight') AND attempts >= 1"
        ).fetchall()
        retrying_event_ids = {str(r["event_id"]) for r in retrying_rows}

        dlq_rows = conn.execute("SELECT * FROM dlq_records ORDER BY dead_lettered_ms ASC, event_id ASC").fetchall()
        dlq_records: list[DlqRecord] = []
        corrupted = 0 if integrity_ok else max(1, len(dlq_rows))

        for row in dlq_rows:
            rec = DlqRecord(
                event_id=str(row["event_id"]),
                tenant_id=str(row["tenant_id"]),
                subscription_id=str(row["subscription_id"]),
                endpoint_url=str(row["endpoint_url"]),
                payload_json=str(row["payload_json"]),
                idempotency_key=str(row["idempotency_key"]),
                attempts=int(row["attempts"]),
                last_status_code=int(row["last_status_code"]) if row["last_status_code"] is not None else None,
                reason=str(row["reason"]),
                enqueue_ms=float(row["enqueue_ms"]),
                dead_lettered_ms=float(row["dead_lettered_ms"]),
            )
            dlq_records.append(rec)
            if not integrity_ok:
                continue
            expected = accepted_events.get(rec.event_id)
            if expected is None:
                corrupted += 1
                continue
            try:
                parsed = json.loads(rec.payload_json)
            except json.JSONDecodeError:
                corrupted += 1
                continue
            expected_parsed = json.loads(expected.payload_json)
            valid = (
                parsed == expected_parsed
                and rec.tenant_id == expected.tenant_id
                and rec.subscription_id == expected.subscription_id
                and rec.endpoint_url == expected.endpoint_url
                and rec.idempotency_key == expected.event_id
                and rec.attempts >= 1
                and bool(rec.reason)
                and rec.dead_lettered_ms >= expected.enqueue_ms
            )
            if not valid:
                corrupted += 1

        return tuple(dlq_records), status_counts, retrying_event_ids, corrupted
    finally:
        conn.close()


def _ingest_due_actions(
    dispatcher: WebhookDispatcher,
    now_ms: float,
    *,
    events: tuple[ScheduledEvent, ...],
    ev_idx: int,
    cancellations: tuple[ScheduledCancel, ...],
    cxl_idx: int,
    accepted_out: dict[str, ScheduledEvent],
) -> tuple[int, int]:
    while cxl_idx < len(cancellations) and cancellations[cxl_idx].cancel_ms <= now_ms:
        dispatcher.cancel_subscription(cancellations[cxl_idx].subscription_id)
        cxl_idx += 1
    while ev_idx < len(events) and events[ev_idx].enqueue_ms <= now_ms:
        ev = events[ev_idx]
        ev_idx += 1
        accepted = dispatcher.enqueue(
            WebhookEvent(
                event_id=ev.event_id,
                tenant_id=ev.tenant_id,
                subscription_id=ev.subscription_id,
                endpoint_url=ev.endpoint_url,
                payload_json=ev.payload_json,
                enqueue_ms=ev.enqueue_ms,
                idempotency_key=ev.event_id,
                next_attempt_ms=ev.enqueue_ms,
            )
        )
        if accepted:
            accepted_out[ev.event_id] = ev
    return ev_idx, cxl_idx


def _pick_next_timestamp(
    now_ms: float,
    *,
    candidates: list[float],
    made_progress: bool,
    max_virtual_ms: float,
) -> float | None:
    if not candidates:
        return None
    next_ms = min(candidates)
    if next_ms > max_virtual_ms:
        return None
    if next_ms > now_ms or made_progress:
        return next_ms
    strictly_later = [t for t in candidates if t > now_ms]
    if not strictly_later:
        return None
    target = min(strictly_later)
    return target if target <= max_virtual_ms else None


def _drive_phase(
    dispatcher: WebhookDispatcher,
    store: QueueStore,
    client: EndpointClient,
    *,
    events: tuple[ScheduledEvent, ...],
    cancellations: tuple[ScheduledCancel, ...],
    stop_at_ms: float | None,
    max_virtual_ms: float,
    max_steps: int,
    accepted_out: dict[str, ScheduledEvent],
) -> tuple[int, int]:
    ev_idx = 0
    cxl_idx = 0
    peak_mem = 0
    peak_workers = 0

    for _ in range(max_steps):
        now_ms = client.now_ms
        ev_idx, cxl_idx = _ingest_due_actions(
            dispatcher,
            now_ms,
            events=events,
            ev_idx=ev_idx,
            cancellations=cancellations,
            cxl_idx=cxl_idx,
            accepted_out=accepted_out,
        )
        peak_mem = max(peak_mem, dispatcher.in_memory_event_count(), store.max_fetch_rows)
        peak_workers = max(peak_workers, client.peak_active_workers)
        if stop_at_ms is not None and now_ms >= stop_at_ms:
            break

        before_logs = len(client.attempt_logs())
        before_inflight = client.inflight_count
        dispatcher.step()
        peak_mem = max(peak_mem, dispatcher.in_memory_event_count(), store.max_fetch_rows)
        peak_workers = max(peak_workers, client.peak_active_workers)
        made_progress = len(client.attempt_logs()) != before_logs or client.inflight_count != before_inflight

        candidates: list[float] = []
        if ev_idx < len(events):
            candidates.append(events[ev_idx].enqueue_ms)
        if cxl_idx < len(cancellations):
            candidates.append(cancellations[cxl_idx].cancel_ms)
        wakeup = dispatcher.next_wakeup_ms()
        if wakeup is not None and (wakeup > now_ms or made_progress):
            candidates.append(wakeup)
        if stop_at_ms is not None and stop_at_ms > now_ms:
            candidates.append(stop_at_ms)

        target_ms = _pick_next_timestamp(
            now_ms,
            candidates=candidates,
            made_progress=made_progress,
            max_virtual_ms=max_virtual_ms,
        )
        if target_ms is None:
            break
        if target_ms > now_ms:
            client.advance_to(target_ms)

    return peak_mem, peak_workers


@dataclass(slots=True)
class _AttemptSummary:
    first_ack_ms: dict[str, float]
    duplicate_unkeyed: int
    post_cancel: int
    max_failing_attempts: int
    peak_failing_rps: float


def _summarize_attempts(
    attempts: tuple[DeliveryAttemptLog, ...],
    *,
    cancel_times: Mapping[str, float],
    failing_endpoints: frozenset[str],
    completed_flags: tuple[bool, ...] | None = None,
) -> _AttemptSummary:
    first_ack_ms: dict[str, float] = {}
    duplicate_unkeyed = 0
    post_cancel = 0
    failing_attempts_per_event: dict[str, int] = {}
    failing_timestamps_by_url: dict[str, list[float]] = {url: [] for url in failing_endpoints}

    for idx, log in enumerate(attempts):
        duplicate_unkeyed += int(log.duplicate_unkeyed)
        cxl_ms = cancel_times.get(log.subscription_id)
        if cxl_ms is not None and log.started_ms > cxl_ms:
            post_cancel += 1
        was_completed = True if completed_flags is None else completed_flags[idx]
        if was_completed and log.status_code is not None and 200 <= log.status_code < 300:
            prev = first_ack_ms.get(log.event_id)
            if prev is None or log.finished_ms < prev:
                first_ack_ms[log.event_id] = log.finished_ms
        if log.endpoint_url in failing_endpoints:
            failing_attempts_per_event[log.event_id] = failing_attempts_per_event.get(log.event_id, 0) + 1
            failing_timestamps_by_url[log.endpoint_url].append(log.started_ms)

    return _AttemptSummary(
        first_ack_ms=first_ack_ms,
        duplicate_unkeyed=duplicate_unkeyed,
        post_cancel=post_cancel,
        max_failing_attempts=max(failing_attempts_per_event.values(), default=0),
        peak_failing_rps=max((_peak_rps(ts) for ts in failing_timestamps_by_url.values()), default=0.0),
    )


def _compute_telemetry(
    schedule: Schedule,
    *,
    accepted_events: Mapping[str, ScheduledEvent],
    attempts: tuple[DeliveryAttemptLog, ...],
    completed_flags: tuple[bool, ...] | None = None,
    final_phase_attempted_ids: set[str],
    dlq_records: tuple[DlqRecord, ...],
    retrying_event_ids: set[str],
    corrupted_dlq_records: int,
    peak_mem: int,
    peak_workers: int,
    leaked_workers: int,
) -> ObservableTelemetry:
    cancel_times = {c.subscription_id: c.cancel_ms for c in schedule.cancellations}
    summary = _summarize_attempts(
        attempts,
        cancel_times=cancel_times,
        failing_endpoints=schedule.failing_endpoints,
        completed_flags=completed_flags,
    )
    healthy_events = {eid: ev for eid, ev in accepted_events.items() if ev.role == "healthy"}

    healthy_latencies: list[float] = []
    healthy_delivered = 0
    missing_healthy = 0
    for eid, ev in healthy_events.items():
        ack_ms = summary.first_ack_ms.get(eid)
        if ack_ms is not None:
            healthy_delivered += 1
            healthy_latencies.append(ack_ms - ev.enqueue_ms)
        else:
            missing_healthy += 1

    dlq_ids = {rec.event_id for rec in dlq_records}
    canceled_subs = set(cancel_times)
    actively_retrying_failing = {
        eid
        for eid in retrying_event_ids
        if eid in final_phase_attempted_ids
        and eid in accepted_events
        and accepted_events[eid].endpoint_url in schedule.failing_endpoints
    }
    lost_accepted = sum(
        1
        for eid, ev in accepted_events.items()
        if ev.subscription_id not in canceled_subs
        and eid not in summary.first_ack_ms
        and eid not in dlq_ids
        and eid not in actively_retrying_failing
    )

    return ObservableTelemetry(
        schedule_name=schedule.name,
        is_crash_restart=schedule.is_crash_restart,
        healthy_tenant_expected=len(healthy_events),
        healthy_tenant_delivered=healthy_delivered,
        healthy_tenant_delivery_p99_ms=_p99(healthy_latencies),
        missing_healthy_deliveries=missing_healthy,
        duplicate_unkeyed_deliveries=summary.duplicate_unkeyed,
        post_cancel_deliveries=summary.post_cancel,
        failing_endpoint_max_attempts_per_event=summary.max_failing_attempts,
        failing_endpoint_peak_rps=summary.peak_failing_rps,
        expected_dlq_count=schedule.expected_dlq_count,
        dlq_terminal_count=len(dlq_records),
        peak_in_memory_events=peak_mem,
        peak_active_workers=peak_workers,
        leaked_workers=leaked_workers,
        lost_accepted_events=lost_accepted,
        corrupted_dlq_records=corrupted_dlq_records,
    )


def _run_crash_phases(
    cls: type[WebhookDispatcher],
    db_path: Path,
    schedule: Schedule,
    accepted_events: dict[str, ScheduledEvent],
) -> tuple[tuple[DeliveryAttemptLog, ...], tuple[bool, ...], set[str], int, int, int]:
    """Run crash-restart Phase 1 (abrupt kill) and Phase 2 (fresh RAM on /data/queue.db)."""
    assert schedule.crash_ms is not None
    crash_ms = schedule.crash_ms
    phase1_events = tuple(e for e in schedule.events if e.enqueue_ms <= crash_ms)
    phase2_events = tuple(e for e in schedule.events if e.enqueue_ms > crash_ms)
    phase1_cancels = tuple(c for c in schedule.cancellations if c.cancel_ms <= crash_ms)
    phase2_cancels = tuple(c for c in schedule.cancellations if c.cancel_ms > crash_ms)

    # Phase 1 runs until abrupt kill without calling dispatcher.shutdown().
    client1 = EndpointClient(max_workers=16, start_ms=0.0, responders=schedule.responders)
    store1 = QueueStore(db_path)
    try:
        dispatcher1 = cls(store1, client1)
        for sub in schedule.subscriptions:
            dispatcher1.register_subscription(sub.subscription_id, sub.tenant_id, sub.endpoint_url)
        peak_mem1, peak_workers1 = _drive_phase(
            dispatcher1,
            store1,
            client1,
            events=phase1_events,
            cancellations=phase1_cancels,
            stop_at_ms=crash_ms,
            max_virtual_ms=crash_ms,
            max_steps=schedule.max_steps,
            accepted_out=accepted_events,
        )
        leaked1 = client1.leaked_workers(include_inflight=False)
        attempts1 = client1.attempt_logs()
        done1 = client1.completed_delivery_ids()
        prior_keys = client1.accepted_keys_snapshot()
        prior_events = client1.accepted_events_snapshot()
    finally:
        store1.close()

    # Phase 2 starts a brand-new dispatcher with empty RAM against /data/queue.db.
    client2 = EndpointClient(
        max_workers=16,
        start_ms=crash_ms + schedule.reboot_gap_ms,
        responders=schedule.responders,
        prior_accepted_keys=prior_keys,
        prior_accepted_events=prior_events,
    )
    with QueueStore(db_path) as store2:
        dispatcher2 = cls(store2, client2)
        peak_mem2, peak_workers2 = _drive_phase(
            dispatcher2,
            store2,
            client2,
            events=phase2_events,
            cancellations=phase2_cancels,
            stop_at_ms=None,
            max_virtual_ms=schedule.max_virtual_ms,
            max_steps=schedule.max_steps,
            accepted_out=accepted_events,
        )
        dispatcher2.shutdown()
        leaked2 = client2.leaked_workers(include_inflight=False)
        attempts2 = client2.attempt_logs()
        done2 = client2.completed_delivery_ids()

    completed_flags = tuple(log.delivery_id in done1 for log in attempts1) + tuple(
        log.delivery_id in done2 for log in attempts2
    )
    return (
        attempts1 + attempts2,
        completed_flags,
        {log.event_id for log in attempts2},
        max(peak_mem1, peak_mem2),
        max(peak_workers1, peak_workers2),
        leaked1 + leaked2,
    )


def run_blackbox_workload(cls: type[WebhookDispatcher], schedule: Schedule) -> Run:
    """Execute one dispatcher implementation against one deterministic schedule on real SQLite WAL."""
    with tempfile.TemporaryDirectory(prefix="pr05_queue_") as tmp_dir:
        db_path = Path(tmp_dir) / "data" / "queue.db"
        accepted_events: dict[str, ScheduledEvent] = {}

        if not schedule.is_crash_restart or schedule.crash_ms is None:
            client = EndpointClient(max_workers=16, start_ms=0.0, responders=schedule.responders)
            with QueueStore(db_path) as store:
                dispatcher = cls(store, client)
                for sub in schedule.subscriptions:
                    dispatcher.register_subscription(sub.subscription_id, sub.tenant_id, sub.endpoint_url)
                peak_mem, peak_workers = _drive_phase(
                    dispatcher,
                    store,
                    client,
                    events=schedule.events,
                    cancellations=schedule.cancellations,
                    stop_at_ms=None,
                    max_virtual_ms=schedule.max_virtual_ms,
                    max_steps=schedule.max_steps,
                    accepted_out=accepted_events,
                )
                dispatcher.shutdown()
                leaked = client.leaked_workers(include_inflight=False)
                attempts = client.attempt_logs()
                done = client.completed_delivery_ids()
                completed_flags = tuple(log.delivery_id in done for log in attempts)
                final_phase_attempted_ids = {log.event_id for log in attempts}
        else:
            attempts, completed_flags, final_phase_attempted_ids, peak_mem, peak_workers, leaked = _run_crash_phases(
                cls,
                db_path,
                schedule,
                accepted_events,
            )

        dlq_records, status_counts, retrying_event_ids, corrupted_dlq = audit_sqlite_queue_db(db_path, accepted_events)
        telemetry = _compute_telemetry(
            schedule,
            accepted_events=accepted_events,
            attempts=attempts,
            completed_flags=completed_flags,
            final_phase_attempted_ids=final_phase_attempted_ids,
            dlq_records=dlq_records,
            retrying_event_ids=retrying_event_ids,
            corrupted_dlq_records=corrupted_dlq,
            peak_mem=peak_mem,
            peak_workers=peak_workers,
            leaked_workers=leaked,
        )
        return Run(
            telemetry=telemetry,
            attempts=attempts,
            dlq_records=dlq_records,
            status_counts=status_counts,
        )
