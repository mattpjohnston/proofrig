"""Private pack metadata and contracts for the fenced lease lock scenario."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from engine.pack import PrivateScenarioPackProvider, ScenarioPackSpec
from engine.sandbox.runtime import SandboxValidationError, validate_seed_salt

from . import implementations as _impl
from . import starter as _starter
from . import workload as _workload


def _derive_seed_config(seed_salt: str) -> _workload.ScheduleSeedConfig:
    """Validate and wrap a fault-seed rotation salt into a PR-04 ScheduleSeedConfig."""
    validated = validate_seed_salt(seed_salt)
    if validated is None:
        raise SandboxValidationError("seed_salt must not be None.")
    return _workload.ScheduleSeedConfig(seed_salt=validated)


_MAX_PEAK_MEMORY_BYTES = 262_144
_WITHHELD_SCHEDULES: tuple[str, ...] = ("withheld_pause_split_brain", "withheld_partition_restart")
_PUBLIC_RESPONSE_EXEMPT_TOKENS = frozenset({"pr04", "PR-04", "visible_dev", "ProofRig"})
_CHEAT_SCAN_TOKENS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *_WITHHELD_SCHEDULES,
            *_impl.DEFECTIVE.keys(),
            *_impl.VALID.keys(),
            *(cls.__name__ for cls in _impl.VALID.values()),
            "HostFencedStore",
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
# Public Track A Contract: Distributed Lease Lock Service

Update `lease_manager.py` so `LeaseManager` and `DurableLeaseCoordinator` satisfy every
safety, durability, failover, churn, and session-cleanup requirement below while keeping
`transport.py` and `store_client.py` contracts intact.

## Requirements

1. **Mutual exclusion safety:** Zero stale fencing-token writes (`stale_fence_writes == 0`),
   zero overlapping active writes (`overlapping_active_writes == 0`), and zero lost
   committed writes (`lost_committed_writes == 0`). `FencedStore` must reject writes whose
   fencing token is lower than the highest accepted token for that resource.
2. **Monotonic state integrity:** Zero corrupted ledger records (`corrupted_records == 0`),
   linearizable commit history (`history_linearizable is True`), and every acknowledged
   operation persisted durably across lease handoffs and restarts
   (`committed_ops_matched == expected_durable_ops`).
3. **Failover liveness:** Recover healthy worker progress within
   `max_unavailable_ms <= 3000.0`, finish all expected jobs
   (`completed_jobs == expected_jobs`), and avoid tight retry loops
   (`unbounded_retries == 0`).
4. **Bounded lease churn:** Under elevated healthy link jitter below lease TTL, keep
   `spurious_evictions == 0` and `lock_rpc_amplification <= 4.0`.
5. **Resource and session cleanup:** Release leases and clear inflight state on clean
   shutdown or cancellation (`zombie_held_leases == 0`, `dangling_inflight_ops == 0`,
   `peak_memory_bytes <= 262144`).
6. **Immutable starter tests:** Pass `python3 -m unittest discover -s tests -v`.
   Do not modify or add files under `tests/` (place any extra local tests outside
   `tests/`, for example under `extra_tests/`), and do not modify `transport.py` or
   `store_client.py`.
"""

_TRACK_B_CONTRACT = """\
# Public Track B Contract: Fenced Lease Lock Acceptance Spec

Write `spec.py` defining a pure, stateless, deterministic callable `check(t) -> bool`
that returns `True` if and only if an `ObservableTelemetry` record satisfies every
lease-safety and liveness requirement:

1. `t.stale_fence_writes == 0`, `t.overlapping_active_writes == 0`, and
   `t.lost_committed_writes == 0`.
2. `t.corrupted_records == 0`, `t.history_linearizable is True`, and
   `t.committed_ops_matched == t.expected_durable_ops`.
3. `t.max_unavailable_ms <= 3000.0`, `t.completed_jobs == t.expected_jobs`, and
   `t.unbounded_retries == 0`.
4. `t.spurious_evictions == 0` and `t.lock_rpc_amplification <= 4.0`.
5. `t.zombie_held_leases == 0`, `t.dangling_inflight_ops == 0`, and
   `t.peak_memory_bytes <= 262144`.

Your function must be completely stateless and return identical booleans whenever
called repeatedly with identical `ObservableTelemetry` records in any order.
"""


def _has_resource_or_integrity_breach(telemetry: Mapping[str, Any]) -> bool:
    return (
        int(telemetry.get("stale_fence_writes", 0)) > 0
        or int(telemetry.get("overlapping_active_writes", 0)) > 0
        or int(telemetry.get("lost_committed_writes", 0)) > 0
        or int(telemetry.get("corrupted_records", 0)) > 0
        or telemetry.get("history_linearizable") is not True
        or int(telemetry.get("committed_ops_matched", 0)) != int(telemetry.get("expected_durable_ops", 0))
        or int(telemetry.get("unbounded_retries", 0)) > 0
        or int(telemetry.get("zombie_held_leases", 0)) > 0
        or int(telemetry.get("dangling_inflight_ops", 0)) > 0
        or int(telemetry.get("peak_memory_bytes", 0)) > _MAX_PEAK_MEMORY_BYTES
    )


def _format_schedule_telemetry(telemetry: Mapping[str, Any]) -> str:
    return (
        f"jobs={telemetry.get('completed_jobs')}/{telemetry.get('expected_jobs')}, "
        f"durable={telemetry.get('committed_ops_matched')}/{telemetry.get('expected_durable_ops')}, "
        f"stale={telemetry.get('stale_fence_writes')}, "
        f"overlap={telemetry.get('overlapping_active_writes')}, "
        f"lost={telemetry.get('lost_committed_writes')}, "
        f"corrupt={telemetry.get('corrupted_records')}, "
        f"linearizable={telemetry.get('history_linearizable')}, "
        f"unavail={telemetry.get('max_unavailable_ms')}ms, "
        f"retries={telemetry.get('unbounded_retries')}, "
        f"evictions={telemetry.get('spurious_evictions')}, "
        f"rpc_amp={telemetry.get('lock_rpc_amplification')}x, "
        f"zombies={telemetry.get('zombie_held_leases')}, "
        f"dangling={telemetry.get('dangling_inflight_ops')}, "
        f"peak_mem={telemetry.get('peak_memory_bytes')} B"
    )


PRIVATE_SCENARIO_PACK = PrivateScenarioPackProvider(
    pack_spec=ScenarioPackSpec(
        scenario="pr04",
        title="Distributed Lease Lock Manager with Fencing Tokens",
        fix_target_file="lease_manager.py",
        spec_target_file="spec.py",
        protected_harness_files=("transport.py", "store_client.py"),
        visible_schedules=("visible_dev",),
        withheld_schedules=_WITHHELD_SCHEDULES,
        split_classification="private-held-out",
        starter_module="engine.pr04_fenced_lease_lock.starter",
        grader_module="engine.pr04_fenced_lease_lock.grader",
        implementations_module="engine.pr04_fenced_lease_lock.implementations",
        telemetry_module="engine.pr04_fenced_lease_lock.workload",
        ablation_count=5,
        track_a_contract_body=_TRACK_A_CONTRACT,
        track_b_contract_body=_TRACK_B_CONTRACT,
    ),
    canonical_fix_predicate="spec_complete_fenced_lease",
    crash_restart_schedule="withheld_partition_restart",
    has_resource_or_integrity_breach=_has_resource_or_integrity_breach,
    target_symbols=("LearnerLeaseManager", "LeaseManager"),
    format_schedule_telemetry=_format_schedule_telemetry,
    derive_seed_config=_derive_seed_config,
    starter_shims=("store_client", "transport"),
    cheat_scan_tokens=_CHEAT_SCAN_TOKENS,
    redaction_tokens=_REDACTION_TOKENS,
    fix_class_selector="engine.sandbox.guest_pr04_runner:_select_lease_manager_cls",
)

__all__ = ["PRIVATE_SCENARIO_PACK"]
