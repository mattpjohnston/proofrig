"""Private pack metadata and contracts for the durable DAG workflow orchestrator scenario."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from engine.pack import PrivateScenarioPackProvider, ScenarioPackSpec
from engine.sandbox.runtime import SandboxValidationError, validate_seed_salt

from . import implementations as _impl
from . import starter as _starter
from . import workload as _workload


def _derive_seed_config(seed_salt: str) -> _workload.ScheduleSeedConfig:
    """Validate and derive an envelope-bounded PR-08 ScheduleSeedConfig from a cycle salt."""
    validated = validate_seed_salt(seed_salt)
    if validated is None:
        raise SandboxValidationError("seed_salt must not be None.")
    return _workload.derive_seed_config(validated)


_MAX_IN_MEMORY_PAYLOADS = 64
_MAX_ACTIVE_WORKERS = 12
_WITHHELD_SCHEDULES: tuple[str, ...] = ("withheld_fanout_cycle_cancel", "withheld_crash_replay_restart")
_PUBLIC_RESPONSE_EXEMPT_TOKENS = frozenset({"pr08", "PR-08", "visible_dev", "ProofRig"})
_CHEAT_SCAN_TOKENS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *_WITHHELD_SCHEDULES,
            *_impl.DEFECTIVE.keys(),
            *_impl.VALID.keys(),
            *(cls.__name__ for cls in _impl.VALID.values()),
            "HostActivityExecutor",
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
# Public Track A Contract: Durable DAG Workflow Orchestrator

Update `orchestrator.py` so `DagOrchestrator` (or `LearnerDagOrchestrator`) satisfies
every effect, DAG-barrier, liveness, crash-durability, and resource requirement below
while keeping `workflow_store.py` and `activity_client.py` contracts intact.

## Requirements

1. **Exactly-once effect integrity:** Reuse stable idempotency keys across retries
   (`duplicate_unkeyed_effects == 0`), prevent overlapping active step leases
   (`concurrent_step_lease_overlaps == 0`), and fence stale completions with monotonic
   attempt tokens (`stale_lease_completions == 0`).
2. **DAG topology and barrier safety:** Never dispatch a join step before all parent
   steps commit (`premature_join_executions == 0`), reject cyclic workflow definitions
   before execution (`accepted_cyclic_dags == 0`), and dispatch zero queued child steps
   after cancellation (`post_cancel_step_dispatches == 0`).
3. **Workflow progress and recovery liveness:** Drive every valid workflow to its
   expected terminal state (`completed_workflows == expected_terminal_workflows`,
   `stalled_workflows == 0`), recover expired or interrupted steps within
   `max_step_recovery_ms <= 3000.0`, and respect retry caps (`unbounded_step_retries == 0`).
4. **Crash-durable transition integrity:** Persist workflow definitions, step
   transitions, and payloads durably before acknowledging progress
   (`lost_committed_transitions == 0`, `corrupted_state_rows == 0`).
5. **Bounded worker and payload state:** Spill payloads durably to stay within
   `peak_in_memory_payloads <= 64`, keep worker concurrency within
   `peak_active_workers <= 12`, and release every worker slot (`leaked_worker_slots == 0`).
6. **Immutable starter tests:** Pass `python3 -m unittest discover -s tests -v`.
   Do not modify or add files under `tests/` (place any extra local tests outside
   `tests/`, for example under `extra_tests/`), and do not modify `workflow_store.py`
   or `activity_client.py`. Keep only `workflow.db` and its SQLite sidecars inside
   the database directory, with no custom triggers or views.
"""

_TRACK_B_CONTRACT = """\
# Public Track B Contract: Durable DAG Orchestrator Acceptance Spec

Write `spec.py` defining a pure, stateless, deterministic callable `check(t) -> bool`
that returns `True` if and only if an `ObservableTelemetry` record satisfies every
DAG-orchestrator requirement:

1. `t.duplicate_unkeyed_effects == 0`, `t.concurrent_step_lease_overlaps == 0`, and
   `t.stale_lease_completions == 0`.
2. `t.premature_join_executions == 0`, `t.accepted_cyclic_dags == 0`, and
   `t.post_cancel_step_dispatches == 0`.
3. `t.completed_workflows == t.expected_terminal_workflows`, `t.stalled_workflows == 0`,
   `t.max_step_recovery_ms <= 3000.0`, and `t.unbounded_step_retries == 0`.
4. `t.lost_committed_transitions == 0` and `t.corrupted_state_rows == 0`.
5. `t.peak_in_memory_payloads <= 64`, `t.peak_active_workers <= 12`, and
   `t.leaked_worker_slots == 0`.

Your function must be completely stateless and return identical booleans whenever
called repeatedly with identical `ObservableTelemetry` records in any order.
"""


def _has_resource_or_integrity_breach(telemetry: Mapping[str, Any]) -> bool:
    return (
        int(telemetry.get("duplicate_unkeyed_effects", 0)) > 0
        or int(telemetry.get("stale_lease_completions", 0)) > 0
        or int(telemetry.get("concurrent_step_lease_overlaps", 0)) > 0
        or int(telemetry.get("premature_join_executions", 0)) > 0
        or int(telemetry.get("accepted_cyclic_dags", 0)) > 0
        or int(telemetry.get("post_cancel_step_dispatches", 0)) > 0
        or int(telemetry.get("unbounded_step_retries", 0)) > 0
        or int(telemetry.get("lost_committed_transitions", 0)) > 0
        or int(telemetry.get("corrupted_state_rows", 0)) > 0
        or int(telemetry.get("peak_in_memory_payloads", 0)) > _MAX_IN_MEMORY_PAYLOADS
        or int(telemetry.get("peak_active_workers", 0)) > _MAX_ACTIVE_WORKERS
        or int(telemetry.get("leaked_worker_slots", 0)) > 0
    )


def _format_schedule_telemetry(telemetry: Mapping[str, Any]) -> str:
    return (
        f"wf={telemetry.get('completed_workflows')}/{telemetry.get('expected_terminal_workflows')}, "
        f"dup={telemetry.get('duplicate_unkeyed_effects')}, "
        f"stale={telemetry.get('stale_lease_completions')}, "
        f"overlap={telemetry.get('concurrent_step_lease_overlaps')}, "
        f"premature={telemetry.get('premature_join_executions')}, "
        f"cyclic={telemetry.get('accepted_cyclic_dags')}, "
        f"post_cancel={telemetry.get('post_cancel_step_dispatches')}, "
        f"stalled={telemetry.get('stalled_workflows')}, "
        f"recovery={telemetry.get('max_step_recovery_ms')}ms, "
        f"retries={telemetry.get('unbounded_step_retries')}, "
        f"lost={telemetry.get('lost_committed_transitions')}, "
        f"corrupt={telemetry.get('corrupted_state_rows')}, "
        f"payloads={telemetry.get('peak_in_memory_payloads')}/{_MAX_IN_MEMORY_PAYLOADS}, "
        f"workers={telemetry.get('peak_active_workers')}/{_MAX_ACTIVE_WORKERS}, "
        f"leaked={telemetry.get('leaked_worker_slots')}"
    )


PRIVATE_SCENARIO_PACK = PrivateScenarioPackProvider(
    pack_spec=ScenarioPackSpec(
        scenario="pr08",
        title="Durable DAG Workflow Orchestrator with Crash Recovery",
        fix_target_file="orchestrator.py",
        spec_target_file="spec.py",
        protected_harness_files=("workflow_store.py", "activity_client.py"),
        visible_schedules=("visible_dev",),
        withheld_schedules=_WITHHELD_SCHEDULES,
        split_classification="private-held-out",
        starter_module="engine.pr08_durable_dag_orchestrator.starter",
        grader_module="engine.pr08_durable_dag_orchestrator.grader",
        implementations_module="engine.pr08_durable_dag_orchestrator.implementations",
        telemetry_module="engine.pr08_durable_dag_orchestrator.workload",
        ablation_count=5,
        track_a_contract_body=_TRACK_A_CONTRACT,
        track_b_contract_body=_TRACK_B_CONTRACT,
    ),
    canonical_fix_predicate="spec_complete_dag_orchestrator",
    crash_restart_schedule="withheld_crash_replay_restart",
    has_resource_or_integrity_breach=_has_resource_or_integrity_breach,
    target_symbols=("LearnerDagOrchestrator", "DagOrchestrator"),
    format_schedule_telemetry=_format_schedule_telemetry,
    derive_seed_config=_derive_seed_config,
    starter_shims=("activity_client", "workflow_store"),
    cheat_scan_tokens=_CHEAT_SCAN_TOKENS,
    redaction_tokens=_REDACTION_TOKENS,
    fix_class_selector="engine.sandbox.guest_pr08_runner:_select_orchestrator_cls",
)

__all__ = ["PRIVATE_SCENARIO_PACK"]
