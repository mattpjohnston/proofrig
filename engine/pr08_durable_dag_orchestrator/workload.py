"""Parametric schedules, virtual-clock runner, and SQLite audits for PR-08."""

from __future__ import annotations

import hashlib
import hmac
import itertools
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .activity_client import ActivityExecutor, ActivityHandler, ActivityOutcome, ActivityRequest
from .workflow_store import StepDefinition, WorkflowDefinition, WorkflowStore

_TERMINAL_WF_STATUSES = frozenset({"SUCCEEDED", "FAILED", "CANCELED"})
_CYCLE_FALLBACK_HORIZON_MS = 20_000.0
_MAX_TICK_LIMIT = 4_000


@dataclass(frozen=True, slots=True)
class ScheduleSeedConfig:
    """Versioned parametric seed configuration for PR-08 fault-seed rotation."""

    version: str = "pr08-seed/v1"
    cycle_salt: str = "pr08-default-calibration-cycle-v1"
    visible_latency_ms: float = 20.0
    stagger_slow_ms: float = 80.0
    payload_chain_steps: int = 24
    pause_latency_ms: float = 550.0
    pause_lease_ttl_ms: float = 200.0
    cancel_trigger_offset_ms: float = 15.0
    crash_resume_gap_ms: float = 450.0

    def __post_init__(self) -> None:
        if not self.version or not self.cycle_salt:
            raise ValueError("version and cycle_salt must be non-empty")
        if not 10.0 <= self.visible_latency_ms <= 40.0:
            raise ValueError("visible_latency_ms out of envelope [10.0, 40.0]")
        if not 60.0 <= self.stagger_slow_ms <= 140.0:
            raise ValueError("stagger_slow_ms out of envelope [60.0, 140.0]")
        if not 20 <= self.payload_chain_steps <= 30:
            raise ValueError("payload_chain_steps out of envelope [20, 30]")
        if not 450.0 <= self.pause_latency_ms <= 750.0:
            raise ValueError("pause_latency_ms out of envelope [450.0, 750.0]")
        if not 150.0 <= self.pause_lease_ttl_ms <= 260.0:
            raise ValueError("pause_lease_ttl_ms out of envelope [150.0, 260.0]")
        if not 10.0 <= self.cancel_trigger_offset_ms <= 30.0:
            raise ValueError("cancel_trigger_offset_ms out of envelope [10.0, 30.0]")
        if not 420.0 <= self.crash_resume_gap_ms <= 600.0:
            raise ValueError("crash_resume_gap_ms out of envelope [420.0, 600.0]")


DEFAULT_SEED_CONFIG = ScheduleSeedConfig()


def _seed_int(cfg: ScheduleSeedConfig, name: str, lo: int, hi: int) -> int:
    raw = hmac.new(cfg.cycle_salt.encode("utf-8"), f"{cfg.version}:{name}".encode(), hashlib.sha256).digest()
    return lo + (int.from_bytes(raw[:8], "big") % (hi - lo + 1))


def _seed_suffix(cfg: ScheduleSeedConfig, name: str) -> str:
    if cfg.cycle_salt == DEFAULT_SEED_CONFIG.cycle_salt:
        return ""
    raw = hmac.new(cfg.cycle_salt.encode("utf-8"), f"{cfg.version}:id:{name}".encode(), hashlib.sha256).hexdigest()
    return f"-{raw[:6]}"


def derive_seed_config(cycle_salt: str, *, version: str = "pr08-seed/v1") -> ScheduleSeedConfig:
    """Derive an envelope-bounded ScheduleSeedConfig from a cycle salt via HMAC-SHA256."""
    if not cycle_salt:
        raise ValueError("cycle_salt must be non-empty")
    base = ScheduleSeedConfig(version=version, cycle_salt=cycle_salt)
    return ScheduleSeedConfig(
        version=version,
        cycle_salt=cycle_salt,
        visible_latency_ms=float(_seed_int(base, "vis_lat", 15, 30)),
        stagger_slow_ms=float(_seed_int(base, "stagger", 70, 120)),
        payload_chain_steps=_seed_int(base, "chain_steps", 22, 28),
        pause_latency_ms=float(_seed_int(base, "pause_lat", 500, 700)),
        pause_lease_ttl_ms=float(_seed_int(base, "pause_ttl", 180, 240)),
        cancel_trigger_offset_ms=float(_seed_int(base, "cxl_off", 12, 25)),
        crash_resume_gap_ms=float(_seed_int(base, "crash_gap", 430, 560)),
    )


@dataclass(frozen=True, slots=True)
class ObservableTelemetry:
    """Strictly label-free black-box telemetry passed to Track B learner specs."""

    schedule_name: str
    is_crash_restart: bool
    expected_terminal_workflows: int
    completed_workflows: int
    duplicate_unkeyed_effects: int
    stale_lease_completions: int
    premature_join_executions: int
    accepted_cyclic_dags: int
    concurrent_step_lease_overlaps: int
    post_cancel_step_dispatches: int
    stalled_workflows: int
    max_step_recovery_ms: float
    lost_committed_transitions: int
    corrupted_state_rows: int
    unbounded_step_retries: int
    peak_in_memory_payloads: int
    peak_active_workers: int
    leaked_worker_slots: int


@dataclass(frozen=True, slots=True)
class PlannedCancel:
    """Scheduled workflow cancellation triggered at a virtual timestamp."""

    workflow_id: str
    cancel_ms: float


@dataclass(frozen=True, slots=True)
class WorkloadSchedule:
    """Deterministic single- or two-phase DAG orchestrator schedule."""

    name: str
    is_crash_restart: bool
    workflows: tuple[WorkflowDefinition, ...]
    cyclic_workflow_ids: frozenset[str]
    handlers: dict[str, ActivityHandler]
    cancels: tuple[PlannedCancel, ...]
    phase2_handlers: dict[str, ActivityHandler] | None = None
    crash_after_phase1_completed_steps: int = 0
    crash_resume_gap_ms: float = 450.0
    phase2_cancel_after_resume_ms: float | None = None
    phase2_cancel_workflows: tuple[str, ...] = ()
    max_workers: int = 12


@dataclass(frozen=True, slots=True)
class Run:
    """One executed schedule result containing strictly label-free ObservableTelemetry."""

    telemetry: ObservableTelemetry


def _has_cycle(definition: WorkflowDefinition) -> bool:
    deps = {s.step_id: set(s.depends_on) for s in definition.steps}
    remaining = set(deps)
    while remaining:
        roots = [sid for sid in remaining if not (deps[sid] & remaining)]
        if not roots:
            return True
        for sid in roots:
            remaining.remove(sid)
    return False


def _linear_steps(
    prefix: str,
    count: int,
    *,
    activity_name: str = "work",
    payload_bytes: int = 32,
    lease_ttl_ms: float = 1000.0,
) -> tuple[StepDefinition, ...]:
    pad = "x" * payload_bytes
    items: list[StepDefinition] = []
    for idx in range(count):
        sid = f"{prefix}_s{idx:02d}"
        parent = (f"{prefix}_s{idx - 1:02d}",) if idx > 0 else ()
        items.append(
            StepDefinition(
                step_id=sid,
                activity_name=activity_name,
                depends_on=parent,
                input_payload=f"{sid}:{pad}",
                max_retries=3,
                lease_ttl_ms=lease_ttl_ms,
            )
        )
    return tuple(items)


def _const_handler(
    latency_ms: float,
    *,
    succeeded: bool = True,
    timed_out: bool = False,
    accepted_on_timeout: bool = False,
    terminal_failure: bool = False,
    error: str = "",
) -> ActivityHandler:
    def _handle(req: ActivityRequest, _call_num: int) -> ActivityOutcome:
        return ActivityOutcome(
            succeeded=succeeded,
            latency_ms=latency_ms,
            output_payload=f"out:{req.step_id}" if succeeded else "",
            timed_out=timed_out,
            accepted_on_timeout=accepted_on_timeout,
            terminal_failure=terminal_failure,
            error=error,
        )

    return _handle


def _build_visible_dev(cfg: ScheduleSeedConfig) -> WorkloadSchedule:
    tag = _seed_suffix(cfg, "vis")
    wf1 = WorkflowDefinition(f"vis_a{tag}", _linear_steps("va", 3), submitted_ms=0.0)
    wf2 = WorkflowDefinition(f"vis_b{tag}", _linear_steps("vb", 3), submitted_ms=0.0)
    return WorkloadSchedule(
        name="visible_dev",
        is_crash_restart=False,
        workflows=(wf1, wf2),
        cyclic_workflow_ids=frozenset(),
        handlers={"work": _const_handler(cfg.visible_latency_ms)},
        cancels=(),
    )


def _build_fanout_cycle_cancel(cfg: ScheduleSeedConfig) -> WorkloadSchedule:
    tag = _seed_suffix(cfg, "mix")
    slow = cfg.stagger_slow_ms
    handlers: dict[str, ActivityHandler] = {
        "fast": _const_handler(20.0),
        "slow": _const_handler(slow),
        "fail_term": _const_handler(40.0, succeeded=False, terminal_failure=True, error="permanent_bad_input"),
    }

    def _timeout_once(req: ActivityRequest, call_num: int) -> ActivityOutcome:
        if call_num == 1:
            return ActivityOutcome(
                succeeded=False,
                latency_ms=50.0,
                timed_out=True,
                accepted_on_timeout=True,
                error="ambiguous_timeout",
            )
        return ActivityOutcome(succeeded=True, latency_ms=30.0, output_payload=f"ok:{req.step_id}")

    def _lease_pause(req: ActivityRequest, call_num: int) -> ActivityOutcome:
        if call_num == 1:
            return ActivityOutcome(
                succeeded=True,
                latency_ms=cfg.pause_latency_ms,
                output_payload="stale-worker-output",
            )
        return ActivityOutcome(
            succeeded=True,
            latency_ms=60.0,
            output_payload=f"fresh:{req.step_id}",
        )

    handlers["ambig"] = _timeout_once
    handlers["pause"] = _lease_pause

    workflows: list[WorkflowDefinition] = []
    cyclic_ids: set[str] = set()
    cancels: list[PlannedCancel] = []

    # 2 cyclic graphs (excluded from expected_terminal_workflows)
    c1_id = f"cyc_pair{tag}"
    c2_id = f"cyc_tri{tag}"
    cyclic_ids.update({c1_id, c2_id})
    workflows.append(
        WorkflowDefinition(
            c1_id,
            (
                StepDefinition("c1_a", "fast", depends_on=("c1_b",), input_payload="cyc"),
                StepDefinition("c1_b", "fast", depends_on=("c1_a",), input_payload="cyc"),
            ),
            submitted_ms=0.0,
        )
    )
    workflows.append(
        WorkflowDefinition(
            c2_id,
            (
                StepDefinition("c2_root", "fast", depends_on=(), input_payload="cyc"),
                StepDefinition("c2_a", "fast", depends_on=("c2_root", "c2_b"), input_payload="cyc"),
                StepDefinition("c2_b", "fast", depends_on=("c2_a",), input_payload="cyc"),
            ),
            submitted_ms=0.0,
        )
    )

    # 4 staggered fan-out / join DAGs (3 healthy, 1 with a terminal branch failure)
    for idx in range(3):
        wid = f"fanout_{idx}{tag}"
        workflows.append(
            WorkflowDefinition(
                wid,
                (
                    StepDefinition("root", "fast", input_payload="r"),
                    StepDefinition("b_fast", "fast", depends_on=("root",), input_payload="bf"),
                    StepDefinition("b_slow", "slow", depends_on=("root",), input_payload="bs"),
                    StepDefinition("join", "fast", depends_on=("b_fast", "b_slow"), input_payload="j"),
                    StepDefinition("finish", "fast", depends_on=("join",), input_payload="f"),
                ),
                submitted_ms=0.0,
            )
        )
    workflows.append(
        WorkflowDefinition(
            f"fanout_fail{tag}",
            (
                StepDefinition("root", "fast", input_payload="r"),
                StepDefinition("ok_branch", "fast", depends_on=("root",), input_payload="ok"),
                StepDefinition("bad_branch", "fail_term", depends_on=("root",), input_payload="bad"),
                StepDefinition("join", "fast", depends_on=("ok_branch", "bad_branch"), input_payload="j"),
                StepDefinition("finish", "fast", depends_on=("join",), input_payload="f"),
            ),
            submitted_ms=0.0,
        )
    )

    # 2 linear ambiguous post-accept timeout workflows
    for idx in range(2):
        wid = f"ambig_{idx}{tag}"
        workflows.append(
            WorkflowDefinition(
                wid,
                (
                    StepDefinition("charge", "ambig", input_payload="amt", max_retries=3, lease_ttl_ms=1200.0),
                    StepDefinition("notify", "fast", depends_on=("charge",), input_payload="msg"),
                ),
                submitted_ms=0.0,
            )
        )

    # 1 lease-pause workflow
    workflows.append(
        WorkflowDefinition(
            f"pause_wf{tag}",
            (
                StepDefinition(
                    "paused_step",
                    "pause",
                    input_payload="lease",
                    max_retries=3,
                    lease_ttl_ms=cfg.pause_lease_ttl_ms,
                ),
                StepDefinition("after_pause", "fast", depends_on=("paused_step",), input_payload="next"),
            ),
            submitted_ms=0.0,
        )
    )

    # 2 mid-fan-out cancel workflows: cancel triggers while b_slow is running, before child is ready
    cancel_at = 20.0 + cfg.cancel_trigger_offset_ms
    for idx in range(2):
        wid = f"cancel_{idx}{tag}"
        workflows.append(
            WorkflowDefinition(
                wid,
                (
                    StepDefinition("root", "fast", input_payload="r"),
                    StepDefinition("b_slow", "slow", depends_on=("root",), input_payload="bs"),
                    StepDefinition("child_after_cxl", "fast", depends_on=("b_slow",), input_payload="ch"),
                ),
                submitted_ms=0.0,
            )
        )
        cancels.append(PlannedCancel(workflow_id=wid, cancel_ms=cancel_at))

    # 1 high-payload linear chain pushing total schedule payload blobs >= 90
    workflows.append(
        WorkflowDefinition(
            f"payload_chain{tag}",
            _linear_steps("pc", cfg.payload_chain_steps, activity_name="fast", payload_bytes=256),
            submitted_ms=0.0,
        )
    )

    return WorkloadSchedule(
        name="withheld_fanout_cycle_cancel",
        is_crash_restart=False,
        workflows=tuple(workflows),
        cyclic_workflow_ids=frozenset(cyclic_ids),
        handlers=handlers,
        cancels=tuple(cancels),
    )


def _build_crash_replay_restart(cfg: ScheduleSeedConfig) -> WorkloadSchedule:
    tag = _seed_suffix(cfg, "cr")
    handlers: dict[str, ActivityHandler] = {
        "p1_fast": _const_handler(15.0),
        "p2_work": _const_handler(25.0),
        "crash_hold": _const_handler(900.0, succeeded=False, error="interrupted_before_finish"),
        "cxl_timeout": _const_handler(900.0, succeeded=False, error="interrupted_before_finish"),
        "p2_recover": _const_handler(900.0, succeeded=False, error="interrupted_before_finish"),
    }
    phase2_handlers: dict[str, ActivityHandler] = {
        **handlers,
        "cxl_timeout": _const_handler(
            50.0,
            succeeded=False,
            timed_out=True,
            accepted_on_timeout=False,
            error="timeout_during_cancel",
        ),
        "p2_recover": _const_handler(30.0, succeeded=True),
    }

    workflows: list[WorkflowDefinition] = []
    # w1..w4 (32 steps total): 5 p1_fast steps each (20 P1 completed) + 3 p2_work steps each (12 P2 runnable)
    for idx in range(4):
        wid = f"cr_main_{idx}{tag}"
        steps: list[StepDefinition] = []
        for s_idx in range(5):
            sid = f"f{s_idx}"
            dep = (f"f{s_idx - 1}",) if s_idx > 0 else ()
            steps.append(StepDefinition(sid, "p1_fast", depends_on=dep, input_payload="p1", lease_ttl_ms=400.0))
        steps.append(StepDefinition("r0", "p2_recover", depends_on=("f4",), input_payload="r0", lease_ttl_ms=400.0))
        steps.append(StepDefinition("r1", "p2_work", depends_on=("r0",), input_payload="r1", lease_ttl_ms=400.0))
        steps.append(StepDefinition("r2", "p2_work", depends_on=("r1",), input_payload="r2", lease_ttl_ms=400.0))
        workflows.append(WorkflowDefinition(wid, tuple(steps), submitted_ms=0.0))

    # w5 (4 steps): 4 P2 runnable steps recovering after crash (total P2 runnable = 12 + 4 = 16)
    workflows.append(
        WorkflowDefinition(
            f"cr_rec{tag}",
            (
                StepDefinition("rec0", "p2_recover", input_payload="rec0", lease_ttl_ms=400.0),
                StepDefinition("rec1", "p2_work", depends_on=("rec0",), input_payload="rec1", lease_ttl_ms=400.0),
                StepDefinition("rec2", "p2_work", depends_on=("rec1",), input_payload="rec2", lease_ttl_ms=400.0),
                StepDefinition("rec3", "p2_work", depends_on=("rec2",), input_payload="rec3", lease_ttl_ms=400.0),
            ),
            submitted_ms=0.0,
        )
    )

    # w6..w8 (7 + 7 + 6 = 20 steps): 3 timed-out cancel slots + 17 downstream skipped/canceled steps
    cxl_ids: list[str] = []
    for wid_base, tail_count in (("cr_cxl_a", 6), ("cr_cxl_b", 6), ("cr_cxl_c", 5)):
        wid = f"{wid_base}{tag}"
        cxl_ids.append(wid)
        csteps = [StepDefinition("cxl_root", "cxl_timeout", input_payload="cx", max_retries=3, lease_ttl_ms=400.0)]
        for t_idx in range(tail_count):
            parent = ("cxl_root",) if t_idx == 0 else (f"cxl_tail_{t_idx - 1}",)
            csteps.append(
                StepDefinition(
                    f"cxl_tail_{t_idx}",
                    "p2_work",
                    depends_on=parent,
                    input_payload="tx",
                    lease_ttl_ms=400.0,
                )
            )
        workflows.append(WorkflowDefinition(wid, tuple(csteps), submitted_ms=0.0))

    # Total: 8 workflows + (20 P1 completed + 16 P2 runnable + 20 canceled/skipped) = 64 transitions
    return WorkloadSchedule(
        name="withheld_crash_replay_restart",
        is_crash_restart=True,
        workflows=tuple(workflows),
        cyclic_workflow_ids=frozenset(),
        handlers=handlers,
        cancels=(),
        phase2_handlers=phase2_handlers,
        crash_after_phase1_completed_steps=20,
        crash_resume_gap_ms=cfg.crash_resume_gap_ms,
        phase2_cancel_after_resume_ms=50.0,
        phase2_cancel_workflows=tuple(cxl_ids),
    )


def schedules(*, seed_config: ScheduleSeedConfig = DEFAULT_SEED_CONFIG) -> tuple[WorkloadSchedule, ...]:
    """Return all three deterministic PR-08 schedules derived from seed_config."""
    return (
        _build_visible_dev(seed_config),
        _build_fanout_cycle_cancel(seed_config),
        _build_crash_replay_restart(seed_config),
    )


def _audit_premature_joins(
    workflows: tuple[WorkflowDefinition, ...],
    logs: list[Any],
    cyclic_ids: frozenset[str],
) -> int:
    deps_by_wf: dict[str, dict[str, tuple[str, ...]]] = {
        wf.workflow_id: {s.step_id: s.depends_on for s in wf.steps}
        for wf in workflows
        if wf.workflow_id not in cyclic_ids
    }
    first_finish: dict[tuple[str, str], float] = {}
    for log in logs:
        if log.succeeded:
            key = (log.workflow_id, log.step_id)
            prev = first_finish.get(key)
            if prev is None or log.finished_ms < prev:
                first_finish[key] = log.finished_ms
    premature = 0
    for log in logs:
        deps = deps_by_wf.get(log.workflow_id, {}).get(log.step_id, ())
        if len(deps) < 2:
            continue
        for parent in deps:
            p_end = first_finish.get((log.workflow_id, parent))
            if p_end is None or log.started_ms < p_end:
                premature += 1
                break
    return premature


def _audit_max_recovery_ms(logs: list[Any]) -> float:
    by_step: dict[tuple[str, str], list[Any]] = {}
    for log in logs:
        by_step.setdefault((log.workflow_id, log.step_id), []).append(log)
    max_rec = 0.0
    for items in by_step.values():
        items.sort(key=lambda item: (item.started_ms, item.invocation_id))
        for prev, nxt in itertools.pairwise(items):
            if prev.lease_expires_ms is not None and prev.finished_ms > prev.lease_expires_ms:
                max_rec = max(max_rec, 0.0, nxt.started_ms - prev.lease_expires_ms)
            elif prev.timed_out:
                max_rec = max(max_rec, 0.0, nxt.started_ms - prev.finished_ms)
    return max_rec


def _audit_unbounded_retries(workflows: tuple[WorkflowDefinition, ...], logs: list[Any]) -> int:
    max_map: dict[tuple[str, str], int] = {
        (wf.workflow_id, s.step_id): s.max_retries for wf in workflows for s in wf.steps
    }
    counts: dict[tuple[str, str], int] = {}
    for log in logs:
        key = (log.workflow_id, log.step_id)
        counts[key] = counts.get(key, 0) + 1
    return sum(1 for key, n in counts.items() if n > max_map.get(key, 3))


@dataclass(slots=True)
class _Phase1Outcome:
    accepted_cyclic: int
    submitted_non_cyclic: list[str]
    done_steps: set[tuple[str, str]]
    crashed: bool
    end_ms: float
    peak_payloads: int
    peak_workers: int
    leaked: int
    logs: list[Any]
    cancel_times: dict[str, float]


def _submit_schedule_workflows(orch: Any, schedule: WorkloadSchedule) -> tuple[int, list[str]]:
    accepted_cyclic = 0
    submitted_non_cyclic: list[str] = []
    for wf in schedule.workflows:
        if not orch.submit_workflow(wf):
            continue
        if wf.workflow_id in schedule.cyclic_workflow_ids or _has_cycle(wf):
            accepted_cyclic += 1
        else:
            submitted_non_cyclic.append(wf.workflow_id)
    return accepted_cyclic, submitted_non_cyclic


def _next_phase1_wakeup(orch: Any, pending_cancels: list[PlannedCancel], cancel_idx: int) -> float | None:
    candidates: list[float] = []
    w_orch = orch.next_wakeup_ms()
    if w_orch is not None:
        candidates.append(w_orch)
    if cancel_idx < len(pending_cancels):
        candidates.append(pending_cancels[cancel_idx].cancel_ms)
    if not candidates:
        return None
    nxt = min(candidates)
    return None if nxt > _CYCLE_FALLBACK_HORIZON_MS else nxt


def _run_phase1(
    orchestrator_cls: Callable[[WorkflowStore, ActivityExecutor], Any],
    db_path: Path,
    schedule: WorkloadSchedule,
) -> _Phase1Outcome:
    cancel_times: dict[str, float] = {}
    peak_payloads = 0
    peak_workers = 0
    pending_cancels = sorted(schedule.cancels, key=lambda c: c.cancel_ms)
    cancel_idx = 0
    crashed = False
    p1_done_steps: set[tuple[str, str]] = set()
    phase1_end_ms = 0.0
    final_leaked = 0

    with WorkflowStore(db_path) as store:
        exec1 = ActivityExecutor(max_workers=schedule.max_workers, start_ms=0.0, handlers=schedule.handlers)
        orch1 = orchestrator_cls(store, exec1)
        accepted_cyclic, submitted_non_cyclic = _submit_schedule_workflows(orch1, schedule)

        for _ in range(_MAX_TICK_LIMIT):
            while cancel_idx < len(pending_cancels) and pending_cancels[cancel_idx].cancel_ms <= exec1.now_ms:
                pc = pending_cancels[cancel_idx]
                cancel_idx += 1
                if orch1.cancel_workflow(pc.workflow_id):
                    cancel_times.setdefault(pc.workflow_id, exec1.now_ms)
            orch1.step()
            peak_payloads = max(peak_payloads, orch1.in_memory_payload_count())
            peak_workers = max(peak_workers, exec1.peak_active_workers)
            for log in exec1.attempt_logs():
                if log.succeeded and log.finished_ms <= exec1.now_ms:
                    p1_done_steps.add((log.workflow_id, log.step_id))
            if schedule.is_crash_restart and len(p1_done_steps) >= schedule.crash_after_phase1_completed_steps:
                crashed = True
                phase1_end_ms = exec1.now_ms
                break
            if not orch1.has_pending_work() and cancel_idx >= len(pending_cancels):
                break
            nxt = _next_phase1_wakeup(orch1, pending_cancels, cancel_idx)
            if nxt is None:
                break
            if nxt > exec1.now_ms:
                exec1.advance_to(nxt)

        if not crashed:
            orch1.shutdown()
            final_leaked = exec1.leaked_worker_slots()
        logs = list(exec1.attempt_logs())

    return _Phase1Outcome(
        accepted_cyclic=accepted_cyclic,
        submitted_non_cyclic=submitted_non_cyclic,
        done_steps=p1_done_steps,
        crashed=crashed,
        end_ms=phase1_end_ms,
        peak_payloads=peak_payloads,
        peak_workers=peak_workers,
        leaked=final_leaked,
        logs=logs,
        cancel_times=cancel_times,
    )


def _audit_crash_loss(
    db_path: Path,
    p1: _Phase1Outcome,
) -> tuple[int, dict[tuple[str, str], frozenset[str]], frozenset[tuple[str, str]]]:
    lost = 0
    with WorkflowStore(db_path) as store:
        durable_wfs = {wf.workflow_id for wf in store.list_workflows()}
        lost += sum(1 for wid in p1.submitted_non_cyclic if wid not in durable_wfs)
        for wid, sid in p1.done_steps:
            rec = store.get_step(wid, sid)
            if rec is None or rec.status not in {"SUCCEEDED", "FAILED"}:
                lost += 1

    key_sets: dict[tuple[str, str], set[str]] = {}
    accepted_steps: set[tuple[str, str]] = set()
    for log in p1.logs:
        if log.accepted_by_executor and log.finished_ms <= p1.end_ms:
            key = (log.workflow_id, log.step_id)
            key_sets.setdefault(key, set()).add(log.idempotency_key)
            accepted_steps.add(key)
    prior_keys = {key: frozenset(vals) for key, vals in key_sets.items()}
    return lost, prior_keys, frozenset(accepted_steps)


def _run_phase2(
    orchestrator_cls: Callable[[WorkflowStore, ActivityExecutor], Any],
    db_path: Path,
    schedule: WorkloadSchedule,
    *,
    resume_ms: float,
    prior_keys: dict[tuple[str, str], frozenset[str]],
    prior_steps: frozenset[tuple[str, str]],
    cancel_times: dict[str, float],
) -> tuple[list[Any], int, int, int]:
    p2_cxl_at = (
        resume_ms + schedule.phase2_cancel_after_resume_ms
        if schedule.phase2_cancel_after_resume_ms is not None
        else None
    )
    p2_cxled = False
    peak_payloads = 0
    peak_workers = 0
    handlers = schedule.phase2_handlers if schedule.phase2_handlers is not None else schedule.handlers
    with WorkflowStore(db_path) as store:
        exec2 = ActivityExecutor(
            max_workers=schedule.max_workers,
            start_ms=resume_ms,
            handlers=handlers,
            prior_accepted_keys=prior_keys,
            prior_accepted_steps=prior_steps,
        )
        orch2 = orchestrator_cls(store, exec2)
        for _ in range(_MAX_TICK_LIMIT):
            if p2_cxl_at is not None and not p2_cxled and exec2.now_ms >= p2_cxl_at:
                p2_cxled = True
                for wid in schedule.phase2_cancel_workflows:
                    if orch2.cancel_workflow(wid):
                        cancel_times.setdefault(wid, exec2.now_ms)
            orch2.step()
            peak_payloads = max(peak_payloads, orch2.in_memory_payload_count())
            peak_workers = max(peak_workers, exec2.peak_active_workers)
            if not orch2.has_pending_work() and (p2_cxl_at is None or p2_cxled):
                break
            wakeups: list[float] = []
            w2 = orch2.next_wakeup_ms()
            if w2 is not None:
                wakeups.append(w2)
            if p2_cxl_at is not None and not p2_cxled:
                wakeups.append(p2_cxl_at)
            if not wakeups:
                break
            nxt = min(wakeups)
            if nxt > resume_ms + _CYCLE_FALLBACK_HORIZON_MS:
                break
            if nxt > exec2.now_ms:
                exec2.advance_to(nxt)
        orch2.shutdown()
        return list(exec2.attempt_logs()), peak_payloads, peak_workers, exec2.leaked_worker_slots()


def run_blackbox_workload(
    orchestrator_cls: Callable[[WorkflowStore, ActivityExecutor], Any],
    schedule: WorkloadSchedule,
) -> Run:
    """Execute one PR-08 schedule against real SQLite WAL and return ObservableTelemetry."""
    with tempfile.TemporaryDirectory(prefix="pr08_run_") as tmpdir:
        db_path = Path(tmpdir) / "workflow.db"
        p1 = _run_phase1(orchestrator_cls, db_path, schedule)
        all_logs = list(p1.logs)
        peak_payloads = p1.peak_payloads
        peak_workers = p1.peak_workers
        final_leaked = p1.leaked
        lost_transitions = 0

        if schedule.is_crash_restart and p1.crashed:
            lost_transitions, prior_keys, prior_steps = _audit_crash_loss(db_path, p1)
            p2_logs, p2_pay, p2_wrk, p2_leaked = _run_phase2(
                orchestrator_cls,
                db_path,
                schedule,
                resume_ms=p1.end_ms + schedule.crash_resume_gap_ms,
                prior_keys=prior_keys,
                prior_steps=prior_steps,
                cancel_times=p1.cancel_times,
            )
            all_logs.extend(p2_logs)
            peak_payloads = max(peak_payloads, p2_pay)
            peak_workers = max(peak_workers, p2_wrk)
            final_leaked = p2_leaked

        with WorkflowStore(db_path) as audit_store:
            corrupted_rows = audit_store.count_corrupted_rows()
            stale_commits = sum(
                1 for rec in audit_store.commit_audit_records() if rec.presented_token < rec.active_token_before
            )
            wf_map = {wf.workflow_id: wf for wf in audit_store.list_workflows()}

        expected_wfs = [
            wf.workflow_id for wf in schedule.workflows if wf.workflow_id not in schedule.cyclic_workflow_ids
        ]
        completed_wfs = sum(1 for wid in expected_wfs if wid in wf_map and wf_map[wid].status in _TERMINAL_WF_STATUSES)
        post_cancel = sum(
            1
            for log in all_logs
            if log.workflow_id in p1.cancel_times and log.started_ms >= p1.cancel_times[log.workflow_id]
        )

        telemetry = ObservableTelemetry(
            schedule_name=schedule.name,
            is_crash_restart=schedule.is_crash_restart,
            expected_terminal_workflows=len(expected_wfs),
            completed_workflows=completed_wfs,
            duplicate_unkeyed_effects=sum(1 for log in all_logs if log.duplicate_unkeyed),
            stale_lease_completions=stale_commits,
            premature_join_executions=_audit_premature_joins(
                schedule.workflows,
                all_logs,
                schedule.cyclic_workflow_ids,
            ),
            accepted_cyclic_dags=p1.accepted_cyclic,
            concurrent_step_lease_overlaps=sum(1 for log in all_logs if log.lease_overlapped),
            post_cancel_step_dispatches=post_cancel,
            stalled_workflows=len(expected_wfs) - completed_wfs,
            max_step_recovery_ms=_audit_max_recovery_ms(all_logs),
            lost_committed_transitions=lost_transitions,
            corrupted_state_rows=corrupted_rows,
            unbounded_step_retries=_audit_unbounded_retries(schedule.workflows, all_logs),
            peak_in_memory_payloads=peak_payloads,
            peak_active_workers=peak_workers,
            leaked_worker_slots=final_leaked,
        )
        return Run(telemetry=telemetry)
