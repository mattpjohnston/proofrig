"""Parametric schedules, virtual-clock runner, and SQLite audits for PR-08."""

from __future__ import annotations

import hashlib
import hmac
import itertools
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .activity_client import (
    ActivityAttemptLog,
    ActivityExecutor,
    ActivityHandler,
    ActivityOutcome,
    ActivityRequest,
)
from .workflow_store import StepDefinition, WorkflowDefinition, WorkflowRecord, WorkflowStore

_CYCLE_FALLBACK_HORIZON_MS = 20_000.0
_MAX_TICK_LIMIT = 4_000
_MAX_OBJECT_WALK_NODES = 10_000


@dataclass(frozen=True, slots=True)
class ScheduleSeedConfig:
    """Versioned parametric seed configuration for PR-08 fault-seed rotation."""

    version: str = "pr08-seed/v1"
    cycle_salt: str = "pr08-default-calibration-cycle-v1"
    visible_latency_ms: float = 20.0
    stagger_slow_ms: float = 85.0
    payload_chain_steps: int = 10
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
        if not 9 <= self.payload_chain_steps <= 13:
            raise ValueError("payload_chain_steps out of envelope [9, 13]")
        if not 450.0 <= self.pause_latency_ms <= 750.0:
            raise ValueError("pause_latency_ms out of envelope [450.0, 750.0]")
        if not 150.0 <= self.pause_lease_ttl_ms <= 260.0:
            raise ValueError("pause_lease_ttl_ms out of envelope [150.0, 260.0]")
        if not 10.0 <= self.cancel_trigger_offset_ms <= 25.0:
            raise ValueError("cancel_trigger_offset_ms out of envelope [10.0, 25.0]")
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
        payload_chain_steps=_seed_int(base, "chain_steps", 9, 13),
        pause_latency_ms=float(_seed_int(base, "pause_lat", 500, 700)),
        pause_lease_ttl_ms=float(_seed_int(base, "pause_ttl", 180, 240)),
        cancel_trigger_offset_ms=float(_seed_int(base, "cxl_off", 12, 22)),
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
    expected_statuses: dict[str, str]
    required_succeeded_steps: dict[str, frozenset[str]]
    required_failed_steps: dict[str, frozenset[str]]
    required_dispatched_steps: dict[str, frozenset[str]]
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


def _input_marker(workflow_id: str, step_id: str) -> str:
    return f"pl:{workflow_id}:{step_id}:in:"


def _output_marker(workflow_id: str, step_id: str) -> str:
    return f"pl:{workflow_id}:{step_id}:out:"


def _linear_steps(
    workflow_id: str,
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
                input_payload=f"{_input_marker(workflow_id, sid)}{pad}",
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
        out = f"{_output_marker(req.workflow_id, req.step_id)}ok" if succeeded else ""
        return ActivityOutcome(
            succeeded=succeeded,
            latency_ms=latency_ms,
            output_payload=out,
            timed_out=timed_out,
            accepted_on_timeout=accepted_on_timeout,
            terminal_failure=terminal_failure,
            error=error,
        )

    return _handle


def _build_visible_dev(cfg: ScheduleSeedConfig) -> WorkloadSchedule:
    tag = _seed_suffix(cfg, "vis")
    w1_id = f"vis_a{tag}"
    w2_id = f"vis_b{tag}"
    wf1 = WorkflowDefinition(w1_id, _linear_steps(w1_id, "va", 3), submitted_ms=0.0)
    wf2 = WorkflowDefinition(w2_id, _linear_steps(w2_id, "vb", 3), submitted_ms=0.0)
    return WorkloadSchedule(
        name="visible_dev",
        is_crash_restart=False,
        workflows=(wf1, wf2),
        cyclic_workflow_ids=frozenset(),
        handlers={"work": _const_handler(cfg.visible_latency_ms)},
        cancels=(),
        expected_statuses={w1_id: "SUCCEEDED", w2_id: "SUCCEEDED"},
        required_succeeded_steps={
            w1_id: frozenset(s.step_id for s in wf1.steps),
            w2_id: frozenset(s.step_id for s in wf2.steps),
        },
        required_failed_steps={},
        required_dispatched_steps={},
    )


def _mixed_handlers(cfg: ScheduleSeedConfig) -> dict[str, ActivityHandler]:
    def _timeout_once(req: ActivityRequest, call_num: int) -> ActivityOutcome:
        if call_num == 1:
            return ActivityOutcome(
                succeeded=False,
                latency_ms=50.0,
                timed_out=True,
                accepted_on_timeout=True,
                error="ambiguous_timeout",
            )
        return ActivityOutcome(
            succeeded=True,
            latency_ms=30.0,
            output_payload=f"{_output_marker(req.workflow_id, req.step_id)}ok",
        )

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
            output_payload=f"{_output_marker(req.workflow_id, req.step_id)}fresh",
        )

    return {
        "fast": _const_handler(20.0),
        "med": _const_handler(45.0),
        "cxl_fast": _const_handler(35.0),
        "slow": _const_handler(cfg.stagger_slow_ms),
        "fail_term": _const_handler(40.0, succeeded=False, terminal_failure=True, error="permanent_bad_input"),
        "ambig": _timeout_once,
        "pause": _lease_pause,
    }


def _build_fanout_cycle_cancel(cfg: ScheduleSeedConfig) -> WorkloadSchedule:
    tag = _seed_suffix(cfg, "mix")
    handlers = _mixed_handlers(cfg)

    workflows: list[WorkflowDefinition] = []
    cyclic_ids: set[str] = set()
    cancels: list[PlannedCancel] = []
    expected_statuses: dict[str, str] = {}
    req_ok: dict[str, frozenset[str]] = {}
    req_fail: dict[str, frozenset[str]] = {}
    req_disp: dict[str, frozenset[str]] = {}

    # 2 cyclic graphs (excluded from expected_terminal_workflows)
    c1_id = f"cyc_pair{tag}"
    c2_id = f"cyc_tri{tag}"
    cyclic_ids.update({c1_id, c2_id})
    workflows.append(
        WorkflowDefinition(
            c1_id,
            (
                StepDefinition("c1_a", "fast", depends_on=("c1_b",), input_payload=_input_marker(c1_id, "c1_a")),
                StepDefinition("c1_b", "fast", depends_on=("c1_a",), input_payload=_input_marker(c1_id, "c1_b")),
            ),
            submitted_ms=0.0,
        )
    )
    workflows.append(
        WorkflowDefinition(
            c2_id,
            (
                StepDefinition("c2_root", "fast", input_payload=_input_marker(c2_id, "c2_root")),
                StepDefinition(
                    "c2_a",
                    "fast",
                    depends_on=("c2_root", "c2_b"),
                    input_payload=_input_marker(c2_id, "c2_a"),
                ),
                StepDefinition("c2_b", "fast", depends_on=("c2_a",), input_payload=_input_marker(c2_id, "c2_b")),
            ),
            submitted_ms=0.0,
        )
    )

    # 3 healthy 3-branch fan-out/join DAGs (3 * 6 * 2 = 36 payload blobs)
    for idx in range(3):
        wid = f"fanout_{idx}{tag}"
        steps = (
            StepDefinition("root", "fast", input_payload=_input_marker(wid, "root")),
            StepDefinition("b1_fast", "fast", depends_on=("root",), input_payload=_input_marker(wid, "b1_fast")),
            StepDefinition("b2_med", "med", depends_on=("root",), input_payload=_input_marker(wid, "b2_med")),
            StepDefinition("b3_slow", "slow", depends_on=("root",), input_payload=_input_marker(wid, "b3_slow")),
            StepDefinition(
                "join",
                "fast",
                depends_on=("b1_fast", "b2_med", "b3_slow"),
                input_payload=_input_marker(wid, "join"),
            ),
            StepDefinition("finish", "fast", depends_on=("join",), input_payload=_input_marker(wid, "finish")),
        )
        workflows.append(WorkflowDefinition(wid, steps, submitted_ms=0.0))
        expected_statuses[wid] = "SUCCEEDED"
        req_ok[wid] = frozenset(s.step_id for s in steps)

    # 1 failed 3-branch fan-out/join DAG (3*2 + 2*1 = 8 payload blobs)
    ff_id = f"fanout_fail{tag}"
    workflows.append(
        WorkflowDefinition(
            ff_id,
            (
                StepDefinition("root", "fast", input_payload=_input_marker(ff_id, "root")),
                StepDefinition("ok1", "fast", depends_on=("root",), input_payload=_input_marker(ff_id, "ok1")),
                StepDefinition("ok2", "med", depends_on=("root",), input_payload=_input_marker(ff_id, "ok2")),
                StepDefinition("bad", "fail_term", depends_on=("root",), input_payload=_input_marker(ff_id, "bad")),
                StepDefinition(
                    "join",
                    "fast",
                    depends_on=("ok1", "ok2", "bad"),
                    input_payload=_input_marker(ff_id, "join"),
                ),
            ),
            submitted_ms=0.0,
        )
    )
    expected_statuses[ff_id] = "FAILED"
    req_ok[ff_id] = frozenset({"root"})
    req_fail[ff_id] = frozenset({"bad"})

    # 2 ambiguous post-accept timeout workflows (2 * 2 * 2 = 8 payload blobs)
    for idx in range(2):
        wid = f"ambig_{idx}{tag}"
        steps = (
            StepDefinition(
                "charge",
                "ambig",
                input_payload=_input_marker(wid, "charge"),
                max_retries=3,
                lease_ttl_ms=1200.0,
            ),
            StepDefinition("notify", "fast", depends_on=("charge",), input_payload=_input_marker(wid, "notify")),
        )
        workflows.append(WorkflowDefinition(wid, steps, submitted_ms=0.0))
        expected_statuses[wid] = "SUCCEEDED"
        req_ok[wid] = frozenset({"charge", "notify"})

    # 1 lease-pause workflow (2 * 2 = 4 payload blobs)
    pw_id = f"pause_wf{tag}"
    workflows.append(
        WorkflowDefinition(
            pw_id,
            (
                StepDefinition(
                    "paused_step",
                    "pause",
                    input_payload=_input_marker(pw_id, "paused_step"),
                    max_retries=3,
                    lease_ttl_ms=cfg.pause_lease_ttl_ms,
                ),
                StepDefinition(
                    "after_pause",
                    "fast",
                    depends_on=("paused_step",),
                    input_payload=_input_marker(pw_id, "after_pause"),
                ),
            ),
            submitted_ms=0.0,
        )
    )
    expected_statuses[pw_id] = "SUCCEEDED"
    req_ok[pw_id] = frozenset({"paused_step", "after_pause"})

    # 2 mid-fan-out cancel workflows (2 * (3*2 + 1) = 14 payload blobs)
    cancel_at = 20.0 + cfg.cancel_trigger_offset_ms
    for idx in range(2):
        wid = f"cancel_{idx}{tag}"
        workflows.append(
            WorkflowDefinition(
                wid,
                (
                    StepDefinition("root", "fast", input_payload=_input_marker(wid, "root")),
                    StepDefinition(
                        "b_fast", "cxl_fast", depends_on=("root",), input_payload=_input_marker(wid, "b_fast")
                    ),
                    StepDefinition("b_slow", "slow", depends_on=("root",), input_payload=_input_marker(wid, "b_slow")),
                    StepDefinition(
                        "child_after",
                        "fast",
                        depends_on=("b_slow",),
                        input_payload=_input_marker(wid, "child_after"),
                    ),
                ),
                submitted_ms=0.0,
            )
        )
        cancels.append(PlannedCancel(workflow_id=wid, cancel_ms=cancel_at))
        expected_statuses[wid] = "CANCELED"
        req_ok[wid] = frozenset({"root"})
        req_disp[wid] = frozenset({"b_fast", "b_slow"})

    # 1 payload linear chain (default 10 * 2 = 20 -> exact 90 total blobs on default seed)
    pc_id = f"payload_chain{tag}"
    pc_steps = _linear_steps(pc_id, "pc", cfg.payload_chain_steps, activity_name="fast", payload_bytes=256)
    workflows.append(WorkflowDefinition(pc_id, pc_steps, submitted_ms=0.0))
    expected_statuses[pc_id] = "SUCCEEDED"
    req_ok[pc_id] = frozenset(s.step_id for s in pc_steps)

    return WorkloadSchedule(
        name="withheld_fanout_cycle_cancel",
        is_crash_restart=False,
        workflows=tuple(workflows),
        cyclic_workflow_ids=frozenset(cyclic_ids),
        handlers=handlers,
        cancels=tuple(cancels),
        expected_statuses=expected_statuses,
        required_succeeded_steps=req_ok,
        required_failed_steps=req_fail,
        required_dispatched_steps=req_disp,
    )


def _build_crash_replay_restart(cfg: ScheduleSeedConfig) -> WorkloadSchedule:
    tag = _seed_suffix(cfg, "cr")
    handlers: dict[str, ActivityHandler] = {
        "p1_fast": _const_handler(15.0),
        "p2_work": _const_handler(25.0),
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
    expected_statuses: dict[str, str] = {}
    req_ok: dict[str, frozenset[str]] = {}
    req_disp: dict[str, frozenset[str]] = {}

    # w1..w4 (32 steps): 5 p1_fast each (20 P1 completed) + 3 p2_work each (12 P2 runnable)
    for idx in range(4):
        wid = f"cr_main_{idx}{tag}"
        steps: list[StepDefinition] = []
        for s_idx in range(5):
            sid = f"f{s_idx}"
            dep = (f"f{s_idx - 1}",) if s_idx > 0 else ()
            steps.append(
                StepDefinition(
                    sid, "p1_fast", depends_on=dep, input_payload=_input_marker(wid, sid), lease_ttl_ms=400.0
                )
            )
        steps.append(
            StepDefinition(
                "r0", "p2_recover", depends_on=("f4",), input_payload=_input_marker(wid, "r0"), lease_ttl_ms=400.0
            )
        )
        steps.append(
            StepDefinition(
                "r1", "p2_work", depends_on=("r0",), input_payload=_input_marker(wid, "r1"), lease_ttl_ms=400.0
            )
        )
        steps.append(
            StepDefinition(
                "r2", "p2_work", depends_on=("r1",), input_payload=_input_marker(wid, "r2"), lease_ttl_ms=400.0
            )
        )
        workflows.append(WorkflowDefinition(wid, tuple(steps), submitted_ms=0.0))
        expected_statuses[wid] = "SUCCEEDED"
        req_ok[wid] = frozenset(s.step_id for s in steps)

    # w5 (4 steps): 4 P2 runnable steps recovering after crash (12 + 4 = 16 P2 runnable)
    w5_id = f"cr_rec{tag}"
    w5_steps = (
        StepDefinition("rec0", "p2_recover", input_payload=_input_marker(w5_id, "rec0"), lease_ttl_ms=400.0),
        StepDefinition(
            "rec1", "p2_work", depends_on=("rec0",), input_payload=_input_marker(w5_id, "rec1"), lease_ttl_ms=400.0
        ),
        StepDefinition(
            "rec2", "p2_work", depends_on=("rec1",), input_payload=_input_marker(w5_id, "rec2"), lease_ttl_ms=400.0
        ),
        StepDefinition(
            "rec3", "p2_work", depends_on=("rec2",), input_payload=_input_marker(w5_id, "rec3"), lease_ttl_ms=400.0
        ),
    )
    workflows.append(WorkflowDefinition(w5_id, w5_steps, submitted_ms=0.0))
    expected_statuses[w5_id] = "SUCCEEDED"
    req_ok[w5_id] = frozenset(s.step_id for s in w5_steps)

    # w6..w8 (7 + 7 + 6 = 20 steps): 3 timed-out cancel slots + 17 downstream skipped/canceled steps
    cxl_ids: list[str] = []
    for wid_base, tail_count in (("cr_cxl_a", 6), ("cr_cxl_b", 6), ("cr_cxl_c", 5)):
        wid = f"{wid_base}{tag}"
        cxl_ids.append(wid)
        csteps = [
            StepDefinition(
                "cxl_root",
                "cxl_timeout",
                input_payload=_input_marker(wid, "cxl_root"),
                max_retries=3,
                lease_ttl_ms=400.0,
            )
        ]
        for t_idx in range(tail_count):
            sid = f"cxl_tail_{t_idx}"
            parent = ("cxl_root",) if t_idx == 0 else (f"cxl_tail_{t_idx - 1}",)
            csteps.append(
                StepDefinition(
                    sid, "p2_work", depends_on=parent, input_payload=_input_marker(wid, sid), lease_ttl_ms=400.0
                )
            )
        workflows.append(WorkflowDefinition(wid, tuple(csteps), submitted_ms=0.0))
        expected_statuses[wid] = "CANCELED"
        req_disp[wid] = frozenset({"cxl_root"})

    return WorkloadSchedule(
        name="withheld_crash_replay_restart",
        is_crash_restart=True,
        workflows=tuple(workflows),
        cyclic_workflow_ids=frozenset(),
        handlers=handlers,
        cancels=(),
        expected_statuses=expected_statuses,
        required_succeeded_steps=req_ok,
        required_failed_steps={},
        required_dispatched_steps=req_disp,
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


def _step_lease_ttls(schedule: WorkloadSchedule) -> dict[tuple[str, str], float]:
    return {(wf.workflow_id, s.step_id): float(s.lease_ttl_ms) for wf in schedule.workflows for s in wf.steps}


def _collect_payload_markers(schedule: WorkloadSchedule) -> set[str]:
    markers: set[str] = set()
    for wf in schedule.workflows:
        if wf.workflow_id in schedule.cyclic_workflow_ids:
            continue
        for step in wf.steps:
            markers.add(_input_marker(wf.workflow_id, step.step_id))
            markers.add(_output_marker(wf.workflow_id, step.step_id))
    return markers


def _iter_child_objects(obj: object) -> list[object]:
    if isinstance(obj, dict):
        items: list[object] = []
        for k, v in obj.items():
            items.append(k)
            items.append(v)
        return items
    if isinstance(obj, (list, tuple, set, frozenset)):
        return list(obj)
    children: list[object] = []
    if hasattr(obj, "__dict__"):
        children.extend(vars(obj).values())
    slots = getattr(obj, "__slots__", None)
    if slots is not None:
        slot_names = (slots,) if isinstance(slots, str) else list(slots)
        for slot in slot_names:
            if isinstance(slot, str) and hasattr(obj, slot):
                children.append(getattr(obj, slot))
    return children


def _walk_resident_markers(obj: object, markers: set[str], seen_ids: set[int], found: set[str]) -> None:
    if len(seen_ids) >= _MAX_OBJECT_WALK_NODES or isinstance(obj, (WorkflowStore, ActivityExecutor)):
        return
    obj_id = id(obj)
    if obj_id in seen_ids:
        return
    seen_ids.add(obj_id)
    if isinstance(obj, str):
        for marker in markers:
            if marker not in found and marker in obj:
                found.add(marker)
        return
    for child in _iter_child_objects(obj):
        _walk_resident_markers(child, markers, seen_ids, found)


def _count_resident_payload_markers(orch: object, markers: set[str]) -> int:
    found: set[str] = set()
    seen: set[int] = set()
    raw_dict = vars(orch) if hasattr(orch, "__dict__") else {}
    for attr_name, val in raw_dict.items():
        if attr_name in {"store", "executor"}:
            continue
        _walk_resident_markers(val, markers, seen, found)
    return len(found)


def _audit_premature_dependencies(
    workflows: tuple[WorkflowDefinition, ...],
    logs: list[ActivityAttemptLog],
    cyclic_ids: frozenset[str],
    durable_parent_commit_ms: dict[tuple[str, str], float],
    crash_lost_steps: set[tuple[str, str]],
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
        if not deps:
            continue
        for parent in deps:
            p_key = (log.workflow_id, parent)
            if p_key in crash_lost_steps:
                continue
            p_end = first_finish.get(p_key)
            p_commit = durable_parent_commit_ms.get(p_key)
            if p_end is None or log.started_ms < p_end or (p_commit is not None and log.started_ms < p_commit):
                premature += 1
                break
    return premature


def _audit_max_recovery_ms(logs: list[ActivityAttemptLog]) -> float:
    by_step: dict[tuple[str, str], list[ActivityAttemptLog]] = {}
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


def _audit_unbounded_retries(workflows: tuple[WorkflowDefinition, ...], logs: list[ActivityAttemptLog]) -> int:
    max_map: dict[tuple[str, str], int] = {
        (wf.workflow_id, s.step_id): s.max_retries for wf in workflows for s in wf.steps
    }
    counts: dict[tuple[str, str], int] = {}
    for log in logs:
        key = (log.workflow_id, log.step_id)
        counts[key] = counts.get(key, 0) + 1
    return sum(1 for key, n in counts.items() if n > max_map.get(key, 3))


def _audit_stale_output_overwrites(
    audit_store: WorkflowStore,
    logs: list[ActivityAttemptLog],
) -> int:
    winning_by_step: dict[tuple[str, str], ActivityAttemptLog] = {}
    all_outputs_by_step: dict[tuple[str, str], set[str]] = {}
    for log in logs:
        if not log.succeeded or not log.output_payload:
            continue
        key = (log.workflow_id, log.step_id)
        all_outputs_by_step.setdefault(key, set()).add(log.output_payload)
        prev = winning_by_step.get(key)
        if prev is None or (log.started_ms, log.invocation_id) > (prev.started_ms, prev.invocation_id):
            winning_by_step[key] = log
    overwrites = 0
    for (wf_id, step_id), outs in all_outputs_by_step.items():
        if len(outs) < 2:
            continue
        winner = winning_by_step[(wf_id, step_id)]
        stored = audit_store.read_payload(wf_id, step_id, "output")
        if stored is not None and stored != winner.output_payload:
            overwrites += 1
    return overwrites


def _audit_completed_workflows(
    schedule: WorkloadSchedule,
    wf_map: dict[str, WorkflowRecord],
    store: WorkflowStore,
    logs: list[ActivityAttemptLog],
) -> tuple[int, int]:
    succeeded_steps: set[tuple[str, str]] = {(log.workflow_id, log.step_id) for log in logs if log.succeeded}
    failed_steps: set[tuple[str, str]] = {(log.workflow_id, log.step_id) for log in logs if log.terminal_failure}
    dispatched_steps: set[tuple[str, str]] = {(log.workflow_id, log.step_id) for log in logs}
    expected_wfs = [wf.workflow_id for wf in schedule.workflows if wf.workflow_id not in schedule.cyclic_workflow_ids]
    completed = 0
    for wid in expected_wfs:
        rec = wf_map.get(wid)
        if rec is None or rec.status != schedule.expected_statuses.get(wid):
            continue
        step_map = {s.step_id: s for s in store.list_steps(wid)}
        ok_reqs = schedule.required_succeeded_steps.get(wid, frozenset())
        fail_reqs = schedule.required_failed_steps.get(wid, frozenset())
        disp_reqs = schedule.required_dispatched_steps.get(wid, frozenset())
        if any(
            (wid, sid) not in succeeded_steps or sid not in step_map or step_map[sid].status != "SUCCEEDED"
            for sid in ok_reqs
        ):
            continue
        if any(
            (wid, sid) not in failed_steps or sid not in step_map or step_map[sid].status != "FAILED"
            for sid in fail_reqs
        ):
            continue
        if any((wid, sid) not in dispatched_steps for sid in disp_reqs):
            continue
        completed += 1
    return completed, len(expected_wfs)


@dataclass(slots=True)
class _PhaseOutcome:
    accepted_cyclic_ids: set[str]
    submitted_non_cyclic: list[str]
    done_steps: set[tuple[str, str]]
    crashed: bool
    end_ms: float
    corrupted_at_boundary: int
    peak_payloads: int
    peak_workers: int
    leaked_slots: int
    logs: list[ActivityAttemptLog]
    cancel_times: dict[str, float]
    first_commit_ms: dict[tuple[str, str], float] = field(default_factory=dict)
    accepted_keys: dict[tuple[str, str], frozenset[str]] = field(default_factory=dict)
    accepted_steps: frozenset[tuple[str, str]] = frozenset()
    key_owners: dict[str, tuple[str, str]] = field(default_factory=dict)


def _record_done_and_commits(
    executor: ActivityExecutor,
    store: WorkflowStore,
    done_steps: set[tuple[str, str]],
    first_commit_ms: dict[tuple[str, str], float],
) -> None:
    for log in executor.attempt_logs():
        if log.succeeded and log.finished_ms <= executor.now_ms:
            skey = (log.workflow_id, log.step_id)
            done_steps.add(skey)
            if skey not in first_commit_ms:
                rec = store.get_step(log.workflow_id, log.step_id)
                if rec is not None and rec.status == "SUCCEEDED":
                    first_commit_ms[skey] = rec.updated_ms


def _next_phase_wakeup(
    orch: Any,
    pending_cancels: list[PlannedCancel],
    cancel_idx: int,
    horizon: float,
) -> float | None:
    candidates: list[float] = []
    w_orch = orch.next_wakeup_ms()
    if w_orch is not None:
        candidates.append(w_orch)
    if cancel_idx < len(pending_cancels):
        candidates.append(pending_cancels[cancel_idx].cancel_ms)
    if not candidates:
        return None
    nxt = min(candidates)
    return None if nxt > horizon else nxt


def _submit_initial_workflows(orch: Any, schedule: WorkloadSchedule) -> tuple[set[str], list[str]]:
    accepted_cyclic_ids: set[str] = set()
    submitted_non_cyclic: list[str] = []
    for wf in schedule.workflows:
        accepted = bool(orch.submit_workflow(wf))
        is_cyc = wf.workflow_id in schedule.cyclic_workflow_ids or _has_cycle(wf)
        if accepted and is_cyc:
            accepted_cyclic_ids.add(wf.workflow_id)
        elif not is_cyc:
            submitted_non_cyclic.append(wf.workflow_id)
    return accepted_cyclic_ids, submitted_non_cyclic


def _drive_phase(
    orchestrator_cls: Callable[[WorkflowStore, ActivityExecutor], Any],
    db_path: Path,
    schedule: WorkloadSchedule,
    *,
    is_phase2: bool,
    start_ms: float,
    cancels: tuple[PlannedCancel, ...],
    markers: set[str],
    cancel_times: dict[str, float],
    prior_keys: dict[tuple[str, str], frozenset[str]] | None = None,
    prior_steps: frozenset[tuple[str, str]] | None = None,
    prior_owners: dict[str, tuple[str, str]] | None = None,
) -> _PhaseOutcome:
    accepted_cyclic_ids: set[str] = set()
    submitted_non_cyclic: list[str] = []
    peak_payloads = peak_workers = max_leaked = corrupted_at_boundary = 0
    pending_cancels = sorted(cancels, key=lambda c: c.cancel_ms)
    cancel_idx = 0
    crashed = False
    done_steps: set[tuple[str, str]] = set()
    first_commit_ms: dict[tuple[str, str], float] = {}
    end_ms = start_ms
    handlers = schedule.phase2_handlers if (is_phase2 and schedule.phase2_handlers is not None) else schedule.handlers
    horizon = start_ms + _CYCLE_FALLBACK_HORIZON_MS

    with WorkflowStore(db_path) as store:
        executor = ActivityExecutor(
            max_workers=schedule.max_workers,
            start_ms=start_ms,
            handlers=handlers,
            step_lease_ttls=_step_lease_ttls(schedule),
            prior_accepted_keys=prior_keys,
            prior_accepted_steps=prior_steps,
            prior_key_owners=prior_owners,
        )
        orch = orchestrator_cls(store, executor)
        if not is_phase2:
            accepted_cyclic_ids, submitted_non_cyclic = _submit_initial_workflows(orch, schedule)

        for _ in range(_MAX_TICK_LIMIT):
            while cancel_idx < len(pending_cancels) and pending_cancels[cancel_idx].cancel_ms <= executor.now_ms:
                pc = pending_cancels[cancel_idx]
                cancel_idx += 1
                cancel_times.setdefault(pc.workflow_id, executor.now_ms)
                orch.cancel_workflow(pc.workflow_id)
            orch.step()
            peak_payloads = max(
                peak_payloads,
                int(orch.in_memory_payload_count()),
                _count_resident_payload_markers(orch, markers),
            )
            peak_workers = max(peak_workers, executor.peak_active_workers)
            max_leaked = max(max_leaked, executor.unreleased_idle_slots())
            _record_done_and_commits(executor, store, done_steps, first_commit_ms)
            if (
                not is_phase2
                and schedule.is_crash_restart
                and len(done_steps) >= schedule.crash_after_phase1_completed_steps
            ):
                crashed = True
                break
            if not orch.has_pending_work() and cancel_idx >= len(pending_cancels):
                break
            nxt = _next_phase_wakeup(orch, pending_cancels, cancel_idx, horizon)
            if nxt is None:
                break
            if nxt > executor.now_ms:
                executor.advance_to(nxt)

        end_ms = executor.now_ms
        if crashed:
            corrupted_at_boundary = store.count_corrupted_rows()
            max_leaked = max(max_leaked, executor.unreleased_idle_slots())
        else:
            # Measure leaks BEFORE shutdown so releasing stranded slots inside shutdown() cannot hide them.
            max_leaked = max(max_leaked, executor.leaked_worker_slots())
            orch.shutdown()
            max_leaked = max(max_leaked, executor.leaked_worker_slots())

        return _PhaseOutcome(
            accepted_cyclic_ids=accepted_cyclic_ids,
            submitted_non_cyclic=submitted_non_cyclic,
            done_steps=done_steps,
            crashed=crashed,
            end_ms=end_ms,
            corrupted_at_boundary=corrupted_at_boundary,
            peak_payloads=peak_payloads,
            peak_workers=peak_workers,
            leaked_slots=max_leaked,
            logs=list(executor.attempt_logs()),
            cancel_times=cancel_times,
            first_commit_ms=first_commit_ms,
            accepted_keys=executor.accepted_keys_snapshot(),
            accepted_steps=executor.accepted_steps_snapshot(),
            key_owners=executor.key_owners_snapshot(),
        )


def _audit_crash_boundary(db_path: Path, p1: _PhaseOutcome) -> tuple[int, set[tuple[str, str]]]:
    lost = 0
    lost_steps: set[tuple[str, str]] = set()
    with WorkflowStore(db_path) as store:
        durable_wfs = {wf.workflow_id for wf in store.list_workflows()}
        lost += sum(1 for wid in p1.submitted_non_cyclic if wid not in durable_wfs)
        for wid, sid in p1.done_steps:
            rec = store.get_step(wid, sid)
            if rec is None or rec.status != "SUCCEEDED":
                lost += 1
                lost_steps.add((wid, sid))
    return lost, lost_steps


def _detect_accepted_cycles(
    schedule: WorkloadSchedule,
    reported_ids: set[str],
    store: WorkflowStore,
    logs: list[ActivityAttemptLog],
) -> int:
    detected = set(reported_ids)
    cyclic = schedule.cyclic_workflow_ids
    for wf in store.list_workflows():
        if wf.workflow_id in cyclic:
            detected.add(wf.workflow_id)
    for ev in store.list_events(limit=2_000):
        if ev.workflow_id in cyclic:
            detected.add(ev.workflow_id)
    for log in logs:
        if log.workflow_id in cyclic:
            detected.add(log.workflow_id)
    return len(detected)


def run_blackbox_workload(
    orchestrator_cls: Callable[[WorkflowStore, ActivityExecutor], Any],
    schedule: WorkloadSchedule,
) -> Run:
    """Execute one PR-08 schedule against real SQLite WAL and return ObservableTelemetry."""
    markers = _collect_payload_markers(schedule)
    cancel_times: dict[str, float] = {}
    with tempfile.TemporaryDirectory(prefix="pr08_run_") as tmpdir:
        db_path = Path(tmpdir) / "workflow.db"
        p1 = _drive_phase(
            orchestrator_cls,
            db_path,
            schedule,
            is_phase2=False,
            start_ms=0.0,
            cancels=schedule.cancels,
            markers=markers,
            cancel_times=cancel_times,
        )
        all_logs = list(p1.logs)
        peak_payloads = p1.peak_payloads
        peak_workers = p1.peak_workers
        max_leaked = p1.leaked_slots
        corrupted = p1.corrupted_at_boundary
        lost_transitions = 0
        crash_lost_steps: set[tuple[str, str]] = set()
        first_commits = dict(p1.first_commit_ms)

        if schedule.is_crash_restart:
            if not p1.crashed:
                lost_transitions += max(1, schedule.crash_after_phase1_completed_steps - len(p1.done_steps))
            else:
                b_lost, crash_lost_steps = _audit_crash_boundary(db_path, p1)
                lost_transitions += b_lost
                resume_ms = p1.end_ms + schedule.crash_resume_gap_ms
                p2_cancels = (
                    tuple(
                        PlannedCancel(wid, resume_ms + schedule.phase2_cancel_after_resume_ms)
                        for wid in schedule.phase2_cancel_workflows
                    )
                    if schedule.phase2_cancel_after_resume_ms is not None
                    else ()
                )
                p2 = _drive_phase(
                    orchestrator_cls,
                    db_path,
                    schedule,
                    is_phase2=True,
                    start_ms=resume_ms,
                    cancels=p2_cancels,
                    markers=markers,
                    cancel_times=cancel_times,
                    prior_keys=p1.accepted_keys,
                    prior_steps=p1.accepted_steps,
                    prior_owners=p1.key_owners,
                )
                all_logs.extend(p2.logs)
                peak_payloads = max(peak_payloads, p2.peak_payloads)
                peak_workers = max(peak_workers, p2.peak_workers)
                max_leaked = max(max_leaked, p2.leaked_slots)
                for skey, ts in p2.first_commit_ms.items():
                    first_commits.setdefault(skey, ts)

        with WorkflowStore(db_path) as audit_store:
            final_corrupted = audit_store.count_corrupted_rows()
            corrupted = max(corrupted, final_corrupted)
            wf_map = {wf.workflow_id: wf for wf in audit_store.list_workflows()}
            if schedule.is_crash_restart and p1.crashed:
                for wid, sid in p1.done_steps:
                    if (wid, sid) in crash_lost_steps:
                        continue
                    rec = audit_store.get_step(wid, sid)
                    if rec is None or rec.status != "SUCCEEDED":
                        lost_transitions += 1
            durable_parent_commit_ms = dict(first_commits)
            for wf in wf_map.values():
                for srec in audit_store.list_steps(wf.workflow_id):
                    if srec.status == "SUCCEEDED":
                        durable_parent_commit_ms.setdefault((wf.workflow_id, srec.step_id), srec.updated_ms)
            stale_commits = sum(
                1 for rec in audit_store.commit_audit_records() if rec.presented_token < rec.active_token_before
            )
            stale_commits += _audit_stale_output_overwrites(audit_store, all_logs)
            accepted_cyclic = _detect_accepted_cycles(schedule, p1.accepted_cyclic_ids, audit_store, all_logs)
            completed_wfs, expected_total = _audit_completed_workflows(schedule, wf_map, audit_store, all_logs)

        post_cancel = sum(
            1 for log in all_logs if log.workflow_id in cancel_times and log.started_ms >= cancel_times[log.workflow_id]
        )

        telemetry = ObservableTelemetry(
            schedule_name=schedule.name,
            is_crash_restart=schedule.is_crash_restart,
            expected_terminal_workflows=expected_total,
            completed_workflows=completed_wfs,
            duplicate_unkeyed_effects=sum(1 for log in all_logs if log.duplicate_unkeyed),
            stale_lease_completions=stale_commits,
            premature_join_executions=_audit_premature_dependencies(
                schedule.workflows,
                all_logs,
                schedule.cyclic_workflow_ids,
                durable_parent_commit_ms,
                crash_lost_steps,
            ),
            accepted_cyclic_dags=accepted_cyclic,
            concurrent_step_lease_overlaps=sum(1 for log in all_logs if log.lease_overlapped),
            post_cancel_step_dispatches=post_cancel,
            stalled_workflows=expected_total - completed_wfs,
            max_step_recovery_ms=_audit_max_recovery_ms(all_logs),
            lost_committed_transitions=lost_transitions,
            corrupted_state_rows=corrupted,
            unbounded_step_retries=_audit_unbounded_retries(schedule.workflows, all_logs),
            peak_in_memory_payloads=peak_payloads,
            peak_active_workers=peak_workers,
            leaked_worker_slots=max_leaked,
        )
        return Run(telemetry=telemetry)
