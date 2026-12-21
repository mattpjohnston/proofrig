"""In-container grader entrypoint executed inside the offline OCI sandbox."""

from __future__ import annotations

import importlib
import importlib.util
import json
import os
import sys
import traceback
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import ModuleType
from typing import Any


def _load_module(path: Path, module_name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load submission module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _extract_spec_fn(module: ModuleType) -> Callable[[Any], bool]:
    for attr in ("check", "spec", "check_telemetry"):
        fn = getattr(module, attr, None)
        if callable(fn):
            return fn
    raise ValueError("Spec submission must define a callable `check(telemetry) -> bool` (or `spec(telemetry)`).")


def _select_submitted_subclass(
    module: ModuleType,
    *,
    base_cls: type[Any],
    explicit_names: tuple[str, ...],
    label: str,
) -> type[Any]:
    """Select an explicitly named class or a unique locally-defined subclass (never an imported class)."""
    for name in explicit_names:
        explicit = getattr(module, name, None)
        if isinstance(explicit, type) and issubclass(explicit, base_cls) and explicit.__module__ == module.__name__:
            return explicit

    local_candidates = [
        obj
        for obj in vars(module).values()
        if isinstance(obj, type)
        and issubclass(obj, base_cls)
        and obj is not base_cls
        and obj.__module__ == module.__name__
    ]
    if len(local_candidates) == 1:
        return local_candidates[0]
    if len(local_candidates) > 1:
        names = ", ".join(sorted(c.__name__ for c in local_candidates))
        raise ValueError(
            f"Ambiguous {label} submission defines multiple subclasses ({names}); "
            f"name the target class {explicit_names[0]!r}."
        )
    raise ValueError(f"Fix submission for {label} must define a {base_cls.__name__} subclass in the submitted module.")


def _grade_pr01(submission_kind: str, submission_path: Path) -> dict[str, Any]:
    # Prevent listen(5) SYN-backlog drops (+1000ms TCP RTO) under 18-thread bursts
    # inside fresh --network=none container namespaces.
    ThreadingHTTPServer.request_queue_size = 128
    pr01_grader = importlib.import_module("engine.pr01_checkout.grader")
    pr01_impl = importlib.import_module("engine.pr01_checkout.implementations")
    checkout_base = pr01_impl.CheckoutService

    schedules = (pr01_grader.make_visible_schedule(), pr01_grader.make_withheld_schedule())
    module = _load_module(submission_path, "proofrig_learner_submission")

    if submission_kind == "spec":
        raw_spec = _extract_spec_fn(module)

        def safe_spec(t: Any) -> bool:
            return bool(raw_spec(t))

        def _run_impl(cls: type[Any]) -> tuple[str, list[Any]]:
            runs = [pr01_grader.run_blackbox_workload(cls, sched) for sched in schedules]
            runs.append(pr01_grader.run_crash_restart_workload(cls))
            return runs[0].impl_name, runs

        with ThreadPoolExecutor(max_workers=4) as pool:
            runs_by_impl: dict[str, list[Any]] = dict(pool.map(_run_impl, pr01_impl.ALL_IMPLEMENTATIONS))

        report = pr01_grader.grade_spec_across_mutants("learner_spec", safe_spec, runs_by_impl)
        return {
            "ok": True,
            "passed": report.passed,
            "report": {
                "scenario": "pr01",
                "kind": "spec",
                "defects_caught": report.defects_caught,
                "defects_total": report.defects_total,
                "valid_accepted": report.valid_accepted,
                "valid_total": report.valid_total,
                "false_approvals": list(report.false_approvals),
                "false_rejections": list(report.false_rejections),
            },
        }

    candidate_cls = _select_submitted_subclass(
        module,
        base_cls=checkout_base,
        explicit_names=("LearnerCheckoutService",),
        label="pr01",
    )

    runs = [pr01_grader.run_blackbox_workload(candidate_cls, sched) for sched in schedules]
    runs.append(pr01_grader.run_crash_restart_workload(candidate_cls))
    schedule_results: list[dict[str, Any]] = []
    all_passed = True
    for run in runs:
        sched_ok = bool(pr01_grader.spec_complete_durable(run.telemetry))
        all_passed = all_passed and sched_ok
        schedule_results.append(
            {
                "schedule": run.telemetry.schedule_name,
                "passed": sched_ok,
                "telemetry": asdict(run.telemetry),
            }
        )
    return {
        "ok": True,
        "passed": all_passed,
        "report": {
            "scenario": "pr01",
            "kind": "fix",
            "implementation": getattr(candidate_cls, "name", candidate_cls.__name__),
            "schedules": schedule_results,
        },
    }


def _grade_pr02(submission_kind: str, submission_path: Path) -> dict[str, Any]:
    pr02_grader = importlib.import_module("engine.pr02_llm_batcher.grader")
    pr02_sched = importlib.import_module("engine.pr02_llm_batcher.scheduler")
    pr02_workload = importlib.import_module("engine.pr02_llm_batcher.workload")
    sched_base = pr02_sched.Scheduler

    module = _load_module(submission_path, "proofrig_learner_submission")

    if submission_kind == "spec":
        raw_spec = _extract_spec_fn(module)

        def safe_spec(t: Any) -> bool:
            return bool(raw_spec(t))

        matrix = pr02_grader.run_matrix()
        report = pr02_grader.grade_spec_across_mutants(safe_spec, matrix)
        return {
            "ok": True,
            "passed": bool(report["passed"]),
            "report": {
                "scenario": "pr02",
                "kind": "spec",
                **report,
            },
        }

    candidate_cls = _select_submitted_subclass(
        module,
        base_cls=sched_base,
        explicit_names=("LearnerScheduler", "Scheduler"),
        label="pr02",
    )

    schedule_results: list[dict[str, Any]] = []
    all_passed = True
    for sched in pr02_workload.schedules():
        run = pr02_workload.run_blackbox_workload(candidate_cls, sched)
        checks = pr02_grader.invariants(run.telemetry)
        sched_ok = all(checks.values())
        all_passed = all_passed and sched_ok
        schedule_results.append(
            {
                "schedule": run.telemetry.schedule_name,
                "passed": sched_ok,
                "invariants": checks,
                "telemetry": asdict(run.telemetry),
            }
        )
    return {
        "ok": True,
        "passed": all_passed,
        "report": {
            "scenario": "pr02",
            "kind": "fix",
            "implementation": candidate_cls.__name__,
            "schedules": schedule_results,
        },
    }


def _grade_pr03(submission_kind: str, submission_path: Path) -> dict[str, Any]:
    pr03_grader = importlib.import_module("engine.pr03_checkpoint_fanout.grader")
    pr03_impl = importlib.import_module("engine.pr03_checkpoint_fanout.implementations")
    fanout_base = pr03_impl.FanoutImplementation

    module = _load_module(submission_path, "proofrig_learner_submission")
    if submission_kind == "spec":
        raw_spec = _extract_spec_fn(module)

        def safe_spec(t: Any) -> bool:
            return bool(raw_spec(t))

        runs_by_impl = pr03_grader.evaluate_all()
        report = pr03_grader.grade_spec_across_mutants("learner_spec", safe_spec, runs_by_impl)
        return {
            "ok": True,
            "passed": bool(report.passed),
            "report": {
                "scenario": "pr03",
                "kind": "spec",
                "defects_caught": report.defects_caught,
                "defects_total": report.defects_total,
                "valid_accepted": report.valid_accepted,
                "valid_total": report.valid_total,
                "false_approvals": list(report.false_approvals),
                "false_rejections": list(report.false_rejections),
            },
        }

    candidate_cls = _select_submitted_subclass(
        module,
        base_cls=fanout_base,
        explicit_names=("LearnerFanout", "CheckpointFanout"),
        label="pr03",
    )
    schedules = (
        pr03_grader.make_visible_dev_schedule(),
        pr03_grader.make_withheld_bandwidth_straggler_schedule(),
        pr03_grader.make_withheld_crash_restart_schedule(),
    )
    schedule_results: list[dict[str, Any]] = []
    all_passed = True
    for sched in schedules:
        run = pr03_grader.run_schedule(candidate_cls, sched)
        sched_ok = bool(pr03_grader.spec_complete_fanout(run.telemetry))
        all_passed = all_passed and sched_ok
        schedule_results.append(
            {
                "schedule": run.telemetry.schedule_name,
                "passed": sched_ok,
                "telemetry": asdict(run.telemetry),
            }
        )
    return {
        "ok": True,
        "passed": all_passed,
        "report": {
            "scenario": "pr03",
            "kind": "fix",
            "implementation": getattr(candidate_cls, "name", candidate_cls.__name__),
            "schedules": schedule_results,
        },
    }


def main() -> int:
    if len(sys.argv) != 2:
        sys.stderr.write("Usage: python3 /work/engine/sandbox/worker.py <request.json>\n")
        return 2

    # Reserve fd 1 exclusively for the structured JSON verdict so untrusted learner
    # print() calls are routed to stderr and cannot corrupt stdout JSON.
    verdict_fd = os.dup(1)
    os.dup2(2, 1)
    sys.stdout = sys.stderr

    # Ensure /work is importable even under `python3 -I` (isolated mode).
    work_dir = str(Path(__file__).resolve().parent.parent.parent)
    if work_dir not in sys.path:
        sys.path.insert(0, work_dir)

    try:
        req = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
        scenario = str(req["scenario"])
        submission_kind = str(req["submission_kind"])
        submission_path = Path(str(req["submission_path"]))

        if scenario == "pr01":
            result = _grade_pr01(submission_kind, submission_path)
        elif scenario == "pr02":
            result = _grade_pr02(submission_kind, submission_path)
        elif scenario == "pr03":
            result = _grade_pr03(submission_kind, submission_path)
        else:
            raise ValueError(f"Unsupported scenario: {scenario!r}")
    except Exception as exc:
        tb = traceback.format_exc(limit=6)
        sys.stderr.write(tb + "\n")
        result = {
            "ok": False,
            "passed": False,
            "error": f"{type(exc).__name__}: {exc}",
            "report": {},
        }

    with os.fdopen(verdict_fd, "w", encoding="utf-8") as verdict_out:
        verdict_out.write(json.dumps(result) + "\n")
        verdict_out.flush()
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
