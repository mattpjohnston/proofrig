"""In-container grader entrypoint executed inside the offline OCI sandbox."""

from __future__ import annotations

import importlib
import importlib.util
import json
import os
import sys
import traceback
from collections.abc import Callable
from dataclasses import asdict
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


def _require_bool_verdict(raw: Any) -> bool:
    if not isinstance(raw, bool):
        raise TypeError(f"Spec must return bool, got {type(raw).__name__}")
    return raw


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


def _select_standalone_or_subclass(
    module: ModuleType,
    *,
    base_cls: type[Any],
    explicit_names: tuple[str, ...],
    required_method: str,
    label: str,
) -> type[Any]:
    """Accept a subclass of `base_cls` OR a standalone starter class defining `required_method`."""
    try:
        return _select_submitted_subclass(
            module,
            base_cls=base_cls,
            explicit_names=explicit_names,
            label=label,
        )
    except ValueError:
        pass

    for name in explicit_names:
        explicit = getattr(module, name, None)
        if (
            isinstance(explicit, type)
            and explicit.__module__ == module.__name__
            and callable(getattr(explicit, required_method, None))
        ):
            return explicit

    raise ValueError(f"Fix submission for {label} must define {explicit_names[0]!r} or a {base_cls.__name__} subclass.")


def _install_pr01_starter_shims(pr01_impl: ModuleType) -> None:
    """Allow standalone PR-01 starter `checkout.py` files to import `db`, `stripe_mock`, and `service_base`."""
    pr01_db = importlib.import_module("engine.pr01_checkout.db")
    pr01_stripe = importlib.import_module("engine.pr01_checkout.stripe_mock")
    sys.modules["db"] = pr01_db
    sys.modules["stripe_mock"] = pr01_stripe

    service_base = ModuleType("service_base")
    service_base.__dict__["BoundedSqlitePool"] = pr01_db.BoundedSqlitePool
    for attr in (
        "CheckoutService",
        "CheckoutHttpServer",
        "_BacklogHttpServer",
        "_stripe_post_charge",
        "_stripe_lookup_charges",
    ):
        service_base.__dict__[attr] = getattr(pr01_impl, attr)
    sys.modules["service_base"] = service_base


def _grade_pr01(submission_kind: str, submission_path: Path) -> dict[str, Any]:
    pr01_grader = importlib.import_module("engine.pr01_checkout.grader")
    pr01_impl = importlib.import_module("engine.pr01_checkout.implementations")
    checkout_base = pr01_impl.CheckoutService

    schedules = (pr01_grader.make_visible_schedule(), pr01_grader.make_withheld_schedule())
    if submission_kind == "fix":
        _install_pr01_starter_shims(pr01_impl)
    module = _load_module(submission_path, "proofrig_learner_submission")

    if submission_kind == "spec":
        raw_spec = _extract_spec_fn(module)

        def safe_spec(t: Any) -> bool:
            return _require_bool_verdict(raw_spec(t))

        runs_by_impl = pr01_grader.run_all_implementations(schedules)

        report = pr01_grader.grade_spec_across_mutants("learner_spec", safe_spec, runs_by_impl)
        return {
            "ok": True,
            "passed": report.passed,
            "report": {
                "scenario": "pr01",
                "kind": "spec",
                "consistent": bool(report.consistent),
                "defects_caught": report.defects_caught,
                "defects_total": report.defects_total,
                "valid_accepted": report.valid_accepted,
                "valid_total": report.valid_total,
                "false_approvals": list(report.false_approvals),
                "false_rejections": list(report.false_rejections),
            },
        }

    raw_cls = _select_submitted_subclass(
        module,
        base_cls=checkout_base,
        explicit_names=("LearnerCheckoutService", "CheckoutApp"),
        label="pr01",
    )
    if hasattr(raw_cls, "expected_safe"):
        candidate_cls: type[Any] = raw_cls
    else:

        class _StandaloneCheckoutAdapter(raw_cls):  # type: ignore[misc]
            name = getattr(raw_cls, "name", raw_cls.__name__)
            expected_safe = True

        candidate_cls = _StandaloneCheckoutAdapter

    runs = [pr01_grader.run_blackbox_workload(candidate_cls, sched) for sched in schedules]
    runs.append(pr01_grader.run_crash_restart_workload(candidate_cls))
    schedule_results: list[dict[str, Any]] = []
    all_passed = True
    for run in runs:
        checks = pr01_grader.invariants(run.telemetry)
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
            "scenario": "pr01",
            "kind": "fix",
            "implementation": getattr(candidate_cls, "name", candidate_cls.__name__),
            "schedules": schedule_results,
        },
    }


def _grade_pr02(submission_kind: str, submission_path: Path) -> dict[str, Any]:
    pr02_grader = importlib.import_module("engine.pr02_llm_batcher.grader")
    pr02_kv = importlib.import_module("engine.pr02_llm_batcher.kv_cache")
    pr02_sched = importlib.import_module("engine.pr02_llm_batcher.scheduler")
    pr02_workload = importlib.import_module("engine.pr02_llm_batcher.workload")
    sched_base = pr02_sched.Scheduler

    if submission_kind == "fix":
        sys.modules["kv_cache"] = pr02_kv
    module = _load_module(submission_path, "proofrig_learner_submission")

    if submission_kind == "spec":
        raw_spec = _extract_spec_fn(module)

        def safe_spec(t: Any) -> bool:
            return _require_bool_verdict(raw_spec(t))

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

    candidate_cls = _select_standalone_or_subclass(
        module,
        base_cls=sched_base,
        explicit_names=("LearnerScheduler", "Scheduler"),
        required_method="run",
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
    pr03_fabric = importlib.import_module("engine.pr03_checkpoint_fanout.fabric")
    pr03_resources = importlib.import_module("engine.pr03_checkpoint_fanout.resources")
    fanout_base = pr03_impl.FanoutImplementation

    if submission_kind == "fix":
        sys.modules["fabric"] = pr03_fabric
        sys.modules["resources"] = pr03_resources
    module = _load_module(submission_path, "proofrig_learner_submission")

    if submission_kind == "spec":
        raw_spec = _extract_spec_fn(module)

        def safe_spec(t: Any) -> bool:
            return _require_bool_verdict(raw_spec(t))

        runs_by_impl, _ = pr03_grader.evaluate_all()
        report = pr03_grader.grade_spec_across_mutants("learner_spec", safe_spec, runs_by_impl)
        return {
            "ok": True,
            "passed": bool(report.passed),
            "report": {
                "scenario": "pr03",
                "kind": "spec",
                "consistent": bool(report.consistent),
                "defects_caught": report.defects_caught,
                "defects_total": report.defects_total,
                "valid_accepted": report.valid_accepted,
                "valid_total": report.valid_total,
                "false_approvals": list(report.false_approvals),
                "false_rejections": list(report.false_rejections),
            },
        }

    raw_cls = _select_standalone_or_subclass(
        module,
        base_cls=fanout_base,
        explicit_names=("LearnerFanout", "CheckpointFanout"),
        required_method="run",
        label="pr03",
    )

    if issubclass(raw_cls, fanout_base):
        candidate_cls: type[Any] = raw_cls
    else:

        class _StandaloneFanoutAdapter(fanout_base):  # type: ignore[misc]
            name = getattr(raw_cls, "name", raw_cls.__name__)
            expected_safe = True

            def run(self, manifest: Any, worker_ids: Any, fabric: Any, resources: Any) -> Any:
                try:
                    out = raw_cls().run(manifest, worker_ids, fabric, resources)
                    return pr03_impl.FanoutOutcome(
                        completed_nodes=out.completed_nodes,
                        crashed_nodes=out.crashed_nodes,
                        deadlocked_nodes=out.deadlocked_nodes,
                        elapsed_ms=out.elapsed_ms,
                    )
                except pr03_fabric.NodeCrashError:
                    return pr03_impl.FanoutOutcome(
                        completed_nodes=frozenset(),
                        crashed_nodes=frozenset(worker_ids),
                        deadlocked_nodes=frozenset(),
                        elapsed_ms=fabric.trusted_phase_end_ms(),
                    )

        candidate_cls = _StandaloneFanoutAdapter

    schedules = (
        pr03_grader.make_visible_dev_schedule(),
        pr03_grader.make_withheld_bandwidth_straggler_schedule(),
        pr03_grader.make_withheld_crash_restart_schedule(),
    )
    schedule_results: list[dict[str, Any]] = []
    all_passed = True
    for sched in schedules:
        run = pr03_grader.run_schedule(candidate_cls, sched)
        checks = pr03_grader.invariants(run.telemetry)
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
            "scenario": "pr03",
            "kind": "fix",
            "implementation": getattr(candidate_cls, "name", candidate_cls.__name__),
            "schedules": schedule_results,
        },
    }


def _load_private_fix_selector(
    req: dict[str, Any],
    *,
    scenario: str,
    pkg_prefix: str,
) -> Callable[[ModuleType], type[Any]]:
    raw_selector = req.get("fix_class_selector")
    if not isinstance(raw_selector, str):
        raise ValueError(f"Invalid fix_class_selector for {scenario!r}: {raw_selector!r}.")
    module_path, sep, attr_name = raw_selector.partition(":")
    if (
        sep != ":"
        or ":" in attr_name
        or not module_path.startswith(("engine.sandbox.", pkg_prefix))
        or not all(part.isidentifier() for part in module_path.split("."))
        or not attr_name.isidentifier()
    ):
        raise ValueError(f"Invalid fix_class_selector for {scenario!r}: {raw_selector!r}.")

    raw_shims = req.get("starter_shims", ())
    if not isinstance(raw_shims, list | tuple) or not all(isinstance(s, str) and s.isidentifier() for s in raw_shims):
        raise ValueError(f"Invalid starter_shims for {scenario!r}: {raw_shims!r}.")

    selector_mod = importlib.import_module(module_path)
    selector_fn = getattr(selector_mod, attr_name, None)
    if not callable(selector_fn):
        raise ValueError(f"fix_class_selector {raw_selector!r} is not callable for {scenario!r}.")

    for shim in raw_shims:
        sys.modules[shim] = importlib.import_module(f"{pkg_prefix}{shim}")
    return selector_fn


def _derive_private_seed_config(req: dict[str, Any], *, scenario: str, pkg_prefix: str) -> Any | None:
    """Derive a private scenario seed config from `request.json`.

    Host callers gate rotation eligibility (including frozen scenarios) before staging `request.json`.
    """
    if "seed_salt" not in req or req["seed_salt"] is None:
        return None
    from engine.sandbox.runtime import validate_seed_salt  # noqa: PLC0415

    validated_salt = validate_seed_salt(req["seed_salt"])
    assert validated_salt is not None
    pack_mod = importlib.import_module(f"{pkg_prefix}pack_provider")
    provider = getattr(pack_mod, "PRIVATE_SCENARIO_PACK", None)
    derive_fn = getattr(provider, "derive_seed_config", None)
    if provider is None or not callable(derive_fn):
        raise ValueError(f"Seed salt rotation is not supported for scenario {scenario!r}.")
    derived = derive_fn(validated_salt)
    if derived is None:
        raise ValueError(f"derive_seed_config returned None for scenario {scenario!r}.")
    return derived


def _resolve_private_fix_seed_flags(
    scenario: str,
    schedules_fn: Any,
    workload_fn: Any,
    seed_cfg: Any | None,
) -> tuple[bool, bool]:
    if seed_cfg is None:
        return False, False
    from engine.sandbox.runtime import accepts_seed_config_kwarg  # noqa: PLC0415

    schedules_accepts_seed = accepts_seed_config_kwarg(schedules_fn)
    workload_accepts_seed = accepts_seed_config_kwarg(workload_fn)
    if not (schedules_accepts_seed or workload_accepts_seed):
        raise ValueError(f"Scenario {scenario!r} fix workload does not support seed_config rotation.")
    return schedules_accepts_seed, workload_accepts_seed


def _grade_private_scenario(req: dict[str, Any], submission_kind: str, submission_path: Path) -> dict[str, Any]:
    """Grade a dynamically described scenario using host-staged module metadata from `request.json`."""
    scenario = str(req["scenario"])
    if submission_kind not in {"spec", "fix"}:
        raise ValueError(f"Unsupported submission_kind: {submission_kind!r}")
    pkg_name = str(req["pkg_name"])
    grader_module = str(req["grader_module"])
    telemetry_module = str(req["telemetry_module"])
    pkg_prefix = f"engine.{pkg_name}."
    if (
        not pkg_name
        or not pkg_name.isidentifier()
        or not grader_module.startswith(pkg_prefix)
        or not telemetry_module.startswith(pkg_prefix)
        or not all(part.isidentifier() for part in grader_module.split("."))
        or not all(part.isidentifier() for part in telemetry_module.split("."))
    ):
        raise ValueError(f"Invalid dynamic scenario module configuration for {scenario!r}.")

    seed_cfg = _derive_private_seed_config(req, scenario=scenario, pkg_prefix=pkg_prefix)
    selector_fn: Callable[[ModuleType], type[Any]] | None = None
    if submission_kind == "fix":
        selector_fn = _load_private_fix_selector(req, scenario=scenario, pkg_prefix=pkg_prefix)

    grader_mod = importlib.import_module(grader_module)
    telemetry_mod = importlib.import_module(telemetry_module)
    module = _load_module(submission_path, "proofrig_learner_submission")

    if submission_kind == "spec":
        raw_spec = _extract_spec_fn(module)

        def safe_spec(t: Any) -> bool:
            return _require_bool_verdict(raw_spec(t))

        if seed_cfg is not None:
            from engine.sandbox.runtime import accepts_seed_config_kwarg  # noqa: PLC0415

            if not accepts_seed_config_kwarg(grader_mod.run_matrix):
                raise ValueError(f"Scenario {scenario!r} spec grader does not support seed_config rotation.")
            matrix = grader_mod.run_matrix(seed_config=seed_cfg)
        else:
            matrix = grader_mod.run_matrix()
        report = grader_mod.grade_spec_across_mutants(safe_spec, matrix)
        return {
            "ok": True,
            "passed": bool(report["passed"]),
            "report": {
                "scenario": scenario,
                "kind": "spec",
                **report,
            },
        }

    assert selector_fn is not None
    candidate_cls = selector_fn(module)
    if not isinstance(candidate_cls, type):
        raise ValueError(f"fix_class_selector for {scenario!r} returned non-class {type(candidate_cls).__name__}.")

    schedules_fn = telemetry_mod.schedules
    workload_fn = telemetry_mod.run_blackbox_workload
    schedules_accepts_seed, workload_accepts_seed = _resolve_private_fix_seed_flags(
        scenario, schedules_fn, workload_fn, seed_cfg
    )
    active_schedules = schedules_fn(seed_config=seed_cfg) if schedules_accepts_seed else schedules_fn()

    schedule_results: list[dict[str, Any]] = []
    all_passed = True
    for sched in active_schedules:
        run = (
            workload_fn(candidate_cls, sched, seed_config=seed_cfg)
            if workload_accepts_seed
            else workload_fn(candidate_cls, sched)
        )
        checks = grader_mod.invariants(run.telemetry)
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
            "scenario": scenario,
            "kind": "fix",
            "implementation": candidate_cls.__name__,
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

        if scenario in {"pr01", "pr02", "pr03"} and req.get("seed_salt") is not None:
            raise ValueError(f"Seed salt rotation is not supported for scenario {scenario!r}.")
        if scenario == "pr01":
            result = _grade_pr01(submission_kind, submission_path)
        elif scenario == "pr02":
            result = _grade_pr02(submission_kind, submission_path)
        elif scenario == "pr03":
            result = _grade_pr03(submission_kind, submission_path)
        elif isinstance(req.get("grader_module"), str) and isinstance(req.get("telemetry_module"), str):
            result = _grade_private_scenario(req, submission_kind, submission_path)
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
