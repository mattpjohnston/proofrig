"""Export the standalone durable DAG orchestrator starter repository with zero leakage."""

from __future__ import annotations

import ast
import re
from pathlib import Path

_README = """# Durable DAG workflow orchestrator

This service runs multi-step customer onboarding and billing workflows as directed
acyclic graphs backed by a SQLite WAL store and a deterministic virtual-clock
activity executor. A recent change added parallel fan-out execution and automatic
step recovery.

Use Python 3.12 or later. No third-party packages are required.

```sh
python3 -m unittest discover -s tests -v
python3 run_bench.py
```

## Files

- `workflow_store.py` manages workflows, steps, payloads, events, and checksums in SQLite WAL.
- `activity_client.py` provides the virtual-clock activity executor and worker slot tracker.
- `orchestrator.py` holds `DagOrchestrator` (or optional `LearnerDagOrchestrator`), the target service under review.
- `spec.py` holds the acceptance check stub listing the public `ObservableTelemetry` fields.
- `run_bench.py` runs a local workflow workload and prints completion, payload, and worker metrics.
- `tests/test_orchestrator.py` holds the baseline unit tests.

## Production incident report

Unit tests pass on linear 3-node workflows with healthy workers and clean shutdown.
Under concurrent production workloads, operators observed four regressions.

1. Retrying an activity after an ambiguous timeout with a fresh idempotency key
   duplicates external side effects, and omitting monotonic attempt fencing lets a
   paused worker overwrite a newer completion after its lease expires.
2. Releasing join barriers on the first completed parent, accepting cyclic graphs,
   and dispatching newly unblocked children after cancellation break workflow rules.
3. Leaving join nodes waiting after a sibling branch fails terminally stalls workflows.
4. Buffering transitions or step payloads in RAM drops acknowledged progress on
   abrupt restarts or exhausts memory, and timed-out canceled steps leak worker slots.

## Task

1. Run the baseline unit tests and `python3 run_bench.py`.
2. Update `orchestrator.py` without changing the public `workflow_store.py` or
   `activity_client.py` contracts.
3. Keep `tests/` unchanged for the baseline unit tests. Place any additional
   local tests outside `tests/`.
4. You can also implement an acceptance check in `spec.py` using the public
   `ObservableTelemetry` fields documented there.
"""

_SPEC = '''def check(t) -> bool:
    """Return True to accept a run. ObservableTelemetry provides these fields.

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
    """
    raise NotImplementedError("Define the acceptance criteria for this run.")
'''

_TESTS = '''"""Baseline unit tests for the durable DAG workflow orchestrator."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import orchestrator as orchestrator_mod
from activity_client import ActivityExecutor
from workflow_store import StepDefinition, WorkflowDefinition, WorkflowStore

_ORCH_CLS = getattr(orchestrator_mod, "LearnerDagOrchestrator", None) or orchestrator_mod.DagOrchestrator


def _drain(orchestrator: object, executor: ActivityExecutor, *, max_steps: int = 300) -> None:
    for _ in range(max_steps):
        orchestrator.step()  # type: ignore[attr-defined]
        if not orchestrator.has_pending_work():  # type: ignore[attr-defined]
            return
        wake = orchestrator.next_wakeup_ms()  # type: ignore[attr-defined]
        if wake is None:
            return
        if wake > executor.now_ms:
            executor.advance_to(wake)
    raise AssertionError("Orchestrator did not drain within step limit")


class DagOrchestratorTests(unittest.TestCase):
    def test_linear_three_node_workflow_completes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="dag_test_") as tmp:
            executor = ActivityExecutor(max_workers=12)
            with WorkflowStore(Path(tmp) / "workflow.db") as store:
                orchestrator = _ORCH_CLS(store, executor)
                accepted = orchestrator.submit_workflow(
                    WorkflowDefinition(
                        workflow_id="wf-linear-1",
                        steps=(
                            StepDefinition("extract", "work", input_payload="a"),
                            StepDefinition("transform", "work", depends_on=("extract",), input_payload="b"),
                            StepDefinition("load", "work", depends_on=("transform",), input_payload="c"),
                        ),
                        submitted_ms=0.0,
                    )
                )
                self.assertTrue(accepted)
                _drain(orchestrator, executor)
                orchestrator.shutdown()
                wf = store.get_workflow("wf-linear-1")
                self.assertIsNotNone(wf)
                assert wf is not None
                self.assertEqual(wf.status, "SUCCEEDED")
                logs = executor.attempt_logs()
                self.assertEqual([log.step_id for log in logs], ["extract", "transform", "load"])
                self.assertLessEqual(logs[0].finished_ms, logs[1].started_ms)
                self.assertLessEqual(logs[1].finished_ms, logs[2].started_ms)
                self.assertEqual(executor.leaked_worker_slots(), 0)


if __name__ == "__main__":
    unittest.main()
'''

_BENCH = '''"""Local diagnostic benchmark for the durable DAG workflow orchestrator."""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

import orchestrator as orchestrator_mod
from activity_client import ActivityExecutor
from workflow_store import StepDefinition, WorkflowDefinition, WorkflowStore

_ORCH_CLS = getattr(orchestrator_mod, "LearnerDagOrchestrator", None) or orchestrator_mod.DagOrchestrator


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="dag_bench_") as tmp:
        executor = ActivityExecutor(max_workers=12)
        peak_payloads = 0
        with WorkflowStore(Path(tmp) / "workflow.db") as store:
            orchestrator = _ORCH_CLS(store, executor)
            for wf_id in ("bench-wf-1", "bench-wf-2"):
                orchestrator.submit_workflow(
                    WorkflowDefinition(
                        workflow_id=wf_id,
                        steps=(
                            StepDefinition("s1", "work", input_payload="p1"),
                            StepDefinition("s2", "work", depends_on=("s1",), input_payload="p2"),
                            StepDefinition("s3", "work", depends_on=("s2",), input_payload="p3"),
                        ),
                        submitted_ms=0.0,
                    )
                )
            for _ in range(200):
                orchestrator.step()
                peak_payloads = max(peak_payloads, orchestrator.in_memory_payload_count())
                if not orchestrator.has_pending_work():
                    break
                wake = orchestrator.next_wakeup_ms()
                if wake is None:
                    break
                if wake > executor.now_ms:
                    executor.advance_to(wake)
            orchestrator.shutdown()
            done = sum(1 for wf in store.list_workflows() if wf.status == "SUCCEEDED")
        sys.stdout.write(
            f"completed={done}/2 peak_payloads={peak_payloads} "
            f"peak_workers={executor.peak_active_workers} leaked_slots={executor.leaked_worker_slots()}\\n"
        )


if __name__ == "__main__":
    main()
'''

FORBIDDEN_LEAKAGE_TOKENS: tuple[str, ...] = (
    "PR-08",
    "pr08",
    "ProofRig",
    "engine.pr08",
    "pr08_durable_dag_orchestrator",
    "grader.py",
    "HostActivityExecutor",
    "visible_dev",
    "withheld_fanout_cycle_cancel",
    "withheld_crash_replay_restart",
    "M0_",
    "M1_",
    "M2_",
    "M3_",
    "M4_",
    "M5_",
    "M6_",
    "M7_",
    "M8_",
    "V1_topological",
    "V2_event_sourced",
    "TopologicalLeaseOrchestrator",
    "EventSourcedReplayOrchestrator",
    "RandomRetryKeyOrchestrator",
    "UnfencedStepLeaseOrchestrator",
    "EarlyJoinNoCycleOrchestrator",
    "CancelDispatchesChildrenOrchestrator",
    "FailedBranchDeadlockOrchestrator",
    "UnflushedTransitionOrchestrator",
    "UnboundedPayloadRamOrchestrator",
    "LeakedWorkerSlotTimeoutOrchestrator",
    "Ablation_",
    "Complete_Dag_Orchestrator_Spec",
    "spec_complete_dag_orchestrator",
    "grade_spec_across_mutants",
    "ScheduleSeedConfig",
    "cycle_salt",
    "expected_safe",
    "DEFECTIVE",
    "ALL_IMPLEMENTATIONS",
    "mutant",
    "import engine.",
    "from engine.",
    "from engine ",
    "import engine\n",
    "import engine ",
)

EXPECTED_STARTER_FILES: frozenset[str] = frozenset(
    {
        "README.md",
        "orchestrator.py",
        "spec.py",
        "workflow_store.py",
        "activity_client.py",
        "run_bench.py",
        "tests/test_orchestrator.py",
    }
)


_FORBIDDEN_IMPORT_RE = re.compile(
    rb"(?:^|[\s;:`'\"(\[*_])(?:from\s+engine(?:\b|\.)|import\s+(?:[^#\r\n;:`'\"*_]+?,\s*)?engine(?:\b|\.))"
)


def _is_forbidden_module_name(name: object) -> bool:
    return isinstance(name, str) and (name == "engine" or name.startswith("engine."))


def _collect_dynamic_import_aliases(tree: ast.AST) -> tuple[bool, set[str], set[str]]:
    importlib_aliases = {"importlib"}
    import_module_aliases = {"import_module"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _is_forbidden_module_name(alias.name):
                    return True, importlib_aliases, import_module_aliases
                if alias.name == "importlib":
                    importlib_aliases.add(alias.asname or alias.name)
        elif isinstance(node, ast.ImportFrom):
            if _is_forbidden_module_name(node.module):
                return True, importlib_aliases, import_module_aliases
            if node.module == "importlib":
                import_module_aliases.update(
                    alias.asname or alias.name for alias in node.names if alias.name == "import_module"
                )
    return False, importlib_aliases, import_module_aliases


def _has_forbidden_python_import(source_text: str, rel: str) -> bool:
    tree = ast.parse(source_text, filename=rel)
    found_static, importlib_aliases, import_module_aliases = _collect_dynamic_import_aliases(tree)
    if found_static:
        return True
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        is_dynamic = (isinstance(func, ast.Name) and (func.id == "__import__" or func.id in import_module_aliases)) or (
            isinstance(func, ast.Attribute)
            and func.attr == "import_module"
            and isinstance(func.value, ast.Name)
            and func.value.id in importlib_aliases
        )
        if not is_dynamic:
            continue
        if any(
            isinstance(arg, ast.Constant) and _is_forbidden_module_name(arg.value)
            for arg in (*node.args, *(kw.value for kw in node.keywords))
        ):
            return True
    return False


def verify_zero_leakage(dest: Path) -> None:
    """Reject any symlink, bytecode, metadata, forbidden token, or unexpected file under dest."""
    present: set[str] = set()
    for entry in sorted(dest.rglob("*")):
        rel = entry.relative_to(dest).as_posix()
        if entry.is_symlink():
            raise AssertionError(f"Starter leakage guard rejected symlink: {rel}")
        if any(part in {".git", "__pycache__"} for part in entry.relative_to(dest).parts) or entry.suffix in {
            ".pyc",
            ".pyo",
        }:
            raise AssertionError(f"Starter leakage guard rejected build artifact: {rel}")
        if entry.is_file():
            present.add(rel)
            raw = entry.read_bytes()
            for token in FORBIDDEN_LEAKAGE_TOKENS:
                if token.encode("utf-8") in raw:
                    raise AssertionError(f"Starter leakage guard found {token!r} in {rel}")
            if entry.suffix == ".py":
                if _has_forbidden_python_import(raw.decode("utf-8"), rel):
                    raise AssertionError(f"Starter leakage guard found forbidden engine import in {rel}")
            elif _FORBIDDEN_IMPORT_RE.search(re.sub(rb"\\\r?\n", b" ", raw)):
                raise AssertionError(f"Starter leakage guard found forbidden engine import in {rel}")
    if present != EXPECTED_STARTER_FILES:
        missing = sorted(EXPECTED_STARTER_FILES - present)
        extra = sorted(present - EXPECTED_STARTER_FILES)
        raise AssertionError(f"Starter inventory mismatch: missing={missing}, extra={extra}")


def export_starter_repo(dest: Path) -> None:
    """Write the standalone PR-08 starter tree and enforce verify_zero_leakage()."""
    pkg = Path(__file__).parent
    orch_src = (
        (pkg / "orchestrator.py")
        .read_text(encoding="utf-8")
        .replace("from .activity_client import", "from activity_client import")
        .replace("from .workflow_store import", "from workflow_store import")
    )
    outputs = {
        "README.md": _README,
        "workflow_store.py": (pkg / "workflow_store.py").read_text(encoding="utf-8"),
        "activity_client.py": (pkg / "activity_client.py").read_text(encoding="utf-8"),
        "orchestrator.py": orch_src,
        "spec.py": _SPEC,
        "run_bench.py": _BENCH,
        "tests/test_orchestrator.py": _TESTS,
    }
    for rel, text in outputs.items():
        target = dest / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    verify_zero_leakage(dest)
