"""Unit and contract tests for fault-seed salt validation and rotation across grading modes."""

from __future__ import annotations

import ast
import contextlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import engine.cli as cli_mod
import engine.eval_runner as eval_mod
import engine.sandbox.isolated_verifier as iso_mod
import engine.sandbox.worker as worker_mod
from engine.eval_runner import EvalConfig, _grade_submission_local, run_eval
from engine.pack import get_private_pack_provider
from engine.pr04_fenced_lease_lock import implementations as pr04_impl
from engine.pr04_fenced_lease_lock import isolated_verifier as pr04_iso
from engine.pr04_fenced_lease_lock import pack_provider as pr04_pack
from engine.pr04_fenced_lease_lock import workload as pr04_workload
from engine.pr05_tenant_webhook_dispatcher import isolated_verifier as pr05_iso
from engine.pr05_tenant_webhook_dispatcher import workload as pr05_workload
from engine.pr06_wal_compaction_snapshot import implementations as pr06_impl
from engine.pr06_wal_compaction_snapshot import isolated_verifier as pr06_iso
from engine.pr06_wal_compaction_snapshot import workload as pr06_workload
from engine.pr08_durable_dag_orchestrator import implementations as pr08_impl
from engine.pr08_durable_dag_orchestrator import isolated_verifier as pr08_iso
from engine.pr08_durable_dag_orchestrator import workload as pr08_workload
from engine.sandbox.runtime import (
    MAX_SEED_SALT_BYTES,
    SandboxConfig,
    SandboxGradeResult,
    SandboxValidationError,
    SubmissionKind,
    _copy_clean_python_tree,
    _repo_engine_root,
    grade_submission_in_sandbox,
    is_private_scenario_id,
    stage_engine_module,
    stage_spec_grading_module,
    validate_seed_salt,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def _expect_raises(exc_type: type[BaseException], fn: Any) -> BaseException:
    try:
        fn()
    except exc_type as exc:
        return exc
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


def _strip_future_and_relative_imports(source: str) -> str:
    """Drop module-level `__future__` and relative imports so modules can be concatenated."""
    lines = source.splitlines(keepends=True)
    tree = ast.parse(source)
    drop: set[int] = set()
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and (node.level > 0 or node.module == "__future__"):
            end_lineno = node.end_lineno if node.end_lineno is not None else node.lineno
            drop.update(range(node.lineno, end_lineno + 1))
    return "".join(line for idx, line in enumerate(lines, start=1) if idx not in drop)


def _standalone_fix_source(
    pkg_dir: Path,
    base_module: str,
    target_cls: str,
    shim_names: tuple[str, ...],
    learner_symbol: str,
) -> str:
    """Build a standalone zero-engine-import fix submission for a private scenario."""
    base_src = (pkg_dir / f"{base_module}.py").read_text(encoding="utf-8")
    for shim in shim_names:
        base_src = base_src.replace(f"from .{shim} import", f"from {shim} import")
    impl_src = _strip_future_and_relative_imports((pkg_dir / "implementations.py").read_text(encoding="utf-8"))
    if base_module == "storage_engine":
        impl_src = impl_src.replace("StorageEngine._", "_StarterStorageEngine._")
        return f"{base_src}\n\n_StarterStorageEngine = StorageEngine\n\n{impl_src}\n\n{learner_symbol} = {target_cls}\n"
    return f"{base_src}\n\n{impl_src}\n\n{learner_symbol} = {target_cls}\n"


def _dummy_grade_result(scenario: str, kind: SubmissionKind) -> SandboxGradeResult:
    return SandboxGradeResult(
        scenario=scenario,
        submission_kind=kind,
        runtime="podman",
        image="mock-image",
        container_name="mock-container",
        ok=True,
        passed=True,
        timed_out=False,
        exit_code=0,
        wall_time_ms=1.0,
    )


def _dummy_pr04_outcome(schedule: pr04_workload.FaultSchedule) -> Any:
    return pr04_iso._Pr04ScheduleOutcome(
        schedule_name=schedule.name,
        implementation="LeaseManager",
        telemetry=None,
        invariants=None,
        passed=True,
    )


def _dummy_pr06_outcome(name: str) -> Any:
    return pr06_iso._Pr06ScheduleOutcome(
        schedule_name=name,
        implementation="StorageEngine",
        telemetry=None,
        invariants=None,
        passed=True,
    )


def _pr08_sched_sig(items: list[pr08_workload.WorkloadSchedule]) -> list[Any]:
    return [
        (
            s.name,
            s.crash_resume_gap_ms,
            s.expected_statuses,
            tuple((wf.workflow_id, tuple((st.step_id, st.lease_ttl_ms) for st in wf.steps)) for wf in s.workflows),
        )
        for s in items
    ]


def _run_staged_worker_seed_probe(
    *,
    scenario: str,
    pkg_name: str,
    starter_shims: list[str],
    fix_class_selector: str,
    salt_attr: str,
    salt_value: str,
    submission_source: str,
) -> dict[str, Any]:
    engine_root = _repo_engine_root()
    with tempfile.TemporaryDirectory(prefix=f"proofrig-staged-{scenario}-") as tmp:
        stage_root = Path(tmp)
        staged_engine = stage_root / "engine"
        staged_engine.mkdir()
        (staged_engine / "__init__.py").write_text('"""Staged test engine."""\n', encoding="utf-8")
        _copy_clean_python_tree(engine_root / "sandbox", staged_engine / "sandbox")
        _copy_clean_python_tree(engine_root / pkg_name, staged_engine / pkg_name)
        stage_spec_grading_module(engine_root, staged_engine)
        stage_engine_module(engine_root, staged_engine, "pack.py")
        stage_engine_module(engine_root, staged_engine, "api.py")

        probe_script = stage_root / "probe.py"
        probe_script.write_text(
            (
                "import json, sys\n"
                f"sys.path.insert(0, {str(stage_root)!r})\n"
                "from engine.sandbox import worker\n"
                f"import engine.{pkg_name}.workload as w\n"
                "seen = []\n"
                "orig = w.schedules\n"
                "def wrap(*, seed_config=None):\n"
                f"    seen.append(None if seed_config is None else getattr(seed_config, {salt_attr!r}))\n"
                "    return orig(seed_config=seed_config)\n"
                "w.schedules = wrap\n"
                f"sub = {str(stage_root / 'fix.py')!r}\n"
                f"open(sub, 'w', encoding='utf-8').write({submission_source!r})\n"
                "req = {\n"
                f"    'scenario': {scenario!r},\n"
                "    'submission_kind': 'fix',\n"
                f"    'pkg_name': {pkg_name!r},\n"
                f"    'grader_module': {'engine.' + pkg_name + '.grader'!r},\n"
                f"    'telemetry_module': {'engine.' + pkg_name + '.workload'!r},\n"
                f"    'starter_shims': {starter_shims!r},\n"
                f"    'fix_class_selector': {fix_class_selector!r},\n"
                f"    'seed_salt': {salt_value!r},\n"
                "}\n"
                "res = worker._grade_private_scenario(req, 'fix', __import__('pathlib').Path(sub))\n"
                "print(json.dumps({'passed': res['passed'], 'seen': seen}))\n"
            ),
            encoding="utf-8",
        )
        proc = subprocess.run(
            [sys.executable, "-I", "-B", str(probe_script)],
            cwd=stage_root,
            capture_output=True,
            text=True,
            timeout=30.0,
            check=True,
        )
        return dict(json.loads(proc.stdout.strip()))


def _dummy_pr08_outcome(name: str) -> Any:
    return pr08_iso._Pr08ScheduleOutcome(
        schedule_name=name,
        implementation="DagOrchestrator",
        telemetry=pr08_workload.ObservableTelemetry(
            schedule_name=name,
            is_crash_restart=False,
            expected_terminal_workflows=0,
            completed_workflows=0,
            duplicate_unkeyed_effects=0,
            stale_lease_completions=0,
            premature_join_executions=0,
            accepted_cyclic_dags=0,
            concurrent_step_lease_overlaps=0,
            post_cancel_step_dispatches=0,
            stalled_workflows=0,
            max_step_recovery_ms=0.0,
            lost_committed_transitions=0,
            corrupted_state_rows=0,
            unbounded_step_retries=0,
            peak_in_memory_payloads=0,
            peak_active_workers=0,
            leaked_worker_slots=0,
        ),
        invariants=None,
        passed=True,
    )


class SeedSaltValidationTests(unittest.TestCase):
    def test_validate_seed_salt_accepts_none_and_bounded_utf8(self) -> None:
        assert validate_seed_salt(None) is None
        assert validate_seed_salt("cycle-2027-q1") == "cycle-2027-q1"
        max_ascii = "a" * MAX_SEED_SALT_BYTES
        assert validate_seed_salt(max_ascii) == max_ascii
        # 128 two-byte UTF-8 characters equal exactly 256 UTF-8 bytes.
        max_multibyte = "\u00e9" * (MAX_SEED_SALT_BYTES // 2)
        assert len(max_multibyte.encode("utf-8")) == MAX_SEED_SALT_BYTES
        assert validate_seed_salt(max_multibyte) == max_multibyte

    def test_validate_seed_salt_rejects_malformed_inputs(self) -> None:
        invalid_values: tuple[Any, ...] = (
            "",
            "   ",
            "\t",
            "\n",
            "\u00a0",
            "bad\x00salt",
            "bad\nsalt",
            "bad\rsalt",
            "bad\tsalt",
            "bad\x1fsalt",
            "bad\x7fsalt",
            "a" * (MAX_SEED_SALT_BYTES + 1),
            "\u00e9" * (MAX_SEED_SALT_BYTES // 2 + 1),
            "\ud800",
            123,
            b"bytes-salt",
            True,
            ["salt"],
        )
        derive_pr04 = pr04_pack.PRIVATE_SCENARIO_PACK.derive_seed_config
        assert callable(derive_pr04)
        for bad in invalid_values:
            with self.subTest(bad=bad):
                _expect_raises(SandboxValidationError, lambda v=bad: validate_seed_salt(v))
                _expect_raises(SandboxValidationError, lambda v=bad: derive_pr04(v))

    def test_isolated_verifier_reuses_runtime_private_id_check(self) -> None:
        iso_path = REPO_ROOT / "engine" / "sandbox" / "isolated_verifier.py"
        source = iso_path.read_text(encoding="utf-8")
        assert "_PRIVATE_SCENARIO_ID_RE" not in source
        tree = ast.parse(source)
        imported_names = {
            alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == "engine.sandbox.runtime"
            for alias in node.names
        }
        assert "is_private_scenario_id" in imported_names
        assert iso_mod.is_private_scenario_id is is_private_scenario_id

    def test_pr04_pack_provider_derives_seed_config(self) -> None:
        provider = get_private_pack_provider("pr04")
        assert provider is not None
        assert callable(provider.derive_seed_config)
        cfg_a1 = provider.derive_seed_config("cycle-alpha-01")
        cfg_a2 = provider.derive_seed_config("cycle-alpha-01")
        cfg_b = provider.derive_seed_config("cycle-beta-02")
        assert cfg_a1 == cfg_a2
        assert cfg_a1 != cfg_b
        assert isinstance(cfg_a1, pr04_workload.ScheduleSeedConfig)
        assert cfg_a1.seed_salt == "cycle-alpha-01"
        assert pr04_workload.schedules(cfg_a1) == pr04_workload.schedules(cfg_a2)
        assert pr04_workload.schedules(cfg_a1) != pr04_workload.schedules(cfg_b)


class SeedSaltForwardingAndFailClosedTests(unittest.TestCase):
    def test_public_scenarios_reject_seed_salt_in_all_modes(self) -> None:
        for scenario in ("pr01", "pr02", "pr03"):
            cfg = SandboxConfig(seed_salt="cycle-rot-1")
            with self.subTest(scenario=scenario):
                for kind in ("spec", "fix"):
                    _expect_raises(
                        SandboxValidationError,
                        lambda s=scenario, k=kind, c=cfg: grade_submission_in_sandbox(
                            scenario=s,
                            submission_kind=k,  # type: ignore[arg-type]
                            submission_source="def check(t):\n    return True\n",
                            config=c,
                            isolation_mode="out-of-container",
                        ),
                    )
                    _expect_raises(
                        SandboxValidationError,
                        lambda s=scenario, k=kind, c=cfg: grade_submission_in_sandbox(
                            scenario=s,
                            submission_kind=k,  # type: ignore[arg-type]
                            submission_source="def check(t):\n    return True\n",
                            config=c,
                            isolation_mode="in-container",
                        ),
                    )
                _expect_raises(
                    SandboxValidationError,
                    lambda s=scenario: iso_mod.collect_spec_observations(
                        s,
                        seed_config=pr04_workload.ScheduleSeedConfig(seed_salt="cycle-rot-1"),
                    ),
                )
                _expect_raises(
                    SandboxValidationError,
                    lambda s=scenario: _grade_submission_local(
                        scenario=s,
                        submission_kind="spec",
                        submission_source="def check(t):\n    return True\n",
                        timeout_sec=5.0,
                        seed_salt="cycle-rot-1",
                    ),
                )
                _expect_raises(
                    SandboxValidationError,
                    lambda s=scenario: run_eval(
                        EvalConfig(
                            scenario=s,
                            track="spec",
                            agent_argv=("true",),
                            grader_mode="local",
                            usage_mode="unmetered-stub",
                            seed_salt="cycle-rot-1",
                        )
                    ),
                )

    def test_frozen_pr05_rejects_seed_salt_in_sandbox_and_local_modes(self) -> None:
        cfg = SandboxConfig(seed_salt="cycle-pr05-salt")
        for kind in ("spec", "fix"):
            with self.subTest(kind=kind):
                _expect_raises(
                    SandboxValidationError,
                    lambda k=kind: grade_submission_in_sandbox(
                        scenario="pr05",
                        submission_kind=k,  # type: ignore[arg-type]
                        submission_source="def check(t):\n    return True\n",
                        config=cfg,
                        isolation_mode="out-of-container",
                    ),
                )
                for mode in ("sandbox", "local"):
                    _expect_raises(
                        SandboxValidationError,
                        lambda k=kind, m=mode: run_eval(
                            EvalConfig(
                                scenario="pr05",
                                track=k,  # type: ignore[arg-type]
                                agent_argv=("true",),
                                grader_mode=m,  # type: ignore[arg-type]
                                usage_mode="unmetered-stub",
                                seed_salt="cycle-pr05-salt",
                            )
                        ),
                    )
                _expect_raises(
                    SandboxValidationError,
                    lambda k=kind: _grade_submission_local(
                        scenario="pr05",
                        submission_kind=k,  # type: ignore[arg-type]
                        submission_source="def check(t):\n    return True\n",
                        timeout_sec=5.0,
                        seed_salt="cycle-pr05-salt",
                    ),
                )
        _expect_raises(
            SandboxValidationError,
            lambda: iso_mod.collect_spec_observations(
                "pr05",
                seed_config=pr05_workload.derive_seed_config("cycle-pr05-salt"),
            ),
        )

    def test_direct_verifier_entry_points_fail_closed_on_seed_salt(self) -> None:
        cfg = SandboxConfig(seed_salt="direct-salt-x")
        for fn in (
            lambda: iso_mod.grade_pr01_fix_isolated(submission_source="x = 1\n", config=cfg),
            lambda: iso_mod.grade_pr02_fix_isolated(submission_source="x = 1\n", config=cfg),
            lambda: iso_mod.grade_pr03_fix_isolated(submission_source="x = 1\n", config=cfg),
            lambda: pr05_iso.grade_pr05_fix_isolated(submission_source="x = 1\n", config=cfg),
        ):
            exc = _expect_raises(SandboxValidationError, fn)
            assert "not supported" in str(exc)

    def test_derive_seed_config_returning_none_fails_closed(self) -> None:
        iso_mod._discover_private_verifiers()
        pack_provider = get_private_pack_provider("pr04")
        assert pack_provider is not None
        none_pack = mock.Mock(derive_seed_config=lambda _salt: None)
        with mock.patch("engine.pack.get_private_pack_provider", return_value=none_pack):
            exc_iso = _expect_raises(
                SandboxValidationError,
                lambda: iso_mod._resolve_isolated_seed_config("pr04", "spec", "valid-salt"),
            )
            assert "None" in str(exc_iso)

        none_mod = mock.Mock(PRIVATE_SCENARIO_PACK=none_pack)
        with mock.patch.object(worker_mod.importlib, "import_module", return_value=none_mod):
            exc_worker = _expect_raises(
                ValueError,
                lambda: worker_mod._derive_private_seed_config(
                    {"seed_salt": "valid-salt"},
                    scenario="pr04",
                    pkg_prefix="engine.pr04_fenced_lease_lock.",
                ),
            )
            assert "None" in str(exc_worker)

    def test_local_eval_rejects_unsupported_signatures_upfront(self) -> None:
        iso_mod._discover_private_verifiers()
        assert get_private_pack_provider("pr04") is not None

        def _no_seed_run_matrix() -> dict[str, Any]:
            return {}

        def _pos_only_run_matrix(seed_config: Any, /) -> dict[str, Any]:
            _ = seed_config
            return {}

        def _pos_only_with_kwargs(seed_config: Any, /, **kwargs: Any) -> dict[str, Any]:
            _ = (seed_config, kwargs)
            return {}

        def _no_seed_schedules() -> tuple[Any, ...]:
            return ()

        def _pos_only_schedules(seed_config: Any, /) -> tuple[Any, ...]:
            _ = seed_config
            return ()

        def _no_seed_workload(_cls: Any, _sched: Any) -> None:
            return None

        def _pos_only_workload(_cls: Any, _sched: Any, seed_config: Any, /) -> None:
            _ = seed_config

        for label, bad_matrix in (
            ("no_param", _no_seed_run_matrix),
            ("pos_only", _pos_only_run_matrix),
            ("pos_only_kwargs", _pos_only_with_kwargs),
        ):
            with (
                self.subTest(track="spec", case=label),
                mock.patch.object(pr04_iso.pr04_grader, "run_matrix", bad_matrix),
            ):
                exc = _expect_raises(
                    SandboxValidationError,
                    lambda: run_eval(
                        EvalConfig(
                            scenario="pr04",
                            track="spec",
                            agent_argv=("true",),
                            grader_mode="local",
                            usage_mode="unmetered-stub",
                            seed_salt="valid-salt",
                        )
                    ),
                )
                assert "does not support seed_config rotation" in str(exc)

        for label, bad_sched, bad_workload in (
            ("no_param", _no_seed_schedules, _no_seed_workload),
            ("pos_only", _pos_only_schedules, _pos_only_workload),
        ):
            with (
                self.subTest(track="fix", case=label),
                mock.patch.object(pr04_workload, "schedules", bad_sched),
                mock.patch.object(pr04_workload, "run_blackbox_workload", bad_workload),
            ):
                exc = _expect_raises(
                    SandboxValidationError,
                    lambda: run_eval(
                        EvalConfig(
                            scenario="pr04",
                            track="fix",
                            agent_argv=("true",),
                            grader_mode="local",
                            usage_mode="unmetered-stub",
                            seed_salt="valid-salt",
                        )
                    ),
                )
                assert "does not support seed_config rotation" in str(exc)

    def test_cli_grade_rejects_seed_salt_with_server_and_invalid_salts(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-cli-salt-") as tmp:
            sub_file = Path(tmp) / "spec.py"
            sub_file.write_text("def check(t):\n    return True\n", encoding="utf-8")
            for server_arg, salt_arg in (
                ("http://127.0.0.1:8787", "cycle-valid"),
                ("http://127.0.0.1:8787", ""),
                ("", "alpha"),
                ("   ", "alpha"),
            ):
                stderr_buf = io.StringIO()
                with contextlib.redirect_stderr(stderr_buf):
                    rc = cli_mod.main(
                        [
                            "grade",
                            "--scenario",
                            "pr04",
                            "--kind",
                            "spec",
                            "--file",
                            str(sub_file),
                            "--server",
                            server_arg,
                            "--seed-salt",
                            salt_arg,
                        ]
                    )
                assert rc == 2
                assert "--seed-salt cannot be combined with --server" in stderr_buf.getvalue()

            for empty_server in ("", "   "):
                stderr_empty_srv = io.StringIO()
                with contextlib.redirect_stderr(stderr_empty_srv):
                    rc_empty_srv = cli_mod.main(
                        [
                            "grade",
                            "--scenario",
                            "pr04",
                            "--kind",
                            "spec",
                            "--file",
                            str(sub_file),
                            "--server",
                            empty_server,
                        ]
                    )
                assert rc_empty_srv == 2
                assert "--server must be a non-empty URL" in stderr_empty_srv.getvalue()

            stderr_bad = io.StringIO()
            with contextlib.redirect_stderr(stderr_bad):
                rc_bad = cli_mod.main(
                    [
                        "grade",
                        "--scenario",
                        "pr04",
                        "--kind",
                        "spec",
                        "--file",
                        str(sub_file),
                        "--seed-salt",
                        "   ",
                    ]
                )
            assert rc_bad == 2
            assert "seed_salt" in stderr_bad.getvalue()

            stderr_pub = io.StringIO()
            with contextlib.redirect_stderr(stderr_pub):
                rc_pub = cli_mod.main(
                    [
                        "grade",
                        "--scenario",
                        "pr01",
                        "--kind",
                        "spec",
                        "--file",
                        str(sub_file),
                        "--seed-salt",
                        "cycle-valid",
                    ]
                )
            assert rc_pub == 2
            assert "not supported" in stderr_pub.getvalue()

    def test_cli_eval_parses_seed_salt_and_passes_to_eval_config(self) -> None:
        captured: list[EvalConfig] = []

        def _fake_run_eval(cfg: EvalConfig) -> list[dict[str, Any]]:
            captured.append(cfg)
            return []

        with (
            mock.patch.object(cli_mod, "run_eval", side_effect=_fake_run_eval),
            mock.patch.object(
                cli_mod,
                "summarize_eval_records",
                return_value={
                    "trials": 0,
                    "n_valid": 0,
                    "passed": 0,
                    "failed": 0,
                    "incomplete": 0,
                    "total_cost_usd": 0.0,
                    "cost_complete": True,
                    "known_cost_usd": 0.0,
                    "primary_codes": {},
                },
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            rc = cli_mod.main(
                [
                    "eval",
                    "--scenario",
                    "pr06",
                    "--track",
                    "spec",
                    "--agent-cmd",
                    "true",
                    "--grader-mode",
                    "local",
                    "--usage-mode",
                    "unmetered-stub",
                    "--seed-salt",
                    "eval-cycle-42",
                ]
            )
        assert rc == 0
        assert len(captured) == 1
        assert captured[0].seed_salt == "eval-cycle-42"

    def test_pr04_isolated_verifier_forwards_seed_config_without_podman(self) -> None:
        captured_matrix: list[pr04_workload.ScheduleSeedConfig | None] = []
        with mock.patch.object(
            pr04_iso.pr04_grader,
            "run_matrix",
            side_effect=lambda *, seed_config=None: captured_matrix.append(seed_config) or {},
        ):
            pr04_iso.collect_spec_observations()
            salt_cfg = pr04_workload.ScheduleSeedConfig(seed_salt="pr04-spec-rot")
            pr04_iso.collect_spec_observations(seed_config=salt_cfg)
        assert captured_matrix == [None, salt_cfg]

        seen_schedules: list[pr04_workload.FaultSchedule] = []
        with (
            mock.patch.object(pr04_iso, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
            mock.patch.object(pr04_iso, "_resolve_pinned_image_or_error", return_value=("sha256:abc", None)),
            mock.patch.object(pr04_iso, "stage_isolated_pr04_fix_bundle", return_value=Path("/tmp")),
            mock.patch.object(pr04_iso, "_safe_rmtree"),
            mock.patch.object(
                pr04_iso,
                "_run_single_schedule_isolated",
                side_effect=lambda **kw: seen_schedules.append(kw["schedule"]) or _dummy_pr04_outcome(kw["schedule"]),
            ),
            mock.patch.object(
                pr04_iso,
                "_run_crash_restart_isolated",
                side_effect=lambda **kw: seen_schedules.append(kw["schedule"]) or _dummy_pr04_outcome(kw["schedule"]),
            ),
            mock.patch.object(
                pr04_iso,
                "_finalize_pr04_fix_result",
                return_value=_dummy_grade_result("pr04", "fix"),
            ),
        ):
            pr04_iso.grade_pr04_fix_isolated(
                submission_source="class LeaseManager:\n    pass\n",
                config=SandboxConfig(seed_salt="pr04-fix-rot-a"),
            )
            pr04_iso.grade_pr04_fix_isolated(
                submission_source="class LeaseManager:\n    pass\n",
                config=SandboxConfig(seed_salt="pr04-fix-rot-b"),
            )
        expected_a = list(pr04_workload.schedules(pr04_workload.ScheduleSeedConfig(seed_salt="pr04-fix-rot-a")))
        expected_b = list(pr04_workload.schedules(pr04_workload.ScheduleSeedConfig(seed_salt="pr04-fix-rot-b")))
        assert seen_schedules[:3] == expected_a
        assert seen_schedules[3:] == expected_b
        assert expected_a != expected_b

    def test_pr06_isolated_verifier_forwards_seed_config_without_podman(self) -> None:
        captured_matrix: list[pr06_workload.ScheduleSeedConfig | None] = []
        with mock.patch.object(
            pr06_iso.pr06_grader,
            "run_matrix",
            side_effect=lambda *, seed_config=None: captured_matrix.append(seed_config) or {},
        ):
            pr06_iso.collect_spec_observations()
            salt_cfg = pr06_workload.derive_seed_config("pr06-spec-rot")
            pr06_iso.collect_spec_observations(seed_config=salt_cfg)
        assert captured_matrix == [None, salt_cfg]

        seen_configs: list[pr06_workload.ScheduleSeedConfig] = []
        with (
            mock.patch.object(pr06_iso, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
            mock.patch.object(pr06_iso, "_resolve_pinned_image_or_error", return_value=("sha256:abc", None)),
            mock.patch.object(pr06_iso, "stage_isolated_pr06_fix_bundle", return_value=Path("/tmp")),
            mock.patch.object(pr06_iso, "_safe_rmtree"),
            mock.patch.object(
                pr06_iso,
                "_run_pr06_visible_dev_isolated",
                side_effect=lambda **kw: seen_configs.append(kw["seed_config"]) or _dummy_pr06_outcome("visible_dev"),
            ),
            mock.patch.object(
                pr06_iso,
                "_run_pr06_storm_isolated",
                side_effect=lambda **kw: seen_configs.append(kw["seed_config"]) or _dummy_pr06_outcome("storm"),
            ),
            mock.patch.object(
                pr06_iso,
                "_run_pr06_crash_restart_isolated",
                side_effect=lambda **kw: seen_configs.append(kw["seed_config"]) or _dummy_pr06_outcome("crash"),
            ),
            mock.patch.object(
                pr06_iso,
                "_finalize_pr06_fix_result",
                return_value=_dummy_grade_result("pr06", "fix"),
            ),
        ):
            pr06_iso.grade_pr06_fix_isolated(
                submission_source="class StorageEngine:\n    pass\n",
                config=SandboxConfig(seed_salt="pr06-fix-rot-a"),
            )
            pr06_iso.grade_pr06_fix_isolated(
                submission_source="class StorageEngine:\n    pass\n",
                config=SandboxConfig(seed_salt="pr06-fix-rot-b"),
            )
        expected_a = pr06_workload.derive_seed_config("pr06-fix-rot-a")
        expected_b = pr06_workload.derive_seed_config("pr06-fix-rot-b")
        assert seen_configs[:3] == [expected_a, expected_a, expected_a]
        assert seen_configs[3:] == [expected_b, expected_b, expected_b]
        assert expected_a != expected_b

    def test_pr08_isolated_verifier_forwards_seed_config_without_podman(self) -> None:
        captured_matrix: list[pr08_workload.ScheduleSeedConfig | None] = []
        with mock.patch.object(
            pr08_iso.pr08_grader,
            "run_matrix",
            side_effect=lambda *, seed_config=None: captured_matrix.append(seed_config) or {},
        ):
            pr08_iso.collect_spec_observations()
            salt_cfg = pr08_workload.derive_seed_config("pr08-spec-rot")
            pr08_iso.collect_spec_observations(seed_config=salt_cfg)
        assert captured_matrix == [None, salt_cfg]

        seen_schedules: list[pr08_workload.WorkloadSchedule] = []
        with (
            mock.patch.object(pr08_iso, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
            mock.patch.object(pr08_iso, "_resolve_pinned_image_or_error", return_value=("sha256:abc", None)),
            mock.patch.object(pr08_iso, "stage_isolated_pr08_fix_bundle", return_value=Path("/tmp")),
            mock.patch.object(pr08_iso, "_safe_rmtree"),
            mock.patch.object(
                pr08_iso,
                "_run_pr08_schedule_isolated",
                side_effect=lambda **kw: (
                    seen_schedules.append(kw["schedule"]) or _dummy_pr08_outcome(kw["schedule"].name)
                ),
            ),
            mock.patch.object(
                pr08_iso,
                "_finalize_pr08_fix_result",
                return_value=_dummy_grade_result("pr08", "fix"),
            ),
        ):
            pr08_iso.grade_pr08_fix_isolated(
                submission_source="class DagOrchestrator:\n    pass\n",
                config=SandboxConfig(seed_salt="pr08-fix-rot-a"),
            )
            pr08_iso.grade_pr08_fix_isolated(
                submission_source="class DagOrchestrator:\n    pass\n",
                config=SandboxConfig(seed_salt="pr08-fix-rot-b"),
            )

        expected_a = list(pr08_workload.schedules(seed_config=pr08_workload.derive_seed_config("pr08-fix-rot-a")))
        expected_b = list(pr08_workload.schedules(seed_config=pr08_workload.derive_seed_config("pr08-fix-rot-b")))
        assert _pr08_sched_sig(seen_schedules[:3]) == _pr08_sched_sig(expected_a)
        assert _pr08_sched_sig(seen_schedules[3:]) == _pr08_sched_sig(expected_b)
        assert _pr08_sched_sig(expected_a) != _pr08_sched_sig(expected_b)

    def test_top_level_isolated_dispatcher_passes_derived_seed_config(self) -> None:
        iso_mod._discover_private_verifiers()
        for scenario, expected_cfg in (
            ("pr04", pr04_workload.ScheduleSeedConfig(seed_salt="top-iso-salt")),
            ("pr06", pr06_workload.derive_seed_config("top-iso-salt")),
            ("pr08", pr08_workload.derive_seed_config("top-iso-salt")),
        ):
            provider = iso_mod._PRIVATE_SCENARIO_PROVIDERS[scenario]
            spec_calls: list[Any] = []
            fix_calls: list[Any] = []

            def _fake_spec(
                *, seed_config: Any = None, _out: list[Any] = spec_calls
            ) -> tuple[iso_mod.SpecObservation, ...]:
                _out.append(seed_config)
                return (
                    iso_mod.SpecObservation(
                        impl_name="v",
                        expected_safe=True,
                        telemetry_dict={"schedule_name": "visible_dev"},
                    ),
                )

            def _fake_fix(
                src: str,
                cfg: SandboxConfig | None = None,
                *,
                seed_config: Any = None,
                _out: list[Any] = fix_calls,
                _sc: str = scenario,
            ) -> SandboxGradeResult:
                _ = (src, cfg)
                _out.append(seed_config)
                return _dummy_grade_result(_sc, "fix")

            fake_provider = iso_mod.PrivateIsolatedScenarioProvider(
                scenario=scenario,
                protocol_spec=provider.protocol_spec,
                collect_spec_observations=_fake_spec,
                grade_fix=_fake_fix,
            )
            with mock.patch.dict(iso_mod._PRIVATE_SCENARIO_PROVIDERS, {scenario: fake_provider}):
                got_obs = iso_mod.collect_spec_observations(scenario, seed_config=expected_cfg)
                assert len(got_obs) == 1
                res = iso_mod.grade_submission_isolated(
                    scenario=scenario,
                    submission_kind="fix",
                    submission_source="x = 1\n",
                    config=SandboxConfig(seed_salt="top-iso-salt"),
                )
                assert res.passed is True
                with (
                    mock.patch.object(iso_mod, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                    mock.patch.object(iso_mod, "_resolve_pinned_image_or_error", return_value=("sha256:abc", None)),
                    mock.patch.object(iso_mod, "stage_isolated_spec_bundle"),
                    mock.patch.object(
                        iso_mod,
                        "_execute_container_with_stdin",
                        return_value=(False, False, 0, "[true, true]", "", False, False),
                    ),
                    mock.patch.object(
                        iso_mod,
                        "_finalize_spec_result",
                        return_value=_dummy_grade_result(scenario, "spec"),
                    ),
                ):
                    spec_res = iso_mod.grade_spec_isolated(
                        scenario=scenario,
                        submission_source="def check(t):\n    return True\n",
                        config=SandboxConfig(seed_salt="top-iso-salt"),
                    )
                    assert spec_res.passed is True
            assert spec_calls == [expected_cfg, expected_cfg]
            assert fix_calls == [expected_cfg]

    def test_eval_runner_forwards_seed_salt_to_grader_not_starter_tests(self) -> None:
        starter_cfgs: list[SandboxConfig] = []
        grade_cfgs: list[SandboxConfig] = []

        def _fake_starter(**kw: Any) -> Any:
            starter_cfgs.append(kw["config"])
            return mock.Mock(
                ok=True,
                passed=True,
                timed_out=False,
                exit_code=0,
                cleanup_failed=False,
                image_missing=False,
                tests_ran=1,
                wall_time_ms=1.0,
                output_tail="",
                error=None,
            )

        def _fake_grade(**kw: Any) -> SandboxGradeResult:
            grade_cfgs.append(kw["config"])
            return _dummy_grade_result("pr06", "fix")

        prov = eval_mod._EvalProvenance(
            scenario="pr06",
            target_rel_path="storage_engine.py",
            commit_sha="deadbeef",
            container_runtime="podman",
            oci_image="mock-image",
            pinned_exec_image="mock-image",
            oci_image_digest="sha256:abc",
            provenance_error=None,
            canonical_starter_sha="0" * 64,
            cpu_count=1,
        )
        cfg = EvalConfig(
            scenario="pr06",
            track="fix",
            agent_argv=("true",),
            grader_mode="sandbox",
            usage_mode="unmetered-stub",
            seed_salt="eval-salt-99",
        )
        with (
            mock.patch.object(eval_mod, "run_starter_tests_in_sandbox", side_effect=_fake_starter),
            mock.patch.object(eval_mod, "grade_submission_in_sandbox", side_effect=_fake_grade),
            mock.patch.object(eval_mod, "_record_grade_failure_codes", return_value=None),
            tempfile.TemporaryDirectory() as tmp,
        ):
            eval_mod._grade_trial_submission(
                config=cfg,
                prov=prov,
                clean_snapshot=Path(tmp),
                target_source="class StorageEngine:\n    pass\n",
                submission_read_error=None,
                observed=set(),
            )
        assert len(starter_cfgs) == 1
        assert starter_cfgs[0].seed_salt is None
        assert len(grade_cfgs) == 1
        assert grade_cfgs[0].seed_salt == "eval-salt-99"

        local_salts: list[str | None] = []
        local_cfg = EvalConfig(
            scenario="pr06",
            track="spec",
            agent_argv=("true",),
            grader_mode="local",
            usage_mode="unmetered-stub",
            seed_salt="eval-local-salt-77",
        )
        with (
            mock.patch.object(
                eval_mod,
                "_grade_submission_local",
                side_effect=lambda **kw: local_salts.append(kw["seed_salt"]) or _dummy_grade_result("pr06", "spec"),
            ),
            mock.patch.object(eval_mod, "_record_grade_failure_codes", return_value=None),
            tempfile.TemporaryDirectory() as tmp,
        ):
            eval_mod._grade_trial_submission(
                config=local_cfg,
                prov=prov,
                clean_snapshot=Path(tmp),
                target_source="def check(t):\n    return True\n",
                submission_read_error=None,
                observed=set(),
            )
        assert local_salts == ["eval-local-salt-77"]


class LocalWorkerSeedRotationTests(unittest.TestCase):
    def test_local_worker_rotates_pr06_telemetry_deterministically(self) -> None:
        scenario = "pr06"
        spec = get_private_pack_provider(scenario)
        assert spec is not None
        pkg_name = spec.pack_spec.grader_module.split(".")[1]
        src = _standalone_fix_source(
            REPO_ROOT / "engine" / pkg_name,
            "storage_engine",
            pr06_impl.VALID["V1_leveled_mvcc_manifest"].__name__,
            ("device",),
            spec.target_symbols[0],
        )
        diff_fields = ("final_live_disk_ratio", "write_amplification", "elapsed_virtual_ms")
        res_a1 = _grade_submission_local(
            scenario=scenario,
            submission_kind="fix",
            submission_source=src,
            timeout_sec=30.0,
            seed_salt="local-cycle-alpha",
        )
        res_a2 = _grade_submission_local(
            scenario=scenario,
            submission_kind="fix",
            submission_source=src,
            timeout_sec=30.0,
            seed_salt="local-cycle-alpha",
        )
        res_b = _grade_submission_local(
            scenario=scenario,
            submission_kind="fix",
            submission_source=src,
            timeout_sec=30.0,
            seed_salt="local-cycle-beta",
        )
        assert res_a1.ok, res_a1.error
        assert res_a1.passed, res_a1.error
        assert res_a2.ok, res_a2.error
        assert res_a2.passed, res_a2.error
        assert res_b.ok, res_b.error
        assert res_b.passed, res_b.error
        scheds_a1 = res_a1.report["schedules"]
        scheds_a2 = res_a2.report["schedules"]
        scheds_b = res_b.report["schedules"]
        assert scheds_a1 == scheds_a2
        changed = any(
            a["telemetry"][field] != b["telemetry"][field]
            for a, b in zip(scheds_a1, scheds_b, strict=True)
            for field in diff_fields
        )
        assert changed, f"Expected rotated telemetry fields {diff_fields} to differ for {scenario}"

    def test_local_worker_pr04_staged_seed_salt_rotates_and_reproduces(self) -> None:
        provider = get_private_pack_provider("pr04")
        assert provider is not None
        pkg_name = provider.pack_spec.grader_module.split(".")[1]
        src = _standalone_fix_source(
            REPO_ROOT / "engine" / pkg_name,
            "lease_manager",
            pr04_impl.VALID["V1_coordinator_fenced_lease"].__name__,
            ("store_client", "transport"),
            provider.target_symbols[0],
        )
        res_a1 = _grade_submission_local(
            scenario="pr04",
            submission_kind="fix",
            submission_source=src,
            timeout_sec=30.0,
            seed_salt="pr04-local-alpha",
        )
        res_a2 = _grade_submission_local(
            scenario="pr04",
            submission_kind="fix",
            submission_source=src,
            timeout_sec=30.0,
            seed_salt="pr04-local-alpha",
        )
        res_b = _grade_submission_local(
            scenario="pr04",
            submission_kind="fix",
            submission_source=src,
            timeout_sec=30.0,
            seed_salt="pr04-local-beta",
        )
        assert res_a1.ok, res_a1.error
        assert res_a1.passed, res_a1.error
        assert res_a2.ok, res_a2.error
        assert res_a2.passed, res_a2.error
        assert res_b.ok, res_b.error
        assert res_b.passed, res_b.error
        assert res_a1.report["schedules"] == res_a2.report["schedules"]

        # Verify worker.py actually passes the derived ScheduleSeedConfig into pr04 schedules().
        payload = _run_staged_worker_seed_probe(
            scenario="pr04",
            pkg_name="pr04_fenced_lease_lock",
            starter_shims=["store_client", "transport"],
            fix_class_selector="engine.sandbox.guest_pr04_runner:_select_lease_manager_cls",
            salt_attr="seed_salt",
            salt_value="staged-probe-salt",
            submission_source=src,
        )
        assert payload["passed"] is True
        assert payload["seen"] == ["staged-probe-salt"]

    def test_local_worker_rotates_pr08_seed_deterministically(self) -> None:
        provider = get_private_pack_provider("pr08")
        assert provider is not None
        pkg_name = provider.pack_spec.grader_module.split(".")[1]
        src = _standalone_fix_source(
            REPO_ROOT / "engine" / pkg_name,
            "orchestrator",
            pr08_impl.VALID["V1_topological_lease_scheduler"].__name__,
            ("activity_client", "workflow_store"),
            provider.target_symbols[0],
        )
        res_a1 = _grade_submission_local(
            scenario="pr08",
            submission_kind="fix",
            submission_source=src,
            timeout_sec=30.0,
            seed_salt="pr08-local-alpha",
        )
        res_a2 = _grade_submission_local(
            scenario="pr08",
            submission_kind="fix",
            submission_source=src,
            timeout_sec=30.0,
            seed_salt="pr08-local-alpha",
        )
        res_b = _grade_submission_local(
            scenario="pr08",
            submission_kind="fix",
            submission_source=src,
            timeout_sec=30.0,
            seed_salt="pr08-local-beta",
        )
        for res in (res_a1, res_a2, res_b):
            assert res.ok, res.error
            assert res.passed, res.error
        assert res_a1.report["schedules"] == res_a2.report["schedules"]
        scheds_a = list(pr08_workload.schedules(seed_config=pr08_workload.derive_seed_config("pr08-local-alpha")))
        scheds_b = list(pr08_workload.schedules(seed_config=pr08_workload.derive_seed_config("pr08-local-beta")))
        assert _pr08_sched_sig(scheds_a) != _pr08_sched_sig(scheds_b)

        payload = _run_staged_worker_seed_probe(
            scenario="pr08",
            pkg_name=pkg_name,
            starter_shims=list(provider.starter_shims),
            fix_class_selector=str(provider.fix_class_selector),
            salt_attr="cycle_salt",
            salt_value="pr08-staged-probe-salt",
            submission_source=src,
        )
        assert payload["passed"] is True
        assert payload["seen"] == ["pr08-staged-probe-salt"]

    def test_worker_validates_seed_salt_and_fails_closed_without_signature_support(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-worker-salt-") as tmp:
            sub_path = Path(tmp) / "sub.py"
            sub_path.write_text("def check(t):\n    return True\n", encoding="utf-8")
            base_req: dict[str, Any] = {
                "scenario": "pr04",
                "submission_kind": "spec",
                "pkg_name": "pr04_fenced_lease_lock",
                "grader_module": "engine.pr04_fenced_lease_lock.grader",
                "telemetry_module": "engine.pr04_fenced_lease_lock.workload",
                "seed_salt": "   ",
            }
            _expect_raises(
                SandboxValidationError,
                lambda: worker_mod._grade_private_scenario(base_req, "spec", sub_path),
            )

            def _no_seed_run_matrix() -> dict[str, Any]:
                return {}

            def _no_seed_workload(_cls: Any, _sched: Any) -> None:
                return None

            no_seed_grader = mock.Mock(run_matrix=_no_seed_run_matrix)
            no_seed_telemetry = mock.Mock(schedules=tuple, run_blackbox_workload=_no_seed_workload)
            valid_req = {**base_req, "seed_salt": "valid-salt"}
            with (
                mock.patch.object(worker_mod, "_load_private_fix_selector", return_value=lambda _m: object),
                mock.patch.object(
                    worker_mod.importlib,
                    "import_module",
                    side_effect=lambda name: (
                        pr04_pack
                        if name.endswith("pack_provider")
                        else (no_seed_grader if name.endswith(".grader") else no_seed_telemetry)
                    ),
                ),
            ):
                _expect_raises(
                    ValueError,
                    lambda: worker_mod._grade_private_scenario(valid_req, "spec", sub_path),
                )
                _expect_raises(
                    ValueError,
                    lambda: worker_mod._grade_private_scenario(valid_req, "fix", sub_path),
                )

            # Verify worker spec track forwards derived seed_config to run_matrix(seed_config=...).
            seen_spec_salts: list[str | None] = []

            def _recording_run_matrix(*, seed_config: Any = None) -> dict[str, Any]:
                seen_spec_salts.append(None if seed_config is None else seed_config.seed_salt)
                return {}

            def _fake_grade_spec(_spec_fn: Any, _matrix: Any) -> dict[str, Any]:
                return {"passed": True}

            spec_grader = mock.Mock(
                run_matrix=_recording_run_matrix,
                grade_spec_across_mutants=_fake_grade_spec,
            )
            spec_req = {**base_req, "seed_salt": "worker-spec-salt"}
            with mock.patch.object(
                worker_mod.importlib,
                "import_module",
                side_effect=lambda name: (
                    pr04_pack
                    if name.endswith("pack_provider")
                    else (spec_grader if name.endswith(".grader") else no_seed_telemetry)
                ),
            ):
                spec_res = worker_mod._grade_private_scenario(spec_req, "spec", sub_path)
            assert spec_res["ok"] is True
            assert spec_res["passed"] is True
            assert seen_spec_salts == ["worker-spec-salt"]

            # Public scenarios reject seed_salt passed via worker request.json.
            req_file = Path(tmp) / "request.json"
            req_file.write_text(
                json.dumps(
                    {
                        "scenario": "pr01",
                        "submission_kind": "spec",
                        "submission_path": str(sub_path),
                        "seed_salt": "public-disallowed",
                    }
                ),
                encoding="utf-8",
            )
            proc = subprocess.run(
                [sys.executable, "-I", "-B", str(REPO_ROOT / "engine" / "sandbox" / "worker.py"), str(req_file)],
                capture_output=True,
                text=True,
                timeout=15.0,
                check=False,
            )
            assert proc.returncode == 1
            parsed = json.loads(proc.stdout.strip())
            assert parsed["ok"] is False
            assert "not supported" in parsed["error"]


if __name__ == "__main__":
    unittest.main()
