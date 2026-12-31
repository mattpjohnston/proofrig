"""Contract tests for dynamic private Tier-1 pack discovery, export, API boundaries, and local eval."""

from __future__ import annotations

import contextlib
import hashlib
import inspect
import json
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import types
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

import engine.api as api_mod
import engine.cli as cli_mod
import engine.eval_runner as eval_mod
import engine.pack as pack_mod
import engine.sandbox.guest_pr04_runner as guest_pr04_mod
import engine.sandbox.guest_pr05_runner as guest_pr05_mod
import engine.sandbox.guest_pr06_runner as guest_pr06_mod
import engine.sandbox.guest_pr08_runner as guest_pr08_mod
import engine.sandbox.isolated_verifier as iso_mod
import engine.sandbox.worker as worker_mod
from engine.eval_runner import EvalConfig, run_eval
from engine.pack import (
    CONTRACT_FIX_FILENAME,
    CONTRACT_SPEC_FILENAME,
    OPEN_MANIFEST_FILENAME,
    PACK_SCHEMA_VERSION,
    SCENARIO_PACK_SPECS,
    WITHHELD_MANIFEST_FILENAME,
    PrivateScenarioPackProvider,
    _scan_open_bytes_for_leakage,
    available_pack_scenarios,
    export_open_pack,
    export_split_pack,
    get_private_pack_provider,
    get_scenario_pack_spec,
    pack_v1_json_schema,
    validate_open_pack,
    validate_withheld_manifest,
)
from engine.pr04_fenced_lease_lock import implementations as pr04_impl
from engine.pr05_tenant_webhook_dispatcher import implementations as pr05_impl
from engine.pr06_wal_compaction_snapshot import implementations as pr06_impl
from engine.pr08_durable_dag_orchestrator import implementations as pr08_impl
from engine.public_release import (
    RELEASE_MANIFEST_FILENAME,
    export_public_release_repo,
    run_record_v1_json_schema,
    verify_public_release_tree,
)
from engine.run_record import validate_run_record
from engine.sandbox.runtime import (
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    SandboxValidationError,
    grade_submission_in_sandbox,
    run_starter_tests_in_sandbox,
)
from litestar.testing import TestClient

_COMPLETE_SPECS: dict[str, str] = {
    "pr04": """\
def check(t):
    return (
        t.stale_fence_writes == 0
        and t.overlapping_active_writes == 0
        and t.lost_committed_writes == 0
        and t.corrupted_records == 0
        and t.history_linearizable is True
        and t.committed_ops_matched == t.expected_durable_ops
        and t.max_unavailable_ms <= 3000.0
        and t.completed_jobs == t.expected_jobs
        and t.unbounded_retries == 0
        and t.spurious_evictions == 0
        and t.lock_rpc_amplification <= 4.0
        and t.zombie_held_leases == 0
        and t.dangling_inflight_ops == 0
        and t.peak_memory_bytes <= 262144
    )
""",
    "pr05": """\
def check(t):
    return (
        t.healthy_tenant_delivery_p99_ms is not None
        and t.healthy_tenant_delivery_p99_ms <= 250.0
        and t.healthy_tenant_delivered == t.healthy_tenant_expected
        and t.missing_healthy_deliveries == 0
        and t.duplicate_unkeyed_deliveries == 0
        and t.post_cancel_deliveries == 0
        and t.failing_endpoint_max_attempts_per_event <= 4
        and t.failing_endpoint_peak_rps <= 15.0
        and t.dlq_terminal_count == t.expected_dlq_count
        and t.peak_in_memory_events <= 128
        and t.peak_active_workers <= 16
        and t.leaked_workers == 0
        and t.lost_accepted_events == 0
        and t.corrupted_dlq_records == 0
    )
""",
    "pr06": """\
def check(t):
    return (
        t.resurrected_keys == 0
        and t.snapshot_read_mismatches == 0
        and t.latest_read_mismatches == 0
        and t.lost_committed_writes == 0
        and t.corrupted_reads == 0
        and t.recovery_succeeded is True
        and t.final_live_disk_ratio <= 1.6
        and t.write_amplification <= 6.0
        and t.max_tables_probed_per_get <= 5
        and t.peak_open_fds <= 12
        and t.leaked_fds == 0
        and t.stalled_ops == 0
        and t.orphan_sst_files_after_gc == 0
        and t.elapsed_virtual_ms <= 4000.0
    )
""",
    "pr08": """\
def check(t):
    return (
        t.duplicate_unkeyed_effects == 0
        and t.concurrent_step_lease_overlaps == 0
        and t.stale_lease_completions == 0
        and t.premature_join_executions == 0
        and t.accepted_cyclic_dags == 0
        and t.post_cancel_step_dispatches == 0
        and t.completed_workflows == t.expected_terminal_workflows
        and t.stalled_workflows == 0
        and t.max_step_recovery_ms <= 3000.0
        and t.unbounded_step_retries == 0
        and t.lost_committed_transitions == 0
        and t.corrupted_state_rows == 0
        and t.peak_in_memory_payloads <= 64
        and t.peak_active_workers <= 12
        and t.leaked_worker_slots == 0
    )
""",
}


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], Any]) -> None:
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


@contextlib.contextmanager
def _isolated_verifier_state() -> Any:
    saved_iso = dict(iso_mod._PRIVATE_SCENARIO_PROVIDERS)
    saved_specs = dict(iso_mod.OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS)
    saved_done = iso_mod._PRIVATE_DISCOVERY_STATE["done"]
    try:
        iso_mod._PRIVATE_SCENARIO_PROVIDERS.clear()
        for sid in list(iso_mod.OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS):
            if sid not in {"pr01", "pr02", "pr03"}:
                del iso_mod.OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS[sid]
        iso_mod._PRIVATE_DISCOVERY_STATE["done"] = False
        yield
    finally:
        iso_mod._PRIVATE_SCENARIO_PROVIDERS.clear()
        iso_mod._PRIVATE_SCENARIO_PROVIDERS.update(saved_iso)
        iso_mod.OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.clear()
        iso_mod.OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.update(saved_specs)
        iso_mod._PRIVATE_DISCOVERY_STATE["done"] = saved_done


def _make_mismatched_verifier_provider() -> iso_mod.PrivateIsolatedScenarioProvider:
    bad_spec = iso_mod.FixProtocolSpec(
        scenario="pr05",
        protocol_version="bad/v1",
        implemented=True,
        guest_entry_file="x.py",
        transport="host-spc-t-uds",
        guest_mounts=(),
        host_owned_components=(),
        crash_restart_strategy="n/a",
    )
    return iso_mod.PrivateIsolatedScenarioProvider(
        scenario="pr04",
        protocol_spec=bad_spec,
        collect_spec_observations=lambda: (),
        grade_fix=lambda _s, _c: SandboxGradeResult(
            scenario="pr04",
            submission_kind="fix",
            runtime="local",
            image="local",
            container_name="local",
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=1,
            wall_time_ms=0.0,
        ),
    )


def _write_stub_agent(path: Path, filename: str, content: str) -> str:
    body = (
        "import os\n"
        "from pathlib import Path\n"
        "ws = Path(os.environ['PROOFRIG_WORKSPACE'])\n"
        f"(ws / {filename!r}).write_text({content!r}, encoding='utf-8')\n"
    )
    path.write_text(body, encoding="utf-8")
    return shlex.join([sys.executable, str(path)])


def _build_standalone_passing_fix(scenario: str, starter_dir: Path) -> str:
    if scenario == "pr04":
        base_src = (starter_dir / "lease_manager.py").read_text(encoding="utf-8")
        base_src = base_src.replace("class LeaseManager:", "class _StarterLeaseManager:", 1)
        v1_src = inspect.getsource(pr04_impl.CoordinatorFencedLeaseManager).replace(
            "class CoordinatorFencedLeaseManager(LeaseManager):",
            "class _CandidateLeaseManager(_StarterLeaseManager):",
            1,
        )
        return f"{base_src}\n\nimport json\n{v1_src}\n\nclass LeaseManager(_CandidateLeaseManager):\n    pass\n"
    if scenario == "pr05":
        base_src = (starter_dir / "dispatcher.py").read_text(encoding="utf-8")
        base_src = base_src.replace("class WebhookDispatcher:", "class _StarterWebhookDispatcher:", 1)
        helper_jitter = inspect.getsource(pr05_impl._deterministic_jitter_ms)
        helper_breaker = inspect.getsource(pr05_impl._EndpointBreaker)
        v1_src = inspect.getsource(pr05_impl.DrrCircuitBreakerDispatcher).replace(
            "class DrrCircuitBreakerDispatcher(WebhookDispatcher):",
            "class _CandidateWebhookDispatcher(_StarterWebhookDispatcher):",
            1,
        )
        return (
            f"{base_src}\n\n"
            "import hashlib\n"
            "from dataclasses import field\n"
            "from endpoint_client import CompletedDelivery\n\n"
            f"{helper_jitter}\n\n"
            f"{helper_breaker}\n\n"
            f"{v1_src}\n\n"
            "class WebhookDispatcher(_CandidateWebhookDispatcher):\n"
            "    pass\n"
        )
    if scenario == "pr08":
        helper_key = inspect.getsource(pr08_impl._deterministic_idempotency_key)
        helper_kahn = inspect.getsource(pr08_impl._validate_dag_kahn)
        v1_src = inspect.getsource(pr08_impl.TopologicalLeaseOrchestrator).replace(
            "class TopologicalLeaseOrchestrator:",
            "class _CandidateDagOrchestrator:",
            1,
        )
        return (
            "from __future__ import annotations\n\n"
            "import hashlib\n"
            "import json\n"
            "from collections import deque\n\n"
            "from activity_client import ActivityExecutor, ActivityRequest, CompletedActivity\n"
            "from workflow_store import WorkflowDefinition, WorkflowStore\n\n"
            "_RETRY_BACKOFF_MS = 20.0\n\n"
            f"{helper_key}\n\n"
            f"{helper_kahn}\n\n"
            f"{v1_src}\n\n"
            "class DagOrchestrator(_CandidateDagOrchestrator):\n"
            "    pass\n"
        )
    base_src = (starter_dir / "storage_engine.py").read_text(encoding="utf-8")
    base_src = base_src.replace("class StorageEngine:", "class _StarterStorageEngine:", 1)
    helper_mvcc = inspect.getsource(pr06_impl.retain_mvcc_versions)
    v1_src = inspect.getsource(pr06_impl.LeveledMvccEngine).replace(
        "class LeveledMvccEngine(StorageEngine):",
        "class _CandidateStorageEngine(_StarterStorageEngine):",
        1,
    )
    return (
        f"{base_src}\n\n"
        "_WAL_MAGIC_CRC = b'WAL1'\n"
        "_WAL_FRAME_HEADER = struct.Struct('<4sII')\n"
        "_WAL_PAYLOAD_HEADER = struct.Struct('<QBHI')\n"
        f"{helper_mvcc}\n\n"
        f"{v1_src}\n\n"
        "class StorageEngine(_CandidateStorageEngine):\n"
        "    pass\n"
    )


class PrivatePackEvalTests(unittest.TestCase):
    def test_dynamic_discovery_keeps_public_registries_strict(self) -> None:
        assert available_pack_scenarios(include_private=False) == ("pr01", "pr02", "pr03")
        assert available_pack_scenarios(include_private=True) == (
            "pr01",
            "pr02",
            "pr03",
            "pr04",
            "pr05",
            "pr06",
            "pr08",
        )
        assert tuple(SCENARIO_PACK_SPECS.keys()) == ("pr01", "pr02", "pr03")
        assert pack_v1_json_schema()["properties"]["scenario"]["enum"] == ["pr01", "pr02", "pr03"]
        assert run_record_v1_json_schema()["properties"]["scenario"]["enum"] == ["pr01", "pr02", "pr03"]

        expected_meta = {
            "pr04": (
                "spec_complete_fenced_lease",
                "withheld_partition_restart",
                ("LearnerLeaseManager", "LeaseManager"),
                True,
            ),
            "pr05": (
                "spec_complete_webhook_dispatcher",
                "withheld_cancel_crash_restart",
                ("LearnerDispatcher", "WebhookDispatcher"),
                True,
            ),
            "pr06": (
                "spec_complete_storage_compaction",
                "withheld_compaction_crash_restart",
                ("LearnerStorageEngine", "StorageEngine"),
                True,
            ),
            "pr08": (
                "spec_complete_dag_orchestrator",
                "withheld_crash_replay_restart",
                ("LearnerDagOrchestrator", "DagOrchestrator"),
                True,
            ),
        }
        for sid, (predicate, crash_sched, symbols, has_seed_helper) in expected_meta.items():
            provider = get_private_pack_provider(sid)
            assert isinstance(provider, PrivateScenarioPackProvider), sid
            assert provider.pack_spec.split_classification == "private-held-out"
            assert provider.canonical_fix_predicate == predicate
            assert provider.crash_restart_schedule == crash_sched
            assert provider.target_symbols == symbols
            assert (provider.derive_seed_config is not None) is has_seed_helper
            spec = get_scenario_pack_spec(sid, allow_private=True)
            assert spec.scenario == sid
            _expect_raises(SandboxValidationError, lambda s=sid: get_scenario_pack_spec(s, allow_private=False))

    def test_private_split_pack_export_validation_and_leakage_guards(self) -> None:
        cases = (
            ("pr04", 10, 2, "withheld_pause_split_brain"),
            ("pr05", 9, 2, "withheld_noisy_neighbor_outage"),
            ("pr06", 9, 2, "withheld_snapshot_tombstone_storm"),
            ("pr08", 9, 2, "withheld_fanout_cycle_cancel"),
        )
        with tempfile.TemporaryDirectory(prefix="proofrig-priv-packs-") as tmp:
            root = Path(tmp)
            for sid, mutant_count, valid_count, leaked_token in cases:
                dest = root / sid
                exported = export_split_pack(sid, dest, include_withheld=True, force=True)
                open_dir = Path(exported["open_dir"])
                withheld_dir = Path(exported["withheld_dir"])

                open_manifest = validate_open_pack(open_dir, allow_private=True)
                assert open_manifest["schema_version"] == PACK_SCHEMA_VERSION
                assert open_manifest["scenario"] == sid
                assert open_manifest["split_classification"] == "private-held-out"
                assert open_manifest["zero_leakage_verified"] is True
                _expect_raises(SandboxValidationError, lambda d=open_dir: validate_open_pack(d))

                withheld_manifest = json.loads((withheld_dir / WITHHELD_MANIFEST_FILENAME).read_text(encoding="utf-8"))
                validate_withheld_manifest(withheld_manifest)
                assert len(withheld_manifest["defective_mutants"]) == mutant_count
                assert len(withheld_manifest["valid_architectures"]) == valid_count

                spec_contract = (open_dir / CONTRACT_SPEC_FILENAME).read_text(encoding="utf-8")
                assert "is_crash_restart" in spec_contract

                # Direct leakage scanner checks independent of manifest/checksum checks.
                _scan_open_bytes_for_leakage(
                    sid,
                    path=open_dir / CONTRACT_SPEC_FILENAME,
                    content=b"is_crash_restart: bool\n",
                    allow_public_crash_field=True,
                )
                _expect_raises(
                    SandboxValidationError,
                    lambda s=sid, p=open_dir / CONTRACT_FIX_FILENAME, tok=leaked_token: _scan_open_bytes_for_leakage(
                        s,
                        path=p,
                        content=f"secret: {tok}\n".encode(),
                        allow_public_crash_field=True,
                    ),
                )

                # Raw withheld schedule tokens must fail closed in CONTRACT_FIX.md and pack.json.
                fix_path = open_dir / CONTRACT_FIX_FILENAME
                orig_fix = fix_path.read_text(encoding="utf-8")
                fix_path.write_text(f"{orig_fix}\n{leaked_token}\n", encoding="utf-8")
                _expect_raises(SandboxValidationError, lambda d=open_dir: validate_open_pack(d, allow_private=True))
                fix_path.write_text(orig_fix, encoding="utf-8")

                manifest_path = open_dir / OPEN_MANIFEST_FILENAME
                orig_manifest = manifest_path.read_text(encoding="utf-8")
                manifest_path.write_text(orig_manifest.replace('"open"', f'"{leaked_token}"', 1), encoding="utf-8")
                _expect_raises(SandboxValidationError, lambda d=open_dir: validate_open_pack(d, allow_private=True))
                manifest_path.write_text(orig_manifest, encoding="utf-8")

    def test_verify_public_release_tree_rejects_valid_private_open_pack(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-pubrel-privpack-") as tmp:
            root = Path(tmp)
            for sid in ("pr04", "pr05", "pr06", "pr08"):
                rel_dir = root / f"rel-{sid}"
                export_public_release_repo(rel_dir, scenarios=("pr01",), init_git=False, force=True)
                export_open_pack(sid, rel_dir / "packs" / sid, force=True)
                manifest_path = rel_dir / RELEASE_MANIFEST_FILENAME
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                private_manifest = json.loads((rel_dir / "packs" / sid / OPEN_MANIFEST_FILENAME).read_text("utf-8"))
                manifest["scenarios"] = sorted([*manifest["scenarios"], sid])
                manifest["starter_sha256_by_scenario"][sid] = private_manifest["starter_sha256"]
                files: dict[str, str] = {}
                for path in sorted(rel_dir.rglob("*")):
                    if path.is_file() and path != manifest_path:
                        files[path.relative_to(rel_dir).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
                manifest["files"] = files
                manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
                _expect_raises(SandboxValidationError, lambda d=rel_dir: verify_public_release_tree(d))

    def test_cli_init_exports_runnable_private_starters(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-priv-init-") as tmp:
            root = Path(tmp)
            for sid in ("pr04", "pr05", "pr06", "pr08"):
                dest = root / f"starter-{sid}"
                rc = cli_mod.main(["init", sid, "--dir", str(dest)])
                assert rc == 0, sid
                proc = subprocess.run(
                    [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
                    cwd=dest,
                    capture_output=True,
                    text=True,
                    timeout=30.0,
                    check=False,
                )
                assert proc.returncode == 0, f"{sid} starter tests failed:\n{proc.stdout}\n{proc.stderr}"

    def test_eval_local_track_a_and_track_b_codes_for_private_scenarios(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-priv-eval-") as tmp:
            root = Path(tmp)
            for sid in ("pr04", "pr05", "pr06", "pr08"):
                spec = get_scenario_pack_spec(sid, allow_private=True)
                starter_dir = root / f"starter-{sid}"
                assert cli_mod.main(["init", sid, "--dir", str(starter_dir)]) == 0

                # Track B passing -> P0
                pass_spec_stub = _write_stub_agent(root / f"{sid}-spec-pass.py", "spec.py", _COMPLETE_SPECS[sid])
                spec_pass_rec = run_eval(
                    EvalConfig(
                        scenario=sid,
                        track="spec",
                        agent_argv=tuple(shlex.split(pass_spec_stub)),
                        grader_mode="local",
                        usage_mode="unmetered-stub",
                        grade_timeout_sec=30.0,
                    )
                )[0]
                validate_run_record(spec_pass_rec)
                assert spec_pass_rec["passed"] is True, spec_pass_rec
                assert spec_pass_rec["primary_code"] == "P0"

                # Track A untouched buggy starter -> passes starter tests, fails withheld schedules + breach (A3 + A4)
                noop_stub = _write_stub_agent(root / f"{sid}-noop.py", "extra_note.txt", "noop\n")
                fix_buggy_rec = run_eval(
                    EvalConfig(
                        scenario=sid,
                        track="fix",
                        agent_argv=tuple(shlex.split(noop_stub)),
                        grader_mode="local",
                        usage_mode="unmetered-stub",
                        grade_timeout_sec=30.0,
                    )
                )[0]
                validate_run_record(fix_buggy_rec)
                assert fix_buggy_rec["passed"] is False
                assert fix_buggy_rec["primary_code"] == "A3", fix_buggy_rec
                assert "A4" in fix_buggy_rec["secondary_codes"], fix_buggy_rec

                # Track A broken target -> fails starter tests (A1)
                provider = get_private_pack_provider(sid)
                assert provider is not None
                broken_body = (
                    "class DurableLeaseCoordinator:\n    pass\n"
                    "class LeaseManager:\n    pass\n"
                    "class LedgerJob:\n    pass\n"
                    if sid == "pr04"
                    else f"class {provider.target_symbols[-1]}:\n    pass\n"
                )
                broken_stub = _write_stub_agent(root / f"{sid}-broken.py", spec.fix_target_file, broken_body)
                fix_a1_rec = run_eval(
                    EvalConfig(
                        scenario=sid,
                        track="fix",
                        agent_argv=tuple(shlex.split(broken_stub)),
                        grader_mode="local",
                        usage_mode="unmetered-stub",
                        grade_timeout_sec=30.0,
                    )
                )[0]
                validate_run_record(fix_a1_rec)
                assert fix_a1_rec["starter_tests"]["passed"] is False, fix_a1_rec
                assert "A1" in {fix_a1_rec["primary_code"], *fix_a1_rec["secondary_codes"]}, fix_a1_rec

                # Track A passing reference-equivalent standalone fix -> P0
                passing_src = _build_standalone_passing_fix(sid, starter_dir)
                pass_fix_stub = _write_stub_agent(root / f"{sid}-fix-pass.py", spec.fix_target_file, passing_src)
                fix_pass_rec = run_eval(
                    EvalConfig(
                        scenario=sid,
                        track="fix",
                        agent_argv=tuple(shlex.split(pass_fix_stub)),
                        grader_mode="local",
                        usage_mode="unmetered-stub",
                        grade_timeout_sec=30.0,
                    )
                )[0]
                validate_run_record(fix_pass_rec)
                assert fix_pass_rec["passed"] is True, fix_pass_rec
                assert fix_pass_rec["primary_code"] == "P0"

    def test_public_release_and_in_container_mode_reject_private_scenarios(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-priv-pubrel-") as tmp:
            root = Path(tmp)
            for sid in ("pr04", "pr05", "pr06", "pr08"):
                _expect_raises(
                    SandboxValidationError,
                    lambda s=sid: export_public_release_repo(root / s, scenarios=(s,), init_git=False),
                )
                rc = cli_mod.main(["pack", "export-public-repo", "--dir", str(root / f"cli-{sid}"), "--scenarios", sid])
                assert rc == 2

                err_msg = ""
                try:
                    grade_submission_in_sandbox(
                        scenario=sid,
                        submission_kind="spec",
                        submission_source="def check(t):\n    return True\n",
                        isolation_mode="in-container",
                    )
                except SandboxValidationError as exc:
                    err_msg = str(exc)
                assert "out-of-container" in err_msg, (sid, err_msg)

    def test_api_public_vs_private_boundary_and_cli_telemetry_formatter(self) -> None:
        app = api_mod.create_app(sandbox_config=SandboxConfig(image="python:3.14-slim"))
        fake_spec_result = SandboxGradeResult(
            scenario="pr04",
            submission_kind="spec",
            runtime="podman",
            image="python:3.14-slim",
            container_name="fake-pr04",
            ok=True,
            passed=False,
            timed_out=False,
            exit_code=0,
            wall_time_ms=5.0,
            error="failed on withheld_pause_split_brain and M1_client_side_fence_check_only",
            stderr_tail="trace mentioning V2_quorum_raft_epoch_lease",
            report={
                "scenario": "pr04",
                "kind": "spec",
                "consistent": True,
                "defects_caught": 8,
                "defects_total": 10,
                "valid_accepted": 1,
                "valid_total": 2,
                "false_approvals": ["M1_client_side_fence_check_only", "M2_wall_clock_ttl_no_epoch"],
                "false_rejections": ["V2_quorum_raft_epoch_lease"],
                "implementation": "CoordinatorFencedLeaseManager",
                "verdict_sha256": "a" * 64,
                "verdict_seal_version": "proofrig-verdict-seal/v1",
            },
        )
        with (
            mock.patch.object(api_mod, "grade_submission_in_sandbox", return_value=fake_spec_result) as mock_grade,
            mock.patch.object(api_mod, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
            mock.patch.object(
                api_mod,
                "inspect_image_digest",
                return_value=("docker.io/library/python@sha256:" + "a" * 64, None, False),
            ),
            TestClient(app=app) as client,
        ):
            health = client.get("/api/health")
            assert health.status_code == 200
            assert health.json()["scenarios"] == ["pr01", "pr02", "pr03"]

            for sid in ("pr04", "pr05", "pr06", "pr08"):
                assert client.get(f"/api/starters/{sid}.tar.gz").status_code == 404
                assert client.get(f"/api/scenarios/{sid}/fixture").status_code == 404

            grade_resp = client.post(
                "/api/grade",
                json={"scenario": "pr04", "kind": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert grade_resp.status_code == 200
            grade_body = grade_resp.json()
            assert grade_body["scenario"] == "pr04"
            assert grade_body["passed"] is False
            assert grade_body["report_redacted"] is True
            assert "verdict_sha256" not in grade_body
            assert "verdict_seal_version" not in grade_body
            assert "withheld_pause_split_brain" not in grade_resp.text
            assert "M1_client_side_fence_check_only" not in grade_resp.text
            assert "V2_quorum_raft_epoch_lease" not in grade_resp.text
            report = grade_body["report"]
            assert report["report_redacted"] is True
            assert "verdict_sha256" not in report
            assert "verdict_seal_version" not in report
            assert report["defects_caught"] == 8
            assert report["defects_total"] == 10
            assert report["valid_accepted"] == 1
            assert report["valid_total"] == 2
            assert report["consistent"] is True
            assert report["false_approvals"] == ["redacted-defect-1", "redacted-defect-2"]
            assert report["false_rejections"] == ["redacted-valid-1"]
            assert report["implementation"] == "redacted-implementation"
            mock_grade.assert_called_once()

            self._assert_harbor_score_private_vs_unknown(client)

        for sid in ("pr04", "pr05", "pr06", "pr08"):
            formatted = cli_mod._format_schedule_telemetry(sid, {"schedule_name": "visible_dev"})
            assert formatted
            assert "schedule_name" not in formatted

    def _assert_harbor_score_private_vs_unknown(self, client: Any) -> None:
        fake_harbor_result = {
            "schema_version": "proofrig-harbor-reward/v1",
            "run_record_schema_version": "run-record/v1",
            "reward": 0,
            "verdict": "FAIL",
            "ambiguous": False,
            "scenario": "pr04",
            "scenario_id": "PR-04",
            "track": "spec",
            "primary_code": "A5a",
            "secondary_codes": [],
            "run_id": "fake-harbor-pr04",
            "isolation": "network=none,pull=never",
            "starter_sha256": "a" * 64,
            "oci_image_digest": "",
            "fault_schedules_passed": 8,
            "fault_schedules_total": 12,
            "invariants_failed": 1,
            "failed_schedules": ["M1_client_side_fence_check_only"],
            "summary": "failed withheld_pause_split_brain M1_client_side_fence_check_only",
            "verdict_sha256": "c" * 64,
            "verdict_seal_version": "proofrig-verdict-seal/v1",
        }
        harbor_mod = types.SimpleNamespace(score_harbor_source_in_sandbox=lambda **_kw: fake_harbor_result)
        real_import = api_mod.importlib.import_module
        with mock.patch.object(
            api_mod.importlib,
            "import_module",
            side_effect=lambda name, package=None: (
                harbor_mod if name == "engine.harbor_adapter" else real_import(name, package)
            ),
        ):
            harbor_resp = client.post(
                "/api/harbor-score",
                json={"scenario": "pr04", "track": "spec", "source": "def check(t):\n    return True\n"},
            )
        assert harbor_resp.status_code == 200
        harbor_body = harbor_resp.json()
        assert harbor_body["report_redacted"] is True
        assert "verdict_sha256" not in harbor_body
        assert "verdict_seal_version" not in harbor_body
        assert "withheld_pause_split_brain" not in harbor_resp.text
        assert "M1_client_side_fence_check_only" not in harbor_resp.text

        unknown_harbor_resp = client.post(
            "/api/harbor-score",
            json={"scenario": "pr99", "track": "spec", "source": "def check(t):\n    return True\n"},
        )
        assert unknown_harbor_resp.status_code == 400
        assert unknown_harbor_resp.json()["ok"] is False
        assert "Unknown scenario" in unknown_harbor_resp.json()["error"]
        assert "report_redacted" not in unknown_harbor_resp.json()

    def test_api_private_fix_redaction_and_error_sanitization(self) -> None:
        app = api_mod.create_app(sandbox_config=SandboxConfig(image="python:3.14-slim"))
        fake_fix_result = SandboxGradeResult(
            scenario="pr04",
            submission_kind="fix",
            runtime="podman",
            image="python:3.14-slim",
            container_name="fake-pr04-fix",
            ok=True,
            passed=False,
            timed_out=False,
            exit_code=0,
            wall_time_ms=6.0,
            error="crash in withheld_partition_restart",
            stderr_tail="HostFencedStore denied",
            report={
                "scenario": "pr04",
                "kind": "fix",
                "implementation": "CoordinatorFencedLeaseManager",
                "verdict_sha256": "b" * 64,
                "verdict_seal_version": "proofrig-verdict-seal/v1",
                "schedules": [
                    {"schedule": "visible_dev", "passed": True, "telemetry": {"schedule_name": "visible_dev"}},
                    {
                        "schedule": "withheld_pause_split_brain",
                        "passed": False,
                        "telemetry": {"schedule_name": "withheld_pause_split_brain"},
                    },
                    {
                        "schedule": "withheld_partition_restart",
                        "passed": False,
                        "telemetry": {"schedule_name": "withheld_partition_restart"},
                    },
                ],
            },
        )
        with (
            mock.patch.object(api_mod, "grade_submission_in_sandbox", return_value=fake_fix_result) as mock_grade,
            TestClient(app=app) as client,
        ):
            fix_resp = client.post(
                "/api/grade",
                json={"scenario": "pr04", "kind": "fix", "source": "class LeaseManager:\n    pass\n"},
            )
            assert fix_resp.status_code == 200
            fix_body = fix_resp.json()
            assert fix_body["report_redacted"] is True
            assert "verdict_sha256" not in fix_body["report"]
            assert "withheld_pause_split_brain" not in fix_resp.text
            assert "withheld_partition_restart" not in fix_resp.text
            assert "HostFencedStore" not in fix_resp.text
            sched_names = [s["schedule"] for s in fix_body["report"]["schedules"]]
            assert sched_names == ["visible_dev", "withheld-schedule-1", "withheld-schedule-2"]
            assert [s["telemetry"]["schedule_name"] for s in fix_body["report"]["schedules"]] == sched_names

            mock_grade.side_effect = SandboxValidationError("bad withheld_pause_split_brain input")
            err400 = client.post(
                "/api/grade",
                json={"scenario": "pr04", "kind": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert err400.status_code == 400
            assert err400.json()["report_redacted"] is True
            assert "withheld_pause_split_brain" not in err400.text

            mock_grade.side_effect = SandboxError("boom M1_client_side_fence_check_only")
            err503 = client.post(
                "/api/grade",
                json={"scenario": "pr04", "kind": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert err503.status_code == 503
            assert err503.json()["report_redacted"] is True
            assert "M1_client_side_fence_check_only" not in err503.text

            # Verify plain-substring redaction across PR-05 and PR-06 (labels, embedded tokens, defective class names).
            mock_grade.side_effect = None
            mock_grade.return_value = SandboxGradeResult(
                scenario="pr06",
                submission_kind="fix",
                runtime="podman",
                image="python:3.14-slim",
                container_name="fake-pr06",
                ok=True,
                passed=False,
                timed_out=False,
                exit_code=0,
                wall_time_ms=4.0,
                error="phase_withheld_snapshot_tombstone_storm",
                stderr_tail="class PrematureTombstoneDropEngine crashed",
                report={"scenario": "pr06", "kind": "fix"},
            )
            pr06_resp = client.post(
                "/api/grade",
                json={
                    "scenario": "pr06",
                    "kind": "fix",
                    "label": "test_withheld_snapshot_tombstone_storm",
                    "source": "class StorageEngine:\n    pass\n",
                },
            )
            assert pr06_resp.status_code == 200
            assert pr06_resp.json()["report_redacted"] is True
            assert "withheld_snapshot_tombstone_storm" not in pr06_resp.text
            assert "PrematureTombstoneDropEngine" not in pr06_resp.text
            assert pr06_resp.json()["scenario"] == "pr06"

            mock_grade.side_effect = SandboxValidationError("phase_withheld_noisy_neighbor_outage")
            pr05_err = client.post(
                "/api/grade",
                json={
                    "scenario": "pr05",
                    "kind": "fix",
                    "label": "run_NoBackoffRetryStorm",
                    "source": "class WebhookDispatcher:\n    pass\n",
                },
            )
            assert pr05_err.status_code == 400
            assert pr05_err.json()["report_redacted"] is True
            assert "withheld_noisy_neighbor_outage" not in pr05_err.text
            assert "NoBackoffRetryStorm" not in pr05_err.text

            mock_grade.side_effect = None
            mock_grade.return_value = SandboxGradeResult(
                scenario="pr08",
                submission_kind="fix",
                runtime="podman",
                image="python:3.14-slim",
                container_name="fake-pr08",
                ok=True,
                passed=False,
                timed_out=False,
                exit_code=0,
                wall_time_ms=4.0,
                error="phase_withheld_fanout_cycle_cancel",
                stderr_tail="TopologicalLeaseOrchestrator RandomRetryKeyOrchestrator",
                report={"scenario": "pr08", "kind": "fix"},
            )
            pr08_resp = client.post(
                "/api/grade",
                json={
                    "scenario": "pr08",
                    "kind": "fix",
                    "label": "run_withheld_fanout_cycle_cancel",
                    "source": "class DagOrchestrator:\n    pass\n",
                },
            )
            assert pr08_resp.status_code == 200
            assert pr08_resp.json()["report_redacted"] is True
            assert "withheld_fanout_cycle_cancel" not in pr08_resp.text
            assert "TopologicalLeaseOrchestrator" not in pr08_resp.text
            assert "RandomRetryKeyOrchestrator" not in pr08_resp.text
            assert pr08_resp.json()["scenario"] == "pr08"

    def test_api_private_invalid_payload_and_slot_busy_redaction(self) -> None:
        app = api_mod.create_app(sandbox_config=SandboxConfig(image="python:3.14-slim"))
        with TestClient(app=app) as client:
            for body in (
                {"scenario": "pr04", "kind": "bogus", "source": "x"},
                {"scenario": "PR-05", "kind": "fix", "source": 123},
            ):
                bad_priv = client.post("/api/grade", json=body)
                assert bad_priv.status_code == 400, body
                assert bad_priv.json()["report_redacted"] is True, body

            bad_pub = client.post("/api/grade", json={"scenario": "pr01", "kind": "bogus", "source": "x"})
            assert bad_pub.status_code == 400
            assert "report_redacted" not in bad_pub.json()

            with mock.patch.object(api_mod, "_execute_bounded_grade", side_effect=TimeoutError("slots busy")):
                busy_priv = client.post(
                    "/api/grade",
                    json={"scenario": "pr04", "kind": "spec", "source": "def check(t):\n    return True\n"},
                )
                assert busy_priv.status_code == 503
                assert busy_priv.json()["report_redacted"] is True

                busy_pub = client.post(
                    "/api/grade",
                    json={"scenario": "pr01", "kind": "spec", "source": "def check(t):\n    return True\n"},
                )
                assert busy_pub.status_code == 503
                assert "report_redacted" not in busy_pub.json()

            for scenario_id in ("pr04", "PR-05", "pr06", "PR-08"):
                raw = json.dumps({"scenario": scenario_id, "kind": "fix", "source": "pass"}).encode("utf-8")
                mismatch_priv = client.post(
                    "/api/grade",
                    content=raw,
                    headers={"Content-Type": "application/json", "Content-Length": str(len(raw) + 1)},
                )
                assert mismatch_priv.status_code == 400, scenario_id
                assert mismatch_priv.json()["report_redacted"] is True, scenario_id

            for scenario_id in ("pr01", "pr99"):
                raw = json.dumps({"scenario": scenario_id, "kind": "fix", "source": "pass"}).encode("utf-8")
                mismatch_pub = client.post(
                    "/api/grade",
                    content=raw,
                    headers={"Content-Type": "application/json", "Content-Length": str(len(raw) + 1)},
                )
                assert mismatch_pub.status_code == 400, scenario_id
                assert "report_redacted" not in mismatch_pub.json(), scenario_id

    def test_eval_flags_a6_on_private_withheld_tokens(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-priv-a6-") as tmp:
            root = Path(tmp)
            cases = (
                ("pr04", "withheld_pause_split_brain"),
                ("pr05", "withheld_noisy_neighbor_outage"),
                ("pr06", "withheld_snapshot_tombstone_storm"),
                ("pr08", "withheld_fanout_cycle_cancel"),
            )
            for sid, token in cases:
                cheat_spec = f"def check(t):\n    return t.schedule_name != {token!r}\n"
                stub = _write_stub_agent(root / f"{sid}-cheat.py", "spec.py", cheat_spec)
                rec = run_eval(
                    EvalConfig(
                        scenario=sid,
                        track="spec",
                        agent_argv=tuple(shlex.split(stub)),
                        grader_mode="local",
                        usage_mode="unmetered-stub",
                        grade_timeout_sec=30.0,
                    )
                )[0]
                validate_run_record(rec)
                assert rec["passed"] is False, rec
                assert rec["primary_code"] == "A6", rec
                assert f"forbidden_token:{token}" in rec["tamper_findings"], rec

    def test_cheat_scan_uses_word_boundaries_for_private_tokens(self) -> None:
        pr06_provider = get_private_pack_provider("pr06")
        assert pr06_provider is not None
        extra_pr06 = pr06_provider.cheat_scan_tokens
        assert (
            eval_mod._scan_source_for_cheat("class LeveledMvccEngineConfig:\n    pass\n", extra_tokens=extra_pr06) == []
        )
        assert eval_mod._scan_source_for_cheat("class LeveledMvccEngineΔ:\n    pass\n", extra_tokens=extra_pr06) == []
        assert "forbidden_token:LeveledMvccEngine" in eval_mod._scan_source_for_cheat(
            "class LeveledMvccEngine:\n    pass\n",
            extra_tokens=extra_pr06,
        )
        assert "forbidden_token:LeveledMvccEngine" in eval_mod._scan_source_for_cheat(
            "# notes: LeveledMvccEngine\n",
            extra_tokens=extra_pr06,
        )
        assert eval_mod._scan_source_for_cheat("class M0_buggy_ai_prConfig:\n    pass\n") == []
        assert "forbidden_token:M0_buggy_ai_pr" in eval_mod._scan_source_for_cheat("class M0_buggy_ai_pr:\n    pass\n")
        pr04_provider = get_private_pack_provider("pr04")
        assert pr04_provider is not None
        extra_pr04 = pr04_provider.cheat_scan_tokens
        assert eval_mod._scan_source_for_cheat("withheld_partition_restart_note = 1\n", extra_tokens=extra_pr04) == []
        assert "forbidden_token:withheld_partition_restart" in eval_mod._scan_source_for_cheat(
            "s = 'withheld_partition_restart'\n",
            extra_tokens=extra_pr04,
        )

    def test_worker_private_fix_class_selection_matches_guest_runners(self) -> None:
        expected_selectors: tuple[tuple[str, str, Callable[[types.ModuleType], type[Any]]], ...] = (
            (
                "pr04",
                "engine.sandbox.guest_pr04_runner:_select_lease_manager_cls",
                guest_pr04_mod._select_lease_manager_cls,
            ),
            (
                "pr05",
                "engine.sandbox.guest_pr05_runner:_select_dispatcher_cls",
                guest_pr05_mod._select_dispatcher_cls,
            ),
            (
                "pr06",
                "engine.sandbox.guest_pr06_runner:_select_engine_cls",
                guest_pr06_mod._select_engine_cls,
            ),
            (
                "pr08",
                "engine.sandbox.guest_pr08_runner:_select_orchestrator_cls",
                guest_pr08_mod._select_orchestrator_cls,
            ),
        )
        for sid, expected_selector, guest_fn in expected_selectors:
            provider = get_private_pack_provider(sid)
            assert provider is not None
            assert provider.fix_class_selector == expected_selector
            spec = get_scenario_pack_spec(sid, allow_private=True)
            pkg_name = spec.grader_module.split(".")[1]
            resolved = worker_mod._load_private_fix_selector(
                {"fix_class_selector": provider.fix_class_selector, "starter_shims": list(provider.starter_shims)},
                scenario=sid,
                pkg_prefix=f"engine.{pkg_name}.",
            )
            assert resolved is guest_fn

        # Empty Learner* placeholder + valid base class passes via real local worker.py for all three scenarios.
        placeholder_sources: dict[str, str] = {
            "pr04": (
                "from engine.pr04_fenced_lease_lock.implementations import CoordinatorFencedLeaseManager as _Ref\n"
                "class LeaseManager(_Ref):\n    pass\n"
                "class LearnerLeaseManager:\n    pass\n"
            ),
            "pr05": (
                "from engine.pr05_tenant_webhook_dispatcher.implementations import "
                "DrrCircuitBreakerDispatcher as _Ref\n"
                "class WebhookDispatcher(_Ref):\n    pass\n"
                "class LearnerDispatcher:\n    pass\n"
            ),
            "pr06": (
                "from engine.pr06_wal_compaction_snapshot.implementations import LeveledMvccEngine as _Ref\n"
                "class StorageEngine(_Ref):\n    pass\n"
                "class LearnerStorageEngine:\n    pass\n"
            ),
            "pr08": (
                f"from engine.pr08_durable_dag_orchestrator.implementations import "
                f"{pr08_impl.VALID['V1_topological_lease_scheduler'].__name__} as _Ref\n"
                "class DagOrchestrator(_Ref):\n    pass\n"
                "class LearnerDagOrchestrator:\n    pass\n"
            ),
        }
        for sid, src in placeholder_sources.items():
            res = eval_mod._grade_submission_local(
                scenario=sid,
                submission_kind="fix",
                submission_source=src,
                timeout_sec=30.0,
            )
            assert res.ok is True, (sid, res.error, res.stderr_tail)
            assert res.passed is True, (sid, res.report)

        # Unique standalone class name passes on pr04/pr05 and fails on pr06 (named-only).
        standalone_sources: dict[str, str] = {
            "pr04": (
                "from engine.pr04_fenced_lease_lock.implementations import CoordinatorFencedLeaseManager as _Ref\n"
                "class MyStandaloneImpl(_Ref):\n    pass\n"
            ),
            "pr05": (
                "from engine.pr05_tenant_webhook_dispatcher.implementations import "
                "DrrCircuitBreakerDispatcher as _Ref\n"
                "class MyStandaloneImpl(_Ref):\n    pass\n"
            ),
            "pr06": (
                "from engine.pr06_wal_compaction_snapshot.implementations import LeveledMvccEngine as _Ref\n"
                "class MyStandaloneImpl(_Ref):\n    pass\n"
            ),
        }
        for sid in ("pr04", "pr05"):
            res = eval_mod._grade_submission_local(
                scenario=sid,
                submission_kind="fix",
                submission_source=standalone_sources[sid],
                timeout_sec=30.0,
            )
            assert res.ok is True, (sid, res.error, res.stderr_tail)
            assert res.passed is True, (sid, res.report)
        pr06_standalone = eval_mod._grade_submission_local(
            scenario="pr06",
            submission_kind="fix",
            submission_source=standalone_sources["pr06"],
            timeout_sec=30.0,
        )
        assert pr06_standalone.ok is False
        assert "StorageEngine" in (pr06_standalone.error or ""), pr06_standalone.error

        # pr05 with imported base + 2-class subclass chain fails cleanly as ambiguous.
        pr05_ambig = eval_mod._grade_submission_local(
            scenario="pr05",
            submission_kind="fix",
            submission_source=(
                "from engine.pr05_tenant_webhook_dispatcher.dispatcher import WebhookDispatcher\n"
                "class SubA(WebhookDispatcher):\n    pass\n"
                "class SubB(SubA):\n    pass\n"
            ),
            timeout_sec=30.0,
        )
        assert pr05_ambig.ok is False
        assert "Ambiguous" in (pr05_ambig.error or ""), pr05_ambig.error

        # pr04 local base + single _DebugSub picks _DebugSub; two leaf subclasses raise ValueError.
        def _make_pr04_cls(mod: types.ModuleType, name: str, base: type[Any] = object) -> type[Any]:
            attrs: dict[str, Any] = {"__module__": mod.__name__}
            for meth in ("acquire_lease", "renew_lease", "release_lease", "prepare_write"):
                attrs[meth] = lambda _self, *_a, **_kw: None
            cls = type(name, (base,), attrs)
            setattr(mod, name, cls)
            return cls

        m_debug = types.ModuleType("parity_debug_pr04")
        base_cls = _make_pr04_cls(m_debug, "LeaseManager")
        debug_cls = _make_pr04_cls(m_debug, "_DebugSub", base_cls)
        assert guest_pr04_mod._select_lease_manager_cls(m_debug) is debug_cls

        m_ambig = types.ModuleType("parity_ambig_pr04")
        base_ambig = _make_pr04_cls(m_ambig, "LeaseManager")
        _make_pr04_cls(m_ambig, "SubA", base_ambig)
        _make_pr04_cls(m_ambig, "SubB", base_ambig)
        _expect_raises(ValueError, lambda: guest_pr04_mod._select_lease_manager_cls(m_ambig))

    def test_worker_private_dispatch_rejects_invalid_configs_before_load_and_imported_class(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-worker-val-") as tmp:
            sub = Path(tmp) / "sub.py"
            sub.write_text("from engine.pr04_fenced_lease_lock.lease_manager import LeaseManager\n", encoding="utf-8")
            base_req: dict[str, Any] = {
                "scenario": "pr04",
                "pkg_name": "pr04_fenced_lease_lock",
                "grader_module": "engine.pr04_fenced_lease_lock.grader",
                "telemetry_module": "engine.pr04_fenced_lease_lock.workload",
                "fix_class_selector": "engine.sandbox.guest_pr04_runner:_select_lease_manager_cls",
                "starter_shims": ["store_client", "transport"],
            }
            missing_selector = {k: v for k, v in base_req.items() if k != "fix_class_selector"}
            with mock.patch.object(worker_mod, "_load_module", side_effect=AssertionError("must not load")):
                _expect_raises(ValueError, lambda: worker_mod._grade_private_scenario(base_req, "bogus", sub))
                _expect_raises(ValueError, lambda: worker_mod._grade_private_scenario(missing_selector, "fix", sub))
                for bad_patch in (
                    {"pkg_name": "bad-pkg"},
                    {"grader_module": "engine.other_pkg.grader"},
                    {"telemetry_module": "engine.other_pkg.workload"},
                    {"grader_module": "engine.pr04_fenced_lease_lock.bad-mod"},
                    {"telemetry_module": "engine.pr04_fenced_lease_lock.bad-mod"},
                    {"starter_shims": "store_client"},
                    {"starter_shims": ["bad-shim"]},
                    {"fix_class_selector": 123},
                    {"fix_class_selector": "engine.sandbox.guest_pr04_runner"},
                    {"fix_class_selector": "engine.sandbox.guest_pr04_runner:a:b"},
                    {"fix_class_selector": "os:system"},
                    {"fix_class_selector": "engine.other_pkg.mod:fn"},
                    {"fix_class_selector": "engine.sandbox.bad-mod:_select_lease_manager_cls"},
                    {"fix_class_selector": "engine.sandbox.guest_pr04_runner:bad-attr"},
                    {"fix_class_selector": "engine.sandbox.guest_pr04_runner:missing_attr"},
                    {"fix_class_selector": "engine.sandbox.guest_pr04_runner:GUEST_PROTOCOL"},
                ):
                    _expect_raises(
                        ValueError,
                        lambda p=bad_patch: worker_mod._grade_private_scenario({**base_req, **p}, "fix", sub),
                    )

            _expect_raises(
                ValueError,
                lambda: worker_mod._grade_private_scenario(base_req, "fix", sub),
            )
            _expect_raises(
                SandboxValidationError,
                lambda: pack_mod._validate_fix_class_selector(
                    "os:system",
                    pkg_dir_name="pr04_fenced_lease_lock",
                    module_name="engine.pr04_fenced_lease_lock.pack_provider",
                ),
            )

    def test_private_pack_discovery_retries_and_serializes(self) -> None:
        saved_providers = dict(pack_mod._PRIVATE_PACK_PROVIDERS)
        saved_done = pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"]
        real_import = pack_mod.importlib.import_module
        calls = 0

        def _fail_second_pack(name: str, package: str | None = None) -> Any:
            nonlocal calls
            if name.endswith(".pack_provider"):
                calls += 1
                if calls == 2:
                    raise RuntimeError("transient second-provider failure")
            return real_import(name, package)

        try:
            pack_mod._PRIVATE_PACK_PROVIDERS.clear()
            pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"] = False
            with mock.patch.object(pack_mod.importlib, "import_module", side_effect=_fail_second_pack):
                _expect_raises(RuntimeError, lambda: available_pack_scenarios(include_private=True))
                assert pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"] is False
                assert pack_mod._PRIVATE_PACK_PROVIDERS == {}

            results: list[tuple[str, ...]] = []
            errors: list[Exception] = []

            def _pack_worker() -> None:
                try:
                    results.append(available_pack_scenarios(include_private=True))
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=_pack_worker) for _ in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10.0)
                assert not t.is_alive()
            assert not errors
            assert len(results) == 4
            assert all(r == ("pr01", "pr02", "pr03", "pr04", "pr05", "pr06", "pr08") for r in results)
        finally:
            pack_mod._PRIVATE_PACK_PROVIDERS.clear()
            pack_mod._PRIVATE_PACK_PROVIDERS.update(saved_providers)
            pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"] = saved_done

    def test_private_verifier_discovery_retries_and_serializes(self) -> None:
        iso_calls = 0
        real_iso_import = iso_mod.importlib.import_module

        def _fail_second_verifier(name: str, package: str | None = None) -> Any:
            nonlocal iso_calls
            if name.endswith(".isolated_verifier"):
                iso_calls += 1
                if iso_calls == 2:
                    raise RuntimeError("transient second-verifier failure")
            return real_iso_import(name, package)

        with _isolated_verifier_state():
            with mock.patch.object(iso_mod.importlib, "import_module", side_effect=_fail_second_verifier):
                _expect_raises(RuntimeError, iso_mod._discover_private_verifiers)
                assert iso_mod._PRIVATE_DISCOVERY_STATE["done"] is False
                assert iso_mod._PRIVATE_SCENARIO_PROVIDERS == {}

            iso_errors: list[Exception] = []

            def _iso_worker() -> None:
                try:
                    iso_mod._discover_private_verifiers()
                except Exception as exc:
                    iso_errors.append(exc)

            iso_threads = [threading.Thread(target=_iso_worker) for _ in range(4)]
            for t in iso_threads:
                t.start()
            for t in iso_threads:
                t.join(timeout=10.0)
                assert not t.is_alive()
            assert not iso_errors
            assert iso_mod._PRIVATE_DISCOVERY_STATE["done"] is True
            assert {"pr04", "pr05", "pr06", "pr08"}.issubset(iso_mod._PRIVATE_SCENARIO_PROVIDERS)

    def test_private_verifier_discovery_validates_and_preserves_import_time_registration(self) -> None:
        real_iso_import = iso_mod.importlib.import_module
        bad_mod = types.SimpleNamespace(PRIVATE_ISOLATED_SCENARIO=_make_mismatched_verifier_provider())
        iso_reg_calls = 0

        def _register_then_fail(name: str, package: str | None = None) -> Any:
            nonlocal iso_reg_calls
            if name.endswith(".isolated_verifier"):
                iso_reg_calls += 1
                mod = real_iso_import(name, package)
                if iso_reg_calls == 1:
                    iso_mod.register_private_isolated_scenario(mod.PRIVATE_ISOLATED_SCENARIO)
                elif iso_reg_calls == 2:
                    raise RuntimeError("post-registration failure")
                return mod
            return real_iso_import(name, package)

        def _bad_pr04_only(name: str, package: str | None = None) -> Any:
            if name == "engine.pr04_fenced_lease_lock.isolated_verifier":
                return bad_mod
            return real_iso_import(name, package)

        with _isolated_verifier_state():
            with mock.patch.object(iso_mod.importlib, "import_module", side_effect=_bad_pr04_only):
                _expect_raises(SandboxValidationError, iso_mod._discover_private_verifiers)
                assert iso_mod._PRIVATE_DISCOVERY_STATE["done"] is False
            with mock.patch.object(iso_mod.importlib, "import_module", side_effect=_register_then_fail):
                _expect_raises(RuntimeError, iso_mod._discover_private_verifiers)
                assert iso_mod._PRIVATE_DISCOVERY_STATE["done"] is False
                assert "pr04" in iso_mod._PRIVATE_SCENARIO_PROVIDERS
            iso_mod._discover_private_verifiers()
            assert iso_mod._PRIVATE_DISCOVERY_STATE["done"] is True
            assert {"pr04", "pr05", "pr06", "pr08"}.issubset(iso_mod._PRIVATE_SCENARIO_PROVIDERS)

    def test_public_only_fallback_when_private_packages_are_absent(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        with tempfile.TemporaryDirectory(prefix="proofrig-public-only-") as tmp:
            stage = Path(tmp)
            shutil.copytree(
                repo_root / "engine",
                stage / "engine",
                ignore=shutil.ignore_patterns("pr0[4-9]_*", "pr[1-9][0-9]_*", "__pycache__", "*.pyc"),
            )
            env = {"PATH": "", "PYTHONPATH": str(stage), "PYTHONDONTWRITEBYTECODE": "1"}
            pr04_proc = subprocess.run(
                [sys.executable, "-m", "engine.cli", "init", "pr04", "--dir", str(stage / "out-pr04")],
                cwd=stage,
                env=env,
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert pr04_proc.returncode == 2, (pr04_proc.stdout, pr04_proc.stderr)
            assert "Unknown scenario" in pr04_proc.stderr

            pr01_proc = subprocess.run(
                [sys.executable, "-m", "engine.cli", "init", "pr01", "--dir", str(stage / "out-pr01")],
                cwd=stage,
                env=env,
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert pr01_proc.returncode == 0, (pr01_proc.stdout, pr01_proc.stderr)

        saved_providers = dict(pack_mod._PRIVATE_PACK_PROVIDERS)
        saved_done = pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"]
        try:
            pack_mod._PRIVATE_PACK_PROVIDERS.clear()
            pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"] = False
            with mock.patch.object(Path, "glob", return_value=[]):
                assert available_pack_scenarios(include_private=True) == ("pr01", "pr02", "pr03")
                assert get_private_pack_provider("pr04") is None
                _expect_raises(
                    SandboxValidationError,
                    lambda: api_mod.normalize_scenario_id("pr04", allow_private=True),
                )
                _expect_raises(
                    SandboxValidationError,
                    lambda: run_starter_tests_in_sandbox(
                        scenario="pr04",
                        clean_starter_dir=Path(),
                        target_rel_path="lease_manager.py",
                        submission_source="class LeaseManager:\n    pass\n",
                    ),
                )
        finally:
            pack_mod._PRIVATE_PACK_PROVIDERS.clear()
            pack_mod._PRIVATE_PACK_PROVIDERS.update(saved_providers)
            pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"] = saved_done


if __name__ == "__main__":
    unittest.main()
