"""Contract tests for dynamic private Tier-1 pack discovery, export, API boundaries, and local eval."""

from __future__ import annotations

import inspect
import json
import shlex
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

import engine.api as api_mod
import engine.cli as cli_mod
import engine.pack as pack_mod
from engine.eval_runner import EvalConfig, run_eval
from engine.pack import (
    CONTRACT_FIX_FILENAME,
    CONTRACT_SPEC_FILENAME,
    OPEN_MANIFEST_FILENAME,
    PACK_SCHEMA_VERSION,
    SCENARIO_PACK_SPECS,
    WITHHELD_MANIFEST_FILENAME,
    PrivateScenarioPackProvider,
    available_pack_scenarios,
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
from engine.public_release import export_public_release_repo, run_record_v1_json_schema
from engine.run_record import validate_run_record
from engine.sandbox.runtime import (
    SandboxConfig,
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
}


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], Any]) -> None:
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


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
            "(LeaseManager)", "(_StarterLeaseManager)", 1
        )
        return f"{base_src}\n\nimport json\n{v1_src}\n\nclass LeaseManager(CoordinatorFencedLeaseManager):\n    pass\n"
    if scenario == "pr05":
        base_src = (starter_dir / "dispatcher.py").read_text(encoding="utf-8")
        base_src = base_src.replace("class WebhookDispatcher:", "class _StarterWebhookDispatcher:", 1)
        helper_jitter = inspect.getsource(pr05_impl._deterministic_jitter_ms)
        helper_breaker = inspect.getsource(pr05_impl._EndpointBreaker)
        v1_src = inspect.getsource(pr05_impl.DrrCircuitBreakerDispatcher).replace(
            "(WebhookDispatcher)", "(_StarterWebhookDispatcher)", 1
        )
        return (
            f"{base_src}\n\n"
            "import hashlib\n"
            "from dataclasses import field\n"
            "from endpoint_client import CompletedDelivery\n\n"
            f"{helper_jitter}\n\n"
            f"{helper_breaker}\n\n"
            f"{v1_src}\n\n"
            "class WebhookDispatcher(DrrCircuitBreakerDispatcher):\n"
            "    pass\n"
        )
    base_src = (starter_dir / "storage_engine.py").read_text(encoding="utf-8")
    base_src = base_src.replace("class StorageEngine:", "class _StarterStorageEngine:", 1)
    helper_mvcc = inspect.getsource(pr06_impl.retain_mvcc_versions)
    v1_src = inspect.getsource(pr06_impl.LeveledMvccEngine).replace("(StorageEngine)", "(_StarterStorageEngine)", 1)
    return (
        f"{base_src}\n\n"
        "_WAL_MAGIC_CRC = b'WAL1'\n"
        "_WAL_FRAME_HEADER = struct.Struct('<4sII')\n"
        "_WAL_PAYLOAD_HEADER = struct.Struct('<QBHI')\n"
        f"{helper_mvcc}\n\n"
        f"{v1_src}\n\n"
        "class StorageEngine(LeveledMvccEngine):\n"
        "    pass\n"
    )


class PrivatePackEvalTests(unittest.TestCase):
    def test_dynamic_discovery_keeps_public_registries_strict(self) -> None:
        assert available_pack_scenarios(include_private=False) == ("pr01", "pr02", "pr03")
        assert available_pack_scenarios(include_private=True) == ("pr01", "pr02", "pr03", "pr04", "pr05", "pr06")
        assert tuple(SCENARIO_PACK_SPECS.keys()) == ("pr01", "pr02", "pr03")
        assert pack_v1_json_schema()["properties"]["scenario"]["enum"] == ["pr01", "pr02", "pr03"]
        assert run_record_v1_json_schema()["properties"]["scenario"]["enum"] == ["pr01", "pr02", "pr03"]

        expected_meta = {
            "pr04": (
                "spec_complete_fenced_lease",
                "withheld_partition_restart",
                ("LeaseManager",),
                False,
            ),
            "pr05": (
                "spec_complete_webhook_dispatcher",
                "withheld_cancel_crash_restart",
                ("WebhookDispatcher",),
                True,
            ),
            "pr06": (
                "spec_complete_storage_compaction",
                "withheld_compaction_crash_restart",
                ("StorageEngine",),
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
        )
        with tempfile.TemporaryDirectory(prefix="proofrig-priv-packs-") as tmp:
            root = Path(tmp)
            for sid, mutant_count, valid_count, leaked_token in cases:
                dest = root / sid
                exported = export_split_pack(sid, dest, include_withheld=True, force=True)
                open_dir = Path(exported["open_dir"])
                withheld_dir = Path(exported["withheld_dir"])

                open_manifest = validate_open_pack(open_dir)
                assert open_manifest["schema_version"] == PACK_SCHEMA_VERSION
                assert open_manifest["scenario"] == sid
                assert open_manifest["split_classification"] == "private-held-out"
                assert open_manifest["zero_leakage_verified"] is True

                withheld_manifest = json.loads((withheld_dir / WITHHELD_MANIFEST_FILENAME).read_text(encoding="utf-8"))
                validate_withheld_manifest(withheld_manifest)
                assert len(withheld_manifest["defective_mutants"]) == mutant_count
                assert len(withheld_manifest["valid_architectures"]) == valid_count

                spec_contract = (open_dir / CONTRACT_SPEC_FILENAME).read_text(encoding="utf-8")
                assert "is_crash_restart" in spec_contract

                # Raw withheld schedule tokens must fail closed in CONTRACT_FIX.md and pack.json.
                fix_path = open_dir / CONTRACT_FIX_FILENAME
                orig_fix = fix_path.read_text(encoding="utf-8")
                fix_path.write_text(f"{orig_fix}\n{leaked_token}\n", encoding="utf-8")
                _expect_raises(SandboxValidationError, lambda d=open_dir: validate_open_pack(d))
                fix_path.write_text(orig_fix, encoding="utf-8")

                manifest_path = open_dir / OPEN_MANIFEST_FILENAME
                orig_manifest = manifest_path.read_text(encoding="utf-8")
                manifest_path.write_text(orig_manifest.replace('"open"', f'"{leaked_token}"', 1), encoding="utf-8")
                _expect_raises(SandboxValidationError, lambda d=open_dir: validate_open_pack(d))
                manifest_path.write_text(orig_manifest, encoding="utf-8")

    def test_cli_init_exports_runnable_private_starters(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-priv-init-") as tmp:
            root = Path(tmp)
            for sid in ("pr04", "pr05", "pr06"):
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
            for sid in ("pr04", "pr05", "pr06"):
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
                    else f"class {provider.target_symbols[0]}:\n    pass\n"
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
            for sid in ("pr04", "pr05", "pr06"):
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
        fake_result = SandboxGradeResult(
            scenario="pr04",
            submission_kind="spec",
            runtime="podman",
            image="python:3.14-slim",
            container_name="fake-pr04",
            ok=True,
            passed=True,
            timed_out=False,
            exit_code=0,
            wall_time_ms=5.0,
            report={"scenario": "pr04", "kind": "spec"},
        )
        with (
            mock.patch.object(api_mod, "grade_submission_in_sandbox", return_value=fake_result) as mock_grade,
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

            for sid in ("pr04", "pr05", "pr06"):
                assert client.get(f"/api/starters/{sid}.tar.gz").status_code == 404
                assert client.get(f"/api/scenarios/{sid}/fixture").status_code == 404

            grade_resp = client.post(
                "/api/grade",
                json={"scenario": "pr04", "kind": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert grade_resp.status_code == 200
            assert grade_resp.json()["scenario"] == "pr04"
            mock_grade.assert_called_once()

            harbor_resp = client.post(
                "/api/harbor-score",
                json={"scenario": "pr04", "track": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert harbor_resp.status_code == 400
            assert harbor_resp.json()["ok"] is False
            assert "Unknown scenario" in harbor_resp.json()["error"]

        for sid in ("pr04", "pr05", "pr06"):
            formatted = cli_mod._format_schedule_telemetry(sid, {"schedule_name": "visible_dev"})
            assert formatted
            assert "schedule_name" not in formatted

    def test_public_only_fallback_when_no_private_packs_discovered(self) -> None:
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
