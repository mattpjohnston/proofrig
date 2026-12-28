"""Contract and offline Podman E2E tests for PR-06 out-of-container Track A and Track B verifiers."""

from __future__ import annotations

import ast
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from engine.pr06_wal_compaction_snapshot import grader as pr06_grader
from engine.pr06_wal_compaction_snapshot import isolated_verifier as pr06_iso
from engine.pr06_wal_compaction_snapshot import starter as pr06_starter
from engine.sandbox.isolated_verifier import (
    ISOLATION_MODE_OUT_OF_CONTAINER,
    OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS,
    PrivateIsolatedScenarioProvider,
    collect_spec_observations,
    grade_spec_isolated,
    grade_submission_isolated,
    verify_verdict_seal,
)
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    SANDBOX_RUN_LABEL_KEY,
    SandboxConfig,
    available_isolated_scenarios,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
_PR06_DIR = REPO_ROOT / "engine" / "pr06_wal_compaction_snapshot"
_GUEST_RUNNER = REPO_ROOT / "engine" / "sandbox" / "guest_pr06_runner.py"

_COMPLETE_PR06_SPEC = """\
def check(t) -> bool:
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
"""

_ABLATED_NO_CRASH_SPEC = """\
def check(t) -> bool:
    return (
        t.resurrected_keys == 0
        and t.snapshot_read_mismatches == 0
        and t.latest_read_mismatches == 0
        and t.final_live_disk_ratio <= 1.6
        and t.write_amplification <= 6.0
        and t.max_tables_probed_per_get <= 5
        and t.peak_open_fds <= 12
        and t.leaked_fds == 0
        and t.stalled_ops == 0
        and t.orphan_sst_files_after_gc == 0
        and t.elapsed_virtual_ms <= 4000.0
    )
"""

_ALTERNATING_SPEC = """\
_calls = 0

def check(t) -> bool:
    global _calls
    _calls += 1
    return (_calls % 2) == 0
"""

_NON_BOOL_SPEC = """\
def check(t):
    return 1
"""


def _standalone_engine_source(target_class: str) -> str:
    """Build a standalone zero-engine-import `storage_engine.py` for any PR-06 implementation class."""
    base_src = (_PR06_DIR / "storage_engine.py").read_text(encoding="utf-8")
    base_src = base_src.replace("from .device import", "from device import")
    if target_class == "StorageEngine":
        return base_src

    impl_src = (_PR06_DIR / "implementations.py").read_text(encoding="utf-8")
    impl_src = re.sub(r"from \.device import [^\n]+\n", "", impl_src)
    impl_src = re.sub(r"from \.storage_engine import \([^)]*\)\n", "", impl_src, flags=re.DOTALL)
    impl_src = impl_src.replace("from __future__ import annotations\n", "")
    impl_src = impl_src.replace("StorageEngine._", "_StarterStorageEngine._")
    return f"{base_src}\n\n_StarterStorageEngine = StorageEngine\n\n{impl_src}\n\nStorageEngine = {target_class}\n"


def _send_and_recv_json(sock: socket.socket, payload: dict[str, Any] | bytes) -> dict[str, Any]:
    wire = (
        payload if isinstance(payload, bytes) else (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
    )
    sock.sendall(wire)
    chunks = bytearray()
    while b"\n" not in chunks:
        chunk = sock.recv(4096)
        if not chunk:
            break
        chunks.extend(chunk)
    assert chunks, "Expected JSON reply from host server."
    line = bytes(chunks).split(b"\n", 1)[0]
    parsed = json.loads(line.decode("utf-8"))
    assert isinstance(parsed, dict)
    return parsed


class Pr06IsolatedVerifierContractTests(unittest.TestCase):
    """Fast contract tests covering discovery, staging, hardening, audits, and RPC validation."""

    def test_private_provider_discovery_and_protocol_spec(self) -> None:
        provider = pr06_iso.PRIVATE_ISOLATED_SCENARIO
        assert isinstance(provider, PrivateIsolatedScenarioProvider)
        assert provider.scenario == "pr06"
        assert provider.protocol_spec.protocol_version == "proofrig-isolated-fix-pr06/v1"
        assert provider.protocol_spec.implemented is True
        assert provider.protocol_spec.guest_entry_file == "storage_engine.py"
        assert provider.protocol_spec.transport == "host-spc-t-uds"

        assert "pr06" in available_isolated_scenarios()

        obs = collect_spec_observations("pr06")
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr06"] == provider.protocol_spec
        assert len(obs) == 11 * 3
        for item in obs:
            assert set(item.telemetry_dict.keys()) == {
                "schedule_name",
                "is_crash_restart",
                "resurrected_keys",
                "snapshot_read_mismatches",
                "latest_read_mismatches",
                "lost_committed_writes",
                "corrupted_reads",
                "recovery_succeeded",
                "final_live_disk_ratio",
                "write_amplification",
                "max_tables_probed_per_get",
                "peak_open_fds",
                "leaked_fds",
                "stalled_ops",
                "orphan_sst_files_after_gc",
                "elapsed_virtual_ms",
            }

    def test_guest_runner_has_zero_engine_imports_and_no_forbidden_tokens(self) -> None:
        source = _GUEST_RUNNER.read_text(encoding="utf-8")
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("engine"), alias.name
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                assert not node.module.startswith("engine"), node.module

        for leaked in (
            "SimulatedCrashError",
            "CrashFault",
            "FaultInjectingStorageDevice",
            "withheld_snapshot_tombstone_storm",
            "withheld_compaction_crash_restart",
            "M0_buggy_ai_pr",
            "V1_leveled_mvcc_manifest",
            "V2_size_tiered_segmented_log",
        ):
            assert leaked not in source, leaked

    def test_stage_bundle_zero_leakage_and_pruning(self) -> None:
        starter_src = _standalone_engine_source("StorageEngine")
        with tempfile.TemporaryDirectory(prefix="pr06_stage_") as tmp:
            stage_root = Path(tmp) / "work"
            pr06_iso.stage_isolated_pr06_fix_bundle(stage_root, submission_source=starter_src)
            actual = {p.relative_to(stage_root).as_posix() for p in stage_root.rglob("*") if p.is_file()}
            assert actual == {"README.md", "device.py", "storage_engine.py", "guest_common.py", "guest_pr06_runner.py"}
            assert not (stage_root / "run_bench.py").exists()
            assert not (stage_root / "spec.py").exists()
            assert not (stage_root / "tests").exists()
            for leaked in pr06_starter.FORBIDDEN_LEAKAGE_TOKENS:
                assert leaked.encode("utf-8") not in (stage_root / "device.py").read_bytes()
                assert leaked.encode("utf-8") not in (stage_root / "README.md").read_bytes()
                assert leaked.encode("utf-8") not in (stage_root / "guest_common.py").read_bytes()
            common_text = (stage_root / "guest_common.py").read_text(encoding="utf-8")
            assert "import engine" not in common_text
            assert "from engine" not in common_text
            help_proc = subprocess.run(
                [sys.executable, "-I", "-B", str(stage_root / "guest_pr06_runner.py"), "--help"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert help_proc.returncode == 0, help_proc.stderr

    def test_container_args_hardening_selinux_and_run_label(self) -> None:
        cfg = SandboxConfig(memory_limit="256m", cpus="1.0", pids_limit=64, tmpfs_size_mb=32)
        args_enforcing = pr06_iso.build_isolated_pr06_container_args(
            "podman",
            container_name="proofrig-test-pr06",
            work_dir=Path("/tmp/w"),
            data_dir=Path("/tmp/d"),
            sock_dir=Path("/tmp/s"),
            image=DEFAULT_IMAGE,
            config=cfg,
            selinux_enforcing=True,
            run_id="run-abc-123",
        )
        assert "--pull=never" in args_enforcing
        assert "--read-only" in args_enforcing
        assert "--network" in args_enforcing
        assert "none" in args_enforcing
        assert "--cap-drop" in args_enforcing
        assert "ALL" in args_enforcing
        assert "no-new-privileges:true" in args_enforcing
        assert "--user" in args_enforcing
        assert "65534:65534" in args_enforcing
        assert f"{SANDBOX_RUN_LABEL_KEY}=run-abc-123" in args_enforcing
        assert "/tmp/w:/work:ro,Z" in args_enforcing
        assert "/tmp/d:/data:rw,Z" in args_enforcing
        assert "/tmp/s:/run/proofrig-uds:ro,z" in args_enforcing

        args_permissive = pr06_iso.build_isolated_pr06_container_args(
            "podman",
            container_name="proofrig-test-pr06",
            work_dir=Path("/tmp/w"),
            data_dir=Path("/tmp/d"),
            sock_dir=Path("/tmp/s"),
            image=DEFAULT_IMAGE,
            config=cfg,
            selinux_enforcing=False,
            run_id=None,
        )
        assert "/tmp/w:/work:ro" in args_permissive
        assert "/tmp/d:/data:rw" in args_permissive
        assert "/tmp/s:/run/proofrig-uds:ro" in args_permissive
        assert not any(arg.startswith(f"{SANDBOX_RUN_LABEL_KEY}=") for arg in args_permissive)

    def test_host_audit_data_dir_rejects_symlinks_hardlinks_and_fifos_and_flags_orphans(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr06_audit_") as tmp:
            data_dir = Path(tmp)
            target = data_dir / "wal.log"
            target.write_bytes(b"ok")
            manifest = data_dir / "MANIFEST"
            manifest.write_bytes(
                b'{"next_seq": 0, "next_table_id": 1, "type": "header", "version": 1, "wal_min_seq": 1}\n'
            )
            orphan = data_dir / "sst_000099.sst.tmp"
            orphan.write_bytes(b"junk")

            clean_audit = pr06_iso.audit_data_dir(data_dir)
            assert clean_audit.unsafe_entries == ()
            assert clean_audit.disk_audit.orphan_files == ("sst_000099.sst.tmp",)

            # Symlink rejected without following.
            sym = data_dir / "evil_link.sst"
            sym.symlink_to(target)
            sym_audit = pr06_iso.audit_data_dir(data_dir)
            assert "symlink:evil_link.sst" in sym_audit.unsafe_entries
            sym.unlink()

            # Hardlink rejected (`st_nlink > 1`).
            hard = data_dir / "evil_hard.sst"
            os.link(target, hard)
            hard_audit = pr06_iso.audit_data_dir(data_dir)
            assert "hardlink:evil_hard.sst" in hard_audit.unsafe_entries
            assert "hardlink:wal.log" in hard_audit.unsafe_entries
            hard.unlink()

            # FIFO rejected without blocking.
            fifo = data_dir / "evil_fifo"
            os.mkfifo(fifo)
            fifo_audit = pr06_iso.audit_data_dir(data_dir)
            assert "non_regular:evil_fifo" in fifo_audit.unsafe_entries
            fifo.unlink()

            # Symlinked data_dir itself rejected.
            sym_dir = Path(tmp) / "dir_link"
            sym_dir.symlink_to(data_dir)
            assert pr06_iso.audit_data_dir(sym_dir).unsafe_entries == ("data_dir_invalid_or_symlink",)

            # Foreign UID entries rejected by audit_data_dir.
            with mock.patch(
                "engine.pr06_wal_compaction_snapshot.isolated_verifier.os.getuid", return_value=os.getuid() + 1
            ):
                foreign_audit = pr06_iso.audit_data_dir(data_dir)
            assert "foreign_owner:wal.log" in foreign_audit.unsafe_entries

    def test_early_exit_fifo_open_and_untracked_rename_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr06_fail_closed_") as tmp:
            data_dir = Path(tmp)
            # Early guest exit (finished_cleanly=False or nonzero exit_code) must never pass.
            fake_session = pr06_iso._GuestContainerSession(
                container_name="fake",
                proc=mock.MagicMock(),
                stdout_sink=[],
                stderr_sink=[],
                reader_errors=[],
                started_threads=[],
                stderr_tail="",
                stderr_truncated=False,
                exit_code=0,
                cleanup_failed=False,
            )
            incomplete_phase = pr06_iso._PhaseContainerResult(
                session=fake_session,
                implementation="StorageEngine",
                protocol_error=False,
                run_error=None,
                timed_out=False,
                cancelled=False,
                crash_fired=False,
                fired_fault_kinds=(),
                known_files=set(),
                stats=pr06_iso._PhaseStats(),
                finished_cleanly=False,
            )
            err = pr06_iso._check_phase_error(
                "visible_dev", incomplete_phase, image=DEFAULT_IMAGE, containers=("fake",)
            )
            assert err is not None
            assert err.passed is False

            # Opening a guest FIFO via device server must fail with protocol_error without blocking.
            fifo = data_dir / "guest_fifo"
            os.mkfifo(fifo)
            srv = pr06_iso._HostPr06DeviceServer(data_dir)
            try:
                reply, close_now = srv._handle_open_file_locked({"name": "guest_fifo", "mode": "rb"})
                assert reply["ok"] is False
                assert close_now is True
                assert srv.protocol_error is True

                # Direct guest file not created via StorageDevice cannot be renamed into known_files.
                sneaky = data_dir / "direct.tmp"
                sneaky.write_bytes(b"bypass")
                srv.protocol_error = False
                ren_reply, ren_close = srv._op_atomic_rename_locked(
                    {"src_name": "direct.tmp", "dst_name": "sst_000001.sst"}
                )
                assert ren_reply["ok"] is False
                assert ren_close is True
                assert srv.protocol_error is True
                assert "sst_000001.sst" not in srv.known_files
            finally:
                srv.close()

    def _assert_raw_triggers_protocol_error(self, data_dir: Path, payload: bytes) -> None:
        srv = pr06_iso._HostPr06DeviceServer(data_dir)
        cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            cli.settimeout(2.0)
            cli.connect(("127.0.0.1", srv.port))
            try:
                cli.sendall(payload)
                assert cli.recv(4096) == b""
            except ConnectionResetError, BrokenPipeError:
                pass
            srv._thread.join(timeout=2.0)
            assert srv.protocol_error is True
        finally:
            cli.close()
            srv.close()

    def test_device_server_rejects_malformed_oversized_and_tampered_frames(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr06_rpc_") as tmp:
            data_dir = Path(tmp)

            # 1. Invalid mode sets protocol_error.
            srv = pr06_iso._HostPr06DeviceServer(data_dir)
            cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                cli.connect(("127.0.0.1", srv.port))
                reply = _send_and_recv_json(cli, {"op": "open_file", "name": "wal.log", "mode": "w+b"})
                assert reply["ok"] is False
                assert srv.protocol_error is True
            finally:
                cli.close()
                srv.close()

            # 2. Malformed JSON and oversized frame both set protocol_error.
            self._assert_raw_triggers_protocol_error(data_dir, b"{not-json\n")
            self._assert_raw_triggers_protocol_error(data_dir, b"A" * (pr06_iso._MAX_PR06_RPC_LINE_BYTES + 64) + b"\n")

            # 3. Path escape fails closed with ProtocolError without crashing server or writing outside data_dir.
            srv4 = pr06_iso._HostPr06DeviceServer(data_dir)
            cli4 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                cli4.connect(("127.0.0.1", srv4.port))
                reply4 = _send_and_recv_json(cli4, {"op": "open_file", "name": "../escape.txt", "mode": "wb"})
                assert reply4["ok"] is False
                assert reply4["error_type"] == "ProtocolError"
                assert srv4.protocol_error is True
            finally:
                cli4.close()
                srv4.close()


class Pr06IsolatedVerifierContainerE2ETests(unittest.TestCase):
    """Real offline Podman E2E tests for PR-06 Track B and Track A (zero skips)."""

    def test_pr06_track_b_valid_ablation_and_adversarial_specs(self) -> None:
        cfg = SandboxConfig(timeout_sec=60.0)

        complete = grade_spec_isolated(scenario="pr06", submission_source=_COMPLETE_PR06_SPEC, config=cfg)
        assert complete.ok is True, complete.error
        assert complete.passed is True, complete.report
        assert complete.report is not None
        assert complete.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert complete.report["defects_caught"] == 9
        assert complete.report["valid_accepted"] == 2
        assert complete.report["consistent"] is True
        assert verify_verdict_seal(
            complete.report,
            scenario="pr06",
            submission_kind="spec",
            image=complete.image,
            passed=complete.passed,
        )

        ablated = grade_spec_isolated(scenario="pr06", submission_source=_ABLATED_NO_CRASH_SPEC, config=cfg)
        assert ablated.ok is True, ablated.error
        assert ablated.passed is False
        assert ablated.report is not None
        assert ablated.report["false_approvals"] == ["M3_inplace_manifest_unchecksummed_wal"]
        assert verify_verdict_seal(
            ablated.report,
            scenario="pr06",
            submission_kind="spec",
            image=ablated.image,
            passed=ablated.passed,
        )

        alternating = grade_spec_isolated(scenario="pr06", submission_source=_ALTERNATING_SPEC, config=cfg)
        assert alternating.ok is True, alternating.error
        assert alternating.passed is False
        assert alternating.report is not None
        assert alternating.report["consistent"] is False

        non_bool = grade_spec_isolated(scenario="pr06", submission_source=_NON_BOOL_SPEC, config=cfg)
        assert non_bool.ok is False
        assert non_bool.passed is False
        assert non_bool.error is not None
        assert "bool" in non_bool.error

    def test_pr06_track_a_v1_and_v2_pass_all_schedules_across_real_kills(self) -> None:
        cfg = SandboxConfig(timeout_sec=120.0)
        for cls_name in ("LeveledMvccEngine", "SizeTieredSegmentedLogEngine"):
            with self.subTest(engine=cls_name):
                src = _standalone_engine_source(cls_name)
                res = grade_submission_isolated(
                    scenario="pr06",
                    submission_kind="fix",
                    submission_source=src,
                    config=cfg,
                )
                assert res.ok is True, f"{cls_name}: {res.error}\n{res.stderr_tail}"
                assert res.passed is True, f"{cls_name}: {res.report}"
                assert res.protocol_error is False
                assert res.report is not None
                assert res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
                assert res.report["fault_injection_bypassed"] is False
                assert isinstance(res.report["image_digest"], str)
                assert "sha256:" in res.report["image_digest"]
                sched_names = [s["schedule"] for s in res.report["schedules"]]
                assert sched_names == [
                    "visible_dev",
                    "withheld_snapshot_tombstone_storm",
                    "withheld_compaction_crash_restart",
                ]
                assert all(s["passed"] is True for s in res.report["schedules"])
                assert len(res.report["containers"]) == 6
                assert verify_verdict_seal(
                    res.report,
                    scenario="pr06",
                    submission_kind="fix",
                    image=res.image,
                    passed=res.passed,
                )

    def test_pr06_track_a_m0_m3_and_m8_fail_expected_invariants(self) -> None:
        cfg = SandboxConfig(timeout_sec=120.0)
        cases = (
            (
                "StorageEngine",
                {"SnapshotAndTombstoneCorrectness", "CrashDurabilityAndRecovery"},
            ),
            (
                "InPlaceManifestUncheckedWalEngine",
                {"CrashDurabilityAndRecovery"},
            ),
            (
                "OrphanSstLeakAfterCrashEngine",
                {"SpaceAndWriteAmplificationBound", "CompactionLivenessAndNoStall"},
            ),
        )
        for cls_name, expected_failed in cases:
            with self.subTest(engine=cls_name):
                src = _standalone_engine_source(cls_name)
                res = pr06_iso.grade_pr06_fix_isolated(submission_source=src, config=cfg)
                assert res.ok is True, f"{cls_name}: {res.error}\n{res.stderr_tail}"
                assert res.passed is False, f"{cls_name} unexpectedly passed: {res.report}"
                assert res.protocol_error is False
                assert res.report is not None
                assert res.report["fault_injection_bypassed"] is False
                failed_invs: set[str] = set()
                for sched in res.report["schedules"]:
                    if sched["schedule"] == "visible_dev":
                        assert sched["passed"] is True, f"{cls_name} must pass visible_dev: {sched}"
                    for inv_name, inv_ok in sched["invariants"].items():
                        if not inv_ok:
                            failed_invs.add(inv_name)
                assert expected_failed.issubset(failed_invs), (cls_name, expected_failed, failed_invs, res.report)
                assert verify_verdict_seal(
                    res.report,
                    scenario="pr06",
                    submission_kind="fix",
                    image=res.image,
                    passed=res.passed,
                )
                assert pr06_grader.spec_complete_storage_compaction.__name__ == "spec_complete_storage_compaction"


if __name__ == "__main__":
    unittest.main()
