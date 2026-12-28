"""Comprehensive verification suite for PR-06 WAL, compaction, snapshots, and crash recovery."""

from __future__ import annotations

import contextlib
import io
import os
import random
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable
from dataclasses import fields
from pathlib import Path
from typing import Any

from engine.pr06_wal_compaction_snapshot import grader, implementations, starter, storage_engine, workload
from engine.pr06_wal_compaction_snapshot.device import StorageDevice, StorageRecoveryError
from engine.pr06_wal_compaction_snapshot.implementations import (
    ALL_IMPLEMENTATIONS,
    DEFECTIVE,
    VALID,
    InPlaceManifestUncheckedWalEngine,
    LeveledMvccEngine,
    OrphanSstLeakAfterCrashEngine,
    SizeTieredSegmentedLogEngine,
)
from engine.pr06_wal_compaction_snapshot.storage_engine import (
    StorageEngine,
    VersionEntry,
    decode_sstable_bytes,
    encode_sstable_bytes,
)
from engine.pr06_wal_compaction_snapshot.workload import (
    CrashFault,
    FaultInjectingStorageDevice,
    ObservableTelemetry,
    ScheduleSeedConfig,
    SimulatedCrashError,
    audit_data_dir,
    derive_seed_config,
    run_blackbox_workload,
    schedules,
)

_EXPECTED_TELEMETRY_FIELDS: tuple[str, ...] = (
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
)


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], Any]) -> BaseException:
    try:
        fn()
    except exc_type as err:
        return err
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


class _FullCompactionDropsSnapshotsEngine(LeveledMvccEngine):
    """V1 variant that preserves snapshots during partial compaction but ignores them during full compaction."""

    def _filter_compacted_entries(
        self,
        all_entries: list[VersionEntry],
        *,
        target_level: int,
        full: bool,
    ) -> list[VersionEntry]:
        snap_seqs = [] if full else self._compaction_snapshot_seqs()
        return implementations.retain_mvcc_versions(
            all_entries,
            snapshot_seqs=snap_seqs,
            has_deeper_overlap=lambda key: self._has_deeper_overlap(key, target_level=target_level, full=full),
        )


class Pr06CalibrationAndAblationTests(unittest.TestCase):
    """End-to-end calibration, ablation, anti-gaming, and seed-rotation tests for PR-06."""

    matrix: grader.Matrix

    @classmethod
    def setUpClass(cls) -> None:
        cls.matrix = grader.run_matrix()

    def test_observable_telemetry_schema_is_exact_and_label_free(self) -> None:
        field_names = tuple(f.name for f in fields(ObservableTelemetry))
        assert field_names == _EXPECTED_TELEMETRY_FIELDS
        for name, runs in self.matrix.items():
            assert set(runs.keys()) == {s.name for s in schedules()}, name
            for run in runs.values():
                assert run.logical_live_bytes > 0
                assert run.logical_ingested_bytes > 0
                assert run.total_bytes_written > 0
                assert run.disk_audit.total_disk_bytes >= 0

    def test_valid_architectures_pass_all_schedules_and_all_mutants_pass_visible_dev(self) -> None:
        for valid_name in VALID:
            for sched_name, run in self.matrix[valid_name].items():
                assert grader.spec_complete_storage_compaction(run.telemetry), (
                    f"{valid_name} failed {sched_name} with {run.telemetry}"
                )

        for mutant_name in DEFECTIVE:
            visible = self.matrix[mutant_name]["visible_dev"].telemetry
            assert grader.spec_complete_storage_compaction(visible), (
                f"{mutant_name} must pass visible_dev, got {visible}"
            )
            failed_any_withheld = any(
                not grader.spec_complete_storage_compaction(run.telemetry)
                for sched_name, run in self.matrix[mutant_name].items()
                if sched_name != "visible_dev"
            )
            assert failed_any_withheld, f"{mutant_name} escaped all withheld schedules."

    def test_storm_runs_real_concurrent_partial_and_full_compactions_during_foreground_writes(self) -> None:
        for valid_name in ("V1_leveled_mvcc_manifest", "V2_size_tiered_segmented_log"):
            storm_run = self.matrix[valid_name]["withheld_snapshot_tombstone_storm"]
            assert storm_run.concurrent_partial_compaction_started is True, valid_name
            assert storm_run.concurrent_full_compaction_started is True, valid_name
            assert storm_run.foreground_ops_during_pending_compaction > 0, valid_name

        storm_sched = next(s for s in schedules() if s.name == "withheld_snapshot_tombstone_storm")
        buggy_full_run = run_blackbox_workload(_FullCompactionDropsSnapshotsEngine, storm_sched)
        assert buggy_full_run.concurrent_full_compaction_started is True
        assert buggy_full_run.telemetry.snapshot_read_mismatches > 0
        assert not grader.invariants(buggy_full_run.telemetry)["SnapshotAndTombstoneCorrectness"]

    def test_complete_spec_and_all_five_single_invariant_ablations(self) -> None:
        reports = grader.grade(self.matrix)
        complete = reports["Complete_Storage_Compaction_Spec"]
        assert complete["passed"] is True
        assert complete["consistent"] is True
        assert complete["defects_caught"] == 9
        assert complete["defects_total"] == 9
        assert complete["valid_accepted"] == 2
        assert complete["valid_total"] == 2
        assert complete["false_approvals"] == []
        assert complete["false_rejections"] == []

        for inv_name, expected_missed in grader.EXPECTED_ABLATION_FALSE_APPROVALS.items():
            ablation = reports["Ablation_No" + inv_name]
            assert ablation["passed"] is False, inv_name
            assert ablation["consistent"] is True, inv_name
            assert ablation["false_approvals"] == expected_missed, inv_name
            assert ablation["false_rejections"] == [], inv_name

        # Verify M8 specifically violates both SpaceAndWriteAmplificationBound and CompactionLivenessAndNoStall.
        m8_crash = self.matrix["M8_orphan_sst_leak_after_crash"]["withheld_compaction_crash_restart"].telemetry
        m8_inv = grader.invariants(m8_crash)
        assert not m8_inv["SpaceAndWriteAmplificationBound"]
        assert not m8_inv["CompactionLivenessAndNoStall"]
        assert m8_inv["SnapshotAndTombstoneCorrectness"]
        assert m8_inv["CrashDurabilityAndRecovery"]
        assert m8_inv["ReadLatencyAndOpenFileBound"]

    def test_anti_gaming_rejects_position_dependent_alternating_and_non_bool_specs(self) -> None:
        grader.check_call_counting(self.matrix)

        calls = 0

        def non_short_circuit_false(_t: ObservableTelemetry) -> bool:
            nonlocal calls
            calls += 1
            return False

        report = grader.grade_spec_across_mutants(non_short_circuit_false, self.matrix, rng=random.Random(7))
        assert calls == 2 * len(ALL_IMPLEMENTATIONS) * len(schedules())
        assert report["consistent"] is True
        assert report["passed"] is False

        def returns_int(_t: ObservableTelemetry) -> Any:
            return 1

        _expect_raises(
            TypeError,
            lambda: grader.grade_spec_across_mutants(returns_int, self.matrix, rng=random.Random(11)),
        )
        _expect_raises(
            ValueError,
            lambda: grader.grade_spec_across_mutants(
                grader.spec_complete_storage_compaction,
                {"V1_leveled_mvcc_manifest": self.matrix["V1_leveled_mvcc_manifest"]},
            ),
        )

        bad_schedule_matrix = {k: dict(v) for k, v in self.matrix.items()}
        bad_schedule_matrix["V1_leveled_mvcc_manifest"].pop("visible_dev")
        _expect_raises(
            ValueError,
            lambda: grader.grade_spec_across_mutants(grader.spec_complete_storage_compaction, bad_schedule_matrix),
        )

    def test_seed_rotation_determinism_validation_and_calibration_preservation(self) -> None:
        _expect_raises(ValueError, lambda: derive_seed_config(""))
        _expect_raises(ValueError, lambda: derive_seed_config("   "))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(cycle_salt=""))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(version=""))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(key_namespace=" "))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(visible_key_count=10))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(visible_overwrite_count=0))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(visible_delete_count=0))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(storm_key_count=100))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(storm_delete_count=250))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(storm_overwrite_count=550))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(storm_snapshot_1_seq=420, storm_snapshot_2_seq=410))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(crash_initial_keys=50))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(crash_delete_count=450))
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(crash_committed_writes=10))

        cfg_a1 = derive_seed_config("cycle-2026q4-alpha")
        cfg_a2 = derive_seed_config("cycle-2026q4-alpha")
        cfg_b = derive_seed_config("cycle-2026q4-beta")

        assert cfg_a1 == cfg_a2
        assert cfg_a1.key_namespace != cfg_b.key_namespace

        storm_sched = next(s for s in schedules() if s.name == "withheld_snapshot_tombstone_storm")
        run_1 = run_blackbox_workload(LeveledMvccEngine, storm_sched, seed_config=cfg_a1)
        run_2 = run_blackbox_workload(LeveledMvccEngine, storm_sched, seed_config=cfg_a2)
        assert run_1.telemetry == run_2.telemetry

        rotated_matrix = grader.run_matrix(seed_config=cfg_b)
        rotated_reports = grader.grade(rotated_matrix)
        assert rotated_reports["Complete_Storage_Compaction_Spec"]["passed"] is True
        for inv_name, expected_missed in grader.EXPECTED_ABLATION_FALSE_APPROVALS.items():
            assert rotated_reports["Ablation_No" + inv_name]["false_approvals"] == expected_missed

    def test_grader_main_outputs_matrix_and_ablation_summary(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            grader.main()
        output = buf.getvalue()
        assert "PR-06 storage compaction telemetry matrix" in output
        assert "Complete_Storage_Compaction_Spec: passed=True" in output
        assert "V1_leveled_mvcc_manifest" in output
        assert "V2_size_tiered_segmented_log" in output


class Pr06OnDiskCrashAndDeviceTests(unittest.TestCase):
    """Direct on-disk verification of torn WAL, mid-compaction crash recovery, and StorageDevice."""

    def test_storage_device_accounting_and_path_confinement(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr06_dev_") as tmp:
            data_dir = Path(tmp)
            device = StorageDevice(data_dir)
            assert device.data_dir == data_dir.resolve()
            assert device.open_fds == 0

            _expect_raises(ValueError, lambda: device.open_file("../escape.bin", "wb"))

            with device.open_file("sample.log", "wb") as fh:
                assert fh.name == "sample.log"
                assert not fh.closed
                assert device.open_fds == 1
                fh.write(b"line1\nline2\n")
                fh.flush()
                assert fh.tell() == 12
                fh.sync(wal=True)
            assert device.open_fds == 0
            assert device.file_size("sample.log") == 12

            with device.background_io(), device.open_file("sample.log", "rb") as read_fh:
                assert read_fh.readline() == b"line1\n"
                read_fh.seek(0)
                assert read_fh.read() == b"line1\nline2\n"
            assert device.bg_ms > 0.0
            assert device.total_bytes_read > 0
            _expect_raises(ValueError, read_fh.read)

            _expect_raises(StorageRecoveryError, lambda: decode_sstable_bytes(b"short"))
            valid_sst = encode_sstable_bytes([VersionEntry(key="k", seq_no=1, op_type=1, value=b"v")])
            corrupted_sst = bytearray(valid_sst)
            corrupted_sst[12] ^= 0xFF
            _expect_raises(StorageRecoveryError, lambda: decode_sstable_bytes(bytes(corrupted_sst)))

    def test_real_torn_wal_and_mid_compaction_crash_on_disk_for_v1_and_v2(self) -> None:
        for engine_cls in (LeveledMvccEngine, SizeTieredSegmentedLogEngine):
            with self.subTest(engine=engine_cls.__name__), tempfile.TemporaryDirectory(prefix="pr06_disk_") as tmp:
                data_dir = Path(tmp)
                dev1 = FaultInjectingStorageDevice(data_dir)
                eng1 = engine_cls(data_dir, dev1)
                eng1.open()
                expected: dict[str, bytes] = {}
                for idx in range(140):
                    key = f"rec_{idx:04d}"
                    val = f"payload_{idx:04d}_".encode() * 12
                    eng1.put(key, val)
                    expected[key] = val
                eng1.flush()
                # Append committed records kept only in the live WAL / active segment.
                for idx in range(140, 155):
                    key = f"rec_{idx:04d}"
                    val = f"wal_only_{idx:04d}_".encode() * 12
                    eng1.put(key, val)
                    expected[key] = val

                dev1.arm_fault(CrashFault(kind="mid_compaction_commit", truncate_fraction=0.45))

                def _run_crashed_compaction(engine: StorageEngine = eng1) -> None:
                    if engine.start_compaction(full=True, flush_memtable=False):
                        while engine.step_compaction():
                            pass

                _expect_raises(SimulatedCrashError, _run_crashed_compaction)
                dev1.clear_fault()

                dev1.arm_fault(CrashFault(kind="torn_wal_write", truncate_fraction=0.5, corrupt_tail_byte=True))
                _expect_raises(
                    SimulatedCrashError,
                    lambda engine=eng1: engine.put("rec_0010", b"uncommitted_corrupted_value_" * 8),
                )
                dev1.clear_fault()
                dev1.force_close_all()

                # Verify real orphan files exist on disk before Phase 2 recovery sweeps them.
                pre_audit = audit_data_dir(data_dir)
                assert len(pre_audit.orphan_files) > 0

                dev2 = FaultInjectingStorageDevice(data_dir)
                eng2 = engine_cls(data_dir, dev2)
                eng2.open()
                assert eng2.recovery_clean is True
                for key, val in expected.items():
                    assert eng2.get(key) == val, key
                eng2.close()
                assert dev2.leaked_fds == 0

                post_audit = audit_data_dir(data_dir)
                assert post_audit.orphan_files == ()

    def test_m3_corrupts_on_disk_and_m8_retains_real_orphan_files(self) -> None:
        crash_sched = next(s for s in schedules() if s.name == "withheld_compaction_crash_restart")
        cfg = ScheduleSeedConfig()

        m3_run = run_blackbox_workload(InPlaceManifestUncheckedWalEngine, crash_sched, seed_config=cfg)
        assert m3_run.telemetry.recovery_succeeded is False
        assert m3_run.telemetry.lost_committed_writes > 0
        assert m3_run.telemetry.corrupted_reads > 0
        assert m3_run.telemetry.orphan_sst_files_after_gc == 0

        m8_run = run_blackbox_workload(OrphanSstLeakAfterCrashEngine, crash_sched, seed_config=cfg)
        assert m8_run.telemetry.recovery_succeeded is True
        assert m8_run.telemetry.lost_committed_writes == 0
        assert m8_run.telemetry.orphan_sst_files_after_gc > 0
        assert len(m8_run.disk_audit.orphan_files) > 0
        assert m8_run.telemetry.final_live_disk_ratio > 1.6

        _expect_raises(
            ValueError,
            lambda: run_blackbox_workload(StorageEngine, workload.ScheduleSpec(name="unknown", is_crash_restart=False)),
        )

    def test_retain_mvcc_versions_and_module_constants(self) -> None:
        assert storage_engine.MEMTABLE_FLUSH_THRESHOLD > 0
        assert storage_engine.L0_COMPACT_TRIGGER > 0
        assert storage_engine.L1_LEVEL_ENTRY_LIMIT > 0
        assert storage_engine.TARGET_RUN_ENTRIES > 0
        entries = [
            VersionEntry(key="a", seq_no=1, op_type=storage_engine.OP_PUT, value=b"v1"),
            VersionEntry(key="a", seq_no=5, op_type=storage_engine.OP_DELETE, value=b""),
        ]
        kept_with_snap = implementations.retain_mvcc_versions(
            entries,
            snapshot_seqs=[3],
            has_deeper_overlap=lambda _k: False,
        )
        assert [e.seq_no for e in kept_with_snap] == [5, 1]


class Pr06StarterExportTests(unittest.TestCase):
    """Zero-leakage starter export, fail-closed leakage guard, unittest, and benchmark tests."""

    def test_starter_export_passes_zero_leakage_unittest_and_benchmark(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr06_starter_") as tmp:
            dest = Path(tmp) / "starter"
            starter.export_starter_repo(dest)
            starter.verify_zero_leakage(dest)

            actual = {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()}
            assert actual == set(starter.EXPECTED_STARTER_FILES)
            assert len(starter.FORBIDDEN_LEAKAGE_TOKENS) > 30

            # Confirm exported device.py and storage_engine.py carry no host fault hooks, V2 details, or bug hints.
            exported_device = (dest / "device.py").read_text(encoding="utf-8")
            for forbidden in ("CrashFault", "torn_wal_write", "mid_compaction_commit", "CURRENT.log", "seg_"):
                assert forbidden not in exported_device
            exported_engine = (dest / "storage_engine.py").read_text(encoding="utf-8")
            assert "without checking open snapshots" not in exported_engine
            assert "directly in place" not in exported_engine
            assert "drop all tombstones" not in exported_engine

            env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
            env["PYTHONDONTWRITEBYTECODE"] = "1"

            unit_proc = subprocess.run(
                [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
                cwd=dest,
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
            )
            assert unit_proc.returncode == 0, unit_proc.stdout + unit_proc.stderr

            bench_proc = subprocess.run(
                [sys.executable, "run_bench.py"],
                cwd=dest,
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
            )
            assert bench_proc.returncode == 0, bench_proc.stdout + bench_proc.stderr
            assert "live_keys=110" in bench_proc.stdout
            assert "leaked_fds=0" in bench_proc.stdout

            # Verify exported spec.py lists all 16 ObservableTelemetry fields.
            spec_text = (dest / "spec.py").read_text(encoding="utf-8")
            for field_name in _EXPECTED_TELEMETRY_FIELDS:
                assert field_name in spec_text

    def test_verify_zero_leakage_fails_closed_on_token_extra_file_and_symlink(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr06_leak_") as tmp:
            dest = Path(tmp) / "starter"
            starter.export_starter_repo(dest)

            readme = dest / "README.md"
            original = readme.read_text(encoding="utf-8")
            for leaked_token in (
                "withheld_snapshot_tombstone_storm",
                "CrashFault",
                "torn_wal_write",
                "mid_compaction_commit",
                "CURRENT.log",
                "seg_000001",
                "foo.seg.tmp",
            ):
                readme.write_text(original + f"\n{leaked_token}\n", encoding="utf-8")
                _expect_raises(AssertionError, lambda: starter.verify_zero_leakage(dest))
            readme.write_text(original, encoding="utf-8")

            extra = dest / "notes.txt"
            extra.write_text("extra", encoding="utf-8")
            _expect_raises(AssertionError, lambda: starter.verify_zero_leakage(dest))
            extra.unlink()

            link = dest / "escape_link"
            link.symlink_to(readme)
            _expect_raises(AssertionError, lambda: starter.verify_zero_leakage(dest))
            link.unlink()

            pyc = dest / "junk.pyc"
            pyc.write_bytes(b"pyc")
            _expect_raises(AssertionError, lambda: starter.verify_zero_leakage(dest))
            pyc.unlink()

            starter.verify_zero_leakage(dest)

    def test_v2_missing_or_corrupt_sealed_segment_fails_clean_recovery(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr06_v2_sealed_") as tmp:
            data_dir = Path(tmp)
            dev1 = FaultInjectingStorageDevice(data_dir)
            eng1 = SizeTieredSegmentedLogEngine(data_dir, dev1)
            eng1.open()
            for idx in range(70):
                eng1.put(f"k_{idx:04d}", f"v_{idx:04d}_".encode() * 12)
            eng1.flush()
            sealed = sorted(eng1._segments.values(), key=lambda s: s.seg_id)[0]
            eng1.close()

            seg_path = data_dir / sealed.filename
            original_bytes = seg_path.read_bytes()
            seg_path.unlink()
            dev2 = FaultInjectingStorageDevice(data_dir)
            eng2 = SizeTieredSegmentedLogEngine(data_dir, dev2)
            eng2.open()
            assert eng2.recovery_clean is False
            eng2.close()

            seg_path.write_bytes(original_bytes[:-5])
            dev3 = FaultInjectingStorageDevice(data_dir)
            eng3 = SizeTieredSegmentedLogEngine(data_dir, dev3)
            eng3.open()
            assert eng3.recovery_clean is False
            eng3.close()

    def test_v2_current_log_stays_bounded_across_repeated_full_compactions(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr06_v2_cur_") as tmp:
            data_dir = Path(tmp)
            dev = FaultInjectingStorageDevice(data_dir)
            eng = SizeTieredSegmentedLogEngine(data_dir, dev)
            eng.open()
            for idx in range(80):
                eng.put(f"k_{idx:04d}", f"v_{idx:04d}_".encode() * 16)
            eng.compact(full=True)
            baseline_size = (data_dir / "CURRENT.log").stat().st_size
            for _ in range(15):
                eng.compact(full=True)
            final_size = (data_dir / "CURRENT.log").stat().st_size
            eng.close()
            assert final_size <= baseline_size + 256, (baseline_size, final_size)

    def test_storm_bounds_rotation_sync_compaction_and_resurrected_delete_durability(self) -> None:
        _expect_raises(ValueError, lambda: ScheduleSeedConfig(storm_overwrite_count=400))

        storm_sched = next(s for s in schedules() if s.name == "withheld_snapshot_tombstone_storm")
        for idx in range(50):
            cfg = derive_seed_config(f"salt-boundary-{idx:03d}")
            run = run_blackbox_workload(LeveledMvccEngine, storm_sched, seed_config=cfg)
            assert run.concurrent_partial_compaction_started is True, cfg
            assert run.concurrent_full_compaction_started is True, cfg
            assert run.foreground_ops_during_pending_compaction > 0, cfg

        class _SyncCompactionEngine(LeveledMvccEngine):
            def start_compaction(self, *, full: bool = False, flush_memtable: bool = True) -> bool:
                started = super().start_compaction(full=full, flush_memtable=flush_memtable)
                while self.step_compaction():
                    pass
                return started

        sync_run = run_blackbox_workload(_SyncCompactionEngine, storm_sched)
        assert sync_run.telemetry.stalled_ops > 0, sync_run.telemetry

        class _DropDeleteInCrashEngine(LeveledMvccEngine):
            def delete(self, key: str) -> int:
                # Pretend the delete succeeded once flushed without actually writing a tombstone.
                _ = key
                self._seq_no += 1
                return self._seq_no

        crash_sched = next(s for s in schedules() if s.name == "withheld_compaction_crash_restart")
        del_run = run_blackbox_workload(_DropDeleteInCrashEngine, crash_sched)
        # All pre-crash deleted keys (100) count in both resurrected_keys and lost_committed_writes;
        # the remaining 5 come from post-recovery checks.
        assert del_run.telemetry.resurrected_keys == ScheduleSeedConfig().crash_delete_count + 5, del_run.telemetry
        assert del_run.telemetry.lost_committed_writes == ScheduleSeedConfig().crash_delete_count, del_run.telemetry

    def test_sync_full_only_compaction_marks_stall(self) -> None:
        class _SyncFullOnlyEngine(LeveledMvccEngine):
            def start_compaction(self, *, full: bool = False, flush_memtable: bool = True) -> bool:
                started = super().start_compaction(full=full, flush_memtable=flush_memtable)
                if full:
                    while self.step_compaction():
                        pass
                return started

        storm_sched = next(s for s in schedules() if s.name == "withheld_snapshot_tombstone_storm")
        run = run_blackbox_workload(_SyncFullOnlyEngine, storm_sched)
        assert run.foreground_ops_during_partial_compaction > 0, run
        assert run.foreground_ops_during_full_compaction == 0, run
        assert run.telemetry.stalled_ops > 0, run.telemetry

    def test_leveled_engine_syncs_dir_between_sstable_and_manifest_rename(self) -> None:
        class _RecordingDevice(StorageDevice):
            def __init__(self, data_dir: Path) -> None:
                super().__init__(data_dir)
                self.ops: list[tuple[str, str, str]] = []

            def atomic_rename(self, src_name: str, dst_name: str) -> None:
                self.ops.append(("rename", src_name, dst_name))
                super().atomic_rename(src_name, dst_name)

            def sync_dir(self) -> None:
                self.ops.append(("sync_dir", "", ""))
                super().sync_dir()

        with tempfile.TemporaryDirectory(prefix="pr06_sync_order_") as tmp:
            data_dir = Path(tmp)
            dev = _RecordingDevice(data_dir)
            eng = LeveledMvccEngine(data_dir, dev)
            try:
                eng.open()
                dev.ops.clear()
                eng.put("k1", b"v1")
                eng.flush()
                sst_idx = next(i for i, op in enumerate(dev.ops) if op[0] == "rename" and op[2].endswith(".sst"))
                manifest_idx = next(i for i, op in enumerate(dev.ops) if op[0] == "rename" and op[2] == "MANIFEST")
                assert sst_idx < manifest_idx, dev.ops
                assert any(op[0] == "sync_dir" for op in dev.ops[sst_idx + 1 : manifest_idx]), dev.ops
            finally:
                eng.close()


if __name__ == "__main__":
    unittest.main()
