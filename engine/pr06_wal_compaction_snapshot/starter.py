"""Export the standalone log-structured KV engine starter with fail-closed zero-leakage checks."""

from __future__ import annotations

from pathlib import Path

_README = """# Embedded log-structured KV storage engine

This repository contains an embedded key-value storage engine backed by a write-ahead log,
immutable sorted table files, a manifest file, background compaction, and read snapshots.

Use Python 3.12 or later. No third-party dependencies are required.

```sh
python3 -m unittest discover -s tests -v
python3 run_bench.py
```

## Recent change

A recent pull request added background compaction and point-in-time read snapshots
(`open_snapshot()` and `close_snapshot()`) so analytics scans stop blocking writers.
The starter unit tests cover `put`, `get`, `delete`, basic snapshot reads, manual compaction
after closing readers, and clean reopen.

## Observed production issues

1. Deleted keys occasionally reappear in point lookups after sustained write and compaction traffic.
2. Long-running read snapshots sometimes observe newer writes or read errors while compaction runs.
3. Disk footprint, lookup probe count, open file handles, or foreground write latency can degrade under load.
4. Abrupt restarts during writes or compaction can leave recovery failing or extra temporary files on disk.

## Files

- `device.py` exposes `StorageDevice`, tracked file handles, byte accounting, and virtual time.
- `storage_engine.py` holds the `StorageEngine` implementation.
- `spec.py` holds the acceptance check stub listing all public `ObservableTelemetry` fields.
- `run_bench.py` runs a local ingest, compaction, and reopen benchmark.
- `tests/test_storage_engine.py` holds the baseline unit tests.

Keep `tests/` unchanged for the baseline unit tests. Place any extra local tests outside
`tests/` (for example under `extra_tests/`). You can also write an acceptance check in
`spec.py` using the public `ObservableTelemetry` fields listed there.
"""

_SPEC = '''def check(t) -> bool:
    """Return True to accept a run. ObservableTelemetry provides these fields.

    schedule_name: str
    is_crash_restart: bool
    resurrected_keys: int
    snapshot_read_mismatches: int
    latest_read_mismatches: int
    lost_committed_writes: int
    corrupted_reads: int
    recovery_succeeded: bool
    final_live_disk_ratio: float
    write_amplification: float
    max_tables_probed_per_get: int
    peak_open_fds: int
    leaked_fds: int
    stalled_ops: int
    orphan_sst_files_after_gc: int
    elapsed_virtual_ms: float
    """
    raise NotImplementedError("Define the acceptance criteria for this run.")
'''

_TESTS = """import tempfile
import unittest
from pathlib import Path

from device import StorageDevice
from storage_engine import StorageEngine


class StorageEngineTests(unittest.TestCase):
    def test_put_get_overwrite_and_delete(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kv_basic_") as tmp:
            data_dir = Path(tmp)
            device = StorageDevice(data_dir)
            engine = StorageEngine(data_dir, device)
            engine.open()
            engine.put("alpha", b"v1")
            engine.put("beta", b"v2")
            self.assertEqual(engine.get("alpha"), b"v1")
            engine.put("alpha", b"v1-updated")
            self.assertEqual(engine.get("alpha"), b"v1-updated")
            engine.delete("beta")
            self.assertIsNone(engine.get("beta"))
            engine.close()
            self.assertEqual(device.leaked_fds, 0)

    def test_basic_snapshot_without_concurrent_compaction(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kv_snap_") as tmp:
            data_dir = Path(tmp)
            device = StorageDevice(data_dir)
            engine = StorageEngine(data_dir, device)
            engine.open()
            engine.put("k1", b"initial")
            engine.put("k2", b"keep")
            snap = engine.open_snapshot()
            engine.put("k1", b"newer")
            engine.delete("k2")
            self.assertEqual(engine.get("k1", snapshot=snap), b"initial")
            self.assertEqual(engine.get("k2", snapshot=snap), b"keep")
            self.assertEqual(engine.get("k1"), b"newer")
            self.assertIsNone(engine.get("k2"))
            engine.close_snapshot(snap)
            engine.close()
            self.assertEqual(device.leaked_fds, 0)

    def test_manual_compaction_and_clean_reopen(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kv_reopen_") as tmp:
            data_dir = Path(tmp)
            device1 = StorageDevice(data_dir)
            engine1 = StorageEngine(data_dir, device1)
            engine1.open()
            for idx in range(90):
                engine1.put(f"key_{idx:04d}", f"val_{idx:04d}".encode())
            for idx in range(15):
                engine1.put(f"key_{idx:04d}", f"upd_{idx:04d}".encode())
            for idx in range(15, 25):
                engine1.delete(f"key_{idx:04d}")
            engine1.compact(full=True)
            engine1.close()
            self.assertEqual(device1.leaked_fds, 0)

            device2 = StorageDevice(data_dir)
            engine2 = StorageEngine(data_dir, device2)
            engine2.open()
            self.assertTrue(engine2.recovery_clean)
            self.assertEqual(engine2.get("key_0005"), b"upd_0005")
            self.assertIsNone(engine2.get("key_0020"))
            self.assertEqual(engine2.get("key_0089"), b"val_0089")
            engine2.close()
            self.assertEqual(device2.leaked_fds, 0)


if __name__ == "__main__":
    unittest.main()
"""

_BENCH = """import sys
import tempfile
from pathlib import Path

from device import StorageDevice
from storage_engine import StorageEngine


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="kv_bench_") as tmp:
        data_dir = Path(tmp)
        device = StorageDevice(data_dir)
        engine = StorageEngine(data_dir, device)
        engine.open()
        live: dict[str, bytes] = {}
        ingested = 0
        for idx in range(120):
            key = f"item_{idx:05d}"
            val = (f"payload_{idx:05d}_" * 16).encode("ascii")[:256]
            engine.put(key, val)
            live[key] = val
            ingested += len(key.encode("utf-8")) + len(val)
        for idx in range(20):
            key = f"item_{idx:05d}"
            val = (f"updated_{idx:05d}_" * 16).encode("ascii")[:256]
            engine.put(key, val)
            live[key] = val
            ingested += len(key.encode("utf-8")) + len(val)
        for idx in range(10):
            key = f"item_{idx + 20:05d}"
            engine.delete(key)
            live.pop(key, None)
            ingested += len(key.encode("utf-8"))

        deleted_keys = [f"item_{idx + 20:05d}" for idx in range(10)]
        engine.compact(full=True)
        engine.close()

        device2 = StorageDevice(data_dir)
        engine2 = StorageEngine(data_dir, device2)
        engine2.open()
        for key, expected in live.items():
            if engine2.get(key) != expected:
                raise RuntimeError(f"Mismatch reading {key} after reopen.")
        for key in deleted_keys:
            if engine2.get(key) is not None:
                raise RuntimeError(f"Deleted key {key} reappeared after reopen.")
        engine2.close()

        disk_bytes = sum(p.stat().st_size for p in data_dir.iterdir() if p.is_file())
        live_bytes = sum(len(k.encode("utf-8")) + len(v) for k, v in live.items())
        disk_ratio = disk_bytes / max(1, live_bytes)
        write_amp = (device.total_bytes_written + device2.total_bytes_written) / max(1, ingested)
        max_probes = max(device.max_tables_probed_per_get, device2.max_tables_probed_per_get)
        peak_fds = max(device.peak_open_fds, device2.peak_open_fds)
        leaked_fds = device.leaked_fds + device2.leaked_fds
        elapsed_ms = device.now_ms + device2.now_ms
        sys.stdout.write(
            f"live_keys={len(live)} disk_ratio={disk_ratio:.2f} "
            f"write_amp={write_amp:.2f} max_probes={max_probes} "
            f"peak_fds={peak_fds} leaked_fds={leaked_fds} "
            f"elapsed_ms={elapsed_ms:.1f}\\n"
        )


if __name__ == "__main__":
    main()
"""

FORBIDDEN_LEAKAGE_TOKENS: tuple[str, ...] = (
    "PR-06",
    "pr06",
    "engine.pr06",
    "ProofRig",
    "CrashFault",
    "SimulatedCrashError",
    "FaultInjectingStorageDevice",
    "torn_wal_write",
    "mid_compaction_commit",
    "CURRENT.log",
    "seg_",
    ".seg.tmp",
    "withheld_snapshot_tombstone_storm",
    "withheld_compaction_crash_restart",
    "visible_dev",
    "M0_",
    "M1_",
    "M2_",
    "M3_",
    "M4_",
    "M5_",
    "M6_",
    "M7_",
    "M8_",
    "V1_leveled",
    "V2_size_tiered",
    "LeveledMvccEngine",
    "SizeTieredSegmentedLogEngine",
    "PrematureTombstoneDropEngine",
    "SnapshotVersionDropEngine",
    "InPlaceManifestUncheckedWalEngine",
    "EagerFullRewriteEngine",
    "LazyNoL0CompactionEngine",
    "LeakedSnapshotFdEngine",
    "GlobalLockCompactionStallEngine",
    "OrphanSstLeakAfterCrashEngine",
    "grader.py",
    "grade_spec_across_mutants",
    "Ablation_",
    "Complete_Storage_Compaction_Spec",
    "spec_complete_storage_compaction",
    "ALL_IMPLEMENTATIONS",
    "DEFECTIVE",
    "expected_safe",
    "mutant",
)

EXPECTED_STARTER_FILES: frozenset[str] = frozenset(
    {
        "README.md",
        "device.py",
        "storage_engine.py",
        "spec.py",
        "run_bench.py",
        "tests/test_storage_engine.py",
    }
)


def verify_zero_leakage(dest: Path) -> None:
    """Fail closed if starter output contains forbidden tokens, symlinks, or unexpected files."""
    actual_files: set[str] = set()
    for path in sorted(dest.rglob("*")):
        if path.is_symlink():
            raise AssertionError(f"Starter repo leakage check rejected symlink {path}.")
        if path.name in {".git", "__pycache__"} or path.suffix == ".pyc":
            raise AssertionError(f"Starter repo leakage check rejected disallowed artifact {path}.")
        if not path.is_file():
            continue
        rel = path.relative_to(dest).as_posix()
        actual_files.add(rel)
        content = path.read_bytes()
        for token in FORBIDDEN_LEAKAGE_TOKENS:
            if token.encode("utf-8") in content:
                raise AssertionError(f"Starter repo leakage detected token {token!r} in {path}.")
    missing = sorted(EXPECTED_STARTER_FILES - actual_files)
    extra = sorted(actual_files - EXPECTED_STARTER_FILES)
    if missing or extra:
        raise AssertionError(f"Starter repo file inventory mismatch missing={missing} extra={extra}.")


def export_starter_repo(dest: Path) -> None:
    """Write the standalone storage engine starter repo and verify zero leakage."""
    source = Path(__file__).parent
    engine_src = (
        (source / "storage_engine.py")
        .read_text(encoding="utf-8")
        .replace(
            "from .device import",
            "from device import",
        )
    )
    device_src = (source / "device.py").read_text(encoding="utf-8")
    files = {
        "README.md": _README,
        "device.py": device_src,
        "storage_engine.py": engine_src,
        "spec.py": _SPEC,
        "run_bench.py": _BENCH,
        "tests/test_storage_engine.py": _TESTS,
    }
    for rel_name, content in files.items():
        target = dest / rel_name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    verify_zero_leakage(dest)
