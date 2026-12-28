"""Export the standalone lease manager starter repository without evaluation harness leakage."""

from __future__ import annotations

from pathlib import Path

_README = """# Distributed lease lock service

This service coordinates exclusive worker writes to versioned account ledgers
backed by a SQLite storage server (`FencedStore`). A recent change added lease
timeouts and fixed-interval lock retries after a worker crash left a lock held
in staging.

Use Python 3.12 or later. No third-party packages are required.

```sh
python3 -m unittest discover -s tests -v
python3 run_bench.py
```

## Files

- `transport.py` provides the virtual clock, RPC accounting, and session monitor.
- `store_client.py` provides the SQLite-backed `FencedStore` client and server guard.
- `lease_manager.py` contains the durable lease coordinator and `LeaseManager`.
- `spec.py` defines the acceptance predicate stub and lists all `ObservableTelemetry` fields.
- `run_bench.py` runs a local multi-worker benchmark and prints latency and RPC stats.
- `tests/test_lease_manager.py` contains the baseline unit tests.

## Production incidents

Unit tests pass on healthy links with aligned clocks, but two classes of failures
appeared in production.

1. A worker passes its local lease expiry check and then stalls for 2,400 ms before
   sending its write to storage. Another worker acquires a new lease and commits
   newer ledger state in the meantime, and the resumed write overwrites newer data.
2. Under wall-clock skew, asymmetric network partitions, coordinator restarts,
   elevated link latency jitter, or worker cancellation, workers either reuse stale
   epochs, flood the lock service with tight retries, lose acknowledged writes,
   thrash leases, or leak held sessions and RAM buffers.

## Task

1. Inspect `lease_manager.py`, `store_client.py`, and `transport.py`.
2. Fix `lease_manager.py` so exclusive ledger writes stay safe and live across pauses,
   skewed clocks, partitions, restarts, jitter, and worker cancellations.
3. Keep `tests/` unchanged for the baseline unit tests and place extra local tests
   outside `tests/` (for example under `extra_tests/`).
4. You can also write an acceptance check in `spec.py` using the public
   `ObservableTelemetry` fields listed there.
"""

_SPEC = '''def check(t) -> bool:
    """Return True to accept a run. ObservableTelemetry provides these fields.

    schedule_name: str
    is_crash_restart: bool
    expected_jobs: int
    completed_jobs: int
    expected_durable_ops: int
    committed_ops_matched: int
    stale_fence_writes: int
    overlapping_active_writes: int
    lost_committed_writes: int
    corrupted_records: int
    history_linearizable: bool
    max_unavailable_ms: float
    unbounded_retries: int
    spurious_evictions: int
    lock_rpc_amplification: float
    zombie_held_leases: int
    dangling_inflight_ops: int
    peak_memory_bytes: int
    """
    raise NotImplementedError("Define the acceptance criteria for this run.")
'''

_BENCH = """\"\"\"Local diagnostic benchmark for the lease manager and SQLite FencedStore.\"\"\"

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

from lease_manager import DurableLeaseCoordinator, LeaseManager, LedgerJob
from store_client import FencedStore
from transport import LockTransport, SessionMonitor, VirtualClock


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="lease_bench_") as tmp:
        root = Path(tmp)
        clock = VirtualClock()
        sessions = SessionMonitor()
        transport = LockTransport(clock, base_rtt_ms=20.0, sessions=sessions)
        coordinator = DurableLeaseCoordinator(root / "coordinator.db")
        store = FencedStore(root / "fenced_store.db")
        manager = LeaseManager(coordinator, store, transport, clock=clock, sessions=sessions)
        try:
            resource_id = "ledger-local-001"
            lease = manager.acquire_lease("worker-0", resource_id)
            if lease is None:
                raise RuntimeError("Failed to acquire initial lease.")
            for idx in range(12):
                payload = json.dumps({"seq": idx, "delta_cents": 25}, separators=(",", ":"))
                job = LedgerJob(
                    job_id=f"bench-job-{idx:03d}",
                    resource_id=resource_id,
                    delta_cents=25,
                    payload=payload,
                )
                if idx == 6:
                    manager.release_lease("worker-0", lease)
                    lease = manager.acquire_lease("worker-1", resource_id)
                    if lease is None:
                        raise RuntimeError("Failed to acquire handoff lease.")
                manager.execute_job(lease.holder_id, lease, job)
            manager.release_lease(lease.holder_id, lease)
            final = store.read_state(resource_id)
            sys.stdout.write(
                f"jobs=12 version={final.version} balance_cents={final.balance_cents} "
                f"lock_rpcs={transport.total_lock_rpcs} elapsed_ms={clock.now_ms():.1f} "
                f"peak_memory_bytes={sessions.peak_memory_bytes}\\n"
            )
        finally:
            coordinator.close()
            store.close()


if __name__ == "__main__":
    main()
"""

_TESTS = """\"\"\"Baseline unit tests for local lease acquisition, release, sequential writes, and expiry.\"\"\"

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from lease_manager import DurableLeaseCoordinator, LeaseManager, LedgerJob
from store_client import FencedStore, StaleFenceError
from transport import LockTransport, SessionMonitor, VirtualClock


class LeaseManagerTests(unittest.TestCase):
    def _make_stack(
        self,
        root: Path,
    ) -> tuple[VirtualClock, SessionMonitor, LockTransport, DurableLeaseCoordinator, FencedStore, LeaseManager]:
        clock = VirtualClock()
        sessions = SessionMonitor()
        transport = LockTransport(clock, base_rtt_ms=20.0, sessions=sessions)
        coordinator = DurableLeaseCoordinator(root / "coordinator.db")
        store = FencedStore(root / "fenced_store.db")
        manager = LeaseManager(coordinator, store, transport, clock=clock, sessions=sessions)
        return clock, sessions, transport, coordinator, store, manager

    def test_acquire_and_release_handoff(self) -> None:
        with tempfile.TemporaryDirectory(prefix="lease_test_") as tmp:
            _, sessions, _, coordinator, store, manager = self._make_stack(Path(tmp))
            try:
                first = manager.acquire_lease("worker-0", "acct-1")
                self.assertIsNotNone(first)
                assert first is not None
                self.assertEqual(first.fence_token, 1)
                denied = manager.acquire_lease("worker-1", "acct-1")
                self.assertIsNone(denied)
                manager.release_lease("worker-0", first)
                second = manager.acquire_lease("worker-1", "acct-1")
                self.assertIsNotNone(second)
                assert second is not None
                self.assertGreater(second.fence_token, first.fence_token)
                manager.release_lease("worker-1", second)
                self.assertEqual(sessions.zombie_held_leases, 0)
            finally:
                coordinator.close()
                store.close()

    def test_sequential_ledger_writes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="lease_test_") as tmp:
            _, sessions, _, coordinator, store, manager = self._make_stack(Path(tmp))
            try:
                lease = manager.acquire_lease("worker-0", "acct-2")
                self.assertIsNotNone(lease)
                assert lease is not None
                for idx in range(4):
                    job = LedgerJob(
                        job_id=f"job-{idx}",
                        resource_id="acct-2",
                        delta_cents=100,
                        payload=f"tx-{idx}",
                    )
                    res = manager.execute_job("worker-0", lease, job)
                    self.assertTrue(res.durable)
                manager.release_lease("worker-0", lease)
                record = store.read_state("acct-2")
                self.assertEqual(record.version, 4)
                self.assertEqual(record.balance_cents, 400)
                self.assertEqual(sessions.dangling_inflight_ops, 0)
            finally:
                coordinator.close()
                store.close()

    def test_single_client_expiry_and_reacquire(self) -> None:
        with tempfile.TemporaryDirectory(prefix="lease_test_") as tmp:
            clock, _, _, coordinator, store, manager = self._make_stack(Path(tmp))
            try:
                first = manager.acquire_lease("worker-0", "acct-3")
                self.assertIsNotNone(first)
                assert first is not None
                clock.advance(manager.lease_ttl_ms + 50.0)
                renewed = manager.renew_lease("worker-0", first)
                self.assertIsNone(renewed)
                second = manager.acquire_lease("worker-1", "acct-3")
                self.assertIsNotNone(second)
                assert second is not None
                self.assertEqual(second.fence_token, first.fence_token + 1)
                manager.release_lease("worker-1", second)
            finally:
                coordinator.close()
                store.close()

    def test_fenced_store_rejects_lower_token(self) -> None:
        with tempfile.TemporaryDirectory(prefix="lease_test_") as tmp:
            store = FencedStore(Path(tmp) / "fenced_store.db")
            try:
                res = store.compare_and_write("acct-4", 5, 0, "ok", delta_cents=50)
                self.assertEqual(res.version, 1)
                with self.assertRaises(StaleFenceError):
                    store.compare_and_write("acct-4", 4, 1, "stale", delta_cents=50)
            finally:
                store.close()
"""

FORBIDDEN_LEAKAGE_TOKENS: tuple[str, ...] = (
    "PR-04",
    "pr04",
    "ProofRig",
    "engine.pr04",
    "grader.py",
    "implementations.py",
    "workload.py",
    "visible_dev",
    "withheld_pause_split_brain",
    "withheld_partition_restart",
    "M0_",
    "M1_",
    "M2_",
    "M3_",
    "M4_",
    "M5_",
    "M6_",
    "M7_",
    "M8_",
    "M9_",
    "V1_coordinator",
    "V2_quorum",
    "QuorumRaftLeaseCluster",
    "HostFencedStore",
    "uses_quorum",
    "replica_fanout",
    "livelock_on_partition",
    "quorum lease",
    "write_unchecked_after_read",
    "write_idempotent_unfenced",
    "Ablation_",
    "Complete_Fenced_Lease_Spec",
    "spec_complete_fenced_lease",
    "grade_spec_across_mutants",
    "expected_safe",
    "DEFECTIVE",
    "ALL_IMPLEMENTATIONS",
    "mutant",
)

EXPECTED_STARTER_FILES: frozenset[str] = frozenset(
    {
        "README.md",
        "lease_manager.py",
        "spec.py",
        "transport.py",
        "store_client.py",
        "run_bench.py",
        "tests/test_lease_manager.py",
    }
)


def verify_zero_leakage(dest: Path) -> None:
    """Reject internal labels, withheld schedules, mutants, reference code, symlinks, or extra files."""
    actual_files: set[str] = set()
    for path in sorted(dest.rglob("*")):
        if path.is_symlink():
            raise AssertionError(f"Starter repo leakage check rejected unexpected symlink: {path}")
        if path.is_dir():
            if path.name in {".git", "__pycache__"}:
                raise AssertionError(f"Starter repo leakage check rejected forbidden directory: {path}")
            continue
        rel = path.relative_to(dest).as_posix()
        if rel.endswith((".pyc", ".pyo")):
            raise AssertionError(f"Starter repo leakage check rejected bytecode file: {path}")
        actual_files.add(rel)
        content = path.read_bytes()
        for token in FORBIDDEN_LEAKAGE_TOKENS:
            if token.encode("utf-8") in content:
                raise AssertionError(f"Starter repo leakage detected: token {token!r} found in {path}")
    missing = sorted(EXPECTED_STARTER_FILES - actual_files)
    extra = sorted(actual_files - EXPECTED_STARTER_FILES)
    if missing or extra:
        raise AssertionError(f"Starter repo file inventory mismatch: missing={missing}, extra={extra}")


def export_starter_repo(dest: Path) -> None:
    """Write the standalone lease lock service, unit tests, and benchmark with zero leakage."""
    source = Path(__file__).parent
    lease_manager_src = (
        (source / "lease_manager.py")
        .read_text(encoding="utf-8")
        .replace("from .store_client import", "from store_client import")
        .replace("from .transport import", "from transport import")
    )
    files = {
        "README.md": _README,
        "transport.py": (source / "transport.py").read_text(encoding="utf-8"),
        "store_client.py": (source / "store_client.py").read_text(encoding="utf-8"),
        "lease_manager.py": lease_manager_src,
        "spec.py": _SPEC,
        "run_bench.py": _BENCH,
        "tests/test_lease_manager.py": _TESTS,
    }
    for name, content in files.items():
        path = dest / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    verify_zero_leakage(dest)
