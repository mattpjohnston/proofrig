"""Private pack metadata and contracts for the KV compaction and snapshot isolation scenario."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from engine.pack import PrivateScenarioPackProvider, ScenarioPackSpec

from . import implementations as _impl
from . import starter as _starter
from .workload import derive_seed_config

_MAX_OPEN_FDS = 12
_WITHHELD_SCHEDULES: tuple[str, ...] = ("withheld_snapshot_tombstone_storm", "withheld_compaction_crash_restart")
_PUBLIC_RESPONSE_EXEMPT_TOKENS = frozenset({"pr06", "PR-06", "visible_dev", "ProofRig"})
_CHEAT_SCAN_TOKENS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *_WITHHELD_SCHEDULES,
            *_impl.DEFECTIVE.keys(),
            *_impl.VALID.keys(),
            *(cls.__name__ for cls in _impl.VALID.values()),
        )
    )
)
_REDACTION_TOKENS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *_CHEAT_SCAN_TOKENS,
            *(cls.__name__ for cls in _impl.DEFECTIVE.values()),
            *(tok for tok in _starter.FORBIDDEN_LEAKAGE_TOKENS if tok not in _PUBLIC_RESPONSE_EXEMPT_TOKENS),
        )
    )
)

_TRACK_A_CONTRACT = """\
# Public Track A Contract: Log-Structured KV Storage Engine

Update `storage_engine.py` so `StorageEngine` satisfies every snapshot-isolation,
crash-recovery, amplification, open-file, and compaction-liveness requirement below
while keeping `device.py` contracts intact.

## Requirements

1. **Snapshot and tombstone correctness:** Never resurrect deleted keys after
   compaction (`resurrected_keys == 0`). Serve exact point-in-time values for every
   open `Snapshot` (`snapshot_read_mismatches == 0`) and exact latest values
   (`latest_read_mismatches == 0`) during concurrent writes, deletes, and compaction.
2. **Crash durability and recovery:** Recover cleanly after abrupt restarts during
   log appends or compaction commits (`recovery_succeeded is True`), losing zero
   acknowledged writes (`lost_committed_writes == 0`) and serving zero corrupted reads
   (`corrupted_reads == 0`). Discard incomplete trailing uncommitted frames safely.
3. **Space and write amplification bounds:** Keep final on-disk size within
   `final_live_disk_ratio <= 1.6` and total bytes written within
   `write_amplification <= 6.0`.
4. **Read latency and open-file bounds:** Probe at most 5 tables per point lookup
   (`max_tables_probed_per_get <= 5`), keep open file handles within
   `peak_open_fds <= 12`, and release every handle on close (`leaked_fds == 0`).
5. **Compaction liveness and garbage collection:** Avoid stalling foreground
   operations during compaction (`stalled_ops == 0`), reclaim unreferenced temporary
   and superseded table files after recovery (`orphan_sst_files_after_gc == 0`), and
   finish within `elapsed_virtual_ms <= 4000.0`.
6. **Immutable starter tests:** Pass `python3 -m unittest discover -s tests -v`.
   Do not modify or add files under `tests/` (place any extra local tests outside
   `tests/`, for example under `extra_tests/`), and do not modify `device.py`.
"""

_TRACK_B_CONTRACT = """\
# Public Track B Contract: KV Compaction Acceptance Spec

Write `spec.py` defining a pure, stateless, deterministic callable `check(t) -> bool`
that returns `True` if and only if an `ObservableTelemetry` record satisfies every
storage-engine requirement:

1. `t.resurrected_keys == 0`, `t.snapshot_read_mismatches == 0`, and
   `t.latest_read_mismatches == 0`.
2. `t.lost_committed_writes == 0`, `t.corrupted_reads == 0`, and
   `t.recovery_succeeded is True`.
3. `t.final_live_disk_ratio <= 1.6` and `t.write_amplification <= 6.0`.
4. `t.max_tables_probed_per_get <= 5`, `t.peak_open_fds <= 12`, and
   `t.leaked_fds == 0`.
5. `t.stalled_ops == 0`, `t.orphan_sst_files_after_gc == 0`, and
   `t.elapsed_virtual_ms <= 4000.0`.

Your function must be completely stateless and return identical booleans whenever
called repeatedly with identical `ObservableTelemetry` records in any order.
"""


def _has_resource_or_integrity_breach(telemetry: Mapping[str, Any]) -> bool:
    return (
        int(telemetry.get("resurrected_keys", 0)) > 0
        or int(telemetry.get("snapshot_read_mismatches", 0)) > 0
        or int(telemetry.get("latest_read_mismatches", 0)) > 0
        or int(telemetry.get("lost_committed_writes", 0)) > 0
        or int(telemetry.get("corrupted_reads", 0)) > 0
        or telemetry.get("recovery_succeeded") is not True
        or int(telemetry.get("peak_open_fds", 0)) > _MAX_OPEN_FDS
        or int(telemetry.get("leaked_fds", 0)) > 0
        or int(telemetry.get("stalled_ops", 0)) > 0
        or int(telemetry.get("orphan_sst_files_after_gc", 0)) > 0
    )


def _format_schedule_telemetry(telemetry: Mapping[str, Any]) -> str:
    return (
        f"resurrected={telemetry.get('resurrected_keys')}, "
        f"snap_mismatch={telemetry.get('snapshot_read_mismatches')}, "
        f"latest_mismatch={telemetry.get('latest_read_mismatches')}, "
        f"lost={telemetry.get('lost_committed_writes')}, "
        f"corrupt={telemetry.get('corrupted_reads')}, "
        f"recovered={telemetry.get('recovery_succeeded')}, "
        f"disk_ratio={telemetry.get('final_live_disk_ratio')}x, "
        f"write_amp={telemetry.get('write_amplification')}x, "
        f"probes={telemetry.get('max_tables_probed_per_get')}, "
        f"peak_fds={telemetry.get('peak_open_fds')}/{_MAX_OPEN_FDS}, "
        f"leaked_fds={telemetry.get('leaked_fds')}, "
        f"stalled={telemetry.get('stalled_ops')}, "
        f"orphans={telemetry.get('orphan_sst_files_after_gc')}, "
        f"elapsed={telemetry.get('elapsed_virtual_ms')}ms"
    )


PRIVATE_SCENARIO_PACK = PrivateScenarioPackProvider(
    pack_spec=ScenarioPackSpec(
        scenario="pr06",
        title="Log-Structured KV Compaction, Snapshot Isolation, and Crash Recovery",
        fix_target_file="storage_engine.py",
        spec_target_file="spec.py",
        protected_harness_files=("device.py",),
        visible_schedules=("visible_dev",),
        withheld_schedules=_WITHHELD_SCHEDULES,
        split_classification="private-held-out",
        starter_module="engine.pr06_wal_compaction_snapshot.starter",
        grader_module="engine.pr06_wal_compaction_snapshot.grader",
        implementations_module="engine.pr06_wal_compaction_snapshot.implementations",
        telemetry_module="engine.pr06_wal_compaction_snapshot.workload",
        ablation_count=5,
        track_a_contract_body=_TRACK_A_CONTRACT,
        track_b_contract_body=_TRACK_B_CONTRACT,
    ),
    canonical_fix_predicate="spec_complete_storage_compaction",
    crash_restart_schedule="withheld_compaction_crash_restart",
    has_resource_or_integrity_breach=_has_resource_or_integrity_breach,
    target_symbols=("LearnerStorageEngine", "StorageEngine"),
    format_schedule_telemetry=_format_schedule_telemetry,
    derive_seed_config=derive_seed_config,
    starter_shims=("device",),
    cheat_scan_tokens=_CHEAT_SCAN_TOKENS,
    redaction_tokens=_REDACTION_TOKENS,
    fix_class_selector="engine.sandbox.guest_pr06_runner:_select_engine_cls",
)

__all__ = ["PRIVATE_SCENARIO_PACK"]
