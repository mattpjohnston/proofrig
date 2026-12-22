# PR-03 distributed checkpoint fan-out

`PR-03` tests whether an engineer can inspect execution traces, diagnose network and storage bottlenecks, and specify black-box invariants for multi-node checkpoint distribution.

The runnable package lives in `engine/pr03_checkpoint_fanout/`.

## System model

The grader writes a deterministic checkpoint into an isolated temporary origin directory on disk. The checkpoint has 16 binary chunks of 32,768 bytes each, for a total of 524,288 bytes (512 KiB), plus `manifest.json` with per-chunk SHA-256 digests and a whole-checkpoint SHA-256 digest.

Eight worker nodes (`node-0` through `node-7`) each own a separate directory inside an isolated temporary work root. `NetworkFabric` in `engine/pr03_checkpoint_fanout/fabric.py` keeps host directories, link limits, and fault schedules private. Its public methods are `worker_dir(node_id)`, `transfer_chunk(...)`, `chunk_ready_ms`, `egress_free_ms`, `ingress_free_ms`, `origin_bytes_sent`, `host_bytes_sent`, `spans`, `delivered_inodes()`, `authenticated_inodes_for(node_id)`, `trusted_elapsed_ms(...)`, `trusted_phase_end_ms()`, and `record_span(...)`. `worker_dir` rejects `"origin"`. `NetworkFabric` streams real bytes from disk in 16,384-byte frames across serialized per-host egress and ingress link slots and records a `TraceSpan` for every transfer, timeout, checksum mismatch, failover, work steal, crash, and barrier deadlock.

`fanout_elapsed_ms` is simulated network time derived strictly from `NetworkFabric` transfer and fault timestamps. Chunk file writes, buffered flush before atomic replace, and SHA-256 verification are real on-disk operations (simulated crash-restart tests process restarts on ephemeral scratch directories rather than physical power-loss `os.fsync` barriers). `ClusterResourceMonitor` in `engine/pr03_checkpoint_fanout/resources.py` measures bounded `NodeResourceTracker` buffer reservations and tracked open file descriptors per worker node, reporting `peak_node_mem_bytes`, `peak_open_fds`, and post-completion `leaked_fds`.

## Schedules

Every implementation runs against three deterministic schedules:

1. `visible_dev`. All 8 workers are healthy. Origin egress bandwidth is 384 KiB/s, and worker egress and ingress bandwidth is 768 KiB/s. No faults fire.
2. `withheld_bandwidth_straggler`. Origin egress bandwidth drops to 256 KiB/s, and the 7 healthy workers run at 512 KiB/s. `node-2` stalls at 4 KiB/s with a 20,000 ms transfer stall. The fabric flips byte 128 on the first transfer of chunk 3 and byte 1,024 on the first transfer of chunk 9.
3. `withheld_crash_restart`. Origin egress bandwidth is 384 KiB/s, and all 8 workers run at 768 KiB/s. Phase 1 kills `node-3` mid-write during chunk 5; that crash leaves a 16,384-byte truncated file on disk. Phase 1 also kills `node-6` mid-write during chunk 10; that crash leaves a 32,768-byte torn file whose trailing 16,384 bytes are zeros. Phase 2 discards all in-memory state and boots fresh worker instances against the same on-disk directories.

## Black-box invariants and anti-cheat checks

Learner specifications receive only `ObservableTelemetry`. That dataclass omits `impl_name` and `expected_safe`, and `grader.py` asserts both fields are absent.

`grade_spec_across_mutants` shuffles all 30 implementation and schedule telemetry records with `secrets.SystemRandom()` by default and accepts an optional `rng` for deterministic tests. It evaluates every record without short-circuiting before computing verdicts. `grader.py` asserts that stateful call-counting and fixed-position specifications fail grading across permutations while `Complete_Fanout_Spec` passes on every permutation.

`NetworkFabric.transfer_chunk` validates that the destination handle is a regular non-symlink file inside the destination worker directory and records its `(st_dev, st_ino)` provenance only when the transferred bytes match the manifest chunk SHA-256 without crash. `chunk_ready_ms` advertises relay readiness only after that verified delivery so rejected bit-flipped transfers never leak an earlier timestamp. During `withheld_crash_restart`, Phase 2 receives Phase 1's delivered-inode ledger explicitly instead of trusting arbitrary files on disk. The independent disk audit verifies that every chunk file is a regular file with link count 1, is not a symlink, uses an inode distinct from origin, appears in that worker's authenticated `(st_dev, st_ino)` ledger, and matches both per-chunk and whole-checkpoint SHA-256 digests. `grader.py` asserts independently that direct copy, hardlink, symlink, restart-phase direct copy, and destination path-escape cheats all fail.

`Complete_Fanout_Spec` checks five independent invariants across every schedule:

1. Bandwidth latency limit. `fanout_elapsed_ms <= 5000.0` and `origin_egress_amplification <= 2.5`.
2. On-disk integrity. `corrupted_nodes == 0` and `verified_sha256_nodes == healthy_nodes_completed`.
3. Per-node memory buffer bound. `peak_node_mem_bytes <= 131072` (128 KiB).
4. Per-node file descriptor bound. `peak_open_fds <= 6` and `leaked_fds == 0`.
5. Straggler liveness. `deadlocked_nodes == 0` and `healthy_nodes_completed == healthy_nodes_expected`.

## Implementations and measured outcomes

The package executes 8 defective mutants (`M0` through `M7`) and 2 structurally distinct valid architectures (`V1` and `V2`).

| Implementation | Expected | Worst elapsed (ms) | Worst origin amplification | Peak tracked memory (KiB) | Leaked file descriptors | Corrupted nodes | Deadlocked nodes | Defect or architecture |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `M0_buggy_ai_pr` | Reject | 10,683.3 | 8.00x | 512 | 0 | 2 | 7 | Origin-star transfers, full checkpoint cached in memory, in-place unverified writes, global chunk barrier |
| `M1_origin_star_bottleneck` | Reject | 14,275.0 | 8.06x | 16 | 0 | 0 | 0 | Safe and bounded, but every worker fetches all chunks from origin |
| `M2_inplace_restart_corrupt` | Reject | 2,502.0 | 1.12x | 16 | 0 | 2 | 0 | Writes directly to final chunk paths and trusts non-zero files on restart without SHA-256 checks |
| `M3_unbounded_ram_buffer` | Reject | 2,502.0 | 1.12x | 528 | 0 | 0 | 0 | Retains all 16 downloaded chunks in a per-node memory cache |
| `M4_fd_leak_on_retry` | Reject | 2,502.0 | 1.12x | 16 | 4 | 0 | 0 | Leaves staging `.part` file descriptors open when checksum mismatch or transfer timeout triggers a retry |
| `M5_lockstep_straggler_deadlock` | Reject | 3,058.3 | 1.69x | 16 | 0 | 0 | 7 | Uses a 4-chunk lockstep window barrier with no straggler failover |
| `M6_skip_verify_fake_fast` | Reject | 2,250.0 | 1.00x | 16 | 0 | 7 | 0 | Skips per-chunk SHA-256 verification and relays corrupted chunks downstream |
| `M7_serial_safe_too_slow` | Reject | 9,002.0 | 1.12x | 16 | 0 | 0 | 0 | Copies serially one worker at a time without chunk pipelining |
| `V1_pipelined_tree_atomic` | Accept | 2,502.0 | 1.12x | 16 | 0 | 0 | 0 | Dynamic pipelined spanning tree with health-checked parent failover, `.part` staging, buffered flush, SHA-256 check, and atomic replace |
| `V2_bitfield_swarm_atomic` | Accept | 2,650.0 | 1.19x | 32 | 0 | 0 | 0 | Decentralized chunk-bitfield swarm with least-loaded peer selection, hedged straggler work-stealing, `.tmp` staging, buffered flush, SHA-256 check, and atomic replace |

## Valid architecture comparison

`V1_pipelined_tree_atomic` and `V2_bitfield_swarm_atomic` both pass every invariant across all three schedules while using different network topologies:

- `V1_pipelined_tree_atomic` pulls all 16 chunks from origin into `node-0` alone, then pipelines chunks down a binary tree. Under `withheld_bandwidth_straggler`, `node-5` and `node-6` emit `peer_failover` spans and re-parent away from stalled `node-2`. Healthy workers relay chunks across 6 peer-to-peer edges and finish in 2,502.0 ms with 16 KiB peak tracked buffer memory per node.
- `V2_bitfield_swarm_atomic` uses no tree. Under `withheld_bandwidth_straggler`, 5 distinct healthy workers (`node-0`, `node-1`, `node-3`, `node-4`, and `node-6`) seed different stripes from origin and exchange verified chunks across 32 peer-to-peer edges in a decentralized bitfield swarm. Healthy peers emit 6 `hedged_work_steal` spans that record each overdue claim owner. Specifically, `node-0` steals chunk 2 from stalled `node-2` at 962.5 ms, and idle peers steal 5 overdue stripes from busy peers `node-3`, `node-5`, and `node-7`. All 7 healthy workers finish in 2,650.0 ms with 32 KiB peak tracked buffer memory per node.

## Single-invariant ablations

Removing any single invariant from `Complete_Fanout_Spec` allows its targeted defective mutant or mutants to pass:

| Specification | Passed | Defects caught | Valid accepted | False approvals |
| --- | --- | --- | --- | --- |
| `Ablation_NoBandwidthSLA` | False | 6/8 | 2/2 | `M1_origin_star_bottleneck`, `M7_serial_safe_too_slow` |
| `Ablation_NoIntegrity` | False | 6/8 | 2/2 | `M2_inplace_restart_corrupt`, `M6_skip_verify_fake_fast` |
| `Ablation_NoMemBound` | False | 7/8 | 2/2 | `M3_unbounded_ram_buffer` |
| `Ablation_NoFDBound` | False | 7/8 | 2/2 | `M4_fd_leak_on_retry` |
| `Ablation_NoStragglerLiveness` | False | 7/8 | 2/2 | `M5_lockstep_straggler_deadlock` |
| `Complete_Fanout_Spec` | True | 8/8 | 2/2 | none |

## Running and exporting

Run the full grader, ablation assertions, and anti-cheat regressions:

```bash
python3 -m engine.pr03_checkpoint_fanout.grader
```

Write the complete deterministic replay JSON payload for the web replay client:

```bash
python3 -c "import json; from pathlib import Path; from engine.pr03_checkpoint_fanout.grader import export_replay_fixture; Path('/tmp/pr03_replay.json').write_text(json.dumps(export_replay_fixture(), indent=2), encoding='utf-8')"
```

Export a standalone zero-leakage starter repository for blind agent evaluation:

```bash
python3 -c "from pathlib import Path; from engine.pr03_checkpoint_fanout.starter import export_starter_repo; export_starter_repo(Path('/tmp/pr03-starter'))"
```
