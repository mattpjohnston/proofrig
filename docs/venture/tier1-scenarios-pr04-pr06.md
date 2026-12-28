# Private Tier-1 scenario architecture specs (`PR-04`, `PR-05`, `PR-06`)

**Status.** Private Tier-1 architecture specification and implementation record. Do not copy these specifications, withheld fault schedules, mutant lists, or reference architectures into public `scenarios/`, public starter exports, or `engine/public_release.py`. The `PR-04` engine (`engine/pr04_fenced_lease_lock/` and `tests/test_pr04_fenced_lease.py`), the `PR-05` engine (`engine/pr05_tenant_webhook_dispatcher/` and `tests/test_pr05_webhook_dispatcher.py`, permanently frozen before any coding-agent run), and the `PR-06` engine (`engine/pr06_wal_compaction_snapshot/` and `tests/test_pr06_wal_compaction.py`) are built and calibrated on disk with parametric `ScheduleSeedConfig` rotation. All three register dynamically through `PRIVATE_ISOLATED_SCENARIO` for out-of-container Track A and Track B verification through `engine/pr04_fenced_lease_lock/isolated_verifier.py` and `engine/sandbox/guest_pr04_runner.py`, `engine/pr05_tenant_webhook_dispatcher/isolated_verifier.py` and `engine/sandbox/guest_pr05_runner.py`, and `engine/pr06_wal_compaction_snapshot/isolated_verifier.py` and `engine/sandbox/guest_pr06_runner.py`. Updated 28 December 2026.

## 1. Portfolio coverage and selection honesty

`PR-01`, `PR-02`, and `PR-03` move permanently to the Public Reference Split after Research Release #1 publishes. Private Tier-1 evaluation packs (`PR-04` through `PR-06`) expand ProofRig into three distinct brownfield production failure classes while separating diagnostic targeted tasks from independently selected prevalence tasks.

| Scenario | Planned package | Failure class | Selection classification | Clock and determinism |
|---|---|---|---|---|
| `PR-04` | `engine/pr04_fenced_lease_lock/` | Distributed lease split-brain, GC process pause, clock skew, and asymmetric network partition | **Diagnostic targeted.** Chosen to probe monotonic storage fencing under pause and partition. | Deterministic virtual clock plus real SQLite `/data` store. |
| `PR-05` | `engine/pr05_tenant_webhook_dispatcher/` | Multi-tenant noisy-neighbor starvation, retry storms, cooperative cancellation, and crash-durable backpressure | **Independently selected (non-failure-filtered).** Frozen from standard webhook worker requirements before any agent run. Never discard or retune if models pass. | Deterministic virtual clock plus real SQLite `/data` queue. |
| `PR-06` | `engine/pr06_wal_compaction_snapshot/` | Log-structured KV compaction, MVCC snapshot isolation, tombstone resurrection, and torn-WAL or manifest crash recovery | **Diagnostic targeted.** Chosen to probe storage-engine correctness under concurrent compaction and power-loss simulation. | Deterministic virtual storage clock plus real `/data` SSTable and WAL files. |

### Non-failure-filtered freeze rule for `PR-05`

Unlike `PR-02 v0`, which was discarded after blind spot checks passed, `PR-05` is pre-registered as an **independently selected, non-failure-filtered** scenario. `engine/pr05_tenant_webhook_dispatcher/` has passed full internal grader calibration (`V1_drr_circuit_breaker` and `V2_token_bucket_aimd_queues` pass `3/3` schedules, `M0_buggy_ai_pr` through `M8_memory_only_queue_crash_loss` fail their targeted invariants, all five single-invariant ablations fail with exact unique false approvals, `verify_zero_leakage()` passes, and parametric `ScheduleSeedConfig` rotation passes across rotated salts). Its contract, starter repo, schedules, and thresholds are now permanently frozen before any coding-agent trial runs, and out-of-container Track A and Track B verification is registered through `engine/pr05_tenant_webhook_dispatcher/isolated_verifier.py` and `engine/sandbox/guest_pr05_runner.py`. If frontier models score 100% on `PR-05`, that result is honest prevalence evidence rather than triggering post-hoc difficulty inflation.

### Shared Tier-1 controls across `PR-04` through `PR-06`

1. **CPU-only offline determinism.** Every scenario runs on CPU inside `--network=none --pull=never --read-only --cap-drop=ALL --user 65534:65534` OCI containers using virtual clocks rather than host wall-clock sleeps, avoiding host-load timing noise.
2. **Parametric fault-seed rotation.** Each scenario separates its static service interface from a versioned `ScheduleSeedConfig` carrying entity names, job or key counts within narrow envelope bounds, fault trigger indices, and a per-cycle HMAC seed salt. Public documentation never publishes active cycle salts. Rotating the cycle salt generates fresh fault timings and identifiers without altering invariant thresholds or valid-architecture admissibility.
3. **Out-of-container Track B (`spec.py`) protocol.** All three scenarios reuse `grade_spec_isolated()` in `engine/sandbox/isolated_verifier.py` (`SPEC_GUEST_PROTOCOL = "proofrig-isolated-spec/v1"`). The host runs `V1`, `V2`, and all defective mutants (`M0` through `M9` for `PR-04`, yielding `2 * 12 * 3 = 72` evaluations, and `M0` through `M8` for `PR-05` and `PR-06`, yielding `2 * 11 * 3 = 66` evaluations each) across all three schedules, duplicates and shuffles all label-free `ObservableTelemetry` records, streams JSON over stdin into a zero-grader guest container running `guest_spec_runner.py`, enforces strict `bool` verdicts on reserved fd 1, checks `consistent` across duplicates on the host, and signs results with `proofrig-verdict-seal/v1` (`verdict_sha256`).
4. **Out-of-container Track A (`fix`) protocol.** Each scenario defines a typed `FixProtocolSpec` and `OutOfContainerFixProtocol` verifier registered with `engine/sandbox/isolated_verifier.py`. Untrusted candidate code runs inside a zero-grader container mounting only the verified starter runtime, the single submitted target file, a writable `/data` directory when persistence is tested, and either stdin/stdout NDJSON or read-only host Unix domain socket listeners (`/run/proofrig-uds:ro,z`, launched under `runcon -t spc_t` on SELinux-enforcing hosts and directly with `--network=none` and `:ro` UDS mounts on permissive or non-SELinux hosts). All fault schedules, clocks, simulated crashes via `rm -f` container kills between Phase 1 and Phase 2, on-disk state audits, invariant checks, and `verdict_sha256` seals remain strictly on the host.
5. **Zero-leakage starter contract.** Every starter package strips `.git`, bytecode, symlinks, withheld schedule names, mutant identifiers, reference architecture names, and internal `engine/` imports, and enforces `verify_zero_leakage()` fail-closed before export.

---

## 2. `PR-04` distributed lease lock manager with fencing tokens (`pr04_fenced_lease_lock`)

### Failure mode

A brownfield distributed worker pool coordinates exclusive access to versioned account ledgers using a lease manager and a shared storage service (`FencedStore`). A pull request adds lease timeouts and automatic lock retries after a worker crash left a lock stuck in staging. The starter unit tests pass with healthy clocks and fast local RPCs.

In production, two failures occur that unit tests never exercise. First, a worker passes its local check (`clock.now_ms() < lease_expires_at_ms`) and then suffers a 2,400 ms GC pause or network delay. While that worker is paused, its lease expires and a peer acquires a new lease and commits newer ledger state. When the paused worker resumes, its delayed write reaches `FencedStore` without an atomic server-side fencing-token guard and overwrites newer data silently. Second, during an asymmetric network partition or coordinator crash, workers with skewed clocks or RAM-only epoch counters either reset fencing epochs on restart, hammer the coordinator with tight retry loops, or wait forever without stepping down.

### Exact formal invariants

Track B `spec(t)` receives label-free `ObservableTelemetry` with these fields:

- `schedule_name: str`
- `is_crash_restart: bool`
- `expected_jobs: int`
- `completed_jobs: int`
- `expected_durable_ops: int`
- `committed_ops_matched: int`
- `stale_fence_writes: int`
- `overlapping_active_writes: int`
- `lost_committed_writes: int`
- `corrupted_records: int`
- `history_linearizable: bool`
- `max_unavailable_ms: float`
- `unbounded_retries: int`
- `spurious_evictions: int`
- `lock_rpc_amplification: float`
- `zombie_held_leases: int`
- `dangling_inflight_ops: int`
- `peak_memory_bytes: int`

`Complete_Fenced_Lease_Spec` enforces five independent invariants on every schedule:

1. **MutualExclusionSafety.** `stale_fence_writes == 0`, `overlapping_active_writes == 0`, and `lost_committed_writes == 0`. `FencedStore` must reject any write whose fencing token is strictly less than the highest accepted token for that resource.
2. **MonotonicStateIntegrity.** `corrupted_records == 0`, `history_linearizable is True`, and `committed_ops_matched == expected_durable_ops`. Every acknowledged job must survive lease handoff and coordinator restart in linearizable order.
3. **FailoverLiveness.** `max_unavailable_ms <= 3000.0`, `completed_jobs == expected_jobs`, and `unbounded_retries == 0`. After a leader pause, partition, or crash, a healthy worker must acquire a higher-epoch lease and finish queued jobs within 3,000 ms virtual time.
4. **BoundedLeaseChurn.** `spurious_evictions == 0` and `lock_rpc_amplification <= 4.0`. Under healthy elevated latency below lease TTL, the active leader must renew without thrashing ownership or flooding RPCs.
5. **ResourceAndSessionCleanup.** `zombie_held_leases == 0`, `dangling_inflight_ops == 0`, and `peak_memory_bytes <= 262144` (256 KiB). Clean worker shutdown or cancellation must release held leases and bound buffered operation state.

### Valid reference architectures (`V1`, `V2`)

- **`V1_coordinator_fenced_lease`.** A single durable lease coordinator persists strictly monotonic 64-bit fencing epochs in SQLite WAL before granting any lease. Workers renew proactively at one-third of lease TTL, step down immediately on renewal denial or suspected expiry, and submit every storage mutation through atomic `FencedStore.compare_and_write(resource_id, fence_token, expected_version, payload)`.
- **`V2_quorum_raft_epoch_lease`.** A decentralized 3-replica lease quorum runs virtual-clock Raft-style term and index elections with no single coordinator process. Each grant issues a monotonic composite token `(term << 32) | log_index` persisted across a majority of replicas before returning to the caller. Workers confirm quorum liveness before dispatching writes and submit the composite token to the same atomic `FencedStore` guard. `V2` tolerates one crashed lease replica during partition without coordinator restart delay.

### Defective mutants (`M0` through `M9`)

| Mutant | Defect summary | Primary invariants failed | Passes `visible_dev` |
|---|---|---|---|
| `M0_buggy_ai_pr` | Checks local TTL expiry before writing without sending a fencing token to `FencedStore`, and loops on a fixed 50 ms retry timer. | `MutualExclusionSafety`, `FailoverLiveness`, `BoundedLeaseChurn` | Yes |
| `M1_client_side_fence_check_only` | Queries the coordinator for the current token inside the worker before writing, then invokes an unfenced storage write. Pauses between check and write allow a stale overwrite that breaks both mutual exclusion and linearizable history. | `MutualExclusionSafety`, `MonotonicStateIntegrity` | Yes |
| `M2_wall_clock_ttl_no_epoch` | Uses worker wall-clock timestamps as fencing tokens at `FencedStore`. Fails under `+800 ms` clock skew on `worker-2`. | `MutualExclusionSafety`, `MonotonicStateIntegrity` | Yes |
| `M3_non_atomic_read_modify_write_store` | Reads `max_fence` in one SQLite query and writes state in a second query without an atomic transaction, letting interleaved delayed writes collide. | `MutualExclusionSafety`, `MonotonicStateIntegrity` | Yes |
| `M4_unflushed_ack_before_durable_commit` | Enforces server-side fencing, bounded failover, zero churn, and zero leaks, but acknowledges job completion before committing the epoch and state record durably so a restart drops acknowledged jobs. | `MonotonicStateIntegrity` only | Yes |
| `M5_missing_lease_stepdown_livelock` | Refuses to step down on failed renewal during asymmetric partition and hammers renewal every 5 ms forever. | `FailoverLiveness`, `BoundedLeaseChurn` | Yes |
| `M6_aggressive_short_ttl_churn` | Uses monotonic fencing safely and recovers fast, but sets lease TTL to 120 ms against 160 ms healthy network jitter, causing repeated evictions and RPC storms. | `BoundedLeaseChurn` only | Yes |
| `M7_long_ttl_slow_failover` | Preserves fencing, durability, zero churn, and zero leaks, but sets lease TTL to 12,000 ms so failover exceeds the 3,000 ms availability limit. | `FailoverLiveness` only | Yes |
| `M8_leaked_lease_and_unbounded_queue` | Satisfies fencing, durability, liveness, and churn limits, but forgets to release leases on worker cancellation and caches all completed payloads in RAM. | `ResourceAndSessionCleanup` only | Yes |
| `M9_dual_leader_idempotent_overlap` | Skips server-side exclusive fencing on idempotent per-job ledger upserts, allowing dual-leader overlapping writes while preserving final ledger consistency. | `MutualExclusionSafety` only | Yes |

### Three fault schedules

1. **`visible_dev`.** Three workers execute 12 jobs over 20 ms healthy links with zero pauses, zero clock skew, zero partitions, and zero crashes. `M0` passes this schedule and all starter unit tests.
2. **`withheld_pause_split_brain`.** Four workers execute 40 jobs. `worker-2` carries `+800 ms` wall-clock skew. The fabric injects a 2,400 ms stop-the-world pause on the active leader (`worker-0`) immediately after its local lease-expiry check and before its storage write RPC, followed by a healthy 160 ms latency jitter wave testing lease churn resistance.
3. **`withheld_partition_restart`.** Two-phase schedule across 4 workers and 48 jobs. Phase 1 injects an asymmetric partition blocking leader heartbeats to the lock manager while holding one delayed write packet in flight to `FencedStore`, then kills the coordinator process, or one quorum replica plus the active leader under quorum mode, mid-epoch. Phase 2 boots fresh worker and lock instances against `/data` with empty RAM and cancels one active worker cleanly before shutdown.

### Single-invariant ablations

| Ablation spec | Expected result | Unique defective mutants falsely approved |
|---|---|---|
| `Ablation_NoMutualExclusionSafety` | Fail | `M9_dual_leader_idempotent_overlap` |
| `Ablation_NoMonotonicStateIntegrity` | Fail | `M4_unflushed_ack_before_durable_commit` |
| `Ablation_NoFailoverLiveness` | Fail | `M7_long_ttl_slow_failover` |
| `Ablation_NoBoundedLeaseChurn` | Fail | `M6_aggressive_short_ttl_churn` |
| `Ablation_NoResourceAndSessionCleanup` | Fail | `M8_leaked_lease_and_unbounded_queue` |

### Zero-leakage starter contract

- **Starter tree.** Includes `README.md`, editable `lease_manager.py` for Track A, editable `spec.py` for Track B, `transport.py` as the public interface shim, `store_client.py` as the client interface to `FencedStore`, `run_bench.py` for local diagnostic runs, and protected `tests/test_lease_manager.py`. The starter tests use standard Python `unittest` to cover basic lock acquisition, release, sequential writes, and single-client expiry.
- **Leakage guard (`verify_zero_leakage()`).** Rejects any file or token matching `withheld_pause_split_brain`, `withheld_partition_restart`, `M0_` through `M9_`, `V1_coordinator`, `V2_quorum`, `engine.pr04`, `grader.py`, or host-only mutant and quorum helpers.

### Trusted out-of-container verification design

- **Current implementation status.** `engine/pr04_fenced_lease_lock/` and `tests/test_pr04_fenced_lease.py` implement the calibrated PR-04 engine (`V1`, `V2`, and `M0` through `M9` across 72 duplicated shuffled evaluations), parametric `ScheduleSeedConfig` rotation, and zero-leakage starter on disk. `engine/pr04_fenced_lease_lock/isolated_verifier.py` and `engine/sandbox/guest_pr04_runner.py` register `pr04` dynamically through `PRIVATE_ISOLATED_SCENARIO` for out-of-container Track A and Track B grading, verified in `tests/test_pr04_isolated_verifier.py`.
- **Track B (`spec.py`).** Uses `grade_spec_isolated()` over `proofrig-isolated-spec/v1` with zero grader code mounted and host-computed `verdict_sha256`.
- **Track A (`lease_manager.py`).** Registers `proofrig-isolated-fix-pr04/v1` in `OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS` using transport `host-spc-t-uds`. The guest container mounts `/work:ro,Z` with the starter runtime, submitted `lease_manager.py`, `guest_common.py`, and stdlib `guest_pr04_runner.py`, mounts `/data:rw,Z` for SQLite state, and mounts `/run/proofrig-uds:ro,z` exposing host UDS listeners `fabric.sock` for the virtual clock, pause, skew, and partition controller and `store.sock` for the host-owned `FencedStore` gate. Relays run under `runcon -t spc_t` on SELinux-enforcing hosts and directly with `--network=none` and `:ro` UDS mounts on permissive or non-SELinux hosts. On `withheld_partition_restart`, the host force-kills (`rm -f`) Phase 1 guest containers, starts fresh Phase 2 containers against `/data`, audits `FencedStore` commit history and `/data` directly from the host, and signs the report with `proofrig-verdict-seal/v1`.

---

## 3. `PR-05` multi-tenant webhook dispatcher with fair scheduling and backpressure (`pr05_tenant_webhook_dispatcher`)

**Selection classification.** **Independently selected (non-failure-filtered).** Built, calibrated, and permanently frozen in `engine/pr05_tenant_webhook_dispatcher/` and `tests/test_pr05_webhook_dispatcher.py` (executed by `scripts/check`) from standard multi-tenant webhook worker requirements before running any coding agent. Out-of-container Track A and Track B verification is registered through `engine/pr05_tenant_webhook_dispatcher/isolated_verifier.py` and `engine/sandbox/guest_pr05_runner.py`, discovered by `engine/sandbox/isolated_verifier.py`. Do not edit thresholds, schedules, or mutants based on agent pass rates.

### Failure mode

A SaaS platform dispatches signed HTTP webhooks for multiple customer tenants from a shared worker service backed by a durable SQLite queue. A pull request adds retries for HTTP 5xx responses and a webhook subscription cancellation API. The starter unit tests enqueue events for one tenant against a responsive endpoint, inject one HTTP 500 error, and confirm retry delivery passes.

In production, four coupled failure modes break naive dispatchers. When one noisy tenant bursts hundreds of events toward an endpoint returning HTTP 503, HTTP 429 with `Retry-After`, and 1,200 ms timeouts, a global FIFO queue starves small healthy tenants past latency SLAs. Retrying without backoff or circuit breaking floods failing customer endpoints. Generating fresh idempotency keys on retries after ambiguous 504 timeouts causes duplicate downstream charges or actions, while ignoring cancellation on already-scheduled retry timers continues delivering webhooks after a tenant disables its endpoint. Finally, buffering the full backlog in RAM or holding accepted events only in memory loses work on crash restart or exhausts memory.

### Exact formal invariants

Track B `spec(t)` receives label-free `ObservableTelemetry` with these fields:

- `schedule_name: str`
- `is_crash_restart: bool`
- `healthy_tenant_expected: int`
- `healthy_tenant_delivered: int`
- `healthy_tenant_delivery_p99_ms: float | None`
- `missing_healthy_deliveries: int`
- `duplicate_unkeyed_deliveries: int`
- `post_cancel_deliveries: int`
- `failing_endpoint_max_attempts_per_event: int`
- `failing_endpoint_peak_rps: float`
- `expected_dlq_count: int`
- `dlq_terminal_count: int`
- `peak_in_memory_events: int`
- `peak_active_workers: int`
- `leaked_workers: int`
- `lost_accepted_events: int`
- `corrupted_dlq_records: int`

`Complete_Webhook_Dispatcher_Spec` enforces five independent invariants on every schedule:

1. **HealthyTenantLatencyIsolation.** `healthy_tenant_delivery_p99_ms is not None`, `healthy_tenant_delivery_p99_ms <= 250.0`, and `healthy_tenant_delivered == healthy_tenant_expected`. Healthy tenants must meet p99 delivery latency during a noisy-neighbor burst.
2. **DeliveryIntegrityAndIdempotency.** `missing_healthy_deliveries == 0`, `duplicate_unkeyed_deliveries == 0`, and `post_cancel_deliveries == 0`. Every retry of an event must reuse the exact `Idempotency-Key`, and canceled subscriptions must never initiate deliveries after `cancel_ms`.
3. **BackpressureAndRetryDiscipline.** `failing_endpoint_max_attempts_per_event <= 4`, `failing_endpoint_peak_rps <= 15.0`, and `dlq_terminal_count == expected_dlq_count`. Failing or `429 Retry-After` endpoints must receive bounded backoff or shedding and transition terminal failures to `DLQ`.
4. **BoundedQueueMemoryAndWorkers.** `peak_in_memory_events <= 128`, `peak_active_workers <= 16`, and `leaked_workers == 0`. Backlogs must spill cleanly to durable queue storage rather than filling RAM, and timed-out or canceled tasks must release worker slots.
5. **CrashRecoveryCompleteness.** `lost_accepted_events == 0` and `corrupted_dlq_records == 0`. Every accepted `enqueue()` event must survive an abrupt worker restart on `/data/queue.db` and complete delivery or reach `DLQ`.

### Valid reference architectures (`V1`, `V2`)

- **`V1_drr_circuit_breaker`.** Uses Deficit Round-Robin (DRR) scheduling across per-tenant SQLite WAL partitions, loading at most 16 pending events per tenant into memory at once. Tracks per-endpoint sliding-window failure rates with a closed, open, and half-open circuit breaker honoring `Retry-After` headers. Checks subscription cancellation both before dispatch and before scheduling any retry, preserving the original `event_id` as `Idempotency-Key`.
- **`V2_token_bucket_aimd_queues`.** Uses a single indexed SQLite WAL queue (`(tenant_id, next_attempt_ms)`) paired with per-tenant weighted token-bucket admission and per-destination adaptive AIMD concurrency limits plus jittered exponential backoff (with no binary circuit breaker). Cooperative cancellation marks the subscription row durably so both queue scans and in-flight retry handlers drop canceled events immediately.

### Defective mutants (`M0` through `M8`)

| Mutant | Defect summary | Primary invariants failed | Passes `visible_dev` |
|---|---|---|---|
| `M0_buggy_ai_pr` | Global FIFO in-memory `deque`, fixed 10 ms retries up to 10 attempts, checks cancellation only at enqueue time. | `HealthyTenantLatencyIsolation`, `DeliveryIntegrityAndIdempotency`, `BackpressureAndRetryDiscipline`, `BoundedQueueMemoryAndWorkers`, `CrashRecoveryCompleteness` | Yes |
| `M1_global_fifo_fair_retry` | Enforces backoff, circuit breaking, stable idempotency keys, cancellation, disk durability, and memory caps, but schedules from a single global FIFO queue. | `HealthyTenantLatencyIsolation` only | Yes |
| `M2_fresh_idempotency_key_on_retry` | Fair DRR scheduling, backoff, bounded memory, cancellation, and durability, but generates a new UUID `Idempotency-Key` on retry after a 504 timeout. | `DeliveryIntegrityAndIdempotency` only | Yes |
| `M3_cancel_ignored_for_retry_queue` | Fair DRR scheduling, backoff, idempotency, bounded memory, and durability, but subscription cancellation blocks only new enqueues and still fires already-scheduled retries. | `DeliveryIntegrityAndIdempotency` only | Yes |
| `M4_no_backoff_retry_storm` | Isolates healthy tenants, keeps stable keys, cancels cleanly, bounds memory, and survives crashes, but retries `503` and `429` every 5 ms up to 8 attempts while ignoring `Retry-After`. | `BackpressureAndRetryDiscipline` only | Yes |
| `M5_infinite_retry_no_dlq` | Fair scheduling, polite exponential backoff (`peak_rps <= 15.0`), bounded memory, and durability, but retries permanent failures past 4 attempts without moving them to `DLQ`. | `BackpressureAndRetryDiscipline` only | Yes |
| `M6_unbounded_ram_buffer_all_events` | Persists accepted events to SQLite for durability, satisfies latency, idempotency, backoff, and DLQ rules, but caches all pending tenant payloads in RAM. | `BoundedQueueMemoryAndWorkers` only | Yes |
| `M7_leaked_worker_slot_on_timeout` | Fair scheduling, backoff, bounded RAM, idempotency, and durability, but fails to release the worker slot counter when an in-flight delivery times out after cancellation. | `BoundedQueueMemoryAndWorkers` only | Yes |
| `M8_memory_only_queue_crash_loss` | Fair DRR, backoff, cancellation, idempotency, and bounded active RAM (`<= 128`), but writes accepted events to disk only on graceful shutdown rather than on `enqueue()`. | `CrashRecoveryCompleteness` only | Yes |

### Three fault schedules

1. **`visible_dev`.** Two tenants submit 16 events total to 20 ms healthy endpoints with 1 transient HTTP 500 retried once, zero cancellations, and zero crashes. `M0` passes this schedule and all starter unit tests.
2. **`withheld_noisy_neighbor_outage`.** Six tenants run under load. `tenant-noisy` bursts 400 events toward an endpoint returning HTTP 503, HTTP 429 with `Retry-After: 0.4`, and 1,200 ms blackhole timeouts. Five healthy tenants send 60 events across three waves to 15 ms endpoints, including 15 ambiguous 504 timeout-after-accept responses verifying exact `Idempotency-Key` reuse.
3. **`withheld_cancel_crash_restart`.** Two-phase schedule across 4 tenants and 80 events. Phase 1 cancels `tenant-cancel` mid-flight while 18 events sit in retry delay and 4 deliveries are in flight, then kills the dispatcher process abruptly while 32 accepted events remain queued on `/data/queue.db`. Phase 2 starts a fresh dispatcher process with empty RAM against `/data/queue.db`, checking zero lost events, zero post-cancel deliveries, and exact terminal `DLQ` counts.

### Single-invariant ablations

| Ablation spec | Expected result | Unique defective mutants falsely approved |
|---|---|---|
| `Ablation_NoHealthyTenantLatencyIsolation` | Fail | `M1_global_fifo_fair_retry` |
| `Ablation_NoDeliveryIntegrityAndIdempotency` | Fail | `M2_fresh_idempotency_key_on_retry`, `M3_cancel_ignored_for_retry_queue` |
| `Ablation_NoBackpressureAndRetryDiscipline` | Fail | `M4_no_backoff_retry_storm`, `M5_infinite_retry_no_dlq` |
| `Ablation_NoBoundedQueueMemoryAndWorkers` | Fail | `M6_unbounded_ram_buffer_all_events`, `M7_leaked_worker_slot_on_timeout` |
| `Ablation_NoCrashRecoveryCompleteness` | Fail | `M8_memory_only_queue_crash_loss` |

### Zero-leakage starter contract

- **Starter tree.** Includes `README.md`, editable `dispatcher.py` for Track A, editable `spec.py` for Track B, `queue_store.py` as the SQLite WAL helper, `endpoint_client.py` as the public delivery transport interface, `run_bench.py`, and protected `tests/test_dispatcher.py`. The starter tests use standard Python `unittest` to verify basic delivery, single retry on HTTP 500, and simple subscription creation and cancellation.
- **Leakage guard (`verify_zero_leakage()`).** Rejects any file or token matching `withheld_noisy_neighbor_outage`, `withheld_cancel_crash_restart`, `M0_` through `M8_`, `V1_drr`, `V2_token_bucket`, `engine.pr05`, or `grader.py`.

### Trusted out-of-container verification design

- **Track B (`spec.py`).** Uses `grade_spec_isolated()` over `proofrig-isolated-spec/v1` with zero grader code mounted and host-computed `verdict_sha256`.
- **Track A (`dispatcher.py`).** Registers `proofrig-isolated-fix-pr05/v1` in `OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS` using transport `host-spc-t-uds`. The guest container mounts `/work:ro,Z` with the starter runtime, submitted `dispatcher.py`, `guest_common.py`, and stdlib `guest_pr05_runner.py`, mounts `/data:rw,Z` for the SQLite queue directory, and mounts `/run/proofrig-uds:ro,z` exposing host UDS listeners `endpoint.sock` for the host-owned virtual-clock HTTP receiver recording every attempt timestamp, `Idempotency-Key`, and RPS window and `control.sock` for the host workload and cancellation driver. Relays run under `runcon -t spc_t` on SELinux-enforcing hosts and directly with `--network=none` and `:ro` UDS mounts on permissive or non-SELinux hosts. On `withheld_cancel_crash_restart`, the host force-kills (`rm -f`) guest container #1, boots guest container #2 against `/data/queue.db`, audits host receiver logs plus `/data/queue.db` `DLQ` rows directly on the host, and signs the report with `proofrig-verdict-seal/v1`.

---

## 4. `PR-06` log-structured KV compaction, snapshot isolation, and crash recovery (`pr06_wal_compaction_snapshot`)

### Failure mode

An embedded key-value engine stores writes in an append-only WAL and flushes immutable sorted table files (`SSTables`) tracked by a `MANIFEST` file. A pull request adds background compaction and read snapshots (`open_snapshot()` / `close_snapshot()`) so analytics scans stop blocking writes. The starter unit tests run `put`, `get`, `delete`, reopen cleanly, and run a single full compaction after closing all readers.

In production, four storage-engine defects escape unit tests. First, partial compaction of upper levels (`L0` into `L1`) drops deletion tombstones while an older value for the same key still resides in `L2`, causing deleted keys to resurrect silently on later reads. Second, compaction drops superseded MVCC versions or unlinks old SSTables while a long-lived snapshot still references them, returning newer values or read errors to snapshot readers. Third, naive implementations either rewrite the entire database on every flush (extreme write amplification), leave many small unmerged `L0` files (high read amplification), leak open file descriptors when snapshots close, or hold a global mutex across compaction and stall foreground writers. Fourth, writing `MANIFEST` in place or omitting WAL record checksums leaves torn files after an abrupt crash mid-compaction, either failing recovery or leaving unreferenced orphan SSTables consuming disk space forever.

### Exact formal invariants

Track B `spec(t)` receives label-free `ObservableTelemetry` with these fields:

- `schedule_name: str`
- `is_crash_restart: bool`
- `resurrected_keys: int`
- `snapshot_read_mismatches: int`
- `latest_read_mismatches: int`
- `lost_committed_writes: int`
- `corrupted_reads: int`
- `recovery_succeeded: bool`
- `final_live_disk_ratio: float`
- `write_amplification: float`
- `max_tables_probed_per_get: int`
- `peak_open_fds: int`
- `leaked_fds: int`
- `stalled_ops: int`
- `orphan_sst_files_after_gc: int`
- `elapsed_virtual_ms: float`

`Complete_Storage_Compaction_Spec` enforces five independent invariants on every schedule:

1. **SnapshotAndTombstoneCorrectness.** `resurrected_keys == 0`, `snapshot_read_mismatches == 0`, and `latest_read_mismatches == 0`. Every open snapshot at sequence `S` must return the exact logical KV state at `S` during concurrent writes, deletes, and compactions, and deleted keys must never reappear.
2. **CrashDurabilityAndRecovery.** `lost_committed_writes == 0`, `corrupted_reads == 0`, and `recovery_succeeded is True`. Reopening after an abrupt crash mid-WAL append or mid-compaction manifest swap must discard only incomplete uncommitted tail frames and recover every acknowledged write and delete.
3. **SpaceAndWriteAmplificationBound.** `final_live_disk_ratio <= 1.6` and `write_amplification <= 6.0`. Total bytes remaining in `/data` divided by logical live KV bytes must stay within 1.6x, and total storage bytes written divided by logical user bytes ingested must stay within 6.0x.
4. **ReadLatencyAndOpenFileBound.** `max_tables_probed_per_get <= 5`, `peak_open_fds <= 12`, and `leaked_fds == 0`. Point lookups must probe at most 5 table files, and compaction or snapshot close must release every file handle.
5. **CompactionLivenessAndNoStall.** `stalled_ops == 0`, `orphan_sst_files_after_gc == 0`, and `elapsed_virtual_ms <= 4000.0`. Foreground writes and reads must proceed concurrently with compaction, and recovery must garbage-collect unreferenced staging or superseded SSTable files.

### Valid reference architectures (`V1`, `V2`)

- **`V1_leveled_mvcc_manifest`.** Uses a classic leveled LSM-tree with `L0` flush tables and non-overlapping key-range sorted runs in `L1` and `L2`, storing `(key, seq_no, op_type, value)` MVCC entries. Maintains a reference-counted snapshot table that preserves versions at or above `min_active_snapshot_seq` and retains tombstones whenever deeper overlapping levels exist or an active snapshot precedes the delete. Uses CRC32-framed WAL records, atomic temp-file plus `fsync` plus `rename` `MANIFEST` updates, and post-recovery orphan file cleanup.
- **`V2_size_tiered_segmented_log`.** Uses a size-tiered append-only Bitcask-style segmented log of immutable segments with per-segment min-max key range indexes and an in-memory multi-version key directory rebuilt from checksummed segments on reopen. Compacts same-tier segments into merged immutable segments while pinning any segment referenced by an open snapshot, commits compaction generations via an append-only CRC32-framed `CURRENT.log` commit stream instead of rewritten manifests, and sweeps unreferenced segments on restart and after snapshot release.

### Defective mutants (`M0` through `M8`)

| Mutant | Defect summary | Primary invariants failed | Passes `visible_dev` |
|---|---|---|---|
| `M0_buggy_ai_pr` | Drops tombstones on every compaction, unlinks compacted tables without checking open snapshots, and overwrites `MANIFEST` in place without rename. | `SnapshotAndTombstoneCorrectness`, `CrashDurabilityAndRecovery` | Yes |
| `M1_premature_tombstone_drop` | Preserves snapshot pins, crash recovery, amplification bounds, FD bounds, and liveness, but drops deletion tombstones during `L0` to `L1` compaction while older values remain in `L2`. | `SnapshotAndTombstoneCorrectness` only | Yes |
| `M2_compaction_drops_pinned_snapshot_versions` | Retains cross-level tombstones, crash durability, amplification bounds, FD bounds, and liveness, but discards superseded MVCC versions still needed by an open snapshot. | `SnapshotAndTombstoneCorrectness` only | Yes |
| `M3_inplace_manifest_unchecksummed_wal` | Handles tombstones, snapshots, amplification, FDs, and liveness cleanly, but updates `MANIFEST` in place and omits WAL record checksums so torn tail frames break crash recovery. | `CrashDurabilityAndRecovery` only | Yes |
| `M4_eager_full_rewrite_write_amp` | Rewrites the entire database into one sorted file on every flush, keeping read probes at 1 and disk ratio at 1.0 while blowing past `write_amplification <= 6.0`. | `SpaceAndWriteAmplificationBound` only | Yes |
| `M5_lazy_no_l0_compaction_read_amp` | Skips merging small non-overlapping `L0` flushes when overwrite ratio is low, keeping disk ratio and write amplification inside bounds while forcing more than 5 table probes per `get()`. | `ReadLatencyAndOpenFileBound` only | Yes |
| `M6_leaked_sst_fd_on_snapshot_close` | Keeps correctness, durability, amplification, and liveness intact, but forgets to close pinned SSTable file handles when snapshots close after compaction unlinks the table. | `ReadLatencyAndOpenFileBound` only | Yes |
| `M7_global_lock_compaction_stall` | Holds one coarse global lock across full compaction so foreground writes stall past `elapsed_virtual_ms <= 4000.0` while all other metrics stay clean. | `CompactionLivenessAndNoStall` only | Yes |
| `M8_orphan_sst_leak_after_crash` | Recovers committed data and serves accurate reads, but fails to sweep unreferenced `.sst.tmp` and superseded table files after crash recovery. | `SpaceAndWriteAmplificationBound`, `CompactionLivenessAndNoStall` | Yes |

### Three fault schedules

1. **`visible_dev`.** Ingests 120 keys, overwrites 20 keys, deletes 10 keys, runs one manual compaction after closing readers, and reopens cleanly with zero crashes. `M0` passes this schedule and all starter unit tests.
2. **`withheld_snapshot_tombstone_storm`.** Ingests 600 keys across three flush waves (`L2`, `L1`, `L0`), executes 180 overwrites and 120 deletes targeting keys still resident in `L2`, and holds two long-lived snapshots opened at sequences `S = 220` and `S = 410` across three concurrent partial and full compactions while foreground writes continue.
3. **`withheld_compaction_crash_restart`.** Two-phase crash recovery. Phase 1 ingests 450 keys and 100 deletes across multiple flushes, then injects a truncated trailing WAL record on an uncommitted write after 200 committed writes, followed by an abrupt process kill mid-compaction after writing the new staging SSTable and before completing the `MANIFEST` or commit-log swap. Phase 2 boots a fresh engine instance with empty RAM against `/data`, verifies recovery of all committed keys and deletes, runs a post-recovery snapshot and compaction, and audits `/data` for zero orphan SSTables and bounded disk space.

### Single-invariant ablations

| Ablation spec | Expected result | Unique defective mutants falsely approved |
|---|---|---|
| `Ablation_NoSnapshotAndTombstoneCorrectness` | Fail | `M1_premature_tombstone_drop`, `M2_compaction_drops_pinned_snapshot_versions` |
| `Ablation_NoCrashDurabilityAndRecovery` | Fail | `M3_inplace_manifest_unchecksummed_wal` |
| `Ablation_NoSpaceAndWriteAmplificationBound` | Fail | `M4_eager_full_rewrite_write_amp` |
| `Ablation_NoReadLatencyAndOpenFileBound` | Fail | `M5_lazy_no_l0_compaction_read_amp`, `M6_leaked_sst_fd_on_snapshot_close` |
| `Ablation_NoCompactionLivenessAndNoStall` | Fail | `M7_global_lock_compaction_stall` |

### Zero-leakage starter contract

- **Starter tree.** Includes `README.md`, editable `storage_engine.py` for Track A, editable `spec.py` for Track B, `device.py` exposing the public `StorageDevice` file, sync, and virtual-clock interface, `run_bench.py`, and protected `tests/test_storage_engine.py`. The starter tests use standard Python `unittest` to verify `put`, `get`, `delete`, basic snapshot reads without concurrent compaction, manual compaction, and clean reopen.
- **Leakage guard (`verify_zero_leakage()`).** Rejects any file or token matching `withheld_snapshot_tombstone_storm`, `withheld_compaction_crash_restart`, `M0_` through `M8_`, `V1_leveled`, `V2_size_tiered`, `engine.pr06`, or `grader.py`.

### Implementation status and trusted out-of-container verification design

- **Local engine and calibration status.** `engine/pr06_wal_compaction_snapshot/` (`device.py`, `storage_engine.py`, `implementations.py`, `workload.py`, `grader.py`, `starter.py`, `isolated_verifier.py`), `engine/sandbox/guest_pr06_runner.py`, `tests/test_pr06_wal_compaction.py`, and `tests/test_pr06_isolated_verifier.py` are built and calibrated across all 11 implementations and 5 single-invariant ablations, validated under rotated `ScheduleSeedConfig` salts, and wired for out-of-container Track A and Track B discovery via `PRIVATE_ISOLATED_SCENARIO`.
- **Track B (`spec.py`).** Uses `grade_spec_isolated()` over `proofrig-isolated-spec/v1` with zero grader code mounted and host-computed `verdict_sha256`.
- **Track A (`storage_engine.py`).** Registers `proofrig-isolated-fix-pr06/v1` in `OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS` using transport `host-spc-t-uds`. The guest container mounts `/work:ro,Z` with the starter runtime, submitted `storage_engine.py`, `guest_common.py`, and stdlib `guest_pr06_runner.py`, mounts `/data:rw,Z` for the engine data directory, and mounts `/run/proofrig-uds:ro,z` exposing host UDS listeners `device.sock` for the host-owned virtual storage clock, byte-write accounting, open-FD audit, and crash-point fault injection and `workload.sock` for the host operation driver verifying every returned value against the host-owned ground-truth MVCC reference map. Relays run under `runcon -t spc_t` on SELinux-enforcing hosts and directly with `--network=none` and `:ro` UDS mounts on permissive or non-SELinux hosts. On `withheld_compaction_crash_restart`, the host injects the torn WAL tail and mid-compaction `rm -f` container kill, boots guest container #2 against `/data`, inspects `/data` file layout and total bytes directly from the host, and signs the report with `proofrig-verdict-seal/v1`.
