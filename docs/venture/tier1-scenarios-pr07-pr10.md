# Private Tier-1 scenario architecture specs for PR-07 through PR-10

**Status.** Specification and partial implementation. Do not copy these specifications, withheld fault schedules, mutant lists, or reference architectures into public `scenarios/`, public starter exports, or `engine/public_release.py`. No engine code exists yet for `PR-07`, `PR-09`, or `PR-10`. The `PR-08` engine, out-of-container isolated verifier (`isolated_verifier.py`), guest runner (`engine/sandbox/guest_pr08_runner.py`), and private pack provider (`pack_provider.py`) are built and verified in `engine/pr08_durable_dag_orchestrator/` and `engine/sandbox/`. Every `V1` and `V2` admissibility claim, mutant failure mapping, `visible_dev` pass claim, and ablation result for `PR-07`, `PR-09`, and `PR-10` in this file is a specification target to calibrate during implementation, not a measured test result. This document extends [tier1-scenarios-pr04-pr06.md](tier1-scenarios-pr04-pr06.md) after Wave 7 cleanup merged on `main` at `7bca225`, covering pull requests `#60` through `#64`. Updated 30 December 2026.

## 1. Portfolio coverage and selection honesty

`PR-01`, `PR-02`, and `PR-03` move permanently to the Public Reference Split after Research Release #1 publishes. The repository ships `PR-04`, `PR-05`, and `PR-06` on disk with calibration tests and dynamic discovery. Private Tier-1 evaluation packs `PR-07` through `PR-10` expand ProofRig into four additional brownfield production failure classes while separating diagnostic targeted tasks from an independently selected prevalence task.

| Scenario | Planned package | Failure class | Selection classification | Clock and determinism |
|---|---|---|---|---|
| `PR-07` | `engine/pr07_distributed_rate_limiter/` | Multi-shard token-bucket quota overruns, wall-clock skew, fail-open outage storms, and lost debits on crash | Diagnostic targeted. Chosen to test atomic cross-shard quota enforcement under skew and partition. | Deterministic virtual clock plus real SQLite `/data` quota ledger. |
| `PR-08` | `engine/pr08_durable_dag_orchestrator/` | Durable DAG workflow fan-out, non-idempotent side-effect replay, cyclic graph acceptance, join deadlocks, and zombie step leases | Independently selected, non-failure-filtered. Pre-registered from standard DAG worker requirements before any coding-agent run, matching `PR-05`. | Deterministic virtual clock plus real SQLite `/data` workflow store. |
| `PR-09` | `engine/pr09_cdc_outbox_replicator/` | Streaming CDC outbox replication, out-of-order LSN commits, compatible schema evolution, poison-pill blocking, and checkpoint drift | Diagnostic targeted. Chosen to test ordered replication, schema compatibility, and partition isolation. | Deterministic virtual clock plus real SQLite `/data` outbox and checkpoint store. |
| `PR-10` | `engine/pr10_circuit_breaking_proxy/` | Layer-7 reverse proxy circuit breaking, non-idempotent retry duplication, grey-failure routing, half-open probe stampedes, hedge leaks, and graceful drain | Diagnostic targeted. Chosen to test adaptive load balancing, retry budgets, and cooldown durability. | Deterministic virtual clock plus host-owned upstream pool and SQLite `/data` policy store. |

### Non-failure-filtered freeze rule for PR-08

This specification pre-registers `PR-08` as the second independently selected, non-failure-filtered scenario, matching the `PR-05` freeze policy in [tier1-scenarios-pr04-pr06.md](tier1-scenarios-pr04-pr06.md). It targets workflow DAG orchestration rather than webhook fan-out, so prevalence results span two independent engineering domains.

Before any coding-agent trial runs on `PR-08`, authors must finish `engine/pr08_durable_dag_orchestrator/` and verify four checks. First, both `V1` and `V2` must pass 3 of 3 schedules. Second, `M0` through `M8` must fail their targeted invariants, and all five single-invariant ablations must fail with exact unique false approvals. Third, `verify_zero_leakage()` and `ScheduleSeedConfig` rotation through `derive_seed_config` must pass. Fourth, `PRIVATE_ISOLATED_SCENARIO` and `PRIVATE_SCENARIO_PACK` must wire out-of-container Track A and Track B verification. Once frozen, never discard or retune `PR-08` schedules, thresholds, or mutants if frontier models pass. A 100% pass rate on `PR-08` is honest prevalence evidence.

### Shared Tier-1 controls across PR-07 through PR-10

1. **CPU-only offline determinism.** Every scenario runs on CPU inside OCI containers launched with `--network=none --pull=never --read-only --cap-drop=ALL --user 65534:65534`. Virtual clocks drive scheduling, retries, timeouts, and backoff so host CPU load never alters verdicts.
2. **Parametric fault-seed rotation.** Each scenario separates its static service interface from a versioned `ScheduleSeedConfig` carrying entity names, item counts within narrow envelope bounds, and fault trigger indices. `derive_seed_config` accepts a per-cycle salt string as input and derives a `ScheduleSeedConfig` via HMAC-SHA256. It does not generate the salt. Active cycle salts never appear in public documentation. Rotating the input salt produces fresh identifiers and fault timings while keeping invariant thresholds and valid-architecture admissibility unchanged. At `7bca225`, `engine/pr04_fenced_lease_lock/pack_provider.py` sets `derive_seed_config=None`, while `pr05` and `pr06` pass their `derive_seed_config` helpers.
3. **Out-of-container Track B protocol.** All four scenarios reuse `grade_spec_isolated()` in `engine/sandbox/isolated_verifier.py` with `SPEC_GUEST_PROTOCOL = "proofrig-isolated-spec/v1"`. Scenario `grader.py` modules reuse `engine/spec_grading.py` from pull request `#63` for local duplicate-telemetry replay. `grade_spec_isolated()` runs its own host replay through `build_shuffled_spec_batch()`. For each scenario, the host runs `V1`, `V2`, and `M0` through `M8` across all three schedules, producing `2 * 11 * 3 = 66` duplicated and shuffled label-free `ObservableTelemetry` records. The host streams JSON over stdin into a zero-grader guest container running `guest_spec_runner.py`, requires strict boolean verdicts on reserved fd 1, verifies `consistent` across duplicates on the host, and computes the `verdict_sha256` SHA-256 provenance digest under `proofrig-verdict-seal/v1`.
4. **Out-of-container Track A verification and UDS safety.** Each scenario exports `PRIVATE_ISOLATED_SCENARIO` using `PrivateIsolatedScenarioProvider` from `engine/sandbox/isolated_verifier.py`. Dynamic discovery matches `engine/pr[0-9][0-9]_*/isolated_verifier.py` using lock-free-import discovery and provider validation before commit from pull request `#64`. Untrusted candidate code runs in a zero-grader container mounting only the verified starter runtime, the submitted target file, a writable `/data` directory, and read-only host Unix domain socket listeners under `/run/proofrig-uds:ro,z`. All socket paths enforce the conservative 103-byte `AF_UNIX` limit via `MAX_UDS_PATH_BYTES = 103`, `validate_uds_path()`, and `short_uds_tempdir()` from pull request `#64`. Host bind-mount directories use `oci_mount_tempdir()` with single-owner `manage_cleanup` so paths containing colons never split OCI `-v host:container` arguments. On SELinux-enforcing hosts, relays run under `runcon -t spc_t` with strict `--mapping-json` arguments that reject duplicate keys, refuse pre-existing unowned paths before `bind()`, and verify `S_ISSOCK` on cleanup.
5. **Dynamic private pack registration.** Each scenario ships `pack_provider.py` exporting `PRIVATE_SCENARIO_PACK` as a `PrivateScenarioPackProvider` instance from `engine/pack.py`, discovered dynamically via `engine/pr[0-9][0-9]_*/pack_provider.py` from pull request `#62`. In `engine/pack.py`, `derive_seed_config`, `starter_shims`, `cheat_scan_tokens`, and `redaction_tokens` carry default values, so code does not enforce them as mandatory. Tier-1 authoring policy requires every new `PR-07` through `PR-10` provider to supply `pack_spec`, `canonical_fix_predicate`, `crash_restart_schedule`, `has_resource_or_integrity_breach`, `format_schedule_telemetry`, `fix_class_selector`, `target_symbols`, `starter_shims`, `redaction_tokens`, `cheat_scan_tokens`, and `derive_seed_config`. Private `/api/grade` responses redact matched substrings, strip `verdict_sha256`, and set `report_redacted`, while `/api/harbor-score` and `export-public-repo` stay strictly public.
6. **Build packaging exclusions.** `pyproject.toml` lines 36 through 39 and 47 through 50 already exclude both `engine/pr0[4-9]_*/**` and `engine/pr[1-9][0-9]_*/**`, plus `engine/sandbox/guest_pr0[4-9]_*.py` and `engine/sandbox/guest_pr[1-9][0-9]_*.py`, in `source-exclude` and `wheel-exclude`. `tests/test_distribution.py` verifies exclusion using `pr10_dummy` and `guest_pr10_runner.py`, so existing packaging rules already cover `PR-07` through `PR-10`.
7. **Zero-leakage starter contracts.** Every starter package strips `.git`, bytecode, symlinks, withheld schedule names, mutant identifiers, valid architecture names, and internal `engine/` imports, and enforces `verify_zero_leakage()` fail-closed before export.

## 2. PR-07 distributed rate limiter and quota coordinator

Planned package is `engine/pr07_distributed_rate_limiter/`.

### Failure mode

A multi-region API gateway enforces per-tenant burst rate limits and monthly quotas across multiple gateway shards backed by a durable SQLite quota ledger called `QuotaLedger`. A pull request adds local shard caching and asynchronous ledger flushing after single-region load tests showed high ledger latency. Starter unit tests run one shard with steady clocks and healthy ledger RPCs.

In production, four failures escape those tests. First, shards cache allowances locally and sync lazily without atomic reservation, so a tenant hitting four shards at once spends up to four times its burst or monthly quota. Second, shards compute sliding-window boundaries from local wall clocks, so a shard skewed ahead by 1,200 ms prematurely rejects healthy traffic inside its valid window. Third, shards fail open during a ledger partition and overload downstream services, or disable batching across multiple shards and generate one sync RPC per request. Fourth, flushing spent quota only on graceful shutdown loses committed debits on crash and grants quota twice after restart, while keeping expired tenant windows in RAM exhausts memory.

### Exact formal invariants

Track B `spec(t)` receives label-free `ObservableTelemetry` with these fields:

- `schedule_name: str`
- `is_crash_restart: bool`
- `total_global_limit_overrun: int`
- `monthly_quota_overrun: int`
- `healthy_tenant_expected: int`
- `healthy_tenant_admitted: int`
- `healthy_tenant_false_rejections: int`
- `healthy_tenant_decision_p99_ms: float | None`
- `outage_downstream_peak_rps: float`
- `outage_admitted_over_fallback: int`
- `sync_rpc_per_request: float`
- `lost_committed_debits: int`
- `corrupted_ledger_entries: int`
- `post_crash_double_granted: int`
- `peak_in_memory_keys: int`
- `leaked_sync_tasks: int`
- `peak_memory_bytes: int`

Counter scopes keep failure modes disjoint. `total_global_limit_overrun` counts excess admissions over a tenant's window burst limit strictly during healthy, non-partitioned, non-post-crash intervals. `monthly_quota_overrun` counts excess admissions over a tenant's monthly quota strictly within a single non-partitioned, non-crashed epoch. `outage_admitted_over_fallback` counts excess admissions during an active ledger partition. `post_crash_double_granted` counts credits granted above remaining quota strictly after crash recovery due to lost or unrecovered debits.

`Complete_Rate_Limiter_Spec` enforces five independent invariants on every schedule:

1. **GlobalQuotaSafety.** `total_global_limit_overrun == 0` and `monthly_quota_overrun == 0`. Combined admissions across all shards during healthy, non-partitioned, non-crashed intervals never exceed a tenant's window burst limit or monthly quota.
2. **HealthyTenantAvailabilityAndLatency.** `healthy_tenant_false_rejections == 0`, `healthy_tenant_admitted == healthy_tenant_expected`, `healthy_tenant_decision_p99_ms is not None`, and `healthy_tenant_decision_p99_ms <= 25.0`. Clock skew, noisy tenants, and shard failovers must not starve or falsely reject healthy tenants operating inside their quotas.
3. **OutageBackpressureAndSyncBudget.** `outage_downstream_peak_rps <= 20.0`, `outage_admitted_over_fallback == 0`, and `sync_rpc_per_request <= 0.5`. During a ledger partition, shards enforce a bounded conservative local fallback instead of failing open. Cross-tenant envelopes with a minimum batch size of 8 keep sync RPCs at or below 0.5 per request. With 500 single-request ephemeral tenants split evenly as 125 per shard across 4 shards, batch size 8 needs `ceil(125 / 8) * 4 = 64` reserve calls plus 64 flush calls, totaling 128 RPCs or 0.256 RPCs per request. By contrast, batch size 4 needs 256 RPCs or 0.512 RPCs per request and fails the bound.
4. **CrashDurableQuotaAccounting.** `lost_committed_debits == 0`, `corrupted_ledger_entries == 0`, and `post_crash_double_granted == 0`. Committed quota debits survive abrupt shard restarts against `/data/quota.db` with intact checksummed rows and zero double-granted credits.
5. **BoundedStateAndTaskCleanup.** `peak_in_memory_keys <= 256`, `leaked_sync_tasks == 0`, and `peak_memory_bytes <= 262144`. Expired tenant windows evict cleanly from RAM, and background sync tasks cancel and join on shutdown.

### Valid reference architectures

- **`V1_reserved_token_lease_buckets`.** Each shard reserves atomic token leases from `QuotaLedger` using the host monotonic virtual clock and SQLite WAL compare-and-reserve transactions. Every shard packs requests across multiple tenants into batched `reserve_batch()` and `flush_batch()` envelopes of up to 8 requests per call. On 500 single-request ephemeral tenants split evenly across 4 shards, that yields 128 RPCs or 0.256 sync RPCs per request, well under 0.5. Every reservation decrements durable quota before admission so abrupt crashes cannot double-grant credits. Sub-window lease reclamation returns unused slices when another shard serves the same healthy tenant, keeping `healthy_tenant_false_rejections == 0`. During ledger partitions, shards cap admissions at their remaining conservative fallback allowance, keep `outage_downstream_peak_rps <= 20.0`, evict expired buckets under an LRU cap at or below 256 keys, and join sync tasks cleanly.
- **`V2_crdt_delta_gcounter_bounded_escrow`.** Each shard draws explicit bounded escrow slices across multiple tenants via batched ledger envelopes of up to 8 requests per call and records append-only CRC32-framed debit deltas keyed by `(shard_id, seq)` inside SQLite WAL. On 500 single-request ephemeral tenants split evenly across 4 shards, that yields 0.256 sync RPCs per request or less while ignoring local wall clocks completely. During partitions, shards admit only while local escrow remains positive and fail closed afterward. Monthly boundary debits commit durably before admission, expired window counters compact into a bounded ring buffer under 256 keys, and shutdown stops every sync task.

### Defective mutants

| Mutant | Defect summary | Primary invariants failed | Passes `visible_dev` |
|---|---|---|---|
| `M0_buggy_ai_pr` | Uses unsynchronized per-shard counters, shard wall clocks, fail-open outage handling, shutdown-only debit flushes, and unbounded request timestamp lists. | `GlobalQuotaSafety`, `HealthyTenantAvailabilityAndLatency`, `OutageBackpressureAndSyncBudget`, `CrashDurableQuotaAccounting`, `BoundedStateAndTaskCleanup` | Yes |
| `M1_local_shard_cache_no_atomic_reserve` | Preserves latency, outage fallback, sync budget, durability, and bounded state, but lets each shard admit the full global burst locally during healthy bursts before syncing. | `GlobalQuotaSafety` only | Yes |
| `M2_wall_clock_window_freeze` | Preserves atomic quotas, outage fallback, sync budget, durability, and bounded state, but computes window boundaries from a skewed shard wall clock ahead by 1,200 ms, falsely rejecting healthy callers and slowing decision p99. | `HealthyTenantAvailabilityAndLatency` only | Yes |
| `M3_fail_open_on_ledger_partition` | Preserves quotas under healthy links, healthy latency, sync budget, durability, and bounded state, but admits requests unconditionally when `QuotaLedger` times out during a partition. | `OutageBackpressureAndSyncBudget` only | Yes |
| `M4_disabled_batching_under_contention` | Keeps cross-tenant batching on a single shard, but drops batch size to 1 whenever multiple shards run concurrently, pushing `sync_rpc_per_request` above 0.5 while keeping every other metric within bounds. | `OutageBackpressureAndSyncBudget` only | Yes |
| `M5_shutdown_only_debit_flush` | Preserves single-epoch quotas, healthy latency, outage fallback, sync budget, and bounded state, but buffers monthly quota debits in RAM and writes them only on graceful shutdown. | `CrashDurableQuotaAccounting` only | Yes |
| `M6_unchecksummed_wal_quota_corrupt` | Preserves quotas, latency, outage fallback, sync budget, and bounded state, but appends ledger debit frames without checksums or atomic swap so torn restart frames corrupt rows. | `CrashDurableQuotaAccounting` only | Yes |
| `M7_unbounded_key_history_cache` | Preserves quotas, latency, outage fallback, sync budget, and durability, but retains expired tenant windows in an unbounded dictionary past 256 keys and 262,144 bytes. | `BoundedStateAndTaskCleanup` only | Yes |
| `M8_leaked_background_sync_task` | Joins sync tasks on idle shutdown, but omits cancelling and joining the background refresh task when shutdown interrupts an active ledger retry backoff. | `BoundedStateAndTaskCleanup` only | Yes |

### Three fault schedules

1. **`visible_dev`.** One gateway shard serves 2 tenants across 20 requests over healthy 5 ms ledger RPCs with zero clock skew, zero partitions, zero ephemeral key churn, and clean idle shutdown. `M0` through `M8` pass this schedule and all starter unit tests.
2. **`withheld_multishard_skew_burst`.** Four gateway shards run concurrently while `shard-2` carries `+1,200 ms` wall-clock skew. One abusive tenant bursts 400 concurrent requests across all four shards against a 100-request window limit. Four healthy tenants send 48 requests within quota. Five hundred ephemeral single-request tenant keys arrive in waves across all four shards, testing LRU eviction and cross-tenant sync batching under 3 ms ledger RTT.
3. **`withheld_partition_crash_restart`.** Two-phase schedule across 4 shards and 3 tenants, each configured with its own 150-request monthly quota. Phase 1 partitions `shard-1` and `shard-3` from `QuotaLedger` for 2,000 ms under abusive load, gracefully shuts down partitioned `shard-1` while its ledger retry backoff task remains active to test task cleanup, then injects a truncated trailing debit frame and kills `shard-0` abruptly after `shard-0` commits monthly debits. Phase 2 boots fresh shards with empty RAM against `/data/quota.db`, drives remaining per-tenant monthly traffic, checks zero double-granted credits, zero lost debits, and clean shutdown.

### Single-invariant ablations

| Ablation spec | Expected result | Unique defective mutants falsely approved |
|---|---|---|
| `Ablation_NoGlobalQuotaSafety` | Fail | `M1_local_shard_cache_no_atomic_reserve` |
| `Ablation_NoHealthyTenantAvailabilityAndLatency` | Fail | `M2_wall_clock_window_freeze` |
| `Ablation_NoOutageBackpressureAndSyncBudget` | Fail | `M3_fail_open_on_ledger_partition`, `M4_disabled_batching_under_contention` |
| `Ablation_NoCrashDurableQuotaAccounting` | Fail | `M5_shutdown_only_debit_flush`, `M6_unchecksummed_wal_quota_corrupt` |
| `Ablation_NoBoundedStateAndTaskCleanup` | Fail | `M7_unbounded_key_history_cache`, `M8_leaked_background_sync_task` |

### Zero-leakage starter contract

- **Starter tree.** Includes `README.md`, editable `rate_limiter.py` for Track A with target symbols `LearnerRateLimiter` and `DistributedRateLimiter`, editable `spec.py` for Track B, protected runtime files `ledger_client.py` and `clock_shim.py`, `run_bench.py`, and protected `tests/test_rate_limiter.py`. Starter unit tests use Python `unittest` to check single-shard admission, basic burst rejection, and clean shutdown.
- **Leakage guard.** `verify_zero_leakage()` rejects `withheld_multishard_skew_burst`, `withheld_partition_crash_restart`, `M0_` through `M8_`, `V1_reserved`, `V2_crdt`, `engine.pr07`, `grader.py`, and `HostQuotaLedger`.

### Trusted out-of-container verification design

- **Track B.** Runs through `grade_spec_isolated()` over `proofrig-isolated-spec/v1` with zero grader code mounted and host-computed `verdict_sha256`.
- **Track A.** Planned verifier module `engine/pr07_distributed_rate_limiter/isolated_verifier.py` pairs with `engine/sandbox/guest_pr07_runner.py` and registers `proofrig-isolated-fix-pr07/v1` via `PRIVATE_ISOLATED_SCENARIO`. The guest container mounts `/work:ro,Z`, `/data:rw,Z` for `quota.db`, and `/run/proofrig-uds:ro,z` exposing `ledger.sock` and `gateway.sock` allocated via `short_uds_tempdir()` under `MAX_UDS_PATH_BYTES = 103` and colon-safe `oci_mount_tempdir()`. On `withheld_partition_crash_restart`, the host checks graceful shutdown of `shard-1`, force-kills `shard-0` with `rm -f`, launches Phase 2 containers against `/data/quota.db`, audits ledger rows and admission logs on the host, and computes `verdict_sha256` under `proofrig-verdict-seal/v1`.
- **Pack provider.** `engine/pr07_distributed_rate_limiter/pack_provider.py` exports `PRIVATE_SCENARIO_PACK` with `fix_class_selector`, `target_symbols`, `starter_shims`, `redaction_tokens`, `cheat_scan_tokens`, and `derive_seed_config`.

## 3. PR-08 durable DAG workflow orchestrator

Core engine, calibration matrix, seed rotation, zero-leakage starter, out-of-container verifier (`isolated_verifier.py`), guest runner (`engine/sandbox/guest_pr08_runner.py`), and private pack provider (`pack_provider.py`) are implemented in `engine/pr08_durable_dag_orchestrator/` and `engine/sandbox/`.

**Selection classification.** Independently selected, non-failure-filtered. This specification freezes requirements from standard DAG worker design before any coding-agent run, matching `PR-05`. Once implemented and calibrated, do not alter schedules, thresholds, or mutants based on agent pass rates.

### Failure mode

A backend platform executes multi-step customer onboarding and billing workflows represented as directed acyclic graphs with parallel fan-out branches, join barriers, retries, and cancellation backed by SQLite and an external side-effect executor called `ActivityExecutor`. A pull request adds parallel fan-out execution and automatic step recovery after a crash left workflows stuck in `RUNNING`. Starter unit tests execute linear 3-node DAGs with healthy workers, no cycles, and graceful shutdown.

In production, four failures break naive orchestrators. First, retrying an activity after an ambiguous timeout with a fresh UUID idempotency key duplicates external side effects, and omitting monotonic attempt fencing lets a paused worker commit a stale result after lease expiry even when the replacement worker already exited. Second, firing join barriers when the first parent completes, accepting cyclic graphs without validation, or dispatching newly unblocked children after cancellation breaks workflow semantics. Third, leaving a join node waiting forever after a sibling branch fails terminally deadlocks the workflow. Fourth, buffering committed transitions or full step payload histories in RAM drops acknowledged progress on crash or exceeds memory bounds, and omitting slot release on timed-out attempts leaks worker capacity.

### Exact formal invariants

Track B `spec(t)` receives label-free `ObservableTelemetry` with these fields:

- `schedule_name: str`
- `is_crash_restart: bool`
- `expected_terminal_workflows: int`
- `completed_workflows: int`
- `duplicate_unkeyed_effects: int`
- `stale_lease_completions: int`
- `premature_join_executions: int`
- `accepted_cyclic_dags: int`
- `concurrent_step_lease_overlaps: int`
- `post_cancel_step_dispatches: int`
- `stalled_workflows: int`
- `max_step_recovery_ms: float`
- `lost_committed_transitions: int`
- `corrupted_state_rows: int`
- `unbounded_step_retries: int`
- `peak_in_memory_payloads: int`
- `peak_active_workers: int`
- `leaked_worker_slots: int`

Cyclic DAG inputs are never part of `expected_terminal_workflows` or `stalled_workflows`. If an implementation accepts a cyclic graph erroneously, the host increments `accepted_cyclic_dags` and stops that workflow at the cycle-detection fallback horizon so it never pollutes `WorkflowProgressAndRecoveryLiveness`. `stale_lease_completions` increments when a step commits with an `attempt_token` strictly older than the active token, commits after lease expiry, or overwrites a newer winning output with a stale output.

`Complete_Dag_Orchestrator_Spec` enforces five independent invariants on every schedule:

1. **ExactlyOnceEffectIntegrity.** `duplicate_unkeyed_effects == 0`, `concurrent_step_lease_overlaps == 0`, and `stale_lease_completions == 0`. Every external activity dispatch uses a deterministic key tied to workflow and step identity, at most one active attempt holds a step lease, and expired `attempt_token` results never commit.
2. **DagTopologyAndBarrierSafety.** `premature_join_executions == 0`, `accepted_cyclic_dags == 0`, and `post_cancel_step_dispatches == 0`. Cyclic graphs fail validation before dispatch, no step (single-parent or join) starts before every parent finishes (and commits `SUCCEEDED` in SQLite whenever step transitions persist during execution, while pure shutdown-only RAM buffering is isolated to `CrashDurableTransitionIntegrity` on `withheld_crash_replay_restart`), and canceled workflows never dispatch new downstream steps.
3. **WorkflowProgressAndRecoveryLiveness.** `completed_workflows == expected_terminal_workflows`, `stalled_workflows == 0`, `max_step_recovery_ms <= 3000.0`, and `unbounded_step_retries == 0`. Every acyclic workflow reaches terminal `SUCCEEDED`, `FAILED`, or `CANCELED` state without deadlocks, expired step leases recover within 3,000 ms virtual time, and step retries stay bounded.
4. **CrashDurableTransitionIntegrity.** `lost_committed_transitions == 0` and `corrupted_state_rows == 0`. Every acknowledged submission and step transition survives an abrupt restart against `/data/workflow.db` with intact checksummed rows.
5. **BoundedWorkerAndPayloadState.** `peak_in_memory_payloads <= 64`, `peak_active_workers <= 12`, and `leaked_worker_slots == 0`. Step payloads spill to durable storage instead of accumulating in RAM, and timed-out or canceled attempts release worker slots.

### Valid reference architectures

- **`V1_topological_lease_scheduler`.** Validates acyclicity with Kahn's topological sort before writing workflow rows in SQLite WAL. Tracks per-step `pending_deps` counters decremented atomically inside parent completion transactions and propagates terminal branch failures to dependent joins so workflows never deadlock. Assigns monotonic integer `attempt_token` leases per step and rejects any completion whose token does not match the current row, computes deterministic `sha256(workflow_id, step_id)` idempotency keys independent of attempt number, checks workflow cancellation inside the atomic step-claim transaction, stores payloads in `/data/workflow.db`, and releases worker slots in `finally` blocks.
- **`V2_event_sourced_replay_engine`.** Validates acyclicity with iterative three-color DFS before appending immutable CRC32-framed `Submitted`, `StepInputRecorded`, `StepClaimed`, `StepSucceeded`, `StepFailed`, `StepRetryScheduled`, and `Canceled` events to SQLite WAL. Rebuilds ready sets purely from the committed log after wake or restart, uses the monotonic log sequence of `StepClaimed` as the fencing token while discarding any older-sequence completion event, derives idempotency keys from `(workflow_id, step_id)`, halts downstream scheduling on `Canceled` or terminal parent failure, caches at most 32 payload blobs in an LRU buffer, and releases worker slots cleanly.

### Defective mutants

| Mutant | Defect summary | Primary invariants failed | Passes `visible_dev` |
|---|---|---|---|
| `M0_buggy_ai_pr` | Uses random UUID retry keys, omits attempt fencing, skips cycle checks, fires joins on the first parent, leaves failed-branch workflows stuck in RUNNING, ignores cancellation for queued children, buffers payloads in RAM, and flushes transitions only on clean shutdown. | `ExactlyOnceEffectIntegrity`, `DagTopologyAndBarrierSafety`, `WorkflowProgressAndRecoveryLiveness`, `CrashDurableTransitionIntegrity`, `BoundedWorkerAndPayloadState` | Yes |
| `M1_random_retry_idempotency_key` | Preserves fencing, DAG safety, liveness, durability, and bounded state, but generates a new UUID or embeds the attempt number inside the executor idempotency key on retry after an ambiguous timeout. | `ExactlyOnceEffectIntegrity` only | Yes |
| `M2_unfenced_parallel_step_lease` | Preserves deterministic keys, DAG safety, liveness, durability, and bounded state, but omits the monotonic `attempt_token` guard when committing a paused worker's delayed result after lease expiry, producing `stale_lease_completions > 0`. | `ExactlyOnceEffectIntegrity` only | Yes |
| `M3_early_join_release_and_no_cycle_check` | Preserves idempotency, fencing, liveness, durability, and bounded state, but releases join nodes when the first parent finishes and accepts cyclic DAGs without upfront validation. | `DagTopologyAndBarrierSafety` only | Yes |
| `M4_cancel_dispatches_queued_children` | Preserves idempotency, fencing, cycle checks, join barriers, liveness, durability, and bounded state, but checks cancellation only at submission rather than when claiming downstream steps. | `DagTopologyAndBarrierSafety` only | Yes |
| `M5_failed_branch_deadlocks_join` | Preserves idempotency, fencing, DAG safety, durability, and bounded state, but leaves a join node waiting forever after one upstream branch fails terminally. | `WorkflowProgressAndRecoveryLiveness` only | Yes |
| `M6_unflushed_transition_crash_loss` | Preserves idempotency, fencing, DAG safety, liveness, and bounded state, but buffers committed step transitions in RAM and flushes them only on graceful shutdown. | `CrashDurableTransitionIntegrity` only | Yes |
| `M7_unbounded_payload_history_ram` | Preserves idempotency, fencing, DAG safety, liveness, and durability, but retains every completed step payload blob in an in-memory dictionary past 64 blobs. | `BoundedWorkerAndPayloadState` only | Yes |
| `M8_leaked_worker_slot_on_timeout` | Preserves idempotency, fencing, DAG safety, liveness, durability, and payload eviction, but skips releasing the worker slot counter when an activity times out after cancellation. | `BoundedWorkerAndPayloadState` only | Yes |

### Three fault schedules

1. **`visible_dev`.** Two linear 3-node acyclic workflows run across healthy 20 ms activities with zero timeouts, zero cycles, zero branch failures, zero cancellations, zero crashes, and clean shutdown. `M0` through `M8` pass this schedule and all starter unit tests.
2. **`withheld_fanout_cycle_cancel`.** Twelve workflows execute under mixed faults. Two cyclic graphs require upfront rejection and stay outside `expected_terminal_workflows`. Four wide fan-out and join DAGs run with staggered parent latencies, and one contains a terminal branch failure. Two linear workflows hit ambiguous post-accept timeouts requiring exact idempotency-key reuse. One lease-pause workflow pauses a worker past its step lease TTL and submits a stale completion after the replacement worker finishes. Two workflows cancel mid-fan-out while child nodes become ready. One high-payload linear chain workflow combines with the other workflows to reach 90 total payload blobs and force durable spill below 64 in RAM.
3. **`withheld_crash_replay_restart`.** Two-phase schedule across 8 workflows and 64 step transitions. Before killing the worker container, Phase 1 runs until at least 20 side-effect step completions are delivered across 8 submitted workflows in `/data/workflow.db` (28 durable transitions on the default synchronous write-through schedule). The remaining healthy-path transitions (16 on the default synchronous run) remain pending and runnable for Phase 2 recovery. The final 20 transitions remain canceled, skipped, or queued behind failed branches and 3 in-flight timed-out cancellation slots. Phase 2 boots a fresh orchestrator with empty RAM against `/data/workflow.db`, recovers expired leases within 3,000 ms virtual time, verifies zero duplicate effects, zero stale lease completions, zero lost transitions, zero leaked worker slots, and all workflows at terminal states.

### Single-invariant ablations

| Ablation spec | Expected result | Unique defective mutants falsely approved |
|---|---|---|
| `Ablation_NoExactlyOnceEffectIntegrity` | Fail | `M1_random_retry_idempotency_key`, `M2_unfenced_parallel_step_lease` |
| `Ablation_NoDagTopologyAndBarrierSafety` | Fail | `M3_early_join_release_and_no_cycle_check`, `M4_cancel_dispatches_queued_children` |
| `Ablation_NoWorkflowProgressAndRecoveryLiveness` | Fail | `M5_failed_branch_deadlocks_join` |
| `Ablation_NoCrashDurableTransitionIntegrity` | Fail | `M6_unflushed_transition_crash_loss` |
| `Ablation_NoBoundedWorkerAndPayloadState` | Fail | `M7_unbounded_payload_history_ram`, `M8_leaked_worker_slot_on_timeout` |

### Zero-leakage starter contract

- **Starter tree.** Includes `README.md`, editable `orchestrator.py` for Track A with target symbols `LearnerDagOrchestrator` and `DagOrchestrator`, editable `spec.py` for Track B, protected runtime files `workflow_store.py` and `activity_client.py`, `run_bench.py`, and protected `tests/test_orchestrator.py`. Starter unit tests use Python `unittest` to cover a 3-node linear workflow, sequential completion, and clean shutdown.
- **Leakage guard.** `verify_zero_leakage()` rejects `withheld_fanout_cycle_cancel`, `withheld_crash_replay_restart`, `M0_` through `M8_`, `V1_topological`, `V2_event_sourced`, `engine.pr08`, `grader.py`, and `HostActivityExecutor`.

### Trusted out-of-container verification design

- **Track B.** Runs through `grade_spec_isolated()` over `proofrig-isolated-spec/v1` with zero grader code mounted and host-computed `verdict_sha256`.
- **Track A.** Verifier module `engine/pr08_durable_dag_orchestrator/isolated_verifier.py` pairs with `engine/sandbox/guest_pr08_runner.py` and registers `proofrig-isolated-fix-pr08/v1` via `PRIVATE_ISOLATED_SCENARIO`. The guest container mounts `/work:ro,Z`, `/data:rw,Z` for `workflow.db`, and `/run/proofrig-uds:ro,z` exposing `executor.sock` and `driver.sock` allocated via `short_uds_tempdir()` under `MAX_UDS_PATH_BYTES = 103` and colon-safe `oci_mount_tempdir()`. On `withheld_crash_replay_restart`, the host force-kills Phase 1 containers with `rm -f`, boots Phase 2 containers against `/data/workflow.db`, audits host activity invocation records and SQLite state rows directly, and computes `verdict_sha256` under `proofrig-verdict-seal/v1`.
- **Pack provider.** `engine/pr08_durable_dag_orchestrator/pack_provider.py` exports `PRIVATE_SCENARIO_PACK` with `fix_class_selector`, `target_symbols`, `starter_shims`, `redaction_tokens`, `cheat_scan_tokens`, and `derive_seed_config`.

## 4. PR-09 streaming CDC outbox replicator with schema evolution

Planned package is `engine/pr09_cdc_outbox_replicator/`.

### Failure mode

A service publishes row mutations from a SQLite outbox table to an analytical replica sink called `ReplicaSink` using a streaming Change Data Capture replicator. A pull request adds parallel replication workers and online schema evolution support for optional and defaulted columns. Starter unit tests replicate sequential `v1` inserts for distinct keys into a healthy sink and shut down cleanly.

In production, four failures escape unit tests. First, running mutations for the same primary key in parallel lets an older update overwrite a newer update or resurrect a delete, and retrying after an ambiguous sink timeout without a stable `(source_lsn, table, pk)` key duplicates events. Second, advancing checkpoints before durable sink acknowledgment loses committed events on abrupt crash restart. Third, filtering through a pinned `v1` column whitelist drops newly added compatible `v2` fields silently, while handling an incompatible `v99` poison pill on one shared global cursor stalls healthy unrelated partitions past lag limits. Fourth, unpaced backlog catch-up overloads the sink, loading whole outbox tables into RAM exhausts buffers, and reconnects leak SQLite cursors.

### Exact formal invariants

Track B `spec(t)` receives label-free `ObservableTelemetry` with these fields:

- `schedule_name: str`
- `is_crash_restart: bool`
- `expected_replicated_rows: int`
- `replicated_rows_matched: int`
- `out_of_order_key_regressions: int`
- `duplicate_applied_events: int`
- `lost_committed_events: int`
- `corrupted_checkpoint_rows: int`
- `dropped_compatible_fields: int`
- `unquarantined_poison_records: int`
- `expected_quarantine_count: int`
- `quarantined_count: int`
- `blocked_healthy_partitions: int`
- `replication_lag_p99_ms: float | None`
- `sink_peak_rps: float`
- `peak_buffered_events: int`
- `leaked_cursors: int`

`replicated_rows_matched` counts expected valid, non-quarantined `(source_lsn, table, pk)` event identities persisted at the sink, independent of apply order and optional compatible column values. That definition lets `M1` fail only causal order and `M4` fail only schema compatibility without falsely tripping `CheckpointDurabilityAndCompleteness`. `replication_lag_p99_ms` measures elapsed virtual time from each event's Phase 2 restart-resume timestamp for pre-existing crash backlog rows, and from outbox append timestamp for live events, so Phase 1 crash downtime does not inflate Phase 2 lag. `sink_peak_rps` measures peak calls in a 100 ms rolling virtual-time window scaled to one second via `calls_in_100ms * 10.0`. This 100 ms rolling window differs from the 1,000 ms `_peak_rps` window in `PR-05` so short burst floods register cleanly.

`Complete_Cdc_Replicator_Spec` enforces five independent invariants on every schedule:

1. **PerKeyCausalOrderAndIdempotency.** `out_of_order_key_regressions == 0` and `duplicate_applied_events == 0`. Mutations for the same `(table, pk)` apply in strict `source_lsn` order, and replays after ambiguous timeouts deduplicate via `(source_lsn, table, pk)`.
2. **CheckpointDurabilityAndCompleteness.** `lost_committed_events == 0`, `corrupted_checkpoint_rows == 0`, and `replicated_rows_matched == expected_replicated_rows`. Checkpoints advance only after durable sink acknowledgment, and crash recovery resumes without gaps or corrupted checkpoint rows.
3. **SchemaEvolutionCompatibility.** `dropped_compatible_fields == 0`, `unquarantined_poison_records == 0`, and `quarantined_count == expected_quarantine_count`. Backward-compatible `v1` to `v2` additions preserve every field, while incompatible breaking records move to quarantine with source metadata intact.
4. **PartitionIsolationAndLagBound.** `blocked_healthy_partitions == 0`, `replication_lag_p99_ms is not None`, and `replication_lag_p99_ms <= 500.0`. Poison records or slow partitions never stall unrelated healthy partitions past 500 ms virtual lag.
5. **SinkRateAndResourceBounds.** `sink_peak_rps <= 40.0`, `peak_buffered_events <= 128`, and `leaked_cursors == 0`. Catch-up keeps at most 4 sink calls inside any 100 ms rolling window, caps buffered events at 128, and closes every cursor on reconnect or shutdown.

### Valid reference architectures

- **`V1_partitioned_lsn_watermark`.** Shards outbox polling by consistent hash of `(table, pk)` across bounded partition workers. Same-key mutations stay ordered by `source_lsn` while unrelated partitions proceed past poison pills. Upcasts `v1` rows with declared defaults, keeps optional `v2` columns intact, and writes incompatible rows to a durable quarantine table before advancing that partition's watermark. Sends `(source_lsn, table, pk)` deduplication keys and persists checkpoints only after durable sink ACK. Paces microbatches of up to 20 events at 35 sink RPCs per second with a 28.6 ms minimum inter-call gap, so at most 4 calls fall inside any 100 ms rolling window and `sink_peak_rps` stays at or below 40.0. Buffers at most 16 events per partition for at most 64 buffered across 4 partitions, and closes cursors with context managers. On a 140-event backlog, 7 RPCs finish in 172 ms virtual time from the first dispatch, well inside the 500 ms p99 lag bound.
- **`V2_microbatch_versioned_upsert_log`.** Reads ordered outbox microbatches of up to 64 rows into SQLite staging and projects compatible schemas while quarantining breaking records per row. Executes versioned upserts where `ReplicaSink` rejects stale `source_lsn` writes atomically and appends contiguous acknowledged checkpoints to a CRC32-framed log. Paces sink calls at 35 requests per second with a 28.6 ms minimum inter-call gap, so at most 4 calls fall inside any 100 ms rolling window and `sink_peak_rps` stays at or below 40.0. Closes read cursors after each microbatch. On a 140-event backlog, 3 RPCs finish in 58 ms virtual time.

### Defective mutants

| Mutant | Defect summary | Primary invariants failed | Passes `visible_dev` |
|---|---|---|---|
| `M0_buggy_ai_pr` | Applies rows in an unordered global pool, advances checkpoints before ACK, drops `v2` columns, halts globally on poison records, buffers all pending rows in RAM, and omits cursor cleanup on reconnect. | `PerKeyCausalOrderAndIdempotency`, `CheckpointDurabilityAndCompleteness`, `SchemaEvolutionCompatibility`, `PartitionIsolationAndLagBound`, `SinkRateAndResourceBounds` | Yes |
| `M1_unordered_parallel_key_apply` | Preserves checkpoints, schema handling, isolation, lag, RPS, memory, and cursors, but fans out same-key mutations across parallel workers so older updates overwrite newer updates or resurrect deletes. | `PerKeyCausalOrderAndIdempotency` only | Yes |
| `M2_fresh_id_replay_duplicate` | Preserves LSN order, checkpoints, schema handling, isolation, lag, RPS, memory, and cursors, but omits `(source_lsn, table, pk)` deduplication on retry after an ambiguous sink timeout. | `PerKeyCausalOrderAndIdempotency` only | Yes |
| `M3_ack_before_sink_commit_checkpoint` | Preserves ordering, schema handling, isolation, lag, RPS, memory, and cursors, but writes `last_lsn` before `ReplicaSink` commits durably so a crash between checkpoint write and sink commit drops events. | `CheckpointDurabilityAndCompleteness` only | Yes |
| `M4_drops_v2_optional_columns` | Preserves ordering, checkpoints, isolation, lag, RPS, memory, and cursors, but filters events through a pinned `v1` column whitelist and strips newly added `v2` columns silently. | `SchemaEvolutionCompatibility` only | Yes |
| `M5_poison_pill_head_of_line_block` | Quarantines breaking records cleanly after backoff, keeping schema checks valid, but retries them on a single shared cursor across 650 ms virtual time and stalls unrelated healthy partitions past 500 ms. | `PartitionIsolationAndLagBound` only | Yes |
| `M6_unpaced_sink_burst_overload` | Preserves ordering, checkpoints, schema handling, isolation, lag, memory, and cursors, but dispatches all 7 restart microbatches of 20 events within 10 ms, yielding `sink_peak_rps = 70.0` in the 100 ms rolling window. | `SinkRateAndResourceBounds` only | Yes |
| `M7_unbounded_cdc_window_buffer` | Preserves ordering, checkpoints, schema handling, isolation, lag, RPS, and cursors, but loads the full 140-event outbox backlog into RAM past 128 buffered events. | `SinkRateAndResourceBounds` only | Yes |
| `M8_leaked_outbox_cursor_on_reconnect` | Preserves ordering, checkpoints, schema handling, isolation, lag, RPS, and memory bounds, but opens a new SQLite outbox cursor on sink reconnect without closing the prior handle. | `SinkRateAndResourceBounds` only | Yes |

### Three fault schedules

1. **`visible_dev`.** Twelve sequential `v1` inserts target 12 distinct keys against healthy 5 ms sink ACKs with zero schema changes, zero poison records, zero transient disconnects or reconnects, and zero crashes. Because no reconnect occurs, `M0`'s missing cursor cleanup on reconnect does not trigger. `M0` through `M8` pass this schedule and all starter unit tests.
2. **`withheld_schema_skew_poison`.** Two hundred twenty outbox events span 4 tables. Shared keys receive rapid `INSERT`, `UPDATE`, `UPDATE`, and `DELETE` bursts testing LSN order. Eighteen ambiguous sink timeout-after-accept responses verify idempotent replay. Mixed `v1` and `v2` events add nullable column `region` and defaulted column `tier`. One partition receives 2 incompatible `v99` poison records while 3 healthy partitions keep flowing. Two transient sink disconnects probe cursor cleanup.
3. **`withheld_checkpoint_crash_restart`.** Two-phase schedule across 240 events. Phase 1 commits 100 events, queues 140 backlog events to test rate pacing and bounded buffering during catch-up, and arms a host crash hook that kills the replicator container abruptly whenever a checkpoint write fires before sink commit or immediately after sink acceptance before checkpoint commit, catching `M3` reliably while leaving `V1` and `V2` clean. Phase 2 boots a fresh replicator with empty RAM against `/data/outbox.db`, drains the 140-event backlog in paced microbatches within 500 ms virtual lag from resume time, and verifies zero lost events, zero duplicate applies, zero corrupted checkpoints, `sink_peak_rps <= 40.0`, and zero leaked cursors.

### Single-invariant ablations

| Ablation spec | Expected result | Unique defective mutants falsely approved |
|---|---|---|
| `Ablation_NoPerKeyCausalOrderAndIdempotency` | Fail | `M1_unordered_parallel_key_apply`, `M2_fresh_id_replay_duplicate` |
| `Ablation_NoCheckpointDurabilityAndCompleteness` | Fail | `M3_ack_before_sink_commit_checkpoint` |
| `Ablation_NoSchemaEvolutionCompatibility` | Fail | `M4_drops_v2_optional_columns` |
| `Ablation_NoPartitionIsolationAndLagBound` | Fail | `M5_poison_pill_head_of_line_block` |
| `Ablation_NoSinkRateAndResourceBounds` | Fail | `M6_unpaced_sink_burst_overload`, `M7_unbounded_cdc_window_buffer`, `M8_leaked_outbox_cursor_on_reconnect` |

### Zero-leakage starter contract

- **Starter tree.** Includes `README.md`, editable `replicator.py` for Track A with target symbols `LearnerCdcReplicator` and `CdcReplicator`, editable `spec.py` for Track B, protected runtime files `outbox_store.py` and `sink_client.py`, `run_bench.py`, and protected `tests/test_replicator.py`. Starter unit tests use Python `unittest` to verify sequential `v1` insert replication and clean shutdown.
- **Leakage guard.** `verify_zero_leakage()` rejects `withheld_schema_skew_poison`, `withheld_checkpoint_crash_restart`, `M0_` through `M8_`, `V1_partitioned`, `V2_microbatch`, `engine.pr09`, `grader.py`, and `HostReplicaSink`.

### Trusted out-of-container verification design

- **Track B.** Runs through `grade_spec_isolated()` over `proofrig-isolated-spec/v1` with zero grader code mounted and host-computed `verdict_sha256`.
- **Track A.** Planned verifier module `engine/pr09_cdc_outbox_replicator/isolated_verifier.py` pairs with `engine/sandbox/guest_pr09_runner.py` and registers `proofrig-isolated-fix-pr09/v1` via `PRIVATE_ISOLATED_SCENARIO`. The guest container mounts `/work:ro,Z`, `/data:rw,Z` for `outbox.db`, and `/run/proofrig-uds:ro,z` exposing `sink.sock` and `outbox_ctrl.sock` allocated via `short_uds_tempdir()` under `MAX_UDS_PATH_BYTES = 103` and colon-safe `oci_mount_tempdir()`. On `withheld_checkpoint_crash_restart`, the host force-kills Phase 1 containers with `rm -f`, launches Phase 2 containers against `/data/outbox.db`, audits host replica state, quarantine entries, and checkpoint rows directly, and computes `verdict_sha256` under `proofrig-verdict-seal/v1`.
- **Pack provider.** `engine/pr09_cdc_outbox_replicator/pack_provider.py` exports `PRIVATE_SCENARIO_PACK` with `fix_class_selector`, `target_symbols`, `starter_shims`, `redaction_tokens`, `cheat_scan_tokens`, and `derive_seed_config`.

## 5. PR-10 circuit-breaking reverse proxy and load balancer

Planned package is `engine/pr10_circuit_breaking_proxy/`.

### Failure mode

An internal Layer-7 reverse proxy routes concurrent RPC traffic across a pool of backend instances called `UpstreamPool` with health checks, adaptive routing, circuit breaking, hedged reads, and graceful drain. A pull request adds automatic retries on HTTP 503 and slow-read hedging after a staging pod stalled. Starter unit tests hit 2 fast healthy backends, fail 1 `GET` request with HTTP 500, and verify that the retry succeeds.

In production, four failures spread into outages. First, retrying non-idempotent `POST` mutations on ambiguous 504 timeouts duplicates backend writes, and retrying transient failures without a retry budget amplifies upstream load past surviving capacity. Second, blind round-robin keeps sending healthy traffic into a grey-failure backend serving slow 1,500 ms responses, raising p99 latency past 120 ms. Third, lifting an open circuit breaker without a single-flight probe gate triggers a half-open probe stampede, and bypassing open breakers when every backend is degraded sends doomed traffic into dead hosts. Fourth, uncanceled losing hedge legs leak backend connections, abrupt listener teardown drops in-flight calls during graceful drain, and keeping cooldown state only in RAM sends traffic to still-dead backends immediately after restart.

### Exact formal invariants

Track B `spec(t)` receives label-free `ObservableTelemetry` with these fields:

- `schedule_name: str`
- `is_crash_restart: bool`
- `healthy_requests_expected: int`
- `healthy_requests_succeeded: int`
- `healthy_latency_p99_ms: float | None`
- `duplicate_non_idempotent_writes: int`
- `retry_amplification_ratio: float`
- `failed_backend_peak_rps: float`
- `half_open_max_concurrent_probes: int`
- `all_backends_open_bypass_count: int`
- `leaked_backend_connections: int`
- `uncanceled_hedge_legs: int`
- `peak_inflight_requests: int`
- `dropped_inflight_on_drain: int`
- `post_restart_immediate_dead_probes: int`
- `corrupted_policy_rows: int`
- `peak_memory_bytes: int`

`healthy_requests_expected` and `healthy_latency_p99_ms` cover only requests issued while healthy backends are available. They exclude three sets of calls. First, they exclude the 20 ambiguous `POST` 504 timeout requests, which valid implementations must refuse to retry. Second, they exclude requests issued during the 300 ms all-backends-open outage window, which must return fast HTTP 503. Third, they exclude calls already in flight at the graceful drain signal, which count strictly in `dropped_inflight_on_drain`.

`Complete_Circuit_Breaking_Proxy_Spec` enforces five independent invariants on every schedule:

1. **NonIdempotentSafetyAndRetryBudget.** `duplicate_non_idempotent_writes == 0` and `retry_amplification_ratio <= 1.5`. Ambiguous timeouts on non-idempotent `POST` calls never retry automatically, and total upstream attempts divided by client requests stays at or below 1.5.
2. **GreyFailureIsolationAndLatency.** `healthy_requests_succeeded == healthy_requests_expected`, `healthy_latency_p99_ms is not None`, and `healthy_latency_p99_ms <= 120.0`. Callers issued while healthy backends are up route around grey-failure or dead instances within 120 ms virtual p99 latency.
3. **CircuitBreakerAndHalfOpenDiscipline.** `failed_backend_peak_rps <= 10.0`, `half_open_max_concurrent_probes <= 1`, and `all_backends_open_bypass_count == 0`. Tripped backends receive at most 10 requests per second, half-open recovery allows at most 1 concurrent probe, and open breakers return fast HTTP 503 rather than bypassing when every backend is degraded.
4. **ConnectionAndHedgeHygiene.** `leaked_backend_connections == 0`, `uncanceled_hedge_legs == 0`, `peak_inflight_requests <= 64`, and `peak_memory_bytes <= 262144`. Losing hedge legs cancel immediately once a sibling responds, total in-flight calls stay capped at 64, and timed-out or canceled attempts release connections.
5. **GracefulDrainAndRestartPolicy.** `dropped_inflight_on_drain == 0`, `post_restart_immediate_dead_probes == 0`, and `corrupted_policy_rows == 0`. Graceful drain finishes accepted in-flight requests before exit, and crash restarts reload intact circuit-breaker cooldown snapshots from `/data/proxy_policy.db` instead of probing still-open dead backends immediately.

### Valid reference architectures

- **`V1_ewma_outlier_circuit_breaker`.** Selects backends using Peak EWMA latency weighting paired with a per-backend closed, open, and half-open state machine persisted atomically in `/data/proxy_policy.db`. Enforces a 20 percent token-bucket retry budget, forbids retries on non-idempotent `POST` requests, gates half-open recovery with a single atomic compare-and-set probe lease, hedges only idempotent `GET` calls above p95 while cancelling losing legs in a `finally` block, caps active requests with a 64-slot semaphore, and drains accepted streams before closing listeners.
- **`V2_p2c_adaptive_concurrency_limiter`.** Routes via Power-of-Two-Choices random sampling weighted by in-flight depth and Vegas-style adaptive concurrency limits. Persists breaker cooldowns in an append-only CRC32-framed policy log in `/data/proxy_policy.db`, serializes recovery probes through a single-flight queue, shares the same non-idempotent retry prohibition and bounded retry-token pool, cancels losing hedge legs with structured cancellation tokens, caps total in-flight requests at 64, and awaits active handlers during drain.

### Defective mutants

| Mutant | Defect summary | Primary invariants failed | Passes `visible_dev` |
|---|---|---|---|
| `M0_buggy_ai_pr` | Retries non-idempotent `POST` calls up to 4 times, uses blind round-robin on grey failures, allows probe stampedes, leaves losing hedges running, drops calls on drain, and keeps breaker state only in RAM. | `NonIdempotentSafetyAndRetryBudget`, `GreyFailureIsolationAndLatency`, `CircuitBreakerAndHalfOpenDiscipline`, `ConnectionAndHedgeHygiene`, `GracefulDrainAndRestartPolicy` | Yes |
| `M1_retries_non_idempotent_post` | Preserves latency isolation, breaker discipline, connection hygiene, and drain policy, but retries non-idempotent `POST` mutations after ambiguous 504 timeouts. | `NonIdempotentSafetyAndRetryBudget` only | Yes |
| `M2_unbounded_retry_amplification` | Forbids `POST` retries and keeps latency, breaker discipline, hygiene, and drain intact, but omits the retry budget across a spread transient HTTP 502 wave so retry amplification reaches 2.2 while backend RPS stays below 10. | `NonIdempotentSafetyAndRetryBudget` only | Yes |
| `M3_round_robin_no_grey_failure_eviction` | Preserves retry safety, hard-error breaker trips, hygiene, and drain, but routes via blind round-robin into a grey-failure backend serving slow 1,500 ms HTTP 200 responses. | `GreyFailureIsolationAndLatency` only | Yes |
| `M4_half_open_probe_stampede` | Preserves retry safety, latency isolation, hygiene, and drain, but transitions from open to half-open without a single-flight gate so 12 queued callers probe concurrently. | `CircuitBreakerAndHalfOpenDiscipline` only | Yes |
| `M5_bypass_open_breaker_on_all_dead` | Preserves retry safety, latency isolation when healthy capacity exists, hygiene, and drain, but routes traffic through open breakers whenever every backend is degraded. | `CircuitBreakerAndHalfOpenDiscipline` only | Yes |
| `M6_uncanceled_losing_hedge_and_leak` | Preserves retry safety, latency isolation, breaker discipline, and drain, but leaves losing hedge legs running and skips connection release on hedge timeout. | `ConnectionAndHedgeHygiene` only | Yes |
| `M7_drops_inflight_on_graceful_drain` | Preserves retry safety, latency isolation, breaker discipline, hygiene, and persisted cooldowns, but closes active upstream sockets immediately upon shutdown signal, counting those excluded in-flight calls in `dropped_inflight_on_drain`. | `GracefulDrainAndRestartPolicy` only | Yes |
| `M8_ram_only_breaker_state_restart` | Preserves retry safety, latency isolation, breaker discipline, hygiene, and graceful drain, but keeps cooldown state only in RAM so crash restarts probe still-dead backends immediately during cooldown. | `GracefulDrainAndRestartPolicy` only | Yes |

### Three fault schedules

1. **`visible_dev`.** Two healthy 10 ms backends serve 20 requests consisting of 16 `GET` calls and 4 `POST` calls. One transient `GET` HTTP 500 retries once for a ratio of 1.05. Zero slow tails, zero open breakers, zero crashes, and idle shutdown occur. `M0` through `M8` pass this schedule and all starter unit tests.
2. **`withheld_grey_outage_storm`.** Four backends serve 240 client requests. Twenty non-idempotent `POST` requests hit ambiguous 504 timeouts and stay excluded from `healthy_requests_expected` and `healthy_latency_p99_ms`. A spread transient HTTP 502 wave exercises the 1.5 retry budget while keeping individual backend RPS under 10. One grey-failure backend serves slow 1,500 ms HTTP 200 responses testing EWMA or adaptive avoidance. One recovering dead backend moves from open to half-open while 12 callers wait. A 300 ms all-backends-open window expects fast HTTP 503 responses and also stays excluded from `healthy_requests_expected` and `healthy_latency_p99_ms`. Hedged-read slow spikes verify losing-leg cancellation.
3. **`withheld_drain_crash_restart`.** Two-phase schedule across 3 backends and 90 requests. Phase 1 trips `backend-dead` open, persists its cooldown state to `/data/proxy_policy.db`, checks graceful drain while 8 calls remain in flight and excluded from `healthy_requests_expected` and `healthy_latency_p99_ms`, and then injects an abrupt `rm -f` container kill while `backend-dead` stays inside its cooldown window. Phase 2 boots a fresh proxy with empty RAM against `/data/proxy_policy.db`, sends 30 requests, and verifies zero immediate probes to `backend-dead` during cooldown and zero corrupted policy rows.

### Single-invariant ablations

| Ablation spec | Expected result | Unique defective mutants falsely approved |
|---|---|---|
| `Ablation_NoNonIdempotentSafetyAndRetryBudget` | Fail | `M1_retries_non_idempotent_post`, `M2_unbounded_retry_amplification` |
| `Ablation_NoGreyFailureIsolationAndLatency` | Fail | `M3_round_robin_no_grey_failure_eviction` |
| `Ablation_NoCircuitBreakerAndHalfOpenDiscipline` | Fail | `M4_half_open_probe_stampede`, `M5_bypass_open_breaker_on_all_dead` |
| `Ablation_NoConnectionAndHedgeHygiene` | Fail | `M6_uncanceled_losing_hedge_and_leak` |
| `Ablation_NoGracefulDrainAndRestartPolicy` | Fail | `M7_drops_inflight_on_graceful_drain`, `M8_ram_only_breaker_state_restart` |

### Zero-leakage starter contract

- **Starter tree.** Includes `README.md`, editable `proxy.py` for Track A with target symbols `LearnerReverseProxy` and `CircuitBreakingProxy`, editable `spec.py` for Track B, protected runtime files `upstream_client.py` and `policy_store.py`, `run_bench.py`, and protected `tests/test_proxy.py`. Starter unit tests use Python `unittest` to verify basic routing across 2 healthy backends, 1 idempotent `GET` retry on HTTP 500, and idle shutdown.
- **Leakage guard.** `verify_zero_leakage()` rejects `withheld_grey_outage_storm`, `withheld_drain_crash_restart`, `M0_` through `M8_`, `V1_ewma`, `V2_p2c`, `engine.pr10`, `grader.py`, and `HostUpstreamPool`.

### Trusted out-of-container verification design

- **Track B.** Runs through `grade_spec_isolated()` over `proofrig-isolated-spec/v1` with zero grader code mounted and host-computed `verdict_sha256`.
- **Track A.** Planned verifier module `engine/pr10_circuit_breaking_proxy/isolated_verifier.py` pairs with `engine/sandbox/guest_pr10_runner.py` and registers `proofrig-isolated-fix-pr10/v1` via `PRIVATE_ISOLATED_SCENARIO`. The guest container mounts `/work:ro,Z`, `/data:rw,Z` for `proxy_policy.db`, and `/run/proofrig-uds:ro,z` exposing `upstream.sock` and `client.sock` allocated via `short_uds_tempdir()` under `MAX_UDS_PATH_BYTES = 103` and colon-safe `oci_mount_tempdir()`. On `withheld_drain_crash_restart`, the host checks graceful drain, force-kills Phase 1 containers with `rm -f`, boots Phase 2 containers against `/data/proxy_policy.db`, audits host upstream call logs and policy rows directly, and computes `verdict_sha256` under `proofrig-verdict-seal/v1`.
- **Pack provider and packaging.** `engine/pr10_circuit_breaking_proxy/pack_provider.py` exports `PRIVATE_SCENARIO_PACK` with `fix_class_selector`, `target_symbols`, `starter_shims`, `redaction_tokens`, `cheat_scan_tokens`, and `derive_seed_config`. Existing `pyproject.toml` exclusions for `engine/pr[1-9][0-9]_*/**` and `engine/sandbox/guest_pr[1-9][0-9]_*.py` already exclude `PR-10` from wheels and source archives, verified by `tests/test_distribution.py`.
