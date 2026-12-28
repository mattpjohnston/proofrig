# ProofRig architecture, open-source boundary, and data rights

Canonical source for system boundaries, open-vs-withheld splits, interoperability, anti-contamination, RL suitability, and data trust. Updated 28 December 2026 against reconciled `main` (`a33468b`, PRs `#1` through `#44`, plus default out-of-container isolation).

One evaluation engine and versioned scenario library support three product lines. ProofRig does not build three separate runtimes or compete on generic agent execution frameworks.

## 1. One shared core and two-tier scenario supply

```text
   Tier 1 Flagship fault-injected          Tier 2 Environment Factory
   scenarios (PR-01..03, PR-04..06 specs)  (conditional on 20-fix PASS;
   compact systems services,               multilingual OCI runner and
   >=2 valid archs, mutant/ablation)       scorer shipped, paid run gated)
                 \                                  /
                  +---------------+----------------+
                                  v
+----------------------------------------------------------------------+
|                          ProofRig Core                               |
|  - proofrig-pack/v1 (versioned scenario metadata & split rules)      |
|  - Fault-injected runnable environments (engine/pr01..pr03)          |
|  - Mutation-verified graders & >=2 valid reference architectures     |
|  - Offline OCI runner, grader image & default out-of-container       |
|    verifier (engine/sandbox/, packaging/)                            |
|  - Allowlisted coding egress & metered adapters (coding_sandbox.py,  |
|    agent_adapters.py) + OAP, Harbor & Inspect AI adapters            |
|  - run-record/v1 & release1_analysis.py (trajectory, cost, taxonomy) |
+------------------+------------------------+--------------------------+
                   |                        |
      +------------+--------+     +---------+------------+
      |                     |     |                      |
      v                     v     v                      v
ProofRig Learn        ProofRig Eval              ProofRig Enterprise
(browser replay,      (proofrig eval CLI/SDK,    (self-hosted runner,
 BYOP CLI,            Research Releases,         private org packs,
 invariant specs,     OAP/Harbor/Inspect         model selection &
 expert challenges)   adapters)                  deployment readiness)
```

| Layer | Responsibility | Distribution |
|---|---|---|
| `Tier 1 + Tier 2 Supply` | Tier 1 builds flagship fault-injected systems scenarios (`PR-01..03` runnable, `PR-04..06` architecture specs in [tier1-scenarios-pr04-pr06.md](tier1-scenarios-pr04-pr06.md)). Tier 2 (gated on [environment-factory-validation.md](environment-factory-validation.md)) hardens historical bug fixes into reproducible repo-native tasks without rebuilding container scrapers. | Tier 1 commercial or withheld after `PR-01..03`. Tier 2 internal-first (see Section 4). |
| `ProofRig Core` | Versioned scenario packs, fault injection, black-box telemetry grading, offline container execution, default out-of-container verification, multilingual OCI suite runner, allowlisted coding egress, metered adapters, OAP, Harbor, and Inspect AI adapters, `run-record/v1` schema, and Release #1 analysis. | Split between open runtime and withheld evaluation packs (Section 3). |
| `ProofRig Learn` | Interactive browser replay for engineers, local BYOP starter pack export, invariant authoring, and causal debriefs. | Free web replay for public reference scenarios. Optional paid BYOP Pro (`£99/yr` [HYPOTHESIS]). |
| `ProofRig Eval` | Reproducible CLI and SDK running arbitrary coding agents against versioned packs, published research studies, OAP, Harbor, and Inspect AI adapters, and licensed held-out packs. | Open-source CLI, SDK, and adapters. Commercial annual licenses for private held-out packs and custom evaluations. |
| `ProofRig Enterprise` | Private packs derived from an organisation's approved repositories, incidents, and requirements, executed inside the customer's own perimeter. | Self-hosted runner license plus private pack authoring (`£35k to £45k/yr` [HYPOTHESIS]). |

## 2. Actual repository state reconciliation

| Component | Status | Concrete files and known gaps |
|---|---|---|
| `PR-01` Checkout and pool collapse | Hardened and verified (`#7`, `#15`, `#23`, `#38`) | `engine/pr01_checkout/` ships a SQLite WAL pool, localhost Stripe mock, 8 mutants `M0..M7`, 2 valid architectures (`V1_outbox` and `V2_async_saga`), 3 schedules, and `verify_zero_leakage()`. `grade_spec_across_mutants()` shuffles duplicated `(implementation, schedule)` pairs without short-circuiting, computes `consistent`, and serializes it through `engine/sandbox/worker.py`. PR `#15` widened Stripe timeout headroom (`DEFAULT_STRIPE_TIMEOUT_SEC = 0.13`, `slow_latency_sec = 0.085`, `capture_then_timeout_delay_sec = 0.16`), recorded 4.0-second client HTTP timeouts as synthetic HTTP 504 (keeping 15.0 s headroom only for `M7_slow_serial_safe`), and added `tests/test_pr01_hardening.py`. PR `#23` added out-of-container grading for both Track A and Track B, now enabled by default. PR `#38` adds per-schedule `invariants` maps on Track A reports. Uses real wall-clock sockets (`M7_slow_serial_safe` sleeps 50 ms per request). |
| `PR-02` LLM batcher and KV cache | Hardened and verified (`#7`, `#23`, `#38`, `#44`) | `engine/pr02_llm_batcher/` ships a virtual-clock CPU token kernel and host-owned KV block pool (`#44`), early EOS stops, 11 mutants `M0..M10`, 2 valid architectures, 3 schedules, 6 single-invariant ablations, shuffled non-short-circuiting duplicate-replay spec grading with `consistent`, a starter `spec.py` stub (`#38`), and `verify_zero_leakage()` enforced fail-closed in `engine/api.py`. PR `#23` shipped out-of-container grading for Track B and PR `#44` shipped out-of-container grading for Track A (`guest_pr02_runner.py`, `proofrig-isolated-fix-pr02/v1`), both enabled by default. |
| `PR-03` Distributed checkpoint fan-out | Hardened and verified (`#7`, `#23`, `#33`, `#38`, `#40`) | `engine/pr03_checkpoint_fanout/` ships an 8-worker disk fabric, fabric-clock transfer accounting, 16 SHA-256 chunks, 8 mutants `M0..M7`, 2 valid architectures, 3 schedules, authenticated `(st_dev, st_ino)` provenance, shuffled non-short-circuiting duplicate-replay spec grading with `consistent` serialized through `engine/sandbox/worker.py`, per-schedule `invariants` maps and a starter `spec.py` stub (`#38`), and `verify_zero_leakage()`. PR `#23` shipped out-of-container grading for Track B, and PR `#33` shipped out-of-container grading for Track A (`guest_pr03_runner.py`, `proofrig-isolated-fix-pr03/v1`, with per-test `proofrig.run` container leak scoping in `#40`), both enabled by default. |
| Local OCI sandbox runner, grader image, and default out-of-container verifier | Shipped and wired as default (`#7`, `#18`, `#21`, `#23`, `#33`, `#38`, `#40`, `#44`) | `engine/sandbox/runtime.py` and `isolated_verifier.py` enforce Podman or Docker isolation (`--network=none`, `--pull=never`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges:true`, `--user 65534:65534`, OCI digest lookup, per-grade `submission_id` values in `#38`, read-only starter unit-test runner, `./scripts/test-sandbox`, single-submission umask test fix `#21`). PR `#18` adds `packaging/grader.Containerfile` (non-root Python 3.14 UID 10001) and `scripts/build-grader-image`. PRs `#23`, `#33`, and `#44` ship `engine/sandbox/isolated_verifier.py`, `guest_spec_runner.py`, `guest_pr01_runner.py`, `guest_pr02_runner.py`, and `guest_pr03_runner.py` (`tests/test_isolated_verifier.py`) as the default `isolation_mode="out-of-container"` across Track B (`pr01`, `pr02`, `pr03`) and Track A (`pr01`, `pr02`, `pr03`) with host-computed `proofrig-verdict-seal/v1` (`verdict_sha256`). Explicit `--isolation-mode in-container` stays available only as a local-debug fallback. |
| Local Grader HTTP API, BYOP CLI, `proofrig-pack/v1`, `proofrig eval`, and `run-record/v1` | Shipped and verified (`#5`, `#7`, `#24`, `#25`, `#34`, `#38`) | `engine/api.py` (including `GET /api/health` local OCI image checks returning `image_digest` or HTTP `503` `"image_missing": true`, `submission_id`, `invariants` maps in `#38`, and thread-safe `POST /api/harbor-score` with `Retry-After` in `#34`), `engine/cli.py` (`init`, `grade`, `pack`, `eval`, `oap-score`, `harbor`, `inspect`, `serve`, plus `--version`, `--isolation-mode`, explicit `--image` precedence, and structured human verdicts in `#38`), `engine/pack.py`, `engine/run_record.py`, and `engine/eval_runner.py`, verified in `tests/test_api_and_starters.py` and `tests/test_eval_and_packs.py`. |
| Ecosystem adapters (OAP, Harbor, UK AISI Inspect AI) | Shipped and verified (`#16`, `#24`, `#25`, `#34`) | `engine/oap_scorer.py` (`proofrig oap-score`, `proofrig-oap-scorer`, `docs/OAP_INTEGRATION.md`, `#16`), `engine/harbor_adapter.py` (`proofrig harbor`, `POST /api/harbor-score`, `docs/HARBOR_INTEGRATION.md`, `#24`, with HTTP `503` backoff retries, configurable queued verifier timeouts, HTTP `400` error body preservation, and thread-safe scoring in `#34` closing `#30`), and `engine/inspect_adapter.py` (`proofrig inspect`, lazy `inspect_ai` import, `docs/INSPECT_INTEGRATION.md`, `#25`). Prime Intellect `verifiers` remains conditional for Month 4+. |
| Coding-phase egress isolation, metered pre-call adapters, SHA-256 transcripts, public repo exporter, and Release #1 analysis | Shipped and verified (`#17`, `#27`) | `engine/coding_sandbox.py` implements fail-closed `ApiEgressProxy` SSRF allowlisting, `egress_blocked_count` audit logging, `api-allowlist-oci` (`--network=none --pull=never` container bridged via `:ro,z` UDS to a host `runcon -t spc_t` proxy on enforcing SELinux while keeping the container in `container_t`), and `api-allowlist-proxy`. `engine/agent_adapters.py` ships stdlib-only `MinimalCodingAgent`, `StreamJsonCliAdapter`, `Decimal` `BudgetLedger` pre-call turn/USD/GBP cutoffs, and SHA-256 `TranscriptWriter`. `engine/public_release.py` (`proofrig pack export-public-repo`) exports zero-leakage single-commit public repositories alongside `docs/venture/research-release-1-report-template.md` (`tests/test_release1_preflight.py`). PR `#27` merged deterministic reproducibility analysis (`engine/release1_analysis.py`, `scripts/analyze_release1.py`, `tests/test_release1_analysis.py`). |
| Multilingual offline OCI runner and Environment Factory scorer | Shipped and verified (`#26`, `#34`); paid validation run gated | `engine/sandbox/multilingual.py` runs offline OCI suites across `python`, `rust`, `go`, `node`, and `posix` with structured parsers (`pytest`, `unittest`, `cargo`, `go`, `node`, `tap`, including bare `\r` TAP splitting in `#34` closing `#30`), `scripts/smoke-multilingual-oci` verifies live offline Go and POSIX execution, and `engine/factory_scoring.py` implements Sections 2, 5, and 7 of [environment-factory-validation.md](environment-factory-validation.md) (`tests/test_multilingual_sandbox.py`, `tests/test_factory_scoring.py`). Paid 20-fix cohort execution remains gated on Stage A and Stage B founder approval. |
| Packaging, release CI, and Cloudflare deploy verification | Shipped and verified (`#18`) | `pyproject.toml` (`uv_build` wheel and sdist excluding non-runtime trees and private `engine/pr0[4-9]_*/**` scenario packages in both `source-exclude` and `wheel-exclude`), `scripts/build-release` (`SOURCE_DATE_EPOCH`, `SHA256SUMS.txt`, `release-manifest.json`, `--verify-reproducible`), `scripts/build-grader-image`, `scripts/check-web-deploy` (Build Output v1 parity, self-hosted font digests, credential-free `cf deploy --dry-run --prebuilt`), `.github/workflows/release.yml`, and `docs/DISTRIBUTION.md` (`tests/test_distribution.py`). |
| Interactive web UI, `verify-proofrig` skill, and CI | Shipped and verified (`#1` through `#14`, `#19` through `#22`, `#29`, `#35`, `#39`) | `apps/web/` ships TanStack Start, React 19, Cloudflare Workers, self-hosted Instrument Sans and Paper Mono fonts (`#1`), incident-first review replay (`#3`), starter download `/api/starter/<slug>`, parallel CI (`#4`), live local grading (`#5`), Playwright cache guard and `ubuntu-slim` jobs (`#10`), CI hygiene (`#11`), dependency bumps (`#12`, `#13`), `PROOFRIG_GRADER_URL` in dev and preview (`#19`), `Verdict` scope qualification, `ReplayMatrix` targets, and `PR-01` `IncidentSequence` (`#22`), plus zero-leakage web export sanitization (`apps/web/src/lib/bundle.ts`), unified visual cue polarity (`apps/web/src/lib/cues.ts`), and hardened BYOP online, missing-image, error, and stale states (`#39`). PRs `#14`, `#20`, `#29`, and `#35` merged `.agents/skills/verify-proofrig/` with fail-closed container cleanup (`#20`), `AGENTS.md` parity rules (`#29`), Wave 2 feature docs, `engine/` file hash staleness checks in `doctor`, `tests/test_verify_proofrig.py`, and configurable `PROOFRIG_WEB_PORT` Playwright isolation (`#35`, closing `#28`). |
| Private Tier-1 `PR-04` through `PR-06` scenarios | `PR-04` built and calibrated on disk; `PR-05` and `PR-06` specs drafted (`#36`) | `engine/pr04_fenced_lease_lock/` and `tests/test_pr04_fenced_lease.py` implement `PR-04` with `10` mutants (`M0..M9`), `2` valid architectures (`V1_coordinator_fenced_lease`, `V2_quorum_raft_epoch_lease`), `72` duplicated shuffled evaluations, parametric `ScheduleSeedConfig` rotation, and zero-leakage starter export, while Track A and Track B out-of-container registration remains separate. Architecture specifications for `PR-04` through `PR-06` live strictly in [tier1-scenarios-pr04-pr06.md](tier1-scenarios-pr04-pr06.md) under `docs/venture/`, never in public `scenarios/`, and include one independently selected non-failure-filtered scenario (`PR-05`). |
| Research Release #1 paid execution | Pending founder approval and dry run | Protocol in [research-release-1.md](research-release-1.md). Requires explicit founder budget approval (Section 10 item #4) and a bounded 1-trial-per-scenario live dry run (item #5) before paid matrix runs or publication. |
| Parametric fault-seed rotation | Built for `PR-04`; specified for `PR-05..06` | `ScheduleSeedConfig` HMAC-SHA256 seed rotation is implemented and tested in `engine/pr04_fenced_lease_lock/` and specified for `PR-05` and `PR-06` in [tier1-scenarios-pr04-pr06.md](tier1-scenarios-pr04-pr06.md). |
| Executable engineering rules | Deferred research, not started | First candidate rule requires verified behavioral pre-fix failure rather than raw nonzero exit codes. Zero build work started. |

## 3. Open-source vs withheld boundary

The development monorepo stores starter exporters (`starter.py`), withheld fault schedules, defective mutants, and reference implementations (`grader.py`, `implementations.py`) in one repository. Making this monorepo public as-is would leak every withheld schedule and mutant into search indexes and pre-training corpora immediately.

`engine/public_release.py` (`proofrig pack export-public-repo`) exports a standalone zero-leakage public open repository with one clean commit, `proofrig-pack/v1` open starter packs, public JSON schemas, `docs/research-release-1-report-template.md`, and a SHA-256 file inventory checked by `verify_public_release_tree()`. Never publish the private development monorepo directly.

| Open-source (Apache-2.0 or MIT) | Strictly withheld / private registry |
|---|---|
| `proofrig` CLI and Python SDK (`init`, `grade`, `eval`, `pack`, `oap-score`, `harbor`, `inspect`, `serve`). | Held-out evaluation splits (`PR-04+` and all future certified benchmarks). |
| `engine/sandbox/` hardened OCI container runner, `isolated_verifier.py` boundary protocol, `multilingual.py` offline suite runner, `packaging/grader.Containerfile`, and worker protocol. | Withheld fault schedules, crash injection sequences, and rotating parametric seeds and salts. |
| `proofrig-pack/v1` and `run-record/v1` JSON schemas, validation tooling, `engine/release1_analysis.py`, and `engine/factory_scoring.py`. | Hidden mutant suites used for certified `kind=spec` grading. |
| Shipped adapters for OAP (`engine/oap_scorer.py`), Harbor (`engine/harbor_adapter.py`), and UK AISI Inspect AI (`engine/inspect_adapter.py`), plus Prime Intellect `verifiers` if pulled (Month 4+). | Commercial frontier-lab packs and exclusive contracted environments. |
| Local `visible_dev` runner and zero-leakage starter verification checks. | Customer-private enterprise packs derived from internal repositories and postmortems. |
| Public Reference Split (`PR-01..03` starter repos, plus published write-up artifacts after Research Release #1). | Exact private grading keys and unreleased anti-cheat fixtures. |

`PR-01`, `PR-02`, and `PR-03` move permanently to the Public Reference Split once Research Release #1 publishes findings about them. No published scenario may remain inside a certified held-out score.

## 4. Interoperability over reinvention

ProofRig does not build another universal container orchestrator or multi-domain benchmark runner. ProofRig wraps scenario packs as thin adapters into existing evaluation ecosystems.

1. **OAP (`oap.plugin.v1`, shipped in `#16`).** `engine/oap_scorer.py` (`proofrig oap-score` and `proofrig-oap-scorer`) scores `oap bench replay` candidate patches over JSON-over-stdio against withheld ProofRig schedules and maps `run-record/v1` onto `PASS`, `AMBIGUOUS`, and `FAIL`.
2. **[Harbor](https://www.harborframework.com/) (shipped in `#24`, hardened in `#34`, powering [Terminal-Bench](https://www.tbench.ai/)).** `engine/harbor_adapter.py` (`proofrig harbor`) exports validated zero-leakage Harbor task directories (`task.toml`, `instruction.md`, non-root `environment/Dockerfile`, `tests/test.sh`) and scores candidate workspaces or diffs either through host `POST /api/harbor-score` (`engine/api.py`, with `Retry-After` HTTP `503` backoff, configurable queued timeouts, HTTP `400` error body preservation, and thread-safe execution in `#34` closing `#30`) or direct `proofrig harbor score`, writing atomic `reward.txt`, numeric `reward.json`, and `proofrig-result.json`.
3. **[UK AISI Inspect AI](https://inspect.aisi.org.uk/) (shipped in `#25`).** `engine/inspect_adapter.py` (`proofrig inspect`) exports fail-closed JSONL datasets and exposes lazy-loaded `proofrig_inspect_task` and `proofrig_inspect_scorer` adapters plus direct CLI scoring without requiring `inspect-ai` in core ProofRig installs.
4. **[Prime Intellect `verifiers`](https://github.com/PrimeIntellect-ai/verifiers) (conditional Month 4+).** Build only if paying lab or RL customers request it.

ProofRig owns the scenario contract, fault injection, mutation-verified grader, and provenance checks. Existing frameworks own fleet scheduling, retry queues, and cloud container orchestration at scale.

### Environment Factory boundary (reuse vs own) and distribution decision

If [environment-factory-validation.md](environment-factory-validation.md) passes, the Environment Factory reuses existing repository containerization, Harbor packaging, and NOP/Oracle validation patterns (`SWE-gen`, `RepoLaunch`, `SWE-benchify`) plus ProofRig's shipped multilingual offline OCI runner and structured per-language test parsers (`engine/sandbox/multilingual.py`, `#26`) and deterministic cohort scorer (`engine/factory_scoring.py`, `#26`). ProofRig builds clean baselines from `base_sha` plus allowlisted build edits (not `SWE-gen`'s Reversed Baseline) and owns only the **Verifier-Hardening and Admission Layer**.

1. **Information Firewall.** Build symptom-only `problem_statement.md` and `public_contract.md` files stripped of new internal symbol names, PR identifiers, and patch hints.
2. **Semantic contract-linked failure gate.** Require the pre-fix run to execute the target public entry point and fail specifically on the claimed invariant (assertion mismatch, missing expected validation error, or claimed exception mismatch), classifying compile errors, imports of newly added symbols, collection errors, timeouts, unrelated schema errors, and unrelated assertions as `T1` (test level) or `C5` (Arm B admission).
3. **Variant-guided behavioral probe and issue-first PBT synthesis.** Adapt `Probe to Generate` (`PROBE`) and `SWE-PBT` to kill surviving variants without coupling to internal helpers.
4. **Admission gate.** Run behavior-preserving refactor checks, single-check ablation, and pre-quarantine `3/3` clean offline OCI verdict-matrix determinism before exporting clean `proofrig-pack/v1` and Harbor packages with zero leaked probes.

**Explicit non-goal.** ProofRig will not build a general-purpose agent session recorder, custom coding-agent loop, or universal container fleet orchestrator.

**Open-source CLI vs internal technology vs both.**

| Option | Assessment | Decision |
|---|---|---|
| Standalone open-source CLI today | Collides directly with shipped open-source tools (`felipcsousa/repobench`, `abundant-ai/SWE-gen`, `SWE-benchify`), splits solo-founder focus before yield and false-positive rates are known, and diverts support from flagship `Eval` and `Learn`. | **Reject.** |
| Strictly internal forever | Blocks Enterprise buyers who refuse to upload proprietary Git histories to ProofRig and need local self-hosted conversion inside their own VPC. | **Too narrow if Enterprise pulls.** |
| Staged hybrid inside `proofrig` | Run internally during the 20-fix validation (Days 36 to 60) once founder Stage A and Stage B approval clears. If it passes, use it internally as ProofRig's Tier-2 hardening engine (Months 3 to 6). Expose one focused subcommand inside the existing `proofrig` CLI (proposed Apache-2.0 or MIT license; no tracked `LICENSE` file in this checkout yet) for local test-gap auditing and repo hardening **only after** `PASS` on the 20-fix experiment **and** `>= 2` external teams or paid Enterprise design partners running it unaided. | **Recommended.** Keep Tier-1 flagship fault-injected packs (`PR-04+`), rotating parametric seeds, hidden mutant suites, and certified out-of-container verifiers strictly withheld or commercial. |

## 5. Isolation, anti-leakage, and anti-reward-hacking controls

### Required separation between default out-of-container grading and local-debug fallback

ProofRig separates two grading isolation modes in `engine/sandbox/runtime.py`:

- **Default trusted out-of-container verifier (`isolation_mode="out-of-container"`, shipped in `#23`, `#33`, and `#44`).** `grade_submission_in_sandbox()`, `proofrig grade`, `python -m engine.sandbox.cli`, `proofrig serve` (`POST /api/grade` and `POST /api/harbor-score`), `proofrig eval --grader-mode sandbox`, `oap-score`, `harbor`, and `inspect` default to `engine/sandbox/isolated_verifier.py` across **Track B (`spec.py`) and Track A (`fix`) for `pr01`, `pr02`, and `pr03`**:
  - Track B mounts only `guest_spec_runner.py` and `spec.py` inside a zero-grader container, passes one label-free JSON telemetry payload on stdin, routes guest stdout to stderr while reserving fd 1 for the ordered JSON boolean list, evaluates duplicate-replay consistency on the host, and signs results with `proofrig-verdict-seal/v1` (`verdict_sha256`).
  - Track A `pr01` (`#23`) mounts only the zero-leakage starter runtime (`db.py`, `service_base.py`), submitted `checkout.py`, `/data`, and read-only host `spc_t` UDS relays (`stripe.sock` `/v1/charges`-only HTTP gate, plus `control.sock` and `fault.sock` NDJSON). The host owns `StripeMockServer`, fault schedules, container force-kill and restart across `/data/checkout.db`, direct SQLite WAL audit, and `verdict_sha256` sealing.
  - Track A `pr02` (`#44`, `guest_pr02_runner.py`) mounts only the zero-leakage starter `kv_cache.py` and `scheduler.py`, submitted `scheduler.py`, `guest_pr02_runner.py`, and read-only host `spc_t` UDS relay `device.sock` (NDJSON). The host owns `KvBlockPool`, the monotonic virtual clock, DMA page staging, withheld disconnect events delivered through the pool clock, `decode_token()` execution, `expected_output()` verification, `invariants()` scoring, and `verdict_sha256` sealing.
  - Track A `pr03` (`#33`, `guest_pr03_runner.py`, with per-test `proofrig.run` leak scoping in `#40`) mounts only zero-leakage starter interface shims, submitted `fanout.py`, `/data`, and read-only host `spc_t` UDS relay `fabric.sock` (NDJSON). The host owns the origin checkpoint chunks and manifest, drives bandwidth, straggler, bit-flip, and torn-write crash injection across container force-kill and restart, audits on-disk SHA-256 digests and authenticated `(st_dev, st_ino)` provenance outside guest memory, and seals results with `verdict_sha256`.
- **Explicit in-container local-debug fallback (`isolation_mode="in-container"`).** Callers can still pass `--isolation-mode in-container` to stage the scenario package alongside the submission inside one offline OCI container (`engine/sandbox/worker.py`) for local debugging. That fallback isolates the host OS and network, not withheld-grader confidentiality or verdict integrity against a hostile submission.
- **Next private-pack milestone.** Private `PR-04+` packs must ship matching host-owned out-of-container verifiers before any certified benchmark, public leaderboard, or commercial lab delivery.

Research Release #1 runs on ProofRig-operated infrastructure with default out-of-container isolation across `pr01`, `pr02`, and `pr03`, paired with 100% diff and transcript audits across passing and failing runs.

### Scenario quality controls ("verifier for verifiers")

1. **Zero-leakage starter packs, web exports, and public open exports (enforced fail-closed).** `PR-01`, `PR-02`, and `PR-03` implement `verify_zero_leakage()` and ship `spec.py` starter stubs (`#38`), `engine/api.py`, `engine/pack.py`, `engine/cli.py`, `engine/harbor_adapter.py`, `engine/inspect_adapter.py`, and `engine/public_release.py` fail closed on any leakage or missing hook, and `apps/web/src/lib/bundle.ts` (`#39`) strips withheld tokens from exported web BYOP prompts and probes. `.git` history is stripped before launching any agent.
2. **Offline least-privilege grading and allowlisted coding-phase egress.**
   - `proofrig eval --grader-mode sandbox`, `engine/sandbox/isolated_verifier.py`, and `engine/sandbox/multilingual.py` pin the resolved immutable OCI image digest under `--network=none`, `--pull=never`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges:true`, `--user 65534:65534`, bounded memory, CPU, and PIDs, read-only bind mounts (`ro,Z` under enforcing SELinux), and fresh `tmpfs` `/tmp`.
   - `GET /api/health` (`#38`) inspects the preloaded local OCI image digest without pulling, returning `image_digest` on HTTP `200` or HTTP `503` with `"image_missing": true` when absent. Ordinary BYOP `proofrig grade` and `POST /api/grade` (`engine/api.py`) run the same `--network=none` and `--pull=never` OCI container flags against the configured image reference (emitting unique per-grade `submission_id` values in `#38`). That reference stays a mutable tag unless the caller passes an immutable digest such as `ghcr.io/mattpjohnston/proofrig-grader@sha256:...`.
   - `proofrig eval --grader-mode local` runs verification in isolated local host Python subprocesses for fast offline stub testing, not OCI isolation.
   - `engine/coding_sandbox.py` enforces coding-phase allowlist egress in `api-allowlist-oci` (`--network=none --pull=never` OCI container bridged over a host Unix domain socket mounted `:ro,z` to a host `ApiEgressProxy` launched under SELinux `runcon -t spc_t` while keeping the container confined in `container_t`) and `api-allowlist-proxy`, blocking private, link-local, CGNAT, and loopback IPs and recording every denied attempt in `egress_blocked_count`. Leaving `--coding-network-policy` at `unspecified` executes `--agent-cmd` as a host subprocess without egress filtering.
3. **Multiple valid solution architectures (`>= 2`).** Every Tier-1 flagship scenario (`PR-01..03`, `PR-04+`) accepts at least two structurally distinct valid designs. Examples include `V1_outbox` and `V2_async_saga` in `PR-01`, recompute and host-RAM KV swap in `PR-02`, spanning tree and bitfield swarm in `PR-03`, and the paired architectures specified for `PR-04` through `PR-06` in [tier1-scenarios-pr04-pr06.md](tier1-scenarios-pr04-pr06.md).
4. **Mutation-verified graders and single-invariant ablations (Tier 1).** Every Tier-1 flagship scenario ships calibrated defective mutants, with `8`, `11`, and `8` across `PR-01..03`, `10` (`M0..M9`) built in `PR-04`, and `9` each specified for `PR-05..06`. Removing any single required invariant must fail grading by allowing a specific mutant to pass. Tier-2 Environment Factory tasks use separate admission criteria in [environment-factory-validation.md](environment-factory-validation.md) verified mechanically by `engine/factory_scoring.py` (`#26`).
5. **Shuffled, non-short-circuiting spec grading and `consistent` parity.** `PR-01`, `PR-02`, and `PR-03` duplicate and shuffle every `(implementation, schedule)` telemetry record, evaluate every record without short-circuiting, require identical verdicts on every duplicate before setting `consistent = True`, and serialize `consistent` through both `engine/sandbox/worker.py` and `engine/sandbox/isolated_verifier.py`. `PR-03` authenticates delivered chunk `(st_dev, st_ino)` provenance against the fabric ledger.
6. **Repeatability vs host timing.** `PR-02` (virtual clock) and `PR-03` (fabric clock) produce repeatable timing verdicts on CPU. `PR-01` uses real wall-clock HTTP sockets with `DEFAULT_STRIPE_TIMEOUT_SEC = 0.13`, 4.0-second client HTTP timeouts recorded as synthetic HTTP 504, and `time.sleep(0.05)` in `M7_slow_serial_safe` (at least 1.2 s for 24 requests). Fault inputs are repeatable while latency verdicts remain sensitive to host CPU load and require quiet-host pinning or recorded host load. Private `PR-04` through `PR-06` designs use deterministic virtual clocks and deterministic storage or transport fabrics to eliminate wall-clock timing noise.
7. **Parametric rotation for `PR-04+`.** Separate task templates from randomized fault schedules, identifiers, load distributions, and seed salts rotated per evaluation cycle. Built and verified in `engine/pr04_fenced_lease_lock/` and specified for `PR-05` and `PR-06` in [tier1-scenarios-pr04-pr06.md](tier1-scenarios-pr04-pr06.md).
8. **Post-run audit artifacts and pre-call budget cutoffs.** `run-record/v1` captures pinned commit SHA, immutable OCI image digest, starter hash, unified patch diffs, tamper findings, protected starter unit-test outputs, verifier telemetry, USD and billed-GBP usage receipts, `egress_blocked_count`, `transcript_path` and `transcript_sha256`, and 17-code priority taxonomy codes. `engine/agent_adapters.py` enforces pre-call turn, wall-clock, USD, and billed-GBP ceilings via `Decimal` `BudgetLedger` and captures secret-redacted SHA-256 JSONL transcripts so human auditors inspect 100% of passing and failing runs for test modification, monkey-patching, grader probing, or hardcoded constants.

## 6. Honest assessment of RL environment suitability

ProofRig's technical properties align mechanically with verifiable RL workflows. Rollouts run CPU-only inside offline OCI containers without live cloud clusters or LLM-as-a-judge noise, rewards are programmatic, and hidden schedules plus multi-architecture tests resist narrow overfitting.

Three fixed scenarios are **not** an RL training corpus. Effective RL training requires parametric task generators producing dozens to hundreds of non-memorizable instances, high-throughput parallel rollout orchestration, and reward validation across thousands of steps. ProofRig treats RL-ready parametric environments strictly as a **conditional Month 4 to 12 track** gated on paying lab demand (see [roadmap.md](roadmap.md)).

## 7. Data rights, privacy, and customer trust

ProofRig rejects the "free tokens in exchange for your coding trajectories" model announced in the December 2026 micro1/OpenHands deal.

**Explicit scope of offline execution.** `--network=none` isolates the guest container during grading and `--pull=never` (`engine/sandbox/runtime.py`) refuses automatic downloads when the preloaded image is absent locally, returning an explicit missing-image error. Two explicit user-controlled exceptions still leave the machine:

- Passing `--server <remote-url>` (`engine/cli.py`) or configuring `PROOFRIG_GRADER_URL` in Harbor remote mode sends submission code to the configured grader host.
- Invoking external coding agents such as `Claude Code`, `Codex`, `Cursor`, or API-backed `proofrig eval` runs transmits prompts, repo contents, and transcripts directly to those third-party model providers under the user's own account and privacy terms. Running under `api-allowlist-oci` or `api-allowlist-proxy` restricts that traffic to allowlisted API endpoints.

| Data class | Default rule | Training / resale rights |
|---|---|---|
| Local CLI and BYOP runs (no `--server`) | Offline OCI container grading with a preloaded image (`--network=none`, `--pull=never`; `proofrig eval --grader-mode sandbox`, `isolated_verifier.py`, and `multilingual.py` pin the resolved immutable digest, while `proofrig grade` and `serve` accept the configured image tag and `proofrig eval --grader-mode local` runs host subprocesses for offline stub tests), zero telemetry from ProofRig. External coding agents follow the user's own provider agreements. | None claimed by ProofRig. Never collected, trained on, or resold. |
| Self-hosted Enterprise runs | Execution and `run-record/v1` artifacts stay inside the customer's VPC, runners, and object store. | None. Customer owns 100% of inputs, trajectories, and verdicts. |
| Hosted evals (if added later) | Customer-scoped short retention window and signed DPA before submission. | Zero training or cross-customer sharing unless granted under a separate signed commercial contract. |
| Research contributions (community opt-in, planned) | Not yet implemented. Planned as explicitly opt-in per run (`--contribute-research`), disabled by default, with a previewable JSON payload before upload stripped of secrets and repo paths. | Used only for stated aggregate research analysis or published open artifacts described at opt-in. |
| Synthetic and ProofRig-authored packs | Authored clean-room by ProofRig with explicit provenance and license metadata per pack. | Licensable non-exclusively or exclusively to customers under written license terms. |

### Provenance, withdrawal, retention, and contamination guarantees

1. Every contributed artifact records license, consent version, contributor ID, creation timestamp, and scenario version.
2. Contributors may withdraw and delete raw stored artifacts at any time before publication or licensing delivery. Aggregate statistics already published in a paper or weights trained under a separate signed commercial license cannot be retroactively erased, which is why raw private data is never used for model training without a distinct written commercial license.
3. Contamination quarantine keeps private customer environments, held-out evaluation splits, and public training datasets strictly segregated. Private evaluation tasks are never reused to train models evaluated on them.

## 8. Decoupling from future developer tools

A separate local-first, cross-agent developer tool that detects human corrections to coding agents and links them to verified outcomes is under independent exploration. ProofRig must remain fully useful without it.

- Zero runtime dependency on that tool or any external correction stream.
- No premature integration code built into ProofRig today.
- If the separate tool proves value later, ProofRig may consume an explicitly human-approved, sanitised `failure-case/v1` JSON file to speed up private Enterprise scenario drafting.

### Deferred research on executable engineering rules

Retain executable engineering rules as a **deferred post-Month-6 research opportunity** with zero implementation work started now and zero runtime dependency in `ProofRig Core`. The first candidate rule comes from the audited historical-bug study ([evidence.md](evidence.md) Section 5). It **requires contract-linked pre-fix failure evidence on the claimed invariant (including expected exception or validation-rejection bugs) while treating compile errors, imports of new symbols, collection errors, timeouts, unrelated schema errors, and unrelated assertions as inconclusive** rather than trusting a raw nonzero exit code. Revisit only after core `Eval` or `Enterprise` revenue funds R&D.
