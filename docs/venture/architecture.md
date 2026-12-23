# ProofRig architecture, open-source boundary, and data rights

**Canonical source for system boundaries, open-vs-withheld splits, interoperability, anti-contamination, RL suitability, and data trust. Updated 23 December 2026 against reconciled `origin/main` (`54e5122`).**

One evaluation engine and versioned scenario library support three product lines. ProofRig does not build three separate runtimes or compete on generic agent execution frameworks.

## 1. One shared core and two-tier scenario supply

```text
   Tier 1: Flagship fault-injected          Tier 2: Environment Factory
   scenarios (PR-01..03, PR-04+)            (conditional on 20-fix PASS;
   hand-crafted/templated services,         reuses container/Harbor builders,
   >=2 valid archs, mutant/ablation         owns verifier hardening only)
                 \                                  /
                  +---------------+----------------+
                                  v
+----------------------------------------------------------------------+
|                          ProofRig Core                               |
|  - proofrig-pack/v1 (versioned scenario metadata & split rules)      |
|  - Fault-injected runnable environments (engine/pr01..pr03+)         |
|  - Mutation-verified graders & >=2 valid reference architectures     |
|  - Offline OCI runner (engine/sandbox/, --network=none)              |
|  - run-record/v1 (trajectory, patch, cost, tokens, failure code)     |
+------------------+------------------------+--------------------------+
                   |                        |
      +------------+--------+     +---------+------------+
      |                     |     |                      |
      v                     v     v                      v
ProofRig Learn        ProofRig Eval              ProofRig Enterprise
(browser replay,      (proofrig eval CLI/SDK,    (self-hosted runner,
 BYOP CLI,            Research Releases,         private org packs,
 invariant specs,     Days 31-90 Harbor/Inspect  model selection &
 expert challenges)   adapters, licensed packs)  deployment readiness)
```

| Layer | Responsibility | Distribution |
|---|---|---|
| `Tier 1 + Tier 2 Supply` | Tier 1 builds flagship fault-injected systems scenarios (`PR-01..03`, `PR-04+`). Tier 2 (gated on [environment-factory-validation.md](environment-factory-validation.md)) hardens historical bug fixes into reproducible repo-native tasks without rebuilding container scrapers. | Tier 1 commercial/withheld after `PR-01..03`; Tier 2 internal-first (see Section 4). |
| `ProofRig Core` | Versioned scenario packs, fault injection, black-box telemetry grading, isolated offline container execution, `run-record/v1` schema. | Split between open runtime and withheld evaluation packs (Section 3). |
| `ProofRig Learn` | Interactive browser replay for engineers, local BYOP starter pack export, invariant authoring, causal debriefs. | Free web replay for public reference scenarios; optional paid BYOP Pro (`£99/yr` [HYPOTHESIS]). |
| `ProofRig Eval` | Reproducible CLI/SDK running arbitrary coding agents against versioned packs, published research studies, Days 31 to 90 adapters, and licensed held-out packs. | Open-source CLI/SDK/adapters; commercial annual licenses for private held-out packs and custom evaluations. |
| `ProofRig Enterprise` | Private packs derived from an organisation's approved repositories, incidents, and requirements, executed inside the customer's own perimeter. | Self-hosted runner license plus private pack authoring (`£35k to £45k/yr` [HYPOTHESIS]). |

## 2. Actual repository state reconciliation (`origin/main` `54e5122`)

| Component | Status on `feat/roadmap-section3-and-eval` | Concrete files / known gaps |
|---|---|---|
| `PR-01` Checkout & pool collapse | Hardened & verified | `engine/pr01_checkout/` (SQLite WAL pool, localhost Stripe mock, 8 mutants `M0..M7`, 2 valid architectures `V1_outbox` and `V2_async_saga`, 3 schedules, `verify_zero_leakage()`). `grade_spec_across_mutants()` shuffles all duplicated `(implementation, schedule)` pairs without short-circuiting, computes `consistent`, and serializes it through `engine/sandbox/worker.py`. Uses real wall-clock sockets (`M7_slow_serial_safe` sleeps 50 ms per request, taking at least 1.2 s for 24 requests). |
| `PR-02` LLM batcher & KV cache | Hardened & verified | `engine/pr02_llm_batcher/` (virtual-clock CPU token kernel and KV block pool, early EOS stops, 11 mutants `M0..M10`, 2 valid architectures, 3 schedules, 6 single-invariant ablations, shuffled non-short-circuiting duplicate-replay spec grading with `consistent`, and `verify_zero_leakage()` enforced fail-closed in `engine/api.py`). |
| `PR-03` Distributed checkpoint fan-out | Hardened & verified | `engine/pr03_checkpoint_fanout/` (8-worker disk fabric, fabric-clock transfer accounting, 16 SHA-256 chunks, 8 mutants `M0..M7`, 2 valid architectures, 3 schedules, authenticated `(st_dev, st_ino)` provenance, shuffled non-short-circuiting duplicate-replay spec grading with `consistent` serialized through `engine/sandbox/worker.py`, and `verify_zero_leakage()`). |
| Local OCI sandbox runner | Hardened for local practice only | `engine/sandbox/runtime.py` & `worker.py` (Podman/Docker, `--network=none`, `--pull=never`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges:true`, `--user 65534:65534`, `python:3.14-slim`, OCI digest lookup, read-only starter unit-test runner, parallelized suite via `./scripts/test-sandbox`). **Remaining certified-eval gap:** stages grader package and submission into the same container and Python interpreter; trusted out-of-container verifier remains a Days 31 to 90 gate (Section 5). |
| Local Grader HTTP API, BYOP CLI, `proofrig-pack/v1`, `proofrig eval`, & `run-record/v1` | Built & verified (Section 3 complete) | `engine/api.py` (fail-closed `verify_zero_leakage()` registry gate), `engine/cli.py` (`init`, `grade`, `pack`, `eval`, `serve`), `engine/pack.py` (`proofrig-pack/v1` open-vs-withheld split & validator), `engine/run_record.py` (`run-record/v1` JSONL & 17-code priority taxonomy), `engine/eval_runner.py` (protected starter tests, tamper/cheat detection, cost/turn/time caps, offline stub + live Podman E2E tests in `tests/test_eval_and_packs.py`). |
| Interactive web UI | Shipped & reconciled (`#1` to `#5`) | `apps/web/` (TanStack Start, React 19, Cloudflare Workers, self-hosted Instrument Sans and Paper Mono fonts, neutral hairline UI `#1`, incident-first review replay `#3`, progressive starter download `/api/starter/<slug>`, parallel CI `#4`, and live grading against local Litestar Grader API). |
| Research Release #1 execution | Planned, not yet executed | Protocol in [research-release-1.md](research-release-1.md); requires explicit founder approval before paid API runs or publication. |
| Trusted out-of-container verifier | Not yet built | Hard gate in Days 31 to 90 before certified private evaluations, public leaderboards, or commercial lab delivery (Section 5). |
| Public open-vs-private repo split | Pack format shipped; git repo split pending | `proofrig-pack/v1` cleanly separates open starter packs from withheld manifests; split the public OSS git repository before any public release (Section 3). |
| Parametric fault-seed rotation | Not yet built | Needed for contamination-resistant `PR-04+` packs and any future RL training work. |
| Harbor / Inspect / `verifiers` adapters | Not yet built | Harbor and Inspect scheduled for Days 31 to 90; `verifiers` conditional Month 4+. |
| Environment Factory pipeline | Manual study audited; validation designed | Local manual study audited in [evidence.md](evidence.md) Section 5; bounded 20-fix validation protocol in [environment-factory-validation.md](environment-factory-validation.md). Not built yet. |
| Executable engineering rules | Deferred research, not started | First candidate rule noted (verified behavioral pre-fix failure rather than raw nonzero exit codes). Zero build work started. |

## 3. Open-source vs withheld boundary

The current monorepo stores starter exporters (`starter.py`), withheld fault schedules, defective mutants, and reference implementations (`grader.py`, `implementations.py`) in one repository. Making this repository public as-is would leak every withheld schedule and mutant into search indexes and pre-training corpora immediately.

Split the repository before any public open-source release.

| Open-source (Apache-2.0 or MIT) | Strictly withheld / private registry |
|---|---|
| `proofrig` CLI & Python SDK (`init`, `grade`, `eval`, `serve`). | Held-out evaluation splits (`PR-04+` and all future certified benchmarks). |
| `engine/sandbox/` hardened OCI container runner and worker protocol. | Withheld fault schedules, crash injection sequences, and rotating parametric seeds/salts. |
| `proofrig-pack/v1` and `run-record/v1` JSON schemas and validation tooling. | Hidden mutant batteries used for certified `kind=spec` grading. |
| Thin adapters for Harbor and UK AISI Inspect AI (Days 31 to 90), plus Prime Intellect `verifiers` if pulled (Month 4+). | Commercial frontier-lab packs and exclusive contracted environments. |
| Local `visible_dev` runner and zero-leakage starter verification checks. | Customer-private enterprise packs derived from internal repositories and postmortems. |
| Public Reference Split (`PR-01..03` starter repos, plus published write-up artifacts after Research Release #1). | Exact private grading keys and unreleased anti-cheat fixtures. |

`PR-01`, `PR-02`, and `PR-03` move permanently to the Public Reference Split once Research Release #1 publishes findings about them. No published scenario may remain inside a certified held-out score.

## 4. Interoperability over reinvention

ProofRig does not build another universal container orchestrator or multi-domain benchmark runner. Wrap ProofRig packs as thin adapters into existing evaluation ecosystems.

1. **[Harbor](https://www.harborframework.com/)** (Days 31 to 90, powering [Terminal-Bench](https://www.tbench.ai/)): package ProofRig packs with Harbor task specs (`instruction.md`, pinned container definition, verifier script returning binary/structured rewards) so existing `harbor run` fleets execute ProofRig tasks unchanged.
2. **[UK AISI Inspect AI](https://inspect.aisi.org.uk/)** (Days 31 to 90): expose a thin Inspect `Task` / `Solver` / `Scorer` adapter for teams and safety institutes standardizing on `inspect eval` logs and Docker sandboxes.
3. **[Prime Intellect `verifiers`](https://github.com/PrimeIntellect-ai/verifiers)** (conditional Month 4+): build only if paying lab or RL customers request it.

ProofRig owns the scenario contract, fault injection, mutation-verified grader, and provenance checks. Existing frameworks own fleet scheduling, retry queues, and cloud container orchestration at scale.

### Environment Factory boundary (reuse vs own) and distribution decision

If [environment-factory-validation.md](environment-factory-validation.md) passes, the Environment Factory reuses existing repository containerization, Harbor packaging, and NOP/Oracle validation patterns (`SWE-gen`, `RepoLaunch`, `SWE-benchify`) plus structured per-language test parsers. ProofRig builds clean baselines from `base_sha` plus allowlisted build edits (not `SWE-gen`'s Reversed Baseline) and owns only the **Verifier-Hardening and Admission Layer**.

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
| Staged hybrid inside `proofrig` | Run internally during the 20-fix validation (Days 36 to 60). If it passes, use it internally as ProofRig's Tier-2 hardening engine (Months 3 to 6). Expose one focused subcommand inside the existing `proofrig` CLI (proposed Apache-2.0 or MIT license; no tracked `LICENSE` file in this checkout yet) for local test-gap auditing and repo hardening **only after** `PASS` on the 20-fix experiment **and** `>= 2` external teams or paid Enterprise design partners running it unaided. | **Recommended.** Keep Tier-1 flagship fault-injected packs (`PR-04+`), rotating parametric seeds, hidden mutant batteries, and certified out-of-container verifiers strictly withheld/commercial. |

## 5. Isolation, anti-leakage, and anti-reward-hacking controls

### Required separation between local practice and certified grading

On `origin/main` (`54e5122`), `engine/sandbox/runtime.py:259-296,349` stages the scenario package alongside the submission, and `engine/sandbox/worker.py:124-146` loads both into the same Python interpreter. That protects the *host* OS and network during local BYOP practice, but it **does not** protect withheld-grader confidentiality or verdict integrity against an adversarial submission (a malicious `spec.py` or `fix.py` could inspect loaded modules, monkey-patch the grader, or read mounted scenario files).

Before any **certified evaluation, public benchmark leaderboard, or commercial lab delivery** (scheduled Days 31 to 90), implement a **trusted out-of-container grading boundary**:
- Untrusted `fix.py` runs inside a guest container containing only the starter codebase, communicating over a narrow socket/HTTP wire protocol with the trusted fault injector and verifier running outside the guest filesystem and memory.
- Untrusted `spec.py` runs inside a separate guest container that receives only serialized `ObservableTelemetry` records over stdin/IPC and returns boolean verdicts, with zero grader or mutant source mounted.
- Host-side process orchestration computes the final verdict and signs `run-record/v1` receipts outside guest memory.

Research Release #1 (internal diagnostic study run by ProofRig on ProofRig-operated infrastructure) may run on the hardened single-container sandbox **only** if **100% of passing and failing diffs and transcripts** are audited and the report explicitly discloses that confidentiality and verdict-integrity isolation are **not** yet out-of-container.

### Scenario quality controls ("verifier for verifiers")

1. **Zero-leakage starter packs (enforced fail-closed):** `PR-01`, `PR-02`, and `PR-03` implement `verify_zero_leakage()`, and `engine/api.py`, `engine/pack.py`, and `engine/cli.py` fail closed if any registered scenario omits it. `.git` history is stripped before launching any agent.
2. **Offline, least-privilege sandbox grading (with explicit execution boundaries):**
   - `proofrig eval --grader-mode sandbox` executes both protected starter unit tests and engine grading inside offline OCI containers pinned to the resolved immutable image digest under `--network=none`, `--pull=never`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges:true`, `--user 65534:65534`, bounded memory/CPU/PIDs, read-only bind mounts (`ro,Z` under enforcing SELinux), and fresh `tmpfs` `/tmp`.
   - Ordinary BYOP `proofrig grade` and the local HTTP Grader API (`engine/api.py`) run the same `--network=none` and `--pull=never` OCI container flags against the configured image reference (mutable tag unless the caller specifies a digest).
   - `proofrig eval --grader-mode local` runs verification in isolated local host Python subprocesses for fast offline stub testing, not OCI isolation.
   - The coding-agent phase in `engine/eval_runner.py` currently runs as a local host subprocess (`--coding-network-policy` records declared provenance only and does not enforce firewall egress rules yet); isolated coding-phase network egress restricted to the assigned model API endpoint remains a Release #1 preflight requirement before paid execution.
3. **Multiple valid solution architectures (`>= 2`):** Every Tier-1 flagship scenario (`PR-01..03`, `PR-04+`) accepts at least two structurally distinct valid designs (`V1_outbox` vs `V2_async_saga` in `PR-01`, recompute vs host-RAM KV swap in `PR-02`, spanning tree vs bitfield swarm in `PR-03`).
4. **Mutation-verified graders and single-invariant ablations (Tier 1):** Every Tier-1 flagship scenario ships calibrated defective mutants (`8`, `11`, and `8` across `PR-01..03`). Removing any single required invariant must fail grading by allowing a specific mutant to pass. Tier-2 Environment Factory tasks use separate admission criteria in [environment-factory-validation.md](environment-factory-validation.md) (at least one surviving variant, one retained killing probe, behavior-preserving checks, ablation, and Role 3/4 alternative-solution auditing).
5. **Shuffled, non-short-circuiting spec grading and `consistent` parity (enforced across `PR-01..03`):** `PR-01`, `PR-02`, and `PR-03` duplicate and shuffle every `(implementation, schedule)` telemetry record, evaluate every record without short-circuiting, require identical verdicts on every duplicate before setting `consistent = True`, and serialize `consistent` through `engine/sandbox/worker.py`. `PR-03` authenticates delivered chunk `(st_dev, st_ino)` provenance against the fabric ledger.
6. **Repeatability vs host timing:** `PR-02` (virtual clock) and `PR-03` (fabric clock) produce repeatable timing verdicts on CPU. `PR-01` uses real wall-clock HTTP sockets and `time.sleep(0.05)` in `M7_slow_serial_safe` (at least 1.2 s for 24 requests), so fault inputs are repeatable while latency verdicts remain sensitive to host CPU load and require quiet-host pinning or recorded host load.
7. **Parametric rotation for `PR-04+`:** Separate task templates from randomized fault schedules, identifiers, load distributions, and seed salts rotated per evaluation cycle.
8. **Post-run audit artifacts:** `run-record/v1` currently captures pinned commit SHA, immutable OCI image digest, starter hash, unified patch diffs, tamper findings, protected starter unit-test outputs, verifier telemetry, usage/cost receipts, and priority-ordered taxonomy codes. Full per-turn command and tool transcript capture inside real coding-agent adapters (alongside actual billed-GBP cap enforcement) remains a Release #1 preflight requirement before paid execution so human auditors inspect 100% of passing and failing runs for test modification, monkey-patching, harness probing, or hardcoded constants.

## 6. Honest assessment of RL environment suitability

ProofRig's technical properties align mechanically with verifiable RL workflows. Rollouts run CPU-only inside offline OCI containers without live cloud clusters or LLM-as-a-judge noise, rewards are programmatic, and hidden schedules plus multi-architecture tests resist narrow overfitting.

Three fixed scenarios are **not** an RL training corpus. Effective RL training requires parametric task generators producing dozens to hundreds of non-memorizable instances, high-throughput parallel rollout orchestration, and reward validation across thousands of steps. ProofRig treats RL-ready parametric environments strictly as a **conditional Month 4 to 12 track** gated on paying lab demand (see [roadmap.md](roadmap.md)).

## 7. Data rights, privacy, and customer trust

ProofRig rejects the "free tokens in exchange for your coding trajectories" model announced in the December 2026 micro1/OpenHands deal.

**Explicit scope of offline execution:** `--network=none` isolates the guest container during execution and `--pull=never` (`engine/sandbox/runtime.py`) refuses automatic downloads when the preloaded image is absent locally, returning an explicit missing-image error. Two explicit user-controlled exceptions still leave the machine:
- Passing `--server <remote-url>` (`engine/cli.py`) sends submission code to the configured grader host.
- Invoking external coding agents (`Claude Code`, `Codex`, `Cursor`, or API-backed `proofrig eval` runs) transmits prompts, repo contents, and transcripts directly to those third-party model providers under the user's own account and privacy terms.

| Data class | Default rule | Training / resale rights |
|---|---|---|
| Local CLI & BYOP runs (no `--server`) | Offline OCI container grading with a preloaded image (`--network=none`, `--pull=never`; `proofrig eval --grader-mode sandbox` pins the resolved immutable digest, while `proofrig grade` and `serve` accept the configured image tag and `proofrig eval --grader-mode local` runs host subprocesses for offline stub tests), zero telemetry from ProofRig. External coding agents follow the user's own provider agreements. | None claimed by ProofRig. Never collected, trained on, or resold. |
| Self-hosted Enterprise runs | Execution and `run-record/v1` artifacts stay inside the customer's VPC, runners, and object store. | None. Customer owns 100% of inputs, trajectories, and verdicts. |
| Hosted evals (if added later) | Customer-scoped short retention window and signed DPA before submission. | Zero training or cross-customer sharing unless granted under a separate signed commercial contract. |
| Research contributions (community opt-in, planned) | Not yet implemented. Planned as explicitly opt-in per run (`--contribute-research`), disabled by default, with a previewable JSON payload before upload stripped of secrets and repo paths. | Used only for stated aggregate research analysis or published open artifacts described at opt-in. |
| Synthetic & ProofRig-authored packs | Authored clean-room by ProofRig with explicit provenance and license metadata per pack. | Licensable non-exclusively or exclusively to customers under written license terms. |

**Provenance, withdrawal, retention, and contamination guarantees:**
1. Every contributed artifact records license, consent version, contributor ID, creation timestamp, and scenario version.
2. Contributors may withdraw and delete raw stored artifacts at any time before publication or licensing delivery. Aggregate statistics already published in a paper or weights trained under a separate signed commercial license cannot be retroactively erased, which is why raw private data is never used for model training without a distinct written commercial license.
3. Contamination quarantine keeps private customer environments, held-out evaluation splits, and public training datasets strictly segregated. Private evaluation tasks are never reused to train models evaluated on them.

## 8. Decoupling from future developer tools

A separate local-first, cross-agent developer tool that detects human corrections to coding agents and links them to verified outcomes is under independent exploration. ProofRig must remain fully useful without it.

- Zero runtime dependency on that tool or any external correction stream.
- No premature integration code built into ProofRig today.
- If the separate tool proves value later, ProofRig may consume an explicitly human-approved, sanitised `failure-case/v1` JSON file to speed up private Enterprise scenario drafting.

### Deferred research: Executable engineering rules

Retain executable engineering rules as a **deferred post-Month-6 research opportunity** with zero implementation work started now and zero runtime dependency in `ProofRig Core`. The first candidate rule comes from the audited historical-bug study ([evidence.md](evidence.md) Section 5). It **requires contract-linked pre-fix failure evidence on the claimed invariant (including expected exception or validation-rejection bugs) while treating compile errors, imports of new symbols, collection errors, timeouts, unrelated schema errors, and unrelated assertions as inconclusive** rather than trusting a raw nonzero exit code. Revisit only after core `Eval` or `Enterprise` revenue funds R&D.
