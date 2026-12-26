# ProofRig architecture, open-source boundary, and data rights

Canonical source for system boundaries, open-vs-withheld splits, interoperability, anti-contamination, RL suitability, and data trust. Updated 26 December 2026 against reconciled `origin/main` (`10df640`, PRs `#1` through `#18`).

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
|  - Offline OCI runner & grader image (engine/sandbox/, packaging/)   |
|  - Allowlisted coding egress & metered adapters (coding_sandbox.py,  |
|    agent_adapters.py) + OAP scorer (oap_scorer.py)                   |
|  - run-record/v1 (trajectory, patch, cost, tokens, failure code)     |
+------------------+------------------------+--------------------------+
                   |                        |
      +------------+--------+     +---------+------------+
      |                     |     |                      |
      v                     v     v                      v
ProofRig Learn        ProofRig Eval              ProofRig Enterprise
(browser replay,      (proofrig eval CLI/SDK,    (self-hosted runner,
 BYOP CLI,            Research Releases,         private org packs,
 invariant specs,     OAP scorer, Days 31-90     model selection &
 expert challenges)   Harbor/Inspect adapters)   deployment readiness)
```

| Layer | Responsibility | Distribution |
|---|---|---|
| `Tier 1 + Tier 2 Supply` | Tier 1 builds flagship fault-injected systems scenarios (`PR-01..03`, `PR-04+`). Tier 2 (gated on [environment-factory-validation.md](environment-factory-validation.md)) hardens historical bug fixes into reproducible repo-native tasks without rebuilding container scrapers. | Tier 1 commercial or withheld after `PR-01..03`. Tier 2 internal-first (see Section 4). |
| `ProofRig Core` | Versioned scenario packs, fault injection, black-box telemetry grading, isolated offline container execution, allowlisted coding egress, metered adapters, `oap.plugin.v1` scoring, and `run-record/v1` schema. | Split between open runtime and withheld evaluation packs (Section 3). |
| `ProofRig Learn` | Interactive browser replay for engineers, local BYOP starter pack export, invariant authoring, and causal debriefs. | Free web replay for public reference scenarios. Optional paid BYOP Pro (`£99/yr` [HYPOTHESIS]). |
| `ProofRig Eval` | Reproducible CLI and SDK running arbitrary coding agents against versioned packs, published research studies, `oap.plugin.v1` scoring, Days 31 to 90 Harbor and Inspect adapters, and licensed held-out packs. | Open-source CLI, SDK, and adapters. Commercial annual licenses for private held-out packs and custom evaluations. |
| `ProofRig Enterprise` | Private packs derived from an organisation's approved repositories, incidents, and requirements, executed inside the customer's own perimeter. | Self-hosted runner license plus private pack authoring (`£35k to £45k/yr` [HYPOTHESIS]). |

## 2. Actual repository state reconciliation (`origin/main` `10df640`)

| Component | Status on `origin/main` (`10df640`) | Concrete files and known gaps |
|---|---|---|
| `PR-01` Checkout and pool collapse | Hardened and verified (`#7`, `#15`) | `engine/pr01_checkout/` ships a SQLite WAL pool, localhost Stripe mock, 8 mutants `M0..M7`, 2 valid architectures (`V1_outbox` and `V2_async_saga`), 3 schedules, and `verify_zero_leakage()`. `grade_spec_across_mutants()` shuffles duplicated `(implementation, schedule)` pairs without short-circuiting, computes `consistent`, and serializes it through `engine/sandbox/worker.py`. PR `#15` widened Stripe timeout headroom (`DEFAULT_STRIPE_TIMEOUT_SEC = 0.13`, `slow_latency_sec = 0.085`, `capture_then_timeout_delay_sec = 0.16`), recorded 4.0-second client HTTP timeouts as synthetic HTTP 504 (keeping 15.0 s headroom only for `M7_slow_serial_safe`), and added `tests/test_pr01_hardening.py`. Uses real wall-clock sockets (`M7_slow_serial_safe` sleeps 50 ms per request). |
| `PR-02` LLM batcher and KV cache | Hardened and verified (`#7`) | `engine/pr02_llm_batcher/` ships a virtual-clock CPU token kernel and KV block pool, early EOS stops, 11 mutants `M0..M10`, 2 valid architectures, 3 schedules, 6 single-invariant ablations, shuffled non-short-circuiting duplicate-replay spec grading with `consistent`, and `verify_zero_leakage()` enforced fail-closed in `engine/api.py`. |
| `PR-03` Distributed checkpoint fan-out | Hardened and verified (`#7`) | `engine/pr03_checkpoint_fanout/` ships an 8-worker disk fabric, fabric-clock transfer accounting, 16 SHA-256 chunks, 8 mutants `M0..M7`, 2 valid architectures, 3 schedules, authenticated `(st_dev, st_ino)` provenance, shuffled non-short-circuiting duplicate-replay spec grading with `consistent` serialized through `engine/sandbox/worker.py`, and `verify_zero_leakage()`. |
| Local OCI sandbox runner and grader image | Hardened for local practice only (`#7`, `#18`) | `engine/sandbox/runtime.py` and `worker.py` enforce Podman or Docker isolation (`--network=none`, `--pull=never`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges:true`, `--user 65534:65534`, OCI digest lookup, read-only starter unit-test runner, `./scripts/test-sandbox`). PR `#18` adds `packaging/grader.Containerfile` (non-root Python 3.14 UID 10001) and `scripts/build-grader-image`. **Remaining certified-eval gap.** The runner still stages the grader package and submission in one container and Python interpreter. A trusted out-of-container verifier remains a Days 31 to 90 gate (Section 5). |
| Local Grader HTTP API, BYOP CLI, `proofrig-pack/v1`, `proofrig eval`, `run-record/v1`, and OAP scorer | Shipped and verified (`#5`, `#7`, `#16`) | `engine/api.py`, `engine/cli.py` (`init`, `grade`, `pack`, `eval`, `oap-score`, `serve`), `engine/pack.py`, `engine/run_record.py`, `engine/eval_runner.py`, and `engine/oap_scorer.py` (`proofrig oap-score` and `proofrig-oap-scorer`, documented in `docs/OAP_INTEGRATION.md`, verified in `tests/test_eval_and_packs.py`, `tests/test_oap_scorer.py`, and `tests/test_oap_live_cli.py`). |
| Coding-phase egress isolation, metered pre-call adapters, SHA-256 transcripts, and public open repo exporter | Shipped and verified (`#17`) | `engine/coding_sandbox.py` implements fail-closed `ApiEgressProxy` SSRF allowlisting, `egress_blocked_count` audit logging, `api-allowlist-oci` (`--network=none --pull=never` container bridged via `:ro,z` UDS to a host `runcon -t spc_t` proxy on enforcing SELinux while keeping the container in `container_t`), and `api-allowlist-proxy`. `engine/agent_adapters.py` ships stdlib-only `MinimalCodingAgent`, `StreamJsonCliAdapter`, `Decimal` `BudgetLedger` pre-call turn/USD/GBP cutoffs, and SHA-256 `TranscriptWriter`. `engine/public_release.py` (`proofrig pack export-public-repo`) exports zero-leakage single-commit public repositories alongside `docs/venture/research-release-1-report-template.md` (`tests/test_release1_preflight.py`). |
| Research Release #1 reproducibility analysis | Added alongside report template (pending merge to `main`) | `engine/release1_analysis.py` and `scripts/analyze_release1.py` (`tests/test_release1_analysis.py`) validate `run-record/v1` JSONL inputs and regenerate Wilson 95% CI tables, incomplete-cell disclosures, and 17-code taxonomy summaries matching `docs/venture/research-release-1-report-template.md`. |
| Packaging, release CI, and Cloudflare deploy verification | Shipped and verified (`#18`) | `pyproject.toml` (`uv_build` wheel and sdist), `scripts/build-release` (`SOURCE_DATE_EPOCH`, `SHA256SUMS.txt`, `release-manifest.json`, `--verify-reproducible`), `scripts/check-web-deploy` (Build Output v1 parity, self-hosted font digests, credential-free `cf deploy --dry-run --prebuilt`), `.github/workflows/release.yml`, and `docs/DISTRIBUTION.md` (`tests/test_distribution.py`). |
| Interactive web UI and CI | Shipped and reconciled (`#1` through `#13`) | `apps/web/` (TanStack Start, React 19, Cloudflare Workers, self-hosted Instrument Sans and Paper Mono fonts, neutral hairline UI `#1`, incident-first review replay `#3`, starter download `/api/starter/<slug>`, parallel CI `#4`, live local grading `#5`, Playwright cache guard and `ubuntu-slim` lightweight CI jobs `#10`, CI hygiene checks and Dependabot `#11`, dependency updates `#12` and `#13`). |
| Research Release #1 paid execution | Pending founder approval and dry run | Protocol in [research-release-1.md](research-release-1.md). Requires explicit founder budget approval (Section 10 item #4) and a bounded 1-trial-per-scenario live dry run (item #5) before paid matrix runs or publication. |
| Trusted out-of-container verifier | Not yet built | Hard gate in Days 31 to 90 before certified private evaluations, public leaderboards, or commercial lab delivery (Section 5). |
| Parametric fault-seed rotation | Not yet built | Needed for contamination-resistant `PR-04+` packs and any future RL training work. |
| Harbor, UK AISI Inspect AI, and `verifiers` adapters | Not yet built | Harbor and Inspect are scheduled for Days 31 to 90. `verifiers` is conditional for Month 4+. |
| Multilingual offline OCI runner | Not yet built | `engine/sandbox/runtime.py` supports Python `pr01..pr03` only. Needed in Step 3 before the 20-fix Environment Factory cohort. |
| Environment Factory pipeline | Manual study audited; validation designed | Local manual study audited in [evidence.md](evidence.md) Section 5. Bounded 20-fix validation protocol lives in [environment-factory-validation.md](environment-factory-validation.md). Not built yet. |
| Executable engineering rules | Deferred research, not started | First candidate rule noted (verified behavioral pre-fix failure rather than raw nonzero exit codes). Zero build work started. |

## 3. Open-source vs withheld boundary

The development monorepo stores starter exporters (`starter.py`), withheld fault schedules, defective mutants, and reference implementations (`grader.py`, `implementations.py`) in one repository. Making this monorepo public as-is would leak every withheld schedule and mutant into search indexes and pre-training corpora immediately.

`engine/public_release.py` (`proofrig pack export-public-repo`) exports a standalone zero-leakage public open repository with one clean commit, `proofrig-pack/v1` open starter packs, public JSON schemas, `docs/research-release-1-report-template.md`, and a SHA-256 file inventory checked by `verify_public_release_tree()`. Never publish the private development monorepo directly.

| Open-source (Apache-2.0 or MIT) | Strictly withheld / private registry |
|---|---|
| `proofrig` CLI and Python SDK (`init`, `grade`, `eval`, `pack`, `oap-score`, `serve`). | Held-out evaluation splits (`PR-04+` and all future certified benchmarks). |
| `engine/sandbox/` hardened OCI container runner, `packaging/grader.Containerfile`, and worker protocol. | Withheld fault schedules, crash injection sequences, and rotating parametric seeds and salts. |
| `proofrig-pack/v1` and `run-record/v1` JSON schemas, validation tooling, and `engine/release1_analysis.py`. | Hidden mutant suites used for certified `kind=spec` grading. |
| `oap.plugin.v1` scorer (`engine/oap_scorer.py`), plus thin adapters for Harbor and UK AISI Inspect AI (Days 31 to 90) and Prime Intellect `verifiers` if pulled (Month 4+). | Commercial frontier-lab packs and exclusive contracted environments. |
| Local `visible_dev` runner and zero-leakage starter verification checks. | Customer-private enterprise packs derived from internal repositories and postmortems. |
| Public Reference Split (`PR-01..03` starter repos, plus published write-up artifacts after Research Release #1). | Exact private grading keys and unreleased anti-cheat fixtures. |

`PR-01`, `PR-02`, and `PR-03` move permanently to the Public Reference Split once Research Release #1 publishes findings about them. No published scenario may remain inside a certified held-out score.

## 4. Interoperability over reinvention

ProofRig does not build another universal container orchestrator or multi-domain benchmark runner. Wrap ProofRig packs as thin adapters into existing evaluation ecosystems.

1. **OAP (`oap.plugin.v1`, shipped in `#16`).** `engine/oap_scorer.py` (`proofrig oap-score` and `proofrig-oap-scorer`) scores `oap bench replay` candidate patches over JSON-over-stdio against withheld ProofRig schedules and maps `run-record/v1` onto `PASS`, `AMBIGUOUS`, and `FAIL`.
2. **[Harbor](https://www.harborframework.com/) (Days 31 to 90, powering [Terminal-Bench](https://www.tbench.ai/)).** Package ProofRig packs with Harbor task specs (`instruction.md`, pinned container definition, verifier script returning structured rewards) so existing `harbor run` fleets execute ProofRig tasks unchanged. Not built yet.
3. **[UK AISI Inspect AI](https://inspect.aisi.org.uk/) (Days 31 to 90).** Expose a thin Inspect `Task`, `Solver`, and `Scorer` adapter for teams and safety institutes standardizing on `inspect eval` logs and Docker sandboxes. Not built yet.
4. **[Prime Intellect `verifiers`](https://github.com/PrimeIntellect-ai/verifiers) (conditional Month 4+).** Build only if paying lab or RL customers request it.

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
| Staged hybrid inside `proofrig` | Run internally during the 20-fix validation (Days 36 to 60). If it passes, use it internally as ProofRig's Tier-2 hardening engine (Months 3 to 6). Expose one focused subcommand inside the existing `proofrig` CLI (proposed Apache-2.0 or MIT license; no tracked `LICENSE` file in this checkout yet) for local test-gap auditing and repo hardening **only after** `PASS` on the 20-fix experiment **and** `>= 2` external teams or paid Enterprise design partners running it unaided. | **Recommended.** Keep Tier-1 flagship fault-injected packs (`PR-04+`), rotating parametric seeds, hidden mutant suites, and certified out-of-container verifiers strictly withheld or commercial. |

## 5. Isolation, anti-leakage, and anti-reward-hacking controls

### Required separation between local practice and certified grading

On `origin/main` (`10df640`), `engine/sandbox/runtime.py` stages the scenario package alongside the submission, and `engine/sandbox/worker.py` loads both into the same Python interpreter. That protects the host OS and network during local BYOP practice, but it **does not** protect withheld-grader confidentiality or verdict integrity against an adversarial submission (a malicious `spec.py` or `fix.py` could inspect loaded modules, monkey-patch the grader, or read mounted scenario files).

Before any **certified evaluation, public benchmark leaderboard, or commercial lab delivery** (scheduled Days 31 to 90), implement a **trusted out-of-container grading boundary**:

- Untrusted `fix.py` runs inside a guest container containing only the starter codebase, communicating over a narrow socket or HTTP wire protocol with the trusted fault injector and verifier running outside the guest filesystem and memory.
- Untrusted `spec.py` runs inside a separate guest container that receives only serialized `ObservableTelemetry` records over stdin or IPC and returns boolean verdicts, with zero grader or mutant source mounted.
- Host-side process orchestration computes the final verdict and signs `run-record/v1` receipts outside guest memory.

Research Release #1 (internal diagnostic study run by ProofRig on ProofRig-operated infrastructure) may run on the hardened single-container sandbox **only** if **100% of passing and failing diffs and transcripts** are audited and the report explicitly discloses that confidentiality and verdict-integrity isolation are **not** yet out-of-container.

### Scenario quality controls ("verifier for verifiers")

1. **Zero-leakage starter packs and public open exports (enforced fail-closed).** `PR-01`, `PR-02`, and `PR-03` implement `verify_zero_leakage()`, and `engine/api.py`, `engine/pack.py`, `engine/cli.py`, and `engine/public_release.py` fail closed on any leakage or missing hook. `.git` history is stripped before launching any agent.
2. **Offline least-privilege grading and allowlisted coding-phase egress.**
   - `proofrig eval --grader-mode sandbox` executes both protected starter unit tests and engine grading inside offline OCI containers pinned to the resolved immutable image digest under `--network=none`, `--pull=never`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges:true`, `--user 65534:65534`, bounded memory, CPU, and PIDs, read-only bind mounts (`ro,Z` under enforcing SELinux), and fresh `tmpfs` `/tmp`.
   - Ordinary BYOP `proofrig grade` and the local HTTP Grader API (`engine/api.py`) run the same `--network=none` and `--pull=never` OCI container flags against the configured image reference (mutable tag unless the caller specifies a digest, such as `ghcr.io/mattpjohnston/proofrig-grader@sha256:...`).
   - `proofrig eval --grader-mode local` runs verification in isolated local host Python subprocesses for fast offline stub testing, not OCI isolation.
   - `engine/coding_sandbox.py` enforces coding-phase allowlist egress in `api-allowlist-oci` (`--network=none --pull=never` OCI container bridged over a host Unix domain socket mounted `:ro,z` to a host `ApiEgressProxy` launched under SELinux `runcon -t spc_t` while keeping the container confined in `container_t`) and `api-allowlist-proxy`, blocking private, link-local, CGNAT, and loopback IPs and recording every denied attempt in `egress_blocked_count`. Leaving `--coding-network-policy` at `unspecified` executes `--agent-cmd` as a host subprocess without egress filtering.
3. **Multiple valid solution architectures (`>= 2`).** Every Tier-1 flagship scenario (`PR-01..03`, `PR-04+`) accepts at least two structurally distinct valid designs (`V1_outbox` vs `V2_async_saga` in `PR-01`, recompute vs host-RAM KV swap in `PR-02`, spanning tree vs bitfield swarm in `PR-03`).
4. **Mutation-verified graders and single-invariant ablations (Tier 1).** Every Tier-1 flagship scenario ships calibrated defective mutants (`8`, `11`, and `8` across `PR-01..03`). Removing any single required invariant must fail grading by allowing a specific mutant to pass. Tier-2 Environment Factory tasks use separate admission criteria in [environment-factory-validation.md](environment-factory-validation.md) (at least one surviving variant, one retained killing probe, behavior-preserving checks, ablation, and Role 3/4 alternative-solution auditing).
5. **Shuffled, non-short-circuiting spec grading and `consistent` parity.** `PR-01`, `PR-02`, and `PR-03` duplicate and shuffle every `(implementation, schedule)` telemetry record, evaluate every record without short-circuiting, require identical verdicts on every duplicate before setting `consistent = True`, and serialize `consistent` through `engine/sandbox/worker.py`. `PR-03` authenticates delivered chunk `(st_dev, st_ino)` provenance against the fabric ledger.
6. **Repeatability vs host timing.** `PR-02` (virtual clock) and `PR-03` (fabric clock) produce repeatable timing verdicts on CPU. `PR-01` uses real wall-clock HTTP sockets with `DEFAULT_STRIPE_TIMEOUT_SEC = 0.13`, 4.0-second client HTTP timeouts recorded as synthetic HTTP 504, and `time.sleep(0.05)` in `M7_slow_serial_safe` (at least 1.2 s for 24 requests). Fault inputs are repeatable while latency verdicts remain sensitive to host CPU load and require quiet-host pinning or recorded host load.
7. **Parametric rotation for `PR-04+`.** Separate task templates from randomized fault schedules, identifiers, load distributions, and seed salts rotated per evaluation cycle. Not built yet.
8. **Post-run audit artifacts and pre-call budget cutoffs.** `run-record/v1` captures pinned commit SHA, immutable OCI image digest, starter hash, unified patch diffs, tamper findings, protected starter unit-test outputs, verifier telemetry, USD and billed-GBP usage receipts, `egress_blocked_count`, `transcript_path` and `transcript_sha256`, and 17-code priority taxonomy codes. `engine/agent_adapters.py` enforces pre-call turn, wall-clock, USD, and billed-GBP ceilings via `Decimal` `BudgetLedger` and captures secret-redacted SHA-256 JSONL transcripts so human auditors inspect 100% of passing and failing runs for test modification, monkey-patching, grader probing, or hardcoded constants.

## 6. Honest assessment of RL environment suitability

ProofRig's technical properties align mechanically with verifiable RL workflows. Rollouts run CPU-only inside offline OCI containers without live cloud clusters or LLM-as-a-judge noise, rewards are programmatic, and hidden schedules plus multi-architecture tests resist narrow overfitting.

Three fixed scenarios are **not** an RL training corpus. Effective RL training requires parametric task generators producing dozens to hundreds of non-memorizable instances, high-throughput parallel rollout orchestration, and reward validation across thousands of steps. ProofRig treats RL-ready parametric environments strictly as a **conditional Month 4 to 12 track** gated on paying lab demand (see [roadmap.md](roadmap.md)).

## 7. Data rights, privacy, and customer trust

ProofRig rejects the "free tokens in exchange for your coding trajectories" model announced in the December 2026 micro1/OpenHands deal.

**Explicit scope of offline execution.** `--network=none` isolates the guest container during grading and `--pull=never` (`engine/sandbox/runtime.py`) refuses automatic downloads when the preloaded image is absent locally, returning an explicit missing-image error. Two explicit user-controlled exceptions still leave the machine:

- Passing `--server <remote-url>` (`engine/cli.py`) sends submission code to the configured grader host.
- Invoking external coding agents (`Claude Code`, `Codex`, `Cursor`, or API-backed `proofrig eval` runs) transmits prompts, repo contents, and transcripts directly to those third-party model providers under the user's own account and privacy terms (restricted to allowlisted API endpoints when running under `api-allowlist-oci` or `api-allowlist-proxy`).

| Data class | Default rule | Training / resale rights |
|---|---|---|
| Local CLI and BYOP runs (no `--server`) | Offline OCI container grading with a preloaded image (`--network=none`, `--pull=never`; `proofrig eval --grader-mode sandbox` pins the resolved immutable digest, while `proofrig grade` and `serve` accept the configured image tag and `proofrig eval --grader-mode local` runs host subprocesses for offline stub tests), zero telemetry from ProofRig. External coding agents follow the user's own provider agreements. | None claimed by ProofRig. Never collected, trained on, or resold. |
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
