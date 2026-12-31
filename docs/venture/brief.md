# ProofRig: The independent proving ground for AI software engineering

**Updated 30 December 2026 | Expanded proving-ground strategy | Before Gate 0**

## Vision

**ProofRig is the independent proving ground for AI software engineering.**

Engineers, AI agents, and engineering organisations use ProofRig to demonstrate that software survives realistic production failures that ordinary tests miss. One evaluation engine and versioned scenario library support three product lines:

1. **ProofRig Learn:** Interactive browser replay, local BYOP workflow (`Claude Code`, `Codex`, `Cursor`), invariant authoring, and systems challenges for individual engineers.
2. **ProofRig Eval:** Reproducible CLI/SDK, audited research releases, shipped OAP, Harbor, and Inspect AI adapters (`#16`, `#24`, `#25`, `#34`), and licensed held-out packs comparing models, harnesses, and reasoning budgets under equivalent conditions.
3. **ProofRig Enterprise:** Self-hosted private qualification environments derived from an organisation's approved repositories, incidents, and requirements, executed inside the customer's own perimeter.

A gated **Environment Factory** would turn historical bug fixes into stronger evaluation tasks for `Eval` and `Enterprise`. It does not replace flagship fault-injected systems scenarios (`PR-01..03`, `PR-04+`) or split ProofRig into separate ventures.

Current execution centers on four concrete pillars:

1. **Verifier integrity.** Calibrated mutants, paired valid architectures, single-invariant ablations, rotating seeds, and out-of-container anti-tamper sealing.
2. **CPU-only deterministic fault simulation with real durable state.** Crashes, restarts, clock skew, stale leases, duplicate deliveries, and SQLite or WAL faults on a laptop or CI worker with no Kubernetes cluster.
3. **Deterministic CLI-first receipts with exit `3`.** Plain inspectable JSON and diffable receipts, a canary crash check (`proofrig suite --canary-crash`), and strict exit `3` (`UNDETERMINED`) on runner faults shipped in Spike 1 Part 1. The shared grader-audit runner lands in Spike 1 Part 2.
4. **Honest empirical lift over mechanical mutation baselines.** Direct comparison against `cargo-mutants --in-diff` and `Stryker --incremental` (planned in Spike 2 and Days 36 to 60), dropping claims that do not beat those baselines.

Canonical documents: [Evidence & economics](evidence.md) | [Architecture & data rights](architecture.md) | [Roadmap & kill criteria](roadmap.md) | [Research Release #1](research-release-1.md) | [Environment Factory validation](environment-factory-validation.md) | [Models](model/README.md) | [Experiment ledger](experiments/ledger.tsv) | [PR-01 grader](../../engine/pr01_checkout/grader.py)

## Five core assumptions

1. OpenAI stopped reporting `SWE-bench Verified` in February 2026 because of pre-training contamination and flawed narrow tests. [VERIFIED: https://openai.com/index/why-we-no-longer-evaluate-swe-bench-verified/, 2026-12-22] Separately, [OpenAI's SWE-bench Pro audit](https://openai.com/index/separating-signal-from-noise-coding-evaluations/) flagged flaws in `SWE-bench Pro`, and [Anthropic's 52-engineer study](https://www.anthropic.com/research/AI-assistance-coding-skills) found `50%` versus `67%` **overall quiz scores** (debugging showed the largest sub-score gap) with AI assistance.
2. micro1 agreed on 21 December 2026 to acquire OpenHands for over `$100 million`, including retention packages, citing real-world agent trajectories, evaluation tooling, research talent, and open-source distribution. [VERIFIED: https://www.micro1.ai/blog/micro1-acquires-openhands, 2026-12-22] Competitors tracked in [evidence.md](evidence.md) Section 2 already include generic eval runners (`Harbor`, `Inspect AI`, `Promptfoo`, `Braintrust`), code-review practice (`DiffDojo`), and outage investigation (`rca.gg`). This establishes one buyer's agreement, not ProofRig demand or pricing power.
3. `TryHackMe Ltd` (Companies House `11673275`) reached `£20.34M` FY2025 turnover, `£2.91M` PBT, and `50` staff in its [FY2025 filing history](https://find-and-update.company-information.service.gov.uk/company/11673275/filing-history). [VERIFIED: https://find-and-update.company-information.service.gov.uk/company/11673275, 2026-12-22] TryHackMe states it has never taken outside funding ([TryHackMe careers](https://careers.tryhackme.com/jobs/8613703-financial-controller)). Separately, in [expanded_economics.py](model/expanded_economics.py) (mid-year average counts, recurring-only revenue, progressive English 2026/27 dividend tax taper, zero BADR claimed), `10-FTE` recurring break-evens are `£6.05M` closing `RecARR` (`£1.00M` `DivNet`) and `£6.09M` (`£10.0M` `PersCGT`). In preserved [economics.py](model/economics.py), 25-FTE B2C-heavy break-evens are `£8.58M` and `£8.68M` closing-count ARR.
4. Publishing Research Release #1 across the deliberately selected `PR-01..03` diagnostic trio with an open-source `proofrig eval` CLI and live `ProofRig Learn` companion (followed by Harbor/Inspect adapters in Days 31 to 90) will earn qualified inbound interest from eval leads and engineering leaders without paid marketing. [UNVERIFIED — FIRST TEST]
5. Frontier labs, agent-harness teams, or enterprise engineering organisations will pay recurring licenses or pilot fees (`£6k to £90k/yr` recurring B2B or `£99/yr` BYOP Learn) at renewal rates and pack-authoring margins sufficient to sustain an independent, revenue-funded business without hiring ahead of cash flow. [UNVERIFIED — FIRST TEST]

## Evidence so far (`main` `23cae5c`, PRs `#1` through `#71`)

- **Six Tier-1 scenarios built, plus `PR-08` Part 1 merged in `#71`:** `PR-01` (`8` mutants, `2` valid; real wall-clock sockets), `PR-02 v1` (`11` mutants, `2` valid; virtual clock; `v0` discarded), and `PR-03` (`8` mutants, `2` valid; fabric clock and `(st_dev, st_ino)` provenance) are hardened with out-of-container grading across Track A and Track B (`#23`, `#33`, `#44`), made the default in `#45`. Private `PR-04`, `PR-05`, and `PR-06` engines, seed rotation, out-of-container verifiers, and dynamic pack discovery merged in `#47` through `#49`, `#55` through `#59`, and `#62` through `#64`. Wave 8 (`#65` through `#68`) added `PR-07..10` specs, probe cleanup, adapter leak scans, Harbor redaction, and `--seed-salt` rotation. PR `#70` (`7691309`) updated mutation baselines, exit `3`, and receipt boundaries. `PR-08` Part 1 (`engine/pr08_durable_dag_orchestrator/`, 9 mutants, 2 valid architectures, 5 exact ablations, zero-leakage starter, unified SQLite output triggers) merged in `#71` (`23cae5c`), with minor non-blockers tracked in `#72`.
- **Blind spot checks (`n = 1` per family, `ledger.tsv`, diagnostic selection only):** Unguided `gpt-6.3-astra` and `gemini-helium` both passed visible checks across all three scenarios yet both failed the hard withheld fault in every scenario (`PR-01` `2/2` orphaned charges on `crash_restart`; `PR-02 v1` `254.8 ms` / `341.0 ms` short TTFT vs `40 ms` SLA and sub-`5,000 tok/s`; `PR-03` `16,187.5 ms` / `320,250.0 ms` vs `5,000 ms` straggler SLA).
- **Local practice sandbox, Litestar API, parallel CI, and incident-first web workflow reconciled:** `--network=none` and `--pull=never` OCI sandbox (`engine/sandbox/`, verified via `./scripts/test-sandbox`, defaulting to out-of-container grading across `PR-01..03` Track A and Track B with opt-in legacy `in-container` mode), Python 3.14 + Litestar 2.25.0 Grader HTTP API (`engine/api.py`, PR `#5`), BYOP and eval CLI (`engine/cli.py`), parallel CI lanes (PR `#4`), and TanStack Start incident-first review replay UI (`apps/web/`, PR `#1` and `#3`).
- **Hardened UK economics reconciled:** `expanded_economics.py` separates `RecARR` from one-off exclusive packs, uses mid-year average counts and exact English 2026/27 dividend tax bands (a `£6,097` dividend adds `£3,034` of net cash at a `£120,000` salary), and shows premature 6-FTE hiring burns cash (`Y3` `-£0.27M` FCF; `6-FTE Bear` `-£0.12M` FCF), while `3-FTE Bear` (`£0.86M` `RecARR`) earns `+£0.27M` EBITDA and `+£0.15M` FCF. `Y5 Boutique` (`10 FTE`, `£3.31M` `RecARR`) yields `£0.44M` `DivNet` and `Y5 Scale` (`16 FTE`, `£5.90M` `RecARR`) yields `£0.79M` `DivNet` (below `£1M`).
- **Environment Factory manual study reviewed (`/Users/matt/environment-factory-study/`, see [evidence.md](evidence.md) Section 5):** External Mac-local receipts (not yet archived in this repo or reproduced on `ws`) cover 10 manual cases in the founder's own `baro`, `cede`, and `f1-strategy-lab` repos (`6` unchanged-signature exact pairs, `1` signature-adapted `baro cf242a7`, `1` needing build-repair commit `f12f243` after `baro f5052e2`, `2` screened out for hardware/OS coupling). Naive test transplants failed on wording, imports, or unrelated schema errors rather than target behavior. Seven of eight hand-authored partial variants escaped selected single-test filters, proving nothing yet about automation, full-suite escapes, or false positives against valid alternatives.

## Current-stage boundaries (until core pillars have traction)

Permanent trust refusals:

1. No "free tokens in exchange for coding trajectories" data-brokerage model.
2. No LLM-as-judge shortcuts replacing deterministic core grading.

Conditional stage gates:

1. No public leaderboard before `>= 15` non-contaminated scenarios (including independently selected tasks), trusted out-of-container grading, `k >= 5` trials, and passing plus failing audits exist.
2. No hiring ahead of cash flow, no Enterprise SSO or SOC2 buildout before `>= 2` paid design partners commit, and no subsidised hosted-B2C LLM inference before organic `BYOP` retention holds.

Five adjacent spaces deferred today rather than permanently closed off (all eligible for in-house expansion after core pillars gain traction; see the last section below):

1. Agent runners and benchmark formats competing with Harbor, Inspect AI, or OpenHands.
2. Real-world repository and issue corpora (skip generic scraped SWE-bench clones today; build verifier-hardened corpora later).
3. Optional rubric or model-assisted review layers alongside Braintrust, Promptfoo, and LangSmith.
4. Multi-node and cluster-scale fault orchestration competing with `SREGym`, `ITBench`, `AIOpsLab`, and Jepsen.
5. In-house custom enterprise and RL environment production competing with HUD, Mechanize, and Fleet AI.

Other out-of-scope items today: live hiring/ATS interview IDEs competing with CodeSignal, HackerRank, or CoderPad, premature integrations with external correction tools, and executable engineering rules (deferred post-Month-6 research).

## Expansion recommendations

| Product line / track | Recommendation | Evidence & material disagreement with proposed direction |
|---|---|---|
| **ProofRig Eval Phase 1** (grader hardening, `proofrig eval` CLI, Research Release #1) | **GO** | Lowest cash risk (`£0` build, `£150` lean or `£450` recommended 6-config hard cap with 25% retry reserve). Frame Release #1 as a diagnostic sample, not a leaderboard. Section 3 core engineering, preflight tooling (`#17`, `#27`), and OAP, Harbor, and Inspect AI adapters (`#16`, `#24`, `#25`, `#34`) are shipped on `main`. Paid execution remains gated on founder budget approval and the bounded live dry run in [research-release-1.md](research-release-1.md) Section 10. |
| **ProofRig Eval Commercial** (held-out pack licensing, adapters, certified evals) | **CONDITIONAL GO** | Requires `>= 2` signed paid Eval licenses or paid pilots (`£20k+` each) after `15` qualified calls and the **trusted out-of-container grading boundary**. Hardened `expanded_economics.py` shows the labs-plus-Learn stress scenario (no Enterprise or team CI) earns zero `DivNet` after one named contract loss without recurring diversification. |
| **ProofRig Learn** (web arena, BYOP CLI, invariant authoring) | **CONDITIONAL GO** | Useful live companion to Release #1 and organic funnel. Do not fund paid B2C acquisition or hosted LLM inference. Keep at `£0` LLM COGS. Enrol unique first-replay finishers during the 30-day post-publication window (denominator). Turn on `£99/yr` billing only if neither Learn abandonment trigger in [roadmap.md](roadmap.md) Section 5 fires (`< 5%` first-replay completion or zero starter downloads; either overrides billing eligibility), every enrolled finisher completes a 30-day follow-up window (project Days 82 to 95 for a Day 22 to 35 release), and `>= 20%` of the enrolled cohort return at least `7` days later (within `30` days) for a second replay or BYOP check, excluding starter downloads alone. Track paid conversions separately as revenue proof. |
| **ProofRig Enterprise** (self-hosted runner, private org packs) | **CONDITIONAL GO** | Addresses lab-concentration risk and aligns with zero-telemetry local execution. **Disagreement:** do not build enterprise platform features until `>= 2` paid pilots (`£15k to £40k`) close across `10` qualified calls. |
| **Environment Factory** (Tier-2 repo-native hardening) | **CONDITIONAL GO (20-fix validation only)** | `PROBE` found `385/500` (`77%`) `SWE-bench Verified` instances admitted at least one surviving variant. Local transplant failures show the test-strength gap. `SWE-gen`, `RepoBench`, and `SWE-benchify` already commoditise PR containerisation, providing technical precedent rather than proof of buyer demand. Do not treat manual same-author examples as proof of automated Tier-1 supply. Do not ship a standalone OSS CLI first. Run [environment-factory-validation.md](environment-factory-validation.md) (`$225` / `£180` cap at `£0.80` per USD) in Days 36 to 60. Release a `proofrig` CLI subcommand only after `PASS` plus `>= 2` external teams running unaided. |
| **RL training environments** (parametric task generators) | **NO-GO for now** | Revisit Month 4 to 6 only on a funded `£50k+` lab pilot. Three fixed scenarios are not an RL corpus, and large suppliers dominate scale. |
| **Executable engineering rules** | **DEFERRED RESEARCH, DO NOT START** | Retain Candidate Rule #1 (contract-linked pre-fix failure evidence on the claimed invariant rather than raw nonzero exit codes) strictly as post-Month-6 research once core revenue funds R&D. |

## Next action

Follow the single sequence in [roadmap.md](roadmap.md) Section 2. Main (`23cae5c`) includes default out-of-container isolation for `PR-01` through `PR-06`, dynamic private pack discovery (`#62`), Wave 8 (`#65` through `#68`), mutation baseline and exit `3` docs (`#70`), and `PR-08` Part 1 (`#71`). While paid Research Release #1 and paid Environment Factory runs wait for separate founder spend approval, execute the approved zero-cost local sequence in order: `PR-08` Part 2, then Spikes 1 through 5 (exit `3` plus canary crash check and shared grader-audit runner, offline `cargo-mutants --in-diff` and `Stryker --incremental` study, public verifier teardown, internal `wiretwin` prototype for `PR-04+`, and grade latency and receipt UX benchmark). Do not start paid API runs, external publication, or cash spend until the founder approves them. Total spend stays inside the `£2,000` ceiling.

Run `./scripts/check` from the repository root to verify lint, strict types, pinned `chaos_check`, `economics`, and `expanded_economics` diffs, all engine graders including the `PR-08` lane, fast contract tests, brief tags, ledger invariants, and the web build offline, and run `./scripts/test-sandbox` to verify the live OCI container suite against a preloaded `python:3.14-slim` image.

## Post-traction in-house expansion horizon

Once the four core ProofRig pillars gain commercial traction and funding, ProofRig keeps all five adjacent spaces open for in-house expansion (see [roadmap.md](roadmap.md) Section 7). A roadmap Section 5 kill or abandon trigger ends the current-stage track; reopening that space requires core traction and a new founder decision.

1. **Agent runners and benchmark formats.** Integrate with and export to OAP, Harbor, and Inspect AI today (OpenHands remains an optional later target), with the option to build native in-house runner and container orchestration later where tighter fault control or receipt fidelity pays off.
2. **Real-world repository and issue corpora.** Skip generic scraped SWE-bench variants today, with the option to build verifier-hardened real-repo corpora in-house once core pillars have traction.
3. **Optional rubric or model-assisted review layers.** Keep core grading deterministic with zero LLM-as-judge shortcuts today, with the option to layer bounded rubric or model-assisted review on top of deterministic receipts later if customers pay for it.
4. **Multi-node and cluster-scale fault orchestration.** Lead with CPU-only deterministic fault simulation today, with the option to build multi-node and cluster-scale chaos suites in-house later (competing with SREGym, ITBench, AIOpsLab, and Jepsen-class tooling).
5. **In-house custom enterprise and RL environment production.** Prove verifier integrity and lean unit economics first, with the option to bring custom enterprise and RL environment production fully in-house later (competing with HUD, Mechanize, and Fleet AI).
