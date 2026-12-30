# Evidence, competitive analysis, defensibility, and UK founder economics

**Canonical source for primary-source market research, competitor analysis, acquisition analysis, environment production economics, defensibility challenges, solo-founder feasibility, and economics comparison. Updated 30 December 2026.**

This document keeps verified observations, third-party market estimates, and untested ProofRig hypotheses separated. All dates are dates checked.

---

## 1. Two structural shifts visible in December 2026

### Shift A: Engineering skill formation and evaluation changes

1. **Employer evaluation shift:** On 20 December 2026, Anthropic Head of Platform Katelyn Lesse stated on [Lex Fridman Episode 507](https://lexfridman.com/boris-cherny-katelyn-lesse-transcript/) that her team phased out standard coding interviews in favour of fixing issues in real systems with Claude and explaining behaviour one layer lower. Boris Cherny reported roughly `10x` code volume with *fewer* incidents because automated systems learn from historical outages.
2. **Broad industry hiring shift:** [Nyrion's December 2026 index](https://nyrion.ai/research/ai-coding-interviews-2026) documents 24+ major employers running AI-allowed or AI-required rounds (up from 2 in June 2025), including [DoorDash](https://careersatdoordash.com/blog/doordash-is-rebuilding-its-engineering-interviews-around-ai/), [Sierra](https://sierra.ai/blog/the-ai-native-interview), [Applied Intuition](https://www.appliedintuition.com/engineering-blog/hiring-engineers-age-of-agents), [Perplexity](https://interviewresources.perplexity.ai/agentic-coding/), [OpenAI](https://openai.com/interview-guide/), and [Datadog](https://careers.datadoghq.com/candidate-experience/interviewing-at-datadog-ai-guidelines/). [CoderPad's 2026 survey](https://coderpad.io/survey-reports/coderpad-state-of-tech-hiring-2026/) shows a hybrid market (`17%` broadly allow AI, `29%` constrain it, `20%` case-by-case, `34%` ban it).
3. **Human mastery study:** [Anthropic's January 2026 randomised study](https://www.anthropic.com/research/AI-assistance-coding-skills) of 52 mostly junior engineers learning an unfamiliar Python library found AI-assisted learners averaged `50%` versus `67%` unaided on **overall quiz scores**, with debugging showing the largest sub-score drop. Participants who asked conceptual "why" questions matched the manual group, which narrows the claim that a paid simulator is the only fix.
4. **Agent test-suite weakness:** [TestSuiteBench](https://arxiv.org/abs/2610.13065) found frontier agents scored below `60%` on requirement-specific mutations across 165 applications.

### Shift B: Coding-agent evaluation reckoning and RL environment spending

1. **micro1 agrees to acquire OpenHands for over $100M (21 December 2026):** In its [acquisition announcement](https://www.micro1.ai/blog/micro1-acquires-openhands), micro1 reports an **agreement** (not completed payment reported in the blog) valued at over `$100 million` including retention packages.
   - **What micro1 states it is acquiring:** roughly 25 to 28 engineers and researchers, CMU professor Graham Neubig joining as VP of Research, CEO Robert Brennan integrating OpenHands with `micro1 Cortex`, open-source distribution (`95,000+` GitHub stars, `60M+` downloads), and opt-in real-world agent interaction data funded by free developer credits.
   - **What this proves:** One major AI data supplier agreed to acquire OpenHands for over `$100M` including retention packages, citing real-world agent trajectories, evaluation tooling, research talent, and open-source developer distribution.
   - **What this does *not* prove:** It establishes one buyer's strategic decision, not a closed cash exit, ProofRig demand, achievable acquisition multiples, pricing power for small standalone eval packs, or an uncontested market.
2. **Static GitHub-mined benchmark flaws:** In February 2026, OpenAI formally stopped reporting `SWE-bench Verified` ([Why we no longer evaluate SWE-bench Verified](https://openai.com/index/why-we-no-longer-evaluate-swe-bench-verified/)), citing pre-training contamination and flawed/narrow tests that reject valid solutions. OpenAI's subsequent [SWE-bench Pro audit](https://openai.com/index/separating-signal-from-noise-coding-evaluations/) of Scale's [SWE-bench Pro](https://arxiv.org/abs/2509.16941) (1,865 tasks across 41 repos) reported design flaws and underspecified prompts across roughly 30% of audited tasks.
3. **Eval SaaS consolidation:**
   - OpenAI agreed to acquire [Promptfoo](https://openai.com/index/openai-to-acquire-promptfoo/) (9 March 2026), folding its open-source CLI eval and red-teaming tool into OpenAI Frontier.

---

## 2. Five-layer competitive matrix (verified 22 December 2026)

| Layer | Key players | What they cover well | Implication for ProofRig |
|---|---|---|---|
| **1. Agent eval & execution frameworks** *(Integrate today; eligible in-house post-traction)* | [Harbor](https://www.harborframework.com/) + [Terminal-Bench](https://www.tbench.ai/), [UK AISI Inspect AI](https://inspect.aisi.org.uk/), [Prime Intellect `verifiers`](https://github.com/PrimeIntellect-ai/verifiers), [OpenHands/benchmarks](https://github.com/OpenHands/benchmarks), [METR](https://metr.org/) (`HCAST`, `RE-Bench`, time horizon) | Sandboxed fleet orchestration, standardized task containers, trajectory logging, open reward APIs, safety/long-horizon suites. | Integrate and export via Harbor and Inspect adapters today (`#24`, `#25`, `#34`), and `verifiers` if pulled (Month 4+). Eligible for native in-house runner and container orchestration once core pillars gain traction ([roadmap.md](roadmap.md) Section 7). |
| **2. SWE & reliability benchmarks** *(Differentiate today; eligible in-house post-traction)* | [SWE-bench Pro](https://arxiv.org/abs/2509.16941), [SWE-bench-Live](https://swe-bench-live.github.io/), [SWE-rebench](https://swe-rebench.com/), [SREGym](https://arxiv.org/abs/2605.07161), [ITBench](https://arxiv.org/abs/2502.05352), [AIOpsLab](https://arxiv.org/abs/2501.06706), Jepsen | Rolling fresh GitHub PRs (`Live`, `rebench`), commercial repos (`Pro`), live Kubernetes microservice chaos (`SREGym`, `ITBench`, `AIOpsLab`, Jepsen). | Skip generic scraped SWE-bench clones and heavy live-K8s ops suites today. Lead with compact, CPU-only, deterministic fault-injected tasks with mutation-verified graders and `>= 2` valid architectures. Both verifier-hardened real-repo corpora and multi-node cluster chaos remain open post-traction. |
| **3. RL environment & data suppliers** *(Defer head-on competition today; eligible in-house post-traction)* | [micro1](https://www.micro1.ai/blog/micro1-acquires-openhands) (Realm + Cortex + OpenHands), [Scale AI](https://labs.scale.com/leaderboard) (SEAL), Mercor, [Surge AI](https://surgehq.ai/), [Mechanize](https://www.mechanize.work/), [Fleet AI](https://www.fleetai.com/), [HUD](https://www.hud.so/), [Applied Compute](https://www.appliedcompute.com/), Snorkel AI | Large expert marketplaces, complex simulated enterprise gyms, automated QA/reward-hacking audits (`HUD`), RL rollout clusters, exclusive lab contracts. | Focus on verifier integrity and lean unit economics first with zero data brokerage. Bespoke enterprise and RL environment production stays open for in-house expansion once core pillars gain traction. |
| **4. Enterprise agent eval & red-teaming SaaS** *(Keep core deterministic today; optional layers post-traction)* | [Braintrust](https://www.braintrust.dev/), [Promptfoo](https://www.promptfoo.dev/) (OpenAI), LangSmith, micro1 Cortex (including DataSnipper testing without client data) | Hosted dataset tracking, prompt red-teaming, agent trace observability, LLM-as-a-judge CI gates, SOC2/SSO portals. | Keep core ProofRig grading strictly deterministic with CLI-first receipts and zero LLM-as-judge shortcuts. Optional bounded rubric or model-assisted review layers on top of deterministic receipts stay open post-traction if customers pay for them. |
| **5. Engineering learning & practice** *(Learn comps)* | [DiffDojo](https://diffdojo.com/) (`€19 to €29` passes, `€300/mo` teams), [CircleCoder](https://circlecoder.com/labs) (`$29/mo` pass), [rca.gg](https://rca.gg/), [DevOps Daily](https://devops-daily.com/games/on-call), SadServers (`$72 to $88/yr`), CodeSignal/HackerRank/CoderPad, [TryHackMe Ltd](https://find-and-update.company-information.service.gov.uk/company/11673275) (`£20.34M` FY2025 turnover, `£2.91M` PBT, 50 staff) | Interactive code-review practice, repo interview prep, free outage puzzles, Linux VMs, live hiring IDEs, compliance-backed cyber training. | Whether `€19 to €29` episodic passes can fund paid B2C acquisition is an untested hypothesis requiring measured contribution margin and CAC (Section 3). Keep `Learn` lean at `£0` LLM COGS. |

**Adjacent deterministic simulation and mutation comparators.** Study Antithesis (deterministic simulation testing and Multiverse Debugger), MadSim and Turmoil (single-process deterministic async fault simulation), and mechanical mutation baselines (`cargo-mutants --in-diff` and `Stryker --incremental`). ProofRig benchmarks directly against those mutation baselines in Days 36 to 60 and keeps claims only where invariant fault specs show measurable lift.

*Note on automated checks:* `mercor.com` returned HTTP 403 to automated probes on 22 December 2026. `TryHackMe Ltd` accounts are verified via Companies House `11673275`.

---

## 3. Who buys evaluation environments, why, and production economics

### Buyer categories (hypotheses for ProofRig until closed deals)

1. **Frontier AI labs and post-training teams:** Purchase verified SWE tasks and interactive RL environments to reduce wasted GPU compute caused by broken, ambiguous, or reward-hackable tasks.
2. **Coding-agent and harness builders:** Purchase regression suites to compare models, prompts, reasoning budgets, and tools against production-style failures without exposing customer code.
3. **Enterprise engineering and platform teams:** Purchase private qualification suites and red-teaming before granting agents write access to critical repositories (illustrated by micro1's DataSnipper partnership and Promptfoo's Fortune 500 adoption).

### Published market pricing `[MARKET ESTIMATE, UNVERIFIED FOR PROOFRIG]`

Interview-based pricing estimates reported by [Epoch AI's RL environment review](https://epoch.ai/gradient-updates/state-of-rl-envs) and secondary summaries ([RL environment pricing guide](https://www.rlenvironment.ai/rl-environment-pricing/)):
- Coding/SWE task with reference fix and grader: reported around **`$200 to $2,000` per task** (narrower subdivisions by seniority or complexity are unverified estimates, not audited price schedules).
- Simulated environments and custom enterprise clones: secondary summaries cite roughly `$20,000` to `$300,000`, with exclusivity premiums commonly cited around `4x to 5x` (treat as unverified directional estimates).

ProofRig has **zero closed sales** against these figures. Treat them strictly as directional context until validated in discovery calls ([roadmap.md](roadmap.md)).

### ProofRig's scenario production economics

Each high-craft fault-injected scenario requires a runnable brownfield service, fault injection, `>= 2` valid architectures, `6 to 11` calibrated defective mutants, single-invariant ablations, anti-cheat provenance, a zero-leakage starter exporter, and blind spot-check gating.
- **Estimated authoring effort:** `3 to 10` engineering days initially (`PR-02` required replacing `v0` with `v1` after spot-check agents beat `v0`), dropping to `1 to 3` days with shared harness templates (`~£2,000 to £5,000` build cost per pack, modeled explicitly at `£4,500` build plus `£800 to £1,000/yr` maintenance in [model/expanded_economics.py](model/expanded_economics.py)).
- **Untested commercial hypothesis:** Recovering a `£4,500` build cost through `€19` episodic passes requires `£4,500 / net_contribution_per_pass` sales per scenario before any acquisition cost (for example, `300` passes per scenario at an illustrative `£15` net contribution, plus `54` to `67` passes per year to cover `£800` to `£1,000/yr` maintenance). Without conversion, CAC, and net-contribution data, that channel remains untested rather than ruled out. ProofRig's model tests repeated B2B licensing (`£60k to £90k/yr` library), custom packs (`£120k to £150k` one-off project revenue), team CI subscriptions (`£6k/yr`), or self-hosted Enterprise qualification (`£35k to £45k/yr`).

---

## 4. Historical empirical evidence (`origin/main` `54e5122` baseline)

Every scenario runs CPU-only inside an offline `--network=none` Podman container (`tests/test_sandbox_runner.py` and `tests/test_api_and_starters.py`, orchestrated in parallel by `./scripts/test-sandbox`). **Timing note:** `PR-02` uses a virtual clock and `PR-03` uses a fabric clock, producing repeatable timing verdicts. `PR-01` uses real wall-clock HTTP sockets (`M7_slow_serial_safe` sleeps 50 ms per request, taking at least `1.2 s` for 24 requests), so fault inputs are repeatable while latency verdicts are host-timing sensitive.

**Grading and isolation status:** Historical Section 3 grading gaps (`PR-02` `verify_zero_leakage()`, fail-closed `engine/api.py`, `PR-01..03` shuffled duplicate-replay `consistent` with strict boolean spec validation, `worker.py` serialization, and `--pull=never` digest pinning) are resolved on `main` (`23cae5c`). Out-of-container verification (`isolation_mode="out-of-container"`) shipped across `PR-01` through `PR-06` Track A and Track B (`#23`, `#33`, `#44`, `#55` through `#59`) and became the default in `#45`. `PR-08` Part 1 merged in `#71` with Part 2 (`guest_pr08_runner.py`, `isolated_verifier.py`, `pack_provider.py`) next. Research Release #1 and Environment Factory paid runs remain paused pending founder spend approval.

| Scenario | Package | Mutants / Valid | Easy checks (`n=1` spot checks) | Hard withheld fault | Blind `gpt-6.3-astra` | Blind `gemini-helium` | Valid refs (`V1` / `V2`) |
|---|---|---|---|---|---|---|---|
| **`PR-01` Checkout & pool collapse** | `engine/pr01_checkout/` | `8` (`M0..M7`) / `2` | Both passed `visible_dev` & `withheld_eval` (`0` dups/orphans). | `crash_restart` (separate pool after DB outage). | **FAIL** (`2/2` orphaned paid charges; RAM dict lost). | **FAIL** (`2/2` orphaned paid charges; RAM dict lost). | Both pass (`V1_outbox` `203.8 ms`, `V2_async_saga` `129.8 ms`). |
| **`PR-02 v0` LLM batcher** *(discarded)* | Retired draft | n/a | Fixed-length `max_tokens`, no prefix refcount. | Mixed burst & cancel storm. | PASS `3/3` | PASS `3/3` | Logged as `discard` in `ledger.tsv`. |
| **`PR-02 v1` LLM batcher & KV cache** | `engine/pr02_llm_batcher/` | `11` (`M0..M10`) / `2` | Both passed unit tests (`10/10`, `16/16`) & `visible_dev` (`6 to 8 ms` TTFT). | `withheld_mixed_burst` & `withheld_cancel_storm`. | **FAIL** (`254.8 ms` short TTFT vs `40 ms`; `4,615.3 tok/s`). | **FAIL** (`341.0 ms` short TTFT vs `40 ms`; `4,975.7 tok/s`). | Both pass (`8.0 ms` TTFT, `6,174.6` / `6,395.5 tok/s`). |
| **`PR-03` Checkpoint fan-out** | `engine/pr03_checkpoint_fanout/` | `8` (`M0..M7`) / `2` | Both passed unit tests (`8/8`, `12/12`), `visible_dev`, & `withheld_crash_restart`. | `withheld_bandwidth_straggler` (`node-2` at `4 KiB/s`). | **FAIL** (`16,187.5 ms` vs `5,000 ms` SLA). | **FAIL** (`320,250.0 ms` vs `5,000 ms` SLA). | Both pass (`V1` `2,502.0 ms`, `V2` `2,650.0 ms`, `7/7` healthy). |

*Note on historical counts:* The earlier December `PR-01` blind run used `2` `crash_restart` orders; `engine/pr01_checkout/grader.py` today fires `3` orders and both `V1` and `V2` recover `3/3`. In `PR-03`, `ledger.tsv` row `PR1-pr03_blind` logged `V1` at `2,564.5 ms`, while the current `grader.py` fixture records `2,502.0 ms`.

---

## 5. Environment Factory feasibility critique and prior-art research (verified 22 December 2026)

### Audit of the local feasibility study (`/Users/matt/environment-factory-study/`)

A local manual study tested 10 historical bug fixes across three repositories owned by the founder (`baro`, `cede`, and `f1-strategy-lab`). **Portable evidence trail limitation.** That directory lives outside this repository on the founder's Mac, was reviewed read-only against its logs (`rust/results.jsonl` excerpt, 3,986 bytes, LF-normalized SHA-256 prefix `4963b430b44db3c9`, and `f1/locked.log`), and was **not independently reproduced on `ws`**. No dated study-manifest archive is checked into this checkout yet, which is required before citing the study externally. It is an internal sanity check, **not** evidence of automated generation, unrelated-repository yield, or independent agent failure rates.

| Case | Group | Exact reviewed revision boundary | Baseline / transplant | Manual probe outcome |
|---|---|---|---|---|
| `cede ba755e1` | Exact unchanged-signature | `1555ecd` to `ba755e1` | Transplant panicked on error wording (`tests/cli.rs:57`); selected historical filter missed variant (`ok`, `1 passed`). | Parent fail, fix pass, variant caught. |
| `baro 63bd8b5` | Exact unchanged-signature | `59d6583` to `63bd8b5` | `--lib` test only (no file transplant); selected filter missed variant (`ok`, `1 passed`). | Parent fail, fix pass, variant caught. |
| `baro fca0479` | Exact unchanged-signature | `3c9a19c` to `fca0479` | Transplant panicked (`collector_contract.rs:674`); selected filter missed variant (`ok`, `1 passed`). | Parent fail, fix pass, variant caught. |
| `f1 3900660` | Exact unchanged-signature | `3900660^` to `3900660` | Transplant `exit=1` (`AttributeError: has_unserved_drive_through`); selected `-k` missed variant (`exit=0`). | Parent fail (`exit=1`), fix pass (`exit=0`), variant caught (`exit=1`). |
| `f1 d662764` | Exact unchanged-signature | `d662764^` to `d662764` | Transplant `exit=2` (`ImportError: resolve_pit_compounds`); selected `-k` missed variant (`exit=0`). | Parent fail (`exit=1`), fix pass (`exit=0`), variant caught (`exit=1`). |
| `f1 5ddc779` | Exact unchanged-signature | `5ddc779^` to `5ddc779` | Transplant `exit=1` (mixed Pydantic `ValidationError` on `wet_to_dry_pace_gain_s`); selected `-k` missed variant (`exit=0`). | Parent fail (`exit=1`), fix pass (`exit=0`), variant caught (`exit=1`). |
| `baro cf242a7` | Signature-adapted pair | `5838246` to `cf242a7` | Transplant failed `error[E0432]` unresolved imports; required manual `FALLBACK` macro rewrite (`Some(5.0)` to `None, Some((5.0, CpuOnly))`). **Sole historical catch** (`1 passed; 1 failed` via existing `NaN` assertion). | Parent fail, fix pass, variant caught. |
| `baro f5052e2` + `f12f243` | Build-repair pair | `4af8bfc` to `f5052e2` (failed `E0382`) to `f12f243` | Transplant failed `error[E0432]`; `f5052e2` failed compile (`error[E0382]` `borrow of moved value: cwd`), replayed at `f12f2438e93b529c64544d587c1fdb8571fc76a5`. Selected filter missed variant (`ok`, `1 passed`). | Parent fail, `f12f243` pass, variant caught. |
| `baro cf172e6` | Screened out pre-run | Not executed | Linux DRM fds coupled to private functions and new types absent on parent. | Not executed. |
| `baro d05f6c1` | Screened out pre-run | Not executed | macOS IOReport native null sample with no portable public input. | Not executed. |

**Strongest validated finding.** Naive historical test transplants repeatedly produced misleading non-behavioral failures (`cede ba755e1` wording panic, `baro cf242a7` and `f5052e2` `error[E0432]`, `f1 d662764` `exit=2` `ImportError`, `f1 3900660` `AttributeError`, `f1 5ddc779` unrelated Pydantic `ValidationError`). Raw nonzero exit codes would have falsely certified broken tasks.

**Seven concrete challenges limiting what the study proves.**

1. **Same-investigator hindsight circularity.** The same investigators wrote each probe and incomplete variant after inspecting the fix diff. For example, `f1 5ddc779` mutated `eff_comp = pend[1]` to hardcoded `"HARD"` while probing `"SOFT"`, and `baro f5052e2` mutated `starts_with("vmnet")` to `== "vmnet0"` while probing `"vmnet8"`.
2. **Selected single-test filters, not full suites.** Both `rust/replay.py` and `f1/run.py` ran single `-k` or needle filters that deselected neighboring tests and skipped the rest of the repository suite. "Seven of eight escaped" does not establish escape from full existing test suites.
3. **Zero false-positive checks on valid alternative fixes.** No independently written alternative solutions were tested. Several probes imported internal test helpers (`_build_synthetic_race` and `_dummy_priors` in `f1/test_probe_sim.py`), adapted changed signatures (`cf242a7`), or asserted exact label ordering (`63bd8b5`), creating real risk of over-constrained rejections.
4. **Non-atomic bundled real commits.** Git history shows large bundled commits (`cede ba755e1`, 25 files, `+583/-195`; `baro f5052e2`, 10 files, `+1468/-505`; `baro cf242a7`, 6 files, `+374/-101`; `f1 5ddc779`, 5 files, `+947/-539` splitting out `grid.py`). Automatically isolating one clean public prompt from bundled diffs remains untested.
5. **Friendly single-author repository bias.** All three repos were recent December 2026 repos by the same author with cached offline `Cargo.lock` and `uv.lock` dependencies and zero external services. Even those friendly repos lost `2/10` candidates to hardware or OS coupling.
6. **Zero automation, unmetered cost, and unsandboxed execution.** Every probe and variant was written manually with unmetered human time, zero LLM calls, temporary host directories with no security sandbox, and probes visible to the operator (unsuitable as secret graders).
7. **Domain gap versus flagship ProofRig scenarios.** All eight replayed bugs were local parser, receipt-validation, or unit-logic edge cases rather than multi-process crash-restart, KV-cache preemption, or gray-failure straggler outages (`PR-01..03`). Historical bug mining therefore fits **Tier-2 repo-native qualification and verifier hardening**, not replacing hand-crafted Tier-1 systems scenarios.

### Prior-art research on automated environment generation and test augmentation

All primary URLs below returned HTTP 200 when verified on 22 December 2026. These references establish technical precedent and problem existence, **not** commercial buyer demand or willingness to pay for ProofRig.

| System / paper | What it already solves | Main gap | ProofRig reuse vs build decision |
|---|---|---|---|
| **[SWE-benchify](https://github.com/Red-Hat-AI-Innovation-Team/SWE-benchify)** ([research page](https://ai-innovation.team/SWE-benchify/), Red Hat AI Innovation Team) | Multi-language (Python, Go, Java/Maven, Rust/Cargo) PR miner and Harbor emitter. Documents an 11-constraint multiplicative yield collapse across 182 commits, motivating environment-first synthetic mutation, an **Information Firewall** (symptom-only issue text), and 3-run Docker flake quarantine. | Synthetic mutations stay bounded by existing test coverage and lack runtime fault injection. | **Adopt patterns:** Information Firewall, 3-run flake quarantine, structured language parsers, and Harbor output. Do not duplicate its generic PR miner. |
| **[RepoBench](https://github.com/felipcsousa/repobench)** (Apache-2.0; distinct from the 2023 code-completion paper [RepoBench, arXiv:2306.03091](https://arxiv.org/abs/2306.03091)) | Local-first CLI turning a repo's merged PRs into private evals (`base.tar`, `instruction.md`, `gold.patch`, `verifier.patch`), running installed CLIs (`claude`, `codex`, `opencode`, `gemini`, custom argv) in Native Mode with Wilson CIs, paired bootstrap, and test-tampering flags. | Relies on historical `verifier.patch` plus static exact-string linter warnings. No behavioral probe synthesis, no surviving-variant gate, and no out-of-container isolation. | **Avoid rebuilding:** shows technical precedent and active OSS supply for local BYO-CLI PR evals (does not prove commercial willingness to pay). Do not build another generic PR-mining CLI runner. |
| **[SWE-gen](https://github.com/abundant-ai/SWE-gen)** ([blog post](https://www.rishidesai.org/posts/swe-gen/), Abundant AI, Apache-2.0) | Language-agnostic Claude Code pipeline turning merged GitHub PRs into Harbor tasks (1,000-task datasets each across JS/TS, Java, Rust, Go, C++). Uses **Reversed Baseline** (clone passing `HEAD`, apply `bug.patch`, strip `.git`, keep lockfiles synced, validate NOP and Oracle). | Relies on historical PR tests only, catching permissive tests expensively post-hoc via `swegen analyze`. Bundled or signature-breaking commits can still leak or fail. | **Reuse selectively.** Reuse containerization, Harbor packaging, and NOP/Oracle validation. Build ProofRig baselines from `base_sha` plus allowlisted build edits instead of Reversed Baseline to prevent PR doc and test leaks. |
| **[SWE-PBT](https://github.com/IBM/SWE-PBT)** (IBM Research; [Otter, arXiv:2502.05368](https://arxiv.org/abs/2502.05368); [e-Otter++, arXiv:2508.06365](https://arxiv.org/abs/2508.06365); see also [PBT-Bench, arXiv:2605.15229](https://arxiv.org/abs/2605.15229)) | Generates property-based tests (`potter` / `epotter`) from issue descriptions pre-patch to guide agents and test fail-to-pass transitions. | Pre-patch issue text alone under-specifies subtle stateful and runtime fault edge cases. | **Adopt pattern:** spec/issue-first property synthesis to curb implementation coupling and false positives. |
| **[UTBoost](https://github.com/uiuc-kang-lab/UTBoost)** ([arXiv:2506.09289](https://arxiv.org/abs/2506.09289), Yu et al.) | LLM test augmentation (`UTGenerator` plus intramorphic testing). Found `36` under-tested SWE-bench tasks and `345` erroneously passed patches, shifting `40.9%` of Lite and `24.4%` of Verified entries. | Python unit-test focus without alternative-solution false-positive gating. | **Technical evidence:** confirms historical regression tests miss flawed patches at scale (does not prove commercial buyer demand). |
| **[Probe to Generate (PROBE)](https://arxiv.org/abs/2604.01518)** (Li et al., ASE 2026) | Uses 32 mutation operators plus 10 LLM variants surviving existing tests to guide targeted tests, keeping a test only if it passes reference, kills a surviving variant, and survives **behavior-preserving transformations**. Found **`385/500` (`77%`)** `SWE-bench Verified` **instances** admitted at least one surviving variant; `1,014` tests across `211` instances lifted line/branch coverage `+10.8 / +9.5 pp` and Table 7 cut top-10 agent resolve rates by **`4.2 to 9.0` percentage points** (absolute drop). | Operates on pre-built Python SWE-bench containers without runtime fault schedules or independent alternative-architecture audits. | **Method to reuse.** Combine PROBE's variant-guided synthesis and behavior-preserving filter with ProofRig's semantic contract-linked pre-fix gate, ablation check, and Role 3/4 alternative-solution audit. |

**Additional automated builders checked for context.** [SWE-Factory](https://arxiv.org/abs/2506.10954) (`DeepSoftwareAnalytics/swe-factory`, multi-agent `SWE-Builder`), [SWE-smith](https://arxiv.org/abs/2504.21798) (`SWE-bench/SWE-smith`, repo-level Docker reuse shrinking storage to 295 GB for 50k synthetic Python tasks), [Repo2Run](https://arxiv.org/abs/2502.13681) (`bytedance/Repo2Run`, 86.0% Python Dockerfile build success), and [RepoLaunch](https://arxiv.org/abs/2603.05026) (Microsoft Research, 78% multi-language and multi-OS build success powering `SWE-bench-Live`). Container building and PR scraping are rapidly commoditising; **verifier strength with low false positives** remains the open technical gap.

---

## 6. Defensibility, thesis challenge, talent, and solo feasibility

### Four concrete pillars (all require execution proof)

1. **Verifier integrity:** Every Tier-1 flagship pack ships `>= 2` valid architectures, calibrated mutants (`6 to 11` each), and single-invariant ablations (zero dead assertions). `PR-04` onward adds rotating parametric seeds (`ScheduleSeedConfig`), and out-of-container sealing covers `PR-01` through `PR-06` (`PR-08` in Part 2). Tier-2 Environment Factory tasks follow [environment-factory-validation.md](environment-factory-validation.md).
2. **CPU-only deterministic fault simulation with real durable state:** Crashes, restarts, clock skew, stale leases, duplicate deliveries, and SQLite or WAL faults run on ordinary CPU containers without live Kubernetes clusters.
3. **Deterministic CLI-first receipts with exit `3`:** Plain inspectable JSON and diffable receipts, plus a canary crash check and strict exit `3` (`UNDETERMINED`) on runner faults (planned in Spike 1) rather than LLM-as-judge shortcuts. Zero telemetry and no trajectory brokerage.
4. **Honest empirical lift over mechanical mutation baselines:** Measure incremental detection directly against `cargo-mutants --in-diff` and `Stryker --incremental` (planned in Spike 2 and Days 36 to 60) and drop claims that do not beat those baselines.

Once these four pillars earn traction, adjacent runner, corpus, optional review-layer, cluster-chaos, and bespoke environment production spaces remain open on the post-traction horizon in [roadmap.md](roadmap.md) Section 7 and [brief.md](brief.md).

### Five serious ways this thesis can fail

1. **Frontier labs build equivalent fault suites internally:** Well-resourced labs can author private distributed-fault packs in a quarter. *Mitigation:* emphasize independent cross-lab comparability and serve harness builders and enterprises lacking dedicated eval teams.
2. **Harbor, Terminal-Bench, or SREGym add mutation-verified systems tracks:** Nothing blocks incumbents from copying the grading contract. *Mitigation:* integrate via Harbor/Inspect adapters and compete on pack-authoring speed, research quality, and rotated private splits.
3. **Severe lab customer concentration:** In `expanded_economics.py`, the `STRESS_LAB_ONLY` scenario (`Y5 LabO`, labs plus `Learn` BYOP with `1,500` closing and `1,000` opening subscribers contributing `£123,750` recognized revenue, and zero Enterprise or team CI accounts) earns only `£0.08M` EBITDA (`£0.00M` `DivNet`) and falls to `£-0.45M` EBITDA without one-off exclusive projects. Enterprise and team CI diversification remain hypotheses until validated.
4. **Custom engineering labour per customer:** Turning customer postmortems into bespoke packs can degrade into low-margin consulting. *Mitigation:* standardize `proofrig-pack/v1` harness templates and refuse one-off cloud integrations before `>= 2` paid pilots confirm repeat structure.
5. **Solo-founder bandwidth collapse:** One founder cannot simultaneously run B2C marketing, frontier-lab research sales, and enterprise procurement. *Mitigation:* follow the single sequence in [roadmap.md](roadmap.md).

### Attracting systems engineers, researchers, and OSS contributors

ProofRig cannot match frontier-lab salaries on Day 1. It attracts senior systems talent through reproducible research write-ups, strict technical quality gates, named authorship on published packs, and revenue-funded bounties or royalties for accepted private `PR-04+` packs (never expecting unpaid labor for commercial assets).

---

## 7. UK founder economics comparison (original vs hardened expanded model)

Both models use December 2026 UK statutory tax rules ([Corporation Tax](https://www.gov.uk/corporation-tax-rates), [single £10,500 Employment Allowance](https://www.gov.uk/claim-employment-allowance/eligibility), [100% AIA qualifying capital allowances](https://www.gov.uk/capital-allowances/annual-investment-allowance), zero share base cost, **no BADR claimed**, flat `24%` [CGT above £3,000](https://www.gov.uk/capital-gains-tax/rates), and conditional [HMRC SSE CG53005](https://www.gov.uk/hmrc-internal-manuals/capital-gains-manual/cg53005)).

**All revenue, ACV, churn, conversion, and licensing figures are `[HYPOTHESIS]`.** Preserved `economics.py` uses closing customer counts and a flat `39.35%` dividend tax above the `£500` dividend allowance (unchanged for historical comparison). `expanded_economics.py` uses **mid-year average counts, separates Recurring ARR from one-off exclusive packs, includes one-off receivables in working capital, and applies [English/UK 2026/27 progressive income tax](https://www.gov.uk/income-tax-rates) and [dividend tax](https://www.gov.uk/tax-on-dividends)** (`£100k` to `£125,140` personal allowance taper, `£500` dividend allowance, and `10.75% / 35.75% / 39.35%` bands).

### Preserved original model ([model/economics.py](model/economics.py), pinned in [model/economics.txt](model/economics.txt))

| Scenario | Period | ARR | GM% | S&M% | EBITDA | DivPre | **DivNet** | HoldCo SSE | **Personal Post-CGT** |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **ProofRig Audited (Base, 25 FTE)** | Y5 (2031) | `£8.80M` | 78.9% | 19.0% | `£3.32M` | `£1.73M` | **`£1.05M`** | `£13.48M` | **`£10.25M`** |
| **ProofRig Audited (Base, 25 FTE)** | Y7 (2033) | `£16.18M` | 81.1% | 16.5% | `£7.20M` | `£3.77M` | `£2.29M` | `£28.59M` | `£21.73M` |
| **Sensitivity: B2B ACV £10k (400 orgs)** | Y5 £10k | `£6.80M` | 74.8% | 24.6% | `£1.46M` | `£0.71M` | `£0.43M` | `£4.85M` | `£3.69M` |
| **Sensitivity: B2B ACV £5k (FAILS 25FTE)** | Y5 £5k | `£4.80M` | 67.2% | 34.9% | `-£0.40M` | `£0.00M` | `£0.00M` | `£0.00M` | `£0.00M` |
| **Lean PLG (£5k ACV, 12FTE, £150 LLM)** | Y5 PLG$ | `£6.16M` | 61.7% | 8.2% | `£2.17M` | `£1.15M` | `£0.70M` | `£8.80M` | `£6.69M` |
| **Lean PLG (£5k ACV, 12FTE, BYOP £0)** | Y5 PLG0 | `£6.16M` | 89.5% | 8.2% | `£3.88M` | `£2.13M` | **`£1.29M`** | `£15.74M` | **`£11.96M`** |
| **Stress: BYOP-Only B2B (£0 B2B LLM)** | Y5 BYOP | `£8.80M` | 87.1% | 19.0% | `£4.04M` | `£2.15M` | `£1.30M` | `£16.40M` | `£12.47M` |
| **ProofRig Bear (2x Slow, 52% B2C)** | Y5 Bear | `£4.10M` | 77.9% | 23.9% | `£0.93M` | `£0.45M` | `£0.27M` | `£3.09M` | `£2.35M` |

### Hardened expanded model ([model/expanded_economics.py](model/expanded_economics.py), pinned in [model/expanded_economics.txt](model/expanded_economics.txt))

Includes explicit pack build (`£4,500`) and maintenance (`£800 to £1,000/yr`) COGS, zero hosted LLM burn, and separate `RecOnly` (zero exclusive one-off packs) columns:

| Scenario | Period | FTE | RecARR | TotRev | GM% | EBITDA | FCF | **DivNet** | **PersCGT** | RecOnly EBITDA | RecOnly DivNet |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Expanded Boutique (Base Y3)** | Y3 (2029) | 6 | `£0.75M` | `£0.67M` | 84.1% | `-£0.19M` | `-£0.27M` | `£0.00M` | `£0.00M` | `-£0.31M` | `£0.00M` |
| **Expanded Boutique (Base Y5)** | Y5 (2031) | 10 | `£3.31M` | `£3.17M` | 89.9% | `£1.45M` | `£0.92M` | `£0.44M` | `£3.74M` | `£1.05M` | `£0.30M` |
| **Expanded Scale (Y5)** | Y5 Scale | 16 | `£5.90M` | `£5.52M` | 90.6% | `£2.64M` | `£1.70M` | `£0.79M` | `£8.16M` | `£2.07M` | `£0.60M` |
| **Stress: -2 Lab Licenses -1 Excl Pack** | Y5 Lab- | 10 | `£3.15M` | `£2.95M` | 89.5% | `£1.24M` | `£0.80M` | `£0.38M` | `£3.21M` | `£0.98M` | `£0.29M` |
| **Stress: Lab-Only (No Ent, 8 FTE)** *(labs + Learn)* | Y5 LabO | 8 | `£0.95M` | `£1.40M` | 83.4% | `£0.08M` | `-£0.00M` | `£0.00M` | `£0.20M` | `-£0.45M` | `£0.00M` |
| **Bear: Slow Conversion (Y5, 6 FTE)** | Y5 Bear | 6 | `£0.86M` | `£0.83M` | 83.2% | `-£0.07M` | `-£0.12M` | `£0.00M` | `£0.00M` | `-£0.19M` | `£0.00M` |
| **Bear: Bootstrapped (Y5, 3 FTE)** | Y5 Bear3 | 3 | `£0.86M` | `£0.83M` | 83.2% | **`£0.27M`** | **`£0.15M`** | `£0.07M` | `£0.72M` | **`£0.16M`** | `£0.03M` |

### Honest strategic takeaway from the hardened numbers

1. **Lower ARR hurdle than B2C, still demanding:** At `10 FTEs` with zero exclusive packs (recurring only, mid-year average counts, exact English 2026/27 dividend tax taper), break-evens are **`£6.05M` closing `RecARR`** (`£5.05M` recognized) for `£1.00M/yr` spendable `DivNet` and **`£6.09M` closing `RecARR`** (`£5.08M` recognized) for `£10.0M` personal post-CGT. That is materially tighter than the earlier draft once one-off sales and closing-count inflation are removed, though still lower than the preserved 25-FTE B2C-heavy break-evens (`£8.58M` and `£8.68M` ARR on closing counts).
2. **Neither Y5 Boutique nor Y5 Scale clears the hurdles yet:** `10-FTE` Boutique yields `£0.44M` `DivNet` (`£0.30M` recurring only), and `16-FTE` Scale yields `£0.79M` `DivNet` (`£0.60M` recurring only). Clearing `£1M+/yr` spendable cash requires either higher recurring ARPU/account volume at `10` to `12` FTEs or disciplined headcount restraint.
3. **Hiring ahead of revenue burns cash:** Both `Y3 6-FTE` (`-£0.27M` FCF) and `Y5 Bear 6-FTE` (`-£0.12M` FCF) require outside cash or deferred founder pay. Keeping headcount matched to revenue (the three-person Bear scenario produces `+£0.27M` EBITDA, `+£0.15M` FCF, positive even without exclusive packs) preserves true bootstrap independence.
4. **Labs plus Learn (no Enterprise or team CI) is structurally fragile:** `Y5 LabO` (`8 FTEs`, retaining `1,500` closing and `1,000` opening `Learn` BYOP subscribers contributing `£123,750` recognized revenue) drops from `+£0.08M` EBITDA to `-£0.45M` EBITDA without one-off exclusive projects, and yields `£0.00M` `DivNet` after losing one named `£220k` customer bundle.

### Economics impact note for Environment Factory `[HYPOTHESIS]`

`model/expanded_economics.py` and `model/expanded_economics.txt` remain **unchanged** as the conservative manual baseline (`£4,500` build plus `£800 to £1,000/yr` maintenance per pack, giving `£73k` Y3, `£163k` Y5 Boutique, and `£242k` Y5 Scale `PackCOGS`). Do not substitute speculative factory savings into the financial model until [environment-factory-validation.md](environment-factory-validation.md) returns `PASS`. The 20-case public-repository experiment measures only yield, false-positive rate, incremental defect detection, reproducibility, and cost per accepted **public-PR** Tier-2 environment (`<= £65.00` actual billed loaded cost ceiling, `£62.00` planning estimate at `0.5 hr * £100/hr + $15.00 * £0.80` per USD). Whether those results reduce custom engineering labour on private customer repositories or speed up Tier-1 systems authoring (`PR-01..03`, `PR-04+`) remains a separate hypothesis requiring direct customer and Tier-1 measurements.

**Reconciled repository baseline note (`origin/main` `23cae5c`).** Historical empirical spot checks and pinned economics rows above preserve their original baselines (`54e5122` and `ledger.tsv`). Current repo status across PRs `#1` through `#71` (including default out-of-container grading across `PR-01..06`, Wave 8 `#65..#68`, docs PR `#70`, and `PR-08` Part 1 `#71`) is reconciled in [roadmap.md](roadmap.md) and [architecture.md](architecture.md). Obsolete `docs/venture/first-30-days.md` has been removed and `expanded_economics.py` is pinned in `./scripts/check`.
