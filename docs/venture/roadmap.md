# ProofRig roadmap and validation gates

Canonical source for build status, sequencing, 30-day, 90-day, 6-month, and 12-month milestones, kill criteria, and budget envelope. Replaces `first-30-days.md`. Updated 26 December 2026 against reconciled `origin/main` (`10df640`, PRs `#1` through `#18`).

ProofRig expands into a proving ground for AI software engineering without launching three businesses at once. One hardened core engine ships first, followed by Research Release #1 and qualified buyer discovery across Eval and Enterprise.

## 1. Repository status reconciliation (26 December 2026)

| Workstream | Status | Evidence and notes |
|---|---|---|
| Scenario engines (`PR-01`, `PR-02`, `PR-03`) | Hardened and verified | `engine/pr01_checkout/`, `engine/pr02_llm_batcher/`, and `engine/pr03_checkpoint_fanout/` ship `27` defective mutants and `6` valid architectures. `PR-01..03` enforce `verify_zero_leakage()` fail-closed in `engine/api.py`, `engine/pack.py`, and `engine/cli.py`, replay duplicated shuffled telemetry without short-circuiting to compute `consistent`, and serialize `consistent` in `engine/sandbox/worker.py`. PR `#15` widened `PR-01` Stripe timeout headroom (`DEFAULT_STRIPE_TIMEOUT_SEC = 0.13`, `slow_latency_sec = 0.085`, `capture_then_timeout_delay_sec = 0.16`) and recorded 4.0-second client HTTP timeouts as synthetic HTTP 504 (`tests/test_pr01_hardening.py`). |
| Local OCI sandbox runner and grader image | Hardened for local practice only | `engine/sandbox/runtime.py` and `worker.py` enforce `--network=none`, `--pull=never`, OCI digest lookup, and read-only starter unit-test sandboxes (`./scripts/test-sandbox`). PR `#18` adds `packaging/grader.Containerfile` (non-root Python 3.14 UID 10001, compatible with `--user 65534:65534`) and `scripts/build-grader-image`. Grader and submission still share one interpreter. **An out-of-container trusted verifier remains required in Days 31 to 90 before certified grading** ([architecture.md](architecture.md)). |
| Local Grader HTTP API, BYOP CLI, `proofrig eval`, `run-record/v1`, and `proofrig-pack/v1` | Shipped and verified (`#5`, `#7`) | Python 3.14 and Litestar 2.25.0 Grader API (`engine/api.py`), CLI (`engine/cli.py` with `init`, `grade`, `pack`, `eval`, `oap-score`, and `serve`), `engine/pack.py`, `engine/run_record.py`, and `engine/eval_runner.py`, verified by `tests/test_api_and_starters.py` and `tests/test_eval_and_packs.py`. |
| OAP held-out scorer (`oap.plugin.v1`) | Shipped and verified (`#16`) | `engine/oap_scorer.py`, `proofrig oap-score`, `proofrig-oap-scorer`, and `docs/OAP_INTEGRATION.md` expose `proofrig eval` and `run-record/v1` to `oap bench replay` with fail-closed tamper pre-checks and three-way `PASS` / `AMBIGUOUS` / `FAIL` verdicts (`tests/test_oap_scorer.py`, `tests/test_oap_live_cli.py`). |
| Research Release #1 preflight engineering | Preflight engineering done (`#17`); paid runs pending founder approval | `engine/coding_sandbox.py` implements fail-closed `ApiEgressProxy` SSRF allowlisting and `api-allowlist-oci` (`--network=none` container over `:ro,z` UDS served under SELinux `runcon -t spc_t`) plus `api-allowlist-proxy`. `engine/agent_adapters.py` implements metered `MinimalCodingAgent` and `StreamJsonCliAdapter`, `Decimal`-based `BudgetLedger` pre-call turn/USD/GBP cutoffs, and SHA-256 JSONL `TranscriptWriter`. `engine/public_release.py` (`proofrig pack export-public-repo`) exports zero-leakage single-commit public repositories alongside `docs/venture/research-release-1-report-template.md` (`tests/test_release1_preflight.py`). Deterministic reproducibility analysis (`engine/release1_analysis.py` and `scripts/analyze_release1.py`) is added alongside `research-release-1-report-template.md` in this change (not yet on `10df640`). Paid runs remain gated on Section 10 items #4 (founder budget approval) and #5 (bounded live dry run) in [research-release-1.md](research-release-1.md). |
| Distribution, packaging, and deploy checks | Shipped and verified (`#18`) | `pyproject.toml` (`uv_build` excluding non-runtime trees), `scripts/build-release` (`SOURCE_DATE_EPOCH`, `SHA256SUMS.txt`, `release-manifest.json`, `--verify-reproducible`), `scripts/build-grader-image`, `scripts/check-web-deploy` (Cloudflare Workers Build Output v1 parity, self-hosted font digests, credential-free `cf deploy --dry-run --prebuilt`), `.github/workflows/release.yml`, and `docs/DISTRIBUTION.md` (`tests/test_distribution.py`). |
| Interactive web UI (`apps/web/`) and CI | Reconciled on `origin/main` (`10df640`) | TanStack Start, React 19, Cloudflare Workers, self-hosted Instrument Sans and Paper Mono fonts (`#1`), incident-first review replay (`#3`), parallel CI lanes (`#4`), live local grading (`#5`), Playwright cache guard and `ubuntu-slim` lightweight CI jobs (`#10`), CI hygiene checks (`gitleaks`, `vulture`, `deptry`, `pip-audit`, `knip`, `pnpm audit`, bundle-size ceilings in `#11`), and dependency updates (`#12`, `#13`). |
| Economics checks (`scripts/check`) | Pinned and verified | `chaos_check.py`, `economics.py`, and `expanded_economics.py` diff cleanly against their pinned `.txt` outputs and pass `ruff` and `ty`. |
| Trusted out-of-container verifier | Not built yet | Hard gate in Days 31 to 90 before certified evaluations or commercial lab delivery. |
| Harbor and UK AISI Inspect AI adapters | Not built yet | Scheduled strictly for **Days 31 to 90** (not Release #1 dependencies). |
| Multilingual offline OCI runner | Not built yet | `engine/sandbox/runtime.py` supports Python `pr01..pr03` only. Planned for Step 3 before the 20-fix Environment Factory cohort. |
| Prime Intellect `verifiers` adapter | Conditional (Month 4+) | Build only if paying lab or RL buyers request it. |
| Private `PR-04+` held-out packs and Enterprise runner | Not built yet | Gated on Research Release #1 and qualified buyer discovery. |
| Environment Factory (Tier-2 repo-native hardening) | Manual study audited; validation designed | Audited in [evidence.md](evidence.md) Section 5. Bounded 20-fix blind validation protocol lives in [environment-factory-validation.md](environment-factory-validation.md). Not built yet. |
| Executable engineering rules | Deferred research, not started | Post-Month-6 research opportunity only. Zero build work started. |
| Billing, SSO, hosted sandboxes, RL training packs | Not built yet | Deferred until real paid demand exists. |

## 2. Optimal execution sequence

```text
Step 1 (Days 1-26, £0, DONE): PR-01/02/03 hardening (#7, #15) + proofrig eval,
                             run-record/v1, proofrig-pack/v1 (#7) + OAP scorer (#16)
                             + Release #1 preflight isolation/adapters/repo split (#17)
                             + uv_build/grader OCI/check-web-deploy/release CI (#18)
Step 2 (Days 27-35, <=£520): Obtain founder budget approval, run bounded 1-trial live
                             dry run, execute and audit 100% of Research Release #1
                             runs, publish report and JSONL bundle, then start 25
                             qualified buyer calls (15 Eval + 10 Enterprise)
Step 3 (Days 36-60, <=£180): Multilingual OCI smoke test + 20-fix Environment Factory
                             validation (internal) alongside Harbor and Inspect AI adapters
Step 4 (Days 61-90):         Ship trusted out-of-container verifier + private Tier-1 PR-04..10
                             + close first paid Eval or Enterprise revenue
Step 5 (Months 4-6):         Scale winning commercial channel + conditional proofrig-eval-v1
                             + conditional local factory subcommand if pulled
Step 6 (Months 7-12):        Cash-flow-funded proving ground (2-4 FTEs)
                             + vetted community pack bounties + optional deferred rules spike
```

**Why Step 3 sits in Days 36 to 60.** Running Environment Factory validation before Steps 1 and 2 would delay Research Release #1 and force throwaway scripts before the evaluation runner stabilizes. `engine/sandbox/runtime.py` currently supports only Python `pr01..pr03`, so Step 3 begins with a minimal multilingual offline OCI smoke test for both selected external ecosystems. This experiment runs in Days 36 to 60 (internal, `$225` / `£180` hard cap at `£0.80` per USD) and does not block Harbor or Inspect adapters or the trusted out-of-container verifier. It measures Tier-2 automation yield, false-positive rate, incremental defect detection, reproducibility, and cost per accepted **public-PR** environment. Whether those numbers reduce custom engineering labour on private customer repositories or speed up Tier-1 systems authoring remains a separate hypothesis requiring direct customer and Tier-1 measurements.

Do not hire ahead of revenue. `expanded_economics.py` shows a 6-FTE Bear (`£0.86M` closing RecARR) burns `-£0.12M` FCF while a 3-FTE Bear earns `+£0.15M` FCF.

## 3. Step 1 core and preflight foundation (completed on `main` `10df640`)

All Step 1 core and zero-cost Release #1 preflight engineering items are merged and verified locally (`£0` cash). Research Release #1 paid runs and the Days 31 to 90 trusted out-of-container certified verifier remain unexecuted.

1. **Zero-leakage starter packs.** `PR-01`, `PR-02`, and `PR-03` implement `verify_zero_leakage()`, and `engine/api.py`, `engine/pack.py`, and `engine/cli.py` fail closed if any scenario omits it.
2. **Hardened scenario graders.** `PR-01`, `PR-02`, and `PR-03` replay duplicated shuffled telemetry without short-circuiting, compute `consistent`, and serialize `consistent` through `engine/sandbox/worker.py`. `PR-01` widens Stripe timeout headroom (`DEFAULT_STRIPE_TIMEOUT_SEC = 0.13`) and records client HTTP timeouts past 4.0 seconds as synthetic HTTP 504 (`#15`). `engine/sandbox/runtime.py` passes `--pull=never` with clear missing-image errors.
3. **Pinned economics and CI hygiene.** `scripts/check` diffs `chaos_check.py`, `economics.py`, and `expanded_economics.py` against their pinned `.txt` outputs. CI runs `gitleaks`, `vulture`, `deptry`, `pip-audit`, `knip`, `pnpm audit --prod --audit-level=high`, bundle-size ceilings, strict `ruff`, `ty`, `oxlint`, and `tsc` (`#10`, `#11`).
4. **Evaluation runner and packs (`#7`).** `proofrig eval` and `proofrig-pack/v1` separate open starter assets from withheld schedules and mutant suites, execute protected read-only starter unit tests separately from engine schedules, supply explicit Track A and Track B public contracts, and emit validated `run-record/v1` JSONL with pinned commit SHA, immutable OCI digest, starter hash, patch diff, verifier telemetry, and 17-code priority taxonomy.
5. **OAP scorer integration (`#16`).** `engine/oap_scorer.py`, `proofrig oap-score`, and `proofrig-oap-scorer` bridge `proofrig eval` onto `oap.plugin.v1` with fail-closed diff and symlink tamper pre-checks.
6. **Release #1 preflight controls (`#17`).** `engine/coding_sandbox.py` enforces coding-phase allowlist egress (`api-allowlist-oci` over a `:ro,z` UDS served under SELinux `runcon -t spc_t`, plus `api-allowlist-proxy`). `engine/agent_adapters.py` enforces `Decimal` pre-call turn, per-run USD, aggregate USD, and aggregate billed-GBP cutoffs with SHA-256-verified JSONL transcripts. `engine/public_release.py` exports zero-leakage single-commit public open repositories alongside `docs/venture/research-release-1-report-template.md`.
7. **Reproducible distribution and deploy checks (`#18`).** `pyproject.toml` (`uv_build`), `scripts/build-release` (`SHA256SUMS.txt`, `release-manifest.json`), `packaging/grader.Containerfile`, `scripts/build-grader-image`, `scripts/check-web-deploy`, and `.github/workflows/release.yml` package the CLI, offline grader OCI image, and Cloudflare Workers build reproducibly.

## 4. Authoritative roadmap (30 days, 90 days, 6 months, 12 months)

### Next 30 days (Days 1 to 30)

- Step 1 core engineering and zero-cost Release #1 preflight controls (`£0` cash, local CPU and Podman) are complete on `origin/main` (`10df640`, PRs `#1` through `#18`), and this change adds `engine/release1_analysis.py` and `scripts/analyze_release1.py` alongside `docs/venture/research-release-1-report-template.md` for deterministic report generation.
- Obtain explicit founder approval for the Research Release #1 budget ceiling (`£150` lean pilot, `£450` recommended 6-config with 25% retry reserve, or `£520` full 7-config) and exact model list.
- Inside that approved cap, execute the bounded 1-trial-per-scenario live dry run through the isolated adapters (`research-release-1.md` Section 10 item #5), then run the full approved matrix on the audited local single-container grading sandbox (disclosing non-out-of-container isolation explicitly), audit 100% of passing and failing diffs and transcripts, and publish the report plus JSONL bundle (Days 27 to 35 target, overlapping Day 30).
- Begin qualified discovery calls (continuing into Days 31 to 90 to reach `25` cumulative calls, `15` Eval and `10` Enterprise).

### Next 90 days (Days 31 to 90)

- During **Days 36 to 60**, first verify pinned offline full-suite OCI execution in both selected external language ecosystems (since `engine/sandbox/runtime.py` is Python `pr01..pr03` only), then run the timeboxed, internal-only **20-fix Environment Factory blind validation** ([environment-factory-validation.md](environment-factory-validation.md), `$225` / `£180` post-approval API cap) alongside thin **[Harbor](https://www.harborframework.com/)** and **[UK AISI Inspect AI](https://inspect.aisi.org.uk/)** adapters. Keep this gate strictly non-blocking for Tier-1 work.
- Build the **trusted out-of-container grading boundary** ([architecture.md](architecture.md) Section 5) before delivering any certified evaluation, public leaderboard, or commercial lab pack.
- Reclassify `PR-01..03` permanently as the Public Reference Split.
- Author **`5 to 7` new mutation-verified Tier-1 scenarios (`PR-04..PR-10`)** kept strictly private with rotating parametric fault seeds. Include at least a subset of **independently selected** (non-failure-filtered) scenarios so future studies can estimate real prevalence honestly.
- Finish reaching **`25` cumulative qualified discovery calls** (`15` Eval and `10` Enterprise total including Days 1 to 30).
- Close first real revenue proof, either `>= 2` signed paid Eval pack licenses or paid pilots (`£20k+` each) or `>= 2` paid Enterprise self-hosted qualification pilots (`£15k to £40k` each). Turn on `Learn` BYOP Pro (`£99/yr`) checkout only if neither Section 5 Learn abandonment trigger fires (`< 5%` first-replay completion or zero starter downloads; either overrides billing eligibility), every unique first-replay finisher enrolled during the 30-day post-publication window finishes a full 30-day follow-up window (**project Days 82 to 95** for a Day 22 to 35 release), and the enrolled cohort reaches `>= 20%` qualifying return (defined in Section 5, excluding starter downloads alone). Repeat play itself is not revenue proof.

### Six months (Months 4 to 6)

- Grow the private library to `15 to 20` mutation-verified Tier-1 scenarios across 4 failure classes, reducing authoring time from `3 to 10` days down to `1 to 3` days via shared scenario runner helpers. Advance Tier-2 repo-native hardening only if [environment-factory-validation.md](environment-factory-validation.md) Section 7 returned `PASS`. A `NARROW` verdict retains only the internal test-gap audit helper.
- Publish a versioned public evaluation suite (`proofrig-eval-v1`) **only if** sample size (`>= 15` non-contaminated scenarios including independently selected tasks), trusted out-of-container grading, `k >= 5` trials, and full audits support defensible comparisons. Do not launch a leaderboard earlier.
- Concentrate engineering on whichever commercial channel proved revenue at Day 90 (Eval lab packs vs Enterprise self-hosted qualification). Keep hiring tied to collected revenue and never cross into premature 6-FTE burn while ARR sits under `£1M`.
- Expose Environment Factory capabilities as one focused open subcommand inside `proofrig` **only after** PASS on the 20-fix validation **and** `>= 2` external teams or paid Enterprise design partners running it unaided ([architecture.md](architecture.md) Section 4).
- Build the **Prime Intellect `verifiers`** adapter **only** if paying lab or RL demand validates a funded `£50k+` parametric RL pilot.

### Twelve months (Months 7 to 12)

- Operate a lean, profitable proving ground (`2 to 4` FTEs funded from collected cash flow, tracking toward the `3-FTE` profitable floor or `10-FTE` recurring-ARR trajectory in [model/expanded_economics.txt](model/expanded_economics.txt)).
- Open a vetted community scenario submission program with automated mutation, ablation, and leakage admission gates and paid bounties or royalties for accepted private packs.
- Optionally run a small research spike on **executable engineering rules** (starting with Candidate Rule #1 in [architecture.md](architecture.md) Section 8) only once collected core revenue funds R&D.
- Maintain zero dependency on VC funding or an acquisition exit.

## 5. Validation milestones and kill / narrow / abandon criteria

Adoption and revenue are tracked separately so unpaid adapter stars never mask a failed commercial model.

| Track | Qualified sample and window | Adoption signal | Revenue pass bar | Narrow / divergence action | Kill / abandon trigger |
|---|---|---|---|---|---|
| **ProofRig Learn** | Unique visitors completing their first interactive replay during the 30-day post-publication window (project Days 22 to 52 or 35 to 65), each observed for 30 full follow-up days | Adoption counts finishers who download a starter or return. Billing denominator is unique first-replay finishers enrolled in that 30-day window. Billing numerator is enrolled finishers returning at least `7` days later (within `30` days of first completion) to run a second replay or submit a local BYOP check (excluding starter downloads alone). | Turn on `£99/yr` BYOP Pro billing only if neither abandonment trigger fires (abandonment overrides billing eligibility), full follow-up completes (project Days 82 to 95 for a Day 22 to 35 release), and the enrolled cohort reaches `>= 20%` qualifying repeat-play return. Revenue proof requires paid conversions tracked afterward. | High one-off traffic with low repeat return keeps `Learn` as a free public companion to `Eval`. Skip B2C billing and hosted LLMs. | `< 5%` first-replay completion (unique first-replay finishers divided by unique first-replay starters in the same 30-day post-publication window) or zero starter downloads after UX redesign overrides billing eligibility, freezes web arena work, and keeps CLI and `Eval` only. |
| **ProofRig Eval** (Phase 2 commercial packs) | `15` qualified lab or agent-builder calls (from Research Release #1 publication through Day 90, cumulative) | `>= 3` external teams running Harbor or Inspect adapters in active pipelines. | `>= 2` signed paid Eval pack licenses or paid pilots (`£20k+` each). | If adoption is `>= 3` and paid is `0`, keep open adapters minimal as community credibility and stop lab-pack sales. If only agent startups buy (`£6k to £15k/yr`), pivot pricing to team CI eval subscriptions. | After `15` qualified calls and Release #1, zero teams willing to pay for private held-out packs stops commercial Eval pack buildout. |
| **ProofRig Enterprise** | `10` qualified VP Eng or Staff SRE calls (from Research Release #1 publication through Day 90, cumulative) | `>= 2` teams share redacted postmortem or scenario specs for evaluation. | `>= 2` paid design-partner pilots (`£15k to £40k` each). | If buyers want only internal engineer training (`£5k/yr`), reuse `Learn` BYOP packs with zero custom runner buildout (`economics.py` `12-FTE Lean PLG` model). | Zero security or procurement paths or zero teams willing to pay `>= £15k/yr` after `10` qualified calls defers Enterprise without building SSO or enterprise SaaS. |
| **RL Training Environments** | Lab buyer calls (Months 4 to 6) | Technical scoping with `>= 1` post-training team. | `>= 1` signed funded pilot (`£50k+`) for parametric rollout packs. | If labs want eval-only packs, remain strictly eval-only. | Zero funded RL pilot by Month 6, or reward-hacking or rollout cost breaking solo economics, abandons the RL track. |
| **Environment Factory** (Tier-2 repo-native hardening) | `20` pre-registered merged PRs across `2` unrelated external repos ([environment-factory-validation.md](environment-factory-validation.md), Days 36 to 60; Section 7 authoritative) | Incomplete execution (`C11 > 0`) stops decisions first. On a completed cohort (`C11 == 0`), precedence is `ABANDON`, then `INCONCLUSIVE`, then `PASS`, then `NARROW`. Exclude `C10` from primary and secondary codes via `eligible_provisional`, `zero_touch_eligible`, and `scored_eligible`. **PASS** requires `((n_zero_touch_eligible >= 8) OR (n_final_accepted >= 10)) AND (min_final_per_repo >= 3)`, Arm B FP `<= 0.05` (`total_distinct_valid_alternatives >= 10`, zero coupling rejections), `net_lift_count = confirmed_B_only_caught >= 4` AND `net_lift_pp >= 25.0`, `confirmed_source_2a_escape_cases >= 2`, `initial_reproducibility >= 0.95` (controls valid `3/3`), amortised human `<= 30 min`, API `<= $15.00`, and actual loaded cost `<= £65.00`. | No standalone revenue required at Stage 1. External `proofrig` CLI subcommand requires `PASS` plus `>= 2` external teams or paid Enterprise pilots running it unaided. | **NARROW** stops automated-factory claims, skips any CLI, and retains only an internal test-gap audit helper. **`INCONCLUSIVE`** prohibits `PASS` when `C11 > 0`, `total_distinct_valid_alternatives < 10`, `total_verified_defective == 0`, or `confirmed_source_2a_escape_cases < 2`. | **ABANDON** fires on a completed cohort on ANY trigger. Triggers are `n_final_accepted < 6`, `min_final_per_repo < 2`, Arm B FP `> 0.10` (`total_distinct_valid_alternatives >= 10`), `net_lift_count < 2` or `net_lift_pp < 10.0` (`total_verified_defective >= 4`), `initial_reproducibility < 0.85` (`n_scored_eligible >= 5`), amortised human `> 60 min`, or amortised API `> $30.00` (`n_final_accepted >= 6`). |
| **Executable engineering rules** | Deferred post-Month-6 research only | None yet (zero build started). | Not applicable until core Eval or Enterprise revenue funds R&D. | Start strictly with Candidate Rule #1 (contract-linked pre-fix failure evidence) once funded. | Zero core revenue pull or no clear advantage over existing CI or static gates leaves the track deferred. |

## 6. Budget envelope (personal cash ceiling is £2,000)

Explicit founder approval is required before any cash spend, paid API run, or external publication.

| Line item | Ceiling (£) | Timing and gate |
|---|---:|---|
| Step 1 core hardening, `proofrig eval`, OAP scorer, Release #1 preflight, distribution tooling | £0 | Step 1 (Days 1 to 26, done on local CPU). |
| Research Release #1 API hard cap (including 25% retry and rerun reserve) | £520 | Step 2 post-approval (whichever trips first, `$190` or `£150` lean pilot, `$565` or `£450` recommended 6-config, or `$657` or `£520` full 7-config). |
| Environment Factory 20-fix validation API hard cap (including 25% retry reserve) | £180 | Step 3 post-approval (Days 36 to 60, `$225` cap at `£0.80` per USD, all 20 cases budgeted). |
| Domain (`proofrig.dev` / `proofrig.sh`), static hosting, small demo grader | £150 | Post-approval. |
| Uncommitted reserve (held; zero pre-allocation to hosted B2C LLMs) | £1,150 | Held until collected revenue justifies spend. |
| **Total personal cash ceiling** | **£2,000** | **Hard stop without explicit founder approval.** |
