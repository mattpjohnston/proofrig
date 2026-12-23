# ProofRig roadmap and validation gates

**Canonical source for build status, sequencing, 30-day / 90-day / 6-month / 12-month milestones, kill criteria, and budget envelope. Replaces `first-30-days.md`. Updated 23 December 2026 against reconciled `origin/main` (`54e5122`).**

ProofRig expands into a proving ground for AI software engineering without launching three businesses at once. One hardened core engine ships first, followed by Research Release #1 and qualified buyer discovery across Eval and Enterprise.

## 1. Repository status reconciliation (23 December 2026)

| Workstream | Status | Evidence / notes |
|---|---|---|
| Scenario engines (`PR-01`, `PR-02`, `PR-03`) | Hardened & verified (Section 3 complete) | `engine/pr01_checkout/`, `engine/pr02_llm_batcher/`, `engine/pr03_checkpoint_fanout/` (`27` defective mutants, `6` valid architectures). `PR-02` implements `verify_zero_leakage()` with fail-closed enforcement in `engine/api.py`; `PR-01..03` shuffle and replay duplicated telemetry records without short-circuiting to compute `consistent`; `engine/sandbox/worker.py` serializes `consistent` across all three scenarios. |
| Local OCI sandbox runner | Hardened for local practice only | `engine/sandbox/runtime.py` & `worker.py` (`--network=none`, `--pull=never` with explicit missing-image errors, OCI digest lookup, read-only starter unit-test sandbox, verified via `./scripts/test-sandbox`). Still stages grader and submission in one interpreter; **out-of-container trusted verifier remains required in Days 31 to 90 before certified grading** ([architecture.md](architecture.md)). |
| Local Grader HTTP API & BYOP CLI | Shipped & fail-closed | Python 3.14 + Litestar 2.25.0 Grader API (`engine/api.py`, fail-closed `verify_zero_leakage()` registry check) and CLI (`engine/cli.py`: `init`, `grade`, `pack`, `eval`, `serve`), verified by `tests/test_api_and_starters.py` and `tests/test_eval_and_packs.py`. |
| Interactive web UI (`apps/web/`) & CI | Reconciled on `origin/main` (`54e5122`) | TanStack Start, React 19, Cloudflare Workers, self-hosted Instrument Sans and Paper Mono fonts (`#1`), incident-first review replay (`#3`), parallel CI lanes (`#4`), and live local grading against the Litestar Grader API (`#5`). |
| Economics checks (`scripts/check`) | Pinned & verified | `chaos_check.py`, `economics.py`, and `expanded_economics.py` are all diffed against their pinned `.txt` outputs and checked by `ruff` and `ty`. |
| `proofrig eval` CLI, `run-record/v1`, `proofrig-pack/v1` open/withheld split | **Shipped & verified (Section 3 complete)** | `engine/pack.py`, `engine/run_record.py`, `engine/eval_runner.py`, and `engine/cli.py` verified by offline stub-agent E2E tests and live Podman OCI tests in `tests/test_eval_and_packs.py`. |
| Research Release #1 | Core runner done; preflight & founder approval pending | Protocol in [research-release-1.md](research-release-1.md). Requires coding-phase network isolation, metered real-agent adapters with full transcript capture and billed-GBP cap enforcement, public-vs-withheld git repo split, and explicit founder approval before any API spend or publication. |
| Trusted out-of-container verifier | Not built yet | Hard gate in Days 31 to 90 before certified evaluations or commercial lab delivery. |
| Harbor / Inspect AI adapters | Not built yet | Scheduled strictly for **Days 31 to 90** (not Release #1 dependencies). |
| Prime Intellect `verifiers` adapter | Conditional (Month 4+) | Build only if paying lab or RL buyers request it. |
| Private `PR-04+` held-out packs & Enterprise runner | Not built yet | Gated on Research Release #1 and qualified buyer discovery. |
| Environment Factory (Tier-2 repo-native hardening) | Manual study audited; validation designed | Audited in [evidence.md](evidence.md) Section 5; bounded 20-fix blind validation protocol in [environment-factory-validation.md](environment-factory-validation.md). Not built yet. |
| Executable engineering rules | Deferred research, not started | Post-Month-6 research opportunity only; zero build work started. |
| Billing, SSO, hosted sandboxes, RL training packs | Not built yet | Deferred until real paid demand exists. |

## 2. Optimal execution sequence

```text
Step 1 (Days 1-21, £0, DONE): PR-01/02/03 remediations (including duplicate replay
                             and worker.py consistent) + proofrig eval + run-record/v1
                             + proofrig-pack/v1 split (origin/main PRs #1-#5 reconciled)
Step 2 (Days 22-35, <=£520): Finish Release #1 preflight (coding isolation, metered
                             real adapters, transcript capture, GBP cap, repo split),
                             execute & publish Research Release #1, then start 25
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

**Why Step 3 sits in Days 36 to 60.** Running Environment Factory validation before Steps 1 and 2 would delay Research Release #1 and force throwaway scripts before `proofrig-pack/v1`, `run-record/v1`, and the offline OCI runner exist. `engine/sandbox/runtime.py:23,37-41,298-358` currently supports only Python `pr01..pr03`, so Step 3 begins with a minimal multilingual offline OCI smoke test for both selected external ecosystems. This experiment runs in Days 36 to 60 (internal, `$225` / `£180` hard cap at `£0.80` per USD) and does not block Harbor/Inspect adapters or the trusted out-of-container verifier. It measures Tier-2 automation yield, false-positive rate, incremental defect detection, reproducibility, and cost per accepted **public-PR** environment. Whether those numbers reduce custom engineering labour on private customer repositories or speed up Tier-1 systems authoring remains a separate hypothesis requiring direct customer and Tier-1 measurements.

Do not hire ahead of revenue. `expanded_economics.py` shows a 6-FTE Bear (`£0.86M` closing RecARR) burns `-£0.12M` FCF while a 3-FTE Bear earns `+£0.15M` FCF.

## 3. Step 1 core foundation (completed on `feat/roadmap-section3-and-eval`)

All seven Step 1 engineering items are implemented and verified locally (`£0` cash; Research Release #1 paid runs and the Days 31 to 90 trusted out-of-container certified verifier remain unexecuted):
1. **Done:** `PR-02` implements `verify_zero_leakage()`, and `engine/api.py` fails closed on startup and export if any scenario omits it.
2. **Done:** `PR-01` `grade_spec_across_mutants()` shuffles all `(implementation, schedule)` pairs and evaluates every record without short-circuiting. `PR-01`, `PR-02`, and `PR-03` deliberately replay identical telemetry records in independently shuffled positions before setting `consistent = True`. `engine/sandbox/worker.py` serializes `consistent` across all three scenarios, and `engine/sandbox/runtime.py` passes `--pull=never` with clear missing-image errors.
3. **Done:** `scripts/check` diffs `docs/venture/model/expanded_economics.py` against `expanded_economics.txt`.
4. **Done:** `proofrig eval` accepts a starter pack or scenario, agent command/adapter, `--track fix|spec`, `--trials k`, `--max-cost-usd`, `--max-total-cost-usd`, `--max-turns`, `--timeout-seconds`, and `--output run.jsonl`, runs the protected read-only starter unit-test suite separately from engine schedules, and supplies explicit public Track A and Track B requirements.
5. **Done:** `proofrig eval` emits validated `run-record/v1` JSONL with pinned commit SHA, OCI image digest, starter hash, patch diff, verifier telemetry, exhaustive priority-ordered primary and secondary taxonomy codes, token and cost fields, host load, and wall-clock time.
6. **Done:** `proofrig eval` passes offline E2E tests against deterministic stub agents (passing, failing starter tests, failing withheld schedule, Track B `A5a`/`A5b`/`A5c`, timeout, per-run and aggregate budget cap, cheat/tamper, and syntax error stubs), live Podman OCI container tests in `./scripts/test-sandbox`, and `./scripts/check`.
7. **Done:** `engine/pack.py` defines and validates `proofrig-pack/v1`, cleanly separating open starter assets from withheld schedules and mutant batteries across `PR-01`, `PR-02`, and `PR-03`.

## 4. Authoritative roadmap (30 days, 90 days, 6 months, 12 months)

### Next 30 days (Days 1 to 30): Finish Release #1 preflight and execute Research Release #1

- Section 3 core engineering (`£0` cash, local CPU and Podman) is complete on `feat/roadmap-section3-and-eval` (`origin/main` PRs `#1` to `#5`, including incident-first review replay `#3`, parallel CI `#4`, and Python 3.14 + Litestar `#5`, are already reconciled).
- Complete the zero-cost Research Release #1 engineering prerequisites in [research-release-1.md](research-release-1.md) Section 10 (coding-phase network egress isolation, metered real-agent adapters with pre-call spend enforcement and full command/tool transcript capture, billed-GBP ceiling integration, and public-vs-withheld git repo split). Then obtain explicit founder approval for the hard cap (`£150` lean pilot, `£450` recommended 6-config with 25% retry reserve, or `£520` full 7-config), run the bounded 1-trial-per-scenario live dry run within that approved cap, execute the study on the audited local single-container grading sandbox (disclosing non-out-of-container isolation explicitly), audit 100% of failed and passing runs, and publish the report plus JSONL bundle (Days 22 to 35 target, overlapping Day 30).
- Begin qualified discovery calls (continuing into Days 31 to 90 to reach `25` cumulative calls, `15` Eval + `10` Enterprise).

### Next 90 days (Days 31 to 90): Factory gate, trusted verifier, interop adapters, private packs, first revenue

- During **Days 36 to 60**, first verify pinned offline full-suite OCI execution in both selected external language ecosystems (since `engine/sandbox/runtime.py:23,37-41,298-358` is Python `pr01..pr03` only), then run the timeboxed, internal-only **20-fix Environment Factory blind validation** ([environment-factory-validation.md](environment-factory-validation.md), `$225` / `£180` post-approval API cap) alongside thin **[Harbor](https://www.harborframework.com/)** and **[UK AISI Inspect AI](https://inspect.aisi.org.uk/)** adapters. Keep this gate strictly non-blocking for Tier-1 work.
- Build the **trusted out-of-container grading boundary** ([architecture.md](architecture.md) Section 5) before delivering any certified evaluation, public leaderboard, or commercial lab pack.
- Reclassify `PR-01..03` permanently as the Public Reference Split.
- Author **`5 to 7` new mutation-verified Tier-1 scenarios (`PR-04..PR-10`)** kept strictly private with rotating parametric fault seeds. Include at least a subset of **independently selected** (non-failure-filtered) scenarios so future studies can estimate real prevalence honestly.
- Finish reaching **`25` cumulative qualified discovery calls** (`15` Eval + `10` Enterprise total including Days 1 to 30).
- Close first real revenue proof, either `>= 2` signed paid Eval pack licenses or paid pilots (`£20k+` each) or `>= 2` paid Enterprise self-hosted qualification pilots (`£15k to £40k` each). Turn on `Learn` BYOP Pro (`£99/yr`) checkout only if neither Section 5 Learn abandonment trigger fires (`< 5%` first-replay completion or zero starter downloads; either overrides billing eligibility), every unique first-replay finisher enrolled during the 30-day post-publication window finishes a full 30-day follow-up window (**project Days 82 to 95** for a Day 22 to 35 release), and the enrolled cohort reaches `>= 20%` qualifying return (defined in Section 5, excluding starter downloads alone). Repeat play itself is not revenue proof.

### Six months (Months 4 to 6): Depth, defensible benchmark, channel focus

- Grow the private library to `15 to 20` mutation-verified Tier-1 scenarios across 4 failure classes, reducing authoring time from `3 to 10` days down to `1 to 3` days via shared harness helpers. Advance Tier-2 repo-native hardening only if [environment-factory-validation.md](environment-factory-validation.md) Section 7 returned `PASS`; `NARROW` retains only the internal test-gap audit helper.
- Publish a versioned public evaluation suite (`proofrig-eval-v1`) **only if** sample size (`>= 15` non-contaminated scenarios including independently selected tasks), trusted out-of-container grading, `k >= 5` trials, and full audits support defensible comparisons. Do not launch a leaderboard earlier.
- Concentrate engineering on whichever commercial channel proved revenue at Day 90 (Eval lab packs vs Enterprise self-hosted qualification). Keep hiring tied to collected revenue (never cross into premature 6-FTE burn while ARR sits under `£1M`).
- Expose Environment Factory capabilities as one focused open subcommand inside `proofrig` **only after** PASS on the 20-fix validation **and** `>= 2` external teams or paid Enterprise design partners running it unaided ([architecture.md](architecture.md) Section 4).
- Build the **Prime Intellect `verifiers`** adapter **only** if paying lab/RL demand validates a funded `£50k+` parametric RL pilot.

### Twelve months (Months 7 to 12): Repeatable independent business

- Operate a lean, profitable proving ground (`2 to 4` FTEs funded from collected cash flow, tracking toward the `3-FTE` profitable floor or `10-FTE` recurring-ARR trajectory in [model/expanded_economics.txt](model/expanded_economics.txt)).
- Open a vetted community scenario submission program with automated mutation/ablation/leakage admission gates and paid bounties or royalties for accepted private packs.
- Optionally run a small research spike on **executable engineering rules** (starting with Candidate Rule #1 in [architecture.md](architecture.md) Section 8) only once collected core revenue funds R&D.
- Maintain zero dependency on VC funding or an acquisition exit.

## 5. Validation milestones and kill / narrow / abandon criteria

Adoption and revenue are tracked separately so unpaid adapter stars never mask a failed commercial model.

| Track | Qualified sample & window | Adoption signal | Revenue pass bar | Narrow / divergence action | Kill / abandon trigger |
|---|---|---|---|---|---|
| **ProofRig Learn** | Unique visitors completing their first interactive replay during the 30-day post-publication window (project Days 22 to 52 or 35 to 65), each observed for 30 full follow-up days | Adoption counts finishers who download a starter or return. Billing denominator is unique first-replay finishers enrolled in that 30-day window. Billing numerator is enrolled finishers returning at least `7` days later (within `30` days of first completion) to run a second replay or submit a local BYOP check (excluding starter downloads alone). | Turn on `£99/yr` BYOP Pro billing only if neither abandonment trigger fires (abandonment overrides billing eligibility), full follow-up completes (project Days 82 to 95 for a Day 22 to 35 release), and the enrolled cohort reaches `>= 20%` qualifying repeat-play return. Revenue proof requires paid conversions tracked afterward. | High one-off traffic with low repeat return keeps `Learn` as a free public companion to `Eval`. Skip B2C billing and hosted LLMs. | `< 5%` first-replay completion (unique first-replay finishers divided by unique first-replay starters in the same 30-day post-publication window) or zero starter downloads after UX redesign overrides billing eligibility, freezes web arena work, and keeps CLI and `Eval` only. |
| **ProofRig Eval** (Phase 2 commercial packs) | `15` qualified lab or harness-builder calls (from Research Release #1 publication through Day 90, cumulative) | `>= 3` external teams running Harbor or Inspect adapters in active pipelines. | `>= 2` signed paid Eval pack licenses or paid pilots (`£20k+` each). | If adoption is `>= 3` and paid is `0`, keep open adapters minimal as community credibility and stop lab-pack sales. If only harness startups buy (`£6k to £15k/yr`), pivot pricing to team CI eval subscriptions. | After `15` qualified calls and Release #1, zero teams willing to pay for private held-out packs stops commercial Eval pack buildout. |
| **ProofRig Enterprise** | `10` qualified VP Eng or Staff SRE calls (from Research Release #1 publication through Day 90, cumulative) | `>= 2` teams share redacted postmortem or scenario specs for evaluation. | `>= 2` paid design-partner pilots (`£15k to £40k` each). | If buyers want only internal engineer training (`£5k/yr`), reuse `Learn` BYOP packs with zero custom runner buildout (`economics.py` `12-FTE Lean PLG` model). | Zero security or procurement paths or zero teams willing to pay `>= £15k/yr` after `10` qualified calls defers Enterprise without building SSO or enterprise SaaS. |
| **RL Training Environments** | Lab buyer calls (Months 4 to 6) | Technical scoping with `>= 1` post-training team. | `>= 1` signed funded pilot (`£50k+`) for parametric rollout packs. | If labs want eval-only packs, remain strictly eval-only. | Zero funded RL pilot by Month 6, or reward-hacking or rollout cost breaking solo economics, abandons the RL track. |
| **Environment Factory** (Tier-2 repo-native hardening) | `20` pre-registered merged PRs across `2` unrelated external repos ([environment-factory-validation.md](environment-factory-validation.md), Days 36 to 60; Section 7 authoritative) | Incomplete execution (`C11 > 0`) stops decisions first. On a completed cohort (`C11 == 0`), precedence is `ABANDON`, then `INCONCLUSIVE`, then `PASS`, then `NARROW`. Exclude `C10` from primary and secondary codes via `eligible_provisional`, `zero_touch_eligible`, and `scored_eligible`. **PASS** requires `((n_zero_touch_eligible >= 8) OR (n_final_accepted >= 10)) AND (min_final_per_repo >= 3)`, Arm B FP `<= 0.05` (`total_distinct_valid_alternatives >= 10`, zero coupling rejections), `net_lift_count = confirmed_B_only_caught >= 4` AND `net_lift_pp >= 25.0`, `confirmed_source_2a_escape_cases >= 2`, `initial_reproducibility >= 0.95` (controls valid `3/3`), amortised human `<= 30 min`, API `<= $15.00`, and actual loaded cost `<= £65.00`. | No standalone revenue required at Stage 1. External `proofrig` CLI subcommand requires `PASS` plus `>= 2` external teams or paid Enterprise pilots running it unaided. | **NARROW** stops automated-factory claims, skips any CLI, and retains only an internal test-gap audit helper. **`INCONCLUSIVE`** prohibits `PASS` when `C11 > 0`, `total_distinct_valid_alternatives < 10`, `total_verified_defective == 0`, or `confirmed_source_2a_escape_cases < 2`. | **ABANDON** fires on a completed cohort on ANY trigger. Triggers are `n_final_accepted < 6`, `min_final_per_repo < 2`, Arm B FP `> 0.10` (`total_distinct_valid_alternatives >= 10`), `net_lift_count < 2` or `net_lift_pp < 10.0` (`total_verified_defective >= 4`), `initial_reproducibility < 0.85` (`n_scored_eligible >= 5`), amortised human `> 60 min`, or amortised API `> $30.00` (`n_final_accepted >= 6`). |
| **Executable engineering rules** | Deferred post-Month-6 research only | None yet (zero build started). | Not applicable until core Eval or Enterprise revenue funds R&D. | Start strictly with Candidate Rule #1 (contract-linked pre-fix failure evidence) once funded. | Zero core revenue pull or no clear advantage over existing CI or static gates leaves the track deferred. |

## 6. Budget envelope (personal cash ceiling: £2,000)

Explicit founder approval is required before any cash spend, paid API run, or external publication.

| Line item | Ceiling (£) | Timing & gate |
|---|---:|---|
| Section 3 hardening, `proofrig eval`, `run-record/v1`, stub E2E tests | £0 | Step 1 (Days 1 to 21, local CPU). |
| Research Release #1 API hard cap (including 25% retry and rerun reserve) | £520 | Step 2 post-approval (whichever trips first, `$190` or `£150` lean pilot, `$565` or `£450` recommended 6-config, or `$657` or `£520` full 7-config). |
| Environment Factory 20-fix validation API hard cap (including 25% retry reserve) | £180 | Step 3 post-approval (Days 36 to 60, `$225` cap at `£0.80` per USD, all 20 cases budgeted). |
| Domain (`proofrig.dev` / `proofrig.sh`), static hosting, small demo grader | £150 | Post-approval. |
| Uncommitted reserve (held; zero pre-allocation to hosted B2C LLMs) | £1,150 | Held until collected revenue justifies spend. |
| **Total personal cash ceiling** | **£2,000** | **Hard stop without explicit founder approval.** |
