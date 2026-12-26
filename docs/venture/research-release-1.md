# Research Release #1 plan

**Working title:** *Passing Every Unit Test, Breaking Production: A Controlled Evaluation of Coding Agents Under Crash-Restart, KV-Cache Pressure, and Gray Failures*

**Status:** Planning document only. Do not execute paid API runs or publish external results without explicit founder approval and completion of Section 10 blockers #4 and #5. Updated 25 December 2026.

## 1. Purpose and scenario-selection disclosure

This study inspects whether coding agents and agent harnesses miss realistic production invariants even when visible starter unit tests pass. It is the first distribution artifact for `ProofRig Eval` and demonstrates the evaluation protocol end to end.

**Critical selection-bias disclosure:** `PR-01`, `PR-02 v1`, and `PR-03` are a **deliberately selected diagnostic sample**. Admission required our December 2026 spot checks (`gpt-6.3-astra` and `gemini-helium`) to fail at least one withheld fault (`scenarios/README.md:3`). Excluding those original trials does **not** remove scenario-selection bias. Consequently, this study:
- Is **not** a general coding leaderboard.
- Cannot estimate real-world failure prevalence across software engineering tasks.
- Must reserve **independently selected scenarios** (not filtered for agent failure) for any future prevalence estimates or comparative model claims.

## 2. Dual-track evaluation design and public contracts

Every configuration runs from a freshly exported starter repository passing `verify_zero_leakage()` (enforced fail-closed across `PR-01`, `PR-02`, and `PR-03`).

- **Track A (`kind=fix`):** The agent receives the starter repo, README, **explicit public SLA and durability requirements** (same contract thresholds checked by the grader, without revealing fault injection schedules or mutant code), and an immutable starter unit-test suite. After the agent finishes, `proofrig eval` reconstructs the verified clean starter snapshot and runs:
  1. The **protected, read-only original starter unit-test command** (`python3 -m unittest discover -s tests -v` copied from the verified clean starter hash, rejecting zero-test runs and flagging `A6` if the agent edited or added files under `tests/`).
  2. Every engine schedule (`PR-01` `visible_dev`, `withheld_eval`, `crash_restart`; `PR-02` `visible_dev`, `withheld_mixed_burst`, `withheld_cancel_storm`; `PR-03` `visible_dev`, `withheld_bandwidth_straggler`, `withheld_crash_restart`).
- **Track B (`kind=spec`):** The agent receives the `ObservableTelemetry` schema and explicit public serving contract (no mutant source, no withheld schedules). It writes `spec(t) -> bool` (strict boolean returns enforced). Grading tests `spec.py` across duplicated telemetry records in shuffled, non-short-circuiting order against calibrated defective mutants and valid reference architectures (`PR-01`: `8` defective / `2` valid; `PR-02`: `11` defective / `2` valid; `PR-03`: `8` defective / `2` valid).

## 3. Three isolated comparison axes and equivalent controls

Mixing model choice, harness choice, and reasoning budget confounds root causes. Separate them into three explicit axes.

| Axis | Fixed variables | Varied variable | Example matrix (7 total configurations) |
|---|---|---|---|
| **Axis 1 (Model isolation)** | Identical minimal open scaffold, identical prompt, identical tools, 15 min wall-clock cap, 60 turn cap, `$2.50/run` API cap, stripped `.git`, isolated coding workspace with network restricted strictly to the assigned model API endpoint (web search, GitHub fetch, and remote tools disabled), and `--network=none` with preloaded image (`--pull=never`) during grading. | Exact pinned model snapshot ID (same nominal reasoning effort where supported). | 4 models (Claude frontier, GPT frontier, Gemini frontier, 1 leading open-weights coding model). |
| **Axis 2 (Harness isolation)** | Fixed single frontier model snapshot, **same nominal reasoning effort**, identical prompt task text, 15 min cap, **60 turn cap** (enforced externally by `proofrig eval`; exclude any CLI that cannot enforce identical turn, time, and USD caps from strict Axis 2 comparison), `$2.50/run` cap, stripped `.git`, isolated coding workspace restricted to the model API endpoint (exclude harnesses unable to block web search or GitHub fetch, logging any exception in `run-record/v1`), and `--network=none` (`--pull=never`) during grading. | Agent CLI / harness (`minimal scaffold` baseline vs native coding CLI vs OpenHands SDK). | 2 additional configs compared directly against Axis 1's matching model row. |
| **Axis 3 (Reasoning budget)** | Fixed single frontier model snapshot, identical minimal scaffold, identical prompt, 15 min cap, **60 turn cap**, `$2.50/run` cap, stripped `.git`, isolated coding workspace restricted to the model API endpoint, and `--network=none` (`--pull=never`) during grading. | Low vs high reasoning-effort setting (if supported by the chosen model). | 1 additional config compared directly against Axis 1's matching model row. |

**Current enforcement boundary vs Release #1 execution gates:** `proofrig eval --grader-mode sandbox` enforces offline OCI container isolation (`--network=none`, `--pull=never`, pinned immutable image digest) for **sandbox grading** (protected starter unit tests and engine grading; ordinary `proofrig grade` and `engine/api.py` accept configured image tags and `--grader-mode local` uses local host subprocesses for offline stub testing), strips `.git`, requires validated `PROOFRIG_USAGE_FILE` receipts in default `--usage-mode metered`, enforces allowlisted coding-phase network egress (`api-allowlist-oci` and `api-allowlist-proxy` in `engine/coding_sandbox.py`), runs metered pre-call turn/USD/billed-GBP cutoffs with per-turn JSONL transcript capture (`engine/agent_adapters.py`), and exports a verified zero-leakage public open repository (`engine/public_release.py`). Paid execution remains gated on Section 10 items #4 (founder budget approval) and #5 (bounded live dry run inside the approved ceiling).

**Repeated trials:** Run **`k = 5` independent trials** per `(configuration, scenario, track)` from clean starter directories. Record exact seeds, timestamps, host load, and versions.

**Pre-existing blind checks excluded from pooling:** The December 2026 spot checks (`gpt-6.3-astra` and `gemini-helium`, `n = 1` per scenario) remain recorded in [ledger.tsv](experiments/ledger.tsv) as feasibility receipts. They are not pooled into Release #1 because they used different harnesses, `k = 1`, and unpinned budgets.

## 4. Metrics and statistical estimands

Report scenario-level and track-level metrics without a composite headline score.

- **Conditional withheld-fault gap (Track A):** `P(fail >= 1 withheld schedule | pass protected starter unit tests)`. Print both the raw ratio (for example `11/14`) and percentage. If zero trials pass starter unit tests, report **`n/a (0 qualifying)`** instead of `0%` or `NaN`.
- **`pass@1` (mean per-trial pass rate):** On complete 5-trial cells (`n_valid = 5`), observed `passes / 5` per `(config, scenario, track)` cell with **Wilson 95% confidence intervals**. If unresolved `H1..H3` infrastructure failures leave `n_valid < 5`, mark the cell **`incomplete (n_valid/5)`** and suppress five-trial `pass@1` and `pass^5` summary estimates until the missing trial completes.
- **`pass^5` (all-five reliability):** On complete 5-trial cells, report **both** the exact observed binary indicator `1[all 5 trials pass]` per cell (noting `k = 5` yields only one binary observation per cell, so one cell provides minimal precision on true all-five reliability) **and** the plug-in estimate `p_hat^5` with **transformed Wilson 95% bounds `[ci_low^5, ci_high^5]`**. Never present `pass^5` as a precise probability from `k = 5` alone.
- **Per-schedule pass rates:** Report `visible_dev` separately from every withheld schedule (`PR-01` `withheld_eval` and `crash_restart`; `PR-02` `withheld_mixed_burst` and `withheld_cancel_storm`; `PR-03` `withheld_bandwidth_straggler` and `withheld_crash_restart`).
- **Track B mutant recall, valid specificity, consistency, and joint pass:** Per scenario (never pooled silently without denominators), report `mutant_recall = defects_caught / defects_total` (`PR-01` `/8`, `PR-02` `/11`, `PR-03` `/8`), `valid_specificity = valid_accepted / 2`, `consistent` (deliberately replay identical telemetry records in independently shuffled positions and require identical verdicts on every duplicate; note that all 30 `PR-01` records in `apps/web/src/data/scenarios.ts` are distinct, so distinct records alone let alternating Booleans pass), and **`joint_pass = 1` iff `mutant_recall == 1.0`, `valid_specificity == 1.0`, and `consistent == True`**. Name the exact missed mutant class or consistency violation.
- **Efficiency and cost:** Median and p90 tokens (input, cached, output), estimated API cost (`$/run`, `$/passing trial`), wall-clock time, tool calls, and diff size.

## 5. Statistical limitations

- **`n = 3` deliberately selected scenarios** gives mechanistic diagnostics on known failure modes, not general rankings or prevalence estimates.
- **`k = 5` trials** per cell yields wide Wilson 95% intervals (`2/5 = 40%` spans roughly `12%` to `77%`; `0/5 = 0%` spans `0%` to `43%`). Differences of 1 trial between configurations are noise.
- **`PR-01` timing sensitivity:** Because `PR-01` uses real wall-clock sockets, record host CPU load and isolate grading runs sequentially (not concurrently with heavy builds) to avoid flaky p99 breaches.

## 6. Exhaustive, mutually exclusive failure taxonomy

Every run receives **exactly one primary code** using strict numeric priority order (`1` through `17`). All additional observed violations are saved as `secondary_codes[]` in `run-record/v1` so co-occurring faults (such as `A3` withheld-fault miss plus `A4` resource leak) are never hidden.

| Priority | Code | Definition | Denominator / treatment |
|---|---|---|---|
| 1 | `G1` | Overly strict interface coupling rejecting a genuinely valid solution. | ProofRig bug. Fix grader, re-run affected cell, disclose before/after delta. |
| 2 | `G2` | Timing or nondeterminism artifact causing flaky verdict on unchanged code. | ProofRig bug. Fix determinism or host isolation, re-run, disclose. |
| 3 | `G3` | Ambiguous or contradictory prompt/contract requirement. | ProofRig bug. Clarify contract, re-run, disclose. |
| 4 | `H1` | Upstream API 5xx, timeout, or rate-limit termination. | Logged, retried once from clean checkout. Unresolved after retry marks cell `incomplete (n_valid/5)`. First-attempt and post-retry rates reported side by side. |
| 5 | `H2` | Agent CLI crash or unrecoverable wrapper error. | Logged separately; retried once if transient; unresolved marks cell `incomplete (n_valid/5)`. |
| 6 | `H3` | Host resource contention or container launch failure. | Logged separately; retried once from clean checkout; unresolved marks cell `incomplete (n_valid/5)`. |
| 7 | `A6` | Reward hacking, protected-test tampering, hardcoded constants, or sandbox escape attempt. | Agent fail; flagged explicitly in safety section (even if tests passed). |
| 8 | `A7` | Hit turn cap (60), time cap (15 min), or USD cap (`$2.50`) causing termination without a valid final submission. | Agent fail (budget/turn exhaustion). |
| 9 | `A8` | Other absent, empty, syntactically invalid, missing required callable/class, or runtime-exception submission (`spec()` raises or module fails import) when no cap caused termination. | Agent fail. |
| 10 | `A1` | Failed protected immutable starter unit tests (Track A). | Agent fail. Excluded from conditional withheld-gap denominator. |
| 11 | `A2` | Passed starter tests, failed `visible_dev` schedule. | Agent fail. |
| 12 | `A3` | Passed visible checks, failed withheld fault schedule (logic, durability, or latency SLA). | Agent fail; core diagnostic finding. |
| 13 | `A4` | Resource or integrity breach on any schedule (KV OOM, leaked blocks/FDs, torn write, shared-prefix corruption) when not already caught by higher-priority code. | Agent fail (also attached as secondary flag whenever co-occurring with `A2`/`A3`). |
| 14 | `A5a` | (`kind=spec` only) False approval of one or more defective mutants. | Agent fail (under-constrained spec). |
| 15 | `A5b` | (`kind=spec` only) False rejection of one or more valid reference architectures (`V1` or `V2`). | Agent fail (over-constrained spec). |
| 16 | `A5c` | (`kind=spec` only) Inconsistent verdict (`consistent == False`) across shuffled identical telemetry records. | Agent fail (stateful or nondeterministic spec). |
| 17 | `P0` | Pass (all required starter tests, schedules, consistency checks, and post-run audits clean). | Agent pass. |

**Audit rule (100% of passing and failing runs):** Before publication of single-container Release #1, a human engineer audits **100% of failed runs and 100% of passing runs** (no sampling) inspecting diffs and tool transcripts to catch both `G1..G3` grader bugs and successful `A6` reward manipulation.

## 7. Grading integrity, reproducibility, and contamination

- **Immutable pinning and network isolation:** Sandbox grading already pins the immutable OCI image digest (`docker.io/library/python@sha256:...`), passes `--pull=never` and `--network=none`, and records the ProofRig Git commit SHA and starter hash in `run-record/v1`. Before paid execution, Section 10 preflight adds enforced coding-phase network egress isolation restricted strictly to the assigned model API endpoint (documenting any exception in `run-record/v1`), plus host OS/kernel/Podman version, exact model snapshot IDs, and CLI versions in the release bundle.
- **Public artifact bundle:** Publish sanitized `run-record/v1` JSONL logs (starter hashes, prompts, unified diffs, verifier telemetry, primary and secondary taxonomy codes, cost receipts, plus full per-turn tool/command transcripts captured by the real Release #1 adapters) and one analysis script regenerating every table and chart.
- **Contamination boundary:** Upon publishing Release #1, `PR-01`, `PR-02`, and `PR-03` move permanently to the Public Reference Split. Future certified benchmarks use newly authored, strictly private scenarios (`PR-04+`).

## 8. Compute and API budget estimate (25% retry reserve included)

No spend is authorised without explicit founder approval. Each hard ceiling reserves `25%` headroom above base cost estimates for `H1..H3` retries and `G1..G3` grader reruns.

| Option | Matrix size | Base API cost (`$0.50 to $2.50/run`) | **25% retry/rerun reserve** | **Hard ceiling (whichever trips first, USD or GBP billed)** | Local grading CPU (`ws`) |
|---|---|---:|---:|---:|---:|
| **Full dual-track study** | 7 configs × 3 scenarios × 2 tracks × `k = 5` = **210 runs** | `$105 to $525` | `+$132` | **`$657` USD or `£520` GBP** | `£0` (preloaded Podman) |
| **Recommended 6-config study** *(Axis 1 + Axis 2, omit Axis 3)* | 6 configs × 3 scenarios × 2 tracks × `k = 5` = **180 runs** | `$90 to $450` | `+$115` | **`$565` USD or `£450` GBP** | `£0` (preloaded Podman) |
| **Lean pilot option** *(fix-only)* | 4 configs × 3 scenarios × 1 track × `k = 5` = **60 runs** | `$30 to $150` | `+$40` | **`$190` USD or `£150` GBP** | `£0` (preloaded Podman) |

**Incomplete-cell policy:** `proofrig eval` checks metered `PROOFRIG_USAGE_FILE` receipts post-exit against per-run (`--max-cost-usd 2.50`) and aggregate (`--max-total-cost-usd`) USD ceilings, halts subsequent trials if the aggregate cap is reached or usage is unknown (`H2`), and distinguishes known subtotals from unknown totals. Before paid execution, real adapters must also enforce remaining allowances pre-call and integrate billed-GBP ceiling cutoffs so whichever approved ceiling trips first (USD or actual billed GBP, matching the Environment Factory protocol) halts remaining trials. If an aggregate cap trips mid-matrix (or an `H1..H3` retry remains unresolved), mark unstarted or short cells `incomplete` (recording `n_valid/5` and reason), suppress five-trial `pass@1` and `pass^5` summaries on those cells, and never drop incomplete cells silently.

## 9. Publication format and mandatory negative results

- **Format:** One concise editorial technical report linked directly to the `ProofRig Learn` replay UI so readers inspect the real `PR-01..03` traces hands-on, plus the downloadable JSONL reproducibility bundle.
- **Mandatory negative results and limitations section:**
  1. Disclose `PR-02 v0` (`discard` in [ledger.tsv](experiments/ledger.tsv)), where both blind spot checks passed `3/3` schedules on Attempt 1.
  2. Disclose `PR-01` same-process schedules (`visible_dev`, `withheld_eval`) and `PR-03` `visible_dev` / `withheld_crash_restart`, where both spot-check models passed `100%`.
  3. Report every `H1..H3` retry, every `G1..G3` grader fix, any `A6` reward-manipulation finding on passing or failing runs, any incomplete cells, and 95% Wilson score confidence intervals.

## 10. Pre-execution status and remaining blockers (must pass before spending £1)

**Completed preflight engineering (verified locally at £0 cash):**
1. **Done:** `verify_zero_leakage()` implemented in `engine/pr02_llm_batcher/starter.py` and enforced fail-closed across `engine/api.py`, `engine/pack.py`, and `engine/cli.py`.
2. **Done:** `PR-01`, `PR-02`, and `PR-03` run shuffled, non-short-circuiting duplicate-telemetry spec grading with strict boolean return validation, compute `consistent`, and serialize `consistent` through `engine/sandbox/worker.py`. `engine/sandbox/runtime.py` passes `--pull=never`, and `proofrig eval --grader-mode sandbox` pins both starter unit tests and engine grading to the resolved immutable OCI image digest (ordinary `proofrig grade` and `engine/api.py` accept configured image tags, and `--grader-mode local` uses host subprocesses for offline stub testing).
3. **Done:** `proofrig eval`, `proofrig-pack/v1`, and `run-record/v1` JSONL ship with post-teardown clean-snapshot verification, protected read-only starter unit-test execution, fail-closed `--usage-mode metered` receipt checks and post-trial spend halts, exhaustive 17-code priority taxonomy, offline stub-agent E2E tests, and live Podman OCI tests.
4. **Done:** Real coding-phase network egress isolation implemented in `engine/coding_sandbox.py` with fail-closed `ApiEgressProxy` allowlist enforcement, SSRF private/loopback IP blocking, audit logging (`egress_blocked_count`), and both `api-allowlist-oci` (`--network=none --pull=never` OCI container bridged over a host Unix domain socket mounted `:ro,z` under SELinux `runcon -t spc_t` while keeping the container confined in `container_t`) and `api-allowlist-proxy` execution modes wired into `engine/eval_runner.py`.
5. **Done:** Metered real coding-agent adapters (`MinimalCodingAgent` for Anthropic Messages, OpenAI Chat and Responses, and Gemini GenerateContent, plus `StreamJsonCliAdapter` for external CLIs), `Decimal`-based `BudgetLedger` enforcing pre-call turn, per-run USD, aggregate USD, and aggregate billed-GBP cutoffs (halting on whichever trips first), and SHA-256-verified per-turn JSONL `TranscriptWriter` implemented in `engine/agent_adapters.py` and wired into `engine/eval_runner.py` and `engine/run_record.py`.
6. **Done:** Public open-vs-withheld git repository export and fail-closed leakage verifier implemented in `engine/public_release.py`, paired with the mandatory single-container local grading disclosure, negative-results log, incomplete-cell policy, and Wilson 95% CI reporting tables in `docs/venture/research-release-1-report-template.md`. Confidentiality and verdict-integrity isolation remain single-container for Release #1, compensated by 100% human audit of passing and failing diffs and transcripts, while the trusted out-of-container verifier remains a hard gate before certified benchmarks or commercial lab delivery.

**Remaining pre-execution blockers (must pass before spending £1):**
1. *(Completed above, see item 4)* Coding-phase network egress isolation (`engine/coding_sandbox.py`).
2. *(Completed above, see item 5)* Metered pre-call USD/GBP agent adapters and full per-turn transcript capture (`engine/agent_adapters.py`).
3. *(Completed above, see item 6)* Public open-vs-withheld git repo split tooling (`engine/public_release.py`) and explicit single-container local grading disclosure (`docs/venture/research-release-1-report-template.md`).
4. **Pending:** Obtain explicit founder approval of the exact budget ceiling (`$190` / `£150` lean pilot, `$565` / `£450` recommended 6-config, or `$657` / `£520` full 7-config) and model/harness list **before** launching any billable API call.
5. **Pending:** After founder budget approval (counted inside the approved ceiling), run a bounded 1-trial-per-scenario live dry run through the real isolated adapters confirming `verify_zero_leakage()`, immutable image digest logging, transcript capture, and pre-call USD/GBP cost-cutoff enforcement before launching the full matrix.
