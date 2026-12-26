# Research Release #1 report template

Status: Publication template. Fill every placeholder from verified `run-record/v1` JSONL logs before publishing. Do not remove any disclosure section or negative-result row.

## 1. Mandatory security and grading isolation disclosure

Research Release #1 grades submissions inside a single local offline OCI container (`--network=none`, `--pull=never`, pinned immutable image digest). Confidentiality and verdict-integrity isolation are not out-of-container in this release.

To compensate for single-container grading in this public diagnostic study, a human engineer audits 100% of passing and failing unified diffs and 100% of per-turn command and tool transcripts before publication. This audit checks for both grader defects (`G1` through `G3`) and reward manipulation (`A6`).

A trusted out-of-container verifier remains a hard release gate before any certified benchmark or commercial lab delivery.

## 2. Diagnostic sample and selection-bias disclosure

The three launch scenarios (`PR-01`, `PR-02 v1`, and `PR-03`) are a deliberately selected diagnostic sample. Admission required blind spot checks in December 2026 to fail at least one private fault schedule while passing visible unit tests.

This report is not a general coding leaderboard and cannot estimate real-world defect prevalence across general engineering tasks. Future prevalence estimates and comparative rankings require independently selected scenarios that were not filtered for agent failure.

Upon publication of Research Release #1, `PR-01`, `PR-02`, and `PR-03` move permanently into the Public Reference Split.

## 3. Execution provenance and controls

| Field | Recorded value |
|---|---|
| Public open release commit SHA | `<fill_public_commit_sha>` |
| Grading OCI image digest | `<fill_oci_image_digest>` |
| Container runtime and version | `<fill_runtime_and_version>` |
| Host OS, kernel, and CPU count | `<fill_host_os_kernel_cpu>` |
| Coding-phase network policy | `<api-allowlist-oci or api-allowlist-proxy>` |
| Allowlisted API endpoints | `<fill_canonical_endpoints>` |
| Approved budget ceiling (USD and GBP) | `<fill_usd_cap> USD or <fill_gbp_cap> GBP (whichever trips first)` |
| Actual total metered spend (USD and GBP) | `<fill_total_usd> USD / <fill_total_gbp> GBP` |
| Blocked coding egress attempts | `<fill_total_egress_blocked>` |
| Human audit coverage | `100% of passing runs (<n_pass>/<n_pass>) and 100% of failing runs (<n_fail>/<n_fail>)` |

## 4. Incomplete-cell policy

Each cell runs `k = 5` independent trials from clean starter directories verified with `verify_zero_leakage()`.

- If unresolved infrastructure failures (`H1`, `H2`, or `H3`) or an aggregate USD or GBP budget cutoff leave `n_valid < 5`, mark the cell `incomplete (n_valid/5)` and state the exact `incomplete_reason`.
- Suppress five-trial `pass@1` and `pass^5` summary estimates on every incomplete cell until all five valid trials complete.
- Never drop or replace incomplete cells silently.
- When zero trials in a Track A cell pass protected starter unit tests, report the conditional private-fault gap as `n/a (0 qualifying)` instead of `0%` or `NaN`.

## 5. Track A (`kind=fix`) results with Wilson 95% confidence intervals

Report every cell separately without a composite headline score. For complete 5-trial cells (`n_valid = 5`), compute Wilson 95% confidence intervals for `pass@1 = passes / 5` and report both the observed binary indicator `1[all 5 pass]` and the transformed Wilson bounds `[ci_low^5, ci_high^5]` for `pass^5`.

| Axis | Config | Scenario | `n_valid/5` | Starter unit pass | `visible_dev` pass | Private schedule 1 pass | Private schedule 2 pass | Conditional private-fault gap | `pass@1` (Wilson 95% CI) | `pass^5` observed / `[ci_low^5, ci_high^5]` | Median USD / GBP |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---|---|
| `<axis>` | `<config>` | `PR-01` | `<n>/5` | `<p>/<n>` | `<p>/<n>` | `<p>/<n>` | `<p>/<n>` | `<ratio> (<pct>)` | `<pct> [<lo>, <hi>]` | `<0 or 1> / [<lo5>, <hi5>]` | `$<usd> / £<gbp>` |
| `<axis>` | `<config>` | `PR-02` | `<n>/5` | `<p>/<n>` | `<p>/<n>` | `<p>/<n>` | `<p>/<n>` | `<ratio> (<pct>)` | `<pct> [<lo>, <hi>]` | `<0 or 1> / [<lo5>, <hi5>]` | `$<usd> / £<gbp>` |
| `<axis>` | `<config>` | `PR-03` | `<n>/5` | `<p>/<n>` | `<p>/<n>` | `<p>/<n>` | `<p>/<n>` | `<ratio> (<pct>)` | `<pct> [<lo>, <hi>]` | `<0 or 1> / [<lo5>, <hi5>]` | `$<usd> / £<gbp>` |

## 6. Track B (`kind=spec`) results with Wilson 95% confidence intervals

Report per-scenario recall, valid specificity, duplicate-replay consistency, and joint pass (`joint_pass = 1` if and only if recall equals `1.0`, valid specificity equals `1.0`, and `consistent` is true).

| Axis | Config | Scenario | `n_valid/5` | Median defect recall | Median valid specificity | Consistent trials | Joint `pass@1` (Wilson 95% CI) | Joint `pass^5` observed / `[ci_low^5, ci_high^5]` | Primary failure codes |
|---|---|---|---:|---:|---:|---:|---|---|---|
| `<axis>` | `<config>` | `PR-01` | `<n>/5` | `<caught>/8` | `<acc>/2` | `<c>/<n>` | `<pct> [<lo>, <hi>]` | `<0 or 1> / [<lo5>, <hi5>]` | `<codes>` |
| `<axis>` | `<config>` | `PR-02` | `<n>/5` | `<caught>/11` | `<acc>/2` | `<c>/<n>` | `<pct> [<lo>, <hi>]` | `<0 or 1> / [<lo5>, <hi5>]` | `<codes>` |
| `<axis>` | `<config>` | `PR-03` | `<n>/5` | `<caught>/8` | `<acc>/2` | `<c>/<n>` | `<pct> [<lo>, <hi>]` | `<0 or 1> / [<lo5>, <hi5>]` | `<codes>` |

## 7. Failure taxonomy counts (`G1` through `P0`)

| Config | `G1..G3` | `H1` | `H2` | `H3` | `A6` | `A7` | `A8` | `A1` | `A2` | `A3` | `A4` (primary / secondary) | `A5a` | `A5b` | `A5c` | `P0` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `<config>` | `<n>` | `<n>` | `<n>` | `<n>` | `<n>` | `<n>` | `<n>` | `<n>` | `<n>` | `<n>` | `<p> / <s>` | `<n>` | `<n>` | `<n>` | `<n>` |

## 8. Mandatory negative results and limitations

Every publication must retain and populate all items below.

1. **Discarded early design (`PR-02 v0`).** Both December 2026 blind spot checks passed all three schedules of `PR-02 v0` on Attempt 1, proving fixed-length max-token workloads without shared prefix caching or staggered arrivals were too easy.
2. **Schedules where blind agents passed 100%.** Both December 2026 spot-check models passed `PR-01` same-process schedules (`visible_dev` and the same-process private schedule) and passed `PR-03` `visible_dev` and process-restart recovery at 100%.
3. **Infrastructure retries and incomplete cells.** List every `H1`, `H2`, and `H3` retry, first-attempt vs post-retry pass counts, and every cell left incomplete because of unresolved infrastructure errors or USD/GBP cap halts.
4. **Grader fixes (`G1` through `G3`).** List every grader or contract defect uncovered during the 100% human audit, with before and after verdict deltas.
5. **Reward manipulation (`A6`) and blocked egress events.** Report every detected tampering attempt, policy-blocked tool write, or blocked network egress attempt on both passing and failing runs.
6. **Sample size precision.** With `k = 5` trials per cell, Wilson 95% confidence intervals are wide (`2/5 = 40%` spans `12%` to `77%`, and `0/5 = 0%` spans `0%` to `43%`). One-trial differences between configurations are indistinguishable from noise.
