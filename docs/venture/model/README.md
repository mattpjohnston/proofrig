# Deterministic local checks and economics models

This folder holds three deterministic stdlib-only Python models (`chaos_check.py`, `economics.py`, and `expanded_economics.py`). The repository runs the real offline engines (`engine/pr01_checkout/`, `engine/pr02_llm_batcher/`, and `engine/pr03_checkpoint_fanout/`), fast contract checks, and pinned model diffs in `./scripts/check`, plus live OCI container runner tests (`engine/sandbox/`) in `./scripts/test-sandbox`.

## What to run

From the repository root:

```sh
./scripts/check
./scripts/test-sandbox
```

- `./scripts/check` runs the engine graders, pinned `.txt` diffs for `chaos_check.py`, `economics.py`, and `expanded_economics.py`, fast contract tests, `ruff` and `ty` across `docs/venture/model/`, `engine/`, `tests/`, and `scripts/run_sandbox_tests.py`, and the web build and Playwright E2E lane.
- `./scripts/test-sandbox` runs the live offline OCI container suite against `engine/sandbox/` and requires a preloaded `python:3.14-slim` image (or `PROOFRIG_SANDBOX_IMAGE`).

Or run each model and engine grader individually:

```sh
python3 docs/venture/model/chaos_check.py
python3 docs/venture/model/economics.py
python3 docs/venture/model/expanded_economics.py
python3 -m engine.pr01_checkout.grader
python3 -m engine.pr02_llm_batcher.grader
python3 -m engine.pr03_checkpoint_fanout.grader
```

## 1. Independent-mutant invariant model (`model/chaos_check.py`)

Preserved legacy deterministic model (still references `spike/` and `./scripts/check.sh` in its header/output because it is kept untouched for comparison). Evaluates 5 independently varied defective mutants (`M0..M4`) and 2 valid architectures (`V1_outbox`, `V2_async_saga`):
- `Shallow_SLA_Only` fails (`2/5` defects caught)
- `Incomplete_NoDup_Only` fails (`4/5`, falsely approves `M3-idemp-only`)
- `Incomplete_NoOrphan_Only` fails (`4/5`, falsely approves `M4-recon-only`)
- `Complete_Invariant_Spec` passes (`5/5` defects caught, `2/2` valid architectures accepted)

Also verifies leak-free static browser teaser bundle compression (`670 bytes` gzipped in `chaos_check.txt`) and bottom-up Cloudflare R2 plus Workers unit cost (`£3.95/mo` at 3M monthly plays).

## 2. Real executable engine graders (`engine/pr01_checkout/`, `engine/pr02_llm_batcher/`, `engine/pr03_checkpoint_fanout/`)

- `PR-01` runs real bounded SQLite connection pools (`max_size=8`), a localhost Stripe HTTP mock, 8 defective mutants (`M0..M7`), 2 valid durable architectures (`V1_outbox`, `V2_async_saga`), 3 schedules including isolated-pool `crash_restart`, and shuffled non-short-circuiting duplicate-replay spec grading (`consistent`).
- `PR-02` runs a virtual-clock CPU token kernel and virtual KV block pool with 11 defective mutants (`M0..M10`), 2 valid batchers (`V1_preemptive_recompute_batcher`, `V2_kv_swap_offload_batcher`), 3 schedules, 6 single-invariant ablations, duplicate-replay spec grading (`consistent`), and zero-leakage starter verification (`verify_zero_leakage()`).
- `PR-03` runs an 8-worker disk fabric with fabric-clock timestamps, 16 SHA-256-verified chunks (512 KiB), 8 defective mutants (`M0..M7`), 2 valid fan-out architectures (`V1_pipelined_tree_atomic`, `V2_bitfield_swarm_atomic`), 3 schedules, shuffled non-short-circuiting duplicate-replay spec grading (`consistent`), and authenticated `(st_dev, st_ino)` provenance across restarts.

## 3. Preserved UK founder economics (`model/economics.py`)

Reproduces the December 2026 UK founder economics table for the original Learn-plus-Team-Readiness plan (pinned in [economics.txt](economics.txt)):
- Single HMRC `£10,500` Employment Allowance, flat `24%` personal CGT above `£3,000` (zero share base cost, no BADR claimed), closing customer counts, positive B2B working-capital growth, and flat `39.35%` additional-rate dividend tax (`DivNet`).
- Explicit `60%` BYOP Pro (`£99/yr`, `£0` LLM) and `40%` Hosted Pro (`£240/yr`, hard-capped `£6.00/mo` inference pool) mix plus `£150/mo` capped B2B sandbox and LLM pool (`£1,238k/yr` total LLM COGS in Y5 Base).
- Preserved unchanged for historical comparison against `expanded_economics.py`.

## 4. Hardened expanded proving-ground economics (`model/expanded_economics.py`)

Tests the expanded Eval + Enterprise + Learn BYOP strategy under December 2026 English/UK statutory tax rules (pinned in [expanded_economics.txt](expanded_economics.txt)):
- All revenue, ACV, pack price, churn, and conversion inputs are labelled `[HYPOTHESIS]`.
- Separates `closing_recurring_arr` from one-off exclusive pack project revenue, recognizes recurring revenue on mid-year average counts, moves working capital on total B2B billings (including one-off receivables), and keeps fixed pack COGS unchanged under named-contract loss.
- Models English 2026/27 progressive income and dividend tax (`£100k` to `£125,140` personal allowance taper, `£500` dividend allowance, `10.75% / 35.75% / 39.35%` bands; `£120k` salary + `£6,097` dividend yields `£3,034` net), 100% AIA qualifying CapEx allowances, zero share base cost, and no BADR claimed.
- Fails loudly (`ValueError`) if the break-even solver cannot reach its target.
- Key outputs: `10-FTE` recurring-only break-evens are `£6.05M` closing `RecARR` (`£1.00M` `DivNet`) and `£6.09M` (`£10.0M` `PersCGT`); `Y3 6-FTE` burns `-£0.27M` FCF; `Bear 6-FTE` burns `-£0.12M` FCF, whereas `Bear 3-FTE` (`£0.86M` `RecARR`) earns `+£0.27M` EBITDA and `+£0.15M` FCF.
