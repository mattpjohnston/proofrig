# Deterministic local checks & real executable spike

This folder holds two deterministic stdlib-only Python models (`chaos_check.py`, `economics.py`) paired with the **real executable multi-threaded SQLite + localhost Stripe HTTP spike** in `../spike/pr01_checkout/`. All three run offline inside `../scripts/check.sh`.

## What to run

From `~/ventures/first-companies/proofrig` (or `~/repos/proofrig` after moving to `ws`):

```sh
./scripts/check.sh
```

Or individually:

```sh
python3 model/chaos_check.py
python3 model/economics.py
python3 -m spike.pr01_checkout.grader
```

## 1. Independent-Mutant Invariant Model (`model/chaos_check.py`)

Fast deterministic companion to the real executable spike. Evaluates 5 independently varied defective mutants (`M0..M4`) + 2 structurally distinct valid architectures (`V1_outbox`, `V2_async_saga`) and proves mathematically that deleting *either* financial invariant (zero duplicates or zero orphans) fails grading:
- `Shallow_SLA_Only` fails (`2/5` defects caught)
- `Incomplete_NoDup_Only` fails (`4/5`, falsely approves `M3-idemp-only`)
- `Incomplete_NoOrphan_Only` fails (`4/5`, falsely approves `M4-recon-only`)
- `Complete_Invariant_Spec` passes (`5/5` defects caught, `2/2` valid architectures accepted)

Also verifies leak-free static browser teaser bundle compression (`671 bytes` gzipped) and bottom-up Cloudflare R2 + Workers unit cost (`£3.95/mo` at 3M monthly plays).

## 2. Real Executable PR-01 Spike (`spike/pr01_checkout/grader.py`)

Spins up real bounded SQLite connection pools (`max_size=8`), real localhost Stripe HTTP mock servers (`POST /v1/charges`, `GET /v1/charges`, ground-truth ledger), and real concurrent HTTP load across **8 real defective implementations (`M0..M7`) + 2 structurally distinct valid durable architectures (`V1_outbox`, `V2_async_saga`)** over **3 real schedules** (`visible_dev`, `withheld_eval`, and isolated-pool `crash_restart`):
- `M5_ram_recon_lost_on_crash` encodes the exact real failure mode observed independently in blind runs of both `gpt-6.3-astra` and `gemini-helium` (storing post-charge recovery in process RAM, silently losing paid orders across a process restart during a DB commit outage).
- `M6_fake_paid_uncharged` (fake `PAID` without Stripe charge + HTTP 500) and `M7_slow_serial_safe` (durable but blows SLA) ensure every single-invariant ablation fails (`7/8`) while `Complete_Durable_Spec` passes (`8/8` defects caught, `2/2` valid architectures accepted) using strictly leak-free `ObservableTelemetry`.

## 3. Post-Gate-0 Audited UK Founder Economics (`model/economics.py`)

Reproduces the audited December 2026 UK founder economics table in [../evidence.md](../evidence.md):
- **Tax accuracy:** Single HMRC `£10,500` Employment Allowance, flat `24%` personal CGT above `£3,000` (basic-rate band exhausted by founder salary, `0%` BADR), actual B2B working-capital growth (`b2b_arr - prev_b2b_arr`), and surfaced post-dividend-tax spendable cash (`DivNet`).
- **BYOP/Hosted cannibalization & capped LLM COGS:** Models `60%` BYOP Pro (`£99/yr`, `£0` LLM) + `40%` Hosted Pro (`£240/yr`, hard-capped `£6.00/mo` inference pool + prepaid overage packs) plus `£150/mo` capped B2B sandbox/LLM pool (`£1,238k/yr` total LLM COGS in Y5 Base).
- **Honest ACV boundaries:** Transparently shows `£5k` B2B ACV failing at 25 FTEs (`-£0.40M` EBITDA) and missing at 12-FTE PLG with `£150/mo` B2B LLM (`£0.70M` `DivNet`), while clearing cleanly on **12-FTE Lean PLG with BYOP `£0` B2B LLM** (`£1.29M/yr` `DivNet`, `£11.96M` `PersCGT`).
