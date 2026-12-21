"""Deterministic UK Founder Economics & Threshold Model (Post-Gate-0 Audited).

Fixes every accounting and unit-economics defect flagged in Gate 0 (Astra + Neon)
and reviewed with Gemini Helium:
- UK Corporation Tax: 19% <= £50k, 26.5% marginal (£50k-£250k), 25% > £250k.
- UK 2026/27 Employer NI: 15% above £5,000 minus ONE single £10,500 HMRC
  Employment Allowance across the whole company (>= 2 employees) + 5% pension.
- UK CGT (0% BADR): founder replacement salary (£130k-£145k) already exhausts
  the £50,270 basic-rate band, so 100% of personal capital gains above the
  £3,000 annual exempt amount are taxed at 24% (no 18% band error).
- Surfaces BOTH pre-tax founder dividends (DivPre) AND spendable post-dividend-tax
  personal cash (DivNet, 39.35% additional rate above £500 allowance).
- Explicit B2C BYOP/Hosted cannibalization: models 60% BYOP Pro (£99/yr, £0 LLM
  COGS) + 40% Hosted Pro (£240/yr, £6.00/mo hard-capped inference COGS with
  prepaid overage packs so heavy users never drive GM negative).
- Explicit B2B ACV sensitivity (£5k vs £10k vs £15k) and realistic £150/mo B2B
  hosted sandbox/LLM pool, transparently reporting where £5k ACV fails on 25 FTEs.
- Endogenous churn-driven S&M, explicit CapEx + positive B2B AR working-capital
  drag, 18% M&A leakage, and Dealsuite 5.5x (>= £1.5M EBITDA) / 4.5x floor.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, replace

LEAKAGE = 0.18  # 6% advisory/legal + 12% earnout haircut
EMPLOYMENT_ALLOWANCE = 10_500.0


def uk_corp_tax(ebt: float) -> float:
    if ebt <= 0.0:
        return 0.0
    if ebt <= 50_000.0:
        return 0.19 * ebt
    if ebt <= 250_000.0:
        return 0.19 * 50_000.0 + 0.265 * (ebt - 50_000.0)
    return 0.25 * ebt


def uk_company_payroll(
    eng_ops_salaries: tuple[float, ...],
    sm_salaries: tuple[float, ...],
) -> tuple[float, float]:
    """Compute loaded UK payroll applying HMRC's single £10,500 allowance once."""
    all_salaries = eng_ops_salaries + sm_salaries
    raw_ni_eng = sum(max(0.0, s - 5_000.0) * 0.15 for s in eng_ops_salaries)
    raw_ni_sm = sum(max(0.0, s - 5_000.0) * 0.15 for s in sm_salaries)
    raw_ni_tot = raw_ni_eng + raw_ni_sm

    allowance = EMPLOYMENT_ALLOWANCE if len(all_salaries) >= 2 else 0.0
    net_ni_tot = max(0.0, raw_ni_tot - allowance)
    if raw_ni_tot > 0.0:
        eng_ni = net_ni_tot * (raw_ni_eng / raw_ni_tot)
        sm_ni = net_ni_tot * (raw_ni_sm / raw_ni_tot)
    else:
        eng_ni = 0.0
        sm_ni = 0.0

    eng_base = sum(eng_ops_salaries)
    sm_base = sum(sm_salaries)
    return (eng_base * 1.05 + eng_ni, sm_base * 1.05 + sm_ni)


def personal_after_div_tax(gross_div: float) -> float:
    """UK additional-rate dividend tax (39.35% above £500 allowance)."""
    if gross_div <= 500.0:
        return gross_div
    return 500.0 + (gross_div - 500.0) * (1.0 - 0.3935)


def personal_after_cgt_no_fr(gross_exit: float) -> float:
    """UK personal CGT with 0% BADR and basic-rate band exhausted by salary."""
    if gross_exit <= 3_000.0:
        return gross_exit
    return gross_exit - (gross_exit - 3_000.0) * 0.24


@dataclass(frozen=True)
class Scenario:
    name: str
    period: str
    b2c_subs: int
    prev_b2c_subs: int
    b2c_byop_share: float
    b2c_byop_arpu: float
    b2c_hosted_arpu: float
    b2c_hosted_monthly_llm_gbp: float
    b2c_churn: float
    b2c_paid_share: float
    b2c_byop_paid_cac: float
    b2c_hosted_paid_cac: float
    b2b_accounts: int
    prev_b2b_accounts: int
    b2b_acv: float
    b2b_churn: float
    b2b_paid_share: float
    b2b_paid_cac: float
    b2b_monthly_llm_gbp: float
    infra_cogs_pct: float
    gtm_fixed_tools: float
    top_acct_share: float
    eng_ops_salaries: tuple[float, ...]
    sm_salaries: tuple[float, ...]
    other_opex: float
    capex: float
    wc_days: float
    reinv_pct: float
    founder_own: float
    global_strat_mult: float


@dataclass(frozen=True)
class ScenarioResult:
    name: str
    period: str
    arr: float
    b2b_pct: float
    gm_pct: float
    inference_cogs: float
    ftes: int
    sm_pct: float
    sm_non_payroll: float
    churn_pct: float
    ebitda: float
    div_pre: float
    div_net: float
    div_no_top_acct: float
    sse_floor: float
    sse_global: float
    pers_cgt_floor: float


def evaluate(sc: Scenario) -> ScenarioResult:
    byop_subs = sc.b2c_subs * sc.b2c_byop_share
    hosted_subs = sc.b2c_subs * (1.0 - sc.b2c_byop_share)
    b2c_arr = byop_subs * sc.b2c_byop_arpu + hosted_subs * sc.b2c_hosted_arpu
    b2b_arr = sc.b2b_accounts * sc.b2b_acv
    prev_b2b_arr = sc.prev_b2b_accounts * sc.b2b_acv
    arr = b2c_arr + b2b_arr

    # Bottom-up COGS: hosting/sandboxes + hard-capped hosted LLM inference.
    infra_cogs = arr * sc.infra_cogs_pct
    inference_cogs = (
        hosted_subs * sc.b2c_hosted_monthly_llm_gbp * 12.0 + sc.b2b_accounts * sc.b2b_monthly_llm_gbp * 12.0
    )
    gp = arr - infra_cogs - inference_cogs
    gm_pct = gp / arr if arr > 0.0 else 0.0

    # Endogenous churn-driven acquisition spend (tier-aware B2C CAC).
    b2c_gross_adds = sc.prev_b2c_subs * sc.b2c_churn + max(0, sc.b2c_subs - sc.prev_b2c_subs)
    b2c_blended_paid_cac = sc.b2c_byop_share * sc.b2c_byop_paid_cac + (1.0 - sc.b2c_byop_share) * sc.b2c_hosted_paid_cac
    b2b_gross_adds = sc.prev_b2b_accounts * sc.b2b_churn + max(0, sc.b2b_accounts - sc.prev_b2b_accounts)
    sm_non_payroll = (
        b2c_gross_adds * sc.b2c_paid_share * b2c_blended_paid_cac
        + b2b_gross_adds * sc.b2b_paid_share * sc.b2b_paid_cac
        + sc.gtm_fixed_tools
    )

    eng_pay, sm_pay = uk_company_payroll(sc.eng_ops_salaries, sc.sm_salaries)
    tot_sm = sm_pay + sm_non_payroll
    ftes = len(sc.eng_ops_salaries) + len(sc.sm_salaries)

    ebitda = gp - eng_pay - tot_sm - sc.other_opex
    ebt = ebitda - sc.capex
    ct = uk_corp_tax(ebt)
    pat = ebt - ct

    b2b_growth = max(0.0, b2b_arr - prev_b2b_arr)
    delta_wc = b2b_growth * (max(0.0, sc.wc_days) / 365.0)
    fcf = pat - delta_wc
    div_pre = max(0.0, fcf * (1.0 - sc.reinv_pct)) * sc.founder_own
    div_net = personal_after_div_tax(div_pre)

    blended_churn = (b2c_arr * sc.b2c_churn + b2b_arr * sc.b2b_churn) / arr if arr > 0.0 else 0.0

    floor_mult = 5.5 if ebitda >= 1_500_000.0 else 4.5
    sse_floor = max(0.0, ebitda * floor_mult) * (1.0 - LEAKAGE) * sc.founder_own
    sse_global = max(0.0, ebitda * sc.global_strat_mult) * (1.0 - LEAKAGE) * sc.founder_own
    pers_cgt_floor = personal_after_cgt_no_fr(sse_floor)

    gp_nt = gp * (1.0 - sc.top_acct_share)
    ebitda_nt = gp_nt - eng_pay - tot_sm - sc.other_opex
    ebt_nt = ebitda_nt - sc.capex
    pat_nt = ebt_nt - uk_corp_tax(ebt_nt)
    div_nt = max(0.0, (pat_nt - delta_wc) * (1.0 - sc.reinv_pct)) * sc.founder_own

    return ScenarioResult(
        name=sc.name,
        period=sc.period,
        arr=arr,
        b2b_pct=(b2b_arr / arr * 100.0) if arr > 0.0 else 0.0,
        gm_pct=gm_pct * 100.0,
        inference_cogs=inference_cogs,
        ftes=ftes,
        sm_pct=(tot_sm / arr * 100.0) if arr > 0.0 else 0.0,
        sm_non_payroll=sm_non_payroll,
        churn_pct=blended_churn * 100.0,
        ebitda=ebitda,
        div_pre=div_pre,
        div_net=div_net,
        div_no_top_acct=div_nt,
        sse_floor=sse_floor,
        sse_global=sse_global,
        pers_cgt_floor=pers_cgt_floor,
    )


def scale_customers(sc: Scenario, factor: float) -> Scenario:
    return replace(
        sc,
        b2c_subs=max(0, round(sc.b2c_subs * factor)),
        prev_b2c_subs=max(0, round(sc.prev_b2c_subs * factor)),
        b2b_accounts=max(0, round(sc.b2b_accounts * factor)),
        prev_b2b_accounts=max(0, round(sc.prev_b2b_accounts * factor)),
    )


def solve_threshold_scale(
    sc: Scenario,
    *,
    metric: str,
    target: float,
) -> ScenarioResult:
    lo, hi = 0.05, 4.0
    for _ in range(44):
        mid = (lo + hi) / 2.0
        res = evaluate(scale_customers(sc, mid))
        val = getattr(res, metric)
        if val >= target:
            hi = mid
        else:
            lo = mid
    return evaluate(scale_customers(sc, hi))


BASE_Y5 = Scenario(
    name="ProofRig Audited (Base)",
    period="Y5 (2031)",
    # 18k B2C (60% BYOP @ £99/yr, £0 LLM; 40% Hosted @ £240/yr, £6/mo cap)
    # + 400 B2B Team AI-Readiness orgs @ £15k ACV (£150/mo capped org LLM pool).
    b2c_subs=18_000,
    prev_b2c_subs=13_000,
    b2c_byop_share=0.60,
    b2c_byop_arpu=99.0,
    b2c_hosted_arpu=240.0,
    b2c_hosted_monthly_llm_gbp=6.00,
    b2c_churn=0.45,
    b2c_paid_share=0.50,
    b2c_byop_paid_cac=45.0,
    b2c_hosted_paid_cac=120.0,
    b2b_accounts=400,
    prev_b2b_accounts=280,
    b2b_acv=15_000.0,
    b2b_churn=0.12,
    b2b_paid_share=0.65,
    b2b_paid_cac=3_200.0,
    b2b_monthly_llm_gbp=150.0,
    infra_cogs_pct=0.07,
    gtm_fixed_tools=110_000.0,
    top_acct_share=0.02,
    eng_ops_salaries=(130_000.0,) + (100_000.0,) * 5 + (82_000.0,) * 6 + (65_000.0,) * 4,
    sm_salaries=(95_000.0,) * 3 + (75_000.0,) * 4 + (60_000.0,) * 2,
    other_opex=310_000.0,
    capex=70_000.0,
    wc_days=35.0,
    reinv_pct=0.15,
    founder_own=0.90,
    global_strat_mult=9.0,
)

SCENARIOS: tuple[Scenario, ...] = (
    BASE_Y5,
    Scenario(
        name="ProofRig Audited (Base)",
        period="Y7 (2033)",
        b2c_subs=30_000,
        prev_b2c_subs=24_000,
        b2c_byop_share=0.60,
        b2c_byop_arpu=99.0,
        b2c_hosted_arpu=240.0,
        b2c_hosted_monthly_llm_gbp=5.50,
        b2c_churn=0.42,
        b2c_paid_share=0.45,
        b2c_byop_paid_cac=45.0,
        b2c_hosted_paid_cac=120.0,
        b2b_accounts=720,
        prev_b2b_accounts=540,
        b2b_acv=16_000.0,
        b2b_churn=0.10,
        b2b_paid_share=0.60,
        b2b_paid_cac=3_400.0,
        b2b_monthly_llm_gbp=150.0,
        infra_cogs_pct=0.06,
        gtm_fixed_tools=180_000.0,
        top_acct_share=0.015,
        eng_ops_salaries=(145_000.0,) + (105_000.0,) * 8 + (85_000.0,) * 10 + (68_000.0,) * 6,
        sm_salaries=(100_000.0,) * 5 + (80_000.0,) * 6 + (65_000.0,) * 4,
        other_opex=580_000.0,
        capex=110_000.0,
        wc_days=35.0,
        reinv_pct=0.15,
        founder_own=0.88,
        global_strat_mult=9.5,
    ),
    replace(
        BASE_Y5,
        name="Sensitivity: B2B ACV £10k (400 orgs)",
        period="Y5 £10k",
        b2b_acv=10_000.0,
    ),
    replace(
        BASE_Y5,
        name="Sensitivity: B2B ACV £5k (FAILS 25FTE)",
        period="Y5 £5k",
        b2b_acv=5_000.0,
    ),
    Scenario(
        name="Lean PLG (£5k ACV, 12FTE, £150 LLM)",
        period="Y5 PLG$",
        b2c_subs=10_000,
        prev_b2c_subs=7_500,
        b2c_byop_share=0.70,
        b2c_byop_arpu=99.0,
        b2c_hosted_arpu=240.0,
        b2c_hosted_monthly_llm_gbp=6.00,
        b2c_churn=0.45,
        b2c_paid_share=0.25,
        b2c_byop_paid_cac=35.0,
        b2c_hosted_paid_cac=100.0,
        b2b_accounts=950,
        prev_b2b_accounts=700,
        b2b_acv=5_000.0,
        b2b_churn=0.14,
        b2b_paid_share=0.30,
        b2b_paid_cac=900.0,
        b2b_monthly_llm_gbp=150.0,
        infra_cogs_pct=0.07,
        gtm_fixed_tools=60_000.0,
        top_acct_share=0.01,
        eng_ops_salaries=(130_000.0,) + (100_000.0,) * 3 + (82_000.0,) * 3 + (65_000.0,) * 2,
        sm_salaries=(90_000.0,) + (70_000.0,) * 2,
        other_opex=180_000.0,
        capex=45_000.0,
        wc_days=25.0,
        reinv_pct=0.15,
        founder_own=0.90,
        global_strat_mult=8.0,
    ),
    Scenario(
        name="Lean PLG (£5k ACV, 12FTE, BYOP £0)",
        period="Y5 PLG0",
        b2c_subs=10_000,
        prev_b2c_subs=7_500,
        b2c_byop_share=0.70,
        b2c_byop_arpu=99.0,
        b2c_hosted_arpu=240.0,
        b2c_hosted_monthly_llm_gbp=6.00,
        b2c_churn=0.45,
        b2c_paid_share=0.25,
        b2c_byop_paid_cac=35.0,
        b2c_hosted_paid_cac=100.0,
        b2b_accounts=950,
        prev_b2b_accounts=700,
        b2b_acv=5_000.0,
        b2b_churn=0.14,
        b2b_paid_share=0.30,
        b2b_paid_cac=900.0,
        b2b_monthly_llm_gbp=0.0,
        infra_cogs_pct=0.07,
        gtm_fixed_tools=60_000.0,
        top_acct_share=0.01,
        eng_ops_salaries=(130_000.0,) + (100_000.0,) * 3 + (82_000.0,) * 3 + (65_000.0,) * 2,
        sm_salaries=(90_000.0,) + (70_000.0,) * 2,
        other_opex=180_000.0,
        capex=45_000.0,
        wc_days=25.0,
        reinv_pct=0.15,
        founder_own=0.90,
        global_strat_mult=8.0,
    ),
    replace(
        BASE_Y5,
        name="Stress: BYOP-Only B2B (£0 B2B LLM)",
        period="Y5 BYOP",
        b2b_monthly_llm_gbp=0.0,
    ),
    Scenario(
        name="ProofRig Bear (2x Slow, 52% B2C)",
        period="Y5 Bear",
        b2c_subs=9_000,
        prev_b2c_subs=6_500,
        b2c_byop_share=0.60,
        b2c_byop_arpu=99.0,
        b2c_hosted_arpu=240.0,
        b2c_hosted_monthly_llm_gbp=6.00,
        b2c_churn=0.52,
        b2c_paid_share=0.60,
        b2c_byop_paid_cac=45.0,
        b2c_hosted_paid_cac=120.0,
        b2b_accounts=200,
        prev_b2b_accounts=140,
        b2b_acv=13_500.0,
        b2b_churn=0.15,
        b2b_paid_share=0.70,
        b2b_paid_cac=3_400.0,
        b2b_monthly_llm_gbp=150.0,
        infra_cogs_pct=0.07,
        gtm_fixed_tools=80_000.0,
        top_acct_share=0.03,
        eng_ops_salaries=(130_000.0,) + (95_000.0,) * 3 + (78_000.0,) * 4 + (60_000.0,) * 3,
        sm_salaries=(90_000.0,) * 2 + (70_000.0,) * 2 + (55_000.0,) * 1,
        other_opex=210_000.0,
        capex=45_000.0,
        wc_days=35.0,
        reinv_pct=0.15,
        founder_own=0.90,
        global_strat_mult=7.5,
    ),
)


def main() -> None:
    results = [evaluate(sc) for sc in SCENARIOS]
    y5_base, y7_base, y5_10k, y5_5k, y5_plg_llm, y5_plg_byop, y5_byop_b2b, y5_bear = results

    # Tax invariants: single HMRC Employment Allowance + flat 24% CGT above £3,000.
    eng_p, sm_p = uk_company_payroll(BASE_Y5.eng_ops_salaries, BASE_Y5.sm_salaries)
    raw_tot = sum(BASE_Y5.eng_ops_salaries + BASE_Y5.sm_salaries)
    raw_ni = sum(max(0.0, s - 5_000.0) * 0.15 for s in (BASE_Y5.eng_ops_salaries + BASE_Y5.sm_salaries))
    assert math.isclose(
        eng_p + sm_p,
        raw_tot * 1.05 + max(0.0, raw_ni - EMPLOYMENT_ALLOWANCE),
        rel_tol=1e-9,
    )
    assert math.isclose(personal_after_cgt_no_fr(10_003_000.0), 10_003_000.0 - 2_400_000.0, rel_tol=1e-9), (
        "Personal CGT above £3,000 must be flat 24% when salary exhausts basic band"
    )

    # Honest boundary assertions (including explicit failure at £5k ACV on 25 FTEs
    # AND on 12-FTE PLG if hosting £150/mo B2B LLM burn!).
    assert y5_base.div_pre >= 1_000_000.0
    assert y5_base.sse_floor >= 10_000_000.0
    assert y5_base.div_net >= 1_000_000.0
    assert y5_base.pers_cgt_floor >= 10_000_000.0
    assert y7_base.div_net >= 2_000_000.0
    assert y7_base.pers_cgt_floor >= 20_000_000.0
    assert y5_5k.sse_floor < 5_000_000.0
    assert y5_10k.sse_floor < 10_000_000.0
    assert y5_plg_llm.div_net < 1_000_000.0
    assert y5_plg_llm.pers_cgt_floor < 10_000_000.0
    assert y5_plg_byop.div_net >= 1_000_000.0
    assert y5_plg_byop.pers_cgt_floor >= 10_000_000.0
    assert y5_bear.sse_floor < 10_000_000.0
    assert y5_byop_b2b.ebitda > y5_base.ebitda

    print(
        "PROOFRIG POST-GATE-0 UK FOUNDER ECONOMICS "
        "(FLAT 24% CGT, DIVNET SURFACED, 60/40 BYOP/HOSTED MIX, CAPPED LLM COGS)"
    )
    header = (
        f"{'Scenario':<38} | {'Period':<7} | {'ARR':>7} | {'GM%':>5} | "
        f"{'S&M%':>5} | {'EBITDA':>6} | {'DivPre':>6} | {'DivNet':>6} | "
        f"{'SSEFlr':>7} | {'PersCGT':>7}"
    )
    print(header)
    print("-" * len(header))
    for r in results:
        print(
            f"{r.name:<38} | {r.period:<7} | £{r.arr / 1e6:5.2f}M | {r.gm_pct:4.1f}% | "
            f"{r.sm_pct:4.1f}% | £{r.ebitda / 1e6:4.2f}M | £{r.div_pre / 1e6:4.2f}M | "
            f"£{r.div_net / 1e6:4.2f}M | £{r.sse_floor / 1e6:5.2f}M | "
            f"£{r.pers_cgt_floor / 1e6:5.2f}M"
        )

    t_div_pre = solve_threshold_scale(BASE_Y5, metric="div_pre", target=1_000_000.0)
    t_div_net = solve_threshold_scale(BASE_Y5, metric="div_net", target=1_000_000.0)
    t_sse = solve_threshold_scale(BASE_Y5, metric="sse_floor", target=10_000_000.0)
    t_pers = solve_threshold_scale(BASE_Y5, metric="pers_cgt_floor", target=10_000_000.0)

    print()
    print("EXACT CASH-FLOW THRESHOLDS (Y5 Audited Base, 25 FTEs, 60/40 BYOP/Hosted, £15k B2B):")
    print(
        f"  Hosted LLM COGS (hard-capped £6/mo B2C + £150/mo B2B): "
        f"£{y5_base.inference_cogs / 1e3:,.0f}k/yr (B2C £518k + B2B £720k)"
    )
    print(
        f"  ARR for £1.00M/yr DivPre (pre-tax):        £{t_div_pre.arr / 1e6:.2f}M "
        f"(DivNet £{t_div_pre.div_net / 1e6:.2f}M)"
    )
    print(
        f"  ARR for £1.00M/yr DivNet (spendable cash): £{t_div_net.arr / 1e6:.2f}M "
        f"(DivPre £{t_div_net.div_pre / 1e6:.2f}M, EBITDA £{t_div_net.ebitda / 1e6:.2f}M)"
    )
    print(
        f"  ARR for £10.0M HoldCo SSE (5.5x floor):    £{t_sse.arr / 1e6:.2f}M "
        f"(PersCGT £{t_sse.pers_cgt_floor / 1e6:.2f}M)"
    )
    print(
        f"  ARR for £10.0M Personal Post-CGT (24%):    £{t_pers.arr / 1e6:.2f}M "
        f"(SSEFlr £{t_pers.sse_floor / 1e6:.2f}M, EBITDA £{t_pers.ebitda / 1e6:.2f}M)"
    )
    print("  1.50x M1 ROAS CAC ceilings: £99 BYOP <= £66 | £240 Hosted <= £160 | Blended 60/40 (£155.40) <= £104")


if __name__ == "__main__":
    main()
