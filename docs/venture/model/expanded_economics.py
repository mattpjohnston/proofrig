"""Expanded ProofRig UK Founder Economics Model (Eval + Enterprise + Learn BYOP).

Models the expanded proving-ground business under December 2026 English/UK
statutory tax rules while preserving ``economics.py`` unchanged:
- UK Corporation Tax: 19% <= £50k, 26.5% marginal (£50k to £250k), 25% > £250k.
- Qualifying CapEx assumes 100% Annual Investment Allowance (AIA) deduction in
  the period (matching ``economics.py``'s ``ebt = ebitda - capex`` proxy).
- UK 2026/27 Employer NI: 15% above £5,000 minus ONE single £10,500 HMRC
  Employment Allowance across the whole company (>= 2 employees) plus 5% pension.
- English/UK 2026/27 progressive dividend tax (6 April 2026 to 5 April 2027):
  £12,570 personal allowance tapered £1 per £2 above £100,000 (zero at £125,140),
  £500 dividend allowance, 10.75% basic rate (taxable <= £37,700), 35.75% higher
  rate (£37,701 to £125,140), and 39.35% additional rate (> £125,140).
  Computes incremental spendable cash from the founder's dividend on top of the
  founder's salary (first entry of ``eng_ops_salaries``).
- UK CGT on share sale: zero share base cost, no BADR claimed, flat 24% above
  the £3,000 annual exempt amount (salary exhausts the basic-rate band).
- Explicit 18% M&A leakage and 5.5x EBITDA floor (>= £1.5M EBITDA) / 4.5x below.

Key accounting fixes over the initial draft:
- Separates ``recurring_arr`` from ``one_off_project_rev`` (exclusive packs).
- Recognises recurring revenue from average opening and closing customer counts
  (mid-year ramp proxy) rather than assuming a full year from closing counts.
- Includes one-off project receivables in working-capital growth.
- Models named-contract loss by removing only avoidable infra COGS, keeping
  fixed payroll and pack production costs unchanged.
- Reports both total-revenue and recurring-only (zero exclusive packs) results.
- Fails loudly if the break-even solver cannot reach its target.

ALL revenue counts, ACVs, pack prices, churn, and conversion inputs below are
[HYPOTHESIS] inputs pending Research Release #1 and buyer interviews.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, replace

from economics import (
    BASE_Y5 as ORIG_BASE_Y5,
)
from economics import (
    EMPLOYMENT_ALLOWANCE,
    LEAKAGE,
    personal_after_cgt_no_fr,
    uk_company_payroll,
    uk_corp_tax,
)
from economics import (
    SCENARIOS as ORIG_SCENARIOS,
)
from economics import (
    evaluate as evaluate_orig,
)

# English/UK 2026/27 Income Tax and Dividend Tax thresholds (gov.uk, 6 Apr 2026 to 5 Apr 2027).
PERSONAL_ALLOWANCE = 12_570.0
PA_TAPER_THRESHOLD = 100_000.0
BASIC_BAND_WIDTH = 37_700.0
ADDITIONAL_TAXABLE_THRESHOLD = 125_140.0
DIVIDEND_ALLOWANCE = 500.0
DIV_RATE_BASIC = 0.1075
DIV_RATE_HIGHER = 0.3575
DIV_RATE_ADDITIONAL = 0.3935


def _english_personal_tax(salary: float, dividend: float) -> float:
    """Compute English/UK 2026/27 income tax plus dividend tax on salary + dividend."""
    total_income = salary + dividend
    excess = max(0.0, total_income - PA_TAPER_THRESHOLD)
    pa = max(0.0, PERSONAL_ALLOWANCE - excess / 2.0)

    taxable_salary = max(0.0, salary - pa)
    salary_tax = (
        min(taxable_salary, BASIC_BAND_WIDTH) * 0.20
        + max(0.0, min(taxable_salary, ADDITIONAL_TAXABLE_THRESHOLD) - BASIC_BAND_WIDTH) * 0.40
        + max(0.0, taxable_salary - ADDITIONAL_TAXABLE_THRESHOLD) * 0.45
    )

    pa_remaining = max(0.0, pa - salary)
    taxable_div = max(0.0, dividend - pa_remaining)
    div_taxable_after_allow = max(0.0, taxable_div - DIVIDEND_ALLOWANCE)
    # Dividends sit on top of salary and consume remaining band space.
    # The £500 dividend allowance occupies the lowest slice of taxable dividend.
    div_start = taxable_salary + min(taxable_div, DIVIDEND_ALLOWANCE)
    div_end = div_start + div_taxable_after_allow

    def _slice(lo: float, hi: float) -> float:
        return max(0.0, min(div_end, hi) - max(div_start, lo))

    div_tax = (
        _slice(0.0, BASIC_BAND_WIDTH) * DIV_RATE_BASIC
        + _slice(BASIC_BAND_WIDTH, ADDITIONAL_TAXABLE_THRESHOLD) * DIV_RATE_HIGHER
        + _slice(ADDITIONAL_TAXABLE_THRESHOLD, math.inf) * DIV_RATE_ADDITIONAL
    )
    return salary_tax + div_tax


def incremental_net_dividend_english(salary: float, gross_div: float) -> float:
    """Incremental net cash received from gross_div on top of founder salary."""
    if gross_div <= 0.0:
        return 0.0
    tax_with = _english_personal_tax(salary, gross_div)
    tax_without = _english_personal_tax(salary, 0.0)
    return gross_div - (tax_with - tax_without)


@dataclass(frozen=True)
class ExpandedScenario:
    """Operating scenario for the expanded ProofRig proving-ground model."""

    name: str
    period: str
    # Learn BYOP Pro (£0 LLM COGS).
    learn_byop_subs: int
    prev_learn_byop_subs: int
    learn_byop_arpu: float
    learn_churn: float
    learn_paid_share: float
    learn_paid_cac: float
    # Eval: recurring non-exclusive lab licenses, one-off exclusive packs, and team CI evals.
    lab_non_excl_accounts: int
    prev_lab_non_excl_accounts: int
    lab_non_excl_acv: float
    lab_excl_packs_per_yr: int
    prev_lab_excl_packs_per_yr: int
    lab_excl_pack_price: float
    team_ci_accounts: int
    prev_team_ci_accounts: int
    team_ci_acv: float
    # Enterprise: self-hosted private qualification packs and runner licenses (£0 hosted LLM).
    enterprise_accounts: int
    prev_enterprise_accounts: int
    enterprise_acv: float
    b2b_churn: float
    b2b_paid_share: float
    b2b_paid_cac: float
    # Explicit scenario production and maintenance COGS separate from software payroll.
    new_packs_per_yr: int
    pack_build_cost_gbp: float
    maintained_packs: int
    pack_maint_cost_gbp: float
    # Hosting, sandbox runner, and fixed GTM tooling.
    infra_cogs_pct: float
    gtm_fixed_tools: float
    # Identifiable single largest customer contract revenue lost in stress check.
    named_top_contract_loss_gbp: float
    named_top_contract_label: str
    eng_ops_salaries: tuple[float, ...]
    sm_salaries: tuple[float, ...]
    other_opex: float
    capex: float
    wc_days: float
    reinv_pct: float
    founder_own: float
    global_strat_mult: float


@dataclass(frozen=True)
class ExpandedResult:
    """Computed financial outcomes for an expanded ProofRig scenario."""

    name: str
    period: str
    closing_recurring_arr: float
    recognized_recurring_rev: float
    one_off_project_rev: float
    total_rev: float
    learn_rev: float
    eval_recurring_rev: float
    enterprise_rev: float
    scenario_cogs: float
    gm_pct: float
    ftes: int
    sm_pct: float
    ebitda: float
    fcf: float
    div_pre: float
    div_net: float
    div_net_after_top_loss: float
    sse_floor: float
    sse_global: float
    pers_cgt_floor: float
    # Recurring-only comparison (setting one-off exclusive pack revenue to zero, fixed costs held).
    rec_only_ebitda: float
    rec_only_div_net: float
    rec_only_pers_cgt: float


def _core_pnl(
    *,
    recognized_rev: float,
    b2b_curr_billings: float,
    b2b_prev_billings: float,
    sc: ExpandedScenario,
    extra_rev_loss: float = 0.0,
) -> tuple[float, float, float, float, float, float, float, float, float, float]:
    """Compute GP, S&M, EBITDA, FCF, DivPre, DivNet, SSEFlr, and PersCGT."""
    effective_rev = max(0.0, recognized_rev - extra_rev_loss)
    scenario_cogs = sc.new_packs_per_yr * sc.pack_build_cost_gbp + sc.maintained_packs * sc.pack_maint_cost_gbp
    infra_cogs = effective_rev * sc.infra_cogs_pct
    gp = effective_rev - scenario_cogs - infra_cogs
    gm_pct = (gp / effective_rev * 100.0) if effective_rev > 0.0 else 0.0

    learn_gross_adds = sc.prev_learn_byop_subs * sc.learn_churn + max(0, sc.learn_byop_subs - sc.prev_learn_byop_subs)
    b2b_curr_accts = sc.lab_non_excl_accounts + sc.team_ci_accounts + sc.enterprise_accounts
    b2b_prev_accts = sc.prev_lab_non_excl_accounts + sc.prev_team_ci_accounts + sc.prev_enterprise_accounts
    b2b_gross_adds = b2b_prev_accts * sc.b2b_churn + max(0, b2b_curr_accts - b2b_prev_accts)
    sm_non_payroll = (
        learn_gross_adds * sc.learn_paid_share * sc.learn_paid_cac
        + b2b_gross_adds * sc.b2b_paid_share * sc.b2b_paid_cac
        + sc.gtm_fixed_tools
    )

    eng_pay, sm_pay = uk_company_payroll(sc.eng_ops_salaries, sc.sm_salaries)
    tot_sm = sm_pay + sm_non_payroll
    sm_pct = (tot_sm / effective_rev * 100.0) if effective_rev > 0.0 else 0.0

    ebitda = gp - eng_pay - tot_sm - sc.other_opex
    ebt = ebitda - sc.capex
    pat = ebt - uk_corp_tax(ebt)

    # Working capital moves with total B2B revenue growth (including one-off exclusive receivables).
    effective_curr_b2b = max(0.0, b2b_curr_billings - extra_rev_loss)
    delta_wc = (effective_curr_b2b - b2b_prev_billings) * (max(0.0, sc.wc_days) / 365.0)
    fcf = pat - delta_wc
    div_pre = max(0.0, fcf * (1.0 - sc.reinv_pct)) * sc.founder_own
    founder_salary = sc.eng_ops_salaries[0] if sc.eng_ops_salaries else 0.0
    div_net = incremental_net_dividend_english(founder_salary, div_pre)

    floor_mult = 5.5 if ebitda >= 1_500_000.0 else 4.5
    sse_floor = max(0.0, ebitda * floor_mult) * (1.0 - LEAKAGE) * sc.founder_own
    sse_global = max(0.0, ebitda * sc.global_strat_mult) * (1.0 - LEAKAGE) * sc.founder_own
    pers_cgt_floor = personal_after_cgt_no_fr(sse_floor)

    return scenario_cogs, gm_pct, sm_pct, ebitda, fcf, div_pre, div_net, sse_floor, sse_global, pers_cgt_floor


def evaluate_expanded(sc: ExpandedScenario) -> ExpandedResult:
    # Mid-year recognized recurring revenue from average opening and closing counts.
    avg_learn = (sc.prev_learn_byop_subs + sc.learn_byop_subs) / 2.0
    avg_lab = (sc.prev_lab_non_excl_accounts + sc.lab_non_excl_accounts) / 2.0
    avg_team_ci = (sc.prev_team_ci_accounts + sc.team_ci_accounts) / 2.0
    avg_ent = (sc.prev_enterprise_accounts + sc.enterprise_accounts) / 2.0

    learn_rev = avg_learn * sc.learn_byop_arpu
    lab_rec_rev = avg_lab * sc.lab_non_excl_acv
    team_ci_rev = avg_team_ci * sc.team_ci_acv
    eval_recurring_rev = lab_rec_rev + team_ci_rev
    enterprise_rev = avg_ent * sc.enterprise_acv
    recognized_recurring_rev = learn_rev + eval_recurring_rev + enterprise_rev

    closing_recurring_arr = (
        sc.learn_byop_subs * sc.learn_byop_arpu
        + sc.lab_non_excl_accounts * sc.lab_non_excl_acv
        + sc.team_ci_accounts * sc.team_ci_acv
        + sc.enterprise_accounts * sc.enterprise_acv
    )

    one_off_project_rev = sc.lab_excl_packs_per_yr * sc.lab_excl_pack_price
    prev_one_off_rev = sc.prev_lab_excl_packs_per_yr * sc.lab_excl_pack_price
    total_rev = recognized_recurring_rev + one_off_project_rev

    b2b_curr_billings = (
        sc.lab_non_excl_accounts * sc.lab_non_excl_acv
        + sc.team_ci_accounts * sc.team_ci_acv
        + sc.enterprise_accounts * sc.enterprise_acv
        + one_off_project_rev
    )
    b2b_prev_billings = (
        sc.prev_lab_non_excl_accounts * sc.lab_non_excl_acv
        + sc.prev_team_ci_accounts * sc.team_ci_acv
        + sc.prev_enterprise_accounts * sc.enterprise_acv
        + prev_one_off_rev
    )

    scenario_cogs, gm_pct, sm_pct, ebitda, fcf, div_pre, div_net, sse_floor, sse_global, pers_cgt_floor = _core_pnl(
        recognized_rev=total_rev,
        b2b_curr_billings=b2b_curr_billings,
        b2b_prev_billings=b2b_prev_billings,
        sc=sc,
    )

    # Identifiable top-contract loss: removes ONLY contract revenue and avoidable infra COGS.
    _, _, _, _, _, _, div_net_after_top_loss, _, _, _ = _core_pnl(
        recognized_rev=total_rev,
        b2b_curr_billings=b2b_curr_billings,
        b2b_prev_billings=b2b_prev_billings,
        sc=sc,
        extra_rev_loss=sc.named_top_contract_loss_gbp,
    )

    # Recurring-only view: removes one-off exclusive projects while holding fixed costs constant.
    rec_only_curr_b2b = b2b_curr_billings - one_off_project_rev
    rec_only_prev_b2b = b2b_prev_billings - prev_one_off_rev
    _, _, _, rec_only_ebitda, _, _, rec_only_div_net, _, _, rec_only_pers_cgt = _core_pnl(
        recognized_rev=recognized_recurring_rev,
        b2b_curr_billings=rec_only_curr_b2b,
        b2b_prev_billings=rec_only_prev_b2b,
        sc=sc,
    )

    ftes = len(sc.eng_ops_salaries) + len(sc.sm_salaries)
    return ExpandedResult(
        name=sc.name,
        period=sc.period,
        closing_recurring_arr=closing_recurring_arr,
        recognized_recurring_rev=recognized_recurring_rev,
        one_off_project_rev=one_off_project_rev,
        total_rev=total_rev,
        learn_rev=learn_rev,
        eval_recurring_rev=eval_recurring_rev,
        enterprise_rev=enterprise_rev,
        scenario_cogs=scenario_cogs,
        gm_pct=gm_pct,
        ftes=ftes,
        sm_pct=sm_pct,
        ebitda=ebitda,
        fcf=fcf,
        div_pre=div_pre,
        div_net=div_net,
        div_net_after_top_loss=div_net_after_top_loss,
        sse_floor=sse_floor,
        sse_global=sse_global,
        pers_cgt_floor=pers_cgt_floor,
        rec_only_ebitda=rec_only_ebitda,
        rec_only_div_net=rec_only_div_net,
        rec_only_pers_cgt=rec_only_pers_cgt,
    )


def scale_expanded_recurring(sc: ExpandedScenario, factor: float) -> ExpandedScenario:
    """Scale recurring customer counts proportionally (leaving one-off packs at zero)."""
    return replace(
        sc,
        learn_byop_subs=max(0, round(sc.learn_byop_subs * factor)),
        prev_learn_byop_subs=max(0, round(sc.prev_learn_byop_subs * factor)),
        lab_non_excl_accounts=max(0, round(sc.lab_non_excl_accounts * factor)),
        prev_lab_non_excl_accounts=max(0, round(sc.prev_lab_non_excl_accounts * factor)),
        lab_excl_packs_per_yr=0,
        prev_lab_excl_packs_per_yr=0,
        team_ci_accounts=max(0, round(sc.team_ci_accounts * factor)),
        prev_team_ci_accounts=max(0, round(sc.prev_team_ci_accounts * factor)),
        enterprise_accounts=max(0, round(sc.enterprise_accounts * factor)),
        prev_enterprise_accounts=max(0, round(sc.prev_enterprise_accounts * factor)),
    )


def solve_recurring_threshold(
    sc: ExpandedScenario,
    *,
    metric: str,
    target: float,
    lo: float = 0.1,
    hi: float = 5.0,
) -> ExpandedResult:
    """Solve recurring-only scale needed to meet target; raise if unreachable."""
    max_res = evaluate_expanded(scale_expanded_recurring(sc, hi))
    if getattr(max_res, metric) < target:
        raise ValueError(
            f"Target {metric} >= {target:,.0f} unreachable at hi={hi} (got {getattr(max_res, metric):,.0f})"
        )
    for _ in range(48):
        mid = (lo + hi) / 2.0
        res = evaluate_expanded(scale_expanded_recurring(sc, mid))
        if getattr(res, metric) >= target:
            hi = mid
        else:
            lo = mid
    return evaluate_expanded(scale_expanded_recurring(sc, hi))


BOUTIQUE_Y3 = ExpandedScenario(
    name="Expanded Boutique (Base Y3, 6 FTE)",
    period="Y3 (2029)",
    learn_byop_subs=1_500,
    prev_learn_byop_subs=900,
    learn_byop_arpu=99.0,
    learn_churn=0.45,
    learn_paid_share=0.10,
    learn_paid_cac=35.0,
    lab_non_excl_accounts=4,
    prev_lab_non_excl_accounts=2,
    lab_non_excl_acv=60_000.0,
    lab_excl_packs_per_yr=1,
    prev_lab_excl_packs_per_yr=0,
    lab_excl_pack_price=120_000.0,
    team_ci_accounts=25,
    prev_team_ci_accounts=12,
    team_ci_acv=6_000.0,
    enterprise_accounts=6,
    prev_enterprise_accounts=2,
    enterprise_acv=35_000.0,
    b2b_churn=0.15,
    b2b_paid_share=0.35,
    b2b_paid_cac=2_500.0,
    new_packs_per_yr=12,
    pack_build_cost_gbp=4_500.0,
    maintained_packs=24,
    pack_maint_cost_gbp=800.0,
    infra_cogs_pct=0.05,
    gtm_fixed_tools=24_000.0,
    named_top_contract_loss_gbp=120_000.0,
    named_top_contract_label="1 exclusive pack (£120k)",
    eng_ops_salaries=(120_000.0, 95_000.0, 90_000.0, 80_000.0),
    sm_salaries=(85_000.0, 70_000.0),
    other_opex=75_000.0,
    capex=20_000.0,
    wc_days=45.0,
    reinv_pct=0.20,
    founder_own=0.95,
    global_strat_mult=9.0,
)

BOUTIQUE_Y5 = ExpandedScenario(
    name="Expanded Boutique (Base Y5, 10 FTE)",
    period="Y5 (2031)",
    learn_byop_subs=4_000,
    prev_learn_byop_subs=2_800,
    learn_byop_arpu=99.0,
    learn_churn=0.42,
    learn_paid_share=0.15,
    learn_paid_cac=40.0,
    lab_non_excl_accounts=10,
    prev_lab_non_excl_accounts=7,
    lab_non_excl_acv=80_000.0,
    lab_excl_packs_per_yr=3,
    prev_lab_excl_packs_per_yr=2,
    lab_excl_pack_price=140_000.0,
    team_ci_accounts=90,
    prev_team_ci_accounts=60,
    team_ci_acv=6_000.0,
    enterprise_accounts=35,
    prev_enterprise_accounts=22,
    enterprise_acv=45_000.0,
    b2b_churn=0.12,
    b2b_paid_share=0.45,
    b2b_paid_cac=3_200.0,
    new_packs_per_yr=24,
    pack_build_cost_gbp=4_500.0,
    maintained_packs=55,
    pack_maint_cost_gbp=1_000.0,
    infra_cogs_pct=0.05,
    gtm_fixed_tools=55_000.0,
    named_top_contract_loss_gbp=140_000.0,
    named_top_contract_label="1 exclusive pack (£140k)",
    eng_ops_salaries=(130_000.0,) + (100_000.0,) * 3 + (85_000.0,) * 3,
    sm_salaries=(95_000.0, 80_000.0, 70_000.0),
    other_opex=150_000.0,
    capex=35_000.0,
    wc_days=45.0,
    reinv_pct=0.15,
    founder_own=0.92,
    global_strat_mult=9.5,
)

SCALE_Y5 = ExpandedScenario(
    name="Expanded Scale (Y5, 16 FTE)",
    period="Y5 Scale",
    learn_byop_subs=6_000,
    prev_learn_byop_subs=4_200,
    learn_byop_arpu=99.0,
    learn_churn=0.42,
    learn_paid_share=0.20,
    learn_paid_cac=45.0,
    lab_non_excl_accounts=14,
    prev_lab_non_excl_accounts=10,
    lab_non_excl_acv=90_000.0,
    lab_excl_packs_per_yr=4,
    prev_lab_excl_packs_per_yr=3,
    lab_excl_pack_price=150_000.0,
    team_ci_accounts=150,
    prev_team_ci_accounts=100,
    team_ci_acv=6_000.0,
    enterprise_accounts=70,
    prev_enterprise_accounts=45,
    enterprise_acv=45_000.0,
    b2b_churn=0.10,
    b2b_paid_share=0.55,
    b2b_paid_cac=3_800.0,
    new_packs_per_yr=36,
    pack_build_cost_gbp=4_500.0,
    maintained_packs=80,
    pack_maint_cost_gbp=1_000.0,
    infra_cogs_pct=0.05,
    gtm_fixed_tools=95_000.0,
    named_top_contract_loss_gbp=150_000.0,
    named_top_contract_label="1 exclusive pack (£150k)",
    eng_ops_salaries=(140_000.0,) + (105_000.0,) * 5 + (85_000.0,) * 5,
    sm_salaries=(100_000.0,) * 2 + (80_000.0,) * 2 + (65_000.0,),
    other_opex=240_000.0,
    capex=55_000.0,
    wc_days=45.0,
    reinv_pct=0.15,
    founder_own=0.90,
    global_strat_mult=10.0,
)

# Exact £300k closing-billings cut: 2 lab licenses (2 x £80k = £160k) plus 1 exclusive pack (£140k).
# Under mid-year average recognition, recognized revenue falls by £80k (lab) + £140k (excl) = £220k.
STRESS_LAB_CUT = replace(
    BOUTIQUE_Y5,
    name="Stress: -2 Lab Licenses -1 Excl Pack",
    period="Y5 Lab-",
    lab_non_excl_accounts=8,
    prev_lab_non_excl_accounts=7,
    lab_excl_packs_per_yr=2,
    prev_lab_excl_packs_per_yr=2,
    named_top_contract_loss_gbp=140_000.0,
    named_top_contract_label="1 exclusive pack (£140k)",
)

STRESS_LAB_ONLY = replace(
    BOUTIQUE_Y5,
    name="Stress: Lab-Only (No Ent, 8 FTE)",
    period="Y5 LabO",
    learn_byop_subs=1_500,
    prev_learn_byop_subs=1_000,
    team_ci_accounts=0,
    prev_team_ci_accounts=0,
    enterprise_accounts=0,
    prev_enterprise_accounts=0,
    lab_non_excl_accounts=10,
    prev_lab_non_excl_accounts=8,
    lab_excl_packs_per_yr=4,
    prev_lab_excl_packs_per_yr=3,
    named_top_contract_loss_gbp=220_000.0,
    named_top_contract_label="1 lab license + 1 excl pack (£220k)",
    eng_ops_salaries=(130_000.0,) + (100_000.0,) * 3 + (85_000.0,) * 2,
    sm_salaries=(95_000.0, 80_000.0),
    other_opex=115_000.0,
)

BEAR_Y5 = ExpandedScenario(
    name="Bear: Slow Conversion (Y5, 6 FTE)",
    period="Y5 Bear",
    learn_byop_subs=1_500,
    prev_learn_byop_subs=1_100,
    learn_byop_arpu=99.0,
    learn_churn=0.50,
    learn_paid_share=0.15,
    learn_paid_cac=40.0,
    lab_non_excl_accounts=3,
    prev_lab_non_excl_accounts=2,
    lab_non_excl_acv=65_000.0,
    lab_excl_packs_per_yr=1,
    prev_lab_excl_packs_per_yr=1,
    lab_excl_pack_price=120_000.0,
    team_ci_accounts=20,
    prev_team_ci_accounts=14,
    team_ci_acv=6_000.0,
    enterprise_accounts=10,
    prev_enterprise_accounts=6,
    enterprise_acv=40_000.0,
    b2b_churn=0.18,
    b2b_paid_share=0.45,
    b2b_paid_cac=3_200.0,
    new_packs_per_yr=14,
    pack_build_cost_gbp=4_500.0,
    maintained_packs=32,
    pack_maint_cost_gbp=850.0,
    infra_cogs_pct=0.06,
    gtm_fixed_tools=25_000.0,
    named_top_contract_loss_gbp=120_000.0,
    named_top_contract_label="1 exclusive pack (£120k)",
    eng_ops_salaries=(120_000.0, 95_000.0, 90_000.0, 80_000.0),
    sm_salaries=(85_000.0, 70_000.0),
    other_opex=80_000.0,
    capex=20_000.0,
    wc_days=45.0,
    reinv_pct=0.15,
    founder_own=0.95,
    global_strat_mult=7.5,
)

BEAR_3FTE = replace(
    BEAR_Y5,
    name="Bear: Bootstrapped (Y5, 3 FTE)",
    period="Y5 Bear3",
    eng_ops_salaries=(110_000.0, 90_000.0),
    sm_salaries=(75_000.0,),
    other_opex=55_000.0,
)

SCENARIOS: tuple[ExpandedScenario, ...] = (
    BOUTIQUE_Y3,
    BOUTIQUE_Y5,
    SCALE_Y5,
    STRESS_LAB_CUT,
    STRESS_LAB_ONLY,
    BEAR_Y5,
    BEAR_3FTE,
)


def main() -> None:
    results = [evaluate_expanded(sc) for sc in SCENARIOS]
    y3, y5_boutique, y5_scale, y5_lab_cut, y5_lab_only, y5_bear, y5_bear3 = results

    # Tax invariants: single HMRC Employment Allowance, flat 24% CGT, English dividend taper.
    eng_p, sm_p = uk_company_payroll(BOUTIQUE_Y5.eng_ops_salaries, BOUTIQUE_Y5.sm_salaries)
    raw_tot = sum(BOUTIQUE_Y5.eng_ops_salaries + BOUTIQUE_Y5.sm_salaries)
    raw_ni = sum(max(0.0, s - 5_000.0) * 0.15 for s in (BOUTIQUE_Y5.eng_ops_salaries + BOUTIQUE_Y5.sm_salaries))
    assert math.isclose(
        eng_p + sm_p,
        raw_tot * 1.05 + max(0.0, raw_ni - EMPLOYMENT_ALLOWANCE),
        rel_tol=1e-9,
    )
    assert math.isclose(personal_after_cgt_no_fr(10_003_000.0), 10_003_000.0 - 2_400_000.0, rel_tol=1e-9)
    # Spot-check English 2026/27 taper + dividend bands: £120k salary + £6,097 div
    # leaves £2,570 PA tapering to £0 across £120k..£125,140, plus £500 div allowance.
    taper_check = incremental_net_dividend_english(120_000.0, 6_097.0)
    assert 2_800.0 < taper_check < 3_300.0, f"Unexpected tapered net dividend: {taper_check:.2f}"

    # Verify unreachable solver fails loudly.
    unreachable_raised = False
    try:
        solve_recurring_threshold(BOUTIQUE_Y5, metric="div_net", target=99_000_000.0, hi=1.5)
    except ValueError:
        unreachable_raised = True
    assert unreachable_raised

    # Honest boundary assertions (mid-year recognition exposes Y3 & 6-FTE Bear cash deficits).
    assert y3.fcf < 0.0
    assert y5_bear.ebitda < 0.0
    assert y5_bear3.ebitda > 0.0
    assert y5_bear3.fcf > 0.0
    assert y5_boutique.div_net < 1_000_000.0
    assert y5_lab_cut.div_net < y5_boutique.div_net
    assert y5_lab_only.div_net_after_top_loss <= 0.0
    assert y5_scale.rec_only_div_net < 1_000_000.0

    orig_base = evaluate_orig(ORIG_BASE_Y5)
    orig_plg_byop = evaluate_orig(next(sc for sc in ORIG_SCENARIOS if sc.period == "Y5 PLG0"))

    print(
        "PROOFRIG EXPANDED UK FOUNDER ECONOMICS [HYPOTHESIS INPUTS] "
        "(MID-YEAR AVG COUNTS, RECURRING VS ONE-OFF, ENGLISH 2026/27 DIV TAX, FLAT 24% CGT)"
    )
    print(
        "Assumptions: 100% AIA on CapEx, zero share base cost, NO BADR claimed, "
        "no external VC; one-off exclusive packs excluded from Recurring ARR."
    )
    header = (
        f"{'Scenario':<38} | {'Period':<9} | {'FTE':>3} | {'RecARR':>7} | {'TotRev':>7} | "
        f"{'GM%':>5} | {'EBITDA':>7} | {'FCF':>7} | {'DivNet':>6} | {'PersCGT':>7}"
    )
    print(header)
    print("-" * len(header))
    for r in results:
        print(
            f"{r.name:<38} | {r.period:<9} | {r.ftes:3d} | £{r.closing_recurring_arr / 1e6:5.2f}M | "
            f"£{r.total_rev / 1e6:5.2f}M | {r.gm_pct:4.1f}% | £{r.ebitda / 1e6:5.2f}M | "
            f"£{r.fcf / 1e6:5.2f}M | £{r.div_net / 1e6:4.2f}M | £{r.pers_cgt_floor / 1e6:5.2f}M"
        )

    print()
    print("REVENUE SPLIT, PACK COGS, NAMED CONTRACT LOSS, AND RECURRING-ONLY (ZERO EXCLUSIVE PACKS):")
    mix_header = (
        f"{'Period':<9} | {'RecRev':>7} | {'1-Off':>6} | {'PackCOGS':>8} | "
        f"{'TopLoss DivNet':>14} | {'RecOnly EBITDA':>14} | {'RecOnly DivNet':>14} | {'RecOnly CGT':>11}"
    )
    print(mix_header)
    print("-" * len(mix_header))
    for r in results:
        print(
            f"{r.period:<9} | £{r.recognized_recurring_rev / 1e3:5.0f}k | £{r.one_off_project_rev / 1e3:4.0f}k | "
            f"£{r.scenario_cogs / 1e3:6.0f}k | £{r.div_net_after_top_loss / 1e6:4.2f}M/yr     | "
            f"£{r.rec_only_ebitda / 1e6:5.2f}M        | £{r.rec_only_div_net / 1e6:4.2f}M/yr     | "
            f"£{r.rec_only_pers_cgt / 1e6:5.2f}M"
        )

    t_div_net = solve_recurring_threshold(BOUTIQUE_Y5, metric="div_net", target=1_000_000.0)
    t_pers = solve_recurring_threshold(BOUTIQUE_Y5, metric="pers_cgt_floor", target=10_000_000.0)

    print()
    print("RECURRING-ONLY BREAK-EVENS (10 FTEs, ZERO EXCLUSIVE PACKS, FIXED PAYROLL & PACK COGS):")
    print(
        f"  Closing RecARR for £1.00M/yr DivNet:   £{t_div_net.closing_recurring_arr / 1e6:.2f}M "
        f"(Recognized £{t_div_net.recognized_recurring_rev / 1e6:.2f}M, EBITDA £{t_div_net.ebitda / 1e6:.2f}M)"
    )
    print(
        f"  Closing RecARR for £10.0M PersCGT:     £{t_pers.closing_recurring_arr / 1e6:.2f}M "
        f"(Recognized £{t_pers.recognized_recurring_rev / 1e6:.2f}M, EBITDA £{t_pers.ebitda / 1e6:.2f}M)"
    )
    print()
    print("COMPARISON VS PRESERVED ORIGINAL MODEL (docs/venture/model/economics.py, closing-count basis):")
    print(
        f"  Original Y5 Base (25 FTE, B2C+£15k Team): £{orig_base.arr / 1e6:.2f}M ARR | "
        f"{orig_base.gm_pct:.1f}% GM | £{orig_base.ebitda / 1e6:.2f}M EBITDA | "
        f"£{orig_base.div_net / 1e6:.2f}M DivNet | £{orig_base.pers_cgt_floor / 1e6:.2f}M PersCGT"
    )
    print(
        f"  Original Y5 PLG BYOP (12 FTE, £5k Team):  £{orig_plg_byop.arr / 1e6:.2f}M ARR | "
        f"{orig_plg_byop.gm_pct:.1f}% GM | £{orig_plg_byop.ebitda / 1e6:.2f}M EBITDA | "
        f"£{orig_plg_byop.div_net / 1e6:.2f}M DivNet | £{orig_plg_byop.pers_cgt_floor / 1e6:.2f}M PersCGT"
    )
    print(
        f"  Expanded Y5 Scale (16 FTE, mid-yr avg):   £{y5_scale.closing_recurring_arr / 1e6:.2f}M RecARR "
        f"(£{y5_scale.total_rev / 1e6:.2f}M TotRev) | {y5_scale.gm_pct:.1f}% GM | "
        f"£{y5_scale.ebitda / 1e6:.2f}M EBITDA | £{y5_scale.div_net / 1e6:.2f}M DivNet | "
        f"£{y5_scale.pers_cgt_floor / 1e6:.2f}M PersCGT"
    )
    print(
        f"  Tax taper spot-check (£120k salary + £6,097 div -> net cash): £{taper_check:,.0f} "
        f"(vs £{6_097.0 * (1.0 - 0.3935):,.0f} flat 39.35% naive formula)"
    )


if __name__ == "__main__":
    main()
