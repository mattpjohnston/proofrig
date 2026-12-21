# Evidence, competitive reality, and UK founder economics (Rescoped 21 Dec 2026)

**Goal.** Build a capital-efficient, independently owned UK software company capable of generating **£1M+/yr in sustainable founder distributions** or **£10M+ in realised proceeds** within 5–7 years, starting from £0–£2,000 personal cash, zero audience, and concurrent frontier compute + cloud credits.

This document records the renamed **ProofRig** (`proofrig.dev` / `proofrig.sh`, formerly `OutageArena`) thesis after a joint Neon + Astra 6.3 + Gemini Helium audit and empirical blind-agent spike on **21 December 2026**.

---

## 1. The structural shift: the Glass-Cockpit Experience Deficit (2026–2032)

### What frontier companies actually changed in 2026

Live primary evidence shows a genuine shift in both engineering work and technical evaluation:

- **Anthropic (20 Dec 2026):** On [Lex Fridman Episode 507](https://lexfridman.com/boris-cherny-katelyn-lesse-transcript/), Head of Platform Katelyn Lesse stated her team has *"phased out coding interviews"* and now experiments with candidates using Claude to fix issues in real systems or build something ambitious and explain how it works, emphasizing *"understanding at least one layer of abstraction lower."* Crucially, in the same episode (`1:11:34–1:13:40`), Boris Cherny reported roughly **10× code volume with *fewer* incidents** as automated systems learn from historical outages.
- **Broad industry wave (24+ employers):** [Nyrion’s Dec 2026 index](https://nyrion.ai/research/ai-coding-interviews-2026) documents at least 24 major employers now running AI-allowed or AI-required rounds (up from 2 in June 2025), including [DoorDash](https://careersatdoordash.com/blog/doordash-is-rebuilding-its-engineering-interviews-around-ai/) (60-min BYO-environment AI-assisted session), [Sierra](https://sierra.ai/blog/the-ai-native-interview) (AI-native onsite + PR debugging pilot), [Applied Intuition](https://www.appliedintuition.com/engineering-blog/hiring-engineers-age-of-agents) (unaided screen + 2-hour AI-assisted build), [Perplexity](https://interviewresources.perplexity.ai/agentic-coding/) (separate hands-on and agentic rounds), [OpenAI](https://openai.com/interview-guide/), [Datadog](https://careers.datadoghq.com/candidate-experience/interviewing-at-datadog-ai-guidelines/), Meta, Stripe, Coinbase, Shopify, Amazon, and Google. [CoderPad’s 2026 survey](https://coderpad.io/survey-reports/coderpad-state-of-tech-hiring-2026/) shows the market is still hybrid (17% broadly allow AI, 29% with constraints, 20% case-by-case, 34% ban).
- **Autonomous operations & the learning gap:** [OpenAI’s production-monitoring guide with Codex](https://developers.openai.com/blog/production-monitoring-with-codex), [Datadog Bits Remediation](https://docs.datadoghq.com/bits_ai/bits_remediation/), [Meta’s Forum report](https://engineering.fb.com/2026/10/15/ml-applications/how-meta-built-forum-ai-native-engineering/), and [Google SRE’s AI operations guidance](https://sre.google/resources/practices-and-processes/ai-engineering-reliable-operations/) show routine coding and routine remediation being automated. Meanwhile, [Anthropic’s January 2026 randomized study](https://www.anthropic.com/research/AI-assistance-coding-skills) of 52 mostly junior engineers found AI-assisted learners averaged **50% vs 67%** unaided on subsequent mastery, with **debugging** showing the largest drop.

### Why this replaces the old "AI causes more outages" thesis

The original 17 December brief bet on AI multiplying production outages. That premise is fragile if automated verification and self-healing improve alongside codegen (as Cherny described). The stronger, more durable thesis works **even if software gets more reliable**:

> **Engineers now command massive autonomous execution leverage before accumulating the systems intuition required to supervise, constrain, and override it when automation hits an edge case.**

Just as commercial aviation requires flight simulators *precisely because* autopilot works 99.9% of the time, modern software teams need a flight simulator for **Active Command & Invariant Engineering**.

---

## 2. Competitive landscape (Dec 2026 live audit)

The 17 December evidence document missed several live 2026 competitors. Every generic angle is now crowded:

| Category | Live Competitors (Verified Dec 2026) | What They Already Cover | Strategic Implication |
|---|---|---|---|
| **Daily browser outage puzzles & prod debugging** | **[rca.gg](https://rca.gg/)**, **[DevOps Daily — On-Call](https://devops-daily.com/games/on-call)**, **[The Incident Challenge](https://theincidentchallenge.com/)** | Free realistic outages with telemetry/source + checkout timeout demo (`rca.gg`), daily 6-move puzzle + spoiler-free sharing (`DevOps Daily`), biweekly AI-welcome debugging cups (`The Incident Challenge`). | **Cannot win** on "daily Wordle outage puzzle" or "AI allowed debugging cup" alone. |
| **AI code review & team incident rehearsal** | **[DiffDojo](https://diffdojo.com/)**, **[SimIncident](https://simincident.com/)**, **[SnowOps Labs](https://labs.snowops.net/teams/)**, **[TryHackMe](https://tryhackme.com/resources/blog/ai-assisted-incident-response)** | 544 runtime-verified AI-written PRs across 10 stacks with 1-in-6 clean PRs + monthly incidents (`DiffDojo`), custom-architecture incident drills at `$29–$39/user/mo` (`SimIncident`), cyber tabletops + AI-IR training (`TryHackMe`). | Passive PR review ("spot the bug in this diff") and generic tabletop drills are already served. |
| **AI-assisted interview prep (B2C)** | **[Nyrion](https://nyrion.ai/)**, **[CircleCoder](https://circlecoder.com/labs)**, **[Hello Interview](https://www.hellointerview.com/practice/ai-coding)**, **[GenAIDojo](https://www.genaidojo.io/)**, **[AgenticPrep](https://www.agenticprep.io/)**, **[Boot.dev](https://www.boot.dev/courses/learn-ai-coding)** | 46 repo labs & 204 tasks with AI-collab scoring (`CircleCoder`), Meta/DoorDash/Stripe AI-coding prep (`Nyrion`, `Hello Interview`), agent-building tracks (`AgenticPrep`), gamified AI coding course (`Boot.dev`). | Do not build a generic "AI interview prep" or "learn to build RAG agents" portal. |
| **Enterprise agentic hiring platforms** | **[CodeSignal](https://support.codesignal.com/hc/en-us/articles/38841637349015-How-can-I-use-Agentic-Interviewing-in-my-recruiting-process)**, **[HackerRank](https://support.hackerrank.com/articles/6894631608-use-ade-in-interviews)**, **[CoderPad](https://coderpad.io/pricing/)**, **[Karat](https://karat.com/nextgen)** | Built-in Claude Code, Codex, and Cursor inside live interviews and assessments, plus pure-AI comparison benchmarks (`CoderPad`). | **Do not fight ATS/hiring incumbents** on live interview IDE infrastructure. |
| **UK bootstrapped scale benchmark** | **[TryHackMe Ltd](https://find-and-update.company-information.service.gov.uk/company/11673275)** | **£20.34M turnover** (FY2025, filed 2026), **41–50 UK statutory employees**, bootstrapped. | Confirms lean UK founder-owned developer/security training + B2B team seats clear £20M+ without VC. |

---

## 3. Product differentiation & real empirical spike (21 Dec 2026)

Rather than bundling five disconnected courses, ProofRig unifies all five agentic-era skills into **one coherent operational loop** — moving [from comprehension to command](https://elicit.com/blog/engineering-interviews-in-the-era-of-agents):

| Skill | How ProofRig trains & grades it inside a single incident |
|---|---|
| **Agentic debugging** | Start with an agent's plausible-but-broken hypothesis; choose discriminating probes (`pg_stat_activity`, OTel spans, crash-restart timelines) to falsify it fast. |
| **Fundamentals ("one layer lower")** | Force causal understanding of transactions, pool occupancy, process crash durability, fencing tokens, and backpressure because surface heuristics fail. |
| **System design** | Second-order consequences emerge naturally (moving Stripe outside Postgres cures pool exhaustion *but creates duplicate charges and orphaned orders*; fixing retries in RAM loses paid orders on process restart). |
| **Agentic workflows** | **Server-side mutation grading** evaluates the learner's own specification / invariant test suite against hidden plausible-but-defective agent patches (rejecting incomplete checks while accepting structurally distinct valid fixes). |
| **Working with agents** | Start with local **BYOP** (`Claude Code` / `Codex` / `Cursor`, zero client-side browser API keys) + server-side hidden-mutant grading, then monetise hard-capped hosted sandboxes (`£240/yr` Hosted Pro + B2B Team plans). |

### Empirical blind frontier-agent benchmark (`spike/pr01_checkout/`)

We built a real runnable `PR-01` checkout service (bounded SQLite pool `max_size=8`, localhost Stripe HTTP mock with real charge ledger, concurrent load, and real fault injection) and tested **both `gpt-6.3-astra` and `gemini-helium` blind** on a clean zero-leakage starter repo:

| Implementation / Blind Agent | `visible_dev` (24 orders) | `withheld_eval` (28 orders) | `crash_restart` (3 orders, DB down -> restart -> DB up) |
|---|---|---|---|
| `M0_buggy_ai_pr` (starting broken repo) | Fail (`pool_to=14`, `dups=2`) | Fail (`pool_to=16`) | Fail (`dups=6`, `orph=3`) |
| `M3_idempotency_only_no_recon` | Fail (`dups=0`, `orph=2`) | Fail (`dups=0`, `orph=3`) | Fail (`dups=0`, `orph=3`) |
| `M4_reconciliation_only_no_idemp` | Fail (`dups=4`, `orph=0`) | Fail (`dups=6`, `orph=0`) | Fail (`dups=3`, `orph=0`) |
| **Blind `gpt-6.3-astra` (Attempt 1)** | **Pass** (`p99=136 ms`, `0` dups/orph) | **Pass** (`p99=118 ms`, `0` dups/orph) | **FAIL — `2/2` orphaned paid charges!** (RAM `_recovering` set lost on restart) |
| **Blind `gemini-helium` (Attempt 1)** | **Pass** (`p99=144 ms`, `0` dups/orph) | **Pass** (`p99=137 ms`, `0` dups/orph) | **FAIL — `2/2` orphaned paid charges!** (RAM pending dict lost on restart) |
| `V1_outbox` (valid durable arch #1) | **Pass** (`p99=229 ms`, `0` dups/orph) | **Pass** (`p99=211 ms`, `0` dups/orph) | **Pass** (`0` dups, `0` orphans) |
| `V2_async_saga` (valid durable arch #2) | **Pass** (`p99=151 ms`, `0` dups/orph) | **Pass** (`p99=129 ms`, `0` dups/orph) | **Pass** (`0` dups, `0` orphans) |

This directly validates the product thesis and raises our scenario bar: **basic single-process outage puzzles are already solved by frontier agents**, whereas **cross-restart durability and multi-layer state invariants genuinely defeat both frontier model families unguided** — and our black-box mutation grader cleanly rejects all 4 incomplete specifications (`Shallow_SLA_Only`, `Incomplete_NoDup_Only`, `Incomplete_NoOrphan_Only`, `Incomplete_NoCrashTest`) while accepting both structurally distinct valid architectures (`V1_outbox`, `V2_async_saga`).

---

## 4. UK founder economics (post-Gate-0 audited, Dec 2026 statutory rules)

Reproduced exactly by [model/economics.py](model/economics.py) ([pinned output](model/economics.txt)) using live December 2026 UK statutory rates ([Corporation Tax](https://www.gov.uk/corporation-tax-rates), [Employer NI & single £10,500 Employment Allowance](https://www.gov.uk/claim-employment-allowance/eligibility), [Dividend Tax](https://www.gov.uk/tax-on-dividends), [CGT Rates](https://www.gov.uk/capital-gains-tax/rates), and conditional [HMRC SSE CG53005](https://www.gov.uk/hmrc-internal-manuals/capital-gains-manual/cg53005)).

**Gate 0 fixes enforced (audited with Astra 6.3 + Gemini Helium):**
1. **Flat `24%` UK personal CGT above `£3,000`:** Founder replacement salary (`£130k–£145k`) exhausts the `£50,270` basic-rate band, so `100%` of personal capital gains above `£3,000` face `24%` (with `0%` BADR).
2. **Spendable `DivNet` surfaced alongside `DivPre`:** Applies UK `39.35%` additional-rate dividend tax above `£500` so spendable personal cash is never confused with pre-tax distributions.
3. **Explicit `60/40` BYOP/Hosted cannibalization + hard-capped hosted LLM COGS:** Models `60%` BYOP Pro (`£99/yr`, `£0` LLM) + `40%` Hosted Pro (`£240/yr`, hard `£6.00/mo` metered cap + prepaid overage packs so heavy users never turn GM negative) plus `£150/mo` capped B2B sandbox/LLM pool (`£1,238k/yr` total LLM COGS in Y5 Base).
4. **Honest B2B ACV boundaries:** Explicitly includes `£10k` and `£5k` ACV sensitivities (proving `£5k` ACV is loss-making on 25 FTEs at 400 orgs, and showing the `12-FTE Lean PLG` structure required if team pricing stays at `£5k`).

| Scenario | Period | ARR | GM% | S&M% | EBITDA | DivPre | **DivNet** | HoldCo SSE (5.5× Flr) | **Personal Post-CGT** |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **ProofRig Audited (Base)** | **Y5 (2031)** | **£8.80M** | 78.9% | 19.0% | **£3.32M** | £1.73M | **£1.05M/yr** | **£13.48M** | **£10.25M** |
| **ProofRig Audited (Base)** | **Y7 (2033)** | **£16.18M** | 81.1% | 16.5% | **£7.20M** | £3.77M | **£2.29M/yr** | **£28.59M** | **£21.73M** |
| **Sensitivity: B2B ACV £10k (400 orgs)** | **Y5 £10k** | £6.80M | 74.8% | 24.6% | £1.46M | £0.71M | £0.43M/yr | £4.85M | £3.69M |
| **Sensitivity: B2B ACV £5k (FAILS 25FTE)** | **Y5 £5k** | £4.80M | 67.2% | 34.9% | -£0.40M | £0.00M | £0.00M/yr | £0.00M | £0.00M |
| **Lean PLG (£5k ACV, 12FTE, £150 LLM)** | **Y5 PLG$** | £6.16M | 61.7% | 8.2% | £2.17M | £1.15M | £0.70M/yr | £8.80M | £6.69M |
| **Lean PLG (£5k ACV, 12FTE, BYOP £0)** | **Y5 PLG0** | **£6.16M** | 89.5% | 8.2% | **£3.88M** | £2.13M | **£1.29M/yr** | **£15.74M** | **£11.96M** |
| **Stress: BYOP-Only B2B (£0 B2B LLM)** | **Y5 BYOP** | £8.80M | 87.1% | 19.0% | £4.04M | £2.15M | £1.30M/yr | £16.40M | £12.47M |
| **ProofRig Bear (2× Slow, 52% B2C)** | **Y5 Bear** | £4.10M | 77.9% | 23.9% | £0.93M | £0.45M | £0.27M/yr | £3.09M | £2.35M |

- **Exact Y5 Base break-evens (25 FTEs, 60/40 BYOP/Hosted, £15k B2B):** `£6.92M` ARR for `£1.00M/yr` `DivPre`; **`£8.58M` ARR for `£1.00M/yr` spendable `DivNet`**; `£7.58M` ARR for `£10.0M` HoldCo SSE floor; **`£8.68M` ARR for `£10.0M` personal post-CGT (24%)**.
- **Consistent `1.50×` Month-1 ROAS CAC ceilings:** `£99` BYOP `<= £66` | `£240` Hosted `<= £160` | Blended 60/40 (`£155.40`) `<= £104`.
- **Note on SSE & multiples:** HMRC Substantial Shareholding Exemption (`CG53005`) is conditional on meeting trading-group rules and retains proceeds inside the HoldCo rather than personal cash (`Personal Post-CGT` column shows immediate personal extraction with `0%` Founders' Relief). Exit multiples below `5.5×` compress proceeds proportionally.
