# ProofRig · Build & Launch Plan (Anthropic-Aligned V1 Trio)

**Updated 21 December 2026 (renamed from OutageArena) · Build-first execution plan · Ready to migrate to `ws`**

Founder conviction: **skip pre-build fake-door demand tests.** Build an unmistakably extraordinary, immediately playable flagship v1 focused on **frontier-breaking systems traps** — the exact classes of failures where even `gpt-6.3-astra` and `gemini-helium` ship "all tests passing" code that silently corrupts production state.

**Gate 0 security & architecture lessons locked in:**
- **Zero client-side browser API keys** (never ask users to paste Anthropic/OpenAI keys into a browser; start with local **BYOP** using the engineer's real `Claude Code`, `Codex`, or `Cursor`, then add server-hosted paid inference with a hard metered cap).
- **Server-side hidden-mutant grading** (never ship hidden mutants inside a client-side Docker container for leaderboards; execute submitted fixes and learner invariant specs inside isolated server-side sandboxes against hidden mutants and withheld fault schedules).
- **One flagship product core first** — three empirically frontier-breaking scenarios mapped directly to how frontier engineering teams (`Anthropic`, `Meta`, `DoorDash`, `Sierra`, `OpenAI`, `Stripe`) hire and operate.

---

## 1. Completed £0 Local Spike (Verified 21 Dec 2026)

1. Built the real runnable **`PR-01` checkout service** (`spike/pr01_checkout/`: real bounded SQLite pool, real localhost Stripe HTTP mock, 8 real defective mutants `M0..M7`, 2 structurally distinct valid durable architectures `V1_outbox` and `V2_async_saga`, 3 real schedules including isolated-pool `crash_restart`, leak-free `ObservableTelemetry`, and programmatic single-invariant ablations).
2. Ran **`gpt-6.3-astra`** and **`gemini-helium`** blind on a clean zero-leakage starter repo:
   - Both solved single-process pool exhaustion, idempotency, and in-memory retry on Attempt 1 (proving simple single-process puzzles are already commodity).
   - **Both independently failed `crash_restart` (`2/2` orphaned paid Stripe charges after process restart during a DB commit outage)** because both stored recovery state in process RAM rather than durable DB state, while `V1_outbox` and `V2_async_saga` both healed `0` orphans / `0` duplicates.
3. Fixed every `model/economics.py` and `model/chaos_check.py` defect flagged in Gate 0 (`./scripts/check.sh` green).

---

## 2. Anthropic-Aligned V1 Launch Trio (`PR-01`, `PR-02`, `PR-03`)

Every launch scenario must pass the **Blind Frontier-Agent Gate** before shipping: run `gpt-6.3-astra` and `gemini-helium` blind on a clean zero-leakage repo and verify unguided agents genuinely fail at least one realistic multi-layer invariant.

| Scenario | Domain & Core Failure | Why It Fits Frontier 2026 Engineering & Interviews |
|---|---|---|
| **`PR-01` · Crash-Durable Checkout & Pool Collapse** *(built & blind-proved)* | Brownfield concurrency, DB pool exhaustion, Stripe idempotency, and crash-restart durability. | Mirrors Anthropic's *"Code with Claude"* PR audit + DoorDash/Stripe/Sierra loops. Already defeated blind `gpt-6.3-astra` & `gemini-helium` (`2/2` lost paid orders on restart). |
| **`PR-02` · LLM Inference Batcher & KV-Cache Scheduler** | An agent optimizes a slow token-serving scheduler; its "2× throughput, tests green" PR silently causes **head-of-line blocking (TTFT p99 collapse), KV-cache OOM under mixed prompt lengths, or leaked KV blocks on cancelled streams**. | Mirrors Anthropic's signature 2026 infra & system-design interview (dynamic batching, queueing, TTFT vs throughput, KV-cache memory pressure) — zero direct competitors offer an executable simulator for it. |
| **`PR-03` · "One Layer Lower" Distributed Checkpoint / Artifact Fan-Out** | A bandwidth-constrained multi-node distribution / worker pipeline stalls under load. An agent's "fast parallel fix" passes happy-path tests while **silently corrupting partial chunks across node restarts, violating per-host bandwidth/memory invariants, or deadlocking on slow stragglers**. | Mirrors Anthropic's famous performance/trace debugging & bandwidth-constrained distribution rounds: forces engineers to read execution traces, specify resource + integrity invariants, and explain *why* it works one layer down. |

---

## 3. Flagship V1 Build on `ws` (Days 1–10, ≤£150 cash after approval)

Build **one cohesive flagship experience** in `~/repos/proofrig` on `ws` (seeded from `~/repos/repo-seed`):

| Component | What the engineer experiences | Infrastructure & cost |
|---|---|---|
| **Interactive Browser Arena + Replay UI** | Zero-login playable teaser: inspect the frontier agent's plausible "tests passing" PR, run discriminating probes (`pg_stat_activity`, OTel/Perfetto trace, KV-cache occupancy, crash-restart timeline), configure/author the **invariants** that must hold, and watch the deterministic replay expose where the agent's patch silently breaks production. | Static Cloudflare Pages/R2 + Workers (`£3.95/mo` @ 3M plays). Zero client-side API keys. |
| **Local BYOP Repo + Server-Side Mutation Grader** | Download the clean starter repo (`PR-01..03`), work with your real **Claude Code / Codex / Cursor** locally to build BOTH your invariant test suite and durable fix, and submit to the server-side sandboxed grader (which executes your spec and patch against **hidden** defective mutants + withheld schedules and returns a verified causal breakdown). | Isolated server-side container runner (Fly Machines / hardened Linux box with `nftables DROP ALL` egress). **£0 LLM inference cost** to ProofRig in v1. |

### Execution cadence (parallel engineering worktrees on `ws` after approval)

| Window | Founder owns | Parallel agents build | Acceptance bar |
|---|---|---|---|
| **Days 1–3** | Craft and realism of `PR-02` and `PR-03` — both must empirically trap blind `gpt-6.3-astra` & `gemini-helium`. | Generalize `spike/pr01_checkout/` into the shared server-side hidden-mutant engine + build real runnable `PR-02` (LLM batcher/KV-cache) and `PR-03` (distributed checkpoint fan-out) with `>=6` real defective mutants and `>=2` valid architectures each. | Every scenario passes programmatic single-invariant ablations, traps blind frontier agents, and accepts `>=2` structurally distinct valid fixes. |
| **Days 4–7** | Visual taste (matching studio instrument direction), interactive replay pacing, and "One Layer Lower" causal debrief copy. | TanStack Start / Cloudflare Workers web UI (interactive PR diff, probe/trace console, invariant replay charts, spoiler-free result card) + clean CLI/web submission endpoint into the server-side sandboxed grader. | Cold load `<500 ms`; browser replay playable in `<4 min` with zero signup; server-side mutation grade completes in `<10 s` per submission. |
| **Days 8–10** | Record one sharp technical teardown video showing **real blind `gpt-6.3-astra` and `gemini-helium` "all tests passing" PRs losing paid orders on crash-restart** (playable link in description); approve public launch. | Production Cloudflare + isolated server-side grader deploy, Stripe checkout readiness for paid tiers, and lightweight post-launch telemetry. | Full `./scripts/check.sh` green; ready to ship publicly at `<£150` cash spent. |

---

## 4. Launch, Paid Tiers & Bespoke B2B Team Tracks (Days 11–60, ≤£2,000 starting cash ceiling)

1. **Ship publicly & follow real pull (Days 11–30):** Launch with the real blind-frontier-agent teardown across HN, X, YouTube, and engineering communities; expand whichever domain (`Backend`, `AI/ML Serving`, `Cloud/Infra`, `Datacenter/GPU`) draws the sharpest repeat play and team requests.
2. **Monetise cleanly once live (Days 21–45, with founder approval):**
   - **Individual BYOP Pro (`£99/yr`):** Full scenario library, server-side mutation grading, verified transfer challenges across unfamiliar stacks (`£0` LLM inference COGS).
   - **Individual Hosted Pro (`£240/yr`):** Managed in-browser coding sandbox + hosted frontier agent sessions with a **hard `£6.00/mo` metered inference cap** + prepaid `£10` overage packs (protecting `>=63%` unit GM).
   - **Bespoke Team Readiness (`£15,000/yr` mature ACV at 25-FTE org, OR lean `<=12`-FTE BYOP PLG at `£5,000/yr`):** Turn a team's own stack and anonymised past postmortems into recurring onboarding & on-call readiness drills (zero prod credentials needed).
3. **Honest post-launch scorekeeping (Days 30, 60, 90):** Log real completions, Day-7 / Day-30 voluntary return across weekly releases, BYOP vs Hosted conversion mix, actual hosted token burn per active user, and Team renewals in `experiments/ledger.tsv` before scaling headcount or spend.

---

## 5. Budget Envelope (Starting Cash Ceiling: £2,000)

| Line Item | Ceiling (£) | Timing & Approval |
|---|---:|---|
| Local spike, blind-agent benchmarks, `ws` migration prep | £0 | Local CPU + included credits |
| Domain (`proofrig.dev` / `proofrig.sh`), Cloudflare R2/Workers, v1 server-side grader | £150 | Post-approval |
| Design polish / launch teardown assets | £200 | Post-approval |
| Managed sandbox + hosted inference ramp (only once paid checkout is live) | £1,200 | Post-launch + founder approval |
| Uncommitted reserve | £450 | Held |
| **Total personal cash ceiling** | **£2,000** | **Hard stop — explicit approval before any spend** |

---

## 6. Local `ws` Build Status & Queued Next Slice

**Shipped locally on `ws` (`£0` cash spent, unpushed):**
- `PR-01`, `PR-02`, and `PR-03` runnable engines, zero-leakage starter exporters (`starter.py`), single-invariant ablations, and Blind Frontier-Agent Gate runs (`engine/pr01_checkout/`, `engine/pr02_llm_batcher/`, `engine/pr03_checkpoint_fanout/`).
- OCI-neutral offline container grader (`engine/sandbox/`, verified on rootless Podman and Docker), local Grader HTTP API (`engine/api.py`), and BYOP CLI (`engine/cli.py`).
- TanStack Start + Cloudflare Workers web UI (`apps/web/`) with crisp neutral light/dark grounds, flat 1px hairlines, self-hosted `Instrument Sans` and `Paper Mono` WOFF2 fonts + SIL OFL 1.1 licenses, progressive `/api/starter/<slug>` downloads, keyboard/trail chart scrubbing, and live offline container grading.

**Queued next (Slice 2 before public deploy):**
- End-to-end handoff continuity across Browser Arena, BYOP workspace, CLI, and offline container grader: mint persistent `submission_id` receipts (`completed_at_utc`, `source_sha256`, local XDG state store), ship runnable starter `spec.py` and `public_probes.json` across all three scenarios (`PR-01`, `PR-02`, `PR-03`), surface failed invariants and telemetry readings in CLI human output, and export Arena invariant selections directly into BYOP drafts.
- Migrate `engine/api.py` from stdlib `http.server` to Litestar (`uvicorn`) to align with the default Python API stack before exposing hosted grading endpoints.
