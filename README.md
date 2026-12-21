# ProofRig

**The flight simulator for engineers who build and operate production systems with AI agents.**

ProofRig (`proofrig.dev` / `proofrig.sh`) pairs realistic brownfield systems failures with **server-side mutation-graded invariant checks**: an AI agent proposes a plausible fix with green unit tests, and the engineer must inspect real probes/traces, specify what must never break, command their coding agent (local BYOP `Claude Code` / `Codex` / `Cursor`, or later hard-capped hosted sandboxes), and survive withheld chaos & crash-restart schedules.

## Repository layout

- `engine/pr01_checkout/` — Real runnable `PR-01` checkout service (bounded SQLite pool, localhost Stripe HTTP mock, 8 real defective mutants `M0..M7`, 2 structurally distinct valid durable architectures `V1_outbox` & `V2_async_saga`, 3 real schedules including isolated-pool `crash_restart`, leak-free `ObservableTelemetry`, and programmatic single-invariant ablations).
- `scenarios/` — V1 launch trio specifications (`PR-01`, `PR-02`, `PR-03`).
- `apps/web/` — Planned TanStack Start + Cloudflare Workers browser arena & replay UI.
- `docs/venture/` — Venture brief, competitive evidence, build plan, Gate 0 audit (`audits/`), append-only `experiments/ledger.tsv`, and deterministic UK founder economics + chaos models (`model/`).

## Verification

Run the unified repository check from the repo root:

```sh
./scripts/check
```

Or via the `repo-seed` project checker:

```sh
./scripts/project-check --plan
./scripts/project-check --run
```
