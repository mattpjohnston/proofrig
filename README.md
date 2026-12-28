# ProofRig

The independent proving ground for AI software engineering.

Engineers, AI agents, and engineering organisations use ProofRig to demonstrate that software survives realistic production failures that ordinary tests miss. This checkout ships **ProofRig Learn** (interactive browser arena, BYOP CLI, local Litestar/Uvicorn Grader HTTP API, and default out-of-container `--network=none --pull=never` OCI sandbox runner across `PR-01..03`) plus the Step 1 **ProofRig Eval** foundation (`proofrig eval`, `proofrig pack`, `proofrig-pack/v1`, and `run-record/v1`). Planned expansions (**Research Release #1**, multi-scenario certified benchmark packs, **ProofRig Enterprise**, and the gated **Environment Factory** 20-fix validation) are documented in [docs/venture/brief.md](docs/venture/brief.md), [docs/venture/architecture.md](docs/venture/architecture.md), [docs/venture/roadmap.md](docs/venture/roadmap.md), [docs/venture/research-release-1.md](docs/venture/research-release-1.md), and [docs/venture/environment-factory-validation.md](docs/venture/environment-factory-validation.md).

## Repository layout

- `engine/pr01_checkout/` contains the runnable `PR-01` checkout service (bounded SQLite pool, localhost Stripe HTTP mock, 8 defective mutants `M0..M7`, 2 valid durable architectures `V1_outbox` and `V2_async_saga`, 3 schedules including `crash_restart`, single-invariant ablations, and zero-leakage starter exporter `starter.py`).
- `engine/pr02_llm_batcher/` contains the runnable `PR-02` LLM inference batcher and paged KV-cache scheduler (shared prefix-cache refcounting, early EOS stops against over-declared `max_tokens`, 11 defective mutants `M0..M10`, 2 valid architectures `V1_preemptive_recompute_batcher` and `V2_kv_swap_offload_batcher`, 3 schedules, 6 single-invariant ablations, and zero-leakage starter exporter `starter.py`).
- `engine/pr03_checkpoint_fanout/` contains the runnable `PR-03` bandwidth-constrained distributed checkpoint fan-out engine (real on-disk 16-chunk SHA-256 transfers, bounded memory and FD accounting, 8 defective mutants `M0..M7`, 2 valid architectures `V1_pipelined_tree_atomic` and `V2_bitfield_swarm_atomic`, 3 schedules, 5 single-invariant ablations, authenticated inode provenance across restarts, and zero-leakage starter exporter `starter.py`).
- `engine/sandbox/` contains the OCI-neutral offline container grader (`podman` and `docker`, `--network=none`, `--pull=never`, `--read-only`, `--cap-drop=ALL`, `python:3.14-slim`), the default out-of-container verifier (`isolated_verifier.py`, `guest_spec_runner.py`, `guest_pr01_runner.py`, `guest_pr02_runner.py`, and `guest_pr03_runner.py`, with opt-in legacy `in-container` mode), and the multilingual offline OCI suite runner (`multilingual.py`, `scripts/smoke-multilingual-oci`), with deterministic Environment Factory cohort validators in `engine/factory_scoring.py`, verified in `tests/test_sandbox_runner.py`, `tests/test_isolated_verifier.py`, `tests/test_multilingual_sandbox.py`, and `tests/test_factory_scoring.py`. Offline execution requires a preloaded image.
- `engine/api.py`, `engine/cli.py`, `engine/pack.py`, `engine/run_record.py`, `engine/eval_runner.py`, `engine/coding_sandbox.py`, `engine/agent_adapters.py`, `engine/public_release.py`, and `engine/oap_scorer.py` provide the local Litestar/Uvicorn Grader HTTP API (`serve`), BYOP/Eval CLI (`init`, `grade`, `pack`, `eval`, `oap-score`, `serve`), `proofrig-pack/v1` open-vs-withheld pack and public-release repo exporter, `run-record/v1` JSONL evaluation runner with allowlist egress isolation and pre-call USD/GBP budget enforcement, and `oap.plugin.v1` held-out scorer, verified in `tests/test_api_and_starters.py`, `tests/test_eval_and_packs.py`, `tests/test_release1_preflight.py`, and `tests/test_oap_scorer.py`.
- `docs/OAP_INTEGRATION.md` covers running ProofRig as an external `oap.plugin.v1` scorer from `oap bench replay`.
- `docs/HARBOR_INTEGRATION.md` covers exporting, validating, and scoring `proofrig-pack/v1` tasks for Harbor (`engine/harbor_adapter.py`, `proofrig harbor`, and `tests/test_harbor_adapter.py`).
- `docs/INSPECT_INTEGRATION.md` covers exporting `proofrig-pack/v1` JSONL datasets and scoring submissions for UK AISI Inspect AI (`engine/inspect_adapter.py`, `proofrig inspect`, and `tests/test_inspect_adapter.py`).
- `docs/DISTRIBUTION.md` covers `uv tool install` packaging, `SHA256SUMS.txt` release builds, offline OCI grader image digests, and Cloudflare Workers deployment checks.
- `engine/release1_analysis.py` and `scripts/analyze_release1.py` generate deterministic Research Release 1 Markdown and JSON reports from validated `run-record/v1` JSONL logs (`tests/test_release1_analysis.py`).
- `scenarios/` contains the v1 launch trio specifications (`PR-01`, `PR-02`, `PR-03`).
- `apps/web/` contains the TanStack Start (React 19) + Cloudflare Workers browser arena, incident-first replay UI, self-hosted Instrument Sans and Paper Mono fonts, progressive starter repo download (`/api/starter/<slug>`), and live offline container grading via `src/server/grade-submission.ts` against the local Grader API (`PROOFRIG_GRADER_URL`, default `http://127.0.0.1:8787`).
- `docs/venture/` contains the canonical strategy docs (`brief.md`, `evidence.md`, `architecture.md`, `roadmap.md`, `research-release-1.md`, `environment-factory-validation.md`), Gate 0 audit (`audits/`), append-only `experiments/ledger.tsv`, and deterministic UK founder economics models (`model/`).

## Local workflow

Start the local offline container Grader API (Python 3.14 via `uv`) and the web UI in two terminals:

```sh
uv run python -m engine.cli serve --host 127.0.0.1 --port 8787
pnpm --dir apps/web dev
```

Or run the CLI BYOP loop directly:

```sh
uv run python -m engine.cli init pr01 --dir /tmp/proofrig-pr01
(cd /tmp/proofrig-pr01 && python3 -m unittest discover -s tests -v)
uv run python -m engine.cli grade --scenario pr01 --kind fix --file /tmp/proofrig-pr01/checkout.py
```

## Verification

Run the repository check from the root:

```sh
./scripts/check
```

Run the full offline OCI container, API, starter, and CLI E2E suite across `PR-01`, `PR-02`, and `PR-03` (requires `podman` or `docker` with a preloaded `python:3.14-slim` image for offline execution):

```sh
./scripts/test-sandbox
```

Or use the `repo-seed` project checker:

```sh
./scripts/project-check --plan
./scripts/project-check --run
```
