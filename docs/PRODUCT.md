# Product principles

ProofRig tests whether software built by engineers and AI agents survives production failures that unit tests miss. This checkout ships four product building blocks.

- **ProofRig Learn.** `PR-01`, `PR-02`, and `PR-03` with `spec.py` starter stubs across all three scenarios (`#38`), the interactive TanStack Start browser arena with qualified `Verdict` scope, `ReplayMatrix` targets, the `PR-01` `IncidentSequence` view (`#22`), zero-leakage web export sanitization, unified visual cue polarity, and hardened BYOP online, missing-image, error, and stale-draft states (`#39`), the local BYOP CLI (`--version`, `--isolation-mode` defaulting to `out-of-container`, explicit `--image` precedence, and structured human verdicts), the local Litestar and Uvicorn Grader HTTP API (`engine/api.py`, including `GET /api/health` local OCI image checks, per-grade `submission_id` values, per-schedule `invariants` maps in `#38`, and thread-safe `POST /api/harbor-score` in `#34`), and the offline OCI container sandbox runner (`engine/sandbox/`).
- **ProofRig Eval foundation.** `proofrig eval`, `proofrig pack`, `proofrig pack export-public-repo`, `proofrig-pack/v1`, `run-record/v1`, allowlisted coding-phase network egress isolation (`engine/coding_sandbox.py`, `#17`), metered pre-call USD and GBP adapters with SHA-256 transcripts (`engine/agent_adapters.py`, `#17`), public open repository export (`engine/public_release.py`, `#17`), deterministic Research Release #1 reproducibility analysis (`engine/release1_analysis.py` and `scripts/analyze_release1.py`, `#27`), and the default trusted out-of-container verifier (`engine/sandbox/isolated_verifier.py`, `#23`, `#33`, `#44`) across `pr01`, `pr02`, and `pr03` for both Track A and Track B with `proofrig-verdict-seal/v1` (`verdict_sha256`) sealing.
- **Ecosystem adapters and multilingual runner.** The `oap.plugin.v1` held-out scorer (`engine/oap_scorer.py`, `proofrig oap-score`, and `proofrig-oap-scorer`, `#16`), the Harbor task exporter, validator, and host-backed scorer (`engine/harbor_adapter.py` and `proofrig harbor`, `#24`, with HTTP `503` concurrency retries, configurable timeouts, HTTP `400` body preservation, and thread-safe `/api/harbor-score` in `#34`), the lazy-loaded UK AISI Inspect AI dataset exporter and scorer adapter (`engine/inspect_adapter.py` and `proofrig inspect`, `#25`), and the multilingual offline OCI suite runner with structured parsers including bare carriage-return TAP splitting (`#34`) and deterministic Environment Factory cohort scorer (`engine/sandbox/multilingual.py`, `scripts/smoke-multilingual-oci`, and `engine/factory_scoring.py`, `#26`).
- **Distribution and local verification.** Reproducible `uv_build` wheel and sdist packaging with `SHA256SUMS.txt`, `packaging/grader.Containerfile`, `scripts/build-release`, `scripts/build-grader-image`, `scripts/check-web-deploy`, `.github/workflows/release.yml` (`#18`), and the `verify-proofrig` end-to-end verification skill (`.agents/skills/verify-proofrig/`, `#14`, `#20`, `#29`, expanded with Wave 2 feature docs, `engine/` file hash staleness checks, contract tests, and configurable `PROOFRIG_WEB_PORT` isolation in `#35`).

## Core promise

- Each scenario tests real failure modes with calibrated defective mutants, at least two valid reference architectures, three schedules with process-restart recovery in `PR-01` and `PR-03`, client timeout recording in `PR-01`, per-schedule `invariants` maps across all three scenarios, and single-invariant ablations.
- Starter exports (`starter.py`), web BYOP bundle exports (`apps/web/src/lib/bundle.ts`), and public open release exports (`engine/public_release.py`) pass fail-closed leakage checks and expose no grader logic or solution hints.
- The offline OCI container grader runs with `--network=none`, `--pull=never`, `--read-only`, and `--cap-drop=ALL` against a preloaded `python:3.14-slim` or `proofrig-grader` image.
- The TanStack Start browser app, the local CLI, and the OAP, Harbor, and Inspect AI adapters call the same scenario pack and grader contracts.

## Explicit non-goals and current gaps

- Not a hosted multi-tenant judge yet. This checkout runs grading locally against an offline container runtime (`podman` or `docker`).
- Not a generic competitive-programming site or syntax quiz.
- Not an autonomous code deployer or model provider.
- Do not claim unshipped work is present on `main`. Trusted out-of-container verification (`isolation_mode="out-of-container"`) is the default across Track A and Track B for `pr01`, `pr02`, and `pr03` in `proofrig grade`, `python -m engine.sandbox.cli`, `proofrig serve` (`POST /api/grade` and `POST /api/harbor-score`), `proofrig eval --grader-mode sandbox`, `oap-score`, `harbor`, and `inspect`. Explicit `--isolation-mode in-container` stays available only as a local-debug fallback.
- Paid Research Release #1 API runs and the bounded live dry run remain gated on explicit founder approval. Paid 20-fix Environment Factory validation runs remain gated on Stage A and Stage B founder approval.
- Runnable private `PR-04` through `PR-06` engines, parametric fault-seed rotation in `engine/`, the self-hosted Enterprise runner, and the conditional Prime Intellect `verifiers` adapter are not built yet. Zero-cost architecture specifications for `PR-04` through `PR-06` live in `docs/venture/tier1-scenarios-pr04-pr06.md` (`#36`).
- Wave 2 follow-up issues `#28` (`verify-proofrig` coverage, `engine/` hash checks, and Playwright port isolation) and `#30` (Harbor concurrency handling and multilingual TAP carriage-return parsing) are closed (`#34` and `#35`).

## Quality and honesty bar

- Keep canonical strategy, evidence tags, and the append-only experiment ledger in `docs/venture/brief.md` and `docs/venture/experiments/ledger.tsv`. Never fabricate metrics or overwrite ledger rows.
- Separate open and withheld checks cleanly in `proofrig-pack/v1` and verify public open exports with `verify_public_release_tree()`.
- Verify every valid reference architecture passes and every defective mutant fails under the real grader.
- Disclose missing container images, incomplete cells, single-container grading limits, or unrun sandbox checks explicitly rather than falling back to host execution silently.
