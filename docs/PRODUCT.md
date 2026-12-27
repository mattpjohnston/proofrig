# Product principles

ProofRig tests whether software built by engineers and AI agents survives production failures that unit tests miss. This checkout (`main` at `541542b`, PRs `#1` through `#29`) ships four product building blocks.

- **ProofRig Learn.** `PR-01`, `PR-02`, and `PR-03`, the interactive TanStack Start browser arena with qualified `Verdict` scope, `ReplayMatrix` targets, and the `PR-01` `IncidentSequence` view (`#22`), the local BYOP CLI, the local Litestar and Uvicorn Grader HTTP API (`engine/api.py`, including `POST /api/harbor-score`), and the offline OCI container sandbox runner (`engine/sandbox/`).
- **ProofRig Eval foundation.** `proofrig eval`, `proofrig pack`, `proofrig pack export-public-repo`, `proofrig-pack/v1`, `run-record/v1`, allowlisted coding-phase network egress isolation (`engine/coding_sandbox.py`, `#17`), metered pre-call USD and GBP adapters with SHA-256 transcripts (`engine/agent_adapters.py`, `#17`), public open repository export (`engine/public_release.py`, `#17`), deterministic Research Release #1 reproducibility analysis (`engine/release1_analysis.py` and `scripts/analyze_release1.py`, `#27`), and the opt-in trusted out-of-container verifier (`engine/sandbox/isolated_verifier.py`) across `pr01`, `pr02`, and `pr03` for both Track A and Track B.
- **Ecosystem adapters and multilingual runner.** The `oap.plugin.v1` held-out scorer (`engine/oap_scorer.py`, `proofrig oap-score`, and `proofrig-oap-scorer`, `#16`), the Harbor task exporter, validator, and host-backed scorer (`engine/harbor_adapter.py` and `proofrig harbor`, `#24`), the lazy-loaded UK AISI Inspect AI dataset exporter and scorer adapter (`engine/inspect_adapter.py` and `proofrig inspect`, `#25`), and the multilingual offline OCI suite runner with structured parsers and deterministic Environment Factory cohort scorer (`engine/sandbox/multilingual.py`, `scripts/smoke-multilingual-oci`, and `engine/factory_scoring.py`, `#26`).
- **Distribution and local verification.** Reproducible `uv_build` wheel and sdist packaging with `SHA256SUMS.txt`, `packaging/grader.Containerfile`, `scripts/build-release`, `scripts/build-grader-image`, `scripts/check-web-deploy`, `.github/workflows/release.yml` (`#18`), and the `verify-proofrig` end-to-end verification skill (`.agents/skills/verify-proofrig/`, `#14`, `#20`, `#29`).

## Core promise

- Each scenario tests real failure modes with calibrated defective mutants, at least two valid reference architectures, three schedules with process-restart recovery in `PR-01` and `PR-03`, client timeout recording in `PR-01`, and single-invariant ablations.
- Starter exports (`starter.py`) and public open release exports (`engine/public_release.py`) pass fail-closed leakage checks and expose no grader logic or solution hints.
- The offline OCI container grader runs with `--network=none`, `--pull=never`, `--read-only`, and `--cap-drop=ALL` against a preloaded `python:3.14-slim` or `proofrig-grader` image.
- The TanStack Start browser app, the local CLI, and the OAP, Harbor, and Inspect AI adapters call the same scenario pack and grader contracts.

## Explicit non-goals and current gaps

- Not a hosted multi-tenant judge yet. This checkout runs grading locally against an offline container runtime (`podman` or `docker`).
- Not a generic competitive-programming site or syntax quiz.
- Not an autonomous code deployer or model provider.
- Do not claim unshipped work is present on `main`. Trusted out-of-container verification (`isolation_mode="out-of-container"`) is implemented across Track A and Track B for `pr01`, `pr02`, and `pr03`, while default `proofrig grade`, `proofrig serve`, `proofrig eval`, `oap-score`, `harbor`, and `inspect` runs still default to in-container grading until switched over.
- Paid Research Release #1 API runs and the bounded live dry run remain gated on explicit founder approval. Paid 20-fix Environment Factory validation runs remain gated on Stage A and Stage B founder approval.
- Runnable private `PR-04` through `PR-06` engines, parametric fault-seed rotation in `engine/`, the self-hosted Enterprise runner, and the conditional Prime Intellect `verifiers` adapter are not built yet. Zero-cost architecture specifications for `PR-04` through `PR-06` live in `docs/venture/tier1-scenarios-pr04-pr06.md`.
- Non-blocking engineering follow-ups remain open in GitHub issues `#28` for `verify-proofrig` skill coverage and port isolation and `#30` for Wave 2 Harbor concurrency handling and multilingual TAP carriage-return parsing.

## Quality and honesty bar

- Keep canonical strategy, evidence tags, and the append-only experiment ledger in `docs/venture/brief.md` and `docs/venture/experiments/ledger.tsv`. Never fabricate metrics or overwrite ledger rows.
- Separate open and withheld checks cleanly in `proofrig-pack/v1` and verify public open exports with `verify_public_release_tree()`.
- Verify every valid reference architecture passes and every defective mutant fails under the real grader.
- Disclose missing container images, incomplete cells, single-container grading limits, or unrun sandbox checks explicitly rather than falling back to host execution silently.
