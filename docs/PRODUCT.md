# Product principles

ProofRig tests whether software built by engineers and AI agents survives production failures that unit tests miss. This checkout ships ProofRig Learn (`PR-01`, `PR-02`, and `PR-03`, the interactive browser arena, the BYOP CLI, the local Litestar and Uvicorn Grader HTTP API, and the offline OCI container sandbox runner), the ProofRig Eval foundation (`proofrig eval`, `proofrig pack`, `proofrig pack export-public-repo`, `proofrig-pack/v1`, `run-record/v1`, allowlisted coding-phase network egress isolation in `engine/coding_sandbox.py`, metered pre-call USD and GBP adapters with SHA-256 transcripts in `engine/agent_adapters.py`, public open repository export in `engine/public_release.py`, and deterministic reproducibility analysis in `engine/release1_analysis.py` and `scripts/analyze_release1.py`), the `oap.plugin.v1` held-out scorer (`engine/oap_scorer.py`, `proofrig oap-score`, and `proofrig-oap-scorer`), and reproducible distribution tooling (`uv_build` wheel and sdist packaging with `SHA256SUMS.txt`, `packaging/grader.Containerfile`, `scripts/build-release`, `scripts/build-grader-image`, `scripts/check-web-deploy`, and `.github/workflows/release.yml`).

## Core promise

- Each scenario tests real failure modes with calibrated defective mutants, at least two valid reference architectures, three schedules with process-restart recovery in `PR-01` and `PR-03`, client timeout recording in `PR-01`, and single-invariant ablations.
- Starter exports (`starter.py`) and public open release exports (`engine/public_release.py`) pass fail-closed leakage checks and expose no grader logic or solution hints.
- The offline OCI container grader runs with `--network=none`, `--pull=never`, `--read-only`, and `--cap-drop=ALL` against a preloaded `python:3.14-slim` or `proofrig-grader` image.
- The TanStack Start browser app, the local CLI, and the `oap.plugin.v1` scorer call the same grader contracts.

## Explicit non-goals

- Not a hosted multi-tenant judge yet. This checkout runs grading locally against an offline container runtime (`podman` or `docker`).
- Not a generic competitive-programming site or toy syntax quiz.
- Not an autonomous code deployer or model provider.
- Do not claim unshipped work is present on `main`. Paid Research Release #1 API runs remain pending founder budget approval and bounded live dry run. The trusted out-of-container verifier, Harbor adapter, UK AISI Inspect AI adapter, multilingual OCI runner, private `PR-04+` packs, Enterprise runner, and Environment Factory are not built yet.

## Quality and honesty bar

- Keep canonical strategy, evidence tags, and the append-only experiment ledger in `docs/venture/brief.md` and `docs/venture/experiments/ledger.tsv`. Never fabricate metrics or overwrite ledger rows.
- Separate open and withheld checks cleanly in `proofrig-pack/v1` and verify public open exports with `verify_public_release_tree()`.
- Verify every valid reference architecture passes and every defective mutant fails under the real grader.
- Disclose missing container images, incomplete cells, single-container grading limits, or unrun sandbox checks explicitly rather than falling back to host execution silently.
