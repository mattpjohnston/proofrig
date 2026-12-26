# Product principles

ProofRig tests whether software built by engineers and AI agents survives realistic production failures that unit tests miss. This checkout ships ProofRig Learn (`PR-01`, `PR-02`, and `PR-03`, the interactive browser arena, the BYOP CLI, the local Litestar and Uvicorn Grader HTTP API, and the offline OCI container sandbox runner) plus the Step 1 ProofRig Eval foundation (`proofrig eval`, `proofrig pack`, `proofrig-pack/v1`, and `run-record/v1`).

## Core promise

- Each scenario tests real failure modes with defective mutants, multiple valid reference architectures, three schedules each (with crash recovery in `PR-01` and `PR-03`), and single-invariant ablations.
- Starter exports (`starter.py`) expose no grader logic or solution hints.
- The offline OCI container grader runs with `--network=none`, `--pull=never`, `--read-only`, and `--cap-drop=ALL` against a preloaded `python:3.14-slim` image.
- The TanStack Start browser app and the local CLI call the same grader contracts.

## Explicit non-goals

- Not a hosted multi-tenant judge yet. This checkout runs grading locally against an offline container runtime (`podman` or `docker`).
- Not a generic competitive-programming site or toy syntax quiz.
- Not an autonomous code deployer or model provider.
- Do not mix planned expansions (Research Release #1, certified out-of-container grading, Enterprise, Environment Factory) into claims about what this checkout already ships.

## Quality and honesty bar

- Keep canonical strategy, evidence tags, and the append-only experiment ledger in `docs/venture/brief.md` and `docs/venture/experiments/ledger.tsv`. Never fabricate metrics or overwrite ledger rows.
- Separate open and withheld checks cleanly in `proofrig-pack/v1`.
- Verify every valid reference architecture passes and every defective mutant fails under the real grader.
- Disclose missing container images or unrun sandbox checks explicitly rather than falling back to host execution silently.
