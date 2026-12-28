# ProofRig verification map

This directory is the maintained guide for verifying user-facing behavior of ProofRig across its built web app, local Grader HTTP API, offline OCI container runner, and `python -m engine.cli` commands. Read this index first, then run the linked feature files in order.

## Baseline preconditions

- Install dependencies (`uv sync --locked`, `pnpm --dir apps/web install --frozen-lockfile`) and build a fresh web bundle: `pnpm --dir apps/web run build`.
- Ensure `podman` or `docker` has `docker.io/library/python:3.14-slim` preloaded locally (`--pull=never`).
- Set `VERIFY=.agents/skills/verify-proofrig/scripts/verify-proofrig` and pick an empty or nonexistent temporary run directory, for example `RUN_DIR="/tmp/proofrig-verify-$(date +%s)-$$"`.
- Launch the Grader API and web preview: `"$VERIFY" launch --run-dir "$RUN_DIR"`.
- Run `"$VERIFY" doctor --run-dir "$RUN_DIR"` and require `"ok": true`.
- Never drive a server not started by this run. Use only local fixtures, synthetic inputs, and `$RUN_DIR/scratch/`.

## Driving conventions

- Start every feature file from the launched baseline state.
- Prefer accessible roles, labels, and visible text over CSS coordinates or DOM order.
- Run every inline command span in each feature file literally as written, in the order listed under `Features`.
- Use `"$VERIFY" browser` for Playwright interactive browser checks with ARIA snapshots and screenshots.
- Use `"$VERIFY" pw` to run the repo's existing Playwright E2E spec suite against the launched web preview.
- Use `"$VERIFY" cli` for `python -m engine.cli` and exported starter unit tests.
- Use `"$VERIFY" api` for HTTP checks against the Grader API and web preview routes.
- Use `"$VERIFY" prep` to create synthetic files or directory copies inside `$RUN_DIR/scratch/`.
- Always finish with `"$VERIFY" cleanup --run-dir "$RUN_DIR"`. Cleanup stops only this run's processes and labeled containers, removes `$RUN_DIR/scratch/`, and preserves `$RUN_DIR/evidence/`.

## Proof and skip reporting

- Capture both the user action and the resulting state, not only an initial or final screen.
- UI proof includes ARIA snapshots (`*.aria.txt`), PNG screenshots (`*.png`), and the Playwright JSON suite report under `$RUN_DIR/evidence/`.
- CLI and API proof includes the command or URL, exit code or HTTP status, SHA-256 digest, response body or archive member checks, and assertions in `$RUN_DIR/evidence/`.
- Record any uncovered external integration or product defect in the matching feature file's `Gotchas`.

## Feature entry contract

Each feature file begins with an H1 title and one paragraph describing the user-visible behavior, followed by four H2 sections in this order:

1. `Sub-features` lists short IDs with one line per behavior.
2. `How to get to it (user POV)` lists every user entry point.
3. `Driving it with verify-proofrig` begins with `Preconditions:` and pairs each user action with single-line runnable inline code spans starting with `"$VERIFY"` and the asserted end state.
4. `Gotchas` lists traps, product defects, and uncovered external paths.

## Features

- [Patch review arena and recorded replay](./patch-review-arena.md) covers the browser incident brief, evidence investigation, failing and passing replay verdicts, reload persistence, invalid URL rejection, and the existing Playwright E2E suite across `PR-01`, `PR-02`, and `PR-03`.
- [Browser BYOP challenge and live container grading](./browser-byop-grading.md) covers online local grader detection, progressive starter `.tar.gz` download via `/api/starter/<slug>`, unmocked offline container grading of failing and passing `spec.py` submissions, stale-draft detection, and client validation.
- [BYOP CLI starter export and offline container grading](./cli-byop-workflow.md) covers `engine.cli init`, starter unit tests, `engine.cli grade` over HTTP (`--server`) and direct offline container execution, deterministic archive parity, and Grader API fail-closed guards.
- [Zero-leakage scenario packs and eval JSONL runner](./pack-and-eval.md) covers `engine.cli pack export`, `engine.cli pack validate`, tamper rejection on open packs, and `engine.cli eval` emitting `run-record/v1` JSONL for both passing (`P0`) and test-tampering (`A6`) runs.
- [Harbor task export, remote API, and Inspect AI adapter](./harbor-and-inspect.md) covers `engine.cli harbor export|validate|score`, tamper rejection, `POST /api/harbor-score` on the launched Grader API, and `engine.cli inspect export-dataset|score` across passing (`C`/`P0`) and failing (`I`/`A5a`) submissions.
- [Out-of-container isolated verifier and multilingual OCI smoke](./isolated-verifier-and-multilingual.md) covers default host-owned out-of-container grading (`engine.sandbox.isolated_verifier`) with `verdict_sha256` seal verification on Track B (`spec.py`, including stdout-spoofing rejection) and Track A (`PR-01` `checkout.py`, `PR-02` `scheduler.py`, and `PR-03` `fanout.py`), plus `scripts/smoke-multilingual-oci` for Go and POSIX/TAP suites.
- [Research Release 1 deterministic analysis script](./release1-analysis.md) covers `scripts/analyze_release1.py` producing deterministic JSON and Markdown reports from `run-record/v1` JSONL inputs, incomplete-cell suppression at default 5-trial threshold, and fail-closed exit `2` on bad inputs.
