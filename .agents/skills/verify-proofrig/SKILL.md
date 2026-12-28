---
name: verify-proofrig
description: "Run and verify ProofRig locally across the built web app (through Playwright), the local Grader HTTP API, and the python -m engine.cli entry point using offline containers and isolated temporary run directories. Use after changes to the web arena, BYOP grading flow, starter archives, packs, eval runner, or CLI commands to prove behavior with saved evidence."
---

# Verify ProofRig

This skill runs the real ProofRig web app, local Grader HTTP API, and `python -m engine.cli` commands against local fixtures, synthetic inputs, offline OCI containers (`--network=none --pull=never`), and disposable temporary run directories. It uses no real accounts, external credentials, or remote hosts.

All repeated lifecycle, assertion, and evidence steps live in one executable helper:

```bash
VERIFY=.agents/skills/verify-proofrig/scripts/verify-proofrig
```

## Launch

Ensure dependencies are installed with `uv sync --locked` and `pnpm --dir apps/web install --frozen-lockfile`. Build a fresh web production bundle before launching. The helper refuses a missing or stale build, a non-empty `--run-dir`, and occupied explicit ports:

```bash
pnpm --dir apps/web run build
```

Pick a fresh, nonexistent or empty temporary run directory under `/tmp` and launch both the local Grader HTTP API and the built web preview. The API runs `python -m engine.cli serve`. The web preview runs `apps/web/node_modules/.bin/vite preview --host 127.0.0.1 --port 0 --bypass-lock` by default, or passes `--port <port> --strictPort --bypass-lock` when you supply an explicit port:

```bash
RUN_DIR="/tmp/proofrig-verify-$(date +%s)-$$"
.agents/skills/verify-proofrig/scripts/verify-proofrig launch --run-dir "$RUN_DIR"
```

What `launch` enforces:

- Refuses any non-empty `--run-dir` or non-directory path.
- Refuses a missing or stale web production build under `apps/web/.cloudflare/output/v1/`.
- Checks that any explicit API or web ports are free and distinct. Starts the Grader API with `--port 0` when unset so the OS binds an ephemeral port directly. Starts the web preview with `--port 0` when unset, avoiding port probing in `verify-proofrig` itself. Pinned Vite 8.4.5 probes and closes an ephemeral socket internally before rebinding on `--port 0`, so `launch` retries Vite up to 2 times if it exits with `Port <n> is already in use`. Reads each bound port from the startup log and points the web preview at this run's grader with `PROOFRIG_GRADER_URL`.
- Writes `$RUN_DIR/state.json` atomically before spawning and updates it with PIDs, PGIDs, session IDs, `/proc/<pid>/stat` start ticks, build SHA-256, `engine/` file SHA-256 hashes, and a unique `PROOFRIG_SANDBOX_RUN_ID` before waiting for readiness.
- Waits until `GET /api/health` on the Grader API returns HTTP `200` with `"ok": true`, `GET /` on the web preview returns HTTP `200` containing `ProofRig` and `Would you ship`, both listening sockets are owned by this run's process groups via `/proc/net/tcp{,6}` and `/proc/<pid>/fd`, and `GET /api/starter/pr01` through the web preview returns a valid gzip archive.
- Stops only the processes and labeled containers it started if startup fails or receives `SIGINT` or `SIGTERM`.

Each run has its own ports, so runs can overlap. Never drive a server that was not started by the current `--run-dir`. On shared hosts, run heavy builds and full runs through `bg-compute`.

## Doctor

Run this read-only check before driving features and whenever anything looks wrong:

```bash
.agents/skills/verify-proofrig/scripts/verify-proofrig doctor --run-dir "$RUN_DIR"
```

`doctor` writes nothing to disk and exits `0` only when every required check passes:

- `build_fresh` and `build_sha_matches` confirm `apps/web/.cloudflare/output/v1/workers/default/bundle/index.js` is newer than web source files and matches the launched SHA-256.
- `engine_hashes_match` confirms every non-bytecode file under `engine/` still matches the SHA-256 hashes recorded at `launch` so edits to the Python grader cannot go unnoticed while an older process is still running.
- `api_alive`, `api_port_owned`, and `api_health_ok` confirm the Grader API process started by this run owns its port and reports `"ok": true` across `["pr01", "pr02", "pr03"]`.
- `web_alive`, `web_port_owned`, and `web_root_ok` confirm the web preview process started by this run owns its port and serves HTTP `200` HTML for ProofRig.
- `web_starter_proxy_ok` confirms `GET /api/starter/pr01` on the web preview returns HTTP `200` `application/gzip` bytes with gzip header `1f 8b`.

## Drive

Read the feature map in [`features/README.md`](./features/README.md) first, then run the linked feature files in order:

- **Interactive web browser journeys (`browser`):** drives headless Chromium via the repo's existing `@playwright/test` installation (`apps/web/node_modules/@playwright/test`). Uses accessible roles, labels, and visible text (`click-link`, `click-button`, `check-radio`, `fill-label`, `assert-status`, `download-link`) and fails on any browser `pageerror`.
- **Existing Playwright E2E suite (`pw`):** runs `apps/web/node_modules/.bin/playwright test` against the run's launched web preview (`PROOFRIG_WEB_EXTERNAL_SERVER=1`, `PROOFRIG_WEB_PORT=<web_port>`), keeping test output inside `$RUN_DIR/scratch/pw-output`.
- **Main CLI and Wave-2 runners (`cli`):** runs `.venv/bin/python -m engine.cli <args>` (plus `--starter-tests` for exported starter unit tests, `--analyze-release1` for `scripts/analyze_release1.py`, `--smoke-multilingual` for `scripts/smoke-multilingual-oci`, and `--isolated-grade` for out-of-container `engine.sandbox.isolated_verifier`) with `PROOFRIG_SANDBOX_RUN_ID` isolation and assertions on exit code, JSON/JSONL stdout, text output, and emitted scratch files.
- **HTTP endpoints (`api`):** sends requests to the run's Grader API or web preview, checking HTTP status, JSON fields, byte parity, and gzip tar archive contents and zero-leakage tokens.
- **Scratch fixtures (`prep`):** creates synthetic Python files or copies scratch directories strictly under `$RUN_DIR/scratch/`.

## Evidence

Every proof artifact is saved under `$RUN_DIR/evidence/` and remains intact after cleanup:

- **Browser proofs:** ARIA accessibility snapshots (`*.aria.txt`), full-page PNG screenshots (`*.png`), Playwright suite JSON summary (`patch-review/playwright-suite.json`), and step/download JSON transcripts (`*.json`).
- **CLI and API proofs:** JSON transcripts containing the command or URL, exit code or HTTP status, SHA-256 digest, tar member lists where applicable, stderr, raw response text, and checked failures (`[]` on pass).

Proof rules:

- Drive the real web preview, real Grader HTTP API, real offline OCI container (`--network=none --pull=never`), and real `python -m engine.cli` entry point.
- Capture both the action and the resulting observable state (including failing and passing verdicts, reload persistence, and tamper rejection).
- Record uncovered external integrations in the matching feature file's `Gotchas`.

## Cleanup

Always clean up after both passing and failed runs:

```bash
.agents/skills/verify-proofrig/scripts/verify-proofrig cleanup --run-dir "$RUN_DIR"
```

`cleanup`:

- Stops only the PIDs and process groups recorded in `$RUN_DIR/state.json` after verifying their `/proc/<pid>/stat` PGID, session ID, and start ticks. Never kills processes by name.
- Removes any leftover OCI containers carrying only this run's `proofrig.run=<sandbox_run_id>` label.
- Deletes `$RUN_DIR/scratch/` and `$RUN_DIR/state.json`.
- Preserves `$RUN_DIR/evidence/` and lists every saved proof file in JSON output.

## Helpers

The single executable helper is [`.agents/skills/verify-proofrig/scripts/verify-proofrig`](./scripts/verify-proofrig) (Python 3 standard library plus the repo's existing `.venv`, Vite, and Playwright binaries, no added dependencies). Run `--help` on the root or any subcommand for full options:

```bash
.agents/skills/verify-proofrig/scripts/verify-proofrig --help
.agents/skills/verify-proofrig/scripts/verify-proofrig launch --help
.agents/skills/verify-proofrig/scripts/verify-proofrig doctor --help
.agents/skills/verify-proofrig/scripts/verify-proofrig cleanup --help
.agents/skills/verify-proofrig/scripts/verify-proofrig prep --help
.agents/skills/verify-proofrig/scripts/verify-proofrig cli --help
.agents/skills/verify-proofrig/scripts/verify-proofrig api --help
.agents/skills/verify-proofrig/scripts/verify-proofrig pw --help
.agents/skills/verify-proofrig/scripts/verify-proofrig browser --help
```

Every subcommand prints structured JSON (`{"ok": true|false, ...}`) to stdout, writes error summaries to stderr on failure, and exits `0` on success or non-zero on failure.
