# Security and threat model

ProofRig executes user-supplied and agent-supplied candidate code inside a local offline OCI container sandbox (`engine/sandbox/`), except when a caller selects host execution in `proofrig eval` (`--agent-cmd` or `--grader-mode local`). It also serves a local Litestar and Uvicorn Grader HTTP API (`engine/api.py`) and a TanStack Start web app (`apps/web/`).

## In-scope threats and boundaries

1. **Candidate code isolation (`engine/sandbox/`):**
   - Run untrusted candidate fixes with `podman` or `docker` using `--network=none`, `--pull=never`, `--read-only`, and `--cap-drop=ALL` against a preloaded `python:3.14-slim` image.
   - `proofrig eval --grader-mode sandbox` resolves and pins the image digest before execution; `proofrig grade` and `serve` run the preloaded tag with `--pull=never` without inspecting its digest. Fail closed if the container runtime or preloaded image is unavailable, and never fall back silently to host execution.
   - Inside the container, the submission shares a Python interpreter with the grader. The sandbox protects the host, not verdict integrity or withheld checks against a hostile submission.
   - `proofrig eval --agent-cmd` runs the agent as a host subprocess (recording `--coding-network-policy` without enforcing it), and `proofrig eval --grader-mode local` runs submissions on the host.
2. **Grader API and web proxy boundary (`engine/api.py`, `apps/web/src/server/grade-submission.ts`):**
   - Bind the local Grader API to `127.0.0.1:8787` by default.
   - Validate scenario slugs and submission payloads at the boundary before invoking the grader or serving `/api/starter/<slug>`.
   - Keep `proofrig-pack/v1` withheld checks separate from exported starter repositories (`starter.py`) to prevent benchmark leakage.
3. **Provenance and supply chain:**
   - Authenticate `PR-03` inode provenance across restarts and keep `docs/venture/experiments/ledger.tsv` append-only.
   - Run `gitleaks`, `vulture`, `deptry`, `pip-audit`, `knip`, `pnpm audit --prod --audit-level=high`, bundle-size ceilings, strict `ruff`, `ty`, `oxlint`, and `tsc` in CI. (`pip-audit` and `pnpm audit` reflect live advisory databases.)

## Out of scope

- Multi-tenant public internet hosting of the local Grader HTTP API without an external authentication layer and hardened microVM isolation.
- A compromised local OS user account with direct access to the container runtime socket or repository checkout.
- Cryptographic protection against an attacker who already controls the host kernel.

## Reporting

Report security issues privately to the repository owner without attaching real credentials or private submission bundles.
