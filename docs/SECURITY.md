# Security and threat model

ProofRig executes candidate code inside a local offline OCI container sandbox (`engine/sandbox/`), except when a caller selects host execution in `proofrig eval` (`--grader-mode local` or an unenforced coding network policy). It also ships an allowlisted coding-phase egress proxy and OCI coding sandbox (`engine/coding_sandbox.py`), metered coding-agent adapters (`engine/agent_adapters.py`), an `oap.plugin.v1` stdio scorer (`engine/oap_scorer.py`), a local Litestar and Uvicorn Grader HTTP API (`engine/api.py`), and a TanStack Start web app (`apps/web/`).

## In-scope threats and boundaries

1. **Candidate grading isolation (`engine/sandbox/` and `packaging/grader.Containerfile`).**
   - Run untrusted candidate fixes and specs with `podman` or `docker` using `--network=none`, `--pull=never`, `--read-only`, `--cap-drop=ALL`, `no-new-privileges:true`, and `--user 65534:65534` against a preloaded `python:3.14-slim` image or the non-root `proofrig-grader` image (`packaging/grader.Containerfile`, UID 10001).
   - `proofrig eval --grader-mode sandbox` resolves and pins the immutable OCI image digest before execution. `proofrig grade` and `proofrig serve` run the configured preloaded image reference with `--pull=never` without inspecting its digest. Fail closed if the container runtime or preloaded image is unavailable, and never fall back silently to host execution.
   - Inside the grading container, the submission shares a Python interpreter with the grader. This sandbox protects the host OS and network, not verdict integrity or withheld checks against a hostile submission. A trusted out-of-container verifier is not built yet and remains required before certified benchmarks or commercial lab delivery.
   - `proofrig eval --grader-mode local` runs submissions in host Python subprocesses for offline stub tests only.
2. **Coding-phase network egress and budget enforcement (`engine/coding_sandbox.py` and `engine/agent_adapters.py`).**
   - `proofrig eval` supports enforced coding network policies `api-allowlist-oci` and `api-allowlist-proxy`. `ApiEgressProxy` rejects non-allowlisted hosts, ports, schemes, path traversals, and private, link-local, CGNAT, or loopback IPs (unless `--allow-loopback-egress-for-tests` is passed for mock tests), logging every blocked attempt in `egress_blocked_count`.
   - Under `api-allowlist-oci`, the coding container runs with `--network=none` and `--pull=never` and reaches the host proxy only through a Unix domain socket mounted `:ro,z`. On SELinux-enforcing hosts, ProofRig launches the host proxy under `runcon -t spc_t` while keeping the coding container confined in `container_t`.
   - When `--coding-network-policy` is left at `unspecified`, `proofrig eval --agent-cmd` runs the agent as a host subprocess without network egress filtering.
   - `engine/agent_adapters.py` enforces pre-call turn, wall-clock, per-run USD, aggregate USD, and aggregate billed-GBP cutoffs via `Decimal`-based `BudgetLedger`, scrubs sensitive headers and environment secrets, and writes SHA-256-verified per-turn JSONL transcripts via `TranscriptWriter`.
3. **OAP scorer handoff validation (`engine/oap_scorer.py`).**
   - `proofrig oap-score` and `proofrig-oap-scorer` reject candidate diffs before launching a container if the candidate exited nonzero or the diff contains NUL bytes, `.mcp.json`, `.git/` metadata, `../` traversal, absolute paths, symlink or gitlink modes (`120000` or `160000`), edits under protected starter `tests/`, or edits to protected scenario files.
   - When scoring from `work_dir` with an empty diff, the scorer copies only the single scenario target file after symlink (`O_NOFOLLOW`) and 256 KiB size checks.
4. **Grader API, web proxy, and public release boundary (`engine/api.py`, `apps/web/src/server/grade-submission.ts`, `engine/pack.py`, `engine/public_release.py`).**
   - Bind the local Grader API to `127.0.0.1:8787` by default.
   - Validate scenario slugs and submission payloads at the boundary before invoking the grader or serving `/api/starter/<slug>`.
   - Keep `proofrig-pack/v1` withheld checks separate from exported starter repositories (`starter.py`), and validate zero-leakage public open repository exports with `verify_public_release_tree()` (`engine/public_release.py`), checking for forbidden paths, leaked tokens, private remotes, multi-commit history, and embedded secrets.
5. **Provenance, packaging, and supply chain.**
   - Authenticate `PR-03` inode provenance across restarts, record `PR-01` client HTTP timeouts past 4.0 seconds as synthetic HTTP 504, and keep `docs/venture/experiments/ledger.tsv` append-only.
   - Build reproducible `uv_build` wheels and sdists via `scripts/build-release` with `SOURCE_DATE_EPOCH`, `SHA256SUMS.txt`, and `release-manifest.json`, verify `packaging/grader.Containerfile` via `scripts/build-grader-image`, and check Cloudflare Workers Build Output v1 parity via credential-free `scripts/check-web-deploy`.
   - Run `gitleaks`, `vulture`, `deptry`, `pip-audit`, `knip`, `pnpm audit --prod --audit-level=high`, bundle-size ceilings, strict `ruff`, `ty`, `oxlint`, and `tsc` in CI. Both `pip-audit` and `pnpm audit` reflect live advisory databases.

## Out of scope

- Multi-tenant public internet hosting of the local Grader HTTP API without an external authentication layer and hardened microVM isolation.
- A compromised local OS user account with direct access to the container runtime socket or repository checkout.
- Cryptographic protection against an attacker who already controls the host kernel.

## Reporting

Report security issues privately to the repository owner without attaching real credentials or private submission bundles.
