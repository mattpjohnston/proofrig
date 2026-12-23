# ProofRig Web (`apps/web`)

Review a proposed patch, inspect the recorded failure, then choose one of three test plans and run the replay. Open **Customise checks and time limit** to change any plan or build your own. You win when your checks catch every faulty version and accept both safe fixes.

The review runs in the browser. A verdict link includes the case, checks and time limit. Flags and Python drafts stay in the current tab until you reload. Only the optional coding challenge needs the local grader.

## Setup

Run these commands in `apps/web` before the first repository check.

```sh
pnpm install --frozen-lockfile
pnpm exec playwright install --only-shell chromium
```

## Scripts

```sh
pnpm dev          # local Vite + Cloudflare Workers dev server on port 4173
pnpm fmt:check    # oxfmt formatting check
pnpm lint         # type-aware oxlint with warnings denied
pnpm typecheck    # strict tsc --noEmit (extends ../../tsconfig.strict.json)
pnpm test         # Vitest black-box suite (grading parity, grader client, fonts, transport safety)
pnpm build        # production Workers build (no deployment)
pnpm test:e2e     # run after pnpm build. Playwright starts the preview on port 4296
pnpm preview      # local preview of the built Worker
```

## Local grader connection

Start the offline container Grader API from the repository root before downloading starter archives or grading submissions from the browser:

```sh
uv run python -m engine.cli serve --host 127.0.0.1 --port 8787
```

Set `PROOFRIG_GRADER_URL` in the server environment to override the default `http://127.0.0.1:8787` origin. Both server functions (`src/server/grade-submission.ts`) and the progressive starter proxy route (`GET /api/starter/:scenario`) read `PROOFRIG_GRADER_URL` on the server so starter downloads work with or without JavaScript.

## Notes

- Zero client-side API keys are collected or stored.
- `PR-01`, `PR-02`, and `PR-03` arena replay values are recorded engine captures from `engine/pr01_checkout/grader.py`, `engine/pr02_llm_batcher/grader.py`, and `engine/pr03_checkpoint_fanout/grader.py`.
- Starter downloads (`GET /api/starter/pr01`, `pr02`, `pr03`) proxy deterministic `.tar.gz` archives generated from each scenario's `starter.py` with zero hidden mutant leakage.
- BYOP submissions execute real Python (`spec.py` or service fixes) inside a network-disabled OCI container (`podman` or `docker`, `python:3.14-slim`) via `engine/api.py` and `engine/sandbox/`.
- Self-hosted `Instrument Sans` (`/fonts/sans.woff2`) and `Paper Mono` (`/fonts/paper.woff2`) ship under `public/fonts/` alongside their SIL Open Font License 1.1 files (`OFL-instrument-sans.txt`, `OFL-paper-mono.txt`). No external font CDNs are used.
- `cloudflare.config.ts` configures `@cloudflare/vite-plugin` 2.x for local dev and build; `wrangler.jsonc` is kept alongside it with matching compatibility settings.
- Do not deploy (`wrangler deploy` / `cf deploy`) without explicit approval.
