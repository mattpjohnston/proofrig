# ProofRig Web (`apps/web`)

TanStack Start (React) + Cloudflare Workers frontend for the ProofRig interactive arena, deterministic replay charts, and offline BYOP authoring pack plus static signal preview.

## Scripts

```sh
pnpm dev          # local Vite + Cloudflare Workers dev server on port 4173
pnpm fmt:check    # oxfmt formatting check
pnpm lint         # type-aware oxlint with warnings denied
pnpm typecheck    # strict tsc --noEmit (extends ../../tsconfig.strict.json)
pnpm test         # Vitest black-box suite (grading parity, validation, submission, tar extraction)
pnpm build        # production Workers build (no deployment)
pnpm preview      # local preview of the built Worker
```

## Notes

- Zero client-side API keys are collected or stored.
- `PR-01` recorded values match `python3 -m engine.pr01_checkout.grader`.
- `PR-02` and `PR-03` use JSON-compatible preview fixtures in `src/data/scenarios.ts`.
- The offline `.tar` authoring pack includes only `README.md`, `spec.py`, `pr_buggy.diff`, and `public_probes.json` (zero hidden mutant classifications).
- The BYOP preview checks text for invariant patterns and compares them with recorded results. It does not execute submitted code.
- `cloudflare.config.ts` configures `@cloudflare/vite-plugin` 2.x for local dev and build; `wrangler.jsonc` is kept alongside it with matching compatibility settings.
- Do not deploy (`wrangler deploy` / `cf deploy`) without explicit approval.
