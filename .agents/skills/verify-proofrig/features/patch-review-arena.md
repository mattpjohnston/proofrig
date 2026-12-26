# Patch review arena and recorded replay

The ProofRig browser arena lets a user inspect a production incident brief (`PR-01`, `PR-02`, or `PR-03`), investigate clues and diff evidence, pick or customize a test plan and threshold, run a recorded replay to see which faulty versions slip through or which safe fixes are blocked, and reopen or share verdicts via URL parameters.

## Sub-features

- `arena-brief-evidence` renders the opening incident exhibit, investigates recorded clues, and flags a patch line.
- `arena-replay-verdict` runs a failing plan that exposes a missed defect (`7 / 8`) and then a passing plan (`8 / 8` defects caught, `2 / 2` safe fixes accepted) that survives reload.
- `arena-invalid-link` rejects malformed verdict query parameters with an alert and disables replay until a valid plan is chosen.
- `arena-full-playwright-suite` executes 14 of the 15 specs in `apps/web/test/e2e/review.spec.ts` against the live web preview (covering `PR-01..03`, custom plans, tight time limits, phone `360x800` layout, keyboard focus, and no-JavaScript progressive links).

## How to get to it (user POV)

- Open `/` in a browser (defaults to `PR-01`, or switch cases with the `Case` dropdown).
- Click `Investigate the retry` (or `Investigate the wait` / `Investigate the copies`), inspect clues, and click `Choose a test plan`.
- Select a radio plan or open `Customise checks and time limit`, then click `Run recorded replay`.
- Share or reload the resulting verdict URL (`/?scenario=...&step=verdict&checks=...&limit=...`).

## Driving it with verify-proofrig

Preconditions:

- `VERIFY=.agents/skills/verify-proofrig/scripts/verify-proofrig` and `RUN_DIR` point to a launched verification run with a fresh web build.
- `"$VERIFY" doctor --run-dir "$RUN_DIR"` reports `"ok": true`.

- **Drive the PR-01 brief, evidence flags, failing replay, passing replay, and reload persistence.** Run `"$VERIFY" browser --run-dir "$RUN_DIR" --path "/?scenario=PR-01&view=arena" --step "assert-text:Would you ship this patch?" --step 'assert-text:$99.98' --step "aria:patch-review/pr01-brief.aria.txt" --step "shot:patch-review/pr01-brief.png" --step "click-link:Investigate the retry" --step "click-button:Flag line" --step "assert-text:Flagged" --step "click-text:The timeout never cancelled the charge" --step "assert-text:amount_cents=4999" --step "click-link:Choose a test plan" --step "check-radio:Check each receipt" --step "click-button:Run recorded replay" --step "assert-text:What got through" --step "assert-text:unfinished payments" --step "assert-exact-text:7 / 8" --step "assert-exact-text:2 / 2" --step "aria:patch-review/pr01-fail-verdict.aria.txt" --step "shot:patch-review/pr01-fail-verdict.png" --step "click-link:Try again" --step "check-radio:Trace payments across restarts" --step "click-button:Run recorded replay" --step "assert-text:Review complete" --step "assert-exact-text:8 / 8" --step "assert-exact-text:2 / 2" --step "reload" --step "assert-exact-text:8 / 8" --step "assert-exact-text:2 / 2" --step "aria:patch-review/pr01-pass-verdict.aria.txt" --step "shot:patch-review/pr01-pass-verdict.png" --evidence patch-review/pr01-journey.json`. Zero page errors occur, the failing plan reports `7 / 8` and `unfinished payments`, the passing plan reports `Review complete` with `8 / 8` and `2 / 2` before and after reload, and ARIA plus PNG proof is saved at brief, failing verdict, and passing verdict.
- **Verify malformed verdict links fail closed.** Run `"$VERIFY" browser --run-dir "$RUN_DIR" --path "/?scenario=PR-03&step=verdict&limit=16000&checks=integrity_ok" --step "assert-text:Invalid test plan" --step "assert-not-text:Safe fixes accepted" --step "aria:patch-review/invalid-verdict.aria.txt" --evidence patch-review/invalid-verdict.json`. The page displays the invalid plan alert and hides verdict scores.
- **Run the existing Playwright E2E suite against the launched web preview.** Run `"$VERIFY" pw --run-dir "$RUN_DIR" --workers 1 --expect-passed 14 --evidence patch-review/playwright-suite.json`. All 14 selected specs in `apps/web/test/e2e/review.spec.ts` pass with zero unexpected, flaky, or skipped results.

## Gotchas

- `apps/web/test/e2e/review.spec.ts` includes one spec (`a grade stays current when returning to the submitted draft`) that intercepts `**/_serverFn/**` with a mocked grade response. Live unmocked container grading is covered in [Browser BYOP challenge and live container grading](./browser-byop-grading.md).
- Production Cloudflare Workers deployment (`cf deploy` / `wrangler deploy`) is not covered by local verification.
