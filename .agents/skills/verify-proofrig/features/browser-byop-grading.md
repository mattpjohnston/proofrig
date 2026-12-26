# Browser BYOP challenge and live container grading

The browser BYOP view (`/?scenario=PR-01&view=byop`) connects through the web Worker server functions and starter proxy route to the local Grader HTTP API, letting a user verify grader health, download a clean starter `.tar.gz` archive, submit Python `spec.py` checks or service fixes into a network-disabled OCI container, and see live pass, fail, validation, and stale-draft states.

## Sub-features

- `byop-starter-proxy` serves deterministic, leak-free starter `.tar.gz` archives at `GET /api/starter/<slug>` and returns HTTP `404` for unknown slugs.
- `byop-live-status` displays `ONLINE` with the detected OCI runtime and `python:3.14-slim` image when the local Grader API is running on `127.0.0.1:8787`.
- `byop-browser-download` triggers a browser download of `proofrig-pr01-starter.tar.gz` containing runnable starter files.
- `byop-live-container-grade` executes both the failing starter `spec.py` (`FAIL`, missing `M5_ram_recon_lost_on_crash`) and the loaded passing `spec.py` (`PASS`, `8/8` defects caught, `2/2` valid accepted) in real offline containers without mocks.
- `byop-stale-and-validation` flags edited drafts with `STALE DRAFT` after grading and rejects submissions under 20 non-whitespace characters with an inline validation message.

## How to get to it (user POV)

- Click `Try your own code` from the test plan or verdict view, or open `/?scenario=PR-01&view=byop`.
- Click `Starter project (.tar.gz)` or request `/api/starter/pr01` directly (works with or without JavaScript).
- Click `Run local grader`, `Load passing example`, or switch between `Checks (spec.py)` and `Service fix (checkout.py)`.

## Driving it with verify-proofrig

Preconditions:

- `VERIFY=.agents/skills/verify-proofrig/scripts/verify-proofrig` and `RUN_DIR` point to a launched verification run with the Grader API on `127.0.0.1:8787`.
- `"$VERIFY" doctor --run-dir "$RUN_DIR"` reports `"ok": true`.

- **Verify progressive web starter proxy and zero mutant leakage.** Run `"$VERIFY" api --run-dir "$RUN_DIR" --target web GET /api/starter/pr01 --expect-status 200 --assert-gzip-member "proofrig-pr01-starter/checkout.py" --assert-gzip-member "proofrig-pr01-starter/tests/test_checkout.py" --assert-tar-no-token "M5_ram_recon_lost_on_crash" --assert-tar-no-token "V1_outbox" --save-body "web-pr01-starter.tar.gz" --evidence browser-byop/web-starter-pr01.json`, then confirm unknown slugs fail closed with `"$VERIFY" api --run-dir "$RUN_DIR" --target web GET /api/starter/unknown --expect-status 404 --assert-text "Unknown scenario" --evidence browser-byop/web-starter-404.json`. The archive is valid gzip with starter source and tests and zero leaked mutant names, and unknown slugs return HTTP `404`.
- **Drive online status, browser starter download, failing starter spec, passing spec, and stale-draft badge against real offline containers.** Run `"$VERIFY" browser --run-dir "$RUN_DIR" --path "/?scenario=PR-01&view=byop" --step "assert-exact-text:ONLINE" --step "assert-text:python:3.14-slim" --step "aria:browser-byop/byop-online.aria.txt" --step "shot:browser-byop/byop-online.png" --step "download-link:Starter project (.tar.gz)" --step "click-button:Run local grader" --step "assert-status:FAIL" --step "assert-text:M5_ram_recon_lost_on_crash" --step "aria:browser-byop/byop-starter-fail.aria.txt" --step "shot:browser-byop/byop-starter-fail.png" --step "click-button:Load passing example" --step "click-button:Run local grader" --step "assert-status:PASS" --step "assert-status:8/8" --step "assert-status:2/2" --step "assert-text:Every defective mutant was rejected" --step "aria:browser-byop/byop-passing-spec.aria.txt" --step "shot:browser-byop/byop-passing-spec.png" --step "fill-label:Submission label=pr01-complete-spec-edited" --step "assert-status:STALE DRAFT" --assert-download-member "proofrig-pr01-starter/checkout.py" --assert-download-member "proofrig-pr01-starter/tests/test_checkout.py" --evidence browser-byop/byop-live-grading.json`. The live browser reports `ONLINE`, downloads a valid `proofrig-pr01-starter.tar.gz`, grades the starter spec as `FAIL` catching the `M5_ram_recon_lost_on_crash` miss, grades the passing example as `PASS` (`8/8` defects caught, `2/2` valid accepted), displays `STALE DRAFT` on edit, and saves ARIA and PNG proof at each state.
- **Verify client-side validation rejects too-short drafts.** Run `"$VERIFY" browser --run-dir "$RUN_DIR" --path "/?scenario=PR-01&view=byop" --step "fill-label:Python checks (spec.py)=draft" --step "click-button:Run local grader" --step "assert-text:Enter at least 20 non-whitespace characters" --step "aria:browser-byop/byop-validation.aria.txt" --evidence browser-byop/byop-validation.json`. Submitting a short draft shows the field validation error without crashing the page.

## Gotchas

- **Product defect in `PROOFRIG_GRADER_URL` forwarding:** `README.md` and `apps/web/README.md` document overriding the local grader origin via `PROOFRIG_GRADER_URL` in the server environment, but `apps/web/cloudflare.config.ts` declares no `PROOFRIG_GRADER_URL` Worker binding. Under `@cloudflare/vite-plugin` `vite preview`, Miniflare forwards only bindings declared in the Worker config, so `resolveGraderUrl()` in `apps/web/src/server/grade-submission.ts` always falls back to `http://127.0.0.1:8787`. Launching with a non-default `--api-port` leaves `/api/starter/pr01` returning `503` and BYOP status `OFFLINE`.
- External coding agent CLIs shown in the "Work with a coding agent" panel (`claude`, `codex`, `cursor`) require external credentials and accounts and are not covered.
