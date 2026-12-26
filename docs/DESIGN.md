# Design principles

ProofRig serves engineers reading incident replays in the browser (`apps/web/`), running local BYOP and Eval workflows in the terminal (`engine/cli.py`), and consuming JSONL run records (`run-record/v1`).

## Visual and layout rules

- Lead with the incident replay and failing invariant rather than marketing chrome.
- Ship self-hosted Instrument Sans and Paper Mono fonts with their licence files inside `apps/web/` rather than relying on external CDNs or system fonts.
- Use amber and crimson color cues for failures, stalled schedules, missing preconditions, and selected patch lines (amber); keep passing baselines neutral. Pair every color cue with text.
- Align measurements, timings, and chunk counts in monospace columns with explicit units.

## Workflow and CLI rules

- Keep `apps/web/` connected to the real local Grader HTTP API (`PROOFRIG_GRADER_URL`, default `http://127.0.0.1:8787`) and show actionable errors when the API or preloaded OCI image is missing.
- Keep starter downloads (`/api/starter/<slug>` and `proofrig init`) free of solution leakage and runnable offline with standard Python 3 `unittest`.
- Report clear pass, fail, and unavailable states without hiding skipped container checks.

## Unacceptable friction

- Silent fallback from OCI container grading to unisolated host execution.
- Fake progress indicators, invented scores, or mocked grader responses presented as live runs.
- Dropping failing schedule details or ablation results that a user needs to fix a defect.
