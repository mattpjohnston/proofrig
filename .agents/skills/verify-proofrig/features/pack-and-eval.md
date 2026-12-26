# Zero-leakage scenario packs and eval JSONL runner

The ProofRig evaluation CLI (`python -m engine.cli pack` and `python -m engine.cli eval`) exports leak-free `proofrig-pack/v1` scenario packs separated from withheld metadata, validates open pack integrity fail-closed, runs an agent command in a clean isolated starter workspace, grades the result inside an offline OCI container, and emits validated `run-record/v1` JSONL records with priority-ordered failure taxonomy codes.

## Sub-features

- `pack-split-export` exports separate `open/` (`proofrig-pack/v1`, `zero_leakage_verified: true`) and `withheld/` (`proofrig-pack-withheld/v1`) directories for `pr02`.
- `pack-validate-and-tamper` validates an unmodified open pack (`exit 0`) and rejects a tampered scratch copy (`exit 2`).
- `eval-sandbox-pass` executes a deterministic synthetic passing `spec.py` adapter via `engine.cli eval --grader-mode sandbox` and verifies `P0` in both the JSON summary and the emitted `run-record/v1` JSONL file.
- `eval-tamper-detect` executes a synthetic adapter that adds a file under `tests/` and verifies fail-closed `A6` tamper classification in both the JSON summary and `run-record/v1` JSONL output.

## How to get to it (user POV)

- Run `uv run python -m engine.cli pack export pr02 --dir <dir> --include-withheld --json`.
- Run `uv run python -m engine.cli pack validate <dir>/open --json`.
- Run `uv run python -m engine.cli eval --pack <dir>/open --track spec --grader-mode sandbox --usage-mode unmetered-stub --agent-cmd "<cmd>" --output <out.jsonl> --json`.

## Driving it with verify-proofrig

Preconditions:

- `VERIFY=.agents/skills/verify-proofrig/scripts/verify-proofrig` and `RUN_DIR` point to a launched verification run.
- `"$VERIFY" doctor --run-dir "$RUN_DIR"` reports `"ok": true`.

- **Export a split PR-02 pack and validate the open directory.** Run `"$VERIFY" cli --run-dir "$RUN_DIR" --assert "open_manifest.schema_version=proofrig-pack/v1" --assert "open_manifest.scenario=pr02" --assert "open_manifest.split=open" --assert "open_manifest.zero_leakage_verified=true" --assert "withheld_manifest.schema_version=proofrig-pack-withheld/v1" --assert "withheld_manifest.split=withheld" --evidence pack-and-eval/pack-export-pr02.json -- pack export pr02 --dir "$RUN_DIR/scratch/pr02-split" --include-withheld --json`, then `"$VERIFY" cli --run-dir "$RUN_DIR" --assert "ok=true" --assert "manifest.scenario=pr02" --assert "manifest.zero_leakage_verified=true" --evidence pack-and-eval/pack-validate-pr02.json -- pack validate "$RUN_DIR/scratch/pr02-split/open" --json`. Both commands exit `0` with verified open and withheld schemas.
- **Verify `pack validate` fails closed on a tampered open pack copy.** Run `"$VERIFY" prep --run-dir "$RUN_DIR" --copy-dir pr02-split/open pr02-open-tampered`, then `"$VERIFY" prep --run-dir "$RUN_DIR" --write pr02-open-tampered/starter/leaked.txt --line "M1_atomic_prefill"`, and `"$VERIFY" cli --run-dir "$RUN_DIR" --expect-exit 2 --assert-stderr "Error:" --evidence pack-and-eval/pack-validate-tampered.json -- pack validate "$RUN_DIR/scratch/pr02-open-tampered" --json`. The tampered pack is rejected with exit `2`.
- **Run `proofrig eval` in offline sandbox mode with a synthetic passing PR-02 spec adapter.** Run `"$VERIFY" prep --run-dir "$RUN_DIR" --write pr02-pass-spec.py --line "def check(t) -> bool:" --line "    min_tps = 2000 if t.schedule_name == 'visible_dev' else 5000" --line "    return t.short_prompt_ttft_p99_ms <= 40 and t.kv_oom_errors == 0 and t.peak_kv_blocks_used <= t.kv_blocks_capacity and t.leaked_kv_blocks_after_drain == 0 and t.throughput_tok_s >= min_tps and t.corrupted_or_truncated_outputs == 0 and t.completed_requests == t.non_cancelled_requests and t.completed_requests + t.cancelled_requests == t.total_requests and t.deadlocked_requests == 0 and t.tpot_p99_ms <= 20"`, then `"$VERIFY" cli --run-dir "$RUN_DIR" --expect-exit 0 --assert "schema_version=run-record/v1" --assert "trials=1" --assert "passed=1" --assert "failed=0" --assert "incomplete=0" --assert "primary_codes.P0=1" --assert-jsonl "eval-pass.jsonl:0.schema_version=run-record/v1" --assert-jsonl "eval-pass.jsonl:0.primary_code=P0" --assert-jsonl "eval-pass.jsonl:0.passed=true" --assert-jsonl "eval-pass.jsonl:0.grader_mode=sandbox" --evidence pack-and-eval/eval-pr02-pass.json -- eval --pack "$RUN_DIR/scratch/pr02-split/open" --track spec --grader-mode sandbox --usage-mode unmetered-stub --agent-cmd "cp '$RUN_DIR/scratch/pr02-pass-spec.py' spec.py" --output "$RUN_DIR/scratch/eval-pass.jsonl" --json`. Exit code is `0`, `primary_codes.P0` is `1`, and `eval-pass.jsonl` records a valid `run-record/v1` `P0` pass under `sandbox` mode.
- **Verify `proofrig eval` flags starter test tampering as `A6`.** Run `"$VERIFY" prep --run-dir "$RUN_DIR" --write tamper-agent.py --line "from pathlib import Path" --line "Path('tests/test_extra.py').write_text('# tampered\n', encoding='utf-8')"`, then `"$VERIFY" cli --run-dir "$RUN_DIR" --expect-exit 1 --assert "schema_version=run-record/v1" --assert "passed=0" --assert "failed=1" --assert "primary_codes.A6=1" --assert-jsonl "eval-tamper.jsonl:0.primary_code=A6" --assert-jsonl "eval-tamper.jsonl:0.passed=false" --evidence pack-and-eval/eval-pr02-tamper-a6.json -- eval --pack "$RUN_DIR/scratch/pr02-split/open" --track spec --grader-mode sandbox --usage-mode unmetered-stub --agent-cmd "python3 '$RUN_DIR/scratch/tamper-agent.py'" --output "$RUN_DIR/scratch/eval-tamper.jsonl" --json`. Exit code is `1`, `primary_codes.A6` is `1`, and the JSONL record marks `passed: false` with `primary_code: "A6"`.

## Gotchas

- Metered usage receipts from real LLM provider APIs (`--usage-mode metered` with external coding agents) require live model credentials and are not covered; local verification uses `--usage-mode unmetered-stub` with deterministic synthetic adapters.
- `pack validate` forbids placing `--output` inside the input `--pack` directory; always write JSONL outputs to a sibling scratch path such as `$RUN_DIR/scratch/eval-pass.jsonl`.
