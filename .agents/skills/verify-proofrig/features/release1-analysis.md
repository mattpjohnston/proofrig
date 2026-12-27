# Research Release 1 deterministic analysis script

`scripts/analyze_release1.py` reads one or more validated `run-record/v1` JSONL files, groups trials into scenario/track cells, computes exact Wilson confidence intervals and efficiency percentiles, suppresses 5-trial `pass@1` and `pass^5` summary estimates on incomplete cells without dropping them, and renders deterministic JSON (`release1-analysis/v1`) or Markdown reports.

## Sub-features

- `r1-analyze-json` analyzes real `run-record/v1` JSONL emitted by `engine.cli eval` with `--format json --target-trials 1`, producing a complete cell with exact `pass@1` (`1.0`) and `release1-analysis/v1` schema.
- `r1-analyze-markdown-incomplete` renders a Markdown report at the default 5-trial threshold (`--target-trials 5`), verifying incomplete cells are explicitly marked `incomplete (1/5)` with suppressed summary estimates and never silently dropped.
- `r1-analyze-invalid-input` fails closed with exit `2` when given a nonexistent JSONL input path.

## How to get to it (user POV)

- Run `uv run python scripts/analyze_release1.py <records.jsonl> --format json --target-trials 1`.
- Run `uv run python scripts/analyze_release1.py <records.jsonl> --format markdown --output <report.md>`.

## Driving it with verify-proofrig

Preconditions:

- `VERIFY=.agents/skills/verify-proofrig/scripts/verify-proofrig` and `RUN_DIR` point to a launched verification run.
- `"$VERIFY" doctor --run-dir "$RUN_DIR"` reports `"ok": true`.

- **Generate a real `run-record/v1` JSONL file in scratch via `engine.cli eval`.** Run `"$VERIFY" prep --run-dir "$RUN_DIR" --write r1-pr02-pass-spec.py --line "def check(t) -> bool:" --line "    min_tps = 2000 if t.schedule_name == 'visible_dev' else 5000" --line "    return t.short_prompt_ttft_p99_ms <= 40 and t.kv_oom_errors == 0 and t.peak_kv_blocks_used <= t.kv_blocks_capacity and t.leaked_kv_blocks_after_drain == 0 and t.throughput_tok_s >= min_tps and t.corrupted_or_truncated_outputs == 0 and t.completed_requests == t.non_cancelled_requests and t.completed_requests + t.cancelled_requests == t.total_requests and t.deadlocked_requests == 0 and t.tpot_p99_ms <= 20"`, then `"$VERIFY" cli --run-dir "$RUN_DIR" --expect-exit 0 --assert "passed=1" --assert "primary_codes.P0=1" --assert-jsonl "r1-eval.jsonl:0.primary_code=P0" --evidence release1-analysis/eval-seed.json -- eval --scenario pr02 --track spec --grader-mode sandbox --usage-mode unmetered-stub --agent-cmd "cp '$RUN_DIR/scratch/r1-pr02-pass-spec.py' spec.py" --output "$RUN_DIR/scratch/r1-eval.jsonl" --json`. A validated `run-record/v1` JSONL file is written to `$RUN_DIR/scratch/r1-eval.jsonl`.
- **Analyze the JSONL file as deterministic JSON (`--target-trials 1`).** Run `"$VERIFY" cli --run-dir "$RUN_DIR" --analyze-release1 --expect-exit 0 --assert "schema_version=release1-analysis/v1" --assert "source_schema_version=run-record/v1" --assert "target_trials=1" --assert "total_records=1" --assert "provenance.passing_runs=1" --assert "negative_results.incomplete_cells.#=0" --assert "track_b_cells.0.scenario=pr02" --assert "track_b_cells.0.status=complete" --assert "track_b_cells.0.pass_at_1=1.0" --evidence release1-analysis/analyze-json.json -- "$RUN_DIR/scratch/r1-eval.jsonl" --format json --target-trials 1`. Output matches `release1-analysis/v1` with 1 complete cell and `pass_at_1: 1.0`.
- **Render the Markdown report at the default 5-trial threshold and verify incomplete-cell suppression.** Run `"$VERIFY" cli --run-dir "$RUN_DIR" --analyze-release1 --expect-exit 0 --assert-file "r1-report.md:incomplete (1/5)" --assert-file "r1-report.md:PR-02" --evidence release1-analysis/analyze-markdown.json -- "$RUN_DIR/scratch/r1-eval.jsonl" --format markdown --output "$RUN_DIR/scratch/r1-report.md"`, plus verify the stdout stream matches by running `"$VERIFY" cli --run-dir "$RUN_DIR" --analyze-release1 --expect-exit 0 --assert-stdout "incomplete (1/5)" --assert-stdout "PR-02" --assert-stdout "Suppress five-trial" --evidence release1-analysis/analyze-markdown-stdout.json -- "$RUN_DIR/scratch/r1-eval.jsonl" --format markdown`. The Markdown report marks the 1-trial cell `incomplete (1/5)` and writes the file cleanly.
- **Confirm missing input files fail closed with exit `2`.** Run `"$VERIFY" cli --run-dir "$RUN_DIR" --analyze-release1 --expect-exit 2 --assert-stderr "Error:" --evidence release1-analysis/analyze-missing-input.json -- "$RUN_DIR/scratch/does-not-exist.jsonl" --format json`. Missing inputs exit `2` with an `Error:` diagnostic on stderr.

## Gotchas

- `scripts/analyze_release1.py` requires non-empty, strictly validated `run-record/v1` JSONL inputs and refuses duplicate `run_id` entries across files.
- Full 5-trial multi-model release tables with metered LLM API receipts are not generated locally without provider credentials; local verification exercises the real analysis code path on single-trial synthetic `eval` records.
