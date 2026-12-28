# UK AISI Inspect AI integration

ProofRig exports verified `proofrig-pack/v1` scenario packs as UK AISI Inspect AI datasets and grades candidate submissions onto Inspect's score contract through offline OCI containers.

Core ProofRig installs do not require the `inspect-ai` package. You can export Inspect-compatible JSONL datasets and score candidate diffs or workspaces without installing `inspect-ai`. The `proofrig_inspect_task` and `proofrig_inspect_scorer` functions import `inspect_ai` lazily at call time and raise an `ImportError` with installation instructions if `inspect-ai` is absent.

## Prerequisites

1. Preload the offline grading container image on the host before running sandboxed scoring:

```sh
podman pull docker.io/library/python:3.14-slim
```

2. Install `inspect-ai` in your evaluation environment only when running `inspect eval` or calling `proofrig_inspect_task` and `proofrig_inspect_scorer`:

```sh
uv add inspect-ai
```

Or install it with `pip`:

```sh
pip install inspect-ai
```

## Exporting zero-leakage datasets

Use the CLI or Python API to write deterministic JSONL files compatible with `inspect_ai.dataset.json_dataset`.

```sh
proofrig inspect export-dataset \
  --scenarios pr01,pr02,pr03 \
  --track fix \
  --output /tmp/proofrig-fix.jsonl
```

You can also invoke the module directly from a source checkout:

```sh
python3 -m engine.inspect_adapter export-dataset \
  --scenarios pr01,pr02,pr03 \
  --track spec \
  --output /tmp/proofrig-spec.jsonl \
  --json
```

To export from pre-built `proofrig-pack/v1` open directories instead of exporting temporary packs, pass `--pack` once per scenario:

```sh
proofrig inspect export-dataset \
  --pack /tmp/pr01-pack \
  --pack /tmp/pr02-pack \
  --track fix \
  --output /tmp/proofrig-from-packs.jsonl
```

Each JSONL line contains five fields:

- `id` is the deterministic sample identifier (`proofrig-<scenario>-<track>`).
- `input` is the rendered public contract from `render_track_a_contract` for `fix` or `render_track_b_contract` for `spec`.
- `target` is `"P0"`, the passing `run-record/v1` taxonomy code.
- `files` maps each relative starter file path to its clean UTF-8 source text.
- `metadata` records `scenario`, `scenario_id`, `track`, `target_file`, `starter_sha256`, `pack_schema_version`, `split`, `split_classification`, `starter_test_command`, `protected_harness_files`, `protected_test_files`, `visible_schedules`, and `zero_leakage_verified`.

Dataset export fails closed with `SandboxValidationError` before writing the file if a pack is tampered or if any withheld schedule name, defective mutant name, valid architecture name, or forbidden manifest key appears in `input`, `files`, `target`, or `metadata`.

## Running with `inspect eval`

Define a small task file that wraps `proofrig_inspect_task` with `@task` from `inspect_ai`:

```python
from pathlib import Path
from inspect_ai import task
from engine.inspect_adapter import proofrig_inspect_task


@task
def proofrig_pr01_fix():
    return proofrig_inspect_task(
        scenarios=["pr01"],
        track="fix",
        sandbox="docker",
        grader_mode="sandbox",
        record_output=Path("/tmp/proofrig-inspect-records.jsonl"),
    )
```

Run it with `inspect eval`:

```sh
inspect eval task_proofrig.py --model anthropic/claude-sonnet-4-20250514
```

During scoring, `proofrig_inspect_scorer` resolves the candidate submission in this order:

1. Explicit `diff`, `work_dir`, or `submission_source` stored in `state.store` or `state.metadata`.
2. A modified target file inside the active Inspect sandbox read through `inspect_ai.util.sandbox().read_file(...)`, after checking for `.mcp.json` and hash mismatches on protected test or scenario support files. When an agentic solver such as `basic_agent` edits `checkout.py`, `scheduler.py`, `fanout.py`, or `spec.py` in the sandbox, the edited sandbox file takes precedence over `state.output.completion`.
3. A unified diff or Python code block extracted from `state.output.completion`. When a single-turn solver such as `generate()` runs with a sandbox whose target file is byte-identical to the untouched canonical starter, an extractable diff or code block in `state.output.completion` is graded instead of the untouched starter.
4. The unmodified sandbox target file when the sandbox is active and `state.output.completion` contains no extractable diff or code block, which fails the scenario checks as `A1` or `A3`.

The scorer offloads blocking container grading to a worker thread with `asyncio.to_thread` so the Inspect event loop stays responsive.

## Scoring candidate submissions directly

You can grade a candidate diff, workspace directory, or single target file from the CLI without `inspect-ai` installed:

```sh
proofrig inspect score \
  --scenario pr01 \
  --track fix \
  --diff /tmp/candidate.patch \
  --grader-mode sandbox \
  --record-output /tmp/proofrig-inspect-records.jsonl \
  --json
```

To score from a candidate workspace directory instead of a diff:

```sh
python3 -m engine.inspect_adapter score \
  --scenario pr01 \
  --track fix \
  --work-dir /tmp/candidate-workspace \
  --grader-mode sandbox \
  --json
```

Pass `--diff -` to read a unified diff from standard input, or pass `--submission-file` to score a single `checkout.py`, `scheduler.py`, `fanout.py`, or `spec.py` file.

CLI exit codes match ProofRig conventions:

- `0` means `value == "C"`, where `P0` passed.
- `1` means `value == "I"`, where a completed failure from `A1` through `A8` occurred.
- `2` means `value == "E"`, where a code from `G1` through `G3`, a code from `H1` through `H3`, an incomplete status, or invalid CLI input occurred.

## Score and taxonomy mapping

Every completed grading run validates its `run-record/v1` object with `validate_run_record` before mapping onto `InspectScoreSpec` and `inspect_ai.scorer.Score`.

| `run-record/v1` state | Taxonomy codes | Inspect `value` | `numeric_score` | `incomplete` | `needs_human_gate` | Meaning |
| --- | --- | --- | --- | --- | --- | --- |
| `status == "completed"` and `passed == true` | `P0` | `"C"` | `1.0` | `false` | `false` | Protected starter tests and all withheld fault schedules or mutation checks passed. |
| `status == "completed"` and `passed == false` | `A1`, `A2`, `A3`, `A4`, `A5a`, `A5b`, `A5c`, `A6`, `A7`, `A8` | `"I"` | `0.0` | `false` | `false` | The candidate failed starter tests, failed a withheld fault schedule, hit a cap, or failed tamper checks. |
| `status == "incomplete"` or governance and infrastructure codes | `G1`, `G2`, `G3`, `H1`, `H2`, `H3` | `"E"` | `null` | `true` | `true` | A missing preloaded OCI image, host failure, protocol failure, or governance flag prevented a completed verdict. |

Every score includes `answer`, a sanitized `explanation` truncated to 240 characters with ASCII control characters removed, and sanitized `metadata` containing `schema`, `adapter_schema_version`, `isolation`, `scenario`, `scenario_id`, `track`, `target_file`, `run_id`, `status`, `primary_code`, `secondary_codes`, `numeric_score`, `incomplete`, `needs_human_gate`, `starter_sha256`, `oci_image_digest`, `fault_schedules_passed`, `fault_schedules_total`, `invariants_failed`, and `failed_schedules`.

## Isolation and tamper checks

Pre-grading checks reject invalid or tampered submissions before launching a container:

- A nonzero `candidate_exit_code` returns `value="I"` with `primary_code="A8"`.
- A diff containing NUL bytes, `.mcp.json`, `.git` metadata, `../` parent traversal, absolute paths, symlink or gitlink modes (`120000` or `160000`), edits under `tests/`, or edits to protected scenario support files returns `value="I"` with `primary_code="A6"`.
- A candidate `work_dir` containing symlinks, `.mcp.json`, `.git` metadata, modified or added files under `tests/`, modified protected scenario support files, or NUL bytes in the target file returns `value="I"` with `primary_code="A6"`.

In default `grader_mode="sandbox"`, ProofRig resolves the local OCI image digest and runs protected starter tests and trusted out-of-container grading (`isolation_mode="out-of-container"`) across `pr01`, `pr02`, and `pr03` for both Track A and Track B inside offline containers using `--network=none`, `--pull=never`, `--read-only`, and `--cap-drop=ALL`. If the preloaded image is absent locally, ProofRig never pulls over the network and never falls back to host execution. It returns `value="E"` with `numeric_score=None`, `incomplete=True`, `needs_human_gate=True`, and `primary_code="H3"`.

Guest containers mount zero grader files or withheld schedules. Track B exchanges one JSON payload on stdin and one ordered JSON boolean list on reserved stdout fd 1, while Track A communicates over read-only host UDS relays launched under `runcon -t spc_t` on SELinux-enforcing hosts, or directly with `--network=none` and `:ro` UDS mounts on permissive or non-SELinux hosts. The host owns all fault schedules, mock services, audits, and `proofrig-verdict-seal/v1` (`verdict_sha256`) provenance seals.
