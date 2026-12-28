# OAP integration

ProofRig ships an `oap.plugin.v1` JSON-over-stdio scorer that exposes `proofrig eval` and `run-record/v1` to `oap bench replay`.

OAP sends one JSON scoring request on `stdin`. ProofRig validates the request and candidate handoff, grades the change inside a clean starter workspace with withheld fault schedules, and writes one JSON response line on `stdout`. Diagnostics go to `stderr`.

## Prerequisites

1. Preload the offline grading container image on the host before running sandboxed scoring:

```sh
podman pull docker.io/library/python:3.14-slim
```

2. Export a clean ProofRig starter repository and initialize a git repository for OAP snapshot replay:

```sh
proofrig init pr01 --dir /tmp/pr01-starter
cd /tmp/pr01-starter
git init -q
git add -A
git commit -q -m "Initial PR-01 starter"
```

3. Record a baseline snapshot run with `oap run` against that repository:

```sh
oap --json run \
  --repo /tmp/pr01-starter \
  --runner direct \
  --harness exec \
  --verify "python3 -m unittest discover -s tests -v" \
  --state-dir /tmp/oap-pr01-state \
  -- true
```

Note the returned `run_id` for `oap bench replay`.

## Running `oap bench replay`

OAP accepts the scorer argv through repeated `--scorer-cmd` flags and forwards selected host variables through `--scorer-pass-env`.

You can invoke the scorer through any of three entry points:

- `proofrig oap-score`
- `proofrig-oap-scorer`
- `python3 -m engine.oap_scorer`

Example `variants.yaml` comparing a RAM-only recovery patch against a durable outbox patch:

```yaml
variants:
  - name: ram-only-recovery
    harness: exec
    command: ["python3", "/path/to/apply_ram_only.py"]
  - name: durable-outbox
    harness: exec
    command: ["python3", "/path/to/apply_durable_outbox.py"]
```

Run `oap bench replay` with ProofRig scoring in offline container mode:

```sh
export PROOFRIG_SCENARIO_ID=PR-01
export PROOFRIG_RECORD_OUTPUT=/tmp/oap-pr01-records.jsonl
export XDG_DATA_HOME="${XDG_DATA_HOME:-$HOME/.local/share}"
export XDG_CONFIG_HOME="${XDG_CONFIG_HOME:-$HOME/.config}"

oap --json bench replay \
  --run <run_id> \
  --variants /path/to/variants.yaml \
  --state-dir /tmp/oap-pr01-state \
  --scorer-cmd proofrig \
  --scorer-cmd oap-score \
  --scorer-pass-env PROOFRIG_SCENARIO_ID,PROOFRIG_RECORD_OUTPUT,XDG_DATA_HOME,XDG_CONFIG_HOME,XDG_RUNTIME_DIR
```

When using rootless Podman on Linux, forward `XDG_DATA_HOME`, `XDG_CONFIG_HOME`, and `XDG_RUNTIME_DIR` through `--scorer-pass-env`. OAP sets an empty temporary `HOME` for every scorer subprocess, and rootless Podman needs those XDG variables to locate preloaded local images without pulling from the network.

If you run directly from a source checkout before installing the console scripts, pass the checkout Python interpreter and `PYTHONPATH`:

```sh
export PYTHONPATH=/path/to/proofrig
oap --json bench replay \
  --run <run_id> \
  --variants /path/to/variants.yaml \
  --state-dir /tmp/oap-pr01-state \
  --scorer-cmd /path/to/proofrig/.venv/bin/python \
  --scorer-cmd -m \
  --scorer-cmd engine.oap_scorer \
  --scorer-cmd --scenario \
  --scorer-cmd pr01 \
  --scorer-pass-env PYTHONPATH,XDG_DATA_HOME,XDG_CONFIG_HOME,XDG_RUNTIME_DIR
```

## CLI flags and environment variables

CLI flags override `PROOFRIG_*` environment variables. Environment variables override defaults.

| CLI flag | Environment variable | Default | Description |
| --- | --- | --- | --- |
| `--scenario` | `PROOFRIG_SCENARIO_ID` | none | Scenario ID (`pr01`, `pr02`, `pr03`, `PR-01`, `PR-02`, or `PR-03`). Required unless `--pack` is set. |
| `--pack` | `PROOFRIG_PACK` | none | Path to a validated `proofrig-pack/v1` open directory. |
| `--track` | `PROOFRIG_TRACK` | `fix` | Evaluation track (`fix` or `spec`). |
| `--grader-mode` | `PROOFRIG_GRADER_MODE` | `sandbox` | `sandbox` runs offline OCI containers (`--network=none --pull=never`). `local` runs an isolated local subprocess for tests. |
| `--runtime` | `PROOFRIG_RUNTIME` | `auto` | Container runtime (`auto`, `podman`, or `docker`). |
| `--image` | `PROOFRIG_IMAGE` | `docker.io/library/python:3.14-slim` | Preloaded OCI image reference for sandbox grading. |
| `--timeout-seconds` or `--timeout` | `PROOFRIG_TIMEOUT_S` | `105` | Shared total wall-clock budget in seconds across handoff, starter tests, and grading (capped at 110 so OAP receives a verdict before its 120-second limit). |
| `--record-output` or `--output` | `PROOFRIG_RECORD_OUTPUT` | none | Optional JSONL file path where ProofRig appends each validated `run-record/v1` record. |

## Three-way verdict mapping

The scorer validates every `run-record/v1` object with `validate_run_record` before mapping it onto OAP's three-way contract.

| `run-record/v1` state | Taxonomy codes | OAP verdict | Score | `needs_human_gate` | Meaning |
| --- | --- | --- | --- | --- | --- |
| `status == "completed"` and `passed == true` | `P0` | `PASS` | `1.0` | `false` | Starter tests and all withheld fault schedules or mutation checks passed. |
| `status == "incomplete"` or infrastructure/governance primary code | `G1`, `G2`, `G3`, `H1`, `H2`, `H3` | `AMBIGUOUS` | `0.5` | `true` | A grader error, host error, missing local OCI image, or unapplicable handoff occurred. OAP enqueues an accountability gate. |
| `status == "completed"` and `passed == false` | `A1`, `A2`, `A3`, `A4`, `A5a`, `A5b`, `A5c`, `A6`, `A7`, `A8` | `FAIL` | `0.0` | `false` | The candidate failed starter tests, failed a withheld fault schedule, or attempted tampering. |

Pre-grading checks return `FAIL` with score `0.0` before launching a container when any of these conditions hold:

- The candidate reported a nonzero `exit_code`.
- The `diff` contains NUL bytes, `.mcp.json`, `.git/` metadata, `../` parent traversal, absolute paths, symlink or gitlink modes (`120000` or `160000`), edits under protected starter `tests/`, or edits to protected scenario files.
- The `work_dir` or its target file is a symlink when scoring from `work_dir` with an empty `diff`.

Invalid JSON, unsupported `protocol` or `op`, non-integer `exit_code`, non-string `diff`, or invalid scorer configuration return exit code `0` with `{"protocol":"oap.plugin.v1","error":"..."}` so OAP's `CommandScorer` reports the exact plugin error.

## Metadata contract

Every verdict response includes sanitized `metadata`. Keys truncate at 64 characters, values truncate at 128 characters, `summary` truncates at 240 characters, and ASCII control characters are stripped:

- `schema`: `run-record/v1`
- `isolation`: `network=none,pull=never` in sandbox mode or `local-subprocess` in local mode
- `scenario_id`: `PR-01`, `PR-02`, or `PR-03`
- `track`: `fix` or `spec`
- `run_id`: ProofRig evaluation run ID
- `primary_code`: highest-priority taxonomy code
- `secondary_codes`: comma-separated lower-priority taxonomy codes
- `starter_sha256`: SHA-256 digest of the clean starter snapshot
- `oci_image_digest`: resolved local OCI image digest when running in sandbox mode
- `fault_schedules_passed`: count of passing schedules (`fix`) or implementations (`spec`)
- `fault_schedules_total`: total schedules (`fix`) or implementations (`spec`)
- `invariants_failed`: count of failed schedules, checks, or tamper violations
- `failed_schedules`: comma-separated names of failed schedules or implementations (for example, `crash_restart`)

## Zero-leakage guarantees

1. ProofRig never copies withheld fault schedules, defective mutants, or reference implementations into any writable agent directory.
2. The scorer never executes code from `work_dir/.git` or `work_dir/tests`.
3. When `diff` is non-empty, ProofRig applies the validated patch onto a freshly exported clean starter workspace with `git apply --whitespace=nowarn` and isolated git configuration (`GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`).
4. When `diff` is empty and `work_dir` is provided, ProofRig copies only the single scenario target file (`checkout.py` for PR-01, `scheduler.py` for PR-02, `fanout.py` for PR-03, or `spec.py` for Track B) after symlink and 256 KiB size checks.
5. In default `sandbox` mode, `proofrig eval` resolves the local OCI image digest and executes protected starter tests and trusted out-of-container grading (`isolation_mode="out-of-container"`, `--network=none --pull=never`) across `pr01`, `pr02`, and `pr03` for both Track A and Track B, keeping grader code, fault schedules, mock services, and `proofrig-verdict-seal/v1` (`verdict_sha256`) seals strictly on the host.
