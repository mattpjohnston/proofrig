# Harbor integration

ProofRig exports `proofrig-pack/v1` scenarios (`pr01`, `pr02`, and `pr03` on tracks `fix` and `spec`) as Harbor task directories compatible with `harbor run` and Terminal-Bench 2.0. The adapter validates exported tasks against withheld leakage and scores candidate workspaces or diffs through `proofrig eval` and `run-record/v1` inside offline OCI containers.

## Prerequisites

1. Preload the offline Python 3.14 grading image on the host before running sandboxed scoring:

```sh
podman pull docker.io/library/python:3.14-slim
```

2. Confirm that `podman` or `docker` can run local offline containers without network pulls.

## Exported task layout

Exporting a task writes a self-contained Harbor directory with four top-level entries:

```text
harbor-pr01-fix/
├── task.toml
├── instruction.md
├── environment/
│   ├── Dockerfile
│   └── workspace/
└── tests/
    └── test.sh
```

- `task.toml` holds Harbor v1 metadata (`version = "1.0"`), scenario and track fields, agent and verifier timeouts, CPU and memory limits, the pinned Python 3.14 base image, and SHA-256 digests (`starter_sha256`, `instruction_sha256`, and `verifier_script_sha256`).
- `instruction.md` combines the public Track A or Track B contract with the starter repository README and workspace path rules. It excludes all withheld schedules, mutant names, and internal grader paths.
- `environment/Dockerfile` builds a non-root Python 3.14 image (`USER proofrig`, UID 10001) that copies only `environment/workspace/` into `/workspace/`. It keeps `/logs/verifier` owned by `root:root` (`0755`) so the non-root agent cannot pre-plant reward files.
- `environment/workspace/` holds the verified zero-leakage starter repository stripped of `.git`, bytecode, symlinks, and withheld files.
- `tests/test.sh` has mode `0755`. It deletes any stale reward files at startup, grades `/workspace`, and writes `/logs/verifier/reward.txt`, numeric `/logs/verifier/reward.json`, and structured `/logs/verifier/proofrig-result.json`.

## Exporting and validating a task

Export a Harbor task directory from a scenario ID or from an existing `proofrig-pack/v1` open pack through `proofrig harbor` or `python3 -m engine.harbor_adapter`:

```sh
proofrig harbor export pr01 --track fix --dir /tmp/harbor-pr01-fix
proofrig harbor validate /tmp/harbor-pr01-fix --json
```

From a source checkout without installed console scripts, invoke the module directly:

```sh
python3 -m engine.harbor_adapter export pr01 --track fix --dir /tmp/harbor-pr01-fix
python3 -m engine.harbor_adapter validate /tmp/harbor-pr01-fix --json
```

Pass `--base-image` with a Python 3.14 tag or immutable `@sha256:` digest if your Harbor fleet pins a mirror image. The validator rejects unpinned tags such as `:latest`, root container users, writable `/logs/verifier` ownership for UID 10001, internet access enabled in `task.toml`, wrong `tests/test.sh` permissions or modified verifier scripts, symlinks, `.git` directories, modified starter files, and leaked withheld terms.

## Verification topologies

`tests/test.sh` supports two execution topologies so exported tasks stay zero-leakage and need no container runtime inside the task container.

### Topology 1. Task container calling host `proofrig serve` (`PROOFRIG_GRADER_URL`)

`task.toml` keeps `environment.allow_internet = false` so the coding agent stays offline, and declares `verifier.mode = "host-or-remote-api"` with `verifier.requires_host_grader_for_remote_mode = true`. Remote mode cannot reach host `127.0.0.1` from inside an isolated container bridge or `--network=none` container. Choose one matching server and client pair.

Pair A, host-network verifier execution (`--network=host`):

```sh
proofrig serve --host 127.0.0.1 --port 8787
export PROOFRIG_GRADER_URL=http://127.0.0.1:8787
```

Pair B, container bridge using the host gateway (bind `proofrig serve` to the gateway IP reported by Podman or Docker rather than `127.0.0.1`):

```sh
proofrig serve --host <host-gateway-ip> --port 8787
export PROOFRIG_GRADER_URL=http://host.containers.internal:8787  # or http://host.docker.internal:8787 on Docker
```

In this mode, `tests/test.sh` leaves `/workspace` (`cd /`) and runs Python 3.14 standard library code in isolated mode (`python3 -I -B`) so candidate files inside `/workspace` can never shadow Python modules. It executes zero candidate code inside `tests/test.sh` or the verifier container. Instead, it checks `/workspace/tests/` and protected scenario files against the canonical public SHA-256 hashes baked into `tests/test.sh`, reads the single target file with `O_NOFOLLOW` and a 256 KiB cap, and posts the source to `${PROOFRIG_GRADER_URL}/api/harbor-score`. On the grader host, `POST /api/harbor-score` runs `score_harbor_source_in_sandbox` inside offline OCI containers (`--network=none --pull=never`), enforcing forbidden-import and forbidden-token anti-cheat checks (`A6`), protected starter unit tests (`A1`), withheld grading, and `run-record/v1` validation. `tests/test.sh` then writes `reward.txt`, numeric `reward.json`, and `proofrig-result.json` atomically.

### Topology 2. Host or trusted verifier invoking `proofrig harbor score`

When `PROOFRIG_GRADER_URL` is unset and `proofrig` (or `python3 -m engine.harbor_adapter`) is installed in the verifier environment, `tests/test.sh` runs `proofrig harbor score`. You can also call the scorer directly against a candidate workspace or unified diff:

```sh
python3 -m engine.harbor_adapter score \
  --task-dir /tmp/harbor-pr01-fix \
  --workspace /tmp/candidate-workspace \
  --reward-dir /tmp/verifier-logs \
  --record-output /tmp/harbor-records.jsonl \
  --json
```

If neither `PROOFRIG_GRADER_URL` nor `proofrig` is available, `tests/test.sh` writes `0` to `reward.txt`, `{"reward": 0.0}` to `reward.json`, and an `AMBIGUOUS` `H3` record to `proofrig-result.json`, then exits `2`.

Keep all solution changes inside the single target file for the scenario (`checkout.py` for `pr01`, `scheduler.py` for `pr02`, `fanout.py` for `pr03`, or `spec.py` for Track B). You may add local scratch tests outside `/workspace/tests/`, for example under `/workspace/extra_tests/`.

## CLI flags and environment variables

CLI flags override `PROOFRIG_*` environment variables, and environment variables override defaults.

| CLI flag | Environment variable | Default | Description |
| --- | --- | --- | --- |
| `--scenario` | `PROOFRIG_SCENARIO_ID` or `PROOFRIG_HARBOR_SCENARIO` | none | Scenario ID (`pr01`, `pr02`, `pr03`, `PR-01`, `PR-02`, or `PR-03`). Required unless `--task-dir` or `--pack` is set. |
| `--task-dir` | `PROOFRIG_HARBOR_TASK_DIR` | none | Path to an exported Harbor task directory. The scorer runs `validate_harbor_task` before grading. |
| `--pack` | `PROOFRIG_PACK` | none | Path to a validated `proofrig-pack/v1` open directory. |
| `--track` | `PROOFRIG_TRACK` or `PROOFRIG_HARBOR_TRACK` | `fix` | Evaluation track (`fix` or `spec`). Inferred from `--task-dir` when omitted. |
| `--workspace` | `PROOFRIG_HARBOR_WORKSPACE` | none | Candidate workspace directory to validate and grade. Relative paths resolve in the caller working directory after symlink checks. |
| `--diff-file` | `PROOFRIG_HARBOR_DIFF_FILE` | none | Optional unified diff file applied onto a clean starter workspace. |
| `--reward-dir` | `PROOFRIG_HARBOR_REWARD_DIR` | `/logs/verifier` | Directory where the scorer writes `reward.txt`, `reward.json`, and `proofrig-result.json` atomically. |
| `--expected-starter-sha256` | `PROOFRIG_HARBOR_STARTER_SHA256` | none | Expected canonical `starter_sha256` digest verified before grading. |
| `--grader-mode` | `PROOFRIG_GRADER_MODE` | `sandbox` | `sandbox` runs offline OCI containers (`--network=none --pull=never`). `local` runs isolated host subprocesses for tests. |
| `--runtime` | `PROOFRIG_RUNTIME` or `PROOFRIG_CONTAINER_RUNTIME` | `auto` | Container runtime (`auto`, `podman`, or `docker`). |
| `--image` | `PROOFRIG_IMAGE` or `PROOFRIG_SANDBOX_IMAGE` | `docker.io/library/python:3.14-slim` | Preloaded OCI image reference for sandbox grading. |
| `--timeout-seconds` or `--timeout` | `PROOFRIG_TIMEOUT_S` | `300` | Total wall-clock budget in seconds split across handoff, starter tests, and grading. In remote mode without overrides, `tests/test.sh` reserves a `15` second write margin (capped at 10% for short verifier timeouts) so the default client retry and grading budget is `285` seconds inside a `300` second `[verifier].timeout_sec`. |
| none | `PROOFRIG_REMOTE_TIMEOUT_S` | `verifier_timeout_sec - write_margin` | Optional total client deadline in seconds for remote `/api/harbor-score` requests and HTTP 503 retries. Set this below Harbor's `[verifier].timeout_sec` so reward files finish writing before Harbor terminates `tests/test.sh`. |
| `--record-output` or `--output` | `PROOFRIG_RECORD_OUTPUT` | none | Optional JSONL file path where ProofRig appends validated `run-record/v1` records. |
| none | `PROOFRIG_GRADER_URL` | none | Optional `proofrig serve` base URL used by `tests/test.sh` inside a task container without ProofRig installed. Requires host-network verifier execution or a reachable gateway URL (`host.containers.internal` or `host.docker.internal`). |
| none | `PROOFRIG_SCORER_CWD` | `/` | Non-workspace working directory used by `tests/test.sh` before invoking Python so agent files cannot shadow modules. |

When running rootless Podman inside restricted environments, forward `XDG_DATA_HOME`, `XDG_CONFIG_HOME`, and `XDG_RUNTIME_DIR` so Podman locates preloaded local images without network pulls.

## Reward files and taxonomy mapping

Harbor reads `/logs/verifier/reward.json` when both `reward.json` and `reward.txt` exist and expects numeric values in `reward.json`. ProofRig writes three sibling files atomically on every run:

- `/logs/verifier/reward.txt` holds `1` on `P0` and `0` on every other outcome.
- `/logs/verifier/reward.json` holds numeric Harbor metrics only (`{"reward": 1.0}` on `P0` and `{"reward": 0.0}` on every other outcome).
- `/logs/verifier/proofrig-result.json` holds strict ASCII JSON (`ensure_ascii=True`) with full ProofRig provenance and taxonomy fields.

The scorer validates every `run-record/v1` object with `validate_run_record` before writing reward files. Grader failures and host failures never receive reward `1`.

| `run-record/v1` state | Taxonomy codes | `reward.txt` | `reward.json` | `verdict` | `ambiguous` | Scorer exit | Meaning |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `status == "completed"` and `passed == true` | `P0` | `1` | `{"reward": 1.0}` | `PASS` | `false` | `0` | Starter unit tests and all withheld fault schedules or mutant checks passed. |
| `status == "completed"` and `passed == false` | `A1`, `A2`, `A3`, `A4`, `A5a`, `A5b`, `A5c`, `A6`, `A7`, `A8` | `0` | `{"reward": 0.0}` | `FAIL` | `false` | `1` | The candidate failed starter tests, failed a withheld check, hit a budget cap, or tampered with protected files. |
| `status == "incomplete"` or governance/host code | `G1`, `G2`, `G3`, `H1`, `H2`, `H3` | `0` | `{"reward": 0.0}` | `AMBIGUOUS` | `true` | `2` | A grader error, host failure, or missing preloaded OCI image prevented a valid verdict. |

`tests/test.sh` exits `0` only when the scorer exits `0` or `1` and all three fresh reward files exist on disk. If the scorer exits `2` (`AMBIGUOUS`), fails to import, or crashes before writing reward files, `tests/test.sh` writes `0`, `{"reward": 0.0}`, and an `AMBIGUOUS` `H3` `proofrig-result.json`, then exits nonzero.

Every `proofrig-result.json` file includes these fields:

- `schema_version` (`proofrig-harbor-reward/v1`) and `run_record_schema_version` (`run-record/v1`)
- `reward` (`1` or `0`), `verdict` (`PASS`, `FAIL`, or `AMBIGUOUS`), and `ambiguous` (`true` or `false`)
- `scenario`, `scenario_id`, and `track`
- `primary_code` and `secondary_codes`
- `run_id`, `isolation`, `starter_sha256`, and `oci_image_digest`
- `fault_schedules_passed`, `fault_schedules_total`, `invariants_failed`, `failed_schedules`, and `summary`

## Zero leakage and security boundaries

1. Exported Harbor tasks contain zero withheld fault schedules, mutant names, reference solutions, or internal grader files.
2. `environment/Dockerfile` keeps `/logs/verifier` owned by `root:root` (`0755`), and `tests/test.sh` resolves paths, changes directory to `/`, runs Python with `-I -B` or `-P -B` (`PYTHONSAFEPATH=1`), and deletes any stale `reward.txt`, `reward.json`, and `proofrig-result.json` before invoking the scorer.
3. Before launching any container or posting to `PROOFRIG_GRADER_URL`, the scorer checks candidate diffs and workspaces fail-closed for symlinks, parent traversal, absolute paths, `.git` metadata, `.mcp.json`, edits or deletions under `tests/`, edits to protected scenario files, and oversized or binary target files. In remote mode, `tests/test.sh` never executes candidate code; `POST /api/harbor-score` runs forbidden-import and forbidden-token anti-cheat checks (`A6`), protected starter unit tests (`A1`), and withheld grading inside offline OCI containers on the grader host. Any violation writes `reward.txt` as `0`, `reward.json` as `{"reward": 0.0}`, and `proofrig-result.json` with `primary_code` set to `A6`, `A1`, or `A8`.
4. The scorer copies or applies validated candidate changes onto a fresh clean starter workspace inside `proofrig eval`. In default `sandbox` mode, `proofrig eval` pins the local OCI image digest and runs both starter tests and trusted out-of-container grading (`isolation_mode="out-of-container"`) with `--network=none --pull=never`.
5. Out-of-container grading runs by default across `pr01`, `pr02`, and `pr03` for both Track A and Track B. Guest containers mount zero grader or withheld schedule files. Track B exchanges one JSON payload on stdin and one ordered JSON boolean list on reserved stdout fd 1, while Track A communicates over read-only host UDS relays launched under `runcon -t spc_t` on SELinux-enforcing hosts, or directly with `--network=none` and `:ro` UDS mounts on permissive or non-SELinux hosts. The host owns fault schedules, mock services, SQLite and inode audits, and `proofrig-verdict-seal/v1` (`verdict_sha256`) seals.
