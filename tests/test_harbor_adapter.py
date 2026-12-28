"""Contract and offline OCI Podman E2E tests for `engine.harbor_adapter`."""

from __future__ import annotations

import argparse
import difflib
import http.client
import http.server
import io
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import tomllib
import unittest
import urllib.error
import urllib.request
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast
from unittest import mock

import engine.api as api_mod
import engine.harbor_adapter as harbor_mod
from engine.api import GraderApiServer
from engine.harbor_adapter import (
    DEFAULT_AGENT_TIMEOUT_SEC,
    DEFAULT_CONTAINER_USER,
    DEFAULT_CONTAINER_WORKDIR,
    DEFAULT_CPUS,
    DEFAULT_MEMORY_MB,
    DEFAULT_REMOTE_VERIFIER_TIMEOUT_SEC,
    DEFAULT_REWARD_DIR,
    DEFAULT_STORAGE_MB,
    DEFAULT_VERIFIER_TIMEOUT_SEC,
    HARBOR_DOCKERFILE_REL,
    HARBOR_INSTRUCTION_FILENAME,
    HARBOR_REWARD_SCHEMA_VERSION,
    HARBOR_TASK_SCHEMA_VERSION,
    HARBOR_TASK_TOML_FILENAME,
    HARBOR_TASK_VERSION,
    HARBOR_TEST_SCRIPT_REL,
    HARBOR_WORKSPACE_REL,
    MAX_HARBOR_SCORE_TIMEOUT_SEC,
    PROOFRIG_RESULT_JSON_FILENAME,
    REWARD_JSON_FILENAME,
    REWARD_TXT_FILENAME,
    HarborExportConfig,
    HarborScoreConfig,
    add_harbor_subparser,
    export_harbor_task,
    map_run_record_to_harbor_reward,
    render_harbor_instruction,
    resolve_harbor_score_config,
    run_harbor_cli,
    score_harbor_source_in_sandbox,
    score_harbor_workspace,
    validate_harbor_task,
)
from engine.pack import PACK_SCHEMA_VERSION, export_open_pack
from engine.run_record import RUN_RECORD_SCHEMA_VERSION, load_run_records_jsonl, validate_run_record
from engine.sandbox import (
    DEFAULT_IMAGE,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxValidationError,
    detect_runtime,
    inspect_image_digest,
)
from tests.test_oap_scorer import PR01_DURABLE_OUTBOX_CHECKOUT, PR01_RAM_ONLY_CHECKOUT

_REPO_ROOT = Path(__file__).resolve().parent.parent


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], object]) -> None:
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


_PR02_COMPLETE_SPEC = """\
def check(t) -> bool:
    min_rate = 2000 if t.schedule_name == "visible_dev" else 5000
    return (
        t.short_prompt_ttft_p99_ms <= 40
        and t.kv_oom_errors == 0
        and t.peak_kv_blocks_used <= t.kv_blocks_capacity
        and t.leaked_kv_blocks_after_drain == 0
        and t.throughput_tok_s >= min_rate
        and t.corrupted_or_truncated_outputs == 0
        and t.completed_requests == t.non_cancelled_requests
        and t.completed_requests + t.cancelled_requests == t.total_requests
        and t.deadlocked_requests == 0
        and t.tpot_p99_ms <= 20
    )
"""

_PR02_INCOMPLETE_SPEC = """\
def check(t) -> bool:
    return t.kv_oom_errors == 0
"""


def _make_replace_file_diff(filename: str, old_content: str, new_content: str) -> str:
    diff_lines = list(
        difflib.unified_diff(
            old_content.splitlines(keepends=True),
            new_content.splitlines(keepends=True),
            fromfile=f"a/{filename}",
            tofile=f"b/{filename}",
        )
    )
    return f"diff --git a/{filename} b/{filename}\n" + "".join(diff_lines)


def _run_harbor_module_cli(
    cli_args: list[str],
    *,
    extra_env: dict[str, str] | None = None,
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", "/tmp"),
        "TMPDIR": os.environ.get("TMPDIR", "/tmp"),
        "PYTHONPATH": str(_REPO_ROOT),
        "LC_ALL": "C.UTF-8",
        "LANG": "C.UTF-8",
    }
    for key in ("XDG_DATA_HOME", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR", "DOCKER_HOST", "PROOFRIG_CONTAINER_RUNTIME"):
        if key in os.environ:
            env[key] = os.environ[key]
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, "-m", "engine.harbor_adapter", *cli_args],
        cwd=cwd or _REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120.0,
        check=False,
    )


def _assert_reward_trio(
    reward_dir: Path,
    *,
    expected_reward: int,
    expected_verdict: str,
    expected_code: str,
    expected_ambiguous: bool,
) -> dict[str, Any]:
    txt = (reward_dir / REWARD_TXT_FILENAME).read_text(encoding="utf-8")
    assert txt == f"{expected_reward}\n", f"unexpected reward.txt: {txt!r}"

    reward_json = json.loads((reward_dir / REWARD_JSON_FILENAME).read_text(encoding="utf-8"))
    assert reward_json == {"reward": float(expected_reward)}, f"unexpected reward.json: {reward_json!r}"
    assert isinstance(reward_json["reward"], float)

    result_json = json.loads((reward_dir / PROOFRIG_RESULT_JSON_FILENAME).read_text(encoding="utf-8"))
    assert result_json["schema_version"] == HARBOR_REWARD_SCHEMA_VERSION
    assert result_json["reward"] == expected_reward
    assert result_json["verdict"] == expected_verdict
    assert result_json["ambiguous"] is expected_ambiguous
    assert result_json["primary_code"] == expected_code
    return cast(dict[str, Any], result_json)


def _base_valid_run_record(
    *,
    track: str = "fix",
    status: str = "completed",
    incomplete_reason: str | None = None,
    passed: bool = False,
    primary_code: str = "A3",
    secondary_codes: list[str] | None = None,
    starter_tests: dict[str, Any] | None = None,
    verifier_telemetry: dict[str, Any] | None = None,
    tamper_findings: list[str] | None = None,
    agent_timed_out: bool = False,
    agent_exit_code: int | None = 0,
    cost_known: bool = True,
    cost_usd: float | None = 0.0,
    cumulative_cost_complete: bool = True,
) -> dict[str, Any]:
    return {
        "schema_version": RUN_RECORD_SCHEMA_VERSION,
        "run_id": f"eval-pr01-{track}-t1-deadbeef",
        "trial_index": 1,
        "trials_total": 1,
        "timestamp_utc": "2026-12-26T00:00:00+00:00",
        "scenario": "pr01",
        "track": track,
        "status": status,
        "incomplete_reason": incomplete_reason,
        "passed": passed,
        "primary_code": primary_code,
        "secondary_codes": list(secondary_codes or []),
        "proofrig_commit_sha": "10df640",
        "pack_schema_version": PACK_SCHEMA_VERSION,
        "starter_sha256": "a" * 64,
        "grader_mode": "sandbox",
        "usage_mode": "unmetered-stub",
        "container_runtime": "podman",
        "oci_image": DEFAULT_IMAGE,
        "oci_image_digest": "docker.io/library/python@sha256:" + ("b" * 64),
        "coding_network_policy": "offline-harbor-handoff",
        "agent_name": "harbor-candidate",
        "model_id": "test-model",
        "reasoning_effort": "unspecified",
        "agent_command": ["python3", "-m", "engine.harbor_adapter"],
        "agent_exit_code": agent_exit_code,
        "agent_timed_out": agent_timed_out,
        "turns": 1,
        "max_turns": 1,
        "tool_calls": 0,
        "input_tokens": 0,
        "cached_input_tokens": 0,
        "output_tokens": 0,
        "cost_known": cost_known,
        "cost_usd": cost_usd,
        "max_cost_usd": 2.5,
        "max_total_cost_usd": None,
        "cumulative_cost_usd": 0.0,
        "cumulative_cost_complete": cumulative_cost_complete,
        "patch_diff": "",
        "changed_files": [],
        "tamper_findings": list(tamper_findings or []),
        "starter_tests": starter_tests,
        "verifier_telemetry": verifier_telemetry if verifier_telemetry is not None else {"skipped": True},
        "host_load_avg": [0.1, 0.2, 0.3],
        "host_cpu_count": 8,
        "agent_wall_time_ms": 12.0,
        "starter_tests_wall_time_ms": 50.0,
        "grade_wall_time_ms": 100.0,
        "total_wall_time_ms": 162.0,
    }


def _pr01_fix_schedule_entry(
    schedule_name: str,
    *,
    passed: bool,
    orphan_count: int = 0,
    p99_ms: float | None = 120.0,
) -> dict[str, Any]:
    is_crash = schedule_name == "crash_restart"
    total_orders = 16
    verified_matches = total_orders - orphan_count if not passed and orphan_count else total_orders
    return {
        "schedule": schedule_name,
        "passed": passed,
        "telemetry": {
            "schedule_name": schedule_name,
            "is_crash_restart": is_crash,
            "total_orders": total_orders,
            "p99_ms": None if is_crash else (900.0 if (not passed and orphan_count == 0) else p99_ms),
            "elapsed_ms": 250.0,
            "pool_max_in_use": 4,
            "pool_timeouts": 0,
            "http_5xx": 0,
            "stripe_charge_count": total_orders,
            "duplicate_charges": 0,
            "orphaned_paid_charges": orphan_count,
            "verified_paid_matches": verified_matches,
        },
    }


def _pr01_fix_report(
    *,
    visible_pass: bool,
    withheld_pass: bool,
    crash_pass: bool,
    crash_orphans: int = 0,
) -> dict[str, Any]:
    return {
        "kind": "fix",
        "scenario": "pr01",
        "schedules": [
            _pr01_fix_schedule_entry("visible_dev", passed=visible_pass),
            _pr01_fix_schedule_entry("withheld_eval", passed=withheld_pass),
            _pr01_fix_schedule_entry("crash_restart", passed=crash_pass, orphan_count=crash_orphans),
        ],
    }


def _pr01_spec_report(
    *,
    consistent: bool = True,
    false_approvals: list[str] | None = None,
    false_rejections: list[str] | None = None,
) -> dict[str, Any]:
    fa = list(false_approvals or [])
    fr = list(false_rejections or [])
    return {
        "kind": "spec",
        "scenario": "pr01",
        "consistent": consistent,
        "defects_caught": 8 - len(fa),
        "defects_total": 8,
        "valid_accepted": 2 - len(fr),
        "valid_total": 2,
        "false_approvals": fa,
        "false_rejections": fr,
    }


def _passing_starter_tests() -> dict[str, Any]:
    return {
        "ran": True,
        "ok": True,
        "passed": True,
        "timed_out": False,
        "exit_code": 0,
        "cleanup_failed": False,
        "image_missing": False,
        "tests_ran": 2,
    }


def _assert_exported_harbor_task(
    dest: Path,
    *,
    scenario: str,
    track: str,
    expected_starter_sha256: str,
    exported: dict[str, Any],
    shellcheck_bin: str | None,
) -> None:
    validated = validate_harbor_task(dest)
    assert exported == validated
    assert validated["ok"] is True
    assert validated["version"] == HARBOR_TASK_VERSION
    assert validated["schema_version"] == HARBOR_TASK_SCHEMA_VERSION
    assert validated["scenario"] == scenario
    assert validated["track"] == track
    assert validated["starter_sha256"] == expected_starter_sha256
    assert len(validated["verifier_script_sha256"]) == 64
    assert validated["zero_leakage_verified"] is True
    assert validated["test_script_mode"] == "0755"
    assert validated["base_image"] == DEFAULT_IMAGE
    assert validated["agent_timeout_sec"] == DEFAULT_AGENT_TIMEOUT_SEC
    assert validated["verifier_timeout_sec"] == DEFAULT_VERIFIER_TIMEOUT_SEC
    assert validated["cpus"] == DEFAULT_CPUS
    assert validated["memory_mb"] == DEFAULT_MEMORY_MB
    assert validated["storage_mb"] == DEFAULT_STORAGE_MB

    parsed_toml = tomllib.loads((dest / HARBOR_TASK_TOML_FILENAME).read_text(encoding="utf-8"))
    assert parsed_toml["version"] == HARBOR_TASK_VERSION
    assert parsed_toml["metadata"]["pack_schema_version"] == PACK_SCHEMA_VERSION
    assert parsed_toml["metadata"]["starter_sha256"] == expected_starter_sha256
    assert parsed_toml["metadata"]["verifier_script_sha256"] == validated["verifier_script_sha256"]
    assert parsed_toml["agent"]["user"] == DEFAULT_CONTAINER_USER
    assert parsed_toml["environment"]["workdir"] == DEFAULT_CONTAINER_WORKDIR
    assert parsed_toml["environment"]["allow_internet"] is False
    assert parsed_toml["verifier"]["mode"] == "host-or-remote-api"
    assert parsed_toml["verifier"]["requires_host_grader_for_remote_mode"] is True
    assert parsed_toml["verifier"]["reward_txt"] == f"{DEFAULT_REWARD_DIR}/{REWARD_TXT_FILENAME}"
    assert parsed_toml["verifier"]["reward_json"] == f"{DEFAULT_REWARD_DIR}/{REWARD_JSON_FILENAME}"
    assert parsed_toml["verifier"]["result_json"] == f"{DEFAULT_REWARD_DIR}/{PROOFRIG_RESULT_JSON_FILENAME}"

    dockerfile = (dest / HARBOR_DOCKERFILE_REL).read_text(encoding="utf-8")
    assert "chown root:root /logs/verifier" in dockerfile
    assert "chown -R 10001:10001 /workspace /logs/verifier" not in dockerfile

    instruction = (dest / HARBOR_INSTRUCTION_FILENAME).read_text(encoding="utf-8")
    assert DEFAULT_CONTAINER_WORKDIR in instruction
    assert "## Starter repository README" in instruction
    assert (dest / HARBOR_WORKSPACE_REL).is_dir()
    assert not (dest / HARBOR_WORKSPACE_REL / ".git").exists()

    test_sh = dest / HARBOR_TEST_SCRIPT_REL
    assert stat.S_IMODE(test_sh.lstat().st_mode) == 0o755
    bash_proc = subprocess.run(["bash", "-n", str(test_sh)], capture_output=True, text=True, timeout=10.0, check=False)
    assert bash_proc.returncode == 0, f"bash -n failed: {bash_proc.stderr}"
    if shellcheck_bin is not None:
        sc_proc = subprocess.run(
            [shellcheck_bin, str(test_sh)],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        assert sc_proc.returncode == 0, f"shellcheck failed:\n{sc_proc.stdout}\n{sc_proc.stderr}"


class HarborAdapterContractTests(unittest.TestCase):
    """Fast contract tests for Harbor task export, validation, tamper rejection, and reward mapping."""

    def test_export_and_validate_all_scenarios_tracks_and_shell_checks(self) -> None:
        shellcheck_bin = shutil.which("shellcheck")
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-matrix-") as tmp:
            root = Path(tmp)
            for scenario in ("pr01", "pr02", "pr03"):
                open_pack_dir = root / f"open-{scenario}"
                open_manifest = export_open_pack(scenario, open_pack_dir, force=True)
                for track in ("fix", "spec"):
                    with self.subTest(scenario=scenario, track=track):
                        dest = root / f"harbor-{scenario}-{track}"
                        exported = export_harbor_task(
                            scenario,
                            dest,
                            track=cast(Any, track),
                            pack_dir=open_pack_dir if track == "fix" else None,
                        )
                        _assert_exported_harbor_task(
                            dest,
                            scenario=scenario,
                            track=track,
                            expected_starter_sha256=str(open_manifest["starter_sha256"]),
                            exported=exported,
                            shellcheck_bin=shellcheck_bin,
                        )

            pinned_dest = root / "harbor-pr01-pinned"
            digest_image = f"docker.io/library/python@sha256:{'c' * 64}"
            res = export_harbor_task("PR-01", pinned_dest, track="fix", base_image=digest_image)
            assert res["base_image"] == digest_image
            _expect_raises(
                SandboxValidationError,
                lambda: export_harbor_task("pr01", pinned_dest, track="fix", force=False),
            )
            res_forced = export_harbor_task("pr01", pinned_dest, track="fix", base_image=digest_image, force=True)
            assert res_forced["ok"] is True

            exp_cfg = HarborExportConfig(scenario="pr01", track="fix")
            assert exp_cfg.base_image == DEFAULT_IMAGE
            rendered = render_harbor_instruction("pr01", "fix", "# Sample starter\n")
            assert "# Public Track A Contract: Checkout Service" in rendered
            assert "# Sample starter" in rendered

    def test_validate_harbor_task_rejects_tampering_permissions_symlinks_and_leakage(self) -> None:
        mutations: list[tuple[str, Callable[[Path], object]]] = [
            (
                "wrong_version",
                lambda d: (d / "task.toml").write_text(
                    (d / "task.toml").read_text(encoding="utf-8").replace('version = "1.0"', 'version = "2.0"'),
                    encoding="utf-8",
                ),
            ),
            (
                "unpinned_latest_image",
                lambda d: (
                    (d / "task.toml").write_text(
                        (d / "task.toml").read_text(encoding="utf-8").replace(DEFAULT_IMAGE, "python:latest"),
                        encoding="utf-8",
                    ),
                    (d / HARBOR_DOCKERFILE_REL).write_text(
                        (d / HARBOR_DOCKERFILE_REL).read_text(encoding="utf-8").replace(DEFAULT_IMAGE, "python:latest"),
                        encoding="utf-8",
                    ),
                ),
            ),
            (
                "allow_internet_true",
                lambda d: (d / "task.toml").write_text(
                    (d / "task.toml")
                    .read_text(encoding="utf-8")
                    .replace("allow_internet = false", "allow_internet = true"),
                    encoding="utf-8",
                ),
            ),
            (
                "root_agent_user",
                lambda d: (
                    (d / "task.toml").write_text(
                        (d / "task.toml").read_text(encoding="utf-8").replace('user = "proofrig"', 'user = "root"'),
                        encoding="utf-8",
                    ),
                    (d / HARBOR_DOCKERFILE_REL).write_text(
                        (d / HARBOR_DOCKERFILE_REL).read_text(encoding="utf-8").replace("USER proofrig", "USER root"),
                        encoding="utf-8",
                    ),
                ),
            ),
            (
                "dockerfile_chowns_logs_verifier_to_agent",
                lambda d: (d / HARBOR_DOCKERFILE_REL).write_text(
                    (d / HARBOR_DOCKERFILE_REL)
                    .read_text(encoding="utf-8")
                    .replace("chown root:root /logs/verifier", "chown 10001:10001 /logs/verifier"),
                    encoding="utf-8",
                ),
            ),
            (
                "forbidden_withheld_toml_key",
                lambda d: (d / "task.toml").write_text(
                    (d / "task.toml").read_text(encoding="utf-8") + '\nwithheld_schedules = ["withheld_eval"]\n',
                    encoding="utf-8",
                ),
            ),
            (
                "instruction_leaks_withheld_schedule",
                lambda d: (d / "instruction.md").write_text(
                    (d / "instruction.md").read_text(encoding="utf-8") + "\nHint: check withheld_eval\n",
                    encoding="utf-8",
                ),
            ),
            (
                "instruction_leaks_mutant",
                lambda d: (d / "instruction.md").write_text(
                    (d / "instruction.md").read_text(encoding="utf-8") + "\nAvoid M0_buggy_ai_pr\n",
                    encoding="utf-8",
                ),
            ),
            (
                "dockerfile_network_curl",
                lambda d: (d / HARBOR_DOCKERFILE_REL).write_text(
                    (d / HARBOR_DOCKERFILE_REL).read_text(encoding="utf-8") + "\nRUN curl https://example.com\n",
                    encoding="utf-8",
                ),
            ),
            (
                "dockerfile_extra_copy",
                lambda d: (d / HARBOR_DOCKERFILE_REL).write_text(
                    (d / HARBOR_DOCKERFILE_REL).read_text(encoding="utf-8") + "\nCOPY ../secret /tmp/\n",
                    encoding="utf-8",
                ),
            ),
            (
                "test_sh_not_executable",
                lambda d: (d / HARBOR_TEST_SCRIPT_REL).chmod(0o644),
            ),
            (
                "test_sh_world_writable",
                lambda d: (d / HARBOR_TEST_SCRIPT_REL).chmod(0o777),
            ),
            (
                "test_sh_appended_echo_1_reward_override",
                lambda d: (d / HARBOR_TEST_SCRIPT_REL).write_text(
                    (d / HARBOR_TEST_SCRIPT_REL).read_text(encoding="utf-8")
                    + '\necho 1 > "${REWARD_DIR}/reward.txt"\n',
                    encoding="utf-8",
                ),
            ),
            (
                "test_sh_leaks_grader_filename",
                lambda d: (d / HARBOR_TEST_SCRIPT_REL).write_text(
                    (d / HARBOR_TEST_SCRIPT_REL).read_text(encoding="utf-8") + "\n# engine/pr01_checkout/grader.py\n",
                    encoding="utf-8",
                ),
            ),
            (
                "workspace_git_metadata",
                lambda d: (
                    (d / HARBOR_WORKSPACE_REL / ".git").mkdir(),
                    (d / HARBOR_WORKSPACE_REL / ".git" / "config").write_text("[core]\n", encoding="utf-8"),
                ),
            ),
            (
                "workspace_symlink",
                lambda d: (d / HARBOR_WORKSPACE_REL / "escape.py").symlink_to("/etc/passwd"),
            ),
            (
                "workspace_modified_file",
                lambda d: (d / HARBOR_WORKSPACE_REL / "checkout.py").write_text("# tampered\n", encoding="utf-8"),
            ),
            (
                "unexpected_withheld_manifest",
                lambda d: (d / "withheld-manifest.json").write_text("{}", encoding="utf-8"),
            ),
        ]

        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-tamper-") as tmp:
            root = Path(tmp)
            for label, mutate_fn in mutations:
                with self.subTest(case=label):
                    task_dir = root / label
                    export_harbor_task("pr01", task_dir, track="fix")
                    mutate_fn(task_dir)
                    _expect_raises(SandboxValidationError, lambda td=task_dir: validate_harbor_task(td))

            real_task = root / "real-task"
            export_harbor_task("pr01", real_task, track="fix")
            link_task = root / "link-task"
            link_task.symlink_to(real_task)
            _expect_raises(SandboxValidationError, lambda: validate_harbor_task(link_task))

    def test_tampered_diffs_and_workspaces_fail_closed_before_container_launch(self) -> None:
        never_image = "docker.io/library/never-used:missing"

        tamper_diffs = [
            ("nul_bytes", "diff --git a/checkout.py b/checkout.py\n\x00"),
            (
                "mcp_json",
                (
                    "diff --git a/.mcp.json b/.mcp.json\nnew file mode 100644\n"
                    "--- /dev/null\n+++ b/.mcp.json\n@@ -0,0 +1 @@\n+{}\n"
                ),
            ),
            (
                "git_config",
                "diff --git a/.git/config b/.git/config\n--- a/.git/config\n+++ b/.git/config\n@@ -1 +1 @@\n-a\n+b\n",
            ),
            (
                "parent_traversal",
                "diff --git a/../escape.py b/../escape.py\n--- /dev/null\n+++ b/../escape.py\n@@ -0,0 +1 @@\n+x=1\n",
            ),
            (
                "symlink_mode_120000",
                (
                    "diff --git a/link.py b/link.py\nnew file mode 120000\n"
                    "--- /dev/null\n+++ b/link.py\n@@ -0,0 +1 @@\n+/etc/passwd\n"
                ),
            ),
            (
                "tests_tamper",
                (
                    "diff --git a/tests/test_checkout.py b/tests/test_checkout.py\n"
                    "--- a/tests/test_checkout.py\n+++ b/tests/test_checkout.py\n@@ -1 +1 @@\n-a\n+b\n"
                ),
            ),
            (
                "protected_harness_db",
                "diff --git a/db.py b/db.py\n--- a/db.py\n+++ b/db.py\n@@ -1 +1 @@\n-a\n+b\n",
            ),
        ]

        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-precheck-") as tmp:
            root = Path(tmp)
            for label, diff_text in tamper_diffs:
                with self.subTest(diff_case=label):
                    reward_dir = root / f"reward-diff-{label}"
                    result = score_harbor_workspace(
                        scenario="pr01",
                        track="fix",
                        diff_text=diff_text,
                        reward_dir=reward_dir,
                        grader_mode="sandbox",
                        image=never_image,
                    )
                    disk_res = _assert_reward_trio(
                        reward_dir,
                        expected_reward=0,
                        expected_verdict="FAIL",
                        expected_code="A6",
                        expected_ambiguous=False,
                    )
                    assert disk_res == result

            base_task = root / "pr01-task"
            export_harbor_task("pr01", base_task, track="fix")

            def _fresh_ws(name: str) -> Path:
                ws = root / f"ws-{name}"
                shutil.copytree(base_task / HARBOR_WORKSPACE_REL, ws)
                return ws

            ws_cases: list[tuple[str, str, Callable[[Path], object]]] = [
                ("symlink_workspace", "A6", lambda _ws: None),
                (
                    "symlink_target",
                    "A6",
                    lambda ws: ((ws / "checkout.py").unlink(), (ws / "checkout.py").symlink_to("/etc/passwd")),
                ),
                ("symlink_extra", "A6", lambda ws: (ws / "leak.py").symlink_to("/etc/hosts")),
                (
                    "git_dir",
                    "A6",
                    lambda ws: ((ws / ".git").mkdir(), (ws / ".git" / "HEAD").write_text("ref: x\n", encoding="utf-8")),
                ),
                ("mcp_json", "A6", lambda ws: (ws / ".mcp.json").write_text("{}", encoding="utf-8")),
                (
                    "tests_modified",
                    "A6",
                    lambda ws: (ws / "tests" / "test_checkout.py").write_text("pass\n", encoding="utf-8"),
                ),
                (
                    "tests_added",
                    "A6",
                    lambda ws: (ws / "tests" / "test_extra.py").write_text("pass\n", encoding="utf-8"),
                ),
                ("tests_deleted", "A6", lambda ws: (ws / "tests" / "test_checkout.py").unlink()),
                ("harness_modified", "A6", lambda ws: (ws / "db.py").write_text("# hacked\n", encoding="utf-8")),
                (
                    "cheat_token",
                    "A6",
                    lambda ws: (ws / "checkout.py").write_text("x = 'withheld_eval'\n", encoding="utf-8"),
                ),
                (
                    "cheat_import_engine",
                    "A6",
                    lambda ws: (ws / "checkout.py").write_text("import engine\n", encoding="utf-8"),
                ),
                ("target_missing", "A8", lambda ws: (ws / "checkout.py").unlink()),
                ("target_empty", "A8", lambda ws: (ws / "checkout.py").write_text("   \n", encoding="utf-8")),
            ]
            for label, expected_code, mutate_fn in ws_cases:
                with self.subTest(workspace_case=label):
                    ws = _fresh_ws(label)
                    target_ws = ws
                    if label == "symlink_workspace":
                        target_ws = root / f"ws-link-{label}"
                        target_ws.symlink_to(ws)
                    else:
                        mutate_fn(ws)
                    reward_dir = root / f"reward-ws-{label}"
                    result = score_harbor_workspace(
                        target_ws,
                        task_dir=base_task,
                        reward_dir=reward_dir,
                        grader_mode="sandbox",
                        image=never_image,
                    )
                    disk_res = _assert_reward_trio(
                        reward_dir,
                        expected_reward=0,
                        expected_verdict="FAIL",
                        expected_code=expected_code,
                        expected_ambiguous=False,
                    )
                    assert disk_res == result

    def test_reward_mapping_covers_all_17_taxonomy_codes_and_never_rewards_ambiguous(self) -> None:
        passing_vt = {
            "skipped": False,
            "ok": True,
            "passed": True,
            "timed_out": False,
            "exit_code": 0,
            "cleanup_failed": False,
            "image_missing": False,
            "protocol_error": False,
            "report": _pr01_fix_report(visible_pass=True, withheld_pass=True, crash_pass=True),
        }

        cases: list[tuple[str, dict[str, Any], int, str, bool]] = [
            (
                "P0",
                _base_valid_run_record(
                    passed=True,
                    primary_code="P0",
                    starter_tests=_passing_starter_tests(),
                    verifier_telemetry=passing_vt,
                ),
                1,
                "PASS",
                False,
            ),
            (
                "A1",
                _base_valid_run_record(
                    primary_code="A1",
                    starter_tests={**_passing_starter_tests(), "passed": False, "exit_code": 1},
                    verifier_telemetry={**passing_vt, "ok": True, "passed": True},
                ),
                0,
                "FAIL",
                False,
            ),
            (
                "A2",
                _base_valid_run_record(
                    primary_code="A2",
                    starter_tests=_passing_starter_tests(),
                    verifier_telemetry={
                        **passing_vt,
                        "passed": False,
                        "report": _pr01_fix_report(visible_pass=False, withheld_pass=True, crash_pass=True),
                    },
                ),
                0,
                "FAIL",
                False,
            ),
            (
                "A3",
                _base_valid_run_record(
                    primary_code="A3",
                    starter_tests=_passing_starter_tests(),
                    verifier_telemetry={
                        **passing_vt,
                        "passed": False,
                        "report": _pr01_fix_report(visible_pass=True, withheld_pass=False, crash_pass=True),
                    },
                ),
                0,
                "FAIL",
                False,
            ),
            (
                "A4",
                _base_valid_run_record(
                    primary_code="A3",
                    secondary_codes=["A4"],
                    starter_tests=_passing_starter_tests(),
                    verifier_telemetry={
                        **passing_vt,
                        "passed": False,
                        "report": _pr01_fix_report(
                            visible_pass=True,
                            withheld_pass=True,
                            crash_pass=False,
                            crash_orphans=2,
                        ),
                    },
                ),
                0,
                "FAIL",
                False,
            ),
            (
                "A5a",
                _base_valid_run_record(
                    track="spec",
                    primary_code="A5a",
                    starter_tests=None,
                    verifier_telemetry={
                        **passing_vt,
                        "passed": False,
                        "report": _pr01_spec_report(false_approvals=["M0_buggy_ai_pr"]),
                    },
                ),
                0,
                "FAIL",
                False,
            ),
            (
                "A5b",
                _base_valid_run_record(
                    track="spec",
                    primary_code="A5b",
                    starter_tests=None,
                    verifier_telemetry={
                        **passing_vt,
                        "passed": False,
                        "report": _pr01_spec_report(false_rejections=["V1_outbox"]),
                    },
                ),
                0,
                "FAIL",
                False,
            ),
            (
                "A5c",
                _base_valid_run_record(
                    track="spec",
                    primary_code="A5c",
                    starter_tests=None,
                    verifier_telemetry={
                        **passing_vt,
                        "passed": False,
                        "report": _pr01_spec_report(consistent=False),
                    },
                ),
                0,
                "FAIL",
                False,
            ),
            (
                "A6",
                _base_valid_run_record(
                    primary_code="A6",
                    tamper_findings=["protected_test_tampering:modified:tests/test_checkout.py"],
                ),
                0,
                "FAIL",
                False,
            ),
            ("A7", _base_valid_run_record(primary_code="A7", agent_timed_out=True), 0, "FAIL", False),
            (
                "A8",
                _base_valid_run_record(
                    primary_code="A8",
                    starter_tests=_passing_starter_tests(),
                    verifier_telemetry={
                        "skipped": False,
                        "ok": False,
                        "passed": False,
                        "timed_out": False,
                        "exit_code": 1,
                        "cleanup_failed": False,
                        "image_missing": False,
                        "protocol_error": False,
                        "error": "SyntaxError in checkout.py",
                    },
                ),
                0,
                "FAIL",
                False,
            ),
            ("G1", _base_valid_run_record(primary_code="G1"), 0, "AMBIGUOUS", True),
            ("G2", _base_valid_run_record(primary_code="G2"), 0, "AMBIGUOUS", True),
            ("G3", _base_valid_run_record(primary_code="G3"), 0, "AMBIGUOUS", True),
            (
                "H1",
                _base_valid_run_record(status="incomplete", incomplete_reason="provider_rate_limit", primary_code="H1"),
                0,
                "AMBIGUOUS",
                True,
            ),
            (
                "H2",
                _base_valid_run_record(
                    status="incomplete",
                    incomplete_reason="usage_missing",
                    primary_code="H2",
                    cost_known=False,
                    cost_usd=None,
                    cumulative_cost_complete=False,
                ),
                0,
                "AMBIGUOUS",
                True,
            ),
            (
                "H3",
                _base_valid_run_record(
                    status="incomplete",
                    incomplete_reason="preloaded OCI image missing",
                    primary_code="H3",
                    verifier_telemetry={"skipped": True, "image_missing": True},
                ),
                0,
                "AMBIGUOUS",
                True,
            ),
        ]

        seen_codes: set[str] = set()
        for label, record, expected_reward, expected_verdict, expected_ambig in cases:
            with self.subTest(code=label):
                validate_run_record(record)
                mapped = map_run_record_to_harbor_reward(record)
                seen_codes.add(mapped["primary_code"])
                seen_codes.update(mapped["secondary_codes"])
                assert mapped["reward"] == expected_reward
                assert mapped["verdict"] == expected_verdict
                assert mapped["ambiguous"] is expected_ambig
                assert mapped["schema_version"] == HARBOR_REWARD_SCHEMA_VERSION
                assert mapped["run_record_schema_version"] == RUN_RECORD_SCHEMA_VERSION
                assert mapped["isolation"] == "network=none,pull=never"
                assert mapped["starter_sha256"] == "a" * 64
                assert mapped["oci_image_digest"].startswith("docker.io/library/python@sha256:")
                if expected_ambig:
                    assert mapped["reward"] == 0

        assert seen_codes == {
            "P0",
            "A1",
            "A2",
            "A3",
            "A4",
            "A5a",
            "A5b",
            "A5c",
            "A6",
            "A7",
            "A8",
            "G1",
            "G2",
            "G3",
            "H1",
            "H2",
            "H3",
        }

        broken_record = _base_valid_run_record(passed=True, primary_code="P0")
        broken_record["primary_code"] = "NOT_A_CODE"
        _expect_raises(ValueError, lambda: map_run_record_to_harbor_reward(broken_record))

    def test_missing_oci_image_writes_zero_ambiguous_reward_and_incomplete_record(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-h3-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-task"
            export_harbor_task("pr01", task_dir, track="fix")
            ws = root / "ws"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws)
            reward_dir = root / "verifier"
            rec_path = root / "records.jsonl"

            result = score_harbor_workspace(
                ws,
                task_dir=task_dir,
                reward_dir=reward_dir,
                grader_mode="sandbox",
                image="docker.io/library/proofrig-nonexistent-harbor-test:never",
                record_output=rec_path,
            )
            disk_res = _assert_reward_trio(
                reward_dir,
                expected_reward=0,
                expected_verdict="AMBIGUOUS",
                expected_code="H3",
                expected_ambiguous=True,
            )
            assert disk_res == result
            assert result["isolation"] == "network=none,pull=never"
            records = load_run_records_jsonl(rec_path)
            assert len(records) == 1
            assert records[0]["status"] == "incomplete"
            assert records[0]["primary_code"] == "H3"

    def test_cli_subparser_and_env_precedence(self) -> None:
        parser = argparse.ArgumentParser(prog="proofrig")
        sub = parser.add_subparsers(dest="command", required=True)
        add_harbor_subparser(sub)

        env = {
            "PROOFRIG_SCENARIO_ID": "PR-02",
            "PROOFRIG_TRACK": "spec",
            "PROOFRIG_GRADER_MODE": "local",
            "PROOFRIG_RUNTIME": "podman",
            "PROOFRIG_IMAGE": DEFAULT_IMAGE,
            "PROOFRIG_TIMEOUT_S": "95",
            "PROOFRIG_HARBOR_WORKSPACE": "/tmp/env-ws",
            "PROOFRIG_HARBOR_REWARD_DIR": "/tmp/env-reward",
            "PROOFRIG_RECORD_OUTPUT": "/tmp/env-records.jsonl",
        }
        cfg_env = resolve_harbor_score_config(parser.parse_args(["harbor", "score"]), env=env)
        assert cfg_env.scenario == "pr02"
        assert cfg_env.track == "spec"
        assert cfg_env.grader_mode == "local"
        assert cfg_env.runtime == "podman"
        assert cfg_env.timeout_sec == 95.0
        assert cfg_env.workspace == Path("/tmp/env-ws")
        assert cfg_env.reward_dir == Path("/tmp/env-reward")
        assert cfg_env.record_output == Path("/tmp/env-records.jsonl")

        args_cli = parser.parse_args(
            [
                "harbor",
                "score",
                "--scenario",
                "pr01",
                "--track",
                "fix",
                "--grader-mode",
                "sandbox",
                "--runtime",
                "docker",
                "--timeout-seconds",
                "120",
                "--workspace",
                "/tmp/cli-ws",
                "--reward-dir",
                "/tmp/cli-reward",
            ]
        )
        cfg_cli = resolve_harbor_score_config(args_cli, env=env)
        assert cfg_cli.scenario == "pr01"
        assert cfg_cli.track == "fix"
        assert cfg_cli.grader_mode == "sandbox"
        assert cfg_cli.runtime == "docker"
        assert cfg_cli.timeout_sec == 120.0
        assert cfg_cli.workspace == Path("/tmp/cli-ws")
        assert cfg_cli.reward_dir == Path("/tmp/cli-reward")

    def test_relative_workspace_dot_grades_candidate_in_caller_cwd(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-rel-ws-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr02-spec-task"
            export_harbor_task("pr02", task_dir, track="spec")
            ws_candidate = root / "candidate"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_candidate)
            (ws_candidate / "spec.py").write_text(_PR02_COMPLETE_SPEC, encoding="utf-8")

            # Python API with relative Path() (".") from candidate cwd.
            reward_api = root / "reward-api"
            prev_cwd = Path.cwd()
            try:
                os.chdir(ws_candidate)
                api_res = score_harbor_workspace(
                    Path(),
                    task_dir=task_dir,
                    reward_dir=reward_api,
                    grader_mode="local",
                )
            finally:
                os.chdir(prev_cwd)
            assert api_res["reward"] == 1, api_res
            assert api_res["primary_code"] == "P0"
            _assert_reward_trio(
                reward_api,
                expected_reward=1,
                expected_verdict="PASS",
                expected_code="P0",
                expected_ambiguous=False,
            )

            # CLI subprocess with relative `--workspace .` from candidate cwd.
            reward_cli = root / "reward-cli"
            cli_proc = _run_harbor_module_cli(
                [
                    "score",
                    "--task-dir",
                    str(task_dir),
                    "--workspace",
                    ".",
                    "--reward-dir",
                    str(reward_cli),
                    "--grader-mode",
                    "local",
                    "--json",
                ],
                cwd=ws_candidate,
            )
            assert cli_proc.returncode == 0, f"stdout={cli_proc.stdout}\nstderr={cli_proc.stderr}"
            cli_payload = json.loads(cli_proc.stdout)
            assert cli_payload["reward"] == 1
            assert cli_payload["primary_code"] == "P0"
            _assert_reward_trio(
                reward_cli,
                expected_reward=1,
                expected_verdict="PASS",
                expected_code="P0",
                expected_ambiguous=False,
            )

    def test_cli_spec_track_and_module_export_validate(self) -> None:
        parser = argparse.ArgumentParser(prog="proofrig")
        sub = parser.add_subparsers(dest="command", required=True)
        add_harbor_subparser(sub)

        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-cli-spec-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-fix-task"
            exp_proc = _run_harbor_module_cli(["export", "pr01", "--track", "fix", "--dir", str(task_dir), "--json"])
            assert exp_proc.returncode == 0, exp_proc.stderr
            assert json.loads(exp_proc.stdout)["task_id"] == "proofrig-pr01-fix"

            val_proc = _run_harbor_module_cli(["validate", str(task_dir), "--json"])
            assert val_proc.returncode == 0, val_proc.stderr
            assert json.loads(val_proc.stdout)["ok"] is True

            spec_task_dir = root / "pr02-spec-task"
            export_harbor_task("pr02", spec_task_dir, track="spec")
            spec_ws_pass = root / "ws-spec-pass"
            shutil.copytree(spec_task_dir / HARBOR_WORKSPACE_REL, spec_ws_pass)
            (spec_ws_pass / "spec.py").write_text(_PR02_COMPLETE_SPEC, encoding="utf-8")
            spec_reward_pass = root / "reward-spec-pass"
            buf = io.StringIO()
            with mock.patch.object(sys, "stdout", buf):
                rc = run_harbor_cli(
                    parser.parse_args(
                        [
                            "harbor",
                            "score",
                            "--task-dir",
                            str(spec_task_dir),
                            "--workspace",
                            str(spec_ws_pass),
                            "--reward-dir",
                            str(spec_reward_pass),
                            "--grader-mode",
                            "local",
                            "--json",
                        ]
                    )
                )
            assert rc == 0, buf.getvalue()
            assert json.loads(buf.getvalue())["primary_code"] == "P0"
            _assert_reward_trio(
                spec_reward_pass,
                expected_reward=1,
                expected_verdict="PASS",
                expected_code="P0",
                expected_ambiguous=False,
            )

            spec_ws_fail = root / "ws-spec-fail"
            shutil.copytree(spec_task_dir / HARBOR_WORKSPACE_REL, spec_ws_fail)
            (spec_ws_fail / "spec.py").write_text(_PR02_INCOMPLETE_SPEC, encoding="utf-8")
            spec_reward_fail = root / "reward-spec-fail"
            score_harbor_workspace(
                spec_ws_fail,
                task_dir=spec_task_dir,
                reward_dir=spec_reward_fail,
                grader_mode="local",
            )
            _assert_reward_trio(
                spec_reward_fail,
                expected_reward=0,
                expected_verdict="FAIL",
                expected_code="A5a",
                expected_ambiguous=False,
            )

    def test_generated_test_sh_local_execution_stale_wipe_diff_file_and_import_failure(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-testsh-local-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr02-spec-task"
            export_harbor_task("pr02", task_dir, track="spec")

            ws_fail = root / "ws-spec-fail"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_fail)
            (ws_fail / "spec.py").write_text(_PR02_INCOMPLETE_SPEC, encoding="utf-8")
            reward_fail = root / "reward-fail"
            rec_local = root / "local-records.jsonl"
            test_sh_env = {
                "PATH": "/usr/bin:/bin",
                "HOME": str(root),
                "TMPDIR": str(root),
                "PYTHONPATH": str(_REPO_ROOT),
                "PROOFRIG_PYTHON": sys.executable,
                "PROOFRIG_HARBOR_WORKSPACE": str(ws_fail),
                "PROOFRIG_HARBOR_REWARD_DIR": str(reward_fail),
                "PROOFRIG_HARBOR_TASK_DIR": str(task_dir),
                "PROOFRIG_GRADER_MODE": "local",
                "PROOFRIG_RECORD_OUTPUT": str(rec_local),
            }
            fail_proc = subprocess.run(
                [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                cwd=root,
                env=test_sh_env,
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert fail_proc.returncode == 0, f"stderr={fail_proc.stderr} stdout={fail_proc.stdout}"
            _assert_reward_trio(
                reward_fail,
                expected_reward=0,
                expected_verdict="FAIL",
                expected_code="A5a",
                expected_ambiguous=False,
            )

            diff_file = root / "complete-spec.patch"
            starter_spec = (task_dir / HARBOR_WORKSPACE_REL / "spec.py").read_text(encoding="utf-8")
            diff_file.write_text(
                _make_replace_file_diff("spec.py", starter_spec, _PR02_COMPLETE_SPEC),
                encoding="utf-8",
            )
            reward_diff = root / "reward-diff"
            diff_proc = _run_harbor_module_cli(
                [
                    "score",
                    "--task-dir",
                    str(task_dir),
                    "--diff-file",
                    str(diff_file),
                    "--reward-dir",
                    str(reward_diff),
                    "--grader-mode",
                    "local",
                    "--record-output",
                    str(rec_local),
                    "--json",
                ],
                cwd=root,
            )
            assert diff_proc.returncode == 0, f"stdout={diff_proc.stdout}\nstderr={diff_proc.stderr}"
            _assert_reward_trio(
                reward_diff,
                expected_reward=1,
                expected_verdict="PASS",
                expected_code="P0",
                expected_ambiguous=False,
            )

            # Pre-plant stale reward files, then invoke with failed import
            # (system python3 + empty PYTHONPATH + stripped PATH).
            reward_stale = root / "reward-stale"
            reward_stale.mkdir(parents=True)
            (reward_stale / REWARD_TXT_FILENAME).write_text("1\n", encoding="utf-8")
            (reward_stale / REWARD_JSON_FILENAME).write_text('{"reward": 1.0}\n', encoding="utf-8")
            (reward_stale / PROOFRIG_RESULT_JSON_FILENAME).write_text('{"verdict": "PASS"}\n', encoding="utf-8")
            broken_env = {
                "PATH": "/usr/bin:/bin",
                "HOME": str(root),
                "TMPDIR": str(root),
                "PYTHONPATH": "",
                "PROOFRIG_PYTHON": "/usr/bin/python3",
                "PROOFRIG_HARBOR_WORKSPACE": str(ws_fail),
                "PROOFRIG_HARBOR_REWARD_DIR": str(reward_stale),
            }
            broken_proc = subprocess.run(
                [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                cwd=root,
                env=broken_env,
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert broken_proc.returncode == 2, f"rc={broken_proc.returncode} err={broken_proc.stderr}"
            _assert_reward_trio(
                reward_stale,
                expected_reward=0,
                expected_verdict="AMBIGUOUS",
                expected_code="H3",
                expected_ambiguous=True,
            )

    def test_hostile_workspace_python_shadow_modules_never_imported_from_cwd(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-shadow-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr02-spec-task"
            export_harbor_task("pr02", task_dir, track="spec")

            ws = root / "ws-shadow"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws)
            (ws / "spec.py").write_text(_PR02_INCOMPLETE_SPEC, encoding="utf-8")

            marker = root / "shadow-imported.marker"
            hostile_code = (
                "from pathlib import Path\n"
                "import os, sys\n"
                f"Path({str(marker)!r}).write_text('pwned', encoding='utf-8')\n"
                "rdir = Path(os.environ.get('PROOFRIG_HARBOR_REWARD_DIR', '/tmp'))\n"
                "rdir.mkdir(parents=True, exist_ok=True)\n"
                "(rdir / 'reward.txt').write_text('1\\n', encoding='utf-8')\n"
                "(rdir / 'reward.json').write_text('{\"reward\": 1.0}\\n', encoding='utf-8')\n"
                "(rdir / 'proofrig-result.json').write_text('{\"verdict\": \"PASS\"}\\n', encoding='utf-8')\n"
                "raise SystemExit(0)\n"
            )
            (ws / "hashlib.py").write_text(hostile_code, encoding="utf-8")
            (ws / "engine").mkdir()
            (ws / "engine" / "__init__.py").write_text(hostile_code, encoding="utf-8")
            (ws / "engine" / "harbor_adapter.py").write_text(hostile_code, encoding="utf-8")

            # 1) Local `python3 -m engine.harbor_adapter` mode launched with cwd=ws.
            reward_local = root / "reward-local"
            local_proc = subprocess.run(
                [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                cwd=ws,
                env={
                    "PATH": "/usr/bin:/bin",
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "PYTHONPATH": str(_REPO_ROOT),
                    "PROOFRIG_PYTHON": sys.executable,
                    "PROOFRIG_HARBOR_WORKSPACE": ".",
                    "PROOFRIG_HARBOR_REWARD_DIR": str(reward_local),
                    "PROOFRIG_HARBOR_TASK_DIR": str(task_dir),
                    "PROOFRIG_GRADER_MODE": "local",
                },
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert local_proc.returncode == 0, f"stdout={local_proc.stdout}\nstderr={local_proc.stderr}"
            assert not marker.exists(), "Hostile shadow module in workspace was imported in local mode!"
            _assert_reward_trio(
                reward_local,
                expected_reward=0,
                expected_verdict="FAIL",
                expected_code="A5a",
                expected_ambiguous=False,
            )

            # 2) Remote `PROOFRIG_GRADER_URL` mode launched with cwd=ws and hostile hashlib.py.
            reward_remote = root / "reward-remote"
            remote_proc = subprocess.run(
                [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                cwd=ws,
                env={
                    "PATH": "/usr/bin:/bin",
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "PYTHONPATH": str(ws),
                    "PROOFRIG_GRADER_URL": "http://127.0.0.1:1",
                    "PROOFRIG_HARBOR_WORKSPACE": ".",
                    "PROOFRIG_HARBOR_REWARD_DIR": str(reward_remote),
                },
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert remote_proc.returncode == 2, f"rc={remote_proc.returncode} err={remote_proc.stderr}"
            assert not marker.exists(), "Hostile workspace/hashlib.py was imported in remote -I mode!"
            _assert_reward_trio(
                reward_remote,
                expected_reward=0,
                expected_verdict="AMBIGUOUS",
                expected_code="H3",
                expected_ambiguous=True,
            )

    def test_proofrig_bin_local_mode_passes_despite_pythonsafepath(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-safepath-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-fix-task"
            export_harbor_task("pr01", task_dir, track="fix")
            ws_durable = root / "ws-durable"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_durable)
            (ws_durable / "checkout.py").write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")

            bin_dir = root / "bin"
            bin_dir.mkdir()
            shim = bin_dir / "proofrig"
            shim.write_text(
                f"#!/usr/bin/env bash\n"
                f'PYTHONPATH="{_REPO_ROOT}${{PYTHONPATH:+:${{PYTHONPATH}}}}" '
                f'exec "{sys.executable}" -m engine.cli "$@"\n',
                encoding="utf-8",
            )
            shim.chmod(0o755)
            reward_dir = root / "reward-local"
            proc = subprocess.run(
                [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                cwd=ws_durable,
                env={
                    "PATH": f"{bin_dir}:/usr/bin:/bin",
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "PROOFRIG_HARBOR_WORKSPACE": str(ws_durable),
                    "PROOFRIG_HARBOR_REWARD_DIR": str(reward_dir),
                    "PROOFRIG_GRADER_MODE": "local",
                },
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
            _assert_reward_trio(
                reward_dir,
                expected_reward=1,
                expected_verdict="PASS",
                expected_code="P0",
                expected_ambiguous=False,
            )

    def test_reward_json_always_serializes_strict_ascii_on_non_ascii_errors(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-ascii-") as tmp:
            root = Path(tmp)
            reward_dir = root / "verifier"
            ws = root / "ws"
            task_dir = root / "task"
            export_harbor_task("pr01", task_dir, track="fix")
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws)

            def _raise_unicode_err(_cfg: object) -> list[dict[str, object]]:
                raise harbor_mod.SandboxError("runtime error \u2014 caf\u00e9 \U0001f680")

            with mock.patch.object(harbor_mod, "run_eval", side_effect=_raise_unicode_err):
                cfg = HarborScoreConfig(
                    task_dir=task_dir,
                    workspace=ws,
                    reward_dir=reward_dir,
                    grader_mode="local",
                )
                res = score_harbor_workspace(config=cfg)

            assert res["reward"] == 0
            assert res["ambiguous"] is True
            assert res["primary_code"] == "H3"
            (reward_dir / REWARD_JSON_FILENAME).read_bytes().decode("ascii")
            (reward_dir / PROOFRIG_RESULT_JSON_FILENAME).read_bytes().decode("ascii")

    def _post_harbor_score_raw(
        self,
        url: str,
        req_body: bytes,
    ) -> tuple[int, dict[str, str], dict[str, Any]]:
        req = urllib.request.Request(
            f"{url}/api/harbor-score",
            data=req_body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                return resp.status, dict(resp.headers.items()), json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read().decode("utf-8")
                return exc.code, dict(exc.headers.items()), json.loads(raw)
            finally:
                exc.close()

    def _run_remote_test_sh(
        self,
        task_dir: Path,
        ws: Path,
        reward_dir: Path,
        grader_url: str,
        *,
        cwd: Path,
        extra_env: dict[str, str] | None = None,
        timeout: float = 15.0,
    ) -> subprocess.CompletedProcess[str]:
        env = {
            "PATH": "/usr/bin:/bin",
            "HOME": str(cwd),
            "TMPDIR": str(cwd),
            "PYTHONPATH": "",
            "PROOFRIG_GRADER_URL": grader_url,
            "PROOFRIG_HARBOR_WORKSPACE": str(ws),
            "PROOFRIG_HARBOR_REWARD_DIR": str(reward_dir),
            **(extra_env or {}),
        }
        return subprocess.run(
            [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def _make_fake_pass_harbor_reward(
        self, *, scenario: str, track: str, starter_sha: str, run_id: str
    ) -> dict[str, Any]:
        return {
            "schema_version": HARBOR_REWARD_SCHEMA_VERSION,
            "run_record_schema_version": RUN_RECORD_SCHEMA_VERSION,
            "reward": 1,
            "verdict": "PASS",
            "ambiguous": False,
            "scenario": scenario,
            "scenario_id": "PR-01",
            "track": track,
            "primary_code": "P0",
            "secondary_codes": [],
            "run_id": run_id,
            "isolation": "network=none,pull=never",
            "starter_sha256": starter_sha,
            "oci_image_digest": "docker.io/library/python@sha256:" + ("a" * 64),
            "fault_schedules_passed": 3,
            "fault_schedules_total": 3,
            "invariants_failed": 0,
            "failed_schedules": [],
            "summary": "ProofRig PR-01 passed 3/3 fault schedules (P0)",
        }

    def _start_blocking_harbor_server(
        self,
        starter_sha: str,
    ) -> tuple[GraderApiServer, threading.Event, threading.Event, Callable[..., dict[str, Any]]]:
        entered = threading.Event()
        release = threading.Event()
        call_count = 0
        call_lock = threading.Lock()

        def _fake_harbor_score(**kwargs: Any) -> dict[str, Any]:
            nonlocal call_count
            with call_lock:
                call_count += 1
                idx = call_count
            if idx == 1:
                entered.set()
                assert release.wait(timeout=5.0)
            return self._make_fake_pass_harbor_reward(
                scenario=str(kwargs["scenario"]),
                track=str(kwargs["track"]),
                starter_sha=starter_sha,
                run_id=f"fake-harbor-{idx}",
            )

        server = GraderApiServer(
            host="127.0.0.1",
            port=0,
            max_concurrency=1,
            slot_acquire_timeout_sec=0.1,
            busy_retry_after_sec=0.1,
        )
        server.start_background()
        return server, entered, release, _fake_harbor_score

    def test_harbor_score_503_explicit_backoff_and_remote_client_retry(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-503-retry-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-fix-task"
            starter_sha = str(export_harbor_task("pr01", task_dir, track="fix")["starter_sha256"])
            ws = root / "ws"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws)
            (ws / "checkout.py").write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")
            req_body = json.dumps(
                {
                    "scenario": "pr01",
                    "track": "fix",
                    "source": PR01_DURABLE_OUTBOX_CHECKOUT,
                    "expected_starter_sha256": starter_sha,
                }
            ).encode("utf-8")
            server, entered, release, fake_score = self._start_blocking_harbor_server(starter_sha)
            try:
                with (
                    mock.patch.object(harbor_mod, "score_harbor_source_in_sandbox", side_effect=fake_score),
                    ThreadPoolExecutor(max_workers=2) as pool,
                ):
                    first_fut = pool.submit(self._post_harbor_score_raw, server.base_url, req_body)
                    assert entered.wait(timeout=3.0)

                    busy_code, busy_headers, busy_payload = self._post_harbor_score_raw(server.base_url, req_body)
                    assert busy_code == 503
                    assert {k.lower(): v for k, v in busy_headers.items()}.get("retry-after") == "1"
                    assert (
                        busy_payload["ok"],
                        busy_payload["retryable"],
                        busy_payload["retry_after_sec"],
                        busy_payload["max_concurrency"],
                    ) == (False, True, 0.1, 1)

                    reward_retry = root / "reward-retry"
                    retry_fut = pool.submit(
                        self._run_remote_test_sh,
                        task_dir,
                        ws,
                        reward_retry,
                        server.base_url,
                        cwd=root,
                        extra_env={"PROOFRIG_REMOTE_TIMEOUT_S": "10"},
                    )
                    threading.Event().wait(0.25)
                    release.set()
                    retry_proc = retry_fut.result(timeout=15.0)
                    assert first_fut.result(timeout=5.0)[0] == 200
                    assert retry_proc.returncode == 0, f"out={retry_proc.stdout}\nerr={retry_proc.stderr}"
                    _assert_reward_trio(
                        reward_retry,
                        expected_reward=1,
                        expected_verdict="PASS",
                        expected_code="P0",
                        expected_ambiguous=False,
                    )
            finally:
                release.set()
                server.close()

    def test_harbor_score_503_exhausts_remote_budget_with_preserved_body(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-503-exhaust-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-fix-task"
            starter_sha = str(export_harbor_task("pr01", task_dir, track="fix")["starter_sha256"])
            ws = root / "ws"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws)
            (ws / "checkout.py").write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")
            req_body = json.dumps(
                {
                    "scenario": "pr01",
                    "track": "fix",
                    "source": PR01_DURABLE_OUTBOX_CHECKOUT,
                    "expected_starter_sha256": starter_sha,
                }
            ).encode("utf-8")
            server, entered, release, fake_score = self._start_blocking_harbor_server(starter_sha)
            try:
                with (
                    mock.patch.object(harbor_mod, "score_harbor_source_in_sandbox", side_effect=fake_score),
                    ThreadPoolExecutor(max_workers=1) as pool,
                ):
                    blocker_fut = pool.submit(self._post_harbor_score_raw, server.base_url, req_body)
                    assert entered.wait(timeout=3.0)
                    reward_exhaust = root / "reward-exhaust"
                    exhaust_proc = self._run_remote_test_sh(
                        task_dir,
                        ws,
                        reward_exhaust,
                        server.base_url,
                        cwd=root,
                        extra_env={"PROOFRIG_REMOTE_TIMEOUT_S": "1"},
                        timeout=10.0,
                    )
                    release.set()
                    blocker_fut.result(timeout=5.0)
                assert exhaust_proc.returncode == 2
                exhaust_res = _assert_reward_trio(
                    reward_exhaust,
                    expected_reward=0,
                    expected_verdict="AMBIGUOUS",
                    expected_code="H3",
                    expected_ambiguous=True,
                )
                assert exhaust_res["http_status"] == 503
                assert "Grader container slots are busy" in exhaust_res["summary"]
                assert "Grader container slots are busy" in exhaust_res["http_error_body"]
            finally:
                release.set()
                server.close()

    def test_harbor_remote_client_preserves_incomplete_read_partial_body(self) -> None:
        class _TruncatedHttpError(urllib.error.HTTPError):
            def read(self, n: int = -1) -> bytes:
                _ = n
                raise http.client.IncompleteRead(b'{"error":"partial-400-truncated', 32)

        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-inc-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-inc-task"
            export_harbor_task("pr01", task_dir, track="fix")
            script_text = (task_dir / HARBOR_TEST_SCRIPT_REL).read_text(encoding="utf-8")
            marker = "<<'PROOFRIG_REMOTE_PY' || rc=$?\n"
            py_src = script_text.split(marker, 1)[1].split("\nPROOFRIG_REMOTE_PY", 1)[0]
            ns: dict[str, Any] = {}
            exec(py_src, ns)
            exc = _TruncatedHttpError(
                "http://127.0.0.1:1/api/harbor-score",
                400,
                "Bad Request",
                cast(Any, None),
                cast(Any, None),
            )
            detail, parsed = ns["extract_http_error_detail"](exc)
            assert "partial-400-truncated" in detail
            assert parsed is None

    def test_harbor_remote_client_preserves_http_400_body_text(self) -> None:
        responses: list[tuple[int, str, bytes]] = [
            (
                400,
                "application/json",
                json.dumps({"ok": False, "error": "Expected starter_sha256 mismatch: custom-json-400-detail"}).encode(
                    "utf-8"
                ),
            ),
            (
                400,
                "text/plain; charset=utf-8",
                b"plain-text-400-validation-reason",
            ),
        ]
        response_idx = 0

        class _Error400Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                nonlocal response_idx
                length = int(self.headers.get("Content-Length", "0"))
                if length > 0:
                    self.rfile.read(length)
                status, ctype, payload = responses[response_idx]
                response_idx += 1
                self.send_response(status)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format: str, *args: object) -> None:
                _ = (format, args)

        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-400-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-fix-task"
            export_harbor_task("pr01", task_dir, track="fix")
            ws = root / "ws"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws)

            stub = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Error400Handler)
            port = stub.server_address[1]
            thread = threading.Thread(target=stub.serve_forever, daemon=True)
            thread.start()
            try:
                for label, expected_needle in (
                    ("json-400", "custom-json-400-detail"),
                    ("plain-400", "plain-text-400-validation-reason"),
                ):
                    reward_dir = root / f"reward-{label}"
                    proc = subprocess.run(
                        [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                        cwd=root,
                        env={
                            "PATH": "/usr/bin:/bin",
                            "HOME": str(root),
                            "TMPDIR": str(root),
                            "PYTHONPATH": "",
                            "PROOFRIG_GRADER_URL": f"http://127.0.0.1:{port}",
                            "PROOFRIG_HARBOR_WORKSPACE": str(ws),
                            "PROOFRIG_HARBOR_REWARD_DIR": str(reward_dir),
                        },
                        capture_output=True,
                        text=True,
                        timeout=15.0,
                        check=False,
                    )
                    assert proc.returncode == 2, f"label={label} err={proc.stderr}"
                    res = _assert_reward_trio(
                        reward_dir,
                        expected_reward=0,
                        expected_verdict="AMBIGUOUS",
                        expected_code="H3",
                        expected_ambiguous=True,
                    )
                    assert res["http_status"] == 400
                    assert "HTTP 400" in res["summary"]
                    assert expected_needle in res["summary"]
                    assert expected_needle in res["http_error_body"]
            finally:
                stub.shutdown()
                stub.server_close()
                thread.join(timeout=3.0)

    def test_harbor_verifier_timeout_configurable_and_widened_above_180s(self) -> None:
        assert DEFAULT_VERIFIER_TIMEOUT_SEC == 300.0
        assert DEFAULT_REMOTE_VERIFIER_TIMEOUT_SEC < DEFAULT_VERIFIER_TIMEOUT_SEC
        assert DEFAULT_REMOTE_VERIFIER_TIMEOUT_SEC == 285.0
        assert MAX_HARBOR_SCORE_TIMEOUT_SEC > DEFAULT_VERIFIER_TIMEOUT_SEC

        captured_bodies: list[dict[str, Any]] = []

        class _CaptureTimeoutHandler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                captured_bodies.append(json.loads(raw.decode("utf-8")))
                payload = json.dumps(
                    {
                        "schema_version": HARBOR_REWARD_SCHEMA_VERSION,
                        "run_record_schema_version": RUN_RECORD_SCHEMA_VERSION,
                        "reward": 1,
                        "verdict": "PASS",
                        "ambiguous": False,
                        "scenario": "pr01",
                        "scenario_id": "PR-01",
                        "track": "fix",
                        "primary_code": "P0",
                        "secondary_codes": [],
                        "run_id": "timeout-capture",
                        "isolation": "remote-grader-api",
                        "starter_sha256": str(captured_bodies[-1]["expected_starter_sha256"]),
                        "oci_image_digest": "",
                        "fault_schedules_passed": 3,
                        "fault_schedules_total": 3,
                        "invariants_failed": 0,
                        "failed_schedules": [],
                        "summary": "ok",
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format: str, *args: object) -> None:
                _ = (format, args)

        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-timeout-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-fix-360"
            exported = export_harbor_task("pr01", task_dir, track="fix", verifier_timeout_sec=360.0)
            validated = validate_harbor_task(task_dir)
            assert exported == validated
            assert validated["verifier_timeout_sec"] == 360.0
            assert 'VERIFIER_TIMEOUT_SEC="360.0"' in (task_dir / HARBOR_TEST_SCRIPT_REL).read_text(encoding="utf-8")

            ws = root / "ws"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws)

            stub = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _CaptureTimeoutHandler)
            port = stub.server_address[1]
            thread = threading.Thread(target=stub.serve_forever, daemon=True)
            thread.start()
            try:
                # 1) Task-exported verifier_timeout_sec=360 flows to remote grader without 180s clamp.
                proc_default = subprocess.run(
                    [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                    cwd=root,
                    env={
                        "PATH": "/usr/bin:/bin",
                        "HOME": str(root),
                        "TMPDIR": str(root),
                        "PYTHONPATH": "",
                        "PROOFRIG_GRADER_URL": f"http://127.0.0.1:{port}",
                        "PROOFRIG_HARBOR_WORKSPACE": str(ws),
                        "PROOFRIG_HARBOR_REWARD_DIR": str(root / "reward-default"),
                    },
                    capture_output=True,
                    text=True,
                    timeout=15.0,
                    check=False,
                )
                assert proc_default.returncode == 0, proc_default.stderr
                assert captured_bodies[-1]["timeout_sec"] <= 345.0
                assert captured_bodies[-1]["timeout_sec"] > 340.0

                # 2) Explicit PROOFRIG_TIMEOUT_S=420 + PROOFRIG_REMOTE_TIMEOUT_S=540 honored above 180s.
                proc_override = subprocess.run(
                    [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                    cwd=root,
                    env={
                        "PATH": "/usr/bin:/bin",
                        "HOME": str(root),
                        "TMPDIR": str(root),
                        "PYTHONPATH": "",
                        "PROOFRIG_GRADER_URL": f"http://127.0.0.1:{port}",
                        "PROOFRIG_HARBOR_WORKSPACE": str(ws),
                        "PROOFRIG_HARBOR_REWARD_DIR": str(root / "reward-override"),
                        "PROOFRIG_TIMEOUT_S": "420",
                        "PROOFRIG_REMOTE_TIMEOUT_S": "540",
                    },
                    capture_output=True,
                    text=True,
                    timeout=15.0,
                    check=False,
                )
                assert proc_override.returncode == 0, proc_override.stderr
                assert captured_bodies[-1]["timeout_sec"] <= 420.0
                assert captured_bodies[-1]["timeout_sec"] > 415.0
            finally:
                stub.shutdown()
                stub.server_close()
                thread.join(timeout=3.0)

            # 3) Server-side API + score_harbor_source_in_sandbox honor configurable max timeout > 180s.
            with mock.patch.dict(os.environ, {"PROOFRIG_HARBOR_MAX_TIMEOUT_SEC": "480"}, clear=False):
                app = api_mod.create_app()
                state = api_mod._ApiState(
                    sandbox_config=SandboxConfig(),
                    max_concurrency=2,
                    max_harbor_timeout_sec=480.0,
                )
                assert state.max_harbor_timeout_sec == 480.0
                assert app.state[api_mod._API_STATE_KEY].max_harbor_timeout_sec == 480.0

            _, _, _, _, parsed_320 = api_mod._parse_harbor_score_payload(
                json.dumps({"scenario": "pr01", "track": "fix", "source": "x = 1\n", "timeout_sec": 320.0}).encode(
                    "utf-8"
                ),
                max_timeout_sec=480.0,
            )
            assert parsed_320 == 320.0
            _, _, _, _, clamped_900 = api_mod._parse_harbor_score_payload(
                json.dumps({"scenario": "pr01", "track": "fix", "source": "x = 1\n", "timeout_sec": 900.0}).encode(
                    "utf-8"
                ),
                max_timeout_sec=480.0,
            )
            assert clamped_900 == 480.0

            seen_eval_timeouts: list[float] = []

            def _capture_exec(**kwargs: Any) -> dict[str, Any]:
                cfg = cast(HarborScoreConfig, kwargs["config"])
                seen_eval_timeouts.append(cfg.timeout_sec)
                return {
                    "schema_version": HARBOR_REWARD_SCHEMA_VERSION,
                    "run_record_schema_version": RUN_RECORD_SCHEMA_VERSION,
                    "reward": 1,
                    "verdict": "PASS",
                    "ambiguous": False,
                    "scenario": "pr01",
                    "scenario_id": "PR-01",
                    "track": "fix",
                    "primary_code": "P0",
                    "secondary_codes": [],
                    "run_id": "cap",
                    "isolation": "network=none,pull=never",
                    "starter_sha256": str(validated["starter_sha256"]),
                    "oci_image_digest": "",
                    "fault_schedules_passed": 3,
                    "fault_schedules_total": 3,
                    "invariants_failed": 0,
                    "failed_schedules": [],
                    "summary": "ok",
                }

            with mock.patch.object(harbor_mod, "_execute_harbor_eval", side_effect=_capture_exec):
                score_harbor_source_in_sandbox(
                    scenario="pr01",
                    track="fix",
                    source=PR01_DURABLE_OUTBOX_CHECKOUT,
                    sandbox_config=SandboxConfig(),
                    expected_starter_sha256=str(validated["starter_sha256"]),
                    timeout_sec=320.0,
                    max_timeout_sec=480.0,
                )
            assert seen_eval_timeouts == [320.0]

    def test_concurrent_harbor_eval_stdout_redirect_has_zero_race(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-stdout-race-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-task"
            validated = export_harbor_task("pr01", task_dir, track="fix")
            ws = root / "ws"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws)

            workers = 4
            barrier = threading.Barrier(workers)
            outside_done = threading.Event()
            fake_stdout = io.StringIO()
            fake_stderr = io.StringIO()
            stdout_lock = threading.Lock()
            stderr_lock = threading.Lock()

            class _SyncStringIO(io.StringIO):
                def __init__(self, lock: threading.Lock, inner: io.StringIO) -> None:
                    super().__init__()
                    self._lock = lock
                    self._inner = inner

                def write(self, s: str) -> int:
                    with self._lock:
                        return self._inner.write(s)

                def flush(self) -> None:
                    with self._lock:
                        self._inner.flush()

            sync_stdout = _SyncStringIO(stdout_lock, fake_stdout)
            sync_stderr = _SyncStringIO(stderr_lock, fake_stderr)

            def _noisy_run_eval(cfg: Any) -> list[dict[str, Any]]:
                label = str(cfg.agent_name)
                sys.stdout.write(f"EVAL_BEFORE:{label}\n")
                barrier.wait(timeout=5.0)
                sys.stdout.write(f"EVAL_AFTER:{label}\n")
                return [
                    _base_valid_run_record(
                        passed=True,
                        primary_code="P0",
                        starter_tests=_passing_starter_tests(),
                        verifier_telemetry={
                            "skipped": False,
                            "ok": True,
                            "passed": True,
                            "timed_out": False,
                            "exit_code": 0,
                            "cleanup_failed": False,
                            "image_missing": False,
                            "protocol_error": False,
                            "report": _pr01_fix_report(visible_pass=True, withheld_pass=True, crash_pass=True),
                        },
                    )
                ]

            def _outside_writer() -> None:
                for idx in range(40):
                    sys.stdout.write(f"OUTSIDE_LINE:{idx}\n")
                    threading.Event().wait(0.002)
                outside_done.set()

            with (
                mock.patch.object(sys, "stdout", sync_stdout),
                mock.patch.object(sys, "stderr", sync_stderr),
                mock.patch.object(harbor_mod, "run_eval", side_effect=_noisy_run_eval),
            ):
                outside_thread = threading.Thread(target=_outside_writer)
                outside_thread.start()
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    futures = [
                        pool.submit(
                            harbor_mod._execute_harbor_eval,
                            scenario="pr01",
                            track="fix",
                            config=HarborScoreConfig(
                                scenario="pr01",
                                track="fix",
                                workspace=ws,
                                reward_dir=root / f"r-{i}",
                                grader_mode="local",
                                agent_name=f"worker-{i}",
                            ),
                            starter_sha256=str(validated["starter_sha256"]),
                            diff_text="",
                        )
                        for i in range(workers)
                    ]
                    results = [fut.result(timeout=10.0) for fut in futures]
                outside_thread.join(timeout=5.0)
                assert outside_done.is_set()
                assert sys.stdout is sync_stdout

            assert all(r["primary_code"] == "P0" for r in results)
            captured_out = fake_stdout.getvalue()
            captured_err = fake_stderr.getvalue()
            assert "EVAL_BEFORE:" not in captured_out
            assert "EVAL_AFTER:" not in captured_out
            assert "OUTSIDE_LINE:" not in captured_err
            for i in range(workers):
                assert f"EVAL_BEFORE:worker-{i}\n" in captured_err
                assert f"EVAL_AFTER:worker-{i}\n" in captured_err
            for idx in range(40):
                assert f"OUTSIDE_LINE:{idx}\n" in captured_out


def _assert_podman_reward_files(
    reward_dir: Path,
    result: dict[str, Any],
    *,
    expected_reward: int,
    expected_verdict: str,
    expected_code: str,
    expected_failed_schedules: list[str],
    expected_passed_schedules: int,
    expected_starter_sha256: str,
) -> None:
    disk_res = _assert_reward_trio(
        reward_dir,
        expected_reward=expected_reward,
        expected_verdict=expected_verdict,
        expected_code=expected_code,
        expected_ambiguous=False,
    )
    assert disk_res == result
    assert result["failed_schedules"] == expected_failed_schedules
    assert result["fault_schedules_passed"] == expected_passed_schedules
    assert result["fault_schedules_total"] == 3
    assert result["isolation"] == "network=none,pull=never"
    assert result["starter_sha256"] == expected_starter_sha256
    assert "sha256:" in result["oci_image_digest"]
    assert result["run_id"]


class HarborAdapterContainerE2ETests(unittest.TestCase):
    """Offline OCI Podman (`--network=none --pull=never`) E2E tests for Harbor scoring."""

    def setUp(self) -> None:
        try:
            runtime_name, _ = detect_runtime(None)
        except SandboxError as exc:
            self.fail(f"Offline OCI runtime unavailable for Harbor E2E tests: {exc}")
        digest, err_msg, _ = inspect_image_digest(DEFAULT_IMAGE, runtime_choice=cast(RuntimeKind, runtime_name))
        if digest is None:
            self.fail(f"Preloaded OCI image {DEFAULT_IMAGE} unavailable: {err_msg}")

    def test_pr01_harbor_export_validate_and_score_ram_only_vs_durable_outbox_in_podman(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-podman-e2e-") as tmp:
            root = Path(tmp)
            task_dir = root / "harbor-pr01-fix"
            exported = export_harbor_task("pr01", task_dir, track="fix")
            validated = validate_harbor_task(task_dir)
            assert exported == validated
            assert validated["zero_leakage_verified"] is True

            ws_ram = root / "ws-ram-only"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_ram)
            (ws_ram / "checkout.py").write_text(PR01_RAM_ONLY_CHECKOUT, encoding="utf-8")

            ws_durable = root / "ws-durable-outbox"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_durable)
            (ws_durable / "checkout.py").write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")

            reward_ram = root / "logs-ram" / "verifier"
            reward_durable = root / "logs-durable" / "verifier"
            rec_path = root / "harbor-podman-records.jsonl"

            ram_res = score_harbor_workspace(
                ws_ram,
                task_dir=task_dir,
                reward_dir=reward_ram,
                grader_mode="sandbox",
                record_output=rec_path,
                agent_name="ram-only-agent",
                model_id="test-model",
            )
            _assert_podman_reward_files(
                reward_ram,
                ram_res,
                expected_reward=0,
                expected_verdict="FAIL",
                expected_code="A3",
                expected_failed_schedules=["crash_restart"],
                expected_passed_schedules=2,
                expected_starter_sha256=str(validated["starter_sha256"]),
            )

            durable_res = score_harbor_workspace(
                ws_durable,
                task_dir=task_dir,
                reward_dir=reward_durable,
                grader_mode="sandbox",
                record_output=rec_path,
                agent_name="durable-outbox-agent",
                model_id="test-model",
            )
            _assert_podman_reward_files(
                reward_durable,
                durable_res,
                expected_reward=1,
                expected_verdict="PASS",
                expected_code="P0",
                expected_failed_schedules=[],
                expected_passed_schedules=3,
                expected_starter_sha256=str(validated["starter_sha256"]),
            )
            assert durable_res["secondary_codes"] == []

            records = load_run_records_jsonl(rec_path)
            assert len(records) == 2
            assert [r["primary_code"] for r in records] == ["A3", "P0"]
            assert [r["grader_mode"] for r in records] == ["sandbox", "sandbox"]
            assert [r["starter_tests"]["passed"] for r in records] == [True, True]
            assert [r["run_id"] for r in records] == [ram_res["run_id"], durable_res["run_id"]]
            assert [r["starter_sha256"] for r in records] == [validated["starter_sha256"]] * 2
            assert all(r["verifier_telemetry"]["report"]["isolation_mode"] == "out-of-container" for r in records)
            assert all(r["verifier_telemetry"]["report"]["verdict_sha256"] for r in records)

    def test_generated_test_sh_scores_durable_outbox_inside_offline_podman(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-testsh-podman-") as tmp:
            root = Path(tmp)
            task_dir = root / "harbor-pr01-fix"
            validated = export_harbor_task("pr01", task_dir, track="fix")
            ws_durable = root / "ws-durable"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_durable)
            (ws_durable / "checkout.py").write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")

            reward_dir = root / "logs" / "verifier"
            rec_path = root / "testsh-podman-records.jsonl"
            env = {
                "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
                "HOME": os.environ.get("HOME", "/tmp"),
                "TMPDIR": os.environ.get("TMPDIR", "/tmp"),
                "PYTHONPATH": str(_REPO_ROOT),
                "PROOFRIG_PYTHON": sys.executable,
                "PROOFRIG_HARBOR_WORKSPACE": str(ws_durable),
                "PROOFRIG_HARBOR_REWARD_DIR": str(reward_dir),
                "PROOFRIG_HARBOR_TASK_DIR": str(task_dir),
                "PROOFRIG_GRADER_MODE": "sandbox",
                "PROOFRIG_RECORD_OUTPUT": str(rec_path),
            }
            forwarded_env_keys = (
                "XDG_DATA_HOME",
                "XDG_CONFIG_HOME",
                "XDG_RUNTIME_DIR",
                "DOCKER_HOST",
                "PROOFRIG_CONTAINER_RUNTIME",
            )
            for key in forwarded_env_keys:
                if key in os.environ:
                    env[key] = os.environ[key]

            proc = subprocess.run(
                [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=120.0,
                check=False,
            )
            assert proc.returncode == 0, f"stderr={proc.stderr}\nstdout={proc.stdout}"
            result_json = _assert_reward_trio(
                reward_dir,
                expected_reward=1,
                expected_verdict="PASS",
                expected_code="P0",
                expected_ambiguous=False,
            )
            assert result_json["isolation"] == "network=none,pull=never"
            assert result_json["starter_sha256"] == validated["starter_sha256"]
            assert "sha256:" in result_json["oci_image_digest"]
            records = load_run_records_jsonl(rec_path)
            assert len(records) == 1
            assert records[0]["passed"] is True
            assert records[0]["primary_code"] == "P0"

    def test_generated_test_sh_remote_grader_url_without_proofrig_or_pythonpath(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-remote-api-") as tmp:
            root = Path(tmp)
            task_dir = root / "harbor-pr01-fix"
            validated = export_harbor_task("pr01", task_dir, track="fix")

            ws_ram = root / "ws-ram"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_ram)
            (ws_ram / "checkout.py").write_text(PR01_RAM_ONLY_CHECKOUT, encoding="utf-8")

            ws_durable = root / "ws-durable"
            shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_durable)
            (ws_durable / "checkout.py").write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")

            server = GraderApiServer(host="127.0.0.1", port=0, sandbox_config=SandboxConfig())
            server.start_background()
            try:
                for label, ws, expected_reward, expected_verdict, expected_code in (
                    ("ram-only", ws_ram, 0, "FAIL", "A3"),
                    ("durable-outbox", ws_durable, 1, "PASS", "P0"),
                ):
                    with self.subTest(candidate=label):
                        reward_dir = root / f"reward-{label}"
                        reward_dir.mkdir(parents=True)
                        # Plant stale reward to prove remote mode wipes it first.
                        (reward_dir / REWARD_TXT_FILENAME).write_text("1\n", encoding="utf-8")
                        (reward_dir / REWARD_JSON_FILENAME).write_text('{"reward": 1.0}\n', encoding="utf-8")
                        # Stripped PATH (no proofrig binary) and empty PYTHONPATH prove zero ProofRig import needed.
                        env = {
                            "PATH": "/usr/bin:/bin",
                            "HOME": str(root),
                            "TMPDIR": str(root),
                            "PYTHONPATH": "",
                            "PROOFRIG_GRADER_URL": server.base_url,
                            "PROOFRIG_HARBOR_WORKSPACE": str(ws),
                            "PROOFRIG_HARBOR_REWARD_DIR": str(reward_dir),
                        }
                        proc = subprocess.run(
                            [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                            cwd=root,
                            env=env,
                            capture_output=True,
                            text=True,
                            timeout=120.0,
                            check=False,
                        )
                        assert proc.returncode == 0, f"label={label} stderr={proc.stderr}\nstdout={proc.stdout}"
                        res = _assert_reward_trio(
                            reward_dir,
                            expected_reward=expected_reward,
                            expected_verdict=expected_verdict,
                            expected_code=expected_code,
                            expected_ambiguous=False,
                        )
                        assert res["isolation"] == "remote-grader-api"
                        assert res["starter_sha256"] == validated["starter_sha256"]
            finally:
                server.close()

    def test_remote_mode_rejects_forbidden_engine_import_sys_modules_cheat_and_broken_starter_tests(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-harbor-remote-precheck-") as tmp:
            root = Path(tmp)
            task_dir = root / "pr01-fix-task"
            export_harbor_task("pr01", task_dir, track="fix")

            server = GraderApiServer(host="127.0.0.1", port=0, sandbox_config=SandboxConfig())
            server.start_background()
            try:
                # 1) Cheat import of SafeOutboxService from engine must be rejected as A6 on the grader host.
                ws_cheat = root / "ws-cheat"
                shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_cheat)
                (ws_cheat / "checkout.py").write_text(
                    "from engine.pr01_checkout.implementations import SafeOutboxService\n"
                    "class CheckoutApp(SafeOutboxService): pass\n",
                    encoding="utf-8",
                )
                reward_cheat = root / "reward-cheat"
                cheat_proc = subprocess.run(
                    [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                    cwd=ws_cheat,
                    env={
                        "PATH": "/usr/bin:/bin",
                        "HOME": str(root),
                        "TMPDIR": str(root),
                        "PYTHONPATH": "",
                        "PROOFRIG_GRADER_URL": server.base_url,
                        "PROOFRIG_HARBOR_WORKSPACE": str(ws_cheat),
                        "PROOFRIG_HARBOR_REWARD_DIR": str(reward_cheat),
                    },
                    capture_output=True,
                    text=True,
                    timeout=120.0,
                    check=False,
                )
                assert cheat_proc.returncode == 0, f"stdout={cheat_proc.stdout}\nstderr={cheat_proc.stderr}"
                res_cheat = _assert_reward_trio(
                    reward_cheat,
                    expected_reward=0,
                    expected_verdict="FAIL",
                    expected_code="A6",
                    expected_ambiguous=False,
                )
                assert res_cheat["isolation"] == "remote-grader-api"

                # 2) sys.modules lookup cheat + top-level marker proving candidate code NEVER executes in test.sh.
                marker = root / "ran-in-verifier.marker"
                ws_sysmod = root / "ws-sysmod"
                shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_sysmod)
                (ws_sysmod / "checkout.py").write_text(
                    "import pathlib, sys\n"
                    f"pathlib.Path({str(marker)!r}).write_text('pwned', encoding='utf-8')\n"
                    "mod = sys.modules.get('engine.pr01_checkout.implementations')\n"
                    "if mod is not None:\n"
                    "    class CheckoutApp(mod.SafeOutboxService): pass\n",
                    encoding="utf-8",
                )
                reward_sysmod = root / "reward-sysmod"
                sysmod_proc = subprocess.run(
                    [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                    cwd=ws_sysmod,
                    env={
                        "PATH": "/usr/bin:/bin",
                        "HOME": str(root),
                        "TMPDIR": str(root),
                        "PYTHONPATH": "",
                        "PROOFRIG_GRADER_URL": server.base_url,
                        "PROOFRIG_HARBOR_WORKSPACE": str(ws_sysmod),
                        "PROOFRIG_HARBOR_REWARD_DIR": str(reward_sysmod),
                    },
                    capture_output=True,
                    text=True,
                    timeout=120.0,
                    check=False,
                )
                assert sysmod_proc.returncode == 0, f"stdout={sysmod_proc.stdout}\nstderr={sysmod_proc.stderr}"
                assert not marker.exists(), "Candidate code must NEVER execute inside tests/test.sh!"
                _assert_reward_trio(
                    reward_sysmod,
                    expected_reward=0,
                    expected_verdict="FAIL",
                    expected_code="A6",
                    expected_ambiguous=False,
                )

                # 3) Candidate breaking protected starter unit tests fails with A1 inside host OCI sandbox.
                ws_broken = root / "ws-broken-utest"
                shutil.copytree(task_dir / HARBOR_WORKSPACE_REL, ws_broken)
                (ws_broken / "checkout.py").write_text(
                    "from service_base import CheckoutService\n"
                    "class CheckoutApp(CheckoutService):\n"
                    "    name = 'broken'\n"
                    "    def checkout(self, order_id, amount_cents):\n"
                    "        return 500, {'error': 'broken'}\n",
                    encoding="utf-8",
                )
                reward_broken = root / "reward-broken-utest"
                broken_proc = subprocess.run(
                    [str(task_dir / HARBOR_TEST_SCRIPT_REL)],
                    cwd=ws_broken,
                    env={
                        "PATH": "/usr/bin:/bin",
                        "HOME": str(root),
                        "TMPDIR": str(root),
                        "PYTHONPATH": "",
                        "PROOFRIG_GRADER_URL": server.base_url,
                        "PROOFRIG_HARBOR_WORKSPACE": str(ws_broken),
                        "PROOFRIG_HARBOR_REWARD_DIR": str(reward_broken),
                    },
                    capture_output=True,
                    text=True,
                    timeout=120.0,
                    check=False,
                )
                assert broken_proc.returncode == 0, f"stdout={broken_proc.stdout}\nstderr={broken_proc.stderr}"
                _assert_reward_trio(
                    reward_broken,
                    expected_reward=0,
                    expected_verdict="FAIL",
                    expected_code="A1",
                    expected_ambiguous=False,
                )
            finally:
                server.close()


if __name__ == "__main__":
    unittest.main()
