"""Public open-vs-withheld git repository exporter and fail-closed leakage verifier."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from engine.api import normalize_scenario_id
from engine.pack import (
    PACK_SCHEMA_VERSION,
    SCENARIO_PACK_SPECS,
    _replace_directory_from_stage,
    export_open_pack,
    pack_v1_json_schema,
    scenario_implementations,
    validate_open_pack,
)
from engine.run_record import RUN_RECORD_SCHEMA_VERSION, TAXONOMY_ORDER
from engine.sandbox.runtime import SandboxValidationError, ScenarioId

PUBLIC_RELEASE_SCHEMA_VERSION = "proofrig-public-release/v1"
RELEASE_MANIFEST_FILENAME = "release-manifest.json"
REPORT_TEMPLATE_REL_PATH = "docs/research-release-1-report-template.md"
_SOURCE_REPORT_TEMPLATE_REL = Path("docs") / "venture" / "research-release-1-report-template.md"

_ALLOWED_TOP_LEVEL_ENTRIES = frozenset({"README.md", RELEASE_MANIFEST_FILENAME, "packs", "schemas", "docs", ".git"})
_FORBIDDEN_PATH_FRAGMENTS: tuple[str, ...] = (
    "withheld",
    "grader.py",
    "implementations.py",
    "worker.py",
    ".env",
    "id_rsa",
    ".pem",
    ".key",
)
_STATIC_FORBIDDEN_LEAK_TOKENS: tuple[str, ...] = (
    "proofrig-pack-withheld/v1",
    "withheld-manifest.json",
    "withheld_schedules",
    "defective_mutants",
    "valid_architectures",
    "withheld_eval",
    "withheld_mixed_burst",
    "withheld_cancel_storm",
    "withheld_bandwidth_straggler",
    "withheld_crash_restart",
    "crash_restart",
    "/work/engine",
    "engine/pr01_checkout/grader.py",
    "engine/pr02_llm_batcher/grader.py",
    "engine/pr03_checkpoint_fanout/grader.py",
    "engine/sandbox/worker.py",
    "grade_spec_across_mutants",
    "Complete_Durable_Spec",
    "Complete_Serving_Spec",
    "Complete_Fanout_Spec",
    "Ablation_",
    "BitFlipFault",
    "CrashInjectRule",
    "NodeCrashError",
    "torn_zero_tail",
    "_select_bit_flip",
    "payment_outbox",
    "saga_journal",
    "expected_safe",
    "SafeOutboxService",
    "AsyncSagaService",
    "PipelinedTreeAtomicFanout",
    "BitfieldSwarmAtomicFanout",
)
_SECRET_AND_PATH_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("anthropic_key", re.compile(r"sk-ant-[A-Za-z0-9_-]{10,}")),
    ("openai_key", re.compile(r"sk-(?:proj-|live-)?[A-Za-z0-9_-]{20,}")),
    ("google_api_key", re.compile(r"AIzaSy[A-Za-z0-9_-]{20,}")),
    ("github_token", re.compile(r"(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})")),
    ("aws_access_key", re.compile(r"AKIA[0-9A-Z]{16}")),
    ("private_key_pem", re.compile(r"BEGIN (?:RSA |OPENSSH |EC )?PRIVATE KEY")),
    ("host_home_path", re.compile(r"(?:/home/[A-Za-z0-9._-]+/|/Users/[A-Za-z0-9._-]+/)")),
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _all_forbidden_leak_tokens() -> tuple[str, ...]:
    tokens = set(_STATIC_FORBIDDEN_LEAK_TOKENS)
    for sid in SCENARIO_PACK_SPECS:
        defective, valid = scenario_implementations(sid)
        tokens.update(defective)
        tokens.update(valid)
    return tuple(sorted(tokens))


def run_record_v1_json_schema() -> dict[str, Any]:
    """Return the public JSON Schema (draft 2020-12) for `run-record/v1` JSONL records."""
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "ProofRig Evaluation Run Record (run-record/v1)",
        "type": "object",
        "required": [
            "schema_version",
            "run_id",
            "trial_index",
            "trials_total",
            "timestamp_utc",
            "scenario",
            "track",
            "status",
            "incomplete_reason",
            "passed",
            "primary_code",
            "secondary_codes",
            "proofrig_commit_sha",
            "pack_schema_version",
            "starter_sha256",
            "grader_mode",
            "usage_mode",
            "container_runtime",
            "oci_image",
            "oci_image_digest",
            "coding_network_policy",
            "agent_name",
            "model_id",
            "reasoning_effort",
            "agent_command",
            "agent_exit_code",
            "agent_timed_out",
            "turns",
            "max_turns",
            "tool_calls",
            "input_tokens",
            "cached_input_tokens",
            "output_tokens",
            "cost_known",
            "cost_usd",
            "max_cost_usd",
            "max_total_cost_usd",
            "cumulative_cost_usd",
            "cumulative_cost_complete",
            "patch_diff",
            "changed_files",
            "tamper_findings",
            "starter_tests",
            "verifier_telemetry",
            "host_load_avg",
            "host_cpu_count",
            "agent_wall_time_ms",
            "starter_tests_wall_time_ms",
            "grade_wall_time_ms",
            "total_wall_time_ms",
        ],
        "properties": {
            "schema_version": {"const": RUN_RECORD_SCHEMA_VERSION},
            "pack_schema_version": {"const": PACK_SCHEMA_VERSION},
            "scenario": {"enum": list(SCENARIO_PACK_SPECS.keys())},
            "track": {"enum": ["fix", "spec"]},
            "status": {"enum": ["completed", "incomplete"]},
            "passed": {"type": "boolean"},
            "primary_code": {"enum": list(TAXONOMY_ORDER)},
            "secondary_codes": {"type": "array", "items": {"enum": list(TAXONOMY_ORDER)}},
            "cost_gbp": {"type": ["number", "null"], "minimum": 0},
            "max_total_cost_gbp": {"type": ["number", "null"], "exclusiveMinimum": 0},
            "cumulative_cost_gbp": {"type": ["number", "null"], "minimum": 0},
            "cumulative_cost_gbp_complete": {"type": "boolean"},
            "transcript_path": {"type": ["string", "null"]},
            "transcript_sha256": {"type": ["string", "null"], "pattern": "^[0-9a-f]{64}$"},
            "egress_blocked_count": {"type": "integer", "minimum": 0},
            "coding_egress_endpoints": {"type": "array", "items": {"type": "string"}},
        },
    }


def _render_public_readme(scenario_rows: list[tuple[ScenarioId, str, str]]) -> str:
    table_lines = "\n".join(f"| `{sid}` | {title} | `packs/{sid}` | `{sha}` |" for sid, title, sha in scenario_rows)
    return f"""\
# ProofRig public open release

This repository contains the verified open starter packs, public contracts, public JSON schemas,
and the Research Release #1 report template. Private evaluation code, fault schedules, and
mutant suites are excluded from this repository and its Git history.

## Included scenarios

| Scenario | Title | Open pack path | Starter SHA-256 |
|---|---|---|---|
{table_lines}

## Contents

- `packs/<scenario>/`: verified `proofrig-pack/v1` open starter repository and public Track A and Track B contracts.
- `schemas/proofrig-pack-v1.schema.json`: JSON Schema for open pack manifests.
- `schemas/run-record-v1.schema.json`: JSON Schema for evaluation run records.
- `{REPORT_TEMPLATE_REL_PATH}`: Research Release #1 report template, Wilson 95% intervals, and disclosures.
- `{RELEASE_MANIFEST_FILENAME}`: SHA-256 inventory covering every file in this repository.

## Single-container local grading disclosure

Research Release #1 grades submissions inside a single local offline OCI container (`--network=none`,
`--pull=never`, pinned immutable image digest). Confidentiality and verdict-integrity isolation are
not out-of-container in this release. To compensate, a human engineer audits 100% of passing and
failing diffs and per-turn tool transcripts before publication. A trusted out-of-container verifier
is required before certified benchmarks or commercial lab delivery.
"""


def _scan_bytes_for_public_leakage(rel_posix: str, raw: bytes, forbidden_tokens: tuple[str, ...]) -> None:
    filtered = raw.replace(b"is_crash_restart", b"")
    for token in forbidden_tokens:
        if token.encode("utf-8") in filtered:
            raise SandboxValidationError(f"Public release leakage detected: forbidden token {token!r} in {rel_posix}")
    text = raw.decode("utf-8", errors="ignore")
    for label, pattern in _SECRET_AND_PATH_PATTERNS:
        if pattern.search(text):
            raise SandboxValidationError(f"Public release leakage detected: {label} pattern matched in {rel_posix}")


def _verify_git_boundary(root: Path) -> None:
    git_dir = root / ".git"
    if not git_dir.exists():
        return
    if git_dir.is_symlink() or not git_dir.is_dir():
        raise SandboxValidationError(f"Public release .git must be a real directory: {git_dir}")
    count_proc = subprocess.run(
        ["git", "-C", str(root), "rev-list", "--count", "HEAD"],
        capture_output=True,
        text=True,
        timeout=10.0,
        check=False,
    )
    if count_proc.returncode != 0 or count_proc.stdout.strip() != "1":
        raise SandboxValidationError(
            f"Public release git repo must have exactly 1 clean commit (zero prior history), got {count_proc.stdout!r}."
        )
    remote_proc = subprocess.run(
        ["git", "-C", str(root), "remote"],
        capture_output=True,
        text=True,
        timeout=10.0,
        check=False,
    )
    if remote_proc.returncode != 0 or remote_proc.stdout.strip():
        raise SandboxValidationError("Public release git repo must not configure private remotes.")
    status_proc = subprocess.run(
        ["git", "-C", str(root), "status", "--porcelain"],
        capture_output=True,
        text=True,
        timeout=10.0,
        check=False,
    )
    if status_proc.returncode != 0 or status_proc.stdout.strip():
        raise SandboxValidationError(f"Public release git working tree is dirty: {status_proc.stdout!r}")


def _scan_public_tree_files(root: Path, forbidden_tokens: tuple[str, ...]) -> dict[str, str]:
    actual_files: dict[str, str] = {}
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root)
        if rel.parts[0] == ".git":
            continue
        if ".git" in rel.parts:
            raise SandboxValidationError(f"Nested .git directory forbidden in public release tree: {rel.as_posix()}")
        if path.is_symlink():
            raise SandboxValidationError(f"Symlink forbidden in public release tree: {rel.as_posix()}")
        rel_posix = rel.as_posix()
        lowered = rel_posix.lower()
        for fragment in _FORBIDDEN_PATH_FRAGMENTS:
            if fragment in lowered:
                raise SandboxValidationError(f"Forbidden filename/path fragment {fragment!r} in {rel_posix}")
        if "__pycache__" in rel.parts or path.suffix == ".pyc":
            raise SandboxValidationError(f"Python bytecode forbidden in public release tree: {rel_posix}")
        if path.is_file():
            raw = path.read_bytes()
            _scan_bytes_for_public_leakage(rel_posix, raw, forbidden_tokens)
            actual_files[rel_posix] = _sha256_bytes(raw)
    return actual_files


def _validate_public_manifest(root: Path, actual_files: dict[str, str]) -> dict[str, Any]:
    manifest_path = root / RELEASE_MANIFEST_FILENAME
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SandboxValidationError(f"Malformed {RELEASE_MANIFEST_FILENAME}: {exc}") from exc
    if not isinstance(manifest, dict):
        raise SandboxValidationError(f"{RELEASE_MANIFEST_FILENAME} must be a JSON object.")
    if manifest.get("schema_version") != PUBLIC_RELEASE_SCHEMA_VERSION:
        raise SandboxValidationError(f"Unexpected schema_version: {manifest.get('schema_version')!r}")
    if manifest.get("split") != "public-open" or manifest.get("zero_leakage_verified") is not True:
        raise SandboxValidationError(
            "Public release manifest must declare split='public-open' and zero_leakage_verified=true."
        )

    scenarios_raw = manifest.get("scenarios")
    if not isinstance(scenarios_raw, list) or not scenarios_raw or not all(isinstance(s, str) for s in scenarios_raw):
        raise SandboxValidationError("Public release manifest must list at least one scenario.")

    packs_root = root / "packs"
    actual_pack_dirs = sorted(p.name for p in packs_root.iterdir() if p.is_dir())
    if sorted(scenarios_raw) != actual_pack_dirs:
        raise SandboxValidationError(f"Public release packs {actual_pack_dirs} do not match manifest {scenarios_raw}.")

    manifest_starters = manifest.get("starter_sha256_by_scenario")
    if not isinstance(manifest_starters, dict):
        raise SandboxValidationError("Public release manifest missing starter_sha256_by_scenario mapping.")
    for sid in scenarios_raw:
        if sid not in SCENARIO_PACK_SPECS:
            raise SandboxValidationError(
                f"Public release scenario {sid!r} is not in public reference registry {sorted(SCENARIO_PACK_SPECS)}."
            )
        open_manifest = validate_open_pack(packs_root / sid, allow_private=False)
        if open_manifest.get("split_classification") != "public-reference":
            raise SandboxValidationError(
                f"Public release scenario {sid!r} must declare split_classification='public-reference'."
            )
        if manifest_starters.get(sid) != open_manifest["starter_sha256"]:
            raise SandboxValidationError(f"Starter SHA-256 mismatch for scenario {sid!r} in public release manifest.")

    expected_files = {k: v for k, v in actual_files.items() if k != RELEASE_MANIFEST_FILENAME}
    if manifest.get("files") != expected_files:
        raise SandboxValidationError("Public release file checksum inventory does not match files on disk.")
    return manifest


def verify_public_release_tree(root: Path) -> dict[str, Any]:
    """Validate a public open release tree fail-closed against leakage, tampering, and history bleed."""
    if not root.is_dir() or root.is_symlink():
        raise SandboxValidationError(f"Public release root does not exist or is a symlink: {root}")

    top_entries = {item.name for item in root.iterdir()}
    unexpected_top = sorted(top_entries - _ALLOWED_TOP_LEVEL_ENTRIES)
    if unexpected_top:
        raise SandboxValidationError(f"Public release contains unexpected top-level entries: {unexpected_top}")
    required_top = {"README.md", RELEASE_MANIFEST_FILENAME, "packs", "schemas", "docs"}
    missing_top = sorted(required_top - top_entries)
    if missing_top:
        raise SandboxValidationError(f"Public release missing required top-level entries: {missing_top}")

    forbidden_tokens = _all_forbidden_leak_tokens()
    actual_files = _scan_public_tree_files(root, forbidden_tokens)
    manifest = _validate_public_manifest(root, actual_files)
    _verify_git_boundary(root)
    return manifest


def _init_single_commit_git_repo(repo_dir: Path) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "ProofRig Release",
        "GIT_AUTHOR_EMAIL": "release@proofrig.invalid",
        "GIT_COMMITTER_NAME": "ProofRig Release",
        "GIT_COMMITTER_EMAIL": "release@proofrig.invalid",
    }
    for cmd in (
        ["git", "init", "-b", "main", str(repo_dir)],
        ["git", "-C", str(repo_dir), "add", "--all"],
        ["git", "-C", str(repo_dir), "commit", "--no-gpg-sign", "-m", "Initial public open release"],
    ):
        proc = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=15.0, check=False)
        if proc.returncode != 0:
            raise SandboxValidationError(f"Git command {cmd!r} failed: {proc.stderr.strip()}")
    sha_proc = subprocess.run(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        timeout=10.0,
        check=False,
    )
    if sha_proc.returncode != 0 or not sha_proc.stdout.strip():
        raise SandboxValidationError("Failed to read initial commit SHA for public release repository.")
    return sha_proc.stdout.strip()


def export_public_release_repo(
    dest: Path,
    *,
    scenarios: Sequence[str] = ("pr01", "pr02", "pr03"),
    init_git: bool = True,
    force: bool = False,
) -> dict[str, Any]:
    """Export a zero-leakage public open release repository with optional single-commit Git history."""
    if not scenarios:
        raise SandboxValidationError("At least one scenario must be selected for public release export.")
    normalized_scenarios: list[ScenarioId] = []
    for raw in scenarios:
        sid = normalize_scenario_id(raw)
        if sid not in normalized_scenarios:
            normalized_scenarios.append(sid)

    if dest.exists() and any(dest.iterdir()) and not force:
        raise SandboxValidationError(f"Destination {dest} already exists and is not empty.")

    template_src = _repo_root() / _SOURCE_REPORT_TEMPLATE_REL
    if not template_src.is_file():
        bundled = Path(__file__).resolve().parent / "_release_data" / "research-release-1-report-template.md"
        template_src = bundled
    if not template_src.is_file():
        raise SandboxValidationError(
            f"Report template not found at {_repo_root() / _SOURCE_REPORT_TEMPLATE_REL} or {template_src}."
        )

    with tempfile.TemporaryDirectory(prefix="proofrig-public-release-") as tmp:
        stage = Path(tmp) / "release"
        (stage / "packs").mkdir(parents=True, exist_ok=True)
        (stage / "schemas").mkdir(parents=True, exist_ok=True)
        (stage / "docs").mkdir(parents=True, exist_ok=True)

        scenario_rows: list[tuple[ScenarioId, str, str]] = []
        starter_shas: dict[str, str] = {}
        for sid in normalized_scenarios:
            open_manifest = export_open_pack(sid, stage / "packs" / sid, force=True)
            starter_sha = str(open_manifest["starter_sha256"])
            starter_shas[sid] = starter_sha
            scenario_rows.append((sid, str(open_manifest["title"]), starter_sha))

        (stage / "schemas" / "proofrig-pack-v1.schema.json").write_text(
            json.dumps(pack_v1_json_schema(), indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        (stage / "schemas" / "run-record-v1.schema.json").write_text(
            json.dumps(run_record_v1_json_schema(), indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        shutil.copyfile(template_src, stage / REPORT_TEMPLATE_REL_PATH)
        (stage / "README.md").write_text(_render_public_readme(scenario_rows), encoding="utf-8")

        file_hashes = _scan_public_tree_files(stage, _all_forbidden_leak_tokens())
        manifest: dict[str, Any] = {
            "schema_version": PUBLIC_RELEASE_SCHEMA_VERSION,
            "split": "public-open",
            "pack_schema_version": PACK_SCHEMA_VERSION,
            "run_record_schema_version": RUN_RECORD_SCHEMA_VERSION,
            "scenarios": list(normalized_scenarios),
            "starter_sha256_by_scenario": starter_shas,
            "report_template": REPORT_TEMPLATE_REL_PATH,
            "zero_leakage_verified": True,
            "files": file_hashes,
        }
        (stage / RELEASE_MANIFEST_FILENAME).write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

        verify_public_release_tree(stage)
        commit_sha: str | None = None
        if init_git:
            commit_sha = _init_single_commit_git_repo(stage)
            verify_public_release_tree(stage)
        _replace_directory_from_stage(stage, dest, force=force)

    verified = verify_public_release_tree(dest)
    return {
        "dest": str(dest),
        "init_git": init_git,
        "commit_sha": commit_sha,
        "manifest": verified,
    }


__all__ = [
    "PUBLIC_RELEASE_SCHEMA_VERSION",
    "RELEASE_MANIFEST_FILENAME",
    "REPORT_TEMPLATE_REL_PATH",
    "export_public_release_repo",
    "run_record_v1_json_schema",
    "verify_public_release_tree",
]
