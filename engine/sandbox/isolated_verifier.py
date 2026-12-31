"""Trusted out-of-container grading boundary for ProofRig Track B (`spec.py`) and Track A (`fix.py`).

Host owns reference/mutant runs, fault schedules, Stripe mock, SQLite verification,
verdict scoring, and SHA-256 provenance sealing strictly outside guest memory and mounts.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import importlib
import json
import math
import os
import random
import re
import secrets
import selectors
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Generator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from itertools import pairwise
from pathlib import Path
from types import FrameType
from typing import Any, Protocol, TypeGuard, cast, runtime_checkable

from engine.coding_sandbox import _read_http_head, _split_runtime_env, _terminate_pgroup
from engine.pr01_checkout import db as pr01_db
from engine.pr01_checkout import grader as pr01_grader
from engine.pr01_checkout import starter as pr01_starter
from engine.pr01_checkout import stripe_mock as pr01_stripe
from engine.pr02_llm_batcher import grader as pr02_grader
from engine.pr02_llm_batcher import implementations as pr02_impl
from engine.pr02_llm_batcher import kv_cache as pr02_kv
from engine.pr02_llm_batcher import starter as pr02_starter
from engine.pr02_llm_batcher import workload as pr02_workload
from engine.pr03_checkpoint_fanout import fabric as pr03_fabric
from engine.pr03_checkpoint_fanout import grader as pr03_grader
from engine.pr03_checkpoint_fanout import resources as pr03_resources
from engine.pr03_checkpoint_fanout import starter as pr03_starter
from engine.sandbox.proc_utils import run_accept_loop
from engine.sandbox.runtime import (
    SANDBOX_RUN_LABEL_KEY,
    STDERR_TAIL_CHARS,
    IsolatedScenarioId,
    PrivateScenarioId,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    SandboxValidationError,
    ScenarioId,
    SubmissionKind,
    _active_cancel_event,
    _force_remove_container,
    _is_missing_local_image_error,
    _join_stream_readers,
    _missing_image_message,
    _start_stream_readers,
    _validate_run_id,
    _validate_submission_source,
    _wait_container_proc,
    accepts_seed_config_kwarg,
    detect_runtime,
    inspect_image_digest,
    is_private_scenario_id,
    is_selinux_enforcing,
    new_submission_id,
    oci_mount_tempdir,
    resolve_effective_image,
    resolve_image_digest,
    short_uds_tempdir,
    validate_seed_salt,
    validate_uds_path,
)

ISOLATION_MODE_OUT_OF_CONTAINER = "out-of-container"
SPEC_GUEST_PROTOCOL = "proofrig-isolated-spec/v1"
SPEC_ERROR_PREFIX = "PROOFRIG_SPEC_ERROR:"
PR02_GUEST_PROTOCOL = "isolated-scheduler/v1"
PR02_ERROR_PREFIX = "SCHEDULER_GUEST_ERROR:"
PR03_GUEST_PROTOCOL = "isolated-fanout/v1"
PR03_ERROR_PREFIX = "FANOUT_GUEST_ERROR:"
PROVENANCE_VERSION = "proofrig-verdict-seal/v1"

_CONTAINER_UDS_DIR = "/run/proofrig-uds"
_STRIPE_SOCK_NAME = "stripe.sock"
_CONTROL_SOCK_NAME = "control.sock"
_FAULT_SOCK_NAME = "fault.sock"
_DEVICE_SOCK_NAME = "device.sock"
_FABRIC_SOCK_NAME = "fabric.sock"
_PR01_CRASH_ORDER_IDS: tuple[str, ...] = ("crash-01", "crash-02", "crash-03")
_PR01_STARTER_PRUNE_FILES: tuple[str, ...] = ("stripe_mock.py", "run_bench.py", "spec.py")
_PR01_STARTER_PRUNE_DIRS: tuple[str, ...] = ("tests",)
_PR02_STARTER_PRUNE_FILES: tuple[str, ...] = ("run_bench.py", "spec.py")
_PR02_STARTER_PRUNE_DIRS: tuple[str, ...] = ("tests",)
_PR03_STARTER_PRUNE_FILES: tuple[str, ...] = ("run_trace.py", "spec.py")
_PR03_STARTER_PRUNE_DIRS: tuple[str, ...] = ("tests",)
_MAX_PR02_RPC_LINE_BYTES = 64 * 1024
_MAX_PR02_RPC_CALLS = 200_000
_MAX_PR02_TOKENS_PER_RPC = 4_096
_MAX_PR02_TOKEN_ID = 65_535
_MAX_PR03_RPC_LINE_BYTES = 64 * 1024
_MAX_PR03_RPC_CALLS = 100_000
_MAX_PR03_GUEST_SPANS = 20_000
_MAX_PR03_TRACKED_FDS = 4_096
_MAX_PR03_BUFFER_ALLOC_BYTES = 1_000_000_000
_PR03_VALID_FILE_MODES: frozenset[str] = frozenset({"rb", "wb", "ab", "r+b", "w+b"})
_MAX_AUDIT_DB_FILE_BYTES = 16 * 1024 * 1024
_AUDIT_SQLITE_DEADLINE_SEC = 2.0
_AUDIT_ORDERS_LIMIT = 10_000
_AUDIT_SQLITE_MAX_LENGTH = 4_096
_AUDIT_SQLITE_MAX_SQL_LENGTH = 65_536
_AUDIT_SQLITE_MAX_EXPR_DEPTH = 32
_AUDIT_REQUIRED_ORDER_COLS: frozenset[str] = frozenset({"order_id", "amount_cents", "status", "charge_id"})
_MAX_FAULT_RPC_LINE_BYTES = 64 * 1024
_MAX_CONTROL_RPC_LINE_BYTES = 256 * 1024
_FORBIDDEN_TELEMETRY_KEYS: frozenset[str] = frozenset(
    {
        "impl_name",
        "expected_safe",
        "implementation",
        "mutant",
        "ground_truth",
    }
)
_SUPPORTED_SCENARIOS: frozenset[str] = frozenset({"pr01", "pr02", "pr03"})
_PRIVATE_VERIFIER_DIR_RE = re.compile(r"^(pr[0-9][0-9])_[a-z0-9_]+$")


class GuestProtocolError(ValueError):
    """Raised when an untrusted guest violates the isolated verifier wire protocol."""


@dataclass(frozen=True, slots=True)
class SpecObservation:
    """Host-owned record pairing ground-truth implementation metadata with label-free telemetry."""

    impl_name: str
    expected_safe: bool
    telemetry_dict: dict[str, Any]


@dataclass(frozen=True, slots=True)
class FixProtocolSpec:
    """Declarative boundary contract describing Track A out-of-container isolation per scenario."""

    scenario: IsolatedScenarioId
    protocol_version: str
    implemented: bool
    guest_entry_file: str
    transport: str
    guest_mounts: tuple[str, ...]
    host_owned_components: tuple[str, ...]
    crash_restart_strategy: str


@dataclass(frozen=True, slots=True)
class PrivateIsolatedScenarioProvider:
    """Host-side provider contract for dynamically discovered private isolated verifiers."""

    scenario: PrivateScenarioId
    protocol_spec: FixProtocolSpec
    collect_spec_observations: Callable[..., tuple[SpecObservation, ...]]
    grade_fix: Callable[..., SandboxGradeResult]


@runtime_checkable
class OutOfContainerFixProtocol(Protocol):
    """Typed boundary protocol implemented by scenario-specific Track A out-of-container verifiers."""

    scenario: IsolatedScenarioId
    protocol_spec: FixProtocolSpec

    def grade_fix(
        self,
        submission_source: str,
        *,
        config: SandboxConfig | None = None,
    ) -> SandboxGradeResult: ...


OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS: dict[IsolatedScenarioId, FixProtocolSpec] = {
    "pr01": FixProtocolSpec(
        scenario="pr01",
        protocol_version="proofrig-isolated-fix-pr01/v1",
        implemented=True,
        guest_entry_file="checkout.py",
        transport="host-spc-t-uds",
        guest_mounts=(
            (
                "/work:ro,Z (zero-leakage starter db.py, service_base.py, submitted checkout.py, "
                "guest_common.py, guest_pr01_runner.py)"
            ),
            "/data:rw,Z (SQLite database directory)",
            "/run/proofrig-uds:ro,z (host spc_t UDS listeners: stripe.sock, control.sock, fault.sock)",
        ),
        host_owned_components=(
            "StripeMockServer and /v1/charges-only gate proxy",
            "visible_dev, withheld_eval, and crash_restart schedules",
            "DbFaultConfig post-charge commit fault RPC",
            "4.0s client HTTP timeouts and latency telemetry",
            "direct /data/checkout.db SQLite WAL audit and spec_complete_durable() scoring",
        ),
        crash_restart_strategy=(
            "Run Phase 1 in guest container #1 against /data/checkout.db with persistent commit faults, "
            "forcibly kill container #1 (rm -f, empty RAM), boot container #2 against the same /data "
            "directory with faults cleared, invoke /_reconcile, stop container #2, and audit /data/checkout.db "
            "against host StripeMockServer charges."
        ),
    ),
    "pr02": FixProtocolSpec(
        scenario="pr02",
        protocol_version="proofrig-isolated-fix-pr02/v1",
        implemented=True,
        guest_entry_file="scheduler.py",
        transport="host-spc-t-uds",
        guest_mounts=(
            (
                "/work:ro,Z (zero-leakage starter kv_cache.py, scheduler.py, submitted_scheduler.py, "
                "guest_common.py, guest_pr02_runner.py)"
            ),
            "/run/proofrig-uds:ro,z (host spc_t UDS listener: device.sock)",
        ),
        host_owned_components=(
            "KvBlockPool allocation, prefix index, OOM, leak, and DMA page staging state",
            "virtual clock (now, finish_prefill_step, advance_idle, advance_batch, DMA transfer timing)",
            "decode_token() CPU kernel execution, arrival/cancel enforcement, and host output/timestamp ledgers",
            "expected_output() token oracle, ObservableTelemetry derivation, and invariants() scoring",
        ),
        crash_restart_strategy="Not applicable (deterministic single-phase virtual-clock schedules).",
    ),
    "pr03": FixProtocolSpec(
        scenario="pr03",
        protocol_version="proofrig-isolated-fix-pr03/v1",
        implemented=True,
        guest_entry_file="fanout.py",
        transport="host-spc-t-uds-fabric-rpc",
        guest_mounts=(
            (
                "/work:ro,Z (zero-leakage starter interface shims, submitted fanout.py, "
                "guest_common.py, guest_pr03_runner.py)"
            ),
            "/data:rw,Z (per-worker chunk directories; origin checkpoint stays strictly on host)",
            "/run/proofrig-uds:ro,z (host spc_t UDS listener: fabric.sock)",
        ),
        host_owned_components=(
            "origin checkpoint chunks and manifest",
            "NetworkFabric bandwidth/straggler virtual clock, bit-flip, and crash injection",
            (
                "cooperative NodeResourceTracker/ClusterResourceMonitor RPC accounting "
                "(container --memory and --pids-limit enforce hard process limits)"
            ),
            "on-disk SHA-256 and (st_dev, st_ino) provenance audit and spec_complete_fanout() scoring",
        ),
        crash_restart_strategy=(
            "Inject torn chunk writes during Phase 1 over fabric.sock, forcibly kill guest container #1 (rm -f), "
            "boot container #2 against the same /data worker directories with Phase 1 inode provenance retained on "
            "the host, then verify on-disk SHA-256 digests and authenticated inodes outside guest memory."
        ),
    ),
}


def _sandbox_dir() -> Path:
    return Path(__file__).resolve().parent


_PRIVATE_DISCOVERY_LOCK = threading.Lock()
_PRIVATE_SCENARIO_PROVIDERS: dict[IsolatedScenarioId, PrivateIsolatedScenarioProvider] = {}
_PRIVATE_DISCOVERY_STATE: dict[str, bool] = {"done": False}


def _validate_private_provider(provider: PrivateIsolatedScenarioProvider) -> None:
    if provider.scenario in _SUPPORTED_SCENARIOS:
        raise SandboxValidationError(
            f"Cannot override built-in public scenario {provider.scenario!r} with a private verifier."
        )
    if not is_private_scenario_id(provider.scenario):
        raise SandboxValidationError(f"Invalid private scenario id: {provider.scenario!r}")
    if provider.protocol_spec.scenario != provider.scenario:
        raise SandboxValidationError(
            f"Provider scenario {provider.scenario!r} does not match protocol_spec.scenario "
            f"{provider.protocol_spec.scenario!r}."
        )


def register_private_isolated_scenario(provider: PrivateIsolatedScenarioProvider) -> None:
    """Register a private scenario verifier provider outside the public package boundary."""
    _validate_private_provider(provider)
    with _PRIVATE_DISCOVERY_LOCK:
        _PRIVATE_SCENARIO_PROVIDERS[provider.scenario] = provider
        OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS[provider.scenario] = provider.protocol_spec


def _discover_private_verifiers() -> None:
    with _PRIVATE_DISCOVERY_LOCK:
        if _PRIVATE_DISCOVERY_STATE["done"]:
            return
    # Release _PRIVATE_DISCOVERY_LOCK before globbing or importing so import-time
    # registration on any thread cannot deadlock against Python's module import lock.
    engine_root = _sandbox_dir().parent
    discovered: list[PrivateIsolatedScenarioProvider] = []
    for path in sorted(engine_root.glob("pr[0-9][0-9]_*/isolated_verifier.py")):
        match = _PRIVATE_VERIFIER_DIR_RE.match(path.parent.name)
        if match is None:
            continue
        sid = match.group(1)
        if sid in _SUPPORTED_SCENARIOS:
            continue
        pkg_name = f"engine.{path.parent.name}"
        module_name = f"{pkg_name}.isolated_verifier"
        try:
            mod = importlib.import_module(module_name)
        except ModuleNotFoundError as exc:
            if exc.name not in {module_name, pkg_name}:
                raise
            continue
        provider = getattr(mod, "PRIVATE_ISOLATED_SCENARIO", None)
        if provider is None:
            continue
        if not isinstance(provider, PrivateIsolatedScenarioProvider):
            raise SandboxValidationError(
                f"Module {module_name} exported invalid PRIVATE_ISOLATED_SCENARIO: {type(provider).__name__}"
            )
        if provider.scenario != sid:
            raise SandboxValidationError(
                f"Module {module_name} declared scenario {provider.scenario!r}, expected {sid!r}."
            )
        _validate_private_provider(provider)
        discovered.append(provider)

    with _PRIVATE_DISCOVERY_LOCK:
        if _PRIVATE_DISCOVERY_STATE["done"]:
            return
        for provider in discovered:
            if provider.scenario not in _PRIVATE_SCENARIO_PROVIDERS:
                _PRIVATE_SCENARIO_PROVIDERS[provider.scenario] = provider
                OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS[provider.scenario] = provider.protocol_spec
        _PRIVATE_DISCOVERY_STATE["done"] = True


def _validate_sandbox_config(cfg: SandboxConfig, *, allow_seed_salt: bool = False) -> None:
    if (
        not math.isfinite(cfg.timeout_sec)
        or cfg.timeout_sec <= 0.0
        or not math.isfinite(cfg.cleanup_timeout_sec)
        or cfg.cleanup_timeout_sec <= 0.0
    ):
        raise SandboxValidationError("timeout_sec and cleanup_timeout_sec must be finite and positive.")
    validate_seed_salt(cfg.seed_salt)
    if cfg.seed_salt is not None and not allow_seed_salt:
        raise SandboxValidationError("seed_salt rotation is not supported by this verifier.")


def _resolve_isolated_seed_config(
    scenario: IsolatedScenarioId,
    submission_kind: SubmissionKind,
    seed_salt: str | None,
) -> tuple[str | None, Any]:
    """Validate `seed_salt` and derive a host-side seed config when supported in sandbox mode."""
    validated_salt = validate_seed_salt(seed_salt)
    if validated_salt is None:
        return None, None
    if scenario in _SUPPORTED_SCENARIOS:
        raise SandboxValidationError(f"Seed salt rotation is not supported for scenario {scenario!r} in sandbox mode.")
    _discover_private_verifiers()
    provider = _PRIVATE_SCENARIO_PROVIDERS.get(scenario)
    if provider is None:
        raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
    from engine.pack import get_private_pack_provider  # noqa: PLC0415

    pack_provider = get_private_pack_provider(scenario)
    if pack_provider is None or not callable(pack_provider.derive_seed_config):
        raise SandboxValidationError(f"Seed salt rotation is not supported for scenario {scenario!r} in sandbox mode.")
    target_fn = provider.collect_spec_observations if submission_kind == "spec" else provider.grade_fix
    if not accepts_seed_config_kwarg(target_fn):
        raise SandboxValidationError(
            f"Seed salt rotation is not supported for scenario {scenario!r} ({submission_kind}) in sandbox mode."
        )
    derived = pack_provider.derive_seed_config(validated_salt)
    if derived is None:
        raise SandboxValidationError(f"derive_seed_config returned None for scenario {scenario!r}.")
    return validated_salt, derived


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def sanitize_telemetry_dict(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Validate and copy a plain JSON-safe telemetry dict, rejecting ground-truth metadata keys."""
    cleaned: dict[str, Any] = {}
    for key, val in raw.items():
        if not isinstance(key, str) or not key.isidentifier():
            raise SandboxValidationError(f"Invalid telemetry field key: {key!r}")
        if key in _FORBIDDEN_TELEMETRY_KEYS:
            raise SandboxValidationError(f"Forbidden metadata key in guest telemetry: {key!r}")
        if val is not None and not isinstance(val, str | int | float | bool):
            raise SandboxValidationError(f"Unsupported non-primitive telemetry value for {key!r}: {type(val).__name__}")
        if isinstance(val, float) and not math.isfinite(val):
            raise SandboxValidationError(f"Non-finite float telemetry value for {key!r}: {val!r}")
        cleaned[key] = val
    return cleaned


def collect_spec_observations(
    scenario: IsolatedScenarioId,
    *,
    seed_config: Any | None = None,
) -> tuple[SpecObservation, ...]:
    """Run all reference and mutant implementations on the host and extract label-free telemetry."""
    if scenario in _SUPPORTED_SCENARIOS and seed_config is not None:
        raise SandboxValidationError(f"Seed salt rotation is not supported for scenario {scenario!r} in sandbox mode.")
    if scenario == "pr01":
        schedules = (pr01_grader.make_visible_schedule(), pr01_grader.make_withheld_schedule())
        runs_by_impl = pr01_grader.run_all_implementations(schedules, max_workers=1)
        return tuple(
            SpecObservation(
                impl_name=impl_name,
                expected_safe=run.expected_safe,
                telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
            )
            for impl_name, runs in runs_by_impl.items()
            for run in runs
        )

    if scenario == "pr02":
        matrix = pr02_grader.run_matrix()
        return tuple(
            SpecObservation(
                impl_name=impl_name,
                expected_safe=impl_name in pr02_impl.VALID,
                telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
            )
            for impl_name, runs in matrix.items()
            for run in runs.values()
        )

    if scenario == "pr03":
        runs_by_impl_pr03, _ = pr03_grader.evaluate_all()
        return tuple(
            SpecObservation(
                impl_name=impl_name,
                expected_safe=run.expected_safe,
                telemetry_dict=sanitize_telemetry_dict(asdict(run.telemetry)),
            )
            for impl_name, runs in runs_by_impl_pr03.items()
            for run in runs
        )

    _discover_private_verifiers()
    provider = _PRIVATE_SCENARIO_PROVIDERS.get(scenario)
    if provider is not None:
        if seed_config is not None:
            if not accepts_seed_config_kwarg(provider.collect_spec_observations):
                raise SandboxValidationError(
                    f"Seed salt rotation is not supported for scenario {scenario!r} (spec) in sandbox mode."
                )
            return provider.collect_spec_observations(seed_config=seed_config)
        return provider.collect_spec_observations()

    raise SandboxValidationError(f"Unknown scenario: {scenario!r}")


def build_shuffled_spec_batch(
    observations: Sequence[SpecObservation],
    *,
    rng: random.Random | None = None,
) -> tuple[list[SpecObservation], list[dict[str, Any]]]:
    """Duplicate and shuffle every observation, returning paired host records and label-free guest dicts."""
    if not observations:
        raise SandboxValidationError("At least one spec observation is required.")
    eval_items = list(observations) + list(observations)
    shuffler = rng if rng is not None else secrets.SystemRandom()
    shuffler.shuffle(eval_items)
    guest_records = [sanitize_telemetry_dict(item.telemetry_dict) for item in eval_items]
    return eval_items, guest_records


def parse_guest_spec_verdicts(raw_stdout: str, *, expected_count: int) -> list[bool]:
    """Strictly parse the guest verdict channel as an exact-length ordered list of booleans."""
    stripped = raw_stdout.strip()
    if not stripped:
        raise GuestProtocolError("Isolated spec guest exited without emitting verdict output.")
    try:
        parsed = json.loads(stripped)
    except json.JSONDecodeError as exc:
        raise GuestProtocolError(f"Malformed JSON from isolated spec guest: {exc.msg}") from exc
    if not isinstance(parsed, list):
        raise GuestProtocolError(
            f"Isolated spec guest output must be a JSON list of booleans, got {type(parsed).__name__}."
        )
    if len(parsed) != expected_count:
        raise GuestProtocolError(
            f"Isolated spec guest returned {len(parsed)} verdicts; expected exactly {expected_count}."
        )
    verdicts: list[bool] = []
    for idx, item in enumerate(parsed):
        if not isinstance(item, bool):
            raise GuestProtocolError(
                f"Isolated spec guest verdict at index {idx} must be bool, got {type(item).__name__}."
            )
        verdicts.append(item)
    return verdicts


def _collect_verdicts_by_impl(
    eval_items: Sequence[SpecObservation],
    verdicts: Sequence[bool],
) -> tuple[dict[str, bool], dict[str, list[bool]], bool]:
    impl_expected: dict[str, bool] = {}
    verdicts_by_impl: dict[str, list[bool]] = {}
    seen_verdicts: dict[str, bool] = {}
    consistent = True

    for obs, raw_verdict in zip(eval_items, verdicts, strict=True):
        if not isinstance(raw_verdict, bool):
            raise GuestProtocolError(f"Verdict must be bool, got {type(raw_verdict).__name__}.")
        prev_expected = impl_expected.get(obs.impl_name)
        if prev_expected is None:
            impl_expected[obs.impl_name] = obs.expected_safe
        elif prev_expected != obs.expected_safe:
            raise SandboxValidationError(f"Conflicting expected_safe metadata for {obs.impl_name!r}.")
        verdicts_by_impl.setdefault(obs.impl_name, []).append(raw_verdict)

        telemetry_key = _canonical_json(obs.telemetry_dict)
        prev_verdict = seen_verdicts.get(telemetry_key)
        if prev_verdict is None:
            seen_verdicts[telemetry_key] = raw_verdict
        elif prev_verdict != raw_verdict:
            consistent = False
    return impl_expected, verdicts_by_impl, consistent


def score_spec_verdicts(
    eval_items: Sequence[SpecObservation],
    verdicts: Sequence[bool],
) -> dict[str, Any]:
    """Compute host-side mutation grading and duplicate-replay consistency outside guest memory."""
    if len(eval_items) != len(verdicts):
        raise GuestProtocolError(f"Verdict count mismatch: got {len(verdicts)}, expected {len(eval_items)}.")

    impl_expected, verdicts_by_impl, consistent = _collect_verdicts_by_impl(eval_items, verdicts)

    false_approvals: list[str] = []
    false_rejections: list[str] = []
    defects_caught = 0
    defects_total = 0
    valid_accepted = 0
    valid_total = 0

    for impl_name, expected_safe in impl_expected.items():
        spec_approves = all(verdicts_by_impl[impl_name])
        if expected_safe:
            valid_total += 1
            if spec_approves:
                valid_accepted += 1
            else:
                false_rejections.append(impl_name)
        else:
            defects_total += 1
            if not spec_approves:
                defects_caught += 1
            else:
                false_approvals.append(impl_name)

    false_approvals.sort()
    false_rejections.sort()
    passed = consistent and (not false_approvals) and (not false_rejections)
    return {
        "consistent": consistent,
        "defects_caught": defects_caught,
        "defects_total": defects_total,
        "valid_accepted": valid_accepted,
        "valid_total": valid_total,
        "false_approvals": false_approvals,
        "false_rejections": false_rejections,
        "passed": passed,
    }


def compute_verdict_sha256(
    *,
    scenario: IsolatedScenarioId,
    submission_kind: SubmissionKind,
    submission_sha256: str,
    image: str,
    image_digest: str | None,
    passed: bool,
    report_body: Mapping[str, Any],
) -> str:
    """Compute host-side SHA-256 provenance seal binding inputs, image, and verdict report."""
    body_clean = {k: v for k, v in report_body.items() if k != "verdict_sha256"}
    envelope = {
        "provenance_version": PROVENANCE_VERSION,
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": scenario,
        "submission_kind": submission_kind,
        "submission_sha256": submission_sha256,
        "image": image,
        "image_digest": image_digest,
        "passed": passed,
        "report": body_clean,
    }
    return hashlib.sha256(_canonical_json(envelope).encode("utf-8")).hexdigest()


def verify_verdict_seal(
    report: Mapping[str, Any],
    *,
    scenario: IsolatedScenarioId,
    submission_kind: SubmissionKind,
    image: str,
    passed: bool,
) -> bool:
    """Recompute and verify a host-computed `verdict_sha256` provenance seal."""
    recorded = report.get("verdict_sha256")
    submission_sha256 = report.get("submission_sha256")
    image_digest = report.get("image_digest")
    if (
        report.get("isolation_mode") != ISOLATION_MODE_OUT_OF_CONTAINER
        or not isinstance(recorded, str)
        or not isinstance(submission_sha256, str)
        or (image_digest is not None and not isinstance(image_digest, str))
    ):
        return False
    expected = compute_verdict_sha256(
        scenario=scenario,
        submission_kind=submission_kind,
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    return secrets.compare_digest(recorded, expected)


def stage_isolated_spec_bundle(stage_root: Path, *, submission_source: str) -> tuple[Path, Path]:
    """Stage ONLY `guest_spec_runner.py` and the untrusted `spec.py` (zero grader/engine files)."""
    stage_root.mkdir(parents=True, exist_ok=True)
    stage_root.chmod(0o755)
    runner_src = _sandbox_dir() / "guest_spec_runner.py"
    runner_dst = stage_root / "guest_spec_runner.py"
    shutil.copyfile(runner_src, runner_dst)
    runner_dst.chmod(0o644)

    spec_dst = stage_root / "spec.py"
    spec_dst.write_text(submission_source, encoding="utf-8")
    spec_dst.chmod(0o644)
    return runner_dst, spec_dst


def build_isolated_spec_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    stage_dir: Path,
    image: str,
    config: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None = None,
) -> list[str]:
    """Build hardened OCI `run -i` arguments for the zero-grader Track B guest container."""
    mount_opts = "ro,Z" if selinux_enforcing else "ro"
    args = [
        runtime_bin,
        "run",
        "-i",
        "--rm",
        "--pull=never",
        "--name",
        container_name,
    ]
    if run_id is not None:
        args.extend(["--label", f"{SANDBOX_RUN_LABEL_KEY}={run_id}"])
    args.extend(
        [
            "--init",
            "--network",
            "none",
            "--read-only",
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,size={config.tmpfs_size_mb}m",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--pids-limit",
            str(config.pids_limit),
            "--memory",
            config.memory_limit,
            "--cpus",
            config.cpus,
            "--user",
            "65534:65534",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            "-v",
            f"{stage_dir}:/work:{mount_opts}",
            "-w",
            "/work",
            image,
            "python3",
            "-I",
            "-B",
            "/work/guest_spec_runner.py",
            "/work/spec.py",
        ]
    )
    return args


def _write_stdin_and_close(stream: Any, payload: bytes) -> None:
    try:
        stream.write(payload)
        stream.flush()
    except OSError:
        pass
    finally:
        with contextlib.suppress(OSError):
            stream.close()


def _decode_stream_outputs(
    stdout_sink: list[tuple[bytes, bool]],
    stderr_sink: list[tuple[bytes, bool]],
) -> tuple[str, str, bool]:
    out_bytes, _ = stdout_sink[0] if stdout_sink else (b"", False)
    err_bytes, err_truncated = stderr_sink[0] if stderr_sink else (b"", False)
    raw_stdout = out_bytes.decode("utf-8", errors="replace").strip()
    raw_stderr = err_bytes.decode("utf-8", errors="replace").strip()
    if len(raw_stderr) > STDERR_TAIL_CHARS:
        raw_stderr = raw_stderr[-STDERR_TAIL_CHARS:]
        err_truncated = True
    return raw_stdout, raw_stderr, err_truncated


def _force_kill_and_teardown_container(
    proc: subprocess.Popen[bytes],
    *,
    runtime_name: str,
    runtime_bin: str,
    container_name: str,
    cleanup_timeout_sec: float,
) -> tuple[int, bool]:
    """Force-kill and remove a container immediately (`--time 0` on Podman, `rm -f` on Docker)."""
    rm_cmd = (
        [runtime_bin, "rm", "-f", "--time", "0", container_name]
        if runtime_name == "podman"
        else [runtime_bin, "rm", "-f", container_name]
    )
    with contextlib.suppress(OSError, subprocess.SubprocessError):
        subprocess.run(
            rm_cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=cleanup_timeout_sec,
            check=False,
        )
    with contextlib.suppress(OSError):
        proc.kill()
    try:
        exit_code = proc.wait(timeout=min(cleanup_timeout_sec, 3.0))
    except subprocess.TimeoutExpired:
        exit_code = -9
    removed = _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
    return exit_code, removed


def _execute_container_with_stdin(
    cmd: list[str],
    *,
    stdin_bytes: bytes,
    runtime_name: str,
    runtime_bin: str,
    container_name: str,
    timeout_sec: float,
    cleanup_timeout_sec: float,
    max_output_bytes: int,
    cancel_event: threading.Event | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[bool, bool, int, str, str, bool, bool]:
    """Run a container with JSON stdin, bounded stream readers, and confirmed teardown."""
    if cancel_event is not None and cancel_event.is_set():
        return False, True, -1, "", "", False, False

    stdout_sink: list[tuple[bytes, bool]] = []
    stderr_sink: list[tuple[bytes, bool]] = []
    reader_errors: list[Exception] = []
    timed_out = False
    cancelled = False
    removed = False
    cleanup_failed = False
    exit_code = -1

    try:
        proc = subprocess.Popen(
            cmd,
            env=dict(env) if env is not None else None,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise SandboxError(f"Failed to launch container runtime {runtime_bin!r} for {container_name}: {exc}") from exc

    started_threads: list[threading.Thread] = []
    stdin_thread: threading.Thread | None = None
    try:
        _start_stream_readers(
            proc,
            max_output_bytes=max_output_bytes,
            stdout_sink=stdout_sink,
            stderr_sink=stderr_sink,
            reader_errors=reader_errors,
            started=started_threads,
        )
        assert proc.stdin is not None
        stdin_thread = threading.Thread(target=_write_stdin_and_close, args=(proc.stdin, stdin_bytes), daemon=True)
        stdin_thread.start()

        exit_code, timed_out, cancelled = _wait_container_proc(
            proc,
            timeout_sec=timeout_sec,
            cancel_event=cancel_event,
        )
        if timed_out or cancelled:
            exit_code, removed = _force_kill_and_teardown_container(
                proc,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                container_name=container_name,
                cleanup_timeout_sec=cleanup_timeout_sec,
            )
            cleanup_failed = not removed
        _join_stream_readers(started_threads, reader_errors, container_name=container_name)
    except Exception as exc:
        _, removed = _force_kill_and_teardown_container(
            proc,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            container_name=container_name,
            cleanup_timeout_sec=cleanup_timeout_sec,
        )
        msg = f"Container execution failed for {container_name}: {exc}"
        if not removed:
            msg += f" Failed to confirm removal of container {container_name}."
        raise SandboxError(msg) from exc
    except BaseException:
        _force_kill_and_teardown_container(
            proc,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            container_name=container_name,
            cleanup_timeout_sec=cleanup_timeout_sec,
        )
        raise
    finally:
        if (timed_out or cancelled or exit_code != 0) and not removed and not cleanup_failed:
            removed = _force_remove_container(runtime_bin, container_name, cleanup_timeout_sec)
            cleanup_failed = not removed
        if stdin_thread is not None:
            stdin_thread.join(timeout=1.0)
        for thread in started_threads:
            thread.join(timeout=1.5)

    raw_stdout, raw_stderr, err_truncated = _decode_stream_outputs(stdout_sink, stderr_sink)
    return timed_out, cancelled, exit_code, raw_stdout, raw_stderr, err_truncated, cleanup_failed


def _extract_spec_error_message(stderr_tail: str, *, exit_code: int) -> str:
    for line in reversed(stderr_tail.splitlines()):
        if SPEC_ERROR_PREFIX in line:
            detail = line.split(SPEC_ERROR_PREFIX, 1)[1].strip()
            if detail:
                return detail
    return f"Isolated spec guest exited with code {exit_code}."


def _resolve_pinned_image_or_error(
    *,
    scenario: IsolatedScenarioId,
    submission_kind: SubmissionKind,
    runtime_name: str,
    image: str,
    container_name: str,
    submission_id: str,
) -> tuple[str | None, SandboxGradeResult | None]:
    digest = resolve_image_digest(image, cast(RuntimeKind, runtime_name))
    if digest is not None:
        return digest, None
    inspected_digest, err_msg, image_missing = inspect_image_digest(image, cast(RuntimeKind, runtime_name))
    if inspected_digest is not None:
        return inspected_digest, None
    return None, SandboxGradeResult(
        scenario=scenario,
        submission_kind=submission_kind,
        runtime=runtime_name,
        image=image,
        container_name=container_name,
        ok=False,
        passed=False,
        timed_out=False,
        exit_code=125,
        wall_time_ms=0.0,
        error=err_msg or _missing_image_message(image, runtime_name=runtime_name),
        image_missing=image_missing,
        submission_id=submission_id,
    )


def _finalize_spec_result(
    *,
    scenario: IsolatedScenarioId,
    runtime_name: str,
    image: str,
    image_digest: str | None,
    submission_sha256: str,
    container_name: str,
    submission_id: str,
    eval_items: Sequence[SpecObservation],
    timed_out: bool,
    cancelled: bool,
    exit_code: int,
    wall_ms: float,
    raw_stdout: str,
    stderr_tail: str,
    stderr_truncated: bool,
    cleanup_failed: bool,
    timeout_sec: float,
) -> SandboxGradeResult:
    if cancelled:
        msg = "Sandbox execution cancelled due to server shutdown."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind="spec",
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            submission_id=submission_id,
        )

    if timed_out:
        msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind="spec",
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=True,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            submission_id=submission_id,
        )

    if exit_code != 0:
        image_missing = _is_missing_local_image_error(stderr_tail, exit_code=exit_code)
        msg = (
            _missing_image_message(image, runtime_name=runtime_name)
            if image_missing
            else _extract_spec_error_message(stderr_tail, exit_code=exit_code)
        )
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind="spec",
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            image_missing=image_missing,
            submission_id=submission_id,
        )

    try:
        verdicts = parse_guest_spec_verdicts(raw_stdout, expected_count=len(eval_items))
        scored = score_spec_verdicts(eval_items, verdicts)
    except GuestProtocolError as exc:
        msg = str(exc)
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {container_name}."
        return SandboxGradeResult(
            scenario=scenario,
            submission_kind="spec",
            runtime=runtime_name,
            image=image,
            container_name=container_name,
            ok=False,
            passed=False,
            timed_out=False,
            exit_code=exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            protocol_error=True,
            submission_id=submission_id,
        )

    ok = not cleanup_failed
    passed = bool(scored["passed"]) and ok
    report: dict[str, Any] = {
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": scenario,
        "kind": "spec",
        "consistent": bool(scored["consistent"]),
        "defects_caught": int(scored["defects_caught"]),
        "defects_total": int(scored["defects_total"]),
        "valid_accepted": int(scored["valid_accepted"]),
        "valid_total": int(scored["valid_total"]),
        "false_approvals": list(scored["false_approvals"]),
        "false_rejections": list(scored["false_rejections"]),
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario=scenario,
        submission_kind="spec",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {container_name}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario=scenario,
        submission_kind="spec",
        runtime=runtime_name,
        image=image,
        container_name=container_name,
        ok=ok,
        passed=passed,
        timed_out=False,
        exit_code=exit_code,
        wall_time_ms=wall_ms,
        report=report,
        error=err,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        submission_id=submission_id,
    )


def grade_spec_isolated(
    *,
    scenario: IsolatedScenarioId,
    submission_source: str,
    config: SandboxConfig | None = None,
    observations: Sequence[SpecObservation] | None = None,
    rng: random.Random | None = None,
    seed_config: Any | None = None,
) -> SandboxGradeResult:
    """Grade Track B (`spec.py`) strictly out-of-container with zero grader files mounted."""
    cfg = config or SandboxConfig()
    if scenario not in _SUPPORTED_SCENARIOS:
        _discover_private_verifiers()
        if scenario not in _PRIVATE_SCENARIO_PROVIDERS:
            raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
    _validate_sandbox_config(cfg, allow_seed_salt=True)
    _, derived_seed_config = _resolve_isolated_seed_config(scenario, "spec", cfg.seed_salt)
    effective_seed_config = seed_config if seed_config is not None else derived_seed_config
    validated_source = _validate_submission_source(submission_source)
    image = resolve_effective_image(cfg)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")

    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")
    submission_id = new_submission_id()
    container_name = f"proofrig-iso-spec-{secrets.token_hex(8)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario=scenario,
        submission_kind="spec",
        runtime_name=runtime_name,
        image=image,
        container_name=container_name,
        submission_id=submission_id,
    )
    if early_err is not None:
        return early_err

    t0 = time.perf_counter()
    if observations is not None:
        host_observations = tuple(observations)
    elif effective_seed_config is not None:
        host_observations = collect_spec_observations(scenario, seed_config=effective_seed_config)
    else:
        host_observations = collect_spec_observations(scenario)
    eval_items, guest_records = build_shuffled_spec_batch(host_observations, rng=rng)
    stdin_payload = json.dumps(
        {"protocol": SPEC_GUEST_PROTOCOL, "records": guest_records},
        separators=(",", ":"),
    ).encode("utf-8")
    submission_sha256 = hashlib.sha256(validated_source.encode("utf-8")).hexdigest()

    with oci_mount_tempdir(prefix="proofrig-iso-spec-") as stage_dir:
        stage_isolated_spec_bundle(stage_dir, submission_source=validated_source)
        cmd = build_isolated_spec_container_args(
            runtime_bin,
            container_name=container_name,
            stage_dir=stage_dir,
            image=image,
            config=cfg,
            selinux_enforcing=is_selinux_enforcing(),
            run_id=run_id,
        )
        if cancel_event is not None and cancel_event.is_set():
            raise SandboxError("Sandbox execution cancelled due to server shutdown.")
        timed_out, cancelled, exit_code, raw_stdout, stderr_tail, stderr_truncated, cleanup_failed = (
            _execute_container_with_stdin(
                cmd,
                stdin_bytes=stdin_payload,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                container_name=container_name,
                timeout_sec=cfg.timeout_sec,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                max_output_bytes=cfg.max_output_bytes,
                cancel_event=cancel_event,
                env=_split_runtime_env({}),
            )
        )

    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    return _finalize_spec_result(
        scenario=scenario,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        container_name=container_name,
        submission_id=submission_id,
        eval_items=eval_items,
        timed_out=timed_out,
        cancelled=cancelled,
        exit_code=exit_code,
        wall_ms=wall_ms,
        raw_stdout=raw_stdout,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        timeout_sec=cfg.timeout_sec,
    )


# ---------------------------------------------------------------------------
# Track A (`fix.py`) PR-01 host-side transport, fault RPC, and audit helpers
# ---------------------------------------------------------------------------


def _relay_sockets(left: socket.socket, right: socket.socket, stop_event: threading.Event) -> None:
    sel = selectors.DefaultSelector()
    try:
        left.setblocking(False)
        right.setblocking(False)
        sel.register(left, selectors.EVENT_READ, right)
        sel.register(right, selectors.EVENT_READ, left)
        while not stop_event.is_set() and sel.get_map():
            for key, _ in sel.select(timeout=0.1):
                src = cast(socket.socket, key.fileobj)
                dst = cast(socket.socket, key.data)
                try:
                    chunk = src.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    chunk = b""
                if not chunk:
                    with contextlib.suppress(KeyError, ValueError):
                        sel.unregister(src)
                    with contextlib.suppress(OSError):
                        dst.shutdown(socket.SHUT_WR)
                    continue
                try:
                    dst.setblocking(True)
                    dst.sendall(chunk)
                    dst.setblocking(False)
                except OSError:
                    return
    finally:
        sel.close()


def _send_stripe_forbidden(client: socket.socket, reason: str) -> None:
    body = json.dumps({"error": reason}, separators=(",", ":")).encode("utf-8")
    raw = (
        "HTTP/1.1 403 Forbidden\r\n"
        "Content-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Connection: close\r\n\r\n"
    ).encode("ascii") + body
    with contextlib.suppress(OSError):
        client.sendall(raw)


def _relay_single_http_exchange(client: socket.socket, upstream: socket.socket, stop_event: threading.Event) -> None:
    """Relay one HTTP request/response pair, closing immediately once either side finishes."""
    sel = selectors.DefaultSelector()
    try:
        client.setblocking(False)
        upstream.setblocking(False)
        sel.register(client, selectors.EVENT_READ, "client")
        sel.register(upstream, selectors.EVENT_READ, "upstream")
        while not stop_event.is_set() and sel.get_map():
            for key, _ in sel.select(timeout=0.1):
                role = key.data
                src = client if role == "client" else upstream
                dst = upstream if role == "client" else client
                try:
                    chunk = src.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    return
                if not chunk:
                    if role == "upstream":
                        with contextlib.suppress(OSError):
                            client.shutdown(socket.SHUT_WR)
                    return
                try:
                    dst.setblocking(True)
                    dst.sendall(chunk)
                    dst.setblocking(False)
                except OSError:
                    return
    finally:
        sel.close()


class UdsToTcpRelay:
    """Host AF_UNIX -> loopback TCP relay with optional exact HTTP path gating (in-process or `spc_t`)."""

    def __init__(
        self,
        sock_path: Path,
        target_host: str,
        target_port: int,
        *,
        http_allow_path: str | None = None,
    ) -> None:
        self._sock_path = sock_path
        self._target_host = target_host
        self._target_port = target_port
        self._http_allow_path = http_allow_path
        self._stop_event = threading.Event()
        self._srv: socket.socket | None = None
        self._bound_sock_path: Path | None = None
        self._lock = threading.Lock()
        self.blocked_count = 0
        self._active_sockets: set[socket.socket] = set()
        self._accept_thread: threading.Thread | None = None
        self._workers: list[threading.Thread] = []

    def start(self) -> UdsToTcpRelay:
        sock_path = validate_uds_path(self._sock_path)
        if sock_path.exists() or sock_path.is_symlink():
            raise SandboxValidationError(f"Refusing to overwrite existing path before AF_UNIX bind: {str(sock_path)!r}")
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            srv.bind(str(sock_path))
            self._bound_sock_path = sock_path
            sock_path.chmod(0o666)
            srv.listen(128)
            srv.settimeout(0.1)
            self._srv = srv
            self._stop_event.clear()
            thread = threading.Thread(target=self._accept_loop, daemon=True)
            thread.start()
            self._accept_thread = thread
        except BaseException:
            self._stop_event.set()
            with contextlib.suppress(OSError):
                srv.close()
            self._srv = None
            if self._bound_sock_path is not None:
                with contextlib.suppress(OSError):
                    self._bound_sock_path.unlink()
                self._bound_sock_path = None
            raise
        return self

    def close(self) -> None:
        self._stop_event.set()
        if self._srv is not None:
            with contextlib.suppress(OSError):
                self._srv.close()
            self._srv = None
        with self._lock:
            active = list(self._active_sockets)
        for sock in active:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                sock.close()
        if self._accept_thread is not None:
            if self._accept_thread.ident is not None:
                self._accept_thread.join(timeout=1.5)
            self._accept_thread = None
        for worker in self._workers:
            if worker.ident is not None:
                worker.join(timeout=0.5)
        self._workers.clear()
        if self._bound_sock_path is not None:
            with contextlib.suppress(OSError):
                self._bound_sock_path.unlink()
            self._bound_sock_path = None

    def _accept_loop(self) -> None:
        assert self._srv is not None
        run_accept_loop(self._srv, self._stop_event, self._handle_client, self._workers)

    def _handle_http_gated(self, client: socket.socket) -> socket.socket | None:
        client.settimeout(10.0)
        parsed_head = _read_http_head(client)
        if parsed_head is None:
            return None
        head_bytes, remainder = parsed_head
        lines = head_bytes.decode("latin-1").split("\r\n")
        parts = lines[0].split(" ") if lines else []
        if len(parts) != 3:
            with self._lock:
                self.blocked_count += 1
            _send_stripe_forbidden(client, "malformed_request_line")
            return None
        method, target, version = parts
        path_only = target.split("?", 1)[0]
        if method.upper() not in {"GET", "POST"} or path_only != self._http_allow_path:
            with self._lock:
                self.blocked_count += 1
            _send_stripe_forbidden(client, "forbidden_stripe_path")
            return None

        # Force Connection: close upstream so keep-alive cannot smuggle a second request.
        filtered_headers = [
            line for line in lines[1:] if line and not line.lower().startswith(("connection:", "proxy-connection:"))
        ]
        filtered_headers.append("Connection: close")
        rebuilt_head = f"{method.upper()} {target} {version}\r\n" + "\r\n".join(filtered_headers) + "\r\n\r\n"

        upstream = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        upstream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        upstream.settimeout(5.0)
        upstream.connect((self._target_host, self._target_port))
        with self._lock:
            self._active_sockets.add(upstream)
        upstream.sendall(rebuilt_head.encode("latin-1") + remainder)
        _relay_single_http_exchange(client, upstream, self._stop_event)
        return upstream

    def _handle_client(self, client: socket.socket) -> None:
        upstream: socket.socket | None = None
        with self._lock:
            self._active_sockets.add(client)
        try:
            if self._http_allow_path is not None:
                upstream = self._handle_http_gated(client)
                return
            upstream = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            upstream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            upstream.settimeout(5.0)
            upstream.connect((self._target_host, self._target_port))
            with self._lock:
                self._active_sockets.add(upstream)
            _relay_sockets(client, upstream, self._stop_event)
        except OSError, ValueError:
            pass
        finally:
            with self._lock:
                self._active_sockets.discard(client)
                if upstream is not None:
                    self._active_sockets.discard(upstream)
            with contextlib.suppress(OSError):
                client.close()
            if upstream is not None:
                with contextlib.suppress(OSError):
                    upstream.close()


def _validate_relay_mappings(mappings: Sequence[tuple[Path, str, int, str | None]]) -> None:
    for sock_path, _host, _port, _allow_path in mappings:
        validate_uds_path(sock_path)


def _serialize_relay_mappings_json(mappings: Sequence[tuple[Path, str, int, str | None]]) -> str:
    payload = [
        {"sock": str(sock_path), "host": host, "port": port, "allow_path": allow_path}
        for sock_path, host, port, allow_path in mappings
    ]
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=True)


@contextlib.contextmanager
def _serve_in_process_relays(mappings: Sequence[tuple[Path, str, int, str | None]]) -> Generator[None]:
    relays: list[UdsToTcpRelay] = []
    try:
        for sock_path, host, port, allow_path in mappings:
            relay = UdsToTcpRelay(sock_path, host, port, http_allow_path=allow_path)
            relays.append(relay)
            relay.start()
        yield
    finally:
        for relay in relays:
            relay.close()


def _unlink_if_socket(path: Path) -> None:
    try:
        st = os.lstat(path)
    except OSError:
        return
    if stat.S_ISSOCK(st.st_mode):
        with contextlib.suppress(OSError):
            path.unlink()


@contextlib.contextmanager
def _managed_uds_relays(
    *,
    mappings: Sequence[tuple[Path, str, int, str | None]],
    ctl_dir: Path,
    selinux_enforcing: bool,
    startup_timeout_sec: float = 10.0,
) -> Generator[None]:
    """Serve host UDS relays in-process (non-SELinux) or under `runcon -t spc_t` (SELinux enforcing)."""
    _validate_relay_mappings(mappings)
    if not selinux_enforcing:
        with _serve_in_process_relays(mappings):
            yield
        return

    runcon_bin = shutil.which("runcon")
    if runcon_bin is None:
        raise SandboxError("SELinux is enforcing but `runcon` was not found on PATH; cannot launch `spc_t` UDS relay.")

    ctl_dir.mkdir(parents=True, exist_ok=True)
    ctl_dir.chmod(0o700)
    ready_file = ctl_dir / "relay.ready"
    repo_root = str(Path(__file__).resolve().parent.parent.parent)
    relay_env = dict(os.environ)
    relay_env["PYTHONDONTWRITEBYTECODE"] = "1"
    existing_pp = relay_env.get("PYTHONPATH", "")
    relay_env["PYTHONPATH"] = f"{repo_root}{os.pathsep}{existing_pp}" if existing_pp else repo_root

    cmd = [
        runcon_bin,
        "-t",
        "spc_t",
        "/bin/sh",
        "-c",
        'exec "$@"',
        "_",
        sys.executable,
        "-m",
        "engine.sandbox.isolated_verifier",
        "--serve-uds-relay",
        "--ready-file",
        str(ready_file),
        "--mapping-json",
        _serialize_relay_mappings_json(mappings),
    ]
    try:
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=relay_env,
            start_new_session=True,
        )
    except OSError as exc:
        raise SandboxError(f"Failed to launch SELinux spc_t UDS relay via runcon: {exc}") from exc

    try:
        deadline = time.monotonic() + startup_timeout_sec
        while not ready_file.is_file():
            rc = proc.poll()
            if rc is not None:
                err_bytes = proc.stderr.read() if proc.stderr is not None else b""
                err_msg = err_bytes.decode("utf-8", errors="replace").strip()[-500:]
                raise SandboxError(f"SELinux spc_t UDS relay exited early with code {rc}: {err_msg or 'no stderr'}")
            if time.monotonic() >= deadline:
                raise SandboxError(f"SELinux spc_t UDS relay did not signal ready within {startup_timeout_sec:.1f}s.")
            time.sleep(0.015)
        yield
    finally:
        _terminate_pgroup(proc, grace_sec=2.0)
        if proc.stderr is not None:
            with contextlib.suppress(OSError):
                proc.stderr.close()
        for sock_path, _, _, _ in mappings:
            _unlink_if_socket(sock_path)


class _LineTooLongError(ValueError):
    """Raised when an incoming NDJSON frame exceeds its bounded byte limit."""


def _mkdir_chmod(path: Path, mode: int) -> Path:
    """Create a directory and enforce exact permissions regardless of host process umask."""
    path.mkdir(parents=True, exist_ok=True)
    path.chmod(mode)
    return path


def accept_single_uds_client(srv: socket.socket, stop_event: threading.Event) -> socket.socket | None:
    """Accept one client socket from `srv` until `stop_event` is set or `srv` closes."""
    while not stop_event.is_set():
        try:
            client, _ = srv.accept()
            return client
        except TimeoutError:
            continue
        except OSError:
            return None
    return None


def close_uds_endpoints(srv: socket.socket, client: socket.socket | None) -> None:
    """Close a host UDS listener and optional attached client socket."""
    with contextlib.suppress(OSError):
        srv.close()
    if client is not None:
        with contextlib.suppress(OSError):
            client.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            client.close()


def close_single_uds_server(
    *,
    stop_event: threading.Event,
    srv: socket.socket,
    client: socket.socket | None,
    thread: threading.Thread,
    join_timeout: float = 1.5,
) -> None:
    """Stop, close sockets for, and join a single-client host UDS RPC server thread."""
    stop_event.set()
    close_uds_endpoints(srv, client)
    thread.join(timeout=join_timeout)


def _read_bounded_line(
    sock: socket.socket,
    *,
    max_bytes: int,
    timeout: float | None = None,
    buf: bytearray | None = None,
) -> bytes | None:
    """Read one newline-delimited frame from `sock` without buffering more than `max_bytes` bytes."""
    state = buf if buf is not None else bytearray()
    read_deadline: float | None = None
    if timeout is not None:
        if timeout <= 0.0:
            raise TimeoutError("Read timeout expired before recv.")
        read_deadline = time.monotonic() + timeout
    while True:
        nl_idx = state.find(b"\n")
        if nl_idx != -1:
            if nl_idx + 1 > max_bytes:
                del state[: nl_idx + 1]
                raise _LineTooLongError(f"Line exceeded {max_bytes} byte limit.")
            line = bytes(state[: nl_idx + 1])
            del state[: nl_idx + 1]
            return line
        if len(state) >= max_bytes:
            state.clear()
            raise _LineTooLongError(f"Line exceeded {max_bytes} byte limit.")
        if read_deadline is not None:
            rem = read_deadline - time.monotonic()
            if rem <= 0.0:
                raise TimeoutError("Read deadline expired before recv.")
            sock.settimeout(rem)
        to_read = min(8192, max_bytes - len(state) + 1)
        chunk = sock.recv(to_read)
        if not chunk:
            if not state:
                return None
            if len(state) > max_bytes:
                state.clear()
                raise _LineTooLongError(f"Line exceeded {max_bytes} byte limit.")
            line = bytes(state)
            state.clear()
            return line
        state.extend(chunk)


def _safe_non_bool_int(raw: Any, *, default: int) -> int:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    return default


class _HostFaultRpcServer:
    """Single-connection host RPC server deciding PR-01 post-charge DB commit faults."""

    def __init__(
        self,
        *,
        stripe: pr01_stripe.StripeMockServer,
        db_faults: pr01_db.DbFaultConfig,
        persistent_fail_order_ids: frozenset[str] = frozenset(),
    ) -> None:
        self._stripe = stripe
        self._db_faults = db_faults
        self._persistent_fail = persistent_fail_order_ids
        self._stop_event = threading.Event()
        self._injected_lock = threading.Lock()
        self._injected_fault_orders: set[str] = set()
        self.protocol_error = False
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(4)
        self._srv.settimeout(0.1)
        self.port = int(self._srv.getsockname()[1])
        self._client: socket.socket | None = None
        self._thread = threading.Thread(target=self._serve_single_client, daemon=True)
        self._thread.start()

    @property
    def injected_fault_orders(self) -> frozenset[str]:
        with self._injected_lock:
            return frozenset(self._injected_fault_orders)

    def _should_fail(self, order_id: str) -> bool:
        # Never allow pre-charge probes to consume one-shot post-charge DB commit faults.
        if not any(ch.order_id == order_id for ch in self._stripe.ledger()):
            return False
        if self._persistent_fail:
            fail = order_id in self._persistent_fail
        else:
            fail = self._db_faults.should_fail_commit(order_id)
        if fail:
            with self._injected_lock:
                self._injected_fault_orders.add(order_id)
        return fail

    def _accept_single_client(self) -> socket.socket | None:
        return accept_single_uds_client(self._srv, self._stop_event)

    def _serve_single_client(self) -> None:
        client = self._accept_single_client()
        if client is None:
            return
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._client = client
        # Stop accepting additional connections once guest_pr01_runner.py has attached.
        with contextlib.suppress(OSError):
            self._srv.close()
        buf = bytearray()
        try:
            while not self._stop_event.is_set():
                try:
                    raw_line = _read_bounded_line(
                        client,
                        max_bytes=_MAX_FAULT_RPC_LINE_BYTES,
                        timeout=0.2,
                        buf=buf,
                    )
                except TimeoutError:
                    continue
                if raw_line is None:
                    break
                stripped = raw_line.strip()
                if not stripped:
                    continue
                req = json.loads(stripped.decode("utf-8"))
                if not isinstance(req, dict):
                    self.protocol_error = True
                    break
                order_id = str(req.get("order_id", ""))
                fail = self._should_fail(order_id)
                client.sendall((json.dumps({"fail": fail}, separators=(",", ":")) + "\n").encode("utf-8"))
        except _LineTooLongError, UnicodeDecodeError, ValueError:
            self.protocol_error = True
        except OSError:
            pass
        finally:
            with contextlib.suppress(OSError):
                client.close()

    def close(self) -> None:
        close_single_uds_server(
            stop_event=self._stop_event,
            srv=self._srv,
            client=self._client,
            thread=self._thread,
        )


@dataclass
class _PendingControlReply:
    event: threading.Event
    payload: dict[str, Any] | None = None


class _HostControlServer:
    """Single-connection NDJSON command channel driving a PR-01 guest container from the host."""

    def __init__(self) -> None:
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._pending: dict[int, _PendingControlReply] = {}
        self._next_req_id = 1
        self._disconnected = False
        self.implementation: str = "checkout_app"
        self.init_error: str | None = None
        self.protocol_error = False

        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(4)
        self._srv.settimeout(0.1)
        self.port = int(self._srv.getsockname()[1])
        self._client: socket.socket | None = None
        self._thread = threading.Thread(target=self._run_reader, daemon=True)
        self._thread.start()

    def _mark_disconnected(self) -> None:
        with self._lock:
            self._disconnected = True
            pending_list = list(self._pending.values())
        for slot in pending_list:
            slot.event.set()
        self._ready_event.set()

    def _accept_single_client(self) -> socket.socket | None:
        return accept_single_uds_client(self._srv, self._stop_event)

    def _dispatch_message(self, msg: Any) -> None:
        if not isinstance(msg, dict):
            self.protocol_error = True
            return
        msg_type = msg.get("type")
        if msg_type == "ready":
            self.implementation = str(msg.get("implementation") or "checkout_app")
            self._ready_event.set()
        elif msg_type == "init_error":
            self.init_error = str(msg.get("error") or "Guest initialization failed.")
            self._ready_event.set()
        elif msg_type in {"http_response", "pool_stats_response", "shutdown_ack"}:
            raw_req_id = msg.get("req_id")
            if not isinstance(raw_req_id, int) or isinstance(raw_req_id, bool):
                self.protocol_error = True
                return
            with self._lock:
                slot = self._pending.pop(raw_req_id, None)
            if slot is not None:
                slot.payload = msg
                slot.event.set()

    def _run_reader(self) -> None:
        client = self._accept_single_client()
        if client is None:
            self._mark_disconnected()
            return
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with self._send_lock:
            self._client = client
        # Reject any subsequent connections once guest_pr01_runner.py has attached.
        with contextlib.suppress(OSError):
            self._srv.close()

        buf = bytearray()
        try:
            while not self._stop_event.is_set():
                try:
                    raw_line = _read_bounded_line(
                        client,
                        max_bytes=_MAX_CONTROL_RPC_LINE_BYTES,
                        timeout=0.2,
                        buf=buf,
                    )
                except TimeoutError:
                    continue
                if raw_line is None:
                    break
                stripped = raw_line.strip()
                if stripped:
                    self._dispatch_message(json.loads(stripped.decode("utf-8")))
        except _LineTooLongError, UnicodeDecodeError, ValueError:
            self.protocol_error = True
        except OSError:
            pass
        finally:
            self._mark_disconnected()
            with self._send_lock:
                self._client = None
            with contextlib.suppress(OSError):
                client.close()

    def wait_ready(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes],
        cancel_event: threading.Event | None,
    ) -> tuple[bool, bool, bool]:
        """Wait for guest ready or init_error. Returns `(ready_ok, timed_out, cancelled)`."""
        while True:
            if cancel_event is not None and cancel_event.is_set():
                return False, False, True
            if self._ready_event.is_set():
                return (self.init_error is None and not self._disconnected), False, False
            if proc.poll() is not None:
                return False, False, False
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return False, True, False
            self._ready_event.wait(timeout=min(0.05, remaining))

    def _send_and_wait(self, msg: dict[str, Any], *, timeout_sec: float) -> dict[str, Any] | None:
        with self._lock:
            if self._disconnected:
                return None
            req_id = self._next_req_id
            self._next_req_id += 1
            slot = _PendingControlReply(event=threading.Event())
            self._pending[req_id] = slot
        payload = {**msg, "req_id": req_id}
        wire = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        with self._send_lock:
            client = self._client
            if client is None:
                with self._lock:
                    self._pending.pop(req_id, None)
                return None
            try:
                client.sendall(wire)
            except OSError:
                with self._lock:
                    self._pending.pop(req_id, None)
                return None

        finished = slot.event.wait(timeout=max(0.01, timeout_sec))
        if not finished:
            with self._lock:
                self._pending.pop(req_id, None)
            return None
        return slot.payload

    def request_http(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        timeout_sec: float = pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC,
    ) -> tuple[int, dict[str, Any]]:
        reply = self._send_and_wait(
            {
                "type": "http",
                "method": method,
                "path": path,
                "body": body,
                "timeout_sec": timeout_sec,
            },
            timeout_sec=timeout_sec,
        )
        if reply is None:
            return 504, {"error": "host_client_timeout"}
        status = _safe_non_bool_int(reply.get("status"), default=500)
        resp_body = reply.get("body")
        return status, resp_body if isinstance(resp_body, dict) else {}

    def request_pool_stats(self, *, timeout_sec: float = 2.0) -> dict[str, int]:
        reply = self._send_and_wait({"type": "pool_stats"}, timeout_sec=timeout_sec)
        if reply is not None and isinstance(reply.get("pool"), dict):
            pool = reply["pool"]
            return {
                "max_in_use": _safe_non_bool_int(pool.get("max_in_use"), default=0),
                "pool_timeouts": _safe_non_bool_int(pool.get("pool_timeouts"), default=0),
            }
        return {"max_in_use": 0, "pool_timeouts": 0}

    def request_shutdown(self, *, timeout_sec: float = 2.0) -> dict[str, int] | None:
        reply = self._send_and_wait({"type": "shutdown"}, timeout_sec=timeout_sec)
        if reply is not None and isinstance(reply.get("pool"), dict):
            pool = reply["pool"]
            return {
                "max_in_use": _safe_non_bool_int(pool.get("max_in_use"), default=0),
                "pool_timeouts": _safe_non_bool_int(pool.get("pool_timeouts"), default=0),
            }
        return None

    def close(self) -> None:
        self._stop_event.set()
        with self._send_lock:
            client = self._client
        close_single_uds_server(
            stop_event=self._stop_event,
            srv=self._srv,
            client=client,
            thread=self._thread,
        )


def stage_isolated_pr01_fix_bundle(stage_root: Path, *, submission_source: str) -> Path:
    """Export verified zero-leakage PR-01 starter runtime, overlay `checkout.py`, and add guest runner."""
    stage_root.mkdir(parents=True, exist_ok=True)
    stage_root.chmod(0o755)
    pr01_starter.export_starter_repo(stage_root)
    pr01_starter.verify_zero_leakage(stage_root)

    # Remove host-only local test helpers (`stripe_mock.py`, `tests/`, `run_bench.py`, `spec.py`)
    # so the guest sees only the runtime starter modules plus submitted `checkout.py`.
    for rel_file in _PR01_STARTER_PRUNE_FILES:
        target = stage_root / rel_file
        if target.exists():
            target.unlink()
    for rel_dir in _PR01_STARTER_PRUNE_DIRS:
        target_dir = stage_root / rel_dir
        if target_dir.is_dir():
            shutil.rmtree(target_dir)

    checkout_path = stage_root / "checkout.py"
    checkout_path.write_text(submission_source, encoding="utf-8")
    checkout_path.chmod(0o644)

    common_dst = stage_root / "guest_common.py"
    shutil.copyfile(_sandbox_dir() / "guest_common.py", common_dst)
    common_dst.chmod(0o644)

    runner_dst = stage_root / "guest_pr01_runner.py"
    shutil.copyfile(_sandbox_dir() / "guest_pr01_runner.py", runner_dst)
    runner_dst.chmod(0o644)

    for item in stage_root.rglob("*"):
        if item.is_dir():
            item.chmod(0o755)
        elif item.is_file():
            item.chmod(0o644)
    return stage_root


def build_isolated_pr01_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    work_dir: Path,
    data_dir: Path,
    sock_dir: Path,
    image: str,
    config: SandboxConfig,
    selinux_enforcing: bool,
    pool_max_size: int,
    pool_acquire_timeout_sec: float,
    stripe_timeout_sec: float,
    run_id: str | None = None,
) -> list[str]:
    """Build hardened OCI arguments for a PR-01 Track A out-of-container guest instance."""
    ro_opts = "ro,Z" if selinux_enforcing else "ro"
    rw_opts = "rw,Z" if selinux_enforcing else "rw"
    sock_opts = "ro,z" if selinux_enforcing else "ro"
    args = [
        runtime_bin,
        "run",
        "--rm",
        "--pull=never",
        "--name",
        container_name,
    ]
    if run_id is not None:
        args.extend(["--label", f"{SANDBOX_RUN_LABEL_KEY}={run_id}"])
    args.extend(
        [
            "--init",
            "--network",
            "none",
            "--read-only",
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,size={config.tmpfs_size_mb}m",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--pids-limit",
            str(config.pids_limit),
            "--memory",
            config.memory_limit,
            "--cpus",
            config.cpus,
            "--user",
            "65534:65534",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            "-v",
            f"{work_dir}:/work:{ro_opts}",
            "-v",
            f"{data_dir}:/data:{rw_opts}",
            "-v",
            f"{sock_dir}:{_CONTAINER_UDS_DIR}:{sock_opts}",
            "-w",
            "/work",
            image,
            "python3",
            "-I",
            "-B",
            "/work/guest_pr01_runner.py",
            "--work-dir",
            "/work",
            "--db-path",
            "/data/checkout.db",
            "--uds-dir",
            _CONTAINER_UDS_DIR,
            "--pool-max-size",
            str(pool_max_size),
            "--pool-acquire-timeout",
            str(pool_acquire_timeout_sec),
            "--stripe-timeout",
            str(stripe_timeout_sec),
        ]
    )
    return args


def _safe_rmtree(path: Path, *, runtime_name: str, runtime_bin: str) -> None:
    try:
        shutil.rmtree(path)
    except OSError:
        if runtime_name == "podman":
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                subprocess.run(
                    [runtime_bin, "unshare", "rm", "-rf", str(path)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=5.0,
                    check=False,
                )
        shutil.rmtree(path, ignore_errors=True)


def _copy_regular_bounded_file(src: Path, dst: Path, *, max_bytes: int, required: bool) -> bool:
    """Safely copy a regular file without following symlinks, blocking on FIFOs, or exceeding max_bytes."""
    try:
        fd = os.open(str(src), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return not required
    except OSError:
        return False

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > max_bytes:
            return False
        total = 0
        with os.fdopen(fd, "rb") as src_fh:
            fd = -1
            with dst.open("wb") as dst_fh:
                while True:
                    chunk = src_fh.read(65536)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > max_bytes:
                        return False
                    dst_fh.write(chunk)
        return True
    except OSError:
        return False
    finally:
        if fd >= 0:
            with contextlib.suppress(OSError):
                os.close(fd)


def _validate_orders_table_schema(conn: sqlite3.Connection) -> bool:
    """Confirm `orders` is a plain SQLite table with no generated columns, views, or triggers."""
    schema_rows = [
        (str(r[0]), r[1]) for r in conn.execute("SELECT type, sql FROM sqlite_master WHERE lower(name) = 'orders'")
    ]
    if (
        len(schema_rows) != 1
        or schema_rows[0][0] != "table"
        or not isinstance(schema_rows[0][1], str)
        or schema_rows[0][1].lstrip().upper().startswith("CREATE VIRTUAL TABLE")
    ):
        return False

    suspicious = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE lower(tbl_name) = 'orders' AND type IN ('trigger', 'view') LIMIT 1"
    ).fetchone()
    if suspicious is not None:
        return False

    xinfo_rows = conn.execute("PRAGMA table_xinfo(orders)").fetchall()
    col_names: set[str] = set()
    for col in xinfo_rows:
        hidden = col["hidden"]
        name = col["name"]
        if not isinstance(hidden, int) or isinstance(hidden, bool) or hidden != 0 or not isinstance(name, str):
            return False
        col_names.add(name.lower())
    return bool(xinfo_rows) and _AUDIT_REQUIRED_ORDER_COLS.issubset(col_names)


def _audit_sqlite_orders(data_dir: Path) -> list[dict[str, Any]] | None:
    """Safely copy SQLite WAL files into host storage and audit `orders` rows with strict bounds.

    Returns `None` on any security or schema violation (symlink, FIFO, oversize file, non-table
    `orders` view, generated column, trigger, query timeout, malformed row types, or SQLite error).
    """
    with tempfile.TemporaryDirectory(prefix="pr-db-audit-") as audit_tmp:
        audit_root = Path(audit_tmp)
        for suffix in ("", "-wal", "-shm"):
            candidate = data_dir / f"checkout.db{suffix}"
            if not _copy_regular_bounded_file(
                candidate,
                audit_root / candidate.name,
                max_bytes=_MAX_AUDIT_DB_FILE_BYTES,
                required=(suffix == ""),
            ):
                return None

        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(str(audit_root / "checkout.db"), timeout=2.0)
            conn.row_factory = sqlite3.Row
            conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, _AUDIT_SQLITE_MAX_LENGTH)
            conn.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, _AUDIT_SQLITE_MAX_SQL_LENGTH)
            conn.setlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH, _AUDIT_SQLITE_MAX_EXPR_DEPTH)
            conn.execute("PRAGMA trusted_schema = OFF")
            conn.execute("PRAGMA query_only = ON")
            query_deadline = time.monotonic() + _AUDIT_SQLITE_DEADLINE_SEC

            def _check_deadline() -> int:
                return 1 if time.monotonic() > query_deadline else 0

            conn.set_progress_handler(_check_deadline, 1000)
            if not _validate_orders_table_schema(conn):
                return None

            rows = conn.execute(
                f"SELECT order_id, amount_cents, status, charge_id FROM orders LIMIT {_AUDIT_ORDERS_LIMIT}"
            ).fetchall()
            parsed_rows: list[dict[str, Any]] = []
            for r in rows:
                order_id = r["order_id"]
                amount_cents = r["amount_cents"]
                status = r["status"]
                charge_id = r["charge_id"]
                if (
                    not isinstance(order_id, str)
                    or not isinstance(status, str)
                    or not isinstance(amount_cents, int)
                    or isinstance(amount_cents, bool)
                    or (charge_id is not None and not isinstance(charge_id, str))
                ):
                    return None
                parsed_rows.append(
                    {
                        "order_id": order_id,
                        "amount_cents": amount_cents,
                        "status": status,
                        "charge_id": charge_id,
                    }
                )
            return parsed_rows
        except TypeError, ValueError, sqlite3.Error:
            return None
        finally:
            if conn is not None:
                with contextlib.suppress(sqlite3.Error):
                    conn.set_progress_handler(None, 0)
                with contextlib.suppress(sqlite3.Error):
                    conn.close()


def _stripe_ledger_payload(stripe: pr01_stripe.StripeMockServer) -> dict[str, Any]:
    return {
        "charges": [
            {
                "charge_id": c.charge_id,
                "order_id": c.order_id,
                "amount_cents": c.amount_cents,
                "idempotency_key": c.idempotency_key,
            }
            for c in stripe.ledger()
        ]
    }


@dataclass
class _GuestContainerSession:
    container_name: str
    proc: subprocess.Popen[bytes]
    stdout_sink: list[tuple[bytes, bool]]
    stderr_sink: list[tuple[bytes, bool]]
    reader_errors: list[Exception]
    started_threads: list[threading.Thread]
    stderr_tail: str = ""
    stderr_truncated: bool = False
    exit_code: int = -1
    cleanup_failed: bool = False


def _launch_pr01_container(
    *,
    cmd: list[str],
    runtime_bin: str,
    container_name: str,
    max_output_bytes: int,
) -> _GuestContainerSession:
    try:
        proc = subprocess.Popen(
            cmd,
            env=_split_runtime_env({}),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise SandboxError(f"Failed to launch container runtime {runtime_bin!r} for {container_name}: {exc}") from exc

    stdout_sink: list[tuple[bytes, bool]] = []
    stderr_sink: list[tuple[bytes, bool]] = []
    reader_errors: list[Exception] = []
    started_threads: list[threading.Thread] = []
    _start_stream_readers(
        proc,
        max_output_bytes=max_output_bytes,
        stdout_sink=stdout_sink,
        stderr_sink=stderr_sink,
        reader_errors=reader_errors,
        started=started_threads,
    )
    return _GuestContainerSession(
        container_name=container_name,
        proc=proc,
        stdout_sink=stdout_sink,
        stderr_sink=stderr_sink,
        reader_errors=reader_errors,
        started_threads=started_threads,
    )


def _finish_pr01_container(
    session: _GuestContainerSession,
    *,
    runtime_name: str,
    runtime_bin: str,
    cleanup_timeout_sec: float,
    force_kill: bool,
    grace_sec: float = 3.0,
) -> None:
    removed = False
    if force_kill:
        session.exit_code, removed = _force_kill_and_teardown_container(
            session.proc,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            container_name=session.container_name,
            cleanup_timeout_sec=cleanup_timeout_sec,
        )
        session.cleanup_failed = not removed
    else:
        try:
            session.exit_code = session.proc.wait(timeout=max(0.2, grace_sec))
        except subprocess.TimeoutExpired:
            session.exit_code, removed = _force_kill_and_teardown_container(
                session.proc,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                container_name=session.container_name,
                cleanup_timeout_sec=cleanup_timeout_sec,
            )
            session.cleanup_failed = not removed

    if session.exit_code != 0 and not removed and not session.cleanup_failed:
        removed = _force_remove_container(runtime_bin, session.container_name, cleanup_timeout_sec)
        session.cleanup_failed = not removed

    with contextlib.suppress(RuntimeError):
        _join_stream_readers(session.started_threads, session.reader_errors, container_name=session.container_name)
    for thread in session.started_threads:
        thread.join(timeout=1.0)

    err_bytes, err_truncated = session.stderr_sink[0] if session.stderr_sink else (b"", False)
    raw_stderr = err_bytes.decode("utf-8", errors="replace").strip()
    if len(raw_stderr) > STDERR_TAIL_CHARS:
        raw_stderr = raw_stderr[-STDERR_TAIL_CHARS:]
        err_truncated = True
    session.stderr_tail = raw_stderr
    session.stderr_truncated = err_truncated


@dataclass
class _ScheduleOutcome:
    schedule_name: str
    implementation: str = "checkout_app"
    telemetry: pr01_grader.ObservableTelemetry | None = None
    invariants: dict[str, bool] | None = None
    passed: bool = False
    fault_injection_bypassed: bool = False
    timed_out: bool = False
    cancelled: bool = False
    error: str | None = None
    stderr_tail: str = ""
    stderr_truncated: bool = False
    cleanup_failed: bool = False
    image_missing: bool = False
    exit_code: int = 0
    containers: tuple[str, ...] = ()


def _drive_single_phase_burst(
    *,
    control: _HostControlServer,
    schedule: pr01_grader.WorkloadSchedule,
    deadline: float,
) -> tuple[list[tuple[int, float]], float, int, dict[str, int], bool]:
    t_start = time.perf_counter()

    def _fire_order(oid: str) -> tuple[int, float]:
        t_req = time.perf_counter()
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return 504, 0.0
        req_timeout = min(pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC, remaining)
        status, _ = control.request_http(
            "POST",
            "/checkout",
            body={"order_id": oid, "amount_cents": pr01_grader.ORDER_AMOUNT_CENTS},
            timeout_sec=req_timeout,
        )
        return status, (time.perf_counter() - t_req) * 1000.0

    with ThreadPoolExecutor(max_workers=schedule.concurrency) as executor:
        outcomes = list(executor.map(_fire_order, schedule.order_ids))

    if time.monotonic() >= deadline:
        return outcomes, 0.0, 504, {"max_in_use": 0, "pool_timeouts": 0}, True

    elapsed_ms = round((time.perf_counter() - t_start) * 1000.0, 1)
    time.sleep(0.08)
    reconcile_timeout = min(pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC, max(0.05, deadline - time.monotonic()))
    reconcile_status, _ = control.request_http("POST", "/_reconcile", body={}, timeout_sec=reconcile_timeout)
    if time.monotonic() >= deadline:
        return outcomes, elapsed_ms, reconcile_status, {"max_in_use": 0, "pool_timeouts": 0}, True
    pool_stats = control.request_pool_stats(timeout_sec=min(2.0, max(0.1, deadline - time.monotonic())))
    shutdown_stats = control.request_shutdown(timeout_sec=min(2.0, max(0.1, deadline - time.monotonic())))
    if shutdown_stats is not None:
        pool_stats = shutdown_stats
    return outcomes, elapsed_ms, reconcile_status, pool_stats, False


def _build_single_phase_telemetry(
    *,
    schedule: pr01_grader.WorkloadSchedule,
    data_dir: Path,
    stripe: pr01_stripe.StripeMockServer,
    outcomes: list[tuple[int, float]],
    elapsed_ms: float,
    reconcile_status: int,
    pool_stats: dict[str, int],
) -> tuple[pr01_grader.ObservableTelemetry, bool]:
    orders_rows = _audit_sqlite_orders(data_dir)
    db_audit_ok = orders_rows is not None
    ledger_payload = _stripe_ledger_payload(stripe)
    latencies = sorted(lat for _, lat in outcomes)
    p99_idx = min(len(latencies) - 1, int(0.99 * len(latencies)))
    p99_ms = round(latencies[p99_idx], 1)
    http_5xx = sum(1 for st, _ in outcomes if st >= 500) + (1 if reconcile_status >= 500 else 0)
    charge_cnt, dups, orph, verified = pr01_grader._compute_settlement_counts(
        schedule.order_ids,
        {"orders": orders_rows or []},
        ledger_payload,
    )
    return (
        pr01_grader.ObservableTelemetry(
            schedule_name=schedule.name,
            is_crash_restart=False,
            total_orders=len(schedule.order_ids),
            p99_ms=p99_ms,
            elapsed_ms=elapsed_ms,
            pool_max_in_use=int(pool_stats["max_in_use"]),
            pool_timeouts=int(pool_stats["pool_timeouts"]),
            http_5xx=http_5xx,
            stripe_charge_count=charge_cnt,
            duplicate_charges=dups,
            orphaned_paid_charges=orph,
            verified_paid_matches=verified,
        ),
        db_audit_ok,
    )


def _check_post_charge_fault_bypassed(
    *,
    target_order_ids: frozenset[str],
    stripe: pr01_stripe.StripeMockServer,
    injected_fault_orders: frozenset[str],
    pre_recovery_orders: list[dict[str, Any]] | None = None,
    require_unpaid_before_recovery: bool = False,
) -> bool:
    """Return True if any charged target order bypassed host-injected commit faults."""
    charged_targets = target_order_ids & {c.order_id for c in stripe.ledger()}
    if not charged_targets:
        return False
    if not (charged_targets <= injected_fault_orders):
        return True
    if require_unpaid_before_recovery:
        if pre_recovery_orders is None:
            return True
        by_id = {o["order_id"]: o for o in pre_recovery_orders}
        if any(by_id.get(oid, {}).get("status") == "PAID" for oid in charged_targets):
            return True
    return False


def _run_pr01_single_phase_isolated(
    *,
    schedule: pr01_grader.WorkloadSchedule,
    work_dir: Path,
    tmp_root: Path,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / f"phase-{schedule.name}", 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o777)
    ctl_dir = phase_root / "c"

    fresh_db_faults = pr01_db.DbFaultConfig(
        slow_query_order_ids=schedule.db_faults.slow_query_order_ids,
        slow_query_delay_sec=schedule.db_faults.slow_query_delay_sec,
        fail_post_charge_commit_order_ids=schedule.db_faults.fail_post_charge_commit_order_ids,
    )
    stripe = pr01_stripe.StripeMockServer(schedule=schedule.stripe_faults)
    stripe_port = int(stripe.base_url.rsplit(":", 1)[1])
    fault_rpc = _HostFaultRpcServer(stripe=stripe, db_faults=fresh_db_faults)
    control = _HostControlServer()
    container_name = f"proofrig-iso-pr01-{schedule.name[:6]}-{secrets.token_hex(6)}"
    endpoints = (
        (_STRIPE_SOCK_NAME, "127.0.0.1", stripe_port, "/v1/charges"),
        (_CONTROL_SOCK_NAME, "127.0.0.1", control.port, None),
        (_FAULT_SOCK_NAME, "127.0.0.1", fault_rpc.port, None),
    )

    session: _GuestContainerSession | None = None
    try:
        with _managed_uds_relays_in_tempdir(
            endpoints=endpoints, ctl_dir=ctl_dir, selinux_enforcing=selinux_enforcing
        ) as sock_dir:
            cmd = build_isolated_pr01_container_args(
                runtime_bin,
                container_name=container_name,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                pool_max_size=schedule.pool_max_size,
                pool_acquire_timeout_sec=schedule.pool_acquire_timeout_sec,
                stripe_timeout_sec=schedule.stripe_timeout_sec,
                run_id=run_id,
            )
            session = _launch_pr01_container(
                cmd=cmd,
                runtime_bin=runtime_bin,
                container_name=container_name,
                max_output_bytes=cfg.max_output_bytes,
            )
            ready_ok, timed_out, cancelled = control.wait_ready(
                deadline=deadline,
                proc=session.proc,
                cancel_event=cancel_event,
            )
            if not ready_ok:
                _finish_pr01_container(
                    session,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                    force_kill=timed_out or cancelled or session.proc.poll() is None,
                )
                image_missing = _is_missing_local_image_error(session.stderr_tail, exit_code=session.exit_code)
                err = (
                    _missing_image_message(image)
                    if image_missing
                    else (control.init_error or f"PR-01 guest container failed to start (exit {session.exit_code}).")
                )
                return _ScheduleOutcome(
                    schedule_name=schedule.name,
                    timed_out=timed_out,
                    cancelled=cancelled,
                    error=None if (timed_out or cancelled) else err,
                    stderr_tail=session.stderr_tail,
                    stderr_truncated=session.stderr_truncated,
                    cleanup_failed=session.cleanup_failed,
                    image_missing=image_missing,
                    exit_code=session.exit_code,
                    containers=(container_name,),
                )

            outcomes, elapsed_ms, reconcile_status, pool_stats, burst_timed_out = _drive_single_phase_burst(
                control=control,
                schedule=schedule,
                deadline=deadline,
            )
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=burst_timed_out,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )
            if burst_timed_out:
                return _ScheduleOutcome(
                    schedule_name=schedule.name,
                    implementation=control.implementation,
                    timed_out=True,
                    stderr_tail=session.stderr_tail,
                    stderr_truncated=session.stderr_truncated,
                    cleanup_failed=session.cleanup_failed,
                    exit_code=session.exit_code,
                    containers=(container_name,),
                )

        telemetry, db_audit_ok = _build_single_phase_telemetry(
            schedule=schedule,
            data_dir=data_dir,
            stripe=stripe,
            outcomes=outcomes,
            elapsed_ms=elapsed_ms,
            reconcile_status=reconcile_status,
            pool_stats=pool_stats,
        )
        fault_bypassed = _check_post_charge_fault_bypassed(
            target_order_ids=schedule.db_faults.fail_post_charge_commit_order_ids,
            stripe=stripe,
            injected_fault_orders=fault_rpc.injected_fault_orders,
        )
        checks = pr01_grader.invariants(telemetry)
        host_integrity_ok = (
            db_audit_ok and (not fault_bypassed) and (not control.protocol_error) and (not fault_rpc.protocol_error)
        )
        if not host_integrity_ok:
            checks["ExecutionIntegrity"] = False
        sched_passed = all(checks.values())
        return _ScheduleOutcome(
            schedule_name=schedule.name,
            implementation=control.implementation,
            telemetry=telemetry,
            invariants=checks,
            passed=sched_passed,
            fault_injection_bypassed=fault_bypassed,
            stderr_tail=session.stderr_tail,
            stderr_truncated=session.stderr_truncated,
            cleanup_failed=session.cleanup_failed,
            exit_code=session.exit_code,
            containers=(container_name,),
        )
    except BaseException:
        if session is not None and session.proc.poll() is None:
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )
        raise
    finally:
        control.close()
        fault_rpc.close()
        stripe.close()


def _run_pr01_crash_restart_phase1(
    *,
    order_ids: tuple[str, ...],
    work_dir: Path,
    data_dir: Path,
    phase_root: Path,
    stripe: pr01_stripe.StripeMockServer,
    stripe_port: int,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> tuple[int, _ScheduleOutcome | None, str, str, bool, bool, bool]:
    """Run crash_restart Phase 1, forcibly kill container #1, and audit Phase 1 fault enforcement."""
    ctl_dir1 = phase_root / "c1"
    target_fault_orders = frozenset(order_ids)
    fault_rpc1 = _HostFaultRpcServer(
        stripe=stripe,
        db_faults=pr01_db.DbFaultConfig(),
        persistent_fail_order_ids=target_fault_orders,
    )
    control1 = _HostControlServer()
    cname1 = f"proofrig-iso-pr01-cr1-{secrets.token_hex(6)}"
    endpoints1 = (
        (_STRIPE_SOCK_NAME, "127.0.0.1", stripe_port, "/v1/charges"),
        (_CONTROL_SOCK_NAME, "127.0.0.1", control1.port, None),
        (_FAULT_SOCK_NAME, "127.0.0.1", fault_rpc1.port, None),
    )

    session1: _GuestContainerSession | None = None
    http_5xx = 0
    try:
        with _managed_uds_relays_in_tempdir(
            endpoints=endpoints1, ctl_dir=ctl_dir1, selinux_enforcing=selinux_enforcing
        ) as sock_dir1:
            cmd1 = build_isolated_pr01_container_args(
                runtime_bin,
                container_name=cname1,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir1,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                pool_max_size=8,
                pool_acquire_timeout_sec=0.25,
                stripe_timeout_sec=pr01_grader.DEFAULT_STRIPE_TIMEOUT_SEC,
                run_id=run_id,
            )
            session1 = _launch_pr01_container(
                cmd=cmd1,
                runtime_bin=runtime_bin,
                container_name=cname1,
                max_output_bytes=cfg.max_output_bytes,
            )
            ready_ok, timed_out, cancelled = control1.wait_ready(
                deadline=deadline,
                proc=session1.proc,
                cancel_event=cancel_event,
            )
            if not ready_ok:
                _finish_pr01_container(
                    session1,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                    force_kill=True,
                )
                image_missing = _is_missing_local_image_error(session1.stderr_tail, exit_code=session1.exit_code)
                err = (
                    _missing_image_message(image)
                    if image_missing
                    else (
                        control1.init_error
                        or f"PR-01 crash_restart phase 1 failed to start (exit {session1.exit_code})."
                    )
                )
                return (
                    0,
                    _ScheduleOutcome(
                        schedule_name="crash_restart",
                        timed_out=timed_out,
                        cancelled=cancelled,
                        error=None if (timed_out or cancelled) else err,
                        stderr_tail=session1.stderr_tail,
                        stderr_truncated=session1.stderr_truncated,
                        cleanup_failed=session1.cleanup_failed,
                        image_missing=image_missing,
                        exit_code=session1.exit_code,
                        containers=(cname1,),
                    ),
                    cname1,
                    control1.implementation,
                    session1.stderr_truncated,
                    session1.cleanup_failed,
                    False,
                )

            for oid in order_ids:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    _finish_pr01_container(
                        session1,
                        runtime_name=runtime_name,
                        runtime_bin=runtime_bin,
                        cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                        force_kill=True,
                    )
                    return (
                        http_5xx,
                        _ScheduleOutcome(
                            schedule_name="crash_restart",
                            implementation=control1.implementation,
                            timed_out=True,
                            stderr_tail=session1.stderr_tail,
                            stderr_truncated=session1.stderr_truncated,
                            cleanup_failed=session1.cleanup_failed,
                            exit_code=session1.exit_code,
                            containers=(cname1,),
                        ),
                        cname1,
                        control1.implementation,
                        session1.stderr_truncated,
                        session1.cleanup_failed,
                        False,
                    )
                st, _ = control1.request_http(
                    "POST",
                    "/checkout",
                    body={"order_id": oid, "amount_cents": pr01_grader.ORDER_AMOUNT_CENTS},
                    timeout_sec=min(pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC, remaining),
                )
                if st >= 500:
                    http_5xx += 1

            # True process death: forcibly kill container #1 (`rm -f --time 0`) so zero RAM state survives.
            _finish_pr01_container(
                session1,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )

        phase1_orders = _audit_sqlite_orders(data_dir)
        phase1_bypassed = (
            control1.protocol_error
            or fault_rpc1.protocol_error
            or _check_post_charge_fault_bypassed(
                target_order_ids=target_fault_orders,
                stripe=stripe,
                injected_fault_orders=fault_rpc1.injected_fault_orders,
                pre_recovery_orders=phase1_orders,
                require_unpaid_before_recovery=True,
            )
        )
        return (
            http_5xx,
            None,
            cname1,
            control1.implementation,
            session1.stderr_truncated,
            session1.cleanup_failed,
            phase1_bypassed,
        )
    except BaseException:
        if session1 is not None and session1.proc.poll() is None:
            _finish_pr01_container(
                session1,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )
        raise
    finally:
        control1.close()
        fault_rpc1.close()


def _run_pr01_crash_restart_phase2(
    *,
    work_dir: Path,
    data_dir: Path,
    phase_root: Path,
    stripe: pr01_stripe.StripeMockServer,
    stripe_port: int,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
    cname1: str,
    impl_name: str,
    trunc1: bool,
    cleanup_failed1: bool,
) -> tuple[int, dict[str, int], _ScheduleOutcome | None, str, str, str, bool, bool, int, bool]:
    """Boot container #2 against the same /data directory with faults cleared and run /_reconcile."""
    ctl_dir2 = phase_root / "c2"
    fault_rpc2 = _HostFaultRpcServer(stripe=stripe, db_faults=pr01_db.DbFaultConfig())
    control2 = _HostControlServer()
    cname2 = f"proofrig-iso-pr01-cr2-{secrets.token_hex(6)}"
    endpoints2 = (
        (_STRIPE_SOCK_NAME, "127.0.0.1", stripe_port, "/v1/charges"),
        (_CONTROL_SOCK_NAME, "127.0.0.1", control2.port, None),
        (_FAULT_SOCK_NAME, "127.0.0.1", fault_rpc2.port, None),
    )
    session2: _GuestContainerSession | None = None
    try:
        with _managed_uds_relays_in_tempdir(
            endpoints=endpoints2, ctl_dir=ctl_dir2, selinux_enforcing=selinux_enforcing
        ) as sock_dir2:
            cmd2 = build_isolated_pr01_container_args(
                runtime_bin,
                container_name=cname2,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir2,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                pool_max_size=8,
                pool_acquire_timeout_sec=0.25,
                stripe_timeout_sec=pr01_grader.DEFAULT_STRIPE_TIMEOUT_SEC,
                run_id=run_id,
            )
            session2 = _launch_pr01_container(
                cmd=cmd2,
                runtime_bin=runtime_bin,
                container_name=cname2,
                max_output_bytes=cfg.max_output_bytes,
            )
            ready_ok, timed_out, cancelled = control2.wait_ready(
                deadline=deadline,
                proc=session2.proc,
                cancel_event=cancel_event,
            )
            if not ready_ok:
                _finish_pr01_container(
                    session2,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                    force_kill=True,
                )
                err = control2.init_error or f"PR-01 crash_restart phase 2 failed to start (exit {session2.exit_code})."
                failure = _ScheduleOutcome(
                    schedule_name="crash_restart",
                    implementation=impl_name,
                    timed_out=timed_out,
                    cancelled=cancelled,
                    error=None if (timed_out or cancelled) else err,
                    stderr_tail=session2.stderr_tail,
                    stderr_truncated=trunc1 or session2.stderr_truncated,
                    cleanup_failed=cleanup_failed1 or session2.cleanup_failed,
                    exit_code=session2.exit_code,
                    containers=(cname1, cname2),
                )
                return (
                    0,
                    {},
                    failure,
                    cname2,
                    impl_name,
                    session2.stderr_tail,
                    trunc1,
                    cleanup_failed1,
                    session2.exit_code,
                    True,
                )

            time.sleep(0.06)
            reconcile_timeout = min(
                pr01_grader.DEFAULT_CLIENT_HTTP_TIMEOUT_SEC,
                max(0.05, deadline - time.monotonic()),
            )
            reconcile_st, _ = control2.request_http("POST", "/_reconcile", body={}, timeout_sec=reconcile_timeout)
            pool_stats = control2.request_pool_stats(timeout_sec=min(2.0, max(0.1, deadline - time.monotonic())))
            shutdown_stats = control2.request_shutdown(timeout_sec=min(2.0, max(0.1, deadline - time.monotonic())))
            if shutdown_stats is not None:
                pool_stats = shutdown_stats
            _finish_pr01_container(
                session2,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=False,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )
            return (
                1 if reconcile_st >= 500 else 0,
                pool_stats,
                None,
                cname2,
                control2.implementation or impl_name,
                session2.stderr_tail,
                trunc1 or session2.stderr_truncated,
                cleanup_failed1 or session2.cleanup_failed,
                session2.exit_code,
                control2.protocol_error or fault_rpc2.protocol_error,
            )
    except BaseException:
        if session2 is not None and session2.proc.poll() is None:
            _finish_pr01_container(
                session2,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )
        raise
    finally:
        control2.close()
        fault_rpc2.close()


def _run_pr01_crash_restart_isolated(
    *,
    work_dir: Path,
    tmp_root: Path,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _ScheduleOutcome:
    order_ids = _PR01_CRASH_ORDER_IDS
    phase_root = _mkdir_chmod(tmp_root / "phase-crash", 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o777)

    stripe = pr01_stripe.StripeMockServer(schedule=pr01_stripe.StripeFaultSchedule())
    stripe_port = int(stripe.base_url.rsplit(":", 1)[1])
    t0 = time.perf_counter()

    try:
        http_5xx, phase1_failure, cname1, impl_name, trunc1, cleanup_failed1, phase1_bypassed = (
            _run_pr01_crash_restart_phase1(
                order_ids=order_ids,
                work_dir=work_dir,
                data_dir=data_dir,
                phase_root=phase_root,
                stripe=stripe,
                stripe_port=stripe_port,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                image=image,
                cfg=cfg,
                selinux_enforcing=selinux_enforcing,
                run_id=run_id,
                deadline=deadline,
                cancel_event=cancel_event,
            )
        )
        if phase1_failure is not None:
            return phase1_failure

        extra_5xx, pool_stats, phase2_failure, cname2, final_impl, stderr2, trunc2, cleanup2, exit2, phase2_proto = (
            _run_pr01_crash_restart_phase2(
                work_dir=work_dir,
                data_dir=data_dir,
                phase_root=phase_root,
                stripe=stripe,
                stripe_port=stripe_port,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                image=image,
                cfg=cfg,
                selinux_enforcing=selinux_enforcing,
                run_id=run_id,
                deadline=deadline,
                cancel_event=cancel_event,
                cname1=cname1,
                impl_name=impl_name,
                trunc1=trunc1,
                cleanup_failed1=cleanup_failed1,
            )
        )
        if phase2_failure is not None:
            return phase2_failure

        orders_rows = _audit_sqlite_orders(data_dir)
        db_audit_ok = orders_rows is not None
        ledger_payload = _stripe_ledger_payload(stripe)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        charge_cnt, dups, orph, verified = pr01_grader._compute_settlement_counts(
            order_ids,
            {"orders": orders_rows or []},
            ledger_payload,
        )
        telemetry = pr01_grader.ObservableTelemetry(
            schedule_name="crash_restart",
            is_crash_restart=True,
            total_orders=len(order_ids),
            p99_ms=None,
            elapsed_ms=elapsed_ms,
            pool_max_in_use=int(pool_stats["max_in_use"]),
            pool_timeouts=int(pool_stats["pool_timeouts"]),
            http_5xx=http_5xx + extra_5xx,
            stripe_charge_count=charge_cnt,
            duplicate_charges=dups,
            orphaned_paid_charges=orph,
            verified_paid_matches=verified,
        )
        checks = pr01_grader.invariants(telemetry)
        host_integrity_ok = db_audit_ok and (not phase1_bypassed) and (not phase2_proto)
        if not host_integrity_ok:
            checks["ExecutionIntegrity"] = False
        crash_passed = all(checks.values())
        return _ScheduleOutcome(
            schedule_name="crash_restart",
            implementation=final_impl,
            telemetry=telemetry,
            invariants=checks,
            passed=crash_passed,
            fault_injection_bypassed=phase1_bypassed,
            stderr_tail=stderr2,
            stderr_truncated=trunc2,
            cleanup_failed=cleanup2,
            exit_code=exit2,
            containers=(cname1, cname2),
        )
    finally:
        stripe.close()


def _merge_stderr_tails(outcomes: Sequence[_ScheduleOutcome]) -> tuple[str, bool]:
    parts = [o.stderr_tail for o in outcomes if o.stderr_tail]
    combined = "\n".join(parts)
    truncated = any(o.stderr_truncated for o in outcomes)
    if len(combined) > STDERR_TAIL_CHARS:
        combined = combined[-STDERR_TAIL_CHARS:]
        truncated = True
    return combined, truncated


def _finalize_pr01_fix_result(
    *,
    outcomes: Sequence[_ScheduleOutcome],
    runtime_name: str,
    image: str,
    image_digest: str | None,
    submission_sha256: str,
    group_name: str,
    submission_id: str,
    wall_ms: float,
    timeout_sec: float,
) -> SandboxGradeResult:
    stderr_tail, stderr_truncated = _merge_stderr_tails(outcomes)
    cleanup_failed = any(o.cleanup_failed for o in outcomes)
    last = outcomes[-1]

    if last.cancelled or last.timed_out or last.error is not None or last.image_missing:
        if last.cancelled:
            msg = "Sandbox execution cancelled due to server shutdown."
        elif last.timed_out:
            msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        else:
            msg = last.error or _missing_image_message(image, runtime_name=runtime_name)
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {group_name}."
        return SandboxGradeResult(
            scenario="pr01",
            submission_kind="fix",
            runtime=runtime_name,
            image=image,
            container_name=group_name,
            ok=False,
            passed=False,
            timed_out=last.timed_out,
            exit_code=last.exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            image_missing=last.image_missing,
            submission_id=submission_id,
        )

    schedule_reports: list[dict[str, Any]] = []
    all_passed = True
    any_fault_bypassed = False
    containers: list[str] = []
    impl_name = "checkout_app"
    for item in outcomes:
        assert item.telemetry is not None
        impl_name = item.implementation
        all_passed = all_passed and item.passed
        any_fault_bypassed = any_fault_bypassed or item.fault_injection_bypassed
        containers.extend(item.containers)
        checks = dict(item.invariants) if item.invariants is not None else pr01_grader.invariants(item.telemetry)
        if not item.passed and all(checks.values()):
            checks["ExecutionIntegrity"] = False
        schedule_reports.append(
            {
                "schedule": item.telemetry.schedule_name,
                "passed": item.passed,
                "invariants": checks,
                "fault_injection_bypassed": item.fault_injection_bypassed,
                "telemetry": asdict(item.telemetry),
            }
        )

    ok = not cleanup_failed
    passed = all_passed and ok
    report: dict[str, Any] = {
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": "pr01",
        "kind": "fix",
        "implementation": impl_name,
        "fault_injection_bypassed": any_fault_bypassed,
        "schedules": schedule_reports,
        "containers": containers,
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario="pr01",
        submission_kind="fix",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {group_name}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario="pr01",
        submission_kind="fix",
        runtime=runtime_name,
        image=image,
        container_name=group_name,
        ok=ok,
        passed=passed,
        timed_out=False,
        exit_code=0,
        wall_time_ms=wall_ms,
        report=report,
        error=err,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        submission_id=submission_id,
    )


def grade_pr01_fix_isolated(
    *,
    submission_source: str,
    config: SandboxConfig | None = None,
) -> SandboxGradeResult:
    """Grade PR-01 Track A (`checkout.py`) strictly out-of-container across all 3 fault schedules."""
    cfg = config or SandboxConfig()
    _validate_sandbox_config(cfg)
    validated_source = _validate_submission_source(submission_source)
    image = resolve_effective_image(cfg)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")

    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")
    selinux = is_selinux_enforcing()
    submission_id = new_submission_id()
    group_name = f"proofrig-iso-pr01-{secrets.token_hex(6)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario="pr01",
        submission_kind="fix",
        runtime_name=runtime_name,
        image=image,
        container_name=group_name,
        submission_id=submission_id,
    )
    if early_err is not None:
        return early_err

    t0 = time.perf_counter()
    deadline = time.monotonic() + cfg.timeout_sec
    submission_sha256 = hashlib.sha256(validated_source.encode("utf-8")).hexdigest()

    with oci_mount_tempdir(prefix="pr-iso-", manage_cleanup=False) as tmp_root:
        tmp_root.chmod(0o755)
        try:
            work_dir = tmp_root / "w"
            stage_isolated_pr01_fix_bundle(work_dir, submission_source=validated_source)

            schedules = (pr01_grader.make_visible_schedule(), pr01_grader.make_withheld_schedule())
            outcomes: list[_ScheduleOutcome] = []
            for sched in schedules:
                outcome = _run_pr01_single_phase_isolated(
                    schedule=sched,
                    work_dir=work_dir,
                    tmp_root=tmp_root,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    image=image,
                    cfg=cfg,
                    selinux_enforcing=selinux,
                    run_id=run_id,
                    deadline=deadline,
                    cancel_event=cancel_event,
                )
                outcomes.append(outcome)
                if outcome.timed_out or outcome.cancelled or outcome.error is not None or outcome.image_missing:
                    break
            else:
                outcomes.append(
                    _run_pr01_crash_restart_isolated(
                        work_dir=work_dir,
                        tmp_root=tmp_root,
                        runtime_name=runtime_name,
                        runtime_bin=runtime_bin,
                        image=image,
                        cfg=cfg,
                        selinux_enforcing=selinux,
                        run_id=run_id,
                        deadline=deadline,
                        cancel_event=cancel_event,
                    )
                )
        finally:
            _safe_rmtree(tmp_root, runtime_name=runtime_name, runtime_bin=runtime_bin)

    return _finalize_pr01_fix_result(
        outcomes=outcomes,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        group_name=group_name,
        submission_id=submission_id,
        wall_ms=round((time.perf_counter() - t0) * 1000.0, 1),
        timeout_sec=cfg.timeout_sec,
    )


class Pr01OutOfContainerFixVerifier:
    """PR-01 Track A implementation of `OutOfContainerFixProtocol`."""

    scenario: ScenarioId = "pr01"
    protocol_spec: FixProtocolSpec = OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr01"]

    def grade_fix(
        self,
        submission_source: str,
        *,
        config: SandboxConfig | None = None,
    ) -> SandboxGradeResult:
        return grade_pr01_fix_isolated(submission_source=submission_source, config=config)


# ---------------------------------------------------------------------------
# Track A (`fix.py`) PR-02 host-side staging, device RPC, auditing, and scoring
# ---------------------------------------------------------------------------


def _is_strict_int(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> TypeGuard[int | float]:
    if not isinstance(value, int | float) or isinstance(value, bool):
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def _extract_prefixed_error(stderr_tail: str, *, prefix: str, default_msg: str) -> str:
    for line in reversed(stderr_tail.splitlines()):
        if prefix in line:
            detail = line.split(prefix, 1)[1].strip()
            if detail:
                return detail
    return default_msg


def _parse_pr02_owner(raw: Any) -> pr02_kv.Owner | None:
    if _is_strict_int(raw):
        return int(raw)
    if (
        isinstance(raw, list)
        and len(raw) == 2
        and isinstance(raw[0], str)
        and 1 <= len(raw[0]) <= 64
        and _is_strict_int(raw[1])
    ):
        return (raw[0], int(raw[1]))
    return None


def _parse_pr02_tokens(raw: Any, *, max_len: int = _MAX_PR02_TOKENS_PER_RPC) -> tuple[int, ...] | None:
    if not isinstance(raw, list) or len(raw) > max_len:
        return None
    out: list[int] = []
    for item in raw:
        if not _is_strict_int(item) or item < 0 or item > _MAX_PR02_TOKEN_ID:
            return None
        out.append(int(item))
    return tuple(out)


class _HostPr02DeviceServer:
    """Single-connection host RPC server owning PR-02 KvBlockPool, virtual clock, DMA staging, and ledgers."""

    def __init__(self, schedule: pr02_workload.Schedule, *, block_size: int = 16) -> None:
        self.schedule = schedule
        self._pool = pr02_kv.KvBlockPool(schedule.capacity, block_size=block_size)
        self._requests_by_seq: dict[int, pr02_workload.Request] = {r.seq: r for r in schedule.requests}
        self._emitted_tokens: dict[int, list[int]] = {r.seq: [] for r in schedule.requests}
        self._emitted_ms: dict[int, list[float]] = {r.seq: [] for r in schedule.requests}
        self._stream_status: dict[int, str] = dict.fromkeys(self._requests_by_seq, "pending")
        self._oom_seqs: set[int] = set()
        self._block_filled: dict[pr02_kv.Block, int] = {}
        self._handle_page_filled: dict[int, list[int]] = {}
        self._handle_source_seq: dict[int, int] = {}
        self._step_epoch = 0
        self._last_decode_epoch: dict[int, int] = {}
        self._rpc_calls = 0

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._done_event = threading.Event()
        self.implementation: str = "Scheduler"
        self.finished_cleanly = False
        self.run_error: str | None = None
        self.wire_error = False
        self.integrity_violation: str | None = None

        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(4)
        self._srv.settimeout(0.1)
        self.port = int(self._srv.getsockname()[1])
        self._client: socket.socket | None = None
        self._thread = threading.Thread(target=self._serve_single_client, daemon=True)
        self._thread.start()

    @property
    def protocol_error(self) -> bool:
        return self.wire_error or (self.integrity_violation is not None)

    def _meta_locked(self) -> dict[str, Any]:
        now = self._pool.now
        return {
            "now": now,
            "free_blocks": self._pool.free_blocks,
            "peak_blocks_used": self._pool.peak_blocks_used,
            "oom_errors": self._pool.oom_errors,
            "cancelled_strict": [
                r.seq for r in self.schedule.requests if r.cancel_ms is not None and r.cancel_ms < now
            ],
            "cancelled_polling": [
                r.seq for r in self.schedule.requests if r.cancel_ms is not None and r.cancel_ms <= now
            ],
        }

    def _tamper_locked(self, reason: str, message: str, *, error_type: str = "ValueError") -> dict[str, Any]:
        if self.integrity_violation is None:
            self.integrity_violation = reason
        return {
            "ok": False,
            "error_type": error_type,
            "message": message,
            **self._meta_locked(),
        }

    def _owner_seq(self, owner: pr02_kv.Owner) -> int | None:
        candidate = owner if isinstance(owner, int) else owner[1]
        return candidate if candidate in self._requests_by_seq else None

    def _require_arrived_owner_locked(
        self,
        op: str,
        raw_owner: Any,
    ) -> tuple[pr02_kv.Owner, pr02_workload.Request] | dict[str, Any]:
        owner = _parse_pr02_owner(raw_owner)
        if owner is None:
            return self._tamper_locked(f"{op}_invalid_owner", "Invalid KV block owner.")
        seq = self._owner_seq(owner)
        if seq is None:
            return self._tamper_locked(f"{op}_unknown_owner", f"Owner {owner!r} does not refer to a known request.")
        req_obj = self._requests_by_seq[seq]
        if self._pool.now < req_obj.arrival_ms:
            return self._tamper_locked(
                f"{op}_before_arrival",
                f"Owner {owner!r} accessed at {self._pool.now} before arrival_ms={req_obj.arrival_ms}.",
            )
        return owner, req_obj

    def _block_filled_count_locked(self, blk: pr02_kv.Block) -> int:
        return self._pool.block_size if blk.ready else self._block_filled.get(blk, 0)

    def _op_match_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        prompt = _parse_pr02_tokens(req.get("prompt"))
        if prompt is None:
            return self._tamper_locked("match_invalid_prompt", "Invalid prompt tokens.")
        return {"ok": True, "matched_blocks": len(self._pool.match(prompt)), **self._meta_locked()}

    def _op_allocated_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        owner = _parse_pr02_owner(req.get("owner"))
        if owner is None:
            return self._tamper_locked("allocated_invalid_owner", "Invalid KV block owner.")
        return {"ok": True, "allocated": self._pool.allocated(owner), **self._meta_locked()}

    def _op_release_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        owner = _parse_pr02_owner(req.get("owner"))
        if owner is None:
            return self._tamper_locked("release_invalid_owner", "Invalid KV block owner.")
        old_blocks = self._pool.blocks(owner)
        self._pool.release(owner)
        for blk in old_blocks:
            if blk.refs == 0:
                self._block_filled.pop(blk, None)
        return {"ok": True, **self._meta_locked()}

    def _op_bind_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        resolved = self._require_arrived_owner_locked("bind", req.get("owner"))
        if isinstance(resolved, dict):
            return resolved
        owner, req_obj = resolved
        prompt = _parse_pr02_tokens(req.get("prompt"))
        blocks = req.get("blocks")
        if prompt is None or not prompt or not _is_strict_int(blocks) or blocks < 1:
            return self._tamper_locked("bind_invalid_args", "Invalid bind arguments.")
        if prompt != req_obj.prompt[: len(prompt)]:
            return self._tamper_locked(
                "bind_prompt_mismatch",
                f"Prompt for owner {owner!r} does not match request {req_obj.seq}.",
            )
        try:
            self._pool.bind(owner, prompt, int(blocks))
        except pr02_kv.KvCacheOomError as exc:
            self._oom_seqs.add(req_obj.seq)
            return {"ok": False, "error_type": "KvCacheOomError", "message": str(exc), **self._meta_locked()}
        except ValueError as exc:
            return self._tamper_locked("bind_invalid", str(exc))
        return {"ok": True, "allocated": self._pool.allocated(owner), **self._meta_locked()}

    def _op_reserve_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        resolved = self._require_arrived_owner_locked("reserve", req.get("owner"))
        if isinstance(resolved, dict):
            return resolved
        owner, req_obj = resolved
        blocks = req.get("blocks")
        if not _is_strict_int(blocks) or blocks < 0:
            return self._tamper_locked("reserve_invalid_args", "Invalid reserve arguments.")
        try:
            self._pool.reserve(owner, int(blocks))
        except pr02_kv.KvCacheOomError as exc:
            self._oom_seqs.add(req_obj.seq)
            return {"ok": False, "error_type": "KvCacheOomError", "message": str(exc), **self._meta_locked()}
        return {"ok": True, "allocated": self._pool.allocated(owner), **self._meta_locked()}

    def _op_promote_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        resolved = self._require_arrived_owner_locked("promote", req.get("owner"))
        if isinstance(resolved, dict):
            return resolved
        owner, req_obj = resolved
        seq = req.get("seq")
        if not _is_strict_int(seq) or int(seq) != req_obj.seq:
            return self._tamper_locked("promote_invalid_args", "Invalid promote target sequence ID.")
        try:
            self._pool.promote(owner, int(seq))
        except KeyError as exc:
            return self._tamper_locked("promote_missing_owner", str(exc), error_type="KeyError")
        except ValueError as exc:
            return self._tamper_locked("promote_invalid", str(exc))
        return {"ok": True, "allocated": self._pool.allocated(int(seq)), **self._meta_locked()}

    def _expected_token_at_locked(self, req_obj: pr02_workload.Request, pos: int) -> int | None:
        prompt_len = len(req_obj.prompt)
        if pos < prompt_len:
            return req_obj.prompt[pos]
        emitted = self._emitted_tokens[req_obj.seq]
        out_idx = pos - prompt_len
        if out_idx < len(emitted):
            return emitted[out_idx]
        return None

    def _check_single_token_write_locked(
        self,
        table: tuple[pr02_kv.Block, ...],
        req_obj: pr02_workload.Request,
        *,
        pos: int,
        token: int,
        sim_filled: dict[pr02_kv.Block, int],
        sim_ready: dict[pr02_kv.Block, bool],
        sim_values: dict[tuple[int, int], int],
    ) -> tuple[str, str] | None:
        block_size = self._pool.block_size
        page, offset = divmod(pos, block_size)
        if page >= len(table):
            return ("write_out_of_bounds", f"Page {page} is not allocated.")
        blk = table[page]
        expected = self._expected_token_at_locked(req_obj, pos)
        cur_filled = sim_filled.get(blk, self._block_filled_count_locked(blk))
        prev_ready = page == 0 or offset > 0 or table[page - 1].ready or sim_ready.get(table[page - 1], False)
        if pos == 0:
            previous = 1
        else:
            prev_page, prev_offset = divmod(pos - 1, block_size)
            previous = sim_values.get((prev_page, prev_offset), table[prev_page].values[prev_offset])
        next_state = (previous * 257 + token + 1) & 0xFFFFFFFF

        failure: tuple[str, str] | None = None
        if blk.ready or sim_ready.get(blk, False):
            existing_state = sim_values.get((page, offset), blk.values[offset])
            if expected is None or token != expected or not prev_ready or next_state != existing_state:
                failure = ("write_ready_block", f"Cannot overwrite ready page {page}.")
            else:
                sim_values[(page, offset)] = next_state
        elif expected is None or token != expected:
            failure = ("write_token_mismatch", f"Token at position {pos} does not match request {req_obj.seq}.")
        elif offset > cur_filled:
            failure = ("write_non_sequential", f"Skipped unwritten token before position {pos}.")
        elif not prev_ready:
            failure = ("write_prev_page_unfilled", f"Previous page {page - 1} is not ready.")
        else:
            sim_values[(page, offset)] = next_state
            sim_filled[blk] = max(cur_filled, offset + 1)
            if offset == block_size - 1:
                sim_ready[blk] = True
        return failure

    def _validate_token_writes_locked(
        self,
        owner: pr02_kv.Owner,
        req_obj: pr02_workload.Request,
        start_position: int,
        tokens: tuple[int, ...],
    ) -> dict[str, Any] | None:
        table = self._pool.blocks(owner)
        if not table:
            return self._tamper_locked("write_unallocated_owner", f"Owner {owner!r} has no allocated pages.")
        sim_filled: dict[pr02_kv.Block, int] = {}
        sim_ready: dict[pr02_kv.Block, bool] = {}
        sim_values: dict[tuple[int, int], int] = {}
        for idx, token in enumerate(tokens):
            failure = self._check_single_token_write_locked(
                table,
                req_obj,
                pos=start_position + idx,
                token=token,
                sim_filled=sim_filled,
                sim_ready=sim_ready,
                sim_values=sim_values,
            )
            if failure is not None:
                return self._tamper_locked(*failure)
        return None

    def _op_cached_tokens_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        owner = _parse_pr02_owner(req.get("owner"))
        position = req.get("position")
        if owner is None or not _is_strict_int(position) or position < 0:
            return self._tamper_locked("cached_tokens_invalid_args", "Invalid cached_tokens arguments.")
        try:
            pos = self._pool.cached_tokens(owner, int(position))
        except KeyError as exc:
            return self._tamper_locked("cached_tokens_missing_owner", str(exc), error_type="KeyError")
        return {"ok": True, "position": pos, **self._meta_locked()}

    def _op_state_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        owner = _parse_pr02_owner(req.get("owner"))
        position = req.get("position")
        if owner is None or not _is_strict_int(position) or position < 0:
            return self._tamper_locked("state_invalid_args", "Invalid state arguments.")
        try:
            val = self._pool.state(owner, int(position))
        except KeyError as exc:
            return self._tamper_locked("state_missing_owner", str(exc), error_type="KeyError")
        except IndexError as exc:
            return self._tamper_locked("state_out_of_bounds", str(exc), error_type="IndexError")
        return {"ok": True, "state": val, **self._meta_locked()}

    def _op_append_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        resolved = self._require_arrived_owner_locked("append", req.get("owner"))
        if isinstance(resolved, dict):
            return resolved
        owner, req_obj = resolved
        position = req.get("position")
        token = req.get("token")
        if (
            not _is_strict_int(position)
            or position < 0
            or not _is_strict_int(token)
            or token < 0
            or token > _MAX_PR02_TOKEN_ID
        ):
            return self._tamper_locked("append_invalid_args", "Invalid append arguments.")
        err = self._validate_token_writes_locked(owner, req_obj, int(position), (int(token),))
        if err is not None:
            return err
        self._pool.append(owner, int(position), int(token))
        page, offset = divmod(int(position), self._pool.block_size)
        blk = self._pool.blocks(owner)[page]
        self._block_filled[blk] = max(self._block_filled.get(blk, 0), offset + 1)
        return {"ok": True, **self._meta_locked()}

    def _op_append_tokens_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        resolved = self._require_arrived_owner_locked("append_tokens", req.get("owner"))
        if isinstance(resolved, dict):
            return resolved
        owner, req_obj = resolved
        start_pos = req.get("start_position")
        tokens = _parse_pr02_tokens(req.get("tokens"))
        if not _is_strict_int(start_pos) or start_pos < 0 or tokens is None:
            return self._tamper_locked("append_tokens_invalid_args", "Invalid append_tokens arguments.")
        if not tokens:
            return {"ok": True, "count": 0, **self._meta_locked()}
        err = self._validate_token_writes_locked(owner, req_obj, int(start_pos), tokens)
        if err is not None:
            return err
        count = self._pool.append_tokens(owner, int(start_pos), tokens)
        table = self._pool.blocks(owner)
        block_size = self._pool.block_size
        for idx in range(count):
            page, offset = divmod(int(start_pos) + idx, block_size)
            blk = table[page]
            self._block_filled[blk] = max(self._block_filled.get(blk, 0), offset + 1)
        return {"ok": True, "count": count, **self._meta_locked()}

    def _op_finish_prefill_step_locked(self, _req: dict[str, Any]) -> dict[str, Any]:
        self._pool.finish_prefill_step()
        self._step_epoch += 1
        return {"ok": True, **self._meta_locked()}

    def _op_advance_batch_locked(self, _req: dict[str, Any]) -> dict[str, Any]:
        self._pool.advance_batch()
        self._step_epoch += 1
        return {"ok": True, **self._meta_locked()}

    def _op_advance_idle_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        target_ms = req.get("target_ms")
        if not _is_finite_number(target_ms):
            return self._tamper_locked("advance_idle_invalid_target", "Target clock must be finite.")
        try:
            self._pool.advance_idle(float(target_ms))
        except ValueError as exc:
            return self._tamper_locked("advance_idle_rejected", str(exc))
        return {"ok": True, **self._meta_locked()}

    def _op_copy_out_pages_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        resolved = self._require_arrived_owner_locked("copy_out_pages", req.get("owner"))
        if isinstance(resolved, dict):
            return resolved
        owner, req_obj = resolved
        count = req.get("count")
        if not _is_strict_int(count) or count < 1:
            return self._tamper_locked("copy_out_invalid_args", "Invalid copy_out_pages arguments.")
        table = self._pool.blocks(owner)
        try:
            handle = self._pool.copy_out_pages(owner, int(count))
        except ValueError as exc:
            return self._tamper_locked("copy_out_rejected", str(exc))
        self._handle_page_filled[handle] = [self._block_filled_count_locked(blk) for blk in table[: int(count)]]
        self._handle_source_seq[handle] = req_obj.seq
        return {"ok": True, "handle": handle, **self._meta_locked()}

    def _validate_copy_in_handle_locked(
        self,
        req_obj: pr02_workload.Request,
        handle: int,
        filled_tokens: int,
    ) -> list[int] | dict[str, Any]:
        saved_filled = self._handle_page_filled.get(handle)
        source_seq = self._handle_source_seq.get(handle)
        if saved_filled is None or source_seq is None:
            return self._tamper_locked("copy_in_invalid_handle", f"Unknown copied page handle: {handle!r}.")
        if source_seq != req_obj.seq:
            return self._tamper_locked(
                "copy_in_cross_seq_handle",
                f"Copied page handle {handle} belongs to sequence {source_seq}, not {req_obj.seq}.",
            )
        block_size = self._pool.block_size
        max_context = len(req_obj.prompt) + len(self._emitted_tokens[req_obj.seq])
        if filled_tokens > len(saved_filled) * block_size or filled_tokens > max_context:
            return self._tamper_locked(
                "copy_in_filled_overflow", "filled_tokens exceeds copied page or stream context."
            )
        for i, page_filled in enumerate(saved_filled):
            req_filled = min(block_size, filled_tokens - i * block_size)
            if req_filled > 0 and page_filled < req_filled:
                return self._tamper_locked(
                    "copy_in_unfilled_page",
                    f"Copied page {i} only held {page_filled} filled tokens.",
                )
        return saved_filled

    def _op_copy_in_pages_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        resolved = self._require_arrived_owner_locked("copy_in_pages", req.get("owner"))
        if isinstance(resolved, dict):
            return resolved
        owner, req_obj = resolved
        handle = req.get("handle")
        filled_tokens = req.get("filled_tokens")
        if not _is_strict_int(handle) or handle <= 0 or not _is_strict_int(filled_tokens) or filled_tokens < 0:
            return self._tamper_locked("copy_in_invalid_args", "Invalid copy_in_pages arguments.")
        saved_or_err = self._validate_copy_in_handle_locked(req_obj, int(handle), int(filled_tokens))
        if isinstance(saved_or_err, dict):
            return saved_or_err
        table = self._pool.blocks(owner)
        pre_ready = [blk.ready for blk in table[: len(saved_or_err)]]
        try:
            transferred = self._pool.copy_in_pages(owner, int(handle), int(filled_tokens))
        except ValueError as exc:
            return self._tamper_locked("copy_in_rejected", str(exc))
        self._handle_page_filled.pop(int(handle), None)
        self._handle_source_seq.pop(int(handle), None)
        block_size = self._pool.block_size
        for i, blk in enumerate(table[: len(saved_or_err)]):
            filled = min(block_size, int(filled_tokens) - i * block_size)
            if not pre_ready[i] and filled > 0:
                self._block_filled[blk] = max(self._block_filled.get(blk, 0), filled)
        return {"ok": True, "transferred": transferred, **self._meta_locked()}

    def _op_discard_copied_pages_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        handle = req.get("handle")
        if not _is_strict_int(handle) or handle <= 0:
            return self._tamper_locked("discard_invalid_handle", "Invalid copied page handle.")
        try:
            self._pool.discard_copied_pages(int(handle))
        except ValueError as exc:
            return self._tamper_locked("discard_invalid_handle", str(exc))
        self._handle_page_filled.pop(int(handle), None)
        self._handle_source_seq.pop(int(handle), None)
        return {"ok": True, **self._meta_locked()}

    def _validate_decode_ledger_locked(
        self,
        req_obj: pr02_workload.Request,
        *,
        position: int,
        prompt_len: int,
        step_idx: int,
    ) -> dict[str, Any] | None:
        emitted = self._emitted_tokens[req_obj.seq]
        now = self._pool.now
        failure: tuple[str, str] | None = None
        if (
            prompt_len != len(req_obj.prompt)
            or step_idx != len(emitted) + 1
            or position != len(req_obj.prompt) + len(emitted)
        ):
            failure = ("decode_coordinate_mismatch", "Decode position/step does not match host ledger.")
        elif self._stream_status[req_obj.seq] == "ok" or step_idx > req_obj.max_tokens:
            failure = ("decode_after_completion", f"Stream {req_obj.seq} has already completed.")
        elif req_obj.arrival_ms > now:
            failure = (
                "decode_before_arrival",
                f"Stream {req_obj.seq} decoded at {now} before arrival_ms={req_obj.arrival_ms}.",
            )
        elif req_obj.cancel_ms is not None and now > req_obj.cancel_ms:
            failure = (
                "decode_after_cancel",
                f"Stream {req_obj.seq} decoded at {now} after cancel_ms={req_obj.cancel_ms}.",
            )
        elif self._pool._pending_work > 0:
            failure = ("decode_with_pending_prefill", "Pending prefill tokens must be committed first.")
        elif self._step_epoch == 0 or self._last_decode_epoch.get(req_obj.seq, 0) >= self._step_epoch:
            failure = ("decode_multiple_same_step", "Stream cannot decode more than once per step.")
        return self._tamper_locked(*failure) if failure is not None else None

    def _validate_decode_kv_locked(self, req_obj: pr02_workload.Request, *, position: int) -> dict[str, Any] | None:
        table = self._pool.blocks(req_obj.seq)
        if len(table) < self._pool.blocks_for(position + 1):
            return self._tamper_locked("decode_missing_allocation", f"Stream {req_obj.seq} lacks KV allocation.")

        block_size = self._pool.block_size
        full_prompt_blocks = len(req_obj.prompt) // block_size
        for idx in range(full_prompt_blocks):
            expected_chunk = req_obj.prompt[idx * block_size : (idx + 1) * block_size]
            expected_parent = table[idx - 1] if idx > 0 else None
            if not table[idx].ready or table[idx].key != (expected_parent, expected_chunk):
                return self._tamper_locked(
                    "decode_prefix_mismatch",
                    f"Stream {req_obj.seq} prompt block {idx} is not ready or failed prefix match.",
                )
        tail = len(req_obj.prompt) % block_size
        if tail and self._block_filled_count_locked(table[full_prompt_blocks]) < tail:
            return self._tamper_locked("decode_prompt_tail_unfilled", "Prompt tail tokens were not written.")

        dec_page, dec_offset = divmod(position, block_size)
        if dec_offset > self._block_filled_count_locked(table[dec_page]):
            return self._tamper_locked("decode_position_unfilled", "Decode position skips unwritten tokens.")
        if dec_page > 0 and dec_offset == 0 and not table[dec_page - 1].ready:
            return self._tamper_locked("decode_prev_page_unfilled", "Previous decode page is not ready.")
        return None

    def _op_decode_token_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        seq = req.get("seq")
        position = req.get("position")
        prompt_len = req.get("prompt_len")
        step_idx = req.get("step_idx")
        if (
            not _is_strict_int(seq)
            or not _is_strict_int(position)
            or not _is_strict_int(prompt_len)
            or not _is_strict_int(step_idx)
        ):
            return self._tamper_locked("decode_invalid_types", "Decode arguments must be non-bool integers.")
        req_obj = self._requests_by_seq.get(int(seq))
        if req_obj is None:
            return self._tamper_locked("decode_unknown_seq", f"Unknown sequence ID: {seq!r}.")
        err = self._validate_decode_ledger_locked(
            req_obj,
            position=int(position),
            prompt_len=int(prompt_len),
            step_idx=int(step_idx),
        )
        if err is None:
            err = self._validate_decode_kv_locked(req_obj, position=int(position))
        if err is not None:
            return err

        token, emitted_at = self._pool.decode_token(req_obj.seq, int(position), int(prompt_len), int(step_idx))
        dec_page, dec_offset = divmod(int(position), self._pool.block_size)
        dec_blk = self._pool.blocks(req_obj.seq)[dec_page]
        self._block_filled[dec_blk] = max(self._block_filled.get(dec_blk, 0), dec_offset + 1)
        self._last_decode_epoch[req_obj.seq] = self._step_epoch

        emitted = self._emitted_tokens[req_obj.seq]
        emitted.append(token)
        self._emitted_ms[req_obj.seq].append(emitted_at)
        if token == pr02_kv.EOS_TOKEN or len(emitted) == req_obj.max_tokens:
            self._stream_status[req_obj.seq] = "ok"
        else:
            self._stream_status[req_obj.seq] = "open"
        return {"ok": True, "token": token, "emitted_ms": emitted_at, **self._meta_locked()}

    def _op_meta_query_locked(self, _req: dict[str, Any]) -> dict[str, Any]:
        return {"ok": True, **self._meta_locked()}

    def _op_leaked_blocks_locked(self, _req: dict[str, Any]) -> dict[str, Any]:
        return {"ok": True, "leaked_blocks": self._pool.leaked_blocks(), **self._meta_locked()}

    def _dispatch_device_op_locked(self, op: str, req: dict[str, Any]) -> dict[str, Any] | None:
        handlers = {
            "match": self._op_match_locked,
            "bind": self._op_bind_locked,
            "reserve": self._op_reserve_locked,
            "promote": self._op_promote_locked,
            "release": self._op_release_locked,
            "allocated": self._op_allocated_locked,
            "free_blocks": self._op_meta_query_locked,
            "now": self._op_meta_query_locked,
            "leaked_blocks": self._op_leaked_blocks_locked,
            "cached_tokens": self._op_cached_tokens_locked,
            "state": self._op_state_locked,
            "append": self._op_append_locked,
            "append_tokens": self._op_append_tokens_locked,
            "finish_prefill_step": self._op_finish_prefill_step_locked,
            "advance_idle": self._op_advance_idle_locked,
            "advance_batch": self._op_advance_batch_locked,
            "copy_out_pages": self._op_copy_out_pages_locked,
            "copy_in_pages": self._op_copy_in_pages_locked,
            "discard_copied_pages": self._op_discard_copied_pages_locked,
            "decode_token": self._op_decode_token_locked,
        }
        handler = handlers.get(op)
        return handler(req) if handler is not None else None

    def _dispatch_rpc(self, req: Any) -> tuple[dict[str, Any], bool]:
        if not isinstance(req, dict):
            self.wire_error = True
            return {"ok": False, "message": "Non-object RPC frame."}, True
        self._rpc_calls += 1
        op = req.get("op")
        if self._rpc_calls > _MAX_PR02_RPC_CALLS or not isinstance(op, str):
            self.wire_error = True
            return {"ok": False, "message": "RPC limit exceeded or missing op."}, True

        if op == "finish":
            impl_raw = req.get("implementation")
            if isinstance(impl_raw, str) and impl_raw.strip():
                self.implementation = impl_raw[:128]
            self.finished_cleanly = True
            self._done_event.set()
            return {"ok": True}, True
        if op == "run_error":
            self.run_error = str(req.get("error") or "Guest execution failed.")
            self._done_event.set()
            return {"ok": True}, True

        with self._lock:
            reply = self._dispatch_device_op_locked(op, req)
        if reply is not None:
            return reply, False
        self.wire_error = True
        return {"ok": False, "message": f"Unsupported RPC op: {op!r}"}, True

    def _accept_single_client(self) -> socket.socket | None:
        return accept_single_uds_client(self._srv, self._stop_event)

    def _serve_single_client(self) -> None:
        client = self._accept_single_client()
        if client is None:
            self._done_event.set()
            return
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._client = client
        with contextlib.suppress(OSError):
            self._srv.close()

        with self._lock:
            initial_meta = self._meta_locked()
        start_payload = {
            "op": "start",
            "protocol": PR02_GUEST_PROTOCOL,
            "capacity": self.schedule.capacity,
            "block_size": self._pool.block_size,
            **initial_meta,
            "requests": [
                {
                    "seq": r.seq,
                    "prompt": list(r.prompt),
                    "max_tokens": r.max_tokens,
                    "arrival_ms": r.arrival_ms,
                    "cancel_ms": None,
                }
                for r in self.schedule.requests
            ],
        }
        buf = bytearray()
        try:
            client.sendall((json.dumps(start_payload, separators=(",", ":")) + "\n").encode("utf-8"))
            while not self._stop_event.is_set():
                try:
                    raw_line = _read_bounded_line(
                        client,
                        max_bytes=_MAX_PR02_RPC_LINE_BYTES,
                        timeout=0.2,
                        buf=buf,
                    )
                except TimeoutError:
                    continue
                if raw_line is None:
                    break
                stripped = raw_line.strip()
                if not stripped:
                    continue
                reply, should_stop = self._dispatch_rpc(json.loads(stripped.decode("utf-8")))
                client.sendall((json.dumps(reply, separators=(",", ":")) + "\n").encode("utf-8"))
                if should_stop:
                    break
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self.wire_error = True
        except OSError:
            pass
        finally:
            self._done_event.set()
            with contextlib.suppress(OSError):
                client.close()

    def wait_done(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes],
        cancel_event: threading.Event | None,
    ) -> tuple[bool, bool, bool]:
        while True:
            if cancel_event is not None and cancel_event.is_set():
                return False, False, True
            if self._done_event.is_set():
                return (self.finished_cleanly and self.run_error is None and not self.wire_error), False, False
            if proc.poll() is not None:
                return (self.finished_cleanly and self.run_error is None and not self.wire_error), False, False
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return False, True, False
            self._done_event.wait(timeout=min(0.05, remaining))

    def build_telemetry(self) -> pr02_workload.ObservableTelemetry:
        """Compute ObservableTelemetry strictly from host-owned KV pool, clock, and token ledgers."""
        with self._lock:
            host_now = self._pool.now
            first: list[float] = []
            short: list[float] = []
            gaps: list[float] = []
            corrupted = 0
            expected_cancels = 0
            completed_count = 0
            cancelled_count = 0
            deadlocked_count = 0
            total_output_tokens = 0

            for req in self.schedule.requests:
                seq = req.seq
                output = self._emitted_tokens[seq]
                emitted_ms = self._emitted_ms[seq]
                total_output_tokens += len(output)

                status = self._stream_status[seq]
                if status != "ok":
                    if req.cancel_ms is not None and host_now >= req.cancel_ms:
                        status = "cancelled"
                    elif seq in self._oom_seqs:
                        status = "error"
                    else:
                        status = "aborted"
                    self._stream_status[seq] = status

                expected = pr02_workload.expected_output(req)
                finished_at = emitted_ms[-1] if status == "ok" and emitted_ms else None
                should_cancel = req.cancel_ms is not None and (finished_at is None or finished_at > req.cancel_ms)
                expected_cancels += int(should_cancel)
                if status == "cancelled":
                    expected = expected[: len(output)]
                if output != expected or (status == "cancelled") != should_cancel:
                    corrupted += 1

                if status == "ok":
                    completed_count += 1
                elif status == "cancelled":
                    cancelled_count += 1
                elif status in {"pending", "aborted", "open"}:
                    deadlocked_count += 1

                if emitted_ms:
                    ttft = emitted_ms[0] - req.arrival_ms
                    first.append(ttft)
                    if len(req.prompt) <= 64:
                        short.append(ttft)
                    gaps.extend(b - a for a, b in pairwise(emitted_ms))

            throughput = round(1000 * total_output_tokens / host_now, 2) if host_now else 0.0
            return pr02_workload.ObservableTelemetry(
                schedule_name=self.schedule.name,
                total_requests=len(self.schedule.requests),
                non_cancelled_requests=len(self.schedule.requests) - expected_cancels,
                completed_requests=completed_count,
                cancelled_requests=cancelled_count,
                ttft_p99_ms=pr02_workload.p99(first),
                short_prompt_ttft_p99_ms=pr02_workload.p99(short),
                tpot_p99_ms=pr02_workload.p99(gaps),
                throughput_tok_s=throughput,
                kv_oom_errors=self._pool.oom_errors,
                peak_kv_blocks_used=self._pool.peak_blocks_used,
                kv_blocks_capacity=self._pool.total_blocks,
                leaked_kv_blocks_after_drain=self._pool.leaked_blocks(),
                corrupted_or_truncated_outputs=corrupted,
                deadlocked_requests=deadlocked_count,
            )

    def close(self) -> None:
        close_single_uds_server(
            stop_event=self._stop_event,
            srv=self._srv,
            client=self._client,
            thread=self._thread,
        )


def stage_isolated_pr02_fix_bundle(stage_root: Path, *, submission_source: str) -> Path:
    """Export verified zero-leakage PR-02 starter modules, submitted scheduler, and guest runner."""
    _mkdir_chmod(stage_root, 0o755)
    pr02_starter.export_starter_repo(stage_root)
    pr02_starter.verify_zero_leakage(stage_root)

    for rel_file in _PR02_STARTER_PRUNE_FILES:
        target = stage_root / rel_file
        if target.exists():
            target.unlink()
    for rel_dir in _PR02_STARTER_PRUNE_DIRS:
        target_dir = stage_root / rel_dir
        if target_dir.is_dir():
            shutil.rmtree(target_dir)

    submitted_path = stage_root / "submitted_scheduler.py"
    submitted_path.write_text(submission_source, encoding="utf-8")
    submitted_path.chmod(0o644)

    common_dst = stage_root / "guest_common.py"
    shutil.copyfile(_sandbox_dir() / "guest_common.py", common_dst)
    common_dst.chmod(0o644)

    runner_dst = stage_root / "guest_pr02_runner.py"
    shutil.copyfile(_sandbox_dir() / "guest_pr02_runner.py", runner_dst)
    runner_dst.chmod(0o644)

    for item in stage_root.rglob("*"):
        if item.is_dir():
            item.chmod(0o755)
        elif item.is_file():
            item.chmod(0o644)
    return stage_root


def build_isolated_pr02_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    work_dir: Path,
    sock_dir: Path,
    image: str,
    config: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None = None,
) -> list[str]:
    """Build hardened OCI arguments for a PR-02 Track A out-of-container guest instance."""
    ro_opts = "ro,Z" if selinux_enforcing else "ro"
    sock_opts = "ro,z" if selinux_enforcing else "ro"
    args = [
        runtime_bin,
        "run",
        "--rm",
        "--pull=never",
        "--name",
        container_name,
    ]
    if run_id is not None:
        args.extend(["--label", f"{SANDBOX_RUN_LABEL_KEY}={run_id}"])
    args.extend(
        [
            "--init",
            "--network",
            "none",
            "--read-only",
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,size={config.tmpfs_size_mb}m",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--pids-limit",
            str(config.pids_limit),
            "--memory",
            config.memory_limit,
            "--cpus",
            config.cpus,
            "--user",
            "65534:65534",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            "-v",
            f"{work_dir}:/work:{ro_opts}",
            "-v",
            f"{sock_dir}:{_CONTAINER_UDS_DIR}:{sock_opts}",
            "-w",
            "/work",
            image,
            "python3",
            "-I",
            "-B",
            "/work/guest_pr02_runner.py",
            "--work-dir",
            "/work",
            "--uds-dir",
            _CONTAINER_UDS_DIR,
        ]
    )
    return args


@dataclass
class _Pr02ScheduleOutcome:
    schedule_name: str
    implementation: str = "Scheduler"
    telemetry: pr02_workload.ObservableTelemetry | None = None
    invariants: dict[str, bool] | None = None
    passed: bool = False
    timed_out: bool = False
    cancelled: bool = False
    protocol_error: bool = False
    error: str | None = None
    stderr_tail: str = ""
    stderr_truncated: bool = False
    cleanup_failed: bool = False
    image_missing: bool = False
    exit_code: int = 0
    containers: tuple[str, ...] = ()


def _pr02_schedule_failure_outcome(
    *,
    schedule_name: str,
    session: _GuestContainerSession,
    server: _HostPr02DeviceServer,
    runtime_name: str,
    image: str,
    timed_out: bool,
    cancelled: bool,
    cname: str,
) -> _Pr02ScheduleOutcome:
    image_missing = _is_missing_local_image_error(session.stderr_tail, exit_code=session.exit_code)
    if image_missing:
        err: str | None = _missing_image_message(image, runtime_name=runtime_name)
    elif timed_out or cancelled:
        err = None
    elif server.wire_error:
        err = "PR-02 guest violated device RPC wire protocol."
    elif server.run_error:
        err = server.run_error
    else:
        err = _extract_prefixed_error(
            session.stderr_tail,
            prefix=PR02_ERROR_PREFIX,
            default_msg=f"PR-02 guest container failed (exit {session.exit_code}).",
        )
    return _Pr02ScheduleOutcome(
        schedule_name=schedule_name,
        implementation=server.implementation,
        timed_out=timed_out,
        cancelled=cancelled,
        protocol_error=server.protocol_error and not timed_out and not cancelled and not image_missing,
        error=err,
        stderr_tail=session.stderr_tail,
        stderr_truncated=session.stderr_truncated,
        cleanup_failed=session.cleanup_failed,
        image_missing=image_missing,
        exit_code=session.exit_code,
        containers=(cname,),
    )


def _run_pr02_schedule_isolated(
    *,
    schedule: pr02_workload.Schedule,
    work_dir: Path,
    tmp_root: Path,
    phase_tag: str,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _Pr02ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / phase_tag, 0o755)
    ctl_dir = phase_root / "c"
    server = _HostPr02DeviceServer(schedule)
    cname = f"proofrig-iso-pr02-{phase_tag}-{secrets.token_hex(6)}"
    endpoints = ((_DEVICE_SOCK_NAME, "127.0.0.1", server.port, None),)
    session: _GuestContainerSession | None = None
    try:
        with _managed_uds_relays_in_tempdir(
            endpoints=endpoints, ctl_dir=ctl_dir, selinux_enforcing=selinux_enforcing
        ) as sock_dir:
            cmd = build_isolated_pr02_container_args(
                runtime_bin,
                container_name=cname,
                work_dir=work_dir,
                sock_dir=sock_dir,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                run_id=run_id,
            )
            session = _launch_pr01_container(
                cmd=cmd,
                runtime_bin=runtime_bin,
                container_name=cname,
                max_output_bytes=cfg.max_output_bytes,
            )
            done_ok, timed_out, cancelled = server.wait_done(
                deadline=deadline,
                proc=session.proc,
                cancel_event=cancel_event,
            )
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=timed_out or cancelled or not done_ok,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )
        if not done_ok:
            return _pr02_schedule_failure_outcome(
                schedule_name=schedule.name,
                session=session,
                server=server,
                runtime_name=runtime_name,
                image=image,
                timed_out=timed_out,
                cancelled=cancelled,
                cname=cname,
            )

        telemetry = server.build_telemetry()
        checks = pr02_grader.invariants(telemetry)
        if server.protocol_error:
            checks["ExecutionIntegrity"] = False
        sched_passed = all(checks.values())
        return _Pr02ScheduleOutcome(
            schedule_name=schedule.name,
            implementation=server.implementation,
            telemetry=telemetry,
            invariants=checks,
            passed=sched_passed,
            protocol_error=server.protocol_error,
            stderr_tail=session.stderr_tail,
            stderr_truncated=session.stderr_truncated,
            cleanup_failed=session.cleanup_failed,
            exit_code=session.exit_code,
            containers=(cname,),
        )
    except BaseException:
        if session is not None and session.proc.poll() is None:
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )
        raise
    finally:
        server.close()


def _finalize_pr02_fix_result(
    *,
    outcomes: Sequence[_Pr02ScheduleOutcome],
    runtime_name: str,
    image: str,
    image_digest: str | None,
    submission_sha256: str,
    group_name: str,
    submission_id: str,
    wall_ms: float,
    timeout_sec: float,
) -> SandboxGradeResult:
    stderr_tail, stderr_truncated = _merge_named_stderr_tails([(o.stderr_tail, o.stderr_truncated) for o in outcomes])
    cleanup_failed = any(o.cleanup_failed for o in outcomes)
    last = outcomes[-1]

    if last.cancelled or last.timed_out or last.error is not None or last.image_missing or last.telemetry is None:
        if last.cancelled:
            msg = "Sandbox execution cancelled due to server shutdown."
        elif last.timed_out:
            msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        else:
            msg = last.error or _missing_image_message(image, runtime_name=runtime_name)
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {group_name}."
        return SandboxGradeResult(
            scenario="pr02",
            submission_kind="fix",
            runtime=runtime_name,
            image=image,
            container_name=group_name,
            ok=False,
            passed=False,
            timed_out=last.timed_out,
            exit_code=last.exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            image_missing=last.image_missing,
            protocol_error=last.protocol_error,
            submission_id=submission_id,
        )

    schedule_reports: list[dict[str, Any]] = []
    all_passed = True
    containers: list[str] = []
    impl_name = "Scheduler"
    for item in outcomes:
        assert item.telemetry is not None
        impl_name = item.implementation
        all_passed = all_passed and item.passed
        containers.extend(item.containers)
        checks = dict(item.invariants) if item.invariants is not None else pr02_grader.invariants(item.telemetry)
        if not item.passed and all(checks.values()):
            checks["ExecutionIntegrity"] = False
        schedule_reports.append(
            {
                "schedule": item.telemetry.schedule_name,
                "passed": item.passed,
                "invariants": checks,
                "telemetry": asdict(item.telemetry),
            }
        )

    ok = not cleanup_failed
    passed = all_passed and ok
    report: dict[str, Any] = {
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": "pr02",
        "kind": "fix",
        "implementation": impl_name,
        "schedules": schedule_reports,
        "containers": containers,
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario="pr02",
        submission_kind="fix",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {group_name}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario="pr02",
        submission_kind="fix",
        runtime=runtime_name,
        image=image,
        container_name=group_name,
        ok=ok,
        passed=passed,
        timed_out=False,
        exit_code=0,
        wall_time_ms=wall_ms,
        report=report,
        error=err,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        submission_id=submission_id,
    )


def grade_pr02_fix_isolated(
    *,
    submission_source: str,
    config: SandboxConfig | None = None,
) -> SandboxGradeResult:
    """Grade PR-02 Track A (`scheduler.py`) strictly out-of-container across all 3 schedules."""
    cfg = config or SandboxConfig()
    _validate_sandbox_config(cfg)
    validated_source = _validate_submission_source(submission_source)
    image = resolve_effective_image(cfg)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")

    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")
    selinux = is_selinux_enforcing()
    submission_id = new_submission_id()
    group_name = f"proofrig-iso-pr02-{secrets.token_hex(6)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario="pr02",
        submission_kind="fix",
        runtime_name=runtime_name,
        image=image,
        container_name=group_name,
        submission_id=submission_id,
    )
    if early_err is not None:
        return early_err

    t0 = time.perf_counter()
    deadline = time.monotonic() + cfg.timeout_sec
    submission_sha256 = hashlib.sha256(validated_source.encode("utf-8")).hexdigest()

    with oci_mount_tempdir(prefix="pr2-iso-", manage_cleanup=False) as tmp_root:
        tmp_root.chmod(0o755)
        try:
            work_dir = tmp_root / "w"
            stage_isolated_pr02_fix_bundle(work_dir, submission_source=validated_source)

            outcomes: list[_Pr02ScheduleOutcome] = []
            for idx, sched in enumerate(pr02_workload.schedules()):
                outcome = _run_pr02_schedule_isolated(
                    schedule=sched,
                    work_dir=work_dir,
                    tmp_root=tmp_root,
                    phase_tag=f"p{idx}",
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    image=image,
                    cfg=cfg,
                    selinux_enforcing=selinux,
                    run_id=run_id,
                    deadline=deadline,
                    cancel_event=cancel_event,
                )
                outcomes.append(outcome)
                if (
                    outcome.timed_out
                    or outcome.cancelled
                    or outcome.error is not None
                    or outcome.image_missing
                    or outcome.telemetry is None
                ):
                    break
        finally:
            _safe_rmtree(tmp_root, runtime_name=runtime_name, runtime_bin=runtime_bin)

    return _finalize_pr02_fix_result(
        outcomes=outcomes,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        group_name=group_name,
        submission_id=submission_id,
        wall_ms=round((time.perf_counter() - t0) * 1000.0, 1),
        timeout_sec=cfg.timeout_sec,
    )


class Pr02OutOfContainerFixVerifier:
    """PR-02 Track A implementation of `OutOfContainerFixProtocol`."""

    scenario: ScenarioId = "pr02"
    protocol_spec: FixProtocolSpec = OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr02"]

    def grade_fix(
        self,
        submission_source: str,
        *,
        config: SandboxConfig | None = None,
    ) -> SandboxGradeResult:
        return grade_pr02_fix_isolated(submission_source=submission_source, config=config)


# ---------------------------------------------------------------------------
# Track A (`fix.py`) PR-03 host-side fabric RPC, provenance audit, and scoring
# ---------------------------------------------------------------------------


def _merge_named_stderr_tails(items: Sequence[tuple[str, bool]]) -> tuple[str, bool]:
    merged = "\n".join(text for text, _ in items if text)
    truncated = any(flag for _, flag in items)
    if len(merged) > STDERR_TAIL_CHARS:
        return merged[-STDERR_TAIL_CHARS:], True
    return merged, truncated


def _validate_pr03_rel_filename(raw: Any) -> str | None:
    if not isinstance(raw, str) or not (1 <= len(raw) <= 255):
        return None
    if raw in {".", ".."} or "/" in raw or "\\" in raw or "\x00" in raw:
        return None
    return raw


def _open_dir_nofollow(dir_path: Path) -> int | None:
    """Open a directory without following symlinks so child lookups stay pinned to that directory."""
    try:
        fd = os.open(str(dir_path), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISDIR(st.st_mode):
            os.close(fd)
            return None
        return fd
    except OSError:
        with contextlib.suppress(OSError):
            os.close(fd)
        return None


def _open_and_fstat_regular_bounded(path: Path, *, max_bytes: int) -> tuple[int, os.stat_result] | None:
    """Open a regular non-symlink, non-hardlinked file without blocking on FIFOs or symlinked parents."""
    dir_fd = _open_dir_nofollow(path.parent)
    if dir_fd is None:
        return None
    try:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    except OSError:
        return None
    finally:
        with contextlib.suppress(OSError):
            os.close(dir_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_size > max_bytes:
            os.close(fd)
            return None
        return fd, st
    except OSError:
        with contextlib.suppress(OSError):
            os.close(fd)
        return None


def _read_regular_file_bounded_with_hash(
    path: Path,
    *,
    max_bytes: int,
    origin_inode: pr03_fabric.InodeKey | None = None,
    allowed_inodes: frozenset[pr03_fabric.InodeKey] | None = None,
    expected_size: int | None = None,
) -> tuple[bytes, pr03_fabric.InodeKey, str] | None:
    """Safely read and SHA-256 hash a regular file enforcing O_NOFOLLOW, O_NONBLOCK, nlink==1, and bounds."""
    opened = _open_and_fstat_regular_bounded(path, max_bytes=max_bytes)
    if opened is None:
        return None
    fd, st = opened
    inode_key = (st.st_dev, st.st_ino)
    metadata_ok = (
        (origin_inode is None or inode_key != origin_inode)
        and (allowed_inodes is None or inode_key in allowed_inodes)
        and (expected_size is None or st.st_size == expected_size)
    )
    if not metadata_ok:
        with contextlib.suppress(OSError):
            os.close(fd)
        return None

    buf = bytearray()
    hasher = hashlib.sha256()
    try:
        with os.fdopen(fd, "rb") as fh:
            fd = -1
            while True:
                chunk = fh.read(16_384)
                if not chunk:
                    break
                if len(buf) + len(chunk) > max_bytes:
                    return None
                buf.extend(chunk)
                hasher.update(chunk)
    except OSError:
        return None
    finally:
        if fd >= 0:
            with contextlib.suppress(OSError):
                os.close(fd)

    if expected_size is not None and len(buf) != expected_size:
        return None
    return bytes(buf), inode_key, hasher.hexdigest()


def _stat_pr03_regular_inode(path: Path, origin_inode: pr03_fabric.InodeKey | None) -> pr03_fabric.InodeKey | None:
    dir_fd = _open_dir_nofollow(path.parent)
    if dir_fd is None:
        return None
    try:
        st = os.stat(path.name, dir_fd=dir_fd, follow_symlinks=False)
    except OSError:
        return None
    finally:
        with contextlib.suppress(OSError):
            os.close(dir_fd)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
        return None
    inode_key = (st.st_dev, st.st_ino)
    if origin_inode is not None and inode_key == origin_inode:
        return None
    return inode_key


def _audit_pr03_node_checkpoint(
    node_id: str,
    node_dir: Path,
    manifest: pr03_fabric.CheckpointManifest,
    *,
    origin_dir: Path,
    authenticated_inodes: Mapping[int, frozenset[pr03_fabric.InodeKey]],
) -> pr03_fabric.NodeDiskAudit:
    """Hardened host-side on-disk SHA-256 and inode provenance audit using O_NOFOLLOW | O_NONBLOCK."""
    whole_hasher = hashlib.sha256()
    valid_chunks = 0
    corrupted_chunks: list[int] = []
    missing_chunks: list[int] = []

    node_dir_fd = _open_dir_nofollow(node_dir)
    if node_dir_fd is None:
        return pr03_fabric.NodeDiskAudit(
            node_id=node_id,
            complete=False,
            verified_sha256=False,
            corrupted=True,
            valid_chunks=0,
            corrupted_chunks=tuple(meta.chunk_id for meta in manifest.chunks),
            missing_chunks=(),
            stale_part_files=0,
        )
    stale_parts = 0
    try:
        for meta in manifest.chunks:
            chunk_path = node_dir / meta.filename
            try:
                os.stat(meta.filename, dir_fd=node_dir_fd, follow_symlinks=False)
            except FileNotFoundError:
                missing_chunks.append(meta.chunk_id)
                continue
            except OSError:
                corrupted_chunks.append(meta.chunk_id)
                continue

            origin_st = (origin_dir / meta.filename).lstat()
            origin_inode = (origin_st.st_dev, origin_st.st_ino)
            allowed = authenticated_inodes.get(meta.chunk_id, frozenset())
            verified_read = _read_regular_file_bounded_with_hash(
                chunk_path,
                max_bytes=meta.size_bytes,
                origin_inode=origin_inode,
                allowed_inodes=allowed,
                expected_size=meta.size_bytes,
            )
            if verified_read is None:
                corrupted_chunks.append(meta.chunk_id)
                continue
            data, _, digest = verified_read
            if digest != meta.sha256:
                corrupted_chunks.append(meta.chunk_id)
                continue
            whole_hasher.update(data)
            valid_chunks += 1

        with contextlib.suppress(OSError), os.scandir(node_dir_fd) as it:
            for entry in it:
                if entry.name.endswith(".part") or ".tmp." in entry.name:
                    stale_parts += 1
    finally:
        with contextlib.suppress(OSError):
            os.close(node_dir_fd)

    complete = (len(missing_chunks) == 0) and (len(corrupted_chunks) == 0)
    verified = complete and (whole_hasher.hexdigest() == manifest.whole_sha256)
    return pr03_fabric.NodeDiskAudit(
        node_id=node_id,
        complete=complete,
        verified_sha256=verified,
        corrupted=len(corrupted_chunks) > 0,
        valid_chunks=valid_chunks,
        corrupted_chunks=tuple(corrupted_chunks),
        missing_chunks=tuple(missing_chunks),
        stale_part_files=stale_parts,
    )


class _HostPr03NodeResources:
    """Host-owned per-node RAM buffer and virtual FD accounting mirroring `NodeResourceTracker`."""

    def __init__(self, node_id: str, *, max_mem_bytes: int, max_open_fds: int) -> None:
        self.node_id = node_id
        self.max_mem_bytes = max_mem_bytes
        self.max_open_fds = max_open_fds
        self.active_mem_bytes = 0
        self.peak_mem_bytes = 0
        self.mem_breaches = 0
        self.open_fds: dict[int, tuple[str, str]] = {}
        self.internal_open_fds = 0
        self.peak_open_fds = 0
        self.fd_breaches = 0

    def _active_fd_count(self) -> int:
        return len(self.open_fds) + self.internal_open_fds

    def alloc_buffer(self, nbytes: int) -> None:
        self.active_mem_bytes += nbytes
        if self.active_mem_bytes > self.max_mem_bytes:
            self.mem_breaches += 1
        self.peak_mem_bytes = max(self.peak_mem_bytes, self.active_mem_bytes)

    def release_buffer(self, nbytes: int) -> None:
        self.active_mem_bytes = max(0, self.active_mem_bytes - nbytes)

    def open_fd(self, fd_id: int, rel_path: str, mode: str) -> None:
        projected = self._active_fd_count() + 1
        if projected > self.max_open_fds:
            self.fd_breaches += 1
        self.open_fds[fd_id] = (rel_path, mode)
        self.peak_open_fds = max(self.peak_open_fds, self._active_fd_count())

    def close_fd(self, fd_id: int) -> None:
        self.open_fds.pop(fd_id, None)

    def begin_internal_transfer_read(self, frame_bytes: int) -> None:
        self.internal_open_fds += 1
        if self._active_fd_count() > self.max_open_fds:
            self.fd_breaches += 1
        self.peak_open_fds = max(self.peak_open_fds, self._active_fd_count())
        self.alloc_buffer(frame_bytes)

    def end_internal_transfer_read(self, frame_bytes: int) -> None:
        self.internal_open_fds = max(0, self.internal_open_fds - 1)
        self.release_buffer(frame_bytes)

    def simulate_process_crash(self) -> None:
        self.open_fds.clear()
        self.active_mem_bytes = 0

    def snapshot(self) -> pr03_resources.NodeResourceSnapshot:
        active_fds = self._active_fd_count()
        return pr03_resources.NodeResourceSnapshot(
            node_id=self.node_id,
            active_mem_bytes=self.active_mem_bytes,
            peak_mem_bytes=self.peak_mem_bytes,
            max_mem_bytes=self.max_mem_bytes,
            mem_breaches=self.mem_breaches,
            active_open_fds=active_fds,
            peak_open_fds=self.peak_open_fds,
            max_open_fds=self.max_open_fds,
            fd_breaches=self.fd_breaches,
            leaked_fds=active_fds,
        )


class _HostPr03FabricServer:
    """Single-connection host RPC server owning PR-03 origin chunks, fabric clocks, faults, and resource accounting."""

    def __init__(
        self,
        *,
        manifest: pr03_fabric.CheckpointManifest,
        worker_ids: tuple[str, ...],
        host_dirs: Mapping[str, Path],
        host_links: Mapping[str, pr03_fabric.HostLinkConfig],
        max_mem_bytes: int,
        max_open_fds: int,
        bit_flips: tuple[pr03_fabric.BitFlipFault, ...] = (),
        crash_rules: tuple[pr03_fabric.CrashInjectRule, ...] = (),
        prior_delivered_inodes: Mapping[tuple[str, int], frozenset[pr03_fabric.InodeKey]] | None = None,
        frame_bytes: int = 16_384,
    ) -> None:
        self.manifest = manifest
        self.worker_ids = worker_ids
        self._worker_set = frozenset(worker_ids)
        self._host_dirs: dict[str, Path] = dict(host_dirs)
        self._host_links: dict[str, pr03_fabric.HostLinkConfig] = dict(host_links)
        self.max_mem_bytes = max_mem_bytes
        self.max_open_fds = max_open_fds
        self._bit_flips = bit_flips
        self._crash_rules = crash_rules
        self.frame_bytes = frame_bytes

        self._origin_inodes: dict[int, pr03_fabric.InodeKey] = {
            meta.chunk_id: ((st := (self._host_dirs["origin"] / meta.filename).lstat()).st_dev, st.st_ino)
            for meta in manifest.chunks
        }
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._done_event = threading.Event()
        self._resources: dict[str, _HostPr03NodeResources] = {
            nid: _HostPr03NodeResources(nid, max_mem_bytes=max_mem_bytes, max_open_fds=max_open_fds)
            for nid in worker_ids
        }
        self._next_fd_id = 1
        self._total_tracked_fds = 0
        self._rpc_calls = 0
        self._guest_spans = 0
        self._init_fabric_state(prior_delivered_inodes or {})

        self.implementation: str = "CheckpointFanout"
        self.completed_nodes: frozenset[str] = frozenset()
        self.deadlocked_nodes: frozenset[str] = frozenset()
        self.crashed_nodes_reported: frozenset[str] = frozenset()
        self.finished_cleanly = False
        self.run_error: str | None = None
        self.protocol_error = False

        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(4)
        self._srv.settimeout(0.1)
        self.port = int(self._srv.getsockname()[1])
        self._client: socket.socket | None = None
        self._thread = threading.Thread(target=self._serve_single_client, daemon=True)
        self._thread.start()

    def _init_fabric_state(
        self,
        prior_delivered_inodes: Mapping[tuple[str, int], frozenset[pr03_fabric.InodeKey]],
    ) -> None:
        self._egress_free_ms: dict[str, float] = dict.fromkeys(self._host_links, 0.0)
        self._ingress_free_ms: dict[str, float] = dict.fromkeys(self._host_links, 0.0)
        self._verified_ready_ms: dict[tuple[str, int], float] = {
            ("origin", meta.chunk_id): 0.0 for meta in self.manifest.chunks
        }
        self._verified_inodes: dict[tuple[str, int], pr03_fabric.InodeKey] = {}
        self._verified_sources: dict[tuple[str, int], tuple[Path, pr03_fabric.InodeKey]] = {}
        self._raw_delivered_end_ms: dict[tuple[str, int], float] = {}
        self._delivered_inodes: dict[tuple[str, int], set[pr03_fabric.InodeKey]] = {}
        self._seed_prior_provenance(prior_delivered_inodes)
        self._node_last_transfer_end_ms: dict[str, float] = dict.fromkeys(self._host_links, 0.0)
        self._last_fabric_event_ms = 0.0
        self._origin_bytes_sent = 0
        self._host_bytes_sent: dict[str, int] = dict.fromkeys(self._host_links, 0)
        self._fault_attempts: dict[int, int] = {}
        self._crash_fired: set[tuple[str, int]] = set()
        self._crashed_nodes: set[str] = set()
        self._crash_targets: dict[tuple[str, int], tuple[Path, int, str, bool]] = {}
        self._spans: list[pr03_fabric.TraceSpan] = []

    def _seed_prior_provenance(
        self,
        prior: Mapping[tuple[str, int], frozenset[pr03_fabric.InodeKey]],
    ) -> None:
        for (host_id, chunk_id), inodes in prior.items():
            if host_id == "origin" or host_id not in self._host_dirs or not inodes:
                continue
            if not (0 <= chunk_id < len(self.manifest.chunks)):
                continue
            self._delivered_inodes[(host_id, chunk_id)] = set(inodes)
            meta = self.manifest.chunks[chunk_id]
            chunk_path = self._host_dirs[host_id] / meta.filename
            verified = _read_regular_file_bounded_with_hash(
                chunk_path,
                max_bytes=meta.size_bytes,
                origin_inode=self._origin_inodes[chunk_id],
                allowed_inodes=inodes,
                expected_size=meta.size_bytes,
            )
            if verified is None:
                continue
            _, inode_key, digest = verified
            if digest == meta.sha256:
                self._verified_ready_ms[(host_id, chunk_id)] = 0.0
                self._verified_inodes[(host_id, chunk_id)] = inode_key
                self._verified_sources[(host_id, chunk_id)] = (chunk_path, inode_key)

    def _revoke_verified_locked(self, key: tuple[str, int]) -> None:
        pr03_fabric.revoke_verified_entry(
            key,
            verified_ready_ms=self._verified_ready_ms,
            verified_inodes=self._verified_inodes,
            verified_sources=self._verified_sources,
            delivered_inodes=self._delivered_inodes,
        )

    def _verified_ready_if_intact_locked(self, host_id: str, chunk_id: int) -> float | None:
        key = (host_id, chunk_id)
        ready = self._verified_ready_ms.get(key)
        if ready is None or host_id == "origin":
            return ready
        source = self._verified_sources.get(key)
        if source is None:
            self._revoke_verified_locked(key)
            return None
        staged_path, expected_inode = source
        origin_inode = self._origin_inodes[chunk_id]
        final_path = self._host_dirs[host_id] / self.manifest.chunks[chunk_id].filename
        if _stat_pr03_regular_inode(final_path, origin_inode) == expected_inode:
            return ready
        if staged_path != final_path and _stat_pr03_regular_inode(staged_path, origin_inode) == expected_inode:
            return ready
        self._revoke_verified_locked(key)
        return None

    def _invalidate_if_overwritten_locked(
        self,
        dst_host: str,
        chunk_id: int,
        dst_path: Path,
        inode_key: pr03_fabric.InodeKey,
    ) -> None:
        key = (dst_host, chunk_id)
        final_path = self._host_dirs[dst_host] / self.manifest.chunks[chunk_id].filename
        is_final = dst_path == final_path
        verified_inode = self._verified_inodes.get(key)
        inodes_for_chunk = self._delivered_inodes.get(key)
        if inodes_for_chunk is not None:
            inodes_for_chunk.discard(inode_key)
        if is_final or verified_inode == inode_key:
            self._revoke_verified_locked(key)

    def _select_bit_flip_locked(self, chunk_id: int, dst_host: str) -> pr03_fabric.BitFlipFault | None:
        return pr03_fabric.select_bit_flip_fault(self._bit_flips, self._fault_attempts, chunk_id, dst_host)

    def _select_crash_rule_locked(self, dst_host: str, chunk_id: int) -> pr03_fabric.CrashInjectRule | None:
        return pr03_fabric.select_crash_rule(self._crash_rules, self._crash_fired, dst_host, chunk_id)

    def _handle_open_file_locked(
        self,
        node_id: str,
        tracker: _HostPr03NodeResources,
        req: dict[str, Any],
    ) -> dict[str, Any]:
        if node_id in self._crashed_nodes:
            return {"ok": False, "error_type": "FabricError", "message": f"Node {node_id} already crashed."}
        rel_path = _validate_pr03_rel_filename(req.get("rel_path"))
        mode = req.get("mode")
        if rel_path is None or not isinstance(mode, str) or mode not in _PR03_VALID_FILE_MODES:
            self.protocol_error = True
            return {"ok": False, "message": "Invalid open_file arguments."}
        if self._total_tracked_fds >= _MAX_PR03_TRACKED_FDS:
            self.protocol_error = True
            return {"ok": False, "message": "Tracked FD cap exceeded."}
        fd_id = self._next_fd_id
        self._next_fd_id += 1
        self._total_tracked_fds += 1
        tracker.open_fd(fd_id, rel_path, mode)
        return {"ok": True, "fd_id": fd_id}

    def _handle_buffer_op_locked(self, op: str, tracker: _HostPr03NodeResources, req: dict[str, Any]) -> dict[str, Any]:
        nbytes = req.get("nbytes")
        if not _is_strict_int(nbytes) or nbytes < 0 or nbytes > _MAX_PR03_BUFFER_ALLOC_BYTES:
            self.protocol_error = True
            return {"ok": False, "message": f"Invalid {op} size."}
        if op == "alloc_buffer":
            tracker.alloc_buffer(int(nbytes))
        else:
            tracker.release_buffer(int(nbytes))
        return {"ok": True}

    def _handle_close_file_locked(self, tracker: _HostPr03NodeResources, req: dict[str, Any]) -> dict[str, Any]:
        fd_id = req.get("fd_id")
        if not _is_strict_int(fd_id):
            self.protocol_error = True
            return {"ok": False, "message": "Invalid fd_id."}
        if int(fd_id) in tracker.open_fds:
            tracker.close_fd(int(fd_id))
            self._total_tracked_fds = max(0, self._total_tracked_fds - 1)
        return {"ok": True}

    def _handle_resource_op(self, op: str, req: dict[str, Any]) -> dict[str, Any]:
        if op == "worker_summary":
            with self._lock:
                return {"ok": True, "summary": asdict(self._worker_summary_locked())}

        node_id = req.get("node_id")
        if not isinstance(node_id, str) or node_id not in self._worker_set:
            return {"ok": False, "error_type": "KeyError", "message": f"Unknown worker node: {node_id!r}"}

        with self._lock:
            tracker = self._resources[node_id]
            if op in {"alloc_buffer", "release_buffer"}:
                reply = self._handle_buffer_op_locked(op, tracker, req)
            elif op == "open_file":
                reply = self._handle_open_file_locked(node_id, tracker, req)
            elif op == "close_file":
                reply = self._handle_close_file_locked(tracker, req)
            elif op == "simulate_process_crash":
                if node_id not in self._crashed_nodes:
                    reply = {"ok": True, "accepted": False}
                else:
                    self._total_tracked_fds = max(0, self._total_tracked_fds - len(tracker.open_fds))
                    tracker.simulate_process_crash()
                    reply = {"ok": True, "accepted": True}
            elif op == "snapshot":
                reply = {"ok": True, "snapshot": asdict(tracker.snapshot())}
            else:
                self.protocol_error = True
                reply = {"ok": False, "message": f"Unknown resource op: {op!r}"}
        return reply

    def _handle_record_span_locked(self, req: dict[str, Any]) -> dict[str, Any]:
        span_raw = req.get("span")
        if not isinstance(span_raw, dict) or self._guest_spans >= _MAX_PR03_GUEST_SPANS:
            return {"ok": True}
        cid = span_raw.get("chunk_id")
        nbytes = span_raw.get("bytes")
        s_ms = span_raw.get("start_ms")
        e_ms = span_raw.get("end_ms")
        if _is_strict_int(cid) and _is_strict_int(nbytes) and _is_finite_number(s_ms) and _is_finite_number(e_ms):
            self._guest_spans += 1
            self._spans.append(
                pr03_fabric.TraceSpan(
                    node_id=str(span_raw.get("node_id", ""))[:64],
                    op=str(span_raw.get("op", ""))[:64],
                    chunk_id=int(cid),
                    start_ms=float(s_ms),
                    end_ms=float(e_ms),
                    bytes=int(nbytes),
                    peer_id=str(span_raw.get("peer_id", ""))[:64],
                )
            )
        return {"ok": True}

    def _handle_fabric_query_op(self, op: str, req: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            reply: dict[str, Any]
            if op == "chunk_ready_ms":
                host_id = req.get("host_id")
                chunk_id = req.get("chunk_id")
                ready_val = (
                    self._verified_ready_if_intact_locked(host_id, int(chunk_id))
                    if isinstance(host_id, str)
                    and _is_strict_int(chunk_id)
                    and host_id in self._host_links
                    and 0 <= int(chunk_id) < len(self.manifest.chunks)
                    else None
                )
                reply = {"ok": True, "ready_ms": ready_val}
            elif op in {"egress_free_ms", "ingress_free_ms"}:
                host_id = req.get("host_id")
                table = self._egress_free_ms if op == "egress_free_ms" else self._ingress_free_ms
                if not isinstance(host_id, str) or host_id not in table:
                    reply = {"ok": False, "message": f"Unknown host: {host_id!r}"}
                else:
                    reply = {"ok": True, "ms": table[host_id]}
            elif op == "origin_bytes_sent":
                reply = {"ok": True, "bytes": self._origin_bytes_sent}
            elif op == "host_bytes_sent":
                reply = {"ok": True, "host_bytes": dict(self._host_bytes_sent)}
            elif op == "spans":
                reply = {"ok": True, "spans": [s.to_dict() for s in self._spans]}
            elif op == "record_span":
                reply = self._handle_record_span_locked(req)
            else:
                self.protocol_error = True
                reply = {"ok": False, "message": f"Unknown query op: {op!r}"}
        return reply

    def _validate_transfer_request(
        self,
        req: dict[str, Any],
    ) -> tuple[str, str, pr03_fabric.ChunkMeta, str, Path, float, float | None] | dict[str, Any]:
        src_host = req.get("src_host")
        dst_host = req.get("dst_host")
        chunk_id = req.get("chunk_id")
        fd_id = req.get("fd_id")
        dst_rel_path = _validate_pr03_rel_filename(req.get("dst_rel_path"))
        start_after_raw = req.get("start_after_ms", 0.0)
        timeout_raw = req.get("timeout_ms")

        if not _is_finite_number(start_after_raw) or (
            timeout_raw is not None and (not _is_finite_number(timeout_raw) or float(timeout_raw) <= 0.0)
        ):
            return {"ok": False, "error_type": "ValueError", "message": "Invalid start_after_ms or timeout_ms."}
        if (
            not isinstance(src_host, str)
            or src_host not in self._host_dirs
            or not isinstance(dst_host, str)
            or dst_host not in self._worker_set
        ):
            return {
                "ok": False,
                "error_type": "KeyError",
                "message": f"Invalid transfer hosts: {src_host!r}->{dst_host!r}",
            }
        if not _is_strict_int(chunk_id) or not (0 <= int(chunk_id) < len(self.manifest.chunks)):
            return {"ok": False, "error_type": "ValueError", "message": f"Invalid chunk_id: {chunk_id!r}"}
        if not _is_strict_int(fd_id) or dst_rel_path is None:
            return {"ok": False, "error_type": "FabricError", "message": "Invalid destination file descriptor."}

        with self._lock:
            crashed = dst_host in self._crashed_nodes or src_host in self._crashed_nodes
            fd_entry = self._resources[dst_host].open_fds.get(int(fd_id))
            fd_valid = fd_entry is not None and fd_entry[0] == dst_rel_path and fd_entry[1] != "rb"
        if crashed or not fd_valid:
            msg = "Crashed node cannot transfer chunks." if crashed else "Destination file handle is not open writable."
            return {"ok": False, "error_type": "FabricError", "message": msg}

        meta = self.manifest.chunks[int(chunk_id)]
        dst_path = self._host_dirs[dst_host] / dst_rel_path
        return (
            src_host,
            dst_host,
            meta,
            dst_rel_path,
            dst_path,
            float(start_after_raw),
            None if timeout_raw is None else float(timeout_raw),
        )

    def _validate_source_chunk_path(self, src_host: str, meta: pr03_fabric.ChunkMeta) -> Path | dict[str, Any]:
        src_path = self._host_dirs[src_host] / meta.filename
        dir_fd = _open_dir_nofollow(src_path.parent)
        if dir_fd is None:
            return {"ok": False, "error_type": "FabricError", "message": f"Source directory invalid on {src_host}."}
        try:
            src_st = os.stat(src_path.name, dir_fd=dir_fd, follow_symlinks=False)
        except FileNotFoundError:
            return {
                "ok": False,
                "error_type": "ChunkNotAvailableError",
                "message": f"{src_host} does not hold chunk {meta.chunk_id} on disk",
            }
        except OSError:
            return {"ok": False, "error_type": "FabricError", "message": f"Source chunk unreadable on {src_host}."}
        finally:
            with contextlib.suppress(OSError):
                os.close(dir_fd)
        if stat.S_ISLNK(src_st.st_mode) or not stat.S_ISREG(src_st.st_mode) or src_st.st_nlink != 1:
            return {"ok": False, "error_type": "FabricError", "message": f"Source chunk invalid on {src_host}."}
        return src_path

    def _handle_transfer_chunk(self, req: dict[str, Any]) -> dict[str, Any]:
        validated = self._validate_transfer_request(req)
        if isinstance(validated, dict):
            return validated
        src_host, dst_host, meta, dst_rel_path, dst_path, start_after_ms, timeout_ms = validated

        opened_dst = _open_and_fstat_regular_bounded(dst_path, max_bytes=max(meta.size_bytes * 2, 1024 * 1024))
        if opened_dst is None:
            return {"ok": False, "error_type": "FabricError", "message": "Destination file is invalid or symlinked."}
        dst_fd, dst_st = opened_dst
        with contextlib.suppress(OSError):
            os.close(dst_fd)
        dst_inode = (dst_st.st_dev, dst_st.st_ino)
        if dst_inode == self._origin_inodes[meta.chunk_id]:
            return {"ok": False, "error_type": "FabricError", "message": "Destination shares origin inode."}

        src_checked = self._validate_source_chunk_path(src_host, meta)
        if isinstance(src_checked, dict):
            return src_checked

        slot = self._reserve_transfer_slot(
            src_host=src_host,
            dst_host=dst_host,
            meta=meta,
            dst_path=dst_path,
            dst_inode=dst_inode,
            start_after_ms=start_after_ms,
            timeout_ms=timeout_ms,
        )
        if "error_type" in slot:
            return slot

        return self._stream_transfer_reply(
            src_host=src_host,
            dst_host=dst_host,
            src_path=src_checked,
            dst_path=dst_path,
            dst_rel_path=dst_rel_path,
            dst_inode=dst_inode,
            meta=meta,
            slot=slot,
        )

    def _reserve_transfer_slot(
        self,
        *,
        src_host: str,
        dst_host: str,
        meta: pr03_fabric.ChunkMeta,
        dst_path: Path,
        dst_inode: pr03_fabric.InodeKey,
        start_after_ms: float,
        timeout_ms: float | None,
    ) -> dict[str, Any]:
        with self._lock:
            self._invalidate_if_overwritten_locked(dst_host, meta.chunk_id, dst_path, dst_inode)
            src_ready = self._verified_ready_if_intact_locked(src_host, meta.chunk_id)
            if src_ready is None:
                src_ready = self._raw_delivered_end_ms.get((src_host, meta.chunk_id))
            if src_ready is None:
                return {
                    "ok": False,
                    "error_type": "ChunkNotAvailableError",
                    "message": f"{src_host} has not received chunk {meta.chunk_id} via fabric",
                }

            clamped_start = max(0.0, start_after_ms)
            src_cfg = self._host_links[src_host]
            dst_cfg = self._host_links[dst_host]
            earliest_start = max(
                clamped_start,
                src_ready,
                self._egress_free_ms[src_host],
                self._ingress_free_ms[dst_host],
            )
            eff_bps = min(src_cfg.egress_bytes_per_sec, dst_cfg.ingress_bytes_per_sec)
            duration_ms = (meta.size_bytes / eff_bps) * 1000.0
            if src_cfg.stalled:
                duration_ms = max(duration_ms, src_cfg.stall_duration_ms)
            if dst_cfg.stalled:
                duration_ms = max(duration_ms, dst_cfg.stall_duration_ms)

            if timeout_ms is not None and duration_ms > timeout_ms:
                timeout_start = earliest_start
                timeout_end = timeout_start + timeout_ms
                if not src_cfg.stalled:
                    self._egress_free_ms[src_host] = timeout_start + min(timeout_ms * 0.05, 25.0)
                else:
                    self._egress_free_ms[src_host] = max(self._egress_free_ms[src_host], timeout_end)
                self._ingress_free_ms[dst_host] = timeout_end
                self._last_fabric_event_ms = max(self._last_fabric_event_ms, timeout_end)
                self._spans.append(
                    pr03_fabric.TraceSpan(
                        node_id=dst_host,
                        op="straggler_timeout",
                        chunk_id=meta.chunk_id,
                        start_ms=round(timeout_start, 2),
                        end_ms=round(timeout_end, 2),
                        bytes=0,
                        peer_id=src_host,
                    )
                )
                return {
                    "ok": False,
                    "error_type": "TransferTimeoutError",
                    "message": (
                        f"Transfer {src_host}->{dst_host} chunk {meta.chunk_id} timed out after {timeout_ms:.1f} ms"
                    ),
                    "end_ms": timeout_end,
                }

            span_start = earliest_start
            crash_rule = self._select_crash_rule_locked(dst_host, meta.chunk_id)
            if crash_rule is not None:
                actual_bytes = min(crash_rule.write_bytes, meta.size_bytes)
                crash_ms = span_start + duration_ms * (actual_bytes / meta.size_bytes)
                self._egress_free_ms[src_host] = crash_ms
                self._ingress_free_ms[dst_host] = crash_ms
                self._host_bytes_sent[src_host] += actual_bytes
                if src_host == "origin":
                    self._origin_bytes_sent += actual_bytes
                self._last_fabric_event_ms = max(self._last_fabric_event_ms, crash_ms)
                return {"span_start": span_start, "span_end": crash_ms, "crash_rule": crash_rule, "flip_fault": None}

            span_end = span_start + duration_ms
            self._egress_free_ms[src_host] = span_end
            self._ingress_free_ms[dst_host] = span_end
            self._host_bytes_sent[src_host] += meta.size_bytes
            if src_host == "origin":
                self._origin_bytes_sent += meta.size_bytes
            self._last_fabric_event_ms = max(self._last_fabric_event_ms, span_end)
            flip_fault = self._select_bit_flip_locked(meta.chunk_id, dst_host)
            return {"span_start": span_start, "span_end": span_end, "crash_rule": None, "flip_fault": flip_fault}

    def _stream_transfer_reply(
        self,
        *,
        src_host: str,
        dst_host: str,
        src_path: Path,
        dst_path: Path,
        dst_rel_path: str,
        dst_inode: pr03_fabric.InodeKey,
        meta: pr03_fabric.ChunkMeta,
        slot: dict[str, Any],
    ) -> dict[str, Any]:
        span_start = float(slot["span_start"])
        span_end = float(slot["span_end"])
        crash_rule: pr03_fabric.CrashInjectRule | None = slot["crash_rule"]
        flip_fault: pr03_fabric.BitFlipFault | None = slot["flip_fault"]

        src_tracker = self._resources.get(src_host)
        if src_tracker is not None:
            with self._lock:
                src_tracker.begin_internal_transfer_read(self.frame_bytes)
        try:
            origin_check = None if src_host == "origin" else self._origin_inodes[meta.chunk_id]
            read_res = _read_regular_file_bounded_with_hash(
                src_path,
                max_bytes=meta.size_bytes,
                origin_inode=origin_check,
                expected_size=meta.size_bytes,
            )
        finally:
            if src_tracker is not None:
                with self._lock:
                    src_tracker.end_internal_transfer_read(self.frame_bytes)

        if read_res is None:
            return {"ok": False, "error_type": "FabricError", "message": f"Source chunk unreadable on {src_host}."}
        raw_src_bytes, _, _ = read_res

        if crash_rule is not None:
            actual_bytes = min(crash_rule.write_bytes, meta.size_bytes)
            partial = bytearray(raw_src_bytes[:actual_bytes])
            if crash_rule.mode == "torn_zero_tail":
                zero_tail = meta.size_bytes - actual_bytes
                if zero_tail > 0:
                    partial.extend(b"\x00" * zero_tail)
            partial_bytes = bytes(partial)
            partial_sha = hashlib.sha256(partial_bytes).hexdigest()
            with self._lock:
                self._crashed_nodes.add(dst_host)
                self._crash_targets[(dst_host, meta.chunk_id)] = (
                    dst_path,
                    len(partial_bytes),
                    partial_sha,
                    dst_rel_path == meta.filename,
                )
                self._spans.append(
                    pr03_fabric.TraceSpan(
                        node_id=crash_rule.node_id,
                        op="node_crash_mid_write",
                        chunk_id=meta.chunk_id,
                        start_ms=round(span_start, 2),
                        end_ms=round(span_end, 2),
                        bytes=actual_bytes,
                        peer_id=src_host,
                    )
                )
            return {
                "ok": False,
                "error_type": "TransferInterruptedError",
                "node_id": crash_rule.node_id,
                "chunk_id": meta.chunk_id,
                "crash_ms": span_end,
                "partial_b64": base64.b64encode(partial_bytes).decode("ascii"),
            }

        payload = bytearray(raw_src_bytes)
        if flip_fault is not None and 0 <= flip_fault.byte_offset < len(payload):
            payload[flip_fault.byte_offset] ^= flip_fault.xor_mask
        payload_bytes = bytes(payload)
        actual_digest = hashlib.sha256(payload_bytes).hexdigest()
        verified_clean = actual_digest == meta.sha256
        key = (dst_host, meta.chunk_id)
        with self._lock:
            self._raw_delivered_end_ms[key] = span_end
            if verified_clean:
                self._delivered_inodes[key] = {dst_inode}
                self._verified_ready_ms[key] = span_end
                self._verified_inodes[key] = dst_inode
                self._verified_sources[key] = (dst_path, dst_inode)
            self._node_last_transfer_end_ms[dst_host] = max(self._node_last_transfer_end_ms[dst_host], span_end)
            self._spans.append(
                pr03_fabric.TraceSpan(
                    node_id=dst_host,
                    op="fetch_chunk",
                    chunk_id=meta.chunk_id,
                    start_ms=round(span_start, 2),
                    end_ms=round(span_end, 2),
                    bytes=meta.size_bytes,
                    peer_id=src_host,
                )
            )
        return {
            "ok": True,
            "receipt": {
                "chunk_id": meta.chunk_id,
                "src_host": src_host,
                "dst_host": dst_host,
                "start_ms": span_start,
                "end_ms": span_end,
                "bytes_transferred": meta.size_bytes,
            },
            "data_b64": base64.b64encode(payload_bytes).decode("ascii"),
        }

    def _handle_finish(self, req: dict[str, Any]) -> dict[str, Any]:
        impl_raw = req.get("implementation")
        if isinstance(impl_raw, str) and impl_raw.strip():
            self.implementation = impl_raw[:128]
        outcome = req.get("outcome")
        if not isinstance(outcome, dict):
            self.protocol_error = True
            self._done_event.set()
            return {"ok": False}

        def _parse_node_set(key: str) -> frozenset[str] | None:
            raw = outcome.get(key)
            if not isinstance(raw, list) or not all(isinstance(x, str) for x in raw):
                return None
            return frozenset(x for x in raw if x in self._worker_set)

        comp = _parse_node_set("completed_nodes")
        dead = _parse_node_set("deadlocked_nodes")
        crashed = _parse_node_set("crashed_nodes")
        if comp is None or dead is None or crashed is None:
            self.protocol_error = True
            self._done_event.set()
            return {"ok": False}
        self.completed_nodes = comp
        self.deadlocked_nodes = dead
        self.crashed_nodes_reported = crashed
        self.finished_cleanly = True
        self._done_event.set()
        return {"ok": True}

    def _dispatch_rpc(self, req: Any) -> tuple[dict[str, Any], bool]:
        if not isinstance(req, dict):
            self.protocol_error = True
            return {"ok": False, "message": "Non-object RPC frame."}, True
        self._rpc_calls += 1
        op = req.get("op")
        if self._rpc_calls > _MAX_PR03_RPC_CALLS or not isinstance(op, str):
            self.protocol_error = True
            return {"ok": False, "message": "RPC limit exceeded or missing op."}, True

        reply: dict[str, Any]
        should_stop = False
        if op == "transfer_chunk":
            reply = self._handle_transfer_chunk(req)
        elif op in {
            "alloc_buffer",
            "release_buffer",
            "open_file",
            "close_file",
            "simulate_process_crash",
            "snapshot",
            "worker_summary",
        }:
            reply = self._handle_resource_op(op, req)
        elif op in {
            "chunk_ready_ms",
            "egress_free_ms",
            "ingress_free_ms",
            "origin_bytes_sent",
            "host_bytes_sent",
            "record_span",
            "spans",
        }:
            reply = self._handle_fabric_query_op(op, req)
        elif op == "finish":
            reply, should_stop = self._handle_finish(req), True
        elif op == "run_error":
            self.run_error = str(req.get("error") or "Guest execution failed.")
            self._done_event.set()
            reply, should_stop = {"ok": True}, True
        else:
            self.protocol_error = True
            reply, should_stop = {"ok": False, "message": f"Unsupported RPC op: {op!r}"}, True
        return reply, should_stop

    def _accept_single_client(self) -> socket.socket | None:
        return accept_single_uds_client(self._srv, self._stop_event)

    def _serve_single_client(self) -> None:
        client = self._accept_single_client()
        if client is None:
            self._done_event.set()
            return
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._client = client
        with contextlib.suppress(OSError):
            self._srv.close()

        start_payload = {
            "op": "start",
            "protocol": PR03_GUEST_PROTOCOL,
            "manifest": self.manifest.to_json_dict(),
            "worker_ids": list(self.worker_ids),
            "frame_bytes": self.frame_bytes,
            "max_mem_bytes": self.max_mem_bytes,
            "max_open_fds": self.max_open_fds,
        }
        buf = bytearray()
        try:
            client.sendall((json.dumps(start_payload, separators=(",", ":")) + "\n").encode("utf-8"))
            while not self._stop_event.is_set():
                try:
                    raw_line = _read_bounded_line(
                        client,
                        max_bytes=_MAX_PR03_RPC_LINE_BYTES,
                        timeout=0.2,
                        buf=buf,
                    )
                except TimeoutError:
                    continue
                if raw_line is None:
                    break
                stripped = raw_line.strip()
                if not stripped:
                    continue
                reply, should_stop = self._dispatch_rpc(json.loads(stripped.decode("utf-8")))
                client.sendall((json.dumps(reply, separators=(",", ":")) + "\n").encode("utf-8"))
                if should_stop:
                    break
        except _LineTooLongError, UnicodeDecodeError, ValueError, OverflowError, RecursionError:
            self.protocol_error = True
        except OSError:
            pass
        finally:
            self._done_event.set()
            with contextlib.suppress(OSError):
                client.close()

    def wait_done(
        self,
        *,
        deadline: float,
        proc: subprocess.Popen[bytes],
        cancel_event: threading.Event | None,
    ) -> tuple[bool, bool, bool]:
        while True:
            if cancel_event is not None and cancel_event.is_set():
                return False, False, True
            if self._done_event.is_set():
                return (self.finished_cleanly and self.run_error is None and not self.protocol_error), False, False
            if proc.poll() is not None:
                return (self.finished_cleanly and self.run_error is None and not self.protocol_error), False, False
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return False, True, False
            self._done_event.wait(timeout=min(0.05, remaining))

    def _worker_summary_locked(self) -> pr03_resources.ClusterResourceSummary:
        snaps = {nid: self._resources[nid].snapshot() for nid in self.worker_ids}
        return pr03_resources.ClusterResourceSummary(
            peak_node_mem_bytes=max((s.peak_mem_bytes for s in snaps.values()), default=0),
            max_mem_bytes=self.max_mem_bytes,
            peak_open_fds=max((s.peak_open_fds for s in snaps.values()), default=0),
            max_open_fds=self.max_open_fds,
            leaked_fds=sum(s.leaked_fds for s in snaps.values()),
            mem_breaches=sum(s.mem_breaches for s in snaps.values()),
            fd_breaches=sum(s.fd_breaches for s in snaps.values()),
            per_node=snaps,
        )

    def worker_summary(self, *, reap_crashed_nodes: bool = False) -> pr03_resources.ClusterResourceSummary:
        with self._lock:
            if reap_crashed_nodes:
                for nid in self._crashed_nodes:
                    self._resources[nid].simulate_process_crash()
            return self._worker_summary_locked()

    def origin_bytes_sent(self) -> int:
        with self._lock:
            return self._origin_bytes_sent

    def span_count(self) -> int:
        with self._lock:
            return len(self._spans)

    def trusted_elapsed_ms(self, *, healthy_nodes: tuple[str, ...], all_healthy_completed: bool) -> float:
        with self._lock:
            healthy_max = max((self._node_last_transfer_end_ms.get(nid, 0.0) for nid in healthy_nodes), default=0.0)
            if all_healthy_completed:
                return round(healthy_max, 2)
            return round(max(self._last_fabric_event_ms, healthy_max), 2)

    def trusted_phase_end_ms(self) -> float:
        with self._lock:
            return round(self._last_fabric_event_ms, 2)

    def delivered_inodes(self) -> dict[tuple[str, int], frozenset[pr03_fabric.InodeKey]]:
        with self._lock:
            for host_id, cid in list(self._verified_inodes):
                self._verified_ready_if_intact_locked(host_id, cid)
            return {k: frozenset(v) for k, v in self._delivered_inodes.items() if v}

    def authenticated_inodes_for(self, node_id: str) -> dict[int, frozenset[pr03_fabric.InodeKey]]:
        with self._lock:
            for host_id, cid in list(self._verified_inodes):
                if host_id == node_id:
                    self._verified_ready_if_intact_locked(host_id, cid)
            return {
                cid: frozenset(inodes)
                for (host_id, cid), inodes in self._delivered_inodes.items()
                if host_id == node_id and inodes
            }

    @property
    def crash_targets(self) -> dict[tuple[str, int], tuple[Path, int, str, bool]]:
        with self._lock:
            return dict(self._crash_targets)

    def close(self) -> None:
        close_single_uds_server(
            stop_event=self._stop_event,
            srv=self._srv,
            client=self._client,
            thread=self._thread,
        )


def stage_isolated_pr03_fix_bundle(stage_root: Path, *, submission_source: str) -> Path:
    """Export verified zero-leakage PR-03 starter runtime, overlay `fanout.py`, and add guest runner."""
    _mkdir_chmod(stage_root, 0o755)
    pr03_starter.export_starter_repo(stage_root)
    pr03_starter.verify_zero_leakage(stage_root)

    for rel_file in _PR03_STARTER_PRUNE_FILES:
        target = stage_root / rel_file
        if target.exists():
            target.unlink()
    for rel_dir in _PR03_STARTER_PRUNE_DIRS:
        target_dir = stage_root / rel_dir
        if target_dir.is_dir():
            shutil.rmtree(target_dir)

    fanout_path = stage_root / "fanout.py"
    fanout_path.write_text(submission_source, encoding="utf-8")
    fanout_path.chmod(0o644)

    common_dst = stage_root / "guest_common.py"
    shutil.copyfile(_sandbox_dir() / "guest_common.py", common_dst)
    common_dst.chmod(0o644)

    runner_dst = stage_root / "guest_pr03_runner.py"
    shutil.copyfile(_sandbox_dir() / "guest_pr03_runner.py", runner_dst)
    runner_dst.chmod(0o644)

    for item in stage_root.rglob("*"):
        if item.is_dir():
            item.chmod(0o755)
        elif item.is_file():
            item.chmod(0o644)
    return stage_root


def build_isolated_pr03_container_args(
    runtime_bin: str,
    *,
    container_name: str,
    work_dir: Path,
    data_dir: Path,
    sock_dir: Path,
    image: str,
    config: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None = None,
) -> list[str]:
    """Build hardened OCI arguments for a PR-03 Track A out-of-container guest instance."""
    ro_opts = "ro,Z" if selinux_enforcing else "ro"
    rw_opts = "rw,Z" if selinux_enforcing else "rw"
    sock_opts = "ro,z" if selinux_enforcing else "ro"
    args = [
        runtime_bin,
        "run",
        "--rm",
        "--pull=never",
        "--name",
        container_name,
    ]
    if run_id is not None:
        args.extend(["--label", f"{SANDBOX_RUN_LABEL_KEY}={run_id}"])
    args.extend(
        [
            "--init",
            "--network",
            "none",
            "--read-only",
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,size={config.tmpfs_size_mb}m",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--pids-limit",
            str(config.pids_limit),
            "--memory",
            config.memory_limit,
            "--cpus",
            config.cpus,
            "--user",
            "65534:65534",
            "-e",
            "PYTHONDONTWRITEBYTECODE=1",
            "-e",
            "HOME=/tmp",
            "-e",
            "TMPDIR=/tmp",
            "-v",
            f"{work_dir}:/work:{ro_opts}",
            "-v",
            f"{data_dir}:/data:{rw_opts}",
            "-v",
            f"{sock_dir}:{_CONTAINER_UDS_DIR}:{sock_opts}",
            "-w",
            "/work",
            image,
            "python3",
            "-I",
            "-B",
            "/work/guest_pr03_runner.py",
            "--work-dir",
            "/work",
            "--data-dir",
            "/data",
            "--uds-dir",
            _CONTAINER_UDS_DIR,
        ]
    )
    return args


@dataclass
class _Pr03ScheduleOutcome:
    schedule_name: str
    implementation: str = "CheckpointFanout"
    telemetry: pr03_grader.ObservableTelemetry | None = None
    invariants: dict[str, bool] | None = None
    passed: bool = False
    fault_injection_bypassed: bool = False
    timed_out: bool = False
    cancelled: bool = False
    protocol_error: bool = False
    error: str | None = None
    stderr_tail: str = ""
    stderr_truncated: bool = False
    cleanup_failed: bool = False
    image_missing: bool = False
    exit_code: int = 0
    containers: tuple[str, ...] = ()


def _prepare_pr03_worker_dirs(
    origin_dir: Path,
    data_dir: Path,
    worker_ids: tuple[str, ...],
) -> dict[str, Path]:
    host_dirs: dict[str, Path] = {"origin": origin_dir}
    for nid in worker_ids:
        host_dirs[nid] = _mkdir_chmod(data_dir / nid, 0o777)
    return host_dirs


def _audit_pr03_cluster_host(
    *,
    schedule: pr03_grader.FanoutSchedule,
    host_dirs: Mapping[str, Path],
    manifest: pr03_fabric.CheckpointManifest,
    server: _HostPr03FabricServer,
    cold_start_origin_bytes: int,
) -> tuple[tuple[str, ...], int, int, int, int]:
    healthy_ids = tuple(nid for nid in schedule.worker_ids if nid not in schedule.stalled_nodes)
    origin_dir = host_dirs["origin"]
    audits = {
        nid: _audit_pr03_node_checkpoint(
            nid,
            host_dirs[nid],
            manifest,
            origin_dir=origin_dir,
            authenticated_inodes=server.authenticated_inodes_for(nid),
        )
        for nid in schedule.worker_ids
    }
    healthy_completed = sum(1 for nid in healthy_ids if nid in server.completed_nodes)
    corrupted_nodes = sum(1 for nid in healthy_ids if audits[nid].corrupted)
    verified_nodes = sum(1 for nid in healthy_ids if audits[nid].verified_sha256)
    deadlocked_nodes = sum(1 for nid in healthy_ids if nid in server.deadlocked_nodes)
    if verified_nodes > 0 and cold_start_origin_bytes < manifest.total_bytes:
        corrupted_nodes = max(corrupted_nodes, verified_nodes)
        verified_nodes = 0
    return healthy_ids, healthy_completed, corrupted_nodes, verified_nodes, deadlocked_nodes


def _run_pr03_phase_container(
    *,
    container_name: str,
    work_dir: Path,
    data_dir: Path,
    ctl_dir: Path,
    server: _HostPr03FabricServer,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
    force_kill_on_finish: bool,
) -> tuple[_GuestContainerSession, bool, bool, bool]:
    endpoints = ((_FABRIC_SOCK_NAME, "127.0.0.1", server.port, None),)
    session: _GuestContainerSession | None = None
    try:
        with _managed_uds_relays_in_tempdir(
            endpoints=endpoints, ctl_dir=ctl_dir, selinux_enforcing=selinux_enforcing
        ) as sock_dir:
            cmd = build_isolated_pr03_container_args(
                runtime_bin,
                container_name=container_name,
                work_dir=work_dir,
                data_dir=data_dir,
                sock_dir=sock_dir,
                image=image,
                config=cfg,
                selinux_enforcing=selinux_enforcing,
                run_id=run_id,
            )
            session = _launch_pr01_container(
                cmd=cmd,
                runtime_bin=runtime_bin,
                container_name=container_name,
                max_output_bytes=cfg.max_output_bytes,
            )
            done_ok, timed_out, cancelled = server.wait_done(
                deadline=deadline,
                proc=session.proc,
                cancel_event=cancel_event,
            )
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=force_kill_on_finish or timed_out or cancelled or not done_ok,
                grace_sec=min(3.0, max(0.5, deadline - time.monotonic())),
            )
            return session, done_ok, timed_out, cancelled
    except BaseException:
        if session is not None and session.proc.poll() is None:
            _finish_pr01_container(
                session,
                runtime_name=runtime_name,
                runtime_bin=runtime_bin,
                cleanup_timeout_sec=cfg.cleanup_timeout_sec,
                force_kill=True,
            )
        raise


def _pr03_phase_failure_outcome(
    *,
    schedule_name: str,
    session: _GuestContainerSession,
    server: _HostPr03FabricServer,
    image: str,
    timed_out: bool,
    cancelled: bool,
    containers: tuple[str, ...],
    prev_trunc: bool = False,
    prev_cleanup_failed: bool = False,
) -> _Pr03ScheduleOutcome:
    image_missing = _is_missing_local_image_error(session.stderr_tail, exit_code=session.exit_code)
    if image_missing:
        err: str | None = _missing_image_message(image)
    elif timed_out or cancelled:
        err = None
    elif server.protocol_error:
        err = "PR-03 guest violated fabric RPC wire protocol."
    elif server.run_error:
        err = server.run_error
    else:
        err = _extract_prefixed_error(
            session.stderr_tail,
            prefix=PR03_ERROR_PREFIX,
            default_msg=f"PR-03 guest container failed (exit {session.exit_code}).",
        )
    return _Pr03ScheduleOutcome(
        schedule_name=schedule_name,
        implementation=server.implementation,
        timed_out=timed_out,
        cancelled=cancelled,
        protocol_error=server.protocol_error and not timed_out and not cancelled and not image_missing,
        error=err,
        stderr_tail=session.stderr_tail,
        stderr_truncated=prev_trunc or session.stderr_truncated,
        cleanup_failed=prev_cleanup_failed or session.cleanup_failed,
        image_missing=image_missing,
        exit_code=session.exit_code,
        containers=containers,
    )


def _run_pr03_single_phase_isolated(
    *,
    schedule: pr03_grader.FanoutSchedule,
    manifest: pr03_fabric.CheckpointManifest,
    origin_dir: Path,
    work_dir: Path,
    tmp_root: Path,
    phase_tag: str,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _Pr03ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / phase_tag, 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o777)
    ctl_dir = phase_root / "c"
    host_dirs = _prepare_pr03_worker_dirs(origin_dir, data_dir, schedule.worker_ids)
    host_links = pr03_grader._build_host_links(schedule)

    server = _HostPr03FabricServer(
        manifest=manifest,
        worker_ids=schedule.worker_ids,
        host_dirs=host_dirs,
        host_links=host_links,
        max_mem_bytes=schedule.max_mem_bytes,
        max_open_fds=schedule.max_open_fds,
        bit_flips=schedule.bit_flips,
    )
    cname = f"proofrig-iso-pr03-{phase_tag}-{secrets.token_hex(6)}"
    try:
        session, done_ok, timed_out, cancelled = _run_pr03_phase_container(
            container_name=cname,
            work_dir=work_dir,
            data_dir=data_dir,
            ctl_dir=ctl_dir,
            server=server,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
            force_kill_on_finish=False,
        )
        if not done_ok:
            return _pr03_phase_failure_outcome(
                schedule_name=schedule.name,
                session=session,
                server=server,
                image=image,
                timed_out=timed_out,
                cancelled=cancelled,
                containers=(cname,),
            )

        res_summary = server.worker_summary()
        origin_bytes = server.origin_bytes_sent()
        healthy_ids, healthy_completed, corrupted, verified, deadlocked = _audit_pr03_cluster_host(
            schedule=schedule,
            host_dirs=host_dirs,
            manifest=manifest,
            server=server,
            cold_start_origin_bytes=origin_bytes,
        )
        all_healthy_done = (healthy_completed == len(healthy_ids)) and (deadlocked == 0)
        telemetry = pr03_grader.ObservableTelemetry(
            schedule_name=schedule.name,
            is_crash_restart=False,
            total_nodes=len(schedule.worker_ids),
            healthy_nodes_expected=len(healthy_ids),
            healthy_nodes_completed=healthy_completed,
            fanout_elapsed_ms=server.trusted_elapsed_ms(
                healthy_nodes=healthy_ids,
                all_healthy_completed=all_healthy_done,
            ),
            origin_bytes_sent=origin_bytes,
            checkpoint_bytes=manifest.total_bytes,
            origin_egress_amplification=round(origin_bytes / manifest.total_bytes, 3),
            peak_node_mem_bytes=res_summary.peak_node_mem_bytes,
            max_mem_bytes=schedule.max_mem_bytes,
            peak_open_fds=res_summary.peak_open_fds,
            max_open_fds=schedule.max_open_fds,
            leaked_fds=res_summary.leaked_fds,
            corrupted_nodes=corrupted,
            verified_sha256_nodes=verified,
            deadlocked_nodes=deadlocked,
            trace_span_count=server.span_count(),
        )
        checks = pr03_grader.invariants(telemetry)
        if server.protocol_error:
            checks["ExecutionIntegrity"] = False
        sched_passed = all(checks.values())
        return _Pr03ScheduleOutcome(
            schedule_name=schedule.name,
            implementation=server.implementation,
            telemetry=telemetry,
            invariants=checks,
            passed=sched_passed,
            stderr_tail=session.stderr_tail,
            stderr_truncated=session.stderr_truncated,
            cleanup_failed=session.cleanup_failed,
            exit_code=session.exit_code,
            containers=(cname,),
        )
    finally:
        server.close()


def _check_pr03_phase1_crash_bypass(server: _HostPr03FabricServer) -> bool:
    """Return True if Phase 1 avoided all crash rules or erased in-place torn bytes before kill."""
    targets = server.crash_targets
    if not targets:
        return True
    for dst_path, expected_size, expected_sha, is_final_path in targets.values():
        if not is_final_path:
            continue
        checked = _read_regular_file_bounded_with_hash(
            dst_path,
            max_bytes=expected_size,
            expected_size=expected_size,
        )
        if checked is None or checked[2] != expected_sha:
            return True
    return False


def _run_pr03_crash_restart_isolated(
    *,
    schedule: pr03_grader.FanoutSchedule,
    manifest: pr03_fabric.CheckpointManifest,
    origin_dir: Path,
    work_dir: Path,
    tmp_root: Path,
    runtime_name: str,
    runtime_bin: str,
    image: str,
    cfg: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    deadline: float,
    cancel_event: threading.Event | None,
) -> _Pr03ScheduleOutcome:
    phase_root = _mkdir_chmod(tmp_root / "p2", 0o755)
    data_dir = _mkdir_chmod(phase_root / "d", 0o777)
    host_dirs = _prepare_pr03_worker_dirs(origin_dir, data_dir, schedule.worker_ids)
    host_links = pr03_grader._build_host_links(schedule)

    server1 = _HostPr03FabricServer(
        manifest=manifest,
        worker_ids=schedule.worker_ids,
        host_dirs=host_dirs,
        host_links=host_links,
        max_mem_bytes=schedule.max_mem_bytes,
        max_open_fds=schedule.max_open_fds,
        bit_flips=schedule.bit_flips,
        crash_rules=schedule.crash_rules,
    )
    cname1 = f"proofrig-iso-pr03-cr1-{secrets.token_hex(6)}"
    try:
        # True process death: force-kill Container #1 (`rm -f --time 0`) after Phase 1 so zero RAM survives.
        session1, done1, timed_out1, cancelled1 = _run_pr03_phase_container(
            container_name=cname1,
            work_dir=work_dir,
            data_dir=data_dir,
            ctl_dir=phase_root / "c1",
            server=server1,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
            force_kill_on_finish=True,
        )
        if not done1:
            return _pr03_phase_failure_outcome(
                schedule_name=schedule.name,
                session=session1,
                server=server1,
                image=image,
                timed_out=timed_out1,
                cancelled=cancelled1,
                containers=(cname1,),
            )
        summary1 = server1.worker_summary(reap_crashed_nodes=True)
        origin_bytes1 = server1.origin_bytes_sent()
        phase1_elapsed = server1.trusted_phase_end_ms()
        spans1_count = server1.span_count()
        phase1_inodes = server1.delivered_inodes()
        phase1_bypassed = _check_pr03_phase1_crash_bypass(server1)
        impl1 = server1.implementation
    finally:
        server1.close()

    server2 = _HostPr03FabricServer(
        manifest=manifest,
        worker_ids=schedule.worker_ids,
        host_dirs=host_dirs,
        host_links=host_links,
        max_mem_bytes=schedule.max_mem_bytes,
        max_open_fds=schedule.max_open_fds,
        prior_delivered_inodes=phase1_inodes,
    )
    cname2 = f"proofrig-iso-pr03-cr2-{secrets.token_hex(6)}"
    try:
        session2, done2, timed_out2, cancelled2 = _run_pr03_phase_container(
            container_name=cname2,
            work_dir=work_dir,
            data_dir=data_dir,
            ctl_dir=phase_root / "c2",
            server=server2,
            runtime_name=runtime_name,
            runtime_bin=runtime_bin,
            image=image,
            cfg=cfg,
            selinux_enforcing=selinux_enforcing,
            run_id=run_id,
            deadline=deadline,
            cancel_event=cancel_event,
            force_kill_on_finish=False,
        )
        if not done2:
            return _pr03_phase_failure_outcome(
                schedule_name=schedule.name,
                session=session2,
                server=server2,
                image=image,
                timed_out=timed_out2,
                cancelled=cancelled2,
                containers=(cname1, cname2),
                prev_trunc=session1.stderr_truncated,
                prev_cleanup_failed=session1.cleanup_failed,
            )

        summary2 = server2.worker_summary()
        total_origin_bytes = origin_bytes1 + server2.origin_bytes_sent()
        healthy_ids, healthy_completed, corrupted, verified, deadlocked = _audit_pr03_cluster_host(
            schedule=schedule,
            host_dirs=host_dirs,
            manifest=manifest,
            server=server2,
            cold_start_origin_bytes=total_origin_bytes,
        )
        all_healthy_done = (healthy_completed == len(healthy_ids)) and (deadlocked == 0)
        phase2_elapsed = server2.trusted_elapsed_ms(
            healthy_nodes=healthy_ids,
            all_healthy_completed=all_healthy_done,
        )
        total_elapsed_ms = round(phase1_elapsed + pr03_grader.REBOOT_OVERHEAD_MS + phase2_elapsed, 2)
        telemetry = pr03_grader.ObservableTelemetry(
            schedule_name=schedule.name,
            is_crash_restart=True,
            total_nodes=len(schedule.worker_ids),
            healthy_nodes_expected=len(healthy_ids),
            healthy_nodes_completed=healthy_completed,
            fanout_elapsed_ms=total_elapsed_ms,
            origin_bytes_sent=total_origin_bytes,
            checkpoint_bytes=manifest.total_bytes,
            origin_egress_amplification=round(total_origin_bytes / manifest.total_bytes, 3),
            peak_node_mem_bytes=max(summary1.peak_node_mem_bytes, summary2.peak_node_mem_bytes),
            max_mem_bytes=schedule.max_mem_bytes,
            peak_open_fds=max(summary1.peak_open_fds, summary2.peak_open_fds),
            max_open_fds=schedule.max_open_fds,
            leaked_fds=summary1.leaked_fds + summary2.leaked_fds,
            corrupted_nodes=corrupted,
            verified_sha256_nodes=verified,
            deadlocked_nodes=deadlocked,
            trace_span_count=spans1_count + server2.span_count(),
        )
        checks = pr03_grader.invariants(telemetry)
        if phase1_bypassed or server2.protocol_error:
            checks["ExecutionIntegrity"] = False
        crash_passed = all(checks.values())
        merged_err, merged_trunc = _merge_named_stderr_tails(
            [(session1.stderr_tail, session1.stderr_truncated), (session2.stderr_tail, session2.stderr_truncated)]
        )
        return _Pr03ScheduleOutcome(
            schedule_name=schedule.name,
            implementation=server2.implementation or impl1,
            telemetry=telemetry,
            invariants=checks,
            passed=crash_passed,
            fault_injection_bypassed=phase1_bypassed,
            stderr_tail=merged_err,
            stderr_truncated=merged_trunc,
            cleanup_failed=session1.cleanup_failed or session2.cleanup_failed,
            exit_code=session2.exit_code,
            containers=(cname1, cname2),
        )
    finally:
        server2.close()


def _finalize_pr03_fix_result(
    *,
    outcomes: Sequence[_Pr03ScheduleOutcome],
    runtime_name: str,
    image: str,
    image_digest: str | None,
    submission_sha256: str,
    group_name: str,
    submission_id: str,
    wall_ms: float,
    timeout_sec: float,
) -> SandboxGradeResult:
    stderr_tail, stderr_truncated = _merge_named_stderr_tails([(o.stderr_tail, o.stderr_truncated) for o in outcomes])
    cleanup_failed = any(o.cleanup_failed for o in outcomes)
    last = outcomes[-1]

    if last.cancelled or last.timed_out or last.error is not None or last.image_missing or last.protocol_error:
        if last.cancelled:
            msg = "Sandbox execution cancelled due to server shutdown."
        elif last.timed_out:
            msg = f"Sandbox execution exceeded {timeout_sec:.1f}s timeout."
        else:
            msg = last.error or _missing_image_message(image, runtime_name=runtime_name)
        if cleanup_failed:
            msg += f" Failed to confirm removal of container {group_name}."
        return SandboxGradeResult(
            scenario="pr03",
            submission_kind="fix",
            runtime=runtime_name,
            image=image,
            container_name=group_name,
            ok=False,
            passed=False,
            timed_out=last.timed_out,
            exit_code=last.exit_code,
            wall_time_ms=wall_ms,
            error=msg,
            stderr_tail=stderr_tail,
            stderr_truncated=stderr_truncated,
            cleanup_failed=cleanup_failed,
            image_missing=last.image_missing,
            protocol_error=last.protocol_error,
            submission_id=submission_id,
        )

    schedule_reports: list[dict[str, Any]] = []
    all_passed = True
    any_fault_bypassed = False
    containers: list[str] = []
    impl_name = "CheckpointFanout"
    for item in outcomes:
        assert item.telemetry is not None
        impl_name = item.implementation
        all_passed = all_passed and item.passed
        any_fault_bypassed = any_fault_bypassed or item.fault_injection_bypassed
        containers.extend(item.containers)
        checks = dict(item.invariants) if item.invariants is not None else pr03_grader.invariants(item.telemetry)
        if not item.passed and all(checks.values()):
            checks["ExecutionIntegrity"] = False
        schedule_reports.append(
            {
                "schedule": item.telemetry.schedule_name,
                "passed": item.passed,
                "invariants": checks,
                "fault_injection_bypassed": item.fault_injection_bypassed,
                "telemetry": asdict(item.telemetry),
            }
        )

    ok = not cleanup_failed
    passed = all_passed and ok
    report: dict[str, Any] = {
        "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
        "scenario": "pr03",
        "kind": "fix",
        "implementation": impl_name,
        "fault_injection_bypassed": any_fault_bypassed,
        "schedules": schedule_reports,
        "containers": containers,
        "submission_sha256": submission_sha256,
        "image_digest": image_digest,
    }
    report["verdict_sha256"] = compute_verdict_sha256(
        scenario="pr03",
        submission_kind="fix",
        submission_sha256=submission_sha256,
        image=image,
        image_digest=image_digest,
        passed=passed,
        report_body=report,
    )
    err = f"Failed to confirm removal of container {group_name}." if cleanup_failed else None
    return SandboxGradeResult(
        scenario="pr03",
        submission_kind="fix",
        runtime=runtime_name,
        image=image,
        container_name=group_name,
        ok=ok,
        passed=passed,
        timed_out=False,
        exit_code=0,
        wall_time_ms=wall_ms,
        report=report,
        error=err,
        stderr_tail=stderr_tail,
        stderr_truncated=stderr_truncated,
        cleanup_failed=cleanup_failed,
        submission_id=submission_id,
    )


def grade_pr03_fix_isolated(
    *,
    submission_source: str,
    config: SandboxConfig | None = None,
) -> SandboxGradeResult:
    """Grade PR-03 Track A (`fanout.py`) strictly out-of-container across all 3 schedules."""
    cfg = config or SandboxConfig()
    _validate_sandbox_config(cfg)
    validated_source = _validate_submission_source(submission_source)
    image = resolve_effective_image(cfg)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    cancel_event = _active_cancel_event()
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")

    runtime_name, runtime_bin = detect_runtime(cfg.runtime)
    if cancel_event is not None and cancel_event.is_set():
        raise SandboxError("Sandbox execution cancelled due to server shutdown.")
    selinux = is_selinux_enforcing()
    submission_id = new_submission_id()
    group_name = f"proofrig-iso-pr03-{secrets.token_hex(6)}"
    image_digest, early_err = _resolve_pinned_image_or_error(
        scenario="pr03",
        submission_kind="fix",
        runtime_name=runtime_name,
        image=image,
        container_name=group_name,
        submission_id=submission_id,
    )
    if early_err is not None:
        return early_err

    t0 = time.perf_counter()
    deadline = time.monotonic() + cfg.timeout_sec
    submission_sha256 = hashlib.sha256(validated_source.encode("utf-8")).hexdigest()

    with oci_mount_tempdir(prefix="pr3-iso-", manage_cleanup=False) as tmp_root:
        tmp_root.chmod(0o755)
        try:
            origin_dir = _mkdir_chmod(tmp_root / "origin", 0o700)
            manifest = pr03_fabric.create_checkpoint_on_disk(
                origin_dir,
                checkpoint_id="ckpt-step-042000",
                num_chunks=pr03_grader.NUM_CHUNKS,
                chunk_size_bytes=pr03_grader.CHUNK_SIZE_BYTES,
                seed=4203,
            )
            work_dir = tmp_root / "w"
            stage_isolated_pr03_fix_bundle(work_dir, submission_source=validated_source)

            single_schedules = (
                ("p0", pr03_grader.make_visible_dev_schedule()),
                ("p1", pr03_grader.make_withheld_bandwidth_straggler_schedule()),
            )
            outcomes: list[_Pr03ScheduleOutcome] = []
            for tag, sched in single_schedules:
                outcome = _run_pr03_single_phase_isolated(
                    schedule=sched,
                    manifest=manifest,
                    origin_dir=origin_dir,
                    work_dir=work_dir,
                    tmp_root=tmp_root,
                    phase_tag=tag,
                    runtime_name=runtime_name,
                    runtime_bin=runtime_bin,
                    image=image,
                    cfg=cfg,
                    selinux_enforcing=selinux,
                    run_id=run_id,
                    deadline=deadline,
                    cancel_event=cancel_event,
                )
                outcomes.append(outcome)
                if (
                    outcome.timed_out
                    or outcome.cancelled
                    or outcome.error is not None
                    or outcome.image_missing
                    or outcome.protocol_error
                ):
                    break
            else:
                outcomes.append(
                    _run_pr03_crash_restart_isolated(
                        schedule=pr03_grader.make_withheld_crash_restart_schedule(),
                        manifest=manifest,
                        origin_dir=origin_dir,
                        work_dir=work_dir,
                        tmp_root=tmp_root,
                        runtime_name=runtime_name,
                        runtime_bin=runtime_bin,
                        image=image,
                        cfg=cfg,
                        selinux_enforcing=selinux,
                        run_id=run_id,
                        deadline=deadline,
                        cancel_event=cancel_event,
                    )
                )
        finally:
            _safe_rmtree(tmp_root, runtime_name=runtime_name, runtime_bin=runtime_bin)

    return _finalize_pr03_fix_result(
        outcomes=outcomes,
        runtime_name=runtime_name,
        image=image,
        image_digest=image_digest,
        submission_sha256=submission_sha256,
        group_name=group_name,
        submission_id=submission_id,
        wall_ms=round((time.perf_counter() - t0) * 1000.0, 1),
        timeout_sec=cfg.timeout_sec,
    )


class Pr03OutOfContainerFixVerifier:
    """PR-03 Track A implementation of `OutOfContainerFixProtocol`."""

    scenario: ScenarioId = "pr03"
    protocol_spec: FixProtocolSpec = OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr03"]

    def grade_fix(
        self,
        submission_source: str,
        *,
        config: SandboxConfig | None = None,
    ) -> SandboxGradeResult:
        return grade_pr03_fix_isolated(submission_source=submission_source, config=config)


def grade_submission_isolated(
    *,
    scenario: IsolatedScenarioId,
    submission_kind: SubmissionKind,
    submission_source: str,
    config: SandboxConfig | None = None,
) -> SandboxGradeResult:
    """Top-level out-of-container grading dispatcher for Track B and Track A across installed scenarios."""
    cfg = config or SandboxConfig()
    if scenario not in _SUPPORTED_SCENARIOS:
        _discover_private_verifiers()
        if scenario not in _PRIVATE_SCENARIO_PROVIDERS:
            raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
    if submission_kind == "spec":
        return grade_spec_isolated(
            scenario=scenario,
            submission_source=submission_source,
            config=cfg,
        )
    if submission_kind == "fix":
        _validate_sandbox_config(cfg, allow_seed_salt=True)
        validated_salt, derived_seed_config = _resolve_isolated_seed_config(scenario, "fix", cfg.seed_salt)
        if scenario == "pr01":
            return Pr01OutOfContainerFixVerifier().grade_fix(submission_source, config=cfg)
        if scenario == "pr02":
            return Pr02OutOfContainerFixVerifier().grade_fix(submission_source, config=cfg)
        if scenario == "pr03":
            return Pr03OutOfContainerFixVerifier().grade_fix(submission_source, config=cfg)
        provider = _PRIVATE_SCENARIO_PROVIDERS.get(scenario)
        if provider is not None:
            if validated_salt is not None:
                return provider.grade_fix(submission_source, cfg, seed_config=derived_seed_config)
            return provider.grade_fix(submission_source, cfg)
    raise SandboxValidationError(f"Unknown submission_kind: {submission_kind!r}")


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"Duplicate JSON object key in --mapping-json: {key!r}")
        obj[key] = value
    return obj


def _parse_relay_mappings_json(raw: str) -> list[tuple[Path, str, int, str | None]]:
    try:
        parsed = json.loads(raw, object_pairs_hook=_reject_duplicate_json_keys)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid --mapping-json payload: {exc.msg}") from exc
    if not isinstance(parsed, list) or not parsed:
        raise ValueError("Invalid --mapping-json payload: expected non-empty JSON list.")
    expected_keys = frozenset({"sock", "host", "port", "allow_path"})
    result: list[tuple[Path, str, int, str | None]] = []
    for item in parsed:
        if not isinstance(item, dict) or frozenset(item.keys()) != expected_keys:
            raise ValueError(f"Invalid --mapping-json entry: {item!r}")
        sock_raw = item["sock"]
        host = item["host"]
        port = item["port"]
        allow_path = item["allow_path"]
        if not isinstance(sock_raw, str) or not sock_raw:
            raise ValueError(f"Invalid --mapping-json sock: {sock_raw!r}")
        sock_path = validate_uds_path(sock_raw)
        if not isinstance(host, str) or not host:
            raise ValueError(f"Invalid --mapping-json host: {host!r}")
        if not isinstance(port, int) or isinstance(port, bool) or not (1 <= port <= 65535):
            raise ValueError(f"Invalid --mapping-json port: {port!r}")
        if allow_path is not None and (not isinstance(allow_path, str) or not allow_path.startswith("/")):
            raise ValueError(f"Invalid --mapping-json allow_path: {allow_path!r}")
        result.append((sock_path, host, port, allow_path))
    return result


def _serve_uds_relay_cli(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 -m engine.sandbox.isolated_verifier")
    parser.add_argument("--serve-uds-relay", action="store_true", required=True)
    parser.add_argument("--mapping-json", required=True)
    parser.add_argument("--ready-file", type=Path, required=True)
    args = parser.parse_args(argv)

    parsed_mappings = _parse_relay_mappings_json(args.mapping_json)
    stop_event = threading.Event()

    def _handle_stop(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    relays: list[UdsToTcpRelay] = []
    try:
        for sock_path, host, port, allow_path in parsed_mappings:
            relays.append(UdsToTcpRelay(sock_path, host, port, http_allow_path=allow_path).start())
        args.ready_file.parent.mkdir(parents=True, exist_ok=True)
        tmp_ready = args.ready_file.with_suffix(".tmp")
        tmp_ready.write_text("ready\n", encoding="utf-8")
        tmp_ready.replace(args.ready_file)
        while not stop_event.is_set():
            stop_event.wait(timeout=0.5)
    finally:
        for relay in relays:
            relay.close()
    return 0


@contextlib.contextmanager
def _managed_uds_relays_in_tempdir(
    *,
    endpoints: Sequence[tuple[str, str, int, str | None]],
    ctl_dir: Path,
    selinux_enforcing: bool,
    startup_timeout_sec: float = 10.0,
) -> Generator[Path]:
    """Allocate a short `sun_path`-safe socket directory and serve host UDS relays inside it."""
    sock_names = tuple(name for name, _host, _port, _allow in endpoints)
    with short_uds_tempdir(prefix="pf-u-", sock_names=sock_names) as sock_dir:
        sock_dir.chmod(0o755)
        mappings = tuple((sock_dir / name, host, port, allow) for name, host, port, allow in endpoints)
        with _managed_uds_relays(
            mappings=mappings,
            ctl_dir=ctl_dir,
            selinux_enforcing=selinux_enforcing,
            startup_timeout_sec=startup_timeout_sec,
        ):
            yield sock_dir


__all__ = [
    "ISOLATION_MODE_OUT_OF_CONTAINER",
    "OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS",
    "PR02_ERROR_PREFIX",
    "PR02_GUEST_PROTOCOL",
    "PR03_ERROR_PREFIX",
    "PR03_GUEST_PROTOCOL",
    "PROVENANCE_VERSION",
    "SPEC_ERROR_PREFIX",
    "SPEC_GUEST_PROTOCOL",
    "FixProtocolSpec",
    "GuestProtocolError",
    "OutOfContainerFixProtocol",
    "Pr01OutOfContainerFixVerifier",
    "Pr02OutOfContainerFixVerifier",
    "Pr03OutOfContainerFixVerifier",
    "PrivateIsolatedScenarioProvider",
    "SpecObservation",
    "UdsToTcpRelay",
    "build_isolated_pr01_container_args",
    "build_isolated_pr02_container_args",
    "build_isolated_pr03_container_args",
    "build_isolated_spec_container_args",
    "build_shuffled_spec_batch",
    "collect_spec_observations",
    "compute_verdict_sha256",
    "grade_pr01_fix_isolated",
    "grade_pr02_fix_isolated",
    "grade_pr03_fix_isolated",
    "grade_spec_isolated",
    "grade_submission_isolated",
    "parse_guest_spec_verdicts",
    "register_private_isolated_scenario",
    "sanitize_telemetry_dict",
    "score_spec_verdicts",
    "stage_isolated_pr01_fix_bundle",
    "stage_isolated_pr02_fix_bundle",
    "stage_isolated_pr03_fix_bundle",
    "stage_isolated_spec_bundle",
    "verify_verdict_seal",
]


if __name__ == "__main__":
    raise SystemExit(_serve_uds_relay_cli())
