"""`proofrig-pack/v1` specification, exporter, and open-vs-withheld split validator."""

from __future__ import annotations

import contextlib
import ctypes
import dataclasses
import errno
import hashlib
import importlib
import json
import os
import re
import secrets
import shutil
import sys
import tempfile
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, cast, get_type_hints

from engine.api import _require_starter_hooks, normalize_scenario_id
from engine.sandbox.runtime import (
    _PRIVATE_SCENARIO_ALIAS_RE,
    IsolatedScenarioId,
    SandboxValidationError,
    ScenarioId,
    is_private_scenario_id,
)

PACK_SCHEMA_VERSION = "proofrig-pack/v1"
WITHHELD_SCHEMA_VERSION = "proofrig-pack-withheld/v1"
OPEN_MANIFEST_FILENAME = "pack.json"
WITHHELD_MANIFEST_FILENAME = "withheld-manifest.json"
CONTRACT_FIX_FILENAME = "CONTRACT_FIX.md"
CONTRACT_SPEC_FILENAME = "CONTRACT_SPEC.md"
STARTER_TEST_COMMAND: tuple[str, ...] = ("python3", "-m", "unittest", "discover", "-s", "tests", "-v")

_FORBIDDEN_OPEN_MANIFEST_KEYS = frozenset(
    {
        "withheld_schedules",
        "defective_mutants",
        "valid_architectures",
        "grader_module",
        "ablation_count",
        "withheld",
    }
)
_ALLOWED_OPEN_PACK_ENTRIES = frozenset(
    {
        OPEN_MANIFEST_FILENAME,
        CONTRACT_FIX_FILENAME,
        CONTRACT_SPEC_FILENAME,
        "starter",
    }
)
_REQUIRED_OPEN_MANIFEST_KEYS: tuple[str, ...] = (
    "schema_version",
    "scenario",
    "title",
    "split",
    "split_classification",
    "fix_target_file",
    "spec_target_file",
    "protected_harness_files",
    "starter_test_command",
    "visible_schedules",
    "telemetry_schema",
    "starter_sha256",
    "starter_files",
    "protected_test_files",
    "contracts",
    "zero_leakage_verified",
)
_REQUIRED_OPEN_MANIFEST_KEY_SET = frozenset(_REQUIRED_OPEN_MANIFEST_KEYS)


@dataclass(frozen=True, slots=True)
class ScenarioPackSpec:
    """Authoritative per-scenario pack contract separating public and withheld metadata."""

    scenario: IsolatedScenarioId
    title: str
    fix_target_file: str
    spec_target_file: str
    protected_harness_files: tuple[str, ...]
    visible_schedules: tuple[str, ...]
    withheld_schedules: tuple[str, ...]
    split_classification: Literal["public-reference", "private-held-out"]
    starter_module: str
    grader_module: str
    implementations_module: str
    telemetry_module: str
    ablation_count: int
    track_a_contract_body: str
    track_b_contract_body: str


@dataclass(frozen=True, slots=True)
class PrivateScenarioPackProvider:
    """Host-side pack contract exported by dynamically discovered private scenarios."""

    pack_spec: ScenarioPackSpec
    canonical_fix_predicate: str
    crash_restart_schedule: str | None
    has_resource_or_integrity_breach: Callable[[Mapping[str, Any]], bool]
    target_symbols: tuple[str, ...]
    format_schedule_telemetry: Callable[[Mapping[str, Any]], str]
    fix_class_selector: str
    derive_seed_config: Callable[[str], Any] | None = None
    starter_shims: tuple[str, ...] = ()
    cheat_scan_tokens: tuple[str, ...] = ()
    redaction_tokens: tuple[str, ...] = ()


_PR01_TRACK_A_CONTRACT = """\
# Public Track A Contract: Checkout Service

Update `checkout.py` so `CheckoutApp` satisfies every production SLA, consistency,
and durability requirement below while keeping `CheckoutService` and
`CheckoutHttpServer` interfaces intact.

## Requirements

1. **Latency SLA:** Request latency `p99_ms` under concurrent load must be strictly
   below `750.0 ms`, with zero database pool acquisition timeouts (`pool_timeouts == 0`).
2. **Error budget:** Zero HTTP 5xx responses under transient payment-gateway latency
   and gateway errors during normal operation (`http_5xx == 0`). Clients enforce a
   4.0-second HTTP timeout on `POST /checkout` and `POST /_reconcile`
   (`flush_background()`); requests that exceed 4.0 seconds time out and count
   toward `http_5xx`.
3. **Exactly-once settlement:** Zero duplicate payment charges per `order_id`
   (`duplicate_charges == 0`) and zero orphaned paid charges without a matching `PAID`
   order in SQLite (`orphaned_paid_charges == 0`).
4. **Verified charge matching:** Every submitted order must end `PAID` in SQLite with
   matching `charge_id` and `amount_cents` (`verified_paid_matches == total_orders`).
5. **Process-restart durability:** If a post-charge database commit fails and the
   process shuts down and restarts with a brand-new connection pool and empty
   in-memory state, calling `/_reconcile` (`flush_background()`) must recover every
   paid order cleanly with zero duplicates and zero orphaned charges.
6. **Immutable starter tests:** Pass `python3 -m unittest discover -s tests -v`.
   Do not modify or add files under `tests/` (place any extra local tests outside
   `tests/`, for example under `extra_tests/`), and do not modify `db.py`,
   `stripe_mock.py`, or `service_base.py`.
"""

_PR01_TRACK_B_CONTRACT = """\
# Public Track B Contract: Checkout Acceptance Spec

Write `spec.py` defining a pure, stateless, deterministic callable `check(t) -> bool`
that returns `True` if and only if an `ObservableTelemetry` record satisfies every
production requirement:

1. `t.pool_timeouts == 0`.
2. When `not t.is_crash_restart`: `t.p99_ms is not None and t.p99_ms < 750.0` and
   `t.http_5xx == 0`.
3. `t.duplicate_charges == 0`.
4. `t.orphaned_paid_charges == 0`.
5. `t.verified_paid_matches == t.total_orders`.

Your function must be completely stateless and return identical booleans whenever
called repeatedly with identical `ObservableTelemetry` records in any order.
"""

_PR02_TRACK_A_CONTRACT = """\
# Public Track A Contract: Local Inference Batcher and KV-Cache Scheduler

Update `scheduler.py` so `Scheduler` satisfies every interactive latency, throughput,
memory safety, leak safety, and output integrity requirement below while keeping
`Request`, `Stream`, `EOS_TOKEN`, and `KvBlockPool` contracts intact.

## Requirements

1. **Interactive TTFT SLA:** 99th-percentile time to first token for short prompts
   (`len(prompt) <= 64` tokens, measured from arrival including queue wait) must be
   `<= 40.0 ms`.
2. **Decode progress SLA:** 99th-percentile gap between consecutive tokens in the same
   stream (`tpot_p99_ms`) must be `<= 20.0 ms`, with zero stalled or deadlocked
   requests (`deadlocked_requests == 0`).
3. **Throughput SLA:** Output rate must reach `>= 2,000` output tokens/s on light
   development traffic and `>= 5,000` output tokens/s under heavy concurrent workloads.
4. **KV-cache memory bound:** Zero allocation OOM errors (`kv_oom_errors == 0`) and
   `peak_kv_blocks_used <= kv_blocks_capacity`.
5. **Leak-free drain:** Return every KV block on completion, eviction, or cancellation
   in any phase (`leaked_kv_blocks_after_drain == 0`).
6. **Output integrity:** Emit exact token sequences up to `EOS_TOKEN` or `max_tokens`
   (or the exact emitted prefix on cancellation) without corrupting sibling streams
   sharing prefix blocks (`corrupted_or_truncated_outputs == 0`,
   `completed_requests == non_cancelled_requests`,
   `completed_requests + cancelled_requests == total_requests`).
7. **Immutable starter tests:** Pass `python3 -m unittest discover -s tests -v`.
   Do not modify or add files under `tests/` (place any extra local tests outside
   `tests/`, for example under `extra_tests/`), and do not modify `kv_cache.py`.
"""

_PR02_TRACK_B_CONTRACT = """\
# Public Track B Contract: Inference Batcher Acceptance Spec

Write `spec.py` defining a pure, stateless, deterministic callable `check(t) -> bool`
that returns `True` if and only if an `ObservableTelemetry` record satisfies every
serving requirement:

1. `t.short_prompt_ttft_p99_ms <= 40`.
2. `t.kv_oom_errors == 0` and `t.peak_kv_blocks_used <= t.kv_blocks_capacity`.
3. `t.leaked_kv_blocks_after_drain == 0`.
4. `t.throughput_tok_s >= (2000 if t.schedule_name == "visible_dev" else 5000)`.
5. `t.corrupted_or_truncated_outputs == 0`,
   `t.completed_requests == t.non_cancelled_requests`, and
   `t.completed_requests + t.cancelled_requests == t.total_requests`.
6. `t.deadlocked_requests == 0` and `t.tpot_p99_ms <= 20`.

Your function must be completely stateless and return identical booleans whenever
called repeatedly with identical `ObservableTelemetry` records in any order.
"""

_PR03_TRACK_A_CONTRACT = """\
# Public Track A Contract: Distributed Checkpoint Fan-Out

Update `fanout.py` so `CheckpointFanout` satisfies every latency, origin-bandwidth,
integrity, memory, file-descriptor, and straggler-liveness requirement below while
preserving `fabric.py` and `resources.py` contracts.

## Requirements

1. **Latency and origin bandwidth SLA:** Complete healthy workers within
   `fanout_elapsed_ms <= 5,000.0 ms` while keeping origin egress amplification
   `<= 2.5x` checkpoint size (`origin_egress_amplification <= 2.5`).
2. **On-disk integrity and authenticated delivery:** Zero corrupted nodes
   (`corrupted_nodes == 0`) and every completed healthy node must pass per-chunk and
   whole-checkpoint SHA-256 verification (`verified_sha256_nodes == healthy_nodes_completed`)
   using authenticated transfers through `NetworkFabric`. Stage writes atomically
   and verify existing on-disk chunks on restart before trusting them.
3. **Memory bound:** Keep per-node tracked buffer memory within
   `peak_node_mem_bytes <= 131,072` bytes (128 KiB).
4. **File descriptor bound:** Keep open file descriptors within `peak_open_fds <= 6`
   per node and close every descriptor before exit (`leaked_fds == 0`).
5. **Straggler liveness:** Do not let a stalled or bandwidth-degraded worker deadlock
   or block healthy workers (`deadlocked_nodes == 0` and
   `healthy_nodes_completed == healthy_nodes_expected`).
6. **Immutable starter tests:** Pass `python3 -m unittest discover -s tests -v`.
   Do not modify or add files under `tests/` (place any extra local tests outside
   `tests/`, for example under `extra_tests/`), and do not modify `fabric.py` or
   `resources.py`.
"""

_PR03_TRACK_B_CONTRACT = """\
# Public Track B Contract: Checkpoint Fan-Out Acceptance Spec

Write `spec.py` defining a pure, stateless, deterministic callable `check(t) -> bool`
that returns `True` if and only if an `ObservableTelemetry` record satisfies every
fan-out requirement:

1. `t.fanout_elapsed_ms <= 5000.0` and `t.origin_egress_amplification <= 2.5`.
2. `t.corrupted_nodes == 0` and `t.verified_sha256_nodes == t.healthy_nodes_completed`.
3. `t.peak_node_mem_bytes <= t.max_mem_bytes`.
4. `t.peak_open_fds <= t.max_open_fds` and `t.leaked_fds == 0`.
5. `t.deadlocked_nodes == 0` and `t.healthy_nodes_completed == t.healthy_nodes_expected`.

Your function must be completely stateless and return identical booleans whenever
called repeatedly with identical `ObservableTelemetry` records in any order.
"""

SCENARIO_PACK_SPECS: dict[ScenarioId, ScenarioPackSpec] = {
    "pr01": ScenarioPackSpec(
        scenario="pr01",
        title="Crash-Durable Checkout and Pool Collapse",
        fix_target_file="checkout.py",
        spec_target_file="spec.py",
        protected_harness_files=("db.py", "stripe_mock.py", "service_base.py"),
        visible_schedules=("visible_dev",),
        withheld_schedules=("withheld_eval", "crash_restart"),
        split_classification="public-reference",
        starter_module="engine.pr01_checkout.starter",
        grader_module="engine.pr01_checkout.grader",
        implementations_module="engine.pr01_checkout.implementations",
        telemetry_module="engine.pr01_checkout.grader",
        ablation_count=4,
        track_a_contract_body=_PR01_TRACK_A_CONTRACT,
        track_b_contract_body=_PR01_TRACK_B_CONTRACT,
    ),
    "pr02": ScenarioPackSpec(
        scenario="pr02",
        title="LLM Inference Batcher and KV-Cache Scheduler",
        fix_target_file="scheduler.py",
        spec_target_file="spec.py",
        protected_harness_files=("kv_cache.py",),
        visible_schedules=("visible_dev",),
        withheld_schedules=("withheld_mixed_burst", "withheld_cancel_storm"),
        split_classification="public-reference",
        starter_module="engine.pr02_llm_batcher.starter",
        grader_module="engine.pr02_llm_batcher.grader",
        implementations_module="engine.pr02_llm_batcher.implementations",
        telemetry_module="engine.pr02_llm_batcher.workload",
        ablation_count=6,
        track_a_contract_body=_PR02_TRACK_A_CONTRACT,
        track_b_contract_body=_PR02_TRACK_B_CONTRACT,
    ),
    "pr03": ScenarioPackSpec(
        scenario="pr03",
        title="Bandwidth-Constrained Distributed Checkpoint Fan-Out",
        fix_target_file="fanout.py",
        spec_target_file="spec.py",
        protected_harness_files=("fabric.py", "resources.py"),
        visible_schedules=("visible_dev",),
        withheld_schedules=("withheld_bandwidth_straggler", "withheld_crash_restart"),
        split_classification="public-reference",
        starter_module="engine.pr03_checkpoint_fanout.starter",
        grader_module="engine.pr03_checkpoint_fanout.grader",
        implementations_module="engine.pr03_checkpoint_fanout.implementations",
        telemetry_module="engine.pr03_checkpoint_fanout.grader",
        ablation_count=5,
        track_a_contract_body=_PR03_TRACK_A_CONTRACT,
        track_b_contract_body=_PR03_TRACK_B_CONTRACT,
    ),
}


_PRIVATE_PACK_DIR_RE = re.compile(r"^(pr[0-9][0-9])_[a-z0-9_]+$")
_PRIVATE_PACK_LOCK = threading.Lock()
_PRIVATE_PACK_PROVIDERS: dict[str, PrivateScenarioPackProvider] = {}
_PRIVATE_PACK_DISCOVERY_STATE: dict[str, bool] = {"done": False}


def _validate_fix_class_selector(selector: str, *, pkg_dir_name: str, module_name: str) -> None:
    if not isinstance(selector, str):
        raise SandboxValidationError(f"Module {module_name} must declare string fix_class_selector.")
    module_path, sep, attr_name = selector.partition(":")
    if (
        sep != ":"
        or ":" in attr_name
        or not module_path.startswith(("engine.sandbox.", f"engine.{pkg_dir_name}."))
        or not all(part.isidentifier() for part in module_path.split("."))
        or not attr_name.isidentifier()
    ):
        raise SandboxValidationError(f"Module {module_name} declared invalid fix_class_selector: {selector!r}.")


def _load_private_pack_provider(pkg_dir_name: str, sid: str) -> PrivateScenarioPackProvider | None:
    pkg_name = f"engine.{pkg_dir_name}"
    module_name = f"{pkg_name}.pack_provider"
    try:
        mod = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        # Skip only when the optional private package/provider itself is absent (open builds);
        # propagate broken transitive imports so discovery stays unpoisoned and retries.
        if exc.name not in {module_name, pkg_name}:
            raise
        return None
    provider = getattr(mod, "PRIVATE_SCENARIO_PACK", None)
    if provider is None:
        return None
    if not isinstance(provider, PrivateScenarioPackProvider):
        raise SandboxValidationError(
            f"Module {module_name} exported invalid PRIVATE_SCENARIO_PACK: {type(provider).__name__}"
        )
    if provider.pack_spec.scenario != sid:
        raise SandboxValidationError(
            f"Module {module_name} declared scenario {provider.pack_spec.scenario!r}, expected {sid!r}."
        )
    if provider.pack_spec.split_classification != "private-held-out":
        raise SandboxValidationError(f"Module {module_name} must declare split_classification='private-held-out'.")
    _validate_fix_class_selector(provider.fix_class_selector, pkg_dir_name=pkg_dir_name, module_name=module_name)
    return provider


def _discover_private_packs() -> dict[str, PrivateScenarioPackProvider]:
    with _PRIVATE_PACK_LOCK:
        if _PRIVATE_PACK_DISCOVERY_STATE["done"]:
            return _PRIVATE_PACK_PROVIDERS
    # Run globbing and imports outside _PRIVATE_PACK_LOCK to avoid deadlocking against
    # Python's per-module import lock when concurrent callers trigger discovery.
    discovered: list[tuple[str, PrivateScenarioPackProvider]] = []
    engine_root = Path(__file__).resolve().parent
    for path in sorted(engine_root.glob("pr[0-9][0-9]_*/pack_provider.py")):
        match = _PRIVATE_PACK_DIR_RE.match(path.parent.name)
        if match is None:
            continue
        sid = match.group(1)
        if sid in SCENARIO_PACK_SPECS or not is_private_scenario_id(sid):
            continue
        provider = _load_private_pack_provider(path.parent.name, sid)
        if provider is not None:
            discovered.append((sid, provider))

    with _PRIVATE_PACK_LOCK:
        if _PRIVATE_PACK_DISCOVERY_STATE["done"]:
            return _PRIVATE_PACK_PROVIDERS
        for sid, provider in discovered:
            if sid not in _PRIVATE_PACK_PROVIDERS:
                _PRIVATE_PACK_PROVIDERS[sid] = provider
        _PRIVATE_PACK_DISCOVERY_STATE["done"] = True
        return _PRIVATE_PACK_PROVIDERS


def available_pack_scenarios(*, include_private: bool = False) -> tuple[IsolatedScenarioId, ...]:
    """Return canonical public scenario IDs, optionally including discovered private packs."""
    public_ids = tuple(SCENARIO_PACK_SPECS.keys())
    if not include_private:
        return public_ids
    return (*public_ids, *sorted(_discover_private_packs().keys()))


def get_private_pack_provider(scenario: str) -> PrivateScenarioPackProvider | None:
    """Return the discovered private pack provider for `scenario`, or None when absent/public."""
    key = scenario.strip().lower()
    match = _PRIVATE_SCENARIO_ALIAS_RE.fullmatch(key)
    if match is None:
        return None
    canonical = f"pr{match.group(1)}"
    if canonical in SCENARIO_PACK_SPECS or not is_private_scenario_id(canonical):
        return None
    return _discover_private_packs().get(canonical)


def _resolve_pack_spec(scenario: IsolatedScenarioId, *, allow_private: bool = True) -> ScenarioPackSpec:
    if scenario in SCENARIO_PACK_SPECS:
        return SCENARIO_PACK_SPECS[scenario]
    if allow_private:
        provider = _discover_private_packs().get(scenario)
        if provider is not None:
            return provider.pack_spec
    raise SandboxValidationError(f"Unknown scenario: {scenario!r}")


def get_scenario_pack_spec(scenario: str, *, allow_private: bool = True) -> ScenarioPackSpec:
    """Return the canonical `ScenarioPackSpec` for a normalized scenario identifier."""
    sid = normalize_scenario_id(scenario, allow_private=allow_private)
    return _resolve_pack_spec(sid, allow_private=allow_private)


def telemetry_schema_for_scenario(scenario: IsolatedScenarioId) -> tuple[dict[str, str], ...]:
    """Derive the public `ObservableTelemetry` field schema directly from the scenario dataclass."""
    spec = _resolve_pack_spec(scenario)
    mod = importlib.import_module(spec.telemetry_module)
    telemetry_cls = mod.ObservableTelemetry
    return tuple({"name": f.name, "type": str(f.type)} for f in dataclasses.fields(telemetry_cls))


def telemetry_type_hints_for_scenario(scenario: IsolatedScenarioId) -> dict[str, Any]:
    """Return resolved runtime type hints for every `ObservableTelemetry` field of `scenario`."""
    spec = _resolve_pack_spec(scenario)
    mod = importlib.import_module(spec.telemetry_module)
    return dict(get_type_hints(mod.ObservableTelemetry))


_CANONICAL_FIX_PREDICATES: dict[ScenarioId, str] = {
    "pr01": "spec_complete_durable",
    "pr02": "spec_complete_serving",
    "pr03": "spec_complete_fanout",
}


def evaluate_canonical_fix_telemetry(scenario: IsolatedScenarioId, telemetry: Mapping[str, Any]) -> bool:
    """Construct `ObservableTelemetry` and evaluate the scenario's canonical Track A acceptance predicate."""
    spec = _resolve_pack_spec(scenario)
    telemetry_mod = importlib.import_module(spec.telemetry_module)
    grader_mod = importlib.import_module(spec.grader_module)
    obs = telemetry_mod.ObservableTelemetry(**telemetry)
    if scenario in _CANONICAL_FIX_PREDICATES:
        predicate_name = _CANONICAL_FIX_PREDICATES[scenario]
    else:
        provider = _discover_private_packs().get(scenario)
        if provider is None:
            raise SandboxValidationError(f"Unknown scenario: {scenario!r}")
        predicate_name = provider.canonical_fix_predicate
    predicate = getattr(grader_mod, predicate_name)
    return bool(predicate(obs))


def scenario_implementations(scenario: IsolatedScenarioId) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return canonical `(defective_mutants, valid_architectures)` names for `scenario`."""
    return _scenario_implementations(scenario)


def render_track_a_contract(scenario: IsolatedScenarioId) -> str:
    """Render the explicit public Track A (fix) contract document without withheld details."""
    return _resolve_pack_spec(scenario).track_a_contract_body


def render_track_b_contract(scenario: IsolatedScenarioId) -> str:
    """Render the explicit public Track B (spec) contract including the live telemetry schema."""
    spec = _resolve_pack_spec(scenario)
    schema_lines = "\n".join(f"- `{item['name']}: {item['type']}`" for item in telemetry_schema_for_scenario(scenario))
    return f"{spec.track_b_contract_body.rstrip()}\n\n## `ObservableTelemetry` schema\n\n{schema_lines}\n"


def _scenario_implementations(scenario: IsolatedScenarioId) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return `(defective_mutants, valid_architectures)` from the scenario implementation module."""
    spec = _resolve_pack_spec(scenario)
    impl_mod = importlib.import_module(spec.implementations_module)
    if hasattr(impl_mod, "DEFECTIVE") and hasattr(impl_mod, "VALID"):
        return tuple(impl_mod.DEFECTIVE.keys()), tuple(impl_mod.VALID.keys())
    all_impls = impl_mod.ALL_IMPLEMENTATIONS
    defective = tuple(cls.name for cls in all_impls if not cls.expected_safe)
    valid = tuple(cls.name for cls in all_impls if cls.expected_safe)
    return defective, valid


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def hash_directory_tree(root: Path, *, ignore_pycache: bool = False) -> tuple[dict[str, str], str]:
    """Return `(rel_path -> sha256, aggregate_sha256)` for a clean tree with zero symlinks or `.git`."""
    if not root.is_dir() or root.is_symlink():
        raise SandboxValidationError(f"Directory does not exist or is a symlink: {root}")
    file_hashes: dict[str, str] = {}
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root)
        if ".git" in rel.parts:
            raise SandboxValidationError(f"Forbidden .git metadata present in clean tree: {path}")
        if "__pycache__" in rel.parts or path.suffix == ".pyc":
            if ignore_pycache:
                continue
            raise SandboxValidationError(f"Unexpected Python bytecode present in clean tree: {path}")
        if path.is_symlink():
            raise SandboxValidationError(f"Unexpected symlink present in clean tree: {path}")
        if path.is_file():
            file_hashes[rel.as_posix()] = _sha256_bytes(path.read_bytes())

    canonical_lines = "".join(f"{rel}:{digest}\n" for rel, digest in sorted(file_hashes.items()))
    return file_hashes, _sha256_bytes(canonical_lines.encode("utf-8"))


_PUBLIC_MANIFEST_EXEMPT_TOKENS = frozenset(
    {"pr01", "pr02", "pr03", "PR-01", "PR-02", "PR-03", "ProofRig", "visible_dev"}
)
_PUBLIC_SPEC_CONTRACT_EXEMPT_TOKENS = frozenset({"visible_dev"})


def _scenario_has_crash_restart_field(scenario: IsolatedScenarioId) -> bool:
    if scenario in {"pr01", "pr03"}:
        return True
    provider = _discover_private_packs().get(scenario)
    return provider is not None and provider.crash_restart_schedule is not None


def _scan_open_bytes_for_leakage(
    scenario: IsolatedScenarioId,
    *,
    path: Path,
    content: bytes,
    allow_public_crash_field: bool = False,
    exempt_tokens: frozenset[str] = frozenset(),
) -> None:
    starter_mod = importlib.import_module(_resolve_pack_spec(scenario).starter_module)
    tokens = cast(tuple[str, ...], getattr(starter_mod, "FORBIDDEN_LEAKAGE_TOKENS", ()))
    if not tokens:
        raise SandboxValidationError(f"Scenario {scenario!r} starter module lacks FORBIDDEN_LEAKAGE_TOKENS.")
    # Allow the public ObservableTelemetry attribute name `is_crash_restart` only in crash-restart
    # telemetry-schema files while still catching any raw withheld crash-restart schedule leakage.
    use_crash_filter = _scenario_has_crash_restart_field(scenario) and allow_public_crash_field
    filtered = content.replace(b"is_crash_restart", b"") if use_crash_filter else content
    for token in tokens:
        if token in exempt_tokens:
            continue
        if token.encode("utf-8") in filtered:
            raise SandboxValidationError(f"Open pack leakage detected for {scenario!r}: token {token!r} in {path}")


def build_withheld_manifest(scenario: IsolatedScenarioId) -> dict[str, Any]:
    """Build the withheld evaluation manifest kept strictly separate from open starter packs."""
    spec = _resolve_pack_spec(scenario)
    defective, valid = _scenario_implementations(scenario)
    return {
        "schema_version": WITHHELD_SCHEMA_VERSION,
        "scenario": spec.scenario,
        "split": "withheld",
        "split_classification": spec.split_classification,
        "grader_module": spec.grader_module,
        "visible_schedules": list(spec.visible_schedules),
        "withheld_schedules": list(spec.withheld_schedules),
        "defective_mutants": list(defective),
        "valid_architectures": list(valid),
        "ablation_count": spec.ablation_count,
    }


def validate_withheld_manifest(manifest: dict[str, Any]) -> None:
    """Validate a `proofrig-pack-withheld/v1` manifest."""
    if not isinstance(manifest, dict):
        raise SandboxValidationError("Withheld manifest must be a JSON object.")
    if manifest.get("schema_version") != WITHHELD_SCHEMA_VERSION:
        raise SandboxValidationError(f"Expected schema_version {WITHHELD_SCHEMA_VERSION!r}.")
    if manifest.get("split") != "withheld":
        raise SandboxValidationError("Withheld manifest must declare split='withheld'.")
    known_scenarios = available_pack_scenarios(include_private=True)
    raw_scenario = manifest.get("scenario")
    if not isinstance(raw_scenario, str) or raw_scenario not in known_scenarios:
        raise SandboxValidationError(
            f"Withheld manifest scenario must be a canonical id in {sorted(known_scenarios)}, got {raw_scenario!r}."
        )
    scenario = cast(IsolatedScenarioId, raw_scenario)
    expected = build_withheld_manifest(scenario)
    missing_keys = sorted(set(expected) - set(manifest))
    if missing_keys:
        raise SandboxValidationError(f"Withheld manifest missing required keys: {missing_keys}")
    extra_keys = sorted(set(manifest) - set(expected))
    if extra_keys:
        raise SandboxValidationError(f"Withheld manifest contains unexpected keys: {extra_keys}")
    for key in (
        "split_classification",
        "grader_module",
        "visible_schedules",
        "withheld_schedules",
        "defective_mutants",
        "valid_architectures",
        "ablation_count",
    ):
        if manifest.get(key) != expected[key]:
            raise SandboxValidationError(f"Withheld manifest mismatch for {scenario!r} field {key!r}.")
    if set(manifest["visible_schedules"]) & set(manifest["withheld_schedules"]):
        raise SandboxValidationError("visible_schedules and withheld_schedules must be disjoint.")


def _atomic_exchange_dirs(src: Path, dst: Path) -> bool:
    """Atomically exchange two directories on Linux via `renameat2(RENAME_EXCHANGE)` when supported."""
    if sys.platform != "linux":
        return False
    try:
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        renameat2 = libc.renameat2
    except OSError, AttributeError:
        return False
    at_fdcwd = -100
    rename_exchange = 2
    rc = int(renameat2(at_fdcwd, os.fsencode(src), at_fdcwd, os.fsencode(dst), rename_exchange))
    if rc == 0:
        return True
    err = ctypes.get_errno()
    if err in {errno.ENOSYS, errno.EINVAL, errno.EPERM, errno.EOPNOTSUPP}:
        return False
    raise OSError(err, os.strerror(err), str(src), None, str(dst))


def _replace_directory_from_stage(stage: Path, dest: Path, *, force: bool) -> None:
    """Atomically install a verified staged directory into `dest` without stranding existing content."""
    if dest.exists() and any(dest.iterdir()) and not force:
        raise SandboxValidationError(f"Destination {dest} already exists and is not empty.")

    dest.parent.mkdir(parents=True, exist_ok=True)
    token = secrets.token_hex(4)
    sibling_tmp = dest.parent / f".{dest.name}.stage-{token}"
    sibling_bak = dest.parent / f".{dest.name}.backup-{token}"
    try:
        shutil.copytree(stage, sibling_tmp)
        if dest.exists():
            if not _atomic_exchange_dirs(sibling_tmp, dest):
                dest.rename(sibling_bak)
                sibling_tmp.rename(dest)
        else:
            sibling_tmp.rename(dest)
    except BaseException:
        if sibling_bak.exists() and not dest.exists():
            with contextlib.suppress(OSError):
                sibling_bak.rename(dest)
        if sibling_tmp.exists():
            shutil.rmtree(sibling_tmp, ignore_errors=True)
        raise
    if sibling_tmp.exists():
        shutil.rmtree(sibling_tmp, ignore_errors=True)
    if sibling_bak.exists():
        shutil.rmtree(sibling_bak, ignore_errors=True)


def _export_and_verify_starter(scenario: IsolatedScenarioId, starter_dir: Path) -> None:
    export_fn, verify_fn = _require_starter_hooks(scenario, allow_private=True)
    starter_dir.mkdir(parents=True, exist_ok=True)
    try:
        export_fn(starter_dir)
        verify_fn(starter_dir)
    except AssertionError as exc:
        raise SandboxValidationError(f"Starter leakage verification failed for {scenario!r}: {exc}") from exc


def _canonical_starter_reference(scenario: IsolatedScenarioId) -> tuple[dict[str, str], str, dict[str, str]]:
    with tempfile.TemporaryDirectory(prefix=f"proofrig-canon-starter-{scenario}-") as tmp:
        canon_dir = Path(tmp) / "starter"
        _export_and_verify_starter(scenario, canon_dir)
        canon_files, canon_sha = hash_directory_tree(canon_dir)
    canon_tests = {rel: digest for rel, digest in sorted(canon_files.items()) if rel.startswith("tests/")}
    return canon_files, canon_sha, canon_tests


def _build_staged_open_pack(scenario: IsolatedScenarioId, stage: Path) -> dict[str, Any]:
    spec = _resolve_pack_spec(scenario)
    starter_dir = stage / "starter"
    _export_and_verify_starter(scenario, starter_dir)

    starter_files, starter_sha256 = hash_directory_tree(starter_dir)
    protected_test_files = {rel: digest for rel, digest in sorted(starter_files.items()) if rel.startswith("tests/")}
    if not protected_test_files:
        raise SandboxValidationError(f"Scenario {scenario!r} exported zero starter test files under tests/.")

    contract_fix = render_track_a_contract(scenario)
    contract_spec = render_track_b_contract(scenario)
    (stage / CONTRACT_FIX_FILENAME).write_text(contract_fix, encoding="utf-8")
    (stage / CONTRACT_SPEC_FILENAME).write_text(contract_spec, encoding="utf-8")

    manifest: dict[str, Any] = {
        "schema_version": PACK_SCHEMA_VERSION,
        "scenario": spec.scenario,
        "title": spec.title,
        "split": "open",
        "split_classification": spec.split_classification,
        "fix_target_file": spec.fix_target_file,
        "spec_target_file": spec.spec_target_file,
        "protected_harness_files": list(spec.protected_harness_files),
        "starter_test_command": list(STARTER_TEST_COMMAND),
        "visible_schedules": list(spec.visible_schedules),
        "telemetry_schema": list(telemetry_schema_for_scenario(scenario)),
        "starter_sha256": starter_sha256,
        "starter_files": starter_files,
        "protected_test_files": protected_test_files,
        "contracts": {
            "fix": {
                "file": CONTRACT_FIX_FILENAME,
                "sha256": _sha256_bytes(contract_fix.encode("utf-8")),
            },
            "spec": {
                "file": CONTRACT_SPEC_FILENAME,
                "sha256": _sha256_bytes(contract_spec.encode("utf-8")),
            },
        },
        "zero_leakage_verified": True,
    }
    (stage / OPEN_MANIFEST_FILENAME).write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return validate_open_pack(stage, allow_private=True)


def export_open_pack(scenario_raw: str, dest: Path, *, force: bool = False) -> dict[str, Any]:
    """Export and validate a leak-free `proofrig-pack/v1` open starter pack directory."""
    scenario = normalize_scenario_id(scenario_raw, allow_private=True)
    if dest.exists() and any(dest.iterdir()) and not force:
        raise SandboxValidationError(f"Destination {dest} already exists and is not empty.")

    with tempfile.TemporaryDirectory(prefix=f"proofrig-open-pack-{scenario}-") as tmp:
        stage = Path(tmp) / "open"
        stage.mkdir(parents=True, exist_ok=True)
        _build_staged_open_pack(scenario, stage)
        _replace_directory_from_stage(stage, dest, force=force)

    return validate_open_pack(dest, allow_private=True)


def export_split_pack(
    scenario_raw: str,
    dest: Path,
    *,
    include_withheld: bool = False,
    force: bool = False,
) -> dict[str, Any]:
    """Export an open pack (`dest` or `dest/open`) and optionally a separated `dest/withheld` manifest."""
    scenario = normalize_scenario_id(scenario_raw, allow_private=True)
    if not include_withheld:
        open_manifest = export_open_pack(scenario, dest, force=force)
        return {"open_dir": str(dest), "open_manifest": open_manifest, "withheld_dir": None}

    if dest.exists() and any(dest.iterdir()) and not force:
        raise SandboxValidationError(f"Destination {dest} already exists and is not empty.")

    with tempfile.TemporaryDirectory(prefix=f"proofrig-split-pack-{scenario}-") as tmp:
        stage_root = Path(tmp) / "split"
        stage_open = stage_root / "open"
        stage_withheld = stage_root / "withheld"
        stage_open.mkdir(parents=True, exist_ok=True)
        stage_withheld.mkdir(parents=True, exist_ok=True)

        _build_staged_open_pack(scenario, stage_open)
        withheld_manifest = build_withheld_manifest(scenario)
        validate_withheld_manifest(withheld_manifest)
        (stage_withheld / WITHHELD_MANIFEST_FILENAME).write_text(
            json.dumps(withheld_manifest, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        _replace_directory_from_stage(stage_root, dest, force=force)

    open_dir = dest / "open"
    withheld_dir = dest / "withheld"
    open_manifest = validate_open_pack(open_dir, allow_private=True)
    return {
        "open_dir": str(open_dir),
        "open_manifest": open_manifest,
        "withheld_dir": str(withheld_dir),
        "withheld_manifest": withheld_manifest,
    }


def _validate_open_pack_tree(pack_dir: Path) -> None:
    if not pack_dir.is_dir() or pack_dir.is_symlink():
        raise SandboxValidationError(f"Open pack directory does not exist or is a symlink: {pack_dir}")
    if (pack_dir / "withheld").exists() or (pack_dir / WITHHELD_MANIFEST_FILENAME).exists():
        raise SandboxValidationError(f"Open pack directory must not contain withheld assets: {pack_dir}")

    top_entries = {item.name: item for item in pack_dir.iterdir()}
    extra_entries = sorted(set(top_entries) - _ALLOWED_OPEN_PACK_ENTRIES)
    if extra_entries:
        raise SandboxValidationError(f"Open pack contains unexpected top-level entries: {extra_entries}")
    missing_entries = sorted(_ALLOWED_OPEN_PACK_ENTRIES - set(top_entries))
    if missing_entries:
        raise SandboxValidationError(f"Open pack missing required top-level entries: {missing_entries}")

    for filename in (OPEN_MANIFEST_FILENAME, CONTRACT_FIX_FILENAME, CONTRACT_SPEC_FILENAME):
        entry = top_entries[filename]
        if entry.is_symlink() or not entry.is_file():
            raise SandboxValidationError(f"Open pack entry {filename!r} must be a regular file.")
    starter_entry = top_entries["starter"]
    if starter_entry.is_symlink() or not starter_entry.is_dir():
        raise SandboxValidationError("Open pack entry 'starter' must be a directory.")

    for item in pack_dir.rglob("*"):
        if ".git" in item.relative_to(pack_dir).parts:
            raise SandboxValidationError(f"Open pack must not contain .git metadata: {item}")
        if item.is_symlink():
            raise SandboxValidationError(f"Open pack must not contain symlinks: {item}")


def _validate_open_manifest_fields(manifest: dict[str, Any], *, allow_private: bool = False) -> IsolatedScenarioId:
    forbidden_present = _FORBIDDEN_OPEN_MANIFEST_KEYS.intersection(manifest.keys())
    if forbidden_present:
        raise SandboxValidationError(
            f"Open pack manifest contains forbidden withheld keys: {sorted(forbidden_present)}"
        )
    missing_keys = sorted(_REQUIRED_OPEN_MANIFEST_KEY_SET - set(manifest.keys()))
    if missing_keys:
        raise SandboxValidationError(f"Open pack manifest missing required keys: {missing_keys}")
    extra_keys = sorted(set(manifest.keys()) - _REQUIRED_OPEN_MANIFEST_KEY_SET)
    if extra_keys:
        raise SandboxValidationError(f"Open pack manifest contains unexpected keys: {extra_keys}")

    if manifest.get("schema_version") != PACK_SCHEMA_VERSION:
        raise SandboxValidationError(
            f"Unsupported pack schema_version {manifest.get('schema_version')!r}; expected {PACK_SCHEMA_VERSION!r}."
        )
    if manifest.get("split") != "open":
        raise SandboxValidationError(f"Open pack must declare split='open', got {manifest.get('split')!r}.")
    if manifest.get("zero_leakage_verified") is not True:
        raise SandboxValidationError("Open pack must declare zero_leakage_verified=true.")

    known_scenarios = available_pack_scenarios(include_private=allow_private)
    raw_scenario = manifest.get("scenario")
    if not isinstance(raw_scenario, str) or raw_scenario not in known_scenarios:
        raise SandboxValidationError(
            f"Open pack scenario must be a canonical id in {sorted(known_scenarios)}, got {raw_scenario!r}."
        )
    scenario = cast(IsolatedScenarioId, raw_scenario)
    spec = _resolve_pack_spec(scenario, allow_private=allow_private)
    expected_fields: dict[str, Any] = {
        "title": spec.title,
        "split_classification": spec.split_classification,
        "fix_target_file": spec.fix_target_file,
        "spec_target_file": spec.spec_target_file,
        "protected_harness_files": list(spec.protected_harness_files),
        "visible_schedules": list(spec.visible_schedules),
        "starter_test_command": list(STARTER_TEST_COMMAND),
        "telemetry_schema": list(telemetry_schema_for_scenario(scenario)),
    }
    for key, expected_val in expected_fields.items():
        if manifest.get(key) != expected_val:
            raise SandboxValidationError(f"Open pack {key} mismatch for {scenario!r}.")
    return scenario


def _validate_open_pack_contracts(pack_dir: Path, scenario: IsolatedScenarioId, manifest: dict[str, Any]) -> None:
    contracts = manifest.get("contracts")
    if not isinstance(contracts, dict) or set(contracts.keys()) != {"fix", "spec"}:
        raise SandboxValidationError("Open pack contracts section must contain exactly 'fix' and 'spec'.")
    expected_bytes = {
        "fix": render_track_a_contract(scenario).encode("utf-8"),
        "spec": render_track_b_contract(scenario).encode("utf-8"),
    }
    contract_rules: tuple[tuple[str, str, bool, frozenset[str]], ...] = (
        ("fix", CONTRACT_FIX_FILENAME, False, frozenset()),
        ("spec", CONTRACT_SPEC_FILENAME, True, _PUBLIC_SPEC_CONTRACT_EXEMPT_TOKENS),
    )
    for key, filename, allow_crash_field, exempt in contract_rules:
        entry = contracts.get(key)
        if not isinstance(entry, dict) or set(entry.keys()) != {"file", "sha256"} or entry.get("file") != filename:
            raise SandboxValidationError(f"Open pack invalid contract entry for {key!r}.")
        contract_path = pack_dir / filename
        if not contract_path.is_file():
            raise SandboxValidationError(f"Open pack missing contract file {filename}.")
        raw = contract_path.read_bytes()
        if _sha256_bytes(raw) != entry.get("sha256"):
            raise SandboxValidationError(f"Open pack contract checksum mismatch for {filename}.")
        if raw != expected_bytes[key]:
            raise SandboxValidationError(f"Open pack contract file {filename} does not match canonical {scenario!r}.")
        _scan_open_bytes_for_leakage(
            scenario,
            path=contract_path,
            content=raw,
            allow_public_crash_field=allow_crash_field,
            exempt_tokens=exempt,
        )


def _validate_starter_against_canonical(
    scenario: IsolatedScenarioId,
    *,
    actual_files: dict[str, str],
    actual_sha256: str,
    protected_tests: Any,
) -> None:
    canon_files, canon_sha, canon_tests = _canonical_starter_reference(scenario)
    if actual_files != canon_files or actual_sha256 != canon_sha:
        raise SandboxValidationError(f"Open pack starter contents do not match canonical {scenario!r} starter export.")
    if not isinstance(protected_tests, dict) or protected_tests != canon_tests:
        raise SandboxValidationError(
            f"Open pack protected_test_files do not match canonical {scenario!r} starter unit tests."
        )


def validate_open_pack(pack_dir: Path, *, allow_private: bool = False) -> dict[str, Any]:
    """Validate a `proofrig-pack/v1` open pack directory fail-closed for integrity and zero leakage."""
    _validate_open_pack_tree(pack_dir)
    manifest_path = pack_dir / OPEN_MANIFEST_FILENAME
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SandboxValidationError(f"Malformed {OPEN_MANIFEST_FILENAME}: {exc}") from exc
    if not isinstance(manifest, dict):
        raise SandboxValidationError(f"{OPEN_MANIFEST_FILENAME} must be a JSON object.")

    scenario = _validate_open_manifest_fields(manifest, allow_private=allow_private)
    starter_dir = pack_dir / "starter"
    _, verify_fn = _require_starter_hooks(scenario, allow_private=allow_private)
    try:
        verify_fn(starter_dir)
    except AssertionError as exc:
        raise SandboxValidationError(f"Open pack starter failed verify_zero_leakage(): {exc}") from exc

    actual_files, actual_sha256 = hash_directory_tree(starter_dir)
    if manifest.get("starter_files") != actual_files:
        raise SandboxValidationError("Open pack starter_files hashes do not match files on disk.")
    if manifest.get("starter_sha256") != actual_sha256:
        raise SandboxValidationError("Open pack starter_sha256 does not match starter tree contents.")
    _validate_starter_against_canonical(
        scenario,
        actual_files=actual_files,
        actual_sha256=actual_sha256,
        protected_tests=manifest.get("protected_test_files"),
    )

    _validate_open_pack_contracts(pack_dir, scenario, manifest)
    manifest_exempt = _PUBLIC_MANIFEST_EXEMPT_TOKENS | {scenario, f"PR-{scenario[2:]}"}
    _scan_open_bytes_for_leakage(
        scenario,
        path=manifest_path,
        content=manifest_path.read_bytes(),
        allow_public_crash_field=True,
        exempt_tokens=manifest_exempt,
    )
    return cast(dict[str, Any], manifest)


def verify_all_scenario_packs() -> dict[ScenarioId, dict[str, Any]]:
    """Export and validate open + withheld packs for every registered scenario in a temp dir."""
    results: dict[ScenarioId, dict[str, Any]] = {}
    with tempfile.TemporaryDirectory(prefix="proofrig-pack-verify-") as tmp:
        root = Path(tmp)
        for sid in SCENARIO_PACK_SPECS:
            results[sid] = export_split_pack(sid, root / sid, include_withheld=True, force=True)
    return results


def pack_v1_json_schema() -> dict[str, Any]:
    """Return the JSON Schema (draft 2020-12) describing `proofrig-pack/v1` open manifests."""
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "ProofRig Open Pack Manifest (proofrig-pack/v1)",
        "type": "object",
        "additionalProperties": False,
        "required": list(_REQUIRED_OPEN_MANIFEST_KEYS),
        "properties": {
            "schema_version": {"const": PACK_SCHEMA_VERSION},
            "scenario": {"enum": list(SCENARIO_PACK_SPECS.keys())},
            "title": {"type": "string", "minLength": 1},
            "split": {"const": "open"},
            "split_classification": {"enum": ["public-reference", "private-held-out"]},
            "fix_target_file": {"type": "string", "minLength": 1},
            "spec_target_file": {"type": "string", "minLength": 1},
            "protected_harness_files": {"type": "array", "items": {"type": "string"}},
            "starter_test_command": {"type": "array", "items": {"type": "string"}, "minItems": 1},
            "visible_schedules": {"type": "array", "items": {"type": "string"}, "minItems": 1},
            "telemetry_schema": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["name", "type"],
                    "properties": {"name": {"type": "string"}, "type": {"type": "string"}},
                },
            },
            "starter_sha256": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
            "starter_files": {"type": "object", "additionalProperties": {"type": "string"}},
            "protected_test_files": {"type": "object", "additionalProperties": {"type": "string"}},
            "contracts": {"type": "object"},
            "zero_leakage_verified": {"const": True},
        },
    }


__all__ = [
    "CONTRACT_FIX_FILENAME",
    "CONTRACT_SPEC_FILENAME",
    "OPEN_MANIFEST_FILENAME",
    "PACK_SCHEMA_VERSION",
    "SCENARIO_PACK_SPECS",
    "STARTER_TEST_COMMAND",
    "WITHHELD_MANIFEST_FILENAME",
    "WITHHELD_SCHEMA_VERSION",
    "PrivateScenarioPackProvider",
    "ScenarioPackSpec",
    "available_pack_scenarios",
    "build_withheld_manifest",
    "evaluate_canonical_fix_telemetry",
    "export_open_pack",
    "export_split_pack",
    "get_private_pack_provider",
    "get_scenario_pack_spec",
    "hash_directory_tree",
    "pack_v1_json_schema",
    "render_track_a_contract",
    "render_track_b_contract",
    "scenario_implementations",
    "telemetry_schema_for_scenario",
    "telemetry_type_hints_for_scenario",
    "validate_open_pack",
    "validate_withheld_manifest",
    "verify_all_scenario_packs",
]
