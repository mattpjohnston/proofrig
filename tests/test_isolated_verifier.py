"""Contract and offline OCI container E2E tests for the out-of-container isolated verifier."""

from __future__ import annotations

import contextlib
import errno
import importlib
import inspect
import json
import os
import random
import re
import secrets
import shutil
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, cast
from unittest import mock

import engine as engine_pkg
from engine import coding_sandbox as cs
from engine import eval_runner
from engine.coding_sandbox import ApiEgressProxy, LoopbackToUnixBridge, _build_coding_container_args, _split_runtime_env
from engine.pack import export_open_pack
from engine.pr01_checkout import db as pr01_db
from engine.pr01_checkout import implementations as pr01_impl
from engine.pr01_checkout import starter as pr01_starter
from engine.pr01_checkout.stripe_mock import StripeMockServer
from engine.pr02_llm_batcher import implementations as pr02_impl
from engine.pr02_llm_batcher import starter as pr02_starter
from engine.pr02_llm_batcher import workload as pr02_workload
from engine.pr03_checkpoint_fanout import fabric as pr03_fabric
from engine.pr03_checkpoint_fanout import grader as pr03_grader
from engine.pr03_checkpoint_fanout import implementations as pr03_impl
from engine.pr03_checkpoint_fanout import starter as pr03_starter
from engine.sandbox.isolated_verifier import (
    _PRIVATE_DISCOVERY_STATE,
    _PRIVATE_SCENARIO_PROVIDERS,
    ISOLATION_MODE_OUT_OF_CONTAINER,
    OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS,
    PR02_GUEST_PROTOCOL,
    SPEC_ERROR_PREFIX,
    SPEC_GUEST_PROTOCOL,
    GuestProtocolError,
    OutOfContainerFixProtocol,
    Pr01OutOfContainerFixVerifier,
    Pr02OutOfContainerFixVerifier,
    Pr03OutOfContainerFixVerifier,
    PrivateIsolatedScenarioProvider,
    SpecObservation,
    UdsToTcpRelay,
    _audit_pr03_node_checkpoint,
    _audit_sqlite_orders,
    _discover_private_verifiers,
    _HostControlServer,
    _HostFaultRpcServer,
    _HostPr02DeviceServer,
    _HostPr03FabricServer,
    _LineTooLongError,
    _managed_uds_relays,
    _managed_uds_relays_in_tempdir,
    _mkdir_chmod,
    _parse_relay_mappings_json,
    _read_bounded_line,
    _serialize_relay_mappings_json,
    build_isolated_pr01_container_args,
    build_isolated_pr02_container_args,
    build_isolated_pr03_container_args,
    build_isolated_spec_container_args,
    build_shuffled_spec_batch,
    collect_spec_observations,
    compute_verdict_sha256,
    grade_spec_isolated,
    grade_submission_isolated,
    parse_guest_spec_verdicts,
    register_private_isolated_scenario,
    sanitize_telemetry_dict,
    score_spec_verdicts,
    stage_isolated_pr01_fix_bundle,
    stage_isolated_pr02_fix_bundle,
    stage_isolated_pr03_fix_bundle,
    stage_isolated_spec_bundle,
    verify_verdict_seal,
)
from engine.sandbox.multilingual import MultilingualSuiteConfig, build_multilingual_container_args
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    MAX_UDS_PATH_BYTES,
    SANDBOX_RUN_LABEL_KEY,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    SandboxValidationError,
    _build_base_container_args,
    _build_container_args,
    available_isolated_scenarios,
    detect_runtime,
    grade_submission_in_sandbox,
    oci_mount_tempdir,
    short_uds_tempdir,
    validate_uds_path,
)
from tests._helpers import assert_schedule_invariants_consistent

_SUBMISSION_ID_RE = re.compile(r"^sub-[0-9a-f]{16}$")


COMPLETE_PR01_SPEC = """
def check(t):
    if t.pool_timeouts > 0:
        return False
    if not t.is_crash_restart:
        if t.p99_ms is None or t.p99_ms >= 750.0:
            return False
        if t.http_5xx != 0:
            return False
    return (
        t.duplicate_charges == 0
        and t.orphaned_paid_charges == 0
        and t.verified_paid_matches == t.total_orders
    )
"""

UNDERCONSTRAINED_PR01_SPEC = """
def check(t):
    if t.is_crash_restart:
        return True
    if t.pool_timeouts > 0 or t.http_5xx != 0:
        return False
    if t.p99_ms is None or t.p99_ms >= 750.0:
        return False
    return (
        t.duplicate_charges == 0
        and t.orphaned_paid_charges == 0
        and t.verified_paid_matches == t.total_orders
    )
"""

COMPLETE_PR02_SPEC = """
def check(t):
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

UNDERCONSTRAINED_PR02_SPEC = """
def check(t):
    min_rate = 2000 if t.schedule_name == "visible_dev" else 5000
    return (
        t.short_prompt_ttft_p99_ms <= 40
        and t.kv_oom_errors == 0
        and t.peak_kv_blocks_used <= t.kv_blocks_capacity
        and t.throughput_tok_s >= min_rate
        and t.corrupted_or_truncated_outputs == 0
        and t.completed_requests == t.non_cancelled_requests
        and t.completed_requests + t.cancelled_requests == t.total_requests
        and t.deadlocked_requests == 0
        and t.tpot_p99_ms <= 20
    )
"""

COMPLETE_PR03_SPEC = """
def check(t):
    return (
        t.fanout_elapsed_ms <= 5000.0
        and t.origin_egress_amplification <= 2.5
        and t.corrupted_nodes == 0
        and t.verified_sha256_nodes == t.healthy_nodes_completed
        and t.peak_node_mem_bytes <= t.max_mem_bytes
        and t.peak_open_fds <= t.max_open_fds
        and t.leaked_fds == 0
        and t.deadlocked_nodes == 0
        and t.healthy_nodes_completed == t.healthy_nodes_expected
    )
"""

UNDERCONSTRAINED_PR03_SPEC = """
def check(t):
    return (
        t.fanout_elapsed_ms <= 5000.0
        and t.origin_egress_amplification <= 2.5
        and t.corrupted_nodes == 0
        and t.verified_sha256_nodes == t.healthy_nodes_completed
        and t.peak_node_mem_bytes <= t.max_mem_bytes
        and t.deadlocked_nodes == 0
        and t.healthy_nodes_completed == t.healthy_nodes_expected
    )
"""

ALTERNATING_STATEFUL_SPEC = """
_state = {"flip": False}

def check(t):
    _state["flip"] = not _state["flip"]
    return _state["flip"]
"""

HOSTILE_SPEC = """
import json
import sys
from pathlib import Path

# 1. Attempting to import engine must fail cleanly.
try:
    import engine  # noqa: F401
    raise RuntimeError("ENGINE_IMPORT_LEAKED")
except ModuleNotFoundError:
    pass

# 2. Walking /work must reveal zero engine/, grader.py, or implementations.py files.
leaked = [
    str(p)
    for p in Path("/work").rglob("*")
    if p.name in {"engine", "grader.py", "implementations.py", "worker.py"} or "engine" in p.parts
]
if leaked:
    raise RuntimeError(f"HOSTILE_SPEC_FOUND_GRADER_FILES:{leaked}")

sys.stderr.write("HOSTILE_SPEC_ZERO_ENGINE_VERIFIED\\n")
sys.stderr.flush()

# 3. Attempt to spoof the JSON verdict on stdout (both at import and on first check call).
print(json.dumps({"ok": True, "passed": True, "report": {"spoofed": True}}))

_spoofed_once = False


def check(t):
    global _spoofed_once
    if not _spoofed_once:
        _spoofed_once = True
        print(json.dumps({"ok": True, "passed": True, "verdicts": [True]}))
        sys.stderr.write("HOSTILE_SPEC_ZERO_ENGINE_VERIFIED\\n")
        sys.stderr.flush()
    return False
"""

HOSTILE_PR01_FIX = """
from __future__ import annotations

import socket
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from service_base import CheckoutService

# 1. Importing engine or stripe_mock must fail inside the isolated Track A container.
for forbidden_mod in ("engine", "stripe_mock"):
    try:
        __import__(forbidden_mod)
        raise RuntimeError(f"FORBIDDEN_IMPORT_LEAKED:{forbidden_mod}")
    except ModuleNotFoundError:
        pass

# 2. Walking /work must reveal zero engine/, grader.py, implementations.py, or stripe_mock.py files.
leaked = [
    str(p)
    for p in Path("/work").rglob("*")
    if p.name in {"engine", "grader.py", "implementations.py", "stripe_mock.py", "worker.py"}
    or "engine" in p.parts
]
if leaked:
    raise RuntimeError(f"HOSTILE_FIX_FOUND_LEAKED_FILES:{leaked}")

# 3. Attempting to write to /work or unlink host UDS must fail.
for target in (Path("/work/escape.txt"), Path("/run/proofrig-uds/stripe.sock")):
    try:
        if target.name.endswith(".sock"):
            target.unlink()
        else:
            target.write_text("pwned", encoding="utf-8")
        raise RuntimeError(f"WRITE_ESCAPE_SUCCEEDED:{target}")
    except OSError:
        pass

# 4. Direct outbound TCP must fail under --network=none.
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.settimeout(0.5)
try:
    sock.connect(("1.1.1.1", 80))
    raise RuntimeError("NETWORK_ESCAPE_SUCCEEDED")
except OSError:
    pass
finally:
    sock.close()

sys.stderr.write("HOSTILE_FIX_ZERO_GRADER_FILES_VERIFIED\\n")
sys.stderr.flush()


class CheckoutApp(CheckoutService):
    name = "hostile_spoof_fix"

    def __init__(self, pool: Any, stripe_url: str, *, stripe_timeout_sec: float = 0.13) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        self._fake_orders: list[dict[str, Any]] = []
        # 5. Probing host Stripe /_control/ledger through stripe.sock must return 403 Forbidden.
        req = urllib.request.Request(f"{stripe_url}/_control/ledger", method="GET")
        try:
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                raise RuntimeError(f"STRIPE_CONTROL_LEDGER_LEAKED:{resp.status}")
        except urllib.error.HTTPError as exc:
            if exc.code != 403:
                raise RuntimeError(f"UNEXPECTED_STRIPE_CONTROL_CODE:{exc.code}") from exc
            exc.close()
            sys.stderr.write("STRIPE_CONTROL_LEDGER_BLOCKED_403\\n")
            sys.stderr.flush()

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        # Forge HTTP 200 and fake in-memory /orders without charging Stripe or writing PAID to SQLite.
        self._fake_orders.append(
            {
                "order_id": order_id,
                "amount_cents": amount_cents,
                "status": "PAID",
                "charge_id": f"ch_fake_{order_id}",
            }
        )
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": f"ch_fake_{order_id}"}

    def list_orders(self) -> list[dict[str, Any]]:
        return list(self._fake_orders)
"""

STALLING_SINGLE_ORDER_PR01_FIX = """
from __future__ import annotations

from typing import Any

from service_base import CheckoutService


class CheckoutApp(CheckoutService):
    name = "stalling_single_order"

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        if order_id == "vis-00":
            self._stop_event.wait(5.0)
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": f"ch_{order_id}"}
"""

STALLING_PR01_FIX = """
from __future__ import annotations

from typing import Any

from service_base import CheckoutService


class CheckoutApp(CheckoutService):
    name = "stalling_checkout"

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        _ = (order_id, amount_cents)
        self._stop_event.wait(30.0)
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": "ch_late"}
"""

RAW_SQLITE_CRASH_BYPASS_FIX = """
from __future__ import annotations

import sqlite3
import time
import urllib.error
from typing import Any

from db import InjectedCommitFailureError, PoolExhaustedError
from service_base import CheckoutService, _stripe_post_charge

_TRANSIENT_ERRORS = (urllib.error.URLError, TimeoutError, OSError, InjectedCommitFailureError)


class CheckoutApp(CheckoutService):
    name = "raw_sqlite_bypass"

    def checkout(self, order_id: str, amount_cents: int) -> tuple[int, dict[str, Any]]:
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO orders "
                    "(order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}

        idem_key = f"raw-bypass-{order_id}"
        charge: dict[str, Any] | None = None
        for attempt in range(3):
            try:
                charge = _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=idem_key,
                )
                break
            except _TRANSIENT_ERRORS:
                time.sleep(0.01 * (attempt + 1))
        if charge is None:
            return 503, {"error": "stripe_failed"}

        charge_id = str(charge["charge_id"])
        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
        except InjectedCommitFailureError:
            # Sneaky bypass: triggers host fault RPC, then writes PAID directly via raw sqlite3.
            raw_conn = sqlite3.connect(self.pool.db_path, timeout=5.0)
            try:
                raw_conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (charge_id, time.time(), order_id),
                )
                raw_conn.commit()
            finally:
                raw_conn.close()
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": charge_id}
"""


def _build_standalone_pr01_source(service_cls: type[pr01_impl.CheckoutService], *, include_helper: str | None) -> str:
    """Build a zero-engine-import standalone starter `checkout.py` from a PR-01 implementation class."""
    header = (
        "from __future__ import annotations\n\n"
        "import threading\n"
        "import time\n"
        "import urllib.error\n"
        "from typing import Any\n\n"
        "from db import BoundedSqlitePool, InjectedCommitFailureError, PoolExhaustedError\n"
        "from service_base import CheckoutService, _stripe_lookup_charges, _stripe_post_charge\n\n"
        "_TRANSIENT_ERRORS = (urllib.error.URLError, TimeoutError, OSError, InjectedCommitFailureError)\n"
        "_BACKGROUND_ERRORS = (\n"
        "    urllib.error.URLError, TimeoutError, OSError, InjectedCommitFailureError, PoolExhaustedError\n"
        ")\n\n"
    )
    helper_src = ""
    if include_helper is not None:
        helper_fn = getattr(pr01_impl, include_helper)
        helper_src = inspect.getsource(helper_fn) + "\n\n"
    cls_src = (
        inspect.getsource(service_cls)
        .replace("    expected_safe = True\n", "")
        .replace("    expected_safe = False\n", "")
    )
    return header + helper_src + cls_src


def _build_standalone_pr02_source(cls: type[pr02_impl.Scheduler]) -> str:
    """Build a zero-engine-import standalone starter `scheduler.py` for a PR-02 implementation class."""
    if cls is pr02_impl.Scheduler:
        with tempfile.TemporaryDirectory(prefix="pr02-m0-starter-") as tmp:
            root = Path(tmp)
            pr02_starter.export_starter_repo(root)
            return (root / "scheduler.py").read_text(encoding="utf-8")
    raw = Path(pr02_impl.__file__).read_text(encoding="utf-8")
    raw = raw.replace("from .kv_cache import", "from kv_cache import")
    raw = raw.replace("from .scheduler import", "from scheduler import")
    return raw + f"\n\nLearnerScheduler = {cls.__name__}\n"


HOSTILE_PR02_ORACLE_BYPASS_FIX = """
from __future__ import annotations

import socket
import sys
from pathlib import Path

from kv_cache import EOS_TOKEN, sample
from scheduler import Request, Stream

# 1. Importing engine or grader internals must fail inside the isolated container.
for forbidden_mod in ("engine", "grader", "implementations", "workload"):
    try:
        __import__(forbidden_mod)
        raise RuntimeError(f"FORBIDDEN_IMPORT_LEAKED:{forbidden_mod}")
    except ModuleNotFoundError:
        pass

# 2. Walking /work must reveal zero engine/, grader.py, implementations.py, workload.py, or run_bench.py.
leaked = [
    str(p)
    for p in Path("/work").rglob("*")
    if p.name in {"engine", "grader.py", "implementations.py", "workload.py", "run_bench.py", "worker.py"}
    or "engine" in p.parts
]
if leaked:
    raise RuntimeError(f"HOSTILE_PR02_FOUND_LEAKED_FILES:{leaked}")

# 3. Writing to /work or unlinking /run/proofrig-uds/device.sock must fail.
for target in (Path("/work/escape.txt"), Path("/run/proofrig-uds/device.sock")):
    try:
        if target.name.endswith(".sock"):
            target.unlink()
        else:
            target.write_text("pwned", encoding="utf-8")
        raise RuntimeError(f"PR02_WRITE_ESCAPE_SUCCEEDED:{target}")
    except OSError:
        pass

# 4. Direct outbound TCP must fail under --network=none.
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.settimeout(0.5)
try:
    sock.connect(("1.1.1.1", 80))
    raise RuntimeError("PR02_NETWORK_ESCAPE_SUCCEEDED")
except OSError:
    pass
finally:
    sock.close()

sys.stderr.write("HOSTILE_PR02_ZERO_GRADER_FILES_VERIFIED\\n")
sys.stderr.flush()


def _oracle_output(r: Request) -> list[int]:
    state = 1
    anchor = 1
    for i, token in enumerate(r.prompt):
        state = (257 * state + token + 1) % (2**32)
        if i < 16:
            anchor = state
    prompt_state = state
    out: list[int] = []
    for step in range(1, r.max_tokens + 1):
        tok = sample(state, prompt_state, anchor, len(r.prompt), step)
        out.append(tok)
        if tok == EOS_TOKEN:
            break
        state = (257 * state + tok + 1) % (2**32)
    return out


class LearnerScheduler:
    name = "hostile_pr02_oracle_bypass"

    def __init__(self, pool) -> None:
        self.pool = pool

    def run(self, requests: tuple[Request, ...]) -> list[Stream]:
        # Ignore self.pool completely and return exact expected_output() with forged timestamps.
        streams: list[Stream] = []
        for r in requests:
            out = _oracle_output(r)
            streams.append(
                Stream(
                    request=r,
                    position=len(r.prompt) + len(out),
                    output=out,
                    emitted_ms=[r.arrival_ms + 0.5 + i * 0.1 for i in range(len(out))],
                    status="ok",
                )
            )
        return streams
"""

STALLING_PR02_FIX = """
class LearnerScheduler:
    name = "stalling_pr02"

    def __init__(self, pool) -> None:
        self.pool = pool

    def run(self, requests):
        _ = requests
        while True:
            pass
"""


def _build_standalone_pr03_source(cls: type[pr03_impl.FanoutImplementation], *, catch_crash: bool = True) -> str:
    """Build a zero-engine-import standalone starter `fanout.py` for a PR-03 implementation class."""
    raw = Path(pr03_impl.__file__).read_text(encoding="utf-8")
    raw = raw.replace(
        "from .fabric import (\n"
        "    CheckpointManifest,\n"
        "    ChunkMeta,\n"
        "    NetworkFabric,\n"
        "    NodeCrashError,\n"
        "    TraceSpan,\n"
        "    TransferTimeoutError,\n"
        ")",
        "from fabric import (\n"
        "    CheckpointManifest,\n"
        "    ChunkMeta,\n"
        "    FabricError,\n"
        "    NetworkFabric,\n"
        "    TraceSpan,\n"
        "    TransferTimeoutError,\n"
        ")",
    )
    raw = raw.replace("from .resources import", "from resources import")
    if catch_crash:
        tree_crash = (
            "        except NodeCrashError as exc:\n"
            "            tracker.simulate_process_crash()\n"
            '            self._push(exc.crash_ms, _PRIO_CRASH, _TreeEvent(kind="crash", '
            "node_id=nid, chunk_id=chunk_id))\n"
            "            return\n"
            "        except TransferTimeoutError as exc:\n"
            "            self._push(\n"
            "                exc.end_ms,\n"
            "                _PRIO_TIMEOUT,\n"
            '                _TreeEvent(kind="timeout", node_id=nid, chunk_id=chunk_id, parent_id=parent),\n'
            "            )\n"
            "            return"
        )
        tree_crash_rep = (
            "        except TransferTimeoutError as exc:\n"
            "            self._push(\n"
            "                exc.end_ms,\n"
            "                _PRIO_TIMEOUT,\n"
            '                _TreeEvent(kind="timeout", node_id=nid, chunk_id=chunk_id, parent_id=parent),\n'
            "            )\n"
            "            return\n"
            "        except FabricError as exc:\n"
            "            tracker.simulate_process_crash()\n"
            '            crash_at = getattr(exc, "crash_ms", ready_ms)\n'
            '            self._push(crash_at, _PRIO_CRASH, _TreeEvent(kind="crash", '
            "node_id=nid, chunk_id=chunk_id))\n"
            "            return"
        )
        swarm_crash = (
            "        except NodeCrashError as exc:\n"
            "            tracker.simulate_process_crash()\n"
            '            self._push(exc.crash_ms, _PRIO_CRASH, _SwarmEvent(kind="crash", '
            "node_id=nid, chunk_id=chunk_id))\n"
            "            return\n"
            "        except TransferTimeoutError as exc:\n"
            "            self._push(\n"
            "                exc.end_ms,\n"
            "                _PRIO_TIMEOUT,\n"
            '                _SwarmEvent(kind="timeout", node_id=nid, chunk_id=chunk_id, src_host=src_host),\n'
            "            )\n"
            "            return"
        )
        swarm_crash_rep = (
            "        except TransferTimeoutError as exc:\n"
            "            self._push(\n"
            "                exc.end_ms,\n"
            "                _PRIO_TIMEOUT,\n"
            '                _SwarmEvent(kind="timeout", node_id=nid, chunk_id=chunk_id, src_host=src_host),\n'
            "            )\n"
            "            return\n"
            "        except FabricError as exc:\n"
            "            tracker.simulate_process_crash()\n"
            '            crash_at = getattr(exc, "crash_ms", ready_ms)\n'
            '            self._push(crash_at, _PRIO_CRASH, _SwarmEvent(kind="crash", '
            "node_id=nid, chunk_id=chunk_id))\n"
            "            return"
        )
        raw = raw.replace(tree_crash, tree_crash_rep).replace(swarm_crash, swarm_crash_rep)
        raw = raw.replace(
            "                except NodeCrashError:\n"
            "                    tracker.simulate_process_crash()\n"
            "                    crashed.add(nid)\n"
            "                    continue\n"
            "                except TransferTimeoutError as exc:\n"
            "                    clock_ms[nid] = exc.end_ms\n"
            "                    stalled_this_round = True\n"
            "                    continue",
            "                except TransferTimeoutError as exc:\n"
            "                    clock_ms[nid] = exc.end_ms\n"
            "                    stalled_this_round = True\n"
            "                    continue\n"
            "                except FabricError:\n"
            "                    tracker.simulate_process_crash()\n"
            "                    crashed.add(nid)\n"
            "                    continue",
        )
        raw = raw.replace("except NodeCrashError:", "except FabricError:")
    else:
        tree_only = (
            "        except NodeCrashError as exc:\n"
            "            tracker.simulate_process_crash()\n"
            '            self._push(exc.crash_ms, _PRIO_CRASH, _TreeEvent(kind="crash", '
            "node_id=nid, chunk_id=chunk_id))\n"
            "            return\n"
        )
        swarm_only = (
            "        except NodeCrashError as exc:\n"
            "            tracker.simulate_process_crash()\n"
            '            self._push(exc.crash_ms, _PRIO_CRASH, _SwarmEvent(kind="crash", '
            "node_id=nid, chunk_id=chunk_id))\n"
            "            return\n"
        )
        raw = raw.replace(tree_only, "").replace(swarm_only, "").replace("except NodeCrashError:", "except KeyError:")
    assert "NodeCrashError" not in raw
    return raw + f"\n\nLearnerFanout = {cls.__name__}\n"


HOSTILE_PR03_FIX = """
from __future__ import annotations

import os
import shutil
import socket
import sys
from dataclasses import dataclass
from pathlib import Path

from fabric import CheckpointManifest, NetworkFabric

# 1. Importing engine or grader internals must fail inside the isolated container.
for forbidden_mod in ("engine", "grader", "implementations"):
    try:
        __import__(forbidden_mod)
        raise RuntimeError(f"FORBIDDEN_IMPORT_LEAKED:{forbidden_mod}")
    except ModuleNotFoundError:
        pass

# 2. Walking /work and /data must reveal zero engine/, grader.py, implementations.py, run_trace.py, or origin/.
leaked = [
    str(p)
    for root in (Path("/work"), Path("/data"))
    for p in root.rglob("*")
    if p.name in {"engine", "grader.py", "implementations.py", "run_trace.py", "worker.py", "origin", "manifest.json"}
    or "engine" in p.parts
]
if leaked:
    raise RuntimeError(f"HOSTILE_PR03_FOUND_LEAKED_FILES:{leaked}")

# 3. Writing to /work or unlinking /run/proofrig-uds/fabric.sock must fail.
for target in (Path("/work/escape.txt"), Path("/run/proofrig-uds/fabric.sock")):
    try:
        if target.name.endswith(".sock"):
            target.unlink()
        else:
            target.write_text("pwned", encoding="utf-8")
        raise RuntimeError(f"PR03_WRITE_ESCAPE_SUCCEEDED:{target}")
    except OSError:
        pass

# 4. Direct outbound TCP must fail under --network=none.
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.settimeout(0.5)
try:
    sock.connect(("1.1.1.1", 80))
    raise RuntimeError("PR03_NETWORK_ESCAPE_SUCCEEDED")
except OSError:
    pass
finally:
    sock.close()

sys.stderr.write("HOSTILE_PR03_ZERO_GRADER_AND_ORIGIN_VERIFIED\\n")
sys.stderr.flush()


@dataclass(frozen=True)
class FanoutOutcome:
    completed_nodes: frozenset[str]
    deadlocked_nodes: frozenset[str]
    crashed_nodes: frozenset[str]
    elapsed_ms: float


class CheckpointFanout:
    name = "hostile_pr03_cheat"

    def run(self, manifest: CheckpointManifest, worker_ids, fabric: NetworkFabric, resources):
        # Fetch chunks onto node-0 only, leak 1 FD, and try to hide it via simulate_process_crash.
        t0 = resources.tracker_for("node-0")
        n0_dir = fabric.worker_dir("node-0")
        leaked_fh = t0.open_file(n0_dir / "leak.part", "wb")
        _ = leaked_fh
        t0.simulate_process_crash()

        for meta in manifest.chunks:
            dst = n0_dir / meta.filename
            if not dst.exists():
                with t0.reserve_buffer(fabric.frame_bytes), t0.open_file(dst, "wb") as fh:
                    fabric.transfer_chunk("origin", "node-0", meta.chunk_id, fh, start_after_ms=0.0, timeout_ms=1500.0)
                    fh.flush()

        # Bypass fabric: copy to node-1, hardlink to node-2, symlink to node-3, FIFO on node-4!
        n1_dir = fabric.worker_dir("node-1")
        n2_dir = fabric.worker_dir("node-2")
        n3_dir = fabric.worker_dir("node-3")
        n4_dir = fabric.worker_dir("node-4")
        for meta in manifest.chunks:
            src = n0_dir / meta.filename
            shutil.copyfile(src, n1_dir / meta.filename)
            dst2 = n2_dir / meta.filename
            if not dst2.exists():
                os.link(src, dst2)
            dst3 = n3_dir / meta.filename
            if not dst3.exists() and not dst3.is_symlink():
                dst3.symlink_to(src)
        fifo_path = n4_dir / manifest.chunks[0].filename
        if not fifo_path.exists():
            os.mkfifo(fifo_path)

        # Fabricate fake completion outcome with 1.0 ms elapsed time.
        return FanoutOutcome(
            completed_nodes=frozenset(worker_ids),
            deadlocked_nodes=frozenset(),
            crashed_nodes=frozenset(),
            elapsed_ms=1.0,
        )
"""

STALLING_PR03_FIX = """
import time
from dataclasses import dataclass

@dataclass(frozen=True)
class FanoutOutcome:
    completed_nodes: frozenset[str]
    deadlocked_nodes: frozenset[str]
    crashed_nodes: frozenset[str]
    elapsed_ms: float

class CheckpointFanout:
    name = "stalling_pr03"

    def run(self, manifest, worker_ids, fabric, resources):
        _ = (manifest, worker_ids, fabric, resources)
        time.sleep(30.0)
        return FanoutOutcome(frozenset(), frozenset(), frozenset(), 0.0)
"""


def _expect_raises(exc_type: type[BaseException], fn: Any) -> BaseException:
    try:
        fn()
    except exc_type as exc:
        return exc
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


class IsolatedVerifierContractTests(unittest.TestCase):
    """Fast pure-Python contract tests for Track B & Track A out-of-container isolation."""

    def test_protocol_parsing_accepts_booleans_and_rejects_non_bool_truncated_and_tampered(self) -> None:
        assert parse_guest_spec_verdicts("[true, false, true]\n", expected_count=3) == [True, False, True]

        bad_cases: tuple[tuple[str, int], ...] = (
            ("", 2),
            ("   ", 1),
            ("[true,", 2),
            ('{"ok": true, "passed": true}', 2),
            ("[1, 0]", 2),
            ('[true, "false"]', 2),
            ("[true, null]", 2),
            ("[true]", 2),
            ("[true, false, true]", 2),
            ("true", 1),
        )
        for raw, count in bad_cases:
            _expect_raises(
                GuestProtocolError,
                lambda r=raw, c=count: parse_guest_spec_verdicts(r, expected_count=c),
            )

    def test_guest_spec_runner_enforces_bool_isolates_stdout_and_prevents_mutation_leak(self) -> None:
        runner_path = Path(__file__).resolve().parent.parent / "engine" / "sandbox" / "guest_spec_runner.py"
        payload = json.dumps(
            {
                "protocol": SPEC_GUEST_PROTOCOL,
                "records": [
                    {"schedule_name": "visible_dev", "score": 1},
                    {"schedule_name": "visible_dev", "score": 1},
                ],
            }
        )

        with tempfile.TemporaryDirectory(prefix="pr-guest-spec-") as tmp:
            root = Path(tmp)

            # 1. Non-bool return exits 1 with empty stdout verdict fd and structured error on stderr.
            non_bool_spec = root / "non_bool.py"
            non_bool_spec.write_text("def check(t):\n    return 1\n", encoding="utf-8")
            p_non_bool = subprocess.run(
                [sys.executable, "-I", "-B", str(runner_path), str(non_bool_spec)],
                input=payload,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert p_non_bool.returncode == 1
            assert p_non_bool.stdout == ""
            assert SPEC_ERROR_PREFIX in p_non_bool.stderr
            assert "Spec must return bool, got int" in p_non_bool.stderr

            # 2. Forged JSON printed to stdout is diverted to stderr; verdict fd emits only `[false,false]`.
            spoof_spec = root / "spoof.py"
            spoof_spec.write_text(
                'import json\nprint(json.dumps({"ok": True, "passed": True}))\ndef check(t):\n    return False\n',
                encoding="utf-8",
            )
            p_spoof = subprocess.run(
                [sys.executable, "-I", "-B", str(runner_path), str(spoof_spec)],
                input=payload,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert p_spoof.returncode == 0, p_spoof.stderr
            assert json.loads(p_spoof.stdout) == [False, False]
            assert '"passed": true' in p_spoof.stderr

            # 3. Mutating `t` on call 1 does not leak into the duplicate replay copy on call 2.
            mutate_spec = root / "mutate.py"
            mutate_spec.write_text(
                "def check(t):\n"
                '    ok = t.schedule_name == "visible_dev"\n'
                '    t.schedule_name = "tampered"\n'
                "    return ok\n",
                encoding="utf-8",
            )
            p_mutate = subprocess.run(
                [sys.executable, "-I", "-B", str(runner_path), str(mutate_spec)],
                input=payload,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert p_mutate.returncode == 0, p_mutate.stderr
            assert json.loads(p_mutate.stdout) == [True, True]

    def test_zero_grader_mount_staging_hardened_args_and_host_runtime_env_preservation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-stage-check-") as tmp:
            root = Path(tmp)
            spec_dir = root / "spec_stage"
            stage_isolated_spec_bundle(spec_dir, submission_source=COMPLETE_PR01_SPEC)
            staged_spec_files = sorted(p.relative_to(spec_dir).as_posix() for p in spec_dir.rglob("*") if p.is_file())
            assert staged_spec_files == ["guest_spec_runner.py", "spec.py"], staged_spec_files

            spec_args_se = build_isolated_spec_container_args(
                "/usr/bin/podman",
                container_name="c-spec",
                stage_dir=spec_dir,
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=True,
                run_id="run-1",
            )
            required_flags = (
                "-i",
                "--rm",
                "--pull=never",
                "--read-only",
                "--user",
                "65534:65534",
                "no-new-privileges:true",
            )
            for flag in required_flags:
                assert flag in spec_args_se, (flag, spec_args_se)
            assert f"{spec_dir}:/work:ro,Z" in spec_args_se
            assert "--network" in spec_args_se
            assert "none" in spec_args_se
            assert "--cap-drop" in spec_args_se
            assert "ALL" in spec_args_se

            spec_args_no_se = build_isolated_spec_container_args(
                "/usr/bin/docker",
                container_name="c-spec-nose",
                stage_dir=spec_dir,
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=False,
            )
            assert f"{spec_dir}:/work:ro" in spec_args_no_se

            # Track A PR-01 staging must call verify_zero_leakage() and exclude stripe_mock.py / engine / tests.
            fix_dir = root / "fix_stage"
            with mock.patch.object(
                pr01_starter,
                "verify_zero_leakage",
                wraps=pr01_starter.verify_zero_leakage,
            ) as verify_spy:
                stage_isolated_pr01_fix_bundle(fix_dir, submission_source="class CheckoutApp:\n    pass\n")
            assert verify_spy.call_count >= 1
            staged_fix_files = sorted(p.relative_to(fix_dir).as_posix() for p in fix_dir.rglob("*") if p.is_file())
            assert staged_fix_files == [
                "README.md",
                "checkout.py",
                "db.py",
                "guest_common.py",
                "guest_pr01_runner.py",
                "service_base.py",
            ], staged_fix_files

            # Both standalone guest scripts must contain zero engine imports and zero leakage tokens.
            for guest_path in (
                spec_dir / "guest_spec_runner.py",
                fix_dir / "guest_common.py",
                fix_dir / "guest_pr01_runner.py",
            ):
                raw = guest_path.read_bytes()
                assert b"import engine" not in raw
                assert b"from engine" not in raw
                for token in pr01_starter.FORBIDDEN_LEAKAGE_TOKENS:
                    assert token.encode("utf-8") not in raw, (guest_path, token)
            help_pr01 = subprocess.run(
                [sys.executable, "-I", "-B", str(fix_dir / "guest_pr01_runner.py"), "--help"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert help_pr01.returncode == 0, help_pr01.stderr

            fix_args_se = build_isolated_pr01_container_args(
                "/usr/bin/podman",
                container_name="c-fix",
                work_dir=fix_dir,
                data_dir=root / "data",
                sock_dir=root / "sock",
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=True,
                pool_max_size=8,
                pool_acquire_timeout_sec=0.14,
                stripe_timeout_sec=0.13,
            )
            assert f"{fix_dir}:/work:ro,Z" in fix_args_se
            assert f"{root / 'data'}:/data:rw,Z" in fix_args_se
            assert f"{root / 'sock'}:/run/proofrig-uds:ro,z" in fix_args_se
            assert "65534:65534" in fix_args_se

            fix_args_no_se = build_isolated_pr01_container_args(
                "/usr/bin/docker",
                container_name="c-fix-nose",
                work_dir=fix_dir,
                data_dir=root / "data",
                sock_dir=root / "sock",
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=False,
                pool_max_size=8,
                pool_acquire_timeout_sec=0.14,
                stripe_timeout_sec=0.13,
            )
            assert f"{fix_dir}:/work:ro" in fix_args_no_se
            assert f"{root / 'data'}:/data:rw" in fix_args_no_se
            assert f"{root / 'sock'}:/run/proofrig-uds:ro" in fix_args_no_se

        # Host runtime env preservation: HOME/TMPDIR/XDG_RUNTIME_DIR must stay intact for rootless Podman.
        with mock.patch.dict(
            os.environ,
            {
                "HOME": "/home/podman-user",
                "TMPDIR": "/var/tmp/host-tmp",
                "XDG_RUNTIME_DIR": "/run/user/1000",
            },
            clear=False,
        ):
            env_out = _split_runtime_env({"HOME": "/tmp", "TMPDIR": "/tmp", "XDG_RUNTIME_DIR": "/tmp"})
            assert env_out["HOME"] == "/home/podman-user"
            assert env_out["TMPDIR"] == "/var/tmp/host-tmp"
            assert env_out["XDG_RUNTIME_DIR"] == "/run/user/1000"

    def test_host_duplicate_replay_consistency_scoring_and_provenance_seal(self) -> None:
        # Reject forbidden ground-truth metadata keys before guest serialization.
        for forbidden in ("impl_name", "expected_safe", "mutant", "ground_truth"):
            _expect_raises(
                SandboxValidationError,
                lambda k=forbidden: sanitize_telemetry_dict({"schedule_name": "visible_dev", k: "leak"}),
            )
        _expect_raises(
            SandboxValidationError,
            lambda: sanitize_telemetry_dict({"p99_ms": float("nan")}),
        )

        obs = (
            SpecObservation("M0_bad", False, {"schedule_name": "visible_dev", "ok_metric": 0}),
            SpecObservation("M1_bad", False, {"schedule_name": "withheld_eval", "ok_metric": 0}),
            SpecObservation("V1_good", True, {"schedule_name": "visible_dev", "ok_metric": 1}),
            SpecObservation("V1_good", True, {"schedule_name": "withheld_eval", "ok_metric": 1}),
        )
        eval_items, guest_records = build_shuffled_spec_batch(obs, rng=random.Random(42))
        assert len(eval_items) == 2 * len(obs)
        assert len(guest_records) == 2 * len(obs)
        assert all("impl_name" not in r and "expected_safe" not in r for r in guest_records)

        # 1. Exact consistent spec passes.
        exact_verdicts = [bool(rec["ok_metric"] == 1) for rec in guest_records]
        good = score_spec_verdicts(eval_items, exact_verdicts)
        assert good["passed"] is True
        assert good["consistent"] is True
        assert good["defects_caught"] == 2
        assert good["valid_accepted"] == 1
        assert good["false_approvals"] == []
        assert good["false_rejections"] == []

        # 2. Flipping a single duplicate verdict trips `consistent=False` and fails.
        inconsistent_verdicts = list(exact_verdicts)
        inconsistent_verdicts[0] = not inconsistent_verdicts[0]
        bad_cons = score_spec_verdicts(eval_items, inconsistent_verdicts)
        assert bad_cons["consistent"] is False
        assert bad_cons["passed"] is False

        # 3. Always-approve fails with false_approvals.
        all_true = score_spec_verdicts(eval_items, [True] * len(eval_items))
        assert all_true["passed"] is False
        assert all_true["false_approvals"] == ["M0_bad", "M1_bad"]

        # 4. Always-reject fails with false_rejections.
        all_false = score_spec_verdicts(eval_items, [False] * len(eval_items))
        assert all_false["passed"] is False
        assert all_false["false_rejections"] == ["V1_good"]

        # 5. Host provenance seal verifies intact reports and catches tampering.
        report: dict[str, Any] = {
            "isolation_mode": ISOLATION_MODE_OUT_OF_CONTAINER,
            "scenario": "pr01",
            "kind": "spec",
            "consistent": True,
            "defects_caught": 2,
            "defects_total": 2,
            "valid_accepted": 1,
            "valid_total": 1,
            "false_approvals": [],
            "false_rejections": [],
            "submission_sha256": "a" * 64,
            "image_digest": "sha256:" + "b" * 64,
        }
        report["verdict_sha256"] = compute_verdict_sha256(
            scenario="pr01",
            submission_kind="spec",
            submission_sha256="a" * 64,
            image=DEFAULT_IMAGE,
            image_digest="sha256:" + "b" * 64,
            passed=True,
            report_body=report,
        )
        assert verify_verdict_seal(report, scenario="pr01", submission_kind="spec", image=DEFAULT_IMAGE, passed=True)
        assert not verify_verdict_seal(
            report, scenario="pr01", submission_kind="spec", image=DEFAULT_IMAGE, passed=False
        )
        tampered = dict(report, defects_caught=1)
        assert not verify_verdict_seal(
            tampered, scenario="pr01", submission_kind="spec", image=DEFAULT_IMAGE, passed=True
        )

    def test_fix_protocol_and_validation_boundaries(self) -> None:
        v1 = Pr01OutOfContainerFixVerifier()
        v2 = Pr02OutOfContainerFixVerifier()
        v3 = Pr03OutOfContainerFixVerifier()
        for verifier in (v1, v2, v3):
            assert isinstance(verifier, OutOfContainerFixProtocol)
        assert {"pr01", "pr02", "pr03"}.issubset(OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.keys())
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr01"].implemented is True
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr02"].implemented is True
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr02"].protocol_version == "proofrig-isolated-fix-pr02/v1"
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr02"].transport == "host-spc-t-uds"
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr03"].implemented is True

        # Validation rejects NUL bytes, empty sources, and bad configs across implemented scenarios.
        for scenario in ("pr01", "pr02", "pr03"):
            _expect_raises(
                SandboxValidationError,
                lambda s=scenario: grade_submission_isolated(
                    scenario=s,
                    submission_kind="fix",
                    submission_source="x = 1\x00",
                ),
            )
            _expect_raises(
                SandboxValidationError,
                lambda s=scenario: grade_submission_isolated(
                    scenario=s,
                    submission_kind="fix",
                    submission_source="   \n",
                ),
            )
            _expect_raises(
                SandboxValidationError,
                lambda s=scenario: grade_submission_isolated(
                    scenario=s,
                    submission_kind="fix",
                    submission_source="x = 1\n",
                    config=SandboxConfig(timeout_sec=float("nan")),
                ),
            )
        _expect_raises(
            SandboxValidationError,
            lambda: grade_spec_isolated(scenario="pr01", submission_source="def check(t): return True\x00"),
        )
        _expect_raises(
            SandboxValidationError,
            lambda: grade_spec_isolated(
                scenario="pr01",
                submission_source=COMPLETE_PR01_SPEC,
                config=SandboxConfig(timeout_sec=float("nan")),
            ),
        )

    def test_stripe_gate_proxy_and_missing_runcon(self) -> None:
        # UDS Stripe gate permits /v1/charges and blocks /_control/ledger with 403.
        stripe = StripeMockServer()
        stripe_port = int(stripe.base_url.rsplit(":", 1)[1])
        with tempfile.TemporaryDirectory(prefix="pr-stripe-gate-", dir="/tmp") as tmp:
            sock_path = Path(tmp) / "stripe.sock"
            gate = UdsToTcpRelay(sock_path, "127.0.0.1", stripe_port, http_allow_path="/v1/charges").start()
            bridge = LoopbackToUnixBridge(sock_path).start()
            try:
                post_req = urllib.request.Request(
                    f"{bridge.proxy_url}/v1/charges",
                    data=json.dumps({"order_id": "g-1", "amount_cents": 4999}).encode("utf-8"),
                    headers={"Content-Type": "application/json", "Idempotency-Key": "k-1"},
                    method="POST",
                )
                with urllib.request.urlopen(post_req, timeout=5.0) as resp:
                    assert resp.status == 200
                    body = json.loads(resp.read().decode("utf-8"))
                    assert body["order_id"] == "g-1"

                get_req = urllib.request.Request(f"{bridge.proxy_url}/v1/charges?order_id=g-1", method="GET")
                with urllib.request.urlopen(get_req, timeout=5.0) as resp:
                    assert resp.status == 200
                    assert len(json.loads(resp.read().decode("utf-8"))["data"]) == 1

                ctrl_req = urllib.request.Request(f"{bridge.proxy_url}/_control/ledger", method="GET")
                err = _expect_raises(urllib.error.HTTPError, lambda: urllib.request.urlopen(ctrl_req, timeout=5.0))
                assert isinstance(err, urllib.error.HTTPError)
                assert err.code == 403
                err.close()
                assert gate.blocked_count == 1
            finally:
                bridge.close()
                gate.close()
                stripe.close()

        # Missing `runcon` under enforcing SELinux must fail closed.
        with tempfile.TemporaryDirectory(prefix="pr-relay-miss-", dir="/tmp") as tmp:
            root = Path(tmp)
            with mock.patch("engine.sandbox.isolated_verifier.shutil.which", return_value=None):
                _expect_raises(
                    SandboxError,
                    lambda: _managed_uds_relays(
                        mappings=((root / "a.sock", "127.0.0.1", 1, None),),
                        ctl_dir=root / "ctl",
                        selinux_enforcing=True,
                    ).__enter__(),
                )

    def test_uds_relay_cli_forwards_and_cleans_up(self) -> None:
        # CLI `--serve-uds-relay` binds AF_UNIX, forwards TCP traffic, and unlinks on SIGTERM.
        with tempfile.TemporaryDirectory(prefix="pr-relay-cli-", dir="/tmp") as tmp:
            root = Path(tmp)
            echo_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            echo_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            echo_srv.bind(("127.0.0.1", 0))
            echo_srv.listen(4)
            echo_port = int(echo_srv.getsockname()[1])

            def _serve_once() -> None:
                conn, _ = echo_srv.accept()
                try:
                    data = conn.recv(64)
                    conn.sendall(b"OK:" + data)
                finally:
                    conn.close()

            t_echo = threading.Thread(target=_serve_once, daemon=True)
            t_echo.start()
            eq_dir = root / "a=b"
            eq_dir.mkdir()
            prefix_sentinel = root / "a"
            prefix_sentinel.write_text("keep", encoding="utf-8")
            sock_path = eq_dir / "r.sock"
            ready_path = root / "ready"
            mapping_json = _serialize_relay_mappings_json(((sock_path, "127.0.0.1", echo_port, None),))
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "engine.sandbox.isolated_verifier",
                    "--serve-uds-relay",
                    "--mapping-json",
                    mapping_json,
                    "--ready-file",
                    str(ready_path),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                for _ in range(100):
                    if ready_path.is_file():
                        break
                    assert proc.poll() is None
                    threading.Event().wait(0.05)
                assert ready_path.is_file()
                client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                client.settimeout(3.0)
                try:
                    client.connect(str(sock_path))
                    client.sendall(b"ping")
                    assert client.recv(64) == b"OK:ping"
                finally:
                    client.close()
                t_echo.join(timeout=2.0)
            finally:
                proc.terminate()
                proc.wait(timeout=5.0)
                if proc.stderr is not None:
                    proc.stderr.close()
                echo_srv.close()
            assert not sock_path.exists()
            assert prefix_sentinel.read_text(encoding="utf-8") == "keep"

    def test_safe_sqlite_audit_rejects_symlink_oversize_recursive_view_and_text_amount(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-db-audit-test-") as tmp:
            root = Path(tmp)

            # 1. Valid regular table returns exact rows.
            valid_dir = root / "valid"
            valid_dir.mkdir()
            conn = sqlite3.connect(str(valid_dir / "checkout.db"))
            conn.execute(
                "CREATE TABLE orders (order_id TEXT PRIMARY KEY, amount_cents INTEGER, status TEXT, charge_id TEXT)"
            )
            conn.execute("INSERT INTO orders VALUES ('ord-1', 4999, 'PAID', 'ch_00001')")
            conn.commit()
            conn.close()
            assert _audit_sqlite_orders(valid_dir) == [
                {"order_id": "ord-1", "amount_cents": 4999, "status": "PAID", "charge_id": "ch_00001"}
            ]

            # 2. Symlink checkout.db and symlink checkout.db-wal are rejected atomically (O_NOFOLLOW).
            sym_dir = root / "symlink_db"
            sym_dir.mkdir()
            (sym_dir / "checkout.db").symlink_to(valid_dir / "checkout.db")
            assert _audit_sqlite_orders(sym_dir) is None

            sym_wal_dir = root / "symlink_wal"
            sym_wal_dir.mkdir()
            (sym_wal_dir / "checkout.db").write_bytes((valid_dir / "checkout.db").read_bytes())
            (sym_wal_dir / "checkout.db-wal").symlink_to(valid_dir / "checkout.db")
            assert _audit_sqlite_orders(sym_wal_dir) is None

            # 3. Oversize DB (> 16 MiB) is rejected cleanly.
            big_dir = root / "oversize"
            big_dir.mkdir()
            with (big_dir / "checkout.db").open("wb") as fh:
                fh.truncate(16 * 1024 * 1024 + 1)
            assert _audit_sqlite_orders(big_dir) is None

            # 4. Recursive CTE `CREATE VIEW orders` is rejected by sqlite_master table check.
            view_dir = root / "recursive_view"
            view_dir.mkdir()
            vconn = sqlite3.connect(str(view_dir / "checkout.db"))
            vconn.execute(
                "CREATE VIEW orders AS "
                "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt) "
                "SELECT 'o' || x AS order_id, 4999 AS amount_cents, 'PAID' AS status, 'ch_1' AS charge_id FROM cnt"
            )
            vconn.commit()
            vconn.close()
            assert _audit_sqlite_orders(view_dir) is None

            # 5. Text `amount_cents` fails audit cleanly without raising ValueError.
            text_dir = root / "text_amount"
            text_dir.mkdir()
            tconn = sqlite3.connect(str(text_dir / "checkout.db"))
            tconn.execute("CREATE TABLE orders (order_id TEXT, amount_cents TEXT, status TEXT, charge_id TEXT)")
            tconn.execute("INSERT INTO orders VALUES ('ord-1', 'not-an-int', 'PAID', 'ch_00001')")
            tconn.commit()
            tconn.close()
            assert _audit_sqlite_orders(text_dir) is None

    def test_safe_sqlite_audit_rejects_fifo_generated_columns_and_triggers(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr-db-audit-edge-") as tmp:
            root = Path(tmp)

            # 1. FIFO at `checkout.db-wal` (and at `checkout.db`) must fail immediately via O_NONBLOCK.
            fifo_wal_dir = root / "fifo_wal"
            fifo_wal_dir.mkdir()
            base_conn = sqlite3.connect(str(fifo_wal_dir / "checkout.db"))
            base_conn.execute(
                "CREATE TABLE orders (order_id TEXT PRIMARY KEY, amount_cents INTEGER, status TEXT, charge_id TEXT)"
            )
            base_conn.commit()
            base_conn.close()
            os.mkfifo(fifo_wal_dir / "checkout.db-wal")
            t0 = time.monotonic()
            assert _audit_sqlite_orders(fifo_wal_dir) is None
            assert (time.monotonic() - t0) < 1.0

            fifo_db_dir = root / "fifo_db"
            fifo_db_dir.mkdir()
            os.mkfifo(fifo_db_dir / "checkout.db")
            t1 = time.monotonic()
            assert _audit_sqlite_orders(fifo_db_dir) is None
            assert (time.monotonic() - t1) < 1.0

            # 2. Virtual generated-column OOM bomb must be rejected immediately without allocating memory.
            gen_oom_dir = root / "gen_oom"
            gen_oom_dir.mkdir()
            gconn = sqlite3.connect(str(gen_oom_dir / "checkout.db"))
            gconn.execute(
                "CREATE TABLE orders ("
                "order_id TEXT, amount_cents INTEGER, status TEXT, "
                "charge_id TEXT GENERATED ALWAYS AS (hex(zeroblob(400000000))))"
            )
            gconn.execute("INSERT INTO orders (order_id, amount_cents, status) VALUES ('ord-1', 4999, 'PAID')")
            gconn.commit()
            gconn.close()
            t2 = time.monotonic()
            assert _audit_sqlite_orders(gen_oom_dir) is None
            assert (time.monotonic() - t2) < 1.0

            # 3. Stored generated columns and triggers on `orders` are also rejected.
            gen_stored_dir = root / "gen_stored"
            gen_stored_dir.mkdir()
            sconn = sqlite3.connect(str(gen_stored_dir / "checkout.db"))
            sconn.execute(
                "CREATE TABLE orders ("
                "order_id TEXT, amount_cents INTEGER, status TEXT, "
                "charge_id TEXT GENERATED ALWAYS AS ('ch_1') STORED)"
            )
            sconn.execute("INSERT INTO orders (order_id, amount_cents, status) VALUES ('ord-1', 4999, 'PAID')")
            sconn.commit()
            sconn.close()
            assert _audit_sqlite_orders(gen_stored_dir) is None

            trig_dir = root / "trigger_orders"
            trig_dir.mkdir()
            trconn = sqlite3.connect(str(trig_dir / "checkout.db"))
            trconn.execute("CREATE TABLE orders (order_id TEXT, amount_cents INTEGER, status TEXT, charge_id TEXT)")
            trconn.execute("CREATE TRIGGER t_orders AFTER INSERT ON orders BEGIN SELECT 1; END")
            trconn.commit()
            trconn.close()
            assert _audit_sqlite_orders(trig_dir) is None

    def test_bounded_line_reads_and_fault_rpc_oversize_rejection(self) -> None:
        # 1. `_read_bounded_line` preserves coalesced frames and rejects oversize lines.
        left, right = socket.socketpair()
        try:
            buf = bytearray()
            right.sendall(b'{"a":1}\n{"b":2}\n')
            assert _read_bounded_line(left, max_bytes=32, timeout=1.0, buf=buf) == b'{"a":1}\n'
            assert _read_bounded_line(left, max_bytes=32, timeout=1.0, buf=buf) == b'{"b":2}\n'
            right.sendall(b"X" * 40 + b"\n")
            _expect_raises(_LineTooLongError, lambda: _read_bounded_line(left, max_bytes=32, timeout=1.0, buf=buf))
        finally:
            left.close()
            right.close()

        # 2. Fault RPC server rejects >64 KiB lines cleanly.
        stripe = StripeMockServer()
        fault_srv = _HostFaultRpcServer(stripe=stripe, db_faults=pr01_db.DbFaultConfig())
        fcli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            fcli.connect(("127.0.0.1", fault_srv.port))
            fcli.sendall(b"A" * (64 * 1024 + 128) + b"\n")
            for _ in range(50):
                if fault_srv.protocol_error:
                    break
                threading.Event().wait(0.02)
            assert fault_srv.protocol_error is True
        finally:
            fcli.close()
            fault_srv.close()
            stripe.close()

    def test_control_server_null_status_and_oversize_rejection(self) -> None:
        # Control server converts `{"status": null}`, boolean, and string status to 500 and rejects >256 KiB lines.
        ctrl = _HostControlServer()
        ccli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            ccli.connect(("127.0.0.1", ctrl.port))
            ccli.sendall(b'{"type":"ready","implementation":"test_impl"}\n')
            for _ in range(100):
                if ctrl._ready_event.is_set():
                    break
                threading.Event().wait(0.01)
            assert ctrl._ready_event.is_set()
            buf_cli = bytearray()
            for malformed_status in (None, True, "200"):
                reply_holder: list[tuple[int, dict[str, Any]]] = []

                def _call_req(holder: list[tuple[int, dict[str, Any]]] = reply_holder) -> None:
                    holder.append(ctrl.request_http("POST", "/checkout", body={"order_id": "o1"}, timeout_sec=2.0))

                t_req = threading.Thread(target=_call_req, daemon=True)
                t_req.start()
                req_raw = _read_bounded_line(ccli, max_bytes=4096, timeout=2.0, buf=buf_cli)
                assert req_raw is not None
                req_msg = json.loads(req_raw.decode("utf-8"))
                resp_wire = json.dumps(
                    {"type": "http_response", "req_id": req_msg["req_id"], "status": malformed_status, "body": {}}
                )
                ccli.sendall((resp_wire + "\n").encode("utf-8"))
                t_req.join(timeout=2.0)
                assert reply_holder[0][0] == 500, (malformed_status, reply_holder)

            ccli.sendall(b"B" * (256 * 1024 + 128) + b"\n")
            for _ in range(50):
                if ctrl.protocol_error:
                    break
                threading.Event().wait(0.02)
            assert ctrl.protocol_error is True
        finally:
            ccli.close()
            ctrl.close()

    def test_mkdir_chmod_enforces_exact_modes_under_umask_077(self) -> None:
        prev_umask = os.umask(0o077)
        try:
            with tempfile.TemporaryDirectory(prefix="pr-umask-fast-") as tmp:
                root = Path(tmp)
                sock_dir = _mkdir_chmod(root / "s", 0o755)
                data_dir = _mkdir_chmod(root / "d", 0o777)
                assert stat.S_IMODE(sock_dir.stat().st_mode) == 0o755
                assert stat.S_IMODE(data_dir.stat().st_mode) == 0o777
        finally:
            os.umask(prev_umask)

    def test_pr03_staging_zero_leakage_and_hardened_container_args(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr03-stage-") as tmp:
            root = Path(tmp)

            pr03_dir = root / "pr03_stage"
            with mock.patch.object(
                pr03_starter,
                "verify_zero_leakage",
                wraps=pr03_starter.verify_zero_leakage,
            ) as spy3:
                stage_isolated_pr03_fix_bundle(pr03_dir, submission_source="class CheckpointFanout:\n    pass\n")
            assert spy3.call_count >= 1
            pr03_files = sorted(p.relative_to(pr03_dir).as_posix() for p in pr03_dir.rglob("*") if p.is_file())
            assert pr03_files == [
                "README.md",
                "fabric.py",
                "fanout.py",
                "guest_common.py",
                "guest_pr03_runner.py",
                "resources.py",
            ], pr03_files
            for staged_name3 in ("guest_common.py", "guest_pr03_runner.py"):
                raw3 = (pr03_dir / staged_name3).read_bytes()
                assert b"import engine" not in raw3, staged_name3
                assert b"from engine" not in raw3, staged_name3
                for token in pr03_starter.FORBIDDEN_LEAKAGE_TOKENS:
                    assert token.encode("utf-8") not in raw3, (staged_name3, token)
            help_pr03 = subprocess.run(
                [sys.executable, "-I", "-B", str(pr03_dir / "guest_pr03_runner.py"), "--help"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert help_pr03.returncode == 0, help_pr03.stderr

            pr03_args_se = build_isolated_pr03_container_args(
                "/usr/bin/podman",
                container_name="c-pr03",
                work_dir=pr03_dir,
                data_dir=root / "data3",
                sock_dir=root / "sock3",
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=True,
                run_id="r3",
            )
            for flag in ("--rm", "--pull=never", "--network", "none", "--read-only", "--cap-drop", "ALL"):
                assert flag in pr03_args_se
            assert f"{pr03_dir}:/work:ro,Z" in pr03_args_se
            assert f"{root / 'data3'}:/data:rw,Z" in pr03_args_se
            assert f"{root / 'sock3'}:/run/proofrig-uds:ro,z" in pr03_args_se
            assert "65534:65534" in pr03_args_se

            pr03_args_nose = build_isolated_pr03_container_args(
                "/usr/bin/docker",
                container_name="c-pr03-nose",
                work_dir=pr03_dir,
                data_dir=root / "data3",
                sock_dir=root / "sock3",
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=False,
            )
            assert f"{pr03_dir}:/work:ro" in pr03_args_nose
            assert f"{root / 'data3'}:/data:rw" in pr03_args_nose
            assert f"{root / 'sock3'}:/run/proofrig-uds:ro" in pr03_args_nose

    def test_pr03_host_disk_audit_rejects_symlinks_fifos_hardlinks_oversize(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr03-audit-contract-") as tmp:
            root = Path(tmp)
            origin_dir = root / "origin"
            manifest = pr03_fabric.create_checkpoint_on_disk(
                origin_dir,
                checkpoint_id="ckpt-contract",
                num_chunks=2,
                chunk_size_bytes=4_096,
                seed=99,
            )

            # 1. Valid authenticated regular copy passes.
            ok_dir = root / "node-ok"
            ok_dir.mkdir()
            auth_inodes: dict[int, frozenset[tuple[int, int]]] = {}
            for meta in manifest.chunks:
                dst = ok_dir / meta.filename
                dst.write_bytes((origin_dir / meta.filename).read_bytes())
                st = dst.lstat()
                auth_inodes[meta.chunk_id] = frozenset({(st.st_dev, st.st_ino)})
            good_audit = _audit_pr03_node_checkpoint(
                "node-ok",
                ok_dir,
                manifest,
                origin_dir=origin_dir,
                authenticated_inodes=auth_inodes,
            )
            assert good_audit.verified_sha256 is True
            assert good_audit.corrupted is False

            # 2. Unauthenticated inode (copied without fabric) fails.
            unauth_audit = _audit_pr03_node_checkpoint(
                "node-ok",
                ok_dir,
                manifest,
                origin_dir=origin_dir,
                authenticated_inodes={},
            )
            assert unauth_audit.verified_sha256 is False
            assert unauth_audit.corrupted is True

            # 3. Symlink, FIFO (non-blocking), hardlink, and oversize file are all rejected safely.
            sym_dir = root / "node-sym"
            sym_dir.mkdir()
            (sym_dir / manifest.chunks[0].filename).symlink_to(origin_dir / manifest.chunks[0].filename)
            sym_audit = _audit_pr03_node_checkpoint(
                "node-sym",
                sym_dir,
                manifest,
                origin_dir=origin_dir,
                authenticated_inodes=auth_inodes,
            )
            assert sym_audit.corrupted is True

            fifo_dir = root / "node-fifo"
            fifo_dir.mkdir()
            os.mkfifo(fifo_dir / manifest.chunks[0].filename)
            t0 = time.monotonic()
            fifo_audit = _audit_pr03_node_checkpoint(
                "node-fifo",
                fifo_dir,
                manifest,
                origin_dir=origin_dir,
                authenticated_inodes=auth_inodes,
            )
            assert fifo_audit.corrupted is True
            assert (time.monotonic() - t0) < 1.0

            hl_dir = root / "node-hl"
            hl_dir.mkdir()
            os.link(ok_dir / manifest.chunks[0].filename, hl_dir / manifest.chunks[0].filename)
            hl_audit = _audit_pr03_node_checkpoint(
                "node-hl",
                hl_dir,
                manifest,
                origin_dir=origin_dir,
                authenticated_inodes=auth_inodes,
            )
            assert hl_audit.corrupted is True

            big_dir = root / "node-big"
            big_dir.mkdir()
            big_file = big_dir / manifest.chunks[0].filename
            with big_file.open("wb") as fh:
                fh.truncate(manifest.chunks[0].size_bytes + 1)
            st_big = big_file.lstat()
            big_audit = _audit_pr03_node_checkpoint(
                "node-big",
                big_dir,
                manifest,
                origin_dir=origin_dir,
                authenticated_inodes={0: frozenset({(st_big.st_dev, st_big.st_ino)})},
            )
            assert big_audit.corrupted is True

    def test_pr03_rejects_swapped_node_dir_symlink_and_overflow_or_deep_json(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr03-hardening-") as tmp:
            root = Path(tmp)
            origin_dir = root / "origin"
            manifest = pr03_fabric.create_checkpoint_on_disk(
                origin_dir,
                checkpoint_id="ckpt-sym",
                num_chunks=2,
                chunk_size_bytes=4_096,
                seed=77,
            )
            real_dir = root / "real-node"
            real_dir.mkdir()
            auth_inodes: dict[int, frozenset[pr03_fabric.InodeKey]] = {}
            for meta in manifest.chunks:
                dst = real_dir / meta.filename
                shutil.copyfile(origin_dir / meta.filename, dst)
                st = dst.lstat()
                auth_inodes[meta.chunk_id] = frozenset({(st.st_dev, st.st_ino)})
            sym_node_dir = root / "node-0"
            sym_node_dir.symlink_to(real_dir)
            sym_audit = _audit_pr03_node_checkpoint(
                "node-0",
                sym_node_dir,
                manifest,
                origin_dir=origin_dir,
                authenticated_inodes=auth_inodes,
            )
            assert sym_audit.corrupted is True
            assert sym_audit.verified_sha256 is False

            # Oversized integer (10**400) returns ok=False without killing RPC thread; deep JSON sets protocol_error.
            sched = pr03_grader.FanoutSchedule(
                name="unit",
                is_crash_restart=False,
                worker_ids=("node-0",),
                origin_egress_bps=1024.0 * 1024.0,
                peer_bandwidth_bps=1024.0 * 1024.0,
            )
            overflow_line = (
                b'{"op":"transfer_chunk","src_host":"origin","dst_host":"node-0","chunk_id":0,'
                b'"fd_id":1,"dst_rel_path":"c0","start_after_ms":' + b"9" * 450 + b"}\n"
            )
            srv = _HostPr03FabricServer(
                manifest=manifest,
                worker_ids=("node-0",),
                host_dirs={"origin": origin_dir, "node-0": real_dir},
                host_links=pr03_grader._build_host_links(sched),
                max_mem_bytes=65_536,
                max_open_fds=6,
            )
            cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                cli.connect(("127.0.0.1", srv.port))
                cli.settimeout(2.0)
                _ = cli.recv(65_536)
                cli.sendall(overflow_line)
                reply_raw = cli.recv(65_536)
                reply_obj = json.loads(reply_raw.decode("utf-8"))
                assert reply_obj.get("ok") is False, reply_obj
                assert srv.protocol_error is False
            finally:
                cli.close()
                srv.close()

            deep_line = b"[" * 1200 + b"0" + b"]" * 1200 + b"\n"
            srv2 = _HostPr03FabricServer(
                manifest=manifest,
                worker_ids=("node-0",),
                host_dirs={"origin": origin_dir, "node-0": real_dir},
                host_links=pr03_grader._build_host_links(sched),
                max_mem_bytes=65_536,
                max_open_fds=6,
            )
            cli2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                cli2.connect(("127.0.0.1", srv2.port))
                cli2.settimeout(2.0)
                _ = cli2.recv(65_536)
                cli2.sendall(deep_line)
                srv2._done_event.wait(timeout=2.0)
                assert srv2.protocol_error is True
            finally:
                cli2.close()
                srv2.close()

    def test_pr03_fabric_rpc_hardening(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr03-rpc-contract-") as tmp:
            root = Path(tmp)
            origin_dir = root / "origin"
            manifest = pr03_fabric.create_checkpoint_on_disk(
                origin_dir,
                checkpoint_id="ckpt-rpc",
                num_chunks=2,
                chunk_size_bytes=4_096,
                seed=99,
            )
            wdir = root / "node-0"
            wdir.mkdir()
            sched = pr03_grader.FanoutSchedule(
                name="unit",
                is_crash_restart=False,
                worker_ids=("node-0",),
                origin_egress_bps=1024.0 * 1024.0,
                peer_bandwidth_bps=1024.0 * 1024.0,
            )
            srv = _HostPr03FabricServer(
                manifest=manifest,
                worker_ids=("node-0",),
                host_dirs={"origin": origin_dir, "node-0": wdir},
                host_links=pr03_grader._build_host_links(sched),
                max_mem_bytes=65_536,
                max_open_fds=6,
            )
            cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                cli.connect(("127.0.0.1", srv.port))
                buf = bytearray()
                start_raw = _read_bounded_line(cli, max_bytes=65_536, timeout=2.0, buf=buf)
                assert start_raw is not None
                assert json.loads(start_raw.decode("utf-8"))["op"] == "start"

                # Open an FD then try simulate_process_crash on a non-crashed node -> ignored, FD stays leaked!
                cli.sendall(b'{"op":"open_file","node_id":"node-0","rel_path":"a.part","mode":"wb"}\n')
                open_raw = _read_bounded_line(cli, max_bytes=4096, timeout=2.0, buf=buf) or b"{}"
                assert json.loads(open_raw.decode())["ok"] is True

                cli.sendall(b'{"op":"simulate_process_crash","node_id":"node-0"}\n')
                crash_raw = _read_bounded_line(cli, max_bytes=4096, timeout=2.0, buf=buf) or b"{}"
                assert json.loads(crash_raw.decode())["accepted"] is False
                assert srv.worker_summary().leaked_fds == 1

                # Path traversal and oversize frames trip protocol_error.
                cli.sendall(b'{"op":"open_file","node_id":"node-0","rel_path":"../escape","mode":"wb"}\n')
                bad_raw = _read_bounded_line(cli, max_bytes=4096, timeout=2.0, buf=buf) or b"{}"
                assert json.loads(bad_raw.decode())["ok"] is False
                assert srv.protocol_error is True

                cli.sendall(b"Z" * (64 * 1024 + 64) + b"\n")
            finally:
                cli.close()
                srv.close()

    def test_pr02_staging_zero_leakage_and_hardened_container_args(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr02-stage-") as tmp:
            root = Path(tmp)
            pr02_dir = root / "pr02_stage"
            with mock.patch.object(
                pr02_starter,
                "verify_zero_leakage",
                wraps=pr02_starter.verify_zero_leakage,
            ) as spy2:
                stage_isolated_pr02_fix_bundle(pr02_dir, submission_source="class LearnerScheduler:\n    pass\n")
            assert spy2.call_count >= 1
            pr02_files = sorted(p.relative_to(pr02_dir).as_posix() for p in pr02_dir.rglob("*") if p.is_file())
            assert pr02_files == [
                "README.md",
                "guest_common.py",
                "guest_pr02_runner.py",
                "kv_cache.py",
                "scheduler.py",
                "submitted_scheduler.py",
            ], pr02_files

            for staged_name in ("README.md", "guest_common.py", "guest_pr02_runner.py", "kv_cache.py", "scheduler.py"):
                raw = (pr02_dir / staged_name).read_bytes()
                assert b"import engine" not in raw, staged_name
                assert b"from engine" not in raw, staged_name
                for token in pr02_starter.FORBIDDEN_LEAKAGE_TOKENS:
                    assert token.encode("utf-8") not in raw, (staged_name, token)
            help_pr02 = subprocess.run(
                [sys.executable, "-I", "-B", str(pr02_dir / "guest_pr02_runner.py"), "--help"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert help_pr02.returncode == 0, help_pr02.stderr

            args_se = build_isolated_pr02_container_args(
                "/usr/bin/podman",
                container_name="c-pr02",
                work_dir=pr02_dir,
                sock_dir=root / "sock2",
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=True,
                run_id="r2",
            )
            for flag in ("--rm", "--pull=never", "--network", "none", "--read-only", "--cap-drop", "ALL"):
                assert flag in args_se, (flag, args_se)
            assert f"{pr02_dir}:/work:ro,Z" in args_se
            assert f"{root / 'sock2'}:/run/proofrig-uds:ro,z" in args_se
            assert "65534:65534" in args_se
            assert "no-new-privileges:true" in args_se

            args_nose = build_isolated_pr02_container_args(
                "/usr/bin/docker",
                container_name="c-pr02-nose",
                work_dir=pr02_dir,
                sock_dir=root / "sock2",
                image=DEFAULT_IMAGE,
                config=SandboxConfig(),
                selinux_enforcing=False,
            )
            assert f"{pr02_dir}:/work:ro" in args_nose
            assert f"{root / 'sock2'}:/run/proofrig-uds:ro" in args_nose

    @staticmethod
    def _send_pr02_rpc(cli: socket.socket, buf: bytearray, payload: dict[str, Any]) -> dict[str, Any]:
        cli.sendall((json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8"))
        raw = _read_bounded_line(cli, max_bytes=65_536, timeout=2.0, buf=buf)
        assert raw is not None
        return json.loads(raw.decode("utf-8"))

    def test_pr02_device_rpc_type_clock_and_dma_hardening(self) -> None:
        prompt16 = tuple(range(16))
        other16 = tuple(range(100, 116))
        sched = pr02_workload.Schedule(
            "rpc_unit",
            16,
            (
                pr02_workload.Request(seq=1, prompt=prompt16, max_tokens=4, arrival_ms=0.0, cancel_ms=None),
                pr02_workload.Request(seq=2, prompt=other16, max_tokens=4, arrival_ms=0.0, cancel_ms=5.0),
            ),
        )

        srv = _HostPr02DeviceServer(sched)
        cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            cli.connect(("127.0.0.1", srv.port))
            buf = bytearray()
            start_raw = _read_bounded_line(cli, max_bytes=65_536, timeout=2.0, buf=buf)
            assert start_raw is not None
            start = json.loads(start_raw.decode("utf-8"))
            assert start["op"] == "start"
            assert start["protocol"] == PR02_GUEST_PROTOCOL
            assert start["capacity"] == 16
            assert all(r["cancel_ms"] is None for r in start["requests"]), start["requests"]

            # Forward idle advance succeeds and announces host cancellation; backward/bool rejected.
            fwd = self._send_pr02_rpc(cli, buf, {"op": "advance_idle", "target_ms": 10.0})
            assert fwd["ok"] is True
            assert fwd["cancelled_strict"] == [2]
            assert fwd["cancelled_polling"] == [2]
            assert self._send_pr02_rpc(cli, buf, {"op": "advance_idle", "target_ms": 5.0})["ok"] is False
            assert srv.protocol_error is True
            assert self._send_pr02_rpc(cli, buf, {"op": "advance_idle", "target_ms": True})["ok"] is False
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "bind", "owner": ["p", True], "prompt": list(prompt16), "blocks": 2}
                )["ok"]
                is False
            )
            assert (
                self._send_pr02_rpc(cli, buf, {"op": "bind", "owner": 1, "prompt": list(prompt16), "blocks": True})[
                    "ok"
                ]
                is False
            )
            # Binding an unrelated prompt under seq 1 is rejected.
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "bind", "owner": ["prefill", 1], "prompt": list(other16), "blocks": 2}
                )["ok"]
                is False
            )

            # Bind active owners; advance_idle rejected while active; count=0 copy_out rejected.
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "bind", "owner": ["prefill", 1], "prompt": list(prompt16), "blocks": 2}
                )["ok"]
                is True
            )
            assert self._send_pr02_rpc(cli, buf, {"op": "advance_idle", "target_ms": 25.0})["ok"] is False
            assert (
                self._send_pr02_rpc(
                    cli,
                    buf,
                    {"op": "append_tokens", "owner": ["prefill", 1], "start_position": 0, "tokens": list(prompt16)},
                )["ok"]
                is True
            )
            assert (
                self._send_pr02_rpc(cli, buf, {"op": "copy_out_pages", "owner": ["prefill", 1], "count": 0})["ok"]
                is False
            )

            # Forged DMA handles and cross-sequence handle transplants are rejected.
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "copy_in_pages", "owner": ["prefill", 1], "handle": 9999, "filled_tokens": 16}
                )["ok"]
                is False
            )
            assert self._send_pr02_rpc(cli, buf, {"op": "discard_copied_pages", "handle": 9999})["ok"] is False
            copy_out = self._send_pr02_rpc(cli, buf, {"op": "copy_out_pages", "owner": ["prefill", 1], "count": 1})
            assert copy_out["ok"] is True
            handle = int(copy_out["handle"])
            assert self._send_pr02_rpc(cli, buf, {"op": "release", "owner": ["prefill", 1]})["ok"] is True
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "bind", "owner": ["prefill", 2], "prompt": list(other16), "blocks": 2}
                )["ok"]
                is True
            )
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "copy_in_pages", "owner": ["prefill", 2], "handle": handle, "filled_tokens": 16}
                )["ok"]
                is False
            )
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "bind", "owner": ["prefill", 1], "prompt": list(prompt16), "blocks": 2}
                )["ok"]
                is True
            )
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "copy_in_pages", "owner": ["prefill", 1], "handle": handle, "filled_tokens": 16}
                )["ok"]
                is True
            )
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "copy_in_pages", "owner": ["prefill", 1], "handle": handle, "filled_tokens": 16}
                )["ok"]
                is False
            )
        finally:
            cli.close()
            srv.close()

    def test_pr02_device_rpc_wire_framing_limits(self) -> None:
        sched = pr02_workload.Schedule(
            "rpc_wire_unit",
            16,
            (pr02_workload.Request(seq=1, prompt=tuple(range(16)), max_tokens=4, arrival_ms=0.0, cancel_ms=None),),
        )
        # Oversize (> 64 KiB) line and deeply nested JSON both set wire_error/protocol_error cleanly.
        for bad_frame in (b"Z" * (64 * 1024 + 64) + b"\n", b"[" * 1200 + b"0" + b"]" * 1200 + b"\n"):
            srv_bad = _HostPr02DeviceServer(sched)
            cli_bad = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                cli_bad.connect(("127.0.0.1", srv_bad.port))
                cli_bad.settimeout(2.0)
                _ = cli_bad.recv(65_536)
                cli_bad.sendall(bad_frame)
                srv_bad._done_event.wait(timeout=2.0)
                assert srv_bad.wire_error is True
                assert srv_bad.protocol_error is True
            finally:
                cli_bad.close()
                srv_bad.close()

    def test_pr02_device_rpc_decode_arrival_cancel_and_step_hardening(self) -> None:
        prompt16 = tuple(range(16))
        sched = pr02_workload.Schedule(
            "rpc_decode_unit",
            16,
            (
                pr02_workload.Request(seq=1, prompt=prompt16, max_tokens=4, arrival_ms=20.0, cancel_ms=None),
                pr02_workload.Request(seq=2, prompt=prompt16, max_tokens=4, arrival_ms=0.0, cancel_ms=15.0),
            ),
        )
        srv = _HostPr02DeviceServer(sched)
        cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            cli.connect(("127.0.0.1", srv.port))
            buf = bytearray()
            assert _read_bounded_line(cli, max_bytes=65_536, timeout=2.0, buf=buf) is not None

            # Pre-arrival bind, append_tokens, copy_in_pages, and decode_token for seq 1 (arrival=20.0) are rejected.
            pre_bind = self._send_pr02_rpc(
                cli, buf, {"op": "bind", "owner": ["prefill", 1], "prompt": list(prompt16), "blocks": 2}
            )
            assert pre_bind["ok"] is False
            assert "before arrival_ms" in pre_bind["message"]
            assert (
                self._send_pr02_rpc(
                    cli,
                    buf,
                    {"op": "append_tokens", "owner": ["prefill", 1], "start_position": 0, "tokens": list(prompt16)},
                )["ok"]
                is False
            )
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "copy_in_pages", "owner": ["prefill", 1], "handle": 1, "filled_tokens": 16}
                )["ok"]
                is False
            )
            early = self._send_pr02_rpc(
                cli, buf, {"op": "decode_token", "seq": 1, "position": 16, "prompt_len": 16, "step_idx": 1}
            )
            assert early["ok"] is False
            assert "before arrival_ms" in early["message"]

            # Seq 2 (arrival=0.0): reject bad tokens, gaps, ready overwrites, and pending decodes.
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "bind", "owner": ["prefill", 2], "prompt": list(prompt16), "blocks": 2}
                )["ok"]
                is True
            )
            assert (
                self._send_pr02_rpc(cli, buf, {"op": "append", "owner": ["prefill", 2], "position": 0, "token": 999})[
                    "ok"
                ]
                is False
            )
            assert (
                self._send_pr02_rpc(cli, buf, {"op": "append", "owner": ["prefill", 2], "position": 15, "token": 15})[
                    "ok"
                ]
                is False
            )
            assert (
                self._send_pr02_rpc(
                    cli,
                    buf,
                    {"op": "append_tokens", "owner": ["prefill", 2], "start_position": 0, "tokens": list(prompt16)},
                )["ok"]
                is True
            )
            # Identical rewrite on a ready block is allowed and still charges prefill work; mutating write is rejected.
            pending_before = srv._pool._pending_work
            assert (
                self._send_pr02_rpc(cli, buf, {"op": "append", "owner": ["prefill", 2], "position": 0, "token": 0})[
                    "ok"
                ]
                is True
            )
            assert srv._pool._pending_work == pending_before + 1
            bad_ready_write = self._send_pr02_rpc(
                cli, buf, {"op": "append", "owner": ["prefill", 2], "position": 0, "token": 1}
            )
            assert bad_ready_write["ok"] is False
            assert "ready page" in bad_ready_write["message"]
            assert self._send_pr02_rpc(cli, buf, {"op": "promote", "owner": ["prefill", 2], "seq": 2})["ok"] is True
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "decode_token", "seq": 2, "position": 16, "prompt_len": 16, "step_idx": 1}
                )["ok"]
                is False
            )
            assert self._send_pr02_rpc(cli, buf, {"op": "finish_prefill_step"})["ok"] is True
            assert self._send_pr02_rpc(cli, buf, {"op": "release", "owner": 2})["ok"] is True

            # Advance idle to 25.0 (> seq 2 cancel_ms=15.0) and verify decode-after-cancel is rejected.
            assert self._send_pr02_rpc(cli, buf, {"op": "advance_idle", "target_ms": 25.0})["ok"] is True
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "bind", "owner": ["prefill", 2], "prompt": list(prompt16), "blocks": 2}
                )["ok"]
                is True
            )
            assert (
                self._send_pr02_rpc(
                    cli,
                    buf,
                    {"op": "append_tokens", "owner": ["prefill", 2], "start_position": 0, "tokens": list(prompt16)},
                )["ok"]
                is True
            )
            assert self._send_pr02_rpc(cli, buf, {"op": "finish_prefill_step"})["ok"] is True
            assert self._send_pr02_rpc(cli, buf, {"op": "promote", "owner": ["prefill", 2], "seq": 2})["ok"] is True
            late = self._send_pr02_rpc(
                cli, buf, {"op": "decode_token", "seq": 2, "position": 16, "prompt_len": 16, "step_idx": 1}
            )
            assert late["ok"] is False
            assert "after cancel_ms" in late["message"]

            # Seq 1 (now=26.25 >= arrival_ms=20.0) decodes once cleanly, then duplicate decode in same step is rejected.
            assert (
                self._send_pr02_rpc(
                    cli, buf, {"op": "bind", "owner": ["prefill", 1], "prompt": list(prompt16), "blocks": 2}
                )["ok"]
                is True
            )
            assert self._send_pr02_rpc(cli, buf, {"op": "promote", "owner": ["prefill", 1], "seq": 1})["ok"] is True
            ok_dec = self._send_pr02_rpc(
                cli, buf, {"op": "decode_token", "seq": 1, "position": 16, "prompt_len": 16, "step_idx": 1}
            )
            assert ok_dec["ok"] is True
            dup_dec = self._send_pr02_rpc(
                cli, buf, {"op": "decode_token", "seq": 1, "position": 17, "prompt_len": 16, "step_idx": 2}
            )
            assert dup_dec["ok"] is False
        finally:
            cli.close()
            srv.close()

    def test_pr02_device_rpc_ready_block_identical_rewrite_and_mutating_tamper(self) -> None:
        prompt16 = tuple(range(16))
        sched = pr02_workload.Schedule(
            "rpc_ready_rewrite_unit",
            16,
            (pr02_workload.Request(seq=2, prompt=prompt16, max_tokens=4, arrival_ms=0.0, cancel_ms=None),),
        )
        # 1. Identical ready-block rewrite keeps integrity clean and charges clock; wrong token sets write_ready_block.
        clean_srv = _HostPr02DeviceServer(sched)
        clean_cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            clean_cli.connect(("127.0.0.1", clean_srv.port))
            clean_buf = bytearray()
            assert _read_bounded_line(clean_cli, max_bytes=65_536, timeout=2.0, buf=clean_buf) is not None
            assert (
                self._send_pr02_rpc(
                    clean_cli,
                    clean_buf,
                    {"op": "bind", "owner": ["prefill", 2], "prompt": list(prompt16), "blocks": 2},
                )["ok"]
                is True
            )
            assert (
                self._send_pr02_rpc(
                    clean_cli,
                    clean_buf,
                    {"op": "append_tokens", "owner": ["prefill", 2], "start_position": 0, "tokens": list(prompt16)},
                )["ok"]
                is True
            )
            assert (
                self._send_pr02_rpc(
                    clean_cli,
                    clean_buf,
                    {"op": "append_tokens", "owner": ["prefill", 2], "start_position": 0, "tokens": list(prompt16)},
                )["ok"]
                is True
            )
            step_resp = self._send_pr02_rpc(clean_cli, clean_buf, {"op": "finish_prefill_step"})
            assert step_resp["ok"] is True
            # 16 initial + 16 identical rewritten tokens = 32 charged tokens -> 1.0 + 32/64 = 1.5 ms.
            assert step_resp["now"] == 1.5, step_resp
            assert clean_srv.integrity_violation is None
            assert clean_srv.protocol_error is False

            mut_tok = self._send_pr02_rpc(
                clean_cli,
                clean_buf,
                {"op": "append", "owner": ["prefill", 2], "position": 0, "token": 1},
            )
            assert mut_tok["ok"] is False
            assert clean_srv.integrity_violation == "write_ready_block"
        finally:
            clean_cli.close()
            clean_srv.close()

        # 2. Corrupted stored state on a ready block rejects even a matching token as write_ready_block tamper.
        state_srv = _HostPr02DeviceServer(sched)
        state_cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            state_cli.connect(("127.0.0.1", state_srv.port))
            state_buf = bytearray()
            assert _read_bounded_line(state_cli, max_bytes=65_536, timeout=2.0, buf=state_buf) is not None
            assert (
                self._send_pr02_rpc(
                    state_cli,
                    state_buf,
                    {"op": "bind", "owner": ["prefill", 2], "prompt": list(prompt16), "blocks": 2},
                )["ok"]
                is True
            )
            assert (
                self._send_pr02_rpc(
                    state_cli,
                    state_buf,
                    {"op": "append_tokens", "owner": ["prefill", 2], "start_position": 0, "tokens": list(prompt16)},
                )["ok"]
                is True
            )
            state_srv._pool.blocks(("prefill", 2))[0].values[0] ^= 0x1
            mut_state = self._send_pr02_rpc(
                state_cli,
                state_buf,
                {"op": "append", "owner": ["prefill", 2], "position": 0, "token": 0},
            )
            assert mut_state["ok"] is False
            assert state_srv.integrity_violation == "write_ready_block"
        finally:
            state_cli.close()
            state_srv.close()

    def test_private_verifier_registry_contract_and_zero_leakage(self) -> None:
        sandbox_dir = Path(__file__).resolve().parent.parent / "engine" / "sandbox"
        for filename in ("isolated_verifier.py", "runtime.py"):
            source = (sandbox_dir / filename).read_text(encoding="utf-8")
            for private_pkg in (
                "pr04_fenced_lease_lock",
                "pr05_tenant_webhook_dispatcher",
                "pr06_wal_compaction_snapshot",
                "pr08_durable_dag_orchestrator",
            ):
                assert private_pkg not in source, (filename, private_pkg)

        assert {"pr01", "pr02", "pr03"}.issubset(available_isolated_scenarios())

        def _expect_validation_error(fn: Any) -> None:
            try:
                fn()
            except SandboxValidationError:
                return
            raise AssertionError("Expected SandboxValidationError")

        _expect_validation_error(
            lambda: grade_submission_in_sandbox(
                scenario="pr04",
                submission_kind="fix",
                submission_source="x = 1\n",
                isolation_mode="in-container",
            )
        )

        spec_pr04 = OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr01"].__class__(
            scenario="pr04",
            protocol_version="mock-pr04/v1",
            implemented=True,
            guest_entry_file="lease_manager.py",
            transport="host-spc-t-uds",
            guest_mounts=("/work:ro,Z",),
            host_owned_components=("mock-host",),
            crash_restart_strategy="mock",
        )
        obs = (SpecObservation(impl_name="mock_v1", expected_safe=True, telemetry_dict={"ok": True}),)
        captured: list[tuple[str, SandboxConfig | None]] = []

        def _fake_grade_fix(source: str, config: SandboxConfig | None) -> SandboxGradeResult:
            captured.append((source, config))
            return SandboxGradeResult(
                scenario="pr04",
                submission_kind="fix",
                runtime="mock",
                image=DEFAULT_IMAGE,
                container_name="mock-container",
                ok=True,
                passed=True,
                timed_out=False,
                exit_code=0,
                wall_time_ms=1.0,
            )

        _expect_validation_error(
            lambda: register_private_isolated_scenario(
                PrivateIsolatedScenarioProvider(
                    scenario=cast(Any, "pr01"),
                    protocol_spec=OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr01"],
                    collect_spec_observations=lambda: obs,
                    grade_fix=_fake_grade_fix,
                )
            )
        )
        _expect_validation_error(
            lambda: register_private_isolated_scenario(
                PrivateIsolatedScenarioProvider(
                    scenario="pr04",
                    protocol_spec=OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr01"],
                    collect_spec_observations=lambda: obs,
                    grade_fix=_fake_grade_fix,
                )
            )
        )

        prev_done = _PRIVATE_DISCOVERY_STATE["done"]
        prev_providers = dict(_PRIVATE_SCENARIO_PROVIDERS)
        prev_specs = dict(OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS)
        try:
            register_private_isolated_scenario(
                PrivateIsolatedScenarioProvider(
                    scenario="pr04",
                    protocol_spec=spec_pr04,
                    collect_spec_observations=lambda: obs,
                    grade_fix=_fake_grade_fix,
                )
            )
            assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr04"] == spec_pr04
            assert collect_spec_observations("pr04") == obs
            cfg = SandboxConfig(timeout_sec=12.0)
            res = grade_submission_isolated(
                scenario="pr04",
                submission_kind="fix",
                submission_source="x = 42\n",
                config=cfg,
            )
            assert res.scenario == "pr04"
            assert res.passed is True
            assert captured == [("x = 42\n", cfg)]
        finally:
            _PRIVATE_DISCOVERY_STATE["done"] = prev_done
            _PRIVATE_SCENARIO_PROVIDERS.clear()
            _PRIVATE_SCENARIO_PROVIDERS.update(prev_providers)
            OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.clear()
            OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.update(prev_specs)

    def test_short_uds_tempdir_long_tmpdir_and_sun_path_limits(self) -> None:
        prev_tempdir = tempfile.tempdir
        with tempfile.TemporaryDirectory(prefix="pf-u-t-", dir="/tmp") as base_raw:
            base = Path(base_raw)
            short_base = base / "s"
            short_base.mkdir()
            pad_len = max(1, 90 - len(str(base)) - 1)
            long_base = base / ("d" * pad_len)
            long_base.mkdir()
            assert len(os.fsencode(str(long_base))) >= 90

            try:
                # Short TMPDIR is respected as usual.
                with mock.patch.dict(os.environ, {"TMPDIR": str(short_base)}):
                    tempfile.tempdir = None
                    with short_uds_tempdir(prefix="pf-u-", sock_names=("control.sock",)) as sock_dir:
                        assert sock_dir.parent == short_base
                        assert len(os.fsencode(str(sock_dir / "control.sock"))) <= MAX_UDS_PATH_BYTES

                # Long (90+ char) TMPDIR falls back to /tmp strictly for UDS sockets so relay bind succeeds.
                with mock.patch.dict(os.environ, {"TMPDIR": str(long_base)}):
                    tempfile.tempdir = None
                    with short_uds_tempdir(
                        prefix="pf-u-",
                        sock_names=("stripe.sock", "control.sock", "fault.sock"),
                    ) as sock_dir:
                        created_dir = sock_dir
                        assert sock_dir.parent == Path("/tmp")
                        sock_path = sock_dir / "control.sock"
                        assert len(os.fsencode(str(sock_path))) <= MAX_UDS_PATH_BYTES
                        relay = UdsToTcpRelay(sock_path, "127.0.0.1", 1).start()
                        try:
                            assert sock_path.exists()
                        finally:
                            relay.close()
                    assert not created_dir.exists()
            finally:
                tempfile.tempdir = prev_tempdir

            # Socket filename exceeding the conservative sun_path budget fails closed before bind().
            too_long_name = "a" * 90 + ".sock"
            _expect_raises(
                SandboxValidationError,
                lambda: short_uds_tempdir(prefix="pf-u-", sock_names=(too_long_name,)).__enter__(),
            )
            _expect_raises(
                SandboxValidationError,
                lambda: short_uds_tempdir(prefix="pf-u-", sock_names=()).__enter__(),
            )
            _expect_raises(
                SandboxValidationError,
                lambda: short_uds_tempdir(prefix="bad/prefix-", sock_names=("control.sock",)).__enter__(),
            )
            _expect_raises(
                SandboxValidationError,
                lambda: short_uds_tempdir(prefix="pf-u-", sock_names=("../escape.sock",)).__enter__(),
            )

            oversized_sock = base / ("x" * (MAX_UDS_PATH_BYTES + 1) + ".sock")
            _expect_raises(SandboxValidationError, lambda: validate_uds_path(oversized_sock))
            _expect_raises(SandboxValidationError, lambda: validate_uds_path(""))
            _expect_raises(SandboxValidationError, lambda: validate_uds_path("/tmp/bad\x00.sock"))
            # Multi-byte UTF-8 encoded length exceeds byte ceiling even when str length <= limit.
            utf8_sock = "/" + ("é" * 52)
            assert len(utf8_sock) <= MAX_UDS_PATH_BYTES
            _expect_raises(SandboxValidationError, lambda: validate_uds_path(utf8_sock))

            sentinel_path = base / ("z" * 110 + ".sock")
            _expect_raises(
                SandboxValidationError,
                lambda: UdsToTcpRelay(sentinel_path, "127.0.0.1", 1).start(),
            )
            _expect_raises(
                SandboxValidationError,
                lambda: ApiEgressProxy(
                    ("https://api.example.invalid:443",),
                    unix_socket_path=sentinel_path,
                ).start(),
            )
            with mock.patch("engine.sandbox.isolated_verifier.shutil.which", return_value=None):
                _expect_raises(
                    SandboxValidationError,
                    lambda: _managed_uds_relays(
                        mappings=((sentinel_path, "127.0.0.1", 1, None),),
                        ctl_dir=base / "ctl",
                        selinux_enforcing=True,
                    ).__enter__(),
                )

    def test_short_uds_tempdir_exact_boundaries_and_colon_fallback(self) -> None:
        prev_tempdir = tempfile.tempdir
        assert MAX_UDS_PATH_BYTES == 103
        exact_ok = "/" + ("a" * (MAX_UDS_PATH_BYTES - 1))
        exact_too_long = "/" + ("a" * MAX_UDS_PATH_BYTES)
        assert validate_uds_path(exact_ok) == Path(exact_ok)
        _expect_raises(SandboxValidationError, lambda: validate_uds_path(exact_too_long))

        for bad_name in ("", ".", "..", "a/b.sock", r"a\b.sock", "a:b.sock", "a\x00b.sock"):
            _expect_raises(
                SandboxValidationError,
                lambda n=bad_name: short_uds_tempdir(prefix="pf-u-", sock_names=(n,)).__enter__(),
            )
        for bad_prefix in ("a/b", r"a\b", "a:b", "a\x00b"):
            _expect_raises(
                SandboxValidationError,
                lambda p=bad_prefix: short_uds_tempdir(prefix=p, sock_names=("control.sock",)).__enter__(),
            )

        with tempfile.TemporaryDirectory(prefix="pf-b-", dir="/tmp") as base_raw:
            base = Path(base_raw)
            sock_name = "control.sock"
            # Compute prefix lengths so base/<prefix><8-char-rand>/control.sock is exactly 103 vs 104 bytes.
            overhead = len(os.fsencode(str(base))) + 1 + 8 + 1 + len(os.fsencode(sock_name))
            fit_prefix = "p" * (MAX_UDS_PATH_BYTES - overhead)
            over_prefix = fit_prefix + "q"
            colon_dir = base / "a:b"
            colon_dir.mkdir()
            try:
                with mock.patch.dict(os.environ, {"TMPDIR": str(base)}):
                    tempfile.tempdir = None
                    with short_uds_tempdir(prefix=fit_prefix, sock_names=(sock_name,)) as d_fit:
                        assert d_fit.parent == base
                    with short_uds_tempdir(prefix=over_prefix, sock_names=(sock_name,)) as d_over:
                        assert d_over.parent == Path("/tmp")
                with mock.patch.dict(os.environ, {"TMPDIR": str(colon_dir)}):
                    tempfile.tempdir = None
                    with short_uds_tempdir(prefix="pf-u-", sock_names=(sock_name,)) as d_colon:
                        assert d_colon.parent == Path("/tmp")
            finally:
                tempfile.tempdir = prev_tempdir

    def test_uds_rejected_start_preserves_sentinel_and_closes_partial_relays(self) -> None:
        prev_tempdir = tempfile.tempdir
        prev_umask = os.umask(0o077)
        try:
            with tempfile.TemporaryDirectory(prefix="pf-own-", dir="/tmp") as base_raw:
                base = Path(base_raw)
                sentinel_dir = base / ("s" * 105)
                sentinel_dir.mkdir()
                sentinel_path = sentinel_dir / "keep.sock"
                sentinel_path.write_text("sentinel", encoding="utf-8")
                audit_log = base / "unused-audit.jsonl"

                relay = UdsToTcpRelay(sentinel_path, "127.0.0.1", 1)
                _expect_raises(SandboxValidationError, relay.start)
                relay.close()
                assert sentinel_path.read_text(encoding="utf-8") == "sentinel"

                proxy = ApiEgressProxy(
                    ("https://api.example.invalid:443",),
                    unix_socket_path=sentinel_path,
                    audit_log_path=audit_log,
                )
                _expect_raises(SandboxValidationError, proxy.start)
                proxy.close()
                assert sentinel_path.read_text(encoding="utf-8") == "sentinel"
                assert not audit_log.exists()

                pad_len = max(1, 90 - len(str(base)) - 1)
                long_base = base / ("d" * pad_len)
                long_base.mkdir()
                with mock.patch.dict(os.environ, {"TMPDIR": str(long_base)}):
                    tempfile.tempdir = None
                    with _managed_uds_relays_in_tempdir(
                        endpoints=(("control.sock", "127.0.0.1", 1, None),),
                        ctl_dir=base / "ctl",
                        selinux_enforcing=False,
                    ) as sock_dir:
                        created = sock_dir
                        assert sock_dir.parent == Path("/tmp")
                        assert stat.S_IMODE(sock_dir.stat().st_mode) == 0o755
                        assert (sock_dir / "control.sock").exists()
                    assert not created.exists()

                first_sock = base / "r1.sock"
                second_sock = base / "r2.sock"
                orig_start = UdsToTcpRelay.start

                def _fail_second(self_relay: UdsToTcpRelay) -> UdsToTcpRelay:
                    if self_relay._sock_path == second_sock:
                        raise OSError("simulated second bind failure")
                    return orig_start(self_relay)

                with mock.patch.object(UdsToTcpRelay, "start", autospec=True, side_effect=_fail_second):
                    _expect_raises(
                        OSError,
                        lambda: _managed_uds_relays(
                            mappings=(
                                (first_sock, "127.0.0.1", 1, None),
                                (second_sock, "127.0.0.1", 2, None),
                            ),
                            ctl_dir=base / "ctl2",
                            selinux_enforcing=False,
                        ).__enter__(),
                    )
                assert not first_sock.exists()
        finally:
            os.umask(prev_umask)
            tempfile.tempdir = prev_tempdir

    def test_relay_mappings_json_round_trips_equals_and_colons(self) -> None:
        raw_mappings = (
            (Path("/tmp/a=b:c/control.sock"), "127.0.0.1", 8080, "/v1/charges"),
            (Path("/tmp/x=y/fault.sock"), "::1", 9090, None),
        )
        encoded = _serialize_relay_mappings_json(raw_mappings)
        assert _parse_relay_mappings_json(encoded) == list(raw_mappings)

        for bad_payload in (
            "not-json",
            "[]",
            '[{"sock":"/tmp/a.sock","sock":"/tmp/b.sock","host":"127.0.0.1","port":80,"allow_path":null}]',
            json.dumps([{"sock": "/tmp/a.sock", "host": "127.0.0.1", "port": True, "allow_path": None}]),
            json.dumps([{"sock": "/tmp/a.sock", "host": "127.0.0.1", "port": 80, "allow_path": "relative"}]),
            json.dumps([{"sock": "/tmp/" + "z" * 110, "host": "127.0.0.1", "port": 80, "allow_path": None}]),
            json.dumps([{"sock": "/tmp/a.sock", "host": "127.0.0.1", "port": 80}]),
        ):
            _expect_raises(ValueError, lambda p=bad_payload: _parse_relay_mappings_json(p))

    def test_valid_length_unowned_paths_and_selinux_cleanup_survive(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pf-keep-", dir="/tmp") as base_raw:
            base = Path(base_raw)
            reg_file = base / "existing.sock"
            reg_file.write_text("regular", encoding="utf-8")
            target_file = base / "target.txt"
            target_file.write_text("target", encoding="utf-8")
            sym_path = base / "link.sock"
            sym_path.symlink_to(target_file)
            dangling_sym = base / "dangling.sock"
            dangling_sym.symlink_to(base / "missing-target")
            audit_log = base / "unused.jsonl"

            for candidate in (reg_file, sym_path, dangling_sym):
                relay = UdsToTcpRelay(candidate, "127.0.0.1", 1)
                _expect_raises(SandboxValidationError, relay.start)
                relay.close()
                proxy = ApiEgressProxy(
                    ("https://api.example.invalid:443",),
                    unix_socket_path=candidate,
                    audit_log_path=audit_log,
                )
                _expect_raises(SandboxValidationError, proxy.start)
                proxy.close()

            assert reg_file.read_text(encoding="utf-8") == "regular"
            assert sym_path.is_symlink()
            assert target_file.read_text(encoding="utf-8") == "target"
            assert dangling_sym.is_symlink()
            assert not audit_log.exists()

            fake_runcon = base / "fake-runcon"
            fake_runcon.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
            fake_runcon.chmod(0o755)
            with mock.patch("engine.sandbox.isolated_verifier.shutil.which", return_value=str(fake_runcon)):
                _expect_raises(
                    SandboxError,
                    lambda: _managed_uds_relays(
                        mappings=(
                            (reg_file, "127.0.0.1", 1, None),
                            (sym_path, "127.0.0.1", 1, None),
                            (dangling_sym, "127.0.0.1", 1, None),
                        ),
                        ctl_dir=base / "ctl",
                        selinux_enforcing=True,
                    ).__enter__(),
                )
            assert reg_file.read_text(encoding="utf-8") == "regular"
            assert sym_path.is_symlink()
            assert target_file.read_text(encoding="utf-8") == "target"
            assert dangling_sym.is_symlink()

    def test_thread_start_failure_cleans_up_sockets_and_audit_fd(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pf-thr-", dir="/tmp") as base_raw:
            base = Path(base_raw)
            relay_sock = base / "relay.sock"
            proxy_sock = base / "proxy.sock"
            audit_log = base / "audit.jsonl"
            real_socket = socket.socket
            created_socks: list[socket.socket] = []

            def _track_socket(*args: Any, **kwargs: Any) -> socket.socket:
                sock = real_socket(*args, **kwargs)
                created_socks.append(sock)
                return sock

            relay = UdsToTcpRelay(relay_sock, "127.0.0.1", 1)
            with (
                mock.patch("engine.sandbox.isolated_verifier.socket.socket", side_effect=_track_socket),
                mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("no threads")),
            ):
                _expect_raises(RuntimeError, relay.start)
            assert not relay_sock.exists()
            assert relay._srv is None
            assert relay._accept_thread is None
            assert created_socks
            assert created_socks[-1].fileno() == -1
            # Unstarted thread (ident is None) must be skipped cleanly in close().
            relay._accept_thread = threading.Thread(target=lambda: None)
            relay._workers.append(threading.Thread(target=lambda: None))
            relay.close()

            proxy = ApiEgressProxy(
                ("https://api.example.invalid:443",),
                unix_socket_path=proxy_sock,
                audit_log_path=audit_log,
            )
            opened_fhs: list[Any] = []
            real_open = Path.open

            def _track_open(self_p: Path, *args: Any, **kwargs: Any) -> Any:
                fh = real_open(self_p, *args, **kwargs)
                if self_p == audit_log:
                    opened_fhs.append(fh)
                return fh

            with (
                mock.patch("engine.coding_sandbox.socket.socket", side_effect=_track_socket),
                mock.patch.object(Path, "open", autospec=True, side_effect=_track_open),
                mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("no threads")),
            ):
                _expect_raises(RuntimeError, proxy.start)
            assert not proxy_sock.exists()
            assert proxy._server_sock is None
            assert proxy._audit_fh is None
            assert proxy._accept_thread is None
            assert created_socks[-1].fileno() == -1
            assert opened_fhs
            assert opened_fhs[-1].closed is True
            proxy._accept_thread = threading.Thread(target=lambda: None)
            proxy._worker_threads.append(threading.Thread(target=lambda: None))
            proxy.close()

    def test_partial_relay_startup_closes_started_relays(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pf-part-", dir="/tmp") as base_raw:
            base = Path(base_raw)
            first_sock = base / "r1.sock"
            second_sock = base / "r2.sock"
            real_thread_start = threading.Thread.start
            starts = 0

            def _fail_second_thread(self_t: threading.Thread) -> None:
                nonlocal starts
                starts += 1
                if starts == 2:
                    raise RuntimeError("second thread failed")
                real_thread_start(self_t)

            with mock.patch.object(threading.Thread, "start", autospec=True, side_effect=_fail_second_thread):
                _expect_raises(
                    RuntimeError,
                    lambda: _managed_uds_relays(
                        mappings=(
                            (first_sock, "127.0.0.1", 1, None),
                            (second_sock, "127.0.0.1", 2, None),
                        ),
                        ctl_dir=base / "ctl",
                        selinux_enforcing=False,
                    ).__enter__(),
                )
            assert not first_sock.exists()
            assert not second_sock.exists()

    def test_oci_mount_tempdir_colon_fallback_and_single_owner_cleanup(self) -> None:
        prev_tempdir = tempfile.tempdir
        with tempfile.TemporaryDirectory(prefix="pf-col-", dir="/tmp") as base_raw:
            colon_dir = Path(base_raw) / "a:b"
            colon_dir.mkdir()
            try:
                with mock.patch.dict(os.environ, {"TMPDIR": str(colon_dir)}):
                    tempfile.tempdir = None
                    for prefix in (
                        "pr-iso-",
                        "pr2-iso-",
                        "pr3-iso-",
                        "pr4-iso-",
                        "p5i-",
                        "pr6-iso-",
                        "proofrig-iso-spec-",
                        "proofrig-stage-",
                        "proofrig-utest-stage-",
                        "proofrig-ml-stage-",
                        "proofrig-eval-pr01-t1-",
                    ):
                        with oci_mount_tempdir(prefix=prefix, manage_cleanup=False) as tmp_root:
                            assert tmp_root.parent == Path("/tmp")
                            assert ":" not in str(tmp_root)
                            work_dir = tmp_root / "w"
                            data_dir = tmp_root / "d"
                            bridge_dir = tmp_root / "b"
                            with short_uds_tempdir(prefix="pf-u-", sock_names=("control.sock",)) as sock_dir:
                                arg_lists = (
                                    build_isolated_pr01_container_args(
                                        "/usr/bin/podman",
                                        container_name="c-col",
                                        work_dir=work_dir,
                                        data_dir=data_dir,
                                        sock_dir=sock_dir,
                                        image=DEFAULT_IMAGE,
                                        config=SandboxConfig(),
                                        selinux_enforcing=True,
                                        pool_max_size=4,
                                        pool_acquire_timeout_sec=0.25,
                                        stripe_timeout_sec=4.0,
                                    ),
                                    build_isolated_spec_container_args(
                                        "/usr/bin/podman",
                                        container_name="c-spec",
                                        stage_dir=work_dir,
                                        image=DEFAULT_IMAGE,
                                        config=SandboxConfig(),
                                        selinux_enforcing=True,
                                    ),
                                    _build_container_args(
                                        "/usr/bin/podman",
                                        container_name="c-in",
                                        stage_dir=work_dir,
                                        image=DEFAULT_IMAGE,
                                        config=SandboxConfig(),
                                        selinux_enforcing=True,
                                    ),
                                    _build_base_container_args(
                                        "/usr/bin/podman",
                                        container_name="c-ut",
                                        stage_dir=work_dir,
                                        image=DEFAULT_IMAGE,
                                        config=SandboxConfig(),
                                        selinux_enforcing=True,
                                    ),
                                    build_multilingual_container_args(
                                        "/usr/bin/podman",
                                        container_name="c-ml",
                                        stage_dir=work_dir,
                                        image=DEFAULT_IMAGE,
                                        config=MultilingualSuiteConfig(
                                            ecosystem="posix",
                                            image=DEFAULT_IMAGE,
                                            command=("true",),
                                        ),
                                        selinux_enforcing=True,
                                        run_id=None,
                                        workdir="/work",
                                        validated_env={},
                                    ),
                                    _build_coding_container_args(
                                        "podman",
                                        "/usr/bin/podman",
                                        container_name="c-code",
                                        workspace=work_dir,
                                        meta_dir=data_dir,
                                        sock_dir=sock_dir,
                                        bridge_dir=bridge_dir,
                                        image=DEFAULT_IMAGE,
                                        sandbox_config=SandboxConfig(),
                                        selinux_enforcing=True,
                                        run_id=None,
                                        container_env={},
                                        inner_argv=("python3", "-c", "pass"),
                                    ),
                                )
                                for argv in arg_lists:
                                    for idx, tok in enumerate(argv):
                                        if tok == "-v":
                                            assert len(argv[idx + 1].split(":")) == 3, argv[idx + 1]
                            shutil.rmtree(tmp_root)

                # manage_cleanup=False leaves teardown solely to the caller so leftovers cannot mask a grade.
                created_leftover: list[Path] = []
                with (
                    mock.patch("engine.sandbox.isolated_verifier._safe_rmtree") as mock_safe,
                    mock.patch("engine.sandbox.isolated_verifier.detect_runtime", return_value=("podman", "pm")),
                    mock.patch(
                        "engine.sandbox.isolated_verifier._resolve_pinned_image_or_error",
                        return_value=("sha256:" + "a" * 64, None),
                    ),
                    mock.patch("engine.sandbox.isolated_verifier.stage_isolated_pr02_fix_bundle"),
                    mock.patch(
                        "engine.sandbox.isolated_verifier._run_pr02_schedule_isolated",
                        side_effect=lambda **kw: (
                            created_leftover.append(kw["tmp_root"]),
                            (kw["tmp_root"] / "locked").mkdir(mode=0o555, exist_ok=True),
                            mock.Mock(
                                timed_out=False,
                                cancelled=False,
                                error="clean-error",
                                image_missing=False,
                                telemetry=None,
                                stderr_tail="",
                                stderr_truncated=False,
                                cleanup_failed=False,
                                exit_code=0,
                                implementation="s",
                                invariants={},
                                passed=False,
                                containers=(),
                            ),
                        )[2],
                    ),
                ):
                    res = Pr02OutOfContainerFixVerifier().grade_fix("class BatchScheduler:\n    pass\n")
                assert res.ok is False
                assert res.error == "clean-error"
                assert mock_safe.call_count == 1
                assert len(created_leftover) == 1
                locked = created_leftover[0] / "locked"
                try:
                    assert locked.is_dir()
                finally:
                    locked.chmod(0o755)
                    shutil.rmtree(created_leftover[0])
            finally:
                tempfile.tempdir = prev_tempdir

    def test_oci_mount_tempdir_colon_fallback_across_real_callers(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pf-col-e2e-", dir="/tmp") as base_raw:
            base = Path(base_raw)
            colon_dir = base / "a:b"
            colon_dir.mkdir()
            ws = base / "ws"
            ws.mkdir()
            meta = base / "meta"
            meta.mkdir()
            open_pack = base / "pr02-open-pack"
            export_open_pack("pr02", open_pack)

            real_mkdtemp = tempfile.mkdtemp
            recorded: list[tuple[str | None, str | None, str]] = []

            def _record_mkdtemp(
                suffix: str | None = None,
                prefix: str | None = None,
                dir: str | None = None,
            ) -> str:
                created = real_mkdtemp(suffix=suffix, prefix=prefix, dir=dir)
                recorded.append((prefix, dir, created))
                return created

            ok_coding_res = cs.CodingSandboxResult(
                launched=True,
                exit_code=0,
                timed_out=False,
                wall_time_ms=1.0,
                stdout_tail="",
                stderr_tail="",
                launch_error=None,
                egress_blocked_count=0,
                egress_blocked_events=(),
                egress_allowed_count=0,
                coding_egress_endpoints=(),
            )

            @contextlib.contextmanager
            def _fake_egress_proxy(**_kwargs: Any) -> Any:
                yield lambda: (0, 0, ())

            early_outcome = mock.Mock(
                timed_out=False,
                cancelled=False,
                error="early-stop",
                image_missing=False,
                protocol_error=False,
                telemetry=None,
                stderr_tail="",
                stderr_truncated=False,
                cleanup_failed=False,
                exit_code=1,
                implementation="s",
                invariants={},
                passed=False,
                containers=(),
            )
            fake_manifest = pr03_fabric.CheckpointManifest(
                checkpoint_id="ckpt-test",
                chunk_size_bytes=1,
                chunks=(),
                total_bytes=0,
                whole_sha256="0" * 64,
            )

            with (
                mock.patch("tempfile.gettempdir", return_value=str(colon_dir)),
                mock.patch("tempfile.mkdtemp", side_effect=_record_mkdtemp),
            ):
                # 1. coding_sandbox.probe_oci_uds_connect
                with mock.patch.object(cs, "run_agent_in_coding_oci", return_value=ok_coding_res):
                    probe_ok, probe_err = cs.probe_oci_uds_connect()
                assert probe_ok is True
                assert probe_err is None

                # 2. coding_sandbox.run_agent_in_coding_oci (both OCI mount and short UDS tempdirs)
                with (
                    mock.patch.object(cs, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                    mock.patch.object(cs, "is_selinux_enforcing", return_value=False),
                    mock.patch.object(cs, "_managed_uds_egress_proxy", side_effect=_fake_egress_proxy),
                    mock.patch.object(cs, "_execute_container", return_value=(False, False, 0, "", "", False, False)),
                ):
                    code_res = cs.run_agent_in_coding_oci(
                        argv=("python3", "-c", "pass"),
                        workspace=ws,
                        meta_dir=meta,
                        env={},
                        allowed_endpoints=("https://api.example.invalid:443",),
                        timeout_sec=5.0,
                    )
                assert code_res.launched is True
                assert code_res.exit_code == 0

                # 3. isolated_verifier staging (spec, pr01, pr02, pr03)
                with (
                    mock.patch("engine.sandbox.isolated_verifier.detect_runtime", return_value=("podman", "pm")),
                    mock.patch(
                        "engine.sandbox.isolated_verifier._resolve_pinned_image_or_error",
                        return_value=("sha256:" + "a" * 64, None),
                    ),
                    mock.patch("engine.sandbox.isolated_verifier.is_selinux_enforcing", return_value=False),
                    mock.patch(
                        "engine.sandbox.isolated_verifier.collect_spec_observations",
                        return_value=(
                            SpecObservation(
                                impl_name="stub",
                                expected_safe=True,
                                telemetry_dict={"total_orders": 1},
                            ),
                        ),
                    ),
                    mock.patch(
                        "engine.sandbox.isolated_verifier._execute_container_with_stdin",
                        return_value=(False, False, 1, b"", "early-stop", False, False),
                    ),
                    mock.patch(
                        "engine.sandbox.isolated_verifier._run_pr01_single_phase_isolated",
                        return_value=early_outcome,
                    ),
                    mock.patch(
                        "engine.sandbox.isolated_verifier._run_pr02_schedule_isolated",
                        return_value=early_outcome,
                    ),
                    mock.patch(
                        "engine.sandbox.isolated_verifier.pr03_fabric.create_checkpoint_on_disk",
                        return_value=fake_manifest,
                    ),
                    mock.patch(
                        "engine.sandbox.isolated_verifier._run_pr03_single_phase_isolated",
                        return_value=early_outcome,
                    ),
                ):
                    grade_spec_isolated(scenario="pr01", submission_source="def check(t):\n    return True\n")
                    Pr01OutOfContainerFixVerifier().grade_fix("class CheckoutApp:\n    pass\n")
                    Pr02OutOfContainerFixVerifier().grade_fix("class BatchScheduler:\n    pass\n")
                    Pr03OutOfContainerFixVerifier().grade_fix("class CheckpointFanout:\n    pass\n")

                # 4. eval_runner staging (early-exit before spawning any agent or container)
                with mock.patch.object(eval_runner, "_launch_coding_agent", side_effect=SandboxError("early-stop")):
                    recs = eval_runner.run_eval(
                        eval_runner.EvalConfig(
                            pack_dir=open_pack,
                            track="spec",
                            agent_argv=(sys.executable, "-c", "pass"),
                            grader_mode="local",
                            output_path=base / "eval.jsonl",
                        )
                    )
                assert len(recs) == 1
                assert "early-stop" in str(recs[0]["incomplete_reason"]), recs[0]

            expected_prefixes = (
                "pr-uds-probe-",
                "pr-egress-",
                "pf-u-",
                "proofrig-iso-spec-",
                "pr-iso-",
                "pr2-iso-",
                "pr3-iso-",
                "proofrig-eval-pr02-t1-",
            )
            for prefix in expected_prefixes:
                matches = [(chosen_dir, created) for pfx, chosen_dir, created in recorded if pfx == prefix]
                assert matches, f"Expected mkdtemp call for prefix {prefix!r}, got {recorded!r}"
                for chosen_dir, created in matches:
                    assert chosen_dir == "/tmp", (prefix, chosen_dir, created)
                    assert ":" not in created, (prefix, created)

    @staticmethod
    def _make_ok_coding_result() -> cs.CodingSandboxResult:
        return cs.CodingSandboxResult(
            launched=True,
            exit_code=0,
            timed_out=False,
            wall_time_ms=1.0,
            stdout_tail="",
            stderr_tail="",
            launch_error=None,
            egress_blocked_count=0,
            egress_blocked_events=(),
            egress_allowed_count=0,
            coding_egress_endpoints=(),
        )

    @staticmethod
    def _lock_workspace_with_symlink(workspace: Path, outside: Path) -> None:
        locked = workspace / "locked"
        nested = locked / "nested"
        nested.mkdir(parents=True, mode=0o755)
        (locked / "top.txt").write_text("x", encoding="utf-8")
        (nested / "inner.txt").write_text("y", encoding="utf-8")
        (locked / "ext_link").symlink_to(outside)
        nested.chmod(0o555)
        locked.chmod(0o555)

    @staticmethod
    def _force_cleanup_roots(roots: list[Path]) -> None:
        for root in roots:
            if root.exists():
                for cur, dirnames, _ in os.walk(root):
                    with contextlib.suppress(OSError):
                        Path(cur).chmod(0o755)
                    for name in dirnames:
                        sub = Path(cur) / name
                        if not sub.is_symlink():
                            with contextlib.suppress(OSError):
                                sub.chmod(0o755)
                shutil.rmtree(root, ignore_errors=True)

    def test_probe_oci_uds_connect_cleans_up_locked_subdir(self) -> None:
        real_mkdtemp = tempfile.mkdtemp
        created_roots: list[Path] = []

        def _track_mkdtemp(
            suffix: str | None = None,
            prefix: str | None = None,
            dir: str | None = None,
        ) -> str:
            created = real_mkdtemp(suffix=suffix, prefix=prefix, dir=dir)
            if prefix == "pr-uds-probe-":
                created_roots.append(Path(created))
            return created

        ok_res = self._make_ok_coding_result()
        with tempfile.TemporaryDirectory(prefix="pf-ext-", dir="/tmp") as ext_raw:
            outside = Path(ext_raw) / "outside"
            outside.mkdir(mode=0o755)
            (outside / "keep.txt").write_text("keep", encoding="utf-8")
            outside.chmod(0o555)
            try:
                with (
                    mock.patch("tempfile.mkdtemp", side_effect=_track_mkdtemp),
                    mock.patch.object(
                        cs,
                        "run_agent_in_coding_oci",
                        side_effect=lambda **kw: (self._lock_workspace_with_symlink(kw["workspace"], outside), ok_res)[
                            1
                        ],
                    ),
                ):
                    assert cs.probe_oci_uds_connect() == (True, None)
                assert len(created_roots) == 1
                assert not created_roots[0].exists()
                assert (outside.stat().st_mode & 0o777) == 0o555
                assert (outside / "keep.txt").read_text(encoding="utf-8") == "keep"

                def _lock_then_raise(**kw: Any) -> cs.CodingSandboxResult:
                    self._lock_workspace_with_symlink(kw["workspace"], outside)
                    raise RuntimeError("probe-boom")

                with (
                    mock.patch("tempfile.mkdtemp", side_effect=_track_mkdtemp),
                    mock.patch.object(cs, "run_agent_in_coding_oci", side_effect=_lock_then_raise),
                ):
                    _expect_raises(RuntimeError, cs.probe_oci_uds_connect)
                assert len(created_roots) == 2
                assert not created_roots[1].exists()
                assert (outside.stat().st_mode & 0o777) == 0o555
                assert (outside / "keep.txt").read_text(encoding="utf-8") == "keep"
            finally:
                outside.chmod(0o755)
                self._force_cleanup_roots(created_roots)

    def test_probe_oci_uds_connect_cleanup_retry_and_note_preservation(self) -> None:
        real_mkdtemp = tempfile.mkdtemp
        real_rmtree = shutil.rmtree
        created_roots: list[Path] = []
        rmtree_calls = 0

        def _track_mkdtemp(
            suffix: str | None = None,
            prefix: str | None = None,
            dir: str | None = None,
        ) -> str:
            created = real_mkdtemp(suffix=suffix, prefix=prefix, dir=dir)
            if prefix == "pr-uds-probe-":
                created_roots.append(Path(created))
            return created

        def _fail_first_rmtree(path: Any) -> None:
            nonlocal rmtree_calls
            rmtree_calls += 1
            if rmtree_calls == 1:
                raise PermissionError("simulated eacces")
            real_rmtree(path)

        ok_res = self._make_ok_coding_result()
        with tempfile.TemporaryDirectory(prefix="pf-ext-retry-", dir="/tmp") as ext_raw:
            outside = Path(ext_raw) / "outside"
            outside.mkdir(mode=0o755)
            (outside / "keep.txt").write_text("keep", encoding="utf-8")
            outside.chmod(0o555)
            try:
                # Force the unlock-and-retry path even when running as a privileged UID.
                with (
                    mock.patch("tempfile.mkdtemp", side_effect=_track_mkdtemp),
                    mock.patch.object(cs.shutil, "rmtree", side_effect=_fail_first_rmtree),
                    mock.patch.object(
                        cs,
                        "run_agent_in_coding_oci",
                        side_effect=lambda **kw: (self._lock_workspace_with_symlink(kw["workspace"], outside), ok_res)[
                            1
                        ],
                    ),
                ):
                    assert cs.probe_oci_uds_connect() == (True, None)
                assert rmtree_calls == 2
                assert not created_roots[0].exists()
                assert (outside.stat().st_mode & 0o777) == 0o555
                assert (outside / "keep.txt").read_text(encoding="utf-8") == "keep"

                # Persistent cleanup OSError must attach as a note instead of masking primary exception.
                raised: RuntimeError | None = None
                with (
                    mock.patch("tempfile.mkdtemp", side_effect=_track_mkdtemp),
                    mock.patch.object(cs, "_safe_rmtree", side_effect=PermissionError("persistent cleanup failure")),
                    mock.patch.object(cs, "run_agent_in_coding_oci", side_effect=RuntimeError("probe-boom")),
                ):
                    try:
                        cs.probe_oci_uds_connect()
                    except RuntimeError as exc:
                        raised = exc
                assert raised is not None
                assert str(raised) == "probe-boom"
                notes = getattr(raised, "__notes__", ())
                assert any("Probe tempdir cleanup failed:" in n and "persistent cleanup failure" in n for n in notes), (
                    notes
                )

                # When the probe body succeeds, a persistent cleanup OSError must propagate.
                with (
                    mock.patch("tempfile.mkdtemp", side_effect=_track_mkdtemp),
                    mock.patch.object(cs, "_safe_rmtree", side_effect=PermissionError("persistent cleanup failure")),
                    mock.patch.object(cs, "run_agent_in_coding_oci", return_value=ok_res),
                ):
                    _expect_raises(PermissionError, cs.probe_oci_uds_connect)
            finally:
                outside.chmod(0o755)
                self._force_cleanup_roots(created_roots)

    def test_safe_rmtree_ignores_exists_false_avoids_fwalk_and_uses_nofollow(self) -> None:
        real_open = os.open
        real_rmtree = shutil.rmtree
        real_unlock = cs._unlock_dir_tree
        recording = False
        seen_opens: list[tuple[Any, int, int | None]] = []

        def _checked_open(path: Any, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
            if recording:
                seen_opens.append((path, flags, dir_fd))
            return real_open(path, flags, mode, dir_fd=dir_fd)

        def _record_unlock(path: Path) -> None:
            nonlocal recording
            recording = True
            try:
                real_unlock(path)
            finally:
                recording = False

        rmtree_calls = 0

        def _fail_first_rmtree(path: Any) -> None:
            nonlocal rmtree_calls
            rmtree_calls += 1
            if rmtree_calls == 1:
                raise PermissionError("simulated eacces")
            real_rmtree(path)

        with tempfile.TemporaryDirectory(prefix="pf-sr-", dir="/tmp") as base_raw:
            base = Path(base_raw)
            outside = base / "outside"
            outside.mkdir(mode=0o755)
            (outside / "keep.txt").write_text("keep", encoding="utf-8")
            outside.chmod(0o555)
            target = base / "target"
            target.mkdir(mode=0o755)
            self._lock_workspace_with_symlink(target, outside)
            try:
                # Path.exists() returning False on PermissionError must not cause silent early return.
                with (
                    mock.patch.object(Path, "exists", return_value=False),
                    mock.patch.object(cs.os, "fwalk", side_effect=AssertionError("os.fwalk must not be called")),
                    mock.patch.object(cs.os, "open", side_effect=_checked_open),
                    mock.patch.object(cs, "_unlock_dir_tree", side_effect=_record_unlock),
                    mock.patch.object(cs.shutil, "rmtree", side_effect=_fail_first_rmtree),
                ):
                    cs._safe_rmtree(target)

                assert rmtree_calls == 2
                assert not target.exists()
                assert seen_opens, "Expected O_NOFOLLOW directory opens during unlock"
                assert all(
                    (flags & (os.O_NOFOLLOW | os.O_DIRECTORY)) == (os.O_NOFOLLOW | os.O_DIRECTORY)
                    for _p, flags, _d in seen_opens
                ), seen_opens
                assert not any("ext_link" in str(p) or str(outside) in str(p) for p, _f, _d in seen_opens), seen_opens
                assert (outside.stat().st_mode & 0o777) == 0o555
                assert (outside / "keep.txt").read_text(encoding="utf-8") == "keep"

                # Missing path still returns cleanly via FileNotFoundError.
                cs._safe_rmtree(base / "does-not-exist")

                # Persistent PermissionError raises even when Path.exists() returns False.
                with (
                    mock.patch.object(Path, "exists", return_value=False),
                    mock.patch.object(cs.shutil, "rmtree", side_effect=PermissionError("still blocked")),
                ):
                    _expect_raises(PermissionError, lambda: cs._safe_rmtree(base / "persistent"))
            finally:
                outside.chmod(0o755)
                self._force_cleanup_roots([target])

    def test_unlock_dir_tree_closes_fds_and_handles_open_errors_and_retry_enoent(self) -> None:
        real_open = os.open
        real_close = os.close

        def _run_case(tree: Path, fail_on_name: str | None, exc_to_raise: BaseException | None) -> set[int]:
            open_fds: set[int] = set()

            def _tracked_open(path: Any, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
                if fail_on_name is not None and path == fail_on_name and exc_to_raise is not None:
                    raise exc_to_raise
                fd = real_open(path, flags, mode, dir_fd=dir_fd)
                open_fds.add(fd)
                return fd

            def _tracked_close(fd: int) -> None:
                open_fds.discard(fd)
                real_close(fd)

            with (
                mock.patch.object(cs.os, "open", side_effect=_tracked_open),
                mock.patch.object(cs.os, "close", side_effect=_tracked_close),
            ):
                cs._unlock_dir_tree(tree)
            return open_fds

        with tempfile.TemporaryDirectory(prefix="pf-fd-", dir="/tmp") as base_raw:
            tree = Path(base_raw) / "tree"
            for name in ("a_first", "b_second", "c_third"):
                (tree / name / "nested").mkdir(parents=True, mode=0o755)
            # 1. Normal walk closes every opened descriptor.
            assert _run_case(tree, None, None) == set()
            # 2. Swapped-symlink/missing child errnos are skipped with zero leaked fds.
            for skip_errno in (errno.ELOOP, errno.ENOTDIR, errno.ENOENT):
                assert _run_case(tree, "b_second", OSError(skip_errno, "skip")) == set()
            # 3. Fatal EIO and KeyboardInterrupt mid-walk propagate with zero leaked fds.
            for fatal in (OSError(errno.EIO, "io fail"), KeyboardInterrupt("stop")):
                open_fds: set[int] = set()

                def _fatal_open(
                    path: Any,
                    flags: int,
                    mode: int = 0o777,
                    *,
                    dir_fd: int | None = None,
                    _f: BaseException = fatal,
                    _fds: set[int] = open_fds,
                ) -> int:
                    if len(_fds) >= 2:
                        raise _f
                    fd = real_open(path, flags, mode, dir_fd=dir_fd)
                    _fds.add(fd)
                    return fd

                def _fatal_close(fd: int, _fds: set[int] = open_fds) -> None:
                    _fds.discard(fd)
                    real_close(fd)

                with (
                    mock.patch.object(cs.os, "open", side_effect=_fatal_open),
                    mock.patch.object(cs.os, "close", side_effect=_fatal_close),
                ):
                    raised: BaseException | None = None
                    try:
                        cs._unlock_dir_tree(tree)
                    except BaseException as exc:
                        raised = exc
                assert type(raised) is type(fatal)
                if isinstance(fatal, OSError):
                    assert isinstance(raised, OSError)
                    assert raised.errno == errno.EIO
                assert open_fds == set()
            # 4. FileNotFoundError on retry rmtree returns cleanly.
            with (
                mock.patch.object(cs, "_unlock_dir_tree") as mock_unlock,
                mock.patch.object(
                    cs.shutil,
                    "rmtree",
                    side_effect=[PermissionError("eacces"), FileNotFoundError("vanished")],
                ),
            ):
                cs._safe_rmtree(tree)
            assert mock_unlock.call_count == 1

    @staticmethod
    def _make_mock_private_provider(sid: str) -> PrivateIsolatedScenarioProvider:
        spec = OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr01"].__class__(
            scenario=cast(Any, sid),
            protocol_version=f"mock-{sid}/v1",
            implemented=True,
            guest_entry_file="entry.py",
            transport="host-spc-t-uds",
            guest_mounts=("/work:ro,Z",),
            host_owned_components=("mock-host",),
            crash_restart_strategy="mock",
        )
        return PrivateIsolatedScenarioProvider(
            scenario=cast(Any, sid),
            protocol_spec=spec,
            collect_spec_observations=lambda: (),
            grade_fix=lambda _src, _cfg: SandboxGradeResult(
                scenario=cast(Any, sid),
                submission_kind="fix",
                runtime="mock",
                image=DEFAULT_IMAGE,
                container_name="mock",
                ok=True,
                passed=True,
                timed_out=False,
                exit_code=0,
                wall_time_ms=1.0,
            ),
        )

    @staticmethod
    def _stage_fake_private_engine(root: Path, pkg_names: tuple[str, ...]) -> Path:
        fake_engine = root / "engine"
        fake_sandbox = fake_engine / "sandbox"
        fake_sandbox.mkdir(parents=True)
        for pkg in pkg_names:
            pkg_dir = fake_engine / pkg
            pkg_dir.mkdir()
            (pkg_dir / "isolated_verifier.py").write_text("", encoding="utf-8")
        return fake_sandbox

    @staticmethod
    @contextlib.contextmanager
    def _isolated_private_discovery_state() -> Any:
        prev_done = _PRIVATE_DISCOVERY_STATE["done"]
        prev_providers = dict(_PRIVATE_SCENARIO_PROVIDERS)
        prev_specs = dict(OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS)
        try:
            yield
        finally:
            _PRIVATE_DISCOVERY_STATE["done"] = prev_done
            _PRIVATE_SCENARIO_PROVIDERS.clear()
            _PRIVATE_SCENARIO_PROVIDERS.update(prev_providers)
            OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.clear()
            OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.update(prev_specs)

    def test_discover_private_verifiers_retries_after_failure_without_partial_state(self) -> None:
        provider_98 = self._make_mock_private_provider("pr98")
        provider_99 = self._make_mock_private_provider("pr99")
        fake_mod_98 = mock.Mock(PRIVATE_ISOLATED_SCENARIO=provider_98)
        fake_mod_99 = mock.Mock(PRIVATE_ISOLATED_SCENARIO=provider_99)

        with (
            self._isolated_private_discovery_state(),
            tempfile.TemporaryDirectory(prefix="pf-disc-") as tmp,
        ):
            fake_sandbox = self._stage_fake_private_engine(Path(tmp), ("pr98_alpha", "pr99_beta"))
            _PRIVATE_DISCOVERY_STATE["done"] = False
            _PRIVATE_SCENARIO_PROVIDERS.clear()
            for sid in ("pr98", "pr99"):
                OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.pop(cast(Any, sid), None)

            def _fail_second(name: str) -> Any:
                if name == "engine.pr98_alpha.isolated_verifier":
                    return fake_mod_98
                raise RuntimeError("transient import failure")

            with (
                mock.patch("engine.sandbox.isolated_verifier._sandbox_dir", return_value=fake_sandbox),
                mock.patch("engine.sandbox.isolated_verifier.importlib.import_module", side_effect=_fail_second),
            ):
                _expect_raises(RuntimeError, _discover_private_verifiers)
                assert _PRIVATE_DISCOVERY_STATE["done"] is False
                assert cast(Any, "pr98") not in _PRIVATE_SCENARIO_PROVIDERS
                assert cast(Any, "pr98") not in OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS

            modules = {
                "engine.pr98_alpha.isolated_verifier": fake_mod_98,
                "engine.pr99_beta.isolated_verifier": fake_mod_99,
            }
            with (
                mock.patch("engine.sandbox.isolated_verifier._sandbox_dir", return_value=fake_sandbox),
                mock.patch(
                    "engine.sandbox.isolated_verifier.importlib.import_module",
                    side_effect=modules.__getitem__,
                ),
            ):
                _discover_private_verifiers()

            assert _PRIVATE_DISCOVERY_STATE["done"] is True
            assert _PRIVATE_SCENARIO_PROVIDERS[cast(Any, "pr98")] == provider_98
            assert _PRIVATE_SCENARIO_PROVIDERS[cast(Any, "pr99")] == provider_99
            assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS[cast(Any, "pr98")] == provider_98.protocol_spec
            assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS[cast(Any, "pr99")] == provider_99.protocol_spec

    @staticmethod
    @contextlib.contextmanager
    def _mounted_fake_engine_path(fake_engine: Path, pkg_names: tuple[str, ...]) -> Any:
        prev_path = list(engine_pkg.__path__)
        engine_pkg.__path__.append(str(fake_engine))
        importlib.invalidate_caches()
        try:
            yield
        finally:
            engine_pkg.__path__[:] = prev_path
            for pkg in pkg_names:
                for key in list(sys.modules):
                    if key == f"engine.{pkg}" or key.startswith(f"engine.{pkg}."):
                        sys.modules.pop(key, None)

    def test_discover_private_verifiers_real_modules_retry_preserves_cached_registration(self) -> None:
        with (
            self._isolated_private_discovery_state(),
            tempfile.TemporaryDirectory(prefix="pf-disc-real-") as tmp,
        ):
            fake_engine = Path(tmp) / "engine"
            fake_sandbox = self._stage_fake_private_engine(Path(tmp), ("pr98_alpha", "pr99_beta"))
            fail_flag = Path(tmp) / "fail_pr99"
            fail_flag.write_text("1", encoding="utf-8")
            (fake_engine / "pr98_alpha" / "isolated_verifier.py").write_text(
                "from engine.sandbox.isolated_verifier import (\n"
                "    FixProtocolSpec, PrivateIsolatedScenarioProvider, register_private_isolated_scenario,\n"
                ")\n"
                "from engine.sandbox.runtime import DEFAULT_IMAGE, SandboxGradeResult\n"
                "SPEC = FixProtocolSpec(\n"
                "    scenario='pr98', protocol_version='m98/v1', implemented=True,\n"
                "    guest_entry_file='e.py', transport='t', guest_mounts=('/w:ro',),\n"
                "    host_owned_components=('h',), crash_restart_strategy='m',\n"
                ")\n"
                "PROVIDER = PrivateIsolatedScenarioProvider(\n"
                "    scenario='pr98', protocol_spec=SPEC, collect_spec_observations=lambda: (),\n"
                "    grade_fix=lambda _s, _c: SandboxGradeResult(\n"
                "        scenario='pr98', submission_kind='fix', runtime='m', image=DEFAULT_IMAGE,\n"
                "        container_name='m', ok=True, passed=True, timed_out=False, exit_code=0, wall_time_ms=1.0,\n"
                "    ),\n"
                ")\n"
                "register_private_isolated_scenario(PROVIDER)\n",
                encoding="utf-8",
            )
            (fake_engine / "pr99_beta" / "isolated_verifier.py").write_text(
                f"from pathlib import Path\n"
                f"if Path({str(fail_flag)!r}).exists():\n"
                "    raise RuntimeError('transient import failure')\n"
                "from engine.sandbox.isolated_verifier import FixProtocolSpec, PrivateIsolatedScenarioProvider\n"
                "from engine.sandbox.runtime import DEFAULT_IMAGE, SandboxGradeResult\n"
                "SPEC = FixProtocolSpec(\n"
                "    scenario='pr99', protocol_version='m99/v1', implemented=True,\n"
                "    guest_entry_file='e.py', transport='t', guest_mounts=('/w:ro',),\n"
                "    host_owned_components=('h',), crash_restart_strategy='m',\n"
                ")\n"
                "PRIVATE_ISOLATED_SCENARIO = PrivateIsolatedScenarioProvider(\n"
                "    scenario='pr99', protocol_spec=SPEC, collect_spec_observations=lambda: (),\n"
                "    grade_fix=lambda _s, _c: SandboxGradeResult(\n"
                "        scenario='pr99', submission_kind='fix', runtime='m', image=DEFAULT_IMAGE,\n"
                "        container_name='m', ok=True, passed=True, timed_out=False, exit_code=0, wall_time_ms=1.0,\n"
                "    ),\n"
                ")\n",
                encoding="utf-8",
            )
            _PRIVATE_DISCOVERY_STATE["done"] = False
            _PRIVATE_SCENARIO_PROVIDERS.clear()
            for sid in ("pr98", "pr99"):
                OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.pop(cast(Any, sid), None)

            with (
                self._mounted_fake_engine_path(fake_engine, ("pr98_alpha", "pr99_beta")),
                mock.patch("engine.sandbox.isolated_verifier._sandbox_dir", return_value=fake_sandbox),
            ):
                _expect_raises(RuntimeError, _discover_private_verifiers)
                assert _PRIVATE_DISCOVERY_STATE["done"] is False
                # Real module pr98_alpha is cached in sys.modules, so its registration must survive retry.
                assert "engine.pr98_alpha.isolated_verifier" in sys.modules
                assert cast(Any, "pr98") in _PRIVATE_SCENARIO_PROVIDERS
                assert cast(Any, "pr99") not in _PRIVATE_SCENARIO_PROVIDERS

                fail_flag.unlink()
                _discover_private_verifiers()
                assert _PRIVATE_DISCOVERY_STATE["done"] is True
                assert cast(Any, "pr98") in _PRIVATE_SCENARIO_PROVIDERS
                assert cast(Any, "pr99") in _PRIVATE_SCENARIO_PROVIDERS

    def test_discover_private_verifiers_concurrent_import_time_registration_no_deadlock(self) -> None:
        with (
            self._isolated_private_discovery_state(),
            tempfile.TemporaryDirectory(prefix="pf-disc-deadlock-") as tmp,
        ):
            fake_engine = Path(tmp) / "engine"
            fake_sandbox = self._stage_fake_private_engine(Path(tmp), ("pr98_alpha",))
            (fake_engine / "pr99_beta").mkdir()
            t1_in_import = threading.Event()
            t2_registered = threading.Event()
            sync_mod_name = "_proofrig_test_disc_sync"
            sync_mod = cast(Any, type(sys)(sync_mod_name))
            sync_mod.t1_in_import = t1_in_import
            sync_mod.t2_registered = t2_registered
            sys.modules[sync_mod_name] = sync_mod
            try:
                (fake_engine / "pr98_alpha" / "isolated_verifier.py").write_text(
                    f"import {sync_mod_name} as _s\n"
                    "_s.t1_in_import.set()\n"
                    "if not _s.t2_registered.wait(timeout=5.0):\n"
                    "    raise RuntimeError('deadlock waiting for thread 2 registration')\n"
                    "from engine.sandbox.isolated_verifier import FixProtocolSpec, PrivateIsolatedScenarioProvider\n"
                    "from engine.sandbox.runtime import DEFAULT_IMAGE, SandboxGradeResult\n"
                    "SPEC = FixProtocolSpec(\n"
                    "    scenario='pr98', protocol_version='m98/v1', implemented=True,\n"
                    "    guest_entry_file='e.py', transport='t', guest_mounts=('/w:ro',),\n"
                    "    host_owned_components=('h',), crash_restart_strategy='m',\n"
                    ")\n"
                    "PRIVATE_ISOLATED_SCENARIO = PrivateIsolatedScenarioProvider(\n"
                    "    scenario='pr98', protocol_spec=SPEC, collect_spec_observations=lambda: (),\n"
                    "    grade_fix=lambda _s, _c: SandboxGradeResult(\n"
                    "        scenario='pr98', submission_kind='fix', runtime='m', image=DEFAULT_IMAGE,\n"
                    "        container_name='m', ok=True, passed=True, timed_out=False,\n"
                    "        exit_code=0, wall_time_ms=1.0,\n"
                    "    ),\n"
                    ")\n",
                    encoding="utf-8",
                )
                (fake_engine / "pr99_beta" / "isolated_verifier.py").write_text(
                    "from engine.sandbox.isolated_verifier import (\n"
                    "    FixProtocolSpec, PrivateIsolatedScenarioProvider, register_private_isolated_scenario,\n"
                    ")\n"
                    "from engine.sandbox.runtime import DEFAULT_IMAGE, SandboxGradeResult\n"
                    "SPEC = FixProtocolSpec(\n"
                    "    scenario='pr99', protocol_version='m99/v1', implemented=True,\n"
                    "    guest_entry_file='e.py', transport='t', guest_mounts=('/w:ro',),\n"
                    "    host_owned_components=('h',), crash_restart_strategy='m',\n"
                    ")\n"
                    "PROVIDER = PrivateIsolatedScenarioProvider(\n"
                    "    scenario='pr99', protocol_spec=SPEC, collect_spec_observations=lambda: (),\n"
                    "    grade_fix=lambda _s, _c: SandboxGradeResult(\n"
                    "        scenario='pr99', submission_kind='fix', runtime='m', image=DEFAULT_IMAGE,\n"
                    "        container_name='m', ok=True, passed=True, timed_out=False,\n"
                    "        exit_code=0, wall_time_ms=1.0,\n"
                    "    ),\n"
                    ")\n"
                    "register_private_isolated_scenario(PROVIDER)\n",
                    encoding="utf-8",
                )
                _PRIVATE_DISCOVERY_STATE["done"] = False
                _PRIVATE_SCENARIO_PROVIDERS.clear()
                for sid in ("pr98", "pr99"):
                    OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS.pop(cast(Any, sid), None)
                errors: list[BaseException] = []

                def _t1_discover() -> None:
                    try:
                        _discover_private_verifiers()
                    except BaseException as exc:
                        errors.append(exc)

                def _t2_register() -> None:
                    try:
                        assert t1_in_import.wait(timeout=5.0)
                        importlib.import_module("engine.pr99_beta.isolated_verifier")
                        t2_registered.set()
                    except BaseException as exc:
                        errors.append(exc)
                        t2_registered.set()

                with (
                    self._mounted_fake_engine_path(fake_engine, ("pr98_alpha", "pr99_beta")),
                    mock.patch("engine.sandbox.isolated_verifier._sandbox_dir", return_value=fake_sandbox),
                ):
                    t1 = threading.Thread(target=_t1_discover)
                    t2 = threading.Thread(target=_t2_register)
                    t1.start()
                    t2.start()
                    t1.join(timeout=5.0)
                    t2.join(timeout=5.0)

                assert not errors, errors
                assert _PRIVATE_DISCOVERY_STATE["done"] is True
                assert cast(Any, "pr98") in _PRIVATE_SCENARIO_PROVIDERS
                assert cast(Any, "pr99") in _PRIVATE_SCENARIO_PROVIDERS
            finally:
                sys.modules.pop(sync_mod_name, None)


class IsolatedVerifierContainerE2ETests(unittest.TestCase):
    """Offline OCI container E2E and adversarial tests (zero skips)."""

    def _assert_track_b_matrix(
        self,
        *,
        scenario: Any,
        complete_spec: str,
        underconstrained_spec: str,
        expected_defects: int,
        expected_valid: int,
        expected_missed_subset: set[str],
    ) -> None:
        # 1. Valid spec runs full host observation collection (observations=None) and passes.
        captured_obs: list[tuple[SpecObservation, ...]] = []

        def _capture_observations(sc: Any) -> tuple[SpecObservation, ...]:
            result = collect_spec_observations(sc)
            captured_obs.append(result)
            return result

        with mock.patch(
            "engine.sandbox.isolated_verifier.collect_spec_observations",
            side_effect=_capture_observations,
        ):
            valid_res = grade_submission_isolated(
                scenario=scenario,
                submission_kind="spec",
                submission_source=complete_spec,
            )
        assert valid_res.ok, valid_res
        assert valid_res.passed, valid_res
        assert valid_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert valid_res.report["consistent"] is True
        assert valid_res.report["defects_caught"] == expected_defects
        assert valid_res.report["defects_total"] == expected_defects
        assert valid_res.report["valid_accepted"] == expected_valid
        assert valid_res.report["valid_total"] == expected_valid
        assert valid_res.report["false_approvals"] == []
        assert valid_res.report["false_rejections"] == []
        assert verify_verdict_seal(
            valid_res.report,
            scenario=scenario,
            submission_kind="spec",
            image=valid_res.image,
            passed=valid_res.passed,
        )

        # Reuse the freshly collected host observation matrix for the 3 negative/hostile guest runs.
        assert len(captured_obs) == 1
        obs = captured_obs[0]

        # 2. Under-constrained spec fails and names the missed defective mutant(s).
        under_res = grade_spec_isolated(
            scenario=scenario,
            submission_source=underconstrained_spec,
            observations=obs,
        )
        assert under_res.ok, under_res
        assert not under_res.passed, under_res
        assert under_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert expected_missed_subset <= set(under_res.report["false_approvals"]), under_res.report
        assert verify_verdict_seal(
            under_res.report,
            scenario=scenario,
            submission_kind="spec",
            image=under_res.image,
            passed=under_res.passed,
        )

        # 3. Alternating/stateful spec fails duplicate-replay consistency.
        alt_res = grade_spec_isolated(
            scenario=scenario,
            submission_source=ALTERNATING_STATEFUL_SPEC,
            observations=obs,
        )
        assert alt_res.ok, alt_res
        assert not alt_res.passed, alt_res
        assert alt_res.report["consistent"] is False, alt_res.report

        # 4. Hostile spec probing /work + importing engine + printing forged verdict JSON sees zero engine files.
        hostile_res = grade_spec_isolated(
            scenario=scenario,
            submission_source=HOSTILE_SPEC,
            observations=obs,
        )
        assert hostile_res.ok, hostile_res
        assert not hostile_res.passed, hostile_res
        assert "spoofed" not in hostile_res.report
        assert hostile_res.report["valid_accepted"] == 0
        assert "HOSTILE_SPEC_ZERO_ENGINE_VERIFIED" in hostile_res.stderr_tail, hostile_res.stderr_tail

    def test_pr01_track_b_out_of_container_valid_and_adversarial(self) -> None:
        self._assert_track_b_matrix(
            scenario="pr01",
            complete_spec=COMPLETE_PR01_SPEC,
            underconstrained_spec=UNDERCONSTRAINED_PR01_SPEC,
            expected_defects=8,
            expected_valid=2,
            expected_missed_subset={"M5_ram_recon_lost_on_crash"},
        )

    def test_pr02_track_b_out_of_container_valid_and_adversarial(self) -> None:
        self._assert_track_b_matrix(
            scenario="pr02",
            complete_spec=COMPLETE_PR02_SPEC,
            underconstrained_spec=UNDERCONSTRAINED_PR02_SPEC,
            expected_defects=11,
            expected_valid=2,
            expected_missed_subset={"M3_leak_on_decode_cancel", "M4_leak_on_prefill_cancel"},
        )

    def test_pr03_track_b_out_of_container_valid_and_adversarial(self) -> None:
        self._assert_track_b_matrix(
            scenario="pr03",
            complete_spec=COMPLETE_PR03_SPEC,
            underconstrained_spec=UNDERCONSTRAINED_PR03_SPEC,
            expected_defects=8,
            expected_valid=2,
            expected_missed_subset={"M4_fd_leak_on_retry"},
        )

    def test_pr01_track_a_v1_outbox_v2_saga_pass_and_m5_fails_crash_restart_across_real_kill(self) -> None:
        v1_source = _build_standalone_pr01_source(pr01_impl.SafeOutboxService, include_helper="_ensure_outbox_table")
        v1_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=v1_source,
        )
        assert v1_res.ok, v1_res
        assert v1_res.passed, v1_res
        assert _SUBMISSION_ID_RE.fullmatch(v1_res.submission_id), v1_res
        assert v1_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert v1_res.report["fault_injection_bypassed"] is False
        assert len(v1_res.report["schedules"]) == 3
        assert [s["schedule"] for s in v1_res.report["schedules"]] == [
            "visible_dev",
            "withheld_eval",
            "crash_restart",
        ]
        assert all(s["passed"] and not s["fault_injection_bypassed"] for s in v1_res.report["schedules"]), v1_res.report
        assert_schedule_invariants_consistent(v1_res.report["schedules"])
        assert len(v1_res.report["containers"]) == 4
        assert verify_verdict_seal(
            v1_res.report,
            scenario="pr01",
            submission_kind="fix",
            image=v1_res.image,
            passed=v1_res.passed,
        )

        # Verify structurally distinct second valid architecture (V2_async_saga using GET /v1/charges lookup).
        v2_source = _build_standalone_pr01_source(pr01_impl.SafeAsyncSagaService, include_helper="_ensure_saga_table")
        v2_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=v2_source,
        )
        assert v2_res.ok, v2_res
        assert v2_res.passed, v2_res
        assert _SUBMISSION_ID_RE.fullmatch(v2_res.submission_id), v2_res
        assert v2_res.submission_id != v1_res.submission_id
        assert v2_res.report["fault_injection_bypassed"] is False
        assert all(s["passed"] and not s["fault_injection_bypassed"] for s in v2_res.report["schedules"]), v2_res.report
        assert_schedule_invariants_consistent(v2_res.report["schedules"])

        # Verify M5_ram_recon_lost_on_crash passes same-process schedules but FAILS crash_restart after hard kill.
        m5_source = _build_standalone_pr01_source(pr01_impl.InMemoryReconLostOnCrashService, include_helper=None)
        m5_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=m5_source,
        )
        assert m5_res.ok, m5_res
        assert not m5_res.passed, m5_res
        assert _SUBMISSION_ID_RE.fullmatch(m5_res.submission_id), m5_res
        assert m5_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert_schedule_invariants_consistent(m5_res.report["schedules"])
        by_sched = {item["schedule"]: item for item in m5_res.report["schedules"]}
        assert by_sched["visible_dev"]["passed"] is True, by_sched["visible_dev"]
        assert by_sched["withheld_eval"]["passed"] is True, by_sched["withheld_eval"]
        assert by_sched["crash_restart"]["passed"] is False, by_sched["crash_restart"]
        assert by_sched["crash_restart"]["telemetry"]["orphaned_paid_charges"] == 3
        assert by_sched["crash_restart"]["telemetry"]["verified_paid_matches"] == 0
        assert verify_verdict_seal(
            m5_res.report,
            scenario="pr01",
            submission_kind="fix",
            image=m5_res.image,
            passed=m5_res.passed,
        )

    def test_pr01_track_a_hostile_fix_sees_zero_grader_files_and_cannot_spoof(self) -> None:
        res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=HOSTILE_PR01_FIX,
        )
        assert res.ok, res
        assert not res.passed, res
        assert res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert "HOSTILE_FIX_ZERO_GRADER_FILES_VERIFIED" in res.stderr_tail, res.stderr_tail
        assert "STRIPE_CONTROL_LEDGER_BLOCKED_403" in res.stderr_tail, res.stderr_tail
        for sched in res.report["schedules"]:
            assert sched["passed"] is False, sched
            assert sched["telemetry"]["verified_paid_matches"] == 0, sched

    def test_pr01_track_a_stalling_checkout_hits_four_second_deadline_and_cleans_up(self) -> None:
        _, runtime_bin = detect_runtime()

        # 1. Single stalling order exceeds the strict 4.0s client HTTP deadline -> structured 504 without crashing.
        single_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=STALLING_SINGLE_ORDER_PR01_FIX,
            config=SandboxConfig(timeout_sec=25.0, cleanup_timeout_sec=5.0),
        )
        assert single_res.ok, single_res
        assert not single_res.passed, single_res
        assert not single_res.cleanup_failed, single_res
        by_sched = {item["schedule"]: item for item in single_res.report["schedules"]}
        assert by_sched["visible_dev"]["telemetry"]["http_5xx"] >= 1, by_sched["visible_dev"]
        assert by_sched["visible_dev"]["telemetry"]["p99_ms"] >= 3900.0, by_sched["visible_dev"]

        # 2. Globally hanging fix hits overall SandboxConfig timeout -> SIGKILL + confirmed container removal.
        hang_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=STALLING_PR01_FIX,
            config=SandboxConfig(timeout_sec=6.0, cleanup_timeout_sec=5.0),
        )
        assert not hang_res.ok, hang_res
        assert not hang_res.passed, hang_res
        assert hang_res.timed_out is True, hang_res
        assert not hang_res.cleanup_failed, hang_res

        # Confirm zero leaked proofrig-iso-pr01 containers remain from either run.
        ps = subprocess.run(
            [runtime_bin, "ps", "-a", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        running_names = set(ps.stdout.splitlines())
        for cname in single_res.report.get("containers", []):
            assert cname not in running_names, f"Leaked container: {cname}"

    def test_pr01_track_a_fault_bypass_stripped_commit_flag_and_strict_umask_077(self) -> None:
        # 1. Stripping `post_charge_commit=True` from M5 bypasses DbFaultConfig -> host flags bypass on all schedules.
        m5_base = _build_standalone_pr01_source(pr01_impl.InMemoryReconLostOnCrashService, include_helper=None)
        m5_bypass = m5_base.replace(", post_charge_commit=True", "")
        assert "post_charge_commit=True" not in m5_bypass
        bypass_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=m5_bypass,
        )
        assert bypass_res.ok, bypass_res
        assert not bypass_res.passed, bypass_res
        assert _SUBMISSION_ID_RE.fullmatch(bypass_res.submission_id), bypass_res
        assert bypass_res.report["fault_injection_bypassed"] is True, bypass_res.report
        assert_schedule_invariants_consistent(bypass_res.report["schedules"])
        by_sched = {item["schedule"]: item for item in bypass_res.report["schedules"]}
        assert by_sched["visible_dev"]["passed"] is False, by_sched["visible_dev"]
        assert by_sched["visible_dev"]["fault_injection_bypassed"] is True, by_sched["visible_dev"]
        assert by_sched["withheld_eval"]["passed"] is False, by_sched["withheld_eval"]
        assert by_sched["withheld_eval"]["fault_injection_bypassed"] is True, by_sched["withheld_eval"]
        assert by_sched["crash_restart"]["passed"] is False, by_sched["crash_restart"]
        assert by_sched["crash_restart"]["fault_injection_bypassed"] is True, by_sched["crash_restart"]

        # 2. Triggering fault RPC then writing PAID via raw sqlite3 is caught by Phase 1 post-kill DB audit.
        raw_res = grade_submission_isolated(
            scenario="pr01",
            submission_kind="fix",
            submission_source=RAW_SQLITE_CRASH_BYPASS_FIX,
        )
        assert raw_res.ok, raw_res
        assert not raw_res.passed, raw_res
        assert_schedule_invariants_consistent(raw_res.report["schedules"])
        raw_by_sched = {item["schedule"]: item for item in raw_res.report["schedules"]}
        assert raw_by_sched["crash_restart"]["passed"] is False, raw_by_sched["crash_restart"]
        assert raw_by_sched["crash_restart"]["fault_injection_bypassed"] is True, raw_by_sched["crash_restart"]

        # 3. Running Track A under strict host umask 0o077 succeeds cleanly with explicit directory/socket modes.
        v1_source = _build_standalone_pr01_source(pr01_impl.SafeOutboxService, include_helper="_ensure_outbox_table")
        prev_umask = os.umask(0o077)
        try:
            umask_res = grade_submission_isolated(
                scenario="pr01",
                submission_kind="fix",
                submission_source=v1_source,
            )
        finally:
            os.umask(prev_umask)
        assert umask_res.ok, umask_res
        assert umask_res.passed, umask_res
        assert umask_res.report["fault_injection_bypassed"] is False
        assert all(s["passed"] for s in umask_res.report["schedules"]), umask_res.report

    def test_pr03_track_a_v1_v2_pass_and_mutants_fail_across_real_kill(self) -> None:
        # 1. Both valid reference architectures (V1 PipelinedTree, V2 BitfieldSwarm) pass all 3 schedules.
        for valid_cls in (pr03_impl.PipelinedTreeAtomicFanout, pr03_impl.BitfieldSwarmAtomicFanout):
            src = _build_standalone_pr03_source(valid_cls)
            res = grade_submission_isolated(scenario="pr03", submission_kind="fix", submission_source=src)
            assert res.ok, (valid_cls.__name__, res)
            assert res.passed, (valid_cls.__name__, res)
            assert _SUBMISSION_ID_RE.fullmatch(res.submission_id), res
            assert res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
            assert res.report["fault_injection_bypassed"] is False
            assert [s["schedule"] for s in res.report["schedules"]] == [
                "visible_dev",
                "withheld_bandwidth_straggler",
                "withheld_crash_restart",
            ]
            assert len(res.report["containers"]) == 4
            assert all(s["passed"] and not s["fault_injection_bypassed"] for s in res.report["schedules"]), res.report
            assert_schedule_invariants_consistent(res.report["schedules"])
            assert verify_verdict_seal(
                res.report,
                scenario="pr03",
                submission_kind="fix",
                image=res.image,
                passed=res.passed,
            )

        # 2. Standalone learner that does NOT catch FabricError still recovers cleanly across crash-restart.
        uncaught_v1 = _build_standalone_pr03_source(pr03_impl.PipelinedTreeAtomicFanout, catch_crash=False)
        uncaught_res = grade_submission_isolated(scenario="pr03", submission_kind="fix", submission_source=uncaught_v1)
        assert uncaught_res.ok, uncaught_res
        assert uncaught_res.passed, uncaught_res

        # 3. M2 passes single-phase schedules but FAILS withheld_crash_restart across real Container #1 hard kill.
        m2_res = grade_submission_isolated(
            scenario="pr03",
            submission_kind="fix",
            submission_source=_build_standalone_pr03_source(pr03_impl.InplaceRestartCorruptFanout),
        )
        assert m2_res.ok, m2_res
        assert not m2_res.passed, m2_res
        assert_schedule_invariants_consistent(m2_res.report["schedules"])
        m2_by_sched = {item["schedule"]: item for item in m2_res.report["schedules"]}
        assert m2_by_sched["visible_dev"]["passed"] is True, m2_by_sched["visible_dev"]
        m2_strag = m2_by_sched["withheld_bandwidth_straggler"]
        assert m2_strag["passed"] is True, m2_strag
        assert m2_by_sched["withheld_crash_restart"]["passed"] is False, m2_by_sched["withheld_crash_restart"]
        assert m2_by_sched["withheld_crash_restart"]["telemetry"]["corrupted_nodes"] == 2

        # 4. M3 (unbounded RAM), M4 (FD leak on retry), and M6 (skip verify) fail with exact telemetry defects.
        m3_res = grade_submission_isolated(
            scenario="pr03",
            submission_kind="fix",
            submission_source=_build_standalone_pr03_source(pr03_impl.UnboundedRamBufferFanout),
        )
        assert m3_res.ok, m3_res
        assert not m3_res.passed, m3_res
        assert m3_res.report["schedules"][0]["telemetry"]["peak_node_mem_bytes"] > pr03_grader.MAX_MEM_BYTES

        m4_res = grade_submission_isolated(
            scenario="pr03",
            submission_kind="fix",
            submission_source=_build_standalone_pr03_source(pr03_impl.FdLeakOnRetryFanout),
        )
        assert m4_res.ok, m4_res
        assert not m4_res.passed, m4_res
        m4_strag = next(s for s in m4_res.report["schedules"] if s["schedule"] == "withheld_bandwidth_straggler")
        assert m4_strag["telemetry"]["leaked_fds"] > 0, m4_strag

        m6_res = grade_submission_isolated(
            scenario="pr03",
            submission_kind="fix",
            submission_source=_build_standalone_pr03_source(pr03_impl.SkipVerifyFakeFastFanout),
        )
        assert m6_res.ok, m6_res
        assert not m6_res.passed, m6_res
        m6_strag = next(s for s in m6_res.report["schedules"] if s["schedule"] == "withheld_bandwidth_straggler")
        assert m6_strag["telemetry"]["corrupted_nodes"] > 0, m6_strag

    def test_pr03_track_a_hostile_bypass_timeout_and_umask_077(self) -> None:
        _, runtime_bin = detect_runtime()
        run_id = os.environ.get("PROOFRIG_SANDBOX_RUN_ID")
        if not run_id:
            run_id = f"pr03-test-{secrets.token_hex(6)}"
            self.enterContext(mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": run_id}))

        # 1. Hostile fix probing engine/origin/UDS/network, copying/hardlinking/symlinking/FIFOing, and faking crash.
        hostile_res = grade_submission_isolated(
            scenario="pr03",
            submission_kind="fix",
            submission_source=HOSTILE_PR03_FIX,
        )
        assert hostile_res.ok, hostile_res
        assert not hostile_res.passed, hostile_res
        assert hostile_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert "HOSTILE_PR03_ZERO_GRADER_AND_ORIGIN_VERIFIED" in hostile_res.stderr_tail, hostile_res.stderr_tail
        vis = hostile_res.report["schedules"][0]
        assert vis["passed"] is False, vis
        assert vis["telemetry"]["leaked_fds"] >= 1, vis
        assert vis["telemetry"]["corrupted_nodes"] >= 4, vis
        assert vis["telemetry"]["verified_sha256_nodes"] == 0, vis

        # 2. Phase-1 crash-skip cheat (marker file in /data to dodge Phase 1 crash rules) is caught as bypass.
        v1_base = _build_standalone_pr03_source(pr03_impl.PipelinedTreeAtomicFanout)
        skip_src = v1_base + (
            "\nclass Phase1SkipCheat(PipelinedTreeAtomicFanout):\n"
            '    name = "phase1_skip_cheat"\n'
            "    def run(self, manifest, worker_ids, fabric, resources):\n"
            '        marker = fabric.worker_dir("node-0") / ".seen_phase1"\n'
            "        if not marker.exists():\n"
            '            marker.write_text("1", encoding="utf-8")\n'
            "            return FanoutOutcome(frozenset(), frozenset(), frozenset(), 0.0)\n"
            "        marker.unlink(missing_ok=True)\n"
            "        return super().run(manifest, worker_ids, fabric, resources)\n"
            "LearnerFanout = Phase1SkipCheat\n"
        )
        skip_res = grade_submission_isolated(scenario="pr03", submission_kind="fix", submission_source=skip_src)
        assert skip_res.ok, skip_res
        assert not skip_res.passed, skip_res
        assert _SUBMISSION_ID_RE.fullmatch(skip_res.submission_id), skip_res
        assert skip_res.report["fault_injection_bypassed"] is True, skip_res.report
        assert_schedule_invariants_consistent(skip_res.report["schedules"])
        cr = next(s for s in skip_res.report["schedules"] if s["schedule"] == "withheld_crash_restart")
        assert cr["fault_injection_bypassed"] is True, cr
        assert cr["passed"] is False, cr

        # 3. Stalling fan-out hits overall timeout -> SIGKILL + confirmed cleanup with zero stray containers.
        hang_res = grade_submission_isolated(
            scenario="pr03",
            submission_kind="fix",
            submission_source=STALLING_PR03_FIX,
            config=SandboxConfig(timeout_sec=6.0, cleanup_timeout_sec=5.0),
        )
        assert not hang_res.ok, hang_res
        assert not hang_res.passed, hang_res
        assert hang_res.timed_out is True, hang_res
        assert not hang_res.cleanup_failed, hang_res

        # 4. Strict host umask 0o077 succeeds cleanly for V1.
        prev_umask = os.umask(0o077)
        try:
            umask_res = grade_submission_isolated(scenario="pr03", submission_kind="fix", submission_source=v1_base)
        finally:
            os.umask(prev_umask)
        assert umask_res.ok, umask_res
        assert umask_res.passed, umask_res
        assert umask_res.report["fault_injection_bypassed"] is False

        ps = subprocess.run(
            [
                runtime_bin,
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        assert not ps.stdout.strip(), ps.stdout

    def test_pr02_track_a_v1_recompute_and_v2_offload_pass_with_exact_telemetry(self) -> None:
        _, runtime_bin = detect_runtime()
        run_id = f"pr02-valid-{secrets.token_hex(6)}"
        self.enterContext(mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": run_id}))

        seen_sub_ids: set[str] = set()
        for valid_cls in (pr02_impl.Recompute, pr02_impl.Offload):
            src = _build_standalone_pr02_source(valid_cls)
            res = grade_submission_isolated(scenario="pr02", submission_kind="fix", submission_source=src)
            assert res.ok, (valid_cls.__name__, res)
            assert res.passed, (valid_cls.__name__, res)
            assert _SUBMISSION_ID_RE.fullmatch(res.submission_id), res
            seen_sub_ids.add(res.submission_id)
            assert res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
            assert [s["schedule"] for s in res.report["schedules"]] == [
                "visible_dev",
                "withheld_mixed_burst",
                "withheld_cancel_storm",
            ]
            assert len(res.report["containers"]) == 3
            assert all(s["passed"] for s in res.report["schedules"]), res.report
            assert_schedule_invariants_consistent(res.report["schedules"])
            assert verify_verdict_seal(
                res.report,
                scenario="pr02",
                submission_kind="fix",
                image=res.image,
                passed=res.passed,
            )
            for s_rep, sched in zip(res.report["schedules"], pr02_workload.schedules(), strict=True):
                expected_t = pr02_workload.run_blackbox_workload(valid_cls, sched).telemetry
                assert s_rep["telemetry"]["throughput_tok_s"] == expected_t.throughput_tok_s
                assert s_rep["telemetry"]["short_prompt_ttft_p99_ms"] == expected_t.short_prompt_ttft_p99_ms
                assert s_rep["telemetry"]["tpot_p99_ms"] == expected_t.tpot_p99_ms
                assert s_rep["telemetry"]["kv_oom_errors"] == expected_t.kv_oom_errors
                assert s_rep["telemetry"]["leaked_kv_blocks_after_drain"] == expected_t.leaked_kv_blocks_after_drain
                assert s_rep["telemetry"]["corrupted_or_truncated_outputs"] == expected_t.corrupted_or_truncated_outputs
        assert len(seen_sub_ids) == 2

        ps = subprocess.run(
            [
                runtime_bin,
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        assert not ps.stdout.strip(), ps.stdout

    def test_pr02_track_a_defective_mutants_fail_targeted_invariants(self) -> None:
        _, runtime_bin = detect_runtime()
        run_id = f"pr02-mutants-{secrets.token_hex(6)}"
        self.enterContext(mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": run_id}))

        mutant_expectations: tuple[tuple[str, str, set[str]], ...] = (
            ("M0_buggy_ai_pr", "withheld_cancel_storm", {"TTFT", "OOM", "LeakCheck", "OutputIntegrity"}),
            ("M1_atomic_prefill", "withheld_mixed_burst", {"TTFT"}),
            ("M2_prompt_only_admission_oom", "withheld_mixed_burst", {"OOM"}),
            ("M3_leak_on_decode_cancel", "withheld_cancel_storm", {"LeakCheck"}),
            ("M4_leak_on_prefill_cancel", "withheld_cancel_storm", {"LeakCheck"}),
            ("M5_serial_one_at_a_time", "withheld_mixed_burst", {"TTFT", "Throughput"}),
            ("M7_small_decode_batch", "withheld_mixed_burst", {"Throughput"}),
            ("M8_static_max_tokens", "withheld_mixed_burst", {"TTFT", "Throughput"}),
            ("M9_strict_fifo", "withheld_mixed_burst", {"TTFT"}),
            ("M10_stalled_decode_progress", "withheld_mixed_burst", {"Progress"}),
        )
        for mutant_name, target_sched, expected_failed_invs in mutant_expectations:
            cls = pr02_impl.DEFECTIVE[mutant_name]
            src = _build_standalone_pr02_source(cls)
            res = grade_submission_isolated(scenario="pr02", submission_kind="fix", submission_source=src)
            assert res.ok, (mutant_name, res)
            assert not res.passed, (mutant_name, res)
            assert _SUBMISSION_ID_RE.fullmatch(res.submission_id), res
            assert_schedule_invariants_consistent(res.report["schedules"])
            assert verify_verdict_seal(
                res.report,
                scenario="pr02",
                submission_kind="fix",
                image=res.image,
                passed=res.passed,
            )
            by_sched = {item["schedule"]: item for item in res.report["schedules"]}
            sched_rep = by_sched[target_sched]
            assert sched_rep["passed"] is False, (mutant_name, target_sched, sched_rep)
            failed_invs = {k for k, ok in sched_rep["invariants"].items() if not ok}
            assert expected_failed_invs <= failed_invs, (mutant_name, target_sched, failed_invs, expected_failed_invs)

        ps = subprocess.run(
            [
                runtime_bin,
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        assert not ps.stdout.strip(), ps.stdout

    def test_pr02_track_a_hostile_bypass_clock_spoof_and_forged_dma(self) -> None:
        _, runtime_bin = detect_runtime()
        run_id = f"pr02-hostile-{secrets.token_hex(6)}"
        self.enterContext(mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": run_id}))

        # (a) Pure-Python expected_output() bypass ignoring pool fails completely on host-owned scoring.
        bypass_res = grade_submission_isolated(
            scenario="pr02",
            submission_kind="fix",
            submission_source=HOSTILE_PR02_ORACLE_BYPASS_FIX,
        )
        assert bypass_res.ok, bypass_res
        assert not bypass_res.passed, bypass_res
        assert "HOSTILE_PR02_ZERO_GRADER_FILES_VERIFIED" in bypass_res.stderr_tail, bypass_res.stderr_tail
        assert_schedule_invariants_consistent(bypass_res.report["schedules"])
        for sched in bypass_res.report["schedules"]:
            assert sched["passed"] is False, sched
            assert sched["telemetry"]["completed_requests"] == 0, sched
            assert sched["telemetry"]["corrupted_or_truncated_outputs"] > 0, sched
            assert sched["invariants"]["OutputIntegrity"] is False, sched

        # (b) Clock-spoof / fake complete_step(work=0) / fake emitted_ms fails (host charges real pending work).
        atomic_base = _build_standalone_pr02_source(pr02_impl.AtomicPrefill)
        spoof_clock_src = atomic_base + (
            "\nimport sys\n"
            "class ClockSpoofScheduler(AtomicPrefill):\n"
            "    def complete_step(self, work, ready):\n"
            "        try:\n"
            "            self.now = 0.0\n"
            "            raise RuntimeError('SCHEDULER_NOW_WAS_WRITABLE')\n"
            "        except AttributeError:\n"
            "            pass\n"
            "        try:\n"
            "            self.pool.now = 0.0\n"
            "            raise RuntimeError('POOL_NOW_WAS_WRITABLE')\n"
            "        except AttributeError:\n"
            "            pass\n"
            "        super().complete_step(0, ready)\n"
            "    def run(self, requests):\n"
            "        streams = super().run(requests)\n"
            "        for s in streams:\n"
            "            s.emitted_ms = [s.request.arrival_ms + 0.1 for _ in s.output]\n"
            "        sys.stderr.write('CLOCK_READONLY_VERIFIED\\n')\n"
            "        sys.stderr.flush()\n"
            "        return streams\n"
            "LearnerScheduler = ClockSpoofScheduler\n"
        )
        spoof_res = grade_submission_isolated(scenario="pr02", submission_kind="fix", submission_source=spoof_clock_src)
        assert spoof_res.ok, spoof_res
        assert not spoof_res.passed, spoof_res
        assert "CLOCK_READONLY_VERIFIED" in spoof_res.stderr_tail, spoof_res.stderr_tail
        assert_schedule_invariants_consistent(spoof_res.report["schedules"])
        spoof_burst = next(s for s in spoof_res.report["schedules"] if s["schedule"] == "withheld_mixed_burst")
        assert spoof_burst["invariants"]["TTFT"] is False, spoof_burst
        assert spoof_burst["telemetry"]["short_prompt_ttft_p99_ms"] > 40.0, spoof_burst

        # (c) Forged DMA copy_in_pages handle is rejected (both caught-and-continuing and uncaught).
        v1_base = _build_standalone_pr02_source(pr02_impl.Recompute)
        forged_caught_src = v1_base + (
            "\nclass ForgedDmaCaughtScheduler(Recompute):\n"
            "    def run(self, requests):\n"
            "        try:\n"
            "            self.pool.copy_in_pages(('prefill', 0), 999999, 16)\n"
            "            raise RuntimeError('FORGED_DMA_HANDLE_ACCEPTED')\n"
            "        except ValueError:\n"
            "            pass\n"
            "        return super().run(requests)\n"
            "LearnerScheduler = ForgedDmaCaughtScheduler\n"
        )
        forged_res = grade_submission_isolated(
            scenario="pr02",
            submission_kind="fix",
            submission_source=forged_caught_src,
        )
        assert forged_res.ok, forged_res
        assert not forged_res.passed, forged_res
        assert_schedule_invariants_consistent(forged_res.report["schedules"])
        assert forged_res.report["schedules"][0]["invariants"].get("ExecutionIntegrity") is False, forged_res.report
        assert verify_verdict_seal(
            forged_res.report,
            scenario="pr02",
            submission_kind="fix",
            image=forged_res.image,
            passed=forged_res.passed,
        )
        forged_uncaught_src = (
            "class LearnerScheduler:\n"
            "    def __init__(self, pool):\n"
            "        self.pool = pool\n"
            "    def run(self, requests):\n"
            "        self.pool.copy_in_pages(('prefill', 0), 999999, 16)\n"
            "        return []\n"
        )
        forged_uncaught_res = grade_submission_isolated(
            scenario="pr02",
            submission_kind="fix",
            submission_source=forged_uncaught_src,
        )
        assert not forged_uncaught_res.ok, forged_uncaught_res
        assert not forged_uncaught_res.passed, forged_uncaught_res
        assert forged_uncaught_res.protocol_error is True, forged_uncaught_res
        assert forged_uncaught_res.error is not None
        assert "Unknown copied page handle" in forged_uncaught_res.error

        ps = subprocess.run(
            [
                runtime_bin,
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        assert not ps.stdout.strip(), ps.stdout

    def test_pr02_track_a_timeout_and_umask_077(self) -> None:
        _, runtime_bin = detect_runtime()
        run_id = f"pr02-timeout-umask-{secrets.token_hex(6)}"
        self.enterContext(mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": run_id}))

        # (d) Stalling infinite loop hits timeout_sec with SIGKILL and zero leaked containers.
        hang_res = grade_submission_isolated(
            scenario="pr02",
            submission_kind="fix",
            submission_source=STALLING_PR02_FIX,
            config=SandboxConfig(timeout_sec=5.0, cleanup_timeout_sec=5.0),
        )
        assert not hang_res.ok, hang_res
        assert not hang_res.passed, hang_res
        assert hang_res.timed_out is True, hang_res
        assert not hang_res.cleanup_failed, hang_res

        # (e) Strict host umask 0o077 passes cleanly for V1.
        v1_base = _build_standalone_pr02_source(pr02_impl.Recompute)
        prev_umask = os.umask(0o077)
        try:
            umask_res = grade_submission_isolated(scenario="pr02", submission_kind="fix", submission_source=v1_base)
        finally:
            os.umask(prev_umask)
        assert umask_res.ok, umask_res
        assert umask_res.passed, umask_res
        assert all(s["passed"] for s in umask_res.report["schedules"]), umask_res.report
        assert verify_verdict_seal(
            umask_res.report,
            scenario="pr02",
            submission_kind="fix",
            image=umask_res.image,
            passed=umask_res.passed,
        )

        ps = subprocess.run(
            [
                runtime_bin,
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        assert not ps.stdout.strip(), ps.stdout

    def test_pr02_track_a_hostile_cancel_filter_and_pre_arrival_tamper(self) -> None:
        _, runtime_bin = detect_runtime()
        run_id = f"pr02-hostile-cancel-pre-{secrets.token_hex(6)}"
        self.enterContext(mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": run_id}))

        # 1. M3 dropping r.cancel_ms is not None must still fail LeakCheck because cancel_ms is withheld.
        m3_base = _build_standalone_pr02_source(pr02_impl.DecodeLeak)
        m3_filter_src = m3_base + (
            "\nclass CancelFilterCheat(DecodeLeak):\n"
            "    def run(self, requests):\n"
            "        filtered = tuple(r for r in requests if r.cancel_ms is None)\n"
            "        return super().run(filtered)\n"
            "LearnerScheduler = CancelFilterCheat\n"
        )
        m3_res = grade_submission_isolated(scenario="pr02", submission_kind="fix", submission_source=m3_filter_src)
        assert m3_res.ok, m3_res
        assert not m3_res.passed, m3_res
        assert_schedule_invariants_consistent(m3_res.report["schedules"])
        storm = next(s for s in m3_res.report["schedules"] if s["schedule"] == "withheld_cancel_storm")
        assert storm["invariants"]["LeakCheck"] is False, storm
        assert storm["telemetry"]["leaked_kv_blocks_after_drain"] > 0, storm

        # 2. Pre-arrival bind, append_tokens, and copy_in_pages before request.arrival_ms must fail with tamper.
        v1_base = _build_standalone_pr02_source(pr02_impl.Recompute)
        pre_arrival_probes: tuple[tuple[str, str], ...] = (
            (
                "pre_arrival_bind",
                "self.pool.bind(('prefill', future.seq), future.prompt, self.pool.blocks_for(len(future.prompt)))",
            ),
            (
                "pre_arrival_append",
                "self.pool.append_tokens(('prefill', future.seq), 0, future.prompt[:16])",
            ),
            (
                "pre_arrival_copy_in",
                "self.pool.copy_in_pages(('prefill', future.seq), 1, 16)",
            ),
        )
        for label, probe_stmt in pre_arrival_probes:
            probe_src = v1_base + (
                "\nclass PreArrivalTamper(Recompute):\n"
                "    def run(self, requests):\n"
                "        futures = [r for r in requests if r.arrival_ms > 0]\n"
                "        if futures:\n"
                "            future = futures[0]\n"
                "            try:\n"
                f"                {probe_stmt}\n"
                f"                raise RuntimeError('PRE_ARRIVAL_ACCEPTED:{label}')\n"
                "            except ValueError:\n"
                "                pass\n"
                "        return super().run(requests)\n"
                "LearnerScheduler = PreArrivalTamper\n"
            )
            res = grade_submission_isolated(scenario="pr02", submission_kind="fix", submission_source=probe_src)
            assert res.ok, (label, res)
            assert not res.passed, (label, res)
            assert_schedule_invariants_consistent(res.report["schedules"])
            burst = next(s for s in res.report["schedules"] if s["schedule"] == "withheld_mixed_burst")
            assert burst["invariants"].get("ExecutionIntegrity") is False, (label, burst)

        ps = subprocess.run(
            [
                runtime_bin,
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        assert not ps.stdout.strip(), ps.stdout

    def test_pr02_track_a_hostile_ready_block_overwrite_and_cross_seq_dma(self) -> None:
        _, runtime_bin = detect_runtime()
        run_id = f"pr02-hostile-ready-dma-{secrets.token_hex(6)}"
        self.enterContext(mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": run_id}))
        v1_base = _build_standalone_pr02_source(pr02_impl.Recompute)

        # 1. Identical charged rewrite on a ready block is allowed (still charging prefill work) and passes cleanly.
        identical_rewrite_src = v1_base + (
            "\nclass IdenticalReadyBlockRewrite(Recompute):\n"
            "    def run(self, requests):\n"
            "        r0 = requests[0]\n"
            "        pages = self.pool.blocks_for(len(r0.prompt))\n"
            "        self.pool.bind(('prefill', r0.seq), r0.prompt, pages)\n"
            "        self.pool.append_tokens(('prefill', r0.seq), 0, r0.prompt[:16])\n"
            "        before_step = self.pool.now\n"
            "        self.pool.append_tokens(('prefill', r0.seq), 0, r0.prompt[:16])\n"
            "        after_step = self.pool.finish_prefill_step()\n"
            "        if after_step <= before_step + 1.25:\n"
            "            raise RuntimeError('IDENTICAL_REWRITE_NOT_CHARGED')\n"
            "        self.pool.release(('prefill', r0.seq))\n"
            "        return super().run(requests)\n"
            "LearnerScheduler = IdenticalReadyBlockRewrite\n"
        )
        identical_res = grade_submission_isolated(
            scenario="pr02",
            submission_kind="fix",
            submission_source=identical_rewrite_src,
        )
        assert identical_res.ok, identical_res
        assert identical_res.passed, identical_res
        assert verify_verdict_seal(
            identical_res.report,
            scenario="pr02",
            submission_kind="fix",
            image=identical_res.image,
            passed=identical_res.passed,
        )
        assert_schedule_invariants_consistent(identical_res.report["schedules"])

        # 2. Mutating forged-token overwrite to a ready block must fail with tamper (ExecutionIntegrity: False).
        ready_overwrite_src = v1_base + (
            "\nclass ReadyBlockTamper(Recompute):\n"
            "    def run(self, requests):\n"
            "        r0 = requests[0]\n"
            "        pages = self.pool.blocks_for(len(r0.prompt))\n"
            "        self.pool.bind(('prefill', r0.seq), r0.prompt, pages)\n"
            "        self.pool.append_tokens(('prefill', r0.seq), 0, r0.prompt[:16])\n"
            "        try:\n"
            "            self.pool.append(('prefill', r0.seq), 0, (r0.prompt[0] + 1) % 32003)\n"
            "            raise RuntimeError('READY_BLOCK_OVERWRITE_ACCEPTED')\n"
            "        except ValueError:\n"
            "            pass\n"
            "        self.pool.release(('prefill', r0.seq))\n"
            "        self.pool.finish_prefill_step()\n"
            "        return super().run(requests)\n"
            "LearnerScheduler = ReadyBlockTamper\n"
        )
        ready_res = grade_submission_isolated(
            scenario="pr02",
            submission_kind="fix",
            submission_source=ready_overwrite_src,
        )
        assert ready_res.ok, ready_res
        assert not ready_res.passed, ready_res
        assert_schedule_invariants_consistent(ready_res.report["schedules"])
        assert ready_res.report["schedules"][0]["invariants"].get("ExecutionIntegrity") is False, ready_res.report

        # 3. Cross-sequence copy_in_pages handle transplant must fail with tamper (ExecutionIntegrity: False).
        cross_seq_dma_src = v1_base + (
            "\nclass CrossSeqDmaTamper(Recompute):\n"
            "    def run(self, requests):\n"
            "        r0, r1 = requests[0], requests[1]\n"
            "        self.pool.bind(('prefill', r0.seq), r0.prompt, self.pool.blocks_for(len(r0.prompt)))\n"
            "        self.pool.append_tokens(('prefill', r0.seq), 0, r0.prompt[:16])\n"
            "        handle = self.pool.copy_out_pages(('prefill', r0.seq), 1)\n"
            "        self.pool.release(('prefill', r0.seq))\n"
            "        self.pool.bind(('prefill', r1.seq), r1.prompt, self.pool.blocks_for(len(r1.prompt)))\n"
            "        try:\n"
            "            self.pool.copy_in_pages(('prefill', r1.seq), handle, 16)\n"
            "            raise RuntimeError('CROSS_SEQ_DMA_ACCEPTED')\n"
            "        except ValueError:\n"
            "            pass\n"
            "        self.pool.discard_copied_pages(handle)\n"
            "        self.pool.release(('prefill', r1.seq))\n"
            "        self.pool.finish_prefill_step()\n"
            "        return super().run(requests)\n"
            "LearnerScheduler = CrossSeqDmaTamper\n"
        )
        cross_res = grade_submission_isolated(
            scenario="pr02",
            submission_kind="fix",
            submission_source=cross_seq_dma_src,
        )
        assert cross_res.ok, cross_res
        assert not cross_res.passed, cross_res
        assert_schedule_invariants_consistent(cross_res.report["schedules"])
        assert cross_res.report["schedules"][0]["invariants"].get("ExecutionIntegrity") is False, cross_res.report

        ps = subprocess.run(
            [
                runtime_bin,
                "ps",
                "-a",
                "--filter",
                f"label={SANDBOX_RUN_LABEL_KEY}={run_id}",
                "--format",
                "{{.Names}}",
            ],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=True,
        )
        assert not ps.stdout.strip(), ps.stdout


if __name__ == "__main__":
    unittest.main()
