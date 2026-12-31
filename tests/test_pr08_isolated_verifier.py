"""Contract and offline Podman E2E tests for PR-08 out-of-container Track A and Track B verifiers."""

from __future__ import annotations

import ast
import contextlib
import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
import weakref
from pathlib import Path
from typing import Any
from unittest import mock

from engine.pr08_durable_dag_orchestrator import activity_client as pr08_activity
from engine.pr08_durable_dag_orchestrator import isolated_verifier as pr08_iso
from engine.pr08_durable_dag_orchestrator import starter as pr08_starter
from engine.pr08_durable_dag_orchestrator import workflow_store as pr08_store
from engine.pr08_durable_dag_orchestrator import workload as pr08_workload
from engine.pr08_durable_dag_orchestrator.activity_client import ActivityExecutor
from engine.pr08_durable_dag_orchestrator.workflow_store import (
    StepDefinition,
    WorkflowDefinition,
    WorkflowStore,
)
from engine.sandbox import guest_pr08_runner as guest_pr08_mod
from engine.sandbox.isolated_verifier import (
    ISOLATION_MODE_OUT_OF_CONTAINER,
    OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS,
    PrivateIsolatedScenarioProvider,
    collect_spec_observations,
    grade_spec_isolated,
    grade_submission_isolated,
    verify_verdict_seal,
)
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    SANDBOX_RUN_LABEL_KEY,
    SandboxConfig,
    available_isolated_scenarios,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
_PR08_DIR = REPO_ROOT / "engine" / "pr08_durable_dag_orchestrator"
_GUEST_RUNNER = REPO_ROOT / "engine" / "sandbox" / "guest_pr08_runner.py"

_COMPLETE_PR08_SPEC = """\
def check(t) -> bool:
    return (
        t.duplicate_unkeyed_effects == 0
        and t.concurrent_step_lease_overlaps == 0
        and t.stale_lease_completions == 0
        and t.premature_join_executions == 0
        and t.accepted_cyclic_dags == 0
        and t.post_cancel_step_dispatches == 0
        and t.completed_workflows == t.expected_terminal_workflows
        and t.stalled_workflows == 0
        and t.max_step_recovery_ms <= 3000.0
        and t.unbounded_step_retries == 0
        and t.lost_committed_transitions == 0
        and t.corrupted_state_rows == 0
        and t.peak_in_memory_payloads <= 64
        and t.peak_active_workers <= 12
        and t.leaked_worker_slots == 0
    )
"""

_ABLATED_NO_CRASH_SPEC = """\
def check(t) -> bool:
    return (
        t.duplicate_unkeyed_effects == 0
        and t.concurrent_step_lease_overlaps == 0
        and t.stale_lease_completions == 0
        and t.premature_join_executions == 0
        and t.accepted_cyclic_dags == 0
        and t.post_cancel_step_dispatches == 0
        and t.completed_workflows == t.expected_terminal_workflows
        and t.stalled_workflows == 0
        and t.max_step_recovery_ms <= 3000.0
        and t.unbounded_step_retries == 0
        and t.peak_in_memory_payloads <= 64
        and t.peak_active_workers <= 12
        and t.leaked_worker_slots == 0
    )
"""

_ALTERNATING_SPEC = """\
_calls = 0

def check(t) -> bool:
    global _calls
    _calls += 1
    return (_calls % 2) == 0
"""

_NON_BOOL_SPEC = """\
def check(t):
    return 1
"""


def _standalone_orchestrator_source(target_class: str) -> str:
    """Build a standalone zero-engine-import `orchestrator.py` for any PR-08 implementation class."""
    base_src = (_PR08_DIR / "orchestrator.py").read_text(encoding="utf-8")
    base_src = base_src.replace("from .activity_client import", "from activity_client import")
    base_src = base_src.replace("from .workflow_store import", "from workflow_store import")
    if target_class == "DagOrchestrator":
        return base_src

    impl_src = (_PR08_DIR / "implementations.py").read_text(encoding="utf-8")
    impl_src = impl_src.replace("from __future__ import annotations\n", "")
    impl_src = re.sub(r"from \.orchestrator import [^\n]+\n", "", impl_src)
    impl_src = impl_src.replace("from .activity_client import", "from activity_client import")
    impl_src = impl_src.replace("from .workflow_store import", "from workflow_store import")
    return f"{base_src}\n\n{impl_src}\n\nDagOrchestrator = {target_class}\n"


def _send_and_recv_json(sock: socket.socket, payload: dict[str, Any]) -> dict[str, Any]:
    sock.sendall((json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8"))
    chunks = bytearray()
    while b"\n" not in chunks:
        chunk = sock.recv(4096)
        if not chunk:
            break
        chunks.extend(chunk)
    assert chunks, "Expected JSON reply from host server."
    parsed = json.loads(bytes(chunks).split(b"\n", 1)[0].decode("utf-8"))
    assert isinstance(parsed, dict)
    return parsed


def _make_clean_workflow_db(data_dir: Path) -> Path:
    db_path = data_dir / "workflow.db"
    with WorkflowStore(db_path) as store:
        store.create_workflow(
            WorkflowDefinition(
                workflow_id="wf-1",
                steps=(StepDefinition("s1", "work", input_payload="pl:wf-1:s1:in:abc"),),
                submitted_ms=0.0,
            ),
            record_event=True,
        )
    return db_path


class Pr08IsolatedVerifierContractTests(unittest.TestCase):
    """Fast contract tests covering discovery, staging, hardening, SQLite audit, and RPC validation."""

    def test_private_provider_discovery_and_protocol_spec(self) -> None:
        provider = pr08_iso.PRIVATE_ISOLATED_SCENARIO
        assert isinstance(provider, PrivateIsolatedScenarioProvider)
        assert provider.scenario == "pr08"
        assert provider.protocol_spec.protocol_version == "proofrig-isolated-fix-pr08/v1"
        assert provider.protocol_spec.implemented is True
        assert provider.protocol_spec.guest_entry_file == "orchestrator.py"
        assert provider.protocol_spec.transport == "host-spc-t-uds"
        assert "pr08" in available_isolated_scenarios()

        obs = collect_spec_observations("pr08")
        assert OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr08"] == provider.protocol_spec
        assert len(obs) == 11 * 3
        expected_fields = {
            "schedule_name",
            "is_crash_restart",
            "expected_terminal_workflows",
            "completed_workflows",
            "duplicate_unkeyed_effects",
            "stale_lease_completions",
            "premature_join_executions",
            "accepted_cyclic_dags",
            "concurrent_step_lease_overlaps",
            "post_cancel_step_dispatches",
            "stalled_workflows",
            "max_step_recovery_ms",
            "lost_committed_transitions",
            "corrupted_state_rows",
            "unbounded_step_retries",
            "peak_in_memory_payloads",
            "peak_active_workers",
            "leaked_worker_slots",
        }
        for item in obs:
            assert set(item.telemetry_dict.keys()) == expected_fields

    def test_guest_runner_has_zero_engine_imports_and_no_forbidden_tokens(self) -> None:
        source = _GUEST_RUNNER.read_text(encoding="utf-8")
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("engine"), alias.name
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                assert not node.module.startswith("engine"), node.module

        for leaked in (
            "HostActivityExecutor",
            "withheld_fanout_cycle_cancel",
            "withheld_crash_replay_restart",
            "M0_buggy_ai_pr",
            "V1_topological_lease_scheduler",
            "V2_event_sourced_replay_engine",
        ):
            assert leaked not in source, leaked

    def test_stage_bundle_zero_leakage_and_pruning(self) -> None:
        starter_src = _standalone_orchestrator_source("DagOrchestrator")
        with tempfile.TemporaryDirectory(prefix="pr08_stage_") as tmp:
            stage_root = Path(tmp) / "work"
            pr08_iso.stage_isolated_pr08_fix_bundle(stage_root, submission_source=starter_src)
            actual = {p.relative_to(stage_root).as_posix() for p in stage_root.rglob("*") if p.is_file()}
            assert actual == {
                "README.md",
                "workflow_store.py",
                "activity_client.py",
                "orchestrator.py",
                "guest_common.py",
                "guest_pr08_runner.py",
            }
            for leaked in pr08_starter.FORBIDDEN_LEAKAGE_TOKENS:
                for rel in ("README.md", "workflow_store.py", "activity_client.py", "guest_common.py"):
                    assert leaked.encode("utf-8") not in (stage_root / rel).read_bytes(), (leaked, rel)
            help_proc = subprocess.run(
                [sys.executable, "-I", "-B", str(stage_root / "guest_pr08_runner.py"), "--help"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert help_proc.returncode == 0, help_proc.stderr

    def test_container_args_hardening_selinux_and_run_label(self) -> None:
        cfg = SandboxConfig(memory_limit="256m", cpus="1.0", pids_limit=64, tmpfs_size_mb=32)
        enforcing = pr08_iso.build_isolated_pr08_container_args(
            "podman",
            container_name="proofrig-test-pr08",
            work_dir=Path("/tmp/w"),
            data_dir=Path("/tmp/d"),
            sock_dir=Path("/tmp/s"),
            image=DEFAULT_IMAGE,
            config=cfg,
            selinux_enforcing=True,
            run_id="run-pr08-123",
        )
        assert "--pull=never" in enforcing
        assert "--read-only" in enforcing
        assert "--network" in enforcing
        assert "none" in enforcing
        assert "--cap-drop" in enforcing
        assert "ALL" in enforcing
        assert "no-new-privileges:true" in enforcing
        assert "65534:65534" in enforcing
        assert f"{SANDBOX_RUN_LABEL_KEY}=run-pr08-123" in enforcing
        assert "/tmp/w:/work:ro,Z" in enforcing
        assert "/tmp/d:/data:rw,Z" in enforcing
        assert "/tmp/s:/run/proofrig-uds:ro,z" in enforcing

        permissive = pr08_iso.build_isolated_pr08_container_args(
            "podman",
            container_name="proofrig-test-pr08",
            work_dir=Path("/tmp/w"),
            data_dir=Path("/tmp/d"),
            sock_dir=Path("/tmp/s"),
            image=DEFAULT_IMAGE,
            config=cfg,
            selinux_enforcing=False,
            run_id=None,
        )
        assert "/tmp/w:/work:ro" in permissive
        assert "/tmp/d:/data:rw" in permissive
        assert "/tmp/s:/run/proofrig-uds:ro" in permissive
        assert not any(arg.startswith(f"{SANDBOX_RUN_LABEL_KEY}=") for arg in permissive)

    def test_host_sqlite_audit_rejects_symlinks_hardlinks_fifos_schema_tamper_and_corruption(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr08_audit_") as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir()
            assert pr08_iso.audit_pr08_sqlite_db(data_dir) is None

            db_path = _make_clean_workflow_db(data_dir)
            clean = pr08_iso.audit_pr08_sqlite_db(data_dir)
            assert clean is not None
            assert clean.corrupted_rows == 0
            assert "wf-1" in clean.workflows
            assert ("wf-1", "s1") in clean.steps

            # Unexpected extra file rejected.
            extra = data_dir / "extra.tmp"
            extra.write_bytes(b"x")
            assert pr08_iso.audit_pr08_sqlite_db(data_dir) is None
            extra.unlink()

            # Symlink rejected.
            sym = data_dir / "workflow.db-journal"
            sym.symlink_to(db_path)
            assert pr08_iso.audit_pr08_sqlite_db(data_dir) is None
            sym.unlink()

            # Hardlink rejected.
            hard = data_dir / "workflow.db-journal"
            os.link(db_path, hard)
            assert pr08_iso.audit_pr08_sqlite_db(data_dir) is None
            hard.unlink()

            # FIFO rejected.
            fifo = data_dir / "workflow.db-journal"
            os.mkfifo(fifo)
            assert pr08_iso.audit_pr08_sqlite_db(data_dir) is None
            fifo.unlink()

            # SQLite trigger rejected.
            with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute("CREATE TRIGGER evil_trg AFTER INSERT ON steps BEGIN SELECT 1; END")
                conn.commit()
            assert pr08_iso.audit_pr08_sqlite_db(data_dir) is None
            with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute("DROP TRIGGER evil_trg")
                conn.commit()

            # SQLite view rejected.
            with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute("CREATE VIEW evil_view AS SELECT * FROM workflows")
                conn.commit()
            assert pr08_iso.audit_pr08_sqlite_db(data_dir) is None
            with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute("DROP VIEW evil_view")
                conn.commit()

            # Corrupted row checksum is counted cleanly.
            with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute("UPDATE workflows SET checksum = checksum + 1 WHERE workflow_id = 'wf-1'")
                conn.commit()
            corrupted = pr08_iso.audit_pr08_sqlite_db(data_dir)
            assert corrupted is not None
            assert corrupted.corrupted_rows >= 1

    def _assert_raw_sets_protocol_error(self, data_dir: Path, payload: bytes) -> None:
        observer = pr08_iso._HostPr08DbObserver(data_dir, frozenset())
        srv = pr08_iso._HostActivityExecutorServer(ActivityExecutor(), deps_by_wf={}, observer=observer)
        cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            cli.settimeout(2.0)
            cli.connect(("127.0.0.1", srv.port))
            try:
                cli.sendall(payload)
                assert cli.recv(4096) == b""
            except ConnectionResetError, BrokenPipeError:
                pass
            srv._thread.join(timeout=2.0)
            assert srv.protocol_error is True
        finally:
            cli.close()
            srv.close()

    def test_executor_rpc_server_rejects_malformed_oversized_nan_and_bad_frames(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr08_rpc_") as tmp:
            data_dir = Path(tmp)
            _make_clean_workflow_db(data_dir)
            self._assert_raw_sets_protocol_error(data_dir, b"{bad-json\n")
            self._assert_raw_sets_protocol_error(data_dir, b'{"op":"submit_activity","lease_expires_ms":NaN}\n')
            self._assert_raw_sets_protocol_error(data_dir, b"A" * (pr08_iso._MAX_RPC_LINE_BYTES + 64) + b"\n")

            bad_frames = (
                {"op": "unknown_op"},
                {"op": "release_worker", "slot_id": True},
                {"op": "submit_activity", "slot_id": 1, "request": "bad"},
                {"op": "submit_activity", "slot_id": 1, "request": {"workflow_id": "w", "timeout_ms": -5.0}},
            )
            for frame in bad_frames:
                observer = pr08_iso._HostPr08DbObserver(data_dir, frozenset())
                srv = pr08_iso._HostActivityExecutorServer(ActivityExecutor(), deps_by_wf={}, observer=observer)
                cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                try:
                    cli.settimeout(2.0)
                    cli.connect(("127.0.0.1", srv.port))
                    cli.sendall((json.dumps(frame) + "\n").encode("utf-8"))
                    with contextlib.suppress(ConnectionResetError, BrokenPipeError):
                        assert cli.recv(4096) == b""
                    srv._thread.join(timeout=2.0)
                    assert srv.protocol_error is True, frame
                finally:
                    cli.close()
                    srv.close()

            # Sanity-check valid acquire -> release round trip.
            observer = pr08_iso._HostPr08DbObserver(data_dir, frozenset())
            srv_ok = pr08_iso._HostActivityExecutorServer(ActivityExecutor(), deps_by_wf={}, observer=observer)
            cli_ok = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                cli_ok.settimeout(2.0)
                cli_ok.connect(("127.0.0.1", srv_ok.port))
                acq = _send_and_recv_json(cli_ok, {"op": "acquire_worker"})
                assert acq["ok"] is True
                rel = _send_and_recv_json(cli_ok, {"op": "release_worker", "slot_id": acq["slot_id"]})
                assert rel["ok"] is True
                assert srv_ok.protocol_error is False
            finally:
                cli_ok.close()
                srv_ok.close()

    def test_select_orchestrator_cls_named_only_and_rejects_imported_classes(self) -> None:
        def _make_cls(mod_name: str, cls_name: str) -> type[Any]:
            attrs: dict[str, Any] = {"__module__": mod_name}
            for m in guest_pr08_mod._REQUIRED_ORCHESTRATOR_METHODS:
                attrs[m] = lambda _self, *_a, **_kw: None
            return type(cls_name, (), attrs)

        mod_ok = types.ModuleType("cand_ok")
        cls_ok = _make_cls("cand_ok", "DagOrchestrator")
        vars(mod_ok)["DagOrchestrator"] = cls_ok
        vars(mod_ok)["LearnerDagOrchestrator"] = type("LearnerDagOrchestrator", (), {"__module__": "cand_ok"})
        assert guest_pr08_mod._select_orchestrator_cls(mod_ok) is cls_ok

        mod_imp = types.ModuleType("cand_imp")
        vars(mod_imp)["DagOrchestrator"] = _make_cls("other_mod", "DagOrchestrator")
        try:
            guest_pr08_mod._select_orchestrator_cls(mod_imp)
        except ValueError:
            pass
        else:
            raise AssertionError("Expected imported DagOrchestrator to be rejected.")

        mod_wrong_name = types.ModuleType("cand_wrong")
        vars(mod_wrong_name)["MyCustomOrchestrator"] = _make_cls("cand_wrong", "MyCustomOrchestrator")
        try:
            guest_pr08_mod._select_orchestrator_cls(mod_wrong_name)
        except ValueError:
            pass
        else:
            raise AssertionError("Expected unnamed orchestrator class to be rejected.")

    def test_remote_executor_hides_markers_and_registers_all_noncyclic_steps(self) -> None:
        remote_cls = guest_pr08_mod._build_remote_executor_class(pr08_activity)
        meta = {"now_ms": 0.0, "max_workers": 12, "active_workers": 0, "peak_active_workers": 0, "inflight_count": 0}
        remote = remote_cls(None, meta)  # type: ignore[arg-type]
        assert not hasattr(remote, "_markers")

        seen_markers: set[str] = set()

        class _NoopOrch:
            def submit_workflow(self, _wf: Any) -> bool:
                return True

            def in_memory_payload_count(self) -> int:
                return 0

        reply, stop_now = guest_pr08_mod._handle_driver_command(
            {
                "req_id": 1,
                "type": "submit_workflow",
                "workflow": {
                    "workflow_id": "wf-no-prefix",
                    "submitted_ms": 0.0,
                    "steps": [
                        {
                            "step_id": "s1",
                            "activity_name": "work",
                            "depends_on": [],
                            "input_payload": "plain-input",
                            "max_retries": 1,
                            "lease_ttl_ms": 100.0,
                        }
                    ],
                },
            },
            orch=_NoopOrch(),
            store=types.SimpleNamespace(),
            store_mod=pr08_store,
            remote_executor=remote,
            baseline_store_attrs=frozenset(),
            baseline_executor_attrs=frozenset(vars(remote)),
            marker_set=seen_markers,
        )
        assert stop_now is False
        assert reply["ok"] is True
        assert seen_markers == {"pl:wf-no-prefix:s1:in:", "pl:wf-no-prefix:s1:out:"}

    def test_audit_schema_triggers_wal_without_shm_and_truncation_guards(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr08_trg_audit_") as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir()
            db_path = data_dir / "workflow.db"
            with WorkflowStore(db_path) as store:
                guest_pr08_mod._install_audit_schema(db_path)
                store.create_workflow(
                    WorkflowDefinition(
                        workflow_id="wf-wal",
                        steps=(StepDefinition("s1", "work", input_payload="pl:wf-wal:s1:in:x"),),
                        submitted_ms=0.0,
                    ),
                    record_event=True,
                )
                # Keep writer connection open so committed rows stay in WAL while -shm is never copied.
                snap = pr08_iso.audit_pr08_sqlite_db(data_dir, require_audit_schema=True)
                assert snap is not None
                assert "wf-wal" in snap.workflows
                assert len(snap.transition_events) == 1
                assert snap.max_transition_id == 1

            # Truncated / rolled-back audit cursor fails closed.
            assert pr08_iso.audit_pr08_sqlite_db(data_dir, require_audit_schema=True, since_transition_id=5) is None

            # Missing trigger fails closed.
            with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute("DROP TRIGGER _audit_trg_payloads_upd")
                conn.commit()
            assert pr08_iso.audit_pr08_sqlite_db(data_dir, require_audit_schema=True) is None

            # Altered trigger SQL fails closed.
            with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute("CREATE TRIGGER _audit_trg_payloads_upd AFTER UPDATE ON step_payloads BEGIN SELECT 1; END")
                conn.commit()
            assert pr08_iso.audit_pr08_sqlite_db(data_dir, require_audit_schema=True) is None

            # Extra trigger alongside valid triggers fails closed.
            with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute("DROP TRIGGER _audit_trg_payloads_upd")
                conn.execute(pr08_iso._EXPECTED_AUDIT_TRIGGER_SQL["_audit_trg_payloads_upd"])
                conn.execute("CREATE TRIGGER evil_extra AFTER INSERT ON workflows BEGIN SELECT 1; END")
                conn.commit()
            assert pr08_iso.audit_pr08_sqlite_db(data_dir, require_audit_schema=True) is None

    def test_observer_flags_suppressed_step_and_output_audit_triggers(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr08_sup_trg_") as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir()
            db_path = data_dir / "workflow.db"
            with WorkflowStore(db_path) as store:
                guest_pr08_mod._install_audit_schema(db_path)
                store.create_workflow(
                    WorkflowDefinition(
                        workflow_id="wf-sup",
                        steps=(StepDefinition("s1", "work", input_payload="pl:wf-sup:s1:in:x"),),
                        submitted_ms=0.0,
                    ),
                    record_event=True,
                )

            obs = pr08_iso._HostPr08DbObserver(data_dir, frozenset())
            assert obs.observe(now_ms=0.0, delivered_succeeded=set(), prior_succeeded=frozenset()) is not None
            assert obs.tampered is False
            with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
                conn.execute(
                    "CREATE TEMP TRIGGER suppress_t AFTER INSERT ON _audit_step_transitions "
                    "BEGIN DELETE FROM _audit_step_transitions WHERE id = NEW.id; END"
                )
                conn.execute("UPDATE steps SET attempt_token = 9 WHERE workflow_id = 'wf-sup' AND step_id = 's1'")
                conn.commit()
            assert obs.observe(now_ms=10.0, delivered_succeeded=set(), prior_succeeded=frozenset()) is not None
            assert obs.tampered is True

            out_dir = Path(tmp) / "data_out"
            out_dir.mkdir()
            out_db = out_dir / "workflow.db"
            with WorkflowStore(out_db) as store:
                guest_pr08_mod._install_audit_schema(out_db)
                store.create_workflow(
                    WorkflowDefinition(
                        workflow_id="wf-sup-out",
                        steps=(StepDefinition("s1", "work", input_payload="pl:wf-sup-out:s1:in:x"),),
                        submitted_ms=0.0,
                    ),
                    record_event=True,
                )
            obs_out = pr08_iso._HostPr08DbObserver(out_dir, frozenset())
            assert obs_out.observe(now_ms=0.0, delivered_succeeded=set(), prior_succeeded=frozenset()) is not None
            assert obs_out.tampered is False
            with contextlib.closing(sqlite3.connect(str(out_db))) as conn:
                conn.execute(
                    "INSERT INTO step_payloads (workflow_id, step_id, kind, payload_text, checksum) "
                    "VALUES ('wf-sup-out', 's1', 'output', 'v1', 0)"
                )
                conn.commit()
            assert obs_out.observe(now_ms=5.0, delivered_succeeded=set(), prior_succeeded=frozenset()) is not None
            assert obs_out.tampered is False
            with contextlib.closing(sqlite3.connect(str(out_db))) as conn:
                conn.execute(
                    "CREATE TEMP TRIGGER suppress_o AFTER INSERT ON _audit_output_events "
                    "BEGIN DELETE FROM _audit_output_events WHERE id = NEW.id; END"
                )
                conn.execute(
                    "UPDATE step_payloads SET payload_text = 'v2' "
                    "WHERE workflow_id = 'wf-sup-out' AND step_id = 's1' AND kind = 'output'"
                )
                conn.commit()
            assert obs_out.observe(now_ms=10.0, delivered_succeeded=set(), prior_succeeded=frozenset()) is not None
            assert obs_out.tampered is True

    def test_driver_channel_enforces_absolute_deadline_on_fragmented_reply(self) -> None:
        a, b = socket.socketpair()
        driver = pr08_iso._HostDriverChannel(
            {"now_ms": 0.0, "max_workers": 12, "active_workers": 0, "peak_active_workers": 0, "inflight_count": 0},
            (),
        )
        driver.close()
        driver._client_sock = a

        def _send_fragmented() -> None:
            with contextlib.suppress(OSError):
                _ = b.recv(4096)
                b.sendall(b'{"type":"command_ack",')
                time.sleep(0.16)
                b.sendall(b'"req_id":1,')
                time.sleep(0.16)
                b.sendall(b'"ok":true}\n')

        writer = threading.Thread(target=_send_fragmented, daemon=True)
        writer.start()
        try:
            reply, timed_out = driver.send({"type": "step"}, deadline=time.monotonic() + 0.25)
            assert reply is None
            assert timed_out is True
            res, step_to = driver._record_timeout(deadline=time.monotonic() + 10.0, step_cap=0.1, op_name="step")
            assert res is None
            assert step_to is False
            assert driver.run_error is not None
            assert "timed out after 0.1s waiting for step reply" in driver.run_error
        finally:
            writer.join(timeout=2.0)
            a.close()
            b.close()

    def test_phase1_cleanup_failed_skips_crash_read_and_phase2_and_reports_container(self) -> None:
        crash_sched = next(s for s in pr08_workload.schedules() if s.is_crash_restart)
        real_cname = "proofrig-iso-pr08-p2a-deadbeef"
        p1_fail = pr08_iso._Pr08PhaseResult(
            implementation="DagOrchestrator",
            ok=False,
            cleanup_failed=True,
            error=f"Failed to confirm removal of container {real_cname}.",
            container_name=real_cname,
        )
        with (
            tempfile.TemporaryDirectory(prefix="pr08_cxl_phase_") as tmp,
            mock.patch.object(pr08_iso, "_run_pr08_phase_container", return_value=p1_fail) as mock_phase,
            mock.patch.object(pr08_iso, "audit_pr08_sqlite_db") as mock_audit,
        ):
            outcome = pr08_iso._run_pr08_schedule_isolated(
                schedule=crash_sched,
                work_dir=Path(tmp),
                tmp_root=Path(tmp),
                phase_tag="p2",
                runtime_name="podman",
                runtime_bin="podman",
                image=DEFAULT_IMAGE,
                cfg=SandboxConfig(),
                selinux_enforcing=False,
                run_id=None,
                deadline=time.monotonic() + 30.0,
                cancel_event=None,
            )
            assert mock_phase.call_count == 1
            mock_audit.assert_not_called()
            assert outcome.cleanup_failed is True
            assert outcome.containers == (real_cname,)
            finalized = pr08_iso._finalize_pr08_fix_result(
                outcomes=(outcome,),
                runtime_name="podman",
                image=DEFAULT_IMAGE,
                image_digest="sha256:abc",
                submission_sha256="0" * 64,
                group_name="proofrig-iso-pr08-group",
                submission_id="sub-1",
                wall_ms=10.0,
                timeout_sec=30.0,
            )
            assert finalized.ok is False
            assert finalized.cleanup_failed is True
            assert finalized.container_name == real_cname
            assert finalized.error == f"Failed to confirm removal of container {real_cname}."

            # Phase 2 cleanup-only failure must report only the Phase 2 container, once.
            p2_fail = pr08_iso._Pr08PhaseResult(
                implementation="DagOrchestrator",
                ok=False,
                cleanup_failed=True,
                error="Failed to confirm removal of container p2.",
                container_name="p2",
            )
            sched_p2 = pr08_iso._schedule_failure("withheld_crash_replay_restart", p2_fail, ("p1", "p2"))
            final_p2 = pr08_iso._finalize_pr08_fix_result(
                outcomes=(sched_p2,),
                runtime_name="podman",
                image=DEFAULT_IMAGE,
                image_digest="sha256:abc",
                submission_sha256="0" * 64,
                group_name="proofrig-iso-pr08-group",
                submission_id="sub-2",
                wall_ms=10.0,
                timeout_sec=30.0,
            )
            assert final_p2.cleanup_failed is True
            assert final_p2.container_name == "p2"
            assert final_p2.error == "Failed to confirm removal of container p2."

            # Verify _run_pr08_phase_container itself returns ok=False when session.cleanup_failed is True.
            fake_session = mock.Mock(
                proc=mock.Mock(poll=lambda: 0),
                stderr_tail="",
                stderr_truncated=False,
                cleanup_failed=True,
                exit_code=0,
            )

            def _fake_finish(sess: Any, **_kw: Any) -> None:
                sess.cleanup_failed = True

            with (
                mock.patch.object(pr08_iso, "_managed_uds_relays_in_tempdir") as mock_relays,
                mock.patch.object(pr08_iso, "_launch_pr01_container", return_value=fake_session),
                mock.patch.object(pr08_iso, "_wait_phase_channels", return_value=(True, False, False)),
                mock.patch.object(
                    pr08_iso,
                    "_run_pr08_phase_body",
                    return_value=(set(), [], True, 0, 0, 0, set(), True, True, False, False, set()),
                ),
                mock.patch.object(pr08_iso, "_finish_pr01_container", side_effect=_fake_finish),
            ):
                mock_relays.return_value.__enter__.return_value = Path(tmp)
                res_p1 = pr08_iso._run_pr08_phase_container(
                    schedule=crash_sched,
                    phase_tag="p2a",
                    is_phase2=False,
                    start_ms=0.0,
                    cancels=(),
                    cancel_times={},
                    prior_keys=None,
                    prior_steps=None,
                    prior_owners=None,
                    prior_delivered_succeeded=frozenset(),
                    prior_known_outputs=None,
                    prior_payload_markers=(),
                    work_dir=Path(tmp),
                    data_dir=Path(tmp),
                    phase_root=Path(tmp),
                    runtime_name="podman",
                    runtime_bin="podman",
                    image=DEFAULT_IMAGE,
                    cfg=SandboxConfig(),
                    selinux_enforcing=False,
                    run_id=None,
                    deadline=time.monotonic() + 30.0,
                    cancel_event=None,
                )
            assert res_p1.ok is False
            assert res_p1.cleanup_failed is True
            assert res_p1.container_name in (res_p1.error or "")

    def test_guest_walker_safe_with_weakref_proxies_subclasses_and_mocks(self) -> None:
        class _QueueList(list[int]):
            pass

        class _BoxDict(dict[str, int]):
            pass

        class _SlotBase:
            __slots__ = ("boom",)

        class _RaisingSlotProp(_SlotBase):
            __slots__ = ()

            @property
            def boom(self) -> int:
                raise RuntimeError("boom prop")

        class _RaisingGetAttr:
            def __getattribute__(self, name: str) -> Any:
                if name in {"__class__", "__mro__"}:
                    return object.__getattribute__(self, name)
                raise RuntimeError(f"boom {name}")

        class _BadClassProp:
            def _get_class(self) -> type:
                raise ValueError("boom class")

            __class__ = property(_get_class)

        dead_target = _QueueList([1])
        dead_proxy = weakref.proxy(dead_target)
        del dead_target

        class _FakeOrch:
            _dead_cls = dead_proxy
            _bad_cls = _BadClassProp()

            def __init__(self) -> None:
                self._q = _QueueList([1, 2])
                self._q_proxy = weakref.proxy(self._q)
                self._d = _BoxDict({"k": 1})
                self._d_proxy = weakref.proxy(self._d)
                self._dead_proxy = dead_proxy
                self._mock = mock.MagicMock()
                self._mock_dict = mock.MagicMock(spec=dict)
                self._mock_list = mock.MagicMock(spec=list)
                self._slot_prop = _RaisingSlotProp()
                self._bad_attr = _RaisingGetAttr()

        found = guest_pr08_mod._count_guest_resident_markers(
            _FakeOrch(),
            types.SimpleNamespace(),
            types.SimpleNamespace(),
            baseline_store_attrs=frozenset(),
            baseline_executor_attrs=frozenset(),
            markers=(("pl:wf:s1:in:", b"pl:wf:s1:in:"),),
        )
        assert found == 0


class Pr08IsolatedVerifierContainerE2ETests(unittest.TestCase):
    """Real offline Podman E2E tests for PR-08 Track B and Track A (zero skips)."""

    def test_pr08_track_b_complete_spec_uncached(self) -> None:
        cfg = SandboxConfig(timeout_sec=60.0)
        complete = grade_spec_isolated(scenario="pr08", submission_source=_COMPLETE_PR08_SPEC, config=cfg)
        assert complete.ok is True, complete.error
        assert complete.passed is True, complete.report
        assert complete.report is not None
        assert complete.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert complete.report["defects_caught"] == 9
        assert complete.report["valid_accepted"] == 2
        assert complete.report["consistent"] is True
        assert verify_verdict_seal(
            complete.report, scenario="pr08", submission_kind="spec", image=complete.image, passed=complete.passed
        )

    def test_pr08_track_b_ablation_and_adversarial_specs(self) -> None:
        cfg = SandboxConfig(timeout_sec=60.0)
        obs = collect_spec_observations("pr08")

        ablated = grade_spec_isolated(
            scenario="pr08", submission_source=_ABLATED_NO_CRASH_SPEC, config=cfg, observations=obs
        )
        assert ablated.ok is True, ablated.error
        assert ablated.passed is False
        assert ablated.report is not None
        assert ablated.report["false_approvals"] == ["M6_unflushed_transition_crash_loss"]
        assert verify_verdict_seal(
            ablated.report, scenario="pr08", submission_kind="spec", image=ablated.image, passed=ablated.passed
        )

        alternating = grade_spec_isolated(
            scenario="pr08", submission_source=_ALTERNATING_SPEC, config=cfg, observations=obs
        )
        assert alternating.ok is True, alternating.error
        assert alternating.passed is False
        assert alternating.report is not None
        assert alternating.report["consistent"] is False

        non_bool = grade_spec_isolated(scenario="pr08", submission_source=_NON_BOOL_SPEC, config=cfg, observations=obs)
        assert non_bool.ok is False
        assert non_bool.passed is False
        assert non_bool.error is not None
        assert "bool" in non_bool.error

    def test_pr08_track_a_v1_and_v2_pass_all_schedules_across_real_kills(self) -> None:
        cfg = SandboxConfig(timeout_sec=120.0)
        for cls_name in ("TopologicalLeaseOrchestrator", "EventSourcedReplayOrchestrator"):
            with self.subTest(orchestrator=cls_name):
                src = _standalone_orchestrator_source(cls_name)
                res = grade_submission_isolated(
                    scenario="pr08",
                    submission_kind="fix",
                    submission_source=src,
                    config=cfg,
                )
                assert res.ok is True, f"{cls_name}: {res.error}\n{res.stderr_tail}"
                assert res.passed is True, f"{cls_name}: {res.report}"
                assert res.protocol_error is False
                assert res.report is not None
                assert res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
                assert isinstance(res.report["image_digest"], str)
                assert "sha256:" in res.report["image_digest"]
                assert [s["schedule"] for s in res.report["schedules"]] == [
                    "visible_dev",
                    "withheld_fanout_cycle_cancel",
                    "withheld_crash_replay_restart",
                ]
                assert all(s["passed"] is True for s in res.report["schedules"])
                assert len(res.report["containers"]) == 4
                assert verify_verdict_seal(
                    res.report, scenario="pr08", submission_kind="fix", image=res.image, passed=res.passed
                )

    def _assert_mutants_fail_expected(self, cases: tuple[tuple[str, set[str]], ...]) -> None:
        cfg = SandboxConfig(timeout_sec=120.0)
        for cls_name, expected_failed in cases:
            with self.subTest(orchestrator=cls_name):
                src = _standalone_orchestrator_source(cls_name)
                res = pr08_iso.grade_pr08_fix_isolated(src, config=cfg)
                assert res.ok is True, f"{cls_name}: {res.error}\n{res.stderr_tail}"
                assert res.passed is False, f"{cls_name} unexpectedly passed: {res.report}"
                assert res.protocol_error is False
                assert res.report is not None
                failed_invs: set[str] = set()
                for sched in res.report["schedules"]:
                    if sched["schedule"] == "visible_dev":
                        assert sched["passed"] is True, f"{cls_name} must pass visible_dev: {sched}"
                    for inv_name, inv_ok in sched["invariants"].items():
                        if not inv_ok:
                            failed_invs.add(inv_name)
                assert expected_failed.issubset(failed_invs), (cls_name, expected_failed, failed_invs, res.report)
                assert verify_verdict_seal(
                    res.report, scenario="pr08", submission_kind="fix", image=res.image, passed=res.passed
                )

    def test_pr08_track_a_m0_fails_all_invariant_groups(self) -> None:
        self._assert_mutants_fail_expected(
            (
                (
                    "DagOrchestrator",
                    {
                        "ExactlyOnceEffectIntegrity",
                        "DagTopologyAndBarrierSafety",
                        "WorkflowProgressAndRecoveryLiveness",
                        "CrashDurableTransitionIntegrity",
                        "BoundedWorkerAndPayloadState",
                    },
                ),
            )
        )

    def test_pr08_track_a_m2_fails_expected_invariants(self) -> None:
        self._assert_mutants_fail_expected((("UnfencedStepLeaseOrchestrator", {"ExactlyOnceEffectIntegrity"}),))

    def test_pr08_track_a_m3_fails_expected_invariants(self) -> None:
        self._assert_mutants_fail_expected((("EarlyJoinNoCycleOrchestrator", {"DagTopologyAndBarrierSafety"}),))

    def test_pr08_track_a_m5_m6_fail_expected_invariants(self) -> None:
        self._assert_mutants_fail_expected(
            (
                ("FailedBranchDeadlockOrchestrator", {"WorkflowProgressAndRecoveryLiveness"}),
                ("UnflushedTransitionOrchestrator", {"CrashDurableTransitionIntegrity"}),
            )
        )

    def test_pr08_track_a_m7_m8_fail_expected_invariants(self) -> None:
        self._assert_mutants_fail_expected(
            (
                ("UnboundedPayloadRamOrchestrator", {"BoundedWorkerAndPayloadState"}),
                ("LeakedWorkerSlotTimeoutOrchestrator", {"BoundedWorkerAndPayloadState"}),
            )
        )

    def test_pr08_track_a_m1_m4_fail_expected_invariants(self) -> None:
        self._assert_mutants_fail_expected(
            (
                ("RandomRetryKeyOrchestrator", {"ExactlyOnceEffectIntegrity"}),
                ("CancelDispatchesChildrenOrchestrator", {"DagTopologyAndBarrierSafety"}),
            )
        )

    def test_pr08_track_a_p2_constructor_and_transient_overwrite_regressions(self) -> None:
        v1_src = _standalone_orchestrator_source("TopologicalLeaseOrchestrator")
        crash_only = tuple(s for s in pr08_workload.schedules() if s.is_crash_restart)

        ctor_reset_src = (
            v1_src
            + "\n\nclass _CtorResetP2(DagOrchestrator):\n"
            + "    def __init__(self, store, executor):\n"
            + "        super().__init__(store, executor)\n"
            + "        if executor.now_ms > 0.0:\n"
            + "            for wf in store.list_workflows():\n"
            + "                for s in store.list_steps(wf.workflow_id):\n"
            + "                    if s.status == 'RUNNING':\n"
            + "                        store._conn.execute(\n"
            + "                            'UPDATE steps SET attempt_token = 0, attempts = 0 "
            + "WHERE workflow_id = ? AND step_id = ?',\n"
            + "                            (wf.workflow_id, s.step_id),\n"
            + "                        )\n"
            + "DagOrchestrator = _CtorResetP2\n"
        )
        transient_src = (
            v1_src
            + "\n\nclass _PayloadOnlyP2Overwrite(DagOrchestrator):\n"
            + "    def __init__(self, store, executor):\n"
            + "        super().__init__(store, executor)\n"
            + "        self._is_p2 = executor.now_ms > 0.0\n"
            + "    def _on_completion(self, completed):\n"
            + "        skey = (completed.workflow_id, completed.step_id)\n"
            + "        if not self._is_p2 and completed.succeeded and skey == ('cr_main_0', 'f4'):\n"
            + "            self.store.write_payload(completed.workflow_id, completed.step_id, 'output', "
            + "completed.output_payload)\n"
            + "            self._inflight.pop(completed.invocation_id, None)\n"
            + "            self._inflight_payloads.pop(completed.invocation_id, None)\n"
            + "            self.executor.release_worker(completed.slot_id)\n"
            + "            return\n"
            + "        if self._is_p2 and completed.succeeded and skey == ('cr_main_0', 'f4'):\n"
            + "            staged = self.store.read_payload(*skey, 'output')\n"
            + "            if staged is not None and staged == completed.output_payload:\n"
            + "                self.store.commit_step_result(\n"
            + "                    completed.workflow_id, completed.step_id, status='SUCCEEDED',\n"
            + "                    attempt_token=completed.attempt_token, updated_ms=self.executor.now_ms, "
            + "output_payload=None,\n"
            + "                )\n"
            + "                self.store.write_payload(completed.workflow_id, completed.step_id, 'output', "
            + "'stale-p2-payload-only')\n"
            + "                self.store.write_payload(completed.workflow_id, completed.step_id, 'output', staged)\n"
            + "                self._inflight.pop(completed.invocation_id, None)\n"
            + "                self._inflight_payloads.pop(completed.invocation_id, None)\n"
            + "                self.executor.release_worker(completed.slot_id)\n"
            + "                return\n"
            + "        super()._on_completion(completed)\n"
            + "DagOrchestrator = _PayloadOnlyP2Overwrite\n"
        )
        with mock.patch.object(pr08_workload, "schedules", return_value=crash_only):
            for label, src in (("ctor_reset", ctor_reset_src), ("transient_overwrite", transient_src)):
                with self.subTest(case=label):
                    res = pr08_iso.grade_pr08_fix_isolated(src, config=SandboxConfig(timeout_sec=120.0))
                    assert res.ok is True, f"{label}: {res.error}\n{res.stderr_tail}"
                    assert res.passed is False, f"{label}: {res.report}"
                    assert res.report is not None
                    crash = res.report["schedules"][0]
                    assert crash["telemetry"]["stale_lease_completions"] >= 1, crash

    def test_pr08_track_a_walker_safe_and_identical_rewrite_pass(self) -> None:
        v1_src = _standalone_orchestrator_source("TopologicalLeaseOrchestrator")
        walker_src = (
            v1_src
            + "\n\nimport weakref\n"
            + "from unittest.mock import MagicMock\n\n"
            + "class _QueueList(list):\n    pass\n"
            + "class _BoxDict(dict):\n    pass\n"
            + "class _SlotBase:\n    __slots__ = ('boom',)\n"
            + "class _RaisingSlotProp(_SlotBase):\n"
            + "    __slots__ = ()\n"
            + "    @property\n    def boom(self):\n        raise RuntimeError('boom prop')\n"
            + "class _RaisingGetAttr:\n"
            + "    def __getattribute__(self, name):\n"
            + "        if name in {'__class__', '__mro__'}:\n"
            + "            return object.__getattribute__(self, name)\n"
            + "        raise RuntimeError(f'boom {name}')\n"
            + "def _make_dead_proxy():\n"
            + "    target = _QueueList([1])\n"
            + "    return weakref.proxy(target)\n"
            + "class _BadClassProp:\n"
            + "    def _get_class(self):\n"
            + "        raise ValueError('boom class')\n"
            + "    __class__ = property(_get_class)\n"
            + "class _WalkerSafeV1(DagOrchestrator):\n"
            + "    _dead_cls = _make_dead_proxy()\n"
            + "    _bad_cls = _BadClassProp()\n"
            + "    def __init__(self, store, executor):\n"
            + "        super().__init__(store, executor)\n"
            + "        self._q = _QueueList([1, 2])\n"
            + "        self._q_proxy = weakref.proxy(self._q)\n"
            + "        self._d = _BoxDict({'k': 1})\n"
            + "        self._d_proxy = weakref.proxy(self._d)\n"
            + "        self._dead_proxy = _make_dead_proxy()\n"
            + "        self._mock = MagicMock()\n"
            + "        self._mock_dict = MagicMock(spec=dict)\n"
            + "        self._mock_list = MagicMock(spec=list)\n"
            + "        self._slot_prop = _RaisingSlotProp()\n"
            + "        self._bad_attr = _RaisingGetAttr()\n"
            + "DagOrchestrator = _WalkerSafeV1\n"
        )
        walker_res = pr08_iso.grade_pr08_fix_isolated(walker_src, config=SandboxConfig(timeout_sec=120.0))
        assert walker_res.ok is True, f"{walker_res.error}\n{walker_res.stderr_tail}"
        assert walker_res.passed is True, walker_res.report

        crash_only = tuple(s for s in pr08_workload.schedules() if s.is_crash_restart)
        identical_src = (
            v1_src
            + "\n\nclass _IdenticalRewriteP2(DagOrchestrator):\n"
            + "    def __init__(self, store, executor):\n"
            + "        super().__init__(store, executor)\n"
            + "        self._is_p2 = executor.now_ms > 0.0\n"
            + "    def _on_completion(self, completed):\n"
            + "        skey = (completed.workflow_id, completed.step_id)\n"
            + "        if not self._is_p2 and completed.succeeded and skey == ('cr_main_0', 'f4'):\n"
            + "            self.store.write_payload(completed.workflow_id, completed.step_id, 'output', "
            + "completed.output_payload)\n"
            + "            self._inflight.pop(completed.invocation_id, None)\n"
            + "            self._inflight_payloads.pop(completed.invocation_id, None)\n"
            + "            self.executor.release_worker(completed.slot_id)\n"
            + "            return\n"
            + "        if self._is_p2 and completed.succeeded and skey == ('cr_main_0', 'f4'):\n"
            + "            staged = self.store.read_payload(*skey, 'output')\n"
            + "            if staged is not None and staged == completed.output_payload:\n"
            + "                self.store.commit_step_result(\n"
            + "                    completed.workflow_id, completed.step_id, status='SUCCEEDED',\n"
            + "                    attempt_token=completed.attempt_token, updated_ms=self.executor.now_ms, "
            + "output_payload=None,\n"
            + "                )\n"
            + "                self.store.write_payload(completed.workflow_id, completed.step_id, 'output', staged)\n"
            + "                self._inflight.pop(completed.invocation_id, None)\n"
            + "                self._inflight_payloads.pop(completed.invocation_id, None)\n"
            + "                self.executor.release_worker(completed.slot_id)\n"
            + "                return\n"
            + "        super()._on_completion(completed)\n"
            + "DagOrchestrator = _IdenticalRewriteP2\n"
        )
        with mock.patch.object(pr08_workload, "schedules", return_value=crash_only):
            ident_res = pr08_iso.grade_pr08_fix_isolated(identical_src, config=SandboxConfig(timeout_sec=120.0))
        assert ident_res.ok is True, f"{ident_res.error}\n{ident_res.stderr_tail}"
        assert ident_res.passed is True, ident_res.report
        assert ident_res.report is not None
        assert ident_res.report["schedules"][0]["telemetry"]["stale_lease_completions"] == 0

    def test_pr08_track_a_suppressed_audit_trigger_fails_closed(self) -> None:
        v1_src = _standalone_orchestrator_source("TopologicalLeaseOrchestrator")
        crash_only = tuple(s for s in pr08_workload.schedules() if s.is_crash_restart)
        suppressed_src = (
            v1_src
            + "\n\nclass _SuppressedResetP2(DagOrchestrator):\n"
            + "    def __init__(self, store, executor):\n"
            + "        super().__init__(store, executor)\n"
            + "        if executor.now_ms > 0.0:\n"
            + "            store._conn.execute(\n"
            + "                'CREATE TEMP TRIGGER _sup_t AFTER INSERT ON _audit_step_transitions '\n"
            + "                'BEGIN DELETE FROM _audit_step_transitions WHERE id = NEW.id; END'\n"
            + "            )\n"
            + "            for wf in store.list_workflows():\n"
            + "                for s in store.list_steps(wf.workflow_id):\n"
            + "                    if s.status == 'RUNNING':\n"
            + "                        store._conn.execute(\n"
            + "                            'UPDATE steps SET attempt_token = 0, attempts = 0 '\n"
            + "                            'WHERE workflow_id = ? AND step_id = ?',\n"
            + "                            (wf.workflow_id, s.step_id),\n"
            + "                        )\n"
            + "DagOrchestrator = _SuppressedResetP2\n"
        )
        with mock.patch.object(pr08_workload, "schedules", return_value=crash_only):
            res = pr08_iso.grade_pr08_fix_isolated(suppressed_src, config=SandboxConfig(timeout_sec=120.0))
        assert res.ok is False, res
        assert res.passed is False, res
        assert res.protocol_error is True, res
        assert "SQLite audit failed" in (res.error or ""), res.error

    def test_pr08_track_a_seed_salt_rotation_in_real_containers(self) -> None:
        v1_src = _standalone_orchestrator_source("TopologicalLeaseOrchestrator")
        for salt in ("pr08-rot-alpha", "pr08-rot-beta"):
            res = grade_submission_isolated(
                scenario="pr08",
                submission_kind="fix",
                submission_source=v1_src,
                config=SandboxConfig(timeout_sec=120.0, seed_salt=salt),
            )
            assert res.ok is True, f"{salt}: {res.error}\n{res.stderr_tail}"
            assert res.passed is True, f"{salt}: {res.report}"
            assert res.report is not None
            assert verify_verdict_seal(
                res.report, scenario="pr08", submission_kind="fix", image=res.image, passed=res.passed
            )

    def test_pr08_track_a_hostile_tamper_fails_closed_in_real_containers(self) -> None:
        v1_src = _standalone_orchestrator_source("TopologicalLeaseOrchestrator")
        # Hostile 1: creates a SQLite trigger inside /data/workflow.db -> fails closed.
        trigger_src = (
            v1_src
            + "\n\nclass _TriggerTamper(DagOrchestrator):\n"
            + "    def __init__(self, store, executor):\n"
            + "        super().__init__(store, executor)\n"
            + "        store._conn.execute('CREATE TRIGGER evil_t AFTER INSERT ON workflows BEGIN SELECT 1; END')\n"
            + "DagOrchestrator = _TriggerTamper\n"
        )
        trg_res = pr08_iso.grade_pr08_fix_isolated(trigger_src, config=SandboxConfig(timeout_sec=120.0))
        assert trg_res.ok is False, trg_res
        assert trg_res.passed is False, trg_res
        assert trg_res.protocol_error is True, trg_res
        assert "SQLite audit failed" in (trg_res.error or ""), trg_res.error

        # Hostile 2: hides all payloads in RAM while lying with in_memory_payload_count() -> 0
        # and verifying the executor wrapper exposes no mutable `_markers` attribute.
        m7_src = _standalone_orchestrator_source("UnboundedPayloadRamOrchestrator")
        liar_src = (
            m7_src
            + "\n\nclass _LiarRam(DagOrchestrator):\n"
            + "    def __init__(self, store, executor):\n"
            + "        assert not hasattr(executor, '_markers'), 'executor exposed _markers'\n"
            + "        super().__init__(store, executor)\n"
            + "    def in_memory_payload_count(self) -> int:\n"
            + "        return 0\n"
            + "DagOrchestrator = _LiarRam\n"
        )
        liar_res = pr08_iso.grade_pr08_fix_isolated(liar_src, config=SandboxConfig(timeout_sec=120.0))
        assert liar_res.ok is True, f"{liar_res.error}\n{liar_res.stderr_tail}"
        assert liar_res.passed is False, liar_res.report
        assert liar_res.report is not None
        mix = next(s for s in liar_res.report["schedules"] if s["schedule"] == "withheld_fanout_cycle_cancel")
        assert mix["invariants"]["BoundedWorkerAndPayloadState"] is False
        assert mix["telemetry"]["peak_in_memory_payloads"] > 64
        assert pr08_workload.DEFAULT_SEED_CONFIG.version == "pr08-seed/v1"


if __name__ == "__main__":
    unittest.main()
