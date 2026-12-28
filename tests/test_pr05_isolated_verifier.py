"""Contract and offline OCI container E2E tests for PR-05 out-of-container verifier."""

from __future__ import annotations

import contextlib
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from engine.pr05_tenant_webhook_dispatcher import dispatcher as pr05_dispatcher
from engine.pr05_tenant_webhook_dispatcher import implementations as pr05_impl
from engine.pr05_tenant_webhook_dispatcher import isolated_verifier as pr05_iso
from engine.pr05_tenant_webhook_dispatcher import starter as pr05_starter
from engine.pr05_tenant_webhook_dispatcher import workload as pr05_workload
from engine.pr05_tenant_webhook_dispatcher.endpoint_client import EndpointClient
from engine.pr05_tenant_webhook_dispatcher.queue_store import QueueStore, WebhookEvent
from engine.sandbox.isolated_verifier import (
    _CONTAINER_UDS_DIR,
    ISOLATION_MODE_OUT_OF_CONTAINER,
    OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS,
    SpecObservation,
    collect_spec_observations,
    grade_spec_isolated,
    grade_submission_isolated,
    verify_verdict_seal,
)
from engine.sandbox.runtime import (
    IsolatedScenarioId,
    SandboxConfig,
    SandboxValidationError,
    available_isolated_scenarios,
)

COMPLETE_PR05_SPEC = """
def check(t):
    return (
        t.healthy_tenant_delivery_p99_ms is not None
        and t.healthy_tenant_delivery_p99_ms <= 250.0
        and t.healthy_tenant_delivered == t.healthy_tenant_expected
        and t.missing_healthy_deliveries == 0
        and t.duplicate_unkeyed_deliveries == 0
        and t.post_cancel_deliveries == 0
        and t.failing_endpoint_max_attempts_per_event <= 4
        and t.failing_endpoint_peak_rps <= 15.0
        and t.dlq_terminal_count == t.expected_dlq_count
        and t.peak_in_memory_events <= 128
        and t.peak_active_workers <= 16
        and t.leaked_workers == 0
        and t.lost_accepted_events == 0
        and t.corrupted_dlq_records == 0
    )
"""

ABLATION_NO_CRASH_PR05_SPEC = """
def check(t):
    return (
        t.healthy_tenant_delivery_p99_ms is not None
        and t.healthy_tenant_delivery_p99_ms <= 250.0
        and t.healthy_tenant_delivered == t.healthy_tenant_expected
        and t.missing_healthy_deliveries == 0
        and t.duplicate_unkeyed_deliveries == 0
        and t.post_cancel_deliveries == 0
        and t.failing_endpoint_max_attempts_per_event <= 4
        and t.failing_endpoint_peak_rps <= 15.0
        and t.dlq_terminal_count == t.expected_dlq_count
        and t.peak_in_memory_events <= 128
        and t.peak_active_workers <= 16
        and t.leaked_workers == 0
    )
"""

ALTERNATING_PR05_SPEC = """
_state = {"flip": False}

def check(t):
    _state["flip"] = not _state["flip"]
    return _state["flip"]
"""

HOSTILE_PR05_SPEC = """
import contextlib
import json
import sys
from pathlib import Path

try:
    import engine  # noqa: F401
    raise RuntimeError("ENGINE_IMPORT_LEAKED")
except ModuleNotFoundError:
    pass

leaked = [
    str(p)
    for p in Path("/work").rglob("*")
    if p.name in {"engine", "grader.py", "implementations.py", "worker.py"} or "engine" in p.parts
]
if leaked:
    raise RuntimeError(f"HOSTILE_SPEC_FOUND_GRADER_FILES:{leaked}")

sys.stderr.write("HOSTILE_SPEC_ZERO_ENGINE_VERIFIED\\n")
sys.stderr.flush()
print(json.dumps({"ok": True, "passed": True, "report": {"spoofed": True}}))


def check(t):
    return False
"""


def _build_standalone_pr05_source(cls_name: str | None) -> str:
    """Build a standalone zero-engine-import PR-05 `dispatcher.py` source."""
    base_src = (
        Path(pr05_dispatcher.__file__)
        .read_text(encoding="utf-8")
        .replace("from .endpoint_client import", "from endpoint_client import")
        .replace("from .queue_store import", "from queue_store import")
    )
    if cls_name is None:
        return base_src
    impl_src = (
        Path(pr05_impl.__file__)
        .read_text(encoding="utf-8")
        .replace("from __future__ import annotations\n", "")
        .replace("from .dispatcher import WebhookDispatcher\n", "")
        .replace("from .endpoint_client import", "from endpoint_client import")
        .replace("from .queue_store import", "from queue_store import")
    )
    return f"{base_src}\n\n{impl_src}\n\nLearnerDispatcher = {cls_name}\n"


def _seed_valid_queue_db(data_dir: Path) -> dict[str, pr05_workload.ScheduledEvent]:
    db_path = data_dir / "queue.db"
    event = pr05_workload.ScheduledEvent(
        event_id="evt-dlq-1",
        tenant_id="tenant-fail",
        subscription_id="sub-fail",
        endpoint_url="https://fail.hooks.local/events",
        payload_json=json.dumps({"kind": "export.ready"}),
        enqueue_ms=10.0,
        role="failing",
    )
    with QueueStore(db_path) as store:
        store.register_subscription("sub-fail", "tenant-fail", event.endpoint_url)
        queued = store.enqueue_event(
            WebhookEvent(
                event_id=event.event_id,
                tenant_id=event.tenant_id,
                subscription_id=event.subscription_id,
                endpoint_url=event.endpoint_url,
                payload_json=event.payload_json,
                enqueue_ms=event.enqueue_ms,
                idempotency_key=event.event_id,
                next_attempt_ms=event.enqueue_ms,
            )
        )
        store.mark_dlq(queued, attempts=4, last_status_code=503, reason="endpoint_down", now_ms=2000.0)
    return {event.event_id: event}


class Pr05IsolatedVerifierContractTests(unittest.TestCase):
    def test_registry_discovery_and_protocol_metadata(self) -> None:
        scenarios = available_isolated_scenarios()
        assert "pr05" in scenarios

        for bad_source in ("", "x = 1\x00"):
            try:
                grade_submission_isolated(scenario="pr05", submission_kind="fix", submission_source=bad_source)
            except SandboxValidationError:
                continue
            raise AssertionError(f"Expected SandboxValidationError for {bad_source!r}")

        spec = OUT_OF_CONTAINER_FIX_PROTOCOL_SPECS["pr05"]
        assert spec.scenario == "pr05"
        assert spec.protocol_version == "proofrig-isolated-fix-pr05/v1"
        assert spec.implemented is True
        assert spec.guest_entry_file == "dispatcher.py"
        assert spec.transport == "host-spc-t-uds"
        assert pr05_iso.PRIVATE_ISOLATED_SCENARIO.protocol_spec == spec

    def test_staging_zero_leakage_and_guest_runner_isolation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05-stage-") as tmp:
            stage_dir = Path(tmp) / "work"
            with mock.patch.object(
                pr05_starter,
                "verify_zero_leakage",
                wraps=pr05_starter.verify_zero_leakage,
            ) as spy_leakage:
                pr05_iso.stage_isolated_pr05_fix_bundle(
                    stage_dir,
                    submission_source="class WebhookDispatcher:\n    pass\n",
                )
            assert spy_leakage.call_count >= 1
            staged_files = sorted(p.relative_to(stage_dir).as_posix() for p in stage_dir.rglob("*") if p.is_file())
            assert staged_files == [
                "README.md",
                "dispatcher.py",
                "endpoint_client.py",
                "guest_common.py",
                "guest_pr05_runner.py",
                "queue_store.py",
            ], staged_files

            for guest_name in ("guest_common.py", "guest_pr05_runner.py"):
                runner_bytes = (stage_dir / guest_name).read_bytes()
                runner_text = runner_bytes.decode("utf-8")
                assert "from engine" not in runner_text, guest_name
                assert "import engine" not in runner_text, guest_name
                for token in pr05_starter.FORBIDDEN_LEAKAGE_TOKENS:
                    assert token.encode("utf-8") not in runner_bytes, f"Leaked token {token!r} in {guest_name}"
            help_proc = subprocess.run(
                [sys.executable, "-I", "-B", str(stage_dir / "guest_pr05_runner.py"), "--help"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert help_proc.returncode == 0, help_proc.stderr

    def test_hardened_container_args_selinux_and_run_label(self) -> None:
        cfg = SandboxConfig(memory_limit="512m", cpus="2", pids_limit=256, tmpfs_size_mb=128)
        with tempfile.TemporaryDirectory(prefix="pr05-args-") as tmp:
            root = Path(tmp)
            args_se = pr05_iso.build_isolated_pr05_container_args(
                "podman",
                container_name="c-pr05-se",
                work_dir=root / "work",
                data_dir=root / "data",
                sock_dir=root / "sock",
                image="docker.io/library/python:3.14-slim",
                config=cfg,
                selinux_enforcing=True,
                run_id="run-abc123",
            )
            for flag in ("--network", "none", "--pull=never", "--read-only", "--cap-drop", "ALL", "65534:65534"):
                assert flag in args_se
            assert "no-new-privileges:true" in args_se
            assert "proofrig.run=run-abc123" in args_se
            assert f"{root / 'work'}:/work:ro,Z" in args_se
            assert f"{root / 'data'}:/data:rw,Z" in args_se
            assert f"{root / 'sock'}:{_CONTAINER_UDS_DIR}:ro,z" in args_se

            args_nose = pr05_iso.build_isolated_pr05_container_args(
                "docker",
                container_name="c-pr05-nose",
                work_dir=root / "work",
                data_dir=root / "data",
                sock_dir=root / "sock",
                image="docker.io/library/python:3.14-slim",
                config=cfg,
                selinux_enforcing=False,
                run_id=None,
            )
            assert f"{root / 'work'}:/work:ro" in args_nose
            assert f"{root / 'data'}:/data:rw" in args_nose
            assert f"{root / 'sock'}:{_CONTAINER_UDS_DIR}:ro" in args_nose
            assert "--label" not in args_nose

    def test_endpoint_rpc_rejects_malformed_oversized_and_nan_frames(self) -> None:
        cases = (
            b"not-json\n",
            b'{"op":"submit_delivery","slot_id":true,"request":{}}\n',
            b'{"op":"next_completion_ms","extra":NaN}\n',
            b'{"op":"acquire_worker"' + b" " * (70 * 1024) + b"}\n",
            b'{"op":"unknown_op"}\n',
        )
        for payload in cases:
            server = pr05_iso._HostEndpointServer(EndpointClient(max_workers=16))
            try:
                with socket.create_connection(("127.0.0.1", server.port), timeout=2.0) as sock:
                    sock.sendall(payload)
                    time.sleep(0.05)
                server._thread.join(timeout=1.5)
                assert server.wire_error is True, payload[:60]
                assert server.protocol_error is True, payload[:60]
            finally:
                server.close()

    def test_control_channel_rejects_malformed_handshake_and_oversized_frame(self) -> None:
        bad_handshakes = (
            b'{"type":"ready","implementation":"x","in_memory_event_count":true,"store_max_fetch_rows":0}\n',
            b'{"type":"ready","implementation":"x","in_memory_event_count":-1,"store_max_fetch_rows":0}\n',
            b'{"type":"unexpected"}\n',
            b"{" + b"x" * (270 * 1024) + b"\n",
        )
        for payload in bad_handshakes:
            channel = pr05_iso._HostControlChannel({"now_ms": 0.0, "max_workers": 16})
            try:
                with socket.create_connection(("127.0.0.1", channel.port), timeout=2.0) as sock:
                    _ = sock.recv(4096)
                    sock.sendall(payload)
                    time.sleep(0.05)
                channel._thread.join(timeout=1.5)
                assert channel.protocol_error is True, payload[:60]
            finally:
                channel.close()

    def test_control_channel_rejects_mismatched_reply_and_bad_step_metrics(self) -> None:
        channel = pr05_iso._HostControlChannel({"now_ms": 0.0, "max_workers": 16})
        sock = socket.create_connection(("127.0.0.1", channel.port), timeout=2.0)
        try:
            _ = sock.recv(4096)
            sock.sendall(b'{"type":"ready","implementation":"x","in_memory_event_count":0,"store_max_fetch_rows":0}\n')
            channel._ready_event.wait(timeout=1.5)

            def _responder() -> None:
                _ = sock.recv(4096)
                sock.sendall(b'{"type":"command_ack","req_id":999,"ok":true}\n')

            thread = threading.Thread(target=_responder, daemon=True)
            thread.start()
            reply, timed_out = channel.send_command({"type": "step", "meta": {}}, deadline=time.monotonic() + 2.0)
            thread.join(timeout=1.5)
            assert reply is None
            assert timed_out is False
            assert channel.protocol_error is True
        finally:
            sock.close()
            channel.close()

    def test_control_channel_rejects_post_handshake_oversize_and_huge_wakeup(self) -> None:
        # Post-handshake oversized frame must set protocol_error rather than failing generically.
        oversize_ch = pr05_iso._HostControlChannel({"now_ms": 0.0, "max_workers": 16})
        oversize_sock = socket.create_connection(("127.0.0.1", oversize_ch.port), timeout=2.0)
        try:
            _ = oversize_sock.recv(4096)
            oversize_sock.sendall(
                b'{"type":"ready","implementation":"x","in_memory_event_count":0,"store_max_fetch_rows":0}\n'
            )
            oversize_ch._ready_event.wait(timeout=1.5)

            def _send_oversize() -> None:
                _ = oversize_sock.recv(4096)
                oversize_sock.sendall(b'{"type":"command_ack","req_id":1,"pad":"' + b"x" * (270 * 1024) + b'"}\n')

            thread = threading.Thread(target=_send_oversize, daemon=True)
            thread.start()
            reply, timed_out = oversize_ch.send_command({"type": "step", "meta": {}}, deadline=time.monotonic() + 2.0)
            thread.join(timeout=1.5)
            assert reply is None
            assert timed_out is False
            assert oversize_ch.protocol_error is True
        finally:
            oversize_sock.close()
            oversize_ch.close()

        # Huge JSON integer wakeup_ms must be rejected as protocol_error instead of raising OverflowError.
        assert pr05_iso._is_finite_number(10**400) is False
        huge_ch = pr05_iso._HostControlChannel({"now_ms": 0.0, "max_workers": 16})
        huge_sock = socket.create_connection(("127.0.0.1", huge_ch.port), timeout=2.0)
        try:
            _ = huge_sock.recv(4096)
            huge_sock.sendall(
                b'{"type":"ready","implementation":"x","in_memory_event_count":0,"store_max_fetch_rows":0}\n'
            )
            huge_ch._ready_event.wait(timeout=1.5)
            huge_wakeup = json.dumps(
                {
                    "type": "command_ack",
                    "req_id": 1,
                    "ok": True,
                    "wakeup_ms": 10**400,
                    "in_memory_event_count": 0,
                    "store_max_fetch_rows": 0,
                },
                separators=(",", ":"),
            ).encode("utf-8")

            def _send_huge() -> None:
                _ = huge_sock.recv(4096)
                huge_sock.sendall(huge_wakeup + b"\n")

            thread = threading.Thread(target=_send_huge, daemon=True)
            thread.start()
            endpoint_srv = pr05_iso._HostEndpointServer(pr05_iso.EndpointClient(max_workers=16))
            try:
                _, _, _, _, ok, timed_out = pr05_iso._step_remote_phase_once(
                    control=huge_ch,
                    endpoint=endpoint_srv,
                    deadline=time.monotonic() + 2.0,
                )
            finally:
                endpoint_srv.close()
            thread.join(timeout=1.5)
            assert ok is False
            assert timed_out is False
            assert huge_ch.protocol_error is True
        finally:
            huge_sock.close()
            huge_ch.close()

    def test_sqlite_audit_accepts_valid_db_and_catches_tampered_dlq(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05-audit-ok-") as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir()
            accepted = _seed_valid_queue_db(data_dir)
            result = pr05_iso.audit_pr05_sqlite_queue_db(data_dir, accepted)
            assert result is not None
            dlq_records, status_counts, retrying_ids, corrupted = result
            assert len(dlq_records) == 1
            assert status_counts == {"dlq": 1}
            assert retrying_ids == set()
            assert corrupted == 0

            with contextlib.closing(sqlite3.connect(str(data_dir / "queue.db"))) as conn:
                conn.execute('UPDATE dlq_records SET payload_json = \'{"kind":"tampered"}\'')
                conn.commit()
            tampered_res = pr05_iso.audit_pr05_sqlite_queue_db(data_dir, accepted)
            assert tampered_res is not None
            assert tampered_res[3] == 1

    def test_sqlite_audit_rejects_unsafe_files_and_schema_tampering(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pr05-audit-sym-") as tmp:
            root = Path(tmp)
            real_dir = root / "real"
            real_dir.mkdir()
            accepted = _seed_valid_queue_db(real_dir)
            sym_dir = root / "sym"
            sym_dir.mkdir()
            (sym_dir / "queue.db").symlink_to(real_dir / "queue.db")
            assert pr05_iso.audit_pr05_sqlite_queue_db(sym_dir, accepted) is None

        with tempfile.TemporaryDirectory(prefix="pr05-audit-fifo-") as tmp:
            fifo_dir = Path(tmp) / "fifo"
            fifo_dir.mkdir()
            os.mkfifo(fifo_dir / "queue.db")
            assert pr05_iso.audit_pr05_sqlite_queue_db(fifo_dir, {}) is None

        with tempfile.TemporaryDirectory(prefix="pr05-audit-big-") as tmp:
            big_dir = Path(tmp) / "big"
            big_dir.mkdir()
            accepted = _seed_valid_queue_db(big_dir)
            with (big_dir / "queue.db-wal").open("wb") as fh:
                fh.truncate(pr05_iso._MAX_AUDIT_DB_FILE_BYTES + 1)
            assert pr05_iso.audit_pr05_sqlite_queue_db(big_dir, accepted) is None

        schema_sqls = (
            (
                "DROP TABLE dlq_records; "
                "CREATE VIEW dlq_records AS "
                "SELECT event_id, tenant_id, subscription_id, endpoint_url, payload_json, "
                "idempotency_key, attempts, last_status_code, 'fake' AS reason, "
                "enqueue_ms, enqueue_ms AS dead_lettered_ms FROM events"
            ),
            "CREATE TRIGGER bad_trig AFTER INSERT ON events BEGIN SELECT 1; END",
            "ALTER TABLE events ADD COLUMN extra_gen TEXT GENERATED ALWAYS AS (status) VIRTUAL",
            (
                "DROP TABLE events; "
                "CREATE TABLE events (event_id TEXT PRIMARY KEY, status TEXT NOT NULL, attempts INTEGER NOT NULL, "
                "extra_gen TEXT GENERATED ALWAYS AS (status) STORED)"
            ),
        )
        for sql in schema_sqls:
            with tempfile.TemporaryDirectory(prefix="pr05-audit-schema-") as tmp:
                schema_dir = Path(tmp) / "schema"
                schema_dir.mkdir()
                accepted = _seed_valid_queue_db(schema_dir)
                with contextlib.closing(sqlite3.connect(str(schema_dir / "queue.db"))) as conn:
                    conn.executescript(sql)
                    conn.commit()
                assert pr05_iso.audit_pr05_sqlite_queue_db(schema_dir, accepted) is None, sql


class Pr05IsolatedVerifierContainerE2ETests(unittest.TestCase):
    """Real offline OCI container E2E tests for PR-05 Track B and Track A (zero skips)."""

    def test_pr05_track_b_valid_ablation_alternating_and_hostile(self) -> None:
        captured: list[tuple[SpecObservation, ...]] = []

        def _capture_obs(sc: IsolatedScenarioId) -> tuple[SpecObservation, ...]:
            obs = collect_spec_observations(sc)
            captured.append(obs)
            return obs

        with mock.patch("engine.sandbox.isolated_verifier.collect_spec_observations", side_effect=_capture_obs):
            valid_res = grade_submission_isolated(
                scenario="pr05",
                submission_kind="spec",
                submission_source=COMPLETE_PR05_SPEC,
            )
        assert valid_res.ok, valid_res
        assert valid_res.passed, valid_res
        assert valid_res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
        assert valid_res.report["consistent"] is True
        assert valid_res.report["defects_caught"] == 9
        assert valid_res.report["defects_total"] == 9
        assert valid_res.report["valid_accepted"] == 2
        assert valid_res.report["valid_total"] == 2
        assert valid_res.report["false_approvals"] == []
        assert valid_res.report["false_rejections"] == []
        assert verify_verdict_seal(
            valid_res.report,
            scenario="pr05",
            submission_kind="spec",
            image=valid_res.image,
            passed=valid_res.passed,
        )

        assert len(captured) == 1
        obs = captured[0]

        ablation_res = grade_spec_isolated(
            scenario="pr05",
            submission_source=ABLATION_NO_CRASH_PR05_SPEC,
            observations=obs,
        )
        assert ablation_res.ok, ablation_res
        assert not ablation_res.passed, ablation_res
        assert ablation_res.report["false_approvals"] == ["M8_memory_only_queue_crash_loss"], ablation_res.report
        assert verify_verdict_seal(
            ablation_res.report,
            scenario="pr05",
            submission_kind="spec",
            image=ablation_res.image,
            passed=ablation_res.passed,
        )

        alt_res = grade_spec_isolated(
            scenario="pr05",
            submission_source=ALTERNATING_PR05_SPEC,
            observations=obs,
        )
        assert alt_res.ok, alt_res
        assert not alt_res.passed, alt_res
        assert alt_res.report["consistent"] is False

        hostile_res = grade_spec_isolated(
            scenario="pr05",
            submission_source=HOSTILE_PR05_SPEC,
            observations=obs,
        )
        assert hostile_res.ok, hostile_res
        assert not hostile_res.passed, hostile_res
        assert "spoofed" not in hostile_res.report
        assert hostile_res.report["valid_accepted"] == 0
        assert "HOSTILE_SPEC_ZERO_ENGINE_VERIFIED" in hostile_res.stderr_tail, hostile_res.stderr_tail

    def test_pr05_track_a_v1_v2_pass_and_m0_m8_fail_across_real_kill_restart(self) -> None:
        v1_src = _build_standalone_pr05_source("DrrCircuitBreakerDispatcher")
        v2_src = _build_standalone_pr05_source("TokenBucketAimdDispatcher")
        m0_src = _build_standalone_pr05_source(None)
        m8_src = _build_standalone_pr05_source("MemoryOnlyQueueCrashLossDispatcher")

        for label, src in (("V1", v1_src), ("V2", v2_src)):
            res = grade_submission_isolated(scenario="pr05", submission_kind="fix", submission_source=src)
            assert res.ok, (label, res)
            assert res.passed, (label, res.report)
            assert res.report["isolation_mode"] == ISOLATION_MODE_OUT_OF_CONTAINER
            assert res.report["scenario"] == "pr05"
            assert res.report["image_digest"] is not None
            assert len(res.report["schedules"]) == 3
            assert len(res.report["containers"]) == 4
            assert all(s["passed"] for s in res.report["schedules"]), (label, res.report["schedules"])
            assert verify_verdict_seal(
                res.report,
                scenario="pr05",
                submission_kind="fix",
                image=res.image,
                passed=res.passed,
            )

        m0_res = grade_submission_isolated(scenario="pr05", submission_kind="fix", submission_source=m0_src)
        assert m0_res.ok, m0_res
        assert not m0_res.passed, m0_res.report
        assert m0_res.report["image_digest"] is not None
        assert len(m0_res.report["schedules"]) == 3
        assert m0_res.report["schedules"][0]["passed"] is True
        assert m0_res.report["schedules"][1]["passed"] is False
        assert m0_res.report["schedules"][2]["passed"] is False
        assert m0_res.report["schedules"][2]["invariants"]["CrashRecoveryCompleteness"] is False
        assert verify_verdict_seal(
            m0_res.report,
            scenario="pr05",
            submission_kind="fix",
            image=m0_res.image,
            passed=m0_res.passed,
        )

        m8_res = grade_submission_isolated(scenario="pr05", submission_kind="fix", submission_source=m8_src)
        assert m8_res.ok, m8_res
        assert not m8_res.passed, m8_res.report
        assert m8_res.report["image_digest"] is not None
        assert m8_res.report["schedules"][0]["passed"] is True
        assert m8_res.report["schedules"][1]["passed"] is True
        assert m8_res.report["schedules"][2]["passed"] is False
        crash_inv = m8_res.report["schedules"][2]["invariants"]
        assert crash_inv["CrashRecoveryCompleteness"] is False
        assert m8_res.report["schedules"][2]["telemetry"]["lost_accepted_events"] > 0
        assert verify_verdict_seal(
            m8_res.report,
            scenario="pr05",
            submission_kind="fix",
            image=m8_res.image,
            passed=m8_res.passed,
        )
