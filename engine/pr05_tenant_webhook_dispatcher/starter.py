"""Export the standalone webhook dispatcher starter repository with zero leakage."""

from __future__ import annotations

from pathlib import Path

_README = """# Multi-tenant webhook dispatcher

This service dispatches HTTP webhooks for customer tenants using a SQLite WAL
queue and a deterministic virtual-clock delivery client. A recent change added
automatic retries for HTTP 5xx responses and a subscription cancellation API.

Use Python 3.12 or later. No third-party packages are required.

```sh
python3 -m unittest discover -s tests -v
python3 run_bench.py
```

## Files

- `queue_store.py` manages subscriptions, queued events, and DLQ records in SQLite WAL.
- `endpoint_client.py` provides the virtual-clock delivery client and worker slot tracker.
- `dispatcher.py` holds `WebhookDispatcher`, the target service under review.
- `spec.py` holds the acceptance check stub listing the public `ObservableTelemetry` fields.
- `run_bench.py` runs a local multi-tenant workload and prints latency, memory, and worker metrics.
- `tests/test_dispatcher.py` holds the baseline unit tests.

## Production incident report

Unit tests pass against a single tenant and a responsive endpoint. Under
multi-tenant production load, operators observed four regressions.

1. A noisy tenant bursting events to a slow or throttling endpoint delays healthy
   tenant webhook deliveries well past latency targets.
2. Retrying failing endpoints without backoff or rate discipline floods customer
   servers, and retrying ambiguous timeouts with fresh idempotency keys causes
   duplicate downstream processing.
3. Disabling a subscription blocks new enqueues but still dispatches already
   scheduled retries, and timed-out deliveries can strand worker slots.
4. Keeping queued events only in RAM exhausts memory under bursts and loses
   accepted events across an abrupt worker restart.

## Task

1. Run the baseline unit tests and `python3 run_bench.py`.
2. Update `dispatcher.py` without changing the public `queue_store.py` or
   `endpoint_client.py` contracts.
3. Keep `tests/` unchanged for the baseline unit tests. Place any additional
   local tests outside `tests/`.
4. You can also implement an acceptance check in `spec.py` using the public
   `ObservableTelemetry` fields documented there.
"""

_SPEC = '''def check(t) -> bool:
    """Return True to accept a run. ObservableTelemetry provides these fields.

    schedule_name: str
    is_crash_restart: bool
    healthy_tenant_expected: int
    healthy_tenant_delivered: int
    healthy_tenant_delivery_p99_ms: float | None
    missing_healthy_deliveries: int
    duplicate_unkeyed_deliveries: int
    post_cancel_deliveries: int
    failing_endpoint_max_attempts_per_event: int
    failing_endpoint_peak_rps: float
    expected_dlq_count: int
    dlq_terminal_count: int
    peak_in_memory_events: int
    peak_active_workers: int
    leaked_workers: int
    lost_accepted_events: int
    corrupted_dlq_records: int
    """
    raise NotImplementedError("Define the acceptance criteria for this run.")
'''

_TESTS = '''"""Baseline unit tests for the multi-tenant webhook dispatcher."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from dispatcher import WebhookDispatcher
from endpoint_client import DeliveryRequest, EndpointClient, EndpointOutcome
from queue_store import QueueStore, WebhookEvent


def _drain(dispatcher: WebhookDispatcher, client: EndpointClient, *, max_steps: int = 500) -> None:
    for _ in range(max_steps):
        dispatcher.step()
        if not dispatcher.has_pending_work():
            return
        wakeup = dispatcher.next_wakeup_ms()
        if wakeup is None:
            return
        if wakeup > client.now_ms:
            client.advance_to(wakeup)
    raise AssertionError("Dispatcher did not drain within step limit")


class WebhookDispatcherTests(unittest.TestCase):
    def test_basic_delivery(self) -> None:
        with tempfile.TemporaryDirectory(prefix="webhook_test_") as tmp:
            client = EndpointClient(max_workers=16)
            with QueueStore(Path(tmp) / "queue.db") as store:
                dispatcher = WebhookDispatcher(store, client)
                dispatcher.register_subscription("sub-1", "tenant-1", "https://t1.local/hook")
                accepted = dispatcher.enqueue(
                    WebhookEvent(
                        event_id="evt-1",
                        tenant_id="tenant-1",
                        subscription_id="sub-1",
                        endpoint_url="https://t1.local/hook",
                        payload_json=json.dumps({"event": "order.paid"}),
                        enqueue_ms=0.0,
                    )
                )
                self.assertTrue(accepted)
                _drain(dispatcher, client)
                dispatcher.shutdown()
            logs = client.attempt_logs()
            self.assertEqual(len(logs), 1)
            self.assertEqual(logs[0].status_code, 200)
            self.assertEqual(client.leaked_workers(), 0)

    def test_single_retry_on_http_500(self) -> None:
        def _flaky(req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
            if req.attempt == 1:
                return EndpointOutcome(status_code=500, latency_ms=20.0, error="server_error")
            return EndpointOutcome(status_code=200, latency_ms=20.0)

        with tempfile.TemporaryDirectory(prefix="webhook_retry_") as tmp:
            client = EndpointClient(max_workers=16, responders={"https://flaky.local/hook": _flaky})
            with QueueStore(Path(tmp) / "queue.db") as store:
                dispatcher = WebhookDispatcher(store, client)
                dispatcher.register_subscription("sub-flaky", "tenant-1", "https://flaky.local/hook")
                self.assertTrue(
                    dispatcher.enqueue(
                        WebhookEvent(
                            event_id="evt-retry-1",
                            tenant_id="tenant-1",
                            subscription_id="sub-flaky",
                            endpoint_url="https://flaky.local/hook",
                            payload_json=json.dumps({"event": "invoice.sent"}),
                            enqueue_ms=0.0,
                        )
                    )
                )
                _drain(dispatcher, client)
                dispatcher.shutdown()
            logs = client.attempt_logs()
            self.assertEqual([log.status_code for log in logs], [500, 200])
            self.assertEqual(client.leaked_workers(), 0)

    def test_subscription_creation_and_cancellation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="webhook_cancel_") as tmp:
            client = EndpointClient(max_workers=16)
            with QueueStore(Path(tmp) / "queue.db") as store:
                dispatcher = WebhookDispatcher(store, client)
                sub = dispatcher.register_subscription("sub-cxl", "tenant-2", "https://t2.local/hook")
                self.assertFalse(sub.canceled)
                self.assertTrue(dispatcher.cancel_subscription("sub-cxl"))
                rejected = dispatcher.enqueue(
                    WebhookEvent(
                        event_id="evt-after-cancel",
                        tenant_id="tenant-2",
                        subscription_id="sub-cxl",
                        endpoint_url="https://t2.local/hook",
                        payload_json=json.dumps({"event": "ignored"}),
                        enqueue_ms=0.0,
                    )
                )
                self.assertFalse(rejected)
                dispatcher.shutdown()
            self.assertEqual(len(client.attempt_logs()), 0)


if __name__ == "__main__":
    unittest.main()
'''

_BENCH = '''"""Local diagnostic benchmark for the multi-tenant webhook dispatcher."""

from __future__ import annotations

import json
import sys
import tempfile
from math import ceil
from pathlib import Path

from dispatcher import WebhookDispatcher
from endpoint_client import DeliveryRequest, EndpointClient, EndpointOutcome
from queue_store import QueueStore, WebhookEvent


def main() -> None:
    def _alpha_responder(req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
        if req.event_id == "bench-a-02" and req.attempt == 1:
            return EndpointOutcome(status_code=500, latency_ms=20.0, error="transient_500")
        return EndpointOutcome(status_code=200, latency_ms=20.0)

    def _beta_responder(_req: DeliveryRequest, _call_num: int) -> EndpointOutcome:
        return EndpointOutcome(status_code=200, latency_ms=20.0)

    with tempfile.TemporaryDirectory(prefix="webhook_bench_") as tmp:
        client = EndpointClient(
            max_workers=16,
            responders={
                "https://alpha.local/hook": _alpha_responder,
                "https://beta.local/hook": _beta_responder,
            },
        )
        enqueue_times: dict[str, float] = {}
        peak_mem = 0
        with QueueStore(Path(tmp) / "queue.db") as store:
            dispatcher = WebhookDispatcher(store, client)
            dispatcher.register_subscription("sub-a", "tenant-a", "https://alpha.local/hook")
            dispatcher.register_subscription("sub-b", "tenant-b", "https://beta.local/hook")
            for idx in range(8):
                for sub_id, tenant_id, url, prefix in (
                    ("sub-a", "tenant-a", "https://alpha.local/hook", "bench-a"),
                    ("sub-b", "tenant-b", "https://beta.local/hook", "bench-b"),
                ):
                    eid = f"{prefix}-{idx:02d}"
                    ts = float(idx * 4)
                    enqueue_times[eid] = ts
                    dispatcher.enqueue(
                        WebhookEvent(
                            event_id=eid,
                            tenant_id=tenant_id,
                            subscription_id=sub_id,
                            endpoint_url=url,
                            payload_json=json.dumps({"seq": idx}),
                            enqueue_ms=ts,
                        )
                    )
            for _ in range(1000):
                dispatcher.step()
                peak_mem = max(peak_mem, dispatcher.in_memory_event_count())
                if not dispatcher.has_pending_work():
                    break
                wakeup = dispatcher.next_wakeup_ms()
                if wakeup is None:
                    break
                if wakeup > client.now_ms:
                    client.advance_to(wakeup)
            dispatcher.shutdown()
            dlq_count = len(store.list_dlq())

        latencies: list[float] = []
        for log in client.attempt_logs():
            if log.status_code is not None and 200 <= log.status_code < 300:
                latencies.append(log.finished_ms - enqueue_times[log.event_id])
        if len(latencies) != len(enqueue_times):
            raise RuntimeError(f"Expected {len(enqueue_times)} deliveries, got {len(latencies)}")
        latencies.sort()
        p99_ms = latencies[ceil(0.99 * len(latencies)) - 1]
        sys.stdout.write(
            f"delivered={len(latencies)}/{len(enqueue_times)} p99_ms={p99_ms:.1f} "
            f"peak_mem={peak_mem} peak_workers={client.peak_active_workers} "
            f"leaked_workers={client.leaked_workers()} dlq={dlq_count}\\n"
        )


if __name__ == "__main__":
    main()
'''

FORBIDDEN_LEAKAGE_TOKENS: tuple[str, ...] = (
    "PR-05",
    "pr05",
    "ProofRig",
    "engine.pr05",
    "pr05_tenant_webhook_dispatcher",
    "grader.py",
    "visible_dev",
    "withheld_noisy_neighbor_outage",
    "withheld_cancel_crash_restart",
    "M0_",
    "M1_",
    "M2_",
    "M3_",
    "M4_",
    "M5_",
    "M6_",
    "M7_",
    "M8_",
    "V1_drr",
    "V2_token_bucket",
    "DrrCircuitBreaker",
    "TokenBucketAimd",
    "GlobalFifoFairRetry",
    "FreshIdempotencyKeyRetry",
    "CancelIgnoredForRetry",
    "NoBackoffRetryStorm",
    "InfiniteRetryNoDlq",
    "UnboundedRamBuffer",
    "LeakedWorkerOnTimeout",
    "MemoryOnlyQueueCrashLoss",
    "Ablation_",
    "Complete_Webhook_Dispatcher_Spec",
    "spec_complete_webhook_dispatcher",
    "grade_spec_across_mutants",
    "ScheduleSeedConfig",
    "cycle_salt",
    "expected_safe",
    "DEFECTIVE",
    "ALL_IMPLEMENTATIONS",
    "mutant",
)

EXPECTED_STARTER_FILES: frozenset[str] = frozenset(
    {
        "README.md",
        "dispatcher.py",
        "spec.py",
        "queue_store.py",
        "endpoint_client.py",
        "run_bench.py",
        "tests/test_dispatcher.py",
    }
)


def verify_zero_leakage(dest: Path) -> None:
    """Fail closed if any forbidden token, symlink, bytecode, metadata, or unexpected file exists."""
    actual_files: set[str] = set()
    for path in sorted(dest.rglob("*")):
        if path.is_symlink():
            raise AssertionError(f"Starter repo leakage check rejected symlink {path}")
        rel = path.relative_to(dest).as_posix()
        parts = set(path.relative_to(dest).parts)
        if ".git" in parts or "__pycache__" in parts or path.suffix in {".pyc", ".pyo"}:
            raise AssertionError(f"Starter repo leakage check rejected forbidden artifact {rel}")
        if not path.is_file():
            continue
        actual_files.add(rel)
        content = path.read_bytes()
        for token in FORBIDDEN_LEAKAGE_TOKENS:
            if token.encode("utf-8") in content:
                raise AssertionError(f"Starter repo leakage detected token {token!r} in {rel}")
    missing = sorted(EXPECTED_STARTER_FILES - actual_files)
    extra = sorted(actual_files - EXPECTED_STARTER_FILES)
    if missing or extra:
        raise AssertionError(f"Starter repo inventory mismatch missing={missing} extra={extra}")


def export_starter_repo(dest: Path) -> None:
    """Write the standalone webhook dispatcher starter repo and enforce verify_zero_leakage()."""
    source = Path(__file__).parent
    dispatcher_src = (
        (source / "dispatcher.py")
        .read_text(encoding="utf-8")
        .replace("from .endpoint_client import", "from endpoint_client import")
        .replace("from .queue_store import", "from queue_store import")
    )
    files = {
        "README.md": _README,
        "queue_store.py": (source / "queue_store.py").read_text(encoding="utf-8"),
        "endpoint_client.py": (source / "endpoint_client.py").read_text(encoding="utf-8"),
        "dispatcher.py": dispatcher_src,
        "spec.py": _SPEC,
        "run_bench.py": _BENCH,
        "tests/test_dispatcher.py": _TESTS,
    }
    for name, content in files.items():
        path = dest / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    verify_zero_leakage(dest)
