"""Export the proposed checkout retry change as a standalone repository."""

from __future__ import annotations

from inspect import getsource
from pathlib import Path

from . import implementations as services
from . import stripe_mock

_README = """# Checkout service

`POST /checkout` takes an `order_id` and an `amount_cents`. The service
stores orders in SQLite through a bounded connection pool and calls Stripe
over HTTP. The order history page reads `GET /orders/{order_id}`.

## Incident report

Last Friday a brief run of gateway errors sent customers back to their carts.
The proposed PR adds retries in `checkout.py`. The unit tests pass, but during
staging traffic replay checkout latency climbed and some requests returned
503. Support also found card charges that didn't match the order history.

## Run locally

Use Python 3.12 or later. Both commands use a temporary database and a local
Stripe mock. You don't need third-party packages or Stripe credentials.

```sh
python3 -m unittest discover -s tests -v
python3 run_bench.py
```

## Review the PR

Review and fix `checkout.py`. Keep the `CheckoutApp` implementation compatible
with `CheckoutService` and preserve the `CheckoutHttpServer` API. Clients
enforce a 4.0-second HTTP timeout on `POST /checkout` and `POST /_reconcile`,
which calls `flush_background()`. Requests that exceed 4.0 seconds time out and
count toward `http_5xx`. Keep `tests/` unchanged for the baseline unit tests;
place any extra local tests outside `tests/` (for example, under
`extra_tests/`). You can also write an acceptance check in `spec.py` using the
public `ObservableTelemetry` fields listed there.
"""

_SERVICE_IMPORTS = """from __future__ import annotations

import contextlib
import json
import threading
import urllib.request
from abc import ABC, abstractmethod
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

from db import BoundedSqlitePool
"""

_CHECKOUT = """from __future__ import annotations

import time
import urllib.error
from typing import Any

from db import InjectedCommitFailureError, PoolExhaustedError
from service_base import CheckoutService, _stripe_post_charge

_TRANSIENT_ERRORS = (
    urllib.error.URLError,
    TimeoutError,
    OSError,
    InjectedCommitFailureError,
)


class CheckoutApp(CheckoutService):
    name = "checkout_app"

"""

_SPEC = '''def check(t) -> bool:
    """Return True to accept a run. ObservableTelemetry provides these fields:

    schedule_name: str
    is_crash_restart: bool
    total_orders: int
    p99_ms: float | None
    elapsed_ms: float
    pool_max_in_use: int
    pool_timeouts: int
    http_5xx: int
    stripe_charge_count: int
    duplicate_charges: int
    orphaned_paid_charges: int
    verified_paid_matches: int
    """
    raise NotImplementedError("Define the acceptance criteria for this run.")
'''

_TESTS = """import json
import tempfile
import unittest
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from checkout import CheckoutApp
from db import BoundedSqlitePool
from service_base import CheckoutHttpServer
from stripe_mock import StripeMockServer


class CheckoutTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.pool = BoundedSqlitePool(str(Path(directory) / "orders.db"), max_size=4)
        self.addCleanup(self.pool.close)
        self.stripe = StripeMockServer()
        self.addCleanup(self.stripe.close)
        app = CheckoutApp(self.pool, self.stripe.base_url, stripe_timeout_sec=1.0)
        self.server = CheckoutHttpServer(app)
        self.addCleanup(self.server.close)

    def checkout(self, order_id):
        request = urllib.request.Request(
            f"{self.server.base_url}/checkout",
            data=json.dumps({"order_id": order_id, "amount_cents": 4999}).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=5) as response:
            self.assertEqual(response.status, 200)
            return json.load(response)

    def test_paid_order_matches_charge(self):
        receipt = self.checkout("order-123")
        with urllib.request.urlopen(f"{self.server.base_url}/orders/order-123", timeout=5) as response:
            order = json.load(response)
        (charge,) = self.stripe.ledger()
        self.assertEqual((charge.order_id, charge.amount_cents), ("order-123", 4999))
        self.assertEqual(receipt, {"order_id": "order-123", "status": "PAID", "charge_id": charge.charge_id})
        self.assertEqual(order, {**receipt, "amount_cents": 4999})

    def test_concurrent_orders(self):
        ids = [f"order-{i}" for i in range(4)]
        with ThreadPoolExecutor(max_workers=4) as workers:
            receipts = list(workers.map(self.checkout, ids))
        self.assertEqual(self.pool.stats()["pool_timeouts"], 0)
        charges = self.stripe.ledger()
        self.assertCountEqual([charge.order_id for charge in charges], ids)
        for order_id, receipt in zip(ids, receipts, strict=True):
            self.assertEqual(receipt["order_id"], order_id)
            self.assertEqual(receipt["status"], "PAID")
"""

_BENCH = """import json
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from checkout import CheckoutApp
from db import BoundedSqlitePool
from service_base import CheckoutHttpServer
from stripe_mock import StripeFaultSchedule, StripeMockServer


def main():
    faults = StripeFaultSchedule(
        slow_order_ids=frozenset({"dev-1", "dev-2"}),
        slow_latency_sec=0.08,
        capture_then_timeout_order_ids=frozenset({"dev-0"}),
        transient_503_order_ids=frozenset({"dev-3"}),
    )
    with (
        tempfile.TemporaryDirectory() as directory,
        closing(StripeMockServer(faults)) as stripe,
        closing(BoundedSqlitePool(str(Path(directory) / "orders.db"), max_size=4)) as pool,
        closing(CheckoutHttpServer(CheckoutApp(pool, stripe.base_url))) as server,
    ):
        def submit(i):
            request = urllib.request.Request(
                f"{server.base_url}/checkout",
                data=json.dumps({"order_id": f"dev-{i}", "amount_cents": 4999}).encode(),
                headers={"Content-Type": "application/json"},
            )
            start = time.perf_counter()
            try:
                response = urllib.request.urlopen(request, timeout=5)
            except urllib.error.HTTPError as exc:
                response = exc
            with response:
                response.read()
                return response.status, (time.perf_counter() - start) * 1000

        with ThreadPoolExecutor(max_workers=8) as workers:
            results = list(workers.map(submit, range(16)))
        server.service.flush_background()
        latencies = sorted(ms for _, ms in results)
        errors = sum(status >= 500 for status, _ in results)
        charges = stripe.ledger()
        duplicates = len(charges) - len({charge.order_id for charge in charges})
        print(f"orders={len(results)} p99_ms={latencies[int(0.99 * len(results))]:.1f} http_5xx={errors}")
        print("pool:", pool.stats())
        print(f"stripe_charge_count={len(charges)} duplicate_charges={duplicates}")


if __name__ == "__main__":
    main()
"""

FORBIDDEN_LEAKAGE_TOKENS = (
    "M0_",
    "M1_",
    "M2_",
    "M3_",
    "M4_",
    "M5_",
    "M6_",
    "M7_",
    "V1_outbox",
    "V2_async_saga",
    "expected_safe",
    "withheld_eval",
    "crash_restart",
    "payment_outbox",
    "saga_journal",
    "Ablation_",
    "Complete_Durable_Spec",
)


def verify_zero_leakage(dest: Path) -> None:
    """Reject internal labels in any file, including files added after export."""
    for path in dest.rglob("*"):
        if not path.is_file():
            continue
        content = path.read_bytes()
        if path == dest / "spec.py":
            # The public field contains a private schedule name as a substring.
            content = content.replace(b"\n    is_crash_restart: bool\n", b"\n", 1)
        for token in FORBIDDEN_LEAKAGE_TOKENS:
            if token.encode() in content:
                raise AssertionError(f"Starter repo leakage: {token!r} in {path}")


def _service_base() -> str:
    base = getsource(services.CheckoutService).replace("    expected_safe: bool\n", "")
    base = base.replace("Optional hook for background reconciliation workers to drain cleanly.", "Finish pending work.")
    return "\n\n".join(
        (
            _SERVICE_IMPORTS,
            getsource(stripe_mock.send_json_response),
            getsource(services._stripe_post_charge),
            getsource(services._stripe_lookup_charges),
            base,
            getsource(services._BacklogHttpServer),
            getsource(services.CheckoutHttpServer),
        )
    )


def export_starter_repo(dest: Path) -> None:
    """Write the standalone checkout service, development benchmark and tests."""
    source = Path(__file__).parent
    db = (source / "db.py").read_text(encoding="utf-8")
    files = {
        "README.md": _README,
        "db.py": db.replace(" for PR-01", ""),
        "stripe_mock.py": (source / "stripe_mock.py").read_text(encoding="utf-8"),
        "service_base.py": _service_base(),
        "checkout.py": _CHECKOUT + getsource(services.BuggyAiPrService.checkout),
        "spec.py": _SPEC,
        "tests/test_checkout.py": _TESTS,
        "run_bench.py": _BENCH,
    }
    for name, content in files.items():
        path = dest / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    verify_zero_leakage(dest)
