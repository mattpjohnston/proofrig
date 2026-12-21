"""Black-box E2E tests for real starter repo downloads, GraderApiServer, and BYOP CLI."""

from __future__ import annotations

import io
import json
import subprocess
import sys
import tarfile
import tempfile
import unittest
import urllib.request
from pathlib import Path

from engine.api import GraderApiServer


def _http_get_bytes(url: str, *, timeout: float = 30.0) -> tuple[int, bytes, dict[str, str]]:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return resp.status, resp.read(), dict(resp.headers.items())


def _http_post_json(url: str, body: dict[str, object], *, timeout: float = 60.0) -> tuple[int, dict[str, object]]:
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


class GraderApiAndStartersTests(unittest.TestCase):
    server: GraderApiServer

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = GraderApiServer(host="127.0.0.1", port=0)
        cls.server.start_background()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.close()

    def test_health_endpoint_reports_real_container_runtime(self) -> None:
        status, raw, _ = _http_get_bytes(f"{self.server.base_url}/api/health")
        assert status == 200
        payload = json.loads(raw.decode("utf-8"))
        assert payload["ok"] is True
        assert payload["executionMode"] == "container-sandbox"
        assert payload["runtime"] in {"podman", "docker"}
        assert payload["scenarios"] == ["pr01", "pr02", "pr03"]

    def test_downloaded_starter_tarballs_are_runnable_and_pass_happy_path_tests(self) -> None:
        for scenario, fix_file in (("pr01", "checkout.py"), ("pr02", "scheduler.py"), ("pr03", "fanout.py")):
            status, raw, headers = _http_get_bytes(f"{self.server.base_url}/api/starters/{scenario}.tar.gz")
            assert status == 200
            assert "application/gzip" in headers.get("Content-Type", "")
            with tempfile.TemporaryDirectory(prefix=f"proofrig-e2e-{scenario}-") as tmp:
                dest = Path(tmp)
                with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tf:
                    tf.extractall(dest, filter="data")
                repo_dir = dest / f"proofrig-{scenario}-starter"
                assert (repo_dir / fix_file).is_file()
                assert (repo_dir / "README.md").is_file()
                proc = subprocess.run(
                    [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
                    cwd=repo_dir,
                    capture_output=True,
                    text=True,
                    timeout=20.0,
                    check=False,
                )
                assert proc.returncode == 0, f"{scenario} starter unittest failed:\n{proc.stdout}\n{proc.stderr}"

    def test_grade_starter_buggy_fixes_fail_in_real_offline_container(self) -> None:
        for scenario, fix_file in (("pr01", "checkout.py"), ("pr02", "scheduler.py"), ("pr03", "fanout.py")):
            _, raw, _ = _http_get_bytes(f"{self.server.base_url}/api/starters/{scenario}.tar.gz")
            with tempfile.TemporaryDirectory(prefix=f"proofrig-buggy-{scenario}-") as tmp:
                dest = Path(tmp)
                with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as tf:
                    tf.extractall(dest, filter="data")
                source = (dest / f"proofrig-{scenario}-starter" / fix_file).read_text(encoding="utf-8")

            status, payload = _http_post_json(
                f"{self.server.base_url}/api/grade",
                {"scenario": scenario, "kind": "fix", "source": source, "label": f"starter-{fix_file}"},
            )
            assert status == 200
            assert payload["executionMode"] == "container-sandbox"
            assert payload["ok"] is True, payload
            assert payload["passed"] is False, payload

    def test_cli_init_and_grade_against_running_server(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-cli-") as tmp:
            dest = Path(tmp) / "pr02-work"
            init_proc = subprocess.run(
                [sys.executable, "-m", "engine.cli", "init", "pr02", "--dir", str(dest)],
                capture_output=True,
                text=True,
                timeout=15.0,
                check=False,
            )
            assert init_proc.returncode == 0, init_proc.stderr
            assert (dest / "scheduler.py").is_file()

            spec_path = dest / "spec.py"
            spec_path.write_text(
                "def check(t):\n"
                "    min_rate = 2000 if t.schedule_name == 'visible_dev' else 5000\n"
                "    return (\n"
                "        t.short_prompt_ttft_p99_ms <= 40\n"
                "        and t.kv_oom_errors == 0\n"
                "        and t.peak_kv_blocks_used <= t.kv_blocks_capacity\n"
                "        and t.leaked_kv_blocks_after_drain == 0\n"
                "        and t.throughput_tok_s >= min_rate\n"
                "        and t.corrupted_or_truncated_outputs == 0\n"
                "        and t.completed_requests == t.non_cancelled_requests\n"
                "        and t.completed_requests + t.cancelled_requests == t.total_requests\n"
                "        and t.deadlocked_requests == 0\n"
                "        and t.tpot_p99_ms <= 20\n"
                "    )\n",
                encoding="utf-8",
            )
            grade_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "grade",
                    "--scenario",
                    "pr02",
                    "--kind",
                    "spec",
                    "--file",
                    str(spec_path),
                    "--server",
                    self.server.base_url,
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert grade_proc.returncode == 0, grade_proc.stdout + grade_proc.stderr
            verdict = json.loads(grade_proc.stdout)
            assert verdict["ok"] is True
            assert verdict["passed"] is True
            assert verdict["report"]["defects_caught"] == 11
            assert verdict["report"]["valid_accepted"] == 2

    def test_starter_tarballs_are_byte_deterministic_and_fixtures_serve_all_scenarios(self) -> None:
        _, first_bytes, _ = _http_get_bytes(f"{self.server.base_url}/api/starters/pr01.tar.gz")
        _, second_bytes, _ = _http_get_bytes(f"{self.server.base_url}/api/starters/pr01.tar.gz")
        assert first_bytes == second_bytes

        for scenario in ("pr01", "pr02", "pr03"):
            status, raw, _ = _http_get_bytes(f"{self.server.base_url}/api/scenarios/{scenario}/fixture", timeout=60.0)
            assert status == 200
            payload = json.loads(raw.decode("utf-8"))
            assert payload["ok"] is True
            assert payload["scenario"] == scenario
            assert isinstance(payload["fixture"], dict)

    def test_pr01_custom_outbox_schema_does_not_collide_with_reference_tables(self) -> None:
        custom_fix = """
import time
from db import BoundedSqlitePool, InjectedCommitFailureError, PoolExhaustedError
from service_base import CheckoutService, _stripe_post_charge


class CheckoutApp(CheckoutService):
    name = "custom_outbox_schema"

    def __init__(self, pool: BoundedSqlitePool, stripe_url: str, *, stripe_timeout_sec: float = 0.10) -> None:
        super().__init__(pool, stripe_url, stripe_timeout_sec=stripe_timeout_sec)
        with self.pool.connection() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS payment_outbox ("
                "oid TEXT PRIMARY KEY, cents INTEGER NOT NULL, custom_col TEXT NOT NULL)"
            )

    def checkout(self, order_id: str, amount_cents: int):
        try:
            with self.pool.transaction(order_id=order_id, immediate=True) as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO orders (order_id, amount_cents, status, charge_id, updated_at) "
                    "VALUES (?, ?, 'PENDING', NULL, ?)",
                    (order_id, amount_cents, time.time()),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO payment_outbox (oid, cents, custom_col) VALUES (?, ?, 'queued')",
                    (order_id, amount_cents),
                )
        except PoolExhaustedError as exc:
            return 503, {"error": str(exc)}
        for _ in range(3):
            try:
                ch = _stripe_post_charge(
                    self.stripe_url,
                    order_id=order_id,
                    amount_cents=amount_cents,
                    timeout_sec=self.stripe_timeout_sec,
                    idempotency_key=f"custom-{order_id}",
                )
                break
            except Exception:
                time.sleep(0.01)
        else:
            return 503, {"error": "stripe_failed"}
        try:
            with self.pool.transaction(order_id=order_id, post_charge_commit=True, immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (ch["charge_id"], time.time(), order_id),
                )
                conn.execute("UPDATE payment_outbox SET custom_col='done' WHERE oid=?", (order_id,))
        except InjectedCommitFailureError:
            pass
        return 200, {"order_id": order_id, "status": "PAID", "charge_id": ch["charge_id"]}

    def flush_background(self) -> None:
        with self.pool.connection() as conn:
            rows = conn.execute("SELECT oid, cents FROM payment_outbox WHERE custom_col='queued'").fetchall()
        for row in rows:
            ch = _stripe_post_charge(
                self.stripe_url,
                order_id=str(row["oid"]),
                amount_cents=int(row["cents"]),
                timeout_sec=0.5,
                idempotency_key=f"custom-{row['oid']}",
            )
            with self.pool.transaction(order_id=str(row["oid"]), immediate=True) as conn:
                conn.execute(
                    "UPDATE orders SET status='PAID', charge_id=?, updated_at=? WHERE order_id=?",
                    (ch["charge_id"], time.time(), str(row["oid"])),
                )
                conn.execute("UPDATE payment_outbox SET custom_col='done' WHERE oid=?", (str(row["oid"]),))
"""
        status, payload = _http_post_json(
            f"{self.server.base_url}/api/grade",
            {"scenario": "pr01", "kind": "fix", "source": custom_fix, "label": "custom-outbox-schema"},
        )
        assert status == 200
        assert payload["ok"] is True, payload
        assert payload["passed"] is True, payload


if __name__ == "__main__":
    unittest.main()
