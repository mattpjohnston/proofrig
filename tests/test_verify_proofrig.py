"""Contract tests for `.agents/skills/verify-proofrig/scripts/verify-proofrig` and its feature docs."""

from __future__ import annotations

import argparse
import gzip
import http.server
import importlib.machinery
import importlib.util
import io
import json
import os
import signal
import stat
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SKILL_DIR = REPO_ROOT / ".agents" / "skills" / "verify-proofrig"
HELPER_SCRIPT = SKILL_DIR / "scripts" / "verify-proofrig"
FEATURES_DIR = SKILL_DIR / "features"


def _load_helper_module() -> Any:
    loader = importlib.machinery.SourceFileLoader("proofrig_verify_helper", str(HELPER_SCRIPT))
    spec = importlib.util.spec_from_loader("proofrig_verify_helper", loader)
    assert spec is not None
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def _make_gzip_tar(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz, tarfile.open(fileobj=gz, mode="w") as tf:
        for name, data in sorted(files.items()):
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def _invoke_helper_fn(fn: Any, args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    out = io.StringIO()
    err = io.StringIO()
    with mock.patch.object(sys, "stdout", out), mock.patch.object(sys, "stderr", err):
        try:
            fn(args)
        except SystemExit as exc:
            code = exc.code if isinstance(exc.code, int) else 1
        else:
            raise AssertionError("Expected verify-proofrig command to exit via SystemExit")
    return code, json.loads(out.getvalue())


class VerifyProofrigContractTests(unittest.TestCase):
    """Fast contract tests for verify-proofrig lifecycle helpers, engine-hash staleness, and feature map."""

    def test_helper_script_executable_and_cli_help_covers_all_subcommands(self) -> None:
        assert HELPER_SCRIPT.is_file()
        mode = stat.S_IMODE(HELPER_SCRIPT.stat().st_mode)
        assert mode & 0o755 == 0o755, f"Expected 0755 executable permissions on {HELPER_SCRIPT}, got {oct(mode)}"

        for argv in (
            ["--help"],
            ["launch", "--help"],
            ["doctor", "--help"],
            ["cleanup", "--help"],
            ["prep", "--help"],
            ["cli", "--help"],
            ["api", "--help"],
            ["pw", "--help"],
            ["browser", "--help"],
        ):
            proc = subprocess.run(
                [sys.executable, str(HELPER_SCRIPT), *argv],
                cwd=REPO_ROOT,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            assert proc.returncode == 0, f"verify-proofrig {argv} failed:\n{proc.stderr}"

    def test_json_assertions_jsonl_parsing_gzip_and_bounded_paths(self) -> None:
        mod = _load_helper_module()

        assert mod.parse_json_or_jsonl('{"ok": true}') == {"ok": True}
        assert mod.parse_json_or_jsonl('{"a": 1}\n{"a": 2}\n') == [{"a": 1}, {"a": 2}]
        assert mod.parse_json_or_jsonl("not json") is None

        sample = {"ok": True, "items": [{"name": "alpha"}, {"name": "beta"}], "msg": "hello world"}
        assert (
            mod.check_json_assertions(
                sample,
                ["ok=true", "items.#=2", "items.0.name=alpha", "items.1.name!=alpha", "msg~=world"],
            )
            == []
        )
        failures = mod.check_json_assertions(sample, ["ok=false", "missing.key=1", "badexpr"])
        assert len(failures) == 3

        raw_tar = _make_gzip_tar({"pkg/a.py": b"x = 1\n", "pkg/b.py": b"y = 2\n"})
        members, combined = mod.inspect_gzip_tar(raw_tar)
        assert members == ["pkg/a.py", "pkg/b.py"]
        assert b"x = 1" in combined

        with tempfile.TemporaryDirectory(prefix="proofrig-vp-bound-") as tmp:
            root = Path(tmp)
            dest = mod.bounded_dest(root, "sub/file.txt", "scratch")
            assert dest == (root / "sub" / "file.txt").resolve()
            esc_code, esc_payload = _invoke_helper_fn(
                lambda _a: mod.bounded_dest(root, "../escape.txt", "scratch"),
                argparse.Namespace(),
            )
            assert esc_code == 1
            assert esc_payload["ok"] is False
            assert "escapes" in esc_payload["error"]

    def test_engine_hash_snapshot_detects_modified_added_and_removed_files(self) -> None:
        mod = _load_helper_module()
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-eng-") as tmp:
            eng = Path(tmp) / "engine"
            (eng / "sub").mkdir(parents=True)
            (eng / "__pycache__").mkdir()
            (eng / "api.py").write_text("v = 1\n", encoding="utf-8")
            (eng / "sub" / "grader.py").write_text("g = 1\n", encoding="utf-8")
            (eng / "__pycache__" / "api.cpython-314.pyc").write_bytes(b"bytecode")
            (eng / "stale.pyc").write_bytes(b"bytecode")

            snap1 = mod.compute_engine_hashes(eng)
            assert snap1["file_count"] == 2
            assert sorted(snap1["files"]) == ["engine/api.py", "engine/sub/grader.py"]

            # Bytecode additions must not trigger staleness.
            (eng / "__pycache__" / "grader.cpython-314.pyc").write_bytes(b"more-bytecode")
            matched, diag = mod.evaluate_engine_state({"engine": snap1}, engine_root=eng)
            assert matched is True
            assert diag["unchanged"] is True
            assert diag["changed"] == {"added": [], "removed": [], "modified": []}

            # Modify, add, and remove Python files after launch.
            (eng / "api.py").write_text("v = 2\n", encoding="utf-8")
            (eng / "new_mod.py").write_text("n = 1\n", encoding="utf-8")
            (eng / "sub" / "grader.py").unlink()
            matched_after, diag_after = mod.evaluate_engine_state({"engine": snap1}, engine_root=eng)
            assert matched_after is False
            assert diag_after["unchanged"] is False
            assert diag_after["changed"] == {
                "added": ["engine/new_mod.py"],
                "removed": ["engine/sub/grader.py"],
                "modified": ["engine/api.py"],
            }

            # Missing engine snapshot in legacy state.json fails closed.
            matched_missing, diag_missing = mod.evaluate_engine_state({}, engine_root=eng)
            assert matched_missing is False
            assert diag_missing["recorded_tree_sha256"] is None

    def test_doctor_fails_when_engine_file_edited_after_launch(self) -> None:
        mod = _load_helper_module()
        archive_bytes = _make_gzip_tar({"proofrig-pr01-starter/checkout.py": b"pass\n"})

        class _StubHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path == "/api/health":
                    body = json.dumps({"ok": True, "scenarios": ["pr01", "pr02", "pr03"]}).encode("utf-8")
                    ctype = "application/json"
                elif self.path == "/api/starter/pr01":
                    body = archive_bytes
                    ctype = "application/gzip"
                else:
                    body = b"<html><body>ProofRig Would you ship this patch?</body></html>"
                    ctype = "text/html"
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: object) -> None:
                _ = (format, args)

        with tempfile.TemporaryDirectory(prefix="proofrig-vp-doc-") as tmp:
            root = Path(tmp)
            run_dir = root / "run"
            run_dir.mkdir()
            fake_engine = root / "engine"
            fake_engine.mkdir()
            (fake_engine / "api.py").write_text("VER = 1\n", encoding="utf-8")

            stub = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _StubHandler)
            port = stub.server_address[1]
            thread = threading.Thread(target=stub.serve_forever, daemon=True)
            thread.start()
            try:
                pid = os.getpid()
                st = mod.proc_stat(pid)
                assert st is not None
                fake_build = {"fresh": True, "missing": [], "stale_web": [], "bundle_sha256": "b" * 64}
                proc_rec = {"pid": pid, "pgid": st[0], "sid": st[1], "start_ticks": st[2]}
                state = {
                    "schema": "proofrig.verify_state/1",
                    "status": "ready",
                    "api_url": f"http://127.0.0.1:{port}",
                    "web_url": f"http://127.0.0.1:{port}",
                    "api_port": port,
                    "web_port": port,
                    "build": fake_build,
                    "engine": mod.compute_engine_hashes(fake_engine),
                    "processes": {"api": proc_rec, "web": proc_rec},
                }
                mod.write_state(run_dir, state)

                orig_compute = mod.compute_engine_hashes

                def _compute_for_fake(engine_root: Path | None = None) -> dict[str, Any]:
                    return orig_compute(fake_engine if engine_root is None else engine_root)

                with (
                    mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                    mock.patch.object(mod, "port_owner_pids", return_value=[pid]),
                    mock.patch.object(mod, "compute_engine_hashes", side_effect=_compute_for_fake),
                ):
                    ok_code, ok_payload = _invoke_helper_fn(mod.cmd_doctor, argparse.Namespace(run_dir=str(run_dir)))
                    assert ok_code == 0, ok_payload
                    assert ok_payload["ok"] is True
                    assert ok_payload["checks"]["engine_hashes_match"] is True

                    # Edit a Python grader file after launch -> doctor must fail closed.
                    (fake_engine / "api.py").write_text("VER = 2\n", encoding="utf-8")
                    stale_code, stale_payload = _invoke_helper_fn(
                        mod.cmd_doctor,
                        argparse.Namespace(run_dir=str(run_dir)),
                    )
                    assert stale_code == 1
                    assert stale_payload["ok"] is False
                    assert stale_payload["checks"]["engine_hashes_match"] is False
                    assert stale_payload["engine"]["changed"]["modified"] == ["engine/api.py"]
            finally:
                stub.shutdown()
                stub.server_close()
                thread.join(timeout=3.0)

    def test_verify_proofrig_feature_docs_cover_wave2_and_follow_contract(self) -> None:
        readme_text = (FEATURES_DIR / "README.md").read_text(encoding="utf-8")
        feature_files = sorted(p for p in FEATURES_DIR.glob("*.md") if p.name != "README.md")
        assert len(feature_files) >= 7

        required_headings = [
            "## Sub-features",
            "## How to get to it (user POV)",
            "## Driving it with verify-proofrig",
            "## Gotchas",
        ]
        combined_docs = ""
        for path in feature_files:
            assert f"./{path.name}" in readme_text, f"Feature file {path.name} is not linked in features/README.md"
            text = path.read_text(encoding="utf-8")
            combined_docs += "\n" + text
            positions = [text.find(heading) for heading in required_headings]
            assert all(pos != -1 for pos in positions), f"{path.name} missing required headings: {positions}"
            assert positions == sorted(positions), f"{path.name} headings out of order"
            assert '"$VERIFY"' in text, f"{path.name} missing runnable $VERIFY commands"

        for wave2_needle in (
            "harbor export",
            "harbor score",
            "/api/harbor-score",
            "inspect export-dataset",
            "inspect score",
            "--smoke-multilingual",
            "--analyze-release1",
            "--isolated-grade",
        ):
            assert wave2_needle in combined_docs, f"Missing Wave-2 coverage in verify-proofrig features: {wave2_needle}"

    def _run_launch_with_stubs(
        self,
        mod: Any,
        run_dir: Path,
        *,
        api_port: int,
        web_port: int,
        api_script: str,
        web_script: str,
        timeout_s: float = 10,
        port_free: bool = True,
    ) -> tuple[int, dict[str, Any], list[tuple[list[str], dict[str, str]]]]:
        real_popen = subprocess.Popen
        spawned: list[tuple[list[str], dict[str, str]]] = []
        archive_bytes = _make_gzip_tar({"proofrig-pr01-starter/checkout.py": b"pass\n"})
        fake_build = {"fresh": True, "missing": [], "stale_web": [], "bundle_sha256": "b" * 64}

        def _fake_popen(cmd: list[str], **kwargs: Any) -> subprocess.Popen[Any]:
            spawned.append((list(cmd), dict(kwargs.get("env") or {})))
            script = api_script if "engine.cli" in cmd else web_script
            return real_popen([sys.executable, "-c", script], **kwargs)

        def _fake_http(_method: str, url: str, **_kwargs: Any) -> tuple[int, str, bytes]:
            if url.endswith("/api/health"):
                return 200, "application/json", json.dumps({"ok": True, "scenarios": ["pr01", "pr02", "pr03"]}).encode()
            if url.endswith("/api/starter/pr01"):
                return 200, "application/gzip", archive_bytes
            return 200, "text/html", b"<html><body>ProofRig Would you ship this patch?</body></html>"

        real_spawn = mod._spawn_service

        def _spawn_checking_restore(*args: Any, **kwargs: Any) -> Any:
            before_int = signal.getsignal(signal.SIGINT)
            before_term = signal.getsignal(signal.SIGTERM)
            try:
                return real_spawn(*args, **kwargs)
            finally:
                assert signal.getsignal(signal.SIGINT) is before_int
                assert signal.getsignal(signal.SIGTERM) is before_term

        prev_int = signal.getsignal(signal.SIGINT)
        prev_term = signal.getsignal(signal.SIGTERM)
        try:
            with (
                mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                mock.patch.object(mod, "working_runtimes", return_value=[]),
                mock.patch.object(
                    mod,
                    "cleanup_sandbox_containers",
                    return_value={"run_id": "", "removed": [], "remaining": [], "errors": []},
                ),
                mock.patch.object(
                    mod, "compute_engine_hashes", return_value={"file_count": 0, "files": {}, "tree_sha256": "0" * 64}
                ),
                mock.patch.object(mod, "is_port_free", return_value=port_free),
                mock.patch.object(mod, "port_owner_pids", return_value=[os.getpid()]),
                mock.patch.object(mod, "http_request", side_effect=_fake_http),
                mock.patch.object(mod, "_spawn_service", side_effect=_spawn_checking_restore),
                mock.patch.object(mod.subprocess, "Popen", side_effect=_fake_popen),
            ):
                code, payload = _invoke_helper_fn(
                    mod.cmd_launch,
                    argparse.Namespace(
                        run_dir=str(run_dir),
                        api_port=api_port,
                        web_port=web_port,
                        timeout_s=timeout_s,
                    ),
                )
        finally:
            signal.signal(signal.SIGINT, prev_int)
            signal.signal(signal.SIGTERM, prev_term)
        return code, payload, spawned

    def test_launch_discovers_ephemeral_ports_and_removes_allocate_port(self) -> None:
        mod = _load_helper_module()
        assert not hasattr(mod, "allocate_port")
        api_script = (
            "import time\n"
            "print('ProofRig grader API listening on http://127.0.0.1:45123 (Ctrl-C to stop)', flush=True)\n"
            "time.sleep(30)\n"
        )
        web_script = (
            "import time\n"
            "print('  \\x1b[32m\\u279c\\x1b[39m  \\x1b[1mLocal\\x1b[22m:   "
            "\\x1b[36mhttp://127.0.0.1:46234/\\x1b[39m', flush=True)\n"
            "print('  Debug:   http://127.0.0.1:49999/__debug', flush=True)\n"
            "time.sleep(30)\n"
        )
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-launch0-") as tmp:
            run_dir = Path(tmp) / "run"
            code, payload, spawned = self._run_launch_with_stubs(
                mod,
                run_dir,
                api_port=0,
                web_port=0,
                api_script=api_script,
                web_script=web_script,
            )
            try:
                assert code == 0, payload
                assert payload["ok"] is True
                assert payload["status"] == "ready"
                assert payload["api_port"] == 45123
                assert payload["api_url"] == "http://127.0.0.1:45123"
                assert payload["web_port"] == 46234
                assert payload["web_url"] == "http://127.0.0.1:46234"
                assert len(spawned) == 2
                api_cmd, _api_env = spawned[0]
                web_cmd, web_env = spawned[1]
                assert api_cmd[api_cmd.index("--port") + 1] == "0"
                assert web_cmd[web_cmd.index("--port") + 1] == "0"
                assert "--strictPort" not in web_cmd
                assert web_env["PROOFRIG_GRADER_URL"] == "http://127.0.0.1:45123"
                saved = json.loads((run_dir / "state.json").read_text(encoding="utf-8"))
                assert saved["api_port"] == 45123
                assert saved["web_port"] == 46234
            finally:
                if (run_dir / "state.json").is_file():
                    clean_code, clean_payload = _invoke_helper_fn(
                        mod.cmd_cleanup,
                        argparse.Namespace(run_dir=str(run_dir)),
                    )
                    assert clean_code == 0, clean_payload

    def test_launch_explicit_ports_pass_strict_port_and_reject_collisions(self) -> None:
        mod = _load_helper_module()
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-launch-exp-") as tmp:
            root = Path(tmp)

            # 1. Explicit api_port == web_port fails before spawning any process.
            code, payload, spawned = self._run_launch_with_stubs(
                mod,
                root / "dup",
                api_port=49101,
                web_port=49101,
                api_script="import time; time.sleep(10)\n",
                web_script="import time; time.sleep(10)\n",
            )
            assert code == 1
            assert payload["ok"] is False
            assert "already in use or duplicated" in payload["error"]
            assert spawned == []

            # 2. Explicit busy port fails before spawning any process.
            code_busy, payload_busy, spawned_busy = self._run_launch_with_stubs(
                mod,
                root / "busy",
                api_port=49102,
                web_port=49103,
                api_script="import time; time.sleep(10)\n",
                web_script="import time; time.sleep(10)\n",
                port_free=False,
            )
            assert code_busy == 1
            assert payload_busy["ok"] is False
            assert "already in use" in payload_busy["error"]
            assert spawned_busy == []

            # 3. Ephemeral API binding the explicit web_port fails closed before spawning web.
            api_collides = (
                "import time\n"
                "print('ProofRig grader API listening on http://127.0.0.1:49104 (Ctrl-C to stop)', flush=True)\n"
                "time.sleep(30)\n"
            )
            code_col, payload_col, spawned_col = self._run_launch_with_stubs(
                mod,
                root / "col",
                api_port=0,
                web_port=49104,
                api_script=api_collides,
                web_script="import time; time.sleep(10)\n",
            )
            assert code_col == 1
            assert payload_col["ok"] is False
            assert "collides" in payload_col["error"]
            assert len(spawned_col) == 1
            assert json.loads((root / "col" / "state.json").read_text(encoding="utf-8"))["status"] == "failed"

            # 4. Distinct explicit ports pass --strictPort to vite preview.
            run_ok = root / "ok"
            api_ok = (
                "import time\n"
                "print('ProofRig grader API listening on http://127.0.0.1:49105 (Ctrl-C to stop)', flush=True)\n"
                "time.sleep(30)\n"
            )
            web_ok = "import time\nprint('  Local:   http://127.0.0.1:49106/', flush=True)\ntime.sleep(30)\n"
            code_ok, payload_ok, spawned_ok = self._run_launch_with_stubs(
                mod,
                run_ok,
                api_port=49105,
                web_port=49106,
                api_script=api_ok,
                web_script=web_ok,
            )
            try:
                assert code_ok == 0, payload_ok
                assert len(spawned_ok) == 2
                web_cmd, web_env = spawned_ok[1]
                assert web_cmd[web_cmd.index("--port") + 1] == "49106"
                assert "--strictPort" in web_cmd
                assert web_env["PROOFRIG_GRADER_URL"] == "http://127.0.0.1:49105"
            finally:
                if (run_ok / "state.json").is_file():
                    _invoke_helper_fn(mod.cmd_cleanup, argparse.Namespace(run_dir=str(run_ok)))

    def test_launch_handles_early_exit_with_log_tail(self) -> None:
        mod = _load_helper_module()
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-launch-exit-") as tmp:
            root = Path(tmp)

            # 1. API exits before printing its listening URL.
            run_api = root / "api-exit"
            code_api, payload_api, spawned_api = self._run_launch_with_stubs(
                mod,
                run_api,
                api_port=0,
                web_port=0,
                api_script="import sys; print('api boom line', file=sys.stderr, flush=True); sys.exit(3)\n",
                web_script="import time; time.sleep(10)\n",
            )
            assert code_api == 1
            assert payload_api["ok"] is False
            assert "api exited during startup (code 3)" in payload_api["error"]
            assert "api boom line" in payload_api["api_log"]
            assert len(spawned_api) == 1
            assert json.loads((run_api / "state.json").read_text(encoding="utf-8"))["status"] == "failed"

            # 2. Web exits before printing its Local URL after API succeeds.
            run_web = root / "web-exit"
            api_ok = (
                "import time\n"
                "print('ProofRig grader API listening on http://127.0.0.1:49107 (Ctrl-C to stop)', flush=True)\n"
                "time.sleep(30)\n"
            )
            code_web, payload_web, spawned_web = self._run_launch_with_stubs(
                mod,
                run_web,
                api_port=0,
                web_port=0,
                api_script=api_ok,
                web_script="import sys; print('web boom line', file=sys.stderr, flush=True); sys.exit(4)\n",
            )
            assert code_web == 1
            assert payload_web["ok"] is False
            assert "web exited during startup (code 4)" in payload_web["error"]
            assert "web boom line" in payload_web["web_log"]
            assert len(spawned_web) == 2
            assert json.loads((run_web / "state.json").read_text(encoding="utf-8"))["status"] == "failed"

    def test_launch_timeout_and_unexpected_bound_port_stop_started_processes(self) -> None:
        mod = _load_helper_module()
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-launch-fail-") as tmp:
            root = Path(tmp)

            # 1. API startup timeout fails cleanly and stops the API process without starting web.
            run_api_to = root / "api-timeout"
            code_api_to, payload_api_to, spawned_api_to = self._run_launch_with_stubs(
                mod,
                run_api_to,
                api_port=0,
                web_port=0,
                api_script="import time; time.sleep(30)\n",
                web_script="import time; time.sleep(30)\n",
                timeout_s=0.4,
            )
            assert code_api_to == 1
            assert payload_api_to["ok"] is False
            assert "timed out waiting for api listening URL" in payload_api_to["error"]
            assert len(spawned_api_to) == 1
            api_to_state = json.loads((run_api_to / "state.json").read_text(encoding="utf-8"))
            assert api_to_state["status"] == "failed"
            assert mod.live_managed_pids(api_to_state["processes"]["api"]) == []

            # 2. Web startup timeout fails cleanly and stops both API and web processes.
            run_web_to = root / "web-timeout"
            api_ready = (
                "import time\n"
                "print('ProofRig grader API listening on http://127.0.0.1:49108 (Ctrl-C to stop)', flush=True)\n"
                "time.sleep(30)\n"
            )
            code_web_to, payload_web_to, spawned_web_to = self._run_launch_with_stubs(
                mod,
                run_web_to,
                api_port=0,
                web_port=0,
                api_script=api_ready,
                web_script="import time; time.sleep(30)\n",
                timeout_s=2.0,
            )
            assert code_web_to == 1
            assert payload_web_to["ok"] is False
            assert "timed out waiting for web listening URL" in payload_web_to["error"]
            assert len(spawned_web_to) == 2
            web_to_state = json.loads((run_web_to / "state.json").read_text(encoding="utf-8"))
            assert web_to_state["status"] == "failed"
            assert mod.live_managed_pids(web_to_state["processes"]["api"]) == []
            assert mod.live_managed_pids(web_to_state["processes"]["web"]) == []

            # 3. API binding a different port than requested fails closed and stops the API process.
            run_api_mismatch = root / "api-mismatch"
            api_wrong = (
                "import time\n"
                "print('ProofRig grader API listening on http://127.0.0.1:49111 (Ctrl-C to stop)', flush=True)\n"
                "time.sleep(30)\n"
            )
            code_am, payload_am, spawned_am = self._run_launch_with_stubs(
                mod,
                run_api_mismatch,
                api_port=49110,
                web_port=0,
                api_script=api_wrong,
                web_script="import time; time.sleep(30)\n",
            )
            assert code_am == 1
            assert payload_am["ok"] is False
            assert "api bound port 49111, expected requested port 49110" in payload_am["error"]
            assert len(spawned_am) == 1
            am_state = json.loads((run_api_mismatch / "state.json").read_text(encoding="utf-8"))
            assert am_state["status"] == "failed"
            assert mod.live_managed_pids(am_state["processes"]["api"]) == []

            # 4. Web binding a different port than requested fails closed and stops both processes.
            run_web_mismatch = root / "web-mismatch"
            api_ok = (
                "import time\n"
                "print('ProofRig grader API listening on http://127.0.0.1:49110 (Ctrl-C to stop)', flush=True)\n"
                "time.sleep(30)\n"
            )
            web_wrong = "import time\nprint('  Local:   http://127.0.0.1:49113/', flush=True)\ntime.sleep(30)\n"
            code_wm, payload_wm, spawned_wm = self._run_launch_with_stubs(
                mod,
                run_web_mismatch,
                api_port=49110,
                web_port=49112,
                api_script=api_ok,
                web_script=web_wrong,
            )
            assert code_wm == 1
            assert payload_wm["ok"] is False
            assert "web bound unexpected or colliding port 49113" in payload_wm["error"]
            assert len(spawned_wm) == 2
            wm_state = json.loads((run_web_mismatch / "state.json").read_text(encoding="utf-8"))
            assert wm_state["status"] == "failed"
            assert mod.live_managed_pids(wm_state["processes"]["api"]) == []
            assert mod.live_managed_pids(wm_state["processes"]["web"]) == []

    def test_launch_popen_oserror_and_deferred_signal_stop_children(self) -> None:
        mod = _load_helper_module()
        real_popen = subprocess.Popen
        real_proc_stat = mod.proc_stat
        fake_build = {"fresh": True, "missing": [], "stale_web": [], "bundle_sha256": "b" * 64}
        archive_bytes = _make_gzip_tar({"proofrig-pr01-starter/checkout.py": b"pass\n"})
        api_ready = (
            "import time\n"
            "print('ProofRig grader API listening on http://127.0.0.1:49120 (Ctrl-C to stop)', flush=True)\n"
            "time.sleep(30)\n"
        )

        def _fake_http(_method: str, url: str, **_kwargs: Any) -> tuple[int, str, bytes]:
            if url.endswith("/api/health"):
                return 200, "application/json", json.dumps({"ok": True, "scenarios": ["pr01", "pr02", "pr03"]}).encode()
            if url.endswith("/api/starter/pr01"):
                return 200, "application/gzip", archive_bytes
            return 200, "text/html", b"<html><body>ProofRig Would you ship this patch?</body></html>"

        with tempfile.TemporaryDirectory(prefix="proofrig-vp-launch-sig-") as tmp:
            root = Path(tmp)

            # 1. Vite Popen raising OSError stops the already-started API process cleanly.
            run_oserr = root / "vite-oserror"

            def _popen_oserror(cmd: list[str], **kwargs: Any) -> subprocess.Popen[Any]:
                if "preview" in cmd:
                    raise OSError("vite missing")
                return real_popen([sys.executable, "-c", api_ready], **kwargs)

            prev_int, prev_term = signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)
            try:
                with (
                    mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                    mock.patch.object(mod, "working_runtimes", return_value=[]),
                    mock.patch.object(
                        mod,
                        "cleanup_sandbox_containers",
                        return_value={"run_id": "", "removed": [], "remaining": [], "errors": []},
                    ),
                    mock.patch.object(
                        mod,
                        "compute_engine_hashes",
                        return_value={"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                    ),
                    mock.patch.object(mod, "port_owner_pids", return_value=[os.getpid()]),
                    mock.patch.object(mod, "http_request", side_effect=_fake_http),
                    mock.patch.object(mod.subprocess, "Popen", side_effect=_popen_oserror),
                ):
                    code_oe, payload_oe = _invoke_helper_fn(
                        mod.cmd_launch,
                        argparse.Namespace(run_dir=str(run_oserr), api_port=0, web_port=0, timeout_s=5),
                    )
            finally:
                signal.signal(signal.SIGINT, prev_int)
                signal.signal(signal.SIGTERM, prev_term)
            assert code_oe == 1
            assert payload_oe["ok"] is False
            assert "vite missing" in payload_oe["error"]
            oe_state = json.loads((run_oserr / "state.json").read_text(encoding="utf-8"))
            assert oe_state["status"] == "failed"
            assert mod.live_managed_pids(oe_state["processes"]["api"]) == []

            # 2. SIGINT delivered between Popen and proc_stat() is deferred until registration and stops the child.
            run_sig = root / "deferred-sigint"
            sent = {"done": False}

            def _stat_sending_sigint(pid: int) -> tuple[int, int, int] | None:
                if not sent["done"]:
                    sent["done"] = True
                    os.kill(os.getpid(), signal.SIGINT)
                return real_proc_stat(pid)

            prev_int, prev_term = signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)
            try:
                with (
                    mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                    mock.patch.object(mod, "working_runtimes", return_value=[]),
                    mock.patch.object(
                        mod,
                        "cleanup_sandbox_containers",
                        return_value={"run_id": "", "removed": [], "remaining": [], "errors": []},
                    ),
                    mock.patch.object(
                        mod,
                        "compute_engine_hashes",
                        return_value={"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                    ),
                    mock.patch.object(mod, "proc_stat", side_effect=_stat_sending_sigint),
                    mock.patch.object(
                        mod.subprocess,
                        "Popen",
                        side_effect=lambda _cmd, **kw: real_popen([sys.executable, "-c", api_ready], **kw),
                    ),
                ):
                    code_sig, payload_sig = _invoke_helper_fn(
                        mod.cmd_launch,
                        argparse.Namespace(run_dir=str(run_sig), api_port=0, web_port=0, timeout_s=5),
                    )
            finally:
                signal.signal(signal.SIGINT, prev_int)
                signal.signal(signal.SIGTERM, prev_term)
            assert sent["done"] is True
            assert code_sig == 128 + signal.SIGINT
            assert payload_sig["ok"] is False
            sig_state = json.loads((run_sig / "state.json").read_text(encoding="utf-8"))
            assert sig_state["status"] == "interrupted"
            assert mod.live_managed_pids(sig_state["processes"]["api"]) == []

    def test_parse_web_port_pid_reuse_and_doctor_empty_urls(self) -> None:
        mod = _load_helper_module()
        # 1. Truncated web log line must not match until trailing slash, whitespace, or newline arrives.
        assert mod._parse_url_port("  Local:   http://127.0.0.1:462", mod._WEB_READY_RE) is None
        assert mod._parse_url_port("  Local:   http://127.0.0.1:46234/", mod._WEB_READY_RE) == 46234
        assert mod._parse_url_port("  Local:   http://127.0.0.1:46234\n", mod._WEB_READY_RE) == 46234

        # 2. Reused PGID leader with mismatched start_ticks must be rejected.
        fake_proc_dir = mock.MagicMock()
        fake_entries = [mock.MagicMock(name="5000"), mock.MagicMock(name="5001")]
        fake_entries[0].name = "5000"
        fake_entries[1].name = "5001"
        fake_proc_dir.iterdir.return_value = fake_entries

        def _fake_stat(pid: int) -> tuple[int, int, int] | None:
            return {5000: (5000, 5000, 200), 5001: (5000, 5000, 205)}.get(pid)

        with (
            mock.patch.object(mod, "proc_stat", side_effect=_fake_stat),
            mock.patch.object(mod, "Path", return_value=fake_proc_dir),
        ):
            assert mod.pgid_member_pids(5000, 100) == []
            assert mod.pgid_member_pids(5000, 200) == [5000, 5001]

        # 3. doctor emits structured failure JSON when URLs are empty after a failed ephemeral launch.
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-doc-empty-") as tmp:
            run_doc = Path(tmp) / "doctor-empty"
            run_doc.mkdir()
            fake_build = {"fresh": True, "missing": [], "stale_web": [], "bundle_sha256": "b" * 64}
            mod.write_state(
                run_doc,
                {
                    "schema": "proofrig.verify_state/1",
                    "status": "failed",
                    "api_url": "",
                    "web_url": "",
                    "api_port": 0,
                    "web_port": 0,
                    "build": fake_build,
                    "engine": {"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                    "processes": {},
                },
            )
            with (
                mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                mock.patch.object(
                    mod,
                    "compute_engine_hashes",
                    return_value={"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                ),
            ):
                doc_code, doc_payload = _invoke_helper_fn(mod.cmd_doctor, argparse.Namespace(run_dir=str(run_doc)))
            assert doc_code == 1
            assert doc_payload["ok"] is False
            assert doc_payload["checks"]["api_health_ok"] is False
            assert doc_payload["checks"]["web_root_ok"] is False
            assert doc_payload["checks"]["web_starter_proxy_ok"] is False
            assert doc_payload["api_health"]["error"] == "missing or invalid api_url"

    def test_launch_peer_exit_expired_deadline_and_vite_port_retry(self) -> None:
        mod = _load_helper_module()
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-launch-edge-") as tmp:
            root = Path(tmp)

            # 1. API crash during web URL wait fails immediately instead of hanging for web timeout.
            run_peer = root / "peer-exit"
            api_crash = (
                "import sys, time\n"
                "print('ProofRig grader API listening on http://127.0.0.1:49121 (Ctrl-C to stop)', flush=True)\n"
                "time.sleep(0.3)\n"
                "print('api crashed mid-web', file=sys.stderr, flush=True)\n"
                "sys.exit(7)\n"
            )
            code_pe, payload_pe, _ = self._run_launch_with_stubs(
                mod,
                run_peer,
                api_port=0,
                web_port=0,
                api_script=api_crash,
                web_script="import time; time.sleep(30)\n",
                timeout_s=10.0,
            )
            assert code_pe == 1
            assert payload_pe["ok"] is False
            assert "api exited during startup (code 7)" in payload_pe["error"]
            assert "api crashed mid-web" in payload_pe["api_log"]

            # 2. Expired deadline never passes readiness even when logs and HTTP return valid responses.
            log_file = root / "api.log"
            log_file.write_text("ProofRig grader API listening on http://127.0.0.1:49122 (Ctrl-C to stop)\n")
            live_proc = mock.MagicMock()
            live_proc.poll.return_value = None
            with mock.patch.object(mod.time, "monotonic", return_value=100.0):
                port, err = mod._wait_for_process_port("api", live_proc, log_file, mod._API_READY_RE, 99.0)
                assert port is None
                assert err is not None
                assert "timed out" in err
                fake_state = {
                    "api_port": 49122,
                    "api_url": "http://127.0.0.1:49122",
                    "web_port": 49123,
                    "web_url": "http://127.0.0.1:49123",
                    "processes": {"api": {"pid": 1, "pgid": 1, "start_ticks": 1}},
                }
                api_err = mod._wait_for_api_ready(fake_state, live_proc, log_file, 99.0)
                assert api_err is not None
                assert "timed out" in api_err
                web_err = mod._wait_for_web_and_bridge_ready(
                    fake_state, {"api": live_proc, "web": live_proc}, {"api": log_file, "web": log_file}, 99.0
                )
                assert web_err is not None
                assert "timed out" in web_err

            # 3. Vite --port 0 retries when Vite exits with 'Port <n> is already in use'.
            run_retry = root / "vite-retry"
            marker = root / "retried"
            api_ok = (
                "import time\n"
                "print('ProofRig grader API listening on http://127.0.0.1:49124 (Ctrl-C to stop)', flush=True)\n"
                "time.sleep(30)\n"
            )
            web_retry = (
                "import pathlib, sys, time\n"
                f"m = pathlib.Path({str(marker)!r})\n"
                "if not m.exists():\n"
                "    m.write_text('1')\n"
                "    print('Error: Port 49125 is already in use', flush=True)\n"
                "    sys.exit(1)\n"
                "print('  Local:   http://127.0.0.1:49126/', flush=True)\n"
                "time.sleep(30)\n"
            )
            code_rt, payload_rt, spawned_rt = self._run_launch_with_stubs(
                mod,
                run_retry,
                api_port=0,
                web_port=0,
                api_script=api_ok,
                web_script=web_retry,
                timeout_s=10.0,
            )
            try:
                assert code_rt == 0, payload_rt
                assert payload_rt["web_port"] == 49126
                assert len(spawned_rt) == 3
            finally:
                if (run_retry / "state.json").is_file():
                    _invoke_helper_fn(mod.cmd_cleanup, argparse.Namespace(run_dir=str(run_retry)))

    def test_stop_unregistered_proc_and_log_close_error(self) -> None:
        mod = _load_helper_module()
        real_popen = subprocess.Popen
        fake_build = {"fresh": True, "missing": [], "stale_web": [], "bundle_sha256": "b" * 64}
        api_ready = (
            "import time\n"
            "print('ProofRig grader API listening on http://127.0.0.1:49130 (Ctrl-C to stop)', flush=True)\n"
            "time.sleep(30)\n"
        )

        # 1. _stop_unregistered_proc terminates a live child process.
        unreg = real_popen([sys.executable, "-c", "import time; time.sleep(30)"], start_new_session=True)
        assert unreg.poll() is None
        mod._stop_unregistered_proc(unreg)
        assert unreg.poll() is not None

        # 2. Log-file close() OSError right after Popen stops the just-spawned process.
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-codex2a-") as tmp:
            run_close = Path(tmp) / "log-close-err"
            spawned_close: list[subprocess.Popen[Any]] = []
            real_open = Path.open

            class _FailCloseFile:
                def __init__(self, inner: Any) -> None:
                    self._inner = inner

                def fileno(self) -> int:
                    return self._inner.fileno()

                def close(self) -> None:
                    self._inner.close()
                    raise OSError("disk close error")

                def __getattr__(self, attr: str) -> Any:
                    return getattr(self._inner, attr)

            def _open_wrap(self_path: Path, *args: Any, **kwargs: Any) -> Any:
                fh = real_open(self_path, *args, **kwargs)
                return _FailCloseFile(fh) if self_path.name == "api.log" and args and args[0] == "wb" else fh

            def _popen_cap(_cmd: list[str], **kw: Any) -> subprocess.Popen[Any]:
                p = real_popen([sys.executable, "-c", api_ready], **kw)
                spawned_close.append(p)
                return p

            prev_int, prev_term = signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)
            try:
                with (
                    mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                    mock.patch.object(mod, "working_runtimes", return_value=[]),
                    mock.patch.object(
                        mod,
                        "cleanup_sandbox_containers",
                        return_value={"run_id": "", "removed": [], "remaining": [], "errors": []},
                    ),
                    mock.patch.object(
                        mod,
                        "compute_engine_hashes",
                        return_value={"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                    ),
                    mock.patch.object(Path, "open", new=_open_wrap),
                    mock.patch.object(mod.subprocess, "Popen", side_effect=_popen_cap),
                ):
                    c_err, p_err = _invoke_helper_fn(
                        mod.cmd_launch, argparse.Namespace(run_dir=str(run_close), api_port=0, web_port=0, timeout_s=5)
                    )
            finally:
                signal.signal(signal.SIGINT, prev_int)
                signal.signal(signal.SIGTERM, prev_term)
            assert c_err == 1
            assert "disk close error" in p_err["error"]
            assert len(spawned_close) == 1
            assert spawned_close[0].poll() is not None

    def test_final_write_state_error_stops_started_services(self) -> None:
        mod = _load_helper_module()
        real_popen = subprocess.Popen
        real_write_state = mod.write_state
        fake_build = {"fresh": True, "missing": [], "stale_web": [], "bundle_sha256": "b" * 64}
        archive_bytes = _make_gzip_tar({"proofrig-pr01-starter/checkout.py": b"pass\n"})
        api_ready = (
            "import time\n"
            "print('ProofRig grader API listening on http://127.0.0.1:49130 (Ctrl-C to stop)', flush=True)\n"
            "time.sleep(30)\n"
        )
        web_ready = "import time\nprint('  Local:   http://127.0.0.1:49131/', flush=True)\ntime.sleep(30)\n"

        def _fake_http(_method: str, url: str, **_kwargs: Any) -> tuple[int, str, bytes]:
            if url.endswith("/api/health"):
                return 200, "application/json", json.dumps({"ok": True, "scenarios": ["pr01", "pr02", "pr03"]}).encode()
            if url.endswith("/api/starter/pr01"):
                return 200, "application/gzip", archive_bytes
            return 200, "text/html", b"<html><body>ProofRig Would you ship this patch?</body></html>"

        with tempfile.TemporaryDirectory(prefix="proofrig-vp-codex2aa-") as tmp:
            run_ws = Path(tmp) / "final-write-err"

            def _fail_ready_write(rd: Path, st: dict[str, Any]) -> None:
                if st.get("status") == "ready":
                    raise OSError("final state write failed")
                real_write_state(rd, st)

            prev_int, prev_term = signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)
            try:
                with (
                    mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                    mock.patch.object(mod, "working_runtimes", return_value=[]),
                    mock.patch.object(
                        mod,
                        "cleanup_sandbox_containers",
                        return_value={"run_id": "", "removed": [], "remaining": [], "errors": []},
                    ),
                    mock.patch.object(
                        mod,
                        "compute_engine_hashes",
                        return_value={"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                    ),
                    mock.patch.object(mod, "port_owner_pids", return_value=[os.getpid()]),
                    mock.patch.object(mod, "http_request", side_effect=_fake_http),
                    mock.patch.object(mod, "write_state", side_effect=_fail_ready_write),
                    mock.patch.object(
                        mod.subprocess,
                        "Popen",
                        side_effect=lambda cmd, **kw: real_popen(
                            [sys.executable, "-c", api_ready if "engine.cli" in cmd else web_ready], **kw
                        ),
                    ),
                ):
                    c_ws, p_ws = _invoke_helper_fn(
                        mod.cmd_launch, argparse.Namespace(run_dir=str(run_ws), api_port=0, web_port=0, timeout_s=5)
                    )
            finally:
                signal.signal(signal.SIGINT, prev_int)
                signal.signal(signal.SIGTERM, prev_term)
            assert c_ws == 1
            assert "final state write failed" in p_ws["error"]
            ws_state = json.loads((run_ws / "state.json").read_text(encoding="utf-8"))
            assert ws_state["status"] == "failed"
            assert mod.live_managed_pids(ws_state["processes"]["api"]) == []
            assert mod.live_managed_pids(ws_state["processes"]["web"]) == []

    def test_deadline_enforcement_across_checks_and_spawn(self) -> None:
        mod = _load_helper_module()
        archive_bytes = _make_gzip_tar({"proofrig-pr01-starter/checkout.py": b"pass\n"})

        def _fake_http(_method: str, url: str, **_kwargs: Any) -> tuple[int, str, bytes]:
            if url.endswith("/api/health"):
                return 200, "application/json", json.dumps({"ok": True, "scenarios": ["pr01", "pr02", "pr03"]}).encode()
            if url.endswith("/api/starter/pr01"):
                return 200, "application/gzip", archive_bytes
            return 200, "text/html", b"<html><body>ProofRig Would you ship this patch?</body></html>"

        with mock.patch.object(mod.time, "monotonic", return_value=10.0):
            assert abs(float(mod._remaining_timeout(10.01, 2.5)) - 0.01) < 1e-6
            assert mod._remaining_timeout(10.0, 2.5) is None

        with tempfile.TemporaryDirectory(prefix="proofrig-vp-codex2b-") as tmp:
            root = Path(tmp)
            clock = {"now": 10.0}

            def _slow_owners(_port: int, _rec: dict[str, Any]) -> list[int]:
                clock["now"] = 20.0
                return [os.getpid()]

            log_file = root / "slow.log"
            log_file.write_text("ok\n")
            live_proc = mock.MagicMock()
            live_proc.poll.return_value = None
            fake_state = {
                "api_port": 49130,
                "api_url": "http://127.0.0.1:49130",
                "web_port": 49131,
                "web_url": "http://127.0.0.1:49131",
                "processes": {
                    "api": {"pid": 1, "pgid": 1, "start_ticks": 1},
                    "web": {"pid": 2, "pgid": 2, "start_ticks": 2},
                },
            }
            with (
                mock.patch.object(mod.time, "monotonic", side_effect=lambda: clock["now"]),
                mock.patch.object(mod, "http_request", side_effect=_fake_http),
                mock.patch.object(mod, "port_owner_pids", side_effect=_slow_owners),
            ):
                api_slow_err = mod._wait_for_api_ready(fake_state, live_proc, log_file, 15.0)
                assert api_slow_err is not None
                assert "timed out" in api_slow_err
                clock["now"] = 10.0
                web_slow_err = mod._wait_for_web_and_bridge_ready(
                    fake_state, {"api": live_proc, "web": live_proc}, {"api": log_file, "web": log_file}, 15.0
                )
                assert web_slow_err is not None
                assert "timed out" in web_slow_err

                clock["now"] = 10.0

                def _slow_bridge_http(_method: str, url: str, **_kwargs: Any) -> tuple[int, str, bytes]:
                    if url.endswith("/api/starter/pr01"):
                        clock["now"] = 20.0
                        return 200, "application/gzip", archive_bytes
                    return 200, "text/html", b"<html><body>ProofRig Would you ship this patch?</body></html>"

                with (
                    mock.patch.object(mod, "http_request", side_effect=_slow_bridge_http),
                    mock.patch.object(mod, "port_owner_pids", return_value=[os.getpid()]),
                ):
                    bridge_slow_err = mod._wait_for_web_and_bridge_ready(
                        fake_state, {"api": live_proc, "web": live_proc}, {"api": log_file, "web": log_file}, 15.0
                    )
                assert bridge_slow_err is not None
                assert "web=True, bridge=False" in bridge_slow_err

    def test_spawn_service_deadline_and_signal_restore(self) -> None:
        mod = _load_helper_module()
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-spawn-sig-") as tmp:
            root = Path(tmp)
            log_file = root / "slow.log"
            log_file.write_text("ok\n")
            real_open = Path.open
            clock = {"now": 10.0}
            spawn_calls: list[list[str]] = []

            def _slow_open(self_path: Path, *args: Any, **kwargs: Any) -> Any:
                if self_path.name == "web.log" and args and args[0] == "wb":
                    clock["now"] = 20.0
                return real_open(self_path, *args, **kwargs)

            prev_int = signal.getsignal(signal.SIGINT)
            prev_term = signal.getsignal(signal.SIGTERM)
            try:
                with (
                    mock.patch.object(mod.time, "monotonic", side_effect=lambda: clock["now"]),
                    mock.patch.object(Path, "open", new=_slow_open),
                    mock.patch.object(
                        mod.subprocess, "Popen", side_effect=lambda cmd, **_kw: spawn_calls.append(list(cmd))
                    ),
                ):
                    sc, sp = _invoke_helper_fn(
                        lambda _a: mod._spawn_service(
                            "web",
                            ["vite", "preview"],
                            root,
                            {},
                            run_dir=root,
                            state={"processes": {}},
                            procs={},
                            logs={"api": log_file, "web": root / "web.log"},
                            stop_all=lambda _s: None,
                            on_signal=lambda _s, _f: None,
                            deadline=15.0,
                        ),
                        argparse.Namespace(),
                    )
                assert signal.getsignal(signal.SIGINT) is prev_int
                assert signal.getsignal(signal.SIGTERM) is prev_term
            finally:
                signal.signal(signal.SIGINT, prev_int)
                signal.signal(signal.SIGTERM, prev_term)
            assert sc == 1
            assert "timed out before starting web" in sp["error"]
            assert spawn_calls == []

    def test_malformed_urls_rejected_by_doctor_and_api(self) -> None:
        mod = _load_helper_module()
        fake_build = {"fresh": True, "missing": [], "stale_web": [], "bundle_sha256": "b" * 64}
        with tempfile.TemporaryDirectory(prefix="proofrig-vp-badurl-") as tmp:
            root = Path(tmp)
            # Place control and DEL chars in path position so urlparse alone accepts them.
            for idx, bad_url in enumerate(
                (
                    "http://[",
                    "http://127.0.0.1:bad",
                    "http://a b:80",
                    "http://127.0.0.1:80\n",
                    "http://127.0.0.1:80/a\x7fb",
                    "http://127.0.0.1:80/a\x00b",
                    "http://127.0.0.1:80/a\x07b",
                    "http://127.0.0.1:80/a\x1bb",
                    "http://127.0.0.1:80/a\tb",
                    "http://127.0.0.1:80/a\rb",
                )
            ):
                run_bad = root / f"bad-url-{idx}"
                run_bad.mkdir()
                mod.write_state(
                    run_bad,
                    {
                        "schema": "proofrig.verify_state/1",
                        "status": "failed",
                        "api_url": bad_url,
                        "web_url": bad_url,
                        "api_port": 8787,
                        "web_port": 4173,
                        "build": fake_build,
                        "engine": {"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                        "processes": {},
                    },
                )
                with (
                    mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                    mock.patch.object(
                        mod,
                        "compute_engine_hashes",
                        return_value={"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                    ),
                    mock.patch.object(
                        mod, "http_request", side_effect=AssertionError(f"http_request called for {bad_url!r}")
                    ),
                ):
                    dc, dp = _invoke_helper_fn(mod.cmd_doctor, argparse.Namespace(run_dir=str(run_bad)))
                    ac, ap = _invoke_helper_fn(
                        mod.cmd_api,
                        argparse.Namespace(run_dir=str(run_bad), target="api", path="/api/health"),
                    )
                assert dc == 1
                assert dp["ok"] is False
                assert dp["checks"]["api_health_ok"] is False
                assert dp["api_health"]["error"] == "missing or invalid api_url"
                assert ac == 1
                assert ap["ok"] is False
                assert "invalid api_url" in ap["error"]

    def test_pre_stat_vite_port_in_use_retry_succeeds(self) -> None:
        mod = _load_helper_module()
        real_popen = subprocess.Popen
        real_proc_stat = mod.proc_stat
        fake_build = {"fresh": True, "missing": [], "stale_web": [], "bundle_sha256": "b" * 64}
        archive_bytes = _make_gzip_tar({"proofrig-pr01-starter/checkout.py": b"pass\n"})
        api_ready = (
            "import time\n"
            "print('ProofRig grader API listening on http://127.0.0.1:49130 (Ctrl-C to stop)', flush=True)\n"
            "time.sleep(30)\n"
        )
        web_ready = "import time\nprint('  Local:   http://127.0.0.1:49131/', flush=True)\ntime.sleep(30)\n"

        def _fake_http(_method: str, url: str, **_kwargs: Any) -> tuple[int, str, bytes]:
            if url.endswith("/api/health"):
                return 200, "application/json", json.dumps({"ok": True, "scenarios": ["pr01", "pr02", "pr03"]}).encode()
            if url.endswith("/api/starter/pr01"):
                return 200, "application/gzip", archive_bytes
            return 200, "text/html", b"<html><body>ProofRig Would you ship this patch?</body></html>"

        with tempfile.TemporaryDirectory(prefix="proofrig-vp-codex2c-") as tmp:
            run_pre_retry = Path(tmp) / "pre-stat-retry"
            stat_calls = {"web_first": True}
            pre_retry_pids: dict[str, int] = {}
            web_count = {"n": 0}

            def _pre_stat_mock(pid: int) -> tuple[int, int, int] | None:
                if stat_calls["web_first"] and pid == pre_retry_pids.get("web1"):
                    stat_calls["web_first"] = False
                    return None
                return real_proc_stat(pid)

            def _popen_pre_retry(cmd: list[str], **kw: Any) -> subprocess.Popen[Any]:
                if "engine.cli" in cmd:
                    return real_popen([sys.executable, "-c", api_ready], **kw)
                web_count["n"] += 1
                if web_count["n"] == 1:
                    fail_src = "import sys; print('Port 49200 is already in use', flush=True); sys.exit(1)"
                    p = real_popen([sys.executable, "-c", fail_src], **kw)
                    pre_retry_pids["web1"] = p.pid
                    p.wait(timeout=2.0)
                    return p
                return real_popen([sys.executable, "-c", web_ready], **kw)

            prev_int, prev_term = signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)
            try:
                with (
                    mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                    mock.patch.object(mod, "working_runtimes", return_value=[]),
                    mock.patch.object(
                        mod,
                        "cleanup_sandbox_containers",
                        return_value={"run_id": "", "removed": [], "remaining": [], "errors": []},
                    ),
                    mock.patch.object(
                        mod,
                        "compute_engine_hashes",
                        return_value={"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                    ),
                    mock.patch.object(mod, "port_owner_pids", return_value=[os.getpid()]),
                    mock.patch.object(mod, "http_request", side_effect=_fake_http),
                    mock.patch.object(mod, "proc_stat", side_effect=_pre_stat_mock),
                    mock.patch.object(mod.subprocess, "Popen", side_effect=_popen_pre_retry),
                ):
                    c_pr, p_pr = _invoke_helper_fn(
                        mod.cmd_launch,
                        argparse.Namespace(run_dir=str(run_pre_retry), api_port=0, web_port=0, timeout_s=10),
                    )
            finally:
                signal.signal(signal.SIGINT, prev_int)
                signal.signal(signal.SIGTERM, prev_term)
            try:
                assert c_pr == 0, p_pr
                assert web_count["n"] == 2
                assert p_pr["web_port"] == 49131
            finally:
                if (run_pre_retry / "state.json").is_file():
                    _invoke_helper_fn(mod.cmd_cleanup, argparse.Namespace(run_dir=str(run_pre_retry)))

    def test_vite_port_in_use_stops_after_three_spawns(self) -> None:
        mod = _load_helper_module()
        real_popen = subprocess.Popen
        fake_build = {"fresh": True, "missing": [], "stale_web": [], "bundle_sha256": "b" * 64}
        api_ready = (
            "import time\n"
            "print('ProofRig grader API listening on http://127.0.0.1:49130 (Ctrl-C to stop)', flush=True)\n"
            "time.sleep(30)\n"
        )

        def _fake_http(_method: str, url: str, **_kwargs: Any) -> tuple[int, str, bytes]:
            if url.endswith("/api/health"):
                return 200, "application/json", json.dumps({"ok": True, "scenarios": ["pr01", "pr02", "pr03"]}).encode()
            return 200, "text/html", b""

        with tempfile.TemporaryDirectory(prefix="proofrig-vp-codex2d-") as tmp:
            run_exhaust = Path(tmp) / "exhaust-retry"
            exhaust_count = {"n": 0}

            def _popen_exhaust(cmd: list[str], **kw: Any) -> subprocess.Popen[Any]:
                if "engine.cli" in cmd:
                    return real_popen([sys.executable, "-c", api_ready], **kw)
                exhaust_count["n"] += 1
                fail_src = "import sys; print('Port 49200 is already in use', flush=True); sys.exit(1)"
                p = real_popen([sys.executable, "-c", fail_src], **kw)
                p.wait(timeout=2.0)
                return p

            prev_int, prev_term = signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)
            try:
                with (
                    mock.patch.object(mod, "check_build_freshness", return_value=fake_build),
                    mock.patch.object(mod, "working_runtimes", return_value=[]),
                    mock.patch.object(
                        mod,
                        "cleanup_sandbox_containers",
                        return_value={"run_id": "", "removed": [], "remaining": [], "errors": []},
                    ),
                    mock.patch.object(
                        mod,
                        "compute_engine_hashes",
                        return_value={"file_count": 0, "files": {}, "tree_sha256": "0" * 64},
                    ),
                    mock.patch.object(mod, "port_owner_pids", return_value=[os.getpid()]),
                    mock.patch.object(mod, "http_request", side_effect=_fake_http),
                    mock.patch.object(mod.subprocess, "Popen", side_effect=_popen_exhaust),
                ):
                    c_ex, p_ex = _invoke_helper_fn(
                        mod.cmd_launch,
                        argparse.Namespace(run_dir=str(run_exhaust), api_port=0, web_port=0, timeout_s=10),
                    )
            finally:
                signal.signal(signal.SIGINT, prev_int)
                signal.signal(signal.SIGTERM, prev_term)
            assert c_ex == 1
            assert p_ex["ok"] is False
            assert exhaust_count["n"] == 3
            ex_state = json.loads((run_exhaust / "state.json").read_text(encoding="utf-8"))
            assert mod.live_managed_pids(ex_state["processes"]["api"]) == []


if __name__ == "__main__":
    unittest.main()
