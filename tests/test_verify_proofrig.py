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
        timeout_s: int = 10,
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


if __name__ == "__main__":
    unittest.main()
