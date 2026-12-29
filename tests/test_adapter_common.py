"""Unit tests for shared adapter and public-release helpers in `engine.adapter_common`."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from engine import harbor_adapter, public_release
from engine.adapter_common import (
    all_forbidden_leak_tokens,
    apply_diff_to_workspace,
    extract_schedule_metrics,
    format_failure_summary,
    load_handoff_payload,
    read_regular_file_nofollow,
    sanitize_text,
    validate_target_bytes,
    verify_workspace_clean_of_symlinks,
)
from engine.pack import SCENARIO_PACK_SPECS, get_scenario_pack_spec, scenario_implementations
from engine.sandbox.runtime import MAX_SUBMISSION_BYTES, IsolatedScenarioId, SandboxValidationError


class AdapterCommonTests(unittest.TestCase):
    def test_sanitize_text_strips_controls_and_truncates(self) -> None:
        assert sanitize_text("  a\x00b\tc\nd\x7f  ") == "a b c d"
        assert sanitize_text("abcdefghij", 7) == "abcd..."
        assert sanitize_text("abcdefghij", 3) == "abc"

    def test_extract_schedule_metrics_fix_spec_and_fallback(self) -> None:
        fix_rec = {
            "track": "fix",
            "status": "completed",
            "passed": False,
            "tamper_findings": ["bad"],
            "starter_tests": {"ran": True, "passed": False},
            "verifier_telemetry": {
                "report": {
                    "kind": "fix",
                    "schedules": [
                        {"schedule": "s1", "passed": True},
                        {"schedule": "s2", "passed": False},
                    ],
                }
            },
        }
        assert extract_schedule_metrics(fix_rec) == (1, 2, 3, ["s2"])

        spec_rec = {
            "track": "spec",
            "status": "completed",
            "passed": False,
            "tamper_findings": [],
            "starter_tests": {"ran": False, "passed": False},
            "verifier_telemetry": {
                "report": {
                    "kind": "spec",
                    "defects_caught": 2,
                    "defects_total": 3,
                    "valid_accepted": 1,
                    "valid_total": 1,
                    "false_approvals": ["d3"],
                    "false_rejections": [],
                    "consistent": False,
                }
            },
        }
        assert extract_schedule_metrics(spec_rec) == (3, 4, 2, ["d3", "inconsistent"])
        assert extract_schedule_metrics({"status": "completed", "passed": False}) == (0, 0, 1, [])
        assert extract_schedule_metrics({"status": "incomplete", "passed": False}) == (0, 0, 0, [])

    def test_format_failure_summary_variants(self) -> None:
        rec = {"primary_code": "A3", "track": "fix"}
        assert (
            format_failure_summary(
                rec,
                scenario_id="PR-01",
                passed_sched=1,
                total_sched=2,
                failed_schedules=["s2"],
            )
            == "ProofRig PR-01 failed (A3, 1/2 schedules; failed: s2)"
        )
        assert (
            format_failure_summary(
                rec,
                scenario_id="PR-01",
                passed_sched=1,
                total_sched=2,
                failed_schedules=["s2"],
                include_schedules_word=False,
            )
            == "ProofRig PR-01 failed (A3, 1/2; failed: s2)"
        )
        assert (
            format_failure_summary(
                {"primary_code": "A2", "track": "spec"},
                scenario_id="PR-01",
                passed_sched=1,
                total_sched=2,
                failed_schedules=["m1"],
            )
            == "ProofRig PR-01 spec failed (A2, 1/2; failed: m1)"
        )
        assert (
            format_failure_summary(
                {"primary_code": "A1", "track": "fix"},
                scenario_id="PR-01",
                passed_sched=0,
                total_sched=0,
                failed_schedules=[],
            )
            == "ProofRig PR-01 failed protected starter tests (A1)"
        )
        assert (
            format_failure_summary(
                {"primary_code": "A6", "track": "fix", "tamper_findings": ["tamper!"]},
                scenario_id="PR-01",
                passed_sched=0,
                total_sched=0,
                failed_schedules=[],
            )
            == "ProofRig PR-01 failed (A6): tamper!"
        )
        assert (
            format_failure_summary(
                {"primary_code": "A4", "track": "fix", "verifier_telemetry": {"error": "boom"}},
                scenario_id="PR-01",
                passed_sched=0,
                total_sched=0,
                failed_schedules=[],
            )
            == "ProofRig PR-01 failed (A4): boom"
        )

    def test_validate_target_bytes_and_read_nofollow(self) -> None:
        assert validate_target_bytes(b"   ", "target.py") == (b"   ", None, False)
        assert validate_target_bytes(b"   ", "target.py", reject_empty=True) == (
            None,
            "target file 'target.py' is empty",
            False,
        )
        assert validate_target_bytes(b"a\x00b", "target.py") == (
            None,
            "target file 'target.py' contains NUL bytes",
            True,
        )
        assert validate_target_bytes(b"\xff", "target.py") == (
            None,
            "target file 'target.py' is not valid UTF-8",
            False,
        )
        oversize = b"x" * (MAX_SUBMISSION_BYTES + 1)
        assert validate_target_bytes(oversize, "target.py") == (
            None,
            f"target file 'target.py' exceeds {MAX_SUBMISSION_BYTES} byte limit",
            False,
        )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            regular = root / "ok.py"
            regular.write_bytes(b"x = 1\n")
            assert read_regular_file_nofollow(regular, "ok.py") == (b"x = 1\n", None, False)

            empty = root / "empty.py"
            empty.write_bytes(b"\n")
            assert read_regular_file_nofollow(empty, "empty.py", reject_empty=True) == (
                None,
                "target file 'empty.py' is empty",
                False,
            )

            link = root / "link.py"
            link.symlink_to(regular)
            raw, err, is_tamper = read_regular_file_nofollow(link, "link.py")
            assert raw is None
            assert err is not None
            assert is_tamper is True

            subdir = root / "dir.py"
            subdir.mkdir()
            assert read_regular_file_nofollow(subdir, "dir.py") == (
                None,
                "target file 'dir.py' is not a regular file",
                True,
            )

            oversized_stat = os.stat_result((stat.S_IFREG | 0o644, 0, 0, 1, 0, 0, MAX_SUBMISSION_BYTES + 1, 0, 0, 0))
            with (
                mock.patch("engine.adapter_common.os.fstat", return_value=oversized_stat),
                mock.patch(
                    "engine.adapter_common.os.fdopen",
                    side_effect=AssertionError("must not read file exceeding fstat size cap"),
                ),
            ):
                assert read_regular_file_nofollow(regular, "ok.py") == (
                    None,
                    f"target file 'ok.py' exceeds {MAX_SUBMISSION_BYTES} byte limit",
                    False,
                )

            exact_payload = b"x" * MAX_SUBMISSION_BYTES
            exact = root / "exact.py"
            exact.write_bytes(exact_payload)
            assert read_regular_file_nofollow(exact, "exact.py") == (exact_payload, None, False)

            grown = root / "grown.py"
            grown.write_bytes(b"x" * (MAX_SUBMISSION_BYTES + 1))
            exact_stat = os.stat_result((stat.S_IFREG | 0o644, 0, 0, 1, 0, 0, MAX_SUBMISSION_BYTES, 0, 0, 0))
            with mock.patch("engine.adapter_common.os.fstat", return_value=exact_stat):
                assert read_regular_file_nofollow(grown, "grown.py") == (
                    None,
                    f"target file 'grown.py' exceeds {MAX_SUBMISSION_BYTES} byte limit",
                    False,
                )

    def test_verify_workspace_clean_of_symlinks_rejects_violations(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            target = ws / "app.py"
            target.write_text("value = 1\n", encoding="utf-8")

            link = ws / "escape.py"
            link.symlink_to(target)
            assert verify_workspace_clean_of_symlinks(ws) == "patch created forbidden symlink: escape.py"
            link.unlink()

            git_dir = ws / ".git"
            git_dir.mkdir()
            assert verify_workspace_clean_of_symlinks(ws) == "patch created forbidden .git entry: .git"
            git_dir.rmdir()

            outside = root / "outside.py"
            outside.write_text("x = 0\n", encoding="utf-8")
            real_resolve = Path.resolve

            def fake_resolve(path_obj: Path, strict: bool = False) -> Path:
                if path_obj == target:
                    return outside
                return real_resolve(path_obj, strict=strict)

            with mock.patch.object(Path, "resolve", fake_resolve):
                assert verify_workspace_clean_of_symlinks(ws) == "patch escaped workspace root: app.py"

            mcp = ws / ".MCP.JSON"
            mcp.write_text("{}", encoding="utf-8")
            assert verify_workspace_clean_of_symlinks(ws) is None
            assert (
                verify_workspace_clean_of_symlinks(ws, reject_mcp_json=True)
                == "patch created forbidden .mcp.json entry: .MCP.JSON"
            )

    def test_apply_diff_to_workspace_isolates_git_and_checks_cleanliness(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp) / "ws"
            ws.mkdir()
            target = ws / "app.py"
            target.write_text("value = 1\n", encoding="utf-8")
            diff = "--- a/app.py\n+++ b/app.py\n@@ -1 +1 @@\n-value = 1\n+value = 2"

            def reject(_diff: str, *, scenario: IsolatedScenarioId | None = None) -> str | None:
                return f"blocked:{scenario}"

            def allow(_diff: str, *, scenario: IsolatedScenarioId | None = None) -> str | None:
                del scenario
                return None

            assert apply_diff_to_workspace(ws, scenario="pr01", diff_raw=diff, validate_diff=reject) == "blocked:pr01"
            assert target.read_text(encoding="utf-8") == "value = 1\n"

            captured: dict[str, object] = {}

            def fake_run(
                cmd: list[str],
                *,
                input: bytes,
                cwd: Path,
                env: dict[str, str],
                capture_output: bool,
                timeout: float,
                check: bool,
            ) -> subprocess.CompletedProcess[bytes]:
                captured["cmd"] = cmd
                captured["input"] = input
                captured["cwd"] = cwd
                captured["env"] = env
                captured["capture_output"] = capture_output
                captured["timeout"] = timeout
                captured["check"] = check
                return subprocess.CompletedProcess(cmd, 0, b"", b"")

            with (
                mock.patch.dict(os.environ, {"PROOFRIG_TEST_SECRET": "do-not-leak"}),
                mock.patch("engine.adapter_common.subprocess.run", side_effect=fake_run),
            ):
                assert apply_diff_to_workspace(ws, scenario="pr01", diff_raw=diff, validate_diff=allow) is None

            env = captured["env"]
            assert isinstance(env, dict)
            assert env == {
                "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
                "HOME": str(ws.parent),
                "TMPDIR": str(ws.parent),
                "LC_ALL": "C.UTF-8",
                "LANG": "C.UTF-8",
                "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_CONFIG_GLOBAL": "/dev/null",
                "GIT_CEILING_DIRECTORIES": str(ws.parent),
                "GIT_TERMINAL_PROMPT": "0",
            }
            assert captured["cmd"] == ["git", "apply", "--whitespace=nowarn", "-"]
            assert captured["cwd"] == ws
            assert captured["timeout"] == 20.0
            assert captured["capture_output"] is True
            assert captured["check"] is False
            assert "PROOFRIG_TEST_SECRET" not in env
            assert captured["input"] == (diff + "\n").encode("utf-8")

            bad_diff = "--- a/app.py\n+++ b/app.py\n@@ -1 +1 @@\n-missing\n+value = 2\n"
            apply_err = apply_diff_to_workspace(ws, scenario="pr01", diff_raw=bad_diff, validate_diff=allow)
            assert apply_err is not None
            assert apply_err.startswith("git apply failed (")

            mcp_diff = "--- /dev/null\n+++ b/.MCP.JSON\n@@ -0,0 +1 @@\n+{}\n"
            assert (
                apply_diff_to_workspace(
                    ws,
                    scenario="pr01",
                    diff_raw=mcp_diff,
                    validate_diff=allow,
                    reject_mcp_json=True,
                )
                == "patch created forbidden .mcp.json entry: .MCP.JSON"
            )
            (ws / ".MCP.JSON").unlink()

            symlink_diff = (
                "diff --git a/post_link.py b/post_link.py\n"
                "new file mode 120000\n"
                "--- /dev/null\n"
                "+++ b/post_link.py\n"
                "@@ -0,0 +1 @@\n"
                "+app.py\n"
                "\\ No newline at end of file\n"
            )
            assert (
                apply_diff_to_workspace(ws, scenario="pr01", diff_raw=symlink_diff, validate_diff=allow)
                == "patch created forbidden symlink: post_link.py"
            )
            (ws / "post_link.py").unlink()

            assert apply_diff_to_workspace(ws, scenario="pr01", diff_raw=diff, validate_diff=allow) is None
            assert target.read_text(encoding="utf-8") == "value = 2\n"

    def test_load_handoff_payload_and_forbidden_tokens(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = root / "handoff.json"
            manifest.write_text(
                json.dumps({"scenario": "PR-01", "track": "fix", "diff": "", "work_dir": str(root)}),
                encoding="utf-8",
            )
            assert load_handoff_payload(manifest) == ("pr01", "checkout.py", "", str(root))

            manifest.write_text(
                json.dumps({"scenario": "PR-01", "track": "spec", "diff": "", "work_dir": str(root)}),
                encoding="utf-8",
            )
            expected_spec_target = get_scenario_pack_spec("pr01").spec_target_file
            assert load_handoff_payload(manifest) == ("pr01", expected_spec_target, "", str(root))

            link = root / "handoff-link.json"
            link.symlink_to(manifest)
            invalid_targets: list[Path] = [link]
            for idx, payload in enumerate(
                (
                    ["not-an-object"],
                    {"scenario": "pr01", "track": "invalid", "diff": "", "work_dir": ""},
                    {"scenario": "pr01", "track": "fix", "diff": 123, "work_dir": ""},
                )
            ):
                bad = root / f"bad-{idx}.json"
                bad.write_text(json.dumps(payload), encoding="utf-8")
                invalid_targets.append(bad)

            for bad_path in invalid_targets:
                try:
                    load_handoff_payload(bad_path)
                except SandboxValidationError:
                    pass
                else:
                    raise AssertionError(f"Expected SandboxValidationError for {bad_path}")

        tokens = all_forbidden_leak_tokens(("custom_token", "withheld_schedules"))
        assert "custom_token" in tokens
        assert "withheld_schedules" in tokens
        assert tokens == tuple(sorted(set(tokens)))
        token_set = set(tokens)
        for sid in SCENARIO_PACK_SPECS:
            defective, valid = scenario_implementations(sid)
            assert defective
            assert valid
            assert set(defective) <= token_set
            assert set(valid) <= token_set

    def test_spec_grading_rejected_as_path_and_content_by_public_and_harbor_scanners(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path_tree = root / "bad_path"
            path_tree.mkdir()
            (path_tree / "spec_grading.py").write_text("x = 1\n", encoding="utf-8")

            content_tree = root / "bad_content"
            content_tree.mkdir()
            (content_tree / "note.txt").write_text("see spec_grading.py\n", encoding="utf-8")

            public_tokens = all_forbidden_leak_tokens(public_release._STATIC_FORBIDDEN_LEAK_TOKENS)
            checks = (
                lambda: public_release._scan_public_tree_files(path_tree, ()),
                lambda: public_release._scan_public_tree_files(content_tree, public_tokens),
                lambda: harbor_adapter._scan_task_tree_paths(path_tree),
                lambda: harbor_adapter._scan_all_task_files_for_leakage(content_tree, scenario="pr01", track="fix"),
            )
            for fn in checks:
                err_msg: str | None = None
                try:
                    fn()
                except SandboxValidationError as exc:
                    err_msg = str(exc)
                assert err_msg is not None
                assert "spec_grading.py" in err_msg


if __name__ == "__main__":
    unittest.main()
