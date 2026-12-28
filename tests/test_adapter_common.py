"""Unit tests for shared adapter and public-release helpers in `engine.adapter_common`."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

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
from engine.sandbox.runtime import MAX_SUBMISSION_BYTES, SandboxValidationError, ScenarioId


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

    def test_verify_workspace_clean_and_apply_diff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp) / "ws"
            ws.mkdir()
            target = ws / "app.py"
            target.write_text("value = 1\n", encoding="utf-8")

            mcp = ws / ".mcp.json"
            mcp.write_text("{}", encoding="utf-8")
            assert verify_workspace_clean_of_symlinks(ws) is None
            assert (
                verify_workspace_clean_of_symlinks(ws, reject_mcp_json=True)
                == "patch created forbidden .mcp.json entry: .mcp.json"
            )
            mcp.unlink()

            diff = "--- a/app.py\n+++ b/app.py\n@@ -1 +1 @@\n-value = 1\n+value = 2\n"

            def reject(_diff: str, *, scenario: ScenarioId | None = None) -> str | None:
                return f"blocked:{scenario}"

            def allow(_diff: str, *, scenario: ScenarioId | None = None) -> str | None:
                del scenario
                return None

            assert apply_diff_to_workspace(ws, scenario="pr01", diff_raw=diff, validate_diff=reject) == "blocked:pr01"
            assert target.read_text(encoding="utf-8") == "value = 1\n"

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

            link = root / "handoff-link.json"
            link.symlink_to(manifest)
            invalid_targets: list[Path] = [link]
            for idx, payload in enumerate(
                (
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


if __name__ == "__main__":
    unittest.main()
