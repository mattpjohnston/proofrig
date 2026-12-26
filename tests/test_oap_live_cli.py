"""Opt-in live `oap bench replay` E2E test for hosts with the `oap` CLI installed.

Kept outside `ALL_TEST_MODULES` in `scripts/run_sandbox_tests.py` because CI runners
do not install `oap` and reject skipped tests in the shard-completeness guard.
Run explicitly via `python3 -m unittest tests.test_oap_live_cli.OapBenchLiveE2ETests`.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from engine.oap_scorer import SCORER_NAME
from engine.pr01_checkout import starter as pr01_starter
from engine.run_record import load_run_records_jsonl
from tests.test_oap_scorer import (
    _REPO_ROOT,
    PR01_DURABLE_OUTBOX_CHECKOUT,
    PR01_RAM_ONLY_CHECKOUT,
    _sandbox_image_ready,
)


def _init_pr01_git_starter(dest: Path) -> None:
    pr01_starter.export_starter_repo(dest)
    git_env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_AUTHOR_NAME": "ProofRig Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "ProofRig Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }
    for git_args in (
        ["git", "init", "-q"],
        ["git", "add", "-A"],
        ["git", "commit", "--no-gpg-sign", "-q", "-m", "Initial PR-01 starter"],
    ):
        gp = subprocess.run(git_args, cwd=dest, env=git_env, capture_output=True, text=True, check=False)
        assert gp.returncode == 0, f"{git_args} failed: {gp.stderr}"


class OapBenchLiveE2ETests(unittest.TestCase):
    """Live `oap bench replay` E2E test driving the real `oap` CLI and ProofRig offline OCI scorer."""

    def setUp(self) -> None:
        self.oap_bin = shutil.which("oap")
        if self.oap_bin is None:
            self.skipTest("oap binary not found on PATH")
        ready, detail = _sandbox_image_ready()
        if not ready:
            self.skipTest(f"Offline OCI sandbox unavailable: {detail}")

    def test_oap_bench_replay_pr01_ram_only_vs_durable_outbox(self) -> None:
        assert self.oap_bin is not None
        with tempfile.TemporaryDirectory(prefix="proofrig-oap-bench-e2e-") as tmp:
            root = Path(tmp)
            starter_repo = root / "pr01-starter"
            _init_pr01_git_starter(starter_repo)
            state_dir = root / "oap-state"
            records_path = root / "proofrig-records.jsonl"

            # 1. Record baseline RunSnapshot pinned at initial PR-01 starter HEAD via `oap run`.
            run_proc = subprocess.run(
                [
                    self.oap_bin,
                    "--json",
                    "run",
                    "--repo",
                    str(starter_repo),
                    "--runner",
                    "direct",
                    "--harness",
                    "exec",
                    "--verify",
                    "python3 -m unittest discover -s tests -v",
                    "--state-dir",
                    str(state_dir),
                    "--",
                    "true",
                ],
                cwd=root,
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert run_proc.returncode == 0, f"oap run failed: stdout={run_proc.stdout!r} stderr={run_proc.stderr!r}"
            source_run_id = str(json.loads(run_proc.stdout)["run_id"])

            # 2. Prepare two clean candidate scripts: RAM-only recovery vs durable transactional outbox.
            ram_src = root / "ram_checkout.py"
            ram_src.write_text(PR01_RAM_ONLY_CHECKOUT, encoding="utf-8")
            durable_src = root / "durable_checkout.py"
            durable_src.write_text(PR01_DURABLE_OUTBOX_CHECKOUT, encoding="utf-8")

            variants_file = root / "variants.json"
            variants_file.write_text(
                json.dumps(
                    {
                        "variants": [
                            {
                                "name": "ram-only",
                                "harness": "exec",
                                "command": [
                                    sys.executable,
                                    "-c",
                                    f"import shutil; shutil.copyfile({str(ram_src)!r}, 'checkout.py')",
                                ],
                            },
                            {
                                "name": "durable-outbox",
                                "harness": "exec",
                                "command": [
                                    sys.executable,
                                    "-c",
                                    f"import shutil; shutil.copyfile({str(durable_src)!r}, 'checkout.py')",
                                ],
                            },
                        ]
                    }
                ),
                encoding="utf-8",
            )

            # 3. Replay both arms through real `oap bench replay` + ProofRig offline OCI scorer.
            bench_env = dict(os.environ)
            bench_env["PYTHONPATH"] = str(_REPO_ROOT)
            bench_env["PROOFRIG_SCENARIO_ID"] = "PR-01"
            bench_env["PROOFRIG_GRADER_MODE"] = "sandbox"
            bench_env["PROOFRIG_RECORD_OUTPUT"] = str(records_path)
            home_dir = Path.home()
            bench_env.setdefault("XDG_DATA_HOME", str(home_dir / ".local" / "share"))
            bench_env.setdefault("XDG_CONFIG_HOME", str(home_dir / ".config"))
            bench_env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")

            pass_env = ",".join(
                [
                    "PYTHONPATH",
                    "PROOFRIG_SCENARIO_ID",
                    "PROOFRIG_GRADER_MODE",
                    "PROOFRIG_RECORD_OUTPUT",
                    "XDG_DATA_HOME",
                    "XDG_CONFIG_HOME",
                    "XDG_RUNTIME_DIR",
                ]
            )
            bench_proc = subprocess.run(
                [
                    self.oap_bin,
                    "--json",
                    "bench",
                    "replay",
                    "--run",
                    source_run_id,
                    "--variants",
                    str(variants_file),
                    "--state-dir",
                    str(state_dir),
                    "--scorer-cmd",
                    sys.executable,
                    "--scorer-cmd",
                    "-m",
                    "--scorer-cmd",
                    "engine.oap_scorer",
                    "--scorer-pass-env",
                    pass_env,
                ],
                cwd=root,
                env=bench_env,
                capture_output=True,
                text=True,
                timeout=180.0,
                check=False,
            )
            assert bench_proc.returncode == 0, (
                f"oap bench replay failed: stdout={bench_proc.stdout!r} stderr={bench_proc.stderr!r}"
            )

            report = json.loads(bench_proc.stdout)
            by_name = {item["variant"]: item for item in report["variants"]}
            assert set(by_name.keys()) == {"ram-only", "durable-outbox"}

            ram_var = by_name["ram-only"]
            assert ram_var["verdict"] == "FAIL", f"ram_var={ram_var}"
            ram_scorers = {sc["scorer"]: sc for sc in ram_var["scorers"]}
            assert ram_scorers["verify"]["verdict"] == "PASS"
            assert ram_scorers[SCORER_NAME]["verdict"] == "FAIL"
            assert ram_scorers[SCORER_NAME]["metadata"]["failed_schedules"] == "crash_restart"
            assert ram_scorers[SCORER_NAME]["metadata"]["isolation"] == "network=none,pull=never"

            durable_var = by_name["durable-outbox"]
            assert durable_var["verdict"] == "PASS", f"durable_var={durable_var}"
            durable_scorers = {sc["scorer"]: sc for sc in durable_var["scorers"]}
            assert durable_scorers["verify"]["verdict"] == "PASS"
            assert durable_scorers[SCORER_NAME]["verdict"] == "PASS"
            assert durable_scorers[SCORER_NAME]["metadata"]["fault_schedules_passed"] == "3"
            assert durable_scorers[SCORER_NAME]["metadata"]["fault_schedules_total"] == "3"
            assert durable_scorers[SCORER_NAME]["metadata"]["isolation"] == "network=none,pull=never"

            records = load_run_records_jsonl(records_path)
            assert len(records) == 2
            assert [r["primary_code"] for r in records] == ["A3", "P0"]


if __name__ == "__main__":
    unittest.main()
