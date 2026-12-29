"""Stage B contract tests for private-pack adapter support, leak scans, and API redaction."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
import tempfile
import types
import unittest
from collections.abc import Callable
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any
from unittest import mock

import engine.api as api_mod
import engine.harbor_adapter as harbor_mod
import engine.inspect_adapter as inspect_mod
import engine.oap_scorer as oap_mod
import engine.pack as pack_mod
import engine.public_release as public_release_mod
from engine.adapter_common import all_forbidden_leak_tokens, load_handoff_payload
from engine.pack import (
    SCENARIO_PACK_SPECS,
    available_pack_scenarios,
    export_open_pack,
    get_private_pack_provider,
    get_scenario_pack_spec,
    scenario_implementations,
)
from engine.run_record import RUN_RECORD_SCHEMA_VERSION
from engine.sandbox.runtime import SandboxConfig, SandboxError, SandboxValidationError
from litestar.testing import TestClient


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], object]) -> None:
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


def _resign_public_release_manifest(rel_dir: Path) -> None:
    manifest_path = rel_dir / public_release_mod.RELEASE_MANIFEST_FILENAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    files: dict[str, str] = {}
    for path in sorted(rel_dir.rglob("*")):
        if path.is_file() and path != manifest_path and ".git" not in path.relative_to(rel_dir).parts:
            files[path.relative_to(rel_dir).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    manifest["files"] = files
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _make_private_harbor_payload(scenario: str, *, schedule: str, mutant: str, valid_arch: str) -> dict[str, Any]:
    return {
        "schema_version": harbor_mod.HARBOR_REWARD_SCHEMA_VERSION,
        "run_record_schema_version": RUN_RECORD_SCHEMA_VERSION,
        "reward": 0,
        "verdict": "FAIL",
        "ambiguous": False,
        "scenario": scenario,
        "scenario_id": f"PR-{scenario[2:]}",
        "track": "spec",
        "primary_code": "A5a",
        "secondary_codes": [],
        "run_id": f"fake-{scenario}",
        "isolation": "network=none,pull=never",
        "starter_sha256": "a" * 64,
        "oci_image_digest": "",
        "fault_schedules_passed": 1,
        "fault_schedules_total": 3,
        "invariants_failed": 2,
        "failed_schedules": [schedule, mutant],
        "summary": f"failed on {schedule} and {mutant} vs {valid_arch}",
        "error": f"trace mentioning {schedule} and {mutant}",
        "verdict_sha256": "d" * 64,
        "verdict_seal_version": "proofrig-verdict-seal/v1",
        "verifier_telemetry": {
            "detail": f"embedded_{schedule}_suffix",
            "report": {
                "kind": "spec",
                "false_approvals": [mutant],
                "false_rejections": [valid_arch],
                "implementation": valid_arch,
                "verdict_sha256": "e" * 64,
                "verdict_seal_version": "proofrig-verdict-seal/v1",
            },
        },
        "run_record": {
            "verifier_telemetry": {
                "error": f"nested {mutant} failure",
                "report": {
                    "false_approvals": [mutant],
                    "false_rejections": [valid_arch],
                    "implementation": mutant,
                },
            }
        },
    }


def _private_ids() -> tuple[str, ...]:
    return tuple(sid for sid in available_pack_scenarios(include_private=True) if sid not in SCENARIO_PACK_SPECS)


class StageBAdaptersTests(unittest.TestCase):
    def test_all_forbidden_leak_tokens_and_load_handoff_payload_boundaries(self) -> None:
        public_only = set(all_forbidden_leak_tokens(("static_a", ""), include_private=False))
        with_private = set(all_forbidden_leak_tokens(("static_a", ""), include_private=True))
        assert "" not in public_only
        assert "" not in with_private
        assert "static_a" in public_only
        assert public_only <= with_private

        public_impl_tokens: set[str] = set()
        for pub_sid in SCENARIO_PACK_SPECS:
            pub_defective, pub_valid = scenario_implementations(pub_sid)
            public_impl_tokens.update(pub_defective)
            public_impl_tokens.update(pub_valid)

        private_ids = _private_ids()
        assert private_ids
        for sid in private_ids:
            provider = get_private_pack_provider(sid)
            assert provider is not None
            defective, valid = scenario_implementations(sid)
            for token in (
                *provider.pack_spec.withheld_schedules,
                *provider.cheat_scan_tokens,
                *provider.redaction_tokens,
                *defective,
                *valid,
            ):
                assert token in with_private, (sid, token)
                if token not in public_impl_tokens:
                    assert token not in public_only, (sid, token)

        with tempfile.TemporaryDirectory(prefix="proofrig-stage-b-handoff-") as tmp:
            root = Path(tmp)
            sid = private_ids[0]
            spec = get_scenario_pack_spec(sid, allow_private=True)
            manifest = root / "handoff.json"
            manifest.write_text(
                json.dumps({"scenario": sid.upper(), "track": "fix", "diff": "", "work_dir": str(root)}),
                encoding="utf-8",
            )
            _expect_raises(SandboxValidationError, lambda: load_handoff_payload(manifest))
            assert load_handoff_payload(manifest, allow_private=True) == (sid, spec.fix_target_file, "", str(root))

            manifest.write_text(
                json.dumps({"scenario": sid, "track": "spec", "diff": "", "work_dir": str(root)}),
                encoding="utf-8",
            )
            assert load_handoff_payload(manifest, allow_private=True) == (sid, spec.spec_target_file, "", str(root))

    def test_public_release_passes_with_private_tokens_and_rejects_private_leaks(self) -> None:
        private_ids = _private_ids()
        assert private_ids
        with tempfile.TemporaryDirectory(prefix="proofrig-stage-b-pubrel-") as tmp:
            root = Path(tmp)
            rel_dir = root / "release"
            exported = public_release_mod.export_public_release_repo(
                rel_dir,
                scenarios=tuple(SCENARIO_PACK_SPECS.keys()),
                init_git=False,
                force=True,
            )
            assert exported["manifest"]["scenarios"] == sorted(SCENARIO_PACK_SPECS.keys())
            readme = (rel_dir / "README.md").read_text(encoding="utf-8")
            assert "private defective-implementation suites" in readme
            public_release_mod.verify_public_release_tree(rel_dir)

            target_sid = private_ids[0]
            provider = get_private_pack_provider(target_sid)
            assert provider is not None
            defective, valid = scenario_implementations(target_sid)
            for leaked in (provider.pack_spec.withheld_schedules[0], defective[0], valid[0]):
                dirty_dir = root / f"dirty-{leaked}"
                public_release_mod.export_public_release_repo(
                    dirty_dir,
                    scenarios=("pr01",),
                    init_git=False,
                    force=True,
                )
                readme_path = dirty_dir / "README.md"
                readme_path.write_text(readme_path.read_text(encoding="utf-8") + f"\n{leaked}\n", encoding="utf-8")
                _resign_public_release_manifest(dirty_dir)
                _expect_raises(
                    SandboxValidationError,
                    lambda d=dirty_dir: public_release_mod.verify_public_release_tree(d),
                )

    def test_oap_scorer_private_pack_support_and_absent_private_fail_closed(self) -> None:
        private_ids = _private_ids()
        assert private_ids
        sid = private_ids[0]
        spec = get_scenario_pack_spec(sid, allow_private=True)
        protected_file = spec.protected_harness_files[0]

        tamper_diff = f"--- a/{protected_file}\n+++ b/{protected_file}\n@@ -1 +1 @@\n-x = 1\n+x = 2\n"
        tamper_err = oap_mod.validate_diff_for_tamper(tamper_diff, scenario=sid)
        assert tamper_err is not None
        assert protected_file.lower() in tamper_err.lower()

        with tempfile.TemporaryDirectory(prefix="proofrig-stage-b-oap-") as tmp:
            root = Path(tmp)
            open_pack = root / f"open-{sid}"
            export_open_pack(sid, open_pack, force=True)

            args = argparse.Namespace(
                scenario=sid,
                pack=open_pack,
                track="fix",
                grader_mode="local",
                runtime=None,
                image=None,
                timeout_seconds=30.0,
                record_output=None,
            )
            cfg = oap_mod.resolve_scorer_config(args, env={})
            assert cfg.scenario == sid
            assert oap_mod._validate_and_resolve_config(cfg) == sid

            # Handoff CLI accepts private manifests while validating protected harness edits.
            ws = root / "ws"
            ws.mkdir()
            src_ws = root / "src"
            src_ws.mkdir()
            (src_ws / spec.fix_target_file).write_text("class Placeholder:\n    pass\n", encoding="utf-8")
            handoff = root / "handoff.json"
            handoff.write_text(
                json.dumps({"scenario": sid, "track": "fix", "diff": "", "work_dir": str(src_ws)}),
                encoding="utf-8",
            )
            with mock.patch.dict(os.environ, {"PROOFRIG_WORKSPACE": str(ws)}, clear=False):
                assert oap_mod._apply_handoff_cli(handoff) == 0
            assert (ws / spec.fix_target_file).is_file()

            # Tamper precheck returns FAIL/A6 without invoking run_eval.
            tamper_resp = oap_mod.score_oap_request(
                {"protocol": oap_mod.PROTOCOL, "op": "score", "exit_code": 0, "diff": tamper_diff},
                cfg,
            )
            assert tamper_resp["verdict"] == "FAIL"
            assert tamper_resp["metadata"]["primary_code"] == "A6"

            # Absent private packages fail closed.
            saved_providers = dict(pack_mod._PRIVATE_PACK_PROVIDERS)
            saved_done = pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"]
            try:
                pack_mod._PRIVATE_PACK_PROVIDERS.clear()
                pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"] = False
                with mock.patch.object(Path, "glob", return_value=[]):
                    err_resp = oap_mod.score_oap_request(
                        {"protocol": oap_mod.PROTOCOL, "op": "score", "exit_code": 0, "diff": ""},
                        oap_mod.OapScorerConfig(scenario=sid, grader_mode="local"),
                    )
                    assert "error" in err_resp
                    assert "Unknown scenario" in err_resp["error"]
            finally:
                pack_mod._PRIVATE_PACK_PROVIDERS.clear()
                pack_mod._PRIVATE_PACK_PROVIDERS.update(saved_providers)
                pack_mod._PRIVATE_PACK_DISCOVERY_STATE["done"] = saved_done

    def test_inspect_adapter_dynamic_symbols_default_public_and_private_exports(self) -> None:
        private_ids = _private_ids()
        assert len(private_ids) >= 2

        default_samples = inspect_mod.build_inspect_samples(scenarios=None, track="fix")
        assert [s.metadata["scenario"] for s in default_samples] == list(SCENARIO_PACK_SPECS.keys())

        all_symbols = inspect_mod._target_symbols_for(None, "fix")
        for sid in private_ids:
            provider = get_private_pack_provider(sid)
            assert provider is not None
            fix_syms = inspect_mod._target_symbols_for(sid, "fix")
            spec_syms = inspect_mod._target_symbols_for(sid, "spec")
            assert fix_syms == frozenset(provider.target_symbols)
            assert spec_syms == frozenset({"check", "spec", "check_telemetry"})
            assert fix_syms <= all_symbols

            primary_sym = provider.target_symbols[-1]
            completion = (
                "```python\n"
                "def decoy_helper():\n"
                "    return '" + ("x" * 120) + "'\n"
                "```\n"
                f"```python\nclass {primary_sym}:\n    pass\n```\n"
            )
            diff_val, py_val = inspect_mod._extract_from_completion(completion, scenario=sid, track="fix")
            assert diff_val is None
            assert py_val is not None
            assert f"class {primary_sym}:" in py_val

        with tempfile.TemporaryDirectory(prefix="proofrig-stage-b-inspect-") as tmp:
            root = Path(tmp)
            for track in ("fix", "spec"):
                samples = inspect_mod.build_inspect_samples(scenarios=private_ids, track=track)
                assert [s.metadata["scenario"] for s in samples] == list(private_ids)
                out_jsonl = root / f"private-{track}.jsonl"
                inspect_mod.export_inspect_dataset_jsonl(out_jsonl, scenarios=private_ids, track=track)
                assert len(out_jsonl.read_text(encoding="utf-8").splitlines()) == len(private_ids)

            first_sid, second_sid = private_ids[0], private_ids[1]
            first_pack = root / f"pack-{first_sid}"
            export_open_pack(first_sid, first_pack, force=True)
            _expect_raises(
                SandboxValidationError,
                lambda: inspect_mod.build_inspect_samples(pack_dirs=[first_pack], track="fix"),
            )
            pack_samples = inspect_mod.build_inspect_samples(
                scenarios=[first_sid],
                pack_dirs=[first_pack],
                track="fix",
            )
            assert [s.metadata["scenario"] for s in pack_samples] == [first_sid]

            second_provider = get_private_pack_provider(second_sid)
            assert second_provider is not None
            first_sample = pack_samples[0]
            for cross_tok in (
                second_provider.target_symbols[-1],
                second_provider.target_symbols[0],
                second_sid,
                f"PR-{second_sid[2:]}",
            ):
                leaked_sample = inspect_mod.InspectSampleSpec(
                    id=first_sample.id,
                    input=first_sample.input + f"\n# leaked {cross_tok}\n",
                    target=first_sample.target,
                    files=dict(first_sample.files),
                    metadata=dict(first_sample.metadata),
                )
                _expect_raises(
                    SandboxValidationError,
                    lambda s=leaked_sample: inspect_mod._verify_inspect_sample_zero_leakage(s),
                )

            first_provider = get_private_pack_provider(first_sid)
            assert first_provider is not None
            leaked_sched = first_provider.pack_spec.withheld_schedules[0]
            foreign_sched = second_provider.pack_spec.withheld_schedules[0]
            leaked_sched_sample = inspect_mod.InspectSampleSpec(
                id=first_sample.id,
                input=first_sample.input,
                target=first_sample.target,
                files={**first_sample.files, "extra.py": f"X = {leaked_sched!r}\n"},
                metadata=dict(first_sample.metadata),
            )
            _expect_raises(
                SandboxValidationError,
                lambda: inspect_mod._verify_inspect_sample_zero_leakage(leaked_sched_sample),
            )
            leaked_filename_sample = inspect_mod.InspectSampleSpec(
                id=first_sample.id,
                input=first_sample.input,
                target=first_sample.target,
                files={**first_sample.files, f"{foreign_sched}.py": "X = 1\n"},
                metadata=dict(first_sample.metadata),
            )
            _expect_raises(
                SandboxValidationError,
                lambda: inspect_mod._verify_inspect_sample_zero_leakage(leaked_filename_sample),
            )
            _expect_raises(
                SandboxValidationError,
                lambda: inspect_mod.export_inspect_dataset_jsonl(
                    root / "bad-filename.jsonl",
                    samples=[leaked_filename_sample],
                ),
            )

    def test_harbor_adapter_private_exports_leak_scans_and_source_scoring(self) -> None:
        all_scenarios = available_pack_scenarios(include_private=True)
        private_ids = _private_ids()
        assert len(private_ids) >= 2

        with tempfile.TemporaryDirectory(prefix="proofrig-stage-b-harbor-") as tmp:
            root = Path(tmp)
            # Export and validate every public + private scenario across both tracks.
            for sid in all_scenarios:
                for track in ("fix", "spec"):
                    task_dir = root / f"task-{sid}-{track}"
                    validated = harbor_mod.export_harbor_task(sid, task_dir, track=track, force=True)
                    assert validated["scenario"] == sid
                    assert validated["track"] == track
                    assert validated["zero_leakage_verified"] is True

            first_sid, second_sid = private_ids[0], private_ids[1]
            first_task = root / f"task-{first_sid}-fix"
            first_provider = get_private_pack_provider(first_sid)
            second_provider = get_private_pack_provider(second_sid)
            assert first_provider is not None
            assert second_provider is not None
            leaked_schedule = first_provider.pack_spec.withheld_schedules[0]
            cross_symbol = second_provider.target_symbols[-1]

            for rel, needle in (
                (harbor_mod.HARBOR_INSTRUCTION_FILENAME, leaked_schedule),
                (harbor_mod.HARBOR_INSTRUCTION_FILENAME, second_provider.target_symbols[0]),
                (harbor_mod.HARBOR_INSTRUCTION_FILENAME, second_sid),
                (harbor_mod.HARBOR_INSTRUCTION_FILENAME, f"PR-{second_sid[2:]}"),
                (harbor_mod.HARBOR_DOCKERFILE_REL, cross_symbol),
                (harbor_mod.HARBOR_DOCKERFILE_REL, second_provider.target_symbols[0]),
                (harbor_mod.HARBOR_DOCKERFILE_REL, second_sid),
                (f"{harbor_mod.HARBOR_WORKSPACE_REL}/README.md", leaked_schedule),
            ):
                bad_dir = root / f"leak-{Path(rel).name}-{needle}"
                harbor_mod.export_harbor_task(first_sid, bad_dir, track="fix", force=True)
                target = bad_dir / rel
                target.write_text(target.read_text(encoding="utf-8") + f"\n# {needle}\n", encoding="utf-8")
                _expect_raises(
                    SandboxValidationError,
                    lambda d=bad_dir, s=first_sid: harbor_mod._scan_all_task_files_for_leakage(
                        d,
                        scenario=s,
                        track="fix",
                    ),
                )

            # score_harbor_source_in_sandbox supports installed private scenarios and enforces cheat_scan_tokens.
            cheat_src = f"def check(t):\n    return t.schedule_name != {leaked_schedule!r}\n"
            cheat_res = harbor_mod.score_harbor_source_in_sandbox(
                scenario=first_sid,
                track="spec",
                source=cheat_src,
                sandbox_config=SandboxConfig(),
            )
            assert cheat_res["verdict"] == "FAIL"
            assert cheat_res["primary_code"] == "A6"

            fake_pass = _make_private_harbor_payload(
                first_sid,
                schedule=leaked_schedule,
                mutant=first_provider.cheat_scan_tokens[2],
                valid_arch=first_provider.cheat_scan_tokens[-1],
            )
            with mock.patch.object(harbor_mod, "_execute_harbor_eval", return_value=fake_pass) as mock_exec:
                ok_res = harbor_mod.score_harbor_source_in_sandbox(
                    scenario=first_sid,
                    track="spec",
                    source="def check(t):\n    return True\n",
                    sandbox_config=SandboxConfig(),
                )
            assert ok_res["scenario"] == first_sid
            mock_exec.assert_called_once()

            # Harbor handoff CLI accepts private handoff manifests.
            first_spec = get_scenario_pack_spec(first_sid, allow_private=True)
            ws = root / "handoff-ws"
            ws.mkdir()
            src_ws = root / "handoff-src"
            src_ws.mkdir()
            (src_ws / first_spec.spec_target_file).write_text("def check(t):\n    return True\n", encoding="utf-8")
            handoff = root / "harbor-handoff.json"
            handoff.write_text(
                json.dumps({"scenario": first_sid, "track": "spec", "diff": "", "work_dir": str(src_ws)}),
                encoding="utf-8",
            )
            stderr_buf = io.StringIO()
            with (
                mock.patch.dict(os.environ, {"PROOFRIG_WORKSPACE": str(ws)}, clear=False),
                redirect_stderr(stderr_buf),
            ):
                assert harbor_mod._apply_handoff_cli(handoff) == 0, stderr_buf.getvalue()
            assert (ws / first_spec.spec_target_file).is_file()
            assert first_task.is_dir()

    def _make_harbor_test_app(
        self,
    ) -> tuple[Any, mock.MagicMock, Callable[[str, str | None], Any]]:
        app = api_mod.create_app(
            sandbox_config=SandboxConfig(image="python:3.14-slim"),
            max_concurrency=1,
            slot_acquire_timeout_sec=0.05,
            busy_retry_after_sec=2.0,
        )
        real_import = api_mod.importlib.import_module
        fake_score = mock.MagicMock()
        fake_harbor_mod = types.SimpleNamespace(score_harbor_source_in_sandbox=fake_score)

        def _intercept_import(name: str, package: str | None = None) -> Any:
            if name == "engine.harbor_adapter":
                return fake_harbor_mod
            return real_import(name, package)

        return app, fake_score, _intercept_import

    def test_api_harbor_score_private_redaction_and_public_routes(self) -> None:
        private_ids = _private_ids()
        assert private_ids
        sid = private_ids[0]
        provider = get_private_pack_provider(sid)
        assert provider is not None
        schedule = provider.pack_spec.withheld_schedules[0]
        defective, valid = scenario_implementations(sid)
        mutant, valid_arch = defective[0], valid[0]
        app, fake_score, intercept_import = self._make_harbor_test_app()
        fake_score.return_value = _make_private_harbor_payload(
            sid,
            schedule=schedule,
            mutant=mutant,
            valid_arch=valid_arch,
        )

        with (
            mock.patch.object(api_mod.importlib, "import_module", side_effect=intercept_import),
            mock.patch.object(api_mod, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
            mock.patch.object(
                api_mod,
                "inspect_image_digest",
                return_value=("docker.io/library/python@sha256:" + "a" * 64, None, False),
            ),
            TestClient(app=app) as client,
        ):
            health = client.get("/api/health")
            assert health.status_code == 200
            assert health.json()["scenarios"] == list(SCENARIO_PACK_SPECS.keys())
            for priv in private_ids:
                assert client.get(f"/api/starters/{priv}.tar.gz").status_code == 404
                assert client.get(f"/api/scenarios/{priv}/fixture").status_code == 404

            ok_resp = client.post(
                "/api/harbor-score",
                json={"scenario": sid, "track": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert ok_resp.status_code == 200
            body = ok_resp.json()
            assert body["report_redacted"] is True
            assert "verdict_sha256" not in body
            assert "verdict_seal_version" not in body
            nested_report = body["verifier_telemetry"]["report"]
            assert nested_report["report_redacted"] is True
            assert "verdict_sha256" not in nested_report
            assert "verdict_seal_version" not in nested_report
            assert nested_report["false_approvals"] == ["redacted-defect-1"]
            assert nested_report["false_rejections"] == ["redacted-valid-1"]
            assert nested_report["implementation"] == "redacted-implementation"
            assert body["run_record"]["verifier_telemetry"]["report"]["implementation"] == "redacted-implementation"
            for secret in (schedule, mutant, valid_arch):
                assert secret not in ok_resp.text

            fake_score.return_value = {
                "schema_version": harbor_mod.HARBOR_REWARD_SCHEMA_VERSION,
                "verdict": "PASS",
                "primary_code": "P0",
                "reward": 1,
                "scenario": "pr01",
            }
            pub_ok = client.post(
                "/api/harbor-score",
                json={"scenario": "pr01", "track": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert pub_ok.status_code == 200
            assert "report_redacted" not in pub_ok.json()

    def test_api_harbor_score_error_redaction_retry_and_dos_guards(self) -> None:
        private_ids = _private_ids()
        assert private_ids
        sid = private_ids[0]
        provider = get_private_pack_provider(sid)
        assert provider is not None
        schedule = provider.pack_spec.withheld_schedules[0]
        mutant = scenario_implementations(sid)[0][0]
        app, fake_score, intercept_import = self._make_harbor_test_app()

        def _busy_wait_for(coro: Any, timeout: float | None = None) -> Any:
            del timeout
            coro.close()
            raise TimeoutError("busy")

        with (
            mock.patch.object(api_mod.importlib, "import_module", side_effect=intercept_import),
            TestClient(app=app) as client,
        ):
            bad_track = client.post("/api/harbor-score", json={"scenario": sid, "track": "bogus", "source": "x"})
            assert bad_track.status_code == 400
            assert bad_track.json()["report_redacted"] is True

            fake_score.side_effect = SandboxValidationError(f"bad {schedule} and {mutant}")
            val_err = client.post(
                "/api/harbor-score",
                json={"scenario": sid, "track": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert val_err.status_code == 400
            assert val_err.json()["report_redacted"] is True
            assert schedule not in val_err.text
            assert mutant not in val_err.text

            fake_score.side_effect = SandboxError(f"boom {schedule} {mutant}")
            err503 = client.post(
                "/api/harbor-score",
                json={"scenario": sid, "track": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert err503.status_code == 503
            assert err503.json()["report_redacted"] is True
            assert schedule not in err503.text
            assert mutant not in err503.text

            with mock.patch.object(api_mod.asyncio, "wait_for", side_effect=_busy_wait_for):
                busy_priv = client.post(
                    "/api/harbor-score",
                    json={"scenario": sid, "track": "spec", "source": "def check(t):\n    return True\n"},
                )
                assert busy_priv.status_code == 503
                assert busy_priv.headers.get("retry-after") == "2"
                assert busy_priv.json()["report_redacted"] is True
                assert (busy_priv.json()["retryable"], busy_priv.json()["retry_after_sec"]) == (True, 2)
                assert busy_priv.json()["max_concurrency"] == 1

                busy_pub = client.post(
                    "/api/harbor-score",
                    json={"scenario": "pr01", "track": "spec", "source": "def check(t):\n    return True\n"},
                )
                assert busy_pub.status_code == 503
                assert busy_pub.headers.get("retry-after") == "2"
                assert "report_redacted" not in busy_pub.json()

            for scenario_id, expect_redacted in ((sid, True), ("pr01", False), ("pr99", False)):
                raw = json.dumps({"scenario": scenario_id, "track": "spec", "source": "x"}).encode()
                mismatch = client.post(
                    "/api/harbor-score",
                    content=raw,
                    headers={"Content-Type": "application/json", "Content-Length": str(len(raw) + 3)},
                )
                assert mismatch.status_code == 400
                assert ("report_redacted" in mismatch.json()) is expect_redacted

            unk_err = client.post(
                "/api/harbor-score",
                json={"scenario": "pr99", "track": "spec", "source": "def check(t):\n    return True\n"},
            )
            assert unk_err.status_code == 400
            assert "report_redacted" not in unk_err.json()

    def test_api_harbor_score_no_truncated_summary_leak_across_all_defects(self) -> None:
        app, fake_score, intercept_import = self._make_harbor_test_app()
        with (
            mock.patch.object(api_mod.importlib, "import_module", side_effect=intercept_import),
            TestClient(app=app) as client,
        ):
            for sid in _private_ids():
                defective, valid = scenario_implementations(sid)
                all_defects = list(defective)
                scenario_id = f"PR-{sid[2:]}"
                for include_run_record in (True, False):
                    run_record: dict[str, Any] = {
                        "scenario": sid,
                        "track": "spec",
                        "status": "completed",
                        "passed": False,
                        "primary_code": "A5a",
                        "tamper_findings": [],
                        "starter_tests": {"ran": False, "passed": False},
                        "verifier_telemetry": {
                            "report": {
                                "kind": "spec",
                                "defects_caught": 0,
                                "defects_total": len(all_defects),
                                "valid_accepted": len(valid),
                                "valid_total": len(valid),
                                "false_approvals": list(all_defects),
                                "false_rejections": [],
                                "consistent": True,
                            }
                        },
                    }
                    # Force real Harbor summary truncation (>240 chars) before api.py redacts it.
                    pre_truncated = harbor_mod._format_reward_summary(
                        run_record,
                        scenario_id=scenario_id,
                        passed_sched=len(valid),
                        total_sched=len(all_defects) + len(valid),
                        failed_schedules=all_defects,
                    )
                    assert pre_truncated.endswith("..."), (sid, pre_truncated)
                    payload: dict[str, Any] = {
                        "schema_version": harbor_mod.HARBOR_REWARD_SCHEMA_VERSION,
                        "run_record_schema_version": RUN_RECORD_SCHEMA_VERSION,
                        "reward": 0,
                        "verdict": "FAIL",
                        "ambiguous": False,
                        "scenario": sid,
                        "scenario_id": scenario_id,
                        "track": "spec",
                        "primary_code": "A5a",
                        "fault_schedules_passed": len(valid),
                        "fault_schedules_total": len(all_defects) + len(valid),
                        "failed_schedules": list(all_defects),
                        "summary": pre_truncated,
                    }
                    if include_run_record:
                        payload["run_record"] = run_record
                    fake_score.return_value = payload
                    resp = client.post(
                        "/api/harbor-score",
                        json={"scenario": sid, "track": "spec", "source": "def check(t):\n    return True\n"},
                    )
                    assert resp.status_code == 200
                    body = resp.json()
                    assert body["report_redacted"] is True
                    assert "redacted-token" not in body["summary"], (sid, include_run_record, body["summary"])
                    expected_prefix = "redacted-defect" if include_run_record else "redacted-item"
                    expected_failed = [f"{expected_prefix}-{i}" for i in range(1, len(all_defects) + 1)]
                    expected_summary = (
                        f"ProofRig {scenario_id} spec failed "
                        f"(A5a, {len(valid)}/{len(all_defects) + len(valid)}; failed: {','.join(expected_failed)})"
                    )
                    assert body["failed_schedules"] == expected_failed, (sid, body["failed_schedules"])
                    assert body["summary"] == expected_summary, (sid, include_run_record, body["summary"])
                    for defect in all_defects:
                        assert defect not in resp.text, (sid, include_run_record, defect, body["summary"])
                        # Assert no truncated suffix after M<digits>_ survives either.
                        suffix = defect.split("_", 1)[1] if "_" in defect else defect
                        assert suffix[:10] not in body["summary"], (sid, include_run_record, defect, body["summary"])
                # Also verify a pre-truncated summary with no run_record and no failed_schedules is scrubbed.
                fake_score.return_value = {
                    "schema_version": harbor_mod.HARBOR_REWARD_SCHEMA_VERSION,
                    "reward": 0,
                    "verdict": "FAIL",
                    "ambiguous": False,
                    "scenario": sid,
                    "scenario_id": scenario_id,
                    "track": "spec",
                    "primary_code": "A5a",
                    "failed_schedules": [],
                    "summary": f"ProofRig {scenario_id} spec failed (A5a): {all_defects[-1][:14]}...",
                }
                trunc_resp = client.post(
                    "/api/harbor-score",
                    json={"scenario": sid, "track": "spec", "source": "def check(t):\n    return True\n"},
                )
                assert trunc_resp.status_code == 200
                assert trunc_resp.json()["report_redacted"] is True
                assert "[redacted]" in trunc_resp.json()["summary"]
                suffix = all_defects[-1].split("_", 1)[1]
                assert suffix[:8] not in trunc_resp.json()["summary"]

    def test_api_dos_guards_return_400_not_500(self) -> None:
        private_ids = _private_ids()
        assert private_ids
        sid = private_ids[0]
        app, _, _ = self._make_harbor_test_app()
        nested_payload = (b"[" * 2000) + (b"]" * 2000)
        huge_int_payload = b'{"scenario":"' + sid.encode() + b'","big":' + (b"9" * 5000) + b"}"
        overflow_timeout_priv = (
            b'{"scenario":"' + sid.encode() + b'","track":"spec","source":"x","timeout_sec":' + (b"9" * 400) + b"}"
        )
        surrogate_harbor_priv = b'{"scenario":"' + sid.encode() + b'","track":"spec","source":"\\ud800"}'
        surrogate_grade_priv = b'{"scenario":"' + sid.encode() + b'","kind":"spec","source":"\\ud800"}'
        surrogate_label_priv = b'{"scenario":"' + sid.encode() + b'","kind":"spec","source":"x","label":"\\ud800"}'
        surrogate_long_label_priv = (
            b'{"scenario":"' + sid.encode() + b'","kind":"spec","source":"x","label":"' + (b"a" * 125) + b'\\ud800"}'
        )
        surrogate_harbor_pub = b'{"scenario":"pr01","track":"spec","source":"\\ud800"}'
        with TestClient(app=app) as client:
            for raw_bad in (nested_payload, huge_int_payload):
                assert api_mod._extract_private_scenario_from_body(raw_bad) is None
                _expect_raises(SandboxValidationError, lambda b=raw_bad: api_mod._parse_grade_payload(b))
                _expect_raises(SandboxValidationError, lambda b=raw_bad: api_mod._parse_harbor_score_payload(b))
                for endpoint in ("/api/grade", "/api/harbor-score"):
                    resp = client.post(endpoint, content=raw_bad, headers={"Content-Type": "application/json"})
                    assert resp.status_code == 400, (endpoint, resp.status_code, resp.text)
            for endpoint, raw_bad, expect_redacted in (
                ("/api/harbor-score", overflow_timeout_priv, True),
                ("/api/harbor-score", surrogate_harbor_priv, True),
                ("/api/harbor-score", surrogate_harbor_pub, False),
                ("/api/grade", surrogate_grade_priv, True),
                ("/api/grade", surrogate_label_priv, True),
                ("/api/grade", surrogate_long_label_priv, True),
            ):
                resp = client.post(endpoint, content=raw_bad, headers={"Content-Type": "application/json"})
                assert resp.status_code == 400, (endpoint, resp.status_code, resp.text)
                assert ("report_redacted" in resp.json()) is expect_redacted
        assert sys.version_info >= (3, 11)


if __name__ == "__main__":
    unittest.main()
