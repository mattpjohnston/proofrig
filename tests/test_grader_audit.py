"""Contract tests for shared spec_grading audit helpers, engine.grader_audit, and `proofrig audit-grader`."""

from __future__ import annotations

import contextlib
import copy
import dataclasses
import importlib
import io
import json
import re
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast
from unittest import mock

import engine.cli as cli_mod
import engine.grader_audit as audit_mod
import engine.pack as pack_mod
from engine.grader_audit import (
    GRADER_AUDIT_RECEIPT_SCHEMA_VERSION,
    audit_scenarios,
    verify_grader_audit_receipt,
)
from engine.pack import available_pack_scenarios, get_private_pack_provider
from engine.sandbox.runtime import SandboxValidationError
from engine.spec_grading import (
    assert_label_free_telemetry,
    audit_matrix_grader,
    check_non_bool_spec_rejected,
    grade_spec_matrix,
    make_ablated_spec,
    verify_label_free_telemetry,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


@dataclasses.dataclass(frozen=True)
class _CleanTelemetry:
    schedule_name: str
    a_ok: bool
    b_ok: bool


@dataclasses.dataclass(frozen=True)
class _LabeledTelemetry:
    schedule_name: str
    expected_safe: bool
    impl_name: str


@dataclasses.dataclass(frozen=True)
class _FakeRun:
    telemetry: _CleanTelemetry


def _build_synthetic_matrix() -> tuple[dict[str, dict[str, _FakeRun]], dict[str, bool], dict[str, bool]]:
    all_impls = {
        "M0_buggy_ai_pr": False,
        "M1_bad_a": False,
        "M2_bad_b": False,
        "V1_good": True,
        "V2_good": True,
    }
    defective = {k: False for k, safe in all_impls.items() if not safe}
    valid = {k: True for k, safe in all_impls.items() if safe}
    vis = _CleanTelemetry(schedule_name="visible_dev", a_ok=True, b_ok=True)
    rows: dict[str, tuple[bool, bool]] = {
        "M0_buggy_ai_pr": (False, False),
        "M1_bad_a": (False, True),
        "M2_bad_b": (True, False),
        "V1_good": (True, True),
        "V2_good": (True, True),
    }
    matrix = {
        name: {
            "visible_dev": _FakeRun(vis),
            "withheld_fault": _FakeRun(_CleanTelemetry("withheld_fault", *rows[name])),
        }
        for name in all_impls
    }
    return matrix, defective, valid


def _find_rotatable_scenarios() -> list[str]:
    return [
        sid
        for sid in available_pack_scenarios(include_private=True)
        if (provider := get_private_pack_provider(sid)) is not None and provider.derive_seed_config is not None
    ]


def _run_cli_capture(argv: list[str]) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = cli_mod.main(argv)
    return rc, out.getvalue(), err.getvalue()


def _expect_error(
    exc_type: type[BaseException],
    fn: Callable[[], object],
    detail: str,
    *,
    match: str | None = None,
) -> None:
    try:
        fn()
    except exc_type as exc:
        if match is not None and match not in str(exc):
            raise AssertionError(f"Expected {exc_type.__name__} containing {match!r}, got {exc!r} ({detail}).") from exc
        return
    raise AssertionError(f"Expected {exc_type.__name__}: {detail}")


class GraderAuditContractTests(unittest.TestCase):
    """Pure-Python contract tests covering shared audit helpers and `proofrig audit-grader`."""

    def test_spec_grading_helpers_enforce_label_free_ablation_and_non_bool_rejection(self) -> None:
        assert verify_label_free_telemetry(_CleanTelemetry) == ()
        assert_label_free_telemetry(_CleanTelemetry)
        assert verify_label_free_telemetry(_LabeledTelemetry) == ("expected_safe", "impl_name")
        _expect_error(AssertionError, lambda: assert_label_free_telemetry(_LabeledTelemetry), "labeled telemetry")
        _expect_error(TypeError, lambda: verify_label_free_telemetry(dict), "non-dataclass")

        def _invs(t: _CleanTelemetry) -> dict[str, bool]:
            return {"CheckA": t.a_ok, "CheckB": t.b_ok}

        no_a = make_ablated_spec(_invs, "CheckA")
        assert no_a(_CleanTelemetry("s", a_ok=False, b_ok=True)) is True
        assert no_a(_CleanTelemetry("s", a_ok=True, b_ok=False)) is False
        _expect_error(KeyError, lambda: make_ablated_spec(_invs, "Missing")(_CleanTelemetry("s", True, True)), "miss")

        def _strict_grader(spec: Callable[[_CleanTelemetry], Any]) -> bool:
            if not isinstance(spec(_CleanTelemetry("s", True, True)), bool):
                raise TypeError("must return bool")
            return True

        check_non_bool_spec_rejected(_strict_grader)
        _expect_error(
            AssertionError,
            lambda: check_non_bool_spec_rejected(lambda spec: bool(spec(_CleanTelemetry("s", True, True)))),
            "permissive non-bool grader",
        )

        matrix, defective, valid = _build_synthetic_matrix()
        all_impls = {**defective, **valid}
        targets = {"CheckA": ["M1_bad_a"], "CheckB": ["M2_bad_b"]}

        def _grade_fn(spec: Callable[[_CleanTelemetry], bool], m: Any) -> dict[str, Any]:
            return grade_spec_matrix(
                spec,
                m,
                all_implementations=all_impls,
                defective=defective,
                valid=valid,
                expected_schedules={"visible_dev", "withheld_fault"},
            )

        reports = audit_matrix_grader(
            matrix,
            telemetry_cls=_CleanTelemetry,
            invariants_fn=_invs,
            complete_spec=lambda t: all(_invs(t).values()),
            complete_spec_name="Complete_Synth_Spec",
            ablation_targets=targets,
            grade_fn=_grade_fn,
            defective_count=len(defective),
            valid_count=len(valid),
            schedule_count=2,
        )
        assert reports["Complete_Synth_Spec"]["passed"] is True
        assert set(reports) == {"Ablation_NoCheckA", "Ablation_NoCheckB", "Complete_Synth_Spec"}

        # Deliberate single-rule faults must fail closed.
        _expect_error(
            AssertionError,
            lambda: audit_matrix_grader(
                matrix,
                telemetry_cls=cast(type[Any], _LabeledTelemetry),
                invariants_fn=_invs,
                complete_spec=lambda t: all(_invs(t).values()),
                complete_spec_name="Complete_Synth_Spec",
                ablation_targets=targets,
                grade_fn=_grade_fn,
                defective_count=len(defective),
                valid_count=len(valid),
                schedule_count=2,
            ),
            "leaked label",
        )
        _expect_error(
            AssertionError,
            lambda: audit_matrix_grader(
                matrix,
                telemetry_cls=_CleanTelemetry,
                invariants_fn=_invs,
                complete_spec=lambda t: all(_invs(t).values()),
                complete_spec_name="Complete_Synth_Spec",
                ablation_targets={"CheckA": ["M2_bad_b"], "CheckB": ["M2_bad_b"]},
                grade_fn=_grade_fn,
                defective_count=len(defective),
                valid_count=len(valid),
                schedule_count=2,
            ),
            "wrong ablation target",
        )
        _expect_error(
            AssertionError,
            lambda: audit_matrix_grader(
                matrix,
                telemetry_cls=_CleanTelemetry,
                invariants_fn=_invs,
                complete_spec=lambda t: all(_invs(t).values()),
                complete_spec_name="Complete_Synth_Spec",
                ablation_targets={"CheckA": ["M1_bad_a"]},
                grade_fn=_grade_fn,
                defective_count=len(defective),
                valid_count=len(valid),
                schedule_count=2,
            ),
            "invariant key mismatch",
        )
        _expect_error(
            AssertionError,
            lambda: audit_matrix_grader(
                matrix,
                telemetry_cls=_CleanTelemetry,
                invariants_fn=_invs,
                complete_spec=lambda t: t.a_ok and t.b_ok and t.schedule_name != "withheld_fault",
                complete_spec_name="Complete_Synth_Spec",
                ablation_targets=targets,
                grade_fn=_grade_fn,
                defective_count=len(defective),
                valid_count=len(valid),
                schedule_count=2,
            ),
            "valid false rejection",
        )

        def _permissive_non_bool_grader(spec: Callable[[_CleanTelemetry], bool], m: Any) -> dict[str, Any]:
            return _grade_fn(lambda t: bool(spec(t)), m)

        _expect_error(
            AssertionError,
            lambda: audit_matrix_grader(
                matrix,
                telemetry_cls=_CleanTelemetry,
                invariants_fn=_invs,
                complete_spec=lambda t: all(_invs(t).values()),
                complete_spec_name="Complete_Synth_Spec",
                ablation_targets=targets,
                grade_fn=_permissive_non_bool_grader,
                defective_count=len(defective),
                valid_count=len(valid),
                schedule_count=2,
            ),
            "permissive grader",
            match="non-bool",
        )

        def _alternating_accepting_grader(spec: Callable[[_CleanTelemetry], bool], m: Any) -> dict[str, Any]:
            rep = _grade_fn(spec, m)
            if not rep["consistent"]:
                return {**rep, "consistent": True, "passed": True}
            return rep

        _expect_error(
            AssertionError,
            lambda: audit_matrix_grader(
                matrix,
                telemetry_cls=_CleanTelemetry,
                invariants_fn=_invs,
                complete_spec=lambda t: all(_invs(t).values()),
                complete_spec_name="Complete_Synth_Spec",
                ablation_targets=targets,
                grade_fn=_alternating_accepting_grader,
                defective_count=len(defective),
                valid_count=len(valid),
                schedule_count=2,
            ),
            "alternating grader accepted",
        )

    def test_audit_scenarios_runs_fast_public_and_discovered_private_scenarios_and_seals_receipt(self) -> None:
        private_ids = [
            sid for sid in available_pack_scenarios(include_private=True) if sid not in {"pr01", "pr02", "pr03"}
        ]
        target_ids = ["pr02", *private_ids]
        receipt = audit_scenarios(target_ids, include_private=bool(private_ids))
        assert receipt["schema_version"] == GRADER_AUDIT_RECEIPT_SCHEMA_VERSION
        assert receipt["verdict"] == "PASS", receipt
        assert receipt["cli_exit_code"] == 0
        assert receipt["ok"] is True
        assert receipt["passed"] is True
        assert receipt["scenarios_audited"] == len(target_ids)
        assert receipt["scenarios_passed"] == len(target_ids)
        assert verify_grader_audit_receipt(receipt) is True

        tampered_top = copy.deepcopy(receipt)
        tampered_top["scenarios_passed"] = 0
        assert verify_grader_audit_receipt(tampered_top) is False

        tampered_nested = copy.deepcopy(receipt)
        tampered_nested["scenarios"][0]["passed"] = False
        assert verify_grader_audit_receipt(tampered_nested) is False
        assert verify_grader_audit_receipt({**receipt, "receipt_sha256": "é" * 64}) is False

    def test_audit_seed_salt_rotation_and_unsupported_scenario_rejection(self) -> None:
        _expect_error(
            SandboxValidationError,
            lambda: audit_scenarios(["pr02"], seed_salt="salt-1"),
            "unsupported scenario seed salt",
        )
        rotatable = _find_rotatable_scenarios()
        if rotatable:
            sid = rotatable[0]
            receipt = audit_scenarios([sid], include_private=True, seed_salt="audit-salt-1")
            assert receipt["verdict"] == "PASS", receipt
            assert receipt["seed_salt"] == "audit-salt-1"
            assert receipt["scenarios"][0]["seed_salt"] == "audit-salt-1"
            assert verify_grader_audit_receipt(receipt) is True

    def test_audit_classifies_assertion_failure_as_exit_1_and_runtime_error_as_exit_3(self) -> None:
        grader_mod = importlib.import_module("engine.pr02_llm_batcher.grader")
        with mock.patch.object(grader_mod, "grade", side_effect=AssertionError("dead ablation")):
            fail_receipt = audit_scenarios(["pr02"])
        assert fail_receipt["verdict"] == "FAIL"
        assert fail_receipt["cli_exit_code"] == 1
        assert fail_receipt["ok"] is True
        assert fail_receipt["passed"] is False
        assert fail_receipt["scenarios_failed"] == 1
        assert "dead ablation" in fail_receipt["scenarios"][0]["error"]

        with mock.patch.object(audit_mod.importlib, "import_module", side_effect=RuntimeError("corrupt module")):
            err_receipt = audit_scenarios(["pr02"])
        assert err_receipt["verdict"] == "UNDETERMINED"
        assert err_receipt["cli_exit_code"] == 3
        assert err_receipt["ok"] is False
        assert err_receipt["passed"] is False
        assert err_receipt["scenarios_undetermined"] == 1
        assert "corrupt module" in err_receipt["scenarios"][0]["error"]

    def test_audit_grader_cli_validation_receipt_out_and_print_before_write(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-audit-cli-") as tmp:
            root = Path(tmp)
            receipt_path = root / "audit.json"
            existing_file = root / "keep.txt"
            existing_file.write_text("keep", encoding="utf-8")
            link_path = root / "audit-link.json"
            link_path.symlink_to(existing_file)
            bad_parent = existing_file / "nested.json"

            bad_argvs = (
                ["audit-grader"],
                ["audit-grader", "--all", "--scenario", "pr02"],
                ["audit-grader", "--scenario", "pr02", "--include-private"],
                ["audit-grader", "--scenario", "pr99"],
                ["audit-grader", "--scenario", "pr02", "--seed-salt", "bad\x00salt"],
                ["audit-grader", "--scenario", "pr02", "--receipt-out", str(link_path)],
                ["audit-grader", "--scenario", "pr02", "--receipt-out", str(root)],
                ["audit-grader", "--scenario", "pr02", "--receipt-out", str(bad_parent)],
            )
            for argv in bad_argvs:
                with contextlib.redirect_stderr(io.StringIO()):
                    assert cli_mod.main(argv) == 2, argv

            out_json = io.StringIO()
            with contextlib.redirect_stdout(out_json):
                rc_json = cli_mod.main(
                    ["audit-grader", "--scenario", "pr02", "--receipt-out", str(receipt_path), "--json"]
                )
            assert rc_json == 0
            parsed = json.loads(out_json.getvalue())
            assert parsed == json.loads(receipt_path.read_text(encoding="utf-8"))
            assert verify_grader_audit_receipt(parsed) is True

            out_human = io.StringIO()
            with (
                mock.patch.object(cli_mod, "audit_scenarios", return_value=parsed),
                contextlib.redirect_stdout(out_human),
            ):
                rc_human = cli_mod.main(["audit-grader", "--scenario", "pr02"])
            assert rc_human == 0
            human_text = out_human.getvalue()
            assert "PASS" in human_text
            assert "PR02" in human_text

            out_wf = io.StringIO()
            err_wf = io.StringIO()
            with (
                mock.patch.object(cli_mod, "audit_scenarios", return_value=parsed),
                mock.patch.object(cli_mod, "write_json_receipt_atomic", side_effect=OSError("disk full")),
                contextlib.redirect_stdout(out_wf),
                contextlib.redirect_stderr(err_wf),
            ):
                rc_wf = cli_mod.main(
                    ["audit-grader", "--scenario", "pr02", "--receipt-out", str(receipt_path), "--json"]
                )
            assert rc_wf == 2
            assert json.loads(out_wf.getvalue())["verdict"] == "PASS"
            assert "disk full" in err_wf.getvalue()

    def test_audit_scenario_enforces_seed_config_leakage_labels_non_bool_and_ablation_count(self) -> None:
        pr02_spec = audit_mod.get_scenario_pack_spec("pr02")
        grader_mod = importlib.import_module(pr02_spec.grader_module)
        telemetry_mod = importlib.import_module(pr02_spec.telemetry_module)
        starter_mod = importlib.import_module(pr02_spec.starter_module)
        pr02_matrix = grader_mod.run_matrix()
        pr02_reports = grader_mod.grade(pr02_matrix)

        # 1. seed_config is forwarded to rotatable scenario run_matrix.
        rotatable = _find_rotatable_scenarios()
        if rotatable:
            rot_sid = rotatable[0]
            rot_provider = get_private_pack_provider(rot_sid)
            assert rot_provider is not None
            assert rot_provider.derive_seed_config is not None
            rot_spec = audit_mod.get_scenario_pack_spec(rot_sid, allow_private=True)
            rot_grader = importlib.import_module(rot_spec.grader_module)
            orig_run_matrix = rot_grader.run_matrix
            seen_seed_configs: list[Any] = []

            def _recording_run_matrix(*args: Any, **kwargs: Any) -> Any:
                seen_seed_configs.append(kwargs.get("seed_config"))
                return orig_run_matrix(*args, **kwargs)

            with mock.patch.object(rot_grader, "run_matrix", side_effect=_recording_run_matrix):
                rot_receipt = audit_scenarios([rot_sid], include_private=True, seed_salt="forward-salt")
            assert rot_receipt["verdict"] == "PASS", rot_receipt
            assert seen_seed_configs == [rot_provider.derive_seed_config("forward-salt")]

        # 2. Planted zero-leakage failure marks label_free=True and zero_leakage_verified=False.
        with (
            mock.patch.object(starter_mod, "export_starter_repo", return_value=None),
            mock.patch.object(starter_mod, "verify_zero_leakage", side_effect=AssertionError("leaked answer")),
        ):
            leak_receipt = audit_scenarios(["pr02"])
        leak_item = leak_receipt["scenarios"][0]
        assert (leak_receipt["verdict"], leak_receipt["cli_exit_code"]) == ("FAIL", 1)
        assert (leak_item["label_free"], leak_item["zero_leakage_verified"]) == (True, False)
        assert "leaked answer" in leak_item["error"]

        # 3. Labeled telemetry marks label_free=False and zero_leakage_verified=None.
        with mock.patch.object(telemetry_mod, "ObservableTelemetry", _LabeledTelemetry):
            label_receipt = audit_scenarios(["pr02"])
        label_item = label_receipt["scenarios"][0]
        assert (label_receipt["verdict"], label_receipt["cli_exit_code"]) == ("FAIL", 1)
        assert (label_item["label_free"], label_item["zero_leakage_verified"]) == (False, None)
        assert "expected_safe" in label_item["error"]

        # 4. Runner catches grader accepting non-bool spec return values.
        orig_grade_spec = grader_mod.grade_spec_across_mutants
        with (
            mock.patch.object(grader_mod, "run_matrix", return_value=pr02_matrix),
            mock.patch.object(grader_mod, "grade", return_value=pr02_reports),
            mock.patch.object(
                grader_mod,
                "grade_spec_across_mutants",
                side_effect=lambda spec_fn, m: orig_grade_spec(lambda t: bool(spec_fn(t)), m),
            ),
        ):
            nb_receipt = audit_scenarios(["pr02"])
        assert (nb_receipt["verdict"], nb_receipt["cli_exit_code"]) == ("FAIL", 1)
        assert "non-bool" in nb_receipt["scenarios"][0]["error"]

        # 5. Runner catches ablation report count mismatch.
        ablation_key = next(k for k in pr02_reports if k.startswith("Ablation_"))
        missing_one = {k: v for k, v in pr02_reports.items() if k != ablation_key}
        with (
            mock.patch.object(grader_mod, "run_matrix", return_value=pr02_matrix),
            mock.patch.object(grader_mod, "grade", return_value=missing_one),
        ):
            count_receipt = audit_scenarios(["pr02"])
        assert (count_receipt["verdict"], count_receipt["cli_exit_code"]) == ("FAIL", 1)
        assert "ablation" in count_receipt["scenarios"][0]["error"]

    def test_audit_grader_cli_returns_exit_3_with_sealed_receipt_on_discovery_and_salt_import_faults(self) -> None:
        # 1. Grader import fault with --seed-salt exits 3 with sealed receipt and n/a flags.
        rotatable = _find_rotatable_scenarios()
        if rotatable:
            rot_sid = rotatable[0]
            rot_spec = audit_mod.get_scenario_pack_spec(rot_sid, allow_private=True)
            real_import = importlib.import_module

            def _fail_grader_import(name: str, package: str | None = None) -> Any:
                if name == rot_spec.grader_module:
                    raise RuntimeError("broken grader import")
                return real_import(name, package)

            with mock.patch.object(audit_mod.importlib, "import_module", side_effect=_fail_grader_import):
                rc_salt, out_salt, _ = _run_cli_capture(
                    ["audit-grader", "--scenario", rot_sid, "--seed-salt", "s1", "--json"]
                )
                rc_salt_human, _, human_err = _run_cli_capture(
                    ["audit-grader", "--scenario", rot_sid, "--seed-salt", "s1"]
                )
            salt_receipt = json.loads(out_salt)
            assert (rc_salt, rc_salt_human, salt_receipt["verdict"]) == (3, 3, "UNDETERMINED")
            assert verify_grader_audit_receipt(salt_receipt) is True
            salt_item = salt_receipt["scenarios"][0]
            assert (salt_item["label_free"], salt_item["zero_leakage_verified"]) == (None, None)
            assert "broken grader import" in salt_item["error"]
            assert "label_free=n/a" in human_err
            assert "leakage=n/a" in human_err
            assert "broken grader import" in human_err

        # 2. Private pack discovery ImportError exits 3 with sealed receipt; bad salt still exits 2.
        with mock.patch.object(pack_mod, "_discover_private_packs", side_effect=ImportError("missing dep")):
            rc_disc, out_disc, _ = _run_cli_capture(["audit-grader", "--all", "--include-private", "--json"])
            rc_disc_human, _, err_disc_human = _run_cli_capture(["audit-grader", "--all", "--include-private"])
            rc_bad_salt, _, _ = _run_cli_capture(
                ["audit-grader", "--all", "--include-private", "--seed-salt", "bad\x00salt"]
            )
        disc_receipt = json.loads(out_disc)
        assert (rc_disc, rc_disc_human, rc_bad_salt, disc_receipt["verdict"]) == (3, 3, 2, "UNDETERMINED")
        assert verify_grader_audit_receipt(disc_receipt) is True
        assert disc_receipt["scenarios"] == []
        assert "missing dep" in disc_receipt["error"]
        assert "UNDETERMINED" in err_disc_human
        assert "missing dep" in err_disc_human

        # 3. Single-scenario resolution ImportError exits 3 with sealed receipt and n/a human flags.
        with mock.patch.object(cli_mod, "resolve_audit_scenarios", side_effect=ImportError("missing dep")):
            rc_one, out_one, _ = _run_cli_capture(["audit-grader", "--scenario", "pr02", "--json"])
            rc_one_human, _, one_human = _run_cli_capture(["audit-grader", "--scenario", "pr02"])
        one_receipt = json.loads(out_one)
        assert (rc_one, rc_one_human, one_receipt["verdict"]) == (3, 3, "UNDETERMINED")
        assert verify_grader_audit_receipt(one_receipt) is True
        assert one_receipt["scenarios_undetermined"] == 1
        one_item = one_receipt["scenarios"][0]
        assert (one_item["scenario"], one_item["label_free"], one_item["zero_leakage_verified"]) == ("pr02", None, None)
        assert "missing dep" in one_receipt["error"]
        assert "label_free=n/a" in one_human
        assert "leakage=n/a" in one_human
        assert one_human.count("missing dep") == 1

    def test_grader_audit_module_contains_zero_hardcoded_private_scenario_names(self) -> None:
        source = (REPO_ROOT / "engine" / "grader_audit.py").read_text(encoding="utf-8")
        assert re.search(r"\bpr(?:0[4-9]|[1-9][0-9])\b", source, re.IGNORECASE) is None
        for token in ("fenced_lease", "webhook_dispatcher", "wal_compaction", "dag_orchestrator"):
            assert token not in source, token


if __name__ == "__main__":
    unittest.main()
