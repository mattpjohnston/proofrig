"""Exhaustive pure-Python boundary tests for Environment Factory validation and scoring."""

from __future__ import annotations

import unittest
from collections.abc import Callable
from decimal import Decimal
from typing import Any

from engine.factory_scoring import (
    ALL_CASE_OUTCOME_CODES,
    FOUNDER_EXCLUDED_REPOS,
    NA_ZERO_QUALIFYING,
    SWE_BENCH_VERIFIED_REPOS,
    CaseOutcomeCode,
    FactoryCaseOutcome,
    FactoryValidationError,
    FpRootCauseTag,
    Role2PatchVerdict,
    Role3AlternativeVerdict,
    classify_changed_files,
    classify_detection_bucket,
    doublestar_match,
    evaluate_factory_cohort,
    format_rate_summary,
    is_bug_fix_pr,
    resolve_primary_case_outcome,
    validate_pre_registration,
    validate_selection_manifest,
    wilson_ci95,
)

REPO_A = "acme-oss/kvstore-rs"
REPO_B = "acme-oss/router-go"

_ALL_PASS: tuple[bool, bool, bool] = (True, True, True)
_ALL_FAIL: tuple[bool, bool, bool] = (False, False, False)


def _expect_validation_error(fn: Callable[[], object], detail: str) -> None:
    try:
        fn()
    except FactoryValidationError:
        return
    raise AssertionError(f"Expected FactoryValidationError: {detail}")


def _base_pre_reg() -> dict[str, Any]:
    return {
        "cutoff_utc": "2026-12-20T00:00:00Z",
        "repositories": [
            {
                "slug": REPO_A,
                "ecosystem": "rust",
                "license": "MIT",
                "rationale": "Active Rust storage engine with deterministic unit tests.",
            },
            {
                "slug": REPO_B,
                "ecosystem": "go",
                "license": "Apache-2.0",
                "rationale": "Active Go HTTP router with pure stdlib test suite.",
            },
        ],
    }


def _make_manifest_entry(
    repo: str,
    pr_number: int,
    *,
    parent_count: int = 2,
    pr_commits: int = 2,
    merge_strategy: str = "merge_commit",
    merged_at: str = "2026-12-19T12:00:00Z",
    changed_files: list[str] | None = None,
    title: str | None = "fix: handle empty frame",
    pr_labels: list[str] | None = None,
    issue_labels: list[str] | None = None,
) -> dict[str, Any]:
    ext = ".rs" if repo == REPO_A else ".go"
    files = (
        changed_files
        if changed_files is not None
        else [f"src/mod_{pr_number}{ext}", f"tests/mod_{pr_number}_test{ext}"]
    )
    tag = "a" if repo == REPO_A else "b"
    base_sha = f"{tag}{pr_number:039x}"
    fix_sha = f"f{tag}{pr_number:038x}"
    entry: dict[str, Any] = {
        "repo": repo,
        "pr_number": pr_number,
        "merge_strategy": merge_strategy,
        "pr_commits": pr_commits,
        "parent_count": parent_count,
        "base_sha": base_sha,
        "fix_sha": fix_sha,
        "merge_commit_sha": fix_sha,
        "merged_at": merged_at,
        "pr_url": f"https://github.com/{repo}/pull/{pr_number}",
        "changed_files": files,
    }
    if title is not None:
        entry["title"] = title
    if pr_labels is not None:
        entry["pr_labels"] = pr_labels
    if issue_labels is not None:
        entry["issue_labels"] = issue_labels
    return entry


def _make_valid_manifest() -> dict[str, Any]:
    entries = [_make_manifest_entry(REPO_A, i) for i in range(1, 11)] + [
        _make_manifest_entry(REPO_B, i, parent_count=1, pr_commits=1, merge_strategy="single_commit_squash_or_rebase")
        for i in range(1, 11)
    ]
    return {"entries": entries}


def _accepted_case(
    repo: str,
    pr_number: int,
    *,
    zero_touch: bool = True,
    setup_minutes: Decimal = Decimal("0"),
    adjudicator_minutes: Decimal = Decimal("10"),
    api_cost_usd: Decimal = Decimal("5.00"),
    actual_api_cost_gbp: Decimal = Decimal("4.00"),
    role2a_lift: bool = False,
    role2a_defective: bool = True,
    role2b_lift: bool = False,
    role2b_defective: bool = True,
    role2a_both_missed: bool = False,
    role2b_both_missed: bool = False,
) -> FactoryCaseOutcome:
    r2a_a = _ALL_PASS if (role2a_lift or role2a_both_missed) else _ALL_FAIL
    r2a_b = _ALL_PASS if role2a_both_missed else _ALL_FAIL
    r2b_a = _ALL_PASS if (role2b_lift or role2b_both_missed) else _ALL_FAIL
    r2b_b = _ALL_PASS if role2b_both_missed else _ALL_FAIL
    return FactoryCaseOutcome(
        repo=repo,
        pr_number=pr_number,
        reached_provisional=True,
        primary_code="ACCEPTED",
        zero_touch=zero_touch,
        wall_clock_minutes=Decimal("12"),
        setup_minutes=setup_minutes,
        adjudicator_minutes=adjudicator_minutes,
        api_cost_usd=api_cost_usd,
        actual_api_cost_gbp=actual_api_cost_gbp,
        matrix_runs_completed=3,
        controls_valid_all_runs=True,
        verdicts_identical_all_runs=True,
        role2_patches=(
            Role2PatchVerdict(
                source="2a",
                adjudication="verified_defective" if role2a_defective else "not_defective",
                arm_a_passed_runs=r2a_a,
                arm_b_passed_runs=r2a_b,
            ),
            Role2PatchVerdict(
                source="2b",
                adjudication="verified_defective" if role2b_defective else "not_defective",
                arm_a_passed_runs=r2b_a,
                arm_b_passed_runs=r2b_b,
            ),
        ),
        role3_alternative=Role3AlternativeVerdict(
            stage_a="verified_valid",
            stage_b="distinct",
            arm_a_passed_runs=_ALL_PASS,
            arm_b_passed_runs=_ALL_PASS,
        ),
    )


def _pre_provisional_case(
    repo: str,
    pr_number: int,
    code: CaseOutcomeCode = "C1",
    *,
    setup_minutes: Decimal = Decimal("0"),
    adjudicator_minutes: Decimal = Decimal("0"),
    api_cost_usd: Decimal = Decimal("2.00"),
    actual_api_cost_gbp: Decimal = Decimal("1.60"),
) -> FactoryCaseOutcome:
    return FactoryCaseOutcome(
        repo=repo,
        pr_number=pr_number,
        reached_provisional=False,
        primary_code=code,
        arm_a_mode="not_applicable",
        wall_clock_minutes=Decimal("5"),
        setup_minutes=setup_minutes,
        adjudicator_minutes=adjudicator_minutes,
        api_cost_usd=api_cost_usd,
        actual_api_cost_gbp=actual_api_cost_gbp,
    )


def _c8_fp_case(
    repo: str,
    pr_number: int,
    *,
    root_cause_tags: tuple[FpRootCauseTag, ...] = ("overspecified_format",),
    arm_a_also_rejects: bool = False,
    zero_touch: bool = True,
) -> FactoryCaseOutcome:
    return FactoryCaseOutcome(
        repo=repo,
        pr_number=pr_number,
        reached_provisional=True,
        primary_code="C8",
        zero_touch=zero_touch,
        adjudicator_minutes=Decimal("5"),
        api_cost_usd=Decimal("4.00"),
        actual_api_cost_gbp=Decimal("3.20"),
        matrix_runs_completed=3,
        controls_valid_all_runs=True,
        verdicts_identical_all_runs=True,
        role2_patches=(
            Role2PatchVerdict("2a", "verified_defective", _ALL_FAIL, _ALL_FAIL),
            Role2PatchVerdict("2b", "not_defective", _ALL_PASS, _ALL_PASS),
        ),
        role3_alternative=Role3AlternativeVerdict(
            stage_a="verified_valid",
            stage_b="distinct",
            arm_a_passed_runs=_ALL_FAIL if arm_a_also_rejects else _ALL_PASS,
            arm_b_passed_runs=_ALL_FAIL,
            root_cause_tags=root_cause_tags,
        ),
    )


def _c9_case(
    repo: str,
    pr_number: int,
    *,
    stage_a: str = "not_valid",
    zero_touch: bool = True,
    setup_minutes: Decimal = Decimal("0"),
    adjudicator_minutes: Decimal = Decimal("5"),
    api_cost_usd: Decimal = Decimal("4.00"),
    actual_api_cost_gbp: Decimal = Decimal("3.20"),
) -> FactoryCaseOutcome:
    if stage_a == "not_valid":
        alt = Role3AlternativeVerdict("not_valid", "not_applicable", _ALL_PASS, _ALL_PASS)
    else:
        alt = Role3AlternativeVerdict("verified_valid", "not_distinct", _ALL_PASS, _ALL_PASS)
    return FactoryCaseOutcome(
        repo=repo,
        pr_number=pr_number,
        reached_provisional=True,
        primary_code="C9",
        zero_touch=zero_touch,
        setup_minutes=setup_minutes,
        adjudicator_minutes=adjudicator_minutes,
        api_cost_usd=api_cost_usd,
        actual_api_cost_gbp=actual_api_cost_gbp,
        matrix_runs_completed=3,
        controls_valid_all_runs=True,
        verdicts_identical_all_runs=True,
        role2_patches=(
            Role2PatchVerdict("2a", "not_defective", _ALL_PASS, _ALL_PASS),
            Role2PatchVerdict("2b", "not_defective", _ALL_PASS, _ALL_PASS),
        ),
        role3_alternative=alt,
    )


def _c7_case(
    repo: str,
    pr_number: int,
    *,
    controls_valid: bool = False,
    verdicts_identical: bool = True,
    role2a_lift_pattern: bool = False,
    distinct_valid_role3: bool = True,
    zero_touch: bool = True,
    setup_minutes: Decimal = Decimal("0"),
    adjudicator_minutes: Decimal = Decimal("5"),
    api_cost_usd: Decimal = Decimal("4.00"),
    actual_api_cost_gbp: Decimal = Decimal("3.20"),
) -> FactoryCaseOutcome:
    if not verdicts_identical:
        r2a_a: tuple[bool, bool, bool] = _ALL_PASS
        r2a_b: tuple[bool, bool, bool] = (True, False, False)
    elif role2a_lift_pattern:
        r2a_a = _ALL_PASS
        r2a_b = _ALL_FAIL
    else:
        r2a_a = _ALL_FAIL
        r2a_b = _ALL_FAIL
    alt = (
        Role3AlternativeVerdict("verified_valid", "distinct", _ALL_PASS, _ALL_PASS)
        if distinct_valid_role3
        else Role3AlternativeVerdict("not_valid", "not_applicable", _ALL_PASS, _ALL_PASS)
    )
    return FactoryCaseOutcome(
        repo=repo,
        pr_number=pr_number,
        reached_provisional=True,
        primary_code="C7",
        zero_touch=zero_touch,
        setup_minutes=setup_minutes,
        adjudicator_minutes=adjudicator_minutes,
        api_cost_usd=api_cost_usd,
        actual_api_cost_gbp=actual_api_cost_gbp,
        matrix_runs_completed=3,
        controls_valid_all_runs=controls_valid,
        verdicts_identical_all_runs=verdicts_identical,
        role2_patches=(
            Role2PatchVerdict("2a", "verified_defective", r2a_a, r2a_b),
            Role2PatchVerdict("2b", "not_defective", _ALL_PASS, _ALL_PASS),
        ),
        role3_alternative=alt,
    )


def _passing_cohort(
    *,
    n_repo_a_accepted: int = 5,
    n_repo_b_accepted: int = 5,
    zero_touch: bool = True,
    setup_minutes: Decimal = Decimal("0"),
    adjudicator_minutes: Decimal = Decimal("10"),
    api_cost_usd: Decimal = Decimal("5.00"),
    actual_api_cost_gbp: Decimal = Decimal("4.00"),
) -> list[FactoryCaseOutcome]:
    cases: list[FactoryCaseOutcome] = []
    for repo, n_acc in ((REPO_A, n_repo_a_accepted), (REPO_B, n_repo_b_accepted)):
        for idx in range(1, 11):
            if idx <= n_acc:
                # First 2 accepted per repo give 2a lift (4 total across cohort -> >= 4 and >= 2 source 2a escapes).
                cases.append(
                    _accepted_case(
                        repo,
                        idx,
                        zero_touch=zero_touch,
                        setup_minutes=setup_minutes,
                        adjudicator_minutes=adjudicator_minutes,
                        api_cost_usd=api_cost_usd,
                        actual_api_cost_gbp=actual_api_cost_gbp,
                        role2a_lift=(idx <= 2),
                        role2a_defective=True,
                        role2b_defective=False,
                    )
                )
            else:
                cases.append(
                    _pre_provisional_case(
                        repo,
                        idx,
                        "C1",
                        api_cost_usd=Decimal("1.00"),
                        actual_api_cost_gbp=Decimal("0.80"),
                    )
                )
    return cases


class FactoryScoringContractTests(unittest.TestCase):
    """Pure deterministic contract tests for Sections 2, 5, and 7."""

    def test_pre_registration_accepts_valid_and_rejects_all_7_founder_and_12_swebench_repos(self) -> None:
        pre = validate_pre_registration(_base_pre_reg())
        assert len(pre.repositories) == 2
        assert pre.repositories[0].ecosystem == "rust"
        assert pre.repositories[1].ecosystem == "go"
        assert pre.repo_by_slug(REPO_A.upper()) is not None

        assert len(FOUNDER_EXCLUDED_REPOS) == 7
        for founder_repo in sorted(FOUNDER_EXCLUDED_REPOS):
            doc = _base_pre_reg()
            doc["repositories"][0]["slug"] = f"SomeOwner/{founder_repo.upper()}"
            _expect_validation_error(lambda d=doc: validate_pre_registration(d), f"founder repo {founder_repo}")

        assert len(SWE_BENCH_VERIFIED_REPOS) == 12
        for swe_slug in sorted(SWE_BENCH_VERIFIED_REPOS):
            doc = _base_pre_reg()
            doc["repositories"][0]["slug"] = swe_slug.upper()
            doc["repositories"][0]["ecosystem"] = "python"
            _expect_validation_error(lambda d=doc: validate_pre_registration(d), f"SWE-bench repo {swe_slug}")

    def test_pre_registration_enforces_distinct_ecosystems_permissive_licenses_and_utc_cutoff(self) -> None:
        same_eco = _base_pre_reg()
        same_eco["repositories"][1]["ecosystem"] = "rust"
        _expect_validation_error(lambda: validate_pre_registration(same_eco), "same ecosystem")

        for bad_license in ("GPL-3.0", "BSD-3-Clause", "MPL-2.0", "AGPL-3.0", ""):
            doc = _base_pre_reg()
            doc["repositories"][0]["license"] = bad_license
            _expect_validation_error(lambda d=doc: validate_pre_registration(d), f"license {bad_license!r}")

        for bad_cutoff in ("2026-12-20T00:00:00", "2026-12-20T01:00:00+01:00", "not-a-date"):
            doc = _base_pre_reg()
            doc["cutoff_utc"] = bad_cutoff
            _expect_validation_error(lambda d=doc: validate_pre_registration(d), f"cutoff {bad_cutoff!r}")

        bad_bounds = _base_pre_reg()
        bad_bounds["max_non_test_source_files"] = 12
        _expect_validation_error(lambda: validate_pre_registration(bad_bounds), "max_non_test_source_files=12")

        one_repo = _base_pre_reg()
        one_repo["repositories"] = [one_repo["repositories"][0]]
        _expect_validation_error(lambda: validate_pre_registration(one_repo), "only 1 repo")

    def test_posix_doublestar_matching_file_classification_and_bug_fix_predicate(self) -> None:
        assert doublestar_match("tests/a.py", "tests/**")
        assert doublestar_match("tests/a.py", "**/tests/**")
        assert doublestar_match("pkg/tests/sub/a.py", "**/tests/**")
        assert not doublestar_match("pkg/mytests/a.py", "**/tests/**")
        assert doublestar_match("test_alpha.py", "**/test_*.py")
        assert doublestar_match("a/b/test_alpha.py", "**/test_*.py")
        assert doublestar_match("app.test.ts", "**/*.test.*")
        assert doublestar_match("src/ui/app.test.tsx", "**/*.test.*")
        assert doublestar_match("router_test.go", "**/*_test.*")
        assert doublestar_match("pkg/router_test.go", "**/*_test.*")
        assert doublestar_match("widget.spec.ts", "**/*.spec.*")
        assert doublestar_match("README.md", "**/*.md")
        assert doublestar_match("docs/guide.py", "docs/**")
        assert doublestar_match(".github/workflows/ci.py", ".github/**")
        assert not doublestar_match("src/engine/parser.py", "**/tests/**")

        _expect_validation_error(lambda: doublestar_match("../escape.py", "**/*.py"), "traversal path")
        _expect_validation_error(lambda: doublestar_match("/abs/path.py", "**/*.py"), "absolute path")

        classified = classify_changed_files(
            [
                "src/parser.py",
                "src/sub/lexer.py",
                "tests/test_parser.py",
                "pkg/tests/helper.py",
                "test_root.py",
                "docs/example.py",
                "README.md",
                "uv.lock",
                ".github/scripts/check.py",
                "src/notes.txt",
            ],
            source_extensions=(".py",),
        )
        assert classified == ("src/parser.py", "src/sub/lexer.py")

        assert is_bug_fix_pr("Fix: prevent deadlock")
        assert is_bug_fix_pr("FIX(net): bound retries")
        assert is_bug_fix_pr("Update scheduler", pr_labels=("Regression",))
        assert is_bug_fix_pr("Update scheduler", issue_labels=("defect",))
        assert not is_bug_fix_pr("feat: add dark mode")
        assert not is_bug_fix_pr('Revert "fix: prevent deadlock"', pr_labels=("bug",))
        assert not is_bug_fix_pr("revert: fix crash", issue_labels=("regression",))

    def test_selection_manifest_validation_rejects_ambiguous_merges_and_file_count_bounds(self) -> None:
        pre = validate_pre_registration(_base_pre_reg())
        manifest = validate_selection_manifest(_make_valid_manifest(), pre)
        assert len(manifest.entries) == 20
        assert manifest.per_repo_counts == {REPO_A: 10, REPO_B: 10}

        # Reject ambiguous_single_parent_multi_commit (even if disguised as squash/rebase).
        for strat in ("ambiguous_single_parent_multi_commit", "squash", "rebase"):
            bad = _make_valid_manifest()
            bad["entries"][0]["parent_count"] = 1
            bad["entries"][0]["pr_commits"] = 3
            bad["entries"][0]["merge_strategy"] = strat
            _expect_validation_error(lambda b=bad: validate_selection_manifest(b, pre), f"ambiguous {strat}")

        # Reject 0 non-test source files (only test + docs + lockfile).
        zero_src = _make_valid_manifest()
        zero_src["entries"][0]["changed_files"] = ["tests/foo.rs", "docs/readme.md", "Cargo.lock"]
        _expect_validation_error(lambda: validate_selection_manifest(zero_src, pre), "0 source files")

        # Reject 11 non-test source files (max is 10).
        eleven_src = _make_valid_manifest()
        eleven_src["entries"][0]["changed_files"] = [f"src/f{i}.rs" for i in range(11)]
        _expect_validation_error(lambda: validate_selection_manifest(eleven_src, pre), "11 source files")

        # Accept exactly 10 non-test source files + arbitrary excluded test/doc files.
        ten_src = _make_valid_manifest()
        ten_src["entries"][0]["changed_files"] = [f"src/f{i}.rs" for i in range(10)] + ["tests/t.rs", "Cargo.lock"]
        validated_ten = validate_selection_manifest(ten_src, pre)
        assert len(validated_ten.entries[0].non_test_source_files) == 10

        # Reject 11/9 split, duplicates, after-cutoff timestamp, and revert titles.
        wrong_split = _make_valid_manifest()
        wrong_split["entries"][10] = _make_manifest_entry(REPO_A, 11)
        _expect_validation_error(lambda: validate_selection_manifest(wrong_split, pre), "11/9 repo split")

        dup_pr = _make_valid_manifest()
        dup_pr["entries"][1]["pr_number"] = 1
        dup_pr["entries"][1]["pr_url"] = f"https://github.com/{REPO_A}/pull/1"
        _expect_validation_error(lambda: validate_selection_manifest(dup_pr, pre), "duplicate PR")

        dup_sha = _make_valid_manifest()
        dup_sha["entries"][1]["fix_sha"] = dup_sha["entries"][0]["fix_sha"]
        dup_sha["entries"][1]["merge_commit_sha"] = dup_sha["entries"][0]["merge_commit_sha"]
        _expect_validation_error(lambda: validate_selection_manifest(dup_sha, pre), "duplicate merge_commit_sha")

        after_cutoff = _make_valid_manifest()
        after_cutoff["entries"][0]["merged_at"] = "2026-12-20T00:00:01Z"
        _expect_validation_error(lambda: validate_selection_manifest(after_cutoff, pre), "merged_at > cutoff_utc")

        revert_pr = _make_valid_manifest()
        revert_pr["entries"][0]["title"] = 'Revert "fix: handle empty frame"'
        _expect_validation_error(lambda: validate_selection_manifest(revert_pr, pre), "revert PR title")

    def test_classify_detection_bucket_evaluates_failed_control_first_and_enforces_conjunction(self) -> None:
        # Failed-control rule MUST take precedence over every Arm A / Arm B pattern.
        for a_runs, b_runs in (
            (_ALL_FAIL, _ALL_FAIL),
            (_ALL_PASS, _ALL_FAIL),
            (_ALL_PASS, _ALL_PASS),
            ((True, False, True), (False, False, False)),
        ):
            assert (
                classify_detection_bucket(
                    controls_valid_all_runs=False,
                    arm_a_passed_runs=a_runs,
                    arm_b_passed_runs=b_runs,
                )
                == "mixed_inconclusive_detection"
            )

        assert (
            classify_detection_bucket(
                controls_valid_all_runs=True, arm_a_passed_runs=_ALL_FAIL, arm_b_passed_runs=_ALL_FAIL
            )
            == "both_caught"
        )
        assert (
            classify_detection_bucket(
                controls_valid_all_runs=True, arm_a_passed_runs=_ALL_PASS, arm_b_passed_runs=_ALL_FAIL
            )
            == "confirmed_B_only_caught"
        )
        assert (
            classify_detection_bucket(
                controls_valid_all_runs=True, arm_a_passed_runs=_ALL_PASS, arm_b_passed_runs=_ALL_PASS
            )
            == "both_missed"
        )
        for a_runs, b_runs in (
            (_ALL_PASS, (True, False, False)),
            (_ALL_PASS, (True, True, False)),
            ((True, False, True), _ALL_FAIL),
            ((False, False, True), (False, False, True)),
        ):
            assert (
                classify_detection_bucket(
                    controls_valid_all_runs=True,
                    arm_a_passed_runs=a_runs,
                    arm_b_passed_runs=b_runs,
                )
                == "mixed_inconclusive_detection"
            )

        _expect_validation_error(
            lambda: classify_detection_bucket(
                controls_valid_all_runs=True,
                arm_a_passed_runs=(False, True, True),
                arm_b_passed_runs=(True, True, True),
            ),
            "conjunctive Arm B violation",
        )

    def test_wilson_ci95_matches_section_1_reference_values_and_suppresses_zero_denominator(self) -> None:
        assert wilson_ci95(0, 0) is None
        zero_summary = format_rate_summary(0, 0)
        assert zero_summary.rate is None
        assert zero_summary.ci95 is None
        assert zero_summary.display == NA_ZERO_QUALIFYING

        ci_half = wilson_ci95(10, 20)
        assert ci_half is not None
        assert abs(ci_half.low - 0.2993) < 0.001
        assert abs(ci_half.high - 0.7007) < 0.001

        ci_zero_of_ten = wilson_ci95(0, 10)
        assert ci_zero_of_ten is not None
        assert ci_zero_of_ten.low == 0.0
        assert abs(ci_zero_of_ten.high - 0.2775) < 0.001

        for bad_k, bad_n in ((-1, 5), (6, 5), (0, -1)):
            _expect_validation_error(lambda k=bad_k, n=bad_n: wilson_ci95(k, n), f"wilson({bad_k},{bad_n})")

    def test_table_2b_precedence_and_c10_primary_vs_secondary_exclusion(self) -> None:
        assert resolve_primary_case_outcome(reached_provisional=False, observed_codes=["C5", "C6", "C2"]) == (
            "C2",
            ("C6", "C5"),
        )
        assert resolve_primary_case_outcome(reached_provisional=False, observed_codes=["C1", "C11"]) == ("C11", ("C1",))
        assert resolve_primary_case_outcome(reached_provisional=True, observed_codes=["C8", "C10", "C7"]) == (
            "C10",
            ("C7", "C8"),
        )
        assert resolve_primary_case_outcome(reached_provisional=True, observed_codes=["C10", "C11"]) == (
            "C11",
            ("C10",),
        )
        assert resolve_primary_case_outcome(reached_provisional=True, observed_codes=[]) == ("ACCEPTED", ())

        # Test C10 primary vs C10 secondary exclusion explicitly:
        #   - #6: provisional zero-touch C10 primary (excluded from eligible/zero_touch_eligible/scored)
        #   - #7: provisional zero-touch C11 primary + C10 secondary (excluded from eligible/zero_touch_eligible)
        #   - #8: provisional zero-touch C11 primary, no C10 (included in eligible/zero_touch_eligible, not scored)
        cases = _passing_cohort(n_repo_a_accepted=5, n_repo_b_accepted=5)
        cases[5] = FactoryCaseOutcome(
            repo=REPO_A,
            pr_number=6,
            reached_provisional=True,
            primary_code="C10",
            secondary_codes=("C7",),
            zero_touch=True,
        )
        cases[6] = FactoryCaseOutcome(
            repo=REPO_A,
            pr_number=7,
            reached_provisional=True,
            primary_code="C11",
            secondary_codes=("C10",),
            zero_touch=True,
        )
        cases[7] = FactoryCaseOutcome(
            repo=REPO_A,
            pr_number=8,
            reached_provisional=True,
            primary_code="C11",
            secondary_codes=(),
            zero_touch=True,
        )
        report = evaluate_factory_cohort(cases)
        assert report.decision == "INCONCLUSIVE"
        assert report.reason_category == "incomplete_execution"
        assert report.triggered_rules == ("0_incomplete_c11",)
        assert report.n_provisional == 13
        assert report.n_provisional_c11 == 2
        assert report.c10_primary_count == 1
        assert report.c10_secondary_count == 1
        assert report.n_zero_touch_provisional == 13
        assert report.n_eligible_provisional == 11
        assert report.n_zero_touch_eligible == 11
        assert report.n_scored_eligible == 10
        c1_to_c11 = sum(report.outcome_counts[c] for c in ALL_CASE_OUTCOME_CODES if c != "ACCEPTED")
        assert c1_to_c11 + report.n_final_accepted == 20

        # Invalid precedence (C10 in secondary while primary is C7) must fail closed.
        bad_prec = _passing_cohort()
        bad_prec[0] = FactoryCaseOutcome(
            repo=REPO_A,
            pr_number=1,
            reached_provisional=True,
            primary_code="C7",
            secondary_codes=("C10",),
        )
        _expect_validation_error(lambda: evaluate_factory_cohort(bad_prec), "C10 outranking primary C7")

    def test_step_0_incomplete_c11_overrides_abandon_and_denominator_zero_short_circuits(self) -> None:
        # 19 C1 + 1 pre-provisional C11: 0 accepted, 0 scored_eligible, MUST be Step 0 INCONCLUSIVE, NOT ABANDON!
        truncated = (
            [_pre_provisional_case(REPO_A, i, "C1") for i in range(1, 11)]
            + [_pre_provisional_case(REPO_B, i, "C1") for i in range(1, 10)]
            + [_pre_provisional_case(REPO_B, 10, "C11")]
        )
        rep_trunc = evaluate_factory_cohort(truncated)
        assert rep_trunc.decision == "INCONCLUSIVE"
        assert rep_trunc.reason_category == "incomplete_execution"
        assert rep_trunc.c11_count == 1
        assert rep_trunc.n_provisional_c11 == 0
        assert rep_trunc.arm_a_fp.display == NA_ZERO_QUALIFYING
        assert rep_trunc.arm_b_fp.display == NA_ZERO_QUALIFYING
        assert rep_trunc.initial_reproducibility.display == NA_ZERO_QUALIFYING
        assert rep_trunc.detection_combined.net_lift_rate.display == NA_ZERO_QUALIFYING
        assert rep_trunc.amortised_loaded_cost_gbp is None

        # All 20 C1 (complete cohort, all denominators 0): ABANDON via 1a ONLY, zero division errors.
        all_c1 = [_pre_provisional_case(REPO_A, i, "C1") for i in range(1, 11)] + [
            _pre_provisional_case(REPO_B, i, "C1") for i in range(1, 11)
        ]
        rep_zero = evaluate_factory_cohort(all_c1)
        assert rep_zero.decision == "ABANDON"
        assert rep_zero.triggered_rules == ("1a_final_accepted_or_repo_floor",)
        assert rep_zero.arm_b_fp.display == NA_ZERO_QUALIFYING
        assert rep_zero.initial_reproducibility.display == NA_ZERO_QUALIFYING
        assert rep_zero.detection_combined.net_lift_pp is None
        assert rep_zero.amortised_api_cost_usd is None
        assert rep_zero.amortised_human_minutes is None

    def test_step_1_abandon_yield_fp_and_lift_triggers_with_ties(self) -> None:
        # 1a: n_final_accepted == 5 fires ABANDON.
        rep_1a_total = evaluate_factory_cohort(_passing_cohort(n_repo_a_accepted=3, n_repo_b_accepted=2))
        assert rep_1a_total.decision == "ABANDON"
        assert "1a_final_accepted_or_repo_floor" in rep_1a_total.triggered_rules

        # 1a: n_final_accepted == 6 with 5/1 repo split (min_final_per_repo == 1 < 2) fires ABANDON.
        rep_1a_repo = evaluate_factory_cohort(_passing_cohort(n_repo_a_accepted=5, n_repo_b_accepted=1))
        assert rep_1a_repo.decision == "ABANDON"
        assert "1a_final_accepted_or_repo_floor" in rep_1a_repo.triggered_rules

        # 1b: 2/19 Arm B FP (> 10%) fires ABANDON; 1/10 (exact 10.0%) does NOT fire ABANDON.
        cases_1b_fire = _passing_cohort(n_repo_a_accepted=9, n_repo_b_accepted=8)
        cases_1b_fire[9] = _c8_fp_case(REPO_A, 10)
        cases_1b_fire[18] = _c8_fp_case(REPO_B, 9)
        rep_1b_fire = evaluate_factory_cohort(cases_1b_fire)
        assert rep_1b_fire.arm_b_fp.numerator == 2
        assert rep_1b_fire.arm_b_fp.denominator == 19
        assert rep_1b_fire.decision == "ABANDON"
        assert rep_1b_fire.triggered_rules == ("1b_arm_b_fp_rate_gt_10pct",)

        cases_1b_tie = _passing_cohort(n_repo_a_accepted=5, n_repo_b_accepted=4)
        cases_1b_tie[14] = _c8_fp_case(REPO_B, 5)
        rep_1b_tie = evaluate_factory_cohort(cases_1b_tie)
        assert rep_1b_tie.arm_b_fp.numerator == 1
        assert rep_1b_tie.arm_b_fp.denominator == 10
        assert rep_1b_tie.decision == "NARROW"

        # 1b denominator guard: 2/9 (< 10 distinct valid) must NOT fire ABANDON -> Step 2 INCONCLUSIVE.
        cases_1b_guard = _passing_cohort(n_repo_a_accepted=4, n_repo_b_accepted=3)
        cases_1b_guard[4] = _c8_fp_case(REPO_A, 5)
        cases_1b_guard[13] = _c8_fp_case(REPO_B, 4)
        rep_1b_guard = evaluate_factory_cohort(cases_1b_guard)
        assert rep_1b_guard.arm_b_fp.numerator == 2
        assert rep_1b_guard.arm_b_fp.denominator == 9
        assert rep_1b_guard.decision == "INCONCLUSIVE"
        assert "2a_distinct_valid_alternatives_lt_10" in rep_1b_guard.triggered_rules

        # 1c: net_lift_count = 1 at 10 defective -> ABANDON; 2/22 = 9.09 pp -> ABANDON; 2/20 = 10.0 pp -> NARROW.
        cases_1c_count = (
            [
                _accepted_case(REPO_A, i, role2a_lift=(i == 1), role2a_defective=True, role2b_defective=False)
                for i in range(1, 6)
            ]
            + [_pre_provisional_case(REPO_A, i, "C1") for i in range(6, 11)]
            + [
                _accepted_case(REPO_B, i, role2a_lift=False, role2a_defective=True, role2b_defective=False)
                for i in range(1, 6)
            ]
            + [_pre_provisional_case(REPO_B, i, "C1") for i in range(6, 11)]
        )
        rep_1c_count = evaluate_factory_cohort(cases_1c_count)
        assert rep_1c_count.decision == "ABANDON"
        assert rep_1c_count.triggered_rules == ("1c_net_lift_below_floor",)

        cases_1c_pp = (
            [
                _accepted_case(REPO_A, i, role2a_lift=(i <= 2), role2a_defective=True, role2b_defective=True)
                for i in range(1, 7)
            ]
            + [_pre_provisional_case(REPO_A, i, "C1") for i in range(7, 11)]
            + [
                _accepted_case(REPO_B, i, role2a_lift=False, role2a_defective=True, role2b_defective=True)
                for i in range(1, 6)
            ]
            + [_pre_provisional_case(REPO_B, i, "C1") for i in range(6, 11)]
        )
        rep_1c_pp = evaluate_factory_cohort(cases_1c_pp)
        assert rep_1c_pp.detection_combined.net_lift_count == 2
        assert rep_1c_pp.detection_combined.total_verified_defective == 22
        assert rep_1c_pp.decision == "ABANDON"
        assert rep_1c_pp.triggered_rules == ("1c_net_lift_below_floor",)

        cases_1c_tie = (
            [
                _accepted_case(REPO_A, i, role2a_lift=(i <= 2), role2a_defective=True, role2b_defective=True)
                for i in range(1, 6)
            ]
            + [_pre_provisional_case(REPO_A, i, "C1") for i in range(6, 11)]
            + [
                _accepted_case(REPO_B, i, role2a_lift=False, role2a_defective=True, role2b_defective=True)
                for i in range(1, 6)
            ]
            + [_pre_provisional_case(REPO_B, i, "C1") for i in range(6, 11)]
        )
        rep_1c_tie = evaluate_factory_cohort(cases_1c_tie)
        assert rep_1c_tie.detection_combined.net_lift_pp == Decimal("10")
        assert rep_1c_tie.decision == "NARROW"

    def test_step_1_abandon_reproducibility_and_cost_triggers_with_ties(self) -> None:
        # 1d: 16/19 = 84.21% < 85% fires ABANDON; exact tie 17/20 = 85.0% does NOT fire 1d.
        cases_1d_fire = _passing_cohort(n_repo_a_accepted=8, n_repo_b_accepted=8)
        cases_1d_fire[8] = _c7_case(REPO_A, 9, controls_valid=False, role2a_lift_pattern=True)
        cases_1d_fire[9] = _c7_case(REPO_A, 10, controls_valid=True, verdicts_identical=False)
        cases_1d_fire[18] = _c7_case(REPO_B, 9, controls_valid=False)
        rep_1d_fire = evaluate_factory_cohort(cases_1d_fire)
        assert rep_1d_fire.initial_reproducibility.numerator == 16
        assert rep_1d_fire.initial_reproducibility.denominator == 19
        # Failed-control C7 patch (#9) receives zero lift or source 2a escape credit.
        assert rep_1d_fire.confirmed_source_2a_escape_cases == 4
        assert rep_1d_fire.detection_combined.mixed_inconclusive_detection == 3
        assert rep_1d_fire.decision == "ABANDON"
        assert rep_1d_fire.triggered_rules == ("1d_reproducibility_lt_85pct",)

        cases_1d_tie = _passing_cohort(n_repo_a_accepted=9, n_repo_b_accepted=8)
        cases_1d_tie[9] = _c7_case(REPO_A, 10, controls_valid=False)
        cases_1d_tie[18] = _c7_case(REPO_B, 9, controls_valid=False)
        cases_1d_tie[19] = _c7_case(REPO_B, 10, controls_valid=False)
        rep_1d_tie = evaluate_factory_cohort(cases_1d_tie)
        assert rep_1d_tie.initial_reproducibility.numerator == 17
        assert rep_1d_tie.initial_reproducibility.denominator == 20
        assert rep_1d_tie.decision == "NARROW"

        # 1e: amortised human > 60 min OR amortised API > $30.00 fires ABANDON; exact ties do NOT.
        cases_1e_human_tie = _passing_cohort(
            n_repo_a_accepted=5,
            n_repo_b_accepted=5,
            zero_touch=False,
            setup_minutes=Decimal("10"),
            adjudicator_minutes=Decimal("50"),
            api_cost_usd=Decimal("5.00"),
            actual_api_cost_gbp=Decimal("4.00"),
        )
        rep_1e_human_tie = evaluate_factory_cohort(cases_1e_human_tie)
        assert rep_1e_human_tie.amortised_human_minutes == Decimal("60")
        assert rep_1e_human_tie.decision == "NARROW"

        cases_1e_human_over = list(cases_1e_human_tie)
        cases_1e_human_over[5] = _pre_provisional_case(REPO_A, 6, "C1", setup_minutes=Decimal("0.5"))
        rep_1e_human_over = evaluate_factory_cohort(cases_1e_human_over)
        assert rep_1e_human_over.decision == "ABANDON"
        assert rep_1e_human_over.triggered_rules == ("1e_amortised_human_or_api_cost",)

        cases_1e_api_over = _passing_cohort(
            n_repo_a_accepted=3,
            n_repo_b_accepted=3,
            api_cost_usd=Decimal("15.00"),
            actual_api_cost_gbp=Decimal("12.00"),
        )
        for idx in (3, 4, 5, 6, 7, 8, 9, 13, 14, 15, 16, 17, 18, 19):
            c = cases_1e_api_over[idx]
            cases_1e_api_over[idx] = _pre_provisional_case(
                c.repo, c.pr_number, "C1", api_cost_usd=Decimal("9.65"), actual_api_cost_gbp=Decimal("7.72")
            )
        rep_1e_api_over = evaluate_factory_cohort(cases_1e_api_over)
        assert rep_1e_api_over.amortised_api_cost_usd is not None
        assert rep_1e_api_over.amortised_api_cost_usd > Decimal("30")
        assert rep_1e_api_over.decision == "ABANDON"
        assert rep_1e_api_over.triggered_rules == ("1e_amortised_human_or_api_cost",)

    def test_step_2_inconclusive_evidence_floors_2a_2b_2c(self) -> None:
        # 2a: 9 distinct valid alternatives (< 10) with 9 accepted -> INCONCLUSIVE.
        cases_2a = _passing_cohort(n_repo_a_accepted=5, n_repo_b_accepted=4)
        cases_2a[14] = _c9_case(REPO_B, 5, stage_a="not_valid")
        rep_2a = evaluate_factory_cohort(cases_2a)
        assert rep_2a.arm_b_fp.denominator == 9
        assert rep_2a.decision == "INCONCLUSIVE"
        assert rep_2a.triggered_rules == ("2a_distinct_valid_alternatives_lt_10",)

        # 2b + 2c: 0 verified_defective across 10 accepted -> INCONCLUSIVE with n/a (0 qualifying) detection.
        cases_2b = (
            [_accepted_case(REPO_A, i, role2a_defective=False, role2b_defective=False) for i in range(1, 6)]
            + [_pre_provisional_case(REPO_A, i, "C1") for i in range(6, 11)]
            + [_accepted_case(REPO_B, i, role2a_defective=False, role2b_defective=False) for i in range(1, 6)]
            + [_pre_provisional_case(REPO_B, i, "C1") for i in range(6, 11)]
        )
        rep_2b = evaluate_factory_cohort(cases_2b)
        assert rep_2b.detection_combined.total_verified_defective == 0
        assert rep_2b.detection_combined.net_lift_rate.display == NA_ZERO_QUALIFYING
        assert rep_2b.decision == "INCONCLUSIVE"
        assert rep_2b.triggered_rules == ("2b_zero_verified_defective", "2c_confirmed_source_2a_escape_cases_lt_2")

        # 2c: massive synthetic 2b lift (10/10) but only 1 confirmed Source 2a escape -> MUST be INCONCLUSIVE!
        cases_2c = (
            [
                _accepted_case(
                    REPO_A,
                    i,
                    role2a_lift=(i == 1),
                    role2a_defective=True,
                    role2b_lift=True,
                    role2b_defective=True,
                )
                for i in range(1, 6)
            ]
            + [_pre_provisional_case(REPO_A, i, "C1") for i in range(6, 11)]
            + [
                _accepted_case(
                    REPO_B,
                    i,
                    role2a_lift=False,
                    role2a_defective=True,
                    role2b_lift=True,
                    role2b_defective=True,
                )
                for i in range(1, 6)
            ]
            + [_pre_provisional_case(REPO_B, i, "C1") for i in range(6, 11)]
        )
        rep_2c = evaluate_factory_cohort(cases_2c)
        assert rep_2c.detection_source_2b.net_lift_count == 10
        assert rep_2c.confirmed_source_2a_escape_cases == 1
        assert rep_2c.decision == "INCONCLUSIVE"
        assert rep_2c.triggered_rules == ("2c_confirmed_source_2a_escape_cases_lt_2",)

    def test_step_3_pass_yield_fp_and_lift_boundaries(self) -> None:
        # Clean PASS with 10 accepted (5/5).
        rep_pass = evaluate_factory_cohort(_passing_cohort(n_repo_a_accepted=5, n_repo_b_accepted=5))
        assert rep_pass.decision == "PASS"
        assert rep_pass.reason_category == "all_pass_criteria_met"

        # 3a: PASS via n_final_accepted == 10 with 0 zero-touch eligible (7/3 repo split).
        rep_pass_assisted = evaluate_factory_cohort(
            _passing_cohort(
                n_repo_a_accepted=7,
                n_repo_b_accepted=3,
                zero_touch=False,
                setup_minutes=Decimal("10"),
                adjudicator_minutes=Decimal("10"),
            )
        )
        assert rep_pass_assisted.n_zero_touch_eligible == 0
        assert rep_pass_assisted.n_final_accepted == 10
        assert rep_pass_assisted.min_final_per_repo == 3
        assert rep_pass_assisted.decision == "PASS"

        # 3a: PASS via n_zero_touch_eligible == 8 with n_final_accepted == 9 (5/4 split),
        # then drop zero-touch to 7 -> NARROW!
        cases_zt_8 = (
            [
                _accepted_case(
                    REPO_A,
                    i,
                    zero_touch=(i <= 4),
                    setup_minutes=Decimal("0") if i <= 4 else Decimal("1"),
                    adjudicator_minutes=Decimal("5"),
                    role2a_lift=(i <= 2),
                    role2a_defective=True,
                    role2b_defective=False,
                )
                for i in range(1, 6)
            ]
            + [
                _c9_case(REPO_A, i, zero_touch=False, setup_minutes=Decimal("1"), adjudicator_minutes=Decimal("2"))
                for i in range(6, 11)
            ]
            + [
                _accepted_case(
                    REPO_B,
                    i,
                    zero_touch=True,
                    setup_minutes=Decimal("0"),
                    adjudicator_minutes=Decimal("5"),
                    role2a_lift=(i <= 2),
                    role2a_defective=True,
                    role2b_defective=False,
                )
                for i in range(1, 5)
            ]
            + [_c7_case(REPO_B, 5, controls_valid=False, zero_touch=False, setup_minutes=Decimal("1"))]
            + [
                _c9_case(REPO_B, i, zero_touch=False, setup_minutes=Decimal("1"), adjudicator_minutes=Decimal("2"))
                for i in range(6, 11)
            ]
        )
        rep_zt_8 = evaluate_factory_cohort(cases_zt_8)
        assert rep_zt_8.n_final_accepted == 9
        assert rep_zt_8.n_zero_touch_eligible == 8
        assert rep_zt_8.arm_b_fp.denominator == 10
        assert rep_zt_8.initial_reproducibility.numerator == 19
        assert rep_zt_8.initial_reproducibility.denominator == 20
        assert rep_zt_8.decision == "PASS"

        cases_zt_7 = list(cases_zt_8)
        cases_zt_7[0] = _accepted_case(
            REPO_A,
            1,
            zero_touch=False,
            setup_minutes=Decimal("1"),
            adjudicator_minutes=Decimal("5"),
            role2a_lift=True,
            role2a_defective=True,
            role2b_defective=False,
        )
        rep_zt_7 = evaluate_factory_cohort(cases_zt_7)
        assert rep_zt_7.n_zero_touch_eligible == 7
        assert rep_zt_7.decision == "NARROW"
        assert rep_zt_7.failed_pass_criteria == ("3a_yield_or_repo_floor",)

        # 3a failure -> NARROW: 10 accepted but 8/2 split (min_final_per_repo == 2 < 3).
        rep_3a_repo = evaluate_factory_cohort(_passing_cohort(n_repo_a_accepted=8, n_repo_b_accepted=2))
        assert rep_3a_repo.decision == "NARROW"
        assert rep_3a_repo.failed_pass_criteria == ("3a_yield_or_repo_floor",)

        # 3b boundary: 1/20 = 5.0% with overspecified_format -> PASS; with internal_symbol_coupling -> NARROW!
        cases_20_fp_ok = _passing_cohort(n_repo_a_accepted=10, n_repo_b_accepted=9)
        cases_20_fp_ok[19] = _c8_fp_case(REPO_B, 10, root_cause_tags=("overspecified_format",))
        cases_20_fp_ok[2] = _accepted_case(REPO_A, 3, role2a_lift=True, role2a_defective=True, role2b_defective=False)
        rep_3b_ok = evaluate_factory_cohort(cases_20_fp_ok)
        assert rep_3b_ok.arm_a_fp.numerator == 0
        assert rep_3b_ok.arm_a_fp.denominator == 20
        assert rep_3b_ok.arm_b_fp.numerator == 1
        assert rep_3b_ok.arm_b_fp.denominator == 20
        assert rep_3b_ok.decision == "PASS"

        cases_20_isc = list(cases_20_fp_ok)
        cases_20_isc[19] = _c8_fp_case(REPO_B, 10, root_cause_tags=("internal_symbol_coupling",))
        rep_3b_isc = evaluate_factory_cohort(cases_20_isc)
        assert rep_3b_isc.arm_b_internal_symbol_coupling_rejections == 1
        assert rep_3b_isc.decision == "NARROW"
        assert rep_3b_isc.failed_pass_criteria == ("3b_arm_b_fp_or_internal_symbol_coupling",)

        cases_19_fp = list(cases_20_fp_ok)
        cases_19_fp[9] = _pre_provisional_case(REPO_A, 10, "C1")
        rep_3b_19 = evaluate_factory_cohort(cases_19_fp)
        assert rep_3b_19.arm_b_fp.numerator == 1
        assert rep_3b_19.arm_b_fp.denominator == 19
        assert rep_3b_19.decision == "NARROW"
        assert rep_3b_19.failed_pass_criteria == ("3b_arm_b_fp_or_internal_symbol_coupling",)

    def test_step_3_pass_lift_reproducibility_and_loaded_cost_boundaries(self) -> None:
        # 3c explicit requirement: 4/20 = 20.0 pp MUST fail PASS -> NARROW; 5/20 = 25.0 pp -> PASS!
        cases_4_of_20 = (
            [
                _accepted_case(REPO_A, i, role2a_lift=(i <= 2), role2a_defective=True, role2b_defective=True)
                for i in range(1, 6)
            ]
            + [_pre_provisional_case(REPO_A, i, "C1") for i in range(6, 11)]
            + [
                _accepted_case(REPO_B, i, role2a_lift=(i <= 2), role2a_defective=True, role2b_defective=True)
                for i in range(1, 6)
            ]
            + [_pre_provisional_case(REPO_B, i, "C1") for i in range(6, 11)]
        )
        rep_4_of_20 = evaluate_factory_cohort(cases_4_of_20)
        assert rep_4_of_20.detection_combined.net_lift_count == 4
        assert rep_4_of_20.detection_combined.total_verified_defective == 20
        assert rep_4_of_20.detection_combined.net_lift_pp == Decimal("20")
        assert rep_4_of_20.confirmed_source_2a_escape_cases == 4
        assert rep_4_of_20.decision == "NARROW"
        assert rep_4_of_20.failed_pass_criteria == ("3c_net_lift_or_source_2a_escapes",)

        cases_5_of_20 = list(cases_4_of_20)
        cases_5_of_20[2] = _accepted_case(REPO_A, 3, role2a_lift=True, role2a_defective=True, role2b_defective=True)
        rep_5_of_20 = evaluate_factory_cohort(cases_5_of_20)
        assert rep_5_of_20.detection_combined.net_lift_count == 5
        assert rep_5_of_20.detection_combined.net_lift_pp == Decimal("25")
        assert rep_5_of_20.decision == "PASS"

        # 3d boundary: 19/20 = 95% -> PASS; 18/19 = 94.7% -> NARROW!
        cases_repro_19_20 = _passing_cohort(n_repo_a_accepted=10, n_repo_b_accepted=9)
        cases_repro_19_20[2] = _accepted_case(
            REPO_A, 3, role2a_lift=True, role2a_defective=True, role2b_defective=False
        )
        cases_repro_19_20[19] = _c7_case(REPO_B, 10, controls_valid=False)
        rep_repro_pass = evaluate_factory_cohort(cases_repro_19_20)
        assert rep_repro_pass.initial_reproducibility.numerator == 19
        assert rep_repro_pass.initial_reproducibility.denominator == 20
        assert rep_repro_pass.decision == "PASS"

        cases_repro_18_19 = list(cases_repro_19_20)
        cases_repro_18_19[9] = _pre_provisional_case(REPO_A, 10, "C1")
        rep_repro_narrow = evaluate_factory_cohort(cases_repro_18_19)
        assert rep_repro_narrow.initial_reproducibility.numerator == 18
        assert rep_repro_narrow.initial_reproducibility.denominator == 19
        assert rep_repro_narrow.decision == "NARROW"
        assert rep_repro_narrow.failed_pass_criteria == ("3d_initial_reproducibility_lt_95pct",)

        # 3e exact Decimal loaded cost boundary: £65.00 PASS vs £65.01 NARROW.
        cases_3e_exact = (
            [
                _accepted_case(
                    REPO_A,
                    i,
                    zero_touch=False,
                    setup_minutes=Decimal("10"),
                    adjudicator_minutes=Decimal("20"),
                    api_cost_usd=Decimal("15.00"),
                    actual_api_cost_gbp=Decimal("15.00"),
                    role2a_lift=(i <= 2),
                    role2a_defective=True,
                    role2b_defective=False,
                )
                for i in range(1, 6)
            ]
            + [
                _pre_provisional_case(REPO_A, i, "C1", api_cost_usd=Decimal("0"), actual_api_cost_gbp=Decimal("0"))
                for i in range(6, 11)
            ]
            + [
                _accepted_case(
                    REPO_B,
                    i,
                    zero_touch=False,
                    setup_minutes=Decimal("10"),
                    adjudicator_minutes=Decimal("20"),
                    api_cost_usd=Decimal("15.00"),
                    actual_api_cost_gbp=Decimal("15.00"),
                    role2a_lift=(i <= 2),
                    role2a_defective=True,
                    role2b_defective=False,
                )
                for i in range(1, 6)
            ]
            + [
                _pre_provisional_case(REPO_B, i, "C1", api_cost_usd=Decimal("0"), actual_api_cost_gbp=Decimal("0"))
                for i in range(6, 11)
            ]
        )
        rep_3e_exact = evaluate_factory_cohort(cases_3e_exact)
        assert rep_3e_exact.amortised_human_minutes == Decimal("30")
        assert rep_3e_exact.amortised_api_cost_usd == Decimal("15.00")
        assert rep_3e_exact.amortised_loaded_cost_gbp == Decimal("65.00")
        assert rep_3e_exact.decision == "PASS"

        cases_3e_over = list(cases_3e_exact)
        cases_3e_over[5] = _pre_provisional_case(
            REPO_A, 6, "C1", api_cost_usd=Decimal("0"), actual_api_cost_gbp=Decimal("0.10")
        )
        rep_3e_over = evaluate_factory_cohort(cases_3e_over)
        assert rep_3e_over.amortised_loaded_cost_gbp == Decimal("65.01")
        assert rep_3e_over.decision == "NARROW"
        assert rep_3e_over.failed_pass_criteria == ("3e_amortised_time_api_or_loaded_cost",)


if __name__ == "__main__":
    unittest.main()
