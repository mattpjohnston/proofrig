"""Pure deterministic validation and scoring for the Environment Factory experiment.

Implements Sections 2, 5, and 7 of `docs/venture/environment-factory-validation.md`
with zero network calls, zero model API calls, exact `Decimal` / `Fraction` math,
and strict precedence enforcement.
"""

from __future__ import annotations

import fnmatch
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from fractions import Fraction
from functools import cache
from typing import Any, Literal

ALLOWED_LICENSES: frozenset[str] = frozenset({"MIT", "Apache-2.0"})

FOUNDER_EXCLUDED_REPOS: frozenset[str] = frozenset(
    {
        "baro",
        "cede",
        "f1-strategy-lab",
        "proofrig",
        "pace",
        "oap",
        "latis",
    }
)

SWE_BENCH_VERIFIED_REPOS: frozenset[str] = frozenset(
    {
        "astropy/astropy",
        "django/django",
        "matplotlib/matplotlib",
        "mwaskom/seaborn",
        "pallets/flask",
        "psf/requests",
        "pydata/xarray",
        "pylint-dev/pylint",
        "pytest-dev/pytest",
        "scikit-learn/scikit-learn",
        "sphinx-doc/sphinx",
        "sympy/sympy",
    }
)

BUG_FIX_LABELS: frozenset[str] = frozenset({"bug", "defect", "regression"})

DEFAULT_SOURCE_EXTENSIONS: Mapping[str, tuple[str, ...]] = {
    "rust": (".rs",),
    "python": (".py",),
    "go": (".go",),
    "typescript": (".ts", ".tsx"),
    "javascript": (".js", ".jsx", ".mjs", ".cjs"),
}

DEFAULT_EXCLUDED_GLOBS: tuple[str, ...] = (
    "tests/**",
    "**/tests/**",
    "test/**",
    "**/test/**",
    "**/test_*.py",
    "**/*.test.*",
    "**/*_test.*",
    "**/*.spec.*",
    "docs/**",
    "**/*.md",
    "Cargo.lock",
    "uv.lock",
    "package-lock.json",
    "pnpm-lock.yaml",
    "go.sum",
    ".github/**",
)

CaseOutcomeCode = Literal[
    "C1",
    "C2",
    "C3",
    "C4",
    "C5",
    "C6",
    "C7",
    "C8",
    "C9",
    "C10",
    "C11",
    "ACCEPTED",
]
ALL_CASE_OUTCOME_CODES: tuple[CaseOutcomeCode, ...] = (
    "C1",
    "C2",
    "C3",
    "C4",
    "C5",
    "C6",
    "C7",
    "C8",
    "C9",
    "C10",
    "C11",
    "ACCEPTED",
)
PRE_PROVISIONAL_PRECEDENCE: tuple[CaseOutcomeCode, ...] = ("C11", "C1", "C2", "C3", "C4", "C6", "C5")
POST_PROVISIONAL_PRECEDENCE: tuple[CaseOutcomeCode, ...] = ("C11", "C10", "C7", "C8", "C9", "ACCEPTED")
_PRE_PROVISIONAL_RANK: Mapping[CaseOutcomeCode, int] = {
    code: idx for idx, code in enumerate(PRE_PROVISIONAL_PRECEDENCE)
}
_POST_PROVISIONAL_RANK: Mapping[CaseOutcomeCode, int] = {
    code: idx for idx, code in enumerate(POST_PROVISIONAL_PRECEDENCE)
}

DetectionBucket = Literal[
    "both_caught",
    "confirmed_B_only_caught",
    "both_missed",
    "mixed_inconclusive_detection",
]
FpRootCauseTag = Literal[
    "internal_symbol_coupling",
    "overspecified_format",
    "ordering_or_timing_assumption",
    "contract_ambiguity",
]
ALL_FP_ROOT_CAUSE_TAGS: tuple[FpRootCauseTag, ...] = (
    "internal_symbol_coupling",
    "overspecified_format",
    "ordering_or_timing_assumption",
    "contract_ambiguity",
)
DecisionOutcome = Literal["PASS", "NARROW", "INCONCLUSIVE", "ABANDON"]
DecisionReasonCategory = Literal[
    "incomplete_execution",
    "abandon_trigger",
    "insufficient_evidence",
    "all_pass_criteria_met",
    "narrow_criteria",
]
ArmAMode = Literal["pr_and_full_suite", "full_existing_suite_only", "not_applicable"]

NA_ZERO_QUALIFYING = "n/a (0 qualifying)"
WILSON_Z_95 = 1.959963984540054
HUMAN_HOURLY_RATE_GBP = Decimal("100")
MINUTES_PER_HOUR = Decimal("60")
HARD_API_CAP_USD = Decimal("225")
HARD_API_CAP_GBP = Decimal("180")
MAX_ASSISTED_SETUP_MINUTES = Decimal("15")
COHORT_SIZE = 20
PER_REPO_SIZE = 10

_SLUG_RE = re.compile(r"^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$")
_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
_VALID_TRUE_MERGE_STRATEGIES: frozenset[str] = frozenset({"merge_commit", "true_merge"})
_VALID_SINGLE_COMMIT_STRATEGIES: frozenset[str] = frozenset(
    {"single_commit_squash_or_rebase", "single_commit_squash", "single_commit_rebase", "squash", "rebase"}
)


class FactoryValidationError(ValueError):
    """Raised when pre-registration, manifest, or cohort scoring inputs violate protocol rules."""


@dataclass(frozen=True, slots=True)
class PreRegisteredRepo:
    """Validated pre-registered repository definition."""

    slug: str
    ecosystem: str
    license: str
    rationale: str
    source_extensions: tuple[str, ...]
    default_branch: str = "main"


@dataclass(frozen=True, slots=True)
class PreRegistration:
    """Validated `pre_registration.json` specification."""

    cutoff_utc: datetime
    repositories: tuple[PreRegisteredRepo, PreRegisteredRepo]
    excluded_globs: tuple[str, ...]
    min_non_test_source_files: int = 1
    max_non_test_source_files: int = 10

    def repo_by_slug(self, slug: str) -> PreRegisteredRepo | None:
        norm = slug.strip().lower()
        for repo in self.repositories:
            if repo.slug.lower() == norm:
                return repo
        return None


@dataclass(frozen=True, slots=True)
class SelectionEntry:
    """Validated single PR entry in `selection_manifest.json`."""

    repo: str
    pr_number: int
    merge_strategy: str
    pr_commits: int
    parent_count: int
    base_sha: str
    fix_sha: str
    merge_commit_sha: str
    merged_at: datetime
    pr_url: str
    changed_files: tuple[str, ...]
    non_test_source_files: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class SelectionManifest:
    """Validated 20-PR blind selection manifest (10 per repository)."""

    entries: tuple[SelectionEntry, ...]
    per_repo_counts: Mapping[str, int]


@dataclass(frozen=True, slots=True)
class WilsonInterval:
    """95% Wilson score confidence interval on `[0.0, 1.0]`."""

    low: float
    high: float


@dataclass(frozen=True, slots=True)
class RateSummary:
    """Fraction metric with exact suppression when denominator is 0."""

    numerator: int
    denominator: int
    rate: float | None
    ci95: WilsonInterval | None
    display: str


@dataclass(frozen=True, slots=True)
class Role2PatchVerdict:
    """Adjudicated 3-run matrix verdict for one Role 2a or Role 2b final patch."""

    source: Literal["2a", "2b"]
    adjudication: Literal["verified_defective", "not_defective"]
    arm_a_passed_runs: tuple[bool, bool, bool]
    arm_b_passed_runs: tuple[bool, bool, bool]


@dataclass(frozen=True, slots=True)
class Role3AlternativeVerdict:
    """Adjudicated 3-run matrix verdict for one Role 3 alternative-correct-solution patch."""

    stage_a: Literal["verified_valid", "not_valid"]
    stage_b: Literal["distinct", "not_distinct", "not_applicable"]
    arm_a_passed_runs: tuple[bool, bool, bool]
    arm_b_passed_runs: tuple[bool, bool, bool]
    root_cause_tags: tuple[FpRootCauseTag, ...] = ()


@dataclass(frozen=True, slots=True)
class FactoryCaseOutcome:
    """Complete per-PR outcome record for cohort scoring."""

    repo: str
    pr_number: int
    reached_provisional: bool
    primary_code: CaseOutcomeCode
    secondary_codes: tuple[CaseOutcomeCode, ...] = ()
    zero_touch: bool = False
    arm_a_mode: ArmAMode = "pr_and_full_suite"
    t1_count: int = 0
    t2_count: int = 0
    unkilled_survivors: int = 0
    wall_clock_minutes: Decimal = Decimal("0")
    setup_minutes: Decimal = Decimal("0")
    adjudicator_minutes: Decimal = Decimal("0")
    api_cost_usd: Decimal = Decimal("0")
    actual_api_cost_gbp: Decimal = Decimal("0")
    matrix_runs_completed: int = 0
    controls_valid_all_runs: bool | None = None
    verdicts_identical_all_runs: bool | None = None
    role2_patches: tuple[Role2PatchVerdict, ...] = ()
    role3_alternative: Role3AlternativeVerdict | None = None


@dataclass(frozen=True, slots=True)
class DetectionPartitionSummary:
    """Four-way mutually exclusive detection partition and net lift metrics."""

    total_verified_defective: int
    both_caught: int
    confirmed_b_only_caught: int
    both_missed: int
    mixed_inconclusive_detection: int
    bucket_counts: Mapping[DetectionBucket, int]
    net_lift_count: int
    net_lift_pp: Decimal | None
    net_lift_rate: RateSummary


@dataclass(frozen=True, slots=True)
class RepoYieldAndCostSummary:
    """Per-repository fixed-denominator (`10`) yield, time, and cost metrics."""

    repo: str
    attempts: int
    n_zero_touch_provisional: int
    n_zero_touch_eligible: int
    n_provisional: int
    n_final_accepted: int
    zero_touch_provisional_rate: RateSummary
    zero_touch_eligible_rate: RateSummary
    provisional_rate: RateSummary
    final_accepted_rate: RateSummary
    total_wall_clock_minutes: Decimal
    total_setup_minutes: Decimal
    total_adjudicator_minutes: Decimal
    total_active_human_minutes: Decimal
    amortised_setup_minutes: Decimal | None
    amortised_human_minutes: Decimal | None
    total_api_cost_usd: Decimal
    total_actual_api_cost_gbp: Decimal
    total_loaded_cost_gbp: Decimal
    amortised_api_cost_usd: Decimal | None
    amortised_loaded_cost_gbp: Decimal | None


@dataclass(frozen=True, slots=True)
class FactoryCohortReport:
    """Authoritative Section 5 + Section 7 scoring report for a 20-case cohort."""

    decision: DecisionOutcome
    reason_category: DecisionReasonCategory
    triggered_rules: tuple[str, ...]
    failed_pass_criteria: tuple[str, ...]
    outcome_counts: Mapping[CaseOutcomeCode, int]
    n_attempts: int
    n_provisional: int
    n_provisional_c11: int
    n_eligible_provisional: int
    n_zero_touch_provisional: int
    n_zero_touch_eligible: int
    n_scored_eligible: int
    n_final_accepted: int
    min_final_per_repo: int
    c10_primary_count: int
    c10_secondary_count: int
    c11_count: int
    t1_total: int
    t2_total: int
    full_existing_suite_only_count: int
    unkilled_survivors_total: int
    per_repo: Mapping[str, RepoYieldAndCostSummary]
    zero_touch_provisional_rate: RateSummary
    zero_touch_eligible_rate: RateSummary
    provisional_rate: RateSummary
    final_accepted_rate: RateSummary
    arm_a_fp: RateSummary
    arm_b_fp: RateSummary
    arm_b_fp_root_causes: Mapping[FpRootCauseTag, int]
    arm_b_internal_symbol_coupling_rejections: int
    detection_combined: DetectionPartitionSummary
    detection_source_2a: DetectionPartitionSummary
    detection_source_2b: DetectionPartitionSummary
    confirmed_source_2a_escape_cases: int
    initial_reproducibility: RateSummary
    total_wall_clock_minutes: Decimal
    total_setup_minutes: Decimal
    total_adjudicator_minutes: Decimal
    total_active_human_minutes: Decimal
    amortised_setup_minutes: Decimal | None
    amortised_human_minutes: Decimal | None
    total_api_cost_usd: Decimal
    total_actual_api_cost_gbp: Decimal
    total_loaded_cost_gbp: Decimal
    amortised_api_cost_usd: Decimal | None
    amortised_loaded_cost_gbp: Decimal | None
    api_cap_exceeded: bool


# ---------------------------------------------------------------------------
# POSIX doublestar glob matching & PR eligibility helpers (Section 2)
# ---------------------------------------------------------------------------


def _normalize_repo_rel_path(path: str) -> tuple[str, ...]:
    if not isinstance(path, str) or not path or "\\" in path or "\x00" in path:
        raise FactoryValidationError(f"Invalid repo-relative POSIX path: {path!r}")
    if path.startswith("/") or path.endswith("/"):
        raise FactoryValidationError(f"Repo-relative path must not start or end with '/': {path!r}")
    parts = tuple(path.split("/"))
    if any(seg in {"", ".", ".."} for seg in parts):
        raise FactoryValidationError(f"Repo-relative path contains empty or traversal segment: {path!r}")
    return parts


def _normalize_glob_pattern(pattern: str) -> tuple[str, ...]:
    if not isinstance(pattern, str) or not pattern or "\\" in pattern or "\x00" in pattern:
        raise FactoryValidationError(f"Invalid POSIX doublestar glob pattern: {pattern!r}")
    if pattern.startswith("/") or pattern.endswith("/"):
        raise FactoryValidationError(f"Glob pattern must be repo-relative without leading/trailing '/': {pattern!r}")
    parts = tuple(pattern.split("/"))
    if any(seg == "" for seg in parts):
        raise FactoryValidationError(f"Glob pattern contains empty segment: {pattern!r}")
    return parts


def doublestar_match(path: str, pattern: str) -> bool:
    """Match a repo-relative POSIX path against a POSIX `doublestar` glob (`**` = 0+ segments)."""
    path_segs = _normalize_repo_rel_path(path)
    pat_segs = _normalize_glob_pattern(pattern)

    @cache
    def _match(pi: int, si: int) -> bool:
        if pi == len(pat_segs):
            return si == len(path_segs)
        pseg = pat_segs[pi]
        if pseg == "**":
            return _match(pi + 1, si) or (si < len(path_segs) and _match(pi, si + 1))
        if si == len(path_segs):
            return False
        return fnmatch.fnmatchcase(path_segs[si], pseg) and _match(pi + 1, si + 1)

    return _match(0, 0)


def classify_changed_files(
    paths: Sequence[str],
    *,
    source_extensions: Sequence[str],
    excluded_globs: Sequence[str] = DEFAULT_EXCLUDED_GLOBS,
) -> tuple[str, ...]:
    """Return sorted unique non-test source files matching `source_extensions` and not `excluded_globs`."""
    if not source_extensions:
        raise FactoryValidationError("source_extensions must not be empty.")
    norm_exts = tuple(ext.lower() for ext in source_extensions)
    for ext in norm_exts:
        if not ext.startswith(".") or len(ext) < 2 or "/" in ext or any(ch.isspace() for ch in ext):
            raise FactoryValidationError(f"Invalid source extension: {ext!r}")
    for glob_pat in excluded_globs:
        _normalize_glob_pattern(glob_pat)

    qualifying: set[str] = set()
    for raw_path in paths:
        _normalize_repo_rel_path(raw_path)
        lowered = raw_path.lower()
        if not any(lowered.endswith(ext) for ext in norm_exts):
            continue
        if any(doublestar_match(raw_path, pat) for pat in excluded_globs):
            continue
        qualifying.add(raw_path)
    return tuple(sorted(qualifying))


def is_bug_fix_pr(
    title: str,
    *,
    pr_labels: Sequence[str] = (),
    issue_labels: Sequence[str] = (),
) -> bool:
    """Apply Section 2 item 4 revert exclusion and bug-fix eligibility predicate."""
    cleaned = title.strip()
    if not cleaned:
        return False
    lowered = cleaned.lower()
    if lowered.startswith(('revert "', "revert:")):
        return False
    all_labels = {lbl.strip().lower() for lbl in (*pr_labels, *issue_labels) if lbl.strip()}
    if all_labels & BUG_FIX_LABELS:
        return True
    return lowered.startswith(("fix:", "fix("))


# ---------------------------------------------------------------------------
# Pre-registration & selection manifest validators (Section 2)
# ---------------------------------------------------------------------------


def _parse_utc_timestamp(raw: Any, *, field_name: str) -> datetime:
    if not isinstance(raw, str) or not raw.strip():
        raise FactoryValidationError(f"{field_name} must be a non-empty ISO-8601 UTC string.")
    text = raw.strip()
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise FactoryValidationError(f"Invalid ISO-8601 timestamp for {field_name}: {raw!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise FactoryValidationError(f"{field_name} must be timezone-aware UTC (Z or +00:00), got {raw!r}.")
    return parsed


def _validate_repo_slug(slug: Any) -> tuple[str, str]:
    if not isinstance(slug, str) or not _SLUG_RE.fullmatch(slug.strip()):
        raise FactoryValidationError(f"Invalid GitHub repository slug (expected 'owner/repo'): {slug!r}")
    cleaned = slug.strip()
    lowered = cleaned.lower()
    repo_name = lowered.split("/", 1)[1]
    if repo_name in FOUNDER_EXCLUDED_REPOS:
        raise FactoryValidationError(f"Repository {cleaned!r} is excluded as a founder repository.")
    if lowered in SWE_BENCH_VERIFIED_REPOS:
        raise FactoryValidationError(f"Repository {cleaned!r} is excluded as part of SWE-bench Verified.")
    return cleaned, lowered


def _parse_pre_registered_repo(raw: Any) -> PreRegisteredRepo:
    if not isinstance(raw, Mapping):
        raise FactoryValidationError("Each pre-registered repository entry must be a mapping.")
    slug, _ = _validate_repo_slug(raw.get("slug"))

    ecosystem_raw = raw.get("ecosystem")
    if not isinstance(ecosystem_raw, str) or not ecosystem_raw.strip():
        raise FactoryValidationError(f"Repository {slug!r} must declare a non-empty language ecosystem.")
    ecosystem = ecosystem_raw.strip().lower()

    license_raw = raw.get("license")
    if not isinstance(license_raw, str) or license_raw.strip() not in ALLOWED_LICENSES:
        raise FactoryValidationError(
            f"Repository {slug!r} license {license_raw!r} is not in allowed permissive set {sorted(ALLOWED_LICENSES)}."
        )
    license_id = license_raw.strip()

    rationale_raw = raw.get("rationale")
    if not isinstance(rationale_raw, str) or not rationale_raw.strip():
        raise FactoryValidationError(f"Repository {slug!r} must include a non-empty selection rationale.")

    ext_raw = raw.get("source_extensions")
    if ext_raw is None:
        if ecosystem not in DEFAULT_SOURCE_EXTENSIONS:
            raise FactoryValidationError(
                f"Repository {slug!r} ecosystem {ecosystem!r} requires explicit source_extensions."
            )
        source_extensions = DEFAULT_SOURCE_EXTENSIONS[ecosystem]
    else:
        if not isinstance(ext_raw, Sequence) or isinstance(ext_raw, (str, bytes)) or not ext_raw:
            raise FactoryValidationError(f"Repository {slug!r} source_extensions must be a non-empty list of strings.")
        cleaned_exts: list[str] = []
        for item in ext_raw:
            if not isinstance(item, str) or not item.startswith(".") or len(item) < 2 or "/" in item:
                raise FactoryValidationError(f"Repository {slug!r} has invalid source extension: {item!r}")
            cleaned_exts.append(item.lower())
        source_extensions = tuple(dict.fromkeys(cleaned_exts))

    default_branch_raw = raw.get("default_branch", "main")
    if not isinstance(default_branch_raw, str) or not default_branch_raw.strip():
        raise FactoryValidationError(f"Repository {slug!r} default_branch must be a non-empty string.")

    return PreRegisteredRepo(
        slug=slug,
        ecosystem=ecosystem,
        license=license_id,
        rationale=rationale_raw.strip(),
        source_extensions=source_extensions,
        default_branch=default_branch_raw.strip(),
    )


def validate_pre_registration(doc: Mapping[str, Any]) -> PreRegistration:
    """Validate `pre_registration.json` against Section 2 repository, license, cutoff, and exclusion rules."""
    if not isinstance(doc, Mapping):
        raise FactoryValidationError("Pre-registration document must be a JSON object.")

    cutoff_utc = _parse_utc_timestamp(doc.get("cutoff_utc"), field_name="cutoff_utc")
    raw_repos = doc.get("repositories")
    if not isinstance(raw_repos, Sequence) or isinstance(raw_repos, (str, bytes)) or len(raw_repos) != 2:
        raise FactoryValidationError("Pre-registration must list exactly 2 repositories.")

    repo_a = _parse_pre_registered_repo(raw_repos[0])
    repo_b = _parse_pre_registered_repo(raw_repos[1])
    if repo_a.slug.lower() == repo_b.slug.lower():
        raise FactoryValidationError(f"Pre-registered repositories must be distinct, got duplicate {repo_a.slug!r}.")
    if repo_a.ecosystem == repo_b.ecosystem:
        raise FactoryValidationError(
            "Pre-registered repositories must span two distinct language ecosystems, "
            f"both declared {repo_a.ecosystem!r}."
        )

    globs_raw = doc.get("excluded_globs")
    if globs_raw is None:
        excluded_globs = DEFAULT_EXCLUDED_GLOBS
    else:
        if not isinstance(globs_raw, Sequence) or isinstance(globs_raw, (str, bytes)) or not globs_raw:
            raise FactoryValidationError("excluded_globs must be a non-empty list of POSIX doublestar patterns.")
        for pat in globs_raw:
            _normalize_glob_pattern(pat)
        excluded_globs = tuple(str(p) for p in globs_raw)

    min_files = doc.get("min_non_test_source_files", 1)
    max_files = doc.get("max_non_test_source_files", 10)
    if (
        isinstance(min_files, bool)
        or isinstance(max_files, bool)
        or not isinstance(min_files, int)
        or not isinstance(max_files, int)
        or min_files != 1
        or max_files != 10
    ):
        raise FactoryValidationError("Pre-registration non-test source file bounds must be 1..10 (Section 2 item 4).")

    return PreRegistration(
        cutoff_utc=cutoff_utc,
        repositories=(repo_a, repo_b),
        excluded_globs=excluded_globs,
        min_non_test_source_files=min_files,
        max_non_test_source_files=max_files,
    )


def _require_strict_int(val: Any, *, field_name: str, minimum: int = 0) -> int:
    if isinstance(val, bool) or not isinstance(val, int) or val < minimum:
        raise FactoryValidationError(f"{field_name} must be an integer >= {minimum}, got {val!r}.")
    return val


def _require_sha40(val: Any, *, field_name: str) -> str:
    if not isinstance(val, str) or not _SHA40_RE.fullmatch(val):
        raise FactoryValidationError(f"{field_name} must be a 40-char lowercase hex git SHA, got {val!r}.")
    return val


def _validate_merge_strategy(
    *,
    repo_slug: str,
    pr_number: int,
    parent_count: int,
    pr_commits: int,
    merge_strategy: Any,
) -> str:
    if not isinstance(merge_strategy, str) or not merge_strategy.strip():
        raise FactoryValidationError(f"PR #{pr_number} missing merge_strategy.")
    strategy_clean = merge_strategy.strip()
    if strategy_clean == "ambiguous_single_parent_multi_commit" or (parent_count == 1 and pr_commits > 1):
        raise FactoryValidationError(
            f"{repo_slug}#{pr_number} rejected: ambiguous_single_parent_multi_commit "
            f"(parent_count={parent_count}, pr_commits={pr_commits})."
        )
    if parent_count >= 2 and strategy_clean not in _VALID_TRUE_MERGE_STRATEGIES:
        raise FactoryValidationError(
            f"{repo_slug}#{pr_number} has parent_count={parent_count} but invalid merge_strategy={strategy_clean!r}."
        )
    if parent_count == 1 and pr_commits == 1 and strategy_clean not in _VALID_SINGLE_COMMIT_STRATEGIES:
        raise FactoryValidationError(
            f"{repo_slug}#{pr_number} has parent_count=1, pr_commits=1 but invalid merge_strategy={strategy_clean!r}."
        )
    return strategy_clean


def _validate_optional_entry_title(raw: Mapping[str, Any], *, repo_slug: str, pr_number: int) -> None:
    if "title" not in raw or raw["title"] is None:
        return
    title = raw["title"]
    if not isinstance(title, str):
        raise FactoryValidationError(f"{repo_slug}#{pr_number}: title must be a string.")
    pr_labels = raw.get("pr_labels", ())
    issue_labels = raw.get("issue_labels", ())
    if not isinstance(pr_labels, Sequence) or isinstance(pr_labels, (str, bytes)):
        raise FactoryValidationError(f"{repo_slug}#{pr_number}: pr_labels must be a sequence of strings.")
    if not isinstance(issue_labels, Sequence) or isinstance(issue_labels, (str, bytes)):
        raise FactoryValidationError(f"{repo_slug}#{pr_number}: issue_labels must be a sequence of strings.")
    if not is_bug_fix_pr(
        title,
        pr_labels=tuple(str(x) for x in pr_labels),
        issue_labels=tuple(str(x) for x in issue_labels),
    ):
        raise FactoryValidationError(
            f"{repo_slug}#{pr_number}: PR title/labels fail bug-fix eligibility or revert exclusion."
        )


def _validate_manifest_entry(raw: Any, pre_reg: PreRegistration) -> SelectionEntry:
    if not isinstance(raw, Mapping):
        raise FactoryValidationError("Each selection manifest entry must be a mapping.")

    repo_raw = raw.get("repo")
    if not isinstance(repo_raw, str) or not repo_raw.strip():
        raise FactoryValidationError(f"Selection entry missing repo slug: {repo_raw!r}")
    repo_spec = pre_reg.repo_by_slug(repo_raw)
    if repo_spec is None:
        raise FactoryValidationError(f"Selection entry repo {repo_raw!r} is not in pre_registration.")

    pr_number = _require_strict_int(raw.get("pr_number"), field_name="pr_number", minimum=1)
    parent_count = _require_strict_int(raw.get("parent_count"), field_name="parent_count", minimum=1)
    pr_commits = _require_strict_int(raw.get("pr_commits"), field_name="pr_commits", minimum=1)
    strategy_clean = _validate_merge_strategy(
        repo_slug=repo_spec.slug,
        pr_number=pr_number,
        parent_count=parent_count,
        pr_commits=pr_commits,
        merge_strategy=raw.get("merge_strategy"),
    )

    base_sha = _require_sha40(raw.get("base_sha"), field_name="base_sha")
    fix_sha = _require_sha40(raw.get("fix_sha"), field_name="fix_sha")
    merge_commit_sha = _require_sha40(raw.get("merge_commit_sha"), field_name="merge_commit_sha")
    if fix_sha != merge_commit_sha:
        raise FactoryValidationError(f"{repo_spec.slug}#{pr_number}: fix_sha must equal merge_commit_sha.")
    if base_sha == fix_sha:
        raise FactoryValidationError(f"{repo_spec.slug}#{pr_number}: base_sha must differ from fix_sha.")

    merged_at = _parse_utc_timestamp(raw.get("merged_at"), field_name="merged_at")
    if merged_at > pre_reg.cutoff_utc:
        raise FactoryValidationError(
            f"{repo_spec.slug}#{pr_number}: merged_at {merged_at.isoformat()} "
            f"exceeds cutoff_utc {pre_reg.cutoff_utc.isoformat()}."
        )

    pr_url = raw.get("pr_url")
    expected_suffix = f"/{repo_spec.slug.lower()}/pull/{pr_number}"
    if not isinstance(pr_url, str) or not pr_url.startswith("https://") or not pr_url.lower().endswith(expected_suffix):
        raise FactoryValidationError(
            f"{repo_spec.slug}#{pr_number}: pr_url {pr_url!r} must end with {expected_suffix!r}."
        )

    _validate_optional_entry_title(raw, repo_slug=repo_spec.slug, pr_number=pr_number)

    changed_raw = raw.get("changed_files")
    if not isinstance(changed_raw, Sequence) or isinstance(changed_raw, (str, bytes)) or not changed_raw:
        raise FactoryValidationError(f"{repo_spec.slug}#{pr_number}: changed_files must be a non-empty list of paths.")
    changed_paths = tuple(str(p) for p in changed_raw)
    non_test_sources = classify_changed_files(
        changed_paths,
        source_extensions=repo_spec.source_extensions,
        excluded_globs=pre_reg.excluded_globs,
    )
    if not (pre_reg.min_non_test_source_files <= len(non_test_sources) <= pre_reg.max_non_test_source_files):
        raise FactoryValidationError(
            f"{repo_spec.slug}#{pr_number}: touches {len(non_test_sources)} non-test source files "
            f"(required {pre_reg.min_non_test_source_files}..{pre_reg.max_non_test_source_files})."
        )

    return SelectionEntry(
        repo=repo_spec.slug,
        pr_number=pr_number,
        merge_strategy=strategy_clean,
        pr_commits=pr_commits,
        parent_count=parent_count,
        base_sha=base_sha,
        fix_sha=fix_sha,
        merge_commit_sha=merge_commit_sha,
        merged_at=merged_at,
        pr_url=pr_url,
        changed_files=changed_paths,
        non_test_source_files=non_test_sources,
    )


def validate_selection_manifest(
    manifest: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    pre_reg: PreRegistration | Mapping[str, Any],
) -> SelectionManifest:
    """Validate `selection_manifest.json` against Section 2 uniqueness, merge-strategy, and file-scope rules."""
    validated_pre = pre_reg if isinstance(pre_reg, PreRegistration) else validate_pre_registration(pre_reg)
    raw_entries = manifest.get("entries", manifest.get("candidates")) if isinstance(manifest, Mapping) else manifest
    if not isinstance(raw_entries, Sequence) or isinstance(raw_entries, (str, bytes)):
        raise FactoryValidationError("Selection manifest must provide a sequence of entries.")
    if len(raw_entries) != COHORT_SIZE:
        raise FactoryValidationError(
            f"Selection manifest must contain exactly {COHORT_SIZE} PRs, got {len(raw_entries)}."
        )

    entries: list[SelectionEntry] = []
    seen_prs: set[tuple[str, int]] = set()
    seen_merge_shas: set[str] = set()
    per_repo_counts: dict[str, int] = {repo.slug: 0 for repo in validated_pre.repositories}

    for item in raw_entries:
        entry = _validate_manifest_entry(item, validated_pre)
        pr_key = (entry.repo.lower(), entry.pr_number)
        if pr_key in seen_prs:
            raise FactoryValidationError(f"Duplicate PR in selection manifest: {entry.repo}#{entry.pr_number}.")
        if entry.merge_commit_sha in seen_merge_shas:
            raise FactoryValidationError(f"Duplicate merge_commit_sha in selection manifest: {entry.merge_commit_sha}.")
        seen_prs.add(pr_key)
        seen_merge_shas.add(entry.merge_commit_sha)
        per_repo_counts[entry.repo] += 1
        entries.append(entry)

    for repo_slug, count in per_repo_counts.items():
        if count != PER_REPO_SIZE:
            raise FactoryValidationError(
                f"Repository {repo_slug!r} must have exactly {PER_REPO_SIZE} selected PRs, got {count}."
            )

    return SelectionManifest(entries=tuple(entries), per_repo_counts=per_repo_counts)


# ---------------------------------------------------------------------------
# Wilson 95% score CI & rate formatting (Sections 1 & 5)
# ---------------------------------------------------------------------------


def wilson_ci95(k: int, n: int) -> WilsonInterval | None:
    """Compute exact 95% Wilson score CI on `[0.0, 1.0]`, returning `None` when `n == 0`."""
    if isinstance(k, bool) or isinstance(n, bool) or not isinstance(k, int) or not isinstance(n, int):
        raise FactoryValidationError(f"wilson_ci95 requires integer k and n, got k={k!r}, n={n!r}.")
    if n < 0 or k < 0 or k > n:
        raise FactoryValidationError(f"wilson_ci95 requires 0 <= k <= n, got k={k}, n={n}.")
    if n == 0:
        return None
    p = k / n
    z2 = WILSON_Z_95 * WILSON_Z_95
    denom = 1.0 + z2 / n
    center = (p + z2 / (2.0 * n)) / denom
    margin = (WILSON_Z_95 * math.sqrt((p * (1.0 - p) + z2 / (4.0 * n)) / n)) / denom
    return WilsonInterval(low=max(0.0, center - margin), high=min(1.0, center + margin))


def format_rate_summary(k: int, n: int) -> RateSummary:
    """Build a `RateSummary`, suppressing CI and formatting `n/a (0 qualifying)` when `n == 0`."""
    ci = wilson_ci95(k, n)
    if n == 0 or ci is None:
        return RateSummary(numerator=0, denominator=0, rate=None, ci95=None, display=NA_ZERO_QUALIFYING)
    rate = k / n
    display = f"{k}/{n} ({rate * 100.0:.1f}%, 95% Wilson CI {ci.low * 100.0:.1f}% to {ci.high * 100.0:.1f}%)"
    return RateSummary(numerator=k, denominator=n, rate=rate, ci95=ci, display=display)


# ---------------------------------------------------------------------------
# Table 2b precedence & Section 5 detection partition
# ---------------------------------------------------------------------------


def resolve_primary_case_outcome(
    *,
    reached_provisional: bool,
    observed_codes: Iterable[CaseOutcomeCode],
) -> tuple[CaseOutcomeCode, tuple[CaseOutcomeCode, ...]]:
    """Assign primary and precedence-sorted secondary codes strictly per Table 2b."""
    rank_map = _POST_PROVISIONAL_RANK if reached_provisional else _PRE_PROVISIONAL_RANK
    unique: set[CaseOutcomeCode] = set()
    for code in observed_codes:
        if code not in rank_map:
            stage = "post-provisional" if reached_provisional else "pre-provisional"
            raise FactoryValidationError(f"Outcome code {code!r} is not valid for {stage} stage.")
        unique.add(code)

    if not unique:
        if reached_provisional:
            return "ACCEPTED", ()
        raise FactoryValidationError("Pre-provisional case must supply at least one failure outcome code.")

    if "ACCEPTED" in unique and len(unique) > 1:
        raise FactoryValidationError(f"Cannot combine ACCEPTED with failure codes: {sorted(unique)}")

    ordered = sorted(unique, key=lambda code: rank_map[code])
    return ordered[0], tuple(ordered[1:])


def _validate_three_run_pair(
    arm_a_passed_runs: Sequence[bool],
    arm_b_passed_runs: Sequence[bool],
) -> tuple[tuple[bool, bool, bool], tuple[bool, bool, bool]]:
    if len(arm_a_passed_runs) != 3 or len(arm_b_passed_runs) != 3:
        raise FactoryValidationError("Each 3-run matrix verdict requires exactly 3 boolean runs per arm.")
    for val in (*arm_a_passed_runs, *arm_b_passed_runs):
        if not isinstance(val, bool):
            raise FactoryValidationError(f"Matrix run verdict must be bool, got {val!r}.")
    a_tuple = (arm_a_passed_runs[0], arm_a_passed_runs[1], arm_a_passed_runs[2])
    b_tuple = (arm_b_passed_runs[0], arm_b_passed_runs[1], arm_b_passed_runs[2])
    for idx in range(3):
        if not a_tuple[idx] and b_tuple[idx]:
            raise FactoryValidationError(
                f"Conjunctive Arm B violation (C10) on run {idx + 1}: Arm B passed when Arm A rejected."
            )
    return a_tuple, b_tuple


def classify_detection_bucket(
    *,
    controls_valid_all_runs: bool,
    arm_a_passed_runs: Sequence[bool],
    arm_b_passed_runs: Sequence[bool],
) -> DetectionBucket:
    """Assign a verified-defective Role 2 patch to its exclusive 4-way detection bucket.

    Evaluates the failed-control rule FIRST so buckets never overlap (Section 5).
    """
    if not isinstance(controls_valid_all_runs, bool):
        raise FactoryValidationError(f"controls_valid_all_runs must be bool, got {controls_valid_all_runs!r}.")
    a_runs, b_runs = _validate_three_run_pair(arm_a_passed_runs, arm_b_passed_runs)

    # Rule 1 (evaluated FIRST): failed mandatory control assigns exclusively to mixed_inconclusive_detection.
    if not controls_valid_all_runs:
        return "mixed_inconclusive_detection"

    a_rejects = sum(1 for passed in a_runs if not passed)
    b_rejects = sum(1 for passed in b_runs if not passed)

    # Rule 2: both arms reject 3/3.
    if a_rejects == 3 and b_rejects == 3:
        return "both_caught"
    # Rule 3: Arm A passes 3/3 and Arm B rejects 3/3.
    if a_rejects == 0 and b_rejects == 3:
        return "confirmed_B_only_caught"
    # Rule 4: both arms pass 3/3.
    if a_rejects == 0 and b_rejects == 0:
        return "both_missed"
    # Rule 5: any 1/3 or 2/3 rejection on either arm.
    return "mixed_inconclusive_detection"


# ---------------------------------------------------------------------------
# Cohort validation, exact Decimal/Fraction metrics, and Section 7 evaluator
# ---------------------------------------------------------------------------


def _require_non_negative_decimal(val: Decimal, *, field_name: str) -> Decimal:
    if not isinstance(val, Decimal) or not val.is_finite() or val < Decimal("0"):
        raise FactoryValidationError(f"{field_name} must be a finite non-negative Decimal, got {val!r}.")
    return val


def _runs_identical(runs: tuple[bool, bool, bool]) -> bool:
    return runs[0] == runs[1] == runs[2]


def _validate_case_stage_and_codes(case: FactoryCaseOutcome) -> tuple[bool, bool]:
    if not case.repo.strip():
        raise FactoryValidationError("Case repo must not be empty.")
    _require_strict_int(case.pr_number, field_name="pr_number", minimum=1)
    _require_strict_int(case.t1_count, field_name="t1_count", minimum=0)
    _require_strict_int(case.t2_count, field_name="t2_count", minimum=0)
    _require_strict_int(case.unkilled_survivors, field_name="unkilled_survivors", minimum=0)
    _require_strict_int(case.matrix_runs_completed, field_name="matrix_runs_completed", minimum=0)
    _require_non_negative_decimal(case.wall_clock_minutes, field_name="wall_clock_minutes")
    _require_non_negative_decimal(case.setup_minutes, field_name="setup_minutes")
    _require_non_negative_decimal(case.adjudicator_minutes, field_name="adjudicator_minutes")
    _require_non_negative_decimal(case.api_cost_usd, field_name="api_cost_usd")
    _require_non_negative_decimal(case.actual_api_cost_gbp, field_name="actual_api_cost_gbp")

    if case.setup_minutes > MAX_ASSISTED_SETUP_MINUTES:
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: setup_minutes {case.setup_minutes} exceeds 15-minute cap."
        )
    if case.zero_touch and not case.reached_provisional:
        raise FactoryValidationError(f"{case.repo}#{case.pr_number}: zero_touch requires reached_provisional=True.")
    if case.zero_touch and case.setup_minutes > Decimal("0"):
        raise FactoryValidationError(f"{case.repo}#{case.pr_number}: zero_touch case must have setup_minutes == 0.")

    rank_map = _POST_PROVISIONAL_RANK if case.reached_provisional else _PRE_PROVISIONAL_RANK
    if case.primary_code not in rank_map:
        stage = "post-provisional" if case.reached_provisional else "pre-provisional"
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: primary_code {case.primary_code!r} is invalid for {stage} stage."
        )

    seen_sec: set[CaseOutcomeCode] = set()
    primary_rank = rank_map[case.primary_code]
    for sec in case.secondary_codes:
        if sec not in rank_map:
            raise FactoryValidationError(
                f"{case.repo}#{case.pr_number}: secondary code {sec!r} invalid for case stage."
            )
        if sec in {"ACCEPTED", case.primary_code} or sec in seen_sec:
            raise FactoryValidationError(
                f"{case.repo}#{case.pr_number}: invalid duplicate or ACCEPTED secondary code {sec!r}."
            )
        if rank_map[sec] < primary_rank:
            raise FactoryValidationError(
                f"{case.repo}#{case.pr_number}: secondary code {sec!r} outranks primary_code {case.primary_code!r}."
            )
        seen_sec.add(sec)

    if case.primary_code == "ACCEPTED" and case.secondary_codes:
        raise FactoryValidationError(f"{case.repo}#{case.pr_number}: ACCEPTED cannot carry secondary failure codes.")

    has_c10 = case.primary_code == "C10" or "C10" in seen_sec
    has_c11 = case.primary_code == "C11" or "C11" in seen_sec
    return has_c10, has_c11


def _validate_scored_outcome_code(
    case: FactoryCaseOutcome,
    alt: Role3AlternativeVerdict,
    b_alt: tuple[bool, bool, bool],
) -> None:
    is_c7 = not (case.controls_valid_all_runs and case.verdicts_identical_all_runs)
    if is_c7:
        if case.primary_code != "C7":
            raise FactoryValidationError(
                f"{case.repo}#{case.pr_number}: failed control or non-identical 3-run matrix "
                "must have primary_code='C7'."
            )
        return
    if case.primary_code == "C7":
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: primary_code='C7' contradicts 3/3 valid identical controls and verdicts."
        )

    is_distinct_valid = alt.stage_a == "verified_valid" and alt.stage_b == "distinct"
    arm_b_rejected = any(not ok for ok in b_alt)
    if is_distinct_valid and arm_b_rejected:
        expected: CaseOutcomeCode = "C8"
    elif not is_distinct_valid:
        expected = "C9"
    else:
        expected = "ACCEPTED"
    if case.primary_code != expected:
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: expected primary_code={expected!r} for scored outcome, "
            f"got {case.primary_code!r}."
        )


def _validate_scored_eligible_case(case: FactoryCaseOutcome) -> None:
    if case.matrix_runs_completed != 3:
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: scored_eligible case must have matrix_runs_completed == 3."
        )
    if case.controls_valid_all_runs is None or case.verdicts_identical_all_runs is None:
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: scored_eligible case requires controls_valid_all_runs "
            "and verdicts_identical_all_runs."
        )
    if sorted(patch.source for patch in case.role2_patches) != ["2a", "2b"]:
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: scored_eligible case requires exactly one Role 2a and one Role 2b patch."
        )

    observed_identical = True
    for patch in case.role2_patches:
        a_runs, b_runs = _validate_three_run_pair(patch.arm_a_passed_runs, patch.arm_b_passed_runs)
        if not (_runs_identical(a_runs) and _runs_identical(b_runs)):
            observed_identical = False

    if case.role3_alternative is None:
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: scored_eligible case requires Role 3 alternative adjudication."
        )
    alt = case.role3_alternative
    a_alt, b_alt = _validate_three_run_pair(alt.arm_a_passed_runs, alt.arm_b_passed_runs)
    if not (_runs_identical(a_alt) and _runs_identical(b_alt)):
        observed_identical = False

    if alt.stage_a == "not_valid" and alt.stage_b != "not_applicable":
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: Role 3 stage_a='not_valid' requires stage_b='not_applicable'."
        )
    if alt.stage_a == "verified_valid" and alt.stage_b not in {"distinct", "not_distinct"}:
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: Role 3 stage_a='verified_valid' requires stage_b in distinct/not_distinct."
        )
    for tag in alt.root_cause_tags:
        if tag not in ALL_FP_ROOT_CAUSE_TAGS:
            raise FactoryValidationError(f"{case.repo}#{case.pr_number}: unknown FP root_cause_tag {tag!r}.")
    if case.verdicts_identical_all_runs and not observed_identical:
        raise FactoryValidationError(
            f"{case.repo}#{case.pr_number}: verdicts_identical_all_runs=True contradicts flaky 3-run verdicts."
        )
    _validate_scored_outcome_code(case, alt, b_alt)


def _build_detection_summary(buckets: Sequence[DetectionBucket]) -> DetectionPartitionSummary:
    counts: dict[DetectionBucket, int] = {
        "both_caught": 0,
        "confirmed_B_only_caught": 0,
        "both_missed": 0,
        "mixed_inconclusive_detection": 0,
    }
    for bucket in buckets:
        counts[bucket] += 1
    total = len(buckets)
    lift = counts["confirmed_B_only_caught"]
    lift_pp = (Decimal(lift) * Decimal("100")) / Decimal(total) if total > 0 else None
    return DetectionPartitionSummary(
        total_verified_defective=total,
        both_caught=counts["both_caught"],
        confirmed_b_only_caught=lift,
        both_missed=counts["both_missed"],
        mixed_inconclusive_detection=counts["mixed_inconclusive_detection"],
        bucket_counts=counts,
        net_lift_count=lift,
        net_lift_pp=lift_pp,
        net_lift_rate=format_rate_summary(lift, total),
    )


@dataclass(frozen=True, slots=True)
class _ScopeTimeAndCost:
    wall: Decimal
    setup: Decimal
    adjud: Decimal
    human_min: Decimal
    am_setup: Decimal | None
    am_human: Decimal | None
    api_usd: Decimal
    api_gbp: Decimal
    loaded_gbp: Decimal
    am_usd: Decimal | None
    am_loaded: Decimal | None


def _compute_scope_time_and_cost(
    scope_cases: Sequence[FactoryCaseOutcome],
    n_accepted: int,
) -> _ScopeTimeAndCost:
    wall = sum((c.wall_clock_minutes for c in scope_cases), Decimal("0"))
    setup = sum((c.setup_minutes for c in scope_cases), Decimal("0"))
    adjud = sum((c.adjudicator_minutes for c in scope_cases), Decimal("0"))
    human_min = setup + adjud
    api_usd = sum((c.api_cost_usd for c in scope_cases), Decimal("0"))
    api_gbp = sum((c.actual_api_cost_gbp for c in scope_cases), Decimal("0"))
    loaded_gbp = api_gbp + (human_min * HUMAN_HOURLY_RATE_GBP) / MINUTES_PER_HOUR

    if n_accepted == 0:
        return _ScopeTimeAndCost(wall, setup, adjud, human_min, None, None, api_usd, api_gbp, loaded_gbp, None, None)
    denom = Decimal(n_accepted)
    return _ScopeTimeAndCost(
        wall=wall,
        setup=setup,
        adjud=adjud,
        human_min=human_min,
        am_setup=setup / denom,
        am_human=human_min / denom,
        api_usd=api_usd,
        api_gbp=api_gbp,
        loaded_gbp=loaded_gbp,
        am_usd=api_usd / denom,
        am_loaded=loaded_gbp / denom,
    )


def _check_abandon_triggers(
    *,
    n_final_accepted: int,
    min_final_per_repo: int,
    n_scored_eligible: int,
    n_scored_reproducible: int,
    total_distinct_valid_alternatives: int,
    arm_b_fp_rejected: int,
    total_verified_defective: int,
    net_lift_count: int,
    total_active_human_minutes: Decimal,
    total_api_cost_usd: Decimal,
) -> tuple[str, ...]:
    triggers: list[str] = []
    if n_final_accepted < 6 or min_final_per_repo < 2:
        triggers.append("1a_final_accepted_or_repo_floor")
    if total_distinct_valid_alternatives >= 10 and (
        Fraction(arm_b_fp_rejected, total_distinct_valid_alternatives) > Fraction(1, 10)
    ):
        triggers.append("1b_arm_b_fp_rate_gt_10pct")
    if total_verified_defective >= 4 and (
        net_lift_count < 2 or Fraction(net_lift_count, total_verified_defective) < Fraction(1, 10)
    ):
        triggers.append("1c_net_lift_below_floor")
    if n_scored_eligible >= 5 and Fraction(n_scored_reproducible, n_scored_eligible) < Fraction(85, 100):
        triggers.append("1d_reproducibility_lt_85pct")
    if n_final_accepted >= 6:
        human_exact = Fraction(total_active_human_minutes)
        api_usd_exact = Fraction(total_api_cost_usd)
        if human_exact > Fraction(60) * n_final_accepted or api_usd_exact > Fraction(30) * n_final_accepted:
            triggers.append("1e_amortised_human_or_api_cost")
    return tuple(triggers)


def _check_pass_failures(
    *,
    n_final_accepted: int,
    min_final_per_repo: int,
    n_zero_touch_eligible: int,
    n_scored_eligible: int,
    n_scored_reproducible: int,
    total_distinct_valid_alternatives: int,
    arm_b_fp_rejected: int,
    arm_b_internal_symbol_coupling_rejections: int,
    total_verified_defective: int,
    net_lift_count: int,
    confirmed_source_2a_escape_cases: int,
    total_active_human_minutes: Decimal,
    total_api_cost_usd: Decimal,
    total_actual_api_cost_gbp: Decimal,
) -> tuple[str, ...]:
    failed_pass: list[str] = []
    if not (((n_zero_touch_eligible >= 8) or (n_final_accepted >= 10)) and (min_final_per_repo >= 3)):
        failed_pass.append("3a_yield_or_repo_floor")
    if (
        total_distinct_valid_alternatives == 0
        or Fraction(arm_b_fp_rejected, total_distinct_valid_alternatives) > Fraction(1, 20)
        or arm_b_internal_symbol_coupling_rejections > 0
    ):
        failed_pass.append("3b_arm_b_fp_or_internal_symbol_coupling")
    if (
        total_verified_defective == 0
        or net_lift_count < 4
        or Fraction(net_lift_count, total_verified_defective) < Fraction(1, 4)
        or confirmed_source_2a_escape_cases < 2
    ):
        failed_pass.append("3c_net_lift_or_source_2a_escapes")
    if n_scored_eligible == 0 or Fraction(n_scored_reproducible, n_scored_eligible) < Fraction(95, 100):
        failed_pass.append("3d_initial_reproducibility_lt_95pct")
    human_exact = Fraction(total_active_human_minutes)
    api_usd_exact = Fraction(total_api_cost_usd)
    loaded_gbp_exact = Fraction(total_actual_api_cost_gbp) + human_exact * Fraction(100, 60)
    if (
        n_final_accepted == 0
        or human_exact > Fraction(30) * n_final_accepted
        or api_usd_exact > Fraction(15) * n_final_accepted
        or loaded_gbp_exact > Fraction(65) * n_final_accepted
    ):
        failed_pass.append("3e_amortised_time_api_or_loaded_cost")
    return tuple(failed_pass)


def _evaluate_section_7_decision(
    *,
    c11_count: int,
    n_final_accepted: int,
    min_final_per_repo: int,
    n_zero_touch_eligible: int,
    n_scored_eligible: int,
    n_scored_reproducible: int,
    total_distinct_valid_alternatives: int,
    arm_b_fp_rejected: int,
    arm_b_internal_symbol_coupling_rejections: int,
    total_verified_defective: int,
    net_lift_count: int,
    confirmed_source_2a_escape_cases: int,
    total_active_human_minutes: Decimal,
    total_api_cost_usd: Decimal,
    total_actual_api_cost_gbp: Decimal,
) -> tuple[DecisionOutcome, DecisionReasonCategory, tuple[str, ...], tuple[str, ...]]:
    """Evaluate Section 7 decision table in strict precedence order using exact `Fraction` checks."""
    if c11_count > 0:
        return "INCONCLUSIVE", "incomplete_execution", ("0_incomplete_c11",), ()

    abandon_triggers = _check_abandon_triggers(
        n_final_accepted=n_final_accepted,
        min_final_per_repo=min_final_per_repo,
        n_scored_eligible=n_scored_eligible,
        n_scored_reproducible=n_scored_reproducible,
        total_distinct_valid_alternatives=total_distinct_valid_alternatives,
        arm_b_fp_rejected=arm_b_fp_rejected,
        total_verified_defective=total_verified_defective,
        net_lift_count=net_lift_count,
        total_active_human_minutes=total_active_human_minutes,
        total_api_cost_usd=total_api_cost_usd,
    )
    if abandon_triggers:
        return "ABANDON", "abandon_trigger", abandon_triggers, ()

    evidence_gaps: list[str] = []
    if total_distinct_valid_alternatives < 10:
        evidence_gaps.append("2a_distinct_valid_alternatives_lt_10")
    if total_verified_defective == 0:
        evidence_gaps.append("2b_zero_verified_defective")
    if confirmed_source_2a_escape_cases < 2:
        evidence_gaps.append("2c_confirmed_source_2a_escape_cases_lt_2")
    if evidence_gaps:
        return "INCONCLUSIVE", "insufficient_evidence", tuple(evidence_gaps), ()

    failed_pass = _check_pass_failures(
        n_final_accepted=n_final_accepted,
        min_final_per_repo=min_final_per_repo,
        n_zero_touch_eligible=n_zero_touch_eligible,
        n_scored_eligible=n_scored_eligible,
        n_scored_reproducible=n_scored_reproducible,
        total_distinct_valid_alternatives=total_distinct_valid_alternatives,
        arm_b_fp_rejected=arm_b_fp_rejected,
        arm_b_internal_symbol_coupling_rejections=arm_b_internal_symbol_coupling_rejections,
        total_verified_defective=total_verified_defective,
        net_lift_count=net_lift_count,
        confirmed_source_2a_escape_cases=confirmed_source_2a_escape_cases,
        total_active_human_minutes=total_active_human_minutes,
        total_api_cost_usd=total_api_cost_usd,
        total_actual_api_cost_gbp=total_actual_api_cost_gbp,
    )
    if not failed_pass:
        return "PASS", "all_pass_criteria_met", (), ()
    return "NARROW", "narrow_criteria", (), failed_pass


@dataclass(frozen=True, slots=True)
class _CohortPopulations:
    by_repo: Mapping[str, list[FactoryCaseOutcome]]
    outcome_counts: Mapping[CaseOutcomeCode, int]
    n_provisional: int
    n_provisional_c11: int
    n_eligible_provisional: int
    n_zero_touch_provisional: int
    n_zero_touch_eligible: int
    c10_primary: int
    c10_secondary: int
    scored_cases: tuple[FactoryCaseOutcome, ...]


def _collect_cohort_populations(cases: Sequence[FactoryCaseOutcome]) -> _CohortPopulations:
    if len(cases) != COHORT_SIZE:
        raise FactoryValidationError(
            f"Cohort must contain exactly {COHORT_SIZE} pre-registered cases, got {len(cases)}."
        )
    by_repo: dict[str, list[FactoryCaseOutcome]] = {}
    seen_prs: set[tuple[str, int]] = set()
    outcome_counts: dict[CaseOutcomeCode, int] = dict.fromkeys(ALL_CASE_OUTCOME_CODES, 0)
    n_provisional = 0
    n_provisional_c11 = 0
    n_eligible_provisional = 0
    n_zero_touch_provisional = 0
    n_zero_touch_eligible = 0
    c10_primary = 0
    c10_secondary = 0
    scored_cases: list[FactoryCaseOutcome] = []

    for case in cases:
        has_c10, has_c11 = _validate_case_stage_and_codes(case)
        pr_key = (case.repo.lower(), case.pr_number)
        if pr_key in seen_prs:
            raise FactoryValidationError(f"Duplicate case in cohort: {case.repo}#{case.pr_number}.")
        seen_prs.add(pr_key)
        by_repo.setdefault(case.repo, []).append(case)
        outcome_counts[case.primary_code] += 1
        c10_primary += int(case.primary_code == "C10")
        c10_secondary += int(case.primary_code != "C10" and "C10" in case.secondary_codes)

        if case.reached_provisional:
            n_provisional += 1
            n_provisional_c11 += int(case.primary_code == "C11")
            n_eligible_provisional += int(not has_c10)
            n_zero_touch_provisional += int(case.zero_touch)
            n_zero_touch_eligible += int(case.zero_touch and not has_c10)
            if not has_c10 and not has_c11:
                _validate_scored_eligible_case(case)
                scored_cases.append(case)

    if len(by_repo) != 2 or any(len(items) != PER_REPO_SIZE for items in by_repo.values()):
        counts_str = {repo: len(items) for repo, items in by_repo.items()}
        raise FactoryValidationError(
            f"Cohort must have exactly 2 repositories with {PER_REPO_SIZE} cases each, got {counts_str}."
        )

    c1_to_c11 = sum(outcome_counts[code] for code in ALL_CASE_OUTCOME_CODES if code != "ACCEPTED")
    n_final_accepted = outcome_counts["ACCEPTED"]
    if c1_to_c11 + n_final_accepted != COHORT_SIZE:
        raise FactoryValidationError(
            f"Table 2b invariant violated: sum(C1..C11) + ACCEPTED = {c1_to_c11 + n_final_accepted} != {COHORT_SIZE}."
        )
    expected_prov = (
        outcome_counts["C7"]
        + outcome_counts["C8"]
        + outcome_counts["C9"]
        + outcome_counts["C10"]
        + n_final_accepted
        + n_provisional_c11
    )
    if n_provisional != expected_prov:
        raise FactoryValidationError(
            f"Table 2b provisional invariant violated: n_provisional={n_provisional} != {expected_prov}."
        )
    return _CohortPopulations(
        by_repo=by_repo,
        outcome_counts=outcome_counts,
        n_provisional=n_provisional,
        n_provisional_c11=n_provisional_c11,
        n_eligible_provisional=n_eligible_provisional,
        n_zero_touch_provisional=n_zero_touch_provisional,
        n_zero_touch_eligible=n_zero_touch_eligible,
        c10_primary=c10_primary,
        c10_secondary=c10_secondary,
        scored_cases=tuple(scored_cases),
    )


@dataclass(frozen=True, slots=True)
class _ScoredMetrics:
    total_distinct_valid: int
    arm_a_fp_rejected: int
    arm_b_fp_rejected: int
    arm_b_fp_root_causes: Mapping[FpRootCauseTag, int]
    arm_b_internal_symbol_coupling: int
    det_combined: DetectionPartitionSummary
    det_2a: DetectionPartitionSummary
    det_2b: DetectionPartitionSummary
    confirmed_2a_escape_cases: int
    n_scored_reproducible: int


def _score_eligible_cases(scored_cases: Sequence[FactoryCaseOutcome]) -> _ScoredMetrics:
    total_distinct_valid = 0
    arm_a_fp_rejected = 0
    arm_b_fp_rejected = 0
    arm_b_fp_root_causes: dict[FpRootCauseTag, int] = dict.fromkeys(ALL_FP_ROOT_CAUSE_TAGS, 0)
    arm_b_internal_symbol_coupling = 0
    buckets_all: list[DetectionBucket] = []
    buckets_2a: list[DetectionBucket] = []
    buckets_2b: list[DetectionBucket] = []
    confirmed_2a_escape_cases = 0
    n_scored_reproducible = 0

    for case in scored_cases:
        assert case.controls_valid_all_runs is not None
        assert case.verdicts_identical_all_runs is not None
        assert case.role3_alternative is not None

        if case.controls_valid_all_runs and case.verdicts_identical_all_runs:
            n_scored_reproducible += 1

        alt = case.role3_alternative
        if alt.stage_a == "verified_valid" and alt.stage_b == "distinct":
            total_distinct_valid += 1
            arm_a_fp_rejected += int(any(not ok for ok in alt.arm_a_passed_runs))
            if any(not ok for ok in alt.arm_b_passed_runs):
                arm_b_fp_rejected += 1
                for tag in alt.root_cause_tags:
                    arm_b_fp_root_causes[tag] += 1
                arm_b_internal_symbol_coupling += int("internal_symbol_coupling" in alt.root_cause_tags)

        for patch in case.role2_patches:
            if patch.adjudication != "verified_defective":
                continue
            bucket = classify_detection_bucket(
                controls_valid_all_runs=case.controls_valid_all_runs,
                arm_a_passed_runs=patch.arm_a_passed_runs,
                arm_b_passed_runs=patch.arm_b_passed_runs,
            )
            buckets_all.append(bucket)
            if patch.source == "2a":
                buckets_2a.append(bucket)
                confirmed_2a_escape_cases += int(bucket == "confirmed_B_only_caught")
            else:
                buckets_2b.append(bucket)

    return _ScoredMetrics(
        total_distinct_valid=total_distinct_valid,
        arm_a_fp_rejected=arm_a_fp_rejected,
        arm_b_fp_rejected=arm_b_fp_rejected,
        arm_b_fp_root_causes=arm_b_fp_root_causes,
        arm_b_internal_symbol_coupling=arm_b_internal_symbol_coupling,
        det_combined=_build_detection_summary(buckets_all),
        det_2a=_build_detection_summary(buckets_2a),
        det_2b=_build_detection_summary(buckets_2b),
        confirmed_2a_escape_cases=confirmed_2a_escape_cases,
        n_scored_reproducible=n_scored_reproducible,
    )


def _summarize_per_repo(
    by_repo: Mapping[str, list[FactoryCaseOutcome]],
) -> dict[str, RepoYieldAndCostSummary]:
    per_repo_summaries: dict[str, RepoYieldAndCostSummary] = {}
    for repo_slug, repo_cases in sorted(by_repo.items()):
        r_prov = sum(1 for c in repo_cases if c.reached_provisional)
        r_zt_prov = sum(1 for c in repo_cases if c.reached_provisional and c.zero_touch)
        r_zt_elig = sum(
            1
            for c in repo_cases
            if c.reached_provisional and c.zero_touch and c.primary_code != "C10" and "C10" not in c.secondary_codes
        )
        r_acc = sum(1 for c in repo_cases if c.primary_code == "ACCEPTED")
        tc = _compute_scope_time_and_cost(repo_cases, r_acc)
        per_repo_summaries[repo_slug] = RepoYieldAndCostSummary(
            repo=repo_slug,
            attempts=PER_REPO_SIZE,
            n_zero_touch_provisional=r_zt_prov,
            n_zero_touch_eligible=r_zt_elig,
            n_provisional=r_prov,
            n_final_accepted=r_acc,
            zero_touch_provisional_rate=format_rate_summary(r_zt_prov, PER_REPO_SIZE),
            zero_touch_eligible_rate=format_rate_summary(r_zt_elig, PER_REPO_SIZE),
            provisional_rate=format_rate_summary(r_prov, PER_REPO_SIZE),
            final_accepted_rate=format_rate_summary(r_acc, PER_REPO_SIZE),
            total_wall_clock_minutes=tc.wall,
            total_setup_minutes=tc.setup,
            total_adjudicator_minutes=tc.adjud,
            total_active_human_minutes=tc.human_min,
            amortised_setup_minutes=tc.am_setup,
            amortised_human_minutes=tc.am_human,
            total_api_cost_usd=tc.api_usd,
            total_actual_api_cost_gbp=tc.api_gbp,
            total_loaded_cost_gbp=tc.loaded_gbp,
            amortised_api_cost_usd=tc.am_usd,
            amortised_loaded_cost_gbp=tc.am_loaded,
        )
    return per_repo_summaries


def evaluate_factory_cohort(cases: Sequence[FactoryCaseOutcome]) -> FactoryCohortReport:
    """Validate Table 2b invariants and compute authoritative Section 5 and Section 7 outcomes."""
    pop = _collect_cohort_populations(cases)
    scored = _score_eligible_cases(pop.scored_cases)
    per_repo_summaries = _summarize_per_repo(pop.by_repo)
    n_final_accepted = pop.outcome_counts["ACCEPTED"]
    min_final_per_repo = min(summary.n_final_accepted for summary in per_repo_summaries.values())
    pooled_tc = _compute_scope_time_and_cost(cases, n_final_accepted)

    decision, reason_category, triggered_rules, failed_pass = _evaluate_section_7_decision(
        c11_count=pop.outcome_counts["C11"],
        n_final_accepted=n_final_accepted,
        min_final_per_repo=min_final_per_repo,
        n_zero_touch_eligible=pop.n_zero_touch_eligible,
        n_scored_eligible=len(pop.scored_cases),
        n_scored_reproducible=scored.n_scored_reproducible,
        total_distinct_valid_alternatives=scored.total_distinct_valid,
        arm_b_fp_rejected=scored.arm_b_fp_rejected,
        arm_b_internal_symbol_coupling_rejections=scored.arm_b_internal_symbol_coupling,
        total_verified_defective=scored.det_combined.total_verified_defective,
        net_lift_count=scored.det_combined.net_lift_count,
        confirmed_source_2a_escape_cases=scored.confirmed_2a_escape_cases,
        total_active_human_minutes=pooled_tc.human_min,
        total_api_cost_usd=pooled_tc.api_usd,
        total_actual_api_cost_gbp=pooled_tc.api_gbp,
    )

    return FactoryCohortReport(
        decision=decision,
        reason_category=reason_category,
        triggered_rules=triggered_rules,
        failed_pass_criteria=failed_pass,
        outcome_counts=pop.outcome_counts,
        n_attempts=COHORT_SIZE,
        n_provisional=pop.n_provisional,
        n_provisional_c11=pop.n_provisional_c11,
        n_eligible_provisional=pop.n_eligible_provisional,
        n_zero_touch_provisional=pop.n_zero_touch_provisional,
        n_zero_touch_eligible=pop.n_zero_touch_eligible,
        n_scored_eligible=len(pop.scored_cases),
        n_final_accepted=n_final_accepted,
        min_final_per_repo=min_final_per_repo,
        c10_primary_count=pop.c10_primary,
        c10_secondary_count=pop.c10_secondary,
        c11_count=pop.outcome_counts["C11"],
        t1_total=sum(c.t1_count for c in cases),
        t2_total=sum(c.t2_count for c in cases),
        full_existing_suite_only_count=sum(1 for c in cases if c.arm_a_mode == "full_existing_suite_only"),
        unkilled_survivors_total=sum(c.unkilled_survivors for c in cases),
        per_repo=per_repo_summaries,
        zero_touch_provisional_rate=format_rate_summary(pop.n_zero_touch_provisional, COHORT_SIZE),
        zero_touch_eligible_rate=format_rate_summary(pop.n_zero_touch_eligible, COHORT_SIZE),
        provisional_rate=format_rate_summary(pop.n_provisional, COHORT_SIZE),
        final_accepted_rate=format_rate_summary(n_final_accepted, COHORT_SIZE),
        arm_a_fp=format_rate_summary(scored.arm_a_fp_rejected, scored.total_distinct_valid),
        arm_b_fp=format_rate_summary(scored.arm_b_fp_rejected, scored.total_distinct_valid),
        arm_b_fp_root_causes=scored.arm_b_fp_root_causes,
        arm_b_internal_symbol_coupling_rejections=scored.arm_b_internal_symbol_coupling,
        detection_combined=scored.det_combined,
        detection_source_2a=scored.det_2a,
        detection_source_2b=scored.det_2b,
        confirmed_source_2a_escape_cases=scored.confirmed_2a_escape_cases,
        initial_reproducibility=format_rate_summary(scored.n_scored_reproducible, len(pop.scored_cases)),
        total_wall_clock_minutes=pooled_tc.wall,
        total_setup_minutes=pooled_tc.setup,
        total_adjudicator_minutes=pooled_tc.adjud,
        total_active_human_minutes=pooled_tc.human_min,
        amortised_setup_minutes=pooled_tc.am_setup,
        amortised_human_minutes=pooled_tc.am_human,
        total_api_cost_usd=pooled_tc.api_usd,
        total_actual_api_cost_gbp=pooled_tc.api_gbp,
        total_loaded_cost_gbp=pooled_tc.loaded_gbp,
        amortised_api_cost_usd=pooled_tc.am_usd,
        amortised_loaded_cost_gbp=pooled_tc.am_loaded,
        api_cap_exceeded=(pooled_tc.api_usd > HARD_API_CAP_USD or pooled_tc.api_gbp > HARD_API_CAP_GBP),
    )


__all__ = [
    "ALLOWED_LICENSES",
    "ALL_CASE_OUTCOME_CODES",
    "ALL_FP_ROOT_CAUSE_TAGS",
    "BUG_FIX_LABELS",
    "COHORT_SIZE",
    "DEFAULT_EXCLUDED_GLOBS",
    "DEFAULT_SOURCE_EXTENSIONS",
    "FOUNDER_EXCLUDED_REPOS",
    "HARD_API_CAP_GBP",
    "HARD_API_CAP_USD",
    "HUMAN_HOURLY_RATE_GBP",
    "MAX_ASSISTED_SETUP_MINUTES",
    "NA_ZERO_QUALIFYING",
    "PER_REPO_SIZE",
    "POST_PROVISIONAL_PRECEDENCE",
    "PRE_PROVISIONAL_PRECEDENCE",
    "SWE_BENCH_VERIFIED_REPOS",
    "WILSON_Z_95",
    "ArmAMode",
    "CaseOutcomeCode",
    "DecisionOutcome",
    "DecisionReasonCategory",
    "DetectionBucket",
    "DetectionPartitionSummary",
    "FactoryCaseOutcome",
    "FactoryCohortReport",
    "FactoryValidationError",
    "FpRootCauseTag",
    "PreRegisteredRepo",
    "PreRegistration",
    "RateSummary",
    "RepoYieldAndCostSummary",
    "Role2PatchVerdict",
    "Role3AlternativeVerdict",
    "SelectionEntry",
    "SelectionManifest",
    "WilsonInterval",
    "classify_changed_files",
    "classify_detection_bucket",
    "doublestar_match",
    "evaluate_factory_cohort",
    "format_rate_summary",
    "is_bug_fix_pr",
    "resolve_primary_case_outcome",
    "validate_pre_registration",
    "validate_selection_manifest",
    "wilson_ci95",
]
