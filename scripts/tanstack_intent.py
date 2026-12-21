#!/usr/bin/env python3
"""Apply and verify pinned TanStack Intent setup for TanStack Start repositories only."""

from __future__ import annotations

import argparse
import copy
import json
import re
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Literal

INTENT_PACKAGE = "@tanstack/intent"
INTENT_VERSION = "0.5.7"
START_PACKAGES: tuple[str, ...] = ("@tanstack/react-start", "@tanstack/start")
ASTRO_PACKAGE = "astro"
INTENT_BLOCK_START = "<!-- intent-skills:start -->"
INTENT_BLOCK_END = "<!-- intent-skills:end -->"
DIRECT_DEP_SECTIONS: tuple[str, ...] = ("dependencies", "devDependencies")
ALL_DEP_SECTIONS: tuple[str, ...] = (
    "dependencies",
    "devDependencies",
    "peerDependencies",
    "optionalDependencies",
)


class StackKind(Enum):
    """Repository stack classification derived only from direct package.json dependencies."""

    TANSTACK_START = "tanstack-start"
    ASTRO = "astro"
    OTHER = "other"
    NO_PACKAGE_JSON = "no-package-json"


class IntentBlockStatus(Enum):
    """State of the TanStack Intent guidance block inside AGENTS.md."""

    ABSENT = "absent"
    VALID = "valid"
    EMPTY = "empty"
    MALFORMED = "malformed"


class RepoConfigError(Exception):
    """Raised when package.json or AGENTS.md has an invalid structure."""


@dataclass(frozen=True)
class StackInfo:
    """Detected stack classification and present direct Start packages."""

    kind: StackKind
    start_packages: tuple[str, ...]

    @property
    def requires_intent(self) -> bool:
        """Return True when the repository must configure TanStack Intent."""
        return self.kind is StackKind.TANSTACK_START


@dataclass(frozen=True)
class IntentBlockInspection:
    """Parsed markers and span for an AGENTS.md intent-skills guidance block."""

    status: IntentBlockStatus
    start_index: int | None = None
    end_index: int | None = None


@dataclass(frozen=True)
class CheckResult:
    """Outcome of checking a target repository for TanStack Intent compliance."""

    passed: bool
    stack: StackInfo
    errors: tuple[str, ...] = ()


@dataclass(frozen=True)
class ApplyResult:
    """Outcome of applying TanStack Intent configuration to a target repository."""

    stack: StackInfo
    status: Literal["skipped", "unchanged", "applied"]
    updated_files: tuple[str, ...] = ()


def as_json_object(value: object, label: str) -> dict[str, object]:
    """Validate that value is a JSON object with string keys."""
    if not isinstance(value, dict):
        raise RepoConfigError(f"{label} must be a JSON object.")
    result: dict[str, object] = {}
    for key, item in value.items():
        if not isinstance(key, str):
            raise RepoConfigError(f"{label} keys must be strings.")
        result[key] = item
    return result


def as_string_list(value: object, label: str) -> list[str]:
    """Validate that value is a JSON array of non-empty strings."""
    if not isinstance(value, list):
        raise RepoConfigError(f"{label} must be a list of strings.")
    items: list[str] = []
    for entry in value:
        if not isinstance(entry, str) or not entry.strip():
            raise RepoConfigError(f"{label} must contain only non-empty strings.")
        items.append(entry)
    return items


def detect_json_indent(raw: str) -> str | int:
    """Detect the leading indentation used by a formatted package.json file."""
    for line in raw.splitlines():
        if not line.strip():
            continue
        leading = line[: len(line) - len(line.lstrip(" \t"))]
        if leading:
            return leading
    return 2


def load_package_json(repo: Path) -> tuple[dict[str, object] | None, str | None]:
    """Read and validate the target repository's package.json at the filesystem boundary."""
    pkg_path = repo / "package.json"
    if not pkg_path.exists():
        return None, None
    if not pkg_path.is_file():
        raise RepoConfigError(f"{pkg_path} is not a regular file.")

    raw = pkg_path.read_text(encoding="utf-8")
    try:
        loaded: object = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RepoConfigError(f"{pkg_path} is not valid JSON: {exc.msg}") from exc

    package_data = as_json_object(loaded, "package.json")
    for section in ALL_DEP_SECTIONS:
        if section in package_data:
            as_json_object(package_data[section], f"package.json#{section}")
    return package_data, raw


def load_agents_md(repo: Path) -> str | None:
    """Read AGENTS.md when present."""
    agents_path = repo / "AGENTS.md"
    if not agents_path.exists():
        return None
    if not agents_path.is_file():
        raise RepoConfigError(f"{agents_path} is not a regular file.")
    return agents_path.read_text(encoding="utf-8")


def get_dep_section(package_data: dict[str, object], section: str) -> dict[str, object]:
    """Return a validated dependency mapping from package_data, or an empty dict if absent."""
    raw = package_data.get(section)
    if raw is None:
        return {}
    return as_json_object(raw, f"package.json#{section}")


def detect_stack_from_package(package_data: dict[str, object] | None) -> StackInfo:
    """Classify the repository stack from package.json dependencies and devDependencies only."""
    if package_data is None:
        return StackInfo(kind=StackKind.NO_PACKAGE_JSON, start_packages=())

    direct_deps: set[str] = set()
    for section in DIRECT_DEP_SECTIONS:
        direct_deps.update(get_dep_section(package_data, section).keys())

    present_start = tuple(pkg for pkg in START_PACKAGES if pkg in direct_deps)
    if present_start:
        return StackInfo(kind=StackKind.TANSTACK_START, start_packages=present_start)
    if ASTRO_PACKAGE in direct_deps:
        return StackInfo(kind=StackKind.ASTRO, start_packages=())
    return StackInfo(kind=StackKind.OTHER, start_packages=())


def inspect_intent_block(agents_text: str | None) -> IntentBlockInspection:
    """Inspect AGENTS.md for an official intent-skills guidance block."""
    if agents_text is None:
        return IntentBlockInspection(status=IntentBlockStatus.ABSENT)

    starts = [match.start() for match in re.finditer(re.escape(INTENT_BLOCK_START), agents_text)]
    ends = [match.start() for match in re.finditer(re.escape(INTENT_BLOCK_END), agents_text)]

    if not starts and not ends:
        return IntentBlockInspection(status=IntentBlockStatus.ABSENT)
    if len(starts) != 1 or len(ends) != 1:
        return IntentBlockInspection(status=IntentBlockStatus.MALFORMED)

    start_idx = starts[0]
    end_idx = ends[0]
    body_start = start_idx + len(INTENT_BLOCK_START)
    if end_idx < body_start:
        return IntentBlockInspection(status=IntentBlockStatus.MALFORMED)

    span_end = end_idx + len(INTENT_BLOCK_END)
    body = agents_text[body_start:end_idx]
    if not body.strip():
        return IntentBlockInspection(
            status=IntentBlockStatus.EMPTY,
            start_index=start_idx,
            end_index=span_end,
        )
    return IntentBlockInspection(
        status=IntentBlockStatus.VALID,
        start_index=start_idx,
        end_index=span_end,
    )


def render_intent_block() -> str:
    """Return the pinned TanStack Intent guidance block for AGENTS.md."""
    return (
        f"{INTENT_BLOCK_START}\n"
        "## TanStack Intent skills\n\n"
        f"This repository pins `{INTENT_PACKAGE}` to `{INTENT_VERSION}` in `devDependencies` "
        "and scopes `package.json#intent.skills` to the installed TanStack Start packages.\n\n"
        "Before you change TanStack Start code:\n\n"
        "1. Run your package manager's local `intent list` command from the repository root "
        "to list available package skills.\n"
        "2. Run `intent load <package>#<skill>` for any skill that matches the task "
        "and follow its `SKILL.md` guidance.\n"
        "3. Refresh this block with your locally installed `intent install` binary "
        "after you upgrade dependencies.\n"
        f"{INTENT_BLOCK_END}"
    )


def _matches_intent_wildcard(pattern: str, value: str) -> bool:
    """Match a TanStack Intent segment pattern where '*' matches any substring."""
    collapsed = re.sub(r"\*+", "*", pattern)
    regex = ".*".join(re.escape(part) for part in collapsed.split("*"))
    return re.fullmatch(regex, value) is not None


def _blocks_start_package(pattern: str, start_packages: tuple[str, ...]) -> bool:
    """Return True if an intent.exclude pattern disables all skills of a required Start package."""
    pkg_pattern, sep, skill_pattern = pattern.partition("#")
    if sep and (not skill_pattern or any(ch != "*" for ch in skill_pattern)):
        return False
    return any(_matches_intent_wildcard(pkg_pattern, pkg) for pkg in start_packages)


def _validate_intent_skills(intent_cfg: dict[str, object], start_packages: tuple[str, ...]) -> list[str]:
    """Validate package.json#intent.skills for a TanStack Start repository."""
    if "skills" not in intent_cfg:
        return ["package.json#intent is missing a skills allowlist."]

    try:
        skills = as_string_list(intent_cfg["skills"], "package.json#intent.skills")
    except RepoConfigError as exc:
        return [str(exc)]

    errors: list[str] = []
    wildcards = [entry for entry in skills if "*" in entry]
    if wildcards:
        joined = ", ".join(wildcards)
        errors.append(f"package.json#intent.skills must not use wildcards ({joined}).")

    missing = [pkg for pkg in start_packages if pkg not in skills]
    if missing:
        joined = ", ".join(missing)
        errors.append(f"package.json#intent.skills is missing present Start package(s): {joined}.")

    absent_start = [pkg for pkg in START_PACKAGES if pkg not in start_packages and pkg in skills]
    if absent_start:
        joined = ", ".join(absent_start)
        errors.append(f"package.json#intent.skills lists Start package(s) not in dependencies: {joined}.")

    return errors


def _validate_intent_exclude(intent_cfg: dict[str, object], start_packages: tuple[str, ...]) -> list[str]:
    """Validate package.json#intent.exclude does not block required Start packages."""
    if "exclude" not in intent_cfg:
        return []

    try:
        excludes = as_string_list(intent_cfg["exclude"], "package.json#intent.exclude")
    except RepoConfigError as exc:
        return [str(exc)]

    blocked = [entry for entry in excludes if _blocks_start_package(entry, start_packages)]
    if blocked:
        joined = ", ".join(blocked)
        return [f"package.json#intent.exclude blocks required Start package(s): {joined}."]
    return []


def validate_intent_config(package_data: dict[str, object], start_packages: tuple[str, ...]) -> list[str]:
    """Validate package.json#intent.skills and exclude entries for a Start repository."""
    if "intent" not in package_data:
        return ["package.json is missing intent.skills allowlist."]

    try:
        intent_cfg = as_json_object(package_data["intent"], "package.json#intent")
    except RepoConfigError as exc:
        return [str(exc)]

    return [
        *_validate_intent_skills(intent_cfg, start_packages),
        *_validate_intent_exclude(intent_cfg, start_packages),
    ]


def _evaluate_start_repo(
    package_data: dict[str, object],
    stack: StackInfo,
    agents_text: str | None,
    block: IntentBlockInspection,
) -> list[str]:
    """Return compliance errors for a TanStack Start repository."""
    errors: list[str] = []
    deps = get_dep_section(package_data, "dependencies")
    dev_deps = get_dep_section(package_data, "devDependencies")

    if INTENT_PACKAGE in deps:
        errors.append(f"{INTENT_PACKAGE} must be in devDependencies, not dependencies.")

    pin = dev_deps.get(INTENT_PACKAGE)
    if pin != INTENT_VERSION:
        errors.append(
            f"devDependencies[{INTENT_PACKAGE!r}] must be pinned to {INTENT_VERSION!r} (found {pin!r}).",
        )

    errors.extend(validate_intent_config(package_data, stack.start_packages))

    block_errors: dict[IntentBlockStatus, str] = {
        IntentBlockStatus.ABSENT: (
            "AGENTS.md is missing; expected an intent-skills guidance block."
            if agents_text is None
            else f"AGENTS.md is missing the intent-skills block ({INTENT_BLOCK_START} ... {INTENT_BLOCK_END})."
        ),
        IntentBlockStatus.EMPTY: "AGENTS.md has an empty intent-skills block.",
        IntentBlockStatus.MALFORMED: "AGENTS.md has malformed intent-skills markers.",
    }
    if block.status in block_errors:
        errors.append(block_errors[block.status])

    return errors


def _evaluate_non_start_repo(
    package_data: dict[str, object] | None,
    stack: StackInfo,
    block: IntentBlockInspection,
) -> list[str]:
    """Return compliance errors for an Astro or other non-Start repository."""
    errors: list[str] = []
    if package_data is not None:
        for section in ALL_DEP_SECTIONS:
            if INTENT_PACKAGE in get_dep_section(package_data, section):
                errors.append(
                    f"{INTENT_PACKAGE} must not appear in package.json#{section} on a {stack.kind.value} repo.",
                )
        if "intent" in package_data:
            errors.append(f"package.json#intent must not be present on a {stack.kind.value} repo.")

    if block.status is not IntentBlockStatus.ABSENT:
        errors.append(f"AGENTS.md must not contain an intent-skills block on a {stack.kind.value} repo.")
    return errors


def evaluate_repo(package_data: dict[str, object] | None, agents_text: str | None) -> CheckResult:
    """Evaluate TanStack Intent compliance for a parsed repository snapshot."""
    stack = detect_stack_from_package(package_data)
    block = inspect_intent_block(agents_text)
    if stack.requires_intent:
        assert package_data is not None
        errors = _evaluate_start_repo(package_data, stack, agents_text, block)
    else:
        errors = _evaluate_non_start_repo(package_data, stack, block)
    return CheckResult(passed=not errors, stack=stack, errors=tuple(errors))


def build_updated_package_json(
    package_data: dict[str, object],
    start_packages: tuple[str, ...],
) -> dict[str, object]:
    """Return a copy of package_data with pinned @tanstack/intent and scoped intent.skills."""
    updated = copy.deepcopy(package_data)

    deps = get_dep_section(updated, "dependencies")
    if INTENT_PACKAGE in deps:
        del deps[INTENT_PACKAGE]
        updated["dependencies"] = deps

    dev_deps = get_dep_section(updated, "devDependencies")
    dev_deps[INTENT_PACKAGE] = INTENT_VERSION
    updated["devDependencies"] = dev_deps

    intent_cfg = as_json_object(updated["intent"], "package.json#intent") if "intent" in updated else {}

    if "exclude" in intent_cfg:
        excludes = as_string_list(intent_cfg["exclude"], "package.json#intent.exclude")
        blocked = [entry for entry in excludes if _blocks_start_package(entry, start_packages)]
        if blocked:
            joined = ", ".join(blocked)
            raise RepoConfigError(
                f"package.json#intent.exclude blocks required Start package(s): {joined}.",
            )

    cleaned_skills: list[str] = []
    if "skills" in intent_cfg:
        existing_skills = as_string_list(intent_cfg["skills"], "package.json#intent.skills")
        for entry in existing_skills:
            if "*" in entry:
                continue
            if entry in START_PACKAGES and entry not in start_packages:
                continue
            if entry not in cleaned_skills:
                cleaned_skills.append(entry)

    for pkg in start_packages:
        if pkg not in cleaned_skills:
            cleaned_skills.append(pkg)

    intent_cfg["skills"] = cleaned_skills
    updated["intent"] = intent_cfg
    return updated


def build_updated_agents_md(agents_text: str | None) -> str:
    """Return AGENTS.md text with a valid intent-skills block while preserving existing valid blocks."""
    block = inspect_intent_block(agents_text)
    if block.status is IntentBlockStatus.VALID:
        assert agents_text is not None
        return agents_text
    if block.status is IntentBlockStatus.MALFORMED:
        raise RepoConfigError("AGENTS.md has malformed intent-skills markers.")

    rendered = render_intent_block()
    if block.status is IntentBlockStatus.EMPTY:
        assert agents_text is not None
        assert block.start_index is not None
        assert block.end_index is not None
        return f"{agents_text[: block.start_index]}{rendered}{agents_text[block.end_index :]}"

    if agents_text is None or not agents_text.strip():
        return f"{rendered}\n"
    return f"{agents_text.rstrip()}\n\n{rendered}\n"


def write_text_atomic(path: Path, content: str) -> None:
    """Write text to a temporary file in the same directory and replace path atomically."""
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(content)
        tmp_path.replace(path)
    except BaseException:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def check_repo(repo: Path) -> CheckResult:
    """Check a target repository on disk for TanStack Intent compliance."""
    if not repo.is_dir():
        raise RepoConfigError(f"Repository path is not a directory: {repo}")
    package_data, _ = load_package_json(repo)
    agents_text = load_agents_md(repo)
    return evaluate_repo(package_data, agents_text)


def apply_repo(repo: Path) -> ApplyResult:
    """Apply pinned TanStack Intent configuration when the repository uses TanStack Start."""
    if not repo.is_dir():
        raise RepoConfigError(f"Repository path is not a directory: {repo}")
    package_data, raw_package_json = load_package_json(repo)
    stack = detect_stack_from_package(package_data)
    if not stack.requires_intent:
        return ApplyResult(stack=stack, status="skipped")

    assert package_data is not None
    assert raw_package_json is not None

    agents_text = load_agents_md(repo)
    updated_pkg = build_updated_package_json(package_data, stack.start_packages)
    updated_agents = build_updated_agents_md(agents_text)

    updated_files: list[str] = []
    if updated_pkg != package_data:
        indent = detect_json_indent(raw_package_json)
        rendered_pkg = json.dumps(updated_pkg, indent=indent, ensure_ascii=False) + "\n"
        write_text_atomic(repo / "package.json", rendered_pkg)
        updated_files.append("package.json")

    if updated_agents != agents_text:
        write_text_atomic(repo / "AGENTS.md", updated_agents)
        updated_files.append("AGENTS.md")

    if not updated_files:
        return ApplyResult(stack=stack, status="unchanged")
    return ApplyResult(stack=stack, status="applied", updated_files=tuple(updated_files))


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Apply or check pinned TanStack Intent setup for TanStack Start repositories.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    check_parser = subparsers.add_parser("check", help="Verify TanStack Intent rules for a target repo.")
    check_parser.add_argument("repo", nargs="?", type=Path, default=Path(), help="Path to target repository.")

    apply_parser = subparsers.add_parser("apply", help="Apply TanStack Intent to a Start target repo.")
    apply_parser.add_argument("repo", nargs="?", type=Path, default=Path(), help="Path to target repository.")

    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    args = parse_args(sys.argv[1:] if argv is None else argv)
    repo = Path(args.repo).resolve()

    try:
        if args.command == "check":
            result = check_repo(repo)
            if result.passed:
                if result.stack.requires_intent:
                    pkgs = ", ".join(result.stack.start_packages)
                    sys.stdout.write(
                        f"PASS {repo} ({result.stack.kind.value}: {pkgs}; {INTENT_PACKAGE}@{INTENT_VERSION})\n",
                    )
                else:
                    sys.stdout.write(
                        f"PASS {repo} ({result.stack.kind.value}: Intent absent)\n",
                    )
                return 0

            for error in result.errors:
                sys.stderr.write(f"FAIL {repo} ({result.stack.kind.value}): {error}\n")
            return 1

        apply_result = apply_repo(repo)
    except RepoConfigError as exc:
        sys.stderr.write(f"FAIL {repo}: {exc}\n")
        return 1

    if apply_result.status == "skipped":
        sys.stdout.write(
            f"SKIP {repo} ({apply_result.stack.kind.value}: TanStack Intent applies to TanStack Start apps only)\n",
        )
        return 0

    pkgs = ", ".join(apply_result.stack.start_packages)
    if apply_result.status == "unchanged":
        sys.stdout.write(f"UNCHANGED {repo} ({apply_result.stack.kind.value}: {pkgs})\n")
        return 0

    files = ", ".join(apply_result.updated_files)
    sys.stdout.write(
        f"APPLIED {repo} ({apply_result.stack.kind.value}: {pkgs}; "
        f"{INTENT_PACKAGE}@{INTENT_VERSION}; updated: {files})\n",
    )
    sys.stdout.write(
        "NOTE: Install devDependencies with your package manager to commit the lockfile, "
        "then run your local `intent install` binary if you want to refresh the AGENTS.md block.\n",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
