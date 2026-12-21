#!/usr/bin/env python3
"""Check that PRs touching sensitive paths include a valid blast-radius line."""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

SENSITIVE_PATH_PATTERN = (
    r"stripe|checkout|payment|billing|refund|invoice|webhook|"
    r"auth|session|login|sign-?in|sign-?up|password|magic.?link|"
    r"turnstile|entitle|delet|purge|erase|gdpr|retention|migrations?/"
)
BLAST_RADIUS_PATTERN = r"blast[- ]radius.{0,200}?level\s*[45]"
UNPROVEN_PATTERN = r"unproven"

SENSITIVE_PATH_RE = re.compile(SENSITIVE_PATH_PATTERN, re.IGNORECASE)
BLAST_RADIUS_RE = re.compile(BLAST_RADIUS_PATTERN, re.IGNORECASE | re.DOTALL)
UNPROVEN_RE = re.compile(UNPROVEN_PATTERN, re.IGNORECASE)


@dataclass(frozen=True)
class CheckResult:
    """Outcome of evaluating changed paths and PR body text."""

    passed: bool
    sensitive_files: tuple[str, ...]
    reason: str


def find_sensitive_paths(changed_files: Sequence[str]) -> tuple[str, ...]:
    """Return changed file paths that match the sensitive-path pattern."""
    return tuple(path for path in changed_files if SENSITIVE_PATH_RE.search(path))


def evaluate_blast_radius(changed_files: Sequence[str], body: str) -> CheckResult:
    """Evaluate whether a PR passes the blast-radius check."""
    sensitive = find_sensitive_paths(changed_files)
    if not sensitive:
        return CheckResult(
            passed=True,
            sensitive_files=(),
            reason="No sensitive paths changed.",
        )

    if UNPROVEN_RE.search(body):
        return CheckResult(
            passed=False,
            sensitive_files=sensitive,
            reason='PR body contains "unproven" while touching sensitive paths.',
        )

    if not BLAST_RADIUS_RE.search(body):
        return CheckResult(
            passed=False,
            sensitive_files=sensitive,
            reason="PR touches sensitive paths and lacks a blast-radius line at level 4 or 5.",
        )

    return CheckResult(
        passed=True,
        sensitive_files=sensitive,
        reason="Sensitive paths covered by a blast-radius line at level 4 or 5.",
    )


def get_changed_files(repo: Path, base: str, head: str) -> list[str]:
    """Return paths changed between the merge base of base and head and head."""
    completed = subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "core.quotePath=false",
            "diff",
            "--name-only",
            "--no-renames",
            "-z",
            f"{base}...{head}",
        ],
        capture_output=True,
        check=False,
    )
    if completed.returncode != 0:
        stderr = completed.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git diff failed (exit {completed.returncode}): {stderr}")

    raw = completed.stdout.decode("utf-8", errors="surrogateescape")
    return [path for path in raw.split("\0") if path]


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Verify that PRs touching sensitive paths include a level 4 or 5 blast-radius line.",
    )
    parser.add_argument("--repo", type=Path, default=Path(), help="Path to git repository (default: .)")
    parser.add_argument("--base", required=True, help="Base commit SHA or ref")
    parser.add_argument("--head", default="HEAD", help="Head commit SHA or ref (default: HEAD)")

    body_group = parser.add_mutually_exclusive_group()
    body_group.add_argument("--body", help="PR body text (defaults to PR_BODY env var)")
    body_group.add_argument("--body-file", type=Path, help="Path to a file containing the PR body")
    return parser.parse_args(argv)


def read_body(args: argparse.Namespace) -> str:
    """Read PR body text from CLI flag, file, or PR_BODY environment variable."""
    if args.body is not None:
        return str(args.body)
    if args.body_file is not None:
        return Path(args.body_file).read_text(encoding="utf-8")
    return os.environ.get("PR_BODY", "")


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    args = parse_args(sys.argv[1:] if argv is None else argv)
    try:
        changed_files = get_changed_files(args.repo, args.base, args.head)
    except RuntimeError as exc:
        sys.stderr.write(f"ERROR: {exc}\n")
        return 2

    body = read_body(args)
    result = evaluate_blast_radius(changed_files, body)

    if result.passed:
        sys.stdout.write(f"PASS: {result.reason}\n")
        return 0

    sys.stderr.write(f"FAIL: {result.reason}\n")
    sys.stderr.write("Sensitive files touched:\n")
    for path in result.sensitive_files:
        sys.stderr.write(f"  - {path}\n")
    sys.stderr.write(
        'Add a line matching "Blast radius: <safety fact>, level 4" (or level 5) '
        'and remove "unproven" once verified.\n',
    )
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
