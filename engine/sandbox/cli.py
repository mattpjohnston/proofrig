"""CLI entrypoint for offline OCI sandbox grading."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path
from typing import cast

from .runtime import (
    DEFAULT_IMAGE,
    DEFAULT_TIMEOUT_SEC,
    RuntimeKind,
    SandboxConfig,
    ScenarioId,
    SubmissionKind,
    grade_submission_in_sandbox,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Grade an untrusted ProofRig spec or fix inside an offline container.")
    parser.add_argument("--scenario", choices=("pr01", "pr02", "pr03"), required=True)
    parser.add_argument("--kind", choices=("spec", "fix"), required=True)
    parser.add_argument("--file", type=Path, help="Path to submission Python file; reads stdin if omitted.")
    parser.add_argument("--runtime", choices=("auto", "podman", "docker"), default="auto")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SEC)
    args = parser.parse_args(argv)

    source = args.file.read_text(encoding="utf-8") if args.file is not None else sys.stdin.read()
    config = SandboxConfig(
        runtime=cast(RuntimeKind, args.runtime),
        image=args.image,
        timeout_sec=args.timeout,
    )
    result = grade_submission_in_sandbox(
        scenario=cast(ScenarioId, args.scenario),
        submission_kind=cast(SubmissionKind, args.kind),
        submission_source=source,
        config=config,
    )
    sys.stdout.write(json.dumps(asdict(result), indent=2) + "\n")
    return 0 if result.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
