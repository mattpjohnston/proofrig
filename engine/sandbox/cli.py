"""CLI entrypoint for offline OCI sandbox grading."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path
from typing import NoReturn, cast

from .runtime import (
    DEFAULT_IMAGE,
    DEFAULT_TIMEOUT_SEC,
    IsolatedScenarioId,
    IsolationMode,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxValidationError,
    SubmissionKind,
    available_isolated_scenarios,
    grade_submission_in_sandbox,
)


class _JsonArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise SandboxValidationError(message)


def main(argv: list[str] | None = None) -> int:
    installed = available_isolated_scenarios()
    parser = _JsonArgumentParser(
        description="Grade an untrusted ProofRig spec or fix inside an offline container.",
        exit_on_error=False,
    )
    parser.add_argument(
        "--scenario",
        choices=installed,
        required=True,
        help=f"Scenario ID ({', '.join(installed)}).",
    )
    parser.add_argument("--kind", choices=("spec", "fix"), required=True, help="Submission track ('spec' or 'fix').")
    parser.add_argument("--file", type=Path, help="Path to submission Python file; reads stdin if omitted.")
    parser.add_argument(
        "--runtime",
        choices=("auto", "podman", "docker"),
        default=None,
        help="OCI container runtime binary to use ('auto', 'podman', or 'docker').",
    )
    parser.add_argument(
        "--image",
        default=None,
        help=f"Preloaded OCI image reference (overrides PROOFRIG_SANDBOX_IMAGE; default: {DEFAULT_IMAGE}).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SEC,
        help=f"Container execution timeout in seconds (default: {DEFAULT_TIMEOUT_SEC:g}).",
    )
    parser.add_argument(
        "--isolation-mode",
        choices=("out-of-container", "in-container"),
        default="out-of-container",
        help=(
            "Grading isolation boundary ('out-of-container' default host-owned verifier, "
            "or 'in-container' local-debug fallback)."
        ),
    )

    try:
        args = parser.parse_args(argv)
        if args.file is not None:
            source = args.file.read_bytes().decode("utf-8")
        else:
            source = sys.stdin.buffer.read().decode("utf-8")
        config = SandboxConfig(
            runtime=cast(RuntimeKind | None, args.runtime),
            image=args.image if args.image is not None else DEFAULT_IMAGE,
            timeout_sec=args.timeout,
            allow_env_image_override=args.image is None,
        )
        result = grade_submission_in_sandbox(
            scenario=cast(IsolatedScenarioId, args.scenario),
            submission_kind=cast(SubmissionKind, args.kind),
            submission_source=source,
            config=config,
            isolation_mode=cast(IsolationMode, args.isolation_mode),
        )
    except (
        SandboxValidationError,
        SandboxError,
        OSError,
        UnicodeDecodeError,
        UnicodeEncodeError,
        argparse.ArgumentError,
    ) as exc:
        sys.stdout.write(json.dumps({"ok": False, "passed": False, "error": str(exc)}, indent=2) + "\n")
        return 2

    sys.stdout.write(json.dumps(asdict(result), indent=2) + "\n")
    if not result.ok:
        return 2
    return 0 if result.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
