"""OCI-neutral offline container sandbox runner for ProofRig mutation grading."""

from __future__ import annotations

from .runtime import (
    DEFAULT_IMAGE,
    SANDBOX_RUN_LABEL_KEY,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    SandboxStarterTestResult,
    SandboxValidationError,
    cleanup_labeled_containers,
    detect_runtime,
    grade_submission_in_sandbox,
    inspect_image_digest,
    resolve_image_digest,
    run_starter_tests_in_sandbox,
)

__all__ = [
    "DEFAULT_IMAGE",
    "SANDBOX_RUN_LABEL_KEY",
    "RuntimeKind",
    "SandboxConfig",
    "SandboxError",
    "SandboxGradeResult",
    "SandboxStarterTestResult",
    "SandboxValidationError",
    "cleanup_labeled_containers",
    "detect_runtime",
    "grade_submission_in_sandbox",
    "inspect_image_digest",
    "resolve_image_digest",
    "run_starter_tests_in_sandbox",
]
