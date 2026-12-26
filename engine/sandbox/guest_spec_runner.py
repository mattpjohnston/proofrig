"""Standalone stdlib-only Track B guest runner executed inside a zero-grader OCI container.

Reads label-free ObservableTelemetry records from stdin, invokes the untrusted
submission's `check`/`spec`/`check_telemetry` callable on each record wrapped in
a fresh `types.SimpleNamespace` without short-circuiting, enforces strict `bool`
verdicts, routes guest stdout to stderr, and emits ONLY the ordered JSON list of
booleans on the reserved verdict file descriptor.
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
import traceback
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

SPEC_GUEST_PROTOCOL = "proofrig-isolated-spec/v1"
SPEC_ERROR_PREFIX = "PROOFRIG_SPEC_ERROR:"


def _load_spec_module(path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location("proofrig_learner_spec", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load spec module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules["proofrig_learner_spec"] = module
    spec.loader.exec_module(module)
    return module


def _extract_spec_fn(module: ModuleType) -> Callable[[Any], Any]:
    for attr in ("check", "spec", "check_telemetry"):
        fn = getattr(module, attr, None)
        if callable(fn):
            return fn
    raise ValueError("Spec submission must define a callable `check(telemetry) -> bool` (or `spec(telemetry)`).")


def _parse_request_payload(raw_input: str) -> list[dict[str, Any]]:
    payload = json.loads(raw_input)
    if not isinstance(payload, dict):
        raise ValueError("Guest spec payload must be a JSON object.")
    if payload.get("protocol") != SPEC_GUEST_PROTOCOL:
        raise ValueError(f"Unsupported guest spec protocol: {payload.get('protocol')!r}")
    records = payload.get("records")
    if not isinstance(records, list) or not records:
        raise ValueError("Guest spec payload must contain a non-empty 'records' list.")
    validated: list[dict[str, Any]] = []
    for idx, item in enumerate(records):
        if not isinstance(item, dict):
            raise ValueError(f"Telemetry record at index {idx} must be a JSON object.")
        clean_item: dict[str, Any] = {}
        for key, value in item.items():
            if not isinstance(key, str) or not key.isidentifier():
                raise ValueError(f"Invalid telemetry field name at index {idx}: {key!r}")
            clean_item[key] = value
        validated.append(clean_item)
    return validated


def _evaluate_records(spec_fn: Callable[[Any], Any], records: list[dict[str, Any]]) -> list[bool]:
    verdicts: list[bool] = []
    for rec in records:
        # Allocate a fresh SimpleNamespace per call so mutations cannot leak across duplicate replays.
        telemetry_obj = SimpleNamespace(**rec)
        raw = spec_fn(telemetry_obj)
        if not isinstance(raw, bool):
            raise TypeError(f"Spec must return bool, got {type(raw).__name__}")
        verdicts.append(raw)
    return verdicts


def main(argv: list[str] | None = None) -> int:
    args = sys.argv if argv is None else argv
    if len(args) != 2:
        sys.stderr.write("Usage: python3 /work/guest_spec_runner.py <spec.py>\n")
        return 2

    # Reserve fd 1 exclusively for the ordered JSON boolean list so untrusted print()
    # and C-level stdout writes are routed to stderr and cannot forge the verdict channel.
    verdict_fd = os.dup(1)
    os.dup2(2, 1)
    sys.stdout = sys.stderr

    try:
        raw_input = sys.stdin.read()
        with Path(os.devnull).open("rb") as devnull:
            os.dup2(devnull.fileno(), 0)

        records = _parse_request_payload(raw_input)
        submission_path = Path(args[1])
        module = _load_spec_module(submission_path)
        spec_fn = _extract_spec_fn(module)
        verdicts = _evaluate_records(spec_fn, records)
    except Exception as exc:
        sys.stderr.write(traceback.format_exc(limit=6) + "\n")
        sys.stderr.write(f"{SPEC_ERROR_PREFIX} {type(exc).__name__}: {exc}\n")
        sys.stderr.flush()
        os.close(verdict_fd)
        return 1

    with os.fdopen(verdict_fd, "w", encoding="utf-8") as verdict_out:
        verdict_out.write(json.dumps(verdicts, separators=(",", ":")) + "\n")
        verdict_out.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
