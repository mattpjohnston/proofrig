"""ProofRig BYOP command-line interface (`init`, `grade`, `serve`)."""

from __future__ import annotations

import argparse
import importlib
import json
import sys
import urllib.error
import urllib.request
from dataclasses import asdict
from pathlib import Path
from typing import Any, cast

from engine.api import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    GraderApiServer,
    normalize_scenario_id,
)
from engine.sandbox.runtime import (
    DEFAULT_IMAGE,
    DEFAULT_TIMEOUT_SEC,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxValidationError,
    ScenarioId,
    SubmissionKind,
    grade_submission_in_sandbox,
)

_STARTER_MODULES: dict[ScenarioId, str] = {
    "pr01": "engine.pr01_checkout.starter",
    "pr02": "engine.pr02_llm_batcher.starter",
    "pr03": "engine.pr03_checkpoint_fanout.starter",
}


def _cmd_init(scenario_raw: str, dest: Path, *, force: bool) -> int:
    scenario = normalize_scenario_id(scenario_raw)
    if dest.exists() and any(dest.iterdir()) and not force:
        sys.stderr.write(f"Destination {dest} already exists and is not empty. Pass --force to overwrite.\n")
        return 2
    starter_mod = importlib.import_module(_STARTER_MODULES[scenario])
    starter_mod.export_starter_repo(dest)
    sys.stdout.write(f"Exported runnable {scenario.upper()} starter repository to {dest}\n")
    sys.stdout.write(f"Next: cd {dest} && python3 -m unittest discover -s tests -v\n")
    return 0


def _submit_over_http(
    server_url: str,
    *,
    scenario: ScenarioId,
    kind: SubmissionKind,
    source: str,
    label: str,
    timeout_sec: float,
) -> dict[str, Any]:
    url = server_url.rstrip("/") + "/api/grade"
    payload = json.dumps(
        {"scenario": scenario, "kind": kind, "source": source, "label": label},
        ensure_ascii=False,
    ).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec + 15.0) as resp:
            return cast(dict[str, Any], json.loads(resp.read().decode("utf-8")))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(body)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass
        return {"ok": False, "passed": False, "error": f"HTTP {exc.code}: {body}"}
    except urllib.error.URLError as exc:
        return {"ok": False, "passed": False, "error": f"Could not reach grader server at {url}: {exc.reason}"}


def _print_human_report(payload: dict[str, Any]) -> None:
    passed = bool(payload.get("passed"))
    ok = bool(payload.get("ok"))
    verdict = "PASS" if passed else ("FAIL" if ok else "ERROR")
    runtime = payload.get("runtime", "unknown")
    wall = payload.get("wall_time_ms", 0.0)
    scenario = str(payload.get("scenario", "")).upper()
    kind = payload.get("submission_kind", "")
    sys.stdout.write(f"{verdict} | {scenario} ({kind}) | runtime={runtime} | wall={wall} ms\n")

    if payload.get("error"):
        sys.stdout.write(f"Error: {payload['error']}\n")

    report = payload.get("report")
    if isinstance(report, dict):
        if report.get("kind") == "spec":
            sys.stdout.write(
                f"  Defects caught: {report.get('defects_caught')}/{report.get('defects_total')} | "
                f"Valid accepted: {report.get('valid_accepted')}/{report.get('valid_total')}\n"
            )
            if report.get("false_approvals"):
                sys.stdout.write(f"  False approvals: {', '.join(report['false_approvals'])}\n")
            if report.get("false_rejections"):
                sys.stdout.write(f"  False rejections: {', '.join(report['false_rejections'])}\n")
        elif report.get("kind") == "fix":
            for sched in report.get("schedules", []):
                status = "PASS" if sched.get("passed") else "FAIL"
                sys.stdout.write(f"  [{status}] {sched.get('schedule')}\n")


def _cmd_grade(args: argparse.Namespace) -> int:
    scenario = normalize_scenario_id(args.scenario)
    source = (
        args.file.read_bytes().decode("utf-8") if args.file is not None else sys.stdin.buffer.read().decode("utf-8")
    )
    label = args.file.name if args.file is not None else "stdin"

    if args.server:
        payload = _submit_over_http(
            args.server,
            scenario=scenario,
            kind=cast(SubmissionKind, args.kind),
            source=source,
            label=label,
            timeout_sec=args.timeout,
        )
    else:
        config = SandboxConfig(
            runtime=cast(RuntimeKind | None, args.runtime),
            image=args.image,
            timeout_sec=args.timeout,
        )
        result = grade_submission_in_sandbox(
            scenario=scenario,
            submission_kind=cast(SubmissionKind, args.kind),
            submission_source=source,
            config=config,
        )
        payload = asdict(result)

    if args.json:
        sys.stdout.write(json.dumps(payload, indent=2) + "\n")
    else:
        _print_human_report(payload)

    if not payload.get("ok"):
        return 2
    return 0 if payload.get("passed") else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="proofrig", description="ProofRig local BYOP workflow and offline grader.")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Export a clean runnable starter repository.")
    p_init.add_argument("scenario", help="Scenario ID (pr01, pr02, pr03).")
    p_init.add_argument("--dir", type=Path, help="Target directory (default: ./proofrig-<scenario>).")
    p_init.add_argument("--force", action="store_true", help="Overwrite an existing non-empty directory.")

    p_grade = sub.add_parser("grade", help="Grade a spec.py or fix file inside an offline OCI container.")
    p_grade.add_argument("--scenario", required=True, help="Scenario ID (pr01, pr02, pr03).")
    p_grade.add_argument("--kind", choices=("spec", "fix"), required=True)
    p_grade.add_argument("--file", type=Path, help="Path to Python submission file (reads stdin if omitted).")
    p_grade.add_argument("--server", help="Submit to a running ProofRig Grader API URL instead of local runner.")
    p_grade.add_argument("--runtime", choices=("auto", "podman", "docker"), default=None)
    p_grade.add_argument("--image", default=DEFAULT_IMAGE)
    p_grade.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SEC)
    p_grade.add_argument("--json", action="store_true", help="Emit raw JSON verdict.")

    p_serve = sub.add_parser("serve", help="Run the local ProofRig Grader HTTP API.")
    p_serve.add_argument("--host", default=DEFAULT_HOST)
    p_serve.add_argument("--port", type=int, default=DEFAULT_PORT)
    p_serve.add_argument("--runtime", choices=("auto", "podman", "docker"), default=None)
    p_serve.add_argument("--image", default=DEFAULT_IMAGE)
    p_serve.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SEC)

    args = parser.parse_args(argv)
    try:
        if args.command == "init":
            scenario = normalize_scenario_id(args.scenario)
            dest = args.dir or Path(f"proofrig-{scenario}")
            return _cmd_init(scenario, dest, force=bool(args.force))
        if args.command == "grade":
            return _cmd_grade(args)
        config = SandboxConfig(
            runtime=cast(RuntimeKind | None, args.runtime),
            image=args.image,
            timeout_sec=args.timeout,
        )
        server = GraderApiServer(host=args.host, port=args.port, sandbox_config=config)

        def _announce_ready() -> None:
            sys.stdout.write(f"ProofRig grader API listening on {server.base_url} (Ctrl-C to stop)\n")
            sys.stdout.flush()

        try:
            server.serve_forever(on_ready=_announce_ready)
        except KeyboardInterrupt:
            pass
        finally:
            server.close()
        return 0
    except (SandboxValidationError, SandboxError, OSError, UnicodeDecodeError) as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
