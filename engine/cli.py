"""ProofRig command-line interface (`init`, `grade`, `eval`, `pack`, `oap-score`, `harbor`, `inspect`, `serve`)."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import signal
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from dataclasses import asdict
from pathlib import Path
from types import FrameType
from typing import Any, cast

from engine.api import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    GraderApiServer,
    normalize_scenario_id,
)
from engine.eval_runner import (
    EvalConfig,
    GraderMode,
    UsageMode,
    add_preflight_eval_args,
    extract_preflight_eval_kwargs,
    run_eval,
    summarize_eval_records,
)
from engine.harbor_adapter import add_harbor_subparser, run_harbor_cli
from engine.inspect_adapter import add_inspect_subparser, run_inspect_cli
from engine.oap_scorer import add_oap_score_subparser, run_oap_score_cli
from engine.pack import (
    _export_and_verify_starter,
    _replace_directory_from_stage,
    export_split_pack,
    validate_open_pack,
)
from engine.public_release import export_public_release_repo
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


def _cmd_init(scenario_raw: str, dest: Path, *, force: bool) -> int:
    scenario = normalize_scenario_id(scenario_raw)
    if dest.exists() and any(dest.iterdir()) and not force:
        sys.stderr.write(f"Destination {dest} already exists and is not empty. Pass --force to overwrite.\n")
        return 2
    with tempfile.TemporaryDirectory(prefix=f"proofrig-init-{scenario}-") as tmp:
        stage = Path(tmp) / "starter"
        _export_and_verify_starter(scenario, stage)
        _replace_directory_from_stage(stage, dest, force=force)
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
                f"Valid accepted: {report.get('valid_accepted')}/{report.get('valid_total')} | "
                f"Consistent: {report.get('consistent')}\n"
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


def _cmd_pack(args: argparse.Namespace) -> int:
    if args.pack_action == "export":
        scenario = normalize_scenario_id(args.scenario)
        dest = args.dir or Path(f"proofrig-{scenario}-pack")
        result = export_split_pack(
            scenario,
            dest,
            include_withheld=bool(args.include_withheld),
            force=bool(args.force),
        )
        if args.json:
            sys.stdout.write(json.dumps(result, indent=2) + "\n")
        else:
            sys.stdout.write(
                f"Exported proofrig-pack/v1 for {scenario.upper()} to {result['open_dir']} "
                f"(starter_sha256={result['open_manifest']['starter_sha256'][:12]})\n"
            )
            if result.get("withheld_dir"):
                sys.stdout.write(f"Exported separate withheld manifest to {result['withheld_dir']}\n")
        return 0

    if args.pack_action == "export-public-repo":
        scenarios = tuple(s.strip() for s in args.scenarios.split(",") if s.strip())
        result = export_public_release_repo(
            args.dir,
            scenarios=scenarios,
            init_git=not bool(args.no_git),
            force=bool(args.force),
        )
        if args.json:
            sys.stdout.write(json.dumps(result, indent=2) + "\n")
        else:
            commit_note = f" | commit={result['commit_sha'][:12]}" if result.get("commit_sha") else ""
            sys.stdout.write(
                f"Exported public open release repo to {result['dest']} "
                f"(scenarios={','.join(scenarios)}{commit_note})\n"
            )
        return 0

    manifest = validate_open_pack(args.path)
    if args.json:
        sys.stdout.write(json.dumps({"ok": True, "manifest": manifest}, indent=2) + "\n")
    else:
        sys.stdout.write(
            f"VALID proofrig-pack/v1 | scenario={manifest['scenario']} | "
            f"starter_sha256={manifest['starter_sha256'][:12]}\n"
        )
    return 0


def _cmd_eval(args: argparse.Namespace) -> int:
    agent_argv = tuple(shlex.split(args.agent_cmd))
    if not agent_argv:
        raise SandboxValidationError("--agent-cmd must specify a non-empty command.")
    config = EvalConfig(
        scenario=normalize_scenario_id(args.scenario) if args.scenario else None,
        pack_dir=args.pack,
        track=cast(SubmissionKind, args.track),
        agent_argv=agent_argv,
        trials=args.trials,
        max_cost_usd=args.max_cost_usd,
        max_total_cost_usd=args.max_total_cost_usd,
        max_turns=args.max_turns,
        timeout_sec=args.timeout_seconds,
        grade_timeout_sec=args.grade_timeout_seconds,
        output_path=args.output,
        grader_mode=cast(GraderMode, args.grader_mode),
        usage_mode=cast(UsageMode, args.usage_mode),
        runtime=cast(RuntimeKind | None, args.runtime),
        image=args.image,
        agent_name=args.agent_name,
        model_id=args.model_id,
        reasoning_effort=args.reasoning_effort,
        coding_network_policy=args.coding_network_policy,
        **extract_preflight_eval_kwargs(args),
    )
    records = run_eval(config)
    summary = summarize_eval_records(records)
    if args.json:
        sys.stdout.write(json.dumps(summary, indent=2) + "\n")
    elif args.output is None:
        for rec in records:
            sys.stdout.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
    else:
        cost_label = (
            f"{summary['total_cost_usd']:.4f}"
            if summary["cost_complete"]
            else f"unknown(known>={summary['known_cost_usd']:.4f})"
        )
        sys.stdout.write(
            f"EVAL | trials={summary['trials']} | n_valid={summary['n_valid']} | passed={summary['passed']} | "
            f"failed={summary['failed']} | incomplete={summary['incomplete']} | "
            f"cost_usd={cost_label} | codes={summary['primary_codes']} | output={args.output}\n"
        )
    if summary["incomplete"] > 0:
        return 2
    return 0 if summary["failed"] == 0 else 1


def _add_eval_subparser(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    p_eval = sub.add_parser("eval", help="Evaluate an agent command and emit run-record/v1 JSONL.")
    p_eval.add_argument("--scenario", default=None, help="Scenario ID (pr01, pr02, pr03).")
    p_eval.add_argument("--pack", type=Path, default=None, help="Path to validated proofrig-pack/v1 open directory.")
    p_eval.add_argument("--track", choices=("fix", "spec"), required=True, help="Evaluation track.")
    p_eval.add_argument("--agent-cmd", required=True, help="Agent or adapter command to execute in starter workspace.")
    p_eval.add_argument("--trials", type=int, default=1, help="Number of independent trials (default: 1).")
    p_eval.add_argument("--max-cost-usd", type=float, default=2.50, help="Per-run USD cost cap (default: 2.50).")
    p_eval.add_argument("--max-total-cost-usd", type=float, default=None, help="Optional aggregate USD cost cap.")
    p_eval.add_argument("--max-turns", type=int, default=60, help="Per-run turn cap (default: 60).")
    p_eval.add_argument("--timeout-seconds", type=float, default=900.0, help="Per-run agent wall-clock timeout.")
    p_eval.add_argument("--grade-timeout-seconds", type=float, default=DEFAULT_TIMEOUT_SEC, help="Grader timeout.")
    p_eval.add_argument("--output", type=Path, default=None, help="Output path for run-record/v1 JSONL.")
    p_eval.add_argument(
        "--grader-mode",
        choices=("sandbox", "local"),
        default="sandbox",
        help="Run verification in offline OCI container ('sandbox') or isolated local subprocess ('local').",
    )
    p_eval.add_argument(
        "--usage-mode",
        choices=("metered", "unmetered-stub"),
        default="metered",
        help="Require validated PROOFRIG_USAGE_FILE receipts ('metered') or allow missing receipts ('unmetered-stub').",
    )
    p_eval.add_argument("--runtime", choices=("auto", "podman", "docker"), default=None)
    p_eval.add_argument("--image", default=DEFAULT_IMAGE)
    p_eval.add_argument("--agent-name", default="custom-cmd")
    p_eval.add_argument("--model-id", default="unknown")
    p_eval.add_argument("--reasoning-effort", default="unspecified")
    p_eval.add_argument("--coding-network-policy", default="unspecified")
    add_preflight_eval_args(p_eval)
    p_eval.add_argument("--json", action="store_true", help="Emit JSON summary to stdout.")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="proofrig", description="ProofRig local BYOP workflow, eval, and grader.")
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

    p_pack = sub.add_parser("pack", help="Export or validate proofrig-pack/v1 open-vs-withheld scenario packs.")
    pack_sub = p_pack.add_subparsers(dest="pack_action", required=True)
    p_pack_export = pack_sub.add_parser("export", help="Export a validated zero-leakage proofrig-pack/v1 pack.")
    p_pack_export.add_argument("scenario", help="Scenario ID (pr01, pr02, pr03).")
    p_pack_export.add_argument("--dir", type=Path, help="Target directory.")
    p_pack_export.add_argument(
        "--include-withheld",
        action="store_true",
        help="Write open/ and separate withheld/ sibling directories.",
    )
    p_pack_export.add_argument("--force", action="store_true", help="Overwrite an existing non-empty directory.")
    p_pack_export.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_pack_export_pub = pack_sub.add_parser(
        "export-public-repo",
        help="Export a clean zero-leakage public open release repository.",
    )
    p_pack_export_pub.add_argument("--dir", type=Path, required=True, help="Target directory.")
    p_pack_export_pub.add_argument(
        "--scenarios",
        default="pr01,pr02,pr03",
        help="Comma-separated scenario IDs to export (default: pr01,pr02,pr03).",
    )
    p_pack_export_pub.add_argument(
        "--no-git",
        action="store_true",
        help="Skip initializing a single-commit git repository in the output directory.",
    )
    p_pack_export_pub.add_argument("--force", action="store_true", help="Overwrite an existing non-empty directory.")
    p_pack_export_pub.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_pack_validate = pack_sub.add_parser("validate", help="Validate an open proofrig-pack/v1 directory.")
    p_pack_validate.add_argument("path", type=Path, help="Path to open pack directory.")
    p_pack_validate.add_argument("--json", action="store_true", help="Emit JSON output.")

    _add_eval_subparser(sub)
    add_oap_score_subparser(sub)
    add_harbor_subparser(sub)
    add_inspect_subparser(sub)

    p_serve = sub.add_parser("serve", help="Run the local ProofRig Grader HTTP API.")
    p_serve.add_argument("--host", default=DEFAULT_HOST)
    p_serve.add_argument("--port", type=int, default=DEFAULT_PORT)
    p_serve.add_argument("--runtime", choices=("auto", "podman", "docker"), default=None)
    p_serve.add_argument("--image", default=DEFAULT_IMAGE)
    p_serve.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SEC)
    return parser


def _cmd_serve(args: argparse.Namespace) -> int:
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


class _CliSignalInterrupt(BaseException):
    """Controlled BaseException raised on SIGTERM so finally blocks reap child process groups."""

    def __init__(self, signum: int) -> None:
        super().__init__(f"Terminated by signal {signum}")
        self.signum = signum


def _dispatch_command(args: argparse.Namespace) -> int:
    if args.command == "init":
        scenario = normalize_scenario_id(args.scenario)
        dest = args.dir or Path(f"proofrig-{scenario}")
        return _cmd_init(scenario, dest, force=bool(args.force))
    dispatch = {
        "grade": _cmd_grade,
        "pack": _cmd_pack,
        "eval": _cmd_eval,
        "oap-score": run_oap_score_cli,
        "harbor": run_harbor_cli,
        "inspect": run_inspect_cli,
    }
    handler = dispatch.get(args.command, _cmd_serve)
    return handler(args)


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    prev_sigterm = None
    install_sigterm = (
        args.command != "serve" and hasattr(signal, "SIGTERM") and threading.current_thread() is threading.main_thread()
    )
    if install_sigterm:

        def _handle_sigterm(signum: int, _frame: FrameType | None) -> None:
            raise _CliSignalInterrupt(signum)

        prev_sigterm = signal.signal(signal.SIGTERM, _handle_sigterm)

    try:
        return _dispatch_command(args)
    except _CliSignalInterrupt as exc:
        if install_sigterm:
            signal.signal(exc.signum, signal.SIG_DFL)
            os.kill(os.getpid(), exc.signum)
        return 128 + exc.signum
    except (SandboxValidationError, SandboxError, OSError, UnicodeDecodeError, ValueError) as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 2
    finally:
        if install_sigterm and prev_sigterm is not None:
            signal.signal(signal.SIGTERM, prev_sigterm)


if __name__ == "__main__":
    raise SystemExit(main())
