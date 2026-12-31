"""ProofRig CLI for grading, eval, packs, suite, audit-grader, adapters, and local API serving."""

from __future__ import annotations

import argparse
import http.client
import importlib.metadata
import json
import os
import shlex
import signal
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import asdict
from pathlib import Path
from types import FrameType
from typing import Any, TextIO, cast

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
from engine.grader_audit import audit_scenarios, build_undetermined_audit_receipt, resolve_audit_scenarios
from engine.harbor_adapter import add_harbor_subparser, run_harbor_cli
from engine.inspect_adapter import add_inspect_subparser, run_inspect_cli
from engine.oap_scorer import add_oap_score_subparser, run_oap_score_cli
from engine.pack import (
    _export_and_verify_starter,
    _replace_directory_from_stage,
    export_split_pack,
    get_private_pack_provider,
    validate_open_pack,
)
from engine.public_release import export_public_release_repo
from engine.sandbox.multilingual import (
    CacheMount,
    CanaryCrashCheckResult,
    CanaryCrashMode,
    EcosystemKind,
    MultilingualSuiteConfig,
    MultilingualSuiteResult,
    ParserKind,
    canary_result_to_receipt,
    run_canary_crash_check,
    run_suite_in_offline_oci,
    suite_result_to_receipt,
)
from engine.sandbox.runtime import (
    DEFAULT_CLEANUP_TIMEOUT_SEC,
    DEFAULT_IMAGE,
    DEFAULT_TIMEOUT_SEC,
    EXIT_FAIL,
    EXIT_PASS,
    EXIT_UNDETERMINED,
    EXIT_USAGE_ERROR,
    IsolatedScenarioId,
    IsolationMode,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxValidationError,
    SubmissionKind,
    grade_submission_in_sandbox,
    is_sandbox_runner_fault,
    validate_receipt_output_path,
    validate_seed_salt,
    write_json_receipt_atomic,
)

_HUMAN_STDERR_TAIL_MAX_CHARS = 800
_HUMAN_STDERR_TAIL_MAX_LINES = 15
_SERVER_HTTP_GRACE_SEC = 15.0


def _proofrig_version() -> str:
    try:
        return importlib.metadata.version("proofrig")
    except importlib.metadata.PackageNotFoundError:
        return "0.1.0"


class _StoreExplicitAction(argparse.Action):
    """Store an option value while recording that the user supplied the flag explicitly."""

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: Any,
        option_string: str | None = None,
    ) -> None:
        _ = (parser, option_string)
        setattr(namespace, self.dest, values)
        setattr(namespace, f"_{self.dest}_explicit", True)


def _cmd_init(scenario_raw: str, dest: Path, *, force: bool) -> int:
    scenario = normalize_scenario_id(scenario_raw, allow_private=True)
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


def _http_error_payload(
    fallback_meta: dict[str, Any],
    url: str,
    exc: urllib.error.HTTPError,
) -> dict[str, Any]:
    try:
        body = exc.read().decode("utf-8", errors="replace")
    except (http.client.HTTPException, OSError) as read_exc:
        return {
            **fallback_meta,
            "runner_fault": True,
            "error": f"Grader server at {url} failed while sending HTTP {exc.code} response body: {read_exc}",
        }
    runner_fault = exc.code >= 500
    try:
        err_parsed = json.loads(body)
        if isinstance(err_parsed, dict):
            return {**fallback_meta, "runner_fault": runner_fault, **err_parsed}
    except json.JSONDecodeError:
        pass
    return {**fallback_meta, "runner_fault": runner_fault, "error": f"HTTP {exc.code}: {body}"}


def _submit_over_http(
    server_url: str,
    *,
    scenario: IsolatedScenarioId,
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
    fallback_meta: dict[str, Any] = {
        "ok": False,
        "passed": False,
        "scenario": scenario,
        "submission_kind": kind,
        "runtime": "server",
        "wall_time_ms": 0.0,
    }
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec + _SERVER_HTTP_GRACE_SEC) as resp:
            raw_body = resp.read()
        parsed = json.loads(raw_body.decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return _http_error_payload(fallback_meta, url, exc)
    except urllib.error.URLError as exc:
        return {
            **fallback_meta,
            "runner_fault": True,
            "error": (
                f"Could not reach grader server at {url} ({exc.reason}). "
                "Start the local server with `uv run python -m engine.cli serve`."
            ),
        }
    except (http.client.HTTPException, OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return {
            **fallback_meta,
            "runner_fault": True,
            "error": f"Grader server at {url} returned an invalid or truncated response: {exc}",
        }
    if not isinstance(parsed, dict):
        return {
            **fallback_meta,
            "runner_fault": True,
            "error": f"Grader server at {url} returned non-object JSON payload ({type(parsed).__name__}).",
        }
    return cast(dict[str, Any], parsed)


def _format_schedule_telemetry(scenario: str, telemetry: dict[str, Any]) -> str:
    if scenario == "pr01":
        p99 = telemetry.get("p99_ms")
        p99_part = f"p99={p99}ms" if p99 is not None else "p99=n/a"
        return (
            f"{p99_part}, elapsed={telemetry.get('elapsed_ms')}ms, "
            f"pool_timeouts={telemetry.get('pool_timeouts')}, http_5xx={telemetry.get('http_5xx')}, "
            f"charges={telemetry.get('stripe_charge_count')}, dups={telemetry.get('duplicate_charges')}, "
            f"orphans={telemetry.get('orphaned_paid_charges')}, "
            f"matched={telemetry.get('verified_paid_matches')}/{telemetry.get('total_orders')}"
        )
    if scenario == "pr02":
        return (
            f"short_ttft_p99={telemetry.get('short_prompt_ttft_p99_ms')}ms, "
            f"tpot_p99={telemetry.get('tpot_p99_ms')}ms, "
            f"throughput={telemetry.get('throughput_tok_s')} tok/s, "
            f"oom={telemetry.get('kv_oom_errors')}, "
            f"peak_kv={telemetry.get('peak_kv_blocks_used')}/{telemetry.get('kv_blocks_capacity')}, "
            f"leaked_kv={telemetry.get('leaked_kv_blocks_after_drain')}, "
            f"corrupted={telemetry.get('corrupted_or_truncated_outputs')}, "
            f"completed={telemetry.get('completed_requests')}/{telemetry.get('non_cancelled_requests')}, "
            f"deadlocked={telemetry.get('deadlocked_requests')}"
        )
    if scenario == "pr03":
        return (
            f"elapsed={telemetry.get('fanout_elapsed_ms')}ms, "
            f"origin_amp={telemetry.get('origin_egress_amplification')}x, "
            f"peak_mem={telemetry.get('peak_node_mem_bytes')}/{telemetry.get('max_mem_bytes')} B, "
            f"peak_fds={telemetry.get('peak_open_fds')}/{telemetry.get('max_open_fds')}, "
            f"leaked_fds={telemetry.get('leaked_fds')}, "
            f"corrupted={telemetry.get('corrupted_nodes')}, "
            f"verified={telemetry.get('verified_sha256_nodes')}/{telemetry.get('healthy_nodes_expected')}, "
            f"completed={telemetry.get('healthy_nodes_completed')}/{telemetry.get('healthy_nodes_expected')}, "
            f"deadlocked={telemetry.get('deadlocked_nodes')}"
        )
    provider = get_private_pack_provider(scenario)
    if provider is not None:
        return provider.format_schedule_telemetry(telemetry)
    pairs = [f"{key}={val}" for key, val in telemetry.items() if key not in {"schedule_name", "is_crash_restart"}]
    return ", ".join(pairs)


def _clip_stderr_tail(stderr_tail: str, *, already_truncated: bool) -> tuple[str, bool]:
    clipped = stderr_tail.strip()
    truncated = already_truncated
    if len(clipped) > _HUMAN_STDERR_TAIL_MAX_CHARS:
        clipped = clipped[-_HUMAN_STDERR_TAIL_MAX_CHARS:]
        truncated = True
    lines = clipped.splitlines()
    if len(lines) > _HUMAN_STDERR_TAIL_MAX_LINES:
        lines = lines[-_HUMAN_STDERR_TAIL_MAX_LINES:]
        truncated = True
    return "\n".join(lines), truncated


def _print_spec_report(report: dict[str, Any], out: TextIO) -> None:
    out.write(
        f"  Defects caught: {report.get('defects_caught')}/{report.get('defects_total')} | "
        f"Valid accepted: {report.get('valid_accepted')}/{report.get('valid_total')} | "
        f"Consistent: {report.get('consistent')}\n"
    )
    if report.get("consistent") is False:
        out.write("  Consistency: Verdicts differed across duplicate replays of identical telemetry.\n")
    if report.get("false_approvals"):
        out.write(f"  False approvals: {', '.join(report['false_approvals'])}\n")
    if report.get("false_rejections"):
        out.write(f"  False rejections: {', '.join(report['false_rejections'])}\n")


def _print_fix_report(scenario: str, report: dict[str, Any], out: TextIO) -> None:
    impl_name = report.get("implementation")
    if isinstance(impl_name, str) and impl_name:
        out.write(f"  Implementation: {impl_name}\n")
    for sched in report.get("schedules", []):
        if not isinstance(sched, dict):
            continue
        sched_passed = bool(sched.get("passed"))
        status = "PASS" if sched_passed else "FAIL"
        out.write(f"  [{status}] {sched.get('schedule')}\n")
        if sched_passed:
            continue
        invariants = sched.get("invariants")
        if isinstance(invariants, dict):
            failed_invs = [str(name) for name, ok_val in invariants.items() if not ok_val]
            if failed_invs:
                out.write(f"    Failed invariants: {', '.join(failed_invs)}\n")
        telemetry = sched.get("telemetry")
        if isinstance(telemetry, dict):
            summary = _format_schedule_telemetry(scenario, telemetry)
            if summary:
                out.write(f"    Telemetry: {summary}\n")


def _print_human_report(payload: dict[str, Any], *, stream: TextIO | None = None) -> None:
    passed = bool(payload.get("passed"))
    ok = bool(payload.get("ok"))
    out = stream if stream is not None else (sys.stdout if ok else sys.stderr)
    verdict = (
        "PASS" if passed else ("FAIL" if ok else ("UNDETERMINED" if is_sandbox_runner_fault(payload) else "ERROR"))
    )
    runtime = payload.get("runtime", "unknown")
    wall = payload.get("wall_time_ms", 0.0)
    raw_scenario = str(payload.get("scenario", "")).strip()
    scenario_upper = raw_scenario.upper()
    kind = payload.get("submission_kind", "")
    out.write(f"{verdict} | {scenario_upper} ({kind}) | runtime={runtime} | wall={wall} ms\n")

    id_parts: list[str] = []
    submission_id = payload.get("submission_id")
    if isinstance(submission_id, str) and submission_id:
        id_parts.append(f"submission_id={submission_id}")
    container_name = payload.get("container_name")
    if isinstance(container_name, str) and container_name:
        id_parts.append(f"container={container_name}")
    if id_parts:
        out.write(f"  {' | '.join(id_parts)}\n")

    if payload.get("error"):
        out.write(f"Error: {payload['error']}\n")

    report = payload.get("report")
    if isinstance(report, dict):
        if report.get("kind") == "spec":
            _print_spec_report(report, out)
        elif report.get("kind") == "fix":
            report_scenario = str(report.get("scenario") or raw_scenario).lower()
            _print_fix_report(report_scenario, report, out)

    raw_stderr_tail = payload.get("stderr_tail")
    if not passed and isinstance(raw_stderr_tail, str) and raw_stderr_tail.strip():
        clipped, was_truncated = _clip_stderr_tail(
            raw_stderr_tail,
            already_truncated=bool(payload.get("stderr_truncated")),
        )
        suffix = " (truncated)" if was_truncated else ""
        out.write(f"Stderr tail{suffix}:\n")
        for line in clipped.splitlines():
            out.write(f"  {line}\n")


def _validate_server_url(raw_url: str) -> str:
    url = raw_url.strip()
    if not url:
        raise SandboxValidationError("--server must be a non-empty URL.")
    if any(ch.isspace() or ord(ch) < 0x20 for ch in url):
        raise SandboxValidationError("--server must be a valid http or https URL.")
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise SandboxValidationError(f"--server must be an http or https URL with a host, got {raw_url!r}.")
    try:
        _ = parsed.port
    except ValueError as exc:
        raise SandboxValidationError(f"--server URL has an invalid port: {raw_url!r}.") from exc
    return url


def _cmd_grade(args: argparse.Namespace) -> int:
    scenario = normalize_scenario_id(args.scenario, allow_private=True)
    isolation_mode = cast(IsolationMode, getattr(args, "isolation_mode", "out-of-container"))
    if args.server is not None and getattr(args, "_isolation_mode_explicit", False):
        raise SandboxValidationError(
            "--isolation-mode cannot be combined with --server. Remove --server to run local isolated grading."
        )
    if args.server is not None and args.seed_salt is not None:
        raise SandboxValidationError(
            "--seed-salt cannot be combined with --server. Remove --server to run local rotated grading."
        )
    validated_server = _validate_server_url(args.server) if args.server is not None else None
    validated_seed_salt = validate_seed_salt(args.seed_salt)
    source = (
        args.file.read_bytes().decode("utf-8") if args.file is not None else sys.stdin.buffer.read().decode("utf-8")
    )
    label = args.file.name if args.file is not None else "stdin"

    if validated_server is not None:
        payload = _submit_over_http(
            validated_server,
            scenario=scenario,
            kind=cast(SubmissionKind, args.kind),
            source=source,
            label=label,
            timeout_sec=args.timeout,
        )
    else:
        config = SandboxConfig(
            runtime=cast(RuntimeKind | None, args.runtime),
            image=args.image if args.image is not None else DEFAULT_IMAGE,
            timeout_sec=args.timeout,
            allow_env_image_override=args.image is None,
            seed_salt=validated_seed_salt,
        )
        result = grade_submission_in_sandbox(
            scenario=scenario,
            submission_kind=cast(SubmissionKind, args.kind),
            submission_source=source,
            config=config,
            isolation_mode=isolation_mode,
        )
        payload = asdict(result)

    if args.json:
        sys.stdout.write(json.dumps(payload, indent=2) + "\n")
    else:
        _print_human_report(payload)

    if not payload.get("ok"):
        return EXIT_UNDETERMINED if is_sandbox_runner_fault(payload) else EXIT_USAGE_ERROR
    return EXIT_PASS if payload.get("passed") else EXIT_FAIL


def _cmd_pack(args: argparse.Namespace) -> int:
    if args.pack_action == "export":
        scenario = normalize_scenario_id(args.scenario, allow_private=True)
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

    manifest = validate_open_pack(args.path, allow_private=True)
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
        scenario=normalize_scenario_id(args.scenario, allow_private=True) if args.scenario else None,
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
        image=args.image if args.image is not None else DEFAULT_IMAGE,
        allow_env_image_override=args.image is None,
        agent_name=args.agent_name,
        model_id=args.model_id,
        reasoning_effort=args.reasoning_effort,
        coding_network_policy=args.coding_network_policy,
        seed_salt=args.seed_salt,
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
    if summary["primary_codes"].get("H3", 0) > 0:
        return EXIT_UNDETERMINED
    if summary["incomplete"] > 0:
        return EXIT_USAGE_ERROR
    return EXIT_PASS if summary["failed"] == 0 else EXIT_FAIL


def _parse_suite_env_entries(raw_entries: list[str]) -> dict[str, str]:
    env_map: dict[str, str] = {}
    for entry in raw_entries:
        if "=" not in entry:
            raise SandboxValidationError(f"Invalid --env value (expected KEY=VALUE): {entry!r}")
        key, value = entry.split("=", 1)
        if not key:
            raise SandboxValidationError(f"Invalid --env key (expected KEY=VALUE): {entry!r}")
        env_map[key] = value
    return env_map


def _parse_suite_cache_mounts(raw_entries: list[str]) -> tuple[CacheMount, ...]:
    mounts: list[CacheMount] = []
    for entry in raw_entries:
        parts = entry.split(":")
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise SandboxValidationError(f"Invalid --cache-mount value (expected HOST:CONTAINER): {entry!r}")
        mounts.append(CacheMount(host_path=Path(parts[0]), container_path=parts[1]))
    return tuple(mounts)


def _transport_fault_suite_result(
    *,
    ecosystem: EcosystemKind,
    runtime: str | None,
    image: str,
    error: str,
) -> MultilingualSuiteResult:
    return MultilingualSuiteResult(
        ecosystem=ecosystem,
        runtime=runtime or "auto",
        image=image,
        oci_image_digest=None,
        container_name="",
        ok=False,
        passed=False,
        exit_code=-1,
        timed_out=False,
        wall_time_ms=0.0,
        stdout_tail="",
        stderr_tail="",
        error=error,
        verdict="UNDETERMINED",
        cli_exit_code=EXIT_UNDETERMINED,
        runner_fault_kind="transport_fault",
    )


def _run_suite_canary_cli(
    args: argparse.Namespace,
    command: list[str],
    *,
    resolved_image: str,
    allow_env_override: bool,
) -> int:
    conflict_flags = (
        ("--ecosystem", args.ecosystem is not None),
        ("--workspace", args.workspace is not None),
        ("command", bool(command)),
        ("--workdir", getattr(args, "_workdir_explicit", False)),
        ("--memory-limit", getattr(args, "_memory_limit_explicit", False)),
        ("--memory-swap", args.memory_swap is not None),
        ("--cpus", getattr(args, "_cpus_explicit", False)),
        ("--pids-limit", getattr(args, "_pids_limit_explicit", False)),
        ("--tmpfs-size-mb", getattr(args, "_tmpfs_size_mb_explicit", False)),
        ("--writable-workspace", bool(args.writable_workspace)),
        ("--env", bool(args.env)),
        ("--cache-mount", bool(args.cache_mount)),
        ("--parser", args.parser is not None),
        ("--inspect-exit-state", bool(args.inspect_exit_state)),
    )
    conflicts = [flag for flag, present in conflict_flags if present]
    if conflicts:
        raise SandboxValidationError(f"--canary-crash cannot be combined with {', '.join(conflicts)}.")

    mode = cast(CanaryCrashMode, args.canary_mode or "sigkill")
    try:
        canary = run_canary_crash_check(
            image=resolved_image,
            runtime=cast(RuntimeKind | None, args.runtime),
            mode=mode,
            timeout_sec=args.timeout,
            cleanup_timeout_sec=args.cleanup_timeout,
            allow_env_image_override=allow_env_override,
        )
    except SandboxError as exc:
        canary = CanaryCrashCheckResult(
            mode=mode,
            expected_fault_kind="container_oom" if mode == "oom" else "runner_abort",
            expected_cli_exit_code=EXIT_UNDETERMINED,
            canary_verified=False,
            suite_result=_transport_fault_suite_result(
                ecosystem="posix",
                runtime=args.runtime,
                image=resolved_image,
                error=str(exc),
            ),
            error=str(exc),
        )
    receipt = canary_result_to_receipt(canary)

    if args.json:
        sys.stdout.write(json.dumps(receipt, indent=2) + "\n")
    else:
        status = "VERIFIED" if receipt["canary_verified"] else "FAILED"
        sys.stderr.write(
            f"CANARY {status} | mode={receipt['mode']} | "
            f"observed={receipt['observed_verdict']} ({receipt['observed_cli_exit_code']}) | "
            f"fault={receipt['observed_fault_kind']}\n"
        )
        if receipt.get("error"):
            sys.stderr.write(f"Error: {receipt['error']}\n")
    if args.receipt_out is not None:
        write_json_receipt_atomic(args.receipt_out, receipt)
    return EXIT_UNDETERMINED if receipt["canary_verified"] else EXIT_FAIL


def _print_suite_receipt(receipt: dict[str, Any], *, as_json: bool) -> None:
    if as_json:
        sys.stdout.write(json.dumps(receipt, indent=2) + "\n")
        return
    out = sys.stdout if receipt["verdict"] in {"PASS", "FAIL"} else sys.stderr
    out.write(
        f"{receipt['verdict']} | {receipt['ecosystem'].upper()} | "
        f"runtime={receipt['runtime']} | wall={receipt['wall_time_ms']} ms\n"
    )
    if receipt.get("summary") is not None:
        s = receipt["summary"]
        out.write(
            f"  Summary ({s['parser']}): passed={s['passed']} failed={s['failed']} "
            f"skipped={s['skipped']} total={s['total']}\n"
        )
    if receipt.get("runner_fault_kind"):
        out.write(f"  Runner fault: {receipt['runner_fault_kind']}\n")
    if receipt.get("candidate_signal"):
        out.write(f"  Candidate signal: {receipt['candidate_signal']}\n")
    if receipt.get("error"):
        out.write(f"Error: {receipt['error']}\n")


def _cmd_suite(args: argparse.Namespace) -> int:
    command = list(args.suite_command)
    if command and command[0] == "--":
        command = command[1:]

    if args.receipt_out is not None:
        validate_receipt_output_path(args.receipt_out)
    if args.canary_mode is not None and not args.canary_crash:
        raise SandboxValidationError("--canary-mode requires --canary-crash.")

    resolved_image = args.image if args.image is not None else DEFAULT_IMAGE
    allow_env_override = args.image is None
    if args.canary_crash:
        return _run_suite_canary_cli(
            args,
            command,
            resolved_image=resolved_image,
            allow_env_override=allow_env_override,
        )

    if args.ecosystem is None:
        raise SandboxValidationError("--ecosystem is required unless --canary-crash is passed.")
    if args.workspace is None:
        raise SandboxValidationError("--workspace is required unless --canary-crash is passed.")
    if not command:
        raise SandboxValidationError("A test command is required after '--' unless --canary-crash is passed.")

    config = MultilingualSuiteConfig(
        ecosystem=cast(EcosystemKind, args.ecosystem),
        command=tuple(command),
        image=resolved_image,
        runtime=cast(RuntimeKind | None, args.runtime),
        timeout_sec=args.timeout,
        cleanup_timeout_sec=args.cleanup_timeout,
        memory_limit=args.memory_limit,
        memory_swap=args.memory_swap,
        cpus=args.cpus,
        pids_limit=args.pids_limit,
        tmpfs_size_mb=args.tmpfs_size_mb,
        writable_workspace=bool(args.writable_workspace),
        workdir=args.workdir,
        env=_parse_suite_env_entries(args.env),
        cache_mounts=_parse_suite_cache_mounts(args.cache_mount),
        parser_hint=cast(ParserKind | None, args.parser),
        allow_env_image_override=allow_env_override,
        inspect_exit_state=bool(args.inspect_exit_state),
    )
    try:
        result = run_suite_in_offline_oci(config, args.workspace)
    except SandboxError as exc:
        result = _transport_fault_suite_result(
            ecosystem=config.ecosystem,
            runtime=args.runtime,
            image=resolved_image,
            error=str(exc),
        )
    receipt = suite_result_to_receipt(result, command=command, workspace_dir=args.workspace)

    _print_suite_receipt(receipt, as_json=bool(args.json))
    if args.receipt_out is not None:
        write_json_receipt_atomic(args.receipt_out, receipt)
    return int(receipt["cli_exit_code"])


def _add_suite_subparser(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    p_suite = sub.add_parser(
        "suite",
        help="Run a multilingual offline OCI test suite or a canary crash check.",
    )
    p_suite.add_argument(
        "--ecosystem",
        choices=("python", "rust", "go", "node", "posix"),
        default=None,
        help="Repository language ecosystem for structured output parsing.",
    )
    p_suite.add_argument("--workspace", type=Path, default=None, help="Directory copied into the offline container.")
    p_suite.add_argument(
        "--image",
        default=None,
        help=f"Preloaded OCI image reference (overrides PROOFRIG_SANDBOX_IMAGE; default: {DEFAULT_IMAGE}).",
    )
    p_suite.add_argument(
        "--runtime",
        choices=("auto", "podman", "docker"),
        default=None,
        help="OCI container runtime binary ('auto', 'podman', or 'docker').",
    )
    p_suite.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SEC,
        help=f"Container execution timeout in seconds (default: {DEFAULT_TIMEOUT_SEC:g}).",
    )
    p_suite.add_argument(
        "--cleanup-timeout",
        type=float,
        default=DEFAULT_CLEANUP_TIMEOUT_SEC,
        help=f"Container teardown timeout in seconds (default: {DEFAULT_CLEANUP_TIMEOUT_SEC:g}).",
    )
    p_suite.add_argument(
        "--memory-limit",
        default="512m",
        action=_StoreExplicitAction,
        help="Container memory limit (default: 512m).",
    )
    p_suite.add_argument(
        "--memory-swap",
        default=None,
        help="Container memory plus swap limit (must be at least --memory-limit).",
    )
    p_suite.add_argument(
        "--cpus",
        default="2",
        action=_StoreExplicitAction,
        help="Container CPU limit (default: 2).",
    )
    p_suite.add_argument(
        "--pids-limit",
        type=int,
        default=256,
        action=_StoreExplicitAction,
        help="Maximum container PID count (default: 256).",
    )
    p_suite.add_argument(
        "--tmpfs-size-mb",
        type=int,
        default=128,
        action=_StoreExplicitAction,
        help="Container /tmp tmpfs size in MiB.",
    )
    p_suite.add_argument(
        "--writable-workspace",
        action="store_true",
        help="Mount the copied staging directory writable inside the container.",
    )
    p_suite.add_argument(
        "--workdir",
        default="/work",
        action=_StoreExplicitAction,
        help="Container working directory inside /work.",
    )
    p_suite.add_argument(
        "--env",
        action="append",
        default=[],
        help="Container environment entry in KEY=VALUE form (repeatable).",
    )
    p_suite.add_argument(
        "--cache-mount",
        action="append",
        default=[],
        help="Read-only dependency cache mount in HOST:CONTAINER form (repeatable).",
    )
    p_suite.add_argument(
        "--parser",
        choices=("pytest", "unittest", "cargo", "go", "node", "tap"),
        default=None,
        help="Explicit test output parser override.",
    )
    p_suite.add_argument(
        "--inspect-exit-state",
        action="store_true",
        help="Omit --rm to inspect container OOMKilled and runtime state on exit.",
    )
    p_suite.add_argument(
        "--canary-crash",
        action="store_true",
        help="Trigger a deliberate runner abort and confirm exit code 3.",
    )
    p_suite.add_argument(
        "--canary-mode",
        choices=("sigkill", "oom"),
        default=None,
        help="Canary abort mode used with --canary-crash ('sigkill' or 'oom').",
    )
    p_suite.add_argument("--receipt-out", type=Path, default=None, help="Atomic JSON receipt output path.")
    p_suite.add_argument("--json", action="store_true", help="Emit JSON receipt to stdout.")
    p_suite.add_argument(
        "suite_command",
        metavar="command",
        nargs=argparse.REMAINDER,
        help="Test command to run inside the container (after '--').",
    )


def _print_grader_audit_receipt(receipt: dict[str, Any], *, as_json: bool) -> None:
    if as_json:
        sys.stdout.write(json.dumps(receipt, indent=2) + "\n")
        return
    out = sys.stdout if receipt["verdict"] in {"PASS", "FAIL"} else sys.stderr
    out.write(
        f"{receipt['verdict']} | audit-grader | "
        f"passed={receipt['scenarios_passed']}/{receipt['scenarios_audited']} | "
        f"wall={receipt['wall_time_ms']} ms | sha256={receipt['receipt_sha256'][:12]}\n"
    )
    top_error = receipt.get("error")
    if top_error:
        out.write(f"Error: {top_error}\n")
    for item in receipt.get("scenarios", []):
        raw_leak = item.get("zero_leakage_verified")
        leak = "n/a" if raw_leak is None else ("ok" if raw_leak else "fail")
        raw_label = item.get("label_free")
        label = "n/a" if raw_label is None else str(raw_label)
        out.write(
            f"  [{item['verdict']}] {item['scenario'].upper()} | "
            f"defects={item['defects_caught']}/{item['defects_total']} | "
            f"valid={item['valid_accepted']}/{item['valid_total']} | "
            f"ablations={item['ablations_verified']}/{item['ablation_count']} | "
            f"label_free={label} | leakage={leak}\n"
        )
        if item.get("error") and item["error"] != top_error:
            out.write(f"    Error: {item['error']}\n")


def _cmd_audit_grader(args: argparse.Namespace) -> int:
    if args.receipt_out is not None:
        validate_receipt_output_path(args.receipt_out)
    validated_salt = validate_seed_salt(args.seed_salt)
    t0 = time.perf_counter()
    try:
        scenarios = resolve_audit_scenarios(
            scenarios=args.scenario,
            include_all=bool(args.all),
            include_private=bool(args.include_private),
        )
        receipt = audit_scenarios(
            scenarios,
            include_private=bool(args.include_private),
            seed_salt=validated_salt,
        )
    except SandboxValidationError:
        raise
    except Exception as exc:
        wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        receipt = build_undetermined_audit_receipt(
            error=f"{type(exc).__name__}: {exc}",
            scenarios=args.scenario,
            include_private=bool(args.include_private),
            seed_salt=validated_salt,
            wall_time_ms=wall_ms,
        )
    _print_grader_audit_receipt(receipt, as_json=bool(args.json))
    if args.receipt_out is not None:
        write_json_receipt_atomic(args.receipt_out, receipt)
    return int(receipt["cli_exit_code"])


def _add_audit_grader_subparser(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    p_audit = sub.add_parser(
        "audit-grader",
        help="Audit scenario graders for label freedom, leakage, ablations, and anti-gaming checks.",
    )
    p_audit.add_argument(
        "--scenario",
        action="append",
        default=[],
        help="Scenario ID to audit (repeatable, for example --scenario pr02).",
    )
    p_audit.add_argument(
        "--all",
        action="store_true",
        help="Audit every public scenario (combine with --include-private for private packs).",
    )
    p_audit.add_argument(
        "--include-private",
        action="store_true",
        help="Include dynamically discovered private scenarios when --all is set.",
    )
    p_audit.add_argument(
        "--seed-salt",
        default=None,
        help="Optional fault-seed rotation salt for scenarios supporting parametric seeds.",
    )
    p_audit.add_argument("--receipt-out", type=Path, default=None, help="Atomic JSON receipt output path.")
    p_audit.add_argument("--json", action="store_true", help="Emit proofrig-grader-audit/v1 JSON receipt to stdout.")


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
    p_eval.add_argument(
        "--runtime",
        choices=("auto", "podman", "docker"),
        default=None,
        help="OCI container runtime binary to use ('auto', 'podman', or 'docker').",
    )
    p_eval.add_argument(
        "--image",
        default=None,
        help=f"Preloaded OCI image reference (overrides PROOFRIG_SANDBOX_IMAGE; default: {DEFAULT_IMAGE}).",
    )
    p_eval.add_argument(
        "--agent-name",
        default="custom-cmd",
        help="Agent name recorded in run-record/v1 metadata (default: custom-cmd).",
    )
    p_eval.add_argument(
        "--model-id",
        default="unknown",
        help="Model identifier recorded in run-record/v1 metadata (default: unknown).",
    )
    p_eval.add_argument(
        "--reasoning-effort",
        default="unspecified",
        help="Reasoning effort tier recorded in run-record/v1 metadata (default: unspecified).",
    )
    p_eval.add_argument(
        "--coding-network-policy",
        default="unspecified",
        help="Coding-phase network policy ('unspecified', 'api-allowlist-proxy', or 'api-allowlist-oci').",
    )
    p_eval.add_argument(
        "--seed-salt",
        default=None,
        help="Optional salt for deterministic private-scenario fault-seed rotation.",
    )
    add_preflight_eval_args(p_eval)
    p_eval.add_argument("--json", action="store_true", help="Emit JSON summary to stdout.")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="proofrig", description="ProofRig local BYOP workflow, eval, and grader.")
    parser.add_argument(
        "-V",
        "--version",
        action="version",
        version=f"%(prog)s {_proofrig_version()}",
        help="Show the ProofRig CLI version and exit.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Export a clean runnable starter repository.")
    p_init.add_argument("scenario", help="Scenario ID (pr01, pr02, pr03).")
    p_init.add_argument("--dir", type=Path, help="Target directory (default: ./proofrig-<scenario>).")
    p_init.add_argument("--force", action="store_true", help="Overwrite an existing non-empty directory.")

    p_grade = sub.add_parser("grade", help="Grade a spec.py or fix file inside an offline OCI container.")
    p_grade.add_argument("--scenario", required=True, help="Scenario ID (pr01, pr02, pr03).")
    p_grade.add_argument(
        "--kind",
        choices=("spec", "fix"),
        required=True,
        help="Submission track to grade ('fix' for Track A implementation, 'spec' for Track B check).",
    )
    p_grade.add_argument("--file", type=Path, help="Path to Python submission file (reads stdin if omitted).")
    p_grade.add_argument("--server", help="Submit to a running ProofRig Grader API URL instead of local runner.")
    p_grade.add_argument(
        "--runtime",
        choices=("auto", "podman", "docker"),
        default=None,
        help="OCI container runtime binary to use ('auto', 'podman', or 'docker').",
    )
    p_grade.add_argument(
        "--image",
        default=None,
        help=f"Preloaded OCI image reference (overrides PROOFRIG_SANDBOX_IMAGE; default: {DEFAULT_IMAGE}).",
    )
    p_grade.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SEC,
        help=f"Container execution timeout in seconds (default: {DEFAULT_TIMEOUT_SEC:g}).",
    )
    p_grade.add_argument(
        "--isolation-mode",
        choices=("out-of-container", "in-container"),
        default="out-of-container",
        action=_StoreExplicitAction,
        help=(
            "Grading isolation boundary ('out-of-container' default host-owned verifier, "
            "or 'in-container' local-debug fallback)."
        ),
    )
    p_grade.add_argument(
        "--seed-salt",
        default=None,
        help="Optional salt for deterministic private-scenario fault-seed rotation (rejected with --server).",
    )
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
    _add_suite_subparser(sub)
    _add_audit_grader_subparser(sub)
    add_oap_score_subparser(sub)
    add_harbor_subparser(sub)
    add_inspect_subparser(sub)

    p_serve = sub.add_parser("serve", help="Run the local ProofRig Grader HTTP API.")
    p_serve.add_argument("--host", default=DEFAULT_HOST, help=f"Host interface to bind (default: {DEFAULT_HOST}).")
    p_serve.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help=f"TCP port to listen on; use 0 for an ephemeral port (default: {DEFAULT_PORT}).",
    )
    p_serve.add_argument(
        "--runtime",
        choices=("auto", "podman", "docker"),
        default=None,
        help="OCI container runtime binary to use ('auto', 'podman', or 'docker').",
    )
    p_serve.add_argument(
        "--image",
        default=None,
        help=f"Preloaded OCI image reference (overrides PROOFRIG_SANDBOX_IMAGE; default: {DEFAULT_IMAGE}).",
    )
    p_serve.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SEC,
        help=f"Per-submission container timeout in seconds (default: {DEFAULT_TIMEOUT_SEC:g}).",
    )
    return parser


def _cmd_serve(args: argparse.Namespace) -> int:
    config = SandboxConfig(
        runtime=cast(RuntimeKind | None, args.runtime),
        image=args.image if args.image is not None else DEFAULT_IMAGE,
        timeout_sec=args.timeout,
        allow_env_image_override=args.image is None,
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
        scenario = normalize_scenario_id(args.scenario, allow_private=True)
        dest = args.dir or Path(f"proofrig-{scenario}")
        return _cmd_init(scenario, dest, force=bool(args.force))
    dispatch = {
        "grade": _cmd_grade,
        "pack": _cmd_pack,
        "eval": _cmd_eval,
        "suite": _cmd_suite,
        "audit-grader": _cmd_audit_grader,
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
    except SandboxError as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return EXIT_UNDETERMINED
    except (SandboxValidationError, OSError, UnicodeDecodeError, ValueError, NotImplementedError) as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return EXIT_USAGE_ERROR
    finally:
        if install_sigterm and prev_sigterm is not None:
            signal.signal(signal.SIGTERM, prev_sigterm)


if __name__ == "__main__":
    raise SystemExit(main())
