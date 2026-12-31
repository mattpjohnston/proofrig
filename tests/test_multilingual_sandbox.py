"""Contract and live offline OCI E2E tests for the multilingual sandbox runner."""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from unittest import mock

from engine import cli as cli_mod
from engine.sandbox import (
    DEFAULT_IMAGE,
    SandboxConfig,
    SandboxValidationError,
    detect_runtime,
    resolve_image_digest,
    validate_receipt_output_path,
    write_json_receipt_atomic,
)
from engine.sandbox import multilingual as ml
from engine.sandbox.multilingual import (
    CANARY_RECEIPT_SCHEMA_VERSION,
    SUITE_RECEIPT_SCHEMA_VERSION,
    CacheMount,
    CanaryCrashCheckResult,
    MultilingualSuiteConfig,
    ParsedTestSummary,
    _ContainerRunCapture,
    _decode_stream_sink,
    _read_bounded_tail_and_tap,
    _StreamCapture,
    build_multilingual_container_args,
    build_runtime_process_env,
    parse_cargo_test_output,
    parse_go_test_output,
    parse_node_test_output,
    parse_pytest_output,
    parse_tap_output,
    parse_test_output,
    parse_unittest_output,
    run_canary_crash_check,
    run_suite_in_offline_oci,
)
from engine.sandbox.runtime import MAX_OUTPUT_BYTES


def _capture_from_bytes(
    stdout: bytes,
    stderr: bytes = b"",
    *,
    exit_code: int = 0,
    timed_out: bool = False,
    cleanup_failed: bool = False,
    oom_killed: bool = False,
    container_error: str = "",
    inspect_failed: bool = False,
) -> _ContainerRunCapture:
    out_sink: list[_StreamCapture] = []
    err_sink: list[_StreamCapture] = []
    _read_bounded_tail_and_tap(io.BytesIO(stdout), MAX_OUTPUT_BYTES, out_sink)
    _read_bounded_tail_and_tap(io.BytesIO(stderr), MAX_OUTPUT_BYTES, err_sink)
    raw_out, out_trunc, out_tap = _decode_stream_sink(out_sink)
    raw_err, err_trunc, err_tap = _decode_stream_sink(err_sink)
    return _ContainerRunCapture(
        timed_out=timed_out,
        cancelled=False,
        exit_code=exit_code,
        raw_stdout=raw_out,
        out_truncated=out_trunc,
        stdout_tap_summary=out_tap,
        raw_stderr=raw_err,
        err_truncated=err_trunc,
        stderr_tap_summary=err_tap,
        cleanup_failed=cleanup_failed,
        oom_killed=oom_killed,
        container_error=container_error,
        inspect_failed=inspect_failed,
    )


def _expect_validation_error(fn: Callable[[], object], detail: str) -> None:
    try:
        fn()
    except SandboxValidationError:
        return
    raise AssertionError(f"Expected SandboxValidationError: {detail}")


class MultilingualSandboxContractTests(unittest.TestCase):
    """Fast pure-Python parser, validation, hardening-arg, and host-env isolation tests."""

    def test_pytest_parser_counts_passed_failed_errors_skipped_xfail_and_no_tests(self) -> None:
        out_mixed = (
            "collected 18 items\n"
            "\x1b[31m=== 2 failed, 1 error, 10 passed, 2 skipped, 1 xfailed, 1 xpassed, 3 deselected, "
            "4 warnings in 1.42s ===\x1b[0m\n"
        )
        summary = parse_pytest_output(out_mixed)
        assert summary == ParsedTestSummary(passed=11, failed=3, skipped=3, total=17, parser="pytest")

        out_pass = "12 passed in 0.19s\n"
        assert parse_pytest_output(out_pass) == ParsedTestSummary(
            passed=12, failed=0, skipped=0, total=12, parser="pytest"
        )

        out_empty = "=== no tests ran in 0.01s ===\n"
        assert parse_pytest_output(out_empty) == ParsedTestSummary(
            passed=0, failed=0, skipped=0, total=0, parser="pytest"
        )
        assert parse_pytest_output("plain log without summary") is None

    def test_unittest_parser_counts_ok_failed_skipped_and_setup_errors(self) -> None:
        stderr_ok = (
            "....s.\n"
            "----------------------------------------------------------------------\n"
            "Ran 6 tests in 0.012s\n\n"
            "OK (skipped=1, expected failures=1)\n"
        )
        assert parse_unittest_output("", stderr_ok) == ParsedTestSummary(
            passed=4, failed=0, skipped=2, total=6, parser="unittest"
        )

        stderr_fail = (
            "F.E.s\n"
            "----------------------------------------------------------------------\n"
            "Ran 5 tests in 0.025s\n\n"
            "FAILED (failures=1, errors=1, skipped=1, unexpected successes=1)\n"
        )
        assert parse_unittest_output("", stderr_fail) == ParsedTestSummary(
            passed=1, failed=3, skipped=1, total=5, parser="unittest"
        )

        stderr_setup_err = "Ran 0 tests in 0.001s\n\nFAILED (errors=1)\n"
        assert parse_unittest_output("", stderr_setup_err) == ParsedTestSummary(
            passed=0, failed=1, skipped=0, total=1, parser="unittest"
        )

        stderr_zero = "Ran 0 tests in 0.000s\n\nNO TESTS RAN\n"
        assert parse_unittest_output("", stderr_zero) == ParsedTestSummary(
            passed=0, failed=0, skipped=0, total=0, parser="unittest"
        )
        assert parse_unittest_output("not unittest output") is None

    def test_cargo_test_parser_sums_multiple_suites_and_ignores_filtered(self) -> None:
        cargo_out = (
            "running 5 tests\n"
            "test result: ok. 4 passed; 0 failed; 1 ignored; 0 measured; 2 filtered out; finished in 0.01s\n"
            "running 3 tests\n"
            "test result: FAILED. 2 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.02s\n"
            "   Doc-tests demo\n"
            "test result: ok. 3 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.03s\n"
        )
        assert parse_cargo_test_output(cargo_out) == ParsedTestSummary(
            passed=9, failed=1, skipped=2, total=12, parser="cargo"
        )
        assert parse_cargo_test_output("error[E0308]: mismatched types\n") is None

    def test_go_test_parser_deduplicates_subtests_handles_parent_failure_and_panics(self) -> None:
        go_out = (
            "=== RUN   TestFlat\n"
            "--- PASS: TestFlat (0.00s)\n"
            "=== RUN   TestTable\n"
            "=== RUN   TestTable/case_a\n"
            "=== RUN   TestTable/case_b\n"
            "--- FAIL: TestTable (0.00s)\n"
            "    --- PASS: TestTable/case_a (0.00s)\n"
            "    --- FAIL: TestTable/case_b (0.00s)\n"
            "=== RUN   TestSkipped\n"
            "--- SKIP: TestSkipped (0.00s)\n"
            "FAIL\n"
            "=== RUN   TestParentOnlyFail\n"
            "=== RUN   TestParentOnlyFail/sub_ok\n"
            "--- FAIL: TestParentOnlyFail (0.00s)\n"
            "    --- PASS: TestParentOnlyFail/sub_ok (0.00s)\n"
            "=== RUN   TestPanicsBeforeDone\n"
            "panic: boom\n"
            "FAIL\texample.invalid/pkg2\t0.01s\n"
        )
        # Leaves: TestFlat(P), TestTable/case_a(P), TestTable/case_b(F), TestSkipped(S),
        # TestParentOnlyFail/sub_ok(P), TestParentOnlyFail(parent-only F), TestPanicsBeforeDone(unfinished F).
        assert parse_go_test_output(go_out) == ParsedTestSummary(passed=3, failed=3, skipped=1, total=7, parser="go")
        assert parse_go_test_output("testing: warning: no tests to run\nPASS\n") == ParsedTestSummary(
            passed=0, failed=0, skipped=0, total=0, parser="go"
        )
        assert parse_go_test_output("?   \texample.com/empty\t[no test files]\n") == ParsedTestSummary(
            passed=0, failed=0, skipped=0, total=0, parser="go"
        )
        assert parse_go_test_output("PASS\n") is None
        assert parse_go_test_output("ok  \texample.com/x\t0.012s\n") is None
        assert parse_go_test_output("ok\texample.com/x\t(cached)\n") is None
        assert parse_go_test_output("not go output") is None

    def test_node_test_parser_handles_spec_and_tap_reporters_and_cancelled_todo(self) -> None:
        spec_out = (
            "\u2139 tests 7\n"
            "\u2139 suites 2\n"
            "\u2139 pass 4\n"
            "\u2139 fail 1\n"
            "\u2139 cancelled 1\n"
            "\u2139 skipped 1\n"
            "\u2139 todo 0\n"
            "\u2139 duration_ms 14.2\n"
        )
        assert parse_node_test_output(spec_out) == ParsedTestSummary(
            passed=4, failed=2, skipped=1, total=7, parser="node"
        )

        tap_out = (
            "TAP version 13\nok 1 - adds\n1..1\n# tests 3\n# pass 1\n# fail 0\n# cancelled 0\n# skipped 1\n# todo 1\n"
        )
        assert parse_node_test_output(tap_out) == ParsedTestSummary(
            passed=1, failed=0, skipped=2, total=3, parser="node"
        )
        assert parse_node_test_output("no summary lines") is None

    def test_tap_v13_parser_handles_skip_todo_bailout_and_missing_planned_tests(self) -> None:
        tap_full = (
            "TAP version 13\n"
            "1..5\n"
            "ok 1 - parses header\n"
            "not ok 2 - checksum check\n"
            "ok 3 - optional feature # SKIP unavailable\n"
            "not ok 4 - known edge case # TODO follow-up\n"
            "ok 5 - drains cleanly\n"
        )
        assert parse_tap_output(tap_full) == ParsedTestSummary(passed=2, failed=1, skipped=2, total=5, parser="tap")

        tap_truncated = "TAP version 13\n1..5\nok 1 - step one\nok 2 - step two\n"
        assert parse_tap_output(tap_truncated) == ParsedTestSummary(
            passed=2, failed=3, skipped=0, total=5, parser="tap"
        )

        tap_bail = "TAP version 13\nok 1 - ok\nBail out! database unavailable\n"
        assert parse_tap_output(tap_bail) == ParsedTestSummary(passed=1, failed=1, skipped=0, total=2, parser="tap")

        assert parse_tap_output("1..0 # SKIP all disabled\n") == ParsedTestSummary(
            passed=0, failed=0, skipped=0, total=0, parser="tap"
        )
        assert parse_tap_output("ordinary output") is None

    def test_parse_test_output_dispatch_and_parser_hint_override(self) -> None:
        ut_err = "Ran 3 tests in 0.002s\n\nOK\n"
        assert parse_test_output("python", "", ut_err) == ParsedTestSummary(
            passed=3, failed=0, skipped=0, total=3, parser="unittest"
        )
        assert parse_test_output(
            "rust", "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n"
        ) == ParsedTestSummary(passed=2, failed=0, skipped=0, total=2, parser="cargo")
        assert parse_test_output("node", "TAP version 13\n1..2\nok 1\nok 2\n") == ParsedTestSummary(
            passed=2, failed=0, skipped=0, total=2, parser="tap"
        )
        assert parse_test_output("posix", "1 passed in 0.01s\n", parser_hint="pytest") == ParsedTestSummary(
            passed=1, failed=0, skipped=0, total=1, parser="pytest"
        )

    def test_config_and_workspace_validation_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-val-") as tmp:
            ws = Path(tmp) / "ws"
            ws.mkdir()
            cache_dir = Path(tmp) / "cache"
            cache_dir.mkdir()

            bad_configs = (
                MultilingualSuiteConfig(ecosystem="posix", command=()),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "bad\x00arg")),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), image="--privileged"),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), timeout_sec=float("nan")),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), cleanup_timeout_sec=0.0),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), memory_limit="--bad"),
                MultilingualSuiteConfig(
                    ecosystem="posix", command=("/bin/true",), memory_limit="64m", memory_swap="bad"
                ),
                MultilingualSuiteConfig(
                    ecosystem="posix", command=("/bin/true",), memory_limit="64m", memory_swap="32m"
                ),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), cpus="0"),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), pids_limit=0),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), workdir="/etc"),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), workdir="/work/../etc"),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), env={"BAD KEY": "1"}),
                MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",), env={"OK_KEY": "a\x00b"}),
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    command=("/bin/true",),
                    cache_mounts=(
                        CacheMount(host_path=cache_dir, container_path="/cache/a"),
                        CacheMount(host_path=cache_dir, container_path="/cache/a"),
                    ),
                ),
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    command=("/bin/true",),
                    cache_mounts=(CacheMount(host_path=Path(tmp) / "missing", container_path="/cache/a"),),
                ),
            )
            for cfg in bad_configs:
                _expect_validation_error(lambda c=cfg: run_suite_in_offline_oci(c, ws), repr(cfg))

            for bad_target in ("relative/path", "/", "/work", "/work/sub", "/tmp", "/cache/../etc", "/cache:ro"):
                _expect_validation_error(
                    lambda t=bad_target: CacheMount(host_path=cache_dir, container_path=t),
                    repr(bad_target),
                )

            sym_ws = Path(tmp) / "sym_ws"
            sym_ws.symlink_to(ws)
            _expect_validation_error(
                lambda: run_suite_in_offline_oci(
                    MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",)), sym_ws
                ),
                "symlink workspace_dir",
            )

            (ws / "escape_link").symlink_to("/etc/passwd")
            with (
                mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(ml, "resolve_image_digest", return_value=None),
            ):
                _expect_validation_error(
                    lambda: run_suite_in_offline_oci(
                        MultilingualSuiteConfig(ecosystem="posix", command=("/bin/true",)), ws
                    ),
                    "symlink inside workspace_dir",
                )

    def test_build_container_args_hardening_selinux_writable_and_host_env_isolation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-args-") as tmp:
            stage = Path(tmp) / "stage"
            stage.mkdir()
            cache = Path(tmp) / "cargo-cache"
            cache.mkdir()

            cfg = MultilingualSuiteConfig(
                ecosystem="rust",
                image="docker.io/library/python:3.14-slim",
                command=("cargo", "test"),
                writable_workspace=False,
                workdir="/work/crates/core",
                env={
                    "HOME": "/tmp/custom-home",
                    "XDG_CACHE_HOME": "/cache/xdg",
                    "CARGO_TERM_COLOR": "never",
                    "CONTAINER_HOST": "unix:///tmp/fake.sock",
                    "DOCKER_HOST": "unix:///tmp/docker.sock",
                    "LD_PRELOAD": "/tmp/evil.so",
                    "LD_LIBRARY_PATH": "/tmp/evil-lib",
                    "PODMAN_USERNS": "keep-id",
                    "PYTHONPATH": "/tmp/evil-py",
                    "GODEBUG": "inittrace=1",
                    "GOMEMLIMIT": "1MiB",
                },
                cache_mounts=(CacheMount(host_path=cache, container_path="/cache/cargo"),),
            )
            args = build_multilingual_container_args(
                "/usr/bin/podman",
                container_name="proofrig-ml-test",
                stage_dir=stage,
                image=cfg.image,
                config=cfg,
                selinux_enforcing=True,
                run_id="run-123",
            )
            assert "--rm" in args
            assert "--pull=never" in args
            assert "--read-only" in args
            assert "--network" in args
            assert args[args.index("--network") + 1] == "none"
            assert "--cap-drop" in args
            assert args[args.index("--cap-drop") + 1] == "ALL"
            assert "--security-opt" in args
            assert args[args.index("--security-opt") + 1] == "no-new-privileges:true"
            assert "--user" in args
            assert args[args.index("--user") + 1] == "65534:65534"
            swap_cfg = MultilingualSuiteConfig(
                ecosystem="posix",
                image=cfg.image,
                command=("/bin/true",),
                memory_limit="16m",
                memory_swap="16m",
                inspect_exit_state=True,
            )
            swap_args = build_multilingual_container_args(
                "/usr/bin/podman",
                container_name="proofrig-ml-swap",
                stage_dir=stage,
                image=swap_cfg.image,
                config=swap_cfg,
                selinux_enforcing=False,
            )
            mem_idx = swap_args.index("--memory")
            assert swap_args[mem_idx : mem_idx + 4] == ["--memory", "16m", "--memory-swap", "16m"]
            assert "--rm" not in swap_args
            assert f"{stage}:/work:ro,Z" in args
            # Shared dependency caches must use `:ro,z` (never `:ro,Z`) under enforcing SELinux.
            assert f"{cache.resolve()}:/cache/cargo:ro,z" in args
            assert f"{cache.resolve()}:/cache/cargo:ro,Z" not in args
            assert args[args.index("-w") + 1] == "/work/crates/core"
            assert "HOME=/tmp/custom-home" in args
            assert "XDG_CACHE_HOME=/cache/xdg" in args
            assert "CONTAINER_HOST=unix:///tmp/fake.sock" in args
            assert "DOCKER_HOST=unix:///tmp/docker.sock" in args
            assert "LD_PRELOAD=/tmp/evil.so" in args
            assert "LD_LIBRARY_PATH=/tmp/evil-lib" in args
            assert "PODMAN_USERNS=keep-id" in args
            assert "PYTHONPATH=/tmp/evil-py" in args
            assert "GODEBUG=inittrace=1" in args
            assert "GOMEMLIMIT=1MiB" in args
            assert "CARGO_TERM_COLOR" in args
            assert args[-3:] == [cfg.image, "cargo", "test"]

            rw_cfg = MultilingualSuiteConfig(
                ecosystem="go",
                image=cfg.image,
                command=("/work/suite.test", "-test.v"),
                writable_workspace=True,
            )
            rw_args = build_multilingual_container_args(
                "/usr/bin/podman",
                container_name="proofrig-ml-rw",
                stage_dir=stage,
                image=rw_cfg.image,
                config=rw_cfg,
                selinux_enforcing=False,
            )
            assert f"{stage}:/work:rw" in rw_args
            assert "--read-only" in rw_args

    def test_host_runtime_env_isolation(self) -> None:
        container_env = {
            "HOME": "/tmp/custom-home",
            "XDG_CACHE_HOME": "/cache/xdg",
            "CARGO_TERM_COLOR": "never",
            "CONTAINER_HOST": "unix:///tmp/fake.sock",
            "DOCKER_HOST": "unix:///tmp/docker.sock",
            "LD_PRELOAD": "/tmp/evil.so",
            "LD_LIBRARY_PATH": "/tmp/evil-lib",
            "PODMAN_USERNS": "keep-id",
            "PYTHONPATH": "/tmp/evil-py",
            "GODEBUG": "inittrace=1",
            "GOMEMLIMIT": "1MiB",
        }
        with mock.patch.dict(
            os.environ,
            {
                "HOME": "/home/host-user",
                "TMPDIR": "/var/tmp/host-tmp",
                "XDG_RUNTIME_DIR": "/run/user/1000",
                "XDG_DATA_HOME": "/home/host-user/.local/share",
                "XDG_CONFIG_HOME": "/home/host-user/.config",
                "XDG_CACHE_HOME": "/home/host-user/.cache",
            },
            clear=True,
        ):
            proc_env = build_runtime_process_env(container_env)
            assert proc_env["HOME"] == "/home/host-user"
            assert proc_env["TMPDIR"] == "/var/tmp/host-tmp"
            assert proc_env["XDG_RUNTIME_DIR"] == "/run/user/1000"
            assert proc_env["XDG_DATA_HOME"] == "/home/host-user/.local/share"
            assert proc_env["XDG_CONFIG_HOME"] == "/home/host-user/.config"
            assert proc_env["XDG_CACHE_HOME"] == "/home/host-user/.cache"
            assert proc_env["CARGO_TERM_COLOR"] == "never"
            for blocked in (
                "CONTAINER_HOST",
                "DOCKER_HOST",
                "LD_PRELOAD",
                "LD_LIBRARY_PATH",
                "PODMAN_USERNS",
                "PYTHONPATH",
                "GODEBUG",
                "GOMEMLIMIT",
            ):
                assert blocked not in proc_env, blocked

    def test_summary_failure_fails_verdict_even_when_exit_code_is_zero(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-mock-") as tmp:
            ws = Path(tmp)
            cfg = MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "/work/test.sh"))
            with (
                mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(
                    ml, "resolve_image_digest", return_value="docker.io/library/python@sha256:" + "a" * 64
                ),
                mock.patch.object(
                    ml,
                    "_execute_multilingual_container",
                    return_value=_capture_from_bytes(b"TAP version 13\n1..2\nok 1\nnot ok 2\n"),
                ),
            ):
                res = run_suite_in_offline_oci(cfg, ws)
            assert res.ok is True
            assert res.exit_code == 0
            assert res.passed is False
            assert res.summary == ParsedTestSummary(passed=1, failed=1, skipped=0, total=2, parser="tap")
            assert res.error is not None
            assert "failing test" in res.error

    def test_truncated_large_passing_tap_stream_stays_passing_and_marks_truncated(self) -> None:
        # Build a >512 KiB passing TAP stream ending with trailing plan `1..5000`.
        padding = "x" * 100
        full_tap = "".join(f"ok {i} - case {i} {padding}\n" for i in range(1, 5001)) + "1..5000\n"
        raw_bytes = full_tap.encode("utf-8")
        assert len(raw_bytes) > MAX_OUTPUT_BYTES

        capture = _capture_from_bytes(raw_bytes)
        assert capture.out_truncated is True

        with tempfile.TemporaryDirectory(prefix="proofrig-ml-tap-trunc-") as tmp:
            ws = Path(tmp)
            cfg = MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "/work/big.sh"))
            with (
                mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(
                    ml, "resolve_image_digest", return_value="docker.io/library/python@sha256:" + "b" * 64
                ),
                mock.patch.object(ml, "_execute_multilingual_container", return_value=capture),
            ):
                res = run_suite_in_offline_oci(cfg, ws)

        assert res.ok is True
        assert res.passed is True
        assert res.stdout_truncated is True
        assert res.summary == ParsedTestSummary(
            passed=5000, failed=0, skipped=0, total=5000, parser="tap", truncated=True
        )

        # Truncated TAP stream with an observed failure or Bail out! still reports failure.
        failed_summary = parse_tap_output("ok 4999 - good\nnot ok 5000 - broken\n1..5000\n", truncated=True)
        assert failed_summary == ParsedTestSummary(passed=1, failed=1, skipped=0, total=2, parser="tap", truncated=True)
        bail_summary = parse_tap_output("ok 4999 - good\nBail out! fatal\n", truncated=True)
        assert bail_summary == ParsedTestSummary(passed=1, failed=1, skipped=0, total=2, parser="tap", truncated=True)

    def test_truncated_tap_stream_preserves_early_failure_bailout_and_missing_plan_on_exit_zero(self) -> None:
        padding = "x" * 100
        early_fail_tap = (
            "TAP version 13\n"
            "1..5001\n"
            "not ok 1 - early failure\n" + "".join(f"ok {i} - case {i} {padding}\n" for i in range(2, 5002))
        ).encode("utf-8")
        assert len(early_fail_tap) > MAX_OUTPUT_BYTES

        early_bail_tap = (
            "TAP version 13\n"
            "Bail out! early abort\n" + "".join(f"ok {i} - case {i} {padding}\n" for i in range(1, 5001))
        ).encode("utf-8")
        assert len(early_bail_tap) > MAX_OUTPUT_BYTES

        missing_plan_tap = (
            "TAP version 13\n1..5005\n" + "".join(f"ok {i} - case {i} {padding}\n" for i in range(1, 5001))
        ).encode("utf-8")
        assert len(missing_plan_tap) > MAX_OUTPUT_BYTES

        overflow_fail_tap = (
            b"TAP version 13\n1..2\nnot ok 1 - " + b"z" * 70_000 + b"\nok 2 - fine\n" + (b"y" * 100 + b"\n") * 6_000
        )
        assert len(overflow_fail_tap) > MAX_OUTPUT_BYTES

        overflow_missing_plan_tap = (
            b"TAP version 13\n1..10\nok 1 - one\nok 2 - two\nok 3 - three\n# " + b"d" * 70_000 + b"\n"
        )

        cases = (
            (
                early_fail_tap,
                b"",
                ParsedTestSummary(passed=5000, failed=1, skipped=0, total=5001, parser="tap", truncated=True),
            ),
            (
                early_bail_tap,
                b"",
                ParsedTestSummary(passed=5000, failed=1, skipped=0, total=5001, parser="tap", truncated=True),
            ),
            (
                missing_plan_tap,
                b"",
                ParsedTestSummary(passed=5000, failed=5, skipped=0, total=5005, parser="tap", truncated=True),
            ),
            (
                overflow_fail_tap,
                b"",
                ParsedTestSummary(passed=1, failed=1, skipped=0, total=2, parser="tap", truncated=True),
            ),
            (
                overflow_missing_plan_tap,
                b"",
                ParsedTestSummary(passed=3, failed=7, skipped=0, total=10, parser="tap", truncated=True),
            ),
            (
                b"non-tap stdout\n",
                early_fail_tap,
                ParsedTestSummary(passed=5000, failed=1, skipped=0, total=5001, parser="tap", truncated=True),
            ),
        )
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-tap-early-") as tmp:
            ws = Path(tmp)
            cfg = MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "/work/big_fail.sh"))
            for stdout_bytes, stderr_bytes, expected in cases:
                capture = _capture_from_bytes(stdout_bytes, stderr_bytes, exit_code=0)
                with (
                    mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                    mock.patch.object(
                        ml, "resolve_image_digest", return_value="docker.io/library/python@sha256:" + "f" * 64
                    ),
                    mock.patch.object(ml, "_execute_multilingual_container", return_value=capture),
                ):
                    res = run_suite_in_offline_oci(cfg, ws)
                assert res.ok is True
                assert res.exit_code == 0
                assert res.passed is False, res
                assert res.summary == expected, res
                assert res.error is not None
                assert f"{expected.failed} failing test" in res.error

    def test_stderr_truncation_does_not_mask_missing_planned_tap_tests_on_complete_stdout(self) -> None:
        # Complete stdout with `1..10` and only `ok 1..3` (7 missing), while stderr exceeds 512 KiB.
        incomplete_stdout = b"TAP version 13\n1..10\nok 1 - one\nok 2 - two\nok 3 - three\n"
        noisy_stderr_bytes = b"debug log line from harness\n" * 25_000
        assert len(noisy_stderr_bytes) > MAX_OUTPUT_BYTES
        capture = _capture_from_bytes(incomplete_stdout, noisy_stderr_bytes, exit_code=0)
        assert capture.err_truncated is True
        assert capture.out_truncated is False

        with tempfile.TemporaryDirectory(prefix="proofrig-ml-tap-errtrunc-") as tmp:
            ws = Path(tmp)
            cfg = MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "/work/short.sh"))
            with (
                mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(
                    ml, "resolve_image_digest", return_value="docker.io/library/python@sha256:" + "e" * 64
                ),
                mock.patch.object(ml, "_execute_multilingual_container", return_value=capture),
            ):
                res = run_suite_in_offline_oci(cfg, ws)

        assert res.ok is True
        assert res.exit_code == 0
        assert res.stderr_truncated is True
        assert res.stdout_truncated is False
        assert res.summary == ParsedTestSummary(passed=3, failed=7, skipped=0, total=10, parser="tap", truncated=False)
        assert res.passed is False
        assert res.error is not None
        assert "7 failing test" in res.error

        # Conversely, when TAP falls back to stderr, stderr's own truncation flag governs parsing.
        stderr_tap = parse_tap_output(
            "non-tap stdout\n",
            "ok 4999 - stderr tap\nok 5000 - stderr tap\n1..5000\n",
            truncated=False,
            stderr_truncated=True,
        )
        assert stderr_tap == ParsedTestSummary(passed=2, failed=0, skipped=0, total=2, parser="tap", truncated=True)

    def test_streaming_tap_counter_splits_bare_cr_and_crlf_across_chunk_boundaries(self) -> None:
        samples = (
            (
                b"Running 10%...\rRunning 100%\rTAP version 13\r1..3\r"
                b"ok 1 - alpha\rnot ok 2 - beta\rok 3 - gamma # SKIP opt\r"
            ),
            b"spin 1\rspin 2\r\nTAP version 13\r\n1..4\rok 1 - a\r\nnot ok 2 - b\rok 3 - c\nBail out! fatal\r",
            b"progress\r\r1..2\r\nok 1 - clean\rnot ok 2 - todo # TODO later\r\n",
        )
        for sample in samples:
            expected = parse_tap_output(sample.decode("utf-8"))
            assert expected is not None
            for chunk_size in (1, 2, 3, 7, 16, len(sample)):
                counter = ml._StreamingTapCounter()
                for idx in range(0, len(sample), chunk_size):
                    counter.feed(sample[idx : idx + chunk_size])
                actual = counter.finish(stream_truncated=False)
                assert actual == expected, (sample, chunk_size, actual, expected)

        # Oversized bare-CR progress bar followed by a TAP failure in a truncated stream still fails exit 0.
        big_cr_stream = (
            b"progress "
            + (b"." * 70_000)
            + b"\rTAP version 13\r1..5001\rnot ok 1 - hidden after cr spinner\r"
            + b"".join(f"ok {i} - case {i} {'x' * 100}\n".encode() for i in range(2, 5002))
        )
        assert len(big_cr_stream) > MAX_OUTPUT_BYTES
        capture = _capture_from_bytes(big_cr_stream, exit_code=0)
        assert capture.out_truncated is True
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-tap-cr-") as tmp:
            ws = Path(tmp)
            cfg = MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "/work/cr_progress.sh"))
            with (
                mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(
                    ml, "resolve_image_digest", return_value="docker.io/library/python@sha256:" + "a" * 64
                ),
                mock.patch.object(ml, "_execute_multilingual_container", return_value=capture),
            ):
                res = run_suite_in_offline_oci(cfg, ws)
        assert res.ok is True
        assert res.exit_code == 0
        assert res.passed is False
        assert res.summary == ParsedTestSummary(
            passed=5000, failed=1, skipped=0, total=5001, parser="tap", truncated=True
        )
        assert res.error is not None
        assert "1 failing test" in res.error

    def test_stage_cleanup_docker_fallback_and_unrecoverable_cleanup_sets_cleanup_failed(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-clean-") as tmp:
            ws = Path(tmp) / "ws"
            ws.mkdir()
            cfg = MultilingualSuiteConfig(
                ecosystem="posix",
                command=("/bin/true",),
                writable_workspace=True,
            )

            # 1. Docker fallback path runs root cleanup container on PermissionError and succeeds.
            seen_cleanup_cmds: list[list[str]] = []
            real_rmtree = shutil.rmtree
            rmtree_calls = 0

            def _fail_once_rmtree(path: Path | str) -> None:
                nonlocal rmtree_calls
                rmtree_calls += 1
                if rmtree_calls == 1:
                    raise PermissionError("subuid owned subdir")
                real_rmtree(path)

            def _fake_cleanup_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                seen_cleanup_cmds.append(cmd)
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                mock.patch.object(ml, "detect_runtime", return_value=("docker", "/usr/bin/docker")),
                mock.patch.object(
                    ml, "resolve_image_digest", return_value="docker.io/library/python@sha256:" + "c" * 64
                ),
                mock.patch.object(ml, "is_selinux_enforcing", return_value=False),
                mock.patch.object(
                    ml,
                    "_execute_multilingual_container",
                    return_value=_capture_from_bytes(b"TAP version 13\n1..1\nok 1\n"),
                ),
                mock.patch.object(ml.shutil, "rmtree", side_effect=_fail_once_rmtree),
                mock.patch.object(ml.subprocess, "run", side_effect=_fake_cleanup_run),
            ):
                res_docker = run_suite_in_offline_oci(cfg, ws)

            assert res_docker.ok is True
            assert res_docker.passed is True
            assert res_docker.cleanup_failed is False
            assert len(seen_cleanup_cmds) == 1
            cleanup_cmd = seen_cleanup_cmds[0]
            assert cleanup_cmd[:7] == ["/usr/bin/docker", "run", "--rm", "--network", "none", "--pull=never", "--user"]
            assert cleanup_cmd[7] == "0:0"

            # 2. Unrecoverable rmtree failure never raises PermissionError; sets cleanup_failed=True.
            captured_dirs: list[Path] = []
            real_mkdtemp = tempfile.mkdtemp

            def _capture_mkdtemp(prefix: str = "tmp", dir: str | None = None) -> str:
                created = real_mkdtemp(prefix=prefix, dir=dir)
                captured_dirs.append(Path(created))
                return created

            try:
                with (
                    mock.patch.object(ml, "detect_runtime", return_value=("docker", "/usr/bin/docker")),
                    mock.patch.object(
                        ml, "resolve_image_digest", return_value="docker.io/library/python@sha256:" + "d" * 64
                    ),
                    mock.patch("tempfile.mkdtemp", side_effect=_capture_mkdtemp),
                    mock.patch.object(
                        ml,
                        "_execute_multilingual_container",
                        return_value=_capture_from_bytes(b"TAP version 13\n1..1\nok 1\n"),
                    ),
                    mock.patch.object(ml.shutil, "rmtree", side_effect=PermissionError("still stuck")),
                    mock.patch.object(
                        ml.subprocess,
                        "run",
                        return_value=subprocess.CompletedProcess(["docker"], 1, "", "failed"),
                    ),
                ):
                    res_stuck = run_suite_in_offline_oci(cfg, ws)
                assert res_stuck.cleanup_failed is True
                assert res_stuck.ok is False
                assert res_stuck.passed is False
                assert res_stuck.verdict == "UNDETERMINED"
                assert res_stuck.cli_exit_code == 3
                assert res_stuck.runner_fault_kind == "cleanup_failed"
            finally:
                for leftover in captured_dirs:
                    if leftover.exists():
                        real_rmtree(leftover)

    def test_run_suite_in_offline_oci_colon_tmpdir_falls_back_to_tmp(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-col-", dir="/tmp") as base_raw:
            base = Path(base_raw)
            colon_dir = base / "a:b"
            colon_dir.mkdir()
            ws = base / "ws"
            ws.mkdir()
            cfg = MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "/work/test.sh"))
            real_mkdtemp = tempfile.mkdtemp
            recorded: list[tuple[str | None, str | None, str]] = []
            seen_cmds: list[list[str]] = []

            def _record_mkdtemp(
                suffix: str | None = None,
                prefix: str | None = None,
                dir: str | None = None,
            ) -> str:
                created = real_mkdtemp(suffix=suffix, prefix=prefix, dir=dir)
                recorded.append((prefix, dir, created))
                return created

            def _fake_exec(cmd: list[str], **_kwargs: object) -> _ContainerRunCapture:
                seen_cmds.append(list(cmd))
                return _capture_from_bytes(b"TAP version 13\n1..1\nok 1\n")

            with (
                mock.patch("tempfile.gettempdir", return_value=str(colon_dir)),
                mock.patch("tempfile.mkdtemp", side_effect=_record_mkdtemp),
                mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch.object(
                    ml, "resolve_image_digest", return_value="docker.io/library/python@sha256:" + "a" * 64
                ),
                mock.patch.object(ml, "is_selinux_enforcing", return_value=True),
                mock.patch.object(ml, "_execute_multilingual_container", side_effect=_fake_exec),
            ):
                res = run_suite_in_offline_oci(cfg, ws)

            assert res.ok is True
            assert res.passed is True
            matches = [(d, c) for pfx, d, c in recorded if pfx == "proofrig-ml-stage-"]
            assert matches
            for chosen_dir, created in matches:
                assert chosen_dir == "/tmp", (chosen_dir, created)
                assert ":" not in created, created
            assert len(seen_cmds) == 1
            for idx, tok in enumerate(seen_cmds[0]):
                if tok == "-v":
                    assert len(seen_cmds[0][idx + 1].split(":")) == 3, seen_cmds[0][idx + 1]

    def test_runner_fault_vs_candidate_signal_classification_matrix(self) -> None:
        digest = "docker.io/library/python@sha256:" + "1" * 64
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-matrix-") as tmp:
            ws = Path(tmp)
            cfg = MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "/work/test.sh"))

            def _run_case(
                capture: _ContainerRunCapture, *, suite_cfg: MultilingualSuiteConfig = cfg
            ) -> ml.MultilingualSuiteResult:
                with (
                    mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                    mock.patch.object(ml, "resolve_image_digest", return_value=digest),
                    mock.patch.object(ml, "_execute_multilingual_container", return_value=capture),
                ):
                    return run_suite_in_offline_oci(suite_cfg, ws)

            oom = _run_case(_capture_from_bytes(b"", exit_code=137, oom_killed=True))
            assert (oom.ok, oom.passed, oom.verdict, oom.cli_exit_code, oom.runner_fault_kind, oom.oom_killed) == (
                False,
                False,
                "UNDETERMINED",
                3,
                "container_oom",
                True,
            )

            killed = _run_case(_capture_from_bytes(b"", exit_code=137, oom_killed=False))
            assert (killed.ok, killed.passed, killed.verdict, killed.cli_exit_code, killed.runner_fault_kind) == (
                False,
                False,
                "UNDETERMINED",
                3,
                "runner_abort",
            )

            for rc in (129, 143, -9, 150, 192):
                aborted = _run_case(_capture_from_bytes(b"", exit_code=rc))
                assert (
                    aborted.ok,
                    aborted.passed,
                    aborted.verdict,
                    aborted.cli_exit_code,
                    aborted.runner_fault_kind,
                ) == (False, False, "UNDETERMINED", 3, "runner_abort"), (rc, aborted)

            state_err = _run_case(_capture_from_bytes(b"", exit_code=139, container_error="oci runtime error"))
            assert (state_err.verdict, state_err.cli_exit_code, state_err.runner_fault_kind) == (
                "UNDETERMINED",
                3,
                "runner_abort",
            )

            inspect_fail = _run_case(_capture_from_bytes(b"", exit_code=139, inspect_failed=True))
            assert (inspect_fail.verdict, inspect_fail.cli_exit_code, inspect_fail.runner_fault_kind) == (
                "UNDETERMINED",
                3,
                "runner_abort",
            )

            for rc, sig_name in ((139, "SIGSEGV"), (134, "SIGABRT")):
                crash = _run_case(_capture_from_bytes(b"TAP version 13\n1..2\nok 1\n", exit_code=rc))
                assert (
                    crash.ok,
                    crash.passed,
                    crash.verdict,
                    crash.cli_exit_code,
                    crash.runner_fault_kind,
                    crash.candidate_signal,
                ) == (True, False, "FAIL", 1, None, sig_name), (rc, crash)
                assert crash.summary is not None

            unparseable = _run_case(_capture_from_bytes(b"plain output with no summary\n", exit_code=0))
            assert (
                unparseable.ok,
                unparseable.passed,
                unparseable.verdict,
                unparseable.cli_exit_code,
                unparseable.runner_fault_kind,
            ) == (False, False, "UNDETERMINED", 3, "unparseable_output")

            truncated_non_tap = _run_case(
                _capture_from_bytes(b"x" * (MAX_OUTPUT_BYTES + 1024), exit_code=0),
                suite_cfg=MultilingualSuiteConfig(ecosystem="go", command=("/work/suite.test", "-test.v")),
            )
            assert (
                truncated_non_tap.verdict,
                truncated_non_tap.cli_exit_code,
                truncated_non_tap.runner_fault_kind,
            ) == (
                "UNDETERMINED",
                3,
                "unparseable_output",
            )

            go_pass_bytes = b"=== RUN   TestOne\n--- PASS: TestOne (0.00s)\nPASS\nok\texample/pkg\t0.01s\n"
            go_trunc_out = _run_case(
                _capture_from_bytes(b"noise\n" * 100_000 + go_pass_bytes, exit_code=0),
                suite_cfg=MultilingualSuiteConfig(ecosystem="go", command=("/work/suite.test", "-test.v")),
            )
            assert (go_trunc_out.verdict, go_trunc_out.cli_exit_code, go_trunc_out.runner_fault_kind) == (
                "UNDETERMINED",
                3,
                "unparseable_output",
            )

            go_trunc_err_only = _run_case(
                _capture_from_bytes(go_pass_bytes, b"debug\n" * 95_000, exit_code=0),
                suite_cfg=MultilingualSuiteConfig(ecosystem="go", command=("/work/suite.test", "-test.v")),
            )
            assert (
                go_trunc_err_only.ok,
                go_trunc_err_only.passed,
                go_trunc_err_only.verdict,
                go_trunc_err_only.cli_exit_code,
            ) == (
                True,
                True,
                "PASS",
                0,
            )

            cargo_pass_bytes = (
                b"test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n"
            )
            cargo_trunc_out = _run_case(
                _capture_from_bytes(b"noise\n" * 100_000 + cargo_pass_bytes, exit_code=0),
                suite_cfg=MultilingualSuiteConfig(ecosystem="rust", command=("cargo", "test")),
            )
            assert (cargo_trunc_out.verdict, cargo_trunc_out.cli_exit_code, cargo_trunc_out.runner_fault_kind) == (
                "UNDETERMINED",
                3,
                "unparseable_output",
            )

            timeout_clean = _run_case(_capture_from_bytes(b"", exit_code=-1, timed_out=True, cleanup_failed=False))
            assert (timeout_clean.ok, timeout_clean.passed, timeout_clean.verdict, timeout_clean.cli_exit_code) == (
                False,
                False,
                "FAIL",
                1,
            )
            assert timeout_clean.runner_fault_kind is None

            timeout_dirty = _run_case(_capture_from_bytes(b"", exit_code=-1, timed_out=True, cleanup_failed=True))
            assert timeout_dirty.verdict == "UNDETERMINED"
            assert timeout_dirty.cli_exit_code == 3
            assert timeout_dirty.runner_fault_kind == "cleanup_failed"

    def test_non_signal_child_oom_zero_test_and_launch_matrix(self) -> None:
        digest = "docker.io/library/python@sha256:" + "1" * 64
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-matrix-r2-") as tmp:
            ws = Path(tmp)
            cfg = MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "/work/test.sh"))

            def _run_case(
                capture: _ContainerRunCapture, *, suite_cfg: MultilingualSuiteConfig = cfg
            ) -> ml.MultilingualSuiteResult:
                with (
                    mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                    mock.patch.object(ml, "resolve_image_digest", return_value=digest),
                    mock.patch.object(ml, "_execute_multilingual_container", return_value=capture),
                ):
                    return run_suite_in_offline_oci(suite_cfg, ws)

            for rc in (128, 193, 255):
                non_sig_empty = _run_case(_capture_from_bytes(b"", exit_code=rc))
                assert (
                    non_sig_empty.ok,
                    non_sig_empty.passed,
                    non_sig_empty.verdict,
                    non_sig_empty.cli_exit_code,
                    non_sig_empty.runner_fault_kind,
                ) == (True, False, "FAIL", 1, None), (rc, non_sig_empty)
                assert non_sig_empty.summary is None
                non_sig_tap = _run_case(_capture_from_bytes(b"TAP version 13\n1..1\nnot ok 1\n", exit_code=rc))
                assert (
                    non_sig_tap.ok,
                    non_sig_tap.passed,
                    non_sig_tap.verdict,
                    non_sig_tap.cli_exit_code,
                    non_sig_tap.runner_fault_kind,
                ) == (True, False, "FAIL", 1, None), (rc, non_sig_tap)
                assert non_sig_tap.summary == ParsedTestSummary(passed=0, failed=1, skipped=0, total=1, parser="tap")

            for rc in (0, 1):
                child_oom = _run_case(
                    _capture_from_bytes(b"TAP version 13\n1..1\nok 1\n", exit_code=rc, oom_killed=True)
                )
                assert (
                    child_oom.ok,
                    child_oom.passed,
                    child_oom.verdict,
                    child_oom.cli_exit_code,
                    child_oom.runner_fault_kind,
                    child_oom.oom_killed,
                ) == (False, False, "UNDETERMINED", 3, "container_oom", True), (rc, child_oom)
                inspect_err = _run_case(
                    _capture_from_bytes(b"TAP version 13\n1..1\nok 1\n", exit_code=rc, inspect_failed=True)
                )
                assert (
                    inspect_err.ok,
                    inspect_err.passed,
                    inspect_err.verdict,
                    inspect_err.cli_exit_code,
                    inspect_err.runner_fault_kind,
                ) == (False, False, "UNDETERMINED", 3, "runner_abort"), (rc, inspect_err)

            zero_tap = _run_case(_capture_from_bytes(b"1..0 # SKIP all disabled\n", exit_code=0))
            assert (
                zero_tap.ok,
                zero_tap.passed,
                zero_tap.verdict,
                zero_tap.cli_exit_code,
                zero_tap.runner_fault_kind,
            ) == (True, False, "FAIL", 1, None)
            assert zero_tap.summary == ParsedTestSummary(passed=0, failed=0, skipped=0, total=0, parser="tap")

            zero_go = _run_case(
                _capture_from_bytes(b"testing: warning: no tests to run\nPASS\n", exit_code=0),
                suite_cfg=MultilingualSuiteConfig(ecosystem="go", command=("/work/suite.test", "-test.v")),
            )
            assert (
                zero_go.ok,
                zero_go.passed,
                zero_go.verdict,
                zero_go.cli_exit_code,
                zero_go.runner_fault_kind,
            ) == (True, False, "FAIL", 1, None)
            assert zero_go.summary == ParsedTestSummary(passed=0, failed=0, skipped=0, total=0, parser="go")

            spoofed_img_err = _run_case(_capture_from_bytes(b"", b"no such image\n", exit_code=125))
            assert spoofed_img_err.image_missing is False
            assert (
                spoofed_img_err.verdict,
                spoofed_img_err.cli_exit_code,
                spoofed_img_err.runner_fault_kind,
            ) == ("UNDETERMINED", 3, "launch_failed")

            tap_exit_127 = _run_case(_capture_from_bytes(b"TAP version 13\n1..1\nnot ok 1\n", exit_code=127))
            assert (
                tap_exit_127.ok,
                tap_exit_127.passed,
                tap_exit_127.verdict,
                tap_exit_127.cli_exit_code,
                tap_exit_127.runner_fault_kind,
            ) == (True, False, "FAIL", 1, None)
            assert tap_exit_127.summary == ParsedTestSummary(passed=0, failed=1, skipped=0, total=1, parser="tap")

    def test_go_non_verbose_all_skipped_and_catatonit_launch_classification(self) -> None:
        digest = "docker.io/library/python@sha256:" + "1" * 64
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-go-init-") as tmp:
            ws = Path(tmp)
            go_cfg = MultilingualSuiteConfig(ecosystem="go", command=("/work/suite.test",))
            posix_cfg = MultilingualSuiteConfig(ecosystem="posix", command=("/bin/sh", "/work/test.sh"))

            def _run_case(
                capture: _ContainerRunCapture, *, suite_cfg: MultilingualSuiteConfig
            ) -> ml.MultilingualSuiteResult:
                with (
                    mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                    mock.patch.object(ml, "resolve_image_digest", return_value=digest),
                    mock.patch.object(ml, "_execute_multilingual_container", return_value=capture),
                ):
                    return run_suite_in_offline_oci(suite_cfg, ws)

            for raw in (b"PASS\n", b"ok  \texample.com/x\t0.012s\n"):
                non_v = _run_case(_capture_from_bytes(raw, exit_code=0), suite_cfg=go_cfg)
                assert (non_v.ok, non_v.passed, non_v.verdict, non_v.cli_exit_code, non_v.runner_fault_kind) == (
                    False,
                    False,
                    "UNDETERMINED",
                    3,
                    "unparseable_output",
                ), (raw, non_v)
                assert non_v.error is not None
                assert "-v" in non_v.error

            go_v_pass = _run_case(
                _capture_from_bytes(
                    b"=== RUN   TestA\n--- PASS: TestA (0.00s)\nPASS\nok\texample/a\t0.01s\n",
                    exit_code=0,
                ),
                suite_cfg=go_cfg,
            )
            assert (go_v_pass.ok, go_v_pass.passed, go_v_pass.verdict, go_v_pass.cli_exit_code) == (
                True,
                True,
                "PASS",
                0,
            )

            all_skipped = _run_case(
                _capture_from_bytes(b"1..2\nok 1 - a # SKIP s\nok 2 - b # SKIP s\n", exit_code=0),
                suite_cfg=posix_cfg,
            )
            assert (all_skipped.ok, all_skipped.passed, all_skipped.verdict, all_skipped.cli_exit_code) == (
                True,
                False,
                "FAIL",
                1,
            )
            assert all_skipped.summary == ParsedTestSummary(passed=0, failed=0, skipped=2, total=2, parser="tap")

            catatonit_fail = _run_case(
                _capture_from_bytes(
                    b"",
                    b"ERROR (catatonit:2): failed to exec pid1: No such file or directory\n",
                    exit_code=1,
                ),
                suite_cfg=posix_cfg,
            )
            assert (
                catatonit_fail.ok,
                catatonit_fail.passed,
                catatonit_fail.verdict,
                catatonit_fail.cli_exit_code,
                catatonit_fail.runner_fault_kind,
            ) == (False, False, "UNDETERMINED", 3, "launch_failed")

            spoofed_catatonit = _run_case(
                _capture_from_bytes(
                    b"hi\n",
                    b"ERROR (catatonit:2): failed to exec pid1: x\n",
                    exit_code=1,
                ),
                suite_cfg=posix_cfg,
            )
            assert (
                spoofed_catatonit.ok,
                spoofed_catatonit.passed,
                spoofed_catatonit.verdict,
                spoofed_catatonit.cli_exit_code,
                spoofed_catatonit.runner_fault_kind,
            ) == (True, False, "FAIL", 1, None)

    def test_go_parser_handles_testmain_skip_ok_log_lines_and_stderr_no_tests(self) -> None:
        digest = "docker.io/library/python@sha256:" + "1" * 64
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-go-edges-") as tmp:
            ws = Path(tmp)
            go_cfg = MultilingualSuiteConfig(ecosystem="go", command=("/work/suite.test", "-test.v"))

            def _run_case(capture: _ContainerRunCapture) -> ml.MultilingualSuiteResult:
                with (
                    mock.patch.object(ml, "detect_runtime", return_value=("podman", "/usr/bin/podman")),
                    mock.patch.object(ml, "resolve_image_digest", return_value=digest),
                    mock.patch.object(ml, "_execute_multilingual_container", return_value=capture),
                ):
                    return run_suite_in_offline_oci(go_cfg, ws)

            testmain_skip = (
                "=== RUN   TestOne\n--- PASS: TestOne (0.00s)\n"
                "=== RUN   TestTwo\n--- PASS: TestTwo (0.00s)\n"
                "PASS\nok  \texample.com/pkga\t0.010s\n"
                "ok  \texample.com/pkgb\t0.001s\n"
            )
            assert parse_go_test_output(testmain_skip) == ParsedTestSummary(
                passed=2, failed=0, skipped=0, total=2, parser="go"
            )
            tm_res = _run_case(_capture_from_bytes(testmain_skip.encode("utf-8"), exit_code=0))
            assert (tm_res.ok, tm_res.passed, tm_res.verdict, tm_res.cli_exit_code) == (True, True, "PASS", 0)

            ok_logs = "=== RUN   TestLogs\nok first\nok second\n--- PASS: TestLogs (0.00s)\nPASS\n"
            assert parse_go_test_output(ok_logs) == ParsedTestSummary(
                passed=1, failed=0, skipped=0, total=1, parser="go"
            )
            ok_res = _run_case(_capture_from_bytes(ok_logs.encode("utf-8"), exit_code=0))
            assert (ok_res.ok, ok_res.passed, ok_res.verdict, ok_res.cli_exit_code) == (True, True, "PASS", 0)

            mixed_non_v = "?   \texample.com/empty\t[no test files]\nok  \texample.com/real\t0.012s\n"
            assert parse_go_test_output(mixed_non_v) is None
            mixed_res = _run_case(_capture_from_bytes(mixed_non_v.encode("utf-8"), exit_code=0))
            assert (mixed_res.verdict, mixed_res.cli_exit_code, mixed_res.runner_fault_kind) == (
                "UNDETERMINED",
                3,
                "unparseable_output",
            )
            assert mixed_res.error is not None
            assert "-v" in mixed_res.error

            assert parse_go_test_output("PASS\n", "testing: warning: no tests to run\n") == ParsedTestSummary(
                passed=0, failed=0, skipped=0, total=0, parser="go"
            )
            stderr_warn_res = _run_case(
                _capture_from_bytes(b"PASS\n", b"testing: warning: no tests to run\n", exit_code=0)
            )
            assert (
                stderr_warn_res.ok,
                stderr_warn_res.passed,
                stderr_warn_res.verdict,
                stderr_warn_res.cli_exit_code,
            ) == (
                True,
                False,
                "FAIL",
                1,
            )

            empty_ok_line = "ok  \texample.com/empty\t0.002s [no tests to run]\n"
            assert parse_go_test_output(empty_ok_line) == ParsedTestSummary(
                passed=0, failed=0, skipped=0, total=0, parser="go"
            )
            empty_ok_res = _run_case(_capture_from_bytes(empty_ok_line.encode("utf-8"), exit_code=0))
            assert (empty_ok_res.ok, empty_ok_res.passed, empty_ok_res.verdict, empty_ok_res.cli_exit_code) == (
                True,
                False,
                "FAIL",
                1,
            )

    def test_suite_cli_validation_receipts_and_canary_modes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-suite-cli-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            receipt_path = root / "receipt.json"
            canary_receipt_path = root / "canary.json"
            target_file = root / "existing.txt"
            target_file.write_text("keep", encoding="utf-8")
            symlink_receipt = root / "receipt-link.json"
            symlink_receipt.symlink_to(target_file)
            bad_parent_receipt = target_file / "nested.json"

            bad_argvs = (
                ["suite", "--canary-mode", "oom"],
                ["suite", "--canary-crash", "--ecosystem", "posix"],
                ["suite", "--canary-crash", "--workspace", str(ws)],
                ["suite", "--canary-crash", "--", "/bin/true"],
                ["suite", "--canary-crash", "--workdir", "/work"],
                ["suite", "--canary-crash", "--memory-limit", "256m"],
                ["suite", "--canary-crash", "--memory-swap", "256m"],
                ["suite", "--canary-crash", "--cpus", "1"],
                ["suite", "--canary-crash", "--pids-limit", "64"],
                ["suite", "--canary-crash", "--tmpfs-size-mb", "64"],
                ["suite", "--canary-crash", "--writable-workspace"],
                ["suite", "--canary-crash", "--env", "FOO=bar"],
                ["suite", "--canary-crash", "--cache-mount", f"{ws}:/cache/x"],
                ["suite", "--canary-crash", "--parser", "tap"],
                ["suite", "--canary-crash", "--inspect-exit-state"],
                ["suite", "--workspace", str(ws), "--", "/bin/true"],
                ["suite", "--ecosystem", "posix", "--", "/bin/true"],
                ["suite", "--ecosystem", "posix", "--workspace", str(ws)],
                ["suite", "--ecosystem", "posix", "--workspace", str(ws), "--env", "MISSING_EQ", "--", "/bin/true"],
                ["suite", "--ecosystem", "posix", "--workspace", str(ws), "--cache-mount", str(ws), "--", "/bin/true"],
                ["suite", "--ecosystem", "posix", "--workspace", str(ws), "--receipt-out", str(ws), "--", "/bin/true"],
                [
                    "suite",
                    "--ecosystem",
                    "posix",
                    "--workspace",
                    str(ws),
                    "--receipt-out",
                    str(symlink_receipt),
                    "--",
                    "/bin/true",
                ],
                [
                    "suite",
                    "--ecosystem",
                    "posix",
                    "--workspace",
                    str(ws),
                    "--receipt-out",
                    str(bad_parent_receipt),
                    "--",
                    "/bin/true",
                ],
            )
            for argv in bad_argvs:
                with contextlib.redirect_stderr(io.StringIO()):
                    assert cli_mod.main(argv) == 2, argv

            pass_res = ml.MultilingualSuiteResult(
                ecosystem="posix",
                runtime="podman",
                image=DEFAULT_IMAGE,
                oci_image_digest="docker.io/library/python@sha256:" + "a" * 64,
                container_name="proofrig-ml-posix-1",
                ok=True,
                passed=True,
                exit_code=0,
                timed_out=False,
                wall_time_ms=10.0,
                stdout_tail="TAP version 13\n1..1\nok 1\n",
                stderr_tail="",
                summary=ParsedTestSummary(passed=1, failed=0, skipped=0, total=1, parser="tap"),
                verdict="PASS",
                cli_exit_code=0,
            )
            out_pass = io.StringIO()
            with (
                mock.patch.object(cli_mod, "run_suite_in_offline_oci", return_value=pass_res),
                contextlib.redirect_stdout(out_pass),
            ):
                rc = cli_mod.main(
                    [
                        "suite",
                        "--ecosystem",
                        "posix",
                        "--workspace",
                        str(ws),
                        "--receipt-out",
                        str(receipt_path),
                        "--json",
                        "--",
                        "/bin/sh",
                        "/work/test.sh",
                    ]
                )
            assert rc == 0
            parsed = json.loads(out_pass.getvalue())
            assert parsed["schema_version"] == SUITE_RECEIPT_SCHEMA_VERSION
            assert parsed["verdict"] == "PASS"
            assert json.loads(receipt_path.read_text(encoding="utf-8")) == parsed

            fail_res = ml.MultilingualSuiteResult(
                ecosystem="posix",
                runtime="podman",
                image=DEFAULT_IMAGE,
                oci_image_digest="docker.io/library/python@sha256:" + "a" * 64,
                container_name="proofrig-ml-posix-2",
                ok=True,
                passed=False,
                exit_code=1,
                timed_out=False,
                wall_time_ms=10.0,
                stdout_tail="",
                stderr_tail="",
                verdict="FAIL",
                cli_exit_code=1,
            )
            with (
                mock.patch.object(cli_mod, "run_suite_in_offline_oci", return_value=fail_res),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                assert cli_mod.main(["suite", "--ecosystem", "posix", "--workspace", str(ws), "--", "/bin/false"]) == 1

            out_err = io.StringIO()
            with (
                mock.patch.object(
                    cli_mod,
                    "run_suite_in_offline_oci",
                    side_effect=ml.SandboxError("runtime pipe closed"),
                ),
                contextlib.redirect_stdout(out_err),
            ):
                rc_err = cli_mod.main(
                    ["suite", "--ecosystem", "posix", "--workspace", str(ws), "--json", "--", "/bin/true"]
                )
            assert rc_err == 3
            err_doc = json.loads(out_err.getvalue())
            assert err_doc["runner_fault_kind"] == "transport_fault"
            assert err_doc["verdict"] == "UNDETERMINED"

            abort_res = ml.MultilingualSuiteResult(
                ecosystem="posix",
                runtime="podman",
                image=DEFAULT_IMAGE,
                oci_image_digest="docker.io/library/python@sha256:" + "b" * 64,
                container_name="proofrig-ml-canary-1",
                ok=False,
                passed=False,
                exit_code=137,
                timed_out=False,
                wall_time_ms=25.0,
                stdout_tail="",
                stderr_tail="PROOFRIG_CANARY_ABORT",
                verdict="UNDETERMINED",
                cli_exit_code=3,
                runner_fault_kind="runner_abort",
            )
            canary_ok = CanaryCrashCheckResult(
                mode="sigkill",
                expected_fault_kind="runner_abort",
                expected_cli_exit_code=3,
                canary_verified=True,
                suite_result=abort_res,
            )
            out_can = io.StringIO()
            with (
                mock.patch.object(cli_mod, "run_canary_crash_check", return_value=canary_ok),
                contextlib.redirect_stdout(out_can),
            ):
                rc_can = cli_mod.main(
                    [
                        "suite",
                        "--canary-crash",
                        "--receipt-out",
                        str(canary_receipt_path),
                        "--json",
                    ]
                )
            assert rc_can == 3
            can_doc = json.loads(out_can.getvalue())
            assert can_doc["schema_version"] == CANARY_RECEIPT_SCHEMA_VERSION
            assert can_doc["canary_verified"] is True
            assert json.loads(canary_receipt_path.read_text(encoding="utf-8")) == can_doc

            canary_bad = CanaryCrashCheckResult(
                mode="sigkill",
                expected_fault_kind="runner_abort",
                expected_cli_exit_code=3,
                canary_verified=False,
                suite_result=pass_res,
                error="did not abort",
            )
            with (
                mock.patch.object(cli_mod, "run_canary_crash_check", return_value=canary_bad),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                assert cli_mod.main(["suite", "--canary-crash", "--json"]) == 1

    def test_suite_cli_receipt_write_failure_prints_verdict_first(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-suite-wf-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            receipt_path = root / "receipt.json"
            pass_res = ml.MultilingualSuiteResult(
                ecosystem="posix",
                runtime="podman",
                image=DEFAULT_IMAGE,
                oci_image_digest="docker.io/library/python@sha256:" + "a" * 64,
                container_name="proofrig-ml-posix-wf",
                ok=True,
                passed=True,
                exit_code=0,
                timed_out=False,
                wall_time_ms=10.0,
                stdout_tail="TAP version 13\n1..1\nok 1\n",
                stderr_tail="",
                summary=ParsedTestSummary(passed=1, failed=0, skipped=0, total=1, parser="tap"),
                verdict="PASS",
                cli_exit_code=0,
            )
            out_write_fail = io.StringIO()
            err_write_fail = io.StringIO()
            with (
                mock.patch.object(cli_mod, "run_suite_in_offline_oci", return_value=pass_res),
                mock.patch.object(cli_mod, "write_json_receipt_atomic", side_effect=OSError("disk full")),
                contextlib.redirect_stdout(out_write_fail),
                contextlib.redirect_stderr(err_write_fail),
            ):
                rc_wf = cli_mod.main(
                    [
                        "suite",
                        "--ecosystem",
                        "posix",
                        "--workspace",
                        str(ws),
                        "--receipt-out",
                        str(receipt_path),
                        "--json",
                        "--",
                        "/bin/sh",
                        "/work/test.sh",
                    ]
                )
            assert rc_wf == 2
            assert json.loads(out_write_fail.getvalue())["verdict"] == "PASS"
            assert "disk full" in err_write_fail.getvalue()

    def test_inspect_container_state_failure_paths(self) -> None:
        cases = (
            mock.patch.object(
                ml.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr=""),
            ),
            mock.patch.object(
                ml.subprocess,
                "run",
                side_effect=subprocess.TimeoutExpired(cmd=["podman", "inspect"], timeout=10.0),
            ),
            mock.patch.object(
                ml.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(args=[], returncode=0, stdout="{bad json", stderr=""),
            ),
            mock.patch.object(
                ml.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(args=[], returncode=0, stdout="[]", stderr=""),
            ),
        )
        for patcher in cases:
            with patcher:
                assert ml._inspect_container_state("/usr/bin/podman", "c1", timeout_sec=5.0) == (False, "", False)

    def test_validate_and_write_receipt_atomic_rejections_and_cleanup(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-receipt-atomic-") as tmp:
            root = Path(tmp)
            target = root / "target.json"
            target.write_text("original", encoding="utf-8")
            link = root / "link.json"
            link.symlink_to(target)
            bad_parent = target / "child.json"
            dest = root / "out.json"

            for bad_path in (link, root, bad_parent):
                _expect_validation_error(lambda p=bad_path: validate_receipt_output_path(p), str(bad_path))
                _expect_validation_error(lambda p=bad_path: write_json_receipt_atomic(p, {"ok": True}), str(bad_path))
            assert target.read_text(encoding="utf-8") == "original"

            seen_error: OSError | None = None
            with mock.patch.object(Path, "replace", side_effect=OSError("rename failed")):
                try:
                    write_json_receipt_atomic(dest, {"ok": True})
                except OSError as exc:
                    seen_error = exc
            assert seen_error is not None
            assert "rename failed" in str(seen_error)
            assert not dest.exists()
            assert list(root.glob("*.tmp")) == []


class MultilingualSandboxContainerE2ETests(unittest.TestCase):
    """Live offline OCI container E2E tests using ONLY preloaded `python:3.14-slim` and ZERO Python guest code."""

    def test_posix_sh_tap_passing_and_failing_suites_and_digest_logging(self) -> None:
        runtime_name, _ = detect_runtime()
        expected_digest = resolve_image_digest(DEFAULT_IMAGE)
        assert expected_digest is not None
        assert "sha256:" in expected_digest

        with tempfile.TemporaryDirectory(prefix="proofrig-ml-sh-") as tmp:
            ws = Path(tmp)
            pass_script = ws / "pass_suite.sh"
            pass_script.write_text(
                "#!/bin/sh\n"
                "set -eu\n"
                "printf 'TAP version 13\\n'\n"
                "printf '1..3\\n'\n"
                "printf 'ok 1 - arithmetic check\\n'\n"
                "printf 'ok 2 - string match\\n'\n"
                "printf 'ok 3 - optional check # SKIP not enabled\\n'\n",
                encoding="utf-8",
            )
            pass_script.chmod(0o755)

            fail_script = ws / "fail_suite.sh"
            fail_script.write_text(
                "#!/bin/sh\n"
                "set -eu\n"
                "printf 'TAP version 13\\n'\n"
                "printf '1..3\\n'\n"
                "printf 'ok 1 - baseline\\n'\n"
                "printf 'not ok 2 - boundary mismatch\\n'\n"
                "printf 'not ok 3 - invariant broken\\n'\n"
                "exit 1\n",
                encoding="utf-8",
            )
            fail_script.chmod(0o755)

            pass_res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("/bin/sh", "/work/pass_suite.sh"),
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert pass_res.runtime == runtime_name
            assert pass_res.ok is True, pass_res
            assert pass_res.passed is True, pass_res
            assert pass_res.exit_code == 0
            assert pass_res.timed_out is False
            assert pass_res.cleanup_failed is False
            assert pass_res.image_missing is False
            assert pass_res.oci_image_digest == expected_digest
            assert pass_res.summary == ParsedTestSummary(passed=2, failed=0, skipped=1, total=3, parser="tap")

            fail_res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("/bin/sh", "/work/fail_suite.sh"),
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert fail_res.ok is True, fail_res
            assert fail_res.passed is False, fail_res
            assert fail_res.exit_code == 1
            assert fail_res.oci_image_digest == expected_digest
            assert fail_res.summary == ParsedTestSummary(passed=1, failed=2, skipped=0, total=3, parser="tap")

    def test_perl_non_python_tap_passing_and_failing_suites(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-perl-") as tmp:
            ws = Path(tmp)
            perl_pass = ws / "suite_pass.pl"
            perl_pass.write_text(
                "use strict;\n"
                "use warnings;\n"
                'print "TAP version 13\\n1..4\\n";\n'
                "my @vals = (2 + 2 == 4, 'proofrig' =~ /^proof/, length('offline') == 7);\n"
                "for my $i (0 .. $#vals) {\n"
                "    my $n = $i + 1;\n"
                '    print(($vals[$i] ? "ok $n" : "not ok $n") . " - check $n\\n");\n'
                "}\n"
                'print "ok 4 - deferred check # SKIP optional\\n";\n'
                "exit 0;\n",
                encoding="utf-8",
            )
            perl_fail = ws / "suite_fail.pl"
            perl_fail.write_text(
                "use strict;\n"
                "use warnings;\n"
                'print "TAP version 13\\n1..3\\n";\n'
                'print "ok 1 - check one\\n";\n'
                'print "not ok 2 - expected 42 got 41\\n";\n'
                'print "ok 3 - check three\\n";\n'
                "exit 1;\n",
                encoding="utf-8",
            )

            res_pass = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("perl", "/work/suite_pass.pl"),
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert res_pass.ok is True, res_pass
            assert res_pass.passed is True, res_pass
            assert res_pass.oci_image_digest is not None
            assert "sha256:" in res_pass.oci_image_digest
            assert res_pass.summary == ParsedTestSummary(passed=3, failed=0, skipped=1, total=4, parser="tap")

            res_fail = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("perl", "/work/suite_fail.pl"),
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert res_fail.ok is True, res_fail
            assert res_fail.passed is False, res_fail
            assert res_fail.exit_code == 1
            assert res_fail.summary == ParsedTestSummary(passed=2, failed=1, skipped=0, total=3, parser="tap")

    def test_network_none_blocks_outbound_tcp_without_python_guest(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-net-") as tmp:
            ws = Path(tmp)
            net_probe = ws / "net_probe.sh"
            net_probe.write_text(
                "#!/bin/bash\n"
                "set -u\n"
                "printf 'TAP version 13\\n1..2\\n'\n"
                "if timeout 1 bash -c 'exec 3<>/dev/tcp/1.1.1.1/80' 2>/dev/null; then\n"
                "  printf 'not ok 1 - bash tcp escaped network=none\\n'\n"
                "  exit 1\n"
                "else\n"
                "  printf 'ok 1 - bash outbound tcp blocked\\n'\n"
                "fi\n"
                'if perl -MSocket -e \'socket(my $s, PF_INET, SOCK_STREAM, getprotobyname("tcp")) or exit 2; '
                'my $ok = connect($s, sockaddr_in(80, inet_aton("1.1.1.1"))); exit($ok ? 0 : 1);\' 2>/dev/null; then\n'
                "  printf 'not ok 2 - perl tcp escaped network=none\\n'\n"
                "  exit 1\n"
                "else\n"
                "  printf 'ok 2 - perl outbound tcp blocked\\n'\n"
                "fi\n",
                encoding="utf-8",
            )
            net_probe.chmod(0o755)

            res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("/bin/bash", "/work/net_probe.sh"),
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert res.ok is True, res
            assert res.passed is True, res
            assert res.summary == ParsedTestSummary(passed=2, failed=0, skipped=0, total=2, parser="tap")

    def test_readonly_work_rejects_writes_and_writable_copy_protects_caller_workspace(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-ro-") as tmp:
            ws = Path(tmp) / "caller_ws"
            ws.mkdir(mode=0o700)
            orig = ws / "fixture.txt"
            orig.write_text("immutable-content\n", encoding="utf-8")

            ro_script = ws / "check_ro.sh"
            ro_script.write_text(
                "#!/bin/sh\n"
                "set -u\n"
                "printf 'TAP version 13\\n1..3\\n'\n"
                "if touch /work/escape.txt 2>/dev/null; then\n"
                "  printf 'not ok 1 - /work was writable\\n'; exit 1\n"
                "else\n"
                "  printf 'ok 1 - /work rejects writes\\n'\n"
                "fi\n"
                "if touch /etc/escape.txt 2>/dev/null; then\n"
                "  printf 'not ok 2 - /etc was writable\\n'; exit 1\n"
                "else\n"
                "  printf 'ok 2 - /etc rejects writes\\n'\n"
                "fi\n"
                "if printf 'scratch\\n' > /tmp/ok.txt && [ \"$(cat /tmp/ok.txt)\" = 'scratch' ]; then\n"
                "  printf 'ok 3 - /tmp tmpfs writable\\n'\n"
                "else\n"
                "  printf 'not ok 3 - /tmp not writable\\n'; exit 1\n"
                "fi\n",
                encoding="utf-8",
            )
            ro_script.chmod(0o755)

            ro_res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("/bin/sh", "/work/check_ro.sh"),
                    writable_workspace=False,
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert ro_res.ok is True, ro_res
            assert ro_res.passed is True, ro_res
            assert ro_res.summary == ParsedTestSummary(passed=3, failed=0, skipped=0, total=3, parser="tap")

            rw_script = ws / "check_rw_copy.sh"
            rw_script.write_text(
                "#!/bin/sh\n"
                "set -eu\n"
                "printf 'generated-in-copy\\n' > /work/ephemeral.txt\n"
                "printf 'mutated\\n' > /work/fixture.txt\n"
                "printf 'TAP version 13\\n1..1\\nok 1 - isolated writable copy succeeded\\n'\n",
                encoding="utf-8",
            )
            rw_script.chmod(0o755)

            rw_res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("/bin/sh", "/work/check_rw_copy.sh"),
                    writable_workspace=True,
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert rw_res.ok is True, rw_res
            assert rw_res.passed is True, rw_res
            assert rw_res.summary == ParsedTestSummary(passed=1, failed=0, skipped=0, total=1, parser="tap")
            assert not (ws / "ephemeral.txt").exists()
            assert orig.read_text(encoding="utf-8") == "immutable-content\n"
            assert stat.S_IMODE(ws.stat().st_mode) == 0o700

    def test_writable_workspace_nested_subdirs_created_by_uid_65534_clean_up_without_error(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-nested-") as tmp:
            ws = Path(tmp) / "caller_ws"
            ws.mkdir()
            (ws / "seed.txt").write_text("seed\n", encoding="utf-8")
            script = ws / "build_nested.sh"
            script.write_text(
                "#!/bin/sh\n"
                "set -eu\n"
                "mkdir -p /work/target/debug/deps\n"
                "touch /work/target/debug/out.bin /work/target/debug/.stamp\n"
                "printf 'TAP version 13\\n1..1\\nok 1 - nested build artifacts created\\n'\n",
                encoding="utf-8",
            )
            script.chmod(0o755)

            created_stages: list[Path] = []
            real_mkdtemp = tempfile.mkdtemp

            def _record_mkdtemp(prefix: str = "tmp", dir: str | None = None) -> str:
                created = real_mkdtemp(prefix=prefix, dir=dir)
                created_stages.append(Path(created))
                return created

            with mock.patch("tempfile.mkdtemp", side_effect=_record_mkdtemp):
                res = run_suite_in_offline_oci(
                    MultilingualSuiteConfig(
                        ecosystem="posix",
                        image=DEFAULT_IMAGE,
                        command=("/bin/sh", "/work/build_nested.sh"),
                        writable_workspace=True,
                        timeout_sec=20.0,
                    ),
                    ws,
                )

            assert res.ok is True, res
            assert res.passed is True, res
            assert res.cleanup_failed is False, res
            assert res.summary == ParsedTestSummary(passed=1, failed=0, skipped=0, total=1, parser="tap")
            assert len(created_stages) == 1
            assert not created_stages[0].exists(), f"Staging dir leaked: {created_stages[0]}"
            assert not (ws / "target").exists()

    def test_readonly_cache_mount_is_readable_and_rejects_writes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-cache-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            cache = root / "cache"
            cache.mkdir(mode=0o755)
            index_file = cache / "index.txt"
            index_file.write_text("cached-artifact-v1\n", encoding="utf-8")
            index_file.chmod(0o644)

            probe = ws / "cache_probe.sh"
            probe.write_text(
                "#!/bin/sh\n"
                "set -u\n"
                "printf 'TAP version 13\\n1..2\\n'\n"
                "if [ \"$(cat /cache/deps/index.txt)\" = 'cached-artifact-v1' ]; then\n"
                "  printf 'ok 1 - cache mount readable\\n'\n"
                "else\n"
                "  printf 'not ok 1 - cache mount unreadable\\n'; exit 1\n"
                "fi\n"
                "if touch /cache/deps/poison.txt 2>/dev/null; then\n"
                "  printf 'not ok 2 - cache mount writable\\n'; exit 1\n"
                "else\n"
                "  printf 'ok 2 - cache mount read-only\\n'\n"
                "fi\n",
                encoding="utf-8",
            )
            probe.chmod(0o755)

            res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("/bin/sh", "/work/cache_probe.sh"),
                    cache_mounts=(CacheMount(host_path=cache, container_path="/cache/deps"),),
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert res.ok is True, res
            assert res.passed is True, res
            assert res.summary == ParsedTestSummary(passed=2, failed=0, skipped=0, total=2, parser="tap")
            assert not (cache / "poison.txt").exists()

    def test_pull_never_returns_image_missing_on_unpulled_image(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-missing-") as tmp:
            ws = Path(tmp)
            res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image="docker.io/library/proofrig-unpulled-multilingual-fixture:0.0.0",
                    command=("/bin/true",),
                    timeout_sec=15.0,
                ),
                ws,
            )
            assert res.ok is False
            assert res.passed is False
            assert res.image_missing is True, res
            assert res.verdict == "UNDETERMINED"
            assert res.cli_exit_code == 3
            assert res.runner_fault_kind == "image_missing"
            assert res.oci_image_digest is None
            assert res.cleanup_failed is False
            assert res.error is not None
            assert "--pull=never" in res.error

    def test_timeout_kills_and_removes_container_cleanly(self) -> None:
        _, runtime_bin = detect_runtime()
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-hang-") as tmp:
            ws = Path(tmp)
            hang_script = ws / "hang.sh"
            hang_script.write_text("#!/bin/sh\necho ML_HANG_STARTED >&2\nsleep 30\n", encoding="utf-8")
            hang_script.chmod(0o755)

            res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("/bin/sh", "/work/hang.sh"),
                    timeout_sec=2.0,
                    cleanup_timeout_sec=15.0,
                ),
                ws,
            )
            assert res.ok is False
            assert res.passed is False
            assert res.timed_out is True
            assert res.verdict == "FAIL"
            assert res.cli_exit_code == 1
            assert res.runner_fault_kind is None
            assert res.cleanup_failed is False
            assert "ML_HANG_STARTED" in res.stderr_tail

            ps = subprocess.run(
                [runtime_bin, "ps", "-a", "--format", "{{.Names}}"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=True,
            )
            assert res.container_name not in ps.stdout.splitlines()

    def test_live_truncated_tap_stream_catches_early_not_ok_on_exit_zero(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-tap-live-") as tmp:
            ws = Path(tmp)
            perl_script = ws / "early_fail_big.pl"
            perl_script.write_text(
                "use strict;\n"
                "use warnings;\n"
                'my $pad = "x" x 120;\n'
                'print "TAP version 13\\n1..5001\\nnot ok 1 - early failure\\n";\n'
                'for my $i (2 .. 5001) { print "ok $i - case $i $pad\\n"; }\n'
                "exit 0;\n",
                encoding="utf-8",
            )

            res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("perl", "/work/early_fail_big.pl"),
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert res.ok is True, res
            assert res.exit_code == 0
            assert res.stdout_truncated is True
            assert res.passed is False, res
            assert res.summary == ParsedTestSummary(
                passed=5000, failed=1, skipped=0, total=5001, parser="tap", truncated=True
            )
            assert res.error is not None
            assert "1 failing test" in res.error

    def test_sandbox_config_type_exported_for_runtime_compatibility(self) -> None:
        # Sanity check that runtime SandboxConfig defaults remain aligned with multilingual runner.
        assert SandboxConfig().image == DEFAULT_IMAGE

    def test_live_candidate_sigsegv_vs_runner_abort_oom_and_cli_exit3(self) -> None:
        _, runtime_bin = detect_runtime()
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-sig-") as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()

            segv_res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("/bin/sh", "-c", "printf 'TAP version 13\\n1..2\\nok 1\\n'; kill -SEGV $$"),
                    timeout_sec=20.0,
                ),
                ws,
            )
            assert segv_res.verdict == "FAIL", segv_res
            assert segv_res.cli_exit_code == 1, segv_res
            assert segv_res.ok is True, segv_res
            assert segv_res.passed is False, segv_res
            assert segv_res.oom_killed is False, segv_res
            assert segv_res.candidate_signal == "SIGSEGV", segv_res
            assert segv_res.runner_fault_kind is None, segv_res

            oom_canary = run_canary_crash_check(image=DEFAULT_IMAGE, mode="oom", timeout_sec=25.0)
            assert oom_canary.canary_verified is True, oom_canary
            assert oom_canary.suite_result.oom_killed is True, oom_canary
            assert oom_canary.suite_result.runner_fault_kind == "container_oom", oom_canary
            assert oom_canary.suite_result.cli_exit_code == 3, oom_canary

            sig_receipt = root / "canary-sigkill.json"
            sig_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "suite",
                    "--canary-crash",
                    "--image",
                    DEFAULT_IMAGE,
                    "--receipt-out",
                    str(sig_receipt),
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert sig_proc.returncode == 3, sig_proc.stdout + sig_proc.stderr
            sig_doc = json.loads(sig_proc.stdout)
            assert sig_doc["canary_verified"] is True, sig_doc
            assert sig_doc["observed_fault_kind"] == "runner_abort", sig_doc
            assert json.loads(sig_receipt.read_text(encoding="utf-8")) == sig_doc

            miss_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "suite",
                    "--canary-crash",
                    "--image",
                    "docker.io/library/proofrig-unpulled-canary:0.0.0",
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert miss_proc.returncode == 1, miss_proc.stdout + miss_proc.stderr
            miss_doc = json.loads(miss_proc.stdout)
            assert miss_doc["canary_verified"] is False, miss_doc
            assert miss_doc["image_missing"] is True, miss_doc

            unparse_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "suite",
                    "--ecosystem",
                    "posix",
                    "--workspace",
                    str(ws),
                    "--image",
                    DEFAULT_IMAGE,
                    "--json",
                    "--",
                    "/bin/sh",
                    "-c",
                    "printf 'hello without summary\\n'",
                ],
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert unparse_proc.returncode == 3, unparse_proc.stdout + unparse_proc.stderr
            unparse_doc = json.loads(unparse_proc.stdout)
            assert unparse_doc["runner_fault_kind"] == "unparseable_output", unparse_doc

            grade_miss = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "grade",
                    "--scenario",
                    "pr01",
                    "--kind",
                    "spec",
                    "--image",
                    "docker.io/library/proofrig-unpulled-grade:0.0.0",
                ],
                input="def check(t): return True\n",
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert grade_miss.returncode == 3, grade_miss.stdout + grade_miss.stderr
            assert "UNDETERMINED" in grade_miss.stderr, grade_miss.stderr

            ps = subprocess.run(
                [runtime_bin, "ps", "-a", "--format", "{{.Names}}"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=True,
            )
            names = set(ps.stdout.splitlines())
            for cname in (
                segv_res.container_name,
                oom_canary.suite_result.container_name,
                sig_doc["container_name"],
                unparse_doc["container_name"],
            ):
                assert cname not in names, f"Container leaked: {cname}"

    def test_live_child_oom_detected_on_exit_zero_and_one_with_inspect_exit_state(self) -> None:
        _, runtime_bin = detect_runtime()
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-child-oom-") as tmp:
            ws = Path(tmp)
            container_names: list[str] = []
            for label, tail in (
                ("exit1", "exit 1\n"),
                ("exit0_tap", "printf 'TAP version 13\\n1..1\\nok 1\\n'\nexit 0\n"),
            ):
                script = ws / f"child_oom_{label}.sh"
                script.write_text(
                    '#!/bin/sh\n(x=0123456789abcdef; while :; do x="$x$x"; done) >/dev/null 2>&1 || true\n' + tail,
                    encoding="utf-8",
                )
                script.chmod(0o755)
                res = run_suite_in_offline_oci(
                    MultilingualSuiteConfig(
                        ecosystem="posix",
                        image=DEFAULT_IMAGE,
                        command=("/bin/sh", f"/work/{script.name}"),
                        timeout_sec=25.0,
                        cleanup_timeout_sec=30.0,
                        memory_limit="16m",
                        memory_swap="16m",
                        inspect_exit_state=True,
                    ),
                    ws,
                )
                container_names.append(res.container_name)
                assert res.verdict == "UNDETERMINED", (label, res)
                assert res.cli_exit_code == 3, (label, res)
                assert res.runner_fault_kind == "container_oom", (label, res)
                assert res.oom_killed is True, (label, res)
                assert res.cleanup_failed is False, (label, res)

            ps = subprocess.run(
                [runtime_bin, "ps", "-a", "--format", "{{.Names}}"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=True,
            )
            names = set(ps.stdout.splitlines())
            for cname in container_names:
                assert cname not in names, f"Container leaked: {cname}"

    def test_live_missing_command_returns_launch_failed_exit_3(self) -> None:
        _, runtime_bin = detect_runtime()
        with tempfile.TemporaryDirectory(prefix="proofrig-ml-missing-cmd-") as tmp:
            res = run_suite_in_offline_oci(
                MultilingualSuiteConfig(
                    ecosystem="posix",
                    image=DEFAULT_IMAGE,
                    command=("/nonexistent-proofrig-binary",),
                    timeout_sec=20.0,
                ),
                Path(tmp),
            )
            assert res.verdict == "UNDETERMINED", res
            assert res.cli_exit_code == 3, res
            assert res.runner_fault_kind == "launch_failed", res
            assert res.cleanup_failed is False, res

            ps = subprocess.run(
                [runtime_bin, "ps", "-a", "--format", "{{.Names}}"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=True,
            )
            assert res.container_name not in set(ps.stdout.splitlines())


if __name__ == "__main__":
    unittest.main()
