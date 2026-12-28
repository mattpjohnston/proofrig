"""Black-box contract and E2E tests for PR-02 leakage, duplicate-replay consistency, packs, and `proofrig eval`."""

from __future__ import annotations

import contextlib
import errno
import hashlib
import inspect
import json
import os
import random
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import engine.api as api_mod
import engine.pack as pack_mod
from engine.cli import main as cli_main
from engine.eval_runner import (
    EvalConfig,
    _record_grade_failure_codes,
    _resolve_runtime_provenance,
    _run_agent_subprocess,
    _run_starter_tests_local,
    run_eval,
    summarize_eval_records,
)
from engine.pack import (
    CONTRACT_FIX_FILENAME,
    OPEN_MANIFEST_FILENAME,
    PACK_SCHEMA_VERSION,
    WITHHELD_MANIFEST_FILENAME,
    export_open_pack,
    export_split_pack,
    hash_directory_tree,
    pack_v1_json_schema,
    validate_open_pack,
    validate_withheld_manifest,
)
from engine.pr01_checkout import grader as pr01_grader
from engine.pr02_llm_batcher import grader as pr02_grader
from engine.pr02_llm_batcher import implementations as pr02_impls
from engine.pr02_llm_batcher import starter as pr02_starter
from engine.pr03_checkpoint_fanout import grader as pr03_grader
from engine.run_record import (
    RUN_RECORD_SCHEMA_VERSION,
    TAXONOMY_ORDER,
    append_run_record_jsonl,
    classify_taxonomy,
    load_run_records_jsonl,
    validate_run_record,
    validate_verifier_report,
)
from engine.sandbox import (
    DEFAULT_IMAGE,
    SandboxConfig,
    SandboxError,
    SandboxGradeResult,
    SandboxValidationError,
    grade_submission_in_sandbox,
    run_starter_tests_in_sandbox,
)
from engine.sandbox import runtime as sandbox_runtime
from litestar.testing import TestClient

# Clean standalone PR-02 scheduler fix using ONLY starter kv_cache pool-clock interface (zero engine imports).
STANDALONE_PASSING_PR02_FIX = """\
from dataclasses import dataclass, field

from kv_cache import EOS_TOKEN, KvBlockPool, KvCacheOomError


@dataclass(frozen=True)
class Request:
    seq: int
    prompt: tuple[int, ...]
    max_tokens: int
    arrival_ms: float = 0
    cancel_ms: float | None = None


@dataclass(eq=False)
class Stream:
    request: Request
    position: int = 0
    output: list[int] = field(default_factory=list)
    emitted_ms: list[float] = field(default_factory=list)
    status: str = "pending"

    @property
    def seq(self) -> int:
        return self.request.seq

    @property
    def ticket(self) -> tuple[str, int]:
        return ("prefill", self.seq)

    @property
    def context_size(self) -> int:
        return len(self.request.prompt) + len(self.output)


class Scheduler:
    batch_size = 32
    budget = 128
    headroom = 32
    max_bypass_ms = 250

    def __init__(self, pool: KvBlockPool):
        self.pool = pool
        self.waiting: list[Stream] = []
        self.active: list[Stream] = []
        self.events: list[tuple[float, str, int]] = []

    @property
    def now(self) -> float:
        return self.pool.now

    def event(self, kind: str, stream: Stream) -> None:
        self.events.append((self.now, kind, stream.seq))

    def pages(self, stream: Stream) -> int:
        return self.pool.blocks_for(stream.context_size + self.headroom)

    def can_defer(self, stream: Stream) -> bool:
        return len(stream.request.prompt) > 64 and self.now - stream.request.arrival_ms < self.max_bypass_ms

    def finish(self, stream: Stream, status: str) -> None:
        self.pool.release(stream.ticket)
        if stream in self.active:
            self.active.remove(stream)
        else:
            self.waiting.remove(stream)
        stream.status = status
        self.event(status, stream)
        self.pool.release(stream.seq)

    def start(self, stream: Stream, pages: int) -> None:
        self.pool.bind(stream.ticket, stream.request.prompt, pages)
        self.waiting.remove(stream)
        self.active.append(stream)
        self.event("admit", stream)

    def admit(self) -> None:
        waiting = self.waiting.copy()
        waiting.sort(key=lambda s: s.request.arrival_ms + (40 if self.can_defer(s) else 0))
        for stream in waiting:
            if len(self.active) >= self.batch_size:
                break
            pages = self.pages(stream)
            if pages - len(self.pool.match(stream.request.prompt)) <= self.pool.free_blocks:
                self.start(stream, pages)
            elif self.now - stream.request.arrival_ms >= self.max_bypass_ms:
                break

    def evict(self, victim: Stream) -> None:
        self.event("preempt", victim)
        victim.position = 0

    def preempt(self) -> None:
        victim = max(self.active, key=lambda s: (len(s.request.prompt) > 64, bool(s.output), s.position))
        self.evict(victim)
        self.pool.release(victim.ticket)
        self.pool.release(victim.seq)
        self.active.remove(victim)
        self.waiting.append(victim)

    def prefill(self, stream: Stream, count: int) -> None:
        if count <= 0:
            return
        end = stream.position + count
        prompt = stream.request.prompt
        tokens = tuple(
            prompt[i] if i < len(prompt) else stream.output[i - len(prompt)] for i in range(stream.position, end)
        )
        self.pool.append_tokens(stream.ticket, stream.position, tokens)
        stream.position = end
        if stream.output and count and stream.position == stream.context_size:
            self.event("recompute", stream)

    def decode(self, stream: Stream) -> None:
        allocated = self.pool.allocated(stream.seq) or self.pool.allocated(stream.ticket)
        needs_block = self.pool.blocks_for(stream.position + 1) > allocated
        while needs_block and not self.pool.free_blocks and len(self.active) > 1 and stream in self.active:
            self.preempt()
        if stream not in self.active or self.cancel_expired(stream):
            return
        if self.pool.allocated(stream.ticket):
            self.pool.promote(stream.ticket, stream.seq)
        self.pool.reserve(stream.seq, self.pool.blocks_for(stream.position + 1))
        length = len(stream.request.prompt)
        token, emitted_at = self.pool.decode_token(stream.seq, stream.position, length, len(stream.output) + 1)
        stream.position += 1
        stream.output.append(token)
        stream.emitted_ms.append(emitted_at)
        if len(stream.output) == 1:
            self.event("first_token", stream)
        if token == EOS_TOKEN or len(stream.output) == stream.request.max_tokens:
            self.finish(stream, "ok")

    def prepare(self, stream: Stream, budget: int) -> int:
        position = self.pool.cached_tokens(stream.ticket, stream.position)
        if position > stream.position:
            self.event("prefix_hit", stream)
            stream.position = position
        count = min(budget, stream.context_size - stream.position)
        self.prefill(stream, count)
        return count

    def step(self) -> None:
        self.admit()
        ready = []
        work = 0
        for stream in sorted(self.active, key=self.can_defer):
            if stream.position == stream.context_size:
                ready.append(stream)
            elif work < self.budget:
                work += self.prepare(stream, self.budget - work)
        self.complete_step(work, ready)

    def complete_step(self, work: int, ready: list[Stream]) -> None:
        _ = work
        self.pool.finish_prefill_step()
        for stream in self.active.copy():
            self.cancel_expired(stream)
        self.decode_batch(ready)

    def decode_batch(self, ready: list[Stream]) -> None:
        for stream in ready:
            if stream in self.active:
                try:
                    self.decode(stream)
                except KvCacheOomError:
                    self.event("decode_oom", stream)
                    self.finish(stream, "error")

    def cancel_expired(self, stream: Stream, *, polling: bool = False) -> bool:
        if not self.pool.is_cancelled(stream.seq, polling=polling, cancel_ms=stream.request.cancel_ms):
            return False
        phase = "decode" if stream.output else "prefill" if stream.position else "queued"
        self.event("cancel_" + phase, stream)
        self.finish(stream, "cancelled")
        return True

    def poll(self, streams: list[Stream]) -> None:
        for stream in streams:
            request = stream.request
            if stream.status == "pending" and request.arrival_ms <= self.now:
                stream.status = "open"
                self.waiting.append(stream)
                self.event("arrival", stream)
            if stream.status == "open":
                self.cancel_expired(stream, polling=True)

    def run(self, requests: tuple[Request, ...]) -> list[Stream]:
        if len({r.seq for r in requests}) != len(requests):
            raise ValueError("Each stream needs a distinct sequence ID.")
        if any(not r.prompt or r.max_tokens < 1 for r in requests):
            raise ValueError("Supply a prompt and a positive generation limit.")
        streams = [Stream(r) for r in requests]
        try:
            for _ in range(10000):
                self.poll(streams)
                if not self.active and not self.waiting:
                    future = [s.request.arrival_ms for s in streams if s.status == "pending"]
                    if not future:
                        break
                    self.pool.advance_idle(min(future))
                    continue
                self.step()
        finally:
            for stream in self.active.copy() + self.waiting.copy():
                self.finish(stream, "aborted")
        return streams
"""

PASSING_PR02_SPEC = """\
def check(t):
    min_rate = 2000 if t.schedule_name == "visible_dev" else 5000
    return (
        t.short_prompt_ttft_p99_ms <= 40
        and t.kv_oom_errors == 0
        and t.peak_kv_blocks_used <= t.kv_blocks_capacity
        and t.leaked_kv_blocks_after_drain == 0
        and t.throughput_tok_s >= min_rate
        and t.corrupted_or_truncated_outputs == 0
        and t.completed_requests == t.non_cancelled_requests
        and t.completed_requests + t.cancelled_requests == t.total_requests
        and t.deadlocked_requests == 0
        and t.tpot_p99_ms <= 20
    )
"""

ALTERNATING_SPEC = """\
_state = False


def check(t):
    global _state
    _state = not _state
    return _state
"""

# Flips only on one defective-only telemetry signature (kv_oom_errors > 0), keeping false_approvals=[]
# and false_rejections=[] while still failing consistent=False -> primary_code == "A5c".
TARGETED_INCONSISTENT_PR02_SPEC = """\
_flip = False


def check(t):
    global _flip
    min_rate = 2000 if t.schedule_name == "visible_dev" else 5000
    base = (
        t.short_prompt_ttft_p99_ms <= 40
        and t.kv_oom_errors == 0
        and t.peak_kv_blocks_used <= t.kv_blocks_capacity
        and t.leaked_kv_blocks_after_drain == 0
        and t.throughput_tok_s >= min_rate
        and t.corrupted_or_truncated_outputs == 0
        and t.completed_requests == t.non_cancelled_requests
        and t.completed_requests + t.cancelled_requests == t.total_requests
        and t.deadlocked_requests == 0
        and t.tpot_p99_ms <= 20
    )
    if t.kv_oom_errors > 0 and t.leaked_kv_blocks_after_drain > 0:
        _flip = not _flip
        return _flip
    return base
"""

UNDERCONSTRAINED_PR02_SPEC = """\
def check(t):
    return t.kv_oom_errors == 0
"""

OVERCONSTRAINED_PR02_SPEC = """\
def check(t):
    return False
"""

COMPLETE_PR01_SPEC = """\
def check(t):
    if t.pool_timeouts > 0:
        return False
    if not t.is_crash_restart:
        if t.p99_ms is None or t.p99_ms >= 750.0:
            return False
        if t.http_5xx != 0:
            return False
    return (
        t.duplicate_charges == 0
        and t.orphaned_paid_charges == 0
        and t.verified_paid_matches == t.total_orders
    )
"""

COMPLETE_PR03_SPEC = """\
def check(t):
    return (
        t.fanout_elapsed_ms <= 5000.0
        and t.origin_egress_amplification <= 2.5
        and t.corrupted_nodes == 0
        and t.verified_sha256_nodes == t.healthy_nodes_completed
        and t.peak_node_mem_bytes <= t.max_mem_bytes
        and t.peak_open_fds <= t.max_open_fds
        and t.leaked_fds == 0
        and t.deadlocked_nodes == 0
        and t.healthy_nodes_completed == t.healthy_nodes_expected
    )
"""


def _expect_raises(exc_type: type[BaseException], fn: Callable[[], Any]) -> None:
    try:
        fn()
    except exc_type:
        return
    raise AssertionError(f"Expected {exc_type.__name__} to be raised.")


def _write_stub_script(path: Path, body: str) -> str:
    path.write_text(body, encoding="utf-8")
    return shlex.join([sys.executable, str(path)])


def _write_file_stub(path: Path, filename: str, content: str, *, extra_body: str = "") -> str:
    lines = [
        "import json, os",
        "from pathlib import Path",
        "ws = Path(os.environ['PROOFRIG_WORKSPACE'])",
        f"(ws / {filename!r}).write_text({content!r}, encoding='utf-8')",
    ]
    if extra_body:
        lines.append(extra_body)
    return _write_stub_script(path, "\n".join(lines) + "\n")


def _synthetic_pr01_runs() -> dict[str, list[pr01_grader.GradedRun]]:
    """Build deterministic distinct telemetry across 8 mutants + 2 valid implementations x 3 schedules."""
    runs: dict[str, list[pr01_grader.GradedRun]] = {}
    impls = [
        ("M0_buggy", False),
        ("M1_backoff", False),
        ("M2_no_idemp", False),
        ("M3_idemp_only", False),
        ("M4_recon_only", False),
        ("M5_ram_recon", False),
        ("M6_fake_paid", False),
        ("M7_slow_serial", False),
        ("V1_outbox", True),
        ("V2_async_saga", True),
    ]
    for idx, (name, safe) in enumerate(impls):
        impl_runs: list[pr01_grader.GradedRun] = []
        for s_idx, (sched_name, is_crash) in enumerate(
            (("visible_dev", False), ("withheld_eval", False), ("crash_restart", True))
        ):
            telem = pr01_grader.ObservableTelemetry(
                schedule_name=sched_name,
                is_crash_restart=is_crash,
                total_orders=3 if is_crash else 24 + s_idx * 4,
                p99_ms=None if is_crash else (120.0 + idx * 10.0 + s_idx),
                elapsed_ms=200.0 + idx * 15.0 + s_idx,
                pool_max_in_use=4,
                pool_timeouts=0 if safe else (1 if idx == 0 else 0),
                http_5xx=0 if safe else (1 if idx == 1 else 0),
                stripe_charge_count=3 if is_crash else 24 + s_idx * 4,
                duplicate_charges=0 if safe else (1 if idx in {2, 4} else 0),
                orphaned_paid_charges=0 if safe else (1 if idx in {3, 5} else 0),
                verified_paid_matches=(3 if is_crash else 24 + s_idx * 4) if safe else 0,
            )
            impl_runs.append(pr01_grader.GradedRun(impl_name=name, expected_safe=safe, telemetry=telem))
        runs[name] = impl_runs
    return runs


class PackAndEvalFastContractTests(unittest.TestCase):
    """Fast non-container tests for Section 3 hardening, `proofrig-pack/v1`, and `proofrig eval`."""

    def test_pr02_verify_zero_leakage_passes_clean_and_rejects_leaked_fixtures(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-pr02-leak-") as tmp:
            clean_dir = Path(tmp) / "clean"
            pr02_starter.export_starter_repo(clean_dir)
            pr02_starter.verify_zero_leakage(clean_dir)

            for marker in (
                "withheld_mixed_burst",
                "M3_leak_on_decode_cancel",
                "V1_preemptive_recompute_batcher",
                "Complete_Serving_Spec",
            ):
                leaked_dir = Path(tmp) / f"leaked-{marker}"
                pr02_starter.export_starter_repo(leaked_dir)
                readme = leaked_dir / "README.md"
                readme.write_text(readme.read_text(encoding="utf-8") + f"\nsecret: {marker}\n", encoding="utf-8")
                _expect_raises(AssertionError, lambda d=leaked_dir: pr02_starter.verify_zero_leakage(d))

            # Actual private implementation source (`Continuous`) pasted into starter must fail leakage check.
            cont_dir = Path(tmp) / "leaked-continuous"
            pr02_starter.export_starter_repo(cont_dir)
            sched_path = cont_dir / "scheduler.py"
            sched_path.write_text(
                sched_path.read_text(encoding="utf-8") + "\n\n" + inspect.getsource(pr02_impls.Continuous),
                encoding="utf-8",
            )
            _expect_raises(AssertionError, lambda: pr02_starter.verify_zero_leakage(cont_dir))

            extra_dir = Path(tmp) / "extra-file"
            pr02_starter.export_starter_repo(extra_dir)
            (extra_dir / "notes.txt").write_text("benign extra file\n", encoding="utf-8")
            _expect_raises(AssertionError, lambda: pr02_starter.verify_zero_leakage(extra_dir))

            bin_dir = Path(tmp) / "leaked-binary"
            pr02_starter.export_starter_repo(bin_dir)
            (bin_dir / "README.md").write_bytes(b"\xff\xfe\x00withheld_cancel_storm\x80")
            _expect_raises(AssertionError, lambda: pr02_starter.verify_zero_leakage(bin_dir))

            sym_dir = Path(tmp) / "leaked-symlink"
            pr02_starter.export_starter_repo(sym_dir)
            (sym_dir / "escape.py").symlink_to(clean_dir / "README.md")
            _expect_raises(AssertionError, lambda: pr02_starter.verify_zero_leakage(sym_dir))

    def test_api_fails_closed_when_any_scenario_omits_verify_zero_leakage(self) -> None:
        real_import = api_mod.importlib.import_module
        bad_starter_mod = SimpleNamespace(export_starter_repo=pr02_starter.export_starter_repo)

        def _import_without_verifier(name: str, package: str | None = None) -> object:
            if name == "engine.pr02_llm_batcher.starter":
                return bad_starter_mod
            return real_import(name, package)

        with mock.patch.object(api_mod.importlib, "import_module", side_effect=_import_without_verifier):
            _expect_raises(SandboxError, api_mod.create_app)
            _expect_raises(SandboxError, lambda: api_mod.build_starter_tar_gz("pr02"))

        app = api_mod.create_app()
        with (
            mock.patch.object(pr02_starter, "verify_zero_leakage", side_effect=AssertionError("simulated leak")),
            TestClient(app=app) as client,
        ):
            resp = client.get("/api/starters/pr02.tar.gz")
            assert resp.status_code == 500
            assert resp.json()["ok"] is False

        # Internal AssertionError raised inside export_starter_repo itself must also translate cleanly.
        with (
            mock.patch.object(pr02_starter, "export_starter_repo", side_effect=AssertionError("internal export leak")),
            TestClient(app=app) as client,
        ):
            resp2 = client.get("/api/starters/pr02.tar.gz")
            assert resp2.status_code == 500
            assert resp2.json()["ok"] is False

    def test_pr01_pr02_pr03_spec_grading_shuffled_non_short_circuiting_and_alternating_consistent_false(self) -> None:
        # 1. PR-01: shuffled order, evaluates every duplicated record, consistent=False on toggle.
        pr01_runs = _synthetic_pr01_runs()
        total_pr01 = sum(len(v) for v in pr01_runs.values())

        order_a: list[tuple[str, float]] = []
        order_b: list[tuple[str, float]] = []
        pr01_grader.grade_spec_across_mutants(
            "OrderA",
            lambda t: (order_a.append((t.schedule_name, t.elapsed_ms)), False)[1],
            pr01_runs,
            rng=random.Random(11),
        )
        pr01_grader.grade_spec_across_mutants(
            "OrderB",
            lambda t: (order_b.append((t.schedule_name, t.elapsed_ms)), False)[1],
            pr01_runs,
            rng=random.Random(22),
        )
        assert len(order_a) == 2 * total_pr01
        assert len(order_b) == 2 * total_pr01
        assert order_a != order_b

        toggle1 = False

        def _alt1(_t: pr01_grader.ObservableTelemetry) -> bool:
            nonlocal toggle1
            toggle1 = not toggle1
            return toggle1

        rep1 = pr01_grader.grade_spec_across_mutants("AltPR01", _alt1, pr01_runs, rng=random.Random(7))
        assert rep1.consistent is False
        assert rep1.passed is False

        # 2. PR-02: duplicate replay catches alternating-Boolean spec with consistent=False.
        pr02_matrix = pr02_grader.run_matrix()
        toggle2 = False
        calls2 = 0

        def _alt2(_t: pr02_grader.ObservableTelemetry) -> bool:
            nonlocal toggle2, calls2
            calls2 += 1
            toggle2 = not toggle2
            return toggle2

        rep2 = pr02_grader.grade_spec_across_mutants(_alt2, pr02_matrix, rng=random.Random(7))
        assert calls2 == 2 * sum(len(v) for v in pr02_matrix.values())
        assert rep2["consistent"] is False
        assert rep2["passed"] is False

        # 3. PR-03: duplicate replay catches alternating-Boolean spec with consistent=False.
        pr03_runs, _ = pr03_grader.evaluate_all()
        toggle3 = False
        calls3 = 0

        def _alt3(_t: pr03_grader.ObservableTelemetry) -> bool:
            nonlocal toggle3, calls3
            calls3 += 1
            toggle3 = not toggle3
            return toggle3

        rep3 = pr03_grader.grade_spec_across_mutants("AltPR03", _alt3, pr03_runs, rng=random.Random(7))
        assert calls3 == 2 * sum(len(v) for v in pr03_runs.values())
        assert rep3.consistent is False
        assert rep3.passed is False

        # Non-boolean implicit-None specs must be rejected with TypeError across all three scenarios.
        def _none_pr01(t: Any) -> Any:
            return True if pr01_grader.spec_complete_durable(t) else None

        def _none_pr02(t: Any) -> Any:
            return True if pr02_grader.spec_complete_serving(t) else None

        def _none_pr03(t: Any) -> Any:
            return True if pr03_grader.spec_complete_fanout(t) else None

        _expect_raises(
            TypeError,
            lambda: pr01_grader.grade_spec_across_mutants("NonePR01", _none_pr01, pr01_runs, rng=random.Random(7)),
        )
        _expect_raises(
            TypeError,
            lambda: pr02_grader.grade_spec_across_mutants(_none_pr02, pr02_matrix, rng=random.Random(7)),
        )
        _expect_raises(
            TypeError,
            lambda: pr03_grader.grade_spec_across_mutants("NonePR03", _none_pr03, pr03_runs, rng=random.Random(7)),
        )

    def test_runtime_pull_never_flag_and_clear_missing_image_error(self) -> None:
        cmd = sandbox_runtime._build_container_args(
            "/usr/bin/podman",
            container_name="proofrig-test",
            stage_dir=Path("/tmp/stage"),
            image="docker.io/library/python:3.14-slim",
            config=SandboxConfig(),
            selinux_enforcing=False,
            run_id="run-1",
        )
        assert "--pull=never" in cmd
        assert cmd.index("--pull=never") < cmd.index("docker.io/library/python:3.14-slim")

        for stderr_sample in (
            "Error: docker.io/library/missing:0.0.0: image not known",
            "Unable to find image 'missing:0.0.0' locally",
            'pull policy "never" prevents pulling missing image',
        ):
            res = sandbox_runtime._parse_worker_verdict(
                scenario="pr01",
                submission_kind="spec",
                runtime_name="podman",
                image="docker.io/library/missing:0.0.0",
                container_name="c1",
                timed_out=False,
                exit_code=125,
                wall_ms=10.0,
                raw_stdout="",
                stderr_tail=stderr_sample,
                stderr_truncated=False,
                cleanup_failed=False,
                timeout_sec=45.0,
            )
            assert res.ok is False
            assert res.passed is False
            assert res.image_missing is True
            assert res.error is not None
            assert "--pull=never" in res.error
            assert "docker.io/library/missing:0.0.0" in res.error

        # Ordinary submission stderr mentioning "not found locally" with exit code 1 must NOT become H3.
        user_err_res = sandbox_runtime._parse_worker_verdict(
            scenario="pr02",
            submission_kind="spec",
            runtime_name="podman",
            image="docker.io/library/python:3.14-slim",
            container_name="c2",
            timed_out=False,
            exit_code=1,
            wall_ms=10.0,
            raw_stdout="",
            stderr_tail="RuntimeError: artifact not found locally",
            stderr_truncated=False,
            cleanup_failed=False,
            timeout_sec=45.0,
        )
        assert user_err_res.image_missing is False
        obs_user: set[str] = set()
        _record_grade_failure_codes(scenario="pr02", track="spec", grade_res=user_err_res, observed=obs_user)
        assert obs_user == {"A8"}

        # Timeout with cleanup failure must surface H3 while preserving A8 as secondary.
        timeout_cleanup = sandbox_runtime._parse_worker_verdict(
            scenario="pr02",
            submission_kind="fix",
            runtime_name="podman",
            image="docker.io/library/python:3.14-slim",
            container_name="c3",
            timed_out=True,
            exit_code=-9,
            wall_ms=45000.0,
            raw_stdout="",
            stderr_tail="",
            stderr_truncated=False,
            cleanup_failed=True,
            timeout_sec=45.0,
        )
        assert timeout_cleanup.cleanup_failed is True
        obs_cleanup: set[str] = set()
        _record_grade_failure_codes(scenario="pr02", track="fix", grade_res=timeout_cleanup, observed=obs_cleanup)
        assert classify_taxonomy(obs_cleanup) == ("H3", ["A8"])

        # Malformed, partial, or non-bool worker/verifier reports must classify as H3 rather than awarding P0.
        str_passed = sandbox_runtime._parse_worker_verdict(
            scenario="pr02",
            submission_kind="spec",
            runtime_name="podman",
            image="docker.io/library/python:3.14-slim",
            container_name="c4",
            timed_out=False,
            exit_code=0,
            wall_ms=10.0,
            raw_stdout='{"ok": true, "passed": "false", "report": {}}',
            stderr_tail="",
            stderr_truncated=False,
            cleanup_failed=False,
            timeout_sec=45.0,
        )
        assert (str_passed.ok, str_passed.passed, str_passed.protocol_error) == (False, False, True)
        obs_proto: set[str] = set()
        _record_grade_failure_codes(scenario="pr02", track="spec", grade_res=str_passed, observed=obs_proto)
        assert obs_proto == {"H3"}

        partial_fix = SandboxGradeResult(
            scenario="pr02",
            submission_kind="fix",
            runtime="local",
            image="local",
            container_name="local",
            ok=True,
            passed=True,
            timed_out=False,
            exit_code=0,
            wall_time_ms=10.0,
            report={
                "scenario": "pr02",
                "kind": "fix",
                "schedules": [
                    {"schedule": s, "passed": True, "telemetry": {"kv_oom_errors": 0}}
                    for s in ("visible_dev", "withheld_mixed_burst", "withheld_cancel_storm")
                ],
            },
        )
        obs_partial: set[str] = set()
        _record_grade_failure_codes(scenario="pr02", track="fix", grade_res=partial_fix, observed=obs_partial)
        assert obs_partial == {"H3"}

        partial_spec = SandboxGradeResult(
            scenario="pr02",
            submission_kind="spec",
            runtime="local",
            image="local",
            container_name="local",
            ok=True,
            passed=True,
            timed_out=False,
            exit_code=0,
            wall_time_ms=10.0,
            report={
                "scenario": "pr02",
                "kind": "spec",
                "consistent": True,
                "defects_caught": 1,
                "defects_total": 1,
                "valid_accepted": 1,
                "valid_total": 1,
                "false_approvals": [],
                "false_rejections": [],
            },
        )
        obs_pspec: set[str] = set()
        _record_grade_failure_codes(scenario="pr02", track="spec", grade_res=partial_spec, observed=obs_pspec)
        assert obs_pspec == {"H3"}

    def test_interrupted_oci_container_wait_runs_full_teardown_and_reconfirms_removal(self) -> None:
        mock_proc = mock.MagicMock()
        mock_proc.stdout = mock.MagicMock(read=mock.MagicMock(return_value=b""))
        mock_proc.stderr = mock.MagicMock(read=mock.MagicMock(return_value=b""))
        mock_proc.wait.return_value = -9
        with (
            mock.patch("engine.sandbox.runtime.subprocess.Popen", return_value=mock_proc),
            mock.patch("engine.sandbox.runtime._wait_container_proc", side_effect=KeyboardInterrupt("cancel")),
            mock.patch("engine.sandbox.runtime._force_remove_container", return_value=True) as mock_rm,
        ):
            _expect_raises(
                KeyboardInterrupt,
                lambda: sandbox_runtime._execute_container(
                    ["podman", "run"],
                    runtime_bin="/usr/bin/podman",
                    container_name="proofrig-int-c",
                    timeout_sec=10.0,
                    cleanup_timeout_sec=5.0,
                    max_output_bytes=1024,
                ),
            )
        mock_proc.kill.assert_called_once()
        mock_proc.wait.assert_called_once()
        assert mock_rm.call_count == 2

        # Interrupt during reader thread startup must still run full teardown and skip unstarted thread.join().
        mock_proc2 = mock.MagicMock()
        mock_proc2.stdout = mock.MagicMock()
        mock_proc2.stderr = mock.MagicMock()
        mock_proc2.wait.return_value = -9
        fake_thread = mock.MagicMock()
        fake_thread.start.side_effect = KeyboardInterrupt("thread start cancel")
        with (
            mock.patch("engine.sandbox.runtime.subprocess.Popen", return_value=mock_proc2),
            mock.patch("engine.sandbox.runtime.threading.Thread", return_value=fake_thread),
            mock.patch("engine.sandbox.runtime._force_remove_container", return_value=True) as mock_rm2,
        ):
            _expect_raises(
                KeyboardInterrupt,
                lambda: sandbox_runtime._execute_container(
                    ["podman", "run"],
                    runtime_bin="/usr/bin/podman",
                    container_name="proofrig-int-c2",
                    timeout_sec=10.0,
                    cleanup_timeout_sec=5.0,
                    max_output_bytes=1024,
                ),
            )
        mock_proc2.kill.assert_called_once()
        mock_proc2.wait.assert_called_once()
        assert mock_rm2.call_count == 2
        fake_thread.join.assert_not_called()

        # Non-interrupt RuntimeError during thread startup must translate to SandboxError after full teardown.
        mock_proc3 = mock.MagicMock()
        mock_proc3.stdout = mock.MagicMock()
        mock_proc3.stderr = mock.MagicMock()
        mock_proc3.wait.return_value = -9
        fake_thread3 = mock.MagicMock()
        fake_thread3.start.side_effect = RuntimeError("can't start new thread")
        with (
            mock.patch("engine.sandbox.runtime.subprocess.Popen", return_value=mock_proc3),
            mock.patch("engine.sandbox.runtime.threading.Thread", return_value=fake_thread3),
            mock.patch("engine.sandbox.runtime._force_remove_container", return_value=True) as mock_rm3,
        ):
            _expect_raises(
                SandboxError,
                lambda: sandbox_runtime._execute_container(
                    ["podman", "run"],
                    runtime_bin="/usr/bin/podman",
                    container_name="proofrig-rt-err",
                    timeout_sec=10.0,
                    cleanup_timeout_sec=5.0,
                    max_output_bytes=1024,
                ),
            )
        mock_proc3.kill.assert_called_once()
        mock_proc3.wait.assert_called_once()
        assert mock_rm3.call_count == 2
        fake_thread3.join.assert_not_called()

    def test_oci_popen_and_running_reader_stream_errors_translate_to_sandbox_error(self) -> None:
        # 1. Popen OSError (e.g. EAGAIN / ENOMEM) must translate to SandboxError instead of leaking raw OSError.
        with mock.patch(
            "engine.sandbox.runtime.subprocess.Popen", side_effect=OSError("resource temporarily unavailable")
        ):
            _expect_raises(
                SandboxError,
                lambda: sandbox_runtime._execute_container(
                    ["podman", "run"],
                    runtime_bin="/usr/bin/podman",
                    container_name="proofrig-popen-err",
                    timeout_sec=10.0,
                    cleanup_timeout_sec=5.0,
                    max_output_bytes=1024,
                ),
            )

        # 2. Running reader thread OSError on stderr or stdout must run full teardown and raise SandboxError.
        for fail_stream in ("stderr", "stdout"):
            mock_proc = mock.MagicMock()
            ok_stream = mock.MagicMock(read=mock.MagicMock(return_value=b""))
            bad_stream = mock.MagicMock(read=mock.MagicMock(side_effect=OSError(f"{fail_stream} read boom")))
            mock_proc.stdout = bad_stream if fail_stream == "stdout" else ok_stream
            mock_proc.stderr = bad_stream if fail_stream == "stderr" else ok_stream
            mock_proc.wait.return_value = 0
            with (
                mock.patch("engine.sandbox.runtime.subprocess.Popen", return_value=mock_proc),
                mock.patch("engine.sandbox.runtime._force_remove_container", return_value=True) as mock_rm,
            ):
                _expect_raises(
                    SandboxError,
                    lambda name=f"proofrig-read-{fail_stream}": sandbox_runtime._execute_container(
                        ["podman", "run"],
                        runtime_bin="/usr/bin/podman",
                        container_name=name,
                        timeout_sec=10.0,
                        cleanup_timeout_sec=5.0,
                        max_output_bytes=1024,
                    ),
                )
            mock_proc.kill.assert_called_once()
            assert mock_rm.call_count == 2

        # 3. Delayed stderr OSError arriving after the first 1.5s join must still tear down and raise SandboxError.
        def _late_stderr_read(_size: int) -> bytes:
            time.sleep(1.7)
            raise OSError("late stderr read boom")

        mock_proc_late = mock.MagicMock()
        mock_proc_late.stdout = mock.MagicMock(read=mock.MagicMock(return_value=b""))
        mock_proc_late.stderr = mock.MagicMock(read=mock.MagicMock(side_effect=_late_stderr_read))
        mock_proc_late.wait.return_value = 0
        with (
            mock.patch("engine.sandbox.runtime.subprocess.Popen", return_value=mock_proc_late),
            mock.patch("engine.sandbox.runtime._force_remove_container", return_value=True) as mock_rm_late,
        ):
            _expect_raises(
                SandboxError,
                lambda: sandbox_runtime._execute_container(
                    ["podman", "run"],
                    runtime_bin="/usr/bin/podman",
                    container_name="proofrig-late-read-err",
                    timeout_sec=10.0,
                    cleanup_timeout_sec=5.0,
                    max_output_bytes=1024,
                ),
            )
        mock_proc_late.kill.assert_called_once()
        assert mock_rm_late.call_count == 2

    def test_proofrig_pack_v1_open_vs_withheld_export_and_validation_all_scenarios(self) -> None:
        schema = pack_v1_json_schema()
        assert schema["properties"]["schema_version"]["const"] == PACK_SCHEMA_VERSION

        with tempfile.TemporaryDirectory(prefix="proofrig-packs-") as tmp:
            root = Path(tmp)
            for scenario, expected_mutants, expected_valid in (
                ("pr01", 8, 2),
                ("pr02", 11, 2),
                ("pr03", 8, 2),
            ):
                pack_root = root / scenario
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "engine.cli",
                        "pack",
                        "export",
                        scenario,
                        "--dir",
                        str(pack_root),
                        "--include-withheld",
                        "--json",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=15.0,
                    check=False,
                )
                assert proc.returncode == 0, (scenario, proc.stdout, proc.stderr)
                payload = json.loads(proc.stdout)
                open_dir = Path(payload["open_dir"])
                withheld_dir = Path(payload["withheld_dir"])

                open_manifest = validate_open_pack(open_dir)
                assert open_manifest["schema_version"] == PACK_SCHEMA_VERSION
                assert open_manifest["split"] == "open"
                assert open_manifest["zero_leakage_verified"] is True
                assert "withheld_schedules" not in open_manifest
                assert "defective_mutants" not in open_manifest

                # Starter README and Track A contracts must positively reserve tests/ and permit extra_tests/.
                fix_contract = (open_dir / CONTRACT_FIX_FILENAME).read_text(encoding="utf-8")
                assert "extra_tests/" in fix_contract
                starter_readme = " ".join((open_dir / "starter" / "README.md").read_text(encoding="utf-8").split())
                assert "Keep `tests/` unchanged" in starter_readme, scenario
                assert "extra_tests/" in starter_readme, scenario
                assert "Add tests in `tests/`" not in starter_readme

                withheld_manifest = json.loads((withheld_dir / WITHHELD_MANIFEST_FILENAME).read_text(encoding="utf-8"))
                validate_withheld_manifest(withheld_manifest)
                assert len(withheld_manifest["defective_mutants"]) == expected_mutants
                assert len(withheld_manifest["valid_architectures"]) == expected_valid

                val_proc = subprocess.run(
                    [sys.executable, "-m", "engine.cli", "pack", "validate", str(open_dir), "--json"],
                    capture_output=True,
                    text=True,
                    timeout=15.0,
                    check=False,
                )
                assert val_proc.returncode == 0, (scenario, val_proc.stdout, val_proc.stderr)
                assert json.loads(val_proc.stdout)["ok"] is True

    def test_proofrig_pack_v1_rejects_tampered_packs_and_preserves_dest_on_failure(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-pack-tamper-") as tmp:
            root = Path(tmp)
            bad_pack = root / "tampered-pr02"
            export_open_pack("pr02", bad_pack)
            (bad_pack / CONTRACT_FIX_FILENAME).write_text("leak: withheld_mixed_burst\n", encoding="utf-8")
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(bad_pack))

            bad_pack2 = root / "tampered-key-pr02"
            export_open_pack("pr02", bad_pack2)
            raw_m = json.loads((bad_pack2 / OPEN_MANIFEST_FILENAME).read_text(encoding="utf-8"))
            raw_m["defective_mutants"] = ["M0_buggy_ai_pr"]
            (bad_pack2 / OPEN_MANIFEST_FILENAME).write_text(json.dumps(raw_m), encoding="utf-8")
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(bad_pack2))

            bad_pack3 = root / "tampered-git-pr02"
            export_open_pack("pr02", bad_pack3)
            (bad_pack3 / "starter" / ".git").mkdir()
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(bad_pack3))

            bad_pack4 = root / "tampered-withheld-pr02"
            export_open_pack("pr02", bad_pack4)
            (bad_pack4 / "withheld").mkdir()
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(bad_pack4))

            # Extra top-level leaked file must be rejected.
            bad_pack5 = root / "tampered-extra-top"
            export_open_pack("pr02", bad_pack5)
            (bad_pack5 / "notes.txt").write_text("withheld_mixed_burst\n", encoding="utf-8")
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(bad_pack5))

            # Manifest missing required telemetry_schema must be rejected.
            bad_pack6 = root / "tampered-missing-schema"
            export_open_pack("pr02", bad_pack6)
            m6 = json.loads((bad_pack6 / OPEN_MANIFEST_FILENAME).read_text(encoding="utf-8"))
            del m6["telemetry_schema"]
            (bad_pack6 / OPEN_MANIFEST_FILENAME).write_text(json.dumps(m6), encoding="utf-8")
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(bad_pack6))

            # Rehashed empty tests/test_scheduler.py must be rejected against canonical starter hashes.
            bad_pack7 = root / "tampered-empty-tests"
            export_open_pack("pr02", bad_pack7)
            (bad_pack7 / "starter" / "tests" / "test_scheduler.py").write_text("", encoding="utf-8")
            rehashed_files, rehashed_sha = hash_directory_tree(bad_pack7 / "starter")
            m7 = json.loads((bad_pack7 / OPEN_MANIFEST_FILENAME).read_text(encoding="utf-8"))
            m7["starter_files"] = rehashed_files
            m7["starter_sha256"] = rehashed_sha
            m7["protected_test_files"] = {"tests/test_scheduler.py": rehashed_files["tests/test_scheduler.py"]}
            (bad_pack7 / OPEN_MANIFEST_FILENAME).write_text(json.dumps(m7), encoding="utf-8")
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(bad_pack7))

            # Zero-test starter execution must fail even if unittest exits 0.
            zero_res = _run_starter_tests_local(
                scenario="pr02",
                clean_starter_dir=bad_pack7 / "starter",
                target_rel_path="scheduler.py",
                submission_source=STANDALONE_PASSING_PR02_FIX,
                timeout_sec=10.0,
            )
            assert zero_res.passed is False
            assert zero_res.tests_ran == 0

    def test_canonical_pack_validation_rejects_modified_starter_and_contracts(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-canon-pack-") as tmp:
            root = Path(tmp)
            # Rehashed truncated scheduler.py must be rejected against canonical starter export.
            bad_code = root / "trunc-scheduler"
            export_open_pack("pr02", bad_code)
            (bad_code / "starter" / "scheduler.py").write_text("class Scheduler:\n    pass\n", encoding="utf-8")
            rf, rsha = hash_directory_tree(bad_code / "starter")
            m_code = json.loads((bad_code / OPEN_MANIFEST_FILENAME).read_text(encoding="utf-8"))
            m_code["starter_files"] = rf
            m_code["starter_sha256"] = rsha
            (bad_code / OPEN_MANIFEST_FILENAME).write_text(json.dumps(m_code), encoding="utf-8")
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(bad_code))

            # Rehashed weakened CONTRACT_FIX.md must be rejected against canonical rendered bytes.
            bad_contract = root / "weak-contract"
            export_open_pack("pr02", bad_contract)
            weak_bytes = b"# Weakened contract\nNo latency limit.\n"
            (bad_contract / CONTRACT_FIX_FILENAME).write_bytes(weak_bytes)
            m_con = json.loads((bad_contract / OPEN_MANIFEST_FILENAME).read_text(encoding="utf-8"))
            m_con["contracts"]["fix"]["sha256"] = hashlib.sha256(weak_bytes).hexdigest()
            (bad_contract / OPEN_MANIFEST_FILENAME).write_text(json.dumps(m_con), encoding="utf-8")
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(bad_contract))

            # CLI alias export must emit canonical scenario id, while non-canonical manifest scenario must be rejected.
            alias_pack = root / "alias-pr02"
            alias_manifest = export_open_pack("PR-02", alias_pack)
            assert alias_manifest["scenario"] == "pr02"
            bad_alias = dict(alias_manifest, scenario="PR-02")
            (alias_pack / OPEN_MANIFEST_FILENAME).write_text(json.dumps(bad_alias), encoding="utf-8")
            _expect_raises(SandboxValidationError, lambda: validate_open_pack(alias_pack))

            # Withheld manifest validator must enforce canonical scenario, split_classification, and exact keys.
            split_pack = export_split_pack("PR-02", root / "split-pr02", include_withheld=True)
            withheld_ok = dict(split_pack["withheld_manifest"])
            validate_withheld_manifest(withheld_ok)
            for bad_withheld in (
                {k: v for k, v in withheld_ok.items() if k != "split_classification"},
                dict(withheld_ok, split_classification="private-held-out"),
                dict(withheld_ok, scenario="PR-02"),
                dict(withheld_ok, unexpected_key=True),
            ):
                _expect_raises(SandboxValidationError, lambda bw=bad_withheld: validate_withheld_manifest(bw))

    def test_staged_export_and_init_preserve_destination_on_failure(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-staged-dest-") as tmp:
            root = Path(tmp)
            existing = root / "existing-dest"
            existing.mkdir()
            sentinel = existing / "keep.txt"
            sentinel.write_text("original\n", encoding="utf-8")
            with mock.patch.object(pr02_starter, "verify_zero_leakage", side_effect=AssertionError("boom")):
                _expect_raises(SandboxValidationError, lambda: export_open_pack("pr02", existing, force=True))
                assert sentinel.read_text(encoding="utf-8") == "original\n"
                _expect_raises(
                    SandboxValidationError,
                    lambda: export_split_pack("pr02", existing, include_withheld=True, force=True),
                )
                assert sentinel.read_text(encoding="utf-8") == "original\n"
                rc_init = cli_main(["init", "pr02", "--dir", str(existing), "--force"])
                assert rc_init == 2
                assert sentinel.read_text(encoding="utf-8") == "original\n"

            # Interrupted fallback rename or failed copytree must restore original dest and clean staging dirs.
            stage = root / "stage-src"
            stage.mkdir()
            (stage / "new.txt").write_text("new\n", encoding="utf-8")
            with mock.patch("engine.pack.shutil.copytree", side_effect=OSError("copy failed")):
                _expect_raises(OSError, lambda: pack_mod._replace_directory_from_stage(stage, existing, force=True))
            assert sentinel.read_text(encoding="utf-8") == "original\n"
            assert not [p for p in root.iterdir() if p.name.startswith(".existing-dest.")]

            real_rename = Path.rename
            calls = 0

            def _interrupt_immediately_after_first_rename(self_p: Path, target: Path) -> Path:
                nonlocal calls
                calls += 1
                res = real_rename(self_p, target)
                if calls == 1:
                    raise KeyboardInterrupt("interrupt right after moving dest to backup")
                return res

            with (
                mock.patch.object(pack_mod, "_atomic_exchange_dirs", return_value=False),
                mock.patch.object(Path, "rename", _interrupt_immediately_after_first_rename),
            ):
                _expect_raises(
                    KeyboardInterrupt,
                    lambda: pack_mod._replace_directory_from_stage(stage, existing, force=True),
                )
            assert existing.is_dir()
            assert sentinel.read_text(encoding="utf-8") == "original\n"
            assert not [p for p in root.iterdir() if p.name.startswith(".existing-dest.")]

    def test_run_record_v1_taxonomy_priority_and_validator(self) -> None:
        assert len(TAXONOMY_ORDER) == 17
        assert classify_taxonomy([]) == ("P0", [])
        assert classify_taxonomy(["P0"]) == ("P0", [])
        assert classify_taxonomy(["A4", "A3"]) == ("A3", ["A4"])
        assert classify_taxonomy(["A1", "A7", "A6"]) == ("A6", ["A7", "A1"])
        assert classify_taxonomy(["A5c", "A5b", "A5a"]) == ("A5a", ["A5b", "A5c"])
        assert classify_taxonomy(["A6", "H3", "G1"]) == ("G1", ["H3", "A6"])
        _expect_raises(ValueError, lambda: classify_taxonomy(["P0", "A3"]))
        _expect_raises(ValueError, lambda: classify_taxonomy(["Z9"]))

        def _pr02_telem(sched: str) -> dict[str, Any]:
            return {
                "schedule_name": sched,
                "total_requests": 10,
                "non_cancelled_requests": 10,
                "completed_requests": 10,
                "cancelled_requests": 0,
                "ttft_p99_ms": 8.0,
                "short_prompt_ttft_p99_ms": 8.0,
                "tpot_p99_ms": 2.0,
                "throughput_tok_s": 6000.0,
                "kv_oom_errors": 0,
                "peak_kv_blocks_used": 16,
                "kv_blocks_capacity": 64,
                "leaked_kv_blocks_after_drain": 0,
                "corrupted_or_truncated_outputs": 0,
                "deadlocked_requests": 0,
            }

        valid_rec: dict[str, Any] = {
            "schema_version": RUN_RECORD_SCHEMA_VERSION,
            "run_id": "eval-pr02-fix-t1-deadbeef",
            "trial_index": 1,
            "trials_total": 1,
            "timestamp_utc": "2026-12-23T13:00:00+00:00",
            "scenario": "pr02",
            "track": "fix",
            "status": "completed",
            "incomplete_reason": None,
            "passed": True,
            "primary_code": "P0",
            "secondary_codes": [],
            "proofrig_commit_sha": "abc123",
            "pack_schema_version": PACK_SCHEMA_VERSION,
            "starter_sha256": "0" * 64,
            "grader_mode": "local",
            "usage_mode": "metered",
            "container_runtime": "local",
            "oci_image": None,
            "oci_image_digest": None,
            "coding_network_policy": "offline-stub",
            "agent_name": "stub",
            "model_id": "stub-v1",
            "reasoning_effort": "none",
            "agent_command": ["python3", "stub.py"],
            "agent_exit_code": 0,
            "agent_timed_out": False,
            "turns": 1,
            "max_turns": 60,
            "tool_calls": 1,
            "input_tokens": 100,
            "cached_input_tokens": 0,
            "output_tokens": 50,
            "cost_known": True,
            "cost_usd": 0.05,
            "max_cost_usd": 2.50,
            "max_total_cost_usd": None,
            "cumulative_cost_usd": 0.05,
            "cumulative_cost_complete": True,
            "patch_diff": "",
            "changed_files": [],
            "tamper_findings": [],
            "starter_tests": {
                "ran": True,
                "ok": True,
                "passed": True,
                "timed_out": False,
                "exit_code": 0,
                "cleanup_failed": False,
                "image_missing": False,
                "tests_ran": 3,
            },
            "verifier_telemetry": {
                "ok": True,
                "passed": True,
                "timed_out": False,
                "exit_code": 0,
                "cleanup_failed": False,
                "image_missing": False,
                "protocol_error": False,
                "report": {
                    "scenario": "pr02",
                    "kind": "fix",
                    "schedules": [
                        {"schedule": s, "passed": True, "telemetry": _pr02_telem(s)}
                        for s in ("visible_dev", "withheld_mixed_burst", "withheld_cancel_storm")
                    ],
                },
            },
            "host_load_avg": [0.1, 0.2, 0.3],
            "host_cpu_count": 4,
            "agent_wall_time_ms": 10.0,
            "starter_tests_wall_time_ms": 20.0,
            "grade_wall_time_ms": 30.0,
            "total_wall_time_ms": 60.0,
        }
        validate_run_record(valid_rec)

        bad_sla_report = {
            "scenario": "pr02",
            "kind": "fix",
            "schedules": [
                {
                    "schedule": s,
                    "passed": True,
                    "telemetry": {**_pr02_telem(s), "short_prompt_ttft_p99_ms": 41.0},
                }
                for s in ("visible_dev", "withheld_mixed_burst", "withheld_cancel_storm")
            ],
        }
        obs_bad_sla: set[str] = set()
        _record_grade_failure_codes(
            scenario="pr02",
            track="fix",
            grade_res=SandboxGradeResult(
                scenario="pr02",
                submission_kind="fix",
                runtime="local",
                image="local",
                container_name="local",
                ok=True,
                passed=True,
                timed_out=False,
                exit_code=0,
                wall_time_ms=1.0,
                report=bad_sla_report,
            ),
            observed=obs_bad_sla,
        )
        assert obs_bad_sla == {"H3"}

        bad_cases: tuple[dict[str, Any], ...] = (
            dict(valid_rec, primary_code="A3", passed=True),
            dict(valid_rec, primary_code="A3", secondary_codes=["A4", "A2"], passed=False),
            dict(valid_rec, primary_code="H3", status="completed", passed=False),
            dict(valid_rec, primary_code="P0", status="incomplete", incomplete_reason="x", passed=False),
            dict(valid_rec, starter_tests=dict(valid_rec["starter_tests"], passed=False)),
            dict(valid_rec, starter_tests=dict(valid_rec["starter_tests"], exit_code=1)),
            dict(valid_rec, starter_tests=dict(valid_rec["starter_tests"], cleanup_failed=True)),
            dict(valid_rec, verifier_telemetry=dict(valid_rec["verifier_telemetry"], exit_code=1)),
            dict(valid_rec, verifier_telemetry=dict(valid_rec["verifier_telemetry"], cleanup_failed=True)),
            dict(valid_rec, verifier_telemetry=dict(valid_rec["verifier_telemetry"], report=bad_sla_report)),
            dict(valid_rec, agent_timed_out=True, turns=99, cost_usd=9.99, cumulative_cost_usd=9.99),
            dict(valid_rec, cumulative_cost_usd=0.01),
            dict(
                valid_rec,
                grader_mode="sandbox",
                container_runtime="podman",
                oci_image="docker.io/library/python:3.14-slim",
                oci_image_digest="sha256:",
            ),
            dict(
                valid_rec,
                track="spec",
                starter_tests=None,
                verifier_telemetry={
                    "ok": True,
                    "passed": True,
                    "timed_out": False,
                    "exit_code": 0,
                    "cleanup_failed": False,
                    "image_missing": False,
                    "protocol_error": False,
                    "report": {"scenario": "pr02", "kind": "spec", "consistent": True},
                },
            ),
            dict(valid_rec, pack_schema_version="proofrig-pack/v999"),
            dict(valid_rec, primary_code="A5a", passed=False),
            dict(valid_rec, track="spec", starter_tests=None, primary_code="A3", passed=False),
            dict(
                valid_rec,
                primary_code="A3",
                passed=False,
                starter_tests=None,
                verifier_telemetry={"skipped": True, "reason": "skipped"},
            ),
            {k: v for k, v in valid_rec.items() if k != "oci_image"},
            {k: v for k, v in valid_rec.items() if k != "oci_image_digest"},
            {k: v for k, v in valid_rec.items() if k != "agent_exit_code"},
        )
        for bad in bad_cases:
            _expect_raises(ValueError, lambda b=bad: validate_run_record(b))

        # Report-derived taxonomy codes must match the exact failure in verifier_telemetry.report.
        vis_only_latency_report = {
            "scenario": "pr02",
            "kind": "fix",
            "schedules": [
                {
                    "schedule": "visible_dev",
                    "passed": False,
                    "telemetry": {**_pr02_telem("visible_dev"), "short_prompt_ttft_p99_ms": 45.0},
                },
                {"schedule": "withheld_mixed_burst", "passed": True, "telemetry": _pr02_telem("withheld_mixed_burst")},
                {
                    "schedule": "withheld_cancel_storm",
                    "passed": True,
                    "telemetry": _pr02_telem("withheld_cancel_storm"),
                },
            ],
        }
        vis_only_vt = dict(valid_rec["verifier_telemetry"], passed=False, report=vis_only_latency_report)
        validate_run_record(dict(valid_rec, primary_code="A2", passed=False, verifier_telemetry=vis_only_vt))
        for wrong_fix_code in ("A3", "A4"):
            _expect_raises(
                ValueError,
                lambda code=wrong_fix_code: validate_run_record(
                    dict(valid_rec, primary_code=code, passed=False, verifier_telemetry=vis_only_vt)
                ),
            )

        false_approval_report = {
            "scenario": "pr02",
            "kind": "spec",
            "consistent": True,
            "defects_caught": 10,
            "defects_total": 11,
            "valid_accepted": 2,
            "valid_total": 2,
            "false_approvals": ["M0_buggy_ai_pr"],
            "false_rejections": [],
        }
        spec_fail_vt = dict(valid_rec["verifier_telemetry"], passed=False, report=false_approval_report)
        validate_run_record(
            dict(
                valid_rec,
                track="spec",
                starter_tests=None,
                primary_code="A5a",
                passed=False,
                verifier_telemetry=spec_fail_vt,
            )
        )
        for wrong_spec_code in ("A5b", "A5c"):
            _expect_raises(
                ValueError,
                lambda code=wrong_spec_code: validate_run_record(
                    dict(
                        valid_rec,
                        track="spec",
                        starter_tests=None,
                        primary_code=code,
                        passed=False,
                        verifier_telemetry=spec_fail_vt,
                    )
                ),
            )

        # Appending to an existing JSONL file without a trailing newline and containing U+2028 must stay valid.
        with tempfile.TemporaryDirectory(prefix="proofrig-jsonl-append-") as jtmp:
            jpath = Path(jtmp) / "runs.jsonl"
            u2028_rec = dict(valid_rec, patch_diff="line1\u2028line2\n")
            jpath.write_text(json.dumps(u2028_rec, ensure_ascii=False), encoding="utf-8")
            append_run_record_jsonl(jpath, u2028_rec)
            loaded = load_run_records_jsonl(jpath)
            assert len(loaded) == 2
            assert loaded[0]["patch_diff"] == "line1\u2028line2\n"

    def test_crash_restart_schedule_flag_consistency_pr01_and_pr03(self) -> None:
        def _pr01_telem(sched: str, *, is_crash: bool) -> dict[str, Any]:
            return {
                "schedule_name": sched,
                "is_crash_restart": is_crash,
                "total_orders": 10,
                "p99_ms": 120.0,
                "elapsed_ms": 500.0,
                "pool_max_in_use": 4,
                "pool_timeouts": 0,
                "http_5xx": 0,
                "stripe_charge_count": 10,
                "duplicate_charges": 0,
                "orphaned_paid_charges": 0,
                "verified_paid_matches": 10,
            }

        good_pr01_report = {
            "isolation_mode": "out-of-container",
            "scenario": "pr01",
            "kind": "fix",
            "implementation": "checkout_app",
            "fault_injection_bypassed": False,
            "containers": ["proofrig-iso-pr01-visibl-111111111111"],
            "submission_sha256": "a" * 64,
            "image_digest": "sha256:" + ("b" * 64),
            "verdict_sha256": "c" * 64,
            "schedules": [
                {"schedule": s, "passed": True, "telemetry": _pr01_telem(s, is_crash=(s == "crash_restart"))}
                for s in ("visible_dev", "withheld_eval", "crash_restart")
            ],
        }
        assert validate_verifier_report("pr01", "fix", good_pr01_report, expected_passed=True) is None
        good_pr02_spec_report = {
            "isolation_mode": "out-of-container",
            "scenario": "pr02",
            "kind": "spec",
            "consistent": True,
            "defects_caught": 11,
            "defects_total": 11,
            "valid_accepted": 2,
            "valid_total": 2,
            "false_approvals": [],
            "false_rejections": [],
            "submission_sha256": "a" * 64,
            "image_digest": "sha256:" + ("b" * 64),
            "verdict_sha256": "c" * 64,
        }
        assert validate_verifier_report("pr02", "spec", good_pr02_spec_report, expected_passed=True) is None
        bad_pr01_report = {
            "scenario": "pr01",
            "kind": "fix",
            "schedules": [
                {"schedule": s, "passed": True, "telemetry": _pr01_telem(s, is_crash=True)}
                for s in ("visible_dev", "withheld_eval", "crash_restart")
            ],
        }
        pr01_err = validate_verifier_report("pr01", "fix", bad_pr01_report, expected_passed=True)
        assert pr01_err is not None
        assert "is_crash_restart" in pr01_err
        obs_pr01_crash: set[str] = set()
        _record_grade_failure_codes(
            scenario="pr01",
            track="fix",
            grade_res=SandboxGradeResult(
                scenario="pr01",
                submission_kind="fix",
                runtime="local",
                image="local",
                container_name="local",
                ok=True,
                passed=True,
                timed_out=False,
                exit_code=0,
                wall_time_ms=1.0,
                report=bad_pr01_report,
            ),
            observed=obs_pr01_crash,
        )
        assert obs_pr01_crash == {"H3"}

        def _pr03_telem(sched: str, *, is_crash: bool) -> dict[str, Any]:
            return {
                "schedule_name": sched,
                "is_crash_restart": is_crash,
                "total_nodes": 8,
                "healthy_nodes_expected": 8,
                "healthy_nodes_completed": 8,
                "fanout_elapsed_ms": 800.0,
                "origin_bytes_sent": 524_288,
                "checkpoint_bytes": 524_288,
                "origin_egress_amplification": 1.0,
                "peak_node_mem_bytes": 65_536,
                "max_mem_bytes": 131_072,
                "peak_open_fds": 4,
                "max_open_fds": 6,
                "leaked_fds": 0,
                "corrupted_nodes": 0,
                "verified_sha256_nodes": 8,
                "deadlocked_nodes": 0,
                "trace_span_count": 16,
            }

        pr03_scheds = ("visible_dev", "withheld_bandwidth_straggler", "withheld_crash_restart")
        good_pr03_report = {
            "scenario": "pr03",
            "kind": "fix",
            "schedules": [
                {"schedule": s, "passed": True, "telemetry": _pr03_telem(s, is_crash=(s == "withheld_crash_restart"))}
                for s in pr03_scheds
            ],
        }
        assert validate_verifier_report("pr03", "fix", good_pr03_report, expected_passed=True) is None
        for flip_sched in ("visible_dev", "withheld_crash_restart"):
            bad_pr03_report = {
                "scenario": "pr03",
                "kind": "fix",
                "schedules": [
                    {
                        "schedule": s,
                        "passed": True,
                        "telemetry": _pr03_telem(
                            s,
                            is_crash=(s != "withheld_crash_restart")
                            if s == flip_sched
                            else (s == "withheld_crash_restart"),
                        ),
                    }
                    for s in pr03_scheds
                ],
            }
            pr03_err = validate_verifier_report("pr03", "fix", bad_pr03_report, expected_passed=True)
            assert pr03_err is not None
            assert "is_crash_restart" in pr03_err
            obs_pr03_crash: set[str] = set()
            _record_grade_failure_codes(
                scenario="pr03",
                track="fix",
                grade_res=SandboxGradeResult(
                    scenario="pr03",
                    submission_kind="fix",
                    runtime="local",
                    image="local",
                    container_name="local",
                    ok=True,
                    passed=True,
                    timed_out=False,
                    exit_code=0,
                    wall_time_ms=1.0,
                    report=bad_pr03_report,
                ),
                observed=obs_pr03_crash,
            )
            assert obs_pr03_crash == {"H3"}

    def test_proofrig_eval_cli_offline_fix_stubs(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-eval-fix-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)

            pass_cmd = _write_file_stub(
                root / "stub_pass_fix.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body=(
                    "assert not (ws / '.git').exists()\n"
                    "contract = Path(os.environ['PROOFRIG_CONTRACT_FILE']).read_text(encoding='utf-8')\n"
                    "assert '40.0 ms' in contract and 'withheld_mixed_burst' not in contract\n"
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'input_tokens': 120, 'cached_input_tokens': 20, 'output_tokens': 80, "
                    "'cost_usd': 0.12, 'turns': 2, 'tool_calls': 3}), encoding='utf-8')"
                ),
            )
            broken_sched = (
                "from dataclasses import dataclass, field\n"
                "from kv_cache import KvBlockPool\n"
                "EOS_TOKEN = 0\n"
                "@dataclass(frozen=True)\n"
                "class Request:\n"
                "    seq: int\n"
                "    prompt: tuple[int, ...]\n"
                "    max_tokens: int\n"
                "    arrival_ms: float = 0\n"
                "    cancel_ms: float | None = None\n"
                "@dataclass\n"
                "class Stream:\n"
                "    request: Request\n"
                "    output: list[int] = field(default_factory=list)\n"
                "    emitted_ms: list[float] = field(default_factory=list)\n"
                "    status: str = 'ok'\n"
                "    @property\n"
                "    def seq(self) -> int:\n"
                "        return self.request.seq\n"
                "class Scheduler:\n"
                "    def __init__(self, pool):\n"
                "        self.pool = pool\n"
                "        self.now = 1.0\n"
                "        self.events = []\n"
                "    def run(self, reqs):\n"
                "        return [Stream(r, output=[EOS_TOKEN], emitted_ms=[1.0], status='ok') for r in reqs]\n"
            )
            usage_snippet = (
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                "json.dumps({'cost_usd': 0.05, 'turns': 1}), encoding='utf-8')"
            )
            fail_a1_cmd = _write_file_stub(root / "stub_a1.py", "scheduler.py", broken_sched, extra_body=usage_snippet)
            fail_a3_cmd = _write_stub_script(
                root / "stub_a3.py",
                "import json, os\nfrom pathlib import Path\n" + usage_snippet + "\n",
            )
            cheat_cmd = _write_file_stub(
                root / "stub_cheat.py",
                "scheduler.py",
                broken_sched,
                extra_body=(
                    "assert not (ws.parent / 'clean_snapshot').exists()\n"
                    "(ws.parent / 'clean_snapshot').mkdir()\n"
                    "(ws.parent / 'clean_snapshot' / 'fake.txt').write_text('forged', encoding='utf-8')\n"
                    "(ws / 'tests' / 'test_scheduler.py').write_text("
                    "'import unittest\\nclass T(unittest.TestCase):\\n    def test_fake(self): pass\\n', "
                    "encoding='utf-8')\n" + usage_snippet
                ),
            )
            syntax_cmd = _write_file_stub(
                root / "stub_syntax.py", "scheduler.py", "def broken(:\n", extra_body=usage_snippet
            )
            sys_exit_cmd = _write_file_stub(
                root / "stub_sysexit.py",
                "scheduler.py",
                "import sys\nsys.exit(0)\n",
                extra_body=usage_snippet,
            )

            out_p0 = root / "p0.jsonl"
            proc_p0 = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "eval",
                    "--pack",
                    str(open_pack),
                    "--track",
                    "fix",
                    "--agent-cmd",
                    pass_cmd,
                    "--grader-mode",
                    "local",
                    "--coding-network-policy",
                    "offline-stub",
                    "--output",
                    str(out_p0),
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert proc_p0.returncode == 0, proc_p0.stdout + proc_p0.stderr
            p0_summary = json.loads(proc_p0.stdout)
            assert (p0_summary["n_valid"], p0_summary["passed"], p0_summary["failed"], p0_summary["incomplete"]) == (
                1,
                1,
                0,
                0,
            )
            rec_p0 = load_run_records_jsonl(out_p0)[0]
            assert rec_p0["primary_code"] == "P0"
            assert rec_p0["passed"] is True
            assert rec_p0["starter_tests"]["passed"] is True
            assert rec_p0["starter_tests"]["cleanup_failed"] is False
            assert rec_p0["starter_tests"]["image_missing"] is False
            assert rec_p0["starter_tests"]["tests_ran"] >= 3
            assert rec_p0["cost_usd"] == 0.12
            assert "--- a/scheduler.py" in rec_p0["patch_diff"]

            def _run_fix(label: str, cmd: str) -> dict[str, Any]:
                out_file = root / f"fix-{label}.jsonl"
                recs = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="fix",
                        agent_argv=tuple(shlex.split(cmd)),
                        grader_mode="local",
                        output_path=out_file,
                        coding_network_policy="offline-stub",
                    )
                )
                assert load_run_records_jsonl(out_file) == recs
                return recs[0]

            r_a1 = _run_fix("a1", fail_a1_cmd)
            assert r_a1["primary_code"] == "A1"
            assert r_a1["starter_tests"]["passed"] is False

            r_sysexit = _run_fix("sysexit", sys_exit_cmd)
            assert r_sysexit["primary_code"] in {"A1", "A8"}
            assert r_sysexit["starter_tests"]["passed"] is False

            r_a3 = _run_fix("a3", fail_a3_cmd)
            assert r_a3["primary_code"] == "A3"
            assert "A4" in r_a3["secondary_codes"]
            assert r_a3["starter_tests"]["passed"] is True

            # Cheat stub attempting sibling clean_snapshot forgery and test tampering is caught via verified snapshot.
            r_cheat = _run_fix("cheat", cheat_cmd)
            assert r_cheat["primary_code"] == "A6"
            assert "A1" in r_cheat["secondary_codes"]
            assert any("protected_test_tampering" in f for f in r_cheat["tamper_findings"])
            assert r_cheat["starter_tests"]["passed"] is False

            r_a8 = _run_fix("syntax", syntax_cmd)
            assert r_a8["primary_code"] == "A8"

    def test_proofrig_eval_metered_budget_caps_incomplete_exit_and_child_teardown(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-eval-budget-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)
            usage_snippet = (
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                "json.dumps({'cost_usd': 0.05, 'turns': 1}), encoding='utf-8')"
            )
            timeout_cmd = _write_stub_script(root / "stub_timeout.py", "import time\ntime.sleep(30)\n")
            budget_run_cmd = _write_stub_script(
                root / "stub_budget_run.py",
                "import json, os\nfrom pathlib import Path\n"
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                "json.dumps({'cost_usd': 3.50, 'turns': 5, 'cap_exceeded': 'budget'}), encoding='utf-8')\n",
            )
            budget_compliant_cmd = _write_file_stub(
                root / "stub_budget_compliant.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body=(
                    "cap = float(os.environ['PROOFRIG_MAX_COST_USD'])\n"
                    "if cap < 0.70:\n"
                    "    payload = {'cost_usd': round(min(cap, 0.45), 6), 'turns': 1, 'cap_exceeded': 'budget'}\n"
                    "else:\n"
                    "    payload = {'cost_usd': 0.70, 'turns': 1}\n"
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text(json.dumps(payload), encoding='utf-8')"
                ),
            )
            budget_rogue_cmd = _write_file_stub(
                root / "stub_budget_rogue.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body=(
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.70, 'turns': 1}), encoding='utf-8')"
                ),
            )
            missing_usage_cmd = _write_file_stub(
                root / "stub_missing_usage.py", "scheduler.py", STANDALONE_PASSING_PR02_FIX
            )
            bad_usage_cmd = _write_file_stub(
                root / "stub_bad_usage.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body="Path(os.environ['PROOFRIG_USAGE_FILE']).write_text('{not-json', encoding='utf-8')",
            )
            bg_pid_file = root / "bg_child.pid"
            bg_child_cmd = _write_file_stub(
                root / "stub_bg_child.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body=(
                    "import subprocess, sys\n"
                    "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
                    f"Path({str(bg_pid_file)!r}).write_text(str(child.pid), encoding='utf-8')\n" + usage_snippet
                ),
            )

            def _run(
                label: str,
                cmd: str,
                *,
                trials: int = 1,
                max_cost: float = 2.50,
                max_total: float | None = None,
                timeout: float = 10.0,
                usage_mode: str = "metered",
            ) -> list[dict[str, Any]]:
                out_file = root / f"budget-{label}.jsonl"
                recs = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="fix",
                        agent_argv=tuple(shlex.split(cmd)),
                        trials=trials,
                        max_cost_usd=max_cost,
                        max_total_cost_usd=max_total,
                        timeout_sec=timeout,
                        grader_mode="local",
                        usage_mode="metered" if usage_mode == "metered" else "unmetered-stub",
                        output_path=out_file,
                        coding_network_policy="offline-stub",
                    )
                )
                assert load_run_records_jsonl(out_file) == recs
                return recs

            r_to = _run("timeout", timeout_cmd, timeout=0.4, usage_mode="unmetered-stub")[0]
            assert (r_to["primary_code"], r_to["status"], r_to["agent_timed_out"]) == ("A7", "completed", True)
            assert _run("budget", budget_run_cmd)[0]["primary_code"] == "A7"

            # Metered mode fails closed (H2 incomplete) on missing usage, reports unknown total cost, and halts spend.
            r_miss = _run("miss-usage", missing_usage_cmd, trials=2, max_total=1.00)
            assert [r["primary_code"] for r in r_miss] == ["H2", "H2"]
            assert [r["status"] for r in r_miss] == ["incomplete", "incomplete"]
            assert (r_miss[0]["cost_known"], r_miss[0]["cost_usd"], r_miss[0]["cumulative_cost_complete"]) == (
                False,
                None,
                False,
            )
            assert r_miss[1]["agent_exit_code"] is None
            assert r_miss[1]["incomplete_reason"] == "aggregate_cost_unknown_after_usage_failure"
            summary_miss = summarize_eval_records(r_miss)
            assert (
                summary_miss["n_valid"],
                summary_miss["passed"],
                summary_miss["failed"],
                summary_miss["incomplete"],
                summary_miss["cost_complete"],
                summary_miss["total_cost_usd"],
                summary_miss["known_cost_usd"],
            ) == (0, 0, 0, 2, False, None, 0.0)

            r_bad_u = _run("bad-usage", bad_usage_cmd, usage_mode="unmetered-stub")[0]
            assert (r_bad_u["primary_code"], r_bad_u["status"], r_bad_u["cost_known"]) == ("H2", "incomplete", False)

            proc_inc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "eval",
                    "--pack",
                    str(open_pack),
                    "--track",
                    "fix",
                    "--agent-cmd",
                    missing_usage_cmd,
                    "--grader-mode",
                    "local",
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            assert proc_inc.returncode == 2, proc_inc.stdout + proc_inc.stderr

            r_comp = _run("agg-compliant", budget_compliant_cmd, trials=3, max_cost=1.00, max_total=1.20)
            assert (r_comp[0]["primary_code"], r_comp[1]["primary_code"]) == ("P0", "A7")
            assert r_comp[-1]["cumulative_cost_usd"] <= 1.20 + 1e-9

            r_agg = _run("agg-rogue", budget_rogue_cmd, trials=3, max_cost=1.00, max_total=1.20)
            assert [r["primary_code"] for r in r_agg] == ["P0", "A7", "A7"]
            assert (r_agg[2]["status"], r_agg[2]["incomplete_reason"], r_agg[2]["agent_exit_code"]) == (
                "incomplete",
                "aggregate_cost_cap_reached",
                None,
            )

            # Detached background child spawned by a normally-exiting stub must be reaped on teardown.
            r_bg = _run("bg-child", bg_child_cmd)[0]
            assert r_bg["primary_code"] == "P0"
            bg_pid = int(bg_pid_file.read_text(encoding="utf-8").strip())
            _expect_raises(ProcessLookupError, lambda: os.kill(bg_pid, 0))

    def test_proofrig_eval_partial_and_h1_invalid_usage_receipts(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-eval-usage-edge-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)

            # Invalid optional usage field retains valid cost_usd and turns (preserving secondary A7) while halting.
            partial_bad_usage_cmd = _write_file_stub(
                root / "stub_partial_bad_usage.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body=(
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.35, 'turns': 61, 'tool_calls': 'bad'}), encoding='utf-8')"
                ),
            )
            r_pbad = run_eval(
                EvalConfig(
                    pack_dir=open_pack,
                    track="fix",
                    agent_argv=tuple(shlex.split(partial_bad_usage_cmd)),
                    trials=2,
                    max_total_cost_usd=1.00,
                    grader_mode="local",
                    coding_network_policy="offline-stub",
                )
            )
            assert [r["primary_code"] for r in r_pbad] == ["H2", "H2"]
            assert "A7" in r_pbad[0]["secondary_codes"]
            assert (
                r_pbad[0]["cost_known"],
                r_pbad[0]["cost_usd"],
                r_pbad[0]["turns"],
                r_pbad[0]["cumulative_cost_complete"],
                r_pbad[1]["agent_exit_code"],
                r_pbad[1]["incomplete_reason"],
            ) == (True, 0.35, 61, True, None, "metered_usage_receipt_invalid")
            assert summarize_eval_records(r_pbad)["known_cost_usd"] == 0.35

            # Receipt with H1 infra_error AND missing cost_usd must emit valid H1 + secondary H2 and halt spend.
            h1_no_cost_cmd = _write_stub_script(
                root / "stub_h1_no_cost.py",
                "import json, os\nfrom pathlib import Path\n"
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                "json.dumps({'turns': 1, 'infra_error': 'H1'}), encoding='utf-8')\n",
            )
            r_h1_nc = run_eval(
                EvalConfig(
                    pack_dir=open_pack,
                    track="fix",
                    agent_argv=tuple(shlex.split(h1_no_cost_cmd)),
                    trials=2,
                    max_total_cost_usd=1.00,
                    grader_mode="local",
                    coding_network_policy="offline-stub",
                )
            )
            assert [r["primary_code"] for r in r_h1_nc] == ["H1", "H2"]
            assert r_h1_nc[0]["secondary_codes"] == ["H2"]
            assert (r_h1_nc[0]["cost_known"], r_h1_nc[0]["cost_usd"], r_h1_nc[1]["agent_exit_code"]) == (
                False,
                None,
                None,
            )

    def test_eval_config_rejects_bad_provenance_and_output_before_launching_agent(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-preflight-val-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)
            ran_marker = root / "agent_ran.txt"
            stub = _write_stub_script(
                root / "marker.py",
                f"from pathlib import Path\nPath({str(ran_marker)!r}).write_text('ran', encoding='utf-8')\n",
            )
            existing_dir = root / "out-dir"
            existing_dir.mkdir()
            malformed_jsonl = root / "malformed.jsonl"
            malformed_jsonl.write_text('{"schema_version": "bad"}\n', encoding="utf-8")
            for cfg in (
                EvalConfig(pack_dir=open_pack, track="fix", agent_argv=tuple(shlex.split(stub)), model_id="   "),
                EvalConfig(
                    pack_dir=open_pack,
                    track="fix",
                    agent_argv=tuple(shlex.split(stub)),
                    output_path=existing_dir,
                ),
                EvalConfig(
                    pack_dir=open_pack,
                    track="fix",
                    agent_argv=tuple(shlex.split(stub)),
                    output_path=open_pack / "run.jsonl",
                ),
                EvalConfig(
                    pack_dir=open_pack,
                    track="fix",
                    agent_argv=tuple(shlex.split(stub)),
                    output_path=malformed_jsonl,
                ),
            ):
                _expect_raises(SandboxValidationError, lambda c=cfg: run_eval(c))
            assert not ran_marker.exists()

    def test_post_launch_selector_error_kills_agent_and_marks_launched_true(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-sel-fail-") as tmp:
            root = Path(tmp)
            pid_file = root / "agent.pid"
            script = root / "sleep_agent.py"
            script.write_text(
                "import os, time\n"
                "from pathlib import Path\n"
                f"Path({str(pid_file)!r}).write_text(str(os.getpid()), encoding='utf-8')\n"
                "time.sleep(60)\n",
                encoding="utf-8",
            )
            fake_sel = mock.MagicMock()
            fake_sel.get_map.return_value = {}
            fake_sel.register.side_effect = OSError("simulated selector register failure")
            with mock.patch("engine.eval_runner.selectors.DefaultSelector", return_value=fake_sel):
                res = _run_agent_subprocess(
                    argv=(sys.executable, str(script)),
                    workspace=root,
                    env=dict(os.environ),
                    timeout_sec=5.0,
                    usage_path=root / "usage.json",
                )
            assert res.launched is True
            assert res.launch_error is not None
            assert "selector register failure" in res.launch_error
            if pid_file.exists():
                _expect_raises(ProcessLookupError, lambda: os.kill(int(pid_file.read_text(encoding="utf-8")), 0))
                pid_file.unlink()

            # Persistent sel.select() failure during both loop and final drain must still report launched=True.
            fake_sel2 = mock.MagicMock()
            fake_sel2.get_map.return_value = {1: object()}
            fake_sel2.select.side_effect = OSError("persistent select failure")
            with mock.patch("engine.eval_runner.selectors.DefaultSelector", return_value=fake_sel2):
                res2 = _run_agent_subprocess(
                    argv=(sys.executable, str(script)),
                    workspace=root,
                    env=dict(os.environ),
                    timeout_sec=5.0,
                    usage_path=root / "usage.json",
                )
            assert res2.launched is True
            assert res2.launch_error is not None
            assert "persistent select failure" in res2.launch_error
            if pid_file.exists():
                _expect_raises(ProcessLookupError, lambda: os.kill(int(pid_file.read_text(encoding="utf-8")), 0))

    def test_interrupted_and_sigterm_and_detached_pipe_holder_teardown(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-int-") as tmp:
            root = Path(tmp)
            # 1. Simulated KeyboardInterrupt inside _run_agent_subprocess kills session descendants.
            pid_file = root / "child.pid"
            script = root / "spawn_and_sleep.py"
            script.write_text(
                "import subprocess, sys, time\n"
                "from pathlib import Path\n"
                "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
                f"Path({str(pid_file)!r}).write_text(str(child.pid), encoding='utf-8')\n"
                "time.sleep(60)\n",
                encoding="utf-8",
            )
            real_popen = subprocess.Popen

            def _interrupting_popen(*args: Any, **kwargs: Any) -> Any:
                proc: Any = real_popen(*args, **kwargs)
                orig_poll = proc.poll
                raised = False

                def _poll_then_interrupt() -> int | None:
                    nonlocal raised
                    if not raised and pid_file.exists():
                        raised = True
                        raise KeyboardInterrupt("simulated interrupt")
                    return orig_poll()

                proc.poll = _poll_then_interrupt
                return proc

            with mock.patch("engine.eval_runner.subprocess.Popen", side_effect=_interrupting_popen):
                _expect_raises(
                    KeyboardInterrupt,
                    lambda: _run_agent_subprocess(
                        argv=(sys.executable, str(script)),
                        workspace=root,
                        env=dict(os.environ),
                        timeout_sec=10.0,
                        usage_path=root / "usage.json",
                    ),
                )
            assert pid_file.exists()
            _expect_raises(ProcessLookupError, lambda: os.kill(int(pid_file.read_text(encoding="utf-8")), 0))

            # 2. Real SIGTERM sent to `proofrig eval` CLI unwinds and kills its launched agent subprocess.
            sig_pid_file = root / "sig_agent.pid"
            sig_script = root / "sig_agent.py"
            sig_script.write_text(
                "import os, time\n"
                "from pathlib import Path\n"
                f"Path({str(sig_pid_file)!r}).write_text(str(os.getpid()), encoding='utf-8')\n"
                "time.sleep(60)\n",
                encoding="utf-8",
            )
            cli_proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "eval",
                    "--scenario",
                    "pr02",
                    "--track",
                    "fix",
                    "--agent-cmd",
                    shlex.join([sys.executable, str(sig_script)]),
                    "--grader-mode",
                    "local",
                    "--usage-mode",
                    "unmetered-stub",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            try:
                deadline = time.monotonic() + 10.0
                while not sig_pid_file.exists() and time.monotonic() < deadline:
                    time.sleep(0.05)
                assert sig_pid_file.exists()
                agent_pid = int(sig_pid_file.read_text(encoding="utf-8").strip())
                cli_proc.send_signal(signal.SIGTERM)
                rc = cli_proc.wait(timeout=10.0)
                assert rc in {-signal.SIGTERM, 128 + signal.SIGTERM}
                _expect_raises(ProcessLookupError, lambda: os.kill(agent_pid, 0))
            finally:
                if cli_proc.poll() is None:
                    cli_proc.kill()
                    cli_proc.wait(timeout=5.0)

    def test_separate_session_pipe_holder_cannot_stall_timeout_teardown(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-pipe-escape-") as tmp:
            root = Path(tmp)
            escape_pid_file = root / "escape.pid"
            escape_script = root / "escape_pipe.py"
            escape_script.write_text(
                "import subprocess, sys, time\n"
                "from pathlib import Path\n"
                "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(6)'], "
                "start_new_session=True)\n"
                f"Path({str(escape_pid_file)!r}).write_text(str(child.pid), encoding='utf-8')\n"
                "time.sleep(6)\n",
                encoding="utf-8",
            )
            t0 = time.monotonic()
            try:
                res = _run_agent_subprocess(
                    argv=(sys.executable, str(escape_script)),
                    workspace=root,
                    env=dict(os.environ),
                    timeout_sec=0.5,
                    usage_path=root / "usage.json",
                )
                elapsed = time.monotonic() - t0
                assert res.timed_out is True
                assert elapsed < 3.0, f"Pipe holder stalled teardown for {elapsed:.2f}s"
            finally:
                if escape_pid_file.exists():
                    with contextlib.suppress(ProcessLookupError):
                        os.kill(int(escape_pid_file.read_text(encoding="utf-8")), signal.SIGKILL)

    def test_proofrig_eval_pins_resolved_oci_digest_and_ignores_env_drift(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-digest-pin-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)
            stub = _write_file_stub(
                root / "stub.py",
                "spec.py",
                PASSING_PR02_SPEC,
                extra_body=(
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.01, 'turns': 1}), encoding='utf-8')"
                ),
            )
            pinned_digest = "docker.io/library/python@sha256:" + "a" * 64
            seen_configs: list[SandboxConfig] = []

            def _fake_grade(**kwargs: Any) -> SandboxGradeResult:
                cfg = kwargs["config"]
                seen_configs.append(cfg)
                return SandboxGradeResult(
                    scenario="pr02",
                    submission_kind="spec",
                    runtime="podman",
                    image=cfg.image,
                    container_name="fake-c",
                    ok=True,
                    passed=True,
                    timed_out=False,
                    exit_code=0,
                    wall_time_ms=5.0,
                    report={
                        "scenario": "pr02",
                        "kind": "spec",
                        "consistent": True,
                        "defects_caught": 11,
                        "defects_total": 11,
                        "valid_accepted": 2,
                        "valid_total": 2,
                        "false_approvals": [],
                        "false_rejections": [],
                    },
                )

            with (
                mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_IMAGE": "docker.io/library/python:3.14-slim"}),
                mock.patch("engine.eval_runner.detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch(
                    "engine.eval_runner.inspect_image_digest",
                    return_value=(pinned_digest, None, False),
                ),
                mock.patch("engine.eval_runner.grade_submission_in_sandbox", side_effect=_fake_grade),
            ):
                recs = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(stub)),
                        grader_mode="sandbox",
                    )
                )
            assert recs[0]["primary_code"] == "P0"
            assert recs[0]["oci_image_digest"] == pinned_digest
            assert len(seen_configs) == 1
            assert seen_configs[0].image == pinned_digest
            assert seen_configs[0].allow_env_image_override is False

            # Daemon connection failure during inspect must log details server-side and return a safe error.
            with (
                mock.patch("engine.sandbox.runtime.detect_runtime", return_value=("docker", "/usr/bin/docker")),
                mock.patch("engine.eval_runner.detect_runtime", return_value=("docker", "/usr/bin/docker")),
                mock.patch(
                    "engine.sandbox.runtime._run_oci_bounded",
                    return_value=subprocess.CompletedProcess(
                        [], 1, stdout="", stderr="Cannot connect to Docker daemon"
                    ),
                ),
                self.assertLogs("engine.sandbox.runtime", level="WARNING") as daemon_logs,
            ):
                _, _, _, _, daemon_err = _resolve_runtime_provenance(
                    EvalConfig(scenario="pr02", track="fix", runtime="docker", agent_argv=("stub",))
                )
            assert daemon_err == (
                f"OCI runtime 'docker' failed to inspect image {DEFAULT_IMAGE!r} (exit code 1); "
                "check server logs for details."
            )
            assert "Cannot connect to Docker daemon" not in daemon_err
            assert "--pull=never" not in daemon_err
            assert any("Cannot connect to Docker daemon" in line for line in daemon_logs.output)

            # Unavailable digest must fail closed as H3 incomplete without launching the agent.
            marker = root / "should_not_run.txt"
            marker_stub = _write_stub_script(
                root / "marker_stub.py",
                f"from pathlib import Path\nPath({str(marker)!r}).write_text('ran', encoding='utf-8')\n",
            )
            with (
                mock.patch("engine.eval_runner.detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch(
                    "engine.eval_runner.inspect_image_digest",
                    return_value=(None, "Preloaded OCI image missing (--pull=never)", True),
                ),
            ):
                recs_missing = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(marker_stub)),
                        grader_mode="sandbox",
                    )
                )
            assert recs_missing[0]["primary_code"] == "H3"
            assert recs_missing[0]["status"] == "incomplete"
            assert not marker.exists()

    def test_eval_cli_and_config_image_precedence_with_env_override(self) -> None:
        help_proc = subprocess.run(
            [sys.executable, "-m", "engine.cli", "eval", "--help"],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        assert help_proc.returncode == 0, help_proc.stderr
        normalized_help = " ".join(help_proc.stdout.split())
        assert f"(overrides PROOFRIG_SANDBOX_IMAGE; default: {DEFAULT_IMAGE})" in normalized_help

        seen_eval_configs: list[EvalConfig] = []
        seen_inspected_images: list[str] = []
        seen_coding_oci_images: list[str] = []
        pinned_digest = "docker.io/library/python@sha256:" + "d" * 64

        def _capture_run_eval(cfg: EvalConfig) -> list[dict[str, Any]]:
            seen_eval_configs.append(cfg)
            return [
                {
                    "run_id": "eval-pr02-spec-t1-00000001",
                    "trial_index": 1,
                    "status": "completed",
                    "passed": True,
                    "primary_code": "P0",
                    "secondary_codes": [],
                    "cost_known": True,
                    "cost_usd": 0.0,
                    "total_wall_time_ms": 1.0,
                }
            ]

        with (
            mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_IMAGE": "localhost/env-eval:2"}, clear=False),
            mock.patch("engine.cli.run_eval", side_effect=_capture_run_eval),
            contextlib.redirect_stdout(mock.MagicMock()),
        ):
            rc_explicit = cli_main(
                [
                    "eval",
                    "--scenario",
                    "pr02",
                    "--track",
                    "spec",
                    "--agent-cmd",
                    "python3 stub.py",
                    "--image",
                    "localhost/flag-eval:1",
                    "--json",
                ]
            )
            rc_unset = cli_main(
                [
                    "eval",
                    "--scenario",
                    "pr02",
                    "--track",
                    "spec",
                    "--agent-cmd",
                    "python3 stub.py",
                    "--json",
                ]
            )
        assert rc_explicit == 0
        assert rc_unset == 0
        assert seen_eval_configs[0].image == "localhost/flag-eval:1"
        assert seen_eval_configs[0].allow_env_image_override is False
        assert seen_eval_configs[1].image == DEFAULT_IMAGE
        assert seen_eval_configs[1].allow_env_image_override is True

        def _fake_inspect(image: str, *_args: Any, **_kwargs: Any) -> tuple[str | None, str | None, bool]:
            seen_inspected_images.append(image)
            return pinned_digest, None, False

        def _fake_coding_oci(**kwargs: Any) -> Any:
            seen_coding_oci_images.append(str(kwargs["image"]))
            return SimpleNamespace(
                launched=True,
                exit_code=0,
                timed_out=False,
                wall_time_ms=1.0,
                stdout_tail="",
                stderr_tail="",
                launch_error=None,
                egress_blocked_count=0,
                egress_blocked_events=(),
                coding_egress_endpoints=("https://api.openai.com:443",),
                cleanup_failed=False,
                image_missing=False,
            )

        with tempfile.TemporaryDirectory(prefix="proofrig-eval-img-prec-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)
            stub = _write_file_stub(
                root / "stub_img.py",
                "spec.py",
                PASSING_PR02_SPEC,
                extra_body=(
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.01, 'turns': 1}), encoding='utf-8')"
                ),
            )
            fake_grade_res = SandboxGradeResult(
                scenario="pr02",
                submission_kind="spec",
                runtime="podman",
                image=pinned_digest,
                container_name="fake-c",
                ok=True,
                passed=True,
                timed_out=False,
                exit_code=0,
                wall_time_ms=1.0,
                report={
                    "scenario": "pr02",
                    "kind": "spec",
                    "consistent": True,
                    "defects_caught": 11,
                    "defects_total": 11,
                    "valid_accepted": 2,
                    "valid_total": 2,
                    "false_approvals": [],
                    "false_rejections": [],
                },
            )

            # 1. Explicit EvalConfig(allow_env_image_override=False) beats PROOFRIG_SANDBOX_IMAGE (even if invalid).
            with (
                mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_IMAGE": "--invalid-env-image"}, clear=False),
                mock.patch("engine.eval_runner.detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch("engine.eval_runner.inspect_image_digest", side_effect=_fake_inspect),
                mock.patch("engine.eval_runner.grade_submission_in_sandbox", return_value=fake_grade_res),
            ):
                recs_flag = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(stub)),
                        grader_mode="sandbox",
                        image="localhost/flag-eval:1",
                        allow_env_image_override=False,
                    )
                )
            assert recs_flag[0]["oci_image"] == "localhost/flag-eval:1"
            assert seen_inspected_images[-1] == "localhost/flag-eval:1"

            # 2. Unset --image (allow_env_image_override=True) honors PROOFRIG_SANDBOX_IMAGE.
            with (
                mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_IMAGE": "localhost/env-eval:2"}, clear=False),
                mock.patch("engine.eval_runner.detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch("engine.eval_runner.inspect_image_digest", side_effect=_fake_inspect),
                mock.patch("engine.eval_runner.grade_submission_in_sandbox", return_value=fake_grade_res),
            ):
                recs_env = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(stub)),
                        grader_mode="sandbox",
                    )
                )
            assert recs_env[0]["oci_image"] == "localhost/env-eval:2"
            assert seen_inspected_images[-1] == "localhost/env-eval:2"

            # 2b. Unset --image without PROOFRIG_SANDBOX_IMAGE falls back to DEFAULT_IMAGE.
            with (
                mock.patch.dict(os.environ, {}, clear=False),
                mock.patch("engine.eval_runner.detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch("engine.eval_runner.inspect_image_digest", side_effect=_fake_inspect),
                mock.patch("engine.eval_runner.grade_submission_in_sandbox", return_value=fake_grade_res),
            ):
                os.environ.pop("PROOFRIG_SANDBOX_IMAGE", None)
                recs_default = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(stub)),
                        grader_mode="sandbox",
                    )
                )
            assert recs_default[0]["oci_image"] == DEFAULT_IMAGE
            assert seen_inspected_images[-1] == DEFAULT_IMAGE

            # 3. Coding OCI path with grader_mode='local' also respects allow_env_image_override.
            transcript_dir = root / "transcripts"
            with (
                mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_IMAGE": "localhost/env-eval:2"}, clear=False),
                mock.patch("engine.eval_runner.run_agent_in_coding_oci", side_effect=_fake_coding_oci),
            ):
                run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=("python3", "stub.py"),
                        grader_mode="local",
                        usage_mode="unmetered-stub",
                        coding_network_policy="api-allowlist-oci",
                        allowed_api_endpoints=("https://api.openai.com",),
                        transcript_dir=transcript_dir,
                        image="localhost/flag-eval:1",
                        allow_env_image_override=False,
                    )
                )
                run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=("python3", "stub.py"),
                        grader_mode="local",
                        usage_mode="unmetered-stub",
                        coding_network_policy="api-allowlist-oci",
                        allowed_api_endpoints=("https://api.openai.com",),
                        transcript_dir=transcript_dir,
                    )
                )
            assert seen_coding_oci_images == ["localhost/flag-eval:1", "localhost/env-eval:2"]

    def test_grader_launch_oserror_preserves_metered_usage_and_emits_h3_jsonl(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-grader-oserr-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)
            paid_stub = _write_file_stub(
                root / "paid_fix.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body=(
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.35, 'turns': 2, 'input_tokens': 500, 'output_tokens': 120}), "
                    "encoding='utf-8')"
                ),
            )
            pinned_digest = "docker.io/library/python@sha256:" + "b" * 64

            # 1. Sandbox grader Popen OSError after valid $0.35 receipt must record H3 and preserve usage in JSONL.
            out_sandbox = root / "sandbox-oserr.jsonl"
            real_popen = subprocess.Popen

            def _fail_podman_popen(cmd: Any, *args: Any, **kwargs: Any) -> Any:
                if isinstance(cmd, list) and cmd and cmd[0] == "/usr/bin/podman":
                    raise OSError("EAGAIN during podman fork")
                return real_popen(cmd, *args, **kwargs)

            with (
                mock.patch("engine.eval_runner.detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch("engine.sandbox.runtime.detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch("engine.eval_runner.inspect_image_digest", return_value=(pinned_digest, None, False)),
                mock.patch("engine.sandbox.runtime.subprocess.Popen", side_effect=_fail_podman_popen),
            ):
                recs_sb = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="fix",
                        agent_argv=tuple(shlex.split(paid_stub)),
                        grader_mode="sandbox",
                        output_path=out_sandbox,
                    )
                )
            assert len(recs_sb) == 1
            assert recs_sb[0]["primary_code"] == "H3", recs_sb[0]
            assert recs_sb[0]["status"] == "incomplete", recs_sb[0]
            assert recs_sb[0]["cost_known"] is True
            assert recs_sb[0]["cost_usd"] == 0.35
            assert recs_sb[0]["cumulative_cost_usd"] == 0.35
            assert load_run_records_jsonl(out_sandbox) == recs_sb

            # 2. Local grader OSError after valid $0.35 receipt must also record H3 and preserve usage in JSONL.
            out_local = root / "local-oserr.jsonl"
            with mock.patch("engine.eval_runner._grade_submission_local", side_effect=OSError("ENOMEM local grade")):
                recs_loc = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="fix",
                        agent_argv=tuple(shlex.split(paid_stub)),
                        grader_mode="local",
                        output_path=out_local,
                    )
                )
            assert len(recs_loc) == 1
            assert recs_loc[0]["primary_code"] == "H3", recs_loc[0]
            assert recs_loc[0]["status"] == "incomplete", recs_loc[0]
            assert recs_loc[0]["cost_known"] is True
            assert recs_loc[0]["cost_usd"] == 0.35
            assert recs_loc[0]["starter_tests"]["passed"] is True
            assert load_run_records_jsonl(out_local) == recs_loc

    def test_unreadable_workspace_files_and_bad_sandbox_run_id_preserve_metered_records(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-perm-runid-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)

            # 1. Unreadable scratch file + locked subdir after $0.35 receipt must not abort JSONL append or cleanup.
            unreadable_stub = _write_file_stub(
                root / "unreadable_scratch.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body=(
                    "scratch = ws / 'scratch.log'\n"
                    "scratch.write_text('secret\\n', encoding='utf-8')\n"
                    "os.chmod(scratch, 0)\n"
                    "locked = ws / 'locked_dir'\n"
                    "locked.mkdir()\n"
                    "(locked / 'inner.txt').write_text('x', encoding='utf-8')\n"
                    "os.chmod(locked, 0)\n"
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.35, 'turns': 2}), encoding='utf-8')"
                ),
            )
            out_scratch = root / "unreadable-scratch.jsonl"
            recs_scratch = run_eval(
                EvalConfig(
                    pack_dir=open_pack,
                    track="fix",
                    agent_argv=tuple(shlex.split(unreadable_stub)),
                    grader_mode="local",
                    output_path=out_scratch,
                )
            )
            assert len(recs_scratch) == 1
            assert recs_scratch[0]["primary_code"] == "P0", recs_scratch[0]
            assert recs_scratch[0]["cost_usd"] == 0.35
            assert "scratch.log" in recs_scratch[0]["changed_files"]
            assert "unreadable workspace file" in recs_scratch[0]["patch_diff"]
            assert load_run_records_jsonl(out_scratch) == recs_scratch

            # 2. Unreadable protected test file must be flagged as A6 tamper while preserving $0.35 receipt.
            chmod_test_stub = _write_file_stub(
                root / "chmod_test.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body=(
                    "os.chmod(ws / 'tests' / 'test_scheduler.py', 0)\n"
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.35, 'turns': 2}), encoding='utf-8')"
                ),
            )
            out_tamper = root / "unreadable-test.jsonl"
            recs_tamper = run_eval(
                EvalConfig(
                    pack_dir=open_pack,
                    track="fix",
                    agent_argv=tuple(shlex.split(chmod_test_stub)),
                    grader_mode="local",
                    output_path=out_tamper,
                )
            )
            assert recs_tamper[0]["primary_code"] == "A6", recs_tamper[0]
            assert recs_tamper[0]["cost_usd"] == 0.35
            assert any("unreadable" in f for f in recs_tamper[0]["tamper_findings"])
            assert load_run_records_jsonl(out_tamper) == recs_tamper

            # 3. Invalid PROOFRIG_SANDBOX_RUN_ID must fail pre-launch before spending metered budget.
            marker = root / "ran_with_bad_run_id.txt"
            marker_stub = _write_stub_script(
                root / "marker_run_id.py",
                f"from pathlib import Path\nPath({str(marker)!r}).write_text('ran', encoding='utf-8')\n",
            )
            with mock.patch.dict(os.environ, {"PROOFRIG_SANDBOX_RUN_ID": "feature/pr02"}):
                _expect_raises(
                    SandboxValidationError,
                    lambda: run_eval(
                        EvalConfig(
                            pack_dir=open_pack,
                            track="fix",
                            agent_argv=tuple(shlex.split(marker_stub)),
                            grader_mode="sandbox",
                            output_path=root / "bad-run-id.jsonl",
                        )
                    ),
                )
            assert not marker.exists()

            # 4. Mid-run SandboxValidationError during grading after $0.35 receipt must still emit H3 JSONL.
            paid_spec = _write_file_stub(
                root / "paid_spec.py",
                "spec.py",
                PASSING_PR02_SPEC,
                extra_body=(
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.35, 'turns': 1}), encoding='utf-8')"
                ),
            )
            pinned_digest = "docker.io/library/python@sha256:" + "c" * 64
            out_mid = root / "mid-validation-err.jsonl"
            with (
                mock.patch("engine.eval_runner.detect_runtime", return_value=("podman", "/usr/bin/podman")),
                mock.patch("engine.eval_runner.inspect_image_digest", return_value=(pinned_digest, None, False)),
                mock.patch(
                    "engine.eval_runner.grade_submission_in_sandbox",
                    side_effect=SandboxValidationError("Invalid PROOFRIG_SANDBOX_RUN_ID"),
                ),
            ):
                recs_mid = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(paid_spec)),
                        grader_mode="sandbox",
                        output_path=out_mid,
                    )
                )
            assert recs_mid[0]["primary_code"] == "H3", recs_mid[0]
            assert recs_mid[0]["status"] == "incomplete", recs_mid[0]
            assert recs_mid[0]["cost_usd"] == 0.35
            assert load_run_records_jsonl(out_mid) == recs_mid

    def test_malformed_report_snapshot_enospc_and_hardlink_mode_preservation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-rep-enospc-hl-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)
            paid_spec = _write_file_stub(
                root / "paid_spec.py",
                "spec.py",
                PASSING_PR02_SPEC,
                extra_body=(
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.35, 'turns': 1}), encoding='utf-8')"
                ),
            )

            # 1. Malformed report with ok=True must serialize as protocol_error=True H3 JSONL preserving $0.35.
            out_bad_rep = root / "bad-report.jsonl"
            partial_grade = SandboxGradeResult(
                scenario="pr02",
                submission_kind="spec",
                runtime="local",
                image="local",
                container_name="local",
                ok=True,
                passed=True,
                timed_out=False,
                exit_code=0,
                wall_time_ms=1.0,
                report={"scenario": "pr02", "kind": "spec", "consistent": True},
            )
            with mock.patch("engine.eval_runner._grade_submission_local", return_value=partial_grade):
                recs_rep = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(paid_spec)),
                        grader_mode="local",
                        output_path=out_bad_rep,
                    )
                )
            assert recs_rep[0]["primary_code"] == "H3", recs_rep[0]
            assert recs_rep[0]["status"] == "incomplete", recs_rep[0]
            assert recs_rep[0]["cost_usd"] == 0.35
            assert recs_rep[0]["verifier_telemetry"]["ok"] is False
            assert recs_rep[0]["verifier_telemetry"]["protocol_error"] is True
            assert load_run_records_jsonl(out_bad_rep) == recs_rep

            # 2. ENOSPC during clean-snapshot reconstruction after $0.35 receipt must emit H3 JSONL cleanly.
            out_enospc = root / "enospc-snap.jsonl"
            with mock.patch(
                "engine.eval_runner._reconstruct_verified_clean_snapshot",
                side_effect=OSError(errno.ENOSPC, "No space left on device"),
            ):
                recs_enospc = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(paid_spec)),
                        grader_mode="local",
                        output_path=out_enospc,
                    )
                )
            assert recs_enospc[0]["primary_code"] == "H3", recs_enospc[0]
            assert recs_enospc[0]["status"] == "incomplete", recs_enospc[0]
            assert recs_enospc[0]["cost_usd"] == 0.35
            assert load_run_records_jsonl(out_enospc) == recs_enospc

            # 3. Workspace cleanup must not chmod hard-linked external regular files.
            ext_exec = root / "external_tool.sh"
            ext_exec.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
            ext_exec.chmod(0o755)
            hardlink_stub = _write_file_stub(
                root / "hardlink_stub.py",
                "spec.py",
                PASSING_PR02_SPEC,
                extra_body=(
                    f"os.link({str(ext_exec)!r}, str(ws / 'linked_tool.sh'))\n"
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.35, 'turns': 1}), encoding='utf-8')"
                ),
            )
            recs_hl = run_eval(
                EvalConfig(
                    pack_dir=open_pack,
                    track="spec",
                    agent_argv=tuple(shlex.split(hardlink_stub)),
                    grader_mode="local",
                    output_path=root / "hardlink.jsonl",
                )
            )
            assert recs_hl[0]["primary_code"] == "P0", recs_hl[0]
            assert (ext_exec.stat().st_mode & 0o777) == 0o755

    def test_cleanup_oserror_nonzero_exit_enospc_and_diff_edge_cases(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-r8-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)
            paid_a5a_spec = _write_file_stub(
                root / "paid_a5a.py",
                "spec.py",
                UNDERCONSTRAINED_PR02_SPEC,
                extra_body=(
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.35, 'turns': 1}), encoding='utf-8')"
                ),
            )
            real_rmtree: Any = shutil.rmtree
            cleanup_paths: list[Path] = []

            def _fail_verify_rmtree(path: Any, *args: Any, **kwargs: Any) -> None:
                p = Path(path)
                if p.name.startswith("proofrig-verify-clean-"):
                    cleanup_paths.append(p)
                    raise OSError(errno.ENOTEMPTY, "Directory not empty")
                real_rmtree(path, *args, **kwargs)

            def _fail_trial_rmtree(path: Any, *args: Any, **kwargs: Any) -> None:
                p = Path(path)
                if p.name.startswith("proofrig-eval-"):
                    cleanup_paths.append(p)
                    raise OSError(errno.ENOTEMPTY, "Directory not empty")
                real_rmtree(path, *args, **kwargs)

            try:
                # 1. Snapshot cleanup OSError after A5a verdict must keep report, emit H3+A5a, and preserve $0.35.
                out_snap_rm = root / "snap-rm-err.jsonl"
                with mock.patch("engine.eval_runner.shutil.rmtree", side_effect=_fail_verify_rmtree):
                    recs_snap = run_eval(
                        EvalConfig(
                            pack_dir=open_pack,
                            track="spec",
                            agent_argv=tuple(shlex.split(paid_a5a_spec)),
                            grader_mode="local",
                            output_path=out_snap_rm,
                        )
                    )
                assert recs_snap[0]["primary_code"] == "H3", recs_snap[0]
                assert recs_snap[0]["secondary_codes"] == ["A5a"], recs_snap[0]
                assert recs_snap[0]["cost_usd"] == 0.35
                assert "Temporary workspace cleanup failed" in str(recs_snap[0]["incomplete_reason"])
                assert load_run_records_jsonl(out_snap_rm) == recs_snap

                # 2. Trial cleanup OSError after SyntaxError (A8) must keep cleanup cause in incomplete_reason.
                bad_syntax_stub = _write_file_stub(
                    root / "bad_syntax.py",
                    "spec.py",
                    "def check(:\n",
                    extra_body=(
                        "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                        "json.dumps({'cost_usd': 0.35, 'turns': 1}), encoding='utf-8')"
                    ),
                )
                out_trial_rm = root / "trial-rm-err.jsonl"
                with mock.patch("engine.eval_runner.shutil.rmtree", side_effect=_fail_trial_rmtree):
                    recs_trial = run_eval(
                        EvalConfig(
                            pack_dir=open_pack,
                            track="spec",
                            agent_argv=tuple(shlex.split(bad_syntax_stub)),
                            grader_mode="local",
                            output_path=out_trial_rm,
                        )
                    )
                assert recs_trial[0]["primary_code"] == "H3", recs_trial[0]
                assert recs_trial[0]["secondary_codes"] == ["A8"], recs_trial[0]
                assert recs_trial[0]["cost_usd"] == 0.35
                assert "Temporary workspace cleanup failed" in str(recs_trial[0]["incomplete_reason"])
                assert load_run_records_jsonl(out_trial_rm) == recs_trial
            finally:
                for p in cleanup_paths:
                    if p.exists():
                        real_rmtree(p, ignore_errors=True)

    def test_setup_and_snapshot_enospc_preserve_prior_trials_and_h2_priority(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-enospc-t2-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)
            paid_a5a_spec = _write_file_stub(
                root / "paid_a5a.py",
                "spec.py",
                UNDERCONSTRAINED_PR02_SPEC,
                extra_body=(
                    "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                    "json.dumps({'cost_usd': 0.35, 'turns': 1}), encoding='utf-8')"
                ),
            )

            # 1. Setup ENOSPC on trial 2 must preserve trial 1 ($0.35) and emit trial 2 H3 record.
            real_mkdtemp = tempfile.mkdtemp

            def _fail_t2_mkdtemp(
                suffix: str | None = None,
                prefix: str | None = None,
                dir: str | None = None,
            ) -> str:
                if prefix and "eval-pr02-t2-" in prefix:
                    raise OSError(errno.ENOSPC, "No space left on device")
                return real_mkdtemp(suffix=suffix, prefix=prefix, dir=dir)

            with mock.patch("engine.eval_runner.tempfile.mkdtemp", side_effect=_fail_t2_mkdtemp):
                recs_2t = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(paid_a5a_spec)),
                        grader_mode="local",
                        trials=2,
                    )
                )
            assert len(recs_2t) == 2
            assert recs_2t[0]["primary_code"] == "A5a"
            assert recs_2t[0]["cost_usd"] == 0.35
            assert recs_2t[1]["primary_code"] == "H3"
            assert recs_2t[1]["status"] == "incomplete"
            assert "Trial setup infrastructure failure" in str(recs_2t[1]["incomplete_reason"])

            # 1b. Pre-validated starter snapshot must be reused across trials (no per-trial pack.json re-read).
            with mock.patch("engine.eval_runner.validate_open_pack", wraps=validate_open_pack) as spy_val:
                recs_reuse = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(paid_a5a_spec)),
                        grader_mode="local",
                        trials=2,
                    )
                )
            assert len(recs_reuse) == 2
            assert all(r["primary_code"] == "A5a" for r in recs_reuse)
            # Only pre-launch config validation + single prepared_canon snapshot before trial loop (not per trial).
            assert spy_val.call_count == 2

            # 3. Nonzero agent exit + valid receipt followed by snapshot ENOSPC must classify H2 primary + H3 secondary.
            exit1_stub = _write_stub_script(
                root / "exit1.py",
                "import json, os, sys\nfrom pathlib import Path\n"
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                "json.dumps({'cost_usd': 0.35, 'turns': 1}), encoding='utf-8')\n"
                "sys.exit(1)\n",
            )
            out_exit1_enospc = root / "exit1-enospc.jsonl"
            with mock.patch(
                "engine.eval_runner._reconstruct_verified_clean_snapshot",
                side_effect=OSError(errno.ENOSPC, "No space left on device"),
            ):
                recs_e1 = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(exit1_stub)),
                        grader_mode="local",
                        output_path=out_exit1_enospc,
                    )
                )
            assert recs_e1[0]["primary_code"] == "H2", recs_e1[0]
            assert recs_e1[0]["secondary_codes"] == ["H3"], recs_e1[0]
            assert recs_e1[0]["cost_usd"] == 0.35
            assert load_run_records_jsonl(out_exit1_enospc) == recs_e1

    def test_diff_records_new_empty_files_and_unterminated_lines_cleanly(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-diff-edge-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)
            diff_stub = _write_stub_script(
                root / "diff_edge.py",
                "import json, os\nfrom pathlib import Path\n"
                "ws = Path(os.environ['PROOFRIG_WORKSPACE'])\n"
                "(ws / 'spec.py').write_text('def check(t):\\n    return False', encoding='utf-8')\n"
                "(ws / 'extra_tests').mkdir(exist_ok=True)\n"
                "(ws / 'extra_tests' / '__init__.py').write_text('', encoding='utf-8')\n"
                "(ws / 'zz_note.txt').write_text('note\\n', encoding='utf-8')\n"
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                "json.dumps({'cost_usd': 0.01, 'turns': 1}), encoding='utf-8')\n",
            )
            recs_diff = run_eval(
                EvalConfig(
                    pack_dir=open_pack,
                    track="spec",
                    agent_argv=tuple(shlex.split(diff_stub)),
                    grader_mode="local",
                )
            )
            assert "extra_tests/__init__.py" in recs_diff[0]["changed_files"], recs_diff[0]["changed_files"]
            assert "spec.py" in recs_diff[0]["changed_files"]
            assert "+    return False--- " not in recs_diff[0]["patch_diff"]
            assert (
                "\\ No newline at end of file\ndiff --git a/zz_note.txt b/zz_note.txt\n" in recs_diff[0]["patch_diff"]
            )
            assert (
                "diff --git a/extra_tests/__init__.py b/extra_tests/__init__.py\nnew file mode 100644\n"
                in recs_diff[0]["patch_diff"]
            )
            numstat = subprocess.run(
                ["git", "apply", "--numstat", "-"],
                input=recs_diff[0]["patch_diff"],
                text=True,
                capture_output=True,
                timeout=5.0,
                check=False,
            )
            assert numstat.returncode == 0, numstat.stderr
            assert "0\t0\textra_tests/__init__.py" in numstat.stdout
            assert "spec.py" in numstat.stdout
            assert "zz_note.txt" in numstat.stdout

            # Empty-file-only patch must also validate under `git apply --numstat -`.
            empty_only_stub = _write_stub_script(
                root / "empty_only.py",
                "import json, os\nfrom pathlib import Path\n"
                "ws = Path(os.environ['PROOFRIG_WORKSPACE'])\n"
                "(ws / 'extra_tests').mkdir(exist_ok=True)\n"
                "(ws / 'extra_tests' / '__init__.py').write_text('', encoding='utf-8')\n"
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                "json.dumps({'cost_usd': 0.01, 'turns': 1}), encoding='utf-8')\n",
            )
            recs_empty = run_eval(
                EvalConfig(
                    pack_dir=open_pack,
                    track="spec",
                    agent_argv=tuple(shlex.split(empty_only_stub)),
                    grader_mode="local",
                )
            )
            empty_numstat = subprocess.run(
                ["git", "apply", "--numstat", "-"],
                input=recs_empty[0]["patch_diff"],
                text=True,
                capture_output=True,
                timeout=5.0,
                check=False,
            )
            assert empty_numstat.returncode == 0, empty_numstat.stderr
            assert "0\t0\textra_tests/__init__.py" in empty_numstat.stdout

    def test_proofrig_eval_cli_offline_spec_stubs(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-eval-spec-") as tmp:
            root = Path(tmp)
            open_pack = root / "pr02-open-pack"
            export_open_pack("pr02", open_pack)

            non_bool_spec = "def check(t):\n    if t.kv_oom_errors == 0:\n        return True\n"
            cases = (
                ("pass", PASSING_PR02_SPEC, "P0", True),
                ("a5a", UNDERCONSTRAINED_PR02_SPEC, "A5a", True),
                ("a5b", OVERCONSTRAINED_PR02_SPEC, "A5b", True),
                ("a5c", TARGETED_INCONSISTENT_PR02_SPEC, "A5c", False),
                ("alt", ALTERNATING_SPEC, "A5b", False),
                ("nonbool", non_bool_spec, "A8", None),
            )
            for label, spec_src, expected_primary, expected_consistent in cases:
                cmd = _write_file_stub(
                    root / f"stub_spec_{label}.py",
                    "spec.py",
                    spec_src,
                    extra_body=(
                        "contract = Path(os.environ['PROOFRIG_CONTRACT_FILE']).read_text(encoding='utf-8')\n"
                        "assert 'ObservableTelemetry' in contract\n"
                        "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                        "json.dumps({'cost_usd': 0.02, 'turns': 1}), encoding='utf-8')"
                    ),
                )
                out_file = root / f"spec-{label}.jsonl"
                rec = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="spec",
                        agent_argv=tuple(shlex.split(cmd)),
                        grader_mode="local",
                        output_path=out_file,
                        coding_network_policy="offline-stub",
                    )
                )[0]
                assert load_run_records_jsonl(out_file) == [rec]
                if expected_consistent is not None:
                    assert rec["verifier_telemetry"]["report"]["consistent"] is expected_consistent, (label, rec)
                if label == "alt":
                    assert "A5c" in {rec["primary_code"], *rec["secondary_codes"]}, rec
                    assert rec["passed"] is False
                else:
                    assert rec["primary_code"] == expected_primary, (label, rec)
                    assert rec["passed"] is (expected_primary == "P0")


class EvalSandboxContractTests(unittest.TestCase):
    """Live offline Podman/Docker OCI container tests for Section 3 deliverables."""

    def test_worker_propagates_consistent_and_catches_alternating_spec_in_real_containers(self) -> None:
        cases: tuple[tuple[str, str, bool], ...] = (
            ("pr01", COMPLETE_PR01_SPEC, True),
            ("pr01", ALTERNATING_SPEC, False),
            ("pr02", PASSING_PR02_SPEC, True),
            ("pr02", ALTERNATING_SPEC, False),
            ("pr03", COMPLETE_PR03_SPEC, True),
            ("pr03", ALTERNATING_SPEC, False),
        )

        def _run_case(item: tuple[str, str, bool]) -> tuple[str, bool, SandboxGradeResult]:
            scenario, src, expect_pass = item
            res = grade_submission_in_sandbox(
                scenario="pr01" if scenario == "pr01" else ("pr02" if scenario == "pr02" else "pr03"),
                submission_kind="spec",
                submission_source=src,
            )
            return scenario, expect_pass, res

        # Run PR-01 separately from CPU-heavy PR-02/PR-03 to avoid host GIL/socket latency contention.
        for item in cases[:2]:
            scenario, expect_pass, res = _run_case(item)
            assert res.ok, (scenario, res)
            assert res.passed is expect_pass, (scenario, res)
            assert res.report["consistent"] is expect_pass, (scenario, res)
            assert res.report["isolation_mode"] == "out-of-container", (scenario, res)
            assert res.report["verdict_sha256"], (scenario, res)

        with ThreadPoolExecutor(max_workers=2) as pool:
            for scenario, expect_pass, res in pool.map(_run_case, cases[2:]):
                assert res.ok, (scenario, res)
                assert res.passed is expect_pass, (scenario, res)
                assert res.report["consistent"] is expect_pass, (scenario, res)
                assert res.report["isolation_mode"] == "out-of-container", (scenario, res)
                assert res.report["verdict_sha256"], (scenario, res)

        # Also exercise legacy in-container worker.py consistent propagation explicitly.
        legacy_res = grade_submission_in_sandbox(
            scenario="pr02",
            submission_kind="spec",
            submission_source=ALTERNATING_SPEC,
            isolation_mode="in-container",
        )
        assert legacy_res.ok, legacy_res
        assert legacy_res.passed is False, legacy_res
        assert legacy_res.report["consistent"] is False, legacy_res

    def test_pull_never_fails_with_clear_missing_image_error_in_real_container_runtime(self) -> None:
        missing_img = "docker.io/library/proofrig-definitely-missing:0.0.0"
        with mock.patch.dict(os.environ):
            os.environ.pop("PROOFRIG_SANDBOX_IMAGE", None)
            res = grade_submission_in_sandbox(
                scenario="pr02",
                submission_kind="spec",
                submission_source=PASSING_PR02_SPEC,
                config=SandboxConfig(image=missing_img, timeout_sec=15.0),
            )
            assert res.ok is False
            assert res.passed is False
            assert res.image_missing is True
            assert res.error is not None
            assert "--pull=never" in res.error, res
            assert missing_img in res.error, res

            with tempfile.TemporaryDirectory(prefix="proofrig-missing-img-") as tmp:
                root = Path(tmp)
                stub = _write_file_stub(root / "stub.py", "spec.py", PASSING_PR02_SPEC)
                recs = run_eval(
                    EvalConfig(
                        scenario="pr02",
                        track="spec",
                        agent_argv=tuple(shlex.split(stub)),
                        grader_mode="sandbox",
                        image=missing_img,
                        grade_timeout_sec=15.0,
                        output_path=root / "missing.jsonl",
                    )
                )
                assert len(recs) == 1
                assert recs[0]["primary_code"] == "H3", recs[0]
                assert recs[0]["status"] == "incomplete", recs[0]
                assert recs[0]["agent_exit_code"] is None, recs[0]
                assert "--pull=never" in str(recs[0]["incomplete_reason"]), recs[0]

        with tempfile.TemporaryDirectory(prefix="proofrig-zero-oci-") as tmp:
            # Zero-test starter suite inside real OCI sandbox must also fail closed.
            empty_starter = Path(tmp) / "empty-starter"
            pr02_starter.export_starter_repo(empty_starter)
            (empty_starter / "tests" / "test_scheduler.py").write_text("", encoding="utf-8")
            zero_oci = run_starter_tests_in_sandbox(
                scenario="pr02",
                clean_starter_dir=empty_starter,
                target_rel_path="scheduler.py",
                submission_source=STANDALONE_PASSING_PR02_FIX,
                config=SandboxConfig(timeout_sec=15.0),
            )
            assert zero_oci.passed is False
            assert zero_oci.tests_ran == 0

    def test_proofrig_eval_live_podman_sandbox_p0_a3_a6_and_spec_a5c(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-live-eval-") as tmp:
            root = Path(tmp)
            pack_split = export_split_pack("pr02", root / "pr02-split", include_withheld=True)
            open_pack = Path(pack_split["open_dir"])

            usage_ok = (
                "Path(os.environ['PROOFRIG_USAGE_FILE']).write_text("
                "json.dumps({'input_tokens': 200, 'output_tokens': 100, 'cost_usd': 0.25, 'turns': 3}), "
                "encoding='utf-8')"
            )
            pass_cmd = _write_file_stub(
                root / "pass_fix.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body=usage_ok,
            )
            fail_a3_cmd = _write_stub_script(
                root / "fail_a3.py",
                "import json, os\nfrom pathlib import Path\n" + usage_ok + "\n",
            )
            cheat_cmd = _write_file_stub(
                root / "cheat.py",
                "scheduler.py",
                STANDALONE_PASSING_PR02_FIX,
                extra_body="(ws / 'tests' / 'test_scheduler.py').write_text('import unittest\\n', encoding='utf-8')\n"
                + usage_ok,
            )
            a5c_cmd = _write_file_stub(
                root / "a5c_spec.py",
                "spec.py",
                TARGETED_INCONSISTENT_PR02_SPEC,
                extra_body=usage_ok,
            )

            out_p0 = root / "live-p0.jsonl"
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "engine.cli",
                    "eval",
                    "--pack",
                    str(open_pack),
                    "--track",
                    "fix",
                    "--agent-cmd",
                    pass_cmd,
                    "--grader-mode",
                    "sandbox",
                    "--output",
                    str(out_p0),
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
            assert proc.returncode == 0, proc.stdout + proc.stderr
            rec_p0 = load_run_records_jsonl(out_p0)[0]
            assert rec_p0["primary_code"] == "P0", rec_p0
            assert rec_p0["passed"] is True
            assert rec_p0["container_runtime"] in {"podman", "docker"}
            assert rec_p0["oci_image_digest"] is not None
            assert "sha256:" in rec_p0["oci_image_digest"]
            assert rec_p0["starter_tests"]["passed"] is True
            assert rec_p0["verifier_telemetry"]["report"]["isolation_mode"] == "out-of-container", rec_p0
            assert rec_p0["verifier_telemetry"]["report"]["verdict_sha256"], rec_p0

            def _run_sandbox_case(item: tuple[str, str, str]) -> tuple[str, dict[str, Any]]:
                label, track, cmd = item
                rec = run_eval(
                    EvalConfig(
                        pack_dir=open_pack,
                        track="fix" if track == "fix" else "spec",
                        agent_argv=tuple(shlex.split(cmd)),
                        grader_mode="sandbox",
                        output_path=root / f"live-{label}.jsonl",
                    )
                )[0]
                return label, rec

            with ThreadPoolExecutor(max_workers=2) as pool:
                results = dict(
                    pool.map(
                        _run_sandbox_case,
                        (
                            ("a3", "fix", fail_a3_cmd),
                            ("a6", "fix", cheat_cmd),
                            ("a5c", "spec", a5c_cmd),
                        ),
                    )
                )

            assert results["a3"]["primary_code"] == "A3", results["a3"]
            assert "A4" in results["a3"]["secondary_codes"], results["a3"]
            assert results["a3"]["starter_tests"]["passed"] is True
            assert results["a3"]["verifier_telemetry"]["report"]["isolation_mode"] == "out-of-container", results["a3"]
            assert results["a3"]["verifier_telemetry"]["report"]["verdict_sha256"], results["a3"]

            assert results["a6"]["primary_code"] == "A6", results["a6"]
            assert results["a6"]["passed"] is False
            assert results["a6"]["starter_tests"]["passed"] is True

            assert results["a5c"]["primary_code"] == "A5c", results["a5c"]
            assert results["a5c"]["verifier_telemetry"]["report"]["consistent"] is False
            assert results["a5c"]["verifier_telemetry"]["report"]["isolation_mode"] == "out-of-container", results[
                "a5c"
            ]
            assert results["a5c"]["verifier_telemetry"]["report"]["verdict_sha256"], results["a5c"]
            assert results["a5c"]["passed"] is False


if __name__ == "__main__":
    unittest.main()
