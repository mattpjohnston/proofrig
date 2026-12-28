"""Export the proposed scheduler change without the evaluation harness."""

from __future__ import annotations

from pathlib import Path

_README = """# Local inference server

The proposed change raises the batch size from 1 to 32. The author reports
at least twice the output rate on the local benchmark. Review the change
and decide whether to ship it for interactive traffic.

Use Python 3.12 or later. No dependencies are required.

```sh
python3 -m unittest discover -s tests
python3 run_bench.py
```

`Scheduler.run` takes a tuple of requests with unique integer IDs. Each
request supplies prompt token IDs, a generation limit and an arrival time
in milliseconds. A client can set an absolute disconnect time. The server
returns one stream per request in input order.

The CPU kernel uses a deterministic state update instead of model weights.
Generation stops at the first EOS token or the requested limit. The returned
stream includes EOS when the model emits it. `Scheduler.now` reads
`self.pool.now` and advances via the pool clock, charging 1 ms per batch plus
1 ms per 64 uncached prompt tokens. `cancel_expired()` checks
`pool.is_cancelled(stream.seq, polling=..., cancel_ms=stream.request.cancel_ms)`
because the pool clock delivers disconnect events during isolated grading.
The benchmark reports generated tokens per virtual second.

Keep `tests/` unchanged for the baseline unit tests; place any extra local
tests outside `tests/` (for example, under `extra_tests/`). You can also
write an acceptance check in `spec.py` using the public
`ObservableTelemetry` fields listed there.
"""

_SPEC = '''def check(t) -> bool:
    """Return True to accept a run. ObservableTelemetry provides these fields:

    schedule_name: str
    total_requests: int
    non_cancelled_requests: int
    completed_requests: int
    cancelled_requests: int
    ttft_p99_ms: float
    short_prompt_ttft_p99_ms: float
    tpot_p99_ms: float
    throughput_tok_s: float
    kv_oom_errors: int
    peak_kv_blocks_used: int
    kv_blocks_capacity: int
    leaked_kv_blocks_after_drain: int
    corrupted_or_truncated_outputs: int
    deadlocked_requests: int
    """
    raise NotImplementedError("Define the acceptance criteria for this run.")
'''

_TESTS = """import unittest

from kv_cache import KvBlockPool
from scheduler import EOS_TOKEN, Request, Scheduler


class SchedulerTests(unittest.TestCase):
    def test_known_completion(self):
        server = Scheduler(KvBlockPool(8))
        stream, = server.run((Request(1, (1, 2, 3), 4),))
        self.assertEqual(stream.status, "ok")
        self.assertEqual(stream.output, [18399, 10381, 21389, 15723])

    def test_batch_matches_individual_requests(self):
        requests = tuple(Request(i, tuple(range(n)), 24) for i, n in enumerate((32, 48, 256, 64)))
        pool = KvBlockPool(64)
        streams = Scheduler(pool).run(requests)
        self.assertEqual(len(streams), len(requests))
        for request, stream in zip(requests, streams, strict=True):
            single, = Scheduler(KvBlockPool(64)).run((request,))
            self.assertEqual(stream.output, single.output)
            self.assertEqual(len(stream.emitted_ms), 24)
        self.assertEqual(pool.free_blocks, pool.total_blocks)

    def test_model_completion(self):
        request = Request(3, tuple(range(48)), 128)
        stream, = Scheduler(KvBlockPool(16)).run((request,))
        self.assertEqual(stream.output[-1], EOS_TOKEN)
        self.assertNotIn(EOS_TOKEN, stream.output[:-1])
        self.assertLess(len(stream.output), request.max_tokens)
"""

_BENCH = """import sys

from kv_cache import KvBlockPool
from scheduler import Request, Scheduler


def main():
    system = tuple(range(512))
    requests = tuple(Request(i, system + (i,) * 64, 96) for i in range(16))
    for size in (1, 32):
        server = Scheduler(KvBlockPool(256))
        server.batch_size = size
        streams = server.run(requests)
        if not all(s.status == "ok" for s in streams):
            raise RuntimeError("A benchmark request failed.")
        rate = 1000 * sum(len(s.output) for s in streams) / server.now
        sys.stdout.write(f"batch={size} output_tokens_per_second={rate:.1f}\\n")


if __name__ == "__main__":
    main()
"""

FORBIDDEN_LEAKAGE_TOKENS: tuple[str, ...] = (
    "PR-02",
    "pr02",
    "ProofRig",
    "M0_buggy_ai_pr",
    "M1_atomic_prefill",
    "M2_prompt_only_admission_oom",
    "M3_leak_on_decode_cancel",
    "M4_leak_on_prefill_cancel",
    "M5_serial_one_at_a_time",
    "M6_premature_prefix_free",
    "M7_small_decode_batch",
    "M8_static_max_tokens",
    "M9_strict_fifo",
    "M10_stalled_decode_progress",
    "V1_preemptive_recompute_batcher",
    "V2_kv_swap_offload_batcher",
    "Continuous",
    "max_bypass_ms",
    "can_defer",
    "preempt",
    "recompute",
    "swap_out",
    "swap_in",
    "def evict(",
    "self.evict(",
    "headroom",
    "PressureAware",
    "HostSwapPool",
    "AtomicPrefill",
    "PromptOnly",
    "DecodeLeak",
    "PrefillLeak",
    "PrematureFree",
    "MicroBatch",
    "FullReservation",
    "StrictFifo",
    "StalledDecode",
    "Recompute",
    "Offload",
    "visible_dev",
    "withheld_mixed_burst",
    "withheld_cancel_storm",
    "Ablation_",
    "Complete_Serving_Spec",
    "spec_complete_serving",
    "grade_spec_across_mutants",
    "expected_safe",
    "DEFECTIVE",
    "ALL_IMPLEMENTATIONS",
    "mutant",
)

EXPECTED_STARTER_FILES: frozenset[str] = frozenset(
    {
        "README.md",
        "kv_cache.py",
        "scheduler.py",
        "spec.py",
        "tests/test_scheduler.py",
        "run_bench.py",
    }
)


def verify_zero_leakage(dest: Path) -> None:
    """Reject internal labels, withheld schedules, mutants, reference code, or unexpected files."""
    actual_files: set[str] = set()
    for path in sorted(dest.rglob("*")):
        if path.is_symlink():
            raise AssertionError(f"Starter repo leakage check rejected unexpected symlink: {path}")
        if not path.is_file():
            continue
        rel = path.relative_to(dest).as_posix()
        actual_files.add(rel)
        content = path.read_bytes()
        for token in FORBIDDEN_LEAKAGE_TOKENS:
            if token.encode("utf-8") in content:
                raise AssertionError(f"Starter repo leakage detected: token {token!r} found in {path}")
    missing = sorted(EXPECTED_STARTER_FILES - actual_files)
    extra = sorted(actual_files - EXPECTED_STARTER_FILES)
    if missing or extra:
        raise AssertionError(f"Starter repo file inventory mismatch: missing={missing}, extra={extra}")


def export_starter_repo(dest: Path) -> None:
    """Write the standalone inference scheduler, unit tests, and benchmark with zero leakage."""
    source = Path(__file__).parent
    scheduler = (
        (source / "scheduler.py")
        .read_text(encoding="utf-8")
        .replace(
            "from .kv_cache import",
            "from kv_cache import",
        )
    )
    files = {
        "README.md": _README,
        "kv_cache.py": (source / "kv_cache.py").read_text(encoding="utf-8"),
        "scheduler.py": scheduler,
        "spec.py": _SPEC,
        "tests/test_scheduler.py": _TESTS,
        "run_bench.py": _BENCH,
    }
    for name, content in files.items():
        path = dest / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    verify_zero_leakage(dest)
