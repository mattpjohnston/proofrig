"""Client traffic, independent token oracle and stream measurements."""

from dataclasses import dataclass
from functools import cache
from itertools import pairwise
from math import ceil
from struct import pack
from zlib import crc32

from .kv_cache import KvBlockPool
from .scheduler import EOS_TOKEN, Request, Scheduler, sample


@dataclass(frozen=True)
class Schedule:
    name: str
    capacity: int
    requests: tuple[Request, ...]


def request(
    seq: int,
    length: int,
    decode: int,
    at: int = 0,
    cancel: float | None = None,
    *,
    prefix_tokens: int = 0,
    content_id: int | None = None,
) -> Request:
    prefix = tuple(range(prefix_tokens))
    source = seq if content_id is None else content_id
    tail = tuple((source * 17 + i) % 32003 for i in range(length - prefix_tokens))
    return Request(seq, prefix + tail, decode, at, cancel)


@cache
def schedules() -> tuple[Schedule, ...]:
    visible = tuple(
        request(i, n, 128, prefix_tokens=512 if n >= 1024 else 0) for i, n in enumerate((32, 256, 64, 1024, 1024))
    )
    burst = (
        *(
            request(i, n, 2048 if i % 2 else 1536, prefix_tokens=512)
            for i, n in enumerate((1536, 1536, 1536, 1536, 1536, 1536, 1024, 2048))
        ),
        *(request(i, (32, 48, 64)[i % 3], 1024, 4 + 3 * (i - 8)) for i in range(8, 17)),
        *(request(i, 256, 1024, 320 + 4 * (i - 17), prefix_tokens=128) for i in range(17, 41)),
    )
    storm = (
        request(0, 1024, 1536, cancel=75, prefix_tokens=512),
        request(1, 1536, 2048, cancel=39, prefix_tokens=512),
        *(request(i, 1536, 2048, prefix_tokens=512, content_id=i + 20) for i in range(2, 8)),
        request(8, 2048, 1536, 8, 18, prefix_tokens=512),
        *(request(i, (32, 48, 64)[i % 3], 1024, 50 + 4 * (i - 9)) for i in range(9, 17)),
        *(request(i, 256, 1024, 280 + 4 * (i - 17)) for i in range(17, 33)),
    )
    return (
        Schedule("visible_dev", 256, visible),
        Schedule("withheld_mixed_burst", 512, burst),
        Schedule("withheld_cancel_storm", 512, storm),
    )


def expected_output(r: Request) -> list[int]:
    state = 1
    anchor = 1
    for i, token in enumerate(r.prompt):
        state = (257 * state + token + 1) % (2**32)
        if i < 16:
            anchor = state
    prompt_state = state
    output = []
    for step in range(1, r.max_tokens + 1):
        token = sample(state, prompt_state, anchor, len(r.prompt), step)
        output.append(token)
        if token == EOS_TOKEN:
            break
        state = (257 * state + token + 1) % (2**32)
    return output


@dataclass(frozen=True, slots=True)
class ObservableTelemetry:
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


def p99(values: list[float]) -> float:
    return sorted(values)[ceil(0.99 * len(values)) - 1] if values else 0.0


@dataclass(frozen=True)
class Run:
    telemetry: ObservableTelemetry
    events: list[tuple[float, str, int]]
    checksums: dict[str, str]
    output_tokens: dict[str, int]


def run_blackbox_workload(cls: type[Scheduler], schedule: Schedule) -> Run:
    pool = KvBlockPool(schedule.capacity)
    server = cls(pool)
    streams = server.run(schedule.requests)
    first: list[float] = []
    short: list[float] = []
    gaps: list[float] = []
    checksums = {}
    corrupted = 0
    expected_cancels = 0
    for r, s in zip(schedule.requests, streams, strict=True):
        checksums[str(r.seq)] = f"{crc32(pack(f'<{len(s.output)}H', *s.output)):08x}"
        expected = expected_output(r)
        finished_at = s.emitted_ms[-1] if s.status == "ok" and s.emitted_ms else None
        should_cancel = r.cancel_ms is not None and (finished_at is None or finished_at > r.cancel_ms)
        expected_cancels += should_cancel
        if s.status == "cancelled":
            expected = expected[: len(s.output)]
        if s.output != expected or s.seq != r.seq or (s.status == "cancelled") != should_cancel:
            corrupted += 1
        if s.emitted_ms:
            first.append(s.emitted_ms[0] - r.arrival_ms)
            if len(r.prompt) <= 64:
                short.append(first[-1])
            gaps.extend(b - a for a, b in pairwise(s.emitted_ms))
    telemetry = ObservableTelemetry(
        schedule.name,
        len(streams),
        len(streams) - expected_cancels,
        sum(s.status == "ok" for s in streams),
        sum(s.status == "cancelled" for s in streams),
        p99(first),
        p99(short),
        p99(gaps),
        round(1000 * sum(len(s.output) for s in streams) / server.now, 2) if server.now else 0.0,
        pool.oom_errors,
        pool.peak_blocks_used,
        pool.total_blocks,
        pool.leaked_blocks(),
        corrupted,
        sum(s.status in {"pending", "aborted", "open"} for s in streams),
    )
    return Run(telemetry, server.events, checksums, {str(s.seq): len(s.output) for s in streams})
