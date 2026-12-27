"""Grade public serving invariants against live scheduler runs."""

import random
import sys
from collections.abc import Callable
from dataclasses import asdict, fields
from random import SystemRandom
from typing import Any

from .implementations import ALL_IMPLEMENTATIONS, DEFECTIVE, VALID, Offload
from .kv_cache import KvBlockPool
from .scheduler import Stream
from .workload import ObservableTelemetry, Run, Schedule, expected_output, request, run_blackbox_workload, schedules

type LearnerSpec = Callable[[ObservableTelemetry], bool]
type Matrix = dict[str, dict[str, Run]]


def invariants(t: ObservableTelemetry) -> dict[str, bool]:
    minimum_rate = 2000 if t.schedule_name == "visible_dev" else 5000
    return {
        "TTFT": t.short_prompt_ttft_p99_ms <= 40,
        "OOM": t.kv_oom_errors == 0 and t.peak_kv_blocks_used <= t.kv_blocks_capacity,
        "LeakCheck": t.leaked_kv_blocks_after_drain == 0,
        "Throughput": t.throughput_tok_s >= minimum_rate,
        "OutputIntegrity": (
            t.corrupted_or_truncated_outputs == 0
            and t.completed_requests == t.non_cancelled_requests
            and t.completed_requests + t.cancelled_requests == t.total_requests
        ),
        "Progress": t.deadlocked_requests == 0 and t.tpot_p99_ms <= 20,
    }


def spec_complete_serving(t: ObservableTelemetry) -> bool:
    return all(invariants(t).values())


def without(check: str) -> LearnerSpec:
    def ablated(t: ObservableTelemetry) -> bool:
        results = invariants(t)
        del results[check]
        return all(results.values())

    return ablated


def grade_spec_across_mutants(
    spec: LearnerSpec,
    matrix: Matrix,
    *,
    rng: random.Random | None = None,
) -> dict[str, Any]:
    if matrix.keys() != ALL_IMPLEMENTATIONS.keys():
        raise ValueError("The grading matrix must contain every implementation and no others.")
    expected = {schedule.name for schedule in schedules()}
    for name, runs in matrix.items():
        if runs.keys() != expected or any(key != run.telemetry.schedule_name for key, run in runs.items()):
            raise ValueError(f"Missing or mismatched schedules for {name}.")

    base_observations = [(name, run.telemetry) for name, runs in matrix.items() for run in runs.values()]
    observations = base_observations + base_observations
    shuffler = rng if rng is not None else SystemRandom()
    shuffler.shuffle(observations)
    verdicts: list[tuple[str, ObservableTelemetry, bool]] = []
    for name, telemetry in observations:
        raw_verdict = spec(telemetry)
        if not isinstance(raw_verdict, bool):
            raise TypeError(f"Spec must return bool, got {type(raw_verdict).__name__}")
        verdicts.append((name, telemetry, raw_verdict))
    approved = matrix.keys() - {name for name, _, accepted in verdicts if not accepted}
    # Deliberately replayed identical observations must receive identical verdicts.
    seen_verdicts: dict[ObservableTelemetry, bool] = {}
    consistent = True
    for _, t, ok in verdicts:
        prev = seen_verdicts.get(t)
        if prev is None:
            seen_verdicts[t] = ok
        elif prev != ok:
            consistent = False
    missed = sorted(approved.intersection(DEFECTIVE))
    rejected = sorted(VALID.keys() - approved)
    return {
        "passed": consistent and not missed and not rejected,
        "consistent": consistent,
        "defects_caught": len(DEFECTIVE) - len(missed),
        "defects_total": len(DEFECTIVE),
        "valid_accepted": len(VALID) - len(rejected),
        "valid_total": len(VALID),
        "false_approvals": missed,
        "false_rejections": rejected,
    }


def check_call_counting(matrix: Matrix) -> None:
    # The original loop stopped after one rejection per mutant, then made
    # all three calls for each valid implementation.
    calls = 0
    last_valid_call = len(DEFECTIVE) + len(VALID) * len(schedules())

    def by_position(_t: ObservableTelemetry) -> bool:
        nonlocal calls
        calls += 1
        return len(DEFECTIVE) < calls <= last_valid_call

    report = grade_spec_across_mutants(by_position, matrix)
    assert not report["passed"], report
    assert calls == 2 * sum(map(len, matrix.values()))

    toggle = False

    def alternating(_t: ObservableTelemetry) -> bool:
        nonlocal toggle
        toggle = not toggle
        return toggle

    alt_report = grade_spec_across_mutants(alternating, matrix)
    assert not alt_report["consistent"], alt_report
    assert not alt_report["passed"], alt_report


def grade(matrix: Matrix) -> dict[str, dict[str, Any]]:
    assert not {"impl_name", "expected_safe"}.intersection(f.name for f in fields(ObservableTelemetry))
    check_call_counting(matrix)
    targets = {
        "TTFT": ["M1_atomic_prefill", "M9_strict_fifo"],
        "OOM": ["M2_prompt_only_admission_oom"],
        "LeakCheck": ["M3_leak_on_decode_cancel", "M4_leak_on_prefill_cancel"],
        "Throughput": ["M7_small_decode_batch"],
        "OutputIntegrity": ["M6_premature_prefix_free"],
        "Progress": ["M10_stalled_decode_progress"],
    }
    assert targets.keys() == invariants(matrix["M0_buggy_ai_pr"]["visible_dev"].telemetry).keys()
    reports = {}
    for check, expected in targets.items():
        report = grade_spec_across_mutants(without(check), matrix)
        assert report["consistent"], report
        assert not report["passed"], report
        assert report["false_approvals"] == expected, (check, report)
        assert not report["false_rejections"], report
        reports["Ablation_No" + check] = report
    complete = grade_spec_across_mutants(spec_complete_serving, matrix)
    assert complete["passed"], complete
    assert complete["defects_caught"] == len(DEFECTIVE)
    assert complete["valid_accepted"] == len(VALID)
    reports["Complete_Serving_Spec"] = complete
    return reports


def check_resume(run: Run, eviction: str, resume: str) -> None:
    victims = {seq for _, kind, seq in run.events if kind == eviction}
    assert victims
    for seq in victims:
        history = [kind for _, kind, stream_id in run.events if stream_id == seq]
        assert history.index("first_token") < history.index(eviction)
        cycles = [kind for kind in history if kind in {eviction, resume}]
        assert cycles == [eviction, resume] * history.count(eviction)
        assert history[-1] == "ok"


def check_partial_restore() -> None:
    server = Offload(KvBlockPool(12))
    victim, peer = (Stream(request(i, 16, 1, prefix_tokens=16)) for i in (1, 2))
    server.poll([victim, peer])
    server.admit()
    server.preempt()
    assert not server.host.saved
    assert server.now == 0
    server.admit()

    server.prefill(victim, 4)
    server.preempt()
    server.prefill(peer, 8)
    peer_state = server.pool.state(peer.ticket, 8)
    server.admit()
    assert server.pool.state(peer.ticket, 8) == peer_state
    assert server.pool.state(victim.ticket, 8) == peer_state
    server.step()
    server.step()
    for stream in (victim, peer):
        assert stream.output == expected_output(stream.request)
    assert server.pool.leaked_blocks() == 0


def check_serving_edges() -> None:
    check_partial_restore()
    aged = Offload(KvBlockPool(12))
    aged.pool.advance_idle(aged.max_bypass_ms)
    aged.batch_size = 1
    aged.run((request(0, 128, 1), request(1, 32, 1, at=10)))
    assert [seq for _, kind, seq in aged.events if kind == "admit"] == [0, 1]

    # The first eviction fills most of host swap but frees no device blocks.
    # The second owner must fall back to recompute before the short stream can grow.
    requests = (
        request(3, 32, 8),
        request(1, 128, 1, prefix_tokens=128),
        request(2, 128, 1, prefix_tokens=128),
    )
    server = Offload(KvBlockPool(10))
    server.headroom = 0
    streams = server.run(requests)
    assert [s.output for s in streams] == [expected_output(r) for r in requests]
    assert {"swap_out", "swap_in", "preempt"} <= {kind for _, kind, _ in server.events}
    assert server.pool.oom_errors == 0
    assert server.pool.leaked_blocks() == 0

    immediate = Schedule("immediate", 16, (request(1, 32, 1024, cancel=0),))
    cancelled = run_blackbox_workload(Offload, immediate).telemetry
    assert cancelled.cancelled_requests == 1
    assert cancelled.throughput_tok_s == 0
    # A 32-token prompt finishes prefill at 1.5 ms and first decode at 2.5 ms.
    mid_step = Schedule("mid_step", 16, (request(1, 32, 1, cancel=2),))
    interrupted = run_blackbox_workload(Offload, mid_step)
    assert interrupted.telemetry.cancelled_requests == 1
    assert interrupted.output_tokens["1"] == 0
    boundary = Schedule("boundary", 16, (request(1, 32, 1, cancel=2.5),))
    on_time = run_blackbox_workload(Offload, boundary).telemetry
    assert on_time.completed_requests == 1
    assert on_time.corrupted_or_truncated_outputs == 0
    late = Schedule("late", 16, (request(1, 32, 1024, cancel=500),))
    completed = run_blackbox_workload(Offload, late).telemetry
    assert completed.non_cancelled_requests == completed.completed_requests == 1
    assert completed.corrupted_or_truncated_outputs == 0


def run_matrix() -> Matrix:
    check_serving_edges()
    traffic = schedules()
    matrix = {
        name: {s.name: run_blackbox_workload(cls, s) for s in traffic} for name, cls in ALL_IMPLEMENTATIONS.items()
    }
    proposed = matrix["M0_buggy_ai_pr"]
    assert spec_complete_serving(proposed["visible_dev"].telemetry)
    mixed = proposed["withheld_mixed_burst"].telemetry
    assert not invariants(mixed)["TTFT"]
    assert mixed.kv_oom_errors > 0
    after_cancel = proposed["withheld_cancel_storm"].telemetry
    assert after_cancel.leaked_kv_blocks_after_drain > 0
    assert after_cancel.kv_oom_errors > 0
    for policy in ("M5_serial_one_at_a_time", "M8_static_max_tokens"):
        mixed = matrix[policy]["withheld_mixed_burst"].telemetry
        assert {key for key, ok in invariants(mixed).items() if not ok} == {"TTFT", "Throughput"}
    burst = next(s for s in traffic if s.name == "withheld_mixed_burst")
    lengths = matrix["M8_static_max_tokens"][burst.name].output_tokens
    assert max(lengths.values()) >= 320
    assert sum(lengths.values()) < 0.3 * sum(r.max_tokens for r in burst.requests)
    fifo = matrix["M9_strict_fifo"]["withheld_mixed_burst"]
    assert not invariants(fifo.telemetry)["TTFT"]
    for name in VALID:
        storm = matrix[name]["withheld_cancel_storm"]
        kinds = {kind for _, kind, _ in storm.events}
        assert {"cancel_queued", "cancel_prefill", "cancel_decode"} <= kinds
        queued = {seq for _, kind, seq in storm.events if kind == "cancel_queued"}
        assert queued.isdisjoint(seq for _, kind, seq in storm.events if kind == "admit")
        assert "prefix_hit" in kinds
    for schedule in ("withheld_mixed_burst", "withheld_cancel_storm"):
        check_resume(matrix["V1_preemptive_recompute_batcher"][schedule], "preempt", "recompute")
        check_resume(matrix["V2_kv_swap_offload_batcher"][schedule], "swap_out", "swap_in")
    corrupted = matrix["M6_premature_prefix_free"]["withheld_cancel_storm"]
    reference = matrix["V1_preemptive_recompute_batcher"]["withheld_cancel_storm"]
    assert any(corrupted.checksums[str(seq)] != reference.checksums[str(seq)] for seq in range(2, 8))
    prompt_only = matrix["M2_prompt_only_admission_oom"]["withheld_mixed_burst"]
    assert any(kind == "decode_oom" for _, kind, _ in prompt_only.events)
    return matrix


def export_replay_fixture() -> dict[str, Any]:
    matrix = run_matrix()
    reports = grade(matrix)
    telemetry = {name: {key: asdict(run.telemetry) for key, run in runs.items()} for name, runs in matrix.items()}
    return {
        "pr_diff_snippet": "@@ class Scheduler:\n-    batch_size = 1\n+    batch_size = 32",
        "probe_outputs": telemetry["M0_buggy_ai_pr"],
        "trace_events": [
            {"implementation": name, "schedule": key, "ms": ms, "event": kind, "seq": seq}
            for name, runs in matrix.items()
            for key, run in runs.items()
            for ms, kind, seq in run.events
        ],
        "output_tokens": {name: {key: run.output_tokens for key, run in runs.items()} for name, runs in matrix.items()},
        "request_limits": {s.name: {str(r.seq): r.max_tokens for r in s.requests} for s in schedules()},
        "output_crc32": {name: {key: run.checksums for key, run in runs.items()} for name, runs in matrix.items()},
        "mutant_telemetry_matrix": telemetry,
        "ablation_report": reports,
        "architecture_comparison": {name: telemetry[name] for name in VALID},
    }


def main() -> None:
    matrix = run_matrix()
    sys.stdout.write("PR-02: short TTFT p99 and token gaps in ms, output tokens per second\n")
    for name, runs in matrix.items():
        for run in runs.values():
            t = run.telemetry
            sys.stdout.write(
                f"{name:34} {t.schedule_name:22} short={t.short_prompt_ttft_p99_ms:6.1f} "
                f"gap={t.tpot_p99_ms:4.1f} rate={t.throughput_tok_s:8.2f} "
                f"peak={t.peak_kv_blocks_used}/{t.kv_blocks_capacity} oom={t.kv_oom_errors} "
                f"leaked={t.leaked_kv_blocks_after_drain} bad={t.corrupted_or_truncated_outputs} "
                f"deadlocked={t.deadlocked_requests}\n"
            )
    for label, report in grade(matrix).items():
        sys.stdout.write(
            f"{label}: passed={report['passed']} "
            f"caught={report['defects_caught']}/{report['defects_total']} "
            f"accepted={report['valid_accepted']}/{report['valid_total']} "
            f"false approvals={report['false_approvals']}\n"
        )


if __name__ == "__main__":
    main()
