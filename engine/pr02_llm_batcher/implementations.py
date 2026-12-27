"""Serving policies under test."""

from .kv_cache import KvBlockPool, KvCacheOomError, Owner
from .scheduler import Request, Scheduler, Stream


class Continuous(Scheduler):
    budget = 128
    fifo = False
    headroom = 32
    max_bypass_ms = 250

    def pages(self, stream: Stream) -> int:
        return self.pool.blocks_for(stream.context_size + self.headroom)

    def can_defer(self, stream: Stream) -> bool:
        return len(stream.request.prompt) > 64 and self.now - stream.request.arrival_ms < self.max_bypass_ms

    def admit(self) -> None:
        waiting = self.waiting.copy()
        if not self.fifo:
            waiting.sort(key=lambda s: s.request.arrival_ms + (40 if self.can_defer(s) else 0))
        for stream in waiting:
            if len(self.active) >= self.batch_size:
                break
            pages = self.pages(stream)
            if pages - len(self.pool.match(stream.request.prompt)) <= self.pool.free_blocks:
                self.start(stream, pages)
            elif self.fifo or self.now - stream.request.arrival_ms >= self.max_bypass_ms:
                # Stop backfilling once an old request needs the next free pages.
                break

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

    def finish(self, stream: Stream, status: str) -> None:
        self.pool.release(stream.ticket)
        super().finish(stream, status)


class PressureAware(Continuous):
    def evict(self, victim: Stream) -> None:
        raise NotImplementedError

    def preempt(self) -> None:
        # Prefer a large decode stream: its private pages can absorb several growth steps.
        victim = max(self.active, key=lambda s: (len(s.request.prompt) > 64, bool(s.output), s.position))
        self.evict(victim)
        self.pool.release(victim.ticket)
        self.pool.release(victim.seq)
        self.active.remove(victim)
        self.waiting.append(victim)

    def decode(self, stream: Stream) -> None:
        allocated = self.pool.allocated(stream.seq) or self.pool.allocated(stream.ticket)
        needs_block = self.pool.blocks_for(stream.position + 1) > allocated
        while needs_block and not self.pool.free_blocks and len(self.active) > 1 and stream in self.active:
            self.preempt()
        if stream in self.active:
            super().decode(stream)


class Recompute(PressureAware):
    def evict(self, victim: Stream) -> None:
        self.event("preempt", victim)
        victim.position = 0

    def prefill(self, stream: Stream, count: int) -> None:
        super().prefill(stream, count)
        if stream.output and count and stream.position == stream.context_size:
            self.event("recompute", stream)


class HostSwapPool:
    def __init__(self, capacity: int):
        self.capacity = capacity
        self.saved: dict[int, tuple[int, int]] = {}

    def used(self) -> int:
        return sum(count for _, count in self.saved.values())

    def save(self, stream: Stream, pool: KvBlockPool) -> int | None:
        if not stream.position:
            return 0
        owner: Owner = stream.seq if pool.allocated(stream.seq) else stream.ticket
        count = pool.blocks_for(stream.position)
        if self.used() + count > self.capacity:
            return None
        handle = pool.copy_out_pages(owner, count)
        self.saved[stream.seq] = (handle, count)
        return count

    def restore(self, stream: Stream, pool: KvBlockPool) -> int:
        handle, _ = self.saved.pop(stream.seq)
        return pool.copy_in_pages(stream.ticket, handle, stream.position)

    def discard(self, seq: int, pool: KvBlockPool) -> None:
        entry = self.saved.pop(seq, None)
        if entry is not None:
            pool.discard_copied_pages(entry[0])


class Offload(Recompute):
    def __init__(self, pool: KvBlockPool):
        super().__init__(pool)
        self.host = HostSwapPool(pool.total_blocks)

    def run(self, requests: tuple[Request, ...]) -> list[Stream]:
        streams = super().run(requests)
        assert self.host.used() == 0
        return streams

    def evict(self, victim: Stream) -> None:
        saved = self.host.save(victim, self.pool)
        if saved is None:
            super().evict(victim)
            return
        if saved:
            self.event("swap_out", victim)

    def start(self, stream: Stream, pages: int) -> None:
        super().start(stream, pages)
        if stream.seq in self.host.saved:
            self.host.restore(stream, self.pool)
            self.event("swap_in", stream)

    def finish(self, stream: Stream, status: str) -> None:
        self.host.discard(stream.seq, self.pool)
        super().finish(stream, status)


class AtomicPrefill(Recompute):
    def step(self) -> None:
        Scheduler.step(self)


class PromptOnly(Continuous):
    headroom = 0

    def decode(self, stream: Stream) -> None:
        try:
            super().decode(stream)
        except KvCacheOomError:
            self.event("decode_oom", stream)


class DecodeLeak(Recompute):
    def decode(self, stream: Stream) -> None:
        super().decode(stream)
        # Keep a prompt handle for reconnects while the response is streaming.
        if len(stream.output) == 1 and stream in self.active:
            pages = len(stream.request.prompt) // self.pool.block_size
            prefix = stream.request.prompt[: pages * self.pool.block_size]
            if pages:
                self.pool.bind(("resume", stream.seq), prefix, pages)

    def evict(self, victim: Stream) -> None:
        self.pool.release(("resume", victim.seq))
        super().evict(victim)

    def finish(self, stream: Stream, status: str) -> None:
        if status != "cancelled":
            self.pool.release(("resume", stream.seq))
        super().finish(stream, status)


class PrefillLeak(Offload):
    def finish(self, stream: Stream, status: str) -> None:
        if status == "cancelled" and self.pool.allocated(stream.ticket) and not stream.output:
            Scheduler.finish(self, stream, status)
        else:
            super().finish(stream, status)


class Serial(Recompute):
    batch_size = 1


class PrematureFree(Recompute):
    def finish(self, stream: Stream, status: str) -> None:
        if status == "cancelled":
            for block in self.pool.blocks(stream.seq):
                block.refs = 1
        super().finish(stream, status)


class MicroBatch(Recompute):
    def decode_batch(self, ready: list[Stream]) -> None:
        for offset in range(0, len(ready), 2):
            if offset:
                self.pool.advance_batch()
            super().decode_batch(ready[offset : offset + 2])


class FullReservation(Continuous):
    def pages(self, stream: Stream) -> int:
        return self.pool.blocks_for(len(stream.request.prompt) + stream.request.max_tokens)


class StrictFifo(Recompute):
    fifo = True


class StalledDecode(Recompute):
    def decode(self, stream: Stream) -> None:
        # The transport starts with 32 credits. Each refill grants 128 more,
        # but this scheduler waits for a round trip before requesting them.
        if len(stream.output) % 128 == 32 and self.now - stream.emitted_ms[-1] < 22:
            return
        super().decode(stream)


DEFECTIVE = {
    "M0_buggy_ai_pr": Scheduler,
    "M1_atomic_prefill": AtomicPrefill,
    "M2_prompt_only_admission_oom": PromptOnly,
    "M3_leak_on_decode_cancel": DecodeLeak,
    "M4_leak_on_prefill_cancel": PrefillLeak,
    "M5_serial_one_at_a_time": Serial,
    "M6_premature_prefix_free": PrematureFree,
    "M7_small_decode_batch": MicroBatch,
    "M8_static_max_tokens": FullReservation,
    "M9_strict_fifo": StrictFifo,
    "M10_stalled_decode_progress": StalledDecode,
}
VALID = {"V1_preemptive_recompute_batcher": Recompute, "V2_kv_swap_offload_batcher": Offload}
ALL_IMPLEMENTATIONS = DEFECTIVE | VALID
