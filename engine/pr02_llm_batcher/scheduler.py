"""Local streaming inference with a deterministic CPU kernel and a virtual device clock."""

from dataclasses import dataclass, field

from .kv_cache import KvBlockPool, KvCacheOomError

EOS_TOKEN = 0


def sample(state: int, prompt_state: int, anchor: int, length: int, step: int) -> int:
    """Greedy CPU kernel. Mix the current state with attention to the prompt."""
    logits = ((state ^ anchor) * 2654435761 + prompt_state) & 0xFFFFFFFF
    if length <= 64:
        minimum, span = 48, 16
    elif (prompt_state >> 16) % 8 == 0:
        minimum, span = 320, 160
    else:
        minimum, span = 80, 112
    if step >= minimum and (step == minimum + span or (logits >> 12) % (span // 2) == 0):
        return EOS_TOKEN
    return logits % 32002 + 1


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

    def __init__(self, pool: KvBlockPool):
        self.pool = pool
        self.waiting: list[Stream] = []
        self.active: list[Stream] = []
        self.now = 0.0
        self.events: list[tuple[float, str, int]] = []

    def event(self, kind: str, stream: Stream) -> None:
        self.events.append((self.now, kind, stream.seq))

    def finish(self, stream: Stream, status: str) -> None:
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
        if self.active:
            return
        for stream in self.waiting[: self.batch_size]:
            try:
                self.start(stream, self.pool.blocks_for(len(stream.request.prompt)))
            except KvCacheOomError:
                self.event("prefill_oom", stream)
                self.finish(stream, "error")

    def prefill(self, stream: Stream, count: int) -> None:
        end = stream.position + count
        prompt = stream.request.prompt
        for i in range(stream.position, end):
            token = prompt[i] if i < len(prompt) else stream.output[i - len(prompt)]
            self.pool.append(stream.ticket, i, token)
        stream.position = end

    def decode(self, stream: Stream) -> None:
        # A transfer or an earlier microbatch can advance the clock again.
        if self.cancel_expired(stream):
            return
        if self.pool.allocated(stream.ticket):
            self.pool.promote(stream.ticket, stream.seq)
        self.pool.reserve(stream.seq, self.pool.blocks_for(stream.position + 1))
        length = len(stream.request.prompt)
        token = sample(
            self.pool.state(stream.seq, stream.position),
            self.pool.state(stream.seq, length),
            self.pool.state(stream.seq, min(length, 16)),
            length,
            len(stream.output) + 1,
        )
        self.pool.append(stream.seq, stream.position, token)
        stream.position += 1
        stream.output.append(token)
        stream.emitted_ms.append(self.now)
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
        for stream in self.active:
            if stream.position == stream.context_size:
                ready.append(stream)
            else:
                work += self.prepare(stream, stream.context_size)
        self.complete_step(work, ready)

    def complete_step(self, work: int, ready: list[Stream]) -> None:
        self.now += 1 + work / 64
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
        deadline = stream.request.cancel_ms
        # A completion exactly at the deadline wins. Poll before starting any more work.
        if deadline is None or deadline > self.now or (deadline == self.now and not polling):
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
                    self.now = min(future)
                    continue
                self.step()
        finally:
            for stream in self.active.copy() + self.waiting.copy():
                self.finish(stream, "aborted")
        return streams
