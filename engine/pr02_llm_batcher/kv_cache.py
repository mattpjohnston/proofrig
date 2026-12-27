"""Paged KV storage with a live prefix index and virtual device clock."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass

type Owner = int | tuple[str, int]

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


class KvCacheOomError(RuntimeError):
    """The device cannot satisfy a page request."""


@dataclass(eq=False, slots=True)
class Block:
    values: list[int]
    refs: int = 1
    ready: bool = False
    key: tuple[Block | None, tuple[int, ...]] | None = None


class KvBlockPool:
    def __init__(self, total_blocks: int, block_size: int = 16):
        if min(total_blocks, block_size) < 1:
            raise ValueError("Block count and size must be positive.")
        self.block_size = block_size
        self.total_blocks = total_blocks
        self.peak_blocks_used = 0
        self.oom_errors = 0
        self._now = 0.0
        self._pending_work = 0
        self._free = [[0] * block_size for _ in range(total_blocks)]
        self._tables: dict[Owner, list[Block]] = {}
        self._index: dict[tuple[Block | None, tuple[int, ...]], Block] = {}
        self._copied_pages: dict[int, list[list[int]]] = {}
        self._next_copy_handle = 1

    @property
    def now(self) -> float:
        return self._now

    @property
    def free_blocks(self) -> int:
        return len(self._free)

    def blocks_for(self, tokens: int) -> int:
        return (tokens + self.block_size - 1) // self.block_size

    def blocks(self, owner: Owner) -> tuple[Block, ...]:
        return tuple(self._tables.get(owner, ()))

    def allocated(self, owner: Owner) -> int:
        return len(self._tables.get(owner, []))

    def match(self, prompt: tuple[int, ...]) -> list[Block]:
        blocks = []
        parent = None
        for end in range(self.block_size, len(prompt) + 1, self.block_size):
            parent = self._index.get((parent, prompt[end - self.block_size : end]))
            if parent is None:
                break
            blocks.append(parent)
        return blocks

    def _check(self, extra: int) -> None:
        if extra > self.free_blocks:
            self.oom_errors += 1
            raise KvCacheOomError(f"Need {extra} pages, {self.free_blocks} free.")

    def reserve(self, owner: Owner, blocks: int) -> None:
        extra = blocks - self.allocated(owner)
        if extra > 0:
            self._check(extra)
            self._tables.setdefault(owner, []).extend(Block(self._free.pop()) for _ in range(extra))
            self.peak_blocks_used = max(self.peak_blocks_used, self.total_blocks - self.free_blocks)

    def bind(self, owner: Owner, prompt: tuple[int, ...], blocks: int) -> None:
        if owner in self._tables or blocks < self.blocks_for(len(prompt)):
            raise ValueError("Expected a new page table large enough for the prompt.")
        shared = self.match(prompt)
        self._check(blocks - len(shared))
        for block in shared:
            block.refs += 1
        start = len(shared)
        self._tables[owner] = shared
        self.reserve(owner, blocks)
        # The parent is part of the key: identical text after different histories is not reusable.
        for i in range(start, len(prompt) // self.block_size):
            offset = i * self.block_size
            key = (shared[i - 1] if i else None, prompt[offset : offset + self.block_size])
            shared[i].key = key
            self._index[key] = shared[i]

    def promote(self, owner: Owner, seq: int) -> None:
        if seq in self._tables:
            raise ValueError("Stream already active.")
        self._tables[seq] = self._tables.pop(owner)

    def release(self, owner: Owner) -> None:
        for block in self._tables.pop(owner, []):
            block.refs -= 1
            if not block.refs:
                if block.key is not None:
                    del self._index[block.key]
                self._free.append(block.values)

    def leaked_blocks(self) -> int:
        return self.total_blocks - self.free_blocks

    def cached_tokens(self, owner: Owner, position: int) -> int:
        table = self._tables[owner]
        page = position // self.block_size
        while page < len(table) and table[page].ready and table[page].key is not None:
            page += 1
        return max(position, page * self.block_size)

    def state(self, owner: Owner, position: int) -> int:
        if not position:
            return 1
        page, offset = divmod(position - 1, self.block_size)
        return self._tables[owner][page].values[offset]

    def _write_token(self, owner: Owner, position: int, token: int) -> None:
        if position < 0:
            raise ValueError("Token position must be non-negative.")
        page, offset = divmod(position, self.block_size)
        table = self._tables.get(owner)
        if table is None or page >= len(table):
            raise ValueError(f"Page {page} is not allocated for owner {owner!r}.")
        block = table[page]
        previous = self.state(owner, position)
        block.values[offset] = (previous * 257 + token + 1) & 0xFFFFFFFF
        if offset == self.block_size - 1:
            block.ready = True

    def append(self, owner: Owner, position: int, token: int) -> None:
        self._write_token(owner, position, token)
        self._pending_work += 1

    def append_tokens(self, owner: Owner, start_position: int, tokens: Sequence[int]) -> int:
        if start_position < 0:
            raise ValueError("Start position must be non-negative.")
        if not tokens:
            return 0
        for offset_idx, token in enumerate(tokens):
            self._write_token(owner, start_position + offset_idx, token)
        count = len(tokens)
        self._pending_work += count
        return count

    def finish_prefill_step(self) -> float:
        self._now += 1.0 + self._pending_work / 64.0
        self._pending_work = 0
        return self._now

    def advance_idle(self, target_ms: float) -> float:
        if isinstance(target_ms, bool) or not math.isfinite(target_ms):
            raise ValueError("Target clock must be a finite number.")
        if target_ms < self._now:
            raise ValueError("Clock cannot move backwards.")
        if self._tables:
            raise ValueError("Cannot advance idle clock while pages are allocated.")
        if self._pending_work:
            raise ValueError("Cannot advance idle clock with pending token writes.")
        self._now = float(target_ms)
        return self._now

    def advance_batch(self) -> float:
        self._now += 1.0
        return self._now

    def is_cancelled(self, seq: int, *, polling: bool = False, cancel_ms: float | None = None) -> bool:
        _ = seq
        return cancel_ms is not None and (cancel_ms < self._now or (cancel_ms == self._now and polling))

    def decode_token(self, seq: int, position: int, prompt_len: int, step_idx: int) -> tuple[int, float]:
        if position < 1 or prompt_len < 1 or step_idx < 1 or position < prompt_len:
            raise ValueError("Invalid decode coordinates.")
        needed = self.blocks_for(position + 1)
        if self.allocated(seq) < needed:
            raise ValueError(f"Stream {seq} needs {needed} allocated pages before decode.")
        token = sample(
            self.state(seq, position),
            self.state(seq, prompt_len),
            self.state(seq, min(prompt_len, 16)),
            prompt_len,
            step_idx,
        )
        self._write_token(seq, position, token)
        return token, self._now

    def _transfer_ms(self, pages: int) -> float:
        # 128 KiB of KV per token over a 24 GiB/s link, plus 20 us setup.
        return 0.02 + 1000 * pages * self.block_size * 128 / (24 * 1024 * 1024)

    def copy_out_pages(self, owner: Owner, count: int) -> int:
        if isinstance(count, bool) or count < 0:
            raise ValueError("Page count must be a non-negative integer.")
        table = self._tables.get(owner)
        if table is None or count > len(table):
            raise ValueError(f"Owner {owner!r} does not have {count} allocated pages.")
        used_copied = sum(map(len, self._copied_pages.values()))
        if used_copied + count > self.total_blocks:
            raise ValueError("Copied page capacity exceeded.")
        handle = self._next_copy_handle
        self._next_copy_handle += 1
        self._copied_pages[handle] = [block.values.copy() for block in table[:count]]
        if count > 0:
            self._now += self._transfer_ms(count)
        return handle

    def copy_in_pages(self, owner: Owner, handle: int, filled_tokens: int) -> int:
        if isinstance(filled_tokens, bool) or filled_tokens < 0:
            raise ValueError("Filled token count must be a non-negative integer.")
        if isinstance(handle, bool) or handle not in self._copied_pages:
            raise ValueError(f"Unknown copied page handle: {handle!r}.")
        table = self._tables.get(owner)
        saved_pages = self._copied_pages[handle]
        if table is None or len(saved_pages) > len(table):
            raise ValueError(f"Owner {owner!r} does not have {len(saved_pages)} allocated pages.")
        del self._copied_pages[handle]
        transferred = 0
        for i, data in enumerate(saved_pages):
            block = table[i]
            # A peer may have advanced farther into this shared block since copy-out.
            filled = min(self.block_size, filled_tokens - i * self.block_size)
            if not block.ready and filled > 0:
                block.values[:filled] = data[:filled]
                block.ready = filled == self.block_size
                transferred += 1
        self._now += self._transfer_ms(transferred)
        return transferred

    def discard_copied_pages(self, handle: int) -> None:
        if isinstance(handle, bool) or handle not in self._copied_pages:
            raise ValueError(f"Unknown copied page handle: {handle!r}.")
        del self._copied_pages[handle]
