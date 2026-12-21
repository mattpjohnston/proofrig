"""Paged KV storage with a live prefix index."""

from __future__ import annotations

from dataclasses import dataclass

type Owner = int | tuple[str, int]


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
        self._free = [[0] * block_size for _ in range(total_blocks)]
        self._tables: dict[Owner, list[Block]] = {}
        self._index: dict[tuple[Block | None, tuple[int, ...]], Block] = {}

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

    def append(self, owner: Owner, position: int, token: int) -> None:
        page, offset = divmod(position, self.block_size)
        block = self._tables[owner][page]
        previous = self.state(owner, position)
        block.values[offset] = (previous * 257 + token + 1) & 0xFFFFFFFF
        if offset == self.block_size - 1:
            block.ready = True
