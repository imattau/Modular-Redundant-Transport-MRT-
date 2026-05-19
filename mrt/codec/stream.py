from __future__ import annotations

from collections import deque
from collections import defaultdict
from collections.abc import AsyncIterator, Iterable, Iterator
from dataclasses import dataclass
from typing import IO, Any

from .decoder import decode_block
from .encoder import Share, _safe_subblock_size, encode_block
from .errors import BufferOverflow


@dataclass
class DecodeWindowStats:
    stale_share_drops: int = 0
    duplicate_share_drops: int = 0
    future_share_drops: int = 0
    window_evictions: int = 0
    peak_window_occupancy: int = 0


class _SlidingWindowDecoder:
    def __init__(
        self,
        moduli: list[int],
        k: int,
        window_size: int,
        subblock_size: int,
        stats: DecodeWindowStats | None,
    ) -> None:
        if window_size < 1:
            raise ValueError("window_size must be at least 1")
        if subblock_size < 1:
            raise ValueError("subblock_size must be at least 1")
        self._moduli = moduli
        self._k = k
        self._window_size = window_size
        self._subblock_size = subblock_size
        self.stats = stats if stats is not None else DecodeWindowStats()
        self._pending: dict[int, dict[int, Share]] = defaultdict(dict)
        self._decoded: dict[int, bytes] = {}
        self._active_blocks: deque[int] = deque()
        self._active_set: set[int] = set()
        self._next_output = 0

    def _update_peak(self) -> None:
        self.stats.peak_window_occupancy = max(
            self.stats.peak_window_occupancy,
            len(self._active_set),
        )

    def _retire_completed(self) -> None:
        if not self._active_blocks:
            return

        kept: deque[int] = deque()
        for block_index in self._active_blocks:
            if block_index < self._next_output:
                self._active_set.discard(block_index)
                self._pending.pop(block_index, None)
                self._decoded.pop(block_index, None)
                self.stats.window_evictions += 1
            else:
                kept.append(block_index)
        self._active_blocks = kept

    def _flush_ready(self) -> Iterator[bytes]:
        while self._next_output in self._decoded:
            block = self._decoded.pop(self._next_output)
            yield block
            self._next_output += 1
            self._retire_completed()
        self._update_peak()

    def feed(self, share: Share) -> Iterator[bytes]:
        block_index = share.block_index

        if block_index < self._next_output or block_index in self._decoded:
            self.stats.stale_share_drops += 1
            yield from self._flush_ready()
            return

        if block_index >= self._next_output + self._window_size:
            self.stats.future_share_drops += 1
            yield from self._flush_ready()
            return

        group = self._pending.get(block_index)
        if group is None:
            if block_index not in self._active_set and len(self._active_set) >= self._window_size:
                raise BufferOverflow(
                    f"decode window filled with non-consecutive blocks ({self._window_size})"
                )
            group = self._pending[block_index]
            if block_index not in self._active_set:
                self._active_set.add(block_index)
                self._active_blocks.append(block_index)

        if share.mod_idx in group:
            self.stats.duplicate_share_drops += 1
            yield from self._flush_ready()
            return

        group[share.mod_idx] = share

        if len(group) >= self._k:
            block = decode_block(
                list(group.values())[: self._k],
                self._moduli,
                subblock_size=self._subblock_size,
                min_shares=self._k,
            )
            self._decoded[block_index] = block
            del self._pending[block_index]

        self._update_peak()
        yield from self._flush_ready()


def encode_stream(
    input_stream: IO[bytes],
    moduli: list[int],
    block_size: int = 65536,
    confidential: bool = True,
    subblock_size: int = 256,
    min_shares: int = 2,
) -> Iterator[Share]:
    block_index = 0
    while True:
        block = input_stream.read(block_size)
        if not block:
            break
        yield from encode_block(
            block,
            moduli,
            block_index,
            confidential,
            subblock_size=subblock_size,
            min_shares=min_shares,
        )
        block_index += 1


def _decode_stream_sync(
    shares_iter: Iterable[Share],
    moduli: list[int],
    k: int,
    window_size: int,
    subblock_size: int,
    min_shares: int,
    stats: DecodeWindowStats | None,
) -> Iterator[bytes]:
    effective_subblock_size = min(subblock_size, _safe_subblock_size(moduli, min_shares))
    decoder = _SlidingWindowDecoder(
        moduli, k, window_size, effective_subblock_size, stats
    )
    for share in shares_iter:
        yield from decoder.feed(share)


async def _decode_stream_async(
    shares_iter: AsyncIterator[Share],
    moduli: list[int],
    k: int,
    window_size: int,
    subblock_size: int,
    min_shares: int,
    stats: DecodeWindowStats | None,
) -> AsyncIterator[bytes]:
    effective_subblock_size = min(subblock_size, _safe_subblock_size(moduli, min_shares))
    decoder = _SlidingWindowDecoder(
        moduli, k, window_size, effective_subblock_size, stats
    )
    async for share in shares_iter:
        for chunk in decoder.feed(share):
            yield chunk


def decode_stream(
    shares_iter: Any,
    moduli: list[int],
    k: int,
    max_buffer: int = 128,
    *,
    window_size: int | None = None,
    subblock_size: int = 256,
    min_shares: int = 2,
    stats: DecodeWindowStats | None = None,
) -> Any:
    effective_window = max_buffer if window_size is None else window_size
    if window_size is not None and max_buffer != 128 and max_buffer != window_size:
        raise ValueError("max_buffer is an alias for window_size; pass only one value")
    if hasattr(shares_iter, "__aiter__"):
        return _decode_stream_async(
            shares_iter,
            moduli,
            k,
            effective_window,
            subblock_size,
            min_shares,
            stats,
        )
    return _decode_stream_sync(
        shares_iter,
        moduli,
        k,
        effective_window,
        subblock_size,
        min_shares,
        stats,
    )
