from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Iterator
from typing import Any

from mrt.codec.decoder import decode_block
from mrt.codec.encoder import Share, encode_block
from mrt.codec.errors import RetransmitTimeout
from mrt.session.events import BlockDecoded, EventBus, TransferComplete
from mrt.session.params import PeerId, SessionParams
from mrt.transport.channel import PeerChannel
from mrt.transport.wire import deserialize_share, serialize_share


_SENTINEL = b""


def _iter_input_blocks(input_stream: Any, block_size: int) -> Iterator[bytes]:
    if hasattr(input_stream, "read"):
        while True:
            block = input_stream.read(block_size)
            if not block:
                break
            yield block
        return

    raise TypeError("input_stream must provide read()")


class TransferSession:
    def __init__(
        self,
        params: SessionParams,
        channels: dict[PeerId, PeerChannel],
        event_bus: EventBus,
    ) -> None:
        self._params = params
        self._channels = channels
        self._bus = event_bus
        self._idx_to_peer = {index: peer_id for peer_id, index in params.peer_index_map.items()}

    def subscribe(self, event_type: type, callback: Any) -> None:
        self._bus.subscribe(event_type, callback)

    async def send(self, input_stream: Any) -> None:
        block_index = 0
        if hasattr(input_stream, "__aiter__"):
            async for block in input_stream:
                shares = encode_block(
                    block,
                    self._params.moduli,
                    block_index,
                    self._params.confidential,
                    subblock_size=self._params.subblock_size,
                    min_shares=self._params.k,
                )
                for share in shares:
                    peer_id = self._idx_to_peer[share.mod_idx]
                    await self._channels[peer_id].send(serialize_share(share))
                block_index += 1
        else:
            for block in _iter_input_blocks(input_stream, self._params.block_size):
                shares = encode_block(
                    block,
                    self._params.moduli,
                    block_index,
                    self._params.confidential,
                    subblock_size=self._params.subblock_size,
                    min_shares=self._params.k,
                )
                for share in shares:
                    peer_id = self._idx_to_peer[share.mod_idx]
                    await self._channels[peer_id].send(serialize_share(share))
                block_index += 1

        for channel in self._channels.values():
            await channel.send(_SENTINEL)

    async def receive(self, output_stream: Any) -> None:
        pending: dict[int, dict[int, Share]] = defaultdict(dict)
        decoded: dict[int, bytes] = {}
        next_output = 0
        total_bytes = 0
        finished = 0
        n_channels = len(self._channels)
        queue: asyncio.Queue[tuple[PeerId, bytes | None]] = asyncio.Queue()

        async def collector(peer_id: PeerId, channel: PeerChannel) -> None:
            nonlocal finished
            try:
                while True:
                    raw = await channel.recv()
                    if raw == _SENTINEL:
                        break
                    await queue.put((peer_id, raw))
            finally:
                finished += 1
                await queue.put((peer_id, None))

        tasks = [
            asyncio.create_task(collector(peer_id, channel))
            for peer_id, channel in self._channels.items()
        ]

        try:
            while True:
                if next_output in decoded:
                    chunk = decoded.pop(next_output)
                    output_stream.write(chunk)
                    total_bytes += len(chunk)
                    await self._bus.emit(BlockDecoded(block_index=next_output))
                    next_output += 1
                    continue

                if finished == n_channels and queue.empty() and not pending:
                    break

                _, payload = await queue.get()
                if payload is None:
                    continue

                share = deserialize_share(payload)
                if share.block_index < next_output or share.block_index in decoded:
                    continue
                group = pending[share.block_index]
                group.setdefault(share.mod_idx, share)

                if len(group) >= self._params.k:
                    block = decode_block(
                        list(group.values())[: self._params.k],
                        self._params.moduli,
                        subblock_size=self._params.subblock_size,
                        min_shares=self._params.k,
                    )
                    decoded[share.block_index] = block
                    del pending[share.block_index]

                if len(pending) > 128:
                    raise RetransmitTimeout("receiver stalled waiting for missing shares")
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        await self._bus.emit(TransferComplete(bytes_transferred=total_bytes))
