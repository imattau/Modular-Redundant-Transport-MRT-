from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from typing import Any, Protocol

from mrt.session.params import PeerId


class PeerChannel(Protocol):
    peer_id: PeerId

    async def send(self, message: bytes) -> None: ...

    async def recv(self) -> bytes: ...

    def on_disconnect(self, callback: Callable[[], None]) -> None: ...


class InMemoryChannel:
    def __init__(self, peer_id: PeerId, queue_in: asyncio.Queue, queue_out: asyncio.Queue) -> None:
        self.peer_id = peer_id
        self._queue_in = queue_in
        self._queue_out = queue_out
        self._callbacks: list[Callable[[], None]] = []
        self._closed = False

    async def send(self, message: bytes) -> None:
        if self._closed:
            raise EOFError("channel is closed")
        await self._queue_out.put(message)

    async def recv(self) -> bytes:
        message = await self._queue_in.get()
        if message is None:
            raise EOFError("channel closed")
        return message

    def on_disconnect(self, callback: Callable[[], None]) -> None:
        self._callbacks.append(callback)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self._queue_out.put(None)
        for callback in self._callbacks:
            callback()


def create_channel_pair(peer_a: PeerId, peer_b: PeerId) -> tuple[InMemoryChannel, InMemoryChannel]:
    queue_ab: asyncio.Queue = asyncio.Queue()
    queue_ba: asyncio.Queue = asyncio.Queue()
    return (
        InMemoryChannel(peer_a, queue_ba, queue_ab),
        InMemoryChannel(peer_b, queue_ab, queue_ba),
    )


async def _read_exact(stream: Any, size: int, *, timeout: float | None = None) -> bytes:
    data = bytearray()
    while len(data) < size:
        remaining = size - len(data)
        if timeout is None:
            chunk = await stream.read(remaining)
        else:
            chunk = await asyncio.wait_for(stream.read(remaining), timeout=timeout)
        if not chunk:
            raise EOFError("stream closed")
        data.extend(chunk)
    return bytes(data)


class LibP2PChannel:
    """Length-prefixed channel over a py-libp2p stream."""

    def __init__(
        self,
        stream: Any,
        peer_id: PeerId,
        *,
        heartbeat_interval: float = 5.0,
    ) -> None:
        self.peer_id = peer_id
        self._stream = stream
        self._heartbeat_interval = heartbeat_interval
        self._callbacks: list[Callable[[], None]] = []
        self._closed = False
        self._heartbeat_task: asyncio.Task | None = None
        self._disconnect_event = asyncio.Event()
        self._write_lock = asyncio.Lock()

    def on_disconnect(self, callback: Callable[[], None]) -> None:
        self._callbacks.append(callback)

    async def send(self, message: bytes) -> None:
        if self._closed:
            raise EOFError("channel is closed")
        framed = len(message).to_bytes(4, "big") + message
        async with self._write_lock:
            await self._stream.write(framed)

    async def recv(self) -> bytes:
        if self._closed:
            raise EOFError("channel is closed")
        if self._heartbeat_task is None:
            self._heartbeat_task = asyncio.create_task(self._send_heartbeats())
        try:
            while True:
                header = await _read_exact(self._stream, 4, timeout=self._heartbeat_interval)
                length = int.from_bytes(header, "big")
                if length == 0:
                    continue
                return await _read_exact(self._stream, length, timeout=self._heartbeat_interval)
        except (asyncio.TimeoutError, EOFError, OSError):
            await self.close()
            raise EOFError("stream closed")

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            with contextlib.suppress(BaseException):
                await self._heartbeat_task
        with contextlib.suppress(BaseException):
            await self._stream.close()
        self._disconnect_event.set()
        for callback in self._callbacks:
            callback()

    async def _send_heartbeats(self) -> None:
        try:
            while not self._closed:
                await asyncio.sleep(self._heartbeat_interval)
                if self._closed:
                    break
                with contextlib.suppress(Exception):
                    async with self._write_lock:
                        await self._stream.write((0).to_bytes(4, "big"))
        except asyncio.CancelledError:  # pragma: no cover - background cleanup
            return
