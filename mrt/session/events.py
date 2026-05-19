from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Callable

from .params import PeerId


@dataclass
class PeerJoined:
    peer_id: PeerId


@dataclass
class PeerLeft:
    peer_id: PeerId
    live_count: int


@dataclass
class BlockDecoded:
    block_index: int


@dataclass
class TransferComplete:
    bytes_transferred: int


@dataclass
class TransferFailed:
    reason: Exception


@dataclass
class NegotiationFailed:
    reason: str


class EventBus:
    def __init__(self) -> None:
        self._handlers: dict[type, list[Callable[..., Any]]] = {}

    def subscribe(self, event_type: type, callback: Callable[..., Any]) -> None:
        self._handlers.setdefault(event_type, []).append(callback)

    async def emit(self, event: Any) -> None:
        for callback in self._handlers.get(type(event), []):
            result = callback(event)
            if asyncio.iscoroutine(result):
                await result

