from __future__ import annotations

from mrt.session.events import EventBus, PeerLeft
from mrt.session.params import PeerId


class MembershipTracker:
    def __init__(self, peers: set[PeerId], k: int, event_bus: EventBus) -> None:
        self._live: set[PeerId] = set(peers)
        self._k = k
        self._bus = event_bus

    @property
    def live_count(self) -> int:
        return len(self._live)

    @property
    def sufficient(self) -> bool:
        return self.live_count >= self._k

    async def peer_disconnected(self, peer_id: PeerId) -> None:
        if peer_id not in self._live:
            return
        self._live.remove(peer_id)
        await self._bus.emit(PeerLeft(peer_id=peer_id, live_count=self.live_count))

