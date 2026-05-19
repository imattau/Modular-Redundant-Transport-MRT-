from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


@dataclass
class PeerInfo:
    peer_id: str
    addrs: list[str]


class Discovery(Protocol):
    async def find_peers(self, transfer_id: bytes, min_count: int) -> list[PeerInfo]: ...

    async def advertise(self, transfer_id: bytes) -> None: ...


class StaticDiscovery:
    def __init__(self, peers: list[PeerInfo]) -> None:
        self._peers = list(peers)

    async def find_peers(self, transfer_id: bytes, min_count: int) -> list[PeerInfo]:
        if len(self._peers) < min_count:
            raise RuntimeError(
                f"StaticDiscovery has only {len(self._peers)} peers, need {min_count}"
            )
        return list(self._peers)

    async def advertise(self, transfer_id: bytes) -> None:
        return None


class KademliaDiscovery:
    """DHT-backed discovery using the provider APIs exposed by py-libp2p."""

    def __init__(self, host: object) -> None:
        self._host = host

    def _routing(self) -> Any:
        for attr in ("routing", "get_routing", "dht", "provider_store"):
            value = getattr(self._host, attr, None)
            if callable(value):
                value = value()
            if value is not None:
                return value
        raise RuntimeError("host does not expose a routing/provider API")

    @staticmethod
    def _topic(transfer_id: bytes) -> str:
        return f"/mrt/transfer/{transfer_id.hex()}"

    async def find_peers(self, transfer_id: bytes, min_count: int) -> list[PeerInfo]:
        routing = self._routing()
        topic = self._topic(transfer_id)

        for method_name in ("find_providers", "get_providers", "query_providers"):
            method = getattr(routing, method_name, None)
            if method is not None:
                providers = await method(topic)
                peers = [self._coerce_peer_info(provider) for provider in providers]
                if len(peers) >= min_count:
                    return peers
                break

        raise RuntimeError(
            f"discovery found fewer than {min_count} peers for topic {topic}"
        )

    async def advertise(self, transfer_id: bytes) -> None:
        routing = self._routing()
        topic = self._topic(transfer_id)

        for method_name in ("provide", "add_provider", "announce"):
            method = getattr(routing, method_name, None)
            if method is not None:
                await method(topic)
                return

        raise RuntimeError("host does not expose a provider advertisement API")

    @staticmethod
    def _coerce_peer_info(provider: Any) -> PeerInfo:
        peer_id = getattr(provider, "peer_id", None) or getattr(provider, "id", None) or str(provider)
        addrs = getattr(provider, "addrs", None) or getattr(provider, "addresses", None) or []
        return PeerInfo(peer_id=str(peer_id), addrs=[str(addr) for addr in addrs])

