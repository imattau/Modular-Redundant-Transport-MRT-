from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest

from mrt.transport.channel import LibP2PChannel
from mrt.transport.discovery import KademliaDiscovery, PeerInfo
from mrt.transport.host import MRTHost


class FakeStream:
    def __init__(self, incoming: bytes = b"") -> None:
        self._incoming = bytearray(incoming)
        self.written = bytearray()
        self.closed = False

    async def read(self, n: int) -> bytes:
        if not self._incoming:
            await asyncio.sleep(0)
            return b""
        chunk = bytes(self._incoming[:n])
        del self._incoming[:n]
        return chunk

    async def write(self, data: bytes) -> None:
        self.written.extend(data)

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_libp2p_channel_send_and_recv_roundtrip():
    stream = FakeStream()
    channel = LibP2PChannel(stream=stream, peer_id="peer-a", heartbeat_interval=0.01)

    await channel.send(b"hello")
    assert stream.written == len(b"hello").to_bytes(4, "big") + b"hello"

    inbound = FakeStream(len(b"world").to_bytes(4, "big") + b"world")
    receiver = LibP2PChannel(stream=inbound, peer_id="peer-b", heartbeat_interval=0.01)
    assert await receiver.recv() == b"world"
    await receiver.close()


@pytest.mark.asyncio
async def test_libp2p_channel_disconnect_callback_fires_on_close():
    stream = FakeStream()
    channel = LibP2PChannel(stream=stream, peer_id="peer-a", heartbeat_interval=0.01)
    fired: list[bool] = []
    channel.on_disconnect(lambda: fired.append(True))

    await channel.close()

    assert fired == [True]
    assert stream.closed


@pytest.mark.asyncio
async def test_kademlia_discovery_uses_provider_store():
    class Routing:
        def __init__(self) -> None:
            self.provided: list[str] = []

        async def provide(self, topic: str) -> None:
            self.provided.append(topic)

        async def find_providers(self, topic: str) -> list[object]:
            return [type("Provider", (), {"peer_id": "p1", "addrs": ["/ip4/127.0.0.1/tcp/4001"]})()]

    host = type("Host", (), {"routing": Routing()})()
    discovery = KademliaDiscovery(host)

    await discovery.advertise(b"\x01" * 16)
    peers = await discovery.find_peers(b"\x01" * 16, min_count=1)

    assert host.routing.provided == ["/mrt/transfer/" + ("01" * 16)]
    assert peers == [PeerInfo(peer_id="p1", addrs=["/ip4/127.0.0.1/tcp/4001"])]


@pytest.mark.asyncio
async def test_mrt_host_open_channel_wraps_stream(monkeypatch):
    class FakeHost:
        async def new_stream(self, peer_id: object, protocols: list[str]) -> FakeStream:
            self.peer_id = peer_id
            self.protocols = protocols
            return FakeStream()

    host = MRTHost(host=FakeHost())
    channel = await host.open_channel("peer-x", "/mrt/share/1.0.0")
    assert channel.peer_id == "peer-x"


@pytest.mark.asyncio
async def test_mrt_host_start_and_stop_with_fake_context(monkeypatch):
    class FakeRun:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class FakeHost:
        def run(self, listen_addrs):
            self.listen_addrs = listen_addrs
            return FakeRun()

    host = MRTHost(host=FakeHost())
    await host.start(["/ip4/127.0.0.1/tcp/0"])
    assert [str(addr) for addr in host.host.listen_addrs] == ["/ip4/127.0.0.1/tcp/0"]
    await host.stop()


@pytest.mark.asyncio
async def test_mrt_host_connect_uses_libp2p_peerinfo(monkeypatch):
    class FakeID(str):
        pass

    class FakeMultiaddr(str):
        pass

    class FakePeerInfo:
        def __init__(self, peer_id, addrs):
            self.peer_id = peer_id
            self.addrs = addrs

    class FakeHost:
        async def connect(self, peer_info):
            self.peer_info = peer_info

    host = MRTHost(host=FakeHost())
    monkeypatch.setattr(
        MRTHost,
        "_load_libp2p",
        staticmethod(lambda: (object(), FakePeerInfo, FakeID, FakeMultiaddr)),
    )

    await host.connect("peer-z", ["/ip4/127.0.0.1/tcp/4001"])
    assert str(host.host.peer_info.peer_id) == "peer-z"
    assert host.host.peer_info.addrs == ["/ip4/127.0.0.1/tcp/4001"]
