from __future__ import annotations

import contextlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mrt.transport.channel import LibP2PChannel


@dataclass
class _HostBindings:
    host: Any
    exit_stack: contextlib.AsyncExitStack


class MRTHost:
    """Async wrapper around a py-libp2p host."""

    def __init__(self, host: object | None = None, *, identity_path: str | Path | None = None) -> None:
        self.host = host
        self.identity_path = Path(identity_path) if identity_path is not None else None
        self._bindings: _HostBindings | None = None

    @staticmethod
    def _load_libp2p() -> tuple[Any, Any, Any, Any]:
        try:
            from libp2p import new_host
            from libp2p.peer.peerinfo import PeerInfo
            from libp2p.peer.id import ID
            from multiaddr import Multiaddr
        except ModuleNotFoundError as exc:  # pragma: no cover - exercised when dependency absent
            raise RuntimeError(
                "py-libp2p is not installed; install the optional dependency to use MRTHost"
            ) from exc
        return new_host, PeerInfo, ID, Multiaddr

    def _make_host(self) -> Any:
        new_host, _, _, _ = self._load_libp2p()
        return new_host()

    @staticmethod
    def _coerce_peer_id(peer_id: object, ID: Any) -> Any:
        if isinstance(peer_id, ID):
            return peer_id
        if isinstance(peer_id, bytes):
            return ID(peer_id)
        if isinstance(peer_id, str):
            if hasattr(ID, "from_base58"):
                try:
                    return ID.from_base58(peer_id)
                except Exception:
                    pass
            if issubclass(ID, str):
                return ID(peer_id)
            return ID(peer_id.encode())
        if hasattr(peer_id, "to_bytes"):
            return ID(peer_id.to_bytes())
        if hasattr(ID, "from_base58"):
            try:
                return ID.from_base58(str(peer_id))
            except Exception:
                pass
        if issubclass(ID, str):
            return ID(str(peer_id))
        return ID(str(peer_id).encode())

    @staticmethod
    def _coerce_multiaddr(addr: object, Multiaddr: Any) -> Any:
        if isinstance(addr, Multiaddr):
            return addr
        if issubclass(Multiaddr, str):
            return addr if isinstance(addr, str) else str(addr)
        return Multiaddr(str(addr))

    async def start(self, listen_addrs: list[object]) -> None:
        if self.host is None:
            self.host = self._make_host()

        if self._bindings is not None:
            return

        exit_stack = contextlib.AsyncExitStack()
        await exit_stack.__aenter__()

        _, _, _, Multiaddr = self._load_libp2p()
        run_ctx = self.host.run([self._coerce_multiaddr(addr, Multiaddr) for addr in listen_addrs])
        await exit_stack.enter_async_context(run_ctx)
        self._bindings = _HostBindings(host=self.host, exit_stack=exit_stack)

    async def connect(self, peer_id: object, addrs: list[object]) -> None:
        if self.host is None:
            raise RuntimeError("host is not started")

        _, PeerInfo, ID, Multiaddr = self._load_libp2p()
        peer_value = self._coerce_peer_id(peer_id, ID)
        multiaddrs = [self._coerce_multiaddr(addr, Multiaddr) for addr in addrs]
        peer_info = PeerInfo(peer_value, multiaddrs)
        await self.host.connect(peer_info)

    async def disconnect(self, peer_id: object) -> None:
        if self.host is None:
            raise RuntimeError("host is not started")
        await self.host.disconnect(peer_id)

    async def open_channel(self, peer_id: object, protocol: str) -> LibP2PChannel:
        if self.host is None:
            raise RuntimeError("host is not started")
        _, _, ID, _ = self._load_libp2p()
        peer_value = self._coerce_peer_id(peer_id, ID)
        stream = await self.host.new_stream(peer_value, [protocol])
        if isinstance(peer_id, str):
            peer_label = peer_id
        else:
            peer_label = peer_value.to_base58() if hasattr(peer_value, "to_base58") else str(peer_value)
        return LibP2PChannel(stream=stream, peer_id=peer_label)

    def set_stream_handler(self, protocol: str, handler: Any) -> None:
        if self.host is None:
            raise RuntimeError("host is not started")
        self.host.set_stream_handler(protocol, handler)

    async def stop(self) -> None:
        if self._bindings is None:
            return
        await self._bindings.exit_stack.aclose()
        self._bindings = None
