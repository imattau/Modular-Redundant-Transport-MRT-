from __future__ import annotations

import asyncio
import json
from dataclasses import asdict, dataclass
from typing import Any, Awaitable, Callable

from mrt.codec.errors import NegotiationTimeout

from .params import PeerId, SessionParams


@dataclass
class Proposal:
    transfer_id: bytes
    N: int
    k: int
    block_size: int
    moduli_seed: bytes
    confidential: bool
    subblock_size: int = 256


@dataclass
class Accept:
    transfer_id: bytes


@dataclass
class CounterProposal:
    transfer_id: bytes
    k: int
    block_size: int
    subblock_size: int = 256


@dataclass
class Reject:
    transfer_id: bytes
    reason: str


@dataclass
class Commit:
    transfer_id: bytes
    peer_index_map: dict[PeerId, int]


@dataclass
class Ready:
    transfer_id: bytes


_TYPE_MAP = {
    "Proposal": Proposal,
    "Accept": Accept,
    "CounterProposal": CounterProposal,
    "Reject": Reject,
    "Commit": Commit,
    "Ready": Ready,
}


def _encode_value(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"__bytes__": value.hex()}
    if isinstance(value, dict):
        return {k: _encode_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_encode_value(v) for v in value]
    return value


def _decode_value(value: Any) -> Any:
    if isinstance(value, dict):
        if set(value) == {"__bytes__"}:
            return bytes.fromhex(value["__bytes__"])
        return {k: _decode_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_decode_value(v) for v in value]
    return value


def serialize_message(msg: object) -> bytes:
    payload = {k: _encode_value(v) for k, v in asdict(msg).items()}
    payload["__type__"] = type(msg).__name__
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def deserialize_message(data: bytes) -> object:
    payload = json.loads(data.decode("utf-8"))
    cls = _TYPE_MAP[payload.pop("__type__")]
    kwargs = {k: _decode_value(v) for k, v in payload.items()}
    return cls(**kwargs)


class NegotiationInitiator:
    def __init__(
        self,
        send: Callable[[bytes], Awaitable[None]],
        recv: Callable[[], Awaitable[bytes]],
        timeout_seconds: float | None = None,
    ) -> None:
        self._send = send
        self._recv = recv
        self._timeout_seconds = timeout_seconds

    async def negotiate(
        self, proposal: Proposal, peer_ids: list[PeerId]
    ) -> tuple[SessionParams, None]:
        await self._send(serialize_message(proposal))
        try:
            if self._timeout_seconds is None:
                response_bytes = await self._recv()
            else:
                response_bytes = await asyncio.wait_for(
                    self._recv(), timeout=self._timeout_seconds
                )
            response = deserialize_message(response_bytes)
        except TimeoutError as exc:
            raise NegotiationTimeout("negotiation timed out") from exc

        if isinstance(response, Reject):
            raise RuntimeError(f"Peer rejected: {response.reason}")
        if not isinstance(response, (Accept, CounterProposal)):
            raise RuntimeError(f"Unexpected response: {response}")

        peer_index_map = {peer_id: index for index, peer_id in enumerate(peer_ids)}
        await self._send(
            serialize_message(Commit(transfer_id=proposal.transfer_id, peer_index_map=peer_index_map))
        )

        if self._timeout_seconds is None:
            ready_bytes = await self._recv()
        else:
            ready_bytes = await asyncio.wait_for(self._recv(), timeout=self._timeout_seconds)
        ready = deserialize_message(ready_bytes)
        if not isinstance(ready, Ready):
            raise RuntimeError(f"Expected Ready, got {ready}")

        params = SessionParams(
            transfer_id=proposal.transfer_id,
            N=proposal.N,
            k=proposal.k,
            block_size=proposal.block_size,
            subblock_size=proposal.subblock_size,
            moduli_seed=proposal.moduli_seed,
            confidential=proposal.confidential,
            peer_index_map=peer_index_map,
        )
        return params, None


class NegotiationResponder:
    def __init__(
        self,
        send: Callable[[bytes], Awaitable[None]],
        recv: Callable[[], Awaitable[bytes]],
        peer_id: PeerId,
    ) -> None:
        self._send = send
        self._recv = recv
        self._peer_id = peer_id

    async def handle(self) -> SessionParams:
        proposal = deserialize_message(await self._recv())
        if not isinstance(proposal, Proposal):
            raise RuntimeError(f"Expected Proposal, got {proposal}")

        await self._send(serialize_message(Accept(transfer_id=proposal.transfer_id)))

        commit = deserialize_message(await self._recv())
        if not isinstance(commit, Commit):
            raise RuntimeError(f"Expected Commit, got {commit}")

        await self._send(serialize_message(Ready(transfer_id=commit.transfer_id)))

        return SessionParams(
            transfer_id=proposal.transfer_id,
            N=proposal.N,
            k=proposal.k,
            block_size=proposal.block_size,
            subblock_size=proposal.subblock_size,
            moduli_seed=proposal.moduli_seed,
            confidential=proposal.confidential,
            peer_index_map=commit.peer_index_map,
        )
