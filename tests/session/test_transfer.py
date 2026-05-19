from __future__ import annotations

import io

import pytest

from mrt.session.events import EventBus
from mrt.session.params import SessionParams
from mrt.session.transfer import TransferSession
from mrt.transport.channel import create_channel_pair


@pytest.mark.asyncio
async def test_transfer_session_roundtrips_batched_blocks():
    peer_ids = ["peer-0", "peer-1", "peer-2"]
    peer_index_map = {peer_id: index for index, peer_id in enumerate(peer_ids)}
    sender_channels = {}
    receiver_channels = {}
    for peer_id in peer_ids:
        sender_channel, receiver_channel = create_channel_pair(f"sender-{peer_id}", peer_id)
        sender_channels[peer_id] = sender_channel
        receiver_channels[peer_id] = receiver_channel

    params = SessionParams(
        transfer_id=b"\x01" * 16,
        N=3,
        k=2,
        block_size=1024,
        moduli_seed=b"transfer-test",
        confidential=False,
        peer_index_map=peer_index_map,
        subblock_size=256,
    )
    sender = TransferSession(params, sender_channels, EventBus())
    receiver = TransferSession(params, receiver_channels, EventBus())
    payload = b"".join(bytes([i % 256]) * 1024 for i in range(4))
    output = io.BytesIO()

    await sender.send(io.BytesIO(payload))
    await receiver.receive(output)

    assert output.getvalue() == payload
