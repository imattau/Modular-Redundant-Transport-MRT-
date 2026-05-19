from __future__ import annotations

import struct

from mrt.codec.encoder import Share
from mrt.transport.wire import (
    FLAG_CONFIDENTIAL,
    FLAG_BATCHED,
    FLAG_RETRANSMIT,
    WIRE_VERSION,
    deserialize_share,
    serialize_share,
)


def test_roundtrip_batched_block_length():
    share = Share(
        mod_idx=2,
        residue=(123456789, 987654321),
        block_index=42,
        block_length=512,
        nonce=None,
    )
    data = serialize_share(share)
    restored = deserialize_share(data)
    assert restored == share
    assert data[4] == WIRE_VERSION
    assert data[5] & FLAG_BATCHED


def test_flags_and_version_still_set():
    share = Share(
        mod_idx=1,
        residue=999,
        block_index=3,
        block_length=1024,
        nonce=b"\xab" * 16,
    )
    data = serialize_share(share, retransmit=True)
    assert data[4] == WIRE_VERSION
    assert data[5] & FLAG_CONFIDENTIAL
    assert data[5] & FLAG_RETRANSMIT


def test_small_residue_is_compact():
    share = Share(
        mod_idx=0,
        residue=1,
        block_index=7,
        block_length=32,
        nonce=None,
    )
    data = serialize_share(share)
    assert len(data) < 16
    assert deserialize_share(data) == share


def test_legacy_v1_payload_still_deserializes():
    share = Share(
        mod_idx=3,
        residue=2**40 + 17,
        block_index=9,
        block_length=64,
        nonce=b"\x11" * 16,
    )
    header = struct.pack(
        "<IBBHI",
        share.block_index,
        1,
        FLAG_CONFIDENTIAL,
        share.mod_idx,
        share.block_length,
    )
    residue_bytes = share.residue.to_bytes((share.residue.bit_length() + 7) // 8 or 1, "little")
    legacy = header + share.nonce + struct.pack("<I", len(residue_bytes)) + residue_bytes
    restored = deserialize_share(legacy)
    assert restored == share
