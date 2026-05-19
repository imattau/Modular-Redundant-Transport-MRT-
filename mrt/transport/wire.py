from __future__ import annotations

import struct

from mrt.codec.encoder import Share

WIRE_VERSION = 4
FLAG_CONFIDENTIAL = 0x01
FLAG_RETRANSMIT = 0x02
FLAG_BATCHED = 0x04

_HEADER_FMT = "<IBBHI"
_HEADER_SIZE = struct.calcsize(_HEADER_FMT)
_NONCE_SIZE = 16


def _encode_uvarint(value: int) -> bytes:
    if value < 0:
        raise ValueError("residue must be non-negative")

    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _decode_uvarint(data: bytes, offset: int) -> tuple[int, int]:
    value = 0
    shift = 0

    while True:
        if offset >= len(data):
            raise ValueError("truncated varint residue")
        byte = data[offset]
        offset += 1

        value |= (byte & 0x7F) << shift
        if byte & 0x80 == 0:
            return value, offset

        shift += 7
        if shift > 10_000:
            raise ValueError("varint residue is unreasonably large")


def _encode_residue_field(residue: int) -> tuple[int, bytes]:
    if residue < 0:
        raise ValueError("residue must be non-negative")

    # Keep the fast path compact for ordinary CRT-sized residues.
    if residue.bit_length() <= 64:
        return 0, _encode_uvarint(residue)

    residue_bytes = residue.to_bytes((residue.bit_length() + 7) // 8 or 1, "little")
    return 1, struct.pack("<I", len(residue_bytes)) + residue_bytes


def _decode_residue_field(data: bytes, offset: int, version: int) -> tuple[int, int]:
    if version == 2:
        return _decode_uvarint(data, offset)

    if offset >= len(data):
        raise ValueError("missing residue encoding marker")
    mode = data[offset]
    offset += 1

    if mode == 0:
        return _decode_uvarint(data, offset)
    if mode == 1:
        (residue_len,) = struct.unpack_from("<I", data, offset)
        offset += 4
        residue = int.from_bytes(data[offset : offset + residue_len], "little")
        return residue, offset
    raise ValueError(f"unsupported residue encoding mode: {mode}")


def serialize_share(share: Share, retransmit: bool = False) -> bytes:
    flags = 0
    if share.nonce is not None:
        flags |= FLAG_CONFIDENTIAL
    if retransmit:
        flags |= FLAG_RETRANSMIT
    batched = isinstance(share.residue, tuple)
    if batched:
        flags |= FLAG_BATCHED

    header = struct.pack(
        _HEADER_FMT,
        share.block_index,
        WIRE_VERSION,
        flags,
        share.mod_idx,
        share.block_length,
    )

    nonce_bytes = share.nonce or b""
    if batched:
        residues = share.residue
        assert isinstance(residues, tuple)
        payload = bytearray(header)
        payload.extend(nonce_bytes)
        payload.extend(struct.pack("<H", len(residues)))
        for residue in residues:
            residue_mode, residue_bytes = _encode_residue_field(residue)
            payload.append(residue_mode)
            payload.extend(residue_bytes)
        return bytes(payload)

    residue_mode, residue_bytes = _encode_residue_field(share.residue)
    return header + nonce_bytes + bytes([residue_mode]) + residue_bytes


def deserialize_share(data: bytes) -> Share:
    block_index, version, flags, mod_idx, block_length = struct.unpack_from(_HEADER_FMT, data, 0)
    if version not in (1, 2, 3, WIRE_VERSION):
        raise ValueError(f"unsupported wire version: {version}")

    offset = _HEADER_SIZE
    nonce: bytes | None = None
    if flags & FLAG_CONFIDENTIAL:
        nonce = data[offset : offset + _NONCE_SIZE]
        offset += _NONCE_SIZE

    if version == 1:
        (residue_len,) = struct.unpack_from("<I", data, offset)
        offset += 4
        residue = int.from_bytes(data[offset : offset + residue_len], "little")
    elif version >= WIRE_VERSION and flags & FLAG_BATCHED:
        (num_chunks,) = struct.unpack_from("<H", data, offset)
        offset += 2
        residues: list[int] = []
        for _ in range(num_chunks):
            residue_value, offset = _decode_residue_field(data, offset, version)
            residues.append(residue_value)
        residue = tuple(residues)
    else:
        residue, offset = _decode_residue_field(data, offset, version)

    return Share(
        mod_idx=mod_idx,
        residue=residue,
        block_index=block_index,
        block_length=block_length,
        nonce=nonce,
    )
