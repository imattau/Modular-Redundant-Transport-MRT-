from __future__ import annotations

import secrets
from dataclasses import dataclass


Residue = int | tuple[int, ...]


@dataclass
class Share:
    mod_idx: int
    residue: Residue
    block_index: int
    block_length: int
    nonce: bytes | None


def _xor_bytes(data: bytes, key: bytes) -> bytes:
    return bytes(a ^ b for a, b in zip(data, key))


def _safe_subblock_size(moduli: list[int], min_shares: int) -> int:
    if min_shares < 1:
        raise ValueError("min_shares must be at least 1")
    if not moduli:
        return 1

    safe_shares = min(max(min_shares, 1), len(moduli))
    chosen = sorted(moduli)[:safe_shares]
    product = 1
    for modulus in chosen:
        product *= modulus

    max_bits = max(product.bit_length() - 1, 1)
    return max(1, max_bits // 8)


def encode_block(
    block: bytes,
    moduli: list[int],
    block_index: int,
    confidential: bool = True,
    subblock_size: int = 256,
    min_shares: int = 2,
) -> list[Share]:
    if subblock_size < 1:
        raise ValueError("subblock_size must be at least 1")

    nonce: bytes | None = secrets.token_bytes(16) if confidential else None
    encoded = block
    if confidential:
        key = (nonce or b"")[: len(block)].ljust(len(block), b"\x00")
        encoded = _xor_bytes(block, key)

    block_length = len(block)
    effective_subblock_size = min(subblock_size, _safe_subblock_size(moduli, min_shares))

    if block_length <= effective_subblock_size:
        m = int.from_bytes(encoded, "big") if encoded else 0
        return [
            Share(
                mod_idx=mod_idx,
                residue=m % modulus,
                block_index=block_index,
                block_length=block_length,
                nonce=nonce,
            )
            for mod_idx, modulus in enumerate(moduli)
        ]

    chunks = [
        encoded[start : start + effective_subblock_size]
        for start in range(0, len(encoded), effective_subblock_size)
    ]
    chunk_ints = [int.from_bytes(chunk, "big") if chunk else 0 for chunk in chunks]
    return [
        Share(
            mod_idx=mod_idx,
            residue=tuple(chunk_int % modulus for chunk_int in chunk_ints),
            block_index=block_index,
            block_length=block_length,
            nonce=nonce,
        )
        for mod_idx, modulus in enumerate(moduli)
    ]
