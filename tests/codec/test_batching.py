from __future__ import annotations

import io
import os

from mrt.codec.decoder import decode_block
from mrt.codec.encoder import encode_block
from mrt.codec.primes import generate_primes_from_seed
from mrt.codec.stream import decode_stream, encode_stream


def _moduli(n: int) -> list[int]:
    return generate_primes_from_seed(b"batching-test-seed", n)


def test_encode_block_switches_to_batched_residues():
    moduli = _moduli(5)
    block = os.urandom(1024)

    shares = encode_block(block, moduli, block_index=0, confidential=False)

    assert isinstance(shares[0].residue, tuple)
    assert len(shares[0].residue) > 1


def test_decode_block_roundtrips_batched_residues():
    moduli = _moduli(5)
    block = os.urandom(1024)
    shares = encode_block(block, moduli, block_index=2, confidential=True)

    recovered = decode_block(shares[:3], moduli)

    assert recovered == block


def test_stream_roundtrip_with_batched_blocks():
    moduli = _moduli(5)
    payload = os.urandom(4096)

    shares = list(encode_stream(io.BytesIO(payload), moduli, block_size=1024))
    recovered = b"".join(decode_stream(iter(shares), moduli, 3))

    assert recovered == payload
