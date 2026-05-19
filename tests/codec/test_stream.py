from __future__ import annotations

import io
import os

from mrt.codec.primes import generate_primes_from_seed
from mrt.codec.stream import DecodeWindowStats, decode_stream, encode_stream


def _moduli(n: int) -> list[int]:
    return generate_primes_from_seed(b"stream-test-seed", n)


def test_decode_stream_ignores_surplus_shares():
    payload = os.urandom(1024 * 2)
    moduli = _moduli(5)
    shares = list(encode_stream(io.BytesIO(payload), moduli, block_size=256))
    stats = DecodeWindowStats()

    recovered = b"".join(decode_stream(iter(shares), moduli, 3, stats=stats))

    assert recovered == payload
    assert stats.stale_share_drops > 0
    assert stats.peak_window_occupancy <= 5


def test_decode_stream_roundtrips_batched_blocks():
    payload = os.urandom(4096)
    moduli = _moduli(5)
    shares = list(encode_stream(io.BytesIO(payload), moduli, block_size=1024))
    stats = DecodeWindowStats()

    recovered = b"".join(decode_stream(iter(shares), moduli, 3, stats=stats))

    assert recovered == payload
    assert stats.stale_share_drops > 0


def test_decode_stream_drops_duplicate_modulus_shares():
    payload = os.urandom(512)
    moduli = _moduli(4)
    shares = list(encode_stream(io.BytesIO(payload), moduli, block_size=256))
    duplicated = []
    for share in shares:
        duplicated.append(share)
        duplicated.append(share)
    stats = DecodeWindowStats()

    recovered = b"".join(decode_stream(iter(duplicated), moduli, 2, stats=stats))

    assert recovered == payload
    assert stats.duplicate_share_drops > 0


def test_decode_stream_drops_too_far_ahead_shares():
    payload = os.urandom(1024)
    moduli = _moduli(4)
    shares = list(encode_stream(io.BytesIO(payload), moduli, block_size=256))
    reordered = []
    first_block = [share for share in shares if share.block_index == 0]
    second_block = [share for share in shares if share.block_index == 1]
    reordered.extend(first_block[:1])
    reordered.extend(second_block[:1])
    reordered.extend(first_block[1:2])
    reordered.extend(second_block[1:2])
    stats = DecodeWindowStats()

    list(decode_stream(iter(reordered), moduli, 2, window_size=1, stats=stats))

    assert stats.future_share_drops > 0
