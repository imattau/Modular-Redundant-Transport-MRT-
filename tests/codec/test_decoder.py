from __future__ import annotations

from mrt.codec import decoder
from mrt.codec.encoder import encode_block
from mrt.codec.primes import generate_primes_from_seed


def _moduli(n: int) -> list[int]:
    return generate_primes_from_seed(b"decoder-test-seed", n)


def test_prepare_crt_is_cached():
    moduli = tuple(_moduli(4))
    decoder.prepare_crt.cache_clear()

    plan1 = decoder.prepare_crt(moduli)
    plan2 = decoder.prepare_crt(moduli)

    assert plan1 is plan2
    assert decoder.prepare_crt.cache_info().hits >= 1


def test_decode_block_reuses_cached_crt_plan():
    moduli = _moduli(5)
    block = b"abcdefgh"
    shares = encode_block(block, moduli, block_index=0, confidential=False)
    subset = shares[:3]
    decoder.prepare_crt.cache_clear()

    decoded1 = decoder.decode_block(subset, moduli)
    hits_before = decoder.prepare_crt.cache_info().hits
    decoded2 = decoder.decode_block(subset, moduli)
    hits_after = decoder.prepare_crt.cache_info().hits

    assert decoded1 == block
    assert decoded2 == block
    assert hits_after > hits_before


def test_prepare_crt_uses_optional_gmpy2_inverse(monkeypatch):
    calls: list[tuple[int, int]] = []

    class FakeGmpy2:
        @staticmethod
        def invert(value: int, modulus: int) -> int:
            calls.append((value, modulus))
            return pow(value, -1, modulus)

    moduli = tuple(_moduli(3))
    monkeypatch.setattr(decoder, "_gmpy2", FakeGmpy2())
    monkeypatch.setattr(decoder, "_GMPY2_MIN_BITS", 0)
    decoder.prepare_crt.cache_clear()

    plan = decoder.prepare_crt(moduli)

    assert plan.moduli == moduli
    assert len(calls) == len(moduli)
