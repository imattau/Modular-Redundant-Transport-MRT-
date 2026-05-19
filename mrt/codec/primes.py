from __future__ import annotations

import hashlib


def is_prime(n: int, rounds: int = 20) -> bool:
    """Return True if n is prime using Miller-Rabin."""
    if n < 2:
        return False

    small_primes = (2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37)
    if n in small_primes:
        return True
    if any(n % p == 0 for p in small_primes):
        return False

    d = n - 1
    s = 0
    while d % 2 == 0:
        d //= 2
        s += 1

    seed = hashlib.sha256(n.to_bytes((n.bit_length() + 7) // 8 or 1, "big")).digest()

    for round_idx in range(rounds):
        start = (round_idx * 4) % len(seed)
        base_bytes = seed[start : start + 4]
        if len(base_bytes) < 4:
            base_bytes += seed[: 4 - len(base_bytes)]
        a = 2 + (int.from_bytes(base_bytes, "big") % (n - 3))
        x = pow(a, d, n)
        if x == 1 or x == n - 1:
            continue
        for _ in range(s - 1):
            x = pow(x, 2, n)
            if x == n - 1:
                break
        else:
            return False
    return True


def generate_primes_from_seed(seed: bytes, n: int, bits: int = 64) -> list[int]:
    """Generate n distinct deterministic primes from a seed."""
    if n < 0:
        raise ValueError("n must be non-negative")
    if bits < 2:
        raise ValueError("bits must be at least 2")

    primes: list[int] = []
    counter = 0
    mask = (1 << bits) - 1
    high_bit = 1 << (bits - 1)

    while len(primes) < n:
        digest = hashlib.sha256(seed + counter.to_bytes(8, "little")).digest()
        candidate = int.from_bytes(digest, "big") & mask
        candidate |= high_bit
        candidate |= 1
        if is_prime(candidate) and candidate not in primes:
            primes.append(candidate)
        counter += 1
    return primes
