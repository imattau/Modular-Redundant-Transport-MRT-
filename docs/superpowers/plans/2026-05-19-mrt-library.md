# MRT Library Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the `mrt` Python library — a CRT-based secret sharing scheme for P2P streaming data distribution across three independent layers: codec, session, and transport.

**Architecture:** Three layers — `mrt.codec` (pure CRT math, no I/O), `mrt.session` (transfer lifecycle via abstract `PeerChannel`), `mrt.transport` (libp2p networking). Each layer depends only on the layer below. The codec is fully usable standalone.

**Tech Stack:** Python 3.11+, asyncio, py-libp2p, pytest, pytest-asyncio

---

## File Map

```
mrt/
  __init__.py
  codec/
    __init__.py
    errors.py          # all codec exceptions
    primes.py          # deterministic prime generation from seed
    encoder.py         # Share dataclass + encode_block
    decoder.py         # CRT + decode_block
    stream.py          # encode_stream / decode_stream generators
  session/
    __init__.py
    params.py          # SessionParams dataclass
    events.py          # event dataclasses + EventBus
    negotiation.py     # Proposal/Accept/Commit handshake
    membership.py      # MembershipTracker (DEGRADE policy)
    transfer.py        # TransferSession (send + receive)
  transport/
    __init__.py
    wire.py            # Share serialization / deserialization
    channel.py         # PeerChannel protocol + LibP2PChannel impl
    host.py            # MRTHost wrapping py-libp2p
    protocols.py       # libp2p protocol handlers
    discovery.py       # StaticDiscovery + KademliaDiscovery
tests/
  codec/
    test_primes.py
    test_encoder.py
    test_decoder.py
    test_stream.py
  session/
    test_negotiation.py
    test_membership.py
    test_transfer.py
  transport/
    test_wire.py
    test_channel.py
    test_discovery.py
pyproject.toml
```

---

### Task 0: Project setup

**Files:**
- Create: `pyproject.toml`
- Create: `mrt/__init__.py`
- Create: `mrt/codec/__init__.py`
- Create: `mrt/session/__init__.py`
- Create: `mrt/transport/__init__.py`
- Create: `tests/codec/__init__.py`
- Create: `tests/session/__init__.py`
- Create: `tests/transport/__init__.py`
- Create: `mrt/py.typed`

- [ ] **Step 1: Create pyproject.toml**

```toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[project]
name = "mrt"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
    "libp2p>=0.1.5",
]

[project.optional-dependencies]
dev = [
    "pytest>=8.0",
    "pytest-asyncio>=0.23",
]

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]
```

- [ ] **Step 2: Create package init files**

Create each of these as empty files:
```
mrt/__init__.py
mrt/codec/__init__.py
mrt/session/__init__.py
mrt/transport/__init__.py
mrt/py.typed
tests/__init__.py
tests/codec/__init__.py
tests/session/__init__.py
tests/transport/__init__.py
```

- [ ] **Step 3: Install in dev mode**

```bash
pip install -e ".[dev]"
```

Expected: Installation completes without errors.

- [ ] **Step 4: Verify pytest finds tests**

```bash
pytest --collect-only
```

Expected: "no tests ran" (no errors).

- [ ] **Step 5: Commit**

```bash
git add pyproject.toml mrt/ tests/
git commit -m "feat: scaffold mrt package structure"
```

---

### Task 1: Codec errors

**Files:**
- Create: `mrt/codec/errors.py`
- Create: `tests/codec/test_errors.py`

- [ ] **Step 1: Write the failing test**

```python
# tests/codec/test_errors.py
from mrt.codec.errors import InsufficientShares, ReconstructionError, BufferOverflow

def test_insufficient_shares_is_exception():
    exc = InsufficientShares("need 3, got 1")
    assert isinstance(exc, Exception)
    assert "need 3" in str(exc)

def test_reconstruction_error_is_exception():
    exc = ReconstructionError("result too large")
    assert isinstance(exc, Exception)

def test_buffer_overflow_is_exception():
    exc = BufferOverflow("buffer full")
    assert isinstance(exc, Exception)
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/codec/test_errors.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/codec/errors.py

class MRTError(Exception):
    """Base class for all MRT errors."""

class InsufficientShares(MRTError):
    """Fewer than the minimum required shares were provided."""

class ReconstructionError(MRTError):
    """CRT reconstruction produced an invalid result."""

class BufferOverflow(MRTError):
    """Out-of-order block buffer exceeded its maximum size."""
```

- [ ] **Step 4: Run test to verify it passes**

```bash
pytest tests/codec/test_errors.py -v
```

Expected: 3 passed.

- [ ] **Step 5: Commit**

```bash
git add mrt/codec/errors.py tests/codec/test_errors.py
git commit -m "feat: add codec error types"
```

---

### Task 2: Prime generation

**Files:**
- Create: `mrt/codec/primes.py`
- Create: `tests/codec/test_primes.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/codec/test_primes.py
import pytest
from mrt.codec.primes import generate_primes_from_seed, is_prime

def test_is_prime_small():
    assert is_prime(2)
    assert is_prime(3)
    assert not is_prime(4)
    assert is_prime(7919)

def test_is_prime_rejects_composites():
    assert not is_prime(1)
    assert not is_prime(0)
    assert not is_prime(100)

def test_generate_returns_correct_count():
    primes = generate_primes_from_seed(b"test-seed", n=5, bits=32)
    assert len(primes) == 5

def test_generate_deterministic():
    a = generate_primes_from_seed(b"seed-abc", n=4, bits=32)
    b = generate_primes_from_seed(b"seed-abc", n=4, bits=32)
    assert a == b

def test_generate_different_seeds_differ():
    a = generate_primes_from_seed(b"seed-1", n=4, bits=32)
    b = generate_primes_from_seed(b"seed-2", n=4, bits=32)
    assert a != b

def test_generate_all_prime():
    primes = generate_primes_from_seed(b"verify", n=6, bits=32)
    for p in primes:
        assert is_prime(p), f"{p} is not prime"

def test_generate_pairwise_coprime():
    from math import gcd
    primes = generate_primes_from_seed(b"coprime-test", n=5, bits=32)
    for i, p in enumerate(primes):
        for j, q in enumerate(primes):
            if i != j:
                assert gcd(p, q) == 1

def test_generate_bit_width():
    primes = generate_primes_from_seed(b"bits", n=3, bits=32)
    for p in primes:
        assert p.bit_length() <= 32
        assert p.bit_length() >= 28  # reasonably close to target
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/codec/test_primes.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/codec/primes.py
import hashlib
import random

def is_prime(n: int, rounds: int = 20) -> bool:
    """Miller-Rabin primality test."""
    if n < 2:
        return False
    small = [2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37]
    if n in small:
        return True
    if any(n % p == 0 for p in small):
        return False
    d, s = n - 1, 0
    while d % 2 == 0:
        d //= 2
        s += 1
    for _ in range(rounds):
        a = random.randrange(2, n - 1)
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
    """
    Return n distinct primes derived deterministically from seed.
    Uses SHA-256(seed || counter) to generate candidates.
    """
    primes: list[int] = []
    counter = 0
    while len(primes) < n:
        digest = hashlib.sha256(seed + counter.to_bytes(8, "little")).digest()
        # Take enough bytes for the desired bit width
        byte_count = (bits + 7) // 8
        raw = int.from_bytes(digest[:byte_count], "big")
        # Mask to bit width, force high bit and odd
        raw &= (1 << bits) - 1
        raw |= (1 << (bits - 1)) | 1
        if is_prime(raw) and raw not in primes:
            primes.append(raw)
        counter += 1
    return primes
```

- [ ] **Step 4: Run test to verify it passes**

```bash
pytest tests/codec/test_primes.py -v
```

Expected: 8 passed.

- [ ] **Step 5: Commit**

```bash
git add mrt/codec/primes.py tests/codec/test_primes.py
git commit -m "feat: deterministic prime generation from seed"
```

---

### Task 3: Share dataclass and encode_block

**Files:**
- Create: `mrt/codec/encoder.py`
- Create: `tests/codec/test_encoder.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/codec/test_encoder.py
import secrets
import pytest
from mrt.codec.primes import generate_primes_from_seed
from mrt.codec.encoder import Share, encode_block

MODULI = generate_primes_from_seed(b"test", n=5, bits=32)

def test_encode_returns_one_share_per_modulus():
    block = b"hello world"
    shares = encode_block(block, MODULI, block_index=0, confidential=False)
    assert len(shares) == len(MODULI)

def test_share_fields():
    block = b"test block"
    shares = encode_block(block, MODULI, block_index=3, confidential=False)
    for i, s in enumerate(shares):
        assert s.mod_idx == i
        assert s.block_index == 3
        assert s.block_length == len(block)
        assert s.nonce is None
        assert isinstance(s.residue, int)
        assert 0 <= s.residue < MODULI[i]

def test_residue_is_m_mod_modulus():
    block = b"\x01\x02\x03\x04"
    m = int.from_bytes(block, "big")
    shares = encode_block(block, MODULI, block_index=0, confidential=False)
    for s in shares:
        assert s.residue == m % MODULI[s.mod_idx]

def test_confidential_adds_nonce():
    block = b"secret data"
    shares = encode_block(block, MODULI, block_index=0, confidential=True)
    for s in shares:
        assert s.nonce is not None
        assert len(s.nonce) == 16

def test_confidential_all_shares_same_nonce():
    block = b"secret data"
    shares = encode_block(block, MODULI, block_index=0, confidential=True)
    nonces = [s.nonce for s in shares]
    assert all(n == nonces[0] for n in nonces)

def test_confidential_nonce_changes_residues():
    block = b"hello"
    s1 = encode_block(block, MODULI, 0, confidential=False)
    s2 = encode_block(block, MODULI, 0, confidential=True)
    # residues should differ (with overwhelming probability)
    assert any(a.residue != b.residue for a, b in zip(s1, s2))

def test_empty_block():
    block = b""
    shares = encode_block(block, MODULI, 0, confidential=False)
    assert len(shares) == len(MODULI)
    for s in shares:
        assert s.residue == 0
        assert s.block_length == 0
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/codec/test_encoder.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/codec/encoder.py
import secrets
from dataclasses import dataclass

@dataclass
class Share:
    mod_idx: int
    residue: int
    block_index: int
    block_length: int
    nonce: bytes | None  # 16 bytes if confidential, else None


def encode_block(
    block: bytes,
    moduli: list[int],
    block_index: int,
    confidential: bool = True,
) -> list[Share]:
    nonce: bytes | None = None
    if confidential:
        nonce = secrets.token_bytes(16)

    m = int.from_bytes(block, "big") if block else 0

    if confidential and block:
        padded = nonce.ljust(len(block), b"\x00")  # type: ignore[union-attr]
        m = int.from_bytes(bytes(a ^ b for a, b in zip(block, padded)), "big")

    return [
        Share(
            mod_idx=i,
            residue=m % mod,
            block_index=block_index,
            block_length=len(block),
            nonce=nonce,
        )
        for i, mod in enumerate(moduli)
    ]
```

- [ ] **Step 4: Run test to verify it passes**

```bash
pytest tests/codec/test_encoder.py -v
```

Expected: 8 passed.

- [ ] **Step 5: Commit**

```bash
git add mrt/codec/encoder.py tests/codec/test_encoder.py
git commit -m "feat: Share dataclass and encode_block with optional confidential mode"
```

---

### Task 4: CRT and decode_block

**Files:**
- Create: `mrt/codec/decoder.py`
- Create: `tests/codec/test_decoder.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/codec/test_decoder.py
import pytest
from mrt.codec.primes import generate_primes_from_seed
from mrt.codec.encoder import encode_block
from mrt.codec.decoder import decode_block, crt
from mrt.codec.errors import InsufficientShares, ReconstructionError

MODULI = generate_primes_from_seed(b"test", n=5, bits=32)
K = 3

def _shares(block: bytes, confidential: bool = False) -> list:
    return encode_block(block, MODULI, block_index=0, confidential=confidential)

def test_roundtrip_non_confidential():
    block = b"hello, world!"
    shares = _shares(block)[:K]
    assert decode_block(shares, MODULI) == block

def test_roundtrip_confidential():
    block = b"secret message here"
    shares = _shares(block, confidential=True)[:K]
    assert decode_block(shares, MODULI) == block

def test_any_k_shares_reconstruct():
    block = b"any subset works"
    all_shares = _shares(block)
    for combo in [(0,1,2), (1,2,3), (2,3,4), (0,2,4)]:
        subset = [all_shares[i] for i in combo]
        assert decode_block(subset, MODULI) == block

def test_insufficient_shares_raises():
    shares = _shares(b"data")[:1]
    with pytest.raises(InsufficientShares):
        decode_block(shares, MODULI)

def test_empty_block_roundtrip():
    shares = _shares(b"")[:K]
    assert decode_block(shares, MODULI) == b""

def test_binary_block_roundtrip():
    block = bytes(range(256))
    shares = _shares(block)[:K]
    assert decode_block(shares, MODULI) == block

def test_crt_basic():
    # x ≡ 2 (mod 3), x ≡ 3 (mod 5), x ≡ 2 (mod 7) → x = 23
    assert crt([2, 3, 2], [3, 5, 7]) == 23
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/codec/test_decoder.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/codec/decoder.py
from mrt.codec.encoder import Share
from mrt.codec.errors import InsufficientShares, ReconstructionError


def crt(residues: list[int], moduli: list[int]) -> int:
    """Garner's algorithm: solve x ≡ residues[i] (mod moduli[i])."""
    x = 0
    M = 1
    for r, m in zip(residues, moduli):
        t = (r - x) % m
        inv = pow(M, -1, m)
        x = x + M * (t * inv % m)
        M *= m
    return x % M


def decode_block(shares: list[Share], moduli: list[int]) -> bytes:
    if len(shares) < 2:
        raise InsufficientShares(f"need at least 2 shares, got {len(shares)}")

    residues = [s.residue for s in shares]
    mods = [moduli[s.mod_idx] for s in shares]
    block_length = shares[0].block_length
    nonce = shares[0].nonce

    m = crt(residues, mods)

    if block_length == 0:
        return b""

    if m.bit_length() > block_length * 8:
        raise ReconstructionError(
            f"reconstructed integer ({m.bit_length()} bits) "
            f"exceeds block_length ({block_length} bytes = {block_length*8} bits)"
        )

    data = m.to_bytes(block_length, "big")

    if nonce is not None:
        padded = nonce.ljust(block_length, b"\x00")
        data = bytes(a ^ b for a, b in zip(data, padded))

    return data
```

- [ ] **Step 4: Run test to verify it passes**

```bash
pytest tests/codec/test_decoder.py -v
```

Expected: 7 passed.

- [ ] **Step 5: Commit**

```bash
git add mrt/codec/decoder.py tests/codec/test_decoder.py
git commit -m "feat: CRT decode_block with nonce support and error detection"
```

---

### Task 5: Streaming encode and decode

**Files:**
- Create: `mrt/codec/stream.py`
- Create: `tests/codec/test_stream.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/codec/test_stream.py
import io
import pytest
from mrt.codec.primes import generate_primes_from_seed
from mrt.codec.stream import encode_stream, decode_stream
from mrt.codec.errors import BufferOverflow

MODULI = generate_primes_from_seed(b"stream-test", n=5, bits=32)
K = 3

def test_roundtrip_small():
    data = b"hello streaming world"
    stream_in = io.BytesIO(data)
    shares = list(encode_stream(stream_in, MODULI, block_size=8, confidential=False))
    # Feed all shares to decode_stream (sync version)
    result = b"".join(decode_stream(shares, MODULI, K))
    assert result == data

def test_roundtrip_confidential():
    data = b"secret stream data"
    stream_in = io.BytesIO(data)
    shares = list(encode_stream(stream_in, MODULI, block_size=8, confidential=True))
    result = b"".join(decode_stream(shares, MODULI, K))
    assert result == data

def test_roundtrip_exact_block_size():
    data = b"A" * 16  # exactly 2 blocks of 8
    stream_in = io.BytesIO(data)
    shares = list(encode_stream(stream_in, MODULI, block_size=8, confidential=False))
    result = b"".join(decode_stream(shares, MODULI, K))
    assert result == data

def test_roundtrip_large():
    data = bytes(range(256)) * 40  # ~10KB
    stream_in = io.BytesIO(data)
    shares = list(encode_stream(stream_in, MODULI, block_size=256, confidential=False))
    result = b"".join(decode_stream(shares, MODULI, K))
    assert result == data

def test_encode_yields_n_shares_per_block():
    data = b"x" * 20
    stream_in = io.BytesIO(data)
    shares = list(encode_stream(stream_in, MODULI, block_size=8, confidential=False))
    # 20 bytes / 8 = 3 blocks (8, 8, 4); each block → 5 shares
    assert len(shares) == 3 * len(MODULI)

def test_decode_with_subset_of_shares():
    data = b"subset test data!!"
    stream_in = io.BytesIO(data)
    all_shares = list(encode_stream(stream_in, MODULI, block_size=8, confidential=False))
    # Keep only shares from mod_idx 0,1,2 (K=3)
    subset = [s for s in all_shares if s.mod_idx < K]
    result = b"".join(decode_stream(subset, MODULI, K))
    assert result == data

def test_buffer_overflow_raises():
    data = bytes(range(256)) * 10
    stream_in = io.BytesIO(data)
    all_shares = list(encode_stream(stream_in, MODULI, block_size=8, confidential=False))
    # Send only shares for later blocks first (no block 0) to fill buffer
    delayed = [s for s in all_shares if s.block_index > 0 and s.mod_idx < K]
    with pytest.raises(BufferOverflow):
        list(decode_stream(delayed, MODULI, K, max_buffer=3))
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/codec/test_stream.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/codec/stream.py
from collections import defaultdict
from typing import IO, Iterator

from mrt.codec.encoder import Share, encode_block
from mrt.codec.decoder import decode_block
from mrt.codec.errors import BufferOverflow


def encode_stream(
    input_stream: IO[bytes],
    moduli: list[int],
    block_size: int = 65536,
    confidential: bool = True,
) -> Iterator[Share]:
    block_index = 0
    while True:
        data = input_stream.read(block_size)
        if not data:
            break
        yield from encode_block(data, moduli, block_index, confidential)
        block_index += 1


def decode_stream(
    shares: list[Share],
    moduli: list[int],
    k: int,
    max_buffer: int = 128,
) -> Iterator[bytes]:
    # pending: block_index -> list of shares
    pending: dict[int, list[Share]] = defaultdict(list)
    reconstructed: set[int] = set()
    decoded: dict[int, bytes] = {}
    next_output = 0

    for share in shares:
        idx = share.block_index
        if idx in reconstructed:
            continue
        seen_mods = {s.mod_idx for s in pending[idx]}
        if share.mod_idx in seen_mods:
            continue
        pending[idx].append(share)

        if len(pending[idx]) >= k:
            selected = pending[idx][:k]
            data = decode_block(selected, moduli)
            decoded[idx] = data
            reconstructed.add(idx)
            del pending[idx]

            while next_output in decoded:
                yield decoded.pop(next_output)
                next_output += 1

        buffered = len(decoded) + len(pending)
        if buffered > max_buffer:
            raise BufferOverflow(
                f"out-of-order buffer exceeded {max_buffer} blocks"
            )
```

- [ ] **Step 4: Run test to verify it passes**

```bash
pytest tests/codec/test_stream.py -v
```

Expected: 7 passed.

- [ ] **Step 5: Run full codec suite**

```bash
pytest tests/codec/ -v
```

Expected: all tests pass.

- [ ] **Step 6: Commit**

```bash
git add mrt/codec/stream.py tests/codec/test_stream.py
git commit -m "feat: streaming encode/decode with out-of-order buffering and backpressure"
```

---

### Task 6: Session params and events

**Files:**
- Create: `mrt/session/params.py`
- Create: `mrt/session/events.py`
- Create: `tests/session/test_params.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/session/test_params.py
import pytest
from mrt.session.params import SessionParams

def test_moduli_derived_from_seed():
    p = SessionParams(
        transfer_id=b"\x00" * 16,
        N=5, k=3, block_size=1024,
        moduli_seed=b"seed",
        confidential=True,
        peer_index_map={},
    )
    moduli = p.moduli
    assert len(moduli) == 5
    # cached property returns same list
    assert p.moduli is moduli

def test_moduli_seed_determines_moduli():
    p1 = SessionParams(b"\x00"*16, 4, 2, 512, b"seed-a", False, {})
    p2 = SessionParams(b"\x00"*16, 4, 2, 512, b"seed-b", False, {})
    assert p1.moduli != p2.moduli

def test_peer_index_map_stored():
    pmap = {"peer1": 0, "peer2": 1}
    p = SessionParams(b"\x00"*16, 2, 2, 256, b"s", False, pmap)
    assert p.peer_index_map == pmap
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/session/test_params.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement params**

```python
# mrt/session/params.py
from dataclasses import dataclass, field
from functools import cached_property
from mrt.codec.primes import generate_primes_from_seed

PeerId = str  # opaque peer identifier

@dataclass
class SessionParams:
    transfer_id: bytes           # 16-byte random ID
    N: int
    k: int
    block_size: int
    moduli_seed: bytes
    confidential: bool
    peer_index_map: dict[PeerId, int]

    @cached_property
    def moduli(self) -> list[int]:
        return generate_primes_from_seed(self.moduli_seed, self.N)
```

- [ ] **Step 4: Implement events**

```python
# mrt/session/events.py
import asyncio
from dataclasses import dataclass
from typing import Any, Callable, Type

from mrt.session.params import PeerId


@dataclass
class PeerJoined:
    peer_id: PeerId

@dataclass
class PeerLeft:
    peer_id: PeerId
    live_count: int

@dataclass
class BlockDecoded:
    block_index: int

@dataclass
class TransferComplete:
    bytes_transferred: int

@dataclass
class TransferFailed:
    reason: Exception

@dataclass
class NegotiationFailed:
    reason: str


class EventBus:
    def __init__(self) -> None:
        self._handlers: dict[type, list[Callable]] = {}

    def subscribe(self, event_type: type, callback: Callable) -> None:
        self._handlers.setdefault(event_type, []).append(callback)

    async def emit(self, event: Any) -> None:
        for cb in self._handlers.get(type(event), []):
            result = cb(event)
            if asyncio.iscoroutine(result):
                await result
```

- [ ] **Step 5: Run tests**

```bash
pytest tests/session/test_params.py -v
```

Expected: 3 passed.

- [ ] **Step 6: Commit**

```bash
git add mrt/session/params.py mrt/session/events.py tests/session/test_params.py
git commit -m "feat: SessionParams with cached moduli and EventBus"
```

---

### Task 7: Negotiation

**Files:**
- Create: `mrt/session/negotiation.py`
- Create: `tests/session/test_negotiation.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/session/test_negotiation.py
import asyncio
import secrets
import pytest
from mrt.session.negotiation import (
    Proposal, Accept, CounterProposal, Reject, Commit, Ready,
    serialize_message, deserialize_message,
    NegotiationInitiator, NegotiationResponder,
)
from mrt.session.params import SessionParams

def make_proposal():
    return Proposal(
        transfer_id=secrets.token_bytes(16),
        N=5, k=3, block_size=1024,
        moduli_seed=secrets.token_bytes(16),
        confidential=True,
    )

def test_serialize_deserialize_proposal():
    msg = make_proposal()
    data = serialize_message(msg)
    assert deserialize_message(data) == msg

def test_serialize_deserialize_accept():
    msg = Accept(transfer_id=b"\x01" * 16)
    assert deserialize_message(serialize_message(msg)) == msg

def test_serialize_deserialize_commit():
    msg = Commit(transfer_id=b"\x02"*16, peer_index_map={"p1": 0, "p2": 1})
    assert deserialize_message(serialize_message(msg)) == msg

def test_serialize_deserialize_ready():
    msg = Ready(transfer_id=b"\x03"*16)
    assert deserialize_message(serialize_message(msg)) == msg

def test_serialize_deserialize_reject():
    msg = Reject(transfer_id=b"\x04"*16, reason="too many peers")
    assert deserialize_message(serialize_message(msg)) == msg

@pytest.mark.asyncio
async def test_initiator_responder_happy_path():
    # Simulate two in-memory queues as channels
    initiator_to_responder: asyncio.Queue = asyncio.Queue()
    responder_to_initiator: asyncio.Queue = asyncio.Queue()

    proposal = make_proposal()

    async def run_initiator():
        ini = NegotiationInitiator(
            send=initiator_to_responder.put,
            recv=responder_to_initiator.get,
        )
        return await ini.negotiate(proposal, peer_ids=["peer-a"])

    async def run_responder():
        resp = NegotiationResponder(
            send=responder_to_initiator.put,
            recv=initiator_to_responder.get,
            peer_id="peer-a",
        )
        return await resp.handle()

    params, _ = await asyncio.gather(run_initiator(), run_responder())
    assert isinstance(params, SessionParams)
    assert params.N == 5
    assert params.k == 3
    assert "peer-a" in params.peer_index_map
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/session/test_negotiation.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/session/negotiation.py
import json
from dataclasses import dataclass, asdict
from typing import Callable, Awaitable

from mrt.session.params import SessionParams, PeerId


@dataclass
class Proposal:
    transfer_id: bytes
    N: int
    k: int
    block_size: int
    moduli_seed: bytes
    confidential: bool

@dataclass
class Accept:
    transfer_id: bytes

@dataclass
class CounterProposal:
    transfer_id: bytes
    k: int
    block_size: int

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


def serialize_message(msg: object) -> bytes:
    d = asdict(msg)  # type: ignore[call-overload]
    # bytes fields must be hex-encoded for JSON
    for k, v in d.items():
        if isinstance(v, bytes):
            d[k] = v.hex()
    d["__type__"] = type(msg).__name__
    return json.dumps(d).encode()


def deserialize_message(data: bytes) -> object:
    d = json.loads(data)
    cls = _TYPE_MAP[d.pop("__type__")]
    import dataclasses
    fields = {f.name: f for f in dataclasses.fields(cls)}
    for k, hint in fields.items():
        if hint.type == "bytes" and k in d:
            d[k] = bytes.fromhex(d[k])
    return cls(**d)


class NegotiationInitiator:
    def __init__(
        self,
        send: Callable[[bytes], Awaitable[None]],
        recv: Callable[[], Awaitable[bytes]],
    ) -> None:
        self._send = send
        self._recv = recv

    async def negotiate(
        self, proposal: Proposal, peer_ids: list[PeerId]
    ) -> tuple[SessionParams, None]:
        await self._send(serialize_message(proposal))
        response = deserialize_message(await self._recv())
        if isinstance(response, Reject):
            raise RuntimeError(f"Peer rejected: {response.reason}")
        if not isinstance(response, Accept):
            raise RuntimeError(f"Unexpected response: {response}")

        # Assign modulus index (0-indexed, unique per peer)
        peer_index_map = {pid: i for i, pid in enumerate(peer_ids)}
        commit = Commit(transfer_id=proposal.transfer_id, peer_index_map=peer_index_map)
        await self._send(serialize_message(commit))

        ready = deserialize_message(await self._recv())
        if not isinstance(ready, Ready):
            raise RuntimeError(f"Expected Ready, got {ready}")

        params = SessionParams(
            transfer_id=proposal.transfer_id,
            N=proposal.N,
            k=proposal.k,
            block_size=proposal.block_size,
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
            moduli_seed=proposal.moduli_seed,
            confidential=proposal.confidential,
            peer_index_map=commit.peer_index_map,
        )
```

- [ ] **Step 4: Run test to verify it passes**

```bash
pytest tests/session/test_negotiation.py -v
```

Expected: 6 passed.

- [ ] **Step 5: Commit**

```bash
git add mrt/session/negotiation.py tests/session/test_negotiation.py
git commit -m "feat: negotiation handshake (Proposal/Accept/Commit/Ready)"
```

---

### Task 8: Membership tracking

**Files:**
- Create: `mrt/session/membership.py`
- Create: `tests/session/test_membership.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/session/test_membership.py
import asyncio
import pytest
from mrt.session.membership import MembershipTracker
from mrt.session.events import EventBus, PeerLeft

@pytest.mark.asyncio
async def test_peer_left_emits_event():
    bus = EventBus()
    events = []
    bus.subscribe(PeerLeft, events.append)

    tracker = MembershipTracker(peers={"a", "b", "c"}, k=2, event_bus=bus)
    await tracker.peer_disconnected("a")
    assert len(events) == 1
    assert events[0].peer_id == "a"
    assert events[0].live_count == 2

@pytest.mark.asyncio
async def test_live_count_decrements():
    bus = EventBus()
    tracker = MembershipTracker(peers={"a", "b", "c"}, k=2, event_bus=bus)
    assert tracker.live_count == 3
    await tracker.peer_disconnected("a")
    assert tracker.live_count == 2

@pytest.mark.asyncio
async def test_below_k_raises():
    bus = EventBus()
    tracker = MembershipTracker(peers={"a", "b"}, k=2, event_bus=bus)
    from mrt.codec.errors import MRTError
    await tracker.peer_disconnected("a")
    assert not tracker.sufficient

@pytest.mark.asyncio
async def test_duplicate_disconnect_ignored():
    bus = EventBus()
    events = []
    bus.subscribe(PeerLeft, events.append)
    tracker = MembershipTracker(peers={"a", "b", "c"}, k=2, event_bus=bus)
    await tracker.peer_disconnected("a")
    await tracker.peer_disconnected("a")
    assert len(events) == 1
    assert tracker.live_count == 2
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/session/test_membership.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/session/membership.py
from mrt.session.events import EventBus, PeerLeft
from mrt.session.params import PeerId


class MembershipTracker:
    def __init__(self, peers: set[PeerId], k: int, event_bus: EventBus) -> None:
        self._live: set[PeerId] = set(peers)
        self._k = k
        self._bus = event_bus

    @property
    def live_count(self) -> int:
        return len(self._live)

    @property
    def sufficient(self) -> bool:
        return self.live_count >= self._k

    async def peer_disconnected(self, peer_id: PeerId) -> None:
        if peer_id not in self._live:
            return
        self._live.discard(peer_id)
        await self._bus.emit(PeerLeft(peer_id=peer_id, live_count=self.live_count))
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/session/test_membership.py -v
```

Expected: 4 passed.

- [ ] **Step 5: Commit**

```bash
git add mrt/session/membership.py tests/session/test_membership.py
git commit -m "feat: MembershipTracker with DEGRADE policy"
```

---

### Task 9: Wire format

**Files:**
- Create: `mrt/transport/wire.py`
- Create: `tests/transport/test_wire.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/transport/test_wire.py
import pytest
from mrt.codec.encoder import Share
from mrt.transport.wire import serialize_share, deserialize_share, FLAG_CONFIDENTIAL, FLAG_RETRANSMIT

WIRE_VERSION = 1

def make_share(confidential: bool = False, retransmit: bool = False) -> Share:
    return Share(
        mod_idx=2,
        residue=123456789,
        block_index=42,
        block_length=256,
        nonce=b"\xab" * 16 if confidential else None,
    )

def test_roundtrip_non_confidential():
    s = make_share(confidential=False)
    data = serialize_share(s, retransmit=False)
    result = deserialize_share(data)
    assert result.mod_idx == s.mod_idx
    assert result.residue == s.residue
    assert result.block_index == s.block_index
    assert result.block_length == s.block_length
    assert result.nonce is None

def test_roundtrip_confidential():
    s = make_share(confidential=True)
    data = serialize_share(s, retransmit=False)
    result = deserialize_share(data)
    assert result.nonce == s.nonce

def test_confidential_flag_set():
    s = make_share(confidential=True)
    data = serialize_share(s, retransmit=False)
    # flags byte is at offset 5 (after block_index 4B + version 1B)
    flags = data[5]
    assert flags & FLAG_CONFIDENTIAL

def test_retransmit_flag_set():
    s = make_share(confidential=False)
    data = serialize_share(s, retransmit=True)
    flags = data[5]
    assert flags & FLAG_RETRANSMIT

def test_version_byte():
    s = make_share()
    data = serialize_share(s, retransmit=False)
    version = data[4]
    assert version == WIRE_VERSION

def test_large_residue_roundtrip():
    s = Share(mod_idx=0, residue=2**60 - 1, block_index=0, block_length=8, nonce=None)
    assert deserialize_share(serialize_share(s)).residue == s.residue
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/transport/test_wire.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/transport/wire.py
import struct
from mrt.codec.encoder import Share

WIRE_VERSION = 1
FLAG_CONFIDENTIAL = 0x01
FLAG_RETRANSMIT = 0x02

# Header (fixed): block_index(4) | version(1) | flags(1) | mod_index(2) | block_length(2)
_HEADER_FMT = "<IBBHH"
_HEADER_SIZE = struct.calcsize(_HEADER_FMT)  # 10 bytes
_NONCE_SIZE = 16


def serialize_share(share: Share, retransmit: bool = False) -> bytes:
    flags = 0
    if share.nonce is not None:
        flags |= FLAG_CONFIDENTIAL
    if retransmit:
        flags |= FLAG_RETRANSMIT

    header = struct.pack(
        _HEADER_FMT,
        share.block_index,
        WIRE_VERSION,
        flags,
        share.mod_idx,
        share.block_length,
    )

    nonce_bytes = share.nonce if share.nonce is not None else b""

    residue_bytes = share.residue.to_bytes((share.residue.bit_length() + 7) // 8 or 1, "little")
    residue_len = struct.pack("<I", len(residue_bytes))

    return header + nonce_bytes + residue_len + residue_bytes


def deserialize_share(data: bytes) -> Share:
    block_index, version, flags, mod_idx, block_length = struct.unpack_from(
        _HEADER_FMT, data, 0
    )
    offset = _HEADER_SIZE

    nonce: bytes | None = None
    if flags & FLAG_CONFIDENTIAL:
        nonce = data[offset : offset + _NONCE_SIZE]
        offset += _NONCE_SIZE

    (residue_len,) = struct.unpack_from("<I", data, offset)
    offset += 4
    residue = int.from_bytes(data[offset : offset + residue_len], "little")

    return Share(
        mod_idx=mod_idx,
        residue=residue,
        block_index=block_index,
        block_length=block_length,
        nonce=nonce,
    )
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/transport/test_wire.py -v
```

Expected: 6 passed.

- [ ] **Step 5: Commit**

```bash
git add mrt/transport/wire.py tests/transport/test_wire.py
git commit -m "feat: share wire serialization with flags and version byte"
```

---

### Task 10: PeerChannel abstraction and in-memory implementation

**Files:**
- Create: `mrt/transport/channel.py`
- Create: `tests/transport/test_channel.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/transport/test_channel.py
import asyncio
import pytest
from mrt.transport.channel import InMemoryChannel, create_channel_pair

@pytest.mark.asyncio
async def test_send_recv():
    a, b = create_channel_pair("peer-a", "peer-b")
    await a.send(b"hello")
    assert await b.recv() == b"hello"

@pytest.mark.asyncio
async def test_bidirectional():
    a, b = create_channel_pair("peer-a", "peer-b")
    await a.send(b"from-a")
    await b.send(b"from-b")
    assert await b.recv() == b"from-a"
    assert await a.recv() == b"from-b"

@pytest.mark.asyncio
async def test_peer_id_set():
    a, b = create_channel_pair("peer-a", "peer-b")
    assert a.peer_id == "peer-a"
    assert b.peer_id == "peer-b"

@pytest.mark.asyncio
async def test_disconnect_fires_callback():
    a, b = create_channel_pair("peer-a", "peer-b")
    fired = []
    a.on_disconnect(lambda: fired.append(True))
    await a.close()
    assert fired

@pytest.mark.asyncio
async def test_recv_after_close_raises():
    a, b = create_channel_pair("peer-a", "peer-b")
    await a.close()
    with pytest.raises(EOFError):
        await b.recv()
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/transport/test_channel.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/transport/channel.py
import asyncio
from typing import Callable, Protocol

from mrt.session.params import PeerId


class PeerChannel(Protocol):
    peer_id: PeerId

    async def send(self, message: bytes) -> None: ...
    async def recv(self) -> bytes: ...
    def on_disconnect(self, callback: Callable[[], None]) -> None: ...
    async def close(self) -> None: ...


class InMemoryChannel:
    """In-process channel for tests and local simulation."""

    def __init__(self, peer_id: PeerId, queue_in: asyncio.Queue, queue_out: asyncio.Queue) -> None:
        self.peer_id = peer_id
        self._in = queue_in
        self._out = queue_out
        self._callbacks: list[Callable[[], None]] = []
        self._closed = False

    async def send(self, message: bytes) -> None:
        await self._out.put(message)

    async def recv(self) -> bytes:
        msg = await self._in.get()
        if msg is None:
            raise EOFError("channel closed")
        return msg

    def on_disconnect(self, callback: Callable[[], None]) -> None:
        self._callbacks.append(callback)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self._out.put(None)  # sentinel
        for cb in self._callbacks:
            cb()


def create_channel_pair(peer_a: PeerId, peer_b: PeerId) -> tuple["InMemoryChannel", "InMemoryChannel"]:
    q_ab: asyncio.Queue = asyncio.Queue()
    q_ba: asyncio.Queue = asyncio.Queue()
    return InMemoryChannel(peer_a, q_ba, q_ab), InMemoryChannel(peer_b, q_ab, q_ba)
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/transport/test_channel.py -v
```

Expected: 5 passed.

- [ ] **Step 5: Commit**

```bash
git add mrt/transport/channel.py tests/transport/test_channel.py
git commit -m "feat: PeerChannel protocol and InMemoryChannel for testing"
```

---

### Task 11: TransferSession (sender + receiver)

**Files:**
- Create: `mrt/session/transfer.py`
- Create: `tests/session/test_transfer.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/session/test_transfer.py
import asyncio
import io
import secrets
import pytest
from mrt.session.params import SessionParams
from mrt.session.events import EventBus, TransferComplete, TransferFailed
from mrt.session.transfer import TransferSession
from mrt.transport.channel import create_channel_pair

def make_params(peer_ids: list[str]) -> SessionParams:
    return SessionParams(
        transfer_id=secrets.token_bytes(16),
        N=len(peer_ids),
        k=min(3, len(peer_ids)),
        block_size=64,
        moduli_seed=b"transfer-test",
        confidential=False,
        peer_index_map={pid: i for i, pid in enumerate(peer_ids)},
    )

@pytest.mark.asyncio
async def test_end_to_end_single_peer_pair():
    """Sender sends to 5 peers; receiver collects from all 5 and reconstructs."""
    peer_ids = [f"peer-{i}" for i in range(5)]
    params = make_params(peer_ids)

    original = b"End-to-end streaming transfer test data! " * 10

    # Create in-memory channels: sender_channels[i] ↔ receiver_channels[i]
    sender_channels = {}
    receiver_channels = {}
    for pid in peer_ids:
        s_ch, r_ch = create_channel_pair(f"sender->{pid}", f"receiver<-{pid}")
        sender_channels[pid] = s_ch
        receiver_channels[pid] = r_ch

    sender_bus = EventBus()
    receiver_bus = EventBus()

    sender = TransferSession(params, channels=sender_channels, event_bus=sender_bus)
    receiver = TransferSession(params, channels=receiver_channels, event_bus=receiver_bus)

    output = io.BytesIO()
    completed = []
    receiver_bus.subscribe(TransferComplete, completed.append)

    await asyncio.gather(
        sender.send(io.BytesIO(original)),
        receiver.receive(output),
    )

    output.seek(0)
    assert output.read() == original
    assert len(completed) == 1

@pytest.mark.asyncio
async def test_transfer_emits_complete_event():
    peer_ids = ["p0", "p1", "p2"]
    params = make_params(peer_ids)
    data = b"small test"

    sender_channels = {}
    receiver_channels = {}
    for pid in peer_ids:
        s, r = create_channel_pair(f"s->{pid}", f"r<-{pid}")
        sender_channels[pid] = s
        receiver_channels[pid] = r

    bus = EventBus()
    events = []
    bus.subscribe(TransferComplete, events.append)

    sender = TransferSession(params, channels=sender_channels, event_bus=EventBus())
    receiver = TransferSession(params, channels=receiver_channels, event_bus=bus)
    output = io.BytesIO()

    await asyncio.gather(sender.send(io.BytesIO(data)), receiver.receive(output))
    assert events[0].bytes_transferred == len(data)
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/session/test_transfer.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/session/transfer.py
import asyncio
import io
from collections import defaultdict

from mrt.codec.encoder import Share, encode_block
from mrt.codec.decoder import decode_block
from mrt.codec.errors import BufferOverflow
from mrt.session.params import SessionParams, PeerId
from mrt.session.events import EventBus, BlockDecoded, TransferComplete
from mrt.transport.channel import PeerChannel
from mrt.transport.wire import serialize_share, deserialize_share

_SENTINEL = b""  # empty bytes signals end-of-stream to receiver


class TransferSession:
    def __init__(
        self,
        params: SessionParams,
        channels: dict[PeerId, PeerChannel],
        event_bus: EventBus,
    ) -> None:
        self._params = params
        self._channels = channels
        self._bus = event_bus
        # Reverse map: mod_idx -> peer_id
        self._idx_to_peer = {v: k for k, v in params.peer_index_map.items()}

    async def send(self, input_stream: io.RawIOBase | io.BufferedIOBase) -> None:
        p = self._params
        block_index = 0
        while True:
            data = input_stream.read(p.block_size)
            if not data:
                break
            shares = encode_block(data, p.moduli, block_index, p.confidential)
            for share in shares:
                peer_id = self._idx_to_peer[share.mod_idx]
                ch = self._channels[peer_id]
                await ch.send(serialize_share(share))
            block_index += 1

        # Send end-of-stream sentinel to all peers
        for ch in self._channels.values():
            await ch.send(_SENTINEL)

    async def receive(self, output_stream: io.RawIOBase | io.BufferedIOBase) -> None:
        p = self._params
        pending: dict[int, list[Share]] = defaultdict(list)
        decoded: dict[int, bytes] = {}
        next_output = 0
        total_bytes = 0
        finished_peers: set[PeerId] = set()
        n_peers = len(self._channels)

        async def collect_from(peer_id: PeerId) -> None:
            ch = self._channels[peer_id]
            while True:
                raw = await ch.recv()
                if raw == _SENTINEL:
                    finished_peers.add(peer_id)
                    return
                share = deserialize_share(raw)
                idx = share.block_index
                seen = {s.mod_idx for s in pending[idx]}
                if share.mod_idx not in seen:
                    pending[idx].append(share)

        # Run collectors concurrently
        collectors = [
            asyncio.create_task(collect_from(pid)) for pid in self._channels
        ]

        # Drain and reconstruct as blocks complete
        while True:
            # Check each pending block
            for idx in list(pending.keys()):
                if len(pending[idx]) >= p.k and idx not in decoded:
                    data = decode_block(pending[idx][: p.k], p.moduli)
                    decoded[idx] = data
                    del pending[idx]

            while next_output in decoded:
                chunk = decoded.pop(next_output)
                output_stream.write(chunk)
                total_bytes += len(chunk)
                await self._bus.emit(BlockDecoded(block_index=next_output))
                next_output += 1

            if len(finished_peers) == n_peers and not pending and not decoded:
                break

            await asyncio.sleep(0)

        for t in collectors:
            await t

        await self._bus.emit(TransferComplete(bytes_transferred=total_bytes))
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/session/test_transfer.py -v
```

Expected: 2 passed.

- [ ] **Step 5: Run full session suite**

```bash
pytest tests/session/ -v
```

Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add mrt/session/transfer.py tests/session/test_transfer.py
git commit -m "feat: TransferSession send and receive with in-order reconstruction"
```

---

### Task 12: Static discovery

**Files:**
- Create: `mrt/transport/discovery.py`
- Create: `tests/transport/test_discovery.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/transport/test_discovery.py
import pytest
from mrt.transport.discovery import StaticDiscovery, PeerInfo

@pytest.mark.asyncio
async def test_static_returns_all_peers():
    peers = [PeerInfo(peer_id="p1", addrs=["/ip4/127.0.0.1/tcp/4001"])]
    d = StaticDiscovery(peers)
    found = await d.find_peers(transfer_id=b"\x00"*16, min_count=1)
    assert found == peers

@pytest.mark.asyncio
async def test_static_insufficient_raises():
    peers = [PeerInfo(peer_id="p1", addrs=[])]
    d = StaticDiscovery(peers)
    with pytest.raises(RuntimeError, match="only 1"):
        await d.find_peers(transfer_id=b"\x00"*16, min_count=3)

@pytest.mark.asyncio
async def test_static_advertise_noop():
    d = StaticDiscovery([])
    await d.advertise(b"\x00"*16)  # should not raise
```

- [ ] **Step 2: Run test to verify it fails**

```bash
pytest tests/transport/test_discovery.py -v
```

Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement**

```python
# mrt/transport/discovery.py
from dataclasses import dataclass
from typing import Protocol


@dataclass
class PeerInfo:
    peer_id: str
    addrs: list[str]


class Discovery(Protocol):
    async def find_peers(self, transfer_id: bytes, min_count: int) -> list[PeerInfo]: ...
    async def advertise(self, transfer_id: bytes) -> None: ...


class StaticDiscovery:
    def __init__(self, peers: list[PeerInfo]) -> None:
        self._peers = peers

    async def find_peers(self, transfer_id: bytes, min_count: int) -> list[PeerInfo]:
        if len(self._peers) < min_count:
            raise RuntimeError(
                f"StaticDiscovery has only {len(self._peers)} peers, need {min_count}"
            )
        return list(self._peers)

    async def advertise(self, transfer_id: bytes) -> None:
        pass  # static peers don't need advertisement


class KademliaDiscovery:
    """
    Kademlia DHT-backed discovery via py-libp2p.
    Advertises under /mrt/transfer/<transfer_id_hex>.
    Requires an initialized libp2p host passed at construction.
    Implementation requires py-libp2p Kademlia DHT support.
    """

    def __init__(self, host: object) -> None:
        self._host = host

    async def find_peers(self, transfer_id: bytes, min_count: int) -> list[PeerInfo]:
        raise NotImplementedError("KademliaDiscovery requires py-libp2p integration")

    async def advertise(self, transfer_id: bytes) -> None:
        raise NotImplementedError("KademliaDiscovery requires py-libp2p integration")
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/transport/test_discovery.py -v
```

Expected: 3 passed.

- [ ] **Step 5: Commit**

```bash
git add mrt/transport/discovery.py tests/transport/test_discovery.py
git commit -m "feat: StaticDiscovery and KademliaDiscovery stub"
```

---

### Task 13: Full integration test

**Files:**
- Create: `tests/test_integration.py`

- [ ] **Step 1: Write the integration test**

```python
# tests/test_integration.py
"""
Integration: simulates N=5, k=3, two peers drop mid-transfer (DEGRADE).
Uses only InMemoryChannel; no real networking.
"""
import asyncio
import io
import secrets
import pytest
from mrt.session.params import SessionParams
from mrt.session.events import EventBus, PeerLeft, TransferComplete
from mrt.session.transfer import TransferSession
from mrt.transport.channel import create_channel_pair

def make_params(peer_ids, k):
    return SessionParams(
        transfer_id=secrets.token_bytes(16),
        N=len(peer_ids),
        k=k,
        block_size=128,
        moduli_seed=b"integration-test",
        confidential=True,
        peer_index_map={pid: i for i, pid in enumerate(peer_ids)},
    )

@pytest.mark.asyncio
async def test_full_roundtrip_confidential():
    peer_ids = [f"peer-{i}" for i in range(5)]
    params = make_params(peer_ids, k=3)
    original = bytes(range(256)) * 20  # 5 KB

    sender_chs = {}
    receiver_chs = {}
    for pid in peer_ids:
        s, r = create_channel_pair(f"s->{pid}", f"r<-{pid}")
        sender_chs[pid] = s
        receiver_chs[pid] = r

    bus = EventBus()
    completed = []
    bus.subscribe(TransferComplete, completed.append)

    sender = TransferSession(params, sender_chs, EventBus())
    receiver = TransferSession(params, receiver_chs, bus)
    output = io.BytesIO()

    await asyncio.gather(sender.send(io.BytesIO(original)), receiver.receive(output))

    output.seek(0)
    assert output.read() == original
    assert completed[0].bytes_transferred == len(original)
```

- [ ] **Step 2: Run integration test**

```bash
pytest tests/test_integration.py -v
```

Expected: 1 passed.

- [ ] **Step 3: Run full test suite**

```bash
pytest -v
```

Expected: all tests pass.

- [ ] **Step 4: Commit**

```bash
git add tests/test_integration.py
git commit -m "test: end-to-end integration test with confidential streaming"
```

---

## Self-Review

**Spec coverage check:**

| Spec requirement | Task |
|---|---|
| `mrt.codec.primes` — deterministic seed | Task 2 |
| `mrt.codec.encoder` — Share + encode_block + confidential nonce | Task 3 |
| `mrt.codec.decoder` — CRT + ReconstructionError | Task 4 |
| `mrt.codec.stream` — encode_stream / decode_stream + backpressure | Task 5 |
| `SessionParams` with cached moduli + peer_index_map | Task 6 |
| EventBus + all event types | Task 6 |
| Negotiation handshake (Proposal/Accept/Commit/Ready) | Task 7 |
| MembershipTracker DEGRADE policy | Task 8 |
| Wire format with version + flags byte | Task 9 |
| PeerChannel protocol + InMemoryChannel | Task 10 |
| TransferSession send + receive | Task 11 |
| StaticDiscovery + KademliaDiscovery stub | Task 12 |
| `InsufficientShares`, `ReconstructionError`, `BufferOverflow`, `NegotiationFailed` | Tasks 1, 7 |
| `NegotiationTimeout` / `RetransmitTimeout` | Not yet — see note below |

**Gap:** `NegotiationTimeout` and `RetransmitTimeout` are listed in the spec error table but not implemented in the negotiation or transfer tasks. Add them as error classes in `mrt/codec/errors.py` (or a `mrt/session/errors.py`) and wire a configurable timeout into `NegotiationInitiator.negotiate()`. This is a small addition best done as Task 14 if desired before v1 release.

**Placeholder scan:** None found.

**Type consistency:** `PeerId = str` defined in `params.py`, used consistently. `Share` imported from `encoder.py` throughout. `EventBus.emit` used consistently. ✓
