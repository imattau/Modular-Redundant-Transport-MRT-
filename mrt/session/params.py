from __future__ import annotations

from dataclasses import dataclass
from functools import cached_property

from mrt.codec.primes import generate_primes_from_seed

PeerId = str


@dataclass
class SessionParams:
    transfer_id: bytes
    N: int
    k: int
    block_size: int
    moduli_seed: bytes
    confidential: bool
    peer_index_map: dict[PeerId, int]
    subblock_size: int = 256

    @cached_property
    def moduli(self) -> list[int]:
        return generate_primes_from_seed(self.moduli_seed, self.N)
