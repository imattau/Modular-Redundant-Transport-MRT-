from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache

from .encoder import Share, _safe_subblock_size
from .errors import InsufficientShares, ReconstructionError

try:  # pragma: no cover - optional accelerator
    import gmpy2 as _gmpy2
except ModuleNotFoundError:  # pragma: no cover - exercised when dependency absent
    _gmpy2 = None

_GMPY2_MIN_BITS = 4096


@dataclass(frozen=True)
class CRTPlan:
    moduli: tuple[int, ...]
    quotients: tuple[int, ...]
    inverses: tuple[int, ...]
    modulus_product: int


def _mod_inverse(value: int, modulus: int) -> int:
    if _gmpy2 is not None:
        return int(_gmpy2.invert(value, modulus))
    return pow(value, -1, modulus)


def _bigint(value: int) -> int:
    if _gmpy2 is not None and hasattr(_gmpy2, "mpz"):
        return _gmpy2.mpz(value)
    return value


def _use_gmpy2(moduli: tuple[int, ...]) -> bool:
    return (
        _gmpy2 is not None
        and hasattr(_gmpy2, "mpz")
        and sum(modulus.bit_length() for modulus in moduli) >= _GMPY2_MIN_BITS
    )


@lru_cache(maxsize=256)
def prepare_crt(moduli: tuple[int, ...]) -> CRTPlan:
    if not moduli:
        return CRTPlan(moduli=(), quotients=(), inverses=(), modulus_product=1)

    use_gmpy2 = _use_gmpy2(moduli)
    modulus_product = _bigint(1) if use_gmpy2 else 1
    for modulus in moduli:
        modulus_product *= modulus

    quotients = tuple(modulus_product // modulus for modulus in moduli)
    try:
        inverses = tuple(
            _mod_inverse(int(quotient % modulus), modulus)
            for quotient, modulus in zip(quotients, moduli)
        )
    except (ValueError, ZeroDivisionError) as exc:
        raise ReconstructionError("moduli are not pairwise coprime") from exc
    return CRTPlan(
        moduli=moduli,
        quotients=quotients,
        inverses=inverses,
        modulus_product=modulus_product,
    )


def crt(
    residues: list[int],
    moduli: list[int],
    *,
    plan: CRTPlan | None = None,
) -> int:
    """Solve x modulo pairwise-coprime moduli using a cached CRT plan."""
    if len(residues) != len(moduli):
        raise ValueError("residues and moduli must be the same length")
    if not residues:
        return 0

    moduli_tuple = tuple(moduli)
    try:
        plan = plan or prepare_crt(moduli_tuple)
    except ReconstructionError:
        raise
    except Exception as exc:  # pragma: no cover - defensive guard for optional accelerators
        raise ReconstructionError("moduli are not pairwise coprime") from exc
    if plan.moduli != moduli_tuple:
        raise ValueError("CRT plan does not match moduli")
    if _use_gmpy2(moduli_tuple):
        total = _bigint(0)
        for residue, quotient, inverse in zip(
            residues, plan.quotients, plan.inverses
        ):
            total += _bigint(residue) * quotient * inverse
    else:
        total = sum(
            residue * quotient * inverse
            for residue, quotient, inverse in zip(
                residues, plan.quotients, plan.inverses
            )
        )
    return total % plan.modulus_product


def _chunk_lengths(block_length: int, subblock_size: int) -> list[int]:
    if subblock_size < 1:
        raise ValueError("subblock_size must be at least 1")
    if block_length <= 0:
        return []
    if block_length <= subblock_size:
        return [block_length]

    full_chunks, remainder = divmod(block_length, subblock_size)
    lengths = [subblock_size] * full_chunks
    if remainder:
        lengths.append(remainder)
    return lengths


def decode_block(
    shares: list[Share],
    moduli: list[int],
    *,
    subblock_size: int = 256,
    min_shares: int = 2,
    plan: CRTPlan | None = None,
) -> bytes:
    if len(shares) < 2:
        raise InsufficientShares(f"need at least 2 shares, got {len(shares)}")

    unique: dict[int, Share] = {}
    for share in shares:
        unique.setdefault(share.mod_idx, share)

    ordered_shares = sorted(unique.values(), key=lambda share: share.mod_idx)
    block_length = ordered_shares[0].block_length
    nonce = ordered_shares[0].nonce

    if block_length == 0:
        return b""

    effective_subblock_size = min(subblock_size, _safe_subblock_size(moduli, min_shares))
    share_moduli = [moduli[share.mod_idx] for share in ordered_shares]
    plan = plan or prepare_crt(tuple(share_moduli))

    if isinstance(ordered_shares[0].residue, tuple):
        chunk_lengths = _chunk_lengths(block_length, effective_subblock_size)
        chunk_count = len(chunk_lengths)
        if chunk_count == 0:
            return b""
        if any(
            not isinstance(share.residue, tuple) or len(share.residue) != chunk_count
            for share in ordered_shares
        ):
            raise ReconstructionError("batched shares disagree")

        chunks: list[bytes] = []
        for chunk_index, chunk_length in enumerate(chunk_lengths):
            residues = [share.residue[chunk_index] for share in ordered_shares]
            reconstructed = crt(residues, share_moduli, plan=plan)
            if reconstructed.bit_length() > chunk_length * 8:
                raise ReconstructionError(
                    f"reconstructed integer ({reconstructed.bit_length()} bits) exceeds "
                    f"chunk_length ({chunk_length} bytes)"
                )
            chunks.append(reconstructed.to_bytes(chunk_length, "big"))
        data = b"".join(chunks)
    else:
        residues = [share.residue for share in ordered_shares]
        reconstructed = crt(residues, share_moduli, plan=plan)
        if reconstructed.bit_length() > block_length * 8:
            raise ReconstructionError(
                f"reconstructed integer ({reconstructed.bit_length()} bits) exceeds "
                f"block_length ({block_length} bytes)"
            )
        data = reconstructed.to_bytes(block_length, "big")
    if nonce is not None:
        key = nonce[:block_length].ljust(block_length, b"\x00")
        data = bytes(a ^ b for a, b in zip(data, key))
    return data
