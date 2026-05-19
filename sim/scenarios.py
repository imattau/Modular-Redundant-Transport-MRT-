from __future__ import annotations

import io
import os
from collections import defaultdict

from mrt.codec.errors import InsufficientShares
from mrt.codec.primes import generate_primes_from_seed
from mrt.codec.stream import DecodeWindowStats, decode_stream, encode_stream
from mrt.transport.wire import serialize_share

from .network import NetworkProfile, deliver_shares, recovery_completion_ms
from .metrics import MetricCollector, timed
from .runner import SimConfig

_SEED = b"mrt-sim-seed-v1"


def _moduli(n: int) -> list[int]:
    return generate_primes_from_seed(_SEED, n)


def _k_shares_by_block(shares: list, k: int) -> list:
    blocks: dict[int, list] = defaultdict(list)
    for share in shares:
        if len(blocks[share.block_index]) < k:
            blocks[share.block_index].append(share)
    ordered: list = []
    for block_index in sorted(blocks):
        ordered.extend(blocks[block_index])
    return ordered


def _share_wire_size(share) -> int:
    return len(serialize_share(share))


def throughput_sweep(cfg: SimConfig, collector: MetricCollector) -> None:
    tags = {"n": cfg.n, "k": cfg.k}
    payload = os.urandom(cfg.data_size)
    moduli = _moduli(cfg.n)

    encode_timer = timed()
    with encode_timer:
        shares = list(
            encode_stream(
                io.BytesIO(payload),
                moduli,
                cfg.block_size,
                min_shares=cfg.k,
            )
        )
    encode_ms = max(encode_timer.elapsed_ms, 1e-9)

    k_shares = _k_shares_by_block(shares, cfg.k)

    decode_timer = timed()
    with decode_timer:
        recovered = b"".join(
            decode_stream(iter(k_shares), moduli, cfg.k, min_shares=cfg.k)
        )
    decode_ms = max(decode_timer.elapsed_ms, 1e-9)

    assert recovered == payload, "decode produced wrong output"

    total_share_bytes = sum(_share_wire_size(share) for share in shares)
    overhead_ratio = total_share_bytes / cfg.data_size if cfg.data_size else 1.0
    data_mb = cfg.data_size / (1024 * 1024)

    collector.record(
        "encode_throughput_mbps",
        data_mb / (encode_ms / 1000.0),
        unit="MB/s",
        tags=tags,
    )
    collector.record(
        "decode_throughput_mbps",
        data_mb / (decode_ms / 1000.0),
        unit="MB/s",
        tags=tags,
    )
    collector.record("overhead_ratio", overhead_ratio, unit="ratio", tags=tags)


def redundancy_sweep(cfg: SimConfig, collector: MetricCollector) -> None:
    tags = {"n": cfg.n, "k": cfg.k}
    payload = os.urandom(cfg.data_size)
    moduli = _moduli(cfg.n)
    shares = list(
        encode_stream(
            io.BytesIO(payload),
            moduli,
            cfg.block_size,
            min_shares=cfg.k,
        )
    )
    blocks: dict[int, list] = defaultdict(list)
    for share in shares:
        blocks[share.block_index].append(share)

    def attempt_decode(peer_count: int, *, stats: DecodeWindowStats | None = None) -> bool:
        subset = []
        for block_index in sorted(blocks):
            subset.extend(blocks[block_index][:peer_count])
        try:
            recovered = b"".join(
                decode_stream(
                    iter(subset),
                    moduli,
                    cfg.k,
                    min_shares=cfg.k,
                    stats=stats,
                )
            )
            return recovered == payload
        except Exception:
            return False

    min_peers = None
    redundancy_confirmed = True
    full_stats = DecodeWindowStats()
    for peer_count in range(cfg.n, 0, -1):
        success = attempt_decode(peer_count, stats=full_stats if peer_count == cfg.n else None)
        if success:
            min_peers = peer_count
        if peer_count >= cfg.k and not success:
            redundancy_confirmed = False
        if peer_count < cfg.k and success:
            redundancy_confirmed = False

    collector.record(
        "min_peers_to_decode",
        float(min_peers or cfg.k),
        unit="peers",
        tags=tags,
    )
    collector.record(
        "redundancy_confirmed",
        1.0 if redundancy_confirmed else 0.0,
        unit="bool",
        tags=tags,
    )
    collector.record(
        "stale_share_drops",
        float(full_stats.stale_share_drops),
        unit="shares",
        tags=tags,
    )
    collector.record(
        "duplicate_share_drops",
        float(full_stats.duplicate_share_drops),
        unit="shares",
        tags=tags,
    )
    collector.record(
        "future_share_drops",
        float(full_stats.future_share_drops),
        unit="shares",
        tags=tags,
    )
    collector.record(
        "window_evictions",
        float(full_stats.window_evictions),
        unit="blocks",
        tags=tags,
    )
    collector.record(
        "peak_window_occupancy",
        float(full_stats.peak_window_occupancy),
        unit="blocks",
        tags=tags,
    )


def secrecy_check(cfg: SimConfig, collector: MetricCollector) -> None:
    tags = {"n": cfg.n, "k": cfg.k}
    payload = os.urandom(cfg.data_size)
    moduli = _moduli(cfg.n)
    shares = list(
        encode_stream(
            io.BytesIO(payload),
            moduli,
            cfg.block_size,
            min_shares=cfg.k,
        )
    )
    blocks: dict[int, list] = defaultdict(list)
    for share in shares:
        blocks[share.block_index].append(share)

    insufficient = []
    for block_index in sorted(blocks):
        insufficient.extend(blocks[block_index][: max(cfg.k - 1, 0)])

    secrecy_holds = False
    try:
        recovered = b"".join(
            decode_stream(
                iter(insufficient),
                moduli,
                cfg.k,
                min_shares=cfg.k,
            )
        )
        secrecy_holds = recovered != payload
    except Exception:
        secrecy_holds = True

    collector.record("secrecy_holds", 1.0 if secrecy_holds else 0.0, unit="bool", tags=tags)


def network_sweep(
    cfg: SimConfig,
    collector: MetricCollector,
    profile: NetworkProfile | None = None,
) -> None:
    tags = {"n": cfg.n, "k": cfg.k}
    payload = os.urandom(cfg.data_size)
    moduli = _moduli(cfg.n)
    shares = list(
        encode_stream(
            io.BytesIO(payload),
            moduli,
            cfg.block_size,
            min_shares=cfg.k,
        )
    )
    network_profile = profile or NetworkProfile()
    delivered, stats = deliver_shares(shares, cfg.n, network_profile)
    try:
        recovered = b"".join(
            decode_stream(
                (item.share for item in delivered),
                moduli,
                cfg.k,
                min_shares=cfg.k,
            )
        )
        stats.success = recovered == payload
    except Exception:
        stats.success = False

    stats.recovery_completion_ms = recovery_completion_ms(delivered, cfg.k) if stats.success else 0.0

    collector.record("network_success", 1.0 if stats.success else 0.0, unit="bool", tags=tags)
    collector.record("network_loss_drops", float(stats.loss_drops), unit="shares", tags=tags)
    collector.record("network_churn_drops", float(stats.churn_drops), unit="shares", tags=tags)
    collector.record(
        "network_retransmit_attempts",
        float(stats.retransmit_attempts),
        unit="attempts",
        tags=tags,
    )
    collector.record(
        "network_rescued_shares",
        float(stats.rescued_shares),
        unit="shares",
        tags=tags,
    )
    collector.record(
        "network_reordered_deliveries",
        float(stats.reordered_deliveries),
        unit="shares",
        tags=tags,
    )
    collector.record("network_delivery_span_ms", float(stats.delivery_span_ms), unit="ms", tags=tags)
    collector.record(
        "network_recovery_completion_ms",
        float(stats.recovery_completion_ms),
        unit="ms",
        tags=tags,
    )
