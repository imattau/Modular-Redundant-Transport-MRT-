from __future__ import annotations

from dataclasses import dataclass
from dataclasses import replace
import random

from mrt.codec.encoder import Share


@dataclass(frozen=True)
class NetworkProfile:
    loss_rate: float = 0.0
    reorder_jitter_ms: float = 0.0
    base_latency_ms: float = 0.0
    block_spacing_ms: float = 1.0
    share_spacing_ms: float = 0.05
    churn_events_per_peer: int = 0
    churn_duration_ms: float = 0.0
    retransmit_attempts: int = 0
    retransmit_backoff_ms: float = 10.0
    peer_replacement: bool = False
    seed: int = 0


NETWORK_PRESETS: dict[str, NetworkProfile] = {
    "light": NetworkProfile(
        loss_rate=0.0,
        reorder_jitter_ms=5.0,
        base_latency_ms=1.0,
        churn_events_per_peer=0,
        churn_duration_ms=0.0,
        retransmit_attempts=0,
        peer_replacement=False,
        seed=7,
    ),
    "moderate": NetworkProfile(
        loss_rate=0.05,
        reorder_jitter_ms=12.0,
        base_latency_ms=2.0,
        churn_events_per_peer=1,
        churn_duration_ms=50.0,
        retransmit_attempts=4,
        retransmit_backoff_ms=25.0,
        peer_replacement=True,
        seed=7,
    ),
    "harsh": NetworkProfile(
        loss_rate=0.15,
        reorder_jitter_ms=25.0,
        base_latency_ms=5.0,
        churn_events_per_peer=3,
        churn_duration_ms=100.0,
        retransmit_attempts=4,
        retransmit_backoff_ms=25.0,
        peer_replacement=True,
        seed=13,
    ),
}


@dataclass
class NetworkSimulationStats:
    generated_shares: int = 0
    delivered_shares: int = 0
    loss_drops: int = 0
    churn_drops: int = 0
    retransmit_attempts: int = 0
    rescued_shares: int = 0
    reordered_deliveries: int = 0
    delivery_span_ms: float = 0.0
    recovery_completion_ms: float = 0.0
    success: bool = False


@dataclass(frozen=True)
class DeliveredShare:
    share: Share
    send_seq: int
    send_time_ms: float
    arrival_time_ms: float
    peer_index: int


def _validate_profile(profile: NetworkProfile) -> None:
    if not 0.0 <= profile.loss_rate <= 1.0:
        raise ValueError("loss_rate must be between 0 and 1")
    if profile.reorder_jitter_ms < 0:
        raise ValueError("reorder_jitter_ms must be non-negative")
    if profile.base_latency_ms < 0:
        raise ValueError("base_latency_ms must be non-negative")
    if profile.block_spacing_ms < 0:
        raise ValueError("block_spacing_ms must be non-negative")
    if profile.share_spacing_ms < 0:
        raise ValueError("share_spacing_ms must be non-negative")
    if profile.churn_events_per_peer < 0:
        raise ValueError("churn_events_per_peer must be non-negative")
    if profile.churn_duration_ms < 0:
        raise ValueError("churn_duration_ms must be non-negative")
    if profile.retransmit_attempts < 0:
        raise ValueError("retransmit_attempts must be non-negative")
    if profile.retransmit_backoff_ms < 0:
        raise ValueError("retransmit_backoff_ms must be non-negative")


def preset_profile(name: str | None) -> NetworkProfile:
    if name is None:
        return NetworkProfile()
    try:
        return NETWORK_PRESETS[name]
    except KeyError as exc:
        raise ValueError(f"unknown network preset: {name}") from exc


def build_profile(
    preset: str | None,
    *,
    loss_rate: float | None = None,
    reorder_jitter_ms: float | None = None,
    base_latency_ms: float | None = None,
    churn_events_per_peer: int | None = None,
    churn_duration_ms: float | None = None,
    retransmit_attempts: int | None = None,
    retransmit_backoff_ms: float | None = None,
    peer_replacement: bool | None = None,
    seed: int | None = None,
) -> NetworkProfile:
    profile = preset_profile(preset)
    return replace(
        profile,
        loss_rate=profile.loss_rate if loss_rate is None else loss_rate,
        reorder_jitter_ms=profile.reorder_jitter_ms if reorder_jitter_ms is None else reorder_jitter_ms,
        base_latency_ms=profile.base_latency_ms if base_latency_ms is None else base_latency_ms,
        churn_events_per_peer=(
            profile.churn_events_per_peer if churn_events_per_peer is None else churn_events_per_peer
        ),
        churn_duration_ms=profile.churn_duration_ms if churn_duration_ms is None else churn_duration_ms,
        retransmit_attempts=profile.retransmit_attempts if retransmit_attempts is None else retransmit_attempts,
        retransmit_backoff_ms=(
            profile.retransmit_backoff_ms if retransmit_backoff_ms is None else retransmit_backoff_ms
        ),
        peer_replacement=profile.peer_replacement if peer_replacement is None else peer_replacement,
        seed=profile.seed if seed is None else seed,
    )


def _peer_outages(
    rng: random.Random,
    peer_count: int,
    horizon_ms: float,
    profile: NetworkProfile,
) -> dict[int, list[tuple[float, float]]]:
    if profile.churn_events_per_peer == 0 or profile.churn_duration_ms == 0:
        return {peer_index: [] for peer_index in range(peer_count)}

    outages: dict[int, list[tuple[float, float]]] = {peer_index: [] for peer_index in range(peer_count)}
    window = max(horizon_ms - profile.churn_duration_ms, 0.0)
    for peer_index in range(peer_count):
        for _ in range(profile.churn_events_per_peer):
            start = rng.uniform(0.0, window)
            outages[peer_index].append((start, start + profile.churn_duration_ms))
        outages[peer_index].sort()
    return outages


def _is_down(arrival_time_ms: float, outages: list[tuple[float, float]]) -> bool:
    for start, end in outages:
        if start <= arrival_time_ms <= end:
            return True
    return False


def deliver_shares(
    shares: list[Share],
    peer_count: int,
    profile: NetworkProfile,
) -> tuple[list[DeliveredShare], NetworkSimulationStats]:
    _validate_profile(profile)
    stats = NetworkSimulationStats(generated_shares=len(shares))
    if not shares:
        return [], stats

    rng = random.Random(profile.seed)
    max_block_index = max(share.block_index for share in shares)
    horizon_ms = (
        (max_block_index + 1) * profile.block_spacing_ms
        + peer_count * profile.share_spacing_ms
        + profile.base_latency_ms
        + profile.reorder_jitter_ms
        + profile.retransmit_attempts * profile.retransmit_backoff_ms
        + profile.churn_duration_ms
    )
    outages = _peer_outages(rng, peer_count, horizon_ms, profile)

    delivered: list[DeliveredShare] = []
    for share in shares:
        base_peer_index = share.mod_idx
        send_seq = share.block_index * peer_count + share.mod_idx
        send_time_ms = share.block_index * profile.block_spacing_ms + share.mod_idx * profile.share_spacing_ms

        for attempt in range(profile.retransmit_attempts + 1):
            peer_index = base_peer_index
            if attempt and profile.peer_replacement:
                peer_index = (base_peer_index + attempt) % peer_count

            effective_send_time = send_time_ms + attempt * profile.retransmit_backoff_ms
            if rng.random() < profile.loss_rate:
                stats.loss_drops += 1
                if attempt > 0:
                    stats.retransmit_attempts += 1
                continue

            delay_ms = profile.base_latency_ms + rng.uniform(0.0, profile.reorder_jitter_ms)
            arrival_time_ms = effective_send_time + delay_ms
            if _is_down(arrival_time_ms, outages.get(peer_index, [])):
                stats.churn_drops += 1
                if attempt > 0:
                    stats.retransmit_attempts += 1
                continue

            if attempt > 0:
                stats.rescued_shares += 1
                stats.retransmit_attempts += 1
            delivered.append(
                DeliveredShare(
                    share=share,
                    send_seq=send_seq,
                    send_time_ms=effective_send_time,
                    arrival_time_ms=arrival_time_ms,
                    peer_index=peer_index,
                )
            )
            break

    delivered.sort(key=lambda item: (item.arrival_time_ms, item.send_seq))
    stats.delivered_shares = len(delivered)
    if delivered:
        stats.delivery_span_ms = delivered[-1].arrival_time_ms - delivered[0].arrival_time_ms
    reordered = 0
    max_seen_send_seq = -1
    for item in delivered:
        if item.send_seq < max_seen_send_seq:
            reordered += 1
        else:
            max_seen_send_seq = item.send_seq
    stats.reordered_deliveries = reordered
    return delivered, stats


def recovery_completion_ms(
    delivered: list[DeliveredShare],
    k: int,
) -> float:
    if k < 1:
        raise ValueError("k must be at least 1")
    per_block: dict[int, list[DeliveredShare]] = {}
    for item in delivered:
        per_block.setdefault(item.share.block_index, []).append(item)

    completion = 0.0
    for block_items in per_block.values():
        seen_mods: set[int] = set()
        kth_arrival = None
        for item in sorted(block_items, key=lambda entry: (entry.arrival_time_ms, entry.send_seq)):
            if item.share.mod_idx in seen_mods:
                continue
            seen_mods.add(item.share.mod_idx)
            if len(seen_mods) == k:
                kth_arrival = item.arrival_time_ms
                break
        if kth_arrival is None:
            return 0.0
        completion = max(completion, kth_arrival)
    return completion
