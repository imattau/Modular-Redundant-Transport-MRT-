from __future__ import annotations

import datetime
import platform
import sys
from pathlib import Path
from typing import Any

from .metrics import MetricCollector
from .runner import SimConfig


def _first(collector: MetricCollector, name: str, **tags: object) -> float:
    for entry in collector.filter(**tags):
        if entry["name"] == name:
            return float(entry["value"])
    return 0.0


def _has(collector: MetricCollector, name: str) -> bool:
    return any(entry["name"] == name for entry in collector.all())


def render_report(
    collector: MetricCollector,
    configs: list[SimConfig],
    output_path: str | Path,
    cli_args: list[str] | None = None,
    network_preset: str | None = None,
) -> None:
    lines: list[str] = []
    today = datetime.date.today().isoformat()
    lines.append("# MRT Simulation Report")
    lines.append("")
    lines.append(f"**Run date:** {today}  ")
    lines.append(f"**CLI args:** {' '.join(cli_args) if cli_args else 'unavailable'}  ")
    if network_preset:
        lines.append(f"**Network preset:** {network_preset}  ")
    try:
        import mrt

        version = getattr(mrt, "__version__", "unknown")
    except Exception:
        version = "unknown"
    lines.append(f"**MRT library version:** {version}  ")
    lines.append("")

    lines.append("## Summary")
    lines.append("")
    lines.append("| N | K | Encode MB/s | Decode MB/s | Overhead Ratio |")
    lines.append("|---|---|-------------|-------------|----------------|")
    for cfg in configs:
        tags = {"n": cfg.n, "k": cfg.k}
        enc = _first(collector, "encode_throughput_mbps", **tags)
        dec = _first(collector, "decode_throughput_mbps", **tags)
        ovh = _first(collector, "overhead_ratio", **tags)
        lines.append(f"| {cfg.n} | {cfg.k} | {enc:.2f} | {dec:.2f} | {ovh:.2f} |")
    lines.append("")

    lines.append("## Redundancy")
    lines.append("")
    lines.append("| N | K | Min Peers for Decode | Redundancy Confirmed |")
    lines.append("|---|---|----------------------|----------------------|")
    for cfg in configs:
        tags = {"n": cfg.n, "k": cfg.k}
        min_peers = _first(collector, "min_peers_to_decode", **tags)
        confirmed = _first(collector, "redundancy_confirmed", **tags)
        lines.append(f"| {cfg.n} | {cfg.k} | {int(min_peers)} | {'Yes' if confirmed else 'No'} |")
    lines.append("")

    lines.append("## Decoder Stats")
    lines.append("")
    lines.append(
        "| N | K | Stale Drops | Duplicate Drops | Future Drops | Window Evictions | Peak Window Occupancy |"
    )
    lines.append(
        "|---|---|------------|-----------------|--------------|------------------|------------------------|"
    )
    for cfg in configs:
        tags = {"n": cfg.n, "k": cfg.k}
        stale = _first(collector, "stale_share_drops", **tags)
        dup = _first(collector, "duplicate_share_drops", **tags)
        future = _first(collector, "future_share_drops", **tags)
        evictions = _first(collector, "window_evictions", **tags)
        peak = _first(collector, "peak_window_occupancy", **tags)
        lines.append(
            f"| {cfg.n} | {cfg.k} | {int(stale)} | {int(dup)} | {int(future)} | {int(evictions)} | {int(peak)} |"
        )
    lines.append("")

    lines.append("## Secrecy Results")
    lines.append("")
    lines.append("| N | K | Secrecy Holds |")
    lines.append("|---|---|---------------|")
    for cfg in configs:
        tags = {"n": cfg.n, "k": cfg.k}
        holds = _first(collector, "secrecy_holds", **tags)
        lines.append(f"| {cfg.n} | {cfg.k} | {'Yes' if holds else 'No'} |")
    lines.append("")

    if _has(collector, "network_success"):
        lines.append("## Network Simulation")
        lines.append("")
        lines.append(
            "| N | K | Success | Loss Drops | Churn Drops | Retransmits | Rescued Shares | Reordered Deliveries | Delivery Span (ms) | Recovery Completion (ms) |"
        )
        lines.append(
            "|---|---|---------|------------|-------------|------------|----------------|----------------------|--------------------|--------------------------|"
        )
        for cfg in configs:
            tags = {"n": cfg.n, "k": cfg.k}
            success = _first(collector, "network_success", **tags)
            loss = _first(collector, "network_loss_drops", **tags)
            churn = _first(collector, "network_churn_drops", **tags)
            retransmits = _first(collector, "network_retransmit_attempts", **tags)
            rescued = _first(collector, "network_rescued_shares", **tags)
            reorder = _first(collector, "network_reordered_deliveries", **tags)
            span = _first(collector, "network_delivery_span_ms", **tags)
            completion = _first(collector, "network_recovery_completion_ms", **tags)
            lines.append(
                f"| {cfg.n} | {cfg.k} | {'Yes' if success else 'No'} | {int(loss)} | {int(churn)} | {int(retransmits)} | {int(rescued)} | {int(reorder)} | {span:.2f} | {completion:.2f} |"
            )
        lines.append("")

    lines.append("## Run Metadata")
    lines.append("")
    total_wall_ms = _first(collector, "total_wall_ms")
    if total_wall_ms:
        lines.append(f"- **Total wall time:** {total_wall_ms:.2f} ms")
    lines.append(f"- **Python:** {sys.version}")
    lines.append(f"- **Platform:** {platform.platform()}")
    lines.append("")

    Path(output_path).write_text("\n".join(lines) + "\n")
