from __future__ import annotations

import argparse
import datetime
import sys
import time

from .metrics import MetricCollector
from .network import build_profile, NETWORK_PRESETS
from .report import render_report
from .runner import sweep_configs
from .scenarios import network_sweep, redundancy_sweep, secrecy_check, throughput_sweep


def _parse_size(text: str) -> int:
    value = text.strip()
    suffixes = {"KB": 1024, "MB": 1024**2, "GB": 1024**3}
    upper = value.upper()
    for suffix, multiplier in suffixes.items():
        if upper.endswith(suffix):
            return int(float(value[: -len(suffix)]) * multiplier)
    return int(value)


def _parse_int_list(text: str) -> list[int]:
    return [int(part.strip()) for part in text.split(",") if part.strip()]


def _parse_float_list(text: str) -> list[float]:
    return [float(part.strip()) for part in text.split(",") if part.strip()]


def main(argv: list[str] | None = None) -> None:
    today = datetime.date.today().isoformat()
    parser = argparse.ArgumentParser(description="MRT simulation suite")
    parser.add_argument("--data-size", default="10MB")
    parser.add_argument("--n", default="5,10,15")
    parser.add_argument("--k-ratio", default="0.4,0.6,0.8")
    parser.add_argument("--block-size", default="64KB")
    parser.add_argument("--network-preset", choices=sorted(NETWORK_PRESETS), default=None)
    parser.add_argument("--network-loss", default="0.0", type=float)
    parser.add_argument("--network-jitter-ms", default="0.0", type=float)
    parser.add_argument("--network-base-latency-ms", default="0.0", type=float)
    parser.add_argument("--network-churn-events", default="0", type=int)
    parser.add_argument("--network-churn-duration-ms", default="0.0", type=float)
    parser.add_argument("--network-retransmit-attempts", default="0", type=int)
    parser.add_argument("--network-retransmit-backoff-ms", default="10.0", type=float)
    parser.add_argument("--network-peer-replacement", action="store_true")
    parser.add_argument("--network-seed", default="0", type=int)
    parser.add_argument("--output", default=f"sim-report-{today}.md")
    args = parser.parse_args(argv)

    data_size = _parse_size(args.data_size)
    n_values = _parse_int_list(args.n)
    k_ratios = _parse_float_list(args.k_ratio)
    block_size = _parse_size(args.block_size)
    network_profile = build_profile(
        args.network_preset,
        loss_rate=args.network_loss,
        reorder_jitter_ms=args.network_jitter_ms,
        base_latency_ms=args.network_base_latency_ms,
        churn_events_per_peer=args.network_churn_events,
        churn_duration_ms=args.network_churn_duration_ms,
        retransmit_attempts=args.network_retransmit_attempts,
        retransmit_backoff_ms=args.network_retransmit_backoff_ms,
        peer_replacement=args.network_peer_replacement,
        seed=args.network_seed,
    )
    network_enabled = any(
        [
            args.network_loss,
            args.network_jitter_ms,
            args.network_base_latency_ms,
            args.network_churn_events,
            args.network_churn_duration_ms,
            args.network_retransmit_attempts,
            args.network_retransmit_backoff_ms,
            args.network_peer_replacement,
            args.network_seed,
        ]
    )

    configs = list(sweep_configs(n_values, k_ratios, data_size, block_size))
    if not configs:
        print("No valid configs after filtering -- check --n and --k-ratio.", file=sys.stderr)
        raise SystemExit(1)

    collector = MetricCollector()
    wall_start = time.perf_counter()

    for index, cfg in enumerate(configs, 1):
        print(f"[{index}/{len(configs)}] n={cfg.n} k={cfg.k} ...", flush=True)
        throughput_sweep(cfg, collector)
        redundancy_sweep(cfg, collector)
        secrecy_check(cfg, collector)
        if network_enabled:
            network_sweep(cfg, collector, network_profile)

    collector.record("total_wall_ms", (time.perf_counter() - wall_start) * 1000, unit="ms")
    render_report(
        collector,
        configs,
        args.output,
        cli_args=argv or sys.argv[1:],
        network_preset=args.network_preset,
    )
    print(f"Report written to {args.output}")


if __name__ == "__main__":
    main()
