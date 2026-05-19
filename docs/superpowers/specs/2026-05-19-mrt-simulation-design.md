# MRT Simulation Design Spec

**Date:** 2026-05-19  
**Status:** Approved

---

## Overview

A standalone simulation suite (`sim/`) that exercises the MRT library's encode/decode pipeline and transport layer, collecting performance and correctness metrics across configurable parameter sweeps, then rendering a Markdown report.

---

## Module Layout

```
sim/
  __init__.py
  __main__.py       # CLI entry point
  runner.py         # Config dataclass + sweep loop
  scenarios.py      # throughput_sweep(), redundancy_sweep(), secrecy_check()
  metrics.py        # MetricCollector, timed() context manager
  report.py         # Markdown report renderer
```

---

## CLI

```
python -m sim \
  --data-size 10MB \
  --n 5,10,15 \
  --k-ratio 0.4,0.6,0.8 \
  --block-size 64KB \
  --output sim-report.md
```

**Arguments:**

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--data-size` | str | `10MB` | Payload size (e.g. `1MB`, `10MB`) |
| `--n` | comma-list of int | `5,10,15` | Total share counts to sweep |
| `--k-ratio` | comma-list of float | `0.4,0.6,0.8` | Fraction of N required for decode (k = ceil(n * k_ratio)) |
| `--block-size` | str | `64KB` | Block size for stream encoding |
| `--output` | path | `sim-report-YYYY-MM-DD.md` | Output report file |

---

## runner.py

### `SimConfig`

```python
@dataclass
class SimConfig:
    n: int
    k: int
    data_size: int       # bytes
    block_size: int      # bytes
```

### `sweep_configs(n_values, k_ratios, data_size, block_size) -> Iterator[SimConfig]`

Yields the cross-product of all `(n, k_ratio)` combinations, computing `k = ceil(n * k_ratio)`.  
Skips configs where `k >= n` or `k < 2`.

---

## scenarios.py

All scenarios accept a `SimConfig` and a `MetricCollector`.

### `throughput_sweep(cfg, collector)`

1. Generate random payload of `cfg.data_size` bytes.
2. Time `encode_stream` over the payload → `encode_ms`.
3. Collect all N shares.
4. Time `decode_stream` using exactly K shares → `decode_ms`.
5. Record:
   - `encode_throughput_mbps`: `data_size / encode_ms / 1000`
   - `decode_throughput_mbps`: `data_size / decode_ms / 1000`
   - `overhead_ratio`: `(N * share_bytes) / data_size`
6. Tags: `{n: cfg.n, k: cfg.k}`

### `redundancy_sweep(cfg, collector)`

1. Encode payload into N shares.
2. For peer count from N down to 1:
   - Attempt decode with `peer_count` shares.
   - Record `decode_success: bool` and `peer_count`.
3. Assert decode succeeds at exactly K shares, fails below K.
4. Record `min_peers_to_decode` and `redundancy_confirmed: bool`.
5. Tags: `{n: cfg.n, k: cfg.k}`

### `secrecy_check(cfg, collector)`

1. Encode payload into N shares.
2. Attempt decode with exactly `k-1` shares.
3. Assert failure (exception raised or data mismatch).
4. Record `secrecy_holds: bool`.
5. Tags: `{n: cfg.n, k: cfg.k}`

---

## metrics.py

### `MetricCollector`

```python
class MetricCollector:
    def record(self, name: str, value: float, unit: str = "", tags: dict = None) -> None: ...
    def all(self) -> list[dict]: ...
    def filter(self, **tags) -> list[dict]: ...
```

Each recorded entry: `{name, value, unit, tags, timestamp}`.

### `timed()` context manager

```python
@contextmanager
def timed() -> Iterator[None]:
    # yields; caller reads .elapsed_ms after block
```

Usage:

```python
t = timed()
with t:
    encode_stream(...)
ms = t.elapsed_ms
```

---

## report.py

### `render_report(collector, configs, output_path)`

Writes a Markdown file with:

1. **Header** — run date, CLI args, MRT library version if available.
2. **Summary Table** — one row per `SimConfig`: N, K, encode MB/s, decode MB/s, overhead ratio.
3. **Redundancy Table** — per config: min peers for successful decode, `redundancy_confirmed`.
4. **Secrecy Results** — per config: `secrecy_holds`.
5. **Run Metadata** — total wall time, Python version, platform.

Output filename: `sim-report-YYYY-MM-DD.md` (or `--output` override).

---

## MRT Library Interfaces Used

| Import | Symbol | Usage |
|--------|--------|-------|
| `mrt.codec.encoder` | `encode_block`, `Share` | Block-level encode |
| `mrt.codec.stream` | `encode_stream`, `decode_stream` | Stream encode/decode |
| `mrt.session.params` | `SessionParams` | Session configuration |
| `mrt.session.transfer` | `TransferSession` | Transfer session |
| `mrt.transport.channel` | `InMemoryChannel`, `create_channel_pair` | In-memory transport |

---

## Correctness Invariants

- Decode with K shares **must** produce byte-identical output to the original payload.
- Decode with fewer than K shares **must** raise an exception or return corrupt data (verified by comparison).
- Overhead ratio **must** be `>= 1.0` for all configs.

---

## Out of Scope

- Network transport (real sockets, latency simulation)
- Concurrent/parallel encoding
- Persistence of shares to disk
- GUI or interactive visualisation
